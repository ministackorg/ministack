import asyncio
import json
import re
import time
from urllib.parse import quote

import pytest

from ministack.core.responses import (
    _request_account_id,
    _request_region,
    json_response,
    set_request_account_id,
    set_request_region,
)
from ministack.services import dynamodb as _ddb
from ministack.services import pipes as _pipes


def _stream_arn(region, table_name="PipeTable"):
    return (
        f"arn:aws:dynamodb:{region}:000000000000:"
        f"table/{table_name}/stream/2026-05-22T00:00:00.000"
    )


def _topic_arn(region, topic_name="PipeTopic"):
    return f"arn:aws:sns:{region}:000000000000:{topic_name}"


def test_register_pipe_rejects_cross_region_target(monkeypatch):
    _pipes.reset()
    monkeypatch.setattr(_pipes, "_ensure_poller", lambda: None)
    region_token = _request_region.set("us-east-1")
    try:
        with pytest.raises(ValueError) as exc:
            _pipes.register_pipe(
                name="CrossRegionTargetPipe",
                source=_stream_arn("us-east-1"),
                target=_topic_arn("us-west-2"),
                role_arn="arn:aws:iam::000000000000:role/test-pipe-role",
            )

        assert str(exc.value) == _pipes.CROSS_REGION_PIPE_ERROR
        assert _pipes._pipes.get("CrossRegionTargetPipe") is None
        assert not _pipes._positions.has_any()
    finally:
        _request_region.reset(region_token)
        _pipes.reset()


def test_register_pipe_rejects_cross_region_source(monkeypatch):
    _pipes.reset()
    monkeypatch.setattr(_pipes, "_ensure_poller", lambda: None)
    region_token = _request_region.set("us-east-1")
    try:
        with pytest.raises(ValueError) as exc:
            _pipes.register_pipe(
                name="CrossRegionSourcePipe",
                source=_stream_arn("us-west-2"),
                target=_topic_arn("us-east-1"),
                role_arn="arn:aws:iam::000000000000:role/test-pipe-role",
            )

        assert str(exc.value) == _pipes.CROSS_REGION_PIPE_ERROR
        assert _pipes._pipes.get("CrossRegionSourcePipe") is None
        assert not _pipes._positions.has_any()
    finally:
        _request_region.reset(region_token)
        _pipes.reset()


def test_register_pipe_allows_same_region_components(monkeypatch):
    _pipes.reset()
    monkeypatch.setattr(_pipes, "_ensure_poller", lambda: None)
    region_token = _request_region.set("us-east-1")
    try:
        pipe = _pipes.register_pipe(
            name="SameRegionPipe",
            source=_stream_arn("us-east-1"),
            target=_topic_arn("us-east-1"),
            role_arn="arn:aws:iam::000000000000:role/test-pipe-role",
        )

        assert pipe["Arn"] == "arn:aws:pipes:us-east-1:000000000000:pipe/SameRegionPipe"
        assert _pipes._pipes.get("SameRegionPipe") == pipe
        assert _pipes._positions.get(pipe["Arn"]) == 0
    finally:
        _request_region.reset(region_token)
        _pipes.reset()


def test_register_pipe_region_guard_ignores_malformed_or_global_arns(monkeypatch):
    _pipes.reset()
    monkeypatch.setattr(_pipes, "_ensure_poller", lambda: None)
    region_token = _request_region.set("us-east-1")
    try:
        pipe = _pipes.register_pipe(
            name="GlobalOrMalformedPipe",
            source="arn:aws:s3:::pipe-source-bucket/key",
            target="not-an-arn",
            role_arn="arn:aws:iam::000000000000:role/test-pipe-role",
        )

        assert _pipes._pipes.get("GlobalOrMalformedPipe") == pipe
    finally:
        _request_region.reset(region_token)
        _pipes.reset()


def test_pipes_stream_table_name_parser_requires_dynamodb_stream_arn():
    stream_arn = (
        "arn:aws:dynamodb:us-east-1:000000000000:"
        "table/PipeTable/stream/2026-05-22T00:00:00.000"
    )
    assert _pipes._table_name_from_stream_arn(stream_arn) == "PipeTable"
    assert _pipes._table_name_from_stream_arn("not-an-arn") == ""

    wrong_service_arn = (
        "arn:aws:sns:us-east-1:000000000000:"
        "table/PipeTable/stream/2026-05-22T00:00:00.000"
    )
    missing_stream_arn = "arn:aws:dynamodb:us-east-1:000000000000:table/PipeTable"
    assert _pipes._table_name_from_stream_arn(wrong_service_arn) == ""
    assert _pipes._table_name_from_stream_arn(missing_stream_arn) == ""


def test_pipes_dynamodb_stream_reads_use_source_arn_region(monkeypatch):
    _pipes.reset()
    _ddb._stream_records.clear()
    region_token = _request_region.set("us-east-1")
    try:
        table_name = "PipeTable"
        source_region = "us-west-2"
        source_arn = (
            f"arn:aws:dynamodb:{source_region}:000000000000:"
            f"table/{table_name}/stream/2026-05-22T00:00:00.000"
        )
        target_arn = "arn:aws:sns:us-east-1:000000000000:PipeTopic"
        pipe_arn = "arn:aws:pipes:us-east-1:000000000000:pipe/PipeName"
        record = {"eventID": "evt-1", "eventSource": "aws:dynamodb"}

        _ddb._stream_records.set_scoped(
            "000000000000", source_region, table_name, [record]
        )
        _pipes._pipes["PipeName"] = {
            "Name": "PipeName",
            "Arn": pipe_arn,
            "Source": source_arn,
            "Target": target_arn,
            "CurrentState": "RUNNING",
            "StartingPosition": "TRIM_HORIZON",
        }
        _pipes._positions[pipe_arn] = 0

        assert _pipes._initial_position({
            "Source": source_arn,
            "StartingPosition": "LATEST",
        }) == 1
        assert _pipes._initial_position({
            "Source": source_arn,
            "StartingPosition": "TRIM_HORIZON",
        }) == 0

        delivered = []

        def _record_publish(topic_arn, pipe, published_record):
            delivered.append((topic_arn, pipe["Arn"], published_record))

        monkeypatch.setattr(_pipes, "_publish_record_to_sns", _record_publish)

        _pipes._poll_once()

        assert delivered == [(target_arn, pipe_arn, record)]
        assert _pipes._positions[pipe_arn] == 1
    finally:
        _request_region.reset(region_token)
        _pipes.reset()
        _ddb._stream_records.clear()


def test_pipes_dynamodb_stream_read_rejects_cross_account_source(monkeypatch):
    _pipes.reset()
    _ddb._stream_records.clear()
    try:
        table_name = "PipeTable"
        source_arn = (
            "arn:aws:dynamodb:us-west-2:111111111111:"
            f"table/{table_name}/stream/2026-05-22T00:00:00.000"
        )
        target_arn = "arn:aws:sns:us-east-1:000000000000:PipeTopic"
        pipe_arn = "arn:aws:pipes:us-east-1:000000000000:pipe/PipeName"
        record = {"eventID": "evt-1", "eventSource": "aws:dynamodb"}

        _ddb._stream_records.set_scoped("111111111111", "us-west-2", table_name, [record])
        _pipes._pipes["PipeName"] = {
            "Name": "PipeName",
            "Arn": pipe_arn,
            "Source": source_arn,
            "Target": target_arn,
            "CurrentState": "RUNNING",
            "StartingPosition": "TRIM_HORIZON",
        }
        _pipes._positions[pipe_arn] = 0

        delivered = []
        monkeypatch.setattr(
            _pipes,
            "_publish_record_to_sns",
            lambda topic_arn, pipe, published_record: delivered.append(published_record),
        )

        assert _pipes._initial_position(_pipes._pipes["PipeName"]) == 0
        _pipes._poll_once()

        assert delivered == []
        assert _pipes._positions[pipe_arn] == 0
    finally:
        _pipes.reset()
        _ddb._stream_records.clear()


def test_pipes_dynamodb_stream_starts_state_machine_with_the_whole_batch(monkeypatch):
    """A `states` target receives one StartExecution carrying the batch as an array."""
    from ministack.services import stepfunctions as _sfn

    _pipes.reset()
    _ddb._stream_records.clear()
    region_token = _request_region.set("us-east-1")
    try:
        table_name = "PipeTable"
        source_arn = _stream_arn("us-east-1", table_name)
        target_arn = "arn:aws:states:us-east-1:000000000000:stateMachine:PipeMachine"
        pipe_arn = "arn:aws:pipes:us-east-1:000000000000:pipe/PipeName"
        records = [
            {"eventID": "evt-1", "eventSource": "aws:dynamodb"},
            {"eventID": "evt-2", "eventSource": "aws:dynamodb"},
        ]

        _ddb._stream_records.set_scoped("000000000000", "us-east-1", table_name, records)
        _pipes._pipes["PipeName"] = {
            "Name": "PipeName",
            "Arn": pipe_arn,
            "Source": source_arn,
            "Target": target_arn,
            "CurrentState": "RUNNING",
            "StartingPosition": "TRIM_HORIZON",
        }
        _pipes._positions[pipe_arn] = 0

        started = []

        def _record(data):
            started.append(data)
            return json_response({"executionArn": "arn:aws:states:x", "startDate": "t"})

        monkeypatch.setattr(_sfn, "_start_execution", _record)

        _pipes._poll_once()

        assert len(started) == 1, "the batch is one execution, not one per record"
        assert started[0]["stateMachineArn"] == target_arn
        assert json.loads(started[0]["input"]) == records
        assert _pipes._positions[pipe_arn] == 2
    finally:
        _request_region.reset(region_token)
        _pipes.reset()
        _ddb._stream_records.clear()


def test_pipes_holds_the_batch_when_the_state_machine_does_not_exist(caplog):
    """A StartExecution that fails leaves the position on the batch, so the next
    poll redelivers it instead of skipping the records."""
    _pipes.reset()
    _ddb._stream_records.clear()
    region_token = _request_region.set("us-east-1")
    account_token = _request_account_id.set("000000000000")
    try:
        table_name = "PipeTable"
        pipe_arn = "arn:aws:pipes:us-east-1:000000000000:pipe/PipeName"
        records = [{"eventID": "evt-1"}, {"eventID": "evt-2"}]
        _ddb._stream_records.set_scoped("000000000000", "us-east-1", table_name, records)
        _pipes._pipes["PipeName"] = {
            "Name": "PipeName",
            "Arn": pipe_arn,
            "Source": _stream_arn("us-east-1", table_name),
            "Target": "arn:aws:states:us-east-1:000000000000:stateMachine:Missing",
            "CurrentState": "RUNNING",
            "StartingPosition": "TRIM_HORIZON",
        }
        _pipes._positions[pipe_arn] = 0

        with caplog.at_level("WARNING"):
            _pipes._poll_once()

        assert "StartExecution" in caplog.text and "PipeName" in caplog.text
        assert _pipes._positions[pipe_arn] == 0, "an undelivered batch is not skipped"
    finally:
        _request_account_id.reset(account_token)
        _request_region.reset(region_token)
        _pipes.reset()
        _ddb._stream_records.clear()


def test_pipes_target_this_poller_cannot_deliver_to_says_so(caplog):
    """A pipe reporting RUNNING while dropping every record names the target it cannot serve."""
    _pipes.reset()
    _ddb._stream_records.clear()
    region_token = _request_region.set("us-east-1")
    try:
        table_name = "PipeTable"
        source_arn = _stream_arn("us-east-1", table_name)
        target_arn = "arn:aws:sqs:us-east-1:000000000000:PipeQueue"
        pipe_arn = "arn:aws:pipes:us-east-1:000000000000:pipe/PipeName"

        _ddb._stream_records.set_scoped(
            "000000000000", "us-east-1", table_name,
            [{"eventID": "evt-1", "eventSource": "aws:dynamodb"}])
        _pipes._pipes["PipeName"] = {
            "Name": "PipeName",
            "Arn": pipe_arn,
            "Source": source_arn,
            "Target": target_arn,
            "CurrentState": "RUNNING",
            "StartingPosition": "TRIM_HORIZON",
        }
        _pipes._positions[pipe_arn] = 0

        with caplog.at_level("WARNING"):
            _pipes._poll_once()

        assert "sqs" in caplog.text and "PipeName" in caplog.text
        assert _pipes._positions[pipe_arn] == 0
    finally:
        _request_region.reset(region_token)
        _pipes.reset()
        _ddb._stream_records.clear()


BUS_ARN = "arn:aws:events:us-east-1:000000000000:event-bus/PipeBus"
PIPE_ARN = "arn:aws:pipes:us-east-1:000000000000:pipe/PipeName"


@pytest.fixture
def put_events_calls(monkeypatch):
    """The PutEvents requests a pipe makes, each answered as fully delivered."""
    from ministack.services import eventbridge as _eb

    _pipes.reset()
    _ddb._stream_records.clear()
    region_token = _request_region.set("us-east-1")
    account_token = _request_account_id.set("000000000000")
    calls = []

    def _put_events(data):
        calls.append(data)
        return json_response({"FailedEntryCount": 0, "Entries": [{"EventId": "e"} for _ in data["Entries"]]})

    monkeypatch.setattr(_eb, "_put_events", _put_events)
    yield calls
    _request_account_id.reset(account_token)
    _request_region.reset(region_token)
    _pipes.reset()
    _ddb._stream_records.clear()


def _event_bus_pipe(records, **pipe_fields):
    _ddb._stream_records.set_scoped("000000000000", "us-east-1", "PipeTable", records)
    _pipes._pipes["PipeName"] = {
        "Name": "PipeName",
        "Arn": PIPE_ARN,
        "Source": _stream_arn("us-east-1"),
        "Target": BUS_ARN,
        "CurrentState": "RUNNING",
        "StartingPosition": "TRIM_HORIZON",
        **pipe_fields,
    }
    _pipes._positions[PIPE_ARN] = 0


def _bus_parameters(**params):
    return {"TargetParameters": {"EventBridgeEventBusParameters": params}}


def test_pipes_event_bus_target_puts_one_event_per_record(put_events_calls):
    """An `events` target gets each record as an event detail, ten records per batch by default."""
    records = [{"eventID": f"evt-{i}", "eventSource": "aws:dynamodb"} for i in range(12)]
    _event_bus_pipe(records)

    _pipes._poll_once()
    assert _pipes._positions[PIPE_ARN] == 10
    _pipes._poll_once()

    assert [len(c["Entries"]) for c in put_events_calls] == [10, 2]
    entries = [e for c in put_events_calls for e in c["Entries"]]
    assert [json.loads(e["Detail"]) for e in entries] == records
    assert {e["EventBusName"] for e in entries} == {BUS_ARN}
    assert {e["Source"] for e in entries} == {"Pipe PipeName"}
    assert {e["DetailType"] for e in entries} == {"Event from aws:dynamodb"}
    assert all("EndpointId" not in c for c in put_events_calls)
    assert _pipes._positions[PIPE_ARN] == 12


def test_pipes_event_bus_target_uses_its_target_parameters(put_events_calls):
    resource = "arn:aws:dynamodb:us-east-1:000000000000:table/PipeTable"
    _event_bus_pipe([{"eventSource": "aws:dynamodb"}], **_bus_parameters(
        Source="orders.pipe", DetailType="OrderChanged", Resources=[resource], EndpointId="abcde.veo"))

    _pipes._poll_once()

    assert put_events_calls[0]["EndpointId"] == "abcde.veo"
    entry = put_events_calls[0]["Entries"][0]
    assert (entry["Source"], entry["DetailType"], entry["Resources"]) == (
        "orders.pipe", "OrderChanged", [resource])


def _stream_record(**new_image):
    return {
        "eventSource": "aws:dynamodb",
        "dynamodb": {"ApproximateCreationDateTime": int(time.time()), "SizeBytes": 94, "NewImage": new_image},
    }


def test_pipes_event_bus_target_resolves_json_path_parameters(put_events_calls):
    _event_bus_pipe([_stream_record(
        type={"S": "OrderPlaced"},
        arns={"L": [{"S": "arn:aws:s3:::a"}, {"S": "arn:aws:s3:::b"}]},
        obj={"M": {"k": {"S": "v"}}},
        ts={"S": "2026-12-01T12:00:00Z"},
    )], **_bus_parameters(
        Source="$.dynamodb.NewImage.type.S",
        DetailType="$.dynamodb.NewImage.obj",
        Resources=["$.dynamodb.NewImage.arns.L[*].S", "arn:aws:s3:::literal", "$.dynamodb.NewImage.missing"],
        Time="$.dynamodb.NewImage.ts.S",
    ))

    _pipes._poll_once()

    entry = put_events_calls[0]["Entries"][0]
    assert entry["Source"] == "OrderPlaced"
    assert entry["DetailType"] == '{"M":{"k":{"S":"v"}}}'
    assert entry["Resources"] == ["arn:aws:s3:::a", "arn:aws:s3:::b", "arn:aws:s3:::literal", ""]
    assert entry["Time"] == 1796126400.0


@pytest.mark.parametrize("value, seconds", [
    ("2026-12-01T12:00:00+00:00", 1796126400.0),
    ("2026-12-01T07:00:00-05:00", 1796126400.0),
    ("2026-12-01T12:00:00.123Z", 1796126400.123),
])
def test_pipes_event_bus_target_sends_time_as_epoch_seconds(put_events_calls, value, seconds):
    _event_bus_pipe([_stream_record(ts={"S": value})], **_bus_parameters(Time="$.dynamodb.NewImage.ts.S"))

    _pipes._poll_once()

    assert put_events_calls[0]["Entries"][0]["Time"] == pytest.approx(seconds)


def test_pipes_event_bus_target_sends_map_and_number_resources_as_strings(put_events_calls):
    _event_bus_pipe([_stream_record(obj={"M": {"k": {"S": "v"}}})], **_bus_parameters(
        Resources=["$.dynamodb.NewImage.obj", "$.dynamodb.SizeBytes"]))

    _pipes._poll_once()

    assert put_events_calls[0]["Entries"][0]["Resources"] == ['{"M":{"k":{"S":"v"}}}', "94"]


def test_pipes_event_bus_target_sends_a_number_path_as_a_string(put_events_calls):
    _event_bus_pipe([_stream_record()], **_bus_parameters(Source="$.dynamodb.SizeBytes"))

    _pipes._poll_once()

    assert put_events_calls[0]["Entries"][0]["Source"] == "94"


@pytest.mark.parametrize("field", ["Source", "DetailType"])
def test_pipes_event_bus_target_holds_the_batch_when_a_path_leaves_a_required_field_empty(
        put_events_calls, caplog, field):
    _event_bus_pipe([_stream_record()], **_bus_parameters(**{field: "$.dynamodb.NewImage.missing.S"}))

    with caplog.at_level("WARNING"):
        _pipes._poll_once()

    assert put_events_calls == []
    assert f"Parameter {field} is not valid. Reason: {field} is a required argument." in caplog.text
    assert _pipes._positions[PIPE_ARN] == 0


def test_pipes_event_bus_target_reads_its_batch_size(put_events_calls):
    _event_bus_pipe([{"eventID": f"evt-{i}"} for i in range(5)],
                    SourceParameters={"DynamoDBStreamParameters": {"BatchSize": 3}})

    _pipes._poll_once()

    assert [len(c["Entries"]) for c in put_events_calls] == [3]
    assert _pipes._positions[PIPE_ARN] == 3


def test_pipes_event_bus_target_retries_from_the_first_refused_record(put_events_calls):
    """The events after a refused one are sent, and sent again when the retry starts at the refused record."""
    records = [_stream_record(src={"S": "orders.1"}), _stream_record(), _stream_record(src={"S": "orders.3"})]
    _event_bus_pipe(records, **_bus_parameters(Source="$.dynamodb.NewImage.src.S"))

    _pipes._poll_once()
    _pipes._poll_once()

    assert [[e["Source"] for e in c["Entries"]] for c in put_events_calls] == [["orders.1", "orders.3"], ["orders.3"]]
    assert _pipes._positions[PIPE_ARN] == 1


def _assert_time_refused(put_events_calls, caplog, record, path, received):
    _event_bus_pipe([record], **_bus_parameters(Time=path))

    with caplog.at_level("WARNING"):
        _pipes._poll_once()

    assert put_events_calls == []
    assert f"The Time parameter must be a valid timestamp. Received {received}." in caplog.text
    assert _pipes._positions[PIPE_ARN] == 0


def test_pipes_event_bus_target_holds_the_batch_when_time_is_an_epoch_number(put_events_calls, caplog):
    record = _stream_record()
    _assert_time_refused(put_events_calls, caplog, record, "$.dynamodb.ApproximateCreationDateTime",
                         record["dynamodb"]["ApproximateCreationDateTime"])


def test_pipes_event_bus_target_holds_the_batch_when_time_matches_nothing(put_events_calls, caplog):
    _assert_time_refused(put_events_calls, caplog, _stream_record(), "$.dynamodb.NewImage.missing.S", "")


@pytest.mark.parametrize("value", [
    "2026-12-01T12:00:00", "2026-12-01 12:00:00", "2026-12-01", "Tue, 01 Dec 2026 12:00:00 GMT", "1796680460",
])
def test_pipes_event_bus_target_holds_the_batch_when_time_is_not_a_zoned_timestamp(put_events_calls, caplog, value):
    _assert_time_refused(put_events_calls, caplog, _stream_record(ts={"S": value}), "$.dynamodb.NewImage.ts.S", value)


def test_pipes_event_bus_target_stops_at_the_first_event_put_events_fails(put_events_calls, monkeypatch, caplog):
    from ministack.services import eventbridge as _eb

    _event_bus_pipe([{"eventID": "evt-1"}, {"eventID": "evt-2"}, {"eventID": "evt-3"}])
    monkeypatch.setattr(_eb, "_put_events", lambda data: json_response({
        "FailedEntryCount": 1,
        "Entries": [{"EventId": "e"}, {"ErrorCode": "InternalFailure", "ErrorMessage": "x"}, {"EventId": "e"}],
    }))

    with caplog.at_level("WARNING"):
        _pipes._poll_once()

    assert "PutEvents" in caplog.text and "PipeName" in caplog.text
    assert _pipes._positions[PIPE_ARN] == 1, "the failed record and the ones after it are retried"


def _change(event_name, **new_image):
    return {**_stream_record(**new_image), "eventName": event_name}


def _filters(*patterns):
    return {"Filters": [{"Pattern": json.dumps(p)} for p in patterns]}


def _filtered_pipe(records, *patterns, **pipe_fields):
    source_params = pipe_fields.pop("SourceParameters", {})
    _event_bus_pipe(records, SourceParameters={**source_params, "FilterCriteria": _filters(*patterns)},
                    **pipe_fields)


def _sent_event_names(put_events_calls):
    return [json.loads(e["Detail"])["eventName"] for c in put_events_calls for e in c["Entries"]]


def test_pipes_filter_drops_the_records_no_filter_matches(put_events_calls):
    _filtered_pipe([_change("INSERT"), _change("MODIFY"), _change("REMOVE")],
                   {"eventName": [{"equals-ignore-case": "insert"}]})

    _pipes._poll_once()

    assert _sent_event_names(put_events_calls) == ["INSERT"]
    assert _pipes._positions[PIPE_ARN] == 3


def test_pipes_filter_reads_the_new_image(put_events_calls):
    """A record the filter drops does not hold up the matching one behind it."""
    _filtered_pipe([_change("INSERT", Queue={"S": "Cancel"}), _change("INSERT", Queue={"S": "Confirm"})],
                   {"dynamodb": {"NewImage": {"Queue": {"S": ["Confirm"]}}}})

    _pipes._poll_once()

    details = [json.loads(e["Detail"]) for c in put_events_calls for e in c["Entries"]]
    assert [d["dynamodb"]["NewImage"]["Queue"]["S"] for d in details] == ["Confirm"]
    assert _pipes._positions[PIPE_ARN] == 2


def test_pipes_filters_are_alternatives(put_events_calls):
    _filtered_pipe([_change("INSERT"), _change("MODIFY"), _change("REMOVE")],
                   {"eventName": ["INSERT"]}, {"eventName": ["REMOVE"]})

    _pipes._poll_once()

    assert [len(c["Entries"]) for c in put_events_calls] == [2]
    assert _sent_event_names(put_events_calls) == ["INSERT", "REMOVE"]


def test_pipes_filtered_out_records_do_not_count_toward_the_batch(put_events_calls):
    records = [_change(name) for name in ("INSERT", "MODIFY", "INSERT", "MODIFY", "INSERT")]
    _filtered_pipe(records, {"eventName": ["INSERT"]},
                   SourceParameters={"DynamoDBStreamParameters": {"BatchSize": 2}})

    _pipes._poll_once()
    assert [len(c["Entries"]) for c in put_events_calls] == [2]
    assert _pipes._positions[PIPE_ARN] == 3
    _pipes._poll_once()

    assert [len(c["Entries"]) for c in put_events_calls] == [2, 1]
    assert _pipes._positions[PIPE_ARN] == 5


def test_pipes_filtered_batch_retries_from_the_refused_record(put_events_calls):
    records = [_change("MODIFY"), _change("INSERT", src={"S": "orders.1"}), _change("MODIFY"),
               _change("INSERT"), _change("INSERT", src={"S": "orders.4"})]
    _filtered_pipe(records, {"eventName": ["INSERT"]}, **_bus_parameters(Source="$.dynamodb.NewImage.src.S"))

    _pipes._poll_once()

    assert [[e["Source"] for e in c["Entries"]] for c in put_events_calls] == [["orders.1", "orders.4"]]
    assert _pipes._positions[PIPE_ARN] == 3, "the refused INSERT is the next record read"


PAYMENTS_TEMPLATE = (
    "{\n\t\"message\": <$.dynamodb.NewImage.Message.M>,\n\t\"queue\": <$.dynamodb.NewImage.Queue.S>,\n"
    "\t\"delaySeconds\": <$.dynamodb.NewImage.DelaySeconds.N>\n}"
)
OUTBOX_ITEM = {
    "Message": {"M": {"id": {"S": "m-1"}, "amount": {"N": "12.5"}}},
    "Queue": {"S": "Confirm"},
    "DelaySeconds": {"N": "5"},
    "Note": {"S": 'say "hi"\nthere'},
    "List": {"L": [{"S": "first"}, {"S": "second"}]},
}


def _templated_detail(put_events_calls, template, item=None, **bus_params):
    params = {"InputTemplate": template}
    if bus_params:
        params["EventBridgeEventBusParameters"] = bus_params
    _event_bus_pipe([_change("INSERT", **(OUTBOX_ITEM if item is None else item))], TargetParameters=params)
    _pipes._poll_once()
    return json.loads(put_events_calls[0]["Entries"][0]["Detail"])


def test_pipes_input_template_quotes_strings_and_inserts_json(put_events_calls):
    assert _templated_detail(put_events_calls, PAYMENTS_TEMPLATE) == {
        "message": {"id": {"S": "m-1"}, "amount": {"N": "12.5"}}, "queue": "Confirm", "delaySeconds": "5"}


def test_pipes_input_template_path_that_matches_nothing_gives_an_empty_string(put_events_calls):
    item = {k: v for k, v in OUTBOX_ITEM.items() if k != "DelaySeconds"}
    assert _templated_detail(put_events_calls, PAYMENTS_TEMPLATE, item)["delaySeconds"] == ""


def test_pipes_input_template_placeholders_inside_quotes(put_events_calls):
    template = ('{"queue": "<$.dynamodb.NewImage.Queue.S>", "delay": "<$.dynamodb.NewImage.DelaySeconds.N>", '
                '"missing": "<$.dynamodb.NewImage.Missing.S>", "mixed": "to <$.dynamodb.NewImage.Queue.S> now"}')
    assert _templated_detail(put_events_calls, template) == {
        "queue": "Confirm", "delay": "5", "missing": "", "mixed": "to Confirm now"}


@pytest.mark.parametrize("template", [
    '{"note": <$.dynamodb.NewImage.Note.S>}', '{"note": "<$.dynamodb.NewImage.Note.S>"}'])
def test_pipes_input_template_escapes_strings_quoted_or_not(put_events_calls, template):
    assert _templated_detail(put_events_calls, template) == {"note": 'say "hi"\nthere'}


def test_pipes_input_template_inserts_numbers_maps_and_lists(put_events_calls):
    template = ('{"size": <$.dynamodb.SizeBytes>, "first": <$.dynamodb.NewImage.List.L[0].S>, '
                '"all": <$.dynamodb.NewImage.List.L[*].S>}')
    assert _templated_detail(put_events_calls, template) == {"size": 94, "first": "first", "all": ["first", "second"]}


def test_pipes_input_template_reserved_variables(put_events_calls):
    template = ('{"name": <aws.pipes.pipe-name>, "arn": <aws.pipes.pipe-arn>, "source": <aws.pipes.source-arn>, '
                '"target": <aws.pipes.target-arn>, "time": <aws.pipes.event.ingestion-time>, '
                '"event": <aws.pipes.event>, "json": <aws.pipes.event.json>}')
    detail = _templated_detail(put_events_calls, template)
    record = _change("INSERT", **OUTBOX_ITEM)
    record["dynamodb"]["ApproximateCreationDateTime"] = detail["event"]["dynamodb"]["ApproximateCreationDateTime"]
    assert (detail["name"], detail["arn"], detail["source"], detail["target"]) == (
        "PipeName", PIPE_ARN, _stream_arn("us-east-1"), BUS_ARN)
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", detail["time"])
    assert detail["event"] == detail["json"] == record


def test_pipes_input_template_parameters_read_the_record(put_events_calls):
    _templated_detail(put_events_calls, '{"queue": <$.dynamodb.NewImage.Queue.S>}',
                      Source="$.dynamodb.NewImage.Queue.S")
    assert put_events_calls[0]["Entries"][0]["Source"] == "Confirm"


@pytest.mark.parametrize("template, rendered", [
    ('{"record": <$>}', '{"record": <$>}'),
    ("queue is <$.dynamodb.NewImage.Queue.S>", "queue is Confirm"),
])
def test_pipes_input_template_that_is_not_json_holds_the_batch(put_events_calls, caplog, template, rendered):
    _event_bus_pipe([_change("INSERT", **OUTBOX_ITEM)], TargetParameters={"InputTemplate": template})

    with caplog.at_level("WARNING"):
        _pipes._poll_once()

    assert _pipes.render_input_template(template, _pipes._pipes["PipeName"], _change("INSERT", **OUTBOX_ITEM)) == rendered
    assert put_events_calls == []
    assert "Detail is malformed." in caplog.text
    assert _pipes._positions[PIPE_ARN] == 0


def test_pipes_poller_processes_same_name_pipes_in_each_region(monkeypatch):
    from ministack.core.responses import (
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )

    original_account = get_account_id()
    original_region = get_region()
    account_id = "000000000000"
    table_name = "SamePipeTable"

    _pipes.reset()
    _ddb._stream_records.clear()
    try:
        set_request_account_id(account_id)
        for region, label in (("us-east-1", "east"), ("us-west-2", "west")):
            source_arn = (
                f"arn:aws:dynamodb:{region}:{account_id}:"
                f"table/{table_name}/stream/2026-05-22T00:00:00.000"
            )
            target_arn = f"arn:aws:sns:{region}:{account_id}:PipeTopic"
            pipe_arn = f"arn:aws:pipes:{region}:{account_id}:pipe/SamePipe"
            record = {
                "eventID": f"evt-{label}",
                "eventSource": "aws:dynamodb",
            }

            _ddb._stream_records.set_scoped(account_id, region, table_name, [record])
            _pipes._pipes.set_scoped(
                account_id,
                region,
                "SamePipe",
                {
                    "Name": "SamePipe",
                    "Arn": pipe_arn,
                    "Source": source_arn,
                    "Target": target_arn,
                    "CurrentState": "RUNNING",
                    "StartingPosition": "TRIM_HORIZON",
                },
            )
            _pipes._positions.set_scoped(account_id, region, pipe_arn, 0)

        set_request_region("eu-central-1")
        delivered = []
        monkeypatch.setattr(
            _pipes,
            "_publish_record_to_sns",
            lambda topic_arn, pipe, record: delivered.append(
                (topic_arn, pipe["Arn"], record["eventID"])
            ),
        )

        _pipes._poll_once()

        assert sorted(delivered) == [
            (
                f"arn:aws:sns:us-east-1:{account_id}:PipeTopic",
                f"arn:aws:pipes:us-east-1:{account_id}:pipe/SamePipe",
                "evt-east",
            ),
            (
                f"arn:aws:sns:us-west-2:{account_id}:PipeTopic",
                f"arn:aws:pipes:us-west-2:{account_id}:pipe/SamePipe",
                "evt-west",
            ),
        ]
        assert _pipes._positions.get_scoped(
            account_id,
            "us-east-1",
            f"arn:aws:pipes:us-east-1:{account_id}:pipe/SamePipe",
        ) == 1
        assert _pipes._positions.get_scoped(
            account_id,
            "us-west-2",
            f"arn:aws:pipes:us-west-2:{account_id}:pipe/SamePipe",
        ) == 1
    finally:
        _pipes.reset()
        _ddb._stream_records.clear()
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_pipes_restore_legacy_account_scoped_state_uses_pipe_arn_region():
    from ministack.core.responses import (
        AccountScopedDict,
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )

    original_account = get_account_id()
    original_region = get_region()
    account_id = "000000000000"
    pipe_arn = f"arn:aws:pipes:us-west-2:{account_id}:pipe/LegacyPipe"

    legacy_pipes = AccountScopedDict()
    legacy_pipes._data[(account_id, "LegacyPipe")] = {
        "Name": "LegacyPipe",
        "Arn": pipe_arn,
        "Source": (
            f"arn:aws:dynamodb:us-west-2:{account_id}:"
            "table/LegacyPipeTable/stream/2026-05-22T00:00:00.000"
        ),
        "Target": f"arn:aws:sns:us-west-2:{account_id}:PipeTopic",
        "CurrentState": "STOPPED",
        "StartingPosition": "LATEST",
    }
    legacy_positions = AccountScopedDict()
    legacy_positions._data[(account_id, pipe_arn)] = 7

    _pipes.reset()
    try:
        set_request_account_id(account_id)
        set_request_region("us-east-1")

        _pipes.load_persisted_state({
            "pipes": legacy_pipes,
            "positions": legacy_positions,
        })

        assert _pipes._pipes.get_scoped(account_id, "us-east-1", "LegacyPipe") is None
        assert _pipes._pipes.get_scoped(account_id, "us-west-2", "LegacyPipe")[
            "Arn"
        ] == pipe_arn
        assert _pipes._positions.get_scoped(account_id, "us-west-2", pipe_arn) == 7
    finally:
        _pipes.reset()
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_pipes_position_is_absolute_across_record_expiry(monkeypatch):
    """A pipe's read position is an absolute stream position: records aging off
    the front of the stream must not shift where the pipe resumes."""
    import time

    from ministack.core.responses import set_request_account_id

    _pipes.reset()
    _ddb._stream_records.clear()
    _ddb._stream_trimmed.clear()
    region_token = _request_region.set("us-east-1")
    try:
        set_request_account_id("000000000000")
        table_name = "PipeTable"
        source_arn = _stream_arn("us-east-1")
        target_arn = _topic_arn("us-east-1")
        pipe_arn = "arn:aws:pipes:us-east-1:000000000000:pipe/PipeName"

        now = time.time()
        expired = now - _ddb._STREAM_RETENTION_SECONDS - 60

        def _record(seq, created_at):
            return {
                "eventID": f"evt-{seq}",
                "eventSource": "aws:dynamodb",
                "dynamodb": {"ApproximateCreationDateTime": int(created_at)},
            }

        _ddb._stream_records[table_name] = [
            _record(0, expired), _record(1, expired), _record(2, now),
        ]
        _pipes._pipes["PipeName"] = {
            "Name": "PipeName",
            "Arn": pipe_arn,
            "Source": source_arn,
            "Target": target_arn,
            "CurrentState": "RUNNING",
            "StartingPosition": "TRIM_HORIZON",
        }
        # The pipe had consumed the first record before the other two expired.
        _pipes._positions[pipe_arn] = 1

        delivered = []
        monkeypatch.setattr(
            _pipes, "_publish_record_to_sns",
            lambda _topic, _pipe, record: delivered.append(record["eventID"]),
        )

        _pipes._poll_once()

        # Resumes at the trim horizon; the surviving record is delivered once.
        assert delivered == ["evt-2"]
        assert _pipes._positions[pipe_arn] == 3
        _pipes._poll_once()
        assert delivered == ["evt-2"]

        # A pipe starting now anchors past everything, trimmed records included.
        assert _pipes._initial_position({
            "Source": source_arn, "StartingPosition": "LATEST",
        }) == 3
        assert _pipes._initial_position({
            "Source": source_arn, "StartingPosition": "TRIM_HORIZON",
        }) == 2
    finally:
        _request_region.reset(region_token)
        _pipes.reset()
        _ddb._stream_records.clear()
        _ddb._stream_trimmed.clear()


# ---------------------------------------------------------------------------
# REST/JSON handler (handle_request) — SDK surface
# ---------------------------------------------------------------------------

ROLE_ARN = "arn:aws:iam::000000000000:role/test-pipe-role"


@pytest.fixture
def handler_env(monkeypatch):
    _pipes.reset()
    monkeypatch.setattr(_pipes, "_ensure_poller", lambda: None)
    # register_pipe computes an initial stream position from DynamoDB; keep it
    # deterministic and decoupled from the DDB store for handler tests.
    monkeypatch.setattr(_pipes, "_initial_position", lambda pipe: 0)
    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    yield
    _pipes.reset()


def _req(method, path, body=None, query=None):
    payload = json.dumps(body or {}).encode() if body is not None else b""
    return asyncio.run(_pipes.handle_request(method, path, {}, payload, query or {}))


def _body(resp):
    return json.loads(resp[2].decode())


def _create(name, desired="RUNNING", **extra):
    body = {
        "Source": _stream_arn("us-east-1"),
        "Target": _topic_arn("us-east-1"),
        "RoleArn": ROLE_ARN,
        "DesiredState": desired,
    }
    body.update(extra)
    return _req("POST", f"/v1/pipes/{name}", body)


def test_create_pipe_returns_lifecycle_shape(handler_env):
    status, _hdrs, _b = _create("p1")
    body = _body((status, _hdrs, _b))
    assert status == 200
    assert body["Arn"] == "arn:aws:pipes:us-east-1:000000000000:pipe/p1"
    assert body["Name"] == "p1"
    assert body["DesiredState"] == "RUNNING"
    assert body["CurrentState"] == "RUNNING"
    assert isinstance(body["CreationTime"], int)
    assert isinstance(body["LastModifiedTime"], int)
    # CreatePipeResponse must NOT carry the full describe shape.
    assert "Source" not in body and "Tags" not in body


def test_create_pipe_reuses_register_pipe(handler_env):
    _create("p1", Tags={"env": "test"}, Description="hi")
    rec = _pipes._pipes.get("p1")
    assert rec is not None
    assert rec["Tags"] == {"env": "test"}
    assert rec["Description"] == "hi"
    assert rec["RoleArn"] == ROLE_ARN


def test_create_pipe_conflict(handler_env):
    _create("p1")
    status, _hdrs, b = _create("p1")
    assert status == 409
    assert _body((status, _hdrs, b))["__type"] == "ConflictException"


def test_list_pipes_summary_shape(handler_env):
    _create("alpha")
    _create("beta", desired="STOPPED")
    status, _hdrs, b = _req("GET", "/v1/pipes")
    assert status == 200
    body = _body((status, _hdrs, b))
    names = [p["Name"] for p in body["Pipes"]]
    assert names == ["alpha", "beta"]
    summary = body["Pipes"][0]
    assert set(summary) >= {
        "Name", "Arn", "DesiredState", "CurrentState", "StateReason",
        "CreationTime", "LastModifiedTime", "Source", "Target",
    }
    assert isinstance(summary["CreationTime"], int)


def test_list_pipes_filters(handler_env):
    _create("alpha")
    _create("beta", desired="STOPPED")
    body = _body(_req("GET", "/v1/pipes", query={"NamePrefix": ["al"]}))
    assert [p["Name"] for p in body["Pipes"]] == ["alpha"]
    body = _body(_req("GET", "/v1/pipes", query={"DesiredState": ["STOPPED"]}))
    assert [p["Name"] for p in body["Pipes"]] == ["beta"]
    body = _body(_req("GET", "/v1/pipes", query={"CurrentState": ["RUNNING"]}))
    assert [p["Name"] for p in body["Pipes"]] == ["alpha"]


def test_list_pipes_limit_paginates(handler_env):
    for n in ("a", "b", "c"):
        _create(n)
    body = _body(_req("GET", "/v1/pipes", query={"Limit": ["2"]}))
    assert [p["Name"] for p in body["Pipes"]] == ["a", "b"]
    assert body["NextToken"] == "c"


def test_describe_pipe_full_shape(handler_env):
    _create("p1", Description="desc", Tags={"k": "v"})
    status, _hdrs, b = _req("GET", "/v1/pipes/p1")
    assert status == 200
    body = _body((status, _hdrs, b))
    assert body["Name"] == "p1"
    assert body["Description"] == "desc"
    assert body["RoleArn"] == ROLE_ARN
    assert body["Source"] == _stream_arn("us-east-1")
    assert body["Target"] == _topic_arn("us-east-1")
    assert body["Tags"] == {"k": "v"}
    assert isinstance(body["CreationTime"], int)


def test_describe_unknown_pipe_not_found(handler_env):
    status, hdrs, b = _req("GET", "/v1/pipes/missing")
    assert status == 404
    body = _body((status, hdrs, b))
    assert body["__type"] == "NotFoundException"
    assert body["message"] == "Pipe missing does not exist."
    assert hdrs["x-amzn-errortype"] == "NotFoundException"


def test_start_stop_pipe(handler_env):
    _create("p1", desired="STOPPED")
    status, _hdrs, b = _req("POST", "/v1/pipes/p1/start")
    assert status == 200
    body = _body((status, _hdrs, b))
    assert body["DesiredState"] == "RUNNING"
    assert body["CurrentState"] == "RUNNING"
    assert _pipes._pipes.get("p1")["CurrentState"] == "RUNNING"

    body = _body(_req("POST", "/v1/pipes/p1/stop"))
    assert body["DesiredState"] == "STOPPED"
    assert _pipes._pipes.get("p1")["CurrentState"] == "STOPPED"


def test_start_unknown_pipe_not_found(handler_env):
    status, _hdrs, b = _req("POST", "/v1/pipes/nope/start")
    assert status == 404
    assert _body((status, _hdrs, b))["__type"] == "NotFoundException"


def test_update_pipe(handler_env):
    _create("p1")
    status, _hdrs, b = _req(
        "PUT", "/v1/pipes/p1", body={"RoleArn": ROLE_ARN, "Description": "new", "DesiredState": "STOPPED"}
    )
    assert status == 200
    assert _body((status, _hdrs, b))["DesiredState"] == "STOPPED"
    rec = _pipes._pipes.get("p1")
    assert rec["Description"] == "new"
    assert rec["CurrentState"] == "STOPPED"


def test_delete_pipe(handler_env):
    _create("p1")
    status, _hdrs, b = _req("DELETE", "/v1/pipes/p1")
    assert status == 200
    body = _body((status, _hdrs, b))
    assert body["DesiredState"] == "DELETED"
    assert body["CurrentState"] == "DELETING"
    assert _pipes._pipes.get("p1") is None


def test_delete_unknown_pipe_not_found(handler_env):
    status, _hdrs, b = _req("DELETE", "/v1/pipes/nope")
    assert status == 404
    assert _body((status, _hdrs, b))["__type"] == "NotFoundException"


def test_lifecycle_create_list_describe_start_stop_delete(handler_env):
    _create("flow", desired="STOPPED")
    assert [p["Name"] for p in _body(_req("GET", "/v1/pipes"))["Pipes"]] == ["flow"]
    assert _body(_req("GET", "/v1/pipes/flow"))["Name"] == "flow"
    assert _body(_req("POST", "/v1/pipes/flow/start"))["CurrentState"] == "RUNNING"
    assert _body(_req("POST", "/v1/pipes/flow/stop"))["CurrentState"] == "STOPPED"
    assert _body(_req("DELETE", "/v1/pipes/flow"))["CurrentState"] == "DELETING"
    assert _body(_req("GET", "/v1/pipes"))["Pipes"] == []


def test_tag_untag_list_tags(handler_env):
    _create("p1", Tags={"a": "1"})
    arn = "arn:aws:pipes:us-east-1:000000000000:pipe/p1"
    enc = quote(arn, safe="")
    body = _body(_req("GET", f"/tags/{enc}"))
    assert body["tags"] == {"a": "1"}

    status, _hdrs, _b = _req("POST", f"/tags/{enc}", body={"tags": {"b": "2"}})
    assert status == 200
    assert _pipes._pipes.get("p1")["Tags"] == {"a": "1", "b": "2"}

    _req("DELETE", f"/tags/{enc}", query={"tagKeys": ["a"]})
    assert _pipes._pipes.get("p1")["Tags"] == {"b": "2"}


CUSTOM_EVENT_BUS_ARN = "arn:aws:events:us-east-1:000000000000:event-busv2/orders"
INVALID_TARGET_MESSAGE = '{"ValidationErrorFields":[{"Name":"Target","Message":"Invalid pipe target ARN"}]}'


def test_create_pipe_refuses_a_custom_event_bus_target(handler_env):
    status, hdrs, b = _create("p1", Target=CUSTOM_EVENT_BUS_ARN)
    assert status == 400
    assert hdrs["x-amzn-errortype"] == "ValidationException"
    assert _body((status, hdrs, b))["message"] == INVALID_TARGET_MESSAGE
    assert _pipes._pipes.get("p1") is None


def test_update_pipe_refuses_a_custom_event_bus_target(handler_env):
    _create("p1")
    status, _hdrs, b = _req("PUT", "/v1/pipes/p1", body={"RoleArn": ROLE_ARN, "Target": CUSTOM_EVENT_BUS_ARN})
    assert status == 400
    assert _body((status, _hdrs, b))["message"] == INVALID_TARGET_MESSAGE
    assert _pipes._pipes.get("p1")["Target"] == _topic_arn("us-east-1")


OTHER_ACCOUNT_BUS_ARN = "arn:aws:events:us-east-1:111111111111:event-bus/orders"
CROSS_ACCOUNT_MESSAGE = (
    '{"ValidationErrorFields":[{"Name":"Target","Message":"Creating cross-account pipe is not permitted."}]}'
)


def test_create_pipe_refuses_another_accounts_event_bus(handler_env):
    status, _hdrs, b = _create("p1", Target=OTHER_ACCOUNT_BUS_ARN)
    assert status == 400
    assert _body((status, _hdrs, b))["message"] == CROSS_ACCOUNT_MESSAGE
    assert _pipes._pipes.get("p1") is None


def test_update_pipe_refuses_another_accounts_event_bus(handler_env):
    _create("p1")
    status, _hdrs, b = _req("PUT", "/v1/pipes/p1", body={"RoleArn": ROLE_ARN, "Target": OTHER_ACCOUNT_BUS_ARN})
    assert status == 400
    assert _body((status, _hdrs, b))["message"] == CROSS_ACCOUNT_MESSAGE
    assert _pipes._pipes.get("p1")["Target"] == _topic_arn("us-east-1")


def test_create_pipe_accepts_an_event_bus_target(handler_env):
    status, _hdrs, _b = _create("p1", Target="arn:aws:events:us-east-1:000000000000:event-bus/orders")
    assert status == 200


EVENT_BUS_ARN = "arn:aws:events:us-east-1:000000000000:event-bus/orders"
LONG_DETAIL_TYPE = "x" * 129
REFUSED_EVENT_BUS_PARAMETERS = {
    "fixed-time": ({"Time": "2026-12-01T12:00:00Z"}, (
        r'[ECMA 262 regex "^\$(\.[\w/_-]+(\[(\d+|\*)\])*)*$" does not match input string "2026-12-01T12:00:00Z"]')),
    "empty-source": ({"Source": ""}, (
        r'[string "" is too short (length: 0, required minimum: 1), ECMA 262 regex '
        r'"(?=[/\.\-_A-Za-z0-9]+)((?!aws\.).*)|(\$(\.[\w/_-]+(\[(\d+|\*)\])*)*)" does not match input string ""]')),
    "long-detail-type": ({"DetailType": LONG_DETAIL_TYPE}, (
        f'[string "{LONG_DETAIL_TYPE}" is too long (length: 129, maximum allowed: 128)]')),
    "resource-not-an-arn": ({"Resources": ["not-an-arn"]}, (
        r'[ECMA 262 regex "^arn:(aws[a-zA-Z0-9-]*):([a-zA-Z0-9\-]+):([a-z]{2,4}((-gov)|(-de)|(-iso([a-z]?)))?'
        r'-[a-z]+(-\d{1})?)?:(\d{12})?:(.+)|(\$(\.[\w/_-]+(\[(\d+|\*)\])*)*)$" does not match input string '
        r'"not-an-arn"]')),
    "eleven-resources": ({"Resources": [f"arn:aws:s3:::r{i}" for i in range(11)]}, (
        "[array is too long: must have at most 10 elements but instance has 11 elements]")),
    "empty-endpoint-id": ({"EndpointId": ""}, (
        r'[string "" is too short (length: 0, required minimum: 1), ECMA 262 regex '
        r'"^[A-Za-z0-9\-]+[\.][A-Za-z0-9\-]+$" does not match input string ""]')),
    "endpoint-id-bad-char": ({"EndpointId": "ab_c.def"}, (
        r'[ECMA 262 regex "^[A-Za-z0-9\-]+[\.][A-Za-z0-9\-]+$" does not match input string "ab_c.def"]')),
    "long-endpoint-id": ({"EndpointId": "a" * 25 + "." + "b" * 25}, (
        f'[string "{"a" * 25}.{"b" * 25}" is too long (length: 51, maximum allowed: 50)]')),
    "endpoint-id-before-detail-type": ({"EndpointId": "nodot", "DetailType": LONG_DETAIL_TYPE}, (
        r'[ECMA 262 regex "^[A-Za-z0-9\-]+[\.][A-Za-z0-9\-]+$" does not match input string "nodot", '
        f'string "{LONG_DETAIL_TYPE}" is too long (length: 129, maximum allowed: 128)]')),
}


@pytest.mark.parametrize("params, message", REFUSED_EVENT_BUS_PARAMETERS.values(),
                         ids=REFUSED_EVENT_BUS_PARAMETERS.keys())
def test_create_pipe_refuses_invalid_event_bus_parameters(handler_env, params, message):
    status, hdrs, b = _create("p1", Target=EVENT_BUS_ARN, **_bus_parameters(**params))
    assert status == 400
    assert hdrs["x-amzn-errortype"] == "ValidationException"
    assert _body((status, hdrs, b))["message"] == message
    assert _pipes._pipes.get("p1") is None


@pytest.mark.parametrize("params, message", REFUSED_EVENT_BUS_PARAMETERS.values(),
                         ids=REFUSED_EVENT_BUS_PARAMETERS.keys())
def test_update_pipe_refuses_invalid_event_bus_parameters(handler_env, params, message):
    _create("p1", Target=EVENT_BUS_ARN)
    status, _hdrs, b = _req("PUT", "/v1/pipes/p1", body={"RoleArn": ROLE_ARN, **_bus_parameters(**params)})
    assert status == 400
    assert _body((status, _hdrs, b))["message"] == message
    assert "TargetParameters" not in _pipes._pipes.get("p1")


def test_create_pipe_accepts_a_fixed_aws_source(handler_env):
    """The Source pattern lets `aws.capture` through; PutEvents refuses it at delivery instead."""
    status, _hdrs, _b = _create("p1", Target=EVENT_BUS_ARN, **_bus_parameters(Source="aws.capture"))
    assert status == 200


BATCH_SIZE_MESSAGE = (
    '{"ValidationErrorFields":[{"Name":"BatchSize","Message":'
    '"The configured batch size 25 is greater than the max supported batch size 10 for target events."}]}'
)


def _stream_parameters(batch_size):
    return {"SourceParameters": {"DynamoDBStreamParameters": {"StartingPosition": "TRIM_HORIZON",
                                                              "BatchSize": batch_size}}}


def test_create_pipe_refuses_an_event_bus_target_batch_size_over_ten(handler_env):
    status, _hdrs, b = _create("p1", Target=EVENT_BUS_ARN, **_stream_parameters(25))
    assert status == 400
    assert _body((status, _hdrs, b))["message"] == BATCH_SIZE_MESSAGE
    assert _pipes._pipes.get("p1") is None


def test_create_pipe_defaults_an_event_bus_target_batch_size_to_ten(handler_env):
    _create("p1", Target=EVENT_BUS_ARN,
            SourceParameters={"DynamoDBStreamParameters": {"StartingPosition": "TRIM_HORIZON"}})
    described = _body(_req("GET", "/v1/pipes/p1"))
    assert described["SourceParameters"]["DynamoDBStreamParameters"]["BatchSize"] == 10


def test_create_pipe_accepts_an_event_bus_target_batch_size_of_ten(handler_env):
    status, _hdrs, _b = _create("p1", Target=EVENT_BUS_ARN, **_stream_parameters(10))
    assert status == 200


def test_update_pipe_refuses_raising_an_event_bus_target_batch_size_over_ten(handler_env):
    _create("p1", Target=EVENT_BUS_ARN, **_stream_parameters(10))
    status, _hdrs, b = _req("PUT", "/v1/pipes/p1", body={
        "RoleArn": ROLE_ARN, "SourceParameters": {"DynamoDBStreamParameters": {"BatchSize": 25}}})
    assert status == 400
    assert _body((status, _hdrs, b))["message"] == BATCH_SIZE_MESSAGE
    assert _pipes._pipes.get("p1")["SourceParameters"]["DynamoDBStreamParameters"]["BatchSize"] == 10


def test_update_pipe_refuses_an_event_bus_target_for_a_batch_size_over_ten(handler_env):
    _create("p1", **_stream_parameters(25))
    status, _hdrs, b = _req("PUT", "/v1/pipes/p1", body={"RoleArn": ROLE_ARN, "Target": EVENT_BUS_ARN})
    assert status == 400
    assert _body((status, _hdrs, b))["message"] == BATCH_SIZE_MESSAGE
    assert _pipes._pipes.get("p1")["Target"] == _topic_arn("us-east-1")


LONG_PATTERN = json.dumps({"eventName": ["x" * 4078]})
REFUSED_FILTER_CRITERIA = {
    "unknown-operator": (_filters({"eventName": [{"bogus": "INSERT"}]}), (
        '{"ValidationErrorFields":[{"Name":"Pattern","Message":'
        '"Invalid Event Pattern. Reason: Unrecognized match type bogus."}]}')),
    "empty-pattern": ({"Filters": [{"Pattern": ""}]}, (
        '{"ValidationErrorFields":[{"Name":"Pattern","Message":"Invalid Event Pattern. Reason: ."}]}')),
    "pattern-4097-characters": ({"Filters": [{"Pattern": LONG_PATTERN}]}, (
        f'[string "{LONG_PATTERN}" is too long (length: 4097, maximum allowed: 4096)]')),
    "six-filters": (_filters(*({"eventName": [f"E{i}"]} for i in range(6))), (
        "[array is too long: must have at most 5 elements but instance has 6 elements]")),
}


@pytest.mark.parametrize("criteria, message", REFUSED_FILTER_CRITERIA.values(), ids=REFUSED_FILTER_CRITERIA.keys())
def test_create_pipe_refuses_invalid_filter_criteria(handler_env, criteria, message):
    status, hdrs, b = _create("p1", SourceParameters={"FilterCriteria": criteria})
    assert (status, hdrs["x-amzn-errortype"]) == (400, "ValidationException")
    assert _body((status, hdrs, b))["message"] == message
    assert _pipes._pipes.get("p1") is None


@pytest.mark.parametrize("criteria, message", REFUSED_FILTER_CRITERIA.values(), ids=REFUSED_FILTER_CRITERIA.keys())
def test_update_pipe_refuses_invalid_filter_criteria(handler_env, criteria, message):
    _create("p1")
    status, _hdrs, b = _req("PUT", "/v1/pipes/p1", body={"RoleArn": ROLE_ARN,
                                                         "SourceParameters": {"FilterCriteria": criteria}})
    assert status == 400
    assert _body((status, _hdrs, b))["message"] == message
    assert "SourceParameters" not in _pipes._pipes.get("p1")


def test_create_pipe_refuses_a_filter_that_is_not_json(handler_env):
    """AWS gives its JSON parser's own reason, which MiniStack does not reproduce."""
    status, _hdrs, b = _create("p1", SourceParameters={"FilterCriteria": {"Filters": [{"Pattern": "{not json"}]}})
    assert status == 400
    [field] = json.loads(_body((status, _hdrs, b))["message"])["ValidationErrorFields"]
    assert field["Name"] == "Pattern"
    assert field["Message"].startswith("Invalid Event Pattern. Reason: ")


def test_update_pipe_keeps_the_filter_until_it_is_emptied(handler_env):
    _create("p1", SourceParameters={"DynamoDBStreamParameters": {
        "StartingPosition": "TRIM_HORIZON", "BatchSize": 10, "MaximumRetryAttempts": 1}})
    criteria = _filters({"eventName": ["INSERT"]})

    _req("PUT", "/v1/pipes/p1", body={"RoleArn": ROLE_ARN, "SourceParameters": {"FilterCriteria": criteria}})
    _req("PUT", "/v1/pipes/p1", body={"RoleArn": ROLE_ARN, "SourceParameters": {
        "DynamoDBStreamParameters": {"BatchSize": 5}}})
    assert _body(_req("GET", "/v1/pipes/p1"))["SourceParameters"] == {
        "FilterCriteria": criteria, "DynamoDBStreamParameters": {"BatchSize": 5, "StartingPosition": "TRIM_HORIZON"}}

    _req("PUT", "/v1/pipes/p1", body={"RoleArn": ROLE_ARN, "SourceParameters": {"FilterCriteria": {"Filters": []}}})
    assert "FilterCriteria" not in _body(_req("GET", "/v1/pipes/p1"))["SourceParameters"]


def test_create_pipe_keeps_no_empty_filter_or_template(handler_env):
    _create("p1", Target=EVENT_BUS_ARN, SourceParameters={"FilterCriteria": {"Filters": []}},
            TargetParameters={"InputTemplate": ""})
    described = _body(_req("GET", "/v1/pipes/p1"))
    assert "FilterCriteria" not in described["SourceParameters"]
    assert "InputTemplate" not in described.get("TargetParameters", {})
    assert described["TargetParameters"] == {}


def test_create_pipe_refuses_an_input_template_over_8192_characters(handler_env):
    template = '{"x": "' + "y" * 8184 + '"}'
    status, _hdrs, b = _create("p1", Target=EVENT_BUS_ARN, TargetParameters={"InputTemplate": template})
    assert status == 400
    assert _body((status, _hdrs, b))["message"] == (
        f'[string "{template}" is too long (length: 8193, maximum allowed: 8192)]')


def test_list_tags_unknown_arn_not_found(handler_env):
    enc = quote("arn:aws:pipes:us-east-1:000000000000:pipe/ghost", safe="")
    status, _hdrs, b = _req("GET", f"/tags/{enc}")
    assert status == 404
    assert _body((status, _hdrs, b))["__type"] == "NotFoundException"


def test_pipe_refuses_sns_fifo_target():
    import uuid

    import boto3
    from botocore.exceptions import ClientError
    from conftest import ENDPOINT
    kw = dict(endpoint_url=ENDPOINT, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    pipes, sqs = boto3.client("pipes", **kw), boto3.client("sqs", **kw)
    name = f"fifo-target-{uuid.uuid4().hex[:8]}"
    qarn = sqs.get_queue_attributes(QueueUrl=sqs.create_queue(QueueName=name)["QueueUrl"],
                                    AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    with pytest.raises(ClientError) as exc:
        pipes.create_pipe(Name=name, Source=qarn, RoleArn="arn:aws:iam::000000000000:role/r",
                          Target=f"arn:aws:sns:us-east-1:000000000000:{name}.fifo")
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == "SNS FIFO topics are not supported as a pipe target."


def test_pipe_delivers_dynamodb_stream_records_to_an_event_bus():
    import uuid

    import boto3
    from conftest import ENDPOINT
    kw = dict(endpoint_url=ENDPOINT, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    ddb, events, sqs, pipes = (boto3.client(s, **kw) for s in ("dynamodb", "events", "sqs", "pipes"))
    name = f"pipe-bus-{uuid.uuid4().hex[:8]}"

    stream_arn = ddb.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"},
    )["TableDescription"]["LatestStreamArn"]
    bus_arn = events.create_event_bus(Name=name)["EventBusArn"]
    queue_url = sqs.create_queue(QueueName=name)["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    events.put_rule(Name=name, EventBusName=name, EventPattern=json.dumps({"source": [f"Pipe {name}"]}))
    events.put_targets(Rule=name, EventBusName=name, Targets=[{"Id": "q", "Arn": queue_arn}])
    try:
        pipes.create_pipe(
            Name=name, RoleArn="arn:aws:iam::000000000000:role/r", Source=stream_arn, Target=bus_arn,
            SourceParameters={"DynamoDBStreamParameters": {"StartingPosition": "LATEST"}},
        )
        ddb.put_item(TableName=name, Item={"pk": {"S": "order-1"}})

        messages = []
        deadline = time.time() + 15
        while not messages and time.time() < deadline:
            messages = sqs.receive_message(QueueUrl=queue_url, WaitTimeSeconds=1).get("Messages", [])

        assert messages, "the stream record never reached the bus rule's queue"
        event = json.loads(messages[0]["Body"])
        assert event["source"] == f"Pipe {name}"
        assert event["detail-type"] == "Event from aws:dynamodb"
        assert event["detail"]["eventName"] == "INSERT"
        assert event["detail"]["dynamodb"]["NewImage"] == {"pk": {"S": "order-1"}}
    finally:
        pipes.delete_pipe(Name=name)
        events.remove_targets(Rule=name, EventBusName=name, Ids=["q"])
        events.delete_rule(Name=name, EventBusName=name)
        events.delete_event_bus(Name=name)
        sqs.delete_queue(QueueUrl=queue_url)
        ddb.delete_table(TableName=name)
