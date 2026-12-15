import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError
from conftest import make_client

ACCOUNT = "000000000000"
DEFS = [{"FeatureName": "id", "FeatureType": "String"}, {"FeatureName": "et", "FeatureType": "String"},
        {"FeatureName": "score", "FeatureType": "Fractional"}, {"FeatureName": "n", "FeatureType": "Integral"},
        {"FeatureName": "label", "FeatureType": "String"}]


def _err(exc):
    return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]


def _ts(seconds=0):
    return (datetime.now(timezone.utc).replace(microsecond=0) + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _name(prefix):
    return f"{prefix}-{uuid.uuid4().hex[:6]}"


def _group(sagemaker, name, **kw):
    kw.setdefault("OnlineStoreConfig", {"EnableOnlineStore": True})
    return sagemaker.create_feature_group(FeatureGroupName=name, RecordIdentifierFeatureName="id",
                                          EventTimeFeatureName="et", FeatureDefinitions=DEFS, **kw)


def _until_created(sagemaker, name):
    deadline = time.time() + 10
    while sagemaker.describe_feature_group(FeatureGroupName=name)["FeatureGroupStatus"] == "Creating":
        assert time.time() < deadline
        time.sleep(0.2)


def _rec(rid, et, **values):
    return [{"FeatureName": "id", "ValueAsString": rid}, {"FeatureName": "et", "ValueAsString": et}] + \
        [{"FeatureName": k, "ValueAsString": v} for k, v in values.items()]


def test_create_feature_group_validation(sagemaker):
    raw = make_client("sagemaker", {"parameter_validation": False})
    base = {"RecordIdentifierFeatureName": "id", "EventTimeFeatureName": "et", "FeatureDefinitions": DEFS,
            "OnlineStoreConfig": {"EnableOnlineStore": True}}
    cases = [
        ({"FeatureGroupName": "bad_name!"}, "1 validation error detected: Value 'bad_name!' at 'featureGroupName' failed to "
         "satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9]([_-]*[a-zA-Z0-9]){0,63}"),
        ({"OnlineStoreConfig": {"EnableOnlineStore": True, "StorageType": "Nope"}}, "1 validation error detected: Value "
         "'Nope' at 'onlineStoreConfig.storageType' failed to satisfy constraint: Member must satisfy enum value set: "
         "[InMemory, Standard, Standard_V2]"),
        ({"OnlineStoreConfig": None}, "Validation Error: OnlineStore and OfflineStore cannot be both disabled. Please "
         "enable at least one of them and retry the request."),
        ({"RecordIdentifierFeatureName": "nope"}, "Validation Error: RecordIdentifierFeatureName is not found in names of "
         "FeatureDefinitions."),
        ({"FeatureDefinitions": [{"FeatureName": "id", "FeatureType": "String"}, {"FeatureName": "et", "FeatureType": "Integral"}]},
         "Validation Error: invalid event time et feature type provided Integral. Event time type should be either "
         "Fractional(Unix timestamp in seconds) or String (ISO-8601 format) type"),
        ({"FeatureDefinitions": DEFS + [{"FeatureName": "n", "FeatureType": "String"}]},
         "Validation Error: FeatureDefinitions cannot have duplicate feature names."),
        ({"FeatureDefinitions": DEFS + [{"FeatureName": "is_deleted", "FeatureType": "String"}]},
         "Validation Error: FeatureName: [is_deleted] is a reserved name of SageMaker FeatureStore. Please select another "
         "FeatureName and retry the request. Full list of SageMaker FeatureStore reserved names: [is_deleted, write_time, "
         "api_invocation_time]"),
        ({"OfflineStoreConfig": {"S3StorageConfig": {"S3Uri": "s3://b/offline"}}},
         "Validation Error: roleArn needs to be provided if OfflineStore is enabled."),
    ]
    for override, message in cases:
        kwargs = {"FeatureGroupName": _name("v"), **base, **override}
        kwargs = {k: v for k, v in kwargs.items() if v is not None}
        with pytest.raises(ClientError) as e:
            raw.create_feature_group(**kwargs)
        assert _err(e) == ("ValidationException", message), override
    name = _name("x2")
    sagemaker.create_feature_group(FeatureGroupName=name, RecordIdentifierFeatureName="id", EventTimeFeatureName="et",
                                   FeatureDefinitions=[{"FeatureName": "id", "FeatureType": "String"},
                                                       {"FeatureName": "et", "FeatureType": "Fractional"}],
                                   OnlineStoreConfig={"EnableOnlineStore": True})
    with pytest.raises(ClientError) as e:
        sagemaker.describe_feature_group(FeatureGroupName="nope-fs")
    assert _err(e) == ("ResourceNotFound", "Resource Not Found: Amazon SageMaker can't find a FeatureGroup with name nope-fs")


def test_feature_group_lifecycle(sagemaker):
    name = _name("fg1")
    arn = _group(sagemaker, name, Description="g1", Tags=[{"Key": "team", "Value": "x"}])["FeatureGroupArn"]
    assert arn == f"arn:aws:sagemaker:us-east-1:{ACCOUNT}:feature-group/{name}"
    with pytest.raises(ClientError) as e:
        _group(sagemaker, name)
    assert _err(e) == ("ResourceInUse", f"Resource Already Exists: FeatureGroup with name {name} already exists. "
                                        "Choose a different name.")
    with pytest.raises(ClientError) as e:
        sagemaker.delete_feature_group(FeatureGroupName=name)
    assert _err(e) == ("ValidationException", f"Validation Error: FeatureGroup with name {name} cannot be deleted, because "
                                              "FeatureGroupStatus is 'CREATING'.")
    _until_created(sagemaker, name)
    d = sagemaker.describe_feature_group(FeatureGroupName=name)
    assert d["FeatureGroupStatus"] == "Created" and d["OnlineStoreConfig"] == {"EnableOnlineStore": True}
    assert d["ThroughputConfig"] == {"ThroughputMode": "OnDemand"} and d["OnlineStoreTotalSizeBytes"] == 0
    assert d["Description"] == "g1" and [f["FeatureName"] for f in d["FeatureDefinitions"]] == ["id", "et", "score", "n", "label"]

    off = _name("fg3")
    _group(sagemaker, off, OnlineStoreConfig={"EnableOnlineStore": False}, RoleArn=f"arn:aws:iam::{ACCOUNT}:role/r",
           OfflineStoreConfig={"S3StorageConfig": {"S3Uri": "s3://bkt/offline"}, "DisableGlueTableCreation": True})
    d3 = sagemaker.describe_feature_group(FeatureGroupName=off)
    assert "OnlineStoreConfig" not in d3 and "OnlineStoreTotalSizeBytes" not in d3
    created = int(d3["CreationTime"].timestamp())
    assert d3["OfflineStoreConfig"]["S3StorageConfig"]["ResolvedOutputS3Uri"] == \
        f"s3://bkt/offline/{ACCOUNT}/sagemaker/us-east-1/offline-store/{off}-{created}/data"

    page = sagemaker.list_feature_groups(NameContains=name[4:], MaxResults=1, SortBy="Name", SortOrder="Ascending")
    assert [g["FeatureGroupName"] for g in page["FeatureGroupSummaries"]] == [name]
    with pytest.raises(ClientError) as e:
        make_client("sagemaker", {"parameter_validation": False}).list_feature_groups(SortBy="Nope")
    assert _err(e) == ("ValidationException", "1 validation error detected: Value 'Nope' at 'sortBy' failed to satisfy "
                       "constraint: Member must satisfy enum value set: [Name, CreationTime, OfflineStoreStatus, FeatureGroupStatus]")

    meta = sagemaker.describe_feature_metadata(FeatureGroupName=name, FeatureName="score")
    assert meta["FeatureType"] == "Fractional" and meta["Parameters"] == [] and "Description" not in meta
    with pytest.raises(ClientError) as e:
        sagemaker.describe_feature_metadata(FeatureGroupName=name, FeatureName="nope")
    assert _err(e) == ("ResourceNotFound", f"Resource Not Found: Amazon SageMaker can't find a Feature with name nope in "
                                           f"FeatureGroup {name}.")
    sagemaker.update_feature_metadata(FeatureGroupName=name, FeatureName="score", Description="d",
                                      ParameterAdditions=[{"Key": "k", "Value": "v"}])
    sagemaker.update_feature_metadata(FeatureGroupName=name, FeatureName="score", ParameterRemovals=["missing"])
    meta = sagemaker.describe_feature_metadata(FeatureGroupName=name, FeatureName="score")
    assert meta["Description"] == "d" and meta["Parameters"] == [{"Key": "k", "Value": "v"}]

    sagemaker.update_feature_group(FeatureGroupName=name, FeatureAdditions=[{"FeatureName": "extra", "FeatureType": "String"}])
    with pytest.raises(ClientError) as e:
        sagemaker.update_feature_group(FeatureGroupName=name, FeatureAdditions=[{"FeatureName": "score", "FeatureType": "String"}])
    assert _err(e) == ("ValidationException", "Validation Error: Feature [score] already exists.")
    sagemaker.update_feature_group(FeatureGroupName=name, OnlineStoreConfig={"TtlDuration": {"Unit": "Days", "Value": 1}})
    sagemaker.update_feature_group(FeatureGroupName=name, OnlineStoreConfig={"StorageType": "Standard_V2"})
    d = sagemaker.describe_feature_group(FeatureGroupName=name)
    assert d["LastUpdateStatus"] == {"Status": "Successful"} and d["FeatureDefinitions"][-1]["FeatureName"] == "extra"
    assert d["OnlineStoreConfig"] == {"EnableOnlineStore": True, "TtlDuration": {"Unit": "Days", "Value": 1},
                                      "StorageType": "Standard_V2"}

    assert sagemaker.list_tags(ResourceArn=arn)["Tags"] == [{"Key": "team", "Value": "x"}]
    assert sagemaker.add_tags(ResourceArn=arn, Tags=[{"Key": "k2", "Value": "v2"}])["Tags"] == [{"Key": "k2", "Value": "v2"}]
    sagemaker.delete_tags(ResourceArn=arn, TagKeys=["team"])
    assert sagemaker.list_tags(ResourceArn=arn)["Tags"] == [{"Key": "k2", "Value": "v2"}]
    missing = f"arn:aws:sagemaker:us-east-1:{ACCOUNT}:feature-group/nope-fs"
    with pytest.raises(ClientError) as e:
        sagemaker.list_tags(ResourceArn=missing)
    assert _err(e) == ("ValidationException", "Resource Not Found: Amazon SageMaker can't find a FeatureGroup with name nope-fs ")

    sagemaker.delete_feature_group(FeatureGroupName=name)
    with pytest.raises(ClientError) as e:
        sagemaker.delete_feature_group(FeatureGroupName=name)
    assert _err(e) == ("ResourceNotFound", f"Resource Not Found: Amazon SageMaker can't find a FeatureGroup with name {name}")


def test_records(sagemaker, featurestore):
    name, off = _name("fg1"), _name("fg3")
    _group(sagemaker, name, OnlineStoreConfig={"EnableOnlineStore": True, "TtlDuration": {"Unit": "Days", "Value": 1}})
    _group(sagemaker, off, OnlineStoreConfig={"EnableOnlineStore": False}, RoleArn=f"arn:aws:iam::{ACCOUNT}:role/r",
           OfflineStoreConfig={"S3StorageConfig": {"S3Uri": "s3://bkt/offline"}})
    missing_arn = f"arn:aws:sagemaker:us-east-1:{ACCOUNT}:feature-group/nope-fs"
    with pytest.raises(ClientError) as e:
        featurestore.get_record(FeatureGroupName="nope-fs", RecordIdentifierValueAsString="a")
    assert _err(e) == ("ValidationError", f"Resource Not Found: Amazon SageMaker can't find a FeatureGroup with name [{missing_arn}].")
    assert "Record" not in featurestore.get_record(FeatureGroupName=name, RecordIdentifierValueAsString="none")

    t0 = _ts()
    bad = [
        ([{"FeatureName": "id", "ValueAsString": "a"}], "Validation Error: Provided Record doesn't contain a required "
         "FeatureValue. Provide a FeatureValue with the name [et]."),
        (_rec("a", "not-a-time"), "Validation Error: Unable to parse the value provided for the EventTime timestamp. String "
         "EventTime FeatureValues must be an ISO-8601 string in the format(s) [yyyy-MM-dd'T'HH:mm:ssZ, yyyy-MM-dd'T'HH:mm:ss.SSSZ]."),
        (_rec("a", "1796599701"), "Validation Error: Unable to parse the value provided for the EventTime timestamp. String "
         "EventTime FeatureValues must be an ISO-8601 string in the format(s) [yyyy-MM-dd'T'HH:mm:ssZ, yyyy-MM-dd'T'HH:mm:ss.SSSZ]."),
        (_rec("a", t0, n="1.5"), "Validation Error: Attempted to parse the feature value for the feature named [n] into a "
         "FeatureValue of type Integral. The provided value must be within the range of a 64 bit signed integer."),
        (_rec("a", t0, score="x"), "Validation Error: Attempted to parse the feature value for the feature named [score] into "
         "a FeatureValue of type Fractional. The provided value must be within the range of a double precision floating "
         "point number defined by the IEEE 754 standard. The input format can be in either decimal form or scientific notation."),
        (_rec("a", t0, nope="1"), f"Validation Error: Provided values for Feature(s) [nope] which don't exist in FeatureGroup [{name}]."),
        (_rec("a", t0, n="1") + [{"FeatureName": "n", "ValueAsString": "2"}], "Validation Error: Provided values for "
         "Feature(s) [n] multiple times. Specify each feature value once per request."),
        (_rec("a", t0) + [{"FeatureName": "label", "ValueAsStringList": ["x"]}], "Validation Error: ValueAsString required "
         "for feature [label]."),
    ]
    for record, message in bad:
        with pytest.raises(ClientError) as e:
            featurestore.put_record(FeatureGroupName=name, Record=record)
        assert _err(e) == ("ValidationError", message), record

    featurestore.put_record(FeatureGroupName=name, Record=_rec("a+b/c=d", t0, score="0.5", n="3", label=""))
    got = featurestore.get_record(FeatureGroupName=name, RecordIdentifierValueAsString="a+b/c=d", ExpirationTimeResponse="Enabled")
    assert got["Record"][-1] == {"FeatureName": "label", "ValueAsString": ""}
    assert got["ExpiresAt"] == (datetime.strptime(t0, "%Y-%m-%dT%H:%M:%SZ") + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    with pytest.raises(ClientError) as e:
        featurestore.get_record(FeatureGroupName=name, RecordIdentifierValueAsString="a+b/c=d", FeatureNames=["nope"])
    assert _err(e) == ("ValidationError", f"Validation Error: Provided FeatureName(s) [nope] doesn't exist in FeatureGroup [{name}].")

    t1 = _ts(30)
    featurestore.put_record(FeatureGroupName=name, Record=_rec("a+b/c=d", t1, score="0.7"))
    featurestore.put_record(FeatureGroupName=name, Record=_rec("a+b/c=d", t0, score="0.1"))
    featurestore.put_record(FeatureGroupName=name, Record=_rec("a+b/c=d", t1, score="0.8"))
    assert featurestore.get_record(FeatureGroupName=name, RecordIdentifierValueAsString="a+b/c=d")["Record"] == \
        _rec("a+b/c=d", t1, score="0.8")

    with pytest.raises(ClientError) as e:
        featurestore.put_record(FeatureGroupName=name, Record=_rec("x", t0), TargetStores=["OfflineStore"])
    assert _err(e) == ("ValidationError", "Validation Error: Provided TargetStores: [OfflineStore] aren't enabled.")
    featurestore.put_record(FeatureGroupName=off, Record=_rec("x", t0))
    with pytest.raises(ClientError) as e:
        featurestore.get_record(FeatureGroupName=off, RecordIdentifierValueAsString="x")
    assert _err(e) == ("ValidationError", f"Validation Error: OnlineStore must be enabled for FeatureGroup [{off}] to GetRecord.")
    with pytest.raises(ClientError) as e:
        featurestore.list_records(FeatureGroupName=off)
    assert _err(e) == ("ValidationError", f"Validation Error: OnlineStore must be enabled for FeatureGroup [{off}] to GetRecord.")

    # UpdateRecord
    with pytest.raises(ClientError) as e:
        featurestore.update_record(FeatureGroupName=name, RecordIdentifierValueAsString="a+b/c=d", Features=[{"FeatureName": "n", "ValueAsString": "4"}])
    assert _err(e) == ("ValidationError", "Validation Error: EventTime is required when TtlDuration is specified or when the "
                       "feature group has a default TTL configured. Include the EventTime feature in the Features list.")
    with pytest.raises(ClientError) as e:
        featurestore.update_record(FeatureGroupName=name, RecordIdentifierValueAsString="a+b/c=d",
                                   Features=[{"FeatureName": "id", "ValueAsString": "z"}])
    assert _err(e) == ("ValidationError", "Validation Error: The record identifier feature cannot be updated.")
    with pytest.raises(ClientError) as e:
        featurestore.update_record(FeatureGroupName=name, RecordIdentifierValueAsString="nope",
                                   Features=[{"FeatureName": "et", "ValueAsString": t1}])
    assert _err(e) == ("ResourceNotFound", "Record Not Found: Record not found with record identifier [nope].")
    assert e.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    with pytest.raises(ClientError) as e:
        featurestore.update_record(FeatureGroupName=name, RecordIdentifierValueAsString="a+b/c=d",
                                   Features=[{"FeatureName": "et", "ValueAsString": t0}])
    assert _err(e) == ("ConflictException", "Update rejected: the provided EventTime is older than the record's current "
                       "EventTime. The record was not modified.")
    t2 = _ts(60)
    featurestore.update_record(FeatureGroupName=name, RecordIdentifierValueAsString="a+b/c=d",
                               Features=[{"FeatureName": "et", "ValueAsString": t2}, {"FeatureName": "n", "ValueAsString": "4"}])
    assert featurestore.get_record(FeatureGroupName=name, RecordIdentifierValueAsString="a+b/c=d")["Record"] == \
        _rec("a+b/c=d", t2, score="0.8", n="4")

    # Batches
    out = featurestore.batch_write_record(Entries=[
        {"FeatureGroupName": name, "Record": _rec("b1", t0, n="1")},
        {"FeatureGroupName": name, "Record": _rec("b2", t0, n="2")},
        {"FeatureGroupName": "nope-fs", "Record": _rec("b3", t0)},
        {"FeatureGroupName": name, "Record": _rec("b4", t0, nope="1")},
    ])
    assert out["UnprocessedEntries"] == [] and [(x["ErrorCode"], x["ErrorMessage"]) for x in out["Errors"]] == [
        ("ValidationError", f"Resource Not Found: Amazon SageMaker can't find a FeatureGroup with name [{missing_arn}]."),
        ("ValidationError", "Validation Error: Provided values for Feature(s) contain invalid entries which don't exist in "
                            f"FeatureGroup [{name}]."),
    ]
    with pytest.raises(ClientError) as e:
        featurestore.batch_write_record(Entries=[{"FeatureGroupName": name, "Record": _rec("b7", t0)},
                                                 {"FeatureGroupName": name, "Record": _rec("b7", t0)}])
    assert _err(e) == ("ValidationError", f"Validation Error: Duplicate record identifier 'b7' found in feature group '{name}'. "
                       "Each record within a feature group must have a unique record identifier.")
    with pytest.raises(ClientError) as e:
        make_client("sagemaker-featurestore-runtime", {"parameter_validation": False}).batch_write_record(Entries=[])
    assert _err(e) == ("ValidationException", "1 validation error detected: Value '[]' at 'entries' failed to satisfy "
                       "constraint: Member must have length greater than or equal to 1")
    got = featurestore.batch_get_record(Identifiers=[
        {"FeatureGroupName": name, "RecordIdentifiersValueAsString": ["b2", "b1", "b1", "nope"], "FeatureNames": ["n"]},
        {"FeatureGroupName": "nope-fs", "RecordIdentifiersValueAsString": ["b1"]}])
    assert got["Records"] == [
        {"FeatureGroupName": name, "RecordIdentifierValueAsString": "b2", "Record": [{"FeatureName": "n", "ValueAsString": "2"}]},
        {"FeatureGroupName": name, "RecordIdentifierValueAsString": "b1", "Record": [{"FeatureName": "n", "ValueAsString": "1"}]}]
    assert got["Errors"] == [{"FeatureGroupName": "nope-fs", "RecordIdentifierValueAsString": "b1", "ErrorCode": "ValidationError",
                              "ErrorMessage": f"Resource Not Found: Amazon SageMaker can't find a FeatureGroup with name [{missing_arn}]."}]

    # ListRecords and deletes
    ids = featurestore.list_records(FeatureGroupName=name)["RecordIdentifiers"]
    assert sorted(ids) == ["a+b/c=d", "b1", "b2"]
    first = featurestore.list_records(FeatureGroupName=name, MaxResults=2)
    assert len(first["RecordIdentifiers"]) == 2 and first["NextToken"]
    featurestore.delete_record(FeatureGroupName=name, RecordIdentifierValueAsString="b1", EventTime=_ts(-3600))
    assert "Record" in featurestore.get_record(FeatureGroupName=name, RecordIdentifierValueAsString="b1")
    featurestore.delete_record(FeatureGroupName=name, RecordIdentifierValueAsString="b1", EventTime=t1)
    assert "Record" not in featurestore.get_record(FeatureGroupName=name, RecordIdentifierValueAsString="b1")
    assert "b1" not in featurestore.list_records(FeatureGroupName=name)["RecordIdentifiers"]
    assert "b1" in featurestore.list_records(FeatureGroupName=name, IncludeSoftDeletedRecords=True)["RecordIdentifiers"]
    featurestore.put_record(FeatureGroupName=name, Record=_rec("b1", t0, n="9"))
    assert "Record" not in featurestore.get_record(FeatureGroupName=name, RecordIdentifierValueAsString="b1")
    featurestore.delete_record(FeatureGroupName=name, RecordIdentifierValueAsString="b2", EventTime=t1, DeletionMode="HardDelete")
    assert "b2" not in featurestore.list_records(FeatureGroupName=name, IncludeSoftDeletedRecords=True)["RecordIdentifiers"]
    featurestore.delete_record(FeatureGroupName=name, RecordIdentifierValueAsString="none", EventTime=t1)
    with pytest.raises(ClientError) as e:
        make_client("sagemaker-featurestore-runtime", {"parameter_validation": False}).delete_record(
            FeatureGroupName=name, RecordIdentifierValueAsString="b1", EventTime=t1, DeletionMode="Nope")
    assert _err(e) == ("ValidationException", "1 validation error detected: Value 'Nope' at 'deletionMode' failed to satisfy "
                       "constraint: Member must satisfy enum value set: [SoftDelete, HardDelete]")


def test_record_ttl_expiry(sagemaker, featurestore):
    name = _name("ttl")
    _group(sagemaker, name)
    et = datetime.now(timezone.utc) - timedelta(seconds=58)
    featurestore.put_record(FeatureGroupName=name, Record=_rec("t", et.strftime("%Y-%m-%dT%H:%M:%SZ")),
                            TtlDuration={"Unit": "Minutes", "Value": 1})
    got = featurestore.get_record(FeatureGroupName=name, RecordIdentifierValueAsString="t", ExpirationTimeResponse="Enabled")
    assert got["ExpiresAt"].endswith(".000Z")
    time.sleep(3)
    assert "Record" not in featurestore.get_record(FeatureGroupName=name, RecordIdentifierValueAsString="t")


def _raw_err(exc):
    r = exc.value.response
    return r["ResponseMetadata"]["HTTPStatusCode"], r["Error"]["Code"], r["Error"]["Message"]


def test_runtime_validation_and_batches(sagemaker, featurestore):
    pattern = ("(arn:aws[a-z\\-]*:sagemaker:[a-z0-9\\-]*:[0-9]{12}:feature-group/)?([a-zA-Z0-9]([-_]*[a-zA-Z0-9]){0,63})")
    bad = "not a valid name!!"
    raw = make_client("sagemaker-featurestore-runtime", {"parameter_validation": False})
    for call, field in [
        (lambda: raw.get_record(FeatureGroupName=bad, RecordIdentifierValueAsString="x"), "featureGroupName"),
        (lambda: raw.batch_get_record(Identifiers=[{"FeatureGroupName": bad, "RecordIdentifiersValueAsString": ["x"]}]),
         "identifiers.1.member.featureGroupName"),
        (lambda: raw.batch_write_record(Entries=[{"FeatureGroupName": bad, "Record": _rec("a", _ts())}]),
         "entries.1.member.featureGroupName"),
    ]:
        with pytest.raises(ClientError) as e:
            call()
        assert _raw_err(e) == (400, "ValidationException", f"1 validation error detected: Value '{bad}' at '{field}' failed to "
                                                           f"satisfy constraint: Member must satisfy regular expression pattern: {pattern}")
    with pytest.raises(ClientError) as e:
        raw.list_records(FeatureGroupName=_name("nofg"), MaxResults=101)
    assert _raw_err(e)[2] == ("1 validation error detected: Value '101' at 'maxResults' failed to satisfy constraint: "
                              "Member must have value less than or equal to 100")

    name = _name("fgv")
    _group(sagemaker, name)
    _until_created(sagemaker, name)
    stamp = "2024-03-15T12:30:45.123456Z"
    featurestore.put_record(FeatureGroupName=name, Record=_rec("a", stamp, label="x"))
    featurestore.put_record(FeatureGroupName=name, Record=_rec("b", _ts(), label="y"))
    assert {f["FeatureName"]: f["ValueAsString"] for f in featurestore.get_record(
        FeatureGroupName=name, RecordIdentifierValueAsString="a")["Record"]}["et"] == stamp

    with pytest.raises(ClientError) as e:
        featurestore.batch_get_record(Identifiers=[{"FeatureGroupName": name, "RecordIdentifiersValueAsString": ["a"]},
                                                   {"FeatureGroupName": name, "RecordIdentifiersValueAsString": ["b"]}])
    assert _err(e) == ("ValidationError", "Validation Error: identifier list contains at least two identifiers having same "
                                          "feature group name. Remove duplicates and try again.")
    got = featurestore.batch_get_record(Identifiers=[{"FeatureGroupName": name, "RecordIdentifiersValueAsString": ["a"],
                                                      "FeatureNames": ["label", "hue"]}])
    assert got["Records"] == [] and got["Errors"] == [{
        "FeatureGroupName": name, "RecordIdentifierValueAsString": "a", "ErrorCode": "ValidationError",
        "ErrorMessage": f"Validation Error: Provided FeatureName(s) [hue] doesn't exist in FeatureGroup [{name}]."}]
    with pytest.raises(ClientError) as e:
        featurestore.batch_get_record(Identifiers=[{"FeatureGroupName": name, "RecordIdentifiersValueAsString": [f"id-{i}"]}
                                                   for i in range(101)])
    assert _err(e)[0] == "ValidationException" and _err(e)[1].endswith(
        "featureNames=null)]' at 'identifiers' failed to satisfy constraint: Member must have length less than or equal to 100")

    untimed = {"FeatureGroupName": name, "Record": [{"FeatureName": "id", "ValueAsString": "c"}]}
    listy = {"FeatureGroupName": name, "Record": _rec("d", _ts()) + [{"FeatureName": "label", "ValueAsStringList": ["z"]}]}
    out = featurestore.batch_write_record(Entries=[untimed, listy, {"FeatureGroupName": name, "Record": _rec("e", _ts())}])
    assert [(x["Entry"], x["ErrorMessage"]) for x in out["Errors"]] == [
        (untimed, "Validation Error: Provided Record doesn't contain a required FeatureValue. Provide a FeatureValue with the name [et]."),
        (listy, "Validation Error: ValueAsString required for feature [label]."),
    ]
    with pytest.raises(ClientError) as e:
        featurestore.batch_write_record(Entries=[{"FeatureGroupName": name, "Record": _rec(f"r{i}", "2024-01-01T00:00:00Z")}
                                                 for i in range(26)])
    assert _err(e)[1].startswith(f"1 validation error detected: Value '[BatchWriteRecordEntry(featureGroupName={name}, record=["
                                 "FeatureValue(featureName=id, valueAsString=r0, valueAsStringList=null)")

    page = featurestore.list_records(FeatureGroupName=name, MaxResults=1)
    for token in ("eyJjdXJzb3IiOiJmb3JnZWQifQ==", page["NextToken"]):
        target = name if token != page["NextToken"] else _name("other")
        if target != name:
            _group(sagemaker, target)
        with pytest.raises(ClientError) as e:
            featurestore.list_records(FeatureGroupName=target, NextToken=token)
        assert _err(e) == ("ValidationError", "Invalid pagination token")
    rest = featurestore.list_records(FeatureGroupName=name, NextToken=page["NextToken"])["RecordIdentifiers"]
    assert sorted(page["RecordIdentifiers"] + rest) == ["a", "b", "e"]

    with pytest.raises(ClientError) as e:
        featurestore.delete_record(FeatureGroupName=name, RecordIdentifierValueAsString="b", EventTime="2000-01-01T00:00:00Z",
                                   DeletionMode="HardDelete")
    assert _err(e) == ("ValidationError", "Validation Error: Delete event time must be same or after latest record event time.")
