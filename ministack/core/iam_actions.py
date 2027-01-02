# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""IAM action extraction and AccessDenied response formatting.

Maps MiniStack's internal service names to IAM namespaces, extracts the
IAM action string (``service:ActionName``) from each request's protocol,
and formats per-protocol AccessDenied error responses.
"""

import base64
import json
import logging
import os
import re
import uuid
from urllib.parse import quote, unquote

from defusedxml.ElementTree import ParseError, fromstring

from ministack.core.arn import ArnParseError, parse_arn

logger = logging.getLogger("ministack")

# ---------------------------------------------------------------------------
# Service name → IAM namespace mapping
# ---------------------------------------------------------------------------
# Keys are the service names returned by router.detect_service().
# Values are the IAM authorization namespace (botocore signingName).

SERVICE_TO_IAM_NAMESPACE: dict[str, str] = {
    "account": "account",
    "acm": "acm",
    "airflow": "airflow",
    "apigateway": "apigateway",
    "appconfig": "appconfig",
    "appconfigdata": "appconfig",
    "appsync": "appsync",
    "appsync-events": "appsync",
    "athena": "athena",
    "application-autoscaling": "application-autoscaling",
    "autoscaling": "autoscaling",
    "backup": "backup",
    "batch": "batch",
    "bedrock": "bedrock",
    "bedrock-agent": "bedrock",
    "bedrock-agent-runtime": "bedrock",
    "bedrock-agentcore": "bedrock-agentcore",
    "bedrock-runtime": "bedrock",
    "budgets": "budgets",
    "amplifygen3": "amplifygen3",
    "vpc-lattice": "vpc-lattice",
    "sagemaker": "sagemaker",
    "schemas": "schemas",
    "cloudcontrol": "cloudformation",
    "cloudformation": "cloudformation",
    "cloudfront": "cloudfront",
    "cloudfront-keyvaluestore": "cloudfront-keyvaluestore",
    "cloudtrail": "cloudtrail",
    "codebuild": "codebuild",
    "codedeploy": "codedeploy",
    "cognito-identity": "cognito-identity",
    "cognito-idp": "cognito-idp",
    "config": "config",
    "cur": "cur",
    "dsql": "dsql",
    "dynamodb": "dynamodb",
    "dynamodbstreams": "dynamodb",
    "ec2": "ec2",
    "ecr": "ecr",
    "ecs": "ecs",
    "ecs-metadata": "ecs",
    "eks": "eks",
    "elasticache": "elasticache",
    "elasticfilesystem": "elasticfilesystem",
    "elasticloadbalancing": "elasticloadbalancing",
    "elasticmapreduce": "elasticmapreduce",
    "events": "events",
    "firehose": "firehose",
    "glue": "glue",
    "iam": "iam",
    "imds": "ec2",
    "inspector2": "inspector2",
    "iot": "iot",
    "iot-data": "iot",
    # The jobs data plane has its own IAM namespace. AWS authorizes the four
    # HTTP job-execution operations as iotjobsdata:..., and a grant of the
    # same operation name under iot: does not carry them. The
    # fifth operation in that model is the exception below.
    "iot-jobs-data": "iotjobsdata",
    "iotwireless": "iotwireless",
    "kafka": "kafka",
    "kinesis": "kinesis",
    "kms": "kms",
    "lambda": "lambda",
    "lambda-core": "lambda",
    "lambda-microvms": "lambda",
    "location": "geo",
    "logs": "logs",
    "mediaconnect": "mediaconnect",
    "monitoring": "cloudwatch",
    "mq": "mq",
    "opensearch": "es",
    "opensearchserverless": "aoss",
    "organizations": "organizations",
    "pipes": "pipes",
    "rds": "rds",
    "rds-data": "rds-data",
    "resource-groups": "resource-groups",
    "route53": "route53",
    "s3": "s3",
    "s3files": "s3",
    "s3tables": "s3tables",
    "scheduler": "scheduler",
    "secretsmanager": "secretsmanager",
    "servicediscovery": "servicediscovery",
    "ses": "ses",
    "signer": "signer",
    "sns": "sns",
    "sqs": "sqs",
    "ssm": "ssm",
    "states": "states",
    "sts": "sts",
    "tagging": "tag",
    "transcribe": "transcribe",
    "translate": "translate",
    "transfer": "transfer",
    "waf": "waf",
    "waf-regional": "waf-regional",
    "wafv2": "wafv2",
}


# The map above is keyed by service, so it moves every operation the service's
# botocore model declares. Where AWS does not, the pair belongs here.
# StartCommandExecution rides the jobs data-plane endpoint and model, but its
# own API reference derives the permission from iot:StartCommandExecution, and
# the Service Authorization Reference lists only the four job-execution
# operations under iotjobsdata. Read by the generic REST route matcher only,
# the tier every rest-json operation resolves through.
_IAM_NAMESPACE_BY_OPERATION: dict[tuple[str, str], str] = {
    ("iot-jobs-data", "StartCommandExecution"): "iot",
}


# ---------------------------------------------------------------------------
# Action extraction
# ---------------------------------------------------------------------------

def _action_from_query(query_params: dict, body: bytes,
                       content_type: str) -> str | None:
    """Extract Action from query params or form-encoded body."""
    action = query_params.get("Action")
    if isinstance(action, list):
        action = action[0] if action else None
    if action:
        return action
    if body and "x-www-form-urlencoded" in (content_type or ""):
        from urllib.parse import parse_qs
        bp = parse_qs(body.decode("utf-8", "replace"), keep_blank_values=True)
        action = bp.get("Action", [None])[0]
        if action:
            return action
    return None


def _action_from_target(headers: dict) -> str | None:
    """Extract action from X-Amz-Target header (JSON protocol services)."""
    target = headers.get("x-amz-target", "")
    if "." in target:
        return target.rsplit(".", 1)[-1]
    return None


# S3 REST path → IAM action
_S3_ACTIONS: dict[tuple[str, int], str] = {
    ("GET", 0): "ListAllMyBuckets",
    ("PUT", 1): "CreateBucket",
    ("DELETE", 1): "DeleteBucket",
    ("HEAD", 1): "ListBucket",
    ("GET", 1): "ListBucket",
    ("PUT", 2): "PutObject",
    ("GET", 2): "GetObject",
    ("DELETE", 2): "DeleteObject",
    ("HEAD", 2): "GetObject",
    ("POST", 2): "PutObject",
    ("POST", 1): "PutObject",  # POST Object (the browser form upload); ?delete is a table row
}

# S3 query-param sub-operations
# Sub-resource (query parameter) → IAM action, keyed by HTTP method. The values
# are the IAM actions the Amazon S3 authorization reference lists, not the API
# operation names: multipart uploads authorize as s3:PutObject
# (CreateMultipartUpload, UploadPart, UploadPartCopy, CompleteMultipartUpload),
# abort as s3:AbortMultipartUpload and the two listings under their own actions;
# the DELETE configuration calls (lifecycle, encryption, replication, tagging,
# CORS) authorize as the matching Put* action, because S3 defines no Delete*
# action for them. The literal "s3:CreateMultipartUpload" matched no policy and
# denied every upload above the SDK's multipart threshold — CDK publishes any
# asset that size (Lambda layers) that way, so `cdk deploy` failed under
# AUTH=true. Consulted at both the bucket and the object level.
_S3_QUERY_ACTIONS: dict[str, dict[str, str]] = {
    "tagging": {"GET": "GetBucketTagging", "PUT": "PutBucketTagging", "DELETE": "PutBucketTagging"},
    "versioning": {"GET": "GetBucketVersioning", "PUT": "PutBucketVersioning"},
    "policy": {"GET": "GetBucketPolicy", "PUT": "PutBucketPolicy", "DELETE": "DeleteBucketPolicy"},
    "cors": {"GET": "GetBucketCORS", "PUT": "PutBucketCORS", "DELETE": "PutBucketCORS"},
    "lifecycle": {"GET": "GetLifecycleConfiguration", "PUT": "PutLifecycleConfiguration",
                  "DELETE": "PutLifecycleConfiguration"},
    "encryption": {"GET": "GetEncryptionConfiguration", "PUT": "PutEncryptionConfiguration",
                   "DELETE": "PutEncryptionConfiguration"},
    "notification": {"GET": "GetBucketNotification", "PUT": "PutBucketNotification"},
    "acl": {"GET": "GetBucketAcl", "PUT": "PutBucketAcl"},
    "website": {"GET": "GetBucketWebsite", "PUT": "PutBucketWebsite", "DELETE": "DeleteBucketWebsite"},
    "logging": {"GET": "GetBucketLogging", "PUT": "PutBucketLogging"},
    "replication": {"GET": "GetReplicationConfiguration", "PUT": "PutReplicationConfiguration",
                    "DELETE": "PutReplicationConfiguration"},
    "location": {"GET": "GetBucketLocation"},
    "uploads": {"GET": "ListBucketMultipartUploads", "POST": "PutObject"},
    "uploadId": {"GET": "ListMultipartUploadParts", "PUT": "PutObject",
                 "POST": "PutObject", "DELETE": "AbortMultipartUpload"},
    "restore": {"POST": "RestoreObject"},
}

# Sub-resources that only exist at the bucket level. A DELETE of a
# configuration authorizes as its Put action, like the shared table's rows.
_S3_BUCKET_QUERY_ACTIONS: dict[str, dict[str, str]] = {
    "versions": {"GET": "ListBucketVersions"},
    "delete": {"POST": "DeleteObject"},   # DeleteObjects (batch)
    "accelerate": {"GET": "GetAccelerateConfiguration", "PUT": "PutAccelerateConfiguration"},
    "requestPayment": {"GET": "GetBucketRequestPayment", "PUT": "PutBucketRequestPayment"},
    "publicAccessBlock": {"GET": "GetBucketPublicAccessBlock", "PUT": "PutBucketPublicAccessBlock",
                          "DELETE": "PutBucketPublicAccessBlock"},
    "ownershipControls": {"GET": "GetBucketOwnershipControls", "PUT": "PutBucketOwnershipControls",
                          "DELETE": "PutBucketOwnershipControls"},
    "intelligent-tiering": {"GET": "GetIntelligentTieringConfiguration",
                            "PUT": "PutIntelligentTieringConfiguration",
                            "DELETE": "PutIntelligentTieringConfiguration"},
    "metrics": {"GET": "GetMetricsConfiguration", "PUT": "PutMetricsConfiguration",
                "DELETE": "PutMetricsConfiguration"},
    "analytics": {"GET": "GetAnalyticsConfiguration", "PUT": "PutAnalyticsConfiguration",
                  "DELETE": "PutAnalyticsConfiguration"},
    "inventory": {"GET": "GetInventoryConfiguration", "PUT": "PutInventoryConfiguration",
                  "DELETE": "PutInventoryConfiguration"},
    "object-lock": {"GET": "GetBucketObjectLockConfiguration",
                    "PUT": "PutBucketObjectLockConfiguration"},
    "policyStatus": {"GET": "GetBucketPolicyStatus"},
}

# Sub-resources whose IAM action differs between the bucket and the object
# level, or that only exist on an object; these win over the shared table
# for an object request.
_S3_OBJECT_QUERY_ACTIONS: dict[str, dict[str, str]] = {
    "tagging": {"GET": "GetObjectTagging", "PUT": "PutObjectTagging",
                "DELETE": "DeleteObjectTagging"},
    "acl": {"GET": "GetObjectAcl", "PUT": "PutObjectAcl"},
    "retention": {"GET": "GetObjectRetention", "PUT": "PutObjectRetention"},
    "legal-hold": {"GET": "GetObjectLegalHold", "PUT": "PutObjectLegalHold"},
    "attributes": {"GET": "GetObjectAttributes"},
    "annotation": {"GET": "GetObjectAnnotation", "PUT": "PutObjectAnnotation",
                   "DELETE": "DeleteObjectAnnotation"},
    "select": {"POST": "GetObject"},   # SelectObjectContent reads the object
    "torrent": {"GET": "GetObject"},
}

# An object request that names a version (``?versionId=``) authorizes as
# the version-specific action.
_S3_VERSIONED_ACTIONS: dict[str, str] = {
    "GetObject": "GetObjectVersion",
    "DeleteObject": "DeleteObjectVersion",
    "GetObjectTagging": "GetObjectVersionTagging",
    "PutObjectTagging": "PutObjectVersionTagging",
    "DeleteObjectTagging": "DeleteObjectVersionTagging",
    "GetObjectAcl": "GetObjectVersionAcl",
    "PutObjectAcl": "PutObjectVersionAcl",
    "GetObjectAttributes": "GetObjectVersionAttributes",
}


_S3CONTROL_MRAP_ASYNC_ACTIONS = {
    "create": "s3:CreateMultiRegionAccessPoint",
    "delete": "s3:DeleteMultiRegionAccessPoint",
    "put-policy": "s3:PutMultiRegionAccessPointPolicy",
}


def s3control_action(method: str, path: str) -> str | None:
    """IAM action for an S3 Control Multi-Region Access Point or access point request, or None."""
    from urllib.parse import unquote

    from ministack.services import s3

    # Access point and MRAP instance actions come from the route the handler serves.
    for in_family, route_of in ((s3.is_object_lambda_control_path, s3.object_lambda_control_route),
                                (s3.is_access_point_control_path, s3.access_point_control_route)):
        if in_family(path):
            route = route_of(path)
            return route[3].get(method) if route else None
    instances = "/v20180820/mrap/instances"
    if unquote(path) == instances or unquote(path).startswith(instances + "/"):
        route = s3.mrap_control_route(path)
        return route[3].get(method) if route else None
    path = unquote(path).rstrip("/")
    async_prefix = "/v20180820/async-requests/mrap/"
    if path.startswith(async_prefix):
        tail = path[len(async_prefix):]
        if method == "POST":
            return _S3CONTROL_MRAP_ASYNC_ACTIONS.get(tail)
        return "s3:DescribeMultiRegionAccessPointOperation" if method == "GET" else None
    return None


def s3_object_lambda_action(method: str, key: str, query_params: dict) -> str | None:
    """The ``s3-object-lambda:`` action for a request through an Object Lambda
    Access Point: the S3 action the same request names, in that service."""
    action = _s3_action(method, f"/olap/{key}" if key else "/olap", query_params or {})
    return f"s3-object-lambda:{action}" if action else None


def _s3_action(method: str, path: str, query_params: dict) -> str | None:
    parts = [p for p in path.split("/") if p]
    depth = min(len(parts), 2)

    action = None
    # Sub-operation query params first: the level-specific table, then the
    # shared one. A request for the service root has no sub-resources.
    if depth >= 1:
        level_table = _S3_OBJECT_QUERY_ACTIONS if depth == 2 else _S3_BUCKET_QUERY_ACTIONS
        for table in (level_table, _S3_QUERY_ACTIONS):
            for qp, action_map in table.items():
                if qp in query_params:
                    a = action_map.get(method)
                    if a:
                        action = a
                        break
            if action:
                break
    if action is None:
        action = _S3_ACTIONS.get((method, depth))
    # GET ?annotation without annotationName is ListObjectAnnotations.
    if action == "GetObjectAnnotation" and "annotationName" not in query_params:
        action = "ListObjectAnnotations"

    if depth == 2 and action and _query_param(query_params, "versionId"):
        action = _S3_VERSIONED_ACTIONS.get(action, action)
    return action


# Operations that take x-amz-bypass-governance-retention; when the header says
# true they also need s3:BypassGovernanceRetention on the object.
_S3_GOVERNANCE_BYPASS_ACTIONS = frozenset({"DeleteObject", "DeleteObjectVersion", "PutObjectRetention",
                                           "PutObjectAnnotation", "DeleteObjectAnnotation"})


def _s3_source_object(headers: dict) -> tuple[str, str] | None:
    """The ``(arn, version_id)`` of a CopyObject / UploadPartCopy source, from
    ``x-amz-copy-source`` (``/bucket/key`` or ``bucket/key``, optionally
    ``?versionId=``), or None when the header is absent or malformed."""
    src = headers.get("x-amz-copy-source", "")
    if not src:
        return None
    src, _, query = src.partition("?")
    src = unquote(src).lstrip("/")
    if "/" not in src:
        return None
    version_id = ""
    for pair in query.split("&"):
        k, _, v = pair.partition("=")
        if k == "versionId":
            version_id = unquote(v)
    return f"arn:aws:s3:::{src}", version_id


def _s3_batch_delete_targets(bucket: str, body: bytes) -> list[tuple[str, str]]:
    """``(arn, version_id)`` for every ``<Object>`` of a DeleteObjects body.
    The SDKs send the elements in the S3 namespace; a bare body works too."""
    targets: list[tuple[str, str]] = []
    if not body:
        return targets
    try:
        root = fromstring(body)
    except (ParseError, ValueError):  # ValueError: defusedxml's forbidden constructs
        return targets
    for obj in root.iter():
        if obj.tag.rpartition("}")[2] != "Object":
            continue
        key = version_id = ""
        for child in obj:
            tag = child.tag.rpartition("}")[2]
            if tag == "Key":
                key = child.text or ""
            elif tag == "VersionId":
                version_id = child.text or ""
        if key:
            targets.append((f"arn:aws:s3:::{bucket}/{key}", version_id))
    return targets


def s3_additional_checks(method: str, path: str, headers: dict, body: bytes,
                         query_params: dict) -> list[tuple[str, str]]:
    """``(iam_action, resource_arn)`` pairs an S3 request needs on top of the
    primary check, per the S3 reference:

    - CopyObject and UploadPartCopy read the source: ``s3:GetObject`` (or
      ``s3:GetObjectVersion``) on the ``x-amz-copy-source`` object.
    - PutObject with ``If-Match`` also needs ``s3:GetObject`` on the key.
    - GetObjectAttributes needs ``s3:GetObject`` next to
      ``s3:GetObjectAttributes`` (the ``*Version*`` pair with a versionId).
    - DeleteObjects is one ``s3:DeleteObject`` (``s3:DeleteObjectVersion``
      for a versioned entry) per key. The first key is the primary check's
      resource (see ``extract_resource_arn``); the rest are listed here.
    - ``x-amz-bypass-governance-retention: true`` on DeleteObject,
      DeleteObjects or PutObjectRetention adds
      ``s3:BypassGovernanceRetention`` on every object.
    """
    parts = [p for p in path.split("/") if p]
    action = _s3_action(method, path, query_params)
    if not parts or not action:
        return []
    checks: list[tuple[str, str]] = []
    bypass = headers.get("x-amz-bypass-governance-retention", "").strip().lower() == "true"

    if len(parts) >= 2:
        key_arn = f"arn:aws:s3:::{parts[0]}/{'/'.join(parts[1:])}"
        if action == "PutObject":
            source = _s3_source_object(headers)
            if source:
                arn, version_id = source
                checks.append(("s3:GetObjectVersion" if version_id else "s3:GetObject", arn))
            elif headers.get("if-match") and "uploadId" not in query_params:
                checks.append(("s3:GetObject", key_arn))
        elif action == "GetObjectAttributes":
            checks.append(("s3:GetObject", key_arn))
        elif action == "GetObjectVersionAttributes":
            checks.append(("s3:GetObjectVersion", key_arn))
        if bypass and action in _S3_GOVERNANCE_BYPASS_ACTIONS:
            checks.append(("s3:BypassGovernanceRetention", key_arn))
        return checks

    if method == "POST" and "delete" in query_params:
        targets = _s3_batch_delete_targets(parts[0], body)
        for arn, version_id in targets[1:]:
            checks.append(("s3:DeleteObjectVersion" if version_id else "s3:DeleteObject", arn))
        if bypass:
            for arn, _ in targets:
                checks.append(("s3:BypassGovernanceRetention", arn))
    return checks


# The context key marking the checks of a PutObject through another account's access point.
S3_FOREIGN_STEP = "ministack:s3foreignstep"


def s3_access_point_resources(resource_arn: str, action: str = "") -> list[tuple[str, dict]]:
    """``(resource ARN, condition keys)`` an S3 check is made on, the access point and its bucket for an alias.

    A ``s3:PutObject`` through another account's access point is checked in the order recorded on AWS
    (us-east-2): the caller's identity policy on the bucket object, then the owner's bucket policy, then the
    caller's identity policy on the access point object, then the access point policy (with neither resource
    policy allowing, the bucket answers; the identity policy must allow both objects). ``S3_FOREIGN_STEP``
    names the step of each check.
    """
    from ministack.core.responses import get_account_id
    from ministack.services import s3 as s3_svc

    alias, sep, key = resource_arn.removeprefix("arn:aws:s3:::").partition("/")
    foreign = action == "s3:PutObject" and bool(sep)
    access_point = s3_svc.access_point_for_alias(alias, foreign) if resource_arn.startswith("arn:aws:s3:::") else None
    if access_point is None:
        return [(resource_arn, {})]
    access_point_arn, bucket, keys = access_point
    if sep:
        checks = [(f"{access_point_arn}/object/{key}", keys), (f"arn:aws:s3:::{bucket}/{key}", keys)]
        if keys["s3:DataAccessPointAccount"] != get_account_id():
            checks = [(checks[1][0], {**keys, S3_FOREIGN_STEP: "identity"}),
                      (checks[1][0], {**keys, S3_FOREIGN_STEP: "bucket"}),
                      (checks[0][0], {**keys, S3_FOREIGN_STEP: "accesspoint-identity"}),
                      (checks[0][0], {**keys, S3_FOREIGN_STEP: "accesspoint"})]
        return checks
    return [(access_point_arn, keys), (f"arn:aws:s3:::{bucket}", keys)]


def s3_foreign_denial_message(keys: dict, action: str, principal_arn: str, denied, resource: str) -> str:
    """The message of a denial in a step of a PutObject through another account's access point, or "" for
    any other check (and for an explicit Deny of a resource policy, which has its own wording)."""
    step = keys.get(S3_FOREIGN_STEP)
    explicit = denied.decision == "Deny"
    if not step or (explicit and denied.resource_policy_arn):
        return ""
    if explicit or step in ("identity", "accesspoint-identity"):
        return identity_denial_message(action, principal_arn, f'"{resource}"', explicit)
    return (f'User: {principal_arn} is not authorized to perform: {action} on resource: "{resource}" '
            f"because no resource-based policy allows the {action} action")


# Lambda REST path → IAM action
def _lambda_action(method: str, path: str) -> str | None:
    parts = [p for p in path.split("/") if p]
    if parts[1:2] == ["tags"]:
        return {"POST": "TagResource", "DELETE": "UntagResource"}.get(method, "ListTags")
    if "functions" not in parts:
        if "layers" in parts:
            if method == "GET":
                return "ListLayers"
            if method == "POST":
                return "PublishLayerVersion"
        if "event-source-mappings" in parts:
            if method == "GET":
                return "ListEventSourceMappings"
            if method == "POST":
                return "CreateEventSourceMapping"
        return None

    fi = parts.index("functions")
    rest = parts[fi + 1:]
    if not rest:
        return "CreateFunction" if method == "POST" else "ListFunctions"

    sub = rest[1] if len(rest) > 1 else None
    sub_map = {
        "invocations": "InvokeFunction",
        "code": "UpdateFunctionCode" if method == "PUT" else "GetFunction",
        "configuration": ("UpdateFunctionConfiguration" if method == "PUT"
                          else "GetFunctionConfiguration"),
        "aliases": "CreateAlias" if method == "POST" else "ListAliases",
        "versions": "PublishVersion" if method == "POST" else "ListVersionsByFunction",
        "policy": ("AddPermission" if method == "POST"
                   else "RemovePermission" if method == "DELETE"
                   else "GetPolicy"),
        "event-source-mappings": "ListEventSourceMappings",
        "concurrency": "PutFunctionConcurrency",
        "code-signing-config": "GetFunctionCodeSigningConfig",
        "url": "GetFunctionUrlConfig" if method == "GET" else "CreateFunctionUrlConfig",
        "tags": "TagResource" if method == "POST" else "UntagResource" if method == "DELETE" else "ListTags",
    }
    if sub in sub_map:
        return sub_map[sub]

    return {
        "GET": "GetFunction",
        "DELETE": "DeleteFunction",
        "PUT": "UpdateFunctionCode",
    }.get(method)


# ---------------------------------------------------------------------------
# Generic botocore route matcher
# ---------------------------------------------------------------------------

# MiniStack service name → botocore data directory name(s)
_BOTOCORE_SERVICE_MAP: dict[str, list[str]] = {
    "apigateway": ["apigateway", "apigatewayv2"],
    "appconfig": ["appconfig"],
    "appconfigdata": ["appconfigdata"],
    "appsync": ["appsync"],
    "appsync-events": ["appsync"],
    "backup": ["backup"],
    "batch": ["batch"],
    "bedrock": ["bedrock"],
    "bedrock-runtime": ["bedrock-runtime"],
    "bedrock-agent": ["bedrock-agent"],
    "bedrock-agent-runtime": ["bedrock-agent-runtime"],
    "bedrock-agentcore": [],  # InvokeAgentRuntime is mapped in extract_iam_action
    "cloudfront": ["cloudfront"],
    "cloudfront-keyvaluestore": ["cloudfront-keyvaluestore"],
    "dsql": ["dsql"],
    "eks": ["eks"],
    "elasticfilesystem": ["efs"],
    "inspector2": ["inspector2"],
    "iot": ["iot"],
    "iot-data": ["iot-data"],
    "iot-jobs-data": ["iot-jobs-data"],
    "iotwireless": ["iotwireless"],
    "kafka": ["kafka"],
    "location": ["location"],
    "mediaconnect": ["mediaconnect"],
    "mq": ["mq"],
    "airflow": ["mwaa"],
    "opensearch": ["opensearch"],
    "pipes": ["pipes"],
    "rds-data": ["rds-data"],
    "resource-groups": ["resource-groups"],
    "route53": ["route53"],
    "s3files": [],  # uses S3 namespace but different paths
    "s3tables": ["s3tables"],
    "scheduler": ["scheduler"],
    "ses": ["sesv2"],  # the v2 REST API; v1 names its Action
    "signer": ["signer"],
}

# REST services (botocore rest-json / rest-xml): the operation is the method and path, so an Action
# parameter or X-Amz-Target header the caller adds never names the IAM action. SES is REST only for v2.
_REST_SERVICES = (set(_BOTOCORE_SERVICE_MAP) - {"ses"}) | {
    "account", "lambda", "lambda-core", "lambda-microvms", "s3", "schemas", "vpc-lattice"}

# Compiled route: (http_method, compiled_regex, operation_name, specificity)
# Compiled route: (http_method, compiled_regex, operation_name, specificity, required_query)
_REST_ROUTE_CACHE: dict[str, list[tuple[str, re.Pattern, str, int, dict[str, str]]]] = {}


def _compile_uri(uri_pattern: str) -> tuple[re.Pattern, int, dict[str, str]]:
    """Compile a botocore URI pattern into a regex + specificity score +
    required query params.

    ``/clusters/{name}/addons/{addonName}`` becomes
    ``^/clusters/[^/]+/addons/[^/]+(?:/)?$`` with specificity 2
    (2 literal segments).

    Query params from the pattern (e.g., ``?mode=import``) are returned
    separately for disambiguation.
    """
    required_query: dict[str, str] = {}
    if "?" in uri_pattern:
        uri_path, qs = uri_pattern.split("?", 1)
        for part in qs.split("&"):
            if "=" in part:
                k, v = part.split("=", 1)
                if not v.startswith("{"):
                    required_query[k] = v
            else:
                required_query[part] = ""
    else:
        uri_path = uri_pattern

    uri_path = uri_path.rstrip("/") or "/"

    specificity = 0
    segments = uri_path.split("/")
    regex_parts = []
    for seg in segments:
        if not seg:
            regex_parts.append("")
            continue
        if seg.startswith("{") and seg.endswith("+}"):
            regex_parts.append(".+")
        elif seg.startswith("{") and seg.endswith("}"):
            # Lazy, not single-segment. A botocore label is non-greedy because
            # the SDK percent-encodes any "/" the value carries, so it stays one
            # segment on the wire; we match the decoded path, where those are
            # separators again. Every ARN-valued label is in this position, as
            # is an MQTT topic, so "[^/]+" resolves no action at all and the
            # request authorizes against "*". The pattern is anchored and the
            # literal segments around a label still bound it, and a route with
            # more literals outscores one with fewer.
            regex_parts.append(".+?")
        else:
            regex_parts.append(re.escape(seg))
            specificity += 1

    pattern = "/".join(regex_parts) or "/"
    compiled = re.compile(f"^{pattern}(?:/)?$", re.IGNORECASE)
    return compiled, specificity, required_query


def _load_botocore_model(botocore_service: str) -> dict:
    """Load a botocore service model, or {} when there is none."""
    try:
        import gzip

        import botocore as _bc
        data_dir = os.path.join(os.path.dirname(_bc.__file__), "data")
    except ImportError:
        logger.debug("AUTH: botocore not installed — no generic route matching")
        return []

    svc_dir = os.path.join(data_dir, botocore_service)
    if not os.path.isdir(svc_dir):
        return {}

    versions = sorted(os.listdir(svc_dir))
    if not versions:
        return {}

    model_path = os.path.join(svc_dir, versions[-1], "service-2.json.gz")
    if not os.path.exists(model_path):
        model_path = os.path.join(svc_dir, versions[-1], "service-2.json")
        if not os.path.exists(model_path):
            return {}

    try:
        if model_path.endswith(".gz"):
            import gzip
            with gzip.open(model_path, "rt") as f:
                return json.load(f)
        with open(model_path) as f:
            return json.load(f)
    except Exception:
        logger.debug("AUTH: failed to load botocore model for %s", botocore_service)
        return {}


def _load_botocore_routes(botocore_service: str) -> list[tuple[str, re.Pattern, str, int, dict[str, str]]]:
    """Load a botocore service model and compile its URI routes."""
    model = _load_botocore_model(botocore_service)
    routes = []
    for op_name, op_def in model.get("operations", {}).items():
        http = op_def.get("http", {})
        method = http.get("method", "").upper()
        uri = http.get("requestUri", "")
        if not method or not uri:
            continue
        compiled, specificity, required_query = _compile_uri(uri)
        # Operations with required query params get a specificity boost
        if required_query:
            specificity += len(required_query)
        routes.append((method, compiled, op_name, specificity, required_query))

    # Sort by specificity descending so more specific routes match first
    routes.sort(key=lambda r: -r[3])
    return routes


def _get_routes_for_service(service: str) -> list[tuple[str, re.Pattern, str, int, dict[str, str]]]:
    """Get compiled routes for a MiniStack service, with lazy loading."""
    if service in _REST_ROUTE_CACHE:
        return _REST_ROUTE_CACHE[service]

    botocore_names = _BOTOCORE_SERVICE_MAP.get(service, [])
    all_routes = []
    for bc_name in botocore_names:
        all_routes.extend(_load_botocore_routes(bc_name))

    all_routes.sort(key=lambda r: -r[3])
    _REST_ROUTE_CACHE[service] = all_routes
    return all_routes


def _match_rest_action(service: str, method: str, path: str,
                       query_params: dict | None = None) -> str | None:
    """Match a REST request against botocore route patterns."""
    if service not in _BOTOCORE_SERVICE_MAP:
        return None

    routes = _get_routes_for_service(service)
    if not routes:
        return None

    norm_path = path.rstrip("/") or "/"
    qp = query_params or {}

    best_match = None
    best_specificity = -1

    for route_method, route_re, op_name, specificity, required_query in routes:
        if route_method != method:
            continue
        if not route_re.match(norm_path):
            continue
        # Check required query params for disambiguation
        if required_query:
            match_qp = True
            for k, v in required_query.items():
                if k not in qp:
                    match_qp = False
                    break
                if v:
                    # Check value match (e.g., Operation=Untag)
                    actual = qp[k]
                    if isinstance(actual, list):
                        actual = actual[0] if actual else ""
                    if actual != v:
                        match_qp = False
                        break
            if not match_qp:
                continue
        if specificity > best_specificity:
            best_match = op_name
            best_specificity = specificity

    return best_match


def _agentcore_runtime_arn(path: str) -> str | None:
    """Extract the runtime ARN from an InvokeAgentRuntime URI."""
    match = re.fullmatch(r"/runtimes/(.+?)/invocations/?", unquote(path))
    return match.group(1) if match else None


def agentcore_endpoint_arn(path: str, query_params: dict) -> str | None:
    """The runtime-endpoint ARN InvokeAgentRuntime also authorizes: the qualifier, else DEFAULT."""
    runtime_arn = _agentcore_runtime_arn(path)
    if not runtime_arn:
        return None
    return f"{runtime_arn}/runtime-endpoint/{_query_param(query_params, 'qualifier') or 'DEFAULT'}"


def extract_iam_action(service: str, method: str, path: str,
                       headers: dict, body: bytes,
                       query_params: dict) -> str | None:
    """Return the IAM action string (``namespace:ActionName``) or None."""
    namespace = SERVICE_TO_IAM_NAMESPACE.get(service)
    if namespace is None:
        logger.debug("AUTH: no IAM namespace for service %s — allowing", service)
        return None

    # API Gateway management authorizes HTTP verbs, not SDK operation names.
    # Handle it before Query/JSON extraction: those protocols cannot override
    # the action of a REST management request (v1 and v2 share this namespace).
    if service == "apigateway":
        return f"apigateway:{method}" if method in {"GET", "POST", "PUT", "PATCH", "DELETE"} else None

    if service not in _REST_SERVICES and not (service == "ses" and path.startswith("/v2/")):
        # Tier 1: Action query param (query-protocol services)
        action_name = _action_from_query(query_params, body,
                                         headers.get("content-type", ""))
        if action_name:
            return f"{namespace}:{action_name}"

        # Tier 2: X-Amz-Target header (JSON-protocol services)
        action_name = _action_from_target(headers)
        if action_name:
            return f"{namespace}:{action_name}"

    # Tier 3: REST path-based mapping
    if service == "s3":
        action_name = _s3_action(method, path, query_params)
        if action_name:
            return f"s3:{action_name}"

    if service == "lambda":
        action_name = _lambda_action(method, path)
        if action_name:
            return f"lambda:{action_name}"

    if service == "bedrock-agentcore" and method == "POST":
        if _agentcore_runtime_arn(path):
            return "bedrock-agentcore:InvokeAgentRuntime"

    if service == "bedrock-agentcore" and path.startswith("/resourcepolicy/"):
        policy_action = {
            "PUT": "PutResourcePolicy",
            "GET": "GetResourcePolicy",
            "DELETE": "DeleteResourcePolicy",
        }.get(method)
        if policy_action:
            return f"bedrock-agentcore:{policy_action}"

    # The control-plane model also declares ``GET /runtimes/{id}``. Its
    # permissive ARN route would otherwise misclassify an invalid GET against
    # the data-plane invocation path as GetAgentRuntime.
    if service == "bedrock-agentcore" and "/invocations" in unquote(path):
        return None

    # Tier 4: Generic botocore route matcher (all other REST services)
    action_name = _match_rest_action(service, method, path, query_params)
    if action_name:
        return f"{_IAM_NAMESPACE_BY_OPERATION.get((service, action_name), namespace)}:{action_name}"
    if service == "ses" and method == "GET" and path.rstrip("/") in _SES_V2_LEGACY_LIST_ROUTES:
        return f"ses:{_SES_V2_LEGACY_LIST_ROUTES[path.rstrip('/')]}"

    logger.debug("AUTH: could not extract action for %s %s %s — allowing",
                 service, method, path)
    return None


# ---------------------------------------------------------------------------
# Per-protocol AccessDenied response
# ---------------------------------------------------------------------------

# Protocol type per service (for error formatting)
_SERVICE_PROTOCOL: dict[str, str] = {
    "s3": "rest-xml",
    "ec2": "ec2-xml",
    "autoscaling": "query-xml",
    "cloudformation": "query-xml",
    "elasticache": "query-xml",
    "elasticloadbalancing": "query-xml",
    "iam": "query-xml",
    # CloudWatch accepts the legacy Query API, JSON and smithy-rpc-v2-cbor; the
    # reply has to mirror whatever the caller sent, so the responder resolves
    # this one from the request headers (see _cbor_capable below).
    "monitoring": "query-xml",
    "rds": "query-xml",
    "cloudfront": "rest-xml",
    "route53": "rest-xml",
    "ses": "query-xml",
    "sns": "query-xml",
    "sts": "query-xml",
    # Everything else defaults to JSON
}

# Services that name an authorization failure with their own code.
_DENIED_CODES: dict[str, str] = {"sns": "AuthorizationError"}

# Services whose Query API also answers JSON / smithy-rpc-v2-cbor, where the
# error has to come back in the encoding the request arrived in.
_CBOR_CAPABLE = frozenset({"monitoring"})

# xmlNamespace from each service's botocore model. A query-protocol error
# carries its own service's namespace, not IAM's.
_QUERY_XML_NS: dict[str, str] = {
    "autoscaling": "http://autoscaling.amazonaws.com/doc/2011-01-01/",
    "cloudformation": "http://cloudformation.amazonaws.com/doc/2010-05-15/",
    "elasticache": "http://elasticache.amazonaws.com/doc/2015-02-02/",
    "elasticloadbalancing": "http://elasticloadbalancing.amazonaws.com/doc/2015-12-01/",
    "iam": "https://iam.amazonaws.com/doc/2010-05-08/",
    "monitoring": "http://monitoring.amazonaws.com/doc/2010-08-01/",
    "rds": "http://rds.amazonaws.com/doc/2014-10-31/",
    "ses": "http://ses.amazonaws.com/doc/2010-12-01/",
    "sns": "http://sns.amazonaws.com/doc/2010-03-31/",
    "sts": "https://sts.amazonaws.com/doc/2011-06-15/",
}


def _xml_escape(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ---------------------------------------------------------------------------
# Resource ARN construction
# ---------------------------------------------------------------------------

def _safe_json_field(body: bytes, field: str) -> str:
    """Extract a field from a JSON body, returning '' on any failure."""
    if not body:
        return ""
    try:
        return json.loads(body).get(field, "") or ""
    except (json.JSONDecodeError, TypeError, AttributeError):
        return ""


def _query_param(query_params: dict, key: str) -> str:
    """Extract a single query parameter value."""
    val = query_params.get(key, "")
    if isinstance(val, list):
        return val[0] if val else ""
    return val or ""


def _param(body: bytes, query_params: dict, *fields: str) -> str:
    """Read a request parameter from the JSON body, falling back to the query form.

    Several services moved to the JSON protocol (SQS in 2023, plus ACM, SSM and
    CloudWatch), where the parameters travel in the body and nothing reaches
    ``query_params``, while older clients still send the query form. Reading
    both keeps one branch correct for either wire shape.
    """
    for field in fields:
        val = _safe_json_field(body, field)
        if val:
            return val
    for field in fields:
        val = _query_param(query_params, field)
        if val:
            return val
    return ""


_KMS_KEY_ID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)


def _kms_key_id_from_ciphertext(ciphertext_b64: str) -> str:
    """Recover the key id our symmetric ciphertext carries in its first 36 bytes.

    Decrypt and ReEncrypt do not require a KeyId: "AWS KMS can get this
    information from metadata that it adds to the symmetric ciphertext blob."
    IAM still evaluates against that key's ARN, so the resource has to be
    resolved the same way the KMS handler resolves it.
    """
    if not ciphertext_b64:
        return ""
    try:
        raw = base64.b64decode(ciphertext_b64)
    except Exception:
        return ""
    if len(raw) <= 68:
        return ""
    candidate = raw[:36].decode("utf-8", errors="ignore")
    return candidate if _KMS_KEY_ID_RE.match(candidate) else ""


# Older SDK models send these SES v2 list calls as GET on the collection; the current model lists with POST.
_SES_V2_LEGACY_LIST_ROUTES = {
    "/v2/email/identities": "ListEmailIdentities",
    "/v2/email/configuration-sets": "ListConfigurationSets",
}

# SES v2 path collection -> the resource type it names, and the body field that names it on create.
_SES_V2_RESOURCES = {
    "configuration-sets": ("configuration-set", "ConfigurationSetName"),
    "contact-lists": ("contact-list", "ContactListName"),
    "custom-verification-email-templates": ("custom-verification-email-template", "TemplateName"),
    "dedicated-ip-pools": ("dedicated-ip-pool", "PoolName"),
    "identities": ("identity", "EmailIdentity"),
    "templates": ("template", "TemplateName"),
}


def _ses_v2_resource_arn(method: str, path: str, body: bytes, region: str, account_id: str) -> str:
    """The SES v2 resource a /v2/email path or create body names, or '*'."""
    parts = [p for p in path.split("/") if p]
    if parts[:2] != ["v2", "email"] or len(parts) < 3 or parts[2] not in _SES_V2_RESOURCES:
        return "*"
    resource_type, create_field = _SES_V2_RESOURCES[parts[2]]
    name = parts[3] if len(parts) > 3 else _safe_json_field(body, create_field) if method == "POST" else ""
    return f"arn:aws:ses:{region}:{account_id}:{resource_type}/{name}" if name else "*"


# Verified Access creates are authorized on a wildcard of the new resource's
# type; the other calls on the id they name, in this order.
_VERIFIED_ACCESS_CREATE_RESOURCES = {
    "CreateVerifiedAccessInstance": "verified-access-instance",
    "CreateVerifiedAccessTrustProvider": "verified-access-trust-provider",
}
_VERIFIED_ACCESS_ID_FIELDS = (
    ("VerifiedAccessEndpointId", "Endpoint", "verified-access-endpoint"),
    ("VerifiedAccessGroupId", "Group", "verified-access-group"),
    ("VerifiedAccessInstanceId", "Instance", "verified-access-instance"),
    ("VerifiedAccessTrustProviderId", "TrustProvider", "verified-access-trust-provider"),
)


def _va_arn(kind, rtype, value, region, account_id):
    """The id's ARN when it exists, ``<type>/*`` when it doesn't or is a deleting endpoint (which answers NotFound)."""
    from ministack.services import ec2

    record = ec2._VA_STORES[kind].get_scoped(account_id, region, value)
    if record is not None and record.get("Status") != "deleting":
        return f"arn:aws:ec2:{region}:{account_id}:{rtype}/{value}"
    return f"arn:aws:ec2:{region}:{account_id}:{rtype}/*"


def _verified_access_resource(action, query_params, region, account_id):
    """The resource AWS names in a Verified Access denial (see verified_access_resource_arns for the rest)."""
    from ministack.services import ec2

    def name(kind, rtype, value):
        return _va_arn(kind, rtype, value, region, account_id)

    new = _VERIFIED_ACCESS_CREATE_RESOURCES.get(action)
    if new:
        return f"arn:aws:ec2:{region}:{account_id}:{new}/*"
    if action == "CreateVerifiedAccessEndpoint":
        for field, store, rtype in (("LoadBalancerOptions.SubnetId", ec2._subnets, "subnet"),
                                    ("SecurityGroupId", ec2._security_groups, "security-group")):
            for index in range(1, 1 + sum(1 for k in query_params if k.startswith(field + "."))):
                value = _query_param(query_params, f"{field}.{index}")
                if value and store.contains_scoped(account_id, region, value):
                    return f"arn:aws:ec2:{region}:{account_id}:{rtype}/{value}"
        eni = _query_param(query_params, "NetworkInterfaceOptions.NetworkInterfaceId")
        if eni and ec2._network_interfaces.contains_scoped(account_id, region, eni):
            return f"arn:aws:ec2:{region}:{account_id}:network-interface/{eni}"
        group = _query_param(query_params, "VerifiedAccessGroupId")
        if group:
            return name("Group", "verified-access-group", group)
        return f"arn:aws:ec2:{region}:{account_id}:verified-access-endpoint/*"
    fields = _VERIFIED_ACCESS_ID_FIELDS
    if action == "ModifyVerifiedAccessGroup":
        # Moving a group is checked on the instance it moves to first.
        fields = sorted(fields, key=lambda f: f[0] != "VerifiedAccessInstanceId")
    # Attach, Detach and a group move skip a malformed instance id.
    skips_bad_instance = action in ("AttachVerifiedAccessTrustProvider", "DetachVerifiedAccessTrustProvider",
                                    "ModifyVerifiedAccessGroup")
    for field, kind, rtype in fields:
        value = _query_param(query_params, field)
        if not value:
            continue
        if skips_bad_instance and kind == "Instance" and ec2._va_bad_id(kind, value, prefix_only=True):
            continue
        return name(kind, rtype, value)
    return "*"


# Every resource type AWS authorizes each call on (Service Authorization Reference).
_VERIFIED_ACCESS_AUTHORIZED = {
    "AttachVerifiedAccessTrustProvider": ("instance", "trust-provider"),
    "DetachVerifiedAccessTrustProvider": ("instance", "trust-provider"),
    "CreateVerifiedAccessGroup": ("new-group", "instance"),
    "ModifyVerifiedAccessGroup": ("group", "instance"),
    "CreateVerifiedAccessEndpoint": ("network-interface", "security-group", "subnet", "new-endpoint", "group"),
    "ModifyVerifiedAccessEndpoint": ("subnet", "endpoint", "group"),
}


def verified_access_resource_arns(query_params: dict, region: str, account_id: str) -> list[str]:
    """The resources a Verified Access call is authorized on: the one AWS names in a denial, then the others."""
    action = _query_param(query_params, "Action")
    if "VerifiedAccess" not in action or action.startswith("DescribeVerifiedAccess"):
        return []

    def listed(member):
        lead = member + "."
        return [v for k in query_params if k.startswith(lead) and (v := _query_param(query_params, k))]

    def arns(kind):
        if kind == "new-group":
            return [f"arn:aws:ec2:{region}:{account_id}:verified-access-group/*"]
        if kind == "new-endpoint":
            return [f"arn:aws:ec2:{region}:{account_id}:verified-access-endpoint/*"]
        if kind in ("instance", "trust-provider", "group", "endpoint"):
            member, store = {"instance": ("VerifiedAccessInstanceId", "Instance"),
                             "trust-provider": ("VerifiedAccessTrustProviderId", "TrustProvider"),
                             "group": ("VerifiedAccessGroupId", "Group"),
                             "endpoint": ("VerifiedAccessEndpointId", "Endpoint")}[kind]
            value = _query_param(query_params, member)
            return [_va_arn(store, f"verified-access-{kind}", value, region, account_id)] if value else []
        if kind == "subnet":
            ids = listed("LoadBalancerOptions.SubnetId")
        elif kind == "security-group":
            ids = listed("SecurityGroupId")
        else:
            ids = [v for v in (_query_param(query_params, "NetworkInterfaceOptions.NetworkInterfaceId"),) if v]
        return [f"arn:aws:ec2:{region}:{account_id}:{kind}/{v}" for v in ids]

    resources = [_verified_access_resource(action, query_params, region, account_id)]
    for kind in _VERIFIED_ACCESS_AUTHORIZED.get(action, ()):
        resources += [arn for arn in arns(kind) if arn not in resources]
    return resources


def extract_resource_arn(service: str, method: str, path: str,
                         headers: dict, body: bytes,
                         query_params: dict, region: str,
                         account_id: str) -> str:
    """Construct the resource ARN for the request, or '*' if unknown.

    ``query_params`` is the router's params dict, which for a query-protocol
    POST carries the form-encoded body merged underneath the query string
    (``app._routing_params``). The branches below read it directly.
    """

    if service == "s3":
        parts = [p for p in path.split("/") if p]
        if not parts:
            return "*"  # ListBuckets — no specific resource
        bucket = parts[0]
        if len(parts) >= 2:
            key = "/".join(parts[1:])
            return f"arn:aws:s3:::{bucket}/{key}"
        if method == "POST" and "delete" in query_params:
            # DeleteObjects authorizes per object, not on the bucket: the
            # first key is the primary resource, s3_additional_checks()
            # carries the rest.
            targets = _s3_batch_delete_targets(bucket, body)
            if targets:
                return targets[0][0]
        return f"arn:aws:s3:::{bucket}"

    if service == "dynamodb":
        resources = dynamodb_resource_arns(body, region, account_id)
        if resources:
            return resources[0]
        return "*"

    if service == "bedrock-agentcore" and path.startswith("/resourcepolicy/"):
        return unquote(path[len("/resourcepolicy/"):]) or "*"

    if service == "bedrock-agentcore" and method == "POST":
        return _agentcore_runtime_arn(path) or "*"

    if service == "lambda":
        # Path: /2015-03-31/functions/{name}/...
        path_parts = [p for p in path.split("/") if p]
        if path_parts[1:2] == ["tags"] and len(path_parts) > 2:
            return unquote("/".join(path_parts[2:]))
        if "functions" in path_parts:
            fi = path_parts.index("functions")
            if fi + 1 < len(path_parts):
                func_name = unquote(path_parts[fi + 1])
                if func_name.startswith("arn:"):
                    return func_name
                return f"arn:aws:lambda:{region}:{account_id}:function:{func_name}"
            if method == "POST" and path_parts[-1] == "functions":
                # CreateFunction is checked on the function it creates (Service Authorization Reference).
                func_name = _safe_json_field(body, "FunctionName")
                if isinstance(func_name, str) and func_name:
                    if func_name.startswith("arn:"):
                        return func_name
                    if ":function:" in func_name:  # the partial ARN form, <account>:function:<name>
                        return f"arn:aws:lambda:{region}:{func_name}"
                    return f"arn:aws:lambda:{region}:{account_id}:function:{func_name}"
        if "layers" in path_parts:
            li = path_parts.index("layers")
            if li + 1 < len(path_parts):
                layer_name = path_parts[li + 1]
                return f"arn:aws:lambda:{region}:{account_id}:layer:{layer_name}"
        if "event-source-mappings" in path_parts:
            ei = path_parts.index("event-source-mappings")
            if ei + 1 < len(path_parts):
                uuid = path_parts[ei + 1]
                return f"arn:aws:lambda:{region}:{account_id}:event-source-mapping:{uuid}"
        return "*"

    if service == "sqs":
        # SQS speaks the JSON protocol, so QueueUrl arrives in the body for
        # current SDKs and in the query form for older ones.
        queue_url = _param(body, query_params, "QueueUrl")
        if not queue_url:
            # Query-protocol callers address the queue by path instead:
            # POST /{account_id}/{queue_name}
            parts = [p for p in path.split("/") if p]
            if len(parts) >= 2 and parts[-2].isdigit():
                queue_url = "/".join(parts[-2:])
        if queue_url:
            # The queue belongs to the account its URL names, not always the caller's.
            parts = queue_url.rstrip("/").split("/")
            owner = parts[-2] if len(parts) >= 2 and re.fullmatch(r"\d{12}", parts[-2]) else account_id
            if parts[-1]:
                return f"arn:aws:sqs:{region}:{owner}:{parts[-1]}"
        # QueueName param (CreateQueue, GetQueueUrl)
        queue_name = _param(body, query_params, "QueueName")
        if queue_name:
            owner = _param(body, query_params, "QueueOwnerAWSAccountId")
            owner = owner if isinstance(owner, str) and re.fullmatch(r"\d{12}", owner) else account_id
            return f"arn:aws:sqs:{region}:{owner}:{queue_name}"
        return "*"

    if service == "sns":
        topic_arn = _query_param(query_params, "TopicArn")
        if topic_arn:
            return topic_arn
        target_arn = _query_param(query_params, "TargetArn")
        if target_arn:
            return target_arn
        resource_arn = _query_param(query_params, "ResourceArn")
        if resource_arn:
            return resource_arn
        subscription_arn = _query_param(query_params, "SubscriptionArn")
        if isinstance(subscription_arn, str) and subscription_arn.count(":") >= 6:
            # A subscription action is checked on the subscription's topic (Service Authorization Reference).
            return subscription_arn.rsplit(":", 1)[0]
        # CreateTopic — name in params
        topic_name = _query_param(query_params, "Name")
        if topic_name:
            return f"arn:aws:sns:{region}:{account_id}:{topic_name}"
        return "*"

    if service == "kms":
        key_id = _safe_json_field(body, "KeyId")
        if not key_id:
            # Decrypt, and ReEncrypt's source key, carry no KeyId for symmetric
            # keys — the key is recovered from the ciphertext.
            key_id = _kms_key_id_from_ciphertext(
                _safe_json_field(body, "CiphertextBlob"))
            if key_id:
                # The ciphertext names its key by id; it may belong to another account.
                from ministack.services.kms import ciphertext_key_arn

                return ciphertext_key_arn(key_id)
        if key_id:
            # KeyId can be an ARN, alias, or key ID
            if key_id.startswith("arn:"):
                return key_id
            if key_id.startswith("alias/"):
                return f"arn:aws:kms:{region}:{account_id}:{key_id}"
            return f"arn:aws:kms:{region}:{account_id}:key/{key_id}"
        return "*"

    if service == "secretsmanager":
        secret_id = _safe_json_field(body, "SecretId")
        if not secret_id:
            secret_id = _safe_json_field(body, "Name")
        if secret_id:
            # AWS evaluates against the stored ARN, whose six random characters
            # the request need not carry. The handlers' own lookup reads them;
            # a miss keeps the name-derived ARN.
            from ministack.services import secretsmanager as secretsmanager_svc

            _, secret = secretsmanager_svc._resolve(secret_id)
            if not secret and secret_id.startswith("arn:") and f":{region}:" in secret_id:
                _, secret = secretsmanager_svc._resolve(secret_id, use_arn_scope=True, cross_account=True)
            if secret:
                return secret["ARN"]
            if secret_id.startswith("arn:"):
                return secret_id
            return f"arn:aws:secretsmanager:{region}:{account_id}:secret:{secret_id}"
        return "*"

    if service == "iam":
        # IAM actions target users, roles, policies — extract from params
        # The resource is the entity's ARN with its path: the stored one, or the Path a create names.
        from ministack.services import iam as iam_svc

        path_param = _query_param(query_params, "Path") or "/"
        if not (isinstance(path_param, str) and path_param.startswith("/") and path_param.endswith("/")):
            path_param = "/"
        for param, kind, store in (("RoleName", "role", iam_svc._roles), ("UserName", "user", iam_svc._users),
                                   ("GroupName", "group", iam_svc._groups)):
            name = _query_param(query_params, param)
            if name and param == "GroupName" and _query_param(query_params, "PolicyArn"):
                break
            if name:
                entity = store.get_scoped(account_id, None, name) if isinstance(name, str) else None
                if isinstance(entity, dict) and isinstance(entity.get("Arn"), str):
                    return entity["Arn"]
                return f"arn:aws:iam::{account_id}:{kind}{path_param}{name}"
        policy_arn = _query_param(query_params, "PolicyArn")
        if policy_arn:
            return policy_arn
        return "*"

    if service == "sts":
        role_arn = _query_param(query_params, "RoleArn") or _safe_json_field(body, "RoleArn")
        if role_arn:
            return role_arn
        return "*"

    # --- Target-based (JSON body) services ---

    if service == "events":
        buses = eventbridge_resource_arns(body, region, account_id)
        if buses:
            return buses[0]
        name = _safe_json_field(body, "Name") or _safe_json_field(body, "RuleName")
        bus = _safe_json_field(body, "EventBusName") or "default"
        if name:
            return f"arn:aws:events:{region}:{account_id}:rule/{bus}/{name}"
        bus_only = _safe_json_field(body, "EventBusName")
        if bus_only:
            if bus_only.startswith("arn:"):
                return bus_only
            return f"arn:aws:events:{region}:{account_id}:event-bus/{bus_only}"
        return "*"

    if service == "states":
        arn = _safe_json_field(body, "stateMachineArn")
        if arn:
            return arn
        arn = _safe_json_field(body, "executionArn")
        if arn:
            return arn
        arn = _safe_json_field(body, "activityArn")
        if arn:
            return arn
        name = _safe_json_field(body, "name")
        if name:
            return f"arn:aws:states:{region}:{account_id}:stateMachine:{name}"
        return "*"

    if service == "kinesis":
        # The resource-policy operations name their stream or consumer as ResourceARN.
        arn = _safe_json_field(body, "ResourceARN") or _safe_json_field(body, "StreamARN")
        if arn:
            return arn
        name = _safe_json_field(body, "StreamName")
        if name:
            return f"arn:aws:kinesis:{region}:{account_id}:stream/{name}"
        return "*"

    if service == "logs":
        action = headers.get("x-amz-target", "").rsplit(".", 1)[-1]
        if action in {"TagResource", "UntagResource", "ListTagsForResource"}:
            return _safe_json_field(body, "resourceArn") or "*"
        name = _safe_json_field(body, "logGroupName")
        if name:
            return f"arn:aws:logs:{region}:{account_id}:log-group:{name}"
        return "*"

    if service == "glue":
        db = _safe_json_field(body, "DatabaseName")
        if db:
            return f"arn:aws:glue:{region}:{account_id}:database/{db}"
        name = _safe_json_field(body, "Name")
        if name:
            return f"arn:aws:glue:{region}:{account_id}:table/{name}"
        crawler = _safe_json_field(body, "CrawlerName")
        if crawler:
            return f"arn:aws:glue:{region}:{account_id}:crawler/{crawler}"
        job = _safe_json_field(body, "JobName")
        if job:
            return f"arn:aws:glue:{region}:{account_id}:job/{job}"
        return f"arn:aws:glue:{region}:{account_id}:catalog"

    if service == "codebuild":
        name = _safe_json_field(body, "projectName") or _safe_json_field(body, "name")
        if name:
            return f"arn:aws:codebuild:{region}:{account_id}:project/{name}"
        return "*"

    if service == "codedeploy":
        app = _safe_json_field(body, "applicationName")
        group = _safe_json_field(body, "deploymentGroupName")
        if app and group:
            return f"arn:aws:codedeploy:{region}:{account_id}:deploymentgroup:{app}/{group}"
        if app:
            return f"arn:aws:codedeploy:{region}:{account_id}:application:{app}"
        return "*"

    if service == "ecr":
        name = _safe_json_field(body, "repositoryName")
        if name:
            return f"arn:aws:ecr:{region}:{account_id}:repository/{name}"
        return "*"

    if service == "config":
        name = _safe_json_field(body, "ConfigRuleName")
        if name:
            return f"arn:aws:config:{region}:{account_id}:config-rule/{name}"
        return "*"

    if service == "athena":
        wg = _safe_json_field(body, "WorkGroup")
        if wg:
            return f"arn:aws:athena:{region}:{account_id}:workgroup/{wg}"
        return "*"

    if service == "servicediscovery":
        sid = _safe_json_field(body, "ServiceId") or _safe_json_field(body, "Id")
        if sid:
            return f"arn:aws:servicediscovery:{region}:{account_id}:service/{sid}"
        nid = _safe_json_field(body, "NamespaceId")
        if nid:
            return f"arn:aws:servicediscovery:{region}:{account_id}:namespace/{nid}"
        name = _safe_json_field(body, "Name")
        if name:
            return f"arn:aws:servicediscovery:{region}:{account_id}:namespace/{name}"
        return "*"

    if service == "opensearch":
        name = _safe_json_field(body, "DomainName")
        if name:
            return f"arn:aws:es:{region}:{account_id}:domain/{name}"
        return "*"

    if service == "organizations":
        return f"arn:aws:organizations::{account_id}:organization/*"

    if service == "wafv2":
        arn = _safe_json_field(body, "ARN")
        if arn:
            return arn
        scope = str(_safe_json_field(body, "Scope") or "REGIONAL").upper()
        prefix = f"arn:aws:wafv2:{region}:{account_id}:{'global' if scope == 'CLOUDFRONT' else 'regional'}"
        action = _action_from_target(headers) or ""
        if action == "DescribeManagedRuleGroup":
            return f"{prefix}/managedruleset/*/*"
        name = _safe_json_field(body, "Name")
        operation = re.fullmatch(r"(Create|Get|Update|Delete)(IPSet|RegexPatternSet|RuleGroup|WebACL)", action)
        if name and operation:
            verb, resource_type = operation.groups()
            resource_id = "*" if verb == "Create" else _safe_json_field(body, "Id") or "*"
            return f"{prefix}/{resource_type.lower()}/{name}/{resource_id}"
        return "*"

    if service in ("elasticmapreduce", "emr"):
        cid = _safe_json_field(body, "ClusterId") or _safe_json_field(body, "JobFlowId")
        if cid:
            return f"arn:aws:elasticmapreduce:{region}:{account_id}:cluster/{cid}"
        name = _safe_json_field(body, "Name")
        if name:
            return f"arn:aws:elasticmapreduce:{region}:{account_id}:cluster/*"
        return "*"

    if service == "transfer":
        sid = _safe_json_field(body, "ServerId")
        if sid:
            return f"arn:aws:transfer:{region}:{account_id}:server/{sid}"
        return "*"

    if service == "firehose":
        name = _safe_json_field(body, "DeliveryStreamName")
        if name:
            return f"arn:aws:firehose:{region}:{account_id}:deliverystream/{name}"
        return "*"

    if service == "backup":
        vault = _safe_json_field(body, "BackupVaultName")
        if vault:
            return f"arn:aws:backup:{region}:{account_id}:backup-vault:{vault}"
        return "*"

    # --- Target-based services using JSON body for ECS/EKS ---

    if service == "ecs":
        cluster = _safe_json_field(body, "cluster")
        if cluster:
            if cluster.startswith("arn:"):
                return cluster
            return f"arn:aws:ecs:{region}:{account_id}:cluster/{cluster}"
        task_def = _safe_json_field(body, "taskDefinition")
        if task_def:
            if task_def.startswith("arn:"):
                return task_def
            return f"arn:aws:ecs:{region}:{account_id}:task-definition/{task_def}"
        service_name = _safe_json_field(body, "serviceName")
        if service_name:
            return f"arn:aws:ecs:{region}:{account_id}:service/*/{service_name}"
        return "*"

    if service == "eks":
        name = _safe_json_field(body, "name")
        if not name:
            # EKS REST: /clusters/{name}
            parts = [p for p in path.split("/") if p]
            if "clusters" in parts:
                ci = parts.index("clusters")
                if ci + 1 < len(parts):
                    name = parts[ci + 1]
        if name:
            return f"arn:aws:eks:{region}:{account_id}:cluster/{name}"
        return "*"

    # --- Query-based services ---

    if service == "acm":
        arn = _param(body, query_params, "CertificateArn")
        if arn:
            return arn
        return "*"

    if service == "cloudformation":
        set_name = _query_param(query_params, "StackSetName")
        if set_name and _query_param(query_params, "Action") in ("DescribeStackSet", "ListStackInstances"):
            # A StackSet's ARN ends in its StackSetId, whether named by name or by ID.
            from ministack.services.cloudformation import _stack_sets
            rec = next((r for r in _stack_sets.values_scoped(account_id, region) if r["StackSetId"] == set_name
                        or (r["StackSetName"] == set_name and r["Status"] == "ACTIVE")), None)
            return f"arn:aws:cloudformation:{region}:{account_id}:stackset/{rec['StackSetId'] if rec else set_name}"
        name = _query_param(query_params, "StackName")
        if name:
            if name.startswith("arn:"):
                return name
            return f"arn:aws:cloudformation:{region}:{account_id}:stack/{name}/*"
        return "*"

    if service == "monitoring":
        # CloudWatch alarms
        name = _param(body, query_params, "AlarmName")
        if name:
            return f"arn:aws:cloudwatch:{region}:{account_id}:alarm:{name}"
        ns = _query_param(query_params, "Namespace")
        if ns:
            return "*"  # Metrics don't have individual ARNs
        return "*"

    if service == "autoscaling":
        name = _query_param(query_params, "AutoScalingGroupName")
        if name:
            return f"arn:aws:autoscaling:{region}:{account_id}:autoScalingGroup:*:autoScalingGroupName/{name}"
        return "*"

    if service == "elasticache":
        cid = _query_param(query_params, "CacheClusterId")
        if cid:
            return f"arn:aws:elasticache:{region}:{account_id}:cluster:{cid}"
        rgid = _query_param(query_params, "ReplicationGroupId")
        if rgid:
            return f"arn:aws:elasticache:{region}:{account_id}:replicationgroup:{rgid}"
        return "*"

    if service == "elasticloadbalancing":
        arn = _query_param(query_params, "LoadBalancerArn")
        if arn:
            return arn
        arn = _query_param(query_params, "TargetGroupArn")
        if arn:
            return arn
        arn = _query_param(query_params, "ListenerArn")
        if arn:
            return arn
        return "*"

    if service == "rds":
        name = _query_param(query_params, "DBInstanceIdentifier")
        if name:
            return f"arn:aws:rds:{region}:{account_id}:db:{name}"
        name = _query_param(query_params, "DBClusterIdentifier")
        if name:
            return f"arn:aws:rds:{region}:{account_id}:cluster:{name}"
        return "*"

    if service == "ses":
        identity = _query_param(query_params, "Identity")
        if identity:
            return f"arn:aws:ses:{region}:{account_id}:identity/{identity}"
        return _ses_v2_resource_arn(method, path, body, region, account_id)

    if service == "signer":
        # StartSigningJob, GetSigningProfile, CancelSigningProfile and the
        # three profile-permission actions are scoped to the profile,
        # DescribeSigningJob to the job; ListSigningJobs and PutSigningProfile
        # carry no resource (Service Authorization Reference). The ARNs put a
        # `/` before the resource type: arn:aws:signer:r:a:/signing-profiles/n
        parts = [p for p in path.split("/") if p]
        if (parts and parts[0] == "signing-profiles" and len(parts) > 1
                and not (method == "PUT" and len(parts) == 2)):
            return f"arn:aws:signer:{region}:{account_id}:/signing-profiles/{parts[1]}"
        if parts and parts[0] == "signing-jobs":
            if len(parts) > 1:
                return f"arn:aws:signer:{region}:{account_id}:/signing-jobs/{parts[1]}"
            if method == "POST":
                profile = _safe_json_field(body, "profileName")
                if profile:
                    return f"arn:aws:signer:{region}:{account_id}:/signing-profiles/{profile}"
        return "*"

    if service == "ssm":
        action = _action_from_target(headers)
        if action in {"AddTagsToResource", "RemoveTagsFromResource", "ListTagsForResource"}:
            try:
                data = json.loads(body) if body else {}
            except (json.JSONDecodeError, TypeError):
                return "*"
            if not isinstance(data, dict) or data.get("ResourceType", "Parameter") != "Parameter":
                return "*"
            resource_id = data.get("ResourceId", "")
            if not isinstance(resource_id, str) or not resource_id:
                return "*"
            if resource_id.startswith("arn:"):
                # The handler also accepts parameter ARN aliases. Authorize
                # accepted local aliases as the canonical parameter resource,
                # while retaining foreign and malformed ARNs as supplied.
                from ministack.services.ssm import _parameter_name_from_arn

                parsed = _parameter_name_from_arn(resource_id)
                if parsed and parsed[0] == account_id and parsed[1] == region:
                    resource_id = parsed[2]
                else:
                    return resource_id
            return f"arn:aws:ssm:{region}:{account_id}:parameter/{resource_id.lstrip('/')}"
        name = _param(body, query_params, "Name")
        if name:
            return f"arn:aws:ssm:{region}:{account_id}:parameter{name if name.startswith('/') else '/' + name}"
        # GetParameters: the first name here, the rest in the caller.
        named = ssm_parameter_arns(action, body, region, account_id)
        if named:
            return named[0]
        return "*"

    if service == "route53":
        zone_id = _query_param(query_params, "HostedZoneId")
        if not zone_id:
            # REST: /2013-04-01/hostedzone/{id}
            parts = [p for p in path.split("/") if p]
            if "hostedzone" in parts:
                hi = parts.index("hostedzone")
                if hi + 1 < len(parts):
                    zone_id = parts[hi + 1]
        if zone_id:
            return f"arn:aws:route53:::hostedzone/{zone_id}"
        return "*"

    if service == "cloudfront":
        # REST: /2020-05-31/distribution/{id}, /2020-05-31/vpc-origin/{id}
        parts = [p for p in path.split("/") if p]
        if "distribution" in parts:
            di = parts.index("distribution")
            if di + 1 < len(parts):
                return f"arn:aws:cloudfront::{account_id}:distribution/{parts[di + 1]}"
        if "vpc-origin" in parts:
            vi = parts.index("vpc-origin")
            if vi + 1 < len(parts):
                return f"arn:aws:cloudfront::{account_id}:vpcorigin/{parts[vi + 1]}"
            if method == "POST":
                # CreateVpcOrigin authorizes on every VPC origin of the account.
                return f"arn:aws:cloudfront::{account_id}:vpcorigin/*"
        return "*"

    if service in ("cognito-idp", "cognito_idp"):
        pool_id = _safe_json_field(body, "UserPoolId")
        if pool_id:
            return f"arn:aws:cognito-idp:{region}:{account_id}:userpool/{pool_id}"
        return "*"

    if service in ("cognito-identity", "cognito_identity"):
        pool_id = _safe_json_field(body, "IdentityPoolId")
        if pool_id:
            return f"arn:aws:cognito-identity:{region}:{account_id}:identitypool/{pool_id}"
        return "*"

    # --- Simple REST path services ---

    if service == "scheduler":
        parts = [p for p in path.split("/") if p]
        if "schedules" in parts:
            si = parts.index("schedules")
            if si + 1 < len(parts):
                return f"arn:aws:scheduler:{region}:{account_id}:schedule/default/{parts[si + 1]}"
        if "schedule-groups" in parts:
            gi = parts.index("schedule-groups")
            if gi + 1 < len(parts):
                return f"arn:aws:scheduler:{region}:{account_id}:schedule-group/{parts[gi + 1]}"
        return "*"

    if service == "pipes":
        parts = [p for p in path.split("/") if p]
        if "pipes" in parts:
            pi = parts.index("pipes")
            if pi + 1 < len(parts):
                return f"arn:aws:pipes:{region}:{account_id}:pipe/{parts[pi + 1]}"
        return "*"

    if service == "location":
        # /tracking/v0/trackers/{TrackerName}[/...]; the ARN service is geo.
        parts = [p for p in path.split("/") if p]
        if "trackers" in parts:
            ti = parts.index("trackers")
            if ti + 1 < len(parts):
                return f"arn:aws:geo:{region}:{account_id}:tracker/{parts[ti + 1]}"
        return "*"

    if service == "mq":
        parts = [p for p in path.split("/") if p]
        if "brokers" in parts:
            bi = parts.index("brokers")
            if bi + 1 < len(parts):
                return f"arn:aws:mq:{region}:{account_id}:broker:{parts[bi + 1]}:*"
        return "*"

    if service == "kafka":
        parts = [p for p in path.split("/") if p]
        if "clusters" in parts:
            ci = parts.index("clusters")
            if ci + 1 < len(parts):
                return f"arn:aws:kafka:{region}:{account_id}:cluster/{parts[ci + 1]}/*"
        return "*"

    if service == "dsql":
        parts = [p for p in path.split("/") if p]
        if "clusters" in parts:
            ci = parts.index("clusters")
            if ci + 1 < len(parts):
                return f"arn:aws:dsql:{region}:{account_id}:cluster/{parts[ci + 1]}"
        return "*"

    if service == "mediaconnect":
        parts = [p for p in path.split("/") if p]
        if "flows" in parts:
            fi = parts.index("flows")
            if fi + 1 < len(parts):
                return f"arn:aws:mediaconnect:{region}:{account_id}:flow:{parts[fi + 1]}:*"
        return "*"

    if service == "inspector2":
        return "*"  # Mostly account-level operations, no per-resource ARNs

    if service == "elasticfilesystem":
        parts = [p for p in path.split("/") if p]
        if "file-systems" in parts:
            fi = parts.index("file-systems")
            if fi + 1 < len(parts):
                return f"arn:aws:elasticfilesystem:{region}:{account_id}:file-system/{parts[fi + 1]}"
        if "mount-targets" in parts:
            mi = parts.index("mount-targets")
            if mi + 1 < len(parts):
                return f"arn:aws:elasticfilesystem:{region}:{account_id}:file-system/*"
        if "access-points" in parts:
            ai = parts.index("access-points")
            if ai + 1 < len(parts):
                return f"arn:aws:elasticfilesystem:{region}:{account_id}:access-point/{parts[ai + 1]}"
        return "*"

    if service == "cloudtrail":
        name = _safe_json_field(body, "Name") or _safe_json_field(body, "TrailName")
        if name:
            if name.startswith("arn:"):
                return name
            return f"arn:aws:cloudtrail:{region}:{account_id}:trail/{name}"
        return "*"

    if service == "s3tables":
        parts = [p for p in path.split("/") if p]
        if "buckets" in parts:
            bi = parts.index("buckets")
            if bi + 1 < len(parts):
                bucket = parts[bi + 1]
                if "tables" in parts:
                    ti = parts.index("tables")
                    if ti + 1 < len(parts):
                        return f"arn:aws:s3tables:{region}:{account_id}:bucket/{bucket}/table/{parts[ti + 1]}"
                return f"arn:aws:s3tables:{region}:{account_id}:bucket/{bucket}"
        return "*"

    if service == "s3files":
        parts = [p for p in path.split("/") if p]
        if "file-systems" in parts:
            fi = parts.index("file-systems")
            if fi + 1 < len(parts):
                return f"arn:aws:s3:{region}:{account_id}:file-system/{parts[fi + 1]}"
        return "*"

    if service == "resource-groups":
        parts = [p for p in path.split("/") if p]
        if "groups" in parts:
            gi = parts.index("groups")
            if gi + 1 < len(parts):
                return f"arn:aws:resource-groups:{region}:{account_id}:group/{parts[gi + 1]}"
        return "*"

    if service == "rds-data":
        arn = _safe_json_field(body, "resourceArn")
        if arn:
            return arn
        return "*"

    if service == "appconfig":
        parts = [p for p in path.split("/") if p]
        if "applications" in parts:
            ai = parts.index("applications")
            if ai + 1 < len(parts):
                app_id = parts[ai + 1]
                if "environments" in parts:
                    ei = parts.index("environments")
                    if ei + 1 < len(parts):
                        return f"arn:aws:appconfig:{region}:{account_id}:application/{app_id}/environment/{parts[ei + 1]}"
                if "configurationprofiles" in parts:
                    ci = parts.index("configurationprofiles")
                    if ci + 1 < len(parts):
                        return f"arn:aws:appconfig:{region}:{account_id}:application/{app_id}/configurationprofile/{parts[ci + 1]}"
                return f"arn:aws:appconfig:{region}:{account_id}:application/{app_id}"
        if "deploymentstrategies" in parts:
            di = parts.index("deploymentstrategies")
            if di + 1 < len(parts):
                return f"arn:aws:appconfig:{region}:{account_id}:deploymentstrategy/{parts[di + 1]}"
        return "*"

    if service == "appconfigdata":
        return "*"  # Session-based, no per-resource ARN

    # --- EC2 (query-based, many resource types) ---

    if service == "ec2":
        # EC2 uses query params. Try resource ID fields in priority order.
        # Verified Access: the resource AWS names when it denies the call.
        # These come before the generic fields: CreateVerifiedAccessEndpoint
        # also carries SecurityGroupId.1.
        action = _query_param(query_params, "Action")
        if "VerifiedAccess" in action and not action.startswith("DescribeVerifiedAccess"):
            return _verified_access_resource(action, query_params, region, account_id)
        _EC2_RESOURCE_FIELDS = [
            ("InstanceId.1", "instance"),
            ("InstanceId", "instance"),
            ("VpcId", "vpc"),
            ("SubnetId", "subnet"),
            ("SecurityGroupId.1", "security-group"),
            ("GroupId", "security-group"),
            ("GroupName", "security-group"),
            ("VolumeId", "volume"),
            ("KeyName", "key-pair"),
            ("ImageId", "image"),
            ("InternetGatewayId", "internet-gateway"),
            ("RouteTableId", "route-table"),
            ("NetworkInterfaceId", "network-interface"),
            ("AllocationId", "elastic-ip"),
            ("SnapshotId", "snapshot"),
            ("VpcEndpointId.1", "vpc-endpoint"),
        ]
        for field, rtype in _EC2_RESOURCE_FIELDS:
            val = _query_param(query_params, field)
            if val:
                return f"arn:aws:ec2:{region}:{account_id}:{rtype}/{val}"
        return "*"

    # --- IoT (REST path-based, multiple resource types) ---

    # Both data planes carry iot: actions on iot: ARNs, and their paths are the
    # ones the map below already names: a publish is /topics/{topic}, a shadow
    # and a job execution are /things/{thingName}/... . Routed by credential
    # scope, they arrive here as their own service keys.
    if service in ("iot", "iot-data", "iot-jobs-data"):
        parts = [p for p in path.split("/") if p]
        # Publish and the retained-message calls take everything after the
        # prefix as the topic, and a topic is multi-level: the ARN is
        # topic/sensors/a/temperature, not topic/sensors. The path is already
        # decoded, so a %41 left in it is part of the topic name.
        if len(parts) > 1 and parts[0] in ("topics", "retainedMessage"):
            topic = "/".join(parts[1:])
            return f"arn:aws:iot:{region}:{account_id}:topic/{topic}"
        # The tagging calls authorize on the resource they name in resourceArn,
        # read from where the handler reads it: the body of a POST, the query of a GET.
        if parts in (["tags"], ["untag"]):
            arn = (_safe_json_field(body, "resourceArn") if method == "POST"
                   else _query_param(query_params, "resourceArn"))
            return arn if isinstance(arn, str) and arn else "*"
        # A membership call is checked on the thing group and the thing its body
        # names: the group here, the thing in iot_resource_arns()[1:].
        membership = iot_resource_arns(method, path, body, region, account_id)
        if membership:
            return membership[0]
        _IOT_RESOURCES = {
            "things": "thing",
            "thing-types": "thingtype",
            "thing-groups": "thinggroup",
            "policies": "policy",
            "certificates": "cert",
            "rules": "rule",
            "jobs": "job",
            "provisioning-templates": "provisioningtemplate",
            "job-templates": "jobtemplate",
        }
        for segment, rtype in _IOT_RESOURCES.items():
            if segment in parts:
                si = parts.index(segment)
                if si + 1 < len(parts):
                    return f"arn:aws:iot:{region}:{account_id}:{rtype}/{parts[si + 1]}"
        return "*"

    # --- API Gateway (REST path-based) ---

    if service == "apigateway":
        # Management ARNs retain the complete resource/collection path and
        # have an empty account component. The v2 endpoint prefix is not part
        # of the ARN. Decode URI labels, including the HTTP API $default stage.
        # AWS ignores trailing slashes when authorizing management resources,
        # as our control-plane handlers do when resolving the target resource.
        resource_path = unquote(path[3:] if path.startswith("/v2/") else path).rstrip("/")
        if resource_path.startswith("/tags/"):
            # Tags: ::/tags/{url-encoded-resource-arn} (API Gateway ARN reference).
            resource_path = "/tags/" + quote(resource_path[len("/tags/"):], safe="")
        return f"arn:aws:apigateway:{region}::{resource_path}"

    # --- Bedrock (REST path-based, multiple sub-services) ---

    if service == "bedrock":
        parts = [p for p in path.split("/") if p]
        if "foundation-models" in parts:
            fi = parts.index("foundation-models")
            if fi + 1 < len(parts):
                return f"arn:aws:bedrock:{region}::foundation-model/{parts[fi + 1]}"
        if "custom-models" in parts:
            ci = parts.index("custom-models")
            if ci + 1 < len(parts):
                return f"arn:aws:bedrock:{region}:{account_id}:custom-model/{parts[ci + 1]}"
        if "guardrails" in parts:
            gi = parts.index("guardrails")
            if gi + 1 < len(parts):
                return f"arn:aws:bedrock:{region}:{account_id}:guardrail/{parts[gi + 1]}"
        if "inference-profiles" in parts:
            ii = parts.index("inference-profiles")
            if ii + 1 < len(parts):
                return f"arn:aws:bedrock:{region}:{account_id}:inference-profile/{parts[ii + 1]}"
        return "*"

    if service == "bedrock-runtime":
        parts = [p for p in path.split("/") if p]
        if "model" in parts:
            mi = parts.index("model")
            if mi + 1 < len(parts):
                model_id = parts[mi + 1]
                return f"arn:aws:bedrock:{region}::foundation-model/{model_id}"
        return "*"

    if service == "bedrock-agent":
        parts = [p for p in path.split("/") if p]
        if "agents" in parts:
            ai = parts.index("agents")
            if ai + 1 < len(parts):
                return f"arn:aws:bedrock:{region}:{account_id}:agent/{parts[ai + 1]}"
        if "knowledgebases" in parts:
            ki = parts.index("knowledgebases")
            if ki + 1 < len(parts):
                return f"arn:aws:bedrock:{region}:{account_id}:knowledge-base/{parts[ki + 1]}"
        if "flows" in parts:
            fi = parts.index("flows")
            if fi + 1 < len(parts):
                return f"arn:aws:bedrock:{region}:{account_id}:flow/{parts[fi + 1]}"
        if "prompts" in parts:
            pi = parts.index("prompts")
            if pi + 1 < len(parts):
                return f"arn:aws:bedrock:{region}:{account_id}:prompt/{parts[pi + 1]}"
        return "*"

    if service == "bedrock-agent-runtime":
        parts = [p for p in path.split("/") if p]
        if "knowledgebases" in parts:
            ki = parts.index("knowledgebases")
            if ki + 1 < len(parts):
                return f"arn:aws:bedrock:{region}:{account_id}:knowledge-base/{parts[ki + 1]}"
        if "agents" in parts:
            ai = parts.index("agents")
            if ai + 1 < len(parts):
                return f"arn:aws:bedrock:{region}:{account_id}:agent/{parts[ai + 1]}"
        return "*"

    # --- AppSync (REST path-based) ---

    if service == "appsync":
        parts = [p for p in path.split("/") if p]
        if "apis" in parts:
            ai = parts.index("apis")
            if ai + 1 < len(parts):
                api_id = parts[ai + 1]
                # Sub-resources
                if "datasources" in parts:
                    di = parts.index("datasources")
                    if di + 1 < len(parts):
                        return f"arn:aws:appsync:{region}:{account_id}:apis/{api_id}/datasources/{parts[di + 1]}"
                if "types" in parts:
                    ti = parts.index("types")
                    if ti + 1 < len(parts):
                        return f"arn:aws:appsync:{region}:{account_id}:apis/{api_id}/types/{parts[ti + 1]}"
                return f"arn:aws:appsync:{region}:{account_id}:apis/{api_id}"
        return "*"

    return "*"


def eventbridge_resource_arns(body: bytes, region: str, account_id: str) -> list[str]:
    """Every event-bus ARN a ``PutEvents`` request addresses, in request order.

    AWS authorizes ``events:PutEvents`` per bus, and one call can carry entries
    for several, so the caller checks each. Entries that are not objects, and
    bus names that are not strings, are skipped rather than crashing the
    enforcement path on a malformed request.
    """
    try:
        data = json.loads(body or b"{}")
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
        return []
    entries = data.get("Entries") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        return []
    arns = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        bus = entry.get("EventBusName")
        if not isinstance(bus, str) or not bus:
            bus = "default"
        arn = bus if bus.startswith("arn:") else (
            f"arn:aws:events:{region}:{account_id}:event-bus/{bus}")
        if arn not in arns:
            arns.append(arn)
    return arns


def eventbridge_entry_checks(body: bytes, region: str, account_id: str) -> list[tuple[str, dict]]:
    """``(bus ARN, condition keys)`` for each ``PutEvents`` entry, in request order: AWS checks every entry against
    its own bus with its ``events:source`` and ``events:detail-type``."""
    try:
        data = json.loads(body or b"{}")
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
        return []
    entries = data.get("Entries") if isinstance(data, dict) else None
    checks = []
    for entry in entries if isinstance(entries, list) else []:
        if not isinstance(entry, dict):
            continue
        bus = entry.get("EventBusName")
        if not isinstance(bus, str) or not bus:
            bus = "default"
        arn = bus if bus.startswith("arn:") else f"arn:aws:events:{region}:{account_id}:event-bus/{bus}"
        context = {"events:eventbusinvocation": "false"}
        for key, field in (("events:source", "Source"), ("events:detail-type", "DetailType")):
            if isinstance(entry.get(field), str):
                context[key] = entry[field]
        checks.append((arn, context))
    return checks


def _dynamodb_table_arn(table: str, region: str, account_id: str) -> str:
    """TableName also accepts the table's ARN."""
    if table.startswith("arn:"):
        return table
    return f"arn:aws:dynamodb:{region}:{account_id}:table/{table}"


def dynamodb_resource_arns(body: bytes, region: str, account_id: str) -> list[str]:
    """Return every table ARN addressed by a DynamoDB JSON request."""
    try:
        data = json.loads(body or b"{}")
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
        return []
    table = data.get("TableName") if isinstance(data, dict) else None
    resource = data.get("ResourceArn") if isinstance(data, dict) else None
    if not table and isinstance(resource, str) and resource.startswith("arn:"):
        # Tag and resource-policy actions are checked on the table or stream they name.
        return [resource]
    if isinstance(table, str) and table:
        index = data.get("IndexName")
        suffix = f"/index/{index}" if isinstance(index, str) and index else ""
        return [_dynamodb_table_arn(table, region, account_id) + suffix]
    else:
        request_items = data.get("RequestItems") if isinstance(data, dict) else None
        tables = list(request_items) if isinstance(request_items, dict) else []
    return [
        _dynamodb_table_arn(name, region, account_id)
        for name in tables
        if isinstance(name, str) and name
    ]


def ssm_parameter_arns(action: str, body: bytes, region: str, account_id: str) -> list[str]:
    """The parameter ARNs a ``GetParameters`` request names in ``Names``, in request order.
    AWS authorizes the call on each of them, before looking any up."""
    if action != "GetParameters":
        return []
    try:
        data = json.loads(body or b"{}")
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
        return []
    names = data.get("Names") if isinstance(data, dict) else None
    if not isinstance(names, list):
        return []
    return [
        name if name.startswith("arn:")
        else f"arn:aws:ssm:{region}:{account_id}:parameter{name if name.startswith('/') else '/' + name}"
        for name in names
        if isinstance(name, str) and name
    ]


_IOT_MEMBERSHIP_PATHS = ("/thing-groups/addThingToThingGroup", "/thing-groups/removeThingFromThingGroup")


def iot_resource_arns(method: str, path: str, body: bytes, region: str, account_id: str) -> list[str]:
    """The thing group and the thing a thing-group membership call names, in the order AWS checks them."""
    if method not in ("PUT", "POST") or path not in _IOT_MEMBERSHIP_PATHS:
        return []
    try:
        data = json.loads(body or b"{}")
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
        data = {}
    if not isinstance(data, dict):
        data = {}
    arns = []
    for field, rtype in (("thingGroup", "thinggroup"), ("thing", "thing")):
        # The handler refuses a body whose name and ARN differ, and an ARN of
        # another region names the resource of the request's region.
        name, arn = data.get(f"{field}Name"), data.get(f"{field}Arn")
        try:
            spec = parse_arn(arn)
        except ArnParseError:
            spec = None
        if isinstance(name, str) and name:
            arns.append(f"arn:aws:iot:{region}:{account_id}:{rtype}/{name}")
        elif spec and spec.service == "iot" and spec.account_id == account_id and spec.resource.startswith(f"{rtype}/"):
            arns.append(f"arn:aws:iot:{region}:{account_id}:{spec.resource}")
        else:
            arns.append(arn if isinstance(arn, str) and arn else "*")
    return arns


def logs_service_context(action: str, body: bytes, resource_arn: str,
                         region: str, account_id: str) -> dict:
    """Tag conditions from the Logs payload and the existing scoped resource.

    Read stored tags before dispatch: incoming tags must not replace ownership
    context, and an untag request must still see the tags it proposes removing.
    """
    from ministack.services import cloudwatch_logs as logs

    try:
        data = json.loads(body or b"{}")
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
        return {}
    if not isinstance(data, dict):
        return {}

    context = {}

    def add_tags(prefix, tags):
        if not isinstance(tags, dict):
            return
        for name, value in tags.items():
            key = f"{prefix}/{name}".lower()
            if key not in context:
                context[key] = value
            else:
                previous = context[key]
                context[key] = (previous if isinstance(previous, list) else [previous]) + [value]

    if action in {"CreateLogGroup", "TagLogGroup", "TagResource"}:
        tags = data.get("tags", {})
        if isinstance(tags, dict):
            add_tags("aws:RequestTag", tags)
            context["aws:TagKeys"] = list(tags)
    elif action in {"UntagLogGroup", "UntagResource"}:
        keys = data.get("tags" if action == "UntagLogGroup" else "tagKeys", [])
        if isinstance(keys, list):
            context["aws:TagKeys"] = keys

    if action == "CreateLogGroup":
        return context
    record = logs.resolve_tag_resource(resource_arn, account_id=account_id, region=region)
    if record is not None:
        add_tags("aws:ResourceTag", record.get("tags", {}))
    return context
_DYNAMODB_TRANSACT_ITEM_ACTIONS = {
    "ConditionCheck": "dynamodb:ConditionCheckItem",
    "Put": "dynamodb:PutItem",
    "Update": "dynamodb:UpdateItem",
    "Delete": "dynamodb:DeleteItem",
    "Get": "dynamodb:GetItem",
}


def _dynamodb_partition_key(table_arn: str) -> str | None:
    """The partition key attribute of the table an ARN names, or None when the table is unknown."""
    from ministack.services import dynamodb as ddb

    parts = table_arn.split(":", 5)
    if len(parts) < 6 or not parts[5].startswith("table/"):
        return None
    table = ddb._tables.get_scoped(parts[4], parts[3], parts[5][len("table/"):].split("/", 1)[0])
    for element in (table or {}).get("KeySchema", []):
        if element.get("KeyType") == "HASH":
            return element.get("AttributeName")
    return None


def _dynamodb_key_value(item, name: str):
    attr = item.get(name) if isinstance(item, dict) else None
    if isinstance(attr, dict) and len(attr) == 1:
        value = next(iter(attr.values()))
        if isinstance(value, str):
            return value
    return None


def _dynamodb_query_key(data: dict, name: str):
    """The partition key value a Query's key condition names."""
    legacy = data.get("KeyConditions")
    if isinstance(legacy, dict) and isinstance(legacy.get(name), dict):
        values = legacy[name].get("AttributeValueList")
        if isinstance(values, list) and values:
            return _dynamodb_key_value({name: values[0]}, name)
    expression = data.get("KeyConditionExpression")
    if not isinstance(expression, str):
        return None
    names = data.get("ExpressionAttributeNames") if isinstance(data.get("ExpressionAttributeNames"), dict) else {}
    values = data.get("ExpressionAttributeValues") if isinstance(data.get("ExpressionAttributeValues"), dict) else {}
    for left, right in re.findall(r"([#\w.]+)\s*=\s*(:\w+)", expression):
        if names.get(left, left) == name:
            return _dynamodb_key_value({name: values.get(right)}, name)
    return None


def dynamodb_leading_keys(iam_action: str, detail, table_arn: str) -> dict:
    """``dynamodb:LeadingKeys`` of a request (or of one transaction item) on one table: the partition key
    value of every item it reads or writes. Empty for Scan and any call that names no item."""
    if not isinstance(detail, dict):
        return {}
    name = _dynamodb_partition_key(table_arn)
    if not name:
        return {}
    action = iam_action.split(":", 1)[-1]
    if action in ("GetItem", "DeleteItem", "UpdateItem", "ConditionCheckItem"):
        values = [_dynamodb_key_value(detail.get("Key"), name)]
    elif action == "PutItem":
        values = [_dynamodb_key_value(detail.get("Item"), name)]
    elif action == "Query":
        values = [_dynamodb_query_key(detail, name)]
    elif action in ("BatchGetItem", "BatchWriteItem"):
        requests = detail.get("RequestItems") if isinstance(detail.get("RequestItems"), dict) else {}
        entry = next((v for k, v in requests.items() if k == table_arn or table_arn.endswith(f":table/{k}")), None)
        if action == "BatchGetItem":
            keys = entry.get("Keys") if isinstance(entry, dict) else None
            values = [_dynamodb_key_value(k, name) for k in keys] if isinstance(keys, list) else []
        else:
            values = []
            for request in entry if isinstance(entry, list) else []:
                if isinstance(request, dict):
                    put, delete = request.get("PutRequest"), request.get("DeleteRequest")
                    values.append(_dynamodb_key_value((put or {}).get("Item") if isinstance(put, dict)
                                                      else (delete or {}).get("Key") if isinstance(delete, dict)
                                                      else None, name))
    else:
        return {}
    values = [v for v in values if v is not None]
    return {"dynamodb:LeadingKeys": list(dict.fromkeys(values))} if values else {}


def dynamodb_transaction_items(body: bytes) -> list:
    """Each transaction item's detail, in the order of ``dynamodb_transaction_checks``."""
    try:
        data = json.loads(body or b"{}")
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
        return []
    items = data.get("TransactItems") if isinstance(data, dict) else None
    details = []
    for item in items if isinstance(items, list) else []:
        if not isinstance(item, dict):
            continue
        for member in _DYNAMODB_TRANSACT_ITEM_ACTIONS:
            detail = item.get(member)
            if isinstance(detail, dict) and isinstance(detail.get("TableName"), str) and detail["TableName"]:
                details.append(detail)
    return details


def dynamodb_transaction_checks(
    iam_action: str, body: bytes, region: str, account_id: str
) -> list[tuple[str, str]]:
    """Per-item ``(action, table ARN)`` checks of a DynamoDB transaction.

    ``TransactWriteItems`` and ``TransactGetItems`` are not IAM actions: each
    item is authorized as the single-item action it performs, on its own table.
    An item naming more than one member (AWS rejects it, the handler does not)
    is checked for every member, so none can ride along unchecked.
    Returns an empty list for any other action or a body with no usable item.
    """
    if iam_action not in ("dynamodb:TransactWriteItems", "dynamodb:TransactGetItems"):
        return []
    try:
        data = json.loads(body or b"{}")
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
        return []
    items = data.get("TransactItems") if isinstance(data, dict) else None
    checks = []
    for item in items if isinstance(items, list) else []:
        if not isinstance(item, dict):
            continue
        for member, action in _DYNAMODB_TRANSACT_ITEM_ACTIONS.items():
            detail = item.get(member)
            table = detail.get("TableName") if isinstance(detail, dict) else None
            if isinstance(table, str) and table:
                checks.append((action, _dynamodb_table_arn(table, region, account_id)))
    return checks


def s3_service_context(iam_action: str, query_params: dict | None, path: str = "",
                       headers: dict | None = None) -> dict:
    """The S3 condition keys a request carries: its signature on every action, listing keys, a
    write's encryption, ACL, storage, copy, lock, tag and conditional-write headers, a read's object tags and version."""
    query_params, headers = query_params or {}, headers or {}
    context = _s3_request_context(query_params, headers)
    if iam_action in ("s3:PutObject", "s3:GetObject", "s3:GetObjectVersion"):
        return {**context, **_s3_object_context(iam_action, query_params, path, headers)}
    if iam_action in ("s3:CreateBucket", "s3:PutObjectAcl", "s3:PutObjectVersionAcl", "s3:PutBucketAcl"):
        context.update(_s3_header_keys(headers, _S3_ACL_HEADERS))
        if iam_action == "s3:CreateBucket":
            context.update(_s3_header_keys(headers, ("x-amz-object-ownership",)))
    if iam_action.endswith("Version") or iam_action.endswith("VersionAcl") or iam_action.endswith("VersionTagging"):
        version_id = _query_param(query_params, "versionId")
        if version_id:
            context["s3:versionid"] = version_id
    if iam_action not in ("s3:ListBucket", "s3:ListBucketVersions"):
        return context
    for param in ("prefix", "delimiter", "max-keys"):
        value = (query_params or {}).get(param)
        if isinstance(value, list):
            value = value[0] if value else None
        if value is not None:
            context[f"s3:{param}"] = value
    return context


_S3_ACL_HEADERS = ("x-amz-acl", "x-amz-grant-read", "x-amz-grant-write", "x-amz-grant-read-acp",
                   "x-amz-grant-write-acp", "x-amz-grant-full-control")
# Write headers whose condition key holds the header's value: s3:<header name>.
_S3_WRITE_HEADERS = ("x-amz-storage-class", "x-amz-copy-source", "x-amz-metadata-directive",
                     "x-amz-website-redirect-location", "x-amz-server-side-encryption-customer-algorithm")
_S3_LOCK_HEADERS = {"x-amz-object-lock-mode": "s3:object-lock-mode",
                    "x-amz-object-lock-retain-until-date": "s3:object-lock-retain-until-date",
                    "x-amz-object-lock-legal-hold": "s3:object-lock-legal-hold"}


def _s3_header_keys(headers: dict, names) -> dict:
    return {f"s3:{name}": headers[name] for name in names if headers.get(name)}


def _s3_request_context(query_params: dict, headers: dict) -> dict:
    """The keys every authenticated S3 request carries (AWS's SigV4 policy keys): s3:authType REST-HEADER or
    REST-QUERY-STRING, s3:signatureversion AWS4-HMAC-SHA256 (AWS for Signature Version 2), s3:signatureAge in
    milliseconds and s3:x-amz-content-sha256 as sent. s3:ResourceAccount is resolved by the evaluator."""
    import time as _time
    from datetime import datetime, timezone

    context: dict = {}
    authorization = headers.get("authorization", "")
    if authorization.startswith("AWS4-HMAC-SHA256"):
        context.update({"s3:authType": "REST-HEADER", "s3:signatureversion": "AWS4-HMAC-SHA256"})
        signed_at = headers.get("x-amz-date", "")
    elif authorization.startswith("AWS "):
        context.update({"s3:authType": "REST-HEADER", "s3:signatureversion": "AWS"})
        signed_at = ""
    elif _query_param(query_params, "X-Amz-Algorithm") == "AWS4-HMAC-SHA256":
        context.update({"s3:authType": "REST-QUERY-STRING", "s3:signatureversion": "AWS4-HMAC-SHA256"})
        signed_at = _query_param(query_params, "X-Amz-Date")
    elif _query_param(query_params, "AWSAccessKeyId") and _query_param(query_params, "Signature"):
        context.update({"s3:authType": "REST-QUERY-STRING", "s3:signatureversion": "AWS"})
        signed_at = ""
    else:
        signed_at = ""
    if signed_at:
        try:
            when = datetime.strptime(signed_at, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).timestamp()
            context["s3:signatureAge"] = str(max(int((_time.time() - when) * 1000), 0))
        except ValueError:
            pass
    if headers.get("x-amz-content-sha256"):
        context["s3:x-amz-content-sha256"] = headers["x-amz-content-sha256"]
    return context


def _s3_object_context(iam_action: str, query_params: dict, path: str, headers: dict) -> dict:
    """s3:x-amz-server-side-encryption(-aws-kms-key-id), s3:x-amz-acl and s3:x-amz-grant-* of a write, s3:ExistingObjectTag of a read."""
    from ministack.services import s3 as s3_svc

    bucket, _, key = path.lstrip("/").partition("/")
    context: dict = {}
    if not key:
        return context
    if iam_action == "s3:PutObject":
        # A part and the completion carry no headers: the upload's own request decides.
        upload_id = _query_param(query_params, "uploadId")
        creates = "uploads" not in query_params and "partNumber" not in query_params
        context["s3:ObjectCreationOperation"] = "true" if creates else "false"
        if creates:
            if headers.get("if-none-match"):
                context["s3:if-none-match"] = headers["if-none-match"]
            if headers.get("if-match"):
                context["s3:if-match"] = headers["if-match"].strip('"')
        sse = (s3_svc.upload_encryption_header(upload_id, bucket) if upload_id
               else headers.get("x-amz-server-side-encryption"))
        if sse:
            context["s3:x-amz-server-side-encryption"] = sse
        kms_key = s3_svc.kms_key_for_condition(bucket, headers, upload_id)
        if kms_key:
            context["s3:x-amz-server-side-encryption-aws-kms-key-id"] = kms_key
        if not upload_id:
            context.update(_s3_header_keys(headers, _S3_ACL_HEADERS + _S3_WRITE_HEADERS))
            context.update({key: headers[name] for name, key in _S3_LOCK_HEADERS.items() if headers.get(name)})
            tags = {}
            for pair in (headers.get("x-amz-tagging") or "").split("&"):
                if pair:
                    name, _, value = pair.partition("=")
                    tags[unquote(name.replace("+", " "))] = unquote(value.replace("+", " "))
            if tags:
                context.update({f"s3:RequestObjectTag/{name}": value for name, value in tags.items()})
                context["s3:RequestObjectTagKeys"] = list(tags)
    else:
        for name, value in s3_svc.object_tags_for_condition(bucket, key, query_params).items():
            context[f"s3:ExistingObjectTag/{name}"] = value
        version_id = _query_param(query_params, "versionId")
        if iam_action == "s3:GetObjectVersion" and version_id:
            context["s3:versionid"] = version_id
    return context


def dynamodb_service_context(body: bytes) -> dict:
    """The DynamoDB condition keys a request carries.

    ``dynamodb:Attributes`` is the list of *top-level* attributes the request
    names: AWS resolves a ``ProjectionExpression`` of ``"Name, Address.City"``
    to ``["Name", "Address"]``, and a placeholder is substituted per path
    segment, not on the whole path. The key is omitted when the request names
    no attributes, which is how AWS evaluates it ("evaluated only on the
    attributes specified in the request").

    ``dynamodb:Select`` always has a value on AWS for the operations that
    return attributes (``ALL_ATTRIBUTES`` unless the request says otherwise),
    so it is set on every request: leaving it unresolved lets a policy that
    conditions on it with ``StringEqualsIfExists`` pass a request AWS refuses.
    """
    try:
        data = json.loads(body or b"{}")
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
        return {}
    if not isinstance(data, dict):
        return {}
    names = data.get("ExpressionAttributeNames")
    names = names if isinstance(names, dict) else {}

    attributes = []
    projection = data.get("ProjectionExpression")
    if isinstance(projection, str):
        for part in projection.split(","):
            # Top level only: the path's first segment, before any "." or "[".
            head = re.split(r"[.\[]", part.strip(), maxsplit=1)[0].strip()
            if head:
                attributes.append(names.get(head, head))
    # AttributesToGet is the legacy form of the same projection.
    legacy = data.get("AttributesToGet")
    if isinstance(legacy, list):
        attributes.extend(a for a in legacy if isinstance(a, str) and a)

    context = {}
    if attributes:
        context["dynamodb:Attributes"] = attributes
    select = data.get("Select")
    if not isinstance(select, str) or not select:
        select = "SPECIFIC_ATTRIBUTES" if attributes else "ALL_ATTRIBUTES"
    context["dynamodb:Select"] = select
    return context


_TAG_MEMBERS = frozenset({"Tags", "tags", "TagKeys"})
_TAG_OPERATIONS: dict[str, frozenset[str]] = {}
_QUERY_TAG_RE = re.compile(r"^((?:.+\.)?Tags?(?:\.member)?\.\d+)\.Key$")
_QUERY_TAG_KEY_RE = re.compile(r"^(?:TagKeys?(?:\.member)?\.\d+|tagKeys)$")


def _tag_operations(service: str) -> frozenset[str]:
    """The operations of *service* whose input carries tags or tag keys."""
    if service not in _TAG_OPERATIONS:
        ops = set()
        for name in _BOTOCORE_SERVICE_MAP.get(service) or [service]:
            model = _load_botocore_model(name)
            shapes = model.get("shapes", {})
            for op_name, op in model.get("operations", {}).items():
                members = shapes.get(op.get("input", {}).get("shape"), {}).get("members", {})
                if _TAG_MEMBERS & members.keys():
                    ops.add(op_name)
        _TAG_OPERATIONS[service] = frozenset(ops)
    return _TAG_OPERATIONS[service]


_UNSIGNED_OPERATIONS: dict[str, frozenset[str]] = {}


def unsigned_operations(service: str) -> frozenset[str]:
    """The operations of *service* its SDK model sends without credentials."""
    if service not in _UNSIGNED_OPERATIONS:
        _UNSIGNED_OPERATIONS[service] = frozenset(
            op_name for name in _BOTOCORE_SERVICE_MAP.get(service) or [service]
            for op_name, op in _load_botocore_model(name).get("operations", {}).items()
            if op.get("authtype") == "none" or op.get("auth") == ["smithy.api#noAuth"])
    return _UNSIGNED_OPERATIONS[service]


# Request-field condition keys, on the actions AWS's service reference lists them for.
_KMS_CONTEXT_ACTIONS = {"CreateGrant", "Decrypt", "Encrypt", "GenerateDataKey", "GenerateDataKeyPair",
                        "GenerateDataKeyPairWithoutPlaintext", "GenerateDataKeyWithoutPlaintext", "RetireGrant"}
_KMS_ALGORITHM_ACTIONS = {"Decrypt", "Encrypt", "GenerateDataKey", "GenerateDataKeyPair",
                          "GenerateDataKeyPairWithoutPlaintext", "GenerateDataKeyWithoutPlaintext"}
_IAM_BOUNDARY_REQUEST_ACTIONS = {"CreateRole", "CreateUser", "PutRolePermissionsBoundary",
                                 "PutUserPermissionsBoundary"}
_IAM_BOUNDARY_TARGET_ACTIONS = {"AttachRolePolicy", "AttachUserPolicy", "DeleteRole", "DeleteRolePermissionsBoundary",
                                "DeleteRolePolicy", "DeleteUserPermissionsBoundary", "DeleteUserPolicy",
                                "DetachRolePolicy", "DetachUserPolicy", "GetRole", "PutRolePolicy", "PutUserPolicy",
                                "UpdateAssumeRolePolicy", "UpdateRole", "UpdateRoleDescription"}
_SECRET_ID_ACTIONS = {"CancelRotateSecret", "DeleteResourcePolicy", "DeleteSecret", "DescribeSecret",
                      "GetResourcePolicy", "GetSecretValue", "ListSecretVersionIds", "PutResourcePolicy",
                      "PutSecretValue", "RemoveRegionsFromReplication", "ReplicateSecretToRegions", "RestoreSecret",
                      "RotateSecret", "StopReplicationToReplica", "TagResource", "UntagResource", "UpdateSecret",
                      "UpdateSecretVersionStage", "ValidateResourcePolicy"}


def request_field_context(service: str, iam_action: str, body: bytes, params: dict, region: str) -> dict:
    """Condition keys that hold a request field as sent (kms:EncryptionContext, secretsmanager:SecretId,
    sns:Protocol and the like), kms:CallerAccount, ec2:Region, and iam:PermissionsBoundary of the request or
    of the role or user it names."""
    from ministack.core.responses import get_account_id

    action = iam_action.split(":", 1)[-1]
    try:
        data = json.loads(body) if (body or b"")[:1] == b"{" else {}
    except (json.JSONDecodeError, UnicodeDecodeError):
        data = {}
    if not isinstance(data, dict):
        data = {}
    context: dict = {}
    if service == "events" and action == "PutEvents":
        checks = eventbridge_entry_checks(body, region, get_account_id())
        if checks:
            context.update(checks[0][1])
    if service == "kms":
        context["kms:CallerAccount"] = get_account_id()
        encryption_context = data.get("EncryptionContext")
        if action == "CreateGrant":
            constraints = data.get("Constraints") or {}
            encryption_context = constraints.get("EncryptionContextEquals") or constraints.get("EncryptionContextSubset")
        if action in _KMS_CONTEXT_ACTIONS and isinstance(encryption_context, dict) and encryption_context:
            context.update({f"kms:EncryptionContext:{k}": str(v) for k, v in encryption_context.items()})
            context["kms:EncryptionContextKeys"] = [str(k) for k in encryption_context]
        if action in _KMS_ALGORITHM_ACTIONS and data.get("EncryptionAlgorithm"):
            context["kms:EncryptionAlgorithm"] = data["EncryptionAlgorithm"]
    elif service == "secretsmanager":
        if action in _SECRET_ID_ACTIONS and data.get("SecretId"):
            context["secretsmanager:SecretId"] = data["SecretId"]
        if action in ("GetSecretValue", "UpdateSecretVersionStage") and data.get("VersionStage"):
            context["secretsmanager:VersionStage"] = data["VersionStage"]
        if action == "CreateSecret" and data.get("Name"):
            context["secretsmanager:Name"] = data["Name"]
        if action in ("CreateSecret", "UpdateSecret"):
            for field in ("KmsKeyId", "Description"):
                if data.get(field):
                    context[f"secretsmanager:{field}"] = data[field]
    elif service == "ssm":
        if action == "PutParameter" and "Overwrite" in data:
            context["ssm:Overwrite"] = "true" if data["Overwrite"] is True else "false"
    elif service == "sns":
        if action == "Subscribe":
            for field in ("Protocol", "Endpoint"):
                if _query_param(params, field):
                    context[f"sns:{field}"] = _query_param(params, field)
        elif action in ("GetSubscriptionAttributes", "SetSubscriptionAttributes", "Unsubscribe"):
            from ministack.services.sns import subscription_owner

            context["ministack:subscriptionowner"] = subscription_owner(_query_param(params, "SubscriptionArn")) or ""
    elif service == "ec2":
        context["ec2:Region"] = region
    elif service == "iam":
        boundary = None
        if action in _IAM_BOUNDARY_REQUEST_ACTIONS:
            boundary = _query_param(params, "PermissionsBoundary")
        elif action in _IAM_BOUNDARY_TARGET_ACTIONS:
            from ministack.services import iam as iam_svc

            entity = (iam_svc._roles.get(_query_param(params, "RoleName")) if _query_param(params, "RoleName")
                      else iam_svc._users.get(_query_param(params, "UserName")))
            boundary = (entity or {}).get("PermissionsBoundary")
            if isinstance(boundary, dict):
                boundary = boundary.get("PermissionsBoundaryArn")
        if boundary:
            context["iam:PermissionsBoundary"] = boundary
    return context


def request_tag_context(service: str, iam_action: str, body: bytes, params: dict) -> dict:
    """aws:RequestTag/<key> for every tag a request sets and aws:TagKeys for every key it sets or removes."""
    if iam_action.split(":", 1)[-1] not in _tag_operations(service):
        return {}
    tags: list[tuple[str, str]] = []
    keys: list[str] = []
    try:
        data = json.loads(body) if body[:1] == b"{" else {}
    except (json.JSONDecodeError, UnicodeDecodeError):
        data = {}
    if isinstance(data, dict):
        raw = data.get("Tags", data.get("tags"))
        if isinstance(raw, dict):
            tags += [(str(k), str(v)) for k, v in raw.items()]
        for tag in raw if isinstance(raw, list) else []:
            if isinstance(tag, dict):
                key = tag.get("Key", tag.get("TagKey", tag.get("key")))
                tags.append((str(key), str(tag.get("Value", tag.get("TagValue", tag.get("value", ""))))))
        if isinstance(data.get("TagKeys"), list):
            keys += [str(k) for k in data["TagKeys"]]
    for name, value in params.items():
        match = _QUERY_TAG_RE.match(name)
        if match:
            tags.append((_query_param(params, name), _query_param(params, f"{match.group(1)}.Value")))
        elif _QUERY_TAG_KEY_RE.match(name):
            keys += value if isinstance(value, list) else [value]
    values: dict[str, list[str]] = {}
    for name, value in tags:
        values.setdefault(f"aws:RequestTag/{name}".lower(), []).append(value)
    context: dict = {key: found[0] if len(found) == 1 else found for key, found in values.items()}
    if tags or keys:
        context["aws:TagKeys"] = [name for name, _ in tags] + keys
    return context
# Authentication failures by the evaluator's code: the Query API code and
# status (also REST-XML and the query-compatible JSON services), the JSON code,
# and S3's code, status and message.
_UNKNOWN_KEY = (
    "InvalidClientTokenId", 403, "UnrecognizedClientException",
    ("InvalidAccessKeyId", 403, "The AWS Access Key Id you provided does not exist in our records."),
)
_INCOMPLETE = (
    "IncompleteSignature", 400, "IncompleteSignatureException",
    ("AuthorizationHeaderMalformed", 400, "The authorization header is malformed; the authorization header "
                                          "requires three components: Credential, SignedHeaders, and Signature."),
)
_AUTH_FAILURES: dict[str, tuple[str, int, str, tuple[str, int, str]]] = {
    "UnrecognizedClientException": _UNKNOWN_KEY,
    "InvalidClientTokenId": _UNKNOWN_KEY,
    "ExpiredTokenException": (
        "ExpiredToken", 403, "ExpiredTokenException",
        ("ExpiredToken", 400, "The provided token has expired."),
    ),
    "InvalidToken": (
        "InvalidClientTokenId", 403, "UnrecognizedClientException",
        ("InvalidToken", 400, "The provided token is malformed or otherwise invalid."),
    ),
    "SignatureDoesNotMatch": (
        "SignatureDoesNotMatch", 403, "InvalidSignatureException",
        ("SignatureDoesNotMatch", 403, "The request signature we calculated does not match the signature "
                                       "you provided. Check your key and signing method."),
    ),
    "CredentialDateMismatch": (
        "SignatureDoesNotMatch", 403, "InvalidSignatureException",
        ("AuthorizationHeaderMalformed", 400, "The authorization header is malformed; Invalid credential date. "
                                              "Date is not the same as X-Amz-Date."),
    ),
    "RequestTimeTooSkewed": (
        "SignatureDoesNotMatch", 403, "InvalidSignatureException",
        ("RequestTimeTooSkewed", 403, "The difference between the request time and the current time is too large."),
    ),
    "RequestExpired": (
        "SignatureDoesNotMatch", 403, "InvalidSignatureException",
        ("AccessDenied", 403, "Request has expired"),
    ),
    "IncompleteSignature": _INCOMPLETE,
    "MissingAuthorizationParameter": _INCOMPLETE,
    "MissingAuthenticationToken": (
        "MissingAuthenticationToken", 403, "MissingAuthenticationTokenException",
        ("AccessDenied", 403, "Access Denied"),
    ),
    "UnsupportedSignature": (
        "IncompleteSignature", 400, "IncompleteSignatureException",
        ("InvalidRequest", 400, "The authorization mechanism you have provided is not supported. "
                                "Please use AWS4-HMAC-SHA256."),
    ),
}

_QUERY_COMPATIBLE = frozenset({"sqs"})

_EC2_AUTH_FAILURE = ("AuthFailure", 401, "AWS was not able to validate the provided access credentials")
_EC2_FAILURES = {"ExpiredTokenException": ("RequestExpired", 400, "Request has expired.")}


_MISSING_TOKEN_FAILURES = {
    "secretsmanager": ("UnrecognizedClientException", 400, "The security token included in the request is invalid."),
    "ec2": ("MissingParameter", 400, "The request must contain the parameter AWSAccessKeyId"),
}


def anonymous_denial_message(service: str, iam_action: str, resource_arn: str) -> str:
    """The message of a refused request without credentials; SQS names the anonymous caller and the queue."""
    if service == "sqs" and resource_arn.startswith("arn:"):
        action = iam_action.lower()
        return (f"User: anonymous is not authorized to perform: {action} on resource: {resource_arn} "
                f"because no resource-based policy allows the {action} action")
    return "Request is missing Authentication Token"


def _auth_failure(service: str, code: str, message: str, headers: dict) -> tuple[str, int, str]:
    """The code, status and message a service answers for a failed authentication."""
    if service == "lambda" and code == "MissingAuthorizationParameter":
        return "MissingAuthenticationTokenException", 403, "Missing Authentication Token"
    if code == "MissingAuthenticationToken":
        if service == "sqs":
            from ministack.core.iam_evaluator import _request_origin

            if not message.startswith("User: anonymous"):
                scheme = "https" if _request_origin.get()[1] else "http"
                message = f"Access to the resource {scheme}://{headers.get('host', '')}/ is denied."
            return "AccessDenied", 403, message
        if service in _MISSING_TOKEN_FAILURES:
            return _MISSING_TOKEN_FAILURES[service]
        if _SERVICE_PROTOCOL.get(service) is None and service != "dynamodb":
            message = "Missing Authentication Token"
    query_code, query_status, json_code, s3_failure = _AUTH_FAILURES[code]
    protocol = _SERVICE_PROTOCOL.get(service)
    if service == "s3":
        return s3_failure
    if service == "ec2":
        return _EC2_FAILURES.get(code, _EC2_AUTH_FAILURE)
    if protocol == "rest-xml":
        return query_code, 403, message
    if protocol or service in _QUERY_COMPATIBLE:
        return query_code, query_status, message
    return json_code, 400 if headers.get("x-amz-target") else 403, message


def _resource_policy_denial(service: str, action: str, principal_arn: str, resource_arn: str) -> str:
    """A denial's message when an explicit Deny in the resource's own policy decided, in the service's spelling."""
    prefix, _, name = action.partition(":")
    if service == "sqs":
        action = f"{prefix}:{name.lower()}"
    elif service == "sns":
        action = f"SNS:{name}"
    elif service == "s3":
        resource_arn = f'"{resource_arn}"'
    elif service == "apigateway":
        account = resource_arn.split(":")[4]
        resource_arn = resource_arn.replace(f":{account}:", f":********{account[-4:]}:", 1)
    return (f"User: {principal_arn} is not authorized to perform: {action} on resource: {resource_arn} "
            "with an explicit deny in a resource-based policy")


def _iam_denied_resource(resource_arn: str) -> str:
    """How an IAM denial names a role or user (AWS capture 2026-11-18): an existing one as "role <name>" /
    "user <name>", one being created by its ARN. Other IAM resources keep the message without a resource."""
    _, _, tail = resource_arn.partition(":iam::")
    kind, _, rest = tail.partition(":")[2].partition("/")
    if kind not in ("role", "user") or not rest:
        return ""
    from ministack.services import iam as iam_svc

    name = rest.rsplit("/", 1)[-1]
    exists = name in (iam_svc._roles if kind == "role" else iam_svc._users)
    return f"{kind} {name}" if exists else resource_arn


def identity_denial_message(action: str, principal_arn: str, resource: str, explicit_deny: bool) -> str:
    """The message of a denial an identity-based policy decided, naming the resource."""
    reason = (
        "with an explicit deny in an identity-based policy" if explicit_deny
        else f"because no identity-based policy allows the {action} action"
    )
    return f"User: {principal_arn} is not authorized to perform: {action} on resource: {resource} {reason}"


_IOT_DATA_FAILURES = {"MissingAuthenticationToken": "Missing authentication"}


def access_denied_response(service: str, action: str, principal_arn: str,
                           request_id: str, *, error_code: str = "",
                           message: str = "", headers: dict | None = None,
                           resource_arn: str = "*", explicit_deny: bool = False,
                           resource_policy_arn: str = "", no_resource_allow: bool = False) -> tuple:
    """Format a denial matching the service's protocol.

    A denial the caller's SDK cannot parse is barely better than no denial: it
    surfaces as a bare 403 with the code buried in an unread body, so a client
    catching AccessDenied misses it. `headers` lets the services that accept
    more than one encoding answer in the one the request arrived in.
    """
    if service in {"ssm", "logs", "kinesis"} and not error_code:
        # SSM, Logs and Kinesis authorization denials are HTTP 400, JSON 1.1,
        # with a capitalized Message naming the resource, as observed on live AWS.
        message = identity_denial_message(action, principal_arn, resource_arn, explicit_deny)
        return (
            400, {"Content-Type": "application/x-amz-json-1.1"},
            json.dumps({"__type": "AccessDeniedException", "Message": message}).encode(),
        )
    if service == "kms" and not error_code and not explicit_deny:
        # KMS denials no policy allows are HTTP 400 and name the key (an alias resolved to its key), as recorded on AWS.
        from ministack.services.kms import key_arn_for_request

        message = identity_denial_message(action, principal_arn, key_arn_for_request(resource_arn), explicit_deny)
        return (
            400, {"Content-Type": "application/x-amz-json-1.1"},
            json.dumps({"__type": "AccessDeniedException", "message": message}).encode(),
        )
    if service in ("dynamodb", "secretsmanager") and not error_code and resource_arn.startswith("arn:"):
        # DynamoDB and Secrets Manager denials are HTTP 400 and name the resource; across accounts its own
        # policy may be the one that did not allow (AWS captures).
        if not message and explicit_deny and resource_policy_arn:
            message = _resource_policy_denial(service, action, principal_arn, resource_policy_arn)
        elif not message and no_resource_allow:
            message = (f"User: {principal_arn} is not authorized to perform: {action} on resource: {resource_arn} "
                       f"because no resource-based policy allows the {action} action")
        message = message or identity_denial_message(action, principal_arn, resource_arn, explicit_deny)
        content_type = "application/x-amz-json-1.0" if service == "dynamodb" else "application/x-amz-json-1.1"
        return (
            400, {"Content-Type": content_type, "x-amzn-errortype": "AccessDeniedException"},
            json.dumps({"__type": "AccessDeniedException", "message": message}).encode(),
        )
    if service == "events" and action == "events:PutEvents" and not error_code and resource_arn.startswith("arn:"):
        # A refused PutEvents is HTTP 400 and names the bus (AWS capture).
        return (
            400, {"Content-Type": "application/x-amz-json-1.1"},
            json.dumps({"__type": "AccessDeniedException", "message": message or identity_denial_message(
                action, principal_arn, resource_arn, explicit_deny)}).encode(),
        )
    if service == "iot-data":
        # The IoT data plane answers every refusal ForbiddenException: "Forbidden"
        # for a failed authentication, no message for a policy denial.
        return (
            403, {"Content-Type": "application/json", "x-amzn-errortype": "ForbiddenException:"},
            json.dumps({"message": _IOT_DATA_FAILURES.get(error_code, "Forbidden") if error_code else None,
                        "traceId": str(uuid.uuid4())}).encode(),
        )
    if not message and explicit_deny and resource_policy_arn:
        message = _resource_policy_denial(service, action, principal_arn, resource_policy_arn)
    if not message:
        reason = (
            "with an explicit deny in an identity-based policy" if explicit_deny
            else f"because no identity-based policy allows the {action} action"
        )
        # IoT names the resource, "*" for an action that takes none.
        on_resource = f" on resource: {resource_arn}" if service == "iot" else ""
        if service == "iam" and (iam_resource := _iam_denied_resource(resource_arn)):
            on_resource = f" on resource: {iam_resource}"
        message = f"User: {principal_arn} is not authorized to perform: {action}{on_resource} {reason}"
    code = error_code or _DENIED_CODES.get(service, "AccessDenied")
    status = 403
    if code in _AUTH_FAILURES:
        code, status, message = _auth_failure(service, code, message, headers or {})
    protocol = _SERVICE_PROTOCOL.get(service, "json")
    if service in _CBOR_CAPABLE:
        # CloudWatch answers the legacy Query API in XML but botocore 1.42+
        # speaks smithy-rpc-v2-cbor to it, and an XML error against a CBOR
        # request parses as a bare 403. Mirror the request, exactly as the
        # service's own _error does.
        ct = (headers or {}).get("content-type", "")
        smithy = (headers or {}).get("smithy-protocol", "")
        if "cbor" in ct or "cbor" in smithy:
            protocol = "cbor"
        elif "json" in ct or (headers or {}).get("x-amz-target"):
            protocol = "json"

    if protocol == "cbor":
        json_type = code if code != "AccessDenied" else "AccessDeniedException"
        try:
            import cbor2
            return (status,
                    {"Content-Type": "application/cbor", "smithy-protocol": "rpc-v2-cbor"},
                    cbor2.dumps({"__type": json_type, "message": message}))
        except ImportError:
            protocol = "json"

    _esc_code = _xml_escape(code)
    _esc_rid = _xml_escape(request_id)
    _esc_msg = _xml_escape(message)

    if protocol == "rest-xml":
        body = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            f"<Error><Code>{_esc_code}</Code>"
            f"<Message>{_esc_msg}</Message>"
            f"<RequestId>{_esc_rid}</RequestId></Error>"
        )
        return status, {"Content-Type": "application/xml"}, body.encode()

    if protocol == "ec2-xml":
        ec2_code = "UnauthorizedOperation" if code == "AccessDenied" else _esc_code
        body = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            f"<Response><Errors><Error>"
            f"<Code>{ec2_code}</Code>"
            f"<Message>{_esc_msg}</Message>"
            f"</Error></Errors>"
            f"<RequestID>{_esc_rid}</RequestID></Response>"
        )
        return status, {"Content-Type": "application/xml"}, body.encode()

    if protocol == "query-xml":
        # Query error envelopes carry no <?xml?> declaration (AWS captures).
        ns = _QUERY_XML_NS.get(service, "https://iam.amazonaws.com/doc/2010-05-08/")
        body = (
            f'<ErrorResponse xmlns="{ns}">'
            f"<Error><Type>Sender</Type><Code>{_esc_code}</Code>"
            f"<Message>{_esc_msg}</Message></Error>"
            f"<RequestId>{_esc_rid}</RequestId></ErrorResponse>"
        )
        return status, {"Content-Type": "text/xml"}, body.encode()

    if service == "sqs" and headers is not None and not headers.get("x-amz-target"):
        # A query-mode SQS request is answered in SQS's query XML (live AWS capture).
        body = (
            '<?xml version="1.0"?><ErrorResponse xmlns="http://queue.amazonaws.com/doc/2012-11-05/">'
            f"<Error><Type>Sender</Type><Code>{_esc_code}</Code><Message>{_esc_msg}</Message><Detail/></Error>"
            f"<RequestId>{_esc_rid}</RequestId></ErrorResponse>"
        )
        return status, {"Content-Type": "text/xml"}, body.encode()

    # JSON protocol (DynamoDB, Lambda, KMS, Logs, Glue, etc.)
    json_type = code if code != "AccessDenied" else "AccessDeniedException"
    body = json.dumps({
        "__type": json_type,
        "message": message,
    })
    reply_headers = {
        "Content-Type": "application/x-amz-json-1.0",
        "x-amzn-errortype": json_type,
    }
    if service == "sqs":
        # awsQueryCompatible: SDKs report the legacy code from this header.
        reply_headers["x-amzn-query-error"] = f"{code};Sender"
    return status, reply_headers, body.encode()
