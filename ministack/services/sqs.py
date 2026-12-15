# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
SQS Service Emulator — Full AWS-compatible implementation.

Supports both legacy Query API and modern JSON API (X-Amz-Target: AmazonSQS.*).

Features:
  - Standard and FIFO queues (.fifo suffix, MessageGroupId, MessageDeduplicationId)
  - Dead-letter queues (RedrivePolicy with maxReceiveCount & deadLetterTargetArn)
  - Long polling (WaitTimeSeconds)
  - Message user attributes and system attributes
  - ChangeMessageVisibilityBatch
  - Proper FIFO deduplication (5-minute window)
  - FIFO message-group ordering (one in-flight message per group)
  - ApproximateNumberOfMessagesDelayed tracking
  - QueueArn in GetQueueAttributes

Actions:
  CreateQueue, DeleteQueue, ListQueues, GetQueueUrl, GetQueueAttributes,
  SetQueueAttributes, PurgeQueue, SendMessage, ReceiveMessage, DeleteMessage,
  ChangeMessageVisibility, ChangeMessageVisibilityBatch, SendMessageBatch,
  DeleteMessageBatch, ListQueueTags, TagQueue, UntagQueue.
"""

import asyncio
import base64
import contextvars
import copy
import hashlib
import json
import logging
import os
import re
import struct
import threading
import time
from urllib.parse import parse_qs, urlparse
from xml.sax.saxutils import escape as _esc

from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.concurrency import esm_wake
from ministack.core.responses import AccountRegionScopedDict, get_account_id, get_region, new_uuid
from ministack.core.tls import use_ssl_enabled

logger = logging.getLogger("sqs")

# XML 1.0 forbidden characters (the complement of the allowed set AWS SQS documents:
# #x9 | #xA | #xD | #x20-#xD7FF | #xE000-#xFFFD | #x10000-#x10FFFF):
# everything below #x20 except #x9/#xA/#xD, the surrogate block #xD800-#xDFFF, and #xFFFE/#xFFFF.
_INVALID_SQS_CHARS_RE = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")
_ACCOUNT_ID_RE = re.compile(r"^\d{12}$")

# ── Module-level state ──────────────────────────────────────

_queues = AccountRegionScopedDict()
_queue_name_to_url = AccountRegionScopedDict()
_queues_lock = threading.Lock()
# StartMessageMoveTask tasks, keyed by task id in the source queue's account and region.
_move_tasks = AccountRegionScopedDict()


# ── Persistence ────────────────────────────────────────────

def get_state():
    # Both must be deepcopy(asd): dict(asd) iterates only the current
    # request's account/region via AccountRegionScopedDict.__iter__, so other
    # tenants' name→url mappings would silently disappear at shutdown
    # serialisation. Same bug family as #492.
    return {
        "queues": copy.deepcopy(_queues),
        "queue_name_to_url": copy.deepcopy(_queue_name_to_url),
        "move_tasks": copy.deepcopy(_move_tasks),
    }


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    if data:
        _queues.update(data.get("queues", {}))
        _move_tasks.update(data.get("move_tasks", {}))
        _queue_name_to_url.clear()
        _rebuild_queue_name_index()

REGION = os.environ.get("MINISTACK_REGION", "us-east-1")
DEFAULT_HOST = os.environ.get("MINISTACK_HOST", "localhost")
DEFAULT_PORT = os.environ.get("GATEWAY_PORT", "4566")
_DEDUP_WINDOW_S = 300  # 5 minutes

# When the operator pins MINISTACK_HOST explicitly, keep the configured host in
# every QueueUrl and never rewrite from the request. Otherwise we reflect the
# Host the caller reached us on (see _externalize_url) so a Lambda in the Docker
# executor gets a QueueUrl that resolves back to ministack, not to itself.
_HOST_EXPLICIT = "MINISTACK_HOST" in os.environ
_CANONICAL_NETLOC = f"{DEFAULT_HOST}:{DEFAULT_PORT}"
# Host is attacker-controlled header input that ends up in response bodies, so
# only accept a conservative hostname/IPv6/port charset before echoing it back.
_HOST_SANITY_RE = re.compile(r"^[A-Za-z0-9.\-\[\]:_]+$")
_request_host: contextvars.ContextVar[str] = contextvars.ContextVar(
    "_request_host", default="")
_request_sender: contextvars.ContextVar[str] = contextvars.ContextVar("_request_sender", default="")


def _owner_from_queue_arn(queue_arn: str) -> tuple[str | None, str | None]:
    """Owner (account, region) parsed from a QueueArn, or (None, None)."""
    try:
        spec = parse_arn(queue_arn)
    except ArnParseError:
        return None, None
    if not _ACCOUNT_ID_RE.match(spec.account_id or ""):
        return None, None
    return spec.account_id, spec.region or None


def _enforce_queue_policy(q: dict, iam_action: str) -> None:
    """Gate one queue API call on the queue's resource policy.

    Only under AUTH=true; with auth disabled every call passes, like the
    rest of the identity layer. Same-account callers then pass unless the
    Policy carries an explicit Deny for them. Cross-account callers need an
    explicit Allow in the Policy, exactly like real SQS, which answers
    AccessDenied (403) otherwise.
    """
    from ministack.app import AUTH
    if not AUTH:
        return
    from ministack.core.iam_evaluator import request_policy_context, resource_policy_allows

    queue_arn = q["attributes"].get("QueueArn", "")
    owner, _region = _owner_from_queue_arn(queue_arn)
    caller = get_account_id()
    ctx = request_policy_context(iam_action, queue_arn or "*")
    if not resource_policy_allows(q["attributes"].get("Policy") or "", ctx,
                                  owner is None or owner == caller):
        raise _Err("AccessDenied",
                   f"Access to the resource https://sqs.{get_region()}.amazonaws.com/ is denied.", 403)


def queue_policy_for_arn(queue_arn: str) -> tuple[str, str] | None:
    """The queue's Policy and owner account, for the identity check."""
    q = _queue_by_arn(queue_arn)
    if q is None:
        return None
    return q["attributes"].get("Policy") or "", _owner_from_queue_arn(queue_arn)[0]


def queue_policy_allows(queue_arn: str, service: str,
                        source_arn: str, source_account: str) -> bool:
    """Whether the queue's Policy lets an AWS service deliver to it.

    Used by S3 notifications and SNS fan-out, which call SQS as the service
    principal (``s3.amazonaws.com`` / ``sns.amazonaws.com``) with the
    producing resource as ``aws:SourceArn``/``aws:SourceAccount``. Only under
    AUTH=true does the delivery need an explicit Allow in the queue Policy;
    with auth disabled every delivery passes. Like real SQS, a queue with no
    Policy then denies service deliveries, exactly as a queue whose Policy is
    silent on the calling service does.
    """
    return queue_policy_decision(queue_arn, service, source_arn, source_account) == "Allow"


def queue_policy_decision(queue_arn: str, service: str,
                          source_arn: str, source_account: str) -> str:
    """``queue_policy_allows`` as its decision: "Allow", "Deny" (an explicit deny) or "ImplicitDeny"."""
    from ministack.app import AUTH
    if not AUTH:
        return "Allow"
    from ministack.core.iam_evaluator import EvalContext, evaluate_resource_policy

    q = _queue_by_arn(queue_arn)
    if q is None:
        return "ImplicitDeny"
    raw_policy = q["attributes"].get("Policy") or ""
    if not raw_policy:
        return "ImplicitDeny"
    # The caller is the service itself, not an IAM principal in the source
    # account: an account-ID grant must not authorize it (real AWS keeps the
    # service principal distinct), while Principal "*" legitimately matches.
    ctx = EvalContext(
        principal_arn="*",
        principal_type="Service",
        principal_account="",
        action="sqs:SendMessage",
        resource_arn=queue_arn,
        region=get_region(),
        service_context={
            "aws:sourcearn": source_arn,
            "aws:sourceaccount": source_account,
            # Older S3/SNS policy samples condition on AWS:SourceOwner.
            "aws:sourceowner": source_account,
        },
    )
    return evaluate_resource_policy(raw_policy, ctx, service=service).decision


def _externalize_url(url: str) -> str:
    """Rewrite a canonical queue URL's host with the caller's Host header.

    AWS JS SDK v3 uses the QueueUrl itself as the request endpoint
    (useQueueUrlAsEndpoint defaults true), so a `localhost` URL handed to a
    Lambda in the Docker executor points back at the Lambda container. Reflect
    the host the caller actually used (like LocalStack) so the URL is reusable.
    Internal state stays keyed on canonical URLs; lookups are host-agnostic.
    """
    if _HOST_EXPLICIT or not isinstance(url, str):
        return url
    host = _request_host.get()
    if not host or not _HOST_SANITY_RE.match(host):
        return url
    parts = urlparse(url)
    # Only touch our own canonical netloc; leave anything else untouched. Host
    # is echoed verbatim — if it carries no port we don't invent one (a reverse
    # proxy on port 80 is valid).
    if parts.netloc != _CANONICAL_NETLOC:
        return url
    return parts._replace(netloc=host).geturl()


def _externalize_result(result: dict) -> dict:
    """Rewrite queue-URL keys in an outgoing result with the request Host.

    Operates on a shallow copy so stored queue state stays canonical.
    """
    if _HOST_EXPLICIT or not isinstance(result, dict):
        return result
    host = _request_host.get()
    if not host or not _HOST_SANITY_RE.match(host):
        return result
    if "QueueUrl" not in result and "QueueUrls" not in result:
        return result
    out = dict(result)
    if "QueueUrl" in out:
        out["QueueUrl"] = _externalize_url(out["QueueUrl"])
    if "QueueUrls" in out:
        out["QueueUrls"] = [_externalize_url(u) for u in out["QueueUrls"]]
    return out


# ── Exceptions ──────────────────────────────────────────────

class _Err(Exception):
    def __init__(self, code: str, message: str, status: int = 400):
        self.code = code
        self.message = message
        self.status = status
        super().__init__(message)


_KMS_REFUSAL_HOLD_S = 7


class _KmsErr(_Err):
    """KMS refused the queue's data key."""


def _check_queue_key(q: dict, use: str) -> None:
    """Raise the KMS error for the queue's key; *use* ("send"/"receive") keeps its own data key and refusal."""
    key_ref = q["attributes"].get("KmsMasterKeyId")
    if not key_ref:
        return
    now = time.time()
    cache = q.setdefault("_kms_data_key", {})
    if cache.get("key") != key_ref:
        cache.clear()
        cache["key"] = key_ref
    if cache.get(use, 0) > now:
        return
    held = cache.get(f"{use}_refused")
    if held and held[2] > now:
        raise _KmsErr(held[0], held[1])
    from ministack.services.kms import sqs_key_error
    refused = sqs_key_error(key_ref)
    if refused:
        cache[f"{use}_refused"] = (*refused, now + _KMS_REFUSAL_HOLD_S)
        raise _KmsErr(*refused)
    try:
        period = int(q["attributes"].get("KmsDataKeyReusePeriodSeconds", "300"))
    except (TypeError, ValueError):
        period = 300
    cache[use] = now + period


# ── Queue URL ───────────────────────────────────────────────

def _queue_url(name: str) -> str:
    return _queue_url_for_account(get_account_id(), name)


def _queue_url_for_account(account_id: str, name: str) -> str:
    scheme = "https" if use_ssl_enabled() else "http"
    return f"{scheme}://{DEFAULT_HOST}:{DEFAULT_PORT}/{account_id}/{name}"


def _queue_name_from_arn_spec(spec) -> str | None:
    if (
        spec.partition != "aws"
        or spec.service != "sqs"
        or not spec.region
        or not spec.account_id
        or not spec.resource
        or ":" in spec.resource
        or "/" in spec.resource
    ):
        return None
    return spec.resource


def _queue_by_arn(arn: str) -> dict | None:
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        return None
    name = _queue_name_from_arn_spec(spec)
    if not name:
        return None
    canonical_url = _queue_name_to_url.get_scoped(spec.account_id, spec.region, name)
    if not canonical_url:
        canonical_url = _queue_url_for_account(spec.account_id, name)
    q = _queues.get_scoped(spec.account_id, spec.region, canonical_url)
    if q and q.get("attributes", {}).get("QueueArn") == arn:
        return q
    return None


def _queue_ref_from_urlish(url: str) -> tuple[str | None, str]:
    if not url:
        return None, ""
    if "://" in url:
        parts = urlparse(url).path.strip("/").split("/")
    else:
        parts = url.strip("/").split("/")
    if len(parts) >= 2:
        return parts[-2], parts[-1]
    return None, parts[-1] if parts else url


def _queue_scope_from_record(scoped_key, queue: dict) -> tuple[str, str, str, str] | None:
    if len(scoped_key) == 3:
        account_id, region, url = scoped_key
    elif len(scoped_key) == 2:
        account_id, url = scoped_key
        region = get_region()
    else:
        return None

    name = queue.get("name") if isinstance(queue, dict) else None
    arn = queue.get("attributes", {}).get("QueueArn", "") if isinstance(queue, dict) else ""
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        spec = None
    if spec:
        parsed_name = _queue_name_from_arn_spec(spec)
        if parsed_name:
            account_id = spec.account_id
            region = spec.region
            name = parsed_name
    if not name:
        _account_from_url, name = _queue_ref_from_urlish(url)
    if not name:
        return None
    return account_id, region, name, url


def _rebuild_queue_name_index() -> None:
    for scoped_key, queue in _queues.all_items():
        scope = _queue_scope_from_record(scoped_key, queue)
        if not scope:
            continue
        account_id, region, name, url = scope
        _queue_name_to_url.set_scoped(account_id, region, name, url)


# ────────────────────────────────────────────────────────────
#  ENTRY POINT
# ────────────────────────────────────────────────────────────

async def handle_request(method: str, path: str, headers: dict,
                         body: bytes, query_params: dict) -> tuple:
    """Handle SQS requests — supports both legacy Query API and modern JSON API."""
    # Record how the caller reached us so responses can echo that host in
    # queue URLs (see _externalize_url). Header keys are lowercased upstream.
    _request_host.set(headers.get("host", ""))
    from ministack.core.iam_evaluator import pin_request_caller, resolve_caller_identity
    from ministack.core.router import extract_access_key_id
    pin_request_caller(headers, query_params)
    identity = resolve_caller_identity(extract_access_key_id(headers, query_params) or "")
    # SenderId is the sender's user ID, or role ID and session name; the account root sends as the account.
    _request_sender.set(identity["userId"] if identity else "")
    target = headers.get("x-amz-target", "")

    # JSON protocol  (X-Amz-Target: AmazonSQS.*)
    if target.startswith("AmazonSQS."):
        action = target.split(".")[-1]
        try:
            data = json.loads(body) if body else {}
        except Exception:
            data = {}
        return await _handle_json(action, data, path)

    # Legacy Query / form-encoded protocol
    params = dict(query_params)
    if method == "POST" and body:
        for k, v in parse_qs(body.decode("utf-8", errors="replace")).items():
            params[k] = v

    action = _p(params, "Action")
    if not action:
        return _xml_err_resp("MissingAction", "Missing Action parameter", 400)
    return await _handle_query(action, params, path)


# ── JSON protocol layer ────────────────────────────────────

async def _handle_json(action: str, data: dict, path: str) -> tuple:
    try:
        qurl = data.get("QueueUrl", "") or _url_from_path(path)
        result = await _dispatch(action, data, qurl)
        return _json_ok(result)
    except _Err as e:
        return _json_err_resp(e.code, e.message, e.status)


# ── Query / XML protocol layer ─────────────────────────────

async def _handle_query(action: str, params: dict, path: str) -> tuple:
    try:
        data = _normalise(action, params)
        qurl = data.get("QueueUrl", "") or _url_from_path(path)
        data["QueueUrl"] = qurl
        result = await _dispatch(action, data, qurl)
        return _to_xml(action, result)
    except _Err as e:
        return _xml_err_resp(e.code, e.message, e.status)


# ── Dispatcher ──────────────────────────────────────────────

_HANDLERS: dict = {}

async def _dispatch(action: str, data: dict, qurl: str) -> dict:
    fn = _HANDLERS.get(action)
    if fn is None:
        raise _Err("InvalidAction",
                    f"The action {action} is not valid for this endpoint.")
    if any(t["status"] in _MOVE_ACTIVE for t in _move_tasks.all_values()):
        with _queues_lock:
            _advance_move_tasks()
    result = fn(data, qurl)
    if asyncio.iscoroutine(result):
        result = await result
    # Single choke point for the two protocol layers (_handle_json /
    # _handle_query). Internal callers (SNS fan-out, ESM helpers) invoke the
    # action functions directly and so keep canonical URLs.
    return _externalize_result(result)


# ────────────────────────────────────────────────────────────
#  CORE ACTIONS
# ────────────────────────────────────────────────────────────

def _validate_redrive_policy(rp_str: str, source_arn: str | None = None) -> None:
    """Real-AWS-parity validation for the RedrivePolicy queue attribute.

    AWS rejects malformed values at CreateQueue/SetQueueAttributes time with
    `InvalidAttributeValue` (HTTP 400). Without this gate, MS stores the bad
    value and `_dlq_sweep` later crashes on receive because `json.loads` of a
    double-encoded string returns a string, not a dict, and `.get()` blows up.
    """
    err_msg = ("Invalid value for the parameter RedrivePolicy. Value must be a "
               "JSON object containing string fields deadLetterTargetArn and "
               "maxReceiveCount (an integer between 1 and 1000).")
    try:
        parsed = json.loads(rp_str)
    except (TypeError, ValueError):
        raise _Err("InvalidAttributeValue", err_msg, 400)
    if not isinstance(parsed, dict):
        raise _Err("InvalidAttributeValue", err_msg, 400)
    dlta = parsed.get("deadLetterTargetArn")
    mrc = parsed.get("maxReceiveCount")
    if not isinstance(dlta, str) or not dlta:
        raise _Err("InvalidAttributeValue", err_msg, 400)
    # AWS accepts maxReceiveCount as either int or string-encoded int.
    try:
        mrc_int = int(mrc)
    except (TypeError, ValueError):
        raise _Err("InvalidAttributeValue", err_msg, 400)
    if mrc_int < 1 or mrc_int > 1000:
        raise _Err("InvalidAttributeValue", err_msg, 400)
    try:
        dlq_spec = parse_arn(dlta)
    except ArnParseError:
        raise _Err("InvalidAttributeValue", err_msg, 400)
    if (
        _queue_name_from_arn_spec(dlq_spec) is None
        or dlq_spec.account_id != get_account_id()
        or dlq_spec.region != get_region()
    ):
        raise _Err("InvalidAttributeValue", err_msg, 400)
    dlq = _queue_by_arn(dlta)
    if dlq is None:
        raise _Err("InvalidAttributeValue", err_msg, 400)
    try:
        allow = json.loads(dlq["attributes"].get("RedriveAllowPolicy") or "{}")
    except (TypeError, ValueError):
        allow = {}
    if (
        source_arn is not None
        and isinstance(allow, dict)
        and allow.get("redrivePermission") == "byQueue"
        and source_arn not in (allow.get("sourceQueueArns") or [])
    ):
        raise _Err("InvalidParameterValueException",
                   f"Value RedrivePolicy(maxReceiveCount={mrc_int}, deadLetterTargetArn={dlta}) for parameter "
                   "RedrivePolicy is invalid. Reason: The value for the dead-letter queue's RedriveAllowPolicy "
                   "attribute prevents you from completing this request.", 400)


# Numeric attribute ranges per the SQS botocore service-2.json
# (sqs-2012-11-05). Real AWS rejects out-of-range values at
# CreateQueue/SetQueueAttributes time with InvalidAttributeValue (400).
_NUMERIC_ATTR_RANGES = {
    "VisibilityTimeout":            (0, 43200),       # 0 .. 12 h
    "MaximumMessageSize":           (1024, 1048576),  # 1 KiB .. 1 MiB (captured default)
    "MessageRetentionPeriod":       (60, 1209600),    # 1 min .. 14 days
    "DelaySeconds":                 (0, 900),         # 0 .. 15 min
    "ReceiveMessageWaitTimeSeconds":(0, 20),          # 0 .. 20 s
    "KmsDataKeyReusePeriodSeconds": (60, 86400),      # 1 min .. 24 h
}


def _validate_numeric_attrs(attrs: dict) -> None:
    for key, (lo, hi) in _NUMERIC_ATTR_RANGES.items():
        if key not in attrs:
            continue
        raw = attrs[key]
        try:
            n = int(str(raw))
        except (TypeError, ValueError):
            raise _Err("InvalidAttributeValue",
                       f"Invalid value for the parameter {key}.", 400)
        if n < lo or n > hi:
            raise _Err("InvalidAttributeValue",
                       f"Invalid value for the parameter {key}. "
                       f"Value must be between {lo} and {hi}.", 400)


def _act_create_queue(data: dict, _u: str) -> dict:
    name = data.get("QueueName", "")
    if not name:
        raise _Err("MissingParameter",
                    "The request must contain the parameter QueueName.")

    attrs = data.get("Attributes") or {}
    if "RedrivePolicy" in attrs:
        _validate_redrive_policy(str(attrs["RedrivePolicy"]), f"arn:aws:sqs:{get_region()}:{get_account_id()}:{name}")
    _validate_numeric_attrs(attrs)
    is_fifo = name.endswith(".fifo") or attrs.get("FifoQueue") == "true"

    if is_fifo and not name.endswith(".fifo"):
        raise _Err("InvalidParameterValue",
                    "The name of a FIFO queue can only include alphanumeric "
                    "characters, hyphens, or underscores, must end with .fifo suffix.")
    if name.endswith(".fifo"):
        is_fifo = True

    url = _queue_url(name)
    if url in _queues:
        # If attrs differ from existing queue, return error
        if attrs:
            existing = _queues[url]["attributes"]
            for k, v in attrs.items():
                if k in existing and existing[k] != v:
                    raise _Err("QueueNameExists",
                               "A queue already exists with the same name and a different value for attribute " + k)
        return {"QueueUrl": url}

    ts = str(int(time.time()))
    q: dict = {
        "name": name, "url": url, "is_fifo": is_fifo,
        "attributes": {
            "QueueArn": f"arn:aws:sqs:{get_region()}:{get_account_id()}:{name}",
            "CreatedTimestamp": ts,
            "LastModifiedTimestamp": ts,
            "VisibilityTimeout": "30",
            "MaximumMessageSize": "1048576",
            "MessageRetentionPeriod": "345600",
            "DelaySeconds": "0",
            "ReceiveMessageWaitTimeSeconds": "0",
        },
        "messages": [],
        "tags": {},
        "dedup_cache": {},
        "fifo_seq": 0,
    }
    if is_fifo:
        q["attributes"]["FifoQueue"] = "true"
        q["attributes"]["ContentBasedDeduplication"] = \
            attrs.get("ContentBasedDeduplication", "false")

    for k, v in attrs.items():
        q["attributes"][k] = str(v)

    # Apply tags passed at creation time
    create_tags = data.get("Tags") or data.get("tags") or {}
    if create_tags:
        q["tags"].update(create_tags)

    _queues[url] = q
    _queue_name_to_url[name] = url
    logger.info("SQS queue created: %s%s", name, " (FIFO)" if is_fifo else "")
    return {"QueueUrl": url}


def _act_delete_queue(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:DeleteQueue")
    owner, region = _owner_from_queue_arn(q["attributes"].get("QueueArn", ""))
    owner = owner or get_account_id()
    region = region or get_region()
    canonical_url = _queue_name_to_url.pop_scoped(owner, region, q["name"], url)
    _queues.pop_scoped(owner, region, canonical_url, None)
    return {}


def _act_list_queues(data: dict, _u: str) -> dict:
    pfx = data.get("QueueNamePrefix", "")
    urls = [u for u, q in _queues.items()
            if not pfx or q["name"].startswith(pfx)]
    # AWS parity: without MaxResults the response holds up to 1000 results
    # and never a NextToken; with MaxResults, NextToken is returned whenever
    # more results remain.
    max_results = data.get("MaxResults")
    if max_results is None:
        return {"QueueUrls": urls[:1000]}
    mx = int(max_results)
    start = int(data.get("NextToken") or 0)
    resp: dict = {"QueueUrls": urls[start:start + mx]}
    if start + mx < len(urls):
        resp["NextToken"] = str(start + mx)
    return resp


def _dlq_target(q: dict) -> str:
    try:
        rp = json.loads(q["attributes"].get("RedrivePolicy") or "{}")
    except (TypeError, ValueError):
        return ""
    return rp.get("deadLetterTargetArn", "") if isinstance(rp, dict) else ""


def _act_list_dead_letter_source_queues(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    dlq = _get_q(url, "sqs:ListDeadLetterSourceQueues")
    dlq_arn = dlq["attributes"].get("QueueArn", "")
    urls = [u for u, q in _queues.items() if dlq_arn and _dlq_target(q) == dlq_arn]
    # As captured on AWS: MaxResults 0 counts as absent, and without it there is no NextToken.
    max_results = data.get("MaxResults")
    try:
        max_results = int(max_results) if max_results not in (None, "") else 0
    except (TypeError, ValueError):
        max_results = -1
    token = data.get("NextToken")
    if token and not max_results:
        raise _Err("InvalidParameterValueException",
                   "MaxResults is a mandatory parameter when you provide a value for NextToken.")
    if not 0 <= max_results <= 1000:
        raise _Err("InvalidParameterValueException",
                   "Value for parameter MaxResults is invalid. Reason: MaxResults must be an integer between 1 and 1000.")
    if not max_results:
        return {"queueUrls": urls[:1000]} if urls else {}
    start = 0
    if token:
        try:
            start = int(base64.urlsafe_b64decode(token).decode())
            if start < 0:
                raise ValueError(token)
        except (ValueError, UnicodeDecodeError):
            raise _Err("InvalidParameterValueException", "Invalid or expired next token.") from None
    resp: dict = {"queueUrls": urls[start:start + max_results]}
    if start + max_results < len(urls):
        resp["NextToken"] = base64.urlsafe_b64encode(str(start + max_results).encode()).decode()
    return resp if resp["queueUrls"] else {}


_MSG_NO_QUEUE_OR_ACCESS = "The specified queue does not exist or you do not have access to it."


def nonexistent_queue_response(headers: dict) -> tuple:
    """A refused cross-account GetQueueUrl, answered as an unknown queue name is (AWS capture)."""
    if headers.get("x-amz-target"):
        return _json_err_resp("QueueDoesNotExist", _MSG_NO_QUEUE_OR_ACCESS)
    return _xml_err_resp("QueueDoesNotExist", _MSG_NO_QUEUE_OR_ACCESS)


def _act_get_queue_url(data: dict, _u: str) -> dict:
    name = data.get("QueueName", "")
    owner = data.get("QueueOwnerAWSAccountId") or ""
    if owner and _ACCOUNT_ID_RE.match(owner) and owner != get_account_id():
        url = _queue_name_to_url.get_scoped(owner, get_region(), name)
        q = _queues.get_scoped(owner, get_region(), url) if url else None
        if q is None:
            raise _Err("QueueDoesNotExist", _MSG_NO_QUEUE_OR_ACCESS)
        try:
            _enforce_queue_policy(q, "sqs:GetQueueUrl")
        except _Err as refused:
            raise _Err("QueueDoesNotExist", _MSG_NO_QUEUE_OR_ACCESS) from refused
        return {"QueueUrl": url}
    url = _queue_name_to_url.get(name)
    if not url:
        raise _Err("QueueDoesNotExist",
                    "The specified queue does not exist.")
    q = _queues.get(url)
    if q is None:
        raise _Err("QueueDoesNotExist",
                    "The specified queue does not exist.")
    _enforce_queue_policy(q, "sqs:GetQueueUrl")
    return {"QueueUrl": url}


def queue_delay(q: dict) -> int:
    """The queue's DelaySeconds; internal producers' messages wait it too."""
    try:
        return int(q["attributes"].get("DelaySeconds", "0"))
    except (TypeError, ValueError):
        return 0


# ── SendMessage ─────────────────────────────────────────────

def _act_send_message(data: dict, qurl: str, key_refused: _KmsErr | None = None) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:SendMessage")

    body_text = data.get("MessageBody", "")
    if not body_text:
        raise _Err("MissingParameter",
                    "The request must contain the parameter MessageBody.")
    if _INVALID_SQS_CHARS_RE.search(body_text):
        raise _Err(
            "InvalidMessageContents",
            "The message contains characters outside the allowed set.",
        )

    # AWS SQS rejects messages exceeding the queue's MaximumMessageSize attribute
    # (default 1048576 bytes / 1 MiB, captured eu-north-1 2026-09-19). Real AWS error
    # is InvalidParameterValue (400) with the queue-configured limit in the message.
    try:
        max_size = int(q["attributes"].get("MaximumMessageSize", "1048576"))
    except (TypeError, ValueError):
        max_size = 1048576
    body_bytes = len(body_text.encode("utf-8"))
    if body_bytes > max_size:
        raise _Err(
            "InvalidParameterValue",
            f"One or more parameters are invalid. Reason: Message must be shorter than {max_size} bytes.",
        )

    # A per-message DelaySeconds overrides the queue's; FIFO queues accept
    # only 0 and keep the queue-level delay (real AWS, ap-south-1).
    _delay = data.get("DelaySeconds")
    if q["is_fifo"] and _delay is not None and int(_delay) != 0:
        raise _Err("InvalidParameterValue",
                   f"Value {int(_delay)} for parameter DelaySeconds is invalid. "
                   "Reason: The request include parameter that is not valid for this queue type.")
    if _delay is None or q["is_fifo"]:
        _delay = q["attributes"].get("DelaySeconds", "0")
    delay = int(_delay)
    msg_attrs = data.get("MessageAttributes") or {}
    sys_attrs = data.get("MessageSystemAttributes") or {}
    group_id = data.get("MessageGroupId")
    dedup_id = data.get("MessageDeduplicationId")
    dedup_cache_key = None
    seq = None

    # FIFO-specific validation & dedup
    if q["is_fifo"]:
        if not group_id:
            raise _Err("MissingParameter",
                        "The request must contain the parameter MessageGroupId.")
        if not dedup_id:
            if q["attributes"].get("ContentBasedDeduplication") == "true":
                dedup_id = hashlib.sha256(body_text.encode()).hexdigest()
            else:
                raise _Err("InvalidParameterValue",
                            "The queue should either have ContentBasedDeduplication "
                            "enabled or MessageDeduplicationId provided explicitly.")
        # When DeduplicationScope=messageGroup the dedup window is per message
        # group; two messages with the same body but different group IDs are
        # distinct and must both be enqueued.  Scope the cache key accordingly.
        dedup_scope = q["attributes"].get("DeduplicationScope", "queue")
        dedup_cache_key = (
            f"{group_id}:{dedup_id}" if dedup_scope == "messageGroup" else dedup_id
        )

    if key_refused:
        raise key_refused
    _check_queue_key(q, "send")

    if q["is_fifo"]:
        _prune_dedup(q)
        cached = q["dedup_cache"].get(dedup_cache_key)
        if cached:
            # A dedup hit keeps the first message, but AWS answers with the
            # digests of *this* request's body and attributes, not the first
            # message's. SDKs that verify the digests (e.g. .NET, Java) reject
            # a response that carries the cached ones.
            r: dict = {"MessageId": cached["id"],
                       "MD5OfMessageBody": hashlib.md5(body_text.encode()).hexdigest()}
            md5a_now = _md5_msg_attrs(msg_attrs)
            if md5a_now:
                r["MD5OfMessageAttributes"] = md5a_now
            if cached.get("seq"):
                r["SequenceNumber"] = cached["seq"]
            return r
        q["fifo_seq"] += 1
        seq = str(q["fifo_seq"]).zfill(20)

    now = time.time()
    mid = new_uuid()
    md5b = hashlib.md5(body_text.encode()).hexdigest()
    md5a = _md5_msg_attrs(msg_attrs)

    msg: dict = {
        "id": mid,
        "body": body_text,
        "md5_body": md5b,
        "md5_attrs": md5a,
        "receipt_handle": None,
        "sent_at": now,
        "visible_at": now + delay,
        "receive_count": 0,
        "first_receive_at": None,
        "message_attributes": msg_attrs,
        "sys": _build_send_sys_attrs(now, sys_attrs),
        "group_id": group_id,
        "dedup_id": dedup_id,
        "dedup_cache_key": dedup_cache_key if q["is_fifo"] else None,
        "seq": seq,
    }
    q["messages"].append(msg)
    esm_wake.set()

    if q["is_fifo"] and dedup_id:
        q["dedup_cache"][dedup_cache_key] = {
            "expire": now + _DEDUP_WINDOW_S,
            "id": mid, "md5": md5b, "md5a": md5a, "seq": seq,
        }

    result: dict = {"MessageId": mid, "MD5OfMessageBody": md5b}
    if md5a:
        result["MD5OfMessageAttributes"] = md5a
    if seq:
        result["SequenceNumber"] = seq
    return result


# ── ReceiveMessage (async — long polling) ───────────────────

async def _act_receive_message(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:ReceiveMessage")

    max_n = int(data.get("MaxNumberOfMessages", 1))
    if not 1 <= max_n <= 10:
        raise _Err("InvalidParameterValue",
                   f"Value {max_n} for parameter MaxNumberOfMessages is invalid. "
                   "Reason: Must be between 1 and 10, if provided.")
    # An explicit request value wins even when it is 0 — a supplied
    # VisibilityTimeout=0 / WaitTimeSeconds=0 must NOT fall back to the queue
    # attribute (0 is falsy in Python; keying on presence is required).
    _vis = data.get("VisibilityTimeout")
    vis = int(_vis if _vis is not None else q["attributes"].get("VisibilityTimeout", "30"))
    _wait = data.get("WaitTimeSeconds")
    wait = int(_wait if _wait is not None else q["attributes"].get("ReceiveMessageWaitTimeSeconds", "0"))

    attr_names = (data.get("AttributeNames")
                  or data.get("MessageSystemAttributeNames") or [])
    msg_attr_names = data.get("MessageAttributeNames") or []

    deadline = time.time() + wait
    msgs: list = []

    while True:
        _expire_retained(q)
        _dlq_sweep(q)
        if _has_deliverable(q):
            _check_queue_key(q, "receive")
        msgs = _collect_msgs(q, max_n, vis)
        if msgs or time.time() >= deadline:
            break
        await asyncio.sleep(min(0.1, max(0.01, deadline - time.time())))

    out: list = []
    for m in msgs:
        entry: dict = {
            "MessageId": m["id"],
            "ReceiptHandle": m["receipt_handle"],
            "MD5OfBody": m["md5_body"],
            "Body": m["body"],
        }
        sa = _build_sys_attrs(m, attr_names)
        if sa:
            entry["Attributes"] = sa
        fa = _filter_msg_attrs(m["message_attributes"], msg_attr_names)
        if fa:
            entry["MessageAttributes"] = fa
            entry["MD5OfMessageAttributes"] = _md5_msg_attrs(fa)
        out.append(entry)

    return {"Messages": out} if out else {}


# ── DeleteMessage ───────────────────────────────────────────

def _act_delete_message(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:DeleteMessage")
    rh = data.get("ReceiptHandle", "")
    if not rh:
        raise _Err("MissingParameter",
                    "The request must contain the parameter ReceiptHandle.")
    # Only remove messages whose receipt_handle is set and matches.
    # Messages that have never been received (receipt_handle is None) are never
    # accidentally removed by an empty or unrelated receipt handle.
    found = False
    kept = []
    for m in q["messages"]:
        if m["receipt_handle"] is not None and m["receipt_handle"] == rh:
            found = True
            # Do NOT clear the FIFO dedup entry here. Real SQS keeps a strict
            # 5-minute dedup window measured from send time, independent of
            # whether the message was ever received or deleted; clearing on
            # delete let a duplicate through as soon as the original was
            # consumed (e.g. by a Lambda ESM), which is #1326. The window is
            # enforced by the entry's `expire` and _prune_dedup. Reset the
            # queue (/_ministack/reset) to reuse a dedup id immediately in tests.
        else:
            kept.append(m)
    if not found:
        raise _Err("ReceiptHandleIsInvalid", "The input receipt handle is invalid.")
    q["messages"] = kept
    return {}


# ── ChangeMessageVisibility ────────────────────────────────

def _act_change_visibility(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:ChangeMessageVisibility")
    rh = data.get("ReceiptHandle", "")
    vt = int(data.get("VisibilityTimeout", 30))
    found = False
    for m in q["messages"]:
        if m["receipt_handle"] is not None and m["receipt_handle"] == rh:
            m["visible_at"] = time.time() + vt
            found = True
            break
    if not found:
        raise _Err("ReceiptHandleIsInvalid", "The input receipt handle is invalid.")
    if vt == 0:
        esm_wake.set()
    return {}


# ── Batch request validation ───────────────────────────────

_BATCH_MAX_ENTRIES = 10
_BATCH_ENTRY_ID_MAX_LENGTH = 80
_BATCH_ENTRY_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def _validate_batch_entries(entries: list, entry_name: str) -> None:
    """Run the checks AWS applies to a batch request before it looks at any entry.

    Each of these fails the whole request rather than a single entry, which is what
    separates them from the per-entry results the batch actions return. The codes are
    the JSON protocol shape names; _QUERY_COMPAT_CODES already carries their legacy
    Query spellings, so callers see AWS.SimpleQueueService.EmptyBatchRequest and the
    rest. SendMessageBatch, DeleteMessageBatch and ChangeMessageVisibilityBatch each
    declare all four in the SQS model.
    See https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessageBatch.html
    """
    if not entries:
        raise _Err("EmptyBatchRequest",
                   f"There should be at least one {entry_name} in the request.")

    if len(entries) > _BATCH_MAX_ENTRIES:
        raise _Err("TooManyEntriesInBatchRequest",
                   "Too many messages in a batch request. A maximum of 10 messages are allowed.")

    seen: set = set()
    for entry in entries:
        entry_id = entry.get("Id") or ""
        if (len(entry_id) > _BATCH_ENTRY_ID_MAX_LENGTH
                or not _BATCH_ENTRY_ID_RE.match(entry_id)):
            raise _Err("InvalidBatchEntryId",
                       "A batch entry id can only contain alphanumeric characters, "
                       "hyphens and underscores. It can be at most 80 letters long.")
        if entry_id in seen:
            raise _Err("BatchEntryIdsNotDistinct", f"Id {entry_id} repeated.")
        seen.add(entry_id)


# ── ChangeMessageVisibilityBatch ───────────────────────────

def _act_change_visibility_batch(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:ChangeMessageVisibility")
    entries = data.get("Entries", [])
    _validate_batch_entries(entries, "ChangeMessageVisibilityBatchRequestEntry")
    ok: list = []
    fail: list = []
    for e in entries:
        eid = e.get("Id", "")
        rh = e.get("ReceiptHandle", "")
        vt = int(e.get("VisibilityTimeout", 30))
        found = False
        for m in q["messages"]:
            if m["receipt_handle"] is not None and m["receipt_handle"] == rh:
                m["visible_at"] = time.time() + vt
                found = True
                break
        if found:
            ok.append({"Id": eid})
            if vt == 0:
                esm_wake.set()
        else:
            fail.append({
                "Id": eid,
                "Code": "ReceiptHandleIsInvalid",
                "Message": "The input receipt handle is invalid.",
                "SenderFault": True,
            })
    return {"Successful": ok, "Failed": fail}


# ── GetQueueAttributes ─────────────────────────────────────

def _act_get_queue_attributes(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:GetQueueAttributes")
    _refresh_counts(q)
    names = data.get("AttributeNames") or ["All"]
    want_all = "All" in names
    out: dict = {}
    for k, v in q["attributes"].items():
        if want_all or k in names:
            out[k] = v
    return {"Attributes": out}


# ── SetQueueAttributes ─────────────────────────────────────

def _act_set_queue_attributes(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:SetQueueAttributes")
    incoming = data.get("Attributes") or {}
    if "RedrivePolicy" in incoming and incoming["RedrivePolicy"] != "":
        _validate_redrive_policy(str(incoming["RedrivePolicy"]), q["attributes"].get("QueueArn", ""))
    _validate_numeric_attrs(incoming)
    for k, v in incoming.items():
        if k in {"Policy", "RedrivePolicy", "RedriveAllowPolicy"} and v == "":
            # An empty value removes the policy (Terraform's policy-resource delete).
            q["attributes"].pop(k, None)
            logger.debug("Removed queue attribute %s from %s", k, url)
        else:
            q["attributes"][k] = str(v)
    q["attributes"]["LastModifiedTimestamp"] = str(int(time.time()))
    return {}


# ── AddPermission / RemovePermission ───────────────────────
#
# AddPermission appends a Statement to the queue's IAM resource policy
# (stored as the ``Policy`` queue attribute, exactly the same JSON shape
# that ``SetQueueAttributes`` accepts and ``GetQueueAttributes`` returns).
# RemovePermission removes the Statement whose ``Sid`` matches the
# supplied Label. Both surface the result through the existing Policy
# attribute, so consumers that read it via ``GetQueueAttributes`` see
# the change.

def _act_add_permission(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:AddPermission")
    label = data.get("Label") or ""
    if not label:
        raise _Err("MissingParameter",
                   "The request must contain the parameter Label.")
    account_ids = data.get("AWSAccountIds") or []
    if isinstance(account_ids, str):
        account_ids = [account_ids]
    actions = data.get("Actions") or []
    if isinstance(actions, str):
        actions = [actions]
    if not account_ids:
        raise _Err("MissingParameter",
                   "The request must contain the parameter AWSAccountIds.")
    if not actions:
        raise _Err("MissingParameter",
                   "The request must contain the parameter Actions.")

    queue_arn = q["attributes"].get("QueueArn")
    raw = q["attributes"].get("Policy") or ""
    try:
        policy = json.loads(raw) if raw else {}
    except (TypeError, json.JSONDecodeError):
        policy = {}
    policy.setdefault("Version", "2012-10-17")
    policy.setdefault("Id", f"{queue_arn}/SQSDefaultPolicy")
    statements = policy.setdefault("Statement", [])
    if isinstance(statements, dict):
        statements = [statements]
        policy["Statement"] = statements

    # AWS rejects a duplicate Label with InvalidParameterValue.
    if any(s.get("Sid") == label for s in statements):
        raise _Err(
            "InvalidParameterValue",
            f"Value {label} for parameter Label is invalid. Reason: Already exists.",
        )

    # AWS canonical Policy shape per the SQS developer guide:
    # Principal.AWS holds bare 12-digit account IDs; Action uses the
    # lowercase IAM namespace prefix `sqs:`.
    statements.append({
        "Sid": label,
        "Effect": "Allow",
        "Principal": {"AWS": list(account_ids)},
        "Action": [a if a.startswith("sqs:") else f"sqs:{a[4:]}" if a.startswith("SQS:") else f"sqs:{a}" for a in actions],
        "Resource": queue_arn,
    })
    q["attributes"]["Policy"] = json.dumps(policy)
    q["attributes"]["LastModifiedTimestamp"] = str(int(time.time()))
    return {}


def _act_remove_permission(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:RemovePermission")
    label = data.get("Label") or ""
    if not label:
        raise _Err("MissingParameter",
                   "The request must contain the parameter Label.")

    raw = q["attributes"].get("Policy") or ""
    if not raw:
        # Real AWS is idempotent — no policy means nothing to remove, no error.
        return {}
    try:
        policy = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return {}
    statements = policy.get("Statement") or []
    if isinstance(statements, dict):
        statements = [statements]
    remaining = [s for s in statements if s.get("Sid") != label]
    if remaining:
        policy["Statement"] = remaining
        q["attributes"]["Policy"] = json.dumps(policy)
    else:
        # No statements left — drop the Policy attribute entirely so
        # GetQueueAttributes reflects "no policy" the way AWS does.
        q["attributes"].pop("Policy", None)
    q["attributes"]["LastModifiedTimestamp"] = str(int(time.time()))
    return {}


# ── PurgeQueue ──────────────────────────────────────────────

def _act_purge_queue(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:PurgeQueue")
    q["messages"].clear()
    return {}


# ── SendMessageBatch ───────────────────────────────────────

def _act_send_message_batch(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:SendMessage")
    entries = data.get("Entries", [])
    _validate_batch_entries(entries, "SendMessageBatchRequestEntry")

    # AWS rule: "The maximum allowed individual message size and the maximum
    # total payload size (the sum of the individual lengths of all of the
    # batched messages) are both 1 MiB 1,048,576 bytes." Reject the entire
    # batch with BatchRequestTooLong (HTTP 400) if the aggregate is over.
    # See https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessageBatch.html
    _BATCH_MAX_BYTES = 1_048_576
    total_bytes = sum(
        len((e.get("MessageBody") or "").encode("utf-8"))
        for e in entries
    )
    if total_bytes > _BATCH_MAX_BYTES:
        raise _Err(
            "BatchRequestTooLong",
            "Batch requests cannot be longer than 1048576 bytes. "
            f"You have sent {total_bytes} bytes.",
        )

    try:
        _check_queue_key(q, "send")
        key_refused = None
    except _KmsErr as refused:
        key_refused = refused
    ok: list = []
    fail: list = []
    kms_fail: list = []
    for e in entries:
        try:
            sub: dict = {
                "QueueUrl": url,
                "MessageBody": e.get("MessageBody", ""),
                "DelaySeconds": e.get("DelaySeconds"),
                "MessageAttributes": e.get("MessageAttributes"),
                "MessageGroupId": e.get("MessageGroupId"),
                "MessageDeduplicationId": e.get("MessageDeduplicationId"),
            }
            r = _act_send_message(sub, url, key_refused)
            r["Id"] = e.get("Id", "")
            ok.append(r)
        except _KmsErr as ex:
            kms_fail.append({"Id": e.get("Id", ""), "Code": _QUERY_COMPAT_CODES.get(ex.code, ex.code),
                             "Message": ex.message, "SenderFault": True})
        except _Err as ex:
            fail.append({"Id": e.get("Id", ""), "Code": ex.code,
                         "Message": ex.message, "SenderFault": True})
    return {"Successful": ok, "Failed": fail + kms_fail}


# ── DeleteMessageBatch ─────────────────────────────────────

def _act_delete_message_batch(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:DeleteMessage")
    entries = data.get("Entries", [])
    _validate_batch_entries(entries, "DeleteMessageBatchRequestEntry")
    ok: list = []
    fail: list = []
    for e in entries:
        eid = e.get("Id", "")
        rh = e.get("ReceiptHandle", "")
        before = len(q["messages"])
        kept = []
        for m in q["messages"]:
            if m["receipt_handle"] is not None and m["receipt_handle"] == rh:
                # Matched → dropped. The FIFO dedup entry is intentionally kept
                # for its full 5-minute window (see DeleteMessage / #1326).
                pass
            else:
                kept.append(m)
        q["messages"] = kept
        if len(q["messages"]) < before:
            ok.append({"Id": eid})
        else:
            fail.append({
                "Id": eid,
                "Code": "ReceiptHandleIsInvalid",
                "Message": "The input receipt handle is invalid.",
                "SenderFault": True,
            })
    return {"Successful": ok, "Failed": fail}


# ── Tags ────────────────────────────────────────────────────

def _act_list_queue_tags(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:ListQueueTags")
    return {"Tags": dict(q.get("tags", {}))}


def _act_tag_queue(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:TagQueue")
    raw_tags = data.get("Tags") or {}
    # Real AWS rejects null tag VALUES (a JSON null in the wire payload) with
    # InvalidParameterValue (400). boto3's Python client blocks this at the
    # client-side via shape validation, but Java SDK v2, Go SDK, and raw HTTP
    # callers can ship `{"Tags": {"key": null}}`. Previously we stored the
    # Python None as-is, which then serialised back to literal "null"
    # via XML serialisation. Refuse them at the door instead.
    # Tags map is `string -> string` per the service-2 model — a null value
    # is not a valid string.
    for k, v in raw_tags.items():
        if v is None:
            raise _Err(
                "InvalidParameterValue",
                f"Value for parameter Tag.Value is invalid. Reason: "
                f"Tag value for key '{k}' is null.",
            )
    q.setdefault("tags", {}).update(raw_tags)
    return {}


def _act_untag_queue(data: dict, qurl: str) -> dict:
    url = data.get("QueueUrl", qurl)
    q = _get_q(url, "sqs:UntagQueue")
    for k in data.get("TagKeys", []):
        q.get("tags", {}).pop(k, None)
    return {}



# ── Message move tasks (dead-letter queue redrive) ─────────
#
# A task moves the messages visible in its source DLQ when it starts, to DestinationArn or each back to its
# DeadLetterQueueSourceArn, at MaxNumberOfMessagesPerSecond or all at once. Tasks advance on SQS requests and
# Lambda event source polls; there is no timer.

_MOVE_ACTIVE = ("RUNNING", "CANCELLING")
_MOVE_CANCEL_SETTLE_S = 20.0  # a cancelled task goes on moving, CANCELLING, this long before it is CANCELLED


def _move_invalid(message: str) -> _Err:
    return _Err("InvalidParameterValueException", message)


def _move_queue(data: dict, param: str) -> tuple[str, dict]:
    arn = data.get(param) or ""
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        spec = None
    if spec is None or not spec.resource:
        raise _move_invalid(f"You must use this format to specify the {param}: "
                            "arn:<partition>:<service>:<region>:<account-id>:<resource-id>")
    q = _queue_by_arn(arn)
    if q is None:
        raise _Err("ResourceNotFoundException",
                   f"The resource that you specified for the {param} parameter doesn't exist.",
                   404)
    return arn, q


def _is_dead_letter_queue(arn: str) -> bool:
    """Whether a queue of the DLQ's own account and region names it as its deadLetterTargetArn."""
    spec = parse_arn(arn)
    for q in _queues.values_scoped(spec.account_id, spec.region):
        try:
            rp = json.loads(q.get("attributes", {}).get("RedrivePolicy") or "{}")
        except (TypeError, ValueError):
            continue
        if isinstance(rp, dict) and rp.get("deadLetterTargetArn") == arn:
            return True
    return False


def _move_handle(task: dict) -> str:
    raw = json.dumps({"taskId": task["id"], "sourceArn": task["source_arn"]}, separators=(",", ":"))
    return base64.b64encode(raw.encode()).decode()


def _source_tasks(source_arn: str) -> list:
    """The tasks of a source queue, oldest first."""
    spec = parse_arn(source_arn)
    return sorted((t for t in _move_tasks.values_scoped(spec.account_id, spec.region)
                   if t["source_arn"] == source_arn), key=lambda t: t["started_at"])


def _move_message(m: dict, dest: dict, now: float) -> None:
    """A moved message is a new message that keeps its body, attributes and FIFO group and deduplication ids."""
    moved = dict(m)
    moved.update(id=new_uuid(), receipt_handle=None, receive_count=0, first_receive_at=None,
                 sent_at=now, enqueued_at=now, visible_at=now, dedup_cache_key=None, seq=None)
    moved["sys"] = {k: v for k, v in m.get("sys", {}).items() if k != "DeadLetterQueueSourceArn"}
    moved["sys"]["SentTimestamp"] = str(int(now * 1000))
    if dest.get("is_fifo"):
        dest["fifo_seq"] += 1
        moved["seq"] = str(dest["fifo_seq"]).zfill(20)
    dest["messages"].append(moved)
    esm_wake.set()


def _advance_move_task(task: dict, now: float) -> None:
    if task["status"] == "CANCELLING" and now - task["cancelled_at"] >= _MOVE_CANCEL_SETTLE_S:
        task["status"] = "CANCELLED"
        return
    src = _queue_by_arn(task["source_arn"])
    dest = _queue_by_arn(task["destination_arn"]) if task["destination_arn"] else None
    if src is None or (task["destination_arn"] and dest is None):
        task.update(status="FAILED", failure_reason="AWS.SimpleQueueService.NonExistentQueue", pending=[])
        return
    _expire_retained(src)
    budget = (int((now - task["started_at"]) * task["rate"]) - task["moved"]) if task["rate"] else len(task["pending"])
    pending = set(task["pending"])
    keep: list = []
    messages = src["messages"]
    for i, m in enumerate(messages):
        if budget <= 0 or m.get("id") not in pending or m["visible_at"] > now:
            keep.append(m)
            continue
        target = dest
        if target is None:
            origin = m.get("sys", {}).get("DeadLetterQueueSourceArn")
            target = _queue_by_arn(origin) if origin else None
        if target is None:
            src["messages"] = keep + messages[i:]
            task.update(status="FAILED", failure_reason="CouldNotDetermineMessageSource", pending=[])
            return
        _move_message(m, target, now)
        pending.discard(m["id"])
        task["moved"] += 1
        budget -= 1
    src["messages"] = keep
    # Messages deleted, expired or received since the start are not moved.
    still_there = {m.get("id") for m in keep if m["visible_at"] <= now}
    task["pending"] = [mid for mid in task["pending"] if mid in pending and mid in still_there]
    if not task["pending"] and task["status"] == "RUNNING":
        task["status"] = "COMPLETED"


def _advance_move_tasks() -> None:
    """Move what the running tasks are due to have moved by now. Called with _queues_lock held."""
    now = time.time()
    for task in _move_tasks.all_values():
        if task["status"] in _MOVE_ACTIVE:
            _advance_move_task(task, now)


def _act_start_message_move_task(data: dict, _u: str) -> dict:
    source_arn, src = _move_queue(data, "SourceArn")
    _enforce_queue_policy(src, "sqs:StartMessageMoveTask")
    if not _is_dead_letter_queue(source_arn):
        raise _move_invalid("Source queue must be configured as a Dead Letter Queue.")
    destination_arn = None
    if data.get("DestinationArn"):
        destination_arn, dest = _move_queue(data, "DestinationArn")
        if bool(dest.get("is_fifo")) != bool(src.get("is_fifo")):
            raise _move_invalid("The source queue and destination queue must be of the same queue type.")
    rate = data.get("MaxNumberOfMessagesPerSecond")
    if rate not in (None, ""):
        try:
            rate = int(rate)
        except (TypeError, ValueError):
            rate = 0
        if not 1 <= rate <= 500:
            raise _move_invalid("Value for parameter MaxNumberOfMessagesPerSecond is invalid. "
                                "Reason: You must enter a number that's between 1 and 500.")
    else:
        rate = None
    if any(t["status"] in _MOVE_ACTIVE for t in _source_tasks(source_arn)):
        raise _move_invalid("There is already a task running. Only one active task is allowed "
                            "for a source queue arn at a given time.")
    _expire_retained(src)
    now = time.time()
    pending = [m.get("id") for m in src["messages"] if m["visible_at"] <= now]
    task = {"id": new_uuid(), "source_arn": source_arn, "destination_arn": destination_arn, "rate": rate,
            "status": "RUNNING" if pending else "COMPLETED", "pending": pending, "moved": 0,
            "to_move": len(pending), "started_at": now, "cancelled_at": None, "failure_reason": None}
    spec = parse_arn(source_arn)
    # ListMessageMoveTasks shows at most the 10 most recent, so older finished tasks are dropped.
    for old in _source_tasks(source_arn)[:-9]:
        _move_tasks.pop_scoped(spec.account_id, spec.region, old["id"])
    _move_tasks.set_scoped(spec.account_id, spec.region, task["id"], task)
    return {"TaskHandle": _move_handle(task)}


def _act_list_message_move_tasks(data: dict, _u: str) -> dict:
    source_arn, src = _move_queue(data, "SourceArn")
    _enforce_queue_policy(src, "sqs:ListMessageMoveTasks")
    max_results = data.get("MaxResults")
    try:
        max_results = 1 if max_results in (None, "") else int(max_results)
    except (TypeError, ValueError):
        max_results = 0
    if not 1 <= max_results <= 10:
        raise _move_invalid("Value for parameter MaxResults is invalid. "
                            "Reason: You must enter a number that's between 1 and 10.")
    results = []
    for t in reversed(_source_tasks(source_arn)[-max_results:]):
        entry: dict = {}
        if t["status"] == "RUNNING":
            entry["TaskHandle"] = _move_handle(t)
        entry["Status"] = t["status"]
        entry["SourceArn"] = t["source_arn"]
        if t["destination_arn"]:
            entry["DestinationArn"] = t["destination_arn"]
        if t["rate"]:
            entry["MaxNumberOfMessagesPerSecond"] = t["rate"]
        entry["ApproximateNumberOfMessagesMoved"] = t["moved"]
        entry["ApproximateNumberOfMessagesToMove"] = t["to_move"]
        if t["failure_reason"]:
            entry["FailureReason"] = t["failure_reason"]
        entry["StartedTimestamp"] = int(t["started_at"] * 1000)
        results.append(entry)
    return {"Results": results} if results else {}


def _act_cancel_message_move_task(data: dict, _u: str) -> dict:
    try:
        decoded = json.loads(base64.b64decode(data.get("TaskHandle") or "", validate=True))
        task_id, source_arn = decoded["taskId"], decoded["sourceArn"]
        spec = parse_arn(source_arn)
    except (ValueError, TypeError, KeyError, ArnParseError):
        raise _move_invalid("Value for parameter TaskHandle is invalid.") from None
    src = _queue_by_arn(source_arn)
    if src is None:
        raise _Err("ResourceNotFoundException",
                   "The resource that you specified for the SourceArn parameter doesn't exist.",
                   404)
    _enforce_queue_policy(src, "sqs:CancelMessageMoveTask")
    task = _move_tasks.get_scoped(spec.account_id, spec.region, task_id)
    if task is None or task["source_arn"] != source_arn:
        raise _Err("ResourceNotFoundException", "Task does not exist.", 404)
    if task["status"] == "RUNNING":
        task.update(status="CANCELLING", cancelled_at=time.time())
    elif task["status"] not in ("CANCELLING", "CANCELLED"):
        raise _move_invalid("Only active tasks can be cancelled.")
    return {"ApproximateNumberOfMessagesMoved": task["moved"]}


# ── Register handlers ──────────────────────────────────────

_HANDLERS.update({
    "CreateQueue":                  _act_create_queue,
    "DeleteQueue":                  _act_delete_queue,
    "ListQueues":                   _act_list_queues,
    "GetQueueUrl":                  _act_get_queue_url,
    "SendMessage":                  _act_send_message,
    "ReceiveMessage":               _act_receive_message,
    "DeleteMessage":                _act_delete_message,
    "ChangeMessageVisibility":      _act_change_visibility,
    "ChangeMessageVisibilityBatch": _act_change_visibility_batch,
    "GetQueueAttributes":           _act_get_queue_attributes,
    "SetQueueAttributes":           _act_set_queue_attributes,
    "AddPermission":                _act_add_permission,
    "RemovePermission":             _act_remove_permission,
    "PurgeQueue":                   _act_purge_queue,
    "SendMessageBatch":             _act_send_message_batch,
    "DeleteMessageBatch":           _act_delete_message_batch,
    "ListQueueTags":                _act_list_queue_tags,
    "ListDeadLetterSourceQueues":   _act_list_dead_letter_source_queues,
    "TagQueue":                     _act_tag_queue,
    "UntagQueue":                   _act_untag_queue,
    "StartMessageMoveTask":         _act_start_message_move_task,
    "ListMessageMoveTasks":         _act_list_message_move_tasks,
    "CancelMessageMoveTask":        _act_cancel_message_move_task,
})


# ────────────────────────────────────────────────────────────
#  QUEUE / MESSAGE HELPERS
# ────────────────────────────────────────────────────────────

def _get_q(url: str, action: str | None = None) -> dict:
    q = _queues.get(url)
    if q is None:
        # Fallback: extract queue name from URL and look up by name.
        # This handles cases where the hostname differs (e.g. docker-compose
        # service name "ministack" vs "localhost"), or when a bare queue name
        # is passed instead of a full URL (supported by AWS and some SDKs).
        account_id, name = _queue_ref_from_urlish(url)
        if account_id and _ACCOUNT_ID_RE.match(account_id) and account_id != get_account_id():
            # A QueueUrl naming another account addresses that account's queue,
            # like real SQS — resolved here and gated on the queue Policy below
            # instead of answering NonExistentQueue unconditionally.
            canonical_url = _queue_name_to_url.get_scoped(account_id, get_region(), name)
            if canonical_url:
                q = _queues.get_scoped(account_id, get_region(), canonical_url)
        else:
            canonical_url = _queue_name_to_url.get(name)
            if canonical_url:
                q = _queues.get(canonical_url)
    if q is None:
        raise _Err("QueueDoesNotExist",
                    "The specified queue does not exist for this wsdl version.")
    if action is not None:
        _enforce_queue_policy(q, action)
    return q


def _ensure_msg_fields(m: dict) -> None:
    """Ensure internal message shape for ReceiveMessage (SNS fan-out etc.)."""
    if "md5_body" not in m and m.get("md5"):
        m["md5_body"] = m["md5"]
    if "md5_body" not in m:
        body = m.get("body") or ""
        if not isinstance(body, str):
            body = str(body)
        m["md5_body"] = hashlib.md5(body.encode()).hexdigest()
    m.setdefault("message_attributes", {})
    m.setdefault("md5_attrs", None)
    m.setdefault("first_receive_at", None)
    m.setdefault("receive_count", 0)
    m.setdefault("receipt_handle", None)
    m.setdefault("sent_at", time.time())
    m.setdefault("visible_at", m["sent_at"])
    if "sys" not in m:
        sent = m["sent_at"]
        m["sys"] = {
            "SenderId": get_account_id(),
            "SentTimestamp": str(int(sent * 1000)),
        }
    m.setdefault("group_id", None)
    m.setdefault("dedup_id", None)
    m.setdefault("seq", None)


def _expire_retained(q: dict) -> None:
    """Drop messages older than MessageRetentionPeriod ("The length of time,
    in seconds, for which Amazon SQS retains a message"), measured from the
    enqueue time: the send, or a FIFO dead-letter move."""
    try:
        retention = int(q["attributes"].get("MessageRetentionPeriod", "345600"))
    except (TypeError, ValueError):
        return
    now = time.time()
    cutoff = now - retention

    def enqueued(m):
        return m.get("enqueued_at", m.get("sent_at", now))

    if any(enqueued(m) <= cutoff for m in q["messages"]):
        q["messages"] = [m for m in q["messages"] if enqueued(m) > cutoff]


def _refresh_counts(q: dict) -> None:
    """Recompute approximate message counters."""
    _expire_retained(q)
    now = time.time()
    visible = delayed = inflight = 0
    for m in q["messages"]:
        if m["visible_at"] <= now:
            visible += 1
        elif m["receive_count"] == 0:
            delayed += 1
        else:
            inflight += 1
    q["attributes"]["ApproximateNumberOfMessages"] = str(visible)
    q["attributes"]["ApproximateNumberOfMessagesNotVisible"] = str(inflight)
    q["attributes"]["ApproximateNumberOfMessagesDelayed"] = str(delayed)


# ── Collect visible messages for ReceiveMessage ────────────

def _has_deliverable(q: dict) -> bool:
    """Whether _collect_msgs would hand out at least one message right now."""
    now = time.time()
    if not q["is_fifo"]:
        return any(m["visible_at"] <= now for m in q["messages"])
    inflight = {m.get("group_id") for m in q["messages"]
                if m["visible_at"] > now and m.get("receive_count", 0) > 0 and m.get("group_id")}
    return any(m["visible_at"] <= now and m.get("group_id") not in inflight for m in q["messages"])


def _collect_msgs(q: dict, max_n: int, vis_timeout: int) -> list:
    now = time.time()
    if q["is_fifo"]:
        return _collect_fifo(q, max_n, vis_timeout, now)
    for m in q["messages"]:
        _ensure_msg_fields(m)
    visible = [m for m in q["messages"] if m["visible_at"] <= now]
    result = visible[:max_n]
    for m in result:
        m["receipt_handle"] = new_uuid()
        m["visible_at"] = now + vis_timeout
        m["receive_count"] += 1
        if m.get("first_receive_at") is None:
            m["first_receive_at"] = now
    return result


def _collect_fifo(q: dict, max_n: int, vis_timeout: int,
                  now: float) -> list:
    """FIFO queues: respect message-group ordering.

    Only one message per group can be in-flight at a time.  Messages within
    a group are delivered in send order.
    """
    for m in q["messages"]:
        _ensure_msg_fields(m)
    inflight_groups: set = {
        m["group_id"] for m in q["messages"]
        if m["visible_at"] > now
        and m["receive_count"] > 0
        and m["group_id"]
    }
    result: list = []
    for m in q["messages"]:
        if len(result) >= max_n:
            break
        if m["visible_at"] > now:
            continue
        g = m["group_id"]
        if g in inflight_groups:
            continue
        m["receipt_handle"] = new_uuid()
        m["visible_at"] = now + vis_timeout
        m["receive_count"] += 1
        if m.get("first_receive_at") is None:
            m["first_receive_at"] = now
        result.append(m)
    return result


# ── Dead-letter queue sweep ────────────────────────────────

def _dlq_sweep(q: dict) -> None:
    """Move messages that have reached maxReceiveCount to the DLQ."""
    rp_raw = q["attributes"].get("RedrivePolicy")
    if not rp_raw:
        return
    try:
        rp = json.loads(rp_raw)
    except Exception:
        return
    # Belt-and-suspenders: persisted state from older MS versions (pre-fix)
    # may have stored a double-encoded RedrivePolicy that decodes to a string,
    # not a dict. CreateQueue/SetQueueAttributes now reject this at intake
    # (InvalidAttributeValue), but skip rather than crash if a legacy value
    # slips through.
    if not isinstance(rp, dict):
        return
    try:
        max_rc = int(rp.get("maxReceiveCount", 0))
    except (TypeError, ValueError):
        return
    arn = rp.get("deadLetterTargetArn", "")
    if not max_rc or not arn:
        return

    dlq = _queue_by_arn(arn)
    if dlq is None:
        return

    now = time.time()
    keep: list = []
    for m in q["messages"]:
        if m["receive_count"] >= max_rc and m["visible_at"] <= now:
            moved = dict(m)
            moved["receipt_handle"] = None
            moved["visible_at"] = now
            # Standard keeps the original enqueue timestamp; "For FIFO queues,
            # the enqueue timestamp resets when the message is moved".
            if dlq.get("is_fifo"):
                moved["enqueued_at"] = now
            moved["sys"] = {**m.get("sys", {})}
            moved["sys"].setdefault("DeadLetterQueueSourceArn", q["attributes"].get("QueueArn", ""))
            dlq["messages"].append(moved)
            esm_wake.set()
        else:
            keep.append(m)
    q["messages"] = keep


# ── FIFO deduplication cache maintenance ───────────────────

def _prune_dedup(q: dict) -> None:
    now = time.time()
    q["dedup_cache"] = {
        k: v for k, v in q["dedup_cache"].items()
        if v["expire"] > now
    }


# ── Build system attributes for a received message ────────

def _build_send_sys_attrs(now: float, sys_attrs_input: dict) -> dict:
    """Build the per-message ``sys`` dict for SendMessage.

    AWS allows callers to ship ``MessageSystemAttributes`` on SendMessage —
    currently only ``AWSTraceHeader`` (X-Ray propagation) is accepted, with
    ``DataType=String``. Receivers see the value back via ReceiveMessage's
    ``MessageSystemAttributeNames=['AWSTraceHeader']`` (or ``All``).
    See https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html
    """
    sys: dict = {
        "SenderId": _request_sender.get() or get_account_id(),
        "SentTimestamp": str(int(now * 1000)),
    }
    if not sys_attrs_input:
        return sys
    trace = sys_attrs_input.get("AWSTraceHeader")
    if isinstance(trace, dict):
        v = trace.get("StringValue") or trace.get("stringValue")
        if v:
            sys["AWSTraceHeader"] = v
    return sys


def _build_sys_attrs(msg: dict, names: list) -> dict:
    if not names:
        return {}
    want_all = "All" in names
    r: dict = {}
    if want_all or "SenderId" in names:
        r["SenderId"] = msg["sys"].get("SenderId", get_account_id())
    if want_all or "SentTimestamp" in names:
        r["SentTimestamp"] = msg["sys"].get("SentTimestamp", "0")
    if want_all or "ApproximateReceiveCount" in names:
        r["ApproximateReceiveCount"] = str(msg["receive_count"])
    if want_all or "ApproximateFirstReceiveTimestamp" in names:
        ts = msg.get("first_receive_at")
        r["ApproximateFirstReceiveTimestamp"] = \
            str(int(ts * 1000)) if ts else "0"
    if msg.get("seq") and (want_all or "SequenceNumber" in names):
        r["SequenceNumber"] = msg["seq"]
    if msg.get("dedup_id") and (want_all or "MessageDeduplicationId" in names):
        r["MessageDeduplicationId"] = msg["dedup_id"]
    if msg.get("group_id") and (want_all or "MessageGroupId" in names):
        r["MessageGroupId"] = msg["group_id"]
    trace = msg["sys"].get("AWSTraceHeader")
    if trace and (want_all or "AWSTraceHeader" in names):
        r["AWSTraceHeader"] = trace
    source = msg["sys"].get("DeadLetterQueueSourceArn")
    if source and (want_all or "DeadLetterQueueSourceArn" in names):
        r["DeadLetterQueueSourceArn"] = source
    return r


# ── Filter user message attributes by requested names ─────

def _filter_msg_attrs(attrs: dict, names: list) -> dict:
    if not attrs or not names:
        return {}
    if "All" in names or ".*" in names:
        return dict(attrs)
    out: dict = {}
    for n in names:
        if n.endswith(".*"):
            pfx = n[:-2]
            for k, v in attrs.items():
                if k.startswith(pfx):
                    out[k] = v
        elif n in attrs:
            out[n] = attrs[n]
    return out


# ── MD5 of message attributes (AWS wire-format) ───────────

def _md5_msg_attrs(attrs: dict | None) -> str | None:
    """Compute the MD5 digest of message attributes following the
    exact binary encoding that the real SQS service uses."""
    if not attrs:
        return None
    buf = bytearray()
    for name in sorted(attrs):
        a = attrs[name]
        dt = (a.get("DataType") or "String").encode("utf-8")
        nb = name.encode("utf-8")
        buf += struct.pack("!I", len(nb)) + nb
        buf += struct.pack("!I", len(dt)) + dt
        if dt.startswith(b"Binary"):
            buf += b"\x02"
            val = a.get("BinaryValue", b"")
            if isinstance(val, str):
                val = base64.b64decode(val)
            if isinstance(val, bytearray):
                val = bytes(val)
            buf += struct.pack("!I", len(val)) + val
        else:
            buf += b"\x01"
            val = (a.get("StringValue") or "").encode("utf-8")
            buf += struct.pack("!I", len(val)) + val
    return hashlib.md5(bytes(buf)).hexdigest()


# ────────────────────────────────────────────────────────────
#  RESPONSE FORMATTERS
# ────────────────────────────────────────────────────────────

# ── JSON ────────────────────────────────────────────────────

def _json_ok(data: dict, status: int = 200) -> tuple:
    return (status,
            {"Content-Type": "application/x-amz-json-1.0"},
            json.dumps(data).encode("utf-8"))


# Mapping from JSON protocol shape names to legacy Query-protocol error codes.
# SQS has the awsQueryCompatible trait: botocore reads x-amzn-query-error and
# overrides Error.Code with the legacy code so SDK callers using the old
# namespaced strings (e.g. "AWS.SimpleQueueService.NonExistentQueue") still work.
_QUERY_COMPAT_CODES: dict[str, str] = {
    # Source: aws-sdk-go service/sqs/errors.go ErrCode* constants (authoritative)
    "QueueDoesNotExist":              "AWS.SimpleQueueService.NonExistentQueue",
    "QueueNameExists":                "QueueAlreadyExists",
    "TooManyEntriesInBatchRequest":   "AWS.SimpleQueueService.TooManyEntriesInBatchRequest",
    "EmptyBatchRequest":              "AWS.SimpleQueueService.EmptyBatchRequest",
    "BatchEntryIdsNotDistinct":       "AWS.SimpleQueueService.BatchEntryIdsNotDistinct",
    "BatchRequestTooLong":            "AWS.SimpleQueueService.BatchRequestTooLong",
    "InvalidBatchEntryId":            "AWS.SimpleQueueService.InvalidBatchEntryId",
    "MessageNotInflight":             "AWS.SimpleQueueService.MessageNotInflight",
    "PurgeQueueInProgress":           "AWS.SimpleQueueService.PurgeQueueInProgress",
    "QueueDeletedRecently":           "AWS.SimpleQueueService.QueueDeletedRecently",
    "UnsupportedOperation":           "AWS.SimpleQueueService.UnsupportedOperation",
    "OverLimit":                      "OverLimit",
    "InvalidIdFormat":                "InvalidIdFormat",
    "InvalidMessageContents":         "InvalidMessageContents",
    "ReceiptHandleIsInvalid":         "ReceiptHandleIsInvalid",
    "InvalidAttributeName":           "InvalidAttributeName",
    "InvalidAttributeValue":          "InvalidAttributeValue",
    "InvalidSecurity":                "InvalidSecurity",
    "InvalidAddress":                 "InvalidAddress",
    "RequestThrottled":               "RequestThrottled",
    "ResourceNotFoundException":      "ResourceNotFoundException",
    "InvalidParameterValueException": "InvalidParameterValue",
    # KMS errors
    "KmsAccessDenied":                "KMS.AccessDeniedException",
    "KmsDisabled":                    "KMS.DisabledException",
    "KmsInvalidKeyUsage":             "KmsInvalidKeyUsage",
    "KmsInvalidState":                "KMS.InvalidStateException",
    "KmsNotFound":                    "KMS.NotFoundException",
    "KmsOptInRequired":               "KmsOptInRequired",
    "KmsThrottled":                   "KmsThrottled",
}


def _json_err_resp(code: str, msg: str, status: int = 400) -> tuple:
    fault = "Sender" if status < 500 else "Receiver"
    legacy = _QUERY_COMPAT_CODES.get(code, code)
    headers = {
        "Content-Type": "application/x-amz-json-1.0",
        "x-amzn-query-error": f"{legacy};{fault}",
        "x-amzn-errortype": code,
    }
    if msg == "The specified queue does not exist for this wsdl version.":
        msg = "The specified queue does not exist."
    return (status, headers, json.dumps({"__type": f"com.amazonaws.sqs#{code}", "message": msg}).encode("utf-8"))


# ── XML ─────────────────────────────────────────────────────

def _xml_resp(status: int, root: str, inner: str) -> tuple:
    body = (
        f'<?xml version="1.0" encoding="UTF-8"?>'
        f'<{root} xmlns="http://queue.amazonaws.com/doc/2012-11-05/">'
        f'{inner}'
        f'<ResponseMetadata><RequestId>{new_uuid()}</RequestId></ResponseMetadata>'
        f'</{root}>'
    ).encode("utf-8")
    return status, {"Content-Type": "application/xml"}, body


def _xml_err_resp(code: str, msg: str, status: int = 400) -> tuple:
    sender_type = "Sender" if status < 500 else "Receiver"
    legacy = _QUERY_COMPAT_CODES.get(code, code)
    body = (
        f'<?xml version="1.0"?>'
        f'<ErrorResponse xmlns="http://queue.amazonaws.com/doc/2012-11-05/">'
        f'<Error><Type>{sender_type}</Type><Code>{_esc(legacy)}</Code><Message>{_esc(msg)}</Message><Detail/></Error>'
        f'<RequestId>{new_uuid()}</RequestId>'
        f'</ErrorResponse>'
    ).encode("utf-8")
    return status, {"Content-Type": "application/xml"}, body


def _sender_fault_str(val) -> str:
    if isinstance(val, bool):
        return "true" if val else "false"
    return str(val)


def _to_xml(action: str, result: dict) -> tuple:
    """Convert a core-action result dict into a legacy XML response."""

    if action == "CreateQueue":
        return _xml_resp(200, "CreateQueueResponse",
            f'<CreateQueueResult>'
            f'<QueueUrl>{_esc(result["QueueUrl"])}</QueueUrl>'
            f'</CreateQueueResult>')

    if action == "DeleteQueue":
        return _xml_resp(200, "DeleteQueueResponse", "")

    if action == "ListQueues":
        members = "".join(
            f"<QueueUrl>{_esc(u)}</QueueUrl>"
            for u in result.get("QueueUrls", []))
        if "NextToken" in result:
            members += f"<NextToken>{_esc(result['NextToken'])}</NextToken>"
        return _xml_resp(200, "ListQueuesResponse",
                         f"<ListQueuesResult>{members}</ListQueuesResult>")

    if action == "GetQueueUrl":
        return _xml_resp(200, "GetQueueUrlResponse",
            f'<GetQueueUrlResult>'
            f'<QueueUrl>{_esc(result["QueueUrl"])}</QueueUrl>'
            f'</GetQueueUrlResult>')

    if action == "SendMessage":
        inner = (f'<SendMessageResult>'
                 f'<MessageId>{result["MessageId"]}</MessageId>'
                 f'<MD5OfMessageBody>{result["MD5OfMessageBody"]}</MD5OfMessageBody>')
        if "MD5OfMessageAttributes" in result:
            inner += (f'<MD5OfMessageAttributes>'
                      f'{result["MD5OfMessageAttributes"]}'
                      f'</MD5OfMessageAttributes>')
        if "SequenceNumber" in result:
            inner += f'<SequenceNumber>{result["SequenceNumber"]}</SequenceNumber>'
        inner += '</SendMessageResult>'
        return _xml_resp(200, "SendMessageResponse", inner)

    if action == "ReceiveMessage":
        return _xml_resp(200, "ReceiveMessageResponse",
                         f'<ReceiveMessageResult>'
                         f'{_msgs_to_xml(result.get("Messages", []))}'
                         f'</ReceiveMessageResult>')

    if action == "DeleteMessage":
        return _xml_resp(200, "DeleteMessageResponse", "")

    if action == "ChangeMessageVisibility":
        return _xml_resp(200, "ChangeMessageVisibilityResponse", "")

    if action == "ChangeMessageVisibilityBatch":
        inner = _batch_result_xml(
            result, "ChangeMessageVisibilityBatchResultEntry")
        return _xml_resp(200, "ChangeMessageVisibilityBatchResponse",
                         f'<ChangeMessageVisibilityBatchResult>'
                         f'{inner}'
                         f'</ChangeMessageVisibilityBatchResult>')

    if action == "GetQueueAttributes":
        ax = "".join(
            f'<Attribute><Name>{_esc(k)}</Name>'
            f'<Value>{_esc(str(v))}</Value></Attribute>'
            for k, v in result.get("Attributes", {}).items())
        return _xml_resp(200, "GetQueueAttributesResponse",
                         f'<GetQueueAttributesResult>{ax}</GetQueueAttributesResult>')

    if action == "SetQueueAttributes":
        return _xml_resp(200, "SetQueueAttributesResponse", "")

    if action == "PurgeQueue":
        return _xml_resp(200, "PurgeQueueResponse", "")

    if action == "SendMessageBatch":
        inner = ""
        for e in result.get("Successful", []):
            inner += (f'<SendMessageBatchResultEntry>'
                      f'<Id>{_esc(e.get("Id",""))}</Id>'
                      f'<MessageId>{e["MessageId"]}</MessageId>'
                      f'<MD5OfMessageBody>{e["MD5OfMessageBody"]}'
                      f'</MD5OfMessageBody>')
            if "MD5OfMessageAttributes" in e:
                inner += (f'<MD5OfMessageAttributes>'
                          f'{e["MD5OfMessageAttributes"]}'
                          f'</MD5OfMessageAttributes>')
            if "SequenceNumber" in e:
                inner += (f'<SequenceNumber>{e["SequenceNumber"]}'
                          f'</SequenceNumber>')
            inner += '</SendMessageBatchResultEntry>'
        inner += _batch_errors_xml(result.get("Failed", []))
        return _xml_resp(200, "SendMessageBatchResponse",
                         f'<SendMessageBatchResult>{inner}</SendMessageBatchResult>')

    if action == "DeleteMessageBatch":
        inner = ""
        for e in result.get("Successful", []):
            inner += (f'<DeleteMessageBatchResultEntry>'
                      f'<Id>{_esc(e["Id"])}</Id>'
                      f'</DeleteMessageBatchResultEntry>')
        inner += _batch_errors_xml(result.get("Failed", []))
        return _xml_resp(200, "DeleteMessageBatchResponse",
                         f'<DeleteMessageBatchResult>{inner}</DeleteMessageBatchResult>')

    if action == "ListDeadLetterSourceQueues":
        members = "".join(f"<QueueUrl>{_esc(u)}</QueueUrl>" for u in result.get("queueUrls", []))
        if "NextToken" in result:
            members += f"<NextToken>{_esc(result['NextToken'])}</NextToken>"
        return _xml_resp(200, "ListDeadLetterSourceQueuesResponse",
                         f"<ListDeadLetterSourceQueuesResult>{members}</ListDeadLetterSourceQueuesResult>")

    if action == "ListQueueTags":
        tx = "".join(
            f'<Tag><Key>{_esc(k)}</Key><Value>{_esc(v)}</Value></Tag>'
            for k, v in result.get("Tags", {}).items())
        return _xml_resp(200, "ListQueueTagsResponse",
                         f'<ListQueueTagsResult>{tx}</ListQueueTagsResult>')

    if action == "TagQueue":
        return _xml_resp(200, "TagQueueResponse", "")

    if action == "UntagQueue":
        return _xml_resp(200, "UntagQueueResponse", "")

    if action == "StartMessageMoveTask":
        return _xml_resp(200, "StartMessageMoveTaskResponse",
                         f'<StartMessageMoveTaskResult><TaskHandle>{_esc(result["TaskHandle"])}</TaskHandle>'
                         f'</StartMessageMoveTaskResult>')

    if action == "CancelMessageMoveTask":
        return _xml_resp(200, "CancelMessageMoveTaskResponse",
                         f'<CancelMessageMoveTaskResult><ApproximateNumberOfMessagesMoved>'
                         f'{result["ApproximateNumberOfMessagesMoved"]}</ApproximateNumberOfMessagesMoved>'
                         f'</CancelMessageMoveTaskResult>')

    if action == "ListMessageMoveTasks":
        entries = "".join("<ListMessageMoveTasksResultEntry>"
                          + "".join(f"<{k}>{_esc(str(v))}</{k}>" for k, v in e.items())
                          + "</ListMessageMoveTasksResultEntry>" for e in result.get("Results", []))
        return _xml_resp(200, "ListMessageMoveTasksResponse",
                         f"<ListMessageMoveTasksResult>{entries}</ListMessageMoveTasksResult>" if entries
                         else "<ListMessageMoveTasksResult/>")

    return _xml_resp(200, f"{action}Response", "")


# ── XML sub-helpers ─────────────────────────────────────────

def _msgs_to_xml(msgs: list) -> str:
    """Render a list of received messages to XML."""
    parts: list = []
    for m in msgs:
        x = (f'<Message>'
             f'<MessageId>{m["MessageId"]}</MessageId>'
             f'<ReceiptHandle>{_esc(m["ReceiptHandle"])}</ReceiptHandle>'
             f'<MD5OfBody>{m["MD5OfBody"]}</MD5OfBody>'
             f'<Body>{_esc(m["Body"])}</Body>')

        # System attributes → <Attribute>
        for ak, av in m.get("Attributes", {}).items():
            x += (f'<Attribute>'
                  f'<Name>{_esc(ak)}</Name>'
                  f'<Value>{_esc(str(av))}</Value>'
                  f'</Attribute>')

        # User message attributes → <MessageAttribute>
        for ak, av in m.get("MessageAttributes", {}).items():
            x += (f'<MessageAttribute>'
                  f'<Name>{_esc(ak)}</Name><Value>'
                  f'<DataType>{_esc(av.get("DataType","String"))}</DataType>')
            if "StringValue" in av:
                x += f'<StringValue>{_esc(av["StringValue"])}</StringValue>'
            if "BinaryValue" in av:
                x += (f'<BinaryValue>'
                      f'{_esc(str(av["BinaryValue"]))}'
                      f'</BinaryValue>')
            x += '</Value></MessageAttribute>'

        if "MD5OfMessageAttributes" in m:
            x += (f'<MD5OfMessageAttributes>'
                  f'{m["MD5OfMessageAttributes"]}'
                  f'</MD5OfMessageAttributes>')

        x += '</Message>'
        parts.append(x)
    return "".join(parts)


def _batch_result_xml(result: dict, entry_tag: str) -> str:
    inner = ""
    for e in result.get("Successful", []):
        inner += f'<{entry_tag}><Id>{_esc(e["Id"])}</Id></{entry_tag}>'
    inner += _batch_errors_xml(result.get("Failed", []))
    return inner


def _batch_errors_xml(failed: list) -> str:
    x = ""
    for e in failed:
        x += (f'<BatchResultErrorEntry>'
              f'<Id>{_esc(e.get("Id",""))}</Id>'
              f'<Code>{_esc(e.get("Code",""))}</Code>'
              f'<Message>{_esc(e.get("Message",""))}</Message>'
              f'<SenderFault>{_sender_fault_str(e.get("SenderFault", True))}</SenderFault>'
              f'</BatchResultErrorEntry>')
    return x


# ────────────────────────────────────────────────────────────
#  QUERY-PARAM NORMALISATION  (indexed form → flat dict)
# ────────────────────────────────────────────────────────────

def _normalise(action: str, params: dict) -> dict:
    """Convert indexed query params to the same dict shape the JSON API uses."""
    d: dict = {}

    # Scalar params
    for key in ("QueueName", "QueueUrl", "MessageBody", "ReceiptHandle",
                "VisibilityTimeout", "DelaySeconds", "WaitTimeSeconds",
                "MaxNumberOfMessages", "MaxResults", "QueueNamePrefix",
                "QueueOwnerAWSAccountId",
                "NextToken", "MessageGroupId", "MessageDeduplicationId",
                "ReceiveRequestAttemptId", "SourceArn", "DestinationArn",
                "MaxNumberOfMessagesPerSecond", "TaskHandle"):
        v = _p(params, key)
        if v:
            d[key] = v

    # Attribute.N.Name / .Value  →  Attributes dict
    attrs: dict = {}
    i = 1
    while _p(params, f"Attribute.{i}.Name"):
        attrs[_p(params, f"Attribute.{i}.Name")] = \
            _p(params, f"Attribute.{i}.Value")
        i += 1
    if attrs:
        d["Attributes"] = attrs

    # AttributeName.N  →  AttributeNames list
    an: list = []
    i = 1
    while _p(params, f"AttributeName.{i}"):
        an.append(_p(params, f"AttributeName.{i}"))
        i += 1
    if an:
        d["AttributeNames"] = an

    # MessageAttributeName.N
    man: list = []
    i = 1
    while _p(params, f"MessageAttributeName.{i}"):
        man.append(_p(params, f"MessageAttributeName.{i}"))
        i += 1
    if man:
        d["MessageAttributeNames"] = man

    # MessageAttribute.N.Name / .Value.*
    ma: dict = {}
    i = 1
    while _p(params, f"MessageAttribute.{i}.Name"):
        nm = _p(params, f"MessageAttribute.{i}.Name")
        a: dict = {
            "DataType": _p(params,
                           f"MessageAttribute.{i}.Value.DataType") or "String",
        }
        sv = _p(params, f"MessageAttribute.{i}.Value.StringValue")
        bv = _p(params, f"MessageAttribute.{i}.Value.BinaryValue")
        if sv:
            a["StringValue"] = sv
        if bv:
            a["BinaryValue"] = bv
        ma[nm] = a
        i += 1
    if ma:
        d["MessageAttributes"] = ma

    # Tag.N.Key / .Value
    tags: dict = {}
    i = 1
    while _p(params, f"Tag.{i}.Key"):
        tags[_p(params, f"Tag.{i}.Key")] = _p(params, f"Tag.{i}.Value")
        i += 1
    if tags:
        d["Tags"] = tags

    # TagKey.N
    tk: list = []
    i = 1
    while _p(params, f"TagKey.{i}"):
        tk.append(_p(params, f"TagKey.{i}"))
        i += 1
    if tk:
        d["TagKeys"] = tk

    # ── Batch entries ───────────────────────────────────────

    if action == "SendMessageBatch":
        d["Entries"] = _parse_send_batch_entries(params)

    if action == "DeleteMessageBatch":
        entries: list = []
        i = 1
        pfx = "DeleteMessageBatchRequestEntry"
        while _p(params, f"{pfx}.{i}.Id"):
            entries.append({
                "Id": _p(params, f"{pfx}.{i}.Id"),
                "ReceiptHandle": _p(params, f"{pfx}.{i}.ReceiptHandle"),
            })
            i += 1
        d["Entries"] = entries

    if action == "ChangeMessageVisibilityBatch":
        entries = []
        i = 1
        pfx = "ChangeMessageVisibilityBatchRequestEntry"
        while _p(params, f"{pfx}.{i}.Id"):
            entries.append({
                "Id": _p(params, f"{pfx}.{i}.Id"),
                "ReceiptHandle": _p(params, f"{pfx}.{i}.ReceiptHandle"),
                "VisibilityTimeout":
                    _p(params, f"{pfx}.{i}.VisibilityTimeout"),
            })
            i += 1
        d["Entries"] = entries

    return d


def _parse_send_batch_entries(params: dict) -> list:
    entries: list = []
    i = 1
    pfx = "SendMessageBatchRequestEntry"
    while _p(params, f"{pfx}.{i}.Id"):
        e: dict = {
            "Id": _p(params, f"{pfx}.{i}.Id"),
            "MessageBody": _p(params, f"{pfx}.{i}.MessageBody"),
        }
        ds = _p(params, f"{pfx}.{i}.DelaySeconds")
        if ds:
            e["DelaySeconds"] = ds
        gid = _p(params, f"{pfx}.{i}.MessageGroupId")
        if gid:
            e["MessageGroupId"] = gid
        did = _p(params, f"{pfx}.{i}.MessageDeduplicationId")
        if did:
            e["MessageDeduplicationId"] = did

        # Per-entry message attributes
        ema: dict = {}
        j = 1
        while _p(params, f"{pfx}.{i}.MessageAttribute.{j}.Name"):
            anm = _p(params, f"{pfx}.{i}.MessageAttribute.{j}.Name")
            a: dict = {
                "DataType": _p(
                    params,
                    f"{pfx}.{i}.MessageAttribute.{j}.Value.DataType"
                ) or "String",
            }
            sv = _p(params,
                    f"{pfx}.{i}.MessageAttribute.{j}.Value.StringValue")
            bv = _p(params,
                    f"{pfx}.{i}.MessageAttribute.{j}.Value.BinaryValue")
            if sv:
                a["StringValue"] = sv
            if bv:
                a["BinaryValue"] = bv
            ema[anm] = a
            j += 1
        if ema:
            e["MessageAttributes"] = ema

        entries.append(e)
        i += 1
    return entries


# ────────────────────────────────────────────────────────────
#  LOW-LEVEL HELPERS
# ────────────────────────────────────────────────────────────

def _p(params: dict, key: str, default: str = "") -> str:
    """Extract a scalar value from *params* which may hold strings or lists
    (``parse_qs`` returns lists)."""
    val = params.get(key, [default])
    if isinstance(val, list):
        return val[0] if val else default
    return val


def _url_from_path(path: str) -> str:
    """Derive a queue URL from a request path like ``/000000000000/my-queue``."""
    parts = path.strip("/").split("/")
    if len(parts) >= 2:
        return _queue_url(parts[-1])
    return ""


def reset():
    _queues.clear()
    _queue_name_to_url.clear()
    _move_tasks.clear()


# ────────────────────────────────────────────────────────────
#  ESM helpers (internal)
# ────────────────────────────────────────────────────────────
#
# Lambda Event Source Mapping (SQS → Lambda) should behave like a real client:
# - "receive" makes messages invisible for the queue VisibilityTimeout and assigns ReceiptHandle
# - "delete" removes by ReceiptHandle
#
# The ESM poller lives in `services/lambda_svc.py` and runs in a background thread
# (non-async), so we provide sync helpers that reuse the same core SQS logic as
# ReceiveMessage/DeleteMessageBatch.


def _receive_messages_for_esm(queue_url: str, max_number: int) -> list[dict]:
    """Receive up to max_number messages for ESM consumption (thread-safe)."""
    with _queues_lock:
        q = _get_q(queue_url)
        max_n = min(int(max_number or 1), 10)
        vis = int(q["attributes"].get("VisibilityTimeout", "30"))
        _advance_move_tasks()
        _expire_retained(q)
        _dlq_sweep(q)
        return _collect_msgs(q, max_n, vis)


def _delete_messages_for_esm(queue_url: str, receipt_handles: set[str]) -> None:
    """Best-effort delete of messages received by ESM (thread-safe)."""
    if not receipt_handles:
        return
    with _queues_lock:
        q = _get_q(queue_url)
        kept = []
        for m in q["messages"]:
            if m.get("receipt_handle") is not None and m.get("receipt_handle") in receipt_handles:
                # Matched → dropped. Keep the FIFO dedup entry for its full
                # 5-minute window: this is the Lambda ESM delete path, and
                # clearing it here was the primary cause of #1326 (a duplicate
                # sent seconds after ESM consumption was delivered again).
                pass
            else:
                kept.append(m)
        q["messages"] = kept
