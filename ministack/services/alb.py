# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
ALB / ELBv2 (Elastic Load Balancing v2) Service Emulator.
Query API (Action=...) with XML responses. In-memory only.

Supports:
  Load Balancers:       CreateLoadBalancer, DescribeLoadBalancers, DeleteLoadBalancer,
                        ModifyLoadBalancerAttributes, DescribeLoadBalancerAttributes
  Target Groups:        CreateTargetGroup, DescribeTargetGroups, ModifyTargetGroup,
                        DeleteTargetGroup, DescribeTargetGroupAttributes,
                        ModifyTargetGroupAttributes
  Listeners:            CreateListener, DescribeListeners, ModifyListener, DeleteListener,
                        DescribeListenerAttributes, ModifyListenerAttributes
  Rules:                CreateRule, DescribeRules, ModifyRule, DeleteRule,
                        SetRulePriorities
  Target Registration:  RegisterTargets, DeregisterTargets, DescribeTargetHealth
  Tags:                 AddTags, RemoveTags, DescribeTags
"""

import asyncio
import base64
import contextlib
import contextvars
import copy
import fnmatch
import functools
import json
import logging
import os
import random
import re
import socket
import ssl
import string
import struct
import tempfile
import threading
import time
import warnings
from email.utils import formatdate
from urllib.parse import parse_qs, quote, unquote, urlencode
from xml.sax.saxutils import escape as _esc

from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.concurrency import run_reentrant
from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    get_account_id,
    get_region,
    get_request_client_ip,
    new_uuid,
    request_scope,
)
from ministack.core.responses import query_value as _query_value

logger = logging.getLogger("alb")

# ALB uses two deadlines: connecting to a target, then idling on an established
# connection.
# https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-troubleshooting.html#http-504-issues
TARGET_CONNECT_TIMEOUT = float(os.environ.get("ALB_TARGET_CONNECT_TIMEOUT_SECONDS", "10"))
TARGET_IDLE_TIMEOUT = float(os.environ.get("ALB_TARGET_IDLE_TIMEOUT_SECONDS", "60"))

REGION = os.environ.get("MINISTACK_REGION", "us-east-1")

# ALB rejects a request to a Lambda target whose raw body exceeds 1 MiB with 413
# and does not invoke the function; instance/ip targets have no such limit.
LAMBDA_TARGET_MAX_BODY_BYTES = 1_048_576
_ENTITY_TOO_LARGE_BODY = (
    b"<html>\r\n"
    b"<head><title>413 Request Entity Too Large</title></head>\r\n"
    b"<body>\r\n"
    b"<center><h1>413 Request Entity Too Large</h1></center>\r\n"
    b"</body>\r\n"
    b"</html>\r\n"
)
_INTERNAL_ERROR_BODY = (
    b"<html>\r\n"
    b"<head><title>500 Internal Server Error</title></head>\r\n"
    b"<body>\r\n"
    b"<center><h1>500 Internal Server Error</h1></center>\r\n"
    b"</body>\r\n"
    b"</html>\r\n"
)
_FRIENDLY_PAGE_PADDING = b"<!-- a padding to disable MSIE and Chrome friendly error page -->\r\n" * 6


def _entity_too_large(headers):
    ua = headers.get("user-agent", "")
    at = ua.find("MSIE ")
    msie = at != -1 and at + 7 < len(ua) and "Opera" not in ua
    padded = msie or ("Opera" not in ua and "Gecko/" not in ua and "Chrome/" in ua)
    return (413, {"Content-Type": "text/html", "Connection": "close"},
            _ENTITY_TOO_LARGE_BODY + (_FRIENDLY_PAGE_PADDING if padded else b""))

# authenticate-oidc defaults, matching the AWS API.
OIDC_DEFAULT_COOKIE_NAME = "AWSELBAuthSessionCookie"
OIDC_DEFAULT_SESSION_TIMEOUT = 604800  # 7 days, as AWS documents
OIDC_CALLBACK_PATH = "/oauth2/idpresponse"
# AWS splits the session cookie into shards named -0, -1, -2, … A client that
# reads only the first shard silently loses the tail of a large session, so the
# split is reproduced here rather than smoothed over.
#
# 4096 is the per-cookie ceiling browsers enforce (RFC 6265 §6.1 asks for at
# least 4096 bytes per cookie, and the major engines treat it as the maximum),
# and it covers the *whole* Set-Cookie pair — name, value and attributes. A
# shard sized to 4096 bytes of value alone produces a cookie the browser
# silently discards, which is the same symptom as no session at all, so the
# name and attributes are subtracted from the budget below.
OIDC_COOKIE_MAX_BYTES = 4096
NS = "http://elasticloadbalancing.amazonaws.com/doc/2015-12-01/"

# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------
# Resource stores are region-scoped (ELBv2 resources are regional and List/
# Describe are region-scoped). The ARN-keyed satellite stores below stay
# account-scoped — their ARN key already embeds the region.
_lbs = AccountRegionScopedDict()        # lb_arn   -> LB record
_tgs = AccountRegionScopedDict()        # tg_arn   -> TG record
_listeners = AccountRegionScopedDict()  # l_arn    -> Listener record
_rules = AccountRegionScopedDict()      # r_arn    -> Rule record
_targets = AccountScopedDict()    # tg_arn   -> [target dict] (ARN key embeds region)
_tags = AccountScopedDict()       # res_arn  -> [{Key, Value}] (ARN key embeds region)
_lb_attrs = AccountScopedDict()   # lb_arn   -> [{Key, Value}] (ARN key embeds region)
_tg_attrs = AccountScopedDict()   # tg_arn   -> [{Key, Value}] (ARN key embeds region)
_listener_attrs = AccountScopedDict()  # l_arn -> [{Key, Value}] (ARN key embeds region)
_trust_stores = AccountRegionScopedDict()  # ts_arn -> TrustStore record plus its "Bundle" PEM text

# authenticate-oidc: in-flight authorization requests, keyed by the opaque
# `state` value handed to the identity provider. Holds only the URL to return
# the browser to once the callback lands — the session itself lives in the
# client's cookie, exactly as it does on a real load balancer, so nothing here
# is needed to validate a request.
_oidc_pending = AccountScopedDict()  # state -> {"url": str, "created": float}


def get_state():
    return copy.deepcopy({
        "_lbs": _lbs,
        "_tgs": _tgs,
        "_listeners": _listeners,
        "_rules": _rules,
        "_targets": _targets,
        "_tags": _tags,
        "_lb_attrs": _lb_attrs,
        "_tg_attrs": _tg_attrs,
        "_listener_attrs": _listener_attrs,
        "_oidc_pending": _oidc_pending,
        "_trust_stores": _trust_stores,
    })


def _region_from_arn(value, fallback):
    if not isinstance(value, str) or not value.startswith("arn:"):
        return fallback
    try:
        return parse_arn(value).region or fallback
    except ArnParseError:
        return fallback


def _restore_region_scoped(store, restored):
    """Re-home legacy account-scoped ALB records into their ARN's region.
    New state already arrives region-scoped."""
    if isinstance(restored, AccountRegionScopedDict):
        store.update(restored)
        return
    boot_region = get_region()
    if isinstance(restored, AccountScopedDict):
        entries = restored._data.items()
    elif isinstance(restored, dict):
        account_id = get_account_id()
        entries = (((account_id, arn), rec) for arn, rec in restored.items())
    else:
        store.update(restored)
        return
    for (account_id, arn), rec in entries:
        store.set_scoped(account_id, _region_from_arn(arn, boot_region), arn, rec)


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    _restore_region_scoped(_lbs, data.get("_lbs", {}))
    _restore_region_scoped(_tgs, data.get("_tgs", {}))
    _restore_region_scoped(_listeners, data.get("_listeners", {}))
    _restore_region_scoped(_rules, data.get("_rules", {}))
    _targets.update(data.get("_targets", {}))
    _tags.update(data.get("_tags", {}))
    _lb_attrs.update(data.get("_lb_attrs", {}))
    _tg_attrs.update(data.get("_tg_attrs", {}))
    _listener_attrs.update(data.get("_listener_attrs", {}))
    _oidc_pending.update(data.get("_oidc_pending", {}))
    _restore_region_scoped(_trust_stores, data.get("_trust_stores", {}))



# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def _p(params, key, default=""):
    val = params.get(key, [default])
    return (val[0] if val else default) if isinstance(val, list) else val


def _parse_member_list(params, prefix):
    items, i = [], 1
    while True:
        v = _p(params, f"{prefix}.member.{i}")
        if not v:
            break
        items.append(v)
        i += 1
    return items


def _page(params, items):
    """PageSize (1-400)/Marker offset paging; returns (page, NextMarker XML or "")."""
    raw = _p(params, "PageSize")
    marker = _p(params, "Marker")
    start = int(marker) if marker.isdigit() else 0
    if not re.fullmatch(r"-?[0-9]+", raw or ""):
        return items[start:], ""
    end = start + min(max(int(raw), 1), 400)
    return items[start:end], (f"<NextMarker>{end}</NextMarker>" if end < len(items) else "")


def _parse_tags(params):
    tags, i = [], 1
    while True:
        k = _p(params, f"Tags.member.{i}.Key")
        if not k:
            break
        tags.append({"Key": k, "Value": _p(params, f"Tags.member.{i}.Value")})
        i += 1
    return tags


def _elbv2_resource_tail(arn: str, prefix: str) -> str:
    """Return a stored ELBv2 ARN tail for ID generation, or empty string."""
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        return ""
    if spec.service != "elasticloadbalancing" or not spec.resource.startswith(prefix):
        return ""
    return spec.resource[len(prefix):]


def _load_balancer_id_from_arn(arn: str) -> str:
    tail = _elbv2_resource_tail(arn, "loadbalancer/")
    return tail.rpartition("/")[2] if tail else ""


def _lb_type_segment(arn: str) -> str:
    tail = _elbv2_resource_tail(arn, "loadbalancer/")
    return tail.split("/", 1)[0] if tail else "app"


def _listener_id_from_arn(arn: str) -> str:
    tail = _elbv2_resource_tail(arn, "listener/")
    return tail.rpartition("/")[2] if tail else ""


def _target_group_full_name_from_arn(arn: str) -> str:
    return _elbv2_resource_tail(arn, "targetgroup/")


def _resolve_taggable_elbv2_arn(arn: str):
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        return None, _error("ValidationError", f"Invalid resource ARN: {arn}")

    if (
        spec.partition != "aws"
        or spec.service != "elasticloadbalancing"
        or spec.region != get_region()
        or spec.account_id != get_account_id()
    ):
        return None, _error("ValidationError", f"Invalid resource ARN: {arn}")

    resources = (
        ("loadbalancer/", _lbs, "LoadBalancerNotFound", "Load balancer"),
        ("targetgroup/", _tgs, "TargetGroupNotFound", "Target group"),
        ("listener/", _listeners, "ListenerNotFound", "Listener"),
        ("listener-rule/", _rules, "RuleNotFound", "Rule"),
        ("truststore/", _trust_stores, "TrustStoreNotFound", "Trust store"),
    )
    for prefix, store, code, label in resources:
        if spec.resource.startswith(prefix):
            if arn not in store:
                return None, _error(code, f"{label} '{arn}' not found.")
            return arn, None

    return None, _error("ValidationError", f"Invalid resource ARN: {arn}")


def _resolve_taggable_elbv2_arns(arns):
    resolved = []
    for arn in arns:
        arn, err = _resolve_taggable_elbv2_arn(arn)
        if err:
            return [], err
        resolved.append(arn)
    return resolved, None


def _shape(name):
    import botocore.session

    global _MODEL
    if "_MODEL" not in globals():
        _MODEL = botocore.session.get_session().get_service_model("elbv2")
    return _MODEL.shape_for(name)


def _shape_xml(value, shape):
    if shape.type_name == "structure":
        return "".join(f"<{k}>{_shape_xml(value[k], shape.members[k])}</{k}>" for k in shape.members if k in value)
    if shape.type_name == "list":
        return "".join(f"<member>{_shape_xml(v, shape.member)}</member>" for v in value)
    if shape.type_name == "map":
        return "".join(f"<entry><key>{_esc(str(k))}</key><value>{_shape_xml(v, shape.value)}</value></entry>"
                       for k, v in value.items())
    if shape.type_name == "boolean":
        return "true" if value else "false"
    return _esc(str(value))


def _members_xml(record, shape_name, members):
    shape = _shape(shape_name)
    return "".join(f"<{m}>{_shape_xml(record[m], shape.members[m])}</{m}>" for m in members if m in record)


def _action_target_groups(action):
    """Every target group a forward action names, in TargetGroupArn or ForwardConfig."""
    arns = [action["TargetGroupArn"]] if action.get("TargetGroupArn") else []
    for tg in (action.get("ForwardConfig") or {}).get("TargetGroups", []):
        if tg.get("TargetGroupArn") and tg["TargetGroupArn"] not in arns:
            arns.append(tg["TargetGroupArn"])
    return arns


def _sync_target_group_load_balancers(lb_arn):
    """List lb_arn on exactly the target groups one of its rules, default rules included, forwards to."""
    if not lb_arn:
        return
    forwarded = set()
    for rule in _rules.values():
        if _listeners.get(rule.get("ListenerArn"), {}).get("LoadBalancerArn") == lb_arn:
            for action in rule.get("Actions", []):
                forwarded.update(_action_target_groups(action))
    for tg_arn, tg in _tgs.items():
        arns = tg["LoadBalancerArns"]
        if tg_arn in forwarded and lb_arn not in arns:
            arns.append(lb_arn)
        elif tg_arn not in forwarded and lb_arn in arns:
            arns.remove(lb_arn)


def _forward_target_group(action):
    """The target group a forward action sends this request to: weighted across ForwardConfig."""
    if action.get("TargetGroupArn"):
        return action["TargetGroupArn"]
    groups = [tg for tg in (action.get("ForwardConfig") or {}).get("TargetGroups", [])
              if tg.get("TargetGroupArn") and tg.get("Weight", 1) > 0]
    if not groups:
        return ""
    return random.choices([g["TargetGroupArn"] for g in groups], [g.get("Weight", 1) for g in groups])[0]


def _parse_subnets(params):
    subnets = _parse_member_list(params, "Subnets")
    if not subnets:
        idx = 1
        while sid := _p(params, f"SubnetMappings.member.{idx}.SubnetId"):
            subnets.append(sid)
            idx += 1
    return subnets


def _parse_actions(params, prefix="DefaultActions"):
    actions, i = [], 1
    while True:
        t = _p(params, f"{prefix}.member.{i}.Type")
        if not t:
            break
        action = {"Type": t, "Order": int(_p(params, f"{prefix}.member.{i}.Order", str(i)))}
        tg = _p(params, f"{prefix}.member.{i}.TargetGroupArn")
        if tg:
            action["TargetGroupArn"] = tg
        rc_code = _p(params, f"{prefix}.member.{i}.RedirectConfig.StatusCode")
        if rc_code:
            action["RedirectConfig"] = {
                "Protocol": _p(params, f"{prefix}.member.{i}.RedirectConfig.Protocol", "#{protocol}"),
                "Port": _p(params, f"{prefix}.member.{i}.RedirectConfig.Port", "#{port}"),
                "Host": _p(params, f"{prefix}.member.{i}.RedirectConfig.Host", "#{host}"),
                "Path": _p(params, f"{prefix}.member.{i}.RedirectConfig.Path", "/#{path}"),
                "Query": _p(params, f"{prefix}.member.{i}.RedirectConfig.Query", "#{query}"),
                "StatusCode": rc_code,
            }
        oidc_issuer = _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.Issuer")
        if oidc_issuer:
            oidc = {
                "Issuer": oidc_issuer,
                "AuthorizationEndpoint": _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.AuthorizationEndpoint"),
                "TokenEndpoint": _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.TokenEndpoint"),
                "UserInfoEndpoint": _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.UserInfoEndpoint"),
                "ClientId": _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.ClientId"),
                "Scope": _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.Scope", "openid"),
                "SessionCookieName": _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.SessionCookieName",
                                        OIDC_DEFAULT_COOKIE_NAME),
                "SessionTimeout": _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.SessionTimeout",
                                     str(OIDC_DEFAULT_SESSION_TIMEOUT)),
                "OnUnauthenticatedRequest": _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.OnUnauthenticatedRequest",
                                               "authenticate"),
            }
            secret = _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.ClientSecret")
            if secret:
                # Held for the back-channel token exchange only. AWS never
                # returns it from Describe*, and neither does _action_xml.
                oidc["ClientSecret"] = secret
            reuse = _p(params, f"{prefix}.member.{i}.AuthenticateOidcConfig.UseExistingClientSecret")
            if reuse:
                oidc["UseExistingClientSecret"] = reuse.lower() == "true"
            action["AuthenticateOidcConfig"] = oidc

        fr_code = _p(params, f"{prefix}.member.{i}.FixedResponseConfig.StatusCode")
        if fr_code:
            action["FixedResponseConfig"] = {
                "StatusCode": fr_code,
                "ContentType": _p(params, f"{prefix}.member.{i}.FixedResponseConfig.ContentType", "text/plain"),
                "MessageBody": _p(params, f"{prefix}.member.{i}.FixedResponseConfig.MessageBody", ""),
            }
        for member in ("ForwardConfig", "AuthenticateCognitoConfig"):
            value = _query_value(params, f"{prefix}.member.{i}.{member}", _shape("Action").members[member])
            if value is not None:
                action[member] = value
        if "AuthenticateCognitoConfig" in action:
            action["AuthenticateCognitoConfig"] = {
                "SessionCookieName": OIDC_DEFAULT_COOKIE_NAME, "Scope": "openid", "SessionTimeout": 604800,
                "OnUnauthenticatedRequest": "authenticate", **action["AuthenticateCognitoConfig"]}
        actions.append(action)
        i += 1
    return actions


# A rule condition carries its values either in the flat legacy ``Values`` list or
# in a per-field typed config. The Terraform AWS provider sends the typed form, so a
# parser that reads only ``Values`` records an empty condition, and the rule then
# matches nothing and the listener falls through to its default action.
_CONDITION_VALUE_KEYS = {
    "path-pattern": "PathPatternConfig",
    "host-header": "HostHeaderConfig",
    "http-request-method": "HttpRequestMethodConfig",
    "source-ip": "SourceIpConfig",
}


def _parse_condition_values(params, base):
    """Read a condition's values from whichever shape the caller used."""
    def _values_at(prefix):
        out, j = [], 1
        while True:
            v = _p(params, f"{prefix}.member.{j}")
            if not v:
                break
            out.append(v)
            j += 1
        return out

    values = _values_at(f"{base}.Values")
    if values:
        return values

    for config_key in _CONDITION_VALUE_KEYS.values():
        values = _values_at(f"{base}.{config_key}.Values")
        if values:
            return values
    return []


def _parse_conditions(params, prefix="Conditions"):
    conditions, i = [], 1
    while True:
        base = f"{prefix}.member.{i}"
        field = _p(params, f"{base}.Field")
        if not field:
            break
        condition = {"Field": field, "Values": _parse_condition_values(params, base)}
        if field == "http-header":
            values, j = [], 1
            while value := _p(params, f"{base}.HttpHeaderConfig.Values.member.{j}"):
                values.append(value)
                j += 1
            condition["HttpHeaderConfig"] = {
                "HttpHeaderName": _p(params, f"{base}.HttpHeaderConfig.HttpHeaderName"),
                "Values": values,
            }
        conditions.append(condition)
        i += 1
    return conditions


def _parse_targets_param(params, prefix="Targets"):
    targets, i = [], 1
    while True:
        tid = _p(params, f"{prefix}.member.{i}.Id")
        if not tid:
            break
        t = {"Id": tid}
        port = _p(params, f"{prefix}.member.{i}.Port")
        if port:
            t["Port"] = int(port)
        targets.append(t)
        i += 1
    return targets


def _now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime())


def _short_id():
    return "".join(random.choices(string.ascii_lowercase + string.digits, k=16))

# ---------------------------------------------------------------------------
# XML builders
# ---------------------------------------------------------------------------

def _xml(status, action, inner):
    body = (
        f'<?xml version="1.0" encoding="UTF-8"?>'
        f'<{action}Response xmlns="{NS}">'
        f'<{action}Result>{inner}</{action}Result>'
        f'<ResponseMetadata><RequestId>{new_uuid()}</RequestId></ResponseMetadata>'
        f'</{action}Response>'
    ).encode("utf-8")
    return status, {"Content-Type": "text/xml"}, body


def _empty(action):
    body = (
        f'<?xml version="1.0" encoding="UTF-8"?>'
        f'<{action}Response xmlns="{NS}">'
        f'<{action}Result/>'
        f'<ResponseMetadata><RequestId>{new_uuid()}</RequestId></ResponseMetadata>'
        f'</{action}Response>'
    ).encode("utf-8")
    return 200, {"Content-Type": "text/xml"}, body


def _error(code, message, status=400):
    # Query error envelope: <Type> in <Error>, no <?xml?> (AWS captures).
    body = (
        f'<ErrorResponse xmlns="{NS}">'
        f'<Error><Type>{"Sender" if status < 500 else "Receiver"}</Type>'
        f'<Code>{code}</Code><Message>{_esc(message, {chr(34): "&quot;"})}</Message></Error>'
        f'<RequestId>{new_uuid()}</RequestId>'
        f'</ErrorResponse>'
    ).encode("utf-8")
    return status, {"Content-Type": "text/xml"}, body


def _attrs_xml(attrs):
    return "".join(
        f"<member><Key>{_esc(str(a['Key']))}</Key><Value>{_esc(str(a['Value']))}</Value></member>"
        for a in attrs
    )

# ---------------------------------------------------------------------------
# XML serialisers for each resource type
# ---------------------------------------------------------------------------

def _lb_xml(lb):
    azs = "".join(
        f"<member><ZoneName>{get_region()}a</ZoneName><SubnetId>{_esc(str(s))}</SubnetId>"
        f"<LoadBalancerAddresses/></member>"
        for s in lb.get("Subnets", [])
    )
    sgs = "".join(f"<member>{_esc(str(sg))}</member>" for sg in lb.get("SecurityGroups", []))
    return (
        f"<member>"
        f"<LoadBalancerArn>{_esc(str(lb['LoadBalancerArn']))}</LoadBalancerArn>"
        f"<LoadBalancerName>{_esc(str(lb['LoadBalancerName']))}</LoadBalancerName>"
        f"<DNSName>{_esc(str(lb['DNSName']))}</DNSName>"
        f"<CanonicalHostedZoneId>Z35SXDOTRQ7X7K</CanonicalHostedZoneId>"
        f"<CreatedTime>{_esc(str(lb['CreatedTime']))}</CreatedTime>"
        f"<Scheme>{_esc(str(lb['Scheme']))}</Scheme>"
        f"<VpcId>{_esc(str(lb.get('VpcId','')))}</VpcId>"
        f"<State><Code>{_esc(str(lb['State']))}</Code></State>"
        f"<Type>{_esc(str(lb['Type']))}</Type>"
        f"<AvailabilityZones>{azs}</AvailabilityZones>"
        f"<SecurityGroups>{sgs}</SecurityGroups>"
        f"<IpAddressType>{_esc(str(lb.get('IpAddressType','ipv4')))}</IpAddressType>"
        f"{_members_xml(lb, 'LoadBalancer', ('EnablePrefixForIpv6SourceNat', 'IpamPools'))}"
        f"</member>"
    )


def _tg_xml(tg):
    lb_arns = "".join(f"<member>{_esc(str(a))}</member>" for a in tg.get("LoadBalancerArns", []))
    return (
        f"<member>"
        f"<TargetGroupArn>{_esc(str(tg['TargetGroupArn']))}</TargetGroupArn>"
        f"<TargetGroupName>{_esc(str(tg['TargetGroupName']))}</TargetGroupName>"
        f"<Protocol>{_esc(str(tg.get('Protocol','HTTP')))}</Protocol>"
        f"<Port>{_esc(str(tg.get('Port',80)))}</Port>"
        f"<VpcId>{_esc(str(tg.get('VpcId','')))}</VpcId>"
        f"{_members_xml(tg, 'TargetGroup', ('HealthCheckProtocol', 'HealthCheckPort', 'HealthCheckEnabled', 'HealthCheckIntervalSeconds', 'HealthCheckTimeoutSeconds', 'HealthyThresholdCount', 'UnhealthyThresholdCount', 'HealthCheckPath', 'Matcher'))}"
        f"<LoadBalancerArns>{lb_arns}</LoadBalancerArns>"
        f"<TargetType>{_esc(str(tg.get('TargetType','instance')))}</TargetType>"
        f"{_members_xml(tg, 'TargetGroup', ('ProtocolVersion', 'IpAddressType', 'TargetControlPort'))}"
        f"</member>"
    )


def _action_xml(a):
    inner = f"<Type>{_esc(str(a['Type']))}</Type><Order>{_esc(str(a.get('Order',1)))}</Order>"
    if "TargetGroupArn" in a:
        inner += f"<TargetGroupArn>{_esc(str(a['TargetGroupArn']))}</TargetGroupArn>"
    if "RedirectConfig" in a:
        rc = a["RedirectConfig"]
        inner += (
            f"<RedirectConfig>"
            f"<Protocol>{_esc(str(rc.get('Protocol','#{protocol}')))}</Protocol>"
            f"<Port>{_esc(str(rc.get('Port','#{port}')))}</Port>"
            f"<Host>{_esc(str(rc.get('Host','#{host}')))}</Host>"
            f"<Path>{_esc(str(rc.get('Path','/#{path}')))}</Path>"
            f"<Query>{_esc(rc.get('Query', '#{query}'))}</Query>"
            f"<StatusCode>{_esc(str(rc.get('StatusCode','HTTP_301')))}</StatusCode>"
            f"</RedirectConfig>"
        )
    if "AuthenticateOidcConfig" in a:
        oc = a["AuthenticateOidcConfig"]
        # ClientSecret is deliberately absent: AWS never echoes it back.
        inner += (
            f"<AuthenticateOidcConfig>"
            f"<Issuer>{_esc(str(oc.get('Issuer','')))}</Issuer>"
            f"<AuthorizationEndpoint>{_esc(str(oc.get('AuthorizationEndpoint','')))}</AuthorizationEndpoint>"
            f"<TokenEndpoint>{_esc(str(oc.get('TokenEndpoint','')))}</TokenEndpoint>"
            f"<UserInfoEndpoint>{_esc(str(oc.get('UserInfoEndpoint','')))}</UserInfoEndpoint>"
            f"<ClientId>{_esc(str(oc.get('ClientId','')))}</ClientId>"
            f"<Scope>{_esc(str(oc.get('Scope','openid')))}</Scope>"
            f"<SessionCookieName>{_esc(str(oc.get('SessionCookieName', OIDC_DEFAULT_COOKIE_NAME)))}</SessionCookieName>"
            f"<SessionTimeout>{_esc(str(oc.get('SessionTimeout', OIDC_DEFAULT_SESSION_TIMEOUT)))}</SessionTimeout>"
            f"<OnUnauthenticatedRequest>{_esc(str(oc.get('OnUnauthenticatedRequest','authenticate')))}</OnUnauthenticatedRequest>"
            f"</AuthenticateOidcConfig>"
        )
    if "FixedResponseConfig" in a:
        frc = a["FixedResponseConfig"]
        inner += (
            f"<FixedResponseConfig>"
            f"<StatusCode>{_esc(str(frc.get('StatusCode','200')))}</StatusCode>"
            f"<ContentType>{_esc(str(frc.get('ContentType','text/plain')))}</ContentType>"
            f"<MessageBody>{_esc(str(frc.get('MessageBody','')))}</MessageBody>"
            f"</FixedResponseConfig>"
        )
    inner += _members_xml(a, "Action", ("ForwardConfig", "AuthenticateCognitoConfig"))
    return f"<member>{inner}</member>"


# Security policy for HTTPS/TLS listeners created without one: the AWS docs
# name ELBSecurityPolicy-2016-08 as the default for listeners created through
# the API, CLI or CloudFormation (the console uses a newer one).
_DEFAULT_SSL_POLICY = "ELBSecurityPolicy-2016-08"
_SECURE_PROTOCOLS = ("HTTPS", "TLS")


def _listener_xml(l):
    acts = "".join(_action_xml(a) for a in l.get("DefaultActions", []))
    certs = "".join(
        f"<member><CertificateArn>{_esc(arn)}</CertificateArn></member>"
        for arn in l.get("Certificates", [])
    )
    certs_xml = f"<Certificates>{certs}</Certificates>" if certs else ""
    policy_xml = f"<SslPolicy>{_esc(l['SslPolicy'])}</SslPolicy>" if l.get("SslPolicy") else ""
    # Member order follows the botocore Listener shape.
    return (
        f"<member>"
        f"<ListenerArn>{_esc(str(l['ListenerArn']))}</ListenerArn>"
        f"<LoadBalancerArn>{_esc(str(l['LoadBalancerArn']))}</LoadBalancerArn>"
        f"<Port>{_esc(str(l.get('Port',80)))}</Port>"
        f"<Protocol>{_esc(str(l.get('Protocol','HTTP')))}</Protocol>"
        f"{certs_xml}{policy_xml}"
        f"<DefaultActions>{acts}</DefaultActions>"
        f"{_members_xml(l, 'Listener', ('AlpnPolicy', 'MutualAuthentication'))}"
        f"</member>"
    )


def _parse_certificate_arns(params, prefix="Certificates"):
    arns, i = [], 1
    while _p(params, f"{prefix}.member.{i}.CertificateArn"):
        arns.append(_p(params, f"{prefix}.member.{i}.CertificateArn"))
        i += 1
    return arns


def _default_certificate(params):
    """The listener's default certificate from ``Certificates``, which takes
    exactly one entry. Returns ``(arns, error)``."""
    certs = _parse_certificate_arns(params)
    if len(certs) > 1:
        return None, _error(
            "TooManyCertificates",
            f"Up to '1' certificate ARNs can be specified, but '{len(certs)}' were specified")
    return certs, None


def _apply_tls_settings(listener, certs, policy):
    """Store ``SslPolicy`` and the default certificate on an HTTPS/TLS
    listener, defaulting the policy when none is set. Any other protocol keeps
    no TLS settings, so a listener moved to HTTP/TCP loses them."""
    if listener.get("Protocol") not in _SECURE_PROTOCOLS:
        listener.pop("SslPolicy", None)
        listener.pop("Certificates", None)
        return
    if certs:
        listener["Certificates"] = certs
    if policy:
        listener["SslPolicy"] = policy
    listener.setdefault("SslPolicy", _DEFAULT_SSL_POLICY)


def _condition_xml(c):
    """Render a condition the way AWS does: the flat Values list *and*, for the
    fields that have one, the typed config carrying the same values.

    A client that reads only the typed config — the Terraform provider does, for
    path_pattern and host_header — sees an empty condition otherwise, and plans a
    change on every run to put the values back.
    """
    values = c.get("Values", [])
    members = "".join(f"<member>{_esc(str(v))}</member>" for v in values)
    xml = f"<member><Field>{_esc(str(c['Field']))}</Field><Values>{members}</Values>"
    config_key = _CONDITION_VALUE_KEYS.get(c.get("Field"))
    if config_key:
        xml += f"<{config_key}><Values>{members}</Values></{config_key}>"
    header = c.get("HttpHeaderConfig")
    if header:
        header_values = "".join(f"<member>{_esc(v)}</member>" for v in header.get("Values", []))
        xml += (f"<HttpHeaderConfig><HttpHeaderName>{_esc(header.get('HttpHeaderName', ''))}</HttpHeaderName>"
                f"<Values>{header_values}</Values></HttpHeaderConfig>")
    return xml + "</member>"


# Rule transforms, stored and returned in the RuleTransform shape. The data
# plane applies url-rewrite to the URL a forward action sends, and does not
# apply host-header-rewrite. Codes, messages and check order are as captured
# against AWS in us-east-1.
_TRANSFORM_CONFIG_KEYS = {
    "url-rewrite": "UrlRewriteConfig",
    "host-header-rewrite": "HostHeaderRewriteConfig",
}
_REWRITE_MAX_LEN = 1024
# Members in the order AWS lists their "validation error detected" messages.
_TRANSFORM_MODEL_CONFIGS = (("HostHeaderRewriteConfig", "hostHeaderRewriteConfig"),
                            ("UrlRewriteConfig", "urlRewriteConfig"))
# Groups AWS refuses that Python's re accepts: lookarounds, atomic groups,
# comments, conditionals and named backreferences.
_REGEX_REFUSED_GROUPS = ("(?=", "(?!", "(?<=", "(?<!", "(?>", "(?#", "(?(", "(?P=", "(?|")


def _parse_transforms(params, prefix="Transforms"):
    """Read Transforms.member.N from Query params into
    [{"Type", "UrlRewriteConfig"|"HostHeaderRewriteConfig": {"Rewrites": [{"Regex", "Replace"}]}}].
    Returns None when the request carries no Transforms, and [] for an empty
    list (a blank ``Transforms=``). An absent Type, Regex or Replace is None,
    and a config is present when any of its keys is, even a blank ``Rewrites=``."""
    members = {}
    head = re.compile(rf"^{re.escape(prefix)}\.member\.(\d+)\.(.+)$")
    for key in params:
        m = head.match(key)
        if m:
            members.setdefault(int(m.group(1)), {})[m.group(2)] = _p(params, key)
    if not members:
        return [] if prefix in params else None
    transforms = []
    for i in sorted(members):
        fields = members[i]
        transform = {"Type": fields.get("Type")}
        for config in _TRANSFORM_CONFIG_KEYS.values():
            rewrites = {}
            # A rewrite member exists when any of its keys does, even one AWS ignores.
            rw = re.compile(rf"^{config}\.Rewrites\.member\.(\d+)\.(.+)$")
            for field, value in fields.items():
                m = rw.match(field)
                if m:
                    rewrites.setdefault(int(m.group(1)), {})[m.group(2)] = value
            if rewrites or any(f.startswith(f"{config}.") for f in fields):
                transform[config] = {"Rewrites": [
                    {"Regex": rewrites[j].get("Regex"), "Replace": rewrites[j].get("Replace")}
                    for j in sorted(rewrites)
                ]}
        transforms.append(transform)
    return transforms


def _transforms_model_error(transforms):
    """The request-model check AWS runs before anything else: Type is set and
    in the enum, and every rewrite has a Regex and a Replace. AWS lists at
    most ten problems."""
    errors = []
    for i, transform in enumerate(transforms, 1):
        member = f"transforms.{i}.member"
        for config, path in _TRANSFORM_MODEL_CONFIGS:
            for j, rewrite in enumerate((transform.get(config) or {}).get("Rewrites", []), 1):
                for field in ("Regex", "Replace"):
                    if rewrite.get(field) is None:
                        errors.append(f"Value null at '{member}.{path}.rewrites.{j}.member.{field.lower()}' "
                                      "failed to satisfy constraint: Member must not be null")
        t_type = transform.get("Type")
        if t_type is None:
            errors.append(f"Value null at '{member}.type' failed to satisfy constraint: Member must not be null")
        elif t_type not in _TRANSFORM_CONFIG_KEYS:
            errors.append(f"Value '{t_type}' at '{member}.type' failed to satisfy constraint: "
                          "Member must satisfy enum value set: [url-rewrite, host-header-rewrite]")
    if not errors:
        return None
    errors = errors[:10]
    return (f"{len(errors)} validation error{'s' if len(errors) > 1 else ''} detected: "
            + "; ".join(errors))


def _regex_invalid(regex):
    """Whether AWS refuses a rewrite Regex as invalid. Python's re checks the
    syntax once the AWS spellings it lacks are rewritten: (?<name>...),
    \\x{41}, \\z, (?R) and the inline flags i, m, s, x, u and U anywhere. AWS
    refuses whitespace, backreferences, \\Z and a "{" that opens no {n} or
    {n,m}, and accepts stacked quantifiers such as a** or a{2}{3}."""
    if any(ch.isspace() for ch in regex):
        return True
    out, i, n, class_start = [], 0, len(regex), None
    while i < n:
        c = regex[i]
        if c == "\\":
            e = regex[i + 1:i + 2]
            if not e or e in "0123456789kZ":
                return True
            m = re.match(r"\{([0-9A-Fa-f]{1,8})\}", regex[i + 2:]) if e == "x" else None
            if m:
                out.append(f"\\U{int(m.group(1), 16):08x}")
                i += 2 + len(m.group(0))
                continue
            out.append("\\Z" if e == "z" and class_start is None else regex[i:i + 2])
            i += 2
            continue
        if class_start is not None:
            # A "]" right after "[" or "[^" is a literal; "[:alpha:]" is a POSIX class.
            posix = re.match(r"\[:\^?[A-Za-z]*:\]", regex[i:]) if c == "[" else None
            if posix:
                out.append(posix.group(0))
                i += len(posix.group(0))
                continue
            if c == "]" and i > class_start + 1 and not (i == class_start + 2 and regex[class_start + 1] == "^"):
                class_start = None
            out.append(c)
            i += 1
            continue
        if c == "[":
            class_start = i
        elif regex.startswith(_REGEX_REFUSED_GROUPS, i):
            return True
        elif regex.startswith("(?R)", i):
            i += 4
            continue
        elif regex.startswith("(?<", i):
            out.append("(?P<")
            i += 3
            continue
        elif c == "(" and (m := re.match(r"\(\?([a-zA-Z-]*)([:)])", regex[i:])):
            # The flags AWS accepted; it refused Q, z, q, a, L, n, J and an empty (?).
            if m.group(2) == ")" and not m.group(1) or set(m.group(1)) - set("imsxuU-"):
                return True
            out.append("(?:" if m.group(2) == ":" else "")
            i += len(m.group(0))
            continue
        elif c == "{" and not re.match(r"\{\d+(?:,\d*)?\}", regex[i:]):
            return True
        out.append(c)
        i += 1
    if class_start is not None:
        return True
    # AWS accepts a quantifier stacked on another (a**, a{2}{3}); re refuses it,
    # so drop each one re points at and look for any other error.
    pattern = "".join(out)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        while True:
            try:
                re.compile(pattern)
                return False
            except re.error as exc:
                if exc.msg != "multiple repeat" or exc.pos is None:
                    return True
                stacked = re.match(r"\{\d+(?:,\d*)?\}|[*+?]", pattern[exc.pos:])
                if not stacked:
                    return True
                pattern = pattern[:exc.pos] + pattern[exc.pos + len(stacked.group(0)):]


_FLAGS_PY = set("imsx")
_POSIX_CLASSES = {
    "alpha": "a-zA-Z", "digit": "0-9", "alnum": "a-zA-Z0-9", "upper": "A-Z", "lower": "a-z",
    "space": " \\t\\n\\r\\f\\v", "blank": " \\t", "xdigit": "0-9A-Fa-f", "word": "\\w",
    "punct": "!-/:-@\\[-`{-~", "cntrl": "\\x00-\\x1f\\x7f", "print": " -~", "graph": "!-~",
}


def _ungreedy_after(flags, ungreedy):
    """Whether quantifiers are lazy by default once the inline flags are applied."""
    on, _, off = flags.partition("-")
    return False if "U" in off else True if "U" in on else ungreedy


def _python_class(body, negated, outer_negated):
    """A bracket expression whose POSIX classes may be negated, as Python's re can write it."""
    if not negated:
        return f"[{'^' if outer_negated else ''}{body}]"
    if not outer_negated:
        return "(?:" + "|".join(([f"[{body}]"] if body else []) + [f"[^{cls}]" for cls in negated]) + ")"
    # Outside every member: outside the listed characters and inside each negated class.
    return ("(?:" + (f"(?![{body}])" if body else "") + "".join(f"(?=[{cls}])" for cls in negated[:-1])
            + f"[{negated[-1]}])")


def _python_regex(regex):
    """The rewrite Regex in Python's re syntax, keeping its meaning, or None if re has no equivalent."""
    out, i, n = [], 0, len(regex)
    groups = []
    # Inline flags open a scoped group that closes at the end of their group and around each "|".
    scopes = [[]]
    atom = None
    quantified = False
    ungreedy, ungreedy_stack = False, []
    while i < n:
        c = regex[i]
        start = len(out)
        if c == "\\":
            e = regex[i + 1:i + 2]
            m = re.match(r"\{([0-9A-Fa-f]{1,8})\}", regex[i + 2:]) if e == "x" else None
            if m:
                out.append(f"\\U{int(m.group(1), 16):08x}")
                i += 2 + len(m.group(0))
            else:
                out.append("\\Z" if e == "z" else regex[i:i + 2])
                i += 2
            atom, quantified = start, False
            continue
        if c == "[":
            j, body, negated = i + 1, [], []
            outer_negated = regex[j:j + 1] == "^"
            j += outer_negated
            if regex[j:j + 1] == "]":
                body.append("\\]")
                j += 1
            while j < n and regex[j] != "]":
                posix = re.match(r"\[:(\^?)([A-Za-z]*):\]", regex[j:])
                if posix:
                    if posix.group(2) not in _POSIX_CLASSES:
                        return None
                    (negated if posix.group(1) else body).append(_POSIX_CLASSES[posix.group(2)])
                    j += len(posix.group(0))
                elif regex[j] == "\\":
                    body.append(regex[j:j + 2])
                    j += 2
                else:
                    body.append("\\[" if regex[j] == "[" else regex[j])
                    j += 1
            out.append(_python_class("".join(body), negated, outer_negated))
            i = j + 1
            atom, quantified = start, False
            continue
        if regex.startswith("(?R)", i):
            return None
        m = re.match(r"\(\?([a-zA-Z-]*)\)", regex[i:])
        if m:
            flags = m.group(1)
            ungreedy = _ungreedy_after(flags, ungreedy)
            on, _, off = flags.partition("-")
            on, off = "".join(f for f in on if f in _FLAGS_PY), "".join(f for f in off if f in _FLAGS_PY)
            scope = f"(?{on}{'-' + off if off else ''}:" if on or off else "(?:"
            out.append(scope)
            scopes[-1].append(scope)
            i += len(m.group(0))
            atom, quantified = None, False
            continue
        m = re.match(r"\(\?([a-zA-Z-]*):", regex[i:])
        if c == "(":
            ungreedy_stack.append(ungreedy)
            if m:
                ungreedy = _ungreedy_after(m.group(1), ungreedy)
                on, _, off = m.group(1).partition("-")
                on, off = "".join(f for f in on if f in _FLAGS_PY), "".join(f for f in off if f in _FLAGS_PY)
                out.append(f"(?{on}{'-' + off if off else ''}:")
                i += len(m.group(0))
            elif regex.startswith("(?<", i) and not regex.startswith(("(?<=", "(?<!"), i):
                out.append("(?P<")
                i += 3
            else:
                out.append("(")
                i += 1
            groups.append(start)
            scopes.append([])
            atom, quantified = None, False
            continue
        if c == ")":
            ungreedy = ungreedy_stack.pop() if ungreedy_stack else ungreedy
            out.append(")" * len(scopes.pop()))
            out.append(")")
            i += 1
            atom, quantified = (groups.pop() if groups else None), False
            continue
        if c == "|":
            open_scopes = scopes[-1]
            out.append(")" * len(open_scopes) + "|" + "".join(open_scopes))
            i += 1
            atom, quantified = None, False
            continue
        q = re.match(r"\{\d+(?:,\d*)?\}|[*+?]", regex[i:])
        if q and quantified in ("bare", "inverted") and c in "?+":
            # A ? or + right after a quantifier makes it lazy or possessive; under (?U) a ? makes it greedy.
            if quantified == "inverted":
                out.pop()
            if not (quantified == "inverted" and c == "?"):
                out.append(c)
            i += 1
            quantified = "modified"
            continue
        if q:
            if quantified and atom is not None:
                # A quantifier on a quantified atom repeats the whole of it: a** is (?:a*)*.
                out.insert(atom, "(?:")
                out.append(")")
            out.append(q.group(0))
            i += len(q.group(0))
            quantified = "bare"
            if ungreedy:
                out.append("?")
                quantified = "inverted"
            continue
        out.append(c)
        i += 1
        atom, quantified = start, False
    out.append(")" * len(scopes[0]))
    return "".join(out)


def _transforms_problem(transforms):
    """Why AWS refuses a list of transforms that passed the model check, or None."""
    types = [t["Type"] for t in transforms]
    if len(set(types)) != len(types):
        return "A rule can only have one transform of each type"
    for transform in transforms:
        t_type = transform["Type"]
        config = _TRANSFORM_CONFIG_KEYS[t_type]
        if config not in transform:
            return f"For transforms of type '{t_type}', you must specify the following field(s): '{config}'"
        other = [c for c in _TRANSFORM_CONFIG_KEYS.values() if c != config and c in transform]
        if other:
            return f"A transform of type '{t_type}' does not support the following field(s): '{other[0]}'"
        rewrites = transform[config]["Rewrites"]
        if len(rewrites) != 1:
            return "Rule transforms must have exactly one Rewrite"
        regex, replace = rewrites[0]["Regex"], rewrites[0]["Replace"]
        if len(replace) > _REWRITE_MAX_LEN:
            return "A transform rewrite Replace value must be between 0 and 1024 characters in length"
        if not all("!" <= ch <= "~" for ch in replace):
            return ("A transform rewrite Replace value may only consist of non-whitespace "
                    "printable ASCII characters")
        if not regex or len(regex) > _REWRITE_MAX_LEN:
            return "A transform rewrite Regex value must be between 1 and 1024 characters in length"
        if not regex.isascii():
            return ("Transform rewrite regex values can not be empty, and can only contain "
                    "non-whitespace ASCII 128 characters")
        if _regex_invalid(regex):
            return "One or more provided transform rewrite Regex values are invalid"
    return None


def _transform_xml(t):
    inner = ""
    for config in _TRANSFORM_CONFIG_KEYS.values():
        if config in t:
            rewrites = "".join(
                f"<member><Regex>{_esc(r.get('Regex', ''))}</Regex>"
                f"<Replace>{_esc(r.get('Replace', ''))}</Replace></member>"
                for r in t[config].get("Rewrites", [])
            )
            inner += f"<{config}><Rewrites>{rewrites}</Rewrites></{config}>"
    return f"<member>{inner}<Type>{_esc(t['Type'])}</Type></member>"


def _rule_xml(r, with_transforms=True):
    conds = "".join(_condition_xml(c) for c in r.get("Conditions", []))
    acts = "".join(_action_xml(a) for a in r.get("Actions", []))
    # SetRulePriorities' rules carry no Transforms element on AWS.
    transforms = ("<Transforms>" + "".join(_transform_xml(t) for t in r.get("Transforms", []))
                  + "</Transforms>") if with_transforms else ""
    return (
        f"<member>"
        f"<RuleArn>{_esc(str(r['RuleArn']))}</RuleArn>"
        f"<Priority>{_esc(str(r['Priority']))}</Priority>"
        f"<Conditions>{conds}</Conditions>"
        f"<Actions>{acts}</Actions>"
        f"<IsDefault>{str(r.get('IsDefault',False)).lower()}</IsDefault>"
        f"{transforms}"
        f"</member>"
    )

# ---------------------------------------------------------------------------
# Load Balancer handlers
# ---------------------------------------------------------------------------

def _create_lb(params):
    name = _p(params, "Name")
    if not name:
        return _error("ValidationError", "Name is required")
    for lb in _lbs.values():
        if lb["LoadBalancerName"] == name:
            return _error("DuplicateLoadBalancerName",
                          f"A load balancer with name '{name}' already exists.")
    lid = _short_id()
    lb_type = _p(params, "Type", "application")
    prefix = {"network": "net", "gateway": "gwy"}.get(lb_type, "app")
    arn = f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}:loadbalancer/{prefix}/{name}/{lid}"
    lb = {
        "LoadBalancerArn": arn,
        "LoadBalancerName": name,
        "DNSName": f"{name}-{lid[:8]}.{get_region()}.elb.amazonaws.com",
        "Scheme": _p(params, "Scheme", "internet-facing"),
        "VpcId": _p(params, "VpcId", "vpc-00000001"),
        "State": "active",
        "Type": lb_type,
        "Subnets": _parse_subnets(params),
        "SecurityGroups": _parse_member_list(params, "SecurityGroups"),
        "IpAddressType": _p(params, "IpAddressType", "ipv4"),
        "CreatedTime": _now_iso(),
    }
    prefix_nat = _p(params, "EnablePrefixForIpv6SourceNat") or ("off" if lb_type == "network" else "")
    if prefix_nat:
        lb["EnablePrefixForIpv6SourceNat"] = prefix_nat
    ipam_pools = _query_value(params, "IpamPools", _shape("IpamPools"))
    if ipam_pools:
        lb["IpamPools"] = ipam_pools
    _lbs[arn] = lb
    _tags[arn] = _parse_tags(params)
    if lb_type == "network":
        from ministack.services import ec2
        ec2.create_load_balancer_interfaces(f"ELB {prefix}/{name}/{lid}", lb["Subnets"], lb["SecurityGroups"])
    _lb_attrs[arn] = [
        {"Key": "access_logs.s3.enabled", "Value": "false"},
        {"Key": "deletion_protection.enabled", "Value": "false"},
        {"Key": "idle_timeout.timeout_seconds", "Value": "60"},
    ]
    return _xml(200, "CreateLoadBalancer", f"<LoadBalancers>{_lb_xml(lb)}</LoadBalancers>")


def _describe_lbs(params):
    arn_filter = _parse_member_list(params, "LoadBalancerArns")
    name_filter = _parse_member_list(params, "Names")
    results = list(_lbs.values())
    if arn_filter:
        results = [lb for lb in results if lb["LoadBalancerArn"] in arn_filter]
        if not results:
            return _error("LoadBalancerNotFound", "One or more load balancers not found", 400)
    if name_filter:
        # AWS validates the name before checking existence — evidence: real
        # AWS wire capture answered ValidationError for a name over 32
        # chars.
        for name in name_filter:
            if len(name) > 32:
                return _error(
                    "ValidationError",
                    f"The load balancer name '{name}' cannot be longer than '32' characters",
                    400,
                )
        results = [lb for lb in results if lb["LoadBalancerName"] in name_filter]
        if not results:
            return _error("LoadBalancerNotFound", "One or more load balancers not found", 400)
    results, next_xml = _page(params, results)
    return _xml(200, "DescribeLoadBalancers",
                f"<LoadBalancers>{''.join(_lb_xml(lb) for lb in results)}</LoadBalancers>{next_xml}")


def _delete_lb(params):
    arn = _p(params, "LoadBalancerArn")
    if _lbs.pop(arn, None):
        from ministack.services import ec2
        ec2.delete_load_balancer_interfaces("ELB " + arn.split(":loadbalancer/", 1)[1])
    _lb_attrs.pop(arn, None)
    _tags.pop(arn, None)
    # Deleting a load balancer also deletes its listeners, and with them their rules.
    for l_arn in [k for k, v in list(_listeners.items()) if v.get("LoadBalancerArn") == arn]:
        _listeners.pop(l_arn, None)
        _listener_attrs.pop(l_arn, None)
        _tags.pop(l_arn, None)
        for r_arn in [k for k, v in list(_rules.items()) if v.get("ListenerArn") == l_arn]:
            _rules.pop(r_arn, None)
            _tags.pop(r_arn, None)
    _sync_target_group_load_balancers(arn)
    return _empty("DeleteLoadBalancer")


def _describe_lb_attrs(params):
    arn = _p(params, "LoadBalancerArn")
    if arn not in _lbs:
        return _error("LoadBalancerNotFound", f"Load balancer '{arn}' not found.")
    return _xml(200, "DescribeLoadBalancerAttributes",
                f"<Attributes>{_attrs_xml(_lb_attrs.get(arn,[]))}</Attributes>")


def _modify_lb_attrs(params):
    arn = _p(params, "LoadBalancerArn")
    if arn not in _lbs:
        return _error("LoadBalancerNotFound", f"Load balancer '{arn}' not found.")
    attrs = _lb_attrs.setdefault(arn, [])
    idx = {a["Key"]: i for i, a in enumerate(attrs)}
    i = 1
    while True:
        key = _p(params, f"Attributes.member.{i}.Key")
        if not key:
            break
        val = _p(params, f"Attributes.member.{i}.Value")
        if key in idx:
            attrs[idx[key]]["Value"] = val
        else:
            attrs.append({"Key": key, "Value": val})
            idx[key] = len(attrs) - 1
        i += 1
    return _xml(200, "ModifyLoadBalancerAttributes",
                f"<Attributes>{_attrs_xml(attrs)}</Attributes>")



# ---------------------------------------------------------------------------
# Target Group handlers
# ---------------------------------------------------------------------------

def _create_tg(params):
    name = _p(params, "Name")
    if not name:
        return _error("ValidationError", "Name is required")
    for tg in _tgs.values():
        if tg["TargetGroupName"] == name:
            return _error("DuplicateTargetGroupName",
                          f"A target group with name '{name}' already exists.")
    tid = _short_id()
    arn = f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}:targetgroup/{name}/{tid}"
    protocol = _p(params, "Protocol", "HTTP")
    target_type = _p(params, "TargetType", "instance")
    tg = {
        "TargetGroupArn": arn,
        "TargetGroupName": name,
        "Protocol": protocol,
        "Port": int(_p(params, "Port", "80") or 80),
        "VpcId": _p(params, "VpcId", ""),
        "HealthCheckPort": _p(params, "HealthCheckPort", "80" if protocol == "GENEVE" else "traffic-port"),
        "LoadBalancerArns": [],
        "TargetType": target_type,
        "IpAddressType": _p(params, "IpAddressType", "ipv4"),
    }
    if protocol in ("HTTP", "HTTPS") and target_type != "lambda":
        tg["ProtocolVersion"] = _p(params, "ProtocolVersion", "HTTP1")
    if _p(params, "TargetControlPort"):
        tg["TargetControlPort"] = int(_p(params, "TargetControlPort"))
    _apply_health_check(tg, params, _health_check_defaults(protocol, target_type, tg.get("ProtocolVersion")))
    _tgs[arn] = tg
    _targets[arn] = []
    _tags[arn] = _parse_tags(params)
    _tg_attrs[arn] = [
        {"Key": "deregistration_delay.timeout_seconds", "Value": "300"},
        {"Key": "stickiness.enabled", "Value": "false"},
        {"Key": "stickiness.type", "Value": "lb_cookie"},
    ]
    return _xml(200, "CreateTargetGroup", f"<TargetGroups>{_tg_xml(tg)}</TargetGroups>")


def _health_check_defaults(protocol, target_type, protocol_version):
    """The health check a target group gets for each member not sent (CreateTargetGroup docs)."""
    if target_type == "lambda":
        return {"HealthCheckProtocol": "HTTP", "HealthCheckEnabled": False, "HealthCheckIntervalSeconds": 35,
                "HealthCheckTimeoutSeconds": 30, "HealthyThresholdCount": 5, "UnhealthyThresholdCount": 5}
    alb = protocol in ("HTTP", "HTTPS")
    return {
        "HealthCheckProtocol": "HTTP" if alb else "TCP",
        "HealthCheckEnabled": True,
        "HealthCheckIntervalSeconds": 10 if protocol == "GENEVE" else 30,
        "HealthCheckTimeoutSeconds": {"HTTP": 6, "GENEVE": 5}.get(protocol, 10),
        "HealthyThresholdCount": 5,
        "UnhealthyThresholdCount": 2,
        "HealthCheckPath": "/AWS.ALB/healthcheck" if protocol_version == "GRPC" else "/",
        "Matcher": ({"GrpcCode": "12"} if protocol_version == "GRPC"
                    else {"HttpCode": "200" if alb else "200-399"}),
    }


def _apply_health_check(tg, params, defaults=None):
    """Store the health check members sent, and the defaults for the rest on create."""
    for field, cast in (("HealthCheckProtocol", str), ("HealthCheckPath", str),
                        ("HealthCheckEnabled", lambda v: v.lower() == "true"),
                        ("HealthCheckIntervalSeconds", int), ("HealthCheckTimeoutSeconds", int),
                        ("HealthyThresholdCount", int), ("UnhealthyThresholdCount", int)):
        v = _p(params, field)
        if v:
            tg[field] = cast(v)
    if _p(params, "HealthCheckPort"):
        tg["HealthCheckPort"] = _p(params, "HealthCheckPort")
    matcher = _query_value(params, "Matcher", _shape("Matcher"))
    if matcher:
        tg["Matcher"] = {**(tg.get("Matcher") or {}), **matcher}
    for field, value in (defaults or {}).items():
        if field in ("HealthCheckPath", "Matcher") and tg.get("HealthCheckProtocol") not in ("HTTP", "HTTPS"):
            continue
        tg.setdefault(field, value)


def _describe_tgs(params):
    arn_filter = _parse_member_list(params, "TargetGroupArns")
    name_filter = _parse_member_list(params, "Names")
    lb_arn = _p(params, "LoadBalancerArn")
    results = list(_tgs.values())
    if arn_filter:
        results = [tg for tg in results if tg["TargetGroupArn"] in arn_filter]
        if not results:
            return _error("TargetGroupNotFound", "One or more target groups not found", 400)
    if name_filter:
        results = [tg for tg in results if tg["TargetGroupName"] in name_filter]
    if lb_arn:
        results = [tg for tg in results if lb_arn in tg.get("LoadBalancerArns", [])]
    results, next_xml = _page(params, results)
    return _xml(200, "DescribeTargetGroups",
                f"<TargetGroups>{''.join(_tg_xml(tg) for tg in results)}</TargetGroups>{next_xml}")


def _modify_tg(params):
    arn = _p(params, "TargetGroupArn")
    tg = _tgs.get(arn)
    if not tg:
        return _error("TargetGroupNotFound", f"Target group '{arn}' not found.")
    _apply_health_check(tg, params)
    return _xml(200, "ModifyTargetGroup", f"<TargetGroups>{_tg_xml(tg)}</TargetGroups>")


def _delete_tg(params):
    arn = _p(params, "TargetGroupArn")
    if arn not in _tgs:
        return _error("TargetGroupNotFound", f"Target group '{arn}' not found", 400)
    _tgs.pop(arn, None)
    _targets.pop(arn, None)
    _tg_attrs.pop(arn, None)
    _tags.pop(arn, None)
    return _empty("DeleteTargetGroup")


def _describe_tg_attrs(params):
    arn = _p(params, "TargetGroupArn")
    if arn not in _tgs:
        return _error("TargetGroupNotFound", f"Target group '{arn}' not found.")
    return _xml(200, "DescribeTargetGroupAttributes",
                f"<Attributes>{_attrs_xml(_tg_attrs.get(arn,[]))}</Attributes>")


def _modify_tg_attrs(params):
    arn = _p(params, "TargetGroupArn")
    if arn not in _tgs:
        return _error("TargetGroupNotFound", f"Target group '{arn}' not found.")
    attrs = _tg_attrs.setdefault(arn, [])
    idx = {a["Key"]: i for i, a in enumerate(attrs)}
    i = 1
    while True:
        key = _p(params, f"Attributes.member.{i}.Key")
        if not key:
            break
        val = _p(params, f"Attributes.member.{i}.Value")
        if key in idx:
            attrs[idx[key]]["Value"] = val
        else:
            attrs.append({"Key": key, "Value": val})
            idx[key] = len(attrs) - 1
        i += 1
    return _xml(200, "ModifyTargetGroupAttributes",
                f"<Attributes>{_attrs_xml(attrs)}</Attributes>")


# ---------------------------------------------------------------------------
# Listener handlers
# ---------------------------------------------------------------------------

def _create_listener(params):
    lb_arn = _p(params, "LoadBalancerArn")
    if lb_arn not in _lbs:
        return _error("LoadBalancerNotFound", f"Load balancer '{lb_arn}' not found.")
    certs, err = _default_certificate(params)
    if err:
        return err
    lid = _short_id()
    lb = _lbs[lb_arn]
    lb_name = lb["LoadBalancerName"]
    lb_id = _load_balancer_id_from_arn(lb_arn)
    l_arn = (f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}"
             f":listener/{_lb_type_segment(lb_arn)}/{lb_name}/{lb_id}/{lid}")
    actions = _parse_actions(params, "DefaultActions")
    err = _cognito_action_error(actions, _p(params, "Protocol", "HTTP"))
    if err:
        return err
    members = _listener_members(params)
    err = _mutual_authentication_error(members.get("MutualAuthentication"), _p(params, "Protocol", "HTTP"))
    if err:
        return err
    for action in actions:
        for tg_arn in _action_target_groups(action):
            if tg_arn in _tgs and lb_arn not in _tgs[tg_arn]["LoadBalancerArns"]:
                _tgs[tg_arn]["LoadBalancerArns"].append(lb_arn)
    listener = {
        "ListenerArn": l_arn,
        "LoadBalancerArn": lb_arn,
        "Port": int(_p(params, "Port", "80") or 80),
        "Protocol": _p(params, "Protocol", "HTTP"),
        "DefaultActions": actions,
        **members,
    }
    _apply_tls_settings(listener, certs, _p(params, "SslPolicy"))
    _listeners[l_arn] = listener
    _listener_attrs[l_arn] = [
        {"Key": "routing.http.response.server.enabled", "Value": "true"},
    ]
    _tags[l_arn] = _parse_tags(params)
    # auto-create default rule
    rule_id = _short_id()
    rule_arn = (f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}"
                f":listener-rule/{_lb_type_segment(lb_arn)}/{lb_name}/{lb_id}/{lid}/{rule_id}")
    _rules[rule_arn] = {
        "RuleArn": rule_arn, "ListenerArn": l_arn,
        "Priority": "default", "Conditions": [],
        "Actions": actions, "IsDefault": True,
    }
    return _xml(200, "CreateListener", f"<Listeners>{_listener_xml(listener)}</Listeners>")


def _listener_members(params):
    shape = _shape("Listener")
    out = {}
    for member in ("AlpnPolicy", "MutualAuthentication"):
        value = _query_value(params, member, shape.members[member])
        if value is not None:
            out[member] = value
    if "MutualAuthentication" in out:
        mutual = out["MutualAuthentication"]
        mutual.setdefault("Mode", "off")
        if mutual["Mode"] == "verify":
            # DescribeListeners on AWS reports these for a verify listener (us-west-2, 2026-12-17).
            mutual.setdefault("IgnoreClientCertificateExpiry", False)
            mutual["TrustStoreAssociationStatus"] = "active"
            mutual.setdefault("AdvertiseTrustStoreCaNames", "off")
    return out


def _mutual_authentication_error(mutual, protocol):
    """The listener errors AWS returns for a MutualAuthentication it can't apply (us-west-2, 2026-12-17)."""
    if not mutual:
        return None
    mode, store = mutual.get("Mode"), mutual.get("TrustStoreArn")
    if mode in ("verify", "passthrough") and (protocol or "HTTP").upper() != "HTTPS":
        return _error("ValidationError", "Mutual Authentication cannot be set for non secure listeners")
    if mode == "off" and store:
        return _error("ValidationError", "Mutual Authentication mode off does not support trust store arn")
    if mode == "verify" and not store:
        return _error("ValidationError", "Mutual Authentication mode verify requires a trust store arn")
    if mode == "passthrough" and store:
        return _error("ValidationError", "Mutual Authentication mode passthrough does not support trust store arn")
    if mode == "verify" and store not in _trust_stores:
        return _error("TrustStoreNotFound", f"Trust store '{store}' not found")
    return None


def _describe_listeners(params):
    lb_arn = _p(params, "LoadBalancerArn")
    arn_filter = _parse_member_list(params, "ListenerArns")
    results = list(_listeners.values())
    if lb_arn:
        results = [l for l in results if l["LoadBalancerArn"] == lb_arn]
    if arn_filter:
        results = [l for l in results if l["ListenerArn"] in arn_filter]
    results, next_xml = _page(params, results)
    return _xml(200, "DescribeListeners",
                f"<Listeners>{''.join(_listener_xml(_described_listener(l)) for l in results)}</Listeners>{next_xml}")


def _described_listener(listener):
    """DescribeListeners reports Mode off for an HTTPS listener created without MutualAuthentication."""
    if listener.get("Protocol") == "HTTPS" and not listener.get("MutualAuthentication"):
        return {**listener, "MutualAuthentication": {"Mode": "off"}}
    return listener


def _modify_listener(params):
    arn = _p(params, "ListenerArn")
    listener = _listeners.get(arn)
    if not listener:
        return _error("ListenerNotFound", f"Listener '{arn}' not found.")
    certs, err = _default_certificate(params)
    if err:
        return err
    actions = _parse_actions(params, "DefaultActions")
    protocol = _p(params, "Protocol")
    err = _cognito_action_error(actions, protocol or listener.get("Protocol"))
    if (err is None and protocol and not actions and protocol.upper() != "HTTPS"
            and any((a.get("Type") or "").lower() == "authenticate-cognito" for a in listener.get("DefaultActions", []))):
        err = _cognito_action_error([{"Type": "authenticate-cognito"}], protocol)
    if err:
        return err
    members = _listener_members(params)
    err = _mutual_authentication_error(members.get("MutualAuthentication"), protocol or listener.get("Protocol"))
    if err:
        return err
    port = _p(params, "Port")
    if port:
        listener["Port"] = int(port)
    if protocol:
        listener["Protocol"] = protocol
    _apply_tls_settings(listener, certs, _p(params, "SslPolicy"))
    listener.update(members)
    if actions:
        listener["DefaultActions"] = actions
        # CreateListener snapshots the default actions into an auto-created
        # default rule, and the data plane reads the rule, not the listener.
        # Updating only the listener leaves the old actions serving traffic —
        # ModifyListener would appear to succeed and change nothing.
        for rule in _rules.values():
            if rule.get("ListenerArn") == arn and rule.get("IsDefault"):
                rule["Actions"] = actions
        _sync_target_group_load_balancers(listener["LoadBalancerArn"])
    return _xml(200, "ModifyListener", f"<Listeners>{_listener_xml(listener)}</Listeners>")


def _delete_listener(params):
    arn = _p(params, "ListenerArn")
    if arn not in _listeners:
        return _error("ListenerNotFound", f"Listener '{arn}' not found", 400)
    listener = _listeners.pop(arn, None)
    _listener_attrs.pop(arn, None)
    _tags.pop(arn, None)
    for rarn in [k for k, v in list(_rules.items()) if v.get("ListenerArn") == arn]:
        _rules.pop(rarn, None)
    _sync_target_group_load_balancers(listener["LoadBalancerArn"])
    return _empty("DeleteListener")


def _listener_certificate_members(entries):
    return "".join(
        f"<member><CertificateArn>{_esc(arn)}</CertificateArn><IsDefault>{'true' if default else 'false'}</IsDefault></member>"
        for arn, default in entries
    )


def _add_listener_certificates(params):
    arn = _p(params, "ListenerArn")
    listener = _listeners.get(arn)
    if not listener:
        return _error("ListenerNotFound", f"Listener '{arn}' not found.")
    certs = _parse_certificate_arns(params)
    if len(certs) > 1:
        return _error("ValidationError",
                      f"Up to '1' certificate ARNs can be specified, but '{len(certs)}' were specified")
    from ministack.services import acm

    for cert in certs:
        if cert not in acm._certificates:
            return _error("CertificateNotFound", f"Certificate '{cert}' not found")
    extra = listener.setdefault("ExtraCertificates", [])
    for cert in certs:
        if cert not in extra and cert not in listener.get("Certificates", []):
            extra.append(cert)
    members = _listener_certificate_members((cert, False) for cert in certs)
    return _xml(200, "AddListenerCertificates", f"<Certificates>{members}</Certificates>")


def _describe_listener_certificates(params):
    arn = _p(params, "ListenerArn")
    listener = _listeners.get(arn)
    if not listener:
        return _error("ListenerNotFound", f"Listener '{arn}' not found.")
    # Added certificates first, in the order added, then the default one.
    entries = [(cert, False) for cert in listener.get("ExtraCertificates", [])]
    entries += [(cert, True) for cert in listener.get("Certificates", [])]
    entries, next_xml = _page(params, entries)
    return _xml(200, "DescribeListenerCertificates",
                f"<Certificates>{_listener_certificate_members(entries)}</Certificates>{next_xml}")


def _remove_listener_certificates(params):
    arn = _p(params, "ListenerArn")
    listener = _listeners.get(arn)
    if not listener:
        return _error("ListenerNotFound", f"Listener '{arn}' not found.")
    removed = set(_parse_certificate_arns(params))
    if listener.get("ExtraCertificates"):
        listener["ExtraCertificates"] = [c for c in listener["ExtraCertificates"] if c not in removed]
    return _empty("RemoveListenerCertificates")


def _describe_listener_attrs(params):
    arn = _p(params, "ListenerArn")
    if arn not in _listeners:
        return _error("ListenerNotFound", f"Listener '{arn}' not found.")
    attrs = _listener_attrs.get(arn, [])
    return _xml(200, "DescribeListenerAttributes",
                f"<Attributes>{_attrs_xml(attrs)}</Attributes>")


def _modify_listener_attrs(params):
    arn = _p(params, "ListenerArn")
    if arn not in _listeners:
        return _error("ListenerNotFound", f"Listener '{arn}' not found.")
    attrs = _listener_attrs.setdefault(arn, [])
    idx = {a["Key"]: i for i, a in enumerate(attrs)}
    i = 1
    while True:
        key = _p(params, f"Attributes.member.{i}.Key")
        if not key:
            break
        val = _p(params, f"Attributes.member.{i}.Value")
        if key in idx:
            attrs[idx[key]]["Value"] = val
        else:
            attrs.append({"Key": key, "Value": val})
            idx[key] = len(attrs) - 1
        i += 1
    return _xml(200, "ModifyListenerAttributes",
                f"<Attributes>{_attrs_xml(attrs)}</Attributes>")


# ---------------------------------------------------------------------------
# Rule handlers
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Trust stores: the CA bundle a verify listener checks client certificates
# against. Names, messages and statuses are as AWS answered (us-west-2,
# 2026-12-17).
# ---------------------------------------------------------------------------

_TRUST_STORE_NAME_RE = re.compile(r"^([a-zA-Z0-9]+-)*[a-zA-Z0-9]+$")
_PEM_CERTIFICATE_RE = re.compile(
    r"-----BEGIN CERTIFICATE-----\s+([A-Za-z0-9+/=\s]+?)\s*-----END CERTIFICATE-----")


def _bundle_certificate_count(pem):
    """How many certificates a PEM bundle holds; blank lines between them are allowed, as on AWS."""
    count = 0
    for block in _PEM_CERTIFICATE_RE.findall(pem):
        try:
            base64.b64decode("".join(block.split()), validate=True)
        except ValueError:
            return 0
        count += 1
    return count


def _read_trust_store_bundle(params):
    """The bundle text from ministack's S3, or an error response."""
    from ministack.services import s3

    version = _p(params, "CaCertificatesBundleS3ObjectVersion") or None
    data = s3._get_object_data_for_caller(
        _p(params, "CaCertificatesBundleS3Bucket"), _p(params, "CaCertificatesBundleS3Key"), version)
    if data is None and version:
        return None, _error("CaCertificatesBundleNotFound", "Provided bucket, key, or version is not in right format")
    if data is None:
        return None, _error("CaCertificatesBundleNotFound", "Provided CA certificate bundle was not found")
    pem = data.decode("utf-8", errors="replace")
    if not _bundle_certificate_count(pem):
        return None, _error("InvalidCaCertificatesBundle", "CA certificate bundle does not contain any certificates")
    return pem, None


def _trust_store_xml(ts, status=None):
    return (
        f"<member>"
        f"<TrustStoreArn>{_esc(ts['TrustStoreArn'])}</TrustStoreArn>"
        f"<NumberOfCaCertificates>{ts['NumberOfCaCertificates']}</NumberOfCaCertificates>"
        f"<Name>{_esc(ts['Name'])}</Name>"
        f"<TotalRevokedEntries>0</TotalRevokedEntries>"
        f"<Status>{status or ts['Status']}</Status>"
        f"</member>"
    )


def _trust_store_not_found(arn):
    return _error("TrustStoreNotFound", f"Trust store ARN '{arn}' not found")


def _create_trust_store(params):
    name = _p(params, "Name")
    if not _TRUST_STORE_NAME_RE.match(name):
        return _error("ValidationError", f"1 validation error detected: Value '{name}' at 'name' failed to satisfy "
                                         f"constraint: Member must satisfy regular expression pattern: "
                                         f"{_TRUST_STORE_NAME_RE.pattern}")
    if len(name) > 32:
        return _error("ValidationError", f"1 validation error detected: Value '{name}' at 'name' failed to satisfy "
                                         f"constraint: Member must have length less than or equal to 32")
    if any(ts["Name"] == name for ts in _trust_stores.values()):
        return _error("DuplicateTrustStoreName", f"A trust store with the name '{name}' already exists")
    pem, err = _read_trust_store_bundle(params)
    if err:
        return err
    arn = (f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}"
           f":truststore/{name}/{''.join(random.choices('0123456789abcdef', k=16))}")
    ts = {"TrustStoreArn": arn, "Name": name, "Status": "ACTIVE",
          "NumberOfCaCertificates": _bundle_certificate_count(pem), "Bundle": pem}
    _trust_stores[arn] = ts
    _tags[arn] = _parse_tags(params)
    # AWS answers CREATING here and ACTIVE on the next read.
    return _xml(200, "CreateTrustStore", f"<TrustStores>{_trust_store_xml(ts, 'CREATING')}</TrustStores>")


def _describe_trust_stores(params):
    arns = _parse_member_list(params, "TrustStoreArns")
    names = _parse_member_list(params, "Names")
    for arn in arns:
        if arn not in _trust_stores:
            return _trust_store_not_found(arn)
    known = {ts["Name"] for ts in _trust_stores.values()}
    for name in names:
        if name not in known:
            return _error("TrustStoreNotFound", f"Trust store name '{name}' not found")
    results = [ts for ts in _trust_stores.values()
               if (not arns or ts["TrustStoreArn"] in arns) and (not names or ts["Name"] in names)]
    results, next_xml = _page(params, results)
    return _xml(200, "DescribeTrustStores",
                f"<TrustStores>{''.join(_trust_store_xml(ts) for ts in results)}</TrustStores>{next_xml}")


def _modify_trust_store(params):
    arn = _p(params, "TrustStoreArn")
    ts = _trust_stores.get(arn)
    if not ts:
        return _trust_store_not_found(arn)
    pem, err = _read_trust_store_bundle(params)
    if err:
        return err
    ts["Bundle"] = pem
    ts["NumberOfCaCertificates"] = _bundle_certificate_count(pem)
    _trust_stores[arn] = ts
    return _xml(200, "ModifyTrustStore", f"<TrustStores>{_trust_store_xml(ts)}</TrustStores>")


def _delete_trust_store(params):
    arn = _p(params, "TrustStoreArn")
    if arn not in _trust_stores:
        return _trust_store_not_found(arn)
    if any((l.get("MutualAuthentication") or {}).get("TrustStoreArn") == arn for l in _listeners.values()):
        return _error("TrustStoreInUse", f"Trust store with ARN '{arn}' is currently associated")
    _trust_stores.pop(arn, None)
    _tags.pop(arn, None)
    return _empty("DeleteTrustStore")


def _describe_trust_store_associations(params):
    arn = _p(params, "TrustStoreArn")
    if arn not in _trust_stores:
        return _trust_store_not_found(arn)
    lb_arns = []
    for listener in _listeners.values():
        if ((listener.get("MutualAuthentication") or {}).get("TrustStoreArn") == arn
                and listener["LoadBalancerArn"] not in lb_arns):
            lb_arns.append(listener["LoadBalancerArn"])
    page, next_xml = _page(params, lb_arns)
    members = "".join(f"<member><ResourceArn>{_esc(a)}</ResourceArn></member>" for a in page)
    return _xml(200, "DescribeTrustStoreAssociations",
                f"<TrustStoreAssociations>{members}</TrustStoreAssociations>{next_xml}")


def _get_trust_store_ca_certificates_bundle(params):
    arn = _p(params, "TrustStoreArn")
    ts = _trust_stores.get(arn)
    if not ts:
        return _trust_store_not_found(arn)
    # AWS answers a presigned URL to its own bucket; ministack serves the stored bundle itself.
    from ministack.core.tls import use_ssl_enabled

    scheme = "https" if use_ssl_enabled() else "http"
    host = os.environ.get("MINISTACK_HOST", "localhost")
    port = os.environ.get("GATEWAY_PORT", "4566")
    name, ts_id = arn.split(":truststore/", 1)[1].split("/", 1)
    location = f"{scheme}://{host}:{port}/_ministack/elb/trust-stores/{name}/{ts_id}/cacertificatesbundle"
    return _xml(200, "GetTrustStoreCaCertificatesBundle", f"<Location>{_esc(location)}</Location>")


def trust_store_bundle(name, ts_id):
    """The stored bundle PEM of the trust store with this name and id, in any account and region, or None."""
    tail = f":truststore/{name}/{ts_id}"
    return next((ts["Bundle"] for ts in _trust_stores.all_values() if ts["TrustStoreArn"].endswith(tail)), None)


def _load_balancer_missing(arn):
    """Whether a listener or rule ARN names a load balancer that doesn't
    exist. AWS answers ListenerNotFound or RuleNotFound for that right after
    the model check; on a load balancer that exists, a missing listener or
    rule is only reported after every other check."""
    m = re.match(r"^(arn:[^:]+:elasticloadbalancing:[^:]*:[^:]*:)listener(?:-rule)?/([^/]+/[^/]+/[^/]+)/", arn)
    return bool(m) and f"{m.group(1)}loadbalancer/{m.group(2)}" not in _lbs


def _priority_in_use(l_arn, priority, moved=None, own_arn=None):
    """Whether a rule on the listener other than ``own_arn`` holds ``priority``,
    once the rules in ``moved`` (rule ARN -> new priority) have theirs."""
    moved = moved or {}
    return any(arn != own_arn and r.get("ListenerArn") == l_arn and moved.get(arn, r["Priority"]) == priority
               for arn, r in _rules.items())


def _create_rule(params):
    l_arn = _p(params, "ListenerArn")
    transforms = _parse_transforms(params) or []
    problem = _transforms_model_error(transforms)
    if problem:
        return _error("ValidationError", problem)
    if _load_balancer_missing(l_arn):
        return _error("ListenerNotFound", f"Listener '{l_arn}' not found.")
    problem = _transforms_problem(transforms)
    if problem:
        return _error("ValidationError", problem)
    if l_arn not in _listeners:
        return _error("ListenerNotFound", f"Listener '{l_arn}' not found.")
    listener = _listeners[l_arn]
    actions = _parse_actions(params, "Actions")
    err = _cognito_action_error(actions, listener.get("Protocol"))
    if err:
        return err
    priority = _p(params, "Priority", "1")
    if _priority_in_use(l_arn, priority):
        return _error("PriorityInUse", f"Priority '{priority}' is currently in use")
    lb_arn = listener["LoadBalancerArn"]
    lb_name = _lbs[lb_arn]["LoadBalancerName"]
    lb_id = _load_balancer_id_from_arn(lb_arn)
    l_id = _listener_id_from_arn(l_arn)
    rule_id = _short_id()
    rule_arn = (f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}"
                f":listener-rule/{_lb_type_segment(lb_arn)}/{lb_name}/{lb_id}/{l_id}/{rule_id}")
    rule = {
        "RuleArn": rule_arn, "ListenerArn": l_arn,
        "Priority": priority,
        "Conditions": _parse_conditions(params),
        "Actions": actions,
        "IsDefault": False,
        "Transforms": transforms,
    }
    _rules[rule_arn] = rule
    _tags[rule_arn] = _parse_tags(params)
    _sync_target_group_load_balancers(lb_arn)
    return _xml(200, "CreateRule", f"<Rules>{_rule_xml(rule)}</Rules>")


def _describe_rules(params):
    l_arn = _p(params, "ListenerArn")
    arn_filter = _parse_member_list(params, "RuleArns")
    results = list(_rules.values())
    if l_arn:
        results = [r for r in results if r.get("ListenerArn") == l_arn]
    if arn_filter:
        results = [r for r in results if r["RuleArn"] in arn_filter]
    results, next_xml = _page(params, results)
    return _xml(200, "DescribeRules", f"<Rules>{''.join(_rule_xml(r) for r in results)}</Rules>{next_xml}")


def _modify_rule(params):
    arn = _p(params, "RuleArn")
    transforms = _parse_transforms(params)
    reset_transforms = _p(params, "ResetTransforms").lower() == "true"
    problem = _transforms_model_error(transforms or [])
    if problem:
        return _error("ValidationError", problem)
    if _load_balancer_missing(arn):
        return _error("RuleNotFound", f"Rule '{arn}' not found.")
    # An empty Transforms list counts as given here, but changes nothing below.
    if transforms is not None and reset_transforms:
        return _error("ValidationError", "Transforms cannot be provided when resetting transforms")
    problem = _transforms_problem(transforms or [])
    if problem:
        return _error("ValidationError", problem)
    conds = _parse_conditions(params)
    acts = _parse_actions(params, "Actions")
    if not (conds or acts or transforms or reset_transforms):
        return _error("ValidationError", "You must provide either conditions, actions, or transforms")
    rule = _rules.get(arn)
    if not rule:
        return _error("RuleNotFound", f"Rule '{arn}' not found.")
    if rule.get("IsDefault"):
        return _error("OperationNotPermitted", f"Default rule '{arn}' cannot be modified")
    err = _cognito_action_error(acts, _listeners.get(rule.get("ListenerArn"), {}).get("Protocol"))
    if err:
        return err
    if conds:
        rule["Conditions"] = conds
    if acts:
        rule["Actions"] = acts
        _sync_target_group_load_balancers(_listeners.get(rule.get("ListenerArn"), {}).get("LoadBalancerArn"))
    if transforms:
        rule["Transforms"] = transforms
    elif reset_transforms:
        rule["Transforms"] = []
    return _xml(200, "ModifyRule", f"<Rules>{_rule_xml(rule)}</Rules>")


def _delete_rule(params):
    arn = _p(params, "RuleArn")
    if _rules.get(arn, {}).get("IsDefault"):
        return _error("OperationNotPermitted", "Cannot delete a default rule.")
    rule = _rules.pop(arn, None)
    _tags.pop(arn, None)
    if rule:
        _sync_target_group_load_balancers(_listeners.get(rule.get("ListenerArn"), {}).get("LoadBalancerArn"))
    return _empty("DeleteRule")


def _set_rule_priorities(params):
    moved, i = {}, 1
    while True:
        arn = _p(params, f"RulePriorities.member.{i}.RuleArn")
        if not arn:
            break
        if arn in _rules:
            moved[arn] = _p(params, f"RulePriorities.member.{i}.Priority")
        i += 1
    priorities = list(moved.values())
    for priority in priorities:
        if priorities.count(priority) > 1:
            return _error("ValidationError", f"Priority '{priority}' was provided multiple times")
    for arn, priority in moved.items():
        if _priority_in_use(_rules[arn].get("ListenerArn"), priority, moved, arn):
            # AWS's message for a priority in use, as captured.
            return _error("PriorityInUse", "One or more priorities not found")
    updated = []
    for arn, priority in moved.items():
        _rules[arn]["Priority"] = priority
        updated.append(_rules[arn])
    return _xml(200, "SetRulePriorities",
                f"<Rules>{''.join(_rule_xml(r, with_transforms=False) for r in updated)}</Rules>")


# ---------------------------------------------------------------------------
# Target registration handlers
# ---------------------------------------------------------------------------

def set_targets_for_group(tg_arn, targets, previous_ids=()):
    """Replace the caller's own registrations in a target group.

    Used by ECS, whose services reconcile their tasks' addresses as they come
    and go. Real ECS deregisters only its own tasks, so registrations made by
    anyone else — RegisterTargets calls, or a second service sharing the
    group — survive: only ``previous_ids`` (the caller's last publication) are
    withdrawn before ``targets`` (as ``(id, port)`` pairs) are added.
    Unknown target groups are ignored rather than raising: a service can
    outlive the group it referenced.
    """
    if tg_arn not in _tgs:
        return False
    withdrawn = set(previous_ids)
    fresh = [{"Id": tid, "Port": port} for tid, port in targets]
    fresh_ids = {t["Id"] for t in fresh}
    _targets[tg_arn] = [
        t for t in _targets.get(tg_arn, [])
        if t["Id"] not in withdrawn and t["Id"] not in fresh_ids
    ] + fresh
    return True


def _register_targets(params):
    tg_arn = _p(params, "TargetGroupArn")
    if tg_arn not in _tgs:
        return _error("TargetGroupNotFound", f"Target group '{tg_arn}' not found.")
    new_tgts = _parse_targets_param(params)
    existing = _targets.setdefault(tg_arn, [])
    existing_ids = {t["Id"] for t in existing}
    if (_tgs[tg_arn].get("TargetType") == "lambda" and existing_ids
            and any(t["Id"] not in existing_ids for t in new_tgts)):
        return _error("TooManyTargets", f"The maximum number of targets on target group '{tg_arn}' has been reached")
    for t in new_tgts:
        if t["Id"] not in existing_ids:
            existing.append(t)
            existing_ids.add(t["Id"])
    if tg_arn in _draining:
        _draining[tg_arn] = [(t, until) for t, until in _draining[tg_arn] if t["Id"] not in existing_ids]
    return _empty("RegisterTargets")


def _deregister_targets(params):
    tg_arn = _p(params, "TargetGroupArn")
    if tg_arn not in _tgs:
        return _error("TargetGroupNotFound", f"Target group '{tg_arn}' not found.")
    to_remove = {t["Id"] for t in _parse_targets_param(params)}
    tg = _tgs[tg_arn]
    if tg.get("LoadBalancerArns") and tg.get("TargetType") != "lambda":
        delay = next((float(a["Value"]) for a in _tg_attrs.get(tg_arn, [])
                      if a.get("Key") == "deregistration_delay.timeout_seconds"), 300.0)
        draining = _draining.setdefault(tg_arn, [])
        draining += [(t, time.time() + delay) for t in _targets.get(tg_arn, []) if t["Id"] in to_remove]
    _targets[tg_arn] = [t for t in _targets.get(tg_arn, []) if t["Id"] not in to_remove]
    return _empty("DeregisterTargets")


# DescribeTargetHealth reasons and descriptions as AWS answers them (eu-north-1 captures, 2026-12-25).
_NOT_IN_USE = ("unused", "Target.NotInUse", "Target group is not configured to receive traffic from the load balancer")
_NOT_REGISTERED = ("unused", "Target.NotRegistered", "Target is not registered to the target group")
_REGISTERING = ("initial", "Elb.RegistrationInProgress", "Target registration is in progress")
_DRAINING = ("draining", "Target.DeregistrationInProgress", "Target deregistration is in progress")
_CHECKS_DISABLED = ("unavailable", "Target.HealthCheckDisabled", "Health checks are not enabled for this target")
_TIMED_OUT = ("Target.Timeout", "Request timed out")
_FAILED = ("Target.FailedHealthChecks", "Health checks failed")

_draining = AccountScopedDict()   # tg_arn -> [(target, drained at)]
_health = {}                      # (account, tg_arn, target id, port) -> probe state
_health_lock = threading.Lock()
_prober = None


def _current_draining(tg_arn):
    now = time.time()
    kept = [(t, until) for t, until in _draining.get(tg_arn, []) if until > now]
    if kept:
        _draining[tg_arn] = kept
    else:
        _draining.pop(tg_arn, None)
    return [t for t, _ in kept]


def _probed(tg):
    """Health checks MiniStack runs itself: HTTP, HTTPS, and gRPC ones on instance and ip targets."""
    return (tg.get("HealthCheckEnabled", True) and tg.get("TargetType", "instance") in ("instance", "ip")
            and tg.get("HealthCheckProtocol") in ("HTTP", "HTTPS"))


def _health_port(tg, target):
    port = tg.get("HealthCheckPort") or "traffic-port"
    return str(target.get("Port", tg.get("Port", 80))) if port == "traffic-port" else str(port)


def _code_matches(code, matcher):
    for part in str(matcher or "200").split(","):
        low, _, high = part.strip().partition("-")
        if low.isdigit() and int(low) <= code <= int(high or low):
            return True
    return False


def _probe_grpc(tg, host, port, timeout):
    """One gRPC health check over HTTP/2: None when it passes, else (reason, description)."""
    import h2.config
    import h2.connection
    import h2.events

    tls = tg.get("HealthCheckProtocol") == "HTTPS"
    deadline = time.monotonic() + timeout
    sock = None
    try:
        sock = socket.create_connection((host, port), timeout=timeout)
        if tls:
            context = ssl.create_default_context()
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
            context.set_alpn_protocols(["h2"])
            sock.settimeout(max(0.001, deadline - time.monotonic()))
            sock = context.wrap_socket(sock, server_hostname=host)
        conn = h2.connection.H2Connection(h2.config.H2Configuration(client_side=True, header_encoding="utf-8"))
        conn.initiate_connection()
        path = tg.get("HealthCheckPath") or "/AWS.ALB/healthcheck"
        authority_host = f"[{host}]" if ":" in host and not host.startswith("[") else host
        conn.send_headers(1, [
            (":method", "POST"),
            (":scheme", "https" if tls else "http"),
            (":authority", f"{authority_host}:{port}"),
            (":path", path),
            ("content-type", "application/grpc"),
            ("te", "trailers"),
            ("user-agent", "ELB-HealthChecker/2.0"),
        ])
        conn.send_data(1, b"\x00\x00\x00\x00\x00", end_stream=True)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return _TIMED_OUT
        sock.settimeout(remaining)
        sock.sendall(conn.data_to_send())
        headers, trailers, ended = {}, {}, False
        while not ended:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return _TIMED_OUT
            sock.settimeout(remaining)
            chunk = sock.recv(65536)
            if not chunk:
                return _FAILED
            for event in conn.receive_data(chunk):
                if isinstance(event, h2.events.ResponseReceived) and event.stream_id == 1:
                    headers = {k.lower(): v for k, v in event.headers}
                elif isinstance(event, h2.events.DataReceived) and event.stream_id == 1:
                    conn.acknowledge_received_data(event.flow_controlled_length, 1)
                elif isinstance(event, h2.events.TrailersReceived) and event.stream_id == 1:
                    trailers = {k.lower(): v for k, v in event.headers}
                elif isinstance(event, h2.events.StreamEnded) and event.stream_id == 1:
                    ended = True
                    break
                elif isinstance(event, (h2.events.StreamReset, h2.events.ConnectionTerminated)):
                    return _FAILED
            if not ended:
                out = conn.data_to_send()
                if out:
                    sock.sendall(out)
    except (TimeoutError, socket.timeout):
        return _TIMED_OUT
    except Exception:
        return _FAILED
    finally:
        if sock is not None:
            with contextlib.suppress(Exception):
                sock.close()

    http_status = headers.get(":status")
    if http_status != "200":
        if http_status and http_status.isdigit():
            return "Target.ResponseCodeMismatch", f"Health checks failed with these codes: [{http_status}]"
        return _FAILED
    grpc_status = trailers.get("grpc-status") if "grpc-status" in trailers else headers.get("grpc-status")
    grpc_status = None if grpc_status is None else str(grpc_status).strip()
    if not grpc_status or not grpc_status.isdigit():
        return _FAILED
    if _code_matches(int(grpc_status), (tg.get("Matcher") or {}).get("GrpcCode") or "12"):
        return None
    return "Target.ResponseCodeMismatch", f"Health checks failed with these codes: [{grpc_status}]"


def _probe(tg, target):
    """One health check: None when it passes, else (reason, description)."""
    import http.client

    timeout = float(tg.get("HealthCheckTimeoutSeconds") or 5)
    host, port = str(target["Id"]), int(_health_port(tg, target))
    if tg.get("ProtocolVersion") == "GRPC":
        return _probe_grpc(tg, host, port, timeout)
    if tg.get("HealthCheckProtocol") == "HTTPS":
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        conn = http.client.HTTPSConnection(host, port, timeout=timeout, context=context)
    else:
        conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request("GET", tg.get("HealthCheckPath") or "/", headers={"User-Agent": "ELB-HealthChecker/2.0"})
        code = conn.getresponse().status
    except (TimeoutError, socket.timeout):
        return _TIMED_OUT
    except Exception:
        return _FAILED
    finally:
        with contextlib.suppress(Exception):
            conn.close()
    if _code_matches(code, (tg.get("Matcher") or {}).get("HttpCode")):
        return None
    return "Target.ResponseCodeMismatch", f"Health checks failed with these codes: [{code}]"


def _record_probe(key, tg, failure):
    with _health_lock:
        state = _health.get(key)
        if state is None:
            return
        state["busy"] = False
        state["next"] = time.time() + float(tg.get("HealthCheckIntervalSeconds") or 30)
        if failure is None:
            state["passed"], state["failed"] = state["passed"] + 1, 0
            if state["passed"] >= int(tg.get("HealthyThresholdCount") or 5):
                state["health"] = ("healthy", None, None)
        else:
            state["passed"], state["failed"] = 0, state["failed"] + 1
            if state["failed"] >= int(tg.get("UnhealthyThresholdCount") or 2):
                state["health"] = ("unhealthy", *failure)


def _probe_round(pool):
    now, live = time.time(), set()
    for (account, region, tg_arn), tg in _tgs.all_items():
        if not (tg.get("LoadBalancerArns") and _probed(tg)):
            continue
        with request_scope(account, region):
            targets = list(_targets.get(tg_arn, []))
        for target in targets:
            key = (account, tg_arn, target["Id"], _health_port(tg, target))
            live.add(key)
            with _health_lock:
                state = _health.setdefault(key, {"health": _REGISTERING, "passed": 0, "failed": 0,
                                                 "next": now, "busy": False})
                if state["busy"] or state["next"] > now:
                    continue
                state["busy"] = True
            pool.submit(lambda key=key, tg=tg, target=target: _record_probe(key, tg, _probe(tg, target)))
    with _health_lock:
        for key in [k for k in _health if k not in live]:
            del _health[key]


def _ensure_prober():
    global _prober
    with _health_lock:
        if _prober is not None:
            return
        from concurrent.futures import ThreadPoolExecutor

        pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="ministack-elbv2-health")

        def loop():
            while True:
                try:
                    _probe_round(pool)
                except Exception:
                    logger.exception("ELBv2 health checks failed")
                time.sleep(1)

        _prober = threading.Thread(target=loop, name="ministack-elbv2-health", daemon=True)
        _prober.start()


def _target_health(tg_arn, tg, target, registered):
    if not registered:
        return _NOT_REGISTERED
    if not tg.get("LoadBalancerArns"):
        return _NOT_IN_USE
    if registered == "draining":
        return _DRAINING
    if not tg.get("HealthCheckEnabled", True):
        return _CHECKS_DISABLED
    if not _probed(tg):
        return ("healthy", None, None)
    _ensure_prober()
    with _health_lock:
        state = _health.get((get_account_id(), tg_arn, target["Id"], _health_port(tg, target)))
    return state["health"] if state else _REGISTERING


def _target_health_xml(tg_arn, tg, target, registered):
    lam = tg.get("TargetType") == "lambda"
    state, reason, description = _target_health(tg_arn, tg, target, registered)
    zone = "all" if lam else target.get("AvailabilityZone")
    port = "" if lam else f"<Port>{_esc(str(target.get('Port', tg.get('Port', 80))))}</Port>"
    return (f"<member><Target><Id>{_esc(str(target['Id']))}</Id>{port}"
            + (f"<AvailabilityZone>{_esc(zone)}</AvailabilityZone>" if zone and registered else "")
            + "</Target>"
            + ("" if lam else f"<HealthCheckPort>{_esc(_health_port(tg, target))}</HealthCheckPort>")
            + f"<TargetHealth><State>{state}</State>"
            + (f"<Reason>{reason}</Reason><Description>{_esc(description)}</Description>" if reason else "")
            + "</TargetHealth></member>")


def _describe_target_health(params):
    tg_arn = _p(params, "TargetGroupArn")
    if tg_arn not in _tgs:
        return _error("TargetGroupNotFound", f"Target group '{tg_arn}' not found.")
    tg = _tgs[tg_arn]
    registered = _targets.get(tg_arn, [])
    draining = _current_draining(tg_arn)
    wanted = _parse_targets_param(params)
    if wanted:
        by_id = {t["Id"]: (t, "draining") for t in draining}
        by_id.update({t["Id"]: (t, True) for t in registered})
        found = [by_id.get(t["Id"], (t, False)) for t in wanted]
    else:
        found = [(t, True) for t in registered] + [(t, "draining") for t in draining]
    descs = "".join(_target_health_xml(tg_arn, tg, t, registered_as) for t, registered_as in found)
    return _xml(200, "DescribeTargetHealth",
                f"<TargetHealthDescriptions>{descs}</TargetHealthDescriptions>")


# ---------------------------------------------------------------------------
# Tag handlers
# ---------------------------------------------------------------------------

def _add_tags(params):
    arns, err = _resolve_taggable_elbv2_arns(_parse_member_list(params, "ResourceArns"))
    if err:
        return err
    new_tags = _parse_tags(params)
    for arn in arns:
        existing = _tags.setdefault(arn, [])
        idx = {t["Key"]: i for i, t in enumerate(existing)}
        for tag in new_tags:
            if tag["Key"] in idx:
                existing[idx[tag["Key"]]]["Value"] = tag["Value"]
            else:
                existing.append(tag)
                idx[tag["Key"]] = len(existing) - 1
    return _empty("AddTags")


def _remove_tags(params):
    arns, err = _resolve_taggable_elbv2_arns(_parse_member_list(params, "ResourceArns"))
    if err:
        return err
    key_set = set(_parse_member_list(params, "TagKeys"))
    for arn in arns:
        if arn in _tags:
            _tags[arn] = [t for t in _tags[arn] if t["Key"] not in key_set]
    return _empty("RemoveTags")


def _describe_tags(params):
    arns = _parse_member_list(params, "ResourceArns")
    descs = ""
    for arn in arns:
        arn, err = _resolve_taggable_elbv2_arn(arn)
        if err:
            return err
        tags_xml = "".join(
            f"<member><Key>{_esc(str(t['Key']))}</Key><Value>{_esc(str(t['Value']))}</Value></member>"
            for t in _tags.get(arn, [])
        )
        descs += f"<member><ResourceArn>{_esc(str(arn))}</ResourceArn><Tags>{tags_xml}</Tags></member>"
    return _xml(200, "DescribeTags", f"<TagDescriptions>{descs}</TagDescriptions>")


# ---------------------------------------------------------------------------
# SetSubnets / SetIpAddressType / SetSecurityGroups
# ---------------------------------------------------------------------------

def _set_subnets(params):
    arn = _p(params, "LoadBalancerArn")
    lb = _lbs.get(arn)
    if not lb:
        return _error("LoadBalancerNotFound", "Load balancer not found", 400)
    subnets = _parse_subnets(params)
    if subnets:
        lb["Subnets"] = subnets
    ip_type = _p(params, "IpAddressType")
    if ip_type:
        lb["IpAddressType"] = ip_type
    azs = "".join(
        f"<member><ZoneName>{get_region()}a</ZoneName><SubnetId>{_esc(str(s))}</SubnetId>"
        f"<LoadBalancerAddresses/></member>"
        for s in lb.get("Subnets", [])
    )
    return _xml(200, "SetSubnets",
                f"<AvailabilityZones>{azs}</AvailabilityZones>"
                f"<IpAddressType>{_esc(str(lb.get('IpAddressType','ipv4')))}</IpAddressType>")


def _set_ip_address_type(params):
    arn = _p(params, "LoadBalancerArn")
    lb = _lbs.get(arn)
    if not lb:
        return _error("LoadBalancerNotFound", "Load balancer not found", 400)
    ip_type = _p(params, "IpAddressType")
    if ip_type not in ("ipv4", "dualstack", "dualstack-without-public-ipv4"):
        return _error("ValidationError",
                      f"Invalid IpAddressType: {ip_type}", 400)
    lb["IpAddressType"] = ip_type
    return _xml(200, "SetIpAddressType",
                f"<IpAddressType>{_esc(str(ip_type))}</IpAddressType>")


def _set_security_groups(params):
    arn = _p(params, "LoadBalancerArn")
    lb = _lbs.get(arn)
    if not lb:
        return _error("LoadBalancerNotFound", "Load balancer not found", 400)
    sgs = _parse_member_list(params, "SecurityGroups")
    lb["SecurityGroups"] = sgs
    members = "".join(f"<member>{_esc(str(s))}</member>" for s in sgs)
    return _xml(200, "SetSecurityGroups",
                f"<SecurityGroupIds>{members}</SecurityGroupIds>")


# ---------------------------------------------------------------------------
# Action map, request routing, and reset
# ---------------------------------------------------------------------------

_ACTION_MAP = {
    "CreateLoadBalancer": _create_lb,
    "DescribeLoadBalancers": _describe_lbs,
    "DeleteLoadBalancer": _delete_lb,
    "DescribeLoadBalancerAttributes": _describe_lb_attrs,
    "ModifyLoadBalancerAttributes": _modify_lb_attrs,
    "SetSubnets": _set_subnets,
    "SetIpAddressType": _set_ip_address_type,
    "SetSecurityGroups": _set_security_groups,
    "CreateTargetGroup": _create_tg,
    "DescribeTargetGroups": _describe_tgs,
    "ModifyTargetGroup": _modify_tg,
    "DeleteTargetGroup": _delete_tg,
    "DescribeTargetGroupAttributes": _describe_tg_attrs,
    "ModifyTargetGroupAttributes": _modify_tg_attrs,
    "CreateListener": _create_listener,
    "DescribeListeners": _describe_listeners,
    "AddListenerCertificates": _add_listener_certificates,
    "DescribeListenerCertificates": _describe_listener_certificates,
    "RemoveListenerCertificates": _remove_listener_certificates,
    "DescribeListenerAttributes": _describe_listener_attrs,
    "ModifyListenerAttributes": _modify_listener_attrs,
    "ModifyListener": _modify_listener,
    "DeleteListener": _delete_listener,
    "CreateRule": _create_rule,
    "DescribeRules": _describe_rules,
    "ModifyRule": _modify_rule,
    "DeleteRule": _delete_rule,
    "SetRulePriorities": _set_rule_priorities,
    "RegisterTargets": _register_targets,
    "DeregisterTargets": _deregister_targets,
    "DescribeTargetHealth": _describe_target_health,
    "AddTags": _add_tags,
    "RemoveTags": _remove_tags,
    "DescribeTags": _describe_tags,
    "CreateTrustStore": _create_trust_store,
    "DescribeTrustStores": _describe_trust_stores,
    "ModifyTrustStore": _modify_trust_store,
    "DeleteTrustStore": _delete_trust_store,
    "DescribeTrustStoreAssociations": _describe_trust_store_associations,
    "GetTrustStoreCaCertificatesBundle": _get_trust_store_ca_certificates_bundle,
}


async def handle_request(method, path, headers, body, query_params):
    params = dict(query_params)
    if method == "POST" and body:
        raw = body if isinstance(body, str) else body.decode("utf-8", errors="replace")
        # Blank values are kept for Transforms only: an empty Replace, Regex,
        # Rewrites or Transforms list is a different request from an absent one.
        for k, v in parse_qs(raw, keep_blank_values=True).items():
            if not k.startswith("Transforms"):
                v = [x for x in v if x]
            if v:
                params[k] = v
    action = _p(params, "Action")
    handler = _ACTION_MAP.get(action)
    if not handler:
        return _error("InvalidAction", f"Unknown ELBv2 action: {action}", 400)
    response = handler(params)
    if action in ("CreateListener", "ModifyListener", "DeleteListener", "DeleteLoadBalancer"):
        await mtls_sync()
    return response


# ---------------------------------------------------------------------------
# Data-plane: host/name lookup
# ---------------------------------------------------------------------------

def _lbs_in_every_tenant():
    """Every load balancer, the request's own account and region first: data-plane requests are unsigned."""
    own = (get_account_id(), get_region())
    items = _lbs.all_items()
    return ([lb for (account, region, _), lb in items if (account, region) == own]
            + [lb for (account, region, _), lb in items if (account, region) != own])


def find_lb_for_host(host):
    hostname = host.split(":")[0].lower()
    for lb in _lbs_in_every_tenant():
        if lb["DNSName"].lower() == hostname:
            return lb
        if hostname == f"{lb['LoadBalancerName'].lower()}.alb.localhost":
            return lb
    if hostname.endswith(".on.aws"):
        # An ECS gateway serviceUrl or Express endpoint: the load balancer holding its host-header rule.
        for rule in _rules.values():
            if any(c.get("Field") == "host-header" and hostname in [v.lower() for v in c.get("Values", [])]
                   for c in rule.get("Conditions", [])):
                listener = _listeners.get(rule.get("ListenerArn"))
                if listener and listener["LoadBalancerArn"] in _lbs:
                    return _lbs[listener["LoadBalancerArn"]]
    return _find_lb_for_alias_record(hostname)


def _alias_target_for_host(hostname):
    """The AliasTarget DNSName a public Route 53 record answers for ``hostname`` (Route 53 DomainNameFormat)."""
    from ministack.services import route53

    fqdn, best, best_rank = f"{hostname}.", [], -1
    own = get_account_id()
    zones, zone_info = sorted(route53._records.to_dict().items(), key=lambda item: item[0][0] != own), route53._zones.to_dict()
    with route53._lock:
        for (account, zone_id), records in zones:
            if (zone_info.get((account, zone_id)) or {}).get("private"):
                continue
            for rs in records:
                name = rs.get("Name", "").lower().replace("\\052", "*")
                if name == fqdn:
                    rank = len(name) + 1  # an exact name beats any wildcard
                elif name.startswith("*.") and fqdn.endswith(name[1:]):
                    rank = len(name)
                else:
                    continue
                if rank > best_rank:
                    best, best_rank = [], rank
                if rank == best_rank:
                    best.append(rs)
    # The most specific name answers, whatever its type; only its A/AAAA alias reaches a load balancer.
    return next((rs["AliasTarget"].get("DNSName") for rs in best
                 if rs.get("Type") in ("A", "AAAA") and (rs.get("AliasTarget") or {}).get("DNSName")), None)


def _find_lb_for_alias_record(hostname):
    target = _alias_target_for_host(hostname)
    if not target:
        return None
    target = target.lower().rstrip(".")
    target = target[len("dualstack."):] if target.startswith("dualstack.") else target
    return next((lb for lb in _lbs_in_every_tenant() if lb["DNSName"].lower() == target), None)


def _find_lb_by_name(name):
    name_lc = name.lower()
    for lb in _lbs_in_every_tenant():
        if lb["LoadBalancerName"].lower() == name_lc:
            return lb
    return None


# ---------------------------------------------------------------------------
# Data-plane: rule matching
# ---------------------------------------------------------------------------

def _header_value_matches(actual, pattern):
    regex = re.escape(pattern).replace(r"\*", ".*").replace(r"\?", ".")
    return re.fullmatch(regex, actual, re.IGNORECASE | re.DOTALL) is not None


def _match_condition(cond, method, path, headers, query_params):
    field = cond.get("Field", "")
    values = cond.get("Values", [])

    if field == "path-pattern":
        return any(fnmatch.fnmatch(path, v) for v in values)

    if field == "host-header":
        hostname = headers.get("host", "").split(":")[0]
        return any(fnmatch.fnmatch(hostname, v) for v in values)

    if field in ("http-request-method", "http-method"):
        # AWS's field name is http-request-method; the old local-only spelling
        # keeps matching for rules stored before the rename.
        return method.upper() in [v.upper() for v in values]

    if field == "query-string":
        # Values stored as "key=value" strings
        for v in values:
            if "=" in v:
                k, expected = v.split("=", 1)
                actual = query_params.get(k, [""])[0] if isinstance(query_params.get(k), list) else query_params.get(k, "")
                if actual != expected:
                    return False
            else:
                if v not in query_params:
                    return False
        return True

    if field == "http-header":
        # Case-insensitive name and values; only * and ? are wildcards.
        cfg = cond.get("HttpHeaderConfig") or {}
        actual = headers.get(cfg.get("HttpHeaderName", "").lower())
        if actual is None:
            return False
        return any(_header_value_matches(actual, v) for v in cfg.get("Values") or values)

    # source-ip is not implemented (no real network in emulator) — always matches.
    # Unknown condition types also always match to avoid silently dropping traffic.
    return True


def _rule_sort_key(rule):
    p = rule.get("Priority", "default")
    if p == "default":
        return (1, 0)
    try:
        return (0, int(p))
    except (ValueError, TypeError):
        return (0, 9999)


# ---------------------------------------------------------------------------
# Data-plane: authenticate-oidc
# ---------------------------------------------------------------------------
#
# The listener rule action that makes a load balancer an OIDC relying party.
# An unauthenticated request is sent to the identity provider; the provider
# returns the browser to OIDC_CALLBACK_PATH with a code; the load balancer
# exchanges that code for tokens on the back channel and writes the session
# into the client's cookie. Only then does the request reach the target, with
# the caller's identity attached in X-Amzn-Oidc-* headers.
#
# The session lives entirely in the cookie, as it does on AWS, so no
# server-side lookup is needed to validate a request. AWS encrypts that cookie
# with a key only the load balancer holds; here it is base64-encoded JSON,
# because the point is to reproduce the protocol a client observes, not to
# keep a secret from the developer running the emulator.


def _oidc_parse_cookies(headers):
    """Parse a Cookie header into a plain dict."""
    jar = {}
    for part in (headers.get("cookie") or "").split(";"):
        name, sep, value = part.partition("=")
        if sep:
            jar[name.strip()] = value.strip()
    return jar


def _oidc_read_session(jar, cookie_name):
    """Reassemble a session from its cookie shards, or return None.

    Shards must be contiguous from -0. A gap means the client dropped part of
    the session, which is indistinguishable from having no session at all.
    """
    shards, index = [], 0
    while f"{cookie_name}-{index}" in jar:
        shards.append(jar[f"{cookie_name}-{index}"])
        index += 1
    if not shards:
        return None
    try:
        blob = "".join(shards)
        blob += "=" * (-len(blob) % 4)  # restore stripped base64 padding
        return json.loads(base64.urlsafe_b64decode(blob.encode()))
    except Exception:
        return None


def _oidc_session_cookies(cookie_name, session, max_age, secure):
    """Render a session as Set-Cookie values, sharded the way AWS shards them.

    Each shard is sized so the complete Set-Cookie pair fits inside the
    browser's per-cookie ceiling — see OIDC_COOKIE_MAX_BYTES.
    """
    blob = base64.urlsafe_b64encode(json.dumps(session).encode()).decode().rstrip("=")
    attrs = f"; Path=/; HttpOnly; Max-Age={max_age}"
    if secure:
        attrs += "; Secure"

    # Budget for the value alone. The index is allowed three digits, which is
    # far more shards than a session can plausibly need, so the reservation
    # stays correct as the count grows.
    overhead = len(f"{cookie_name}-000=") + len(attrs)
    budget = max(OIDC_COOKIE_MAX_BYTES - overhead, 1)

    shards = [blob[i:i + budget] for i in range(0, len(blob), budget)] or [""]
    return [f"{cookie_name}-{i}={shard}{attrs}" for i, shard in enumerate(shards)]


def _oidc_expiry_cookies(cookie_name, count):
    """Expire previously-set shards so a stale session cannot linger."""
    return [f"{cookie_name}-{i}=; Path=/; HttpOnly; Max-Age=0" for i in range(max(count, 1))]


def _oidc_request_url(headers, path, query_params, listener_port):
    """Rebuild the URL the client asked for, to return to after authenticating."""
    host = headers.get("host") or f"localhost:{listener_port}"
    proto = headers.get("x-forwarded-proto") or "http"
    qs = urlencode([(k, v) for k, vs in (query_params or {}).items()
                    for v in (vs if isinstance(vs, list) else [vs])])
    return f"{proto}://{host}{path}" + (f"?{qs}" if qs else "")


def _oidc_post_form(url, form, timeout=10.0):
    """POST a form to the identity provider's token endpoint and read JSON back.

    Blocking on purpose: run it through run_reentrant, the same way the target
    proxy does, rather than adding an async HTTP dependency to the emulator.
    """
    import http.client
    from urllib.parse import urlsplit

    parts = urlsplit(url)
    conn_cls = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
    conn = conn_cls(parts.hostname, parts.port or (443 if parts.scheme == "https" else 80),
                    timeout=timeout)
    try:
        body = urlencode(form)
        conn.request("POST", parts.path or "/", body=body, headers={
            "Content-Type": "application/x-www-form-urlencoded",
            "Content-Length": str(len(body)),
            "Accept": "application/json",
        })
        resp = conn.getresponse()
        raw = resp.read()
        try:
            return resp.status, json.loads(raw or b"{}")
        except ValueError:
            return resp.status, {"raw": raw.decode("utf-8", errors="replace")}
    finally:
        with contextlib.suppress(Exception):
            conn.close()


def _oidc_get_userinfo(url, access_token, timeout=10.0):
    """GET the IdP's user info endpoint with the access token.

    This is where the claims the target sees come from on AWS: the load
    balancer exchanges the access token at the user info endpoint and passes
    those claims on — it never passes the ID token to the backend.
    """
    import http.client
    from urllib.parse import urlsplit

    parts = urlsplit(url)
    conn_cls = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
    conn = conn_cls(parts.hostname, parts.port or (443 if parts.scheme == "https" else 80),
                    timeout=timeout)
    try:
        conn.request("GET", parts.path or "/", headers={
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json",
        })
        resp = conn.getresponse()
        raw = resp.read()
        if resp.status >= 400:
            return None
        try:
            claims = json.loads(raw or b"{}")
        except ValueError:
            return None
        return claims if isinstance(claims, dict) else None
    except Exception:
        return None
    finally:
        with contextlib.suppress(Exception):
            conn.close()


# Per-process signing key; app.py serves its public half by kid.
_OIDC_SIGNING_KEY = None
_OIDC_KID = None


def _oidc_signing_material():
    global _OIDC_SIGNING_KEY, _OIDC_KID
    if _OIDC_KID is None:
        _OIDC_KID = new_uuid()
        try:
            from cryptography.hazmat.primitives.asymmetric import ec
            _OIDC_SIGNING_KEY = ec.generate_private_key(ec.SECP256R1())
        except Exception:
            _OIDC_SIGNING_KEY = None
    return _OIDC_SIGNING_KEY, _OIDC_KID


def oidc_public_key_pem(kid: str):
    """The PEM public key for ``kid``, or None if it is not the current signing kid."""
    if _OIDC_SIGNING_KEY is None or kid != _OIDC_KID:
        return None
    from cryptography.hazmat.primitives import serialization

    return _OIDC_SIGNING_KEY.public_key().public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode()


def _oidc_b64url(raw: bytes) -> str:
    # ALB's documented quirk: unlike standard JWTs, the x-amzn-oidc-data
    # segments are base64url WITH the trailing padding characters ("includes
    # padding characters at the end" per the user-claims-encoding docs) —
    # strict JWT libraries choke on real ALB tokens for exactly this reason,
    # so an emulator that strips the padding hides that failure mode.
    return base64.urlsafe_b64encode(raw).decode()


def _cognito_pool(cfg):
    """(pool, client) an authenticate-cognito config names, looked up in the pool ARN's own scope."""
    from ministack.services import cognito
    try:
        owner = parse_arn(cfg.get("UserPoolArn") or "")
    except ArnParseError:
        return None, None
    with request_scope(owner.account_id, owner.region):
        pool = cognito._user_pools.get(owner.resource.split("/", 1)[-1])
    client = (pool or {}).get("_clients", {}).get(cfg.get("UserPoolClientId") or "")
    return (pool, client) if client is not None else (None, None)


def _cognito_action_error(actions, protocol):
    """The InvalidLoadBalancerAction AWS answers for an authenticate-cognito action (captured), or None."""
    for action in actions:
        if (action.get("Type") or "").lower() != "authenticate-cognito":
            continue
        if (protocol or "HTTP").upper() != "HTTPS":
            return _error("InvalidLoadBalancerAction",
                          "Actions of type 'authenticate-cognito' are supported only on HTTPS listeners")
        cfg = action.get("AuthenticateCognitoConfig") or {}
        pool, _ = _cognito_pool(cfg)
        if pool is None:
            return _error("InvalidLoadBalancerAction",
                          f"The user pool client '{cfg.get('UserPoolClientId', '')}' does not exist in the provided user pool")
        domain = cfg.get("UserPoolDomain") or ""
        prefix = pool.get("Domain")
        region = parse_arn(cfg["UserPoolArn"]).region
        if not domain or domain not in {prefix, f"{prefix}.auth.{region}.amazoncognito.com" if prefix else None,
                                        pool.get("CustomDomain")}:
            return _error("InvalidLoadBalancerAction",
                          f"The user pool domain '{domain}' is not associated with the provided user pool")
    return None


def _cognito_as_oidc(action):
    """An authenticate-cognito action as the OIDC config its user pool implies, or None if the pool is gone.

    The browser goes to the pool's domain, as on AWS; the token and user info calls go to the local gateway.
    """
    from ministack.services import cognito
    cfg = action.get("AuthenticateCognitoConfig") or {}
    pool, client = _cognito_pool(cfg)
    if pool is None:
        return None
    region = parse_arn(cfg["UserPoolArn"]).region
    gateway = f"http://127.0.0.1:{cognito._MINISTACK_PORT}"
    return {**action, "AuthenticateOidcConfig": {
        **{k: v for k, v in cfg.items() if k not in ("UserPoolArn", "UserPoolClientId", "UserPoolDomain")},
        "Issuer": f"https://cognito-idp.{region}.amazonaws.com/{pool['Id']}",
        "AuthorizationEndpoint": cognito._pool_domain_base_url(pool) + "/oauth2/authorize",
        "TokenEndpoint": f"{gateway}/oauth2/token",
        "UserInfoEndpoint": f"{gateway}/oauth2/userInfo",
        "ClientId": client["ClientId"],
        "ClientSecret": client.get("ClientSecret") or "",
    }}


# Captured from authenticate-cognito: x-amzn-oidc-data expires two minutes after it is issued.
_COGNITO_DATA_TTL = 120
# Captured from authenticate-cognito with OnUnauthenticatedRequest=deny.
_ALB_401_BODY = (b"<html>\r\n<head><title>401 Authorization Required</title></head>\r\n<body>\r\n"
                 b"<center><h1>401 Authorization Required</h1></center>\r\n</body>\r\n</html>\r\n")


def _cognito_data_jwt(claims, cfg, lb_arn):
    """x-amzn-oidc-data as authenticate-cognito sends it (captured): the user info claims plus exp and iss."""
    exp = int(time.time()) + _COGNITO_DATA_TTL
    header = {"typ": "JWT", "kid": _oidc_signing_material()[1], "alg": "ES256", "iss": cfg.get("Issuer", ""),
              "client": cfg.get("ClientId", ""), "signer": lb_arn, "exp": exp}
    return _signed_data_jwt(header, {**claims, "exp": exp, "iss": cfg.get("Issuer", "")})


def _oidc_data_jwt(claims, cfg, lb_arn, exp):
    """Build x-amzn-oidc-data the way AWS documents it: the user claims as an
    ES256 JWT whose header carries ``kid``, ``signer`` (the load balancer ARN),
    ``iss``, ``client`` and ``exp``. The payload is the claims from the user
    info endpoint — never the provider's ID token, which AWS does not pass to
    the backend."""
    header = {
        "typ": "JWT",
        "alg": "ES256",
        "kid": _oidc_signing_material()[1],
        "signer": lb_arn,
        "iss": cfg.get("Issuer", ""),
        "client": cfg.get("ClientId", ""),
        "exp": exp,
    }
    return _signed_data_jwt(header, claims)


def _signed_data_jwt(header, claims):
    key, _ = _oidc_signing_material()
    signing_input = (
        _oidc_b64url(json.dumps(header, separators=(",", ":")).encode())
        + "."
        + _oidc_b64url(json.dumps(claims, separators=(",", ":")).encode())
    )
    signature = b""
    if key is not None:
        try:
            from cryptography.hazmat.primitives import hashes
            from cryptography.hazmat.primitives.asymmetric import ec, utils
            der = key.sign(signing_input.encode(), ec.ECDSA(hashes.SHA256()))
            r, s = utils.decode_dss_signature(der)
            signature = r.to_bytes(32, "big") + s.to_bytes(32, "big")
        except Exception:
            signature = b""
    return f"{signing_input}.{_oidc_b64url(signature)}"


def _oidc_claims(id_token):
    """Read the claims out of an ID token without verifying it.

    The token came straight from the provider over the back channel, so there
    is no third party to have tampered with it. Verification would mean
    fetching JWKS, which buys an emulator nothing.
    """
    try:
        payload = id_token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return json.loads(base64.urlsafe_b64decode(payload.encode()))
    except Exception:
        return {}


# The session cookie lives 7 days whatever the session timeout, which the session itself carries (AWS docs).
OIDC_COOKIE_MAX_AGE = 604800
# Internal key: cookies a refreshed session needs, added to the response by _execute_actions.
_OIDC_REFRESHED_COOKIES = "__ministack_oidc_cookies"


def _oidc_access_exp(tokens):
    """When the access token expires (epoch seconds): ``expires_in``, else a JWT access token's ``exp``; 0 if unknown."""
    try:
        return int(time.time()) + int(tokens["expires_in"])
    except (KeyError, TypeError, ValueError):
        pass
    try:
        return int(_oidc_claims(tokens.get("access_token", "")).get("exp", 0))
    except (TypeError, ValueError):
        return 0


async def _oidc_session_from_tokens(cfg, tokens, session_exp, refresh_token=""):
    """The session for a token response: claims from the user info endpoint, the refresh token AWS keeps."""
    userinfo = cfg.get("UserInfoEndpoint", "")
    claims = None
    if userinfo:
        claims = await run_reentrant(
            lambda: _oidc_get_userinfo(userinfo, tokens.get("access_token", "")),
            thread_name="ministack-alb-oidc-userinfo",
        )
    if not claims:
        claims = _oidc_claims(tokens.get("id_token", ""))
    return {
        "claims": claims,
        "access_token": tokens.get("access_token", ""),
        "refresh_token": tokens.get("refresh_token") or refresh_token,
        "access_exp": _oidc_access_exp(tokens),
        "exp": session_exp,
    }


async def _authenticate_oidc(action, method, path, headers, body, query_params, listener_port,
                             lb_arn="", cognito=False):
    """Run one authenticate-oidc action.

    Returns None when the caller is authenticated and the request should carry
    on to the next action in the rule; otherwise returns the (status, headers,
    body) triple to send back. On success the caller's identity is injected
    into `headers` for the target to read.
    """
    cfg = action.get("AuthenticateOidcConfig") or {}
    cookie_name = cfg.get("SessionCookieName") or OIDC_DEFAULT_COOKIE_NAME
    try:
        session_timeout = int(cfg.get("SessionTimeout") or OIDC_DEFAULT_SESSION_TIMEOUT)
    except (TypeError, ValueError):
        session_timeout = OIDC_DEFAULT_SESSION_TIMEOUT
    secure = (headers.get("x-forwarded-proto") or "").lower() == "https"
    jar = _oidc_parse_cookies(headers)

    # The X-Amzn-Oidc-* headers are the load balancer's to set. Strip any the
    # client supplied before anything else runs — otherwise `allow` mode would
    # forward a forged identity straight to the target.
    for forged in ("x-amzn-oidc-identity", "x-amzn-oidc-accesstoken", "x-amzn-oidc-data"):
        headers.pop(forged, None)

    # --- the callback leg -------------------------------------------------
    if path == OIDC_CALLBACK_PATH:
        code = _oidc_first(query_params.get("code"))
        state = _oidc_first(query_params.get("state"))
        pending = _oidc_pending.pop(state, None) if state else None
        if not code or pending is None:
            # A replayed, forged, or timed-out callback. AWS bounds the whole
            # login at 15 minutes and answers HTTP 401 when it is exceeded.
            return (401, {"Content-Type": "text/plain"},
                    b"Invalid or expired authentication response")

        status, tokens = await run_reentrant(
            lambda: _oidc_post_form(cfg.get("TokenEndpoint", ""), {
                "grant_type": "authorization_code",
                "code": code,
                "client_id": cfg.get("ClientId", ""),
                "client_secret": cfg.get("ClientSecret", ""),
                "redirect_uri": pending["redirect_uri"],
            }),
            thread_name="ministack-alb-oidc-token",
        )
        if status >= 400 or "access_token" not in tokens:
            logger.warning("ALB authenticate-oidc: token exchange failed (%s): %s", status, tokens)
            return (561, {"Content-Type": "text/plain"},
                    b"Authentication failed: the identity provider rejected the code exchange")

        # The claims the target sees come from the user info endpoint, as on
        # AWS; the ID token only serves as a fallback when the IdP has no
        # usable user info response. AWS never passes the ID token itself to
        # the backend, and neither does this.
        session = await _oidc_session_from_tokens(cfg, tokens, int(time.time()) + session_timeout)
        return (302, {
            "Location": pending["url"],
            "Set-Cookie": _oidc_session_cookies(cookie_name, session, OIDC_COOKIE_MAX_AGE, secure),
            "Content-Type": "text/plain",
        }, b"")

    # --- an established session -------------------------------------------
    session = _oidc_read_session(jar, cookie_name)
    live = bool(session) and int(session.get("exp", 0)) > time.time()
    if live and session.get("access_exp") and int(session["access_exp"]) <= time.time():
        # AWS refreshes the claims with the IdP's refresh token each time the access token expires, until the
        # session times out or the refresh fails; without one, or on failure, the user signs in again.
        live = False
        if session.get("refresh_token"):
            status, tokens = await run_reentrant(
                lambda: _oidc_post_form(cfg.get("TokenEndpoint", ""), {
                    "grant_type": "refresh_token",
                    "refresh_token": session["refresh_token"],
                    "client_id": cfg.get("ClientId", ""),
                    "client_secret": cfg.get("ClientSecret", ""),
                }),
                thread_name="ministack-alb-oidc-refresh",
            )
            if status < 400 and "access_token" in tokens:
                session = await _oidc_session_from_tokens(cfg, tokens, int(session["exp"]), session["refresh_token"])
                headers[_OIDC_REFRESHED_COOKIES] = (
                    _oidc_expiry_cookies(cookie_name, len(jar))
                    + _oidc_session_cookies(cookie_name, session, OIDC_COOKIE_MAX_AGE, secure))
                live = True
    if live:
        claims = session.get("claims") or {}
        headers["x-amzn-oidc-identity"] = str(claims.get("sub", ""))
        headers["x-amzn-oidc-accesstoken"] = session.get("access_token", "")
        headers["x-amzn-oidc-data"] = (_cognito_data_jwt(claims, cfg, lb_arn) if cognito else
                                       _oidc_data_jwt(claims, cfg, lb_arn, int(session.get("exp", 0))))
        return None

    # --- no usable session -------------------------------------------------
    on_unauth = (cfg.get("OnUnauthenticatedRequest") or "authenticate").lower()
    if on_unauth == "allow":
        return None
    if on_unauth == "deny" and not session:
        # deny answers 401 to a request with no authentication information; expired information is sent to the IdP.
        if cognito:
            return (401, {"Content-Type": "text/html"}, _ALB_401_BODY)
        return (401, {"Content-Type": "text/plain"}, b"Unauthorized")

    host = headers.get("host") or f"localhost:{listener_port}"
    name, sep, client_port = host.rpartition(":")
    if headers.get("x-forwarded-port") == "443" and sep and client_port.isdigit():
        host = name  # On a 443 listener AWS names the callback without the client's port.
    proto = headers.get("x-forwarded-proto") or "http"
    redirect_uri = f"{proto}://{host}{OIDC_CALLBACK_PATH}"
    state = new_uuid()
    # AWS bounds a login attempt at 15 minutes; anything older is dead weight
    # an abandoned redirect left behind.
    cutoff = time.time() - 900
    for stale in [k for k, v in _oidc_pending.items() if v.get("created", 0) < cutoff]:
        _oidc_pending.pop(stale, None)
    _oidc_pending[state] = {
        "url": _oidc_request_url(headers, path, query_params, listener_port),
        "redirect_uri": redirect_uri,
        "created": time.time(),
    }
    params = {
        "client_id": cfg.get("ClientId", ""),
        "response_type": "code",
        "scope": cfg.get("Scope") or "openid",
        "redirect_uri": redirect_uri,
        "state": state,
    }
    if cognito:
        # Captured order: client_id, redirect_uri, response_type, scope, state, then the extra params.
        params = {k: params[k] for k in ("client_id", "redirect_uri", "response_type", "scope", "state")}
        params.update({k: v for k, v in (cfg.get("AuthenticationRequestExtraParams") or {}).items() if k not in params})
    else:
        params = {**(cfg.get("AuthenticationRequestExtraParams") or {}), **params}
    location = cfg.get("AuthorizationEndpoint", "") + "?" + urlencode(params)
    expired = _oidc_expiry_cookies(cookie_name, len(jar)) if session else []
    out_headers = {"Location": location, "Content-Type": "text/plain"}
    if expired:
        out_headers["Set-Cookie"] = expired
    return (302, out_headers, b"")


def _oidc_first(value):
    """Query parameters arrive as either a scalar or a list."""
    if isinstance(value, (list, tuple)):
        return value[0] if value else None
    return value


# ---------------------------------------------------------------------------
# Data-plane: action execution
# ---------------------------------------------------------------------------

def _url_rewritten(transforms, path, raw_path, query_params, raw_query_string):
    """The path and query string a forward action sends after the rule's url-rewrite transform,
    or None when the transform fails. The regex runs on the path and query string together."""
    for transform in transforms or []:
        if transform["Type"] == "url-rewrite":
            rewrite = transform["UrlRewriteConfig"]["Rewrites"][0]
            replace = re.sub(r"\$(\d+)", r"\\g<\1>", rewrite["Replace"].replace("\\", "\\\\"))
            url = (raw_path or path) + (f"?{raw_query_string}" if raw_query_string else "")
            pattern = _python_regex(rewrite["Regex"])
            try:
                if pattern is None:
                    return None
                raw_path, _, raw_query_string = re.sub(pattern, replace, url, count=1).partition("?")
            except re.error:
                return None
            return unquote(raw_path), raw_path, parse_qs(raw_query_string, keep_blank_values=True), raw_query_string
    return path, raw_path, query_params, raw_query_string


async def _execute_actions(actions, method, path, headers, body, query_params, listener_port=80,
                           lb_arn="", target_host=None, raw_query_string=None, raw_path=None, transforms=None):
    """Run a rule's actions in Order until one produces a response.

    Authentication actions are gates: they either short-circuit with a redirect
    or a refusal, or they pass the request on to the action behind them, having
    attached the caller's identity. Every other action type is terminal, which
    is why the loop returns on the first one it meets.
    """
    ordered = sorted(actions, key=lambda a: int(a.get("Order", 1) or 1))
    forwarded = dict(headers)

    for action in ordered:
        atype = (action.get("Type") or "").lower()
        if atype in ("authenticate-oidc", "authenticate-cognito"):
            cognito = atype == "authenticate-cognito"
            oidc_action = _cognito_as_oidc(action) if cognito else action
            if oidc_action is None:
                return (561, {"Content-Type": "text/plain"},
                        b"Authentication failed: the user pool or app client no longer exists")
            response = await _authenticate_oidc(oidc_action, method, path, forwarded,
                                                body, query_params, listener_port,
                                                lb_arn=lb_arn, cognito=cognito)
            if response is not None:
                return response
            refreshed = forwarded.pop(_OIDC_REFRESHED_COOKIES, None)
            if refreshed:
                status, out_headers, out_body = await _execute_actions(
                    [a for a in ordered if int(a.get("Order", 1) or 1) > int(action.get("Order", 1) or 1)],
                    method, path, forwarded, body, query_params, listener_port, lb_arn=lb_arn,
                    target_host=target_host, raw_query_string=raw_query_string, raw_path=raw_path,
                    transforms=transforms)
                out_headers = dict(out_headers or {})
                existing = out_headers.get("Set-Cookie")
                out_headers["Set-Cookie"] = ([existing] if isinstance(existing, str) else list(existing or [])) + refreshed
                return status, out_headers, out_body
            continue
        if atype == "forward":
            action = {**action, "TargetGroupArn": _forward_target_group(action)}
            rewritten = _url_rewritten(transforms, path, raw_path, query_params, raw_query_string)
            if rewritten is None:
                # AWS: "If there is a pattern match but the transform fails, we return an HTTP 500 error."
                return 500, {"Content-Type": "text/html"}, _INTERNAL_ERROR_BODY
            path, raw_path, query_params, raw_query_string = rewritten
        tg = _tgs.get(action.get("TargetGroupArn", "")) if atype == "forward" else None
        if target_host and tg and tg.get("TargetType", "instance") in ("instance", "ip"):
            # Authentication used the client's Host; an instance or IP target gets the load balancer's.
            forwarded["host"] = target_host
        return await _execute_action(action, method, path, forwarded, body, query_params, raw_query_string, raw_path)

    # Every action was a gate that passed and none of them was terminal.
    return (502, {"Content-Type": "application/json"},
            json.dumps({"message": "Rule has no terminal action"}).encode())


async def _execute_action(action, method, path, headers, body, query_params, raw_query_string=None, raw_path=None):
    atype = action.get("Type", "").lower()

    if atype == "fixed-response":
        frc = action.get("FixedResponseConfig", {})
        code = int(frc.get("StatusCode", "200"))
        ct = frc.get("ContentType", "text/plain")
        msg = frc.get("MessageBody", "")
        return code, {"Content-Type": ct}, msg.encode("utf-8")

    if atype == "redirect":
        rc = action.get("RedirectConfig", {})
        code = int(rc.get("StatusCode", "HTTP_301").replace("HTTP_", ""))
        # The #{...} placeholders take the listener's protocol and port (as X-Forwarded-Proto/Port carry
        # them) and the request's query; the port is always written, as AWS does (`http://host:80/...`).
        src_host = headers.get("host", "localhost").split(":")[0]
        if raw_query_string is None:
            raw_query_string = urlencode([(k, v) for k, vs in (query_params or {}).items()
                                          for v in (vs if isinstance(vs, list) else [vs])])
        proto = rc.get("Protocol", "#{protocol}").replace("#{protocol}", headers.get("x-forwarded-proto", "http")).lower()
        rhost = rc.get("Host", "#{host}").replace("#{host}", src_host)
        rport = rc.get("Port", "#{port}").replace("#{port}", headers.get("x-forwarded-port", "80"))
        rpath = rc.get("Path", "/#{path}").replace("#{path}", path.lstrip("/"))
        rquery = rc.get("Query", "#{query}").replace("#{query}", raw_query_string)
        location = f"{proto}://{rhost}:{rport}{rpath}" + (f"?{rquery}" if rquery else "")
        return code, {"Location": location, "Content-Type": "text/plain"}, b""

    if atype == "forward":
        tg_arn = _forward_target_group(action)
        return await _forward_to_tg(tg_arn, method, path, headers, body, query_params, raw_query_string, raw_path)

    return (502, {"Content-Type": "application/json"},
            json.dumps({"message": f"Unsupported action type: {atype}"}).encode())


async def _forward_to_tg(tg_arn, method, path, headers, body, query_params, raw_query_string=None, raw_path=None):
    tg = _tgs.get(tg_arn)
    if not tg:
        return (502, {"Content-Type": "application/json"},
                json.dumps({"message": f"Target group '{tg_arn}' not found"}).encode())

    registered = _targets.get(tg_arn, [])
    if not registered:
        return (503, {"Content-Type": "application/json"},
                json.dumps({"message": "No registered targets in target group"}).encode())

    target_type = tg.get("TargetType", "instance")

    if target_type == "lambda":
        chunked = "chunked" in headers.get("transfer-encoding", "").lower()
        if body and (len(body) >= LAMBDA_TARGET_MAX_BODY_BYTES if chunked else len(body) > LAMBDA_TARGET_MAX_BODY_BYTES):
            return _entity_too_large(headers)
        func_id = registered[0]["Id"]
        return await _invoke_lambda_target(func_id, tg_arn, method, path,
                                           headers, body, query_params, raw_query_string)

    if target_type in ("instance", "ip"):
        target = random.choice(registered)
        if target_type == "ip":
            target, tg = _network_load_balancer_target(target, tg) or (target, tg)
        # An HTTP/2 or gRPC target group gets HTTP/2 from an HTTP/2 client (protocol version table).
        if tg.get("ProtocolVersion") in ("GRPC", "HTTP2") and _client_http_version.get() in ("2", "3"):
            return await _proxy_h2_target(target, tg, method, raw_path or path,
                                          headers, body, query_params, raw_query_string)
        return await _proxy_http_target(target, tg, method, raw_path or path,
                                        headers, body, query_params, raw_query_string)

    return (502, {"Content-Type": "application/json"},
            json.dumps({"message": f"Target type '{target_type}' not supported."}).encode())


def _network_load_balancer_target(target, tg):
    """(target, target group) behind a Network Load Balancer whose address the ip target is, else None."""
    from ministack.services import ec2

    lb = ec2.network_load_balancer_at(target["Id"])
    if not lb:
        return None
    port = target.get("Port") or tg["Port"]
    for listener in _listeners.values():
        if listener["LoadBalancerArn"].split(":loadbalancer/", 1)[1] != lb or listener.get("Port") != port:
            continue
        # The data plane reads the listener's default rule, which ModifyListener keeps in step.
        rule = next((r for r in _rules.values() if r.get("ListenerArn") == listener["ListenerArn"]
                     and r.get("IsDefault")), None)
        actions = (rule or {}).get("Actions") or listener.get("DefaultActions") or []
        forward = next((a for a in actions if (a.get("Type") or "").lower() == "forward"), None)
        behind_arn = _forward_target_group(forward) if forward else ""
        behind = _targets.get(behind_arn)
        if not behind:
            return None
        chosen = random.choice(behind)
        hop = {"Id": chosen["Id"], "Port": chosen.get("Port") or _tgs[behind_arn]["Port"]}
        # A TLS listener ends the client's TLS; its target group's protocol then sets the hop.
        if (listener.get("Protocol") or "").upper() == "TLS":
            return hop, dict(tg, Protocol="HTTPS" if (_tgs[behind_arn].get("Protocol") or "").upper() == "TLS" else "HTTP")
        return hop, tg
    return None


async def _invoke_lambda_target(function_ref, tg_arn, method, path, headers, body, query_params, raw_query_string=None):
    try:
        from ministack.services import lambda_svc
    except ImportError:
        return (502, {"Content-Type": "application/json"},
                json.dumps({"message": "Lambda service unavailable"}).encode())

    try:
        tg_spec = parse_arn(tg_arn)
    except ArnParseError:
        tg_spec = None
    owner_account_id = tg_spec.account_id if tg_spec else get_account_id()
    owner_region = tg_spec.region if tg_spec else get_region()

    func, config, func_name = lambda_svc._get_func_record_for_ref_in_scope(
        function_ref,
        account_id=owner_account_id,
        region=owner_region,
    )
    if not func or not config:
        return (502, {"Content-Type": "application/json"},
                json.dumps({"message": f"Lambda function '{func_name}' not found"}).encode())

    body_str = ""
    is_b64 = False
    if body:
        try:
            body_str = body.decode("utf-8")
        except UnicodeDecodeError:
            body_str = base64.b64encode(body).decode("ascii")
            is_b64 = True

    event = {
        "requestContext": {"elb": {"targetGroupArn": tg_arn}},
        "httpMethod": method.upper(),
        "path": path,
        "headers": {k.lower(): v for k, v in headers.items()},
        "body": body_str,
        "isBase64Encoded": is_b64,
    }
    if any(a.get("Key") == "lambda.multi_value_headers.enabled" and a.get("Value") == "true"
           for a in _tg_attrs.get(tg_arn, [])):
        event["queryStringParameters"] = {k: (v[0] if isinstance(v, list) else v) for k, v in query_params.items()}
        event["multiValueQueryStringParameters"] = {k: (v if isinstance(v, list) else [v]) for k, v in query_params.items()}
        event["multiValueHeaders"] = {k.lower(): [v] for k, v in headers.items()}
    elif raw_query_string is not None:
        # As the load balancer sends them: the last value of a repeated key, not URL-decoded.
        event["queryStringParameters"] = dict(p.partition("=")[::2] for p in raw_query_string.split("&") if p)
    else:
        event["queryStringParameters"] = {k: (v[-1] if isinstance(v, list) else v) for k, v in query_params.items()}

    exec_record = lambda_svc._execution_record_for_config(func, config)

    def _invoke_and_record_metrics():
        started = time.time()
        invocation_result = lambda_svc._execute_function_with_config_scope(exec_record, event)
        duration_ms = (time.time() - started) * 1000.0
        lambda_svc._run_with_function_config_scope(
            config,
            lambda_svc._emit_lambda_metrics,
            func_name,
            duration_ms=duration_ms,
            error=bool(invocation_result.get("error")),
            throttle=bool(invocation_result.get("throttle")),
        )
        return invocation_result

    exec_result = await run_reentrant(_invoke_and_record_metrics,
                                      thread_name="ministack-alb-invoke")
    lambda_response, _err = lambda_svc.lambda_execute_result_to_api_proxy_response(exec_result)

    if exec_result.get("error"):
        raw = lambda_response.get("body", "") if lambda_response else exec_result.get("body", "")
        raw = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)
        return (502, {"Content-Type": "application/json"},
                json.dumps({"message": f"Lambda error: {raw}"}).encode())

    try:
        result = lambda_response or {}
        if not isinstance(result, dict):
            return (200, {"Content-Type": "text/plain"},
                    str(result).encode("utf-8"))

        resp_code = int(result.get("statusCode", 200))
        out_headers = dict(result.get("headers") or {})
        for k, vals in (result.get("multiValueHeaders") or {}).items():
            out_headers[k] = vals[0] if len(vals) == 1 else vals

        out_body = result.get("body", "")
        if result.get("isBase64Encoded"):
            out_body = base64.b64decode(out_body)
        elif isinstance(out_body, str):
            out_body = out_body.encode("utf-8")
        elif not isinstance(out_body, bytes):
            out_body = json.dumps(out_body).encode("utf-8")

        return resp_code, out_headers, out_body

    except Exception:
        raw = json.dumps(lambda_response).encode()
        return 200, {"Content-Type": "text/plain"}, raw


async def _await_http_disconnect(receive) -> None:
    """Resolve when the ASGI client goes away."""
    while True:
        message = await receive()
        if message.get("type", "").endswith(".disconnect"):
            return


websocket_upgrade = contextvars.ContextVar("alb_websocket_upgrade", default=None)


async def _open_websocket_target(host, port, context, target_path, headers):
    """Send a WebSocket upgrade to an instance/ip target and return its answer, a 101 with the session to relay."""
    import h11

    from ministack.core.responses import StreamingResponse

    conn = h11.Connection(h11.CLIENT)
    writer = None
    try:
        fields = [("connection", "upgrade")]
        for name, value in headers.items():
            if name == "host" or name.startswith(("x-forwarded-", "x-amzn-")):
                fields.append((name, value.encode("latin-1")))
            elif name != "sec-websocket-extensions":
                fields += [(k, v) for k, v in websocket_upgrade.get() if k.decode("latin-1").lower() == name]
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=context), TARGET_CONNECT_TIMEOUT)
        writer.write(conn.send(h11.Request(method="GET", target=target_path, headers=fields)))
        writer.write(conn.send(h11.EndOfMessage()))
        status = 100
        while status < 200 and status != 101:
            answer = await asyncio.wait_for(_h11_next(conn, reader), TARGET_IDLE_TIMEOUT)
            status = answer.status_code
    except BaseException as e:
        if writer:
            writer.close()
        if not isinstance(e, Exception):
            raise
        return (502, {"Content-Type": "application/json"},
                json.dumps({"message": f"Target {host}:{port} connect error: {e}"}).encode())

    dropped = {"connection", "transfer-encoding"} | ({"upgrade", "sec-websocket-accept"} if status == 101 else set())
    out_headers = {}
    for name, value in answer.headers:
        if (name := name.decode("latin-1")) not in dropped:
            out_headers.setdefault(name, []).append(value.decode("latin-1"))
    out_headers = {name: values[0] if len(values) == 1 else values for name, values in out_headers.items()}
    out_headers["date"] = formatdate(usegmt=True)
    if status == 101:
        return status, out_headers, StreamingResponse(
            functools.partial(_relay_websocket, reader, writer, conn.trailing_data[0]))

    async def _stream(send, receive):
        async def body():
            await send({"type": "http.response.body", "body": b"", "more_body": True})
            with contextlib.suppress(h11.RemoteProtocolError, OSError, asyncio.TimeoutError):
                while isinstance(
                        event := await asyncio.wait_for(_h11_next(conn, reader), TARGET_IDLE_TIMEOUT), h11.Data):
                    await send({"type": "http.response.body", "body": bytes(event.data), "more_body": True})
                await send({"type": "http.response.body", "body": b"", "more_body": False})

        tasks = [asyncio.create_task(body()), asyncio.create_task(_await_http_disconnect(receive))]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            writer.close()

    return status, out_headers, StreamingResponse(_stream)


async def _relay_websocket(reader, writer, received, send, receive):
    """Carry one WebSocket session between the client (ASGI messages) and the target that answered 101."""
    from wsproto.connection import Connection, ConnectionType
    from wsproto.events import CloseConnection, Message, Ping, TextMessage

    ws = Connection(ConnectionType.CLIENT, trailing_data=received)

    async def client_to_target():
        while (message := await receive())["type"] == "websocket.receive":
            data = message.get("text")
            writer.write(ws.send(Message(data=message["bytes"] if data is None else data)))
            stalled = loop.call_later(TARGET_IDLE_TIMEOUT, writer.transport.abort)
            await writer.drain()
            stalled.cancel()
        writer.write(ws.send(CloseConnection(code=1000)))

    async def target_to_client():
        parts = []
        while True:
            for event in ws.events():
                if isinstance(event, Message):
                    parts.append(event.data)
                    if event.message_finished:
                        kind, empty = ("text", "") if isinstance(event, TextMessage) else ("bytes", b"")
                        await send({"type": "websocket.send", kind: empty.join(parts)})
                        parts = []
                elif isinstance(event, Ping):
                    writer.write(ws.send(event.response()))
                elif isinstance(event, CloseConnection):
                    return event.code, event.reason
            chunk = await reader.read(65536)
            if not chunk:
                return None
            ws.receive_data(chunk)

    loop = asyncio.get_running_loop()
    client, target = asyncio.create_task(client_to_target()), asyncio.create_task(target_to_client())
    target.add_done_callback(lambda task: task.cancelled() or task.exception())
    try:
        await asyncio.wait((client, target), return_when=asyncio.FIRST_COMPLETED)
        client.cancel()
        await asyncio.wait((client,))
        if not client.cancelled() and not client.exception():
            await asyncio.wait((target,), timeout=TARGET_IDLE_TIMEOUT)
            return
        closed = target.result() if target.done() and not target.exception() else None
        code, reason = closed or (1001, None)
        await send({"type": "websocket.close", "code": code, "reason": reason})
        leaving = asyncio.create_task(_await_http_disconnect(receive))
        loop.call_later(2 * TARGET_IDLE_TIMEOUT, leaving.cancel)
        if closed:
            await asyncio.wait((leaving,), timeout=TARGET_IDLE_TIMEOUT)
            if leaving.done():
                writer.write(ws.send(CloseConnection(code=code, reason=reason)))
    finally:
        client.cancel()
        target.cancel()
        writer.close()
        loop.call_later(TARGET_IDLE_TIMEOUT, writer.transport.abort)


async def _proxy_http_target(target, tg, method, path, headers, body, query_params, raw_query_string=None):
    """Forward a data-plane request to an instance/ip target over HTTP, or TLS for an HTTPS target group.

    The target Id is used as the host to connect to — an IP address for
    ip target groups, or any resolvable hostname for instance target
    groups (an emulator has no EC2 metadata to resolve instance ids
    against, so a hostname is the useful interpretation). Mirrors ALB
    behavior: hop-by-hop headers are stripped (dispatch_request has already
    set X-Forwarded-* and X-Amzn-Trace-Id), target HTTP errors pass through, and
    connection failures surface as 502.
    """
    import http.client
    from urllib.parse import urlencode

    host = str(target.get("Id", ""))
    port = int(target.get("Port") or tg.get("Port") or 80)
    # The request target reaches the target as received, like the CloudFront data plane forwards its query string.
    if raw_query_string is None:
        raw_query_string = urlencode({k: (v if isinstance(v, list) else [v])
                                      for k, v in (query_params or {}).items()}, doseq=True)
    target_path = path + (f"?{raw_query_string}" if raw_query_string else "")

    hop_by_hop = {"content-length", "connection", "transfer-encoding"}
    fwd = {k.lower(): v for k, v in (headers or {}).items() if k.lower() not in hop_by_hop}

    data = body if isinstance(body, (bytes, bytearray)) else (body.encode() if body else None)

    # Relay the body as it arrives and keep the target's framing, as AWS does.
    # https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-troubleshooting.html#http-504-issues
    from ministack.core.responses import StreamingResponse

    context = None
    if str(tg.get("Protocol") or "").upper() == "HTTPS":
        # "The load balancer does not validate these certificates": self-signed or expired ones serve.
        import ssl

        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    if websocket_upgrade.get() is not None:
        return await _open_websocket_target(host, port, context, target_path, fwd)
    if context:
        conn = http.client.HTTPSConnection(host, port, timeout=TARGET_CONNECT_TIMEOUT, context=context)
    else:
        conn = http.client.HTTPConnection(host, port, timeout=TARGET_CONNECT_TIMEOUT)

    def _open():
        try:
            conn.connect()
            sock = conn.sock
            sock.settimeout(TARGET_IDLE_TIMEOUT)
            conn.request(method.upper(), target_path, body=data, headers=fwd)
            resp = conn.getresponse()
        except Exception as e:
            with contextlib.suppress(Exception):
                conn.close()
            return None, None, e
        return resp, sock, None

    opening = asyncio.ensure_future(asyncio.to_thread(_open))
    try:
        resp, sock, err = await asyncio.shield(opening)
    except asyncio.CancelledError:
        # The caller gave up: unblock the read and close once the thread returns.
        with contextlib.suppress(Exception):
            conn.sock.shutdown(socket.SHUT_RDWR)
        opening.add_done_callback(lambda _: conn.close())
        raise
    if resp is None:
        return (502, {"Content-Type": "application/json"},
                json.dumps({"message": f"Target {host}:{port} connect error: {err}"}).encode())

    # Header names are case-insensitive; repeated fields must reach ASGI as
    # separate values, especially Set-Cookie whose Expires can contain commas.
    out_headers = {}
    for name, value in resp.getheaders():
        out_headers.setdefault(name.lower(), []).append(value)
    out_headers = {name: values[0] if len(values) == 1 else values
                   for name, values in out_headers.items()}
    # The load balancer writes its own Date in place of the target's.
    out_headers["date"] = formatdate(usegmt=True)
    status = resp.status

    async def _stream(send, receive):
        disconnected = asyncio.create_task(_await_http_disconnect(receive))
        complete = False
        try:
            while True:
                reader = asyncio.create_task(asyncio.to_thread(resp.read1, 65536))
                done, _ = await asyncio.wait(
                    {reader, disconnected}, return_when=asyncio.FIRST_COMPLETED
                )
                if disconnected in done:
                    reader.cancel()
                    break
                chunk = reader.result()
                if not chunk:
                    # read1 returns b"" where read() would raise IncompleteRead.
                    complete = not resp.length
                    break
                await send({"type": "http.response.body", "body": chunk, "more_body": True})
        except Exception:
            logger.exception("ALB target %s:%s stream failed", host, port)
        finally:
            disconnected.cancel()

            with contextlib.suppress(Exception):
                sock.shutdown(socket.SHUT_RDWR)

            def _close():
                with contextlib.suppress(Exception):
                    resp.close()
                with contextlib.suppress(Exception):
                    conn.close()

            with contextlib.suppress(RuntimeError):
                asyncio.get_running_loop().run_in_executor(None, _close)
            if complete:
                # Withholding the terminator is what marks a truncated body.
                with contextlib.suppress(Exception):
                    await send({"type": "http.response.body", "body": b"", "more_body": False})

    return status, out_headers, StreamingResponse(_stream)


# Connection-specific fields HTTP/2 forbids (RFC 9113 8.2.2); te survives only as "trailers".
_H2_DROPPED = frozenset(("connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade",
                         "content-length", "host"))


async def _proxy_h2_target(target, tg, method, path, headers, body, query_params, raw_query_string=None):
    """Forward over HTTP/2 (TLS with ALPN h2 for an HTTPS target group, else prior knowledge), relaying the
    response headers, body and trailers, where gRPC sends grpc-status."""
    import h2.config
    import h2.connection
    import h2.events

    from ministack.core.responses import StreamingResponse

    host = str(target.get("Id", ""))
    port = int(target.get("Port") or tg.get("Port") or 80)
    if raw_query_string is None:
        raw_query_string = urlencode({k: (v if isinstance(v, list) else [v])
                                      for k, v in (query_params or {}).items()}, doseq=True)
    tls = str(tg.get("Protocol") or "").upper() == "HTTPS"
    context = None
    if tls:
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        context.set_alpn_protocols(["h2"])
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port, ssl=context),
                                                TARGET_CONNECT_TIMEOUT)
    except Exception as e:
        return (502, {"Content-Type": "application/json"},
                json.dumps({"message": f"Target {host}:{port} connect error: {e}"}).encode())

    conn = h2.connection.H2Connection(h2.config.H2Configuration(client_side=True, header_encoding="utf-8"))
    conn.initiate_connection()
    lowered = {k.lower(): v for k, v in (headers or {}).items()}
    fields = [(":method", method.upper()), (":scheme", "https" if tls else "http"),
              (":authority", lowered.get("host") or f"{host}:{port}"),
              (":path", path + (f"?{raw_query_string}" if raw_query_string else ""))]
    for name, value in lowered.items():
        if name in _H2_DROPPED or name.startswith(":") or (name == "te" and value.lower() != "trailers"):
            continue
        for item in value if isinstance(value, list) else [value]:
            fields.append((name, str(item)))
    data = body if isinstance(body, (bytes, bytearray)) else (body.encode() if body else b"")
    stream_id = conn.get_next_available_stream_id()
    conn.send_headers(stream_id, fields, end_stream=not data)
    pending = bytes(data)
    events = []

    async def flush():
        writer.write(conn.data_to_send())
        await writer.drain()

    async def next_events():
        """Send what the window allows of the request body, then read the target's next frames."""
        nonlocal pending
        while pending:
            room = min(conn.local_flow_control_window(stream_id), conn.max_outbound_frame_size)
            if room <= 0:
                break
            conn.send_data(stream_id, pending[:room], end_stream=len(pending) <= room)
            pending = pending[room:]
        await flush()
        chunk = await asyncio.wait_for(reader.read(65536), TARGET_IDLE_TIMEOUT)
        if not chunk:
            raise ConnectionError("target closed the connection")
        events.extend(conn.receive_data(chunk))
        await flush()

    def close():
        with contextlib.suppress(Exception):
            writer.close()

    try:
        response = None
        while response is None:
            if not events:
                await next_events()
            event = events.pop(0)
            if isinstance(event, h2.events.ResponseReceived) and event.stream_id == stream_id:
                response = event
            elif isinstance(event, (h2.events.StreamReset, h2.events.ConnectionTerminated)):
                raise ConnectionError(f"target ended the stream: {event}")
    except Exception as e:
        close()
        return (502, {"Content-Type": "application/json"},
                json.dumps({"message": f"Target {host}:{port} error: {e}"}).encode())

    status = int(dict(response.headers).get(":status", "502"))
    out_headers = {}
    for name, value in response.headers:
        if not name.startswith(":"):
            out_headers.setdefault(name, []).append(value)
    out_headers = {name: values[0] if len(values) == 1 else values for name, values in out_headers.items()}
    out_headers["date"] = formatdate(usegmt=True)
    ended = response.stream_ended is not None

    async def _stream(send, receive):
        disconnected = asyncio.create_task(_await_http_disconnect(receive))
        trailers = []
        complete = ended
        try:
            while not complete:
                if not events:
                    reading = asyncio.create_task(next_events())
                    done, _ = await asyncio.wait({reading, disconnected}, return_when=asyncio.FIRST_COMPLETED)
                    if disconnected in done:
                        reading.cancel()
                        return
                    reading.result()
                    continue
                event = events.pop(0)
                if getattr(event, "stream_id", stream_id) != stream_id:
                    continue
                if isinstance(event, h2.events.DataReceived):
                    conn.acknowledge_received_data(event.flow_controlled_length, stream_id)
                    if event.data:
                        await send({"type": "http.response.body", "body": event.data, "more_body": True})
                elif isinstance(event, h2.events.TrailersReceived):
                    trailers = list(event.headers)
                elif isinstance(event, h2.events.StreamEnded):
                    complete = True
                elif isinstance(event, (h2.events.StreamReset, h2.events.ConnectionTerminated)):
                    return
        except Exception:
            logger.exception("ALB target %s:%s HTTP/2 stream failed", host, port)
            return
        finally:
            disconnected.cancel()
            close()
        await send({"type": "http.response.body", "body": b"", "more_body": False})
        await send({"type": "http.response.trailers", "more_trailers": False,
                    "headers": [(k.encode(), v.encode()) for k, v in trailers]})

    return status, out_headers, StreamingResponse(_stream, trailers=True)


# ---------------------------------------------------------------------------
# Data-plane: main dispatcher
# ---------------------------------------------------------------------------

def _trace_id():
    return "1-%08x-%s" % (int(time.time()), "".join(random.choices("0123456789abcdef", k=24)))


def _lb_attr(lb_arn, key, default):
    return next((a["Value"] for a in _lb_attrs.get(lb_arn, []) if a.get("Key") == key), default)


def _target_host_header(host, listener_port):
    """The Host an ALB sends an instance or IP target: on listener port 80 or 443 the client's port is
    dropped; on any other listener port it becomes the listener's, whatever port the client sent.
    Observed on AWS (us-east-1, 2026-10-23); Lambda targets get the Host unmodified."""
    name, sep, port = host.rpartition(":")
    if not (sep and port.isdigit()):
        name = host
    return name if int(listener_port) in (80, 443) else f"{name}:{listener_port}"


def _target_headers(lb_arn, listener, headers, client_ip, client_cert=None):
    """The request fields a target receives: X-Forwarded-* and X-Amzn-Trace-Id set by the load balancer.

    https://docs.aws.amazon.com/elasticloadbalancing/latest/application/x-forwarded-headers.html
    https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-request-tracing.html
    """
    # AWS drops every caller-sent X-Amzn-Mtls-* header on every listener, so a target can trust the ones it gets.
    out = {k.lower(): v for k, v in (headers or {}).items() if not k.lower().startswith("x-amzn-mtls-")}
    mode = _lb_attr(lb_arn, "routing.http.xff_header_processing.mode", "append")
    xff = out.pop("x-forwarded-for", None)
    if mode == "preserve" and xff:
        out["x-forwarded-for"] = xff
    elif mode == "append":
        # An IPv6 address appended to an existing header is bracketed.
        out["x-forwarded-for"] = f"{xff}, [{client_ip}]" if xff and ":" in client_ip else (
            f"{xff}, {client_ip}" if xff else client_ip)
    out["x-forwarded-proto"] = (listener.get("Protocol") or "HTTP").lower()
    out["x-forwarded-port"] = str(listener.get("Port", 80))
    fields = [f.strip() for f in (out.get("x-amzn-trace-id") or "").split(";") if f.strip()]
    if any(f.startswith("Self=") for f in fields):
        fields = [f"Self={_trace_id()}" if f.startswith("Self=") else f for f in fields]
    elif any(f.startswith("Root=") for f in fields):
        fields.insert(0, f"Self={_trace_id()}")
    else:
        fields.insert(0, f"Root={_trace_id()}")
    out["x-amzn-trace-id"] = ";".join(fields)
    if client_cert:
        out.update(_mtls_headers(client_cert["leaf_der"]))
    return out


def _mtls_serial_hex(serial):
    """Whole bytes, as AWS sends it: a leading zero nibble is kept (09B4..., 0F04...)."""
    digits = format(serial, "X")
    return digits.zfill(len(digits) + len(digits) % 2)


def _mtls_headers(leaf_der):
    """The five headers a verify listener adds, in the encoding AWS sent (us-west-2, 2026-12-17)."""
    from cryptography import x509
    from cryptography.hazmat.primitives.serialization import Encoding

    cert = x509.load_der_x509_certificate(leaf_der)
    not_before = getattr(cert, "not_valid_before_utc", None) or cert.not_valid_before
    not_after = getattr(cert, "not_valid_after_utc", None) or cert.not_valid_after
    return {
        "x-amzn-mtls-clientcert-serial-number": _mtls_serial_hex(cert.serial_number),
        "x-amzn-mtls-clientcert-issuer": cert.issuer.rfc4514_string(),
        "x-amzn-mtls-clientcert-subject": cert.subject.rfc4514_string(),
        "x-amzn-mtls-clientcert-validity": f"NotBefore={not_before:%Y-%m-%dT%H:%M:%SZ};NotAfter={not_after:%Y-%m-%dT%H:%M:%SZ}",
        "x-amzn-mtls-clientcert-leaf": quote(cert.public_bytes(Encoding.PEM).decode(), safe="+=/"),
    }


# Listener attributes that add a response header; an empty value leaves the response alone.
# https://docs.aws.amazon.com/elasticloadbalancing/latest/application/header-modification.html#insert-header
_LISTENER_RESPONSE_HEADERS = {
    f"routing.http.response.{attr}.header_value": header
    for attr, header in (
        ("access_control_allow_origin", "Access-Control-Allow-Origin"),
        ("access_control_allow_methods", "Access-Control-Allow-Methods"),
        ("access_control_allow_headers", "Access-Control-Allow-Headers"),
        ("access_control_allow_credentials", "Access-Control-Allow-Credentials"),
        ("access_control_expose_headers", "Access-Control-Expose-Headers"),
        ("access_control_max_age", "Access-Control-Max-Age"),
        ("strict_transport_security", "Strict-Transport-Security"),
        ("content_security_policy", "Content-Security-Policy"),
        ("x_content_type_options", "X-Content-Type-Options"),
        ("x_frame_options", "X-Frame-Options"),
    )
}


def _with_listener_response_headers(listener_arn, response):
    """Add the listener's configured response headers, replacing the target's header of that name."""
    status, headers, body = response
    added = {_LISTENER_RESPONSE_HEADERS[a["Key"]]: a["Value"]
             for a in _listener_attrs.get(listener_arn, [])
             if a["Key"] in _LISTENER_RESPONSE_HEADERS and a["Value"]}
    if not added:
        return response
    replaced = {name.lower() for name in added}
    return status, {**{k: v for k, v in headers.items() if k.lower() not in replaced}, **added}, body


def _with_alb_server(response, listener_arn=None):
    """A response the load balancer makes itself (Lambda target, fixed-response, redirect, authentication, its own
    errors) carries its Server header unless the listener's routing.http.response.server.enabled is false; an
    instance or IP target's response keeps the target's own, or none."""
    from ministack.core.responses import StreamingResponse

    status, headers, body = response
    if isinstance(body, StreamingResponse) or any(k.lower() == "server" for k in headers):
        return response
    if listener_arn and any(a.get("Key") == "routing.http.response.server.enabled" and a.get("Value") == "false"
                            for a in _listener_attrs.get(listener_arn, [])):
        return response
    return status, {**headers, "Server": "awselb/2.0"}, body


def _lb_scope(lb):
    owner = parse_arn(lb["LoadBalancerArn"])
    return request_scope(owner.account_id, owner.region)


def listeners_of(lb):
    with _lb_scope(lb):
        return [l for l in _listeners.values() if l["LoadBalancerArn"] == lb["LoadBalancerArn"]]


_client_http_version = contextvars.ContextVar("alb_client_http_version", default="1.1")


async def dispatch_request(lb, method, path, headers, body, query_params, port=80, client_ip=None,
                           raw_query_string=None, raw_path=None, client_cert=None, http_version="1.1"):
    token = _client_http_version.set(http_version)
    try:
        with _lb_scope(lb):
            return await _dispatch_request(lb, method, path, headers, body, query_params, port, client_ip,
                                           raw_query_string, raw_path, client_cert)
    finally:
        _client_http_version.reset(token)


async def _dispatch_request(lb, method, path, headers, body, query_params, port, client_ip,
                            raw_query_string, raw_path, client_cert=None):
    lb_arn = lb["LoadBalancerArn"]

    candidates = [l for l in _listeners.values() if l["LoadBalancerArn"] == lb_arn]
    matching = [l for l in candidates if l.get("Port", 80) == port] or candidates

    if not matching:
        return _with_alb_server((503, {"Content-Type": "application/json"},
                json.dumps({"message": f"No listeners configured for '{lb['LoadBalancerName']}'"}).encode()))

    listener = matching[0]
    l_arn = listener["ListenerArn"]

    listener_rules = sorted(
        (r for r in _rules.values() if r.get("ListenerArn") == l_arn),
        key=_rule_sort_key,
    )

    for rule in listener_rules:
        conditions = rule.get("Conditions", [])
        is_default = rule.get("IsDefault", False)
        matched = is_default or all(
            _match_condition(c, method, path, headers, query_params)
            for c in conditions
        )
        if matched:
            actions = rule.get("Actions") or listener.get("DefaultActions", [])
            if actions:
                target_headers = _target_headers(lb_arn, listener, headers,
                                                 client_ip or get_request_client_ip(), client_cert)
                target_host = target_headers.get("host")
                if target_host and _lb_attr(lb_arn, "routing.http.preserve_host_header.enabled", "false") != "true":
                    target_host = _target_host_header(target_host, listener.get("Port", 80))
                response = await _execute_actions(actions, method, path,
                                                  target_headers, body, query_params, port,
                                                  lb_arn=lb.get("LoadBalancerArn", ""), target_host=target_host,
                                                  raw_query_string=raw_query_string, raw_path=raw_path,
                                                  transforms=rule.get("Transforms"))
                return _with_listener_response_headers(l_arn, _with_alb_server(response, l_arn))

    return _with_alb_server((502, {"Content-Type": "application/json"},
            json.dumps({"message": "No matching ALB rule found"}).encode()), l_arn)


# ---------------------------------------------------------------------------
# Mutual TLS verify listeners. Each port an HTTPS verify listener uses gets a
# TLS socket that asks the caller for a certificate, checks it against the
# listener's trust store, and hands the request to dispatch_request with the
# certificate. Like the IoT listener, it needs the cryptography package.
# ---------------------------------------------------------------------------

_MTLS_NO_CHECK_TIME = 0x200000  # OpenSSL's X509_V_FLAG_NO_CHECK_TIME
_mtls_servers = {}    # port -> (listening socket, accept task)
_mtls_sessions = {}   # port -> set of open transports
_mtls_contexts = {}   # listener ARN -> (what the context was built from, SSLContext)
_mtls_minted = {}     # load balancer ARN -> (cert PEM, key PEM) when its listener has no usable certificate
_mtls_tasks = set()
_mtls_loop = None
_mtls_warned = False


def _mtls_available():
    try:
        import cryptography  # noqa: F401
    except ImportError:
        return False
    return True


def _verify_listeners():
    """(load balancer, listener) for every HTTPS listener in verify mode, in every account and region."""
    found = []
    for (account, region, _arn), listener in _listeners.all_items():
        if (listener.get("Protocol") == "HTTPS"
                and (listener.get("MutualAuthentication") or {}).get("Mode") == "verify"):
            lb = _lbs.get_scoped(account, region, listener["LoadBalancerArn"])
            if lb:
                found.append((lb, listener))
    return found


async def mtls_sync():
    """Open a TLS socket for every port a verify listener uses, and close the ones no listener uses."""
    global _mtls_loop, _mtls_warned
    _mtls_loop = asyncio.get_running_loop()
    wanted = {int(listener.get("Port", 443)) for _lb, listener in _verify_listeners()}
    if wanted and not _mtls_available():
        if not _mtls_warned:
            logger.warning("ELBv2 mutual TLS: the cryptography package is missing; verify listeners get no TLS socket")
            _mtls_warned = True
        wanted = set()
    for port in [p for p in _mtls_servers if p not in wanted]:
        _mtls_close(port)
    for port in sorted(wanted - set(_mtls_servers)):
        try:
            sock = socket.create_server((os.environ.get("BIND_HOST", "0.0.0.0"), port))
        except OSError as e:
            logger.warning("ELBv2 mutual TLS: can't bind port %d (%s); its verify listener gets no TLS socket", port, e)
            continue
        sock.setblocking(False)
        _mtls_servers[port] = (sock, asyncio.create_task(_mtls_accept(sock, port)))
        logger.info("ELBv2 mutual TLS: verify listener socket on port %d", port)
    live = {listener["ListenerArn"] for _lb, listener in _verify_listeners()}
    for arn in [a for a in _mtls_contexts if a not in live]:
        _mtls_contexts.pop(arn, None)


def mtls_ports():
    """The ports with a verify listener socket open."""
    return sorted(_mtls_servers)


def _mtls_close(port):
    sock, task = _mtls_servers.pop(port)
    task.cancel()
    sock.close()
    for transport in _mtls_sessions.pop(port, set()):
        transport.abort()


async def mtls_stop():
    for port in list(_mtls_servers):
        _mtls_close(port)
    _mtls_contexts.clear()


def _mtls_spawn(coro):
    task = asyncio.create_task(coro)
    _mtls_tasks.add(task)
    task.add_done_callback(_mtls_tasks.discard)


async def _mtls_accept(sock, port):
    loop = asyncio.get_running_loop()
    while True:
        conn, addr = await loop.sock_accept(sock)
        _mtls_spawn(_mtls_connection(conn, addr, port))


async def _mtls_peek_client_hello(conn, timeout=10.0):
    """The caller's first TLS record, read without taking it off the socket, or None."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        try:
            data = conn.recv(16389, socket.MSG_PEEK)
        except BlockingIOError:
            data = None
        except OSError:
            return None
        if data == b"":
            return None
        if data and len(data) >= 5:
            if data[0] != 0x16 or len(data) >= 5 + int.from_bytes(data[3:5], "big"):
                return data
        if data:
            await asyncio.sleep(0.01)
            continue
        ready = loop.create_future()
        loop.add_reader(conn.fileno(), lambda: ready.done() or ready.set_result(None))
        try:
            await asyncio.wait_for(ready, max(deadline - loop.time(), 0))
        except asyncio.TimeoutError:
            return None
        finally:
            loop.remove_reader(conn.fileno())
    return None


def _client_hello_server_name(data):
    """The server name a TLS ClientHello asks for, or None."""
    try:
        if data[0] != 0x16 or data[5] != 0x01:
            return None
        i = 5 + 4 + 2 + 32
        i += 1 + data[i]
        i += 2 + int.from_bytes(data[i:i + 2], "big")
        i += 1 + data[i]
        end = i + 2 + int.from_bytes(data[i:i + 2], "big")
        i += 2
        while i + 4 <= end:
            kind, size = int.from_bytes(data[i:i + 2], "big"), int.from_bytes(data[i + 2:i + 4], "big")
            i += 4
            if kind == 0:
                length = int.from_bytes(data[i + 3:i + 5], "big")
                return data[i + 5:i + 5 + length].decode("ascii").lower()
            i += size
    except (IndexError, UnicodeDecodeError):
        return None
    return None


def _mtls_pick(port, server_name):
    """The verify listener a caller reaches. On AWS each load balancer has its own address and the name never
    refuses a caller, so a lone listener on the port serves any name; with several, the name picks one."""
    candidates = [(lb, l) for lb, l in _verify_listeners() if int(l.get("Port", 443)) == port]
    if len(candidates) == 1:
        return candidates[0]
    for lb, listener in candidates:
        if server_name in (f"{lb['LoadBalancerName']}.alb.localhost".lower(), lb["DNSName"].lower()):
            return lb, listener
    return None, None


def _mtls_server_certificate(lb, listener):
    """The listener's ACM certificate when it was imported with its key; otherwise one minted for the load balancer."""
    from ministack.services import acm

    owner = parse_arn(listener["ListenerArn"])
    for cert_arn in listener.get("Certificates", [])[:1]:
        record = acm._certificates.get_scoped(owner.account_id, owner.region, cert_arn) or {}
        if record.get("_private_key") and record.get("_pem_body"):
            return record["_pem_body"] + (record.get("_pem_chain") or ""), record["_private_key"]
    if lb["LoadBalancerArn"] not in _mtls_minted:
        _mtls_minted[lb["LoadBalancerArn"]] = _mtls_mint_certificate(lb)
    return _mtls_minted[lb["LoadBalancerArn"]]


def _mtls_mint_certificate(lb):
    import datetime
    import ipaddress

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    names = [f"{lb['LoadBalancerName']}.alb.localhost".lower(), lb["DNSName"].lower(), "localhost"]
    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, names[0])])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(subject).issuer_name(subject).public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(days=1)).not_valid_after(now + datetime.timedelta(days=825))
            .add_extension(x509.SubjectAlternativeName(
                [x509.DNSName(n) for n in names] + [x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
                critical=False)
            .sign(key, hashes.SHA256()))
    return (cert.public_bytes(serialization.Encoding.PEM).decode(),
            key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                              serialization.NoEncryption()).decode())


def _mtls_context(lb, listener):
    """The listener's TLS context: its server certificate, its trust store as the only anchors, and expiry
    ignored only when IgnoreClientCertificateExpiry is set."""
    mutual = listener["MutualAuthentication"]
    owner = parse_arn(listener["ListenerArn"])
    store = _trust_stores.get_scoped(owner.account_id, owner.region, mutual.get("TrustStoreArn"))
    if not store:
        return None
    cert_pem, key_pem = _mtls_server_certificate(lb, listener)
    ignore_expiry = str(mutual.get("IgnoreClientCertificateExpiry")).lower() == "true"
    policy = listener.get("SslPolicy") or _DEFAULT_SSL_POLICY
    source = (store["Bundle"], cert_pem, ignore_expiry, policy)
    cached = _mtls_contexts.get(listener["ListenerArn"])
    if cached and cached[0] == source:
        return cached[1]
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    if "TLS13" not in policy:
        # Only the ELBSecurityPolicy-TLS13-* policies offer TLS 1.3.
        ctx.maximum_version = ssl.TLSVersion.TLSv1_2
    with tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False) as fh:
        fh.write(cert_pem + key_pem)
    try:
        ctx.load_cert_chain(fh.name)
    finally:
        os.unlink(fh.name)
    ctx.verify_mode = ssl.CERT_OPTIONAL
    ctx.load_verify_locations(cadata=store["Bundle"])
    if ignore_expiry:
        ctx.verify_flags |= _MTLS_NO_CHECK_TIME
    _mtls_contexts[listener["ListenerArn"]] = (source, ctx)
    return ctx


async def _mtls_connection(conn, addr, port):
    loop = asyncio.get_running_loop()
    hello = await _mtls_peek_client_hello(conn)
    lb, listener = _mtls_pick(port, _client_hello_server_name(hello) if hello else None)
    ctx = _mtls_context(lb, listener) if listener else None
    if ctx is None:
        conn.close()
        return
    reader = asyncio.StreamReader(limit=2 ** 20)
    protocol = asyncio.StreamReaderProtocol(reader)
    # A second handle keeps the socket open after a failed handshake, so it can be reset rather than closed.
    spare = conn.dup()
    try:
        transport, _ = await loop.connect_accepted_socket(lambda: protocol, sock=conn, ssl=ctx,
                                                          ssl_handshake_timeout=10)
    except (ssl.SSLError, OSError, asyncio.TimeoutError):
        # AWS resets the connection when it refuses a certificate, untrusted or expired (us-west-2, 2026-12-17).
        spare.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        spare.close()
        conn.close()
        return
    spare.close()
    writer = asyncio.StreamWriter(transport, protocol, reader, loop)
    _mtls_sessions.setdefault(port, set()).add(transport)
    try:
        leaf = transport.get_extra_info("ssl_object").getpeercert(binary_form=True)
        if leaf:
            await _mtls_serve_http(reader, writer, lb, listener, port, addr[0], leaf)
        # No certificate: AWS finishes the handshake, then sends close_notify with no HTTP answer.
    except (ConnectionError, ssl.SSLError, asyncio.IncompleteReadError):
        pass
    except Exception:
        logger.exception("ELBv2 mutual TLS: request on port %d failed", port)
    finally:
        _mtls_sessions.get(port, set()).discard(transport)
        writer.close()


async def _h11_next(conn, reader):
    import h11

    while True:
        event = conn.next_event()
        if event is h11.NEED_DATA:
            conn.receive_data(await reader.read(65536))
            continue
        return event


async def _mtls_serve_http(reader, writer, lb, listener, port, client_ip, leaf):
    """HTTP/1.1 over the verified connection, one request at a time, through the same dispatch as the gateway."""
    import h11

    conn = h11.Connection(h11.SERVER)
    while True:
        try:
            request = await _h11_next(conn, reader)
            if not isinstance(request, h11.Request):
                return
            body = bytearray()
            while True:
                event = await _h11_next(conn, reader)
                if isinstance(event, h11.Data):
                    body += event.data
                elif isinstance(event, h11.EndOfMessage):
                    break
                else:
                    return
        except h11.RemoteProtocolError:
            return
        headers = {}
        for name, value in request.headers:
            key, text = name.decode("latin-1").lower(), value.decode("latin-1")
            headers[key] = f"{headers[key]}{'; ' if key == 'cookie' else ', '}{text}" if key in headers else text
        target = request.target.decode("latin-1")
        raw_path, _, raw_query = target.partition("?")
        method = request.method.decode("ascii")
        response = await dispatch_request(lb, method, unquote(raw_path), headers, bytes(body),
                                          parse_qs(raw_query, keep_blank_values=True), port=port, client_ip=client_ip,
                                          raw_query_string=raw_query, raw_path=raw_path,
                                          client_cert={"leaf_der": leaf})
        await _mtls_write_response(conn, writer, method, response)
        if conn.our_state is h11.MUST_CLOSE or conn.their_state is h11.MUST_CLOSE:
            return
        conn.start_next_cycle()


async def _mtls_write_response(conn, writer, method, response):
    import http

    import h11

    from ministack.core.responses import StreamingResponse

    status, headers, body = response
    try:
        reason = http.HTTPStatus(status).phrase.encode()
    except ValueError:
        reason = b""
    fields = [(k, str(v)) for k, v in headers.items() if k.lower() != "transfer-encoding"]
    if isinstance(body, StreamingResponse):
        writer.write(conn.send(h11.Response(status_code=status, headers=fields, reason=reason)))
        closed = asyncio.Event()

        async def send(message):
            if message.get("type") != "http.response.body":
                return
            if message.get("body") and method != "HEAD":
                writer.write(conn.send(h11.Data(data=message["body"])))
            if not message.get("more_body"):
                writer.write(conn.send(h11.EndOfMessage()))
            await writer.drain()

        async def receive():
            await closed.wait()
            return {"type": "http.disconnect"}

        await body.runner(send, receive)
        return
    data = body.encode() if isinstance(body, str) else bytes(body or b"")
    fields = [(k, v) for k, v in fields if k.lower() != "content-length"] + [("Content-Length", str(len(data)))]
    writer.write(conn.send(h11.Response(status_code=status, headers=fields, reason=reason)))
    if data and method != "HEAD":
        writer.write(conn.send(h11.Data(data=data)))
    writer.write(conn.send(h11.EndOfMessage()))
    await writer.drain()


def _mtls_schedule_sync():
    """Bring the sockets in line with the listeners from any thread: reset() runs in a worker thread."""
    if _mtls_loop is not None and not _mtls_loop.is_closed():
        _mtls_loop.call_soon_threadsafe(lambda: _mtls_spawn(mtls_sync()))


def reset():
    _lbs.clear()
    _tgs.clear()
    _listeners.clear()
    _rules.clear()
    _targets.clear()
    _draining.clear()
    with _health_lock:
        _health.clear()
    _tags.clear()
    _lb_attrs.clear()
    _tg_attrs.clear()
    _listener_attrs.clear()
    _trust_stores.clear()
    _mtls_minted.clear()
    _mtls_schedule_sync()
