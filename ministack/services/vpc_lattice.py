# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""Amazon VPC Lattice: service networks, services, listeners, rules, target groups, associations,
auth and resource policies, and access log subscriptions.

REST-JSON on the `vpc-lattice` signing name. Messages and shapes follow the AWS recordings in
aws/aws-emulator-evaluation-suite (wire/vpc-lattice and behavioral/*vpc-lattice*).
"""

import base64
import copy
import hashlib
import json
import re
import secrets
import time
from urllib.parse import unquote

from ministack.core.responses import AccountRegionScopedDict, AccountScopedDict, get_account_id, get_region

_networks = AccountRegionScopedDict()      # sn id -> record
_vpc_assocs = AccountRegionScopedDict()    # snva id -> record
_policies = AccountRegionScopedDict()      # sn id -> {"policy", "createdAt", "lastUpdatedAt"}
_log_subs = AccountRegionScopedDict()      # als id -> record
_tokens = AccountRegionScopedDict()        # "op|clientToken" -> resource id
_tags = AccountScopedDict()                # arn -> {key: value}
_services = AccountRegionScopedDict()      # svc id -> record
_listeners = AccountRegionScopedDict()     # listener id -> record (holds its rules)
_target_groups = AccountRegionScopedDict() # tg id -> record (holds its targets)
_svc_assocs = AccountRegionScopedDict()    # snsa id -> record
_resource_policies = AccountRegionScopedDict()  # sn/svc id -> policy text

_NAME_PATTERN = "(?![-])(?!.*[-]$)(?!.*[-]{2})[a-z0-9-]+"
_NAME_RE = re.compile(f"^{_NAME_PATTERN}$")
_SVC_NAME_PATTERN = "(?!svc-)(?![-])(?!.*[-]$)(?!.*[-]{2})[a-z0-9-]+"
_SVC_NAME_RE = re.compile(f"^{_SVC_NAME_PATTERN}$")
_RESOURCE_POLICY_PATTERN = ("arn(:[a-z0-9]+([.-][a-z0-9]+)*){2}(:([a-z0-9]+([.-][a-z0-9]+)*)?){2}:"
                            "((servicenetwork/sn)|(service/svc)|(resourceconfiguration/rcfg))-[0-9a-z]{17}")
_HOSTED_ZONE_ID = "Z09127221KTH2CFUOHIZH"
_STORES = ("networks", "vpc_assocs", "policies", "log_subs", "tokens", "tags", "services", "listeners",
           "target_groups", "svc_assocs", "resource_policies")


def _store(name):
    return globals()["_" + name]


def reset():
    for name in _STORES:
        _store(name).clear()


def get_state():
    return {name: copy.deepcopy(_store(name)) for name in _STORES}


def load_persisted_state(data):
    if not data:
        return
    for name in _STORES:
        _store(name).update(data.get(name, {}))


# ---------------------------------------------------------------------------
# Wire helpers
# ---------------------------------------------------------------------------

def _json(status, body=None):
    payload = b"" if body is None else json.dumps(body).encode()
    return status, {"Content-Type": "application/json"}, payload


def _validation(field, message, prefix=True):
    return _error("ValidationException", 400, {
        "fieldList": [{"message": message, "name": field}],
        "message": f"1 validation error detected: {message}" if prefix else message, "reason": "fieldValidationFailed"})


def _error(code, status, body):
    return status, {"Content-Type": "application/json", "x-amzn-errortype": code}, json.dumps(body).encode()


def _not_found(label, identifier, resource_type=None):
    body = {"message": f"{label} {identifier} cannot be found.", "resourceId": identifier}
    if resource_type:
        body["resourceType"] = resource_type
    return _error("ResourceNotFoundException", 404, body)


def _now():
    t = time.time()
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t)) + f".{int(t * 1000) % 1000:03d}Z"


def _new_id(prefix):
    return f"{prefix}0{secrets.token_hex(8)}"


def _arn(kind, rid):
    return f"arn:aws:vpc-lattice:{get_region()}:{get_account_id()}:{kind}/{rid}"


def _id_of(identifier):
    """A bare id, or the id at the end of an ARN."""
    identifier = unquote(identifier or "")
    return identifier.rsplit("/", 1)[-1] if identifier.startswith("arn:") else identifier


def _page(items, query):
    start = 0
    token = query.get("nextToken")
    if token:
        try:
            start = int(json.loads(base64.urlsafe_b64decode(token.encode()))["o"])
        except Exception:
            start = 0
    size = int(query.get("maxResults") or 100)
    body = {"items": items[start:start + size]}
    if start + size < len(items):
        body["nextToken"] = base64.urlsafe_b64encode(json.dumps({"o": start + size}).encode()).decode()
    return body


def _remember_token(op, token, rid):
    if token:
        _tokens[f"{op}|{token}"] = rid


def _replayed(op, token, store):
    rid = _tokens.get(f"{op}|{token}") if token else None
    return store.get(rid) if rid else None


def _store_tags(arn, tags):
    if tags:
        _tags[arn] = dict(tags)


def _drop(arn):
    _tags.pop(arn, None)


# ---------------------------------------------------------------------------
# Service networks
# ---------------------------------------------------------------------------

def _network(identifier):
    return _networks.get(_id_of(identifier))


def _network_view(sn):
    return {"arn": sn["arn"], "authType": sn["authType"], "createdAt": sn["createdAt"], "id": sn["id"],
            "lastUpdatedAt": sn["lastUpdatedAt"], "name": sn["name"],
            "numberOfAssociatedServices": sum(1 for a in _svc_assocs.values() if a["serviceNetworkId"] == sn["id"]),
            "numberOfAssociatedVPCs": sum(1 for a in _vpc_assocs.values() if a["serviceNetworkId"] == sn["id"]),
            "sharingConfig": dict(sn["sharingConfig"])}


def _create_network(body):
    replay = _replayed("CreateServiceNetwork", body.get("clientToken"), _networks)
    if replay:
        return _json(201, {k: replay[k] for k in ("arn", "authType", "id", "name", "sharingConfig")})
    name = body.get("name") or ""
    if not _NAME_RE.match(name):
        return _validation("name", f"Value '{name}' at 'name' failed to satisfy constraint: Member must satisfy "
                                   f"regular expression pattern: {_NAME_PATTERN}")
    if any(sn["name"] == name for sn in _networks.values()):
        return _error("ConflictException", 409, {
            "message": f"Resource with name {name} already exists in account {get_account_id()}.",
            "resourceType": "SERVICE_NETWORK"})
    sid = _new_id("sn-")
    now = _now()
    sn = {"id": sid, "arn": _arn("servicenetwork", sid), "name": name, "authType": body.get("authType") or "NONE",
          "sharingConfig": body.get("sharingConfig") or {"enabled": True}, "createdAt": now, "lastUpdatedAt": now}
    _networks[sid] = sn
    _store_tags(sn["arn"], body.get("tags"))
    _remember_token("CreateServiceNetwork", body.get("clientToken"), sid)
    return _json(201, {k: sn[k] for k in ("arn", "authType", "id", "name", "sharingConfig")})


def _get_network(identifier):
    sn = _network(identifier)
    if not sn:
        return _not_found("ServiceNetwork", unquote(identifier), "SERVICE_NETWORK")
    return _json(200, _network_view(sn))


def _update_network(identifier, body):
    sn = _network(identifier)
    if not sn:
        return _not_found("ServiceNetwork", unquote(identifier), "SERVICE_NETWORK")
    if body.get("authType"):
        sn["authType"] = body["authType"]
    sn["lastUpdatedAt"] = _now()
    return _json(200, {k: sn[k] for k in ("arn", "authType", "id", "name")})


def _delete_network(identifier):
    sn = _network(identifier)
    if not sn:
        return _not_found("ServiceNetwork", unquote(identifier), "SERVICE_NETWORK")
    if any(a["serviceNetworkId"] == sn["id"] for a in _svc_assocs.values()):
        return _error("ConflictException", 409, {"message": f"ServiceNetwork {sn['id']} has service(s) associated",
                                                  "resourceId": sn["id"], "resourceType": "SERVICE_NETWORK"})
    for aid in [a["id"] for a in _vpc_assocs.values() if a["serviceNetworkId"] == sn["id"]]:
        _drop(_vpc_assocs.pop(aid)["arn"])
    for lid in [s["id"] for s in _log_subs.values() if s["resourceId"] == sn["id"]]:
        _drop(_log_subs.pop(lid)["arn"])
    _policies.pop(sn["id"], None)
    _resource_policies.pop(sn["id"], None)
    _networks.pop(sn["id"])
    _drop(sn["arn"])
    return _json(204)


def _list_networks(query):
    items = [{k: v for k, v in _network_view(sn).items() if k not in ("authType", "sharingConfig")}
             | {"numberOfAssociatedResourceConfigurations": 0}
             for sn in sorted(_networks.values(), key=lambda s: s["createdAt"])]
    return _json(200, _page(items, query))


# ---------------------------------------------------------------------------
# Service network VPC associations
# ---------------------------------------------------------------------------

def _assoc_view(a, status=None):
    out = {"arn": a["arn"], "createdAt": a["createdAt"], "createdBy": a["createdBy"], "id": a["id"],
           "lastUpdatedAt": a["lastUpdatedAt"], "serviceNetworkArn": a["serviceNetworkArn"],
           "serviceNetworkId": a["serviceNetworkId"], "serviceNetworkName": a["serviceNetworkName"],
           "status": status or a["status"], "vpcId": a["vpcId"]}
    for field in ("securityGroupIds", "privateDnsEnabled", "dnsOptions"):
        if field in a:
            out[field] = copy.deepcopy(a[field])
    return out


def _create_assoc(body):
    replay = _replayed("CreateServiceNetworkVpcAssociation", body.get("clientToken"), _vpc_assocs)
    if replay:
        return _json(200, {k: v for k, v in _assoc_view(replay).items()
                           if k in ("arn", "createdBy", "id", "status", "securityGroupIds", "privateDnsEnabled", "dnsOptions")})
    ref = body.get("serviceNetworkIdentifier")
    sn = _network(ref)
    if not sn:
        return _not_found("ServiceNetwork", ref, "SERVICE_NETWORK")
    aid = _new_id("snva-")
    now = _now()
    a = {"id": aid, "arn": _arn("servicenetworkvpcassociation", aid), "status": "ACTIVE",
         "createdBy": get_account_id(), "createdAt": now, "lastUpdatedAt": now,
         "serviceNetworkId": sn["id"], "serviceNetworkName": sn["name"], "serviceNetworkArn": sn["arn"],
         "vpcId": body.get("vpcIdentifier")}
    for field in ("securityGroupIds", "privateDnsEnabled", "dnsOptions"):
        if field in body:
            a[field] = body[field]
    _vpc_assocs[aid] = a
    _store_tags(a["arn"], body.get("tags"))
    _remember_token("CreateServiceNetworkVpcAssociation", body.get("clientToken"), aid)
    out = {"arn": a["arn"], "createdBy": a["createdBy"], "id": aid, "status": "CREATE_IN_PROGRESS"}
    for field in ("securityGroupIds", "privateDnsEnabled", "dnsOptions"):
        if field in a:
            out[field] = a[field]
    return _json(200, out)


def _get_assoc(identifier):
    a = _vpc_assocs.get(_id_of(identifier))
    if not a:
        return _not_found("Association", unquote(identifier))
    return _json(200, _assoc_view(a))


def _update_assoc(identifier, body):
    a = _vpc_assocs.get(_id_of(identifier))
    if not a:
        return _not_found("Association", unquote(identifier))
    for field in ("securityGroupIds", "privateDnsEnabled", "dnsOptions"):
        if field in body:
            a[field] = body[field]
    a["lastUpdatedAt"] = _now()
    out = {"arn": a["arn"], "createdBy": a["createdBy"], "id": a["id"], "status": a["status"]}
    for field in ("securityGroupIds", "privateDnsEnabled", "dnsOptions"):
        if field in a:
            out[field] = a[field]
    return _json(200, out)


def _delete_assoc(identifier):
    a = _vpc_assocs.pop(_id_of(identifier), None)
    if not a:
        return _not_found("Association", unquote(identifier))
    _drop(a["arn"])
    return _json(200, {"arn": a["arn"], "id": a["id"], "status": "DELETE_IN_PROGRESS"})


def _list_assocs(query):
    items = sorted(_vpc_assocs.values(), key=lambda a: a["createdAt"])
    if query.get("serviceNetworkIdentifier"):
        sid = _id_of(query["serviceNetworkIdentifier"])
        items = [a for a in items if a["serviceNetworkId"] == sid or a["serviceNetworkName"] == sid]
    if query.get("vpcIdentifier"):
        items = [a for a in items if a["vpcId"] == query["vpcIdentifier"]]
    return _json(200, _page([_assoc_view(a) for a in items], query))


# ---------------------------------------------------------------------------
# Auth policies
# ---------------------------------------------------------------------------

def _policy_target(identifier):
    rid = _id_of(identifier)
    if rid.startswith("svc-"):
        svc = _services.get(rid)
        return (svc, None) if svc else (None, _not_found("Service", unquote(identifier), "SERVICE"))
    sn = _networks.get(rid)
    if not sn:
        return None, _not_found("ServiceNetwork", unquote(identifier), "SERVICE_NETWORK")
    return sn, None


def _state(sn):
    return "Active" if sn["authType"] == "AWS_IAM" else "Inactive"


def _put_policy(identifier, body):
    sn, err = _policy_target(identifier)
    if err:
        return err
    policy = body.get("policy") or ""
    try:
        if not isinstance(json.loads(policy), dict):
            raise ValueError
    except ValueError:
        return _error("ValidationException", 400, {
            "fieldList": [{"message": "Not a valid policy", "name": "policy"}], "message": "Not a valid policy"})
    now = _now()
    existing = _policies.get(sn["id"])
    _policies[sn["id"]] = {"policy": policy, "createdAt": existing["createdAt"] if existing else now, "lastUpdatedAt": now}
    return _json(200, {"policy": policy, "state": _state(sn)})


def _get_policy(identifier):
    sn, err = _policy_target(identifier)
    if err:
        return err
    stored = _policies.get(sn["id"])
    if not stored:
        return _json(200, {})
    return _json(200, {"createdAt": stored["createdAt"], "lastUpdatedAt": stored["lastUpdatedAt"],
                       "policy": stored["policy"], "state": _state(sn)})


def _delete_policy(identifier):
    sn, err = _policy_target(identifier)
    if err:
        return err
    _policies.pop(sn["id"], None)
    return _json(204)


# ---------------------------------------------------------------------------
# Access log subscriptions
# ---------------------------------------------------------------------------

def _destination_exists(arn):
    parts = arn.split(":")
    if len(parts) < 6:
        return False
    service = parts[2]
    if service == "logs" and parts[5] == "log-group":
        from ministack.services import cloudwatch_logs
        return bool(parts[6:] and parts[6] in cloudwatch_logs._log_groups)
    if service == "s3":
        from ministack.services import s3
        bucket = parts[5].split("/", 1)[0]
        return bucket in s3._buckets
    if service == "firehose":
        from ministack.services import firehose
        return parts[5].split("/", 1)[-1] in firehose._streams
    return False


def _sub_view(s, with_times=False):
    out = {"arn": s["arn"], "destinationArn": s["destinationArn"], "id": s["id"],
           "resourceArn": s["resourceArn"], "resourceId": s["resourceId"]}
    if "serviceNetworkLogType" in s:
        out["serviceNetworkLogType"] = s["serviceNetworkLogType"]
    if with_times:
        out["createdAt"], out["lastUpdatedAt"] = s["createdAt"], s["lastUpdatedAt"]
    return out


def _destination_missing(arn):
    return _error("ResourceNotFoundException", 404, {
        "message": f"AccessLogSubscription destination {arn} cannot be found.", "resourceId": arn})


def _create_sub(body):
    replay = _replayed("CreateAccessLogSubscription", body.get("clientToken"), _log_subs)
    if replay:
        return _json(201, _sub_view(replay))
    ref = body.get("resourceIdentifier")
    sn = _network(ref)
    if not sn:
        return _not_found("ServiceNetwork", ref, "SERVICE_NETWORK")
    destination = body.get("destinationArn") or ""
    if not _destination_exists(destination):
        return _destination_missing(destination)
    lid = _new_id("als-")
    now = _now()
    s = {"id": lid, "arn": _arn("accesslogsubscription", lid), "resourceId": sn["id"], "resourceArn": sn["arn"],
         "destinationArn": destination, "createdAt": now, "lastUpdatedAt": now}
    if body.get("serviceNetworkLogType"):
        s["serviceNetworkLogType"] = body["serviceNetworkLogType"]
    _log_subs[lid] = s
    _store_tags(s["arn"], body.get("tags"))
    _remember_token("CreateAccessLogSubscription", body.get("clientToken"), lid)
    return _json(201, _sub_view(s))


def _get_sub(identifier):
    s = _log_subs.get(_id_of(identifier))
    if not s:
        return _not_found("AccessLogSubscription", unquote(identifier))
    return _json(200, _sub_view(s, with_times=True))


def _update_sub(identifier, body):
    s = _log_subs.get(_id_of(identifier))
    if not s:
        return _not_found("AccessLogSubscription", unquote(identifier))
    destination = body.get("destinationArn") or ""
    if not _destination_exists(destination):
        return _destination_missing(destination)
    s["destinationArn"] = destination
    s["lastUpdatedAt"] = _now()
    view = _sub_view(s)
    view.pop("serviceNetworkLogType", None)
    return _json(200, view)


def _delete_sub(identifier):
    s = _log_subs.pop(_id_of(identifier), None)
    if not s:
        return _not_found("AccessLogSubscription", unquote(identifier))
    _drop(s["arn"])
    return _json(204)


def _list_subs(query):
    rid = _id_of(query.get("resourceIdentifier"))
    items = [_sub_view(s, with_times=True) for s in sorted(_log_subs.values(), key=lambda s: s["createdAt"])
             if s["resourceId"] == rid]
    return _json(200, _page(items, query))


# ---------------------------------------------------------------------------
# Services
# ---------------------------------------------------------------------------

def _service(identifier):
    return _services.get(_id_of(identifier))


def _service_missing(identifier):
    return _not_found("Service", unquote(identifier or ""), "SERVICE")


def _dns_entry(svc):
    zone = hashlib.sha256(f"{get_account_id()}:{get_region()}".encode()).hexdigest()[:7]
    return {"domainName": f"{svc['name']}-{svc['id'][4:]}.{zone}.vpc-lattice-svcs.{get_region()}.on.aws",
            "hostedZoneId": _HOSTED_ZONE_ID}


def _service_view(svc, status="ACTIVE", times=True):
    out = {"arn": svc["arn"], "authType": svc["authType"]}
    if times:
        out["createdAt"] = svc["createdAt"]
    out["dnsEntry"] = dict(svc["dnsEntry"])
    out["id"] = svc["id"]
    if svc.get("idleTimeoutSeconds") is not None:
        out["idleTimeoutSeconds"] = svc["idleTimeoutSeconds"]
    if times:
        out["lastUpdatedAt"] = svc["lastUpdatedAt"]
    out["name"] = svc["name"]
    out["status"] = status
    for field in ("customDomainName", "certificateArn"):
        if svc.get(field):
            out[field] = svc[field]
    return out


def _create_service(body):
    replay = _replayed("CreateService", body.get("clientToken"), _services)
    if replay:
        return _json(201, _service_view(replay, "CREATE_IN_PROGRESS", times=False))
    name = body.get("name") or ""
    if not _SVC_NAME_RE.match(name):
        return _validation("name", f"Value '{name}' at 'name' failed to satisfy constraint: Member must satisfy "
                                   f"regular expression pattern: {_SVC_NAME_PATTERN}")
    if any(s["name"] == name for s in _services.values()):
        return _error("ConflictException", 409, {"message": f"Resource with name {name} already exists in account {get_account_id()}."})
    sid = _new_id("svc-")
    now = _now()
    svc = {"id": sid, "arn": _arn("service", sid), "name": name, "authType": body.get("authType") or "NONE",
           "createdAt": now, "lastUpdatedAt": now}
    for field in ("customDomainName", "certificateArn", "idleTimeoutSeconds"):
        if body.get(field) is not None:
            svc[field] = body[field]
    svc["dnsEntry"] = _dns_entry(svc)
    _services[sid] = svc
    _store_tags(svc["arn"], body.get("tags"))
    _remember_token("CreateService", body.get("clientToken"), sid)
    return _json(201, _service_view(svc, "CREATE_IN_PROGRESS", times=False))


def _get_service(identifier):
    svc = _service(identifier)
    return _json(200, _service_view(svc)) if svc else _service_missing(identifier)


def _update_service(identifier, body):
    svc = _service(identifier)
    if not svc:
        return _service_missing(identifier)
    for field in ("authType", "certificateArn", "idleTimeoutSeconds"):
        if body.get(field) is not None:
            svc[field] = body[field]
    svc["lastUpdatedAt"] = _now()
    view = _service_view(svc, times=False)
    for field in ("dnsEntry", "status"):
        view.pop(field)
    return _json(200, view)


def _delete_service(identifier):
    svc = _service(identifier)
    if not svc:
        return _service_missing(identifier)
    if any(a["serviceId"] == svc["id"] for a in _svc_assocs.values()):
        return _error("ConflictException", 409, {"message": f"Service {svc['id']} has one or more associated service networks.",
                                                  "resourceId": svc["id"], "resourceType": "SERVICE"})
    for lid in [lsn["id"] for lsn in _listeners.values() if lsn["serviceId"] == svc["id"]]:
        _drop_listener(lid)
    for store in (_policies, _resource_policies):
        store.pop(svc["id"], None)
    _services.pop(svc["id"])
    _drop(svc["arn"])
    return _json(200, {"arn": svc["arn"], "id": svc["id"], "name": svc["name"], "status": "DELETE_IN_PROGRESS"})


def _list_services(query):
    items = [{k: v for k, v in _service_view(s).items() if k not in ("authType", "idleTimeoutSeconds", "certificateArn")}
             for s in sorted(_services.values(), key=lambda s: s["createdAt"])]
    return _json(200, _page(items, query))


# ---------------------------------------------------------------------------
# Listeners and rules
# ---------------------------------------------------------------------------

def _action_error(action):
    fixed = (action or {}).get("fixedResponse")
    if fixed is not None and fixed.get("statusCode") not in (404, 500):
        return _validation("statusCode", "Provided status code is not supported.", prefix=False)
    return None


def _listener(svc, identifier):
    lsn = _listeners.get(_id_of(identifier))
    return lsn if lsn and lsn["serviceId"] == svc["id"] else None


def _listener_view(lsn, times=False):
    out = {"arn": lsn["arn"]}
    if times:
        out["createdAt"] = lsn["createdAt"]
    out["defaultAction"] = copy.deepcopy(lsn["defaultAction"])
    out["id"] = lsn["id"]
    if times:
        out["lastUpdatedAt"] = lsn["lastUpdatedAt"]
    out.update({"name": lsn["name"], "port": lsn["port"], "protocol": lsn["protocol"],
                "serviceArn": lsn["serviceArn"], "serviceId": lsn["serviceId"]})
    return out


def _resolve_listener(service_ref, listener_ref):
    svc = _service(service_ref)
    if not svc:
        return None, None, _service_missing(service_ref)
    lsn = _listener(svc, listener_ref)
    if not lsn:
        return svc, None, _not_found("Listener", unquote(listener_ref), "LISTENER")
    return svc, lsn, None


def _create_listener(service_ref, body):
    svc = _service(service_ref)
    if not svc:
        return _service_missing(service_ref)
    replay = _replayed("CreateListener", body.get("clientToken"), _listeners)
    if replay:
        return _json(201, _listener_view(replay))
    err = _action_error(body.get("defaultAction"))
    if err:
        return err
    protocol = body.get("protocol") or "HTTP"
    port = body.get("port") or (443 if protocol in ("HTTPS", "TLS_PASSTHROUGH") else 80)
    siblings = [lsn for lsn in _listeners.values() if lsn["serviceId"] == svc["id"]]
    name = body.get("name") or ""
    for lsn in siblings:
        if lsn["name"] == name:
            return _error("ConflictException", 409, {"message": f"Listener with name {name} already exists in {svc['id']} service.",
                                                      "resourceId": lsn["id"], "resourceType": "LISTENER"})
        if lsn["port"] == port:
            return _error("ConflictException", 409, {"message": f"Port {port} is occupied",
                                                      "resourceId": lsn["id"], "resourceType": "LISTENER"})
    lid = _new_id("listener-")
    now = _now()
    arn = f"{svc['arn']}/listener/{lid}"
    default_id = _new_id("rule-")
    lsn = {"id": lid, "arn": arn, "name": name, "protocol": protocol, "port": port, "serviceId": svc["id"],
           "serviceArn": svc["arn"], "defaultAction": body.get("defaultAction") or {}, "createdAt": now, "lastUpdatedAt": now,
           "rules": {default_id: {"id": default_id, "arn": f"{arn}/rule/{default_id}", "name": "default", "priority": 99999,
                                  "isDefault": True, "createdAt": now, "lastUpdatedAt": now}}}
    _listeners[lid] = lsn
    _store_tags(arn, body.get("tags"))
    _remember_token("CreateListener", body.get("clientToken"), lid)
    return _json(201, _listener_view(lsn))


def _drop_listener(lid):
    lsn = _listeners.pop(lid)
    for rule in lsn["rules"].values():
        _drop(rule["arn"])
    _drop(lsn["arn"])


def _rule_view(lsn, rule, times=False, is_default=None):
    out = {"action": copy.deepcopy(rule["action"] if not rule["isDefault"] else lsn["defaultAction"]), "arn": rule["arn"]}
    if times:
        out["createdAt"] = rule["createdAt"]
    out["id"] = rule["id"]
    if is_default is not None:
        out["isDefault"] = rule["isDefault"]
    if times:
        out["lastUpdatedAt"] = rule["lastUpdatedAt"]
    if "match" in rule:
        out["match"] = copy.deepcopy(rule["match"])
    out.update({"name": rule["name"], "priority": rule["priority"]})
    return out


def _normalize_match(match):
    match = copy.deepcopy(match or {})
    if "httpMatch" in match:
        match["httpMatch"].setdefault("headerMatches", [])
    return match


def _create_rule(service_ref, listener_ref, body):
    svc, lsn, err = _resolve_listener(service_ref, listener_ref)
    if err:
        return err
    name, priority = body.get("name") or "", body.get("priority")
    for rule in lsn["rules"].values():
        if rule["priority"] == priority:
            return _error("ConflictException", 409, {"message": f"Rule with priority {priority} already exist!",
                                                      "resourceId": rule["id"], "resourceType": "RULE"})
        if rule["name"] == name:
            return _error("ConflictException", 409, {"message": f"Rule with name {name} already exists in {lsn['id']} listener.",
                                                      "resourceId": rule["id"], "resourceType": "RULE"})
    err = _action_error(body.get("action"))
    if err:
        return err
    rid = _new_id("rule-")
    now = _now()
    rule = {"id": rid, "arn": f"{lsn['arn']}/rule/{rid}", "name": name, "priority": priority, "isDefault": False,
            "match": _normalize_match(body.get("match")), "action": body.get("action") or {}, "createdAt": now, "lastUpdatedAt": now}
    lsn["rules"][rid] = rule
    _store_tags(rule["arn"], body.get("tags"))
    return _json(201, _rule_view(lsn, rule))


def _find_rule(lsn, identifier):
    return lsn["rules"].get(_id_of(identifier))


def _apply_rule_updates(lsn, updates):
    """Apply [(rule, fields)] as one change; a priority clash in the final state refuses all of it."""
    final = {r["id"]: r["priority"] for r in lsn["rules"].values()}
    for rule, fields in updates:
        if fields.get("priority") is not None:
            final[rule["id"]] = fields["priority"]
    for rule, fields in updates:
        if fields.get("priority") is not None and sum(1 for p in final.values() if p == fields["priority"]) > 1:
            return _error("ConflictException", 409, {"message": f"Rule with priority {rule['priority']} already exist!",
                                                      "resourceId": rule["id"], "resourceType": "RULE"})
    for rule, fields in updates:
        err = _action_error(fields.get("action"))
        if err:
            return err
    now = _now()
    for rule, fields in updates:
        if fields.get("priority") is not None:
            rule["priority"] = fields["priority"]
        if fields.get("match") is not None:
            rule["match"] = _normalize_match(fields["match"])
        if fields.get("action") is not None:
            rule["action"] = fields["action"]
        rule["lastUpdatedAt"] = now
    return None


def _update_rule(service_ref, listener_ref, rule_ref, body):
    svc, lsn, err = _resolve_listener(service_ref, listener_ref)
    if err:
        return err
    rule = _find_rule(lsn, rule_ref)
    if not rule:
        return _not_found("Rule", unquote(rule_ref), "RULE")
    err = _apply_rule_updates(lsn, [(rule, body)])
    return err or _json(200, _rule_view(lsn, rule, is_default=True))


def _batch_update_rules(service_ref, listener_ref, body):
    svc, lsn, err = _resolve_listener(service_ref, listener_ref)
    if err:
        return err
    updates, unsuccessful = [], []
    for item in body.get("rules") or []:
        ref = item.get("ruleIdentifier") or ""
        rule = _find_rule(lsn, ref)
        if not rule:
            unsuccessful.append({"failureMessage": f"Rule with identifier {ref} doesn't exist", "ruleIdentifier": ref})
            continue
        updates.append((rule, item))
    err = _apply_rule_updates(lsn, updates)
    if err:
        return err
    return _json(200, {"successful": [_rule_view(lsn, rule, is_default=True) for rule, _ in updates], "unsuccessful": unsuccessful})


def _rules_route(method, service_ref, listener_ref, rule_ref, body, query):
    if rule_ref is None:
        if method == "POST":
            return _create_rule(service_ref, listener_ref, body)
        if method == "PATCH":
            return _batch_update_rules(service_ref, listener_ref, body)
        if method == "GET":
            svc, lsn, err = _resolve_listener(service_ref, listener_ref)
            if err:
                return err
            items = [{"arn": r["arn"], "createdAt": r["createdAt"], "id": r["id"], "isDefault": r["isDefault"],
                      "lastUpdatedAt": r["lastUpdatedAt"], "name": r["name"], "priority": r["priority"]}
                     for r in sorted(lsn["rules"].values(), key=lambda r: r["priority"])]
            return _json(200, _page(items, query))
        return None
    if method == "PATCH":
        return _update_rule(service_ref, listener_ref, rule_ref, body)
    svc, lsn, err = _resolve_listener(service_ref, listener_ref)
    if err:
        return err
    rule = _find_rule(lsn, rule_ref)
    if not rule:
        return _not_found("Rule", unquote(rule_ref), "RULE")
    if method == "GET":
        return _json(200, _rule_view(lsn, rule, times=True, is_default=True if rule["isDefault"] else None))
    if method == "DELETE":
        lsn["rules"].pop(rule["id"])
        _drop(rule["arn"])
        return _json(204)
    return None


def _listeners_route(method, service_ref, listener_ref, body, query):
    if listener_ref is None:
        if method == "POST":
            return _create_listener(service_ref, body)
        if method == "GET":
            svc = _service(service_ref)
            if not svc:
                return _service_missing(service_ref)
            items = [{"arn": l["arn"], "createdAt": l["createdAt"], "id": l["id"], "lastUpdatedAt": l["lastUpdatedAt"],
                      "name": l["name"], "port": l["port"], "protocol": l["protocol"]}
                     for l in sorted(_listeners.values(), key=lambda l: l["createdAt"]) if l["serviceId"] == svc["id"]]
            return _json(200, _page(items, query))
        return None
    svc, lsn, err = _resolve_listener(service_ref, listener_ref)
    if err:
        return err
    if method == "GET":
        return _json(200, _listener_view(lsn, times=True))
    if method == "PATCH":
        err = _action_error(body.get("defaultAction"))
        if err:
            return err
        if body.get("defaultAction") is not None:
            lsn["defaultAction"] = body["defaultAction"]
        lsn["lastUpdatedAt"] = _now()
        return _json(200, _listener_view(lsn))
    if method == "DELETE":
        _drop_listener(lsn["id"])
        return _json(204)
    return None


# ---------------------------------------------------------------------------
# Target groups
# ---------------------------------------------------------------------------

def _target_group(identifier):
    return _target_groups.get(_id_of(identifier))


def _tg_missing(identifier):
    return _not_found("TargetGroup", unquote(identifier or ""), "TARGET_GROUP")


def _tg_service_arns(tg):
    arns = []
    for lsn in _listeners.values():
        actions = [lsn["defaultAction"]] + [r.get("action") or {} for r in lsn["rules"].values()]
        if any(t.get("targetGroupIdentifier") in (tg["id"], tg["arn"])
               for a in actions for t in (a.get("forward") or {}).get("targetGroups", [])):
            if lsn["serviceArn"] not in arns:
                arns.append(lsn["serviceArn"])
    return arns


def _tg_view(tg, status="ACTIVE", full=True):
    out = {"arn": tg["arn"], "config": copy.deepcopy(tg["config"])}
    if full:
        out["createdAt"] = tg["createdAt"]
    out["id"] = tg["id"]
    if full:
        out["lastUpdatedAt"] = tg["lastUpdatedAt"]
    out["name"] = tg["name"]
    if full:
        out["serviceArns"] = _tg_service_arns(tg)
    out.update({"status": status, "type": tg["type"]})
    return out


def _create_tg(body):
    replay = _replayed("CreateTargetGroup", body.get("clientToken"), _target_groups)
    if replay:
        return _json(201, _tg_view(replay, "CREATE_IN_PROGRESS", full=False))
    name, kind = body.get("name") or "", body.get("type") or ""
    existing = next((t for t in _target_groups.values() if t["name"] == name), None)
    if existing:
        return _error("ConflictException", 409, {"message": f"Resource with name {name} already exists in account {get_account_id()}.",
                                                  "resourceId": existing["id"], "resourceType": "TARGET_GROUP"})
    config = copy.deepcopy(body.get("config") or {})
    if kind == "IP" and any(config.get(k) is None for k in ("port", "protocol", "vpcIdentifier")):
        return _validation("config", "Config fields port|protocol|vpcIdentifier must not be null for IP Target Group", prefix=False)
    if kind == "LAMBDA":
        config.setdefault("lambdaEventStructureVersion", "V1")
    tid = _new_id("tg-")
    now = _now()
    tg = {"id": tid, "arn": _arn("targetgroup", tid), "name": name, "type": kind, "config": config,
          "createdAt": now, "lastUpdatedAt": now, "targets": []}
    _target_groups[tid] = tg
    _store_tags(tg["arn"], body.get("tags"))
    _remember_token("CreateTargetGroup", body.get("clientToken"), tid)
    return _json(201, _tg_view(tg, "CREATE_IN_PROGRESS", full=False))


def _update_tg(identifier, body):
    tg = _target_group(identifier)
    if not tg:
        return _tg_missing(identifier)
    if tg["type"] == "LAMBDA":
        return _error("ConflictException", 409, {"message": "Lambda TargetGroups do not support TargetGroup HealthCheck configuration",
                                                  "resourceId": tg["id"], "resourceType": "TARGET_GROUP"})
    tg["config"]["healthCheck"] = body.get("healthCheck") or {}
    tg["lastUpdatedAt"] = _now()
    return _json(200, _tg_view(tg, full=False))


def _delete_tg(identifier):
    tg = _target_groups.pop(_id_of(identifier), None)
    if not tg:
        return _tg_missing(identifier)
    _drop(tg["arn"])
    return _json(200, {"arn": tg["arn"], "id": tg["id"], "status": "DELETE_IN_PROGRESS"})


def _list_tgs(query):
    items = []
    for tg in sorted(_target_groups.values(), key=lambda t: t["createdAt"]):
        if query.get("targetGroupType") and tg["type"] != query["targetGroupType"]:
            continue
        if query.get("vpcIdentifier") and tg["config"].get("vpcIdentifier") != query["vpcIdentifier"]:
            continue
        item = {"arn": tg["arn"], "createdAt": tg["createdAt"], "id": tg["id"], "lastUpdatedAt": tg["lastUpdatedAt"],
                "name": tg["name"], "serviceArns": _tg_service_arns(tg), "status": "ACTIVE", "type": tg["type"]}
        for field in ("port", "protocol", "ipAddressType", "vpcIdentifier", "lambdaEventStructureVersion"):
            if tg["config"].get(field) is not None:
                item[field] = tg["config"][field]
        items.append(item)
    return _json(200, _page(items, query))


def _register_targets(tg, targets):
    successful, unsuccessful = [], []
    for target in targets:
        tid = target.get("id") or ""
        if tg["type"] == "LAMBDA":
            owner = tid.split(":")[4] if tid.count(":") >= 6 else get_account_id()
            if owner != get_account_id():
                unsuccessful.append({"failureCode": "InvalidTarget", "failureMessage": f"Lambda {tid} is not owned by account {get_account_id()}.",
                                     "id": tid})
                continue
            if tg["targets"] and all(t["id"] != tid for t in tg["targets"]):
                return None, _error("ValidationException", 400, {
                    "message": f"Target group {tg['id']} with type LAMBDA can only contain a maximum of 1 targets"})
            if not tg["targets"]:
                tg["targets"].append({"id": tid})
            successful.append({"id": tid})
            continue
        entry = {"id": tid}
        if target.get("port") is not None or tg["config"].get("port") is not None:
            entry["port"] = target.get("port") if target.get("port") is not None else tg["config"]["port"]
        if entry not in tg["targets"]:
            tg["targets"].append(entry)
        successful.append(dict(entry))
    return {"successful": successful, "unsuccessful": unsuccessful}, None


def _deregister_targets(tg, targets):
    successful, unsuccessful = [], []
    for target in targets:
        match = next((t for t in tg["targets"] if t["id"] == target.get("id")
                      and (target.get("port") is None or t.get("port") == target.get("port"))), None)
        if match:
            tg["targets"].remove(match)
            successful.append(dict(match))
        else:
            unsuccessful.append({"failureCode": "TargetNotFound", "failureMessage": "Target failed to deregister.", "id": target.get("id")})
    return {"successful": successful, "unsuccessful": unsuccessful}


def _target_summary(tg, target):
    if tg["type"] == "LAMBDA":
        return {"id": target["id"], "reasonCode": "HealthCheckNotSupported", "status": "UNAVAILABLE"}
    return {**target, "status": "UNUSED"}


def _target_groups_route(method, rest, body, query):
    if not rest:
        if method == "POST":
            return _create_tg(body)
        if method == "GET":
            return _list_tgs(query)
        return None
    parts = rest.split("/")
    tg = _target_group(parts[0])
    if not tg:
        return _tg_missing(parts[0])
    if len(parts) == 1:
        if method == "GET":
            return _json(200, _tg_view(tg))
        if method == "PATCH":
            return _update_tg(parts[0], body)
        if method == "DELETE":
            return _delete_tg(parts[0])
        return None
    if method != "POST" or len(parts) != 2:
        return None
    if parts[1] == "registertargets":
        out, err = _register_targets(tg, body.get("targets") or [])
        return err or _json(200, out)
    if parts[1] == "deregistertargets":
        return _json(200, _deregister_targets(tg, body.get("targets") or []))
    if parts[1] == "listtargets":
        wanted = {t.get("id") for t in body.get("targets") or []}
        items = [_target_summary(tg, t) for t in tg["targets"] if not wanted or t["id"] in wanted]
        return _json(200, _page(items, query))
    return None


# ---------------------------------------------------------------------------
# Service network service associations
# ---------------------------------------------------------------------------

def _svc_assoc_view(a, status="ACTIVE"):
    svc = _services.get(a["serviceId"])
    return {"arn": a["arn"], "createdAt": a["createdAt"], "createdBy": a["createdBy"],
            "dnsEntry": dict(svc["dnsEntry"]) if svc else {}, "id": a["id"], "serviceArn": a["serviceArn"],
            "serviceId": a["serviceId"], "serviceName": a["serviceName"], "serviceNetworkArn": a["serviceNetworkArn"],
            "serviceNetworkId": a["serviceNetworkId"], "serviceNetworkName": a["serviceNetworkName"], "status": status}


def _svc_assoc_missing(identifier):
    return _not_found("Association", unquote(identifier or ""), "SERVICE_NETWORK_SERVICE_ASSOCIATION")


def _create_svc_assoc(body):
    replay = _replayed("CreateServiceNetworkServiceAssociation", body.get("clientToken"), _svc_assocs)
    if replay:
        view = _svc_assoc_view(replay, "CREATE_IN_PROGRESS")
        return _json(200, {k: view[k] for k in ("arn", "createdBy", "dnsEntry", "id", "status")})
    sn_ref, svc_ref = body.get("serviceNetworkIdentifier"), body.get("serviceIdentifier")
    sn = _network(sn_ref)
    if not sn:
        return _not_found("ServiceNetwork", sn_ref, "SERVICE_NETWORK")
    svc = _service(svc_ref)
    if not svc:
        return _service_missing(svc_ref)
    if any(a["serviceNetworkId"] == sn["id"] and a["serviceId"] == svc["id"] for a in _svc_assocs.values()):
        return _error("ConflictException", 409, {"message": f"Association for {sn['arn']} and {svc['arn']} already exists.",
                                                  "resourceType": "SERVICE_NETWORK_SERVICE_ASSOCIATION"})
    aid = _new_id("snsa-")
    a = {"id": aid, "arn": _arn("servicenetworkserviceassociation", aid), "createdBy": get_account_id(), "createdAt": _now(),
         "serviceId": svc["id"], "serviceName": svc["name"], "serviceArn": svc["arn"],
         "serviceNetworkId": sn["id"], "serviceNetworkName": sn["name"], "serviceNetworkArn": sn["arn"]}
    _svc_assocs[aid] = a
    _store_tags(a["arn"], body.get("tags"))
    _remember_token("CreateServiceNetworkServiceAssociation", body.get("clientToken"), aid)
    view = _svc_assoc_view(a, "CREATE_IN_PROGRESS")
    return _json(200, {k: view[k] for k in ("arn", "createdBy", "dnsEntry", "id", "status")})


def _get_svc_assoc(identifier):
    a = _svc_assocs.get(_id_of(identifier))
    return _json(200, _svc_assoc_view(a)) if a else _svc_assoc_missing(identifier)


def _delete_svc_assoc(identifier):
    a = _svc_assocs.pop(_id_of(identifier), None)
    if not a:
        return _svc_assoc_missing(identifier)
    _drop(a["arn"])
    return _json(200, {"arn": a["arn"], "id": a["id"], "status": "DELETE_IN_PROGRESS"})


def _list_svc_assocs(query):
    items = sorted(_svc_assocs.values(), key=lambda a: a["createdAt"])
    if query.get("serviceNetworkIdentifier"):
        ref = _id_of(query["serviceNetworkIdentifier"])
        items = [a for a in items if ref in (a["serviceNetworkId"], a["serviceNetworkName"])]
    if query.get("serviceIdentifier"):
        ref = _id_of(query["serviceIdentifier"])
        items = [a for a in items if ref in (a["serviceId"], a["serviceName"])]
    return _json(200, _page([_svc_assoc_view(a) for a in items], query))


# ---------------------------------------------------------------------------
# Resource policies
# ---------------------------------------------------------------------------

def _resource_policy_target(arn):
    if not re.fullmatch(_RESOURCE_POLICY_PATTERN, arn):
        return None, _validation("resourceArn", f"Value '{arn}' at 'resourceArn' failed to satisfy constraint: Member must "
                                                f"satisfy regular expression pattern: {_RESOURCE_POLICY_PATTERN}")
    rid = _id_of(arn)
    if rid.startswith("svc-"):
        return (rid, None) if rid in _services else (None, _service_missing(arn))
    if rid.startswith("sn-"):
        return (rid, None) if rid in _networks else (None, _not_found("ServiceNetwork", arn, "SERVICE_NETWORK"))
    return None, _not_found("ResourceConfiguration", arn, "RESOURCE_CONFIGURATION")


def _resource_policy_route(method, arn, body):
    rid, err = _resource_policy_target(arn)
    if err:
        return err
    if method == "PUT":
        policy = body.get("policy") or ""
        try:
            if not isinstance(json.loads(policy), dict):
                raise ValueError
        except ValueError:
            return _error("ValidationException", 400, {
                "fieldList": [{"message": "Not a valid policy", "name": "policy"}], "message": "Not a valid policy"})
        _resource_policies[rid] = policy
        return _json(200, {})
    if method == "GET":
        policy = _resource_policies.get(rid)
        return _json(200, {"policy": policy} if policy is not None else {})
    if method == "DELETE":
        _resource_policies.pop(rid, None)
        return _json(204)
    return None


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

def _resource_exists(arn):
    rid = _id_of(arn)
    if rid.startswith("rule-"):
        return any(r["arn"] == arn for lsn in _listeners.values() for r in lsn["rules"].values())
    return any(rid in store and store[rid]["arn"] == arn
               for store in (_networks, _vpc_assocs, _log_subs, _services, _listeners, _target_groups, _svc_assocs))


def _tags_route(method, arn, body, query_params):
    if not _resource_exists(arn):
        return _error("NotFoundException", 404, {"message": "Resource was not found"})
    if method == "GET":
        return _json(200, {"tags": dict(_tags.get(arn, {}))})
    if method == "POST":
        _tags[arn] = {**_tags.get(arn, {}), **(body.get("tags") or {})}
        return _json(204)
    if method == "DELETE":
        keys = query_params.get("tagKeys") or []
        keys = keys if isinstance(keys, list) else [keys]
        _tags[arn] = {k: v for k, v in _tags.get(arn, {}).items() if k not in keys}
        return _json(204)
    return None


# ---------------------------------------------------------------------------
# Dispatch
# ---------------------------------------------------------------------------

async def handle_request(method, path, headers, body_bytes, query_params):
    try:
        body = json.loads(body_bytes) if body_bytes else {}
    except json.JSONDecodeError:
        body = {}
    query = {k: (v[0] if isinstance(v, list) and len(v) == 1 else v) for k, v in query_params.items()}
    parts = [p for p in path.split("/") if p]
    head = parts[0] if parts else ""
    rest = "/".join(parts[1:])

    if head == "tags" and rest:
        response = _tags_route(method, unquote(rest), body, query_params)
        if response:
            return response
    routes = {
        "servicenetworks": (_list_networks, _create_network, _get_network, _update_network, _delete_network),
        "servicenetworkvpcassociations": (_list_assocs, _create_assoc, _get_assoc, _update_assoc, _delete_assoc),
        "accesslogsubscriptions": (_list_subs, _create_sub, _get_sub, _update_sub, _delete_sub),
        "servicenetworkserviceassociations": (_list_svc_assocs, _create_svc_assoc, _get_svc_assoc, None, _delete_svc_assoc),
    }
    if head == "services":
        if len(parts) <= 2:
            routes["services"] = (_list_services, _create_service, _get_service, _update_service, _delete_service)
        elif parts[2] == "listeners":
            listener_ref = parts[3] if len(parts) > 3 else None
            if len(parts) <= 4:
                response = _listeners_route(method, parts[1], listener_ref, body, query)
            elif parts[4] == "rules" and len(parts) <= 6:
                response = _rules_route(method, parts[1], listener_ref, parts[5] if len(parts) > 5 else None, body, query)
            else:
                response = None
            if response:
                return response
    if head == "targetgroups":
        response = _target_groups_route(method, rest, body, query)
        if response:
            return response
    if head == "resourcepolicy" and rest:
        response = _resource_policy_route(method, unquote(rest), body)
        if response:
            return response
    if head in routes:
        list_fn, create_fn, get_fn, update_fn, delete_fn = routes[head]
        if not rest:
            if method == "GET":
                return list_fn(query)
            if method == "POST":
                return create_fn(body)
        else:
            if method == "GET":
                return get_fn(rest)
            if method == "PATCH" and update_fn:
                return update_fn(rest, body)
            if method == "DELETE":
                return delete_fn(rest)

    if head == "authpolicy" and rest:
        if method == "PUT":
            return _put_policy(rest, body)
        if method == "GET":
            return _get_policy(rest)
        if method == "DELETE":
            return _delete_policy(rest)
    return _error("UnknownOperationException", 404, {"message": f"No operation for {method} {path}"})
