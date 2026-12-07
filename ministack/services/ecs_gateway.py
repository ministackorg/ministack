# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""ECS gateways, gateway routes and Express gateway services.

A gateway is a host-shared Application Load Balancer. Each route and each
Express service gets a host-header rule on it, built in the ALB emulator, so
the serviceUrl / endpoint answers real traffic from the service's tasks.
"""

import base64
import copy
import json
import re
import secrets
import uuid

from ministack.core.responses import (
    AccountRegionScopedDict,
    error_response_json,
    get_account_id,
    get_region,
    json_response,
)

_gateways = AccountRegionScopedDict()      # gateway arn -> record
_tokens = AccountRegionScopedDict()        # clientToken -> gateway arn
_associations = AccountRegionScopedDict()  # "gatewayArn|clusterArn" -> record
_routes = AccountRegionScopedDict()        # route arn -> record
_express = AccountRegionScopedDict()       # service arn -> record

_NO_GATEWAY = "You are not authorized to perform this operation on the specified gateway, or it does not exist."
_GATEWAY_STATUSES = ("ACTIVE", "UPDATE_IN_PROGRESS", "UPDATE_COMPLETE", "UPDATE_FAILED", "DELETED")
_ROUTE_STATUSES = ("ACTIVE", "CREATE_IN_PROGRESS", "CREATE_FAILED", "UPDATE_IN_PROGRESS",
                   "UPDATE_FAILED", "DELETE_IN_PROGRESS", "DELETE_FAILED")
_HTTP_DESYNC = ("monitor", "defensive", "strictest")
_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]*$")
_ROUTE_ARN_RE = re.compile(r"^arn:aws[a-z-]*:ecs:[a-z0-9-]+:\d{12}:gateway-route/[^/]+/[^/]+/[^/]+$")
_FARGATE_CPU = ("256", "512", "1024", "2048", "4096", "8192", "16384")
_RULE_PRIORITY = 44990


def _ecs():
    from ministack.services import ecs
    return ecs


def _err(code, message, status=400):
    return error_response_json(code, message, status)


def _invalid(message):
    return _err("InvalidParameterException", message)


def _arn(resource):
    return f"arn:aws:ecs:{get_region()}:{get_account_id()}:{resource}"


def reset():
    _gateways.clear()
    _tokens.clear()
    _associations.clear()
    _routes.clear()
    _express.clear()


def get_state():
    return {"gateways": copy.deepcopy(_gateways), "tokens": copy.deepcopy(_tokens),
            "associations": copy.deepcopy(_associations), "routes": copy.deepcopy(_routes),
            "express": copy.deepcopy(_express)}


def load_persisted_state(data):
    if not data:
        return
    _gateways.update(data.get("gateways", {}))
    _tokens.update(data.get("tokens", {}))
    _associations.update(data.get("associations", {}))
    _routes.update(data.get("routes", {}))
    _express.update(data.get("express", {}))


# ---------------------------------------------------------------------------
# Paging
# ---------------------------------------------------------------------------

def _page(items, data, token_code="ClientException", max_check=True):
    max_results = data.get("maxResults")
    if max_check and max_results is not None and not 1 <= int(max_results) <= 100:
        return None, None, _err("ClientException", "maxResults must be between 1 and 100")
    start = 0
    token = data.get("nextToken")
    if token:
        try:
            start = int(json.loads(base64.urlsafe_b64decode(token.encode()))["o"])
        except Exception:
            return None, None, _err(token_code, "Invalid nextToken")
    size = int(max_results) if max_results else 100
    page = items[start:start + size]
    nxt = None
    if start + size < len(items):
        nxt = base64.urlsafe_b64encode(json.dumps({"o": start + size}).encode()).decode()
    return page, nxt, None


def _with_token(body, nxt):
    if nxt:
        body["nextToken"] = nxt
    return json_response(body)


# ---------------------------------------------------------------------------
# Gateway lookup
# ---------------------------------------------------------------------------

def _find_gateway(ref):
    """(record, missing_by_arn): record is None when the gateway does not exist."""
    ref = ref or ""
    if ref.startswith("arn:"):
        return _gateways.get(ref), True
    for gw in _gateways.values():
        if gw["name"] == ref:
            return gw, False
    return None, False


def _gateway_or_error(ref, by_arn_error):
    gw, by_arn = _find_gateway(ref)
    if gw:
        return gw, None
    if not by_arn:
        return None, _err("AccessDeniedException", _NO_GATEWAY)
    return None, by_arn_error(ref)


def _gateway_not_found(ref):
    return _err("GatewayNotFoundException", f"Gateway not found: {ref}")


def _cluster(ref):
    """(cluster name, cluster record) or (name, None) when it does not exist."""
    ecs = _ecs()
    name = ecs._resolve_cluster_name(ref or "default")
    return name, ecs._clusters.get(name) if name else None


def _gateway_view(gw):
    out = {k: copy.deepcopy(v) for k, v in gw.items() if not k.startswith("_")}
    out["tags"] = copy.deepcopy(_ecs()._tags.get(gw["gatewayArn"], []))
    return out


def _gateway_summary(gw, status=None):
    return {"gatewayArn": gw["gatewayArn"], "name": gw["name"], "status": status or gw["status"]}


def _validate_shared(shared):
    if "maxAlbCount" in shared and int(shared["maxAlbCount"]) < 1:
        return _invalid(f"maxAlbCount must be at least 1, got {shared['maxAlbCount']}")
    if "httpDesync" in shared and shared["httpDesync"] not in _HTTP_DESYNC:
        return _invalid(f"Invalid httpDesync '{shared['httpDesync']}'. Valid values are: [monitor, defensive, strictest]")
    return None


def _subnet_zones(subnets):
    """The Availability Zones of the subnets, or None when any subnet is unknown here."""
    from ministack.services import ec2
    zones = []
    for sid in subnets:
        subnet = ec2._subnets.get(sid)
        if not subnet:
            return None
        zones.append(subnet.get("AvailabilityZone"))
    return zones


# ---------------------------------------------------------------------------
# Gateways
# ---------------------------------------------------------------------------

def create_gateway(data):
    cfg = data.get("configuration")
    if cfg is None:
        return _err("ServerException", "Service Unavailable. Please try again later.", 500)
    shared = cfg.get("hostSharedAlb") if isinstance(cfg, dict) else None
    if not isinstance(shared, dict):
        return _invalid("configuration.hostSharedAlb is required; HOST_SHARED_ALB is the only supported configuration type")
    name = data.get("name") or ""
    if len(name) > 255:
        return _invalid("gatewayName must not exceed 255 characters")
    if not _NAME_RE.match(name):
        return _invalid("gatewayName must start with a letter and contain only alphanumeric characters, hyphens, and underscores")
    tags = data.get("tags") or []
    if len(tags) > 49:
        return _invalid(f"Number of tags must be less than or equal to 49, but {len(tags)} were provided")
    protocol, port = shared.get("protocol", "HTTPS"), shared.get("port", 443)
    if (protocol, port) != ("HTTPS", 443):
        return _invalid(f"Only HTTPS on port 443 is currently supported, got protocol '{protocol}', port {port}")
    err = _validate_shared(shared)
    if err:
        return err
    network = shared.get("networkConfiguration") or {}
    subnets = list(network.get("subnets") or [])
    zones = _subnet_zones(subnets)
    if zones is not None and len(set(zones)) == 1:
        return _invalid("At least two subnets in two different Availability Zones must be specified, "
                        f"but the provided subnets are in only one: '{zones[0]}'")

    token = data.get("clientToken")
    if token and token in _tokens and _tokens[token] in _gateways:
        return json_response(_gateway_summary(_gateways[_tokens[token]]))
    existing, _ = _find_gateway(name)
    if existing:
        return _invalid("The provided clientToken is not idempotent with a previous request. "
                        f"A gateway with name {name} already exists. Resource: {existing['gatewayArn']}")

    arn = _arn(f"gateway/{name}/{uuid.uuid4()}")
    now = _ecs()._iso()
    net = {}
    if network.get("inboundSecurityGroup"):
        net["inboundSecurityGroup"] = network["inboundSecurityGroup"]
    net["subnets"] = subnets
    net["ipAddressType"] = network.get("ipAddressType", "ipv4")
    scheme = shared.get("scheme", "internet-facing")
    alb = {"networkConfiguration": net, "scheme": scheme}
    for field in ("accessLogs", "webACLArn"):
        if shared.get(field):
            alb[field] = shared[field]
    alb.update({"port": 443, "protocol": "HTTPS", "maxAlbCount": int(shared.get("maxAlbCount", 10)),
                "currentAlbCount": 0, "httpDesync": shared.get("httpDesync", "defensive")})
    if shared.get("testTrafficRules"):
        alb["testTrafficRules"] = shared["testTrafficRules"]
    gw = {
        "gatewayArn": arn,
        "name": name,
        "status": "ACTIVE",
        "infrastructureRoleArn": data.get("infrastructureRoleArn"),
        "deletionProtection": data.get("deletionProtection", True),
        "configuration": {"hostSharedAlb": alb},
        "accessType": "PRIVATE" if scheme == "internal" else "PUBLIC",
        "propagateTags": data.get("propagateTags", "GATEWAY"),
        "createdAt": now,
        "updatedAt": now,
    }
    _gateways[arn] = gw
    if token:
        _tokens[token] = arn
    if tags:
        _ecs()._tags[arn] = list(tags)
    return json_response(_gateway_summary(gw))


def describe_gateway(data):
    ref = data.get("gateway", "")
    gw, err = _gateway_or_error(ref, lambda r: _err(
        "ClientException", f"No gateway found with name {r.split('/')[1] if r.count('/') >= 2 else r} "
                           f"for account {get_account_id()}"))
    if err:
        return err
    return json_response({"gateway": _gateway_view(gw)})


def update_gateway(data):
    gw, err = _gateway_or_error(data.get("gateway", ""), _gateway_not_found)
    if err:
        return err
    if not (data.get("infrastructureRoleArn") or "").strip():
        return _invalid("infrastructureRoleArn is required and cannot be blank")
    cfg = data.get("configuration")
    if cfg is None:
        return _invalid("configuration is required")
    shared = cfg.get("hostSharedAlb") if isinstance(cfg, dict) else None
    if not isinstance(shared, dict):
        return _invalid("configuration.hostSharedAlb is required; HOST_SHARED_ALB is the only supported configuration type")
    err = _validate_shared(shared)
    if err:
        return err
    # Every updatable member is replaced; one left out returns to its default.
    alb = gw["configuration"]["hostSharedAlb"]
    net = alb["networkConfiguration"]
    inbound = (shared.get("networkConfiguration") or {}).get("inboundSecurityGroup")
    alb["networkConfiguration"] = {**({"inboundSecurityGroup": inbound} if inbound else {}),
                                   "subnets": net.get("subnets", []), "ipAddressType": net.get("ipAddressType", "ipv4")}
    for field in ("accessLogs", "webACLArn", "testTrafficRules"):
        if shared.get(field):
            alb[field] = shared[field]
        else:
            alb.pop(field, None)
    alb["maxAlbCount"] = int(shared.get("maxAlbCount", 10))
    alb["httpDesync"] = shared.get("httpDesync", "defensive")
    gw["infrastructureRoleArn"] = data["infrastructureRoleArn"]
    if "deletionProtection" in data:
        gw["deletionProtection"] = bool(data["deletionProtection"])
    gw["propagateTags"] = data.get("propagateTags", "GATEWAY")
    gw["status"] = "UPDATE_COMPLETE"
    gw["updatedAt"] = _ecs()._iso()
    return json_response(_gateway_summary(gw, "UPDATE_IN_PROGRESS"))


def delete_gateway(data):
    gw, err = _gateway_or_error(data.get("gateway", ""), _gateway_not_found)
    if err:
        return err
    if gw.get("deletionProtection"):
        return _err("ClientException", "Gateway has deletion protection enabled. Disable it before deleting.")
    if any(a["gatewayArn"] == gw["gatewayArn"] for a in _associations.values()):
        return _err("ClientException", "Cannot delete gateway with active cluster associations. Disassociate all clusters first.")
    _teardown_gateway_alb(gw)
    _gateways.pop(gw["gatewayArn"], None)
    for token, arn in list(_tokens.items()):
        if arn == gw["gatewayArn"]:
            _tokens.pop(token, None)
    _ecs()._tags.pop(gw["gatewayArn"], None)
    return json_response(_gateway_summary(gw, "DELETED"))


def list_gateways(data):
    names = data.get("names") or []
    if len(names) > 10:
        return _invalid("Names filter exceeds maximum length of 10")
    statuses = data.get("status") or []
    for s in statuses:
        if s not in _GATEWAY_STATUSES:
            return _err("ClientException", f"Invalid status filter value: {s}")
    items = sorted(_gateways.values(), key=lambda g: g["createdAt"])
    if names:
        items = [g for g in items if g["name"] in names or g["gatewayArn"] in names]
    if statuses:
        items = [g for g in items if g["status"] in statuses]
    page, nxt, err = _page(items, data)
    if err:
        return err
    return _with_token({"gateways": [{**_gateway_summary(g), "createdAt": g["createdAt"]} for g in page]}, nxt)


def describe_gateway_resources(data):
    gw, err = _gateway_or_error(data.get("gateway", ""), lambda r: _err(
        "ServerException", "Service Unavailable. Please try again later.", 500))
    if err:
        return err
    resources = []
    lb = gw.get("_alb")
    if lb:
        resources.append({"loadBalancerArn": lb["loadBalancerArn"], "listenerArn": lb["listenerArn"],
                          "gatewayRouteArns": [r["gatewayRouteArn"] for r in _routes.values()
                                               if r["gatewayArn"] == gw["gatewayArn"]]})
    page, nxt, err = _page(resources, data, token_code="InvalidParameterException", max_check=False)
    if err:
        return err
    return _with_token({"gatewayResources": {"gatewayArn": gw["gatewayArn"], "resources": {"hostSharedAlb": page}}}, nxt)


# ---------------------------------------------------------------------------
# Cluster associations
# ---------------------------------------------------------------------------

def _assoc_key(gateway_arn, cluster_arn):
    return f"{gateway_arn}|{cluster_arn}"


def associate_gateway_with_cluster(data):
    gw, err = _gateway_or_error(data.get("gateway", ""), _gateway_not_found)
    if err:
        return err
    cluster_name, cluster = _cluster(data.get("cluster"))
    if not cluster:
        return _err("ClusterNotFoundException", "Cluster not found.")
    key = _assoc_key(gw["gatewayArn"], cluster["clusterArn"])
    if key not in _associations:
        _associations[key] = {"gatewayArn": gw["gatewayArn"], "clusterArn": cluster["clusterArn"], "status": "ACTIVE"}
        _sync_cluster_routes(cluster_name)
    return json_response(dict(_associations[key]))


def disassociate_gateway_from_cluster(data):
    gw, err = _gateway_or_error(data.get("gateway", ""), _gateway_not_found)
    if err:
        return err
    cluster_name, cluster = _cluster(data.get("cluster"))
    cluster_arn = cluster["clusterArn"] if cluster else _arn(f"cluster/{cluster_name or data.get('cluster')}")
    key = _assoc_key(gw["gatewayArn"], cluster_arn)
    if key not in _associations:
        return json_response({"gatewayArn": gw["gatewayArn"], "clusterArn": cluster_arn, "status": "INACTIVE"})
    _associations.pop(key)
    had_routes = any(r["gatewayArn"] == gw["gatewayArn"] and r["clusterArn"] == cluster_arn for r in _routes.values())
    _sync_cluster_routes(cluster_name)
    return json_response({"gatewayArn": gw["gatewayArn"], "clusterArn": cluster_arn,
                          "status": "DISASSOCIATING" if had_routes else "INACTIVE"})


def list_gateway_cluster_associations(data):
    items = list(_associations.values())
    if data.get("gateway"):
        gw, err = _gateway_or_error(data["gateway"], lambda r: _err("AccessDeniedException", _NO_GATEWAY))
        if err:
            return err
        items = [a for a in items if a["gatewayArn"] == gw["gatewayArn"]]
    if data.get("cluster"):
        _name, cluster = _cluster(data["cluster"])
        items = [a for a in items if cluster and a["clusterArn"] == cluster["clusterArn"]]
    if data.get("status"):
        items = [a for a in items if a["status"] in data["status"]]
    page, nxt, err = _page(items, data)
    if err:
        return err
    return _with_token({"gatewayClusterAssociations": [dict(a) for a in page]}, nxt)


# ---------------------------------------------------------------------------
# Gateway routes (CreateService / UpdateService gatewayConnectors)
# ---------------------------------------------------------------------------

def validate_connectors(cluster_arn, task_def, connectors):
    """The error CreateService / UpdateService answers for these gatewayConnectors, or None."""
    if not connectors:
        return None
    if not any(a["clusterArn"] == cluster_arn and a["status"] == "ACTIVE" for a in _associations.values()):
        return _invalid(f"gatewayConnectors were specified but no gateways are associated with cluster {cluster_arn}")
    names = {pm.get("name") for c in (task_def or {}).get("containerDefinitions", [])
             for pm in c.get("portMappings", []) if pm.get("name")}
    for connector in connectors:
        if connector.get("portName") not in names:
            return _invalid(f"portName '{connector.get('portName')}' not found in task definition portMappings")
    return None


def _container_port(svc, port_name):
    ecs = _ecs()
    td = ecs._task_defs.get(ecs._resolve_td_key(svc.get("taskDefinition", "")) or "", {})
    for c in td.get("containerDefinitions", []):
        for pm in c.get("portMappings", []):
            if pm.get("name") == port_name:
                return int(pm.get("containerPort", 80))
    return 80


def _url_prefix(name):
    return re.sub(r"[^a-z0-9]", "", (name or "").lower())[:2] or "sv"


def _sync_cluster_routes(cluster_name):
    ecs = _ecs()
    for key, svc in list(ecs._services.items()):
        if key.startswith(f"{cluster_name}/") and svc.get("_gateway_connectors") is not None:
            sync_service_routes(cluster_name, svc)


def sync_service_routes(cluster_name, svc):
    """Bring the service's gateway routes in line with its connectors and the cluster's gateways."""
    ecs = _ecs()
    connectors = (svc.get("_gateway_connectors") or []) if svc.get("status") == "ACTIVE" else []
    gateways = [a["gatewayArn"] for a in _associations.values()
                if a["clusterArn"] == svc["clusterArn"] and a["status"] == "ACTIVE" and a["gatewayArn"] in _gateways]
    wanted = {(g, c["portName"]) for g in gateways for c in connectors}
    have = {(r["gatewayArn"], r["serviceContainerPortName"]): r for r in _routes.values()
            if r["serviceArn"] == svc["serviceArn"]}
    for key, route in have.items():
        if key not in wanted:
            _remove_route(svc, route)
    for gateway_arn, port_name in sorted(wanted - set(have)):
        _add_route(svc, _gateways[gateway_arn], port_name)
    ecs._sync_service_targets(cluster_name, svc)


def _add_route(svc, gw, port_name):
    lb = _ensure_gateway_alb(gw)
    host = f"{_url_prefix(svc['serviceName'])}-{uuid.uuid4().hex}.ecs.{get_region()}.on.aws"
    port = _container_port(svc, port_name)
    tg_arn = _alb_target_group(gw["configuration"]["hostSharedAlb"]["networkConfiguration"]["subnets"], port)
    priority = _RULE_PRIORITY - sum(1 for r in _routes.values() if r["gatewayArn"] == gw["gatewayArn"])
    rule_arn = _alb_rule(lb["listenerArn"], priority, host, tg_arn)
    route_arn = _arn(f"gateway-route/{gw['name']}/{gw['gatewayArn'].rsplit('/', 1)[1]}/{uuid.uuid4()}")
    _routes[route_arn] = {
        "gatewayRouteArn": route_arn,
        "gatewayArn": gw["gatewayArn"],
        "clusterArn": svc["clusterArn"],
        "serviceArn": svc["serviceArn"],
        "serviceContainerPortName": port_name,
        "status": "ACTIVE",
        "_serviceUrl": f"https://{host}",
        "_listenerRuleArn": rule_arn,
        "_targetGroupArn": tg_arn,
    }
    svc.setdefault("_gateway_lbs", []).append({"targetGroupArn": tg_arn, "containerPort": port})


def _remove_route(svc, route):
    from ministack.services import alb
    _routes.pop(route["gatewayRouteArn"], None)
    svc["_gateway_lbs"] = [lb for lb in svc.get("_gateway_lbs") or [] if lb["targetGroupArn"] != route["_targetGroupArn"]]
    alb._delete_rule({"RuleArn": route["_listenerRuleArn"]})
    alb._delete_tg({"TargetGroupArn": route["_targetGroupArn"]})
    gw = _gateways.get(route["gatewayArn"])
    if gw and not any(r["gatewayArn"] == gw["gatewayArn"] for r in _routes.values()):
        _teardown_gateway_alb(gw)


def _route_summary(route):
    return {k: v for k, v in route.items() if not k.startswith("_")}


def list_gateway_routes(data):
    statuses = data.get("status") or []
    for s in statuses:
        if s not in _ROUTE_STATUSES:
            return _err("ClientException", f"Invalid status filter value: {s}")
    items = list(_routes.values())
    if data.get("gateway"):
        gw, err = _gateway_or_error(data["gateway"], _gateway_not_found)
        if err:
            return err
        items = [r for r in items if r["gatewayArn"] == gw["gatewayArn"]]
    if data.get("cluster"):
        _name, cluster = _cluster(data["cluster"])
        items = [r for r in items if cluster and r["clusterArn"] == cluster["clusterArn"]]
    if data.get("service"):
        ref = data["service"]
        items = [r for r in items if r["serviceArn"] == ref or r["serviceArn"].rsplit("/", 1)[1] == ref]
    if data.get("serviceContainerPortName"):
        items = [r for r in items if r["serviceContainerPortName"] == data["serviceContainerPortName"]]
    if statuses:
        items = [r for r in items if r["status"] in statuses]
    page, nxt, err = _page(items, data)
    if err:
        return err
    return _with_token({"gatewayRoutes": [_route_summary(r) for r in page]}, nxt)


def describe_gateway_route(data):
    arn = data.get("gatewayRouteArn") or ""
    if not _ROUTE_ARN_RE.match(arn):
        return _invalid("The gateway route ARN is invalid")
    route = _routes.get(arn)
    if not route:
        return _err("ResourceNotFoundException", "Gateway route not found.")
    gw = _gateways.get(route["gatewayArn"]) or {}
    lb = gw.get("_alb") or {}
    return json_response({"gatewayRoute": {
        "gatewayRouteArn": arn,
        "serviceArn": route["serviceArn"],
        "serviceContainerPortName": route["serviceContainerPortName"],
        "status": route["status"],
        "serviceUrl": route["_serviceUrl"],
        "resources": {"hostSharedAlb": [{"loadBalancerArn": lb.get("loadBalancerArn"),
                                         "listenerArn": lb.get("listenerArn"),
                                         "listenerRuleArn": route["_listenerRuleArn"]}]},
    }})


# ---------------------------------------------------------------------------
# Load balancer plumbing (built in the ALB emulator)
# ---------------------------------------------------------------------------

def _vpc_of(subnets):
    from ministack.services import ec2
    for sid in subnets or []:
        subnet = ec2._subnets.get(sid)
        if subnet and subnet.get("VpcId"):
            return subnet["VpcId"]
    return None


def _alb_create(name, scheme, ip_type, subnets, tags):
    from ministack.services import alb
    params = {"Name": name, "Type": "application", "Scheme": scheme, "IpAddressType": ip_type}
    vpc = _vpc_of(subnets)
    if vpc:
        params["VpcId"] = vpc
    for i, sid in enumerate(subnets or [], 1):
        params[f"Subnets.member.{i}"] = sid
    for i, (k, v) in enumerate(tags, 1):
        params[f"Tags.member.{i}.Key"] = k
        params[f"Tags.member.{i}.Value"] = v
    alb._create_lb(params)
    lb_arn = next(lb["LoadBalancerArn"] for lb in alb._lbs.values() if lb["LoadBalancerName"] == name)
    alb._create_listener({
        "LoadBalancerArn": lb_arn, "Protocol": "HTTPS", "Port": "443",
        "DefaultActions.member.1.Type": "fixed-response",
        "DefaultActions.member.1.FixedResponseConfig.StatusCode": "404",
        "DefaultActions.member.1.FixedResponseConfig.ContentType": "text/plain",
        "DefaultActions.member.1.FixedResponseConfig.MessageBody": "Not Found",
    })
    listener_arn = next(l["ListenerArn"] for l in alb._listeners.values() if l["LoadBalancerArn"] == lb_arn)
    return {"loadBalancerArn": lb_arn, "listenerArn": listener_arn}


def _alb_target_group(subnets, port):
    from ministack.services import alb
    name = f"ecs-gateway-tg-{secrets.token_hex(9)[:17]}"
    params = {"Name": name, "Protocol": "HTTP", "Port": str(port), "TargetType": "ip"}
    vpc = _vpc_of(subnets)
    if vpc:
        params["VpcId"] = vpc
    alb._create_tg(params)
    return next(tg["TargetGroupArn"] for tg in alb._tgs.values() if tg["TargetGroupName"] == name)


def _alb_rule(listener_arn, priority, host, tg_arn):
    from ministack.services import alb
    before = {r["RuleArn"] for r in alb._rules.values()}
    alb._create_rule({
        "ListenerArn": listener_arn, "Priority": str(priority),
        "Conditions.member.1.Field": "host-header",
        "Conditions.member.1.Values.member.1": host,
        "Actions.member.1.Type": "forward",
        "Actions.member.1.TargetGroupArn": tg_arn,
    })
    return next(r["RuleArn"] for r in alb._rules.values() if r["RuleArn"] not in before)


def _alb_delete(lb):
    from ministack.services import alb
    listener_arn = lb.get("listenerArn")
    for rule_arn in [r["RuleArn"] for r in alb._rules.values() if r.get("ListenerArn") == listener_arn]:
        alb._rules.pop(rule_arn, None)
        alb._tags.pop(rule_arn, None)
    alb._delete_listener({"ListenerArn": listener_arn})
    alb._delete_lb({"LoadBalancerArn": lb["loadBalancerArn"]})


def _ensure_gateway_alb(gw):
    if gw.get("_alb"):
        return gw["_alb"]
    alb_cfg = gw["configuration"]["hostSharedAlb"]
    tags = [("aws:ecs:gateway-arn", gw["gatewayArn"]), ("AmazonECSManaged", "true")]
    if gw.get("propagateTags") == "GATEWAY":
        tags += [(t["key"], t["value"]) for t in _ecs()._tags.get(gw["gatewayArn"], [])]
    gw["_alb"] = _alb_create(f"ecs-gateway-alb-{str(uuid.uuid4())[:16]}", alb_cfg["scheme"],
                             alb_cfg["networkConfiguration"].get("ipAddressType", "ipv4"),
                             alb_cfg["networkConfiguration"].get("subnets"), tags)
    alb_cfg["currentAlbCount"] = 1
    return gw["_alb"]


def _teardown_gateway_alb(gw):
    lb = gw.pop("_alb", None)
    if lb:
        _alb_delete(lb)
    gw["configuration"]["hostSharedAlb"]["currentAlbCount"] = 0


# ---------------------------------------------------------------------------
# Express gateway services
# ---------------------------------------------------------------------------

def _service_arn_error(arn):
    if not (arn or "").startswith("arn:"):
        return _invalid(f"ServiceArn is not valid: ARNs must start with 'arn:': {arn}")
    return None


def _cpu_error(cpu):
    if cpu is None or str(cpu) in _FARGATE_CPU:
        return None
    try:
        return _invalid(f"Invalid vCPU {float(cpu) / 1024}")
    except (TypeError, ValueError):
        return _invalid(f"Invalid vCPU {cpu}")


def _express_task_definition(rec, cfg):
    ecs = _ecs()
    container = cfg["primaryContainer"]
    logs = container.get("awsLogsConfiguration") or {}
    cdef = {
        "name": "Main",
        "image": container["image"],
        "essential": True,
        "portMappings": [{"name": "http", "containerPort": container.get("containerPort", 80), "protocol": "tcp"}],
        "environment": container.get("environment") or [],
        "logConfiguration": {"logDriver": "awslogs", "options": {
            "awslogs-group": logs.get("logGroup"), "awslogs-region": get_region(),
            "awslogs-stream-prefix": logs.get("logStreamPrefix", "ecs")}},
    }
    for field in ("command", "secrets", "repositoryCredentials"):
        if container.get(field):
            cdef[field] = container[field]
    td = {
        "family": f"{rec['_clusterName']}-{rec['serviceName']}",
        "requiresCompatibilities": ["FARGATE"],
        "networkMode": "awsvpc",
        "cpu": cfg["cpu"],
        "memory": cfg["memory"],
        "runtimePlatform": {"cpuArchitecture": cfg["cpuArchitecture"], "operatingSystemFamily": "LINUX"},
        "containerDefinitions": [cdef],
    }
    if cfg.get("executionRoleArn"):
        td["executionRoleArn"] = cfg["executionRoleArn"]
    if cfg.get("taskRoleArn"):
        td["taskRoleArn"] = cfg["taskRoleArn"]
    status, _h, body = ecs._register_task_definition(td)
    return json.loads(body)["taskDefinition"]["taskDefinitionArn"]


def _revision_arn(rec, svc):
    deployment = (svc.get("deployments") or [{}])[0].get("id", "")
    rid = "".join(ch for ch in deployment.split("/")[-1] if ch.isdigit()) or str(secrets.randbits(62))
    return _arn(f"service-revision/{rec['_clusterName']}/{rec['serviceName']}/{rid}")


def _express_view(rec, include_tags):
    out = {"cluster": rec["cluster"], "serviceName": rec["serviceName"], "serviceArn": rec["serviceArn"]}
    if rec["status"]["statusCode"] == "ACTIVE":
        out["infrastructureRoleArn"] = rec["infrastructureRoleArn"]
    out["status"] = dict(rec["status"])
    out["activeConfigurations"] = copy.deepcopy(rec["activeConfigurations"])
    if include_tags:
        out["tags"] = copy.deepcopy(_ecs()._tags.get(rec["serviceArn"], []))
    out["createdAt"] = rec["createdAt"]
    if rec["status"]["statusCode"] == "ACTIVE":
        out["updatedAt"] = rec["updatedAt"]
    return out


def create_express_gateway_service(data):
    ecs = _ecs()
    container = data.get("primaryContainer") or {}
    if not container.get("image"):
        return _invalid("PrimaryContainer Image must be provided.")
    cluster_ref = data.get("cluster") or "default"
    cluster_name, cluster = _cluster(cluster_ref)
    if not cluster and cluster_ref == "default":
        ecs._create_cluster({"clusterName": "default"})
        cluster_name, cluster = _cluster("default")
    if not cluster:
        return _err("ClusterNotFoundException", "Cluster not found.")
    err = _cpu_error(data.get("cpu"))
    if err:
        return err
    name = data.get("serviceName") or f"express-{secrets.token_hex(4)}"
    existing = ecs._services.get(f"{cluster_name}/{name}")
    if existing and existing.get("status") == "ACTIVE":
        return _invalid("Creation of service was not idempotent.")

    service_arn = _arn(f"service/{cluster_name}/{name}")
    host = f"{_url_prefix(name)}-{uuid.uuid4().hex}.ecs.{get_region()}.on.aws"
    primary = {"image": container["image"], "containerPort": container.get("containerPort", 80),
               "awsLogsConfiguration": container.get("awsLogsConfiguration") or {
                   "logGroup": f"/aws/ecs/{cluster_name}/{name}-{secrets.token_hex(2)}", "logStreamPrefix": "ecs"}}
    for field in ("repositoryCredentials", "command", "environment", "secrets"):
        if container.get(field):
            primary[field] = container[field]
    network = data.get("networkConfiguration") or {}
    cfg = {"executionRoleArn": data.get("executionRoleArn")}
    if data.get("taskRoleArn"):
        cfg["taskRoleArn"] = data["taskRoleArn"]
    cfg.update({"cpu": str(data.get("cpu") or "256"), "memory": str(data.get("memory") or "512"),
                "cpuArchitecture": data.get("cpuArchitecture", "X86_64"),
                "networkConfiguration": {k: network[k] for k in ("securityGroups", "subnets") if k in network},
                "healthCheckPath": data.get("healthCheckPath", "/"), "primaryContainer": primary})
    if data.get("scalingTarget"):
        cfg["scalingTarget"] = data["scalingTarget"]
    cfg["ingressPaths"] = [{"accessType": "PUBLIC", "endpoint": f"https://{host}"}]
    rec = {"serviceArn": service_arn, "cluster": cluster["clusterArn"], "serviceName": name,
           "infrastructureRoleArn": data.get("infrastructureRoleArn"), "status": {"statusCode": "ACTIVE"},
           "_clusterName": cluster_name, "_host": host}
    td_arn = _express_task_definition(rec, cfg)
    min_tasks = (data.get("scalingTarget") or {}).get("minTaskCount", 1)
    tags = data.get("tags") or []
    status, _h, body = ecs._create_service({
        "cluster": cluster_name, "serviceName": name, "taskDefinition": td_arn, "desiredCount": min_tasks,
        "launchType": "FARGATE", "propagateTags": "SERVICE", "enableECSManagedTags": True, "tags": tags,
        "networkConfiguration": {"awsvpcConfiguration": {"subnets": network.get("subnets", []),
                                                         "securityGroups": network.get("securityGroups", []),
                                                         "assignPublicIp": "ENABLED"}},
    })
    if status >= 300:
        return status, _h, body
    svc = ecs._services[f"{cluster_name}/{name}"]
    now = svc["createdAt"]
    lb = _alb_create(f"ecs-express-gateway-alb-{secrets.token_hex(4)}", "internet-facing", "ipv4",
                     network.get("subnets"), [("AmazonECSManaged", "true")] + [(t["key"], t["value"]) for t in tags])
    tg_arn = _alb_target_group(network.get("subnets"), primary["containerPort"])
    _alb_rule(lb["listenerArn"], _RULE_PRIORITY, host, tg_arn)
    rec["_alb"] = {**lb, "targetGroupArn": tg_arn}
    svc["_gateway_lbs"] = [{"targetGroupArn": tg_arn, "containerPort": primary["containerPort"]}]
    ecs._sync_service_targets(cluster_name, svc)

    rec["activeConfigurations"] = [{"serviceRevisionArn": _revision_arn(rec, svc), **cfg, "createdAt": now}]
    rec["activeConfigurations"][0]["_taskDefinitionArn"] = td_arn
    rec["createdAt"] = rec["updatedAt"] = now
    _express[service_arn] = rec
    view = _express_view(rec, include_tags=bool(tags))
    view.pop("updatedAt", None)
    for c in view["activeConfigurations"]:
        c.pop("_taskDefinitionArn", None)
    return json_response({"service": view})


def _public_configs(rec):
    out = []
    for c in copy.deepcopy(rec["activeConfigurations"]):
        td = c.pop("_taskDefinitionArn", None)
        ordered = {"serviceRevisionArn": c.pop("serviceRevisionArn")}
        for field in ("executionRoleArn", "taskRoleArn"):
            if field in c:
                ordered[field] = c.pop(field)
        ordered["taskDefinitionArn"] = td
        ordered.update(c)
        out.append(ordered)
    return out


def describe_express_gateway_service(data):
    arn = data.get("serviceArn")
    err = _service_arn_error(arn)
    if err:
        return err
    rec = _express.get(arn)
    if not rec:
        return _err("ResourceNotFoundException", "Service not found")
    view = _express_view(rec, include_tags="TAGS" in (data.get("include") or []))
    view["activeConfigurations"] = _public_configs(rec)
    return json_response({"service": view})


def update_express_gateway_service(data):
    ecs = _ecs()
    arn = data.get("serviceArn")
    err = _service_arn_error(arn)
    if err:
        return err
    rec = _express.get(arn)
    if not rec or rec["status"]["statusCode"] != "ACTIVE":
        return _invalid(f"Resource not found: {arn}")
    err = _cpu_error(data.get("cpu"))
    if err:
        return err
    current = {k: v for k, v in rec["activeConfigurations"][0].items()
               if k not in ("serviceRevisionArn", "createdAt", "_taskDefinitionArn")}
    cfg = copy.deepcopy(current)
    for field in ("executionRoleArn", "taskRoleArn", "cpu", "memory", "cpuArchitecture",
                  "healthCheckPath", "scalingTarget", "networkConfiguration"):
        if data.get(field) is not None:
            cfg[field] = str(data[field]) if field in ("cpu", "memory") else data[field]
    if data.get("primaryContainer"):
        given = data["primaryContainer"]
        if not given.get("image"):
            return _invalid("PrimaryContainer Image must be provided.")
        primary = {"image": given["image"], "containerPort": given.get("containerPort", 80),
                   "awsLogsConfiguration": given.get("awsLogsConfiguration") or cfg["primaryContainer"]["awsLogsConfiguration"]}
        for field in ("repositoryCredentials", "command", "environment", "secrets"):
            if given.get(field):
                primary[field] = given[field]
        cfg["primaryContainer"] = primary
    td_arn = _express_task_definition(rec, cfg)
    svc = ecs._services[f"{rec['_clusterName']}/{rec['serviceName']}"]
    update = {"cluster": rec["_clusterName"], "service": rec["serviceName"], "taskDefinition": td_arn}
    if data.get("scalingTarget"):
        update["desiredCount"] = data["scalingTarget"].get("minTaskCount", svc.get("desiredCount", 1))
    ecs._update_service(update)
    now = ecs._iso()
    new = {"serviceRevisionArn": _revision_arn(rec, svc), **cfg, "createdAt": now, "_taskDefinitionArn": td_arn}
    rec["activeConfigurations"] = [new]
    target = {k: copy.deepcopy(v) for k, v in new.items() if k != "_taskDefinitionArn"}
    target["networkConfiguration"] = {"securityGroups": cfg["networkConfiguration"].get("securityGroups", []),
                                      "subnets": cfg["networkConfiguration"].get("subnets", [])}
    target["primaryContainer"].setdefault("secrets", [])
    return json_response({"service": {
        "serviceArn": arn, "cluster": rec["cluster"], "serviceName": rec["serviceName"],
        "status": dict(rec["status"]), "targetConfiguration": target,
        "createdAt": rec["createdAt"], "updatedAt": rec["updatedAt"],
    }})


def delete_express_gateway_service(data):
    ecs = _ecs()
    arn = data.get("serviceArn")
    err = _service_arn_error(arn)
    if err:
        return err
    rec = _express.get(arn)
    if not rec:
        return _err("ServiceNotFoundException", "Service not found")
    if rec["status"]["statusCode"] != "ACTIVE":
        return _invalid(f"Resource not found: {arn}")
    svc = ecs._services.get(f"{rec['_clusterName']}/{rec['serviceName']}")
    if svc:
        svc["_gateway_lbs"] = []
        ecs._delete_service({"cluster": rec["_clusterName"], "service": rec["serviceName"], "force": True})
    lb = rec.pop("_alb", None)
    if lb:
        from ministack.services import alb
        _alb_delete(lb)
        alb._delete_tg({"TargetGroupArn": lb["targetGroupArn"]})
    rec["status"] = {"statusCode": "DRAINING"}
    return json_response({"service": {
        "cluster": rec["_clusterName"], "serviceName": rec["serviceName"], "serviceArn": arn,
        "status": {}, "activeConfigurations": [{"primaryContainer": {}}], "createdAt": rec["createdAt"],
    }})


ACTIONS = {
    "CreateGateway": create_gateway,
    "DescribeGateway": describe_gateway,
    "UpdateGateway": update_gateway,
    "DeleteGateway": delete_gateway,
    "ListGateways": list_gateways,
    "DescribeGatewayResources": describe_gateway_resources,
    "AssociateGatewayWithCluster": associate_gateway_with_cluster,
    "DisassociateGatewayFromCluster": disassociate_gateway_from_cluster,
    "ListGatewayClusterAssociations": list_gateway_cluster_associations,
    "ListGatewayRoutes": list_gateway_routes,
    "DescribeGatewayRoute": describe_gateway_route,
    "CreateExpressGatewayService": create_express_gateway_service,
    "DescribeExpressGatewayService": describe_express_gateway_service,
    "UpdateExpressGatewayService": update_express_gateway_service,
    "DeleteExpressGatewayService": delete_express_gateway_service,
}
