import base64
import http.client
import io
import json
import os
import re
import time
import urllib.request as _req
import uuid as _uuid_mod
import zipfile
from urllib.error import HTTPError
from urllib.parse import parse_qs, parse_qsl, urlencode, urlparse

import pytest
from botocore.exceptions import ClientError

_endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
_EXECUTE_PORT = urlparse(_endpoint).port or 4566
# Predict the server-side loopback port. Under the matched-port protocol,
# MINISTACK_ENDPOINT alone implies a direct connection (endpoint port == server port);
# split-port topologies must export GATEWAY_PORT/EDGE_PORT into the test env.
_SERVER_GATEWAY_PORT = int(
    os.environ.get("GATEWAY_PORT") or os.environ.get("EDGE_PORT") or _EXECUTE_PORT
)


def test_elbv2_arn_tail_helpers_require_elbv2_resource_scope():
    from ministack.services import alb

    assert alb._load_balancer_id_from_arn(
        "arn:aws:elasticloadbalancing:us-east-1:000000000000:loadbalancer/app/my-lb/lb-id"
    ) == "lb-id"
    assert alb._listener_id_from_arn(
        "arn:aws:elasticloadbalancing:us-east-1:000000000000:listener/app/my-lb/lb-id/listener-id"
    ) == "listener-id"
    assert alb._target_group_full_name_from_arn(
        "arn:aws:elasticloadbalancing:us-east-1:000000000000:targetgroup/my-tg/tg-id"
    ) == "my-tg/tg-id"
    assert alb._load_balancer_id_from_arn(
        "arn:aws:sqs:us-east-1:000000000000:loadbalancer/app/my-lb/lb-id"
    ) == ""
    assert alb._listener_id_from_arn(
        "arn:aws:elasticloadbalancing:us-east-1:000000000000:targetgroup/my-tg/tg-id"
    ) == ""


def test_elbv2_create_describe_delete_lb(elbv2):
    resp = elbv2.create_load_balancer(Name="qa-alb", Type="application", Scheme="internet-facing")
    lb = resp["LoadBalancers"][0]
    lb_arn = lb["LoadBalancerArn"]
    assert lb_arn.startswith("arn:aws:elasticloadbalancing")
    assert lb["LoadBalancerName"] == "qa-alb"
    assert lb["Type"] == "application"
    assert lb["Scheme"] == "internet-facing"
    assert "DNSName" in lb
    assert lb["State"]["Code"] == "active"

    desc = elbv2.describe_load_balancers(LoadBalancerArns=[lb_arn])
    assert desc["LoadBalancers"][0]["LoadBalancerArn"] == lb_arn

    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)
    desc2 = elbv2.describe_load_balancers()
    assert not any(l["LoadBalancerArn"] == lb_arn for l in desc2["LoadBalancers"])

def test_elbv2_describe_lb_by_name(elbv2):
    elbv2.create_load_balancer(Name="qa-alb-named")
    resp = elbv2.describe_load_balancers(Names=["qa-alb-named"])
    assert len(resp["LoadBalancers"]) == 1
    assert resp["LoadBalancers"][0]["LoadBalancerName"] == "qa-alb-named"
    elbv2.delete_load_balancer(LoadBalancerArn=resp["LoadBalancers"][0]["LoadBalancerArn"])

def test_elbv2_duplicate_lb_name(elbv2):
    elbv2.create_load_balancer(Name="qa-alb-dup")
    import botocore.exceptions

    try:
        elbv2.create_load_balancer(Name="qa-alb-dup")
        assert False, "should have raised"
    except botocore.exceptions.ClientError as e:
        assert "DuplicateLoadBalancerName" in str(e)
    finally:
        lbs = elbv2.describe_load_balancers(Names=["qa-alb-dup"])["LoadBalancers"]
        if lbs:
            elbv2.delete_load_balancer(LoadBalancerArn=lbs[0]["LoadBalancerArn"])

def test_elbv2_lb_attributes(elbv2):
    lb_arn = elbv2.create_load_balancer(Name="qa-alb-attrs")["LoadBalancers"][0]["LoadBalancerArn"]
    attrs = elbv2.describe_load_balancer_attributes(LoadBalancerArn=lb_arn)["Attributes"]
    keys = {a["Key"] for a in attrs}
    assert "idle_timeout.timeout_seconds" in keys

    elbv2.modify_load_balancer_attributes(
        LoadBalancerArn=lb_arn,
        Attributes=[{"Key": "idle_timeout.timeout_seconds", "Value": "120"}],
    )
    updated = elbv2.describe_load_balancer_attributes(LoadBalancerArn=lb_arn)["Attributes"]
    val = next(a["Value"] for a in updated if a["Key"] == "idle_timeout.timeout_seconds")
    assert val == "120"
    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)

def test_elbv2_create_describe_delete_tg(elbv2):
    resp = elbv2.create_target_group(
        Name="qa-tg",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
        HealthCheckPath="/health",
    )
    tg = resp["TargetGroups"][0]
    tg_arn = tg["TargetGroupArn"]
    assert tg_arn.startswith("arn:aws:elasticloadbalancing")
    assert tg["TargetGroupName"] == "qa-tg"
    assert tg["HealthCheckPath"] == "/health"

    desc = elbv2.describe_target_groups(TargetGroupArns=[tg_arn])
    assert desc["TargetGroups"][0]["TargetGroupArn"] == tg_arn

    elbv2.delete_target_group(TargetGroupArn=tg_arn)
    desc2 = elbv2.describe_target_groups()
    assert not any(t["TargetGroupArn"] == tg_arn for t in desc2["TargetGroups"])

def test_elbv2_tg_attributes(elbv2):
    tg_arn = elbv2.create_target_group(
        Name="qa-tg-attrs",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
    )["TargetGroups"][0]["TargetGroupArn"]
    attrs = elbv2.describe_target_group_attributes(TargetGroupArn=tg_arn)["Attributes"]
    keys = {a["Key"] for a in attrs}
    assert "deregistration_delay.timeout_seconds" in keys

    elbv2.modify_target_group_attributes(
        TargetGroupArn=tg_arn,
        Attributes=[{"Key": "deregistration_delay.timeout_seconds", "Value": "60"}],
    )
    updated = elbv2.describe_target_group_attributes(TargetGroupArn=tg_arn)["Attributes"]
    val = next(a["Value"] for a in updated if a["Key"] == "deregistration_delay.timeout_seconds")
    assert val == "60"
    elbv2.delete_target_group(TargetGroupArn=tg_arn)

def test_elbv2_listener_crud(elbv2):
    lb_arn = elbv2.create_load_balancer(Name="qa-alb-listener")["LoadBalancers"][0]["LoadBalancerArn"]
    tg_arn = elbv2.create_target_group(
        Name="qa-tg-l",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
    )["TargetGroups"][0]["TargetGroupArn"]

    l_resp = elbv2.create_listener(
        LoadBalancerArn=lb_arn,
        Protocol="HTTP",
        Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
    )
    listener = l_resp["Listeners"][0]
    l_arn = listener["ListenerArn"]
    assert l_arn.startswith("arn:aws:elasticloadbalancing")
    assert listener["Port"] == 80
    assert listener["Protocol"] == "HTTP"

    desc = elbv2.describe_listeners(LoadBalancerArn=lb_arn)
    assert any(l["ListenerArn"] == l_arn for l in desc["Listeners"])

    # TG should now reference LB
    tg_desc = elbv2.describe_target_groups(TargetGroupArns=[tg_arn])["TargetGroups"][0]
    assert lb_arn in tg_desc["LoadBalancerArns"]

    elbv2.modify_listener(ListenerArn=l_arn, Port=8080)
    updated = elbv2.describe_listeners(ListenerArns=[l_arn])["Listeners"][0]
    assert updated["Port"] == 8080

    elbv2.delete_listener(ListenerArn=l_arn)
    desc2 = elbv2.describe_listeners(LoadBalancerArn=lb_arn)
    assert not any(l["ListenerArn"] == l_arn for l in desc2["Listeners"])

    elbv2.delete_target_group(TargetGroupArn=tg_arn)
    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


def test_elbv2_describe_listener_attributes(elbv2):
    lb_arn = elbv2.create_load_balancer(Name="qa-alb-listener-attrs")["LoadBalancers"][0]["LoadBalancerArn"]
    tg_arn = elbv2.create_target_group(
        Name="qa-tg-la",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
    )["TargetGroups"][0]["TargetGroupArn"]
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn,
        Protocol="HTTP",
        Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
    )["Listeners"][0]["ListenerArn"]

    resp = elbv2.describe_listener_attributes(ListenerArn=l_arn)
    attrs = {a["Key"]: a["Value"] for a in resp["Attributes"]}
    assert attrs.get("routing.http.response.server.enabled") == "true"

    elbv2.delete_listener(ListenerArn=l_arn)
    elbv2.delete_target_group(TargetGroupArn=tg_arn)
    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


def test_elbv2_describe_listener_attributes_not_found(elbv2):
    with pytest.raises(ClientError) as exc:
        elbv2.describe_listener_attributes(ListenerArn="arn:aws:elasticloadbalancing:us-east-1:000000000000:listener/app/missing/abc/def")
    assert exc.value.response["Error"]["Code"] == "ListenerNotFound"


def test_elbv2_modify_listener_attributes(elbv2):
    lb_arn = elbv2.create_load_balancer(Name="qa-alb-mod-listener-attrs")["LoadBalancers"][0]["LoadBalancerArn"]
    tg_arn = elbv2.create_target_group(
        Name="qa-tg-mla",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
    )["TargetGroups"][0]["TargetGroupArn"]
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn,
        Protocol="HTTP",
        Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
    )["Listeners"][0]["ListenerArn"]

    resp = elbv2.modify_listener_attributes(
        ListenerArn=l_arn,
        Attributes=[
            {"Key": "routing.http.response.server.enabled", "Value": "false"},
            {"Key": "routing.http.response.strict_transport_security.header_value", "Value": "max-age=31536000"},
        ],
    )
    attrs = {a["Key"]: a["Value"] for a in resp["Attributes"]}
    assert attrs["routing.http.response.server.enabled"] == "false"
    assert attrs["routing.http.response.strict_transport_security.header_value"] == "max-age=31536000"

    desc = elbv2.describe_listener_attributes(ListenerArn=l_arn)
    desc_attrs = {a["Key"]: a["Value"] for a in desc["Attributes"]}
    assert desc_attrs["routing.http.response.server.enabled"] == "false"
    assert desc_attrs["routing.http.response.strict_transport_security.header_value"] == "max-age=31536000"

    elbv2.delete_listener(ListenerArn=l_arn)
    elbv2.delete_target_group(TargetGroupArn=tg_arn)
    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


def test_elbv2_modify_listener_attributes_not_found(elbv2):
    with pytest.raises(ClientError) as exc:
        elbv2.modify_listener_attributes(
            ListenerArn="arn:aws:elasticloadbalancing:us-east-1:000000000000:listener/app/missing/abc/def",
            Attributes=[{"Key": "routing.http.response.server.enabled", "Value": "false"}],
        )
    assert exc.value.response["Error"]["Code"] == "ListenerNotFound"

def test_elbv2_rule_crud(elbv2):
    lb_arn = elbv2.create_load_balancer(Name="qa-alb-rules")["LoadBalancers"][0]["LoadBalancerArn"]
    tg_arn = elbv2.create_target_group(
        Name="qa-tg-r",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
    )["TargetGroups"][0]["TargetGroupArn"]
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn,
        Protocol="HTTP",
        Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
    )["Listeners"][0]["ListenerArn"]

    # describe should include default rule
    rules = elbv2.describe_rules(ListenerArn=l_arn)["Rules"]
    assert any(r["IsDefault"] for r in rules)

    # create a custom rule
    rule_resp = elbv2.create_rule(
        ListenerArn=l_arn,
        Priority=10,
        Conditions=[{"Field": "path-pattern", "Values": ["/api/*"]}],
        Actions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
    )
    rule = rule_resp["Rules"][0]
    r_arn = rule["RuleArn"]
    assert not rule["IsDefault"]
    assert rule["Priority"] == "10"

    rules2 = elbv2.describe_rules(ListenerArn=l_arn)["Rules"]
    assert any(r["RuleArn"] == r_arn for r in rules2)

    elbv2.delete_rule(RuleArn=r_arn)
    rules3 = elbv2.describe_rules(ListenerArn=l_arn)["Rules"]
    assert not any(r["RuleArn"] == r_arn for r in rules3)

    elbv2.delete_listener(ListenerArn=l_arn)
    elbv2.delete_target_group(TargetGroupArn=tg_arn)
    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


def _tg_lb_arns(elbv2, tg_arn):
    return elbv2.describe_target_groups(TargetGroupArns=[tg_arn])["TargetGroups"][0]["LoadBalancerArns"]


def test_elbv2_rule_forward_lists_load_balancer_on_target_group(elbv2):
    # A target group reached only through a listener rule is routed to by that rule's load balancer.
    lb_arn = elbv2.create_load_balancer(Name="qa-alb-rule-tg-lb")["LoadBalancers"][0]["LoadBalancerArn"]
    tgs = [elbv2.create_target_group(Name=f"qa-tg-rlb-{n}", Protocol="HTTP", Port=80, VpcId="vpc-00000001")
           ["TargetGroups"][0]["TargetGroupArn"] for n in ("default", "rule", "weighted", "modified")]
    tg_default, tg_rule, tg_weighted, tg_mod = tgs
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTP", Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_default}],
    )["Listeners"][0]["ListenerArn"]
    elbv2.create_rule(
        ListenerArn=l_arn, Priority=10,
        Conditions=[{"Field": "path-pattern", "PathPatternConfig": {"Values": ["/api/*"]}}],
        Actions=[{"Type": "forward", "TargetGroupArn": tg_rule}],
    )
    elbv2.create_rule(
        ListenerArn=l_arn, Priority=20,
        Conditions=[{"Field": "path-pattern", "PathPatternConfig": {"Values": ["/w/*"]}}],
        Actions=[{"Type": "forward", "ForwardConfig": {"TargetGroups": [
            {"TargetGroupArn": tg_rule, "Weight": 1}, {"TargetGroupArn": tg_weighted, "Weight": 1}]}}],
    )
    r_arn = elbv2.create_rule(
        ListenerArn=l_arn, Priority=30,
        Conditions=[{"Field": "path-pattern", "PathPatternConfig": {"Values": ["/x/*"]}}],
        Actions=[{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "404"}}],
    )["Rules"][0]["RuleArn"]
    assert _tg_lb_arns(elbv2, tg_mod) == []
    elbv2.modify_rule(RuleArn=r_arn, Actions=[{"Type": "forward", "TargetGroupArn": tg_mod}])

    for tg_arn in tgs:
        assert _tg_lb_arns(elbv2, tg_arn) == [lb_arn]
    listed = elbv2.describe_target_groups(LoadBalancerArn=lb_arn)["TargetGroups"]
    assert sorted(t["TargetGroupArn"] for t in listed) == sorted(tgs)

    elbv2.delete_listener(ListenerArn=l_arn)
    for tg_arn in tgs:
        elbv2.delete_target_group(TargetGroupArn=tg_arn)
    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


def test_elbv2_target_group_load_balancer_dropped_when_no_rule_forwards(elbv2):
    lb_arn = elbv2.create_load_balancer(Name="qa-alb-rule-tg-drop")["LoadBalancers"][0]["LoadBalancerArn"]
    tg_default = elbv2.create_target_group(Name="qa-tg-rdrop-default", Protocol="HTTP", Port=80,
                                           VpcId="vpc-00000001")["TargetGroups"][0]["TargetGroupArn"]
    tg_shared = elbv2.create_target_group(Name="qa-tg-rdrop-shared", Protocol="HTTP", Port=80,
                                          VpcId="vpc-00000001")["TargetGroups"][0]["TargetGroupArn"]
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTP", Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_default}],
    )["Listeners"][0]["ListenerArn"]
    r1, r2 = (elbv2.create_rule(
        ListenerArn=l_arn, Priority=priority,
        Conditions=[{"Field": "path-pattern", "PathPatternConfig": {"Values": [path]}}],
        Actions=[{"Type": "forward", "TargetGroupArn": tg_shared}],
    )["Rules"][0]["RuleArn"] for priority, path in ((10, "/a/*"), (20, "/b/*")))

    # Another rule still forwards to the group, so the load balancer stays.
    elbv2.delete_rule(RuleArn=r1)
    assert _tg_lb_arns(elbv2, tg_shared) == [lb_arn]
    elbv2.modify_rule(RuleArn=r2, Actions=[{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "404"}}])
    assert _tg_lb_arns(elbv2, tg_shared) == []

    elbv2.modify_rule(RuleArn=r2, Actions=[{"Type": "forward", "TargetGroupArn": tg_shared}])
    assert _tg_lb_arns(elbv2, tg_shared) == [lb_arn]
    elbv2.delete_rule(RuleArn=r2)
    assert _tg_lb_arns(elbv2, tg_shared) == []
    assert _tg_lb_arns(elbv2, tg_default) == [lb_arn]

    # ModifyListener moves the default action: the old default group loses the load balancer.
    elbv2.modify_listener(ListenerArn=l_arn, DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_shared}])
    assert _tg_lb_arns(elbv2, tg_default) == []
    assert _tg_lb_arns(elbv2, tg_shared) == [lb_arn]

    # DeleteListener takes its rules with it.
    elbv2.create_rule(
        ListenerArn=l_arn, Priority=30,
        Conditions=[{"Field": "path-pattern", "PathPatternConfig": {"Values": ["/c/*"]}}],
        Actions=[{"Type": "forward", "TargetGroupArn": tg_shared}],
    )
    elbv2.delete_listener(ListenerArn=l_arn)
    assert _tg_lb_arns(elbv2, tg_shared) == []
    assert _tg_lb_arns(elbv2, tg_default) == []
    assert elbv2.describe_target_groups(LoadBalancerArn=lb_arn)["TargetGroups"] == []

    elbv2.delete_target_group(TargetGroupArn=tg_default)
    elbv2.delete_target_group(TargetGroupArn=tg_shared)
    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


def test_elbv2_delete_load_balancer_takes_its_listeners_and_target_group_links(elbv2):
    lb_arn = elbv2.create_load_balancer(Name="qa-alb-del-children")["LoadBalancers"][0]["LoadBalancerArn"]
    tg_arn = elbv2.create_target_group(Name="qa-tg-del-children", Protocol="HTTP", Port=80,
                                       VpcId="vpc-00000001")["TargetGroups"][0]["TargetGroupArn"]
    l_arn = elbv2.create_listener(LoadBalancerArn=lb_arn, Protocol="HTTP", Port=80,
                                  DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_arn}])["Listeners"][0]["ListenerArn"]
    assert _tg_lb_arns(elbv2, tg_arn) == [lb_arn]
    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)
    assert _tg_lb_arns(elbv2, tg_arn) == []
    assert l_arn not in [l["ListenerArn"] for l in elbv2.describe_listeners(LoadBalancerArn=lb_arn)["Listeners"]]
    elbv2.delete_target_group(TargetGroupArn=tg_arn)


def test_elbv2_register_deregister_targets(elbv2):
    tg_arn = elbv2.create_target_group(
        Name="qa-tg-targets",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
    )["TargetGroups"][0]["TargetGroupArn"]

    elbv2.register_targets(
        TargetGroupArn=tg_arn,
        Targets=[{"Id": "i-0001", "Port": 80}, {"Id": "i-0002", "Port": 80}],
    )
    health = elbv2.describe_target_health(TargetGroupArn=tg_arn)
    assert len(health["TargetHealthDescriptions"]) == 2
    ids = {d["Target"]["Id"] for d in health["TargetHealthDescriptions"]}
    assert ids == {"i-0001", "i-0002"}
    # AWS capture: a target group no load balancer forwards to has unused targets.
    for d in health["TargetHealthDescriptions"]:
        assert d["HealthCheckPort"] == "80"
        assert d["TargetHealth"] == {"State": "unused", "Reason": "Target.NotInUse",
                                     "Description": "Target group is not configured to receive traffic from the load balancer"}

    elbv2.deregister_targets(TargetGroupArn=tg_arn, Targets=[{"Id": "i-0001"}])
    health2 = elbv2.describe_target_health(TargetGroupArn=tg_arn)
    assert len(health2["TargetHealthDescriptions"]) == 1
    assert health2["TargetHealthDescriptions"][0]["Target"]["Id"] == "i-0002"

    elbv2.delete_target_group(TargetGroupArn=tg_arn)

def _start_health_server(status):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def test_elbv2_target_health_follows_the_health_checks(elbv2):
    import socket

    ok, mismatch = _start_health_server(200), _start_health_server(404)
    silent = socket.socket()
    silent.bind(("127.0.0.1", 0))
    silent.listen(8)  # accepts the connection, never answers: the check times out
    closed = socket.socket()
    closed.bind(("127.0.0.1", 0))
    refused_port = closed.getsockname()[1]
    closed.close()
    ports = {"ok": ok.server_address[1], "mismatch": mismatch.server_address[1],
             "timeout": silent.getsockname()[1], "refused": refused_port}
    lb_arn = elbv2.create_load_balancer(Name="qa-health")["LoadBalancers"][0]["LoadBalancerArn"]
    groups = {}
    for name, port in ports.items():
        groups[name] = elbv2.create_target_group(
            Name=f"qa-health-{name}", Protocol="HTTP", Port=80, VpcId="vpc-00000001", TargetType="ip",
            HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2,
            UnhealthyThresholdCount=2)["TargetGroups"][0]["TargetGroupArn"]
        elbv2.modify_target_group_attributes(TargetGroupArn=groups[name], Attributes=[
            {"Key": "deregistration_delay.timeout_seconds", "Value": "3"}])
        elbv2.register_targets(TargetGroupArn=groups[name], Targets=[{"Id": "127.0.0.1", "Port": port}])
    l_arn = elbv2.create_listener(LoadBalancerArn=lb_arn, Protocol="HTTP", Port=80, DefaultActions=[
        {"Type": "forward", "ForwardConfig": {"TargetGroups": [
            {"TargetGroupArn": arn, "Weight": 1} for arn in groups.values()]}}])["Listeners"][0]["ListenerArn"]

    def health():
        return {name: [d["TargetHealth"] for d in elbv2.describe_target_health(
                    TargetGroupArn=arn)["TargetHealthDescriptions"]] for name, arn in groups.items()}

    try:
        assert health()["ok"] == [{"State": "initial", "Reason": "Elb.RegistrationInProgress",
                                   "Description": "Target registration is in progress"}]
        expected = {
            "ok": [{"State": "healthy"}],
            "mismatch": [{"State": "unhealthy", "Reason": "Target.ResponseCodeMismatch",
                          "Description": "Health checks failed with these codes: [404]"}],
            "timeout": [{"State": "unhealthy", "Reason": "Target.Timeout", "Description": "Request timed out"}],
            "refused": [{"State": "unhealthy", "Reason": "Target.FailedHealthChecks",
                         "Description": "Health checks failed"}],
        }
        deadline = time.time() + 30
        while health() != expected and time.time() < deadline:
            time.sleep(1)
        assert health() == expected

        target = [{"Id": "127.0.0.1", "Port": ports["ok"]}]
        elbv2.deregister_targets(TargetGroupArn=groups["ok"], Targets=target)
        assert health()["ok"] == [{"State": "draining", "Reason": "Target.DeregistrationInProgress",
                                   "Description": "Target deregistration is in progress"}]
        time.sleep(4)
        assert health()["ok"] == []
        named = elbv2.describe_target_health(TargetGroupArn=groups["ok"], Targets=target)
        assert named["TargetHealthDescriptions"][0]["TargetHealth"]["Reason"] == "Target.NotRegistered"
    finally:
        elbv2.delete_listener(ListenerArn=l_arn)
        for arn in groups.values():
            elbv2.delete_target_group(TargetGroupArn=arn)
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)
        for server in (ok, mismatch):
            _stop_server(server)
        silent.close()


def _start_grpc_health_server(grpc_status="0", http_status="200", trailers_only=False):
    """Minimal HTTP/2 prior-knowledge gRPC server for ELBv2 gRPC health check tests."""
    import socket
    import threading

    import h2.config
    import h2.connection
    import h2.events

    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    seen = []

    def serve(sock):
        conn = h2.connection.H2Connection(h2.config.H2Configuration(client_side=False, header_encoding="utf-8"))
        conn.initiate_connection()
        try:
            sock.sendall(conn.data_to_send())
            requests = {}
            while True:
                data = sock.recv(65536)
                if not data:
                    return
                for event in conn.receive_data(data):
                    if isinstance(event, h2.events.RequestReceived):
                        requests[event.stream_id] = {"headers": dict(event.headers), "body": b""}
                    elif isinstance(event, h2.events.DataReceived):
                        requests[event.stream_id]["body"] += event.data
                        conn.acknowledge_received_data(event.flow_controlled_length, event.stream_id)
                    elif isinstance(event, h2.events.StreamEnded):
                        seen.append(requests.pop(event.stream_id))
                        if trailers_only:
                            conn.send_headers(
                                event.stream_id,
                                [(":status", http_status), ("content-type", "application/grpc"),
                                 ("grpc-status", grpc_status)],
                                end_stream=True,
                            )
                        else:
                            conn.send_headers(
                                event.stream_id,
                                [(":status", http_status), ("content-type", "application/grpc")],
                            )
                            conn.send_data(event.stream_id, b"\x00\x00\x00\x00\x00")
                            conn.send_headers(event.stream_id, [("grpc-status", grpc_status)], end_stream=True)
                out = conn.data_to_send()
                if out:
                    sock.sendall(out)
        except OSError:
            return
        finally:
            sock.close()

    def accept():
        while True:
            try:
                sock, _ = listener.accept()
            except OSError:
                return
            threading.Thread(target=serve, args=(sock,), daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    return listener, seen


def test_elbv2_grpc_target_health_follows_the_health_checks(elbv2):
    import socket

    ok_trailers, seen_trailers = _start_grpc_health_server(grpc_status="0", trailers_only=False)
    ok_default, seen_default = _start_grpc_health_server(grpc_status="12", trailers_only=True)
    mismatch, _ = _start_grpc_health_server(grpc_status="14", trailers_only=False)
    bad_http, _ = _start_grpc_health_server(grpc_status="0", http_status="503", trailers_only=True)
    silent = socket.socket()
    silent.bind(("127.0.0.1", 0))
    silent.listen(8)
    closed = socket.socket()
    closed.bind(("127.0.0.1", 0))
    refused_port = closed.getsockname()[1]
    closed.close()

    specs = {
        "ok_trailers": (ok_trailers.getsockname()[1], {"HealthCheckPath": "/grpc.health.v1.Health/Check",
                                                       "Matcher": {"GrpcCode": "0"}}),
        "ok_default": (ok_default.getsockname()[1], {}),
        "mismatch": (mismatch.getsockname()[1], {"Matcher": {"GrpcCode": "0"}}),
        "bad_http": (bad_http.getsockname()[1], {"Matcher": {"GrpcCode": "0"}}),
        "timeout": (silent.getsockname()[1], {"Matcher": {"GrpcCode": "0"}}),
        "refused": (refused_port, {"Matcher": {"GrpcCode": "0"}}),
    }
    lb_arn = elbv2.create_load_balancer(Name="qa-grpc-health")["LoadBalancers"][0]["LoadBalancerArn"]
    groups = {}
    for name, (port, extra) in specs.items():
        groups[name] = elbv2.create_target_group(
            Name=f"qa-grpc-{name.replace('_', '-')}", Protocol="HTTP", ProtocolVersion="GRPC",
            Port=80, VpcId="vpc-00000001", TargetType="ip",
            HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2,
            UnhealthyThresholdCount=2, **extra)["TargetGroups"][0]["TargetGroupArn"]
        elbv2.register_targets(TargetGroupArn=groups[name], Targets=[{"Id": "127.0.0.1", "Port": port}])
    l_arn = elbv2.create_listener(LoadBalancerArn=lb_arn, Protocol="HTTP", Port=80, DefaultActions=[
        {"Type": "forward", "ForwardConfig": {"TargetGroups": [
            {"TargetGroupArn": arn, "Weight": 1} for arn in groups.values()]}}])["Listeners"][0]["ListenerArn"]

    def health():
        return {name: [d["TargetHealth"] for d in elbv2.describe_target_health(
                    TargetGroupArn=arn)["TargetHealthDescriptions"]] for name, arn in groups.items()}

    try:
        expected = {
            "ok_trailers": [{"State": "healthy"}],
            "ok_default": [{"State": "healthy"}],
            "mismatch": [{"State": "unhealthy", "Reason": "Target.ResponseCodeMismatch",
                          "Description": "Health checks failed with these codes: [14]"}],
            "bad_http": [{"State": "unhealthy", "Reason": "Target.ResponseCodeMismatch",
                          "Description": "Health checks failed with these codes: [503]"}],
            "timeout": [{"State": "unhealthy", "Reason": "Target.Timeout", "Description": "Request timed out"}],
            "refused": [{"State": "unhealthy", "Reason": "Target.FailedHealthChecks",
                         "Description": "Health checks failed"}],
        }
        deadline = time.time() + 30
        while health() != expected and time.time() < deadline:
            time.sleep(1)
        assert health() == expected
        assert seen_trailers[0]["headers"][":method"] == "POST"
        assert seen_trailers[0]["headers"][":path"] == "/grpc.health.v1.Health/Check"
        assert seen_trailers[0]["headers"]["content-type"] == "application/grpc"
        assert seen_trailers[0]["headers"]["te"] == "trailers"
        assert seen_trailers[0]["body"] == b"\x00\x00\x00\x00\x00"
        assert seen_default[0]["headers"][":path"] == "/AWS.ALB/healthcheck"
    finally:
        elbv2.delete_listener(ListenerArn=l_arn)
        for arn in groups.values():
            elbv2.delete_target_group(TargetGroupArn=arn)
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)
        for server in (ok_trailers, ok_default, mismatch, bad_http, silent):
            server.close()


def test_elbv2_tags(elbv2):
    lb_arn = elbv2.create_load_balancer(
        Name="qa-alb-tags",
        Tags=[{"Key": "env", "Value": "test"}],
    )["LoadBalancers"][0]["LoadBalancerArn"]

    elbv2.add_tags(
        ResourceArns=[lb_arn],
        Tags=[{"Key": "team", "Value": "infra"}],
    )
    desc = elbv2.describe_tags(ResourceArns=[lb_arn])
    tag_map = {t["Key"]: t["Value"] for t in desc["TagDescriptions"][0]["Tags"]}
    assert tag_map["env"] == "test"
    assert tag_map["team"] == "infra"

    elbv2.remove_tags(ResourceArns=[lb_arn], TagKeys=["env"])
    desc2 = elbv2.describe_tags(ResourceArns=[lb_arn])
    tag_map2 = {t["Key"]: t["Value"] for t in desc2["TagDescriptions"][0]["Tags"]}
    assert "env" not in tag_map2
    assert tag_map2["team"] == "infra"

    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


@pytest.mark.parametrize(
    ("arn", "code"),
    [
        ("not-an-arn", "ValidationError"),
        (
            "arn:aws:sqs:us-east-1:000000000000:loadbalancer/app/qa-alb-tags/missing",
            "ValidationError",
        ),
        (
            "arn:aws:elasticloadbalancing:us-west-2:000000000000:loadbalancer/app/qa-alb-tags/missing",
            "ValidationError",
        ),
        (
            "arn:aws:elasticloadbalancing:us-east-1:000000000000:loadbalancer/app/qa-alb-tags/missing",
            "LoadBalancerNotFound",
        ),
    ],
)
def test_elbv2_tag_arns_must_parse_to_local_resources(elbv2, arn, code):
    with pytest.raises(ClientError) as exc:
        elbv2.add_tags(ResourceArns=[arn], Tags=[{"Key": "env", "Value": "test"}])

    assert exc.value.response["Error"]["Code"] == code


def test_elbv2_add_tags_validates_all_arns_before_mutating(elbv2):
    lb_arn = elbv2.create_load_balancer(Name="qa-alb-tags-atomic")["LoadBalancers"][0]["LoadBalancerArn"]
    missing_arn = (
        "arn:aws:elasticloadbalancing:us-east-1:000000000000:"
        "loadbalancer/app/qa-alb-tags-atomic/missing"
    )

    with pytest.raises(ClientError) as exc:
        elbv2.add_tags(
            ResourceArns=[lb_arn, missing_arn],
            Tags=[{"Key": "team", "Value": "infra"}],
        )

    assert exc.value.response["Error"]["Code"] == "LoadBalancerNotFound"
    desc = elbv2.describe_tags(ResourceArns=[lb_arn])
    assert desc["TagDescriptions"][0]["Tags"] == []

    elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


# Migrated from test_alb.py
def _alb_zip(code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    return buf.getvalue()

def _alb_setup(elbv2, lam, lb_name, fn_name, fn_code, listener_port=80, extra_rules=None):
    """Create LB + Lambda TG + listener + register Lambda as target.
    Returns (lb_arn, tg_arn, l_arn, fn_arn).
    """
    # Lambda
    lam.create_function(
        FunctionName=fn_name,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _alb_zip(fn_code)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]

    # ALB infra
    lb_arn = elbv2.create_load_balancer(Name=lb_name)["LoadBalancers"][0]["LoadBalancerArn"]
    tg_arn = elbv2.create_target_group(
        Name=f"{lb_name}-tg",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
        TargetType="lambda",
    )["TargetGroups"][0]["TargetGroupArn"]
    elbv2.register_targets(TargetGroupArn=tg_arn, Targets=[{"Id": fn_arn}])

    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn,
        Protocol="HTTP",
        Port=listener_port,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
    )["Listeners"][0]["ListenerArn"]

    for rule_kwargs in extra_rules or []:
        elbv2.create_rule(ListenerArn=l_arn, **rule_kwargs)

    return lb_arn, tg_arn, l_arn, fn_arn

def _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, fn_name):
    try:
        elbv2.delete_listener(ListenerArn=l_arn)
    except Exception:
        pass
    try:
        elbv2.delete_target_group(TargetGroupArn=tg_arn)
    except Exception:
        pass
    try:
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)
    except Exception:
        pass
    try:
        lam.delete_function(FunctionName=fn_name)
    except Exception:
        pass

@pytest.mark.serial
def test_elbv2_dataplane_forward_lambda(elbv2, lam, cw):
    """ALB forwards request to Lambda via /_alb/{lb-name}/ path prefix."""
    import urllib.request as _req

    fn_name = "dp-alb-fwd-fn"
    fn_code = (
        "import json\n"
        "def handler(event, context):\n"
        "    return {\n"
        "        'statusCode': 200,\n"
        "        'headers': {'Content-Type': 'application/json'},\n"
        "        'body': json.dumps({'method': event['httpMethod'], 'path': event['path']}),\n"
        "    }\n"
    )
    lb_arn, tg_arn, l_arn, fn_arn = _alb_setup(elbv2, lam, "dp-alb-fwd", fn_name, fn_code)
    try:
        url = f"{_endpoint}/_alb/dp-alb-fwd/api/hello"
        resp = _req.urlopen(_req.Request(url, method="GET"))
        assert resp.status == 200
        body = json.loads(resp.read())
        assert body["method"] == "GET"
        assert body["path"] == "/api/hello"

        end = time.time() + 60
        start = end - 600
        invocations = cw.get_metric_statistics(
            Namespace="AWS/Lambda",
            MetricName="Invocations",
            Dimensions=[{"Name": "FunctionName", "Value": fn_name}],
            StartTime=start,
            EndTime=end,
            Period=60,
            Statistics=["Sum"],
        )
        total = sum(p["Sum"] for p in invocations["Datapoints"])
        assert total >= 1, f"expected ALB Lambda target to emit metrics, got {total}"
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, fn_name)


@pytest.mark.serial
def test_elbv2_dataplane_lambda_target_emits_metrics(elbv2, lam, cw):
    import urllib.request as _req

    suffix = _uuid_mod.uuid4().hex[:8]
    lb_name = f"alb-met-{suffix}"
    fn_name = f"alb-met-fn-{suffix}"
    fn_code = (
        "def handler(event, context):\n"
        "    return {'statusCode': 200, 'body': 'ok'}\n"
    )
    lb_arn, tg_arn, l_arn, _fn_arn = _alb_setup(elbv2, lam, lb_name, fn_name, fn_code)
    try:
        url = f"{_endpoint}/_alb/{lb_name}/metrics"
        resp = _req.urlopen(_req.Request(url, method="GET"))
        assert resp.status == 200

        end = time.time() + 1
        start = end - 600
        invocations = cw.get_metric_statistics(
            Namespace="AWS/Lambda",
            MetricName="Invocations",
            Dimensions=[{"Name": "FunctionName", "Value": fn_name}],
            StartTime=start, EndTime=end,
            Period=60, Statistics=["Sum"],
        )
        total = sum(p["Sum"] for p in invocations["Datapoints"])
        assert total >= 1, f"expected >=1 invocation, got {total}"

        duration = cw.get_metric_statistics(
            Namespace="AWS/Lambda",
            MetricName="Duration",
            Dimensions=[{"Name": "FunctionName", "Value": fn_name}],
            StartTime=start, EndTime=end,
            Period=60, Statistics=["Average"],
        )
        assert duration["Datapoints"], "no Duration datapoints recorded"
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, fn_name)


def test_elbv2_dataplane_lambda_multi_value_set_cookie(elbv2, lam):
    import urllib.request as _req

    fn_code = (
        "def handler(event, context):\n"
        "    return {'statusCode': 200, 'body': 'ok',\n"
        "            'multiValueHeaders': {'Set-Cookie': ['a=1', 'b=2'], 'Content-Type': ['text/plain']}}\n"
    )
    lb_arn, tg_arn, l_arn, _fn_arn = _alb_setup(elbv2, lam, "dp-alb-mvh", "dp-alb-mvh-fn", fn_code)
    try:
        resp = _req.urlopen(f"{_endpoint}/_alb/dp-alb-mvh/")
        assert resp.headers.get_all("Set-Cookie") == ["a=1", "b=2"]
        assert resp.headers.get("Content-Type") == "text/plain"
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, "dp-alb-mvh-fn")


def test_elbv2_dataplane_event_shape(elbv2, lam):
    """ALB event passed to Lambda contains all required fields."""
    import urllib.request as _req

    fn_code = (
        "import json\n"
        "def handler(event, context):\n"
        "    return {\n"
        "        'statusCode': 200,\n"
        "        'headers': {'Content-Type': 'application/json'},\n"
        "        'body': json.dumps(event),\n"
        "    }\n"
    )
    lb_arn, tg_arn, l_arn, fn_arn = _alb_setup(elbv2, lam, "dp-alb-evt", "dp-alb-evt-fn", fn_code)
    try:
        url = f"{_endpoint}/_alb/dp-alb-evt/check?foo=bar&a=1&a=3&q=x%20y&flag"
        resp = _req.urlopen(_req.Request(url, method="GET"))
        body = json.loads(resp.read())
        assert "requestContext" in body
        assert "elb" in body["requestContext"]
        assert body["httpMethod"] == "GET"
        assert body["path"] == "/check"
        # Single-value by default: the last value of a repeated key, not URL-decoded, and no multi-value keys.
        assert body["queryStringParameters"] == {"foo": "bar", "a": "3", "q": "x%20y", "flag": ""}
        assert "multiValueQueryStringParameters" not in body and "multiValueHeaders" not in body
        assert body["body"] == ""
        assert body["headers"]["x-forwarded-for"] == "127.0.0.1"
        assert (body["headers"]["x-forwarded-proto"], body["headers"]["x-forwarded-port"]) == ("http", "80")
        assert re.fullmatch(r"Root=1-[0-9a-f]{8}-[0-9a-f]{24}", body["headers"]["x-amzn-trace-id"])
        assert body["isBase64Encoded"] is False
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, "dp-alb-evt-fn")

def test_elbv2_dataplane_fixed_response(elbv2, lam):
    """ALB fixed-response action returns configured status/body without invoking Lambda."""
    import urllib.request as _req

    fn_code = "def handler(event, context):\n    return {'statusCode': 200, 'body': 'should-not-reach'}\n"
    lb_arn = elbv2.create_load_balancer(Name="dp-alb-fixed")["LoadBalancers"][0]["LoadBalancerArn"]
    tg_arn = elbv2.create_target_group(
        Name="dp-alb-fixed-tg",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
        TargetType="lambda",
    )["TargetGroups"][0]["TargetGroupArn"]
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn,
        Protocol="HTTP",
        Port=80,
        DefaultActions=[
            {
                "Type": "fixed-response",
                "FixedResponseConfig": {
                    "StatusCode": "200",
                    "ContentType": "text/plain",
                    "MessageBody": "maintenance",
                },
            }
        ],
    )["Listeners"][0]["ListenerArn"]
    try:
        url = f"{_endpoint}/_alb/dp-alb-fixed/any/path"
        resp = _req.urlopen(_req.Request(url, method="GET"))
        assert resp.status == 200
        assert resp.read() == b"maintenance"
        assert resp.headers["Server"] == "awselb/2.0"
        elbv2.modify_listener_attributes(ListenerArn=l_arn, Attributes=[
            {"Key": "routing.http.response.server.enabled", "Value": "false"}])
        assert _req.urlopen(_req.Request(url, method="GET")).headers.get("Server") is None
    finally:
        elbv2.delete_listener(ListenerArn=l_arn)
        elbv2.delete_target_group(TargetGroupArn=tg_arn)
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)
        try:
            lam.delete_function(FunctionName="dp-alb-fixed-fn")
        except Exception:
            pass

def test_elbv2_dataplane_redirect(elbv2):
    """ALB redirect action returns 301 with a Location header."""
    import http.client as _http

    lb_arn = elbv2.create_load_balancer(Name="dp-alb-redir")["LoadBalancers"][0]["LoadBalancerArn"]
    tg_arn = elbv2.create_target_group(
        Name="dp-alb-redir-tg",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
        TargetType="lambda",
    )["TargetGroups"][0]["TargetGroupArn"]
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn,
        Protocol="HTTP",
        Port=80,
        DefaultActions=[
            {
                "Type": "redirect",
                "RedirectConfig": {
                    "Protocol": "https",
                    "Host": "example.com",
                    "Path": "/new",
                    "StatusCode": "HTTP_301",
                },
            }
        ],
    )["Listeners"][0]["ListenerArn"]
    try:
        # Use http.client directly — it never auto-follows redirects
        parsed = urlparse(_endpoint)
        conn = _http.HTTPConnection(parsed.hostname, parsed.port or 4566)
        conn.request("GET", "/_alb/dp-alb-redir/old")
        resp = conn.getresponse()
        assert resp.status == 301
        location = resp.getheader("Location", "")
        assert "example.com" in location
        conn.close()
    finally:
        elbv2.delete_listener(ListenerArn=l_arn)
        elbv2.delete_target_group(TargetGroupArn=tg_arn)
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)

def test_elbv2_dataplane_redirect_location_keeps_the_listener_port_and_query(elbv2):
    import http.client as _http

    lb_arn = elbv2.create_load_balancer(Name="dp-alb-redir-q")["LoadBalancers"][0]["LoadBalancerArn"]
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTP", Port=80,
        DefaultActions=[{"Type": "redirect", "RedirectConfig": {"Path": "/elsewhere", "StatusCode": "HTTP_302"}}],
    )["Listeners"][0]["ListenerArn"]
    try:
        parsed = urlparse(_endpoint)
        conn = _http.HTTPConnection(parsed.hostname, parsed.port or 4566)
        conn.request("GET", "/_alb/dp-alb-redir-q/x?y=1", headers={"Host": "app.example.test:9000"})
        resp = conn.getresponse()
        assert (resp.status, resp.getheader("Location")) == (302, "http://app.example.test:80/elsewhere?y=1")
        conn.close()
        elbv2.modify_listener(ListenerArn=l_arn, DefaultActions=[{"Type": "redirect", "RedirectConfig": {
            "Path": "/elsewhere", "Query": "z=1&#{query}", "StatusCode": "HTTP_302"}}])
        listener = elbv2.describe_listeners(ListenerArns=[l_arn])["Listeners"][0]
        assert listener["DefaultActions"][0]["RedirectConfig"]["Query"] == "z=1&#{query}"
        conn = _http.HTTPConnection(parsed.hostname, parsed.port or 4566)
        conn.request("GET", "/_alb/dp-alb-redir-q/x?y=1", headers={"Host": "app.example.test:9000"})
        assert conn.getresponse().getheader("Location") == "http://app.example.test:80/elsewhere?z=1&y=1"
        conn.close()
    finally:
        elbv2.delete_listener(ListenerArn=l_arn)
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


def test_elbv2_dataplane_path_pattern_rule(elbv2, lam):
    """Path-pattern rule routes /api/* to one Lambda; default routes to another."""
    import urllib.request as _req

    api_code = (
        "import json\n"
        "def handler(event, context):\n"
        "    return {'statusCode': 200, 'headers': {'Content-Type': 'application/json'},\n"
        "            'body': json.dumps({'target': 'api'})}\n"
    )
    default_code = (
        "import json\n"
        "def handler(event, context):\n"
        "    return {'statusCode': 200, 'headers': {'Content-Type': 'application/json'},\n"
        "            'body': json.dumps({'target': 'default'})}\n"
    )
    for fn_name, fn_code in [("dp-alb-api-fn", api_code), ("dp-alb-def-fn", default_code)]:
        lam.create_function(
            FunctionName=fn_name,
            Runtime="python3.12",
            Role="arn:aws:iam::000000000000:role/test-role",
            Handler="index.handler",
            Code={"ZipFile": _alb_zip(fn_code)},
        )

    lb_arn = elbv2.create_load_balancer(Name="dp-alb-rules")["LoadBalancers"][0]["LoadBalancerArn"]
    api_tg_arn = elbv2.create_target_group(
        Name="dp-alb-api-tg",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
        TargetType="lambda",
    )["TargetGroups"][0]["TargetGroupArn"]
    def_tg_arn = elbv2.create_target_group(
        Name="dp-alb-def-tg",
        Protocol="HTTP",
        Port=80,
        VpcId="vpc-00000001",
        TargetType="lambda",
    )["TargetGroups"][0]["TargetGroupArn"]

    api_fn_arn = lam.get_function(FunctionName="dp-alb-api-fn")["Configuration"]["FunctionArn"]
    def_fn_arn = lam.get_function(FunctionName="dp-alb-def-fn")["Configuration"]["FunctionArn"]
    elbv2.register_targets(TargetGroupArn=api_tg_arn, Targets=[{"Id": api_fn_arn}])
    elbv2.register_targets(TargetGroupArn=def_tg_arn, Targets=[{"Id": def_fn_arn}])

    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn,
        Protocol="HTTP",
        Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": def_tg_arn}],
    )["Listeners"][0]["ListenerArn"]
    elbv2.create_rule(
        ListenerArn=l_arn,
        Priority=10,
        Conditions=[{"Field": "path-pattern", "Values": ["/api/*"]}],
        Actions=[{"Type": "forward", "TargetGroupArn": api_tg_arn}],
    )

    try:
        # /api/* hits the api Lambda
        resp_api = _req.urlopen(_req.Request(f"{_endpoint}/_alb/dp-alb-rules/api/users", method="GET"))
        body_api = json.loads(resp_api.read())
        assert body_api["target"] == "api"

        # /other hits the default Lambda
        resp_def = _req.urlopen(_req.Request(f"{_endpoint}/_alb/dp-alb-rules/other", method="GET"))
        body_def = json.loads(resp_def.read())
        assert body_def["target"] == "default"
    finally:
        elbv2.delete_listener(ListenerArn=l_arn)
        for tg in (api_tg_arn, def_tg_arn):
            elbv2.delete_target_group(TargetGroupArn=tg)
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)
        for fn_name in ("dp-alb-api-fn", "dp-alb-def-fn"):
            try:
                lam.delete_function(FunctionName=fn_name)
            except Exception:
                pass

def test_elbv2_dataplane_no_listener_returns_503(elbv2):
    """Request to an ALB with no listeners returns 503."""
    import urllib.error as _err
    import urllib.request as _req

    lb_arn = elbv2.create_load_balancer(Name="dp-alb-empty")["LoadBalancers"][0]["LoadBalancerArn"]
    try:
        req = _req.Request(f"{_endpoint}/_alb/dp-alb-empty/anything", method="GET")
        try:
            _req.urlopen(req)
            assert False, "Expected 503"
        except _err.HTTPError as e:
            assert e.code == 503
    finally:
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)

def test_elbv2_dataplane_host_header_routing(elbv2, lam):
    """ALB matches requests by {lb-name}.alb.localhost Host header."""
    import urllib.request as _req

    fn_code = (
        "import json\n"
        "def handler(event, context):\n"
        "    return {'statusCode': 200, 'headers': {'Content-Type': 'application/json'},\n"
        "            'body': json.dumps({'routed': True})}\n"
    )
    lb_arn, tg_arn, l_arn, fn_arn = _alb_setup(elbv2, lam, "dp-alb-host", "dp-alb-host-fn", fn_code)
    try:
        # Send to the plain ministack port but with the ALB host header
        req = _req.Request(f"{_endpoint}/hello", method="GET")
        req.add_header("Host", f"dp-alb-host.alb.localhost:{_EXECUTE_PORT}")
        resp = _req.urlopen(req)
        assert resp.status == 200
        body = json.loads(resp.read())
        assert body["routed"] is True
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, "dp-alb-host-fn")


def test_alb_set_subnets_updates_lb(elbv2):
    """SetSubnets replaces the LB's Subnets and returns AvailabilityZones."""
    arn = elbv2.create_load_balancer(
        Name="qa-alb-setsub",
        Subnets=["subnet-aaa"],
    )["LoadBalancers"][0]["LoadBalancerArn"]
    resp = elbv2.set_subnets(LoadBalancerArn=arn, Subnets=["subnet-bbb", "subnet-ccc"])
    assert resp["IpAddressType"] in ("ipv4", "dualstack", "dualstack-without-public-ipv4")
    zone_subnets = {z["SubnetId"] for z in resp["AvailabilityZones"]}
    assert zone_subnets == {"subnet-bbb", "subnet-ccc"}


def test_alb_set_ip_address_type(elbv2):
    arn = elbv2.create_load_balancer(Name="qa-alb-setip")["LoadBalancers"][0]["LoadBalancerArn"]
    resp = elbv2.set_ip_address_type(LoadBalancerArn=arn, IpAddressType="dualstack")
    assert resp["IpAddressType"] == "dualstack"
    desc = elbv2.describe_load_balancers(LoadBalancerArns=[arn])["LoadBalancers"][0]
    assert desc["IpAddressType"] == "dualstack"


def test_alb_set_security_groups(elbv2):
    """SetSecurityGroups returns SecurityGroupIds per botocore output shape."""
    arn = elbv2.create_load_balancer(
        Name="qa-alb-setsg",
        SecurityGroups=["sg-aaa"],
    )["LoadBalancers"][0]["LoadBalancerArn"]
    resp = elbv2.set_security_groups(LoadBalancerArn=arn, SecurityGroups=["sg-bbb", "sg-ccc"])
    assert resp["SecurityGroupIds"] == ["sg-bbb", "sg-ccc"]


def _alb_http_target_setup(elbv2, lb_name, target_id, target_port, target_type="ip", protocol="HTTP"):
    """Create LB + instance/ip TG + listener + register an HTTP target.
    Returns (lb_arn, tg_arn, l_arn).
    """
    lb_arn = elbv2.create_load_balancer(Name=lb_name)["LoadBalancers"][0]["LoadBalancerArn"]
    tg_arn = elbv2.create_target_group(
        Name=f"{lb_name}-tg",
        Protocol=protocol,
        Port=target_port,
        VpcId="vpc-00000001",
        TargetType=target_type,
    )["TargetGroups"][0]["TargetGroupArn"]
    elbv2.register_targets(TargetGroupArn=tg_arn, Targets=[{"Id": target_id, "Port": target_port}])
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn,
        Protocol="HTTP",
        Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
    )["Listeners"][0]["ListenerArn"]
    return lb_arn, tg_arn, l_arn


def _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn):
    for fn, kwargs in (
        (elbv2.delete_listener, {"ListenerArn": l_arn}),
        (elbv2.delete_target_group, {"TargetGroupArn": tg_arn}),
        (elbv2.delete_load_balancer, {"LoadBalancerArn": lb_arn}),
    ):
        try:
            fn(**kwargs)
        except Exception:
            pass


@pytest.mark.serial
def test_elbv2_dataplane_forward_ip_target(elbv2):
    """ALB data plane proxies instance/ip targets over HTTP.

    The emulator's own health endpoint (127.0.0.1 at the configured gateway port from inside the
    server process) doubles as the backend, so the test needs no external
    HTTP server and works both in-container and locally.
    """
    import urllib.request as _req

    lb_name = "dp-alb-ip"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(
        elbv2, lb_name, "127.0.0.1", _SERVER_GATEWAY_PORT
    )
    try:
        url = f"{_endpoint}/_alb/{lb_name}/_ministack/health"
        resp = _req.urlopen(_req.Request(url, method="GET"))
        assert resp.status == 200
        body = json.loads(resp.read())
        assert "services" in body
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)


@pytest.mark.serial
def test_elbv2_dataplane_http2_connection_answers_past_a_thousand_requests(elbv2):
    """One HTTP/2 connection keeps answering past Hypercorn's default keep_alive_max_requests (1000): AWS closes a client
    connection by keepalive duration, not by request count."""
    import socket

    import h2.connection
    import h2.events

    lb_name = "dp-alb-h2"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", _SERVER_GATEWAY_PORT)
    parsed = urlparse(_endpoint)
    sock = socket.create_connection((parsed.hostname, parsed.port or 4566), timeout=10)
    try:
        client = h2.connection.H2Connection()
        client.initiate_connection()
        sock.sendall(client.data_to_send())
        for _ in range(1100):
            stream_id = client.get_next_available_stream_id()
            client.send_headers(stream_id, [(":method", "GET"), (":path", f"/_alb/{lb_name}/_ministack/health"),
                                            (":authority", parsed.netloc), (":scheme", "http")], end_stream=True)
            sock.sendall(client.data_to_send())
            ended = False
            while not ended:
                data = sock.recv(65535)
                assert data, f"connection closed at stream {stream_id}"
                for event in client.receive_data(data):
                    assert not isinstance(event, h2.events.ConnectionTerminated), f"GOAWAY at stream {stream_id}"
                    if isinstance(event, h2.events.DataReceived):
                        client.acknowledge_received_data(event.flow_controlled_length, event.stream_id)
                    elif isinstance(event, h2.events.StreamEnded) and event.stream_id == stream_id:
                        ended = True
                sock.sendall(client.data_to_send())
    finally:
        sock.close()
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)


def _start_echo_server(tls=False):
    """Answer every GET with the request target and headers the target received, as JSON."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            headers = {}
            for name, value in self.headers.items():
                headers.setdefault(name.lower(), []).append(value)
            body = json.dumps({"path": self.path, "headers": headers}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    if tls:
        import ssl

        from ministack.core import tls as _tls

        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(*_tls.resolve_tls_material())
        server.socket = context.wrap_socket(server.socket, server_side=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def _stop_server(server):
    server.shutdown()
    server.server_close()


def _start_h2_echo_server():
    """An HTTP/2 prior-knowledge target that answers like a gRPC server: the request in the body, grpc-status in
    trailers, and the protocol it was spoken to in a header."""
    import socket
    import threading

    import h2.config
    import h2.connection
    import h2.events

    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)

    def serve(sock):
        conn = h2.connection.H2Connection(h2.config.H2Configuration(client_side=False, header_encoding="utf-8"))
        conn.initiate_connection()
        sock.sendall(conn.data_to_send())
        requests = {}
        while True:
            data = sock.recv(65536)
            if not data:
                return
            for event in conn.receive_data(data):
                if isinstance(event, h2.events.RequestReceived):
                    requests[event.stream_id] = {"headers": dict(event.headers), "body": b""}
                elif isinstance(event, h2.events.DataReceived):
                    requests[event.stream_id]["body"] += event.data
                    conn.acknowledge_received_data(event.flow_controlled_length, event.stream_id)
                elif isinstance(event, h2.events.StreamEnded):
                    req = requests.pop(event.stream_id)
                    body = json.dumps({"path": req["headers"][":path"], "te": req["headers"].get("te"),
                                       "body": req["body"].decode()}).encode()
                    conn.send_headers(event.stream_id, [(":status", "200"), ("content-type", "application/grpc"),
                                                        ("x-spoken", "h2")])
                    conn.send_data(event.stream_id, body)
                    conn.send_headers(event.stream_id, [("grpc-status", "0"), ("grpc-message", "ok")],
                                      end_stream=True)
            sock.sendall(conn.data_to_send())

    def accept():
        while True:
            try:
                sock, _ = listener.accept()
            except OSError:
                return
            threading.Thread(target=serve, args=(sock,), daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    return listener


def _h2_request(path, body):
    """POST over HTTP/2 prior knowledge to the gateway; returns (headers, body, trailers)."""
    import socket
    from urllib.parse import urlparse

    import h2.config
    import h2.connection
    import h2.events

    url = urlparse(_endpoint)
    sock = socket.create_connection((url.hostname, url.port or 80), timeout=10)
    conn = h2.connection.H2Connection(h2.config.H2Configuration(client_side=True, header_encoding="utf-8"))
    conn.initiate_connection()
    conn.send_headers(1, [(":method", "POST"), (":scheme", "http"), (":authority", url.netloc), (":path", path),
                          ("content-type", "application/grpc"), ("te", "trailers")])
    conn.send_data(1, body, end_stream=True)
    sock.sendall(conn.data_to_send())
    headers, data, trailers = {}, b"", {}
    try:
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            for event in conn.receive_data(chunk):
                if isinstance(event, h2.events.ResponseReceived):
                    headers = dict(event.headers)
                elif isinstance(event, h2.events.DataReceived):
                    data += event.data
                    conn.acknowledge_received_data(event.flow_controlled_length, 1)
                elif isinstance(event, h2.events.TrailersReceived):
                    trailers = dict(event.headers)
                elif isinstance(event, h2.events.StreamEnded):
                    return headers, data, trailers
            sock.sendall(conn.data_to_send())
    finally:
        sock.close()
    return headers, data, trailers


def test_elbv2_dataplane_grpc_target_group_speaks_http2_with_trailers(elbv2):
    server = _start_h2_echo_server()
    port = server.getsockname()[1]
    lb_name = "dp-alb-grpc"
    lb_arn = elbv2.create_load_balancer(Name=lb_name)["LoadBalancers"][0]["LoadBalancerArn"]
    tg_arn = elbv2.create_target_group(Name=f"{lb_name}-tg", Protocol="HTTP", Port=port, VpcId="vpc-00000001",
                                       TargetType="ip", ProtocolVersion="GRPC")["TargetGroups"][0]["TargetGroupArn"]
    elbv2.register_targets(TargetGroupArn=tg_arn, Targets=[{"Id": "127.0.0.1", "Port": port}])
    l_arn = elbv2.create_listener(LoadBalancerArn=lb_arn, Protocol="HTTP", Port=80, DefaultActions=[
        {"Type": "forward", "TargetGroupArn": tg_arn}])["Listeners"][0]["ListenerArn"]
    try:
        headers, data, trailers = _h2_request(f"/_alb/{lb_name}/pkg.Svc/Call", b"payload")
        assert headers[":status"] == "200" and headers["x-spoken"] == "h2"
        assert json.loads(data) == {"path": "/pkg.Svc/Call", "te": "trailers", "body": "payload"}
        assert trailers == {"grpc-status": "0", "grpc-message": "ok"}
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        server.close()


def test_elbv2_dataplane_forwards_the_client_host_header(elbv2):
    """The target sees the client's Host, not its own address. On a default listener port (80)
    AWS removes a port the client sent."""
    server = _start_echo_server()
    lb_name = "dp-alb-host"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    try:
        for sent, received in (("app.example.test", "app.example.test"), ("app.example.test:8443", "app.example.test")):
            req = _req.Request(f"{_endpoint}/_alb/{lb_name}/", headers={"Host": sent})
            assert json.loads(_req.urlopen(req).read())["headers"]["host"] == [received]
        elbv2.modify_load_balancer_attributes(LoadBalancerArn=lb_arn, Attributes=[
            {"Key": "routing.http.preserve_host_header.enabled", "Value": "true"}])
        req = _req.Request(f"{_endpoint}/_alb/{lb_name}/", headers={"Host": "app.example.test:8443"})
        assert json.loads(_req.urlopen(req).read())["headers"]["host"] == ["app.example.test:8443"]
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_dataplane_strips_caller_sent_mtls_headers(elbv2):
    """A caller can't forge the mutual TLS headers: AWS removes every caller-sent X-Amzn-Mtls-* header on a plain
    HTTP listener and keeps the rest. Observed on AWS (us-west-2, 2026-12-17)."""
    server = _start_echo_server()
    lb_name = "dp-alb-mtls-strip"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    try:
        req = _req.Request(f"{_endpoint}/_alb/{lb_name}/", headers={
            "X-Amzn-Mtls-Clientcert-Leaf": "forged-leaf",
            "X-Amzn-Mtls-Clientcert": "forged-chain",
            "X-Amzn-Mtls-Clientcert-Subject": "CN=forged",
            "X-Some-Other": "kept",
        })
        received = json.loads(_req.urlopen(req).read())["headers"]
        assert not [name for name in received if name.startswith("x-amzn-mtls-")]
        assert received["x-some-other"] == ["kept"]
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_dataplane_https_target_group_speaks_tls_without_validating(elbv2):
    """An HTTPS target group reaches its target over TLS and accepts a certificate it cannot validate."""
    server = _start_echo_server(tls=True)
    lb_name = "dp-alb-https-tg"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1],
                                                   protocol="HTTPS")
    try:
        resp = _req.urlopen(_req.Request(f"{_endpoint}/_alb/{lb_name}/tls?x=1"))
        assert resp.status == 200
        assert json.loads(resp.read())["path"] == "/tls?x=1"
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_dataplane_lambda_target_gets_the_host_as_sent(elbv2, lam):
    fn_code = ("import json\n"
               "def handler(event, context):\n"
               "    return {'statusCode': 200, 'body': json.dumps(event['headers'])}\n")
    lb_arn, tg_arn, l_arn, _fn_arn = _alb_setup(elbv2, lam, "dp-alb-lhost", "dp-alb-lhost-fn", fn_code)
    try:
        req = _req.Request(f"{_endpoint}/_alb/dp-alb-lhost/", headers={"Host": "app.example.test:9000"})
        assert json.loads(_req.urlopen(req).read())["host"] == "app.example.test:9000"
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, "dp-alb-lhost-fn")


_ENTITY_TOO_LARGE_PAGE = (
    b"<html>\r\n"
    b"<head><title>413 Request Entity Too Large</title></head>\r\n"
    b"<body>\r\n"
    b"<center><h1>413 Request Entity Too Large</h1></center>\r\n"
    b"</body>\r\n"
    b"</html>\r\n"
)
_CHROME_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/131.0.0.0 Safari/537.36")


@pytest.mark.serial
def test_elbv2_dataplane_lambda_target_rejects_a_body_over_1_mib(elbv2, lam, cw):
    """A body over 1,048,576 bytes gets the load balancer's own 413 page; the function is not invoked."""
    suffix = _uuid_mod.uuid4().hex[:8]
    lb_name = f"alb-413-{suffix}"
    fn_name = f"alb-413-fn-{suffix}"
    fn_code = ("def handler(event, context):\n"
               "    return {'statusCode': 200, 'body': str(len(event['body']))}\n")
    lb_arn, tg_arn, l_arn, _fn_arn = _alb_setup(elbv2, lam, lb_name, fn_name, fn_code)
    try:
        url = f"{_endpoint}/_alb/{lb_name}/upload"
        with pytest.raises(HTTPError) as exc_info:
            _req.urlopen(_req.Request(url, data=b"a" * 1_048_577, method="POST"))
        assert exc_info.value.code == 413
        assert exc_info.value.headers["Content-Type"] == "text/html"
        assert exc_info.value.headers["Server"] == "awselb/2.0"
        assert exc_info.value.headers["Content-Length"] == "148"
        assert exc_info.value.headers["Connection"] == "close"
        assert exc_info.value.read() == _ENTITY_TOO_LARGE_PAGE

        padding = b"<!-- a padding to disable MSIE and Chrome friendly error page -->\r\n" * 6
        for ua, padded in (
                (_CHROME_UA, True),
                ("Mozilla/5.0 (compatible; MSIE 10.0; Windows NT 6.1; Trident/6.0)", True),
                (_CHROME_UA + " Edg/131.0.0.0", True),
                (_CHROME_UA + " OPR/115.0.0.0", True),
                ("Chrome/1", True),
                ("MSIE 6.0", True),
                ("Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:133.0) Gecko/20100101 Firefox/133.0", False),
                ("Opera/9.80 (Windows NT 6.1) Presto/2.12.388 Version/12.18", False),
                ("Mozilla/5.0 (Windows NT 10.0; Trident/7.0; rv:11.0) like Gecko", False),
                ("chrome/131", False),
                ("Gecko/20100101 Chrome/131", False)):
            with pytest.raises(HTTPError) as exc_info:
                _req.urlopen(_req.Request(url, data=b"a" * 1_048_577, method="POST", headers={"User-Agent": ua}))
            assert exc_info.value.read() == _ENTITY_TOO_LARGE_PAGE + (padding if padded else b""), ua


        end = time.time() + 60
        invocations = cw.get_metric_statistics(
            Namespace="AWS/Lambda", MetricName="Invocations",
            Dimensions=[{"Name": "FunctionName", "Value": fn_name}],
            StartTime=end - 600, EndTime=end, Period=60, Statistics=["Sum"],
        )
        assert sum(p["Sum"] for p in invocations["Datapoints"]) == 0

        resp = _req.urlopen(_req.Request(url, data=b"a" * 1_048_576, method="POST"))
        assert resp.status == 200
        assert resp.read() == b"1048576"

        def chunked(size):
            conn = http.client.HTTPConnection(urlparse(_endpoint).hostname, urlparse(_endpoint).port, timeout=60)
            try:
                conn.putrequest("POST", f"/_alb/{lb_name}/upload")
                conn.putheader("Transfer-Encoding", "chunked")
                conn.endheaders()
                conn.send(b"%x\r\n" % size + b"a" * size + b"\r\n0\r\n\r\n")
                r = conn.getresponse()
                return r.status, r.read()
            finally:
                conn.close()

        assert chunked(1_048_575) == (200, b"1048575")
        assert chunked(1_048_576) == (413, _ENTITY_TOO_LARGE_PAGE)
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, fn_name)


def test_elbv2_dataplane_ip_target_accepts_a_body_over_1_mib(elbv2):
    """The 1 MiB limit applies to Lambda targets only."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received = len(self.rfile.read(int(self.headers["Content-Length"])))
            body = str(received).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    lb_name = f"dp-alb-big-{_uuid_mod.uuid4().hex[:8]}"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    try:
        resp = _req.urlopen(_req.Request(f"{_endpoint}/_alb/{lb_name}/upload", data=b"a" * 1_048_577, method="POST"))
        assert resp.status == 200
        assert resp.read() == b"1048577"
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_oidc_redirect_uri_on_a_443_listener_drops_the_clients_port(elbv2, lam):
    name = "oidc-dp-443"
    lb_arn, tg_arn, l_arn = _alb_with_oidc(elbv2, lam, name)
    elbv2.modify_listener(ListenerArn=l_arn, Port=443, Protocol="HTTPS",
                          Certificates=[{"CertificateArn": "arn:aws:acm:us-east-1:000000000000:certificate/x"}])
    try:
        status, headers, _ = _oidc_get("/private/thing", name)
        assert status == 302
        assert parse_qs(urlparse(headers["Location"]).query)["redirect_uri"] == [
            f"https://{name}.alb.localhost/oauth2/idpresponse"]
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def test_elbv2_target_host_follows_the_listener_port():
    from ministack.services import alb

    assert alb._target_host_header("app.example.test:8443", 443) == "app.example.test"
    assert alb._target_host_header("app.example.test", 8080) == "app.example.test:8080"
    assert alb._target_host_header("app.example.test:9000", 8080) == "app.example.test:8080"
    assert alb._target_host_header("[::1]:8080", 80) == "[::1]"
    assert alb._target_host_header("[::1]", 8080) == "[::1]:8080"


def _start_chunked_server(chunks, delay):
    """Serve `chunks` with `delay` seconds between them and no Content-Length."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for i, chunk in enumerate(chunks):
                if i:
                    time.sleep(delay)
                self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
                self.wfile.flush()
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread


def _start_fixed_body_server(body):
    """Serve `body` in one shot with a Content-Length."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread


def _set_alb_config(**values):
    """Set alb module config on the server via the runtime config endpoint."""
    import urllib.request as _req

    payload = json.dumps({f"alb.{k}": v for k, v in values.items()}).encode()
    _req.urlopen(_req.Request(f"{_endpoint}/_ministack/config", data=payload, method="POST"))


def _start_dying_chunked_server(chunk):
    """Chunked target that sends one chunk then dies without the 0-length end.

    Chunked is the framing where a premature close is invisible: there is no
    declared length for the client to check, so a proxy that terminates the
    body cleanly makes a truncated stream look finished.
    """
    import socket
    import threading

    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)

    def _serve():
        try:
            conn, _ = sock.accept()
            conn.recv(4096)
            conn.sendall(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
                b"%x\r\n%s\r\n" % (len(chunk), chunk)
            )
            conn.close()
        except OSError:
            pass

    thread = threading.Thread(target=_serve, daemon=True)
    thread.start()
    return sock, thread


@pytest.mark.serial
def test_elbv2_dataplane_truncated_target_body_is_not_passed_off_as_complete(elbv2):
    """A target that dies mid-body must not read as a short but valid response.

    The proxy must withhold the terminating frame, otherwise a truncated
    chunked stream reaches the client as a well-formed one and there is nothing
    left for it to detect.
    """
    import urllib.request as _req

    sock, thread = _start_dying_chunked_server(b"partial")
    port = sock.getsockname()[1]

    lb_name = "dp-alb-dying"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", port)
    try:
        resp = _req.urlopen(_req.Request(f"{_endpoint}/_alb/{lb_name}/", method="GET"))
        with pytest.raises(Exception) as excinfo:
            resp.read()
        assert "IncompleteRead" in type(excinfo.value).__name__ or "Incomplete" in str(excinfo.value)
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        sock.close()
        thread.join(timeout=5)


def _start_raw_server(script):
    """Serve one connection by running `script(conn)` on a raw socket."""
    import socket as _socket
    import threading

    sock = _socket.socket()
    sock.setsockopt(_socket.SOL_SOCKET, _socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)

    def _serve():
        try:
            conn, _ = sock.accept()
            conn.recv(4096)
            script(conn)
            conn.close()
        except OSError:
            pass

    thread = threading.Thread(target=_serve, daemon=True)
    thread.start()
    return sock, thread


@pytest.mark.parametrize("chunked", [False, True], ids=["content-length", "chunked"])
@pytest.mark.parametrize("cookie_names", [
    ["Set-Cookie", "Set-Cookie", "Set-Cookie"],
    ["Set-Cookie", "set-cookie", "SET-COOKIE"],
], ids=["same-case", "mixed-case"])
def test_elbv2_dataplane_preserves_repeated_target_headers(elbv2, chunked, cookie_names):
    """Target cookies remain separate fields, including mixed-case names."""
    cookies = [
        "session=abc; Path=/; HttpOnly",
        "theme=dark; Expires=Wed, 09 Jun 2027 10:18:14 GMT; Path=/",
        "session=def; Path=/admin; Secure",
    ]
    body = b"target response"

    def _script(conn):
        framing = (b"Transfer-Encoding: chunked\r\n" if chunked
                   else f"Content-Length: {len(body)}\r\n".encode())
        cookie_fields = b"".join(f"{name}: {value}\r\n".encode()
                                 for name, value in zip(cookie_names, cookies))
        conn.sendall(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n"
            + cookie_fields
            + b"X-Target: first\r\nx-target: second\r\n"
            + framing + b"\r\n"
            + (b"%x\r\n%s\r\n0\r\n\r\n" % (len(body), body) if chunked else body)
        )

    sock, thread = _start_raw_server(_script)
    lb_name = f"dp-alb-headers-{_uuid_mod.uuid4().hex[:8]}"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(
        elbv2, lb_name, "127.0.0.1", sock.getsockname()[1]
    )
    try:
        with _req.urlopen(f"{_endpoint}/_alb/{lb_name}/", timeout=10) as resp:
            assert resp.status == 200
            assert resp.headers.get_all("Set-Cookie") == cookies
            assert resp.headers.get_all("X-Target") == ["first", "second"]
            assert resp.headers.get("Content-Type") == "text/plain"
            assert resp.headers.get("Content-Length") == (None if chunked else str(len(body)))
            assert (resp.headers.get("Transfer-Encoding") or "").lower() == ("chunked" if chunked else "")
            assert resp.read() == body
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        sock.close()
        thread.join(timeout=5)


def _start_request_capture_server():
    """Serve one connection: keep its raw request-header lines, answer 200 "ok"."""
    import socket as _socket
    import threading

    sock = _socket.socket()
    sock.setsockopt(_socket.SOL_SOCKET, _socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)
    header_lines = []

    def _serve():
        try:
            conn, _ = sock.accept()
            with conn:
                data = b""
                while b"\r\n\r\n" not in data:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    data += chunk
                header_lines.extend(data.partition(b"\r\n\r\n")[0].decode("latin-1").split("\r\n")[1:])
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
        except OSError:
            pass

    thread = threading.Thread(target=_serve, daemon=True)
    thread.start()
    return sock, thread, header_lines


def test_elbv2_dataplane_sends_forwarded_headers_once(elbv2):
    """A request that already carries X-Forwarded-* reaches the target with one field per name."""
    sock, thread, header_lines = _start_request_capture_server()
    lb_name = f"dp-alb-xff-{_uuid_mod.uuid4().hex[:8]}"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(
        elbv2, lb_name, "127.0.0.1", sock.getsockname()[1]
    )
    try:
        request = _req.Request(f"{_endpoint}/_alb/{lb_name}/", headers={
            "X-Forwarded-For": "203.0.113.5", "X-Forwarded-Proto": "https", "X-Forwarded-Port": "443",
        })
        with _req.urlopen(request, timeout=10) as resp:
            assert resp.read() == b"ok"
        thread.join(timeout=5)
        fields = [(n.lower(), v.strip()) for n, _, v in (line.partition(":") for line in header_lines)]
        names = [n for n, _ in fields]
        for name in ("x-forwarded-for", "x-forwarded-proto", "x-forwarded-port"):
            assert names.count(name) == 1, header_lines
        values = dict(fields)
        # The load balancer appends its client's address and states the listener's protocol and port.
        assert values["x-forwarded-for"] == "203.0.113.5, 127.0.0.1"
        assert (values["x-forwarded-proto"], values["x-forwarded-port"]) == ("http", "80")
        assert re.fullmatch(r"Root=1-[0-9a-f]{8}-[0-9a-f]{24}", values["x-amzn-trace-id"])
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        sock.close()
        thread.join(timeout=5)


def test_elbv2_target_connection_closed_when_the_caller_stops_waiting():
    """A caller that gives up before the target answers closes the target connection
    instead of leaving it open for the idle timeout."""
    import asyncio
    import socket as _socket
    import threading

    from ministack.services import alb

    sock = _socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)
    port = sock.getsockname()[1]
    closed = threading.Event()

    def _serve():
        conn, _ = sock.accept()
        with conn:
            conn.settimeout(30)
            data = b""
            while b"\r\n\r\n" not in data:
                data += conn.recv(4096)
            if conn.recv(4096) == b"":
                closed.set()

    thread = threading.Thread(target=_serve, daemon=True)
    thread.start()

    async def _give_up():
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(alb._proxy_http_target(
                {"Id": "127.0.0.1", "Port": port}, {"Port": port}, "GET", "/", {}, b"", {},
            ), 0.5)
        return await asyncio.to_thread(closed.wait, 5)

    try:
        assert asyncio.run(_give_up())
    finally:
        sock.close()
        thread.join(timeout=35)


@pytest.mark.serial
def test_elbv2_dataplane_connection_close_target_gets_the_idle_timeout(elbv2):
    """A `Connection: close` target must be bounded by the idle timeout too.

    http.client drops conn.sock for any will_close response, so a timeout set
    after getresponse() silently never lands and the connect deadline governs
    the whole stream.
    """
    import urllib.request as _req

    def _script(conn):
        conn.sendall(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
            b"Connection: close\r\n\r\ndata: a\n\n"
        )
        time.sleep(3.0)
        conn.sendall(b"data: b\n\n")

    sock, thread = _start_raw_server(_script)
    port = sock.getsockname()[1]

    lb_name = "dp-alb-close"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", port)
    try:
        _set_alb_config(TARGET_CONNECT_TIMEOUT=1.0, TARGET_IDLE_TIMEOUT=30.0)
        body = _req.urlopen(_req.Request(f"{_endpoint}/_alb/{lb_name}/", method="GET")).read()
        assert body.count(b"data:") == 2, f"stream cut short at the connect deadline: {body!r}"
    finally:
        _set_alb_config(TARGET_CONNECT_TIMEOUT=10.0, TARGET_IDLE_TIMEOUT=60.0)
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        sock.close()
        thread.join(timeout=5)


@pytest.mark.serial
def test_elbv2_dataplane_slow_target_headers_are_not_a_connect_failure(elbv2):
    """A target slow to send headers is idle, not unreachable.

    The connect deadline covers establishing the connection; waiting on the
    response belongs to the idle budget.
    """
    import urllib.request as _req

    def _script(conn):
        time.sleep(3.0)
        conn.sendall(
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello"
        )

    sock, thread = _start_raw_server(_script)
    port = sock.getsockname()[1]

    lb_name = "dp-alb-slowhdr"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", port)
    try:
        _set_alb_config(TARGET_CONNECT_TIMEOUT=1.0, TARGET_IDLE_TIMEOUT=30.0)
        resp = _req.urlopen(_req.Request(f"{_endpoint}/_alb/{lb_name}/", method="GET"))
        assert resp.status == 200
        assert resp.read() == b"hello"
    finally:
        _set_alb_config(TARGET_CONNECT_TIMEOUT=10.0, TARGET_IDLE_TIMEOUT=60.0)
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        sock.close()
        thread.join(timeout=5)


@pytest.mark.serial
def test_elbv2_dataplane_streams_target_response(elbv2):
    """A streaming target reaches the client as it produces, not at the end.

    Four chunks 0.25s apart: buffering makes the first byte land with the last
    one, so first-byte time would equal total time.
    """
    import urllib.request as _req

    chunks = [b"chunk-%d" % i for i in range(4)]
    delay = 0.25
    server, thread = _start_chunked_server(chunks, delay)
    port = server.server_address[1]

    lb_name = "dp-alb-stream"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", port)
    try:
        started = time.monotonic()
        resp = _req.urlopen(_req.Request(f"{_endpoint}/_alb/{lb_name}/", method="GET"))
        first = resp.read(len(chunks[0]))
        first_byte_at = time.monotonic() - started
        rest = resp.read()
        total_at = time.monotonic() - started

        assert resp.status == 200
        assert first + rest == b"".join(chunks)
        # Three inter-chunk gaps, so the body spans ~0.75s. Half of that is a
        # wide margin against scheduling noise while still failing outright if
        # the response is buffered.
        assert first_byte_at < total_at - (delay * 3) / 2, (
            f"first byte at {first_byte_at:.3f}s, complete at {total_at:.3f}s — response was buffered"
        )
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.mark.serial
def test_elbv2_dataplane_response_carries_the_load_balancers_date_once(elbv2):
    """A load balancer writes its own Date in place of the target's; the response carries one."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _StaleDate(BaseHTTPRequestHandler):
        def date_time_string(self, timestamp=None):
            return "Mon, 01 Jan 2001 00:00:00 GMT"

        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), _StaleDate)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    lb_name = "dp-alb-date"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    try:
        resp = _req.urlopen(_req.Request(f"{_endpoint}/_alb/{lb_name}/", method="GET"))
        resp.read()
        dates = resp.headers.get_all("Date")
        assert len(dates) == 1 and "2001" not in dates[0]
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.mark.serial
def test_elbv2_dataplane_non_streaming_body_is_intact(elbv2):
    """A plain Content-Length response survives the read loop unchanged.

    The body is larger than one read so a truncating or mis-ordered loop shows
    up as a length or content mismatch. The framing is asserted too: AWS ALB
    passes the target's Content-Length through rather than re-chunking, so a
    fixed-length target must not arrive chunked.
    """
    import urllib.request as _req

    body = bytes(range(256)) * 1024  # 256 KiB, spans several reads
    server, thread = _start_fixed_body_server(body)
    port = server.server_address[1]

    lb_name = "dp-alb-fixed"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", port)
    try:
        resp = _req.urlopen(_req.Request(f"{_endpoint}/_alb/{lb_name}/", method="GET"))
        received = resp.read()
        assert resp.status == 200
        assert resp.headers.get("Content-Type") == "application/octet-stream"
        assert resp.headers.get("Content-Length") == str(len(body))
        assert resp.headers.get("Transfer-Encoding") is None
        assert len(received) == len(body)
        assert received == body
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.mark.serial
def test_elbv2_dataplane_forward_instance_target_hostname(elbv2):
    """Instance targets resolve the Id as a hostname (no EC2 metadata in an
    emulator), so localhost works as an instance Id too."""
    import urllib.request as _req

    lb_name = "dp-alb-inst"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(
        elbv2, lb_name, "localhost", _SERVER_GATEWAY_PORT, target_type="instance"
    )
    try:
        url = f"{_endpoint}/_alb/{lb_name}/_ministack/health"
        resp = _req.urlopen(_req.Request(url, method="GET"))
        assert resp.status == 200
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)


@pytest.mark.serial
def test_elbv2_dataplane_ip_target_unreachable_returns_502(elbv2):
    """Connection failures surface as 502 Bad Gateway, like a real ALB."""
    import urllib.error as _err
    import urllib.request as _req

    lb_name = "dp-alb-dead"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", 59999)
    try:
        url = f"{_endpoint}/_alb/{lb_name}/anything"
        with pytest.raises(_err.HTTPError) as exc_info:
            _req.urlopen(_req.Request(url, method="GET"))
        assert exc_info.value.code == 502
        body = json.loads(exc_info.value.read())
        assert "connect error" in body["message"]
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)


def test_alb_load_balancers_are_region_isolated(elbv2):
    """A load balancer created in us-east-1 must not be visible from us-west-2."""
    import boto3

    elbv2_west = boto3.client(
        "elbv2", endpoint_url=_endpoint,
        aws_access_key_id="test", aws_secret_access_key="test",
        region_name="us-west-2",
    )
    name = f"iso-{_uuid_mod.uuid4().hex[:8]}"
    arn = elbv2.create_load_balancer(
        Name=name, Type="application", Scheme="internet-facing",
    )["LoadBalancers"][0]["LoadBalancerArn"]
    assert ":us-east-1:" in arn
    try:
        east = [lb["LoadBalancerArn"] for lb in elbv2.describe_load_balancers()["LoadBalancers"]]
        west = [lb["LoadBalancerArn"] for lb in elbv2_west.describe_load_balancers()["LoadBalancers"]]
        assert arn in east
        assert arn not in west
    finally:
        elbv2.delete_load_balancer(LoadBalancerArn=arn)


def test_alb_rule_condition_accepts_typed_config_shape(elbv2):
    """A rule condition's values may arrive as PathPatternConfig, not a flat Values list.

    The Terraform AWS provider sends the typed form. Parsing only the legacy flat
    list records an empty condition, so the rule matches nothing and every request
    falls through to the listener's default action.
    """
    vpc = "vpc-typedcond"
    lb = elbv2.create_load_balancer(Name="typedcond-lb", Subnets=["subnet-1"])["LoadBalancers"][0]
    tg = elbv2.create_target_group(Name="typedcond-tg", Port=80, Protocol="HTTP", VpcId=vpc)["TargetGroups"][0]
    listener = elbv2.create_listener(
        LoadBalancerArn=lb["LoadBalancerArn"], Protocol="HTTP", Port=80,
        DefaultActions=[{
            "Type": "fixed-response",
            "FixedResponseConfig": {"StatusCode": "200", "ContentType": "text/plain", "MessageBody": "OK"},
        }],
    )["Listeners"][0]

    # botocore serialises this as Conditions.member.1.PathPatternConfig.Values.member.1
    elbv2.create_rule(
        ListenerArn=listener["ListenerArn"],
        Priority=1,
        Conditions=[{"Field": "path-pattern", "PathPatternConfig": {"Values": ["/q"]}}],
        Actions=[{"Type": "forward", "TargetGroupArn": tg["TargetGroupArn"]}],
    )

    rules = elbv2.describe_rules(ListenerArn=listener["ListenerArn"])["Rules"]
    rule = next(r for r in rules if r.get("Priority") == "1")
    cond = rule["Conditions"][0]
    assert cond["Field"] == "path-pattern"
    assert cond["Values"] == ["/q"], f"condition values were dropped: {cond}"
    # AWS answers with both shapes. A client reading only the typed config — the
    # Terraform provider does — sees an empty condition without this, and plans a
    # change on every run to put the values back.
    assert cond["PathPatternConfig"]["Values"] == ["/q"], f"typed config not returned: {cond}"


def test_alb_rule_condition_still_accepts_flat_values(elbv2):
    """The legacy flat Values list must keep working."""
    vpc = "vpc-flatcond"
    lb = elbv2.create_load_balancer(Name="flatcond-lb", Subnets=["subnet-1"])["LoadBalancers"][0]
    tg = elbv2.create_target_group(Name="flatcond-tg", Port=80, Protocol="HTTP", VpcId=vpc)["TargetGroups"][0]
    listener = elbv2.create_listener(
        LoadBalancerArn=lb["LoadBalancerArn"], Protocol="HTTP", Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": tg["TargetGroupArn"]}],
    )["Listeners"][0]

    elbv2.create_rule(
        ListenerArn=listener["ListenerArn"],
        Priority=5,
        Conditions=[{"Field": "path-pattern", "Values": ["/legacy"]}],
        Actions=[{"Type": "forward", "TargetGroupArn": tg["TargetGroupArn"]}],
    )

    rules = elbv2.describe_rules(ListenerArn=listener["ListenerArn"])["Rules"]
    rule = next(r for r in rules if r.get("Priority") == "5")
    assert rule["Conditions"][0]["Values"] == ["/legacy"]


def test_alb_rule_conditions_round_trip_in_both_shapes(elbv2):
    """host-header and http-request-method must also come back in their typed config."""
    vpc = "vpc-bothshapes"
    lb = elbv2.create_load_balancer(Name="bothshapes-lb", Subnets=["subnet-1"])["LoadBalancers"][0]
    tg = elbv2.create_target_group(Name="bothshapes-tg", Port=80, Protocol="HTTP", VpcId=vpc)["TargetGroups"][0]
    listener = elbv2.create_listener(
        LoadBalancerArn=lb["LoadBalancerArn"], Protocol="HTTP", Port=80,
        DefaultActions=[{"Type": "forward", "TargetGroupArn": tg["TargetGroupArn"]}],
    )["Listeners"][0]

    cases = [
        (20, {"Field": "host-header", "HostHeaderConfig": {"Values": ["api.example.com"]}},
         "HostHeaderConfig", ["api.example.com"]),
        (21, {"Field": "http-request-method", "HttpRequestMethodConfig": {"Values": ["POST"]}},
         "HttpRequestMethodConfig", ["POST"]),
    ]
    for priority, condition, config_key, expected in cases:
        elbv2.create_rule(
            ListenerArn=listener["ListenerArn"], Priority=priority, Conditions=[condition],
            Actions=[{"Type": "forward", "TargetGroupArn": tg["TargetGroupArn"]}],
        )

    rules = {r["Priority"]: r for r in elbv2.describe_rules(ListenerArn=listener["ListenerArn"])["Rules"]}
    for priority, _cond, config_key, expected in cases:
        cond = rules[str(priority)]["Conditions"][0]
        assert cond["Values"] == expected
        assert cond[config_key]["Values"] == expected, f"{config_key} not returned: {cond}"


# ===========================================================================
# authenticate-oidc listener action
# ===========================================================================


class _NoRedirect(_req.HTTPRedirectHandler):
    """Keep redirects visible: the 302 is the assertion, and its Location
    points at an identity provider that does not exist."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_oidc_opener = _req.build_opener(_NoRedirect)


def _oidc_get(path, host, headers=None):
    req = _req.Request(f"{_endpoint}{path}", method="GET")
    req.add_header("Host", f"{host}.alb.localhost:{_EXECUTE_PORT}")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        resp = _oidc_opener.open(req)
        return resp.status, dict(resp.headers), resp.read()
    except HTTPError as e:
        return e.code, dict(e.headers), e.read()



def _oidc_action(order=1, **overrides):
    cfg = {
        "Issuer": "https://idp.example.com",
        "AuthorizationEndpoint": "https://idp.example.com/authorize",
        "TokenEndpoint": "https://idp.example.com/token",
        "UserInfoEndpoint": "https://idp.example.com/userinfo",
        "ClientId": "client-abc",
        "ClientSecret": "shhh",
        "Scope": "openid email",
        "SessionTimeout": 3600,
    }
    cfg.update(overrides)
    return {"Type": "authenticate-oidc", "Order": order, "AuthenticateOidcConfig": cfg}


# --------------------------------------------------------------- control plane

def test_authenticate_oidc_config_round_trips(elbv2):
    """The rule survives Create -> Describe with its configuration intact."""
    lb = elbv2.create_load_balancer(Name="oidc-rt")["LoadBalancers"][0]
    tg = elbv2.create_target_group(Name="oidc-rt-tg", TargetType="lambda")["TargetGroups"][0]
    try:
        listener = elbv2.create_listener(
            LoadBalancerArn=lb["LoadBalancerArn"], Protocol="HTTP", Port=80,
            DefaultActions=[
                _oidc_action(order=1),
                {"Type": "forward", "Order": 2, "TargetGroupArn": tg["TargetGroupArn"]},
            ],
        )["Listeners"][0]

        described = elbv2.describe_listeners(ListenerArns=[listener["ListenerArn"]])["Listeners"][0]
        actions = sorted(described["DefaultActions"], key=lambda a: a.get("Order", 1))
        assert [a["Type"] for a in actions] == ["authenticate-oidc", "forward"]

        cfg = actions[0]["AuthenticateOidcConfig"]
        assert cfg["Issuer"] == "https://idp.example.com"
        assert cfg["AuthorizationEndpoint"] == "https://idp.example.com/authorize"
        assert cfg["TokenEndpoint"] == "https://idp.example.com/token"
        assert cfg["ClientId"] == "client-abc"
        assert cfg["Scope"] == "openid email"
        assert cfg["SessionTimeout"] == 3600
        # Defaults AWS fills in when the caller omits them.
        assert cfg["SessionCookieName"] == "AWSELBAuthSessionCookie"
        assert cfg["OnUnauthenticatedRequest"] == "authenticate"
        # AWS never echoes the secret back, and neither do we.
        assert "ClientSecret" not in cfg
    finally:
        elbv2.delete_load_balancer(LoadBalancerArn=lb["LoadBalancerArn"])
        elbv2.delete_target_group(TargetGroupArn=tg["TargetGroupArn"])


def test_authenticate_oidc_config_round_trips_on_a_rule(elbv2):
    """A path-based rule carries the action just as a listener default does."""
    lb = elbv2.create_load_balancer(Name="oidc-rule")["LoadBalancers"][0]
    tg = elbv2.create_target_group(Name="oidc-rule-tg", TargetType="lambda")["TargetGroups"][0]
    try:
        listener = elbv2.create_listener(
            LoadBalancerArn=lb["LoadBalancerArn"], Protocol="HTTP", Port=80,
            DefaultActions=[{"Type": "forward", "TargetGroupArn": tg["TargetGroupArn"]}],
        )["Listeners"][0]
        rule = elbv2.create_rule(
            ListenerArn=listener["ListenerArn"], Priority=10,
            Conditions=[{"Field": "path-pattern", "Values": ["/private/*"]}],
            Actions=[
                _oidc_action(order=1, SessionCookieName="MySession"),
                {"Type": "forward", "Order": 2, "TargetGroupArn": tg["TargetGroupArn"]},
            ],
        )["Rules"][0]

        described = elbv2.describe_rules(RuleArns=[rule["RuleArn"]])["Rules"][0]
        actions = sorted(described["Actions"], key=lambda a: a.get("Order", 1))
        assert actions[0]["AuthenticateOidcConfig"]["SessionCookieName"] == "MySession"
    finally:
        elbv2.delete_load_balancer(LoadBalancerArn=lb["LoadBalancerArn"])
        elbv2.delete_target_group(TargetGroupArn=tg["TargetGroupArn"])


# ------------------------------------------------------------------- sharding

def test_session_cookie_fits_the_browser_ceiling():
    """Every shard must fit in 4096 bytes including its name and attributes.

    A shard sized to 4096 bytes of value alone yields a Set-Cookie the browser
    silently discards, which is indistinguishable from having no session.
    """
    from ministack.services import alb

    session = {"id_token": "x" * 12000, "access_token": "y" * 4000, "exp": 99999999999}
    cookies = alb._oidc_session_cookies("AWSELBAuthSessionCookie", session, 3600, secure=True)

    assert len(cookies) > 1, "a session this size must shard"
    for cookie in cookies:
        assert len(cookie) <= alb.OIDC_COOKIE_MAX_BYTES, (
            f"shard is {len(cookie)} bytes, over the {alb.OIDC_COOKIE_MAX_BYTES} ceiling"
        )
        assert "; Path=/" in cookie and "; HttpOnly" in cookie
        assert "; Max-Age=3600" in cookie
        assert "; Secure" in cookie


def test_session_cookie_shards_are_named_in_sequence():
    from ministack.services import alb

    cookies = alb._oidc_session_cookies("AWSELBAuthSessionCookie",
                                        {"id_token": "x" * 12000}, 60, secure=False)
    for index, cookie in enumerate(cookies):
        assert cookie.startswith(f"AWSELBAuthSessionCookie-{index}=")
    assert "; Secure" not in cookies[0], "plain HTTP must not mark the cookie Secure"


def test_session_survives_a_shard_round_trip():
    from ministack.services import alb

    original = {"sub": "user-1", "email": "a@example.com",
                "id_token": "j" * 9000, "exp": 123}
    cookies = alb._oidc_session_cookies("AWSELBAuthSessionCookie", original, 3600, False)

    jar = {}
    for cookie in cookies:
        name, _, rest = cookie.partition("=")
        jar[name] = rest.split(";", 1)[0]

    assert alb._oidc_read_session(jar, "AWSELBAuthSessionCookie") == original


def test_a_missing_shard_invalidates_the_session():
    """A gap in the sequence means the client lost part of the session."""
    from ministack.services import alb

    cookies = alb._oidc_session_cookies("AWSELBAuthSessionCookie",
                                        {"id_token": "j" * 9000}, 3600, False)
    assert len(cookies) > 2
    jar = {}
    for cookie in cookies:
        name, _, rest = cookie.partition("=")
        jar[name] = rest.split(";", 1)[0]
    del jar["AWSELBAuthSessionCookie-1"]

    assert alb._oidc_read_session(jar, "AWSELBAuthSessionCookie") is None


def test_no_session_cookie_reads_as_no_session():
    from ministack.services import alb
    assert alb._oidc_read_session({}, "AWSELBAuthSessionCookie") is None
    assert alb._oidc_read_session({"AWSELBAuthSessionCookie-0": "not-base64!!"},
                                  "AWSELBAuthSessionCookie") is None


def test_cookie_header_parsing():
    from ministack.services import alb
    jar = alb._oidc_parse_cookies({"cookie": "a=1; b = 2 ;c=3; malformed"})
    assert jar == {"a": "1", "b": "2", "c": "3"}
    assert alb._oidc_parse_cookies({}) == {}


def test_claims_are_read_without_verification():
    """The ID token arrives over the back channel, so there is nothing to verify."""
    import base64

    from ministack.services import alb

    payload = base64.urlsafe_b64encode(
        json.dumps({"sub": "abc", "email": "a@example.com"}).encode()
    ).decode().rstrip("=")
    assert alb._oidc_claims(f"header.{payload}.signature")["sub"] == "abc"
    assert alb._oidc_claims("not-a-jwt") == {}


# ------------------------------------------------------------------ data plane

def _alb_with_oidc(elbv2, lam, name, **cfg_overrides):
    """Build an ALB whose only rule authenticates, then forwards to a Lambda."""
    fn_code = (
        "import json\n"
        "def handler(event, context):\n"
        "    h = {k.lower(): v for k, v in (event.get('headers') or {}).items()}\n"
        "    return {'statusCode': 200, 'headers': {'Content-Type': 'application/json'},\n"
        "            'body': json.dumps({'identity': h.get('x-amzn-oidc-identity'),\n"
        "                                'data': bool(h.get('x-amzn-oidc-data'))})}\n"
    )
    lb_arn, tg_arn, l_arn, fn_arn = _alb_setup(elbv2, lam, name, f"{name}-fn", fn_code)
    elbv2.modify_listener(
        ListenerArn=l_arn,
        DefaultActions=[
            _oidc_action(order=1, **cfg_overrides),
            {"Type": "forward", "Order": 2, "TargetGroupArn": tg_arn},
        ],
    )
    return lb_arn, tg_arn, l_arn




def test_unauthenticated_request_redirects_to_the_identity_provider(elbv2, lam):
    name = "oidc-dp-redir"
    lb_arn, tg_arn, l_arn = _alb_with_oidc(elbv2, lam, name)
    try:
        status, headers, _ = _oidc_get("/private/thing", name)
        assert status == 302

        location = urlparse(headers["Location"])
        assert location.netloc == "idp.example.com"
        assert location.path == "/authorize"

        q = parse_qs(location.query)
        assert q["client_id"] == ["client-abc"]
        assert q["response_type"] == ["code"]
        assert q["scope"] == ["openid email"]
        assert q["redirect_uri"] == [f"http://{name}.alb.localhost:{_EXECUTE_PORT}/oauth2/idpresponse"]
        assert q["state"], "the provider must be given a state to return"
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def test_on_unauthenticated_request_allow_lets_the_request_through(elbv2, lam):
    name = "oidc-dp-allow"
    lb_arn, tg_arn, l_arn = _alb_with_oidc(elbv2, lam, name, OnUnauthenticatedRequest="allow")
    try:
        status, _, body = _oidc_get("/public", name)
        assert status == 200
        # The target runs, but with no identity attached.
        assert json.loads(body)["identity"] is None
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def test_on_unauthenticated_request_deny_refuses(elbv2, lam):
    name = "oidc-dp-deny"
    lb_arn, tg_arn, l_arn = _alb_with_oidc(elbv2, lam, name, OnUnauthenticatedRequest="deny")
    try:
        status, _, _ = _oidc_get("/private", name)
        assert status == 401
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def test_a_valid_session_reaches_the_target_with_identity_attached(elbv2, lam):
    name = "oidc-dp-session"
    lb_arn, tg_arn, l_arn = _alb_with_oidc(elbv2, lam, name)
    try:
        from ministack.services import alb

        session = {"claims": {"sub": "user-42", "email": "u@example.com"},
                   "access_token": "at",
                   "exp": int(time.time()) + 600}
        cookies = alb._oidc_session_cookies("AWSELBAuthSessionCookie", session, 600, False)
        jar = "; ".join(c.split(";", 1)[0] for c in cookies)

        status, _, body = _oidc_get("/private", name, {"Cookie": jar})
        assert status == 200
        payload = json.loads(body)
        assert payload["identity"] == "user-42"
        assert payload["data"] is True
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def test_an_expired_session_redirects_again(elbv2, lam):
    name = "oidc-dp-expired"
    lb_arn, tg_arn, l_arn = _alb_with_oidc(elbv2, lam, name)
    try:
        from ministack.services import alb

        session = {"sub": "user-42", "exp": int(time.time()) - 1}
        cookies = alb._oidc_session_cookies("AWSELBAuthSessionCookie", session, 600, False)
        jar = "; ".join(c.split(";", 1)[0] for c in cookies)

        status, headers, _ = _oidc_get("/private", name, {"Cookie": jar})
        assert status == 302
        assert "idp.example.com" in headers["Location"]
        # The dead shards are cleared so they cannot be replayed.
        assert "Set-Cookie" in headers
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def test_a_callback_without_a_matching_request_is_refused(elbv2, lam):
    """A replayed or forged callback has no pending state to match."""
    name = "oidc-dp-badcb"
    lb_arn, tg_arn, l_arn = _alb_with_oidc(elbv2, lam, name)
    try:
        status, _, _ = _oidc_get("/oauth2/idpresponse?code=abc&state=never-issued", name)
        assert status == 401
        status, _, _ = _oidc_get("/oauth2/idpresponse", name)
        assert status == 401
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def test_a_custom_session_cookie_name_is_honoured(elbv2, lam):
    name = "oidc-dp-cookiename"
    lb_arn, tg_arn, l_arn = _alb_with_oidc(elbv2, lam, name, SessionCookieName="MySession")
    try:
        from ministack.services import alb

        session = {"claims": {"sub": "user-9"}, "exp": int(time.time()) + 600}
        cookies = alb._oidc_session_cookies("MySession", session, 600, False)
        jar = "; ".join(c.split(";", 1)[0] for c in cookies)

        status, _, body = _oidc_get("/private", name, {"Cookie": jar})
        assert status == 200
        assert json.loads(body)["identity"] == "user-9"

        # The default name must not be accepted when another was configured.
        wrong = alb._oidc_session_cookies("AWSELBAuthSessionCookie", session, 600, False)
        wrong_jar = "; ".join(c.split(";", 1)[0] for c in wrong)
        status, _, _ = _oidc_get("/private", name, {"Cookie": wrong_jar})
        assert status == 302
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def _oidc_get_url(url, host):
    req = _req.Request(url, method="GET")
    req.add_header("Host", host)
    try:
        resp = _oidc_opener.open(req)
        return resp.status, dict(resp.headers), resp.read()
    except HTTPError as e:
        return e.code, dict(e.headers), e.read()


def _cognito_pool_for_alb(idp, name, callback):
    pool = idp.create_user_pool(PoolName=name)["UserPool"]
    domain = f"{name}-{_uuid_mod.uuid4().hex[:8]}"
    idp.create_user_pool_domain(Domain=domain, UserPoolId=pool["Id"])
    client = idp.create_user_pool_client(
        UserPoolId=pool["Id"], ClientName=name, GenerateSecret=True,
        AllowedOAuthFlows=["code"], AllowedOAuthFlowsUserPoolClient=True,
        AllowedOAuthScopes=["openid", "email"], CallbackURLs=[callback],
        SupportedIdentityProviders=["COGNITO"],
    )["UserPoolClient"]
    return pool, domain, client


def _cognito_action(pool, client, domain, order=1, **extra):
    return {"Type": "authenticate-cognito", "Order": order, "AuthenticateCognitoConfig": {
        "UserPoolArn": pool["Arn"], "UserPoolClientId": client["ClientId"], "UserPoolDomain": domain, **extra}}


def test_authenticate_cognito_control_plane_errors(elbv2, cognito_idp):
    """Captured from AWS: HTTPS only, and the client and domain must belong to the pool."""
    pool, domain, client = _cognito_pool_for_alb(cognito_idp, "albcog-cp", "https://example.com/cb")
    lb = elbv2.create_load_balancer(Name="albcog-cp")["LoadBalancers"][0]
    tg = elbv2.create_target_group(Name="albcog-cp-tg", TargetType="lambda")["TargetGroups"][0]
    forward = {"Type": "forward", "Order": 2, "TargetGroupArn": tg["TargetGroupArn"]}
    try:
        with pytest.raises(ClientError) as exc:
            elbv2.create_listener(LoadBalancerArn=lb["LoadBalancerArn"], Protocol="HTTP", Port=80,
                                  DefaultActions=[_cognito_action(pool, client, domain), forward])
        assert exc.value.response["Error"]["Code"] == "InvalidLoadBalancerAction"
        assert exc.value.response["Error"]["Message"] == (
            "Actions of type 'authenticate-cognito' are supported only on HTTPS listeners")
        assert elbv2.describe_listeners(LoadBalancerArn=lb["LoadBalancerArn"])["Listeners"] == []

        l_arn = elbv2.create_listener(LoadBalancerArn=lb["LoadBalancerArn"], Protocol="HTTPS", Port=443,
                                      DefaultActions=[_cognito_action(pool, client, domain), forward],
                                      )["Listeners"][0]["ListenerArn"]
        cond = [{"Field": "path-pattern", "Values": ["/x"]}]
        bad_client = {**client, "ClientId": "1example23456789example2345"}
        bad_pool = {**pool, "Arn": pool["Arn"].rsplit("/", 1)[0] + "/us-east-1_NoSuchPool"}
        cases = [
            (_cognito_action(pool, bad_client, domain),
             "The user pool client '1example23456789example2345' does not exist in the provided user pool"),
            (_cognito_action(bad_pool, client, domain),
             f"The user pool client '{client['ClientId']}' does not exist in the provided user pool"),
            (_cognito_action(pool, client, "albcog-no-such-domain"),
             "The user pool domain 'albcog-no-such-domain' is not associated with the provided user pool"),
        ]
        for priority, (action, message) in enumerate(cases, start=1):
            with pytest.raises(ClientError) as exc:
                elbv2.create_rule(ListenerArn=l_arn, Priority=priority, Conditions=cond, Actions=[action, forward])
            assert exc.value.response["Error"]["Code"] == "InvalidLoadBalancerAction"
            assert exc.value.response["Error"]["Message"] == message
        full_host = f"{domain}.auth.us-east-1.amazoncognito.com"
        rule = elbv2.create_rule(ListenerArn=l_arn, Priority=10, Conditions=cond,
                                 Actions=[_cognito_action(pool, client, full_host), forward])["Rules"][0]
        assert rule["Actions"][0]["AuthenticateCognitoConfig"]["UserPoolDomain"] == full_host

        with pytest.raises(ClientError) as exc:
            elbv2.modify_listener(ListenerArn=l_arn, Protocol="HTTP", Port=80)
        assert exc.value.response["Error"]["Code"] == "InvalidLoadBalancerAction"
        assert elbv2.describe_listeners(ListenerArns=[l_arn])["Listeners"][0]["Protocol"] == "HTTPS"
    finally:
        elbv2.delete_load_balancer(LoadBalancerArn=lb["LoadBalancerArn"])
        elbv2.delete_target_group(TargetGroupArn=tg["TargetGroupArn"])
        cognito_idp.delete_user_pool_domain(Domain=domain, UserPoolId=pool["Id"])
        cognito_idp.delete_user_pool(UserPoolId=pool["Id"])


def _b64json(segment):
    return json.loads(base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4)))


def test_authenticate_cognito_signs_in_through_the_user_pool(elbv2, lam, cognito_idp):
    """The flow and headers captured from AWS: redirect to the pool domain, sign in, claims to the target."""
    name = "albcog-dp"
    host = f"{name}.alb.localhost"
    callback = f"https://{host}/oauth2/idpresponse"
    pool, domain, client = _cognito_pool_for_alb(cognito_idp, name, callback)
    cognito_idp.admin_create_user(UserPoolId=pool["Id"], Username="albuser", MessageAction="SUPPRESS",
                                  UserAttributes=[{"Name": "email", "Value": "albuser@example.com"},
                                                  {"Name": "email_verified", "Value": "true"}])
    cognito_idp.admin_set_user_password(UserPoolId=pool["Id"], Username="albuser",
                                        Password="Passw0rd!Passw0rd", Permanent=True)
    fn_code = ("import json\n"
               "def handler(event, context):\n"
               "    h = {k.lower(): v for k, v in (event.get('headers') or {}).items()}\n"
               "    return {'statusCode': 200, 'body': json.dumps({k: v for k, v in h.items()\n"
               "                                                    if k.startswith('x-amzn-oidc')})}\n")
    lb_arn, tg_arn, l_arn, _ = _alb_setup(elbv2, lam, name, f"{name}-fn", fn_code)
    try:
        elbv2.delete_listener(ListenerArn=l_arn)
        l_arn = elbv2.create_listener(
            LoadBalancerArn=lb_arn, Protocol="HTTPS", Port=443,
            DefaultActions=[_cognito_action(pool, client, domain),
                            {"Type": "forward", "Order": 2, "TargetGroupArn": tg_arn}])["Listeners"][0]["ListenerArn"]
        rule_cond = [{"Field": "path-pattern", "Values": ["/deny"]}]
        elbv2.create_rule(ListenerArn=l_arn, Priority=1, Conditions=rule_cond, Actions=[
            _cognito_action(pool, client, domain, OnUnauthenticatedRequest="deny"),
            {"Type": "forward", "Order": 2, "TargetGroupArn": tg_arn}])
        elbv2.create_rule(ListenerArn=l_arn, Priority=2, Conditions=[{"Field": "path-pattern", "Values": ["/extra"]}],
                          Actions=[_cognito_action(pool, client, domain, Scope="openid email",
                                                   AuthenticationRequestExtraParams={"prompt": "login"}),
                                   {"Type": "forward", "Order": 2, "TargetGroupArn": tg_arn}])

        status, headers, body = _oidc_get("/deny", name)
        assert status == 401
        assert body == (b"<html>\r\n<head><title>401 Authorization Required</title></head>\r\n<body>\r\n"
                        b"<center><h1>401 Authorization Required</h1></center>\r\n</body>\r\n</html>\r\n")

        status, headers, _ = _oidc_get("/extra", name)
        query = urlparse(headers["Location"]).query
        assert [k for k, _ in parse_qsl(query)] == [
            "client_id", "redirect_uri", "response_type", "scope", "state", "prompt"]
        assert parse_qs(query)["scope"] == ["openid email"]

        status, headers, _ = _oidc_get("/hello?x=1", name)
        assert status == 302
        location = urlparse(headers["Location"])
        assert f"{location.scheme}://{location.netloc}{location.path}" == (
            f"https://{domain}.auth.us-east-1.amazoncognito.com/oauth2/authorize")
        query = parse_qs(location.query)
        assert query["client_id"] == [client["ClientId"]]
        assert query["redirect_uri"] == [callback]
        assert query["response_type"] == ["code"] and query["scope"] == ["openid"]

        form = urlencode({"client_id": client["ClientId"], "redirect_uri": callback, "response_type": "code",
                          "scope": "openid", "state": query["state"][0],
                          "username": "albuser", "password": "Passw0rd!Passw0rd"}).encode()
        # With the pool domain routed to MiniStack, as for iss: the gateway serves its authorize endpoint.
        status, _, page = _oidc_get_url(f"{_endpoint}/oauth2/authorize?{location.query}", location.netloc)
        assert status == 200 and b"<form" in page
        try:
            _oidc_opener.open(_req.Request(f"{_endpoint}/login", data=form, method="POST"))
            raise AssertionError("login did not redirect")
        except HTTPError as e:
            assert e.code == 302
            back = urlparse(e.headers["Location"])
        assert f"{back.scheme}://{back.netloc}{back.path}" == callback

        req = _req.Request(f"{_endpoint}/oauth2/idpresponse?{back.query}", method="GET")
        req.add_header("Host", f"{host}:{_EXECUTE_PORT}")
        try:
            _oidc_opener.open(req)
            raise AssertionError("idpresponse did not redirect")
        except HTTPError as e:
            assert e.code == 302
            assert e.headers["Location"] == f"https://{host}:{_EXECUTE_PORT}/hello?x=1"
            jar = "; ".join(c.split(";", 1)[0] for c in e.headers.get_all("Set-Cookie"))
        assert jar.startswith("AWSELBAuthSessionCookie-0=")

        before = int(time.time())
        status, _, body = _oidc_get("/hello?x=1", name, {"Cookie": jar})
        assert status == 200
        seen = json.loads(body)
        user = cognito_idp.admin_get_user(UserPoolId=pool["Id"], Username="albuser")
        sub = next(a["Value"] for a in user["UserAttributes"] if a["Name"] == "sub")
        issuer = f"https://cognito-idp.us-east-1.amazonaws.com/{pool['Id']}"
        assert seen["x-amzn-oidc-identity"] == sub
        access = _b64json(seen["x-amzn-oidc-accesstoken"].split(".")[1])
        assert access["token_use"] == "access" and access["client_id"] == client["ClientId"]
        header_seg, payload_seg, _ = seen["x-amzn-oidc-data"].split(".")
        assert header_seg.endswith("=") or len(header_seg) % 4 == 0
        header, payload = _b64json(header_seg), _b64json(payload_seg)
        assert list(header) == ["typ", "kid", "alg", "iss", "client", "signer", "exp"]
        assert (header["alg"], header["iss"], header["client"], header["signer"]) == (
            "ES256", issuer, client["ClientId"], lb_arn)
        assert before + 120 <= header["exp"] <= int(time.time()) + 120
        assert list(payload)[-2:] == ["exp", "iss"]
        assert (payload["sub"], payload["email"], payload["exp"], payload["iss"]) == (
            sub, "albuser@example.com", header["exp"], issuer)
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")
        cognito_idp.delete_user_pool_domain(Domain=domain, UserPoolId=pool["Id"])
        cognito_idp.delete_user_pool(UserPoolId=pool["Id"])


def test_modify_listener_updates_the_serving_default_rule(elbv2, lam):
    """ModifyListener must change what the data plane actually serves.

    CreateListener copies the default actions into an auto-created default
    rule, and dispatch reads that rule. A ModifyListener that updates only the
    listener record reports success while traffic keeps hitting the old
    actions — silently, which is the worst way for it to be wrong.
    """
    name = "oidc-modify"
    fn_code = ("def handler(event, context):\n"
               "    return {'statusCode': 200, 'body': 'target'}\n")
    lb_arn, tg_arn, l_arn, _ = _alb_setup(elbv2, lam, name, f"{name}-fn", fn_code)
    try:
        status, _, body = _oidc_get("/anything", name)
        assert status == 200 and body == b"target"

        elbv2.modify_listener(ListenerArn=l_arn, DefaultActions=[{
            "Type": "fixed-response",
            "FixedResponseConfig": {"StatusCode": "418", "ContentType": "text/plain",
                                    "MessageBody": "changed"},
        }])

        status, _, body = _oidc_get("/anything", name)
        assert status == 418, "ModifyListener did not reach the data plane"
        assert body == b"changed"
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def test_client_supplied_identity_headers_are_stripped_in_allow_mode(elbv2, lam):
    """AWS owns the X-Amzn-Oidc-* headers: a client cannot forge an identity by
    sending them directly, even when OnUnauthenticatedRequest=allow forwards
    the request without authentication."""
    name = "oidc-dp-forge"
    lb_arn, tg_arn, l_arn = _alb_with_oidc(elbv2, lam, name, OnUnauthenticatedRequest="allow")
    try:
        status, _, body = _oidc_get("/public", name, {
            "x-amzn-oidc-identity": "forged-admin",
            "x-amzn-oidc-data": "forged.jwt.blob",
        })
        assert status == 200
        payload = json.loads(body)
        assert payload["identity"] is None
        assert payload["data"] is False
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def test_oidc_data_is_an_alb_format_claims_jwt(elbv2, lam):
    """x-amzn-oidc-data carries the user claims in AWS's JWT shape — kid,
    signer (the load balancer ARN), iss, client and exp in the header — never
    the provider's ID token, which AWS does not pass to the backend."""
    import base64

    name = "oidc-dp-jwt"
    fn_code = (
        "import json\n"
        "def handler(event, context):\n"
        "    h = {k.lower(): v for k, v in (event.get('headers') or {}).items()}\n"
        "    return {'statusCode': 200, 'headers': {'Content-Type': 'application/json'},\n"
        "            'body': json.dumps({'data': h.get('x-amzn-oidc-data')})}\n"
    )
    lb_arn, tg_arn, l_arn, _ = _alb_setup(elbv2, lam, name, f"{name}-fn", fn_code)
    try:
        elbv2.modify_listener(
            ListenerArn=l_arn,
            DefaultActions=[
                _oidc_action(order=1),
                {"Type": "forward", "Order": 2, "TargetGroupArn": tg_arn},
            ],
        )
        from ministack.services import alb

        session = {"claims": {"sub": "user-77", "email": "x@example.com"},
                   "access_token": "at", "exp": int(time.time()) + 600}
        cookies = alb._oidc_session_cookies("AWSELBAuthSessionCookie", session, 600, False)
        jar = "; ".join(c.split(";", 1)[0] for c in cookies)

        status, _, body = _oidc_get("/private", name, {"Cookie": jar})
        assert status == 200
        token = json.loads(body)["data"]
        head, payload, sig = token.split(".")
        # ALB's documented deviation from standard JWT: every segment keeps
        # its base64 padding. Strict JWT parsers fail on real ALB tokens
        # because of it, so the emulator must reproduce it.
        for segment in (head, payload, sig):
            assert len(segment) % 4 == 0
        header = json.loads(base64.urlsafe_b64decode(head))
        claims = json.loads(base64.urlsafe_b64decode(payload))
        assert header["alg"] == "ES256"
        assert header["signer"] == lb_arn
        assert header["kid"]
        assert header["iss"] == "https://idp.example.com"
        assert header["client"] == "client-abc"
        assert claims == {"sub": "user-77", "email": "x@example.com"}
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


def test_oidc_data_verifies_against_served_public_key(elbv2, lam):
    """The kid in x-amzn-oidc-data resolves to a PEM key on the AWS key host and
    /_ministack/elb/public-keys/; the raw r||s ES256 signature verifies. An
    unknown kid gets AWS's 403 AccessDenied XML."""
    import base64

    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec, utils

    def fetch(kid, aws_host):
        if aws_host:
            req = _req.Request(f"{_endpoint}/{kid}", method="GET")
            req.add_header("Host", "public-keys.auth.elb.us-east-1.amazonaws.com")
        else:
            req = _req.Request(f"{_endpoint}/_ministack/elb/public-keys/{kid}", method="GET")
        try:
            with _req.urlopen(req) as resp:
                return resp.status, resp.headers.get("Content-Type"), resp.read()
        except HTTPError as e:
            return e.code, e.headers.get("Content-Type"), e.read()

    name = "oidc-dp-key"
    fn_code = (
        "import json\n"
        "def handler(event, context):\n"
        "    h = {k.lower(): v for k, v in (event.get('headers') or {}).items()}\n"
        "    return {'statusCode': 200, 'headers': {'Content-Type': 'application/json'},\n"
        "            'body': json.dumps({'data': h.get('x-amzn-oidc-data')})}\n"
    )
    lb_arn, tg_arn, l_arn, _ = _alb_setup(elbv2, lam, name, f"{name}-fn", fn_code)
    try:
        elbv2.modify_listener(
            ListenerArn=l_arn,
            DefaultActions=[
                _oidc_action(order=1),
                {"Type": "forward", "Order": 2, "TargetGroupArn": tg_arn},
            ],
        )
        from ministack.services import alb

        session = {"claims": {"sub": "user-78"}, "access_token": "at", "exp": int(time.time()) + 600}
        cookies = alb._oidc_session_cookies("AWSELBAuthSessionCookie", session, 600, False)
        jar = "; ".join(c.split(";", 1)[0] for c in cookies)
        status, _, body = _oidc_get("/private", name, {"Cookie": jar})
        assert status == 200
        head, payload, sig = json.loads(body)["data"].split(".")
        kid = json.loads(base64.urlsafe_b64decode(head))["kid"]

        status, _, pem = fetch(kid, aws_host=True)
        assert status == 200
        assert pem.startswith(b"-----BEGIN PUBLIC KEY-----")
        assert fetch(kid, aws_host=False)[2] == pem

        raw = base64.urlsafe_b64decode(sig)
        assert len(raw) == 64
        der = utils.encode_dss_signature(int.from_bytes(raw[:32], "big"), int.from_bytes(raw[32:], "big"))
        serialization.load_pem_public_key(pem).verify(der, f"{head}.{payload}".encode(), ec.ECDSA(hashes.SHA256()))

        unknown = str(_uuid_mod.uuid4())
        for aws_host in (True, False):
            assert fetch(unknown, aws_host) == (
                403,
                "application/xml",
                b'<?xml version="1.0" encoding="UTF-8"?>\n'
                b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>",
            )
    finally:
        _alb_teardown(elbv2, lam, lb_arn, tg_arn, l_arn, f"{name}-fn")


# ------------------------------------------------------- the fixed behaviours

def _run_auth(action_cfg, path, query=None, cookie=None):
    """Drive _authenticate_oidc in-process, as dispatch would."""
    import asyncio

    from ministack.services import alb

    headers = {"host": "lb.alb.localhost:4566"}
    if cookie:
        headers["cookie"] = cookie
    action = {"Type": "authenticate-oidc", "AuthenticateOidcConfig": action_cfg}
    return asyncio.run(alb._authenticate_oidc(
        action, "GET", path, headers, b"", query or {}, 80,
        lb_arn="arn:aws:elasticloadbalancing:us-east-1:000000000000:loadbalancer/app/lb/abc",
    )), headers


def test_callback_claims_come_from_the_userinfo_endpoint(monkeypatch):
    """The session stores the UserInfo claims, as AWS documents — the ID token
    (whose own claims differ here on purpose) is never stored or forwarded."""
    from ministack.services import alb

    id_payload = json.dumps({"sub": "from-id-token"}).encode()
    import base64 as _b64
    id_token = "h." + _b64.urlsafe_b64encode(id_payload).decode().rstrip("=") + ".s"
    monkeypatch.setattr(alb, "_oidc_post_form", lambda url, form, timeout=10.0: (
        200, {"access_token": "at-1", "id_token": id_token}))
    monkeypatch.setattr(alb, "_oidc_get_userinfo", lambda url, token, timeout=10.0: (
        {"sub": "from-userinfo", "email": "u@example.com"}))

    alb._oidc_pending["st-1"] = {"url": "http://lb/orig", "redirect_uri": "http://lb/oauth2/idpresponse",
                                 "created": time.time()}
    (status, out_headers, _), _ = _run_auth(
        {"TokenEndpoint": "https://idp/t", "UserInfoEndpoint": "https://idp/u",
         "ClientId": "c", "ClientSecret": "s"},
        "/oauth2/idpresponse", {"code": ["abc"], "state": ["st-1"]})
    assert status == 302

    jar = {}
    for cookie in out_headers["Set-Cookie"]:
        name, _, rest = cookie.partition("=")
        jar[name] = rest.split(";", 1)[0]
    session = alb._oidc_read_session(jar, "AWSELBAuthSessionCookie")
    assert session["claims"] == {"sub": "from-userinfo", "email": "u@example.com"}
    assert "id_token" not in session, "AWS never passes the ID token to the backend"


def test_callback_falls_back_to_id_token_claims_when_userinfo_fails(monkeypatch):
    import base64 as _b64

    from ministack.services import alb
    payload = _b64.urlsafe_b64encode(json.dumps({"sub": "fallback-sub"}).encode()).decode().rstrip("=")
    monkeypatch.setattr(alb, "_oidc_post_form", lambda url, form, timeout=10.0: (
        200, {"access_token": "at-2", "id_token": f"h.{payload}.s"}))
    monkeypatch.setattr(alb, "_oidc_get_userinfo", lambda url, token, timeout=10.0: None)

    alb._oidc_pending["st-2"] = {"url": "http://lb/orig", "redirect_uri": "http://lb/oauth2/idpresponse",
                                 "created": time.time()}
    (status, out_headers, _), _ = _run_auth(
        {"TokenEndpoint": "https://idp/t", "UserInfoEndpoint": "https://idp/u", "ClientId": "c"},
        "/oauth2/idpresponse", {"code": ["abc"], "state": ["st-2"]})
    assert status == 302
    jar = {c.partition("=")[0]: c.partition("=")[2].split(";", 1)[0]
           for c in out_headers["Set-Cookie"]}
    assert alb._oidc_read_session(jar, "AWSELBAuthSessionCookie")["claims"]["sub"] == "fallback-sub"


def test_abandoned_login_attempts_are_pruned_after_the_15_minute_bound():
    from ministack.services import alb

    alb._oidc_pending["stale-1"] = {"url": "u", "redirect_uri": "r", "created": time.time() - 901}
    alb._oidc_pending["fresh-1"] = {"url": "u", "redirect_uri": "r", "created": time.time()}
    (status, _, _), _ = _run_auth(
        {"AuthorizationEndpoint": "https://idp/a", "ClientId": "c"}, "/private")
    assert status == 302
    assert "stale-1" not in alb._oidc_pending, "abandoned attempt survived the prune"
    assert "fresh-1" in alb._oidc_pending, "a live attempt must not be pruned"


def test_alb_describe_lbs_validates_name_length_before_existence(elbv2):
    """AWS validates the Names filter before lookup — evidence: real AWS
    wire capture answered ValidationError for a name over 32 chars."""
    with pytest.raises(ClientError) as exc:
        elbv2.describe_load_balancers(Names=["x" * 33])
    assert exc.value.response["Error"]["Code"] == "ValidationError"

    with pytest.raises(ClientError) as exc:
        elbv2.describe_load_balancers(Names=["definitely-not-there"])
    assert exc.value.response["Error"]["Code"] == "LoadBalancerNotFound"


def test_alb_http_header_condition_round_trips_and_matches(elbv2):
    """An http-header condition keeps its HttpHeaderConfig, and the data plane matches
    the header name and values case-insensitively with * and ? wildcards."""
    name = f"hdr-{_uuid_mod.uuid4().hex[:8]}"
    lb_arn = elbv2.create_load_balancer(Name=name, Subnets=["subnet-1"])["LoadBalancers"][0]["LoadBalancerArn"]

    def fixed(body):
        return {"Type": "fixed-response",
                "FixedResponseConfig": {"StatusCode": "200", "ContentType": "text/plain", "MessageBody": body}}

    l_arn = elbv2.create_listener(LoadBalancerArn=lb_arn, Protocol="HTTP", Port=80,
                                  DefaultActions=[fixed("default")])["Listeners"][0]["ListenerArn"]
    header = {"HttpHeaderName": "X-Example-Origin-Token", "Values": ["example-token", "tok?n-*"]}
    try:
        elbv2.create_rule(ListenerArn=l_arn, Priority=1,
                          Conditions=[{"Field": "http-header", "HttpHeaderConfig": header}],
                          Actions=[fixed("matched")])
        rule = next(r for r in elbv2.describe_rules(ListenerArn=l_arn)["Rules"] if r["Priority"] == "1")
        assert rule["Conditions"][0]["Field"] == "http-header"
        assert rule["Conditions"][0]["HttpHeaderConfig"] == header

        def body(headers):
            return _req.urlopen(_req.Request(f"{_endpoint}/_alb/{name}/", headers=headers)).read()

        assert body({"x-example-origin-token": "example-token"}) == b"matched"
        assert body({"X-EXAMPLE-ORIGIN-TOKEN": "EXAMPLE-TOKEN"}) == b"matched"
        assert body({"X-Example-Origin-Token": "token-123"}) == b"matched"
        assert body({"X-Example-Origin-Token": "wrong"}) == b"default"
        assert body({}) == b"default"
    finally:
        elbv2.delete_listener(ListenerArn=l_arn)
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)



_TLS_CERT = "arn:aws:acm:us-east-1:000000000000:certificate/tls-default"
_TLS_CERT_2 = "arn:aws:acm:us-east-1:000000000000:certificate/tls-second"
_TLS_ACTION = [{"Type": "fixed-response",
                "FixedResponseConfig": {"StatusCode": "404", "ContentType": "text/plain"}}]


@pytest.fixture
def tls_lb(elbv2):
    """A load balancer whose listeners and itself are removed after the test."""
    created = []

    def make(lb_type="application"):
        name = f"tls-{_uuid_mod.uuid4().hex[:12]}"
        lb = elbv2.create_load_balancer(Name=name, Type=lb_type)["LoadBalancers"][0]
        created.append(lb["LoadBalancerArn"])
        return lb["LoadBalancerArn"]

    yield make
    for lb_arn in created:
        for listener in elbv2.describe_listeners(LoadBalancerArn=lb_arn)["Listeners"]:
            elbv2.delete_listener(ListenerArn=listener["ListenerArn"])
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


def test_elbv2_https_listener_returns_ssl_policy_and_certificate(elbv2, tls_lb):
    lb_arn = tls_lb()
    created = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTPS", Port=443,
        SslPolicy="ELBSecurityPolicy-TLS13-1-2-2021-06",
        Certificates=[{"CertificateArn": _TLS_CERT}], DefaultActions=_TLS_ACTION,
    )["Listeners"][0]
    assert created["SslPolicy"] == "ELBSecurityPolicy-TLS13-1-2-2021-06"
    assert created["Certificates"] == [{"CertificateArn": _TLS_CERT}]

    described = elbv2.describe_listeners(ListenerArns=[created["ListenerArn"]])["Listeners"][0]
    assert described["SslPolicy"] == "ELBSecurityPolicy-TLS13-1-2-2021-06"
    assert described["Certificates"] == [{"CertificateArn": _TLS_CERT}]


def test_elbv2_https_listener_defaults_ssl_policy(elbv2, tls_lb):
    lb_arn = tls_lb()
    created = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTPS", Port=443,
        Certificates=[{"CertificateArn": _TLS_CERT}], DefaultActions=_TLS_ACTION,
    )["Listeners"][0]
    assert created["SslPolicy"] == "ELBSecurityPolicy-2016-08"
    described = elbv2.describe_listeners(ListenerArns=[created["ListenerArn"]])["Listeners"][0]
    assert described["SslPolicy"] == "ELBSecurityPolicy-2016-08"


def test_elbv2_tls_listener_on_network_lb_keeps_tls_settings(elbv2, tls_lb):
    lb_arn = tls_lb("network")
    created = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="TLS", Port=443,
        Certificates=[{"CertificateArn": _TLS_CERT}], DefaultActions=_TLS_ACTION,
    )["Listeners"][0]
    described = elbv2.describe_listeners(ListenerArns=[created["ListenerArn"]])["Listeners"][0]
    assert described["SslPolicy"] == "ELBSecurityPolicy-2016-08"
    assert described["Certificates"] == [{"CertificateArn": _TLS_CERT}]


def test_elbv2_modify_listener_updates_ssl_policy_and_certificate(elbv2, tls_lb):
    lb_arn = tls_lb()
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTPS", Port=443,
        Certificates=[{"CertificateArn": _TLS_CERT}], DefaultActions=_TLS_ACTION,
    )["Listeners"][0]["ListenerArn"]

    modified = elbv2.modify_listener(
        ListenerArn=l_arn, SslPolicy="ELBSecurityPolicy-TLS13-1-2-2021-06",
        Certificates=[{"CertificateArn": _TLS_CERT_2}],
    )["Listeners"][0]
    assert modified["SslPolicy"] == "ELBSecurityPolicy-TLS13-1-2-2021-06"
    assert modified["Certificates"] == [{"CertificateArn": _TLS_CERT_2}]

    # A modify that names neither keeps both.
    elbv2.modify_listener(ListenerArn=l_arn, Port=8443)
    described = elbv2.describe_listeners(ListenerArns=[l_arn])["Listeners"][0]
    assert described["SslPolicy"] == "ELBSecurityPolicy-TLS13-1-2-2021-06"
    assert described["Certificates"] == [{"CertificateArn": _TLS_CERT_2}]


def test_elbv2_modify_listener_to_http_drops_tls_settings(elbv2, tls_lb):
    lb_arn = tls_lb()
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTPS", Port=443,
        SslPolicy="ELBSecurityPolicy-TLS13-1-2-2021-06",
        Certificates=[{"CertificateArn": _TLS_CERT}], DefaultActions=_TLS_ACTION,
    )["Listeners"][0]["ListenerArn"]

    elbv2.modify_listener(ListenerArn=l_arn, Protocol="HTTP", Port=80)
    described = elbv2.describe_listeners(ListenerArns=[l_arn])["Listeners"][0]
    assert described["Protocol"] == "HTTP"
    assert "SslPolicy" not in described
    assert "Certificates" not in described

    # Back to HTTPS: nothing stale returns, the policy is the default again.
    elbv2.modify_listener(ListenerArn=l_arn, Protocol="HTTPS", Port=443,
                          Certificates=[{"CertificateArn": _TLS_CERT_2}])
    described = elbv2.describe_listeners(ListenerArns=[l_arn])["Listeners"][0]
    assert described["SslPolicy"] == "ELBSecurityPolicy-2016-08"
    assert described["Certificates"] == [{"CertificateArn": _TLS_CERT_2}]


def test_elbv2_http_listener_keeps_no_tls_settings(elbv2, tls_lb):
    lb_arn = tls_lb()
    created = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTP", Port=80,
        SslPolicy="ELBSecurityPolicy-TLS13-1-2-2021-06",
        Certificates=[{"CertificateArn": _TLS_CERT}], DefaultActions=_TLS_ACTION,
    )["Listeners"][0]
    assert "SslPolicy" not in created
    assert "Certificates" not in created
    described = elbv2.describe_listeners(ListenerArns=[created["ListenerArn"]])["Listeners"][0]
    assert "SslPolicy" not in described
    assert "Certificates" not in described


def test_elbv2_listener_rejects_more_than_one_default_certificate(elbv2, tls_lb):
    lb_arn = tls_lb()
    two = [{"CertificateArn": _TLS_CERT}, {"CertificateArn": _TLS_CERT_2}]
    with pytest.raises(ClientError) as exc:
        elbv2.create_listener(LoadBalancerArn=lb_arn, Protocol="HTTPS", Port=443,
                              Certificates=two, DefaultActions=_TLS_ACTION)
    assert exc.value.response["Error"]["Code"] == "TooManyCertificates"
    assert exc.value.response["Error"]["Message"] == (
        "Up to '1' certificate ARNs can be specified, but '2' were specified")
    assert elbv2.describe_listeners(LoadBalancerArn=lb_arn)["Listeners"] == []

    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTPS", Port=443,
        Certificates=[{"CertificateArn": _TLS_CERT}], DefaultActions=_TLS_ACTION,
    )["Listeners"][0]["ListenerArn"]
    with pytest.raises(ClientError) as exc:
        elbv2.modify_listener(ListenerArn=l_arn, Port=8443, Certificates=two)
    assert exc.value.response["Error"]["Code"] == "TooManyCertificates"
    described = elbv2.describe_listeners(ListenerArns=[l_arn])["Listeners"][0]
    assert described["Port"] == 443
    assert described["Certificates"] == [{"CertificateArn": _TLS_CERT}]


def _url_rewrite(regex="^/app/(.*)$", replace="/$1"):
    return {"Type": "url-rewrite",
            "UrlRewriteConfig": {"Rewrites": [{"Regex": regex, "Replace": replace}]}}


def _host_rewrite(regex="^www\\.example\\.com$", replace="internal.example.com"):
    return {"Type": "host-header-rewrite",
            "HostHeaderRewriteConfig": {"Rewrites": [{"Regex": regex, "Replace": replace}]}}


def _rewrite(regex="^/a$", replace="/b"):
    return {"Regex": regex, "Replace": replace}


@pytest.fixture
def raw_elbv2():
    """A client without boto3's client-side parameter validation, so invalid
    transforms reach the server, as in the AWS captures."""
    from conftest import make_client

    return make_client("elbv2", {"parameter_validation": False})


@pytest.fixture
def transform_listener(elbv2):
    """A load balancer and listener for rule-transform tests, torn down afterwards."""
    name = f"tx-{_uuid_mod.uuid4().hex[:8]}"
    lb_arn = elbv2.create_load_balancer(Name=name)["LoadBalancers"][0]["LoadBalancerArn"]
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTP", Port=80,
        DefaultActions=[{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "404"}}],
    )["Listeners"][0]["ListenerArn"]
    try:
        yield l_arn
    finally:
        for rule in elbv2.describe_rules(ListenerArn=l_arn)["Rules"]:
            if not rule["IsDefault"]:
                elbv2.delete_rule(RuleArn=rule["RuleArn"])
        elbv2.delete_listener(ListenerArn=l_arn)
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


_TX_PRIORITY = iter(range(1, 50000))


def _transform_rule(client, l_arn, **kwargs):
    return client.create_rule(
        ListenerArn=l_arn, Priority=next(_TX_PRIORITY),
        Conditions=[{"Field": "path-pattern", "Values": ["/app/*"]}],
        Actions=[{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "200"}}],
        **kwargs,
    )["Rules"][0]


def _described_rule(elbv2, rule_arn):
    return elbv2.describe_rules(RuleArns=[rule_arn])["Rules"][0]


def _default_rule(elbv2, l_arn):
    return next(r for r in elbv2.describe_rules(ListenerArn=l_arn)["Rules"] if r["IsDefault"])


def _non_default_rules(elbv2, l_arn):
    return [r for r in elbv2.describe_rules(ListenerArn=l_arn)["Rules"] if not r["IsDefault"]]


def _refused(exc_info, message, code="ValidationError"):
    error = exc_info.value.response["Error"]
    assert (exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"], error["Type"], error["Code"]) == (
        400, "Sender", code)
    if message is not None:
        assert error["Message"] == message


def _by_type(transforms):
    """AWS returns a rule's transforms from DescribeRules and ModifyRule in an
    order of its own, so comparisons outside CreateRule sort them."""
    return sorted(transforms, key=lambda t: t["Type"])


def test_elbv2_rule_transforms_are_stored_returned_replaced_and_reset(elbv2, transform_listener):
    """AWS: captured 2026-10-20 and 2026-10-21 (elbv2-rule-transforms C1-C6, C37, C40;
    2310-uncertainties U1:order)."""
    both = [_url_rewrite(), _host_rewrite()]
    rule = _transform_rule(elbv2, transform_listener, Transforms=both)
    assert rule["Transforms"] == both
    assert _by_type(_described_rule(elbv2, rule["RuleArn"])["Transforms"]) == _by_type(both)
    # CreateRule echoes the request order, whichever type comes first.
    reverse = _transform_rule(elbv2, transform_listener, Transforms=both[::-1])
    assert reverse["Transforms"] == both[::-1]

    replacement = [_url_rewrite(regex="^/app/legacy$", replace="")]
    modified = elbv2.modify_rule(RuleArn=rule["RuleArn"], Transforms=replacement)["Rules"][0]
    assert modified["Transforms"] == replacement
    assert _described_rule(elbv2, rule["RuleArn"])["Transforms"] == replacement

    elbv2.modify_rule(RuleArn=rule["RuleArn"], Conditions=[{"Field": "path-pattern", "Values": ["/v2/*"]}])
    assert _described_rule(elbv2, rule["RuleArn"])["Transforms"] == replacement

    reset = elbv2.modify_rule(RuleArn=rule["RuleArn"], ResetTransforms=True)["Rules"][0]
    assert reset["Transforms"] == []
    assert _described_rule(elbv2, rule["RuleArn"])["Transforms"] == []
    # Resetting a rule without transforms is accepted too.
    assert elbv2.modify_rule(RuleArn=rule["RuleArn"], ResetTransforms=True)["Rules"][0]["Transforms"] == []

    # ResetTransforms=False with Transforms is a plain replace.
    replaced = elbv2.modify_rule(RuleArn=rule["RuleArn"], Transforms=[_host_rewrite()],
                                 ResetTransforms=False)["Rules"][0]
    assert replaced["Transforms"] == [_host_rewrite()]


def test_elbv2_rules_without_transforms_return_an_empty_list(elbv2, transform_listener):
    """AWS: captured 2026-10-20 (elbv2-rule-transforms C7, C8, C39). The XML carries
    an empty <Transforms/> element."""
    assert _transform_rule(elbv2, transform_listener)["Transforms"] == []
    assert _transform_rule(elbv2, transform_listener, Transforms=[])["Transforms"] == []
    assert _default_rule(elbv2, transform_listener)["Transforms"] == []


def test_elbv2_rule_transform_rewrite_bounds_are_accepted(elbv2, raw_elbv2, transform_listener):
    """AWS: captured 2026-10-20 and 2026-10-21 (elbv2-rule-transforms C4, C29;
    2310-uncertainties U7:host empty-replace and max-lengths)."""
    for transform in (_url_rewrite(regex="a" * 1024, replace="b" * 1024),
                      _host_rewrite(regex="a" * 1024, replace="b" * 1024),
                      _host_rewrite(replace="")):
        rule = _transform_rule(raw_elbv2, transform_listener, Transforms=[transform])
        assert rule["Transforms"] == [transform]
        assert _described_rule(elbv2, rule["RuleArn"])["Transforms"] == [transform]


_INVALID_TRANSFORMS = [
    ("unknown-type",
     [{"Type": "path-rewrite", "UrlRewriteConfig": {"Rewrites": [_rewrite()]}}],
     "1 validation error detected: Value 'path-rewrite' at 'transforms.1.member.type' failed to satisfy "
     "constraint: Member must satisfy enum value set: [url-rewrite, host-header-rewrite]"),
    ("duplicate-type", [_url_rewrite(), _url_rewrite(regex="^/b$")],
     "A rule can only have one transform of each type"),
    ("duplicate-host", [_host_rewrite(), _host_rewrite(regex="^b$")],
     "A rule can only have one transform of each type"),
    ("missing-config", [{"Type": "url-rewrite"}],
     "For transforms of type 'url-rewrite', you must specify the following field(s): 'UrlRewriteConfig'"),
    ("host-missing-config", [{"Type": "host-header-rewrite"}],
     "For transforms of type 'host-header-rewrite', you must specify the following field(s): "
     "'HostHeaderRewriteConfig'"),
    ("other-config-only",
     [{"Type": "url-rewrite", "HostHeaderRewriteConfig": {"Rewrites": [_rewrite()]}}],
     "For transforms of type 'url-rewrite', you must specify the following field(s): 'UrlRewriteConfig'"),
    ("wrong-config",
     [{**_url_rewrite(), "HostHeaderRewriteConfig": {"Rewrites": [_rewrite()]}}],
     "A transform of type 'url-rewrite' does not support the following field(s): 'HostHeaderRewriteConfig'"),
    ("host-wrong-config",
     [{**_host_rewrite(), "UrlRewriteConfig": {"Rewrites": [_rewrite()]}}],
     "A transform of type 'host-header-rewrite' does not support the following field(s): 'UrlRewriteConfig'"),
    ("two-rewrites",
     [{"Type": "url-rewrite", "UrlRewriteConfig": {"Rewrites": [_rewrite(), _rewrite("^/c$", "/d")]}}],
     "Rule transforms must have exactly one Rewrite"),
    ("no-rewrites", [{"Type": "url-rewrite", "UrlRewriteConfig": {"Rewrites": []}}],
     "Rule transforms must have exactly one Rewrite"),
    ("empty-regex", [_url_rewrite(regex="")],
     "A transform rewrite Regex value must be between 1 and 1024 characters in length"),
    ("long-regex", [_url_rewrite(regex="a" * 1025)],
     "A transform rewrite Regex value must be between 1 and 1024 characters in length"),
    ("long-replace", [_url_rewrite(replace="a" * 1025)],
     "A transform rewrite Replace value must be between 0 and 1024 characters in length"),
    ("invalid-regex", [_url_rewrite(regex="([")],
     "One or more provided transform rewrite Regex values are invalid"),
    ("null-type", [{"UrlRewriteConfig": {"Rewrites": [_rewrite()]}}],
     "1 validation error detected: Value null at 'transforms.1.member.type' failed to satisfy constraint: "
     "Member must not be null"),
    ("null-regex", [{"Type": "url-rewrite", "UrlRewriteConfig": {"Rewrites": [{"Replace": "/b"}]}}],
     "1 validation error detected: Value null at 'transforms.1.member.urlRewriteConfig.rewrites.1.member.regex' "
     "failed to satisfy constraint: Member must not be null"),
    ("null-replace", [{"Type": "url-rewrite", "UrlRewriteConfig": {"Rewrites": [{"Regex": "^/a$"}]}}],
     "1 validation error detected: Value null at 'transforms.1.member.urlRewriteConfig.rewrites.1.member.replace' "
     "failed to satisfy constraint: Member must not be null"),
    ("host-null-regex",
     [{"Type": "host-header-rewrite", "HostHeaderRewriteConfig": {"Rewrites": [{"Replace": "b"}]}}],
     "1 validation error detected: Value null at "
     "'transforms.1.member.hostHeaderRewriteConfig.rewrites.1.member.regex' "
     "failed to satisfy constraint: Member must not be null"),
]


@pytest.mark.parametrize("transforms, message", [c[1:] for c in _INVALID_TRANSFORMS],
                         ids=[c[0] for c in _INVALID_TRANSFORMS])
def test_elbv2_invalid_rule_transforms_are_rejected(elbv2, raw_elbv2, transform_listener, transforms, message):
    """AWS: captured 2026-10-20 and 2026-10-21 (elbv2-rule-transforms C9-C26, C30-C34,
    C45; 2310-uncertainties U7:host). CreateRule creates nothing and ModifyRule
    leaves the rule as it was."""
    with pytest.raises(ClientError) as exc:
        _transform_rule(raw_elbv2, transform_listener, Transforms=transforms)
    _refused(exc, message)
    assert _non_default_rules(elbv2, transform_listener) == []

    rule = _transform_rule(elbv2, transform_listener, Transforms=[_url_rewrite()])
    with pytest.raises(ClientError) as exc:
        raw_elbv2.modify_rule(RuleArn=rule["RuleArn"], Transforms=transforms,
                              Conditions=[{"Field": "path-pattern", "Values": ["/changed/*"]}])
    _refused(exc, message)
    after = _described_rule(elbv2, rule["RuleArn"])
    assert after["Transforms"] == [_url_rewrite()]
    assert after["Conditions"][0]["Values"] == ["/app/*"]


_NULL_TYPE = "Value null at 'transforms.{}.member.type' failed to satisfy constraint: Member must not be null"


@pytest.mark.parametrize("transforms, message", [
    ([{"UrlRewriteConfig": {"Rewrites": [_rewrite()]}}] * 2,
     f"2 validation errors detected: {_NULL_TYPE.format(1)}; {_NULL_TYPE.format(2)}"),
    ([{"UrlRewriteConfig": {"Rewrites": [_rewrite()]}}] * 11,
     "10 validation errors detected: " + "; ".join(_NULL_TYPE.format(i) for i in range(1, 11))),
    ([{"Type": "path-rewrite", "UrlRewriteConfig": {"Rewrites": [{"Regex": "^/a$"}]}}],
     "2 validation errors detected: Value null at 'transforms.1.member.urlRewriteConfig.rewrites.1.member.replace' "
     "failed to satisfy constraint: Member must not be null; Value 'path-rewrite' at 'transforms.1.member.type' "
     "failed to satisfy constraint: Member must satisfy enum value set: [url-rewrite, host-header-rewrite]"),
    ([{"Type": "url-rewrite", "HostHeaderRewriteConfig": {"Rewrites": [{"Replace": "b"}]},
       "UrlRewriteConfig": {"Rewrites": [{"Regex": "^/a$"}]}}],
     "2 validation errors detected: Value null at 'transforms.1.member.hostHeaderRewriteConfig.rewrites.1.member."
     "regex' failed to satisfy constraint: Member must not be null; Value null at 'transforms.1.member."
     "urlRewriteConfig.rewrites.1.member.replace' failed to satisfy constraint: Member must not be null"),
    ([{"HostHeaderRewriteConfig": {"Rewrites": [{"Replace": "b"}]},
       "UrlRewriteConfig": {"Rewrites": [{"Regex": "^/a$"}]}}],
     "3 validation errors detected: Value null at 'transforms.1.member.hostHeaderRewriteConfig.rewrites.1.member."
     "regex' failed to satisfy constraint: Member must not be null; Value null at 'transforms.1.member."
     "urlRewriteConfig.rewrites.1.member.replace' failed to satisfy constraint: Member must not be null; "
     f"{_NULL_TYPE.format(1)}"),
    ([{"Type": "url-rewrite", "UrlRewriteConfig": {"Rewrites": [{"Replace": "/b"}, {"Replace": "/c"}]}}],
     "2 validation errors detected: Value null at 'transforms.1.member.urlRewriteConfig.rewrites.1.member.regex' "
     "failed to satisfy constraint: Member must not be null; Value null at "
     "'transforms.1.member.urlRewriteConfig.rewrites.2.member.regex' failed to satisfy constraint: "
     "Member must not be null"),
    ([{"Type": "", "UrlRewriteConfig": {"Rewrites": [_rewrite()]}}],
     "1 validation error detected: Value '' at 'transforms.1.member.type' failed to satisfy constraint: "
     "Member must satisfy enum value set: [url-rewrite, host-header-rewrite]"),
    # The model check runs before any other: the unknown type wins over the duplicate.
    ([_url_rewrite(), _url_rewrite(regex="^/b$"),
      {"Type": "path-rewrite", "UrlRewriteConfig": {"Rewrites": [_rewrite()]}}],
     "1 validation error detected: Value 'path-rewrite' at 'transforms.3.member.type' failed to satisfy "
     "constraint: Member must satisfy enum value set: [url-rewrite, host-header-rewrite]"),
], ids=["two-null-types", "eleven-null-types", "replace-before-type", "host-before-url",
        "type-last", "rewrite-order", "blank-type", "model-before-duplicate"])
def test_elbv2_rule_transform_model_errors_are_listed_together(raw_elbv2, transform_listener, transforms, message):
    """AWS: captured 2026-10-21 (2310-uncertainties U6:create, 2310-uncertainties-2
    V3:order). Every missing or unknown member is listed, at most ten."""
    with pytest.raises(ClientError) as exc:
        _transform_rule(raw_elbv2, transform_listener, Transforms=transforms)
    _refused(exc, message)


_DUPLICATE = "A rule can only have one transform of each type"
_REGEX_LENGTH = "A transform rewrite Regex value must be between 1 and 1024 characters in length"
_REPLACE_LENGTH = "A transform rewrite Replace value must be between 0 and 1024 characters in length"
_REGEX_INVALID = "One or more provided transform rewrite Regex values are invalid"
_REGEX_ASCII = ("Transform rewrite regex values can not be empty, and can only contain "
                "non-whitespace ASCII 128 characters")
_REPLACE_CHARS = "A transform rewrite Replace value may only consist of non-whitespace printable ASCII characters"


@pytest.mark.parametrize("transforms, message", [
    ([_url_rewrite(regex=""), _url_rewrite()], _DUPLICATE),
    ([_url_rewrite(regex="(["), _url_rewrite()], _DUPLICATE),
    ([{"Type": "url-rewrite"}, _url_rewrite()], _DUPLICATE),
    ([_url_rewrite(), host_rw := _host_rewrite(), _url_rewrite(regex="^/c$")], _DUPLICATE),
    ([_url_rewrite(regex=""), {"Type": "host-header-rewrite"}], _REGEX_LENGTH),
    ([_url_rewrite(replace="a" * 1025), {**host_rw, "UrlRewriteConfig": {"Rewrites": [_rewrite()]}}],
     _REPLACE_LENGTH),
    ([{"Type": "url-rewrite", "UrlRewriteConfig": {"Rewrites": [_rewrite(), _rewrite()]}},
      {"Type": "host-header-rewrite"}], "Rule transforms must have exactly one Rewrite"),
    ([_url_rewrite(regex="(["), _host_rewrite(regex="")], _REGEX_INVALID),
    ([_host_rewrite(regex=""), _url_rewrite(regex="([")], _REGEX_LENGTH),
    ([{"Type": "url-rewrite", "UrlRewriteConfig": {"Rewrites": []},
       "HostHeaderRewriteConfig": {"Rewrites": [_rewrite()]}}],
     "A transform of type 'url-rewrite' does not support the following field(s): 'HostHeaderRewriteConfig'"),
    ([{"Type": "url-rewrite", "UrlRewriteConfig": {"Rewrites": [_rewrite(regex=""), _rewrite()]}}],
     "Rule transforms must have exactly one Rewrite"),
    ([_url_rewrite(regex="", replace="a" * 1025)], _REPLACE_LENGTH),
    ([_url_rewrite(regex="([", replace="a" * 1025)], _REPLACE_LENGTH),
    ([_url_rewrite(regex="([" + "a" * 1023)], _REGEX_LENGTH),
    ([_url_rewrite(regex="\u20ac" * 1025)], _REGEX_LENGTH),
    ([_url_rewrite(regex="\u00e9", replace="a" * 1025)], _REPLACE_LENGTH),
    ([_url_rewrite(regex="\u00e9(")], _REGEX_ASCII),
    ([_url_rewrite(regex="(\u00e9")], _REGEX_ASCII),
    ([_url_rewrite(regex="\u00e9"), _host_rewrite(regex="")], _REGEX_ASCII),
    ([_url_rewrite(regex="(["), _host_rewrite(regex="\u00e9")], _REGEX_INVALID),
    ([_url_rewrite(regex="([", replace="a b")], _REPLACE_CHARS),
    ([_url_rewrite(regex="", replace="a b")], _REPLACE_CHARS),
    ([_url_rewrite(regex="\u00e9", replace="a b")], _REPLACE_CHARS),
    ([_url_rewrite(replace="a b"), _url_rewrite()], _DUPLICATE),
    ([_url_rewrite(replace="a b"), _host_rewrite(regex="")], _REPLACE_CHARS),
    ([_url_rewrite(replace=" " * 1025)], _REPLACE_LENGTH),
], ids=["duplicate-before-length", "duplicate-before-syntax", "duplicate-before-config", "duplicate-of-three",
        "first-transform-first", "replace-length-first", "rewrite-count-first", "syntax-in-first",
        "length-in-first", "unsupported-before-count", "count-before-length", "replace-before-regex",
        "replace-before-syntax", "length-before-syntax", "length-before-ascii", "replace-before-ascii",
        "ascii-before-syntax", "ascii-before-syntax-2", "ascii-in-first", "syntax-before-ascii-in-second",
        "replace-chars-before-syntax", "replace-chars-before-length", "replace-chars-before-ascii",
        "duplicate-before-replace-chars", "replace-chars-in-first", "replace-length-before-chars"])
def test_elbv2_rule_transform_checks_run_in_aws_order(raw_elbv2, transform_listener, transforms, message):
    """AWS: captured 2026-10-21 (2310-uncertainties U2:regex and U6:create, 2310-uncertainties-2
    V1:ascii and V3:order, 2310-uncertainties-3 W2:replace-order). The duplicate-type check
    covers every transform first; the rest run transform by transform."""
    with pytest.raises(ClientError) as exc:
        _transform_rule(raw_elbv2, transform_listener, Transforms=transforms)
    _refused(exc, message)


# Regex values AWS accepted and refused, captured 2026-10-21.
_REGEX_ACCEPTED = [
    "\\d+", "\\w+", "\\s", "[[:alpha:]]", "(?<n>x)", "(?P<n>x)", "a+?", "a++", "a*+", "\\b", "(?i)a", "a{2,3}",
    "a**", "a|", "|", "(?:a)", "\\x41", "\\u0041", "\\A", "\\z", "$", "^", ".*", "(?s).", "(?m)^a", "(?R)",
    "a{1001}", "]", "}", "a\x7fb", "(?R)a", "a**b", "a{2}{3}", "(?i:a)", "(?-i)a", "(?U)a", "[a-z&&b]", "[\\w-]",
    "x{1000}", "x{1001,}", "\\x{41}", "\\(?=a", "[(?=a]", "a{1,2}{3}", "(?i)(?x)a", "(?ix)a", "(?xi)a", "\\z\\A",
    "\\B", "\\v", "\\f", "\\a", "\\t", "\\n", "\\r", "\\$", "\\/", "\\-", "(?u)a", "(?:)a",
    "a*{2}", "a+*", "a?*", "a{2}*", "a**b(c)", "[[:foo:]]", "[[:ALPHA:]]", "[[:digit:][:space:]]", "[[:^alpha:]]",
    "[[=a=]]", "[[.a.]]",
]
_REGEX_REFUSED = [
    "(?=a)", "(?!a)", "(?<=a)b", "(?<!a)b", "(a)\\1", "(?>a)", "\\p{L}", "\\pL", "\\X", "\\Q.\\E", "a{,3}", "a{3,2}",
    "\\", "*a", "[a-", "[z-a]", ")", "(", "(?<n>x)\\k<n>", "\\1", "\\cA", "\\Z", "(?#c)a", "(?x) a", "\\G", "\\R",
    "\\h", "\\K", "(?|a)", "\\N", "[", "{", "a{", "a{1", "\\e", "\\o{101}", "\\101", "(?P=n)", "(?P<n>x)(?P=n)",
    "\\Z\\z", "[\\d-z]", "[^]", "([" + "a" * 1022, "(?<n>x)(?P=n)", "\\Qa", "(?P<n>x)|(?P<n>y)", "(a)(?(1)b|c)",
    "\\0", "\\08", "\\p{Greek}", "\\d{,3}", "(?=", "a b", "a\tb", " ", "a\nb", "( ",
    "(?Q)a", "(?z)a", "(?q:a)", "(?a)a", "(?L)a", "(?n)a", "(?J)a", "(?)a",
    "a**(", "a**[", "a**)", "a{2}{3}(", "[[:alpha:]",
]


def test_elbv2_rule_transform_regex_syntax_follows_aws(elbv2, raw_elbv2, transform_listener):
    """AWS: captured 2026-10-21 (2310-uncertainties U2:regex, 2310-uncertainties-2
    V1:ascii and V2:regex-more, 2310-uncertainties-4 X1:api, 2310-uncertainties-5
    Y1:regex). Each Regex is sent on its own url-rewrite."""
    wrong = []
    for regex in _REGEX_ACCEPTED + _REGEX_REFUSED:
        try:
            rule = _transform_rule(raw_elbv2, transform_listener, Transforms=[_url_rewrite(regex=regex)])
            elbv2.delete_rule(RuleArn=rule["RuleArn"])
            got = None
        except ClientError as exc:
            got = exc.response["Error"]["Message"]
        if got != (None if regex in _REGEX_ACCEPTED else _REGEX_INVALID):
            wrong.append((regex, got))
    assert wrong == []


@pytest.mark.parametrize("transform, message", [
    (_url_rewrite(regex="\u00e9"), _REGEX_ASCII),
    (_url_rewrite(regex="\u20ac" * 1024), _REGEX_ASCII),
    (_url_rewrite(replace="/\u00e9"), _REPLACE_CHARS),
    (_url_rewrite(replace="/a b"), _REPLACE_CHARS),
    (_url_rewrite(replace=" "), _REPLACE_CHARS),
    (_url_rewrite(replace="\t"), _REPLACE_CHARS),
    (_url_rewrite(replace="a\x7fb"), _REPLACE_CHARS),
    (_host_rewrite(regex="a b"), _REGEX_INVALID),
    (_host_rewrite(replace="\u00e9"), _REPLACE_CHARS),
    (_host_rewrite(regex="(["), _REGEX_INVALID),
], ids=["regex-non-ascii", "regex-1024-non-ascii", "replace-non-ascii", "replace-space", "replace-only-space",
        "replace-tab", "replace-del", "host-regex-space", "host-replace-non-ascii", "host-invalid-regex"])
def test_elbv2_rule_transform_characters_are_checked(raw_elbv2, transform_listener, transform, message):
    """AWS: captured 2026-10-21 (2310-uncertainties U2:regex, 2310-uncertainties-2 V1:ascii,
    2310-uncertainties-3 W2:replace-order)."""
    with pytest.raises(ClientError) as exc:
        _transform_rule(raw_elbv2, transform_listener, Transforms=[transform])
    _refused(exc, message)


def test_elbv2_rule_transform_replace_takes_any_printable_ascii(raw_elbv2, transform_listener):
    """AWS: captured 2026-10-21 (2310-uncertainties U2:regex replace_with_regex_^/a$,
    2310-uncertainties-3 W2:replace-order replace-tilde-bang)."""
    for replace in ("$1", "$10", "${1}", "${name}", "$", "\\1", "\\", "$$", "{host}", "#{host}", "~!"):
        rule = _transform_rule(raw_elbv2, transform_listener, Transforms=[_url_rewrite(regex="^/a$", replace=replace)])
        assert rule["Transforms"][0]["UrlRewriteConfig"]["Rewrites"][0]["Replace"] == replace


def test_elbv2_modify_rule_transforms_and_reset_transforms_conflict(elbv2, raw_elbv2, transform_listener):
    """AWS: captured 2026-10-20 and 2026-10-21 (elbv2-rule-transforms C27;
    2310-uncertainties U4:nothing-to-modify, U6:modify). The conflict comes after
    the model check and before the other transform checks, and an empty
    Transforms list counts."""
    rule = _transform_rule(elbv2, transform_listener, Transforms=[_url_rewrite()])
    conflict = "Transforms cannot be provided when resetting transforms"
    for transforms, message in (
            ([_host_rewrite()], conflict),
            ([], conflict),
            ([_url_rewrite(), _url_rewrite(regex="")], conflict),
            ([_url_rewrite(regex="([")], conflict),
            ([{"Type": "path-rewrite", "UrlRewriteConfig": {"Rewrites": [_rewrite()]}}],
             "1 validation error detected: Value 'path-rewrite' at 'transforms.1.member.type' failed to satisfy "
             "constraint: Member must satisfy enum value set: [url-rewrite, host-header-rewrite]")):
        with pytest.raises(ClientError) as exc:
            raw_elbv2.modify_rule(RuleArn=rule["RuleArn"], Transforms=transforms, ResetTransforms=True)
        _refused(exc, message)
    assert _described_rule(elbv2, rule["RuleArn"])["Transforms"] == [_url_rewrite()]


def test_elbv2_modify_rule_needs_something_to_change(elbv2, raw_elbv2, transform_listener):
    """AWS: captured 2026-10-20 and 2026-10-21 (elbv2-rule-transforms C38;
    2310-uncertainties U4:nothing-to-modify). An empty Transforms list changes
    nothing, alone or next to Conditions or Actions."""
    rule = _transform_rule(elbv2, transform_listener, Transforms=[_url_rewrite()])
    nothing = "You must provide either conditions, actions, or transforms"
    for params in ({}, {"ResetTransforms": False}, {"Transforms": []},
                   {"Transforms": [], "ResetTransforms": False}):
        with pytest.raises(ClientError) as exc:
            raw_elbv2.modify_rule(RuleArn=rule["RuleArn"], **params)
        _refused(exc, nothing)
    assert _described_rule(elbv2, rule["RuleArn"])["Transforms"] == [_url_rewrite()]

    changed = elbv2.modify_rule(RuleArn=rule["RuleArn"], Transforms=[],
                                Conditions=[{"Field": "path-pattern", "Values": ["/u4/*"]}])["Rules"][0]
    assert changed["Transforms"] == [_url_rewrite()]
    assert changed["Conditions"][0]["Values"] == ["/u4/*"]
    elbv2.modify_rule(RuleArn=rule["RuleArn"], Transforms=[],
                      Actions=[{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "201"}}])
    after = _described_rule(elbv2, rule["RuleArn"])
    assert after["Transforms"] == [_url_rewrite()]
    assert after["Actions"][0]["FixedResponseConfig"]["StatusCode"] == "201"


def test_elbv2_default_rule_cannot_be_modified(elbv2, raw_elbv2, transform_listener):
    """AWS: captured 2026-10-20 and 2026-10-21 (elbv2-rule-transforms C28, C35, C36;
    2310-uncertainties U3:default-rule). The transform checks, the conflict and
    "You must provide ..." come first."""
    default = _default_rule(elbv2, transform_listener)
    arn = default["RuleArn"]
    not_permitted = f"Default rule '{arn}' cannot be modified"
    for params, code, message in (
            ({"Transforms": [_url_rewrite()]}, "OperationNotPermitted", not_permitted),
            ({"ResetTransforms": True}, "OperationNotPermitted", not_permitted),
            ({"Conditions": [{"Field": "path-pattern", "Values": ["/d/*"]}]}, "OperationNotPermitted",
             not_permitted),
            ({"Actions": [{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "404"}}]},
             "OperationNotPermitted", not_permitted),
            ({"Conditions": [{"Field": "path-pattern", "Values": ["/d/*"]}], "Transforms": [_url_rewrite()]},
             "OperationNotPermitted", not_permitted),
            ({"Transforms": [_url_rewrite()], "ResetTransforms": True}, "ValidationError",
             "Transforms cannot be provided when resetting transforms"),
            ({"Transforms": [], "ResetTransforms": True}, "ValidationError",
             "Transforms cannot be provided when resetting transforms"),
            ({"Transforms": [_url_rewrite(), _url_rewrite(regex="^/b$")]}, "ValidationError", _DUPLICATE),
            ({"Transforms": [{"UrlRewriteConfig": {"Rewrites": [_rewrite()]}}]}, "ValidationError",
             f"1 validation error detected: {_NULL_TYPE.format(1)}"),
            ({}, "ValidationError", "You must provide either conditions, actions, or transforms"),
            ({"ResetTransforms": False}, "ValidationError",
             "You must provide either conditions, actions, or transforms"),
            ({"Transforms": []}, "ValidationError", "You must provide either conditions, actions, or transforms")):
        with pytest.raises(ClientError) as exc:
            raw_elbv2.modify_rule(RuleArn=arn, **params)
        _refused(exc, message, code)
    assert _default_rule(elbv2, transform_listener) == default


_LOOKUP_INPUTS = [
    ("missing-config", [{"Type": "url-rewrite"}],
     "For transforms of type 'url-rewrite', you must specify the following field(s): 'UrlRewriteConfig'"),
    ("no-rewrites", [{"Type": "url-rewrite", "UrlRewriteConfig": {"Rewrites": []}}],
     "Rule transforms must have exactly one Rewrite"),
    ("empty-regex", [_url_rewrite(regex="")], _REGEX_LENGTH),
    ("long-replace", [_url_rewrite(replace="a" * 1025)], _REPLACE_LENGTH),
    ("invalid-regex", [_url_rewrite(regex="([")], _REGEX_INVALID),
    ("duplicate-type", [_url_rewrite(), _url_rewrite(regex="^/b$")], _DUPLICATE),
    ("null-type", [{"UrlRewriteConfig": {"Rewrites": [_rewrite()]}}],
     f"1 validation error detected: {_NULL_TYPE.format(1)}"),
    ("null-replace", [{"Type": "url-rewrite", "UrlRewriteConfig": {"Rewrites": [{"Regex": "^/a$"}]}}],
     "1 validation error detected: Value null at 'transforms.1.member.urlRewriteConfig.rewrites.1.member.replace' "
     "failed to satisfy constraint: Member must not be null"),
]


@pytest.mark.parametrize("transforms, message", [c[1:] for c in _LOOKUP_INPUTS], ids=[c[0] for c in _LOOKUP_INPUTS])
def test_elbv2_rule_transforms_are_checked_before_the_lookup(raw_elbv2, transform_listener, transforms, message):
    """AWS: captured 2026-10-20 and 2026-10-21 (elbv2-rule-transforms C41, C42;
    2310-uncertainties U5:missing-listener, U5:missing-rule). On a load balancer
    that exists, a missing listener or rule is reported after the transforms."""
    missing_listener = transform_listener.rsplit("/", 1)[0] + "/0123456789abcdef"
    with pytest.raises(ClientError) as exc:
        _transform_rule(raw_elbv2, missing_listener, Transforms=transforms)
    _refused(exc, message)
    default = _default_rule(raw_elbv2, transform_listener)["RuleArn"]
    with pytest.raises(ClientError) as exc:
        raw_elbv2.modify_rule(RuleArn=default.rsplit("/", 1)[0] + "/0123456789abcdef", Transforms=transforms)
    _refused(exc, message)


def test_elbv2_missing_listener_or_rule_after_the_transform_checks(raw_elbv2, transform_listener):
    """AWS: captured 2026-10-21 (2310-uncertainties U5:missing-listener, U5:missing-rule,
    2310-uncertainties-3 W1:unknown-lb). The not-found messages are MiniStack's
    own, shared with other calls, so only the codes are checked. A load balancer
    that doesn't exist is reported right after the model check."""
    missing_listener = transform_listener.rsplit("/", 1)[0] + "/0123456789abcdef"
    for transforms in ([_url_rewrite()], [], None):
        with pytest.raises(ClientError) as exc:
            _transform_rule(raw_elbv2, missing_listener, **({} if transforms is None else {"Transforms": transforms}))
        _refused(exc, None, "ListenerNotFound")
    parts = transform_listener.split("/")
    parts[3] = "0000000000000000"
    with pytest.raises(ClientError) as exc:
        _transform_rule(raw_elbv2, "/".join(parts), Transforms=[_url_rewrite(), _url_rewrite(regex="^/b$")])
    _refused(exc, None, "ListenerNotFound")

    missing_rule = _default_rule(raw_elbv2, transform_listener)["RuleArn"].rsplit("/", 1)[0] + "/0123456789abcdef"
    for params in ({"Transforms": [_url_rewrite()]}, {"ResetTransforms": True},
                   {"Conditions": [{"Field": "path-pattern", "Values": ["/x/*"]}]}):
        with pytest.raises(ClientError) as exc:
            raw_elbv2.modify_rule(RuleArn=missing_rule, **params)
        _refused(exc, None, "RuleNotFound")
    for params, message in (({"Transforms": [_url_rewrite()], "ResetTransforms": True},
                             "Transforms cannot be provided when resetting transforms"),
                            ({}, "You must provide either conditions, actions, or transforms"),
                            ({"Transforms": []}, "You must provide either conditions, actions, or transforms")):
        with pytest.raises(ClientError) as exc:
            raw_elbv2.modify_rule(RuleArn=missing_rule, **params)
        _refused(exc, message)
    parts = missing_rule.split("/")
    parts[3] = "0000000000000000"
    unknown_lb_rule = "/".join(parts)
    for params in ({"Transforms": [_url_rewrite(), _url_rewrite(regex="^/b$")]},
                   {"Transforms": [{"Type": "url-rewrite"}]},
                   {"Transforms": [_url_rewrite()], "ResetTransforms": True}, {}, {"Transforms": []},
                   {"ResetTransforms": True}):
        with pytest.raises(ClientError) as exc:
            raw_elbv2.modify_rule(RuleArn=unknown_lb_rule, **params)
        _refused(exc, None, "RuleNotFound")
    null_type = [{"UrlRewriteConfig": {"Rewrites": [_rewrite()]}}]
    with pytest.raises(ClientError) as exc:
        raw_elbv2.modify_rule(RuleArn=unknown_lb_rule, Transforms=null_type)
    _refused(exc, f"1 validation error detected: {_NULL_TYPE.format(1)}")
    parts = transform_listener.split("/")
    parts[3] = "0000000000000000"
    with pytest.raises(ClientError) as exc:
        _transform_rule(raw_elbv2, "/".join(parts), Transforms=null_type)
    _refused(exc, f"1 validation error detected: {_NULL_TYPE.format(1)}")
    for transforms in ([{"Type": "url-rewrite"}], [_url_rewrite(regex="([")]):
        with pytest.raises(ClientError) as exc:
            _transform_rule(raw_elbv2, "/".join(parts), Transforms=transforms)
        _refused(exc, None, "ListenerNotFound")


def test_elbv2_set_rule_priorities_returns_rules_without_transforms(elbv2, transform_listener):
    """AWS: captured 2026-10-21 (2310-uncertainties U8:set-rule-priorities). The
    response's rules carry no Transforms element, with or without transforms."""
    rule = _transform_rule(elbv2, transform_listener, Transforms=[_url_rewrite(), _host_rewrite()])
    moved = elbv2.set_rule_priorities(RulePriorities=[{"RuleArn": rule["RuleArn"], "Priority": 40000}])["Rules"][0]
    assert moved["Priority"] == "40000"
    assert "Transforms" not in moved
    assert _by_type(_described_rule(elbv2, rule["RuleArn"])["Transforms"]) == _by_type(
        [_url_rewrite(), _host_rewrite()])


def test_elbv2_rule_priority_in_use_is_refused(elbv2, transform_listener):
    """AWS: captured 2026-12-08 (fork-39 create-rule-10-again, set-priorities-20-to-10,
    set-priorities-two-to-same, set-priorities-swap). A priority is unique per listener;
    a refused call changes nothing, and a swap in one call is accepted."""
    def rule(priority, path):
        return elbv2.create_rule(
            ListenerArn=transform_listener, Priority=priority,
            Conditions=[{"Field": "path-pattern", "Values": [path]}],
            Actions=[{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "200"}}])["Rules"][0]

    first = rule(10, "/a")
    with pytest.raises(ClientError) as exc:
        rule(10, "/b")
    _refused(exc, "Priority '10' is currently in use", "PriorityInUse")
    third = rule(20, "/c")
    with pytest.raises(ClientError) as exc:
        elbv2.set_rule_priorities(RulePriorities=[{"RuleArn": third["RuleArn"], "Priority": 10}])
    _refused(exc, "One or more priorities not found", "PriorityInUse")
    with pytest.raises(ClientError) as exc:
        elbv2.set_rule_priorities(RulePriorities=[{"RuleArn": first["RuleArn"], "Priority": 60},
                                                  {"RuleArn": third["RuleArn"], "Priority": 60}])
    _refused(exc, "Priority '60' was provided multiple times")
    assert sorted(r["Priority"] for r in _non_default_rules(elbv2, transform_listener)) == ["10", "20"]
    elbv2.set_rule_priorities(RulePriorities=[{"RuleArn": first["RuleArn"], "Priority": 20},
                                              {"RuleArn": third["RuleArn"], "Priority": 10}])
    assert {r["RuleArn"]: r["Priority"] for r in _non_default_rules(elbv2, transform_listener)} == {
        first["RuleArn"]: "20", third["RuleArn"]: "10"}


def test_elbv2_rule_transforms_survive_a_state_round_trip(monkeypatch, tmp_path):
    """Rules persist as dicts, so their Transforms come back after a save and restore."""
    from ministack.core import persistence
    from ministack.services import alb

    monkeypatch.setattr(persistence, "PERSIST_STATE", True)
    monkeypatch.setattr(persistence, "STATE_DIR", str(tmp_path))
    alb.reset()
    try:
        lb_arn = re.search(rb"<LoadBalancerArn>([^<]+)", alb._create_lb(
            {"Name": ["persist-tx"]})[2]).group(1).decode()
        l_arn = re.search(rb"<ListenerArn>([^<]+)", alb._create_listener(
            {"LoadBalancerArn": [lb_arn], "Port": ["80"]})[2]).group(1).decode()
        prefix = "Transforms.member.1.UrlRewriteConfig.Rewrites.member.1"
        status, _, body = alb._create_rule({
            "ListenerArn": [l_arn], "Priority": ["5"],
            "Transforms.member.1.Type": ["url-rewrite"],
            f"{prefix}.Regex": ["^/app/(.*)$"], f"{prefix}.Replace": ["/$1"],
        })
        assert status == 200, body
        rule_arn = re.search(rb"<RuleArn>([^<]+)", body).group(1).decode()

        persistence.save_state("alb", alb.get_state())
        alb.reset()
        alb.load_persisted_state(persistence.load_state("alb"))

        assert alb._rules[rule_arn]["Transforms"] == [
            {"Type": "url-rewrite",
             "UrlRewriteConfig": {"Rewrites": [{"Regex": "^/app/(.*)$", "Replace": "/$1"}]}},
        ]
    finally:
        alb.reset()


def _elbv2_query(params):
    """POST a raw ELBv2 Query request, for wire forms boto3 never sends."""
    from urllib.parse import urlencode as _urlencode

    req = _req.Request(_endpoint + "/", data=_urlencode({"Version": "2015-12-01", **params}).encode(), headers={
        "Content-Type": "application/x-www-form-urlencoded; charset=utf-8",
        "Authorization": "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/elasticloadbalancing/aws4_request, "
                         "SignedHeaders=host, Signature=0"})
    try:
        with _req.urlopen(req) as resp:
            return resp.status, resp.read().decode()
    except HTTPError as exc:
        return exc.code, exc.read().decode()


@pytest.mark.parametrize("fields, message", [
    ({"Type": "url-rewrite", "UrlRewriteConfig.Rewrites.member.1.Foo": "x"},
     "2 validation errors detected: Value null at 'transforms.1.member.urlRewriteConfig.rewrites.1.member.regex' "
     "failed to satisfy constraint: Member must not be null; Value null at "
     "'transforms.1.member.urlRewriteConfig.rewrites.1.member.replace' failed to satisfy constraint: "
     "Member must not be null"),
    ({"Type": "url-rewrite", "UrlRewriteConfig.Rewrites.member.1.Regex": "^/a$",
      "UrlRewriteConfig.Rewrites.member.1.Foo": "x"},
     "1 validation error detected: Value null at 'transforms.1.member.urlRewriteConfig.rewrites.1.member.replace' "
     "failed to satisfy constraint: Member must not be null"),
    ({"Type": "url-rewrite", "UrlRewriteConfig.Foo": "x"}, "Rule transforms must have exactly one Rewrite"),
    ({"Foo": "x"}, f"1 validation error detected: {_NULL_TYPE.format(1)}"),
], ids=["rewrite-only-unknown", "rewrite-regex-and-unknown", "config-only-unknown", "transform-only-unknown"])
def test_elbv2_rule_transform_members_with_unknown_fields(transform_listener, fields, message):
    """AWS: captured 2026-10-21 (2310-uncertainties-2 V3:order raw-regex-and-replace-null,
    2310-uncertainties-4 X1:api raw-*). A member counts as sent when any of its
    keys is, and the unknown keys are ignored."""
    status, body = _elbv2_query({
        "Action": "CreateRule", "ListenerArn": transform_listener, "Priority": str(next(_TX_PRIORITY)),
        "Conditions.member.1.Field": "path-pattern", "Conditions.member.1.Values.member.1": "/raw/*",
        "Actions.member.1.Type": "fixed-response", "Actions.member.1.FixedResponseConfig.StatusCode": "200",
        **{f"Transforms.member.1.{k}": v for k, v in fields.items()}})
    assert status == 400, body
    assert re.search(r"<Code>(.*?)</Code><Message>(.*?)</Message>", body).groups() == (
        "ValidationError", message.replace("'", "'"))


def test_elbv2_rule_transform_message_echoes_the_type_escaped(raw_elbv2, transform_listener):
    """AWS: captured 2026-10-21 (2310-uncertainties-4 X1:api type-xml-chars)."""
    with pytest.raises(ClientError) as exc:
        _transform_rule(raw_elbv2, transform_listener,
                        Transforms=[{"Type": "a&b<c>'\"", "UrlRewriteConfig": {"Rewrites": [_rewrite()]}}])
    _refused(exc, "1 validation error detected: Value 'a&b<c>'\"' at 'transforms.1.member.type' failed to satisfy "
                  "constraint: Member must satisfy enum value set: [url-rewrite, host-header-rewrite]")


def test_elbv2_modify_rule_with_empty_conditions_or_actions_changes_nothing(elbv2, raw_elbv2, transform_listener):
    """AWS: captured 2026-10-21 (2310-uncertainties-4 X1:api modify-conditions-empty,
    modify-actions-empty, modify-conditions-and-actions-empty)."""
    rule = _transform_rule(elbv2, transform_listener, Transforms=[_url_rewrite()])
    for params in ({"Conditions": []}, {"Actions": []}, {"Conditions": [], "Actions": []}):
        with pytest.raises(ClientError) as exc:
            raw_elbv2.modify_rule(RuleArn=rule["RuleArn"], **params)
        _refused(exc, "You must provide either conditions, actions, or transforms")
    assert _described_rule(elbv2, rule["RuleArn"])["Transforms"] == [_url_rewrite()]


def test_elbv2_target_headers_follow_xff_mode_and_trace_id_rules():
    from ministack.services import alb

    lb_arn = "arn:aws:elasticloadbalancing:us-east-1:000000000000:loadbalancer/app/xff-unit/1"
    listener = {"Protocol": "HTTPS", "Port": 443}
    try:
        h = alb._target_headers(lb_arn, listener, {"X-Forwarded-For": "127.0.0.4, 127.0.0.8"}, "127.0.0.1")
        assert h["x-forwarded-for"] == "127.0.0.4, 127.0.0.8, 127.0.0.1"
        assert (h["x-forwarded-proto"], h["x-forwarded-port"]) == ("https", "443")
        assert alb._target_headers(lb_arn, listener, {}, "127.0.0.1")["x-forwarded-for"] == "127.0.0.1"
        assert alb._target_headers(lb_arn, listener, {"x-forwarded-for": "127.0.0.4"},
                                   "2001:db8::1")["x-forwarded-for"] == "127.0.0.4, [2001:db8::1]"

        trace = alb._target_headers(lb_arn, listener, {"x-amzn-trace-id": "Root=1-67891233-abcdef012345678912345678;CalledFrom=app"},
                                    "127.0.0.1")["x-amzn-trace-id"].split(";")
        assert re.fullmatch(r"Self=1-[0-9a-f]{8}-[0-9a-f]{24}", trace[0])
        assert trace[1:] == ["Root=1-67891233-abcdef012345678912345678", "CalledFrom=app"]
        trace = alb._target_headers(lb_arn, listener, {"x-amzn-trace-id": "Self=1-00000000-000000000000000000000000;Root=1-67891233-abcdef012345678912345678"},
                                    "127.0.0.1")["x-amzn-trace-id"].split(";")
        assert trace[0] != "Self=1-00000000-000000000000000000000000" and len(trace) == 2

        alb._lb_attrs[lb_arn] = [{"Key": "routing.http.xff_header_processing.mode", "Value": "preserve"}]
        assert alb._target_headers(lb_arn, listener, {"x-forwarded-for": "127.0.0.4"}, "127.0.0.1")["x-forwarded-for"] == "127.0.0.4"
        assert "x-forwarded-for" not in alb._target_headers(lb_arn, listener, {}, "127.0.0.1")
        alb._lb_attrs[lb_arn] = [{"Key": "routing.http.xff_header_processing.mode", "Value": "remove"}]
        assert "x-forwarded-for" not in alb._target_headers(lb_arn, listener, {"x-forwarded-for": "127.0.0.4"}, "127.0.0.1")
    finally:
        alb._lb_attrs.pop(lb_arn, None)


def test_elbv2_dataplane_forwards_the_path_as_sent(elbv2):
    """The target receives the path with its percent-encoding, as the client sent it."""
    server = _start_echo_server()
    lb_name = "dp-alb-rawpath"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    try:
        resp = _req.urlopen(f"{_endpoint}/_alb/{lb_name}/reason/Custom%20Thing/a%2Fb")
        assert json.loads(resp.read())["path"] == "/reason/Custom%20Thing/a%2Fb"
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_dataplane_forwards_repeated_query_keys(elbv2):
    """The target receives the query string as the client sent it."""
    server = _start_echo_server()
    lb_name = "dp-alb-query"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    try:
        resp = _req.urlopen(f"{_endpoint}/_alb/{lb_name}/search?a=1&b=2&a=3&q=x%20y&flag")
        assert json.loads(resp.read())["path"] == "/search?a=1&b=2&a=3&q=x%20y&flag"
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_dataplane_forwards_options_to_the_target(elbv2):
    """An OPTIONS request reaches the target, and the client sees the target's status and headers;
    the gateway answers no preflight of its own for a load balancer."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _Handler(BaseHTTPRequestHandler):
        def do_OPTIONS(self):
            self.send_response(204)
            self.send_header("Allow", "GET, OPTIONS")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    lb_name = "dp-alb-options"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    try:
        req = _req.Request(f"{_endpoint}/_alb/{lb_name}/", method="OPTIONS",
                           headers={"Origin": "https://app.example.test", "Access-Control-Request-Method": "GET"})
        resp = _req.urlopen(req)
        assert resp.status == 204
        assert resp.headers.get("Allow") == "GET, OPTIONS"
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_dataplane_passes_accept_encoding_and_a_gzip_response_through(elbv2):
    """The target receives the client's Accept-Encoding, and its gzip response reaches the client
    still encoded."""
    import gzip
    import http.client
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            gzipped = "gzip" in (self.headers.get("Accept-Encoding") or "")
            body = gzip.compress(b"compressed hello") if gzipped else b"plain hello"
            self.send_response(200)
            if gzipped:
                self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    lb_name = "dp-alb-gzip"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    parsed = urlparse(_endpoint)
    try:
        conn = http.client.HTTPConnection(parsed.hostname, parsed.port)
        conn.request("GET", f"/_alb/{lb_name}/", headers={"Accept-Encoding": "gzip"})
        resp = conn.getresponse()
        assert resp.getheader("Content-Encoding") == "gzip"
        assert gzip.decompress(resp.read()) == b"compressed hello"
        conn.close()
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_dataplane_adds_no_cors_or_request_id_headers(elbv2):
    """An ALB passes the target's response headers through; CORS and request ids are the application's."""
    server, thread = _start_fixed_body_server(b"ok")
    lb_name = "dp-alb-plain"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    try:
        resp = _req.urlopen(f"{_endpoint}/_alb/{lb_name}/")
        assert resp.read() == b"ok"
        names = {name.lower() for name, _ in resp.getheaders()}
        assert not names & {"access-control-allow-origin", "x-amzn-requestid", "x-amz-request-id"}
        assert resp.headers["Server"].startswith("BaseHTTP")  # the target's own, not the load balancer's
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_elbv2_dataplane_applies_the_listeners_cors_response_headers(elbv2):
    """A non-empty routing.http.response.access_control_*.header_value is added to the listener's
    responses (replacing the target's own), and an empty one reverts to the default."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Access-Control-Allow-Origin", "https://target.example.test")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    lb_name = "dp-alb-cors"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    prefix = "routing.http.response."

    def fetch():
        return _req.urlopen(f"{_endpoint}/_alb/{lb_name}/").headers

    try:
        assert fetch().get_all("Access-Control-Allow-Origin") == ["https://target.example.test"]
        assert fetch().get("Access-Control-Allow-Methods") is None
        elbv2.modify_listener_attributes(ListenerArn=l_arn, Attributes=[
            {"Key": prefix + "access_control_allow_origin.header_value", "Value": "https://app.example.test"},
            {"Key": prefix + "access_control_allow_methods.header_value", "Value": "GET,POST"},
        ])
        headers = fetch()
        assert headers.get_all("Access-Control-Allow-Origin") == ["https://app.example.test"]
        assert headers.get("Access-Control-Allow-Methods") == "GET,POST"
        elbv2.modify_listener_attributes(ListenerArn=l_arn, Attributes=[
            {"Key": prefix + "access_control_allow_origin.header_value", "Value": ""},
        ])
        assert fetch().get_all("Access-Control-Allow-Origin") == ["https://target.example.test"]
        # The other insert headers on the same page behave the same way.
        elbv2.modify_listener_attributes(ListenerArn=l_arn, Attributes=[
            {"Key": prefix + "strict_transport_security.header_value", "Value": "max-age=31536000"},
            {"Key": prefix + "content_security_policy.header_value", "Value": "default-src 'self'"},
            {"Key": prefix + "x_content_type_options.header_value", "Value": "nosniff"},
            {"Key": prefix + "x_frame_options.header_value", "Value": "DENY"},
        ])
        headers = fetch()
        assert (headers.get("Strict-Transport-Security"), headers.get("Content-Security-Policy"),
                headers.get("X-Content-Type-Options"), headers.get("X-Frame-Options")) == (
            "max-age=31536000", "default-src 'self'", "nosniff", "DENY")
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_listener_certificates_follow_aws(elbv2, tls_lb):
    """#2459, captured on AWS: extra listener certificates are added one per call, listed before the default one,
    and the default is never added twice or removed."""
    from conftest import make_client

    acm = make_client("acm")
    c0, c1, c2 = (acm.request_certificate(DomainName=f"c{i}-{_uuid_mod.uuid4().hex[:6]}.example.com")["CertificateArn"]
                  for i in range(3))
    listener = elbv2.create_listener(
        LoadBalancerArn=tls_lb(), Protocol="HTTPS", Port=443,
        Certificates=[{"CertificateArn": c0}], DefaultActions=_TLS_ACTION)["Listeners"][0]["ListenerArn"]

    def listed():
        return elbv2.describe_listener_certificates(ListenerArn=listener)["Certificates"]

    assert listed() == [{"CertificateArn": c0, "IsDefault": True}]
    with pytest.raises(ClientError) as exc:
        elbv2.add_listener_certificates(ListenerArn=listener,
                                        Certificates=[{"CertificateArn": c1}, {"CertificateArn": c2}])
    assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
        "ValidationError", "Up to '1' certificate ARNs can be specified, but '2' were specified")
    missing = c1.rsplit("/", 1)[0] + "/00000000-0000-0000-0000-000000000000"
    with pytest.raises(ClientError) as exc:
        elbv2.add_listener_certificates(ListenerArn=listener, Certificates=[{"CertificateArn": missing}])
    assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
        "CertificateNotFound", f"Certificate '{missing}' not found")

    for cert in (c1, c1, c0, c2):
        added = elbv2.add_listener_certificates(ListenerArn=listener, Certificates=[{"CertificateArn": cert}])
        assert added["Certificates"] == [{"CertificateArn": cert, "IsDefault": False}]
    assert listed() == [{"CertificateArn": c1, "IsDefault": False}, {"CertificateArn": c2, "IsDefault": False},
                        {"CertificateArn": c0, "IsDefault": True}]

    for cert in (c0, missing, c2):
        elbv2.remove_listener_certificates(ListenerArn=listener, Certificates=[{"CertificateArn": cert}])
    assert listed() == [{"CertificateArn": c1, "IsDefault": False}, {"CertificateArn": c0, "IsDefault": True}]
    assert elbv2.describe_listeners(ListenerArns=[listener])["Listeners"][0]["Certificates"] == [
        {"CertificateArn": c0}]


def test_alb_host_resolves_through_route53_alias_records(elbv2, r53):
    """A host with a public Route 53 alias record (exact or wildcard) reaches the ALB it targets, as AWS DNS
    resolves it; the most specific name wins, a wildcard skips its apex, a private zone is ignored."""
    suffix = _uuid_mod.uuid4().hex[:8]
    domain = f"r53alb{suffix}.alb.localhost"
    lbs = {}
    for name in ("one", "two"):
        lb = elbv2.create_load_balancer(Name=f"r53-{name}-{suffix}", Subnets=["subnet-aaa"])["LoadBalancers"][0]
        elbv2.create_listener(LoadBalancerArn=lb["LoadBalancerArn"], Protocol="HTTP", Port=80, DefaultActions=[
            {"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "200", "ContentType": "text/plain",
                                                               "MessageBody": name}}])
        lbs[name] = lb
    zone = r53.create_hosted_zone(Name=domain, CallerReference=suffix)["HostedZone"]["Id"]
    private = r53.create_hosted_zone(Name=f"p.{domain}", CallerReference=f"p{suffix}",
                                     VPC={"VPCRegion": "us-east-1", "VPCId": "vpc-12345678"},
                                     HostedZoneConfig={"PrivateZone": True})["HostedZone"]["Id"]

    def alias(zone_id, name, lb, prefix=""):
        r53.change_resource_record_sets(HostedZoneId=zone_id, ChangeBatch={"Changes": [{
            "Action": "CREATE", "ResourceRecordSet": {"Name": name, "Type": "A", "AliasTarget": {
                "HostedZoneId": lb["CanonicalHostedZoneId"], "DNSName": f"{prefix}{lb['DNSName']}.",
                "EvaluateTargetHealth": False}}}]})

    alias(zone, f"*.{domain}", lbs["one"], "dualstack.")
    alias(zone, f"exact.{domain}", lbs["two"])
    alias(zone, f"*.deep.{domain}", lbs["two"])
    alias(private, f"*.p.{domain}", lbs["two"])
    r53.change_resource_record_sets(HostedZoneId=zone, ChangeBatch={"Changes": [{"Action": "CREATE", "ResourceRecordSet": {
        "Name": f"plain.{domain}", "Type": "A", "TTL": 60, "ResourceRecords": [{"Value": "10.0.0.1"}]}}]})

    def body(host):
        req = _req.Request(f"{_endpoint}/", method="GET")
        req.add_header("Host", f"{host}:{_EXECUTE_PORT}")
        try:
            return _req.urlopen(req).read().decode()
        except HTTPError as e:
            return e.code

    try:
        assert body(f"svc.{domain}") == "one"
        assert body(f"a.b.{domain}") == "one"
        assert body(f"exact.{domain}") == "two"
        assert body(f"x.deep.{domain}") == "two"
        assert body(f"x.p.{domain}") == "one"  # the private zone's record is not used
        assert body(domain) != "one"  # a wildcard does not answer for its apex
        assert body(f"plain.{domain}") not in ("one", "two")  # its own non-alias record wins over the wildcard
    finally:
        for zone_id in (zone, private):
            records = r53.list_resource_record_sets(HostedZoneId=zone_id)["ResourceRecordSets"]
            changes = [{"Action": "DELETE", "ResourceRecordSet": rs} for rs in records if rs["Type"] == "A"]
            if changes:
                r53.change_resource_record_sets(HostedZoneId=zone_id, ChangeBatch={"Changes": changes})
            r53.delete_hosted_zone(Id=zone_id)
        for lb in lbs.values():
            elbv2.delete_load_balancer(LoadBalancerArn=lb["LoadBalancerArn"])


# ---------------------------------------------------------------------------
# Data plane across accounts and regions (#2581)
# ---------------------------------------------------------------------------

def _tenant_client(service, account, region):
    import boto3

    return boto3.client(service, endpoint_url=_endpoint, region_name=region,
                        aws_access_key_id=account, aws_secret_access_key="test")


def _dataplane_get(path, host=None):
    req = _req.Request(f"{_endpoint}{path}", method="GET")
    if host:
        req.add_header("Host", host)
    try:
        resp = _req.urlopen(req)
    except HTTPError as e:
        return e.code, e.read()
    return resp.status, resp.read()


def _create_tenant_alb(account, region, name, body):
    """A load balancer whose listener answers ``body``, a rule to an empty target group
    and a rule to a Lambda target, all in ``account``/``region``. Returns a teardown."""
    elbv2 = _tenant_client("elbv2", account, region)
    lam = _tenant_client("lambda", account, region)
    created = []
    try:
        lb = elbv2.create_load_balancer(Name=name, Type="application")["LoadBalancers"][0]
        created.append(lambda: elbv2.delete_load_balancer(LoadBalancerArn=lb["LoadBalancerArn"]))
        empty_tg = elbv2.create_target_group(Name=f"{name}-e", TargetType="lambda")["TargetGroups"][0]
        created.append(lambda: elbv2.delete_target_group(TargetGroupArn=empty_tg["TargetGroupArn"]))
        lam.create_function(
            FunctionName=f"{name}-fn", Runtime="python3.12", Handler="index.handler",
            Role=f"arn:aws:iam::{account}:role/test-role",
            Code={"ZipFile": _alb_zip(
                "def handler(event, context):\n"
                f"    return {{'statusCode': 200, 'body': 'lambda-{body}'}}\n")},
        )
        created.append(lambda: lam.delete_function(FunctionName=f"{name}-fn"))
        fn_arn = lam.get_function(FunctionName=f"{name}-fn")["Configuration"]["FunctionArn"]
        fn_tg = elbv2.create_target_group(Name=f"{name}-f", TargetType="lambda")["TargetGroups"][0]
        created.append(lambda: elbv2.delete_target_group(TargetGroupArn=fn_tg["TargetGroupArn"]))
        elbv2.register_targets(TargetGroupArn=fn_tg["TargetGroupArn"], Targets=[{"Id": fn_arn}])
        listener = elbv2.create_listener(
            LoadBalancerArn=lb["LoadBalancerArn"], Protocol="HTTP", Port=80,
            DefaultActions=[{"Type": "fixed-response", "FixedResponseConfig": {
                "StatusCode": "200", "ContentType": "text/plain", "MessageBody": body}}],
        )["Listeners"][0]
        created.append(lambda: elbv2.delete_listener(ListenerArn=listener["ListenerArn"]))
        for priority, pattern, tg in ((10, "/tg/*", empty_tg), (20, "/fn/*", fn_tg)):
            elbv2.create_rule(
                ListenerArn=listener["ListenerArn"], Priority=priority,
                Conditions=[{"Field": "path-pattern", "PathPatternConfig": {"Values": [pattern]}}],
                Actions=[{"Type": "forward", "TargetGroupArn": tg["TargetGroupArn"]}],
            )
    except Exception:
        _run_teardown(created)
        raise
    return lb, lambda: _run_teardown(created)


def _run_teardown(created):
    for undo in reversed(created):
        try:
            undo()
        except Exception:
            pass


@pytest.mark.parametrize("account,region", [
    ("111122223333", "us-east-1"),
    ("000000000000", "us-east-2"),
    ("000000000000", "us-east-1"),
], ids=["other-account", "other-region", "default-tenant"])
def test_elbv2_dataplane_reaches_load_balancer_in_any_tenant(account, region):
    """An unsigned request reaches a load balancer in any account and region by DNSName,
    {name}.alb.localhost or /_alb/{name}/, and its listener, rules, target groups and
    Lambda targets resolve in the load balancer's own tenant (#2581)."""
    name = f"dpt-{_uuid_mod.uuid4().hex[:8]}"
    lb, teardown = _create_tenant_alb(account, region, name, f"hello-{name}")
    try:
        assert f".{region}.elb.amazonaws.com" in lb["DNSName"]
        for prefix, host in (("", lb["DNSName"]), ("", f"{name}.alb.localhost"), (f"/_alb/{name}", None)):
            assert _dataplane_get(f"{prefix}/x", host) == (200, f"hello-{name}".encode())
            assert _dataplane_get(f"{prefix}/tg/x", host)[0] == 503
            assert _dataplane_get(f"{prefix}/fn/x", host) == (200, f"lambda-hello-{name}".encode())
    finally:
        teardown()


def test_elbv2_dataplane_name_in_two_tenants_resolves_in_the_default_tenant_first():
    """An unsigned request runs as the default account and region. A name used there and in
    another account reaches the default tenant's load balancer by name; the other stays
    reachable by its DNSName, and by name once the default tenant's is gone (#2581)."""
    name = f"dpd-{_uuid_mod.uuid4().hex[:8]}"
    other_lb, other_teardown = _create_tenant_alb("111122223333", "us-east-1", name, "other")
    try:
        own_lb, own_teardown = _create_tenant_alb("000000000000", "us-east-1", name, "own")
        try:
            assert _dataplane_get("/x", f"{name}.alb.localhost") == (200, b"own")
            assert _dataplane_get(f"/_alb/{name}/x") == (200, b"own")
            assert _dataplane_get("/x", own_lb["DNSName"]) == (200, b"own")
            assert _dataplane_get("/x", other_lb["DNSName"]) == (200, b"other")
            assert _dataplane_get("/fn/x", other_lb["DNSName"]) == (200, b"lambda-other")
        finally:
            own_teardown()
        assert _dataplane_get(f"/_alb/{name}/x") == (200, b"other")
    finally:
        other_teardown()


def test_elbv2_xml_special_characters_are_escaped(elbv2):
    lb_arn = elbv2.create_load_balancer(Name=f"qa-alb-esc-{_uuid_mod.uuid4().hex[:6]}")["LoadBalancers"][0][
        "LoadBalancerArn"]
    body = "<h1>R&D</h1>"
    l_arn = elbv2.create_listener(
        LoadBalancerArn=lb_arn, Protocol="HTTP", Port=8081,
        DefaultActions=[{"Type": "fixed-response",
                         "FixedResponseConfig": {"StatusCode": "200", "ContentType": "text/html",
                                                 "MessageBody": body}}],
    )["Listeners"][0]["ListenerArn"]
    try:
        listener = elbv2.describe_listeners(ListenerArns=[l_arn])["Listeners"][0]
        assert listener["DefaultActions"][0]["FixedResponseConfig"]["MessageBody"] == body
        rule = elbv2.create_rule(
            ListenerArn=l_arn, Priority=5,
            Conditions=[{"Field": "path-pattern", "Values": ["/r&d/<x>"]}],
            Actions=[{"Type": "authenticate-oidc", "Order": 1,
                      "AuthenticateOidcConfig": {"Issuer": "https://idp.example.com",
                                                 "AuthorizationEndpoint": "https://idp.example.com/auth?a=1&b=2",
                                                 "TokenEndpoint": "https://idp.example.com/token?a=1&b=2",
                                                 "UserInfoEndpoint": "https://idp.example.com/me?a=1&b=2",
                                                 "ClientId": "client", "ClientSecret": "secret"}},
                     {"Type": "fixed-response", "Order": 2,
                      "FixedResponseConfig": {"StatusCode": "200", "MessageBody": body}}],
        )["Rules"][0]
        assert rule["Conditions"][0]["Values"] == ["/r&d/<x>"]
        oidc = rule["Actions"][0]["AuthenticateOidcConfig"]
        assert oidc["AuthorizationEndpoint"] == "https://idp.example.com/auth?a=1&b=2"
        assert oidc["UserInfoEndpoint"] == "https://idp.example.com/me?a=1&b=2"
        elbv2.add_tags(ResourceArns=[lb_arn], Tags=[{"Key": "team", "Value": "R&D <ops>"}])
        tags = elbv2.describe_tags(ResourceArns=[lb_arn])["TagDescriptions"][0]["Tags"]
        assert {"Key": "team", "Value": "R&D <ops>"} in tags
    finally:
        elbv2.delete_listener(ListenerArn=l_arn)
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)


def test_elbv2_dataplane_applies_a_rules_url_rewrite(elbv2):
    """A forward rule's url-rewrite transform changes the URL the target receives; the regex runs on the
    path and query string together (AWS, us-east-2: GET /site/health reached the target as
    /_ministack/health, GET /site as /_ministack/, and GET /q/a?x=1 with ^/q/(.*)$ -> /r/$1/end as /r/a?x=1/end)."""
    server = _start_echo_server()
    lb_name = "dp-alb-rewrite"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    rule_arn = elbv2.create_rule(
        ListenerArn=l_arn, Priority=10,
        Conditions=[{"Field": "path-pattern", "Values": ["/site", "/site/*"]}],
        Actions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
        Transforms=[_url_rewrite("^/site/?(.*)$", "/_ministack/$1")])["Rules"][0]["RuleArn"]
    query_rule_arn = elbv2.create_rule(
        ListenerArn=l_arn, Priority=20, Conditions=[{"Field": "path-pattern", "Values": ["/q/*"]}],
        Actions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
        Transforms=[_url_rewrite("^/q/(.*)$", "/r/$1/end")])["Rules"][0]["RuleArn"]
    try:
        for sent, received in (("/site/health", "/_ministack/health"), ("/site", "/_ministack/"),
                               ("/q/a?x=1", "/r/a?x=1/end")):
            resp = _req.urlopen(_req.Request(f"{_endpoint}/_alb/{lb_name}{sent}"))
            assert json.loads(resp.read())["path"] == received
    finally:
        elbv2.delete_rule(RuleArn=rule_arn)
        elbv2.delete_rule(RuleArn=query_rule_arn)
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_dataplane_url_rewrite_with_pcre_spellings(elbv2):
    """Regex spellings CreateRule accepts but Python's re lacks rewrite as AWS does (eu-north-1 capture)."""
    server = _start_echo_server()
    lb_name = "dp-alb-rewrite-pcre"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])

    def rule(priority, pattern, regex, replace):
        return elbv2.create_rule(
            ListenerArn=l_arn, Priority=priority, Conditions=[{"Field": "path-pattern", "Values": [pattern]}],
            Actions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
            Transforms=[_url_rewrite(regex, replace)])["Rules"][0]["RuleArn"]

    rules = []
    try:
        for priority, (tag, regex, replace) in enumerate((
                ("n", "^/n/(?<rest>.*)\\z", "/named/$1"),
                ("c", "^/c/(?i)X(.*)$", "/case/$1"),
                ("m", "^/m/(a(?i)b|c)$", "/alt/$1"),
                ("s", "^/s/(a**)$", "/stack/$1"),
                ("q", "^/q/(a{2}{2})$", "/quant/$1"),
                ("h", "^/h/\\x{61}(.*)$", "/hex/$1"),
                ("p", "^/p/([[:alpha:]]+)(.*)$", "/posix/$1-$2"),
                ("l", "^/l/(a+?)(.*)$", "/lazy/$1-$2"),
                ("u", "^/u/(?U)(a+)(.*)$", "/ungreedy/$1-$2"),
                ("g", "^/g/([[:^alpha:]]+)(.*)$", "/negposix/$1-$2")), 1):
            rules.append(rule(priority, f"/{tag}/*", regex, replace))
        for sent, received in (("/n/abc", "/named/abc"), ("/c/xy", "/case/y"), ("/c/Xy", "/case/y"),
                               ("/m/aB", "/alt/aB"), ("/m/C", "/alt/C"), ("/m/AB", "/m/AB"), ("/s/aaa", "/stack/aaa"),
                               ("/q/aaaa", "/quant/aaaa"), ("/q/aa", "/q/aa"), ("/h/abc", "/hex/bc"),
                               ("/p/abc123", "/posix/abc-123"), ("/l/aaa", "/lazy/a-aa"), ("/u/aaa", "/ungreedy/a-aa"),
                               ("/g/12ab", "/negposix/12-ab")):
            assert json.loads(_req.urlopen(_req.Request(f"{_endpoint}/_alb/{lb_name}{sent}")).read())["path"] == received
    finally:
        for rule_arn in rules:
            elbv2.delete_rule(RuleArn=rule_arn)
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_load_balancer_network_interfaces(elbv2, ec2):
    """A network load balancer keeps one network interface per subnet, found by description and subnet."""
    vpc = ec2.create_vpc(CidrBlock="10.77.0.0/16")["Vpc"]["VpcId"]
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f"10.77.{i}.0/24")["Subnet"]["SubnetId"] for i in range(2)]
    sg = ec2.create_security_group(GroupName="eni-nlb", Description="nlb", VpcId=vpc)["GroupId"]
    lb_arn = elbv2.create_load_balancer(Name="eni-nlb", Type="network", Scheme="internal", Subnets=subnets,
                                        SecurityGroups=[sg])["LoadBalancers"][0]["LoadBalancerArn"]
    by_description = {"Name": "description", "Values": ["ELB " + lb_arn.split(":loadbalancer/")[1]]}
    try:
        for i, subnet in enumerate(subnets):
            (eni,) = ec2.describe_network_interfaces(
                Filters=[by_description, {"Name": "subnet-id", "Values": [subnet]}])["NetworkInterfaces"]
            assert eni["SubnetId"] == subnet
            assert eni["InterfaceType"] == "network_load_balancer"
            assert eni["Status"] == "in-use"
            assert eni["SourceDestCheck"] is False
            assert eni["Groups"] == [{"GroupId": sg, "GroupName": "eni-nlb"}]
            assert eni["PrivateIpAddress"].startswith(f"10.77.{i}.")
            assert eni["RequesterManaged"] is True
            attachment = eni["Attachment"]
            assert attachment["AttachmentId"].startswith("ela-attach-")
            assert (attachment["DeviceIndex"], attachment["Status"], attachment["DeleteOnTermination"],
                    attachment["InstanceOwnerId"]) == (1, "attached", False, "amazon-aws")
        # eu-north-1 capture: the load balancer's interface stays in its hands, and holds its subnet.
        for call, code, message in (
                (lambda: ec2.delete_network_interface(NetworkInterfaceId=eni["NetworkInterfaceId"]),
                 "InvalidParameterValue", f"Network interface '{eni['NetworkInterfaceId']}' is currently in use."),
                (lambda: ec2.detach_network_interface(AttachmentId=attachment["AttachmentId"]),
                 "OperationNotPermitted", "You are not allowed to manage 'ela-attach' attachments."),
                (lambda: ec2.delete_subnet(SubnetId=subnets[0]),
                 "DependencyViolation", f"The subnet '{subnets[0]}' has dependencies and cannot be deleted.")):
            with pytest.raises(ClientError) as exc:
                call()
            assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (code, message)
    finally:
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)
        left = ec2.describe_network_interfaces(Filters=[by_description])["NetworkInterfaces"]
        ec2.delete_security_group(GroupId=sg)
        for subnet in subnets:
            ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert left == []


@pytest.mark.serial
def test_elbv2_dataplane_forward_through_network_load_balancer_address(elbv2, ec2):
    """An ip target that is a Network Load Balancer's own address is reached through that load balancer's
    listener and target group (us-east-2 capture). The emulator's health endpoint is the backend."""
    import urllib.request as _req

    subnet = ec2.describe_subnets()["Subnets"][0]["SubnetId"]
    nlb_arn = elbv2.create_load_balancer(
        Name="dp-nlb-hop", Type="network", Scheme="internal", Subnets=[subnet])["LoadBalancers"][0]["LoadBalancerArn"]
    nlb_tg_arn = nlb_l_arn = alb = None
    try:
        nlb_tg_arn = elbv2.create_target_group(
            Name="dp-nlb-hop-tg", Protocol="TCP", Port=8000, VpcId="vpc-00000001",
            TargetType="ip")["TargetGroups"][0]["TargetGroupArn"]
        elbv2.register_targets(TargetGroupArn=nlb_tg_arn, Targets=[{"Id": "127.0.0.1", "Port": _SERVER_GATEWAY_PORT}])
        nlb_l_arn = elbv2.create_listener(
            LoadBalancerArn=nlb_arn, Protocol="TCP", Port=8000,
            DefaultActions=[{"Type": "forward", "TargetGroupArn": nlb_tg_arn}])["Listeners"][0]["ListenerArn"]
        (eni,) = ec2.describe_network_interfaces(Filters=[
            {"Name": "description", "Values": ["ELB " + nlb_arn.split(":loadbalancer/")[1]]}])["NetworkInterfaces"]
        alb = _alb_http_target_setup(elbv2, "dp-alb-hop", eni["PrivateIpAddress"], 8000)
        resp = _req.urlopen(_req.Request(f"{_endpoint}/_alb/dp-alb-hop/_ministack/health", method="GET"))
        assert resp.status == 200
        assert "services" in json.loads(resp.read())
    finally:
        if alb:
            _alb_http_target_teardown(elbv2, *alb)
        _alb_http_target_teardown(elbv2, nlb_arn, nlb_tg_arn, nlb_l_arn)


def test_elbv2_dataplane_through_network_load_balancer_tls_listener(elbv2, ec2):
    """A TLS listener ends the TLS of an HTTPS target group, and its TCP target group is reached in plain HTTP."""
    import urllib.request as _req

    subnet = ec2.describe_subnets()["Subnets"][0]["SubnetId"]
    nlb_arn = elbv2.create_load_balancer(
        Name="dp-nlb-tls", Type="network", Scheme="internal", Subnets=[subnet])["LoadBalancers"][0]["LoadBalancerArn"]
    nlb_tg_arn = nlb_l_arn = alb = None
    try:
        nlb_tg_arn = elbv2.create_target_group(
            Name="dp-nlb-tls-tg", Protocol="TCP", Port=8443, VpcId="vpc-00000001",
            TargetType="ip")["TargetGroups"][0]["TargetGroupArn"]
        elbv2.register_targets(TargetGroupArn=nlb_tg_arn, Targets=[{"Id": "127.0.0.1", "Port": _SERVER_GATEWAY_PORT}])
        nlb_l_arn = elbv2.create_listener(
            LoadBalancerArn=nlb_arn, Protocol="TLS", Port=8443, Certificates=[{"CertificateArn": _TLS_CERT}],
            DefaultActions=[{"Type": "forward", "TargetGroupArn": nlb_tg_arn}])["Listeners"][0]["ListenerArn"]
        (eni,) = ec2.describe_network_interfaces(Filters=[
            {"Name": "description", "Values": ["ELB " + nlb_arn.split(":loadbalancer/")[1]]}])["NetworkInterfaces"]
        alb = _alb_http_target_setup(elbv2, "dp-alb-tls", eni["PrivateIpAddress"], 8443, protocol="HTTPS")
        resp = _req.urlopen(_req.Request(f"{_endpoint}/_alb/dp-alb-tls/_ministack/health", method="GET"))
        assert resp.status == 200
    finally:
        if alb:
            _alb_http_target_teardown(elbv2, *alb)
        _alb_http_target_teardown(elbv2, nlb_arn, nlb_tg_arn, nlb_l_arn)


def _start_ws_target(tls=False):
    """A WebSocket target on 127.0.0.1 that greets, echoes "echo:<text>", and answers /refuse with a 401."""
    import asyncio
    import http
    import threading

    from websockets.asyncio.server import serve
    from websockets.protocol import State

    sessions, ready, stop = [], [], threading.Event()

    def refuse(ws, request):
        if request.path.startswith("/refuse"):
            return ws.respond(http.HTTPStatus.UNAUTHORIZED, "no session")

    def add_header(ws, request, response):
        response.headers["X-Target"] = "probe"
        if request.path == "/unoffered":
            response.headers["Sec-WebSocket-Protocol"] = "v9.chat"

    async def handler(ws):
        session = {"path": ws.request.path, "headers": {k.lower(): v for k, v in ws.request.headers.raw_items()},
                   "cookies": ws.request.headers.get_all("Cookie")}
        sessions.append(session)
        await ws.send('{"websocket": true}')
        if ws.request.path == "/bye":
            await ws.close(4001, "bye")
        async for message in ws:
            session["received"] = session.get("received", 0) + 1
            if ws.request.path == "/burst":
                await asyncio.sleep(0.002)
            if ws.state is State.OPEN:
                await ws.send("echo:" + message if isinstance(message, str) else b"echo:" + message)
        session["close_code"] = ws.close_code

    async def main():
        context = None
        if tls:
            import ssl

            from ministack.core import tls as _tls

            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(*_tls.resolve_tls_material())
        async with serve(handler, "127.0.0.1", 0, ssl=context, process_request=refuse, process_response=add_header,
                         server_header=None,
                         select_subprotocol=lambda ws, offered: offered[-1] if offered else None) as server:
            ready.append(server.sockets[0].getsockname()[1])
            while not stop.is_set():
                await asyncio.sleep(0.05)

    threading.Thread(target=lambda: asyncio.run(main()), daemon=True).start()
    deadline = time.time() + 10
    while not ready and time.time() < deadline:
        time.sleep(0.01)
    return ready[0], sessions, stop.set


def _ws_chat(path, messages, **kwargs):
    """(the 101's headers, frames received): the target's greeting, then one answer per message."""
    from websockets.sync.client import connect

    with connect(_endpoint.replace("http", "ws", 1) + path, open_timeout=10, **kwargs) as ws:
        frames = [ws.recv(timeout=10)]
        for message in messages:
            ws.send(message)
            frames.append(ws.recv(timeout=10))
        return ws.response.headers, frames


def _ws_refusal(path):
    import websockets

    with pytest.raises(websockets.exceptions.InvalidStatus) as refused:
        _ws_chat(path, [])
    return refused.value.response


@pytest.mark.parametrize("protocol", ["HTTP", "HTTPS"])
def test_elbv2_dataplane_forwards_websocket_upgrade(elbv2, protocol):
    """AWS: captured 2026-12-22, us-east-2 (fork-75 echo, https-greeting, subprotocol,
    subprotocol-none-asked, target-close-4001, repeated-headers). The upgrade reaches the
    target with the X-Forwarded-* fields, over TLS with a self-signed certificate too, and frames go both ways. A subprotocol the client did not ask for is
    passed on too, and the client refuses it."""
    from websockets.exceptions import ConnectionClosed, NegotiationError
    from websockets.sync.client import connect

    port, sessions, stop = _start_ws_target(tls=protocol == "HTTPS")
    lb_name = f"dp-alb-ws-{protocol.lower()}"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", port, protocol=protocol)
    try:
        answer, frames = _ws_chat(f"/_alb/{lb_name}/chat?room=1", ["hello", b"\x00\x01"],
                                  subprotocols=["v1.chat", "v2.chat"], additional_headers=[("Cookie", "a=1"), ("Cookie", "b=2")])
        assert frames == ['{"websocket": true}', "echo:hello", b"echo:\x00\x01"]
        assert (answer["Sec-WebSocket-Protocol"], answer["X-Target"]) == ("v2.chat", "probe")
        assert sessions[0]["path"] == "/chat?room=1"
        headers = sessions[0]["headers"]
        assert (headers["x-forwarded-proto"], headers["x-forwarded-port"]) == ("http", "80")
        assert sessions[0]["cookies"] == ["a=1", "b=2"]
        assert headers["x-forwarded-for"] and headers["x-amzn-trace-id"].startswith("Root=1-")
        deadline = time.time() + 5
        while "close_code" not in sessions[0] and time.time() < deadline:
            time.sleep(0.05)
        assert sessions[0]["close_code"] == 1000
        with connect(f"{_endpoint.replace('http', 'ws', 1)}/_alb/{lb_name}/burst", max_queue=None) as ws:
            for _ in range(200):
                ws.send("x" * 1000)
        deadline = time.time() + 5
        while "close_code" not in sessions[1] and time.time() < deadline:
            time.sleep(0.05)
        assert (sessions[1]["received"], sessions[1]["close_code"]) == (200, 1000)
        with pytest.raises(NegotiationError):
            _ws_chat(f"/_alb/{lb_name}/unoffered", [])
        with pytest.raises(ConnectionClosed) as closed:
            _ws_chat(f"/_alb/{lb_name}/bye", ["hello"])
        assert (closed.value.rcvd.code, closed.value.rcvd.reason) == (4001, "bye")
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        stop()


def test_elbv2_dataplane_websocket_upgrade_answered_without_a_101(elbv2):
    """AWS: captured 2026-12-22, us-east-2 (fork-75 target-401, fixed-response). A target's refusal and a
    fixed-response reach the client as they are; only the load balancer's own answer has its Server header."""
    port, _, stop = _start_ws_target()
    lb_name = "dp-alb-ws-refused"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", port)
    elbv2.create_rule(ListenerArn=l_arn, Priority=1, Conditions=[
        {"Field": "path-pattern", "PathPatternConfig": {"Values": ["/fixed/*"]}}], Actions=[{
            "Type": "fixed-response",
            "FixedResponseConfig": {"StatusCode": "404", "ContentType": "text/plain", "MessageBody": "no route"}}])
    try:
        refused = _ws_refusal(f"/_alb/{lb_name}/refuse")
        assert (refused.status_code, bytes(refused.body), refused.headers.get("Server")) == (401, b"no session", None)
        assert refused.headers["X-Target"] == "probe"
        fixed = _ws_refusal(f"/_alb/{lb_name}/fixed/x")
        assert (fixed.status_code, bytes(fixed.body), fixed.headers["Server"]) == (404, b"no route", "awselb/2.0")
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        stop()


@pytest.mark.parametrize("answer, expected, ending", [
    pytest.param(b"HTTP/1.1 103 Early Hints\r\nLink: </a.css>\r\n\r\nHTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                 b"Connection: Upgrade\r\nX-Target: probe\r\n\r\n", b"HTTP/1.1 101 ", b"\x88\x02\x03\xe9", id="early-103-target-drop"),
    pytest.param(b"HTTP/1.1 401 Unauthorized\r\nTransfer-Encoding: chunked\r\n\r\na\r\nno session\r\n",
                 b"HTTP/1.1 401 ", b"\r\na\r\nno session\r\n", id="refusal-chunk-cut"),
])
def test_elbv2_dataplane_websocket_target_that_closes_the_connection(elbv2, answer, expected, ending):
    """AWS: captured 2026-12-22, us-east-2 (fork-75 early-103, target-drop, refusal-chunk-cut). An interim answer
    is not the final one, a refusal cut short has no last chunk, and the client's connection ends with the target's. AWS sends no close frame first; the 1001 is ours."""
    import socket
    import threading
    from urllib.parse import urlsplit

    def answer_once():
        conn, _ = server.accept()
        conn.recv(65536)
        conn.sendall(answer)
        conn.close()

    server = socket.create_server(("127.0.0.1", 0))
    threading.Thread(target=answer_once, daemon=True).start()
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, "dp-alb-ws-closes", "127.0.0.1", server.getsockname()[1])
    try:
        gateway = urlsplit(_endpoint)
        with socket.create_connection((gateway.hostname, gateway.port), timeout=10) as client:
            client.sendall(b"GET /_alb/dp-alb-ws-closes/x HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                           b"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
            received = b"".join(iter(lambda: client.recv(65536), b""))
        assert received.startswith(expected) and received.endswith(ending)
    finally:
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        server.close()


def test_elbv2_lambda_target_group_refuses_a_second_target(elbv2, lam):
    """AWS: captured 2026-12-11 (fork-86 register-a, register-b, health). A lambda target group
    holds one target; registering another function's alias is refused and the first one stays."""
    tg_arn = elbv2.create_target_group(Name="lambda-one-target-tg", TargetType="lambda")["TargetGroups"][0]["TargetGroupArn"]
    aliases = []
    try:
        for tag in ("a", "b"):
            fn = f"lambda-one-target-{tag}"
            lam.create_function(FunctionName=fn, Runtime="python3.12", Role="arn:aws:iam::000000000000:role/test-role",
                                Handler="index.handler", Code={"ZipFile": _alb_zip("def handler(e, c):\n    return {}\n")})
            version = lam.publish_version(FunctionName=fn)["Version"]
            aliases.append(lam.create_alias(FunctionName=fn, Name="live", FunctionVersion=version)["AliasArn"])
        elbv2.register_targets(TargetGroupArn=tg_arn, Targets=[{"Id": aliases[0]}])
        with pytest.raises(ClientError) as exc:
            elbv2.register_targets(TargetGroupArn=tg_arn, Targets=[{"Id": aliases[1]}])
        _refused(exc, f"The maximum number of targets on target group '{tg_arn}' has been reached", "TooManyTargets")
        health = elbv2.describe_target_health(TargetGroupArn=tg_arn)["TargetHealthDescriptions"]
        assert [d["Target"]["Id"] for d in health] == [aliases[0]]
    finally:
        elbv2.delete_target_group(TargetGroupArn=tg_arn)
        for tag in ("a", "b"):
            try:
                lam.delete_function(FunctionName=f"lambda-one-target-{tag}")
            except ClientError:
                pass


# ---------------------------------------------------------------------------
# Mutual TLS. Expected answers are the ones AWS gave (us-west-2, 2026-12-17).
# ---------------------------------------------------------------------------

def _mtls_cert(common_name, issuer=None, ca=False, ec=False, days=1, expired=False, san_uri=None):
    """A certificate and its key. With no issuer it signs itself."""
    import datetime

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec as _ec
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    key = _ec.generate_private_key(_ec.SECP256R1()) if ec else rsa.generate_private_key(65537, 2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
    issuer_cert, issuer_key = issuer if issuer else (None, key)
    start = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0) - datetime.timedelta(minutes=5)
    if expired:
        start -= datetime.timedelta(days=days + 30)
    builder = (x509.CertificateBuilder()
               .subject_name(name)
               .issuer_name(issuer_cert.subject if issuer_cert else name)
               .public_key(key.public_key())
               .serial_number(x509.random_serial_number())
               .not_valid_before(start)
               .not_valid_after(start + datetime.timedelta(days=days))
               .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True))
    if ca:
        builder = builder.add_extension(x509.KeyUsage(
            digital_signature=False, content_commitment=False, key_encipherment=False, data_encipherment=False,
            key_agreement=False, key_cert_sign=True, crl_sign=True, encipher_only=False, decipher_only=False),
            critical=True)
    else:
        builder = builder.add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False)
    if san_uri:
        builder = builder.add_extension(x509.SubjectAlternativeName([x509.UniformResourceIdentifier(san_uri)]),
                                        critical=False)
    return builder.sign(issuer_key, hashes.SHA256()), key


def _mtls_pem(*certs):
    from cryptography.hazmat.primitives.serialization import Encoding

    return "".join(c.public_bytes(Encoding.PEM).decode() for c in certs)


def _mtls_bucket(s3, objects):
    bucket = f"mtls-{_uuid_mod.uuid4().hex[:10]}"
    s3.create_bucket(Bucket=bucket)
    for key, body in objects.items():
        s3.put_object(Bucket=bucket, Key=key, Body=body.encode())
    return bucket


def _mtls_error(call, **kwargs):
    with pytest.raises(ClientError) as raised:
        call(**kwargs)
    return raised.value.response["Error"]["Code"], raised.value.response["Error"]["Message"]


def _free_port():
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_elbv2_trust_store_round_trip_and_captured_errors(elbv2, s3):
    ca_a, _ = _mtls_cert("ca-a", ca=True)
    ca_b, _ = _mtls_cert("ca-b", ca=True)
    bucket = _mtls_bucket(s3, {
        "one.pem": _mtls_pem(ca_a),
        "two.pem": _mtls_pem(ca_a) + "\n" + _mtls_pem(ca_b),
        "junk.pem": "not a certificate\n",
    })
    name = f"ts-{_uuid_mod.uuid4().hex[:8]}"
    created = elbv2.create_trust_store(Name=name, CaCertificatesBundleS3Bucket=bucket,
                                       CaCertificatesBundleS3Key="one.pem",
                                       Tags=[{"Key": "team", "Value": "edge"}])["TrustStores"][0]
    arn = created["TrustStoreArn"]
    assert re.fullmatch(rf"arn:aws:elasticloadbalancing:us-east-1:\d{{12}}:truststore/{name}/[0-9a-f]{{16}}", arn)
    assert (created["Status"], created["NumberOfCaCertificates"], created["TotalRevokedEntries"]) == ("CREATING", 1, 0)
    try:
        assert elbv2.describe_trust_stores(TrustStoreArns=[arn])["TrustStores"][0]["Status"] == "ACTIVE"
        assert elbv2.describe_trust_stores(Names=[name])["TrustStores"][0]["TrustStoreArn"] == arn
        assert elbv2.describe_tags(ResourceArns=[arn])["TagDescriptions"][0]["Tags"] == [{"Key": "team", "Value": "edge"}]

        create = elbv2.create_trust_store
        assert _mtls_error(create, Name=name, CaCertificatesBundleS3Bucket=bucket,
                           CaCertificatesBundleS3Key="one.pem") == (
            "DuplicateTrustStoreName", f"A trust store with the name '{name}' already exists")
        assert _mtls_error(create, Name="bad_name!", CaCertificatesBundleS3Bucket=bucket,
                           CaCertificatesBundleS3Key="one.pem") == (
            "ValidationError", "1 validation error detected: Value 'bad_name!' at 'name' failed to satisfy constraint: "
                               "Member must satisfy regular expression pattern: ^([a-zA-Z0-9]+-)*[a-zA-Z0-9]+$")
        assert _mtls_error(create, Name="a" * 33, CaCertificatesBundleS3Bucket=bucket,
                           CaCertificatesBundleS3Key="one.pem") == (
            "ValidationError", f"1 validation error detected: Value '{'a' * 33}' at 'name' failed to satisfy "
                               "constraint: Member must have length less than or equal to 32")
        assert _mtls_error(create, Name=f"{name}-x", CaCertificatesBundleS3Bucket=bucket,
                           CaCertificatesBundleS3Key="missing.pem") == (
            "CaCertificatesBundleNotFound", "Provided CA certificate bundle was not found")
        assert _mtls_error(create, Name=f"{name}-x", CaCertificatesBundleS3Bucket=bucket,
                           CaCertificatesBundleS3Key="one.pem",
                           CaCertificatesBundleS3ObjectVersion="3HL4kqtJlcpXroDTDmJ.rmSpXd3dIbrHY") == (
            "CaCertificatesBundleNotFound", "Provided bucket, key, or version is not in right format")
        assert _mtls_error(create, Name=f"{name}-x", CaCertificatesBundleS3Bucket=bucket,
                           CaCertificatesBundleS3Key="junk.pem") == (
            "InvalidCaCertificatesBundle", "CA certificate bundle does not contain any certificates")

        unknown = arn[:-16] + "0" * 16
        assert _mtls_error(elbv2.describe_trust_stores, TrustStoreArns=[unknown]) == (
            "TrustStoreNotFound", f"Trust store ARN '{unknown}' not found")
        assert _mtls_error(elbv2.describe_trust_stores, Names=["nosuch"]) == (
            "TrustStoreNotFound", "Trust store name 'nosuch' not found")

        # A blank line between certificates is accepted, as AWS accepted it.
        modified = elbv2.modify_trust_store(TrustStoreArn=arn, CaCertificatesBundleS3Bucket=bucket,
                                            CaCertificatesBundleS3Key="two.pem")["TrustStores"][0]
        assert (modified["Status"], modified["NumberOfCaCertificates"]) == ("ACTIVE", 2)
        assert _mtls_error(elbv2.modify_trust_store, TrustStoreArn=arn, CaCertificatesBundleS3Bucket=bucket,
                           CaCertificatesBundleS3Key="junk.pem") == (
            "InvalidCaCertificatesBundle", "CA certificate bundle does not contain any certificates")

        location = elbv2.get_trust_store_ca_certificates_bundle(TrustStoreArn=arn)["Location"]
        fetched = urlparse(location)
        assert fetched.path.endswith(f"/{name}/{arn[-16:]}/cacertificatesbundle")
        assert _req.urlopen(f"{_endpoint}{fetched.path}").read().decode() == _mtls_pem(ca_a) + "\n" + _mtls_pem(ca_b)
    finally:
        elbv2.delete_trust_store(TrustStoreArn=arn)
    assert _mtls_error(elbv2.delete_trust_store, TrustStoreArn=arn) == (
        "TrustStoreNotFound", f"Trust store ARN '{arn}' not found")


def test_elbv2_listener_mutual_authentication_checks_its_trust_store(elbv2, s3):
    ca, _ = _mtls_cert("ca-listener", ca=True)
    bucket = _mtls_bucket(s3, {"ca.pem": _mtls_pem(ca)})
    store = elbv2.create_trust_store(Name=f"ts-{_uuid_mod.uuid4().hex[:8]}", CaCertificatesBundleS3Bucket=bucket,
                                     CaCertificatesBundleS3Key="ca.pem")["TrustStores"][0]["TrustStoreArn"]
    lb_arn = elbv2.create_load_balancer(Name=f"mtls-chk-{_uuid_mod.uuid4().hex[:6]}")["LoadBalancers"][0]["LoadBalancerArn"]
    listener = None
    try:
        listener = elbv2.create_listener(
            LoadBalancerArn=lb_arn, Protocol="HTTPS", Port=_free_port(),
            DefaultActions=[{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "200"}}],
            MutualAuthentication={"Mode": "verify", "TrustStoreArn": store})["Listeners"][0]
        assert listener["MutualAuthentication"] == {
            "Mode": "verify", "TrustStoreArn": store, "IgnoreClientCertificateExpiry": False,
            "TrustStoreAssociationStatus": "active", "AdvertiseTrustStoreCaNames": "off"}
        l_arn = listener["ListenerArn"]

        modify = elbv2.modify_listener
        unknown = store[:-16] + "0123456789abcdef"
        assert _mtls_error(modify, ListenerArn=l_arn, MutualAuthentication={"Mode": "verify"}) == (
            "ValidationError", "Mutual Authentication mode verify requires a trust store arn")
        assert _mtls_error(modify, ListenerArn=l_arn,
                           MutualAuthentication={"Mode": "passthrough", "TrustStoreArn": store}) == (
            "ValidationError", "Mutual Authentication mode passthrough does not support trust store arn")
        unknown = store[:-16] + "0123456789abcdef"
        assert _mtls_error(modify, ListenerArn=l_arn,
                           MutualAuthentication={"Mode": "verify", "TrustStoreArn": unknown}) == (
            "TrustStoreNotFound", f"Trust store '{unknown}' not found")
        assert _mtls_error(elbv2.delete_trust_store, TrustStoreArn=store) == (
            "TrustStoreInUse", f"Trust store with ARN '{store}' is currently associated")
        assert elbv2.describe_trust_store_associations(TrustStoreArn=store)["TrustStoreAssociations"] == [
            {"ResourceArn": lb_arn}]
        assert _mtls_error(elbv2.describe_trust_store_associations, TrustStoreArn=unknown) == (
            "TrustStoreNotFound", f"Trust store ARN '{unknown}' not found")

        create = elbv2.create_listener
        listener_args = {"LoadBalancerArn": lb_arn, "Protocol": "HTTPS", "Port": _free_port(),
                         "DefaultActions": [{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "200"}}]}
        assert _mtls_error(create, **listener_args, MutualAuthentication={"Mode": "verify"}) == (
            "ValidationError", "Mutual Authentication mode verify requires a trust store arn")
        assert _mtls_error(create, **listener_args,
                           MutualAuthentication={"Mode": "passthrough", "TrustStoreArn": store}) == (
            "ValidationError", "Mutual Authentication mode passthrough does not support trust store arn")
        assert _mtls_error(create, **listener_args,
                           MutualAuthentication={"Mode": "verify", "TrustStoreArn": unknown}) == (
            "TrustStoreNotFound", f"Trust store '{unknown}' not found")
        assert _mtls_error(create, **listener_args,
                           MutualAuthentication={"Mode": "off", "TrustStoreArn": store}) == (
            "ValidationError", "Mutual Authentication mode off does not support trust store arn")
        http_args = {**listener_args, "Protocol": "HTTP"}
        assert _mtls_error(create, **http_args, MutualAuthentication={"Mode": "verify", "TrustStoreArn": store}) == (
            "ValidationError", "Mutual Authentication cannot be set for non secure listeners")
        assert _mtls_error(create, **http_args, MutualAuthentication={"Mode": "passthrough"}) == (
            "ValidationError", "Mutual Authentication cannot be set for non secure listeners")

        plain = create(**listener_args)["Listeners"][0]
        assert "MutualAuthentication" not in plain
        described = elbv2.describe_listeners(ListenerArns=[plain["ListenerArn"]])["Listeners"][0]
        assert described["MutualAuthentication"] == {"Mode": "off"}
        elbv2.delete_listener(ListenerArn=plain["ListenerArn"])

        moved = modify(ListenerArn=l_arn, MutualAuthentication={"Mode": "passthrough"})["Listeners"][0]
        assert moved["MutualAuthentication"] == {"Mode": "passthrough"}
        elbv2.delete_trust_store(TrustStoreArn=store)
        store = None
    finally:
        if listener:
            elbv2.delete_listener(ListenerArn=listener["ListenerArn"])
        elbv2.delete_load_balancer(LoadBalancerArn=lb_arn)
        if store:
            elbv2.delete_trust_store(TrustStoreArn=store)


def test_elbv2_trust_stores_stay_in_their_account_and_region(elbv2, s3):
    import boto3

    ca, _ = _mtls_cert("ca-scope", ca=True)
    bucket = _mtls_bucket(s3, {"ca.pem": _mtls_pem(ca)})
    name = f"ts-{_uuid_mod.uuid4().hex[:8]}"
    arn = elbv2.create_trust_store(Name=name, CaCertificatesBundleS3Bucket=bucket,
                                   CaCertificatesBundleS3Key="ca.pem")["TrustStores"][0]["TrustStoreArn"]
    west = boto3.client("elbv2", endpoint_url=_endpoint, aws_access_key_id="test",
                        aws_secret_access_key="test", region_name="us-west-2")
    other = boto3.client("elbv2", endpoint_url=_endpoint, aws_access_key_id="111122223333",
                         aws_secret_access_key="test", region_name="us-east-1")
    try:
        for client in (west, other):
            assert arn not in [t["TrustStoreArn"] for t in client.describe_trust_stores()["TrustStores"]]
            assert _mtls_error(client.describe_trust_stores, Names=[name])[0] == "TrustStoreNotFound"
    finally:
        elbv2.delete_trust_store(TrustStoreArn=arn)


def test_elbv2_reset_clears_trust_stores(elbv2, s3):
    ca, _ = _mtls_cert("ca-reset", ca=True)
    bucket = _mtls_bucket(s3, {"ca.pem": _mtls_pem(ca)})
    elbv2.create_trust_store(Name=f"ts-{_uuid_mod.uuid4().hex[:8]}", CaCertificatesBundleS3Bucket=bucket,
                             CaCertificatesBundleS3Key="ca.pem")
    _req.urlopen(_req.Request(f"{_endpoint}/_ministack/reset", data=b"", method="POST"))
    assert elbv2.describe_trust_stores()["TrustStores"] == []


def _mtls_serial(serial):
    digits = format(serial, "X")
    return digits.zfill(len(digits) + len(digits) % 2)


def test_elbv2_mtls_serial_number_keeps_whole_bytes():
    from ministack.services.alb import _mtls_serial_hex

    # AWS sent 09B4A783... and 0F048FDF... for 39-digit serials.
    assert _mtls_serial_hex(0x9B4A783C52F714E32DF774FF9475E1AFF97780A) == "09B4A783C52F714E32DF774FF9475E1AFF97780A"
    assert _mtls_serial_hex(0x2C86AFB36F1816D258295480479D565E37C20998) == "2C86AFB36F1816D258295480479D565E37C20998"
    assert _mtls_serial_hex(0x3A5B1) == "03A5B1"


def _mtls_expected_headers(cert):
    """The five verify headers for a certificate, in the encoding AWS sent."""
    from urllib.parse import quote

    return {
        "x-amzn-mtls-clientcert-serial-number": [_mtls_serial(cert.serial_number)],
        "x-amzn-mtls-clientcert-issuer": [cert.issuer.rfc4514_string()],
        "x-amzn-mtls-clientcert-subject": [cert.subject.rfc4514_string()],
        "x-amzn-mtls-clientcert-validity": [
            f"NotBefore={cert.not_valid_before_utc:%Y-%m-%dT%H:%M:%SZ};"
            f"NotAfter={cert.not_valid_after_utc:%Y-%m-%dT%H:%M:%SZ}"],
        "x-amzn-mtls-clientcert-leaf": [quote(_mtls_pem(cert), safe="+=/")],
    }


def _mtls_headers_received(received):
    return {k: v for k, v in received.items() if k.startswith("x-amzn-mtls-")}


def _mtls_call(port, pair=None, chain=(), headers=None, server_name="localhost"):
    """One HTTPS request to a verify listener. Returns (status line, headers the target got), ("closed", None) when
    the handshake finished and the server closed with no answer, or ("refused", reason) when the certificate was
    refused. With TLS 1.3 the client finishes its side first and learns of the refusal on its first read."""
    import socket
    import ssl
    import tempfile

    from cryptography.hazmat.primitives import serialization

    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    if pair:
        cert, key = pair
        with tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False) as fh:
            fh.write(_mtls_pem(cert, *chain) + key.private_bytes(
                serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption()).decode())
        ctx.load_cert_chain(fh.name)
        os.unlink(fh.name)
    raw = socket.create_connection((urlparse(_endpoint).hostname, port), timeout=10)
    try:
        tls = ctx.wrap_socket(raw, server_hostname=server_name)
    except (ssl.SSLError, ConnectionError) as e:
        raw.close()
        return "refused", repr(e)
    try:
        extra = "".join(f"{k}: {v}\r\n" for k, v in (headers or {}).items())
        tls.sendall(f"GET /mtls HTTP/1.1\r\nHost: {server_name}\r\nConnection: close\r\n{extra}\r\n".encode())
        data = b""
        while True:
            chunk = tls.recv(65536)
            if not chunk:
                break
            data += chunk
    except (ssl.SSLError, ConnectionError) as e:
        return "refused", repr(e)
    finally:
        tls.close()
    if not data:
        return "closed", None
    head, _, body = data.partition(b"\r\n\r\n")
    return head.split(b"\r\n")[0].decode(), json.loads(body)["headers"]


@pytest.fixture
def mtls_listener(elbv2, s3):
    """A load balancer whose HTTPS listener in verify mode forwards to an echo target. Call it with the bundle."""
    made = []

    def make(bundle_pem, ignore_expiry=False):
        server = _start_echo_server()
        bucket = _mtls_bucket(s3, {"ca.pem": bundle_pem})
        store = elbv2.create_trust_store(Name=f"ts-{_uuid_mod.uuid4().hex[:8]}", CaCertificatesBundleS3Bucket=bucket,
                                         CaCertificatesBundleS3Key="ca.pem")["TrustStores"][0]["TrustStoreArn"]
        lb_name = f"mtls-{_uuid_mod.uuid4().hex[:6]}"
        lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
        port = _free_port()
        verify_arn = elbv2.create_listener(
            LoadBalancerArn=lb_arn, Protocol="HTTPS", Port=port,
            DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
            MutualAuthentication={"Mode": "verify", "TrustStoreArn": store,
                                  "IgnoreClientCertificateExpiry": ignore_expiry})["Listeners"][0]["ListenerArn"]
        made.append((server, store, lb_arn, tg_arn, l_arn, verify_arn))
        return {"port": port, "listener": verify_arn, "store": store, "lb_name": lb_name}

    yield make
    for server, store, lb_arn, tg_arn, l_arn, verify_arn in made:
        elbv2.delete_listener(ListenerArn=verify_arn)
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        elbv2.delete_trust_store(TrustStoreArn=store)
        _stop_server(server)


def test_elbv2_mtls_verify_forwards_a_trusted_certificate_in_the_five_headers(mtls_listener):
    ca = _mtls_cert("ca-trusted", ca=True)
    client = _mtls_cert("client-a", issuer=ca)
    listener = mtls_listener(_mtls_pem(ca[0]))
    status, received = _mtls_call(listener["port"], client)
    assert status == "HTTP/1.1 200 OK"
    assert _mtls_headers_received(received) == _mtls_expected_headers(client[0])


def test_elbv2_mtls_verify_refuses_another_authoritys_certificate(mtls_listener):
    ca = _mtls_cert("ca-trusted", ca=True)
    stranger = _mtls_cert("client-b", issuer=_mtls_cert("ca-other", ca=True))
    listener = mtls_listener(_mtls_pem(ca[0]))
    assert _mtls_call(listener["port"], stranger)[0] == "refused"


def test_elbv2_mtls_verify_closes_a_caller_with_no_certificate_without_answering(mtls_listener):
    ca = _mtls_cert("ca-trusted", ca=True)
    listener = mtls_listener(_mtls_pem(ca[0]))
    assert _mtls_call(listener["port"]) == ("closed", None)


def test_elbv2_mtls_verify_refuses_an_expired_certificate_unless_expiry_is_ignored(elbv2, mtls_listener):
    ca = _mtls_cert("ca-trusted", ca=True)
    expired = _mtls_cert("client-old", issuer=ca, expired=True)
    listener = mtls_listener(_mtls_pem(ca[0]))
    assert _mtls_call(listener["port"], expired)[0] == "refused"
    elbv2.modify_listener(ListenerArn=listener["listener"], MutualAuthentication={
        "Mode": "verify", "TrustStoreArn": listener["store"], "IgnoreClientCertificateExpiry": True})
    status, received = _mtls_call(listener["port"], expired)
    assert status == "HTTP/1.1 200 OK"
    assert _mtls_headers_received(received) == _mtls_expected_headers(expired[0])


def test_elbv2_mtls_mode_off_opens_no_socket_and_adds_no_header(elbv2):
    import socket

    server = _start_echo_server()
    lb_name = f"mtls-off-{_uuid_mod.uuid4().hex[:6]}"
    lb_arn, tg_arn, l_arn = _alb_http_target_setup(elbv2, lb_name, "127.0.0.1", server.server_address[1])
    port = _free_port()
    off_arn = elbv2.create_listener(LoadBalancerArn=lb_arn, Protocol="HTTPS", Port=port,
                                    DefaultActions=[{"Type": "forward", "TargetGroupArn": tg_arn}],
                                    MutualAuthentication={"Mode": "off"})["Listeners"][0]["ListenerArn"]
    try:
        with pytest.raises(ConnectionRefusedError):
            socket.create_connection((urlparse(_endpoint).hostname, port), timeout=5).close()
        received = json.loads(_req.urlopen(f"{_endpoint}/_alb/{lb_name}/").read())["headers"]
        assert _mtls_headers_received(received) == {}
    finally:
        elbv2.delete_listener(ListenerArn=off_arn)
        _alb_http_target_teardown(elbv2, lb_arn, tg_arn, l_arn)
        _stop_server(server)


def test_elbv2_mtls_verify_replaces_forged_headers_with_the_real_ones(mtls_listener):
    ca = _mtls_cert("ca-trusted", ca=True)
    client = _mtls_cert("client-a", issuer=ca)
    listener = mtls_listener(_mtls_pem(ca[0]))
    status, received = _mtls_call(listener["port"], client, headers={
        "X-Amzn-Mtls-Clientcert-Leaf": "forged-leaf", "X-Amzn-Mtls-Clientcert": "forged-chain",
        "X-Amzn-Mtls-Clientcert-Subject": "CN=forged", "X-Amzn-Mtls-Clientcert-Serial-Number": "00FORGED"})
    assert status == "HTTP/1.1 200 OK"
    assert _mtls_headers_received(received) == _mtls_expected_headers(client[0])


def _step_shaped_chain():
    """root -> intermediate -> 24-hour ECDSA P-256 client certificate with a spiffe:// name: what step-ca issues."""
    root = _mtls_cert("Capture Root CA", ca=True, ec=True, days=3650)
    intermediate = _mtls_cert("Capture Intermediate CA", issuer=root, ca=True, ec=True, days=3650)
    leaf = _mtls_cert("client-a", issuer=intermediate, ec=True, days=1, san_uri="spiffe://capture.test/client-a")
    return root, intermediate, leaf


def test_elbv2_mtls_verify_step_chain_carries_identity_and_hash_in_the_leaf(mtls_listener):
    import hashlib
    from urllib.parse import unquote

    from cryptography import x509
    from cryptography.hazmat.primitives.serialization import Encoding

    root, intermediate, leaf = _step_shaped_chain()
    listener = mtls_listener(_mtls_pem(root[0]))
    status, received = _mtls_call(listener["port"], leaf, chain=(intermediate[0],))
    assert status == "HTTP/1.1 200 OK"
    assert _mtls_headers_received(received) == _mtls_expected_headers(leaf[0])
    forwarded = x509.load_pem_x509_certificate(unquote(received["x-amzn-mtls-clientcert-leaf"][0]).encode())
    names = forwarded.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert names.get_values_for_type(x509.UniformResourceIdentifier) == ["spiffe://capture.test/client-a"]
    assert (hashlib.sha256(forwarded.public_bytes(Encoding.DER)).hexdigest()
            == hashlib.sha256(leaf[0].public_bytes(Encoding.DER)).hexdigest())


def test_elbv2_mtls_verify_refuses_a_leaf_without_its_intermediate(mtls_listener):
    root, _intermediate, leaf = _step_shaped_chain()
    listener = mtls_listener(_mtls_pem(root[0]))
    assert _mtls_call(listener["port"], leaf)[0] == "refused"


def test_elbv2_mtls_verify_accepts_a_lone_leaf_when_the_store_holds_its_intermediate(mtls_listener):
    root, intermediate, leaf = _step_shaped_chain()
    listener = mtls_listener(_mtls_pem(root[0], intermediate[0]))
    status, received = _mtls_call(listener["port"], leaf)
    assert status == "HTTP/1.1 200 OK"
    assert _mtls_headers_received(received) == _mtls_expected_headers(leaf[0])
