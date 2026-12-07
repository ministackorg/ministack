import http.client
import os
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

import pytest
from botocore.exceptions import ClientError
from conftest import make_client

_endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
_NO_GATEWAY = "You are not authorized to perform this operation on the specified gateway, or it does not exist."


def _code(exc):
    return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]


def _get(host, path="/"):
    url = urlparse(_endpoint)
    conn = http.client.HTTPConnection(url.hostname, url.port or 4566, timeout=10)
    conn.request("GET", path, headers={"Host": host})
    resp = conn.getresponse()
    return resp.status, resp.read()


@pytest.fixture
def subnets(ec2):
    vpc = ec2.create_vpc(CidrBlock="10.84.0.0/16")["Vpc"]["VpcId"]
    zones = [z["ZoneName"] for z in ec2.describe_availability_zones()["AvailabilityZones"]][:2]
    return [ec2.create_subnet(VpcId=vpc, CidrBlock=f"10.84.{i}.0/24", AvailabilityZone=z)["Subnet"]["SubnetId"]
            for i, z in enumerate(zones)]


def _rule_for_host(elbv2, host):
    for lb in elbv2.describe_load_balancers()["LoadBalancers"]:
        for listener in elbv2.describe_listeners(LoadBalancerArn=lb["LoadBalancerArn"])["Listeners"]:
            for rule in elbv2.describe_rules(ListenerArn=listener["ListenerArn"])["Rules"]:
                if any(host in c.get("Values", []) for c in rule["Conditions"]):
                    return lb, rule
    return None


def _shared(subnets, **extra):
    return {"hostSharedAlb": {"networkConfiguration": {"subnets": subnets}, **extra}}


def _create(ecs, subnets, name=None, **kw):
    name = name or f"gw{uuid.uuid4().hex[:8]}"
    return ecs.create_gateway(name=name, infrastructureRoleArn="arn:aws:iam::000000000000:role/infra",
                              configuration=_shared(subnets), **kw)


def test_gateway_lifecycle(ecs, subnets):
    one = ecs.create_gateway(name="gwone", infrastructureRoleArn="arn:aws:iam::000000000000:role/infra",
                             configuration=_shared(subnets), tags=[{"key": "team", "value": "x"}], clientToken="tok-1")
    assert one["status"] == "ACTIVE" and ":gateway/gwone/" in one["gatewayArn"]
    again = ecs.create_gateway(name="gwone", infrastructureRoleArn="arn:aws:iam::000000000000:role/infra",
                               configuration=_shared(subnets), clientToken="tok-1")
    assert again["gatewayArn"] == one["gatewayArn"]
    with pytest.raises(ClientError) as e:
        ecs.create_gateway(name="gwone", infrastructureRoleArn="arn:aws:iam::000000000000:role/infra",
                           configuration=_shared(subnets), clientToken="tok-2")
    assert _code(e) == ("InvalidParameterException",
                        "The provided clientToken is not idempotent with a previous request. "
                        f"A gateway with name gwone already exists. Resource: {one['gatewayArn']}")

    gw = ecs.describe_gateway(gateway="gwone")["gateway"]
    alb = gw["configuration"]["hostSharedAlb"]
    assert gw["deletionProtection"] is True and gw["accessType"] == "PUBLIC" and gw["propagateTags"] == "GATEWAY"
    assert alb["networkConfiguration"] == {"subnets": subnets, "ipAddressType": "ipv4"}
    assert (alb["scheme"], alb["port"], alb["protocol"], alb["maxAlbCount"], alb["currentAlbCount"], alb["httpDesync"]) == \
        ("internet-facing", 443, "HTTPS", 10, 0, "defensive")
    assert gw["tags"] == [{"key": "team", "value": "x"}]
    assert ecs.list_tags_for_resource(resourceArn=one["gatewayArn"])["tags"] == [{"key": "team", "value": "x"}]
    assert ecs.describe_gateway(gateway=one["gatewayArn"])["gateway"]["name"] == "gwone"

    upd = ecs.update_gateway(gateway="gwone", infrastructureRoleArn="arn:aws:iam::000000000000:role/infra",
                             propagateTags="NONE", configuration={"hostSharedAlb": {"httpDesync": "strictest"}})
    assert upd["status"] == "UPDATE_IN_PROGRESS"
    gw = ecs.describe_gateway(gateway="gwone")["gateway"]
    assert gw["status"] == "UPDATE_COMPLETE" and gw["propagateTags"] == "NONE"
    assert gw["configuration"]["hostSharedAlb"]["httpDesync"] == "strictest"
    ecs.update_gateway(gateway="gwone", infrastructureRoleArn="arn:aws:iam::000000000000:role/infra",
                       configuration={"hostSharedAlb": {"networkConfiguration": {"inboundSecurityGroup": "sg-1"}}})
    gw = ecs.describe_gateway(gateway="gwone")["gateway"]
    assert gw["configuration"]["hostSharedAlb"]["httpDesync"] == "defensive" and gw["propagateTags"] == "GATEWAY"
    assert gw["configuration"]["hostSharedAlb"]["networkConfiguration"]["inboundSecurityGroup"] == "sg-1"

    with pytest.raises(ClientError) as e:
        ecs.delete_gateway(gateway="gwone")
    assert _code(e) == ("ClientException", "Gateway has deletion protection enabled. Disable it before deleting.")
    ecs.update_gateway(gateway="gwone", infrastructureRoleArn="arn:aws:iam::000000000000:role/infra",
                       deletionProtection=False, configuration={"hostSharedAlb": {"maxAlbCount": 3}})
    assert ecs.delete_gateway(gateway=one["gatewayArn"])["status"] == "DELETED"
    with pytest.raises(ClientError) as e:
        ecs.describe_gateway(gateway=one["gatewayArn"])
    assert _code(e) == ("ClientException", "No gateway found with name gwone for account 000000000000")
    with pytest.raises(ClientError) as e:
        ecs.delete_gateway(gateway=one["gatewayArn"])
    assert _code(e) == ("GatewayNotFoundException", f"Gateway not found: {one['gatewayArn']}")
    with pytest.raises(ClientError) as e:
        ecs.describe_gateway(gateway="gwone")
    assert _code(e) == ("AccessDeniedException", _NO_GATEWAY)
    assert ecs.list_gateways(names=["gwone"])["gateways"] == []


def test_gateway_validation(ecs, ec2, subnets):
    role = "arn:aws:iam::000000000000:role/infra"
    zone = ec2.describe_subnets(SubnetIds=subnets[:1])["Subnets"][0]["AvailabilityZone"]
    cases = [
        ({"name": "gwv", "configuration": {}}, ("InvalidParameterException",
         "configuration.hostSharedAlb is required; HOST_SHARED_ALB is the only supported configuration type")),
        ({"name": "bad name!", "configuration": _shared(subnets)}, ("InvalidParameterException",
         "gatewayName must start with a letter and contain only alphanumeric characters, hyphens, and underscores")),
        ({"name": "g" * 256, "configuration": _shared(subnets)}, ("InvalidParameterException",
         "gatewayName must not exceed 255 characters")),
        ({"name": "gwv", "configuration": _shared(subnets, protocol="HTTP", port=443)}, ("InvalidParameterException",
         "Only HTTPS on port 443 is currently supported, got protocol 'HTTP', port 443")),
        ({"name": "gwv", "configuration": _shared(subnets, protocol="HTTPS", port=80)}, ("InvalidParameterException",
         "Only HTTPS on port 443 is currently supported, got protocol 'HTTPS', port 80")),
        ({"name": "gwv", "configuration": _shared(subnets[:1])}, ("InvalidParameterException",
         "At least two subnets in two different Availability Zones must be specified, but the provided subnets are in only one: "
         f"'{zone}'")),
        ({"name": "gwv", "configuration": _shared(subnets), "tags": [{"key": f"k{i}", "value": "v"} for i in range(51)]},
         ("InvalidParameterException", "Number of tags must be less than or equal to 49, but 51 were provided")),
    ]
    raw = make_client("ecs", {"parameter_validation": False})
    for kwargs, expected in cases:
        with pytest.raises(ClientError) as e:
            raw.create_gateway(infrastructureRoleArn=role, **kwargs)
        assert _code(e) == expected, kwargs

    gw = _create(ecs, subnets)["gatewayArn"]
    for kwargs, expected in [
        ({}, ("InvalidParameterException", "infrastructureRoleArn is required and cannot be blank")),
        ({"infrastructureRoleArn": role}, ("InvalidParameterException", "configuration is required")),
        ({"infrastructureRoleArn": role, "configuration": {"hostSharedAlb": {"maxAlbCount": 0}}},
         ("InvalidParameterException", "maxAlbCount must be at least 1, got 0")),
        ({"infrastructureRoleArn": role, "configuration": {"hostSharedAlb": {"httpDesync": "nope"}}},
         ("InvalidParameterException", "Invalid httpDesync 'nope'. Valid values are: [monitor, defensive, strictest]")),
    ]:
        with pytest.raises(ClientError) as e:
            raw.update_gateway(gateway=gw, **kwargs)
        assert _code(e) == expected, kwargs
    with pytest.raises(ClientError) as e:
        ecs.update_gateway(gateway="nope-gw", infrastructureRoleArn=role, configuration={"hostSharedAlb": {}})
    assert _code(e) == ("AccessDeniedException", _NO_GATEWAY)

    for kwargs, expected in [
        ({"names": [f"n{i}" for i in range(11)]}, ("InvalidParameterException", "Names filter exceeds maximum length of 10")),
        ({"maxResults": 101}, ("ClientException", "maxResults must be between 1 and 100")),
        ({"status": ["NOPE"]}, ("ClientException", "Invalid status filter value: NOPE")),
        ({"nextToken": "nope"}, ("ClientException", "Invalid nextToken")),
    ]:
        with pytest.raises(ClientError) as e:
            ecs.list_gateways(**kwargs)
        assert _code(e) == expected, kwargs
    with pytest.raises(ClientError) as e:
        ecs.describe_gateway_resources(gateway=gw, nextToken="nope")
    assert _code(e) == ("InvalidParameterException", "Invalid nextToken")
    with pytest.raises(ClientError) as e:
        ecs.describe_gateway_route(gatewayRouteArn="nope")
    assert _code(e) == ("InvalidParameterException", "The gateway route ARN is invalid")
    with pytest.raises(ClientError) as e:
        ecs.describe_gateway_route(gatewayRouteArn=gw.replace(":gateway/", ":gateway-route/") + "/00000000-0000-0000-0000-000000000000")
    assert _code(e) == ("ResourceNotFoundException", "Gateway route not found.")

    _create(ecs, subnets)
    first = ecs.list_gateways(maxResults=1)
    assert len(first["gateways"]) == 1 and first["nextToken"]
    second = ecs.list_gateways(maxResults=1, nextToken=first["nextToken"])["gateways"]
    assert second and second[0]["gatewayArn"] != first["gateways"][0]["gatewayArn"]


def test_gateway_route_serves_traffic(ecs, ec2, elbv2, subnets):
    cluster = f"gwc{uuid.uuid4().hex[:6]}"
    cluster_arn = ecs.create_cluster(clusterName=cluster)["cluster"]["clusterArn"]
    gw = _create(ecs, subnets, deletionProtection=False)["gatewayArn"]
    ecs.register_task_definition(family=cluster, requiresCompatibilities=["FARGATE"], networkMode="awsvpc", cpu="256",
                                 memory="512", containerDefinitions=[{"name": "web", "image": "nginx", "essential": True,
                                 "portMappings": [{"name": "web", "containerPort": 80, "protocol": "tcp"}]}])
    net = {"awsvpcConfiguration": {"subnets": subnets, "assignPublicIp": "ENABLED"}}

    with pytest.raises(ClientError) as e:
        ecs.create_service(cluster=cluster, serviceName="web", taskDefinition=cluster, desiredCount=0,
                           networkConfiguration=net, gatewayConnectors=[{"portName": "web"}])
    assert _code(e) == ("InvalidParameterException",
                        f"gatewayConnectors were specified but no gateways are associated with cluster {cluster_arn}")
    with pytest.raises(ClientError) as e:
        ecs.associate_gateway_with_cluster(gateway=gw, cluster="nope-cluster")
    assert _code(e) == ("ClusterNotFoundException", "Cluster not found.")
    assoc = ecs.associate_gateway_with_cluster(gateway=gw, cluster=cluster)
    assert assoc == {**assoc, "gatewayArn": gw, "clusterArn": cluster_arn, "status": "ACTIVE"}
    assert ecs.associate_gateway_with_cluster(gateway=gw, cluster=cluster)["status"] == "ACTIVE"
    assert len(ecs.list_gateway_cluster_associations(cluster=cluster)["gatewayClusterAssociations"]) == 1
    assert ecs.list_gateway_cluster_associations(cluster="nope-cluster")["gatewayClusterAssociations"] == []

    with pytest.raises(ClientError) as e:
        ecs.create_service(cluster=cluster, serviceName="web", taskDefinition=cluster, desiredCount=0,
                           networkConfiguration=net, gatewayConnectors=[{"portName": "nope"}])
    assert _code(e) == ("InvalidParameterException", "portName 'nope' not found in task definition portMappings")
    svc = ecs.create_service(cluster=cluster, serviceName="web", taskDefinition=cluster, desiredCount=0,
                             networkConfiguration=net, gatewayConnectors=[{"portName": "web"}])["service"]
    assert "gatewayConnectors" not in svc

    routes = ecs.list_gateway_routes(gateway=gw)["gatewayRoutes"]
    assert len(routes) == 1
    route = routes[0]
    assert route["serviceArn"] == svc["serviceArn"] and route["serviceContainerPortName"] == "web"
    assert route["status"] == "ACTIVE" and route["clusterArn"] == cluster_arn
    assert route["gatewayRouteArn"].startswith(gw.replace(":gateway/", ":gateway-route/") + "/")
    assert ecs.list_gateway_routes(cluster=cluster, service="web", serviceContainerPortName="web")["gatewayRoutes"] == routes
    detail = ecs.describe_gateway_route(gatewayRouteArn=route["gatewayRouteArn"])["gatewayRoute"]
    host = urlparse(detail["serviceUrl"]).hostname
    assert host.startswith("we-") and host.endswith(".ecs.us-east-1.on.aws")
    resources = ecs.describe_gateway_resources(gateway=gw)["gatewayResources"]["resources"]["hostSharedAlb"]
    assert resources[0]["gatewayRouteArns"] == [route["gatewayRouteArn"]]
    assert ecs.describe_gateway(gateway=gw)["gateway"]["configuration"]["hostSharedAlb"]["currentAlbCount"] == 1

    lb_arn = detail["resources"]["hostSharedAlb"][0]["loadBalancerArn"]
    lb = elbv2.describe_load_balancers(LoadBalancerArns=[lb_arn])["LoadBalancers"][0]
    assert lb["LoadBalancerName"].startswith("ecs-gateway-alb-") and len(lb["LoadBalancerName"]) == 32
    tags = elbv2.describe_tags(ResourceArns=[lb_arn])["TagDescriptions"][0]["Tags"]
    assert {"Key": "aws:ecs:gateway-arn", "Value": gw} in tags and {"Key": "AmazonECSManaged", "Value": "true"} in tags
    rules = elbv2.describe_rules(ListenerArn=detail["resources"]["hostSharedAlb"][0]["listenerArn"])["Rules"]
    rule = next(r for r in rules if r["RuleArn"] == detail["resources"]["hostSharedAlb"][0]["listenerRuleArn"])
    assert rule["Priority"] == "44990" and rule["Conditions"][0]["Values"] == [host]
    tg_arn = rule["Actions"][0]["TargetGroupArn"]

    status, body = _get(host)
    assert status == 503
    status, body = _get(lb["DNSName"])
    assert (status, body) == (404, b"Not Found")

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"from-task")

        def log_message(self, *a):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        elbv2.register_targets(TargetGroupArn=tg_arn, Targets=[{"Id": "127.0.0.1", "Port": server.server_address[1]}])
        assert _get(host) == (200, b"from-task")
    finally:
        server.shutdown()

    with pytest.raises(ClientError) as e:
        ecs.delete_gateway(gateway=gw)
    assert _code(e) == ("ClientException", "Cannot delete gateway with active cluster associations. Disassociate all clusters first.")
    assert ecs.disassociate_gateway_from_cluster(gateway=gw, cluster=cluster)["status"] == "DISASSOCIATING"
    assert ecs.list_gateway_routes(gateway=gw)["gatewayRoutes"] == []
    assert ecs.describe_gateway_resources(gateway=gw)["gatewayResources"]["resources"]["hostSharedAlb"] == []
    assert ecs.disassociate_gateway_from_cluster(gateway=gw, cluster=cluster)["status"] == "INACTIVE"
    with pytest.raises(ClientError):
        elbv2.describe_load_balancers(LoadBalancerArns=[lb_arn])
    assert ecs.delete_gateway(gateway=gw)["status"] == "DELETED"


def test_express_gateway_service(ecs, elbv2, subnets):
    cluster = f"exc{uuid.uuid4().hex[:6]}"
    cluster_arn = ecs.create_cluster(clusterName=cluster)["cluster"]["clusterArn"]
    arn = f"arn:aws:ecs:us-east-1:000000000000:service/{cluster}/ex"
    role = "arn:aws:iam::000000000000:role/infra"
    with pytest.raises(ClientError) as e:
        make_client("ecs", {"parameter_validation": False}).create_express_gateway_service(
            infrastructureRoleArn=role, primaryContainer={})
    assert _code(e) == ("InvalidParameterException", "PrimaryContainer Image must be provided.")
    with pytest.raises(ClientError) as e:
        ecs.create_express_gateway_service(infrastructureRoleArn=role, serviceName="ex", cluster="nope-cluster",
                                           primaryContainer={"image": "nginx"})
    assert _code(e) == ("ClusterNotFoundException", "Cluster not found.")
    with pytest.raises(ClientError) as e:
        ecs.create_express_gateway_service(infrastructureRoleArn=role, serviceName="ex", cluster=cluster,
                                           primaryContainer={"image": "nginx"}, cpu="3")
    assert _code(e) == ("InvalidParameterException", "Invalid vCPU 0.0029296875")
    with pytest.raises(ClientError) as e:
        ecs.describe_express_gateway_service(serviceArn="nope")
    assert _code(e) == ("InvalidParameterException", "ServiceArn is not valid: ARNs must start with 'arn:': nope")
    with pytest.raises(ClientError) as e:
        ecs.describe_express_gateway_service(serviceArn=arn)
    assert _code(e) == ("ResourceNotFoundException", "Service not found")
    with pytest.raises(ClientError) as e:
        ecs.update_express_gateway_service(serviceArn=arn, cpu="512")
    assert _code(e) == ("InvalidParameterException", f"Resource not found: {arn}")
    with pytest.raises(ClientError) as e:
        ecs.delete_express_gateway_service(serviceArn=arn)
    assert _code(e) == ("ServiceNotFoundException", "Service not found")

    created = ecs.create_express_gateway_service(
        infrastructureRoleArn=role, executionRoleArn="arn:aws:iam::000000000000:role/exec", serviceName="ex",
        cluster=cluster, primaryContainer={"image": "nginx", "containerPort": 80, "environment": [{"name": "A", "value": "1"}]},
        networkConfiguration={"subnets": subnets}, scalingTarget={"minTaskCount": 1, "maxTaskCount": 2,
        "autoScalingMetric": "AVERAGE_CPU", "autoScalingTargetValue": 60}, tags=[{"key": "k", "value": "v"}])["service"]
    assert created["serviceArn"] == arn and created["cluster"] == cluster_arn and created["status"] == {"statusCode": "ACTIVE"}
    cfg = created["activeConfigurations"][0]
    assert (cfg["cpu"], cfg["memory"], cfg["cpuArchitecture"], cfg["healthCheckPath"]) == ("256", "512", "X86_64", "/")
    assert "taskDefinitionArn" not in cfg and created["tags"] == [{"key": "k", "value": "v"}]
    assert cfg["primaryContainer"]["awsLogsConfiguration"]["logGroup"].startswith(f"/aws/ecs/{cluster}/ex-")
    endpoint = cfg["ingressPaths"][0]["endpoint"]
    assert cfg["ingressPaths"][0]["accessType"] == "PUBLIC" and endpoint.startswith("https://ex-")
    with pytest.raises(ClientError) as e:
        ecs.create_express_gateway_service(infrastructureRoleArn=role, serviceName="ex", cluster=cluster,
                                           primaryContainer={"image": "nginx"})
    assert _code(e) == ("InvalidParameterException", "Creation of service was not idempotent.")

    described = ecs.describe_express_gateway_service(serviceArn=arn, include=["TAGS"])["service"]
    assert described["activeConfigurations"][0]["taskDefinitionArn"].endswith(f"task-definition/{cluster}-ex:1")
    assert described["tags"] == [{"key": "k", "value": "v"}]
    assert "tags" not in ecs.describe_express_gateway_service(serviceArn=arn)["service"]
    assert ecs.describe_services(cluster=cluster, services=[arn])["services"][0]["status"] == "ACTIVE"
    lb, rule = _rule_for_host(elbv2, urlparse(endpoint).hostname)
    assert lb["LoadBalancerName"].startswith("ecs-express-gateway-alb-") and rule["Priority"] == "44990"

    updated = ecs.update_express_gateway_service(
        serviceArn=arn, primaryContainer={"image": "nginx", "containerPort": 80, "environment": [{"name": "A", "value": "2"}]})["service"]
    assert updated["targetConfiguration"]["primaryContainer"]["environment"] == [{"name": "A", "value": "2"}]
    assert updated["targetConfiguration"]["primaryContainer"]["awsLogsConfiguration"] == cfg["primaryContainer"]["awsLogsConfiguration"]
    described = ecs.describe_express_gateway_service(serviceArn=arn)["service"]
    assert described["activeConfigurations"][0]["taskDefinitionArn"].endswith(f"task-definition/{cluster}-ex:2")

    deleted = ecs.delete_express_gateway_service(serviceArn=arn)["service"]
    assert deleted == {**deleted, "cluster": cluster, "status": {}, "activeConfigurations": [{"primaryContainer": {}}]}
    assert ecs.describe_express_gateway_service(serviceArn=arn)["service"]["status"] == {"statusCode": "DRAINING"}
    for call in (lambda: ecs.delete_express_gateway_service(serviceArn=arn),
                 lambda: ecs.update_express_gateway_service(serviceArn=arn, cpu="512")):
        with pytest.raises(ClientError) as e:
            call()
        assert _code(e) == ("InvalidParameterException", f"Resource not found: {arn}")
    assert _rule_for_host(elbv2, urlparse(endpoint).hostname) is None
    assert lb["LoadBalancerArn"] not in [l["LoadBalancerArn"] for l in elbv2.describe_load_balancers()["LoadBalancers"]]
