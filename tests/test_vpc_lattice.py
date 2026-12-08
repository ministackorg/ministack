import re
import uuid

import pytest
from botocore.exceptions import ClientError

_POLICY = ('{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",'
           '"Action":"vpc-lattice-svcs:Invoke","Resource":"*"}]}')


def _err(exc):
    e = exc.value.response
    return e["ResponseMetadata"]["HTTPStatusCode"], e["Error"]["Code"], e["Error"]["Message"]


def _name():
    return f"sn-test-{uuid.uuid4().hex[:8]}"


def test_service_network_lifecycle(vpclattice):
    name = _name()
    created = vpclattice.create_service_network(name=name, authType="AWS_IAM", tags={"sim2real": "x"})
    assert re.fullmatch(r"sn-[0-9a-z]{17}", created["id"])
    assert re.fullmatch(r"arn:aws:vpc-lattice:[a-z0-9-]+:[0-9]{12}:servicenetwork/sn-[0-9a-z]{17}", created["arn"])
    assert created["sharingConfig"] == {"enabled": True} and created["authType"] == "AWS_IAM"
    sid = created["id"]

    got = vpclattice.get_service_network(serviceNetworkIdentifier=sid)
    assert (got["numberOfAssociatedServices"], got["numberOfAssociatedVPCs"]) == (0, 0)
    assert got["sharingConfig"] == {"enabled": True} and got["createdAt"] and got["lastUpdatedAt"]
    assert vpclattice.get_service_network(serviceNetworkIdentifier=created["arn"])["id"] == sid

    with pytest.raises(ClientError) as e:
        vpclattice.create_service_network(name=name, authType="AWS_IAM")
    assert _err(e) == (409, "ConflictException",
                       f"Resource with name {name} already exists in account 000000000000.")
    assert e.value.response.get("resourceType") == "SERVICE_NETWORK" and "resourceId" not in e.value.response

    bad = "sim2real-probe-LAT-BAD"
    with pytest.raises(ClientError) as e:
        vpclattice.create_service_network(name=bad, authType="NONE")
    assert _err(e) == (400, "ValidationException",
                       f"1 validation error detected: Value '{bad}' at 'name' failed to satisfy constraint: Member must "
                       "satisfy regular expression pattern: (?![-])(?!.*[-]$)(?!.*[-]{2})[a-z0-9-]+")
    assert e.value.response["reason"] == "fieldValidationFailed"
    assert e.value.response["fieldList"][0]["name"] == "name"

    missing = "sn-0123456789abcdef0"
    with pytest.raises(ClientError) as e:
        vpclattice.get_service_network(serviceNetworkIdentifier=missing)
    assert _err(e) == (404, "ResourceNotFoundException", f"ServiceNetwork {missing} cannot be found.")
    assert e.value.response["resourceId"] == missing and e.value.response["resourceType"] == "SERVICE_NETWORK"

    updated = vpclattice.update_service_network(serviceNetworkIdentifier=sid, authType="NONE")
    assert {k: updated[k] for k in ("id", "name", "authType")} == {"id": sid, "name": name, "authType": "NONE"}
    assert "sharingConfig" not in updated

    vpclattice.tag_resource(resourceArn=created["arn"], tags={"env": "probe-test"})
    assert vpclattice.list_tags_for_resource(resourceArn=created["arn"])["tags"] == {"env": "probe-test", "sim2real": "x"}
    vpclattice.untag_resource(resourceArn=created["arn"], tagKeys=["env"])
    assert vpclattice.list_tags_for_resource(resourceArn=created["arn"])["tags"] == {"sim2real": "x"}
    with pytest.raises(ClientError) as e:
        vpclattice.list_tags_for_resource(resourceArn=created["arn"].replace(sid, missing))
    assert _err(e) == (404, "NotFoundException", "Resource was not found")

    assert any(i["id"] == sid for i in vpclattice.list_service_networks()["items"])
    vpclattice.delete_service_network(serviceNetworkIdentifier=sid)
    with pytest.raises(ClientError) as e:
        vpclattice.get_service_network(serviceNetworkIdentifier=sid)
    assert _err(e) == (404, "ResourceNotFoundException", f"ServiceNetwork {sid} cannot be found.")


def test_default_auth_type_and_pagination(vpclattice):
    ids = [vpclattice.create_service_network(name=_name())["id"] for _ in range(3)]
    assert vpclattice.get_service_network(serviceNetworkIdentifier=ids[0])["authType"] == "NONE"
    seen, token = [], None
    while True:
        page = vpclattice.list_service_networks(maxResults=1, **({"nextToken": token} if token else {}))
        assert len(page["items"]) <= 1
        seen += [i["id"] for i in page["items"]]
        token = page.get("nextToken")
        if not token:
            break
    assert set(ids) <= set(seen)
    for i in ids:
        vpclattice.delete_service_network(serviceNetworkIdentifier=i)


def test_auth_policy(vpclattice):
    iam = vpclattice.create_service_network(name=_name(), authType="AWS_IAM")["id"]
    none = vpclattice.create_service_network(name=_name(), authType="NONE")["id"]
    got = vpclattice.get_auth_policy(resourceIdentifier=iam)
    assert "policy" not in got and "state" not in got

    assert vpclattice.put_auth_policy(resourceIdentifier=iam, policy=_POLICY)["state"] == "Active"
    got = vpclattice.get_auth_policy(resourceIdentifier=iam)
    assert (got["policy"], got["state"]) == (_POLICY, "Active") and got["createdAt"] and got["lastUpdatedAt"]
    assert vpclattice.put_auth_policy(resourceIdentifier=none, policy=_POLICY)["state"] == "Inactive"

    vpclattice.update_service_network(serviceNetworkIdentifier=none, authType="AWS_IAM")
    assert vpclattice.get_auth_policy(resourceIdentifier=none)["state"] == "Active"

    missing = "sn-0123456789abcdef0"
    with pytest.raises(ClientError) as e:
        vpclattice.put_auth_policy(resourceIdentifier=missing, policy='{"Version":"2012-10-17","Statement":[]}')
    assert _err(e) == (404, "ResourceNotFoundException", f"ServiceNetwork {missing} cannot be found.")
    with pytest.raises(ClientError) as e:
        vpclattice.put_auth_policy(resourceIdentifier=iam, policy="{not valid json")
    assert _err(e) == (400, "ValidationException", "Not a valid policy")
    assert e.value.response["fieldList"] == [{"message": "Not a valid policy", "name": "policy"}]
    assert vpclattice.get_auth_policy(resourceIdentifier=iam)["policy"] == _POLICY

    vpclattice.delete_auth_policy(resourceIdentifier=iam)
    assert "policy" not in vpclattice.get_auth_policy(resourceIdentifier=iam)
    for sid in (iam, none):
        vpclattice.delete_service_network(serviceNetworkIdentifier=sid)


def test_vpc_association(vpclattice, ec2):
    sn = vpclattice.create_service_network(name=_name())
    vpc = ec2.create_vpc(CidrBlock="10.91.0.0/16")["Vpc"]["VpcId"]
    created = vpclattice.create_service_network_vpc_association(serviceNetworkIdentifier=sn["id"], vpcIdentifier=vpc,
                                                                tags={"k": "v"})
    assert re.fullmatch(r"snva-[0-9a-z]{17}", created["id"]) and created["createdBy"] == "000000000000"
    aid = created["id"]
    got = vpclattice.get_service_network_vpc_association(serviceNetworkVpcAssociationIdentifier=aid)
    assert got["status"] == "ACTIVE" and got["vpcId"] == vpc and got["serviceNetworkArn"] == sn["arn"]
    assert vpclattice.get_service_network(serviceNetworkIdentifier=sn["id"])["numberOfAssociatedVPCs"] == 1
    listed = vpclattice.list_service_network_vpc_associations(vpcIdentifier=vpc)["items"]
    assert [i["id"] for i in listed] == [aid]
    assert vpclattice.list_tags_for_resource(resourceArn=created["arn"])["tags"] == {"k": "v"}

    assert vpclattice.delete_service_network_vpc_association(serviceNetworkVpcAssociationIdentifier=aid)["status"] == "DELETE_IN_PROGRESS"
    with pytest.raises(ClientError) as e:
        vpclattice.get_service_network_vpc_association(serviceNetworkVpcAssociationIdentifier=aid)
    assert _err(e) == (404, "ResourceNotFoundException", f"Association {aid} cannot be found.")
    vpclattice.delete_service_network(serviceNetworkIdentifier=sn["id"])


def test_access_log_subscription(vpclattice, logs):
    sn = vpclattice.create_service_network(name=_name())
    group = f"/lattice/{uuid.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    lg_arn = next(g["arn"] for g in logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"])

    missing_dest = lg_arn.replace(group, group + "-missing").removesuffix(":*")
    with pytest.raises(ClientError) as e:
        vpclattice.create_access_log_subscription(resourceIdentifier=sn["id"], destinationArn=missing_dest)
    assert _err(e) == (404, "ResourceNotFoundException", f"AccessLogSubscription destination {missing_dest} cannot be found.")

    created = vpclattice.create_access_log_subscription(resourceIdentifier=sn["id"], destinationArn=lg_arn, tags={"k": "v"})
    assert re.fullmatch(r"als-[0-9a-z]{17}", created["id"])
    assert created["arn"].endswith(f":accesslogsubscription/{created['id']}")
    assert (created["resourceId"], created["resourceArn"], created["destinationArn"]) == (sn["id"], sn["arn"], lg_arn)
    subs = vpclattice.list_access_log_subscriptions(resourceIdentifier=sn["id"])["items"]
    assert [(s["id"], s["arn"]) for s in subs] == [(created["id"], created["arn"])]
    assert vpclattice.get_access_log_subscription(accessLogSubscriptionIdentifier=created["arn"])["id"] == created["id"]

    vpclattice.delete_access_log_subscription(accessLogSubscriptionIdentifier=created["id"])
    with pytest.raises(ClientError) as e:
        vpclattice.get_access_log_subscription(accessLogSubscriptionIdentifier=created["id"])
    assert _err(e) == (404, "ResourceNotFoundException", f"AccessLogSubscription {created['id']} cannot be found.")
    assert vpclattice.list_access_log_subscriptions(resourceIdentifier=sn["id"])["items"] == []
    vpclattice.delete_service_network(serviceNetworkIdentifier=sn["id"])


def _svc(vpclattice):
    return vpclattice.create_service(name=f"lsvc-{uuid.uuid4().hex[:8]}", authType="NONE",
                                     tags={"sim2real": "x"})


def test_service_and_listener_lifecycle(vpclattice):
    created = _svc(vpclattice)
    sid, name = created["id"], created["name"]
    assert re.fullmatch(r"svc-[0-9a-z]{17}", sid) and created["status"] == "CREATE_IN_PROGRESS"
    assert created["dnsEntry"]["domainName"].startswith(f"{name}-{sid[4:]}.") and created["dnsEntry"]["hostedZoneId"]
    got = vpclattice.get_service(serviceIdentifier=sid)
    assert got["status"] == "ACTIVE" and got["arn"].endswith(f":service/{sid}")
    with pytest.raises(ClientError) as e:
        vpclattice.create_service(name=name, authType="NONE")
    assert _err(e) == (409, "ConflictException", f"Resource with name {name} already exists in account 000000000000.")
    with pytest.raises(ClientError) as e:
        vpclattice.create_service(name="svc-reserved", authType="NONE")
    assert _err(e)[2] == ("1 validation error detected: Value 'svc-reserved' at 'name' failed to satisfy constraint: Member must "
                          "satisfy regular expression pattern: (?!svc-)(?![-])(?!.*[-]$)(?!.*[-]{2})[a-z0-9-]+")

    fixed = {"fixedResponse": {"statusCode": 404}}
    lsn = vpclattice.create_listener(serviceIdentifier=sid, name="web", protocol="HTTP", port=80, defaultAction=fixed)
    assert re.fullmatch(r"listener-[0-9a-z]{17}", lsn["id"]) and lsn["serviceId"] == sid and lsn["arn"].startswith(got["arn"] + "/listener/")
    with pytest.raises(ClientError) as e:
        vpclattice.create_listener(serviceIdentifier=sid, name="web2", protocol="HTTP", port=80, defaultAction=fixed)
    assert _err(e) == (409, "ConflictException", "Port 80 is occupied")
    assert e.value.response["resourceType"] == "LISTENER"
    with pytest.raises(ClientError) as e:
        vpclattice.create_listener(serviceIdentifier=sid, name="web", protocol="HTTP", port=8080, defaultAction=fixed)
    assert _err(e) == (409, "ConflictException", f"Listener with name web already exists in {sid} service.")
    assert e.value.response["resourceId"] == lsn["id"]
    with pytest.raises(ClientError) as e:
        vpclattice.create_listener(serviceIdentifier=sid, name="bad", protocol="HTTP", port=8081, defaultAction={"fixedResponse": {"statusCode": 200}})
    assert _err(e) == (400, "ValidationException", "Provided status code is not supported.")
    assert e.value.response["fieldList"] == [{"message": "Provided status code is not supported.", "name": "statusCode"}]
    items = vpclattice.list_listeners(serviceIdentifier=sid)["items"]
    assert [(i["id"], i["port"]) for i in items] == [(lsn["id"], 80)]
    vpclattice.delete_listener(serviceIdentifier=sid, listenerIdentifier=lsn["id"])
    with pytest.raises(ClientError) as e:
        vpclattice.get_listener(serviceIdentifier=sid, listenerIdentifier=lsn["id"])
    assert _err(e) == (404, "ResourceNotFoundException", f"Listener {lsn['id']} cannot be found.")
    assert vpclattice.delete_service(serviceIdentifier=sid)["status"] == "DELETE_IN_PROGRESS"
    with pytest.raises(ClientError) as e:
        vpclattice.get_service(serviceIdentifier=sid)
    assert _err(e) == (404, "ResourceNotFoundException", f"Service {sid} cannot be found.")
    assert e.value.response["resourceType"] == "SERVICE"


def test_rules(vpclattice):
    tg = vpclattice.create_target_group(name=f"tg-{uuid.uuid4().hex[:8]}", type="LAMBDA")
    sid = _svc(vpclattice)["id"]
    fwd = {"forward": {"targetGroups": [{"targetGroupIdentifier": tg["id"], "weight": 1}]}}
    lid = vpclattice.create_listener(serviceIdentifier=sid, name="web", protocol="HTTP", port=80, defaultAction=fwd)["id"]
    assert vpclattice.get_target_group(targetGroupIdentifier=tg["id"])["serviceArns"] == [vpclattice.get_service(serviceIdentifier=sid)["arn"]]
    default = vpclattice.list_rules(serviceIdentifier=sid, listenerIdentifier=lid)["items"]
    assert [(r["name"], r["priority"], r["isDefault"]) for r in default] == [("default", 99999, True)]

    fixed = {"fixedResponse": {"statusCode": 404}}
    path = lambda p: {"httpMatch": {"pathMatch": {"match": {"prefix": p}, "caseSensitive": True}}}
    a = vpclattice.create_rule(serviceIdentifier=sid, listenerIdentifier=lid, name="rule-a", priority=10, match=path("/a"), action=fixed)
    assert a["match"]["httpMatch"]["headerMatches"] == [] and re.fullmatch(r"rule-[0-9a-z]{17}", a["id"])
    b = vpclattice.create_rule(serviceIdentifier=sid, listenerIdentifier=lid, name="rule-b", priority=20, match=path("/b"), action=fixed)
    with pytest.raises(ClientError) as e:
        vpclattice.create_rule(serviceIdentifier=sid, listenerIdentifier=lid, name="rule-c", priority=10, match=path("/c"), action=fixed)
    assert _err(e) == (409, "ConflictException", "Rule with priority 10 already exist!")
    with pytest.raises(ClientError) as e:
        vpclattice.create_rule(serviceIdentifier=sid, listenerIdentifier=lid, name="rule-a", priority=30, match=path("/c"), action=fixed)
    assert _err(e) == (409, "ConflictException", f"Rule with name rule-a already exists in {lid} listener.")
    assert e.value.response["resourceId"] == a["id"]
    with pytest.raises(ClientError) as e:
        vpclattice.create_rule(serviceIdentifier=sid, listenerIdentifier=lid, name="rule-d", priority=40, match=path("/c"),
                               action={"fixedResponse": {"statusCode": 503}})
    assert _err(e)[2] == "Provided status code is not supported."

    swapped = vpclattice.batch_update_rule(serviceIdentifier=sid, listenerIdentifier=lid,
                                           rules=[{"ruleIdentifier": a["id"], "priority": 20}, {"ruleIdentifier": b["id"], "priority": 10}])
    assert [(r["id"], r["priority"]) for r in swapped["successful"]] == [(a["id"], 20), (b["id"], 10)] and swapped["unsuccessful"] == []
    with pytest.raises(ClientError) as e:
        vpclattice.batch_update_rule(serviceIdentifier=sid, listenerIdentifier=lid, rules=[{"ruleIdentifier": a["id"], "priority": 10}])
    assert _err(e) == (409, "ConflictException", "Rule with priority 20 already exist!") and e.value.response["resourceId"] == a["id"]
    assert vpclattice.get_rule(serviceIdentifier=sid, listenerIdentifier=lid, ruleIdentifier=a["id"])["priority"] == 20
    missing = "rule-0123456789abcdef0"
    partial = vpclattice.batch_update_rule(serviceIdentifier=sid, listenerIdentifier=lid,
                                           rules=[{"ruleIdentifier": b["id"], "priority": 30}, {"ruleIdentifier": missing, "priority": 40}])
    assert [r["priority"] for r in partial["successful"]] == [30]
    assert partial["unsuccessful"] == [{"failureMessage": f"Rule with identifier {missing} doesn't exist", "ruleIdentifier": missing}]
    upd = vpclattice.update_rule(serviceIdentifier=sid, listenerIdentifier=lid, ruleIdentifier=a["id"], priority=15)
    assert (upd["priority"], upd["isDefault"]) == (15, False)
    got = vpclattice.get_rule(serviceIdentifier=sid, listenerIdentifier=lid, ruleIdentifier=a["id"])
    assert "isDefault" not in got and got["createdAt"]
    vpclattice.delete_rule(serviceIdentifier=sid, listenerIdentifier=lid, ruleIdentifier=a["id"])
    with pytest.raises(ClientError) as e:
        vpclattice.get_rule(serviceIdentifier=sid, listenerIdentifier=lid, ruleIdentifier=a["id"])
    assert _err(e) == (404, "ResourceNotFoundException", f"Rule {a['id']} cannot be found.")
    vpclattice.delete_listener(serviceIdentifier=sid, listenerIdentifier=lid)
    vpclattice.delete_service(serviceIdentifier=sid)
    assert vpclattice.delete_target_group(targetGroupIdentifier=tg["id"])["status"] == "DELETE_IN_PROGRESS"


def test_target_groups(vpclattice):
    name = f"tg-{uuid.uuid4().hex[:8]}"
    tg = vpclattice.create_target_group(name=name, type="LAMBDA")
    assert tg["config"] == {"lambdaEventStructureVersion": "V1"} and tg["status"] == "CREATE_IN_PROGRESS"
    assert re.fullmatch(r"tg-[0-9a-z]{17}", tg["id"])
    got = vpclattice.get_target_group(targetGroupIdentifier=tg["id"])
    assert (got["status"], got["serviceArns"]) == ("ACTIVE", [])
    with pytest.raises(ClientError) as e:
        vpclattice.create_target_group(name=name, type="LAMBDA")
    assert _err(e) == (409, "ConflictException", f"Resource with name {name} already exists in account 000000000000.")
    assert (e.value.response["resourceId"], e.value.response["resourceType"]) == (tg["id"], "TARGET_GROUP")
    with pytest.raises(ClientError) as e:
        vpclattice.create_target_group(name=name + "-ip", type="IP", config={"port": 80, "protocol": "HTTP"})
    assert _err(e) == (400, "ValidationException", "Config fields port|protocol|vpcIdentifier must not be null for IP Target Group")
    with pytest.raises(ClientError) as e:
        vpclattice.update_target_group(targetGroupIdentifier=tg["id"], healthCheck={"enabled": True, "protocol": "HTTP", "path": "/health"})
    assert _err(e) == (409, "ConflictException", "Lambda TargetGroups do not support TargetGroup HealthCheck configuration")
    missing = "tg-0123456789abcdef0"
    with pytest.raises(ClientError) as e:
        vpclattice.get_target_group(targetGroupIdentifier=missing)
    assert _err(e) == (404, "ResourceNotFoundException", f"TargetGroup {missing} cannot be found.")

    fn1 = "arn:aws:lambda:us-east-1:000000000000:function:lat-fn1"
    fn2 = "arn:aws:lambda:us-east-1:000000000000:function:lat-fn2"
    other = "arn:aws:lambda:us-east-1:111111111111:function:nofn"
    for _ in range(2):
        first = vpclattice.register_targets(targetGroupIdentifier=tg["id"], targets=[{"id": fn1}])
        assert (first["successful"], first["unsuccessful"]) == ([{"id": fn1}], [])
    assert vpclattice.list_targets(targetGroupIdentifier=tg["id"])["items"] == [{"id": fn1, "reasonCode": "HealthCheckNotSupported", "status": "UNAVAILABLE"}]
    bad = vpclattice.register_targets(targetGroupIdentifier=tg["id"], targets=[{"id": other}])
    assert bad["unsuccessful"] == [{"failureCode": "InvalidTarget", "failureMessage": f"Lambda {other} is not owned by account 000000000000.", "id": other}]
    with pytest.raises(ClientError) as e:
        vpclattice.register_targets(targetGroupIdentifier=tg["id"], targets=[{"id": fn2}])
    assert _err(e) == (400, "ValidationException", f"Target group {tg['id']} with type LAMBDA can only contain a maximum of 1 targets")
    with pytest.raises(ClientError) as e:
        vpclattice.register_targets(targetGroupIdentifier=missing, targets=[{"id": fn1}])
    assert _err(e)[0] == 404
    assert vpclattice.deregister_targets(targetGroupIdentifier=tg["id"], targets=[{"id": fn1}])["successful"] == [{"id": fn1}]
    assert vpclattice.list_targets(targetGroupIdentifier=tg["id"])["items"] == []
    again = vpclattice.deregister_targets(targetGroupIdentifier=tg["id"], targets=[{"id": fn1}])
    assert again["unsuccessful"] == [{"failureCode": "TargetNotFound", "failureMessage": "Target failed to deregister.", "id": fn1}]
    vpclattice.delete_target_group(targetGroupIdentifier=tg["id"])
    with pytest.raises(ClientError) as e:
        vpclattice.get_target_group(targetGroupIdentifier=tg["id"])
    assert _err(e)[0] == 404


def test_service_network_service_association(vpclattice):
    sn = vpclattice.create_service_network(name=_name())
    svc = _svc(vpclattice)
    assoc = vpclattice.create_service_network_service_association(serviceNetworkIdentifier=sn["id"], serviceIdentifier=svc["id"], tags={"k": "v"})
    assert assoc["status"] == "CREATE_IN_PROGRESS" and assoc["dnsEntry"] == svc["dnsEntry"] and re.fullmatch(r"snsa-[0-9a-z]{17}", assoc["id"])
    got = vpclattice.get_service_network_service_association(serviceNetworkServiceAssociationIdentifier=assoc["id"])
    assert (got["status"], got["serviceArn"], got["serviceNetworkName"]) == ("ACTIVE", svc["arn"], sn["name"])
    with pytest.raises(ClientError) as e:
        vpclattice.create_service_network_service_association(serviceNetworkIdentifier=sn["id"], serviceIdentifier=svc["id"])
    assert _err(e) == (409, "ConflictException", f"Association for {sn['arn']} and {svc['arn']} already exists.")
    assert [i["id"] for i in vpclattice.list_service_network_service_associations(serviceNetworkIdentifier=sn["id"])["items"]] == [assoc["id"]]
    assert vpclattice.get_service_network(serviceNetworkIdentifier=sn["id"])["numberOfAssociatedServices"] == 1
    with pytest.raises(ClientError) as e:
        vpclattice.delete_service_network(serviceNetworkIdentifier=sn["id"])
    assert _err(e) == (409, "ConflictException", f"ServiceNetwork {sn['id']} has service(s) associated")
    with pytest.raises(ClientError) as e:
        vpclattice.delete_service(serviceIdentifier=svc["id"])
    assert _err(e) == (409, "ConflictException", f"Service {svc['id']} has one or more associated service networks.")
    assert vpclattice.get_service(serviceIdentifier=svc["id"])["status"] == "ACTIVE"
    gone = vpclattice.delete_service_network_service_association(serviceNetworkServiceAssociationIdentifier=assoc["id"])
    assert gone["status"] == "DELETE_IN_PROGRESS"
    with pytest.raises(ClientError) as e:
        vpclattice.get_service_network_service_association(serviceNetworkServiceAssociationIdentifier=assoc["id"])
    assert _err(e) == (404, "ResourceNotFoundException", f"Association {assoc['id']} cannot be found.")
    assert e.value.response["resourceType"] == "SERVICE_NETWORK_SERVICE_ASSOCIATION"
    vpclattice.delete_service(serviceIdentifier=svc["id"])
    assert vpclattice.get_service_network(serviceNetworkIdentifier=sn["id"])["numberOfAssociatedServices"] == 0
    vpclattice.delete_service_network(serviceNetworkIdentifier=sn["id"])


def test_resource_policy_and_tags_across_resources(vpclattice):
    sn = vpclattice.create_service_network(name=_name(), authType="NONE")
    policy = ('{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},'
              f'"Action":"vpc-lattice:CreateServiceNetworkVpcAssociation","Resource":"{sn["arn"]}"}}]}}')
    vpclattice.put_resource_policy(resourceArn=sn["arn"], policy=policy)
    vpclattice.update_service_network(serviceNetworkIdentifier=sn["id"], authType="AWS_IAM")
    assert vpclattice.get_resource_policy(resourceArn=sn["arn"])["policy"] == policy
    vpclattice.delete_resource_policy(resourceArn=sn["arn"])
    assert vpclattice.get_resource_policy(resourceArn=sn["arn"]).get("policy") is None
    with pytest.raises(ClientError) as e:
        vpclattice.get_resource_policy(resourceArn=sn["id"])
    assert _err(e) == (400, "ValidationException",
                       f"1 validation error detected: Value '{sn['id']}' at 'resourceArn' failed to satisfy constraint: Member must "
                       "satisfy regular expression pattern: arn(:[a-z0-9]+([.-][a-z0-9]+)*){2}(:([a-z0-9]+([.-][a-z0-9]+)*)?){2}:"
                       "((servicenetwork/sn)|(service/svc)|(resourceconfiguration/rcfg))-[0-9a-z]{17}")
    svc = _svc(vpclattice)
    vpclattice.tag_resource(resourceArn=svc["arn"], tags={"only": "svc"})
    assert vpclattice.list_tags_for_resource(resourceArn=svc["arn"])["tags"] == {"sim2real": "x", "only": "svc"}
    assert "only" not in vpclattice.list_tags_for_resource(resourceArn=sn["arn"])["tags"]
    vpclattice.delete_service(serviceIdentifier=svc["id"])
    vpclattice.delete_service_network(serviceNetworkIdentifier=sn["id"])
