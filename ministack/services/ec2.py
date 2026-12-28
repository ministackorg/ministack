# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
EC2 Service Emulator.
Query API (Action=...) — instances exist in memory only, no real VMs launched.

Supports:
  Instances:       RunInstances, TerminateInstances, DescribeInstances,
                   DescribeInstanceStatus, StartInstances, StopInstances, RebootInstances,
                   AssociateIamInstanceProfile, DescribeIamInstanceProfileAssociations,
                   DisassociateIamInstanceProfile, ReplaceIamInstanceProfileAssociation
  Images:          DescribeImages (stub — returns common AMI IDs)
  Security Groups: CreateSecurityGroup, DeleteSecurityGroup, DescribeSecurityGroups,
                   AuthorizeSecurityGroupIngress, RevokeSecurityGroupIngress,
                   AuthorizeSecurityGroupEgress, RevokeSecurityGroupEgress
  Key Pairs:       CreateKeyPair, DeleteKeyPair, DescribeKeyPairs, ImportKeyPair
  Placement Grps:  CreatePlacementGroup, DeletePlacementGroup, DescribePlacementGroups
  VPC / Subnets:   DescribeVpcs, DescribeSubnets, DescribeAvailabilityZones
                   CreateVpc, CreateDefaultVpc, DeleteVpc, CreateSubnet, DeleteSubnet
                   CreateInternetGateway, DeleteInternetGateway, DescribeInternetGateways,
                   AttachInternetGateway, DetachInternetGateway
  Elastic IPs:     AllocateAddress, ReleaseAddress, AssociateAddress, DisassociateAddress,
                   DescribeAddresses
  Tags:            CreateTags, DeleteTags, DescribeTags
  VPC attributes:  ModifyVpcAttribute, ModifySubnetAttribute
  Route Tables:    CreateRouteTable, DeleteRouteTable, DescribeRouteTables,
                   AssociateRouteTable, DisassociateRouteTable, ReplaceRouteTableAssociation,
                   CreateRoute, ReplaceRoute, DeleteRoute
  ENI:             CreateNetworkInterface, DeleteNetworkInterface, DescribeNetworkInterfaces,
                   AttachNetworkInterface, DetachNetworkInterface
  VPC Endpoints:   CreateVpcEndpoint, DeleteVpcEndpoints, DescribeVpcEndpoints,
                   DescribeVpcEndpointServices, ModifyVpcEndpoint, DescribePrefixLists
  EBS Volumes:     CreateVolume, DeleteVolume, DescribeVolumes, DescribeVolumeStatus,
                   AttachVolume, DetachVolume, ModifyVolume, DescribeVolumesModifications,
                   EnableVolumeIO, ModifyVolumeAttribute, DescribeVolumeAttribute
  EBS Snapshots:   CreateSnapshot, DeleteSnapshot, DescribeSnapshots,
                   ModifySnapshotAttribute, DescribeSnapshotAttribute, CopySnapshot
  NAT Gateways:    CreateNatGateway, DescribeNatGateways, DeleteNatGateway
  Network ACLs:    CreateNetworkAcl, DescribeNetworkAcls, DeleteNetworkAcl,
                   CreateNetworkAclEntry, DeleteNetworkAclEntry, ReplaceNetworkAclEntry,
                   ReplaceNetworkAclAssociation
  Flow Logs:       CreateFlowLogs, DescribeFlowLogs, DeleteFlowLogs
  VPC Peering:     CreateVpcPeeringConnection, AcceptVpcPeeringConnection,
                   DescribeVpcPeeringConnections, DeleteVpcPeeringConnection
  DHCP Options:    CreateDhcpOptions, AssociateDhcpOptions, DescribeDhcpOptions,
                   DeleteDhcpOptions
  Egress IGW:      CreateEgressOnlyInternetGateway, DescribeEgressOnlyInternetGateways,
                   DeleteEgressOnlyInternetGateway
  Prefix Lists:    CreateManagedPrefixList, DescribeManagedPrefixLists,
                   GetManagedPrefixListEntries, ModifyManagedPrefixList,
                   DeleteManagedPrefixList
  VPN Gateways:    CreateVpnGateway, DescribeVpnGateways, AttachVpnGateway,
                   DetachVpnGateway, DeleteVpnGateway,
                   EnableVgwRoutePropagation, DisableVgwRoutePropagation,
                   CreateVpnConnection, DescribeVpnConnections,
                   DeleteVpnConnection, CreateVpnConnectionRoute,
                   DeleteVpnConnectionRoute
  Customer GW:     CreateCustomerGateway, DescribeCustomerGateways,
                   DeleteCustomerGateway
  Launch Tmpl:     CreateLaunchTemplate, CreateLaunchTemplateVersion,
                   DescribeLaunchTemplates, DescribeLaunchTemplateVersions,
                   ModifyLaunchTemplate, DeleteLaunchTemplate
  Verified Access: Create/Describe/Modify/Delete for instances, trust providers,
                   groups and endpoints (load-balancer, network-interface);
                   Attach/DetachVerifiedAccessTrustProvider; instance logging
                   configuration; group and endpoint policies (control plane only)
"""

import base64
import copy
import hashlib
import ipaddress
import logging
import os
import random
import re
import string
import time
from urllib.parse import parse_qs
from xml.sax.saxutils import escape as _esc

from ministack.core import container_reaper
from ministack.core.concurrency import resource_lock, run_offloop
from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    apply_image_prefix,
    get_account_id,
    get_region,
    new_uuid,
)

logger = logging.getLogger("ec2")

REGION = os.environ.get("MINISTACK_REGION", "us-east-1")
DOCKER_NETWORK = os.environ.get("DOCKER_NETWORK", "")
# docker-CLI-style flags applied to every instance container (e.g. --privileged
# for a systemd guest). Parsed by _parse_ec2_docker_flags; --init is refused.
EC2_DOCKER_FLAGS = os.environ.get("EC2_DOCKER_FLAGS", "")

# AWS instance IDs are i- + 8 or 17 lowercase hex chars — malformed IDs are
# rejected before any existence check.
_INSTANCE_ID_RE = re.compile(r"^i-(?:[0-9a-f]{8}|[0-9a-f]{17})$")

# Docker client, created on first use. Only registered images reach for it, so
# an emulator nobody registered an AMI with never imports docker-py at all.
_docker = None

# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------

_instances = AccountRegionScopedDict()
_security_groups = AccountRegionScopedDict()
_key_pairs = AccountRegionScopedDict()
_placement_groups = AccountRegionScopedDict()  # group_name -> placement group record
_vpcs = AccountRegionScopedDict()
_subnets = AccountRegionScopedDict()
_internet_gateways = AccountRegionScopedDict()
_addresses = AccountRegionScopedDict()       # allocation_id -> address record
_tags = AccountRegionScopedDict()            # resource_id -> [{"Key": ..., "Value": ...}]
_route_tables = AccountRegionScopedDict()    # rtb_id -> route table record
_network_interfaces = AccountRegionScopedDict()  # eni_id -> ENI record
_vpc_endpoints = AccountRegionScopedDict()   # vpce_id -> endpoint record
_volumes = AccountRegionScopedDict()         # vol_id -> volume record
_snapshots = AccountRegionScopedDict()       # snap_id -> snapshot record
_nat_gateways = AccountRegionScopedDict()    # nat_id -> NAT gateway record
_network_acls = AccountRegionScopedDict()    # acl_id -> network ACL record
_flow_logs = AccountRegionScopedDict()       # flow_log_id -> flow log record
_vpc_peering = AccountRegionScopedDict()     # pcx_id -> peering connection record
_dhcp_options = AccountRegionScopedDict()    # dopt_id -> DHCP options record
_egress_igws = AccountRegionScopedDict()     # eigw_id -> egress-only internet gateway record
_prefix_lists = AccountRegionScopedDict()    # pl_id -> managed prefix list record
_vpn_gateways = AccountRegionScopedDict()    # vgw_id -> VPN gateway record
_customer_gateways = AccountRegionScopedDict()  # cgw_id -> customer gateway record
_vpn_connections = AccountRegionScopedDict()    # vpn_id -> VPN connection record
_launch_templates = AccountRegionScopedDict()   # lt_id -> launch template record (includes versions list)
_fleets = AccountRegionScopedDict()             # fleet_id -> fleet record
_iam_instance_profile_associations = AccountRegionScopedDict()  # assoc_id -> association record
_images = AccountRegionScopedDict()             # ami_id -> registered image record
_va_instances = AccountRegionScopedDict()       # vai_id -> Verified Access instance record
_va_trust_providers = AccountRegionScopedDict()  # vatp_id -> Verified Access trust provider record
_va_groups = AccountRegionScopedDict()          # vagr_id -> Verified Access group record
_va_endpoints = AccountRegionScopedDict()       # vae_id -> Verified Access endpoint record
_transit_gateways = AccountRegionScopedDict()
_tgw_route_tables = AccountRegionScopedDict()
_tgw_attachments = AccountRegionScopedDict()
# Seed defaults once per account/region; do not recreate user-deleted defaults
# on every later EC2 request in a scope.
_default_initialized_scopes = set()


# ---------------------------------------------------------------------------
# Availability Zones
# ---------------------------------------------------------------------------

_AZ_ID_DIRECTIONS = {
    "north": "n", "south": "s", "east": "e", "west": "w", "central": "c",
    "northeast": "ne", "northwest": "nw", "southeast": "se", "southwest": "sw",
}


def _az_id_prefix(region):
    """Region -> the AZ-id prefix AWS codes it with: eu-central-1 -> euc1, ap-southeast-2 -> apse2."""

    parts = region.split("-")
    if len(parts) < 3:
        return region.replace("-", "")
    geo, middles, index = parts[0], parts[1:-1], parts[-1]
    coded = "".join(_AZ_ID_DIRECTIONS.get(part, part[:1]) for part in middles)
    return f"{geo}{coded}{index}"


def _az_id_for_zone_name(zone_name):
    """Zone name -> its AZ id, e.g. eu-west-3a -> euw3-az1 (matches DescribeAvailabilityZones)."""

    region, letter = zone_name[:-1], zone_name[-1]
    n = ord(letter.lower()) - ord("a") + 1
    return f"{_az_id_prefix(region)}-az{n}"


def _zone_name_for_az_id(az_id):
    """AZ id -> the zone name it belongs to in this region, or None.

    The inverse of ``_az_id_for_zone_name`` over the zones this region
    fabricates. CreateSubnet takes ``AvailabilityZoneId`` on its own, and on
    AWS the two members are one mapping, not two independent inputs: the
    CreateSubnet reference's own examples always answer a consistent pair
    (``us-east-2a``/``use2-az1``, ``us-west-2-lax-1a``/``usw2-lax1-az1``).
    Resolving the name from the id is what keeps the stored subnet a record
    AWS could actually produce.
    """
    if not az_id:
        return None
    region = get_region()
    for letter in "abc":
        name = f"{region}{letter}"
        if _az_id_for_zone_name(name) == az_id:
            return name
    return None


# ── Persistence ────────────────────────────────────────────

def get_state():
    instances = copy.deepcopy(_instances)
    # Container ids would dangle across a restart — the boot sweep reclaims this
    # MiniStack's containers (core/container_reaper.reap_all) long before anyone
    # reads them back. Keep ImageId so restore can relaunch from the registered
    # image; drop the handles.
    for inst in instances.all_values():
        inst.pop("_container_id", None)
        inst.pop("_container_name", None)
        inst.pop("_ssm_managed", None)
    return {
        "default_initialized_scopes": [
            {"AccountId": account_id, "Region": region}
            for account_id, region in sorted(_default_initialized_scopes)
        ],
        "images": copy.deepcopy(_images),
        "instances": instances,
        "security_groups": copy.deepcopy(_security_groups),
        "key_pairs": copy.deepcopy(_key_pairs),
        "placement_groups": copy.deepcopy(_placement_groups),
        "vpcs": copy.deepcopy(_vpcs),
        "subnets": copy.deepcopy(_subnets),
        "internet_gateways": copy.deepcopy(_internet_gateways),
        "addresses": copy.deepcopy(_addresses),
        "tags": copy.deepcopy(_tags),
        "route_tables": copy.deepcopy(_route_tables),
        "network_interfaces": copy.deepcopy(_network_interfaces),
        "vpc_endpoints": copy.deepcopy(_vpc_endpoints),
        "volumes": copy.deepcopy(_volumes),
        "snapshots": copy.deepcopy(_snapshots),
        "nat_gateways": copy.deepcopy(_nat_gateways),
        "network_acls": copy.deepcopy(_network_acls),
        "flow_logs": copy.deepcopy(_flow_logs),
        "vpc_peering": copy.deepcopy(_vpc_peering),
        "dhcp_options": copy.deepcopy(_dhcp_options),
        "egress_igws": copy.deepcopy(_egress_igws),
        "prefix_lists": copy.deepcopy(_prefix_lists),
        "vpn_gateways": copy.deepcopy(_vpn_gateways),
        "customer_gateways": copy.deepcopy(_customer_gateways),
        "vpn_connections": copy.deepcopy(_vpn_connections),
        "launch_templates": copy.deepcopy(_launch_templates),
        "fleets": copy.deepcopy(_fleets),
        "iam_instance_profile_associations": copy.deepcopy(_iam_instance_profile_associations),
        "va_instances": copy.deepcopy(_va_instances),
        "va_trust_providers": copy.deepcopy(_va_trust_providers),
        "va_groups": copy.deepcopy(_va_groups),
        "va_endpoints": copy.deepcopy(_va_endpoints),
        "transit_gateways": copy.deepcopy(_transit_gateways),
        "tgw_route_tables": copy.deepcopy(_tgw_route_tables),
        "tgw_attachments": copy.deepcopy(_tgw_attachments),
    }


def _clear_state():
    _instances.clear()
    _security_groups.clear()
    _key_pairs.clear()
    _placement_groups.clear()
    _vpcs.clear()
    _subnets.clear()
    _internet_gateways.clear()
    _addresses.clear()
    _tags.clear()
    _route_tables.clear()
    _network_interfaces.clear()
    _vpc_endpoints.clear()
    _volumes.clear()
    _snapshots.clear()
    _nat_gateways.clear()
    _network_acls.clear()
    _flow_logs.clear()
    _vpc_peering.clear()
    _dhcp_options.clear()
    _egress_igws.clear()
    _prefix_lists.clear()
    _vpn_gateways.clear()
    _customer_gateways.clear()
    _vpn_connections.clear()
    _launch_templates.clear()
    _fleets.clear()
    _iam_instance_profile_associations.clear()
    _images.clear()
    _va_instances.clear()
    _va_trust_providers.clear()
    _va_groups.clear()
    _va_endpoints.clear()
    _transit_gateways.clear()
    _tgw_route_tables.clear()
    _tgw_attachments.clear()
    _default_initialized_scopes.clear()


def _vpc_peering_scopes(record, default_region=None, account_id=None):
    default_region = default_region or get_region()
    scopes = {
        (
            record["RequesterVpcInfo"]["OwnerId"],
            record["RequesterVpcInfo"].get("Region") or default_region,
        ),
        (
            record["AccepterVpcInfo"]["OwnerId"],
            record["AccepterVpcInfo"].get("Region") or default_region,
        ),
    }
    if account_id is not None:
        scopes = {scope for scope in scopes if scope[0] == account_id}
    return scopes


def _put_vpc_peering_record(record, default_region=None):
    pcx_id = record["VpcPeeringConnectionId"]
    for account_id, region in _vpc_peering_scopes(record, default_region):
        _vpc_peering.set_scoped(account_id, region, pcx_id, copy.deepcopy(record))


def _legacy_vpc_peering_record_for_boot_region(record, region):
    record = copy.deepcopy(record)
    record.setdefault("RequesterVpcInfo", {})["Region"] = region
    record.setdefault("AccepterVpcInfo", {})["Region"] = region
    return record


def _restore_default_initialized_scopes(data):
    for item in data.get("default_initialized_scopes", []):
        if isinstance(item, dict):
            account_id = item.get("AccountId")
            region = item.get("Region")
        else:
            try:
                account_id, region = item
            except (TypeError, ValueError):
                continue
        if account_id and region:
            _default_initialized_scopes.add((account_id, region))


def _infer_default_initialized_scopes_from_restored_stores():
    for (account_id, region, _vpc_id), vpc in _vpcs.all_items():
        if vpc.get("IsDefault"):
            _default_initialized_scopes.add((account_id, region))


def _restore_vpc_peering_store(restored):
    if isinstance(restored, AccountRegionScopedDict):
        for (_account_id, region, _key), record in restored.all_items():
            _put_vpc_peering_record(record, default_region=region)
        return
    region = get_region()
    if isinstance(restored, AccountScopedDict):
        for (_account_id, _key), record in restored._data.items():
            _put_vpc_peering_record(
                _legacy_vpc_peering_record_for_boot_region(record, region),
                default_region=region,
            )
        return
    for _key, record in restored.items():
        _put_vpc_peering_record(
            _legacy_vpc_peering_record_for_boot_region(record, region),
            default_region=region,
        )


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    if not data:
        return
    _clear_state()
    _restore_default_initialized_scopes(data)
    _restore_regional_store(_instances, data.get("instances", {}))
    _restore_regional_store(_security_groups, data.get("security_groups", {}))
    _restore_regional_store(_key_pairs, data.get("key_pairs", {}))
    _restore_regional_store(_placement_groups, data.get("placement_groups", {}))
    _restore_regional_store(_vpcs, data.get("vpcs", {}))
    _restore_regional_store(_subnets, data.get("subnets", {}))
    _backfill_subnet_availability_zone_ids()
    _restore_regional_store(_internet_gateways, data.get("internet_gateways", {}))
    _restore_regional_store(_addresses, data.get("addresses", {}))
    _restore_regional_store(_tags, data.get("tags", {}))
    _restore_regional_store(_route_tables, data.get("route_tables", {}))
    _restore_regional_store(_network_interfaces, data.get("network_interfaces", {}))
    _restore_regional_store(_vpc_endpoints, data.get("vpc_endpoints", {}))
    _restore_regional_store(_volumes, data.get("volumes", {}))
    _restore_regional_store(_snapshots, data.get("snapshots", {}))
    _restore_regional_store(_nat_gateways, data.get("nat_gateways", {}))
    _restore_regional_store(_network_acls, data.get("network_acls", {}))
    _restore_regional_store(_flow_logs, data.get("flow_logs", {}))
    _restore_vpc_peering_store(data.get("vpc_peering", {}))
    _restore_regional_store(_dhcp_options, data.get("dhcp_options", {}))
    _restore_regional_store(_egress_igws, data.get("egress_igws", {}))
    _restore_regional_store(_prefix_lists, data.get("prefix_lists", {}))
    _restore_regional_store(_vpn_gateways, data.get("vpn_gateways", {}))
    _restore_regional_store(_customer_gateways, data.get("customer_gateways", {}))
    _restore_regional_store(_vpn_connections, data.get("vpn_connections", {}))
    _restore_regional_store(_launch_templates, data.get("launch_templates", {}))
    _restore_regional_store(_fleets, data.get("fleets", {}))
    _restore_regional_store(
        _iam_instance_profile_associations,
        data.get("iam_instance_profile_associations", {})
    )
    _restore_regional_store(_images, data.get("images", {}))
    _restore_regional_store(_va_instances, data.get("va_instances", {}))
    _restore_regional_store(_va_trust_providers, data.get("va_trust_providers", {}))
    _restore_regional_store(_va_groups, data.get("va_groups", {}))
    _restore_regional_store(_va_endpoints, data.get("va_endpoints", {}))
    _restore_regional_store(_transit_gateways, data.get("transit_gateways", {}))
    _restore_regional_store(_tgw_route_tables, data.get("tgw_route_tables", {}))
    _restore_regional_store(_tgw_attachments, data.get("tgw_attachments", {}))
    if "default_initialized_scopes" not in data:
        _infer_default_initialized_scopes_from_restored_stores()
    _reconcile_backed_instances_after_restore()


def _reconcile_backed_instances_after_restore():
    """A restored container-backed instance has no container behind it: the boot
    sweep removed it. These are instance-store backed, so the lost root disk is
    a lost instance — report it terminated rather than claim a box that is gone
    or offer a start that could only ever produce a different machine."""
    for inst in _instances.all_values():
        if inst.get("VmManager") != "docker":
            continue
        if inst.get("State", {}).get("Name") in ("running", "stopped"):
            inst["State"] = {"Code": 48, "Name": "terminated"}
            inst["_terminated_at"] = time.time()
            _release_instance_addresses(inst)
            inst.pop("_container_id", None)
            inst.pop("_container_name", None)
            inst.pop("_ssm_managed", None)


def _restore_regional_store(store, restored):
    """Map legacy EC2 state to the boot region without mining embedded ARNs."""
    if isinstance(restored, AccountRegionScopedDict):
        store.update(restored)
        return
    region = get_region()
    if isinstance(restored, AccountScopedDict):
        for (account_id, key), value in restored._data.items():
            store.set_scoped(account_id, region, key, value)
        return
    for key, value in restored.items():
        store.set_scoped(get_account_id(), region, key, value)


def _backfill_subnet_availability_zone_ids():
    """State saved before AvailabilityZoneId existed on subnets has none: backfill
    it so DescribeSubnets doesn't KeyError on a restored pre-upgrade snapshot."""
    for subnet in _subnets.all_values():
        subnet.setdefault("AvailabilityZoneId", _az_id_for_zone_name(subnet["AvailabilityZone"]))




# Default VPC / subnet created at import time so DescribeVpcs always returns something
_DEFAULT_VPC_ID = "vpc-00000001"
_DEFAULT_SUBNET_ID = "subnet-00000001"
_DEFAULT_SUBNET_ID_B = "subnet-00000002"
_DEFAULT_SUBNET_ID_C = "subnet-00000003"
_DEFAULT_SG_ID = "sg-00000001"
_DEFAULT_RTB_ID = "rtb-00000001"
_DEFAULT_ACL_ID = "acl-00000001"
_DEFAULT_IGW_ID = "igw-00000001"
_SECURITY_GROUP_ID_RE = re.compile(r"^sg-([0-9a-f]{8}|[0-9a-f]{17})$")
_KNOWN_MALFORMED_SECURITY_GROUP_IDS = {
    "sg-0123456789abcdef0",
}


def _init_defaults():
    _default_initialized_scopes.add((get_account_id(), get_region()))
    if _DEFAULT_VPC_ID not in _vpcs:
        _vpcs[_DEFAULT_VPC_ID] = {
            "VpcId": _DEFAULT_VPC_ID,
            "CidrBlock": "172.31.0.0/16",
            "State": "available",
            "IsDefault": True,
            "DhcpOptionsId": "dopt-00000001",
            "InstanceTenancy": "default",
            "OwnerId": get_account_id(),
            "DefaultNetworkAclId": _DEFAULT_ACL_ID,
            "DefaultSecurityGroupId": _DEFAULT_SG_ID,
            "MainRouteTableId": _DEFAULT_RTB_ID,
        }
    _default_subnets = [
        (_DEFAULT_SUBNET_ID, "172.31.0.0/20", f"{get_region()}a"),
        (_DEFAULT_SUBNET_ID_B, "172.31.16.0/20", f"{get_region()}b"),
        (_DEFAULT_SUBNET_ID_C, "172.31.32.0/20", f"{get_region()}c"),
    ]
    for subnet_id, cidr, az in _default_subnets:
        if subnet_id not in _subnets:
            _subnets[subnet_id] = {
                "SubnetId": subnet_id,
                "VpcId": _DEFAULT_VPC_ID,
                "CidrBlock": cidr,
                "AvailabilityZone": az,
                "AvailabilityZoneId": _az_id_for_zone_name(az),
                "AvailableIpAddressCount": 4091,
                "State": "available",
                "DefaultForAz": True,
                "MapPublicIpOnLaunch": True,
                "OwnerId": get_account_id(),
            }
    if _DEFAULT_SG_ID not in _security_groups:
        _security_groups[_DEFAULT_SG_ID] = {
            "GroupId": _DEFAULT_SG_ID,
            "GroupName": "default",
            "Description": "default VPC security group",
            "VpcId": _DEFAULT_VPC_ID,
            "OwnerId": get_account_id(),
            "IpPermissions": [],
            "IpPermissionsEgress": [
                {"IpProtocol": "-1", "IpRanges": [{"CidrIp": "0.0.0.0/0"}],
                 "Ipv6Ranges": [], "PrefixListIds": [], "UserIdGroupPairs": []},
            ],
        }
    if _DEFAULT_ACL_ID not in _network_acls:
        _network_acls[_DEFAULT_ACL_ID] = {
            "NetworkAclId": _DEFAULT_ACL_ID, "VpcId": _DEFAULT_VPC_ID, "IsDefault": True,
            "Entries": [
                {"RuleNumber": 100, "Protocol": "-1", "RuleAction": "allow", "Egress": False, "CidrBlock": "0.0.0.0/0"},
                {"RuleNumber": 32767, "Protocol": "-1", "RuleAction": "deny", "Egress": False, "CidrBlock": "0.0.0.0/0"},
                {"RuleNumber": 100, "Protocol": "-1", "RuleAction": "allow", "Egress": True, "CidrBlock": "0.0.0.0/0"},
                {"RuleNumber": 32767, "Protocol": "-1", "RuleAction": "deny", "Egress": True, "CidrBlock": "0.0.0.0/0"},
            ],
            "Associations": [], "Tags": [], "OwnerId": get_account_id(),
        }
    if _DEFAULT_IGW_ID not in _internet_gateways:
        _internet_gateways[_DEFAULT_IGW_ID] = {
            "InternetGatewayId": _DEFAULT_IGW_ID,
            "OwnerId": get_account_id(),
            "Attachments": [{"VpcId": _DEFAULT_VPC_ID, "State": "available"}],
        }
    default_rtb = "rtb-00000001"
    if default_rtb not in _route_tables:
        _route_tables[default_rtb] = {
            "RouteTableId": default_rtb,
            "VpcId": _DEFAULT_VPC_ID,
            "OwnerId": get_account_id(),
            "Routes": [
                {"DestinationCidrBlock": "172.31.0.0/16", "GatewayId": "local",
                 "State": "active", "Origin": "CreateRouteTable"},
            ],
            "Associations": [
                {"RouteTableAssociationId": "rtbassoc-00000001",
                 "RouteTableId": default_rtb,
                 "Main": True, "AssociationState": {"State": "associated"}},
            ],
        }

def _ensure_defaults_initialized():
    if (get_account_id(), get_region()) not in _default_initialized_scopes:
        _init_defaults()


_ensure_defaults_initialized()


# ---------------------------------------------------------------------------
# Request routing
# ---------------------------------------------------------------------------

_DOCKER_ACTIONS = {
    "RunInstances", "StartInstances", "StopInstances", "RebootInstances",
    "TerminateInstances", "DescribeInstances",
    # Reaches Docker indirectly: its _cleanup_terminated() removes the
    # containers of terminated instances whose terminate-time removal failed.
    "DescribeIamInstanceProfileAssociations",
}


async def handle_request(method, path, headers, body, query_params):
    _ensure_defaults_initialized()
    params = dict(query_params)
    if method in ("POST", "PUT") and body:
        raw = body if isinstance(body, str) else body.decode("utf-8", errors="replace")
        for k, v in parse_qs(raw).items():
            params[k] = v

    action = _p(params, "Action")
    handler = _ACTION_MAP.get(action)
    if not handler:
        return _error("InvalidAction", f"Unknown EC2 action: {action}", 400)
    # Actions that reach the Docker daemon once an image is registered. They
    # block for as long as the daemon takes, so they go off the loop. The
    # containers run the registered image's own workload and nothing is wired
    # back to 4566, so this cannot re-enter: the shared pool is right, not
    # run_reentrant. (Running a command inside a box can re-enter — a health
    # probe calling back into MiniStack is the point — so SSM runs
    # exec_in_instance_blocking on a thread of its own, not on this pool.)
    if _docker_touched() and action in _DOCKER_ACTIONS:
        return await run_offloop(handler, params)
    return handler(params)


# ---------------------------------------------------------------------------
# Instances
# ---------------------------------------------------------------------------

def _synthetic_iam_instance_profile_id(seed: str) -> str:
    digest = hashlib.sha1(seed.encode("utf-8")).hexdigest().upper()[:17]
    return "AIPA" + digest


def _resolve_iam_instance_profile(iam_arn="", iam_name="", allow_missing=False):
    if not iam_arn and not iam_name:
        return None, None

    profile = None
    try:
        from ministack.services import iam as iam_svc

        profile = iam_svc._lookup_instance_profile(name=iam_name, arn=iam_arn)
    except Exception:
        logger.debug("IAM instance profile lookup failed", exc_info=True)

    if profile:
        return {
            "Arn": profile["Arn"],
            "Id": profile["InstanceProfileId"],
        }, None

    if not allow_missing:
        if iam_name and not iam_arn:
            msg = (
                f"Value ({iam_name}) for parameter iamInstanceProfile.name is invalid. "
                "Invalid IAM Instance Profile name"
            )
        elif iam_arn and not iam_name:
            msg = (
                f"Value ({iam_arn}) for parameter iamInstanceProfile.arn is invalid. "
                "Invalid IAM Instance Profile ARN"
            )
        else:
            msg = f"The IAM instance profile '{iam_name or iam_arn}' does not exist"
        return None, _error("InvalidParameterValue", msg, 400)

    if not iam_arn and iam_name:
        iam_arn = f"arn:aws:iam::{get_account_id()}:instance-profile/{iam_name}"
    seed = iam_arn or iam_name
    return {
        "Arn": iam_arn,
        "Id": _synthetic_iam_instance_profile_id(seed),
    }, None


def _iam_instance_profile_association_id(instance_id, iam_profile):
    seed = f"{instance_id}:{iam_profile.get('Arn', '')}:{iam_profile.get('Id', '')}"
    return "iip-assoc-" + hashlib.sha1(seed.encode("utf-8")).hexdigest()[:17]


def _find_active_iam_instance_profile_association(instance_id):
    for assoc in _iam_instance_profile_associations.values():
        if assoc.get("InstanceId") != instance_id:
            continue
        if assoc.get("State") == "associated":
            return assoc
    return None


def _upsert_iam_instance_profile_association(
    instance_id, iam_profile, association_id=None, state="associated"
):
    inst = _instances.get(instance_id)
    if not inst:
        return None

    assoc_id = association_id or _iam_instance_profile_association_id(
        instance_id, iam_profile
    )
    assoc = {
        "AssociationId": assoc_id,
        "InstanceId": instance_id,
        "IamInstanceProfile": dict(iam_profile),
        "State": state,
        "Timestamp": _now_ts(),
    }
    _iam_instance_profile_associations[assoc_id] = assoc
    inst["IamInstanceProfile"] = dict(iam_profile)
    inst["IamInstanceProfileAssociationId"] = assoc_id
    return assoc


def _mark_iam_instance_profile_association_disassociated(assoc):
    assoc["State"] = "disassociated"
    assoc["Timestamp"] = _now_ts()
    inst = _instances.get(assoc["InstanceId"])
    if not inst:
        return
    if inst.get("IamInstanceProfileAssociationId") == assoc["AssociationId"]:
        inst["IamInstanceProfile"] = None
        inst.pop("IamInstanceProfileAssociationId", None)


def _sync_iam_instance_profile_associations():
    active_by_instance = {}
    for assoc in _iam_instance_profile_associations.values():
        inst = _instances.get(assoc["InstanceId"])
        if assoc.get("State") != "associated":
            continue
        if not inst or inst["State"]["Name"] == "terminated":
            _mark_iam_instance_profile_association_disassociated(assoc)
            continue
        if assoc["InstanceId"] in active_by_instance:
            _mark_iam_instance_profile_association_disassociated(assoc)
            continue
        active_by_instance[assoc["InstanceId"]] = assoc
        inst["IamInstanceProfile"] = dict(assoc["IamInstanceProfile"])
        inst["IamInstanceProfileAssociationId"] = assoc["AssociationId"]

    for inst in _instances.values():
        if inst["State"]["Name"] == "terminated":
            continue
        iam_profile = inst.get("IamInstanceProfile")
        if not iam_profile:
            continue
        if inst["InstanceId"] in active_by_instance:
            continue
        assoc = _upsert_iam_instance_profile_association(
            inst["InstanceId"], iam_profile
        )
        active_by_instance[inst["InstanceId"]] = assoc


def _matches_iam_instance_profile_association_filters(assoc, filters):
    for name, vals in filters.items():
        if name == "association-id":
            if assoc["AssociationId"] not in vals:
                return False
        elif name == "instance-id":
            if assoc["InstanceId"] not in vals:
                return False
        elif name == "state":
            if assoc["State"] not in vals:
                return False
    return True


def _instance_volume(instance_id, device, az, now, ebs):
    vol_id = _new_volume_id()
    vol_type = ebs.get("VolumeType") or "gp3"
    snapshot_id = ebs.get("SnapshotId") or ""
    size = ebs.get("VolumeSize") or _snapshots.get(snapshot_id, {}).get("VolumeSize") or 8
    delete_on_termination = ebs.get("DeleteOnTermination", True)
    _volumes[vol_id] = {
        "VolumeId": vol_id,
        "Size": int(size),
        "AvailabilityZone": az,
        "State": "in-use",
        "VolumeType": vol_type,
        "SnapshotId": snapshot_id,
        "Iops": ebs.get("Iops") or (3000 if vol_type in ("gp3", "io1", "io2") else 0),
        "Encrypted": bool(ebs.get("Encrypted") or ebs.get("KmsKeyId")),
        "CreateTime": now,
        "Attachments": [{
            "VolumeId": vol_id,
            "InstanceId": instance_id,
            "Device": device,
            "State": "attached",
            "AttachTime": now,
            "DeleteOnTermination": delete_on_termination,
        }],
        "MultiAttachEnabled": False,
        "Throughput": ebs.get("Throughput") or (125 if vol_type == "gp3" else 0),
    }
    if ebs.get("KmsKeyId"):
        _volumes[vol_id]["KmsKeyId"] = ebs["KmsKeyId"]
    return {
        "DeviceName": device,
        "Ebs": {
            "VolumeId": vol_id,
            "Status": "attached",
            "AttachTime": now,
            "DeleteOnTermination": delete_on_termination,
        },
    }


def _launch_instances_internal(image_id, instance_type, subnet_id, count, key_name="", user_data="", sg_ids=None, requested_private_ip=None, iam_profile=None, launch=None):
    now = _now_ts()
    if not sg_ids:
        sg_ids = [_DEFAULT_SG_ID]
    launch = launch or {}
    placement = dict(launch.get("Placement") or {})
    placement.setdefault("AvailabilityZone",
                         _subnets.get(subnet_id, {}).get("AvailabilityZone") or f"{get_region()}a")
    placement.setdefault("Tenancy", "default")
    requested_bdms = {b["DeviceName"]: b for b in launch.get("BlockDeviceMappings") or []}
    created = []
    for _ in range(count):
        instance_id = _new_instance_id()
        private_ip = requested_private_ip or _random_ip("10.0.")
        # Synthesize a real root EBS volume so DescribeVolumes / DescribeInstances
        # surface the same volume id, matching real AWS where every EBS-backed AMI
        # auto-attaches a root volume regardless of whether the launch request
        # specified BlockDeviceMappings. Cloud Custodian, AWS Config, and policy
        # tools rely on the BDM presence to classify instance storage.
        root_device = "/dev/xvda"
        root_ebs = (requested_bdms.get(root_device) or {}).get("Ebs") or {}
        block_device_mappings = [_instance_volume(instance_id, root_device, placement["AvailabilityZone"], now, root_ebs)]
        for device, bdm in requested_bdms.items():
            if device == root_device or "NoDevice" in bdm or bdm.get("VirtualName") or not bdm.get("Ebs"):
                continue
            block_device_mappings.append(
                _instance_volume(instance_id, device, placement["AvailabilityZone"], now, bdm["Ebs"]))
        inst = {
            "InstanceId": instance_id,
            "ImageId": image_id,
            "InstanceType": instance_type,
            "KeyName": key_name,
            "State": {"Code": 16, "Name": "running"},
            "SubnetId": subnet_id,
            "VpcId": _vpcs.get(
                _subnets.get(subnet_id, {}).get("VpcId", _DEFAULT_VPC_ID),
                {},
            ).get("VpcId", _DEFAULT_VPC_ID),
            "PrivateIpAddress": private_ip,
            "PrivateDnsName": _private_dns_name(private_ip),
            "SourceDestCheck": True,
            "SecurityGroups": [
                {"GroupId": sg, "GroupName": _security_groups.get(sg, {}).get("GroupName", sg)}
                for sg in sg_ids
            ],
            "Architecture": "x86_64",
            "RootDeviceType": "ebs",
            "RootDeviceName": root_device,
            "Hypervisor": "xen",
            "Virtualization": "hvm",
            "Placement": dict(placement),
            "Monitoring": {"State": "enabled" if (launch.get("Monitoring") or {}).get("Enabled") else "disabled"},
            "AmiLaunchIndex": 0,
            "UserData": user_data,
            "LaunchTime": now,
            "BlockDeviceMappings": block_device_mappings,
            "IamInstanceProfile": iam_profile,
            "EbsOptimized": bool(launch.get("EbsOptimized")),
            "DisableApiTermination": bool(launch.get("DisableApiTermination")),
            "DisableApiStop": bool(launch.get("DisableApiStop")),
            "InstanceInitiatedShutdownBehavior": launch.get("InstanceInitiatedShutdownBehavior") or "stop",
            "MetadataOptions": {
                "HttpEndpoint": "enabled", "HttpProtocolIpv6": "disabled", "InstanceMetadataTags": "disabled",
                **(launch.get("MetadataOptions") or {}), "State": "applied",
            },
            "HibernationOptions": {"Configured": bool((launch.get("HibernationOptions") or {}).get("Configured"))},
        }
        for key in ("CpuOptions", "EnclaveOptions", "MaintenanceOptions", "PrivateDnsNameOptions",
                    "CapacityReservationSpecification", "CreditSpecification"):
            if launch.get(key):
                inst[key] = copy.deepcopy(launch[key])
        if (launch.get("InstanceMarketOptions") or {}).get("MarketType") == "spot":
            inst["InstanceLifecycle"] = "spot"
        _set_public_ip(inst, _random_ip("54."))
        _instances[instance_id] = inst
        if iam_profile:
            _upsert_iam_instance_profile_association(instance_id, iam_profile)
        created.append(inst)
    return created


def _run_instances(p):
    lt_spec = {k: _p(p, f"LaunchTemplate.{k}") for k in ("LaunchTemplateId", "LaunchTemplateName", "Version")}
    lt_data, _lt, err = _resolve_launch_template_data(lt_spec)
    if err:
        return err
    launch = copy.deepcopy(lt_data or {})
    launch.update(_parse_lt_data(p, prefix=""))
    image_id = launch.get("ImageId") or "ami-00000000"
    instance_type = launch.get("InstanceType") or "t2.micro"
    min_count = int(_p(p, "MinCount") or "1")
    max_count = int(_p(p, "MaxCount") or "1")
    if min_count > max_count:
        return _error("InvalidParameterCombination",
                      f"Value ({min_count}) for parameter MinCount is not valid. "
                      f"MinCount must not exceed MaxCount.", 400)
    key_name = launch.get("KeyName") or ""
    nis = launch.get("NetworkInterfaces") or []
    subnet_id = _p(p, "SubnetId") or (nis[0].get("SubnetId") if nis else "") or _DEFAULT_SUBNET_ID
    user_data = launch.get("UserData") or ""

    sg_ids = list(launch.get("SecurityGroupIds") or [])
    if not sg_ids and nis:
        sg_ids = list(nis[0].get("Groups") or [])
    if launch.get("SecurityGroups"):
        vpc_id = _subnets.get(subnet_id, {}).get("VpcId", _DEFAULT_VPC_ID)
        for name in launch["SecurityGroups"]:
            match = next((g["GroupId"] for g in _security_groups.values()
                          if g.get("GroupName") == name and g.get("VpcId") == vpc_id), None)
            if not match:
                return _error("InvalidGroup.NotFound",
                              f"The security group '{name}' does not exist in VPC '{vpc_id}'", 400)
            if match not in sg_ids:
                sg_ids.append(match)
    if not sg_ids:
        sg_ids = [_DEFAULT_SG_ID]

    # Optional caller-provided values: respect them if set; fall back to defaults otherwise.
    requested_private_ip = _p(p, "PrivateIpAddress") or (nis[0].get("PrivateIpAddress") if nis else None)
    iam_arn = (launch.get("IamInstanceProfile") or {}).get("Arn")
    iam_name = (launch.get("IamInstanceProfile") or {}).get("Name")
    iam_profile = None
    if iam_arn or iam_name:
        iam_profile, err = _resolve_iam_instance_profile(
            iam_arn=iam_arn,
            iam_name=iam_name,
            allow_missing=True,
        )
        if err:
            return err

    created = _launch_instances_internal(
        image_id=image_id,
        instance_type=instance_type,
        subnet_id=subnet_id,
        count=max(1, min(min_count, max_count)),
        key_name=key_name,
        user_data=user_data,
        sg_ids=sg_ids,
        requested_private_ip=requested_private_ip,
        iam_profile=iam_profile,
        launch=launch,
    )

    # A registered AMI boots each record as a real container. Unregistered ids
    # — including every invented ami- a CFN or Terraform stack carries — stay
    # metadata-only, so existing workloads are untouched.
    image = _registered_image(image_id)
    if image is not None and not image.get("ImageLocation"):
        # Registered from a snapshot, or from nothing at all.
        # Registered from a snapshot: AWS would boot the volume, and we have
        # nothing to run. The divergence belongs here rather than at
        # RegisterImage, which is metadata-only on AWS as well.
        for inst in created:
            _discard_instance_records(inst)
        return _error("InvalidAMIID.Unavailable",
                      f"The image id '[{image_id}]' is not in a state from which "
                      "you can launch an instance", 400)
    if image is not None:
        # A container has no persistent root disk, which is instance-store
        # semantics: no EBS root volume, and StopInstances is refused.
        for inst in created:
            for bdm in inst.get("BlockDeviceMappings", []):
                vol_id = bdm.get("Ebs", {}).get("VolumeId")
                if vol_id:
                    _volumes.pop(vol_id, None)
            inst["BlockDeviceMappings"] = []
            inst["RootDeviceType"] = "instance-store"
            inst["RootDeviceName"] = image.get("RootDeviceName") or "/dev/sda1"
        try:
            for inst in created:
                container = _vm_launch(inst, image["ImageLocation"])
                # Publish the handle under the record's lock: handlers no longer
                # serialise on the event loop, so a TerminateInstances can land
                # between the launch and the write. Identity, not truthiness —
                # a same-id record cannot exist, but a popped one must not be
                # resurrected by this write.
                with resource_lock("ec2", inst["InstanceId"]):
                    live = _instances.get(inst["InstanceId"])
                    orphaned = live is not inst
                if orphaned:
                    _drop_container(container)
        except Exception as e:
            # A running record with nothing behind it is the failure this
            # backend exists to remove: back everything out and surface it.
            logger.warning("EC2: could not boot %s: %s", image["ImageLocation"], e)
            for inst in created:
                _vm_remove_container(inst)
                _discard_instance_records(inst)
            if _is_image_unavailable(e):
                # The reference cannot be pulled, so this AMI cannot launch an
                # instance — a caller condition, not a server one. Retrying an
                # InternalError here would fail identically forever.
                return _error(
                    "InvalidAMIID.Unavailable",
                    f"The image id '[{image_id}]' is not in a state from which you "
                    f"can launch an instance: {image['ImageLocation']} could "
                    f"not be pulled ({e})", 400)
            return _error(
                "InternalError",
                f"failed to start instance from {image['ImageLocation']}: "
                f"{e}", 500)

    # Process TagSpecifications
    i = 1
    while _p(p, f"TagSpecification.{i}.ResourceType"):
        rtype = _p(p, f"TagSpecification.{i}.ResourceType")
        spec_tags = []
        j = 1
        while _p(p, f"TagSpecification.{i}.Tag.{j}.Key"):
            spec_tags.append({
                "Key": _p(p, f"TagSpecification.{i}.Tag.{j}.Key"),
                "Value": _p(p, f"TagSpecification.{i}.Tag.{j}.Value", ""),
            })
            j += 1
        if rtype == "instance" and spec_tags:
            for inst in created:
                _tags[inst["InstanceId"]] = spec_tags[:]
        i += 1
    lt_instance_tags = [t for ts in (lt_data or {}).get("TagSpecifications") or []
                        if ts.get("ResourceType") == "instance" for t in ts.get("Tags", [])]
    if lt_instance_tags:
        for inst in created:
            _tags.setdefault(inst["InstanceId"], [dict(t) for t in lt_instance_tags])

    items = "".join(_instance_xml(i) for i in created)
    inner = f"""<instancesSet>{items}</instancesSet>
    <reservationId>r-{new_uuid().replace('-','')[:17]}</reservationId>
    <ownerId>{get_account_id()}</ownerId>
    <groupSet/>"""
    return _xml(200, "RunInstancesResponse", inner)



_last_cleanup = [0.0]

def _cleanup_terminated():
    """Remove instances terminated >60s ago. Called at most once per 10 seconds."""
    now = time.time()
    if now - _last_cleanup[0] < 10:
        return
    _last_cleanup[0] = now
    stale = [k for k, v in _instances.items()
             if v["State"]["Name"] == "terminated"
             and now - v.get("_terminated_at", 0) > 60]
    for k in stale:
        inst = _instances.pop(k, None)
        if inst and inst.get("VmManager") == "docker":
            _vm_remove_container(inst)


def _describe_instances(p):
    filter_ids = _parse_member_list(p, "InstanceId")
    filters = _parse_filters(p)

    _cleanup_terminated()

    if filter_ids:
        for iid in filter_ids:
            # AWS validates the ID format before checking existence —
            # evidence: real AWS wire capture answered
            # InvalidInstanceID.Malformed for a non-hex id.
            if not _INSTANCE_ID_RE.match(iid):
                return _error("InvalidInstanceID.Malformed", f'Invalid id: "{iid}"', 400)
            if iid not in _instances:
                return _error("InvalidInstanceID.NotFound", f"The instance ID '{iid}' does not exist", 400)

    if _docker_touched():
        # Before the filters run, so an instance-state-name filter sees the
        # reconciled state. DescribeInstances is dispatched off the loop
        # whenever an image is registered, so the container inspects cannot
        # stall the server.
        _vm_reconcile_running(list(_instances.values()))

    results = []
    for inst in _instances.values():
        if filter_ids and inst["InstanceId"] not in filter_ids:
            continue
        if not _matches_filters(inst, filters):
            continue
        results.append(inst)

    next_xml = ""
    if not filter_ids:
        results, next_xml = _page(p, results)
    items = "".join(
        f"""<item>
            <reservationId>r-{inst['InstanceId'][2:]}</reservationId>
            <ownerId>{get_account_id()}</ownerId>
            <groupSet/>
            <instancesSet>{_instance_xml(inst)}</instancesSet>
        </item>"""
        for inst in results
    )
    return _xml(200, "DescribeInstancesResponse", f"<reservationSet>{items}</reservationSet>{next_xml}")


def _describe_instance_status(p):
    filter_ids = _parse_member_list(p, "InstanceId")
    raw = p.get("IncludeAllInstances", "false")
    if isinstance(raw, list):
        raw = raw[0] if raw else "false"
    include_all = raw.lower() == "true"

    results = []
    for iid, inst in _instances.items():
        if filter_ids and iid not in filter_ids:
            continue
        state = inst["State"]["Name"]
        if not include_all and state != "running":
            continue
        az = inst.get("Placement", {}).get("AvailabilityZone", "us-east-1a")
        results.append(f"""<item>
            <instanceId>{_esc(str(iid))}</instanceId>
            <availabilityZone>{_esc(str(az))}</availabilityZone>
            <instanceState>
                <code>{_esc(str(inst['State']['Code']))}</code>
                <name>{_esc(str(state))}</name>
            </instanceState>
            <systemStatus>
                <status>ok</status>
                <details><item><name>reachability</name><status>passed</status></item></details>
            </systemStatus>
            <instanceStatus>
                <status>ok</status>
                <details><item><name>reachability</name><status>passed</status></item></details>
            </instanceStatus>
        </item>""")

    next_xml = ""
    if not filter_ids:
        results, next_xml = _page(p, results)
    items = "".join(results)
    return _xml(200, "DescribeInstanceStatusResponse",
                f"<instanceStatusSet>{items}</instanceStatusSet>{next_xml}")


def _associate_iam_instance_profile(p):
    instance_id = _p(p, "InstanceId")
    if instance_id not in _instances:
        return _error(
            "InvalidInstanceID.NotFound",
            f"The instance ID '{instance_id}' does not exist",
            400,
        )

    iam_profile, err = _resolve_iam_instance_profile(
        iam_arn=_p(p, "IamInstanceProfile.Arn"),
        iam_name=_p(p, "IamInstanceProfile.Name"),
        allow_missing=False,
    )
    if err:
        return err
    if not iam_profile:
        return _error("MissingParameter", "IamInstanceProfile is required", 400)

    _sync_iam_instance_profile_associations()
    assoc = _find_active_iam_instance_profile_association(instance_id)
    if assoc:
        if assoc.get("IamInstanceProfile") == iam_profile:
            return _xml(
                200,
                "AssociateIamInstanceProfileResponse",
                _iam_instance_profile_association_xml(
                    assoc, tag="iamInstanceProfileAssociation"
                ),
            )
        return _error(
            "IncorrectState",
            f"Instance '{instance_id}' already has an IAM instance profile association",
            400,
        )

    assoc = _upsert_iam_instance_profile_association(instance_id, iam_profile)
    return _xml(
        200,
        "AssociateIamInstanceProfileResponse",
        _iam_instance_profile_association_xml(
            assoc, tag="iamInstanceProfileAssociation"
        ),
    )


def _describe_iam_instance_profile_associations(p):
    _cleanup_terminated()
    _sync_iam_instance_profile_associations()

    association_ids = _parse_member_list(p, "AssociationId")
    filters = _parse_filters(p)

    items = []
    for assoc in _iam_instance_profile_associations.values():
        if association_ids and assoc["AssociationId"] not in association_ids:
            continue
        if not _matches_iam_instance_profile_association_filters(assoc, filters):
            continue
        items.append(_iam_instance_profile_association_xml(assoc))

    items, next_xml = _page(p, items, (5, 1000))
    return _xml(
        200,
        "DescribeIamInstanceProfileAssociationsResponse",
        f"<iamInstanceProfileAssociationSet>{''.join(items)}</iamInstanceProfileAssociationSet>{next_xml}",
    )


def _disassociate_iam_instance_profile(p):
    assoc_id = _p(p, "AssociationId")
    _sync_iam_instance_profile_associations()
    assoc = _iam_instance_profile_associations.get(assoc_id)
    if not assoc:
        return _error(
            "InvalidAssociationID.NotFound",
            f"Association '{assoc_id}' not found",
            400,
        )

    _mark_iam_instance_profile_association_disassociated(assoc)
    return _xml(
        200,
        "DisassociateIamInstanceProfileResponse",
        _iam_instance_profile_association_xml(
            assoc, tag="iamInstanceProfileAssociation"
        ),
    )


def _replace_iam_instance_profile_association(p):
    assoc_id = _p(p, "AssociationId")
    _sync_iam_instance_profile_associations()
    assoc = _iam_instance_profile_associations.get(assoc_id)
    if not assoc:
        return _error(
            "InvalidAssociationID.NotFound",
            f"Association '{assoc_id}' not found",
            400,
        )

    instance_id = assoc["InstanceId"]
    inst = _instances.get(instance_id)
    if not inst or inst["State"]["Name"] == "terminated":
        return _error(
            "InvalidInstanceID.NotFound",
            f"The instance ID '{instance_id}' does not exist",
            400,
        )

    iam_profile, err = _resolve_iam_instance_profile(
        iam_arn=_p(p, "IamInstanceProfile.Arn"),
        iam_name=_p(p, "IamInstanceProfile.Name"),
        allow_missing=False,
    )
    if err:
        return err
    if not iam_profile:
        return _error("MissingParameter", "IamInstanceProfile is required", 400)

    assoc = _upsert_iam_instance_profile_association(
        instance_id,
        iam_profile,
        association_id=assoc_id,
        state="associated",
    )
    return _xml(
        200,
        "ReplaceIamInstanceProfileAssociationResponse",
        _iam_instance_profile_association_xml(
            assoc, tag="iamInstanceProfileAssociation"
        ),
    )


def _terminate_instances(p):
    ids = _parse_member_list(p, "InstanceId")
    _sync_iam_instance_profile_associations()
    for iid in ids:
        if iid not in _instances:
            return _error("InvalidInstanceID.NotFound", f"The instance ID '{iid}' does not exist", 400)
    items = ""
    for iid in ids:
        inst = _instances.get(iid)
        if inst:
            prev = inst["State"].copy()
            inst["State"] = {"Code": 48, "Name": "terminated"}
            inst["_terminated_at"] = time.time()
            _release_instance_addresses(inst)
            if inst.get("VmManager") == "docker":
                _vm_remove_container(inst)
            assoc = _find_active_iam_instance_profile_association(iid)
            if assoc:
                _mark_iam_instance_profile_association_disassociated(assoc)
            items += f"""<item>
                <instanceId>{_esc(str(iid))}</instanceId>
                <previousState><code>{_esc(str(prev['Code']))}</code><name>{_esc(str(prev['Name']))}</name></previousState>
                <currentState><code>48</code><name>terminated</name></currentState>
            </item>"""
    return _xml(200, "TerminateInstancesResponse", f"<instancesSet>{items}</instancesSet>")


def _stop_instances(p):
    ids = _parse_member_list(p, "InstanceId")
    for iid in ids:
        if iid not in _instances:
            return _error("InvalidInstanceID.NotFound", f"The instance ID '{iid}' does not exist", 400)
    for iid in ids:
        # AWS: "you can't stop an instance that's instance store-backed". A
        # container-backed instance has no persistent root disk, so there is
        # nothing a stop could preserve.
        if _instances[iid].get("RootDeviceType") == "instance-store":
            return _error("UnsupportedOperation",
                          f"You can't stop the instance '{iid}' because it is an "
                          "instance store-backed instance", 400)
    items = ""
    for iid in ids:
        inst = _instances.get(iid)
        if inst:
            prev = inst["State"].copy()
            inst["State"] = {"Code": 80, "Name": "stopped"}
            if not _instance_elastic_ip(iid):
                _set_public_ip(inst, None)
            items += f"""<item>
                <instanceId>{_esc(str(iid))}</instanceId>
                <previousState><code>{_esc(str(prev['Code']))}</code><name>{_esc(str(prev['Name']))}</name></previousState>
                <currentState><code>80</code><name>stopped</name></currentState>
            </item>"""
    return _xml(200, "StopInstancesResponse", f"<instancesSet>{items}</instancesSet>")


def _start_instances(p):
    ids = _parse_member_list(p, "InstanceId")
    for iid in ids:
        if iid not in _instances:
            return _error("InvalidInstanceID.NotFound", f"The instance ID '{iid}' does not exist", 400)
    for iid in ids:
        # The counterpart of the stop refusal: an instance-store backed instance
        # has no root disk to bring back, so AWS has no start for it either.
        if _instances[iid].get("RootDeviceType") == "instance-store":
            return _error("UnsupportedOperation",
                          f"You can't start the instance '{iid}' because it is an "
                          "instance store-backed instance", 400)
    items = ""
    for iid in ids:
        inst = _instances.get(iid)
        if inst:
            prev = inst["State"].copy()
            inst["State"] = {"Code": 16, "Name": "running"}
            if not inst.get("PublicIpAddress"):
                _set_public_ip(inst, _random_ip("54."))
            items += f"""<item>
                <instanceId>{_esc(str(iid))}</instanceId>
                <previousState><code>{_esc(str(prev['Code']))}</code><name>{_esc(str(prev['Name']))}</name></previousState>
                <currentState><code>16</code><name>running</name></currentState>
            </item>"""
    return _xml(200, "StartInstancesResponse", f"<instancesSet>{items}</instancesSet>")


def _reboot_instances(p):
    ids = _parse_member_list(p, "InstanceId")
    for iid in ids:
        if iid not in _instances:
            return _error("InvalidInstanceID.NotFound",
                          f"The instance ID '{iid}' does not exist", 400)
    for iid in ids:
        inst = _instances.get(iid)
        if inst and inst.get("VmManager") == "docker":
            container = _vm_get_container(inst)
            if container is not None:
                try:
                    container.restart(timeout=10)
                    # A container's IP can change across a restart.
                    _vm_apply_container_ip(inst, container,
                                           _get_ministack_network(_get_docker()))
                    inst["_ssm_managed"] = _probe_shell(container)
                except Exception as e:
                    logger.warning("EC2: could not restart container for %s: %s", iid, e)
    return _xml(200, "RebootInstancesResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# Images (AMIs) — stub
# ---------------------------------------------------------------------------

# (ami_id, name, description, platform, root_device_name)
# platform: "windows" or "" (Linux/Unix — matches AWS's empty-field behaviour)
# root_device_name: Windows AMIs use /dev/sda1, Linux HVM uses /dev/xvda.
# (ami_id, name, description, platform, root_device, owner_id, owner_alias).
# Owner ids are the real publishing accounts — 137112412989 (Amazon Linux),
# 801119661308 (Windows), 099720109477 (Canonical) — with ImageOwnerAlias
# "amazon" on the Amazon-published pair and none on Canonical's, exactly as
# DescribeImages reports them on AWS. That is what makes Owners=["amazon"]
# (Terraform's aws_ami data source) select the same images it selects there.
_STUB_AMIS = [
    ("ami-0abcdef1234567890", "amzn2-ami-hvm-2.0.20231116.0-x86_64-gp2", "Amazon Linux 2", "", "/dev/xvda", "137112412989", "amazon"),
    ("ami-0c2023a1b2c3d4e5f", "al2023-ami-2023.6.20241010.0-kernel-6.1-x86_64", "Amazon Linux 2023 AMI", "", "/dev/xvda", "137112412989", "amazon"),
    ("ami-0123456789abcdef0", "ubuntu/images/hvm-ssd/ubuntu-22.04-amd64-server", "Ubuntu 22.04", "", "/dev/xvda", "099720109477", None),
    ("ami-0fedcba9876543210", "Windows_Server-2022-English-Full-Base", "Windows Server 2022", "windows", "/dev/sda1", "801119661308", "amazon"),
]


_IMAGE_OPTION_MEMBERS = ("KernelId", "RamdiskId", "SriovNetSupport", "BootMode", "TpmSupport", "ImdsSupport")


def _image_options_xml(view):
    out = ""
    if "EnaSupport" in view:
        out += f"<enaSupport>{'true' if view['EnaSupport'] else 'false'}</enaSupport>"
    for member in _IMAGE_OPTION_MEMBERS:
        if view.get(member):
            tag = member[0].lower() + member[1:]
            out += f"<{tag}>{_esc(view[member])}</{tag}>"
    return out


def _image_view(image):
    """Registered image as the flat shape the filter and renderer share."""
    root_type = image.get("RootDeviceType") or ("instance-store" if image.get("ImageLocation") else "ebs")
    default_desc = (f"Container-backed AMI ({image['ImageLocation']})"
                    if image.get("ImageLocation") else "Snapshot-backed AMI")
    return {
        "ImageId": image["ImageId"],
        "Name": image["Name"],
        "Description": image["Description"] or default_desc,
        "Platform": "",
        "RootDeviceType": root_type,
        "RootDeviceName": image["RootDeviceName"],
        "BlockDeviceMappings": image.get("BlockDeviceMappings") or [],
        "Architecture": image["Architecture"],
        "VirtualizationType": image["VirtualizationType"],
        "OwnerId": image.get("OwnerId") or get_account_id(),
        # An AMI is public exactly when its launch permissions carry the
        # ``all`` group, as on AWS.
        "IsPublic": ("true" if any(perm.get("Group") == "all"
                                   for perm in image.get("LaunchPermissions") or [])
                     else "false"),
        "LaunchPermissions": image.get("LaunchPermissions") or [],
        "Backed": True,
        **{k: image[k] for k in ("EnaSupport",) + _IMAGE_OPTION_MEMBERS if k in image},
    }


def _stub_image_view(ami_id, name, desc, platform, root_device, owner_id, owner_alias):
    return {
        "ImageId": ami_id,
        "Name": name,
        "Description": desc,
        "Platform": platform,
        "RootDeviceType": "ebs",
        "RootDeviceName": root_device,
        "BlockDeviceMappings": [],
        "Architecture": "x86_64",
        "VirtualizationType": "hvm",
        "OwnerId": owner_id,
        "ImageOwnerAlias": owner_alias,
        "IsPublic": "true",
        "Backed": False,
    }


def _image_matches_filters(view, filters):
    for name, values in filters.items():
        if name == "image-id":
            actual = [view["ImageId"]]
        elif name == "name":
            actual = [view["Name"]]
        elif name == "description":
            actual = [view["Description"]]
        elif name == "owner-id":
            actual = [view["OwnerId"]]
        elif name == "owner-alias":
            actual = [view.get("ImageOwnerAlias") or ""]
        elif name == "architecture":
            actual = [view["Architecture"]]
        elif name == "virtualization-type":
            actual = [view["VirtualizationType"]]
        elif name == "root-device-name":
            actual = [view["RootDeviceName"]]
        elif name == "root-device-type":
            actual = [view["RootDeviceType"]]
        elif name == "state":
            actual = ["available"]
        elif name == "is-public":
            actual = [view["IsPublic"]]
        elif name == "platform":
            actual = [view["Platform"]]
        elif name == "tag-key":
            actual = [t["Key"] for t in _tags.get(view["ImageId"], [])]
        elif name.startswith("tag:"):
            key = name[4:]
            actual = [t["Value"] for t in _tags.get(view["ImageId"], []) if t["Key"] == key]
        else:
            continue  # unknown filter names are ignored, as elsewhere in EC2
        if not any(_filter_value_matches(a, values) for a in actual):
            return False
    return True


def _filter_value_matches(actual, values):
    for v in values:
        if "*" in v or "?" in v:
            if re.fullmatch(re.escape(v).replace(r"\*", ".*").replace(r"\?", "."), actual or ""):
                return True
        elif actual == v:
            return True
    return False


def _image_bdm_xml(view):
    """An instance-store AMI has no EBS root volume, so it emits no mapping —
    which is also what tells Terraform not to resolve a root device from it."""
    if view["RootDeviceType"] != "ebs":
        return ""
    mappings = view["BlockDeviceMappings"]
    if not mappings:
        # RootDeviceName + BlockDeviceMappings are required by Terraform's AWS
        # provider on aws_instance — it resolves them from DescribeImages before
        # RunInstances and fails with "finding Root Device Name for AMI" if absent.
        mappings = [{"DeviceName": view["RootDeviceName"],
                     "Ebs": {"VolumeSize": "8", "VolumeType": "gp2",
                             "DeleteOnTermination": "true"}}]
    items = ""
    for m in mappings:
        ebs = m.get("Ebs") or {}
        snapshot = (f"<snapshotId>{_esc(ebs['SnapshotId'])}</snapshotId>"
                    if ebs.get("SnapshotId") else "")
        items += f"""<item>
                    <deviceName>{_esc(m['DeviceName'])}</deviceName>
                    <ebs>
                        {snapshot}
                        <volumeSize>{_esc(str(ebs.get('VolumeSize', '8')))}</volumeSize>
                        <volumeType>{_esc(str(ebs.get('VolumeType', 'gp2')))}</volumeType>
                        <deleteOnTermination>{_esc(str(ebs.get('DeleteOnTermination', 'true')))}</deleteOnTermination>
                    </ebs>
                </item>"""
    return f"<blockDeviceMapping>{items}</blockDeviceMapping>"


def _image_owner_matches(view, owners):
    """Owner.N: "a combination of AWS account IDs, self, amazon, aws-backup-vault, and
    aws-marketplace". A registered image belongs to the calling account (matched by id or
    ``self``); the seeded public images carry their real publishing account and, for the
    Amazon-published ones, the ``amazon`` alias — so ``Owners=["amazon"]`` selects them as
    it does on AWS."""
    account = get_account_id()
    for o in owners:
        if o == view["OwnerId"]:
            return True
        if o == "self" and view["OwnerId"] == account:
            return True
        if o == view.get("ImageOwnerAlias"):
            return True
    return False


def _image_executable_by_matches(view, users):
    """ExecutableBy.N: "Specify an AWS account ID, self (the sender of the request), or all
    (public AMIs)." ``all`` selects public images; ``self`` or an account ID selects images
    whose launch permissions name that account explicitly."""
    perms = view.get("LaunchPermissions") or []
    perm_users = {perm.get("UserId") for perm in perms if perm.get("UserId")}
    account = get_account_id()
    for u in users:
        if u == "all" and view["IsPublic"] == "true":
            return True
        if u == "self" and account in perm_users:
            return True
        if u in perm_users:
            return True
    return False


def _describe_images(p):
    filter_ids = _parse_member_list(p, "ImageId")
    owners = _parse_member_list(p, "Owner")
    executable_by = _parse_member_list(p, "ExecutableBy")
    filters = _parse_filters(p)
    # Registered images first: those are the ones that actually boot. The stubs
    # stay so a workload naming one keeps launching a metadata-only instance.
    # Visibility matches AWS: the caller's own images, plus other accounts'
    # images in this region whose launch permissions name the caller (or the
    # ``all`` group). A shared image keeps its owner's OwnerId.
    account = get_account_id()
    region = get_region()
    visible = []
    for (img_account, img_region, _key), img in _images.all_items():
        if img_region != region:
            continue
        if img_account == account:
            visible.append(img)
            continue
        perms = img.get("LaunchPermissions") or []
        if any(perm.get("Group") == "all" or perm.get("UserId") == account
               for perm in perms):
            visible.append(img)
    views = [_image_view(img) for img in visible]
    seen = {v["ImageId"] for v in views}
    views += [_stub_image_view(*stub) for stub in _STUB_AMIS if stub[0] not in seen]

    views = [
        view for view in views
        if (not filter_ids or view["ImageId"] in filter_ids)
        and (not owners or _image_owner_matches(view, owners))
        and (not executable_by or _image_executable_by_matches(view, executable_by))
        and (not filters or _image_matches_filters(view, filters))
    ]
    views, next_xml = _page(p, views)
    items = ""
    for view in views:
        # RootDeviceName + BlockDeviceMappings are required by Terraform's AWS
        # provider on aws_instance — it resolves them from DescribeImages before
        # RunInstances and fails with "finding Root Device Name for AMI" if absent.
        platform_xml = f"<platform>{_esc(str(view['Platform']))}</platform>" if view["Platform"] else ""
        owner_alias_xml = (
            f"<imageOwnerAlias>{_esc(str(view['ImageOwnerAlias']))}</imageOwnerAlias>"
            if view.get("ImageOwnerAlias") else ""
        )
        tag_items = "".join(
            f"<item><key>{_esc(t['Key'])}</key><value>{_esc(t.get('Value', ''))}</value></item>"
            for t in _tags.get(view["ImageId"], []))
        tag_xml = f"<tagSet>{tag_items}</tagSet>" if tag_items else ""
        items += f"""<item>
            <imageId>{_esc(str(view['ImageId']))}</imageId>
            <imageLocation>{_esc(view['Name'])}</imageLocation>
            <imageState>available</imageState>
            <imageOwnerId>{_esc(str(view['OwnerId']))}</imageOwnerId>
            {owner_alias_xml}
            <isPublic>{_esc(str(view['IsPublic']))}</isPublic>
            <architecture>{_esc(str(view['Architecture']))}</architecture>
            <imageType>machine</imageType>
            <name>{_esc(view['Name'])}</name>
            <description>{_esc(view['Description'])}</description>
            {platform_xml}
            <rootDeviceType>{_esc(str(view['RootDeviceType']))}</rootDeviceType>
            <rootDeviceName>{_esc(str(view['RootDeviceName']))}</rootDeviceName>
            {_image_bdm_xml(view)}
            <virtualizationType>{_esc(str(view['VirtualizationType']))}</virtualizationType>
            <hypervisor>xen</hypervisor>
            {_image_options_xml(view)}
            {tag_xml}
        </item>"""
    return _xml(200, "DescribeImagesResponse", f"<imagesSet>{items}</imagesSet>{next_xml}")


# ---------------------------------------------------------------------------
# Security Groups
# ---------------------------------------------------------------------------

def _security_group_arn(sg_id):
    return f"arn:aws:ec2:{get_region()}:{get_account_id()}:security-group/{sg_id}"


def _create_security_group(p):
    name = _p(p, "GroupName")
    desc = _p(p, "GroupDescription") or name
    vpc_id = _p(p, "VpcId") or _DEFAULT_VPC_ID
    if not name:
        return _error("MissingParameter", "GroupName is required", 400)

    for sg in _security_groups.values():
        if sg["GroupName"] == name and sg["VpcId"] == vpc_id:
            return _error("InvalidGroup.Duplicate",
                          f"The security group '{name}' already exists", 400)

    sg_id = _new_sg_id()
    _security_groups[sg_id] = {
        "GroupId": sg_id,
        "GroupName": name,
        "Description": desc,
        "VpcId": vpc_id,
        "OwnerId": get_account_id(),
        "IpPermissions": [],
        "IpPermissionsEgress": [
            {"IpProtocol": "-1", "IpRanges": [{"CidrIp": "0.0.0.0/0"}],
             "Ipv6Ranges": [], "PrefixListIds": [], "UserIdGroupPairs": []},
        ],
    }
    _parse_tag_specs(p, "security-group", sg_id)
    return _xml(200, "CreateSecurityGroupResponse",
                f"<return>true</return><groupId>{_esc(str(sg_id))}</groupId><securityGroupArn>{_esc(str(_security_group_arn(sg_id)))}</securityGroupArn>")


def _delete_security_group(p):
    sg_id = _p(p, "GroupId")
    if sg_id and sg_id in _security_groups:
        # Block deletion of default security group
        if _security_groups[sg_id]["GroupName"] == "default":
            return _error("CannotDelete",
                          f"the specified group: \"{sg_id}\" name: \"default\" cannot be deleted by a user", 400)
        del _security_groups[sg_id]
    elif sg_id:
        return _error("InvalidGroup.NotFound",
                      f"The security group '{sg_id}' does not exist", 400)
    group_id_xml = f"<groupId>{_esc(str(sg_id))}</groupId>" if sg_id else ""
    return _xml(200, "DeleteSecurityGroupResponse", f"<return>true</return>{group_id_xml}")


def _describe_security_groups(p):
    filter_ids = _parse_member_list(p, "GroupId")
    filters = _parse_filters(p)
    # GroupName addresses the default VPC only (botocore DescribeSecurityGroups).
    for name in _parse_member_list(p, "GroupName"):
        match = next((g["GroupId"] for g in _security_groups.values()
                      if g.get("GroupName") == name and g.get("VpcId") == _DEFAULT_VPC_ID), None)
        if match is None:
            return _error("InvalidGroup.NotFound",
                          f"The security group '{name}' does not exist in default VPC '{_DEFAULT_VPC_ID}'", 400)
        filter_ids.append(match)
    if filter_ids:
        for gid in filter_ids:
            if gid in _security_groups:
                continue
            if _is_malformed_security_group_id(gid):
                return _error("InvalidGroupId.Malformed", f'Invalid id: "{gid}"', 400)
            if gid not in _security_groups:
                return _error("InvalidGroup.NotFound", f"The security group '{gid}' does not exist", 400)
    items = []
    for sg in _security_groups.values():
        if filter_ids and sg["GroupId"] not in filter_ids:
            continue
        if not _resource_matches_tag_filters(sg["GroupId"], filters):
            continue
        vpc_filter = filters.get("vpc-id", [])
        if vpc_filter and sg.get("VpcId", "") not in vpc_filter:
            continue
        name_filter = filters.get("group-name", [])
        if name_filter and sg.get("GroupName", "") not in name_filter:
            continue
        items.append(_sg_xml(sg))
    items, next_xml = _page(p, items, (5, 1000))
    return _xml(200, "DescribeSecurityGroupsResponse",
                f"<securityGroupInfo>{''.join(items)}</securityGroupInfo>{next_xml}")


def _sg_rule_id(sg_id, is_egress, rule):
    """Stable, content-derived SecurityGroupRuleId.

    Real AWS assigns a durable ``sgr-*`` id at authorize time, and Terraform's
    ``aws_vpc_security_group_ingress_rule`` tracks that id across refreshes. An
    index-based id shifts when any earlier rule is revoked, so a later
    DescribeSecurityGroupRules by id returns nothing -- issue #1121. Deriving the
    id from the rule's content keeps it stable regardless of list position or
    process restarts, and identical between Authorize and Describe.
    """

    # Keep the assigned rule id stable once present. Updates to (ports, CIDR,
    # protocol, etc) should not change identity.
    if rule.get("SecurityGroupRuleId"):
        return rule["SecurityGroupRuleId"]

    direction = "egress" if is_egress else "ingress"
    parts = [
        sg_id,
        direction,
        str(rule.get("IpProtocol", "-1")),
        str(rule.get("FromPort", -1)),
        str(rule.get("ToPort", -1)),
    ]
    for cidr in rule.get("IpRanges", []):
        parts.append("v4:" + (cidr.get("CidrIp", "") if isinstance(cidr, dict) else str(cidr)))
    for cidr6 in rule.get("Ipv6Ranges", []):
        parts.append("v6:" + (cidr6.get("CidrIpv6", "") if isinstance(cidr6, dict) else str(cidr6)))
    for pair in rule.get("UserIdGroupPairs", []):
        parts.append("g:" + (pair.get("GroupId", "") if isinstance(pair, dict) else str(pair)))
    for prefix in rule.get("PrefixListIds", []):
        parts.append("p:" + (prefix.get("PrefixListId", "") if isinstance(prefix, dict) else str(prefix)))
    digest = hashlib.sha1("|".join(parts).encode()).hexdigest()[:17]
    return f"sgr-{digest}"


def _sg_rule_arn(rule_id):
    return f"arn:aws:ec2:{get_region()}:{get_account_id()}:security-group-rule/{rule_id}"


def _sg_rule_tag_suffix(rule_id):
    """AWS returns securityGroupRuleArn and a tagSet on every rule. Tags are
    keyed by the content-derived rule id in the shared ``_tags`` store (set at
    authorize time or via CreateTags on the sgr- id)."""
    suffix = f"<securityGroupRuleArn>{_esc(str(_sg_rule_arn(rule_id)))}</securityGroupRuleArn>"
    tags = _tags.get(rule_id) or []
    if tags:
        tag_items = "".join(
            f"<item><key>{_esc(t['Key'])}</key><value>{_esc(t.get('Value', ''))}</value></item>"
            for t in tags
        )
        suffix += f"<tagSet>{tag_items}</tagSet>"
    return suffix


def _sg_rule_description(rule):
    # Prefer an explicitly stored top-level description. Nested descriptions are
    # a fallback for rules created from IpPermissions-only requests.
    if rule.get("Description"):
        return rule["Description"]

    for key in ("IpRanges", "Ipv6Ranges", "PrefixListIds", "UserIdGroupPairs"):
        for entry in rule.get(key, []):
            if isinstance(entry, dict) and entry.get("Description"):
                return entry["Description"]
    return ""


def _sg_rule_xml(sg_id, rule, is_egress=False):
    """Build <securityGroupRuleSet> items for Authorize responses (provider v6)."""
    rule_id = _sg_rule_id(sg_id, is_egress, rule)
    suffix = _sg_rule_tag_suffix(rule_id)
    desc = _sg_rule_description(rule)
    desc_xml = f"<description>{_esc(desc)}</description>" if desc else ""
    items = ""
    for cidr in rule.get("IpRanges", []):
        items += (f"<item>"
                  f"<securityGroupRuleId>{_esc(str(rule_id))}</securityGroupRuleId>"
                  f"<groupId>{_esc(str(sg_id))}</groupId>"
                  f"<groupOwnerId>{get_account_id()}</groupOwnerId>"
                  f"<isEgress>{'true' if is_egress else 'false'}</isEgress>"
                  f"<ipProtocol>{_esc(str(rule.get('IpProtocol', '-1')))}</ipProtocol>"
                  f"<fromPort>{_esc(str(rule.get('FromPort', -1)))}</fromPort>"
                  f"<toPort>{_esc(str(rule.get('ToPort', -1)))}</toPort>"
                  f"<cidrIpv4>{_esc(str(cidr.get('CidrIp', '')))}</cidrIpv4>"
                  f"{desc_xml}"
                  f"{suffix}"
                  f"</item>")
    for cidr6 in rule.get("Ipv6Ranges", []):
        items += (f"<item>"
                  f"<securityGroupRuleId>{_esc(str(rule_id))}</securityGroupRuleId>"
                  f"<groupId>{_esc(str(sg_id))}</groupId>"
                  f"<groupOwnerId>{get_account_id()}</groupOwnerId>"
                  f"<isEgress>{'true' if is_egress else 'false'}</isEgress>"
                  f"<ipProtocol>{_esc(str(rule.get('IpProtocol', '-1')))}</ipProtocol>"
                  f"<fromPort>{_esc(str(rule.get('FromPort', -1)))}</fromPort>"
                  f"<toPort>{_esc(str(rule.get('ToPort', -1)))}</toPort>"
                  f"<cidrIpv6>{_esc(str(cidr6.get('CidrIpv6', '')))}</cidrIpv6>"
                  f"{desc_xml}"
                  f"{suffix}"
                  f"</item>")
    for prefix in rule.get("PrefixListIds", []):
        prefix_id = prefix.get("PrefixListId", "") if isinstance(prefix, dict) else str(prefix)
        items += (f"<item>"
                  f"<securityGroupRuleId>{_esc(str(rule_id))}</securityGroupRuleId>"
                  f"<groupId>{_esc(str(sg_id))}</groupId>"
                  f"<groupOwnerId>{get_account_id()}</groupOwnerId>"
                  f"<isEgress>{'true' if is_egress else 'false'}</isEgress>"
                  f"<ipProtocol>{_esc(str(rule.get('IpProtocol', '-1')))}</ipProtocol>"
                  f"<fromPort>{_esc(str(rule.get('FromPort', -1)))}</fromPort>"
                  f"<toPort>{_esc(str(rule.get('ToPort', -1)))}</toPort>"
                  f"<prefixListId>{_esc(prefix_id)}</prefixListId>"
                  f"{desc_xml}"
                  f"{suffix}"
                  f"</item>")
    for pair in rule.get("UserIdGroupPairs", []):
        ref_gid = pair.get("GroupId", "") if isinstance(pair, dict) else str(pair)
        items += (f"<item>"
                  f"<securityGroupRuleId>{_esc(str(rule_id))}</securityGroupRuleId>"
                  f"<groupId>{_esc(str(sg_id))}</groupId>"
                  f"<groupOwnerId>{get_account_id()}</groupOwnerId>"
                  f"<isEgress>{'true' if is_egress else 'false'}</isEgress>"
                  f"<ipProtocol>{_esc(str(rule.get('IpProtocol', '-1')))}</ipProtocol>"
                  f"<fromPort>{_esc(str(rule.get('FromPort', -1)))}</fromPort>"
                  f"<toPort>{_esc(str(rule.get('ToPort', -1)))}</toPort>"
                  f"<referencedGroupInfo>"
                  f"<groupId>{_esc(str(ref_gid))}</groupId>"
                  f"<userId>{get_account_id()}</userId>"
                  f"</referencedGroupInfo>"
                  f"{desc_xml}"
                  f"{suffix}"
                  f"</item>")
    if not items:
        # No CIDR ranges — still return the rule (e.g. referenced group)
        items = (f"<item>"
                 f"<securityGroupRuleId>{_esc(str(rule_id))}</securityGroupRuleId>"
                 f"<groupId>{_esc(str(sg_id))}</groupId>"
                 f"<groupOwnerId>{get_account_id()}</groupOwnerId>"
                 f"<isEgress>{'true' if is_egress else 'false'}</isEgress>"
                 f"<ipProtocol>{_esc(str(rule.get('IpProtocol', '-1')))}</ipProtocol>"
                 f"<fromPort>{_esc(str(rule.get('FromPort', -1)))}</fromPort>"
                 f"<toPort>{_esc(str(rule.get('ToPort', -1)))}</toPort>"
                 f"{desc_xml}"
                 f"{suffix}"
                 f"</item>")
    return items


def _revoked_sg_rule_xml(sg_id, rule, is_egress=False):
    rule_id = _sg_rule_id(sg_id, is_egress, rule)

    def _item(extra_xml=""):
        # A rule stored without ports (IpProtocol -1) is reported as -1/-1, as
        # in DescribeSecurityGroupRules.
        from_port = f"<fromPort>{_esc(str(rule.get('FromPort', -1)))}</fromPort>"
        to_port = f"<toPort>{_esc(str(rule.get('ToPort', -1)))}</toPort>"
        return (
            "<item>"
            f"<securityGroupRuleId>{_esc(str(rule_id))}</securityGroupRuleId>"
            f"<groupId>{_esc(str(sg_id))}</groupId>"
            f"<isEgress>{'true' if is_egress else 'false'}</isEgress>"
            f"<ipProtocol>{_esc(str(rule.get('IpProtocol', '-1')))}</ipProtocol>"
            f"{from_port}{to_port}{extra_xml}"
            "</item>"
        )

    items = ""
    for cidr in rule.get("IpRanges", []):
        desc_xml = f"<description>{_esc(cidr['Description'])}</description>" if cidr.get("Description") else ""
        items += _item(f"<cidrIpv4>{_esc(str(cidr.get('CidrIp', '')))}</cidrIpv4>{desc_xml}")
    for cidr6 in rule.get("Ipv6Ranges", []):
        desc_xml = f"<description>{_esc(cidr6['Description'])}</description>" if cidr6.get("Description") else ""
        items += _item(f"<cidrIpv6>{_esc(str(cidr6.get('CidrIpv6', '')))}</cidrIpv6>{desc_xml}")
    for prefix in rule.get("PrefixListIds", []):
        if isinstance(prefix, dict):
            prefix_id = prefix.get("PrefixListId", "")
            desc_xml = f"<description>{_esc(prefix['Description'])}</description>" if prefix.get("Description") else ""
        else:
            prefix_id = prefix
            desc_xml = ""
        items += _item(f"<prefixListId>{_esc(str(prefix_id))}</prefixListId>{desc_xml}")
    for pair in rule.get("UserIdGroupPairs", []):
        ref_group_id = pair.get("GroupId", "") if isinstance(pair, dict) else str(pair)
        desc_xml = f"<description>{_esc(pair['Description'])}</description>" if isinstance(pair, dict) and pair.get("Description") else ""
        items += _item(f"<referencedGroupId>{_esc(str(ref_group_id))}</referencedGroupId>{desc_xml}")
    return items or _item()


def _strip_descriptions(rule):
    """Return a copy of rule with Description stripped from all range entries for comparison."""
    r = {
        k: v for k, v in dict(rule).items()
        if k not in ("SecurityGroupRuleId", "Description")
    }
    for key in ("IpRanges", "Ipv6Ranges", "PrefixListIds"):
        r[key] = [{k: v for k, v in entry.items() if k != "Description"} if isinstance(entry, dict) else entry
                  for entry in r.get(key, [])]
    return r


# botocore IpPermission.IpProtocol: -1 or a protocol number other than these allows all ports,
# "regardless of any port range you specify".
_PORTED_PROTOCOLS = frozenset(("tcp", "udp", "icmp", "icmpv6", "6", "17", "1", "58"))


def _ignores_ports(protocol):
    return str(protocol).lower() not in _PORTED_PROTOCOLS


def _rule_match_form(rule):
    """A copy of rule as SG rules are compared: no descriptions, no ports where the protocol ignores them."""
    r = _strip_descriptions(rule)
    if _ignores_ports(r.get("IpProtocol", "")):
        r.pop("FromPort", None)
        r.pop("ToPort", None)
    return r


def _rules_match(a, b):
    """Compare two SG rules ignoring Description fields (matches AWS behavior)."""
    return _rule_match_form(a) == _rule_match_form(b)


def _is_malformed_security_group_id(group_id):
    # EC2 applies additional opaque validation to some syntactically plausible
    # long ids. Keep captured AWS-malformed samples explicit so generated
    # MiniStack ids and valid missing-resource probes continue to work.
    return group_id in _KNOWN_MALFORMED_SECURITY_GROUP_IDS or not _SECURITY_GROUP_ID_RE.fullmatch(group_id or "")


def _sg_rule_tag_specifications(p):
    """Tags from a ``TagSpecification`` whose ResourceType is
    ``security-group-rule`` — how the AWS provider tags a rule at authorize
    time (aws_vpc_security_group_ingress_rule). They apply to every rule
    created by the call."""
    tags = []
    i = 1
    while _p(p, f"TagSpecification.{i}.ResourceType"):
        if _p(p, f"TagSpecification.{i}.ResourceType") == "security-group-rule":
            j = 1
            while _p(p, f"TagSpecification.{i}.Tag.{j}.Key"):
                tags.append({
                    "Key": _p(p, f"TagSpecification.{i}.Tag.{j}.Key"),
                    "Value": _p(p, f"TagSpecification.{i}.Tag.{j}.Value", ""),
                })
                j += 1
        i += 1
    return tags


def _authorize_sg_ingress(p):
    sg_id = _p(p, "GroupId")
    sg = _security_groups.get(sg_id)
    if not sg:
        return _error("InvalidGroup.NotFound", f"Security group {sg_id} not found", 400)
    rules = _parse_ip_permissions(p, "IpPermissions")
    rule_tags = _sg_rule_tag_specifications(p)
    rule_items = ""
    for r in rules:
        r.setdefault("SecurityGroupRuleId", _sg_rule_id(sg_id, False, r))
        # Idempotent: skip rules that already exist (matches egress behavior and avoids
        # Terraform InvalidPermission.Duplicate when the provider re-authorizes unchanged rules).
        # An already-present rule is not re-appended, but it must still be echoed in
        # securityGroupRuleSet: the AWS provider reads SecurityGroupRules[0] with no
        # length check, so an empty set panics it. Echo the stored rule so the caller
        # gets the id that DescribeSecurityGroupRules will report.
        existing = next((e for e in sg["IpPermissions"] if _rules_match(r, e)), None)
        if existing is None:
            sg["IpPermissions"].append(r)
            if rule_tags:
                _tags[_sg_rule_id(sg_id, False, r)] = list(rule_tags)
            rule_items += _sg_rule_xml(sg_id, r, is_egress=False)
        else:
            rule_items += _sg_rule_xml(sg_id, existing, is_egress=False)
    return _xml(200, "AuthorizeSecurityGroupIngressResponse",
                f"<return>true</return><securityGroupRuleSet>{rule_items}</securityGroupRuleSet>")


def _revoke_sg_rules_by_id(sg, sg_id, rule_ids, is_egress):
    """Revoke rules addressed by ``SecurityGroupRuleId.N`` (how the AWS provider's
    aws_vpc_security_group_ingress_rule revokes). AWS validates every id before
    revoking anything: one unknown id rejects the whole call, so a partial revoke
    never happens. Returns ``(revoked_rules, error_response)``."""
    key = "IpPermissionsEgress" if is_egress else "IpPermissions"
    known = {_sg_rule_id(sg_id, is_egress, r) for r in sg[key]}
    for rule_id in rule_ids:
        if rule_id not in known:
            return None, _error(
                "InvalidSecurityGroupRuleId.NotFound",
                f"The security group rule '{rule_id}' does not exist",
                400,
            )
    wanted = set(rule_ids)
    revoked = []
    remaining = []
    for existing in sg[key]:
        if _sg_rule_id(sg_id, is_egress, existing) in wanted:
            revoked.append(existing)
            _tags.pop(_sg_rule_id(sg_id, is_egress, existing), None)
        else:
            remaining.append(existing)
    sg[key] = remaining
    return revoked, None


def _revoke_sg_ingress(p):
    sg_id = _p(p, "GroupId")
    sg = _security_groups.get(sg_id)
    if not sg:
        return _error("InvalidGroup.NotFound", f"Security group {sg_id} not found", 400)
    rule_ids = _parse_member_list(p, "SecurityGroupRuleId")
    if rule_ids:
        revoked, err = _revoke_sg_rules_by_id(sg, sg_id, rule_ids, is_egress=False)
        if err:
            return err
        revoked_items = "".join(
            _revoked_sg_rule_xml(sg_id, r, is_egress=False) for r in revoked)
        return _xml(200, "RevokeSecurityGroupIngressResponse",
                    f"<return>true</return><revokedSecurityGroupRuleSet>{revoked_items}</revokedSecurityGroupRuleSet>")
    rules = _parse_ip_permissions(p, "IpPermissions")
    for r in rules:
        for existing in sg["IpPermissions"]:
            if _rules_match(r, existing):
                _tags.pop(_sg_rule_id(sg_id, False, existing), None)
        sg["IpPermissions"] = [e for e in sg["IpPermissions"] if not _rules_match(r, e)]
    return _xml(200, "RevokeSecurityGroupIngressResponse", "<return>true</return>")


def _authorize_sg_egress(p):
    sg_id = _p(p, "GroupId")
    sg = _security_groups.get(sg_id)
    if not sg:
        return _error("InvalidGroup.NotFound", f"Security group {sg_id} not found", 400)
    rules = _parse_ip_permissions(p, "IpPermissions")
    rule_tags = _sg_rule_tag_specifications(p)
    rule_items = ""
    for r in rules:
        r.setdefault("SecurityGroupRuleId", _sg_rule_id(sg_id, True, r))
        # See _authorize_sg_ingress: an already-present rule is skipped but still echoed.
        # This is the common case for egress, because CreateSecurityGroup seeds the AWS
        # default allow-all rule that Terraform then re-declares.
        existing = next((e for e in sg["IpPermissionsEgress"] if _rules_match(r, e)), None)
        if existing is None:
            sg["IpPermissionsEgress"].append(r)
            if rule_tags:
                _tags[_sg_rule_id(sg_id, True, r)] = list(rule_tags)
            rule_items += _sg_rule_xml(sg_id, r, is_egress=True)
        else:
            rule_items += _sg_rule_xml(sg_id, existing, is_egress=True)
    return _xml(200, "AuthorizeSecurityGroupEgressResponse",
                f"<return>true</return><securityGroupRuleSet>{rule_items}</securityGroupRuleSet>")


def _revoke_sg_egress(p):
    sg_id = _p(p, "GroupId")
    sg = _security_groups.get(sg_id)
    if not sg:
        return _error("InvalidGroup.NotFound", f"Security group {sg_id} not found", 400)
    rule_ids = _parse_member_list(p, "SecurityGroupRuleId")
    if rule_ids:
        revoked, err = _revoke_sg_rules_by_id(sg, sg_id, rule_ids, is_egress=True)
        if err:
            return err
        revoked_items = "".join(
            _revoked_sg_rule_xml(sg_id, r, is_egress=True) for r in revoked)
        return _xml(200, "RevokeSecurityGroupEgressResponse",
                    f"<return>true</return><revokedSecurityGroupRuleSet>{revoked_items}</revokedSecurityGroupRuleSet>")
    rules = _parse_ip_permissions(p, "IpPermissions")
    revoked_items = ""
    remaining = []
    for existing in sg["IpPermissionsEgress"]:
        if any(_rules_match(r, existing) for r in rules):
            revoked_items += _revoked_sg_rule_xml(sg_id, existing, is_egress=True)
            _tags.pop(_sg_rule_id(sg_id, True, existing), None)
        else:
            remaining.append(existing)
    sg["IpPermissionsEgress"] = remaining
    return _xml(200, "RevokeSecurityGroupEgressResponse",
                f"<return>true</return><revokedSecurityGroupRuleSet>{revoked_items}</revokedSecurityGroupRuleSet>")


# ---------------------------------------------------------------------------
# Key Pairs
# ---------------------------------------------------------------------------

def _create_key_pair(p):
    name = _p(p, "KeyName")
    if not name:
        return _error("MissingParameter", "KeyName is required", 400)
    if name in _key_pairs:
        return _error("InvalidKeyPair.Duplicate",
                      f"The key pair '{name}' already exists", 400)
    key_type = _p(p, "KeyType") or "rsa"
    fingerprint = ":".join(f"{random.randint(0,255):02x}" for _ in range(20))
    if key_type == "ed25519":
        material = "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAA(stub)\n-----END OPENSSH PRIVATE KEY-----"
    else:
        material = "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEA(stub)\n-----END RSA PRIVATE KEY-----"
    _key_pairs[name] = {
        "KeyName": name,
        "KeyFingerprint": fingerprint,
        "KeyPairId": f"key-{new_uuid().replace('-','')[:17]}",
        "KeyType": key_type,
        "CreateTime": _now_ts(),
    }
    _parse_tag_specs(p, "key-pair", _key_pairs[name]['KeyPairId'])
    return _xml(200, "CreateKeyPairResponse", f"""
        <keyName>{_esc(str(name))}</keyName>
        <keyFingerprint>{_esc(str(fingerprint))}</keyFingerprint>
        <keyMaterial>{_esc(str(material))}</keyMaterial>
        <keyPairId>{_esc(str(_key_pairs[name]['KeyPairId']))}</keyPairId>
        {_tag_set_xml(_key_pairs[name]['KeyPairId'])}""")


def _delete_key_pair(p):
    name = _p(p, "KeyName")
    _key_pairs.pop(name, None)
    return _xml(200, "DeleteKeyPairResponse", "<return>true</return>")


def _describe_key_pairs(p):
    filter_names = _parse_member_list(p, "KeyName")
    if filter_names:
        for kn in filter_names:
            if kn not in _key_pairs:
                return _error("InvalidKeyPair.NotFound", f"The key pair '{kn}' does not exist", 400)
    include_public_key = _p(p, "IncludePublicKey").lower() == "true"
    items = ""
    for kp in _key_pairs.values():
        if filter_names and kp["KeyName"] not in filter_names:
            continue
        extra = f"<keyType>{_esc(kp.get('KeyType', 'rsa'))}</keyType>"
        if kp.get("CreateTime"):
            extra += f"<createTime>{_esc(str(kp['CreateTime']))}</createTime>"
        if include_public_key and kp.get("PublicKey"):
            extra += f"<publicKey>{_esc(kp['PublicKey'])}</publicKey>"
        items += f"""<item>
            <keyName>{_esc(str(kp['KeyName']))}</keyName>
            <keyFingerprint>{_esc(str(kp['KeyFingerprint']))}</keyFingerprint>
            <keyPairId>{_esc(str(kp['KeyPairId']))}</keyPairId>
            {extra}
            {_tag_set_xml(kp['KeyPairId'])}
        </item>"""
    return _xml(200, "DescribeKeyPairsResponse", f"<keySet>{items}</keySet>")


def _import_key_pair(p):
    name = _p(p, "KeyName")
    if not name:
        return _error("MissingParameter", "KeyName is required", 400)
    fingerprint = ":".join(f"{random.randint(0,255):02x}" for _ in range(20))
    public_key = _p(p, "PublicKeyMaterial")
    try:
        public_key = base64.b64decode(public_key, validate=True).decode().strip()
    except (ValueError, UnicodeDecodeError):
        public_key = public_key.strip()
    _key_pairs[name] = {
        "KeyName": name,
        "KeyFingerprint": fingerprint,
        "KeyPairId": f"key-{new_uuid().replace('-','')[:17]}",
        "KeyType": "ed25519" if public_key.startswith("ssh-ed25519") else "rsa",
        "CreateTime": _now_ts(),
        "PublicKey": public_key,
    }
    _parse_tag_specs(p, "key-pair", _key_pairs[name]['KeyPairId'])
    return _xml(200, "ImportKeyPairResponse", f"""
        <keyName>{_esc(str(name))}</keyName>
        <keyFingerprint>{_esc(str(fingerprint))}</keyFingerprint>
        <keyPairId>{_esc(str(_key_pairs[name]['KeyPairId']))}</keyPairId>
        {_tag_set_xml(_key_pairs[name]['KeyPairId'])}""")


# ---------------------------------------------------------------------------
# Registered AMIs and container-backed instances
# ---------------------------------------------------------------------------
# RunInstances against a registered AMI boots that image as a container, so an
# instance has a real box behind it and ssm:SendCommand can return a real exit
# code instead of always reporting success. RegisterImage is the opt-in: with
# no image registered, EC2 never reaches for Docker and every instance is the
# metadata-only record it has always been.
#
# The container is not the emulated thing — it is what makes the emulated API
# behave correctly, the same role Postgres plays for RDS and k3s for EKS. It is
# private to this module: nothing schedules ECS tasks or EKS pods into it.
#
# Divergences, deliberately: ImageLocation carries a container reference rather
# than an S3 manifest path; there is no IMDS, no console output, no
# security-group enforcement or port publishing, no EBS-to-block-device
# mapping, and a container filesystem does not survive a restart.

# Same bound the reaper's client uses (app.py), so a hung daemon cannot pin a request for
# docker-py's 60s default. Not a new knob: MINISTACK_DOCKER_TIMEOUT already exists.
_DOCKER_TIMEOUT = float(os.environ.get("MINISTACK_DOCKER_TIMEOUT", "10"))


def _new_image_id():
    return "ami-" + "".join(random.choices(string.hexdigits[:16], k=17))


def _get_docker():
    """Docker client, or None. Imported lazily: an emulator with no registered
    image never pays for docker-py at all."""
    global _docker
    if _docker is None:
        try:
            import docker
            _docker = docker.from_env(timeout=_DOCKER_TIMEOUT)
        except Exception as e:
            logger.debug("EC2: no Docker client available: %s", e)
    return _docker


def _get_ministack_network(client):
    """The Docker network MiniStack is on, so instances are reachable from it."""
    if DOCKER_NETWORK:
        return DOCKER_NETWORK
    try:
        hostname = os.environ.get("HOSTNAME", "")
        if not hostname:
            return None
        # Docker names the container's hostname after its id, Podman after its
        # name. containers.get() resolves either.
        self_container = client.containers.get(hostname)
        nets = list(self_container.attrs["NetworkSettings"]["Networks"].keys())
        return nets[0] if nets else None
    except Exception:
        return None


def _registered_image(image_id):
    """The registered image record for an AMI id, or None.

    Resolves in the caller's scope first; a miss falls through to another
    account's image in this region that the caller holds a launch permission
    for (or a public one) — launch permission is exactly the right to run it.
    """
    if not image_id:
        return None
    image = _images.get(image_id)
    if image is not None:
        return image
    account = get_account_id()
    region = get_region()
    for (img_account, img_region, key), img in _images.all_items():
        if key != image_id or img_region != region or img_account == account:
            continue
        perms = img.get("LaunchPermissions") or []
        if any(perm.get("Group") == "all" or perm.get("UserId") == account
               for perm in perms):
            return img
    return None


# Set the first time a container is launched. A registration can be withdrawn while its
# instances are still running, so "an image is registered" is not the same question as
# "is there a container of ours out there".
_docker_in_use = False


def _any_image_registered():
    """Whether an AMI backed by a container reference exists in any scope."""
    return bool(_images.all_values())


def _docker_touched():
    """Whether anything here could need the daemon. Gates every Docker touch, including the
    describe-time reconcile and the reset sweep, so an emulator nobody registered an image
    with never imports docker-py at all."""
    return _docker_in_use or _any_image_registered()


def _ec2_container_name(instance_id):
    return f"ministack-ec2-{get_account_id()}-{get_region()}-{instance_id}"


# ── RegisterImage / DeregisterImage ────────────────────────

def _parse_register_block_device_mappings(p):
    """BlockDeviceMapping.N off a RegisterImage request."""
    mappings = []
    i = 1
    while _p(p, f"BlockDeviceMapping.{i}.DeviceName"):
        ebs = {}
        for field in ("SnapshotId", "VolumeSize", "VolumeType", "DeleteOnTermination",
                      "Encrypted", "Iops", "Throughput"):
            value = _p(p, f"BlockDeviceMapping.{i}.Ebs.{field}")
            if value:
                ebs[field] = value
        mapping = {"DeviceName": _p(p, f"BlockDeviceMapping.{i}.DeviceName")}
        virtual_name = _p(p, f"BlockDeviceMapping.{i}.VirtualName")
        if virtual_name:
            mapping["VirtualName"] = virtual_name
        if ebs:
            mapping["Ebs"] = ebs
        mappings.append(mapping)
        i += 1
    return mappings


# "3-128 alphanumeric characters, parentheses (()), square brackets ([]), spaces ( ),
# periods (.), slashes (/), dashes (-), single quotes ('), at-signs (@), or underscores(_)"
_AMI_NAME_RE = re.compile(r"^[A-Za-z0-9()\[\] ./\-'@_]{3,128}$")


def _register_image(p):
    name = _p(p, "Name")
    if not name:
        return _error("MissingParameter", "The request must contain the parameter Name", 400)
    if not _AMI_NAME_RE.match(name):
        return _error("InvalidAMIName.Malformed",
                      "AMI names must be between 3 and 128 characters long, and may only "
                      "contain letters, numbers, and the following special characters: "
                      "'-', '_', '.', '/', '(', and ')'", 400)
    location = _p(p, "ImageLocation")
    mappings = _parse_register_block_device_mappings(p)
    # Only Name is required on AWS: ImageLocation and BlockDeviceMapping.N are both optional, and
    # registration never checks that the result can boot. Refusing here would make MiniStack
    # stricter than AWS, so a registration with neither is accepted and fails at RunInstances.
    for existing in _images.values():
        if existing["Name"] == name:
            return _error("InvalidAMIName.Duplicate",
                          f"AMI name {name} is already in use by another AMI", 400)
    image_id = _new_image_id()
    # Registration is metadata-only on AWS too: it neither touches the disk nor
    # checks that the image can boot. So a snapshot-backed registration is
    # accepted exactly as AWS accepts it (import-snapshot then register-image is
    # the ordinary Packer/Terraform flow) and the divergence lands where it
    # belongs — on RunInstances, the call that genuinely cannot do the thing.
    #
    # The two root device types stay honest. A container has no persistent root
    # disk, which is instance-store semantics: no EBS root volume and no stop.
    # A snapshot-backed AMI is `ebs`, and would keep its disk across a stop —
    # it just has nothing here to run.
    root_device_type = "instance-store" if location else "ebs"
    _images[image_id] = {
        "ImageId": image_id,
        "Name": name,
        "ImageLocation": location,
        "Description": _p(p, "Description") or "",
        # AWS documents these defaults for RegisterImage: Architecture "For Amazon EBS-backed
        # AMIs, i386", VirtualizationType "Default: paravirtual". A caller that cares passes them.
        "Architecture": _p(p, "Architecture") or "i386",
        "RootDeviceType": root_device_type,
        "RootDeviceName": (_p(p, "RootDeviceName")
                           or ("/dev/sda1" if root_device_type == "instance-store"
                               else "/dev/xvda")),
        "BlockDeviceMappings": mappings,
        "VirtualizationType": _p(p, "VirtualizationType") or "paravirtual",
        "CreationDate": _now_ts(),
        "OwnerId": get_account_id(),
    }
    for member in _IMAGE_OPTION_MEMBERS:
        if _p(p, member):
            _images[image_id][member] = _p(p, member)
    if _p(p, "EnaSupport"):
        _images[image_id]["EnaSupport"] = _p(p, "EnaSupport").lower() == "true"
    _parse_tag_specs(p, "image", image_id)
    return _xml(200, "RegisterImageResponse", f"<imageId>{_esc(str(image_id))}</imageId>")


def _deregister_image(p):
    image_id = _p(p, "ImageId")
    if not image_id:
        return _error("MissingParameter", "The request must contain the parameter ImageId", 400)
    if image_id not in _images:
        return _error("InvalidAMIID.NotFound",
                      f"The image id '[{image_id}]' does not exist", 400)
    _images.pop(image_id, None)
    _tags.pop(image_id, None)
    return _xml(200, "DeregisterImageResponse", "<return>true</return>")


def _parse_launch_permission_list(p, prefix):
    """LaunchPermission.{Add|Remove}.N.{UserId|Group} off the Query wire."""
    perms = []
    i = 1
    while True:
        user = _p(p, f"{prefix}.{i}.UserId")
        group = _p(p, f"{prefix}.{i}.Group")
        if not user and not group:
            break
        perms.append({"UserId": user} if user else {"Group": group})
        i += 1
    return perms


def _modify_image_attribute(p):
    """launchPermission add/remove — the AMI sharing flow. Owner-only: another
    account's image answers ``AuthFailure`` "Not authorized for image:{id}"
    (the error real EC2 returns to a non-owner), an unknown id NotFound."""
    image_id = _p(p, "ImageId")
    if not image_id:
        return _error("MissingParameter", "The request must contain the parameter ImageId", 400)
    image = _images.get(image_id)
    if not image:
        region = get_region()
        if any(key == image_id and img_region == region
               for (_acct, img_region, key), _img in _images.all_items()):
            return _error("AuthFailure",
                          f"Not authorized for image:{image_id}", 400)
        return _error("InvalidAMIID.NotFound",
                      f"The image id '[{image_id}]' does not exist", 400)

    add = _parse_launch_permission_list(p, "LaunchPermission.Add")
    remove = _parse_launch_permission_list(p, "LaunchPermission.Remove")
    # Legacy flat form: Attribute=launchPermission + OperationType=add|remove
    # + UserId.N / UserGroup.N (what older SDKs and the CLI shorthand send).
    if not add and not remove and _p(p, "Attribute") == "launchPermission":
        flat = ([{"UserId": u} for u in _parse_member_list(p, "UserId")]
                + [{"Group": g} for g in _parse_member_list(p, "UserGroup")])
        if _p(p, "OperationType") == "remove":
            remove = flat
        else:
            add = flat
    description = _p(p, "Description.Value") or (
        _p(p, "Value") if _p(p, "Attribute") == "description" else "")
    imds = _p(p, "ImdsSupport.Value") or (_p(p, "Value") if _p(p, "Attribute") == "imdsSupport" else "")
    if not add and not remove and (description or imds):
        if description:
            image["Description"] = description
        if imds:
            image["ImdsSupport"] = imds
        return _xml(200, "ModifyImageAttributeResponse", "<return>true</return>")
    if not add and not remove:
        return _error("InvalidParameterCombination",
                      "The request must contain launch permissions to add or remove", 400)
    for perm in add + remove:
        if perm.get("Group") and perm["Group"] != "all":
            return _error("InvalidParameterValue",
                          f"Value ({perm['Group']}) for parameter Group is invalid. Valid value: all", 400)

    perms = image.setdefault("LaunchPermissions", [])
    for perm in add:
        if perm not in perms:
            perms.append(perm)
    for perm in remove:
        if perm in perms:
            perms.remove(perm)
    return _xml(200, "ModifyImageAttributeResponse", "<return>true</return>")


def _describe_image_attribute(p):
    image_id = _p(p, "ImageId")
    attribute = _p(p, "Attribute")
    image = _images.get(image_id) if image_id else None
    if not image:
        return _error("InvalidAMIID.NotFound",
                      f"The image id '[{image_id}]' does not exist", 400)
    if attribute == "launchPermission":
        items = "".join(
            (f"<item><userId>{_esc(str(perm['UserId']))}</userId></item>" if perm.get("UserId")
             else f"<item><group>{_esc(str(perm['Group']))}</group></item>")
            for perm in image.get("LaunchPermissions") or [])
        return _xml(200, "DescribeImageAttributeResponse",
                    f"<imageId>{_esc(str(image_id))}</imageId>"
                    f"<launchPermission>{items}</launchPermission>")
    if attribute == "description":
        return _xml(200, "DescribeImageAttributeResponse",
                    f"<imageId>{_esc(str(image_id))}</imageId>"
                    f"<description><value>{_esc(image.get('Description') or '')}</value></description>")
    attr_members = {"kernel": "KernelId", "ramdisk": "RamdiskId", "sriovNetSupport": "SriovNetSupport",
                    "bootMode": "BootMode", "tpmSupport": "TpmSupport", "imdsSupport": "ImdsSupport"}
    if attribute in attr_members:
        value = image.get(attr_members[attribute])
        body = f"<{attribute}><value>{_esc(value)}</value></{attribute}>" if value else f"<{attribute}/>"
        return _xml(200, "DescribeImageAttributeResponse", f"<imageId>{_esc(str(image_id))}</imageId>{body}")
    return _error("InvalidParameterValue",
                  f"Value ({attribute}) for parameter attribute is invalid.", 400)


def _reset_image_attribute(p):
    image_id = _p(p, "ImageId")
    attribute = _p(p, "Attribute")
    if attribute != "launchPermission":
        # launchPermission is the only resettable image attribute in the model.
        return _error("InvalidParameterValue",
                      f"Value ({attribute}) for parameter attribute is invalid. "
                      "Valid value: launchPermission", 400)
    image = _images.get(image_id) if image_id else None
    if not image:
        return _error("InvalidAMIID.NotFound",
                      f"The image id '[{image_id}]' does not exist", 400)
    image["LaunchPermissions"] = []
    return _xml(200, "ResetImageAttributeResponse", "<return>true</return>")


# ── Container lifecycle ────────────────────────────────────

def _vm_apply_container_ip(inst, container, network):
    """Replace the synthetic addresses with the container's real IP."""
    try:
        container.reload()
        nets = container.attrs.get("NetworkSettings", {}).get("Networks", {})
        if network and network in nets:
            ip = nets[network].get("IPAddress", "")
        else:
            ip = next(iter(nets.values())).get("IPAddress", "") if nets else ""
        if not ip:
            logger.warning("EC2: no container IP for %s; keeping synthetic addresses",
                           inst["InstanceId"])
            return
        inst["PrivateIpAddress"] = ip
        inst["PrivateDnsName"] = _private_dns_name(ip)
        _set_public_ip(inst, ip)
    except Exception as e:
        logger.warning("EC2: could not read container IP for %s: %s", inst["InstanceId"], e)


def _probe_shell(container):
    """Whether the guest has a shell. No shell is our analogue of no SSM agent:
    the instance is unmanaged and SendCommand refuses it, as on AWS."""
    try:
        result = container.exec_run(["/bin/sh", "-c", "true"])
        return getattr(result, "exit_code", 1) == 0
    except Exception:
        return False


def _is_image_unavailable(exc):
    """Whether a boot failure is "that reference cannot be pulled" rather than
    a daemon or runtime problem."""
    try:
        from docker import errors as docker_errors
    except Exception:
        return False
    if isinstance(exc, (docker_errors.ImageNotFound, docker_errors.NotFound)):
        return True
    # A registry that refuses or does not resolve surfaces as APIError.
    return (isinstance(exc, docker_errors.APIError)
            and any(t in str(exc).lower()
                    for t in ("not found", "pull access denied", "manifest unknown",
                              "no such image", "repository does not exist")))


def _image_has_entrypoint(client, ref):
    """Whether the image declares its own ENTRYPOINT, pulling it first if it is not local.

    docker-py's ``containers.run`` would pull implicitly, but the decision needs the image
    config before the container is created.
    """
    try:
        image = client.images.get(ref)
    except Exception:
        image = client.images.pull(ref)
        if isinstance(image, list):  # a tagless pull returns every tag
            image = image[0]
    return bool((image.attrs.get("Config") or {}).get("Entrypoint"))


def _parse_ec2_docker_flags(flags: str) -> dict:
    """Translate a docker-CLI-style ``EC2_DOCKER_FLAGS`` string into docker-py
    ``containers.run()`` kwargs (subset; unknown flags are ignored, malformed
    input is warned about and ignored rather than failing the launch).
    ``--init`` is refused: init reaps whatever PID 1 leaves behind, and an image
    with no ENTRYPOINT relies on it to reap the appended keepalive command —
    disabling it silently breaks the box. Same approach as
    ``_parse_docker_flags`` (``LAMBDA_DOCKER_FLAGS``) in ``lambda_svc.py``,
    kept service-local like everything else in this file."""
    if not flags:
        return {}
    import argparse
    import shlex

    try:
        tokens = shlex.split(flags)
    except ValueError as e:
        logger.warning("EC2: could not parse EC2_DOCKER_FLAGS %r: %s", flags, e)
        return {}
    kept = []
    for tok in tokens:
        if tok == "--init" or tok.startswith("--init="):
            logger.warning("EC2: ignoring %s in EC2_DOCKER_FLAGS — "
                           "instance containers always run with init", tok)
            continue
        kept.append(tok)

    class _QuietParser(argparse.ArgumentParser):
        # argparse's default error() prints usage and calls sys.exit(), which
        # must never happen inside the server — raise instead and warn below.
        def error(self, message):
            raise ValueError(message)

    parser = _QuietParser(add_help=False)
    parser.add_argument("-e", "--env", action="append", default=[])
    parser.add_argument("-v", "--volume", action="append", default=[])
    parser.add_argument("--cap-add", action="append", default=[])
    parser.add_argument("--tmpfs", action="append", default=[])
    parser.add_argument("--add-host", action="append", default=[])
    parser.add_argument("-m", "--memory")
    parser.add_argument("--shm-size")
    parser.add_argument("--privileged", action="store_true")
    try:
        args, unknown = parser.parse_known_args(kept)
    except ValueError as e:
        logger.warning("EC2: could not parse EC2_DOCKER_FLAGS %r: %s", flags, e)
        return {}
    if unknown:
        logger.debug("EC2: ignoring unsupported EC2_DOCKER_FLAGS tokens: %s", unknown)
    kwargs = {}
    if args.privileged:
        kwargs["privileged"] = True
    if args.env:
        # Bare `-e FOO` takes the host value, or is left out if unset: docker's rule.
        environment = {}
        for entry in args.env:
            name, sep, value = entry.partition("=")
            if sep:
                environment[name] = value
            elif name in os.environ:
                environment[name] = os.environ[name]
        if environment:
            kwargs["environment"] = environment
    if args.volume:
        kwargs["volumes"] = args.volume
    if args.cap_add:
        kwargs["cap_add"] = args.cap_add
    if args.tmpfs:
        kwargs["tmpfs"] = {path: opts for path, _, opts in (t.partition(":") for t in args.tmpfs)}
    if args.add_host:
        kwargs["extra_hosts"] = {h: ip for h, _, ip in (a.partition(":") for a in args.add_host)}
    if args.memory:
        kwargs["mem_limit"] = args.memory
    if args.shm_size:
        kwargs["shm_size"] = args.shm_size
    return kwargs


def _vm_launch(inst, image_ref):
    """Boot one instance record as a container. Raises on create/start failure;
    the caller backs the records out and surfaces the error."""
    client = _get_docker()
    if client is None:
        raise RuntimeError("no Docker daemon available")
    network = _get_ministack_network(client)
    name = _ec2_container_name(inst["InstanceId"])
    try:
        client.containers.get(name).remove(force=True)
    except Exception:
        pass  # no stale container by that name, which is the normal case
    ref = apply_image_prefix(image_ref)
    kwargs = {
        "name": name,
        "detach": True,
        "labels": {
            **container_reaper.own_labels("ec2"),
            "instance_id": inst["InstanceId"],
            "account_id": get_account_id(),
            "region": get_region(),
        },
        # init reaps whatever PID 1 leaves behind, as an instance's own init would.
        "init": True,
    }
    if not _image_has_entrypoint(client, ref):
        # A base image's command is usually a shell, which exits at once and would take the
        # instance down with it, so keep the box alive. An image that declares an ENTRYPOINT
        # is left exactly as it was built: overriding its command would stop its service
        # from ever starting.
        kwargs["command"] = ["sleep", "infinity"]
    if network:
        kwargs["network"] = network
    kwargs.update(_parse_ec2_docker_flags(EC2_DOCKER_FLAGS))
    container = client.containers.run(ref, **kwargs)
    global _docker_in_use
    _docker_in_use = True
    inst["_container_id"] = container.id
    inst["_container_name"] = name
    inst["VmManager"] = "docker"
    _vm_apply_container_ip(inst, container, network)
    inst["_ssm_managed"] = _probe_shell(container)
    logger.info("EC2: instance %s running in container %s (image %s)",
                inst["InstanceId"], name, image_ref)
    return container


def _vm_get_container(inst):
    client = _get_docker()
    if client is None:
        return None
    for ref in (inst.get("_container_id"), inst.get("_container_name"),
                _ec2_container_name(inst["InstanceId"])):
        if not ref:
            continue
        try:
            return client.containers.get(ref)
        except Exception:
            continue
    return None


def _drop_container(container):
    """Tear down a container nothing references. Never called under a lock —
    Docker calls must not be held across resource_lock."""
    try:
        container.remove(force=True)
    except Exception as e:
        logger.warning("EC2: could not remove orphaned container: %s", e)


def _vm_remove_container(inst):
    container = _vm_get_container(inst)
    if container is not None:
        try:
            container.remove(force=True)
        except Exception as e:
            logger.warning("EC2: could not remove container for %s: %s",
                           inst["InstanceId"], e)
    inst.pop("_container_id", None)
    inst.pop("_container_name", None)
    inst.pop("_ssm_managed", None)


def _discard_instance_records(inst):
    """Back out a failed launch: instance, its synthetic root volume, and its
    IAM instance profile association — exactly what _launch_instances_internal
    creates."""
    iid = inst["InstanceId"]
    for bdm in inst.get("BlockDeviceMappings", []):
        vol_id = bdm.get("Ebs", {}).get("VolumeId")
        if vol_id:
            _volumes.pop(vol_id, None)
    for key in [k for k, a in _iam_instance_profile_associations.items()
                if a.get("InstanceId") == iid]:
        _iam_instance_profile_associations.pop(key, None)
    _instances.pop(iid, None)


def _vm_reconcile_running(instances):
    """Downgrade a "running" record whose container is gone or has exited.

    A box can die underneath its record — the workload exits, the daemon kills
    it, someone removes the container by hand. Reconciled lazily here rather
    than by a poller: the record is only wrong for as long as nobody looks.
    Downgrade only; StartInstances is the one path back to running.
    """
    client = _get_docker()
    if client is None:
        return
    try:
        client.ping()
    except Exception:
        return  # an unreachable daemon says nothing about the containers
    from docker import errors as docker_errors
    for inst in instances:
        if inst.get("VmManager") != "docker":
            continue
        if inst.get("State", {}).get("Name") != "running":
            continue
        refs = [r for r in (inst.get("_container_id"), inst.get("_container_name")) if r]
        if not refs:
            continue  # mid-launch: no container claim to judge yet
        container, verdict = None, "gone"
        for ref in refs:
            try:
                container = client.containers.get(ref)
                break
            except docker_errors.NotFound:
                continue
            except Exception as e:
                # Transient daemon trouble is not evidence the box died.
                logger.debug("EC2: container lookup for %s failed: %s", inst["InstanceId"], e)
                verdict = "unknown"
                break
        if verdict == "unknown":
            continue
        status = getattr(container, "status", "")
        if container is not None and status not in ("exited", "dead"):
            continue
        # Instance-store backed: losing the root disk is losing the instance.
        # AWS terminates such an instance rather than stopping it, and there is
        # nothing here a start could recover — the container filesystem is gone.
        inst["State"] = {"Code": 48, "Name": "terminated"}
        inst["_terminated_at"] = time.time()
        _release_instance_addresses(inst)
        inst.pop("_ssm_managed", None)
        inst.pop("_container_id", None)
        inst.pop("_container_name", None)
        logger.info("EC2: instance %s container %s — reporting terminated",
                    inst["InstanceId"], "gone" if container is None else status)


def _vm_live_container_ids():
    """Container ids an instance record still owns, for the periodic reaper.

    A stopped instance keeps its exited container so StartInstances can restart
    it, so every recorded id is reported whatever the instance state.
    Terminated instances leave the store within a minute (_cleanup_terminated),
    after which a container a failed terminate left behind stops being vouched
    for and the reaper may reclaim it.
    """
    return {inst.get("_container_id")
            for inst in _instances.all_values() if inst.get("_container_id")}


container_reaper.register_live_ids("ec2", _vm_live_container_ids)


def _vm_sweep_containers():
    """Remove this MiniStack's instance containers. Used by reset.

    Scoped by ministack.instance like the rest of the reaping machinery:
    several MiniStacks can share a daemon and a reset of this one must not take
    down another's boxes.
    """
    if not _docker_touched():
        return
    client = _get_docker()
    if client is None:
        return
    try:
        containers = client.containers.list(all=True, filters={"label": [
            "ministack=ec2",
            f"{container_reaper.INSTANCE_LABEL}={container_reaper.instance_id()}",
        ]})
    except Exception as e:
        logger.warning("EC2: reset container sweep failed: %s", e)
        return
    container_reaper.drop_containers(containers, force=True)


# ── Exec seam (SSM Run Command) ────────────────────────────

def instance_is_managed(instance_id):
    """Whether SSM can run a command on this instance.

    An instance is managed when it has a box with a shell behind it, which is
    this emulator's analogue of a running SSM agent. AWS refuses commands for
    an unmanaged instance and so do we.
    """
    inst = _instances.get(instance_id)
    if not inst or inst.get("State", {}).get("Name") != "running":
        return False
    return bool(inst.get("_ssm_managed"))


def exec_in_instance_blocking(instance_id, argv):
    inst = _instances.get(instance_id)
    if not inst:
        return 255, "", "instance does not exist"
    container = _vm_get_container(inst)
    if container is None:
        return 255, "", "instance has no backing container"
    try:
        result = container.exec_run(argv, demux=True)
    except Exception as e:
        return 255, "", str(e)
    stdout, stderr = (result.output if isinstance(result.output, tuple) else (result.output, None))
    return (result.exit_code,
            (stdout or b"").decode("utf-8", "replace"),
            (stderr or b"").decode("utf-8", "replace"))


# ---------------------------------------------------------------------------
# Placement Groups
# ---------------------------------------------------------------------------

def _new_placement_group_id():
    return "pg-" + "".join(random.choices(string.hexdigits[:16], k=17))


def _placement_group_arn(name):
    return f"arn:aws:ec2:{get_region()}:{get_account_id()}:placement-group/{name}"


def _placement_group_inner_xml(pg, tag="placementGroup"):
    # partitionCount is only meaningful for the "partition" strategy — real EC2
    # omits it otherwise, so mirror that shape.
    partition_xml = ""
    if pg["Strategy"] == "partition" and pg.get("PartitionCount"):
        partition_xml = f"<partitionCount>{_esc(str(pg['PartitionCount']))}</partitionCount>"
    return f"""<{tag}>
        <groupName>{_esc(pg['GroupName'])}</groupName>
        <state>{_esc(str(pg['State']))}</state>
        <strategy>{_esc(str(pg['Strategy']))}</strategy>
        <groupId>{_esc(str(pg['GroupId']))}</groupId>
        <groupArn>{_esc(str(pg['GroupArn']))}</groupArn>
        {partition_xml}
        {f"<spreadLevel>{_esc(pg['SpreadLevel'])}</spreadLevel>" if pg.get("SpreadLevel") else ""}
        {_tag_set_xml(pg['GroupId'])}
    </{tag}>"""


def _create_placement_group(p):
    name = _p(p, "GroupName")
    if not name:
        return _error("MissingParameter", "GroupName is required", 400)
    if name in _placement_groups:
        return _error("InvalidPlacementGroup.Duplicate",
                      f"The placement group '{name}' already exists.", 400)
    strategy = _p(p, "Strategy") or "cluster"
    partition_count = _p(p, "PartitionCount")
    pg_id = _new_placement_group_id()
    record = {
        "GroupName": name,
        "GroupId": pg_id,
        "State": "available",
        "Strategy": strategy,
        "GroupArn": _placement_group_arn(name),
        "PartitionCount": int(partition_count) if partition_count else 0,
    }
    if _p(p, "SpreadLevel"):
        record["SpreadLevel"] = _p(p, "SpreadLevel")
    _placement_groups[name] = record
    # Tags key off the group id so DescribeTags / tag: filters treat placement
    # groups like every other tagged EC2 resource.
    _parse_tag_specs(p, "placement-group", pg_id)
    return _xml(200, "CreatePlacementGroupResponse",
                _placement_group_inner_xml(record))


def _delete_placement_group(p):
    name = _p(p, "GroupName")
    if name not in _placement_groups:
        return _error("InvalidPlacementGroup.Unknown",
                      f"The placement group '{name}' is unknown.", 400)
    pg = _placement_groups.pop(name)
    _tags.pop(pg["GroupId"], None)
    return _xml(200, "DeletePlacementGroupResponse", "<return>true</return>")


def _describe_placement_groups(p):
    names = _parse_member_list(p, "GroupName")
    for gn in names:
        if gn not in _placement_groups:
            return _error("InvalidPlacementGroup.Unknown",
                          f"The placement group '{gn}' is unknown.", 400)
    group_ids = _parse_member_list(p, "GroupId")
    filters = _parse_filters(p)
    items = ""
    for pg in _placement_groups.values():
        if names and pg["GroupName"] not in names:
            continue
        if group_ids and pg["GroupId"] not in group_ids:
            continue
        if not _resource_matches_tag_filters(pg["GroupId"], filters):
            continue
        if filters.get("group-name") and pg["GroupName"] not in filters["group-name"]:
            continue
        if filters.get("state") and pg["State"] not in filters["state"]:
            continue
        if filters.get("strategy") and pg["Strategy"] not in filters["strategy"]:
            continue
        items += _placement_group_inner_xml(pg, tag="item")
    return _xml(200, "DescribePlacementGroupsResponse",
                f"<placementGroupSet>{items}</placementGroupSet>")


# ---------------------------------------------------------------------------
# VPCs
# ---------------------------------------------------------------------------

def _describe_vpcs(p):
    filter_ids = _parse_member_list(p, "VpcId")
    if filter_ids:
        for vid in filter_ids:
            if vid not in _vpcs:
                return _error("InvalidVpcID.NotFound", f"The vpc ID '{vid}' does not exist", 400)
    filters = _parse_filters(p)
    items = []
    for vpc in _vpcs.values():
        if filter_ids and vpc["VpcId"] not in filter_ids:
            continue
        if not _matches_vpc_filters(vpc, filters):
            continue
        items.append(_vpc_xml(vpc))
    items, next_xml = _page(p, items, (5, 1000))
    return _xml(200, "DescribeVpcsResponse", f"<vpcSet>{''.join(items)}</vpcSet>{next_xml}")


_VPC_CIDR_ASSOC_FILTERS = {"cidr-block-association.cidr-block": "CidrBlock",
                           "cidr-block-association.association-id": "AssociationId",
                           "cidr-block-association.state": "State"}


def _vpc_cidr_associations(vpc):
    primary = {"CidrBlock": vpc["CidrBlock"], "State": "associated",
               "AssociationId": vpc.get("_cidr_assoc_id", f"vpc-cidr-assoc-{vpc['VpcId'][4:]}")}
    return [primary, *vpc.get("SecondaryCidrBlocks", [])]


def _vpc_cidr_assoc_xml(assoc, state=None):
    return (f"<item><cidrBlock>{_esc(assoc['CidrBlock'])}</cidrBlock>"
            f"<associationId>{_esc(assoc['AssociationId'])}</associationId>"
            f"<cidrBlockState><state>{state or assoc['State']}</state></cidrBlockState></item>")


def _vpc_cidr_assoc_response(action, vpc_id, assoc, state):
    return _xml(200, f"{action}Response",
                f"<vpcId>{_esc(vpc_id)}</vpcId><cidrBlockAssociation>"
                f"<associationId>{_esc(assoc['AssociationId'])}</associationId>"
                f"<cidrBlock>{_esc(assoc['CidrBlock'])}</cidrBlock>"
                f"<cidrBlockState><state>{state}</state></cidrBlockState></cidrBlockAssociation>")


_RFC1918 = tuple(ipaddress.ip_network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))
_VPC_CIDR_ASSOC_ID_RE = re.compile(r"vpc-cidr-assoc-(?:[0-9a-f]{8}|[0-9a-f]{17})")


def _rfc1918_range(net):
    return next((r for r in _RFC1918 if net.subnet_of(r)), None)


def _set_vpc_local_route(vpc_id, cidr, present):
    for rtb in _route_tables.values():
        if rtb.get("VpcId") != vpc_id:
            continue
        routes = [r for r in rtb.get("Routes", []) if not (
            r.get("GatewayId") == "local" and r.get("DestinationCidrBlock") == cidr)]
        if present:
            routes.append({"DestinationCidrBlock": cidr, "GatewayId": "local", "State": "active",
                           "Origin": "CreateRouteTable"})
            local = sorted((r for r in routes if r.get("GatewayId") == "local" and "DestinationCidrBlock" in r),
                           key=lambda r: ipaddress.ip_network(r["DestinationCidrBlock"]))
            routes = local + [r for r in routes if r not in local]
        rtb["Routes"] = routes


def _associate_vpc_cidr_block(p):
    vpc_id = _p(p, "VpcId")
    cidr = _p(p, "CidrBlock")
    if not cidr:
        return _error("InvalidParameterCombination",
                      "Either amazonProvidedIpv6CidrBlock must be set to true or one of the following must be "
                      "specified: cidrBlock, ipv4IpamPoolId, ipv6Pool, ipv6IpamPoolId", 400)
    vpc = _vpcs.get(vpc_id)
    if not vpc:
        return _error("InvalidVpcID.NotFound", f"{vpc_id} is not found for user.", 400)
    try:
        net = ipaddress.IPv4Network(cidr, strict=False)
    except ValueError:
        return _error("InvalidCidrBlock.Malformed", f"{cidr} is not a well-formed IPv4 CIDR block", 400)
    if not 16 <= net.prefixlen <= 28:
        return _error("InvalidVpc.Range", f"The CIDR '{cidr}' is invalid.", 400)
    primary_range = _rfc1918_range(ipaddress.ip_network(vpc["CidrBlock"], strict=False))
    new_range = _rfc1918_range(net)
    if primary_range and new_range and new_range != primary_range:
        return _error("InvalidVpc.Range",
                      f"The CIDR '{cidr}' is restricted. Use a CIDR from the same private address range as the "
                      "current VPC CIDR, or use a publicly-routable CIDR. For additional restrictions, see "
                      "https://docs.aws.amazon.com/vpc/latest/userguide/vpc-cidr-blocks.html", 400)
    for existing in _vpc_cidr_associations(vpc):
        if existing["State"] != "disassociated" and net.overlaps(ipaddress.ip_network(existing["CidrBlock"])):
            return _error("CidrConflict", f"CIDR range conflicts with {existing['CidrBlock']} with association ID "
                                          f"{existing['AssociationId']}", 400)
    assoc = {"CidrBlock": str(net), "State": "associated",
             "AssociationId": "vpc-cidr-assoc-" + "".join(random.choices(string.hexdigits[:16], k=17))}
    vpc.setdefault("SecondaryCidrBlocks", []).append(assoc)
    _set_vpc_local_route(vpc_id, assoc["CidrBlock"], True)
    return _vpc_cidr_assoc_response("AssociateVpcCidrBlock", vpc_id, assoc, "associating")


def _disassociate_vpc_cidr_block(p):
    assoc_id = _p(p, "AssociationId")
    if not _VPC_CIDR_ASSOC_ID_RE.fullmatch(assoc_id):
        return _error("InvalidVpcCidrBlockAssociationId.Malformed",
                      f"The vpc CIDR block with association ID {assoc_id} is malformed", 400)
    for vpc in _vpcs.values():
        primary = _vpc_cidr_associations(vpc)[0]
        if primary["AssociationId"] == assoc_id:
            return _error("OperationNotPermitted",
                          f"The vpc CIDR block with association ID {assoc_id} may not be disassociated. "
                          "It is the primary IPv4 CIDR block of the VPC", 400)
        for assoc in vpc.get("SecondaryCidrBlocks", []):
            if assoc["AssociationId"] != assoc_id:
                continue
            if assoc["State"] == "disassociated":
                return _vpc_cidr_assoc_response("DisassociateVpcCidrBlock", vpc["VpcId"], assoc, "disassociated")
            block = ipaddress.ip_network(assoc["CidrBlock"])
            for subnet in _subnets.values():
                try:
                    inside = ipaddress.ip_network(subnet["CidrBlock"], strict=False).subnet_of(block)
                except (KeyError, ValueError, TypeError):
                    inside = False
                if subnet.get("VpcId") == vpc["VpcId"] and inside:
                    return _error("InvalidCidrBlock.InUse", f"The vpc {vpc['VpcId']} currently has a subnet "
                                                            f"within CIDR block {assoc['CidrBlock']}", 400)
            assoc["State"] = "disassociated"
            _set_vpc_local_route(vpc["VpcId"], assoc["CidrBlock"], False)
            return _vpc_cidr_assoc_response("DisassociateVpcCidrBlock", vpc["VpcId"], assoc, "disassociating")
    return _error("InvalidVpcCidrBlockAssociationID.NotFound",
                  f"The vpc CIDR block with association ID '{assoc_id}' does not exist", 400)


def _matches_vpc_filters(vpc, filters):
    if not _resource_matches_tag_filters(vpc["VpcId"], filters):
        return False
    for name, vals in filters.items():
        if name == "vpc-id":
            if vpc["VpcId"] not in vals:
                return False
        elif name == "cidr":
            if vpc["CidrBlock"] not in vals:
                return False
        elif name in _VPC_CIDR_ASSOC_FILTERS:
            if not any(a[_VPC_CIDR_ASSOC_FILTERS[name]] in vals for a in _vpc_cidr_associations(vpc)):
                return False
        elif name == "state":
            if vpc["State"] not in vals:
                return False
        elif name == "owner-id":
            if vpc["OwnerId"] not in vals:
                return False
        elif name == "is-default":
            is_def = "true" if vpc["IsDefault"] else "false"
            if is_def not in vals:
                return False
    return True


def _create_vpc(p):
    cidr = _p(p, "CidrBlock") or "10.0.0.0/16"
    try:
        import ipaddress
        ipaddress.ip_network(cidr, strict=False)
    except ValueError:
        return _error("InvalidParameterValue", f"Value ({cidr}) for parameter cidrBlock is invalid.", 400)
    vpc_id = _new_vpc_id()
    # Per-VPC default network ACL
    acl_id = "acl-" + "".join(random.choices(string.hexdigits[:16], k=17))
    _network_acls[acl_id] = {
        "NetworkAclId": acl_id, "VpcId": vpc_id, "IsDefault": True,
        "Entries": [
            {"RuleNumber": 100, "Protocol": "-1", "RuleAction": "allow", "Egress": False, "CidrBlock": "0.0.0.0/0"},
            {"RuleNumber": 32767, "Protocol": "-1", "RuleAction": "deny", "Egress": False, "CidrBlock": "0.0.0.0/0"},
            {"RuleNumber": 100, "Protocol": "-1", "RuleAction": "allow", "Egress": True, "CidrBlock": "0.0.0.0/0"},
            {"RuleNumber": 32767, "Protocol": "-1", "RuleAction": "deny", "Egress": True, "CidrBlock": "0.0.0.0/0"},
        ],
        "Associations": [], "Tags": [], "OwnerId": get_account_id(),
    }
    # Per-VPC main route table
    rtb_id = "rtb-" + "".join(random.choices(string.hexdigits[:16], k=17))
    rtb_assoc_id = "rtbassoc-" + "".join(random.choices(string.hexdigits[:16], k=17))
    _route_tables[rtb_id] = {
        "RouteTableId": rtb_id, "VpcId": vpc_id, "OwnerId": get_account_id(),
        "Routes": [{"DestinationCidrBlock": cidr, "GatewayId": "local", "State": "active", "Origin": "CreateRouteTable"}],
        "Associations": [{"RouteTableAssociationId": rtb_assoc_id, "RouteTableId": rtb_id, "Main": True,
                          "AssociationState": {"State": "associated"}}],
    }
    # Per-VPC default security group
    sg_id = _new_sg_id()
    _security_groups[sg_id] = {
        "GroupId": sg_id, "GroupName": "default", "Description": "default VPC security group",
        "VpcId": vpc_id, "OwnerId": get_account_id(), "IpPermissions": [],
        "IpPermissionsEgress": [
            {"IpProtocol": "-1", "IpRanges": [{"CidrIp": "0.0.0.0/0"}],
             "Ipv6Ranges": [], "PrefixListIds": [], "UserIdGroupPairs": []},
        ],
    }
    _vpcs[vpc_id] = {
        "VpcId": vpc_id, "CidrBlock": cidr, "State": "available", "IsDefault": False,
        "DhcpOptionsId": "dopt-00000001", "InstanceTenancy": _p(p, "InstanceTenancy") or "default",
        "OwnerId": get_account_id(), "DefaultNetworkAclId": acl_id,
        "DefaultSecurityGroupId": sg_id, "MainRouteTableId": rtb_id,
    }
    _parse_tag_specs(p, "vpc", vpc_id)
    return _xml(200, "CreateVpcResponse", _vpc_fields_xml(_vpcs[vpc_id], tag="vpc"))


def _delete_vpc(p):
    vpc_id = _p(p, "VpcId")
    if vpc_id not in _vpcs:
        return _error("InvalidVpcID.NotFound", f"The vpc ID '{vpc_id}' does not exist", 400)
    # Check for attached subnets
    for s in _subnets.values():
        if s["VpcId"] == vpc_id:
            return _error("DependencyViolation",
                          f"The vpc '{vpc_id}' has dependencies and cannot be deleted.", 400)
    # Check for non-default security groups
    for sg in _security_groups.values():
        if sg["VpcId"] == vpc_id and sg["GroupName"] != "default":
            return _error("DependencyViolation",
                          f"The vpc '{vpc_id}' has dependencies and cannot be deleted.", 400)
    # Check for attached internet gateways
    for igw in _internet_gateways.values():
        for att in igw.get("Attachments", []):
            if att.get("VpcId") == vpc_id:
                return _error("DependencyViolation",
                              f"The vpc '{vpc_id}' has dependencies and cannot be deleted.", 400)
    # Clean up VPC-associated default resources
    to_del_sgs = [sid for sid, sg in _security_groups.items() if sg["VpcId"] == vpc_id]
    for sid in to_del_sgs:
        del _security_groups[sid]
    to_del_rtb = [rid for rid, r in _route_tables.items() if r["VpcId"] == vpc_id]
    for rid in to_del_rtb:
        del _route_tables[rid]
    to_del_acl = [aid for aid, a in _network_acls.items() if a["VpcId"] == vpc_id]
    for aid in to_del_acl:
        del _network_acls[aid]
    del _vpcs[vpc_id]
    return _xml(200, "DeleteVpcResponse", "<return>true</return>")


def _create_default_vpc(p):
    # AWS returns DefaultVpcAlreadyExists if one already exists
    for vpc in _vpcs.values():
        if vpc.get("IsDefault"):
            return _error("DefaultVpcAlreadyExists",
                          "A Default VPC already exists for this account in this region.", 400)
    cidr = "172.31.0.0/16"
    vpc_id = _new_vpc_id()
    acl_id = "acl-" + "".join(random.choices(string.hexdigits[:16], k=17))
    _network_acls[acl_id] = {
        "NetworkAclId": acl_id, "VpcId": vpc_id, "IsDefault": True,
        "Entries": [
            {"RuleNumber": 100, "Protocol": "-1", "RuleAction": "allow", "Egress": False, "CidrBlock": "0.0.0.0/0"},
            {"RuleNumber": 32767, "Protocol": "-1", "RuleAction": "deny", "Egress": False, "CidrBlock": "0.0.0.0/0"},
            {"RuleNumber": 100, "Protocol": "-1", "RuleAction": "allow", "Egress": True, "CidrBlock": "0.0.0.0/0"},
            {"RuleNumber": 32767, "Protocol": "-1", "RuleAction": "deny", "Egress": True, "CidrBlock": "0.0.0.0/0"},
        ],
        "Associations": [], "Tags": [], "OwnerId": get_account_id(),
    }
    rtb_id = "rtb-" + "".join(random.choices(string.hexdigits[:16], k=17))
    rtb_assoc_id = "rtbassoc-" + "".join(random.choices(string.hexdigits[:16], k=17))
    _route_tables[rtb_id] = {
        "RouteTableId": rtb_id, "VpcId": vpc_id, "OwnerId": get_account_id(),
        "Routes": [
            {"DestinationCidrBlock": cidr, "GatewayId": "local", "State": "active", "Origin": "CreateRouteTable"},
        ],
        "Associations": [
            {"RouteTableAssociationId": rtb_assoc_id, "RouteTableId": rtb_id, "Main": True,
             "AssociationState": {"State": "associated"}},
        ],
    }
    sg_id = _new_sg_id()
    _security_groups[sg_id] = {
        "GroupId": sg_id, "GroupName": "default", "Description": "default VPC security group",
        "VpcId": vpc_id, "OwnerId": get_account_id(), "IpPermissions": [],
        "IpPermissionsEgress": [
            {"IpProtocol": "-1", "IpRanges": [{"CidrIp": "0.0.0.0/0"}],
             "Ipv6Ranges": [], "PrefixListIds": [], "UserIdGroupPairs": []},
        ],
    }
    igw_id = _new_igw_id()
    _internet_gateways[igw_id] = {
        "InternetGatewayId": igw_id, "OwnerId": get_account_id(),
        "Attachments": [{"VpcId": vpc_id, "State": "available"}],
    }
    _vpcs[vpc_id] = {
        "VpcId": vpc_id, "CidrBlock": cidr, "State": "available", "IsDefault": True,
        "DhcpOptionsId": "dopt-00000001", "InstanceTenancy": "default",
        "OwnerId": get_account_id(), "DefaultNetworkAclId": acl_id,
        "DefaultSecurityGroupId": sg_id, "MainRouteTableId": rtb_id,
    }
    # Create default subnets (one per AZ, matching AWS behavior)
    for i, (sub_cidr, az_suffix) in enumerate([
        ("172.31.0.0/20", "a"), ("172.31.16.0/20", "b"), ("172.31.32.0/20", "c"),
    ]):
        subnet_id = _new_subnet_id()
        az = f"{get_region()}{az_suffix}"
        _subnets[subnet_id] = {
            "SubnetId": subnet_id, "VpcId": vpc_id, "CidrBlock": sub_cidr,
            "AvailabilityZone": az,
            "AvailabilityZoneId": _az_id_for_zone_name(az),
            "AvailableIpAddressCount": 4091, "State": "available",
            "DefaultForAz": True, "MapPublicIpOnLaunch": True,
            "OwnerId": get_account_id(),
        }
    return _xml(200, "CreateDefaultVpcResponse", _vpc_fields_xml(_vpcs[vpc_id], tag="vpc"))


# ---------------------------------------------------------------------------
# Subnets
# ---------------------------------------------------------------------------

def _describe_subnets(p):
    filter_ids = _parse_member_list(p, "SubnetId")
    filters = _parse_filters(p)
    if filter_ids:
        for sid in filter_ids:
            if sid not in _subnets:
                return _error("InvalidSubnetID.NotFound", f"The subnet ID '{sid}' does not exist", 400)
    items = []
    for subnet in _subnets.values():
        if filter_ids and subnet["SubnetId"] not in filter_ids:
            continue
        if not _matches_subnet_filters(subnet, filters):
            continue
        items.append(_subnet_xml(subnet))
    items, next_xml = _page(p, items, (5, 1000))
    return _xml(200, "DescribeSubnetsResponse", f"<subnetSet>{''.join(items)}</subnetSet>{next_xml}")


def _matches_subnet_filters(subnet, filters):
    if not _resource_matches_tag_filters(subnet["SubnetId"], filters):
        return False
    for name, vals in filters.items():
        if name == "vpc-id":
            if subnet["VpcId"] not in vals:
                return False
        elif name == "availability-zone":
            if subnet["AvailabilityZone"] not in vals:
                return False
        elif name == "subnet-id":
            if subnet["SubnetId"] not in vals:
                return False
        elif name in ("cidr-block", "cidr", "cidrBlock"):
            if subnet["CidrBlock"] not in vals:
                return False
        elif name == "default-for-az":
            val = "true" if subnet.get("DefaultForAz") else "false"
            if val not in vals:
                return False
    return True


def _create_subnet(p):
    vpc_id = _p(p, "VpcId") or _DEFAULT_VPC_ID
    cidr = _p(p, "CidrBlock") or "10.0.1.0/24"
    vpc = _vpcs.get(vpc_id)
    if vpc and _p(p, "CidrBlock"):
        try:
            net = ipaddress.ip_network(cidr, strict=False)
            inside = any(net.subnet_of(ipaddress.ip_network(a["CidrBlock"], strict=False))
                         for a in _vpc_cidr_associations(vpc) if a["State"] == "associated")
        except (ValueError, TypeError):
            inside = True
        if not inside:
            return _error("InvalidSubnet.Range", f"The CIDR '{cidr}' is invalid.", 400)
    # AvailabilityZone and AvailabilityZoneId are one mapping on AWS, never two
    # independent inputs: every CreateSubnet response pairs a zone name with
    # that zone's own id. Honouring a supplied id alongside a conflicting name
    # stored a pair (us-east-1a / use1-az2) that no real account can return, so
    # the id resolves the name when it is the only one given, and the name wins
    # the derivation whenever it is present.
    requested_az = _p(p, "AvailabilityZone")
    requested_az_id = _p(p, "AvailabilityZoneId")
    az = requested_az or _zone_name_for_az_id(requested_az_id) or f"{get_region()}a"
    az_id = _az_id_for_zone_name(az)
    subnet_id = _new_subnet_id()
    _subnets[subnet_id] = {
        "SubnetId": subnet_id,
        "VpcId": vpc_id,
        "CidrBlock": cidr,
        "AvailabilityZone": az,
        "AvailabilityZoneId": az_id,
        "AvailableIpAddressCount": 251,
        "State": "available",
        "DefaultForAz": False,
        "MapPublicIpOnLaunch": False,
        "OwnerId": get_account_id(),
    }
    _parse_tag_specs(p, "subnet", subnet_id)
    return _xml(200, "CreateSubnetResponse", _subnet_fields_xml(_subnets[subnet_id], tag="subnet"))


def _delete_subnet(p):
    subnet_id = _p(p, "SubnetId")
    if subnet_id not in _subnets:
        return _error("InvalidSubnetID.NotFound",
                      f"The subnet ID '{subnet_id}' does not exist", 400)
    if any(eni["SubnetId"] == subnet_id for eni in _network_interfaces.values()):
        return _error("DependencyViolation", f"The subnet '{subnet_id}' has dependencies and cannot be deleted.", 400)
    del _subnets[subnet_id]
    return _xml(200, "DeleteSubnetResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# Internet Gateways
# ---------------------------------------------------------------------------

def _create_internet_gateway(p):
    igw_id = _new_igw_id()
    _internet_gateways[igw_id] = {
        "InternetGatewayId": igw_id,
        "OwnerId": get_account_id(),
        "Attachments": [],
    }
    _parse_tag_specs(p, "internet-gateway", igw_id)
    return _xml(200, "CreateInternetGatewayResponse",
                _igw_fields_xml(_internet_gateways[igw_id], tag="internetGateway"))


def _delete_internet_gateway(p):
    igw_id = _p(p, "InternetGatewayId")
    if igw_id not in _internet_gateways:
        return _error("InvalidInternetGatewayID.NotFound",
                      f"The internet gateway ID '{igw_id}' does not exist", 400)
    del _internet_gateways[igw_id]
    return _xml(200, "DeleteInternetGatewayResponse", "<return>true</return>")


def _describe_internet_gateways(p):
    filter_ids = _parse_member_list(p, "InternetGatewayId")
    filters = _parse_filters(p)
    if filter_ids:
        for gid in filter_ids:
            if gid not in _internet_gateways:
                return _error("InvalidInternetGatewayID.NotFound", f"The internet gateway ID '{gid}' does not exist", 400)
    items = []
    for igw in _internet_gateways.values():
        if filter_ids and igw["InternetGatewayId"] not in filter_ids:
            continue
        if not _resource_matches_tag_filters(igw["InternetGatewayId"], filters):
            continue
        if filters.get("internet-gateway-id") and igw["InternetGatewayId"] not in filters["internet-gateway-id"]:
            continue
        if filters.get("owner-id") and igw["OwnerId"] not in filters["owner-id"]:
            continue
        attachments = igw.get("Attachments", [])
        if filters.get("attachment.vpc-id") and not any(a.get("VpcId") in filters["attachment.vpc-id"] for a in attachments):
            continue
        if filters.get("attachment.state") and not any(a.get("State") in filters["attachment.state"] for a in attachments):
            continue
        items.append(_igw_xml(igw))
    items, next_xml = _page(p, items, (5, 1000))
    return _xml(200, "DescribeInternetGatewaysResponse",
                f"<internetGatewaySet>{''.join(items)}</internetGatewaySet>{next_xml}")


def _attach_internet_gateway(p):
    igw_id = _p(p, "InternetGatewayId")
    vpc_id = _p(p, "VpcId")
    igw = _internet_gateways.get(igw_id)
    if not igw:
        return _error("InvalidInternetGatewayID.NotFound",
                      f"The internet gateway ID '{igw_id}' does not exist", 400)
    if igw.get("Attachments"):
        # An internet gateway attaches to one VPC at a time.
        return _error("Resource.AlreadyAssociated",
                      f"resource {igw_id} is already attached to network "
                      f"{igw['Attachments'][0]['VpcId']}", 400)
    igw["Attachments"] = [{"VpcId": vpc_id, "State": "available"}]
    return _xml(200, "AttachInternetGatewayResponse", "<return>true</return>")


def _detach_internet_gateway(p):
    igw_id = _p(p, "InternetGatewayId")
    igw = _internet_gateways.get(igw_id)
    if igw:
        igw["Attachments"] = []
    return _xml(200, "DetachInternetGatewayResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# VPC / Subnet attribute modifications
# ---------------------------------------------------------------------------

def _modify_vpc_attribute(p):
    vpc_id = _p(p, "VpcId")
    if vpc_id not in _vpcs:
        return _error("InvalidVpcID.NotFound", f"The vpc ID '{vpc_id}' does not exist", 400)
    # EnableDnsSupport / EnableDnsHostnames — store but don't enforce
    for attr in ("EnableDnsSupport.Value", "EnableDnsHostnames.Value", "EnableNetworkAddressUsageMetrics.Value"):
        val = _p(p, attr)
        if val:
            _vpcs[vpc_id][attr.split(".")[0]] = val.lower() == "true"
    return _xml(200, "ModifyVpcAttributeResponse", "<return>true</return>")


def _describe_vpc_attribute(p):
    vpc_id = _p(p, "VpcId")
    attribute = _p(p, "Attribute")
    if vpc_id not in _vpcs:
        return _error("InvalidVpcID.NotFound", f"The vpc ID '{vpc_id}' does not exist", 400)
    vpc = _vpcs[vpc_id]
    if attribute == "enableDnsSupport":
        val = vpc.get("EnableDnsSupport", True)
        return _xml(200, "DescribeVpcAttributeResponse",
                    f"<vpcId>{_esc(str(vpc_id))}</vpcId><enableDnsSupport><value>{'true' if val else 'false'}</value></enableDnsSupport>")
    elif attribute == "enableDnsHostnames":
        val = vpc.get("EnableDnsHostnames", False)
        return _xml(200, "DescribeVpcAttributeResponse",
                    f"<vpcId>{_esc(str(vpc_id))}</vpcId><enableDnsHostnames><value>{'true' if val else 'false'}</value></enableDnsHostnames>")
    elif attribute == "enableNetworkAddressUsageMetrics":
        return _xml(200, "DescribeVpcAttributeResponse",
                    f"<vpcId>{_esc(str(vpc_id))}</vpcId><enableNetworkAddressUsageMetrics><value>"
                    f"{'true' if vpc.get('EnableNetworkAddressUsageMetrics') else 'false'}"
                    "</value></enableNetworkAddressUsageMetrics>")
    return _xml(200, "DescribeVpcAttributeResponse", f"<vpcId>{_esc(str(vpc_id))}</vpcId>")


def _describe_vpc_classic_link(p):
    """Stub — ClassicLink is deprecated, return empty set."""
    return _xml(200, "DescribeVpcClassicLinkResponse", "<vpcSet/>")


def _describe_vpc_classic_link_dns_support(p):
    """Stub — ClassicLink DNS support, return empty set."""
    return _xml(200, "DescribeVpcClassicLinkDnsSupportResponse", "<vpcs/>")


def _subnet_dns_name_options(subnet):
    """A subnet's PrivateDnsNameOptionsOnLaunch, defaulted when never set."""
    return subnet.get("PrivateDnsNameOptionsOnLaunch") or {
        "HostnameType": "ip-name",
        "EnableResourceNameDnsARecord": False,
        "EnableResourceNameDnsAAAARecord": False,
    }


def _modify_subnet_attribute(p):
    subnet_id = _p(p, "SubnetId")
    if subnet_id not in _subnets:
        return _error("InvalidSubnetID.NotFound",
                      f"The subnet ID '{subnet_id}' does not exist", 400)
    subnet = _subnets[subnet_id]
    val = _p(p, "MapPublicIpOnLaunch.Value")
    if val:
        subnet["MapPublicIpOnLaunch"] = val.lower() == "true"
    if _p(p, "EnableDns64.Value"):
        subnet["EnableDns64"] = _p(p, "EnableDns64.Value").lower() == "true"
    options = dict(_subnet_dns_name_options(subnet))
    hostname_type = _p(p, "PrivateDnsHostnameTypeOnLaunch")
    if hostname_type:
        options["HostnameType"] = hostname_type
    for member in ("EnableResourceNameDnsARecord", "EnableResourceNameDnsAAAARecord"):
        val = _p(p, f"{member}OnLaunch.Value")
        if val:
            options[member] = val.lower() == "true"
    if options != _subnet_dns_name_options(subnet):
        subnet["PrivateDnsNameOptionsOnLaunch"] = options
    return _xml(200, "ModifySubnetAttributeResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# Route Tables
# ---------------------------------------------------------------------------

def _create_route_table(p):
    vpc_id = _p(p, "VpcId") or _DEFAULT_VPC_ID
    rtb_id = "rtb-" + "".join(random.choices(string.hexdigits[:16], k=17))
    _route_tables[rtb_id] = {
        "RouteTableId": rtb_id,
        "VpcId": vpc_id,
        "OwnerId": get_account_id(),
        "Routes": [
            {"DestinationCidrBlock": _vpcs.get(vpc_id, {}).get("CidrBlock", "10.0.0.0/16"),
             "GatewayId": "local", "State": "active", "Origin": "CreateRouteTable"},
        ],
        "Associations": [],
    }
    _parse_tag_specs(p, "route-table", rtb_id)
    return _xml(200, "CreateRouteTableResponse",
                _rtb_fields_xml(_route_tables[rtb_id], tag="routeTable"))


def _delete_route_table(p):
    rtb_id = _p(p, "RouteTableId")
    if rtb_id not in _route_tables:
        return _error("InvalidRouteTableID.NotFound",
                      f"The route table '{rtb_id}' does not exist", 400)
    del _route_tables[rtb_id]
    return _xml(200, "DeleteRouteTableResponse", "<return>true</return>")


def _describe_route_tables(p):
    filter_ids = _parse_member_list(p, "RouteTableId")
    filters = _parse_filters(p)
    results = []
    for rtb in _route_tables.values():
        if filter_ids and rtb["RouteTableId"] not in filter_ids:
            continue
        if not _resource_matches_tag_filters(rtb["RouteTableId"], filters):
            continue
        # Filter by association.route-table-association-id
        assoc_filter = filters.get("association.route-table-association-id", [])
        if assoc_filter:
            assoc_ids = [a["RouteTableAssociationId"] for a in rtb.get("Associations", [])]
            if not any(af in assoc_ids for af in assoc_filter):
                continue
        # Filter by association.subnet-id
        subnet_filter = filters.get("association.subnet-id", [])
        if subnet_filter:
            subnet_ids = [a.get("SubnetId", "") for a in rtb.get("Associations", [])]
            if not any(sf in subnet_ids for sf in subnet_filter):
                continue
        # Filter by association.main
        main_filter = filters.get("association.main", [])
        if main_filter:
            want_main = main_filter[0].lower() == "true"
            has_main = any(a.get("Main") for a in rtb.get("Associations", []))
            if has_main != want_main:
                continue
        # Filter by vpc-id
        vpc_filter = filters.get("vpc-id", [])
        if vpc_filter and rtb.get("VpcId", "") not in vpc_filter:
            continue
        results.append(rtb)
    results, next_xml = _page(p, results, (5, 100))
    items = "".join(_rtb_fields_xml(rtb) for rtb in results)
    return _xml(200, "DescribeRouteTablesResponse",
                f"<routeTableSet>{items}</routeTableSet>{next_xml}")


def _associate_route_table(p):
    rtb_id = _p(p, "RouteTableId")
    subnet_id = _p(p, "SubnetId")
    rtb = _route_tables.get(rtb_id)
    if not rtb:
        return _error("InvalidRouteTableID.NotFound",
                      f"The route table '{rtb_id}' does not exist", 400)
    assoc_id = "rtbassoc-" + "".join(random.choices(string.hexdigits[:16], k=17))
    rtb["Associations"].append({
        "RouteTableAssociationId": assoc_id,
        "RouteTableId": rtb_id,
        "SubnetId": subnet_id,
        "Main": False,
        "AssociationState": {"State": "associated"},
    })
    return _xml(200, "AssociateRouteTableResponse",
                f"<associationId>{_esc(str(assoc_id))}</associationId>")


def _disassociate_route_table(p):
    assoc_id = _p(p, "AssociationId")
    for rtb in _route_tables.values():
        rtb["Associations"] = [
            a for a in rtb["Associations"]
            if a["RouteTableAssociationId"] != assoc_id
        ]
    return _xml(200, "DisassociateRouteTableResponse", "<return>true</return>")


_ROUTE_DESTINATIONS = ("DestinationCidrBlock", "DestinationIpv6CidrBlock", "DestinationPrefixListId")
_ROUTE_TARGETS = (
    "GatewayId", "NatGatewayId", "InstanceId", "VpcPeeringConnectionId", "TransitGatewayId",
    "NetworkInterfaceId", "VpcEndpointId", "EgressOnlyInternetGatewayId", "CarrierGatewayId",
    "LocalGatewayId", "CoreNetworkArn", "OdbNetworkArn",
)


def _route_destination(p):
    for key in _ROUTE_DESTINATIONS:
        if _p(p, key):
            return key, _p(p, key)
    return "DestinationCidrBlock", ""


def _set_route_target(route, p):
    for key in _ROUTE_TARGETS:
        route.pop(key, None)
    for key in _ROUTE_TARGETS:
        if _p(p, key):
            route[key] = _p(p, key)
            return
    route["GatewayId"] = "local"


def _create_route(p):
    rtb_id = _p(p, "RouteTableId")
    rtb = _route_tables.get(rtb_id)
    if not rtb:
        return _error("InvalidRouteTableID.NotFound",
                      f"The route table '{rtb_id}' does not exist", 400)
    dest_key, dest = _route_destination(p)
    route = {dest_key: dest, "State": "active", "Origin": "CreateRoute"}
    _set_route_target(route, p)
    rtb["Routes"].append(route)
    return _xml(200, "CreateRouteResponse", "<return>true</return>")


def _replace_route(p):
    rtb_id = _p(p, "RouteTableId")
    rtb = _route_tables.get(rtb_id)
    if not rtb:
        return _error("InvalidRouteTableID.NotFound",
                      f"The route table '{rtb_id}' does not exist", 400)
    dest_key, dest = _route_destination(p)
    for route in rtb["Routes"]:
        if route.get(dest_key) == dest:
            _set_route_target(route, p)
            break
    return _xml(200, "ReplaceRouteResponse", "<return>true</return>")


def _delete_route(p):
    rtb_id = _p(p, "RouteTableId")
    rtb = _route_tables.get(rtb_id)
    if not rtb:
        return _error("InvalidRouteTableID.NotFound",
                      f"The route table '{rtb_id}' does not exist", 400)
    dest_key, dest = _route_destination(p)
    rtb["Routes"] = [r for r in rtb["Routes"] if r.get(dest_key) != dest]
    return _xml(200, "DeleteRouteResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# Network Interfaces (ENI)
# ---------------------------------------------------------------------------

def _create_network_interface(p):
    subnet_id = _p(p, "SubnetId") or _DEFAULT_SUBNET_ID
    description = _p(p, "Description") or ""
    sg_ids = _parse_member_list(p, "SecurityGroupId")
    if not sg_ids:
        sg_ids = [_DEFAULT_SG_ID]
    eni_id = "eni-" + "".join(random.choices(string.hexdigits[:16], k=17))
    private_ips = []
    j = 1
    while _p(p, f"PrivateIpAddresses.{j}.PrivateIpAddress"):
        private_ips.append({"PrivateIpAddress": _p(p, f"PrivateIpAddresses.{j}.PrivateIpAddress"),
                            "Primary": _p(p, f"PrivateIpAddresses.{j}.Primary").lower() == "true"})
        j += 1
    private_ip = _p(p, "PrivateIpAddress") or next(
        (e["PrivateIpAddress"] for e in private_ips if e["Primary"]), None) or (
        private_ips[0]["PrivateIpAddress"] if private_ips else _random_ip("10.0"))
    private_ips = [{"PrivateIpAddress": private_ip, "Primary": True}] + [
        {"PrivateIpAddress": e["PrivateIpAddress"], "Primary": False}
        for e in private_ips if e["PrivateIpAddress"] != private_ip]
    for _ in range(int(_p(p, "SecondaryPrivateIpAddressCount") or 0)):
        private_ips.append({"PrivateIpAddress": _random_ip("10.0"), "Primary": False})
    az = _subnets.get(subnet_id, {}).get("AvailabilityZone", f"{get_region()}a")
    _network_interfaces[eni_id] = {
        "NetworkInterfaceId": eni_id,
        "SubnetId": subnet_id,
        "VpcId": _subnets.get(subnet_id, {}).get("VpcId", _DEFAULT_VPC_ID),
        "AvailabilityZone": az,
        "Description": description,
        "OwnerId": get_account_id(),
        "Status": "available",
        "PrivateIpAddress": private_ip,
        "PrivateIpAddresses": private_ips,
        "InterfaceType": _p(p, "InterfaceType") or "interface",
        "SourceDestCheck": True,
        "MacAddress": ":".join(f"{random.randint(0,255):02x}" for _ in range(6)),
        "Groups": [
            {"GroupId": sg, "GroupName": _security_groups.get(sg, {}).get("GroupName", sg)}
            for sg in sg_ids
        ],
        "Attachment": None,
    }
    _parse_tag_specs(p, "network-interface", eni_id)
    return _xml(200, "CreateNetworkInterfaceResponse",
                _eni_fields_xml(_network_interfaces[eni_id], tag="networkInterface"))


def _delete_network_interface(p):
    eni_id = _p(p, "NetworkInterfaceId")
    if eni_id not in _network_interfaces:
        return _error("InvalidNetworkInterfaceID.NotFound",
                      f"The network interface '{eni_id}' does not exist", 400)
    if _network_interfaces[eni_id].get("Status") == "in-use":
        return _error("InvalidParameterValue", f"Network interface '{eni_id}' is currently in use.", 400)
    del _network_interfaces[eni_id]
    return _xml(200, "DeleteNetworkInterfaceResponse", "<return>true</return>")


def _describe_network_interfaces(p):
    filter_ids = _parse_member_list(p, "NetworkInterfaceId")
    filters = _parse_filters(p)
    enis = [eni for eni in _network_interfaces.values()
            if (not filter_ids or eni["NetworkInterfaceId"] in filter_ids)
            and all(eni[key] in filters[name] for name, key in _ENI_FILTERS.items() if name in filters)]
    enis, next_xml = (enis, "") if filter_ids else _page(p, enis, (5, 1000))
    items = "".join(_eni_fields_xml(eni) for eni in enis)
    return _xml(200, "DescribeNetworkInterfacesResponse",
                f"<networkInterfaceSet>{items}</networkInterfaceSet>{next_xml}")


_ENI_FILTERS = {"description": "Description", "subnet-id": "SubnetId"}


def create_load_balancer_interfaces(description, subnet_ids, sg_ids):
    """A network load balancer's interfaces: one per subnet, in use, with an address in the
    subnet and the load balancer's security groups (AWS capture). Called by alb."""
    for subnet_id in subnet_ids:
        subnet = _subnets.get(subnet_id)
        if not subnet:
            continue
        net = ipaddress.ip_network(subnet["CidrBlock"], strict=False)
        eni_id = "eni-" + "".join(random.choices(string.hexdigits[:16], k=17))
        _network_interfaces[eni_id] = {
            "NetworkInterfaceId": eni_id,
            "SubnetId": subnet_id,
            "VpcId": subnet["VpcId"],
            "AvailabilityZone": subnet["AvailabilityZone"],
            "Description": description,
            "OwnerId": get_account_id(),
            "Status": "in-use",
            "PrivateIpAddress": str(net.network_address + random.randint(4, net.num_addresses - 2)),
            "InterfaceType": "network_load_balancer",
            "SourceDestCheck": False,
            "MacAddress": ":".join(f"{random.randint(0,255):02x}" for _ in range(6)),
            "Groups": [
                {"GroupId": sg, "GroupName": _security_groups.get(sg, {}).get("GroupName", sg)}
                for sg in sg_ids
            ],
            "RequesterManaged": True,
            "Attachment": {"AttachmentId": "ela-attach-" + "".join(random.choices(string.hexdigits[:16], k=17)),
                           "DeviceIndex": 1, "Status": "attached", "DeleteOnTermination": False,
                           "InstanceOwnerId": "amazon-aws"},
        }


def network_load_balancer_at(private_ip):
    """The "net/<name>/<id>" of the Network Load Balancer whose interface holds private_ip, or None."""
    for eni in _network_interfaces.values():
        if eni["PrivateIpAddress"] == private_ip and eni.get("InterfaceType") == "network_load_balancer":
            return eni["Description"][len("ELB "):]
    return None


def delete_load_balancer_interfaces(description):
    for eni_id in [k for k, eni in _network_interfaces.items() if eni["Description"] == description]:
        del _network_interfaces[eni_id]


def _attach_network_interface(p):
    eni_id = _p(p, "NetworkInterfaceId")
    instance_id = _p(p, "InstanceId")
    device_index = _p(p, "DeviceIndex") or "1"
    eni = _network_interfaces.get(eni_id)
    if not eni:
        return _error("InvalidNetworkInterfaceID.NotFound",
                      f"The network interface '{eni_id}' does not exist", 400)
    attachment_id = "eni-attach-" + "".join(random.choices(string.hexdigits[:16], k=17))
    eni["Status"] = "in-use"
    eni["Attachment"] = {
        "AttachmentId": attachment_id,
        "InstanceId": instance_id,
        "DeviceIndex": int(device_index),
        "Status": "attached",
        "AttachTime": _now_ts(),
    }
    return _xml(200, "AttachNetworkInterfaceResponse",
                f"<attachmentId>{_esc(str(attachment_id))}</attachmentId>")


def _detach_network_interface(p):
    attachment_id = _p(p, "AttachmentId")
    if attachment_id.startswith("ela-attach-"):
        return _error("OperationNotPermitted", "You are not allowed to manage 'ela-attach' attachments.", 400)
    for eni in _network_interfaces.values():
        if eni.get("Attachment", {}) and eni["Attachment"].get("AttachmentId") == attachment_id:
            eni["Status"] = "available"
            eni["Attachment"] = None
            break
    return _xml(200, "DetachNetworkInterfaceResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# VPC Endpoints
# ---------------------------------------------------------------------------

def _create_vpc_endpoint(p):
    vpc_id = _p(p, "VpcId") or _DEFAULT_VPC_ID
    service_name = _p(p, "ServiceName") or ""
    endpoint_type = _p(p, "VpcEndpointType") or "Gateway"
    vpce_id = "vpce-" + "".join(random.choices(string.hexdigits[:16], k=17))
    _vpc_endpoints[vpce_id] = {
        "VpcEndpointId": vpce_id,
        "VpcEndpointType": endpoint_type,
        "VpcId": vpc_id,
        "ServiceName": service_name,
        "State": "available",
        "RouteTableIds": _parse_member_list(p, "RouteTableId"),
        "SubnetIds": _parse_member_list(p, "SubnetId"),
        "OwnerId": get_account_id(),
        "GroupIds": _parse_member_list(p, "SecurityGroupId"),
    }
    _apply_vpce_options(_vpc_endpoints[vpce_id], p)
    _parse_tag_specs(p, "vpc-endpoint", vpce_id)
    return _xml(200, "CreateVpcEndpointResponse",
                _vpce_fields_xml(_vpc_endpoints[vpce_id], tag="vpcEndpoint"))


def _delete_vpc_endpoints(p):
    ids = _parse_member_list(p, "VpcEndpointId")
    for vpce_id in ids:
        _vpc_endpoints.pop(vpce_id, None)
        _tags.pop(vpce_id, None)
    return _xml(200, "DeleteVpcEndpointsResponse", "<unsuccessful/>")


def _describe_vpc_endpoints(p):
    filter_ids = _parse_member_list(p, "VpcEndpointId")
    eps = [ep for ep in _vpc_endpoints.values()
           if not filter_ids or ep["VpcEndpointId"] in filter_ids]
    eps, next_xml = _page(p, eps, (1, 1000))
    items = "".join(_vpce_fields_xml(ep) for ep in eps)
    return _xml(200, "DescribeVpcEndpointsResponse",
                f"<vpcEndpointSet>{items}</vpcEndpointSet>{next_xml}")


# Services available as VPC endpoints. s3 and dynamodb are Gateway endpoints
# (free, route-table-based); the rest are Interface (PrivateLink).
_VPCE_GATEWAY_SERVICES = ("s3", "dynamodb")
_VPCE_INTERFACE_SERVICES = (
    "ec2", "sts", "logs", "sqs", "sns", "kinesis", "lambda",
    "ssm", "ssmmessages", "ec2messages", "secretsmanager", "kms",
    "monitoring", "events", "ecr.api", "ecr.dkr", "execute-api",
)


def _describe_vpc_endpoint_services(p):
    region = get_region()
    azs = [f"{region}a", f"{region}b", f"{region}c"]
    requested = _parse_member_list(p, "ServiceName")
    filters = _parse_filters(p)
    name_filters = filters.get("service-name", [])
    type_filters = filters.get("service-type", [])

    catalog = []
    for svc in _VPCE_GATEWAY_SERVICES:
        catalog.append((f"com.amazonaws.{region}.{svc}", "Gateway"))
    for svc in _VPCE_INTERFACE_SERVICES:
        catalog.append((f"com.amazonaws.{region}.{svc}", "Interface"))

    selected = []
    for name, stype in catalog:
        if requested and name not in requested:
            continue
        if name_filters and name not in name_filters:
            continue
        if type_filters and stype not in type_filters:
            continue
        selected.append((name, stype))

    selected, next_xml = _page(p, selected, (1, 1000))
    name_items = "".join(f"<item>{_esc(str(n))}</item>" for n, _ in selected)
    az_items = "".join(f"<item>{_esc(str(az))}</item>" for az in azs)

    detail_items = []
    for name, stype in selected:
        short = name.rsplit(".", 1)[-1]
        if stype == "Gateway":
            base_dns = f"<item>{short}.{region}.amazonaws.com</item>"
            private_dns = ""
        else:
            base_dns = f"<item>{short}.{region}.vpce.amazonaws.com</item>"
            private_dns = f"<privateDnsName>{short}.{region}.amazonaws.com</privateDnsName>"
        detail_items.append(f"""<item>
            <serviceName>{_esc(str(name))}</serviceName>
            <serviceId>vpce-svc-{hashlib.sha256(name.encode()).hexdigest()[:12]}</serviceId>
            <serviceType><item><serviceType>{_esc(str(stype))}</serviceType></item></serviceType>
            <availabilityZoneSet>{az_items}</availabilityZoneSet>
            <owner>amazon</owner>
            <baseEndpointDnsNameSet>{base_dns}</baseEndpointDnsNameSet>
            {private_dns}
            <vpcEndpointPolicySupported>{_esc(str('false' if stype == 'Gateway' else 'true'))}</vpcEndpointPolicySupported>
            <acceptanceRequired>false</acceptanceRequired>
            <managesVpcEndpoints>false</managesVpcEndpoints>
            <supportedIpAddressTypeSet><item>ipv4</item></supportedIpAddressTypeSet>
        </item>""")

    return _xml(200, "DescribeVpcEndpointServicesResponse", f"""
        <serviceNameSet>{name_items}</serviceNameSet>
        <serviceDetailSet>{''.join(detail_items)}</serviceDetailSet>
        {next_xml}
    """)


def _describe_availability_zones(p):
    """AZ ids are deliberately unlike the zone names: AWS shuffles names per account, so AZa is different,
    while az1 is the same across accounts. The shuffle on AWS is per-account stable."""

    region = get_region()
    # 3 AZs with a=1, b=2, c=3 for ministack
    zones = [(f"{region}{letter}", _az_id_for_zone_name(f"{region}{letter}")) for letter in "abc"]
    # groupName / networkBorderGroup / optInStatus are optional members, so an
    # SDK silently returns a zone with those keys absent rather than erroring —
    # a consumer that reads them (Terraform's aws_availability_zones exposes
    # group_names and opt_in_status) gets an empty answer instead of a failure.
    # Standard Availability Zones sit in the region's single zone group and
    # never require an opt-in.
    group_name = f"{region}-zg-1"
    items = "".join(f"""<item>
        <zoneName>{_esc(str(name))}</zoneName>
        <zoneState>available</zoneState>
        <regionName>{_esc(str(region))}</regionName>
        <zoneId>{_esc(str(zone_id))}</zoneId>
        <groupName>{_esc(str(group_name))}</groupName>
        <networkBorderGroup>{_esc(str(region))}</networkBorderGroup>
        <optInStatus>opt-in-not-required</optInStatus>
        <zoneType>availability-zone</zoneType>
    </item>""" for name, zone_id in zones)
    return _xml(200, "DescribeAvailabilityZonesResponse",
                f"<availabilityZoneInfo>{items}</availabilityZoneInfo>")


# Standard commercial AWS regions (us-gov-* / cn-* served by separate partitions
# in real AWS, so excluded). opt-in-not-required matches AWS for legacy regions
# enabled by default; newer regions surface as opted-in for the stub.
_AWS_REGIONS = [
    ("us-east-1", "opt-in-not-required"),
    ("us-east-2", "opt-in-not-required"),
    ("us-west-1", "opt-in-not-required"),
    ("us-west-2", "opt-in-not-required"),
    ("af-south-1", "opted-in"),
    ("ap-east-1", "opted-in"),
    ("ap-south-1", "opt-in-not-required"),
    ("ap-south-2", "opted-in"),
    ("ap-northeast-1", "opt-in-not-required"),
    ("ap-northeast-2", "opt-in-not-required"),
    ("ap-northeast-3", "opt-in-not-required"),
    ("ap-southeast-1", "opt-in-not-required"),
    ("ap-southeast-2", "opt-in-not-required"),
    ("ap-southeast-3", "opted-in"),
    ("ap-southeast-4", "opted-in"),
    ("ap-southeast-5", "opted-in"),
    ("ca-central-1", "opt-in-not-required"),
    ("ca-west-1", "opted-in"),
    ("eu-central-1", "opt-in-not-required"),
    ("eu-central-2", "opted-in"),
    ("eu-west-1", "opt-in-not-required"),
    ("eu-west-2", "opt-in-not-required"),
    ("eu-west-3", "opt-in-not-required"),
    ("eu-north-1", "opt-in-not-required"),
    ("eu-south-1", "opted-in"),
    ("eu-south-2", "opted-in"),
    ("il-central-1", "opted-in"),
    ("me-south-1", "opted-in"),
    ("me-central-1", "opted-in"),
    ("sa-east-1", "opt-in-not-required"),
    ("mx-central-1", "opted-in"),
]


def _describe_regions(p):
    requested = _parse_member_list(p, "RegionName")
    all_regions = _p(p, "AllRegions", "").lower() == "true"
    items_xml = []
    for name, opt_in in _AWS_REGIONS:
        if requested and name not in requested:
            continue
        # Without AllRegions, AWS omits regions that are disabled (not-opted-in).
        # The stub treats every listed region as enabled, so AllRegions has no
        # filtering effect here — it's accepted for SDK compatibility.
        items_xml.append(
            f"<item><regionName>{_esc(str(name))}</regionName>"
            f"<regionEndpoint>ec2.{name}.amazonaws.com</regionEndpoint>"
            f"<optInStatus>{_esc(str(opt_in))}</optInStatus></item>"
        )
    _ = all_regions
    return _xml(200, "DescribeRegionsResponse",
                f"<regionInfo>{''.join(items_xml)}</regionInfo>")


# ---------------------------------------------------------------------------
# Elastic IPs
# ---------------------------------------------------------------------------

def _allocate_address(p):
    domain = _p(p, "Domain") or "vpc"
    allocation_id = f"eipalloc-{new_uuid().replace('-','')[:17]}"
    public_ip = _p(p, "Address") or _random_ip("52.")
    pool = _p(p, "PublicIpv4Pool") or "amazon"
    border_group = _p(p, "NetworkBorderGroup") or get_region()
    _addresses[allocation_id] = {
        "AllocationId": allocation_id,
        "PublicIp": public_ip,
        "Domain": domain,
        "AssociationId": None,
        "InstanceId": None,
        "NetworkInterfaceId": None,
        "PrivateIpAddress": None,
        "PublicIpv4Pool": pool,
        "NetworkBorderGroup": border_group,
    }
    _parse_tag_specs(p, "elastic-ip", allocation_id)
    return _xml(200, "AllocateAddressResponse", f"""
        <publicIp>{_esc(str(public_ip))}</publicIp>
        <domain>{_esc(str(domain))}</domain>
        <allocationId>{_esc(str(allocation_id))}</allocationId>
        <publicIpv4Pool>{_esc(pool)}</publicIpv4Pool>
        <networkBorderGroup>{_esc(border_group)}</networkBorderGroup>""")


def _release_address(p):
    allocation_id = _p(p, "AllocationId")
    if allocation_id and allocation_id in _addresses:
        del _addresses[allocation_id]
        _tags.pop(allocation_id, None)
    elif allocation_id:
        return _error("InvalidAllocationID.NotFound",
                      f"The allocation ID '{allocation_id}' does not exist", 400)
    return _xml(200, "ReleaseAddressResponse", "<return>true</return>")


def _associate_address(p):
    allocation_id = _p(p, "AllocationId")
    instance_id = _p(p, "InstanceId")
    addr = _addresses.get(allocation_id)
    if not addr:
        return _error("InvalidAllocationID.NotFound",
                      f"The allocation ID '{allocation_id}' does not exist", 400)
    association_id = f"eipassoc-{new_uuid().replace('-','')[:17]}"
    eni_id = _p(p, "NetworkInterfaceId")
    eni = _network_interfaces.get(eni_id) if eni_id else None
    if eni and not instance_id:
        instance_id = (eni.get("Attachment") or {}).get("InstanceId")
    addr["AssociationId"] = association_id
    addr["InstanceId"] = instance_id or None
    addr["NetworkInterfaceId"] = eni_id or None
    addr["PrivateIpAddress"] = _p(p, "PrivateIpAddress") or (
        eni.get("PrivateIpAddress") if eni else _instances.get(instance_id, {}).get("PrivateIpAddress")) or None
    if instance_id in _instances:
        _set_public_ip(_instances[instance_id], addr["PublicIp"])
    return _xml(200, "AssociateAddressResponse",
                f"<return>true</return><associationId>{_esc(str(association_id))}</associationId>")


def _disassociate_address(p):
    association_id = _p(p, "AssociationId")
    for addr in _addresses.values():
        if addr.get("AssociationId") == association_id:
            inst = _instances.get(addr.get("InstanceId")) if addr.get("InstanceId") else None
            if inst and inst["State"]["Name"] in ("pending", "running"):
                _set_public_ip(inst, _random_ip("54."))
            elif inst:
                _set_public_ip(inst, None)
            addr["AssociationId"] = None
            addr["InstanceId"] = None
            addr["NetworkInterfaceId"] = None
            addr["PrivateIpAddress"] = None
            break
    return _xml(200, "DisassociateAddressResponse", "<return>true</return>")


def _describe_addresses(p):
    filter_ids = _parse_member_list(p, "AllocationId")
    items = ""
    for addr in _addresses.values():
        if filter_ids and addr["AllocationId"] not in filter_ids:
            continue
        assoc = f"<associationId>{_esc(str(addr['AssociationId']))}</associationId>" if addr["AssociationId"] else ""
        inst = f"<instanceId>{_esc(str(addr['InstanceId']))}</instanceId>" if addr["InstanceId"] else ""
        for key, tag in (("NetworkInterfaceId", "networkInterfaceId"), ("PrivateIpAddress", "privateIpAddress"),
                         ("PublicIpv4Pool", "publicIpv4Pool"), ("NetworkBorderGroup", "networkBorderGroup")):
            if addr.get(key):
                inst += f"<{tag}>{_esc(addr[key])}</{tag}>"
        if addr.get("NetworkInterfaceId"):
            inst += f"<networkInterfaceOwnerId>{get_account_id()}</networkInterfaceOwnerId>"
        items += f"""<item>
            <allocationId>{_esc(str(addr['AllocationId']))}</allocationId>
            <publicIp>{_esc(str(addr['PublicIp']))}</publicIp>
            <domain>{_esc(str(addr['Domain']))}</domain>
            {assoc}{inst}
            {_tag_set_xml(addr['AllocationId'])}
        </item>"""
    return _xml(200, "DescribeAddressesResponse", f"<addressesSet>{items}</addressesSet>")


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------


def _tag_set_xml(resource_id):
    """Build <tagSet> XML from _tags for a resource. Returns <tagSet/> if no tags."""
    tag_list = _tags.get(resource_id, [])
    if not tag_list:
        return "<tagSet/>"
    items = "".join(
        f"<item><key>{_esc(t['Key'])}</key><value>{_esc(t.get('Value', ''))}</value></item>"
        for t in tag_list
    )
    return f"<tagSet>{items}</tagSet>"


def _create_tags(p):
    resource_ids = _parse_member_list(p, "ResourceId")
    tags = _parse_tags(p)
    for rid in resource_ids:
        existing = _tags.setdefault(rid, [])
        existing_map = {t["Key"]: i for i, t in enumerate(existing)}
        for tag in tags:
            idx = existing_map.get(tag["Key"])
            if idx is not None:
                existing[idx] = tag
            else:
                existing.append(tag)
                existing_map[tag["Key"]] = len(existing) - 1
    return _xml(200, "CreateTagsResponse", "<return>true</return>")


def _delete_tags(p):
    resource_ids = _parse_member_list(p, "ResourceId")
    tags_to_remove = _parse_tags(p)
    keys_to_remove = {t["Key"] for t in tags_to_remove}
    for rid in resource_ids:
        if rid in _tags:
            _tags[rid] = [t for t in _tags[rid] if t["Key"] not in keys_to_remove]
    return _xml(200, "DeleteTagsResponse", "<return>true</return>")


def _describe_tags(p):
    filters = _parse_filters(p)
    filter_resource_ids = set(filters.get("resource-id", []))
    filter_resource_types = set(filters.get("resource-type", []))
    filter_keys = set(filters.get("key", []))
    filter_values = set(filters.get("value", []))

    items = []
    for rid, tag_list in _tags.items():
        if filter_resource_ids and rid not in filter_resource_ids:
            continue
        resource_type = _guess_resource_type(rid)
        if filter_resource_types and resource_type not in filter_resource_types:
            continue
        for tag in tag_list:
            if filter_keys and tag["Key"] not in filter_keys:
                continue
            if filter_values and tag.get("Value", "") not in filter_values:
                continue
            items.append(f"""<item>
                <resourceId>{_esc(str(rid))}</resourceId>
                <resourceType>{_esc(str(resource_type))}</resourceType>
                <key>{_esc(tag['Key'])}</key>
                <value>{_esc(tag['Value'])}</value>
            </item>""")
    items, next_xml = _page(p, items, (5, 1000))
    return _xml(200, "DescribeTagsResponse", f"<tagSet>{''.join(items)}</tagSet>{next_xml}")


# ---------------------------------------------------------------------------
# EBS Volumes
# ---------------------------------------------------------------------------

def _new_volume_id():
    return "vol-" + "".join(random.choices(string.hexdigits[:16], k=17))

def _new_snapshot_id():
    return "snap-" + "".join(random.choices(string.hexdigits[:16], k=17))


def _create_volume(p):
    vol_id = _new_volume_id()
    az = _p(p, "AvailabilityZone") or f"{get_region()}a"
    size = int(_p(p, "Size") or "8")
    vol_type = _p(p, "VolumeType") or "gp2"
    snapshot_id = _p(p, "SnapshotId") or ""
    iops = _p(p, "Iops") or ""
    encrypted = _p(p, "Encrypted") or "false"
    now = _now_ts()
    _volumes[vol_id] = {
        "VolumeId": vol_id,
        "Size": size,
        "AvailabilityZone": az,
        "State": "available",
        "VolumeType": vol_type,
        "SnapshotId": snapshot_id,
        "Iops": int(iops) if iops else (3000 if vol_type in ("gp3", "io1", "io2") else 0),
        "Encrypted": encrypted.lower() == "true" or bool(_p(p, "KmsKeyId")),
        "CreateTime": now,
        "Attachments": [],
        "MultiAttachEnabled": _p(p, "MultiAttachEnabled").lower() == "true",
        "Throughput": int(_p(p, "Throughput")) if _p(p, "Throughput") else (125 if vol_type == "gp3" else 0),
    }
    if _p(p, "KmsKeyId"):
        _volumes[vol_id]["KmsKeyId"] = _p(p, "KmsKeyId")
    # Process TagSpecifications
    i = 1
    while _p(p, f"TagSpecification.{i}.ResourceType"):
        if _p(p, f"TagSpecification.{i}.ResourceType") == "volume":
            vol_tags = []
            j = 1
            while _p(p, f"TagSpecification.{i}.Tag.{j}.Key"):
                vol_tags.append({"Key": _p(p, f"TagSpecification.{i}.Tag.{j}.Key"),
                                 "Value": _p(p, f"TagSpecification.{i}.Tag.{j}.Value", "")})
                j += 1
            if vol_tags:
                _tags[vol_id] = vol_tags
        i += 1
    return _xml(200, "CreateVolumeResponse", _volume_inner_xml(_volumes[vol_id]))


def _delete_volume(p):
    vol_id = _p(p, "VolumeId")
    if vol_id not in _volumes:
        return _error("InvalidVolume.NotFound", f"The volume '{vol_id}' does not exist.", 400)
    vol = _volumes[vol_id]
    if vol["Attachments"]:
        return _error("VolumeInUse", f"Volume {vol_id} is currently attached.", 400)
    del _volumes[vol_id]
    return _xml(200, "DeleteVolumeResponse", "<return>true</return>")


def _volume_matches_filters(vol, filters):
    """Apply the DescribeVolumes filters, except the tag ones the shared helper handles."""
    scalars = {
        "volume-id": vol["VolumeId"],
        "size": str(vol["Size"]),
        "status": vol["State"],
        "volume-type": vol["VolumeType"],
        "availability-zone": vol["AvailabilityZone"],
        "snapshot-id": vol.get("SnapshotId") or "",
        "create-time": vol.get("CreateTime") or "",
        "encrypted": "true" if vol.get("Encrypted") else "false",
        "multi-attach-enabled": "true" if vol.get("MultiAttachEnabled") else "false",
    }
    for name, value in scalars.items():
        if filters.get(name) and value not in filters[name]:
            return False
    # attachment.* matches when any one attachment matches, like the gateway describes.
    attachments = vol.get("Attachments", [])
    for name, key in (("attachment.instance-id", "InstanceId"), ("attachment.device", "Device"),
                      ("attachment.status", "State"), ("attachment.attach-time", "AttachTime")):
        if filters.get(name) and not any(a.get(key) in filters[name] for a in attachments):
            return False
    if filters.get("attachment.delete-on-termination") and not any(
            ("true" if a.get("DeleteOnTermination") else "false")
            in filters["attachment.delete-on-termination"] for a in attachments):
        return False
    return True


def _describe_volumes(p):
    filter_ids = _parse_member_list(p, "VolumeId")
    filters = _parse_filters(p)
    if filter_ids:
        for vid in filter_ids:
            if vid not in _volumes:
                return _error("InvalidVolume.NotFound", f"The volume '{vid}' does not exist", 400)
    items = []
    for vol in _volumes.values():
        if filter_ids and vol["VolumeId"] not in filter_ids:
            continue
        if not _resource_matches_tag_filters(vol["VolumeId"], filters):
            continue
        if not _volume_matches_filters(vol, filters):
            continue
        items.append(f"<item>{_volume_inner_xml(vol)}</item>")
    items, next_xml = _page(p, items)
    return _xml(200, "DescribeVolumesResponse", f"<volumeSet>{''.join(items)}</volumeSet>{next_xml}")


def _describe_volume_status(p):
    filter_ids = _parse_member_list(p, "VolumeId")
    items = []
    for vol in _volumes.values():
        if filter_ids and vol["VolumeId"] not in filter_ids:
            continue
        items.append(f"""<item>
            <volumeId>{_esc(str(vol['VolumeId']))}</volumeId>
            <availabilityZone>{_esc(str(vol['AvailabilityZone']))}</availabilityZone>
            <volumeStatus>
                <status>ok</status>
                <details><item><name>io-enabled</name><status>passed</status></item></details>
            </volumeStatus>
            <actionsSet/>
            <eventsSet/>
        </item>""")
    items, next_xml = _page(p, items)
    return _xml(200, "DescribeVolumeStatusResponse", f"<volumeStatusSet>{''.join(items)}</volumeStatusSet>{next_xml}")


def _attach_volume(p):
    vol_id = _p(p, "VolumeId")
    instance_id = _p(p, "InstanceId")
    device = _p(p, "Device") or "/dev/xvdf"
    vol = _volumes.get(vol_id)
    if not vol:
        return _error("InvalidVolume.NotFound", f"The volume '{vol_id}' does not exist.", 400)
    if not _instances.get(instance_id):
        return _error("InvalidInstanceID.NotFound", f"The instance ID '{instance_id}' does not exist.", 400)
    now = _now_ts()
    attachment = {
        "VolumeId": vol_id,
        "InstanceId": instance_id,
        "Device": device,
        "State": "attached",
        "AttachTime": now,
        "DeleteOnTermination": False,
    }
    vol["Attachments"] = [attachment]
    vol["State"] = "in-use"
    return _xml(200, "AttachVolumeResponse", f"""
        <volumeId>{_esc(str(vol_id))}</volumeId>
        <instanceId>{_esc(str(instance_id))}</instanceId>
        <device>{_esc(str(device))}</device>
        <status>attached</status>
        <attachTime>{_esc(str(now))}</attachTime>
        <deleteOnTermination>false</deleteOnTermination>""")


def _detach_volume(p):
    vol_id = _p(p, "VolumeId")
    vol = _volumes.get(vol_id)
    if not vol:
        return _error("InvalidVolume.NotFound", f"The volume '{vol_id}' does not exist.", 400)
    vol["Attachments"] = []
    vol["State"] = "available"
    return _xml(200, "DetachVolumeResponse", f"""
        <volumeId>{_esc(str(vol_id))}</volumeId>
        <status>detached</status>""")


def _modify_volume(p):
    vol_id = _p(p, "VolumeId")
    vol = _volumes.get(vol_id)
    if not vol:
        return _error("InvalidVolume.NotFound", f"The volume '{vol_id}' does not exist.", 400)
    if _p(p, "Size"):
        vol["Size"] = int(_p(p, "Size"))
    if _p(p, "VolumeType"):
        vol["VolumeType"] = _p(p, "VolumeType")
    if _p(p, "Iops"):
        vol["Iops"] = int(_p(p, "Iops"))
    if _p(p, "Throughput"):
        vol["Throughput"] = int(_p(p, "Throughput"))
    if _p(p, "MultiAttachEnabled"):
        vol["MultiAttachEnabled"] = _p(p, "MultiAttachEnabled").lower() == "true"
    now = _now_ts()
    return _xml(200, "ModifyVolumeResponse", f"""
        <volumeModification>
            <volumeId>{_esc(str(vol_id))}</volumeId>
            <modificationState>completed</modificationState>
            <targetSize>{_esc(str(vol['Size']))}</targetSize>
            <targetVolumeType>{_esc(str(vol['VolumeType']))}</targetVolumeType>
            <targetIops>{_esc(str(vol['Iops']))}</targetIops>
            {_volume_target_extras_xml(vol)}
            <startTime>{_esc(str(now))}</startTime>
            <endTime>{_esc(str(now))}</endTime>
            <progress>100</progress>
        </volumeModification>""")


def _describe_volumes_modifications(p):
    filter_ids = _parse_member_list(p, "VolumeId")
    items = []
    for vol in _volumes.values():
        if filter_ids and vol["VolumeId"] not in filter_ids:
            continue
        now = _now_ts()
        items.append(f"""<item>
            <volumeId>{_esc(str(vol['VolumeId']))}</volumeId>
            <modificationState>completed</modificationState>
            <targetSize>{_esc(str(vol['Size']))}</targetSize>
            <targetVolumeType>{_esc(str(vol['VolumeType']))}</targetVolumeType>
            <targetIops>{_esc(str(vol['Iops']))}</targetIops>
            {_volume_target_extras_xml(vol)}
            <startTime>{_esc(str(now))}</startTime>
            <endTime>{_esc(str(now))}</endTime>
            <progress>100</progress>
        </item>""")
    items, next_xml = _page(p, items, (1, 500))
    return _xml(200, "DescribeVolumesModificationsResponse", f"<volumeModificationSet>{''.join(items)}</volumeModificationSet>{next_xml}")


def _enable_volume_io(p):
    return _xml(200, "EnableVolumeIOResponse", "<return>true</return>")


def _volume_target_extras_xml(vol):
    out = f"<targetMultiAttachEnabled>{'true' if vol.get('MultiAttachEnabled') else 'false'}</targetMultiAttachEnabled>"
    if vol.get("Throughput"):
        out = f"<targetThroughput>{_esc(str(vol['Throughput']))}</targetThroughput>" + out
    return out


def _modify_volume_attribute(p):
    vol_id = _p(p, "VolumeId")
    vol = _volumes.get(vol_id)
    if not vol:
        return _error("InvalidVolume.NotFound", f"The volume '{vol_id}' does not exist.", 400)
    if _p(p, "AutoEnableIO.Value"):
        vol["AutoEnableIO"] = _p(p, "AutoEnableIO.Value").lower() == "true"
    return _xml(200, "ModifyVolumeAttributeResponse", "<return>true</return>")


def _describe_volume_attribute(p):
    vol_id = _p(p, "VolumeId")
    auto_enable = (_volumes.get(vol_id) or {}).get("AutoEnableIO", False)
    return _xml(200, "DescribeVolumeAttributeResponse", f"""
        <volumeId>{_esc(str(vol_id))}</volumeId>
        <autoEnableIO><value>{'true' if auto_enable else 'false'}</value></autoEnableIO>""")


def _volume_inner_xml(vol):
    attachments = "".join(f"""<item>
        <volumeId>{_esc(str(a['VolumeId']))}</volumeId>
        <instanceId>{_esc(str(a['InstanceId']))}</instanceId>
        <device>{_esc(str(a['Device']))}</device>
        <status>{_esc(str(a['State']))}</status>
        <attachTime>{_esc(str(a['AttachTime']))}</attachTime>
        <deleteOnTermination>{'true' if a['DeleteOnTermination'] else 'false'}</deleteOnTermination>
    </item>""" for a in vol.get("Attachments", []))
    snap = f"<snapshotId>{_esc(str(vol['SnapshotId']))}</snapshotId>" if vol.get("SnapshotId") else "<snapshotId/>"
    iops = f"<iops>{_esc(str(vol['Iops']))}</iops>" if vol.get("Iops") else ""
    return f"""
        <volumeId>{_esc(str(vol['VolumeId']))}</volumeId>
        <size>{_esc(str(vol['Size']))}</size>
        <availabilityZone>{_esc(str(vol['AvailabilityZone']))}</availabilityZone>
        <status>{_esc(str(vol['State']))}</status>
        <createTime>{_esc(str(vol['CreateTime']))}</createTime>
        <volumeType>{_esc(str(vol['VolumeType']))}</volumeType>
        {snap}
        {iops}
        <encrypted>{'true' if vol['Encrypted'] else 'false'}</encrypted>
        {f"<kmsKeyId>{_esc(vol['KmsKeyId'])}</kmsKeyId>" if vol.get("KmsKeyId") else ""}
        {f"<throughput>{_esc(str(vol['Throughput']))}</throughput>" if vol.get("Throughput") else ""}
        <multiAttachEnabled>{'true' if vol['MultiAttachEnabled'] else 'false'}</multiAttachEnabled>
        <attachmentSet>{attachments}</attachmentSet>
        {_tag_set_xml(vol['VolumeId'])}"""


# ---------------------------------------------------------------------------
# EBS Snapshots
# ---------------------------------------------------------------------------

def _create_snapshot(p):
    vol_id = _p(p, "VolumeId")
    description = _p(p, "Description") or ""
    vol = _volumes.get(vol_id)
    if not vol:
        return _error("InvalidVolume.NotFound", f"The volume '{vol_id}' does not exist.", 400)
    snap_id = _new_snapshot_id()
    now = _now_ts()
    _snapshots[snap_id] = {
        "SnapshotId": snap_id,
        "VolumeId": vol_id,
        "VolumeSize": vol["Size"],
        "Description": description,
        "State": "completed",
        "StartTime": now,
        "Progress": "100%",
        "OwnerId": get_account_id(),
        "Encrypted": vol["Encrypted"],
        "StorageTier": "standard",
    }
    if vol.get("KmsKeyId"):
        _snapshots[snap_id]["KmsKeyId"] = vol["KmsKeyId"]
    # Process TagSpecifications
    i = 1
    while _p(p, f"TagSpecification.{i}.ResourceType"):
        if _p(p, f"TagSpecification.{i}.ResourceType") == "snapshot":
            snap_tags = []
            j = 1
            while _p(p, f"TagSpecification.{i}.Tag.{j}.Key"):
                snap_tags.append({"Key": _p(p, f"TagSpecification.{i}.Tag.{j}.Key"),
                                  "Value": _p(p, f"TagSpecification.{i}.Tag.{j}.Value", "")})
                j += 1
            if snap_tags:
                _tags[snap_id] = snap_tags
        i += 1
    return _xml(200, "CreateSnapshotResponse", _snapshot_inner_xml(_snapshots[snap_id]))


def _delete_snapshot(p):
    snap_id = _p(p, "SnapshotId")
    if snap_id not in _snapshots:
        return _error("InvalidSnapshot.NotFound", f"The snapshot '{snap_id}' does not exist.", 400)
    del _snapshots[snap_id]
    return _xml(200, "DeleteSnapshotResponse", "<return>true</return>")


def _snapshot_matches_filters(snap, filters):
    """Apply the DescribeSnapshots filters, except the tag ones the shared helper handles."""
    scalars = {
        "snapshot-id": snap["SnapshotId"],
        "volume-id": snap["VolumeId"],
        "volume-size": str(snap["VolumeSize"]),
        "status": snap["State"],
        "start-time": snap["StartTime"],
        "progress": snap["Progress"],
        "owner-id": snap["OwnerId"],
        "description": snap["Description"],
        "storage-tier": snap["StorageTier"],
        "encrypted": "true" if snap.get("Encrypted") else "false",
    }
    for name, value in scalars.items():
        if filters.get(name) and value not in filters[name]:
            return False
    return True


def _describe_snapshots(p):
    filter_ids = _parse_member_list(p, "SnapshotId")
    owner_ids = _parse_member_list(p, "Owner")
    filters = _parse_filters(p)
    if filter_ids:
        for sid in filter_ids:
            if sid not in _snapshots:
                return _error("InvalidSnapshot.NotFound", f"The snapshot '{sid}' does not exist", 400)
    items = []
    for snap in _snapshots.values():
        if filter_ids and snap["SnapshotId"] not in filter_ids:
            continue
        if owner_ids and snap["OwnerId"] not in owner_ids and "self" not in owner_ids:
            continue
        if not _resource_matches_tag_filters(snap["SnapshotId"], filters):
            continue
        if not _snapshot_matches_filters(snap, filters):
            continue
        items.append(f"<item>{_snapshot_inner_xml(snap)}</item>")
    items, next_xml = _page(p, items)
    return _xml(200, "DescribeSnapshotsResponse", f"<snapshotSet>{''.join(items)}</snapshotSet>{next_xml}")


def _copy_snapshot(p):
    source_snap_id = _p(p, "SourceSnapshotId")
    description = _p(p, "Description") or ""
    source_region = _p(p, "SourceRegion") or get_region()
    source = _snapshots.get_scoped(get_account_id(), source_region, source_snap_id)
    if not source:
        return _error("InvalidSnapshot.NotFound", f"The snapshot '{source_snap_id}' does not exist.", 400)
    new_snap_id = _new_snapshot_id()
    now = _now_ts()
    _snapshots[new_snap_id] = {
        **source,
        "SnapshotId": new_snap_id,
        "Description": description or source["Description"],
        "StartTime": now,
    }
    if _p(p, "Encrypted").lower() == "true" or _p(p, "KmsKeyId"):
        _snapshots[new_snap_id]["Encrypted"] = True
    if _p(p, "KmsKeyId"):
        _snapshots[new_snap_id]["KmsKeyId"] = _p(p, "KmsKeyId")
    _parse_tag_specs(p, "snapshot", new_snap_id)
    return _xml(200, "CopySnapshotResponse",
                f"<snapshotId>{_esc(str(new_snap_id))}</snapshotId>{_tag_set_xml(new_snap_id)}")


def _modify_snapshot_attribute(p):
    snap_id = _p(p, "SnapshotId")
    snap = _snapshots.get(snap_id)
    if not snap:
        return _error("InvalidSnapshot.NotFound", f"Snapshot '{snap_id}' not found", 400)
    op = _p(p, "OperationType")
    perms = snap.setdefault("CreateVolumePermissions", [])

    def _entries(prefix, flat_op):
        out = [{"UserId": u} for u in _parse_member_list(p, "UserId")] if op == flat_op else []
        out += [{"Group": g} for g in _parse_member_list(p, "UserGroup")] if op == flat_op else []
        i = 1
        while _p(p, f"{prefix}.{i}.UserId") or _p(p, f"{prefix}.{i}.Group"):
            out.append({k: _p(p, f"{prefix}.{i}.{k}") for k in ("UserId", "Group") if _p(p, f"{prefix}.{i}.{k}")})
            i += 1
        return out

    for entry in _entries("CreateVolumePermission.Add", "add"):
        if entry not in perms:
            perms.append(entry)
    removals = _entries("CreateVolumePermission.Remove", "remove")
    perms[:] = [pp for pp in perms if pp not in removals]
    return _xml(200, "ModifySnapshotAttributeResponse", "<return>true</return>")


def _describe_snapshot_attribute(p):
    snap_id = _p(p, "SnapshotId")
    snap = _snapshots.get(snap_id)
    perms_xml = ""
    if snap:
        for pp in snap.get("CreateVolumePermissions", []):
            perms_xml += "<item>" + "".join(
                f"<{tag}>{_esc(pp[k])}</{tag}>" for k, tag in (("UserId", "userId"), ("Group", "group")) if pp.get(k)
            ) + "</item>"
    return _xml(200, "DescribeSnapshotAttributeResponse", f"""
        <snapshotId>{_esc(str(snap_id))}</snapshotId>
        <createVolumePermission>{perms_xml}</createVolumePermission>""")


def _snapshot_inner_xml(snap):
    return f"""
        <snapshotId>{_esc(str(snap['SnapshotId']))}</snapshotId>
        <volumeId>{_esc(str(snap['VolumeId']))}</volumeId>
        <status>{_esc(str(snap['State']))}</status>
        <startTime>{_esc(str(snap['StartTime']))}</startTime>
        <progress>{_esc(str(snap['Progress']))}</progress>
        <ownerId>{_esc(str(snap['OwnerId']))}</ownerId>
        <volumeSize>{_esc(str(snap['VolumeSize']))}</volumeSize>
        <description>{_esc(snap['Description'])}</description>
        <encrypted>{'true' if snap['Encrypted'] else 'false'}</encrypted>
        {f"<kmsKeyId>{_esc(snap['KmsKeyId'])}</kmsKeyId>" if snap.get("KmsKeyId") else ""}
        <storageTier>{_esc(str(snap['StorageTier']))}</storageTier>
        {_tag_set_xml(snap['SnapshotId'])}"""


# ---------------------------------------------------------------------------
# XML helpers
# ---------------------------------------------------------------------------

_PLACEMENT_MEMBERS = (
    ("AvailabilityZoneId", "availabilityZoneId", str), ("Affinity", "affinity", str),
    ("GroupName", "groupName", str), ("PartitionNumber", "partitionNumber", int),
    ("HostId", "hostId", str), ("Tenancy", "tenancy", str), ("SpreadDomain", "spreadDomain", str),
    ("HostResourceGroupArn", "hostResourceGroupArn", str), ("GroupId", "groupId", str),
    ("AvailabilityZone", "availabilityZone", str),
)
_CPU_OPTIONS_MEMBERS = (
    ("CoreCount", "coreCount", int), ("ThreadsPerCore", "threadsPerCore", int),
    ("AmdSevSnp", "amdSevSnp", str), ("NestedVirtualization", "nestedVirtualization", str),
)
_CAPACITY_RESERVATION_MEMBERS = (
    ("CapacityReservationPreference", "capacityReservationPreference", str),
    ("CapacityReservationTarget", "capacityReservationTarget", (
        ("CapacityReservationId", "capacityReservationId", str),
        ("CapacityReservationResourceGroupArn", "capacityReservationResourceGroupArn", str),
    )),
)
_PRIVATE_DNS_NAME_MEMBERS = (
    ("HostnameType", "hostnameType", str),
    ("EnableResourceNameDnsARecord", "enableResourceNameDnsARecord", bool),
    ("EnableResourceNameDnsAAAARecord", "enableResourceNameDnsAAAARecord", bool),
)
_LT_STRUCTS = (
    ("Placement", "placement", _PLACEMENT_MEMBERS),
    ("CreditSpecification", "creditSpecification", (("CpuCredits", "cpuCredits", str),)),
    ("CpuOptions", "cpuOptions", _CPU_OPTIONS_MEMBERS),
    ("InstanceMarketOptions", "instanceMarketOptions", (
        ("MarketType", "marketType", str),
        ("SpotOptions", "spotOptions", (
            ("MaxPrice", "maxPrice", str), ("SpotInstanceType", "spotInstanceType", str),
            ("BlockDurationMinutes", "blockDurationMinutes", int), ("ValidUntil", "validUntil", str),
            ("InstanceInterruptionBehavior", "instanceInterruptionBehavior", str),
        )),
    )),
    ("CapacityReservationSpecification", "capacityReservationSpecification", _CAPACITY_RESERVATION_MEMBERS),
    ("HibernationOptions", "hibernationOptions", (("Configured", "configured", bool),)),
    ("EnclaveOptions", "enclaveOptions", (("Enabled", "enabled", bool),)),
    ("MaintenanceOptions", "maintenanceOptions", (("AutoRecovery", "autoRecovery", str),)),
    ("PrivateDnsNameOptions", "privateDnsNameOptions", _PRIVATE_DNS_NAME_MEMBERS),
)
_LT_NI_SCALARS = (
    ("AssociateCarrierIpAddress", "associateCarrierIpAddress", bool),
    ("DeleteOnTermination", "deleteOnTermination", bool),
    ("InterfaceType", "interfaceType", str),
    ("Ipv6AddressCount", "ipv6AddressCount", int),
    ("NetworkInterfaceId", "networkInterfaceId", str),
    ("PrivateIpAddress", "privateIpAddress", str),
    ("SecondaryPrivateIpAddressCount", "secondaryPrivateIpAddressCount", int),
    ("NetworkCardIndex", "networkCardIndex", int),
    ("Ipv4PrefixCount", "ipv4PrefixCount", int),
    ("Ipv6PrefixCount", "ipv6PrefixCount", int),
    ("PrimaryIpv6", "primaryIpv6", bool),
    ("EnaQueueCount", "enaQueueCount", int),
)


def _parse_struct(params, prefix, members):
    out = {}
    for name, _tag, kind in members:
        key = f"{prefix}.{name}"
        if isinstance(kind, tuple):
            sub = _parse_struct(params, key, kind)
            if sub:
                out[name] = sub
            continue
        raw = _p(params, key)
        if not raw:
            continue
        if kind is bool:
            out[name] = raw.lower() == "true"
        elif kind is int:
            out[name] = int(raw)
        else:
            out[name] = raw
    return out


def _struct_xml(data, members):
    out = ""
    for name, tag, kind in members:
        if data.get(name) is None:
            continue
        value = data[name]
        if isinstance(kind, tuple):
            out += f"<{tag}>{_struct_xml(value, kind)}</{tag}>"
        elif kind is bool:
            out += f"<{tag}>{'true' if value else 'false'}</{tag}>"
        else:
            out += f"<{tag}>{_esc(str(value))}</{tag}>"
    return out


def _instance_xml(inst):
    sgs = "".join(
        f"""<item><groupId>{_esc(str(sg['GroupId']))}</groupId><groupName>{_esc(str(sg['GroupName']))}</groupName></item>"""
        for sg in inst.get("SecurityGroups", [])
    )
    tags = "".join(
        f"<item><key>{_esc(t['Key'])}</key><value>{_esc(t['Value'])}</value></item>"
        for t in _tags.get(inst["InstanceId"], [])
    )
    return f"""<item>
        <instanceId>{_esc(str(inst['InstanceId']))}</instanceId>
        <imageId>{_esc(str(inst['ImageId']))}</imageId>
        <instanceState>
            <code>{_esc(str(inst['State']['Code']))}</code>
            <name>{_esc(str(inst['State']['Name']))}</name>
        </instanceState>
        <instanceType>{_esc(str(inst['InstanceType']))}</instanceType>
        <keyName>{_esc(str(inst.get('KeyName','')))}</keyName>
        <launchTime>{_esc(str(inst['LaunchTime']))}</launchTime>
        <placement>{_struct_xml(inst['Placement'], _PLACEMENT_MEMBERS)}</placement>
        <privateDnsName>{_esc(str(inst.get('PrivateDnsName') or ''))}</privateDnsName>
        {f"<privateIpAddress>{_esc(str(inst['PrivateIpAddress']))}</privateIpAddress>" if inst.get('PrivateIpAddress') else ""}
        <!-- public address wire tags are dnsName/ipAddress (not publicDnsName/
             publicIpAddress) - the SDKs map those to PublicDnsName/PublicIpAddress -->
        <dnsName>{_esc(str(inst.get('PublicDnsName') or ''))}</dnsName>
        {f"<ipAddress>{_esc(str(inst['PublicIpAddress']))}</ipAddress>" if inst.get('PublicIpAddress') else ""}
        <sourceDestCheck>{'true' if inst.get('SourceDestCheck', True) else 'false'}</sourceDestCheck>
        {f"<subnetId>{_esc(str(inst['SubnetId']))}</subnetId>" if inst.get('SubnetId') else ""}
        {f"<vpcId>{_esc(str(inst['VpcId']))}</vpcId>" if inst.get('VpcId') else ""}
        <architecture>{_esc(str(inst['Architecture']))}</architecture>
        <rootDeviceType>{_esc(str(inst['RootDeviceType']))}</rootDeviceType>
        <rootDeviceName>{_esc(str(inst['RootDeviceName']))}</rootDeviceName>
        <blockDeviceMapping>{_inst_bdm_xml(inst)}</blockDeviceMapping>
        {_inst_iam_xml(inst)}<virtualizationType>{_esc(str(inst['Virtualization']))}</virtualizationType>
        <hypervisor>{_esc(str(inst['Hypervisor']))}</hypervisor>
        <monitoring><state>{_esc(str(inst['Monitoring']['State']))}</state></monitoring>
        <groupSet>{sgs}</groupSet>
        <tagSet>{tags}</tagSet>
        <amiLaunchIndex>{_esc(str(inst['AmiLaunchIndex']))}</amiLaunchIndex>
        {_instance_options_xml(inst)}
    </item>"""


_INSTANCE_OPTION_STRUCTS = (
    ("CpuOptions", "cpuOptions", _CPU_OPTIONS_MEMBERS),
    ("CapacityReservationSpecification", "capacityReservationSpecification", _CAPACITY_RESERVATION_MEMBERS),
    ("HibernationOptions", "hibernationOptions", (("Configured", "configured", bool),)),
    ("MetadataOptions", "metadataOptions", (
        ("State", "state", str), ("HttpTokens", "httpTokens", str),
        ("HttpPutResponseHopLimit", "httpPutResponseHopLimit", int), ("HttpEndpoint", "httpEndpoint", str),
        ("HttpProtocolIpv6", "httpProtocolIpv6", str), ("InstanceMetadataTags", "instanceMetadataTags", str),
    )),
    ("EnclaveOptions", "enclaveOptions", (("Enabled", "enabled", bool),)),
    ("MaintenanceOptions", "maintenanceOptions", (
        ("AutoRecovery", "autoRecovery", str), ("RebootMigration", "rebootMigration", str),
    )),
    ("PrivateDnsNameOptions", "privateDnsNameOptions", _PRIVATE_DNS_NAME_MEMBERS),
)


def _instance_options_xml(inst):
    out = ""
    if "EbsOptimized" in inst:
        out += f"<ebsOptimized>{'true' if inst['EbsOptimized'] else 'false'}</ebsOptimized>"
    if inst.get("InstanceLifecycle"):
        out += f"<instanceLifecycle>{_esc(inst['InstanceLifecycle'])}</instanceLifecycle>"
    for key, tag, members in _INSTANCE_OPTION_STRUCTS:
        if inst.get(key):
            out += f"<{tag}>{_struct_xml(inst[key], members)}</{tag}>"
    return out


def _iam_instance_profile_xml(iip, tag="iamInstanceProfile"):
    if not iip or not (iip.get("Arn") or iip.get("Id")):
        return ""
    out = [f"<{tag}>"]
    if iip.get("Arn"):
        out.append(f"<arn>{_esc(iip['Arn'])}</arn>")
    if iip.get("Id"):
        out.append(f"<id>{_esc(iip['Id'])}</id>")
    out.append(f"</{tag}>")
    return "".join(out)


def _iam_instance_profile_association_xml(assoc, tag="item"):
    return (
        f"<{tag}>"
        f"<associationId>{_esc(assoc['AssociationId'])}</associationId>"
        f"<instanceId>{_esc(assoc['InstanceId'])}</instanceId>"
        f"{_iam_instance_profile_xml(assoc.get('IamInstanceProfile'), tag='iamInstanceProfile')}"
        f"<state>{_esc(assoc['State'])}</state>"
        f"<timestamp>{_esc(assoc['Timestamp'])}</timestamp>"
        f"</{tag}>"
    )


def _inst_iam_xml(inst):
    """Emit <iamInstanceProfile> block when an IAM profile is attached."""
    return _iam_instance_profile_xml(inst.get("IamInstanceProfile"))


def _inst_bdm_xml(inst):
    """Emit the running-instance BlockDeviceMapping shape. Distinct from the
    launch-spec shape which carries VolumeSize/VolumeType/Encrypted; the
    instance-runtime shape carries VolumeId/Status/AttachTime/DeleteOnTermination."""
    out = ""
    for bdm in inst.get("BlockDeviceMappings", []):
        ebs = bdm.get("Ebs", {})
        out += "<item>"
        out += f"<deviceName>{_esc(bdm.get('DeviceName', ''))}</deviceName>"
        out += "<ebs>"
        if "VolumeId" in ebs:
            out += f"<volumeId>{_esc(ebs['VolumeId'])}</volumeId>"
        out += f"<status>{_esc(ebs.get('Status', 'attached'))}</status>"
        if "AttachTime" in ebs:
            out += f"<attachTime>{_esc(str(ebs['AttachTime']))}</attachTime>"
        out += f"<deleteOnTermination>{str(ebs.get('DeleteOnTermination', True)).lower()}</deleteOnTermination>"
        out += "</ebs>"
        out += "</item>"
    return out


def _sg_xml(sg):
    ingress = "".join(_perm_xml(r) for r in sg.get("IpPermissions", []))
    egress = "".join(_perm_xml(r) for r in sg.get("IpPermissionsEgress", []))
    return f"""<item>
        <ownerId>{_esc(str(sg['OwnerId']))}</ownerId>
        <groupId>{_esc(str(sg['GroupId']))}</groupId>
        <groupName>{_esc(str(sg['GroupName']))}</groupName>
        <groupDescription>{_esc(str(sg['Description']))}</groupDescription>
        <vpcId>{_esc(str(sg['VpcId']))}</vpcId>
        <ipPermissions>{ingress}</ipPermissions>
        <ipPermissionsEgress>{egress}</ipPermissionsEgress>
        {_tag_set_xml(sg['GroupId'])}
    </item>"""


def _perm_xml(r):
    def _range_desc(entry):
        return (f"<description>{_esc(entry['Description'])}</description>"
                if isinstance(entry, dict) and entry.get("Description") else "")

    ranges = "".join(
        f"<item><cidrIp>{_esc(str(ip['CidrIp']))}</cidrIp>{_range_desc(ip)}</item>"
        for ip in r.get("IpRanges", [])
    )
    # Every family the permission carries is reported: the members are
    # ipv6Ranges (cidrIpv6) and prefixListIds (prefixListId) on IpPermission,
    # and a read that omits them makes a configured IPv6 or prefix-list rule
    # invisible, so Terraform re-applies it on every plan.
    ranges6 = "".join(
        f"<item><cidrIpv6>{_esc(ip6['CidrIpv6'])}</cidrIpv6>{_range_desc(ip6)}</item>"
        for ip6 in r.get("Ipv6Ranges", []) if isinstance(ip6, dict) and ip6.get("CidrIpv6")
    )
    prefixes = "".join(
        f"<item><prefixListId>{_esc(pl['PrefixListId'])}</prefixListId>{_range_desc(pl)}</item>"
        for pl in r.get("PrefixListIds", []) if isinstance(pl, dict) and pl.get("PrefixListId")
    )
    groups = ""
    for pair in r.get("UserIdGroupPairs", []):
        if isinstance(pair, dict):
            gid = pair.get("GroupId", "")
            uid = pair.get("UserId") or get_account_id()
            gname = f"<groupName>{_esc(pair['GroupName'])}</groupName>" if pair.get("GroupName") else ""
            vpc = f"<vpcId>{_esc(pair['VpcId'])}</vpcId>" if pair.get("VpcId") else ""
            desc = f"<description>{_esc(pair['Description'])}</description>" if pair.get("Description") else ""
        else:
            gid, uid, gname, vpc, desc = str(pair), get_account_id(), "", "", ""
        groups += (f"<item><userId>{_esc(str(uid))}</userId><groupId>{_esc(str(gid))}</groupId>"
                   f"{gname}{vpc}{desc}</item>")
    from_port = f"<fromPort>{_esc(str(r['FromPort']))}</fromPort>" if "FromPort" in r else ""
    to_port = f"<toPort>{_esc(str(r['ToPort']))}</toPort>" if "ToPort" in r else ""
    return f"""<item>
        <ipProtocol>{_esc(str(r.get('IpProtocol','-1')))}</ipProtocol>
        {from_port}{to_port}
        <ipRanges>{ranges}</ipRanges>
        <ipv6Ranges>{ranges6}</ipv6Ranges>
        <prefixListIds>{prefixes}</prefixListIds><groups>{groups}</groups>
    </item>"""


def _vpc_fields_xml(vpc, tag="item"):
    cidr = vpc['CidrBlock']
    assoc_id = vpc.get('_cidr_assoc_id', f"vpc-cidr-assoc-{vpc['VpcId'][4:]}")
    return f"""<{tag}>
        <vpcId>{_esc(str(vpc['VpcId']))}</vpcId>
        <state>{_esc(str(vpc['State']))}</state>
        <cidrBlock>{_esc(str(cidr))}</cidrBlock>
        <cidrBlockAssociationSet>
            <item>
                <cidrBlock>{_esc(str(cidr))}</cidrBlock>
                <associationId>{_esc(str(assoc_id))}</associationId>
                <cidrBlockState><state>associated</state></cidrBlockState>
            </item>{"".join(_vpc_cidr_assoc_xml(a) for a in vpc.get("SecondaryCidrBlocks", []))}
        </cidrBlockAssociationSet>
        <dhcpOptionsId>{_esc(str(vpc['DhcpOptionsId']))}</dhcpOptionsId>
        <instanceTenancy>{_esc(str(vpc['InstanceTenancy']))}</instanceTenancy>
        <isDefault>{'true' if vpc['IsDefault'] else 'false'}</isDefault>
        <ownerId>{_esc(str(vpc['OwnerId']))}</ownerId>
        {_tag_set_xml(vpc['VpcId'])}
    </{tag}>"""


def _vpc_xml(vpc):
    return _vpc_fields_xml(vpc, tag="item")


def _subnet_fields_xml(subnet, tag="item"):
    # No IPv6 block is modelled, so the two IPv6 members are always false.
    dns_options = _subnet_dns_name_options(subnet)
    return f"""<{tag}>
        <subnetId>{_esc(str(subnet['SubnetId']))}</subnetId>
        <subnetArn>arn:aws:ec2:{get_region()}:{get_account_id()}:subnet/{_esc(subnet['SubnetId'])}</subnetArn>
        <state>{_esc(str(subnet['State']))}</state>
        <vpcId>{_esc(str(subnet['VpcId']))}</vpcId>
        <cidrBlock>{_esc(str(subnet['CidrBlock']))}</cidrBlock>
        <availableIpAddressCount>{_esc(str(subnet['AvailableIpAddressCount']))}</availableIpAddressCount>
        <availabilityZone>{_esc(str(subnet['AvailabilityZone']))}</availabilityZone>
        <availabilityZoneId>{_esc(str(subnet['AvailabilityZoneId']))}</availabilityZoneId>
        <defaultForAz>{'true' if subnet['DefaultForAz'] else 'false'}</defaultForAz>
        <mapPublicIpOnLaunch>{'true' if subnet['MapPublicIpOnLaunch'] else 'false'}</mapPublicIpOnLaunch>
        <ownerId>{_esc(str(subnet['OwnerId']))}</ownerId>
        <assignIpv6AddressOnCreation>false</assignIpv6AddressOnCreation>
        <enableDns64>{'true' if subnet.get('EnableDns64') else 'false'}</enableDns64>
        <ipv6Native>false</ipv6Native>
        <privateDnsNameOptionsOnLaunch>
            <hostnameType>{_esc(str(dns_options['HostnameType']))}</hostnameType>
            <enableResourceNameDnsARecord>{'true' if dns_options['EnableResourceNameDnsARecord'] else 'false'}</enableResourceNameDnsARecord>
            <enableResourceNameDnsAAAARecord>{'true' if dns_options['EnableResourceNameDnsAAAARecord'] else 'false'}</enableResourceNameDnsAAAARecord>
        </privateDnsNameOptionsOnLaunch>
        {_tag_set_xml(subnet['SubnetId'])}
    </{tag}>"""


def _subnet_xml(subnet):
    return _subnet_fields_xml(subnet, tag="item")


def _igw_fields_xml(igw, tag="item"):
    attachments = "".join(
        f"<item><vpcId>{_esc(str(a['VpcId']))}</vpcId><state>{_esc(str(a['State']))}</state></item>"
        for a in igw.get("Attachments", [])
    )
    return f"""<{tag}>
        <internetGatewayId>{_esc(str(igw['InternetGatewayId']))}</internetGatewayId>
        <ownerId>{_esc(str(igw['OwnerId']))}</ownerId>
        <attachmentSet>{attachments}</attachmentSet>
        {_tag_set_xml(igw['InternetGatewayId'])}
    </{tag}>"""


def _igw_xml(igw):
    return _igw_fields_xml(igw, tag="item")


# The Route shape has no vpcEndpointId member; an endpoint target is a gatewayId.
_ROUTE_MEMBERS = (
    ("DestinationIpv6CidrBlock", "destinationIpv6CidrBlock"),
    ("DestinationPrefixListId", "destinationPrefixListId"),
    ("GatewayId", "gatewayId"),
    ("VpcEndpointId", "gatewayId"),
    ("NatGatewayId", "natGatewayId"),
    ("InstanceId", "instanceId"),
    ("VpcPeeringConnectionId", "vpcPeeringConnectionId"),
    ("TransitGatewayId", "transitGatewayId"),
    ("NetworkInterfaceId", "networkInterfaceId"),
    ("EgressOnlyInternetGatewayId", "egressOnlyInternetGatewayId"),
    ("CarrierGatewayId", "carrierGatewayId"),
    ("LocalGatewayId", "localGatewayId"),
    ("CoreNetworkArn", "coreNetworkArn"),
    ("OdbNetworkArn", "odbNetworkArn"),
)


def _rtb_fields_xml(rtb, tag="item"):
    def _route_xml(r):
        target = "".join(
            f"<{element}>{_esc(r[key])}</{element}>"
            for key, element in _ROUTE_MEMBERS if r.get(key))
        if not any(r.get(key) for key in ("DestinationIpv6CidrBlock", "DestinationPrefixListId")):
            target = f"<destinationCidrBlock>{_esc(str(r.get('DestinationCidrBlock', '')))}</destinationCidrBlock>" + target
        return f"""<item>
        {target}
        <state>{_esc(str(r.get('State','active')))}</state>
        <origin>{_esc(str(r.get('Origin','')))}</origin>
    </item>"""
    routes = "".join(_route_xml(r) for r in rtb.get("Routes", []))
    assocs = "".join(f"""<item>
        <routeTableAssociationId>{_esc(str(a['RouteTableAssociationId']))}</routeTableAssociationId>
        <routeTableId>{_esc(str(a['RouteTableId']))}</routeTableId>
        <main>{'true' if a.get('Main') else 'false'}</main>
        {'<subnetId>' + _esc(a['SubnetId']) + '</subnetId>' if a.get('SubnetId') else ''}
        <associationState><state>associated</state></associationState>
    </item>""" for a in rtb.get("Associations", []))
    return f"""<{tag}>
        <routeTableId>{_esc(str(rtb['RouteTableId']))}</routeTableId>
        <vpcId>{_esc(str(rtb['VpcId']))}</vpcId>
        <ownerId>{_esc(str(rtb['OwnerId']))}</ownerId>
        <routeSet>{routes}</routeSet>
        <associationSet>{assocs}</associationSet>
        <propagatingVgwSet>{"".join(f"<item><gatewayId>{_esc(g)}</gatewayId></item>" for g in rtb.get("PropagatingVgws", []))}</propagatingVgwSet>
        {_tag_set_xml(rtb['RouteTableId'])}
    </{tag}>"""


def _eni_fields_xml(eni, tag="item"):
    groups = "".join(
        f"<item><groupId>{_esc(str(g['GroupId']))}</groupId><groupName>{_esc(str(g['GroupName']))}</groupName></item>"
        for g in eni.get("Groups", [])
    )
    attachment = ""
    if eni.get("Attachment"):
        a = eni["Attachment"]
        attachment = f"""<attachment>
            <attachmentId>{_esc(str(a['AttachmentId']))}</attachmentId>
            {f"<instanceId>{_esc(str(a['InstanceId']))}</instanceId>" if a.get('InstanceId') else ""}
            {f"<instanceOwnerId>{_esc(str(a['InstanceOwnerId']))}</instanceOwnerId>" if a.get('InstanceOwnerId') else ""}
            <deviceIndex>{_esc(str(a.get('DeviceIndex',0)))}</deviceIndex>
            <status>{_esc(str(a.get('Status','attached')))}</status>
            {f"<attachTime>{_esc(str(a['AttachTime']))}</attachTime>" if a.get('AttachTime') else ""}
            {f"<deleteOnTermination>{'true' if a['DeleteOnTermination'] else 'false'}</deleteOnTermination>"
             if 'DeleteOnTermination' in a else ""}
        </attachment>"""
    private_ip = eni['PrivateIpAddress']
    private_ips = "".join(
        f"<item><privateIpAddress>{_esc(e['PrivateIpAddress'])}</privateIpAddress>"
        f"<primary>{'true' if e.get('Primary') else 'false'}</primary></item>"
        for e in eni.get("PrivateIpAddresses") or [{"PrivateIpAddress": private_ip, "Primary": True}])
    return f"""<{tag}>
        <networkInterfaceId>{_esc(str(eni['NetworkInterfaceId']))}</networkInterfaceId>
        <subnetId>{_esc(str(eni['SubnetId']))}</subnetId>
        <vpcId>{_esc(str(eni['VpcId']))}</vpcId>
        <availabilityZone>{_esc(str(eni.get('AvailabilityZone', get_region() + 'a')))}</availabilityZone>
        <description>{_esc(str(eni['Description']))}</description>
        <ownerId>{_esc(str(eni['OwnerId']))}</ownerId>
        <status>{_esc(str(eni['Status']))}</status>
        <privateIpAddress>{_esc(str(private_ip))}</privateIpAddress>
        <requesterManaged>{'true' if eni.get('RequesterManaged') else 'false'}</requesterManaged>
        <sourceDestCheck>{'true' if eni.get('SourceDestCheck', True) else 'false'}</sourceDestCheck>
        <interfaceType>{_esc(str(eni.get('InterfaceType', 'interface')))}</interfaceType>
        <macAddress>{_esc(str(eni['MacAddress']))}</macAddress>
        <groupSet>{groups}</groupSet>
        <privateIpAddressesSet>{private_ips}</privateIpAddressesSet>
        {attachment}
        {_tag_set_xml(eni['NetworkInterfaceId'])}
    </{tag}>"""


_VPCE_DNS_OPTION_MEMBERS = (
    ("DnsRecordIpType", "dnsRecordIpType", str),
    ("PrivateDnsOnlyForInboundResolverEndpoint", "privateDnsOnlyForInboundResolverEndpoint", bool),
    ("PrivateDnsPreference", "privateDnsPreference", str),
)


def _apply_vpce_options(ep, p):
    if _p(p, "PolicyDocument"):
        ep["PolicyDocument"] = _p(p, "PolicyDocument")
    if _p(p, "PrivateDnsEnabled"):
        ep["PrivateDnsEnabled"] = _p(p, "PrivateDnsEnabled").lower() == "true"
    if _p(p, "IpAddressType"):
        ep["IpAddressType"] = _p(p, "IpAddressType")
    dns = _parse_struct(p, "DnsOptions", _VPCE_DNS_OPTION_MEMBERS)
    domains = _parse_member_list(p, "DnsOptions.PrivateDnsSpecifiedDomain")
    if domains:
        dns["PrivateDnsSpecifiedDomains"] = domains
    if dns:
        ep.setdefault("DnsOptions", {}).update(dns)


def _vpce_fields_xml(ep, tag="item"):
    rtb_ids = "".join(f"<item>{_esc(str(r))}</item>" for r in ep.get("RouteTableIds", []))
    subnet_ids = "".join(f"<item>{_esc(str(s))}</item>" for s in ep.get("SubnetIds", []))
    extra = ""
    if ep.get("PolicyDocument"):
        extra += f"<policyDocument>{_esc(ep['PolicyDocument'])}</policyDocument>"
    if ep.get("GroupIds"):
        extra += "<groupSet>" + "".join(
            f"<item><groupId>{_esc(g)}</groupId>"
            f"<groupName>{_esc(_security_groups.get(g, {}).get('GroupName', g))}</groupName></item>"
            for g in ep["GroupIds"]) + "</groupSet>"
    if ep.get("IpAddressType"):
        extra += f"<ipAddressType>{_esc(ep['IpAddressType'])}</ipAddressType>"
    if ep.get("DnsOptions"):
        dns = ep["DnsOptions"]
        domains = "".join(f"<item>{_esc(d)}</item>" for d in dns.get("PrivateDnsSpecifiedDomains") or [])
        extra += (f"<dnsOptions>{_struct_xml(dns, _VPCE_DNS_OPTION_MEMBERS)}"
                  + (f"<privateDnsSpecifiedDomainSet>{domains}</privateDnsSpecifiedDomainSet>" if domains else "")
                  + "</dnsOptions>")
    if "PrivateDnsEnabled" in ep:
        extra += f"<privateDnsEnabled>{'true' if ep['PrivateDnsEnabled'] else 'false'}</privateDnsEnabled>"
    return f"""<{tag}>
        <vpcEndpointId>{_esc(str(ep['VpcEndpointId']))}</vpcEndpointId>
        <vpcEndpointType>{_esc(str(ep['VpcEndpointType']))}</vpcEndpointType>
        <vpcId>{_esc(str(ep['VpcId']))}</vpcId>
        <serviceName>{_esc(str(ep['ServiceName']))}</serviceName>
        <state>{_esc(str(ep['State']))}</state>
        <ownerId>{_esc(str(ep['OwnerId']))}</ownerId>
        <routeTableIdSet>{rtb_ids}</routeTableIdSet>
        <subnetIdSet>{subnet_ids}</subnetIdSet>
        {extra}
        {_tag_set_xml(ep['VpcEndpointId'])}
    </{tag}>"""


# ---------------------------------------------------------------------------
# Parse helpers
# ---------------------------------------------------------------------------

def _p(params, key, default=""):
    val = params.get(key, [default])
    if isinstance(val, list):
        return val[0] if val else default
    return val


def _parse_tag_specs(p, resource_type, resource_id):
    """Parse TagSpecification.N (TagSpecifications.N on some actions) and store tags for the given resource."""
    spec = "TagSpecifications" if _p(p, "TagSpecifications.1.ResourceType") else "TagSpecification"
    i = 1
    while _p(p, f"{spec}.{i}.ResourceType"):
        if _p(p, f"{spec}.{i}.ResourceType") == resource_type:
            tags = []
            j = 1
            while _p(p, f"{spec}.{i}.Tag.{j}.Key"):
                tags.append({
                    "Key": _p(p, f"{spec}.{i}.Tag.{j}.Key"),
                    "Value": _p(p, f"{spec}.{i}.Tag.{j}.Value", ""),
                })
                j += 1
            if tags:
                _tags[resource_id] = tags
        i += 1


def _parse_member_list(params, prefix):
    items = []
    i = 1
    while True:
        val = _p(params, f"{prefix}.{i}")
        if not val:
            break
        items.append(val)
        i += 1
    return items


def _page(p, items, bounds=None, default=None):
    """MaxResults/NextToken offset paging; returns (page, nextToken XML or "")."""
    raw = _p(p, "MaxResults")
    size = int(raw) if re.fullmatch(r"-?[0-9]+", raw or "") else default
    token = _p(p, "NextToken")
    start = int(token) if token.isdigit() else 0
    if size is None:
        return items[start:], ""
    low, high = bounds or (1, None)
    size = max(size, low) if high is None else min(max(size, low), high)
    end = start + size
    return items[start:end], (f"<nextToken>{_esc(str(end))}</nextToken>" if end < len(items) else "")


def _parse_tags(params):
    tags = []
    i = 1
    while True:
        key = _p(params, f"Tag.{i}.Key")
        if not key:
            break
        tags.append({"Key": key, "Value": _p(params, f"Tag.{i}.Value", "")})
        i += 1
    return tags


def _parse_filters(params):
    filters = {}
    i = 1
    while True:
        name = _p(params, f"Filter.{i}.Name")
        if not name:
            break
        vals = []
        j = 1
        while True:
            v = _p(params, f"Filter.{i}.Value.{j}")
            if not v:
                break
            vals.append(v)
            j += 1
        filters[name] = vals
        i += 1
    return filters


def _glob_match(pattern: str, value: str) -> bool:
    """AWS filter value match: exact when no wildcards, fnmatch glob otherwise.
    AWS supports `*` (zero or more) and `?` (exactly one) in tag filter values.
    """
    if "*" in pattern or "?" in pattern:
        import fnmatch
        return fnmatch.fnmatchcase(value, pattern)
    return pattern == value


def _resource_matches_tag_filters(resource_id: str, filters: dict) -> bool:
    """Apply AWS EC2 tag-related filters to any resource by id.

    Supports:
      tag:<key>  — instance has a tag with this Key whose Value matches any
                   entry in `vals` (wildcards permitted per entry).
      tag-key    — instance has any tag whose Key matches any entry in `vals`.
      tag-value  — instance has any tag whose Value matches any entry in `vals`.

    Returns True when no tag-related filter is present or every tag-related
    filter passes. Non-tag filter names are ignored here (callers handle them).
    Safe to call unconditionally — short-circuits on the first failing filter.
    """
    tag_list = None
    for name, vals in filters.items():
        if not (name.startswith("tag:") or name in ("tag-key", "tag-value")):
            continue
        if tag_list is None:
            tag_list = _tags.get(resource_id, [])
        if name.startswith("tag:"):
            tag_key = name[4:]
            actual = next((t["Value"] for t in tag_list if t["Key"] == tag_key), None)
            if actual is None or not any(_glob_match(pat, actual) for pat in vals):
                return False
        elif name == "tag-key":
            if not any(_glob_match(pat, t["Key"]) for t in tag_list for pat in vals):
                return False
        elif name == "tag-value":
            if not any(_glob_match(pat, t.get("Value", "")) for t in tag_list for pat in vals):
                return False
    return True


def _matches_filters(inst, filters):
    if not _resource_matches_tag_filters(inst["InstanceId"], filters):
        return False
    for name, vals in filters.items():
        if name == "instance-state-name":
            if inst["State"]["Name"] not in vals:
                return False
        elif name == "instance-type":
            if inst["InstanceType"] not in vals:
                return False
        elif name == "image-id":
            if inst["ImageId"] not in vals:
                return False
        elif name in _INSTANCE_SCALAR_FILTERS:
            actual = _INSTANCE_SCALAR_FILTERS[name](inst)
            if not actual or not _filter_value_matches(actual, vals):
                return False
        elif name == "network-interface.addresses.private-ip-address":
            addrs = [inst.get("PrivateIpAddress")] + [
                e.get("PrivateIpAddress") for eni in _network_interfaces.values()
                if (eni.get("Attachment") or {}).get("InstanceId") == inst["InstanceId"]
                for e in eni.get("PrivateIpAddresses") or [eni]]
            if not any(a and _filter_value_matches(a, vals) for a in addrs):
                return False
    return True


def _private_dns_name(ip):
    region = get_region()
    return f"ip-{ip.replace('.', '-')}." + ("ec2.internal" if region == "us-east-1" else f"{region}.compute.internal")


def _set_public_ip(inst, ip):
    """The instance's public address and the DNS name built on it; None releases both."""
    region = get_region()
    inst["PublicIpAddress"] = ip
    inst["PublicDnsName"] = (f"ec2-{ip.replace('.', '-')}." + (
        "compute-1.amazonaws.com" if region == "us-east-1" else f"{region}.compute.amazonaws.com")) if ip else ""


def _instance_elastic_ip(instance_id):
    return next((a for a in _addresses.values() if a.get("InstanceId") == instance_id), None)


def _release_instance_addresses(inst):
    """Termination releases the addresses, DNS names, subnet, VPC and any Elastic IP association."""
    addr = _instance_elastic_ip(inst["InstanceId"])
    if addr:
        addr.update({"AssociationId": None, "InstanceId": None, "NetworkInterfaceId": None, "PrivateIpAddress": None})
    _set_public_ip(inst, None)
    inst.update({"PrivateIpAddress": None, "PrivateDnsName": "", "SubnetId": None, "VpcId": None})


_INSTANCE_SCALAR_FILTERS = {
    "instance-id": lambda i: i["InstanceId"],
    "private-ip-address": lambda i: i.get("PrivateIpAddress"),
    "ip-address": lambda i: i.get("PublicIpAddress"),
    "private-dns-name": lambda i: i.get("PrivateDnsName"),
    "dns-name": lambda i: i.get("PublicDnsName"),
    "vpc-id": lambda i: i.get("VpcId"),
    "subnet-id": lambda i: i.get("SubnetId"),
    "availability-zone": lambda i: (i.get("Placement") or {}).get("AvailabilityZone"),
    "key-name": lambda i: i.get("KeyName"),
    "architecture": lambda i: i.get("Architecture"),
    "instance-state-code": lambda i: str(i["State"]["Code"]),
}


def _parse_legacy_ip_permission(params):
    """Parse the legacy single-rule top-level parameter form of
    Authorize/RevokeSecurityGroupIngress/Egress.

    The AWS CLI (`--protocol/--port/--cidr/--source-group`), older SDKs, and
    direct API callers send a single permission as flat top-level params
    (IpProtocol, FromPort, ToPort, CidrIp, SourceSecurityGroupId/Name/OwnerId)
    rather than the nested IpPermissions.N.* structure. Real EC2 accepts both;
    MiniStack previously dropped the legacy form (issue #916).
    """
    proto = _p(params, "IpProtocol")
    if not proto:
        return []
    rule = {"IpProtocol": proto, "IpRanges": [], "Ipv6Ranges": [],
            "PrefixListIds": [], "UserIdGroupPairs": []}
    from_port = _p(params, "FromPort")
    to_port = _p(params, "ToPort")
    if from_port and not _ignores_ports(proto):
        rule["FromPort"] = int(from_port)
    if to_port and not _ignores_ports(proto):
        rule["ToPort"] = int(to_port)
    cidr = _p(params, "CidrIp")
    if cidr:
        rule["IpRanges"].append({"CidrIp": cidr})
    cidr6 = _p(params, "CidrIpv6")
    if cidr6:
        rule["Ipv6Ranges"].append({"CidrIpv6": cidr6})
    src_gid = _p(params, "SourceSecurityGroupId")
    src_gname = _p(params, "SourceSecurityGroupName")
    if src_gid or src_gname:
        pair = {}
        if src_gid:
            pair["GroupId"] = src_gid
        if src_gname:
            pair["GroupName"] = src_gname
        owner = _p(params, "SourceSecurityGroupOwnerId")
        if owner:
            pair["UserId"] = owner
        rule["UserIdGroupPairs"].append(pair)
    return [rule]


def _parse_ip_permissions(params, prefix):
    rules = []
    i = 1
    while True:
        proto = _p(params, f"{prefix}.{i}.IpProtocol")
        if not proto:
            break
        rule = {"IpProtocol": proto, "IpRanges": [], "Ipv6Ranges": [],
                "PrefixListIds": [], "UserIdGroupPairs": []}
        if not _ignores_ports(proto):
            from_port = _p(params, f"{prefix}.{i}.FromPort")
            to_port = _p(params, f"{prefix}.{i}.ToPort")
            if from_port:
                rule["FromPort"] = int(from_port)
            if to_port:
                rule["ToPort"] = int(to_port)
        j = 1
        while True:
            cidr = _p(params, f"{prefix}.{i}.IpRanges.{j}.CidrIp")
            if not cidr:
                break
            entry = {"CidrIp": cidr}
            desc = _p(params, f"{prefix}.{i}.IpRanges.{j}.Description")
            if desc:
                entry["Description"] = desc
            rule["IpRanges"].append(entry)
            j += 1
        j = 1
        while True:
            cidr6 = _p(params, f"{prefix}.{i}.Ipv6Ranges.{j}.CidrIpv6")
            if not cidr6:
                break
            entry = {"CidrIpv6": cidr6}
            desc = _p(params, f"{prefix}.{i}.Ipv6Ranges.{j}.Description")
            if desc:
                entry["Description"] = desc
            rule["Ipv6Ranges"].append(entry)
            j += 1
        j = 1
        while _p(params, f"{prefix}.{i}.PrefixListIds.{j}.PrefixListId"):
            entry = {"PrefixListId": _p(params, f"{prefix}.{i}.PrefixListIds.{j}.PrefixListId")}
            desc = _p(params, f"{prefix}.{i}.PrefixListIds.{j}.Description")
            if desc:
                entry["Description"] = desc
            rule["PrefixListIds"].append(entry)
            j += 1
        j = 1
        while True:
            gid = _p(params, f"{prefix}.{i}.Groups.{j}.GroupId")
            gname = _p(params, f"{prefix}.{i}.Groups.{j}.GroupName")
            if not gid and not gname:
                break
            pair = {}
            if gid:
                pair["GroupId"] = gid
            if gname:
                pair["GroupName"] = gname
            uid = _p(params, f"{prefix}.{i}.Groups.{j}.UserId")
            if uid:
                pair["UserId"] = uid
            vpc = _p(params, f"{prefix}.{i}.Groups.{j}.VpcId")
            if vpc:
                pair["VpcId"] = vpc
            desc = _p(params, f"{prefix}.{i}.Groups.{j}.Description")
            if desc:
                pair["Description"] = desc
            rule["UserIdGroupPairs"].append(pair)
            j += 1
        rules.append(rule)
        i += 1
    if not rules:
        # Fall back to the legacy flat single-rule form (CLI --source-group/--cidr).
        return _parse_legacy_ip_permission(params)
    return rules


# ---------------------------------------------------------------------------
# ID generators
# ---------------------------------------------------------------------------

def _new_instance_id():
    return "i-" + "".join(random.choices(string.hexdigits[:16], k=17))


def _new_sg_id():
    return "sg-" + "".join(random.choices(string.hexdigits[:16], k=17))


def _new_vpc_id():
    return "vpc-" + "".join(random.choices(string.hexdigits[:16], k=17))


def _new_subnet_id():
    return "subnet-" + "".join(random.choices(string.hexdigits[:16], k=17))


def _new_igw_id():
    return "igw-" + "".join(random.choices(string.hexdigits[:16], k=17))


def _random_ip(prefix):
    """Random address completing ``prefix`` to four octets.

    Two octets were appended unconditionally, which is right for a two-octet
    prefix like ``10.0.`` and wrong for a one-octet one: ``_random_ip("52.")``
    produced ``52.55.218``, which is not an address. Callers hand this straight
    to ``PublicIp`` on AllocateAddress, so anything parsing the response with
    ``ipaddress`` or an SDK validator sees a malformed value.
    """
    head = [octet for octet in prefix.split(".") if octet]
    octets = head + [str(random.randint(1, 254)) for _ in range(4 - len(head))]
    return ".".join(octets)


def _now_ts():
    return time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime())


def _guess_resource_type(resource_id):
    _PREFIX_MAP = {
        "i-": "instance",
        "sgr-": "security-group-rule",
        "sg-": "security-group",
        "vpc-": "vpc",
        "subnet-": "subnet",
        "igw-": "internet-gateway",
        "eipalloc-": "elastic-ip",
        "rtb-": "route-table",
        "eni-": "network-interface",
        "vpce-": "vpc-endpoint",
        "vol-": "volume",
        "snap-": "snapshot",
        "acl-": "network-acl",
        "nat-": "natgateway",
        "fl-": "flow-log",
        "dopt-": "dhcp-options",
        "eigw-": "egress-only-internet-gateway",
        "lt-": "launch-template",
        "pl-": "managed-prefix-list",
        "vgw-": "vpn-gateway",
        "cgw-": "customer-gateway",
        "pg-": "placement-group",
        "ami-": "image",
        "tgw-": "transit-gateway",
        "vai-": "verified-access-instance",
        "vatp-": "verified-access-trust-provider",
        "vagr-": "verified-access-group",
        "vae-": "verified-access-endpoint",
    }
    for prefix, rtype in _PREFIX_MAP.items():
        if resource_id.startswith(prefix):
            return rtype
    return "resource"


# ---------------------------------------------------------------------------
# XML response builders
# ---------------------------------------------------------------------------

def _xml(status, root_tag, inner):
    from ministack.core.responses import new_uuid as _uuid
    body = f"""<?xml version="1.0" encoding="UTF-8"?>
<{root_tag} xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">
    {inner}
    <requestId>{_esc(str(_uuid()))}</requestId>
</{root_tag}>""".encode("utf-8")
    return status, {"Content-Type": "application/xml"}, body


def _error(code, message, status):
    from ministack.core.responses import new_uuid as _uuid
    body = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Errors><Error>
        <Code>{code}</Code>
        <Message>{_esc(str(message))}</Message>
    </Error></Errors>
    <RequestID>{_esc(str(_uuid()))}</RequestID>
</Response>""".encode("utf-8")
    return status, {"Content-Type": "application/xml"}, body


# ---------------------------------------------------------------------------
# NAT Gateways
# ---------------------------------------------------------------------------

def _create_nat_gateway(params):
    subnet_id = _p(params, "SubnetId")
    alloc_id = _p(params, "AllocationId")
    connectivity = _p(params, "ConnectivityType") or "public"
    if not subnet_id:
        return _error("MissingParameter", "SubnetId is required", 400)
    nat_id = "nat-" + "".join(random.choices(string.hexdigits[:16], k=17))
    subnet = _subnets.get(subnet_id)
    vpc_id = subnet["VpcId"] if subnet else _DEFAULT_VPC_ID
    tags = _parse_tags(params)
    eni_id = "eni-" + "".join(random.choices(string.hexdigits[:16], k=17))
    private_ip = _p(params, "PrivateIpAddress") or _random_ip("10.0")
    nat_address = {"NetworkInterfaceId": eni_id, "PrivateIp": private_ip,
                   "IsPrimary": True, "Status": "succeeded"}
    eip = _addresses.get(alloc_id) if alloc_id else None
    if alloc_id:
        nat_address["AllocationId"] = alloc_id
        nat_address["AssociationId"] = f"eipassoc-{new_uuid().replace('-','')[:17]}"
    if eip:
        nat_address["PublicIp"] = eip["PublicIp"]
        eip.update({"AssociationId": nat_address["AssociationId"], "NetworkInterfaceId": eni_id,
                    "PrivateIpAddress": private_ip})
    _network_interfaces[eni_id] = {
        "NetworkInterfaceId": eni_id,
        "SubnetId": subnet_id,
        "VpcId": vpc_id,
        "AvailabilityZone": (subnet or {}).get("AvailabilityZone", f"{get_region()}a"),
        "Description": f"Interface for NAT Gateway {nat_id}",
        "OwnerId": get_account_id(),
        "Status": "in-use",
        "PrivateIpAddress": private_ip,
        "InterfaceType": "nat_gateway",
        "SourceDestCheck": False,
        "MacAddress": ":".join(f"{random.randint(0,255):02x}" for _ in range(6)),
        "Groups": [],
        "Attachment": None,
    }
    record = {
        "NatGatewayId": nat_id,
        "SubnetId": subnet_id,
        "VpcId": vpc_id,
        "AllocationId": alloc_id,
        "ConnectivityType": connectivity,
        "State": "available",
        "CreateTime": _now_ts(),
        "Tags": tags,
        "NatGatewayAddresses": [nat_address],
    }
    _nat_gateways[nat_id] = record
    if tags:
        _tags[nat_id] = tags
    _parse_tag_specs(params, "natgateway", nat_id)
    inner = f"""<natGateway>
        <natGatewayId>{_esc(str(nat_id))}</natGatewayId>
        <subnetId>{_esc(str(subnet_id))}</subnetId>
        <vpcId>{_esc(str(vpc_id))}</vpcId>
        <state>available</state>
        <connectivityType>{_esc(str(connectivity))}</connectivityType>
        <createTime>{_esc(str(_now_ts()))}</createTime>
        <natGatewayAddressSet>{_nat_addresses_xml(record)}</natGatewayAddressSet>
        {_tag_set_xml(nat_id)}
    </natGateway>"""
    return _xml(200, "CreateNatGatewayResponse", inner)


_NAT_ADDRESS_MEMBERS = (
    ("AllocationId", "allocationId", str), ("NetworkInterfaceId", "networkInterfaceId", str),
    ("PrivateIp", "privateIp", str), ("PublicIp", "publicIp", str), ("AssociationId", "associationId", str),
    ("IsPrimary", "isPrimary", bool), ("Status", "status", str),
)


def _nat_addresses_xml(nat):
    return "".join(f"<item>{_struct_xml(a, _NAT_ADDRESS_MEMBERS)}</item>"
                   for a in nat.get("NatGatewayAddresses") or [])


def _describe_nat_gateways(params):
    filters = _parse_filters(params)
    ids = _parse_member_list(params, "NatGatewayId")
    items = []
    for nat in _nat_gateways.values():
        if ids and nat["NatGatewayId"] not in ids:
            continue
        if not _resource_matches_tag_filters(nat["NatGatewayId"], filters):
            continue
        if filters.get("state") and nat["State"] not in filters["state"]:
            continue
        if filters.get("vpc-id") and nat["VpcId"] not in filters["vpc-id"]:
            continue
        if filters.get("subnet-id") and nat["SubnetId"] not in filters["subnet-id"]:
            continue
        items.append(f"""<item>
            <natGatewayId>{_esc(str(nat['NatGatewayId']))}</natGatewayId>
            <subnetId>{_esc(str(nat['SubnetId']))}</subnetId>
            <vpcId>{_esc(str(nat['VpcId']))}</vpcId>
            <state>{_esc(str(nat['State']))}</state>
            <connectivityType>{_esc(str(nat['ConnectivityType']))}</connectivityType>
            <createTime>{_esc(str(nat['CreateTime']))}</createTime>
            <natGatewayAddressSet>{_nat_addresses_xml(nat)}</natGatewayAddressSet>
            {_tag_set_xml(nat['NatGatewayId'])}
        </item>""")
    items, next_xml = _page(params, items, (5, 1000))
    return _xml(200, "DescribeNatGatewaysResponse",
                f"<natGatewaySet>{''.join(items)}</natGatewaySet>{next_xml}")


def _delete_nat_gateway(params):
    nat_id = _p(params, "NatGatewayId")
    if nat_id not in _nat_gateways:
        return _error("NatGatewayNotFound", f"NatGateway {nat_id} not found", 400)
    _nat_gateways[nat_id]["State"] = "deleted"
    for address in _nat_gateways[nat_id].get("NatGatewayAddresses") or []:
        _network_interfaces.pop(address.get("NetworkInterfaceId"), None)
        eip = _addresses.get(address.get("AllocationId"))
        if eip and eip.get("NetworkInterfaceId") == address.get("NetworkInterfaceId"):
            eip.update({"AssociationId": None, "NetworkInterfaceId": None, "PrivateIpAddress": None})
    return _xml(200, "DeleteNatGatewayResponse",
                f"<natGatewayId>{_esc(str(nat_id))}</natGatewayId>")


# ---------------------------------------------------------------------------
# Network ACLs
# ---------------------------------------------------------------------------

def _network_acl_entry_xml(entry):
    cidr = (
        f"<cidrBlock>{_esc(str(entry['CidrBlock']))}</cidrBlock>"
        if entry.get("CidrBlock")
        else f"<ipv6CidrBlock>{_esc(str(entry['Ipv6CidrBlock']))}</ipv6CidrBlock>"
    )
    return f"""<item>
            <ruleNumber>{_esc(str(entry['RuleNumber']))}</ruleNumber>
            <protocol>{_esc(str(entry['Protocol']))}</protocol>
            <ruleAction>{_esc(str(entry['RuleAction']))}</ruleAction>
            <egress>{'true' if entry['Egress'] else 'false'}</egress>
            {cidr}{_struct_xml(entry, _NACL_ENTRY_STRUCTS)}
        </item>"""


_NACL_ENTRY_STRUCTS = (
    ("IcmpTypeCode", "icmpTypeCode", (("Code", "code", int), ("Type", "type", int))),
    ("PortRange", "portRange", (("From", "from", int), ("To", "to", int))),
)


def _nacl_entry_extras(params, entry):
    icmp = _parse_struct(params, "Icmp", (("Code", "code", int), ("Type", "type", int)))
    if icmp:
        entry["IcmpTypeCode"] = icmp
    ports = _parse_struct(params, "PortRange", (("From", "from", int), ("To", "to", int)))
    if ports:
        entry["PortRange"] = ports

def _create_network_acl(params):
    vpc_id = _p(params, "VpcId")
    if not vpc_id:
        return _error("MissingParameter", "VpcId is required", 400)
    acl_id = "acl-" + "".join(random.choices(string.hexdigits[:16], k=17))
    tags = _parse_tags(params)
    record = {
        "NetworkAclId": acl_id,
        "VpcId": vpc_id,
        "IsDefault": False,
        "Entries": [],
        "Associations": [],
        "Tags": tags,
        "OwnerId": get_account_id(),
    }
    _network_acls[acl_id] = record
    if tags:
        _tags[acl_id] = tags
    _parse_tag_specs(params, "network-acl", acl_id)
    inner = f"""<networkAcl>
        <networkAclId>{_esc(str(acl_id))}</networkAclId>
        <vpcId>{_esc(str(vpc_id))}</vpcId>
        <default>false</default>
        <entrySet/>
        <associationSet/>
        {_tag_set_xml(acl_id)}
        <ownerId>{get_account_id()}</ownerId>
    </networkAcl>"""
    return _xml(200, "CreateNetworkAclResponse", inner)


def _describe_network_acls(params):
    filters = _parse_filters(params)
    ids = _parse_member_list(params, "NetworkAclId")
    items = []
    for acl in _network_acls.values():
        if ids and acl["NetworkAclId"] not in ids:
            continue
        if not _resource_matches_tag_filters(acl["NetworkAclId"], filters):
            continue
        if filters.get("vpc-id") and acl["VpcId"] not in filters["vpc-id"]:
            continue
        if filters.get("default"):
            want_default = filters["default"][0].lower() == "true"
            if acl.get("IsDefault", False) != want_default:
                continue
        entries = "".join(_network_acl_entry_xml(e) for e in acl["Entries"])
        assocs = "".join(f"""<item>
            <networkAclAssociationId>{_esc(str(a['NetworkAclAssociationId']))}</networkAclAssociationId>
            <networkAclId>{_esc(str(acl['NetworkAclId']))}</networkAclId>
            <subnetId>{_esc(str(a['SubnetId']))}</subnetId>
        </item>""" for a in acl["Associations"])
        items.append(f"""<item>
            <networkAclId>{_esc(str(acl['NetworkAclId']))}</networkAclId>
            <vpcId>{_esc(str(acl['VpcId']))}</vpcId>
            <default>{'true' if acl['IsDefault'] else 'false'}</default>
            <entrySet>{entries}</entrySet>
            <associationSet>{assocs}</associationSet>
            {_tag_set_xml(acl['NetworkAclId'])}
            <ownerId>{_esc(str(acl['OwnerId']))}</ownerId>
        </item>""")
    items, next_xml = _page(params, items, (5, 1000))
    return _xml(200, "DescribeNetworkAclsResponse",
                f"<networkAclSet>{''.join(items)}</networkAclSet>{next_xml}")


def _delete_network_acl(params):
    acl_id = _p(params, "NetworkAclId")
    if acl_id not in _network_acls:
        return _error("InvalidNetworkAclID.NotFound", f"The network ACL '{acl_id}' does not exist", 400)
    del _network_acls[acl_id]
    return _xml(200, "DeleteNetworkAclResponse", "<return>true</return>")


def _create_network_acl_entry(params):
    acl_id = _p(params, "NetworkAclId")
    if acl_id not in _network_acls:
        return _error("InvalidNetworkAclID.NotFound", f"The network ACL '{acl_id}' does not exist", 400)
    entry = {
        "RuleNumber": int(_p(params, "RuleNumber") or 100),
        "Protocol": _p(params, "Protocol") or "-1",
        "RuleAction": _p(params, "RuleAction") or "allow",
        "Egress": _p(params, "Egress") == "true",
    }
    cidr_block = _p(params, "CidrBlock")
    ipv6_cidr_block = _p(params, "Ipv6CidrBlock")
    if cidr_block:
        entry["CidrBlock"] = cidr_block
    elif ipv6_cidr_block:
        entry["Ipv6CidrBlock"] = ipv6_cidr_block
    else:
        entry["CidrBlock"] = "0.0.0.0/0"
    _nacl_entry_extras(params, entry)
    _network_acls[acl_id]["Entries"].append(entry)
    return _xml(200, "CreateNetworkAclEntryResponse", "<return>true</return>")


def _delete_network_acl_entry(params):
    acl_id = _p(params, "NetworkAclId")
    rule_num = int(_p(params, "RuleNumber") or 0)
    egress = _p(params, "Egress") == "true"
    if acl_id not in _network_acls:
        return _error("InvalidNetworkAclID.NotFound", f"The network ACL '{acl_id}' does not exist", 400)
    acl = _network_acls[acl_id]
    acl["Entries"] = [e for e in acl["Entries"]
                      if not (e["RuleNumber"] == rule_num and e["Egress"] == egress)]
    return _xml(200, "DeleteNetworkAclEntryResponse", "<return>true</return>")


def _replace_network_acl_entry(params):
    acl_id = _p(params, "NetworkAclId")
    rule_num = int(_p(params, "RuleNumber") or 0)
    egress = _p(params, "Egress") == "true"
    if acl_id not in _network_acls:
        return _error("InvalidNetworkAclID.NotFound", f"The network ACL '{acl_id}' does not exist", 400)
    acl = _network_acls[acl_id]
    acl["Entries"] = [e for e in acl["Entries"]
                      if not (e["RuleNumber"] == rule_num and e["Egress"] == egress)]
    entry = {
        "RuleNumber": rule_num,
        "Protocol": _p(params, "Protocol") or "-1",
        "RuleAction": _p(params, "RuleAction") or "allow",
        "Egress": egress,
    }
    cidr_block = _p(params, "CidrBlock")
    ipv6_cidr_block = _p(params, "Ipv6CidrBlock")
    if cidr_block:
        entry["CidrBlock"] = cidr_block
    elif ipv6_cidr_block:
        entry["Ipv6CidrBlock"] = ipv6_cidr_block
    else:
        entry["CidrBlock"] = "0.0.0.0/0"
    _nacl_entry_extras(params, entry)
    acl["Entries"].append(entry)
    return _xml(200, "ReplaceNetworkAclEntryResponse", "<return>true</return>")


def _replace_network_acl_association(params):
    assoc_id = _p(params, "AssociationId")
    new_acl_id = _p(params, "NetworkAclId")
    if new_acl_id not in _network_acls:
        return _error("InvalidNetworkAclID.NotFound", f"The network ACL '{new_acl_id}' does not exist", 400)
    new_assoc_id = "aclassoc-" + "".join(random.choices(string.hexdigits[:16], k=17))
    subnet_id = ""
    # Remove old association from whichever ACL owns it
    for acl in _network_acls.values():
        for a in acl["Associations"]:
            if a["NetworkAclAssociationId"] == assoc_id:
                subnet_id = a.get("SubnetId", "")
        acl["Associations"] = [a for a in acl["Associations"]
                                if a["NetworkAclAssociationId"] != assoc_id]
    _network_acls[new_acl_id]["Associations"].append({
        "NetworkAclAssociationId": new_assoc_id,
        "SubnetId": subnet_id,
    })
    return _xml(200, "ReplaceNetworkAclAssociationResponse",
                f"<newAssociationId>{_esc(str(new_assoc_id))}</newAssociationId>")


# ---------------------------------------------------------------------------
# Flow Logs
# ---------------------------------------------------------------------------

def _create_flow_logs(params):
    resource_ids = _parse_member_list(params, "ResourceId")
    resource_type = _p(params, "ResourceType") or "VPC"
    traffic_type = _p(params, "TrafficType") or "ALL"
    log_dest_type = _p(params, "LogDestinationType") or "cloud-watch-logs"
    log_dest = _p(params, "LogDestination") or _p(params, "LogGroupName")
    created = []
    for rid in resource_ids:
        fl_id = "fl-" + "".join(random.choices(string.hexdigits[:16], k=17))
        _flow_logs[fl_id] = {
            "FlowLogId": fl_id,
            "ResourceId": rid,
            "ResourceType": resource_type,
            "TrafficType": traffic_type,
            "LogDestinationType": log_dest_type,
            "LogDestination": log_dest,
            "FlowLogStatus": "ACTIVE",
            "CreationTime": _now_ts(),
            "MaxAggregationInterval": int(_p(params, "MaxAggregationInterval") or 600),
        }
        for member in ("DeliverLogsPermissionArn", "DeliverCrossAccountRole", "LogGroupName", "LogFormat"):
            if _p(params, member):
                _flow_logs[fl_id][member] = _p(params, member)
        options = _parse_struct(params, "DestinationOptions", _FLOW_LOG_DESTINATION_MEMBERS)
        if options or log_dest_type == "s3":
            _flow_logs[fl_id]["DestinationOptions"] = {
                "FileFormat": "plain-text", "HiveCompatiblePartitions": False, "PerHourPartition": False, **options}
        _parse_tag_specs(params, "flow-log", fl_id)
        created.append(fl_id)
    ids_xml = "".join(f"<item>{_esc(str(fid))}</item>" for fid in created)
    return _xml(200, "CreateFlowLogsResponse",
                f"<flowLogIdSet>{ids_xml}</flowLogIdSet><unsuccessful/>")


_FLOW_LOG_DESTINATION_MEMBERS = (
    ("FileFormat", "fileFormat", str),
    ("HiveCompatiblePartitions", "hiveCompatiblePartitions", bool),
    ("PerHourPartition", "perHourPartition", bool),
)


def _flow_log_extras_xml(fl):
    out = ""
    for member, tag in (("DeliverLogsPermissionArn", "deliverLogsPermissionArn"),
                        ("DeliverCrossAccountRole", "deliverCrossAccountRole"),
                        ("LogGroupName", "logGroupName"), ("LogFormat", "logFormat")):
        if fl.get(member):
            out += f"<{tag}>{_esc(fl[member])}</{tag}>"
    if fl.get("MaxAggregationInterval"):
        out += f"<maxAggregationInterval>{_esc(str(fl['MaxAggregationInterval']))}</maxAggregationInterval>"
    if fl.get("DestinationOptions"):
        out += f"<destinationOptions>{_struct_xml(fl['DestinationOptions'], _FLOW_LOG_DESTINATION_MEMBERS)}</destinationOptions>"
    return out


def _describe_flow_logs(params):
    ids = _parse_member_list(params, "FlowLogId")
    filters = _parse_filters(params)
    items = []
    for fl in _flow_logs.values():
        if ids and fl["FlowLogId"] not in ids:
            continue
        if not _resource_matches_tag_filters(fl["FlowLogId"], filters):
            continue
        if filters.get("resource-id") and fl["ResourceId"] not in filters["resource-id"]:
            continue
        items.append(f"""<item>
            <flowLogId>{_esc(str(fl['FlowLogId']))}</flowLogId>
            <resourceId>{_esc(str(fl['ResourceId']))}</resourceId>
            <trafficType>{_esc(str(fl['TrafficType']))}</trafficType>
            <logDestinationType>{_esc(str(fl['LogDestinationType']))}</logDestinationType>
            <logDestination>{_esc(str(fl.get('LogDestination','')))}</logDestination>
            <flowLogStatus>{_esc(str(fl['FlowLogStatus']))}</flowLogStatus>
            <creationTime>{_esc(str(fl['CreationTime']))}</creationTime>
            {_flow_log_extras_xml(fl)}
            {_tag_set_xml(fl['FlowLogId'])}
        </item>""")
    items, next_xml = _page(params, items)
    return _xml(200, "DescribeFlowLogsResponse", f"<flowLogSet>{''.join(items)}</flowLogSet>{next_xml}")


def _delete_flow_logs(params):
    ids = _parse_member_list(params, "FlowLogId")
    for fid in ids:
        _flow_logs.pop(fid, None)
        _tags.pop(fid, None)
    return _xml(200, "DeleteFlowLogsResponse", "<unsuccessful/>")


# ---------------------------------------------------------------------------
# VPC Peering Connections
# ---------------------------------------------------------------------------

def _set_vpc_peering_status(record, code, message):
    status = {"Code": code, "Message": message}
    pcx_id = record["VpcPeeringConnectionId"]
    for account_id, region in _vpc_peering_scopes(record):
        scoped_record = _vpc_peering.get_scoped(account_id, region, pcx_id)
        if scoped_record is not None:
            scoped_record["Status"] = status


def _create_vpc_peering_connection(params):
    vpc_id = _p(params, "VpcId")
    peer_vpc_id = _p(params, "PeerVpcId")
    peer_owner_id = _p(params, "PeerOwnerId") or get_account_id()
    peer_region = _p(params, "PeerRegion") or get_region()
    if not vpc_id or not peer_vpc_id:
        return _error("MissingParameter", "VpcId and PeerVpcId are required", 400)
    pcx_id = "pcx-" + "".join(random.choices(string.hexdigits[:16], k=17))
    record = {
        "VpcPeeringConnectionId": pcx_id,
        "RequesterVpcInfo": {"VpcId": vpc_id, "OwnerId": get_account_id(), "Region": get_region()},
        "AccepterVpcInfo": {"VpcId": peer_vpc_id, "OwnerId": peer_owner_id, "Region": peer_region},
        "Status": {"Code": "pending-acceptance", "Message": "Pending Acceptance by " + peer_owner_id},
        "ExpirationTime": _now_ts(),
        "Tags": [],
    }
    _put_vpc_peering_record(record)
    # TagSpecifications support for aws_vpc_peering_connection.tags on create.
    _parse_tag_specs(params, "vpc-peering-connection", pcx_id)
    inner = f"""<vpcPeeringConnection>
        <vpcPeeringConnectionId>{_esc(str(pcx_id))}</vpcPeeringConnectionId>
        <requesterVpcInfo><vpcId>{_esc(str(vpc_id))}</vpcId><ownerId>{get_account_id()}</ownerId><region>{get_region()}</region></requesterVpcInfo>
        <accepterVpcInfo><vpcId>{_esc(str(peer_vpc_id))}</vpcId><ownerId>{_esc(str(peer_owner_id))}</ownerId><region>{_esc(str(peer_region))}</region></accepterVpcInfo>
        <status><code>pending-acceptance</code></status>
        {_tag_set_xml(pcx_id)}
    </vpcPeeringConnection>"""
    return _xml(200, "CreateVpcPeeringConnectionResponse", inner)


def _accept_vpc_peering_connection(params):
    pcx_id = _p(params, "VpcPeeringConnectionId")
    if pcx_id not in _vpc_peering:
        return _error("InvalidVpcPeeringConnectionID.NotFound",
                      f"The VPC peering connection '{pcx_id}' does not exist", 400)
    pcx = _vpc_peering[pcx_id]
    _set_vpc_peering_status(pcx, "active", "Active")
    inner = f"""<vpcPeeringConnection>
        <vpcPeeringConnectionId>{_esc(str(pcx_id))}</vpcPeeringConnectionId>
        <requesterVpcInfo><vpcId>{_esc(str(pcx['RequesterVpcInfo']['VpcId']))}</vpcId><ownerId>{_esc(str(pcx['RequesterVpcInfo']['OwnerId']))}</ownerId><region>{_esc(str(pcx['RequesterVpcInfo']['Region']))}</region></requesterVpcInfo>
        <accepterVpcInfo><vpcId>{_esc(str(pcx['AccepterVpcInfo']['VpcId']))}</vpcId><ownerId>{_esc(str(pcx['AccepterVpcInfo']['OwnerId']))}</ownerId><region>{_esc(str(pcx['AccepterVpcInfo']['Region']))}</region></accepterVpcInfo>
        <status><code>active</code></status>
        {_tag_set_xml(pcx_id)}
    </vpcPeeringConnection>"""
    return _xml(200, "AcceptVpcPeeringConnectionResponse", inner)


def _describe_vpc_peering_connections(params):
    ids = _parse_member_list(params, "VpcPeeringConnectionId")
    filters = _parse_filters(params)
    items = []
    for pcx in _vpc_peering.values():
        if ids and pcx["VpcPeeringConnectionId"] not in ids:
            continue
        if not _resource_matches_tag_filters(pcx["VpcPeeringConnectionId"], filters):
            continue
        if filters.get("status-code") and pcx["Status"]["Code"] not in filters["status-code"]:
            continue
        items.append(f"""<item>
            <vpcPeeringConnectionId>{_esc(str(pcx['VpcPeeringConnectionId']))}</vpcPeeringConnectionId>
            <requesterVpcInfo><vpcId>{_esc(str(pcx['RequesterVpcInfo']['VpcId']))}</vpcId><ownerId>{_esc(str(pcx['RequesterVpcInfo']['OwnerId']))}</ownerId><region>{_esc(str(pcx['RequesterVpcInfo']['Region']))}</region></requesterVpcInfo>
            <accepterVpcInfo><vpcId>{_esc(str(pcx['AccepterVpcInfo']['VpcId']))}</vpcId><ownerId>{_esc(str(pcx['AccepterVpcInfo']['OwnerId']))}</ownerId><region>{_esc(str(pcx['AccepterVpcInfo']['Region']))}</region></accepterVpcInfo>
            <status><code>{_esc(str(pcx['Status']['Code']))}</code><message>{_esc(str(pcx['Status']['Message']))}</message></status>
            {_tag_set_xml(pcx['VpcPeeringConnectionId'])}
        </item>""")
    items, next_xml = _page(params, items, (5, 1000))
    return _xml(200, "DescribeVpcPeeringConnectionsResponse",
                f"<vpcPeeringConnectionSet>{''.join(items)}</vpcPeeringConnectionSet>{next_xml}")


def _delete_vpc_peering_connection(params):
    pcx_id = _p(params, "VpcPeeringConnectionId")
    if pcx_id not in _vpc_peering:
        return _error("InvalidVpcPeeringConnectionID.NotFound",
                      f"The VPC peering connection '{pcx_id}' does not exist", 400)
    _set_vpc_peering_status(_vpc_peering[pcx_id], "deleted", "Deleted")
    return _xml(200, "DeleteVpcPeeringConnectionResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# DHCP Options
# ---------------------------------------------------------------------------

def _create_dhcp_options(params):
    # Parse DhcpConfigurations: DhcpConfiguration.N.Key, DhcpConfiguration.N.Value.N
    configs = []
    i = 1
    while True:
        key = _p(params, f"DhcpConfiguration.{i}.Key")
        if not key:
            break
        vals = []
        j = 1
        while True:
            v = _p(params, f"DhcpConfiguration.{i}.Value.{j}")
            if not v:
                break
            vals.append(v)
            j += 1
        configs.append({"Key": key, "Values": vals})
        i += 1
    dopt_id = "dopt-" + "".join(random.choices(string.hexdigits[:16], k=17))
    tags = _parse_tags(params)
    record = {
        "DhcpOptionsId": dopt_id,
        "DhcpConfigurations": configs,
        "OwnerId": get_account_id(),
        "Tags": tags,
    }
    _dhcp_options[dopt_id] = record
    if tags:
        _tags[dopt_id] = tags
    configs_xml = "".join(f"""<item>
        <key>{_esc(str(c['Key']))}</key>
        <valueSet>{"".join(f'<item><value>{_esc(v)}</value></item>' for v in c['Values'])}</valueSet>
    </item>""" for c in configs)
    _parse_tag_specs(params, "dhcp-options", dopt_id)
    inner = f"""<dhcpOptions>
        <dhcpOptionsId>{_esc(str(dopt_id))}</dhcpOptionsId>
        <dhcpConfigurationSet>{configs_xml}</dhcpConfigurationSet>
        <ownerId>{get_account_id()}</ownerId>
        {_tag_set_xml(dopt_id)}
    </dhcpOptions>"""
    return _xml(200, "CreateDhcpOptionsResponse", inner)


def _associate_dhcp_options(params):
    dopt_id = _p(params, "DhcpOptionsId")
    vpc_id = _p(params, "VpcId")
    if vpc_id not in _vpcs:
        return _error("InvalidVpcID.NotFound", f"The VPC '{vpc_id}' does not exist", 400)
    # "default" is valid — resets to AWS-provided DHCP options
    if dopt_id != "default" and dopt_id not in _dhcp_options:
        return _error("InvalidDhcpOptionsID.NotFound",
                      f"The dhcp options '{dopt_id}' does not exist", 400)
    _vpcs[vpc_id]["DhcpOptionsId"] = dopt_id
    return _xml(200, "AssociateDhcpOptionsResponse", "<return>true</return>")


def _describe_dhcp_options(params):
    ids = _parse_member_list(params, "DhcpOptionsId")
    items = []
    for dopt in _dhcp_options.values():
        if ids and dopt["DhcpOptionsId"] not in ids:
            continue
        configs_xml = "".join(f"""<item>
            <key>{_esc(str(c['Key']))}</key>
            <valueSet>{"".join(f'<item><value>{_esc(v)}</value></item>' for v in c['Values'])}</valueSet>
        </item>""" for c in dopt["DhcpConfigurations"])
        items.append(f"""<item>
            <dhcpOptionsId>{_esc(str(dopt['DhcpOptionsId']))}</dhcpOptionsId>
            <dhcpConfigurationSet>{configs_xml}</dhcpConfigurationSet>
            <ownerId>{_esc(str(dopt['OwnerId']))}</ownerId>
            {_tag_set_xml(dopt['DhcpOptionsId'])}
        </item>""")
    items, next_xml = _page(params, items, (5, 1000))
    return _xml(200, "DescribeDhcpOptionsResponse", f"<dhcpOptionsSet>{''.join(items)}</dhcpOptionsSet>{next_xml}")


def _delete_dhcp_options(params):
    dopt_id = _p(params, "DhcpOptionsId")
    if dopt_id not in _dhcp_options:
        return _error("InvalidDhcpOptionsID.NotFound",
                      f"The dhcp options '{dopt_id}' does not exist", 400)
    del _dhcp_options[dopt_id]
    return _xml(200, "DeleteDhcpOptionsResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# Egress-Only Internet Gateways
# ---------------------------------------------------------------------------

def _create_egress_only_igw(params):
    vpc_id = _p(params, "VpcId")
    if not vpc_id:
        return _error("MissingParameter", "VpcId is required", 400)
    eigw_id = "eigw-" + "".join(random.choices(string.hexdigits[:16], k=17))
    tags = _parse_tags(params)
    record = {
        "EgressOnlyInternetGatewayId": eigw_id,
        "VpcId": vpc_id,
        "State": "attached",
        "Tags": tags,
    }
    _egress_igws[eigw_id] = record
    if tags:
        _tags[eigw_id] = tags
    _parse_tag_specs(params, "egress-only-internet-gateway", eigw_id)
    inner = f"""<egressOnlyInternetGateway>
        <egressOnlyInternetGatewayId>{_esc(str(eigw_id))}</egressOnlyInternetGatewayId>
        <attachmentSet>
            <item>
                <vpcId>{_esc(str(vpc_id))}</vpcId>
                <state>attached</state>
            </item>
        </attachmentSet>
        {_tag_set_xml(eigw_id)}
    </egressOnlyInternetGateway>"""
    return _xml(200, "CreateEgressOnlyInternetGatewayResponse", inner)


def _describe_egress_only_igws(params):
    ids = _parse_member_list(params, "EgressOnlyInternetGatewayId")
    items = []
    for eigw in _egress_igws.values():
        if ids and eigw["EgressOnlyInternetGatewayId"] not in ids:
            continue
        items.append(f"""<item>
            <egressOnlyInternetGatewayId>{_esc(str(eigw['EgressOnlyInternetGatewayId']))}</egressOnlyInternetGatewayId>
            <attachmentSet>
                <item>
                    <vpcId>{_esc(str(eigw['VpcId']))}</vpcId>
                    <state>{_esc(str(eigw['State']))}</state>
                </item>
            </attachmentSet>
            {_tag_set_xml(eigw['EgressOnlyInternetGatewayId'])}
        </item>""")
    items, next_xml = _page(params, items, (5, 255))
    return _xml(200, "DescribeEgressOnlyInternetGatewaysResponse",
                f"<egressOnlyInternetGatewaySet>{''.join(items)}</egressOnlyInternetGatewaySet>{next_xml}")


def _delete_egress_only_igw(params):
    eigw_id = _p(params, "EgressOnlyInternetGatewayId")
    if eigw_id not in _egress_igws:
        return _error("InvalidGatewayID.NotFound",
                      f"The egress only internet gateway '{eigw_id}' does not exist", 400)
    del _egress_igws[eigw_id]
    return _xml(200, "DeleteEgressOnlyInternetGatewayResponse", "<returnCode>true</returnCode>")


# ---------------------------------------------------------------------------
# ReplaceRouteTableAssociation
# ---------------------------------------------------------------------------

def _replace_route_table_association(p):
    assoc_id = _p(p, "AssociationId")
    new_rtb_id = _p(p, "RouteTableId")
    if new_rtb_id not in _route_tables:
        return _error("InvalidRouteTableID.NotFound", f"The route table '{new_rtb_id}' does not exist", 400)
    new_assoc_id = "rtbassoc-" + "".join(random.choices(string.hexdigits[:16], k=17))
    for rtb in _route_tables.values():
        for i, a in enumerate(rtb["Associations"]):
            if a["RouteTableAssociationId"] == assoc_id:
                subnet_id = a.get("SubnetId")
                is_main = a.get("Main", False)
                rtb["Associations"].pop(i)
                _route_tables[new_rtb_id]["Associations"].append({
                    "RouteTableAssociationId": new_assoc_id,
                    "RouteTableId": new_rtb_id,
                    "SubnetId": subnet_id,
                    "Main": is_main,
                    "AssociationState": {"State": "associated"},
                })
                return _xml(200, "ReplaceRouteTableAssociationResponse",
                            f"<newAssociationId>{_esc(str(new_assoc_id))}</newAssociationId>")
    return _error("InvalidAssociationID.NotFound", f"Association '{assoc_id}' not found", 400)


# ---------------------------------------------------------------------------
# ModifyVpcEndpoint
# ---------------------------------------------------------------------------

def _modify_vpc_endpoint(p):
    vpce_id = _p(p, "VpcEndpointId")
    ep = _vpc_endpoints.get(vpce_id)
    if not ep:
        return _error("InvalidVpcEndpointId.NotFound", f"The VPC endpoint '{vpce_id}' does not exist", 400)
    add_rtbs = _parse_member_list(p, "AddRouteTableId")
    rm_rtbs = _parse_member_list(p, "RemoveRouteTableId")
    add_subnets = _parse_member_list(p, "AddSubnetId")
    rm_subnets = _parse_member_list(p, "RemoveSubnetId")
    if add_rtbs:
        ep["RouteTableIds"] = list(set(ep.get("RouteTableIds", []) + add_rtbs))
    if rm_rtbs:
        ep["RouteTableIds"] = [r for r in ep.get("RouteTableIds", []) if r not in rm_rtbs]
    if add_subnets:
        ep["SubnetIds"] = list(set(ep.get("SubnetIds", []) + add_subnets))
    if rm_subnets:
        ep["SubnetIds"] = [s for s in ep.get("SubnetIds", []) if s not in rm_subnets]
    add_sgs = _parse_member_list(p, "AddSecurityGroupId")
    rm_sgs = _parse_member_list(p, "RemoveSecurityGroupId")
    groups = [g for g in ep.get("GroupIds", []) if g not in rm_sgs]
    ep["GroupIds"] = groups + [g for g in add_sgs if g not in groups]
    if _p(p, "ResetPolicy").lower() == "true":
        ep.pop("PolicyDocument", None)
    _apply_vpce_options(ep, p)
    return _xml(200, "ModifyVpcEndpointResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# DescribePrefixLists
# ---------------------------------------------------------------------------

# Regex to detect AWS managed prefix list names.
# Matches: com.amazonaws.<region>.<service> or com.amazonaws.global.<service>
# Optional ipv6 segment: com.amazonaws.<region>.ipv6.<service>
_AWS_PREFIX_NAME_RE = re.compile(r"^com\.amazonaws\.([\w-]+)\.(ipv6\.)?([\w.-]+)$")

# Fixed CIDR prefix lengths for AWS managed prefix lists.
_AWS_PL_IPV4_PREFIX_LEN = 24
_AWS_PL_IPV6_PREFIX_LEN = 56

# Well-known AWS managed prefix list suffixes (single source of truth).
# Used for enumeration in DescribeManagedPrefixLists and reverse ID lookup.
_AWS_PL_REGIONAL_SUFFIXES = [
    "s3", "dynamodb", "s3express", "vpc-lattice",
    "route53-healthchecks", "ec2-instance-connect",
    "ipv6.s3", "ipv6.dynamodb", "ipv6.s3express",
    "ipv6.vpc-lattice", "ipv6.route53-healthchecks",
    "ipv6.ec2-instance-connect",
]

_AWS_PL_GLOBAL_SUFFIXES = [
    "cloudfront.origin-facing", "groundstation",
    "ipv6.cloudfront.origin-facing",
]


def _aws_pl_id_from_name(prefix_name: str) -> str:
    """Deterministic prefix-list ID derived from the name hash."""
    h = hashlib.sha256(prefix_name.encode()).hexdigest()
    return f"pl-{h[:17]}"


def _aws_prefix_list_to_cidr(prefix_name: str, ipv6: bool = False) -> str:
    """Deterministic mock: hash AWS managed prefix list name into a single CIDR.

    IPv4: Forces result into 100.64.0.0/10 (CGNAT space) to avoid collision with real private ranges.
    IPv6: Generates a deterministic /56 in the 64:ff9b:1::/48 space.
    """
    h = hashlib.sha256(prefix_name.encode()).digest()

    if ipv6:
        prefix_len = _AWS_PL_IPV6_PREFIX_LEN
        # 64:ff9b:1::/48 space
        base_bytes = bytes([0x00, 0x64, 0xff, 0x9b, 0x00, 0x01]) + b"\x00" * 10
        base_int = int.from_bytes(base_bytes, "big")
        usable_bits = prefix_len - 48
        hash_int = int.from_bytes(h[:8], "big")
        subnet_id = (hash_int >> (64 - usable_bits)) & ((1 << usable_bits) - 1)
        network = base_int | (subnet_id << (128 - prefix_len))
        groups = [format((network >> (112 - 16 * i)) & 0xFFFF, "x") for i in range(8)]
        return f"{':'.join(groups)}/{prefix_len}"

    # IPv4 — 100.64.0.0/10 = 0x64400000
    prefix_len = _AWS_PL_IPV4_PREFIX_LEN
    base = 0x64400000
    usable_bits = prefix_len - 10
    hash_int = int.from_bytes(h[:4], "big")
    subnet_id = (hash_int >> (32 - usable_bits)) & ((1 << usable_bits) - 1)
    network = base | (subnet_id << (32 - prefix_len))
    octets = [(network >> (8 * i)) & 0xFF for i in range(3, -1, -1)]
    return f"{'.'.join(map(str, octets))}/{prefix_len}"


def _is_aws_managed_prefix_name(name: str) -> bool:
    """Return True if the name matches the AWS managed prefix list pattern."""
    return bool(_AWS_PREFIX_NAME_RE.match(name))


def _is_aws_managed_prefix_id(pl_id: str) -> bool:
    """Return True if the prefix-list ID belongs to an AWS managed prefix list."""
    # AWS managed IDs are generated deterministically; check against known names
    # by looking up in the resolve cache or checking the ID format.
    # We use a fast path: if it's not in user-created lists, try to resolve it.
    return pl_id not in _prefix_lists and _resolve_aws_pl_by_id(pl_id) is not None


def _resolve_aws_pl(name: str) -> dict | None:
    """Build an AWS managed prefix list record from a name if it matches the pattern."""
    m = _AWS_PREFIX_NAME_RE.match(name)
    if not m:
        return None
    is_ipv6 = m.group(2) is not None
    return {
        "PrefixListId": _aws_pl_id_from_name(name),
        "PrefixListName": name,
        "Cidr": _aws_prefix_list_to_cidr(name, ipv6=is_ipv6),
        "AddressFamily": "IPv6" if is_ipv6 else "IPv4",
        "MaxEntries": 20,
        "OwnerId": "AWS",
    }


def _resolve_aws_pl_by_id(pl_id: str) -> dict | None:
    """Reverse-lookup: given a prefix-list ID, find the matching AWS managed PL.

    Since IDs are derived from names, we check against the well-known service names
    for the current region and global scope.
    """
    region = get_region()
    for suffix in _AWS_PL_REGIONAL_SUFFIXES:
        name = f"com.amazonaws.{region}.{suffix}"
        if _aws_pl_id_from_name(name) == pl_id:
            return _resolve_aws_pl(name)
    for suffix in _AWS_PL_GLOBAL_SUFFIXES:
        name = f"com.amazonaws.global.{suffix}"
        if _aws_pl_id_from_name(name) == pl_id:
            return _resolve_aws_pl(name)
    return None


def _get_aws_managed_prefix_lists() -> list[dict]:
    """Return the set of well-known AWS managed prefix lists for the current region."""
    region = get_region()
    result = []
    for suffix in _AWS_PL_REGIONAL_SUFFIXES:
        name = f"com.amazonaws.{region}.{suffix}"
        pl = _resolve_aws_pl(name)
        if pl:
            result.append(pl)
    for suffix in _AWS_PL_GLOBAL_SUFFIXES:
        name = f"com.amazonaws.global.{suffix}"
        pl = _resolve_aws_pl(name)
        if pl:
            result.append(pl)
    return result


def _describe_prefix_lists(p):
    filter_ids = _parse_member_list(p, "PrefixListId")
    filters = _parse_filters(p)
    items = []
    # Built-in AWS service prefix lists
    for aws_pl in _get_aws_managed_prefix_lists():
        pl_id = aws_pl["PrefixListId"]
        name = aws_pl["PrefixListName"]
        cidr = aws_pl["Cidr"]
        if filter_ids and pl_id not in filter_ids:
            continue
        if filters.get("prefix-list-name") and name not in filters["prefix-list-name"]:
            continue
        if filters.get("prefix-list-id") and pl_id not in filters["prefix-list-id"]:
            continue
        items.append(f"""<item>
            <prefixListId>{_esc(str(pl_id))}</prefixListId>
            <prefixListName>{_esc(str(name))}</prefixListName>
            <cidrSet><item>{_esc(str(cidr))}</item></cidrSet>
        </item>""")
    # User-created managed prefix lists
    for pl in _prefix_lists.values():
        if filter_ids and pl["PrefixListId"] not in filter_ids:
            continue
        if not _resource_matches_tag_filters(pl["PrefixListId"], filters):
            continue
        if filters.get("prefix-list-name") and pl.get("PrefixListName", "") not in filters["prefix-list-name"]:
            continue
        entries = "".join(f"<item>{_esc(str(e['Cidr']))}</item>" for e in pl.get("Entries", []))
        items.append(f"""<item>
            <prefixListId>{_esc(str(pl['PrefixListId']))}</prefixListId>
            <prefixListName>{_esc(str(pl.get('PrefixListName','')))}</prefixListName>
            <cidrSet>{entries}</cidrSet>
        </item>""")
    items, next_xml = _page(p, items)
    return _xml(200, "DescribePrefixListsResponse", f"<prefixListSet>{''.join(items)}</prefixListSet>{next_xml}")


# ---------------------------------------------------------------------------
# Managed Prefix Lists
# ---------------------------------------------------------------------------

def _create_managed_prefix_list(p):
    name = _p(p, "PrefixListName") or ""
    # Reject creation of prefix lists that collide with AWS managed names
    if _is_aws_managed_prefix_name(name):
        return _error("UnsupportedOperation", "The action is not supported for an AWS-managed prefix list.", 400)
    max_entries = int(_p(p, "MaxEntries") or "10")
    af = _p(p, "AddressFamily") or "IPv4"
    pl_id = "pl-" + "".join(random.choices(string.hexdigits[:16], k=17))
    entries = []
    i = 1
    while _p(p, f"Entry.{i}.Cidr"):
        entries.append({"Cidr": _p(p, f"Entry.{i}.Cidr"), "Description": _p(p, f"Entry.{i}.Description")})
        i += 1
    tags = _parse_tags(p)
    _prefix_lists[pl_id] = {
        "PrefixListId": pl_id, "PrefixListName": name, "State": "create-complete",
        "AddressFamily": af, "MaxEntries": max_entries, "Version": 1,
        "Entries": entries, "Tags": tags, "OwnerId": get_account_id(),
        "PrefixListArn": f"arn:aws:ec2:{get_region()}:{get_account_id()}:prefix-list/{pl_id}",
    }
    if tags:
        _tags[pl_id] = tags
    _parse_tag_specs(p, "prefix-list", pl_id)
    return _xml(200, "CreateManagedPrefixListResponse", _prefix_list_xml(_prefix_lists[pl_id], tag="prefixList"))


def _describe_managed_prefix_lists(p):
    filter_ids = _parse_member_list(p, "PrefixListId")
    filters = _parse_filters(p)
    items = []
    # AWS managed prefix lists
    for aws_pl in _get_aws_managed_prefix_lists():
        pl_id = aws_pl["PrefixListId"]
        name = aws_pl["PrefixListName"]
        if filter_ids and pl_id not in filter_ids:
            continue
        if filters.get("prefix-list-name") and name not in filters["prefix-list-name"]:
            continue
        if filters.get("prefix-list-id") and pl_id not in filters["prefix-list-id"]:
            continue
        if filters.get("owner-id") and "AWS" not in filters["owner-id"]:
            continue
        # AWS-managed lists carry no tags, so any tag filter excludes them.
        if not _resource_matches_tag_filters(pl_id, filters):
            continue
        items.append(f"""<item>
        <prefixListId>{_esc(str(pl_id))}</prefixListId>
        <prefixListName>{_esc(str(name))}</prefixListName>
        <state>create-complete</state>
        <addressFamily>{_esc(str(aws_pl['AddressFamily']))}</addressFamily>
        <maxEntries>{_esc(str(aws_pl['MaxEntries']))}</maxEntries>
        <version>1</version>
        <prefixListArn>arn:aws:ec2:{get_region()}:aws:prefix-list/{pl_id}</prefixListArn>
        <ownerId>AWS</ownerId>
        <tagSet/>
    </item>""")
    # User-created managed prefix lists
    for pl in _prefix_lists.values():
        if filter_ids and pl["PrefixListId"] not in filter_ids:
            continue
        if not _resource_matches_tag_filters(pl["PrefixListId"], filters):
            continue
        if filters.get("prefix-list-name") and pl.get("PrefixListName", "") not in filters["prefix-list-name"]:
            continue
        if filters.get("owner-id") and pl.get("OwnerId", get_account_id()) not in filters["owner-id"]:
            continue
        items.append(_prefix_list_xml(pl))
    items, next_xml = _page(p, items, (1, 100))
    return _xml(200, "DescribeManagedPrefixListsResponse", f"<prefixListSet>{''.join(items)}</prefixListSet>{next_xml}")


def _get_managed_prefix_list_entries(p):
    pl_id = _p(p, "PrefixListId")
    # Check AWS managed prefix lists first
    aws_pl = _resolve_aws_pl_by_id(pl_id)
    if aws_pl:
        cidr = aws_pl["Cidr"]
        name = aws_pl["PrefixListName"]
        entries = f"""<item>
        <cidr>{_esc(str(cidr))}</cidr>
        <description>{_esc(str(name))}</description>
    </item>"""
        return _xml(200, "GetManagedPrefixListEntriesResponse", f"<entrySet>{entries}</entrySet>")
    # User-created managed prefix lists
    pl = _prefix_lists.get(pl_id)
    if not pl:
        return _error("InvalidPrefixListID.NotFound", f"Prefix list '{pl_id}' not found", 400)
    page, next_xml = _page(p, pl.get("Entries", []), (1, 100))
    entries = "".join(f"""<item>
        <cidr>{_esc(str(e['Cidr']))}</cidr>
        <description>{_esc(str(e.get('Description','')))}</description>
    </item>""" for e in page)
    return _xml(200, "GetManagedPrefixListEntriesResponse", f"<entrySet>{entries}</entrySet>{next_xml}")


def _modify_managed_prefix_list(p):
    pl_id = _p(p, "PrefixListId")
    # Reject modifications to AWS managed prefix lists
    if _is_aws_managed_prefix_id(pl_id):
        return _error("UnsupportedOperation", "The action is not supported for an AWS-managed prefix list.", 400)
    pl = _prefix_lists.get(pl_id)
    if not pl:
        return _error("InvalidPrefixListID.NotFound", f"Prefix list '{pl_id}' not found", 400)
    name = _p(p, "PrefixListName")
    if name:
        pl["PrefixListName"] = name
    max_e = _p(p, "MaxEntries")
    if max_e:
        pl["MaxEntries"] = int(max_e)
    # Add entries
    i = 1
    while _p(p, f"AddEntry.{i}.Cidr"):
        pl["Entries"].append({"Cidr": _p(p, f"AddEntry.{i}.Cidr"), "Description": _p(p, f"AddEntry.{i}.Description")})
        i += 1
    # Remove entries
    i = 1
    rm_cidrs = set()
    while _p(p, f"RemoveEntry.{i}.Cidr"):
        rm_cidrs.add(_p(p, f"RemoveEntry.{i}.Cidr"))
        i += 1
    if rm_cidrs:
        pl["Entries"] = [e for e in pl["Entries"] if e["Cidr"] not in rm_cidrs]
    pl["Version"] = pl.get("Version", 1) + 1
    pl["State"] = "modify-complete"
    return _xml(200, "ModifyManagedPrefixListResponse", _prefix_list_xml(pl, tag="prefixList"))


def _delete_managed_prefix_list(p):
    pl_id = _p(p, "PrefixListId")
    # Reject deletion of AWS managed prefix lists
    if _is_aws_managed_prefix_id(pl_id):
        return _error("UnsupportedOperation", "The action is not supported for an AWS-managed prefix list.", 400)
    if pl_id not in _prefix_lists:
        return _error("InvalidPrefixListID.NotFound", f"Prefix list '{pl_id}' not found", 400)
    pl = _prefix_lists.pop(pl_id)
    pl["State"] = "delete-complete"
    return _xml(200, "DeleteManagedPrefixListResponse", _prefix_list_xml(pl, tag="prefixList"))


def _prefix_list_xml(pl, tag="item"):
    return f"""<{tag}>
        <prefixListId>{_esc(str(pl['PrefixListId']))}</prefixListId>
        <prefixListName>{_esc(str(pl.get('PrefixListName','')))}</prefixListName>
        <state>{_esc(str(pl.get('State','create-complete')))}</state>
        <addressFamily>{_esc(str(pl.get('AddressFamily','IPv4')))}</addressFamily>
        <maxEntries>{_esc(str(pl.get('MaxEntries',10)))}</maxEntries>
        <version>{_esc(str(pl.get('Version',1)))}</version>
        <prefixListArn>{_esc(str(pl.get('PrefixListArn','')))}</prefixListArn>
        <ownerId>{_esc(str(pl.get('OwnerId', get_account_id())))}</ownerId>
        {_tag_set_xml(pl['PrefixListId'])}
    </{tag}>"""


# ---------------------------------------------------------------------------
# VPN Gateways
# ---------------------------------------------------------------------------

def _create_vpn_gateway(p):
    gw_type = _p(p, "Type") or "ipsec.1"
    az = _p(p, "AvailabilityZone") or ""
    asn = _p(p, "AmazonSideAsn") or "64512"
    vgw_id = "vgw-" + "".join(random.choices(string.hexdigits[:16], k=17))
    tags = _parse_tags(p)
    _vpn_gateways[vgw_id] = {
        "VpnGatewayId": vgw_id, "Type": gw_type, "State": "available",
        "AvailabilityZone": az, "AmazonSideAsn": asn,
        "Attachments": [], "Tags": tags, "OwnerId": get_account_id(),
    }
    if tags:
        _tags[vgw_id] = tags
    _parse_tag_specs(p, "vpn-gateway", vgw_id)
    return _xml(200, "CreateVpnGatewayResponse", _vgw_xml(_vpn_gateways[vgw_id], tag="vpnGateway"))


def _describe_vpn_gateways(p):
    filter_ids = _parse_member_list(p, "VpnGatewayId")
    filters = _parse_filters(p)
    items = ""
    for vgw in _vpn_gateways.values():
        if filter_ids and vgw["VpnGatewayId"] not in filter_ids:
            continue
        if not _resource_matches_tag_filters(vgw["VpnGatewayId"], filters):
            continue
        if filters.get("attachment.vpc-id"):
            vpc_ids = [a["VpcId"] for a in vgw.get("Attachments", [])]
            if not any(v in vpc_ids for v in filters["attachment.vpc-id"]):
                continue
        items += _vgw_xml(vgw)
    return _xml(200, "DescribeVpnGatewaysResponse", f"<vpnGatewaySet>{items}</vpnGatewaySet>")


def _attach_vpn_gateway(p):
    vgw_id = _p(p, "VpnGatewayId")
    vpc_id = _p(p, "VpcId")
    vgw = _vpn_gateways.get(vgw_id)
    if not vgw:
        return _error("InvalidVpnGatewayID.NotFound", f"VPN gateway '{vgw_id}' not found", 400)
    vgw["Attachments"] = [{"VpcId": vpc_id, "State": "attached"}]
    return _xml(200, "AttachVpnGatewayResponse",
                f"<attachment><vpcId>{_esc(str(vpc_id))}</vpcId><state>attached</state></attachment>")


def _detach_vpn_gateway(p):
    vgw_id = _p(p, "VpnGatewayId")
    vgw = _vpn_gateways.get(vgw_id)
    if not vgw:
        return _error("InvalidVpnGatewayID.NotFound", f"VPN gateway '{vgw_id}' not found", 400)
    vgw["Attachments"] = []
    vgw["State"] = "detached"
    return _xml(200, "DetachVpnGatewayResponse", "<return>true</return>")


def _delete_vpn_gateway(p):
    vgw_id = _p(p, "VpnGatewayId")
    if vgw_id not in _vpn_gateways:
        return _error("InvalidVpnGatewayID.NotFound", f"VPN gateway '{vgw_id}' not found", 400)
    del _vpn_gateways[vgw_id]
    return _xml(200, "DeleteVpnGatewayResponse", "<return>true</return>")


def _vgw_xml(vgw, tag="item"):
    attachments = "".join(
        f"<item><vpcId>{_esc(str(a['VpcId']))}</vpcId><state>{_esc(str(a['State']))}</state></item>"
        for a in vgw.get("Attachments", [])
    )
    return f"""<{tag}>
        <vpnGatewayId>{_esc(str(vgw['VpnGatewayId']))}</vpnGatewayId>
        <state>{_esc(str(vgw['State']))}</state>
        <type>{_esc(str(vgw['Type']))}</type>
        <availabilityZone>{_esc(str(vgw.get('AvailabilityZone','')))}</availabilityZone>
        <amazonSideAsn>{_esc(str(vgw.get('AmazonSideAsn','64512')))}</amazonSideAsn>
        <attachments>{attachments}</attachments>
        {_tag_set_xml(vgw['VpnGatewayId'])}
    </{tag}>"""


# ---------------------------------------------------------------------------
# VPN Gateway Route Propagation
# ---------------------------------------------------------------------------

def _enable_vgw_route_propagation(p):
    rtb_id = _p(p, "RouteTableId")
    vgw_id = _p(p, "GatewayId")
    rtb = _route_tables.get(rtb_id)
    if not rtb:
        return _error("InvalidRouteTableID.NotFound", f"Route table '{rtb_id}' not found", 400)
    propagating = rtb.setdefault("PropagatingVgws", [])
    if vgw_id not in propagating:
        propagating.append(vgw_id)
    return _xml(200, "EnableVgwRoutePropagationResponse", "<return>true</return>")


def _disable_vgw_route_propagation(p):
    rtb_id = _p(p, "RouteTableId")
    vgw_id = _p(p, "GatewayId")
    rtb = _route_tables.get(rtb_id)
    if not rtb:
        return _error("InvalidRouteTableID.NotFound", f"Route table '{rtb_id}' not found", 400)
    propagating = rtb.get("PropagatingVgws", [])
    if vgw_id in propagating:
        propagating.remove(vgw_id)
    return _xml(200, "DisableVgwRoutePropagationResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# Customer Gateways
# ---------------------------------------------------------------------------

def _create_customer_gateway(p):
    bgp_asn = _p(p, "BgpAsn") or "65000"
    ip_address = _p(p, "IpAddress") or _p(p, "PublicIp") or ""
    gw_type = _p(p, "Type") or "ipsec.1"
    cgw_id = "cgw-" + "".join(random.choices(string.hexdigits[:16], k=17))
    tags = _parse_tags(p)
    _customer_gateways[cgw_id] = {
        "CustomerGatewayId": cgw_id, "BgpAsn": bgp_asn, "IpAddress": ip_address,
        "Type": gw_type, "State": "available", "Tags": tags, "OwnerId": get_account_id(),
    }
    for member in ("DeviceName", "CertificateArn", "BgpAsnExtended"):
        if _p(p, member):
            _customer_gateways[cgw_id][member] = _p(p, member)
    if tags:
        _tags[cgw_id] = tags
    _parse_tag_specs(p, "customer-gateway", cgw_id)
    return _xml(200, "CreateCustomerGatewayResponse", _cgw_xml(_customer_gateways[cgw_id], tag="customerGateway"))


def _describe_customer_gateways(p):
    filter_ids = _parse_member_list(p, "CustomerGatewayId")
    items = ""
    for cgw in _customer_gateways.values():
        if filter_ids and cgw["CustomerGatewayId"] not in filter_ids:
            continue
        items += _cgw_xml(cgw)
    return _xml(200, "DescribeCustomerGatewaysResponse", f"<customerGatewaySet>{items}</customerGatewaySet>")


def _delete_customer_gateway(p):
    cgw_id = _p(p, "CustomerGatewayId")
    if cgw_id not in _customer_gateways:
        return _error("InvalidCustomerGatewayID.NotFound", f"Customer gateway '{cgw_id}' not found", 400)
    del _customer_gateways[cgw_id]
    return _xml(200, "DeleteCustomerGatewayResponse", "<return>true</return>")


def _cgw_xml(cgw, tag="item"):
    return f"""<{tag}>
        <customerGatewayId>{_esc(str(cgw['CustomerGatewayId']))}</customerGatewayId>
        <bgpAsn>{_esc(str(cgw['BgpAsn']))}</bgpAsn>
        <ipAddress>{_esc(str(cgw['IpAddress']))}</ipAddress>
        <type>{_esc(str(cgw['Type']))}</type>
        <state>{_esc(str(cgw['State']))}</state>
        {"".join(f"<{m[0].lower() + m[1:]}>{_esc(cgw[m])}</{m[0].lower() + m[1:]}>"
                 for m in ("CertificateArn", "DeviceName", "BgpAsnExtended") if cgw.get(m))}
        {_tag_set_xml(cgw['CustomerGatewayId'])}
    </{tag}>"""


# ---------------------------------------------------------------------------
# VPN Connections
# ---------------------------------------------------------------------------

def _create_vpn_connection(p):
    conn_type = _p(p, "Type") or "ipsec.1"
    cgw_id = _p(p, "CustomerGatewayId")
    vgw_id = _p(p, "VpnGatewayId") or ""
    tgw_id = _p(p, "TransitGatewayId") or ""
    static_only = _p(p, "Options.StaticRoutesOnly") or "false"
    tags = _parse_tags(p)
    vpn_id = "vpn-" + "".join(random.choices(string.hexdigits[:16], k=17))
    _vpn_connections[vpn_id] = {
        "VpnConnectionId": vpn_id, "State": "available", "Type": conn_type,
        "CustomerGatewayId": cgw_id, "VpnGatewayId": vgw_id,
        "TransitGatewayId": tgw_id, "Category": "VPN",
        "Options": {**_parse_struct(p, "Options", _VPN_OPTION_MEMBERS),
                    "StaticRoutesOnly": static_only.lower() == "true"},
        "Routes": [], "Tags": tags, "OwnerId": get_account_id(),
    }
    tunnels = []
    i = 1
    while any(k.startswith(f"Options.TunnelOptions.{i}.") for k in p):
        tunnel = _parse_struct(p, f"Options.TunnelOptions.{i}", _VPN_TUNNEL_WIRE_MEMBERS)
        for wire, member in (("DPDTimeoutSeconds", "DpdTimeoutSeconds"), ("DPDTimeoutAction", "DpdTimeoutAction")):
            if wire in tunnel:
                tunnel[member] = tunnel.pop(wire)
        for member, wire, _tag, kind in _VPN_TUNNEL_LISTS:
            values, j = [], 1
            while _p(p, f"Options.TunnelOptions.{i}.{wire}.{j}.Value"):
                values.append({"Value": kind(_p(p, f"Options.TunnelOptions.{i}.{wire}.{j}.Value"))})
                j += 1
            if values:
                tunnel[member] = values
        tunnels.append(tunnel)
        i += 1
    if tunnels:
        _vpn_connections[vpn_id]["Options"]["TunnelOptions"] = tunnels
    if tags:
        _tags[vpn_id] = tags
    _parse_tag_specs(p, "vpn-connection", vpn_id)
    return _xml(200, "CreateVpnConnectionResponse", _vpn_conn_xml(_vpn_connections[vpn_id], tag="vpnConnection"))


_VPN_OPTION_MEMBERS = (
    ("EnableAcceleration", "enableAcceleration", bool),
    ("LocalIpv4NetworkCidr", "localIpv4NetworkCidr", str),
    ("RemoteIpv4NetworkCidr", "remoteIpv4NetworkCidr", str),
    ("LocalIpv6NetworkCidr", "localIpv6NetworkCidr", str),
    ("RemoteIpv6NetworkCidr", "remoteIpv6NetworkCidr", str),
    ("OutsideIpAddressType", "outsideIpAddressType", str),
    ("TransportTransitGatewayAttachmentId", "transportTransitGatewayAttachmentId", str),
    ("TunnelInsideIpVersion", "tunnelInsideIpVersion", str),
    ("TunnelBandwidth", "tunnelBandwidth", str),
)
_VPN_TUNNEL_MEMBERS = (
    ("TunnelInsideCidr", "tunnelInsideCidr", str),
    ("TunnelInsideIpv6Cidr", "tunnelInsideIpv6Cidr", str),
    ("PreSharedKey", "preSharedKey", str),
    ("Phase1LifetimeSeconds", "phase1LifetimeSeconds", int),
    ("Phase2LifetimeSeconds", "phase2LifetimeSeconds", int),
    ("RekeyMarginTimeSeconds", "rekeyMarginTimeSeconds", int),
    ("RekeyFuzzPercentage", "rekeyFuzzPercentage", int),
    ("ReplayWindowSize", "replayWindowSize", int),
    ("DpdTimeoutSeconds", "dpdTimeoutSeconds", int),
    ("DpdTimeoutAction", "dpdTimeoutAction", str),
    ("StartupAction", "startupAction", str),
    ("LogOptions", "logOptions", (("CloudWatchLogOptions", "cloudWatchLogOptions", (
        ("LogEnabled", "logEnabled", bool),
        ("LogGroupArn", "logGroupArn", str),
        ("LogOutputFormat", "logOutputFormat", str),
        ("BgpLogEnabled", "bgpLogEnabled", bool),
        ("BgpLogGroupArn", "bgpLogGroupArn", str),
        ("BgpLogOutputFormat", "bgpLogOutputFormat", str),
    )),)),
    ("EnableTunnelLifecycleControl", "enableTunnelLifecycleControl", bool),
)
_VPN_TUNNEL_LISTS = (
    ("Phase1EncryptionAlgorithms", "Phase1EncryptionAlgorithm", "phase1EncryptionAlgorithmSet", str),
    ("Phase2EncryptionAlgorithms", "Phase2EncryptionAlgorithm", "phase2EncryptionAlgorithmSet", str),
    ("Phase1IntegrityAlgorithms", "Phase1IntegrityAlgorithm", "phase1IntegrityAlgorithmSet", str),
    ("Phase2IntegrityAlgorithms", "Phase2IntegrityAlgorithm", "phase2IntegrityAlgorithmSet", str),
    ("Phase1DHGroupNumbers", "Phase1DHGroupNumber", "phase1DHGroupNumberSet", int),
    ("Phase2DHGroupNumbers", "Phase2DHGroupNumber", "phase2DHGroupNumberSet", int),
    ("IkeVersions", "IKEVersion", "ikeVersionSet", str),
)
_VPN_TUNNEL_WIRE_MEMBERS = tuple(
    (("DPDTimeoutSeconds" if n == "DpdTimeoutSeconds" else "DPDTimeoutAction" if n == "DpdTimeoutAction" else n), t, k)
    for n, t, k in _VPN_TUNNEL_MEMBERS)


def _vpn_tunnel_lists_xml(tunnel):
    return "".join(
        f"<{tag}>" + "".join(f"<item><value>{_esc(str(v['Value']))}</value></item>" for v in tunnel[member]) + f"</{tag}>"
        for member, _wire, tag, _kind in _VPN_TUNNEL_LISTS if tunnel.get(member))


def _vpn_conn_xml(vpn, tag="item"):
    routes = "".join(
        f"<item><destinationCidrBlock>{_esc(str(r['DestinationCidrBlock']))}</destinationCidrBlock><state>{_esc(str(r['State']))}</state></item>"
        for r in vpn.get("Routes", [])
    )
    return f"""<{tag}>
        <vpnConnectionId>{_esc(str(vpn['VpnConnectionId']))}</vpnConnectionId>
        <state>{_esc(str(vpn['State']))}</state>
        <type>{_esc(str(vpn['Type']))}</type>
        <customerGatewayId>{_esc(str(vpn['CustomerGatewayId']))}</customerGatewayId>
        <vpnGatewayId>{_esc(str(vpn['VpnGatewayId']))}</vpnGatewayId>
        <transitGatewayId>{_esc(str(vpn['TransitGatewayId']))}</transitGatewayId>
        <category>{_esc(str(vpn['Category']))}</category>
        <options><staticRoutesOnly>{'true' if vpn['Options']['StaticRoutesOnly'] else 'false'}</staticRoutesOnly>{_struct_xml(vpn['Options'], _VPN_OPTION_MEMBERS)}{
            "<tunnelOptionSet>" + "".join(f"<item>{_struct_xml(t, _VPN_TUNNEL_MEMBERS)}{_vpn_tunnel_lists_xml(t)}</item>"
                                          for t in vpn['Options']['TunnelOptions']) + "</tunnelOptionSet>"
            if vpn['Options'].get('TunnelOptions') else ""}</options>
        <routes>{routes}</routes>
        {_tag_set_xml(vpn['VpnConnectionId'])}
    </{tag}>"""


def _describe_vpn_connections(p):
    filter_ids = _parse_member_list(p, "VpnConnectionId")
    items = ""
    for vpn in _vpn_connections.values():
        if filter_ids and vpn["VpnConnectionId"] not in filter_ids:
            continue
        items += _vpn_conn_xml(vpn)
    return _xml(200, "DescribeVpnConnectionsResponse", f"<vpnConnectionSet>{items}</vpnConnectionSet>")


def _delete_vpn_connection(p):
    vpn_id = _p(p, "VpnConnectionId")
    if vpn_id not in _vpn_connections:
        return _error("InvalidVpnConnectionID.NotFound", f"VPN connection '{vpn_id}' not found", 400)
    _vpn_connections[vpn_id]["State"] = "deleted"
    del _vpn_connections[vpn_id]
    return _xml(200, "DeleteVpnConnectionResponse", "<return>true</return>")


def _create_vpn_connection_route(p):
    vpn_id = _p(p, "VpnConnectionId")
    cidr = _p(p, "DestinationCidrBlock")
    if vpn_id not in _vpn_connections:
        return _error("InvalidVpnConnectionID.NotFound", f"VPN connection '{vpn_id}' not found", 400)
    routes = _vpn_connections[vpn_id]["Routes"]
    if not any(r["DestinationCidrBlock"] == cidr for r in routes):
        routes.append({"DestinationCidrBlock": cidr, "State": "available"})
    return _xml(200, "CreateVpnConnectionRouteResponse", "<return>true</return>")


def _delete_vpn_connection_route(p):
    vpn_id = _p(p, "VpnConnectionId")
    cidr = _p(p, "DestinationCidrBlock")
    if vpn_id not in _vpn_connections:
        return _error("InvalidVpnConnectionID.NotFound", f"VPN connection '{vpn_id}' not found", 400)
    _vpn_connections[vpn_id]["Routes"] = [r for r in _vpn_connections[vpn_id]["Routes"] if r["DestinationCidrBlock"] != cidr]
    return _xml(200, "DeleteVpnConnectionRouteResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# Reset
# ---------------------------------------------------------------------------

def reset():
    _vm_sweep_containers()
    global _docker_in_use
    _docker_in_use = False
    _clear_state()
    _init_defaults()


# ---------------------------------------------------------------------------
# Action map
# ---------------------------------------------------------------------------

def _describe_instance_attribute(p):
    instance_id = _p(p, "InstanceId")
    attribute = _p(p, "Attribute")
    inst = _instances.get(instance_id)
    if not inst:
        return _error("InvalidInstanceID.NotFound",
                      f"The instance ID '{instance_id}' does not exist", 400)

    def _bool(value):
        return "true" if value else "false"

    if attribute == "instanceInitiatedShutdownBehavior":
        value_xml = ("<instanceInitiatedShutdownBehavior><value>"
                     f"{_esc(inst.get('InstanceInitiatedShutdownBehavior', 'stop'))}"
                     "</value></instanceInitiatedShutdownBehavior>")
    elif attribute == "disableApiTermination":
        value_xml = f"<disableApiTermination><value>{_bool(inst.get('DisableApiTermination'))}</value></disableApiTermination>"
    elif attribute == "disableApiStop":
        value_xml = f"<disableApiStop><value>{_bool(inst.get('DisableApiStop'))}</value></disableApiStop>"
    elif attribute == "enclaveOptions":
        value_xml = f"<enclaveOptions><enabled>{_bool((inst.get('EnclaveOptions') or {}).get('Enabled'))}</enabled></enclaveOptions>"
    elif attribute == "instanceType":
        value_xml = f"<instanceType><value>{_esc(str(inst.get('InstanceType', 't2.micro')))}</value></instanceType>"
    elif attribute == "userData":
        value_xml = (f"<userData><value>{_esc(inst['UserData'])}</value></userData>"
                     if inst.get("UserData") else "<userData/>")
    elif attribute == "rootDeviceName":
        value_xml = f"<rootDeviceName><value>{_esc(str(inst.get('RootDeviceName', '/dev/xvda')))}</value></rootDeviceName>"
    elif attribute == "blockDeviceMapping":
        value_xml = f"<blockDeviceMapping>{_inst_bdm_xml(inst)}</blockDeviceMapping>"
    elif attribute == "sourceDestCheck":
        value_xml = f"<sourceDestCheck><value>{_bool(inst.get('SourceDestCheck', True))}</value></sourceDestCheck>"
    elif attribute == "groupSet":
        sgs = "".join(
            f"<item><groupId>{_esc(str(sg['GroupId']))}</groupId><groupName>{_esc(str(sg['GroupName']))}</groupName></item>"
            for sg in inst.get("SecurityGroups", [])
        )
        value_xml = f"<groupSet>{sgs}</groupSet>"
    elif attribute == "ebsOptimized":
        value_xml = f"<ebsOptimized><value>{_bool(inst.get('EbsOptimized'))}</value></ebsOptimized>"
    elif attribute == "enaSupport":
        value_xml = "<enaSupport><value>true</value></enaSupport>"
    elif attribute == "sriovNetSupport":
        value_xml = "<sriovNetSupport><value>simple</value></sriovNetSupport>"
    else:
        value_xml = f"<{attribute}/>"

    return _xml(200, "DescribeInstanceAttributeResponse",
                f"<instanceId>{_esc(str(instance_id))}</instanceId>{value_xml}")


def _describe_instance_types(p):
    # Collect requested types
    requested = _parse_member_list(p, "InstanceType")
    # Common types Terraform provider v6+ queries
    all_types = requested or [
        "t2.micro", "t2.small", "t2.medium", "t2.large",
        "t3.micro", "t3.small", "t3.medium", "t3.large",
        "m5.large", "m5.xlarge", "c5.large", "c5.xlarge",
    ]
    items = []
    for itype in all_types:
        family = itype.split(".")[0]
        vcpus = 2 if "micro" in itype else 4 if "small" in itype else 8
        mem_mib = 1024 if "micro" in itype else 2048 if "small" in itype else 4096
        items.append(f"""<item>
            <instanceType>{_esc(str(itype))}</instanceType>
            <currentGeneration>true</currentGeneration>
            <freeTierEligible>{'true' if itype == 't2.micro' else 'false'}</freeTierEligible>
            <supportedUsageClasses><item>on-demand</item><item>spot</item></supportedUsageClasses>
            <supportedRootDeviceTypes><item>ebs</item></supportedRootDeviceTypes>
            <supportedVirtualizationTypes><item>hvm</item></supportedVirtualizationTypes>
            <bareMetal>false</bareMetal>
            <hypervisor>xen</hypervisor>
            <processorInfo>
                <supportedArchitectures><item>x86_64</item></supportedArchitectures>
                <sustainedClockSpeedInGhz>2.5</sustainedClockSpeedInGhz>
            </processorInfo>
            <vCpuInfo>
                <defaultVCpus>{_esc(str(vcpus))}</defaultVCpus>
                <defaultCores>{_esc(str(vcpus))}</defaultCores>
                <defaultThreadsPerCore>1</defaultThreadsPerCore>
            </vCpuInfo>
            <memoryInfo><sizeInMiB>{_esc(str(mem_mib))}</sizeInMiB></memoryInfo>
            <instanceStorageSupported>false</instanceStorageSupported>
            <ebsInfo>
                <ebsOptimizedSupport>unsupported</ebsOptimizedSupport>
                <encryptionSupport>supported</encryptionSupport>
                <ebsOptimizedInfo>
                    <baselineBandwidthInMbps>256</baselineBandwidthInMbps>
                    <baselineThroughputInMBps>32.0</baselineThroughputInMBps>
                    <baselineIops>2000</baselineIops>
                    <maximumBandwidthInMbps>256</maximumBandwidthInMbps>
                    <maximumThroughputInMBps>32.0</maximumThroughputInMBps>
                    <maximumIops>2000</maximumIops>
                </ebsOptimizedInfo>
                <nvmeSupport>unsupported</nvmeSupport>
            </ebsInfo>
            <networkInfo>
                <networkPerformance>Low to Moderate</networkPerformance>
                <maximumNetworkInterfaces>2</maximumNetworkInterfaces>
                <maximumNetworkCards>1</maximumNetworkCards>
                <defaultNetworkCardIndex>0</defaultNetworkCardIndex>
                <networkCards><item>
                    <networkCardIndex>0</networkCardIndex>
                    <networkPerformance>Low to Moderate</networkPerformance>
                    <maximumNetworkInterfaces>2</maximumNetworkInterfaces>
                    <baselineBandwidthInGbps>0.1</baselineBandwidthInGbps>
                    <peakBandwidthInGbps>0.5</peakBandwidthInGbps>
                </item></networkCards>
                <ipv4AddressesPerInterface>2</ipv4AddressesPerInterface>
                <ipv6AddressesPerInterface>2</ipv6AddressesPerInterface>
                <ipv6Supported>true</ipv6Supported>
                <enaSupport>required</enaSupport>
                <efaSupported>false</efaSupported>
            </networkInfo>
            <placementGroupInfo>
                <supportedStrategies><item>partition</item><item>spread</item></supportedStrategies>
            </placementGroupInfo>
            <hibernationSupported>false</hibernationSupported>
            <burstablePerformanceSupported>{'true' if family in ('t2','t3','t4g') else 'false'}</burstablePerformanceSupported>
            <dedicatedHostsSupported>false</dedicatedHostsSupported>
            <autoRecoverySupported>true</autoRecoverySupported>
        </item>""")

    items, next_xml = _page(p, items, (5, 100))
    return _xml(200, "DescribeInstanceTypesResponse",
                f"<instanceTypeSet>{''.join(items)}</instanceTypeSet>{next_xml}")


def _describe_instance_credit_specifications(p):
    instance_ids = _parse_member_list(p, "InstanceId")
    ids, next_xml = (instance_ids, "") if instance_ids else _page(p, list(_instances.keys()), (5, 1000))
    items = "".join(
        f"<item><instanceId>{_esc(str(iid))}</instanceId><cpuCredits>"
        f"{_esc((_instances.get(iid, {}).get('CreditSpecification') or {}).get('CpuCredits', 'standard'))}"
        "</cpuCredits></item>"
        for iid in ids
    )
    return _xml(200, "DescribeInstanceCreditSpecificationsResponse",
                f"<instanceCreditSpecificationSet>{items}</instanceCreditSpecificationSet>{next_xml}")


def _modify_instance_maintenance_options(p):
    instance_id = _p(p, "InstanceId")
    inst = _instances.get(instance_id)
    if not inst:
        return _error("InvalidInstanceID.NotFound",
                      f"The instance ID '{instance_id}' does not exist", 400)
    options = inst.setdefault("MaintenanceOptions", {})
    for member in ("AutoRecovery", "RebootMigration"):
        if _p(p, member):
            options[member] = _p(p, member)
    options.setdefault("AutoRecovery", "default")
    body = f"<instanceId>{_esc(instance_id)}</instanceId>"
    for member, tag in (("AutoRecovery", "autoRecovery"), ("RebootMigration", "rebootMigration")):
        if options.get(member):
            body += f"<{tag}>{_esc(options[member])}</{tag}>"
    return _xml(200, "ModifyInstanceMaintenanceOptionsResponse", body)


def _describe_instance_topology(p):
    return _xml(200, "DescribeInstanceTopologyResponse", "<instanceSet/>")


def _describe_spot_instance_requests(p):
    return _xml(200, "DescribeSpotInstanceRequestsResponse", "<spotInstanceRequestSet/>")


def _describe_capacity_reservations(p):
    return _xml(200, "DescribeCapacityReservationsResponse", "<capacityReservationSet/>")


def _describe_addresses_attribute(p):
    alloc_id = _p(p, "AllocationId") or _parse_member_list(p, "AllocationId")
    alloc_ids = alloc_id if isinstance(alloc_id, list) else [alloc_id] if alloc_id else []
    alloc_ids, next_xml = _page(p, alloc_ids, (1, 1000))
    items = "".join(f"<item><allocationId>{_esc(str(aid))}</allocationId><ptrRecord></ptrRecord></item>" for aid in alloc_ids)
    return _xml(200, "DescribeAddressesAttributeResponse", f"<addressSet>{items}</addressSet>{next_xml}")


def _describe_security_group_rules(p):
    # Terraform's aws_vpc_security_group_ingress_rule refreshes by calling
    # DescribeSecurityGroupRules with SecurityGroupRuleIds and no group filter,
    # so honoring the rule-id filter is what stops the "Resource Not Found During
    # Refresh" in issue #1121. group-id / SecurityGroupId still scope the scan;
    # with neither filter, AWS returns every rule in the region.
    filters = _parse_filters(p)
    rule_id_filter = set(_parse_member_list(p, "SecurityGroupRuleId") or [])
    rule_id_filter.update(filters.get("security-group-rule-id", []))

    sg_ids = filters.get("group-id") or _parse_member_list(p, "SecurityGroupId") or []
    if sg_ids:
        groups = [(gid, _security_groups.get(gid)) for gid in sg_ids]
    else:
        groups = [(sg.get("GroupId"), sg) for sg in _security_groups.values()]

    tag_filters = {k[len("tag:"):]: set(v) for k, v in filters.items() if k.startswith("tag:")}
    tag_key_filter = set(filters.get("tag-key", []))

    items = []
    for sg_id, sg in groups:
        if not sg:
            continue
        for is_egress, key in ((False, "IpPermissions"), (True, "IpPermissionsEgress")):
            for rule in sg.get(key, []):
                rule_id = _sg_rule_id(sg_id, is_egress, rule)
                if rule_id_filter and rule_id not in rule_id_filter:
                    continue
                if tag_filters or tag_key_filter:
                    tmap = {t["Key"]: t.get("Value", "") for t in (_tags.get(rule_id) or [])}
                    if any(tmap.get(k) not in vals for k, vals in tag_filters.items()):
                        continue
                    if tag_key_filter and not (tag_key_filter & set(tmap)):
                        continue
                items.append(_sg_rule_xml(sg_id, rule, is_egress=is_egress))
    items, next_xml = _page(p, items, (5, 1000))
    return _xml(200, "DescribeSecurityGroupRulesResponse", f"<securityGroupRuleSet>{''.join(items)}</securityGroupRuleSet>{next_xml}")


def _modify_security_group_rules(p):
    sg_id = _p(p, "GroupId")
    sg = _security_groups.get(sg_id)
    if not sg:
        return _error("InvalidGroup.NotFound", f"Security group {sg_id} not found", 400)

    updates = []
    i = 1
    while True:
        prefix = ""
        rule_id = _p(p, f"SecurityGroupRule.{i}.SecurityGroupRuleId")
        if rule_id:
            prefix = "SecurityGroupRule"
        else:
            rule_id = _p(p, f"SecurityGroupRules.{i}.SecurityGroupRuleId")
            if rule_id:
                prefix = "SecurityGroupRules"
        if not rule_id:
            break

        base = f"{prefix}.{i}.SecurityGroupRule"
        updates.append({
            "rule_id": rule_id,
            "description": _p(p, f"{base}.Description", None),
            "ip_protocol": _p(p, f"{base}.IpProtocol", None),
            "from_port": _p(p, f"{base}.FromPort", None),
            "to_port": _p(p, f"{base}.ToPort", None),
            "cidr_ipv4": _p(p, f"{base}.CidrIpv4", None),
            "cidr_ipv6": _p(p, f"{base}.CidrIpv6", None),
            "prefix_list_id": _p(p, f"{base}.PrefixListId", None),
            "referenced_group_id": _p(p, f"{base}.ReferencedGroupId", None),
        })
        i += 1

    if not updates:
        return _error("MissingParameter", "SecurityGroupRule is required", 400)

    for update in updates:
        rule_id = update["rule_id"]
        found = False
        for is_egress, key in ((False, "IpPermissions"), (True, "IpPermissionsEgress")):
            for rule in sg.get(key, []):
                if _sg_rule_id(sg_id, is_egress, rule) != rule_id:
                    continue

                found = True
                rule["SecurityGroupRuleId"] = rule_id

                if update["ip_protocol"] is not None:
                    rule["IpProtocol"] = update["ip_protocol"]
                if update["from_port"] is not None:
                    rule["FromPort"] = int(update["from_port"])
                if update["to_port"] is not None:
                    rule["ToPort"] = int(update["to_port"])
                if _ignores_ports(rule.get("IpProtocol", "")):
                    rule.pop("FromPort", None)
                    rule.pop("ToPort", None)

                if update["cidr_ipv4"] is not None:
                    first = {}
                    if rule.get("IpRanges") and isinstance(rule["IpRanges"][0], dict):
                        first = dict(rule["IpRanges"][0])
                    first["CidrIp"] = update["cidr_ipv4"]
                    rule["IpRanges"] = [first]
                    rule["Ipv6Ranges"] = []
                    rule["PrefixListIds"] = []
                    rule["UserIdGroupPairs"] = []

                if update["cidr_ipv6"] is not None:
                    first = {}
                    if rule.get("Ipv6Ranges") and isinstance(rule["Ipv6Ranges"][0], dict):
                        first = dict(rule["Ipv6Ranges"][0])
                    first["CidrIpv6"] = update["cidr_ipv6"]
                    rule["Ipv6Ranges"] = [first]
                    rule["IpRanges"] = []
                    rule["PrefixListIds"] = []
                    rule["UserIdGroupPairs"] = []

                if update["prefix_list_id"] is not None:
                    first = {}
                    if rule.get("PrefixListIds") and isinstance(rule["PrefixListIds"][0], dict):
                        first = dict(rule["PrefixListIds"][0])
                    first["PrefixListId"] = update["prefix_list_id"]
                    rule["PrefixListIds"] = [first]
                    rule["IpRanges"] = []
                    rule["Ipv6Ranges"] = []
                    rule["UserIdGroupPairs"] = []

                if update["referenced_group_id"] is not None:
                    first = {}
                    if rule.get("UserIdGroupPairs") and isinstance(rule["UserIdGroupPairs"][0], dict):
                        first = dict(rule["UserIdGroupPairs"][0])
                    first["GroupId"] = update["referenced_group_id"]
                    first.setdefault("UserId", get_account_id())
                    rule["UserIdGroupPairs"] = [first]
                    rule["IpRanges"] = []
                    rule["Ipv6Ranges"] = []
                    rule["PrefixListIds"] = []

                description = update["description"]
                if description is not None:
                    wrote_nested = False
                    for collection in ("IpRanges", "Ipv6Ranges", "PrefixListIds", "UserIdGroupPairs"):
                        for entry in rule.get(collection, []):
                            if not isinstance(entry, dict):
                                continue
                            if description == "":
                                entry.pop("Description", None)
                            else:
                                entry["Description"] = description
                            wrote_nested = True

                    if not wrote_nested:
                        if description == "":
                            rule.pop("Description", None)
                        else:
                            rule["Description"] = description
                    elif description == "":
                        rule.pop("Description", None)
                    else:
                        rule["Description"] = description
                break

            if found:
                break

        if not found:
            return _error(
                "InvalidSecurityGroupRuleId.NotFound",
                f"The security group rule '{rule_id}' does not exist",
                400,
            )

    return _xml(200, "ModifySecurityGroupRulesResponse", "<return>true</return>")


# ---------------------------------------------------------------------------
# Launch Templates
# ---------------------------------------------------------------------------

def _new_lt_id():
    return "lt-" + "".join(random.choices(string.hexdigits[:16], k=17))


# InstanceRequirements members as botocore names them: (member, kind, query list name).
# Ranges are Min/Max structures; lists are query "Name.N" and response "<nameSet><item>".
_INSTANCE_REQUIREMENTS = (
    ("VCpuCount", "int_range", None), ("MemoryMiB", "int_range", None),
    ("CpuManufacturers", "list", "CpuManufacturer"), ("MemoryGiBPerVCpu", "float_range", None),
    ("ExcludedInstanceTypes", "list", "ExcludedInstanceType"), ("InstanceGenerations", "list", "InstanceGeneration"),
    ("SpotMaxPricePercentageOverLowestPrice", "int", None), ("OnDemandMaxPricePercentageOverLowestPrice", "int", None),
    ("BareMetal", "str", None), ("BurstablePerformance", "str", None), ("RequireHibernateSupport", "bool", None),
    ("NetworkInterfaceCount", "int_range", None), ("LocalStorage", "str", None),
    ("LocalStorageTypes", "list", "LocalStorageType"), ("TotalLocalStorageGB", "float_range", None),
    ("BaselineEbsBandwidthMbps", "int_range", None), ("AcceleratorTypes", "list", "AcceleratorType"),
    ("AcceleratorCount", "int_range", None), ("AcceleratorManufacturers", "list", "AcceleratorManufacturer"),
    ("AcceleratorNames", "list", "AcceleratorName"), ("AcceleratorTotalMemoryMiB", "int_range", None),
    ("NetworkBandwidthGbps", "float_range", None), ("AllowedInstanceTypes", "list", "AllowedInstanceType"),
    ("MaxSpotPriceAsPercentageOfOptimalOnDemandPrice", "int", None), ("BaselinePerformanceFactors", "bpf", None),
    ("RequireEncryptionInTransit", "bool", None),
)


def _number(value, kind):
    return float(value) if kind.startswith("float") else int(value)


def _parse_instance_requirements(params, prefix):
    base = f"{prefix}.InstanceRequirements"
    out = {}
    for member, kind, list_name in _INSTANCE_REQUIREMENTS:
        if kind.endswith("_range"):
            rng = {bound: _number(_p(params, f"{base}.{member}.{bound}"), kind)
                   for bound in ("Min", "Max") if _p(params, f"{base}.{member}.{bound}")}
            if rng or any(k.startswith(f"{base}.{member}") for k in params):
                out[member] = rng
        elif kind == "list":
            items, i = [], 1
            while _p(params, f"{base}.{list_name}.{i}"):
                items.append(_p(params, f"{base}.{list_name}.{i}"))
                i += 1
            if items:
                out[member] = items
        elif kind == "bpf":
            refs, i = [], 1
            while _p(params, f"{base}.{member}.Cpu.Reference.{i}.InstanceFamily"):
                refs.append({"InstanceFamily": _p(params, f"{base}.{member}.Cpu.Reference.{i}.InstanceFamily")})
                i += 1
            if refs:
                out[member] = {"Cpu": {"References": refs}}
        else:
            value = _p(params, f"{base}.{member}")
            if value:
                out[member] = (value.lower() == "true" if kind == "bool"
                               else int(value) if kind == "int" else value)
    return out


def _instance_requirements_xml(req):
    xml = ""
    for member, kind, list_name in _INSTANCE_REQUIREMENTS:
        if member not in req:
            continue
        tag = member[0].lower() + member[1:]
        value = req[member]
        if kind.endswith("_range"):
            inner = "".join(f"<{b.lower()}>{_esc(str(value[b]))}</{b.lower()}>" for b in ("Min", "Max") if b in value)
            xml += f"<{tag}>{inner}</{tag}>"
        elif kind == "list":
            inner = "".join(f"<item>{_esc(str(v))}</item>" for v in value)
            set_tag = list_name[0].lower() + list_name[1:] + "Set"
            xml += f"<{set_tag}>{inner}</{set_tag}>"
        elif kind == "bpf":
            refs = (value.get("Cpu") or {}).get("References") or []
            inner = "".join(f"<item><instanceFamily>{_esc(r.get('InstanceFamily', ''))}</instanceFamily></item>"
                            for r in refs)
            xml += f"<{tag}><cpu><referenceSet>{inner}</referenceSet></cpu></{tag}>"
        elif kind == "bool":
            xml += f"<{tag}>{str(value).lower()}</{tag}>"
        else:
            xml += f"<{tag}>{_esc(str(value))}</{tag}>"
    return xml


_INSTANCE_TYPE_AND_REQUIREMENTS = ("Either the instance type or the instance requirements can be specified in "
                                   "the request, but not both.")


def _parse_lt_data(params, prefix="LaunchTemplateData"):
    """Extract LaunchTemplateData from EC2 Query API params."""
    pre = f"{prefix}." if prefix else ""
    data = {}
    img = _p(params, f"{pre}ImageId")
    if img:
        data["ImageId"] = img
    itype = _p(params, f"{pre}InstanceType")
    if itype:
        data["InstanceType"] = itype
    key = _p(params, f"{pre}KeyName")
    if key:
        data["KeyName"] = key
    ud = _p(params, f"{pre}UserData")
    if ud:
        data["UserData"] = ud
    # Security group IDs
    sg_ids = []
    i = 1
    while True:
        sg = _p(params, f"{pre}SecurityGroupId.{i}")
        if not sg:
            break
        sg_ids.append(sg)
        i += 1
    if sg_ids:
        data["SecurityGroupIds"] = sg_ids
    # Security groups by name
    sg_names = []
    i = 1
    while True:
        sg = _p(params, f"{pre}SecurityGroup.{i}")
        if not sg:
            break
        sg_names.append(sg)
        i += 1
    if sg_names:
        data["SecurityGroups"] = sg_names
    # Block device mappings
    bdms = []
    i = 1
    while True:
        dev = _p(params, f"{pre}BlockDeviceMapping.{i}.DeviceName")
        if not dev:
            break
        bdm = {"DeviceName": dev}
        if _p(params, f"{pre}BlockDeviceMapping.{i}.VirtualName"):
            bdm["VirtualName"] = _p(params, f"{pre}BlockDeviceMapping.{i}.VirtualName")
        if f"{pre}BlockDeviceMapping.{i}.NoDevice" in params:
            bdm["NoDevice"] = _p(params, f"{pre}BlockDeviceMapping.{i}.NoDevice")
        ebs = {}
        kms = _p(params, f"{pre}BlockDeviceMapping.{i}.Ebs.KmsKeyId")
        if kms:
            ebs["KmsKeyId"] = kms
        vol_size = _p(params, f"{pre}BlockDeviceMapping.{i}.Ebs.VolumeSize")
        if vol_size:
            ebs["VolumeSize"] = int(vol_size)
        vol_type = _p(params, f"{pre}BlockDeviceMapping.{i}.Ebs.VolumeType")
        if vol_type:
            ebs["VolumeType"] = vol_type
        encrypted = _p(params, f"{pre}BlockDeviceMapping.{i}.Ebs.Encrypted")
        if encrypted:
            ebs["Encrypted"] = encrypted.lower() == "true"
        delete_on = _p(params, f"{pre}BlockDeviceMapping.{i}.Ebs.DeleteOnTermination")
        if delete_on:
            ebs["DeleteOnTermination"] = delete_on.lower() == "true"
        snap = _p(params, f"{pre}BlockDeviceMapping.{i}.Ebs.SnapshotId")
        if snap:
            ebs["SnapshotId"] = snap
        iops = _p(params, f"{pre}BlockDeviceMapping.{i}.Ebs.Iops")
        if iops:
            ebs["Iops"] = int(iops)
        throughput = _p(params, f"{pre}BlockDeviceMapping.{i}.Ebs.Throughput")
        if throughput:
            ebs["Throughput"] = int(throughput)
        if ebs:
            bdm["Ebs"] = ebs
        bdms.append(bdm)
        i += 1
    if bdms:
        data["BlockDeviceMappings"] = bdms
    # Network interfaces
    nis = []
    i = 1
    while True:
        dev_idx = _p(params, f"{pre}NetworkInterface.{i}.DeviceIndex")
        if not dev_idx and not _p(params, f"{pre}NetworkInterface.{i}.SubnetId") \
                and not _p(params, f"{pre}NetworkInterface.{i}.NetworkInterfaceId"):
            break
        ni = {}
        if dev_idx:
            ni["DeviceIndex"] = int(dev_idx)
        sub = _p(params, f"{pre}NetworkInterface.{i}.SubnetId")
        if sub:
            ni["SubnetId"] = sub
        assoc_pub = _p(params, f"{pre}NetworkInterface.{i}.AssociatePublicIpAddress")
        if assoc_pub:
            ni["AssociatePublicIpAddress"] = assoc_pub.lower() == "true"
        desc = _p(params, f"{pre}NetworkInterface.{i}.Description")
        if desc:
            ni["Description"] = desc
        ni.update(_parse_struct(params, f"{pre}NetworkInterface.{i}", _LT_NI_SCALARS))
        private_ips = []
        j = 1
        while _p(params, f"{pre}NetworkInterface.{i}.PrivateIpAddresses.{j}.PrivateIpAddress"):
            entry = {"PrivateIpAddress": _p(params, f"{pre}NetworkInterface.{i}.PrivateIpAddresses.{j}.PrivateIpAddress")}
            primary = _p(params, f"{pre}NetworkInterface.{i}.PrivateIpAddresses.{j}.Primary")
            if primary:
                entry["Primary"] = primary.lower() == "true"
            private_ips.append(entry)
            j += 1
        if private_ips:
            ni["PrivateIpAddresses"] = private_ips
        groups = []
        j = 1
        while True:
            g = _p(params, f"{pre}NetworkInterface.{i}.Groups.SecurityGroupId.{j}")
            if not g:
                g = _p(params, f"{pre}NetworkInterface.{i}.SecurityGroupId.{j}")
            if not g:
                break
            groups.append(g)
            j += 1
        if groups:
            ni["Groups"] = groups
        nis.append(ni)
        i += 1
    if nis:
        data["NetworkInterfaces"] = nis
    # IamInstanceProfile
    iam_arn = _p(params, f"{pre}IamInstanceProfile.Arn")
    iam_name = _p(params, f"{pre}IamInstanceProfile.Name")
    if iam_arn or iam_name:
        iip = {}
        if iam_arn:
            iip["Arn"] = iam_arn
        if iam_name:
            iip["Name"] = iam_name
        data["IamInstanceProfile"] = iip
    # TagSpecifications
    tag_specs = []
    i = 1
    while True:
        rtype = _p(params, f"{pre}TagSpecification.{i}.ResourceType")
        if not rtype:
            break
        ts = {"ResourceType": rtype, "Tags": []}
        j = 1
        while True:
            tk = _p(params, f"{pre}TagSpecification.{i}.Tag.{j}.Key")
            if not tk:
                break
            ts["Tags"].append({"Key": tk, "Value": _p(params, f"{pre}TagSpecification.{i}.Tag.{j}.Value", "")})
            j += 1
        tag_specs.append(ts)
        i += 1
    if tag_specs:
        data["TagSpecifications"] = tag_specs
    # Monitoring
    monitoring = _p(params, f"{pre}Monitoring.Enabled")
    if monitoring:
        data["Monitoring"] = {"Enabled": monitoring.lower() == "true"}
    # DisableApiTermination
    disable_api = _p(params, f"{pre}DisableApiTermination")
    if disable_api:
        data["DisableApiTermination"] = disable_api.lower() == "true"
    # EbsOptimized
    ebs_opt = _p(params, f"{pre}EbsOptimized")
    if ebs_opt:
        data["EbsOptimized"] = ebs_opt.lower() == "true"
    # MetadataOptions — the IMDS settings of
    # LaunchTemplateInstanceMetadataOptionsRequest. Dropping them made every
    # refresh report them as newly added.
    metadata = {}
    for member in ("HttpTokens", "HttpEndpoint", "HttpProtocolIpv6", "InstanceMetadataTags"):
        value = _p(params, f"{pre}MetadataOptions.{member}")
        if value:
            metadata[member] = value
    hop_limit = _p(params, f"{pre}MetadataOptions.HttpPutResponseHopLimit")
    if hop_limit:
        metadata["HttpPutResponseHopLimit"] = int(hop_limit)
    if metadata:
        data["MetadataOptions"] = metadata
    # InstanceInitiatedShutdownBehavior (stop | terminate)
    shutdown = _p(params, f"{pre}InstanceInitiatedShutdownBehavior")
    if shutdown:
        data["InstanceInitiatedShutdownBehavior"] = shutdown
    disable_stop = _p(params, f"{pre}DisableApiStop")
    if disable_stop:
        data["DisableApiStop"] = disable_stop.lower() == "true"
    for key, _tag, members in _LT_STRUCTS:
        parsed = _parse_struct(params, f"{pre}{key}", members)
        if parsed:
            data[key] = parsed
    requirements = _parse_instance_requirements(params, prefix)
    if requirements:
        data["InstanceRequirements"] = requirements
    return data


def _lt_data_xml(data):
    """Render LaunchTemplateData dict as XML response fragment."""
    xml = ""
    if data.get("ImageId"):
        xml += f"<imageId>{_esc(data['ImageId'])}</imageId>"
    if data.get("InstanceType"):
        xml += f"<instanceType>{_esc(data['InstanceType'])}</instanceType>"
    if data.get("KeyName"):
        xml += f"<keyName>{_esc(data['KeyName'])}</keyName>"
    if data.get("UserData"):
        xml += f"<userData>{_esc(data['UserData'])}</userData>"
    if data.get("EbsOptimized") is not None:
        xml += f"<ebsOptimized>{str(data['EbsOptimized']).lower()}</ebsOptimized>"
    if data.get("DisableApiTermination") is not None:
        xml += f"<disableApiTermination>{str(data['DisableApiTermination']).lower()}</disableApiTermination>"
    if data.get("SecurityGroupIds"):
        inner = "".join(f"<item>{_esc(s)}</item>" for s in data["SecurityGroupIds"])
        xml += f"<securityGroupIdSet>{inner}</securityGroupIdSet>"
    if data.get("SecurityGroups"):
        inner = "".join(f"<item>{_esc(s)}</item>" for s in data["SecurityGroups"])
        xml += f"<securityGroupSet>{inner}</securityGroupSet>"
    if data.get("BlockDeviceMappings"):
        inner = ""
        for bdm in data["BlockDeviceMappings"]:
            inner += f"<item><deviceName>{_esc(bdm['DeviceName'])}</deviceName>"
            if bdm.get("VirtualName"):
                inner += f"<virtualName>{_esc(bdm['VirtualName'])}</virtualName>"
            if "NoDevice" in bdm:
                inner += f"<noDevice>{_esc(bdm['NoDevice'])}</noDevice>"
            if "Ebs" in bdm:
                ebs = bdm["Ebs"]
                inner += "<ebs>"
                if "KmsKeyId" in ebs:
                    inner += f"<kmsKeyId>{_esc(ebs['KmsKeyId'])}</kmsKeyId>"
                if "VolumeSize" in ebs:
                    inner += f"<volumeSize>{_esc(str(ebs['VolumeSize']))}</volumeSize>"
                if "VolumeType" in ebs:
                    inner += f"<volumeType>{_esc(ebs['VolumeType'])}</volumeType>"
                if "Encrypted" in ebs:
                    inner += f"<encrypted>{str(ebs['Encrypted']).lower()}</encrypted>"
                if "DeleteOnTermination" in ebs:
                    inner += f"<deleteOnTermination>{str(ebs['DeleteOnTermination']).lower()}</deleteOnTermination>"
                if "SnapshotId" in ebs:
                    inner += f"<snapshotId>{_esc(ebs['SnapshotId'])}</snapshotId>"
                if "Iops" in ebs:
                    inner += f"<iops>{_esc(str(ebs['Iops']))}</iops>"
                if "Throughput" in ebs:
                    inner += f"<throughput>{_esc(str(ebs['Throughput']))}</throughput>"
                inner += "</ebs>"
            inner += "</item>"
        xml += f"<blockDeviceMappingSet>{inner}</blockDeviceMappingSet>"
    if data.get("NetworkInterfaces"):
        inner = ""
        for ni in data["NetworkInterfaces"]:
            inner += "<item>"
            if "DeviceIndex" in ni:
                inner += f"<deviceIndex>{_esc(str(ni['DeviceIndex']))}</deviceIndex>"
            if "SubnetId" in ni:
                inner += f"<subnetId>{_esc(ni['SubnetId'])}</subnetId>"
            if "AssociatePublicIpAddress" in ni:
                inner += f"<associatePublicIpAddress>{str(ni['AssociatePublicIpAddress']).lower()}</associatePublicIpAddress>"
            if "Description" in ni:
                inner += f"<description>{_esc(ni['Description'])}</description>"
            if "Groups" in ni:
                gi = "".join(f"<groupId>{_esc(g)}</groupId>" for g in ni["Groups"])
                inner += f"<groupSet>{gi}</groupSet>"
            inner += _struct_xml(ni, _LT_NI_SCALARS)
            if ni.get("PrivateIpAddresses"):
                inner += "<privateIpAddressesSet>" + "".join(
                    "<item>" + _struct_xml(e, (("Primary", "primary", bool),
                                               ("PrivateIpAddress", "privateIpAddress", str))) + "</item>"
                    for e in ni["PrivateIpAddresses"]) + "</privateIpAddressesSet>"
            inner += "</item>"
        xml += f"<networkInterfaceSet>{inner}</networkInterfaceSet>"
    if data.get("IamInstanceProfile"):
        iip = data["IamInstanceProfile"]
        xml += "<iamInstanceProfile>"
        if "Arn" in iip:
            xml += f"<arn>{_esc(iip['Arn'])}</arn>"
        if "Name" in iip:
            xml += f"<name>{_esc(iip['Name'])}</name>"
        xml += "</iamInstanceProfile>"
    if data.get("TagSpecifications"):
        inner = ""
        for ts in data["TagSpecifications"]:
            inner += f"<item><resourceType>{_esc(ts['ResourceType'])}</resourceType><tagSet>"
            for t in ts.get("Tags", []):
                inner += f"<item><key>{_esc(t['Key'])}</key><value>{_esc(t.get('Value', ''))}</value></item>"
            inner += "</tagSet></item>"
        xml += f"<tagSpecificationSet>{inner}</tagSpecificationSet>"
    if data.get("Monitoring"):
        xml += f"<monitoring><enabled>{str(data['Monitoring'].get('Enabled', False)).lower()}</enabled></monitoring>"
    if data.get("MetadataOptions"):
        mo = data["MetadataOptions"]
        # The response shape carries a State the request has no member for;
        # a template's options are in effect as stored, so it reads applied.
        inner = f"<state>{_esc(mo.get('State', 'applied'))}</state>"
        for member, tag in (("HttpTokens", "httpTokens"),
                            ("HttpPutResponseHopLimit", "httpPutResponseHopLimit"),
                            ("HttpEndpoint", "httpEndpoint"),
                            ("HttpProtocolIpv6", "httpProtocolIpv6"),
                            ("InstanceMetadataTags", "instanceMetadataTags")):
            if mo.get(member) is not None:
                inner += f"<{tag}>{_esc(str(mo[member]))}</{tag}>"
        xml += f"<metadataOptions>{inner}</metadataOptions>"
    if data.get("InstanceInitiatedShutdownBehavior"):
        xml += ("<instanceInitiatedShutdownBehavior>"
                f"{_esc(data['InstanceInitiatedShutdownBehavior'])}"
                "</instanceInitiatedShutdownBehavior>")
    if data.get("InstanceRequirements"):
        xml += f"<instanceRequirements>{_instance_requirements_xml(data['InstanceRequirements'])}</instanceRequirements>"
    if data.get("DisableApiStop") is not None:
        xml += f"<disableApiStop>{str(data['DisableApiStop']).lower()}</disableApiStop>"
    for key, tag, members in _LT_STRUCTS:
        if data.get(key):
            xml += f"<{tag}>{_struct_xml(data[key], members)}</{tag}>"
    return xml


def _lt_version_inner_xml(ver):
    """Render the inner fields of a launch template version (no wrapper).

    AWS uses two response shapes for the same struct: a SINGLE
    `<launchTemplateVersion>{fields}</launchTemplateVersion>` for
    CreateLaunchTemplateVersion, and a LIST
    `<launchTemplateVersionSet><item>{fields}</item>...</launchTemplateVersionSet>`
    for DescribeLaunchTemplateVersions. The `<item>` wrapper belongs at the
    list-context boundary, not on the inner struct."""
    return f"""<launchTemplateId>{_esc(ver['LaunchTemplateId'])}</launchTemplateId>
        <launchTemplateName>{_esc(ver['LaunchTemplateName'])}</launchTemplateName>
        <versionNumber>{_esc(str(ver['VersionNumber']))}</versionNumber>
        <versionDescription>{_esc(ver.get('VersionDescription', ''))}</versionDescription>
        <defaultVersion>{str(ver.get('DefaultVersion', False)).lower()}</defaultVersion>
        <createTime>{_esc(str(ver['CreateTime']))}</createTime>
        <createdBy>arn:aws:iam::{get_account_id()}:root</createdBy>
        <launchTemplateData>{_lt_data_xml(ver.get('LaunchTemplateData', {}))}</launchTemplateData>"""


def _lt_version_xml(ver):
    """List-context wrapper used by DescribeLaunchTemplateVersions."""
    return f"<item>{_lt_version_inner_xml(ver)}</item>"


def _create_launch_template(p):
    name = _p(p, "LaunchTemplateName")
    if not name:
        return _error("MissingParameter", "LaunchTemplateName is required", 400)
    # Check uniqueness
    for lt in _launch_templates.values():
        if lt["LaunchTemplateName"] == name:
            return _error("InvalidLaunchTemplateName.AlreadyExistsException",
                          f"Launch template name already in use: {name}", 400)
    lt_id = _new_lt_id()
    lt_data = _parse_lt_data(p)
    if lt_data.get("InstanceType") and lt_data.get("InstanceRequirements"):
        return _error("InvalidParameterCombination", _INSTANCE_TYPE_AND_REQUIREMENTS, 400)
    ver_desc = _p(p, "VersionDescription")
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    version = {
        "LaunchTemplateId": lt_id,
        "LaunchTemplateName": name,
        "VersionNumber": 1,
        "VersionDescription": ver_desc,
        "DefaultVersion": True,
        "CreateTime": now,
        "LaunchTemplateData": lt_data,
    }
    lt = {
        "LaunchTemplateId": lt_id,
        "LaunchTemplateName": name,
        "CreateTime": now,
        "DefaultVersionNumber": 1,
        "LatestVersionNumber": 1,
        "Versions": [version],
    }
    # Parse tag specifications for the template itself
    tags = []
    i = 1
    while True:
        rtype = _p(p, f"TagSpecification.{i}.ResourceType")
        if not rtype:
            break
        if rtype == "launch-template":
            j = 1
            while True:
                tk = _p(p, f"TagSpecification.{i}.Tag.{j}.Key")
                if not tk:
                    break
                tags.append({"Key": tk, "Value": _p(p, f"TagSpecification.{i}.Tag.{j}.Value", "")})
                j += 1
        i += 1
    if tags:
        lt["Tags"] = tags
        _tags[lt_id] = tags
    _launch_templates[lt_id] = lt
    tags_xml = ""
    for t in tags:
        tags_xml += f"<item><key>{_esc(t['Key'])}</key><value>{_esc(t.get('Value', ''))}</value></item>"
    return _xml(200, "CreateLaunchTemplateResponse", f"""<launchTemplate>
        <launchTemplateId>{_esc(str(lt_id))}</launchTemplateId>
        <launchTemplateName>{_esc(name)}</launchTemplateName>
        <createTime>{_esc(str(now))}</createTime>
        <createdBy>arn:aws:iam::{get_account_id()}:root</createdBy>
        <defaultVersionNumber>1</defaultVersionNumber>
        <latestVersionNumber>1</latestVersionNumber>
        <tagSet>{tags_xml}</tagSet>
    </launchTemplate>""")


def _create_launch_template_version(p):
    lt_id = _p(p, "LaunchTemplateId")
    lt_name = _p(p, "LaunchTemplateName")
    lt = None
    if lt_id:
        lt = _launch_templates.get(lt_id)
    elif lt_name:
        for t in _launch_templates.values():
            if t["LaunchTemplateName"] == lt_name:
                lt = t
                break
    if not lt:
        return _error("InvalidLaunchTemplateId.NotFoundException",
                      "The specified launch template does not exist", 400)
    lt_data = _parse_lt_data(p)
    if lt_data.get("InstanceType") and lt_data.get("InstanceRequirements"):
        return _error("InvalidParameterCombination", _INSTANCE_TYPE_AND_REQUIREMENTS, 400)
    # Merge with source version if SourceVersion specified
    source_ver = _p(p, "SourceVersion")
    if source_ver:
        src = None
        for v in lt["Versions"]:
            if str(v["VersionNumber"]) == source_ver:
                src = v
                break
        if src:
            merged = copy.deepcopy(src.get("LaunchTemplateData", {}))
            merged.update(lt_data)
            lt_data = merged
    ver_num = lt["LatestVersionNumber"] + 1
    ver_desc = _p(p, "VersionDescription")
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    version = {
        "LaunchTemplateId": lt["LaunchTemplateId"],
        "LaunchTemplateName": lt["LaunchTemplateName"],
        "VersionNumber": ver_num,
        "VersionDescription": ver_desc,
        "DefaultVersion": ver_num == lt["DefaultVersionNumber"],
        "CreateTime": now,
        "LaunchTemplateData": lt_data,
    }
    lt["Versions"].append(version)
    lt["LatestVersionNumber"] = ver_num
    return _xml(200, "CreateLaunchTemplateVersionResponse",
                f"<launchTemplateVersion>{_lt_version_inner_xml(version)}</launchTemplateVersion>")


def _describe_launch_templates(p):
    lt_ids = _parse_member_list(p, "LaunchTemplateId")
    lt_names = _parse_member_list(p, "LaunchTemplateName")
    filters = _parse_filters(p)
    items = []
    for lt in _launch_templates.values():
        if lt_ids and lt["LaunchTemplateId"] not in lt_ids:
            continue
        if lt_names and lt["LaunchTemplateName"] not in lt_names:
            continue
        if not _resource_matches_tag_filters(lt["LaunchTemplateId"], filters):
            continue
        if filters:
            if "launch-template-name" in filters:
                if lt["LaunchTemplateName"] not in filters["launch-template-name"]:
                    continue
        tags_xml = ""
        for t in lt.get("Tags", _tags.get(lt["LaunchTemplateId"], [])):
            tags_xml += f"<item><key>{_esc(t['Key'])}</key><value>{_esc(t.get('Value', ''))}</value></item>"
        items.append(f"""<item>
            <launchTemplateId>{_esc(str(lt['LaunchTemplateId']))}</launchTemplateId>
            <launchTemplateName>{_esc(lt['LaunchTemplateName'])}</launchTemplateName>
            <createTime>{_esc(str(lt['CreateTime']))}</createTime>
            <createdBy>arn:aws:iam::{get_account_id()}:root</createdBy>
            <defaultVersionNumber>{_esc(str(lt['DefaultVersionNumber']))}</defaultVersionNumber>
            <latestVersionNumber>{_esc(str(lt['LatestVersionNumber']))}</latestVersionNumber>
            <tagSet>{tags_xml}</tagSet>
        </item>""")
    items, next_xml = _page(p, items, (1, 200))
    return _xml(200, "DescribeLaunchTemplatesResponse",
                f"<launchTemplates>{''.join(items)}</launchTemplates>{next_xml}")


def _describe_launch_template_versions(p):
    lt_id = _p(p, "LaunchTemplateId")
    lt_name = _p(p, "LaunchTemplateName")
    lt = None
    if lt_id:
        lt = _launch_templates.get(lt_id)
    elif lt_name:
        for t in _launch_templates.values():
            if t["LaunchTemplateName"] == lt_name:
                lt = t
                break
    if not lt:
        return _error("InvalidLaunchTemplateId.NotFoundException",
                      "The specified launch template does not exist", 400)
    # Filter by version numbers
    req_versions = _parse_member_list(p, "LaunchTemplateVersion")
    versions = sorted(lt["Versions"], key=lambda v: v["VersionNumber"], reverse=True)
    if req_versions:
        filtered = []
        for rv in req_versions:
            if rv == "$Latest":
                for v in versions:
                    if v["VersionNumber"] == lt["LatestVersionNumber"]:
                        filtered.append(v)
            elif rv == "$Default":
                for v in versions:
                    if v["VersionNumber"] == lt["DefaultVersionNumber"]:
                        filtered.append(v)
            else:
                for v in versions:
                    if str(v["VersionNumber"]) == rv:
                        filtered.append(v)
        versions = filtered
    versions, next_xml = _page(p, versions, (1, 200))
    items = "".join(_lt_version_xml(v) for v in versions)
    return _xml(200, "DescribeLaunchTemplateVersionsResponse",
                f"<launchTemplateVersionSet>{items}</launchTemplateVersionSet>{next_xml}")


def _modify_launch_template(p):
    lt_id = _p(p, "LaunchTemplateId")
    lt_name = _p(p, "LaunchTemplateName")
    lt = None
    if lt_id:
        lt = _launch_templates.get(lt_id)
    elif lt_name:
        for t in _launch_templates.values():
            if t["LaunchTemplateName"] == lt_name:
                lt = t
                break
    if not lt:
        return _error("InvalidLaunchTemplateId.NotFoundException",
                      "The specified launch template does not exist", 400)
    default_ver = _p(p, "SetDefaultVersion")
    if default_ver:
        ver_num = int(default_ver)
        found = any(v["VersionNumber"] == ver_num for v in lt["Versions"])
        if not found:
            return _error("InvalidLaunchTemplateId.VersionNotFound",
                          f"Version {ver_num} does not exist", 400)
        lt["DefaultVersionNumber"] = ver_num
        for v in lt["Versions"]:
            v["DefaultVersion"] = v["VersionNumber"] == ver_num
    return _xml(200, "ModifyLaunchTemplateResponse", f"""<launchTemplate>
        <launchTemplateId>{_esc(str(lt['LaunchTemplateId']))}</launchTemplateId>
        <launchTemplateName>{_esc(lt['LaunchTemplateName'])}</launchTemplateName>
        <createTime>{_esc(str(lt['CreateTime']))}</createTime>
        <createdBy>arn:aws:iam::{get_account_id()}:root</createdBy>
        <defaultVersionNumber>{_esc(str(lt['DefaultVersionNumber']))}</defaultVersionNumber>
        <latestVersionNumber>{_esc(str(lt['LatestVersionNumber']))}</latestVersionNumber>
    </launchTemplate>""")


def _delete_launch_template(p):
    lt_id = _p(p, "LaunchTemplateId")
    lt_name = _p(p, "LaunchTemplateName")
    lt = None
    if lt_id:
        lt = _launch_templates.get(lt_id)
    elif lt_name:
        for t in _launch_templates.values():
            if t["LaunchTemplateName"] == lt_name:
                lt = t
                lt_id = lt["LaunchTemplateId"]
                break
    if not lt:
        return _error("InvalidLaunchTemplateId.NotFoundException",
                      "The specified launch template does not exist", 400)
    _launch_templates.pop(lt_id, None)
    _tags.pop(lt_id, None)
    return _xml(200, "DeleteLaunchTemplateResponse", f"""<launchTemplate>
        <launchTemplateId>{_esc(str(lt['LaunchTemplateId']))}</launchTemplateId>
        <launchTemplateName>{_esc(lt['LaunchTemplateName'])}</launchTemplateName>
        <createTime>{_esc(str(lt['CreateTime']))}</createTime>
        <defaultVersionNumber>{_esc(str(lt['DefaultVersionNumber']))}</defaultVersionNumber>
        <latestVersionNumber>{_esc(str(lt['LatestVersionNumber']))}</latestVersionNumber>
    </launchTemplate>""")


def _fleet_instances_xml(instances_list):
    instances_xml = []
    for item in instances_list:
        inst_ids_xml = "".join(f"<item>{_esc(iid)}</item>" for iid in item["InstanceIds"])
        spec = item.get("LaunchTemplateSpec") or {}
        lt_id_val = spec.get("LaunchTemplateId") or ""
        lt_name_val = spec.get("LaunchTemplateName") or ""
        version_val = spec.get("Version") or "$Default"
        lt_and_overrides_xml = f"""
            <launchTemplateAndOverrides>
                <launchTemplateSpecification>
                    <launchTemplateId>{_esc(lt_id_val)}</launchTemplateId>
                    <launchTemplateName>{_esc(lt_name_val)}</launchTemplateName>
                    <version>{_esc(version_val)}</version>
                </launchTemplateSpecification>
            </launchTemplateAndOverrides>
            """ if (lt_id_val or lt_name_val) else ""
        instances_xml.append(f"""<item>
            {lt_and_overrides_xml}
            <lifecycle>{_esc(item["Lifecycle"])}</lifecycle>
            <instanceIds>{inst_ids_xml}</instanceIds>
            <instanceType>{_esc(item["InstanceType"])}</instanceType>
        </item>""")
    return "".join(instances_xml)


def _resolve_launch_template_data(spec):
    """Resolve a LaunchTemplateSpecification dict to (lt_data, lt_record, error)."""
    lt_id = spec.get("LaunchTemplateId")
    lt_name = spec.get("LaunchTemplateName")
    version_str = spec.get("Version") or "$Default"

    lt = None
    if lt_id:
        lt = _launch_templates.get(lt_id)
    elif lt_name:
        for t in _launch_templates.values():
            if t["LaunchTemplateName"] == lt_name:
                lt = t
                break

    if (lt_id or lt_name) and not lt:
        return None, None, _error(
            "InvalidLaunchTemplateId.NotFoundException",
            f"The launch template '{lt_id or lt_name}' does not exist",
            400,
        )

    if not lt:
        return {}, None, None

    versions = lt.get("Versions", [])
    target_ver = 1
    if version_str == "$Default":
        target_ver = lt.get("DefaultVersionNumber", 1)
    elif version_str == "$Latest":
        target_ver = lt.get("LatestVersionNumber", 1)
    else:
        try:
            target_ver = int(version_str)
        except ValueError:
            target_ver = 1

    version = None
    for v in versions:
        if v["VersionNumber"] == target_ver:
            version = v
            break
    if not version and versions:
        version = versions[0]

    return (version or {}).get("LaunchTemplateData", {}) or {}, lt, None


_FLEET_OVERRIDE_MEMBERS = (
    ("InstanceType", "instanceType", str),
    ("MaxPrice", "maxPrice", str),
    ("SubnetId", "subnetId", str),
    ("AvailabilityZone", "availabilityZone", str),
    ("WeightedCapacity", "weightedCapacity", str),
    ("Priority", "priority", str),
    ("Placement", "placement", (("GroupName", "groupName", str),)),
    ("ImageId", "imageId", str),
    ("AvailabilityZoneId", "availabilityZoneId", str),
)
_FLEET_SPOT_OPTION_MEMBERS = (
    ("AllocationStrategy", "allocationStrategy", str),
    ("MaintenanceStrategies", "maintenanceStrategies", (("CapacityRebalance", "capacityRebalance", (
        ("ReplacementStrategy", "replacementStrategy", str),
        ("TerminationDelay", "terminationDelay", int),
    )),)),
    ("InstanceInterruptionBehavior", "instanceInterruptionBehavior", str),
    ("InstancePoolsToUseCount", "instancePoolsToUseCount", int),
    ("SingleInstanceType", "singleInstanceType", bool),
    ("SingleAvailabilityZone", "singleAvailabilityZone", bool),
    ("MinTargetCapacity", "minTargetCapacity", int),
    ("MaxTotalPrice", "maxTotalPrice", str),
)
_FLEET_ON_DEMAND_OPTION_MEMBERS = (
    ("AllocationStrategy", "allocationStrategy", str),
    ("CapacityReservationOptions", "capacityReservationOptions", (("UsageStrategy", "usageStrategy", str),)),
    ("SingleInstanceType", "singleInstanceType", bool),
    ("SingleAvailabilityZone", "singleAvailabilityZone", bool),
    ("MinTargetCapacity", "minTargetCapacity", int),
    ("MaxTotalPrice", "maxTotalPrice", str),
)
_FLEET_SCALAR_MEMBERS = (
    ("ClientToken", "clientToken", str),
    ("ExcessCapacityTerminationPolicy", "excessCapacityTerminationPolicy", str),
    ("TerminateInstancesWithExpiration", "terminateInstancesWithExpiration", bool),
    ("ValidFrom", "validFrom", str),
    ("ValidUntil", "validUntil", str),
    ("ReplaceUnhealthyInstances", "replaceUnhealthyInstances", bool),
    ("Context", "context", str),
)


def _fleet_launch_template_configs_xml(configs):
    items = ""
    for cfg in configs:
        spec = {k: v for k, v in (cfg.get("LaunchTemplateSpecification") or {}).items() if v}
        spec_xml = _struct_xml(spec, (("LaunchTemplateId", "launchTemplateId", str),
                                      ("LaunchTemplateName", "launchTemplateName", str),
                                      ("Version", "version", str)))
        overrides = "".join(
            f"<item>{_struct_xml(ov, _FLEET_OVERRIDE_MEMBERS)}"
            + (f"<instanceRequirements>{_instance_requirements_xml(ov['InstanceRequirements'])}</instanceRequirements>"
               if ov.get("InstanceRequirements") else "")
            + "</item>"
            for ov in cfg.get("Overrides") or [])
        items += (f"<item><launchTemplateSpecification>{spec_xml}</launchTemplateSpecification>"
                  + (f"<overrides>{overrides}</overrides>" if overrides else "") + "</item>")
    return items


def _create_fleet(p):
    fleet_type = _p(p, "Type") or "maintain"
    total_capacity = int(
        _p(p, "TargetCapacitySpecification.TotalTargetCapacity")
        or _p(p, "TargetCapacitySpecification.OnDemandTargetCapacity")
        or _p(p, "TargetCapacitySpecification.SpotTargetCapacity")
        or "1"
    )
    # AWS derives Spot vs On-Demand from DefaultTargetCapacityType, not from
    # FleetType (which is {request, maintain, instant}).
    default_capacity_type = (
        _p(p, "TargetCapacitySpecification.DefaultTargetCapacityType") or "on-demand"
    ).lower()
    is_spot = default_capacity_type == "spot"
    # TotalTargetCapacity is "filled using the default target capacity type":
    # an explicit OnDemand/Spot split is kept, the remainder goes to the default type.
    sent_on_demand = _p(p, "TargetCapacitySpecification.OnDemandTargetCapacity")
    sent_spot = _p(p, "TargetCapacitySpecification.SpotTargetCapacity")
    spot_capacity = int(sent_spot) if sent_spot else 0
    on_demand_capacity = int(sent_on_demand) if sent_on_demand else 0
    if is_spot and not sent_spot:
        spot_capacity = max(total_capacity - on_demand_capacity, 0)
    elif not is_spot and not sent_on_demand:
        on_demand_capacity = max(total_capacity - spot_capacity, 0)

    # Parse LaunchTemplateConfigs
    configs = []
    i = 1
    while True:
        lt_id = _p(p, f"LaunchTemplateConfigs.{i}.LaunchTemplateSpecification.LaunchTemplateId")
        lt_name = _p(p, f"LaunchTemplateConfigs.{i}.LaunchTemplateSpecification.LaunchTemplateName")
        version = _p(p, f"LaunchTemplateConfigs.{i}.LaunchTemplateSpecification.Version")

        overrides = []
        j = 1
        while any(k.startswith(f"LaunchTemplateConfigs.{i}.Overrides.{j}.") for k in p):
            ov_prefix = f"LaunchTemplateConfigs.{i}.Overrides.{j}"
            ov = _parse_struct(p, ov_prefix, _FLEET_OVERRIDE_MEMBERS)
            requirements = _parse_instance_requirements(p, ov_prefix)
            if requirements:
                ov["InstanceRequirements"] = requirements
            overrides.append(ov)
            j += 1

        if not lt_id and not lt_name and not overrides:
            break

        configs.append({
            "LaunchTemplateSpecification": {
                "LaunchTemplateId": lt_id,
                "LaunchTemplateName": lt_name,
                "Version": version or "$Default",
            },
            "Overrides": overrides,
        })
        i += 1

    # Resolve LT data per config (so multi-config fleets work).
    resolved_configs = []  # list of (spec, lt_data) per config
    for cfg in configs:
        spec = cfg["LaunchTemplateSpecification"]
        lt_data, _lt, err = _resolve_launch_template_data(spec)
        if err:
            return err
        resolved_configs.append((spec, lt_data, cfg.get("Overrides") or []))

    # Build the (config, override) slot list — one slot per override per config,
    # or a single slot per config when no overrides were specified.
    slots = []  # list of dicts: {spec, image_id, instance_type, subnet_id, key_name, user_data, sg_ids, iam_profile}
    for spec, lt_data, overrides in resolved_configs:
        base = _slot_from_lt_data(spec, lt_data)
        if overrides:
            for ov in overrides:
                slot = dict(base)
                if ov.get("InstanceType"):
                    slot["instance_type"] = ov["InstanceType"]
                if ov.get("SubnetId"):
                    slot["subnet_id"] = ov["SubnetId"]
                if ov.get("ImageId"):
                    slot["image_id"] = ov["ImageId"]
                slots.append(slot)
        else:
            slots.append(base)

    if not slots:
        slots.append(_slot_from_lt_data({}, {}))

    # Process tag specifications (AWS uses TagSpecifications, not TagSpecification)
    fleet_tags = []
    instance_tags = []
    for tag_prefix in ("TagSpecification", "TagSpecifications"):
        i = 1
        while _p(p, f"{tag_prefix}.{i}.ResourceType"):
            rtype = _p(p, f"{tag_prefix}.{i}.ResourceType")
            spec_tags = []
            for tag_key in ("Tag", "Tags"):
                j = 1
                while _p(p, f"{tag_prefix}.{i}.{tag_key}.{j}.Key"):
                    spec_tags.append({
                        "Key": _p(p, f"{tag_prefix}.{i}.{tag_key}.{j}.Key"),
                        "Value": _p(p, f"{tag_prefix}.{i}.{tag_key}.{j}.Value", ""),
                    })
                    j += 1
            if rtype == "fleet":
                fleet_tags.extend(spec_tags)
            elif rtype == "instance":
                instance_tags.extend(spec_tags)
            i += 1

    fleet_id = "fleet-" + new_uuid()

    # AWS launches synchronously and returns Instances only when Type=instant.
    # For maintain/request, fleets fulfil asynchronously — return FleetId alone.
    instance_items = []
    spot_launches = 0
    if fleet_type == "instant":
        # Round-robin distribute total_capacity across slots.
        slot_buckets = {}
        spot_launches = min(spot_capacity, total_capacity)
        launch_lifecycles = ["on-demand"] * (total_capacity - spot_launches) + ["spot"] * spot_launches
        for k, lifecycle in enumerate(launch_lifecycles):
            slot_idx = k % len(slots)
            slot = slots[slot_idx]
            launched = _launch_instances_internal(
                image_id=slot["image_id"],
                instance_type=slot["instance_type"],
                subnet_id=slot["subnet_id"],
                count=1,
                key_name=slot["key_name"],
                user_data=slot["user_data"],
                sg_ids=slot["sg_ids"],
                iam_profile=slot["iam_profile"],
            )
            slot_buckets.setdefault((slot_idx, lifecycle), []).extend(launched)
        for (slot_idx, lifecycle), launched in slot_buckets.items():
            slot = slots[slot_idx]
            # The slot's launch template contributes its own instance tags; the
            # request's TagSpecifications (instant fleets only, per the model)
            # are layered on top. On a duplicate key the request wins — that
            # precedence is MiniStack's choice, not a measured AWS behaviour.
            merged = {t["Key"]: t["Value"] for t in slot.get("instance_tags") or []}
            merged.update({t["Key"]: t["Value"] for t in instance_tags})
            if merged:
                for inst in launched:
                    _tags[inst["InstanceId"]] = [
                        {"Key": k, "Value": v} for k, v in merged.items()
                    ]
            instance_items.append({
                "InstanceIds": [inst["InstanceId"] for inst in launched],
                "InstanceType": slot["instance_type"],
                "Lifecycle": lifecycle,
                "LaunchTemplateSpec": slot["spec"],
            })

    if fleet_tags:
        _tags[fleet_id] = fleet_tags

    now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    fulfilled_total = float(total_capacity) if fleet_type == "instant" else 0.0
    fleet_record = {
        "FleetId": fleet_id,
        "FleetState": "active",
        "ActivityStatus": "fulfilled" if fleet_type == "instant" else "pending_fulfillment",
        "CreateTime": now_iso,
        "Type": fleet_type,
        "FulfilledCapacity": fulfilled_total,
        "FulfilledOnDemandCapacity": float(total_capacity - spot_launches) if fleet_type == "instant" else 0.0,
        "TargetCapacitySpecification": {
            "TotalTargetCapacity": total_capacity,
            "OnDemandTargetCapacity": on_demand_capacity,
            "SpotTargetCapacity": spot_capacity,
            "DefaultTargetCapacityType": default_capacity_type,
        },
        "LaunchTemplateConfigs": configs,
        "Instances": instance_items,
        "Tags": fleet_tags,
        "SpotOptions": {"AllocationStrategy": "lowest-price", "InstanceInterruptionBehavior": "terminate",
                        **_parse_struct(p, "SpotOptions", _FLEET_SPOT_OPTION_MEMBERS)},
        "OnDemandOptions": {"AllocationStrategy": "lowest-price",
                            **_parse_struct(p, "OnDemandOptions", _FLEET_ON_DEMAND_OPTION_MEMBERS)},
    }
    for name, _tag, kind in _FLEET_SCALAR_MEMBERS:
        if _p(p, name):
            fleet_record[name] = _p(p, name).lower() == "true" if kind is bool else _p(p, name)
    unit_type = _p(p, "TargetCapacitySpecification.TargetCapacityUnitType")
    if unit_type:
        fleet_record["TargetCapacitySpecification"]["TargetCapacityUnitType"] = unit_type
    _fleets[fleet_id] = fleet_record

    inner_parts = [f"<fleetId>{_esc(fleet_id)}</fleetId>"]
    if fleet_type == "instant":
        inner_parts.append(f"<fleetInstanceSet>{_fleet_instances_xml(instance_items)}</fleetInstanceSet>")
        inner_parts.append("<errorSet/>")
    return _xml(200, "CreateFleetResponse", "\n    ".join(inner_parts))


def _slot_from_lt_data(spec, lt_data):
    """Build a launch slot from a resolved LaunchTemplateData dict + spec."""
    iam_profile = None
    lt_iam = (lt_data or {}).get("IamInstanceProfile", {}) or {}
    iam_arn = lt_iam.get("Arn")
    iam_name = lt_iam.get("Name")
    if iam_arn or iam_name:
        iam_profile, _ = _resolve_iam_instance_profile(
            iam_arn=iam_arn,
            iam_name=iam_name,
            allow_missing=True,
        )
    return {
        "spec": spec or {},
        "image_id": (lt_data or {}).get("ImageId") or "ami-00000000",
        "instance_type": (lt_data or {}).get("InstanceType") or "t2.micro",
        "subnet_id": (lt_data or {}).get("SubnetId") or _DEFAULT_SUBNET_ID,
        "key_name": (lt_data or {}).get("KeyName") or "",
        "user_data": (lt_data or {}).get("UserData") or "",
        "sg_ids": (lt_data or {}).get("SecurityGroupIds") or None,
        "iam_profile": iam_profile,
        # RequestLaunchTemplateData.TagSpecifications is "the tags to apply to
        # the resources that are created during instance launch", and
        # CreateFleetRequest.TagSpecifications points at the launch template as
        # THE way to tag instances of a maintain/request fleet. Only the
        # `instance` specs belong on the instance; a `volume` spec is for the
        # volume.
        "instance_tags": [
            dict(tag)
            for spec in ((lt_data or {}).get("TagSpecifications") or [])
            if spec.get("ResourceType") == "instance"
            for tag in (spec.get("Tags") or [])
            if tag.get("Key")
        ],
    }


def _describe_fleets(p):
    fleet_ids = _parse_member_list(p, "FleetId")
    if fleet_ids:
        missing = [fid for fid in fleet_ids if fid not in _fleets]
        if missing:
            return _error(
                "InvalidFleetId.NotFound",
                f"The fleet ID '{missing[0]}' does not exist",
                400,
            )
        results = [_fleets[fid] for fid in fleet_ids]
    else:
        results = list(_fleets.values())

    results, next_xml = _page(p, results)
    items = []
    for f in results:
        instances_xml_str = _fleet_instances_xml(f["Instances"])
        tag_set_xml = _tag_set_xml(f["FleetId"])
        tcs = f["TargetCapacitySpecification"]
        items.append(f"""<item>
            <activityStatus>{_esc(f['ActivityStatus'])}</activityStatus>
            <createTime>{_esc(f['CreateTime'])}</createTime>
            <fleetId>{_esc(f['FleetId'])}</fleetId>
            <fleetState>{_esc(f['FleetState'])}</fleetState>
            <fulfilledCapacity>{_esc(str(f['FulfilledCapacity']))}</fulfilledCapacity>
            <fulfilledOnDemandCapacity>{_esc(str(f['FulfilledOnDemandCapacity']))}</fulfilledOnDemandCapacity>
            <targetCapacitySpecification>
                <totalTargetCapacity>{int(tcs['TotalTargetCapacity'])}</totalTargetCapacity>
                <onDemandTargetCapacity>{int(tcs['OnDemandTargetCapacity'])}</onDemandTargetCapacity>
                <spotTargetCapacity>{int(tcs['SpotTargetCapacity'])}</spotTargetCapacity>
                <defaultTargetCapacityType>{_esc(tcs['DefaultTargetCapacityType'])}</defaultTargetCapacityType>
                {f"<targetCapacityUnitType>{_esc(tcs['TargetCapacityUnitType'])}</targetCapacityUnitType>" if tcs.get('TargetCapacityUnitType') else ""}
            </targetCapacitySpecification>
            <type>{_esc(f['Type'])}</type>
            {_struct_xml(f, _FLEET_SCALAR_MEMBERS)}
            <launchTemplateConfigs>{_fleet_launch_template_configs_xml(f.get('LaunchTemplateConfigs') or [])}</launchTemplateConfigs>
            {f"<spotOptions>{_struct_xml(f['SpotOptions'], _FLEET_SPOT_OPTION_MEMBERS)}</spotOptions>" if f.get('SpotOptions') else ""}
            {f"<onDemandOptions>{_struct_xml(f['OnDemandOptions'], _FLEET_ON_DEMAND_OPTION_MEMBERS)}</onDemandOptions>" if f.get('OnDemandOptions') else ""}
            <fleetInstanceSet>{instances_xml_str}</fleetInstanceSet>
            <errorSet/>
            {tag_set_xml}
        </item>""")

    fleet_set_xml = "".join(items)
    return _xml(200, "DescribeFleetsResponse", f"<fleetSet>{fleet_set_xml}</fleetSet>{next_xml}")


# ---------------------------------------------------------------------------
# Verified Access (control plane)
# ---------------------------------------------------------------------------
# Instances, trust providers, groups, endpoints, trust provider attachments,
# instance logging configuration and group/endpoint policies: the operations
# the Terraform aws_verifiedaccess_* resources call. No access evaluation and
# no Cedar parsing. Codes, messages and check order follow AWS's answers;
# responses list their members in AWS's (alphabetical) order.

_VA_TRUST_PROVIDER_TYPES = ("user", "device")
_VA_USER_TRUST_PROVIDER_TYPES = ("oidc", "iam-identity-center")
_VA_DEVICE_TRUST_PROVIDER_TYPES = ("jamf", "crowdstrike", "jumpcloud")
# jamf and crowdstrike take no PublicSigningKeyUrl.
_VA_DEVICE_TYPES_WITHOUT_KEY_URL = ("jamf", "crowdstrike")
# The key URLs AWS fills in when a request leaves them out.
_VA_DEFAULT_KEY_URLS = {
    "crowdstrike": "https://assets-public.falcon.crowdstrike.com/zta/jwk.json",
    "jumpcloud": "https://go.jumpcloud.com/.well-known/jwks.json",
}
_VA_ENDPOINT_TYPES = ("load-balancer", "network-interface", "rds", "cidr")
_VA_ATTACHMENT_TYPES = ("vpc",)
# AWS checks the OIDC members in this order.
_VA_OIDC_FIELDS = ("Issuer", "AuthorizationEndpoint", "TokenEndpoint",
                   "UserInfoEndpoint", "ClientId", "ClientSecret", "Scope")
_VA_OIDC_URL_FIELDS = ("Issuer", "AuthorizationEndpoint", "TokenEndpoint", "UserInfoEndpoint")
_VA_POLICY_REFERENCE_RE = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
_VA_DEFAULT_LOG_VERSION = "ocsf-1.0.0-rc.2"
_VA_LOG_VERSIONS = ("ocsf-0.1", "ocsf-1.0.0-rc.2")
# (request member, the field it needs when enabled, its other fields)
_VA_LOG_DESTINATIONS = (
    ("S3", "BucketName", ("BucketName", "Prefix", "BucketOwner")),
    ("CloudWatchLogs", "LogGroup", ("LogGroup",)),
    ("KinesisDataFirehose", "DeliveryStream", ("DeliveryStream",)),
)
# Id members as (request member, min length, max length). AWS checks the
# length, then the pattern, before it looks the id up.
_VA_ID_MEMBERS = {
    "Instance": ("VerifiedAccessInstanceId", 5, 21),
    "TrustProvider": ("VerifiedAccessTrustProviderId", 6, 22),
    "Group": ("VerifiedAccessGroupId", 6, 22),
    "Endpoint": ("VerifiedAccessEndpointId", 5, 21),
}
_VA_ID_PATTERN = re.compile(r"[a-z0-9-]+")
_VA_UNSUPPORTED_CIDR_SUBDOMAIN = (
    "MiniStack does not emulate cidr Verified Access endpoints, so CidrEndpointsCustomSubDomain is not supported")


def _va_hex17():
    # Every id AWS returned has 17 hex digits and starts with 0.
    return "0" + "".join(random.choices("0123456789abcdef", k=16))


def _va_id(prefix):
    return f"{prefix}-{_va_hex17()}"


def _va_now():
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())


def _va_bool(value):
    return "true" if value else "false"


def _va_text(tag, value):
    if value is None or value == "":
        return ""
    return f"<{tag}>{_esc(str(value))}</{tag}>"


def _va_struct(p, prefix, fields):
    out = {}
    for field in fields:
        val = _p(p, f"{prefix}.{field}")
        if val != "":
            out[field] = val
    return out


def _va_has_prefix(p, prefix):
    """True when the request carries the member ``prefix`` or any of its members."""
    lead = prefix + "."
    return any(key == prefix or key.startswith(lead) for key in p)


def _va_indexed(p, prefix):
    """Sorted list indexes N present as ``prefix.N.*`` (gaps allowed)."""
    lead = prefix + "."
    indexes = set()
    for key in p:
        if key.startswith(lead):
            head = key[len(lead):].split(".", 1)[0]
            if head.isdigit():
                indexes.add(int(head))
    return sorted(indexes)


# ── Errors ──────────────────────────────────────────────────


def _va_invalid(message):
    return _error("InvalidParameterValue", message, 400)


def _va_missing_value(message):
    return _error("MissingParameter", message, 400)


def _va_combination(message):
    return _error("InvalidParameterCombination", message, 400)


def _va_unsupported(message):
    return _error("UnsupportedOperation", message, 400)


def _va_missing(*names):
    """MissingParameter naming the absent required members, sorted by name."""
    names = sorted(names)
    if len(names) == 1:
        message = (f"The request must include the {names[0]} parameter. "
                   "Add the required parameter and retry the request.")
    else:
        message = (f"The request must include the following parameters: {', '.join(names)}. "
                   "Add the required parameters and retry the request.")
    return _error("MissingParameter", message, 400)


def _va_require(p, *names):
    absent = [name for name in names if not _va_has_prefix(p, name)]
    return _va_missing(*absent) if absent else None


def _va_bad_id(kind, value, prefix_only=False):
    """Length, then pattern. Some calls hold only the part before the first
    hyphen to the pattern; the others hold the whole id."""
    member, low, high = _VA_ID_MEMBERS[kind]
    if not low <= len(value) <= high:
        return _va_invalid(f"Length of parameter {member} must be between {low} and {high}")
    if not _VA_ID_PATTERN.fullmatch(value.split("-", 1)[0] if prefix_only else value):
        return _va_invalid(f"Value of parameter {member} must match regular expression [a-z0-9-]+")
    return None


def _va_listed_not_found(kind, resource_id):
    """NotFound as the Describe calls (and trust provider calls) word it."""
    return _error(f"InvalidVerifiedAccess{kind}Id.NotFound",
                  f"VerifiedAccess{kind} {_esc(resource_id)} does not exist", 400)


def _va_not_found(kind, resource_id):
    """NotFound as the calls on one resource word it."""
    rtype = {"Instance": "instance", "TrustProvider": "trust-provider",
             "Group": "group", "Endpoint": "endpoint"}[kind]
    return _error(f"InvalidVerifiedAccess{kind}Id.NotFound",
                  f"The verified-access-{rtype} ID '{_esc(resource_id)}' does not exist", 400)


_VA_STORES = {}


def _va_lookup(p, kind, prefix_only=True, listed=False):
    """(record, error) for the id member of ``kind``: format, then existence."""
    value = _p(p, _VA_ID_MEMBERS[kind][0])
    err = _va_bad_id(kind, value, prefix_only=prefix_only)
    if err:
        return None, err
    record = _VA_STORES[kind].get(value)
    if record is None or record.get("Status") == "deleting":
        return None, (_va_listed_not_found if listed else _va_not_found)(kind, value)
    return record, None


# ── Shared request parts ────────────────────────────────────


def _va_kms_key_error(key_arn):
    """AWS looks the key up in KMS; a key ARN MiniStack's KMS doesn't hold is refused."""
    from ministack.services import kms

    parts = key_arn.split(":")
    if key_arn.startswith("arn:") and len(parts) >= 6 and parts[4] != get_account_id():
        return _error("UnauthorizedOperation", "User does not have permission to invoke required action: kms:DescribeKey", 403)
    if key_arn.startswith("arn:") and len(parts) >= 6 and parts[5].startswith("alias/"):
        return _va_invalid("Invalid value for parameter KmsKeyArn")
    # The key is looked up in the caller's region, whatever region the ARN names.
    key = kms._keys.get(key_arn.rsplit("/", 1)[-1]) if key_arn.startswith("arn:") and ":key/" in key_arn else None
    if key is None or (len(parts) >= 6 and parts[3] != get_region()):
        return _va_invalid(f"Could not find the following key: {key_arn}")
    if key.get("KeyState") in ("Disabled", "PendingDeletion"):
        return _va_invalid(f"The provided KMS key {key_arn} is disabled")
    return None


def _va_sse_from(p, current=None):
    """(sse, error) for an optional SseSpecification. Without a key AWS stores
    the customer managed key as disabled."""
    if not _va_has_prefix(p, "SseSpecification"):
        return current or {"CustomerManagedKeyEnabled": False, "KmsKeyArn": ""}, None
    enabled = _p(p, "SseSpecification.CustomerManagedKeyEnabled") == "true"
    key_arn = _p(p, "SseSpecification.KmsKeyArn")
    if not enabled:
        return {"CustomerManagedKeyEnabled": False, "KmsKeyArn": ""}, None
    if not key_arn:
        return None, _va_missing_value("Invalid value for parameter KmsKeyArn")
    err = _va_kms_key_error(key_arn)
    if err:
        return None, err
    return {"CustomerManagedKeyEnabled": True, "KmsKeyArn": key_arn}, None


def _va_sse_xml(sse):
    sse = sse or {}
    return ("<sseSpecification>"
            f"<customerManagedKeyEnabled>{_esc(str(_va_bool(sse.get('CustomerManagedKeyEnabled'))))}</customerManagedKeyEnabled>"
            f"{_va_text('kmsKeyArn', sse.get('KmsKeyArn'))}"
            "</sseSpecification>")


def _va_description_xml(record):
    value = record.get("Description") or ""
    return f"<description>{_esc(value)}</description>" if value else "<description/>"


def _va_tags_xml(resource_id, with_tags):
    # Create and Describe responses carry the tags; the others don't.
    return _tag_set_xml(resource_id) if with_tags else ""


def _va_next_token_xml(token):
    return f"<nextToken>{_esc(str(token))}</nextToken>" if token else ""


def _va_describe(p, kind, bounds, members=(), exclusive=False):
    """Shared Describe* checks, in AWS's order; returns (page, next_token, error). ``bounds`` is AWS's MaxResults range."""
    id_member = _VA_ID_MEMBERS[kind][0]
    ids = _parse_member_list(p, id_member)
    values = [(m, _p(p, _VA_ID_MEMBERS[m][0])) for m in members]
    max_results = _p(p, "MaxResults")
    token = _p(p, "NextToken")
    if max_results and not re.fullmatch(r"-?[0-9]+", max_results):
        return None, None, _va_invalid(f"Invalid integer value {max_results}")
    if ids and token:
        return None, None, _va_combination(f"The parameters {id_member}s and NextToken cannot be used together")
    if ids and max_results:
        return None, None, _va_combination(f"The parameters {id_member}s and MaxResults cannot be used together")
    for value in ids:
        err = _va_bad_id(kind, value)
        if err:
            return None, None, err
    low, high = bounds
    if max_results and not low <= int(max_results) <= high:
        return None, None, _va_invalid(f"The parameter MaxResults must be between {low} and {high}")
    for member, value in values:
        err = value and _va_bad_id(member, value)
        if err:
            return None, None, err
    sent = [_VA_ID_MEMBERS[m][0] for m, value in values if value]
    if exclusive and len(sent) > 1:
        return None, None, _va_combination(f"The parameters {sent[0]} and {sent[1]} cannot be used together")
    records = list(_VA_STORES[kind].values())
    if token and (not token.isdigit() or int(token) > len(records)):
        return None, None, _va_invalid("Next token is invalid")
    for value in ids:
        if value not in _VA_STORES[kind]:
            return None, None, _va_listed_not_found(kind, value)
    for member, value in values:
        if value and value not in _VA_STORES[member]:
            return None, None, _va_listed_not_found(member, value)
    filters = _parse_filters(p)
    selected = [
        r for r in records
        if (not ids or r[id_member] in ids)
        and all(not value or r[_VA_ID_MEMBERS[member][0]] == value for member, value in values)
    ]
    # AWS takes the page first and applies the tag filters to it, so a page
    # can hold fewer than MaxResults records and still carry a NextToken.
    start = int(token) if token else 0
    end = start + int(max_results) if max_results else len(selected)
    page = [r for r in selected[start:end] if _resource_matches_tag_filters(r[id_member], filters)]
    return page, str(end) if end < len(selected) else "", None


# ── Trust providers ────────────────────────────────────────


def _va_trust_provider_condensed_xml(tp, with_description):
    # Only DescribeVerifiedAccessInstances lists the provider's description.
    description = _va_text("description", tp.get("Description")) if with_description else ""
    return ("<item>"
            f"{description}"
            f"{_va_text('deviceTrustProviderType', tp.get('DeviceTrustProviderType'))}"
            f"<trustProviderType>{_esc(str(tp['TrustProviderType']))}</trustProviderType>"
            f"{_va_text('userTrustProviderType', tp.get('UserTrustProviderType'))}"
            f"<verifiedAccessTrustProviderId>{_esc(str(tp['VerifiedAccessTrustProviderId']))}</verifiedAccessTrustProviderId>"
            "</item>")


def _va_trust_provider_xml(tp, tag="verifiedAccessTrustProvider", with_tags=False):
    device = tp.get("DeviceOptions") or {}
    device_xml = ""
    if device:
        device_xml = ("<deviceOptions>"
                      f"{_va_text('publicSigningKeyUrl', device.get('PublicSigningKeyUrl'))}"
                      f"{_va_text('tenantId', device.get('TenantId'))}"
                      "</deviceOptions>")
    oidc = tp.get("OidcOptions") or {}
    oidc_xml = ""
    if oidc:
        # AWS answers the client secret as REDACTED.
        oidc_xml = ("<oidcOptions>"
                    f"{_va_text('authorizationEndpoint', oidc.get('AuthorizationEndpoint'))}"
                    f"{_va_text('clientId', oidc.get('ClientId'))}"
                    f"{_va_text('clientSecret', 'REDACTED' if oidc.get('ClientSecret') else '')}"
                    f"{_va_text('issuer', oidc.get('Issuer'))}"
                    f"{_va_text('scope', oidc.get('Scope'))}"
                    f"{_va_text('tokenEndpoint', oidc.get('TokenEndpoint'))}"
                    f"{_va_text('userInfoEndpoint', oidc.get('UserInfoEndpoint'))}"
                    "</oidcOptions>")
    return (f"<{tag}>"
            f"<creationTime>{_esc(str(tp['CreationTime']))}</creationTime>"
            f"{_va_description_xml(tp)}"
            f"{device_xml}"
            f"{_va_text('deviceTrustProviderType', tp.get('DeviceTrustProviderType'))}"
            f"<lastUpdatedTime>{_esc(str(tp['LastUpdatedTime']))}</lastUpdatedTime>"
            f"{oidc_xml}"
            f"<policyReferenceName>{_esc(tp['PolicyReferenceName'])}</policyReferenceName>"
            f"{_va_sse_xml(tp.get('SseSpecification'))}"
            f"{_va_tags_xml(tp['VerifiedAccessTrustProviderId'], with_tags)}"
            f"<trustProviderType>{_esc(str(tp['TrustProviderType']))}</trustProviderType>"
            f"{_va_text('userTrustProviderType', tp.get('UserTrustProviderType'))}"
            f"<verifiedAccessTrustProviderId>{_esc(str(tp['VerifiedAccessTrustProviderId']))}</verifiedAccessTrustProviderId>"
            f"</{tag}>")


def _va_https_url(value):
    scheme, sep, rest = value.partition("://")
    return scheme == "https" and sep and rest.split("/", 1)[0] != ""


def _va_oidc_error(oidc, required):
    """AWS checks the OIDC members one at a time in its order: present (on
    create), then an HTTPS URL; then the Scope length."""
    for field in _VA_OIDC_FIELDS:
        if required and not oidc.get(field):
            return _va_missing_value(f"Missing required parameter {field} in OidcOptions")
        if field in _VA_OIDC_URL_FIELDS and field in oidc and not _va_https_url(oidc[field]):
            return _va_invalid(f"Parameter {field} in OidcOptions must be a valid HTTPS URL")
    if "Scope" in oidc and not 1 <= len(oidc["Scope"]) <= 256:
        return _va_invalid("Length of parameter Scope in OidcOptions must be between 1 and 256")
    return None


def _va_create_user_provider_error(p, user_type):
    if not user_type:
        return _va_missing_value("Missing UserTrustProviderType parameter required when TrustProviderType is user")
    if user_type not in _VA_USER_TRUST_PROVIDER_TYPES:
        return _va_invalid("The value of userTrustProviderType you provided is not valid")
    if user_type == "iam-identity-center":
        if _va_has_prefix(p, "OidcOptions"):
            return _va_combination("Parameter OidcOptions is not allowed when UserTrustProviderType is iam-identity-center")
        # What AWS answers in an organization without IAM Identity Center;
        # MiniStack emulates no Identity Center instance.
        return _va_invalid("IAM Identity Center is not enabled on your organization")
    if _va_has_prefix(p, "NativeApplicationOidcOptions"):
        return _va_unsupported("MiniStack does not emulate NativeApplicationOidcOptions")
    if not _va_has_prefix(p, "OidcOptions"):
        return _va_missing_value(
            "Missing OidcOptions or NativeApplicationOidcOptions parameter required when UserTrustProviderType is oidc")
    # The OIDC members come before the device members.
    err = _va_oidc_error(_va_struct(p, "OidcOptions", _VA_OIDC_FIELDS), required=True)
    if err:
        return err
    for member in ("DeviceTrustProviderType", "DeviceOptions"):
        if _va_has_prefix(p, member):
            return _va_combination(f"Parameter {member} is not allowed when TrustProviderType is user")
    return None


def _va_create_device_provider_error(p, device_type):
    if device_type and device_type not in _VA_DEVICE_TRUST_PROVIDER_TYPES:
        return _va_invalid("The value of deviceTrustProviderType you provided is not valid")
    if _va_has_prefix(p, "UserTrustProviderType"):
        return _va_combination("Parameter UserTrustProviderType is not allowed when TrustProviderType is device")
    if _va_has_prefix(p, "OidcOptions"):
        return _va_combination("Parameter OidcOptions is not allowed when TrustProviderType is device")
    if not device_type:
        return _va_missing_value("Missing DeviceTrustProviderType parameter required when TrustProviderType is device")
    if not _va_has_prefix(p, "DeviceOptions"):
        return _va_missing_value("Missing DeviceOptions parameter required when TrustProviderType is device")
    if not _p(p, "DeviceOptions.TenantId"):
        return _va_missing_value("Missing required parameter TenantId in DeviceOptions")
    key_url = _p(p, "DeviceOptions.PublicSigningKeyUrl")
    if key_url and device_type in _VA_DEVICE_TYPES_WITHOUT_KEY_URL:
        return _va_invalid(f"Parameter PublicSigningKeyUrl is not allowed when DeviceTrustProviderType is {device_type}")
    if key_url and not _va_https_url(key_url):
        return _va_invalid("Parameter PublicSigningKeyUrl must be a valid HTTPS URL")
    return None


def _create_verified_access_trust_provider(p):
    err = _va_require(p, "TrustProviderType", "PolicyReferenceName")
    if err:
        return err
    tp_type = _p(p, "TrustProviderType")
    if tp_type not in _VA_TRUST_PROVIDER_TYPES:
        return _va_invalid("The value of trustProviderType you provided is not valid")
    policy_ref = _p(p, "PolicyReferenceName")
    if not 1 <= len(policy_ref) <= 32:
        return _va_invalid("Length of parameter PolicyReferenceName must be between 1 and 32")
    if not _VA_POLICY_REFERENCE_RE.fullmatch(policy_ref):
        return _va_invalid("Value of parameter PolicyReferenceName must match regular expression [a-zA-Z_][a-zA-Z0-9_]*")
    user_type = _p(p, "UserTrustProviderType")
    device_type = _p(p, "DeviceTrustProviderType")
    if tp_type == "user":
        err = _va_create_user_provider_error(p, user_type)
    else:
        err = _va_create_device_provider_error(p, device_type)
    if err:
        return err
    sse, err = _va_sse_from(p)
    if err:
        return err
    device = {}
    if tp_type == "device":
        device = _va_struct(p, "DeviceOptions", ("TenantId", "PublicSigningKeyUrl"))
        if device_type in _VA_DEFAULT_KEY_URLS:
            device.setdefault("PublicSigningKeyUrl", _VA_DEFAULT_KEY_URLS[device_type])
    now = _va_now()
    tp_id = _va_id("vatp")
    record = {
        "VerifiedAccessTrustProviderId": tp_id,
        "Description": _p(p, "Description"),
        "TrustProviderType": tp_type,
        "UserTrustProviderType": user_type if tp_type == "user" else "",
        "DeviceTrustProviderType": device_type if tp_type == "device" else "",
        "OidcOptions": _va_struct(p, "OidcOptions", _VA_OIDC_FIELDS) if tp_type == "user" else {},
        "DeviceOptions": device,
        "PolicyReferenceName": policy_ref,
        "CreationTime": now,
        "LastUpdatedTime": now,
        "SseSpecification": sse,
    }
    _va_trust_providers[tp_id] = record
    _parse_tag_specs(p, "verified-access-trust-provider", tp_id)
    return _xml(200, "CreateVerifiedAccessTrustProviderResponse", _va_trust_provider_xml(record, with_tags=True))


def _describe_verified_access_trust_providers(p):
    selected, token, err = _va_describe(p, "TrustProvider", (5, 1000))
    if err:
        return err
    items = "".join(_va_trust_provider_xml(tp, tag="item", with_tags=True) for tp in selected)
    return _xml(200, "DescribeVerifiedAccessTrustProvidersResponse",
                f"<verifiedAccessTrustProviderSet>{items}</verifiedAccessTrustProviderSet>"
                f"{_va_next_token_xml(token)}")


def _modify_verified_access_trust_provider(p):
    err = _va_require(p, "VerifiedAccessTrustProviderId")
    if err:
        return err
    tp, err = _va_lookup(p, "TrustProvider", prefix_only=False, listed=True)
    if err:
        return err
    sse, err = _va_sse_from(p, tp.get("SseSpecification"))
    if err:
        return err
    oidc_update = _va_struct(p, "OidcOptions", _VA_OIDC_FIELDS)
    if tp["TrustProviderType"] == "user":
        err = _va_oidc_error(oidc_update, required=False)
        if err:
            return err
        if _va_has_prefix(p, "DeviceOptions"):
            return _va_invalid("Parameter DeviceOptions is not allowed when TrustProviderType is user")
    if tp["TrustProviderType"] == "device":
        if _va_has_prefix(p, "OidcOptions"):
            return _va_invalid("Parameter OidcOptions is not allowed when TrustProviderType is device")
        if tp["DeviceTrustProviderType"] in _VA_DEVICE_TYPES_WITHOUT_KEY_URL and _va_has_prefix(p, "DeviceOptions"):
            return _va_invalid(
                f"Parameter DeviceOptions is not allowed when DeviceTrustProviderType is {tp['DeviceTrustProviderType']}")
    if _va_has_prefix(p, "NativeApplicationOidcOptions"):
        return _va_unsupported("MiniStack does not emulate NativeApplicationOidcOptions")
    if oidc_update:
        tp["OidcOptions"] = {**tp["OidcOptions"], **oidc_update}
    device_update = _va_struct(p, "DeviceOptions", ("PublicSigningKeyUrl",))
    if device_update and not _va_https_url(device_update["PublicSigningKeyUrl"]):
        return _va_invalid("Parameter PublicSigningKeyUrl must be a valid HTTPS URL")
    if device_update:
        tp["DeviceOptions"] = {**tp["DeviceOptions"], **device_update}
    if "Description" in p:
        tp["Description"] = _p(p, "Description")
    tp["SseSpecification"] = sse
    # AWS answers with the time from before the change; the next read has the new one.
    body = _va_trust_provider_xml(tp)
    tp["LastUpdatedTime"] = _va_now()
    return _xml(200, "ModifyVerifiedAccessTrustProviderResponse", body)


def _va_instance_of(tp_id):
    return next((inst for inst in _va_instances.values() if tp_id in inst["TrustProviderIds"]), None)


def _delete_verified_access_trust_provider(p):
    err = _va_require(p, "VerifiedAccessTrustProviderId")
    if err:
        return err
    tp, err = _va_lookup(p, "TrustProvider", prefix_only=False, listed=True)
    if err:
        return err
    if _va_instance_of(tp["VerifiedAccessTrustProviderId"]):
        return _va_invalid("VerifiedAccessTrustProvider has existing attachments. "
                           "Please remove all VerifiedAccessTrustProvider attachments before deleting.")
    body = _va_trust_provider_xml(tp)
    _va_trust_providers.pop(tp["VerifiedAccessTrustProviderId"], None)
    _tags.pop(tp["VerifiedAccessTrustProviderId"], None)
    return _xml(200, "DeleteVerifiedAccessTrustProviderResponse", body)


# ── Instances ──────────────────────────────────────────────


def _va_instance_xml(inst, tag="verifiedAccessInstance", with_tags=False):
    providers = "".join(
        _va_trust_provider_condensed_xml(_va_trust_providers[tp_id], with_description=with_tags and tag == "item")
        for tp_id in inst["TrustProviderIds"] if tp_id in _va_trust_providers
    )
    return (f"<{tag}>"
            f"<creationTime>{_esc(str(inst['CreationTime']))}</creationTime>"
            f"{_va_description_xml(inst)}"
            f"<fipsEnabled>{_esc(str(_va_bool(inst.get('FipsEnabled'))))}</fipsEnabled>"
            f"<lastUpdatedTime>{_esc(str(inst['LastUpdatedTime']))}</lastUpdatedTime>"
            f"{_va_tags_xml(inst['VerifiedAccessInstanceId'], with_tags)}"
            f"<verifiedAccessInstanceId>{_esc(str(inst['VerifiedAccessInstanceId']))}</verifiedAccessInstanceId>"
            f"<verifiedAccessTrustProviderSet>{providers}</verifiedAccessTrustProviderSet>"
            f"</{tag}>")


def _create_verified_access_instance(p):
    if _va_has_prefix(p, "CidrEndpointsCustomSubDomain"):
        return _va_unsupported(_VA_UNSUPPORTED_CIDR_SUBDOMAIN)
    now = _va_now()
    inst_id = _va_id("vai")
    record = {
        "VerifiedAccessInstanceId": inst_id,
        "Description": _p(p, "Description"),
        "TrustProviderIds": [],
        "CreationTime": now,
        "LastUpdatedTime": now,
        "FipsEnabled": _p(p, "FIPSEnabled") == "true",
        "AccessLogs": None,
    }
    _va_instances[inst_id] = record
    _parse_tag_specs(p, "verified-access-instance", inst_id)
    return _xml(200, "CreateVerifiedAccessInstanceResponse", _va_instance_xml(record, with_tags=True))


def _describe_verified_access_instances(p):
    selected, token, err = _va_describe(p, "Instance", (5, 200))
    if err:
        return err
    items = "".join(_va_instance_xml(inst, tag="item", with_tags=True) for inst in selected)
    return _xml(200, "DescribeVerifiedAccessInstancesResponse",
                f"<verifiedAccessInstanceSet>{items}</verifiedAccessInstanceSet>"
                f"{_va_next_token_xml(token)}")


def _modify_verified_access_instance(p):
    err = _va_require(p, "VerifiedAccessInstanceId")
    if err:
        return err
    inst, err = _va_lookup(p, "Instance")
    if err:
        return err
    if _va_has_prefix(p, "CidrEndpointsCustomSubDomain"):
        return _va_unsupported(_VA_UNSUPPORTED_CIDR_SUBDOMAIN)
    if "Description" in p:
        inst["Description"] = _p(p, "Description")
    inst["LastUpdatedTime"] = _va_now()
    return _xml(200, "ModifyVerifiedAccessInstanceResponse", _va_instance_xml(inst))


def _delete_verified_access_instance(p):
    err = _va_require(p, "VerifiedAccessInstanceId")
    if err:
        return err
    inst, err = _va_lookup(p, "Instance")
    if err:
        return err
    inst_id = inst["VerifiedAccessInstanceId"]
    if any(ep["VerifiedAccessInstanceId"] == inst_id for ep in _va_live_endpoints()):
        return _va_invalid(f"VerifiedAccessInstance {inst_id} is not empty. "
                           "Please remove all VerifiedAccessEndpoints before deleting.")
    if inst["TrustProviderIds"]:
        return _va_invalid(f"{inst_id} has existing attachments. "
                           "Remove all VerifiedAccessTrustProvider attachments before deleting.")
    body = _va_instance_xml(inst)
    _va_drop_endpoints(lambda ep: ep["VerifiedAccessInstanceId"] != inst_id)
    _va_instances.pop(inst_id, None)
    _tags.pop(inst_id, None)
    return _xml(200, "DeleteVerifiedAccessInstanceResponse", body)


def _va_attachment_args(p, detach):
    """(instance, provider, error): each well-formed id is looked up first, then a malformed one is reported."""
    err = _va_require(p, "VerifiedAccessInstanceId", "VerifiedAccessTrustProviderId")
    if err:
        return None, None, err
    inst_id = _p(p, "VerifiedAccessInstanceId")
    tp_id = _p(p, "VerifiedAccessTrustProviderId")
    inst_bad = _va_bad_id("Instance", inst_id, prefix_only=True)
    tp_bad = _va_bad_id("TrustProvider", tp_id, prefix_only=not detach)
    inst = _va_instances.get(inst_id)
    if not inst_bad and inst is None:
        return None, None, _va_not_found("Instance", inst_id)
    tp = _va_trust_providers.get(tp_id)
    if not tp_bad and tp is None:
        not_found = _va_listed_not_found if detach else _va_not_found
        return None, None, not_found("TrustProvider", tp_id)
    if inst_bad or tp_bad:
        return None, None, tp_bad or inst_bad
    return inst, tp, None


def _va_user_provider_locked(inst, tp):
    """A user trust provider can't be attached or detached while the instance has groups."""
    if tp["TrustProviderType"] != "user":
        return None
    inst_id = inst["VerifiedAccessInstanceId"]
    if any(g["VerifiedAccessInstanceId"] == inst_id for g in _va_groups.values()):
        return _error("VerifiedAccessGroupAttachmentExists",
                      f"VerifiedAccessInstance {inst_id} is not empty. Please remove all VerifiedAccessGroups "
                      "before attaching or detaching a VerifiedAccessTrustProvider with TrustProviderType user", 400)
    return None


def _attach_verified_access_trust_provider(p):
    inst, tp, err = _va_attachment_args(p, detach=False)
    if err:
        return err
    tp_id = tp["VerifiedAccessTrustProviderId"]
    err = _va_user_provider_locked(inst, tp)
    if err:
        return err
    # AWS names the instance in the request, also when another instance holds the provider.
    if _va_instance_of(tp_id):
        return _error("VerifiedAccessTrustProviderAttachmentLimitExceeded",
                      f"VerifiedAccessTrustProvider {tp_id} is already attached to "
                      f"VerifiedAccessInstance {inst['VerifiedAccessInstanceId']}", 400)
    if tp["TrustProviderType"] == "user" and any(
            _va_trust_providers.get(other, {}).get("TrustProviderType") == "user" for other in inst["TrustProviderIds"]):
        return _error("VerifiedAccessTrustProviderAttachmentLimitExceeded",
                      "Cannot have more than 1 VerifiedAccessTrustProvider with TrustProviderType user "
                      "attached to a VerifiedAccessInstance", 400)
    inst["TrustProviderIds"].append(tp_id)
    if tp["TrustProviderType"] == "device":
        inst["HadDeviceProvider"] = True
    # As on Modify, the response carries the times from before the change.
    body = _va_trust_provider_xml(tp) + _va_instance_xml(inst)
    inst["LastUpdatedTime"] = tp["LastUpdatedTime"] = _va_now()
    return _xml(200, "AttachVerifiedAccessTrustProviderResponse", body)


def _detach_verified_access_trust_provider(p):
    inst, tp, err = _va_attachment_args(p, detach=True)
    if err:
        return err
    tp_id = tp["VerifiedAccessTrustProviderId"]
    inst_id = inst["VerifiedAccessInstanceId"]
    err = _va_user_provider_locked(inst, tp)
    if err:
        return err
    if tp_id not in inst["TrustProviderIds"]:
        return _va_invalid(f"Trust provider {tp_id} is not attached to instance {inst_id}")
    inst["TrustProviderIds"].remove(tp_id)
    body = _va_trust_provider_xml(tp) + _va_instance_xml(inst)
    inst["LastUpdatedTime"] = tp["LastUpdatedTime"] = _va_now()
    return _xml(200, "DetachVerifiedAccessTrustProviderResponse", body)


# ── Instance logging configuration ─────────────────────────


def _va_default_access_logs():
    return {
        "S3": {"Enabled": False},
        "CloudWatchLogs": {"Enabled": False},
        "KinesisDataFirehose": {"Enabled": False},
        "LogVersion": _VA_DEFAULT_LOG_VERSION,
        "IncludeTrustContext": False,
    }


def _va_logging_xml(inst, tag="loggingConfiguration"):
    logs = inst.get("AccessLogs") or _va_default_access_logs()

    def dest_xml(name, xml_tag, fields):
        # An enabled destination reports a successful delivery, as AWS does
        # for a destination that exists; a disabled one reports only that.
        dest = logs[name]
        if not dest.get("Enabled"):
            return f"<{xml_tag}><enabled>false</enabled></{xml_tag}>"
        parts = [(x, _va_text(x, dest.get(k))) for k, x in fields]
        parts += [("deliveryStatus", "<deliveryStatus><code>success</code></deliveryStatus>"),
                  ("enabled", "<enabled>true</enabled>")]
        return f"<{xml_tag}>" + "".join(xml for _, xml in sorted(parts)) + f"</{xml_tag}>"

    return (f"<{tag}>"
            "<accessLogs>"
            + dest_xml("CloudWatchLogs", "cloudWatchLogs", (("LogGroup", "logGroup"),))
            + f"<includeTrustContext>{_esc(str(_va_bool(logs['IncludeTrustContext'])))}</includeTrustContext>"
            + dest_xml("KinesisDataFirehose", "kinesisDataFirehose", (("DeliveryStream", "deliveryStream"),))
            + f"<logVersion>{_esc(logs['LogVersion'])}</logVersion>"
            + dest_xml("S3", "s3", (("BucketName", "bucketName"), ("BucketOwner", "bucketOwner"),
                                    ("Prefix", "prefix")))
            + "</accessLogs>"
            f"<verifiedAccessInstanceId>{_esc(str(inst['VerifiedAccessInstanceId']))}</verifiedAccessInstanceId>"
            f"</{tag}>")


def _va_log_destination_exists(name, value):
    """AWS checks that the bucket, log group or delivery stream exists."""
    if name == "S3":
        from ministack.services import s3

        return value in s3._buckets
    if name == "CloudWatchLogs":
        from ministack.services import cloudwatch_logs

        return value in cloudwatch_logs._log_groups
    from ministack.services import firehose

    return value in firehose._streams


def _modify_verified_access_instance_logging_configuration(p):
    err = _va_require(p, "VerifiedAccessInstanceId", "AccessLogs")
    if err:
        return err
    inst, err = _va_lookup(p, "Instance")
    if err:
        return err
    updates = {}
    for name, needed, fields in _VA_LOG_DESTINATIONS:
        prefix = f"AccessLogs.{name}"
        if not _va_has_prefix(p, prefix):
            continue
        enabled = _p(p, f"{prefix}.Enabled") == "true"
        values = _va_struct(p, prefix, fields)
        if not enabled:
            for field in fields:
                if field in values:
                    return _va_combination(f"The parameter {prefix}.{field} cannot be used "
                                           f"when {prefix}.Enabled is false")
            updates[name] = {"Enabled": False}
            continue
        if needed not in values:
            return _va_missing_value(f"Missing required parameter {prefix}.{needed}")
        updates[name] = {"Enabled": True, **values}
    version = _p(p, "AccessLogs.LogVersion").lower() or _VA_DEFAULT_LOG_VERSION
    if version not in _VA_LOG_VERSIONS:
        return _va_invalid("Invalid value for parameter LogVersion")
    include_trust = _p(p, "AccessLogs.IncludeTrustContext") == "true"
    if include_trust and version == "ocsf-0.1":
        return _va_combination("The LogVersion ocsf-0.1 is not compatible with IncludeTrustContext true")
    for name, needed, _ in _VA_LOG_DESTINATIONS:
        dest = updates.get(name)
        if dest and dest["Enabled"] and not _va_log_destination_exists(name, dest[needed]):
            return _error("LogDestinationNotFound",
                          f"Log destination resource identified by AccessLogs.{name}.{needed} was not found", 400)
        # A bucket that exists, named as another account's, is refused.
        if dest and dest["Enabled"] and dest.get("BucketOwner", get_account_id()) != get_account_id():
            return _error("LogDestinationPermissionIssue",
                          f"User does not have permission to configure log destination resource identified by "
                          f"AccessLogs.{name}.{needed} for log delivery", 400)
    logs = copy.deepcopy(inst.get("AccessLogs") or _va_default_access_logs())
    for name, dest in updates.items():
        if name == "S3" and dest["Enabled"]:
            dest.setdefault("BucketOwner", get_account_id())
        logs[name] = dest
    # LogVersion and IncludeTrustContext fall back to their defaults when a
    # request leaves them out; destinations it leaves out are kept.
    logs["LogVersion"] = version
    logs["IncludeTrustContext"] = include_trust
    inst["AccessLogs"] = logs
    inst["LastUpdatedTime"] = _va_now()
    return _xml(200, "ModifyVerifiedAccessInstanceLoggingConfigurationResponse", _va_logging_xml(inst))


def _describe_verified_access_instance_logging_configurations(p):
    selected, token, err = _va_describe(p, "Instance", (1, 10))
    if err:
        return err
    items = "".join(_va_logging_xml(inst, tag="item") for inst in selected)
    # This Describe lists nextToken first.
    return _xml(200, "DescribeVerifiedAccessInstanceLoggingConfigurationsResponse",
                f"{_va_next_token_xml(token)}<loggingConfigurationSet>{items}</loggingConfigurationSet>")


# ── Groups ─────────────────────────────────────────────────


def _va_group_xml(group, tag="verifiedAccessGroup", with_tags=False):
    return (f"<{tag}>"
            f"<creationTime>{_esc(str(group['CreationTime']))}</creationTime>"
            f"{_va_text('deletionTime', group.get('DeletionTime'))}"
            f"{_va_description_xml(group)}"
            f"<lastUpdatedTime>{_esc(str(group['LastUpdatedTime']))}</lastUpdatedTime>"
            f"<owner>{_esc(str(group['Owner']))}</owner>"
            f"{_va_sse_xml(group.get('SseSpecification'))}"
            f"{_va_tags_xml(group['VerifiedAccessGroupId'], with_tags)}"
            f"<verifiedAccessGroupArn>{_esc(str(group['VerifiedAccessGroupArn']))}</verifiedAccessGroupArn>"
            f"<verifiedAccessGroupId>{_esc(str(group['VerifiedAccessGroupId']))}</verifiedAccessGroupId>"
            f"<verifiedAccessInstanceId>{_esc(str(group['VerifiedAccessInstanceId']))}</verifiedAccessInstanceId>"
            f"</{tag}>")


def _create_verified_access_group(p):
    err = _va_require(p, "VerifiedAccessInstanceId")
    if err:
        return err
    inst, err = _va_lookup(p, "Instance")
    if err:
        return err
    inst_id = inst["VerifiedAccessInstanceId"]
    sse, err = _va_sse_from(p)
    if err:
        return err
    if not inst["TrustProviderIds"]:
        return _va_invalid(f"Must attach a TrustProvider to Instance {inst_id} before you can create a Group")
    if not any(_va_trust_providers.get(tp_id, {}).get("TrustProviderType") == "user" for tp_id in inst["TrustProviderIds"]):
        return _va_invalid(f"Must attach a 'user' TrustProvider to Instance {inst_id} before you can create a Group")
    now = _va_now()
    group_id = _va_id("vagr")
    policy = _p(p, "PolicyDocument")
    record = {
        "VerifiedAccessGroupId": group_id,
        "VerifiedAccessInstanceId": inst_id,
        "Description": _p(p, "Description"),
        "Owner": get_account_id(),
        "VerifiedAccessGroupArn": f"arn:aws:ec2:{get_region()}:{get_account_id()}:verified-access-group/{group_id}",
        "CreationTime": now,
        "LastUpdatedTime": now,
        "SseSpecification": sse,
        "PolicyEnabled": bool(policy),
        "PolicyDocument": policy,
    }
    _va_groups[group_id] = record
    _parse_tag_specs(p, "verified-access-group", group_id)
    return _xml(200, "CreateVerifiedAccessGroupResponse", _va_group_xml(record, with_tags=True))


def _describe_verified_access_groups(p):
    selected, token, err = _va_describe(p, "Group", (5, 200), members=("Instance",))
    if err:
        return err
    items = "".join(_va_group_xml(group, tag="item", with_tags=True) for group in selected)
    return _xml(200, "DescribeVerifiedAccessGroupsResponse",
                f"<verifiedAccessGroupSet>{items}</verifiedAccessGroupSet>"
                f"{_va_next_token_xml(token)}")


def _modify_verified_access_group(p):
    err = _va_require(p, "VerifiedAccessGroupId")
    if err:
        return err
    moving = _va_has_prefix(p, "VerifiedAccessInstanceId")
    if not moving:
        group, err = _va_lookup(p, "Group")
        if err:
            return err
    else:
        # AWS looks up the target instance, then the group, before it reports
        # a malformed id.
        inst_id, group_id = _p(p, "VerifiedAccessInstanceId"), _p(p, "VerifiedAccessGroupId")
        inst_bad = _va_bad_id("Instance", inst_id, prefix_only=True)
        group_bad = _va_bad_id("Group", group_id, prefix_only=True)
        inst = _va_instances.get(inst_id)
        if not inst_bad and inst is None:
            return _va_not_found("Instance", inst_id)
        group = _va_groups.get(group_id)
        if not group_bad and group is None:
            return _va_not_found("Group", group_id)
        if group_bad or inst_bad:
            return group_bad or inst_bad
    if moving:
        group_id = group["VerifiedAccessGroupId"]
        if inst["VerifiedAccessInstanceId"] != group["VerifiedAccessInstanceId"] and any(
                ep["VerifiedAccessGroupId"] == group_id for ep in _va_live_endpoints()):
            return _va_invalid(f"VerifiedAccessGroup {group_id} is not empty. "
                               "Please remove all VerifiedAccessEndpoints before changing VerifiedAccessInstanceId.")
        group["VerifiedAccessInstanceId"] = inst["VerifiedAccessInstanceId"]
    if "Description" in p:
        group["Description"] = _p(p, "Description")
    if moving:
        # A move answers with the time from before the change.
        body = _va_group_xml(group)
        group["LastUpdatedTime"] = _va_now()
        return _xml(200, "ModifyVerifiedAccessGroupResponse", body)
    group["LastUpdatedTime"] = _va_now()
    return _xml(200, "ModifyVerifiedAccessGroupResponse", _va_group_xml(group))


def _delete_verified_access_group(p):
    err = _va_require(p, "VerifiedAccessGroupId")
    if err:
        return err
    group, err = _va_lookup(p, "Group")
    if err:
        return err
    group_id = group["VerifiedAccessGroupId"]
    if any(ep["VerifiedAccessGroupId"] == group_id for ep in _va_live_endpoints()):
        return _va_invalid(f"VerifiedAccessGroup {group_id} is not empty. "
                           "Please remove all VerifiedAccessEndpoints before deleting.")
    body = _va_group_xml(dict(group, DeletionTime=_va_now()))
    _va_drop_endpoints(lambda ep: ep["VerifiedAccessGroupId"] != group_id)
    _va_groups.pop(group_id, None)
    _tags.pop(group_id, None)
    return _xml(200, "DeleteVerifiedAccessGroupResponse", body)


def _va_get_policy_xml(record):
    body = f"<policyEnabled>{_esc(str(_va_bool(record.get('PolicyEnabled'))))}</policyEnabled>"
    return body + _va_text("policyDocument", record.get("PolicyDocument"))


def _va_modify_policy(record, p):
    """A document needs PolicyEnabled=true and vice versa; disabling drops the document."""
    enabled = _p(p, "PolicyEnabled")
    has_document = "PolicyDocument" in p
    if enabled == "true" and not has_document:
        return _va_missing_value("Policy Document must be provided when Policy Enabled is true")
    if has_document and enabled != "true":
        return _va_invalid("Policy Document cannot be provided when Policy Enabled is false or missing")
    sse, err = _va_sse_from(p, record.get("SseSpecification"))
    if err:
        return err
    if enabled == "true":
        record["PolicyEnabled"], record["PolicyDocument"] = True, _p(p, "PolicyDocument")
    elif enabled == "false":
        record["PolicyEnabled"], record["PolicyDocument"] = False, ""
    record["SseSpecification"] = sse
    record["LastUpdatedTime"] = _va_now()
    return None


def _va_modify_policy_xml(record):
    return (f"{_va_text('policyDocument', record.get('PolicyDocument'))}"
            f"<policyEnabled>{_esc(str(_va_bool(record.get('PolicyEnabled'))))}</policyEnabled>"
            f"{_va_sse_xml(record.get('SseSpecification'))}")


def _get_verified_access_group_policy(p):
    err = _va_require(p, "VerifiedAccessGroupId")
    if err:
        return err
    group, err = _va_lookup(p, "Group")
    if err:
        return err
    return _xml(200, "GetVerifiedAccessGroupPolicyResponse", _va_get_policy_xml(group))


def _modify_verified_access_group_policy(p):
    err = _va_require(p, "VerifiedAccessGroupId")
    if err:
        return err
    group, err = _va_lookup(p, "Group")
    if err:
        return err
    err = _va_modify_policy(group, p)
    if err:
        return err
    return _xml(200, "ModifyVerifiedAccessGroupPolicyResponse", _va_modify_policy_xml(group))


# ── Endpoints ──────────────────────────────────────────────


def _va_member_items(values):
    return "".join(f"<item>{_esc(v)}</item>" for v in values) if values else ""


def _va_target_options_xml(tag, opts, arn_key, arn_tag):
    if opts is None:
        return ""
    subnet_xml = (f"<subnetIdSet>{_va_member_items(opts.get('SubnetIds'))}</subnetIdSet>"
                  if "SubnetIds" in opts else "")
    return (f"<{tag}>"
            f"{_va_text(arn_tag, opts.get(arn_key))}"
            f"{_va_text('port', opts.get('Port'))}"
            f"{_va_text('protocol', opts.get('Protocol'))}"
            f"{subnet_xml}"
            f"</{tag}>")


def _va_endpoint_xml(ep, tag="verifiedAccessEndpoint", with_tags=False):
    return (f"<{tag}>"
            f"{_va_text('applicationDomain', ep.get('ApplicationDomain'))}"
            f"<attachmentType>{_esc(str(ep['AttachmentType']))}</attachmentType>"
            f"<creationTime>{_esc(str(ep['CreationTime']))}</creationTime>"
            f"{_va_description_xml(ep)}"
            f"{_va_text('deviceValidationDomain', ep.get('DeviceValidationDomain') if _va_has_device_provider(ep) else '')}"
            f"{_va_text('domainCertificateArn', ep.get('DomainCertificateArn'))}"
            f"{_va_text('endpointDomain', ep.get('EndpointDomain'))}"
            f"<endpointType>{_esc(str(ep['EndpointType']))}</endpointType>"
            f"<lastUpdatedTime>{_esc(str(ep['LastUpdatedTime']))}</lastUpdatedTime>"
            f"{_va_target_options_xml('loadBalancerOptions', ep.get('LoadBalancerOptions'), 'LoadBalancerArn', 'loadBalancerArn')}"
            f"{_va_target_options_xml('networkInterfaceOptions', ep.get('NetworkInterfaceOptions'), 'NetworkInterfaceId', 'networkInterfaceId')}"
            f"<securityGroupIdSet>{_va_member_items(ep.get('SecurityGroupIds'))}</securityGroupIdSet>"
            f"{_va_sse_xml(ep.get('SseSpecification'))}"
            f"<status><code>{_esc(str(ep['Status']))}</code></status>"
            f"{_va_tags_xml(ep['VerifiedAccessEndpointId'], with_tags)}"
            f"<verifiedAccessEndpointId>{_esc(str(ep['VerifiedAccessEndpointId']))}</verifiedAccessEndpointId>"
            f"<verifiedAccessGroupId>{_esc(str(ep['VerifiedAccessGroupId']))}</verifiedAccessGroupId>"
            f"<verifiedAccessInstanceId>{_esc(str(ep['VerifiedAccessInstanceId']))}</verifiedAccessInstanceId>"
            f"</{tag}>")


def _va_has_device_provider(ep):
    """AWS lists the device validation domain once the endpoint's instance has had a
    device trust provider, and keeps it after the provider is detached."""
    return bool((_va_instances.get(ep["VerifiedAccessInstanceId"]) or {}).get("HadDeviceProvider"))


def _va_live_endpoints():
    """Endpoints that are not being deleted; AWS lets a group with only
    deleting endpoints be deleted."""
    return [ep for ep in _va_endpoints.values() if ep["Status"] != "deleting"]


def _va_settle(ep):
    """MiniStack applies a change at once, so the next read after pending/updating is active."""
    if ep["Status"] in ("pending", "updating"):
        ep["Status"] = "active"


def _va_certificate_error(cert_arn, domain):
    """The certificate must be in ACM and name the application domain."""
    from ministack.services import acm

    cert = acm._certificates.get(cert_arn)
    if cert is None:
        return _va_invalid("The CertificateArn is invalid")
    if cert.get("Status") != "ISSUED":
        return _va_invalid("The DomainCertificateArn provided in the request is not in ISSUED state.")
    # An imported body ACM could not parse carries a synthetic name.
    if cert.get("Type") == "IMPORTED" and cert.get("DomainName", "").endswith(".invalid"):
        return None
    names = cert.get("SubjectAlternativeNames") or [cert.get("DomainName", "")]
    # A wildcard name covers one label: *.example.com covers web.example.com,
    # not example.com or a.b.example.com.
    wildcard = "*." + domain.split(".", 1)[1] if "." in domain else ""
    if domain not in names and wildcard not in names:
        return _va_invalid("The ApplicationDomain provided is not present in the DomainCertificateArn "
                           "provided in the request.")
    return None


def _va_load_balancer_exists(arn):
    from ministack.services import alb

    return arn in alb._lbs


_VA_ENDPOINT_PROTOCOLS = ("http", "https", "tcp")
_VA_PREFIX_RE = re.compile(r"[A-Za-z0-9_](?:[A-Za-z0-9_-]*[A-Za-z0-9_])?")


def _va_options_value_error(p, prefix, xml_prefix, tcp=True):
    """Protocol and port values; on create, PortRanges only with tcp, which takes no Port."""
    protocol = _p(p, f"{prefix}.Protocol")
    port = _p(p, f"{prefix}.Port")
    bad = []
    if protocol and protocol not in _VA_ENDPOINT_PROTOCOLS:
        bad.append(f"The value of {xml_prefix}.protocol you provided is not valid")
    if port and (not port.isdigit() or not 1 <= int(port) <= 65535):
        bad.append(f"The value of {xml_prefix}.port you provided is not valid")
    if bad:
        return _va_invalid("; ".join(bad))
    if tcp and protocol != "tcp" and _va_indexed(p, f"{prefix}.PortRange"):
        # Before the missing members and every existence check.
        return _va_invalid("Parameter PortRanges is not currently supported for the operation")
    if tcp and protocol == "tcp":
        if port:
            name = "LoadBalancerOptions" if prefix == "LoadBalancerOptions" else "EniOptions"
            return _va_invalid(f"Parameter port in {name} is not supported with 'tcp' protocol")
        if not _va_indexed(p, f"{prefix}.PortRange"):
            if prefix == "LoadBalancerOptions":
                return _va_missing_value("PortRanges must be provided in LoadBalancerOptions")
            # A network-interface endpoint reports its missing id first.
            if not _p(p, "NetworkInterfaceOptions.NetworkInterfaceId"):
                return _va_missing_value("Missing required parameter NetworkInterfaceId")
            return _va_missing_value("Missing required parameter PortRanges")
    return None


def _va_endpoint_type_error(p, endpoint_type):
    """The endpoint type's own options: present, alone and complete."""
    if endpoint_type in ("rds", "cidr"):
        key = "RdsOptions" if endpoint_type == "rds" else "CidrOptions"
        if not _va_has_prefix(p, key):
            return _va_missing_value(f"Missing required parameter {key}")
        return _va_unsupported(f"MiniStack does not emulate {endpoint_type} Verified Access endpoints")
    own, other = (("LoadBalancerOptions", "NetworkInterfaceOptions") if endpoint_type == "load-balancer"
                  else ("NetworkInterfaceOptions", "LoadBalancerOptions"))
    if not _va_has_prefix(p, own):
        return _va_missing_value(f"{own} must be provided if endpoint type {endpoint_type} is specified")
    if _va_has_prefix(p, other):
        return _va_combination(f"{other} cannot be provided if endpoint type {endpoint_type} is specified")
    # AWS names EniOptions here for both endpoint types.
    if not _p(p, f"{own}.Protocol"):
        return _va_missing_value("Missing required parameter protocol in EniOptions")
    xml_prefix = "loadBalancerOptions" if endpoint_type == "load-balancer" else "networkInterfaceOptions"
    err = _va_options_value_error(p, own, xml_prefix)
    if err:
        return err
    tcp = _p(p, f"{own}.Protocol") == "tcp"
    if endpoint_type == "load-balancer":
        # A tcp load balancer endpoint takes no Port, and AWS doesn't ask it for subnets.
        for member in (("LoadBalancerArn",) if tcp else ("Port", "SubnetId", "LoadBalancerArn")):
            if not _va_has_prefix(p, f"LoadBalancerOptions.{member}"):
                name = "SubnetIds" if member == "SubnetId" else member
                return _va_missing_value(f"{name} must be provided in LoadBalancerOptions")
    elif not _p(p, "NetworkInterfaceOptions.NetworkInterfaceId"):
        return _va_missing_value("Missing required parameter NetworkInterfaceId")
    return None


def _va_subnets_error(options):
    if any(subnet not in _subnets for subnet in options.get("SubnetIds", [])):
        return _va_invalid("Invalid value for parameter SubnetIds")
    return None


def _va_parse_target_options(p, prefix, arn_key=None):
    opts = _va_struct(p, prefix, ("Protocol", "Port") + ((arn_key,) if arn_key else ()))
    subnets = _parse_member_list(p, f"{prefix}.SubnetId")
    if subnets:
        opts["SubnetIds"] = subnets
    return opts


def _create_verified_access_endpoint(p):
    group_id = _p(p, "VerifiedAccessGroupId")
    if not group_id:
        return _va_missing_value("Missing required parameter VerifiedAccessGroupId")
    group, err = _va_lookup(p, "Group")
    if err:
        return err
    endpoint_type, attachment_type = _p(p, "EndpointType"), _p(p, "AttachmentType")
    # Values AWS refuses are reported together, before a missing member.
    bad = [f"The value of {name} you provided is not valid"
           for name, value, allowed in (("endpointType", endpoint_type, _VA_ENDPOINT_TYPES),
                                        ("attachmentType", attachment_type, _VA_ATTACHMENT_TYPES))
           if value and value not in allowed]
    if bad:
        return _va_invalid("; ".join(bad))
    for member, value in (("EndpointType", endpoint_type), ("AttachmentType", attachment_type)):
        if not value:
            return _va_missing_value(f"Required parameter {member} was empty or null in the request")
    err = _va_endpoint_type_error(p, endpoint_type)
    if err:
        return err
    if endpoint_type == "load-balancer":
        options = _va_parse_target_options(p, "LoadBalancerOptions", "LoadBalancerArn")
        err = _va_subnets_error(options)
        if err:
            return err
        if not _va_load_balancer_exists(options["LoadBalancerArn"]):
            return _va_invalid("The LoadBalancerArn is invalid")
    else:
        options = _va_parse_target_options(p, "NetworkInterfaceOptions", "NetworkInterfaceId")
        if options["NetworkInterfaceId"] not in _network_interfaces:
            return _va_invalid("NetworkInterfaceId is invalid")
    security_groups = _parse_member_list(p, "SecurityGroupId")
    if any(sg not in _security_groups for sg in security_groups):
        return _va_invalid("The Security Group Ids are invalid")
    inst_id = group["VerifiedAccessInstanceId"]
    if options.get("Protocol") == "tcp":
        if not security_groups:
            return _va_missing_value("Security Group Ids must be provided if attachment type vpc is selected")
        # MiniStack emulates no NativeApplicationOidcOptions provider, so a tcp endpoint is never possible.
        return _va_invalid("TCP based endpoints require a TrustProvider with NativeApplicationOidcOptions to be "
                           "attached to the instance.")
    for member in ("DomainCertificateArn", "ApplicationDomain", "EndpointDomainPrefix"):
        if not _p(p, member):
            return _va_missing_value(f"Missing required parameter {member}")
    prefix = _p(p, "EndpointDomainPrefix")
    if not _VA_PREFIX_RE.fullmatch(prefix):
        return _va_invalid("The EndpointDomainPrefix provided in the request contains unsupported characters")
    if len(prefix) > 20:
        return _va_invalid("Provided EndpointDomainPrefix exceeds max character limit of 20 characters")
    domain = _p(p, "ApplicationDomain")
    err = _va_certificate_error(_p(p, "DomainCertificateArn"), domain)
    if err:
        return err
    if not security_groups:
        return _va_missing_value("Security Group Ids must be provided if attachment type vpc is selected")
    # The group's instance (which may be gone, or hold only device providers
    # after a move) needs an OIDC provider.
    inst = _va_instances.get(inst_id) or {}
    if not any(_va_trust_providers.get(tp_id, {}).get("UserTrustProviderType") == "oidc"
               for tp_id in inst.get("TrustProviderIds", [])):
        return _va_invalid("HTTP/HTTPS based endpoints require a TrustProvider with OidcOptions to be attached to the instance.")
    if any(ep["VerifiedAccessInstanceId"] == inst_id and ep["ApplicationDomain"] == domain
           for ep in _va_live_endpoints()):
        return _va_invalid(f"ApplicationDomain provided is already in use by another endpoint in "
                           f"VerifiedAccessInstance {inst_id}. ApplicationDomain must be unique within a "
                           "Verified Access Instance.")
    policy = _p(p, "PolicyDocument")
    sse, err = _va_sse_from(p)
    if err:
        return err
    now = _va_now()
    ep_id = _va_id("vae")
    edge = _va_hex17()
    host = f"{prefix}.edge-{edge}.{inst_id}.prod.verified-access.{get_region()}"
    # One device validation id per instance, shared by its endpoints.
    validation_id = _va_instances[inst_id].setdefault("DeviceValidationId", _va_hex17())
    record = {
        "VerifiedAccessInstanceId": inst_id,
        "VerifiedAccessGroupId": group["VerifiedAccessGroupId"],
        "VerifiedAccessEndpointId": ep_id,
        "ApplicationDomain": domain,
        "EndpointType": endpoint_type,
        "AttachmentType": _p(p, "AttachmentType"),
        "DomainCertificateArn": _p(p, "DomainCertificateArn"),
        "EndpointDomain": f"{host}.amazonaws.com",
        "DeviceValidationDomain": f"edge-{edge}.vld-{validation_id}.vld.prod.verified-access.{get_region()}.amazonaws.com",
        "SecurityGroupIds": security_groups,
        "LoadBalancerOptions": options if endpoint_type == "load-balancer" else None,
        "NetworkInterfaceOptions": options if endpoint_type == "network-interface" else None,
        "Status": "pending",
        "Description": _p(p, "Description"),
        "CreationTime": now,
        "LastUpdatedTime": now,
        "SseSpecification": sse,
        "PolicyEnabled": bool(policy),
        "PolicyDocument": policy,
    }
    _va_endpoints[ep_id] = record
    _parse_tag_specs(p, "verified-access-endpoint", ep_id)
    return _xml(200, "CreateVerifiedAccessEndpointResponse", _va_endpoint_xml(record, with_tags=True))


def _va_drop_endpoints(keep):
    for ep in [ep for ep in _va_endpoints.values() if not keep(ep)]:
        _va_endpoints.pop(ep["VerifiedAccessEndpointId"], None)
        _tags.pop(ep["VerifiedAccessEndpointId"], None)


def _describe_verified_access_endpoints(p):
    # A deleting endpoint is listed once more and dropped when a new listing
    # starts (a request without NextToken), so pages of one listing keep their offsets.
    selected, token, err = _va_describe(p, "Endpoint", (5, 200), members=("Instance", "Group"), exclusive=True)
    if err:
        return err
    if not _p(p, "NextToken") and any(ep.get("DeletingListed") for ep in _va_endpoints.values()):
        _va_drop_endpoints(lambda ep: not ep.get("DeletingListed"))
        selected, token, err = _va_describe(p, "Endpoint", (5, 200), members=("Instance", "Group"), exclusive=True)
        if err:
            return err
    for ep in selected:
        _va_settle(ep)
    items = "".join(_va_endpoint_xml(ep, tag="item", with_tags=True) for ep in selected)
    for ep in selected:
        if ep["Status"] == "deleting":
            ep["DeletingListed"] = True
    return _xml(200, "DescribeVerifiedAccessEndpointsResponse",
                f"<verifiedAccessEndpointSet>{items}</verifiedAccessEndpointSet>"
                f"{_va_next_token_xml(token)}")


_VA_ENDPOINT_OPTION_TYPES = (("LoadBalancerOptions", "load-balancer"), ("NetworkInterfaceOptions", "network-interface"),
                             ("RdsOptions", "rds"), ("CidrOptions", "cidr"))


def _modify_verified_access_endpoint(p):
    err = _va_require(p, "VerifiedAccessEndpointId")
    if err:
        return err
    ep, err = _va_lookup(p, "Endpoint")
    if err:
        return err
    group = None
    if _va_has_prefix(p, "VerifiedAccessGroupId"):
        group, err = _va_lookup(p, "Group")
        if err:
            return err
    # This type's option values come before the other types' options.
    own = "LoadBalancerOptions" if ep["EndpointType"] == "load-balancer" else "NetworkInterfaceOptions"
    xml_prefix = "loadBalancerOptions" if own == "LoadBalancerOptions" else "networkInterfaceOptions"
    err = _va_options_value_error(p, own, xml_prefix, tcp=False)
    if err:
        return err
    for key, owner in _VA_ENDPOINT_OPTION_TYPES:
        if ep["EndpointType"] != owner and _va_has_prefix(p, key):
            return _va_combination(f"{key} may only be specified for Verified Access Endpoints with {owner} type")
    if (_p(p, f"{own}.Protocol") == "tcp") != ((ep[own] or {}).get("Protocol") == "tcp") and _p(p, f"{own}.Protocol"):
        return _va_invalid("Protocol cannot be modified between HTTP/HTTPS and TCP")
    if _va_indexed(p, f"{own}.PortRange"):
        return _va_invalid("Parameter PortRanges is not currently supported for the operation")
    # The Modify*Options shapes carry no LoadBalancerArn/NetworkInterfaceId.
    update = _va_parse_target_options(p, own)
    err = _va_subnets_error(update)
    if err:
        return err
    if group and group["VerifiedAccessInstanceId"] != ep["VerifiedAccessInstanceId"]:
        return _va_invalid("Cannot move a VerifiedAccessEndpoint to a VerifiedAccessGroup that belongs to "
                           "a different VerifiedAccessInstance.")
    if group:
        ep["VerifiedAccessGroupId"] = group["VerifiedAccessGroupId"]
        ep["VerifiedAccessInstanceId"] = group["VerifiedAccessInstanceId"]
    if update:
        ep[own] = {**ep[own], **update}
    if "Description" in p:
        ep["Description"] = _p(p, "Description")
    ep["Status"] = "updating"
    ep["LastUpdatedTime"] = _va_now()
    return _xml(200, "ModifyVerifiedAccessEndpointResponse", _va_endpoint_xml(ep))


def _delete_verified_access_endpoint(p):
    err = _va_require(p, "VerifiedAccessEndpointId")
    if err:
        return err
    ep, err = _va_lookup(p, "Endpoint")
    if err:
        return err
    # AWS answers deleting; Describe lists the endpoint as deleting for a few
    # minutes while every other call already answers NotFound. MiniStack lists
    # it once more and then drops it.
    ep["Status"] = "deleting"
    body = _va_endpoint_xml(ep)
    ep["LastUpdatedTime"] = _va_now()
    return _xml(200, "DeleteVerifiedAccessEndpointResponse", body)


def _get_verified_access_endpoint_policy(p):
    err = _va_require(p, "VerifiedAccessEndpointId")
    if err:
        return err
    ep, err = _va_lookup(p, "Endpoint")
    if err:
        return err
    return _xml(200, "GetVerifiedAccessEndpointPolicyResponse", _va_get_policy_xml(ep))


def _modify_verified_access_endpoint_policy(p):
    err = _va_require(p, "VerifiedAccessEndpointId")
    if err:
        return err
    ep, err = _va_lookup(p, "Endpoint")
    if err:
        return err
    err = _va_modify_policy(ep, p)
    if err:
        return err
    ep["Status"] = "updating"
    return _xml(200, "ModifyVerifiedAccessEndpointPolicyResponse", _va_modify_policy_xml(ep))


# ---------------------------------------------------------------------------
# Transit Gateways
# ---------------------------------------------------------------------------

_TGW_ID_RE = re.compile(r"tgw-[0-9a-f]{8}(?:[0-9a-f]{9})?")
_TGW_OPTION_KEYS = ("AmazonSideAsn", "AutoAcceptSharedAttachments", "DefaultRouteTableAssociation",
                    "DefaultRouteTablePropagation", "VpnEcmpSupport", "DnsSupport",
                    "SecurityGroupReferencingSupport", "MulticastSupport")
_TGW_OPTION_DEFAULTS = {"AmazonSideAsn": "64512", "AutoAcceptSharedAttachments": "disable",
                        "DefaultRouteTableAssociation": "enable", "DefaultRouteTablePropagation": "enable",
                        "VpnEcmpSupport": "enable", "DnsSupport": "enable",
                        "SecurityGroupReferencingSupport": "disable", "MulticastSupport": "disable"}
_TGW_ATTACH_OPTION_KEYS = ("DnsSupport", "SecurityGroupReferencingSupport", "Ipv6Support", "ApplianceModeSupport")
_TGW_ATTACH_OPTION_DEFAULTS = {"DnsSupport": "enable", "SecurityGroupReferencingSupport": "enable",
                               "Ipv6Support": "disable", "ApplianceModeSupport": "disable"}

_TGW_OPTIONS_MEMBERS = (
    ("AmazonSideAsn", "amazonSideAsn", str), ("AutoAcceptSharedAttachments", "autoAcceptSharedAttachments", str),
    ("DefaultRouteTableAssociation", "defaultRouteTableAssociation", str),
    ("AssociationDefaultRouteTableId", "associationDefaultRouteTableId", str),
    ("DefaultRouteTablePropagation", "defaultRouteTablePropagation", str),
    ("PropagationDefaultRouteTableId", "propagationDefaultRouteTableId", str),
    ("VpnEcmpSupport", "vpnEcmpSupport", str), ("DnsSupport", "dnsSupport", str),
    ("SecurityGroupReferencingSupport", "securityGroupReferencingSupport", str),
    ("MulticastSupport", "multicastSupport", str),
)
_TGW_ATTACH_OPTIONS_MEMBERS = tuple((k, k[0].lower() + k[1:], str) for k in _TGW_ATTACH_OPTION_KEYS)


def _tgw_hex_id(prefix):
    return prefix + "".join(random.choices(string.hexdigits[:16], k=17))


def _tgw_not_found(tgw_id):
    if not _TGW_ID_RE.fullmatch(tgw_id or ""):
        return _error("InvalidTransitGatewayID.Malformed", f"Invalid Transit Gateway id {tgw_id}.", 400)
    return _error("InvalidTransitGatewayID.NotFound",
                  f"Transit Gateway {tgw_id} was deleted or does not exist.", 400)


def _tgw_rtb_not_found(rtb_id):
    return _error("InvalidRouteTableID.NotFound",
                  f"Transit Gateway Route Table {rtb_id} was deleted or does not exist.", 400)


def _tgw_attach_not_found(att_id):
    return _error("InvalidTransitGatewayAttachmentID.NotFound",
                  f"Transit Gateway Attachment {att_id} was deleted or does not exist.", 400)


def _live(store, key):
    rec = store.get(key)
    return rec if rec and rec["State"] != "deleted" else None


def _tgw_xml(tgw):
    tgw_id = tgw["TransitGatewayId"]
    return (f"<transitGatewayId>{_esc(tgw_id)}</transitGatewayId>"
            f"<transitGatewayArn>arn:aws:ec2:{get_region()}:{get_account_id()}:transit-gateway/{_esc(tgw_id)}"
            f"</transitGatewayArn><state>{_esc(tgw['State'])}</state><ownerId>{_esc(get_account_id())}</ownerId>"
            + (f"<description>{_esc(tgw['Description'])}</description>" if tgw.get("Description") else "")
            + f"<creationTime>{_esc(tgw['CreationTime'])}</creationTime>"
            f"<options>{_struct_xml(tgw['Options'], _TGW_OPTIONS_MEMBERS)}</options>{_tag_set_xml(tgw_id)}")


def _tgw_rtb_xml(rtb):
    return (f"<transitGatewayRouteTableId>{_esc(rtb['TransitGatewayRouteTableId'])}</transitGatewayRouteTableId>"
            f"<transitGatewayId>{_esc(rtb['TransitGatewayId'])}</transitGatewayId><state>{_esc(rtb['State'])}</state>"
            f"<defaultAssociationRouteTable>{'true' if rtb['DefaultAssociation'] else 'false'}"
            f"</defaultAssociationRouteTable><defaultPropagationRouteTable>"
            f"{'true' if rtb['DefaultPropagation'] else 'false'}</defaultPropagationRouteTable>"
            f"<creationTime>{_esc(rtb['CreationTime'])}</creationTime>{_tag_set_xml(rtb['TransitGatewayRouteTableId'])}")


def _tgw_vpc_attachment_xml(att):
    subnets = "".join(f"<item>{_esc(s)}</item>" for s in att["SubnetIds"])
    return (f"<transitGatewayAttachmentId>{_esc(att['TransitGatewayAttachmentId'])}</transitGatewayAttachmentId>"
            f"<transitGatewayId>{_esc(att['TransitGatewayId'])}</transitGatewayId><vpcId>{_esc(att['VpcId'])}</vpcId>"
            f"<vpcOwnerId>{_esc(get_account_id())}</vpcOwnerId><state>{_esc(att['State'])}</state>"
            f"<subnetIds>{subnets}</subnetIds><creationTime>{_esc(att['CreationTime'])}</creationTime>"
            f"<options>{_struct_xml(att['Options'], _TGW_ATTACH_OPTIONS_MEMBERS)}</options>"
            f"{_tag_set_xml(att['TransitGatewayAttachmentId'])}")


def _tgw_options_from(p, prefix, keys, base):
    opts = dict(base)
    for key in keys:
        val = _p(p, f"{prefix}.{key}")
        if val:
            opts[key] = val
    return opts


def _create_transit_gateway(p):
    tgw_id = _tgw_hex_id("tgw-")
    opts = _tgw_options_from(p, "Options", _TGW_OPTION_KEYS, _TGW_OPTION_DEFAULTS)
    now = _now_ts()
    if "enable" in (opts["DefaultRouteTableAssociation"], opts["DefaultRouteTablePropagation"]):
        rtb_id = _tgw_hex_id("tgw-rtb-")
        _tgw_route_tables[rtb_id] = {
            "TransitGatewayRouteTableId": rtb_id, "TransitGatewayId": tgw_id, "State": "available",
            "DefaultAssociation": opts["DefaultRouteTableAssociation"] == "enable",
            "DefaultPropagation": opts["DefaultRouteTablePropagation"] == "enable",
            "CreationTime": now, "Associations": {}, "Propagations": {}, "Routes": {}}
        if opts["DefaultRouteTableAssociation"] == "enable":
            opts["AssociationDefaultRouteTableId"] = rtb_id
        if opts["DefaultRouteTablePropagation"] == "enable":
            opts["PropagationDefaultRouteTableId"] = rtb_id
    tgw = {"TransitGatewayId": tgw_id, "State": "available", "Description": _p(p, "Description"),
           "CreationTime": now, "Options": opts}
    _transit_gateways[tgw_id] = tgw
    _parse_tag_specs(p, "transit-gateway", tgw_id)
    return _xml(200, "CreateTransitGatewayResponse",
                f"<transitGateway>{_tgw_xml({**tgw, 'State': 'pending'})}</transitGateway>")


def _describe_transit_gateways(p):
    ids = _parse_member_list(p, "TransitGatewayIds")
    for tgw_id in ids:
        if tgw_id not in _transit_gateways:
            return _tgw_not_found(tgw_id)
    filters = _parse_filters(p)
    option_filters = {f"options.{re.sub(r'(?<!^)(?=[A-Z])', '-', k).lower()}": k for k in _TGW_OPTION_KEYS
                      + ("AssociationDefaultRouteTableId", "PropagationDefaultRouteTableId")}
    items = []
    for tgw in _transit_gateways.values():
        if ids and tgw["TransitGatewayId"] not in ids:
            continue
        if not _resource_matches_tag_filters(tgw["TransitGatewayId"], filters):
            continue
        fields = {"state": tgw["State"], "transit-gateway-id": tgw["TransitGatewayId"], "owner-id": get_account_id(),
                  **{name: str(tgw["Options"].get(key, "")) for name, key in option_filters.items()}}
        if any(name in fields and fields[name] not in vals for name, vals in filters.items()):
            continue
        items.append(f"<item>{_tgw_xml(tgw)}</item>")
    items, next_xml = _page(p, items, (5, 1000))
    return _xml(200, "DescribeTransitGatewaysResponse", f"<transitGatewaySet>{''.join(items)}</transitGatewaySet>{next_xml}")


def _modify_transit_gateway(p):
    tgw_id = _p(p, "TransitGatewayId")
    tgw = _live(_transit_gateways, tgw_id)
    if not tgw:
        return _tgw_not_found(tgw_id)
    if _p(p, "Description"):
        tgw["Description"] = _p(p, "Description")
    tgw["Options"] = _tgw_options_from(p, "Options", _TGW_OPTION_KEYS, tgw["Options"])
    for key, ref in (("AssociationDefaultRouteTableId", "AssociationDefaultRouteTableId"),
                     ("PropagationDefaultRouteTableId", "PropagationDefaultRouteTableId")):
        if _p(p, f"Options.{ref}"):
            tgw["Options"][key] = _p(p, f"Options.{ref}")
    return _xml(200, "ModifyTransitGatewayResponse",
                f"<transitGateway>{_tgw_xml({**tgw, 'State': 'modifying'})}</transitGateway>")


def _delete_transit_gateway(p):
    tgw_id = _p(p, "TransitGatewayId")
    tgw = _live(_transit_gateways, tgw_id)
    if not tgw:
        return _tgw_not_found(tgw_id)
    tgw["State"] = "deleted"
    for rtb in _tgw_route_tables.values():
        if rtb["TransitGatewayId"] == tgw_id:
            rtb["State"] = "deleted"
    return _xml(200, "DeleteTransitGatewayResponse",
                f"<transitGateway>{_tgw_xml({**tgw, 'State': 'deleting'})}</transitGateway>")


def _create_transit_gateway_route_table(p):
    tgw_id = _p(p, "TransitGatewayId")
    if not _live(_transit_gateways, tgw_id):
        return _tgw_not_found(tgw_id)
    rtb_id = _tgw_hex_id("tgw-rtb-")
    rtb = {"TransitGatewayRouteTableId": rtb_id, "TransitGatewayId": tgw_id, "State": "available",
           "DefaultAssociation": False, "DefaultPropagation": False, "CreationTime": _now_ts(),
           "Associations": {}, "Propagations": {}, "Routes": {}}
    _tgw_route_tables[rtb_id] = rtb
    _parse_tag_specs(p, "transit-gateway-route-table", rtb_id)
    return _xml(200, "CreateTransitGatewayRouteTableResponse",
                f"<transitGatewayRouteTable>{_tgw_rtb_xml({**rtb, 'State': 'pending'})}</transitGatewayRouteTable>")


def _describe_transit_gateway_route_tables(p):
    ids = _parse_member_list(p, "TransitGatewayRouteTableIds")
    for rtb_id in ids:
        if rtb_id not in _tgw_route_tables:
            return _tgw_rtb_not_found(rtb_id)
    filters = _parse_filters(p)
    items = []
    for rtb in _tgw_route_tables.values():
        if ids and rtb["TransitGatewayRouteTableId"] not in ids:
            continue
        if not _resource_matches_tag_filters(rtb["TransitGatewayRouteTableId"], filters):
            continue
        fields = {"state": rtb["State"], "transit-gateway-id": rtb["TransitGatewayId"],
                  "transit-gateway-route-table-id": rtb["TransitGatewayRouteTableId"],
                  "default-association-route-table": "true" if rtb["DefaultAssociation"] else "false",
                  "default-propagation-route-table": "true" if rtb["DefaultPropagation"] else "false"}
        if any(name in fields and fields[name] not in vals for name, vals in filters.items()):
            continue
        items.append(f"<item>{_tgw_rtb_xml(rtb)}</item>")
    items, next_xml = _page(p, items, (5, 1000))
    return _xml(200, "DescribeTransitGatewayRouteTablesResponse",
                f"<transitGatewayRouteTables>{''.join(items)}</transitGatewayRouteTables>{next_xml}")


def _delete_transit_gateway_route_table(p):
    rtb_id = _p(p, "TransitGatewayRouteTableId")
    rtb = _live(_tgw_route_tables, rtb_id)
    if not rtb:
        return _tgw_rtb_not_found(rtb_id)
    rtb["State"] = "deleted"
    return _xml(200, "DeleteTransitGatewayRouteTableResponse",
                f"<transitGatewayRouteTable>{_tgw_rtb_xml({**rtb, 'State': 'deleting'})}</transitGatewayRouteTable>")


def _create_transit_gateway_vpc_attachment(p):
    tgw_id = _p(p, "TransitGatewayId")
    tgw = _live(_transit_gateways, tgw_id)
    if not tgw:
        return _tgw_not_found(tgw_id)
    vpc_id = _p(p, "VpcId")
    if vpc_id not in _vpcs:
        return _error("InvalidVpcID.NotFound", f"The vpc ID '{vpc_id}' does not exist", 400)
    subnet_ids = _parse_member_list(p, "SubnetIds")
    for subnet_id in subnet_ids:
        if subnet_id not in _subnets:
            return _error("InvalidSubnetID.NotFound", f"The subnet ID '{subnet_id}' does not exist", 400)
    att_id = _tgw_hex_id("tgw-attach-")
    att = {"TransitGatewayAttachmentId": att_id, "TransitGatewayId": tgw_id, "VpcId": vpc_id,
           "SubnetIds": subnet_ids, "State": "available", "CreationTime": _now_ts(),
           "Options": _tgw_options_from(p, "Options", _TGW_ATTACH_OPTION_KEYS, _TGW_ATTACH_OPTION_DEFAULTS)}
    _tgw_attachments[att_id] = att
    _parse_tag_specs(p, "transit-gateway-attachment", att_id)
    opts = tgw["Options"]
    default_assoc = _live(_tgw_route_tables, opts.get("AssociationDefaultRouteTableId"))
    if opts.get("DefaultRouteTableAssociation") == "enable" and default_assoc:
        default_assoc["Associations"][att_id] = "associated"
    default_prop = _live(_tgw_route_tables, opts.get("PropagationDefaultRouteTableId"))
    if opts.get("DefaultRouteTablePropagation") == "enable" and default_prop:
        default_prop["Propagations"][att_id] = "enabled"
    return _xml(200, "CreateTransitGatewayVpcAttachmentResponse",
                f"<transitGatewayVpcAttachment>{_tgw_vpc_attachment_xml({**att, 'State': 'pending'})}"
                f"</transitGatewayVpcAttachment>")


def _describe_transit_gateway_vpc_attachments(p):
    ids = _parse_member_list(p, "TransitGatewayAttachmentIds")
    for att_id in ids:
        if att_id not in _tgw_attachments:
            return _tgw_attach_not_found(att_id)
    filters = _parse_filters(p)
    items = []
    for att in _tgw_attachments.values():
        if ids and att["TransitGatewayAttachmentId"] not in ids:
            continue
        if not _resource_matches_tag_filters(att["TransitGatewayAttachmentId"], filters):
            continue
        fields = {"state": att["State"], "transit-gateway-attachment-id": att["TransitGatewayAttachmentId"],
                  "transit-gateway-id": att["TransitGatewayId"], "vpc-id": att["VpcId"]}
        if any(name in fields and fields[name] not in vals for name, vals in filters.items()):
            continue
        items.append(f"<item>{_tgw_vpc_attachment_xml(att)}</item>")
    items, next_xml = _page(p, items, (5, 1000))
    return _xml(200, "DescribeTransitGatewayVpcAttachmentsResponse",
                f"<transitGatewayVpcAttachments>{''.join(items)}</transitGatewayVpcAttachments>{next_xml}")


def _modify_transit_gateway_vpc_attachment(p):
    att_id = _p(p, "TransitGatewayAttachmentId")
    att = _live(_tgw_attachments, att_id)
    if not att:
        return _tgw_attach_not_found(att_id)
    for subnet_id in _parse_member_list(p, "AddSubnetIds"):
        if subnet_id not in _subnets:
            return _error("InvalidSubnetID.NotFound", f"The subnet ID '{subnet_id}' does not exist", 400)
    removed = set(_parse_member_list(p, "RemoveSubnetIds"))
    att["SubnetIds"] = [s for s in att["SubnetIds"] if s not in removed] + [
        s for s in _parse_member_list(p, "AddSubnetIds") if s not in att["SubnetIds"]]
    att["Options"] = _tgw_options_from(p, "Options", _TGW_ATTACH_OPTION_KEYS, att["Options"])
    return _xml(200, "ModifyTransitGatewayVpcAttachmentResponse",
                f"<transitGatewayVpcAttachment>{_tgw_vpc_attachment_xml({**att, 'State': 'modifying'})}"
                f"</transitGatewayVpcAttachment>")


def _delete_transit_gateway_vpc_attachment(p):
    att_id = _p(p, "TransitGatewayAttachmentId")
    att = _live(_tgw_attachments, att_id)
    if not att:
        return _tgw_attach_not_found(att_id)
    att["State"] = "deleted"
    for rtb in _tgw_route_tables.values():
        rtb["Associations"].pop(att_id, None)
        rtb["Propagations"].pop(att_id, None)
        for route in rtb["Routes"].values():
            if route.get("AttachmentId") == att_id:
                route["State"] = "blackhole"
    return _xml(200, "DeleteTransitGatewayVpcAttachmentResponse",
                f"<transitGatewayVpcAttachment>{_tgw_vpc_attachment_xml({**att, 'State': 'deleting'})}"
                f"</transitGatewayVpcAttachment>")


def _tgw_association_of(att_id):
    for rtb in _tgw_route_tables.values():
        if rtb["State"] != "deleted" and att_id in rtb["Associations"]:
            return rtb
    return None


def _describe_transit_gateway_attachments(p):
    ids = _parse_member_list(p, "TransitGatewayAttachmentIds")
    for att_id in ids:
        if att_id not in _tgw_attachments:
            return _tgw_attach_not_found(att_id)
    filters = _parse_filters(p)
    account = get_account_id()
    items = []
    for att in _tgw_attachments.values():
        att_id = att["TransitGatewayAttachmentId"]
        if ids and att_id not in ids:
            continue
        if not _resource_matches_tag_filters(att_id, filters):
            continue
        assoc = _tgw_association_of(att_id)
        fields = {"state": att["State"], "transit-gateway-attachment-id": att_id,
                  "transit-gateway-id": att["TransitGatewayId"], "resource-id": att["VpcId"], "resource-type": "vpc",
                  "resource-owner-id": account, "transit-gateway-owner-id": account,
                  "association.state": assoc["Associations"][att_id] if assoc else None,
                  "association.transit-gateway-route-table-id": assoc["TransitGatewayRouteTableId"] if assoc else None}
        if any(name in fields and fields[name] not in vals for name, vals in filters.items()):
            continue
        assoc_xml = (f"<association><transitGatewayRouteTableId>{_esc(assoc['TransitGatewayRouteTableId'])}"
                     f"</transitGatewayRouteTableId><state>{_esc(assoc['Associations'][att_id])}</state></association>"
                     if assoc else "")
        items.append(
            f"<item><transitGatewayAttachmentId>{_esc(att_id)}</transitGatewayAttachmentId>"
            f"<transitGatewayId>{_esc(att['TransitGatewayId'])}</transitGatewayId>"
            f"<transitGatewayOwnerId>{_esc(account)}</transitGatewayOwnerId>"
            f"<resourceOwnerId>{_esc(account)}</resourceOwnerId><resourceType>vpc</resourceType>"
            f"<resourceId>{_esc(att['VpcId'])}</resourceId><state>{_esc(att['State'])}</state>{assoc_xml}"
            f"<creationTime>{_esc(att['CreationTime'])}</creationTime>{_tag_set_xml(att_id)}</item>")
    items, next_xml = _page(p, items, (5, 1000))
    return _xml(200, "DescribeTransitGatewayAttachmentsResponse",
                f"<transitGatewayAttachments>{''.join(items)}</transitGatewayAttachments>{next_xml}")


def _tgw_rtb_and_attachment(p):
    rtb_id, att_id = _p(p, "TransitGatewayRouteTableId"), _p(p, "TransitGatewayAttachmentId")
    rtb = _live(_tgw_route_tables, rtb_id)
    if not rtb:
        return None, None, _tgw_rtb_not_found(rtb_id)
    att = _live(_tgw_attachments, att_id)
    if not att:
        return None, None, _tgw_attach_not_found(att_id)
    return rtb, att, None


def _tgw_link_xml(root, rtb, att, state):
    return (f"<{root}><transitGatewayRouteTableId>{_esc(rtb['TransitGatewayRouteTableId'])}"
            f"</transitGatewayRouteTableId><transitGatewayAttachmentId>{_esc(att['TransitGatewayAttachmentId'])}"
            f"</transitGatewayAttachmentId><resourceId>{_esc(att['VpcId'])}</resourceId>"
            f"<resourceType>vpc</resourceType><state>{state}</state></{root}>")


def _associate_transit_gateway_route_table(p):
    rtb, att, err = _tgw_rtb_and_attachment(p)
    if err:
        return err
    rtb["Associations"][att["TransitGatewayAttachmentId"]] = "associated"
    return _xml(200, "AssociateTransitGatewayRouteTableResponse", _tgw_link_xml("association", rtb, att, "associating"))


def _disassociate_transit_gateway_route_table(p):
    rtb, att, err = _tgw_rtb_and_attachment(p)
    if err:
        return err
    rtb["Associations"].pop(att["TransitGatewayAttachmentId"], None)
    return _xml(200, "DisassociateTransitGatewayRouteTableResponse",
                _tgw_link_xml("association", rtb, att, "disassociating"))


def _enable_transit_gateway_route_table_propagation(p):
    rtb, att, err = _tgw_rtb_and_attachment(p)
    if err:
        return err
    rtb["Propagations"][att["TransitGatewayAttachmentId"]] = "enabled"
    return _xml(200, "EnableTransitGatewayRouteTablePropagationResponse",
                _tgw_link_xml("propagation", rtb, att, "enabling"))


def _disable_transit_gateway_route_table_propagation(p):
    rtb, att, err = _tgw_rtb_and_attachment(p)
    if err:
        return err
    rtb["Propagations"].pop(att["TransitGatewayAttachmentId"], None)
    return _xml(200, "DisableTransitGatewayRouteTablePropagationResponse",
                _tgw_link_xml("propagation", rtb, att, "disabling"))


def _tgw_rtb_links(p, kind, root):
    rtb_id = _p(p, "TransitGatewayRouteTableId")
    rtb = _live(_tgw_route_tables, rtb_id)
    if not rtb:
        return _tgw_rtb_not_found(rtb_id)
    filters = _parse_filters(p)
    items = []
    for att_id, state in rtb[kind].items():
        att = _tgw_attachments.get(att_id)
        if not att:
            continue
        fields = {"transit-gateway-attachment-id": att_id, "resource-id": att["VpcId"], "resource-type": "vpc"}
        if any(name in fields and fields[name] not in vals for name, vals in filters.items()):
            continue
        items.append(f"<item><transitGatewayAttachmentId>{_esc(att_id)}</transitGatewayAttachmentId>"
                     f"<resourceId>{_esc(att['VpcId'])}</resourceId><resourceType>vpc</resourceType>"
                     f"<state>{state}</state></item>")
    items, next_xml = _page(p, items, (5, 1000))
    action = "GetTransitGatewayRouteTableAssociations" if kind == "Associations" else \
        "GetTransitGatewayRouteTablePropagations"
    return _xml(200, f"{action}Response", f"<{root}>{''.join(items)}</{root}>{next_xml}")


def _get_transit_gateway_route_table_associations(p):
    return _tgw_rtb_links(p, "Associations", "associations")


def _get_transit_gateway_route_table_propagations(p):
    return _tgw_rtb_links(p, "Propagations", "transitGatewayRouteTablePropagations")


def _tgw_route_xml(route, state=None):
    att = _tgw_attachments.get(route.get("AttachmentId") or "")
    atts = (f"<transitGatewayAttachments><item><resourceId>{_esc(att['VpcId'])}</resourceId>"
            f"<transitGatewayAttachmentId>{_esc(att['TransitGatewayAttachmentId'])}</transitGatewayAttachmentId>"
            f"<resourceType>vpc</resourceType></item></transitGatewayAttachments>" if att else "")
    return (f"<destinationCidrBlock>{_esc(route['DestinationCidrBlock'])}</destinationCidrBlock>{atts}"
            f"<type>{route['Type']}</type><state>{state or route['State']}</state>")


def _tgw_routes(rtb):
    routes = list(rtb["Routes"].values())
    static = {r["DestinationCidrBlock"] for r in routes}
    for att_id in rtb["Propagations"]:
        att = _live(_tgw_attachments, att_id)
        vpc = _vpcs.get(att["VpcId"]) if att else None
        if vpc and vpc["CidrBlock"] not in static:
            routes.append({"DestinationCidrBlock": vpc["CidrBlock"], "AttachmentId": att_id,
                           "Type": "propagated", "State": "active"})
    return routes


def _create_transit_gateway_route(p):
    rtb_id = _p(p, "TransitGatewayRouteTableId")
    rtb = _live(_tgw_route_tables, rtb_id)
    if not rtb:
        return _tgw_rtb_not_found(rtb_id)
    blackhole = _p(p, "Blackhole").lower() == "true"
    att_id = "" if blackhole else _p(p, "TransitGatewayAttachmentId")
    if att_id and not _live(_tgw_attachments, att_id):
        return _tgw_attach_not_found(att_id)
    cidr = _p(p, "DestinationCidrBlock")
    route = {"DestinationCidrBlock": cidr, "AttachmentId": att_id, "Type": "static",
             "State": "blackhole" if blackhole else "active"}
    rtb["Routes"][cidr] = route
    return _xml(200, "CreateTransitGatewayRouteResponse", f"<route>{_tgw_route_xml(route)}</route>")


def _delete_transit_gateway_route(p):
    rtb_id = _p(p, "TransitGatewayRouteTableId")
    rtb = _live(_tgw_route_tables, rtb_id)
    if not rtb:
        return _tgw_rtb_not_found(rtb_id)
    cidr = _p(p, "DestinationCidrBlock")
    route = rtb["Routes"].pop(cidr, None) or {"DestinationCidrBlock": cidr, "Type": "static", "State": "deleted"}
    return _xml(200, "DeleteTransitGatewayRouteResponse", f"<route>{_tgw_route_xml(route, 'deleted')}</route>")


def _search_transit_gateway_routes(p):
    rtb_id = _p(p, "TransitGatewayRouteTableId")
    rtb = _live(_tgw_route_tables, rtb_id)
    if not rtb:
        return _tgw_rtb_not_found(rtb_id)
    filters = _parse_filters(p)
    raw_max = _p(p, "MaxResults")
    limit = int(raw_max) if raw_max.isdigit() else 1000
    out = []
    for route in _tgw_routes(rtb):
        att = _tgw_attachments.get(route.get("AttachmentId") or "")
        fields = {"type": route["Type"], "state": route["State"],
                  "attachment.transit-gateway-attachment-id": route.get("AttachmentId") or None,
                  "attachment.resource-id": att["VpcId"] if att else None,
                  "attachment.resource-type": "vpc" if att else None,
                  "route-search.exact-match": route["DestinationCidrBlock"]}
        if any(name in fields and fields[name] not in vals for name, vals in filters.items()):
            continue
        out.append(f"<item>{_tgw_route_xml(route)}</item>")
    more = len(out) > limit
    return _xml(200, "SearchTransitGatewayRoutesResponse",
                f"<routeSet>{''.join(out[:limit])}</routeSet>"
                f"<additionalRoutesAvailable>{'true' if more else 'false'}</additionalRoutesAvailable>")


_TRANSIT_GATEWAY_ACTIONS = {
    "CreateTransitGateway": _create_transit_gateway,
    "DescribeTransitGateways": _describe_transit_gateways,
    "ModifyTransitGateway": _modify_transit_gateway,
    "DeleteTransitGateway": _delete_transit_gateway,
    "CreateTransitGatewayRouteTable": _create_transit_gateway_route_table,
    "DescribeTransitGatewayRouteTables": _describe_transit_gateway_route_tables,
    "DeleteTransitGatewayRouteTable": _delete_transit_gateway_route_table,
    "CreateTransitGatewayVpcAttachment": _create_transit_gateway_vpc_attachment,
    "DescribeTransitGatewayVpcAttachments": _describe_transit_gateway_vpc_attachments,
    "ModifyTransitGatewayVpcAttachment": _modify_transit_gateway_vpc_attachment,
    "DeleteTransitGatewayVpcAttachment": _delete_transit_gateway_vpc_attachment,
    "DescribeTransitGatewayAttachments": _describe_transit_gateway_attachments,
    "AssociateTransitGatewayRouteTable": _associate_transit_gateway_route_table,
    "DisassociateTransitGatewayRouteTable": _disassociate_transit_gateway_route_table,
    "EnableTransitGatewayRouteTablePropagation": _enable_transit_gateway_route_table_propagation,
    "DisableTransitGatewayRouteTablePropagation": _disable_transit_gateway_route_table_propagation,
    "GetTransitGatewayRouteTableAssociations": _get_transit_gateway_route_table_associations,
    "GetTransitGatewayRouteTablePropagations": _get_transit_gateway_route_table_propagations,
    "CreateTransitGatewayRoute": _create_transit_gateway_route,
    "DeleteTransitGatewayRoute": _delete_transit_gateway_route,
    "SearchTransitGatewayRoutes": _search_transit_gateway_routes,
}


_VA_STORES.update({
    "Instance": _va_instances,
    "TrustProvider": _va_trust_providers,
    "Group": _va_groups,
    "Endpoint": _va_endpoints,
})

_VERIFIED_ACCESS_ACTIONS = {
    "CreateVerifiedAccessInstance": _create_verified_access_instance,
    "DescribeVerifiedAccessInstances": _describe_verified_access_instances,
    "ModifyVerifiedAccessInstance": _modify_verified_access_instance,
    "DeleteVerifiedAccessInstance": _delete_verified_access_instance,
    "CreateVerifiedAccessTrustProvider": _create_verified_access_trust_provider,
    "DescribeVerifiedAccessTrustProviders": _describe_verified_access_trust_providers,
    "ModifyVerifiedAccessTrustProvider": _modify_verified_access_trust_provider,
    "DeleteVerifiedAccessTrustProvider": _delete_verified_access_trust_provider,
    "AttachVerifiedAccessTrustProvider": _attach_verified_access_trust_provider,
    "DetachVerifiedAccessTrustProvider": _detach_verified_access_trust_provider,
    "ModifyVerifiedAccessInstanceLoggingConfiguration": _modify_verified_access_instance_logging_configuration,
    "DescribeVerifiedAccessInstanceLoggingConfigurations": _describe_verified_access_instance_logging_configurations,
    "CreateVerifiedAccessGroup": _create_verified_access_group,
    "DescribeVerifiedAccessGroups": _describe_verified_access_groups,
    "ModifyVerifiedAccessGroup": _modify_verified_access_group,
    "DeleteVerifiedAccessGroup": _delete_verified_access_group,
    "GetVerifiedAccessGroupPolicy": _get_verified_access_group_policy,
    "ModifyVerifiedAccessGroupPolicy": _modify_verified_access_group_policy,
    "CreateVerifiedAccessEndpoint": _create_verified_access_endpoint,
    "DescribeVerifiedAccessEndpoints": _describe_verified_access_endpoints,
    "ModifyVerifiedAccessEndpoint": _modify_verified_access_endpoint,
    "DeleteVerifiedAccessEndpoint": _delete_verified_access_endpoint,
    "GetVerifiedAccessEndpointPolicy": _get_verified_access_endpoint_policy,
    "ModifyVerifiedAccessEndpointPolicy": _modify_verified_access_endpoint_policy,
}


_ACTION_MAP = {
    "RunInstances": _run_instances,

    "DescribeInstances": _describe_instances,
    "DescribeInstanceStatus": _describe_instance_status,
    "DescribeInstanceAttribute": _describe_instance_attribute,
    "DescribeInstanceCreditSpecifications": _describe_instance_credit_specifications,
    "ModifyInstanceMaintenanceOptions": _modify_instance_maintenance_options,
    "DescribeInstanceTopology": _describe_instance_topology,
    "DescribeSpotInstanceRequests": _describe_spot_instance_requests,
    "DescribeCapacityReservations": _describe_capacity_reservations,
    "DescribeInstanceTypes": _describe_instance_types,
    "TerminateInstances": _terminate_instances,
    "StopInstances": _stop_instances,
    "StartInstances": _start_instances,
    "RebootInstances": _reboot_instances,
    "AssociateIamInstanceProfile": _associate_iam_instance_profile,
    "DescribeIamInstanceProfileAssociations": _describe_iam_instance_profile_associations,
    "DisassociateIamInstanceProfile": _disassociate_iam_instance_profile,
    "ReplaceIamInstanceProfileAssociation": _replace_iam_instance_profile_association,
    "DescribeImages": _describe_images,
    "RegisterImage": _register_image,
    "ModifyImageAttribute": _modify_image_attribute,
    "DescribeImageAttribute": _describe_image_attribute,
    "ResetImageAttribute": _reset_image_attribute,
    "DeregisterImage": _deregister_image,
    "CreateSecurityGroup": _create_security_group,
    "DeleteSecurityGroup": _delete_security_group,
    "DescribeSecurityGroups": _describe_security_groups,
    "AuthorizeSecurityGroupIngress": _authorize_sg_ingress,
    "RevokeSecurityGroupIngress": _revoke_sg_ingress,
    "AuthorizeSecurityGroupEgress": _authorize_sg_egress,
    "RevokeSecurityGroupEgress": _revoke_sg_egress,
    "CreateKeyPair": _create_key_pair,
    "DeleteKeyPair": _delete_key_pair,
    "DescribeKeyPairs": _describe_key_pairs,
    "ImportKeyPair": _import_key_pair,
    "CreatePlacementGroup": _create_placement_group,
    "DeletePlacementGroup": _delete_placement_group,
    "DescribePlacementGroups": _describe_placement_groups,
    "DescribeVpcs": _describe_vpcs,
    "CreateVpc": _create_vpc,
    "CreateDefaultVpc": _create_default_vpc,
    "DeleteVpc": _delete_vpc,
    "DescribeSubnets": _describe_subnets,
    "CreateSubnet": _create_subnet,
    "DeleteSubnet": _delete_subnet,
    "CreateInternetGateway": _create_internet_gateway,
    "DeleteInternetGateway": _delete_internet_gateway,
    "DescribeInternetGateways": _describe_internet_gateways,
    "AttachInternetGateway": _attach_internet_gateway,
    "DetachInternetGateway": _detach_internet_gateway,
    "DescribeAvailabilityZones": _describe_availability_zones,
    "DescribeRegions": _describe_regions,
    "AllocateAddress": _allocate_address,
    "ReleaseAddress": _release_address,
    "AssociateAddress": _associate_address,
    "DisassociateAddress": _disassociate_address,
    "DescribeAddresses": _describe_addresses,
    "CreateTags": _create_tags,
    "DeleteTags": _delete_tags,
    "DescribeTags": _describe_tags,
    "ModifyVpcAttribute": _modify_vpc_attribute,
    "DescribeVpcAttribute": _describe_vpc_attribute,
    "DescribeVpcClassicLink": _describe_vpc_classic_link,
    "DescribeVpcClassicLinkDnsSupport": _describe_vpc_classic_link_dns_support,
    "DescribeAddressesAttribute": _describe_addresses_attribute,
    "DescribeSecurityGroupRules": _describe_security_group_rules,
    "ModifySecurityGroupRules": _modify_security_group_rules,
    "ModifySubnetAttribute": _modify_subnet_attribute,
    "CreateRouteTable": _create_route_table,
    "DeleteRouteTable": _delete_route_table,
    "DescribeRouteTables": _describe_route_tables,
    "AssociateRouteTable": _associate_route_table,
    "DisassociateRouteTable": _disassociate_route_table,
    "CreateRoute": _create_route,
    "ReplaceRoute": _replace_route,
    "DeleteRoute": _delete_route,
    "CreateNetworkInterface": _create_network_interface,
    "DeleteNetworkInterface": _delete_network_interface,
    "DescribeNetworkInterfaces": _describe_network_interfaces,
    "AttachNetworkInterface": _attach_network_interface,
    "DetachNetworkInterface": _detach_network_interface,
    "CreateVpcEndpoint": _create_vpc_endpoint,
    "DeleteVpcEndpoints": _delete_vpc_endpoints,
    "DescribeVpcEndpoints": _describe_vpc_endpoints,
    "DescribeVpcEndpointServices": _describe_vpc_endpoint_services,
    "ReplaceRouteTableAssociation": _replace_route_table_association,
    "ModifyVpcEndpoint": _modify_vpc_endpoint,
    "DescribePrefixLists": _describe_prefix_lists,
    "CreateManagedPrefixList": _create_managed_prefix_list,
    "DescribeManagedPrefixLists": _describe_managed_prefix_lists,
    "GetManagedPrefixListEntries": _get_managed_prefix_list_entries,
    "ModifyManagedPrefixList": _modify_managed_prefix_list,
    "DeleteManagedPrefixList": _delete_managed_prefix_list,
    "CreateVpnGateway": _create_vpn_gateway,
    "DescribeVpnGateways": _describe_vpn_gateways,
    "AttachVpnGateway": _attach_vpn_gateway,
    "DetachVpnGateway": _detach_vpn_gateway,
    "DeleteVpnGateway": _delete_vpn_gateway,
    "EnableVgwRoutePropagation": _enable_vgw_route_propagation,
    "DisableVgwRoutePropagation": _disable_vgw_route_propagation,
    "CreateCustomerGateway": _create_customer_gateway,
    "DescribeCustomerGateways": _describe_customer_gateways,
    "DeleteCustomerGateway": _delete_customer_gateway,
    # VPN Connections
    "CreateVpnConnection": _create_vpn_connection,
    "DescribeVpnConnections": _describe_vpn_connections,
    "DeleteVpnConnection": _delete_vpn_connection,
    "CreateVpnConnectionRoute": _create_vpn_connection_route,
    "DeleteVpnConnectionRoute": _delete_vpn_connection_route,
    # EBS Volumes
    "CreateVolume": _create_volume,
    "DeleteVolume": _delete_volume,
    "DescribeVolumes": _describe_volumes,
    "DescribeVolumeStatus": _describe_volume_status,
    "AttachVolume": _attach_volume,
    "DetachVolume": _detach_volume,
    "ModifyVolume": _modify_volume,
    "DescribeVolumesModifications": _describe_volumes_modifications,
    "EnableVolumeIO": _enable_volume_io,
    "ModifyVolumeAttribute": _modify_volume_attribute,
    "DescribeVolumeAttribute": _describe_volume_attribute,
    # EBS Snapshots
    "CreateSnapshot": _create_snapshot,
    "DeleteSnapshot": _delete_snapshot,
    "DescribeSnapshots": _describe_snapshots,
    "CopySnapshot": _copy_snapshot,
    "ModifySnapshotAttribute": _modify_snapshot_attribute,
    "DescribeSnapshotAttribute": _describe_snapshot_attribute,
    # NAT Gateways
    "CreateNatGateway": _create_nat_gateway,
    "DescribeNatGateways": _describe_nat_gateways,
    "DeleteNatGateway": _delete_nat_gateway,
    # Network ACLs
    "CreateNetworkAcl": _create_network_acl,
    "DescribeNetworkAcls": _describe_network_acls,
    "DeleteNetworkAcl": _delete_network_acl,
    "CreateNetworkAclEntry": _create_network_acl_entry,
    "DeleteNetworkAclEntry": _delete_network_acl_entry,
    "ReplaceNetworkAclEntry": _replace_network_acl_entry,
    "ReplaceNetworkAclAssociation": _replace_network_acl_association,
    # Flow Logs
    "CreateFlowLogs": _create_flow_logs,
    "DescribeFlowLogs": _describe_flow_logs,
    "DeleteFlowLogs": _delete_flow_logs,
    # VPC Peering
    "CreateVpcPeeringConnection": _create_vpc_peering_connection,
    "AcceptVpcPeeringConnection": _accept_vpc_peering_connection,
    "DescribeVpcPeeringConnections": _describe_vpc_peering_connections,
    "DeleteVpcPeeringConnection": _delete_vpc_peering_connection,
    # DHCP Options
    "CreateDhcpOptions": _create_dhcp_options,
    "AssociateDhcpOptions": _associate_dhcp_options,
    "DescribeDhcpOptions": _describe_dhcp_options,
    "DeleteDhcpOptions": _delete_dhcp_options,
    # Egress-Only Internet Gateways
    "CreateEgressOnlyInternetGateway": _create_egress_only_igw,
    "DescribeEgressOnlyInternetGateways": _describe_egress_only_igws,
    "DeleteEgressOnlyInternetGateway": _delete_egress_only_igw,
    # Launch Templates
    "CreateLaunchTemplate": _create_launch_template,
    "CreateLaunchTemplateVersion": _create_launch_template_version,
    "DescribeLaunchTemplates": _describe_launch_templates,
    "DescribeLaunchTemplateVersions": _describe_launch_template_versions,
    "ModifyLaunchTemplate": _modify_launch_template,
    "DeleteLaunchTemplate": _delete_launch_template,
    "CreateFleet": _create_fleet,
    "DescribeFleets": _describe_fleets,
    **_VERIFIED_ACCESS_ACTIONS,
    **_TRANSIT_GATEWAY_ACTIONS,
    "AssociateVpcCidrBlock": _associate_vpc_cidr_block,
    "DisassociateVpcCidrBlock": _disassociate_vpc_cidr_block,
}
