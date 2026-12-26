"""
Pod Placement Mapping with Rack Awareness.

Map pending bundle pods to ILP slots across racks and hosts using
a deficit-based algorithm.
"""

import re
from copy import deepcopy
from dataclasses import dataclass, replace
from typing import Dict, List, Optional, Tuple, TYPE_CHECKING

from ..model.cluster import PodAllocation, PodAllocationWithTarget, TargetLocation
from ..model.bundle_control import BUNDLE_ROLES

if TYPE_CHECKING:
    from ..model.cluster import Cluster


_SHORT_CLUSTER_NAMES = {
    'seneca-vla': 'sen-v',
    'seneca-klg': 'sen-k',
    'seneca-sas': 'sen-s',
}

# Matches pod_id format: {host_pt1}-{host_pt2}-{short_bundle_name}-{3hex}-(tab|rpc)-{cluster}
# Group 1: short_bundle_name, Group 2: identifier (3 hex chars).
_POD_ID_RE = re.compile(r'^[^-]+-[^-]+-(.+)-([0-9a-f]{3})-(tab|rpc)-(.+)$')


@dataclass
class PodPlacement:
    pod_id: str
    hostname: str
    numa_node_id: Optional[int]
    rack: str
    config_id: str
    yt_role: str

    def get_target_name(self, pod_id: str, yp_cluster: str) -> str:
        """Build the target name; new pods receive their names after mapping."""
        if pod_id.startswith("new_"):
            return ""
        port = 9022 if self.yt_role == "yttabnode" else 9013
        suffix = pod_id
        match = _POD_ID_RE.fullmatch(pod_id)
        if not match:
            print(f"Warning: Cannot determine target name for pod {pod_id!r}")
        else:
            suffix = "-".join(match.groups())
        short_hostname = self.hostname.split(".", 1)[0]
        return f"{short_hostname}-{suffix}.{yp_cluster}.yp-c.yandex.net:{port}"


def _distribute_pods_within_rack_by_deficit(
    pods_by_bundle: Dict[str, List[PodAllocation]],
    synthetic_pods_in_rack: List[PodPlacement],
    bundle_names: List[str],
) -> Dict[str, List[Tuple[PodAllocation, PodPlacement]]]:
    """Distribute pods within a single rack across hosts using max-deficit algorithm."""
    pods_by_host: Dict[str, List[PodPlacement]] = {}
    for pod in synthetic_pods_in_rack:
        pods_by_host.setdefault(pod.hostname, []).append(pod)

    slots_by_host = {host: len(pods) for host, pods in pods_by_host.items()}
    total_slots = sum(slots_by_host.values())

    target_quota: Dict[str, Dict[str, float]] = {}
    for bundle_name in bundle_names:
        if bundle_name not in pods_by_bundle:
            continue
        bundle_pod_count = len(pods_by_bundle[bundle_name])
        target_quota[bundle_name] = {
            host: bundle_pod_count * slots / total_slots for host, slots in slots_by_host.items()
        }

    placed_count = {bundle: {host: 0 for host in slots_by_host} for bundle in target_quota}
    remaining_pods = {bundle: list(pods_by_bundle[bundle]) for bundle in target_quota}
    remaining_slots = slots_by_host.copy()
    host_indices = {host: 0 for host in slots_by_host}
    result: Dict[str, List[Tuple[PodAllocation, PodPlacement]]] = {bundle: [] for bundle in target_quota}

    while any(remaining_pods.values()):
        max_deficit = -float('inf')
        best_bundle = None
        best_host = None

        for bundle_name in target_quota:
            if not remaining_pods[bundle_name]:
                continue
            for host in slots_by_host:
                if remaining_slots[host] > 0:
                    deficit = target_quota[bundle_name][host] - placed_count[bundle_name][host]
                    if deficit > max_deficit:
                        max_deficit = deficit
                        best_bundle = bundle_name
                        best_host = host

        if best_bundle is None:
            break

        real_pod = remaining_pods[best_bundle].pop(0)
        synthetic_pod = pods_by_host[best_host][host_indices[best_host]]
        result[best_bundle].append((real_pod, synthetic_pod))

        placed_count[best_bundle][best_host] += 1
        remaining_slots[best_host] -= 1
        host_indices[best_host] += 1

    return result


def _distribute_pods_globally_by_deficit(
    pods_by_bundle: Dict[str, List[PodAllocation]],
    synthetic_pods_by_rack: Dict[str, List[PodPlacement]],
    bundle_names: List[str],
) -> Dict[str, List[Tuple[PodAllocation, PodPlacement]]]:
    """Distribute pods across racks then within racks using max-deficit algorithm."""
    rack_capacity = {rack: len(pods) for rack, pods in synthetic_pods_by_rack.items()}
    total_capacity = sum(rack_capacity.values())

    target_quota: Dict[str, Dict[str, float]] = {}
    for bundle_name in bundle_names:
        if bundle_name not in pods_by_bundle:
            continue
        bundle_pod_count = len(pods_by_bundle[bundle_name])
        target_quota[bundle_name] = {
            rack: bundle_pod_count * capacity / total_capacity for rack, capacity in rack_capacity.items()
        }

    placed_count_by_rack = {bundle: {rack: 0 for rack in rack_capacity} for bundle in target_quota}
    remaining_pods = {bundle: list(pods_by_bundle[bundle]) for bundle in target_quota}
    remaining_capacity = rack_capacity.copy()
    pods_to_place_in_rack = {rack: {bundle: [] for bundle in target_quota} for rack in rack_capacity}

    while any(remaining_pods.values()):
        max_deficit = -float('inf')
        best_bundle = None
        best_rack = None

        for bundle_name in target_quota:
            if not remaining_pods[bundle_name]:
                continue
            for rack in rack_capacity:
                if remaining_capacity[rack] > 0:
                    deficit = target_quota[bundle_name][rack] - placed_count_by_rack[bundle_name][rack]
                    if deficit > max_deficit:
                        max_deficit = deficit
                        best_bundle = bundle_name
                        best_rack = rack

        if best_bundle is None:
            break

        real_pod = remaining_pods[best_bundle].pop(0)
        pods_to_place_in_rack[best_rack][best_bundle].append(real_pod)
        placed_count_by_rack[best_bundle][best_rack] += 1
        remaining_capacity[best_rack] -= 1

    final_result: Dict[str, List[Tuple[PodAllocation, PodPlacement]]] = {bundle: [] for bundle in target_quota}

    for rack, pods_by_bundle_in_rack in pods_to_place_in_rack.items():
        bundles_in_rack = [b for b in bundle_names if pods_by_bundle_in_rack.get(b)]
        if not bundles_in_rack:
            continue
        rack_result = _distribute_pods_within_rack_by_deficit(
            pods_by_bundle=pods_by_bundle_in_rack,
            synthetic_pods_in_rack=synthetic_pods_by_rack[rack],
            bundle_names=bundles_in_rack,
        )
        for bundle_name, placements in rack_result.items():
            final_result[bundle_name].extend(placements)

    return final_result


def _distribute_pods_across_racks(
    real_pods: List[PodAllocation],
    synthetic_pods_by_config_and_rack: Dict[str, Dict[str, List[PodPlacement]]],
    role_name: str,
    cluster: "Cluster",
) -> List[PodAllocationWithTarget]:
    """Match real pods to synthetic pod placements using rack-aware deficit distribution."""
    real_pods_by_config: Dict[str, List[PodAllocation]] = {}
    for pod in real_pods:
        real_pods_by_config.setdefault(pod.config_id, []).append(pod)

    enriched_pods: List[PodAllocationWithTarget] = []

    for config, pods in real_pods_by_config.items():
        if config not in synthetic_pods_by_config_and_rack:
            raise RuntimeError(f"No synthetic {role_name} with configuration '{config}' available")

        racks_for_config = synthetic_pods_by_config_and_rack[config]
        if sum(len(slots) for slots in racks_for_config.values()) < len(pods):
            raise RuntimeError(f"Not enough ILP slots for configuration '{config}'")

        pods_by_bundle: Dict[str, List[PodAllocation]] = {}
        for pod in pods:
            bundle_name = pod.bundle_name or "unknown"
            pods_by_bundle.setdefault(bundle_name, []).append(pod)

        bundle_names = sorted(pods_by_bundle.keys())

        placement_result = _distribute_pods_globally_by_deficit(
            pods_by_bundle=pods_by_bundle,
            synthetic_pods_by_rack=racks_for_config,
            bundle_names=bundle_names,
        )

        for bundle_name, placements in placement_result.items():
            for real_pod, synthetic_pod in placements:
                enriched_pods.append(
                    PodAllocationWithTarget(
                        pod_id=real_pod.pod_id,
                        yt_pod_name=real_pod.yt_pod_name,
                        bundle_controller_annotations=real_pod.bundle_controller_annotations.copy(),
                        user_tags=real_pod.user_tags.copy(),
                        decommissioned=False,
                        proxy_role=real_pod.proxy_role,
                        config_id=real_pod.config_id,
                        human_config_name=real_pod.human_config_name,
                        yt_role=real_pod.yt_role,
                        target_location=TargetLocation(
                            hostname=synthetic_pod.hostname,
                            numa_node_id=synthetic_pod.numa_node_id,
                            rack=synthetic_pod.rack,
                            yt_pod_name=synthetic_pod.get_target_name(
                                pod_id=real_pod.pod_id,
                                yp_cluster=cluster.hosts[synthetic_pod.hostname].data_center,
                            ),
                        ),
                    )
                )

    return enriched_pods


def _update_stub_pod_names(
    enriched_pods: List[PodAllocationWithTarget],
    role: str,
    port: int,
    cluster: "Cluster",
    existing_pods: List[PodAllocation],
) -> None:
    """Update pod_id/yt_pod_name for stub pods (pod_id starts with 'new_') after host is assigned.

    Stub pods get names in the same format as real pods:
      tabnode:  {short_hostname}-{short_bundle_name}-{identifier:03x}-tab-{short_cluster}
      rpcproxy: {short_hostname}-{short_bundle_name}-{identifier:03x}-rpc-{short_cluster}
    The YP domain is taken from the target location.

    short_bundle_name is extracted from an existing (non-stub) pod of the same bundle.
    identifier is a zero-padded 3-digit hex counter unique per bundle.
    """
    short_cluster = _SHORT_CLUSTER_NAMES.get(cluster.config.yt_proxy, cluster.config.yt_proxy)

    # From existing (non-stub) pods: collect short_bundle_name and used identifiers per bundle.
    short_bundle_name_by_bundle: Dict[str, str] = {}
    used_identifiers: Dict[str, set] = {}
    for pod in [*existing_pods, *enriched_pods]:
        if pod.pod_id.startswith('new_'):
            continue
        bundle = pod.bundle_name
        if not bundle:
            continue
        m = _POD_ID_RE.match(pod.pod_id)
        if m:
            if bundle not in short_bundle_name_by_bundle:
                short_bundle_name_by_bundle[bundle] = m.group(1)
            used_identifiers.setdefault(bundle, set()).add(m.group(2))

    def _next_identifier(bundle_name: str) -> str:
        used = used_identifiers.setdefault(bundle_name, set())
        for i in range(0x1000):
            candidate = format(i, '03x')
            if candidate not in used:
                used.add(candidate)
                return candidate
        raise RuntimeError(f"Exhausted all 3-hex identifiers for bundle '{bundle_name}'")

    for pod in enriched_pods:
        if not pod.pod_id.startswith('new_'):
            continue
        if pod.target_location is None:
            continue

        hostname = pod.target_location.hostname
        parts = hostname.split('.')
        short_hostname = parts[0]

        bundle_name = pod.bundle_name or "unknown"
        short_bundle_name = short_bundle_name_by_bundle.get(bundle_name, bundle_name)
        identifier = _next_identifier(bundle_name)

        pod.pod_id = f"{short_hostname}-{short_bundle_name}-{identifier}-{role}-{short_cluster}"
        host = cluster.hosts[hostname]
        yp_cluster = host.data_center
        pod.yt_pod_name = f"{pod.pod_id}.{yp_cluster}.yp-c.yandex.net:{port}"
        pod.target_location.yt_pod_name = pod.yt_pod_name


def map_pods_with_rack_awareness(
    cluster: "Cluster",
    synthetic_placements: Dict[str, List[PodPlacement]],
    start_cluster: "Cluster",
) -> None:
    """Allocate bundle target deficits to ILP slots and preserve source metadata."""
    original_pods = {
        pod.pod_id: pod
        for host in start_cluster.hosts.values()
        for pod in host.pods
    }
    retained_ids = {
        pod.pod_id for host in cluster.hosts.values()
        for pod in host.pods if pod.bundle_name
    }
    templates = {}
    removed = {}
    for pod in original_pods.values():
        key = (pod.bundle_name, pod.yt_role)
        templates[key] = pod
        if pod.pod_id not in retained_ids:
            removed.setdefault(key, []).append(pod)
    enriched_pods = []
    for bundle_name, deficit in cluster.bundles.bundle_deficits(
        cluster.config.pod_configurations, cluster.hosts.values(),
    ).items():
        for config_id, count in deficit.items():
            cfg = cluster.config.pod_configurations[config_id]
            key = (bundle_name, cfg["yt_role"])
            resource_key = next(resource_key for role, _, resource_key in BUNDLE_ROLES
                                if role == cfg["yt_role"])
            for index in range(count):
                original = removed.get(key, []).pop() if removed.get(key) else None
                template = original or templates.get(key)
                pod_id = original.pod_id if original and _POD_ID_RE.fullmatch(original.pod_id) else (
                    f"new_{bundle_name}_{config_id}_{index}"
                )
                record = PodAllocation(
                    pod_id=pod_id, yt_pod_name=original.yt_pod_name if original else "",
                    bundle_controller_annotations=deepcopy(
                        template.yt_bundle_controller_annotations or {} if template else {}
                    ),
                    user_tags=list(template.yt_user_tags) if template else [],
                    decommissioned=False, proxy_role=template.yt_proxy_role if template else None,
                    config_id=config_id,
                    yt_role=cfg["yt_role"],
                    human_config_name=cluster.bundles.targets[bundle_name].get(
                        resource_key, {}
                    ).get("type", ""),
                )
                record.bundle_controller_annotations.update({
                    "allocated_for_bundle": bundle_name,
                    "resources": {
                        "vcpu": cfg["vcpu"], "memory": cfg["memory"],
                        "net_bytes": cfg["network"], "net": cfg["network"] * 8,
                        "type": record.human_config_name,
                    },
                })
                enriched_pods.append(record)

    placements_by_config = {}
    for placements in synthetic_placements.values():
        for placement in placements:
            placements_by_config.setdefault(placement.config_id, {}).setdefault(
                placement.rack, [],
            ).append(placement)
    mapped = _distribute_pods_across_racks(
        enriched_pods, placements_by_config, "bundle pods", cluster,
    )
    if len(mapped) != len(enriched_pods):
        raise RuntimeError("Not enough ILP slots for pending bundle pods")
    existing_pods = [PodAllocation.from_pod_resources(pod, "")
                     for pod in original_pods.values()]
    for role, suffix, port in (("yttabnode", "tab", 9022), ("ytrpcproxy", "rpc", 9013)):
        _update_stub_pod_names(
            [pod for pod in mapped
             if cluster.config.pod_configurations[pod.config_id]["yt_role"] == role],
            role=suffix, port=port, cluster=cluster, existing_pods=existing_pods,
        )
    names = [pod.target_location.yt_pod_name for pod in mapped]
    retained = {pod.yt_pod_name
                for host in cluster.hosts.values()
                for pod in host.pods
                if pod.bundle_name}
    if len(names) != len(set(names)) or set(names) & retained:
        raise ValueError("Target pod names are not unique")

    slots = {}
    used_slots = set()
    for placements in synthetic_placements.values():
        for placement in placements:
            slot_id = (placement.hostname, placement.pod_id)
            if slot_id in used_slots:
                raise ValueError("ILP slots are not unique")
            used_slots.add(slot_id)
            key = (placement.hostname, placement.config_id, placement.numa_node_id)
            slot = cluster.hosts[placement.hostname].get_pod_by_id(placement.pod_id)
            if slot is None:
                raise RuntimeError(f"Missing ILP slot {placement.pod_id}")
            slots.setdefault(key, []).append(slot)
    replacements = []
    for pod in mapped:
        location = pod.target_location
        host = cluster.hosts[location.hostname]
        key = (location.hostname, pod.config_id, location.numa_node_id)
        slot = slots[key].pop()
        placed = replace(
            slot, pod_id=pod.pod_id, yt_pod_name=location.yt_pod_name,
            yt_bundle_controller_annotations=pod.bundle_controller_annotations,
            yt_user_tags=pod.user_tags, yt_proxy_role=pod.proxy_role,
        )
        replacements.append((host, slot, placed))

    for host, slot, placed in replacements:
        host.remove_pod(slot.pod_id)
        host.add_pod(placed)
