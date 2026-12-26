"""Greedy pod placement and proportional warm start."""

from .helpers import create_pod_instance
from ..model.helpers import classify_pod, get_disk_bandwidth_from_storage_class
from ..model.host import AvailableResourcesRequest, Resources
from ..model.cluster import Cluster

import heapq
from copy import deepcopy
from dataclasses import dataclass, field
from io import StringIO
from typing import Dict, List, Optional

# ---------------------------------------------------------------------------
# AvailableResourcesResponse
# ---------------------------------------------------------------------------


@dataclass
class AvailableResourcesResponse:
    count: int
    hosts: Dict[str, int]  # hostname -> slots
    numa_info: Dict[str, List[int]] = field(default_factory=dict)  # hostname -> slots per NUMA


# ---------------------------------------------------------------------------
# Available-resources calculation
# ---------------------------------------------------------------------------


def _get_resource_slots(free_resource: int, slot_size: int) -> int:
    if slot_size <= 0:
        return float('inf')
    return free_resource // slot_size


def calc_available_resources(
    cluster: Cluster,
    req: AvailableResourcesRequest,
) -> AvailableResourcesResponse:
    """Calculate placement capacity for a cluster already filtered in preprocessing."""
    response = AvailableResourcesResponse(count=0, hosts={})

    for host in cluster.get_active_hosts():
        eff = host.get_effective_free_resources()

        req_disk_bw = get_disk_bandwidth_from_storage_class(host.disk_storage_class)
        cpu_slots = _get_resource_slots(eff.cpu_millicores, req.vcpu)
        memory_slots = _get_resource_slots(eff.memory_bytes, req.memory)
        net_slots = _get_resource_slots(eff.network_bytes_per_sec, req.net)
        disk_cap_slots = _get_resource_slots(eff.disk_capacity_bytes, req.disk_capacity)
        disk_bw_slots = _get_resource_slots(eff.disk_bandwidth_bytes_per_sec, req_disk_bw)

        slots = min(cpu_slots, memory_slots, net_slots, disk_cap_slots, disk_bw_slots)

        numa_slots_per_node = []
        if req.numa_enabled:
            numa_resources = host.get_available_numa_resources()
            numa_slots_total = 0
            for numa_slot in numa_resources:
                ns_cpu = _get_resource_slots(numa_slot.vcpu, req.vcpu)
                ns_mem = _get_resource_slots(numa_slot.ram * 1024 * 1024, req.memory)
                ns = min(ns_cpu, ns_mem)
                numa_slots_per_node.append(ns)
                numa_slots_total += ns
            slots = min(slots, numa_slots_total)

        if req.antiaffinity and req.yt_role:
            existing = len(host.get_pods_by_role(req.yt_role))
            slots = min(slots, max(0, req.antiaffinity - existing))

        if slots > 0:
            response.count += slots
            response.hosts[host.hostname] = slots
            if req.numa_enabled and numa_slots_per_node:
                numa_total = sum(numa_slots_per_node)
                if numa_total > slots:
                    slots_to_remove = numa_total - slots
                    while slots_to_remove > 0:
                        max_idx = max(range(len(numa_slots_per_node)), key=lambda i: numa_slots_per_node[i])
                        if numa_slots_per_node[max_idx] <= 0:
                            break
                        numa_slots_per_node[max_idx] -= 1
                        slots_to_remove -= 1
                response.numa_info[host.hostname] = numa_slots_per_node

    return response


# ---------------------------------------------------------------------------
# Greedy placement
# ---------------------------------------------------------------------------


def _host_heap_key(eff: Resources, req: AvailableResourcesRequest, host_slots: int) -> tuple:
    cpu_slots_raw = eff.cpu_millicores // req.vcpu if req.vcpu > 0 else 10**9
    mem_slots_raw = eff.memory_bytes // req.memory if req.memory > 0 else 10**9
    net_slots_raw = eff.network_bytes_per_sec // req.net if req.net > 0 else 10**9
    limiting_slots = min(cpu_slots_raw, mem_slots_raw, net_slots_raw)
    return (limiting_slots, -eff.network_bytes_per_sec, -eff.memory_bytes, -eff.cpu_millicores)


def place_pods_from_calc_response(
    cluster: Cluster,
    config_id: str,
    count: int,
    response: AvailableResourcesResponse,
    req: AvailableResourcesRequest,
) -> None:
    if count <= 0:
        return
    if count > response.count:
        raise ValueError(f"Cannot place {count} pods of {config_id}: only {response.count} slots")

    host_remaining = {hn: slots for hn, slots in response.hosts.items()}
    host_numa = {
        hn: (response.numa_info[hn].copy() if req.numa_enabled and hn in response.numa_info else [slots])
        for hn, slots in response.hosts.items()
    }

    heap: list = []
    for hn, slots in host_remaining.items():
        if slots <= 0:
            continue
        host = cluster.get_host(hn)
        if host is None:
            continue
        eff = host.get_effective_free_resources()
        key = _host_heap_key(eff, req, slots)
        best_numa = max(range(len(host_numa[hn])), key=lambda i: host_numa[hn][i])
        heapq.heappush(heap, (key, hn, best_numa))

    pod_counter = 0
    pods_left = count
    while pods_left > 0 and heap:
        key, hn, numa_idx = heapq.heappop(heap)
        if host_remaining[hn] <= 0:
            continue
        numa_node_id = numa_idx if req.numa_enabled else None
        pod = create_pod_instance(
            config_id,
            pod_counter,
            cluster.get_host(hn).disk_storage_class,
            cluster.config.pod_configurations,
            numa_node_id,
            target_hostname=hn,
        )
        cluster.add_pod_to_host(hn, pod)
        host_remaining[hn] -= 1
        host_numa[hn][numa_idx] -= 1
        pod_counter += 1
        pods_left -= 1
        if host_remaining[hn] > 0:
            host = cluster.get_host(hn)
            eff = host.get_effective_free_resources()
            new_key = _host_heap_key(eff, req, host_remaining[hn])
            new_numa = max(range(len(host_numa[hn])), key=lambda i: host_numa[hn][i])
            heapq.heappush(heap, (new_key, hn, new_numa))

    if pods_left > 0:
        raise RuntimeError(f"GREEDY BUG: could not place {pods_left} of {count} {config_id} pods")


def extract_greedy_numa_placement(
    cluster_before: Cluster,
    cluster_after: Cluster,
    configs: List[str],
) -> Dict[str, Dict[str, List[Optional[int]]]]:
    result: Dict[str, Dict[str, List[Optional[int]]]] = {c: {} for c in configs}
    for hn, host_after in cluster_after.hosts.items():
        host_before = cluster_before.hosts.get(hn)
        before_counts: Dict[str, int] = {c: 0 for c in configs}
        if host_before:
            for pod in host_before.pods:
                cn = classify_pod(pod, cluster_after.config.pod_configurations)
                if cn in before_counts:
                    before_counts[cn] += 1
        after_by_config: Dict[str, list] = {c: [] for c in configs}
        for pod in host_after.pods:
            cn = classify_pod(pod, cluster_after.config.pod_configurations)
            if cn in after_by_config:
                after_by_config[cn].append(pod)
        for cn in configs:
            new_pods = after_by_config[cn][before_counts[cn] :]
            if new_pods:
                result[cn][hn] = [p.numa_node_id for p in new_pods]
    return result


def _redirect_stdout():
    import sys

    old = sys.stdout
    sys.stdout = StringIO()
    return old


def _restore_stdout(old):
    import sys

    sys.stdout = old


def _iter_placement_requests(cluster: Cluster, pod_counts: Dict[str, int]):
    sorted_configs = sorted(
        pod_counts.items(),
        key=lambda x: (
            -cluster.config.pod_configurations[x[0]]['memory'],
            -cluster.config.pod_configurations[x[0]]['vcpu'],
        ),
    )
    for config_id, count in sorted_configs:
        if count <= 0:
            continue
        cfg = cluster.config.pod_configurations[config_id]
        req = AvailableResourcesRequest(
            vcpu=cfg['vcpu'],
            memory=cfg['memory'],
            net=cfg['network'],
            disk_capacity=cfg['disk_capacity'],
            yt_role=cfg['yt_role'],
            numa_enabled=True,
            antiaffinity=cluster.config.antiaffinity.get(cfg['yt_role']),
        )
        yield config_id, count, req


def _try_place_pods_optimally_quiet(cluster: Cluster, pod_counts: Dict[str, int]):
    """Return success and the resulting cluster."""
    test_cluster = deepcopy(cluster)
    for config_id, count, req in _iter_placement_requests(cluster, pod_counts):
        old_stdout = _redirect_stdout()
        try:
            response = calc_available_resources(test_cluster, req)
        finally:
            _restore_stdout(old_stdout)
        if response.count < count:
            return False, cluster
        place_pods_from_calc_response(test_cluster, config_id, count, response, req)
    return True, test_cluster


def _diagnose_placement_failure(cluster: Cluster, pod_counts: Dict[str, int]) -> str:
    test_cluster = deepcopy(cluster)
    for config_id, count, req in _iter_placement_requests(cluster, pod_counts):
        response = calc_available_resources(test_cluster, req)
        if response.count < count:
            return (
                f"Config: {config_id}; requested: {count}; available slots: {response.count}\n"
                f"    Resource request: {req}\n"
                f"    Available slots by host after preceding configs: {response.hosts}\n"
                f"    Available slots by NUMA node: {response.numa_info}"
            )
        place_pods_from_calc_response(test_cluster, config_id, count, response, req)
    raise RuntimeError("Could not reproduce greedy placement failure")


def _binary_search_max_extra(
    cluster: Cluster,
    required_counts: Dict[str, int],
    weights: Dict[str, float],
    try_fn,
    max_extra: int = 5000,
) -> tuple:
    """Return proportional extras and the best cluster."""
    configs = list(required_counts.keys())
    total_weight = sum(w for cn, w in weights.items() if w > 0 and cn in required_counts)

    def _distribute(n: int) -> Dict[str, int]:
        counts = required_counts.copy()
        if total_weight > 0:
            for cn, w in weights.items():
                if w > 0 and cn in counts:
                    counts[cn] += int(n * w / total_weight)
        return counts

    left, right = 0, 10
    best_cluster = None
    while right <= max_extra:
        success, c = try_fn(cluster, _distribute(right))
        if success:
            left = right
            best_cluster = c
            right *= 2
        else:
            break

    while left < right:
        mid = (left + right + 1) // 2
        success, c = try_fn(cluster, _distribute(mid))
        if success:
            left = mid
            best_cluster = c
        else:
            right = mid - 1

    if best_cluster is None:
        _, best_cluster = try_fn(cluster, _distribute(0))

    final_counts = _distribute(left)
    extra_k = {cn: max(0, final_counts.get(cn, 0) - required_counts.get(cn, 0)) for cn in configs}
    return extra_k, best_cluster


def find_greedy_warm_start(
    cluster: Cluster,
    required_counts: Dict[str, int],
    weights: Dict[str, float],
    max_extra: int = 5000,
) -> tuple:
    """Return extra counts, placement and an optional required-placement failure."""
    configs = list(required_counts.keys())

    greedy_k_raw, best_cluster = _binary_search_max_extra(
        cluster, required_counts, weights, _try_place_pods_optimally_quiet, max_extra,
    )

    if best_cluster is cluster:  # no solution found even for required
        return {cn: 0 for cn in configs}, {}, _diagnose_placement_failure(cluster, required_counts)

    greedy_pl = extract_greedy_numa_placement(cluster, best_cluster, configs)
    greedy_k = {
        cn: max(0, sum(len(v) for v in greedy_pl.get(cn, {}).values()) - required_counts.get(cn, 0)) for cn in configs
    }
    return greedy_k, greedy_pl, None
