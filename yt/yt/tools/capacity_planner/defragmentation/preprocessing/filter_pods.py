"""Prepare the loaded cluster for placement."""

from .. import reporting
from ..model.helpers import classify_pod
from ..model.cluster import Cluster
from ..model.host import HostState

from typing import Dict, List, Optional


def count_current_pod_configurations(cluster: Cluster) -> Dict[str, int]:
    counts = {name: 0 for name in cluster.config.pod_configurations}
    for host in cluster.hosts.values():
        if host.state == HostState.RESERVED:
            continue
        for pod in host.pods:
            name = classify_pod(pod, cluster.config.pod_configurations)
            if name:
                counts[name] += 1
    return counts


def remove_bundle_pods(
    cluster: Cluster,
    bundles: Optional[List[str]] = None,
) -> None:
    """Remove eligible pods of selected bundles before computing target deficits."""
    for host in cluster.hosts.values():
        for pod in list(host.pods):
            bundle_name = pod.bundle_name
            if bundle_name not in cluster.bundles.targets:
                continue
            if bundles is not None and bundle_name not in bundles:
                continue
            if pod.yt_role not in ("yttabnode", "ytrpcproxy"):
                continue
            if classify_pod(pod, cluster.config.pod_configurations) is None:
                reason = "no_config_match"
            elif (pod.yt_role == "yttabnode" and pod.yt_state != "online"
                    or pod.yt_role == "ytrpcproxy" and not pod.yt_alive):
                reason = "not_online"
            else:
                reason = None
            if reason:
                reporting.Reporter.log(
                    f"  WARNING: Skipped pod {pod.pod_id} ({pod.yt_pod_name}): {reason}"
                )
                continue
            if not host.remove_pod(pod.pod_id):
                reporting.Reporter.log(f"  WARNING: Pod {pod.pod_id} was not removed from its host")


def remove_excess_pods(cluster: Cluster) -> None:
    """Remove pods exceeding host resources or antiaffinity limits."""
    for host in cluster.get_active_hosts():
        if not host.get_overcommit() and all(
            len(host.get_pods_by_role(role)) <= limit
            for role, limit in cluster.config.antiaffinity.items()
        ):
            continue
        excluded_pod_ids = set()
        for pod in host.pods:
            if classify_pod(pod, cluster.config.pod_configurations) is not None:
                bundle_name = pod.bundle_name
                if bundle_name not in cluster.bundles.targets:
                    reporting.Reporter.log(
                        f"ERROR: Missing bundle target for pod {pod.pod_id!r}; skipping eviction"
                    )
                    excluded_pod_ids.add(pod.pod_id)
        for remove, message in (
            (host.evict_overcommitted_pods, "Removed to fix overcommit:"),
            (host.remove_antiaffinity_excess, "Removed to satisfy antiaffinity:"),
        ):
            removed_counts = remove(excluded_pod_ids=excluded_pod_ids)
            if any(removed_counts.values()):
                reporting.Reporter.log(f"\n  {message}")
                reporting.print_pod_counts(removed_counts)


def remove_spare_pods(cluster: Cluster) -> None:
    """Remove spare pods in place and release their host resources."""
    freed = {
        "cpu_used_vcores": 0.0,
        "memory_used_gib": 0.0,
        "network_used_bandwidth_mib": 0.0,
        "disk_used_capacity_gib": 0.0,
        "disk_used_bandwidth_mib": 0.0,
    }
    spare_count = 0
    numa_count = 0
    affected_hosts = 0
    for host in cluster.hosts.values():
        if host.state == HostState.RESERVED:
            continue
        spare_pods = [
            pod for pod in host.pods
            if pod.bundle_name == "spare"
        ]
        if not spare_pods:
            continue
        affected_hosts += 1
        spare_count += len(spare_pods)
        numa_count += sum(pod.numa_node_id is not None for pod in spare_pods)
        for pod in spare_pods:
            host.remove_pod(pod.pod_id)
            freed["cpu_used_vcores"] += pod.vcpu_guarantee / 1000
            freed["memory_used_gib"] += pod.memory_guarantee / 1024**3
            freed["network_used_bandwidth_mib"] += pod.network_guarantee / 1024**2
            freed["disk_used_capacity_gib"] += pod.disk_capacity / 1024**3
            freed["disk_used_bandwidth_mib"] += pod.disk_bandwidth_guarantee / 1024**2

    cluster.bundles.targets.pop("spare", None)

    print(f"Found {spare_count} spare pods")
    print("Freed resources:")
    for name, amount in freed.items():
        print(f"  {name}: {amount:.2f}")
    print(f"Affected hosts: {affected_hosts}")
    print(f"Spare pods with NUMA affinity: {numa_count}")


def shrink_sink_pods(cluster: Cluster) -> None:
    """Shrink sink pod CPU, memory and network guarantees to their configured minima."""
    config = cluster.config
    for host in cluster.hosts.values():
        if host.state == HostState.RESERVED:
            continue
        for pod in host.get_sink_pods():
            cpu = min(pod.vcpu_guarantee, config.min_sink_vcpu)
            memory = min(pod.memory_guarantee, config.min_sink_memory_mib * 1024**2)
            network = min(pod.network_guarantee, config.min_sink_network)
            pod.vcpu_guarantee = cpu
            pod.memory_guarantee = memory
            pod.network_guarantee = network

    reporting.print_current_utilization(cluster)
