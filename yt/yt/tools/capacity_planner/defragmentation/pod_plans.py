"""Build allocation and removal JSON from cluster snapshots."""

from .model.cluster import Cluster, PodAllocation, PodAllocationWithTarget, TargetLocation

from dataclasses import asdict


def build_pod_plans(before: Cluster, after: Cluster) -> tuple:
    """Return removal and creation records in the allocation scripts' format."""
    def collect(cluster):
        pods = {}
        for host in cluster.hosts.values():
            for pod in host.pods:
                if pod.yt_role not in ("yttabnode", "ytrpcproxy"):
                    continue
                if not pod.bundle_name:
                    continue
                if pod.pod_id in pods:
                    raise ValueError(f"Duplicate pod ID {pod.pod_id!r}")
                pods[pod.pod_id] = (host, pod)
        return pods

    def signature(host, pod):
        return (host.hostname, pod.numa_node_id, pod.yt_pod_name, pod.yt_role,
                pod.vcpu_guarantee, pod.memory_guarantee, pod.network_guarantee,
                pod.disk_capacity, pod.disk_bandwidth_guarantee)

    original = collect(before)
    final = collect(after)
    removed = {"tabnodes_by_bundle": {}, "rpcproxies_by_bundle": {}}
    created = {"tabnodes_by_bundle": {}, "rpcproxies_by_bundle": {}}
    for current, other, output, creating in (
        (original, final, removed, False), (final, original, created, True),
    ):
        for pod_id, (host, pod) in current.items():
            if pod_id in other and signature(host, pod) == signature(*other[pod_id]):
                continue
            annotations = pod.yt_bundle_controller_annotations or {}
            bundle_name = pod.bundle_name
            config_name = next((cfg.get("config_name", "")
                                for cfg in after.config.pod_configurations.values()
                                if cfg["yt_role"] == pod.yt_role
                                and cfg["vcpu"] == pod.vcpu_guarantee
                                and cfg["memory"] == pod.memory_guarantee
                                and cfg["network"] == pod.network_guarantee), "")
            record = PodAllocation.from_pod_resources(pod, "")
            if creating:
                record = PodAllocationWithTarget(
                    **{**asdict(record), "decommissioned": False},
                    target_location=TargetLocation(
                        hostname=host.hostname, numa_node_id=pod.numa_node_id,
                        rack=host.rack, yt_pod_name=pod.yt_pod_name,
                    ),
                )
                record.human_config_name = annotations.get("resources", {}).get("type", "")
                if pod_id in original:
                    record.yt_pod_name = original[pod_id][1].yt_pod_name
            key = "tabnodes_by_bundle" if pod.yt_role == "yttabnode" else "rpcproxies_by_bundle"
            serialized = asdict(record)
            del serialized["config_id"]
            serialized["config_name"] = config_name
            output[key].setdefault(bundle_name, []).append(serialized)
    return removed, created
