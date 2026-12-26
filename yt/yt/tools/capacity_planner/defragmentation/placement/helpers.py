"""Helpers for pod placement."""

if __package__:
    from ..model.helpers import get_disk_bandwidth_from_storage_class
    from ..model.host import PodResources
else:
    from helpers import get_disk_bandwidth_from_storage_class
    from host import PodResources

import math
from typing import Dict, Optional


def create_pod_instance(
    config_id: str,
    instance_id: int,
    disk_storage_class: str,
    pod_configurations: Dict[str, dict],
    numa_node_id: Optional[int] = None,
    *,
    target_hostname: str,
) -> PodResources:
    cfg = pod_configurations[config_id]
    return PodResources(
        pod_id=f"synthetic_{config_id}_{instance_id}",
        yt_sink_pod=False,
        vcpu_guarantee=cfg['vcpu'],
        memory_guarantee=cfg['memory'],
        network_guarantee=cfg['network'],
        numa_node_id=numa_node_id,
        target_hostname=target_hostname,
        yt_role=cfg['yt_role'],
        disk_capacity=cfg['disk_capacity'],
        disk_bandwidth_guarantee=get_disk_bandwidth_from_storage_class(disk_storage_class),
    )


def trim_proportional_placement(pod_counts, weights, k_values, placement):
    """Remove surplus extras in place, preserving the scale with one-pod tolerance."""
    scale = min(
        ((k + 1) / weights[c] for c, k in k_values.items() if weights.get(c, 0) > 0),
        default=0,
    )
    for c, k in k_values.items():
        target = max(0, scale * max(0, weights.get(c, 0)) - 1)
        # Avoid retaining an extra pod solely due to floating-point roundoff.
        if math.isclose(target, round(target), rel_tol=0, abs_tol=1e-9):
            target = round(target)
        k_values[c] = min(k, math.ceil(target))

    remaining = {c: pod_counts.get(c, 0) + k for c, k in k_values.items()}
    for hostname, configs in list(placement.items()):
        for c, numa_ids in list(configs.items()):
            kept = numa_ids[:remaining[c]]
            remaining[c] -= len(kept)
            if kept:
                configs[c] = kept
            else:
                del configs[c]
        if not configs:
            del placement[hostname]
