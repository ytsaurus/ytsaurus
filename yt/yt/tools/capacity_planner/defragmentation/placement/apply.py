"""Apply computed pod placement to the cluster model."""

from .helpers import create_pod_instance
from ..reporting import Reporter
from ..model.cluster import Cluster

from typing import Dict, List, Optional


def apply_ilp_placement(
    cluster: Cluster,
    placement: Dict[str, Dict[str, List[Optional[int]]]],
) -> int:
    counter = 0
    total_placed = 0
    for hostname, configs_placed in placement.items():
        host = cluster.get_host(hostname)
        if host is None:
            Reporter.log(f"  WARNING: Skipping placement on missing host {hostname}")
            continue
        for config_id, numa_ids in configs_placed.items():
            for numa_node_id in numa_ids:
                pod = create_pod_instance(
                    config_id, counter, host.disk_storage_class, cluster.config.pod_configurations,
                    numa_node_id, target_hostname=hostname,
                )
                cluster.add_pod_to_host(hostname, pod)
                counter += 1
                total_placed += 1
    return total_placed
