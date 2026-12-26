"""Run placement and map its result back to cluster bundles."""

from . import PodPlacement, map_pods_with_rack_awareness
from .apply import apply_ilp_placement
from .greedy import find_greedy_warm_start
from .ilp import solve_placement_ilp
from .. import reporting
from ..metrics import report_placement_metrics
from ..model.cluster import Cluster

from typing import Dict, List, Optional, Tuple


def collect_synthetic_pods_placement(cluster: 'Cluster') -> Dict[str, List[PodPlacement]]:
    """Collect placement info for all synthetic pods in the cluster, grouped by role."""
    placements_by_role: Dict[str, List[PodPlacement]] = {}

    for host in cluster.get_active_hosts():
        hostname = host.hostname
        for pod in host.pods:
            if pod.bundle_name or not pod.pod_id.startswith('synthetic_'):
                continue
            if not host.rack:
                raise ValueError(f"Host {hostname} has no rack information")

            parts = pod.pod_id.split('_')
            if len(parts) < 3:
                continue
            config_id = '_'.join(parts[1:-1])

            placement = PodPlacement(
                pod_id=pod.pod_id,
                hostname=hostname,
                numa_node_id=pod.numa_node_id,
                rack=host.rack,
                config_id=config_id,
                yt_role=pod.yt_role,
            )
            placements_by_role.setdefault(pod.yt_role, []).append(placement)

    return placements_by_role


def run_placement(
    cluster: Cluster,
    start_cluster: Cluster,
    *,
    ilp_time_limit_sec: int,
    verbose: bool,
) -> Tuple[bool, Optional[float]]:
    """Apply placement to the cluster and return its success status and solver gap."""
    _placement_pod_counts = cluster.bundles.count_required_pod_configurations(
        cluster.config.pod_configurations, cluster.hosts.values(),
    )
    proportional_weights = cluster.bundles.calculate_proportional_weights(
        cluster.config.pod_configurations,
    )

    reporting.print_placement_resources(cluster, _placement_pod_counts)
    reporting.Reporter.log("\n4. Solving placement...")

    reporting.print_weights(proportional_weights, _placement_pod_counts)

    reporting.Reporter.log("\n--- Greedy baseline ---")
    greedy_k, greedy_pl, greedy_failure = find_greedy_warm_start(
        cluster, _placement_pod_counts, proportional_weights,
    )
    reporting.print_greedy_baseline_placement(
        cluster.config, _placement_pod_counts, greedy_k, greedy_failure,
    )

    # ILP
    reporting.Reporter.log("\n--- ILP ---")
    ilp_success, k_values, ilp_placement, ilp_gap = solve_placement_ilp(
        cluster=cluster,
        pod_counts=_placement_pod_counts,
        weights=proportional_weights,
        greedy_placement=greedy_pl if greedy_failure is None else None,
        time_limit_sec=ilp_time_limit_sec,
        verbose=verbose,
    )

    if not ilp_success:
        reporting.Reporter.log("\n  ILP failed to find a feasible solution!")
        return False, ilp_gap

    total_placed = apply_ilp_placement(cluster, ilp_placement)
    reporting.Reporter.log(f"\n  ILP placement: {total_placed} pods placed total")

    report_placement_metrics(cluster, _placement_pod_counts, greedy_k, k_values)

    # -----------------------------------------------------------------------
    # Step 5: Pod Placement Mapping with Rack Awareness
    # -----------------------------------------------------------------------
    reporting.Reporter.log("\n5. Pod placement mapping with rack awareness...")

    synthetic_placements = collect_synthetic_pods_placement(cluster)
    map_pods_with_rack_awareness(
        cluster=cluster,
        synthetic_placements=synthetic_placements,
        start_cluster=start_cluster,
    )
    for data_center in cluster.config.data_centers:
        dc = data_center["yp_cluster"]
        counts = {"yttabnode": 0, "ytrpcproxy": 0}
        for host in cluster.hosts.values():
            if host.data_center == dc:
                for pod in host.pods:
                    if pod.yt_role in counts and pod.bundle_name:
                        counts[pod.yt_role] += 1
        reporting.Reporter.log(
            f"Target YP cluster {dc}: {counts['yttabnode']} tablet nodes, "
            f"{counts['ytrpcproxy']} RPC proxies"
        )

    return True, ilp_gap
