"""
Defragmentation pipeline entry point.

run_defragmentation() prepares the cluster, runs placement and returns
its report, solver gap, cluster snapshots and pod creation/removal plans.
"""

from copy import deepcopy
from typing import Optional

from .preprocessing.filter_hosts import filter_hosts, reserve_racks
from .preprocessing.filter_pods import (
    remove_bundle_pods,
    remove_excess_pods,
    remove_spare_pods,
    shrink_sink_pods,
)
from .preprocessing.resource_limits import raise_network_limits, raise_cpu_limits
from .migration_details import apply_new_bundle_targets
from .model.cluster import Cluster
from . import reporting
from .placement.pipeline import run_placement
from .pod_plans import build_pod_plans
from .validation import validate_bundles_with_yt

from yt.wrapper import YtClient


def run_defragmentation(
    hosts_csv: str,
    pods_csv: str,
    *,
    # Migration details (JSON-decoded dict with "sizes" and "assignments" keys)
    migration_details: Optional[dict] = None,
    cluster_name: str,
    pod_configurations: dict,
    # ILP time limit
    ilp_time_limit_sec: int = 3600,
    verbose: bool = False,
    # None selects all bundles; an empty list selects none.
    bundles_to_reallocate: list = None,
    yt_token: Optional[str] = None,
    config_overrides: Optional[dict] = None,
) -> tuple:
    """Run the defragmentation pipeline.

    Returns:
        (stats_text, placement_succeeded, ilp_gap, start_cluster, after_cluster, pods_to_remove, pods_to_create).
    """
    reporting.Reporter.reset(verbose=verbose)
    cluster = Cluster.from_csv(
        hosts_csv, pods_csv, cluster_name, pod_configurations=pod_configurations, config_overrides=config_overrides,
    )
    config = cluster.config

    validate_bundles_with_yt(cluster, YtClient(proxy=config.yt_proxy, token=yt_token))

    config = cluster.config
    shrink_sink_pods(cluster)
    start_cluster = deepcopy(cluster)

    filter_hosts(cluster, verbose=verbose)
    if config.remove_spare:
        remove_spare_pods(cluster)

    remove_bundle_pods(cluster, bundles=bundles_to_reallocate)

    if config.reserved_rack_count > 0:
        reserve_racks(cluster)

    if config.raise_network_limits:
        raise_network_limits(cluster)

    if config.raise_cpu_limits:
        raise_cpu_limits(cluster)

    remove_excess_pods(cluster)

    if migration_details is not None and migration_details.get("sizes"):
        apply_new_bundle_targets(
            cluster,
            config,
            migration_details,
            bundles_to_reallocate,
        )

    placement_succeeded, ilp_gap = run_placement(
        cluster,
        start_cluster,
        ilp_time_limit_sec=ilp_time_limit_sec,
        verbose=verbose,
    )

    if placement_succeeded:
        pods_to_remove, pods_to_create = build_pod_plans(start_cluster, cluster)
    else:
        pods_to_remove = {"tabnodes_by_bundle": {}, "rpcproxies_by_bundle": {}}
        pods_to_create = {"tabnodes_by_bundle": {}, "rpcproxies_by_bundle": {}}
    return (
        reporting.Reporter.get_output(),
        placement_succeeded,
        ilp_gap,
        start_cluster.to_dict(),
        cluster.to_dict(),
        pods_to_remove,
        pods_to_create,
    )
