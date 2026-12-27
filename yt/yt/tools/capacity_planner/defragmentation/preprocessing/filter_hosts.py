"""Filter hosts before reserving racks and placing pods."""

from ..reporting import Reporter, print_inactive_hosts
from ..model.host import HostState
from ..model.cluster import Cluster
from ..model.helpers import classify_pod
from .. import reporting


def filter_hosts(cluster: Cluster, verbose: bool = False) -> None:
    """Evacuate managed pods from hosts classified as ineligible for placement."""
    print_inactive_hosts(
        host for host in cluster.hosts.values()
        if host.state not in (HostState.NORMAL, HostState.RESERVED)
    )
    for host in cluster.hosts.values():
        if host.state in (HostState.NORMAL, HostState.RESERVED):
            continue
        for pod in list(host.pods):
            if pod.bundle_name and pod.yt_role in ("yttabnode", "ytrpcproxy"):
                host.remove_pod(pod.pod_id)
        if verbose:
            Reporter.log(f"Node {host.hostname} filtered: {host.state.value}")
    Reporter.log(
        f"  {len(cluster.get_active_hosts())} / {len(cluster.hosts)} hosts eligible for placement"
    )


def reserve_racks(cluster: Cluster) -> None:
    """Reserve the largest racks, accounting for pods evacuated from them."""
    reserved_rack_count = cluster.config.reserved_rack_count
    rack_stats = {}
    rack_data_nodes = {}
    active_hosts = cluster.get_active_hosts()
    for host in active_hosts:
        rack = host.rack
        if not rack:
            continue
        if rack not in rack_stats:
            rack_stats[rack] = {'nodes': 0, 'memory_gib': 0.0, 'cpu_vcores': 0.0, 'net_mib': 0.0}
            rack_data_nodes[rack] = []
        rack_stats[rack]['nodes'] += 1
        rack_stats[rack]['memory_gib'] += host.memory_total_bytes / 1024**3
        rack_stats[rack]['cpu_vcores'] += host.cpu_total_millicores / 1000
        rack_stats[rack]['net_mib'] += host.network_total_bytes_per_sec / 1024**2

        rack_data_nodes[rack].extend(host.get_pods_by_role('ytdatnode'))

    reserved_racks = sorted(rack_stats.keys(), key=lambda r: -rack_stats[r]['memory_gib'])[:reserved_rack_count]
    reserved_rack_stats = {
        'nodes': sum(rack_stats[r]['nodes'] for r in reserved_racks),
        'memory_gib': sum(rack_stats[r]['memory_gib'] for r in reserved_racks),
        'cpu_vcores': sum(rack_stats[r]['cpu_vcores'] for r in reserved_racks),
        'net_mib': sum(rack_stats[r]['net_mib'] for r in reserved_racks),
    }
    reserved_hostnames = [
        host.hostname for host in active_hosts if host.rack in reserved_racks
    ]

    for hostname in reserved_hostnames:
        host = cluster.hosts[hostname]
        for pod in list(host.pods):
            if classify_pod(pod, cluster.config.pod_configurations) is not None:
                host.remove_pod(pod.pod_id)

    for hostname in reserved_hostnames:
        cluster.hosts[hostname].state = HostState.RESERVED

    reporting.print_rack_distribution(rack_stats, rack_data_nodes)
    reporting.print_reserved_racks(
        reserved_rack_count, reserved_racks, reserved_hostnames, reserved_rack_stats,
    )
