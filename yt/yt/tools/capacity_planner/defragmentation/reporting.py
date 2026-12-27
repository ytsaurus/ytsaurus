"""Text reports for cluster defragmentation."""

from .metrics import (
    calculate_cluster_resource_utilization,
    calculate_sink_pods_utilization,
)
from .model.host import Host
from .model.cluster import Cluster, ClusterConfig

from io import StringIO
import dataclasses
import sys
from typing import Iterable, Optional


class Reporter:
    """Collect report text and optionally mirror it to stdout."""

    _output = StringIO()
    _verbose = False

    @classmethod
    def reset(cls, verbose: bool = False) -> None:
        """Start a new report with the requested stdout mirroring."""
        cls._output = StringIO()
        cls._verbose = verbose

    @classmethod
    def log(cls, *args, **kwargs) -> None:
        """Append a message to the report."""
        print(*args, **{**kwargs, "file": cls._output})
        if cls._verbose:
            print(*args, **{**kwargs, "file": sys.stdout, "flush": True})

    @classmethod
    def get_output(cls) -> str:
        """Return the accumulated report text."""
        return cls._output.getvalue()


def print_inactive_hosts(hosts: Iterable[Host]) -> None:
    """Report inactive hosts and the reasons they are excluded."""
    for host in hosts:
        Reporter.log(f"  Inactive host {host.hostname}: {host.state.value}")


def print_utilization_by_role(
    utilization: dict,
    total_cpu: float,
    total_mem: float,
    total_net: float,
) -> None:
    """Print resource usage grouped by pod role."""
    Reporter.log("  By role:")
    for role, usage in utilization['used_by_role'].items():
        cpu, mem, net = usage['used_cpu'], usage['used_memory'], usage['used_network']
        cpu_pct = cpu / total_cpu * 100 if total_cpu > 0 else 0
        mem_pct = mem / total_mem * 100 if total_mem > 0 else 0
        net_pct = net / total_net * 100 if total_net > 0 else 0
        Reporter.log(f"    {role} ({usage['count']:,} pods):")
        Reporter.log(f"      CPU:     {cpu/1000:8.0f} / {total_cpu/1000:.0f} k millicores  ({cpu_pct:5.1f}%)")
        Reporter.log(f"      Memory:  {mem/1024**3:8.0f} / {total_mem/1024**3:.0f} GiB              ({mem_pct:5.1f}%)")
        Reporter.log(f"      Network: {net/1024**2:8.0f} / {total_net/1024**2:.0f} MiB/s            ({net_pct:5.1f}%)")


def print_config(config: ClusterConfig) -> None:
    """Print the cluster configuration."""
    Reporter.log("Config:")
    for f in dataclasses.fields(config):
        value = getattr(config, f.name)
        if f.name == 'pod_configurations':
            Reporter.log(f"  pod_configurations ({len(value)} configs):")
            for cfg_name, cfg in value.items():
                Reporter.log(f"    {cfg_name}: {cfg}")
        else:
            Reporter.log(f"  {f.name}: {value}")
    Reporter.log()


def print_data_center_distribution(cluster: Cluster) -> None:
    """Report the projects and resources included in the input snapshot."""
    Reporter.log("YP cluster coverage:")
    for data_center in cluster.config.data_centers:
        dc = data_center["yp_cluster"]
        project = data_center["walle_project"]
        hosts = [host for host in cluster.hosts.values() if host.data_center == dc]
        Reporter.log(
            f"  {dc} (Wall-E: {project}): "
            f"{len(hosts)} hosts, CPU: {sum(h.cpu_total_millicores for h in hosts) / 1000:.1f} cores, "
            f"memory: {sum(h.memory_total_bytes for h in hosts) / 1024**3:.1f} GiB, "
            f"network: {sum(h.network_total_bytes_per_sec for h in hosts) / 1024**2:.1f} MiB/s"
        )


def print_current_utilization(cluster: Cluster) -> None:
    """Print current cluster, sink pod and per-role resource utilization."""
    Reporter.log("0. Current cluster resource utilization:")
    baseline = calculate_cluster_resource_utilization(cluster)
    Reporter.log(
        f"  CPU: {baseline['used_cpu']/1000:.0f}k / {baseline['total_cpu']/1000:.0f}k millicores "
        f"({baseline['cpu_utilization']:.1f}%)"
    )
    Reporter.log(
        f"  Memory: {baseline['used_memory']/1024**3:.0f} / {baseline['total_memory']/1024**3:.0f} GiB "
        f"({baseline['memory_utilization']:.1f}%)"
    )
    Reporter.log(
        f"  Network: {baseline['used_network']/1024**2:.0f} / {baseline['total_network']/1024**2:.0f} MiB/s "
        f"({baseline['network_utilization']:.1f}%)"
    )

    sink = calculate_sink_pods_utilization(cluster)
    Reporter.log(f"  Sink pods ({sink['sink_pods_count']}):")
    Reporter.log(f"    CPU: {sink['used_cpu']/1000:.0f}k millicores ({sink['cpu_utilization']:.1f}%)")
    Reporter.log(f"    Memory: {sink['used_memory']/1024**3:.0f} GiB ({sink['memory_utilization']:.1f}%)")
    Reporter.log(f"    Network: {sink['used_network']/1024**2:.0f} MiB/s ({sink['network_utilization']:.1f}%)")

    print_utilization_by_role(
        baseline, baseline["total_cpu"], baseline["total_memory"], baseline["total_network"]
    )


def print_rack_distribution(
    rack_stats: dict,
    rack_data_nodes: dict,
) -> None:
    """Print rack resources and disk counts."""
    Reporter.log(f"\n  Rack distribution ({len(rack_stats)} racks, sorted by memory):")
    Reporter.log(f"  {'Rack':<30} {'Nodes':>6} {'Memory GiB':>12} {'CPU vcores':>12} {'Net MiB/s':>12}")
    Reporter.log(f"  {'-' * 74}")

    for rack in sorted(rack_stats.keys(), key=lambda r: -rack_stats[r]['memory_gib']):
        s = rack_stats[rack]
        Reporter.log(
            f"  {rack:<30} {s['nodes']:>6,} {s['memory_gib']:>12,.0f} "
            f"{s['cpu_vcores']:>12,.0f} {s['net_mib']:>12,.0f}",
            end=" ",
        )

        hdd_count = 0
        ssd_count = 0
        nvme_count = 0
        for pod in rack_data_nodes[rack]:
            disk_types = pod.disk_types
            hdd_count += sum(1 for disk_type in disk_types if disk_type == 'HDD')
            ssd_count += sum(1 for disk_type in disk_types if disk_type == 'SSD')
            nvme_count += sum(1 for disk_type in disk_types if disk_type == 'NVME')

        Reporter.log(f"(HDD: {hdd_count}, SSD: {ssd_count}, NVME: {nvme_count})")


def print_reserved_racks(
    reserved_rack_count: int,
    reserved_racks: list,
    reserved_hostnames: list,
    reserved_rack_stats: dict,
) -> None:
    """Print resources reserved for rack failure."""
    Reporter.log(f"\n  Reserved for rack failure ({reserved_rack_count} largest racks): {', '.join(reserved_racks)}")
    Reporter.log(f"    Hosts reserved: {len(reserved_hostnames)}")
    Reporter.log(f"    CPU:     {reserved_rack_stats['cpu_vcores']:,.0f} vcores")
    Reporter.log(f"    Memory:  {reserved_rack_stats['memory_gib']:,.0f} GiB")
    Reporter.log(f"    Network: {reserved_rack_stats['net_mib']:,.0f} MiB/s")


def print_placement_resources(cluster: Cluster, pod_counts: dict) -> None:
    """Print host capacity, remaining pod guarantees and required placement resources."""
    hosts = cluster.get_active_hosts()
    used = [host.get_used_resources_from_pods().to_human_dict() for host in hosts]
    configurations = cluster.config.pod_configurations
    Reporter.log(f"\nCluster before placement ({len(hosts)} active hosts):")
    Reporter.log(f"  Pods on hosts: {sum(len(host.pods) for host in hosts):,}")
    Reporter.log(f"  Pods to place: {sum(pod_counts.values()):,}")
    Reporter.log(f"  {'Resource':<25} {'Total':>14} {'Used by pods':>14} {'To place':>14}")
    for label, host_field, used_field, config_field, scale in (
        ("CPU (vcores)", "cpu_total_millicores", "cpu_vcores", "vcpu", 1000),
        ("Memory (GiB)", "memory_total_bytes", "memory_gib", "memory", 1024**3),
        ("Network (MiB/s)", "network_total_bytes_per_sec", "network_mib_per_sec",
         "network", 1024**2),
        ("Disk capacity (GiB)", "disk_total_capacity_bytes", "disk_capacity_gib",
         "disk_capacity", 1024**3),
        ("Disk bandwidth (MiB/s)", "disk_total_bandwidth_bytes_per_sec", "disk_bandwidth_mib_per_sec",
         None, 1024**2),
    ):
        total = sum(getattr(host, host_field) for host in hosts) / scale
        occupied = sum(resources[used_field] for resources in used)
        required = "host-dependent"
        if config_field:
            amount = sum(
                configurations[name][config_field] * count for name, count in pod_counts.items()
            )
            required = f"{amount / scale:,.2f}"
        Reporter.log(f"  {label:<25} {total:>14,.2f} {occupied:>14,.2f} {required:>14}")


def print_weights(
    proportional_weights: dict,
    pod_counts: dict,
) -> None:
    """Print placement weights and required pod counts."""
    Reporter.log("\nWeights:")
    for config_id, w in proportional_weights.items():
        req_c = pod_counts.get(config_id, 0)
        if w > 0 or req_c > 0:
            Reporter.log(f"  {config_id}: {w:.4f}  (required: {req_c})")


def print_placement_utilization(
    heading: str,
    utilization: dict,
    extra_cpu: float,
    extra_memory: float,
    extra_network: float,
    reserved_hosts: list,
    *,
    extra_ratio: float,
    req_cpu_used: float,
    req_mem_used: float,
    req_net_used: float,
    reserved_cpu: float,
    reserved_memory: float,
    reserved_network: float,
    total_cpu: float,
    total_memory: float,
    total_network: float,
) -> None:
    """Print required, extra, reserved and infrastructure resource usage."""
    req_cpu_pct = req_cpu_used / total_cpu * 100 if total_cpu > 0 else 0
    req_mem_pct = req_mem_used / total_memory * 100 if total_memory > 0 else 0
    req_net_pct = req_net_used / total_network * 100 if total_network > 0 else 0
    used_cpu_pct = utilization['used_cpu'] / total_cpu * 100 if total_cpu > 0 else 0
    used_mem_pct = utilization['used_memory'] / total_memory * 100 if total_memory > 0 else 0
    used_net_pct = utilization['used_network'] / total_network * 100 if total_network > 0 else 0
    reserved_cpu_pct = reserved_cpu / total_cpu * 100 if total_cpu > 0 else 0
    reserved_mem_pct = reserved_memory / total_memory * 100 if total_memory > 0 else 0
    reserved_net_pct = reserved_network / total_network * 100 if total_network > 0 else 0
    infra_cpu_pct = utilization['infra_cpu'] / total_cpu * 100 if total_cpu > 0 else 0
    infra_mem_pct = utilization['infra_memory'] / total_memory * 100 if total_memory > 0 else 0

    Reporter.log(f"\n  Extra / Required pods: +{extra_ratio * 100:.2f}%")
    Reporter.log(heading)
    Reporter.log("  Required only:")
    Reporter.log(f"    CPU:     {req_cpu_used/1000:8.0f} / {total_cpu/1000:.0f} k millicores  ({req_cpu_pct:5.1f}%)")
    Reporter.log(f"    Memory:  {req_mem_used/1024**3:8.0f} / {total_memory/1024**3:.0f} GiB              ({req_mem_pct:5.1f}%)")
    Reporter.log(f"    Network: {req_net_used/1024**2:8.0f} / {total_network/1024**2:.0f} MiB/s            ({req_net_pct:5.1f}%)")
    Reporter.log("  Required + extra:")
    Reporter.log(f"    CPU:     {utilization['used_cpu']/1000:8.0f} / {total_cpu/1000:.0f} k millicores  ({used_cpu_pct:5.1f}%)")
    Reporter.log(
        f"    Memory:  {utilization['used_memory']/1024**3:8.0f} / {total_memory/1024**3:.0f} GiB              ({used_mem_pct:5.1f}%)"
    )
    Reporter.log(
        f"    Network: {utilization['used_network']/1024**2:8.0f} / {total_network/1024**2:.0f} MiB/s            ({used_net_pct:5.1f}%)"
    )
    Reporter.log("  Extra contribution:")
    Reporter.log(f"    CPU:     +{extra_cpu/1000:.0f} k millicores  (+{used_cpu_pct - req_cpu_pct:.1f}%)")
    Reporter.log(f"    Memory:  +{extra_memory/1024**3:.0f} GiB              (+{used_mem_pct - req_mem_pct:.1f}%)")
    Reporter.log(f"    Network: +{extra_network/1024**2:.0f} MiB/s            (+{used_net_pct - req_net_pct:.1f}%)")
    reserved_racks = sorted({host.rack for host in reserved_hosts})
    Reporter.log(
        f"  Reserved for rack failure ({', '.join(reserved_racks)}, {len(reserved_hosts)} nodes):"
    )
    Reporter.log(
        f"    CPU:     {reserved_cpu/1000:8.0f} / {total_cpu/1000:.0f} k millicores  ({reserved_cpu_pct:5.1f}%)"
    )
    Reporter.log(
        f"    Memory:  {reserved_memory/1024**3:8.0f} / {total_memory/1024**3:.0f} GiB              ({reserved_mem_pct:5.1f}%)"
    )
    Reporter.log(
        f"    Network: {reserved_network/1024**2:8.0f} / {total_network/1024**2:.0f} MiB/s            ({reserved_net_pct:5.1f}%)"
    )
    Reporter.log("  Infra tax:")
    Reporter.log(
        f"    CPU:     {utilization['infra_cpu']/1000:8.0f} / {total_cpu/1000:.0f} k millicores  ({infra_cpu_pct:5.1f}%)"
    )
    Reporter.log(
        f"    Memory:  {utilization['infra_memory']/1024**3:8.0f} / {total_memory/1024**3:.0f} GiB              ({infra_mem_pct:5.1f}%)"
    )
    print_utilization_by_role(utilization, total_cpu, total_memory, total_network)


def print_placement_statistics(
    config: ClusterConfig,
    pod_counts: dict,
    greedy_k: dict,
    k_values: dict,
    proportional_weights: dict,
) -> None:
    """Compare required, greedy and ILP pod counts."""
    Reporter.log("\n" + "=" * 72)
    Reporter.log("PLACEMENT STATISTICS")
    Reporter.log("=" * 72)
    Reporter.log(f"\n  {'Config':<25} {'Required':>10} {'Greedy+':>9} {'ILP+':>7} {'Total':>8} {'Weight':>8}")
    Reporter.log(f"  {'-' * 69}")
    total_required = total_greedy_extra = total_ilp_extra = 0
    for config_id in config.pod_configurations:
        required = pod_counts.get(config_id, 0)
        g_extra = greedy_k.get(config_id, 0)
        ilp_extra = k_values.get(config_id, 0)
        weight = proportional_weights.get(config_id, 0.0)
        if required > 0 or ilp_extra > 0:
            if ilp_extra > g_extra:
                improvement = f" (+{ilp_extra - g_extra})"
            elif ilp_extra == g_extra:
                improvement = " (=)"
            else:
                improvement = f" (-{g_extra - ilp_extra})"
            Reporter.log(
                f"  {config_id:<25} {required:>10,} {g_extra:>9,} {ilp_extra:>7,}{improvement:<9} "
                f"{required + ilp_extra:>8,} {weight:>8.4f}"
            )
            total_required += required
            total_greedy_extra += g_extra
            total_ilp_extra += ilp_extra
    Reporter.log(f"  {'-' * 69}")
    Reporter.log(
        f"  {'TOTAL':<25} {total_required:>10,} {total_greedy_extra:>9,} {total_ilp_extra:>7,}"
        f"          {total_required + total_ilp_extra:>8,}"
    )
    if total_ilp_extra > total_greedy_extra:
        Reporter.log(f"\n  ILP improved greedy by +{total_ilp_extra - total_greedy_extra} pods")
    elif total_ilp_extra == total_greedy_extra:
        Reporter.log("\n  ILP matched greedy result")


def print_greedy_baseline_placement(
    config: ClusterConfig,
    pod_counts: dict,
    extra_counts: dict,
    failure: Optional[str] = None,
) -> None:
    """Report the greedy outcome and pod counts for a successful placement."""
    if failure is not None:
        Reporter.log("  Greedy failed: could not place all required pods")
        Reporter.log(f"    {failure}")
        Reporter.log("  Continuing with ILP without a greedy warm start")
        return
    Reporter.log(
        f"  Greedy succeeded: all required pods placed; {sum(extra_counts.values())} extra pods"
    )
    Reporter.log(f"\n  {'Config':<25} {'Required':>10} {'Extra':>8} {'Total':>8}")
    Reporter.log(f"  {'-' * 55}")
    for cn in config.pod_configurations:
        req_cnt = pod_counts.get(cn, 0)
        extra = extra_counts.get(cn, 0)
        if req_cnt > 0 or extra > 0:
            Reporter.log(f"  {cn:<25} {req_cnt:>10,} {extra:>8,} {req_cnt + extra:>8,}")
    Reporter.log(f"  {'-' * 55}")
    total_required = sum(pod_counts.get(cn, 0) for cn in config.pod_configurations)
    Reporter.log(
        f"  {'TOTAL':<25} {total_required:>10,} {sum(extra_counts.values()):>8,} "
        f"{total_required + sum(extra_counts.values()):>8,}"
    )


def print_pod_counts(counts: dict) -> None:
    """Print positive pod counts by configuration."""
    for config_id, count in counts.items():
        if count > 0:
            Reporter.log(f"    {config_id}: {count}")
