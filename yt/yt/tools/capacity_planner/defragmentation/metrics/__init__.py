"""Placement metrics and their resource utilization report."""

from ..model.cluster import Cluster
from ..model.host import Host, HostState, PodResources

from dataclasses import asdict, dataclass
from typing import Dict, List, Optional


UTILIZATION_ROLES = ('yttabnode', 'ytrpcproxy', 'ytdatnode', 'ytexenode')


@dataclass
class ResourcesStat:
    """Object count and resources in schema units."""

    count: int
    cpu_millicores: int
    memory_bytes: int
    network_bytes_per_sec: int


class PodResourcesStat(ResourcesStat):
    """Pod counts and full resource guarantees."""

    @classmethod
    def from_pods(cls, pods: List[PodResources]) -> "PodResourcesStat":
        """Count pods and summarize their full resource guarantees."""
        return cls(
            count=len(pods),
            cpu_millicores=int(sum(pod.vcpu_guarantee for pod in pods)),
            memory_bytes=int(sum(pod.memory_guarantee for pod in pods)),
            network_bytes_per_sec=int(sum(pod.network_guarantee for pod in pods)),
        )


class HostResourcesStat(ResourcesStat):
    """Host counts and total resources."""

    @classmethod
    def from_hosts(cls, hosts: List[Host]) -> "HostResourcesStat":
        """Count hosts and summarize their total resources."""
        return cls(
            count=len(hosts),
            cpu_millicores=sum(host.cpu_total_millicores for host in hosts),
            memory_bytes=sum(host.memory_total_bytes for host in hosts),
            network_bytes_per_sec=sum(host.network_total_bytes_per_sec for host in hosts),
        )


def calculate_pod_metrics(hosts: List[Host]) -> Dict[str, int]:
    """Summarize pod counts and guarantees by role in schema units."""
    pods_by_role = {role: [] for role in (*UTILIZATION_ROLES, "other")}
    for host in hosts:
        for pod in host.pods:
            role = pod.yt_role if pod.yt_role in UTILIZATION_ROLES else "other"
            pods_by_role[role].append(pod)
    return {
        f"{role}_{name}": value
        for role, pods in pods_by_role.items()
        for name, value in asdict(PodResourcesStat.from_pods(pods)).items()
        if role != "other" or name != "count"
    }


def report_placement_metrics(
    cluster: Cluster,
    pod_counts: Dict[str, int],
    greedy_k: Dict[str, int],
    k_values: Dict[str, int],
) -> None:
    """Print placement statistics and resource utilization."""
    from .. import reporting

    config = cluster.config
    utilization = calculate_cluster_resource_utilization(cluster)

    extra_cpu = sum(k_values.get(c, 0) * config.pod_configurations[c]['vcpu'] for c in k_values)
    extra_memory = sum(k_values.get(c, 0) * config.pod_configurations[c]['memory'] for c in k_values)
    extra_network = sum(k_values.get(c, 0) * config.pod_configurations[c]['network'] for c in k_values)

    req_cpu_used = utilization['used_cpu'] - extra_cpu
    req_mem_used = utilization['used_memory'] - extra_memory
    req_net_used = utilization['used_network'] - extra_network

    reserved_hosts = [cluster.hosts[name] for name in cluster.reserved_hostnames]
    reserved_cpu = sum(host.cpu_total_millicores for host in reserved_hosts)
    reserved_memory = sum(host.memory_total_bytes for host in reserved_hosts)
    reserved_network = sum(host.network_total_bytes_per_sec for host in reserved_hosts)

    total_cpu = utilization['total_cpu'] + reserved_cpu
    total_memory = utilization['total_memory'] + reserved_memory
    total_network = utilization['total_network'] + reserved_network

    reporting.print_placement_statistics(
        config, pod_counts, greedy_k, k_values,
        cluster.bundles.calculate_proportional_weights(config.pod_configurations),
    )
    total_ilp_extra = sum(
        k_values.get(name, 0)
        for name in config.pod_configurations
        if pod_counts.get(name, 0) > 0 or k_values.get(name, 0) > 0
    )

    total_nodes_and_proxies = utilization['total_nodes'] + utilization['total_proxies']
    required_for_ratio = total_nodes_and_proxies - total_ilp_extra
    extra_ratio = (total_ilp_extra / required_for_ratio) if required_for_ratio > 0 else 0.0

    reporting.print_placement_utilization(
        "\nCluster resource utilization (excluding sink pods, full cluster):",
        utilization, extra_cpu, extra_memory, extra_network, reserved_hosts,
        extra_ratio=extra_ratio,
        req_cpu_used=req_cpu_used,
        req_mem_used=req_mem_used,
        req_net_used=req_net_used,
        reserved_cpu=reserved_cpu,
        reserved_memory=reserved_memory,
        reserved_network=reserved_network,
        total_cpu=total_cpu,
        total_memory=total_memory,
        total_network=total_network,
    )


def calculate_metrics(
    before: Cluster,
    after: Cluster,
    ilp_gap: Optional[float],
    *,
    placement_succeeded: bool,
) -> dict:
    """Calculate metrics and managed pod growth relative to the initial placement."""
    result = {"ilp_gap": ilp_gap}
    for state in HostState:
        hosts = [host for host in after.hosts.values() if host.state == state]
        snapshot = HostResourcesStat.from_hosts(hosts)
        result.update({
            f"{state.value}_host_{name}": value
            for name, value in asdict(snapshot).items()
        })
    for stage, cluster in (("before", before), ("after", after)):
        snapshot = calculate_pod_metrics(cluster.get_active_hosts())
        result.update({
            f"{stage}_{name}": value if stage == "before" or placement_succeeded else None
            for name, value in snapshot.items()
        })
    active_hosts = after.get_active_hosts()
    reserved_hosts = [
        host for host in after.hosts.values() if host.state == HostState.RESERVED
    ]
    result["reserved_cpu_vcores"] = sum(host.cpu_total_millicores for host in reserved_hosts) / 1000
    result["reserved_memory_gib"] = sum(host.memory_total_bytes for host in reserved_hosts) / 1024**3
    result["reserved_network_mib"] = sum(
        host.network_total_bytes_per_sec for host in reserved_hosts
    ) / 1024**2
    tax = [host.get_infra_tax() for host in active_hosts]
    result["infra_tax_cpu"] = sum(cpu for cpu, memory in tax)
    result["infra_tax_mem"] = sum(memory for cpu, memory in tax)

    before_pods = [
        pod for host in before.get_active_hosts() for pod in host.pods
        if pod.yt_role in ("yttabnode", "ytrpcproxy")
    ]
    after_pods = [
        pod for host in active_hosts for pod in host.pods
        if pod.yt_role in ("yttabnode", "ytrpcproxy")
    ]
    extra_count = len(after_pods) - len(before_pods) if placement_succeeded else 0
    result["extra_ratio"] = extra_count / len(before_pods) if before_pods else 0.0
    hosts = active_hosts + reserved_hosts
    for name, attribute, total, unit in (
        ("cpu", "vcpu_guarantee", sum(h.cpu_total_millicores for h in hosts), 1000),
        ("memory", "memory_guarantee", sum(h.memory_total_bytes for h in hosts), 1024**3),
        ("network", "network_guarantee", sum(h.network_total_bytes_per_sec for h in hosts),
         1024**2),
    ):
        extra = (
            sum(getattr(pod, attribute) for pod in after_pods)
            - sum(getattr(pod, attribute) for pod in before_pods)
        ) if placement_succeeded else 0
        suffix = {"cpu": "cores", "memory": "gib", "network": "mib"}[name]
        result[f"extra_{name}_{suffix}"] = extra / unit
        result[f"extra_{name}_pct"] = extra / total * 100 if total > 0 else 0.0
    return result


def calculate_cluster_resource_utilization(cluster: Cluster) -> dict:
    active_hosts = cluster.get_active_hosts()
    total_cpu = sum(h.cpu_total_millicores for h in active_hosts)
    total_mem = sum(h.memory_total_bytes for h in active_hosts)
    total_net = sum(h.network_total_bytes_per_sec for h in active_hosts)
    total_nodes = sum(len(h.get_pods_by_role('yttabnode')) for h in active_hosts)
    total_proxies = sum(len(h.get_pods_by_role('ytrpcproxy')) for h in active_hosts)

    used_by_role = {
        role: {'count': 0, 'used_cpu': 0, 'used_memory': 0, 'used_network': 0} for role in UTILIZATION_ROLES
    }

    used_cpu = used_mem = used_net = 0
    for host in active_hosts:
        for pod in host.pods:
            if not pod.yt_sink_pod:
                used_cpu += pod.vcpu_guarantee
                used_mem += pod.memory_guarantee
                used_net += pod.network_guarantee

            if pod.yt_role in used_by_role:
                role_usage = used_by_role[pod.yt_role]
                role_usage['count'] += 1
                role_usage['used_cpu'] += pod.vcpu_guarantee
                role_usage['used_memory'] += pod.memory_guarantee
                role_usage['used_network'] += pod.network_guarantee

    infra_cpu = infra_mem = 0
    for host in active_hosts:
        h_cpu, h_mem = host.get_infra_tax()
        infra_cpu += h_cpu
        infra_mem += h_mem

    return {
        'total_nodes': total_nodes,
        'total_proxies': total_proxies,
        'total_cpu': total_cpu,
        'total_memory': total_mem,
        'total_network': total_net,
        'used_cpu': used_cpu,
        'used_memory': used_mem,
        'used_network': used_net,
        'used_by_role': used_by_role,
        'infra_cpu': infra_cpu,
        'infra_memory': infra_mem,
        'cpu_utilization': (used_cpu / total_cpu * 100) if total_cpu > 0 else 0,
        'memory_utilization': (used_mem / total_mem * 100) if total_mem > 0 else 0,
        'network_utilization': (used_net / total_net * 100) if total_net > 0 else 0,
    }


def calculate_sink_pods_utilization(cluster: Cluster) -> dict:
    """Resource usage of sink pods only."""
    active_hosts = cluster.get_active_hosts()

    total_cpu = sum(h.cpu_total_millicores for h in active_hosts)
    total_mem = sum(h.memory_total_bytes for h in active_hosts)
    total_net = sum(h.network_total_bytes_per_sec for h in active_hosts)

    used_cpu = used_mem = used_net = 0
    sink_pods_count = 0
    for host in active_hosts:
        for pod in host.pods:
            if pod.yt_sink_pod:
                used_cpu += pod.vcpu_guarantee
                used_mem += pod.memory_guarantee
                used_net += pod.network_guarantee
                sink_pods_count += 1

    return {
        'total_cpu': total_cpu,
        'total_memory': total_mem,
        'total_network': total_net,
        'used_cpu': used_cpu,
        'used_memory': used_mem,
        'used_network': used_net,
        'sink_pods_count': sink_pods_count,
        'cpu_utilization': (used_cpu / total_cpu * 100) if total_cpu > 0 else 0,
        'memory_utilization': (used_mem / total_mem * 100) if total_mem > 0 else 0,
        'network_utilization': (used_net / total_net * 100) if total_net > 0 else 0,
    }
