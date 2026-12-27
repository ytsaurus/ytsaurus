"""Adjust pod resource guarantees before placement."""

from ..model.cluster import Cluster


def raise_network_limits(cluster: Cluster) -> None:
    print("Raising data node network limits based on disk configuration...")
    cfg = cluster.config
    for host in cluster.get_active_hosts():
        for pod in host.pods:
            if pod.yt_role == 'ytdatnode':
                pod.network_guarantee = cfg.data_node_network_guarantee * 1024**2
            elif pod.yt_role == 'yttimestampprovider':
                pod.network_guarantee = cfg.timestamp_provider_network_guarantee * 1024**2
            elif pod.yt_role == 'ytmastercache':
                pod.network_guarantee = cfg.master_cache_network_guarantee * 1024**2


def raise_cpu_limits(cluster: Cluster) -> None:
    print("Raising data node CPU limits based on disk configuration...")
    for host in cluster.get_active_hosts():
        for pod in host.pods:
            if pod.yt_role == 'ytdatnode':
                hdd_count = sum(1 for disk_type in pod.disk_types if disk_type == 'HDD')
                ssd_count = sum(1 for disk_type in pod.disk_types if disk_type == 'SSD')
                nvme_count = sum(1 for disk_type in pod.disk_types if disk_type == 'NVME')
                pod.vcpu_guarantee = int((1 + hdd_count * 0.5 + ssd_count * 1.5 + nvme_count * 6) * 1000)
