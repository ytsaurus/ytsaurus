"""Core cluster data model."""

import dataclasses
from copy import deepcopy
from dataclasses import dataclass
from typing import TYPE_CHECKING, Dict, List, Optional

if TYPE_CHECKING:
    from pandas import DataFrame

if __package__:
    from .bundle_control import BundleControl
    from .host import Host, HostState, PodResources
else:
    from bundle_control import BundleControl
    from host import Host, HostState, PodResources


# ---------------------------------------------------------------------------
# ClusterConfig — all cluster-specific constants in one place
# ---------------------------------------------------------------------------


@dataclass
class ClusterConfig:
    """Cluster-specific configuration, passed through the whole pipeline."""

    data_centers: List[Dict[str, str]]
    pod_configurations: Dict[str, dict]  # config_id -> configuration
    antiaffinity: Dict[str, int]  # yt_role -> max pods per host
    host_filter: dict
    yt_proxy: str  # YT cluster to query

    remove_spare: bool = False

    # Sink pod constraints
    min_sink_vcpu: int = 4000  # millicores
    min_sink_memory_mib: int = 8192  # MiB
    min_sink_network: int = 0  # bytes/s
    min_sink_disk_capacity: int = 0  # bytes
    min_sink_disk_bandwidth: int = 0  # bytes/s

    # Per-host resource reserves (subtracted from effective free resources)
    memory_reserve_mib: int = 0  # MiB
    vcpu_reserve: int = 0  # millicores
    network_reserve: int = 0  # bytes/s
    disk_capacity_reserve: int = 0  # bytes
    disk_bandwidth_reserve: int = 0  # bytes/s

    # Infrastructure tax (reserved for system/OS, not available to pods).
    # Applied as max(total * rel_tax, abs_tax * numa_count).
    # abs_tax is per NUMA node; rel_tax is a fraction of total host resources.
    use_new_infra_tax: bool = False

    infra_cpu_rel_tax: float = 0.0  # fraction of total vCPU (0.0–1.0)
    infra_cpu_abs_tax: int = 2000  # millicores per NUMA node
    infra_memory_rel_tax: float = 0.1  # fraction of total memory (0.0–1.0)
    infra_memory_abs_tax: int = 0  # MiB per NUMA node

    # Network guarantee adjustments
    raise_network_limits: bool = False
    data_node_network_guarantee: int = 600  # MiB/s
    timestamp_provider_network_guarantee: int = 25  # MiB/s
    master_cache_network_guarantee: int = 500  # MiB/s

    raise_cpu_limits: bool = False

    # Placement settings
    random_seed: int = 42
    reserved_rack_count: int = 2

    def to_dict(self) -> dict:
        return dataclasses.asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> 'ClusterConfig':
        return cls(**d)


@dataclass
class PodAllocation:
    pod_id: str
    yt_pod_name: str
    bundle_controller_annotations: Dict
    user_tags: List[str]
    decommissioned: bool
    proxy_role: Optional[str]
    config_id: str = ''
    human_config_name: str = ''
    yt_role: str = ''

    @property
    def bundle_name(self) -> Optional[str]:
        """Return the allocated bundle name, if present."""
        annotations = self.bundle_controller_annotations
        return annotations.get("allocated_for_bundle") if isinstance(annotations, dict) else None

    def __post_init__(self):
        if self.bundle_controller_annotations is None:
            self.bundle_controller_annotations = {}
        if self.user_tags is None:
            self.user_tags = []

    @classmethod
    def from_pod_resources(cls, pod: PodResources, config_id: str) -> "PodAllocation":
        """Copy pod metadata into a relocation record."""
        return cls(
            pod_id=pod.pod_id,
            yt_pod_name=pod.yt_pod_name,
            bundle_controller_annotations=(pod.yt_bundle_controller_annotations or {}).copy(),
            user_tags=list(pod.yt_user_tags) if pod.yt_user_tags else [],
            decommissioned=pod.yt_decommissioned,
            proxy_role=pod.yt_proxy_role,
            config_id=config_id,
            yt_role=pod.yt_role,
        )


@dataclass
class TargetLocation:
    hostname: str
    numa_node_id: Optional[int]
    rack: str
    yt_pod_name: str


@dataclass
class PodAllocationWithTarget(PodAllocation):
    target_location: Optional[TargetLocation] = None

    def __post_init__(self):
        super().__post_init__()


# ---------------------------------------------------------------------------
# Cluster
# ---------------------------------------------------------------------------


class Cluster:
    def __init__(self, config: ClusterConfig):
        self.hosts: Dict[str, Host] = {}

        self.bundles = BundleControl()
        self.config = config

    @property
    def reserved_hostnames(self) -> List[str]:
        """Return the names of currently reserved hosts."""
        return [
            hostname for hostname, host in self.hosts.items()
            if host.state == HostState.RESERVED
        ]

    @classmethod
    def from_csv(
        cls,
        hosts_csv: str,
        pods_csv: str,
        cluster_name: str,
        *,
        pod_configurations: dict,
        config_overrides: Optional[dict] = None,
    ) -> "Cluster":
        """Initialize a cluster from CSV snapshots and its named configuration."""
        from ..configs import get_config
        from .. import reporting

        import pandas as pd

        hosts_df = pd.read_csv(hosts_csv)
        pods_df = pd.read_csv(pods_csv)
        cluster = cls(get_config(
            cluster_name, pods_df, pod_configurations, config_overrides=config_overrides,
        ))
        cluster.load_from_dataframes(hosts_df, pods_df)
        reporting.print_config(cluster.config)
        reporting.print_data_center_distribution(cluster)
        return cluster

    def update_config(self, new_config: ClusterConfig):
        """Replace cluster config and propagate to all hosts."""
        self.config = new_config
        for host in self.hosts.values():
            host.update_config(new_config)

    def add_host(self, hostname: str, host_data: dict):
        self.hosts[hostname] = Host(hostname, host_data, config=self.config)

    def add_pod_to_host(self, hostname: str, pod: PodResources):
        if hostname in self.hosts:
            host = self.hosts[hostname]
            if host.state != HostState.NORMAL:
                raise ValueError(f"Cannot place pods on host {hostname}: {host.state.value}")
            host.add_pod(pod)
        else:
            raise ValueError(f"Host {hostname} not found in cluster")

    def get_host(self, hostname: str) -> Optional[Host]:
        return self.hosts.get(hostname)

    def get_active_hosts(self) -> List[Host]:
        return [
            host
            for host in self.hosts.values()
            if host.state == HostState.NORMAL
        ]

    def load_from_dataframes(self, hosts_df: "DataFrame", pods_df: "DataFrame") -> None:
        """Load cluster data from host and pod dataframes."""
        print(f"Loaded {len(hosts_df)} hosts")
        print(f"Loaded {len(pods_df)} pods")

        for _, row in hosts_df.iterrows():
            self.add_host(row['hostname'], row.to_dict())

        for _, row in pods_df.iterrows():
            pod = PodResources.from_row(row)

            hostname = row['node_id']
            if hostname in self.hosts:
                self.hosts[hostname].pods.append(pod)
            else:
                print(f"Warning: Pod {pod.pod_id} references unknown host {hostname}")

        for host in self.hosts.values():
            host.state = host.get_placement_state(self.config.host_filter)

        print("\nValidating resource consistency...")
        inconsistent = 0
        for _, row in hosts_df.fillna(0).iterrows():
            host = self.hosts[row["hostname"]]
            used = host.get_used_resources_from_pods()
            csv_cpu = round(row.get("cpu_used_vcores", 0) * 1000)
            csv_memory = round(row.get("memory_used_gib", 0) * 1024**3)
            csv_network = round(row.get("network_used_bandwidth_mib", 0) * 1024**2)
            if (
                abs(used.cpu_millicores - csv_cpu) > 100
                or abs(used.memory_bytes - csv_memory) > 0.1 * 1024**3
                or abs(used.network_bytes_per_sec - csv_network) > 1024**2
            ):
                inconsistent += 1

        print(f"Cluster loaded: {len(self.hosts)} hosts, " f"{sum(len(h.pods) for h in self.hosts.values())} pods")
        if inconsistent:
            print(f"WARNING: {inconsistent} hosts have resource inconsistencies")
        else:
            print("All host resources are consistent with pod data")

    def to_dict(self) -> dict:
        return {
            'config': self.config.to_dict(),
            'hosts': {hn: h.to_dict() for hn, h in self.hosts.items()},
            'bundles': deepcopy(self.bundles.targets),
        }

    @classmethod
    def from_dict(cls, d: dict, config: ClusterConfig) -> 'Cluster':
        cluster = cls(config)
        for hn, hd in d['hosts'].items():
            hd_copy = dict(hd)
            pods_raw = hd_copy.pop('pods', [])
            cluster.add_host(hn, hd_copy)
            cluster.hosts[hn].pods = [PodResources(**p) for p in pods_raw]
        cluster.bundles.targets = deepcopy(d.get("bundles", {}))
        return cluster
