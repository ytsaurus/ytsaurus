"""Host resources shared by the main process and solver; stdlib only."""

import dataclasses
import json
import random
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Collection, Dict, List, Optional, Set, Tuple

if __package__:
    from .helpers import is_na, classify_pod
else:
    from helpers import is_na, classify_pod

if TYPE_CHECKING:
    from .cluster import ClusterConfig


class HostState(str, Enum):
    """Host placement eligibility and exclusion reasons."""

    NORMAL = "normal"
    RESERVED = "reserved"
    WALLE_UNAVAILABLE = "walle_unavailable"
    INVALID_RESOURCES = "invalid_resources"
    NO_LIVE_EXE_NODE = "no_live_exe_node"
    ALLOCATIONS_DISABLED = "allocations_disabled"


@dataclass(frozen=True)
class Resources:
    """Resource quantities in millicores, bytes and bytes per second."""

    cpu_millicores: int
    memory_bytes: int
    network_bytes_per_sec: int
    disk_capacity_bytes: int
    disk_bandwidth_bytes_per_sec: int

    def to_human_dict(self) -> Dict[str, float]:
        """Return resources in cores, GiB and MiB per second."""
        return {
            "cpu_vcores": self.cpu_millicores / 1000,
            "memory_gib": self.memory_bytes / 1024**3,
            "network_mib_per_sec": self.network_bytes_per_sec / 1024**2,
            "disk_capacity_gib": self.disk_capacity_bytes / 1024**3,
            "disk_bandwidth_mib_per_sec": self.disk_bandwidth_bytes_per_sec / 1024**2,
        }


@dataclass
class NumaSlotResources:
    vcpu: int  # millicores
    ram: int  # MiB


@dataclass
class PodResources:
    pod_id: str
    yt_sink_pod: bool
    vcpu_guarantee: int  # millicores
    memory_guarantee: int  # bytes
    network_guarantee: int  # bytes/s
    disk_capacity: int  # bytes
    disk_bandwidth_guarantee: int  # bytes/s
    numa_node_id: Optional[int]
    yt_role: str
    yt_pod_name: str = ''
    yt_bundle_controller_annotations: Dict = field(default_factory=dict)
    yt_decommissioned: bool = False
    yt_proxy_role: Optional[str] = None
    yt_user_tags: List[str] = field(default_factory=list)
    yt_tags: List[str] = field(default_factory=list)
    yt_state: str = ''
    yt_alive: bool = False
    disk_types: List[str] = field(default_factory=list)
    target_hostname: Optional[str] = None

    @property
    def bundle_name(self) -> Optional[str]:
        """Return the allocated bundle name, if present."""
        annotations = self.yt_bundle_controller_annotations
        return annotations.get("allocated_for_bundle") if isinstance(annotations, dict) else None

    @classmethod
    def from_row(cls, row) -> "PodResources":
        """Build a pod from a CSV/DataFrame row, converting resources to raw units."""
        bca = {}
        if 'yt_bundle_controller_annotations' in row and not is_na(row['yt_bundle_controller_annotations']):
            bca = json.loads(row['yt_bundle_controller_annotations'])

        yt_user_tags = []
        if 'yt_user_tags' in row and not is_na(row['yt_user_tags']):
            yt_user_tags = json.loads(row['yt_user_tags'])

        yt_tags = []
        if 'yt_tags' in row and not is_na(row['yt_tags']):
            yt_tags = json.loads(row['yt_tags'])

        disk_types = []
        if 'disk_types' in row and not is_na(row['disk_types']):
            disk_types = json.loads(row['disk_types'])

        return cls(
            pod_id=row['pod_id'],
            yt_sink_pod=bool(row.get('yt_sink_pod', False)),
            vcpu_guarantee=int(row['vcores_guarantee'] * 1000),
            memory_guarantee=int(row['memory_guarantee_gib'] * 1024**3),
            network_guarantee=int(row['network_guarantee_mibs'] * 1024**2),
            numa_node_id=int(row['numa_node_id']) if not is_na(row.get('numa_node_id')) else None,
            yt_role=row.get('yt_role', 'Unknown'),
            yt_pod_name=row.get('yt_pod_name', ''),
            yt_bundle_controller_annotations=bca,
            yt_decommissioned=bool(row.get('yt_decommissioned', False)),
            yt_proxy_role=row.get('yt_proxy_role') if not is_na(row.get('yt_proxy_role')) else None,
            yt_user_tags=yt_user_tags,
            yt_tags=yt_tags,
            yt_state=row.get('yt_state', ''),
            yt_alive=bool(row.get('yt_alive', False)),
            disk_types=disk_types,
            disk_capacity=int(row['disk_capacity_gib'] * 1024**3),
            disk_bandwidth_guarantee=int(row['disk_bandwidth_guarantee_mibs'] * 1024**2),
        )


@dataclass
class AvailableResourcesRequest:
    vcpu: int  # millicores
    memory: int  # bytes
    net: int = 0  # bytes/s
    disk_capacity: int = 0  # bytes
    antiaffinity: Optional[int] = None
    yt_role: Optional[str] = None
    numa_enabled: bool = False


class Host:
    def __init__(self, hostname: str, host_data: dict, config: 'ClusterConfig'):
        self.hostname = hostname
        self.state: HostState = HostState(host_data.get("state", HostState.NORMAL))

        def read_resource(name: str, scale: int) -> int:
            value = host_data.get(name, 0)
            return 0 if is_na(value) else round(value * scale)

        self.cpu_model = host_data.get('cpu_model', '')
        self.cpu_total_millicores: int = read_resource("cpu_total_vcores", 1000)

        self.memory_total_bytes: int = read_resource("memory_total_gib", 1024**3)

        self.network_total_bytes_per_sec: int = read_resource("network_total_bandwidth_mib", 1024**2)

        self.disk_storage_class = host_data.get('disk_storage_class', '')
        self.disk_total_capacity_bytes: int = read_resource("disk_total_capacity_gib", 1024**3)
        self.disk_total_bandwidth_bytes_per_sec: int = read_resource(
            "disk_total_bandwidth_mib", 1024**2,
        )

        self.walle_state = host_data.get('walle_state', '')
        self.walle_status = host_data.get('walle_status', '')
        self.walle_project = host_data.get('walle_project', '')
        self.rack = host_data.get('rack', '')
        self.data_center = host_data["yp_cluster"]

        # NUMA info — stored as JSON string in CSV, but may arrive as list if deserializing from dict
        raw_cpu = host_data.get('numa_cpu_details', '[]')
        raw_mem = host_data.get('numa_memory_details', '[]')
        self.numa_cpu_details = self._parse_numa_details(raw_cpu)
        self.numa_memory_details = self._parse_numa_details(raw_mem)

        # NUMA data is raw (no infra tax), so recalculate host totals from it when available.
        # This removes the infra-tax-adjusted values from the dataframe and lets infra tax
        # be applied explicitly via ClusterConfig fields.
        if config.use_new_infra_tax:
            if self.numa_cpu_details:
                self.cpu_total_millicores = round(
                    sum(node['total_vcores'] for node in self.numa_cpu_details) * 1000
                )
            if self.numa_memory_details:
                self.memory_total_bytes = round(
                    sum(node['total_gib'] for node in self.numa_memory_details) * 1024**3
                )

        self.config = config
        self.pods: List[PodResources] = []

    def get_placement_state(self, rules: dict) -> HostState:
        """Classify placement eligibility, keeping the first exclusion reason."""
        if self.state == HostState.RESERVED:
            return HostState.RESERVED
        if not self.is_alive():
            return HostState.WALLE_UNAVAILABLE
        if self.is_master_host() or not self.has_complete_resources():
            return HostState.INVALID_RESOURCES
        min_bandwidth = rules.get("min_network_bandwidth")
        if min_bandwidth and self.network_total_bytes_per_sec < min_bandwidth:
            return HostState.INVALID_RESOURCES
        required_roles = rules.get("require_one_of_neighbor_roles")
        if required_roles and not any(pod.yt_role in required_roles for pod in self.pods):
            return HostState.NO_LIVE_EXE_NODE
        if not self.has_healthy_exe_node():
            return HostState.NO_LIVE_EXE_NODE
        forbidden_tags = rules.get("forbid_neighbor_yt_node_tags") or ()
        if any(
            tag in forbidden_tags
            for pod in self.pods for tag in pod.yt_tags
        ):
            return HostState.ALLOCATIONS_DISABLED
        return HostState.NORMAL

    def _parse_numa_details(self, numa_json) -> List[dict]:
        if isinstance(numa_json, list):
            return numa_json
        try:
            return json.loads(numa_json) if numa_json and numa_json != '[]' else []
        except (json.JSONDecodeError, TypeError):
            return []

    def update_config(self, new_config: "ClusterConfig"):
        assert new_config.use_new_infra_tax == self.config.use_new_infra_tax, (
            f"Cannot change use_new_infra_tax after Host construction "
            f"(host {self.hostname}: {self.config.use_new_infra_tax} -> {new_config.use_new_infra_tax})"
        )
        self.config = new_config

    # --- Pod management ---

    def add_pod(self, pod: PodResources):
        self.pods.append(pod)
        try:
            self._ensure_resource_constraints()
        except RuntimeError:
            self.pods.pop()
            raise

    def _ensure_resource_constraints(self):
        used = self.get_used_resources_from_pods()
        cpu_excess = used.cpu_millicores - self.cpu_total_millicores
        memory_excess = used.memory_bytes - self.memory_total_bytes
        network_excess = used.network_bytes_per_sec - self.network_total_bytes_per_sec
        disk_capacity_excess = used.disk_capacity_bytes - self.disk_total_capacity_bytes
        disk_bandwidth_excess = (
            used.disk_bandwidth_bytes_per_sec - self.disk_total_bandwidth_bytes_per_sec
        )

        numa_excess = self.get_numa_excess()
        if numa_excess:
            raise RuntimeError(f"NUMA resource validation failed on host {self.hostname}: {numa_excess}")

        if (
            cpu_excess <= 0
            and memory_excess <= 0
            and network_excess <= 0
            and disk_capacity_excess <= 0
            and disk_bandwidth_excess <= 0
        ):
            return

        raise RuntimeError(
            f"RESOURCE VIOLATION: Host {self.hostname} resources exceeded "
            f"(CPU: +{cpu_excess / 1000:.2f}v, Memory: +{memory_excess / 1024**3:.2f}GiB, "
            f"Network: +{network_excess / 1024**2:.2f}MiB/s, "
            f"Disk capacity: +{disk_capacity_excess / 1024**3:.2f}GiB, "
            f"Disk bandwidth: +{disk_bandwidth_excess / 1024**2:.2f}MiB/s)"
        )

    def remove_pod(self, pod_id: str) -> bool:
        for i, pod in enumerate(self.pods):
            if pod.pod_id == pod_id:
                if (
                    pod.yt_role in ("yttabnode", "ytrpcproxy")
                    and pod.bundle_name != "spare"
                    and classify_pod(pod, self.config.pod_configurations) is None
                ):
                    return False
                self.pods.pop(i)
                return True
        return False

    def get_pod_by_id(self, pod_id: str) -> Optional[PodResources]:
        for pod in self.pods:
            if pod.pod_id == pod_id:
                return pod
        return None

    def get_pods_by_role(self, role: str) -> List[PodResources]:
        return [pod for pod in self.pods if pod.yt_role == role]

    def get_sink_pods(self) -> List[PodResources]:
        return [pod for pod in self.pods if pod.yt_sink_pod]

    def get_used_resources_from_pods(self) -> Resources:
        """Return pod guarantees in millicores, bytes and bytes per second."""
        return Resources(
            cpu_millicores=sum(pod.vcpu_guarantee for pod in self.pods),
            memory_bytes=sum(pod.memory_guarantee for pod in self.pods),
            network_bytes_per_sec=sum(pod.network_guarantee for pod in self.pods),
            disk_capacity_bytes=sum(pod.disk_capacity for pod in self.pods),
            disk_bandwidth_bytes_per_sec=sum(pod.disk_bandwidth_guarantee for pod in self.pods),
        )

    def get_free_resources_from_pods(self) -> Resources:
        """Return remaining capacity in millicores, bytes and bytes per second."""
        used = self.get_used_resources_from_pods()
        return Resources(
            cpu_millicores=self.cpu_total_millicores - used.cpu_millicores,
            memory_bytes=self.memory_total_bytes - used.memory_bytes,
            network_bytes_per_sec=self.network_total_bytes_per_sec - used.network_bytes_per_sec,
            disk_capacity_bytes=self.disk_total_capacity_bytes - used.disk_capacity_bytes,
            disk_bandwidth_bytes_per_sec=(
                self.disk_total_bandwidth_bytes_per_sec - used.disk_bandwidth_bytes_per_sec
            ),
        )

    def get_infra_tax(self) -> Tuple[int, int]:
        """Returns (infra_cpu_mc, infra_memory_bytes) reserved for infrastructure on this host."""
        if not self.config.use_new_infra_tax:
            return 0, 0

        numa_count = max(len(self.numa_cpu_details), len(self.numa_memory_details), 1)
        infra_cpu = max(
            int(self.cpu_total_millicores * self.config.infra_cpu_rel_tax),
            self.config.infra_cpu_abs_tax * numa_count,
        )
        infra_memory = max(
            int(self.memory_total_bytes * self.config.infra_memory_rel_tax),
            self.config.infra_memory_abs_tax * numa_count * 1024 * 1024,
        )
        return infra_cpu, infra_memory

    def get_effective_free_resources(self) -> Resources:
        """Return effective free resources after reserves and infrastructure tax."""
        free = self.get_free_resources_from_pods()
        effective_cpu = free.cpu_millicores - self.config.vcpu_reserve
        effective_memory = free.memory_bytes - self.config.memory_reserve_mib * 1024 * 1024
        effective_network = free.network_bytes_per_sec - self.config.network_reserve

        effective_disk_cap = free.disk_capacity_bytes - self.config.disk_capacity_reserve
        effective_disk_bw = free.disk_bandwidth_bytes_per_sec - self.config.disk_bandwidth_reserve

        infra_cpu, infra_memory = self.get_infra_tax()
        effective_cpu -= infra_cpu
        effective_memory -= infra_memory

        return Resources(
            cpu_millicores=effective_cpu,
            memory_bytes=effective_memory,
            network_bytes_per_sec=effective_network,
            disk_capacity_bytes=effective_disk_cap,
            disk_bandwidth_bytes_per_sec=effective_disk_bw,
        )

    def is_alive(self) -> bool:
        return self.walle_state == 'assigned' and self.walle_status == 'ready'

    def has_healthy_exe_node(self) -> bool:
        """Return whether an online exec-flavor execution node is present."""
        return any(
            pod.yt_role == "ytexenode" and
            "flavor:exec" in pod.yt_tags and
            pod.yt_state == "online"
            for pod in self.pods
        )

    def is_master_host(self) -> bool:
        return self.walle_project.endswith('-masters') or self.walle_project.endswith('-ms')

    def has_complete_resources(self) -> bool:
        return all(
            [
                self.cpu_total_millicores > 0,
                self.memory_total_bytes > 0,
                self.network_total_bytes_per_sec > 0,
                self.disk_total_capacity_bytes > 0,
                self.disk_total_bandwidth_bytes_per_sec > 0,
            ]
        )

    def _compute_numa_slots(self) -> List[NumaSlotResources]:
        """Build NUMA slots after subtracting pod usage and optionally infra tax.

        Does not raise on negative values — use get_available_numa_resources for validated access.
        """
        numa_node_cpu = float('inf')
        numa_node_memory = float('inf')
        numa_node_count = 1

        if self.numa_cpu_details:
            min_cpu = min(node['total_vcores'] for node in self.numa_cpu_details)
            numa_node_cpu = min_cpu * 1000
            numa_node_count = len(self.numa_cpu_details)

        if self.numa_memory_details:
            min_mem = min(node['total_gib'] for node in self.numa_memory_details)
            numa_node_memory = min_mem * 1024
            numa_node_count = len(self.numa_memory_details)

        initial_vcpu = int(numa_node_cpu) if numa_node_cpu != float('inf') else 2**63 - 1
        initial_ram = int(numa_node_memory) if numa_node_memory != float('inf') else 2**63 - 1

        numa_slots = [NumaSlotResources(vcpu=initial_vcpu, ram=initial_ram) for _ in range(numa_node_count)]

        for pod in self.pods:
            if pod.numa_node_id is not None and pod.numa_node_id >= 0:
                numa_id = int(pod.numa_node_id)
                if numa_id >= len(numa_slots):
                    continue
                numa_slots[numa_id].vcpu -= pod.vcpu_guarantee
                numa_slots[numa_id].ram -= int(pod.memory_guarantee / (1024**2))

        if self.config.use_new_infra_tax:
            tax_cpu = max(int(initial_vcpu * self.config.infra_cpu_rel_tax), self.config.infra_cpu_abs_tax)
            # tax_ram = max(int(initial_ram * self.config.infra_memory_rel_tax), self.config.infra_memory_abs_tax)
            for slot in numa_slots:
                slot.vcpu -= tax_cpu
                # slot.ram -= tax_ram

        return numa_slots

    def get_available_numa_resources(self) -> List[NumaSlotResources]:
        """Return available NUMA slots, raising if pods exceed capacity (after infra tax)."""
        slots = self._compute_numa_slots()
        for i, slot in enumerate(slots):
            if slot.vcpu < 0:
                raise RuntimeError(
                    f"NUMA node {i} CPU resources exceeded on host {self.hostname}: "
                    f"{slot.vcpu} millicores available (negative)"
                )
            if slot.ram < 0:
                raise RuntimeError(
                    f"NUMA node {i} Memory resources exceeded on host {self.hostname}: "
                    f"{slot.ram} MiB available (negative)"
                )
        return slots

    def get_numa_excess(self) -> str:
        parts = []
        for i, slot in enumerate(self._compute_numa_slots()):
            if slot.vcpu < 0:
                parts.append(f"NUMA node {i} CPU: {slot.vcpu} millicores (negative)")
            if slot.ram < 0:
                parts.append(f"NUMA node {i} Memory: {slot.ram} MiB (negative)")
        return ", ".join(parts)

    def get_overcommitted_numa_nodes(self) -> Set[int]:
        return {i for i, slot in enumerate(self._compute_numa_slots()) if slot.vcpu < 0 or slot.ram < 0}

    def get_overcommit(self) -> str:
        eff = self.get_effective_free_resources()
        parts = []
        if eff.cpu_millicores < 0:
            parts.append(f"CPU: +{-eff.cpu_millicores / 1000:.3f} vcores")
        if eff.memory_bytes < 0:
            parts.append(f"Memory: +{-eff.memory_bytes / (1024**3):.3f} GiB")
        if eff.network_bytes_per_sec < -(1024**2):
            parts.append(f"Network: +{-eff.network_bytes_per_sec / (1024**2):.2f} MiB/s")
        if eff.disk_capacity_bytes < 0:
            parts.append(f"Disk capacity: +{-eff.disk_capacity_bytes / 1024**3:.3f} GiB")
        if eff.disk_bandwidth_bytes_per_sec < 0:
            parts.append(f"Disk bandwidth: +{-eff.disk_bandwidth_bytes_per_sec / 1024**2:.2f} MiB/s")
        numa_excess = self.get_numa_excess()
        if numa_excess:
            parts.append(f"NUMA: {numa_excess}")
        return ", ".join(parts)

    def evict_overcommitted_pods(self, excluded_pod_ids: Collection[str] = ()) -> Dict[str, int]:
        """Evict known pods; exclusions may leave the host overcommitted."""
        removed_counts = {name: 0 for name in self.config.pod_configurations}

        if not self.has_complete_resources() or not self.get_overcommit():
            return removed_counts

        rng = random.Random(self.config.random_seed)
        remaining = [
            pod for pod in self.pods
            if pod.pod_id not in excluded_pod_ids
            and classify_pod(pod, self.config.pod_configurations) is not None
        ]
        rng.shuffle(remaining)

        while remaining:
            if not self.get_overcommit():
                break

            overcommitted_numa = self.get_overcommitted_numa_nodes()
            if overcommitted_numa:
                idx = next(
                    (i for i, pod in enumerate(remaining) if pod.numa_node_id in overcommitted_numa),
                    0,
                )
            else:
                idx = 0

            pod = remaining.pop(idx)
            config_id = classify_pod(pod, self.config.pod_configurations)
            if config_id:
                removed_counts[config_id] += 1
            self.remove_pod(pod.pod_id)

        excess = self.get_overcommit()
        if excess and not excluded_pod_ids:
            raise RuntimeError(
                f"Host {self.hostname} still overcommitted after removing all tab nodes "
                f"and rpc proxies with known configurations: {excess}"
            )

        return removed_counts

    def remove_antiaffinity_excess(self, excluded_pod_ids: Collection[str] = ()) -> Dict[str, int]:
        """Remove excess pods; exclusions may leave antiaffinity unsatisfied."""
        rng = random.Random(self.config.random_seed)
        removed_counts = dict.fromkeys(self.config.pod_configurations, 0)
        for role, limit in self.config.antiaffinity.items():
            pods = self.get_pods_by_role(role)
            excess = len(pods) - limit
            if excess <= 0:
                continue
            candidates = [pod for pod in pods if pod.pod_id not in excluded_pod_ids
                          and classify_pod(pod, self.config.pod_configurations) is not None]
            if len(candidates) < excess and not excluded_pod_ids:
                raise RuntimeError(
                    f"Host {self.hostname} cannot satisfy antiaffinity for {role}: "
                    f"{len(pods) - len(candidates)} pods with unknown configurations, limit {limit}"
                )
            for pod in rng.sample(candidates, min(excess, len(candidates))):
                self.remove_pod(pod.pod_id)
                config_id = classify_pod(pod, self.config.pod_configurations)
                removed_counts[config_id] += 1
        return removed_counts

    def to_dict(self) -> dict:
        return {
            'hostname': self.hostname,
            'state': self.state.value,
            'cpu_model': self.cpu_model,
            'cpu_total_vcores': self.cpu_total_millicores / 1000,
            'memory_total_gib': self.memory_total_bytes / 1024**3,
            'network_total_bandwidth_mib': self.network_total_bytes_per_sec / 1024**2,
            'disk_storage_class': self.disk_storage_class,
            'disk_total_capacity_gib': self.disk_total_capacity_bytes / 1024**3,
            'disk_total_bandwidth_mib': self.disk_total_bandwidth_bytes_per_sec / 1024**2,
            'walle_state': self.walle_state,
            'walle_status': self.walle_status,
            'walle_project': self.walle_project,
            'rack': self.rack,
            'yp_cluster': self.data_center,
            # Serialize NUMA details as JSON strings so Host.__init__ can re-parse them
            'numa_cpu_details': json.dumps(self.numa_cpu_details),
            'numa_memory_details': json.dumps(self.numa_memory_details),
            'pods': [dataclasses.asdict(p) for p in self.pods],
        }

    @classmethod
    def from_dict(cls, d: dict, config: 'ClusterConfig') -> 'Host':
        pods_raw = d.pop('pods', [])
        host = cls(d['hostname'], d, config=config)
        host.pods = [PodResources(**p) for p in pods_raw]
        return host
