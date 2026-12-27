"""Bundle Controller targets and placement configurations."""

from dataclasses import dataclass, field
import math
from typing import TYPE_CHECKING, Dict, Iterable

if TYPE_CHECKING:
    from .host import Host


BUNDLE_ROLES = (
    ("yttabnode", "tablet_node_count", "tablet_node_resource_guarantee"),
    ("ytrpcproxy", "rpc_proxy_count", "rpc_proxy_resource_guarantee"),
)


@dataclass
class BundleControl:
    """Store bundle targets and calculate their placement requirements."""

    targets: Dict[str, dict] = field(default_factory=dict)

    @staticmethod
    def target_resources(target: dict, resource_key: str) -> dict:
        """Convert Bundle Controller resource guarantees to placement units."""
        guarantee = target.get(resource_key, {})
        return {
            "vcpu": guarantee["vcpu"],
            "memory": guarantee["memory"],
            "network": guarantee.get("net_bytes", guarantee.get("net", 0) // 8),
        }

    def register_target_configurations(
        self, pod_configurations: Dict[str, dict],
    ) -> Dict[str, dict]:
        """Validate targets and return the size catalog with missing configurations added."""
        configurations = dict(pod_configurations)
        disk_capacity = max((cfg["disk_capacity"] for cfg in configurations.values()), default=0)
        for bundle_name, target in self.targets.items():
            if not isinstance(target, dict):
                raise ValueError(f"Invalid target config for bundle {bundle_name!r}")
            for role, count_key, resource_key in BUNDLE_ROLES:
                count = target.get(count_key, 0)
                if not isinstance(count, int) or isinstance(count, bool) or count < 0:
                    raise ValueError(f"Invalid {count_key} for bundle {bundle_name!r}: {count}")
                if not count:
                    continue
                try:
                    resources = self.target_resources(target, resource_key)
                except (KeyError, TypeError, AttributeError) as error:
                    raise ValueError(
                        f"Invalid {resource_key} for bundle {bundle_name!r}"
                    ) from error
                if any(not isinstance(value, (int, float)) or isinstance(value, bool)
                       or not math.isfinite(value) or value <= 0 for value in resources.values()):
                    raise ValueError(f"Invalid {resource_key} for bundle {bundle_name!r}")
                if not any(cfg.get("yt_role") == role and all(cfg.get(k) == v
                           for k, v in resources.items()) for cfg in configurations.values()):
                    config_id = f"target_{role}_{len(configurations)}"
                    if config_id in configurations:
                        raise ValueError(f"Duplicate target configuration {config_id!r}")
                    configurations[config_id] = {
                        "config_name": target[resource_key].get("type", ""),
                        **resources, "yt_role": role, "disk_capacity": disk_capacity,
                        "priority": len(configurations) + 1,
                    }
        return configurations

    def bundle_target_counts(self, pod_configurations: Dict[str, dict]) -> Dict[str, Dict[str, int]]:
        """
        The result maps bundle names to a dictionary that maps placement
        configuration names to the number of pods of that configuration
        required by the bundle.
        """
        result = {}
        for bundle_name, target in self.targets.items():
            counts = {}
            for role, count_key, resource_key in BUNDLE_ROLES:
                count = target.get(count_key, 0)
                if not count:
                    continue
                resources = self.target_resources(target, resource_key)
                config_id = next((config_id for config_id, cfg in pod_configurations.items()
                                  if cfg.get("yt_role") == role
                                  and all(cfg.get(k) == v for k, v in resources.items())), None)
                if config_id is None:
                    raise ValueError(
                        f"No target configuration for bundle {bundle_name!r}, role {role}"
                    )
                counts[config_id] = count
            result[bundle_name] = counts
        return result

    def count_bundle_pod_configurations(self, pod_configurations: Dict[str, dict]) -> Dict[str, int]:
        """Count full bundle targets by placement configuration."""
        counts = dict.fromkeys(pod_configurations, 0)
        for target in self.bundle_target_counts(pod_configurations).values():
            for config_id, count in target.items():
                counts[config_id] += count
        return counts

    def calculate_proportional_weights(
        self, pod_configurations: Dict[str, dict],
    ) -> Dict[str, float]:
        """Calculate placement weights from full bundle target counts."""
        counts = self.count_bundle_pod_configurations(pod_configurations)
        total_managed = sum(counts.values())
        return {
            config_id: count / total_managed if total_managed > 0 else 0.0
            for config_id, count in counts.items()
        }

    def bundle_deficits(
        self, pod_configurations: Dict[str, dict], hosts: Iterable["Host"],
    ) -> Dict[str, Dict[str, int]]:
        """Subtract retained matching pods from each bundle's target independently."""
        deficits = self.bundle_target_counts(pod_configurations)
        for host in hosts:
            for pod in host.pods:
                bundle_name = pod.bundle_name
                if not bundle_name:
                    continue
                for config_id in deficits.get(bundle_name, {}):
                    cfg = pod_configurations[config_id]
                    if (pod.yt_role == cfg["yt_role"] and pod.vcpu_guarantee == cfg["vcpu"]
                            and pod.memory_guarantee == cfg["memory"]
                            and pod.network_guarantee == cfg["network"]):
                        deficits[bundle_name][config_id] = max(
                            0, deficits[bundle_name][config_id] - 1,
                        )
                        break
        return deficits

    def count_required_pod_configurations(
        self, pod_configurations: Dict[str, dict], hosts: Iterable["Host"],
    ) -> Dict[str, int]:
        """Count mandatory placement slots from bundle target deficits."""
        counts = dict.fromkeys(pod_configurations, 0)
        for deficit in self.bundle_deficits(pod_configurations, hosts).values():
            for config_id, count in deficit.items():
                counts[config_id] += count
        return counts
