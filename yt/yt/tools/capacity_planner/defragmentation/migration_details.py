"""Apply migration details to the cluster."""

from . import reporting
from .model.cluster import Cluster, ClusterConfig
from .model.bundle_control import BUNDLE_ROLES

from copy import deepcopy
from dataclasses import dataclass, replace
import math
from typing import Dict, List, Optional, Tuple


@dataclass
class MigrationDetails:
    config: ClusterConfig
    container_sizes: Dict[int, dict]
    bundle_assignment_found: Dict[Tuple[str, str], int]
    container_id_to_config_id: Dict[int, str]
    container_id_to_human_config_name: Dict[int, str]
    bundle_to_new_count: Dict[str, int]


def apply_new_bundle_targets(
    cluster: Cluster,
    config: ClusterConfig,
    migration_details: dict,
    bundles_to_reallocate: Optional[List[str]],
) -> MigrationDetails:
    """Update selected bundle targets from migration sizes and assignments."""
    container_sizes = {}
    human_names = {}
    for row in migration_details["sizes"]:
        cid = int(row["ContainerTypeID"])
        size = {
            "cpu": float(row["CPU"]), "memory": float(row["Memory"]),
            "network": float(row["Network"]), "instance_type": str(row["InstanceType"]),
        }
        if (size["instance_type"] not in ("node", "proxy")
                or any(not math.isfinite(size[key]) or size[key] <= 0
                       for key in ("cpu", "memory", "network"))):
            raise ValueError(f"Invalid migration container size {cid}")
        container_sizes[cid] = size
        human_names[cid] = str(row["ConfigName"])

    targets = deepcopy(cluster.bundles.targets)
    assignments = {}
    new_counts = {}
    for row in migration_details["assignments"]:
        key = str(row["Bundle"])
        bundle_name, instance_type, proxy = key.rsplit("@", 2)
        if proxy != config.yt_proxy or bundle_name not in targets:
            continue
        if bundles_to_reallocate is not None and bundle_name not in bundles_to_reallocate:
            continue
        if instance_type not in ("node", "proxy"):
            raise ValueError(f"Invalid instance type in assignment {key!r}")
        cid = int(row["AssignedContainerTypeID"])
        size = container_sizes[cid]
        if size["instance_type"] != instance_type:
            raise ValueError(f"Container type does not match assignment {key!r}")
        _, count_key, resource_key = BUNDLE_ROLES[0 if instance_type == "node" else 1]
        target = targets[bundle_name]
        count = row.get("NewCount", target.get(count_key, 0))
        if not isinstance(count, int) or isinstance(count, bool) or count < 0:
            raise ValueError(f"Negative or invalid target pod count for bundle {key!r}: {count}")
        if "BaseCount" in row and row["BaseCount"] != target.get(count_key, 0):
            reporting.Reporter.log(f"WARNING: Base count differs from target for bundle {key!r}")
        target[count_key] = count
        target[resource_key] = {
            "vcpu": int(size["cpu"] * 1000), "memory": int(size["memory"] * 1024**3),
            "net_bytes": int(size["network"] * 1024**2), "type": human_names[cid],
        }
        assignments[(bundle_name, instance_type)] = cid
        new_counts[key] = count

    cluster.bundles.targets = targets
    configurations = cluster.bundles.register_target_configurations(
        cluster.config.pod_configurations,
    )
    cluster.update_config(replace(cluster.config, pod_configurations=configurations))
    configuration_ids = {}
    for cid, size in container_sizes.items():
        role = "yttabnode" if size["instance_type"] == "node" else "ytrpcproxy"
        for config_id, cfg in cluster.config.pod_configurations.items():
            if (cfg["yt_role"] == role and cfg["vcpu"] == int(size["cpu"] * 1000)
                    and cfg["memory"] == int(size["memory"] * 1024**3)
                    and cfg["network"] == int(size["network"] * 1024**2)):
                configuration_ids[cid] = config_id
                break
    return MigrationDetails(
        config=cluster.config, container_sizes=container_sizes,
        bundle_assignment_found=assignments, container_id_to_config_id=configuration_ids,
        container_id_to_human_config_name=human_names, bundle_to_new_count=new_counts,
    )
