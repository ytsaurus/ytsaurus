"""
Validation utilities for defragmentation.

Bundle validation runs after loading the cluster snapshot. Hotfix bundle
discovery requires an external binary and is enabled manually.
"""

from __future__ import annotations

from .model.bundle_control import BUNDLE_ROLES

from copy import deepcopy
from dataclasses import replace
import subprocess
from typing import List, TYPE_CHECKING

if TYPE_CHECKING:
    from .model.cluster import Cluster


# ---------------------------------------------------------------------------
# get_bundle_hotfix_bundles
# ---------------------------------------------------------------------------


def get_bundle_hotfix_bundles(yt_cluster: str) -> List[str]:
    """Return bundles with bundle_hotfix mode enabled for the given cluster.

    Requires the bundle_hotfix binary to be built:
        ya make -r ~/arcadia/yt/yt/scripts/dynamic_tables/bundle_hotfix --output ./build
    """
    binary = "./build/yt/yt/scripts/dynamic_tables/bundle_hotfix/bundle_hotfix"
    try:
        result = subprocess.run(
            [binary, "list", "--proxy", yt_cluster],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        bundles = []
        for line in result.stdout.strip().split('\n'):
            line = line.strip()
            if line and not line.startswith('Listing'):
                bundles.append(line)
        return bundles
    except subprocess.CalledProcessError as e:
        print(f"Error running bundle_hotfix: {e}\nstderr: {e.stderr}")
        return []
    except subprocess.TimeoutExpired:
        print(f"Timeout running bundle_hotfix for cluster {yt_cluster}")
        return []
    except FileNotFoundError:
        print(f"bundle_hotfix binary not found at {binary}")
        print("Build with: ya make -r ~/arcadia/yt/yt/scripts/dynamic_tables/bundle_hotfix --output ./build")
        return []


# ---------------------------------------------------------------------------
# validate_bundles_with_yt
# ---------------------------------------------------------------------------


def validate_bundles_with_yt(cluster: "Cluster", yt_client) -> None:
    """Load bundle targets and warn about discrepancies with snapshot pods."""
    print("\n=== BUNDLE VALIDATION ===\n")
    zone_attributes = yt_client.get(
        "//sys/bundle_controller/controller/zones/zone_default/@",
        attributes=["data_centers"],
    )
    data_centers = zone_attributes.get("data_centers", {})
    if not isinstance(data_centers, dict):
        raise ValueError("Bundle Controller data centers must be a map")
    data_center_count = len(data_centers) or 1
    snapshot_data_center_count = min(len(cluster.config.data_centers), data_center_count)
    bundle_names = yt_client.list("//sys/tablet_cell_bundles")
    targets = {
        str(name): deepcopy(yt_client.get(
            f"//sys/tablet_cell_bundles/{name}/@bundle_controller_target_config"
        ))
        for name in bundle_names
    }
    targets["spare"] = deepcopy(yt_client.get(
        "//sys/bundle_controller/controller/zones/zone_default/@spare_target_config"
    ))
    cluster.bundles.targets = targets
    configurations = cluster.bundles.register_target_configurations(
        cluster.config.pod_configurations,
    )
    cluster.update_config(replace(cluster.config, pod_configurations=configurations))
    for target in targets.values():
        for _, count_key, _ in BUNDLE_ROLES:
            if count_key not in target:
                continue
            target[count_key] = (
                target[count_key] // data_center_count * snapshot_data_center_count
            )

    pods = {pod.yt_pod_name or pod.pod_id: pod
            for host in cluster.hosts.values() for pod in host.pods}
    for path, role in (("//sys/tablet_nodes", "yttabnode"), ("//sys/rpc_proxies", "ytrpcproxy")):
        for member in yt_client.list(path, attributes=["bundle_controller_annotations"]):
            annotations = member.attributes.get("bundle_controller_annotations", {})
            bundle_name = annotations.get("allocated_for_bundle")
            if not bundle_name:
                continue
            pod = pods.get(str(member))
            if pod is not None:
                pod.yt_bundle_controller_annotations = {
                    **(pod.yt_bundle_controller_annotations or {}),
                    "allocated_for_bundle": bundle_name,
                }
            if bundle_name not in targets:
                print(f"Error: Missing target config for bundle {bundle_name!r}; "
                      "excluded from placement")
                continue
            if pod is None:
                print(f"WARNING: Pod {member} from bundle {bundle_name!r} is missing in snapshot")
                continue
            if pod.yt_role != role:
                raise ValueError(f"Unexpected role {pod.yt_role!r} for pod {member}")

    for bundle_name, target in targets.items():
        for role, count_key, resource_key in BUNDLE_ROLES:
            members = [pod for pod in pods.values() if pod.yt_role == role
                       and pod.bundle_name == bundle_name]
            expected = target.get(count_key, 0)
            if len(members) != expected:
                print(f"WARNING: Bundle {bundle_name!r}: {count_key}={len(members)}, "
                      f"expected={expected}")
            if expected:
                resources = cluster.bundles.target_resources(target, resource_key)
                for pod in members:
                    if (pod.vcpu_guarantee != resources["vcpu"]
                            or pod.memory_guarantee != resources["memory"]
                            or pod.network_guarantee != resources["network"]):
                        print(f"WARNING: Pod {pod.pod_id} does not match bundle target resources")
