from yt.yt.tools.capacity_planner.defragmentation.metrics import calculate_metrics
from yt.yt.tools.capacity_planner.defragmentation.model.cluster import Cluster, ClusterConfig
from yt.yt.tools.capacity_planner.defragmentation.model.host import Host, HostState
from yt.yt.tools.capacity_planner.defragmentation.placement.apply import apply_ilp_placement
from yt.yt.tools.capacity_planner.defragmentation.placement.helpers import create_pod_instance

import pytest

from copy import deepcopy


@pytest.mark.parametrize("state", [None, "unknown"])
def test_invalid_host_state(state):
    config = ClusterConfig([], {}, {}, {}, "test")
    with pytest.raises(ValueError, match="is not a valid HostState"):
        Host("host", {"state": state}, config)


@pytest.mark.parametrize("state", ["mapped", "pending", "optimized", "renamed", "reduced", "failed"])
def test_metrics_from_snapshots(state):
    config = ClusterConfig([{"yp_cluster": "test", "walle_project": "project"}], {role: {
        "vcpu": 1000, "memory": 1024**3, "network": 1024**2,
        "disk_capacity": 1024**3, "yt_role": role,
    } for role in ("yttabnode", "ytrpcproxy")}, {}, {}, "test", use_new_infra_tax=True,
        infra_cpu_abs_tax=500, infra_memory_rel_tax=0.1)
    before = Cluster(config)
    before.add_host("host", {
        "yp_cluster": "test", "walle_state": "assigned", "walle_status": "ready",
        "cpu_total_vcores": 8, "memory_total_gib": 16,
        "network_total_bandwidth_mib": 100, "disk_total_capacity_gib": 100,
        "disk_total_bandwidth_mib": 1000, "disk_storage_class": "ssd",
    })
    before.add_host("reserved", {
        **before.hosts["host"].to_dict(), "state": HostState.RESERVED.value, "cpu_total_vcores": 16,
    })
    before.bundles.targets = {"bundle": {
        "tablet_node_count": 1, "rpc_proxy_count": 1,
        **{key: {"vcpu": 1000, "memory": 1024**3, "net_bytes": 1024**2}
           for key in ("tablet_node_resource_guarantee", "rpc_proxy_resource_guarantee")},
    }}
    for role in config.pod_configurations:
        pod = create_pod_instance(role, 0, "ssd", config.pod_configurations,
                                  target_hostname="host")
        pod.pod_id = role
        pod.yt_bundle_controller_annotations = {"allocated_for_bundle": "bundle"}
        before.hosts["host"].add_pod(pod)
    before.add_host("inactive", {
        **before.hosts["host"].to_dict(), "walle_status": "dead",
    })
    before.hosts["inactive"].pods = deepcopy(before.hosts["host"].pods)
    before.hosts["inactive"].state = before.hosts["inactive"].get_placement_state(config.host_filter)
    after = deepcopy(before)
    del after.hosts["inactive"]
    multiplier = 2 if state == "optimized" else 1
    if multiplier == 2:
        after.config.pod_configurations["yttabnode"]["vcpu"] *= 2
        after.bundles.targets["bundle"]["tablet_node_resource_guarantee"]["vcpu"] *= 2
        after.hosts["host"].get_pod_by_id("yttabnode").vcpu_guarantee *= 2
    if state == "pending":
        for role in config.pod_configurations:
            assert after.hosts["host"].remove_pod(role)
        apply_ilp_placement(after, {"host": {
            "yttabnode": [None, None, None], "ytrpcproxy": [None],
        }})
    elif state == "reduced":
        assert after.hosts["host"].remove_pod("yttabnode")
    elif state != "failed":
        apply_ilp_placement(after, {"host": {"yttabnode": [None, None]}})
    if state == "renamed":
        for index, pod in enumerate(after.hosts["host"].pods):
            pod.pod_id = f"real-pod-{index}"
        after.bundles.targets = {}
    snapshots = [cluster.to_dict() for cluster in (before, after)]
    restored = [Cluster.from_dict(raw, ClusterConfig.from_dict(raw["config"])) for raw in snapshots]
    result = calculate_metrics(
        *restored, None if state == "failed" else 0.25, placement_succeeded=state != "failed",
    )
    assert all("placement_succeeded" not in raw for raw in snapshots)
    assert [cluster.to_dict() for cluster in restored] == snapshots
    assert "before_host_count_by_state" not in result
    assert "after_host_count_by_state" not in result
    assert not any(name.startswith(("before_total_", "after_total_")) for name in result)
    for host_state, count, cpu, memory, network in (
        ("normal", 1, 8000, 16 * 1024**3, 100 * 1024**2),
        ("reserved", 1, 16000, 16 * 1024**3, 100 * 1024**2),
        ("walle_unavailable", 0, 0, 0, 0),
        ("invalid_resources", 0, 0, 0, 0),
        ("no_live_exe_node", 0, 0, 0, 0),
        ("allocations_disabled", 0, 0, 0, 0),
    ):
        assert result[f"{host_state}_host_count"] == count
        assert result[f"{host_state}_host_cpu_millicores"] == cpu
        assert result[f"{host_state}_host_memory_bytes"] == memory
        assert result[f"{host_state}_host_network_bytes_per_sec"] == network
    assert "before_host_count" not in result
    assert "after_host_count" not in result
    assert result["before_yttabnode_count"] == 1
    assert result["after_yttabnode_count"] == (
        None if state == "failed" else 0 if state == "reduced" else 3
    )
    assert result["reserved_cpu_vcores"] == 16
    assert result["reserved_memory_gib"] == 16
    assert result["reserved_network_mib"] == 100
    for name in ("reserved_cpu_vcores", "reserved_memory_gib", "reserved_network_mib"):
        assert isinstance(result[name], float)
    assert result["infra_tax_cpu"] == 500
    assert result["infra_tax_mem"] == int(16 * 1024**3 * 0.1)
    extra_count = 0 if state == "failed" else -1 if state == "reduced" else 2
    assert result["extra_ratio"] == extra_count / 2
    extra_cpu = 5 if state == "optimized" else extra_count
    assert result["extra_cpu_cores"] == extra_cpu
    assert result["extra_cpu_pct"] == pytest.approx(extra_cpu / 24 * 100)
    assert result["extra_memory_gib"] == extra_count
    assert result["extra_network_mib"] == extra_count
    assert result["ilp_gap"] == (None if state == "failed" else 0.25)


def test_metrics_from_empty_clusters():
    cluster = Cluster(ClusterConfig([], {}, {}, {}, "test"))
    result = calculate_metrics(cluster, cluster, 0.0, placement_succeeded=True)
    for name in ("reserved_cpu_vcores", "reserved_memory_gib", "reserved_network_mib"):
        assert isinstance(result[name], float)
    assert result.pop("ilp_gap") == 0.0
    assert set(result.values()) == {0}


@pytest.mark.parametrize("gap", [None, 16.0, float("nan")])
@pytest.mark.parametrize("succeeded", [False, True])
def test_after_metrics_follow_placement_success(gap, succeeded):
    cluster = Cluster(ClusterConfig([], {}, {}, {}, "test"))
    result = calculate_metrics(cluster, cluster, gap, placement_succeeded=succeeded)
    assert "before_host_count" not in result
    assert "after_host_count" not in result
    state_metrics = {
        f"{state.value}_host_{resource}" for state in HostState
        for resource in ("count", "cpu_millicores", "memory_bytes", "network_bytes_per_sec")
    }
    assert len(state_metrics) == 24
    assert all(result[name] == 0 for name in state_metrics)
    after = {name: value for name, value in result.items()
             if name.startswith("after_")}
    assert after
    assert all(value == 0 if succeeded else value is None for value in after.values())
    assert result["ilp_gap"] is gap
