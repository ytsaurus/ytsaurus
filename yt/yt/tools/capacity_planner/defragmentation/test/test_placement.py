from yt.yt.tools.capacity_planner.defragmentation.placement.pipeline import (
    collect_synthetic_pods_placement,
)
import pytest

from unittest.mock import patch

from yt.yt.tools.capacity_planner.defragmentation.placement import greedy
from yt.yt.tools.capacity_planner.defragmentation.placement.apply import apply_ilp_placement
from yt.yt.tools.capacity_planner.defragmentation.placement.helpers import (
    trim_proportional_placement,
)
from yt.yt.tools.capacity_planner.defragmentation.placement.greedy import (
    _try_place_pods_optimally_quiet,
    find_greedy_warm_start,
)
from yt.yt.tools.capacity_planner.defragmentation.reporting import (
    Reporter,
    print_greedy_baseline_placement,
)
from yt.yt.tools.capacity_planner.defragmentation.model.host import (
    Host,
    HostState,
    PodResources,
    Resources,
)
from yt.yt.tools.capacity_planner.defragmentation.model.bundle_control import BundleControl
from yt.yt.tools.capacity_planner.defragmentation.model.cluster import (
    Cluster,
    ClusterConfig,
    PodAllocation,
)
from yt.yt.tools.capacity_planner.defragmentation.migration_details import apply_new_bundle_targets


@pytest.mark.parametrize("count", [0, 1, 3])
def test_count_required_pod_configurations(count):
    cluster = Cluster(ClusterConfig([{"yp_cluster": "test", "walle_project": "project"}], {"node": {
        "vcpu": 1000, "memory": 1024**3, "network": 1024**2,
        "disk_capacity": 0, "yt_role": "yttabnode",
    }}, {}, {}, "test"))
    cluster.bundles.targets = {"bundle": {
        "tablet_node_count": count,
        "tablet_node_resource_guarantee": {"vcpu": 1000, "memory": 1024**3,
                                           "net_bytes": 1024**2},
    }}
    before = cluster.to_dict()
    assert cluster.bundles.count_required_pod_configurations(
        cluster.config.pod_configurations, cluster.hosts.values(),
    ) == {"node": count}
    assert cluster.to_dict() == before


@pytest.mark.parametrize("required, extra", [(1, 1), (2, 0), (3, None)])
def test_greedy_outcome_report(required, extra):
    config = ClusterConfig(
        data_centers=[{"yp_cluster": "test", "walle_project": "yp-iss-test-yt-test"}],
        yt_proxy="test",
        antiaffinity={"yttabnode": 2}, host_filter={},
        min_sink_vcpu=0, min_sink_memory_mib=0,
        pod_configurations={
            "node": {
                "vcpu": 1000, "memory": 1024**3, "network": 1024**2,
                "disk_capacity": 1024**3, "yt_role": "yttabnode",
            },
        },
    )
    cluster = Cluster(config)
    cluster.add_host("host", {
        "yp_cluster": "test",
        "walle_state": "assigned", "walle_status": "ready",
        "cpu_total_vcores": 8, "memory_total_gib": 16,
        "network_total_bandwidth_mib": 100, "disk_total_capacity_gib": 100,
        "disk_total_bandwidth_mib": 1000, "disk_storage_class": "ssd",
        "numa_cpu_details": [{"total_vcores": 8}],
        "numa_memory_details": [{"total_gib": 16}],
    })
    cluster.add_host("reserved-host", {
        **cluster.hosts["host"].to_dict(), "state": HostState.RESERVED.value,
    })
    before = cluster.to_dict()
    counts = {"node": required}
    if extra is not None:
        success, placed = _try_place_pods_optimally_quiet(cluster, counts)
        assert success
        assert len(placed.hosts["host"].pods) == required
        assert all(pod.target_hostname == "host" for pod in placed.hosts["host"].pods)
        restored = Cluster.from_dict(placed.to_dict(), config)
        assert all(pod.target_hostname == "host" for pod in restored.hosts["host"].pods)
        ilp_cluster = Cluster.from_dict(before, config)
        assert apply_ilp_placement(ilp_cluster, {"host": {"node": [None] * required}}) == required
        assert all(pod.target_hostname == "host" for pod in ilp_cluster.hosts["host"].pods)
    if extra is None:
        success, unchanged = _try_place_pods_optimally_quiet(cluster, counts)
        assert not success
        assert unchanged is cluster
    with patch.object(
        greedy, "_diagnose_placement_failure", wraps=greedy._diagnose_placement_failure,
    ) as diagnose:
        extras, placement, failure = find_greedy_warm_start(cluster, counts, {"node": 1.0})
    assert diagnose.call_count == (1 if extra is None else 0)
    assert cluster.to_dict() == before
    Reporter.reset()
    try:
        print_greedy_baseline_placement(config, counts, extras, failure)
        output = Reporter.get_output()
        if extra is None:
            assert extras == {"node": 0}
            assert placement == {}
            assert failure.startswith("Config: node; requested: 3; available slots: 2\n")
            assert "Resource request:" in failure
            assert "Available slots by host after preceding configs: {'host': 2}" in failure
            assert "Available slots by NUMA node: {'host': [2]}" in failure
            assert "Greedy failed: could not place all required pods" in output
            assert failure in output
            assert "Continuing with ILP without a greedy warm start" in output
            assert "Total" not in output
        else:
            assert failure is None
            assert extras == {"node": extra}
            assert sum(len(ids) for ids in placement["node"].values()) == required + extra
            assert f"Greedy succeeded: all required pods placed; {extra} extra pods" in output
            assert "Greedy failed" not in output
            assert "Total" in output
    finally:
        Reporter.reset()


@pytest.mark.parametrize("weights, extras, expected", [
    ({"a": 1, "b": 1}, {"a": 2, "b": 5}, {"a": 2, "b": 2}),
    ({"a": 0.1, "b": 0.3}, {"a": 1, "b": 5}, {"a": 1, "b": 5}),
    ({"a": 2, "b": 3}, {"a": 0, "b": 5}, {"a": 0, "b": 1}),
    ({"a": 1, "b": 1325}, {"a": 0, "b": 128}, {"a": 0, "b": 128}),
    ({"a": 0, "b": 0}, {"a": 0, "b": 0}, {"a": 0, "b": 0}),
])
def test_trim_preserves_relaxed_scale_and_required_pods(weights, extras, expected):
    placement = {"host": {name: [0] + [1] * count for name, count in extras.items()}}
    scale = min(
        ((count + 1) / weights[name] for name, count in extras.items() if weights[name] > 0),
        default=0,
    )
    trim_proportional_placement({"a": 1, "b": 1}, weights, extras, placement)
    assert extras == expected
    assert placement == {"host": {
        name: [0] + [1] * count for name, count in expected.items()
    }}
    assert all(count + 1 >= scale * weights[name] - 1e-9 for name, count in extras.items())
    trim_proportional_placement({"a": 1, "b": 1}, weights, extras, placement)
    assert extras == expected


@pytest.mark.parametrize("counts, expected", [
    ([1, 2, 1997], [0.0005, 0.001, 0.9985]),
    ([1, 10, 1989], [0.0005, 0.005, 0.9945]),
    ([0, 0, 0], [0.0, 0.0, 0.0]),
    ([], []),
])
def test_proportional_weights(counts, expected):
    configurations = {
        name: {"yt_role": "yttabnode", "vcpu": index + 1, "memory": 1, "network": 1}
        for index, name in enumerate("abc"[:len(counts)])
    }
    bundles = BundleControl({
        name: {
            "tablet_node_count": count,
            "tablet_node_resource_guarantee": {
                "vcpu": configurations[name]["vcpu"], "memory": 1, "net_bytes": 1,
            },
        }
        for name, count in zip(configurations, counts)
    })
    weights = bundles.calculate_proportional_weights(configurations)
    assert list(weights.values()) == expected
    if counts:
        bundles.targets["a"]["tablet_node_count"] += 1
        updated = bundles.calculate_proportional_weights(configurations)
        assert updated["a"] == (counts[0] + 1) / (sum(counts) + 1)
        assert list(weights.values()) == expected


@pytest.mark.parametrize("annotations, expected", [
    (None, None),
    ({}, None),
    ({"resources": {}}, None),
    ({"allocated_for_bundle": None}, None),
    ({"allocated_for_bundle": ""}, ""),
    ({"allocated_for_bundle": "spare"}, "spare"),
    ({"allocated_for_bundle": "bundle"}, "bundle"),
])
def test_bundle_name_property(annotations, expected):
    pod = PodResources(
        "pod", False, 0, 0, 0, 0, 0, None, "yttabnode",
        yt_bundle_controller_annotations=annotations,
    )
    record = PodAllocation.from_pod_resources(pod, "")
    assert pod.bundle_name == expected
    assert record.bundle_name == expected
    pod.yt_bundle_controller_annotations = {"allocated_for_bundle": "updated"}
    record.bundle_controller_annotations["allocated_for_bundle"] = "updated"
    assert pod.bundle_name == record.bundle_name == "updated"


def test_resources_to_human_dict():
    resources = Resources(
        cpu_millicores=-1250, memory_bytes=3 * 1024**3 // 2,
        network_bytes_per_sec=1024**2 // 2, disk_capacity_bytes=-1024**3 // 4,
        disk_bandwidth_bytes_per_sec=5 * 1024**2 // 2,
    )
    assert resources.to_human_dict() == {
        "cpu_vcores": -1.25, "memory_gib": 1.5, "network_mib_per_sec": 0.5,
        "disk_capacity_gib": -0.25, "disk_bandwidth_mib_per_sec": 2.5,
    }


def test_host_resource_conversion_preserves_millicores():
    config = ClusterConfig([], {}, {}, {}, "test")
    host = Host("host", {"yp_cluster": "test", "cpu_total_vcores": 1.001}, config)
    assert host.cpu_total_millicores == 1001
    restored = Host.from_dict(host.to_dict(), config)
    assert restored.cpu_total_millicores == 1001


@pytest.mark.authors(["wolkozaya"])
def test_resource_units_and_effective_capacity():
    config = ClusterConfig(
        data_centers=[{"yp_cluster": "test", "walle_project": "yp-iss-test-yt-test"}],
        pod_configurations={}, antiaffinity={}, host_filter={},
        yt_proxy="test",
        min_sink_vcpu=500, min_sink_memory_mib=1024, min_sink_network=1024**2,
        vcpu_reserve=500, memory_reserve_mib=256, network_reserve=1024**2,
        disk_capacity_reserve=2 * 1024**3, disk_bandwidth_reserve=3 * 1024**2,
        use_new_infra_tax=True, infra_cpu_rel_tax=0, infra_cpu_abs_tax=1000,
        infra_memory_rel_tax=0, infra_memory_abs_tax=512,
    )
    host = Host("host", {
        "yp_cluster": "test",
        "cpu_total_vcores": 10,
        "memory_total_gib": 20,
        "network_total_bandwidth_mib": 30,
        "disk_total_capacity_gib": 40,
        "disk_total_bandwidth_mib": 50,
    }, config)
    assert host.cpu_total_millicores == 10000
    assert host.memory_total_bytes == 20 * 1024**3
    assert Host.from_dict(host.to_dict(), config).to_dict() == host.to_dict()
    assert host.get_used_resources_from_pods() == Resources(
        cpu_millicores=0, memory_bytes=0, network_bytes_per_sec=0,
        disk_capacity_bytes=0, disk_bandwidth_bytes_per_sec=0,
    )
    for i, sink in enumerate((True, False), start=1):
        host.pods.append(PodResources(
            pod_id=str(i), yt_sink_pod=sink, vcpu_guarantee=i * 1000,
            memory_guarantee=(i + 1) * 1024**3,
            network_guarantee=(i + 2) * 1024**2,
            disk_capacity=(i + 3) * 1024**3,
            disk_bandwidth_guarantee=(i + 4) * 1024**2,
            numa_node_id=None, yt_role="test",
        ))
    assert host.get_used_resources_from_pods() == Resources(
        cpu_millicores=3000, memory_bytes=5 * 1024**3, network_bytes_per_sec=7 * 1024**2,
        disk_capacity_bytes=9 * 1024**3, disk_bandwidth_bytes_per_sec=11 * 1024**2,
    )
    assert host.get_free_resources_from_pods() == Resources(
        cpu_millicores=7000, memory_bytes=15 * 1024**3, network_bytes_per_sec=23 * 1024**2,
        disk_capacity_bytes=31 * 1024**3, disk_bandwidth_bytes_per_sec=39 * 1024**2,
    )
    assert host.get_effective_free_resources() == Resources(
        cpu_millicores=5500, memory_bytes=14592 * 1024**2,
        network_bytes_per_sec=22 * 1024**2, disk_capacity_bytes=29 * 1024**3,
        disk_bandwidth_bytes_per_sec=36 * 1024**2,
    )
    extra_pod = PodResources(
        pod_id="extra", yt_sink_pod=False, vcpu_guarantee=7500, memory_guarantee=0,
        network_guarantee=0, disk_capacity=0, disk_bandwidth_guarantee=0,
        numa_node_id=None, yt_role="test",
    )
    with pytest.raises(RuntimeError, match="RESOURCE VIOLATION"):
        host.add_pod(extra_pod)
    assert len(host.pods) == 2
    assert host.pods[0].vcpu_guarantee == 1000
    host.cpu_total_millicores = 2000
    assert host.get_effective_free_resources().cpu_millicores == -2500


@pytest.mark.authors(["wolkozaya"])
def test_pod_from_row():
    row = {
        "pod_id": "pod", "vcores_guarantee": 1.5, "memory_guarantee_gib": 2,
        "network_guarantee_mibs": 3, "disk_capacity_gib": 4,
        "disk_bandwidth_guarantee_mibs": 5, "numa_node_id": float("nan"),
        "yt_user_tags": float("nan"), "yt_proxy_role": float("nan"),
    }
    pod = PodResources.from_row(row)
    assert pod == PodResources(
        pod_id="pod", yt_sink_pod=False, vcpu_guarantee=1500,
        memory_guarantee=2 * 1024**3, network_guarantee=3 * 1024**2,
        disk_capacity=4 * 1024**3, disk_bandwidth_guarantee=5 * 1024**2,
        numa_node_id=None, yt_role="Unknown",
    )
    row.update({
        "numa_node_id": 0, "yt_user_tags": '["user"]', "yt_tags": '["tag"]',
        "disk_types": '["SSD"]', "yt_bundle_controller_annotations": '{"bundle": "b"}',
    })
    pod = PodResources.from_row(row)
    assert pod.numa_node_id == 0
    assert pod.yt_user_tags == ["user"]
    assert pod.yt_tags == ["tag"]
    assert pod.disk_types == ["SSD"]
    assert pod.yt_bundle_controller_annotations == {"bundle": "b"}
    row["disk_types"] = "invalid JSON"
    with pytest.raises(ValueError):
        PodResources.from_row(row)


def test_cluster_snapshot_omits_legacy_pod_plans():
    cluster = Cluster(ClusterConfig([{"yp_cluster": "test", "walle_project": "project"}], {}, {}, {}, "test"))
    assert not any(hasattr(cluster, name) for name in (
        "removed_counts", "pods_to_remove", "pods_to_create", "proportional_weights",
    ))
    serialized = cluster.to_dict()
    assert not {
        "removed_counts", "pods_to_remove", "pods_to_create", "proportional_weights",
    } & serialized.keys()
    legacy = {**serialized, "removed_counts": {"node": 9},
              "pods_to_remove": {}, "pods_to_create": {}, "proportional_weights": {"node": 1.0}}
    restored = Cluster.from_dict(legacy, cluster.config)
    assert restored.to_dict() == serialized
    assert not any(hasattr(restored, name) for name in (
        "removed_counts", "pods_to_remove", "pods_to_create", "proportional_weights",
    ))


@pytest.mark.authors(["wolkozaya"])
@pytest.mark.parametrize("role,tags,state,healthy", [
    ("ytexenode", ["flavor:exec"], "online", True),
    ("yttabnode", ["flavor:exec"], "online", False),
    ("ytexenode", [], "online", False),
    ("ytexenode", ["flavor:exec"], "offline", False),
])
@pytest.mark.parametrize("blocked_by_config", [False, True])
def test_host_placement_state(role, tags, state, healthy, blocked_by_config, capsys):
    config = ClusterConfig(
        data_centers=[{"yp_cluster": "test", "walle_project": "yp-iss-test-yt-test"}],
        pod_configurations={}, antiaffinity={}, host_filter={},
        yt_proxy="test",
    )
    host = Host("host", {
        "yp_cluster": "test", "network_total_bandwidth_mib": 1,
        "walle_state": "assigned", "walle_status": "ready",
        "cpu_total_vcores": 1, "memory_total_gib": 1,
        "disk_total_capacity_gib": 1, "disk_total_bandwidth_mib": 1,
    }, config)
    assert not host.has_healthy_exe_node()
    host.pods.append(PodResources(
        pod_id="pod", yt_sink_pod=False, vcpu_guarantee=0, memory_guarantee=0,
        network_guarantee=0, disk_capacity=0, disk_bandwidth_guarantee=0,
        numa_node_id=None, yt_role=role, yt_tags=tags, yt_state=state,
    ))
    assert host.has_healthy_exe_node() == healthy
    assert capsys.readouterr().out == ""
    rules = {"min_network_bandwidth": 2 * 1024**2} if blocked_by_config else {}
    if blocked_by_config:
        expected = HostState.INVALID_RESOURCES
    elif healthy:
        expected = HostState.NORMAL
    else:
        expected = HostState.NO_LIVE_EXE_NODE
    assert host.get_placement_state(rules) is expected


@pytest.mark.parametrize("new_count", [0, 1, 3])
@pytest.mark.parametrize("selected", [None, [], ["bundle"]])
def test_migration_details_updates_targets(new_count, selected):
    config = ClusterConfig([{"yp_cluster": "test", "walle_project": "project"}], {"node": {
        "vcpu": 1000, "memory": 1024**3, "network": 1024**2,
        "disk_capacity": 5 * 1024**3, "yt_role": "yttabnode",
    }}, {}, {}, "test")
    cluster = Cluster(config)
    cluster.bundles.targets = {"bundle": {
        "tablet_node_count": 2,
        "tablet_node_resource_guarantee": {"vcpu": 1000, "memory": 1024**3,
                                           "net_bytes": 1024**2},
    }}
    before = cluster.to_dict()
    result = apply_new_bundle_targets(cluster, config, {
        "sizes": [{"ContainerTypeID": 1, "CPU": 3, "Memory": 6, "Network": 20,
                   "InstanceType": "node", "ConfigName": "optimized-node"}],
        "assignments": [{"Bundle": "bundle@node@test", "AssignedContainerTypeID": 1,
                         "BaseCount": 2, "NewCount": new_count}],
    }, selected)
    assert result.config is cluster.config
    target = cluster.bundles.targets["bundle"]
    assert target["tablet_node_count"] == (2 if selected == [] else new_count)
    assert target["tablet_node_resource_guarantee"]["vcpu"] == (1000 if selected == [] else 3000)
    assert cluster.config.pod_configurations["node"] == config.pod_configurations["node"]
    assert all(cfg["disk_capacity"] == 5 * 1024**3
               for cfg in cluster.config.pod_configurations.values())
    assert cluster.to_dict()["hosts"] == before["hosts"]
    assert Cluster.from_dict(cluster.to_dict(), cluster.config).to_dict() == cluster.to_dict()


def test_target_counts_include_bundles_without_pods():
    cluster = Cluster(ClusterConfig([{"yp_cluster": "test", "walle_project": "project"}], {"node": {
        "vcpu": 1000, "memory": 1024**3, "network": 1024**2,
        "disk_capacity": 0, "yt_role": "yttabnode",
    }}, {}, {}, "test"))
    cluster.bundles.targets = {name: {
        "tablet_node_count": count,
        "tablet_node_resource_guarantee": {"vcpu": 1000, "memory": 1024**3,
                                           "net_bytes": 1024**2},
    } for name, count in (("first", 2), ("second", 3))}
    assert cluster.bundles.count_bundle_pod_configurations(
        cluster.config.pod_configurations,
    ) == {"node": 5}


def test_target_counts_reject_unregistered_configuration():
    cluster = Cluster(ClusterConfig([], {}, {}, {}, "test"))
    cluster.bundles.targets = {"bundle": {
        "tablet_node_count": 1,
        "tablet_node_resource_guarantee": {
            "vcpu": 1000, "memory": 1024**3, "net_bytes": 1024**2,
        },
    }}
    with pytest.raises(ValueError, match="No target configuration"):
        cluster.bundles.count_bundle_pod_configurations(cluster.config.pod_configurations)


def test_migration_details_reject_negative_target_count():
    config = ClusterConfig([], {}, {}, {}, "test")
    cluster = Cluster(config)
    cluster.bundles.targets = {"bundle": {"tablet_node_count": 1}}
    before = cluster.to_dict()
    with pytest.raises(ValueError, match="target pod count"):
        apply_new_bundle_targets(cluster, config, {
            "sizes": [{"ContainerTypeID": 1, "CPU": 1, "Memory": 1, "Network": 1,
                       "InstanceType": "node", "ConfigName": "new-node"}],
            "assignments": [{"Bundle": "bundle@node@test", "AssignedContainerTypeID": 1,
                             "BaseCount": 1, "NewCount": -1}],
        }, None)
    assert cluster.to_dict() == before
    assert cluster.config is config


@pytest.mark.parametrize("retained,target,required", [(0, 3, 3), (2, 3, 1), (3, 3, 0), (4, 3, 0)])
@pytest.mark.parametrize("prefix", ["pod", "synthetic"])
def test_deficits_are_per_bundle_and_configuration(retained, target, required, prefix):
    from yt.yt.tools.capacity_planner.defragmentation.placement.helpers import create_pod_instance
    config = ClusterConfig([], {"node": {
        "vcpu": 1000, "memory": 1024**3, "network": 1024**2,
        "disk_capacity": 0, "yt_role": "yttabnode",
    }}, {}, {}, "test")
    cluster = Cluster(config)
    cluster.add_host("host", {"yp_cluster": "test"})
    guarantee = {"vcpu": 1000, "memory": 1024**3, "net_bytes": 1024**2}
    cluster.bundles.targets = {
        name: {"tablet_node_count": count, "tablet_node_resource_guarantee": guarantee.copy()}
        for name, count in (("first", target), ("second", 2))
    }
    for bundle, count in (("first", retained), ("second", 10)):
        for index in range(count):
            pod = create_pod_instance("node", index, "ssd", config.pod_configurations,
                                      target_hostname="host")
            pod.pod_id = f"{prefix}_{bundle}_{index}"
            pod.yt_bundle_controller_annotations = {"allocated_for_bundle": bundle}
            cluster.hosts["host"].pods.append(pod)
    assert cluster.bundles.bundle_deficits(
        cluster.config.pod_configurations, cluster.hosts.values(),
    ) == {
        "first": {"node": required}, "second": {"node": 0},
    }
    assert cluster.bundles.count_required_pod_configurations(
        cluster.config.pod_configurations, cluster.hosts.values(),
    ) == {"node": required}
    if retained:
        cluster.hosts["host"].pods[0].vcpu_guarantee = 500
        assert cluster.bundles.count_required_pod_configurations(
            cluster.config.pod_configurations, cluster.hosts.values(),
        ) == {
            "node": max(0, target - retained + 1),
        }
    del cluster.hosts["host"]
    assert cluster.bundles.count_required_pod_configurations(
        cluster.config.pod_configurations, cluster.hosts.values(),
    ) == {"node": target + 2}


@pytest.mark.parametrize("count", [-1, 1.5, True])
def test_invalid_target_counts(count):
    cluster = Cluster(ClusterConfig([], {}, {}, {}, "test"))
    cluster.bundles.targets = {"bundle": {"tablet_node_count": count}}
    with pytest.raises(ValueError, match="Invalid tablet_node_count"):
        cluster.bundles.register_target_configurations(cluster.config.pod_configurations)


@pytest.mark.parametrize("resources", [{}, {"vcpu": -1, "memory": 1, "net_bytes": 1},
                                       {"vcpu": 1, "memory": float("nan"), "net_bytes": 1}])
def test_invalid_target_resources(resources):
    cluster = Cluster(ClusterConfig([], {}, {}, {}, "test"))
    cluster.bundles.targets = {"bundle": {
        "tablet_node_count": 1, "tablet_node_resource_guarantee": resources,
    }}
    with pytest.raises(ValueError, match="Invalid tablet_node_resource_guarantee"):
        cluster.bundles.register_target_configurations(cluster.config.pod_configurations)


def test_target_net_conversion_and_size_registration():
    cluster = Cluster(ClusterConfig([], {}, {}, {}, "test"))
    cluster.bundles.targets = {"bundle": {
        "tablet_node_count": 2,
        "tablet_node_resource_guarantee": {
            "vcpu": 1000, "memory": 1024**3, "net": 8 * 1024**2, "type": "small",
        },
    }}
    configurations = cluster.bundles.register_target_configurations(
        cluster.config.pod_configurations,
    )
    assert cluster.bundles.count_bundle_pod_configurations(
        configurations,
    ) == {"target_yttabnode_0": 2}
    assert configurations["target_yttabnode_0"]["network"] == 1024**2
    assert configurations["target_yttabnode_0"]["config_name"] == "small"
    assert cluster.config.pod_configurations == {}
    assert cluster.bundles.register_target_configurations(configurations) == configurations


@pytest.mark.parametrize("name", ["medium", "rpc_proxy_medium"])
def test_pod_plan_config_names_and_roles(name):
    from yt.yt.tools.capacity_planner.defragmentation.pod_plans import build_pod_plans

    from copy import deepcopy
    import json

    configurations = {
        key: {"config_name": name, "yt_role": role, "vcpu": 1000,
              "memory": 1024**3, "network": 1024**2, "disk_capacity": 0}
        for key, role in (("rpc_proxy_opaque_7b2", "yttabnode"), ("opaque_9a1", "ytrpcproxy"))
    }
    before = Cluster(ClusterConfig([], configurations, {}, {}, "test"))
    before.add_host("source", {"yp_cluster": "test", "rack": "rack"})
    for role in ("yttabnode", "ytrpcproxy"):
        before.hosts["source"].pods.append(PodResources(
            role, False, 1000, 1024**3, 1024**2, 0, 0, None, role,
            yt_bundle_controller_annotations={"allocated_for_bundle": "bundle"},
        ))
    after = deepcopy(before)
    after.hosts["source"].pods.clear()
    for original, final in ((before, after), (after, before)):
        removed, created = json.loads(json.dumps(build_pod_plans(original, final)))
        plans = removed if original is before else created
        for key, role in (("tabnodes_by_bundle", "yttabnode"),
                          ("rpcproxies_by_bundle", "ytrpcproxy")):
            record = plans[key]["bundle"][0]
            assert record["config_name"] == name
            assert "config_id" not in record
            assert record["yt_role"] == role
    assert before.config.pod_configurations == configurations


@pytest.mark.parametrize("change", [
    "none", "remove", "create", "move", "resize", "exclude_inactive", "exclude_filtered",
])
@pytest.mark.parametrize("has_bundle", [True, False])
@pytest.mark.parametrize("pod_id", ["pod", "synthetic_node_0"])
def test_pod_plan_json(change, has_bundle, pod_id):
    from yt.yt.tools.capacity_planner.defragmentation.pod_plans import build_pod_plans

    from copy import deepcopy
    import json

    config = ClusterConfig([], {"node": {
        "vcpu": 1000, "memory": 1024**3, "network": 1024**2,
        "disk_capacity": 0, "yt_role": "yttabnode",
    }}, {}, {}, "test")
    before = Cluster(config)
    before.add_host("source", {"yp_cluster": "test", "rack": "rack"})
    original = PodResources(
        pod_id, False, 1000, 1024**3, 1024**2, 0, 0, None, "yttabnode",
        yt_pod_name="pod.test.yp-c.yandex.net:9022", yt_user_tags=["keep"],
        yt_bundle_controller_annotations={"allocated_for_bundle": "bundle",
                                          "resources": {"type": "small"}},
    )
    if not has_bundle:
        original.yt_bundle_controller_annotations = {}
    before.hosts["source"].pods = [original]
    after = deepcopy(before)
    if change == "remove":
        after.hosts["source"].pods.clear()
    elif change == "create":
        before.hosts["source"].pods.clear()
    elif change == "move":
        after.add_host("target", {"yp_cluster": "test", "rack": "new-rack"})
        after.hosts["target"].pods = after.hosts["source"].pods
        after.hosts["source"].pods = []
        after.hosts["target"].pods[0].numa_node_id = 1
    elif change == "resize":
        after.hosts["source"].pods[0].vcpu_guarantee = 2000
    elif change.startswith("exclude_"):
        from yt.yt.tools.capacity_planner.defragmentation.preprocessing.filter_hosts import (
            filter_hosts,
        )

        after.bundles.targets = {"bundle": {
            "tablet_node_count": 1,
            "tablet_node_resource_guarantee": {
                "vcpu": 1000, "memory": 1024**3, "net_bytes": 1024**2,
            },
        }}
        if change == "exclude_filtered":
            after.add_host("source", {
                "yp_cluster": "test", "walle_state": "assigned", "walle_status": "ready",
                "cpu_total_vcores": 8, "memory_total_gib": 16,
                "network_total_bandwidth_mib": 100, "disk_total_capacity_gib": 100,
                "disk_total_bandwidth_mib": 1000,
            })
            after.hosts["source"].pods = [deepcopy(original)]
            assert len(after.get_active_hosts()) == 1
        after.hosts["source"].state = after.hosts["source"].get_placement_state(
            after.config.host_filter,
        )
        filter_hosts(after)
        assert list(after.hosts) == ["source"]
        assert not after.get_active_hosts()
        assert before.hosts["source"].pods == [original]
        assert after.bundles.count_required_pod_configurations(
            after.config.pod_configurations, after.hosts.values(),
        ) == {"node": 1}
    removed, created = json.loads(json.dumps(build_pod_plans(before, after)))
    assert bool(removed["tabnodes_by_bundle"]) == (
        has_bundle and change in ("remove", "move", "resize", "exclude_inactive", "exclude_filtered")
    )
    assert bool(created["tabnodes_by_bundle"]) == (
        has_bundle and change in ("create", "move", "resize")
    )
    assert not removed["rpcproxies_by_bundle"] and not created["rpcproxies_by_bundle"]
    if created["tabnodes_by_bundle"]:
        record = created["tabnodes_by_bundle"]["bundle"][0]
        assert record["user_tags"] == ["keep"]
        assert record["config_name"] == ""
        assert "config_id" not in record
        assert record["human_config_name"] == "small"
        assert record["target_location"]["hostname"] == ("target" if change == "move" else "source")
        assert record["target_location"]["numa_node_id"] == (1 if change == "move" else None)


@pytest.mark.parametrize("bundle_name", [None, "bundle"])
@pytest.mark.parametrize("state", ["normal", "reserved", "allocations_disabled"])
def test_collect_slots_excludes_allocated_pods(bundle_name, state):
    cluster = Cluster(ClusterConfig([], {}, {}, {}, "test"))
    cluster.add_host("host", {
        "yp_cluster": "test", "rack": "rack", "state": state,
        "walle_state": "assigned", "walle_status": "ready",
        "cpu_total_vcores": 1, "memory_total_gib": 1,
        "network_total_bandwidth_mib": 1, "disk_total_capacity_gib": 1,
        "disk_total_bandwidth_mib": 1,
    })
    cluster.hosts["host"].pods = [PodResources(
        "synthetic_node_0", False, 1000, 1024, 1024, 0, 0, None, "yttabnode",
        yt_bundle_controller_annotations={"allocated_for_bundle": bundle_name},
    )]
    slots = collect_synthetic_pods_placement(cluster)
    assert sum(len(placements) for placements in slots.values()) == (
        1 if not bundle_name and state == "normal" else 0
    )


@pytest.mark.parametrize("config_id", [
    "node", "opaque_7b2", "rpc_proxy_opaque_9a1", "yttabnode_medium", "ytrpcproxy_medium",
])
@pytest.mark.parametrize("role", ["yttabnode", "ytrpcproxy"])
def test_mapping_creates_first_pod_of_bundle(config_id, role):
    from yt.yt.tools.capacity_planner.defragmentation.placement import (
        map_pods_with_rack_awareness,
    )
    from yt.yt.tools.capacity_planner.defragmentation.pod_plans import build_pod_plans

    from copy import deepcopy

    config = ClusterConfig([], {config_id: {
        "vcpu": 1000, "memory": 1024**3, "network": 1024**2,
        "config_name": "small", "disk_capacity": 0, "yt_role": role,
    }}, {}, {}, "test")
    cluster = Cluster(config)
    cluster.add_host("host-123", {
        "yp_cluster": "dc", "rack": "rack", "disk_storage_class": "ssd",
        "walle_state": "assigned", "walle_status": "ready",
        "cpu_total_vcores": 100, "memory_total_gib": 100,
        "network_total_bandwidth_mib": 100, "disk_total_capacity_gib": 100,
        "disk_total_bandwidth_mib": 1000,
    })
    cluster.bundles.targets = {"bundle": {
        ("tablet_node_count" if role == "yttabnode" else "rpc_proxy_count"): 1,
        ("tablet_node_resource_guarantee" if role == "yttabnode"
         else "rpc_proxy_resource_guarantee"): {
            "vcpu": 1000, "memory": 1024**3, "net_bytes": 1024**2, "type": "small",
        },
    }}
    before = deepcopy(cluster)
    apply_ilp_placement(cluster, {"host-123": {config_id: [None, None]}})
    map_pods_with_rack_awareness(cluster, collect_synthetic_pods_placement(cluster), before)
    assert cluster.bundles.count_required_pod_configurations(
        cluster.config.pod_configurations, cluster.hosts.values(),
    ) == {config_id: 0}
    removed, created = build_pod_plans(before, cluster)
    assert all(not records for records in removed.values())
    key = "tabnodes_by_bundle" if role == "yttabnode" else "rpcproxies_by_bundle"
    record, = created[key]["bundle"]
    assert record["human_config_name"] == "small"
    assert record["config_name"] == "small"
    assert "config_id" not in record
    suffix, port = ("tab", 9022) if role == "yttabnode" else ("rpc", 9013)
    assert record["target_location"]["yt_pod_name"] == (
        f"host-123-bundle-000-{suffix}-test.dc.yp-c.yandex.net:{port}"
    )
    assert sum(not pod.bundle_name for pod in cluster.hosts["host-123"].pods) == 1
