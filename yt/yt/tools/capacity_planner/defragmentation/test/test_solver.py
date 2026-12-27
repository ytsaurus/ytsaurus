from yt.yt.tools.capacity_planner.defragmentation.model.host import PodResources
from yt.yt.tools.capacity_planner.defragmentation.model.cluster import Cluster, ClusterConfig
from yt.yt.tools.capacity_planner.defragmentation.placement.ilp import solve_placement_ilp

import pytest

import pickle
from pathlib import Path
from types import SimpleNamespace


@pytest.mark.authors(["wolkozaya"])
@pytest.mark.parametrize("required_count", [1, 3])
def test_solver_subprocess(required_count, monkeypatch):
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
    })
    cluster.add_pod_to_host("host", PodResources(
        pod_id="exec", yt_sink_pod=False, vcpu_guarantee=0, memory_guarantee=0,
        network_guarantee=0, disk_capacity=0, disk_bandwidth_guarantee=0,
        numa_node_id=None, yt_role="ytexenode", yt_state="online", yt_tags=["flavor:exec"],
    ))
    cluster.bundles.targets = {"bundle": {
        "tablet_node_count": required_count,
        "tablet_node_resource_guarantee": {"vcpu": 1000, "memory": 1024**3,
                                           "net_bytes": 1024**2},
    }}
    before_hosts = {name: host.to_dict() for name, host in cluster.hosts.items()}
    for name in ("removed_counts", "pods_to_remove", "pods_to_create"):
        assert not hasattr(cluster, name)
    monkeypatch.setattr(
        cluster, "to_dict", lambda: pytest.fail("Full cluster serialization is forbidden"),
    )
    expected = (
        (True, {"node": 1}, {"host": {"node": [None, None]}}, 0.0)
        if required_count == 1 else (False, {}, {}, None)
    )

    def run_solver(command, **kwargs):
        assert command[0] == "python3"
        script = Path(command[1])
        for filename in (
            "solver.py", "placement_helpers.py", "cluster.py", "bundle_control.py",
            "host.py", "helpers.py",
        ):
            source = script.with_name(filename).read_text()
            compile(source, filename, "exec")
        with open(command[2], "rb") as stream:
            payload = pickle.load(stream)
        assert payload == {
            "cluster_dict": {"hosts": before_hosts},
            "config_dict": config.to_dict(),
            "pod_counts": {"node": required_count},
            "weights": {"node": 1.0},
            "time_limit_sec": 10,
            "verbose": False,
            "greedy_placement": {"node": {"host": [None, None]}},
        }
        if required_count == 1:
            with open(command[3], "wb") as stream:
                pickle.dump(expected, stream)
        return SimpleNamespace(returncode=0 if required_count == 1 else 1, stderr="solver failed")

    monkeypatch.setattr(
        "yt.yt.tools.capacity_planner.lib.subprocess_runner.subprocess.run", run_solver,
    )
    result = solve_placement_ilp(
        cluster, cluster.bundles.count_required_pod_configurations(
            cluster.config.pod_configurations, cluster.hosts.values(),
        ), {"node": 1.0},
        time_limit_sec=10, verbose=False,
        greedy_placement={"node": {"host": [None, None]}},
    )
    assert result == expected
    assert {name: host.to_dict() for name, host in cluster.hosts.items()} == before_hosts
