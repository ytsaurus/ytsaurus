from yt.yt.tools.capacity_planner.defragmentation import reporting
from yt.yt.tools.capacity_planner.defragmentation.model.host import Host, PodResources

import pytest

from types import SimpleNamespace


@pytest.mark.parametrize("host_count", [0, 2])
def test_placement_resources(host_count):
    config = SimpleNamespace(data_centers=[], use_new_infra_tax=False, pod_configurations={
        "node": {"vcpu": 1500, "memory": 2 * 1024**3,
                 "network": 3 * 1024**2, "disk_capacity": 4 * 1024**3},
    })
    host = Host("host", {
        "yp_cluster": "test",
        "cpu_total_vcores": 10, "memory_total_gib": 20,
        "network_total_bandwidth_mib": 30, "disk_total_capacity_gib": 40,
        "disk_total_bandwidth_mib": 50,
    }, config)
    host.pods = [PodResources(
        pod_id="sink", yt_sink_pod=True, vcpu_guarantee=500,
        memory_guarantee=1024**3, network_guarantee=2 * 1024**2,
        disk_capacity=3 * 1024**3, disk_bandwidth_guarantee=4 * 1024**2,
        numa_node_id=None, yt_role="unknown",
    )]
    cluster = SimpleNamespace(config=config, get_active_hosts=lambda: [host] * host_count)
    try:
        reporting.Reporter.reset()
        reporting.print_placement_resources(cluster, {"node": 3})
        output = reporting.Reporter.get_output()
        assert f"Pods on hosts: {host_count}" in output
        assert "Pods to place: 3" in output
        rows = {line.split("  ")[1].strip(): line.split() for line in output.splitlines()
                if line.startswith("  ")}
        for label, total, used, required in (
            ("CPU (vcores)", 10, 0.5, "4.50"),
            ("Memory (GiB)", 20, 1, "6.00"),
            ("Network (MiB/s)", 30, 2, "9.00"),
            ("Disk capacity (GiB)", 40, 3, "12.00"),
            ("Disk bandwidth (MiB/s)", 50, 4, "host-dependent"),
        ):
            assert rows[label][-3:] == [
                f"{total * host_count:,.2f}", f"{used * host_count:,.2f}", required,
            ]
    finally:
        reporting.Reporter.reset()


@pytest.mark.parametrize("verbose", [False, True])
def test_output(verbose, capsys):
    try:
        reporting.Reporter.reset(verbose=verbose)
        assert reporting.Reporter.get_output() == ""
        reporting.Reporter.log("start", "report", sep=":", end="!\n")
        reporting.print_pod_counts({"node": 2})

        expected = "start:report!\n    node: 2\n"
        assert reporting.Reporter.get_output() == expected
        assert capsys.readouterr().out == (expected if verbose else "")

        reporting.Reporter.reset()
        assert reporting.Reporter.get_output() == ""
        reporting.Reporter.log("next")
        assert reporting.Reporter.get_output() == "next\n"
        assert capsys.readouterr().out == ""
    finally:
        reporting.Reporter.reset()
