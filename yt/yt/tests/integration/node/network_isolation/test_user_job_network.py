from yt_env_setup import YTEnvSetup


from yt_commands import (
    authors, wait, wait_no_assert, events_on_fs, wait_breakpoint,
    get, set, get_job, run_test_vanilla, vanilla,
    create_network_project, create_tmpdir, extract_statistic_v2,
    update_controller_agent_config, update_nodes_dynamic_config)

from yt_helpers import profiler_factory

from yt.common import get_fqdn

from ipaddress import IPv6Address, IPv6Interface
from pathlib import Path

import pytest

##################################################################


class TestUserJobNetwork(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1
    DELTA_NODE_CONFIG = {
        "job_resource_manager": {"resource_limits": {"user_slots": 2, "cpu": 2}},
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                    "porto_executor": {
                        "enable_network_isolation": True,
                    }
                },
            }
        }
    }

    DELTA_LOCAL_YT_CONFIG = {
        "fqdn": get_fqdn(),
    }

    USE_PORTO = True

    @authors("krasovav")
    @pytest.mark.parametrize("disable_network, enable_network_isolation", [
        (False, True),
        (False, False),
        (True, True),
        (True, False),
    ])
    def test_sidecar_ipv6_addresses(self, disable_network, enable_network_isolation):
        # Surface Porto setup errors on the first attempt on this single-node cluster.
        update_controller_agent_config("max_job_aborts_until_operation_failure/failed_to_start_container", 1)
        update_nodes_dynamic_config({
            "type": "porto",
            "porto_executor": {"enable_network_isolation": enable_network_isolation},
        }, path="exec_node/job_controller/job_proxy/job_environment")

        project_id = 0xf420  # _YT_JOBS_TEST_NETS_
        create_network_project("n", attributes={
            "project_id": project_id,
            "disable_network": disable_network,
            "enable_nat64": True,
        })
        snapshots = Path(create_tmpdir("sidecar_network"))
        events = events_on_fs()

        def record_network(name):
            if disable_network:
                commands = ["ip -o addr show scope global"]
            elif enable_network_isolation:
                commands = [
                    "grep -Fxq 'nameserver fd64::1' /etc/resolv.conf",
                    "readlink /proc/self/ns/net",
                    "ip -o -6 addr show scope global | awk '{print $4}'",
                ]
            else:
                commands = []
            commands.append('echo "${YT_IP_ADDRESS_DEFAULT-unset}"')
            return f'(set -o pipefail; {" && ".join(commands)}) > "{snapshots / name}"'

        def run_until_finish(name):
            return " && ".join([
                record_network(name),
                events.notify_event_cmd(name),
                events.wait_event_cmd("finish_sidecars"),
            ])

        def make_sidecar(name):
            return {
                "command": run_until_finish(name),
                "restart_policy": "fail_on_error",
                "sidecar_volume_mounts": [{"volume_id": "root", "mount_path": "/"}],
            }

        sidecars = {name: make_sidecar(name) for name in ("first", "second")}
        sidecars["first"]["restart_policy"] = "on_failure"
        first_run = " && ".join([record_network("before_restart"), events.wait_event_cmd("job_running"), "exit 1"])
        sidecars["first"]["command"] = events.execute_once(first_run) + sidecars["first"]["command"]

        commands = [record_network("job"), events.notify_event_cmd("job_running")]
        peers = (*sidecars, "other_job", "other_sidecar")
        commands.extend(events.wait_event_cmd(name) for name in peers)
        commands.append(events.notify_event_cmd("finish_sidecars"))
        task = {
            "job_count": 1,
            "network_project": "n",
            "volumes": {"root": {}},
        }
        vanilla(
            spec={
                "tasks": {
                    "main": {**task, "command": " && ".join(commands), "sidecars": sidecars},
                    "other": {
                        **task,
                        "command": run_until_finish("other_job"),
                        "sidecars": {"first": make_sidecar("other_sidecar")},
                    },
                },
                "max_failed_job_count": 1,
            },
            track=True,
        )

        containers = ("job", *peers)
        networks = {name: (snapshots / name).read_text().splitlines() for name in (*containers, "before_restart")}
        if disable_network or not enable_network_isolation:
            for name, (*global_addresses, env_address) in networks.items():
                if disable_network:
                    assert not global_addresses, name
                if name not in ("job", "other_job"):
                    assert env_address == "unset", name
            return

        addresses = {}
        for name, (_, cidr, env_address) in networks.items():
            address = IPv6Interface(cidr).ip
            assert IPv6Address(env_address) == address, name
            assert ((int(address) >> 32) & 0xffffffff) == project_id, name
            addresses[name] = address

        assert len({addresses[name] for name in containers}) == len(containers)
        assert len({networks[name][0] for name in containers}) == len(containers)
        assert addresses["first"] == addresses["before_restart"]

    @authors("ignat")
    def test_network_statistics(self):
        create_network_project("n")
        # Project id of '_YT_JOBS_TEST_NETS_'
        set("//sys/network_projects/n/@project_id", 0xf420)

        op = run_test_vanilla(
            " ; ".join(
                [
                    events_on_fs().breakpoint_cmd("command_started"),
                    "curl http://{}/".format(get_fqdn()),
                    events_on_fs().breakpoint_cmd("command_finished"),
                ]),
            task_patch={
                "network_project": "n",
                "monitoring": {
                    "enable": True,
                    "sensor_names": ["network/rx_bytes", "network/tx_bytes"],
                },
            },
        )

        job_id = wait_breakpoint(op, "command_started")[0]

        @wait_no_assert
        def check():
            statistics = get(op.get_path() + "/controller_orchid/progress/job_statistics_v2")
            for stat_key in ("tx_bytes", "tx_packets", "tx_drops", "rx_bytes", "rx_packets", "rx_drops"):
                stat_value = extract_statistic_v2(
                    statistics,
                    key="user_job.network." + stat_key,
                    job_state="running",
                    job_type="task",
                    summary_type="sum")
                assert stat_value is not None

        wait(lambda: "monitoring_descriptor" in get_job(op.id, job_id))

        job = get_job(op.id, job_id)
        node = job["address"]
        descriptor = job["monitoring_descriptor"]

        profiler = profiler_factory().at_node(node)
        counter = profiler.counter("user_job/network/rx_bytes", tags={"job_descriptor": descriptor})

        events_on_fs().release_breakpoint("command_started")

        wait(lambda: counter.get() is not None)
        # TODO(ignat): investigate flaps of network accounting.
        # wait(lambda: counter.get_delta() > 0)

        events_on_fs().release_breakpoint("command_finished")

        op.track()
