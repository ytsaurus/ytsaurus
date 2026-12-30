from yt_env_setup import YTEnvSetup, Restarter, CONTROLLER_AGENTS_SERVICE, ROOTFS_LAYER_PATH

from yt_commands import (
    authors, wait, events_on_fs, create, get, vanilla, map_reduce, create_tmpdir, read_table, write_table,
    raises_yt_error, write_file, remove_default_layer_path, extract_statistic_v2,
    get_allocation_id_from_job_id, get_operation, create_network_project,
    update_nodes_dynamic_config, update_controller_agent_config,
)

from yt_scheduler_helpers import scheduler_orchid_operation_path
import yt_error_codes
import yt.yson as yson
from yt.common import YtError

from yt_porto_volume import PortoQuotaEnvSetup

import pytest

import datetime
import io
import tarfile
import time
from pathlib import Path

##################################################################


def _local_root_volume(disk_space=None, *, inode_count=None, layer_paths=(ROOTFS_LAYER_PATH,)):
    volume = {"layers": [{"path": path} for path in layer_paths]}
    if disk_space is not None:
        volume["disk_request"] = {"type": "local_disk", "disk_space": disk_space}
        if inode_count is not None:
            volume["disk_request"]["inode_count"] = inode_count
    return volume


class SidecarVanillaEnvironmentBase(YTEnvSetup):
    ENABLE_MULTIDAEMON = False
    NUM_TEST_PARTITIONS = 3

    NUM_MASTERS = 1
    NUM_NODES = 5
    NUM_SCHEDULERS = 1

    USE_PORTO = None

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "snapshot_period": 200,
        }
    }

    def get_docker_image(self):
        return None

    def start_operation(self, master_command, sidecar_commands, sidecar_restart_policy="fail_on_error",
                        *, task_patch=None, **spec):
        op = vanilla(
            track=False,
            spec={
                "tasks": {
                    "master": {
                        "job_count": 1,
                        "command": master_command,
                        "docker_image": self.get_docker_image(),
                        "sidecars": {
                            name: {
                                "command": command,
                                "docker_image": self.get_docker_image(),
                                "restart_policy": sidecar_restart_policy,
                                "sidecar_volume_mounts": [
                                    {
                                        "volume_id": "sidecar_root",
                                        "mount_path": "/",
                                    }
                                ] if self.get_docker_image() is None else [],
                            } for name, command in sidecar_commands.items()
                        },
                        "volumes": {
                            "sidecar_root": {},
                        } if self.get_docker_image() is None else {},
                        **(task_patch or {}),
                    },
                },
                **spec,
            },
        )
        wait(lambda: len(get(op.get_path() + "/@progress/tasks")) == 1, ignore_exceptions=True)
        return op

    def start_operation_with_file(self, master_command, sidecar_command, sidecar_restart_policy="fail_on_error"):
        """
        Same as start_operation, but this will put sidecar_command into a file, making it possible to write
        a full bash script as the command.
        """

        # Prepare a sidecar bash file as it seems to be impossible to just concatenate several commands
        # under "command" section of sidecar definition, so we invoke a bash file.
        sidecar_cmds_file = create_tmpdir("sidecar_tmp") + "/sidecar_cmds"
        with open(sidecar_cmds_file, "w") as sidecar_cmds_file_open:
            sidecar_cmds_file_open.write(sidecar_command)

        op = vanilla(
            track=False,
            spec={
                "tasks": {
                    "master": {
                        "job_count": 1,
                        "command": master_command,
                        "docker_image": self.get_docker_image(),
                        "files": [
                            sidecar_cmds_file,
                        ],
                        "sidecars": {
                            "sidecar1": {
                                "command": sidecar_command,
                                "docker_image": self.get_docker_image(),
                                "restart_policy": sidecar_restart_policy,
                                "sidecar_volume_mounts": [
                                    {
                                        "volume_id": "sidecar_root",
                                        "mount_path": "/",
                                    }
                                ] if self.get_docker_image() is None else [],
                            }
                        },
                        "volumes": {
                            "sidecar_root": {},
                        } if self.get_docker_image() is None else {},
                    },
                },
            },
        )
        wait(lambda: len(get(op.get_path() + "/@progress/tasks")) == 1, ignore_exceptions=True)
        return op

    @staticmethod
    def ensure_operation_finish(op):
        op.track()

        data_flow_graph_path = op.get_path() + "/@progress/data_flow_graph"
        get(data_flow_graph_path)
        assert get(data_flow_graph_path + "/vertices/master/job_type") == "vanilla"
        assert get(data_flow_graph_path + "/vertices/master/job_counter/completed/total") == 1

        tasks = {}
        for task in get(op.get_path() + "/@progress/tasks"):
            tasks[task["task_name"]] = task

        assert tasks["master"]["job_type"] == "vanilla"
        assert tasks["master"]["job_counter"]["completed"]["total"] == 1

        assert get(op.get_path() + "/@progress/total_job_counter/completed/total") == 1
        assert op.get_job_count("aborted", from_orchid=False) == 0
        assert op.get_job_count("failed", from_orchid=False) == 0


class SidecarVanillaBase(SidecarVanillaEnvironmentBase):
    @authors("pavel-bash")
    def test_general(self):
        """
        Check that sidecars work in general by creating one alongside the master job and putting
        the corresponding event when it's launched.
        """
        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )
        sidecar_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("sidecar_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )

        op = self.start_operation(master_command, {"sidecar1": sidecar_command})

        # Wait until both master job and sidecar job are started, then finish the test.
        events_on_fs().wait_event("master_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().wait_event("sidecar_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().notify_event("finish")

        self.ensure_operation_finish(op)

    @authors("krasovav")
    def test_shared_environment(self):
        directory = Path(create_tmpdir("sidecar_env"))
        shared_names = (
            "YT_OPERATION_ID", "YT_JOB_ID", "YT_JOB_INDEX", "YT_TASK_JOB_INDEX", "YT_JOB_COOKIE",
            "YT_TASK_NAME", "YT_POOL_TREE", "YT_NODE_HOST", "YT_PORT_0",
        )
        private_names = (
            "JOB_ONLY", "YT_JOB_ONLY", "YT_PORT_1", "YT_IP_ADDRESS_UNASSIGNED",
            "YT_SECURE_VAULT", "YT_SECURE_VAULT_test", "YT_FIRST_OUTPUT_TABLE_FD",
            "YT_JOB_PROXY_SOCKET_PATH", "YT_JOB_PROXY_GRPC_SOCKET_PATH", "YT_JOB_PROXY_HTTP_SOCKET_PATH",
        )
        # Record only the presence of private variables.
        arguments = [f'"${{{name}-}}"' for name in shared_names] + [f'"${{{name}+set}}"' for name in private_names]
        dump = "printf '%s\\n' " + " ".join(arguments)
        sidecar_commands = {}
        main_commands = [f'{dump} > "{directory}/job"']
        for name in ("logger", "monitor"):
            restarted = f"{name}_restarted"
            main_commands.append(events_on_fs().wait_event_cmd(restarted))
            sidecar_commands[name] = (
                f'if [[ ! -e "{directory}/{name}.first" ]]; then {dump} > "{directory}/{name}.first"; exit 1; fi; '
                f'{dump} > "{directory}/{name}.second"; ' + events_on_fs().notify_event_cmd(restarted)
            )
        main_commands.append(events_on_fs().wait_event_cmd("finish"))
        main_commands.append('test "$YT_JOB_PROXY_HTTP_SOCKET_PATH" = "socket=override"')

        op = self.start_operation(
            "; ".join(main_commands),
            sidecar_commands,
            "on_failure",
            task_patch={
                "port_count": 1,
                "enable_rpc_proxy_in_job_proxy": True,
                "environment": {
                    "YT_JOB_ID": "overridden",
                    "YT_JOB_PROXY_HTTP_SOCKET_PATH": "socket=override",
                    "YT_PORT_1": "user",
                    "YT_IP_ADDRESS_UNASSIGNED": "user",
                    "YT_JOB_ONLY": "user",
                    "JOB_ONLY": "user",
                },
            },
            secure_vault={"test": "test-value"},
        )
        # Without the operations archive, the job ID is only available while the job is running.
        wait(op.get_running_jobs)
        job_id, = op.get_running_jobs()
        events_on_fs().notify_event("finish")
        self.ensure_operation_finish(op)

        names = shared_names + private_names
        job = dict(zip(names, (directory / "job").read_text().splitlines(), strict=True))
        assert job["YT_OPERATION_ID"] == op.id
        assert job["YT_JOB_ID"] == job_id
        assert job["YT_TASK_NAME"] == "master"
        assert all(job[name] for name in shared_names)
        assert all(job[name] == "set" for name in private_names)
        expected = {**job, **dict.fromkeys(private_names, "")}
        for name in sidecar_commands:
            for attempt in ("first", "second"):
                values = (directory / f"{name}.{attempt}").read_text().splitlines()
                assert dict(zip(names, values, strict=True)) == expected

    @authors("pavel-bash")
    def test_fail_no_command(self):
        """
        Command parameter for the sidecars is mandatory, so the operation must fail if it's empty.
        """
        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )

        with raises_yt_error("Missing required parameter"):
            vanilla(
                track=False,
                spec={
                    "tasks": {
                        "master": {
                            "job_count": 1,
                            "command": master_command,
                            "docker_image": self.get_docker_image(),
                            "sidecars": {
                                "sidecar1": {
                                    "docker_image": self.get_docker_image(),
                                }
                            }
                        },
                    },
                },
            )

    @authors("krasovav")
    @pytest.mark.parametrize(
        "sidecar_name",
        ["../../container", "/../container", "..", ".", "foo/bar", "/foo", "foo/"],
    )
    def test_fail_invalid_sidecar_name(self, sidecar_name):
        with raises_yt_error("Invalid sidecar name"):
            vanilla(
                track=False,
                spec={
                    "tasks": {
                        "master": {
                            "job_count": 1,
                            "command": "ls",
                            "docker_image": self.get_docker_image(),
                            "sidecars": {
                                sidecar_name: {
                                    "command": "ls",
                                    "docker_image": self.get_docker_image(),
                                }
                            },
                        },
                    },
                },
            )

    @authors("pavel-bash")
    def test_multiple_sidecars(self):
        """
        Check that multiple sidecars can be started with the main job.
        """
        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )
        sidecar1_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("sidecar1_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )
        sidecar2_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("sidecar2_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )

        op = vanilla(
            track=False,
            spec={
                "tasks": {
                    "master": {
                        "job_count": 1,
                        "command": master_command,
                        "docker_image": self.get_docker_image(),
                        "sidecars": {
                            "sidecar1": {
                                "command": sidecar1_command,
                                "docker_image": self.get_docker_image(),
                                "sidecar_volume_mounts": [
                                    {
                                        "volume_id": "sidecar_root",
                                        "mount_path": "/",
                                    }
                                ] if self.get_docker_image() is None else [],
                            },
                            "sidecar2": {
                                "command": sidecar2_command,
                                "docker_image": self.get_docker_image(),
                                "sidecar_volume_mounts": [
                                    {
                                        "volume_id": "sidecar_root",
                                        "mount_path": "/",
                                    }
                                ] if self.get_docker_image() is None else [],
                            }
                        },
                        "volumes": {
                            "sidecar_root": {},
                        } if self.get_docker_image() is None else {},
                    },
                },
            },
        )
        wait(lambda: len(get(op.get_path() + "/@progress/tasks")) == 1, ignore_exceptions=True)

        # Wait until master job and both sidecars are started, then finish the test.
        events_on_fs().wait_event("master_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().wait_event("sidecar1_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().wait_event("sidecar2_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().notify_event("finish")

        self.ensure_operation_finish(op)

    @authors("pavel-bash")
    @pytest.mark.parametrize("simultaneous_finish", [False, True])
    def test_restart_always_after_success(self, simultaneous_finish):
        """
        Check the {restart_policy=always & sidecar-finished-with-success} case; we expect that
        the sidecar will be launched for the 2nd time, emitting the corresponding event.
        """
        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )
        sidecar_finish_event = "finish" if simultaneous_finish else "finish_sidecar_second"
        sidecar_command = f"""
#!/bin/bash
if [ -f {events_on_fs()._get_event_filename("sidecar_first_job_started")} ]; then
  # It's the 2nd time the sidecar is launched.
  {events_on_fs().notify_event_cmd("sidecar_second_job_started")}
  {events_on_fs().wait_event_cmd(sidecar_finish_event)}
else
  {events_on_fs().notify_event_cmd("sidecar_first_job_started")}
  {events_on_fs().wait_event_cmd("finish_sidecar_first")}
fi
"""

        op = self.start_operation_with_file(master_command, sidecar_command, "always")

        # Wait until master job is started.
        events_on_fs().wait_event("master_job_started", timeout=datetime.timedelta(1000))

        # When the sidecar starts for the 1st time, finish its execution by sending the corresponding event.
        events_on_fs().wait_event("sidecar_first_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().notify_event("finish_sidecar_first")

        # When the sidecar starts for 2nd time, it will emit another event; finish the test after that.
        events_on_fs().wait_event("sidecar_second_job_started", timeout=datetime.timedelta(1000))
        if not simultaneous_finish:
            events_on_fs().notify_event("finish_sidecar_second")

        events_on_fs().notify_event("finish")

        self.ensure_operation_finish(op)

    @authors("pavel-bash")
    def test_restart_always_after_failure(self):
        """
        Check the {restart_policy=always & sidecar-finished-with-failure} case; we expect that
        the sidecar will be launched for the 2nd time, emitting the corresponding event.
        """
        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )
        sidecar_command = f"""
#!/bin/bash
if [ -f {events_on_fs()._get_event_filename("sidecar_first_job_started")} ]; then
  # It's the 2nd time the sidecar is launched.
  {events_on_fs().notify_event_cmd("sidecar_second_job_started")}
  {events_on_fs().wait_event_cmd("finish_sidecar_second")}
else
  {events_on_fs().notify_event_cmd("sidecar_first_job_started")}
  {events_on_fs().wait_event_cmd("finish_sidecar_first")}
  exit 1
fi
"""

        op = self.start_operation_with_file(master_command, sidecar_command, "always")

        # Wait until master job is started.
        events_on_fs().wait_event("master_job_started", timeout=datetime.timedelta(1000))

        # When the sidecar starts for the 1st time, it will finish the execution with error; we
        # expect it to restart.
        events_on_fs().wait_event("sidecar_first_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().notify_event("finish_sidecar_first")

        # Check that the sidecar has started for the 2nd time and finish the test.
        events_on_fs().wait_event("sidecar_second_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().notify_event("finish_sidecar_second")

        events_on_fs().notify_event("finish")

        self.ensure_operation_finish(op)

    @authors("pavel-bash")
    def test_restart_on_failure_after_success(self):
        """
        Check the {restart_policy=on_failure & sidecar-finished-with-success} case; the sidecar
        must not be restarted.
        """
        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )
        sidecar_command = f"""
#!/bin/bash
if [ -f {events_on_fs()._get_event_filename("sidecar_first_job_started")} ]; then
  {events_on_fs().notify_event_cmd("sidecar_second_job_started")}
else
  {events_on_fs().notify_event_cmd("sidecar_first_job_started")}
  {events_on_fs().wait_event_cmd("finish_sidecar_first")}
fi
"""

        op = self.start_operation_with_file(master_command, sidecar_command, "on_failure")

        # Wait until master job is started.
        events_on_fs().wait_event("master_job_started", timeout=datetime.timedelta(1000))

        # Wait until the sidecar is started.
        events_on_fs().wait_event("sidecar_first_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().notify_event("finish_sidecar_first")

        # Wait here a little bit; if the code is faulty, the sidecar is going to start for the 2nd time
        # during this wait.
        time.sleep(2)

        events_on_fs().notify_event("finish")

        self.ensure_operation_finish(op)

        # Check that the sidecar hasn't started for the 2nd time.
        assert not events_on_fs().check_event("sidecar_second_job_started")

    @authors("pavel-bash")
    def test_restart_on_failure_after_failure(self):
        """
        Check the {restart_policy=on_failure & sidecar-finished-with-failure} case; we expect that
        the sidecar will be launched for the 2nd time, emitting the corresponding event.
        """
        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )
        sidecar_command = f"""
#!/bin/bash
if [ -f {events_on_fs()._get_event_filename("sidecar_first_job_started")} ]; then
  # It's the 2nd time the sidecar is launched.
  {events_on_fs().notify_event_cmd("sidecar_second_job_started")}
  {events_on_fs().wait_event_cmd("finish_sidecar_second")}
else
  {events_on_fs().notify_event_cmd("sidecar_first_job_started")}
  {events_on_fs().wait_event_cmd("finish_sidecar_first")}
  exit 1
fi
"""

        op = self.start_operation_with_file(master_command, sidecar_command, "on_failure")

        # Wait until master job is started.
        events_on_fs().wait_event("master_job_started", timeout=datetime.timedelta(1000))

        # When the sidecar starts for the 1st time, it will finish the execution with error; we
        # expect it to restart.
        events_on_fs().wait_event("sidecar_first_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().notify_event("finish_sidecar_first")

        # Check that the sidecar has started for the 2nd time and finish the test.
        events_on_fs().wait_event("sidecar_second_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().notify_event("finish_sidecar_second")

        events_on_fs().notify_event("finish")

        self.ensure_operation_finish(op)

    @authors("pavel-bash")
    def test_fail_on_error_after_success(self):
        """
        Check the {restart_policy=fail_on_error & sidecar-finished-with-success} case; the sidecar
        must not be restarted.
        """
        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )
        sidecar_command = f"""
#!/bin/bash
if [ -f {events_on_fs()._get_event_filename("sidecar_first_job_started")} ]; then
  {events_on_fs().notify_event_cmd("sidecar_second_job_started")}
else
  {events_on_fs().notify_event_cmd("sidecar_first_job_started")}
  {events_on_fs().wait_event_cmd("finish_sidecar_first")}
fi
"""

        op = self.start_operation_with_file(master_command, sidecar_command, "fail_on_error")

        # Wait until master job is started.
        events_on_fs().wait_event("master_job_started", timeout=datetime.timedelta(1000))

        # Wait until the sidecar is started.
        events_on_fs().wait_event("sidecar_first_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().notify_event("finish_sidecar_first")

        # Wait here a little bit; if the code is faulty, the sidecar is going to start for the 2nd time
        # during this wait.
        time.sleep(2)

        events_on_fs().notify_event("finish")

        self.ensure_operation_finish(op)

        # Check that the sidecar hasn't started for the 2nd time.
        assert not events_on_fs().check_event("sidecar_second_job_started")

    @authors("pavel-bash")
    def test_fail_on_error_after_failure(self):
        """
        Check the {restart_policy=fail_on_error & sidecar-finished-with-failure} case; we expect that
        the whole job will be failed because of this.
        """
        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("finish"),  # Will not arrive.
            ]
        )
        sidecar_command = f"""
#!/bin/bash
if [ -f {events_on_fs()._get_event_filename("sidecar_first_job_started")} ]; then
  {events_on_fs().notify_event_cmd("sidecar_second_job_started")}
else
  {events_on_fs().notify_event_cmd("sidecar_first_job_started")}
  {events_on_fs().wait_event_cmd("finish_sidecar_first")}
  exit 1
fi
"""

        op = self.start_operation_with_file(master_command, sidecar_command, "fail_on_error")

        # Wait until master job is started.
        events_on_fs().wait_event("master_job_started", timeout=datetime.timedelta(1000))

        # The sidecar's execution will finish with error.
        events_on_fs().wait_event("sidecar_first_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().notify_event("finish_sidecar_first")

        # Check that the whole operation has failed, and the sidecar hasn't restarted.
        op.wait_for_state("failed")
        assert not events_on_fs().check_event("sidecar_second_job_started")

    @authors("pavel-bash")
    def test_mounts(self):
        if self.USE_PORTO:
            pytest.skip("Not implemented for porto")

        """
        Check that the mounts are indeed shared between the main job and all sidecars; we create a file
        and write some data into it in a sidecar job, then the master job reads the file and outputs
        its contents into the output table.
        """
        output_table = "//tmp/output_table"
        create("table", output_table)

        shared_file_name = "shared_file"

        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("master_proceed"),
                f"cat {shared_file_name}",
                events_on_fs().notify_event_cmd("master_job_cat"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )
        sidecar_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("sidecar_job_started"),
                f"echo '{{secret=sidecar}}' >> {shared_file_name}",
                events_on_fs().notify_event_cmd("sidecar_job_wrote"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )

        op = vanilla(
            track=False,
            spec={
                "tasks": {
                    "master": {
                        "job_count": 1,
                        "output_table_paths": [output_table],
                        "command": master_command,
                        "docker_image": self.get_docker_image(),
                        "sidecars": {
                            "sidecar1": {
                                "command": sidecar_command,
                                "docker_image": self.get_docker_image(),
                                "restart_policy": "fail_on_error",
                                "sidecar_volume_mounts": [
                                    {
                                        "volume_id": "sidecar_root",
                                        "mount_path": "/",
                                    }
                                ] if self.get_docker_image() is None else [],
                            }
                        },
                        "volumes": {
                            "sidecar_root": {},
                        } if self.get_docker_image() is None else {},
                    },
                },
            },
        )
        wait(lambda: len(get(op.get_path() + "/@progress/tasks")) == 1, ignore_exceptions=True)

        # Wait until both master job and sidecar are started.
        events_on_fs().wait_event("master_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().wait_event("sidecar_job_started", timeout=datetime.timedelta(1000))

        # Wait until sidecar job has written something into the file.
        events_on_fs().wait_event("sidecar_job_wrote", timeout=datetime.timedelta(1000))

        # Allow the master to proceed and wait until it finishes with the task.
        events_on_fs().notify_event("master_proceed")
        events_on_fs().wait_event("master_job_cat", timeout=datetime.timedelta(1000))

        events_on_fs().notify_event("finish")

        self.ensure_operation_finish(op)

        # Check that we can see the sidecar's file contents in the output table.
        output_table_contents = read_table(output_table)
        print(output_table_contents)
        assert read_table(output_table) == [{"secret": "sidecar"}]

    @authors("krasovav")
    def test_signal_shutdown(self):
        if not self.USE_PORTO:
            pytest.skip("Not implemented for cri")

        master_command = " ; ".join(
            [
                events_on_fs().notify_event_cmd("master_job_started"),
                events_on_fs().wait_event_cmd("finish"),
            ]
        )
        sidecar_command = " ; ".join(
            [
                "trap '" + events_on_fs().notify_event_cmd("signal_traped"),
                "sleep 10",
                events_on_fs().notify_event_cmd("signal_processed"),
                "' SIGUSR1",
                events_on_fs().notify_event_cmd("sidecar_job_started"),
                events_on_fs().wait_event_cmd("unreachable_event"),
            ]
        )

        op = vanilla(
            track=False,
            spec={
                "tasks": {
                    "master": {
                        "job_count": 1,
                        "command": master_command,
                        "docker_image": self.get_docker_image(),
                        "sidecars": {
                            "sidecar": {
                                "command": sidecar_command,
                                "docker_image": self.get_docker_image(),
                                "graceful_shutdown": {
                                    "signal": "SIGUSR1",
                                    "timeout": 1000
                                },
                                "sidecar_volume_mounts": [
                                    {
                                        "volume_id": "sidecar_root",
                                        "mount_path": "/",
                                    }
                                ] if self.get_docker_image() is None else [],
                            },
                        },
                        "volumes": {
                            "sidecar_root": {},
                        } if self.get_docker_image() is None else {},
                    },
                },
            },
        )

        wait(lambda: len(get(op.get_path() + "/@progress/tasks")) == 1, ignore_exceptions=True)
        events_on_fs().wait_event("master_job_started", timeout=datetime.timedelta(1000))
        events_on_fs().wait_event("sidecar_job_started", timeout=datetime.timedelta(1000))

        events_on_fs().notify_event("finish")

        events_on_fs().wait_event("signal_traped", timeout=datetime.timedelta(1000))
        wait(lambda: op.get_job_count("completed") == 1)
        assert not events_on_fs().check_event("signal_processed")


##################################################################


class PortoSidecarEnvironmentBase(SidecarVanillaEnvironmentBase):
    USE_PORTO = True

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "chunk_cache": {"disk_space_gap_ratio": 0.0},
            },
        },
    }

    DELTA_NODE_CONFIG = {
        "data_node": {
            "volume_manager": {
                "enable_disk_quota": False
            },
        },
    }

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        test_bind = config["exec_node"]["root_fs_binds"][-1]
        config["exec_node"]["root_fs_binds"].append({
            "internal_path": "/user_job_only_bind",
            "external_path": test_bind["external_path"],
            "read_only": True,
        })


class TestPortoSidecar(PortoSidecarEnvironmentBase, SidecarVanillaBase):
    @authors("krasovav")
    def test_job_image_environment_is_private(self):
        create_network_project("n", attributes={"project_id": 42, "disable_network": True})
        layers = yson.YsonList([ROOTFS_LAYER_PATH])
        # The image also sets a name already shared with the sidecar.
        layers.attributes = {"env": ["IMAGE_ONLY=literal=$(SandboxPath)", "YT_NETWORK_PROJECT_ID=image"]}
        create("document", "//tmp/job-image/_tags", attributes={"value": {"tag": layers}}, recursive=True)

        directory = Path(create_tmpdir("image_env"))
        dump = 'echo "${IMAGE_ONLY-unset} $YT_NETWORK_PROJECT_ID"'
        op = self.start_operation(
            f'{dump} > "{directory}/job" && ' + events_on_fs().wait_event_cmd("sidecar_done"),
            {"sidecar": f'{dump} > "{directory}/sidecar" && ' + events_on_fs().notify_event_cmd("sidecar_done")},
            task_patch={"docker_image": "tmp/job-image:tag", "network_project": "n"},
        )
        self.ensure_operation_finish(op)
        assert (directory / "job").read_text().strip() == "literal=$(SandboxPath) image"
        assert (directory / "sidecar").read_text().strip() == "unset 42"


class TestPortoSidecarVolumes(PortoSidecarEnvironmentBase):
    USE_SLOT_USER_ID = False

    @authors("krasovav")
    def test_root_volume_preparation_errors_have_volume_ids(self):
        update_nodes_dynamic_config({
            "exec_node": {"slot_manager": {"volume_manager": {"throw_on_prepare_volume": True}}},
        })
        update_controller_agent_config(
            "max_job_aborts_until_operation_failure/root_volume_preparation_failed", 1,
        )
        op = vanilla(track=False, spec={
            "tasks": {
                "master": {
                    "job_count": 1,
                    "command": "true",
                    "volumes": {
                        name: {"layers": [{"path": ROOTFS_LAYER_PATH}]}
                        for name in ("main", "sidecar")
                    },
                    "job_volume_mounts": [{"volume_id": "main", "mount_path": "/"}],
                    "sidecars": {
                        "sidecar": {
                            "command": "true",
                            "sidecar_volume_mounts": [{"volume_id": "sidecar", "mount_path": "/"}],
                        },
                    },
                },
            },
        })
        with raises_yt_error("Operation failed due to excessive successive job aborts"):
            op.track()
        error = YtError.from_dict(get(op.get_path() + "/@result/error"))
        for volume_id in ("main", "sidecar"):
            assert error.find_matching_error(
                predicate=lambda inner: inner.attributes.get("volume_id") == volume_id,
            ), str(error)

    @authors("krasovav")
    @pytest.mark.parametrize("main_root_volume", [False, True])
    @pytest.mark.parametrize("limited", [False, True])
    def test_root_volumes(self, main_root_volume, limited):
        if not main_root_volume:
            remove_default_layer_path()

        volumes = {}
        sidecars = {}
        root_disk_space = 10 * 1024 * 1024 if limited else None
        for name in ("first", "second"):
            layer = io.BytesIO()
            with tarfile.open(fileobj=layer, mode="w") as archive:
                marker = tarfile.TarInfo("root_marker")
                marker.size = len(name)
                marker.mode = 0o644
                archive.addfile(marker, io.BytesIO(name.encode()))
            layer_path = "//tmp/" + name
            create("file", layer_path)
            write_file(layer_path, layer.getvalue())

            volumes[name] = _local_root_volume(
                root_disk_space,
                layer_paths=(layer_path, ROOTFS_LAYER_PATH),
            )
            sidecars[name] = {
                "command": " && ".join([
                    f'test "$(cat /root_marker)" = {name}',
                    'test "$PWD" = /slot/sandbox',
                    "test -d /slot/sandbox",
                    "test ! -e /user_job_only_bind",
                    "echo writable > /sidecar_file",
                    events_on_fs().notify_event_cmd(name + "_started"),
                    events_on_fs().wait_event_cmd("finish"),
                ]),
                "sidecar_volume_mounts": [{"volume_id": name, "mount_path": "/"}],
            }

        task = {
            "job_count": 1,
            "command": " && ".join([
                "test -d /user_job_only_bind" if main_root_volume else "test ! -e /user_job_only_bind",
                "test ! -e /root_marker",
                events_on_fs().wait_event_cmd("first_started"),
                events_on_fs().wait_event_cmd("second_started"),
                events_on_fs().notify_event_cmd("finish"),
            ]),
            "sidecars": sidecars,
            "volumes": volumes,
        }
        if main_root_volume:
            volumes["main"] = _local_root_volume(root_disk_space)
            task["job_volume_mounts"] = [{"volume_id": "main", "mount_path": "/"}]

        op = vanilla(track=False, spec={"tasks": {"master": task}})
        self.ensure_operation_finish(op)

    @authors("krasovav")
    @pytest.mark.timeout(180)
    def test_sorted_reducer_without_job_root_with_sidecar(self):
        remove_default_layer_path()
        create("table", "//tmp/in")
        create("table", "//tmp/out")
        write_table("//tmp/in", [{"key": "b"}, {"key": "a"}])

        map_reduce(
            in_="//tmp/in",
            out="//tmp/out",
            reduce_by="key",
            sort_by="key",
            reducer_command=" && ".join([
                "test ! -e /user_job_only_bind",
                events_on_fs().wait_event_cmd("sidecar_started"),
                "cat",
            ]),
            spec={
                "partition_count": 1,
                "max_failed_job_count": 1,
                "reducer": {
                    "format": "dsv",
                    "volumes": {"sidecar_root": _local_root_volume()},
                    "sidecars": {
                        "tools": {
                            "command": " && ".join([
                                'test "$PWD" = /slot/sandbox',
                                events_on_fs().notify_event_cmd("sidecar_started"),
                                "sleep 1000",
                            ]),
                            "sidecar_volume_mounts": [{"volume_id": "sidecar_root", "mount_path": "/"}],
                        },
                    },
                },
            },
        )
        assert read_table("//tmp/out") == [{"key": "a"}, {"key": "b"}]

    @authors("krasovav")
    @pytest.mark.parametrize("shared_root", [False, True])
    def test_root_volume_disk_reservation(self, shared_root: bool) -> None:
        """Check local disk reservations before and after controller revival."""
        volumes = {
            "job": _local_root_volume(32 * 1024 * 1024, inode_count=5000),
            "sidecar": _local_root_volume(48 * 1024 * 1024, inode_count=6000),
            "data": {
                "disk_request": {
                    "type": "local_disk", "disk_space": 16 * 1024 * 1024,
                    "inode_count": 8000,
                },
            },
            "tmpfs": {"disk_request": {"type": "tmpfs", "disk_space": 8 * 1024 * 1024}},
        }
        second_root_id = "sidecar" if shared_root else "second"
        if not shared_root:
            volumes[second_root_id] = _local_root_volume(64 * 1024 * 1024, inode_count=7000)
        local_requests = [
            volume["disk_request"] for volume in volumes.values()
            if volume["disk_request"]["type"] == "local_disk"
        ]
        expected_space = sum(request["disk_space"] for request in local_requests)

        op = vanilla(track=False, spec={
            "tasks": {
                "master": {
                    "job_count": 1,
                    "command": events_on_fs().breakpoint_cmd("reserved"),
                    "volumes": volumes,
                    "job_volume_mounts": [
                        {"volume_id": "job", "mount_path": "/"},
                        {"volume_id": "data", "mount_path": "/data"},
                        {"volume_id": "tmpfs", "mount_path": "/tmpfs"},
                    ],
                    "sidecars": {
                        name: {
                            "command": "sleep 1000",
                            "sidecar_volume_mounts": [{"volume_id": root_id, "mount_path": "/"}],
                        }
                        for name, root_id in (("first", "sidecar"), ("second", second_root_id))
                    },
                },
            },
        })
        job_id, = events_on_fs().wait_breakpoint("reserved")
        allocation_id = get_allocation_id_from_job_id(job_id)
        allocation_path = (
            op.get_job_node_orchid_path(job_id)
            + "/exec_node/job_controller/allocations/" + allocation_id
        )
        assert get(allocation_path + "/base_resource_usage/disk_space_request") == expected_space

        def check_scheduler_reservation() -> bool:
            quota = get(
                scheduler_orchid_operation_path(op.id) + "/disk_quota_usage", default={},
            )
            usage = sum(quota.get("disk_space_per_medium", {}).values())
            usage += quota.get("disk_space_without_medium") or 0
            return usage == expected_space

        wait(check_scheduler_reservation)
        op.wait_for_fresh_snapshot()
        with Restarter(self.Env, CONTROLLER_AGENTS_SERVICE):
            pass

        wait(lambda: op.get_state() == "running")
        wait(check_scheduler_reservation)
        assert list(op.get_running_jobs()) == [job_id]
        events_on_fs().release_breakpoint("reserved")
        self.ensure_operation_finish(op)

    @authors("krasovav")
    def test_sidecar_root_disk_quota_disabled(self) -> None:
        """Check that root quotas are disabled for both the job and the sidecar."""
        volumes = {
            name: _local_root_volume(8 * 1024 * 1024)
            for name in ("job", "sidecar")
        }
        op = vanilla(track=False, spec={
            "enable_root_volume_disk_quota": False,
            "tasks": {
                "master": {
                    "job_count": 1,
                    "command": " && ".join([
                        "dd if=/dev/zero of=/job_file bs=1M count=16",
                        events_on_fs().wait_event_cmd("sidecar_written"),
                        events_on_fs().notify_event_cmd("finish"),
                    ]),
                    "volumes": volumes,
                    "job_volume_mounts": [{"volume_id": "job", "mount_path": "/"}],
                    "sidecars": {
                        "sidecar": {
                            "command": " && ".join([
                                "dd if=/dev/zero of=/sidecar_file bs=1M count=16",
                                events_on_fs().notify_event_cmd("sidecar_written"),
                                events_on_fs().wait_event_cmd("finish"),
                            ]),
                            "sidecar_volume_mounts": [
                                {"volume_id": "sidecar", "mount_path": "/"},
                            ],
                        },
                    },
                },
            },
        })
        self.ensure_operation_finish(op)

    @authors("krasovav")
    @pytest.mark.parametrize("disable_rbind_root_volume", [False, True])
    def test_shared_volume(self, disable_rbind_root_volume):
        op = vanilla(
            track=True,
            spec={
                "enable_root_volume_disk_quota": disable_rbind_root_volume,
                "tasks": {
                    "master": {
                        "job_count": 1,
                        "command": " && ".join([
                            events_on_fs().wait_event_cmd("sidecar_wrote"),
                            'test "$(cat /sidecar_file)" = shared',
                            events_on_fs().notify_event_cmd("finish"),
                        ]),
                        "sidecars": {
                            "sidecar1": {
                                "command": " && ".join([
                                    "test -d /slot/private",
                                    'test -z "$(ls -A /slot/private)"',
                                    "! touch /slot/private/sidecar_file",
                                    "test -d /slot/empty",
                                    'test -z "$(ls -A /slot/empty)"',
                                    "! touch /slot/empty/sidecar_file",
                                    "echo shared > /sidecar_file",
                                    events_on_fs().notify_event_cmd("sidecar_wrote"),
                                    events_on_fs().wait_event_cmd("finish"),
                                ]),
                                "sidecar_volume_mounts": [
                                    {
                                        "volume_id": "shared_root",
                                        "mount_path": "/",
                                    }
                                ],
                            }
                        },
                        "volumes": {
                            "shared_root": {
                                "disk_request": {
                                    "type": "local_disk",
                                    "disk_space": 1024 * 1024 * 10,
                                }
                            }
                        },
                        "job_volume_mounts": [
                            {
                                "volume_id": "shared_root",
                                "mount_path": "/",
                            },
                        ],
                    },
                },
            },
        )
        wait(lambda: op.get_state() == "completed")

    @authors("krasovav")
    def test_external_sidecar_image_on_porto_is_retryable(self):
        image = "registry.invalid/image:tag"
        op = vanilla(track=False, spec={
            "max_failed_job_count": 2,
            "tasks": {
                "main": {
                    "job_count": 1,
                    "command": "true",
                    "docker_image": image,
                    "sidecars": {"sidecar": {"command": "true", "docker_image": image}},
                },
            },
        })
        with raises_yt_error(
            "External sidecar docker image is not supported",
            code=yt_error_codes.DockerImagePullingFailed,
        ):
            op.track()
        assert op.get_job_count("failed") == 2

    @authors("krasovav")
    @pytest.mark.parametrize("job_root", [None, "healthy_root", "root"], ids=["absent", "separate", "shared"])
    def test_sidecar_root_volume_without_layers(self, job_root):
        remove_default_layer_path()

        disk_space = 10 * 1024 * 1024
        task = {
            "job_count": 1,
            "command": "true",
            "sidecars": {
                "sidecar": {
                    "command": "true",
                    "sidecar_volume_mounts": [{"volume_id": "root", "mount_path": "/"}],
                },
                "healthy": {
                    "command": "true",
                    "sidecar_volume_mounts": [{"volume_id": "healthy_root", "mount_path": "/"}],
                },
            },
            "volumes": {
                "root": _local_root_volume(disk_space, layer_paths=()),
                "healthy_root": _local_root_volume(disk_space),
            },
        }
        if job_root is not None:
            task["job_volume_mounts"] = [{"volume_id": job_root, "mount_path": "/"}]

        op = vanilla(track=False, spec={"tasks": {"master": task}})
        with raises_yt_error(
            'Root volume "root" for sidecar "sidecar" must have at least one layer',
            code=yt_error_codes.UserJobWithoutLayers,
        ):
            op.track()
        assert op.get_job_count("failed") == 1

    @authors("krasovav")
    def test_sidecar_without_root_volume(self):
        with raises_yt_error("Options \"SidecarVolumeMounts\" must have root volume"):
            vanilla(
                track=True,
                spec={
                    "tasks": {
                        "master": {
                            "job_count": 1,
                            "command": "ls",
                            "sidecars": {
                                "sidecar1": {
                                    "command": "ls",
                                }
                            },
                        },
                    },
                },
            )

    @authors("krasovav")
    @pytest.mark.parametrize("job_limited", [None, False, True])
    @pytest.mark.parametrize("first_limited", [False, True])
    @pytest.mark.parametrize("second_limited", [False, True])
    def test_root_volume_disk_space_limits(self, job_limited, first_limited, second_limited):
        volumes = {
            "data": {
                "disk_request": {"type": "local_disk", "disk_space": 10 * 1024 * 1024},
            },
        }
        job_volume_mounts = [{"volume_id": "data", "mount_path": "/data"}]
        root_limits = {"first": first_limited, "second": second_limited}
        if job_limited is None:
            remove_default_layer_path()
        else:
            root_limits["job"] = job_limited
            job_volume_mounts.append({"volume_id": "job", "mount_path": "/"})
        for index, (name, limited) in enumerate(root_limits.items()):
            volumes[name] = _local_root_volume((10 + index) * 1024 * 1024 if limited else None)

        task = {
            "job_count": 1,
            "command": "true",
            "volumes": volumes,
            "job_volume_mounts": job_volume_mounts,
            "sidecars": {
                name: {
                    "command": "sleep 1000",
                    "sidecar_volume_mounts": [{"volume_id": name, "mount_path": "/"}],
                }
                for name in ("first", "second")
            },
        }
        op = vanilla(track=False, spec={"tasks": {"master": task}})
        if len(set(root_limits.values())) > 1:
            with raises_yt_error(
                "must either all have disk space limits or all be unlimited",
                code=yt_error_codes.InvalidRootVolumeConfiguration,
            ):
                op.track()
            assert op.get_job_count("failed") == 1
        elif job_limited is None:
            with raises_yt_error(
                "User job in Porto environment requires at least one root filesystem layer",
                code=yt_error_codes.UserJobWithoutLayers,
            ):
                op.track()
            assert op.get_job_count("failed") == 1
        else:
            op.track()

    @authors("krasovav")
    def test_sidecar_requested_volume_but_not_described(self):
        with raises_yt_error("Volume was requested but not described"):
            vanilla(
                track=True,
                spec={
                    "tasks": {
                        "master": {
                            "job_count": 1,
                            "command": "ls",
                            "sidecars": {
                                "sidecar1": {
                                    "command": "ls",
                                    "sidecar_volume_mounts": [
                                        {
                                            "volume_id": "sidecar_root",
                                            "mount_path": "/",
                                        },
                                        {
                                            "volume_id": "404",
                                            "mount_path": "/sandbox",
                                        }
                                    ],
                                }
                            },
                            "volumes": {
                                "sidecar_root": {
                                    "disk_request": {
                                        "type": "local_disk",
                                        "disk_space": 1024 * 1024 * 10,
                                    }
                                }
                            },
                        },
                    },
                },
            )

    @authors("krasovav")
    def test_shared_root_volume_as_non_root(self):
        with raises_yt_error("Root volume job_root cannot be shared as non-root volumes"):
            vanilla(
                track=True,
                spec={
                    "tasks": {
                        "master": {
                            "job_count": 1,
                            "command": "ls",
                            "sidecars": {
                                "sidecar1": {
                                    "command": "ls",
                                    "sidecar_volume_mounts": [
                                        {
                                            "volume_id": "sidecar_root",
                                            "mount_path": "/",
                                        },
                                        {
                                            "volume_id": "job_root",
                                            "mount_path": "/sandbox",
                                        }
                                    ],
                                }
                            },
                            "volumes": {
                                "sidecar_root": {
                                    "disk_request": {
                                        "type": "local_disk",
                                        "disk_space": 1024 * 1024 * 10,
                                    }
                                },
                                "job_root": {
                                    "disk_request": {
                                        "type": "local_disk",
                                        "disk_space": 1024 * 1024 * 10,
                                    }
                                }
                            },
                            "job_volume_mounts": [
                                {
                                    "volume_id": "job_root",
                                    "mount_path": "/",
                                },
                            ],
                        },
                    },
                },
            )

    @authors("krasovav")
    def test_sidecar_volume_mounts_contains_only_unique_mount_path(self):
        with raises_yt_error("Options \"sidecar_volume_mounts\" must contains only unique mount path"):
            vanilla(
                track=True,
                spec={
                    "tasks": {
                        "master": {
                            "job_count": 1,
                            "command": "ls",
                            "sidecars": {
                                "sidecar1": {
                                    "command": "ls",
                                    "sidecar_volume_mounts": [
                                        {
                                            "volume_id": "sidecar_root",
                                            "mount_path": "/",
                                        },
                                        {
                                            "volume_id": "first-non-root",
                                            "mount_path": "/sandbox",
                                        },
                                        {
                                            "volume_id": "second-non-root",
                                            "mount_path": "/sandbox",
                                        }
                                    ],
                                }
                            },
                            "volumes": {
                                "sidecar_root": {
                                    "disk_request": {
                                        "type": "local_disk",
                                        "disk_space": 1024 * 1024 * 10,
                                    }
                                },
                                "first-non-root": {
                                    "disk_request": {
                                        "type": "tmpfs",
                                        "disk_space": 1024 * 1024,
                                    },
                                },
                                "second-non-root": {
                                    "disk_request": {
                                        "type": "tmpfs",
                                        "disk_space": 1024 * 1024,
                                    },
                                },
                            },
                        },
                    },
                },
            )

    @authors("krasovav")
    def test_nested_volume_inside_shared_volume(self):
        with raises_yt_error("Shared volume shared_root cannot have nested volumes"):
            vanilla(
                track=True,
                spec={
                    "tasks": {
                        "master": {
                            "job_count": 1,
                            "command": "ls",
                            "sidecars": {
                                "sidecar1": {
                                    "command": "ls",
                                    "sidecar_volume_mounts": [
                                        {
                                            "volume_id": "shared_root",
                                            "mount_path": "/",
                                        },
                                        {
                                            "volume_id": "non-root",
                                            "mount_path": "/sandbox",
                                        }
                                    ],
                                }
                            },
                            "volumes": {
                                "shared_root": {
                                    "disk_request": {
                                        "type": "local_disk",
                                        "disk_space": 1024 * 1024 * 10,
                                    }
                                },
                                "non-root": {
                                    "disk_request": {
                                        "type": "tmpfs",
                                        "disk_space": 1024 * 1024,
                                    }
                                },
                            },
                            "job_volume_mounts": [
                                {
                                    "volume_id": "shared_root",
                                    "mount_path": "/",
                                },
                            ],
                        },
                    },
                },
            )


##################################################################

class TestPortoSidecarSharedVolumes(YTEnvSetup):
    ENABLE_MULTIDAEMON = False
    USE_PORTO = True

    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1

    DELTA_NODE_CONFIG = {
        "data_node": {
            "volume_manager": {
                "enable_disk_quota": False,
            },
        },
    }

    @authors("krasovav")
    @pytest.mark.parametrize("volume_type", ["local_disk", "tmpfs"])
    def test_shared_non_root_volume(self, volume_type):
        task = {
            "job_count": 1,
            "command": " && ".join([
                "echo job > /job_shared/from_job",
                events_on_fs().notify_event_cmd("job_wrote"),
                events_on_fs().wait_event_cmd("first_wrote"),
                events_on_fs().wait_event_cmd("second_wrote"),
                'test "$(cat /job_shared/from_first)" = first',
                'test "$(cat /job_shared/from_second)" = second',
                events_on_fs().notify_event_cmd("finish"),
            ]),
            "volumes": {
                "main_root": _local_root_volume(10 * 1024 * 1024),
                "shared": {
                    "disk_request": {"type": volume_type, "disk_space": 10 * 1024 * 1024},
                },
            },
            "job_volume_mounts": [
                {"volume_id": "main_root", "mount_path": "/"},
                {"volume_id": "shared", "mount_path": "/job_shared"},
            ],
            "sidecars": {},
        }
        for name in ("first", "second"):
            mount_path = "/" + name + "_shared"
            task["volumes"][name + "_root"] = _local_root_volume(10 * 1024 * 1024)
            task["sidecars"][name] = {
                "command": " && ".join([
                    "test -d " + mount_path,
                    events_on_fs().wait_event_cmd("job_wrote"),
                    f'test "$(cat {mount_path}/from_job)" = job',
                    f"echo {name} > {mount_path}/from_{name}",
                    events_on_fs().notify_event_cmd(name + "_wrote"),
                    events_on_fs().wait_event_cmd("finish"),
                ]),
                "sidecar_volume_mounts": [
                    {"volume_id": name + "_root", "mount_path": "/"},
                    {"volume_id": "shared", "mount_path": mount_path},
                ],
            }

        vanilla(spec={"tasks": {"master": task}})

    @authors("krasovav")
    @pytest.mark.parametrize("duplicate_job_mount", [False, True])
    def test_tmpfs_indices(self, duplicate_job_mount):
        task = {
            "job_count": 1,
            "job_time_limit": 30000,
            "volumes": {
                name: {"disk_request": {"type": "tmpfs", "disk_space": 1024 * 1024}}
                for name in ("z_job_first", "a_job_second", "sidecar_first", "sidecar_second")
            },
            "job_volume_mounts": [
                {"volume_id": "main_root", "mount_path": "/"},
                {"volume_id": "z_job_first", "mount_path": "/a"},
                {"volume_id": "a_job_second", "mount_path": "/b"},
            ],
            "sidecars": {},
        }
        job_commands = [
            "echo main > /a/from_main",
            "echo second > /b/from_main",
        ]
        if duplicate_job_mount:
            task["job_volume_mounts"].append({"volume_id": "z_job_first", "mount_path": "/aa"})
            job_commands.append('test "$(cat /aa/from_main)" = main')
        job_commands.extend([
            events_on_fs().notify_event_cmd("main_ready"),
            events_on_fs().wait_event_cmd("first_ready"),
            events_on_fs().wait_event_cmd("second_ready"),
            events_on_fs().breakpoint_cmd("tmpfs_indices"),
        ])
        task["command"] = " && ".join(job_commands)

        # Declare the sidecars in reverse order to check that indices follow their names.
        for name in ("main", "second", "first"):
            task["volumes"][name + "_root"] = _local_root_volume(10 * 1024 * 1024)
            if name == "main":
                continue

            mounts = [
                {"volume_id": name + "_root", "mount_path": "/"},
                {"volume_id": "z_job_first", "mount_path": "/shared"},
                {"volume_id": "sidecar_" + name, "mount_path": "/own"},
            ]
            commands = [
                events_on_fs().wait_event_cmd("main_ready"),
                'test "$(cat /shared/from_main)" = main',
                f"echo {name} > /own/marker",
            ]
            if name == "first":
                mounts.append({"volume_id": "sidecar_first", "mount_path": "/own_alias"})
                commands.append('test "$(cat /own_alias/marker)" = first')
            else:
                mounts.append({"volume_id": "sidecar_first", "mount_path": "/other"})
                commands.extend([
                    events_on_fs().wait_event_cmd("first_ready"),
                    'test "$(cat /other/marker)" = first',
                ])
            commands.extend([
                events_on_fs().notify_event_cmd(name + "_ready"),
                "exec sleep 1000",
            ])
            task["sidecars"][name] = {
                "command": " && ".join(commands),
                "restart_policy": "fail_on_error",
                "sidecar_volume_mounts": mounts,
            }

        op = vanilla(track=False, spec={"max_failed_job_count": 1, "tasks": {"main": task}})
        events_on_fs().wait_breakpoint("tmpfs_indices")
        volumes = get_operation(
            op.id,
            attributes=["full_spec"],
        )["full_spec"]["tasks"]["main"]["volumes"]
        indices = {
            name: volume["disk_request"]["tmpfs_index"]
            for name, volume in volumes.items()
            if volume["disk_request"]["type"] == "tmpfs"
        }
        assert indices == {
            "z_job_first": 0,
            "a_job_second": 1,
            "sidecar_first": 2,
            "sidecar_second": 3,
        }
        events_on_fs().release_breakpoint("tmpfs_indices")
        op.track()


##################################################################


class TestPortoSidecarWithNonRootVolumesDisabled(YTEnvSetup):
    ENABLE_MULTIDAEMON = False
    USE_PORTO = True

    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1

    DELTA_NODE_CONFIG = {
        "exec_node": {"slot_manager": {"enable_non_root_volumes": False}},
    }

    @authors("krasovav")
    @pytest.mark.parametrize("volume_type", ["local_disk", "tmpfs"])
    def test_non_root_volume_directories(self, volume_type):
        vanilla(spec={
            "max_failed_job_count": 1,
            "tasks": {
                "main": {
                    "job_count": 1,
                    "job_time_limit": 30000,
                    "command": " && ".join([
                        "test -d /job_data",
                        events_on_fs().wait_event_cmd("sidecar_ready"),
                    ]),
                    "volumes": {
                        "main": _local_root_volume(),
                        "sidecar": _local_root_volume(),
                        "data": {"disk_request": {"type": volume_type, "disk_space": 1024 * 1024}},
                    },
                    "job_volume_mounts": [
                        {"volume_id": "main", "mount_path": "/"},
                        {"volume_id": "data", "mount_path": "/job_data"},
                    ],
                    "sidecars": {
                        "sidecar": {
                            "command": " && ".join([
                                "test -d /sidecar_data/nested",
                                "echo sidecar > /sidecar_data/nested/marker",
                                events_on_fs().notify_event_cmd("sidecar_ready"),
                                "exec sleep 1000",
                            ]),
                            "restart_policy": "fail_on_error",
                            "sidecar_volume_mounts": [
                                {"volume_id": "sidecar", "mount_path": "/"},
                                {"volume_id": "data", "mount_path": "/sidecar_data/nested"},
                            ],
                        },
                    },
                },
            },
        })


##################################################################


class TestSimpleSidecar(YTEnvSetup):
    ENABLE_MULTIDAEMON = False
    JOB_ENVIRONMENT_TYPE = "simple"

    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1

    @authors("krasovav")
    @pytest.mark.parametrize("limited", [False, True])
    def test_unsupported_environment(self, limited: bool) -> None:
        """Check that Simple nodes reject sidecars without crashing."""
        layer = io.BytesIO()
        with tarfile.open(fileobj=layer, mode="w"):
            pass
        create("file", "//tmp/sidecar_layer", attributes={"replication_factor": 1})
        write_file("//tmp/sidecar_layer", layer.getvalue())
        volume = {"layers": [{"path": "//tmp/sidecar_layer"}]}
        if limited:
            volume["disk_request"] = {
                "type": "local_disk",
                "disk_space": 10 * 1024 * 1024,
            }

        op = vanilla(track=False, spec={
            "tasks": {
                "master": {
                    "job_count": 1,
                    "command": "true",
                    "volumes": {"sidecar_root": volume},
                    "sidecars": {
                        "sidecar": {
                            "command": "true",
                            "sidecar_volume_mounts": [
                                {"volume_id": "sidecar_root", "mount_path": "/"},
                            ],
                        },
                    },
                },
            },
        })
        with raises_yt_error("Sidecars are not supported in"):
            op.track()
        assert op.get_job_count("failed") == 1


##################################################################


class TestCriSidecar(SidecarVanillaBase):
    JOB_ENVIRONMENT_TYPE = "cri"

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "container_user_group_name": "docker",
                },
            },
        },
    }

    def get_docker_image(self):
        return self.Env.yt_config.default_docker_image


class TestSidecarRootDiskUsage(PortoQuotaEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1

    @authors("krasovav")
    @pytest.mark.parametrize("limited", [False, True])
    @pytest.mark.parametrize("job_root", [None, "job", "sidecar"], ids=["sidecar_only", "separate", "shared"])
    def test_sidecar_root_disk_usage(self, limited: bool, job_root: str | None) -> None:
        """Check that sidecar root writes are counted when roots are placed in the slot."""
        volumes = {"sidecar": _local_root_volume(64 * 1024 * 1024 if limited else None)}
        if job_root is None:
            remove_default_layer_path()
        elif job_root == "job":
            volumes["job"] = _local_root_volume(8 * 1024 * 1024 if limited else None)
        expected_limit = sum(
            volume["disk_request"]["disk_space"] for volume in volumes.values()
        ) if limited else None
        expected_usage = 16 * 1024 * 1024
        # Allow space for filesystem metadata and job service files.
        usage_tolerance = 8 * 1024 * 1024

        op = vanilla(track=False, spec={
            "enable_root_volume_disk_quota": True,
            "tasks": {
                "master": {
                    "job_count": 1,
                    "command": " && ".join([
                        events_on_fs().wait_event_cmd("sidecar_written"),
                        events_on_fs().breakpoint_cmd("sidecar_written"),
                        events_on_fs().notify_event_cmd("finish"),
                    ]),
                    "volumes": volumes,
                    "job_volume_mounts": [{"volume_id": job_root, "mount_path": "/"}] if job_root else [],
                    "sidecars": {
                        "sidecar": {
                            "command": " && ".join([
                                "dd if=/dev/zero of=/sidecar_file bs=1M count=16",
                                events_on_fs().notify_event_cmd("sidecar_written"),
                                events_on_fs().wait_event_cmd("finish"),
                            ]),
                            "sidecar_volume_mounts": [
                                {"volume_id": "sidecar", "mount_path": "/"},
                            ],
                        },
                    },
                },
            },
        })
        events_on_fs().wait_breakpoint("sidecar_written")

        def check_disk_statistics() -> bool:
            statistics = op.get_statistics()
            usage = extract_statistic_v2(
                statistics, key="user_job.disk.usage", job_state="running",
                job_type=None, summary_type="max",
            )
            limit = extract_statistic_v2(
                statistics, key="user_job.disk.limit", job_state="running",
                job_type=None, summary_type="max",
            )
            return (
                expected_usage <= (usage or 0) <= expected_usage + usage_tolerance
                and limit == expected_limit
            )

        wait(check_disk_statistics)
        events_on_fs().release_breakpoint("sidecar_written")
        SidecarVanillaEnvironmentBase.ensure_operation_finish(op)
