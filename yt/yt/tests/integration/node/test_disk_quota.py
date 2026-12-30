from yt_env_setup import YTEnvSetup, Restarter, CONTROLLER_AGENTS_SERVICE, ROOTFS_LAYER_PATH

from yt_commands import (
    authors, update_nodes_dynamic_config, wait, events_on_fs, create, ls, get, set, exists,
    create_domestic_medium, create_account, read_table,
    write_table, map,
    start_transaction, abort_transaction,
    create_account_resource_usage_lease, update_controller_agent_config,
    abort_job, run_test_vanilla, extract_statistic_v2 as extract_statistic,
    with_breakpoint, wait_breakpoint, release_breakpoint, wait_no_assert,
    raises_yt_error, write_file, print_debug,
    get_allocation_id_from_job_id,
)

from yt_porto_volume import PortoQuotaEnvSetup
from yt_scheduler_helpers import scheduler_orchid_operation_path

from yt.common import update

import pytest

import os
import time
import shutil

##################################################################


class TestDiskUsagePorto(PortoQuotaEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_MASTERS = 1
    NUM_NODES = 1
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "locations": [{"disk_quota": 1024 * 1024, "disk_usage_watermark": 0}],
                "disk_resources_update_period": 100,
            },
        },
        "job_resource_manager": {
            "resource_limits": {"user_slots": 3, "cpu": 3.0},
        }
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "min_required_disk_space": 0,
                    "waiting_jobs_timeout": 1000,
                },
            },
            "data_node": {
                "job_controller": {
                    "waiting_jobs_timeout": 1000,
                },
            },
        },
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_table_replication_factor": 1
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "safe_scheduler_online_time": 500,
        }
    }

    def run_test(self, fatty_options):
        first = run_test_vanilla(**fatty_options)

        events_on_fs().wait_event("file_written")

        # Exec node need some time to updated cached information about disk resources.
        time.sleep(1)

        check_operation_params = dict(
            command="true",
            spec={"max_failed_job_count": 1},
            task_patch={"disk_space_limit": 1024 * 1024 // 2},
        )

        op = run_test_vanilla(**check_operation_params)

        wait(lambda: exists(op.get_path() + "/controller_orchid/progress/jobs"))
        for type in ("running", "aborted", "failed"):
            assert op.get_job_count(type) == 0
        op.abort()

        events_on_fs().notify_event("finish_job")
        first.track()

        run_test_vanilla(track=True, **check_operation_params)

    @authors("astiunov")
    def test_lack_space_node(self):
        options = {
            "command": " ; ".join(
                [
                    "dd if=/dev/zero of=zeros.txt count=1500",
                    events_on_fs().notify_event_cmd("file_written"),
                    events_on_fs().wait_event_cmd("finish_job"),
                ]
            )
        }

        self.run_test(options)

    @authors("astiunov")
    def test_lack_space_node_with_quota(self):
        options = {
            "command": " ; ".join(
                [
                    "true",
                    events_on_fs().notify_event_cmd("file_written"),
                    events_on_fs().wait_event_cmd("finish_job"),
                ]
            ),
            "spec": {
                "max_failed_job_count": 1,
            },
            "task_patch": {
                "disk_space_limit": 1024 * 1024 * 2 // 3,
            },
        }

        self.run_test(options)

    @authors("ignat")
    def test_not_available_nodes(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"foo": "bar"}])

        op = map(
            track=False,
            command="cat",
            in_="//tmp/t1",
            out="//tmp/t2",
            spec={
                "mapper": {"disk_space_limit": 2 * 1024 * 1024},
                "max_failed_job_count": 1,
            },
        )
        op.ensure_running()

        wait(lambda: op.get_state() == "failed")

    @authors("ignat")
    def test_scheduled_after_wait(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        create("table", "//tmp/t3")
        write_table("//tmp/t1", [{"foo": "bar"}])

        op1 = map(
            track=False,
            command=with_breakpoint("BREAKPOINT"),
            in_="//tmp/t1",
            out="//tmp/t2",
            spec={
                "mapper": {"disk_space_limit": 2 * 1024 * 1024 // 3},
                "max_failed_job_count": 1,
            },
        )
        wait_breakpoint(op1)

        assert op1.get_job_count("running") == 1

        op2 = map(
            track=False,
            command="sleep 1000",
            in_="//tmp/t1",
            out="//tmp/t3",
            spec={
                "mapper": {"disk_space_limit": 2 * 1024 * 1024 // 3},
                "max_failed_job_count": 1,
            },
        )
        op2.ensure_running()

        time.sleep(2)

        for type in ("running", "aborted", "failed"):
            assert op2.get_job_count(type) == 0

        op1.abort()

        wait(lambda: op2.get_job_count("running") == 1)
        op2.abort()

    @authors("ignat")
    def test_statistics(self):
        op = run_test_vanilla(
            command=" ; ".join([
                events_on_fs().breakpoint_cmd("before_write"),
                "dd if=/dev/zero of=zeros.txt count=500 bs=1024",
                events_on_fs().breakpoint_cmd("file_written"),
                "rm zeros.txt",
                events_on_fs().breakpoint_cmd("file_removed"),
            ]),
            task_patch={"disk_space_limit": 1024 * 1024},
            spec={"max_failed_job_count": 1},
        )

        def get_disk_statistic(statistics, name):
            return extract_statistic(
                statistics,
                key="user_job.disk." + name,
                job_state="running",
                job_type=None,
                summary_type="max")

        def check_disk_statistics(usage, max_usage, limit):
            statistics = op.get_statistics()
            assert get_disk_statistic(statistics, "usage") == usage
            assert get_disk_statistic(statistics, "max_usage") == max_usage
            assert get_disk_statistic(statistics, "limit") == limit

        wait_breakpoint(op, "before_write")
        wait(lambda: get_disk_statistic(op.get_statistics(), "limit") == 1024 * 1024)
        # The root volume has its own disk usage. Measure the exact size added
        # by zeros.txt relative to the running job's baseline.
        initial_statistics = op.get_statistics()
        initial_usage = get_disk_statistic(initial_statistics, "usage")
        initial_max_usage = get_disk_statistic(initial_statistics, "max_usage")
        events_on_fs().release_breakpoint("before_write")

        written_usage = initial_usage + 500 * 1024
        max_usage = max(initial_max_usage, written_usage)
        wait_breakpoint(op, "file_written")
        wait_no_assert(lambda: check_disk_statistics(usage=written_usage, max_usage=max_usage, limit=1024 * 1024))

        events_on_fs().release_breakpoint("file_written")
        wait_breakpoint(op, "file_removed")

        wait_no_assert(lambda: check_disk_statistics(usage=initial_usage, max_usage=max_usage, limit=1024 * 1024))


##################################################################

class DiskMediumTestConfiguration(object):
    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_table_replication_factor": 1
        }
    }

    CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "safe_scheduler_online_time": 60000,
        },
        "cluster_connection": {
            "medium_directory_synchronizer": {
                "sync_period": 100,
            }
        },
    }

    SCHEDULER_CONFIG = {
        "cluster_connection": {
            "medium_directory_synchronizer": {
                "sync_period": 100,
            }
        },
    }


class TestDiskMediumPorto(PortoQuotaEnvSetup, DiskMediumTestConfiguration):
    NUM_SCHEDULERS = 1
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = DiskMediumTestConfiguration.DELTA_DYNAMIC_MASTER_CONFIG
    DELTA_SCHEDULER_CONFIG = DiskMediumTestConfiguration.SCHEDULER_CONFIG
    DELTA_CONTROLLER_AGENT_CONFIG = DiskMediumTestConfiguration.CONTROLLER_AGENT_CONFIG
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "disk_resources_update_period": 100,
            },
        },
        "data_node": {
            "volume_manager": {
                "enable_disk_quota": True
            }
        },
        "job_resource_manager": {
            "resource_limits": {"user_slots": 3, "cpu": 3.0},
        }
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "min_required_disk_space": 0,
                    "waiting_jobs_timeout": 1000,
                },
            },
            "data_node": {
                "job_controller": {
                    "waiting_jobs_timeout": 1000,
                },
            },
        },
    }

    USE_PORTO = True

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        for disk in (cls.fake_default_disk_path, cls.fake_ssd_disk_path):
            if os.path.exists(disk):
                shutil.rmtree(disk)
            os.makedirs(disk)

        config["exec_node"]["slot_manager"]["locations"] = [
            {
                "path": cls.fake_default_disk_path,
                "disk_quota": 10 * 1024 * 1024,
                "disk_usage_watermark": 0,
            },
            {
                "path": cls.fake_ssd_disk_path,
                "disk_quota": 2 * 1024 * 1024,
                "disk_usage_watermark": 0,
                "medium_name": "ssd",
            },
        ]

    @classmethod
    def on_masters_started(cls):
        create_domestic_medium("ssd")

    @authors("ignat")
    def test_ssd_request(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        op = map(
            command=with_breakpoint("cat; BREAKPOINT"),
            in_="//tmp/in",
            out="//tmp/out",
            track=False,
            spec={
                "mapper": {
                    "disk_request": {
                        "disk_space": 2 * 1024 * 1024,
                        "medium_name": "ssd",
                    },
                },
                "max_failed_job_count": 1,
            },
        )

        jobs = wait_breakpoint(op)
        assert len(jobs) == 1

        job_id = jobs[0]
        wait(lambda: "exec_attributes" in op.get_job_node_orchid(job_id), ignore_exceptions=True)
        assert op.get_job_node_orchid(job_id)["exec_attributes"]["medium_name"] == "ssd"

        release_breakpoint()
        op.track()
        assert read_table("//tmp/out") == [{"foo": "bar"}]

    @authors("ignat")
    def test_unfeasible_ssd_request(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        op = map(
            command="cat; echo $(pwd) >&2",
            in_="//tmp/in",
            out="//tmp/out",
            spec={
                "mapper": {
                    "disk_request": {
                        "disk_space": 3 * 1024 * 1024,
                        "medium_name": "ssd",
                    },
                },
                "max_failed_job_count": 1,
            },
            track=False,
        )

        wait(lambda: exists(op.get_path() + "/controller_orchid/progress/jobs"))
        for type in ("running", "aborted", "failed"):
            assert op.get_job_count(type) == 0
        op.abort()

    @authors("krasovav")
    @pytest.mark.parametrize("with_sidecar", [False, True])
    @pytest.mark.parametrize("job_medium, other_medium", [
        (None, "default"),
        ("default", None),
        (None, "ssd"),
        ("ssd", "default"),
    ])
    def test_different_volume_media(
        self, with_sidecar: bool, job_medium: str | None, other_medium: str | None,
    ) -> None:
        volumes = {}
        for name, medium in (("job", job_medium), ("other", other_medium)):
            request = {"type": "local_disk", "disk_space": 512 * 1024}
            if medium is not None:
                request["medium_name"] = medium
            volumes[name] = {"disk_request": request}
        volumes["job"]["layers"] = [{"path": ROOTFS_LAYER_PATH}]
        task = {
            "volumes": volumes,
            "job_volume_mounts": [{"volume_id": "job", "mount_path": "/"}],
        }
        if with_sidecar:
            volumes["other"]["layers"] = [{"path": ROOTFS_LAYER_PATH}]
            task["sidecars"] = {
                "sidecar": {
                    "command": "true",
                    "sidecar_volume_mounts": [{"volume_id": "other", "mount_path": "/"}],
                },
            }
        else:
            task["job_volume_mounts"].append({"volume_id": "other", "mount_path": "/data"})

        with raises_yt_error("Disk requests with two or more different medium are not currently supported"):
            run_test_vanilla(command="true", task_patch=task, track=True)

    @authors("krasovav")
    @pytest.mark.parametrize("medium", [None, "default", "ssd"])
    def test_same_root_volume_media(self, medium: str | None) -> None:
        """Allow roots with the same medium, including two unspecified media."""
        request = {"type": "local_disk", "disk_space": 512 * 1024}
        if medium is not None:
            request["medium_name"] = medium
        run_test_vanilla(
            command="true",
            track=True,
            task_patch={
                "volumes": {
                    name: {
                        "layers": [{"path": ROOTFS_LAYER_PATH}],
                        "disk_request": request,
                    }
                    for name in ("job", "sidecar")
                },
                "job_volume_mounts": [{"volume_id": "job", "mount_path": "/"}],
                "sidecars": {
                    "sidecar": {
                        "command": "true",
                        "sidecar_volume_mounts": [{"volume_id": "sidecar", "mount_path": "/"}],
                    },
                },
            },
        )

    @authors("krasovav")
    def test_unfeasible_root_volume_requests(self) -> None:
        """Check that scheduling uses the sum of job and sidecar root requests."""
        op = run_test_vanilla(
            command="true",
            task_patch={
                "volumes": {
                    name: {
                        "layers": [{"path": ROOTFS_LAYER_PATH}],
                        "disk_request": {
                            "type": "local_disk",
                            "disk_space": 1280 * 1024,
                            "medium_name": "ssd",
                        },
                    }
                    for name in ("job", "sidecar")
                },
                "job_volume_mounts": [{"volume_id": "job", "mount_path": "/"}],
                "sidecars": {
                    "sidecar": {
                        "command": "true",
                        "sidecar_volume_mounts": [{"volume_id": "sidecar", "mount_path": "/"}],
                    },
                },
            },
            spec={"sanity_check_delay": 60000},
        )
        wait(lambda: get(
            scheduler_orchid_operation_path(op.id)
            + "/min_needed_resources_unsatisfied_count/disk_quota",
            default=0,
        ) > 0)
        for state in ("running", "completed", "failed", "aborted"):
            assert op.get_job_count(state) == 0
        op.abort()

    @authors("krasovav")
    def test_unfeasible_volume_requests(self):
        op = run_test_vanilla(
            command="true",
            spec={"sanity_check_delay": 60000},
            task_patch={
                "volumes": {
                    name: {
                        "disk_request": {
                            "type": "local_disk",
                            "disk_space": 1280 * 1024,
                            "medium_name": "ssd",
                        },
                    }
                    for name in ("job", "data")
                },
                "job_volume_mounts": [
                    {"volume_id": "job", "mount_path": "/"},
                    {"volume_id": "data", "mount_path": "/data"},
                ],
            },
        )
        wait(lambda: get(
            scheduler_orchid_operation_path(op.id)
            + "/min_needed_resources_unsatisfied_count/disk_quota",
            default=0,
        ) > 0)
        for state in ("running", "completed", "failed", "aborted"):
            assert op.get_job_count(state) == 0
        op.abort()

    @authors("ignat")
    def test_unknown_medium(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        with raises_yt_error("Unknown medium .*"):
            map(
                command="cat; echo $(pwd) >&2",
                in_="//tmp/in",
                out="//tmp/out",
                spec={
                    "mapper": {
                        "disk_request": {
                            "disk_space": 1024 * 1024,
                            "medium_name": "unknown",
                        },
                    },
                    "max_failed_job_count": 1,
                },
            )

    @authors("ignat")
    @pytest.mark.parametrize("use_dynamic_config_resource_limits_overrides", [False, True])
    def test_multiple_feasible_disk_requests(self, use_dynamic_config_resource_limits_overrides):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1

        node = nodes[0]
        node_path = "//sys/cluster_nodes/{}".format(node)
        if use_dynamic_config_resource_limits_overrides:
            update_nodes_dynamic_config({"resource_limits": {"overrides": {"cpu": 0}}})
        else:
            set(f"{node_path}/@resource_limits_overrides/cpu", 0)
        wait(lambda: get("//sys/scheduler/orchid/scheduler/nodes/{}/resource_limits/cpu".format(node)) == 0.0)

        def start_op(index):
            output_table = "//tmp/out" + str(index)
            create("table", output_table)
            return map(
                command="cat; echo $(pwd) >&2",
                in_="//tmp/in",
                out=output_table,
                spec={
                    "mapper": {
                        "disk_request": {
                            "disk_space": 1 * 1024 * 1024,
                            "medium_name": "ssd",
                        },
                    },
                    "max_failed_job_count": 1,
                },
                track=False,
            )

        op1 = start_op(1)
        op2 = start_op(2)

        for op in (op1, op2):
            wait(lambda: exists(op.get_path() + "/controller_orchid/progress/jobs"))
            for type in ("running", "aborted", "failed"):
                assert op.get_job_count(type) == 0

        if use_dynamic_config_resource_limits_overrides:
            update_nodes_dynamic_config({"resource_limits": {"overrides": {"cpu": 3.0}}})
        else:
            set(f"{node_path}/@resource_limits_overrides/cpu", 3.0)

        op1.track()
        op2.track()

    @authors("ignat")
    @pytest.mark.parametrize("use_dynamic_config_resource_limits_overrides", [False, True])
    def test_multiple_unfeasible_disk_requests(self, use_dynamic_config_resource_limits_overrides):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1

        node = nodes[0]
        if use_dynamic_config_resource_limits_overrides:
            update_nodes_dynamic_config({"resource_limits": {"overrides": {"cpu": 0}}})
        else:
            set(f"//sys/cluster_nodes/{node}/@resource_limits_overrides/cpu", 0)
        wait(lambda: get(f"//sys/scheduler/orchid/scheduler/nodes/{node}/resource_limits/cpu") == 0.0)

        def start_op(index, medium_type, disk_space_gb):
            output_table = "//tmp/out" + str(index)
            create("table", output_table)
            return map(
                command="cat; echo $(pwd) >&2",
                in_="//tmp/in",
                out=output_table,
                spec={
                    "mapper": {
                        "disk_request": {
                            "disk_space": disk_space_gb * 1024 * 1024,
                            "medium_name": medium_type,
                        },
                    },
                    "max_failed_job_count": 1,
                    "sanity_check_delay": 60000,
                },
                track=False,
            )

        op1 = start_op(1, "ssd", 1)
        op2 = start_op(2, "ssd", 2)
        op3 = start_op(3, "ssd", 3)
        op4 = start_op(4, "default", 5)
        op5 = start_op(5, "default", 5)
        op6 = start_op(6, "default", 6)

        for op in (op1, op2, op3, op4, op5, op6):
            wait(lambda: exists(op.get_path() + "/controller_orchid/progress/jobs"))
            for type in ("running", "aborted", "failed"):
                assert op.get_job_count(type) == 0

        if use_dynamic_config_resource_limits_overrides:
            update_nodes_dynamic_config({"resource_limits": {"overrides" : {"cpu": 3.0}}})
        else:
            set(f"//sys/cluster_nodes/{node}/@resource_limits_overrides/cpu", 3.0)

        op1.track()
        op2.track()
        op4.track()
        op5.track()
        op6.track()

        assert op3.get_state() == "running"
        for type in ("running", "aborted", "failed"):
            assert op3.get_job_count(type) == 0


class TestDiskMediumRenamePorto(YTEnvSetup, DiskMediumTestConfiguration):
    NUM_SCHEDULERS = 1
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = DiskMediumTestConfiguration.DELTA_DYNAMIC_MASTER_CONFIG
    DELTA_SCHEDULER_CONFIG = DiskMediumTestConfiguration.SCHEDULER_CONFIG
    DELTA_CONTROLLER_AGENT_CONFIG = DiskMediumTestConfiguration.CONTROLLER_AGENT_CONFIG
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "disk_resources_update_period": 100,
            },
        },
        "data_node": {
            "volume_manager": {
                "enable_disk_quota": False
            }
        },
        "job_resource_manager": {
            "resource_limits": {"user_slots": 3, "cpu": 3.0},
        }
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "min_required_disk_space": 0,
                    "waiting_jobs_timeout": 1000,
                },
            },
            "data_node": {
                "job_controller": {
                    "waiting_jobs_timeout": 1000,
                },
            },
        },
    }

    USE_PORTO = True

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        for disk in (cls.fake_default_disk_path, cls.fake_ssd_disk_path):
            if os.path.exists(disk):
                shutil.rmtree(disk)
            os.makedirs(disk)

        config["exec_node"]["slot_manager"]["locations"] = [
            {
                "path": cls.fake_default_disk_path,
                "disk_quota": 10 * 1024 * 1024,
                "disk_usage_watermark": 0,
            },
            {
                "path": cls.fake_ssd_disk_path,
                "disk_quota": 2 * 1024 * 1024,
                "disk_usage_watermark": 0,
                "medium_name": "ssd",
            },
        ]

    @classmethod
    def on_masters_started(cls):
        create_domestic_medium("ssd")

    @authors("ignat")
    def test_media_rename(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1

        node = nodes[0]
        set("//sys/cluster_nodes/{0}/@resource_limits_overrides/cpu".format(node), 0)
        wait(lambda: get("//sys/scheduler/orchid/scheduler/nodes/{}/resource_limits/cpu".format(node)) == 0.0)

        def start_op(index, medium_type, track):
            output_table = "//tmp/out" + str(index)
            create("table", output_table)
            return map(
                command="cat; echo $(pwd) >&2",
                in_="//tmp/in",
                out=output_table,
                spec={
                    "mapper": {
                        "disk_request": {
                            "disk_space": 1024 * 1024,
                            "medium_name": medium_type,
                        },
                    },
                    "max_failed_job_count": 1,
                },
                track=track,
            )

        op = start_op(1, "ssd", track=False)
        op.ensure_running()

        set("//sys/media/ssd/@name", "ssd_renamed")

        wait(lambda: "ssd_renamed" in ls("//sys/scheduler/orchid/scheduler/cluster/medium_directory"))

        controller_agents = ls("//sys/controller_agents/instances")
        assert len(controller_agents) == 1
        controller_agent = controller_agents[0]
        wait(
            lambda: "ssd_renamed"
            in ls(
                "//sys/controller_agents/instances/{}/orchid/controller_agent/medium_directory".format(controller_agent)
            )
        )

        with raises_yt_error("Unknown medium .*"):
            start_op(2, "ssd", track=True)

        set("//sys/cluster_nodes/{0}/@resource_limits_overrides/cpu".format(node), 3.0)
        op.track()

        start_op(3, "ssd_renamed", track=True)


class TestDefaultDiskMediumPorto(YTEnvSetup, DiskMediumTestConfiguration):
    NUM_SCHEDULERS = 1
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = DiskMediumTestConfiguration.DELTA_DYNAMIC_MASTER_CONFIG
    DELTA_SCHEDULER_CONFIG = DiskMediumTestConfiguration.SCHEDULER_CONFIG
    DELTA_CONTROLLER_AGENT_CONFIG = DiskMediumTestConfiguration.CONTROLLER_AGENT_CONFIG
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "disk_resources_update_period": 100,
            },
        },
        "data_node": {
            "volume_manager": {
                "enable_disk_quota": False
            }
        },
        "job_resource_manager": {
            "resource_limits": {"user_slots": 1, "cpu": 1.0}
        }
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "min_required_disk_space": 0,
                },
            },
        },
    }

    USE_PORTO = True

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        for disk in (cls.fake_default_disk_path, cls.fake_ssd_disk_path):
            if os.path.exists(disk):
                shutil.rmtree(disk)
            os.makedirs(disk)

        config["exec_node"]["slot_manager"]["locations"] = [
            {
                "path": cls.fake_ssd_disk_path,
                "disk_quota": 2 * 1024 * 1024,
                "disk_usage_watermark": 0,
                "medium_name": "ssd",
            }
        ]
        config["exec_node"]["slot_manager"]["default_medium_name"] = "hdd"

    @classmethod
    def on_masters_started(cls):
        create_domestic_medium("hdd")
        create_domestic_medium("ssd")

    @authors("ignat")
    def test_default_medium_on_node(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        def start_op(medium_type, track):
            disk_request = {"disk_space": 1024 * 1024}
            if medium_type is not None:
                disk_request["medium_name"] = medium_type

            return map(
                command="cat; echo $(pwd) >&2",
                in_="//tmp/in",
                out="//tmp/out",
                spec={
                    "mapper": {
                        "disk_request": disk_request
                    },
                    "max_failed_job_count": 1,
                },
                track=track,
            )

        # Node has disk with SSD.
        start_op("ssd", track=True)

        # Node has no disks with SSD.
        op = start_op("hdd", track=False)
        op.wait_for_state("running")
        time.sleep(5)
        assert op.get_state() == "running"
        assert op.get_job_count("running") == 0
        assert op.get_job_count("aborted") == 0
        op.abort()

        # Default medium is also HDD.
        op = start_op(None, track=False)
        op.wait_for_state("running")
        time.sleep(5)
        assert op.get_state() == "running"
        assert op.get_job_count("running") == 0
        assert op.get_job_count("aborted") == 0
        op.abort()


class TestDefaultDiskMediumWithUnspecifiedMediumPorto(YTEnvSetup, DiskMediumTestConfiguration):
    NUM_SCHEDULERS = 1
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = DiskMediumTestConfiguration.DELTA_DYNAMIC_MASTER_CONFIG
    DELTA_SCHEDULER_CONFIG = DiskMediumTestConfiguration.SCHEDULER_CONFIG
    DELTA_CONTROLLER_AGENT_CONFIG = DiskMediumTestConfiguration.CONTROLLER_AGENT_CONFIG
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "disk_resources_update_period": 100,
            },
        },
        "data_node": {
            "volume_manager": {
                "enable_disk_quota": False
            }
        },
        "job_resource_manager": {
            "resource_limits": {"user_slots": 3, "cpu": 3.0}
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "min_required_disk_space": 0,
                },
            },
        },
    }

    USE_PORTO = True

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        for disk in (cls.fake_default_disk_path, cls.fake_ssd_disk_path):
            if os.path.exists(disk):
                shutil.rmtree(disk)
            os.makedirs(disk)

        config["exec_node"]["slot_manager"]["locations"] = [
            {
                "path": cls.fake_ssd_disk_path,
                "disk_quota": 2 * 1024 * 1024,
                "disk_usage_watermark": 0,
                "medium_name": "ssd",
            }
        ]
        config["exec_node"]["slot_manager"]["default_medium_name"] = "ssd"

    @classmethod
    def on_masters_started(cls):
        create_domestic_medium("hdd")
        create_domestic_medium("ssd")

    @authors("ignat")
    def test_default_medium_on_node(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        def start_op(medium_type, track):
            disk_request = {"disk_space": 1024 * 1024}
            if medium_type is not None:
                disk_request["medium_name"] = medium_type

            return map(
                command="cat; echo $(pwd) >&2",
                in_="//tmp/in",
                out="//tmp/out",
                spec={
                    "mapper": {
                        "disk_request": disk_request
                    },
                    "max_failed_job_count": 1,
                },
                track=track,
            )

        # Default medium is also SSD.
        start_op(None, track=True)

        # Node has disk with SSD.
        start_op("ssd", track=True)

    @authors("ignat")
    def test_unspecified_disk_request(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        map(command="cat",
            in_="//tmp/in",
            out="//tmp/out",
            spec={"max_failed_job_count": 1})

    @authors("ignat")
    def test_multiple_operations(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out1")
        create("table", "//tmp/out2")
        create("table", "//tmp/out3")

        def start_op(medium_type, index, track):
            disk_request = {"disk_space": 768 * 1024}
            if medium_type is not None:
                disk_request["medium_name"] = medium_type

            return map(
                command="sleep 1000; echo $(pwd) >&2",
                in_="//tmp/in",
                out="//tmp/out" + str(index),
                spec={
                    "mapper": {
                        "disk_request": disk_request
                    },
                    "max_failed_job_count": 1,
                },
                track=track,
            )

        op1 = start_op(None, 1, track=False)
        op2 = start_op(None, 2, track=False)
        op3 = start_op(None, 3, track=False)

        def check(op1, op2, op3):
            job_count1 = op1.get_job_count("running")
            job_count2 = op2.get_job_count("running")
            job_count3 = op3.get_job_count("running")
            print_debug("job_count1: {} job_count2: {} job_count3: {}".format(job_count1, job_count2, job_count3))

            return job_count1 + job_count2 + job_count3 == 2

        wait(lambda: check(op1, op2, op3))

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        node_orchid_jobs_path = "//sys/cluster_nodes/{}/orchid/exec_node/job_controller/active_jobs".format(nodes[0])

        wait(lambda: len(ls(node_orchid_jobs_path)) == 2)

        aborted1 = op1.get_job_count("aborted")
        aborted2 = op2.get_job_count("aborted")
        aborted3 = op3.get_job_count("aborted")

        time.sleep(2)

        # Check that no new aborted jobs after 2 seconds.
        assert aborted1 == op1.get_job_count("aborted")
        assert aborted2 == op2.get_job_count("aborted")
        assert aborted3 == op3.get_job_count("aborted")


class TestDefaultDiskMediumWithUnspecifiedMediumAndMultipleSlotsPorto(YTEnvSetup, DiskMediumTestConfiguration):
    NUM_SCHEDULERS = 1
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = DiskMediumTestConfiguration.DELTA_DYNAMIC_MASTER_CONFIG
    DELTA_SCHEDULER_CONFIG = DiskMediumTestConfiguration.SCHEDULER_CONFIG
    DELTA_CONTROLLER_AGENT_CONFIG = DiskMediumTestConfiguration.CONTROLLER_AGENT_CONFIG
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "disk_resources_update_period": 100,
            },
        },
        "data_node": {
            "volume_manager": {
                "enable_disk_quota": False
            }
        },
        "job_resource_manager": {
            "resource_limits": {"user_slots": 1, "cpu": 1.0}
        }
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "min_required_disk_space": 0,
                },
            },
        },
    }

    USE_PORTO = True

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        for disk in (cls.fake_default_disk_path, cls.fake_ssd_disk_path):
            if os.path.exists(disk):
                shutil.rmtree(disk)
            os.makedirs(disk)

        config["exec_node"]["slot_manager"]["locations"] = [
            {
                "path": cls.fake_default_disk_path,
                "disk_quota": 2 * 1024 * 1024,
                "disk_usage_watermark": 0,
                "medium_name": "hdd",
            },
            {
                "path": cls.fake_ssd_disk_path,
                "disk_quota": 2 * 1024 * 1024,
                "disk_usage_watermark": 0,
                "medium_name": "ssd",
            },
        ]
        config["exec_node"]["slot_manager"]["default_medium_name"] = "ssd"

    @classmethod
    def on_masters_started(cls):
        create_domestic_medium("hdd")
        create_domestic_medium("ssd")

    @authors("ignat")
    def test_slot_index(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        def start_op(medium_type, track):
            disk_request = {"disk_space": 1024 * 1024}
            if medium_type is not None:
                disk_request["medium_name"] = medium_type

            return map(
                command="cat; echo $(pwd) >&2; sleep 100",
                in_="//tmp/in",
                out="//tmp/out",
                spec={
                    "mapper": {
                        "disk_request": disk_request
                    },
                    "max_failed_job_count": 1,
                },
                track=track,
            )

        op = start_op(None, track=False)
        wait(lambda: op.get_running_jobs())

        nodes = ls("//sys/cluster_nodes")
        jobs = list(op.get_running_jobs().keys())
        assert len(nodes) == 1
        assert len(jobs) == 1

        node_orchid_job_path = "//sys/cluster_nodes/{}/orchid/exec_node/job_controller/active_jobs/{}"\
                               .format(nodes[0], jobs[0])
        wait(lambda: exists(node_orchid_job_path))
        wait(lambda: get(node_orchid_job_path + "/exec_attributes/medium_name") == "ssd")


class TestDiskMediumAccounting(PortoQuotaEnvSetup, DiskMediumTestConfiguration):
    NUM_SCHEDULERS = 1
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = DiskMediumTestConfiguration.DELTA_DYNAMIC_MASTER_CONFIG

    # COMPAT(kivedernikov)
    DELTA_MASTER_CONFIG = DELTA_DYNAMIC_MASTER_CONFIG

    DELTA_SCHEDULER_CONFIG = DiskMediumTestConfiguration.SCHEDULER_CONFIG
    DELTA_CONTROLLER_AGENT_CONFIG = update(
        DiskMediumTestConfiguration.CONTROLLER_AGENT_CONFIG,
        {
            "controller_agent": {
                "obligatory_account_mediums": ["ssd"],
                "snapshot_period": 500,
                "snapshot_writer": {
                    "upload_replication_factor": 1,
                    "min_upload_replication_factor": 1,
                }
            },
        })
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "disk_resources_update_period": 100,
            },
        },
        "data_node": {
            "volume_manager": {
                "enable_disk_quota": True
            }
        },
        "job_resource_manager": {
            "resource_limits": {"user_slots": 2, "cpu": 2.0}
        }
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "min_required_disk_space": 0,
                },
            },
        },
    }

    USE_PORTO = True

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        for disk in (cls.fake_default_disk_path, cls.fake_ssd_disk_path):
            if os.path.exists(disk):
                shutil.rmtree(disk)
            os.makedirs(disk)

        config["exec_node"]["slot_manager"]["locations"] = [
            {
                "path": cls.fake_default_disk_path,
                "disk_quota": 2 * 1024 * 1024,
                "disk_usage_watermark": 0,
                "medium_name": "hdd",
            },
            {
                "path": cls.fake_ssd_disk_path,
                "disk_quota": 2 * 1024 * 1024,
                "disk_usage_watermark": 0,
                "medium_name": "ssd",
            },
        ]
        config["exec_node"]["slot_manager"]["default_medium_name"] = "ssd"

    @classmethod
    def on_masters_started(cls):
        create_domestic_medium("hdd")
        create_domestic_medium("ssd")

    @authors("ignat")
    def test_accounting(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        create_account("my_account")
        set("//sys/accounts/my_account/@resource_limits/disk_space_per_medium/ssd", 1024 * 1024)

        def start_op(medium_type, account, disk_space, track, sleep_seconds=100):
            disk_request = {"disk_space": disk_space}
            if medium_type is not None:
                disk_request["medium_name"] = medium_type
                if account is not None:
                    disk_request["account"] = account

            return map(
                command="cat; echo $(pwd) >&2; sleep {}".format(sleep_seconds),
                in_="//tmp/in",
                out="//tmp/out",
                spec={
                    "mapper": {
                        "disk_request": disk_request
                    },
                    "max_failed_job_count": 1,
                },
                track=track,
            )

        # Check that account is obligatory for ssd medium
        with raises_yt_error("Account must be specified for disk request with given medium"):
            start_op("ssd", None, 1024 * 1024, track=True)

        start_op("ssd", "my_account", 1024 * 1024, track=True, sleep_seconds=1)

        # Artificially take some space from account.
        tx = start_transaction(timeout=60000)
        lease_id = create_account_resource_usage_lease(account="my_account", transaction_id=tx)
        set("#{}/@resource_usage".format(lease_id), {"disk_space_per_medium": {"ssd": 1024}})

        # Check that operation failed due to lack of space.
        with raises_yt_error("Account .* is over disk space limit in medium .*"):
            start_op("ssd", "my_account", 1024 * 1024, track=True)

        abort_transaction(tx)

        op = start_op("ssd", "my_account", 768 * 1024, track=False)
        wait(lambda: op.get_running_jobs())

        # Check that second operation failed due to lack of space.
        with raises_yt_error("Cannot take .* lock for node .* since .* lock is taken by concurrent transaction .*"):
            start_op("ssd", "my_account", 768 * 1024, track=True)

    @authors("krasovav")
    @pytest.mark.parametrize("root_type", ["local_disk", "nbd"])
    def test_multiple_volume_accounts_are_rejected(self, root_type):
        for account in ("first", "second"):
            create_account(account)

        volumes = {
            name: {
                "disk_request": {
                    "type": root_type if name == "job" else "local_disk",
                    "disk_space": 512 * 1024,
                    "medium_name": "hdd",
                    "account": account,
                },
            }
            for name, account in (("job", "first"), ("data", "second"))
        }
        volumes["job"]["layers"] = [{"path": ROOTFS_LAYER_PATH}]
        if root_type == "nbd":
            volumes["job"]["disk_request"]["disk_space"] = 64 * 1024 * 1024
        with raises_yt_error("Disk requests with two or more different accounts are not currently supported"):
            run_test_vanilla(
                command="true",
                track=True,
                task_patch={
                    "volumes": volumes,
                    "job_volume_mounts": [
                        {"volume_id": "job", "mount_path": "/"},
                        {"volume_id": "data", "mount_path": "/data"},
                    ],
                },
            )

    @authors("krasovav")
    @pytest.mark.parametrize("accounts", [
        ("first", "first", "first"),
        ("first", None, "first"),
        (None, "first", None),
        (None, None, None),
    ], ids=["same_account", "mixed", "accounted_data_only", "no_accounts"])
    def test_multiple_volume_accounting(self, accounts):
        update_controller_agent_config("update_account_resource_usage_leases_period", 100)
        # Accounts are optional for hdd in this test configuration.
        create_account("first")
        set("//sys/accounts/first/@resource_limits/disk_space_per_medium/hdd", 2 * 1024 * 1024)

        # The smallest request is for the root overlay, including the sandbox
        # and both mount points. Keep all three requests below the 2 MiB limit in total.
        volumes = {
            name: {
                "disk_request": {
                    "type": "local_disk",
                    "disk_space": index * 256 * 1024,
                    "inode_count": index * 128,
                    "medium_name": "hdd",
                    "account": account,
                },
            }
            for index, (name, account) in enumerate(zip(("job", "first_data", "second_data"), accounts), start=1)
        }
        volumes["job"]["layers"] = [{"path": ROOTFS_LAYER_PATH}]
        expected_space = sum(volume["disk_request"]["disk_space"] for volume in volumes.values())
        expected_account_space = sum(
            volume["disk_request"]["disk_space"] for volume in volumes.values()
            if volume["disk_request"]["account"] is not None
        )

        op = run_test_vanilla(
            command=with_breakpoint("BREAKPOINT"),
            spec={"max_failed_job_count": 1},
            task_patch={
                "volumes": volumes,
                "job_volume_mounts": [
                    {"volume_id": name, "mount_path": "/" if name == "job" else f"/{name}"}
                    for name in volumes
                ],
            },
        )
        job, = wait_breakpoint(op)
        allocation_path = (
            op.get_job_node_orchid_path(job)
            + "/exec_node/job_controller/allocations/" + get_allocation_id_from_job_id(job)
        )
        resources = get(allocation_path + "/base_resource_usage")
        assert resources["disk_space_request"] == expected_space

        def check_usage(job_count: int) -> None:
            usage = get("//sys/accounts/first/@resource_usage/disk_space_per_medium/hdd")
            assert usage == expected_account_space * job_count

            quota = get(scheduler_orchid_operation_path(op.id) + "/disk_quota_usage", default={})
            disk_usage = sum(quota.get("disk_space_per_medium", {}).values())
            disk_usage += quota.get("disk_space_without_medium") or 0
            assert disk_usage == expected_space * job_count

        wait_no_assert(lambda: check_usage(1))
        op.wait_for_fresh_snapshot()
        with Restarter(self.Env, CONTROLLER_AGENTS_SERVICE):
            pass
        wait(lambda: op.get_state() == "running")
        wait(lambda: list(op.get_running_jobs()) == [job])
        wait_no_assert(lambda: check_usage(1))

        release_breakpoint()
        op.track()
        wait_no_assert(lambda: check_usage(0))

    @authors("ignat")
    @pytest.mark.timeout(150)
    def test_disabled_accounting(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        create_account("my_account")
        set("//sys/accounts/my_account/@resource_limits/disk_space_per_medium/ssd", 1024 * 1024)

        update_controller_agent_config("enable_master_resource_usage_accounting", False)

        def start_op(medium_type, account, disk_space, track, sleep_seconds=100):
            disk_request = {"disk_space": disk_space}
            if medium_type is not None:
                disk_request["medium_name"] = medium_type
                if account is not None:
                    disk_request["account"] = account

            return map(
                command="cat; echo $(pwd) >&2; sleep {}".format(sleep_seconds),
                in_="//tmp/in",
                out="//tmp/out",
                spec={
                    "mapper": {
                        "disk_request": disk_request
                    },
                    "max_failed_job_count": 1,
                },
                track=track,
            )

        # Check that account is obligatory for ssd medium
        with raises_yt_error("Account must be specified for disk request with given medium"):
            start_op("ssd", None, 1024 * 1024, track=True)

        start_op("ssd", "my_account", 1024 * 1024, track=True, sleep_seconds=1)

        # Artificially take some space from account.
        tx = start_transaction(timeout=60000)
        lease_id = create_account_resource_usage_lease(account="my_account", transaction_id=tx)
        set("#{}/@resource_usage".format(lease_id), {"disk_space_per_medium": {"ssd": 1024}})

        # Check that operation is successful since accounting is disabled.
        start_op("ssd", "my_account", 1024 * 1024, track=True)

    @authors("ignat")
    def test_enable_accounting_after_revive(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        create_account("my_account")
        set("//sys/accounts/my_account/@resource_limits/disk_space_per_medium/ssd", 1024 * 1024)

        update_controller_agent_config("enable_master_resource_usage_accounting", False)

        def start_op(medium_type, account, disk_space, track, sleep_seconds=100):
            disk_request = {"disk_space": disk_space}
            if medium_type is not None:
                disk_request["medium_name"] = medium_type
                if account is not None:
                    disk_request["account"] = account

            return map(
                command="cat; echo $(pwd) >&2; sleep {}".format(sleep_seconds),
                in_="//tmp/in",
                out="//tmp/out",
                spec={
                    "mapper": {
                        "disk_request": disk_request
                    },
                    "max_failed_job_count": 1,
                },
                track=track,
            )

        op = start_op("ssd", "my_account", 1024 * 1024, track=False)

        time.sleep(1)
        assert get("//sys/accounts/my_account/@resource_usage/disk_space_per_medium/ssd") == 0

        op.wait_for_fresh_snapshot()
        with Restarter(self.Env, CONTROLLER_AGENTS_SERVICE):
            update_controller_agent_config("enable_master_resource_usage_accounting", True, wait_for_orchid=False)

        wait(lambda: op.get_state() == "running")

        time.sleep(1)
        assert get("//sys/accounts/my_account/@resource_usage/disk_space_per_medium/ssd") == 0

    @authors("ignat")
    def test_revive(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])
        create("table", "//tmp/out")

        create_account("my_account")
        set("//sys/accounts/my_account/@resource_limits/disk_space_per_medium/ssd", 1024 * 1024)

        def start_op(medium_type, account, disk_space, track, sleep_seconds=100):
            disk_request = {"disk_space": disk_space}
            if medium_type is not None:
                disk_request["medium_name"] = medium_type
                if account is not None:
                    disk_request["account"] = account

            return map(
                command="cat; echo $(pwd) >&2; sleep {}".format(sleep_seconds),
                in_="//tmp/in",
                out="//tmp/out",
                spec={
                    "mapper": {
                        "disk_request": disk_request
                    },
                    "max_failed_job_count": 1,
                },
                track=track,
            )

        op = start_op("ssd", "my_account", 1024 * 1024, track=False)

        wait(lambda: get("//sys/accounts/my_account/@resource_usage/disk_space_per_medium/ssd") == 1024 * 1024)

        op.wait_for_fresh_snapshot()
        with Restarter(self.Env, CONTROLLER_AGENTS_SERVICE):
            pass

        wait(lambda: op.get_state() == "running")

        assert get("//sys/accounts/my_account/@resource_usage/disk_space_per_medium/ssd") == 1024 * 1024

    @authors("ignat")
    def test_revive_with_job_restart(self):
        create_account("my_account")
        set("//sys/accounts/my_account/@resource_limits/disk_space_per_medium/ssd", 1024 * 1024)

        def start_op(medium_type, account, disk_space, track, sleep_seconds=100):
            disk_request = {"disk_space": disk_space}
            if medium_type is not None:
                disk_request["medium_name"] = medium_type
                if account is not None:
                    disk_request["account"] = account

            return run_test_vanilla(
                command="sleep {}".format(sleep_seconds),
                task_patch={"disk_request": disk_request},
                spec={"max_failed_job_count": 1},
                track=track,
            )

        op = start_op("ssd", "my_account", 1024 * 1024, track=False)

        wait(lambda: get("//sys/accounts/my_account/@resource_usage/disk_space_per_medium/ssd") == 1024 * 1024)

        assert op.get_job_count("running") == 1
        op.wait_for_fresh_snapshot()
        with Restarter(self.Env, CONTROLLER_AGENTS_SERVICE):
            pass

        wait(lambda: op.get_state() == "running")
        wait(lambda: op.get_job_count("running") == 1)

        jobs = list(op.get_running_jobs())
        assert len(jobs) == 1

        abort_job(jobs[0])
        wait(lambda: op.get_job_count("aborted") == 1)
        wait(lambda: op.get_job_count("running") == 1)

        wait(lambda: get("//sys/accounts/my_account/@resource_usage/disk_space_per_medium/ssd") == 1024 * 1024)

    @authors("ignat")
    def test_multiple_jobs(self):
        update_controller_agent_config("max_retained_jobs_per_operation", 2)

        create_account("my_account")
        set("//sys/accounts/my_account/@resource_limits/disk_space_per_medium/ssd", 1024 * 1024)

        disk_request = {"disk_space": 512 * 1024, "medium_name": "ssd", "account": "my_account"}
        op = run_test_vanilla("echo $JOB_INDEX >&2", job_count=5, spec={"max_stderr_count": 1}, task_patch={"disk_request": disk_request})
        op.track()

        assert get("//sys/accounts/my_account/@resource_usage/disk_space_per_medium/ssd") == 0


class TestRootVolumeDiskQuota(PortoQuotaEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_file_replication_factor": 1,
            "default_table_replication_factor": 1,
        },
    }

    DELTA_NODE_CONFIG = {
        "data_node": {
            "volume_manager": {
                "enable_disk_quota": True,
            },
        },
        "exec_node": {
            "slot_manager": {
                "do_not_set_user_id": True,
                "job_environment": {
                    "type": "porto",
                    "use_exec_from_layer": True,
                },
            },
        },
    }

    def setup_method(self, method):
        super().setup_method(method)
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", {"foo": "bar"})
        create("table", "//tmp/t_out")

    @authors("artemagafonov")
    @pytest.mark.parametrize("command, expected_error", [
        (b"fallocate -l 512K file && echo '{Hello=World}'", None),
        (b"fallocate -l 2M file", "Disk quota exceeded"),
        (b"fallocate -l 2M tmpfs/file", "No space left on device"),
    ], ids=["within_quota", "over_quota", "tmpfs_full"])
    def test_root_volume_disk_quota(self, command, expected_error):
        create("file", "//tmp/mapper.sh", attributes={"executable": True})
        write_file("//tmp/mapper.sh", command)

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="./mapper.sh",
            file="//tmp/mapper.sh",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "disk_space_limit": 1024 * 1024,
                    "tmpfs_path": "tmpfs",
                    "tmpfs_size": 1024 * 1024,
                },
            },
            track=False,
        )

        if expected_error is None:
            op.track()
            assert read_table("//tmp/t_out") == [{"Hello": "World"}]
        else:
            with raises_yt_error(expected_error):
                op.track()

    @authors("krasovav")
    def test_insufficient_rootfs_for_files(self):
        """Exceeding the root quota while copying an artifact must leave the slot location enabled."""
        file_size = 20 * 1024**2
        create("file", "//tmp/large_file")
        write_file("//tmp/large_file", b"A" * file_size)

        with raises_yt_error('Failed to build file "large_file" in sandbox "user": disk space limit is too small'):
            map(
                command="cat",
                in_="//tmp/t_in",
                out="//tmp/t_out",
                spec={
                    "mapper": {
                        "copy_files": True,
                        "volumes": {
                            "root": {
                                "layers": [{"path": ROOTFS_LAYER_PATH}],
                                "disk_request": {"type": "local_disk", "disk_space": file_size // 2},
                            },
                        },
                        "job_volume_mounts": [{"volume_id": "root", "mount_path": "/"}],
                        "file_paths": ["//tmp/large_file"],
                    },
                    "max_failed_job_count": 1,
                },
            )

        node, = ls("//sys/cluster_nodes")
        locations = get(f"//sys/cluster_nodes/{node}/orchid/exec_node/slot_manager/locations")
        assert locations
        assert all(location["enabled"] for location in locations.values()), locations
