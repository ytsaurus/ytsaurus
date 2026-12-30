from yt_env_setup import YTEnvSetup, Restarter, NODES_SERVICE, is_asan_build, ROOTFS_LAYER_PATH

from yt_commands import (
    authors, wait, create, ls, get, set, exists,
    start_transaction, commit_transaction,
    write_file, read_table, write_table,
    map, vanilla, update_nodes_dynamic_config, update_controller_agent_config,
    get_job, create_pool,
    get_applied_node_dynamic_config,
    run_test_vanilla, list_jobs, create_network_project,
    get_allocation_id_from_job_id,
    with_breakpoint, wait_breakpoint, release_breakpoint,
    print_debug, raises_yt_error, events_on_fs)

from yt_helpers import profiler_factory

import yt_error_codes

from yt_gpu_layers_helpers import GpuCheckBase, make_gpu_check_layer_cache_config

from yt.yson import get_bytes
from yt.common import update

import pytest

import time
from functools import partial
from collections import Counter
from pathlib import Path


# Increased timeout due to YT-16030
INCREASED_TIMEOUT = 90.0


@authors("ignat")
class TestGpuJobSetup(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1

    DELTA_NODE_CONFIG = {
        "dynamic_config_manager": {
            "enable_unrecognized_options_alert": True,
        },
        "exec_node": {
            "gpu_manager": {
                "driver_version": "117.225.42",
                # For to GPU manager to initialize properly.
                "testing": {
                    "test_resource": True,
                    "test_gpu_count": 1,
                    "test_setup_commands": True,
                },
            },
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "job_common": {
                        "job_setup_command": {
                            "path": "/static-bin/static-bash",
                            "args": ["-c", "echo SETUP-OUTPUT > /setup_output_file"],
                        },
                    },
                },
                "gpu_manager": {
                    "job_setup_command": {
                        "path": "/static-bin/static-bash",
                        "args": [
                            "-c",
                            "echo SETUP-GPU-OUTPUT > /gpu_setup_output_file",
                        ],
                    },
                },
            },
        },
    }

    USE_PORTO = True

    def setup_files(self):
        create("file", "//tmp/layer1", attributes={"replication_factor": 1})
        file_name = "layers/static-bin.tar.gz"
        write_file(
            "//tmp/layer1",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

    @pytest.mark.timeout(180)
    def test_setup_cat(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="/static-bin/static-cat /setup_output_file >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                    "job_count": 1,
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"SETUP-OUTPUT\n"

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="/static-bin/static-cat /gpu_setup_output_file >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                    "job_count": 1,
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"SETUP-GPU-OUTPUT\n"

    @authors("eshcherbin")
    @pytest.mark.timeout(180)
    def test_dynamic_config_for_gpu_setup_commands(self):
        self.setup_files()
        update_nodes_dynamic_config({
            "exec_node": {
                "gpu_manager": {
                    "job_setup_command": {
                        "path": "/static-bin/static-bash",
                        "args": [
                            "-c",
                            "echo SETUP-GPU-OUTPUT-DYNAMIC > /gpu_setup_output_file",
                        ],
                    },
                    "cuda_toolkit_min_driver_version": {"1": "0"},
                },
            },
        })

        op = run_test_vanilla(
            "/static-bin/static-cat /gpu_setup_output_file >&2",
            spec={
                "max_failed_job_count": 1,
            },
            task_patch={
                "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
            },
            track=True,
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"SETUP-GPU-OUTPUT-DYNAMIC\n"

    @authors("eshcherbin")
    def test_driver_version_profiling(self):
        node = ls("//sys/cluster_nodes")[0]
        version_gauge = profiler_factory().at_node(node).gauge("exec_node/gpu_manager/driver_version")
        wait(lambda: version_gauge.get(tags={"version": "117.225.42"}) == 1.0)


@authors("ignat")
class TestSkipGpuJobSetup(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "job_common": {
                        "job_setup_command": {
                            "path": "/static-bin/static-bash",
                            "args": ["-c", "echo SETUP-OUTPUT > /setup_output_file"],
                        },
                    },
                },
                "gpu_manager": {
                    "job_setup_command": {
                        "path": "/static-bin/static-bash",
                        "args": ["-c", "echo SETUP-JUNK > /setup_output_file"],
                    },
                },
            },
        },
    }

    USE_PORTO = True

    def setup_files(self):
        create("file", "//tmp/layer1", attributes={"replication_factor": 1})
        file_name = "layers/static-bin.tar.gz"
        write_file(
            "//tmp/layer1",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

    @pytest.mark.timeout(180)
    def test_setup_cat(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="/static-bin/static-cat /setup_output_file >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                    "job_count": 1,
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"SETUP-OUTPUT\n"


@authors("ignat")
class TestGpuLayer(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1
    NUM_SECONDARY_MASTER_CELLS = 1

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "gpu_manager": {
                "driver_layer_directory_path": "//tmp/drivers",
                "driver_version": "test_version",
                "testing": {
                    "test_resource": True,
                    "test_layers": True,
                    "test_gpu_count": 1,
                },
            },
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "job_common": {
                        "job_setup_command": {
                            "path": "/static-bin/static-bash",
                            "args": ["-c", "echo SETUP-OUTPUT > /setup_output_file"],
                        },
                    },
                },
                "gpu_manager": {
                    "driver_layer_fetching": {
                        "period": 10000,
                        "splay": 1000,
                    }
                },
            },
        },
    }

    USE_PORTO = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
    }

    def setup_files(self):
        tx = start_transaction()

        create("map_node", "//tmp/drivers", tx=tx)
        create(
            "file",
            "//tmp/drivers/test_version",
            attributes={"replication_factor": 1},
            tx=tx,
        )

        file_name = "layers/static-bin.tar.gz"
        write_file(
            "//tmp/drivers/test_version",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
            tx=tx,
        )

        create("file", "//tmp/layer2", attributes={"replication_factor": 1}, tx=tx)
        file_name = "layers/test.tar.gz"
        write_file(
            "//tmp/layer2",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
            tx=tx,
        )

        commit_transaction(tx)

    @pytest.mark.timeout(180)
    def test_setup_cat_gpu_layer(self):
        self.setup_files()

        get("//tmp/drivers/test_version/@content_revision")

        create(
            "table",
            "//tmp/t_in",
            attributes={"replication_factor": 1},
            file_writer={"upload_replication_factor": 1},
        )
        create(
            "table",
            "//tmp/t_out",
            attributes={"replication_factor": 1},
            file_writer={"upload_replication_factor": 1},
        )

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="/static-bin/static-cat /setup_output_file >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "layer_paths": ["//tmp/layer2", ROOTFS_LAYER_PATH],
                    "enable_gpu_layers": True,
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"SETUP-OUTPUT\n"

    @pytest.mark.parametrize("shared_root", [False, True])
    def test_sidecar_roots_with_gpu_layer(self, shared_root):
        self.setup_files()

        task = {
            "job_count": 1,
            "job_time_limit": 30000,
            "enable_gpu_layers": True,
            "command": " && ".join([
                "/static-bin/static-cat /setup_output_file >&2",
                events_on_fs().wait_event_cmd("first_ready"),
                events_on_fs().wait_event_cmd("second_ready"),
            ]),
            "volumes": {"main": {"layers": [{"path": ROOTFS_LAYER_PATH}]}},
            "job_volume_mounts": [{"volume_id": "main", "mount_path": "/"}],
            "sidecars": {},
        }
        for name in ("first", "second"):
            root_id = "main" if shared_root else name
            if not shared_root:
                task["volumes"][root_id] = {"layers": [{"path": ROOTFS_LAYER_PATH}]}
            task["sidecars"][name] = {
                "command": " && ".join([
                    "/static-bin/static-cat /dev/null",
                    events_on_fs().notify_event_cmd(name + "_ready"),
                    "exec sleep 1000",
                ]),
                "restart_policy": "fail_on_error",
                "sidecar_volume_mounts": [{"volume_id": root_id, "mount_path": "/"}],
            }

        vanilla(spec={"max_failed_job_count": 1, "tasks": {"main": task}})


@authors("pogorelov")
class TestGpuLayersInVolumes(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_SCHEDULERS = 1
    NUM_NODES = 1
    NUM_TEST_PARTITIONS = 2

    USE_PORTO = True

    DELTA_NODE_CONFIG = update(TestGpuLayer.DELTA_NODE_CONFIG, {
        "exec_node": {"gpu_manager": {"testing": {"test_layers": False}}},
        "job_resource_manager": {"resource_limits": {"cpu": 1, "user_slots": 1}},
    })
    DELTA_DYNAMIC_NODE_CONFIG = update(TestGpuLayer.DELTA_DYNAMIC_NODE_CONFIG, {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "allocation": {"enable_multiple_jobs": True},
                    "job_common": {
                        "job_setup_command": {"path": "/bin/bash"},
                    },
                },
            },
        },
    })

    setup_files = TestGpuLayer.setup_files

    @pytest.mark.timeout(300)
    @pytest.mark.parametrize("volume_type", ["local_disk", "tmpfs"])
    @pytest.mark.parametrize("enable_gpu_layers, gpu_limit", [(True, 1), (False, 1), (True, 0)])
    def test_gpu_layers_in_volumes(self, volume_type, enable_gpu_layers, gpu_limit):
        self.setup_files()

        # In this testing mode the driver layer is fetched once, at node startup.
        with Restarter(self.Env, NODES_SERVICE):
            pass
        wait(
            lambda: any(
                node["resource_limits"]["gpu"] > 0
                for node in get("//sys/scheduler/orchid/scheduler/nodes").values()
            ),
            timeout=INCREASED_TIMEOUT,
        )

        volumes = {"root": {"layers": [{"path": ROOTFS_LAYER_PATH}]}}
        mounts = [{"volume_id": "root", "mount_path": "/"}]
        for volume_id in ("gpu", "plain", "disabled", "gpu_only"):
            volume = {
                "disk_request": {"type": volume_type, "disk_space": 16 * 1024 * 1024},
            }
            if volume_id != "gpu_only":
                volume["layers"] = [{"path": "//tmp/layer2"}]
            if volume_id in ("gpu", "gpu_only"):
                volume["enable_node_layers"] = True
            elif volume_id == "disabled":
                volume["enable_node_layers"] = False
            volumes[volume_id] = volume
            mounts.append({"volume_id": volume_id, "mount_path": "/" + volume_id})
        volumes["gpu"]["allow_reusing"] = True

        checks = [
            "test -e /gpu/test",
            "test -e /plain/test",
            "test -e /disabled/test",
            "test ! -e /plain/static-bin",
            "test ! -e /disabled/static-bin",
        ]
        if enable_gpu_layers and gpu_limit:
            checks.extend([
                "/gpu/static-bin/static-bash -c 'echo GPU' >&2",
                "/gpu_only/static-bin/static-bash -c 'echo GPU_ONLY' >&2",
            ])
        else:
            checks.extend([
                "test ! -e /gpu/static-bin",
                "test ! -e /gpu_only/static-bin",
            ])
        checks.append("echo OK >&2")

        op = run_test_vanilla(
            " && ".join(checks),
            task_patch={
                "job_count": 2,
                "volumes": volumes,
                "job_volume_mounts": mounts,
                "enable_gpu_layers": enable_gpu_layers,
                "gpu_limit": gpu_limit,
            },
            spec={"max_failed_job_count": 1, "enable_multiple_jobs_in_allocation": True},
            track=True,
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 2
        assert get_allocation_id_from_job_id(job_ids[0]) == get_allocation_id_from_job_id(job_ids[1])
        expected_stderr = b"GPU\nGPU_ONLY\nOK\n" if enable_gpu_layers and gpu_limit else b"OK\n"
        for job_id in job_ids:
            assert op.read_stderr(job_id) == expected_stderr


@authors("ignat")
class TestGpuLayerUpdate(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1
    NUM_SECONDARY_MASTER_CELLS = 1

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "gpu_manager": {
                "driver_layer_directory_path": "//tmp/drivers",
                "driver_version": "test_version",
                "testing": {
                    "test_resource": True,
                    "test_layers": True,
                    "test_gpu_count": 1,
                },
            },
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "gpu_manager": {
                    "driver_layer_fetching": {
                        "period": 10000,
                        "splay": 1000,
                    }
                },
            },
        },
    }

    USE_PORTO = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
    }

    def _write_driver_layer(self, name):
        path = "layers/{}.tar.gz".format(name)
        write_file(
            "//tmp/drivers/test_version",
            Path(path).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

    def setup_files(self):
        tx = start_transaction()

        create("map_node", "//tmp/drivers", tx=tx)
        create(
            "file",
            "//tmp/drivers/test_version",
            attributes={"replication_factor": 1},
            tx=tx,
        )

        create("file", "//tmp/bin", attributes={"replication_factor": 1}, tx=tx)
        file_name = "layers/static-bin.tar.gz"
        write_file(
            "//tmp/bin",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
            tx=tx,
        )

        commit_transaction(tx)

    @pytest.mark.timeout(180)
    def test_update_file(self):
        self.setup_files()

        create(
            "table",
            "//tmp/t_in",
            attributes={"replication_factor": 1},
            file_writer={"upload_replication_factor": 1},
        )
        create(
            "table",
            "//tmp/t_out",
            attributes={"replication_factor": 1},
            file_writer={"upload_replication_factor": 1},
        )

        write_table("//tmp/t_in", [{"k": 0}])

        def check_cat(content):
            op = map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="/static-bin/static-cat /name >&2",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "job_count": 1,
                        "layer_paths": ["//tmp/bin", ROOTFS_LAYER_PATH],
                        "enable_gpu_layers": True,
                    },
                },
            )

            job_ids = op.list_jobs()
            assert len(job_ids) == 1
            job_id = job_ids[0]

            res = op.read_stderr(job_id).decode("ascii")
            return res == content

        self._write_driver_layer("olli")
        wait(partial(check_cat, "Olli Tukiainen\n"), ignore_exceptions=True)

        self._write_driver_layer("marko")
        wait(partial(check_cat, "Marko Saaresto\n"), ignore_exceptions=True)


@authors("ignat")
class TestCudaLayer(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1
    NUM_SECONDARY_MASTER_CELLS = 1

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "gpu_manager": {
                "driver_version": "0",
                "testing": {
                    "test_resource": True,
                    "test_layers": True,
                    "test_gpu_count": 1,
                },
            },
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "job_common": {
                        "job_setup_command": {
                            "path": "/static-bin/static-bash",
                            "args": ["-c", "echo SETUP-OUTPUT > /setup_output_file"],
                        },
                    },
                },
                "gpu_manager": {
                    "cuda_toolkit_min_driver_version": {"0": "0"},
                },
            },
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {"controller_agent": {"cuda_toolkit_layer_directory_path": "//tmp/cuda"}}

    USE_PORTO = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
    }

    def setup_files(self, cuda_version="0"):
        create("map_node", "//tmp/cuda")

        create("file", "//tmp/cuda/" + cuda_version, attributes={"replication_factor": 1})
        file_name = "layers/static-bin.tar.gz"
        write_file(
            "//tmp/cuda/" + cuda_version,
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

        create("file", "//tmp/layer2", attributes={"replication_factor": 1})
        file_name = "layers/test.tar.gz"
        write_file(
            "//tmp/layer2",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

    @pytest.mark.timeout(180)
    def test_setup_cat_gpu_layer(self):
        self.setup_files()

        create(
            "table",
            "//tmp/t_in",
            attributes={"replication_factor": 1},
            file_writer={"upload_replication_factor": 1},
        )
        create(
            "table",
            "//tmp/t_out",
            attributes={"replication_factor": 1},
            file_writer={"upload_replication_factor": 1},
        )

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="/static-bin/static-cat /setup_output_file >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "layer_paths": ["//tmp/layer2", ROOTFS_LAYER_PATH],
                    "enable_gpu_layers": True,
                    "cuda_toolkit_version": "0",
                    "gpu_limit": 1,
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"SETUP-OUTPUT\n"

    @pytest.mark.timeout(180)
    def test_dynamic_config_for_cuda_toolkit_version(self):
        self.setup_files(cuda_version="1")
        update_nodes_dynamic_config({
            "exec_node": {
                "gpu_manager": {
                    "cuda_toolkit_min_driver_version": {"1": "0"},
                },
            },
        })

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        write_table("//tmp/t_in", [{"k": 0}])

        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="/static-bin/static-cat /setup_output_file >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "layer_paths": ["//tmp/layer2", ROOTFS_LAYER_PATH],
                    "enable_gpu_layers": True,
                    "cuda_toolkit_version": "1",
                    "gpu_limit": 1,
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"SETUP-OUTPUT\n"


@authors("ignat")
class TestForceCudaLayer(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1
    NUM_SECONDARY_MASTER_CELLS = 1

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "gpu_manager": {
                "driver_version": "0",
                "driver_layer_directory_path": "//tmp/drivers",
                "testing": {
                    "test_resource": True,
                    "test_gpu_count": 1,
                },
            },
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "gpu_manager": {
                    "cuda_toolkit_min_driver_version": {"0": "0"},
                    "job_setup_command": {
                        "path": "/static-bin/static-bash",
                        "args": [
                            "-c",
                            "echo SETUP-OUTPUT > /playground/setup_output_file",
                        ],
                    },
                },
            },
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {"controller_agent": {"cuda_toolkit_layer_directory_path": "//tmp/cuda"}}

    USE_PORTO = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
    }

    def setup_files(self):
        create("map_node", "//tmp/cuda")
        create("map_node", "//tmp/drivers")

        create("file", "//tmp/cuda/0", attributes={"replication_factor": 1})
        file_name = "layers/static-bin.tar.gz"
        write_file(
            "//tmp/cuda/0",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

        create("file", "//tmp/layer2", attributes={"replication_factor": 1})
        file_name = "layers/test.tar.gz"
        write_file(
            "//tmp/layer2",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

        create("file", "//tmp/drivers/0", attributes={"replication_factor": 1})
        file_name = "layers/playground.tar.gz"
        write_file(
            "//tmp/drivers/0",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

    @pytest.mark.timeout(180)
    def test_setup_cat_force_gpu_layer(self):
        self.setup_files()
        with Restarter(self.Env, NODES_SERVICE):
            pass

        create(
            "table",
            "//tmp/t_in",
            attributes={"replication_factor": 1},
            file_writer={"upload_replication_factor": 1},
        )
        create(
            "table",
            "//tmp/t_out",
            attributes={"replication_factor": 1},
            file_writer={"upload_replication_factor": 1},
        )

        write_table("//tmp/t_in", [{"k": 0}])

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="/static-bin/static-cat /playground/setup_output_file >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "layer_paths": ["//tmp/layer2", ROOTFS_LAYER_PATH],
                    "enable_gpu_layers": True,
                    "cuda_toolkit_version": "0",
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"SETUP-OUTPUT\n"


@authors("omgronny")
class TestCudaProfilerLayer(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1
    NUM_SECONDARY_MASTER_CELLS = 1

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {"controller_agent": {"cuda_profiler_layer_path": "//tmp/cuda-profiler"}}

    USE_PORTO = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
    }

    def setup_files(self):
        create("file", "//tmp/cuda-profiler", attributes={"replication_factor": 1})
        file_name = "layers/cupti-injection-libs.tar.gz"
        write_file(
            "//tmp/cuda-profiler",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

    def test_setup_cuda_profiler_layer(self):
        self.setup_files()

        command = """
            if [[ ! -f "/opt/cupti-lib/libcupti_trace_injection.so" ]];
            then exit 1;
            fi
        """

        task_spec = {
            "command": command,
            "profilers": [{
                "binary": "user_job",
                "type": "cuda",
                "profiling_probability": 1,
            }],
            "job_count": 1,
        }

        op = vanilla(spec={
            "tasks": {
                "task": task_spec,
            },
        })
        op.wait_for_state("completed")


@authors("ignat")
class TestSetupUser(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "job_common": {
                        "job_setup_command": {
                            "path": "/static-bin/static-bash",
                            "args": [
                                "-c",
                                "/static-bin/static-id -u > /playground/setup_output_file",
                            ],
                        },
                        "setup_command_user": "2019",
                    },
                },
            },
        }
    }
    USE_PORTO = True

    def setup_files(self):
        create("file", "//tmp/layer1", attributes={"replication_factor": 1})
        file_name = "layers/static-bin.tar.gz"
        write_file(
            "//tmp/layer1",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

        create("file", "//tmp/playground_layer", attributes={"replication_factor": 1})
        file_name = "layers/playground.tar.gz"
        write_file(
            "//tmp/playground_layer",
            Path(file_name).read_bytes(),
            file_writer={"upload_replication_factor": 1},
        )

    @pytest.mark.timeout(180)
    def test_setup_cat(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="/static-bin/static-cat /playground/setup_output_file >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", "//tmp/playground_layer", ROOTFS_LAYER_PATH],
                    "job_count": 1,
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"2019\n"


class TestRootFS(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 3

    USE_PORTO = True

    @authors("gritukan")
    @pytest.mark.timeout(180)
    def test_map(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1}])

        op = map(track=False, in_="//tmp/t_in", out="//tmp/t_out", command="static_cat")
        op.track()

        assert read_table("//tmp/t_out") == [{"x": 1}]

    @authors("gritukan")
    @pytest.mark.timeout(180)
    def test_vanilla(self):
        create("table", "//tmp/stderr")

        op = vanilla(
            spec={
                "tasks": {
                    "task_a": {
                        "job_count": 1,
                        "command": 'echo "task_a" >&2',
                    },
                    "task_b": {
                        "job_count": 1,
                        "command": 'echo "task_b" >&2',
                    },
                },
                "stderr_table_path": "//tmp/stderr",
            }
        )

        table_stderrs = read_table("//tmp/stderr")
        table_stderrs_per_task = Counter(row["data"] for row in table_stderrs)

        job_ids = op.list_jobs()
        cypress_stderrs_per_task = Counter(op.read_stderr(job_id).decode("ascii") for job_id in job_ids)

        assert dict(table_stderrs_per_task) == {"task_a\n": 1, "task_b\n": 1}
        assert dict(cypress_stderrs_per_task) == {"task_a\n": 1, "task_b\n": 1}


@authors("ignat")
class TestGpuCheck(YTEnvSetup, GpuCheckBase):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1

    USE_DYNAMIC_TABLES = True
    USE_PORTO = True

    DELTA_NODE_CONFIG = {
        "data_node": make_gpu_check_layer_cache_config(),
        "exec_node": {
            "job_proxy": {
                # For core table tests.
                "job_proxy_heartbeat_period": 100,
                "core_watcher": {
                    "period": 100,
                    "io_timeout": 5000,
                    "finalization_timeout": 5000,
                    "cores_processing_timeout": 7000,
                },
            },
            "gpu_manager": {
                "driver_version": "0",
                "testing": {
                    "test_resource": True,
                    "test_layers": True,
                    "test_gpu_count": 1,
                },
            },
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                    "porto_executor": {
                        "enable_network_isolation": False,
                    },
                },
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_reporter": {
                    "reporting_period": 10,
                    "min_repeat_delay": 10,
                    "max_repeat_delay": 10,
                },
            },
        }
    }

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "enable_job_reporter": True,
            "enable_job_spec_reporter": True,
            "enable_job_stderr_reporter": True,
        }
    }

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        config["cypress_annotations"]["infiniband_cluster_tag"] = "IBC"

    @pytest.mark.timeout(180)
    def test_gpu_check_success(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_tables()

        update_controller_agent_config(
            "map_operation_options/gpu_check",
            {
                "layer_paths": ["//tmp/gpu_check/0", ROOTFS_LAYER_PATH],
                "binary_path": "/gpu_check/gpu_check_success",
                "binary_args": [],
            }
        )

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="echo AAA >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "gpu_limit": 1,
                    "enable_gpu_layers": True,
                    "enable_gpu_check": True,
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"AAA\n"

    @pytest.mark.timeout(180)
    def test_gpu_check_env_variables(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_tables()
        self.init_operations_archive()

        update_controller_agent_config(
            "map_operation_options/gpu_check",
            {
                "layer_paths": ["//tmp/gpu_check/0", ROOTFS_LAYER_PATH],
                "binary_path": "/bin/bash",
                "binary_args": ["-c", "set -u; echo $YT_GPU_CHECK_TYPE >&2"],
            }
        )

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command='echo "$YT_OPERATION_ID $YT_JOB_ID" >&2',
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "gpu_limit": 1,
                    "enable_gpu_layers": True,
                    "enable_gpu_check": True,
                },
            },
        )

        job_ids = op.list_jobs()
        # XXX: some job can be aborted with error "Cannot find a suitable location for artifact chunk"
        # Looks like a problem with putting chunks in cache
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == "{} {}\n".format(op.id, job_id).encode("ascii")

        events = get_job(op.id, job_id)["events"]
        phases = [event["phase"] for event in events if "phase" in event]
        assert "running_custom_preparations" in phases

        statistics = op.get_job_statistics(job_id)
        assert statistics["time"]["gpu_check"]["sum"] > 0

    @pytest.mark.timeout(180)
    def test_gpu_check_for_vanilla_operation(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_gpu_check_options()
        self.init_operations_archive()

        task_spec = {
            "command": 'echo "$YT_OPERATION_ID $YT_JOB_ID $YT_TASK_NAME $YT_JOB_COUNT $YT_TASK_JOB_COUNT" >&2',
            "enable_gpu_layers": True,
            "enable_gpu_check": True,
            "gang_options": {},
            "gpu_limit": 1,
        }

        op = vanilla(
            track=True,
            spec={
                "tasks": {
                    "master": update(task_spec, {"job_count": 1}),
                    "slave": update(task_spec, {"job_count": 2}),
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 3

        for job_id in job_ids:
            events = get_job(op.id, job_id)["events"]
            phases = [event["phase"] for event in events if "phase" in event]
            assert "running_custom_preparations" in phases

            statistics = op.get_job_statistics(job_id)
            assert statistics["time"]["gpu_check"]["sum"] > 0

            stderr = op.read_stderr(job_id).decode("ascii")
            parsed_operation_id, parsed_job_id, parsed_task_name, parsed_job_count, parsed_task_job_count = stderr.split()
            assert parsed_operation_id == op.id
            assert parsed_job_id == job_id
            assert int(parsed_job_count) == 3
            assert parsed_task_name in ("master", "slave")
            if parsed_task_name == "master":
                assert int(parsed_task_job_count) == 1
            if parsed_task_name == "slave":
                assert int(parsed_task_job_count) == 2

    @pytest.mark.timeout(180)
    def test_gpu_check_with_network_project(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.init_operations_archive()

        project_id = 0xDEADBEEF

        create_network_project("n")
        set("//sys/network_projects/n/@project_id", project_id)

        update_controller_agent_config(
            "vanilla_operation_options/gpu_check",
            {
                "layer_paths": ["//tmp/gpu_check/0", ROOTFS_LAYER_PATH],
                "binary_path": "/bin/bash",
                "binary_args": ["-c", "set -u; echo $YT_NETWORK_PROJECT_ID >&2; hostname >&2"],
                "network_project": "n",
            }
        )

        op = run_test_vanilla(
            "sleep 1",
            task_patch={
                "gpu_limit": 1,
                "enable_gpu_layers": True,
                "enable_gpu_check": True,
            },
            track=True,
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1

        job_id = job_ids[0]

        events = get_job(op.id, job_id)["events"]
        phases = [event["phase"] for event in events if "phase" in event]
        assert "running_custom_preparations" in phases

        statistics = op.get_job_statistics(job_id)
        assert statistics["time"]["gpu_check"]["sum"] > 0

        # TODO(ignat): check GPU check stderr.
        # stderr = op.read_stderr(job_id).decode("ascii")
        # network_project_id, hostname = stderr.strip().split()

        # assert network_project_id == str(project_id)
        # assert hostname.startswith("slot-")

    @pytest.mark.timeout(180)
    def test_gpu_check_setup_commands(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_tables()
        self.init_operations_archive()

        update_nodes_dynamic_config({
            "exec_node": {
                "gpu_manager": {
                    "job_setup_command": {
                        "path": "/bin/bash",
                        "args": [
                            "-c",
                            "echo SETUP-GPU-OUTPUT-DYNAMIC > /gpu_setup_output_file",
                        ],
                    },
                },
            },
        })

        update_controller_agent_config(
            "operation_options/gpu_check",
            {
                "layer_paths": ["//tmp/gpu_check/0", ROOTFS_LAYER_PATH],
                "binary_path": "/usr/bin/test",
                "binary_args": ["-f", "/gpu_setup_output_file"],
            }
        )

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="exit 0",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "gpu_limit": 1,
                    "enable_gpu_layers": True,
                    "enable_gpu_check": True,
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        events = get_job(op.id, job_id)["events"]
        phases = [event["phase"] for event in events if "phase" in event]
        assert "running_custom_preparations" in phases

        statistics = op.get_job_statistics(job_id)
        assert statistics["time"]["gpu_check"]["sum"] > 0

    @pytest.mark.timeout(180)
    def test_gpu_check_success_with_failed_job(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_gpu_check_options()
        self.setup_tables()
        self.init_operations_archive()

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="echo AAA >&2; exit 1",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "gpu_limit": 1,
                    "enable_gpu_layers": True,
                    "enable_gpu_check": True,
                },
            },
            track=False,
        )

        wait(lambda: op.get_state() == "failed", timeout=INCREASED_TIMEOUT)

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        events = get_job(op.id, job_id)["events"]
        phases = [event["phase"] for event in events if "phase" in event]
        assert "running_extra_gpu_check_command" in phases

    @pytest.mark.timeout(180)
    def test_gpu_check_fail(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_gpu_check_options(binary_path="/gpu_check/gpu_check_fail")
        self.setup_tables()
        self.init_operations_archive()

        node = ls("//sys/cluster_nodes")[0]

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="echo AAA >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "gpu_limit": 1,
                    "enable_gpu_layers": True,
                    "enable_gpu_check": True,
                },
            },
        )

        alerts_path = "//sys/cluster_nodes/{}/@alerts".format(node)
        wait(lambda: any("Preliminary GPU check command failed" in str(alert) for alert in get(alerts_path)), timeout=INCREASED_TIMEOUT)

        resource_limits_path = "//sys/cluster_nodes/{}/@resource_limits".format(node)
        wait(lambda: get(resource_limits_path)["user_slots"] == 0)

        op.abort()

    @pytest.mark.timeout(180)
    def test_gpu_check_missing(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_gpu_check_options(binary_path="/gpu_check/gpu_check_missing")
        self.setup_tables()

        node = ls("//sys/cluster_nodes")[0]

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="echo AAA >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "gpu_limit": 1,
                    "enable_gpu_layers": True,
                    "enable_gpu_check": True,
                },
            },
        )

        wait(lambda: op.get_state() == "failed", timeout=INCREASED_TIMEOUT)

        alerts_path = "//sys/cluster_nodes/{}/@alerts".format(node)
        assert len(get(alerts_path)) == 0

    @pytest.mark.timeout(180)
    def test_disable_jobs_on_gpu_check_failure(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_gpu_check_options(binary_path="/gpu_check/gpu_check_fail")
        self.setup_tables()

        update_nodes_dynamic_config({
            "exec_node": {
                "slot_manager": {
                    "disable_jobs_on_gpu_check_failure": False,
                }
            }
        })

        node = ls("//sys/cluster_nodes")[0]

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="echo AAA >&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "job_count": 1,
                    "gpu_limit": 1,
                    "enable_gpu_layers": True,
                    "enable_gpu_check": True,
                },
            },
        )

        alerts_path = "//sys/cluster_nodes/{}/@alerts".format(node)
        wait(lambda: any("Preliminary GPU check command failed" in str(alert) for alert in get(alerts_path)), timeout=INCREASED_TIMEOUT)

        time.sleep(2.0)

        assert op.get_state() == "running"

    @pytest.mark.timeout(180)
    def test_gpu_check_abort(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_gpu_check_options(binary_path="/gpu_check/gpu_check_sleep")

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        node = nodes[0]

        def gpu_check_is_running(job_id):
            node_orchid_job_path = "//sys/cluster_nodes/{}/orchid/exec_node/job_controller/active_jobs/{}"\
                                   .format(node, job_id)
            if not exists(node_orchid_job_path + "/preliminary_gpu_check"):
                return False
            info = get(node_orchid_job_path + "/preliminary_gpu_check")
            return "start_time" in info and "finish_time" not in info

        create(
            "table",
            "//tmp/t_in",
            attributes={"replication_factor": 1},
        )
        for i in (1, 2):
            create(
                "table",
                "//tmp/t_out" + str(i),
                attributes={"replication_factor": 1},
            )
        write_table("//tmp/t_in", [{"k": 0}])

        set("//sys/pool_trees/default/@config/main_resource", "gpu")
        set("//sys/pool_trees/default/@config/non_preemptible_resource_usage_threshold", {"user_slots": 0})
        set("//sys/pool_trees/default/@config/fair_share_starvation_timeout", 1000)
        create_pool("pool_without_guarantee")
        create_pool("pool_with_guarantee", attributes={"strong_guarantee_resources": {"gpu": 1}})

        op1 = map(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out1",
            command="echo AAA >&2",
            spec={
                "max_failed_job_count": 1,
                "pool": "pool_without_guarantee",
                "mapper": {
                    "job_count": 1,
                    "gpu_limit": 1,
                    "enable_gpu_layers": True,
                    "enable_gpu_check": True,
                },
            },
        )

        wait(lambda: op1.list_jobs())
        job_id1 = op1.list_jobs()[0]

        wait(lambda: gpu_check_is_running(job_id1), timeout=INCREASED_TIMEOUT)

        op2 = map(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out2",
            command="echo AAA >&2",
            spec={
                "max_failed_job_count": 1,
                "pool": "pool_with_guarantee",
                "mapper": {
                    "job_count": 1,
                    "gpu_limit": 1,
                    "enable_gpu_layers": True,
                    "enable_gpu_check": True,
                },
            },
        )

        wait(lambda: op2.list_jobs())
        job_id2 = op2.list_jobs()[0]

        wait(lambda: len(op1.list_jobs()) == 0)
        wait(lambda: get_job(op2.id, job_id2)["state"] == "running")

    @authors("yuryalekseev")
    @pytest.mark.timeout(300)
    def test_gpu_check_runs_in_parallel(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_tables()
        self.init_operations_archive()

        # Make the GPU check command run long enough to reliably observe
        # the overlap with the root chain.
        update_controller_agent_config(
            "map_operation_options/gpu_check",
            {
                "layer_paths": ["//tmp/gpu_check/0", ROOTFS_LAYER_PATH],
                "binary_path": "/bin/bash",
                "binary_args": ["-c", "sleep 15"],
            }
        )

        # The test environment is shared between the tests of the class, so
        # the node dynamic config must be restored afterwards; otherwise the
        # setup command will slow down all subsequent jobs in every
        # following test.
        old_nodes_dynamic_config = get("//sys/cluster_nodes/@config")
        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        node = nodes[0]
        try:
            # Make the root chain run long enough: the setup command is one of
            # its last steps, so the root chain will be in RunningSetupCommands
            # for a while.
            update_nodes_dynamic_config({
                "exec_node": {
                    "job_controller": {
                        "job_common": {
                            "job_setup_command": {
                                "path": "/bin/bash",
                                "args": ["-c", "sleep 15"],
                            },
                        },
                    },
                },
            })

            write_table("//tmp/t_in", [{"k": 0}])
            op = map(
                track=False,
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="echo AAA >&2",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "job_count": 1,
                        "gpu_limit": 1,
                        "enable_gpu_layers": True,
                        "enable_gpu_check": True,
                    },
                },
            )

            wait(lambda: op.list_jobs())
            job_id = op.list_jobs()[0]

            node_orchid_job_path = "//sys/cluster_nodes/{}/orchid/exec_node/job_controller/active_jobs/{}"\
                                   .format(node, job_id)

            def gpu_check_overlaps_with_root_chain():
                if not exists(node_orchid_job_path + "/preliminary_gpu_check"):
                    return False
                info = get(node_orchid_job_path + "/preliminary_gpu_check")
                if "start_time" not in info or "finish_time" in info:
                    return False
                phase = get(node_orchid_job_path + "/job_phase")
                # In a sequential implementation the GPU check is started only after
                # the root chain has done all of its work, so while the check is running
                # the phase is already RunningCustomPreparations. Observing the check
                # running in any earlier phase means that it is run in parallel with
                # the root chain.
                return phase != "running_custom_preparations"

            wait(gpu_check_overlaps_with_root_chain, timeout=INCREASED_TIMEOUT * 2)

            op.track()
        finally:
            set("//sys/cluster_nodes/@config", old_nodes_dynamic_config)
            wait(lambda: get_applied_node_dynamic_config(node) == old_nodes_dynamic_config["%true"])

        statistics = op.get_job_statistics(job_id)
        assert statistics["time"]["gpu_check"]["sum"] > 0

    @authors("eshcherbin")
    @pytest.mark.timeout(180)
    def test_gpu_check_args(self):
        self.setup_gpu_layer_and_reset_nodes()

        update_controller_agent_config(
            "vanilla_operation_options/gpu_check",
            {
                "layer_paths": ["//tmp/gpu_check/0", ROOTFS_LAYER_PATH],
                "binary_path": "/gpu_check/gpu_check_args",
                "binary_args": ["-Y"],
            }
        )

        op = run_test_vanilla(
            command="echo AAA >&2",
            spec={
                "max_failed_job_count": 1,
            },
            task_patch={
                "gpu_limit": 1,
                "enable_gpu_layers": True,
                "enable_gpu_check": True,
            },
            track=True,
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        res = op.read_stderr(job_id)
        assert res == b"AAA\n"

    @authors("ignat")
    @pytest.mark.skipif(is_asan_build(), reason="Core dumps + ASAN = no way")
    def test_gpu_check_and_core_dump(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.setup_gpu_check_options()

        core_table = "//tmp/t_core"
        create("table", core_table, attributes={"replication_factor": 1})

        def _get_core_infos(op):
            jobs = list_jobs(op.id)["jobs"]
            return {job["id"]: job["core_infos"] for job in jobs if job["core_infos"]}

        def _get_core_table_content():
            rows = read_table(core_table, verbose=False)

            content = {}
            last_key = None
            for row in rows:
                key = (row["job_id"], row["core_id"], row["part_index"])
                # Check that the table is sorted.
                assert last_key is None or last_key < key
                last_key = key
                if not row["job_id"] in content:
                    content[row["job_id"]] = []
                if row["core_id"] >= len(content[row["job_id"]]):
                    content[row["job_id"]].append(b"")
                content[row["job_id"]][row["core_id"]] += get_bytes(row["data"])

            return content

        op = vanilla(
            track=False,
            spec={
                "tasks": {
                    "main": {
                        "command": "kill -ABRT $$ ;",

                        "job_count": 1,
                        "gpu_limit": 1,
                        "fail_job_on_core_dump": True,

                        "enable_gpu_layers": True,
                        "enable_gpu_check": True,
                    }
                },
                "core_table_path": core_table,
                "max_failed_job_count": 1,
            },
        )

        with raises_yt_error(code=yt_error_codes.UserJobProducedCoreFiles):
            op.track()

        print_debug(_get_core_infos(op))
        assert _get_core_table_content()

    @pytest.mark.timeout(180)
    def test_gpu_check_infiniband_cluster(self):
        self.setup_gpu_layer_and_reset_nodes()
        self.init_operations_archive()

        update_controller_agent_config(
            "vanilla_operation_options/gpu_check",
            {
                "layer_paths": ["//tmp/gpu_check/0", ROOTFS_LAYER_PATH],
                "binary_path": "/bin/bash",
                "binary_args": ["-c", "set -u; echo $YT_INFINIBAND_CLUSTER;"],
            }
        )

        op = run_test_vanilla(
            "sleep 1",
            task_patch={
                "enable_gpu_layers": True,
                "enable_gpu_check": True,
                "gpu_limit": 1,
            },
            track=True,
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1

        job_id = job_ids[0]

        events = get_job(op.id, job_id)["events"]
        phases = [event["phase"] for event in events if "phase" in event]
        assert "running_custom_preparations" in phases

        statistics = op.get_job_statistics(job_id)
        assert statistics["time"]["gpu_check"]["sum"] > 0


@authors("ignat")
class TestExtraGpuCheckFailure(YTEnvSetup, GpuCheckBase):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1

    USE_PORTO = True

    DELTA_NODE_CONFIG = {
        "data_node": make_gpu_check_layer_cache_config(),
        "exec_node": {
            "gpu_manager": {
                "driver_version": "0",
                "testing": {
                    "test_resource": True,
                    "test_layers": True,
                    "test_gpu_count": 1,
                    "test_extra_gpu_check_command_failure": True,
                },
            },
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
            },
        }
    }

    @pytest.mark.timeout(180)
    def test_extra_gpu_check_failure(self):
        self.setup_gpu_layer_and_reset_nodes()

        self.setup_tables()

        update_controller_agent_config(
            "map_operation_options/gpu_check",
            {
                "layer_paths": ["//tmp/gpu_check/0", ROOTFS_LAYER_PATH],
                "binary_path": "/bin/bash",
                "binary_args": ["-c", 'if [ "$YT_GPU_CHECK_TYPE" = "extra" ]; then exit 1; fi;'],
            }
        )

        node = ls("//sys/cluster_nodes")[0]

        write_table("//tmp/t_in", [{"k": 0}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=with_breakpoint("BREAKPOINT; exit 146"),
            spec={
                "max_failed_job_count": 2,
                "fail_on_job_restart": True,
                "mapper": {
                    "job_count": 1,
                    "gpu_limit": 1,
                    "enable_gpu_layers": True,
                    "enable_gpu_check": True,
                },
            },
            track=False,
        )

        wait_breakpoint(op, job_count=1)
        assert op.get_state() == "running"

        release_breakpoint()
        wait(lambda: op.get_state() == "failed", timeout=INCREASED_TIMEOUT)

        # In case of this error the job considered as aborted.
        assert op.get_job_count("aborted", from_orchid=False) == 1

        alerts_path = "//sys/cluster_nodes/{}/@alerts".format(node)
        wait(lambda: get(alerts_path))

        alerts = get(alerts_path)
        assert len(alerts) == 1
        assert "Testing extra GPU check command failed" in str(alerts[0])
