from yt_env_setup import YTEnvSetup, Restarter, NODES_SERVICE, CONTROLLER_AGENTS_SERVICE, ROOTFS_LAYER_PATH
from yt_porto_volume import PortoVolumeMixin

from yt_commands import (
    authors, wait, create, ls, get, set, remove, link, exists,
    write_file, write_table, get_job, get_job_spec, abort_job, poll_job_shell, run_job_shell_command,
    raises_yt_error, read_table, run_test_vanilla, vanilla, map, map_reduce,
    sort, wait_for_nodes, update_nodes_dynamic_config, update_controller_agent_config,
    wait_breakpoint, with_breakpoint, release_breakpoint, print_debug, events_on_fs,
    make_random_string, sync_create_cells, get_allocation_id_from_job_id,
    remove_default_layer_path, create_tmpdir,
    create_domestic_medium, create_account, set_account_disk_space_limit,
)

from yt.common import YtError, YtResponseError, update
import yt.yson as yson
import yt.environment.init_operations_archive as init_operations_archive

from yt_helpers import profiler_factory, read_structured_log, write_log_barrier
import yt_error_codes

import pytest

import os
import io
import errno
import shutil
import gzip
import re
import shlex
import sys
import tarfile
import textwrap
import time
import zstandard as zstd

from builtins import set as Set
from collections import Counter
from pathlib import Path


def rootfs_layers(*paths):
    # Porto lists layers from top to bottom, so the base rootfs goes last.
    return [{"path": path} for path in (*paths, ROOTFS_LAYER_PATH)]


def assert_missing_root_layer_failure(op, message):
    with raises_yt_error(message) as errors:
        op.track()
    fatal_error = errors[0].find_matching_error(predicate=lambda error: error.attributes.get("fatal", False))
    assert fatal_error is not None
    assert fatal_error.contains_code(yt_error_codes.UserJobWithoutLayers)
    assert op.get_state() == "failed"

    jobs = get(op.get_path() + "/controller_orchid/progress/jobs", verbose=False)
    assert jobs["failed"] == 1
    # The controller can schedule another attempt before it finishes failing the operation.
    aborted = jobs["aborted"]
    assert aborted["total"] == aborted["scheduled"]["operation_failed"], aborted


def get_job_root_volume_layer_paths(job_id):
    job_spec = yson.loads(get_job_spec(job_id))
    layers = job_spec["job_spec_ext"]["user_job_spec"]["root_volume_layers"]
    return [layer["data_source"]["path"] for layer in layers]


def filter_layer_cache_logs(lines, layer_path):
    artifact_path = "ArtifactPath: {},".format(layer_path)
    return [line for line in lines if artifact_path in line]


def _make_random_uds_path() -> str:
    path = "/tmp"

    # PORTO-1242
    if os.path.ismount("/tmp"):
        path = os.path.expanduser('~')

    path = f"{path}/tmp{make_random_string(8)}"

    # Unix Domain Socket paths may not be longer than 108 bytes.
    assert len(path) < 108

    return path


class TestLayersBase(YTEnvSetup):
    NUM_SCHEDULERS = 1

    INVALID_EXTERNAL_IMAGE = "registry.invalid/image:tag"

    def setup_files(self):
        create("file", "//tmp/layer1")
        write_file("//tmp/layer1", open("layers/static-bin.tar", "rb").read())

        create("file", "//tmp/layer1.gz")
        write_file("//tmp/layer1.gz", open("layers/static-bin.tar.gz", "rb").read())

        create("file", "//tmp/layer1.xz")
        write_file("//tmp/layer1.xz", open("layers/static-bin.tar.xz", "rb").read())

        create("file", "//tmp/layer1.zstd")
        write_file("//tmp/layer1.zstd", open("layers/static-bin.tar.zstd", "rb").read())

        create("file", "//tmp/layer2")
        write_file("//tmp/layer2", open("layers/test.tar.gz", "rb").read())

        create("file", "//tmp/corrupted_layer")
        write_file("//tmp/corrupted_layer", open("layers/corrupted.tar.gz", "rb").read())

        create("file", "//tmp/static_cat")
        write_file("//tmp/static_cat", open("layers/static_cat", "rb").read())

        set("//tmp/static_cat/@executable", True)


class TestPortoLayersBase(TestLayersBase):
    USE_PORTO = True
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_table_replication_factor": 1,
            "default_file_replication_factor": 1,
        },
    }

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        }
    }


class TestPortoUserJobRootLayers(TestPortoLayersBase):
    USE_SLOT_USER_ID = False

    DELTA_NODE_CONFIG = update(
        TestPortoLayersBase.DELTA_NODE_CONFIG,
        {
            "data_node": {
                "volume_manager": {
                    "enable_disk_quota": False,
                },
            },
        },
    )

    def setup_method(self, method):
        super().setup_method(method)
        remove_default_layer_path()
        update_controller_agent_config("system_layer_path", None)

    @authors("pogorelov")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("non_root_layer", [False, True])
    def test_user_job_without_root_layers(self, non_root_layer):
        task = {
            "job_count": 1,
            "command": "echo USER_CODE_RAN >&2",
        }
        if non_root_layer:
            self.setup_files()
            task.update(
                {
                    "volumes": {
                        "root": {
                            "layers": [],
                        },
                        "extra": {
                            "layers": [
                                {
                                    "path": "//tmp/layer1",
                                },
                            ],
                            "disk_request": {
                                "type": "tmpfs",
                                "disk_space": 16 * 1024 * 1024,
                            },
                        },
                    },
                    "job_volume_mounts": [
                        {
                            "volume_id": "root",
                            "mount_path": "/",
                        },
                        {
                            "volume_id": "extra",
                            "mount_path": "/extra",
                        },
                    ],
                },
            )
        op = vanilla(
            spec={
                "max_failed_job_count": 1,
                "tasks": {
                    "task": task,
                },
            },
            track=False,
        )
        if not non_root_layer:
            op.track()
            job_id, = op.list_jobs()
            assert b"USER_CODE_RAN" in op.read_stderr(job_id)
            return

        assert_missing_root_layer_failure(
            op,
            "User job in Porto environment requires at least one root filesystem layer",
        )

    @authors("krasovav")
    def test_vanilla_porto_place_with_root_layer(self):
        from porto import Connection

        op = run_test_vanilla(
            with_breakpoint("portoctl get self absolute_name >&2 && portoctl get self place >&2 && BREAKPOINT"),
            task_patch={
                "layer_paths": [ROOTFS_LAYER_PATH],
                "enable_porto": "isolate",
                "restrict_porto_place": False,
            },
        )

        job_id, = wait_breakpoint(op)
        try:
            wait(lambda: op.read_stderr(job_id).count(b"\n") >= 2)
            container, policy = op.read_stderr(job_id).decode().splitlines()
            slot_place, root_place = policy.split(";")
            assert slot_place.endswith("/porto_place")
            assert root_place == os.path.join(Connection().ConvertPath("/", container, "/"), "***")
        finally:
            release_breakpoint(job_id=job_id)
        op.track()

    @authors("krasovav")
    def test_sandbox_disk_quota_requires_job_root_layers(self):
        op = run_test_vanilla(
            events_on_fs().notify_event_cmd("quota_job_started"),
            task_patch={"disk_space_limit": 32 * 1024 * 1024, "inode_limit": 1024},
            spec={"max_failed_job_count": 3},
        )
        with raises_yt_error("sandbox disk quota", code=yt_error_codes.UserJobWithoutLayers):
            op.track()
        assert op.get_state() == "failed"
        assert op.get_job_count("failed") == 1
        assert not events_on_fs().check_event("quota_job_started")

    @authors("pogorelov")
    @pytest.mark.parametrize("layer_source", ["explicit", "image"])
    def test_user_job_with_one_root_layer(self, layer_source):
        task = {
            "job_count": 1,
            "command": "echo USER_CODE_RAN >&2",
        }
        if layer_source == "explicit":
            task["layer_paths"] = [ROOTFS_LAYER_PATH]
        else:
            create(
                "document",
                "//tmp/root-image/_tags",
                recursive=True,
                attributes={
                    "value": {
                        "tag": [ROOTFS_LAYER_PATH],
                    },
                },
            )
            task["docker_image"] = "tmp/root-image:tag"
        op = vanilla(
            spec={
                "max_failed_job_count": 1,
                "tasks": {
                    "task": task,
                },
            },
        )
        assert op.get_job_count("completed") == 1
        job_id, = op.list_jobs()
        assert b"USER_CODE_RAN" in op.read_stderr(job_id)

    @authors("pogorelov")
    def test_user_job_with_empty_non_root_volume(self):
        op = vanilla(
            spec={
                "max_failed_job_count": 1,
                "tasks": {
                    "task": {
                        "job_count": 1,
                        "command": "echo NON_ROOT_OK > /extra/probe && cat /extra/probe >&2",
                        "volumes": {
                            "root": {
                                "layers": [
                                    {
                                        "path": ROOTFS_LAYER_PATH,
                                    },
                                ],
                            },
                            "extra": {
                                "layers": [],
                                "disk_request": {
                                    "type": "tmpfs",
                                    "disk_space": 1024 * 1024,
                                },
                            },
                        },
                        "job_volume_mounts": [
                            {
                                "volume_id": "root",
                                "mount_path": "/",
                            },
                            {
                                "volume_id": "extra",
                                "mount_path": "/extra",
                            },
                        ],
                    },
                },
            },
        )
        assert op.get_job_count("completed") == 1
        job_id, = op.list_jobs()
        assert b"NON_ROOT_OK" in op.read_stderr(job_id)

    @authors("pogorelov")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("main_root_has_layers", [False, True])
    @pytest.mark.parametrize("sidecar_root_has_layers", [False, True])
    def test_main_job_root_layers_with_sidecar(self, main_root_has_layers, sidecar_root_has_layers):
        op = vanilla(
            spec={
                "max_failed_job_count": 1,
                "tasks": {
                    "task": {
                        "job_count": 1,
                        "command": " && ".join([
                            events_on_fs().wait_event_cmd("sidecar_started"),
                            "echo MAIN_CODE_RAN >&2",
                        ]),
                        "volumes": {
                            "main_root": {
                                "layers": [
                                    {
                                        "path": ROOTFS_LAYER_PATH,
                                    },
                                ] if main_root_has_layers else [],
                            },
                            "sidecar_root": {
                                "layers": [
                                    {
                                        "path": ROOTFS_LAYER_PATH,
                                    },
                                ] if sidecar_root_has_layers else [],
                            },
                        },
                        "job_volume_mounts": [
                            {
                                "volume_id": "main_root",
                                "mount_path": "/",
                            },
                        ],
                        "sidecars": {
                            "sidecar": {
                                "command": " && ".join([
                                    events_on_fs().notify_event_cmd("sidecar_started"),
                                    "sleep 1000",
                                ]),
                                "sidecar_volume_mounts": [
                                    {
                                        "volume_id": "sidecar_root",
                                        "mount_path": "/",
                                    },
                                ],
                            },
                        },
                    },
                },
            },
            track=False,
        )
        if sidecar_root_has_layers:
            op.track()
            assert op.get_job_count("completed") == 1
            job_id, = op.list_jobs()
            assert b"MAIN_CODE_RAN" in op.read_stderr(job_id)
            return

        assert_missing_root_layer_failure(
            op,
            'Root volume "sidecar_root" for sidecar "sidecar" must have at least one layer',
        )

    @authors("pogorelov")
    def test_builtin_job_without_layers(self):
        update_nodes_dynamic_config({
            "exec_node": {
                "slot_manager": {"volume_manager": {"throw_on_prepare_volume": True}},
                "job_controller": {"job_common": {"job_setup_command": {"path": "/bin/false"}}},
            },
        })
        create("table", "//tmp/input")
        create("table", "//tmp/output")
        write_table(
            "//tmp/input",
            [
                {
                    "key": 2,
                },
                {
                    "key": 1,
                },
            ],
        )
        op = sort(in_="//tmp/input", out="//tmp/output", sort_by="key", spec={"fail_on_job_restart": True})
        assert op.get_job_count("completed") > 0
        assert read_table("//tmp/output") == [
            {
                "key": 1,
            },
            {
                "key": 2,
            },
        ]


class TestSimpleUserJobWithoutLayers(TestLayersBase):
    NUM_MASTERS = 1
    NUM_NODES = 1

    @authors("pogorelov")
    def test_user_job_without_layers(self):
        remove_default_layer_path()
        update_controller_agent_config("system_layer_path", None)
        op = vanilla(
            spec={
                "max_failed_job_count": 1,
                "tasks": {
                    "task": {
                        "job_count": 1,
                        "command": "echo USER_CODE_RAN >&2",
                    },
                },
            },
        )
        assert op.get_job_count("completed") == 1
        job_id, = op.list_jobs()
        assert b"USER_CODE_RAN" in op.read_stderr(job_id)


class TestLayers(TestPortoLayersBase):
    NUM_TEST_PARTITIONS = 2

    @authors("ilpauzner")
    def test_disabled_layer_locations(self):
        for node in self.Env.configs["node"]:
            for layer_location in node["data_node"]["volume_manager"]["layer_locations"]:
                try:
                    disabled_path = layer_location["path"]
                    os.mkdir(layer_location["path"])
                except OSError:
                    pass
                with open(layer_location["path"] + "/disabled", "w"):
                    pass

        with Restarter(self.Env, NODES_SERVICE):
            pass

        wait_for_nodes()

        nodes = ls("//sys/cluster_nodes")

        def check_layer_cache_disable():
            for node in nodes:
                alerts = get("//sys/cluster_nodes/{}/@alerts".format(node))
                return any([alert["message"] == "Layer cache is disabled" for alert in alerts]) and \
                    any([alert["message"] == "Layer location disabled" for alert in alerts])

        wait(lambda: check_layer_cache_disable())

        for node in nodes:
            wait(lambda: get("//sys/cluster_nodes/{0}/@resource_limits/user_slots".format(node)) == 0)

        for node in self.Env.configs["node"]:
            for layer_location in node["data_node"]["volume_manager"]["layer_locations"]:
                try:
                    disabled_path = layer_location["path"]
                    os.unlink(disabled_path + "/disabled")
                except OSError:
                    pass

        with Restarter(self.Env, NODES_SERVICE):
            pass

        wait_for_nodes()

        time.sleep(5)

    @authors("prime")
    @pytest.mark.timeout(150)
    @pytest.mark.parametrize("volume_type", ["root", "local_disk", "tmpfs"])
    def test_corrupted_layer(self, volume_type):
        self.setup_files()
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        with raises_yt_error("Layer unpacking failed"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="./static_cat && ls / 1>&2",
                file="//tmp/static_cat",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "volumes": {
                            "1": {
                                "layers": [
                                    {"path": "//tmp/layer1"},
                                    {"path": "//tmp/corrupted_layer"},
                                ] + ([{"path": ROOTFS_LAYER_PATH}] if volume_type == "root" else []),
                                "disk_request": None if volume_type == "root" else {
                                    "type": volume_type,
                                    "disk_space": 1024 * 1024
                                }
                            }
                        },
                        "job_volumes_mounts": [
                            {
                                "volume_id": "1",
                                "mount_path": "/" if volume_type == "root" else "/sandbox"
                            }
                        ],
                    },
                },
            )

        # YT-14186: Corrupted user layer should not disable jobs on node.
        for node in ls("//sys/cluster_nodes"):
            assert len(get("//sys/cluster_nodes/{}/@alerts".format(node))) == 0

    @authors("krasovav")
    @pytest.mark.parametrize("disk_space", [0, 1, 4 * 1024], ids=["0B", "1B", "4KiB"])
    def test_too_small_local_disk_volume_does_not_disable_location(self, disk_space):
        update_nodes_dynamic_config(
            True,
            path="exec_node/slot_manager/volume_manager/layer_cache/abort_on_operation_with_volume_failed",
        )
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="cat",
            track=False,
            spec={
                "max_failed_job_count": 3,
                "mapper": {
                    "volumes": {
                        "1": {
                            "disk_request": {
                                "type": "local_disk",
                                "disk_space": disk_space,
                            }
                        }
                    },
                    "job_volumes_mounts": [
                        {
                            "volume_id": "1",
                            "mount_path": "/sandbox",
                        }
                    ],
                },
            },
        )
        with raises_yt_error("Job failed with fatal error", code=yt_error_codes.VolumeSizeLimitExceeded):
            op.track()
        assert op.get_job_count("failed") == 1

        for node_config in self.Env.configs["node"]:
            for location in node_config["data_node"]["volume_manager"]["layer_locations"]:
                location_path = Path(location["path"])
                assert location_path.is_dir()
                assert not (location_path / "disabled").exists()

    @authors("psushin")
    @pytest.mark.parametrize("layer_compression", ["", ".gz", ".xz"])
    @pytest.mark.parametrize("volume_type", ["root", "local_disk", "tmpfs"])
    def test_one_layer(self, layer_compression, volume_type):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        layer_path = "/" if volume_type == "root" else "/sandbox"
        layers = [{"path": "//tmp/layer1" + layer_compression}]
        if volume_type == "root":
            layers.append({"path": ROOTFS_LAYER_PATH})
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="./static_cat && ls {} 1>&2".format(layer_path),
            file="//tmp/static_cat",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "volumes": {
                        "1": {
                            "layers": layers,
                            "disk_request": None if volume_type == "root" else {
                                "type": volume_type,
                                "disk_space": 1024 * 1024
                            }
                        }
                    },
                    "job_volumes_mounts": [
                        {
                            "volume_id": "1",
                            "mount_path": "/" if volume_type == "root" else "/sandbox"
                        }
                    ],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        for job_id in job_ids:
            assert b"static-bin" in op.read_stderr(job_id)

    @authors("psushin")
    @pytest.mark.parametrize("volume_type", ["root", "local_disk", "tmpfs"])
    def test_two_layers(self, volume_type):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        layer_path = "/" if volume_type == "root" else "/sandbox"
        layers = [{"path": "//tmp/layer1"}, {"path": "//tmp/layer2"}]
        if volume_type == "root":
            layers.append({"path": ROOTFS_LAYER_PATH})
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="./static_cat && ls {} 1>&2".format(layer_path),
            file="//tmp/static_cat",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "volumes": {
                        "1": {
                            "layers": layers,
                            "disk_request": None if volume_type == "root" else {
                                "type": volume_type,
                                "disk_space": 1024 * 1024
                            }
                        }
                    },
                    "job_volumes_mounts": [
                        {
                            "volume_id": "1",
                            "mount_path": "/" if volume_type == "root" else "/sandbox"
                        }
                    ],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        for job_id in job_ids:
            stderr = op.read_stderr(job_id)
            assert b"static-bin" in stderr
            assert b"test" in stderr

    @authors("krasovav")
    def test_two_different_volumes_with_layers(self):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="./static_cat && ls -d /tmpfs /local_disk 1>&2 && ls /tmpfs /local_disk 1>&2",
            file="//tmp/static_cat",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "volumes": {
                        "1": {
                            "layers": [
                                {
                                    "path": "//tmp/layer1"
                                },
                            ],
                            "disk_request": {
                                "type": "tmpfs",
                                "disk_space": 1024 * 1024
                            }
                        },
                        "2": {
                            "layers": [
                                {
                                    "path": "//tmp/layer2"
                                },
                            ],
                            "disk_request": {
                                "type": "local_disk",
                                "disk_space": 1024 * 1024
                            }
                        }
                    },
                    "job_volumes_mounts": [
                        {
                            "volume_id": "1",
                            "mount_path": "/tmpfs"
                        },
                        {
                            "volume_id": "2",
                            "mount_path": "/local_disk"
                        }
                    ],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        for job_id in job_ids:
            stderr = op.read_stderr(job_id)
            assert b"static-bin" in stderr
            assert b"tmpfs" in stderr
            assert b"local_disk" in stderr
            assert b"test" in stderr

    @authors("krasovav")
    @pytest.mark.parametrize("outer", ["local_disk", "tmpfs"])
    @pytest.mark.parametrize("inner", ["tmpfs", "local_disk"])
    def test_two_volumes_with_layers_inside_each_other(self, outer, inner):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="./static_cat && ls -d /outer /outer/inner 1>&2 && ls /outer /outer/inner 1>&2",
            file="//tmp/static_cat",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "volumes": {
                        "1": {
                            "layers": [
                                {
                                    "path": "//tmp/layer1"
                                },
                            ],
                            "disk_request": {
                                "type": outer,
                                "disk_space": 1024 * 1024
                            }
                        },
                        "2": {
                            "layers": [
                                {
                                    "path": "//tmp/layer2"
                                },
                            ],
                            "disk_request": {
                                "type": inner,
                                "disk_space": 1024 * 1024
                            }
                        }
                    },
                    "job_volumes_mounts": [
                        {
                            "volume_id": "1",
                            "mount_path": "/outer"
                        },
                        {
                            "volume_id": "2",
                            "mount_path": "/outer/inner"
                        }
                    ],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        for job_id in job_ids:
            stderr = op.read_stderr(job_id)
            assert b"static-bin" in stderr
            assert b"inner" in stderr
            assert b"outer" in stderr
            assert b"test" in stderr

    @authors("krasovav")
    def test_nested_volume_mount_over_hidden_symlink(self, tmp_path):
        root = tmp_path / "root"
        (root / "outer").mkdir(parents=True)
        (root / "old_target").mkdir()
        (root / "outer" / "inner").symlink_to("../old_target")

        inner = tmp_path / "inner"
        inner.mkdir()
        (inner / "marker").touch()

        for directory in (root, inner):
            layer = io.BytesIO()
            with tarfile.open(fileobj=layer, mode="w") as archive:
                for entry in directory.iterdir():
                    archive.add(entry, arcname=entry.name)
            layer_path = f"//tmp/{directory.name}_layer"
            create("file", layer_path)
            write_file(layer_path, layer.getvalue())

        op = run_test_vanilla(
            "for path in /outer/inner/marker /old_target/marker; do "
            'if test -f "$path"; then echo "$path" >&2; fi; done',
            track=True,
            spec={"max_failed_job_count": 1},
            task_patch={
                "volumes": {
                    "root": {"layers": rootfs_layers("//tmp/root_layer")},
                    "outer": {"disk_request": {"type": "tmpfs", "disk_space": 1024 * 1024}},
                    "inner": {
                        "layers": [{"path": "//tmp/inner_layer"}],
                        "disk_request": {"type": "tmpfs", "disk_space": 1024 * 1024},
                    },
                },
                "job_volume_mounts": [
                    {"volume_id": "root", "mount_path": "/"},
                    {"volume_id": "outer", "mount_path": "/outer"},
                    {"volume_id": "inner", "mount_path": "/outer/inner"},
                ],
            },
        )
        job_id, = op.list_jobs()
        assert op.read_stderr(job_id).splitlines() == [b"/outer/inner/marker"]

    @authors("psushin")
    @pytest.mark.parametrize("volume_type", ["root", "local_disk", "tmpfs"])
    def test_bad_layer(self, volume_type):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        with raises_yt_error("Node .* has no child with key .*"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="./static_cat && ls / 1>&2",
                file="//tmp/static_cat",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "volumes": {
                            "1": {
                                "layers": [
                                    {"path": "//tmp/layer1"},
                                    {"path": "//tmp/bad_layer"},
                                ] + ([{"path": ROOTFS_LAYER_PATH}] if volume_type == "root" else []),
                                "disk_request": None if volume_type == "root" else {
                                    "type": volume_type,
                                    "disk_space": 1024 * 1024
                                }
                            }
                        },
                        "job_volumes_mounts": [
                            {
                                "volume_id": "1",
                                "mount_path": "/" if volume_type == "root" else "/sandbox"
                            }
                        ],
                    },
                },
            )

    @authors("galtsev")
    @pytest.mark.timeout(600)
    def test_default_base_layer(self):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        remove_default_layer_path()
        op = map(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=with_breakpoint("./static_cat && echo MAPPER_RAN >&2; BREAKPOINT"),
            file="//tmp/static_cat",
            spec={
                "max_failed_job_count": 1,
                "default_base_layer_path": ROOTFS_LAYER_PATH,
                "mapper": {
                    "tmpfs_path": ".",
                    "tmpfs_size": 1024 * 1024,
                },
            },
        )

        job_id, = wait_breakpoint(op)
        # The controller agent prepends the system layer independently of the operation spec.
        assert get_job_root_volume_layer_paths(job_id)[1:] == [ROOTFS_LAYER_PATH]
        release_breakpoint(job_id=job_id)
        op.track()
        assert b"MAPPER_RAN" in op.read_stderr(job_id)

    @authors("galtsev")
    @pytest.mark.timeout(600)
    def test_default_base_layer_with_layer_paths(self):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0}], sorted_by="k")
        remove_default_layer_path()
        op = map_reduce(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            mapper_command=with_breakpoint("./static_cat && echo MAPPER_RAN >&2; BREAKPOINT", "mapper"),
            reducer_command=with_breakpoint("if [ ! -e /test ]; then exit 1; fi; cat; BREAKPOINT", "reducer"),
            mapper_file=["//tmp/static_cat"],
            sort_by=["k"],
            spec={
                "max_failed_job_count": 1,
                "default_base_layer_path": ROOTFS_LAYER_PATH,
                "reducer": {
                    "layer_paths": ["//tmp/layer2", ROOTFS_LAYER_PATH],
                },
            },
        )

        mapper_job_id, = wait_breakpoint(op, breakpoint_name="mapper")
        assert get_job_root_volume_layer_paths(mapper_job_id)[1:] == [ROOTFS_LAYER_PATH]
        release_breakpoint(breakpoint_name="mapper", job_id=mapper_job_id)

        reducer_job_id, = wait_breakpoint(op, breakpoint_name="reducer")
        assert get_job_root_volume_layer_paths(reducer_job_id)[1:] == ["//tmp/layer2", ROOTFS_LAYER_PATH]
        release_breakpoint(breakpoint_name="reducer", job_id=reducer_job_id)

        op.track()
        assert b"MAPPER_RAN" in op.read_stderr(mapper_job_id)

    @authors("ngc224")
    def test_layer_with_environment_formatter(self):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="./static_cat && test -x \"$CUSTOM_SANDBOX/static_cat\" && ls / 1>&2",
            file="//tmp/static_cat",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                    "environment": {
                        "CUSTOM_SANDBOX": "$(SandboxPath)",
                    },
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        for job_id in job_ids:
            stderr = op.read_stderr(job_id)
            assert b"static-bin" in stderr

    @authors("ngc224")
    def test_layer_with_files(self):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        create("file", "//tmp/file")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        write_file("//tmp/file", b"FILE_CONTENT")

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="./static_cat file 1>&2 && ls / 1>&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                    "file_paths": ["//tmp/static_cat", "//tmp/file"],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        for job_id in job_ids:
            stderr = op.read_stderr(job_id)
            assert b"FILE_CONTENT" in stderr
            assert b"static-bin" in stderr


class TestLayerMediaRestrictions(TestPortoLayersBase):
    MEDIUM_CONFIG = {
        "default": {},
        "ssd": {},
    }

    @authors("yuryalekseev")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize(
        "allowed_media, user_layer, system_layer, expect_reject",
        [
            pytest.param(["ssd"], "//tmp/layer_hdd", None, True, id="hdd_layer"),
            pytest.param(["ssd"], "//tmp/layer_ssd", None, False, id="ssd_layer"),
            pytest.param(["ssd"], "//tmp/layer_ssd", "//tmp/layer_hdd", True, id="hdd_system_layer"),
            pytest.param([], "//tmp/layer_hdd", None, False, id="no_restrictions"),
        ],
    )
    def test_layer_media_restrictions(self, allowed_media, user_layer, system_layer, expect_reject):
        create_account("ssd_account")
        set_account_disk_space_limit("ssd_account", 1024 ** 3, "ssd")

        create("file", "//tmp/layer_ssd", attributes={"primary_medium": "ssd", "account": "ssd_account"})
        write_file("//tmp/layer_ssd", open("layers/static-bin.tar", "rb").read())

        create("file", "//tmp/layer_hdd")
        write_file("//tmp/layer_hdd", open("layers/static-bin.tar", "rb").read())

        create("file", "//tmp/rootfs_ssd", attributes={"primary_medium": "ssd", "account": "ssd_account"})
        with open("rootfs/rootfs.tar.gz", "rb") as rootfsFile:
            write_file("//tmp/rootfs_ssd", None, input_stream=rootfsFile)

        update_controller_agent_config("system_layer_path", system_layer)
        update_controller_agent_config("layer_media_restrictions", allowed_media)

        op = vanilla(
            track=False,
            spec={
                "max_failed_job_count": 1,
                "tasks": {
                    "task": {
                        "job_count": 1,
                        "layer_paths": [user_layer, "//tmp/rootfs_ssd"],
                        "command": "echo LAYER_OK",
                    },
                },
            },
        )
        if expect_reject:
            with raises_yt_error("which is not allowed on this cluster"):
                op.track()
            assert op.get_state() == "failed"
        else:
            op.track()
            assert op.get_job_count("completed") == 1

    @authors("yuryalekseev")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize(
        "probing_layer, expect_reject",
        [
            pytest.param("//tmp/probe_layer_hdd", True, id="hdd_probing_layer"),
            pytest.param("//tmp/probe_layer_ssd", False, id="ssd_probing_layer"),
        ],
    )
    def test_probing_base_layer_media_restrictions(self, probing_layer, expect_reject):
        create_account("ssd_account")
        set_account_disk_space_limit("ssd_account", 1024 ** 3, "ssd")

        def create_layer(path, medium=None):
            if medium:
                create("file", path, attributes={"primary_medium": medium, "account": "ssd_account"})
            else:
                create("file", path)
            with open("rootfs/rootfs.tar.gz", "rb") as rootfs_file:
                write_file(path, None, input_stream=rootfs_file)

        create_layer("//tmp/rootfs_ssd", "ssd")
        create_layer(probing_layer, None if expect_reject else "ssd")

        create("file", "//tmp/job_file")
        write_file("//tmp/job_file", b"ok")

        remove_default_layer_path()
        update_controller_agent_config("system_layer_path", None)
        update_controller_agent_config("layer_media_restrictions", ["ssd"])

        op = vanilla(
            track=False,
            spec={
                "max_failed_job_count": 1,
                "default_base_layer_path": "//tmp/rootfs_ssd",
                "job_experiment": {
                    "base_layer_path": probing_layer,
                },
                "tasks": {
                    "task": {
                        "job_count": 1,
                        "file_paths": ["//tmp/job_file"],
                        "command": "echo JOB_OK",
                    },
                },
            },
        )
        if expect_reject:
            with raises_yt_error(
                f'Layer {probing_layer} is stored on medium "default" which is not allowed on this cluster',
                required=False,
            ) as error:
                op.track()
            if not error:
                pytest.xfail("layer probing experiment cannot be enabled, see YT-30501")
            assert op.get_state() == "failed"
        else:
            op.track()
            assert op.get_job_count("completed") == 1


class TestRootFS(TestLayersBase):
    USE_PORTO = True

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        }
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_table_replication_factor": 1,
            "default_file_replication_factor": 1,
        }
    }

    @authors("ignat")
    def test_homedir(self):
        op = run_test_vanilla(
            with_breakpoint('set -e; test -d /home/yt_slot_0; touch /home/yt_slot_0/my_file; ls /slot/home >&2; BREAKPOINT'),
        )

        job_ids = wait_breakpoint(op)
        assert len(job_ids) == 1

        job_id = job_ids[0]
        # NB: Stderr may lag behind the breakpoint: the node returns it empty until it marks the job running.
        wait(lambda: op.read_stderr(job_id).decode("ascii").strip() == "my_file")


class TestPrivateDirectory(TestLayersBase):
    USE_PORTO = True

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                # The cache must not reserve a fraction of the shared host filesystem.
                "chunk_cache": {"disk_space_gap_ratio": 0.0},
            },
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "max_job_aborts_until_operation_failure": {"other": 1},
        },
    }

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "do_not_set_user_id": True,
                "job_environment": {
                    "type": "porto",
                },
            },
        }
    }

    _SCRIPT = textwrap.dedent(
        """\
        import errno
        import sys
        from pathlib import Path

        for name in ("private", "empty"):
            path = Path(sys.argv[1]) / name
            assert path.is_dir()
            assert list(path.iterdir()) == []
            assert not (path / "host_file").exists()

            try:
                path.chmod(0o777)
            except OSError as error:
                assert error.errno == errno.EROFS, error
            else:
                assert False

            try:
                (path / "user_file").touch()
            except OSError as error:
                assert error.errno == errno.EROFS, error
            else:
                assert False
        """
    )

    @authors("dann239")
    @pytest.mark.parametrize("disable_rbind_root_volume", [False, True])
    def test_private_directory(self, disable_rbind_root_volume):
        create("file", "//tmp/exec.tar.gz")
        write_file("//tmp/exec.tar.gz", open("rootfs/exec.tar.gz", "rb").read())
        create("file", "//tmp/rootfs.tar.gz")
        write_file("//tmp/rootfs.tar.gz", open("rootfs/rootfs.tar.gz", "rb").read())
        layer_paths = ["//tmp/exec.tar.gz", "//tmp/rootfs.tar.gz"]

        create("file", "//tmp/script.py")
        write_file("//tmp/script.py", self._SCRIPT.encode())

        op = run_test_vanilla(
            with_breakpoint("BREAKPOINT ; python3 script.py .."),
            task_patch={
                "layer_paths": layer_paths,
                "file_paths": ["//tmp/script.py"],
            },
            spec={
                "enable_root_volume_disk_quota": disable_rbind_root_volume,
                "max_failed_job_count": 1,
            },
        )

        job_id = wait_breakpoint(op)[0]
        private_path = os.path.normpath(
            f'{op.get_job_node_orchid(job_id)["exec_attributes"]["job_proxy_socket_path"]}/../../private'
        )
        assert os.path.isdir(private_path)
        private_file = os.path.join(private_path, "host_file")
        with open(private_file, "w") as f:
            f.write("private contents")

        wait(lambda: op.get_job_phase(job_id) == "running")
        shell_output = run_job_shell_command(
            job_id,
            command=" && ".join([
                "cd ../sandbox",
                "python3 script.py ..",
                events_on_fs().notify_event_cmd("shell_checked"),
            ]),
        )
        assert events_on_fs().check_event("shell_checked"), shell_output

        release_breakpoint(job_id=job_id)
        op.track()
        wait(lambda: not os.path.exists(private_file))

    @authors("dann239")
    @pytest.mark.parametrize("shared_root", [False, True])
    @pytest.mark.parametrize("disable_rbind_root_volume", [False, True])
    def test_private_directory_in_sidecar(self, shared_root, disable_rbind_root_volume):
        sidecar_root_id = "job_root" if shared_root else "sidecar_root"
        volumes = {"job_root": {"layers": rootfs_layers()}}
        if not shared_root:
            volumes[sidecar_root_id] = {"layers": rootfs_layers()}

        op = run_test_vanilla(
            with_breakpoint(" && ".join([
                "BREAKPOINT",
                events_on_fs().wait_event_cmd("sidecar_checked"),
            ])),
            task_patch={
                "volumes": volumes,
                "job_volume_mounts": [{"volume_id": "job_root", "mount_path": "/"}],
                "sidecars": {
                    "check": {
                        "command": " && ".join([
                            events_on_fs().wait_event_cmd("check_sidecar"),
                            "python3 -c " + shlex.quote(self._SCRIPT) + " /slot",
                            events_on_fs().notify_event_cmd("sidecar_checked"),
                        ]),
                        "restart_policy": "fail_on_error",
                        "sidecar_volume_mounts": [
                            {"volume_id": sidecar_root_id, "mount_path": "/"},
                        ],
                    },
                },
            },
            spec={
                "enable_root_volume_disk_quota": disable_rbind_root_volume,
                "max_failed_job_count": 1,
            },
        )

        job_id = wait_breakpoint(op)[0]
        private_path = os.path.normpath(
            f'{op.get_job_node_orchid(job_id)["exec_attributes"]["job_proxy_socket_path"]}/../../private'
        )
        private_file = os.path.join(private_path, "host_file")
        with open(private_file, "w") as f:
            f.write("private contents")

        events_on_fs().notify_event("check_sidecar")
        release_breakpoint(job_id=job_id)
        op.track()
        wait(lambda: not os.path.exists(private_file))


class TestProbingLayer(TestPortoLayersBase):
    NUM_NODES = 5
    NUM_TEST_PARTITIONS = 5

    INPUT_TABLE = "//tmp/input_table"
    OUTPUT_TABLE = "//tmp/output_table"

    MAX_TRIES = 3

    @staticmethod
    def create_tables(job_count):
        create("table", TestProbingLayer.INPUT_TABLE)
        create("table", TestProbingLayer.OUTPUT_TABLE)

        for key in range(job_count):
            write_table(f"<append=%true>{TestProbingLayer.INPUT_TABLE}", [{"k": key, "layer": "LAYER"}])

    @staticmethod
    def get_spec(user_slots, **options):
        spec = {
            "default_base_layer_path": "//tmp/layer2",
            "job_experiment": {
                "base_layer_path": "//tmp/layer1",
                "alert_on_any_treatment_failure": True,
            },
            "mapper": {
                "format": "json",
            },
            "data_weight_per_job": 1,
            "resource_limits": {
                "user_slots": user_slots,
            },
        }
        return update(spec, options)

    @staticmethod
    def run_map(command, job_count, user_slots, **options):
        op = map(
            in_=TestProbingLayer.INPUT_TABLE,
            out=TestProbingLayer.OUTPUT_TABLE,
            command=command,
            spec=TestProbingLayer.get_spec(user_slots, **options),
        )

        assert get(f"{TestProbingLayer.INPUT_TABLE}/@row_count") == get(f"{TestProbingLayer.OUTPUT_TABLE}/@row_count")

        assert op.get_job_count("completed") == job_count

        return op

    @staticmethod
    def run_sort(user_slots, **options):
        op = sort(
            in_=TestProbingLayer.INPUT_TABLE,
            out=TestProbingLayer.OUTPUT_TABLE,
            sort_by="k",
            spec=TestProbingLayer.get_spec(user_slots, **options),
        )

        assert get(f"{TestProbingLayer.INPUT_TABLE}/@row_count") == get(f"{TestProbingLayer.OUTPUT_TABLE}/@row_count")

        return op

    @authors("galtsev")
    @pytest.mark.skip(reason="YT-21152, probing is tested in TestJobExperiment")
    @pytest.mark.flaky(max_runs=5)
    @pytest.mark.timeout(600)
    def test_probing_layer_success(self):
        self.setup_files()

        job_count = 20
        self.create_tables(job_count)

        command = (
            "if test -e /test; then "
            "    sed 's/LAYER/control/'; sleep 0.1; "
            "else "
            "    sed 's/LAYER/treatment/'; "
            "fi"
        )

        max_tries = 10
        for try_count in range(max_tries + 1):
            op = self.run_map(command, job_count, user_slots=2)

            assert op.get_job_count("failed") == 0

            counter = Counter([row["layer"] for row in read_table(self.OUTPUT_TABLE)])

            if counter["control"] >= 1 and counter["treatment"] >= 2:
                break

        assert try_count < max_tries

    @authors("galtsev")
    @pytest.mark.skip(reason="YT-21152, probing is tested in TestJobExperiment")
    @pytest.mark.flaky(max_runs=5)
    @pytest.mark.timeout(600)
    def test_probing_layer_failure(self):
        self.setup_files()

        job_count = 7
        self.create_tables(job_count)

        command = (
            "if test -e /test; then "
            "    sed 's/LAYER/control/g'; sleep 0.1; "
            "else "
            "    sed 's/LAYER/treatment/g'; exit 1; "
            "fi"
        )

        alert_count = 0

        for try_count in range(self.MAX_TRIES + 1):
            op = self.run_map(command, job_count, user_slots=2)

            assert op.get_job_count("failed") == 0

            counter = Counter([row["layer"] for row in read_table(self.OUTPUT_TABLE)])
            assert counter["control"] == job_count
            assert counter["treatment"] == 0

            assert op.get_job_count("aborted") == 0 or "base_layer_probe_failed" in op.get_alerts()

            if "base_layer_probe_failed" in op.get_alerts():
                alert_count += 1

            if op.get_job_count("aborted") >= 2:
                break

        assert try_count < self.MAX_TRIES

        assert alert_count >= 1

    @authors("galtsev")
    @pytest.mark.skip(reason="YT-21152, probing is tested in TestJobExperiment")
    @pytest.mark.flaky(max_runs=5)
    @pytest.mark.parametrize("options", [
        {"fail_on_job_restart": True},
        {"mapper": {"layer_paths": ["//tmp/layer2", ROOTFS_LAYER_PATH]}},
        {"max_speculative_job_count_per_task": 0},
        {"try_avoid_duplicating_jobs": True},
    ])
    @pytest.mark.timeout(600)
    def test_probing_layer_disabled(self, options):
        self.setup_files()

        job_count = 7
        self.create_tables(job_count)

        command = (
            "if test -e /test; then "
            "    sed 's/LAYER/control/g'; "
            "else "
            "    sed 's/LAYER/treatment/g'; "
            "fi"
        )

        op = self.run_map(command, job_count, user_slots=1, **options)

        assert op.get_job_count("failed") == 0

        counter = Counter([row["layer"] for row in read_table(self.OUTPUT_TABLE)])
        assert counter["control"] == job_count
        assert counter["treatment"] == 0

        assert op.get_job_count("aborted") == 0

    @authors("galtsev")
    @pytest.mark.skip(reason="YT-21152, probing is tested in TestJobExperiment")
    @pytest.mark.flaky(max_runs=5)
    @pytest.mark.timeout(600)
    def test_probing_layer_races(self):
        self.setup_files()

        job_count = 10
        self.create_tables(job_count)

        command = (
            "if test -e /test; then "
            "    sed 's/LAYER/control/'; "
            "else "
            "    sed 's/LAYER/treatment/'; "
            "fi"
        )

        for iterations in range(3):
            for try_count in range(self.MAX_TRIES + 1):
                op = self.run_map(command, job_count, user_slots=2 + iterations)

                assert op.get_job_count("failed") == 0

                if op.get_job_count("aborted") >= 1:
                    break

            assert try_count < self.MAX_TRIES

    @authors("galtsev")
    @pytest.mark.skip(reason="YT-21152, probing is tested in TestJobExperiment")
    @pytest.mark.flaky(max_runs=5)
    @pytest.mark.timeout(600)
    def test_probing_layer_alert(self):
        self.setup_files()

        job_count = 10
        self.create_tables(job_count)
        alert_count = 0

        for control_failure_rate in range(2, 5):
            for treatment_failure_rate in range(2, 5):

                command = (
                    f"if test -e /test; then "
                    f"    if [ $(($RANDOM % {control_failure_rate})) -eq 0 ]; then "
                    f"        exit 1; "
                    f"    fi; "
                    f"    sed 's/LAYER/control/g'; "
                    f"else "
                    f"    if [ $(($RANDOM % {treatment_failure_rate})) -eq 0 ]; then "
                    f"        exit 1; "
                    f"    fi; "
                    f"    sed 's/LAYER/treatment/g'; "
                    f"fi"
                )

                op = self.run_map(command, job_count, user_slots=5, max_failed_job_count=1000)

                counter = Counter([row["layer"] for row in read_table(self.OUTPUT_TABLE)])

                if "base_layer_probe_failed" in op.get_alerts():
                    attributes = op.get_alerts()["base_layer_probe_failed"]["attributes"]
                    assert attributes["failed_control_job_count"] == op.get_job_count("failed")
                    assert attributes["succeeded_treatment_job_count"] > 0 or counter["treatment"] == 0
                    alert_count += 1

    @authors("galtsev")
    def test_probing_layer_crash(self):
        self.setup_files()

        job_count = 10
        self.create_tables(job_count)

        self.run_sort(user_slots=job_count)


class TestDockerImage(TestPortoLayersBase):
    INPUT_TABLE = "//tmp/input_table"
    OUTPUT_TABLE = "//tmp/output_table"
    COMMAND = "test -e /test && test -e /static-bin"
    IMAGE = "tmp/test-image"
    TAG_DOCUMENT_PATH = f"//{IMAGE}/_tags"

    @staticmethod
    def create_tables():
        create("table", TestDockerImage.INPUT_TABLE)
        create("table", TestDockerImage.OUTPUT_TABLE)

        write_table(TestDockerImage.INPUT_TABLE, [{"a": 1}])

    @staticmethod
    def create_mock_docker_image(document):
        create(
            "document",
            TestDockerImage.TAG_DOCUMENT_PATH,
            attributes={"value": document},
            recursive=True,
        )

    @staticmethod
    def create_mock_docker_image_with_env(tag, layers, env):
        # Env hangs off the tag entry as node attributes; old controller
        # agents ignore attributes and still parse the layers.
        entry = yson.yson_types.YsonList(layers)
        entry.attributes = {"env": env}
        TestDockerImage.create_mock_docker_image({tag: entry})

    @staticmethod
    def run_map(docker_image, command=COMMAND, **kwargs):
        spec = {
            "max_failed_job_count": 1,
            "mapper": {
                "docker_image": docker_image,
            },
        }
        spec["mapper"].update(kwargs)

        map(
            in_=TestDockerImage.INPUT_TABLE,
            out=TestDockerImage.OUTPUT_TABLE,
            command=command,
            spec=spec,
        )

    @authors("galtsev")
    @pytest.mark.timeout(180)
    def test_docker_image_success(self):
        self.setup_files()
        self.create_tables()

        tag = "tag"
        self.create_mock_docker_image({tag: ["//tmp/layer1", "//tmp/layer2", ROOTFS_LAYER_PATH]})

        self.run_map(f"{TestDockerImage.IMAGE}:{tag}")

    @authors("galtsev")
    @pytest.mark.timeout(180)
    def test_docker_image_and_layer_paths(self):
        self.setup_files()
        self.create_tables()

        tag = "tag"
        self.create_mock_docker_image({tag: ["//tmp/layer1", ROOTFS_LAYER_PATH]})

        self.run_map(f"{TestDockerImage.IMAGE}:{tag}", layer_paths=["//tmp/layer2"])

    @authors("yuryalekseev")
    @pytest.mark.timeout(180)
    def test_docker_image_env(self):
        self.setup_files()
        self.create_tables()

        tag = "tag"
        # HOME is part of the cluster-wide controller agent environment; the image must not override it.
        self.create_mock_docker_image_with_env(
            tag,
            ["//tmp/layer1", "//tmp/layer2", ROOTFS_LAYER_PATH],
            env=[
                "DOCKER_IMAGE_ENV=image",
                "SHARED_ENV=image",
                "HOME=/root",
                "DOCKER_IMAGE_DUP=first",
                "DOCKER_IMAGE_DUP=last",
                "LITERAL_VALUE=$(SandboxPath)",
            ],
        )

        self.run_map(
            f"{TestDockerImage.IMAGE}:{tag}",
            command=(
                'test "$DOCKER_IMAGE_ENV" = "image"'
                ' && test "$SHARED_ENV" = "user"'
                ' && test "$HOME" != "/root"'
                ' && test "$DOCKER_IMAGE_DUP" = "last"'
                " && test \"$LITERAL_VALUE\" = '$(SandboxPath)'"
            ),
            environment={"SHARED_ENV": "user"},
        )

    @authors("yuryalekseev")
    @pytest.mark.parametrize(
        "env, expected_error",
        [
            (["PATH_WITHOUT_EQUALS_SIGN", "VALID=yes"], "sets a malformed environment variable"),
            (["FOO BAR=1"], "sets an invalid environment variable"),
            (["=value"], "sets an invalid environment variable"),
        ],
    )
    @pytest.mark.timeout(180)
    def test_docker_image_env_rejected(self, env, expected_error):
        self.setup_files()
        self.create_tables()

        self.create_mock_docker_image_with_env(
            "bad_env",
            ["//tmp/layer1", "//tmp/layer2", ROOTFS_LAYER_PATH],
            env=env,
        )
        with raises_yt_error(expected_error):
            self.run_map(f"{TestDockerImage.IMAGE}:bad_env")

    @authors("yuryalekseev")
    @pytest.mark.timeout(180)
    def test_docker_image_env_spec_rejected(self):
        self.setup_files()
        self.create_tables()

        with raises_yt_error('Option "docker_image_environment" is not allowed in the spec'):
            self.run_map(f"{TestDockerImage.IMAGE}:tag", docker_image_environment={"FOO": "bar"})
        for stage in ("mapper", "reduce_combiner"):
            with raises_yt_error('Option "docker_image_environment" is not allowed in the spec'):
                map_reduce(
                    in_=TestDockerImage.INPUT_TABLE,
                    out=TestDockerImage.OUTPUT_TABLE,
                    mapper_command="cat",
                    reducer_command="cat",
                    reduce_combiner_command="cat",
                    sort_by=["a"],
                    spec={
                        "max_failed_job_count": 1,
                        stage: {"docker_image_environment": {"FOO": "bar"}},
                    },
                )

    @authors("galtsev")
    @pytest.mark.timeout(180)
    def test_default_docker_tag(self):
        self.setup_files()
        self.create_tables()

        default_docker_tag = "latest"
        self.create_mock_docker_image({default_docker_tag: ["//tmp/layer1", "//tmp/layer2", ROOTFS_LAYER_PATH]})

        self.run_map(f"{TestDockerImage.IMAGE}")

    @authors("galtsev")
    @pytest.mark.timeout(180)
    def test_no_tag(self):
        self.setup_files()
        self.create_tables()

        tag = "tag"
        wrong_tag = "wrong_tag"
        self.create_mock_docker_image({tag: ["//tmp/layer1", "//tmp/layer2"]})

        with raises_yt_error(f'No tag "{wrong_tag}" in "{TestDockerImage.TAG_DOCUMENT_PATH}", available tags are [{tag}]'):
            self.run_map(f"{TestDockerImage.IMAGE}:{wrong_tag}")

    @authors("galtsev")
    @pytest.mark.timeout(180)
    def test_no_image(self):
        self.setup_files()
        self.create_tables()

        with raises_yt_error(f'Failed to read tags from "{TestDockerImage.TAG_DOCUMENT_PATH}"'):
            self.run_map(f"{TestDockerImage.IMAGE}:tag")

    @authors("galtsev")
    @pytest.mark.timeout(180)
    def test_wrong_tag_document_type(self):
        self.setup_files()
        self.create_tables()

        self.create_mock_docker_image("wrong tag document type")

        with raises_yt_error(f'Tags document "{TestDockerImage.TAG_DOCUMENT_PATH}" is not a map'):
            self.run_map(f"{TestDockerImage.IMAGE}:tag")

    @authors("khlebnikov")
    @pytest.mark.timeout(180)
    def test_invalid_external_image(self):
        self.create_tables()

        with raises_yt_error('External docker image is not supported in Porto job environment'):
            self.run_map(self.INVALID_EXTERNAL_IMAGE)


class TestDockerImageRevival(TestDockerImage):
    # There are component restarts.
    ENABLE_MULTIDAEMON = False

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "snapshot_period": 500,
        },
    }

    @authors("yuryalekseev")
    @pytest.mark.timeout(300)
    def test_docker_image_env_revival(self):
        self.setup_files()
        self.create_tables()

        tag = "tag"
        self.create_mock_docker_image_with_env(
            tag,
            ["//tmp/layer1", "//tmp/layer2", ROOTFS_LAYER_PATH],
            env=["DOCKER_IMAGE_ENV=image", "LITERAL_VALUE=$(SandboxPath)"],
        )

        op = map(
            in_=TestDockerImage.INPUT_TABLE,
            out=TestDockerImage.OUTPUT_TABLE,
            track=False,
            command=with_breakpoint(
                'test "$DOCKER_IMAGE_ENV" = "image"'
                " && test \"$LITERAL_VALUE\" = '$(SandboxPath)'"
                " && cat"
                " && BREAKPOINT"
            ),
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "docker_image": f"{TestDockerImage.IMAGE}:{tag}",
                },
            },
        )

        # Hold the job so that the retried one is started by the revived controller.
        job_id, = wait_breakpoint(op)
        op.wait_for_fresh_snapshot()
        with Restarter(self.Env, CONTROLLER_AGENTS_SERVICE):
            time.sleep(10)
        op.ensure_running()

        abort_job(job_id)
        # The aborted job's breakpoint is still registered, pick the fresh one.
        breakpoint_job_ids = wait_breakpoint(op, check_fn=lambda ids: any(j != job_id for j in ids))
        retry_job_id = next(j for j in breakpoint_job_ids if j != job_id)
        release_breakpoint(job_id=retry_job_id)
        op.track()


class TestLayerCacheBase(TestPortoLayersBase):
    NUM_NODES = 1

    def setup_files(self):
        create("file", "//tmp/layer1", attributes={"replication_factor": 1})
        write_file("//tmp/layer1", open("layers/static-bin.tar", "rb").read())

    def _get_node_debug_logs(self, filter_string):
        writers = self.Env.configs["node"][0]["logging"]["writers"]
        node_debug_logs_filename = None
        for writer_name in writers:
            if "debug" in writer_name:
                node_debug_logs_filename = writers[writer_name]["file_name"]
                break
        assert node_debug_logs_filename is not None

        if node_debug_logs_filename.endswith(".zst"):
            compressed_file = open(node_debug_logs_filename, "rb")
            decompressor = zstd.ZstdDecompressor()
            binary_reader = decompressor.stream_reader(compressed_file, read_size=8192)
            logfile = io.TextIOWrapper(binary_reader, encoding="utf-8", errors="ignore")
        elif node_debug_logs_filename.endswith(".gz"):
            logfile = gzip.open(node_debug_logs_filename, "b")
        else:
            logfile = open(node_debug_logs_filename, "b")

        def _filter(line):
            return filter_string in line

        return [line for line in logfile if _filter(line)]


class TestLayerCacheEviction(TestLayerCacheBase):
    NUM_NODES = 1

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
        "data_node": {
            "volume_manager": {
                "enable_layers_cache": True,
                "cache_capacity_fraction": 1.0,
                "layer_locations": [
                    {
                        # The three unpacked layers total about 224 MB. Leave
                        # room for active volumes and filesystem overhead.
                        "quota": 384 * 1024 * 1024,
                    },
                ],
            },
        },
    }

    @authors("pogorelov")
    def test_layer_not_evicted(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        node = nodes[0]

        print_debug("Node config: ", get(f"//sys/cluster_nodes/{node}/orchid/config"))

        profiler = profiler_factory().at_node(node)
        cache_missed_counter = profiler.counter("exec_node/layer_cache/missed_count")
        cache_hit_counter = profiler.with_tags({"hit_type": "sync"}).counter("exec_node/layer_cache/hit_count")

        finished_job_counter = profiler.with_tags({"origin": "scheduler"}).counter("job_controller/job_final_state")

        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="cat",
            spec={
                "fail_on_job_restart": True,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                },
            },
        )

        # Count only the user layer; the system and rootfs layers are cached too.
        logs = filter_layer_cache_logs(self._get_node_debug_logs("Layer added to cache"), "//tmp/layer1")
        assert len(logs) == 1
        logs = filter_layer_cache_logs(self._get_node_debug_logs("Layer removed from cache"), "//tmp/layer1")
        assert len(logs) == 0

        # We want to ensure layer cache metrics are collected, so we wait for latest metrics collection to get correct missed layer count.
        wait(lambda: finished_job_counter.get_delta() == 1)

        # We call IsLayeeCached that do Find and increase missed counter.
        assert cache_missed_counter.get_delta() > 0

        layer_missed_count = cache_missed_counter.get_delta()

        # The aggregate hit counter includes the user, system, and rootfs layers.
        assert cache_hit_counter.get_delta() == 3

        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="cat",
            spec={
                "fail_on_job_restart": True,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                },
            },
        )

        logs = filter_layer_cache_logs(self._get_node_debug_logs("Layer added to cache"), "//tmp/layer1")
        assert len(logs) == 1
        logs = filter_layer_cache_logs(self._get_node_debug_logs("Layer removed from cache"), "//tmp/layer1")
        assert len(logs) == 0

        # We want to ensure layer cache metrics are collected, so we wait for latest metrics collection to get correct missed layer count.
        wait(lambda: finished_job_counter.get_delta() == 2)

        assert cache_missed_counter.get_delta() == layer_missed_count
        # Each layer is hit once in the first map and twice in the second.
        wait(lambda: cache_hit_counter.get_delta() > 8)


class TestLayerCacheResurrection(TestLayerCacheBase):
    NUM_NODES = 1

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
        "data_node": {
            "volume_manager": {
                "enable_layers_cache": True,
                "cache_capacity_fraction": 1.0,
                "layer_locations": [
                    {
                        # Size of unpacked layer layers/static-bin.tar is 3207704.
                        "quota": 1 * 1024 * 1024,
                    },
                ],
            },
        },
        "job_resource_manager": {
            "resource_limits": {
                "cpu": 2,
                "user_slots": 2,
            },
        },
    }

    @authors("pogorelov")
    def test_layer_not_evicted(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        node = nodes[0]

        profiler = profiler_factory().at_node(node)
        cache_missed_counter = profiler.counter("exec_node/layer_cache/missed_count")
        cache_hit_counter = profiler.with_tags({"hit_type": "sync"}).counter("exec_node/layer_cache/hit_count")

        finished_job_counter = profiler.with_tags({"origin": "scheduler"}).counter("job_controller/job_final_state")

        op1 = map(
            track=False,
            in_="//tmp/t_in",
            out="<append=%true>//tmp/t_out",
            command=with_breakpoint("cat; BREAKPOINT"),
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                },
            },
        )

        job_id, = wait_breakpoint(op1, job_count=1)

        logs = filter_layer_cache_logs(self._get_node_debug_logs("Layer added to cache"), "//tmp/layer1")
        assert len(logs) == 1
        logs = filter_layer_cache_logs(self._get_node_debug_logs("Layer removed from cache"), "//tmp/layer1")
        assert len(logs) == 1

        # Wait some time for sensors to be collected.
        time.sleep(1)

        # We call IsLayeeCached that do Find and increase missed counter.
        assert cache_missed_counter.get_delta() > 0

        cache_hit_count = cache_hit_counter.get_delta()

        map(
            in_="//tmp/t_in",
            out="<append=%true>//tmp/t_out",
            command="cat",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                },
            },
        )

        # We want to ensure layer cache metrics are collected, so we wait for latest metrics collection to get correct missed layer count.
        wait(lambda: finished_job_counter.get_delta() == 1)
        assert cache_hit_counter.get_delta() > cache_hit_count

        logs = filter_layer_cache_logs(self._get_node_debug_logs("Layer added to cache"), "//tmp/layer1")
        assert len(logs) == 2
        logs = filter_layer_cache_logs(self._get_node_debug_logs("Layer removed from cache"), "//tmp/layer1")
        assert len(logs) == 2

        release_breakpoint()
        op1.track()


@authors("khlebnikov")
class TestCriDockerImage(TestLayersBase):
    JOB_ENVIRONMENT_TYPE = "cri"

    INPUT_TABLE = "//tmp/input_table"
    OUTPUT_TABLE = "//tmp/output_table"
    MAP_COMMAND = "cat"

    def create_tables(self):
        create("table", self.INPUT_TABLE)
        create("table", self.OUTPUT_TABLE)

        write_table(self.INPUT_TABLE, [{"a": 1}])

    def run_map(self, **kwargs):
        return map(
            in_=self.INPUT_TABLE,
            out=self.OUTPUT_TABLE,
            command=self.MAP_COMMAND,
            spec={
                "max_failed_job_count": 1,
                "mapper": kwargs,
            },
        )

    @authors("khlebnikov")
    @pytest.mark.timeout(180)
    def test_invalid_external_image(self):
        self.create_tables()

        with raises_yt_error('Failed to pull docker image'):
            self.run_map(docker_image=self.INVALID_EXTERNAL_IMAGE)

    @authors("khlebnikov")
    @pytest.mark.timeout(180)
    def test_unsupported_layers(self):
        self.create_tables()

        create("file", "//tmp/empty_layer")
        write_file("//tmp/empty_layer", b'\0'*1024)  # valid empty tar archive

        with raises_yt_error('Porto layers are not supported in CRI job environment'):
            self.run_map(layer_paths=["//tmp/empty_layer"])

    def _poll_until_shell_exited(self, job_id, shell_id):
        output = ""
        try:
            while True:
                rsp = poll_job_shell(job_id, operation="poll", shell_id=shell_id)
                output += rsp["output"]
        except YtResponseError as err:
            if err.is_shell_exited():
                return output
            raise

    @authors("khlebnikov")
    @pytest.mark.timeout(180)
    def test_environment_variables(self):
        docker_image = self.Env.yt_config.default_docker_image
        self.create_tables()
        map(
            in_=self.INPUT_TABLE,
            out=self.OUTPUT_TABLE,
            spec={
                "mapper": {
                    "docker_image": docker_image,
                    "command": 'printenv | sed -E \'s#"#\\\\"#g;s#([^=]*)=(.*)#{name="\\1"; value="\\2";};#\'',
                    "environment": {
                        "MY_VARIABLE_A": "MY_VALUE_A",
                        "MY_VARIABLE_B": "MY_VALUE_B",
                    },
                },
                "secure_vault": {
                    "MY_SECRET_A": "SECRET_VALUE_A",
                    "MY_SECRET_B": "SECRET_VALUE_B",
                },
                "max_failed_job_count": 1,
            },
        )
        output = read_table(self.OUTPUT_TABLE)
        env = {row["name"]: row["value"] for row in output}
        assert len(output) == len(env)

        guid_regex = r'^[0-9a-fA-F]{1,8}-[0-9a-fA-F]{1,8}-[0-9a-fA-F]{1,8}-[0-9a-fA-F]{1,8}$'
        is_guid = lambda x: re.match(guid_regex, x) is not None  # noqa
        expected = {
            # set by job environment
            "USER": lambda x: re.match(r'^[a-z][-a-z0-9]*$', x) is not None,
            "LOGNAME": lambda x: x == env["USER"],
            # set by ytserver-exec
            "SHELL": lambda x: x == "/bin/bash",
            # set by docker image
            "PATH": lambda x: Set(x.split(':')).issuperset({"/bin", "/usr/bin", "/usr/local/bin"}),
            # set by default docker image
            "PYTHON_VERSION": lambda x: x,
            # set by bash
            "PWD": lambda x: x == env["HOME"],
            # set by controller agent to $(SandboxPath) and expanded by job proxy
            "HOME": lambda x: x[0] == "/",
            "TMPDIR": lambda x: x == env["HOME"],
            # set by controller agent
            "YT_OPERATION_ID": is_guid,
            "YT_JOB_ID": is_guid,
            "YT_JOB_INDEX": lambda x: x == "0",
            "YT_TASK_JOB_INDEX": lambda x: x == "0",
            "YT_JOB_COOKIE": lambda x: x == "0",
            "YT_JOB_DOCKER_IMAGE": lambda x: x == docker_image,
            # set by operation spec
            "MY_VARIABLE_A": lambda x: x == "MY_VALUE_A",
            "MY_VARIABLE_B": lambda x: x == "MY_VALUE_B",
            "YT_SECURE_VAULT_MY_SECRET_A": lambda x: x == "SECRET_VALUE_A",
            "YT_SECURE_VAULT_MY_SECRET_B": lambda x: x == "SECRET_VALUE_B",
            "YT_SECURE_VAULT": lambda x: x == '{"MY_SECRET_A"="SECRET_VALUE_A";"MY_SECRET_B"="SECRET_VALUE_B";}',
        }
        for name, test in expected.items():
            assert name in env
            assert test(env[name]), "Failed test for {}={}".format(name, env[name])

        op = run_test_vanilla(
            "sleep 100",
            task_patch={
                "docker_image": docker_image,
                "environment": {
                    "MY_VARIABLE_A": "MY_VALUE_A",
                    "MY_VARIABLE_B": "MY_VALUE_B",
                },
            },
            spec={
                "secure_vault": {
                    "MY_SECRET_A": "SECRET_VALUE_A",
                    "MY_SECRET_B": "SECRET_VALUE_B",
                },
            },
        )
        wait(lambda: op.list_jobs())

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        # TODO(faucct): fix it after https://github.com/ytsaurus/ytsaurus/issues/1042
        time.sleep(1)
        env = self._poll_until_shell_exited(
            job_id, poll_job_shell(job_id, operation="spawn", command="env")["shell_id"]
        )
        env = {
            key: value
            for line in env.splitlines()
            for key, sep, value in [line.partition("=")]
            if sep
        }
        expected["TMPDIR"] = lambda x: x == env["HOME"] + "/tmp"
        for name, test in expected.items():
            assert name in env
            assert test(env[name]), "Failed test for {}={}".format(name, env[name])

        abort_job(job_id)


@authors("psushin")
class TestTmpfsLayerCache(YTEnvSetup):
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
        "data_node": {
            "volume_manager": {
                "regular_tmpfs_layer_cache": {
                    "capacity": 10 * 1024 * 1024,
                    "layers_update_period": 100,
                },
                "nirvana_tmpfs_layer_cache": {
                    "capacity": 10 * 1024 * 1024,
                    "layers_update_period": 100,
                }
            }
        },
    }

    USE_PORTO = True

    def setup_files(self):
        create("file", "//tmp/layer1", attributes={"replication_factor": 1})
        file_name = "layers/static-bin.tar.gz"
        write_file("//tmp/layer1", open(file_name, "rb").read())

        create("file", "//tmp/static_cat", attributes={"replication_factor": 1})
        file_name = "layers/static_cat"
        write_file("//tmp/static_cat", open(file_name, "rb").read())

        set("//tmp/static_cat/@executable", True)

    def test_tmpfs_layer_cache(self):
        self.setup_files()

        orchid_path = "orchid/exec_node/slot_manager/root_volume_manager"

        for node in ls("//sys/cluster_nodes"):
            assert get("//sys/cluster_nodes/{0}/{1}/regular_tmpfs_cache/layer_count".format(node, orchid_path)) == 0
            assert get("//sys/cluster_nodes/{0}/{1}/nirvana_tmpfs_cache/layer_count".format(node, orchid_path)) == 0

        create("map_node", "//tmp/cached_layers")
        link("//tmp/layer1", "//tmp/cached_layers/layer1")

        with Restarter(self.Env, NODES_SERVICE):
            # First we create cypress map node for cached layers,
            # and then add it to node config with node restart.
            # Otherwise environment starter will consider node as dead, since
            # it will not be able to initialize tmpfs layer cache and will
            # report zero user job slots.
            for i, config in enumerate(self.Env.configs["node"]):
                config["data_node"]["volume_manager"]["regular_tmpfs_layer_cache"]["layers_directory_path"] = "//tmp/cached_layers"
                config["data_node"]["volume_manager"]["nirvana_tmpfs_layer_cache"]["layers_directory_path"] = "//tmp/cached_layers"
                config_path = self.Env.config_paths["node"][i]
                with open(config_path, "wb") as fout:
                    yson.dump(config, fout)

        wait_for_nodes()
        for node in ls("//sys/cluster_nodes"):
            # After node restart we must wait for async root volume manager initialization.
            wait(lambda: exists("//sys/cluster_nodes/{0}/{1}".format(node, orchid_path)))
            wait(lambda: get("//sys/cluster_nodes/{0}/{1}/regular_tmpfs_cache/layer_count".format(node, orchid_path)) == 1)
            wait(lambda: get("//sys/cluster_nodes/{0}/{1}/nirvana_tmpfs_cache/layer_count".format(node, orchid_path)) == 1)

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="./static_cat && ls / 1>&2",
            file="//tmp/static_cat",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]
        assert b"static-bin" in op.read_stderr(job_id)

        job = get_job(op.id, job_id)

        regular_cache_hits = profiler_factory().at_node(job["address"]).get("exec_node/layer_cache/tmpfs_cache_hits", {"cache_name": "regular"})
        nirvana_cache_hits = profiler_factory().at_node(job["address"]).get("exec_node/layer_cache/tmpfs_cache_hits", {"cache_name": "nirvana"})
        assert regular_cache_hits > 0 or nirvana_cache_hits > 0

        regular_tmpfs_layer_hits = profiler_factory().at_node(job["address"]).get("exec_node/layer_cache/tmpfs_layer_hits", {"cache_name": "regular", "cypress_path": "//tmp/layer1"})
        nirvanta_tmpfs_layer_hits = profiler_factory().at_node(job["address"]).get("exec_node/layer_cache/tmpfs_layer_hits", {"cache_name": "nirvana", "cypress_path": "//tmp/layer1"})
        assert regular_tmpfs_layer_hits > 0 or nirvanta_tmpfs_layer_hits > 0

        remove("//tmp/cached_layers/layer1")
        for node in ls("//sys/cluster_nodes"):
            wait(lambda: get("//sys/cluster_nodes/{0}/{1}/regular_tmpfs_cache/layer_count".format(node, orchid_path)) == 0)
            wait(lambda: get("//sys/cluster_nodes/{0}/{1}/nirvana_tmpfs_cache/layer_count".format(node, orchid_path)) == 0)


@authors("yuryalekseev")
class TestTmpfsLayers(YTEnvSetup):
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
        "data_node": {
            "volume_manager": {
                "regular_tmpfs_layer_cache": {
                    "capacity": 10 * 1024 * 1024,
                    "layers_update_period": 100,
                },
                "nirvana_tmpfs_layer_cache": {
                    "capacity": 10 * 1024 * 1024,
                    "layers_update_period": 100,
                }
            }
        },
    }

    USE_PORTO = True

    def setup_files(self):
        create("file", "//tmp/upper_layer", attributes={"replication_factor": 1})
        file_name = "layers/upper.tgz"
        write_file("//tmp/upper_layer", open(file_name, "rb").read())

        create("file", "//tmp/lower_layer", attributes={"replication_factor": 1})
        file_name = "layers/lower.tgz"
        write_file("//tmp/lower_layer", open(file_name, "rb").read())

        create("file", "//tmp/static_cat", attributes={"replication_factor": 1})
        file_name = "layers/static_cat"
        write_file("//tmp/static_cat", open(file_name, "rb").read())

        set("//tmp/static_cat/@executable", True)

    def test_trusted_overlay_opaque_extended_attributes(self):
        self.setup_files()

        orchid_path = "orchid/exec_node/slot_manager/root_volume_manager"

        for node in ls("//sys/cluster_nodes"):
            assert get("//sys/cluster_nodes/{0}/{1}/regular_tmpfs_cache/layer_count".format(node, orchid_path)) == 0
            assert get("//sys/cluster_nodes/{0}/{1}/nirvana_tmpfs_cache/layer_count".format(node, orchid_path)) == 0

        create("map_node", "//tmp/cached_layers")
        link("//tmp/upper_layer", "//tmp/cached_layers/upper_layer")

        with Restarter(self.Env, NODES_SERVICE):
            # First we create cypress map node for cached layers,
            # and then add it to node config with node restart.
            # Otherwise environment starter will consider node as dead, since
            # it will not be able to initialize tmpfs layer cache and will
            # report zero user job slots.
            for i, config in enumerate(self.Env.configs["node"]):
                config["data_node"]["volume_manager"]["regular_tmpfs_layer_cache"]["layers_directory_path"] = "//tmp/cached_layers"
                config["data_node"]["volume_manager"]["nirvana_tmpfs_layer_cache"]["layers_directory_path"] = "//tmp/cached_layers"
                config_path = self.Env.config_paths["node"][i]
                with open(config_path, "wb") as fout:
                    yson.dump(config, fout)

        wait_for_nodes()
        for node in ls("//sys/cluster_nodes"):
            # After node restart we must wait for async root volume manager initialization.
            wait(lambda: exists("//sys/cluster_nodes/{0}/{1}".format(node, orchid_path)))
            wait(lambda: get("//sys/cluster_nodes/{0}/{1}/regular_tmpfs_cache/layer_count".format(node, orchid_path)) == 1)
            wait(lambda: get("//sys/cluster_nodes/{0}/{1}/nirvana_tmpfs_cache/layer_count".format(node, orchid_path)) == 1)

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="./static_cat && ls /dir 1>&2",
            file="//tmp/static_cat",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/upper_layer", "//tmp/lower_layer", ROOTFS_LAYER_PATH],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]
        job_stderr = op.read_stderr(job_id)
        # The trusted.overlay.opaque xattr is set on dir so ls should see upper file
        # from the upper layer and should not see lower file from the lower layer.
        assert b"upper" in job_stderr
        assert b"lower" not in job_stderr


@authors("ignat")
class TestJobSetup(YTEnvSetup):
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
                        }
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
            open(file_name, "rb").read(),
            file_writer={"upload_replication_factor": 1},
        )

    def test_setup_cat(self):
        self.setup_files()

        config = get("//sys/cluster_nodes/@config")

        print(f"Dynamic config is {config}", file=sys.stderr)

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

    def test_setup_command_requires_job_root_volume(self):
        remove_default_layer_path()
        op = run_test_vanilla(
            events_on_fs().notify_event_cmd("user_job_started"),
            spec={"max_failed_job_count": 3},
        )
        with raises_yt_error("Running setup commands for a Porto user job requires a job root volume") as errors:
            op.track()
        fatal_error = errors[0].find_matching_error(predicate=lambda error: error.attributes.get("fatal", False))
        assert fatal_error is not None
        assert fatal_error.contains_code(yt_error_codes.UserJobWithoutLayers)
        assert op.get_job_count("failed") == 1
        assert not events_on_fs().check_event("user_job_started")


@authors("eshcherbin")
class TestJobAbortDuringVolumePreparation(YTEnvSetup):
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
                        "waiting_for_job_cleanup_timeout": 5000,
                    },
                },
            },
        }
    }

    USE_PORTO = True

    def setup_files(self):
        create("file", "//tmp/layer", attributes={"replication_factor": 1})
        file_name = "layers/test.tar.gz"
        write_file(
            "//tmp/layer",
            open(file_name, "rb").read(),
            file_writer={"upload_replication_factor": 1},
        )

    def test_job_abort_during_volume_preparation(self):
        self.setup_files()

        update_nodes_dynamic_config({
            "exec_node": {
                "slot_manager": {
                    "volume_manager": {
                        "layer_cache": {
                            "delay_after_layer_imported": 60000,
                        },
                    },
                }
            },
        })

        op = run_test_vanilla(
            command="sleep 1",
            task_patch={"layer_paths": ["//tmp/layer", ROOTFS_LAYER_PATH]},
        )

        wait(lambda: op.list_jobs())

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        job_id = job_ids[0]

        abort_job(job_id)
        wait(lambda: op.get_job_count("aborted") > 0)

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        node = nodes[0]

        for alert in get("//sys/cluster_nodes/{}/@alerts".format(node)):
            assert "Scheduler jobs disabled" not in alert["message"]


class TestLocalSquashFSLayers(YTEnvSetup):
    NUM_NODES = 1
    NUM_SCHEDULERS = 1
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
        "job_resource_manager": {
            "resource_limits": {
                "cpu": 2,
                "user_slots": 2,
            },
        },
    }

    USE_PORTO = True

    def _get_node_debug_logs(self, filter_string):
        writers = self.Env.configs["node"][0]["logging"]["writers"]
        node_debug_logs_filename = None
        for writer_name in writers:
            if "debug" in writer_name:
                node_debug_logs_filename = writers[writer_name]["file_name"]
                break
        assert node_debug_logs_filename is not None

        if node_debug_logs_filename.endswith(".zst"):
            compressed_file = open(node_debug_logs_filename, "rb")
            decompressor = zstd.ZstdDecompressor()
            binary_reader = decompressor.stream_reader(compressed_file, read_size=8192)
            logfile = io.TextIOWrapper(binary_reader, encoding="utf-8", errors="ignore")
        elif node_debug_logs_filename.endswith(".gz"):
            logfile = gzip.open(node_debug_logs_filename, "b")
        else:
            logfile = open(node_debug_logs_filename, "b")

        def _filter(line):
            return filter_string in line

        return [line for line in logfile if _filter(line)]

    def setup_files(self):
        create("file", "//tmp/corrupted_layer", attributes={"replication_factor": 1})
        write_file("//tmp/corrupted_layer", open("layers/corrupted.tar.gz", "rb").read())

        create("file", "//tmp/corrupted_squashfs.img", attributes={"replication_factor": 1})
        write_file("//tmp/corrupted_squashfs.img", open("layers/corrupted.tar.gz", "rb").read())
        set("//tmp/corrupted_squashfs.img/@access_method", "local")
        set("//tmp/corrupted_squashfs.img/@filesystem", "squashfs")

        create("file", "//tmp/squashfs.img", attributes={"replication_factor": 1})
        write_file("//tmp/squashfs.img", open("layers/squashfs.img", "rb").read())
        set("//tmp/squashfs.img/@access_method", "local")
        set("//tmp/squashfs.img/@filesystem", "squashfs")

        create("file", "//tmp/empty_squashfs.img", attributes={"replication_factor": 1})
        set("//tmp/squashfs.img/@access_method", "local")
        set("//tmp/squashfs.img/@filesystem", "squashfs")

    @authors("yuryalekseev")
    def test_empty_squashfs_layer(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        with pytest.raises(YtError) as err:
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls /dir 1>&2",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "layer_paths": ["//tmp/empty_squashfs.img", ROOTFS_LAYER_PATH],
                    },
                },
            )

        assert "empty" in str(err)

        # YT-14186: Empty user layer should not disable jobs on node.
        for node in ls("//sys/cluster_nodes"):
            assert len(get("//sys/cluster_nodes/{}/@alerts".format(node))) == 0

    @authors("yuryalekseev")
    def test_squashfs_layer(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="ls /dir 1>&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        for job_id in job_ids:
            assert b"squash_file" in op.read_stderr(job_id)

        # Check solomon counters.
        job = get_job(op.id, job_id)
        profiler = profiler_factory().at_node(job["address"])
        tags = {'type': 'squashfs', 'file_path': 'n/a'}

        wait(lambda: profiler.get("volumes/created", tags) is not None)
        wait(lambda: profiler.get("volumes/create_time", tags) is not None)

        wait(lambda: profiler.get("volumes/removed", tags) is not None)
        wait(lambda: profiler.get("volumes/remove_time", tags) is not None)

    @authors("yuryalekseev")
    @pytest.mark.timeout(150)
    def test_corrupted_squashfs_layer(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        op = map(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="ls / 1>&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/corrupted_squashfs.img", ROOTFS_LAYER_PATH],
                },
            },
        )

        with raises_yt_error("Porto API error"):
            op.track()

        # YT-14186: Corrupted user layer should not disable jobs on node.
        for node in ls("//sys/cluster_nodes"):
            assert len(get("//sys/cluster_nodes/{}/@alerts".format(node))) == 0

        # Check solomon counters.
        job_ids = op.list_jobs()
        assert len(job_ids) == 1

        job = get_job(op.id, job_ids[0])
        profiler = profiler_factory().at_node(job["address"])
        tags = {'type': 'squashfs', 'file_path': 'n/a'}
        wait(lambda: profiler.get("volumes/created", tags) is not None)
        wait(lambda: profiler.get("volumes/create_errors", tags) is not None)

    @authors("yuryalekseev")
    @pytest.mark.timeout(150)
    def test_corrupted_layer_with_squashfs_layer(self):
        self.setup_files()
        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        with raises_yt_error("Porto API error"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls / 1>&2",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "layer_paths": ["//tmp/squashfs.img", "//tmp/corrupted_layer", ROOTFS_LAYER_PATH],
                    },
                },
            )

        # YT-14186: Corrupted user layer should not disable jobs on node.
        for node in ls("//sys/cluster_nodes"):
            assert len(get("//sys/cluster_nodes/{}/@alerts".format(node))) == 0

    @authors("yuryalekseev")
    @pytest.mark.parametrize("access_method, filesystem", [
        ("nbd", "archive"),
        ("local", "ext3"),
        ("local", "ext4"),
    ])
    def test_incompatible_access_method_and_filesystem(self, access_method, filesystem):
        self.setup_files()

        create("file", "//tmp/incompatible_layer", attributes={"replication_factor": 1})
        write_file("//tmp/incompatible_layer", open("layers/squashfs.img", "rb").read())
        set("//tmp/incompatible_layer/@access_method", access_method)
        set("//tmp/incompatible_layer/@filesystem", filesystem)

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        with raises_yt_error("Incompatible combination of access method"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls / 1>&2",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "layer_paths": ["//tmp/incompatible_layer", ROOTFS_LAYER_PATH],
                    },
                },
            )

    @authors("yuryalekseev")
    @pytest.mark.parametrize("attribute, value", [
        ("access_method", "garbage"),
        ("filesystem", "garbage"),
    ])
    def test_invalid_access_method_or_filesystem(self, attribute, value):
        self.setup_files()

        create("file", "//tmp/invalid_layer", attributes={"replication_factor": 1})
        write_file("//tmp/invalid_layer", open("layers/squashfs.img", "rb").read())
        set(f"//tmp/invalid_layer/@{attribute}", value)

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        with raises_yt_error():
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls / 1>&2",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "layer_paths": ["//tmp/invalid_layer", ROOTFS_LAYER_PATH],
                    },
                },
            )

    @authors("pogorelov")
    def test_squashfs_layer_deduplication(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        node = nodes[0]

        profiler = profiler_factory().at_node(node)
        cache_missed_counter = profiler.counter("exec_node/squashfs_volume_cache/missed_count")
        cache_hit_counter = profiler.with_tags({"hit_type": "sync"}).counter("exec_node/squashfs_volume_cache/hit_count")

        finished_job_counter = profiler.with_tags({"origin": "scheduler"}).counter("job_controller/job_final_state")
        squashfs_volume_count = profiler.with_tags({"type": "squashfs"}).gauge("volumes/count")
        wait(lambda: not squashfs_volume_count.get())

        initial_adding_log_count = len(self._get_node_debug_logs("Volume added to cache"))
        initial_removing_log_count = len(self._get_node_debug_logs("Volume removed from cache"))

        op1 = map(
            track=False,
            in_="//tmp/t_in",
            out="<append=%true>//tmp/t_out",
            command=with_breakpoint("cat; BREAKPOINT", breakpoint_name="first_operation"),
            spec={
                "fail_on_job_restart": True,
                "mapper": {
                    "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                },
            },
        )

        job_id, = wait_breakpoint(op1, job_count=1, breakpoint_name="first_operation")

        print_debug(f"First operation job id is {job_id}")

        # The node flushes its debug log once a second, so the records lag the events.
        wait(lambda: len(self._get_node_debug_logs("Volume added to cache")) == initial_adding_log_count + 1)
        wait(lambda: len(self._get_node_debug_logs("Volume removed from cache")) == initial_removing_log_count + 1)

        # Wait some time for sensors to be collected.
        time.sleep(1)

        wait(lambda: squashfs_volume_count.get() == 1)

        assert cache_missed_counter.get_delta() > 0

        cache_hit_count = cache_hit_counter.get_delta()

        op2 = map(
            track=False,
            in_="//tmp/t_in",
            out="<append=%true>//tmp/t_out",
            command=with_breakpoint("cat; BREAKPOINT", breakpoint_name="second_operation"),
            spec={
                "fail_on_job_restart": True,
                "mapper": {
                    "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                },
            },
        )

        job_id, = wait_breakpoint(op2, job_count=1, breakpoint_name="second_operation")
        time.sleep(1)
        assert squashfs_volume_count.get() == 1

        release_breakpoint(breakpoint_name="second_operation")

        # We want to ensure squashfs volume map metrics are collected, so we wait for latest metrics collection to get correct missed layer count.
        wait(lambda: finished_job_counter.get_delta() == 1)
        assert cache_hit_counter.get_delta() > cache_hit_count

        wait(lambda: len(self._get_node_debug_logs("Volume added to cache")) == initial_adding_log_count + 2)
        wait(lambda: len(self._get_node_debug_logs("Volume removed from cache")) == initial_removing_log_count + 2)

        assert squashfs_volume_count.get() == 1

        release_breakpoint(breakpoint_name="first_operation")
        op1.track()


class TestNbdDiskBase(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1
    NUM_USER_SLOTS = 2

    USE_PORTO = True

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
        "job_resource_manager": {
            "resource_limits": {
                "cpu": 2,
                "user_slots": NUM_USER_SLOTS,
            },
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "nbd_media": ["ssd_nbd"],
        }
    }

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        node_path = os.path.join(cls.fake_ssd_disk_path, str(config["rpc_port"]))
        ssd_store_path = os.path.join(node_path, "store")
        ssd_slot_path = os.path.join(node_path, "slots")
        for path in (ssd_store_path, ssd_slot_path):
            if os.path.exists(path):
                shutil.rmtree(path)
            os.makedirs(path)
        config["data_node"]["store_locations"].append({
            "path": ssd_store_path,
            "medium_name": "ssd_nbd",
        })
        config["exec_node"]["slot_manager"]["locations"].append({
            "path": ssd_slot_path,
            "disk_quota": 2 * 1024 * 1024 * 1024,
            "disk_usage_watermark": 0,
            "medium_name": "ssd_nbd",
        })

    @classmethod
    def on_masters_started(cls):
        create_domestic_medium("ssd_nbd")


##################################################################


class TestPortoMainJobRootLayersWithNbdSidecar(TestNbdDiskBase):
    NUM_MASTERS = 1

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_file_replication_factor": 1,
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = update(
        TestNbdDiskBase.DELTA_CONTROLLER_AGENT_CONFIG,
        {
            "controller_agent": {
                "vanilla_operation_options": {
                    "user_job": {
                        "journal_nbd": {
                            "enable": False,
                        },
                    },
                },
            },
        },
    )

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "nbd": {
                    "enabled": True,
                    "server": {
                        "unix_domain_socket": {
                            "path": _make_random_uds_path(),
                        },
                    },
                },
                # If the main-root guard is bypassed, fail before importing layers or creating an NBD volume.
                "slot_manager": {
                    "volume_manager": {
                        "throw_on_prepare_layers": True,
                    },
                },
            },
        },
    }

    @authors("pogorelov")
    @pytest.mark.timeout(180)
    def test_nbd_sidecar_layers_do_not_replace_main_root_layers(self):
        remove_default_layer_path()
        update_controller_agent_config("system_layer_path", None)
        op = vanilla(
            spec={
                "max_failed_job_count": 1,
                "fail_on_job_restart": True,
                "tasks": {
                    "task": {
                        "job_count": 1,
                        "command": "echo MAIN_CODE_RAN >&2",
                        "volumes": {
                            "main_root": {
                                "layers": [],
                            },
                            "scratch": {
                                "disk_request": {"type": "tmpfs", "disk_space": 1024 * 1024},
                            },
                            "sidecar_root": {
                                "layers": [
                                    {
                                        "path": ROOTFS_LAYER_PATH,
                                    },
                                ],
                                "disk_request": {
                                    "type": "nbd",
                                    "medium_name": "ssd_nbd",
                                    "disk_space": 64 * 1024 * 1024,
                                    "nbd_disk": {},
                                },
                            },
                        },
                        "job_volume_mounts": [
                            {
                                "volume_id": "main_root",
                                "mount_path": "/",
                            },
                            {"volume_id": "scratch", "mount_path": "/scratch"},
                        ],
                        "sidecars": {
                            "sidecar": {
                                "command": "sleep 1000",
                                "sidecar_volume_mounts": [
                                    {
                                        "volume_id": "sidecar_root",
                                        "mount_path": "/",
                                    },
                                ],
                            },
                        },
                    },
                },
            },
            track=False,
        )
        assert_missing_root_layer_failure(
            op,
            "User job in Porto environment requires at least one root filesystem layer",
        )


@authors("yuryalekseev")
class TestNbdSquashFSLayers(TestNbdDiskBase):
    NUM_TEST_PARTITIONS = 3

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_table_replication_factor": 1,
            "default_file_replication_factor": 1,
        }
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "min_required_disk_space": 1024 * 1024,
                },
                "nbd": {
                    "block_cache_compressed_data_capacity": 536870912,
                    "client": {
                        "io_timeout": 30000,
                    },
                    "enabled": True,
                    "server": {
                        "unix_domain_socket": {
                            "path": _make_random_uds_path(),
                        },
                    },
                },
            },
        }
    }

    @authors("krasovav")
    @pytest.mark.parametrize("disable_rbind_root_volume", [False, True])
    def test_shared_nbd_root_volume_with_sidecar(self, disable_rbind_root_volume):
        vanilla(spec={
            "enable_root_volume_disk_quota": disable_rbind_root_volume,
            "tasks": {
                "master": {
                    "job_count": 1,
                    "command": " && ".join([
                        "echo job > /from_job",
                        events_on_fs().notify_event_cmd("job_wrote"),
                        events_on_fs().wait_event_cmd("sidecar_wrote"),
                        'test "$(cat /from_sidecar)" = sidecar',
                        events_on_fs().notify_event_cmd("finish"),
                    ]),
                    "volumes": {
                        "shared_root": {
                            "layers": [{"path": ROOTFS_LAYER_PATH}],
                            "disk_request": {
                                "type": "nbd",
                                "medium_name": "ssd_nbd",
                                "disk_space": 16 * 1024 * 1024,
                                "nbd_disk": {},
                            },
                        },
                    },
                    "job_volume_mounts": [{"volume_id": "shared_root", "mount_path": "/"}],
                    "sidecars": {
                        "sidecar": {
                            "command": " && ".join([
                                events_on_fs().wait_event_cmd("job_wrote"),
                                'test "$(cat /from_job)" = job',
                                "echo sidecar > /from_sidecar",
                                events_on_fs().notify_event_cmd("sidecar_wrote"),
                                events_on_fs().wait_event_cmd("finish"),
                            ]),
                            "sidecar_volume_mounts": [
                                {"volume_id": "shared_root", "mount_path": "/"},
                            ],
                        },
                    },
                },
            },
        })

    @authors("krasovav")
    @pytest.mark.parametrize("shared_layer", [False, True])
    def test_sidecar_root_nbd_layer(self, shared_layer: bool) -> None:
        """Check NBD layers in separate sidecar roots, including shared layers."""
        create("file", "//tmp/sidecar_layer", attributes={
            "filesystem": "squashfs",
            "access_method": "nbd",
        })
        with open("layers/squashfs.img", "rb") as layer:
            write_file("//tmp/sidecar_layer", layer.read())

        nbd_layer = {"path": "//tmp/sidecar_layer"}
        volumes = {
            "main_root": {"layers": [{"path": ROOTFS_LAYER_PATH}]},
            "sidecar_root": {"layers": [nbd_layer, {"path": ROOTFS_LAYER_PATH}]},
        }
        if shared_layer:
            volumes["main_root"]["layers"].insert(0, nbd_layer)

        vanilla(spec={
            "tasks": {
                "master": {
                    "job_count": 1,
                    "command": " && ".join([
                        events_on_fs().wait_event_cmd("sidecar_ready"),
                        "test -d /dir" if shared_layer else "test ! -e /dir",
                        events_on_fs().notify_event_cmd("finish"),
                    ]),
                    "volumes": volumes,
                    "job_volume_mounts": [{"volume_id": "main_root", "mount_path": "/"}],
                    "sidecars": {
                        "sidecar": {
                            "command": " && ".join([
                                "test -d /dir",
                                events_on_fs().notify_event_cmd("sidecar_ready"),
                                events_on_fs().wait_event_cmd("finish"),
                            ]),
                            "sidecar_volume_mounts": [
                                {"volume_id": "sidecar_root", "mount_path": "/"},
                            ],
                        },
                    },
                },
            },
        })

    def _get_node_debug_logs(self, filter_string):
        writers = self.Env.configs["node"][0]["logging"]["writers"]
        node_debug_logs_filename = None
        for writer_name in writers:
            if "debug" in writer_name:
                node_debug_logs_filename = writers[writer_name]["file_name"]
                break
        assert node_debug_logs_filename is not None

        if node_debug_logs_filename.endswith(".zst"):
            compressed_file = open(node_debug_logs_filename, "rb")
            decompressor = zstd.ZstdDecompressor()
            binary_reader = decompressor.stream_reader(compressed_file, read_size=8192)
            logfile = io.TextIOWrapper(binary_reader, encoding="utf-8", errors="ignore")
        elif node_debug_logs_filename.endswith(".gz"):
            logfile = gzip.open(node_debug_logs_filename, "b")
        else:
            logfile = open(node_debug_logs_filename, "b")

        def _filter(line):
            return filter_string in line

        return [line for line in logfile if _filter(line)]

    def setup_files(self):
        create("file", "//tmp/corrupted_layer")
        write_file("//tmp/corrupted_layer", open("layers/corrupted.tar.gz", "rb").read())

        create("file", "//tmp/corrupted_squashfs.img")
        write_file("//tmp/corrupted_squashfs.img", open("layers/corrupted.tar.gz", "rb").read())
        set("//tmp/corrupted_squashfs.img/@access_method", "nbd")
        set("//tmp/corrupted_squashfs.img/@filesystem", "squashfs")

        create("file", "//tmp/squashfs.img")
        write_file("//tmp/squashfs.img", open("layers/squashfs.img", "rb").read())
        set("//tmp/squashfs.img/@access_method", "nbd")
        set("//tmp/squashfs.img/@filesystem", "squashfs")

    @authors("yuryalekseev")
    def test_nbd_layer_reader_timeout(self) -> None:
        """Check the RPC log to verify that new layers use the configured block request timeout."""
        def check_new_layer(timeout_ms):
            # A new chunk avoids reusing the device or a previously cached block.
            path = f"//tmp/layer_{timeout_ms}"
            create("file", path, attributes={"filesystem": "squashfs", "access_method": "nbd"})
            with open("layers/squashfs.img", "rb") as image:
                write_file(path, image.read())
            chunk_id = get(path + "/@chunk_ids/0")

            vanilla(spec={
                "max_failed_job_count": 1,
                "tasks": {
                    "main": {
                        "job_count": 1,
                        "command": "test -e /dir/squash_file",
                        "layer_paths": [path, ROOTFS_LAYER_PATH],
                    },
                },
            })

            wait(lambda: any(
                f"ChunkId: {chunk_id}" in line and f"Timeout: {timeout_ms * 1000}us" in line
                for line in self._get_node_debug_logs("Method: DataNodeService.GetBlockSet")
            ))

        check_new_layer(120_000)
        update_nodes_dynamic_config(value=17_000, path="exec_node/nbd/reader/block_rpc_timeout")
        check_new_layer(17_000)

    @authors("yuryalekseev")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("use_disk_request", [True, False])
    @pytest.mark.parametrize("access_method", ["from_user_spec", "from_cypress"])
    @pytest.mark.parametrize("data_node_address", ["from_user_spec", "from_master"])
    def test_squashfs_layer(self, use_disk_request, access_method, data_node_address):
        update_nodes_dynamic_config(
            value=120_000,
            path="exec_node/job_controller/job_common/job_prepare_time_limit",
        )

        # Set up image file.
        create("file", "//tmp/squashfs.img")
        write_file("//tmp/squashfs.img", open("layers/squashfs.img", "rb").read())
        set("//tmp/squashfs.img/@filesystem", "squashfs")

        layer_paths = ["//tmp/squashfs.img"]
        if access_method == "from_cypress":
            set("//tmp/squashfs.img/@access_method", "nbd")
        else:
            layer_paths = ["<access_method=nbd>//tmp/squashfs.img"]
        layer_paths.append(ROOTFS_LAYER_PATH)

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        spec = {
            "max_failed_job_count": 1,
            "mapper": {
                "layer_paths": layer_paths,
            },
        }

        command = "ls /dir 1>&2"

        if use_disk_request:
            # In case of NBD disk save output of ls to disk.
            command = "ls /dir | tee /ls_output.txt 1>&2"

            spec["mapper"]["disk_request"] = {
                "medium_name": "ssd_nbd",
                "disk_space": 16 * 1024 * 1024,
            }

            # Use NBD disk.
            if data_node_address == "from_user_spec":
                # Take data node address from user spec.
                spec["mapper"]["disk_request"]["nbd_disk"] = {
                    "data_node_address": ls("//sys/data_nodes")[0],
                }
            else:
                spec["mapper"]["disk_request"]["nbd_disk"] = {}

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=command,
            spec=spec,
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        for job_id in job_ids:
            assert b"squash_file" in op.read_stderr(job_id)

        # Check solomon counters.
        job = get_job(op.id, job_id)
        profiler = profiler_factory().at_node(job["address"])
        tags = {'file_path': '//tmp/squashfs.img'}

        wait(lambda: profiler.get("nbd/server/count") is not None)
        wait(lambda: profiler.get("nbd/server/created") is not None)
        wait(lambda: profiler.get("nbd/device/count", tags) is not None)

        wait(lambda: profiler.get("nbd/device/created", tags) is not None)
        wait(lambda: profiler.get("nbd/device/removed", tags) is not None)

        wait(lambda: profiler.get("nbd/device/registered", tags) is not None)
        wait(lambda: profiler.get("nbd/device/unregistered", tags) is not None)

        wait(lambda: profiler.get("nbd/device/read_count", tags) is not None)
        wait(lambda: profiler.get("nbd/device/read_bytes", tags) is not None)
        wait(lambda: profiler.get("nbd/device/read_time", tags) is not None)

        wait(lambda: profiler.get("nbd/device/read_block_bytes_from_cache", tags) is not None)
        wait(lambda: profiler.get("nbd/device/read_block_bytes_from_disk", tags) is not None)

        tags = {'type': 'nbd', 'file_path': '//tmp/squashfs.img'}

        wait(lambda: profiler.get("volumes/created", tags) is not None)
        wait(lambda: profiler.get("volumes/create_time", tags) is not None)

        wait(lambda: profiler.get("volumes/removed", tags) is not None)
        wait(lambda: profiler.get("volumes/remove_time", tags) is not None)

    @authors("babenko")
    @pytest.mark.timeout(150)
    def test_nbd_disk_request_with_account_and_no_input(self):
        create_account("my_account")
        set_account_disk_space_limit("my_account", 16 * 1024 * 1024, "ssd_nbd")

        vanilla(spec={
            "max_failed_job_count": 1,
            "tasks": {
                "task": {
                    "job_count": 1,
                    "command": "true",
                    "disk_request": {
                        "medium_name": "ssd_nbd",
                        "account": "my_account",
                        "disk_space": 16 * 1024 * 1024,
                        "nbd_disk": {},
                    },
                },
            },
        })

        assert get("//sys/accounts/my_account/@resource_usage/disk_space_per_medium/ssd_nbd") == 0

    @authors("yuryalekseev")
    @pytest.mark.timeout(150)
    def test_nbd_disk_request_disk_space_is_zero(self):
        op = vanilla(
            track=False,
            spec={
                "max_failed_job_count": 1,
                "tasks": {
                    "task": {
                        "job_count": 1,
                        "command": with_breakpoint("BREAKPOINT"),
                        "disk_request": {
                            "medium_name": "ssd_nbd",
                            "disk_space": 16 * 1024 * 1024,
                            "nbd_disk": {},
                        },
                    },
                },
            },
        )

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        allocations_path = f"//sys/cluster_nodes/{nodes[0]}/orchid/exec_node/job_controller/allocations"

        result = None

        def get_disk_space_request():
            nonlocal result
            allocation_ids = ls(allocations_path)
            if not allocation_ids:
                return False
            orchid = get(f"{allocations_path}/{allocation_ids[0]}")
            result = orchid["base_resource_usage"]["disk_space_request"]
            return True

        wait(get_disk_space_request)

        assert result == 0

        op.abort()

    @authors("yuryalekseev")
    @pytest.mark.timeout(150)
    def test_corrupted_squashfs_layer(self):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        op = map(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="ls / 1>&2",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "layer_paths": ["//tmp/corrupted_squashfs.img", ROOTFS_LAYER_PATH],
                },
            },
        )

        with raises_yt_error("Porto API error"):
            op.track()

        # YT-14186: Corrupted user layer should not disable jobs on node.
        for node in ls("//sys/cluster_nodes"):
            assert len(get("//sys/cluster_nodes/{}/@alerts".format(node))) == 0

        # Check solomon counters.
        job_ids = op.list_jobs()
        assert len(job_ids) == 1

        job = get_job(op.id, job_ids[0])
        profiler = profiler_factory().at_node(job["address"])
        tags = {'type': 'nbd', 'file_path': '//tmp/corrupted_squashfs.img'}
        wait(lambda: profiler.get("volumes/create_errors", tags) is not None)

        tags = {'file_path': '//tmp/corrupted_squashfs.img'}
        wait(lambda: profiler.get("nbd/device/created", tags) is not None)
        wait(lambda: profiler.get("nbd/device/removed", tags) is not None)

    @authors("yuryalekseev")
    @pytest.mark.timeout(150)
    def test_corrupted_layer_with_squashfs_layer(self):
        self.setup_files()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])
        with raises_yt_error("Porto API error"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls / 1>&2",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "layer_paths": ["//tmp/squashfs.img", "//tmp/corrupted_layer", ROOTFS_LAYER_PATH],
                    },
                },
            )

        # YT-14186: Corrupted user layer should not disable jobs on node.
        for node in ls("//sys/cluster_nodes"):
            assert len(get("//sys/cluster_nodes/{}/@alerts".format(node))) == 0

    @authors("yuryalekseev")
    @pytest.mark.timeout(150)
    def test_volume_cache(self):
        assert self.NUM_USER_SLOTS > 1
        assert self.NUM_NODES == 1

        self.setup_files()

        # Create input table.
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", [{"k": i, "u": 1, "v": 2} for i in range(10)])

        # Create output table.
        create("table", "//tmp/t_out")

        # Get profiler.
        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == self.NUM_NODES
        profiler = profiler_factory().at_node(nodes[0])

        # Get counter objects. start_value is captured at construction time so
        # get_delta() always returns the increment relative to that baseline.
        cache_missed_counter = profiler.counter("exec_node/ronbd_volume_cache/missed_count")
        cache_hit_sync_counter = profiler.with_tags({"hit_type": "sync"}).counter("exec_node/ronbd_volume_cache/hit_count")
        cache_hit_async_counter = profiler.with_tags({"hit_type": "async"}).counter("exec_node/ronbd_volume_cache/hit_count")

        # Run map operation with NUM_USER_SLOTS jobs.
        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="sleep 10; cat",
            spec={
                "max_failed_job_count": 1,
                "job_count": self.NUM_USER_SLOTS,
                "mapper": {
                    "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                },
            },
        )

        # Check that only one job misses cache.
        wait(lambda: cache_missed_counter.get_delta() >= 1)
        assert cache_missed_counter.get_delta() == 1

        # Check that all jobs but the one hit cache (either sync or async).
        wait(lambda: cache_hit_sync_counter.get_delta() + cache_hit_async_counter.get_delta() >= self.NUM_USER_SLOTS - 1)
        assert cache_hit_sync_counter.get_delta() + cache_hit_async_counter.get_delta() == self.NUM_USER_SLOTS - 1


class TestNbdNonRootLayer(YTEnvSetup):
    USE_PORTO = True
    ENABLE_MULTIDAEMON = False
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1

    DELTA_NODE_CONFIG = {
        "data_node": {"volume_manager": {"enable_disk_quota": False}},
        "job_resource_manager": {"resource_limits": {"cpu": 2, "user_slots": 1}},
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "nbd": {
                    "enabled": True,
                    "client": {"io_timeout": 30000},
                    "server": {"unix_domain_socket": {"path": _make_random_uds_path()}},
                },
            },
        },
    }

    @authors("krasovav")
    @pytest.mark.parametrize("share_with_root", [False, True])
    def test_nbd_layer_in_non_root_volume(self, share_with_root):
        layer_path = "//tmp/non_root_only_squashfs_{}.img".format(make_random_string(16))
        create("file", layer_path, attributes={"replication_factor": 1})
        with open("layers/squashfs.img", "rb") as image:
            write_file(layer_path, image.read(), file_writer={"upload_replication_factor": 1})
        set(layer_path + "/@access_method", "nbd")
        set(layer_path + "/@filesystem", "squashfs")

        vanilla(spec={
            "max_failed_job_count": 1,
            "tasks": {
                "master": {
                    "job_count": 1,
                    "command": " ; ".join([
                        "set -eu",
                        "ls /dir | grep -q squash_file" if share_with_root else "test ! -e /dir",
                        "ls /data/dir | grep -q squash_file",
                        "echo writable > /data/written",
                        'test "$(cat /data/written)" = writable',
                    ]),
                    "volumes": {
                        "root": {
                            "disk_request": {"type": "local_disk", "disk_space": 10 * 1024 * 1024},
                            "layers": rootfs_layers(layer_path) if share_with_root else rootfs_layers(),
                        },
                        "data": {
                            "disk_request": {"type": "local_disk", "disk_space": 4 * 1024 * 1024},
                            "layers": [{"path": layer_path}],
                        },
                    },
                    "job_volume_mounts": [
                        {"volume_id": "root", "mount_path": "/"},
                        {"volume_id": "data", "mount_path": "/data"},
                    ],
                },
            },
        })


@authors("yuryalekseev")
class TestNbdConnectionFailuresWithSquashFSLayers(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_table_replication_factor": 1,
            "default_file_replication_factor": 1,
        }
    }

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "max_job_aborts_until_operation_failure": {
                "nbd_errors": 2,
            },
        }
    }

    USE_PORTO = True

    def setup_files(self):
        create("file", "//tmp/squashfs.img")
        write_file("//tmp/squashfs.img", open("layers/squashfs.img", "rb").read())
        set("//tmp/squashfs.img/@access_method", "nbd")
        set("//tmp/squashfs.img/@filesystem", "squashfs")

    @authors("yuryalekseev")
    def test_error_on_read(self):
        self.setup_files()

        update_nodes_dynamic_config({
            "exec_node": {
                "nbd": {
                    "enabled": True,
                    "client": {
                        # Set read I/O timeout to 1/2 second
                        "io_timeout": 500,
                        "connection_count": 2,
                    },
                    "server": {
                        "unix_domain_socket": {
                            "path": _make_random_uds_path(),
                        },
                        "test_options": {
                            "set_error_on_read": True,
                        },
                    },
                },
            },
        })

        with Restarter(self.Env, NODES_SERVICE):
            pass

        wait_for_nodes()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        with raises_yt_error("\"fail_on_job_restart\" option is set in operation spec or user job spec"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls /dir 1>&2",
                spec={
                    "max_failed_job_count": 1,
                    "fail_on_job_restart": True,
                    "mapper": {
                        "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                    },
                },
            )


@authors("yuryalekseev")
class TestInvalidAttributeValues(YTEnvSetup):
    NUM_SCHEDULERS = 1

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        }
    }

    USE_PORTO = True

    def setup_files(self, access_method, filesystem):
        create("file", "//tmp/squashfs.img")
        write_file("//tmp/squashfs.img", open("layers/squashfs.img", "rb").read())
        set("//tmp/squashfs.img/@access_method", access_method)
        set("//tmp/squashfs.img/@filesystem", filesystem)

    @authors("yuryalekseev")
    def test_invalid_access_method(self):
        self.setup_files(access_method="invalid", filesystem="squashfs")

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        with raises_yt_error("Error parsing .* value"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls /dir 1>&2",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                    },
                },
            )

    @authors("yuryalekseev")
    def test_invalid_filesystem(self):
        self.setup_files(access_method="local", filesystem="invalid")

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        with raises_yt_error("Error parsing .* value"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls /dir 1>&2",
                spec={
                    "max_failed_job_count": 1,
                    "mapper": {
                        "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                    },
                },
            )


@authors("yuryalekseev")
class TestFailOperationAfterSuccessiveJobAbortsOnPrepareVolume(YTEnvSetup):
    NUM_SCHEDULERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_table_replication_factor": NUM_NODES,
            "default_file_replication_factor": NUM_NODES,
        }
    }

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "max_job_aborts_until_operation_failure": {
                "root_volume_preparation_failed": 2,
                "overlay_layer_preparation_failed": 2,
            },
        }
    }

    USE_PORTO = True

    def setup_files(self):
        create("file", "//tmp/squashfs.img")
        write_file("//tmp/squashfs.img", open("layers/squashfs.img", "rb").read())
        set("//tmp/squashfs.img/@access_method", "nbd")
        set("//tmp/squashfs.img/@filesystem", "squashfs")

    @authors("yuryalekseev")
    def test_abort_on_prepare_volume(self):
        self.setup_files()

        update_nodes_dynamic_config({
            "exec_node": {
                "nbd": {
                    "block_cache_compressed_data_capacity": 536870912,
                    "client": {
                        # Set read I/O timeout to 1 second
                        "io_timeout": 1000,
                        "connection_count": 2,
                    },
                    "enabled": True,
                    "server": {
                        "unix_domain_socket": {
                            "path": _make_random_uds_path(),
                        },
                    },
                },
                "slot_manager": {
                    "volume_manager": {
                        "throw_on_prepare_volume": True,
                    },
                }
            },
        })

        with Restarter(self.Env, NODES_SERVICE):
            pass

        wait_for_nodes()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        with raises_yt_error("Operation failed due to excessive successive job aborts"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls /dir 1>&2",
                spec={
                    "mapper": {
                        "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                    },
                },
            )

        # YT-14186: Corrupted user layer should not disable jobs on node.
        for node in ls("//sys/cluster_nodes"):
            assert len(get("//sys/cluster_nodes/{}/@alerts".format(node))) == 0

    @authors("yuryalekseev")
    def test_abort_on_prepare_layers(self):
        self.setup_files()

        update_nodes_dynamic_config({
            "exec_node": {
                "nbd": {
                    "block_cache_compressed_data_capacity": 536870912,
                    "client": {
                        # Set read I/O timeout to 1 second
                        "io_timeout": 1000,
                        "connection_count": 2,
                    },
                    "enabled": True,
                    "server": {
                        "unix_domain_socket": {
                            "path": _make_random_uds_path(),
                        },
                    },
                },
                "slot_manager": {
                    "volume_manager": {
                        "throw_on_prepare_layers": True,
                    },
                }
            },
        })

        with Restarter(self.Env, NODES_SERVICE):
            pass

        wait_for_nodes()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        with raises_yt_error("Operation failed due to excessive successive job aborts"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls /dir 1>&2",
                spec={
                    "mapper": {
                        "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                    },
                },
            )

        # YT-14186: Corrupted user layer should not disable jobs on node.
        for node in ls("//sys/cluster_nodes"):
            assert len(get("//sys/cluster_nodes/{}/@alerts".format(node))) == 0

    @authors("yuryalekseev")
    def test_no_nbd_configuration(self):
        self.setup_files()

        update_nodes_dynamic_config({
            "exec_node": {
            },
        })

        with Restarter(self.Env, NODES_SERVICE):
            pass

        wait_for_nodes()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"k": 0, "u": 1, "v": 2}])

        with raises_yt_error("NBD server is not present"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="ls /dir 1>&2",
                spec={
                    "mapper": {
                        "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                    },
                },
            )

        # YT-14186: Corrupted user layer should not disable jobs on node.
        for node in ls("//sys/cluster_nodes"):
            assert len(get("//sys/cluster_nodes/{}/@alerts".format(node))) == 0


class TestEnableRootVolumeDiskQuota(YTEnvSetup):
    USE_PORTO = True

    NUM_SCHEDULERS = 1
    NUM_MASTERS = 1
    NUM_NODES = 1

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

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_file_replication_factor": 1,
            "default_table_replication_factor": 1,
        },
    }

    def setup_files(self):

        create("file", "//tmp/sandbox.img", attributes={"filesystem": "squashfs", "access_method": "local"})
        write_file("//tmp/sandbox.img", open("layers/sandbox.img", "rb").read())

        create("file", "//tmp/mapper.sh", attributes={"executable": True})
        write_file("//tmp/mapper.sh", b"""echo {Hello=World}""")

        create("table", "//tmp/t_in1")
        write_table("//tmp/t_in1", {"foo": "bar"})

        create("table", "//tmp/t_in4", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table("//tmp/t_in4", [{"a": i} for i in range(2)])

        create("table", "//tmp/t_out1")
        create("table", "//tmp/t_out2")
        create("table", "//tmp/t_out3")
        create("table", "//tmp/t_out4")

    @authors("artemagafonov")
    @pytest.mark.timeout(150)
    def test_access_to_sandbox_in_layer(self):
        self.setup_files()

        map(
            in_="//tmp/t_in1",
            out="//tmp/t_out1",
            command="./mapper.sh",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    # Explicit layer_paths suppresses default_layer_path;
                    # sandbox.img needs the base rootfs to run the mapper.
                    "layer_paths": ["//tmp/sandbox.img", ROOTFS_LAYER_PATH],
                    # "disk_space_limit": 1024 * 1024,
                },
                "enable_root_volume_disk_quota": True,
            },
        )

        assert read_table("//tmp/t_out1") == [{"Hello": "World"}]

    @authors("artemagafonov")
    @pytest.mark.timeout(150)
    def test_copy_artifact_with_root_volume_disk_quota(self):
        self.setup_files()

        map(
            in_="//tmp/t_in1",
            out="//tmp/t_out2",
            command="./mapper.sh",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "file_paths": ["//tmp/mapper.sh"],
                    "copy_files": True,
                    # "disk_space_limit": 1024 * 1024,
                },
                "enable_root_volume_disk_quota": True,
            },
        )

        assert read_table("//tmp/t_out2") == [{"Hello": "World"}]

        map(
            in_="//tmp/t_in1",
            out="//tmp/t_out3",
            command="./tmpfs/mapper.sh",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "file_paths": [yson.to_yson_type("//tmp/mapper.sh", attributes={"file_name" : "tmpfs/mapper.sh"})],
                    "copy_files": True,
                    "tmpfs_path": "tmpfs",
                    "tmpfs_size": 1024 * 1024,
                    # "disk_space_limit": 1024 * 1024,
                },
                "enable_root_volume_disk_quota": True,
            },
        )

        assert read_table("//tmp/t_out3") == [{"Hello": "World"}]

    @authors("artemagafonov")
    @pytest.mark.timeout(150)
    def test_udf_exists(self):
        self.setup_files()

        map(
            in_="//tmp/t_in4",
            out="//tmp/t_out4",
            command="cat",
            ordered=True,
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    # "disk_space_limit": 1024 * 1024,
                },
                "enable_root_volume_disk_quota": True,
                "input_query": "a where a > 0"
            },
        )

        assert read_table("//tmp/t_out4") == [{"a": 1}]


@authors("artemagafonov")
class TestVirtualSandbox(YTEnvSetup):
    USE_PORTO = True

    NUM_SCHEDULERS = 1
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_table_replication_factor": 1,
            "default_file_replication_factor": 1,
        }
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

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "nbd": {
                    "block_cache_compressed_data_capacity": 536870912,
                    "client": {
                        "io_timeout": 30000,
                    },
                    "enabled": True,
                    "server": {
                        "unix_domain_socket": {
                            "path": _make_random_uds_path(),
                        },
                    },
                },
            },
        }
    }

    def setup_files(self):

        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", {"foo": "bar"})

        create("file", "//tmp/mapper.sh", attributes={"executable": True, "access_method": "nbd"})
        write_file("//tmp/mapper.sh", b"""echo {Hello=World}""")

        create("table", "//tmp/t_out1")
        create("table", "//tmp/t_out2")
        create("table", "//tmp/t_out3")

    @authors("artemagafonov")
    @pytest.mark.timeout(300)
    def test_use_virtual_sandbox(self):
        self.setup_files()

        map(
            in_="//tmp/t_in",
            out="//tmp/t_out1",
            command="./mapper.sh",
            file="//tmp/mapper.sh",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    # "disk_space_limit": 1024 * 1024,
                },
                "enable_root_volume_disk_quota": True,
                "enable_virtual_sandbox": True,
            },
        )

        assert read_table("//tmp/t_out1") == [{"Hello": "World"}]

    @authors("artemagafonov")
    @pytest.mark.timeout(300)
    def test_skip_files_inside_tmpfs(self):
        self.setup_files()

        map(
            in_="//tmp/t_in",
            out="//tmp/t_out2",
            command="./mapper.sh",
            file="//tmp/mapper.sh",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "tmpfs_path": ".",
                    "tmpfs_size": 1024 * 1024,
                    # "disk_space_limit": 1024 * 1024,
                },
                "enable_root_volume_disk_quota": True,
                "enable_virtual_sandbox": True,
            },
        )

        assert read_table("//tmp/t_out2") == [{"Hello": "World"}]

        map(
            in_="//tmp/t_in",
            out="//tmp/t_out3",
            command="./tmpfs/mapper.sh",
            spec={
                "max_failed_job_count": 1,
                "mapper": {
                    "tmpfs_path": "tmpfs",
                    "file_paths": [yson.to_yson_type("//tmp/mapper.sh", attributes={"file_name" : "tmpfs/mapper.sh"})],
                    "tmpfs_size": 1024 * 1024,
                    # "disk_space_limit": 1024 * 1024,
                },
                "enable_root_volume_disk_quota": True,
                "enable_virtual_sandbox": True,
            },
        )

        assert read_table("//tmp/t_out3") == [{"Hello": "World"}]


##################################################################


class _TestVolumeReuseInAllocationBase(TestPortoLayersBase):
    NUM_TEST_PARTITIONS = 3

    NUM_NODES = 1
    USE_DYNAMIC_TABLES = True

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "allocation": {
                        "enable_multiple_jobs": True,
                    },
                },
                "job_reporter": {
                    "reporting_period": 10,
                    "min_repeat_delay": 10,
                    "max_repeat_delay": 10,
                },
            },
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "job_reporter": {
                "enabled": True,
                "reporting_period": 10,
                "min_repeat_delay": 10,
                "max_repeat_delay": 10,
            },
        },
    }

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
        "job_resource_manager": {
            "resource_limits": {
                "cpu": 1,
                "user_slots": 1,
            },
        },
    }

    def setup_files(self):
        create("file", "//tmp/layer1", attributes={"replication_factor": 1})
        write_file("//tmp/layer1", open("layers/static-bin.tar", "rb").read())

    def setup_method(self, method):
        super().setup_method(method)
        sync_create_cells(1)
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )


class TestVolumeReuseInAllocation(_TestVolumeReuseInAllocationBase):

    @authors("krasovav")
    @pytest.mark.timeout(300)
    @pytest.mark.parametrize("with_fresh_volume", [False, True])
    def test_copy_to_full_reused_volume(self, with_fresh_volume):
        create("file", "//tmp/payload")
        write_file("//tmp/payload", b"x" * (3 * 1024 * 1024))
        volumes = {
            "root": {"layers": rootfs_layers()},
            "data": {
                "disk_request": {"type": "tmpfs", "disk_space": 4 * 1024 * 1024},
                "allow_reusing": True,
            },
        }
        mounts = [
            {"volume_id": "root", "mount_path": "/"},
            {"volume_id": "data", "mount_path": "/slot/sandbox/data"},
        ]
        if with_fresh_volume:
            volumes["scratch"] = {"disk_request": {"type": "tmpfs", "disk_space": 1024 * 1024}}
            mounts.append({"volume_id": "scratch", "mount_path": "/scratch"})

        op = vanilla(track=False, spec={
            "enable_multiple_jobs_in_allocation": True,
            "max_failed_job_count": 1,
            "tasks": {
                "task": {
                    "job_count": 2,
                    # Keep the first copy on the volume while the next job copies the same artifact.
                    "command": "mv data/payload data/first-payload",
                    "volumes": volumes,
                    "job_volume_mounts": mounts,
                    "copy_files": True,
                    "file_paths": [yson.to_yson_type("//tmp/payload", attributes={"file_name": "data/payload"})],
                },
            },
        })
        with raises_yt_error(code=yt_error_codes.VolumeSizeLimitExceeded):
            op.track()

        wait(lambda: len(op.list_jobs()) == 2)
        completed_job, = op.list_jobs(state="completed")
        failed_job, = op.list_jobs(state="failed")
        assert get_allocation_id_from_job_id(completed_job) == get_allocation_id_from_job_id(failed_job)
        node, = ls("//sys/cluster_nodes")
        locations = get(f"//sys/cluster_nodes/{node}/orchid/exec_node/slot_manager/locations")
        assert all(location["enabled"] for location in locations.values())

    @authors("pogorelov")
    @pytest.mark.parametrize("volume_type", ["tmpfs", "local_disk"])
    @pytest.mark.parametrize("with_layers", [False, True])
    def test_tmpfs_volume_reused_with_allow_reusing(self, volume_type, with_layers):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0}, {"k": 1}])

        data_volume_spec = {
            "disk_request": {
                "type": volume_type,
                "disk_space": 1024 * 1024,
            },
            "allow_reusing": True,
        }
        if with_layers:
            data_volume_spec["layers"] = [{"path": "//tmp/layer1"}]

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=(
                "cat; "
                "if [ -f /sandbox/my_volume/marker ]; then "
                "  echo 'REUSED' >&2; "
                "else "
                "  echo 'FRESH' >&2; "
                "  echo 'marker_content' > /sandbox/my_volume/marker; "
                "fi"
            ),
            spec={
                "max_failed_job_count": 1,
                "data_size_per_job": 1,
                "enable_multiple_jobs_in_allocation": True,
                "mapper": {
                    "volumes": {
                        "root": {
                            "layers": rootfs_layers("//tmp/layer1"),
                        },
                        "data": data_volume_spec,
                    },
                    "job_volumes_mounts": [
                        {"volume_id": "root", "mount_path": "/"},
                        {"volume_id": "data", "mount_path": "/sandbox/my_volume"},
                    ],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 2

        # Verify both jobs ran in the same allocation
        allocation_ids = [get_allocation_id_from_job_id(job_id) for job_id in job_ids]
        assert allocation_ids[0] == allocation_ids[1], "Both jobs should run in the same allocation"

        # Sort jobs by job_id lexicographically - first job has smaller job_id
        sorted_job_ids = sorted(job_ids)
        stderrs = [op.read_stderr(job_id).decode("utf-8").strip() for job_id in sorted_job_ids]

        # First job (lexicographically smaller job_id) should see FRESH,
        # second job should see REUSED
        assert stderrs[0] == "FRESH"
        assert stderrs[1] == "REUSED"

    @authors("pogorelov")
    def test_tmpfs_volume_not_reused_without_allow_reusing(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0}, {"k": 1}])

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=(
                "cat; "
                "if [ -f /sandbox/my_volume/marker ]; then "
                "  echo 'REUSED' >&2; "
                "else "
                "  echo 'FRESH' >&2; "
                "  echo 'marker_content' > /sandbox/my_volume/marker; "
                "fi"
            ),
            spec={
                "max_failed_job_count": 1,
                "data_size_per_job": 1,
                "enable_multiple_jobs_in_allocation": True,
                "mapper": {
                    "volumes": {
                        "root": {
                            "layers": rootfs_layers("//tmp/layer1"),
                        },
                        "data": {
                            "disk_request": {
                                "type": "tmpfs",
                                "disk_space": 1024 * 1024,
                            },
                            # allow_reusing defaults to False
                        },
                    },
                    "job_volumes_mounts": [
                        {"volume_id": "root", "mount_path": "/"},
                        {"volume_id": "data", "mount_path": "/sandbox/my_volume"},
                    ],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 2

        stderrs = [op.read_stderr(job_id).decode("utf-8").strip() for job_id in job_ids]
        # Both jobs should see FRESH since volume is not reused
        assert stderrs.count("FRESH") == 2
        assert "REUSED" not in stderrs

    @authors("pogorelov")
    def test_partial_volume_reuse(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0}, {"k": 1}])

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=(
                "cat; "
                "REUSABLE='FRESH'; NONREUSABLE='FRESH'; "
                "if [ -f /sandbox/reusable_vol/marker ]; then REUSABLE='REUSED'; fi; "
                "if [ -f /sandbox/nonreusable_vol/marker ]; then NONREUSABLE='REUSED'; fi; "
                "echo \"reusable=$REUSABLE nonreusable=$NONREUSABLE\" >&2; "
                "echo 'marker' > /sandbox/reusable_vol/marker; "
                "echo 'marker' > /sandbox/nonreusable_vol/marker"
            ),
            spec={
                "max_failed_job_count": 1,
                "data_size_per_job": 1,
                "enable_multiple_jobs_in_allocation": True,
                "mapper": {
                    "volumes": {
                        "root": {
                            "layers": rootfs_layers("//tmp/layer1"),
                        },
                        "reusable": {
                            "disk_request": {
                                "type": "tmpfs",
                                "disk_space": 1024 * 1024,
                            },
                            "allow_reusing": True,
                        },
                        "nonreusable": {
                            "disk_request": {
                                "type": "tmpfs",
                                "disk_space": 1024 * 1024,
                            },
                            "allow_reusing": False,
                        },
                    },
                    "job_volumes_mounts": [
                        {"volume_id": "root", "mount_path": "/"},
                        {"volume_id": "reusable", "mount_path": "/sandbox/reusable_vol"},
                        {"volume_id": "nonreusable", "mount_path": "/sandbox/nonreusable_vol"},
                    ],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 2

        stderrs = [op.read_stderr(job_id).decode("utf-8").strip() for job_id in job_ids]

        # First job should see both volumes as FRESH
        # Use space prefix to avoid matching "nonreusable=FRESH" which contains "reusable=FRESH"
        first_job_stderr = [s for s in stderrs if " reusable=FRESH" in (" " + s) and "nonreusable=FRESH" in s]
        assert len(first_job_stderr) == 1

        # Second job should see reusable as REUSED, nonreusable as FRESH
        second_job_stderr = [s for s in stderrs if "reusable=REUSED" in s and "nonreusable=FRESH" in s]
        assert len(second_job_stderr) == 1

    @authors("pogorelov")
    def test_root_volume_not_reused_without_allow_reusing(self):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0}, {"k": 1}])

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=(
                "cat; "
                "if [ -f /yt_root_reuse_marker ]; then "
                "  echo REUSED >&2; "
                "else "
                "  echo FRESH >&2; "
                "  echo marker_content > /yt_root_reuse_marker; "
                "fi"
            ),
            spec={
                "max_failed_job_count": 1,
                "data_size_per_job": 1,
                "enable_multiple_jobs_in_allocation": True,
                "mapper": {
                    "volumes": {
                        "root": {
                            "layers": rootfs_layers("//tmp/layer1"),
                            # allow_reusing defaults to False
                        },
                    },
                    "job_volumes_mounts": [
                        {"volume_id": "root", "mount_path": "/"},
                    ],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 2

        allocation_ids = [get_allocation_id_from_job_id(job_id) for job_id in job_ids]
        assert allocation_ids[0] == allocation_ids[1], "Both jobs should run in the same allocation"

        stderrs = [op.read_stderr(job_id).decode("utf-8").strip() for job_id in job_ids]

        assert stderrs.count("FRESH") == 2, \
            f"Each job should receive a fresh root volume when allow_reusing=False, got: {stderrs}"


class TestRootVolumeReuseInAllocation(_TestVolumeReuseInAllocationBase):
    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
        "job_resource_manager": {
            "resource_limits": {
                "cpu": 1,
                "user_slots": 1,
            },
        },
    }

    @authors("pogorelov")
    @pytest.mark.parametrize("abort_operation", [False, True])
    def test_porto_place_cleanup_at_allocation_finish(self, abort_operation):
        op = run_test_vanilla(
            with_breakpoint("BREAKPOINT"),
            spec={
                "enable_multiple_jobs_in_allocation": False,
            },
            task_patch={
                "layer_paths": [ROOTFS_LAYER_PATH],
            },
        )
        job_id, = wait_breakpoint(op, job_count=1)
        allocation_id = get_allocation_id_from_job_id(job_id)
        node, = ls("//sys/cluster_nodes")
        holder_path = f"//sys/cluster_nodes/{node}/orchid/exec_node/job_resource_manager/resource_holders/{allocation_id}"
        assert exists(holder_path)

        location = self.Env.configs["node"][0]["exec_node"]["slot_manager"]["locations"][0]
        marker = Path(location["path"]) / "0" / "porto_place" / "allocation_cleanup_marker"
        marker.write_text("workspace data")

        if abort_operation:
            op.abort(wait_until_finished=True)
        else:
            release_breakpoint(job_id=job_id)
            op.track()

        wait(lambda: not exists(holder_path))
        assert not marker.exists()

    @authors("pogorelov")
    def test_root_volume_reused_with_allow_reusing(self):
        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0}, {"k": 1}])

        # Test root volume reuse with allow_reusing=True.
        # The first job writes a marker into the root volume. The second job must
        # observe it; comparing volume paths alone is insufficient since a
        # removed volume can be recreated at the same path.
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=(
                "cat; "
                "if [ -f /yt_root_reuse_marker ]; then "
                "  echo REUSED >&2; "
                "else "
                "  echo FRESH >&2; "
                "  echo marker_content > /yt_root_reuse_marker; "
                "fi"
            ),
            spec={
                "max_failed_job_count": 1,
                "data_size_per_job": 1,
                "enable_multiple_jobs_in_allocation": True,
                "mapper": {
                    "volumes": {
                        "root": {
                            "allow_reusing": True,
                        },
                    },
                    "job_volumes_mounts": [
                        {"volume_id": "root", "mount_path": "/"},
                    ],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 2

        # Verify both jobs ran in the same allocation.
        allocation_ids = [get_allocation_id_from_job_id(job_id) for job_id in job_ids]
        assert allocation_ids[0] == allocation_ids[1], "Both jobs should run in the same allocation"

        stderrs = [op.read_stderr(job_id).decode("utf-8").strip() for job_id in job_ids]
        assert stderrs.count("FRESH") == 1, f"Exactly one job should create the root marker, got: {stderrs}"
        assert stderrs.count("REUSED") == 1, f"Exactly one job should observe the root marker, got: {stderrs}"


class TestSidecarVolumeReuseInAllocation(TestPortoLayersBase):
    ENABLE_MULTIDAEMON = False
    NUM_TEST_PARTITIONS = 3
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_NODE_CONFIG = {
        "job_resource_manager": {
            "resource_limits": {
                "cpu": 1,
                "user_slots": 1,
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "allocation": {
                        "enable_multiple_jobs": True,
                    },
                },
            },
        },
    }

    def _run_volume_reuse_test(
        self,
        volumes,
        job_volume_mounts,
        sidecar_volume_mounts,
        sidecar_data_path,
        job_data_path,
        allow_reusing,
        check_job_root_reuse=False,
    ):
        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})
        write_table("//tmp/t_in", [{"k": 0}, {"k": 1}])

        state_dir = create_tmpdir("sidecar_volume_reuse")
        state_path = shlex.quote(state_dir + "/state")
        temporary_state_path = shlex.quote(state_dir + "/state.tmp")
        results_file = state_dir + "/results"
        results_path = shlex.quote(results_file)
        sidecar_marker = shlex.quote(sidecar_data_path.rstrip("/") + "/sidecar_marker")
        reuse_checks = [f'test "$(cat {sidecar_marker})" = sidecar']
        job_commands = ["cat", f"while [ ! -f {state_path} ]; do sleep 0.1; done"]
        main_results_file = state_dir + "/main_results"
        if check_job_root_reuse:
            job_commands.append(
                "if [ -f /main_root_marker ]; then echo REUSED; "
                "else echo main > /main_root_marker && echo FRESH; fi >> "
                + shlex.quote(main_results_file)
            )
        if job_data_path is not None:
            job_marker = shlex.quote(sidecar_data_path.rstrip("/") + "/job_marker")
            reuse_checks.append(f'test "$(cat {job_marker})" = job')
            job_sidecar_marker = shlex.quote(job_data_path.rstrip("/") + "/sidecar_marker")
            job_marker = shlex.quote(job_data_path.rstrip("/") + "/job_marker")
            job_commands.extend([
                f'test "$(cat {job_sidecar_marker})" = sidecar',
                f"echo job > {job_marker}",
            ])
        job_commands.extend([
            f"cat {state_path} >&2",
            f'echo "$YT_JOB_ID $(cat {state_path})" >> {results_path}',
            f"rm {state_path}",
        ])

        sidecar_command = " && ".join([
            f"if [ -f {sidecar_marker} ]; then "
            + " && ".join(reuse_checks + ["reuse_state=REUSED"])
            + f"; else echo sidecar > {sidecar_marker} && reuse_state=FRESH; fi",
            f'echo "$reuse_state" > {temporary_state_path}',
            f"mv {temporary_state_path} {state_path}",
            "exec sleep 1000",
        ])
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=" && ".join(job_commands),
            spec={
                "data_size_per_job": 1,
                "enable_multiple_jobs_in_allocation": True,
                "disable_rbind_root_volume": True,
                "mapper": {
                    "job_time_limit": 30000,
                    "volumes": volumes,
                    "job_volume_mounts": job_volume_mounts,
                    "sidecars": {
                        "sidecar": {
                            "command": sidecar_command,
                            "sidecar_volume_mounts": sidecar_volume_mounts,
                        },
                    },
                },
            },
        )

        assert op.get_job_count("completed") == 2
        with open(results_file) as results:
            job_ids, states = zip(*(line.split() for line in results))
        assert len(job_ids) == 2
        allocation_ids = {get_allocation_id_from_job_id(job_id) for job_id in job_ids}
        assert len(allocation_ids) == 1
        assert sorted(states) == (["FRESH", "REUSED"] if allow_reusing else ["FRESH", "FRESH"])
        if check_job_root_reuse:
            with open(main_results_file) as results:
                assert results.read().splitlines() == ["FRESH", "REUSED"]

    @authors("krasovav")
    @pytest.mark.timeout(180)
    def test_reused_job_root_with_fresh_sidecar_root(self):
        volumes = {
            "main_root": {"layers": [{"path": ROOTFS_LAYER_PATH}], "allow_reusing": True},
            "sidecar_root": {"layers": [{"path": ROOTFS_LAYER_PATH}], "allow_reusing": False},
        }

        self._run_volume_reuse_test(
            volumes=volumes,
            job_volume_mounts=[{"volume_id": "main_root", "mount_path": "/"}],
            sidecar_volume_mounts=[{"volume_id": "sidecar_root", "mount_path": "/"}],
            sidecar_data_path="/",
            job_data_path=None,
            allow_reusing=False,
            check_job_root_reuse=True,
        )

    @authors("krasovav")
    def test_root_directories_failure_cleans_created_roots(self):
        update_controller_agent_config("system_layer_path", None)
        update_controller_agent_config(
            "max_job_aborts_until_operation_failure/root_volume_preparation_failed", 1,
        )

        layer = io.BytesIO()
        with tarfile.open(fileobj=layer, mode="w") as archive:
            slot = tarfile.TarInfo("slot")
            slot.size = 1
            slot.mode = 0o644
            archive.addfile(slot, io.BytesIO(b"x"))
        create("file", "//tmp/invalid_root_layer")
        write_file("//tmp/invalid_root_layer", layer.getvalue())

        node, = ls("//sys/cluster_nodes")
        node_orchid = f"//sys/cluster_nodes/{node}/orchid/exec_node"
        overlay_count = (
            profiler_factory()
            .at_node(node)
            .with_tags({"type": "overlay"})
            .gauge("volumes/count")
        )
        wait(lambda: not overlay_count.get())

        op = vanilla(track=False, spec={
            "enable_root_volume_disk_quota": True,
            "tasks": {
                "master": {
                    "job_count": 1,
                    "command": "true",
                    "volumes": {
                        "main": {"layers": rootfs_layers("//tmp/invalid_root_layer")},
                        "sidecar": {"layers": rootfs_layers()},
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
        context = error.find_matching_error(
            predicate=lambda inner: inner.attributes.get("volume_id") == "main",
        )
        assert context is not None, str(error)
        assert context.message == "Failed to prepare job root volume directories"

        wait(lambda: not get(node_orchid + "/job_controller/active_jobs"))
        wait(lambda: overlay_count.get() == 0)
        locations = get(node_orchid + "/slot_manager/locations")
        assert all(location["enabled"] for location in locations.values())

    @authors("krasovav")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("shared_root", [False, True])
    @pytest.mark.parametrize("allow_reusing", [False, True])
    def test_sidecar_root_volume_reuse(self, shared_root, allow_reusing):
        volumes = {"main_root": {"layers": [{"path": ROOTFS_LAYER_PATH}]}}
        sidecar_root_id = "main_root" if shared_root else "sidecar_root"
        volumes[sidecar_root_id] = {
            "layers": [{"path": ROOTFS_LAYER_PATH}],
            "allow_reusing": allow_reusing,
        }

        self._run_volume_reuse_test(
            volumes=volumes,
            job_volume_mounts=[{"volume_id": "main_root", "mount_path": "/"}],
            sidecar_volume_mounts=[{"volume_id": sidecar_root_id, "mount_path": "/"}],
            sidecar_data_path="/",
            job_data_path="/" if shared_root else None,
            allow_reusing=allow_reusing,
        )

    @authors("krasovav")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("volume_type", ["local_disk", "tmpfs"])
    @pytest.mark.parametrize("shared_with_job", [False, True])
    @pytest.mark.parametrize("allow_reusing", [False, True])
    def test_sidecar_non_root_volume_reuse(self, volume_type, shared_with_job, allow_reusing):
        volumes = {
            "main_root": {
                "layers": [{"path": ROOTFS_LAYER_PATH}],
                "allow_reusing": True,
            },
            "sidecar_root": {
                "layers": [{"path": ROOTFS_LAYER_PATH}],
                "allow_reusing": True,
            },
            "data": {
                "disk_request": {"type": volume_type, "disk_space": 10 * 1024 * 1024},
                "allow_reusing": allow_reusing,
            },
        }
        job_volume_mounts = [{"volume_id": "main_root", "mount_path": "/"}]
        if shared_with_job:
            job_volume_mounts.append({"volume_id": "data", "mount_path": "/job_data"})

        self._run_volume_reuse_test(
            volumes=volumes,
            job_volume_mounts=job_volume_mounts,
            sidecar_volume_mounts=[
                {"volume_id": "sidecar_root", "mount_path": "/"},
                {"volume_id": "data", "mount_path": "/sidecar_data"},
            ],
            sidecar_data_path="/sidecar_data",
            job_data_path="/job_data" if shared_with_job else None,
            allow_reusing=allow_reusing,
        )


class TestNestedVolumeReuseInAllocation(_TestVolumeReuseInAllocationBase):
    NUM_TEST_PARTITIONS = 3

    @authors("pogorelov")
    @pytest.mark.parametrize("outer_type", ["tmpfs", "local_disk"])
    @pytest.mark.parametrize("inner_type", ["tmpfs", "local_disk"])
    @pytest.mark.parametrize("reuse_inner", [False, True])
    @pytest.mark.parametrize("reuse_outer", [False, True])
    def test_nested_volume_reuse(self, outer_type, inner_type, reuse_inner, reuse_outer):
        self.setup_files()

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        write_table("//tmp/t_in", [{"k": 0}, {"k": 1}])

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=(
                "cat; "
                "OUTER='FRESH'; INNER='FRESH'; "
                "if [ -f /sandbox/outer_vol/marker ]; then OUTER='REUSED'; fi; "
                "if [ -f /sandbox/outer_vol/inner_vol/marker ]; then INNER='REUSED'; fi; "
                "echo \"outer=$OUTER inner=$INNER\" >&2; "
                "echo 'marker' > /sandbox/outer_vol/marker; "
                "echo 'marker' > /sandbox/outer_vol/inner_vol/marker"
            ),
            spec={
                "max_failed_job_count": 1,
                "data_size_per_job": 1,
                "enable_multiple_jobs_in_allocation": True,
                "mapper": {
                    "volumes": {
                        "root": {
                            "layers": rootfs_layers("//tmp/layer1"),
                        },
                        "outer": {
                            "disk_request": {
                                "type": outer_type,
                                "disk_space": 2 * 1024 * 1024,
                            },
                            "allow_reusing": reuse_outer,
                        },
                        "inner": {
                            "disk_request": {
                                "type": inner_type,
                                "disk_space": 1024 * 1024,
                            },
                            "allow_reusing": reuse_inner,
                        },
                    },
                    "job_volumes_mounts": [
                        {"volume_id": "root", "mount_path": "/"},
                        {"volume_id": "outer", "mount_path": "/sandbox/outer_vol"},
                        {"volume_id": "inner", "mount_path": "/sandbox/outer_vol/inner_vol"},
                    ],
                },
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 2

        sorted_job_ids = sorted(job_ids)
        stderrs = [op.read_stderr(job_id).decode("utf-8").strip() for job_id in sorted_job_ids]

        expected_outer_second = "REUSED" if reuse_outer else "FRESH"
        expected_inner_second = "REUSED" if reuse_inner else "FRESH"

        assert stderrs[0] == "outer=FRESH inner=FRESH"
        assert stderrs[1] == f"outer={expected_outer_second} inner={expected_inner_second}"


class TestVolumeReuseInGangOperation(TestPortoLayersBase):
    NUM_NODES = 2
    USE_DYNAMIC_TABLES = True

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "allocation": {
                        "enable_multiple_jobs": True,
                    },
                },
                "job_reporter": {
                    "reporting_period": 10,
                    "min_repeat_delay": 10,
                    "max_repeat_delay": 10,
                },
            },
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "job_reporter": {
                "enabled": True,
                "reporting_period": 10,
                "min_repeat_delay": 10,
                "max_repeat_delay": 10,
            },
        },
    }

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
        "job_resource_manager": {
            "resource_limits": {
                "cpu": 1,
                "user_slots": 1,
            },
        },
    }

    def setup_method(self, method):
        super(TestVolumeReuseInGangOperation, self).setup_method(method)
        sync_create_cells(1)
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

    @authors("pogorelov")
    def test_volume_reused_in_gang_operation(self):
        self.setup_files()

        op = run_test_vanilla(
            with_breakpoint(
                "if [ -f /sandbox/my_volume/marker ]; then "
                "  echo 'REUSED' >&2; "
                "else "
                "  echo 'FRESH' >&2; "
                "  echo 'marker_content' > /sandbox/my_volume/marker; "
                "fi; "
                "BREAKPOINT"
            ),
            job_count=2,
            task_patch={
                "gang_options": {},
                "volumes": {
                    "root": {
                        "layers": rootfs_layers("//tmp/layer1"),
                    },
                    "data": {
                        "disk_request": {
                            "type": "tmpfs",
                            "disk_space": 1024 * 1024,
                        },
                        "allow_reusing": True,
                    },
                },
                "job_volumes_mounts": [
                    {"volume_id": "root", "mount_path": "/"},
                    {"volume_id": "data", "mount_path": "/sandbox/my_volume"},
                ],
            },
            spec={
                "enable_multiple_jobs_in_allocation": True,
                "max_failed_job_count": 1,
            },
            track=False,
        )

        job_ids = wait_breakpoint(op, job_count=2)
        first_job_id = job_ids[0]

        first_incarnation_reused_job_id = next(jid for jid in job_ids if jid != first_job_id)
        reused_allocation_id = get_allocation_id_from_job_id(first_incarnation_reused_job_id)

        current_incarnation = get(op.get_orchid_path() + "/controller/operation_incarnation")

        # Abort one job to trigger incarnation switch
        abort_job(first_job_id)

        wait(lambda: get(op.get_orchid_path() + "/controller/operation_incarnation") != current_incarnation)

        for job_id in job_ids:
            release_breakpoint(job_id=job_id)

        new_job_ids = wait_breakpoint(op, job_count=2)
        release_breakpoint()

        op.track()

        # Find the job that ran in the reused allocation
        new_job_ids_in_reused_alloc = [
            jid for jid in new_job_ids
            if get_allocation_id_from_job_id(jid) == reused_allocation_id
        ]
        assert len(new_job_ids_in_reused_alloc) == 1

        # The job in the reused allocation should see the marker file
        reused_job_stderr = op.read_stderr(new_job_ids_in_reused_alloc[0]).decode("utf-8")
        assert "REUSED" in reused_job_stderr

    @authors("pogorelov")
    def test_gang_jobs_aborted_before_volume_preparation(self):
        self.setup_files()

        update_nodes_dynamic_config({
            "exec_node": {
                "job_controller": {
                    "job_common": {
                        "testing": {
                            "delay_in_artifacts_caching": 30000,
                        },
                    },
                },
            },
        })

        op = run_test_vanilla(
            with_breakpoint(
                "if [ -f /sandbox/my_volume/marker ]; then "
                "  echo 'REUSED' >&2; "
                "else "
                "  echo 'FRESH' >&2; "
                "  echo 'marker_content' > /sandbox/my_volume/marker; "
                "fi; "
                "BREAKPOINT"
            ),
            job_count=2,
            task_patch={
                "gang_options": {},
                "volumes": {
                    "root": {
                        "layers": rootfs_layers("//tmp/layer1"),
                    },
                    "data": {
                        "disk_request": {
                            "type": "tmpfs",
                            "disk_space": 1024 * 1024,
                        },
                        "allow_reusing": True,
                    },
                },
                "job_volumes_mounts": [
                    {"volume_id": "root", "mount_path": "/"},
                    {"volume_id": "data", "mount_path": "/sandbox/my_volume"},
                ],
            },
            spec={
                "enable_multiple_jobs_in_allocation": True,
                "max_failed_job_count": 1,
            },
            track=False,
        )

        # Wait for jobs to start but not complete artifact caching
        wait(lambda: len(op.list_jobs()) == 2)
        first_incarnation_job_ids = list(op.list_jobs())
        job_id = first_incarnation_job_ids[0]
        wait(lambda: op.get_job_phase(job_id) == "caching_artifacts")

        time.sleep(3)

        # Remove the delay
        update_nodes_dynamic_config({
            "exec_node": {
                "job_controller": {
                    "job_common": {
                        "testing": {
                            "delay_in_artifacts_caching": None,
                        },
                    },
                },
            },
        })

        first_incarnation_reused_job_id = next(
            jid for jid in first_incarnation_job_ids if jid != job_id
        )
        reused_allocation_id = get_allocation_id_from_job_id(first_incarnation_reused_job_id)

        current_incarnation = get(op.get_orchid_path() + "/controller/operation_incarnation")

        # Abort one job to trigger incarnation switch
        abort_job(job_id)

        wait(lambda: get(op.get_orchid_path() + "/controller/operation_incarnation") != current_incarnation)

        new_job_ids = wait_breakpoint(op, job_count=2)
        release_breakpoint()

        op.track()

        # Find the job that ran in the reused allocation
        new_job_ids_in_reused_alloc = [
            jid for jid in new_job_ids
            if get_allocation_id_from_job_id(jid) == reused_allocation_id
        ]
        assert len(new_job_ids_in_reused_alloc) == 1

        # The job in the reused allocation should see FRESH because volumes were not prepared
        # before the abort (abort happened during artifact caching delay)
        reused_job_stderr = op.read_stderr(new_job_ids_in_reused_alloc[0]).decode("utf-8")
        assert "FRESH" in reused_job_stderr


class TestLayerReuseInAllocationBase(TestPortoLayersBase):
    NUM_NODES = 1
    NUM_SCHEDULERS = 1
    USE_DYNAMIC_TABLES = True

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_controller": {
                    "allocation": {
                        "enable_multiple_jobs": True,
                    },
                },
                "job_reporter": {
                    "reporting_period": 10,
                    "min_repeat_delay": 10,
                    "max_repeat_delay": 10,
                },
            },
        },
    }

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "enable_job_reporter": True,
            "enable_job_spec_reporter": True,
            "enable_job_stderr_reporter": True,
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "job_reporter": {
                "enabled": True,
                "reporting_period": 10,
                "min_repeat_delay": 10,
                "max_repeat_delay": 10,
            },
        },
    }

    DELTA_NODE_CONFIG = {
        "exec_node": {
            "slot_manager": {
                "job_environment": {
                    "type": "porto",
                },
            },
        },
        "data_node": {
            "volume_manager": {
                "enable_layers_cache": True,
                "cache_capacity_fraction": 1.0,
                "layer_locations": [
                    {
                        # Size of unpacked layer layers/static-bin.tar is 3207704 bytes.
                        # Quota below the layer size forces SLRU eviction after the
                        # first job; the layer must remain alive via the TLayerPtr
                        # stored in TPortoJobFSSecretary::PreparedLayers_.
                        "quota": 1 * 1024 * 1024,
                    },
                ],
            },
        },
        "job_resource_manager": {
            "resource_limits": {
                "cpu": 1,
                "user_slots": 1,
            },
        },
    }

    def setup_method(self, method):
        super().setup_method(method)
        sync_create_cells(1)
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

    def setup_files(self):
        create("file", "//tmp/layer1", attributes={"replication_factor": 1})
        write_file("//tmp/layer1", open("layers/static-bin.tar", "rb").read())

    def _get_node_debug_logs(self, filter_string, node_index=0):
        # Inlined copy of TestLayerCacheBase._get_node_debug_logs because we
        # don't inherit from it directly (TestLayerCacheBase has its own
        # DELTA_NODE_CONFIG that we override here).
        writers = self.Env.configs["node"][node_index]["logging"]["writers"]
        node_debug_logs_filename = None
        for writer_name in writers:
            if "debug" in writer_name:
                node_debug_logs_filename = writers[writer_name]["file_name"]
                break
        assert node_debug_logs_filename is not None

        if node_debug_logs_filename.endswith(".zst"):
            compressed_file = open(node_debug_logs_filename, "rb")
            decompressor = zstd.ZstdDecompressor()
            binary_reader = decompressor.stream_reader(compressed_file, read_size=8192)
            logfile = io.TextIOWrapper(binary_reader, encoding="utf-8", errors="ignore")
        elif node_debug_logs_filename.endswith(".gz"):
            logfile = gzip.open(node_debug_logs_filename, "b")
        else:
            logfile = open(node_debug_logs_filename, "b")

        def _filter(line):
            return filter_string in line

        return [line for line in logfile if _filter(line)]

    def _get_user_layer_import_logs(self, node_index=0):
        return filter_layer_cache_logs(
            self._get_node_debug_logs("Layer added to cache", node_index=node_index),
            "//tmp/layer1")


class TestLayerReuseInAllocation(TestLayerReuseInAllocationBase):
    @authors("pogorelov")
    def test_layer_not_reimported_on_allocation_reuse(self):
        self.setup_files()

        # The node debug log is shared with sibling test methods in this
        # class because YTEnvSetup keeps a single cluster per test class,
        # so we must measure the delta of "Layer added to cache" entries,
        # not the absolute count.
        initial_imports = len(self._get_user_layer_import_logs())

        op = vanilla(
            track=False,
            spec={
                "tasks": {
                    "task_a": {
                        "job_count": 2,
                        "command": with_breakpoint("BREAKPOINT"),
                        "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                    },
                },
                "enable_multiple_jobs_in_allocation": True,
                "max_failed_job_count": 1,
            },
        )

        job_id1, = wait_breakpoint(op, job_count=1)
        release_breakpoint(job_id=job_id1)

        job_id2, = wait_breakpoint(op, job_count=1)

        assert get_allocation_id_from_job_id(job_id1) == get_allocation_id_from_job_id(job_id2)

        release_breakpoint(job_id=job_id2)

        op.track()

        # The layer must be imported exactly once for the entire allocation:
        # the second job sees its key already in TPortoJobFSSecretary::PreparedLayers_
        # and the layer-preparation phase is skipped via the existing
        # "Layer preparation is not needed" early exit, even though the SLRU
        # cache evicted the layer due to quota (the TLayerPtr stored in
        # PreparedLayers_ pins the on-disk layer for the whole allocation).
        logs = self._get_user_layer_import_logs()
        new_imports = len(logs) - initial_imports
        assert new_imports == 1, \
            "Layer should be imported exactly once for the whole allocation; " \
            "new imports during this test: {}, all logs: {}".format(new_imports, logs)

        # Check layer download statistics.
        stats1 = op.get_job_statistics(job_id1)
        stats2 = op.get_job_statistics(job_id2)

        # First job must have downloaded and imported the layer.
        assert stats1["exec_agent"]["artifacts"]["layers_downloaded_size"]["sum"] > 0
        assert stats1["exec_agent"]["artifacts"]["layers_imported_size"]["sum"] > 0

        # Second job in same allocation must not have downloaded or imported any layers.
        assert stats2["exec_agent"]["artifacts"]["layers_cached_size"]["sum"] == 0
        assert stats2["exec_agent"]["artifacts"]["layers_downloaded_size"]["sum"] == 0
        assert stats2["exec_agent"]["artifacts"]["layers_downloaded_total_duration"]["sum"] == 0
        assert stats2["exec_agent"]["artifacts"]["layers_import_total_duration"]["sum"] == 0
        assert stats2["exec_agent"]["artifacts"]["layers_imported_size"]["sum"] == 0
        assert stats2["exec_agent"]["artifacts"]["layers_layer_cache_hit_size"]["sum"] == 0
        assert stats2["exec_agent"]["artifacts"]["layers_chunk_cache_hit_size"]["sum"] == 0
        assert stats2["exec_agent"]["artifacts"]["layers_layer_cache_async_hit_size"]["sum"] == 0
        assert stats2["exec_agent"]["artifacts"]["layers_chunk_cache_async_hit_size"]["sum"] == 0

        # For any job, layers_cached_size must be the sum of the four breakdown stats.
        for job_stats in (stats1, stats2):
            artifacts = job_stats["exec_agent"]["artifacts"]
            assert artifacts["layers_cached_size"]["sum"] == (
                artifacts["layers_layer_cache_hit_size"]["sum"]
                + artifacts["layers_chunk_cache_hit_size"]["sum"]
                + artifacts["layers_layer_cache_async_hit_size"]["sum"]
                + artifacts["layers_chunk_cache_async_hit_size"]["sum"])

    @authors("pogorelov")
    def test_layer_evicted_when_allocation_not_reused(self):
        self.setup_files()

        update_controller_agent_config("allocation_job_count_limit", 1)

        # Capture the baseline before this test runs an operation; sibling
        # test methods in the same class share the node debug log because
        # YTEnvSetup keeps a single cluster per test class.
        initial_imports = len(self._get_user_layer_import_logs())

        op = vanilla(
            track=False,
            spec={
                "tasks": {
                    "task_a": {
                        "job_count": 2,
                        "command": with_breakpoint("BREAKPOINT"),
                        "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                    },
                },
                "enable_multiple_jobs_in_allocation": True,
                "max_failed_job_count": 1,
                "testing": {
                    "settle_job_delay": {
                        "duration": 2000,
                        "type": "async",
                    },
                },
            },
        )

        job_id1, = wait_breakpoint(op, job_count=1)
        release_breakpoint(job_id=job_id1)

        job_id2, = wait_breakpoint(op, job_count=1)
        release_breakpoint(job_id=job_id2)

        op.track()

        # With allocation_job_count_limit=1 the allocation is not reused.
        # The first allocation finishes (PreparedLayers_ is released, the
        # SLRU cache evicts the layer due to small quota), so the second
        # job in a fresh allocation must re-import the layer from scratch.
        assert get_allocation_id_from_job_id(job_id1) != get_allocation_id_from_job_id(job_id2)

        logs = self._get_user_layer_import_logs()

        # Each fresh allocation must re-import the layer exactly once: with
        # job_count=2 and allocation_job_count_limit=1 we get exactly two
        # fresh allocations (asserted via different allocation ids above),
        # so the delta of "Layer added to cache" entries must be exactly 2.
        # We measure delta because the node debug log is shared with other
        # test methods in this class.
        new_imports = len(logs) - initial_imports
        assert new_imports == 2, \
            "Each fresh allocation should re-import the layer exactly once; " \
            "expected 2 new imports, got {} (initial: {}, total: {}); all logs: {}".format(
                new_imports, initial_imports, len(logs), logs)


class TestLayerReuseInAllocationOfGangOperation(TestLayerReuseInAllocationBase):
    NUM_NODES = 2

    @authors("pogorelov")
    def test_layer_not_reimported_in_gang_operation(self):
        self.setup_files()

        op = run_test_vanilla(
            with_breakpoint("BREAKPOINT"),
            job_count=2,
            task_patch={
                "gang_options": {},
                "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
            },
            spec={
                "enable_multiple_jobs_in_allocation": True,
                "max_failed_job_count": 1,
            },
            track=False,
        )

        job_ids = wait_breakpoint(op, job_count=2)

        first_job_id = job_ids[0]

        first_incarnation_reused_job_id = next(jid for jid in job_ids if jid != first_job_id)
        reused_allocation_id = get_allocation_id_from_job_id(first_incarnation_reused_job_id)

        reused_job_address = get_job(op.id, first_incarnation_reused_job_id)["address"]
        reused_node_index = self.Env.get_node_index_by_address(reused_job_address)

        reused_node_initial_imports = len(
            self._get_user_layer_import_logs(node_index=reused_node_index)
        )

        current_incarnation = get(op.get_orchid_path() + "/controller/operation_incarnation")

        abort_job(first_job_id)

        wait(lambda: get(op.get_orchid_path() + "/controller/operation_incarnation") != current_incarnation)

        for jid in job_ids:
            release_breakpoint(job_id=jid)

        new_job_ids = wait_breakpoint(op, job_count=2)
        release_breakpoint()

        op.track()

        new_job_ids_in_reused_alloc = [
            jid for jid in new_job_ids
            if get_allocation_id_from_job_id(jid) == reused_allocation_id
        ]
        assert len(new_job_ids_in_reused_alloc) == 1

        reused_node_final_imports = len(
            self._get_user_layer_import_logs(node_index=reused_node_index)
        )

        delta = reused_node_final_imports - reused_node_initial_imports
        assert delta == 0, \
            "the reused allocation's reincarnation job must reuse PreparedLayers_ on the same node " \
            "and skip layer import; new imports on this node: {}, total: {}".format(
                delta, reused_node_final_imports)


##################################################################


class TestRWNbdDisk(TestNbdDiskBase):
    NUM_TEST_PARTITIONS = 2
    NUM_NODES = 3
    DELTA_NODE_FLAVORS = [["data", "exec"], ["data"], ["data"]]
    USE_SLOT_USER_ID = False

    # Porto cannot apply project quotas to the test runner's tmpfs-backed slots.
    DELTA_NODE_CONFIG = {
        "data_node": {"volume_manager": {"enable_disk_quota": False}},
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                # The cache must not reserve a fraction of the shared host filesystem.
                "chunk_cache": {"disk_space_gap_ratio": 0.0},
                "nbd": {
                    "enabled": True,
                    "read_write_enabled": True,
                    "server": {
                        "unix_domain_socket": {
                            "path": _make_random_uds_path(),
                        },
                    },
                },
            },
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = update(TestNbdDiskBase.DELTA_CONTROLLER_AGENT_CONFIG, {
        "controller_agent": {
            "vanilla_operation_options": {
                "user_job": {
                    "journal_nbd": {
                        "block_store": {
                            "replication_factor": 1,
                            "read_quorum": 1,
                            "write_quorum": 1,
                        },
                    },
                },
            },
        }
    })

    NBD_BACKENDS = ["chunk", "journal_replicated", "journal_erasure"]

    def _configure_nbd_backend(self, backend):
        journal = backend != "chunk"
        erasure = backend == "journal_erasure"
        if journal:
            update_controller_agent_config("vanilla_operation_options/user_job/journal_nbd", {
                "block_cache": {"capacity": 0},
                "block_flusher": {
                    "dirty_block_pool_capacity": 1024 * 1024,
                    "dirty_fraction_threshold": 0.0,
                },
                "block_store": {
                    "erasure_codec": "xor_2_1" if erasure else "none",
                    "replication_factor": 1,
                    "read_quorum": 2 if erasure else 1,
                    "write_quorum": 3 if erasure else 1,
                },
            }, wait_for_orchid=False)
        self._set_journal_nbd_enabled(journal)

    def _set_journal_nbd_enabled(self, enabled):
        update_controller_agent_config("vanilla_operation_options/user_job/journal_nbd/enable", enabled)

    @authors("krasovav")
    @pytest.mark.timeout(300)
    def test_nbd_root_cleanup_after_overlay_creation_failure(self, request):
        import porto

        self._set_journal_nbd_enabled(False)
        set_account_disk_space_limit("tmp", 10 * 1024**3, "ssd_nbd")
        update_controller_agent_config("max_job_aborts_until_operation_failure/root_volume_preparation_failed", 1)

        node, = ls("//sys/exec_nodes")
        profiler = profiler_factory().at_node(node)
        nbd_volumes = profiler.gauge("volumes/count", {"type": "nbd"})
        wait(lambda: not nbd_volumes.get())
        nbd_created = profiler.counter("volumes/created", {"type": "nbd"})
        overlay_errors = profiler.counter("volumes/create_errors", {"type": "overlay"})
        registered = profiler.counter("nbd/device/registered", {"file_path": "rw"})
        unregistered = profiler.counter("nbd/device/unregistered", {"file_path": "rw"})
        aborted_jobs = profiler.counter("job_controller/job_final_state", {"origin": "scheduler", "state": "aborted"})

        location, = self.Env.configs["node"][0]["data_node"]["volume_manager"]["layer_locations"]
        meta_path = os.path.join(location["path"], "volumes_meta")
        wait(lambda: os.path.isdir(meta_path) and not os.listdir(meta_path))
        # The tmpfs root and the NBD metadata take one inode each. The overlay needs a third.
        meta_volume = porto.Connection().CreateVolume(
            path=meta_path, backend="tmpfs", space_limit=str(1024**2), inode_limit="2", permissions="0777",
        )
        request.addfinalizer(meta_volume.Unlink)
        assert os.statvfs(meta_path).f_favail == 1

        op = run_test_vanilla(
            "true",
            task_patch={
                "volumes": {
                    "root": {
                        "layers": rootfs_layers(),
                        "disk_request": {
                            "type": "nbd",
                            "medium_name": "ssd_nbd",
                            "disk_space": 64 * 1024**2,
                            "account": "tmp",
                        },
                    },
                },
                "job_volume_mounts": [{"volume_id": "root", "mount_path": "/"}],
            },
        )
        try:
            with raises_yt_error(code=yt_error_codes.NotEnoughDiskSpace):
                op.track()
        finally:
            wait(lambda: not os.listdir(meta_path))

        wait(lambda: nbd_volumes.get() == 0 and unregistered.get_delta() == 1)
        wait(lambda: aborted_jobs.get_delta() == 1)
        assert nbd_created.get_delta() == 1
        assert overlay_errors.get_delta() == 1
        assert registered.get_delta() == 1

        # Follow the same device from registration through the start of this job's cleanup.
        write_log_barrier(node)
        log_path = self.Env.configs["node"][0]["logging"]["writers"]["info-node-0"]["file_name"]
        open_log = zstd.open if log_path.endswith(".zst") else open
        with open_log(log_path, "rt") as log:
            assert any("\tStarting job (" in line and op.id in line for line in log)
            registration = next((line for line in log if "\tNbd\tRegistered device (" in line), None)
            assert registration is not None, "Missing RW NBD device registration"
            device_name = re.search(r"\bName: ([\w-]+)", registration).group(1)
            assert any("\tClean up after scheduler job (" in line and op.id in line for line in log)
            assert any(
                "\tNbd\tUnregistered device (" in line and f"Name: {device_name}" in line for line in log
            ), f"NBD device {device_name} was removed before job cleanup"

    @authors("krasovav")
    @pytest.mark.timeout(300)
    @pytest.mark.parametrize("sandbox_quota", [False, True])
    def test_sidecar_nbd_root_volumes_without_job_root(self, sandbox_quota):
        remove_default_layer_path()
        self._set_journal_nbd_enabled(False)
        set_account_disk_space_limit("tmp", 10 * 1024 * 1024 * 1024, "ssd_nbd")

        names = ("first", "second")
        volumes = {}
        job_volume_mounts = []
        if sandbox_quota:
            volumes["sandbox"] = {
                "disk_request": {"type": "local_disk", "disk_space": 32 * 1024 * 1024, "medium_name": "ssd_nbd"},
            }
            job_volume_mounts.append({"volume_id": "sandbox", "mount_path": "/"})
        sidecars = {}
        for name in names:
            volumes[name] = {
                "layers": [{"path": ROOTFS_LAYER_PATH}],
                "disk_request": {
                    "type": "nbd", "disk_space": 64 * 1024 * 1024, "medium_name": "ssd_nbd", "account": "tmp",
                },
            }
            sidecars[name] = {
                "command": " && ".join([
                    "echo ok > /sidecar_file",
                    events_on_fs().notify_event_cmd(name),
                    "sleep 1000",
                ]),
                "sidecar_volume_mounts": [{"volume_id": name, "mount_path": "/"}],
            }

        op = run_test_vanilla(
            " && ".join(events_on_fs().wait_event_cmd(name) for name in names),
            task_patch={
                "volumes": volumes,
                "job_volume_mounts": job_volume_mounts,
                "sidecars": sidecars,
            },
            spec={"max_failed_job_count": 3},
        )
        if sandbox_quota:
            with raises_yt_error(code=yt_error_codes.UserJobWithoutLayers):
                op.track()
            assert op.get_job_count("failed") == 1
        else:
            op.track()

    @authors("babenko")
    @pytest.mark.timeout(300)
    @pytest.mark.parametrize("backend", NBD_BACKENDS)
    def test_rw_nbd_disk(self, backend):
        set_account_disk_space_limit("tmp", 10 * 1024**3, "ssd_nbd")
        self._configure_nbd_backend(backend)
        journal = backend != "chunk"
        self._create_squashfs_layer()

        command = (
            "set -e; dd if=/dev/urandom of=expected bs=1M count=4; "
            "dd if=expected of=$YT_ROOT_FS/probe bs=1M oflag=direct conv=fsync; "
            "dd if=$YT_ROOT_FS/probe of=actual bs=1M iflag=direct; cmp expected actual"
        )
        op = run_test_vanilla(
            with_breakpoint(command + "; BREAKPOINT") if journal else command,
            spec={"max_failed_job_count": 1},
            task_patch={
                "layer_paths": ["//tmp/squashfs.img", ROOTFS_LAYER_PATH],
                "disk_request": {
                    "medium_name": "ssd_nbd",
                    "account": "tmp",
                    "disk_space": 64 * 1024 * 1024,
                    "nbd_disk": {},
                },
            },
        )
        if journal:
            wait_breakpoint(op, job_count=1)
            transaction_id = get(op.get_path() + "/@journal_nbd_transaction_id")
            chunks = ls("//sys/chunks", attributes=["staging_transaction_id", "type", "erasure_codec"])
            journal_chunks = [
                chunk.attributes for chunk in chunks
                if chunk.attributes.get("staging_transaction_id") == transaction_id
            ]
            assert journal_chunks
            for chunk in journal_chunks:
                if backend == "journal_erasure":
                    assert chunk["type"] == "erasure_journal_chunk"
                    assert chunk["erasure_codec"] == "xor_2_1"
                else:
                    assert chunk["type"] == "journal_chunk"
            release_breakpoint()
        op.track()

    @authors("babenko")
    @pytest.mark.timeout(300)
    def test_rw_journal_nbd_disk_with_volume_mounts(self):
        set_account_disk_space_limit("tmp", 10 * 1024 * 1024 * 1024, "ssd_nbd")
        self._set_journal_nbd_enabled(True)

        self._create_squashfs_layer()

        # A tmpfs volume next to the NBD root checks that journal specs are matched by volume name.
        command = (
            "echo nbd-rw-ok | tee $YT_ROOT_FS/probe.txt 1>&2 && cat $YT_ROOT_FS/probe.txt 1>&2 && "
            "echo tmpfs-ok > /sandbox/data/probe.txt && cat /sandbox/data/probe.txt 1>&2"
        )

        op = vanilla(spec={
            "max_failed_job_count": 1,
            "tasks": {
                "task": {
                    "job_count": 1,
                    "command": command,
                    "volumes": {
                        "root": {
                            "layers": rootfs_layers("//tmp/squashfs.img"),
                            "disk_request": {
                                "type": "nbd",
                                "medium_name": "ssd_nbd",
                                "account": "tmp",
                                "disk_space": 64 * 1024 * 1024,
                                "nbd_disk": {},
                            },
                        },
                        "data": {
                            "disk_request": {
                                "type": "tmpfs",
                                "disk_space": 1024 * 1024,
                            },
                        },
                    },
                    "job_volume_mounts": [
                        {"volume_id": "root", "mount_path": "/"},
                        {"volume_id": "data", "mount_path": "/sandbox/data"},
                    ],
                },
            },
        })

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        stderr = op.read_stderr(job_ids[0])
        assert b"nbd-rw-ok" in stderr
        assert b"tmpfs-ok" in stderr

    @authors("krasovav")
    @pytest.mark.timeout(300)
    @pytest.mark.parametrize("backend", NBD_BACKENDS)
    @pytest.mark.parametrize("main_root_type", ["local_disk", "nbd"])
    def test_sidecar_nbd_root_volumes(self, backend, main_root_type):
        update_nodes_dynamic_config({
            "exec_node": {"job_controller": {"allocation": {"enable_multiple_jobs": True}}},
        })

        set_account_disk_space_limit("tmp", 10 * 1024 * 1024 * 1024, "ssd_nbd")
        self._configure_nbd_backend(backend)
        self._create_squashfs_layer()
        job_ids_file = create_tmpdir("sidecar_nbd_roots") + "/job_ids"

        def wait_event(name):
            return f"while [ ! -f /sync/{name} ]; do sleep 0.1; done"

        def notify_event(name):
            return f"touch /sync/{name}"

        task = {
            "job_count": 2,
            "job_time_limit": 60000,
            "command": " && ".join([
                "test ! -e /job_marker",
                "echo job > /job_marker",
                wait_event("first_ready"),
                wait_event("second_ready"),
                "test ! -e /sidecar_marker",
                'test "$(cat /job_marker)" = job',
                f'echo "$YT_JOB_ID" >> {shlex.quote(job_ids_file)}',
                notify_event("finish"),
            ]),
            "volumes": {
                "sync": {"disk_request": {"type": "tmpfs", "disk_space": 1024 * 1024}},
            },
            "job_volume_mounts": [
                {"volume_id": "main", "mount_path": "/"},
                {"volume_id": "sync", "mount_path": "/sync"},
            ],
            "sidecars": {},
        }
        for name in ("main", "first", "second"):
            volume_type = main_root_type if name == "main" else "nbd"
            disk_request = {
                "type": volume_type,
                "medium_name": "ssd_nbd",
                "account": "tmp",
                "disk_space": 64 * 1024 * 1024,
            }
            if volume_type == "nbd":
                disk_request["nbd_disk"] = {}
            task["volumes"][name] = {
                "layers": rootfs_layers("//tmp/squashfs.img"),
                "disk_request": disk_request,
            }
            if name == "main":
                continue

            other = "second" if name == "first" else "first"
            task["sidecars"][name] = {
                "command": " && ".join([
                    "test ! -e /job_marker",
                    "test ! -e /sidecar_marker",
                    f"echo {name} > /sidecar_marker",
                    notify_event(name + "_wrote"),
                    wait_event(other + "_wrote"),
                    f'test "$(cat /sidecar_marker)" = {name}',
                    notify_event(name + "_ready"),
                    wait_event("finish"),
                ]),
                "sidecar_volume_mounts": [
                    {"volume_id": name, "mount_path": "/"},
                    {"volume_id": "sync", "mount_path": "/sync"},
                ],
            }

        op = vanilla(spec={
            "max_failed_job_count": 1,
            "enable_multiple_jobs_in_allocation": True,
            "resource_limits": {"user_slots": 1},
            "tasks": {"master": task},
        })
        assert op.get_job_count("completed") == 2
        with open(job_ids_file) as jobs:
            job_ids = jobs.read().splitlines()
        assert len(job_ids) == 2
        assert len({get_allocation_id_from_job_id(job_id) for job_id in job_ids}) == 1

    def _create_squashfs_layer(self):
        create("file", "//tmp/squashfs.img", attributes={"replication_factor": 1})
        write_file("//tmp/squashfs.img", open("layers/squashfs.img", "rb").read())
        set("//tmp/squashfs.img/@filesystem", "squashfs")
        set("//tmp/squashfs.img/@access_method", "nbd")

    @authors("babenko")
    @pytest.mark.timeout(300)
    @pytest.mark.parametrize("disk_request,error", [
        # The journal backend creates chunks in Cypress, so it needs an account.
        ({"medium_name": "ssd_nbd", "disk_space": 64 * 1024 * 1024, "nbd_disk": {}},
         "are required in disk request"),
        ({"account": "tmp", "disk_space": 64 * 1024 * 1024, "nbd_disk": {}},
         '"medium_name" is required in disk request'),
        # Smaller than the smallest journalled ext4.
        ({"medium_name": "ssd_nbd", "account": "tmp", "disk_space": 1024 * 1024, "nbd_disk": {}},
         "too small for NBD disk"),
        ({"medium_name": "ssd_nbd", "account": "tmp", "disk_space": 1024 ** 4, "nbd_disk": {}},
         "exceeds maximum limit for NBD disk"),
    ])
    def test_malformed_journal_nbd_disk_request(self, disk_request, error):
        set_account_disk_space_limit("tmp", 10 * 1024 * 1024 * 1024, "ssd_nbd")
        self._set_journal_nbd_enabled(True)

        with raises_yt_error(error):
            vanilla(
                spec={
                    "max_failed_job_count": 1,
                    "tasks": {
                        "task": {
                            "job_count": 1,
                            "command": "true",
                            "disk_request": disk_request,
                        },
                    },
                })


class TestLocationOverflowBase(PortoVolumeMixin, TestPortoLayersBase):
    NUM_MASTERS = 1
    NUM_NODES = 1

    PORTO_VOLUME_BACKEND = "tmpfs"
    PORTO_VOLUME_SIZE = 512 * 1024 * 1024

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "enable_allocation_abort_on_zero_user_slots": False,
        },
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "cypress_manager": {
            "default_table_replication_factor": 1,
            "default_file_replication_factor": 1,
        },
    }

    def setup_method(self, method):
        super().setup_method(method)
        self.node_address = ls("//sys/cluster_nodes")[0]
        self.controller_agent_address = ls("//sys/controller_agents/instances")[0]
        wait(lambda: get(f"//sys/cluster_nodes/{self.node_address}/@resource_limits/user_slots") == 1)

    def teardown_method(self, method):
        for name in ("disabled", "filler"):
            if os.path.exists(f"{self.porto_volume_path}/{name}"):
                os.remove(f"{self.porto_volume_path}/{name}")
        filler_dir = f"{self.porto_volume_path}/filler_inodes"
        if os.path.isdir(filler_dir):
            shutil.rmtree(filler_dir, ignore_errors=True)
        with Restarter(self.Env, NODES_SERVICE):
            pass
        super().teardown_method(method)

    def _assert_location_enabled(self):
        resource_manager = f"//sys/cluster_nodes/{self.node_address}/orchid/exec_node/job_resource_manager"
        assert get(f"{resource_manager}/resource_limits/user_slots") == 1
        assert not os.path.exists(f"{self.porto_volume_path}/disabled")
        assert len(get(f"//sys/cluster_nodes/{self.node_address}/@alerts")) == 0

    def _wait_for_job_cleanup(self):
        job_controller = f"//sys/cluster_nodes/{self.node_address}/orchid/exec_node/job_controller"
        wait(lambda: (
            get(f"{job_controller}/active_job_count") == 0
            and len(get(f"{job_controller}/jobs_waiting_for_cleanup")) == 0
        ))

    def _fill_location(self):
        statvfs = os.statvfs(self.porto_volume_path)
        free = statvfs.f_bavail * statvfs.f_frsize
        chunk = b"x" * (1024 * 1024)
        with open(f"{self.porto_volume_path}/filler", "ab", buffering=0) as filler:
            try:
                written = 0
                while written < free + 4 * 1024 * 1024:
                    written += filler.write(chunk)
            except OSError as error:
                if error.errno != errno.ENOSPC:
                    raise

    def _assert_no_new_files(self, baseline):
        new = self._location_files() - baseline
        assert len(new) == 0, sorted(new)

    def _read_abort_entry(self, operation_id, from_barrier):
        entries = []

        def read_abort_entries():
            nonlocal entries
            entries = read_structured_log(
                self.path_to_run + "/logs/controller-agent-0.json.log",
                from_barrier=from_barrier,
                to_barrier=write_log_barrier(self.controller_agent_address),
                row_filter=lambda e: (
                    e.get("event_type") == "job_aborted" and
                    e.get("operation_id") == operation_id
                ),
            )
            return len(entries) > 0

        wait(read_abort_entries)
        assert len(entries) == 1, entries
        return entries[0]


class TestLayerLocationOverflowBase(TestLocationOverflowBase):
    DELTA_NODE_CONFIG = {
        "data_node": {
            "volume_manager": {
                "enable_layers_cache": True,
                "layer_locations": [
                    {
                        "disk_health_checker": {
                            "check_period": 3600000,
                        },
                    },
                ],
            },
        },
    }

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        super().modify_node_config(config, cluster_index)
        config["data_node"]["volume_manager"]["layer_locations"][0]["path"] = cls.porto_volume_path

    def _location_files(self):
        entries = Set()
        for sub in ("porto_layers", "layers_meta", "volumes", "volumes_meta", "porto_volumes"):
            directory = f"{self.porto_volume_path}/{sub}"
            if os.path.isdir(directory):
                for name in os.listdir(directory):
                    entries.add(f"{sub}/{name}")
        return entries


class TestLayerLocationImportOverflow(TestLayerLocationOverflowBase):
    PORTO_VOLUME_SIZE = 2 * 1024 * 1024

    @authors("dann239")
    def test_location_not_disabled_on_import_enospc(self):
        update_controller_agent_config("system_layer_path", None)

        create("file", "//tmp/layer1")
        write_file("//tmp/layer1", open("layers/static-bin.tar", "rb").read())

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        write_table("//tmp/t_in", [{"k": 0}])

        baseline = self._location_files()

        with raises_yt_error("Layer unpacking failed"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="true",
                spec={
                    "fail_on_job_restart": True,
                    "mapper": {
                        "layer_paths": ["//tmp/layer1"],
                    },
                },
            )

        self._assert_location_enabled()
        self._assert_no_new_files(baseline)


class TestSlotLocationVolumeCreateOverflow(TestLocationOverflowBase):
    PORTO_VOLUME_INODE_LIMIT = 1024

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        super().modify_node_config(config, cluster_index)
        location = config["exec_node"]["slot_manager"]["locations"][0]
        location["path"] = cls.porto_volume_path
        location["disk_health_checker"] = {"check_period": 3600000}

    def _warmup_cache(self, porto_place):
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=with_breakpoint("cat && BREAKPOINT"),
            spec={
                "enable_root_volume_disk_quota": False,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                },
            },
            track=False,
        )
        job_id, = wait_breakpoint(op)
        try:
            slot_dirs = [*porto_place.parent.glob("*/"), *porto_place.glob("*/")]
        finally:
            release_breakpoint(job_id=job_id)
        op.track()
        self._wait_for_job_cleanup()
        return sum(not path.exists() for path in slot_dirs)

    @authors("dann239")
    @pytest.mark.parametrize("volume_type", ["local_disk", "tmpfs"])
    def test_location_not_disabled_on_volume_create_enospc(self, volume_type):
        create("file", "//tmp/layer1")
        write_file("//tmp/layer1", open("layers/static-bin.tar", "rb").read())

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        write_table("//tmp/t_in", [{"k": 0}])

        porto_place = Path(self.porto_volume_path) / "0" / "porto_place"
        slot_inodes = self._warmup_cache(porto_place)

        # Leave just enough inodes to rebuild the slot directories before creating volumes/<id>.
        filler = Path(self.porto_volume_path) / "filler_inodes"
        filler.mkdir()
        for i in range(os.statvfs(filler).f_favail - slot_inodes):
            (filler / str(i)).touch()

        baseline = Set(porto_place.glob("*/*"))

        from_barrier = write_log_barrier(self.controller_agent_address)
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="true",
            spec={
                "fail_on_job_restart": True,
                "enable_root_volume_disk_quota": False,  # Prepare root in the layer location.
                "mapper": {
                    "volumes": {
                        "1": {
                            "layers": [{"path": "//tmp/layer1"}],
                            "disk_request": {
                                "type": volume_type,
                                "disk_space": 1024 * 1024,
                            },
                        },
                    },
                    "job_volumes_mounts": [
                        {
                            "volume_id": "1",
                            "mount_path": "/sandbox",
                        },
                    ],
                },
            },
            track=False,
        )
        op.wait_for_state("failed")
        assert op.get_job_count("aborted") == 1

        entry = self._read_abort_entry(op.id, from_barrier)
        assert entry["error"]["attributes"]["abort_reason"] == "not_enough_disk_space"
        error = str(entry["error"])
        assert "Failed to prepare non-root volumes" in error
        assert f'Failed to create "{volume_type}" volume' in error
        assert "No space left on device" in error

        self._wait_for_job_cleanup()
        self._assert_location_enabled()
        assert Set(porto_place.glob("*/*")) <= baseline


class TestLayerLocationPostUnpackOverflow(TestLayerLocationOverflowBase):
    PORTO_VOLUME_INODE_LIMIT = 16384

    def _free_inodes(self):
        return os.statvfs(self.porto_volume_path).f_favail

    def _fill_inodes_leaving(self, leave):
        path = self.porto_volume_path
        filler_dir = f"{path}/filler_inodes"
        os.mkdir(filler_dir)
        free = self._free_inodes()
        for i in range(max(0, free - leave)):
            open(f"{filler_dir}/{i}", "w").close()

    def _import_layer_job(self, layer_path):
        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="cat",
            spec={
                "mapper": {
                    "layer_paths": [layer_path, ROOTFS_LAYER_PATH],
                },
            },
        )
        self._wait_for_job_cleanup()

    @authors("dann239")
    def test_location_not_disabled_on_post_unpack_enospc(self):
        for name in ("//tmp/layer1", "//tmp/layer_probe1", "//tmp/layer_probe2"):
            create("file", name)
            write_file(name, open("layers/static-bin.tar", "rb").read())

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        write_table("//tmp/t_in", [{"k": 0}])

        self._import_layer_job("//tmp/layer_probe1")
        free_before = self._free_inodes()

        self._import_layer_job("//tmp/layer_probe2")
        free_after = self._free_inodes()

        layer_inode_count = free_before - free_after
        assert layer_inode_count > 1, (free_before, free_after)

        # Leave enough inodes except for the .meta file.
        self._fill_inodes_leaving(layer_inode_count - 1)

        baseline = self._location_files()

        from_barrier = write_log_barrier(self.controller_agent_address)
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="cat",
            spec={
                "fail_on_job_restart": True,
                "mapper": {
                    "layer_paths": ["//tmp/layer1", ROOTFS_LAYER_PATH],
                },
            },
            track=False,
        )
        op.wait_for_state("failed")
        assert op.get_job_count("aborted") == 1

        entry = self._read_abort_entry(op.id, from_barrier)
        error = str(entry["error"])

        assert "Layer unpacking failed" not in error
        assert "Failed to import layer" in error

        self._assert_location_enabled()
        self._assert_no_new_files(baseline)


class TestLayerLocationHealthCheckOverflow(TestLayerLocationOverflowBase):
    PORTO_VOLUME_SIZE = 2 * 1024 * 1024

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        super().modify_node_config(config, cluster_index)
        layer_location = config["data_node"]["volume_manager"]["layer_locations"][0]
        layer_location["disk_health_checker"]["check_period"] = 1000

    @authors("dann239")
    def test_location_not_disabled_on_health_check_enospc(self):
        def health_check_ignored():
            self._fill_location()
            with zstd.open(self.path_to_run + "/logs/node-0.log.zst", "rt") as log:
                return any(
                    "Disk health check ignored" in line and self.porto_volume_path in line
                    for line in log
                )

        wait(health_check_ignored)

        self._assert_location_enabled()


class TestCacheLocationLayerDownloadOverflow(TestLocationOverflowBase):
    PORTO_VOLUME_SIZE = 2 * 1024 * 1024

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        super().modify_node_config(config, cluster_index)
        config["data_node"]["cache_locations"][0]["path"] = cls.porto_volume_path

    def _location_files(self):
        files = Set()
        for root, _, names in os.walk(self.porto_volume_path):
            for name in names:
                path = os.path.relpath(os.path.join(root, name), self.porto_volume_path)
                if path != "health_check~":
                    files.add(path)
        return files

    @authors("dann239")
    @pytest.mark.parametrize("enable_tracker", [False, True])
    def test_cache_location_not_disabled_on_layer_download_enospc(self, enable_tracker):
        update_nodes_dynamic_config(
            {"enable_pending_downloads_tracker": enable_tracker},
            path="exec_node/chunk_cache",
        )
        update_controller_agent_config("system_layer_path", None)

        create("file", "//tmp/layer1")
        write_file("//tmp/layer1", open("layers/static-bin.tar", "rb").read())

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        write_table("//tmp/t_in", [{"k": 0}])

        baseline = self._location_files()

        from_barrier = write_log_barrier(self.controller_agent_address)
        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="cat",
            spec={
                "fail_on_job_restart": True,
                "mapper": {
                    "layer_paths": ["//tmp/layer1"],
                },
            },
            track=False,
        )

        op.wait_for_state("failed")
        assert op.get_job_count("aborted") == 1

        self._assert_location_enabled()

        entry = self._read_abort_entry(op.id, from_barrier)
        expected_error = (
            "Cannot find a suitable location for artifact chunk"
            if enable_tracker
            else "No space left on device"
        )
        assert expected_error in str(entry["error"])

        self._assert_no_new_files(baseline)
