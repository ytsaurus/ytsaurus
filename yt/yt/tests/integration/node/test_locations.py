from yt_env_setup import YTEnvSetup, Restarter, NODES_SERVICE
from yt_porto_volume import PortoVolumeMixin

from yt_helpers import profiler_factory, read_structured_log, write_log_barrier

from yt_commands import (
    authors, read_table, wait, wait_no_assert, ls, set, get, map, update_nodes_dynamic_config, create,
    write_file, write_table, merge, exists, raises_yt_error, update_controller_agent_config,
    set_account_disk_space_limit, get_account_disk_space_limit, remove,
    run_test_vanilla)

from yt.common import YtError

import yt_error_codes

import pytest
import builtins
import contextlib
import os
import shutil
import time


class TestLocationMisconfigured(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1
    MEDIUM_CONFIG = {
        "default": {},
        "test": {"create_at_master": False},
    }

    @authors("don-dron")
    def test_location_medium_misconfigured(self):
        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1

        with Restarter(self.Env, NODES_SERVICE):
            pass

        get("//sys/cluster_nodes/{}/@".format(nodes[0]))

        def check_alerts():
            alerts = get("//sys/cluster_nodes/{}/@alerts".format(nodes[0]))
            return len(alerts) == 1 and alerts[0]["code"] == yt_error_codes.LocationMediumIsMisconfigured

        wait(lambda: check_alerts())


class TestDisabledStoreLocationOnStartup(YTEnvSetup):
    ENABLE_MULTIDAEMON = False
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 0

    @authors("shindo")
    def test_scan_disables_store_location(self):
        node = ls("//sys/cluster_nodes")[0]
        store = self.Env.configs["node"][0]["data_node"]["store_locations"][0]["path"]
        lock_path = os.path.join(store, "disabled")
        journal_dir = os.path.join(store, "multiplexed")

        try:
            with Restarter(self.Env, NODES_SERVICE):
                journals = builtins.set(os.listdir(journal_dir))
                assert any(name.endswith(".log") for name in journals)
                with open(lock_path, "x"):
                    pass

            def has_scan_alert():
                alerts = get(f"//sys/cluster_nodes/{node}/@alerts")
                return any(
                    alert.get("attributes", {}).get("location_path") == store
                    and any(
                        error["message"] == "Empty lock file found"
                        for error in alert.get("inner_errors", [])
                    )
                    for alert in alerts
                )

            assert builtins.set(os.listdir(journal_dir)) == journals
            wait(has_scan_alert)
        finally:
            with Restarter(self.Env, NODES_SERVICE):
                if os.path.exists(lock_path):
                    os.remove(lock_path)


class TestStoreLocationScan(YTEnvSetup):
    ENABLE_MULTIDAEMON = False
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 0

    @authors("jmvssnovikov")
    def test_removes_temporary_files_on_restart(self):
        create("table", "//tmp/t", attributes={"replication_factor": 1})
        rows = [{"value": "persistent"}]
        write_table("//tmp/t", rows)

        store = self.Env.configs["node"][0]["data_node"]["store_locations"][0]["path"]
        temporary_paths = [
            os.path.join(store, "00", "leftover~"),
            os.path.join(store, "trash", "00", "leftover~"),
            os.path.join(store, "multiplexed", "leftover~"),
        ]
        with Restarter(self.Env, NODES_SERVICE):
            for path in temporary_paths:
                with open(path, "x"):
                    pass

        assert all(not os.path.exists(path) for path in temporary_paths)
        assert read_table("//tmp/t") == rows


class TestDisableCacheLocation(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1

    def teardown_method(self, method):
        chunk_cache = self.Env.configs["node"][0]["data_node"]["cache_locations"][0]["path"]
        if os.path.exists(f"{chunk_cache}/disabled"):
            os.remove(f"{chunk_cache}/disabled")
        with Restarter(self.Env, NODES_SERVICE):
            pass
        super().teardown_method(method)

    @authors("don-dron")
    def test_disable_cache_location(self):
        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        chunk_cache = self.Env.configs["node"][0]["data_node"]["cache_locations"][0]["path"]

        assert not os.path.exists("{}/disabled".format(chunk_cache))

        create("file", "//tmp/file.py")

        create("table", "//tmp/t_input", attributes={"schema": [{"name": "k", "type": "int64", "sort_order": "ascending"}]})
        create("table", "//tmp/t_output", attributes={"schema": [{"name": "k", "type": "int64", "sort_order": "ascending"}]})
        create("table", "//tmp/table", attributes={"schema": [{"name": "k", "type": "int64", "sort_order": "ascending"}]})
        set("//tmp/t_input/@replication_factor", 1)
        set("//tmp/t_output/@replication_factor", 1)
        set("//tmp/table/@replication_factor", 1)
        set("//tmp/file.py/@replication_factor", 1)

        set("//tmp/t_input/@compression_codec", "none")
        set("//tmp/t_output/@compression_codec", "none")
        set("//tmp/table/@compression_codec", "none")
        set("//tmp/file.py/@compression_codec", "none")

        write_file(
            "//tmp/file.py",
            b"""
import sys

for line in sys.stdin:
    print(line)
        """, file_writer={"upload_replication_factor": 1}
        )
        rows = [{"k": i} for i in range(10)]
        write_table("//tmp/t_input", rows)
        write_table("//tmp/t_output", rows)

        merge(in_=["//tmp/t_input[2:6,4:8]", "//tmp/t_output[1:3,5:7]"],
              out="//tmp/table",
              mode="sorted",
              spec={"data_weight_per_job": 1})

        assert get("//tmp/table/@chunk_count") > 1

        update_nodes_dynamic_config({
            "exec_node": {
                "chunk_cache": {
                    "test_cache_location_disabling": True,
                }
            }
        })
        op = map(
            in_="//tmp/t_input",
            out="//tmp/t_output",
            command="python3 file.py",
            spec={
                "mapper": {
                    "input_format": "json",
                    "output_format": "json",
                    "file_paths": ["//tmp/file.py", "<format=json>//tmp/table"],
                },
            },
            track=False
        )

        wait(lambda: os.path.exists("{}/disabled".format(chunk_cache)))

        assert os.path.exists("{}/disabled".format(chunk_cache))

        os.remove("{}/disabled".format(chunk_cache))

        update_nodes_dynamic_config({
            "exec_node": {
                "chunk_cache": {
                    "test_cache_location_disabling": False,
                }
            }
        })

        with Restarter(self.Env, NODES_SERVICE):
            pass

        op.track()

    @authors("dann239")
    def test_disabled_location_holds_no_artifacts(self):
        node = ls("//sys/cluster_nodes")[0]
        chunk_cache = self.Env.configs["node"][0]["data_node"]["cache_locations"][0]["path"]
        assert not os.path.exists(f"{chunk_cache}/disabled")

        # We set compression_codec here so that it trips the test_cache_location_disabling check.
        create("file", "//tmp/file_big", attributes={"compression_codec": "lz4"})
        write_file(
            "//tmp/file_big",
            b"x" * (1024 * 1024),
            file_writer={"upload_replication_factor": 1},
        )

        create("file", "//tmp/file_small")
        write_file(
            "//tmp/file_small",
            b"y" * 4096,
            file_writer={"upload_replication_factor": 1},
        )

        update_nodes_dynamic_config({
            "exec_node": {
                "chunk_cache": {
                    "test_cache_location_disabling": True,
                },
            },
        })

        op = run_test_vanilla(
            command="true",
            spec={"max_failed_job_count": 1},
            task_patch={"file_paths": ["//tmp/file_big", "//tmp/file_small"]},
            track=False,
        )

        wait(lambda: os.path.exists(f"{chunk_cache}/disabled"))
        op.abort()

        def cache_artifact_count():
            total = 0
            for segment in ("younger", "older"):
                value = profiler_factory().at_node(node).gauge(
                    name="exec_node/artifact_cache/size",
                    fixed_tags={"segment": segment},
                ).get()
                if value is not None:
                    total += value
            return total

        wait(lambda: cache_artifact_count() == 0)

    @authors("dann239")
    def test_disabled_location_alert(self):
        node = ls("//sys/cluster_nodes")[0]
        chunk_cache = self.Env.configs["node"][0]["data_node"]["cache_locations"][0]["path"]
        assert not os.path.exists(f"{chunk_cache}/disabled")

        # We set compression_codec here so that it trips the test_cache_location_disabling check.
        create("file", "//tmp/file", attributes={"compression_codec": "lz4"})
        write_file(
            "//tmp/file",
            b"x" * (1024 * 1024),
            file_writer={"upload_replication_factor": 1},
        )

        update_nodes_dynamic_config({
            "exec_node": {
                "chunk_cache": {
                    "test_cache_location_disabling": True,
                },
            },
        })

        op = run_test_vanilla(
            command="true",
            task_patch={"file_paths": ["//tmp/file"]},
            track=False,
        )

        wait(lambda: os.path.exists(f"{chunk_cache}/disabled"))
        op.abort()

        def check_alerts():
            alerts = get(f"//sys/cluster_nodes/{node}/@alerts")
            return len(alerts) == 1 and "is disabled" in alerts[0]["message"]

        wait(check_alerts)


class TestPerLocationFullHeartbeats(YTEnvSetup):
    ENABLE_MULTIDAEMON = False
    NUM_MASTERS = 1
    NUM_NODES = 1
    MEDIUM_CONFIG = {f"hdd{i}": {} for i in range(10)}

    @classmethod
    def setup_class(cls):
        super().setup_class()

        disk_space_limit = get_account_disk_space_limit("tmp", "default")
        for medium_name in cls.MEDIUM_CONFIG:
            set_account_disk_space_limit("tmp", disk_space_limit, medium=medium_name)

    @classmethod
    def create_chunk_on_every_medium(cls):
        for i, medium_name in enumerate(cls.MEDIUM_CONFIG):
            table_path = f"//tmp/t{i}"
            create("table", table_path, recursive=True, attributes={
                "replication_factor": 1,
                "primary_medium": medium_name,
            })
            assert exists(f"{table_path}/@media/{medium_name}")
            write_table(table_path, [{"key": "value"}])

    @classmethod
    def check_chunk_on_every_medium(cls):
        for i, medium_name in enumerate(cls.MEDIUM_CONFIG):
            assert get(f"//tmp/t{i}/@primary_medium") == medium_name

    @classmethod
    def remove_chunks_on_every_medium(cls):
        for i, _ in enumerate(cls.MEDIUM_CONFIG):
            remove(f"//tmp/t{i}")

    @authors("grphil")
    def test_empty_locations_are_reported(self):
        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        node = nodes[0]
        set("//sys/@config/chunk_manager/data_node_tracker/verify_all_locations_are_reported_in_full_heartbeats", True)

        with Restarter(self.Env, NODES_SERVICE):
            pass

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")

        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "ignore_empty_locations_in_full_heartbeats": True,
                },
            }
        })

        with Restarter(self.Env, NODES_SERVICE, sync=False):
            wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "offline")
            set("//sys/@config/node_tracker/max_locations_being_disposed", 0)

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "being_disposed")
        set("//sys/@config/node_tracker/max_locations_being_disposed", 20)

        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "ignore_empty_locations_in_full_heartbeats": False,
                },
            }
        })

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")

        with Restarter(self.Env, NODES_SERVICE, sync=False):
            pass

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")

    @authors("danilalexeev")
    def test_interrupt_full_heartbeat_session(self):
        self.create_chunk_on_every_medium()

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        node = nodes[0]

        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "full_heartbeat_session_sleep_duration": 500,
                },
            }
        })
        # Now a data node full heartbeat session will take not less than 10s.

        with Restarter(self.Env, NODES_SERVICE, sync=False):
            pass

        # Full heartbeat is in session.
        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "registered")

        with Restarter(self.Env, NODES_SERVICE, sync=False):
            pass

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")

    @authors("grphil")
    def test_location_indexes_in_heartbeats(self):
        self.create_chunk_on_every_medium()

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1
        node = nodes[0]

        set("//sys/@config/chunk_manager/data_node_tracker/enable_location_indexes_in_data_node_heartbeats", True)

        with Restarter(self.Env, NODES_SERVICE, sync=False):
            pass

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")

        locations = get(f"//sys/cluster_nodes/{node}/orchid/data_node/location_manager/store_locations")
        location_indexes = builtins.set()
        for location in locations:
            index = location["index"]
            assert index > 0
            assert index not in location_indexes
            location_indexes.add(index)

        self.check_chunk_on_every_medium()
        self.remove_chunks_on_every_medium()
        self.create_chunk_on_every_medium()

        set("//sys/@config/chunk_manager/data_node_tracker/check_location_convergence_by_index_and_uuid_on_confirmation", False)
        set("//sys/@config/chunk_manager/data_node_tracker/use_location_indexes_to_search_location_on_confirmation", False)
        set("//sys/@config/chunk_manager/data_node_tracker/use_location_indexes_in_sequoia_chunk_confirmation", False)
        set("//sys/@config/chunk_manager/data_node_tracker/enable_location_indexes_in_data_node_heartbeats", False)

        with Restarter(self.Env, NODES_SERVICE, sync=False):
            pass

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")

        locations = get(f"//sys/cluster_nodes/{node}/orchid/data_node/location_manager/store_locations")
        for location in locations:
            assert location["index"] == 0

        self.check_chunk_on_every_medium()


class TestLocationChunkConfirmation(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts and alerts.
    NUM_MASTERS = 3
    NUM_SECONDARY_MASTER_CELLS = 1
    NUM_NODES = 4

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
    }

    def write_and_check(self):
        rows = [{"a": "b"}]
        write_table("//tmp/t", rows)
        assert read_table("//tmp/t") == rows

    @authors("cherepashka")
    @pytest.mark.parametrize("enabling_flag_name", ["use_location_indexes_in_sequoia_chunk_confirmation", "use_location_indexes_to_search_location_on_confirmation"])
    def test_enable_location_indices_in_chunk_confirmation(self, enabling_flag_name):
        create("table", "//tmp/t")

        assert get("//sys/@config/chunk_manager/data_node_tracker/enable_location_indexes_in_data_node_heartbeats")
        set(f"//sys/@config/chunk_manager/data_node_tracker/{enabling_flag_name}", False)
        self.write_and_check()
        set(f"//sys/@config/chunk_manager/data_node_tracker/{enabling_flag_name}", True)
        # Nodes already send indices to master, here we check that master-servers start to handle indices correctly.
        self.write_and_check()

    @authors("cherepashka")
    def test_enable_location_indices_in_chunk_confirmation_on_node_without_location_indices(self):
        create("table", "//tmp/t")

        self.write_and_check()

        set("//sys/@config/chunk_manager/data_node_tracker/check_location_convergence_by_index_and_uuid_on_confirmation", False)
        set("//sys/@config/chunk_manager/data_node_tracker/use_location_indexes_to_search_location_on_confirmation", False)
        set("//sys/@config/chunk_manager/data_node_tracker/use_location_indexes_in_sequoia_chunk_confirmation", False)
        set("//sys/@config/chunk_manager/data_node_tracker/enable_location_indexes_in_data_node_heartbeats", False)
        with Restarter(self.Env, NODES_SERVICE):
            pass
        set("//sys/@config/chunk_manager/data_node_tracker/enable_location_indexes_in_data_node_heartbeats", True)

        supressed_messages = [
            "Chunk confirmation request does not have location index",
            "Failed to find location via index, but succeeded to find via uuid",
            "UUID and index for the same location points to different locations",
        ]
        set("//sys/@config/cell_master/logging/suppressed_messages", supressed_messages)
        # Masters alert, but handle confirmation requests.
        self.write_and_check()
        set("//sys/@config/cell_master/logging/suppressed_messages", [])


class TestAsyncTrashLoad(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1

    MEDIUM_NAME = "test_async_trash_load"

    MEDIUM_CONFIG = {
        MEDIUM_NAME: {},
    }

    PATCHED_NODE_CONFIGS = []

    @classmethod
    def setup_class(cls):
        super().setup_class()

        disk_space_limit = get_account_disk_space_limit("tmp", "default")
        set_account_disk_space_limit("tmp", disk_space_limit, medium=cls.MEDIUM_NAME)

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        cls.PATCHED_NODE_CONFIGS.append(config)

        for store_location in config["data_node"]["store_locations"]:
            store_location["trash_check_period"] = 10000

    @authors("vvshlyaga")
    def test_async_trash_load(self):
        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 1

        node = nodes[0]

        def get_sensor(sensor_name):
            return profiler_factory().at_node(node).gauge(name=sensor_name).get()

        def check_sensor_is_not_zero(sensor_name):
            sensor = get_sensor(sensor_name)
            return sensor is not None and sensor != 0

        create("table", "//tmp/t_trash", attributes={
            "schema": [{"name": "k", "type": "int64", "sort_order": "ascending"}],
            "replication_factor": 1,
            "primary_medium": self.MEDIUM_NAME
        })

        rows = [{"k": i} for i in range(10)]
        write_table("//tmp/t_trash", rows)

        remove("//tmp/t_trash")

        wait(lambda: check_sensor_is_not_zero('location/trash_space'))
        wait(lambda: check_sensor_is_not_zero('location/trash_chunk_count'))

        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "enable_trash_scanning_barrier": True
                }
            }
        })

        with Restarter(self.Env, NODES_SERVICE):
            for node_config in self.PATCHED_NODE_CONFIGS:
                node_config["data_node"]["enable_trash_scanning_barrier"] = True
            self.Env.rewrite_node_configs()

        time.sleep(10)

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")

        def check_sensor_is_zero(sensor_name):
            sensor = get_sensor(sensor_name)
            return sensor is not None and sensor == 0

        wait(lambda: check_sensor_is_zero('location/trash_space'))
        wait(lambda: check_sensor_is_zero('location/trash_chunk_count'))

        trash_space = get_sensor('location/trash_space')
        trash_chunk_count = get_sensor('location/trash_chunk_count')

        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "enable_trash_scanning_barrier": False
                }
            }
        })

        def wait_sensor_change(sensor_name, prev_value):
            sensor = get_sensor(sensor_name)
            return sensor is not None and sensor != prev_value

        wait(lambda: wait_sensor_change('location/trash_space', trash_space))
        wait(lambda: wait_sensor_change('location/trash_chunk_count', trash_chunk_count))


class CacheLocationOverflowBase(PortoVolumeMixin, YTEnvSetup):
    USE_PORTO = True
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1
    NUM_CONTROLLER_AGENTS = 1

    PORTO_VOLUME_SIZE = 10 * 1024 * 1024

    _EXPECTED_ERROR = None

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "enable_allocation_abort_on_zero_user_slots": False,
        },
    }

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        super().modify_node_config(config, cluster_index)
        config["data_node"]["cache_locations"][0]["path"] = cls.porto_volume_path

    def teardown_method(self, method):
        chunk_cache = self.Env.configs["node"][0]["data_node"]["cache_locations"][0]["path"]
        if os.path.exists(f"{chunk_cache}/disabled"):
            os.remove(f"{chunk_cache}/disabled")
        with Restarter(self.Env, NODES_SERVICE):
            pass
        super().teardown_method(method)

    @authors("dann239")
    @pytest.mark.parametrize("multi_chunk", [False, True])
    @pytest.mark.parametrize(
        "enable_tracker, disable_on_out_of_disk_space",
        [(False, False), (False, True), (True, True)],
    )
    def test_cache_location_overflow(
        self,
        multi_chunk,
        enable_tracker,
        disable_on_out_of_disk_space,
    ):
        update_nodes_dynamic_config(
            {
                "enable_pending_downloads_tracker": enable_tracker,
                "test_disable_on_out_of_disk_space": disable_on_out_of_disk_space,
                "enforce_cache_quota": False,
            },
            path="exec_node/chunk_cache",
        )

        artifact_size = self.PORTO_VOLUME_SIZE + 2 * 1024 * 1024

        create("file", "//tmp/big_file")
        write_file(
            "//tmp/big_file",
            b"x" * artifact_size,
            file_writer={
                "upload_replication_factor": 1,
                "desired_chunk_size":
                    self.PORTO_VOLUME_SIZE // 4
                    if multi_chunk
                    else artifact_size * 2
            },
        )

        node = ls("//sys/cluster_nodes")[0]

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@resource_limits/user_slots") == 1)
        assert not os.path.exists(f"{self.porto_volume_path}/disabled")

        controller_agent_address = ls("//sys/controller_agents/instances")[0]
        from_barrier = write_log_barrier(controller_agent_address)

        op = run_test_vanilla(
            command="true",
            spec={"max_failed_job_count": 1},
            task_patch={"file_paths": ["//tmp/big_file"]},
            track=False,
        )

        if disable_on_out_of_disk_space and not enable_tracker:
            wait(lambda: get(f"//sys/cluster_nodes/{node}/@resource_limits/user_slots") == 0)
            wait(lambda: os.path.exists(f"{self.porto_volume_path}/disabled"))
            assert op.get_job_count("aborted") == 1
            to_barrier = write_log_barrier(controller_agent_address)
            op.abort()
        else:
            wait(lambda: op.get_job_count("aborted") >= 2)
            to_barrier = write_log_barrier(controller_agent_address)
            op.abort()

            assert get(f"//sys/cluster_nodes/{node}/@resource_limits/user_slots") == 1
            assert not os.path.exists(f"{self.porto_volume_path}/disabled")

        def check_no_temp_files():
            leftover_temp_files = [
                os.path.join(root, name)
                for root, _, files in os.walk(self.porto_volume_path)
                for name in files
                if name.endswith("~")
            ]
            assert len(leftover_temp_files) == 0, leftover_temp_files

        wait_no_assert(check_no_temp_files)

        def read_abort_entries():
            return read_structured_log(
                self.path_to_run + "/logs/controller-agent-0.json.log",
                from_barrier=from_barrier,
                to_barrier=to_barrier,
                row_filter=lambda e: (
                    e.get("event_type") == "job_aborted" and
                    e.get("operation_id") == op.id and
                    "Job aborted by" not in e["error"]["message"]
                ),
            )

        wait(lambda: len(read_abort_entries()) > 0)
        expected_error = (
            "Cannot find a suitable location for artifact chunk"
            if enable_tracker
            else self._EXPECTED_ERROR
        )
        for entry in read_abort_entries():
            error = str(entry["error"])
            assert "big_file" in error, entry
            assert expected_error in error, entry


class TestCacheLocationOverflow(CacheLocationOverflowBase):
    PORTO_VOLUME_BACKEND = "tmpfs"
    _EXPECTED_ERROR = "No space left on device"


class TestCacheLocationQuotaOverflow(CacheLocationOverflowBase):
    PORTO_VOLUME_BACKEND = "native"
    _EXPECTED_ERROR = "Disk quota exceeded"


class TestSlotLocationOverflow(PortoVolumeMixin, YTEnvSetup):
    USE_PORTO = True
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1
    NUM_CONTROLLER_AGENTS = 1

    PORTO_VOLUME_BACKEND = "tmpfs"
    PORTO_VOLUME_SIZE = 1024 * 1024 * 1024
    PORTO_VOLUME_INODE_LIMIT = 1024

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "enable_allocation_abort_on_zero_user_slots": False,
        },
    }

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        super().modify_node_config(config, cluster_index)
        cls.slot_location_path = f"{cls.porto_volume_path}/location"
        config["exec_node"]["slot_manager"]["locations"][0]["path"] = cls.slot_location_path

    def setup_method(self, method):
        super().setup_method(method)
        self.node_address = ls("//sys/cluster_nodes")[0]
        self.controller_agent_address = ls("//sys/controller_agents/instances")[0]

    def teardown_method(self, method):
        shutil.rmtree(f"{self.porto_volume_path}/filler", ignore_errors=True)
        with self._restart_node():
            pass
        super().teardown_method(method)

    @contextlib.contextmanager
    def _restart_node(self):
        with Restarter(self.Env, NODES_SERVICE):
            wait(lambda: not exists(
                f"//sys/controller_agents/instances/{self.controller_agent_address}"
                f"/orchid/controller_agent/job_tracker/nodes/{self.node_address}"
            ))
            yield

    def _fill_inodes(self):
        filler_dir = f"{self.porto_volume_path}/filler"
        os.makedirs(filler_dir, exist_ok=True)
        for i in range(self.PORTO_VOLUME_INODE_LIMIT):
            try:
                with open(f"{filler_dir}/{i}", "wb"):
                    pass
            except OSError:
                break
        assert os.statvfs(self.porto_volume_path).f_favail == 0

    def _slot_location_alert(self):
        for alert in get(f"//sys/cluster_nodes/{self.node_address}/@alerts"):
            if alert["code"] == yt_error_codes.SlotLocationDisabled:
                return alert
        return None

    def _get_slot_location(self):
        return get(f"//sys/cluster_nodes/{self.node_address}/orchid/exec_node/slot_manager/locations")[self.slot_location_path]

    def _get_enospc_count(self):
        return profiler_factory().at_node(self.node_address).get(
            "exec_node/slot_locations/enospc_events",
            default=0,
        )

    def _read_job_abort_entries(self, operation_id, from_barrier, to_barrier):
        return read_structured_log(
            self.path_to_run + "/logs/controller-agent-0.json.log",
            from_barrier=from_barrier,
            to_barrier=to_barrier,
            row_filter=lambda entry: (
                entry.get("event_type") == "job_aborted" and
                entry.get("operation_id") == operation_id
            ),
        )

    @authors("dann239")
    @pytest.mark.parametrize("slot_root_exists", [True, False])
    def test_disk_full_does_not_disable_location(self, slot_root_exists):
        assert self._slot_location_alert() is None

        slot_path = f"{self.slot_location_path}/0"

        with self._restart_node():
            shutil.rmtree(slot_path, ignore_errors=True)
            if slot_root_exists:
                os.makedirs(slot_path)
            self._fill_inodes()

        wait(lambda: get(f"//sys/cluster_nodes/{self.node_address}/@state") == "online")
        assert self._slot_location_alert() is None
        wait(lambda: get(f"//sys/cluster_nodes/{self.node_address}/@resource_limits/user_slots") == 1)

        initial_enospc_count = self._get_enospc_count()

        from_barrier = write_log_barrier(self.controller_agent_address)
        op = run_test_vanilla(
            command="true",
            spec={"max_failed_job_count": 1, "fail_on_job_restart": True},
            track=False,
        )
        op.wait_for_state("failed")
        assert op.get_job_count("aborted") == 1
        wait(lambda: self._get_enospc_count() == initial_enospc_count + 1)
        to_barrier = write_log_barrier(self.controller_agent_address)

        def check_abort_entries():
            abort_entries = self._read_job_abort_entries(op.id, from_barrier, to_barrier)
            assert len(abort_entries) > 0
            for entry in abort_entries:
                assert YtError.from_dict(entry["error"]).contains_code(yt_error_codes.NotEnoughDiskSpace), entry
                assert "No space left on device" in str(entry), entry
                assert "Failed to build slot root directory" in str(entry), entry
                assert "Failed to change owner for directory" not in str(entry), entry

        wait_no_assert(check_abort_entries)

        assert self._get_slot_location()["enabled"]
        assert self._slot_location_alert() is None
        assert get(f"//sys/cluster_nodes/{self.node_address}/@resource_limits/user_slots") == 1

    @authors("dann239")
    def test_non_disk_error_disables_location(self):
        assert self._slot_location_alert() is None

        slot_path = f"{self.slot_location_path}/0"
        shutil.rmtree(slot_path, ignore_errors=True)
        # Block directory creation with a regular file to disable the location on a non-ENOSPC error.
        with open(slot_path, "wb"):
            pass

        try:
            from_barrier = write_log_barrier(self.controller_agent_address)
            op = run_test_vanilla(
                command="true",
                spec={"max_failed_job_count": 1, "fail_on_job_restart": True},
                track=False,
            )
            op.wait_for_state("failed")
            assert op.get_job_count("aborted") == 1
            to_barrier = write_log_barrier(self.controller_agent_address)

            wait(lambda: self._slot_location_alert() is not None)
            assert not self._get_slot_location()["enabled"]
            wait(lambda: get(f"//sys/cluster_nodes/{self.node_address}/@resource_limits/user_slots") == 0)

            def check_abort_entries():
                abort_entries = self._read_job_abort_entries(op.id, from_barrier, to_barrier)
                assert len(abort_entries) > 0
                for entry in abort_entries:
                    assert YtError.from_dict(entry["error"]).contains_code(yt_error_codes.SlotLocationDisabled), entry
                    assert "already exists and is not a directory" in str(entry), entry

            wait_no_assert(check_abort_entries)

            # Wait for the abort to be profiled before checking the ENOSPC counter.
            node_profiler = profiler_factory().at_node(self.node_address)
            wait(lambda: node_profiler.get(
                "job_controller/job_final_state",
                tags={"origin": "scheduler", "state": "aborted"},
            ) == 1)
            assert self._get_enospc_count() == 0
        finally:
            os.remove(slot_path)

    @authors("dann239")
    def test_config_enospc_does_not_disable_location(self):
        run_test_vanilla(command="true", spec={"max_failed_job_count": 1}, track=True)

        config_path = f"{self.slot_location_path}/0/config.yson"
        os.remove(config_path)
        # Fail further config writes with ENOSPC.
        os.symlink("/dev/full", config_path)
        try:
            initial_enospc_count = self._get_enospc_count()
            from_barrier = write_log_barrier(self.controller_agent_address)
            op = run_test_vanilla(
                command="true",
                spec={"max_failed_job_count": 1, "fail_on_job_restart": True},
                track=False,
            )
            op.wait_for_state("failed")
            assert op.get_job_count("aborted") == 1
            wait(lambda: self._get_enospc_count() == initial_enospc_count + 1)
            to_barrier = write_log_barrier(self.controller_agent_address)

            def check_abort_entries():
                abort_entries = self._read_job_abort_entries(op.id, from_barrier, to_barrier)
                assert len(abort_entries) > 0
                for entry in abort_entries:
                    error = YtError.from_dict(entry["error"])
                    assert error.contains_code(yt_error_codes.NotEnoughDiskSpace), entry
                    assert not error.contains_code(yt_error_codes.SlotLocationDisabled), entry
                    assert "Failed to write job proxy config" in str(entry), entry
                    assert "No space left on device" in str(entry), entry

            wait_no_assert(check_abort_entries)
            assert self._get_slot_location()["enabled"]
            assert self._slot_location_alert() is None
            assert get(f"//sys/cluster_nodes/{self.node_address}/@resource_limits/user_slots") == 1
        finally:
            os.remove(config_path)

    @authors("dann239")
    def test_init_enospc_disables_location(self):
        with self._restart_node():
            shutil.rmtree(self.slot_location_path)
            self._fill_inodes()

        wait(lambda: not self._get_slot_location()["enabled"])
        wait(lambda: self._slot_location_alert() is not None)
        wait(lambda: get(f"//sys/cluster_nodes/{self.node_address}/@resource_limits/user_slots") == 0)
        wait(lambda: self._get_enospc_count() == 1)
        error = self._get_slot_location()["disable_error"]
        assert "Failed to initialize slot location" in str(error), error
        assert "No space left on device" in str(error), error
        assert not os.path.exists(self.slot_location_path)


class TestPendingDownloadsTracker(PortoVolumeMixin, YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1

    PORTO_VOLUME_BACKEND = "tmpfs"
    PORTO_VOLUME_SIZE = 10 * 1024**2
    _ARTIFACT_SIZE = 6 * 1024**2

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "chunk_cache": {
                    "enable_pending_downloads_tracker": True,
                    "enforce_cache_quota": True,
                },
            },
        },
    }

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        super().modify_node_config(config, cluster_index)
        location = config["data_node"]["cache_locations"][0]
        location["path"] = cls.porto_volume_path
        location["quota"] = 64 * 1024**2

    @authors("dann239")
    def test_no_overcommit(self):
        update_controller_agent_config(
            "max_job_aborts_until_operation_failure/artifact_download_failed",
            1,
        )

        # Keep the first download pending while the node considers the second.
        update_nodes_dynamic_config({"limit": 0}, path="data_node/cache_location/in_throttler")

        paths = ["//tmp/first", "//tmp/second"]
        for path in paths:
            create("file", path, attributes={"replication_factor": 1})
            write_file(path, b"x" * self._ARTIFACT_SIZE)

        with raises_yt_error("Cannot find a suitable location for artifact chunk"):
            run_test_vanilla("true", task_patch={"file_paths": paths}, track=True)

    @authors("dann239")
    def test_reclaim(self):
        # Both files fit under the cache quota, but only one fits on disk.
        data = b"x" * self._ARTIFACT_SIZE
        for path in ("//tmp/first", "//tmp/second"):
            create("file", path, attributes={"replication_factor": 1, "compression_codec": "none"})
            write_file(path, data)
            run_test_vanilla(
                "true",
                task_patch={"file_paths": [path]},
                spec={"fail_on_job_restart": True},
                track=True,
            )
