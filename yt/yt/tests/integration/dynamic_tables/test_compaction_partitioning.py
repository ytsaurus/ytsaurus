from .test_sorted_dynamic_tables import TestSortedDynamicTablesBase

from yt_commands import (
    authors, create_tablet_cell_bundle, ls, wait, create, get, set, insert_rows, delete_rows, select_rows, lookup_rows,
    alter_table, write_table, unmount_table,
    remount_table, get_tablet_leader_address, sync_create_cells, sync_mount_table, sync_unmount_table,
    sync_reshard_table, sync_flush_table, build_snapshot, sorted_dicts, sync_compact_table,
    sync_freeze_table, sync_unfreeze_table, get_singular_chunk_id, generate_uuid,
    set_node_banned, disable_write_sessions_on_node, update_nodes_dynamic_config)

from yt.common import YtError

from yt_type_helpers import make_schema

from yt_helpers import profiler_factory

import yt.yson as yson

import pytest

import builtins

import collections

from time import sleep, time

################################################################################


class TestCompactionPartitioning(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 4
    DELTA_DYNAMIC_MASTER_CONFIG = {
        "tablet_manager": {
            "mount_config_template_patch": {
                "compaction_hints": {
                    "min_compaction_data_size": 0,
                },
            },
        },
    }

    def _update_compaction_hint_fetcher_config(self, name, period, limit=300, retry_backoff=None):
        fetcher_config = {
            "periodic_executor": {
                "period": period,
            },
            "request_throttler": {
                "limit": limit,
            },
        }
        if retry_backoff is not None:
            fetcher_config["retry_backoff"] = retry_backoff

        update_nodes_dynamic_config({
            "tablet_node": {
                "store_compactor": {
                    "compaction_hint_fetchers": {
                        name: fetcher_config,
                    },
                },
            },
        })

    @authors("ifsmirnov")
    def test_partition_balancer_chunk_view(self):
        [cell_id] = sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        set("//tmp/t/@chunk_writer", {"block_size": 64})
        set("//tmp/t/@compression_codec", "none")
        set("//tmp/t/@tablet_balancer_config/enable_auto_reshard", False)
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        set("//tmp/t/@max_partition_data_size", 640)
        set("//tmp/t/@desired_partition_data_size", 512)
        set("//tmp/t/@min_partition_data_size", 256)
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": str(i)} for i in range(40)])
        sync_unmount_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [1], [38]])
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/1/tablet_id")
        address = get_tablet_leader_address(tablet_id)
        orchid = self._find_tablet_orchid(address, tablet_id)
        assert len(orchid["partitions"]) == 1

        build_snapshot(cell_id=cell_id)

        peer = get("//sys/tablet_cells/{}/@peers/0/address".format(cell_id))
        set_node_banned(peer, True)
        wait(lambda: get("//sys/tablet_cells/{}/@health".format(cell_id)) == "good")

        set("//tmp/t/@enable_compaction_and_partitioning", True)
        remount_table("//tmp/t")
        address = get_tablet_leader_address(tablet_id)
        wait(lambda: len(self._find_tablet_orchid(address, tablet_id)["partitions"]) > 1)

    @authors("savrus")
    def test_partition_balancer(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        set("//tmp/t/@max_partition_data_size", 640)
        set("//tmp/t/@desired_partition_data_size", 512)
        set("//tmp/t/@min_partition_data_size", 256)
        set("//tmp/t/@compression_codec", "none")
        set("//tmp/t/@chunk_writer", {"block_size": 64})
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)
        orchid = self._find_tablet_orchid(address, tablet_id)
        assert len(orchid["partitions"]) == 1

        insert_rows("//tmp/t", [{"key": i, "value": str(i)} for i in range(32)])
        sync_flush_table("//tmp/t")
        wait(lambda: len(self._find_tablet_orchid(address, tablet_id)["partitions"]) > 1)

    @authors("ifsmirnov")
    def test_partitioning_with_alter(self):
        # Creating two chunks with @eden=%false:
        # - [1]
        # - [1;1]
        # Two partitions should be created upon mount.
        sync_create_cells(1)
        schema = [
            {"name": "k1", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "int64"},
        ]
        self._create_simple_table("//tmp/t", schema=schema)
        set("//tmp/t/@min_partition_data_size", 1)

        # Create [1] chunk.
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"k1": 1}])
        sync_unmount_table("//tmp/t")
        set("//tmp/t/@forced_compaction_revision", 1)
        chunk_id = get_singular_chunk_id("//tmp/t")
        sync_mount_table("//tmp/t")
        wait(lambda: get_singular_chunk_id("//tmp/t") != chunk_id)
        assert not get("#{}/@eden".format(get_singular_chunk_id("//tmp/t")))

        # Create [1;1] chunk.
        sync_unmount_table("//tmp/t")
        schema = schema[:1] + [{"name": "k2", "type": "int64", "sort_order": "ascending"}] + schema[1:]
        alter_table("//tmp/t", schema=schema)
        sync_reshard_table("//tmp/t", [[], [1, 1]])
        sync_mount_table("//tmp/t", first_tablet_index=1, last_tablet_index=1)
        insert_rows("//tmp/t", [{"k1": 1, "k2": 1}])
        sync_unmount_table("//tmp/t")
        set("//tmp/t/@forced_compaction_revision", 1)
        chunk_id = get("//tmp/t/@chunk_ids/1")
        sync_mount_table("//tmp/t", first_tablet_index=1, last_tablet_index=1)
        wait(lambda: get("//tmp/t/@chunk_ids/1") != chunk_id)
        assert not get("#{}/@eden".format(get("//tmp/t/@chunk_ids/1")))

        sync_unmount_table("//tmp/t")
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        sync_reshard_table("//tmp/t", [[]])
        sync_mount_table("//tmp/t")
        wait(lambda: get("//tmp/t/@tablet_statistics/partition_count") > 0)
        assert get("//tmp/t/@tablet_statistics/partition_count") == 2

        expected = [
            {"k1": 1, "k2": yson.YsonEntity(), "value": yson.YsonEntity()},
            {"k1": 1, "k2": 1, "value": yson.YsonEntity()},
        ]

        assert list(lookup_rows("//tmp/t", [{"k1": 1}, {"k1": 1, "k2": 1}])) == expected
        assert list(select_rows("* from [//tmp/t] order by k1,k2 limit 100")) == expected

    @authors("akozhikhov")
    def test_overlapping_store_count(self):
        # Create 3 chunks [{2}, {3}], [{4}, {5}] and [{6}, {7}].
        # Then create two chunks in eden [{3}, {4}] and [{5}, {6}], which don't overlap.
        sync_create_cells(1)
        self._create_simple_table("//tmp/t", attributes={"enable_lsm_verbose_logging": True})

        sync_mount_table("//tmp/t")

        def _check(stores, overlaps):
            sync_mount_table("//tmp/t")
            tablet_id = get("//tmp/t/@tablets/0/tablet_id")
            address = get_tablet_leader_address(tablet_id)
            wait(lambda: stores == len(self._find_tablet_orchid(address, tablet_id)["eden"]["stores"]))
            wait(lambda: overlaps == get("//tmp/t/@tablet_statistics/overlapping_store_count"))
            sync_unmount_table("//tmp/t")

        _check(stores=1, overlaps=1)

        self._create_partitions(partition_count=3)

        _check(stores=1, overlaps=2)

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": i} for i in range(3, 5)])
        sync_flush_table("//tmp/t")

        _check(stores=2, overlaps=3)

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": i} for i in range(5, 7)])
        sync_flush_table("//tmp/t")

        _check(stores=3, overlaps=3)

    @authors("ifsmirnov")
    def test_unmount_with_zero_max_concurrent_flushes(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")

        limit_path = "tablet_node/store_flusher/max_concurrent_flushes"
        update_nodes_dynamic_config(0, path=limit_path)
        insert_rows("//tmp/t", [{"key": 1, "value": "a"}])
        unmount_table("//tmp/t")

        sleep(5)
        assert get("//tmp/t/@tablets/0/state") == "unmounting"

        update_nodes_dynamic_config(1, path=limit_path)
        wait(lambda: get("//tmp/t/@tablet_state") == "unmounted")

    @authors("babenko")
    def test_store_rotation(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")

        set("//tmp/t/@max_dynamic_store_row_count", 10)
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)

        rows = [{"key": i, "value": str(i)} for i in range(10)]
        insert_rows("//tmp/t", rows)

        def check():
            tablet_data = self._find_tablet_orchid(address, tablet_id)
            return (
                len(tablet_data["eden"]["stores"]) == 1
                and len(tablet_data["partitions"]) == 1
                and len(tablet_data["partitions"][0]["stores"]) == 1
            )

        wait(lambda: check())

    @pytest.mark.flaky(max_runs=5)
    @authors("ifsmirnov")
    @pytest.mark.parametrize("sorted", [True, False])
    def test_periodic_rotation(self, sorted):
        sync_create_cells(1)
        if sorted:
            self._create_simple_table("//tmp/t")
        else:
            self._create_simple_table("//tmp/t", schema=[{"name": "key", "type": "int64"}])

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")

        def _get_last_rotated():
            return get(f"//sys/tablets/{tablet_id}/orchid/last_periodic_rotation_time")

        set("//tmp/t/@dynamic_store_auto_flush_period", 7000)
        set("//tmp/t/@dynamic_store_flush_period_splay", 0)
        set("//tmp/t/@enable_dynamic_store_read", False)
        sync_mount_table("//tmp/t")

        # Rotation attempts are recorded even in case of empty dynamic store.
        last_rotated = _get_last_rotated()
        wait(lambda: _get_last_rotated() != last_rotated)

        rows = [{"key": i} for i in range(10)]
        insert_rows("//tmp/t", rows)

        sleep(2)
        assert get("//tmp/t/@chunk_count") == 0

        wait(lambda: get("//tmp/t/@chunk_count") == 1)

    @authors("akozhikhov")
    def test_small_chunks_partition_scenario(self):
        # Create three chunks and check number of partitions.
        sync_create_cells(1)
        schema = make_schema(
            [
                {"name": "k1", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            unique_keys=True,
        )
        create("table", "//tmp/t", attributes={"schema": schema})

        for key in range(3):
            write_table("<append=%true>//tmp/t", [{"k1": key}])

        alter_table("//tmp/t", dynamic=True)

        def _check(expected_partitions):
            sync_mount_table("//tmp/t")
            wait(lambda: get("//tmp/t/@tablet_statistics/partition_count") > 0)
            assert get("//tmp/t/@tablet_statistics/partition_count") == expected_partitions
            sync_unmount_table("//tmp/t")

        set("//tmp/t/@enable_compaction_and_partitioning", False)
        _check(expected_partitions=1)
        set("//tmp/t/@min_partition_data_size", 1)
        _check(expected_partitions=3)

    @authors("dave11ar")
    def test_partition_old_eden_store_by_timestamp(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        self._create_partitions(partition_count=3)

        set("//tmp/t/@mount_config/testing", {"opaque_stores_in_orchid": False})
        set("//tmp/t/@mount_config/max_old_eden_chunk_partitioning_lag", 0)
        set("//tmp/t/@mount_config/always_flush_to_eden", True)
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)

        def _get_store_counts():
            orchid = get(f"//sys/tablets/{tablet_id}/orchid")
            persistent_eden_store_count = sum(
                store["store_state"] == "persistent"
                for store in orchid["eden"]["stores"].values()
            )
            partition_store_count = sum(
                len(partition["stores"])
                for partition in orchid["partitions"]
            )
            return persistent_eden_store_count, partition_store_count

        chunk_ids = builtins.set(get("//tmp/t/@chunk_ids"))
        insert_rows("//tmp/t", [{"key": 0}, {"key": 7}])
        sync_flush_table("//tmp/t")

        old_eden_store_ids = builtins.set(get("//tmp/t/@chunk_ids")) - chunk_ids
        assert len(old_eden_store_ids) == 1
        old_eden_store_id = old_eden_store_ids.pop()
        assert old_eden_store_id in get(f"//sys/tablets/{tablet_id}/orchid/eden/stores")
        assert _get_store_counts() == (1, 3)

        set("//tmp/t/@mount_config/always_flush_to_eden", False)
        remount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1}])
        sync_flush_table("//tmp/t")

        assert _get_store_counts() == (1, 4)

        set("//tmp/t/@enable_compaction_and_partitioning", True)
        remount_table("//tmp/t")

        wait(lambda: old_eden_store_id not in get(f"//sys/tablets/{tablet_id}/orchid/eden/stores"))

        def _check_partitioning_reason():
            completed_tasks = get(
                f"//sys/cluster_nodes/{address}/orchid/store_compactor/partitioning_tasks/completed_tasks"
            )
            for task in completed_tasks:
                if old_eden_store_id in task["store_ids"]:
                    assert task["reason"] == "old_eden_chunk"
                    return True
            return False

        wait(_check_partitioning_reason)

    @authors("akozhikhov")
    def test_partitioning_with_chunk_views(self):
        # Creating two chunks [{0}, {1}, {2}] and [{2}, {3}] and check whether they become partitioned.
        sync_create_cells(1)
        self._create_simple_table("//tmp/t", enable_lsm_verbose_logging=True)

        self._create_partitions(partition_count=2, do_overlap=True)

        sync_mount_table("//tmp/t")
        wait(lambda: get("//tmp/t/@tablet_statistics/partition_count") > 0)
        assert get("//tmp/t/@tablet_statistics/partition_count") == 2
        sync_unmount_table("//tmp/t")

        assert len(get("//tmp/t/@chunk_ids")) == 2

        expected = [
            {"pivot_key": [], "min_key": [0], "upper_bound_key": [2]},
            {
                "pivot_key": [2],
                "min_key": [2],
                "upper_bound_key": [3, yson.YsonEntity()],
            },
        ]

        sync_mount_table(
            "//tmp/t",
        )
        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)
        orchid = self._find_tablet_orchid(address, tablet_id)
        for partition_idx in range(len(orchid["partitions"])):
            partition = orchid["partitions"][partition_idx]
            assert partition["pivot_key"] == expected[partition_idx]["pivot_key"]
            assert len(partition["stores"]) == 1
            store_values = dict(iter(list(partition["stores"].values())[0].items()))
            assert store_values["min_key"] == expected[partition_idx]["min_key"]
            assert store_values["upper_bound_key"] == expected[partition_idx]["upper_bound_key"]

    @authors("ifsmirnov")
    def test_mount_chunk_view_YT_12532(self):
        sync_create_cells(1)
        schema = make_schema(
            [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            unique_keys=True,
        )
        self._create_simple_table("//tmp/t", dynamic=False, schema=schema)

        # Chunks:     [0 1 2] [3 4 5] [6 7 8]
        # Tablet #1:     [       |       )

        write_table("<append=%true>//tmp/t", [{"key": i} for i in range(0, 3)])
        write_table("<append=%true>//tmp/t", [{"key": i} for i in range(3, 6)])
        write_table("<append=%true>//tmp/t", [{"key": i} for i in range(6, 9)])

        alter_table("//tmp/t", dynamic=True)
        set("//tmp/t/@min_partition_data_size", 1)
        sync_reshard_table("//tmp/t", [[], [1], [4], [7]])
        sync_reshard_table("//tmp/t", [[1]], first_tablet_index=1, last_tablet_index=2)
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/1/tablet_id")
        address = get_tablet_leader_address(tablet_id)
        orchid = self._find_tablet_orchid(address, tablet_id)
        partitions = orchid["partitions"]
        assert len(partitions) == 3
        assert partitions[0]["pivot_key"] == [1]
        assert partitions[1]["pivot_key"] == [3]
        assert partitions[2]["pivot_key"] == [6]

    @authors("ifsmirnov")
    def test_expired_partition(self):
        cell_id = sync_create_cells(1)[0]

        schema = make_schema(
            [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            unique_keys=True,
        )
        self._create_simple_table(
            "//tmp/t",
            schema=schema,
            dynamic=False,
            min_data_ttl=15000,
            max_data_ttl=15000,
            min_data_versions=0,
            max_data_versions=1,
            # NB: Compressed size of each chunk is 38.
            min_partition_data_size=60,
            desired_partition_data_size=75,
            max_partition_data_size=90,
            min_compaction_store_count=10,
            max_compaction_store_count=10,
        )

        start_time = time()

        def _sleep_until(instant):
            now = time()
            if now - start_time < instant:
                sleep(instant - (now - start_time))

        rows = [{"key": i, "value": str(i)} for i in range(6)]

        # Expire at 15.
        write_table("<append=%true>//tmp/t", [rows[0]])
        write_table("<append=%true>//tmp/t", [rows[1]])
        _sleep_until(5)
        # Expire at 20.
        write_table("<append=%true>//tmp/t", [rows[2]])
        write_table("<append=%true>//tmp/t", [rows[3]])
        _sleep_until(10)
        # Expire at 25.
        write_table("<append=%true>//tmp/t", [rows[4]])
        write_table("<append=%true>//tmp/t", [rows[5]])

        alter_table("//tmp/t", dynamic=True)
        sync_mount_table("//tmp/t")
        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)

        def _get_partitions():
            return get(
                "//sys/cluster_nodes/{}/orchid/tablet_cells/{}/tablets/{}/partitions".format(
                    address, cell_id, tablet_id
                )
            )

        expected_partitions = [[2, 2, 2], [2, 2], [2], []]
        expected_values = [rows, rows[2:], rows[4:], []]

        def _check(expected, actual):
            while expected and expected[0] != actual:
                expected.pop(0)
            if not expected:
                assert False

        for deadline in (0, 18, 23):
            _sleep_until(deadline)
            # We may encounter an empty partition if its chunks were dropped
            # but the partition itself has not yet been split.
            _check(
                expected_partitions,
                [len(x["stores"]) for x in _get_partitions() if x["stores"]],
            )
            _check(expected_values, sorted_dicts(list(select_rows("* from [//tmp/t]"))))

    @authors("ifsmirnov")
    def test_eden_store_ids_forced_unmount(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        set("//tmp/t/@min_partition_data_size", 1)
        set("//tmp/t/@desired_partition_data_size", 2)
        set("//tmp/t/@min_partitioning_store_count", 100)
        set("//tmp/t/@max_partitioning_store_count", 200)
        sync_reshard_table("//tmp/t", [[], [2], [4], [6]])
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": i} for i in (1, 2, 4, 6)])
        sync_compact_table("//tmp/t")
        sync_unmount_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[]])
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        assert len(get(f"//sys/tablets/{tablet_id}/orchid/partitions")) == 4
        assert len(get(f"//sys/tablets/{tablet_id}/orchid/eden/stores")) == 1

        for i in range(3):
            insert_rows("//tmp/t", [{"key": i} for i in (0, 3, 5, 7)])
            sync_freeze_table("//tmp/t")
            sync_unfreeze_table("//tmp/t")

        # Wait until three stores in Eden compact to one and lose |eden| flag in meta.
        wait(lambda: len(get(f"//sys/tablets/{tablet_id}/orchid/eden/stores")) == 2)
        assert len(get(f"//sys/tablets/{tablet_id}/orchid/partitions")) == 4

        sync_unmount_table("//tmp/t", force=True)
        sync_mount_table("//tmp/t")
        assert len(get(f"//sys/tablets/{tablet_id}/orchid/partitions")) == 4
        assert len(get(f"//sys/tablets/{tablet_id}/orchid/eden/stores")) == 2

    @authors("ifsmirnov")
    def test_compaction_cancelled(self):
        cell_id = sync_create_cells(1)[0]
        cell_node = get(f"#{cell_id}/@peers/0/address")
        disable_write_sessions_on_node(cell_node, "test compaction cancelation")

        self._create_simple_table("//tmp/t", replication_factor=1)
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1}])
        sync_flush_table("//tmp/t")

        profiler = profiler_factory().at_node(cell_node)

        def _get_running_compaction_count():
            return profiler.get("tablet_node/store_compactor/running_compactions")

        chunk_id = get_singular_chunk_id("//tmp/t")
        chunk_node = get(f"#{chunk_id}/@stored_replicas/0")
        set_node_banned(chunk_node, True)

        assert _get_running_compaction_count() == 0.0
        set("//tmp/t/@auto_compaction_period", 1)
        remount_table("//tmp/t")

        wait(lambda: _get_running_compaction_count() == 1.0)
        sleep(1)
        assert get_singular_chunk_id("//tmp/t") == chunk_id

        sync_unmount_table("//tmp/t")
        wait(lambda: _get_running_compaction_count() == 0.0)
        assert get_singular_chunk_id("//tmp/t") == chunk_id

    @authors("zvank")
    def test_delay_between_split_and_merge(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        # Such numbers are chosen that greater chunk is less than max partition data size,
        # but both chunks combined are greater.
        set("//tmp/t/@max_partition_data_size", 74000)
        set("//tmp/t/@desired_partition_data_size", 63000)
        set("//tmp/t/@min_partition_data_size", 6400)
        set("//tmp/t/@chunk_writer", {"block_size": 64})
        set("//tmp/t/@compression_codec", "none")
        set("//tmp/t/@dynamic_store_auto_flush_period", yson.YsonEntity())
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)
        orchid = self._find_tablet_orchid(address, tablet_id)
        assert len(orchid["partitions"]) == 1

        # We want the partition to split right in between these two chunks.
        insert_rows("//tmp/t", [{"key": i, "value": str(i)} for i in range(24)])
        sync_flush_table("//tmp/t")

        # 73124 bytes.
        insert_rows("//tmp/t", [{"key": i, "value": str(i)} for i in range(24, 1000)])
        sync_flush_table("//tmp/t")

        sync_unmount_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [50]])

        initial_chunk_ids = get("//tmp/t/@chunk_ids")
        assert len(initial_chunk_ids) == 3
        set("//tmp/t/@forced_compaction_revision", 1)
        sync_mount_table("//tmp/t", first_tablet_index=0, last_tablet_index=0)

        def check():
            chunk_ids = get("//tmp/t/@chunk_ids")
            intersection = builtins.set(chunk_ids[:-1]) & builtins.set(initial_chunk_ids[:-1])
            return len(intersection) == 0

        wait(check)

    @authors("dave11ar")
    def test_timestamp_digest_too_many_delete_timestamps(self):
        sync_create_cells(1)
        self._create_simple_table(
            "//tmp/t",
            mount_config={
                "backing_store_retention_time": 0,
                "dynamic_store_auto_flush_period": 1000,
                "dynamic_store_flush_period_splay": 0,
                "compaction_hints": {
                    "row_digest": {
                        "enable_aggregates": True,
                    },
                },
                "min_data_ttl": 0,
                "compaction_data_size_base": 16 * 2**20,
                "enable_lsm_verbose_logging": True,
            },
            enable_dynamic_store_read=False,
            compression_codec="none"
        )
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")

        # We use node orchid to prevent situation when update tablet stores was commited only on master as coordinator.
        # Can check only stores in partition, because there are no chunks in eden due to disabled always_flush_to_eden.
        def get_chunk_ids():
            return get(f"//sys/tablets/{tablet_id}/orchid/partitions/0/stores")

        self._update_compaction_hint_fetcher_config("versioned_row_digest", 1)

        # Create a large chunk that will not be compacted with smaller ones and thus will prevent
        # purging delete tombstones by major timestamp.
        insert_rows("//tmp/t", [{"key": 1, "value": "a" * 16 * 2**20}])

        wait(get_chunk_ids)
        large_chunk_id = get_singular_chunk_id("//tmp/t")

        # Insert many delete timestamps and see how chunks are compacted but to no avail.
        start_time = time()
        delete_ts_count = 0
        while time() - start_time < 10:
            delete_rows("//tmp/t", [{"key": 1}])
            delete_ts_count += 1

        lookup_result = lookup_rows("//tmp/t", [{"key": 1}], versioned=True, verbose=False, column_names=[])
        delete_timestamps = lookup_result[0].attributes["delete_timestamps"]

        assert delete_ts_count == len(delete_timestamps)
        assert large_chunk_id in get_chunk_ids()
        assert len(get_chunk_ids()) > 1

        set("//tmp/t/@mount_config/compaction_hints/row_digest", {
            "enable_aggregates": True,
            "max_obsolete_timestamp_ratio": 1,
            "max_timestamps_per_value": 1 << (delete_ts_count // 4).bit_length(),
        })
        remount_table("//tmp/t")

        wait(lambda: large_chunk_id not in get_chunk_ids())

        lookup_result = lookup_rows("//tmp/t", [{"key": 1}], versioned=True, verbose=False, column_names=[])
        if lookup_result:
            delete_timestamps = lookup_result[0].attributes["delete_timestamps"]
            assert len(delete_timestamps) < delete_ts_count

    @authors("navasardianna")
    def test_timestamp_digest_too_many_aggregate_timestamps(self):
        sync_create_cells(1)
        self._create_simple_table(
            "//tmp/t",
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "int64", "aggregate": "sum"},
            ],
            mount_config={
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
                "min_data_ttl": 0,
                "compaction_hints": {
                    "row_digest": {
                        "chunk_writer": {},
                    },
                },
                "enable_lsm_verbose_logging": True,
            },
            compression_codec="none"
        )
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")

        # We use node orchid to prevent situation when update tablet stores was commited only on master as coordinator.
        # Can check only stores in partition, because there are no chunks in eden due to disabled always_flush_to_eden.
        def get_chunk_ids():
            return get(f"//sys/tablets/{tablet_id}/orchid/partitions/0/stores")

        self._update_compaction_hint_fetcher_config("versioned_row_digest", 1)

        insert_rows("//tmp/t", [{"key": 1, "value": 0}])
        sync_flush_table("//tmp/t")

        wait(get_chunk_ids)
        large_chunk_id = get_singular_chunk_id("//tmp/t")

        timestamp_count = 8
        for _ in range(timestamp_count):
            insert_rows("//tmp/t", [{"key": 1, "value": 1}], aggregate=True)

        sync_flush_table("//tmp/t")

        sleep(3)

        assert large_chunk_id in get_chunk_ids()
        assert len(get_chunk_ids()) == 2

        set("//tmp/t/@mount_config/compaction_hints/row_digest", {
            "enable_aggregates": True,
            "max_obsolete_timestamp_ratio": 1,
            "max_timestamps_per_value": 4,
        })
        remount_table("//tmp/t")

        wait(lambda: large_chunk_id not in get_chunk_ids())
        assert len(get_chunk_ids()) == 1

    @authors("ifsmirnov")
    def test_flush_to_eden(self):
        sync_create_cells(1)
        self._create_simple_table(
            "//tmp/t",
            mount_config={
                "always_flush_to_eden": True,
            })
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1}])
        sync_flush_table("//tmp/t")
        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        chunk_id = get_singular_chunk_id("//tmp/t")

        eden_stores = get(f"//sys/tablets/{tablet_id}/orchid/eden/stores")
        partition_stores = get(f"//sys/tablets/{tablet_id}/orchid/partitions/0/stores")
        assert chunk_id in eden_stores
        assert len(partition_stores) == 0

    @authors("ifsmirnov")
    def test_lsm_statistics(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        set("//tmp/t/@max_dynamic_store_row_count", 1)
        set("//tmp/t/@auto_compaction_period", 1)
        set("//tmp/t/@backing_store_retention_time", 0)
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": 1, "value": "1"}])
        wait(lambda: len(get("//tmp/t/@chunk_ids")) == 1)

        tablet_id = get("//tmp/t/@tablets")[0]["tablet_id"]
        wait(lambda: get(f"//sys/tablets/{tablet_id}/orchid/lsm_statistics/pending_compaction_store_count/periodic") == 1)

    @authors("dave11ar")
    @pytest.mark.parametrize("has_ttl_column, row_merger_type, expect_compaction", [
        (False, "new", False),
        (True, "new", True),
        (False, "watermark", True),
    ])
    def test_disable_periodic_compaction_only_if_digests_allowed(self, has_ttl_column, row_merger_type, expect_compaction):
        sync_create_cells(1)

        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]
        row = {"key": 1, "value": "value"}
        if has_ttl_column:
            schema.append({"name": "$ttl", "type": "uint64"})
            row["$ttl"] = 3_600_000

        self._create_simple_table(
            "//tmp/t",
            schema=schema,
            mount_config={
                "disable_periodic_compaction_only_if_digests_allowed": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
                "row_merger_type": row_merger_type,
            })
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [row])
        sync_flush_table("//tmp/t")

        chunk_id = get_singular_chunk_id("//tmp/t")

        set("//tmp/t/@mount_config/auto_compaction_period", 1)
        remount_table("//tmp/t")

        if expect_compaction:
            wait(lambda: get_singular_chunk_id("//tmp/t") != chunk_id)
        else:
            sleep(3)
            assert get_singular_chunk_id("//tmp/t") == chunk_id

    @authors("alexelexa")
    def test_narrow_chunk_view_compaction(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")

        set("//tmp/t/@chunk_writer", {"block_size": 1})
        set("//tmp/t/@tablet_balancer_config/enable_auto_reshard", False)
        set("//tmp/t/@enable_compaction_and_partitioning", False)

        sync_mount_table("//tmp/t")
        rows = [{"key": i, "value": 'a' * 66000} for i in range(10)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        assert len(get("//tmp/t/@chunk_ids")) == 1
        size = get("//tmp/t/@compressed_data_size")

        sync_unmount_table("//tmp/t")

        sync_reshard_table(
            "//tmp/t",
            3,
            enable_slicing=True)

        tablet_ids = [tablet["tablet_id"] for tablet in get("//tmp/t/@tablets")]

        sync_mount_table("//tmp/t")

        def is_chunk_view(store_id):
            type = store_id.split("-")[2][-4:].lstrip("0")
            return type == "7b"

        def check():
            def has_no_compaction_hint(store_orchid):
                chunk_view_too_narrow = store_orchid.get("compaction_hints")["chunk_view_too_narrow"]
                return chunk_view_too_narrow["lsm_compaction_hint"]["reason"] == "none"

            try:
                for tablet_id in tablet_ids:
                    tablet_orchid = self._find_tablet_orchid(get_tablet_leader_address(tablet_id), tablet_id)
                    for partition in tablet_orchid["partitions"]:
                        for store_id, store_orchid in partition["stores"].items():
                            if not is_chunk_view(store_id):
                                continue
                            if has_no_compaction_hint(store_orchid):
                                return False

                    for store_id, store_orchid in tablet_orchid["eden"]["stores"].items():
                        if not is_chunk_view(store_id):
                            continue
                        if has_no_compaction_hint(store_orchid):
                            return False
                return True
            except YtError:
                return False

        wait(check)

        set("//tmp/t/@enable_compaction_and_partitioning", True)
        remount_table("//tmp/t")

        wait(lambda: all(get(f'#{tablet_id}/@statistics/compressed_data_size') < size for tablet_id in tablet_ids))

    @authors("dave11ar")
    def test_timestamp_digest_ttl_cleanup_expected(self):
        sync_create_cells(1)

        self._update_compaction_hint_fetcher_config("versioned_row_digest", 1)

        def check(min_data_versions, max_data_versions, max_obsolete_timestamp_ratio):
            table_path = f"//tmp/t{generate_uuid()}"

            chunk_ids_path = f"{table_path}/@chunk_ids"

            self._create_simple_table(
                table_path,
                mount_config={
                    "min_data_ttl": 1e9,
                    "max_data_ttl": 1e9,
                    "compaction_hints": {
                        "row_digest": {
                            "enable_non_aggregates": True,
                            "max_obsolete_timestamp_ratio": max_obsolete_timestamp_ratio,
                        }
                    }
                },
                compression_codec="none",
                dynamic_store_auto_flush_period=yson.YsonEntity(),
            )

            sync_mount_table(table_path)
            for _ in range(10):
                insert_rows(table_path, [{"key": 1, "value": "v"}])
            sync_flush_table(table_path)

            wait(lambda: get(chunk_ids_path))
            chunk_id = get(chunk_ids_path)[0]

            set(f"{table_path}/@min_data_ttl", 1)
            set(f"{table_path}/@max_data_ttl", 1)
            set(f"{table_path}/@min_data_versions", min_data_versions)
            set(f"{table_path}/@max_data_versions", max_data_versions)

            remount_table(table_path)

            wait(lambda: chunk_id not in get(chunk_ids_path))

        check(1, 1, 0.89)
        check(0, 1, 0.99)
        check(0, 0, 0.99)

    @authors("dave11ar")
    def test_timestamp_digest_min_data_versions_1(self):
        sync_create_cells(1)

        self._update_compaction_hint_fetcher_config("versioned_row_digest", 1)

        self._create_simple_table(
            "//tmp/t",
            mount_config={
                "min_data_ttl": 10000,
                "max_data_ttl": 1e9,
                "compaction_hints": {
                    "row_digest": {
                        "enable_non_aggregates": True,
                        "max_obsolete_timestamp_ratio": 0.3
                    }
                }
            },
            compression_codec="none",
            dynamic_store_auto_flush_period=yson.YsonEntity(),
        )

        sync_mount_table("//tmp/t")
        start_time = time()
        insert_rows("//tmp/t", [{"key": i, "value": "v"} for i in range(20)])
        sleep(5)
        insert_rows("//tmp/t", [{"key": i, "value": "u"} for i in range(20)])
        sync_flush_table("//tmp/t")
        old_chunks = get("//tmp/t/@chunk_ids")
        wait(lambda: (time() - start_time) > 12)
        assert old_chunks == get("//tmp/t/@chunk_ids")
        wait(lambda: old_chunks != get("//tmp/t/@chunk_ids"))

    @authors("dave11ar")
    def test_compaction_hints_after_cell_moved(self):
        cell_id = sync_create_cells(1)[0]
        cell_address = f"//sys/tablet_cells/{cell_id}"

        self._create_simple_table(
            "//tmp/t",
            mount_config={
                "min_data_ttl": 5000,
                "max_data_ttl": 5000,
                "compaction_hints": {
                    "row_digest": {
                        "enable_non_aggregates": True,
                    }
                }
            },
            compression_codec="none"
        )
        sync_mount_table("//tmp/t")

        self._update_compaction_hint_fetcher_config("versioned_row_digest", 1, 0)

        for _ in range(10):
            insert_rows("//tmp/t", [{"key": 1, "value": "v"}])

        sync_flush_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets")[0]["tablet_id"]

        wait(lambda: get("//tmp/t/@chunk_ids"))
        chunk_id = get("//tmp/t/@chunk_ids")[0]

        def check_no_hint():
            store_orchid = self._find_tablet_orchid(
                get_tablet_leader_address(tablet_id),
                tablet_id)["partitions"][0]["stores"][chunk_id]

            row_digest = store_orchid.get("compaction_hints")["versioned_row_digest"]
            return row_digest["lsm_compaction_hint"]["reason"] == "none"

        peer = get(f"{cell_address}/@peers/0/address")
        set_node_banned(peer, True)

        wait(lambda: get(f"{cell_address}/@health") == "good")

        wait(lambda: get("//tmp/t/@chunk_ids"))
        assert chunk_id in get("//tmp/t/@chunk_ids")
        assert check_no_hint()

        self._update_compaction_hint_fetcher_config("versioned_row_digest", 1, 10000)
        wait(lambda: chunk_id not in get("//tmp/t/@chunk_ids"))

    @authors("dave11ar")
    def test_timestamp_digest_with_watermark_row_merger_mode(self):
        sync_create_cells(1)

        self._update_compaction_hint_fetcher_config("versioned_row_digest", 1)

        def _create_table(row_merger_type):
            table_path = f"//tmp/t{generate_uuid()}"

            self._create_simple_table(
                table_path,
                mount_config={
                    "min_data_ttl": 1e9,
                    "max_data_ttl": 1e9,
                    "min_data_versions": 0,
                    "max_data_versions": 0,
                    "row_merger_type": row_merger_type,
                    "compaction_hints": {
                        "row_digest": {
                            "enable_non_aggregates": True,
                            "max_obsolete_timestamp_ratio": 1,
                        }
                    }
                },
                compression_codec="none",
                dynamic_store_auto_flush_period=yson.YsonEntity(),
            )

            sync_mount_table(table_path)
            insert_rows(table_path, [{"key": 1, "value": "v"}])
            sync_flush_table(table_path)

            return table_path

        def _set_ttls(table_path, ttl):
            set(f"{table_path}/@min_data_ttl", ttl)
            set(f"{table_path}/@max_data_ttl", ttl)
            remount_table(table_path)

        def _check_chunk(table_path):
            chunk_id = get(f"{table_path}/@chunk_ids")[0]

            _set_ttls(table_path, 1)

            sleep(2)

            chunk_ids = get(f"{table_path}/@chunk_ids")

            assert len(chunk_ids) == 1
            assert chunk_ids[0] == chunk_id

        def _check_not_watermark(row_merger_type):
            table_path = _create_table(row_merger_type)

            _set_ttls(table_path, 1)

            sleep(2)

            assert len(get(f"{table_path}/@chunk_ids")) == 0

            _set_ttls(table_path, 1e9)
            insert_rows(table_path, [{"key": 1, "value": "v"}])
            sync_flush_table(table_path)

            set(f"{table_path}/@mount_config/row_merger_type", "watermark")
            remount_table(table_path)

            _check_chunk(table_path)

        table_path_watermark = _create_table("watermark")
        _check_chunk(table_path_watermark)

        _check_not_watermark("legacy")
        _check_not_watermark("new")

    @authors("dave11ar")
    def test_timestamp_digest_with_ttl_column(self):
        sync_create_cells(1)

        self._update_compaction_hint_fetcher_config("versioned_row_digest", 1)

        table_path = "//tmp/t"
        chunk_ids_path = f"{table_path}/@chunk_ids"

        self._create_sorted_table(
            table_path,
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "int64"},
                {"name": "$ttl", "type": "uint64"},
            ],
            mount_config={
                "min_data_ttl": 1e9,
                "max_data_ttl": 1e9,
                "compaction_hints": {
                    "row_digest": {
                        "enable_non_aggregates": True,
                    }
                }
            },
            dynamic_store_auto_flush_period=yson.YsonEntity())

        sync_mount_table(table_path)
        for _ in range(10):
            insert_rows(table_path, [{"key": 42, "value": 42, "$ttl": 3600000}])
        sync_flush_table(table_path)

        wait(lambda: get(chunk_ids_path))
        chunk_ids = get(chunk_ids_path)
        assert len(chunk_ids) == 1

        set(f"{table_path}/@min_data_ttl", 1)
        set(f"{table_path}/@max_data_ttl", 1)
        remount_table(table_path)

        sleep(30)

        assert get(chunk_ids_path) == chunk_ids

    @authors("ifsmirnov")
    def test_compaction_does_not_leak_memory(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1}])
        sync_unmount_table("//tmp/t")

        # Run successful compaction.
        chunk_id = get_singular_chunk_id("//tmp/t")
        set("//tmp/t/@forced_compaction_revision", 1)
        sync_mount_table("//tmp/t")
        wait(lambda: get_singular_chunk_id("//tmp/t") != chunk_id)
        sync_unmount_table("//tmp/t")

        # Run unsuccessful compaction.
        set("//tmp/t/@mount_config/testing", {"compaction_failure_probability": 1.0})
        set("//tmp/t/@forced_compaction_revision", 1)
        sync_mount_table("//tmp/t")

        node_address = get("//tmp/t/@tablets/0/cell_leader_address")
        tablet_id = get("//tmp/t/@tablets/0/tablet_id")

        def _has_failed_tasks():
            tasks = get(f"//sys/cluster_nodes/{node_address}/orchid/store_compactor/compaction_tasks/failed_tasks")
            return len(tasks) > 0 and tasks[-1]["tablet_id"] == tablet_id
        wait(_has_failed_tasks)

        sync_unmount_table("//tmp/t")

        def _background_memory_is_zero():
            try:
                usage = get(f"//sys/cluster_nodes/{node_address}/orchid/sensors/yt/cluster_node/memory_usage/used")
            except YtError:
                return False

            for x in usage:
                if x["tags"].get("category") == "tablet_background":
                    return x["value"] == 0.0
            return False
        wait(_background_memory_is_zero)

    @authors("dave11ar")
    def test_global_compaction(self):
        sync_create_cells(1)

        table_count = 3
        tablet_count = 33
        chunk_count = table_count * tablet_count

        threshold = 0.3

        table_paths = builtins.set()
        all_chunk_ids = builtins.set()

        def _create_table():
            table = f"//tmp/t{generate_uuid()}"
            table_paths.add(table)

            self._create_simple_table(table)

            tablet_keys = [[]]
            for tablet in range(1, tablet_count):
                tablet_keys.append([tablet])

            sync_reshard_table(table, tablet_keys)
            sync_mount_table(table)

            insert_rows(table, [{"key": index, "value": str(index)} for index in range(tablet_count)])
            sync_flush_table(table)

            chunk_ids = builtins.set(get(f"{table}/@chunk_ids"))
            all_chunk_ids.update(chunk_ids)

            return table, chunk_ids

        tables = [_create_table() for _ in range(table_count)]

        assert len(all_chunk_ids) == chunk_count

        delay = 5
        post_delay = 5
        start_time = time() + delay
        duration = 30

        start_time_ms = start_time * 1000
        duration_ms = duration * 1000

        set(
            "//sys/@config/tablet_manager/table_config_experiments/global_compaction",
            {
                "auto_apply": True,
                "patch": {
                    "mount_config_patch": {
                        "global_compaction": {
                            "start_time": start_time_ms,
                            "duration": duration_ms,
                        }
                    }
                },
                "fraction": 1,
            },
        )

        sleep(delay * 0.9)
        wait(lambda: time() < start_time)

        def _check():
            now = time()
            compacted = 0

            for table, chunk_ids in tables:
                for chunk_id in get(f"{table}/@chunk_ids"):
                    compacted += chunk_id not in chunk_ids

            current_ratio = compacted / chunk_count
            expected_ratio = (now - start_time) / duration

            assert abs(current_ratio - expected_ratio) <= threshold

            return now - start_time > duration

        wait(_check)

        sleep(post_delay)

        node_addresses = builtins.set()

        for table, chunk_ids in tables:
            for index in range(tablet_count):
                node_addresses.add(get(f"{table}/@tablets/{index}/cell_leader_address"))

            for chunk_id in get(f"{table}/@chunk_ids"):
                assert chunk_id not in chunk_ids

        compacted = 0

        for node_address in node_addresses:
            completed_tasks = get(f"//sys/cluster_nodes/{node_address}/orchid/store_compactor/compaction_tasks/completed_tasks")

            for task in completed_tasks:
                if task["table_path"] not in table_paths:
                    continue

                assert task["reason"] == "global"

                for chunk_id in task["store_ids"]:
                    assert chunk_id in all_chunk_ids
                    compacted += 1

        assert compacted == chunk_count

    @authors("dave11ar")
    def test_forced_compaction(self):
        table_path = "//tmp/test_forced_compaction_unique_table_path"
        tablet_count = 31

        cell_id = sync_create_cells(1)[0]
        cell_node = get(f"#{cell_id}/@peers/0/address")
        self._create_simple_table(
            table_path,
            pivot_keys=[[]] + [[i] for i in range(1, tablet_count)],
            # Disable regular compaction
            mount_config={
                "min_compaction_store_count": 179,
                "max_compaction_store_count": 180
            }
        )

        sync_mount_table(table_path)
        insert_rows(table_path, [{"key": i, "value": str(i)} for i in range(tablet_count)])
        sync_flush_table(table_path)

        assert get(f"{table_path}/@tablet_count") == tablet_count

        set(f"{table_path}/@mount_config/forced_compaction", {"start_time": (time() + 2) * 1000, "duration": 7000})
        remount_table(table_path)

        def _get_completed_compactions_count():
            completed_tasks = get(f"//sys/tablet_nodes/{cell_node}/orchid/store_compactor/compaction_tasks/completed_tasks")
            return sum(1 for task in completed_tasks if task["table_path"] == table_path)

        wait(lambda: _get_completed_compactions_count() > 0)

        old_completed_compactions_count = _get_completed_compactions_count()

        assert old_completed_compactions_count < tablet_count

        wait(lambda: _get_completed_compactions_count() == tablet_count)

    @authors("dave11ar")
    def test_timestamp_row_digest_disabling(self):
        sync_create_cells(1)

        chunk_count = 2

        self._update_compaction_hint_fetcher_config("versioned_row_digest", 1, 0)

        table = "//tmp/t"

        self._create_simple_table(
            table,
            mount_config={
                "compaction_hints": {
                    "row_digest": {
                        "enable_non_aggregates": True,
                    }
                }
            },
        )

        sync_mount_table(table)

        def _insert_flush(i):
            insert_rows(table, [{"key": i, "value": "v"}])
            sync_flush_table(table)

        for i in range(chunk_count):
            _insert_flush(i)

        tablet_ids = [tablet["tablet_id"] for tablet in get(f"{table}/@tablets")]

        def _has_any_hint():
            def is_fetching(store_orchid):
                versioned_row_digest = store_orchid["compaction_hint_fetch_pipelines"]["versioned_row_digest"]
                return "is_fetching" in versioned_row_digest and versioned_row_digest["is_fetching"]

            for tablet_id in tablet_ids:
                tablet_orchid = self._find_tablet_orchid(get_tablet_leader_address(tablet_id), tablet_id)
                for partition in tablet_orchid["partitions"]:
                    for _, store_orchid in partition["stores"].items():
                        if is_fetching(store_orchid):
                            return True

                for _, store_orchid in tablet_orchid["eden"]["stores"].items():
                    if store_orchid.get("compaction_hint_fetch_pipelines") is not None and is_fetching(store_orchid):
                        return True

            return False

        wait(_has_any_hint)

        set(f"{table}/@mount_config/compaction_hints/row_digest/enable_non_aggregates", False)
        remount_table(table)

        wait(lambda: not _has_any_hint())

    @authors("dave11ar")
    def test_compaction_hint_fetch_retry_backoff(self):
        cell_id = sync_create_cells(1)[0]
        cell_node = get(f"#{cell_id}/@peers/0/address")

        retry_backoff = {
            "invocation_count": 2 ** 31 - 1,
            "min_backoff": 10000,
            "max_backoff": 10000,
            "backoff_jitter": 0.0,
        }
        self._update_compaction_hint_fetcher_config(
            "versioned_row_digest",
            period=100,
            limit=0,
            retry_backoff=retry_backoff)

        table = "//tmp/t"
        self._create_simple_table(
            table,
            chunk_reader={
                # Simulated meta fetch failure is implemented in the remote reader only.
                "prefer_local_replicas": False,
                "chunk_meta_cache_failure_probability": 1.0,
            },
            mount_config={
                "compaction_hints": {
                    "row_digest": {
                        "enable_non_aggregates": True,
                    },
                },
            },
        )
        sync_mount_table(table)
        insert_rows(table, [{"key": 1, "value": "v"}])
        sync_flush_table(table)

        profiler = profiler_factory().at_node(cell_node)
        failed_request_count = profiler.counter(
            "tablet_node/compaction_hints/row_digest/failed_request_count",
            tags={"cell_id": cell_id})
        finished_request_count = profiler.counter(
            "tablet_node/compaction_hints/row_digest/finished_request_count",
            tags={"cell_id": cell_id})

        self._update_compaction_hint_fetcher_config(
            "versioned_row_digest",
            period=100,
            retry_backoff=retry_backoff)

        wait(lambda: failed_request_count.get_delta() > 0)
        failed_request_count_before_backoff = failed_request_count.get_delta()

        set(f"{table}/@chunk_reader/chunk_meta_cache_failure_probability", 0.0)
        set(f"{table}/@mount_config/compaction_hints/row_digest/max_obsolete_timestamp_ratio", 0.9)
        remount_table(table)

        sleep(1)
        assert failed_request_count.get_delta() == failed_request_count_before_backoff
        assert finished_request_count.get_delta() == 0

        wait(lambda: finished_request_count.get_delta() == 1)

    @authors("dave11ar")
    def test_timestamp_row_digest_enabling_no_digest(self):
        sync_create_cells(1)

        self._update_compaction_hint_fetcher_config("versioned_row_digest", 1)

        table = "//tmp/t"

        self._create_simple_table(
            table,
            compression_codec="none",
            dynamic_store_auto_flush_period=yson.YsonEntity(),
        )

        # Write chunk without digest.
        sync_mount_table(table)
        for _ in range(10):
            insert_rows(table, [{"key": 1, "value": "v"}])
        sync_flush_table(table)

        set(
            f"{table}/@mount_config/compaction_hints",
            {
                "row_digest": {
                    "enable_non_aggregates": True,
                },
            }
        )

        remount_table(table)

        tablet_id = get(f"{table}/@tablets/0/tablet_id")
        chunk_id = get_singular_chunk_id("//tmp/t")

        def _check_compaction_hint():
            orchid = get(f"//sys/tablets/{tablet_id}/orchid/partitions/0/stores/{chunk_id}/compaction_hints/versioned_row_digest")

            return orchid["state"] == "definitely_no_hint"

        wait(_check_compaction_hint)

    @authors("dave11ar")
    def test_timestamp_row_digest_small_store(self):
        sync_create_cells(1)

        table = "//tmp/t"
        self._create_simple_table(
            table,
            mount_config={
                "compaction_hints": {
                    "min_compaction_data_size": 1 << 30,
                    "row_digest": {
                        "enable_non_aggregates": True,
                        "max_obsolete_timestamp_ratio": 1,
                    },
                },
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
            compression_codec="none",
        )

        sync_mount_table(table)
        for _ in range(10):
            insert_rows(table, [{"key": 1, "value": "v"}])
        sync_flush_table(table)

        tablet_id = get(f"{table}/@tablets/0/tablet_id")
        chunk_id = get_singular_chunk_id(table)
        store_orchid_path = f"//sys/tablets/{tablet_id}/orchid/partitions/0/stores/{chunk_id}"

        def _check_compaction_hint(reason):
            store_orchid = get(store_orchid_path)

            hint = store_orchid["compaction_hints"]["versioned_row_digest"]
            lsm_hint = hint["lsm_compaction_hint"]

            return (
                hint["state"] == "active"
                and lsm_hint["lsm_response_revision"] != 0
                and lsm_hint["lsm_response_revision"] == lsm_hint["node_object_revision"]
                and lsm_hint["reason"] == "none"
            )

        wait(lambda: _check_compaction_hint("none"))

        set(f"{table}/@mount_config/compaction_hints/min_compaction_data_size", 0)
        remount_table(table)

        wait(lambda: _check_compaction_hint("ttl_cleanup_expected"))

    @authors("alexelexa")
    def test_performance_counters(self):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        set("//tmp/t/@tablet_balancer_config/enable_auto_reshard", False)
        sync_mount_table("//tmp/t")

        for i in range(10):
            insert_rows("//tmp/t", [{"key": i, "value": str(i)}])
            sync_flush_table("//tmp/t")

        assert get("//tmp/t/@tablets/0/statistics/chunk_count") >= 10
        set("//tmp/t/@enable_compaction_and_partitioning", True)

        set("//tmp/t/@forced_compaction_revision", 1)
        remount_table("//tmp/t")

        wait(lambda: get("//tmp/t/@tablets/0/statistics/chunk_count") < 10)
        assert get("//tmp/t/@tablets/0/performance_counters/static_chunk_row_read_count") == 0
        wait(lambda: get("//tmp/t/@tablets/0/performance_counters/compaction_data_weight_count") == get("//tmp/t/@data_weight"))

    @authors("tem-shett")
    @pytest.mark.parametrize("delays", [{"partitioning": 1000000, "compaction": 5000}, {"partitioning": 5000, "compaction": 1000000}])
    def test_concurrent_eden_partitioning_and_compaction(self, delays):
        cell_id = sync_create_cells(1)[0]
        cell_node = get(f"#{cell_id}/@peers/0/address")

        self._create_simple_table(
            "//tmp/t",
            mount_config={
                "always_flush_to_eden": True,
                "enable_concurrent_eden_partitioning_and_compaction": True,
                "max_dynamic_store_row_count": 1,
                # 1500 is approximately equal to 1.5 * chunk_size.
                "min_partitioning_data_size": 1500,
                "backing_store_retention_time": 0,
                "enable_compaction_and_partitioning": False,
                "testing": {
                    "partitioning_delay": delays["partitioning"],
                    "compaction_delay": delays["compaction"]
                }
            },
            compression_codec="none"
        )

        sync_mount_table("//tmp/t")
        for i in range(10):
            insert_rows("//tmp/t", [{"key": i, "value": 'a' * 1000}])
            sync_flush_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")

        set("//tmp/t/@mount_config/enable_compaction_and_partitioning", True)
        remount_table("//tmp/t")

        wait(lambda: len(get(f"//sys/tablet_nodes/{cell_node}/orchid/store_compactor/partitioning_tasks/running_tasks")) > 0)
        wait(lambda: len(get(f"//sys/tablet_nodes/{cell_node}/orchid/store_compactor/compaction_tasks/running_tasks")) > 0)
        wait(lambda: get(f"//sys/tablets/{tablet_id}/orchid/eden/state") == "partitioning_and_compacting")
        if delays["partitioning"] > delays["compaction"]:
            wait(lambda: get(f"//sys/tablets/{tablet_id}/orchid/eden/state") == "partitioning")
        else:
            wait(lambda: get(f"//sys/tablets/{tablet_id}/orchid/eden/state") == "compacting")

    @authors("tem-shett")
    def test_lsm_multiple_cells_per_node(self):
        create_tablet_cell_bundle("b")
        set("//sys/tablet_cell_bundles/b/@node_tag_filter", "custom")
        node_address = ls("//sys/cluster_nodes")[0]
        set(f"//sys/cluster_nodes/{node_address}/@user_tags", ["custom"])
        cell_ids = sync_create_cells(3, tablet_cell_bundle="b")

        assert len(builtins.set([get(f"#{cell_id}/@peers/0/address") for cell_id in cell_ids])) == 1

        self._create_simple_table(
            "//tmp/t",
            mount_config={
                "backing_store_retention_time": 0
            },
            tablet_cell_bundle="b"
        )

        tablet_count = 10
        pivot_keys = [[]] + [[i] for i in range(tablet_count)]

        sync_reshard_table("//tmp/t", pivot_keys)
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": str(i)} for i in range(tablet_count)])
        sync_flush_table("//tmp/t")

        old_chunk_ids = builtins.set(get("//tmp/t/@chunk_ids"))

        set("//tmp/t/@forced_compaction_revision", 1)
        remount_table("//tmp/t")

        wait(lambda: len(old_chunk_ids.intersection(get("//tmp/t/@chunk_ids"))) == 0)

    @authors("tem-shett")
    def test_consider_store_creation_time_for_periodic_compactions(self):
        sync_create_cells(1)

        self._create_simple_table(
            "//tmp/t",
            mount_config={
                "backing_store_retention_time": 0
            },
            pivot_keys=[[]] + [[i] for i in range(10)]
        )

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": i, "value": str(i)} for i in range(10)])
        sync_flush_table("//tmp/t")

        old_chunk_ids = builtins.set(get("//tmp/t/@chunk_ids"))

        set("//tmp/t/@auto_compaction_period", 1)
        remount_table("//tmp/t")

        wait(lambda: len(old_chunk_ids.intersection(get("//tmp/t/@chunk_ids"))) == 0)

    @authors("tem-shett")
    @pytest.mark.parametrize("starving_tables_tasks_ratio", [0.0, 0.5])
    def test_starving_tables(self, starving_tables_tasks_ratio):
        cell_id = sync_create_cells(1)[0]
        cell_node = get(f"#{cell_id}/@peers/0/address")

        update_nodes_dynamic_config({
            "tablet_node": {
                "store_compactor": {
                    "max_concurrent_compactions": 1,
                    "starving_tables_tasks_ratio": starving_tables_tasks_ratio,
                }
            }
        })

        pivot_keys = [[]] + [[i + 1] for i in range(9)]
        for table in ["//tmp/t1", "//tmp/t2"]:
            self._create_simple_table(table, enable_dynamic_store_read=False)
            set(f"{table}/@tablet_balancer_config/enable_auto_reshard", False)
            sync_reshard_table(table, pivot_keys)
            sync_mount_table(table)
            insert_rows(table, [{"key": i, "value": str(i)} for i in range(10)])
            sync_flush_table(table)
            assert get(f"{table}/@chunk_count") == 10
            set(f"{table}/@mount_config/auto_compaction_period", 1)

        set("//tmp/t2/@max_overlapping_store_count", 10)

        remount_table("//tmp/t1")
        remount_table("//tmp/t2")

        sleep(5)
        compacted_tables = collections.defaultdict(int)
        for task in get(f"//sys/tablet_nodes/{cell_node}/orchid/store_compactor/compaction_tasks/completed_tasks")[-10:]:
            table = task["table_path"]
            compacted_tables[table] += 1

        assert len(compacted_tables) == (1 if starving_tables_tasks_ratio == 0.0 else 2)

    @authors("dave11ar")
    def test_aggregate_digest_min_compaction_data_size(self):
        sync_create_cells(1)
        table = "//tmp/t"
        self._create_simple_table(
            table,
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "int64", "aggregate": "sum"},
            ],
            mount_config={
                "compaction_hints": {
                    "min_compaction_data_size": 1 << 30,
                    "row_digest": {
                        "enable_aggregates": True,
                    }
                },
                "min_data_ttl": 10000,
                "min_data_versions": 0,
                "max_data_versions": 1,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            }
        )

        sync_mount_table(table)

        insert_rows(table, [{"key": 42, "value": 42}])
        sync_flush_table(table)

        for i in range(10):
            insert_rows(table, [{"key": 42, "value": 42}])

        sync_flush_table(table)

        sleep(5)
        assert len(get(f"{table}/@chunk_ids")) == 2

        set(f"{table}/@mount_config/compaction_hints/min_compaction_data_size", 0)
        remount_table(table)

        wait(lambda: len(get(f"{table}/@chunk_ids")) == 1)

    @authors("dave11ar")
    def test_min_hash_digest_min_compaction_data_size(self):
        sync_create_cells(1)

        self._update_compaction_hint_fetcher_config("min_hash_digest", 1, 0)

        table = "//tmp/t"

        self._create_simple_table(
            table,
            mount_config={
                "min_data_ttl": 0,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
                "compaction_hints": {
                    "min_compaction_data_size": 1 << 30,
                    "min_hash_digest": {
                        "enable" : True,
                    },
                }
            },
        )

        sync_mount_table(table)

        row_count = 10

        insert_rows(table, [{"key": i, "value": "v"} for i in range(row_count)])
        sync_flush_table(table)

        # Avoid equal seconds timestamp for writes and deletes.
        sleep(1)

        delete_rows(table, [{"key": i} for i in range(row_count)])
        sync_flush_table(table)

        assert len(get(f"{table}/@chunk_ids")) == 2

        self._update_compaction_hint_fetcher_config("min_hash_digest", 1, 300)

        sleep(5)
        assert len(get(f"{table}/@chunk_ids")) == 2

        set(f"{table}/@mount_config/compaction_hints/min_compaction_data_size", 0)
        remount_table(table)

        wait(lambda: len(get(f"{table}/@chunk_ids")) == 0)

    @authors("dave11ar")
    def test_min_hash_digest_three_chunks_deletes(self):
        sync_create_cells(1)

        self._update_compaction_hint_fetcher_config("min_hash_digest", 1, 0)

        table = "//tmp/t"

        self._create_simple_table(
            table,
            mount_config={
                "min_data_ttl": 0,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
                "compaction_hints": {
                    "min_hash_digest": {
                        "enable": True,
                    },
                },
                # Disable regular compaction
                "min_compaction_store_count": 179,
                "max_compaction_store_count": 180,
            },
        )

        sync_mount_table(table)

        row_count = 10

        # Chunk 1: write keys 0..4.
        insert_rows(table, [{"key": i, "value": "v"} for i in range(row_count // 2)])
        sync_flush_table(table)

        # Chunk 2: overwrite keys 5..9 with new values.
        insert_rows(table, [{"key": i, "value": "w"} for i in range(row_count // 2, row_count)])
        sync_flush_table(table)

        sleep(1)

        # Chunk 3: delete keys 0..9.
        delete_rows(table, [{"key": i} for i in range(row_count)])
        sync_flush_table(table)

        assert len(get(f"{table}/@chunk_ids")) == 3

        self._update_compaction_hint_fetcher_config("min_hash_digest", 1, 300)

        # All three chunks share the same key set, so min hash digest detects
        # high similarity and triggers compaction that removes all data.
        wait(lambda: len(get(f"{table}/@chunk_ids")) == 0)

    @authors("dave11ar")
    def test_min_hash_digest_three_chunks_writes(self):
        sync_create_cells(1)

        self._update_compaction_hint_fetcher_config("min_hash_digest", 1, 0)

        table = "//tmp/t"

        self._create_simple_table(
            table,
            mount_config={
                "min_data_ttl": 0,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
                "compaction_hints": {
                    "min_hash_digest": {
                        "enable": True,
                    },
                },
                # Disable regular compaction
                "min_compaction_store_count": 179,
                "max_compaction_store_count": 180,
            },
        )

        sync_mount_table(table)

        row_count = 10

        # Chunk 1: write keys 0..4.
        insert_rows(table, [{"key": i, "value": "v"} for i in range(row_count)])
        sync_flush_table(table)

        sleep(1)

        # Chunk 2: overwrite keys 5..9 with new values.
        insert_rows(table, [{"key": i, "value": "w"} for i in range(row_count)])
        sync_flush_table(table)

        assert len(get(f"{table}/@chunk_ids")) == 2

        self._update_compaction_hint_fetcher_config("min_hash_digest", 1, 300)

        wait(lambda: len(get(f"{table}/@chunk_ids")) == 1)

    @authors("dave11ar")
    def test_aggregate_digest_three_chunks(self):
        sync_create_cells(1)
        table = "//tmp/t"
        self._create_simple_table(
            table,
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "int64", "aggregate": "sum"},
            ],
            mount_config={
                "compaction_hints": {
                    "row_digest": {
                        "enable_aggregates": True,
                    }
                },
                "min_data_ttl": 1000000000,
                "min_data_versions": 0,
                "max_data_versions": 1,
                # Disable regular compaction
                "min_compaction_store_count": 179,
                "max_compaction_store_count": 180,

                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            }
        )

        sync_mount_table(table)

        insert_rows(table, [{"key": 42, "value": 42}])
        sync_flush_table(table)

        insert_rows(table, [{"key": 42, "value": 42}])
        sync_flush_table(table)

        for _ in range(10):
            insert_rows(table, [{"key": 42, "value": 42}])
        sync_flush_table(table)

        assert len(get(f"{table}/@chunk_ids")) == 3

        set(f"{table}/@mount_config/min_data_ttl", 1)
        remount_table(table)

        # Aggregate row digest detects that the three chunks have obsolete
        # aggregate versions and triggers compaction into a single chunk.
        wait(lambda: len(get(f"{table}/@chunk_ids")) == 1)

    @authors("navasardianna")
    def test_do_not_start_compactions_before_preload(self):
        sync_create_cells(1)

        self._create_simple_table(
            "//tmp/t",
            mount_config={
                "testing": {
                    "simulated_store_preload_delay": 5000,
                },
            },
            in_memory_mode="uncompressed")

        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": "value"} for i in range(20)])
        sync_flush_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": "value"} for i in range(20)])
        sync_flush_table("//tmp/t")

        set("//tmp/t/@mount_config/auto_compaction_period", 1)
        sync_unmount_table("//tmp/t")

        start_time = time()
        sync_mount_table("//tmp/t")

        wait(lambda: len(get("//tmp/t/@chunk_ids")) == 1)
        assert time() - start_time > 4


################################################################################


class TestCompactionPartitioningMulticell(TestCompactionPartitioning):
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestCompactionPartitioningSequoia(TestCompactionPartitioning):
    NUM_SECONDARY_MASTER_CELLS = 2
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True
    NUM_CYPRESS_PROXIES = 1

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }
