from .test_sorted_dynamic_tables import TestSortedDynamicTablesBase

from yt_env_setup import parametrize_external

from yt_commands import (
    authors, wait, create, get, set, copy, remove, ls,
    exists, insert_rows,
    select_rows, lookup_rows, delete_rows, alter_table, read_table, write_table,
    mount_table, reshard_table, generate_timestamp,
    sync_create_cells, sync_mount_table, sync_unmount_table, sync_freeze_table, sync_unfreeze_table,
    sync_reshard_table, sync_flush_table, sync_compact_table,
    get_first_chunk_id, create_dynamic_table, get_tablet_leader_address,
    raises_yt_error, update_nodes_dynamic_config, freeze_table, wait_for_tablet_state)

from yt_helpers import profiler_factory

from yt_type_helpers import make_schema

from yt.environment.helpers import assert_items_equal
import yt.yson as yson

import pytest

import time
import builtins

################################################################################


class TestSortedDynamicTablesMountUnmountFreeze(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True

    @authors("babenko", "ignat")
    def test_mount(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")

        sync_mount_table("//tmp/t")
        tablets = get("//tmp/t/@tablets")
        assert len(tablets) == 1
        tablet_id = tablets[0]["tablet_id"]
        cell_id = tablets[0]["cell_id"]

        tablet_ids = get("//sys/tablet_cells/" + cell_id + "/@tablet_ids")
        assert tablet_ids == [tablet_id]

    @authors("babenko")
    def test_unmount(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")

        sync_mount_table("//tmp/t")

        tablets = get("//tmp/t/@tablets")
        assert len(tablets) == 1

        tablet = tablets[0]
        assert tablet["pivot_key"] == []

        sync_mount_table("//tmp/t")
        sync_unmount_table("//tmp/t")

    @authors("savrus")
    def test_mount_unmount(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")

        rows = [{"key": 1, "value": "2"}]
        keys = [{"key": 1}]
        insert_rows("//tmp/t", rows)
        actual = lookup_rows("//tmp/t", keys)
        assert_items_equal(actual, rows)

        sync_unmount_table("//tmp/t")
        with raises_yt_error("Cannot read from tablet .*"):
            lookup_rows("//tmp/t", keys)

        sync_mount_table("//tmp/t")
        actual = lookup_rows("//tmp/t", keys)
        assert_items_equal(actual, rows)

    @authors("babenko")
    def test_force_unmount_on_remove(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)
        assert self._find_tablet_orchid(address, tablet_id) is not None

        remove("//tmp/t")
        wait(lambda: self._find_tablet_orchid(address, tablet_id) is None)

    @authors("babenko", "levysotsky")
    def test_freeze_empty(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")
        sync_freeze_table("//tmp/t")
        with raises_yt_error(".* .* has no mounted tablets"):
            insert_rows("//tmp/t", [{"key": 0}])
        sync_unfreeze_table("//tmp/t")
        sync_unmount_table("//tmp/t")

    @authors("babenko", "levysotsky")
    def test_freeze_nonempty(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")
        rows = [{"key": 0, "value": "test"}]
        insert_rows("//tmp/t", rows)
        sync_freeze_table("//tmp/t")
        wait(lambda: get("//tmp/t/@expected_tablet_state") == "frozen")
        assert get("//tmp/t/@chunk_count") == 1
        assert select_rows("* from [//tmp/t]") == rows
        sync_unfreeze_table("//tmp/t")
        assert select_rows("* from [//tmp/t]") == rows
        sync_unmount_table("//tmp/t")

    @authors("babenko", "levysotsky")
    def test_unmount_frozen(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")
        rows = [{"key": 0}]
        insert_rows("//tmp/t", rows)
        sync_freeze_table("//tmp/t")
        sync_unmount_table("//tmp/t")

    @authors("babenko", "levysotsky")
    def test_mount_as_frozen(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")
        rows = [{"key": 1, "value": "2"}]
        insert_rows("//tmp/t", rows)
        sync_unmount_table("//tmp/t")
        sync_mount_table("//tmp/t", freeze=True)
        assert select_rows("* from [//tmp/t]") == rows

    @authors("savrus")
    def test_access_to_frozen(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")
        rows = [{"key": 1, "value": "2"}]
        insert_rows("//tmp/t", rows)
        sync_freeze_table("//tmp/t")
        assert lookup_rows("//tmp/t", [{"key": 1}]) == rows
        assert select_rows("* from [//tmp/t]") == rows
        with raises_yt_error(".* .* has no mounted tablets"):
            insert_rows("//tmp/t", rows)

    @authors("savrus")
    @parametrize_external
    def test_mount_static_table_fails(self, external):
        sync_create_cells(1)
        self._create_simple_static_table(
            "//tmp/t",
            external=external,
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
        )
        assert not get("//tmp/t/@schema/@unique_keys")
        with raises_yt_error("New table schema is not valid"):
            alter_table("//tmp/t", dynamic=True)

    @parametrize_external
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.parametrize(
        "in_memory_mode, enable_lookup_hash_table",
        [["none", False], ["compressed", False], ["uncompressed", True]],
    )
    @authors("savrus")
    def test_mount_static_table(self, in_memory_mode, enable_lookup_hash_table, optimize_for, external):
        sync_create_cells(1)
        self._create_simple_table(
            "//tmp/t",
            dynamic=False,
            optimize_for=optimize_for,
            external=external,
            schema=make_schema(
                [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                    {"name": "avalue", "type": "int64", "aggregate": "sum"},
                ],
                unique_keys=True,
            ),
        )
        rows = [{"key": i, "value": str(i), "avalue": 1} for i in range(2)]
        keys = [{"key": row["key"]} for row in rows] + [{"key": -1}, {"key": 1000}]

        start_ts = generate_timestamp()
        write_table("//tmp/t", rows)
        alter_table("//tmp/t", dynamic=True)
        set("//tmp/t/@in_memory_mode", in_memory_mode)
        set("//tmp/t/@enable_lookup_hash_table", enable_lookup_hash_table)
        end_ts = generate_timestamp()

        sync_mount_table("//tmp/t")

        if in_memory_mode != "none":
            self._wait_for_in_memory_stores_preload("//tmp/t")

        assert lookup_rows("//tmp/t", keys, timestamp=start_ts) == []
        actual = lookup_rows("//tmp/t", keys)
        assert actual == rows
        actual = lookup_rows("//tmp/t", keys, timestamp=end_ts)
        assert actual == rows
        actual = lookup_rows("//tmp/t", keys, keep_missing_rows=True)
        assert actual == rows + [None, None]
        actual = select_rows("* from [//tmp/t]")
        assert_items_equal(actual, rows)

        rows = [{"key": i, "avalue": 1} for i in range(2)]
        insert_rows("//tmp/t", rows, aggregate=True, update=True)

        expected = [{"key": i, "value": str(i), "avalue": 2} for i in range(2)]
        actual = lookup_rows("//tmp/t", keys)
        assert actual == expected
        actual = lookup_rows("//tmp/t", keys, keep_missing_rows=True)
        assert actual == expected + [None, None]
        actual = select_rows("* from [//tmp/t]")
        assert_items_equal(actual, expected)

        expected = [{"key": i, "avalue": 2} for i in range(2)]
        actual = lookup_rows("//tmp/t", keys, column_names=["key", "avalue"])
        assert actual == expected
        actual = lookup_rows("//tmp/t", keys, column_names=["key", "avalue"], keep_missing_rows=True)
        assert actual == expected + [None, None]
        actual = select_rows("key, avalue from [//tmp/t]")
        assert_items_equal(actual, expected)

        sync_unmount_table("//tmp/t")

        alter_table(
            "//tmp/t",
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "key2", "type": "int64", "sort_order": "ascending"},
                {"name": "nvalue", "type": "string"},
                {"name": "value", "type": "string"},
                {"name": "avalue", "type": "int64", "aggregate": "sum"},
            ],
        )

        sync_mount_table("//tmp/t")
        time.sleep(1.0)

        insert_rows("//tmp/t", rows, aggregate=True, update=True)

        expected = [{"key": i, "key2": None, "nvalue": None, "value": str(i), "avalue": 3} for i in range(2)]
        actual = lookup_rows("//tmp/t", keys)
        assert actual == expected
        actual = lookup_rows("//tmp/t", keys, keep_missing_rows=True)
        assert actual == expected + [None, None]
        actual = select_rows("* from [//tmp/t]")
        assert_items_equal(actual, expected)

        expected = [{"key": i, "avalue": 3} for i in range(2)]
        actual = lookup_rows("//tmp/t", keys, column_names=["key", "avalue"])
        assert actual == expected
        actual = lookup_rows("//tmp/t", keys, column_names=["key", "avalue"], keep_missing_rows=True)
        assert actual == expected + [None, None]
        actual = select_rows("key, avalue from [//tmp/t]")
        assert_items_equal(actual, expected)

    @authors("babenko")
    def test_set_pivot_keys_upon_construction_fail(self):
        with raises_yt_error("Tablet count must be positive"):
            self._create_simple_table("//tmp/t", pivot_keys=[])
        with raises_yt_error("First pivot key must be empty"):
            self._create_simple_table("//tmp/t", pivot_keys=[[10], [20]])
        with raises_yt_error("Pivot keys must be strictly increasing"):
            self._create_simple_table("//tmp/t", pivot_keys=[[], [1], [1]])

    @authors("babenko")
    def test_set_pivot_keys_upon_construction_success(self):
        self._create_simple_table("//tmp/t", pivot_keys=[[], [1], [2], [3]])
        assert get("//tmp/t/@tablet_count") == 4

    @authors("savrus")
    def test_create_table_with_invalid_schema(self):
        with raises_yt_error("New table schema is not valid"):
            create(
                "table",
                "//tmp/t",
                attributes={
                    "dynamic": True,
                    "schema": make_schema([{"name": "key", "type": "int64", "sort_order": "ascending"}]),
                },
            )
        assert not exists("//tmp/t")

    @authors("ifsmirnov")
    def test_enable_avenues_switch(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        tablet_id = get("//tmp/t/@tablets/0/tablet_id")

        def _is_mounted_with_avenue(tablet_id):
            endpoint_id = get(f"#{tablet_id}/@node_endpoint_id")
            # Check against tablet cell type.
            return not endpoint_id.split("-")[2].endswith("2bc")

        sync_mount_table("//tmp/t")
        assert _is_mounted_with_avenue(tablet_id)
        sync_unmount_table("//tmp/t")

        set("//sys/@config/tablet_manager/use_avenues", False)
        sync_mount_table("//tmp/t")
        assert not _is_mounted_with_avenue(tablet_id)
        sync_unmount_table("//tmp/t")

        set("//sys/tablet_cell_bundles/default/@use_avenues", True)
        sync_mount_table("//tmp/t")
        assert _is_mounted_with_avenue(tablet_id)
        sync_unmount_table("//tmp/t")

        set("//sys/tablet_cell_bundles/default/@use_avenues", "some_trash")
        sync_mount_table("//tmp/t")
        assert not _is_mounted_with_avenue(tablet_id)
        sync_unmount_table("//tmp/t")

        remove("//sys/tablet_cell_bundles/default/@use_avenues")

    @authors("ifsmirnov")
    def test_avenue_mailboxes(self):
        cell_id = sync_create_cells(1)[0]
        self._create_simple_table("//tmp/t")

        if self.NUM_SECONDARY_MASTER_CELLS > 0:
            cell_tag = get("//tmp/t/@external_cell_tag")
            master_instance = ls(f"//sys/secondary_masters/{cell_tag}")[0]
            master_orchid_path = f"//sys/secondary_masters/{cell_tag}/{master_instance}/orchid"
        else:
            master_instance = ls("//sys/primary_masters")[0]
            master_orchid_path = f"//sys/primary_masters/{master_instance}/orchid"

        tablet_cell_orchid_path = f"//sys/tablet_cells/{cell_id}/orchid"

        def _get_master_orchid(path):
            return get(master_orchid_path + "/" + path)

        def _get_cell_orchid(path):
            return get(tablet_cell_orchid_path + "/" + path)

        sync_mount_table("//tmp/t")
        node_endpoint = list(_get_master_orchid("hive/avenue_mailboxes"))[0]
        master_endpoint = list(_get_master_orchid("hive/avenue_mailboxes"))[0]
        assert node_endpoint.split("-")[-1] == master_endpoint.split("-")[-1]

        sync_unmount_table("//tmp/t")
        assert len(_get_master_orchid("hive/avenue_mailboxes")) == 0
        wait(lambda: len(_get_cell_orchid("hive/avenue_mailboxes")) == 0)

        sync_mount_table("//tmp/t")
        assert len(_get_master_orchid("hive/avenue_mailboxes")) == 1
        assert len(_get_cell_orchid("hive/avenue_mailboxes")) == 1

        sync_unmount_table("//tmp/t", force=True)
        assert len(_get_master_orchid("hive/avenue_mailboxes")) == 0
        wait(lambda: len(_get_cell_orchid("hive/avenue_mailboxes")) == 0)

    @authors("alexelexa")
    def test_tablet_assignment_during_mount_for_in_memory_table_with_hunks(self):
        set("//sys/@config/tablet_manager/tablet_data_size_footprint", 10)

        SCHEMA = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string", "max_inline_hunk_size": 10},
        ]

        cell_ids = sync_create_cells(3)
        tables = ["//tmp/t1", "//tmp/t2"]

        attributes = dict()
        if self.NUM_SECONDARY_MASTER_CELLS > 0:
            attributes = {"external_cell_tag": 11}

        self._create_sorted_table("//tmp/t1", enable_compaction_and_partitioning=False, **attributes)
        self._create_sorted_table(
            "//tmp/t2",
            schema=SCHEMA,
            hunk_chunk_writer={"desired_block_size": 50},
            enable_compaction_and_partitioning=False,
            chunk_format="table_versioned_simple",
            **attributes)

        for table in tables:
            sync_reshard_table(table, [[]] + [[i * 1000] for i in range(1, 3)])
            sync_mount_table(table)

        def _generate_rows(start_index, value_size, count):
            return [{"key": start_index + i, "value": "a" * value_size + str(i)} for i in range(count)]

        for i in range(3):
            rows = _generate_rows(i * 1000, 10 ** (3 - i), 10 ** (3 - i))  # a lot of big values and some small values
            insert_rows("//tmp/t1", rows)
            sync_flush_table("//tmp/t1")

            rows = _generate_rows(i * 1000, 10 ** (3 - i), 10 ** (i + 1))  # a lot keys with small hunk and some keys with big hunk
            insert_rows("//tmp/t2", rows)
            sync_flush_table("//tmp/t2")

        for table in tables:
            sync_unmount_table(table)
            set(f"{table}/@in_memory_mode", "uncompressed")

        sync_mount_table("//tmp/t1", target_cell_ids=cell_ids)
        sync_mount_table("//tmp/t2")

        tablets = get("//tmp/t1/@tablets")
        memory_sizes = [tablet["statistics"]["memory_size"] for tablet in tablets]
        assert sorted(memory_sizes) == list(reversed(memory_sizes))
        assert cell_ids == [tablet["cell_id"] for tablet in tablets]

        tablets = get("//tmp/t2/@tablets")
        memory_sizes = [tablet["statistics"]["memory_size"] for tablet in tablets]
        assert sorted(memory_sizes) == memory_sizes

        actual_cell_ids = [tablet["cell_id"] for tablet in tablets]
        assert len(builtins.set(actual_cell_ids)) == len(actual_cell_ids)
        assert actual_cell_ids == cell_ids


class TestSortedDynamicTablesMountUnmountFreezeMulticell(TestSortedDynamicTablesMountUnmountFreeze):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestSortedDynamicTablesMountUnmountFreezeRpcProxy(TestSortedDynamicTablesMountUnmountFreeze):
    ENABLE_MULTIDAEMON = True
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True


class TestSortedDynamicTablesMountUnmountFreezePortal(TestSortedDynamicTablesMountUnmountFreezeMulticell):
    ENABLE_MULTIDAEMON = True
    ENABLE_TMP_PORTAL = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestSortedDynamicTablesMountUnmountFreezeSequoia(TestSortedDynamicTablesMountUnmountFreezeMulticell):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 2
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host", "sequoia_node_host"]},
    }


################################################################################


class TestSortedDynamicTablesCopyReshard(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True

    def _prepare_copy(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t1")
        sync_reshard_table("//tmp/t1", [[]] + [[i * 100] for i in range(10)])

    @authors("babenko")
    def test_copy_failure(self):
        self._prepare_copy()
        sync_mount_table("//tmp/t1")
        with raises_yt_error("Cannot copy dynamic table"):
            copy("//tmp/t1", "//tmp/t2")

    @authors("babenko")
    def test_copy_empty(self):
        self._prepare_copy()
        copy("//tmp/t1", "//tmp/t2")

        root_chunk_list_id1 = get("//tmp/t1/@chunk_list_id")
        root_chunk_list_id2 = get("//tmp/t2/@chunk_list_id")
        assert root_chunk_list_id1 != root_chunk_list_id2

        assert get("#{0}/@ref_counter".format(root_chunk_list_id1)) == 1
        assert get("#{0}/@ref_counter".format(root_chunk_list_id2)) == 1

        child_ids1 = get("#{0}/@child_ids".format(root_chunk_list_id1))
        child_ids2 = get("#{0}/@child_ids".format(root_chunk_list_id2))
        assert child_ids1 == child_ids2

        for child_id in child_ids1:
            assert get("#{0}/@ref_counter".format(child_id)) == 2
            assert_items_equal(get("#{0}/@owning_nodes".format(child_id)), ["//tmp/t1", "//tmp/t2"])

    @pytest.mark.parametrize(
        "unmount_func, mount_func, unmounted_state",
        [
            [sync_unmount_table, sync_mount_table, "unmounted"],
            [sync_freeze_table, sync_unfreeze_table, "frozen"],
        ],
    )
    @authors("babenko", "levysotsky")
    def test_copy_simple(self, unmount_func, mount_func, unmounted_state):
        self._prepare_copy()
        sync_mount_table("//tmp/t1")
        rows = [{"key": i * 100 - 50} for i in range(10)]
        insert_rows("//tmp/t1", rows)
        unmount_func("//tmp/t1")
        copy("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t1/@tablet_state") == unmounted_state
        assert get("//tmp/t2/@tablet_state") == "unmounted"
        mount_func("//tmp/t1")
        sync_mount_table("//tmp/t2")
        assert_items_equal(select_rows("key from [//tmp/t1]"), rows)
        assert_items_equal(select_rows("key from [//tmp/t2]"), rows)

    @pytest.mark.parametrize(
        "unmount_func, mount_func, unmounted_state",
        [
            [sync_unmount_table, sync_mount_table, "unmounted"],
            [sync_freeze_table, sync_unfreeze_table, "frozen"],
        ],
    )
    @authors("babenko")
    def test_copy_and_fork(self, unmount_func, mount_func, unmounted_state):
        self._prepare_copy()
        sync_mount_table("//tmp/t1")
        rows = [{"key": i * 100 - 50} for i in range(10)]
        insert_rows("//tmp/t1", rows)
        unmount_func("//tmp/t1")
        copy("//tmp/t1", "//tmp/t2")
        assert get("//tmp/t1/@tablet_state") == unmounted_state
        assert get("//tmp/t2/@tablet_state") == "unmounted"
        mount_func("//tmp/t1")
        sync_mount_table("//tmp/t2")
        ext_rows1 = [{"key": i * 100 - 51} for i in range(10)]
        ext_rows2 = [{"key": i * 100 - 52} for i in range(10)]
        insert_rows("//tmp/t1", ext_rows1)
        insert_rows("//tmp/t2", ext_rows2)
        assert_items_equal(select_rows("key from [//tmp/t1]"), rows + ext_rows1)
        assert_items_equal(select_rows("key from [//tmp/t2]"), rows + ext_rows2)

    @authors("babenko")
    def test_copy_and_compact(self):
        self._prepare_copy()
        sync_mount_table("//tmp/t1")
        rows = [{"key": i * 100 - 50} for i in range(10)]
        insert_rows("//tmp/t1", rows)
        sync_unmount_table("//tmp/t1")
        copy("//tmp/t1", "//tmp/t2")
        sync_mount_table("//tmp/t1")
        sync_mount_table("//tmp/t2")

        original_chunk_ids1 = builtins.set(get("//tmp/t1/@chunk_ids"))
        original_chunk_ids2 = builtins.set(get("//tmp/t2/@chunk_ids"))
        assert original_chunk_ids1 == original_chunk_ids2

        ext_rows1 = [{"key": i * 100 - 51} for i in range(10)]
        ext_rows2 = [{"key": i * 100 - 52} for i in range(10)]
        insert_rows("//tmp/t1", ext_rows1)
        insert_rows("//tmp/t2", ext_rows2)

        sync_compact_table("//tmp/t1")
        sync_compact_table("//tmp/t2")

        compacted_chunk_ids1 = builtins.set(get("//tmp/t1/@chunk_ids"))
        compacted_chunk_ids2 = builtins.set(get("//tmp/t2/@chunk_ids"))
        assert len(compacted_chunk_ids1.intersection(compacted_chunk_ids2)) == 0

        assert_items_equal(select_rows("key from [//tmp/t1]"), rows + ext_rows1)
        assert_items_equal(select_rows("key from [//tmp/t2]"), rows + ext_rows2)

    @authors("babenko", "ignat")
    def test_reshard_unmounted(self):
        sync_create_cells(1)
        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "k", "type": "int64", "sort_order": "ascending"},
                    {"name": "l", "type": "uint64", "sort_order": "ascending"},
                    {"name": "value", "type": "int64"},
                ],
            },
        )

        sync_reshard_table("//tmp/t", [[]])
        assert self._get_pivot_keys("//tmp/t") == [[]]

        sync_reshard_table("//tmp/t", [[], [100]])
        assert self._get_pivot_keys("//tmp/t") == [[], [100]]

        with raises_yt_error("Pivot keys must be strictly increasing"):
            reshard_table("//tmp/t", [[], []])
        assert self._get_pivot_keys("//tmp/t") == [[], [100]]

        sync_reshard_table("//tmp/t", [[100], [200]], first_tablet_index=1, last_tablet_index=1)
        assert self._get_pivot_keys("//tmp/t") == [[], [100], [200]]

        with raises_yt_error("First pivot key must match that of the first tablet"):
            reshard_table("//tmp/t", [[101]], first_tablet_index=1, last_tablet_index=1)
        assert self._get_pivot_keys("//tmp/t") == [[], [100], [200]]

        with raises_yt_error("First tablet index .* is out of range"):
            reshard_table("//tmp/t", [[300]], first_tablet_index=3, last_tablet_index=3)
        assert self._get_pivot_keys("//tmp/t") == [[], [100], [200]]

        with raises_yt_error("Last pivot key must be strictly less than that of the tablet which follows the resharded range"):
            reshard_table("//tmp/t", [[100], [200]], first_tablet_index=1, last_tablet_index=1)
        assert self._get_pivot_keys("//tmp/t") == [[], [100], [200]]

        sync_reshard_table("//tmp/t", [[100], [150], [200]], first_tablet_index=1, last_tablet_index=2)
        assert self._get_pivot_keys("//tmp/t") == [[], [100], [150], [200]]

        with raises_yt_error("Pivot keys must be strictly increasing"):
            reshard_table("//tmp/t", [[100], [100]], first_tablet_index=1, last_tablet_index=1)
        assert self._get_pivot_keys("//tmp/t") == [[], [100], [150], [200]]

        with raises_yt_error("Mismatched type of column"):
            reshard_table("//tmp/t", [[], [100, 200]])
        assert self._get_pivot_keys("//tmp/t") == [[], [100], [150], [200]]

    @authors("babenko", "levysotsky")
    def test_reshard_partly_unmounted(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [100], [200], [300]])
        sync_mount_table("//tmp/t")
        with raises_yt_error("Cannot reshard table since tablet .* is not unmounted"):
            reshard_table(
                "//tmp/t",
                [[100], [250], [300]],
                first_tablet_index=1,
                last_tablet_index=3,
            )
        sync_unmount_table("//tmp/t", first_tablet_index=1, last_tablet_index=3)
        sync_reshard_table("//tmp/t", [[100], [250], [300]], first_tablet_index=1, last_tablet_index=3)
        assert self._get_pivot_keys("//tmp/t") == [[], [100], [250], [300]]

    @authors("savrus", "levysotsky")
    def test_reshard_tablet_count(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [1]])
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": i, "value": "A" * 256} for i in range(2)])
        sync_flush_table("//tmp/t")
        sync_compact_table("//tmp/t")
        sync_unmount_table("//tmp/t")
        chunks = get("//tmp/t/@chunk_ids")
        assert len(chunks) == 2
        sync_reshard_table("//tmp/t", [[]])
        assert self._get_pivot_keys("//tmp/t") == [[]]
        sync_reshard_table("//tmp/t", 2)
        assert self._get_pivot_keys("//tmp/t") == [[], [1]]

    @authors("savrus")
    def test_reshard_data(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t", optimize_for="scan")
        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": str(i)} for i in range(3)]
        insert_rows("//tmp/t", rows)
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)

        self._reshard_with_retries("//tmp/t", [[], [1]])
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)

        self._reshard_with_retries("//tmp/t", [[], [1], [2]])
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)

        self._reshard_with_retries("//tmp/t", [[]])
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)

    @authors("savrus")
    def test_reshard_single_chunk(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t", enable_compaction_and_partitioning=False)
        sync_mount_table("//tmp/t")

        def reshard(pivots):
            sync_unmount_table("//tmp/t")
            sync_reshard_table("//tmp/t", pivots)
            sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": str(i)} for i in range(3)]
        insert_rows("//tmp/t", rows)
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)

        reshard([[], [1]])
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)

        reshard([[], [1], [2]])
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)

        reshard([[]])
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)

    @authors("ifsmirnov", "savrus")
    def test_reshard_with_uncovered_chunk(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        set("//tmp/t/@min_data_ttl", 0)
        sync_mount_table("//tmp/t")
        rows = [{"key": i, "value": str(i)} for i in range(3)]
        insert_rows("//tmp/t", rows)
        sync_unmount_table("//tmp/t")

        chunk_id = get_first_chunk_id("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [1], [2]])

        def get_tablet_chunk_lists():
            return get("#{0}/@child_ids".format(get("//tmp/t/@chunk_list_id")))

        mount_table("//tmp/t", first_tablet_index=1, last_tablet_index=1)
        wait(lambda: get("//tmp/t/@tablets/1/state") == "mounted")
        delete_rows("//tmp/t", [{"key": 1}])
        sync_unmount_table("//tmp/t")

        set("//tmp/t/@forced_compaction_revision", 1)
        mount_table("//tmp/t", first_tablet_index=1, last_tablet_index=1)
        wait(lambda: get("//tmp/t/@tablets/1/state") == "mounted")
        tablet_chunk_lists = get_tablet_chunk_lists()
        wait(lambda: chunk_id not in get("#{0}/@child_ids".format(tablet_chunk_lists[1])))

        sync_unmount_table("//tmp/t")

        def get_chunk_under_chunk_view(chunk_view_id):
            return get("#{0}/@chunk_id".format(chunk_view_id))

        tablet_chunk_lists = get_tablet_chunk_lists()
        assert get_chunk_under_chunk_view(get("#{0}/@child_ids/0".format(tablet_chunk_lists[0]))) == chunk_id
        assert chunk_id not in get("#{0}/@child_ids".format(tablet_chunk_lists[1]))
        assert get_chunk_under_chunk_view(get("#{0}/@child_ids/0".format(tablet_chunk_lists[2]))) == chunk_id

        sync_reshard_table("//tmp/t", [[]])

        # Avoiding compaction.
        sync_mount_table("//tmp/t", freeze=True)
        assert list(lookup_rows("//tmp/t", [{"key": i} for i in range(3)])) == [
            {"key": i, "value": str(i)} for i in (0, 2)
        ]

    @authors("ifsmirnov")
    def test_reshard_uniform(self):
        create_dynamic_table("//tmp/t1", schema=[
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"}
        ])
        reshard_table("//tmp/t1", 2, uniform=True)
        assert get("//tmp/t1/@pivot_keys") == [[], [0]]
        reshard_table("//tmp/t1", 5, uniform=True)
        assert get("//tmp/t1/@pivot_keys") == [
            [], [-5534023222112865485], [-1844674407370955162], [1844674407370955161], [5534023222112865484]
        ]

        create_dynamic_table("//tmp/t2", schema=[
            {"name": "hash", "type": "uint64", "sort_order": "ascending", "expression": "farm_hash(key)"},
            {"name": "key", "type": "string", "sort_order": "ascending"},
            {"name": "value", "type": "string"}
        ])
        reshard_table("//tmp/t2", 10, uniform=True)
        pivots = [p[0] for p in get("//tmp/t2/@pivot_keys")[1:]]
        assert pivots == [2**64 * i // 10 for i in range(1, 10)]

        create_dynamic_table("//tmp/t3", schema=[
            {"name": "key", "type": "double", "sort_order": "ascending"},
            {"name": "value", "type": "string"}
        ])
        with raises_yt_error():
            reshard_table("//tmp/t3", 10, uniform=True)

        create_dynamic_table("//tmp/t4", schema=[
            {"name": "key", "type": "int16", "sort_order": "ascending"},
            {"name": "value", "type": "string"}
        ])
        reshard_table("//tmp/t4", 5, uniform=True)
        assert get("//tmp/t4/@pivot_keys") == [[], [-19661], [-6554], [6553], [19660]]

    @authors("dgolear")
    @pytest.mark.parametrize(
        "expression, key_type, hash_type, tablet_count, pivots",
        [
            (
                "farm_hash(key) % 100",
                "string",
                "uint64",
                10,
                [[], [10], [20], [30], [40], [50], [60], [70], [80], [90]],
            ),
            ("farm_hash(key) % (100u)", "string", "uint64", 3, [[], [33], [66]]),
            ("farm_hash(key) % +100u", "string", "uint64", 2, [[], [2**63]]),
            ("farm_hash(key) % -10u", "string", "uint64", 2, [[], [2**63]]),
            ("farm_hash(key) % -10", "string", "uint64", 2, [[], [2**63]]),
            (
                "farm_hash(key) % (50u + 50u)",
                "string",
                "uint64",
                3,
                [[]] + [[2**64 * i // 3] for i in range(1, 3)],
            ),
            ("farm_hash(key) % 1u", "string", "uint64", 10, [[]]),
            ("farm_hash(key) % 4u", "string", "uint64", 10, [[], [1], [2], [3]]),
            ("farm_hash(key) % 18446744073709551615u", "string", "uint64", 2, [[], [9223372036854775807]]),
            ("farm_hash(key) % 18446744073709551615", "string", "uint64", 2, [[], [2**63]]),
            ("key % 10", "int64", "int64", 3, [[], [-3], [3]]),
            ("key % -10", "int64", "int64", 3, [[]] + [[-(2**63) + 2**64 * i // 3] for i in range(1, 3)]),
            ("key % -9223372036854775808", "int64", "int64", 2, [[], [0]]),
        ],
    )
    def test_reshard_uniform_modulo(self, expression, key_type, hash_type, tablet_count, pivots):
        create_dynamic_table(
            "//tmp/t",
            schema=[
                {"name": "hash", "type": hash_type, "sort_order": "ascending", "expression": expression},
                {"name": "key", "type": key_type, "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
        )
        reshard_table("//tmp/t", tablet_count, uniform=True)
        assert get("//tmp/t/@pivot_keys") == pivots

    @authors("dgolear")
    @pytest.mark.parametrize("key_type", ["int8", "uint64"])
    def test_reshard_uniform_uses_first_column_only(self, key_type):
        create_dynamic_table(
            "//tmp/t",
            schema=[
                {"name": "hash", "type": "uint64", "sort_order": "ascending", "expression": "farm_hash(key) % 4u"},
                {"name": "key", "type": key_type, "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
        )
        reshard_table("//tmp/t", 8, uniform=True)
        assert get("//tmp/t/@pivot_keys") == [[], [1], [2], [3]]

    @authors("dgolear")
    def test_reshard_uniform_small_integer_domain(self):
        create_dynamic_table(
            "//tmp/t",
            schema=[
                {"name": "key", "type": "uint8", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
        )
        reshard_table("//tmp/t", 300, uniform=True)
        assert get("//tmp/t/@pivot_keys") == [[]] + [[key] for key in range(1, 256)]

    @authors("ifsmirnov")
    def test_reshard_YT_20800(self):
        def _get_schema(key_column_count):
            return [
                {
                    "type": "boolean",
                    "name": "k" + str(i),
                    "sort_order": "ascending",
                } for i in range(key_column_count)
            ] + [
                {"type": "uint64", "name": "v1"},
                {"type": "uint64", "name": "v2"},
            ]

        sync_create_cells(1)
        self._create_simple_table(
            "//tmp/t",
            schema=_get_schema(2),
            mount_config={
                "enable_compaction_and_partitioning": False,
            })

        # Iteration 0
        sync_mount_table("//tmp/t")
        insert_rows(
            "//tmp/t",
            [
                {"k1": False, "v1": 0},
                {"k0": True, "k1": True, "v1": 50},
            ],
            update=True)
        assert (
            select_rows("* from [//tmp/t] order by k0, k1 limit 100") ==
            [
                {"k0": yson.YsonEntity(), "k1": False, "v1": 0, "v2": yson.YsonEntity()},
                {"k0": True, "k1": True, "v1": 50, "v2": yson.YsonEntity()},
            ])

        # Iteration 1
        sync_unmount_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [True]])
        alter_table("//tmp/t", schema=_get_schema(3))
        sync_mount_table("//tmp/t")

        insert_rows(
            "//tmp/t",
            [
                {"k0": True, "k1": True, "v2": 100},
            ],
            update=True)
        assert (
            select_rows("* from [//tmp/t] order by k0, k1, k2 limit 100") ==
            [
                {"k0": yson.YsonEntity(), "k1": False, "k2": yson.YsonEntity(), "v1": 0, "v2": yson.YsonEntity()},
                {"k0": True, "k1": True, "k2": yson.YsonEntity(), "v1": 50, "v2": 100},
            ])

        # Iteration 2
        sync_unmount_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [True, True, yson.YsonEntity()]])
        sync_mount_table("//tmp/t")
        assert (
            select_rows("* from [//tmp/t] order by k0, k1, k2 limit 100") ==
            [
                {"k0": yson.YsonEntity(), "k1": False, "k2": yson.YsonEntity(), "v1": 0, "v2": yson.YsonEntity()},
                {"k0": True, "k1": True, "k2": yson.YsonEntity(), "v1": 50, "v2": 100},
            ])

    @authors("max42", "savrus")
    def test_alter_table_fails(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")
        # We have to insert at least one row to the table because any
        # valid schema can be set for an empty table without any checks.
        insert_rows("//tmp/t", [{"key": 1, "value": "test"}])
        sync_unmount_table("//tmp/t")
        with raises_yt_error("Table schemas are incompatible"):
            alter_table(
                "//tmp/t",
                schema=[
                    {"name": "key1", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
            )
        with raises_yt_error("Table schemas are incompatible"):
            alter_table(
                "//tmp/t",
                schema=[
                    {"name": "key", "type": "uint64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
            )
        with raises_yt_error("Table schemas are incompatible"):
            alter_table(
                "//tmp/t",
                schema=[
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value1", "type": "string"},
                ],
            )

        self._create_table_with_computed_column("//tmp/t1")
        sync_mount_table("//tmp/t1")
        insert_rows("//tmp/t1", [{"key1": 1, "value": "test"}])
        sync_unmount_table("//tmp/t1")
        with raises_yt_error("Table schemas are incompatible"):
            alter_table(
                "//tmp/t1",
                schema=[
                    {"name": "key1", "type": "int64", "sort_order": "ascending"},
                    {"name": "key2", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
            )
        with raises_yt_error("Table schemas are incompatible"):
            alter_table(
                "//tmp/t1",
                schema=[
                    {
                        "name": "key1",
                        "type": "int64",
                        "expression": "key2 * 100 + 3",
                        "sort_order": "ascending",
                    },
                    {"name": "key2", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
            )
        with raises_yt_error("Table schemas are incompatible"):
            alter_table(
                "//tmp/t1",
                schema=[
                    {"name": "key1", "type": "int64", "sort_order": "ascending"},
                    {
                        "name": "key2",
                        "type": "int64",
                        "expression": "key1 * 100",
                        "sort_order": "ascending",
                    },
                    {"name": "value", "type": "string"},
                ],
            )
        with raises_yt_error("Table schemas are incompatible"):
            alter_table(
                "//tmp/t1",
                schema=[
                    {"name": "key1", "type": "int64", "sort_order": "ascending"},
                    {
                        "name": "key2",
                        "type": "int64",
                        "expression": "key1 * 100 + 3",
                        "sort_order": "ascending",
                    },
                    {
                        "name": "key3",
                        "type": "int64",
                        "expression": "key1 * 100 + 3",
                        "sort_order": "ascending",
                    },
                    {"name": "value", "type": "string"},
                ],
            )

        create(
            "table",
            "//tmp/t2",
            attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]},
        )
        with raises_yt_error("New table schema is not valid"):
            alter_table("//tmp/t2", dynamic=True)
        with raises_yt_error("Table schemas are incompatible"):
            alter_table(
                "//tmp/t2",
                schema=[
                    {"name": "key", "type": "any", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
            )
        with raises_yt_error("New table schema is not valid"):
            alter_table("//tmp/t2", dynamic=True)

    @authors("gritukan")
    def test_alter_key_column(self):
        old_schema = make_schema(
            [
                {
                    "name": "key",
                    "type": "int64",
                    "required": False,
                    "sort_order": "ascending",
                },
                {"name": "value", "type": "string", "required": False},
            ]
        )
        new_schema = make_schema(
            [
                {
                    "name": "key",
                    "type": "int64",
                    "required": False,
                    "sort_order": "ascending",
                },
                {
                    "name": "x",
                    "type": "int64",
                    "required": False,
                    "sort_order": "ascending",
                },
                {"name": "value", "type": "string", "required": False},
            ]
        )
        bad_schema_1 = make_schema(
            [
                {
                    "name": "x",
                    "type": "int64",
                    "required": False,
                    "sort_order": "ascending",
                },
                {
                    "name": "key",
                    "type": "int64",
                    "required": False,
                    "sort_order": "ascending",
                },
                {"name": "value", "type": "string", "required": False},
            ]
        )
        bad_schema_2 = make_schema(
            [
                {
                    "name": "key",
                    "type": "int64",
                    "required": False,
                    "sort_order": "ascending",
                },
                {"name": "value", "type": "string", "required": False},
                {
                    "name": "x",
                    "type": "int64",
                    "required": False,
                    "sort_order": "ascending",
                },
            ]
        )

        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1, "value": "1"}])
        insert_rows("//tmp/t", [{"key": 2, "value": "2"}])
        sync_unmount_table("//tmp/t")

        with raises_yt_error("Table schemas are incompatible"):
            alter_table("//tmp/t", schema=bad_schema_1)

        with raises_yt_error("New table schema is not valid"):
            alter_table("//tmp/t", schema=bad_schema_2)

        alter_table("//tmp/t", schema=new_schema)

        sync_mount_table("//tmp/t")
        assert read_table("//tmp/t") == [
            {"key": 1, "value": "1", "x": yson.YsonEntity()},
            {"key": 2, "value": "2", "x": yson.YsonEntity()},
        ]
        sync_unmount_table("//tmp/t")

        with raises_yt_error("Table schemas are incompatible"):
            alter_table("//tmp/t", schema=old_schema)


class TestSortedDynamicTablesCopyReshardMulticell(TestSortedDynamicTablesCopyReshard):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestSortedDynamicTablesCopyReshardRpcProxy(TestSortedDynamicTablesCopyReshard):
    ENABLE_MULTIDAEMON = True
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True


class TestSortedDynamicTablesCopyReshardPortal(TestSortedDynamicTablesCopyReshardMulticell):
    ENABLE_MULTIDAEMON = True
    ENABLE_TMP_PORTAL = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestSortedDynamicTablesCopyReshardSequoia(TestSortedDynamicTablesCopyReshardMulticell):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host", "sequoia_node_host"]},
    }


class TestUpdateTabletStoresThrottling(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 4
    NUM_NODES = 2
    NUM_TEST_PARTITIONS = 5

    DELTA_NODE_CONFIG = {
        "tablet_node": {
            "slot_scan_period": 1000,
            "resource_limits": {
                "slots": 2,
            },
        },
    }

    def _get_external_cell_tags(self):
        if self.NUM_SECONDARY_MASTER_CELLS > 0:
            return [11 + i for i in range(self.NUM_SECONDARY_MASTER_CELLS)]
        return [None]

    def _get_throttler_config(self, bottleneck, rate=1):
        match bottleneck:
            case "total":
                return {"throttler": {"limit": rate}}
            case "bundle":
                return {"bundle_limit": rate, "regular_relative_limit": 1., "flush_relative_limit": 1.}
            case "regular":
                return {"bundle_limit": 1000, "regular_relative_limit": rate / 1000}
            case "flush":
                return {"bundle_limit": 1000, "flush_relative_limit": rate / 1000}
            case "bundle_config_bundle":
                return {
                    "regular_relative_limit": 1.,
                    "bundles": {"default": {"bundle_limit": rate}},
                }
            case "bundle_config_regular":
                return {
                    "bundle_limit": 1000,
                    "bundles": {"default": {"regular_relative_limit": rate / 1000}},
                }
            case _:
                assert False

    def _create_table(self, path, with_hunks, external_cell_tag):
        attributes = {}

        if with_hunks:
            attributes["schema"] = [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string", "max_inline_hunk_size": 10},
            ]

        if external_cell_tag is not None:
            attributes["external_cell_tag"] = external_cell_tag

        self._create_simple_table(path, dynamic_store_auto_flush_period=None, **attributes)
        set(f"{path}/@replication_factor", 1)

    def _make_rows(self, keys, with_hunks):
        suffix = "x" * 20 if with_hunks else ""
        return [{"key": key, "value": f"value{key}{suffix}"} for key in keys]

    def _check_throttling(self, tables, get_new_count, total_count, duration, store_cost, rate=1):
        expected_new_count = duration * rate // store_cost

        time.sleep(duration)

        for path in tables:
            new_count = get_new_count(path)
            assert new_count > expected_new_count * 0.5
            assert new_count < expected_new_count * 1.5

        for path in tables:
            wait(lambda: get_new_count(path) == total_count)

    @authors("alexelexa")
    @pytest.mark.parametrize("cell_count", [1, 4])
    @pytest.mark.parametrize("bottleneck", ["total", "bundle", "regular", "bundle_config_bundle", "bundle_config_regular"])
    @pytest.mark.parametrize("with_hunks", [False, True])
    def test_compaction_throttling(self, bottleneck, cell_count, with_hunks):
        sync_create_cells(cell_count)

        # A store costs one unit at the node (the input store) and one at the master (the
        # output store); with hunks the master charges one more for the output hunk chunk.
        store_cost = 3 if with_hunks else 2

        duration = 12

        # Twice the work that fits the measured window, so that it never runs out of stores.
        chunk_count = max(cell_count, 2 * duration // store_cost)

        external_cell_tags = self._get_external_cell_tags()
        tables = [f"//tmp/t{i}" for i in range(len(external_cell_tags))]
        for path, external_cell_tag in zip(tables, external_cell_tags):
            self._create_table(path, with_hunks, external_cell_tag)

            sync_reshard_table(path, [[]] + [[i * 1000] for i in range(1, chunk_count)])
            sync_mount_table(path)
            insert_rows(path, self._make_rows([i * 1000 for i in range(chunk_count)], with_hunks))
            sync_unmount_table(path)

        update_nodes_dynamic_config({
            "tablet_node": {
                "global_stores_update_throttler": {
                    "enable": True,
                },
                # Sweeps of the compacted hunk chunks are throttled separately.
                "hunk_chunk_sweeper": {
                    "enable": False,
                },
            },
        })

        set("//sys/@config/tablet_manager/stores_update_throttler", self._get_throttler_config(bottleneck))

        old_chunk_ids = {}
        for path in tables:
            chunk_ids = builtins.set(self._get_store_chunk_ids(path))
            assert chunk_count == len(chunk_ids)
            old_chunk_ids[path] = chunk_ids

        for path in tables:
            set(f"{path}/@forced_compaction_revision", 1)
            if with_hunks:
                set(f"{path}/@forced_hunk_compaction_revision", 1)
            sync_mount_table(path)

        self._check_throttling(
            tables,
            lambda path: chunk_count - len(old_chunk_ids[path].intersection(get(f"{path}/@chunk_ids"))),
            chunk_count,
            duration,
            store_cost)

    @authors("alexelexa")
    @pytest.mark.parametrize("bottleneck", ["total", "bundle", "regular"])
    def test_hunk_chunk_sweep_throttling(self, bottleneck):
        sync_create_cells(1)

        rate = 2
        set("//sys/@config/tablet_manager/stores_update_throttler", self._get_throttler_config(bottleneck, rate))

        tablet_count = 20
        path = "//tmp/t"
        hunk_chunk_count_path = f"{path}/@hunk_reference_statistics/hunk_chunk_count"
        self._create_table(path, with_hunks=True, external_cell_tag=self._get_external_cell_tags()[0])

        sync_reshard_table(path, [[]] + [[i * 1000] for i in range(1, tablet_count)])
        sync_mount_table(path)
        insert_rows(path, self._make_rows([i * 1000 for i in range(tablet_count)], with_hunks=True))
        sync_unmount_table(path)

        assert get(hunk_chunk_count_path) == tablet_count

        update_nodes_dynamic_config({
            "tablet_node": {
                "hunk_chunk_sweeper": {
                    "enable": False,
                },
            },
        })

        set(f"{path}/@forced_compaction_revision", 1)
        set(f"{path}/@forced_hunk_compaction_revision", 1)
        sync_mount_table(path)

        wait(lambda: get(hunk_chunk_count_path) == 2 * tablet_count)

        address = get_tablet_leader_address(get(f"{path}/@tablets/0/tablet_id"))
        swept_counter = profiler_factory().at_node(address).counter(
            "tablet_node/hunk_chunk_sweeper/swept_hunk_chunk_count")

        update_nodes_dynamic_config({
            "tablet_node": {
                "global_stores_update_throttler": {
                    "enable": True,
                    "enable_sweep": True,
                },
                "hunk_chunk_sweeper": {
                    "enable": True,
                },
            },
        })

        # A swept hunk chunk costs one unit at the node; the master charges nothing since
        # nothing is attached.
        self._check_throttling(
            [path],
            lambda _: swept_counter.get_delta(),
            tablet_count,
            duration=5,
            store_cost=1,
            rate=rate)

        wait(lambda: get(hunk_chunk_count_path) == tablet_count)

    @authors("alexelexa")
    @pytest.mark.parametrize("bottleneck", ["total", "bundle", "flush"])
    @pytest.mark.parametrize("with_hunks", [False, True])
    def test_flush_throttling(self, bottleneck, with_hunks):
        sync_create_cells(1)

        store_cost = 3 if with_hunks else 2
        rate = 2 * store_cost

        duration = 5

        # Twice the work that fits the measured window, so that it never runs out of stores.
        tablet_count = 2 * duration * rate // store_cost

        set("//sys/@config/tablet_manager/stores_update_throttler", self._get_throttler_config(bottleneck, rate))

        self._create_table("//tmp/t", with_hunks=with_hunks, external_cell_tag=self._get_external_cell_tags()[0])

        sync_reshard_table("//tmp/t", [[]] + [[i * 1000] for i in range(1, tablet_count)])
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", self._make_rows([i * 1000 for i in range(tablet_count)], with_hunks=with_hunks))

        update_nodes_dynamic_config({
            "tablet_node": {
                "store_flusher": {
                    "enable": False,
                },
            },
        })

        tablet_ids = [tablet["tablet_id"] for tablet in get("//tmp/t/@tablets")]
        address = get_tablet_leader_address(tablet_ids[0])

        # Freezing rotates the active store of every tablet, and the flush is held back by the
        # disabled flusher, so each tablet ends up with exactly one passive dynamic store.
        freeze_table("//tmp/t")

        def _get_passive_store_count():
            count = 0
            for tablet_id in tablet_ids:
                orchid = self._find_tablet_orchid(address, tablet_id)
                count += sum(
                    store["store_state"] == "passive_dynamic"
                    for store in orchid["eden"]["stores"].values())
            return count

        wait(lambda: _get_passive_store_count() == tablet_count)

        flush_counter = profiler_factory().at_node(address).counter("tablet_node/store_flusher/scheduled_store_flushes")

        update_nodes_dynamic_config({
            "tablet_node": {
                "global_stores_update_throttler": {
                    "enable": True,
                    "enable_flush": True,
                },
                "store_flusher": {
                    "enable": True,
                },
            },
        })

        self._check_throttling(
            ["//tmp/t"],
            lambda _: flush_counter.get_delta(),
            tablet_count,
            duration,
            store_cost,
            rate)

        wait_for_tablet_state("//tmp/t", "frozen")


class TestUpdateTabletStoresThrottlingMulticell(TestUpdateTabletStoresThrottling):
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }
