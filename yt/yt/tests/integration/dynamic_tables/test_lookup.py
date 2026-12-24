from .test_sorted_dynamic_tables import TestSortedDynamicTablesBase

from yt_dynamic_tables_base import map_in_parallel

from yt.sequoia_tools.descriptors import DESCRIPTORS

from yt_env_setup import is_sanitizer_build, Restarter, NODES_SERVICE

from yt_helpers import profiler_factory

from yt_sequoia_helpers import select_rows_from_ground

from yt_commands import (
    authors, print_debug, select_rows, wait, create, ls, get, set, remove, exists, copy, insert_rows,
    lookup_rows, delete_rows, create_dynamic_table, generate_uuid,
    alter_table, read_table, write_table, remount_table, generate_timestamp,
    sync_create_cells, sync_mount_table, sync_unmount_table, sync_freeze_table, sync_reshard_table,
    sync_flush_table, sync_compact_table, update_nodes_dynamic_config, set_node_banned,
    get_cell_leader_address, get_tablet_leader_address, WaitFailed, raises_yt_error,
    wait_for_cells, build_snapshot, sort, merge, create_tablet_cell_bundle,
    AsyncLastCommittedTimestamp, create_user, make_ace, enable_local_throttling,
    get_job_spec, with_breakpoint, wait_breakpoint, release_breakpoint, map as map_operation)

from yt_type_helpers import make_schema

import yt_error_codes

from yt.environment.helpers import assert_items_equal
from yt.common import YtError
import yt.yson as yson

from yt_driver_bindings import Driver

import pytest

from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from random import randint, choice, sample, shuffle
import random
import time

################################################################################


class TestLookup(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 2
    NUM_SCHEDULERS = 1

    @authors("savrus")
    def test_lookup_repeated_keys(self):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": str(i)} for i in range(10)]
        insert_rows("//tmp/t", rows)

        keys = [{"key": i % 2} for i in range(10)]
        expected = [{"key": i % 2, "value": str(i % 2)} for i in range(10)]
        assert lookup_rows("//tmp/t", keys) == expected

        expected = [{"value": str(i % 2)} for i in range(10)]
        assert lookup_rows("//tmp/t", keys, column_names=["value"]) == expected

    @authors("ifsmirnov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_lookup_versioned(self, optimize_for):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t", optimize_for=optimize_for)
        sync_mount_table("//tmp/t")

        for prefix in ["a", "b"]:
            rows = [{"key": i, "value": prefix + ":" + str(i)} for i in range(10)]
            insert_rows("//tmp/t", rows)
            generate_timestamp()

        keys = [{"key": i} for i in range(10)]
        actual = lookup_rows("//tmp/t", keys, versioned=True)

        assert len(actual) == len(keys)

        for i, key in enumerate(keys):
            row = actual[i]
            assert "write_timestamps" in row.attributes
            assert len(row.attributes["write_timestamps"]) == 2
            assert "delete_timestamps" in row.attributes
            assert row["key"] == key["key"]
            assert len(row["value"]) == 2
            assert "%s" % row["value"][0] == "b:" + str(key["key"])
            assert "%s" % row["value"][1] == "a:" + str(key["key"])

    @authors("lukyan")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_lookup_versioned_composite(self, optimize_for):
        sync_create_cells(1)

        int64_list = {"type_name": "list", "item": "int64"}
        optional_int64_list = {"type_name": "optional", "item": int64_list}

        create_dynamic_table("//tmp/t", schema=[
            {"name": "k1", "type": "int64", "sort_order": "ascending"},
            {"name": "k2", "type_v3": int64_list, "sort_order": "ascending"},
            {"name": "v1", "type_v3": int64_list},
            {"name": "v2", "type_v3": optional_int64_list},
        ])

        sync_mount_table("//tmp/t")

        insert_rows(
            "//tmp/t",
            [
                {"k1": 1, "k2": [1, 2], "v1": [1, 2], "v2": [1, 2]},
            ]
        )

        lookup_rows("//tmp/t", [{"k1": 1, "k2": [1, 2]}], versioned=True)

    @authors("ifsmirnov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_lookup_versioned_YT_6800(self, optimize_for):
        sync_create_cells(1)

        self._create_simple_table(
            "//tmp/t",
            min_data_versions=0,
            min_data_ttl=0,
            max_data_versions=1,
            max_data_ttl=1000000,
            optimize_for=optimize_for,
        )
        sync_mount_table("//tmp/t")

        for prefix in ["a", "b", "c"]:
            rows = [{"key": i, "value": prefix + ":" + str(i)} for i in range(10)]
            insert_rows("//tmp/t", rows)
            generate_timestamp()

        keys = [{"key": i} for i in range(10)]
        actual = lookup_rows("//tmp/t", keys, versioned=True)

        assert len(actual) == len(keys)

        for i, key in enumerate(keys):
            row = actual[i]
            assert "write_timestamps" in row.attributes
            assert len(row.attributes["write_timestamps"]) == 3
            assert "delete_timestamps" in row.attributes
            assert row["key"] == key["key"]
            assert len(row["value"]) == 3
            assert "%s" % row["value"][0] == "c:" + str(key["key"])
            assert "%s" % row["value"][1] == "b:" + str(key["key"])
            assert "%s" % row["value"][2] == "a:" + str(key["key"])

    @authors("savrus")
    @pytest.mark.parametrize("optimize_for, enable_hash_chunk_index", [
        ("lookup", "hash_index"),
        ("scan", None),
        ("lookup", None),
    ])
    def test_lookup_versioned_filter(self, optimize_for, enable_hash_chunk_index):
        sync_create_cells(1)
        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value1", "type": "string"},
            {"name": "value2", "type": "string"},
        ]
        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": optimize_for,
                "schema": schema,
            },
        )

        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 0, "value1": "0"}], update=True)
        keys = [{"key": 0}]
        full_row = lookup_rows("//tmp/t", keys, versioned=True)[0]

        def _check(row):
            assert row.attributes["write_timestamps"] == full_row.attributes["write_timestamps"]
            assert row.attributes["delete_timestamps"] == full_row.attributes["delete_timestamps"]
            assert len(row) == 0

        actual = lookup_rows("//tmp/t", keys, column_names=["value2"], versioned=True)
        _check(actual[0])

        sync_flush_table("//tmp/t")

        actual = lookup_rows("//tmp/t", keys, column_names=["value2"], versioned=True)
        _check(actual[0])

    @authors("savrus")
    def test_lookup_versioned_column_filter_order(self):
        sync_create_cells(1)

        create_dynamic_table("//tmp/t", schema=[
            {"name": "k0", "type": "int64", "sort_order": "ascending"},
            {"name": "k1", "type": "int64", "sort_order": "ascending"},
            {"name": "k2", "type": "int64", "sort_order": "ascending"},
            {"name": "v", "type": "int64"},
        ])
        sync_mount_table("//tmp/t")

        key = {"k0": 10, "k1": 11, "k2": 12}
        insert_rows("//tmp/t", [{**key, "v": 13}])

        valid_column_names = [
            ["v"],
            ["k2", "v"],
            ["k2", "k0", "v"],
            ["k2", "k0", "k1", "v"],
        ]
        for column_names in valid_column_names:
            row = lookup_rows(
                "//tmp/t",
                [key],
                column_names=column_names,
                versioned=True,
            )[0]
            assert sorted(row.keys()) == sorted(column_names)
            for column_name in column_names:
                if column_name == "v":
                    assert int(row[column_name][0]) == 13
                else:
                    assert row[column_name] == key[column_name]

        invalid_column_names = [
            ["v", "k2"],
            ["v", "k2", "k0"],
            ["k2", "v", "k0"],
            ["v", "k2", "k0", "k1"],
            ["k2", "v", "k0", "k1"],
            ["k2", "k0", "v", "k1"],
        ]
        for column_names in invalid_column_names:
            with raises_yt_error("Key columns must precede value columns in versioned lookup column filter"):
                lookup_rows("//tmp/t", [key], column_names=column_names, versioned=True)

    @authors("savrus")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_lookup_versioned_filter_alter(self, optimize_for):
        sync_create_cells(1)
        schema1 = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value1", "type": "string"},
        ]
        schema2 = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value1", "type": "string"},
            {"name": "value2", "type": "string"},
        ]
        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": optimize_for,
                "schema": schema1,
            },
        )

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 0, "value1": "0"}], update=True)
        keys = [{"key": 0}]
        full_row = lookup_rows("//tmp/t", keys, versioned=True)[0]
        sync_unmount_table("//tmp/t")
        alter_table("//tmp/t", schema=schema2)
        sync_mount_table("//tmp/t")
        row = lookup_rows("//tmp/t", keys, column_names=["value2"], versioned=True)[0]
        assert row.attributes["write_timestamps"] == full_row.attributes["write_timestamps"]
        assert row.attributes["delete_timestamps"] == full_row.attributes["delete_timestamps"]
        assert len(row) == 0

    @authors("savrus")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_lookup_versioned_retention(self, optimize_for):
        sync_create_cells(1)
        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value1", "type": "string"},
            {"name": "value2", "type": "string"},
            {"name": "value3", "type": "string"},
        ]
        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": optimize_for,
                "schema": schema,
            },
        )

        sync_mount_table("//tmp/t")
        for i in range(10):
            insert_rows("//tmp/t", [{"key": 0, "value1": str(i)}], update=True)
            insert_rows("//tmp/t", [{"key": 0, "value2": str(i)}], update=True)
        keys = [{"key": 0}]

        retention_config = {
            "min_data_ttl": 0,
            "max_data_ttl": 1000 * 60 * 10,
            "min_data_versions": 1,
            "max_data_versions": 1,
        }

        full_row = lookup_rows("//tmp/t", keys, versioned=True, retention_config=retention_config)[0]
        assert len(full_row.attributes["write_timestamps"]) == 2
        assert len(full_row.attributes["delete_timestamps"]) == 0
        assert len(full_row) == 3

        def _check(row):
            assert row.attributes["write_timestamps"] == full_row.attributes["write_timestamps"]
            assert row.attributes["delete_timestamps"] == full_row.attributes["delete_timestamps"]
            assert len(row) == 0

        actual = lookup_rows(
            "//tmp/t",
            keys,
            column_names=["value3"],
            versioned=True,
            retention_config=retention_config,
        )
        _check(actual[0])

        sync_flush_table("//tmp/t")

        actual = lookup_rows(
            "//tmp/t",
            keys,
            column_names=["value3"],
            versioned=True,
            retention_config=retention_config,
        )
        _check(actual[0])

    @authors("ifsmirnov")
    # Omit (in_memory_mode=none, optimize_for=lookup) and (enable_hash_chunk_index=True, optimize_for=scan).
    @pytest.mark.parametrize("optimize_for, enable_hash_chunk_index, in_memory_mode", [
        ("lookup", "hash_index", "uncompressed"),
        ("scan", None, "none"),
        ("scan", None, "uncompressed"),
        ("lookup", None, "uncompressed"),
    ])
    def test_stress_versioned_lookup(self, optimize_for, enable_hash_chunk_index, in_memory_mode):
        # This test checks that versioned lookup gives the same result for scan and lookup versioned formats.
        if self.USE_SEQUOIA:
            pytest.skip("Test is too long and has no sequoia specifics")

        random.seed(12345)

        schema = [
            {"name": "k1", "type": "int64", "sort_order": "ascending"},
            {"name": "k2", "type": "int64", "sort_order": "ascending"},
            {"name": "v1", "type": "int64"},
            {"name": "v2", "type": "int64"},
            {"name": "v3", "type": "int64"},
        ]

        delete_probability = 20  # percent
        value_probability = 70  # percent
        read_iters = 50
        lookup_iters = 50

        timestamps = []

        def _random_write(table, keys):
            for key in keys:
                for v in "v1", "v2", "v3":
                    if random.randint(0, 99) < value_probability:
                        key.update({v: random.randint(1, 10)})
            insert_rows(table, keys)

        def _random_key():
            return {"k1": random.randint(1, 10), "k2": random.randint(1, 10)}

        sync_create_cells(1)
        self._create_simple_table("//tmp/expected", schema=schema, optimize_for="lookup")
        sync_mount_table("//tmp/expected")

        for _ in range(read_iters):
            keys = [_random_key() for _ in range(5)]
            if random.randint(0, 99) < delete_probability:
                delete_rows("//tmp/expected", keys)
            else:
                _random_write("//tmp/expected", keys)
            timestamps += [generate_timestamp()]

        sync_unmount_table("//tmp/expected")
        copy("//tmp/expected", "//tmp/actual")
        set("//tmp/actual/@optimize_for", optimize_for)
        set("//tmp/actual/@in_memory_mode", in_memory_mode)
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/actual")
        sync_mount_table("//tmp/expected")
        sync_compact_table("//tmp/actual")

        def _lookup(request):
            table, keys, versioned, timestamp = request
            return lookup_rows(table, keys, versioned=versioned, timestamp=timestamp)

        with ThreadPoolExecutor(max_workers=4) as executor:
            for _ in range(lookup_iters):
                keys = [_random_key() for _ in range(5)]
                ts = random.choice(timestamps)
                requests = [
                    (table, keys, versioned, ts)
                    for versioned in (True, False)
                    for table in ("//tmp/expected", "//tmp/actual")
                ]
                expected_versioned, actual_versioned, expected, actual = executor.map(_lookup, requests)
                assert expected_versioned == actual_versioned
                assert expected == actual

    @authors("ifsmirnov")
    def test_versioned_lookup_dynamic_store(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        set("//tmp/t/@enable_store_rotation", False)
        sync_mount_table("//tmp/t")

        timestamps = [generate_timestamp()]

        insert_rows("//tmp/t", [{"key": 1, "value": "a"}])
        timestamps += [lookup_rows("//tmp/t", [{"key": 1}], versioned=True)[0].attributes["write_timestamps"][0]]
        timestamps += [generate_timestamp()]

        delete_rows("//tmp/t", [{"key": 1}])
        timestamps += [lookup_rows("//tmp/t", [{"key": 1}], versioned=True)[0].attributes["delete_timestamps"][0]]
        timestamps += [generate_timestamp()]

        insert_rows("//tmp/t", [{"key": 1, "value": "b"}])
        timestamps += [lookup_rows("//tmp/t", [{"key": 1}], versioned=True)[0].attributes["write_timestamps"][0]]
        timestamps += [generate_timestamp()]

        delete_rows("//tmp/t", [{"key": 1}])
        timestamps += [lookup_rows("//tmp/t", [{"key": 1}], versioned=True)[0].attributes["delete_timestamps"][0]]
        timestamps += [generate_timestamp()]

        assert timestamps == sorted(timestamps)

        # Check one lookup explicitly.
        result = lookup_rows("//tmp/t", [{"key": 1}], versioned=True, timestamp=timestamps[6])[0]
        assert result.attributes["write_timestamps"] == [timestamps[5], timestamps[1]]
        assert result.attributes["delete_timestamps"] == [timestamps[3]]
        value = result["value"]
        assert len(value) == 2
        assert value[0].attributes["timestamp"] == timestamps[5]
        assert str(value[0]) == "b"
        assert value[1].attributes["timestamp"] == timestamps[1]
        assert str(value[1]) == "a"

        # Check all lookups against chunk stores.
        actual = [lookup_rows("//tmp/t", [{"key": 1}], versioned=True, timestamp=ts) for ts in timestamps]

        set("//tmp/t/@enable_store_rotation", True)
        remount_table("//tmp/t")
        sync_freeze_table("//tmp/t")

        expected = [lookup_rows("//tmp/t", [{"key": 1}], versioned=True, timestamp=ts) for ts in timestamps]

        assert expected == actual

    @authors("ifsmirnov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_versioned_lookup_unversioned_chunks(self, optimize_for):
        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "v1", "type": "int64"},
            {"name": "v2", "type": "int64"},
        ]

        create(
            "table",
            "//tmp/t",
            attributes={
                "schema": make_schema(schema, strict=True, unique_keys=True),
                "optimize_for": optimize_for,
            },
        )

        timestamps = [generate_timestamp()]
        write_table("//tmp/t", [{"key": 0}])
        timestamps += [generate_timestamp()]
        write_table(
            "<append=true>//tmp/t",
            [{"key": 1, "v1": 1}, {"key": 2, "v2": 2}],
            append=True,
        )
        timestamps += [generate_timestamp()]
        write_table("<append=true>//tmp/t", [{"key": 3, "v1": 3, "v2": 4}], append=True)
        timestamps += [generate_timestamp()]

        assert len(read_table("//tmp/t"))

        sync_create_cells(1)
        alter_table("//tmp/t", dynamic=True)
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        sync_mount_table("//tmp/t")

        def _check(expected, actual):
            assert len(expected) == len(actual)
            for row in actual:
                key = row["key"]
                if row.attributes["write_timestamps"]:
                    assert key in expected
                    for column in "v1", "v2":
                        values = row.get(column)
                        if values is None:
                            assert column not in expected[key]
                            continue
                        assert len(values) == 1
                        if type(values[0]) is yson.YsonEntity:
                            assert column not in expected[key]
                        else:
                            assert int(values[0]) == expected[key][column]
                else:
                    assert key not in expected

        expected = {}
        keys = [{"key": i} for i in range(4)]

        actual = lookup_rows("//tmp/t", keys, versioned=True, timestamp=timestamps.pop(0))
        _check(expected, actual)

        expected[0] = {}
        actual = lookup_rows("//tmp/t", keys, versioned=True, timestamp=timestamps.pop(0))
        _check(expected, actual)

        expected[1] = {"v1": 1}
        expected[2] = {"v2": 2}
        actual = lookup_rows("//tmp/t", keys, versioned=True, timestamp=timestamps.pop(0))
        _check(expected, actual)

        expected[3] = {"v1": 3, "v2": 4}
        actual = lookup_rows("//tmp/t", keys, versioned=True, timestamp=timestamps.pop(0))
        _check(expected, actual)

    @authors("ifsmirnov")
    def test_versioned_lookup_early_timestamp(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        set("//tmp/t/@enable_store_rotation", False)
        sync_mount_table("//tmp/t")

        ts = generate_timestamp()
        insert_rows("//tmp/t", [{"key": 1, "value": "a"}])

        assert lookup_rows("//tmp/t", [{"key": 1}], versioned=True, timestamp=ts) == []

        set("//tmp/t/@enable_store_rotation", True)
        remount_table("//tmp/t")
        sync_flush_table("//tmp/t")

        assert lookup_rows("//tmp/t", [{"key": 1}], versioned=True, timestamp=ts) == []

    @authors("ifsmirnov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_versioned_lookup_early_timestamp_after_alter(self, optimize_for):
        sync_create_cells(1)

        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]

        create(
            "table",
            "//tmp/t",
            attributes={
                "schema": make_schema(schema, strict=True, unique_keys=True),
                "optimize_for": optimize_for,
            },
        )

        ts0 = generate_timestamp()
        write_table("//tmp/t", [{"key": 1, "value": "a"}])
        ts1 = generate_timestamp()

        alter_table("//tmp/t", dynamic=True)
        sync_mount_table("//tmp/t")

        assert lookup_rows("//tmp/t", [{"key": 1}], versioned=True, timestamp=ts0) == []
        assert len(lookup_rows("//tmp/t", [{"key": 1}], versioned=True, timestamp=ts1)) == 1

    @authors("savrus")
    @pytest.mark.parametrize("optimize_for, enable_hash_chunk_index", [
        ("lookup", "hash_index"),
        ("scan", None),
        ("lookup", None),
    ])
    def test_lookup_from_chunks(self, optimize_for, enable_hash_chunk_index):
        sync_create_cells(1)
        self._create_simple_table(
            "//tmp/t",
            optimize_for=optimize_for)

        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")

        pivots = [[]] + [[x] for x in range(100, 1000, 100)]
        sync_reshard_table("//tmp/t", pivots)
        assert self._get_pivot_keys("//tmp/t") == pivots

        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": str(i)} for i in range(0, 1000, 2)]
        insert_rows("//tmp/t", rows)

        sync_unmount_table("//tmp/t")
        sync_mount_table("//tmp/t")

        actual = lookup_rows("//tmp/t", [{"key": i} for i in range(0, 1000)])
        assert_items_equal(actual, rows)

        rows = [{"key": i, "value": str(i)} for i in range(1, 1000, 2)]
        insert_rows("//tmp/t", rows)

        sync_unmount_table("//tmp/t")
        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": str(i)} for i in range(0, 1000)]
        actual = lookup_rows("//tmp/t", [{"key": i} for i in range(0, 1000)])
        assert_items_equal(actual, rows)

        for tablet in range(10):
            path = "//tmp/t/@tablets/{0}/performance_counters/static_chunk_row_lookup_count".format(tablet)
            wait(lambda: get(path) > 0)
            assert get(path) == 100

    @authors("ifsmirnov")
    def test_lookup_rich_ypath(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")

        assert list(lookup_rows("//tmp/t", [{"key": 1}])) == []
        with raises_yt_error("Ranges cannot be specified"):
            lookup_rows("//tmp/t[1:2]", [{"key": 1}])
        with raises_yt_error("Columns cannot be specified with table path"):
            lookup_rows("//tmp/t{key}", [{"key": 1}])

    @authors("ifsmirnov")
    def test_lookup_from_multiple_nodes(self):
        cells_per_node = 4
        # Let some nodes be only partially occupied.
        cell_count = cells_per_node * self.NUM_NODES - self.NUM_NODES // 2
        sync_create_cells(cell_count)

        random.seed(1234)

        tablet_count = int(cell_count * 2.5)
        key_count = 1000
        pivot_keys = [[]] + [[k] for k in sorted(random.sample(list(range(1, key_count)), tablet_count - 1))]
        self._create_simple_table("//tmp/t", pivot_keys=pivot_keys)
        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": str(i)} for i in range(key_count)]
        keys = [{"key": i} for i in range(key_count)]

        insert_rows("//tmp/t", rows)
        assert lookup_rows("//tmp/t", keys) == rows

    @authors("akozhikhov")
    def test_hedging_manager_sensors(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t", chunk_reader={
            "hedging_manager": {
                "secondary_request_ratio": 0.5,
                "max_hedging_delay": 0,
            },
            "prefer_local_replicas": False,
            "use_block_cache": False,
            "use_uncompressed_block_cache": False,
        })
        sync_mount_table("//tmp/t")

        request_counter = self._init_tablet_sensor(
            "//tmp/t",
            "hedging_manager/primary_request_count")

        keys = [{"key": i} for i in range(10)]
        rows = [{"key": i, "value": str(i)} for i in range(10)]

        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")
        assert lookup_rows("//tmp/t", keys) == rows

        time.sleep(1)

        assert lookup_rows("//tmp/t", keys) == rows

        wait(lambda: request_counter.get_delta() > 0)

    @authors("akozhikhov")
    @pytest.mark.parametrize("query_type", ["lookup", "select"])
    def test_lookup_row_count_sensors(self, query_type):
        table_path = f"//tmp/{generate_uuid()}"
        sync_create_cells(1)
        self._create_simple_table(table_path)
        sync_mount_table(table_path)

        row_count_sensor = self._init_tablet_sensor(
            table_path,
            f"{query_type}/row_count",
            fixed_tags={"table_path": table_path})
        missing_row_count_sensor = self._init_tablet_sensor(
            table_path,
            f"{query_type}/missing_row_count",
            fixed_tags={"table_path": table_path})
        unmerged_row_count_sensor = self._init_tablet_sensor(
            table_path,
            f"{query_type}/unmerged_row_count",
            fixed_tags={"table_path": table_path})

        insert_rows(table_path, [{"key": 0, "value": "0"}, {"key": 2, "value": "2"}])
        sync_flush_table(table_path)

        insert_rows(table_path, [{"key": 1, "value": "1"}, {"key": 2, "value": "22"}])

        if query_type == "lookup":
            rows = lookup_rows(table_path, [{"key": 0}, {"key": 1}, {"key": 2}, {"key": 3}])
        else:
            rows = select_rows(f"* from [{table_path}] where key in (0, 1, 2, 3)")
        assert_items_equal(rows, [
            {"key": 0, "value": "0"},
            {"key": 1, "value": "1"},
            {"key": 2, "value": "22"}
        ])

        wait(lambda: row_count_sensor.get_delta() == 3)
        wait(lambda: missing_row_count_sensor.get_delta() == 1)
        wait(lambda: unmerged_row_count_sensor.get_delta() == 4)

        profiling = self._get_table_profiling(table_path)
        wait(lambda: profiling.get_counter(f"{query_type}/unmerged_data_weight") == 101)
        if query_type == "lookup":
            for store_type, data_weight in [("dynamic", 51), ("chunk", 50)]:
                tags = {"store_type": store_type}
                wait(lambda: profiling.get_counter("lookup/unmerged_row_count", tags) == 2)
                wait(lambda: profiling.get_counter("lookup/unmerged_data_weight", tags) == data_weight)

    @authors("akozhikhov")
    def test_lookup_overflow(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t", chunk_reader={
            "prefer_local_replicas": False,
            "use_block_cache": False,
            "use_uncompressed_block_cache": False,
            "window_size": 5,
            "group_size": 5,
        })
        set("//tmp/t/@chunk_writer", {"block_size": 5})
        sync_mount_table("//tmp/t")

        keys = [{"key": i} for i in range(2000)]
        rows = [{"key": i, "value": str(i)} for i in range(2000)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        assert lookup_rows("//tmp/t", keys) == rows

    @authors("akozhikhov")
    def test_lookup_from_suspicious_node(self):
        set("//sys/@config/tablet_manager/io_config_template_patch/store_reader_config", {
            "probe_peer_count": self.NUM_NODES - 1,
        })

        self._separate_tablet_and_data_nodes()
        sync_create_cells(1)

        self._create_simple_table("//tmp/t", replication_factor=self.NUM_NODES - 1)
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        set("//tmp/t/@chunk_writer", {"upload_replication_factor": self.NUM_NODES - 1})
        set("//tmp/t/@chunk_reader", {"use_block_cache": False, "use_uncompressed_block_cache": False})
        sync_mount_table("//tmp/t")

        row = [{"key": 1, "value": "1"}]
        insert_rows("//tmp/t", row)
        sync_flush_table("//tmp/t")

        assert lookup_rows("//tmp/t", [{"key": 1}]) == row

        set_node_banned(self._nodes[1], True)

        # Banned node is marked as suspicious and will be avoided within next lookup.
        assert lookup_rows("//tmp/t", [{"key": 1}]) == row

        assert lookup_rows("//tmp/t", [{"key": 1}]) == row

        set_node_banned(self._nodes[1], False)

        # Node shall not be suspicious anymore.
        assert lookup_rows("//tmp/t", [{"key": 1}]) == row

    @authors("akozhikhov")
    def test_adaptive_probing(self):
        self._separate_tablet_and_data_nodes()
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        set("//tmp/t/@chunk_reader", {
            "prefer_local_replicas": False,
            "use_block_cache": False,
            "use_uncompressed_block_cache": False,
            "probe_rpc_timeout": 60000,
        })
        set("//tmp/t/@chunk_writer", {
            "min_upload_replication_factor": 3,
            "upload_replication_factor": 3,
        })
        sync_mount_table("//tmp/t")

        row = [{"key": 1, "value": "1"}]
        insert_rows("//tmp/t", row)
        sync_flush_table("//tmp/t")

        assert lookup_rows("//tmp/t", [{"key": 1}]) == row

        chunk_id = get("//tmp/t/@chunk_ids")
        assert len(chunk_id) == 1
        chunk_id = chunk_id[0]
        replicas = get(f"#{chunk_id}/@stored_replicas")
        assert len(replicas) == 3

        node_dyn_config = {
            "data_node": {
                "testing_options": {
                    "delay_before_probe_block_set_execution": 60000,
                }
            }
        }
        self._update_specific_nodes_dynamic_config([str(replicas[0])], node_dyn_config)
        with raises_yt_error(code=yt_error_codes.Timeout):
            assert lookup_rows("//tmp/t", [{"key": 1}], timeout=5000) == row

        set("//tmp/t/@chunk_reader/partial_peer_probing_timeouts", [(2, 1000)])
        sync_unmount_table("//tmp/t")
        sync_mount_table("//tmp/t")
        assert lookup_rows("//tmp/t", [{"key": 1}], timeout=5000) == row

        node_dyn_config = {
            "data_node": {
                "testing_options": {
                    "delay_before_probe_block_set_execution": 60000,
                }
            }
        }
        self._update_specific_nodes_dynamic_config([str(replicas[0]), str(replicas[1])], node_dyn_config)
        with raises_yt_error(code=yt_error_codes.Timeout):
            assert lookup_rows("//tmp/t", [{"key": 1}], timeout=5000) == row

        set("//tmp/t/@chunk_reader/partial_peer_probing_timeouts", [(2, 1000), (1, 1100)])
        sync_unmount_table("//tmp/t")
        sync_mount_table("//tmp/t")
        assert lookup_rows("//tmp/t", [{"key": 1}], timeout=5000) == row

        set("//tmp/t/@chunk_reader/partial_peer_probing_timeouts", [(1, 1000)])
        sync_unmount_table("//tmp/t")
        sync_mount_table("//tmp/t")
        assert lookup_rows("//tmp/t", [{"key": 1}], timeout=5000) == row

        node_dyn_config["data_node"]["testing_options"] = {}
        self._update_specific_nodes_dynamic_config([str(replicas[0]), str(replicas[1])], node_dyn_config)

    def _get_key_filter_lookup_checker(self, table):
        self_ = self

        class Checker:
            def __init__(self):
                self.profiling = self_._get_key_filter_profiling_wrapper("lookup", table)

            def check(self, lookup_keys, expected):
                missing_key_count = len(lookup_keys) - len(expected)

                def _check_counters():
                    input, filtered_out, false_positive = self.profiling.get_deltas()
                    return input == len(lookup_keys) and filtered_out + false_positive == missing_key_count

                assert lookup_rows(table, lookup_keys, verbose=False) == expected
                wait(_check_counters)
                self.profiling.commit()

        return Checker()

    @authors("ifsmirnov", "akozhikhov", "dave11ar")
    def test_key_filter(self):
        chunk_writer_config = {
            "key_filter" : {
                "block_size": 100,
                "enable": True,
            },
            "key_prefix_filter": {
                "block_size": 100,
                "enable": True,
                "prefix_lengths": [1],
            }
        }

        sync_create_cells(1)

        table_path = f"//tmp/t{generate_uuid()}"

        self._create_simple_table(
            table_path,
            chunk_writer=chunk_writer_config,
            mount_config={
                "enable_key_filter_for_lookup": True,
            },
        )
        sync_mount_table(table_path)

        keys = [{"key": i} for i in range(10000)]
        rows = [{"key": i, "value": str(i)} for i in range(1, 9999, 2)]
        insert_rows(table_path, rows)
        sync_flush_table(table_path)

        key_filter_checker = self._get_key_filter_lookup_checker(table_path)

        key_filter_checker.check([{"key": 2}, {"key": 42}], [])
        key_filter_checker.check([{"key": 0}, {"key": 1}], [{"key": 1, "value": "1"}],)
        key_filter_checker.check([{"key": 5000}], [])
        key_filter_checker.check([{"key": 42}, {"key": 322}, {"key": 9997}], [{"key": 9997, "value": "9997"}])
        key_filter_checker.check([{"key": 9998}], [])

        key_filter_checker.check(keys, rows)

    @authors("akozhikhov", "dave11ar")
    def test_key_filter_with_schema_alter(self):
        schema1 = [
            {"name": "key1", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]
        schema2 = [
            {"name": "key1", "type": "int64", "sort_order": "ascending"},
            {"name": "key2", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]

        sync_create_cells(1)

        table_path = f"//tmp/t{generate_uuid()}"

        self._create_simple_table(
            table_path,
            schema=schema1,
            chunk_writer={
                "key_filter" : {
                    "block_size": 100,
                    "enable": True,
                },
            },
            mount_config={
                "enable_key_filter_for_lookup": True,
            },
        )

        sync_mount_table(table_path)

        insert_rows(table_path, [{"key1": 0, "value": "0"}])
        sync_flush_table(table_path)

        key_filter_checker = self._get_key_filter_lookup_checker(table_path)

        key_filter_checker.check([{"key1": 0}], [{"key1": 0, "value": "0"}])

        sync_unmount_table(table_path)
        alter_table(table_path, schema=schema2)
        sync_mount_table(table_path)

        key_filter_checker.check(
            [{"key1": 0, "key2": yson.YsonEntity()}],
            [{"key1": 0, "key2": yson.YsonEntity(), "value": "0"}],
        )

    @authors("akozhikhov")
    def test_data_node_lookup_with_key_filter(self):
        chunk_writer_config = {
            "key_filter" : {
                "block_size": 100,
                "enable": True,
            },
        }

        sync_create_cells(1)

        self._create_simple_table(
            "//tmp/t",
            chunk_writer=chunk_writer_config,
            mount_config={
                "enable_key_filter_for_lookup": True,
            },
        )

        self._enable_data_node_lookup("//tmp/t")

        sync_mount_table("//tmp/t")

        keys = [{"key": i} for i in range(10)]
        rows = [{"key": i, "value": str(i)} for i in range(1, 10, 2)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        key_filter_checker = self._get_key_filter_lookup_checker("//tmp/t")

        key_filter_checker.check([{"key": 2}, {"key": 42}], [])
        key_filter_checker.check([{"key": 0}, {"key": 1}], [{"key": 1, "value": "1"}],)
        key_filter_checker.check(keys, rows)

    @authors("akozhikhov")
    @pytest.mark.parametrize("optimize_for, chunk_format", [
        ("lookup", "table_versioned_slim"),
        ("lookup", "table_versioned_simple"),
        ("scan", "table_versioned_columnar"),
    ])
    def test_any_values_madness(self, optimize_for, chunk_format):
        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "any"},
            {"name": "value2", "type": "any"},
        ]

        rows = [{"key": 0, "value": "zero", "value2": "start"}, {"key": 1, "value": [{}, {}], "value2": "finish"}]

        create("table", "//tmp/in")
        write_table("//tmp/in", rows)

        schema = make_schema(
            schema,
            unique_keys=True,
        )
        self._create_simple_static_table(
            "//tmp/t",
            schema=schema,
        )

        merge(in_="//tmp/in", out="//tmp/t", mode="ordered")

        alter_table("//tmp/t", dynamic=True)
        set("//tmp/t/@optimize_for", optimize_for)
        set("//tmp/t/@chunk_format", chunk_format)
        set("//tmp/t/@in_memory_mode", "compressed")

        sync_create_cells(1)
        sync_mount_table("//tmp/t")
        wait(lambda: get("//tmp/t/@preload_state") == "complete")

        assert lookup_rows("//tmp/t", [{"key": 0}, {"key": 1}]) == rows

        insert_rows("//tmp/t", [{"key": 1, "value": [{}, {}, {}], "value2": "start_finish"}], aggregate=True)
        rows[1] = {"key": 1, "value": [{}, {}, {}], "value2": "start_finish"}

        sync_compact_table("//tmp/t")

        create("table", "//tmp/out")
        merge(in_="//tmp/t", out="//tmp/out", mode="ordered")

        assert get("//tmp/t/@chunk_ids") != get("//tmp/out/@chunk_ids")
        assert read_table("//tmp/out") == rows

        sort(
            in_="//tmp/t",
            out="//tmp/out",
            sort_by=["key"],
            spec={
                "partition_count": 2,
            },
        )

        assert read_table("//tmp/out") == rows

    @authors("dave11ar")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.parametrize("reader_type", ["dynamic_store", "chunk", "data_node_lookup"])
    def test_lookup_with_timestamp_columns(self, optimize_for, reader_type):
        path = "//tmp/t"

        sync_create_cells(1)

        create_dynamic_table(
            path,
            schema=[
                {"name": "k", "type": "int64", "sort_order": "ascending"},
                {"name": "v1", "type": "string"},
                {"name": "v2", "type": "string"},
                {"name": "v3", "type": "string"},
                {"name": "v4", "type": "int64", "aggregate": "sum"},
                {"name": "v5", "type": "string"},
            ],
            optimize_for=optimize_for,
        )

        need_to_flush = False

        def _maybe_flush():
            if need_to_flush:
                sync_flush_table(path)

        if reader_type == "dynamic_store":
            set(f"{path}/@enable_store_rotation", False)
        elif reader_type == "chunk":
            need_to_flush = True
        elif reader_type == "data_node_lookup":
            need_to_flush = True
            self._enable_data_node_lookup(path)
        else:
            assert False

        sync_mount_table(path)

        insert_rows(
            path=path,
            data=[{"k": 1, "v1": "a", "v2": "a", "v3": "a", "v4": 1, "v5": "a"}],
            update=False,
        )
        insert_rows(
            path=path,
            data=[{"k": 1, "v1": "b", "v3": "b"}],
            update=True,
        )
        insert_rows(
            path=path,
            data=[{"k": 1, "v2": "c", "v5": "c"}],
            update=True,
        )
        _maybe_flush()

        def check_vs(row, v1=None, v2=None, v3=None, v4=None, v5=None):
            def check(name, value):
                if value:
                    assert row[name] == value
                else:
                    assert name not in row

            assert row["k"] == 1
            check("v1", v1)
            check("v2", v2)
            check("v3", v3)
            check("v4", v4)
            check("v5", v5)

        def check_timestamps(row, order):
            previous_ts = 0
            for columns in order:
                current_ts = row[f"$timestamp:{columns[0]}"]
                assert previous_ts < current_ts

                for i in range(1, len(columns)):
                    assert row[f"$timestamp:{columns[i]}"] == current_ts

                previous_ts = current_ts

        def lookup_row_checked(**kwargs):
            rows = lookup_rows(path, [{"k": 1}], **kwargs, with_timestamps=True)
            assert len(rows) == 1
            return rows[0]

        row = lookup_row_checked()
        check_vs(row, "b", "c", "b", 1, "c")
        check_timestamps(row, [["v4"], ["v1", "v3"], ["v2", "v5"]])

        first_timestamp = row["$timestamp:v4"]
        row = lookup_row_checked(timestamp=first_timestamp)
        check_vs(row, "a", "a", "a", 1, "a")
        check_timestamps(row, [["v1", "v2", "v3", "v4", "v5"]])
        assert row["$timestamp:v1"] == first_timestamp

        row = lookup_row_checked(column_names=["k", "v1", "$timestamp:v1", "v2", "v3", "$timestamp:v5", "v4", "v5", "$timestamp:v4", "$timestamp:v3"])
        check_vs(row, "b", "c", "b", 1, "c")
        check_timestamps(row, [["v4"], ["v1", "v3"], ["v5"]])

        row = lookup_row_checked(column_names=["k", "$timestamp:v2", "$timestamp:v1", "$timestamp:v5", "$timestamp:v3", "$timestamp:v4"])
        check_vs(row)
        check_timestamps(row, [["v4"], ["v1", "v3"], ["v2", "v5"]])

        row = lookup_row_checked(column_names=["k", "$timestamp:v2", "v1", "v4", "$timestamp:v3", "$timestamp:v4"])
        check_vs(row, v1="b", v4=1)
        check_timestamps(row, [["v4"], ["v3"], ["v2"]])

        with raises_yt_error('Versioned lookup does not support versioned read mode "latest_timestamp"'):
            lookup_rows(path, [{"k": 1}], versioned=True, with_timestamps=True)

        with raises_yt_error('No such column "$timestamp:v3"'):
            lookup_rows(path, [{"k": 1}], column_names=["k", "v1", "v2", "$timestamp:v3", "v4"])

        with raises_yt_error('No such column "$timestamp:v42"'):
            lookup_rows(path, [{"k": 1}], column_names=["k", "v1", "v2", "$timestamp:v42", "v4"])

        def check_aggregate(aggregate, v1, v4, expected_v4, last_value):
            insert_rows(
                path=path,
                data=[{"k": 1, "v1": v1, "v4": v4}],
                update=True,
                aggregate=aggregate,
            )
            _maybe_flush()

            row = lookup_row_checked(column_names=["k", "$timestamp:v2", "v1", "v4", "v3", "v2", "v5", "$timestamp:v3", "$timestamp:v4", "$timestamp:v1", "$timestamp:v5"])
            check_vs(row, v1, "c", "b", expected_v4, "c")
            check_timestamps(row, [["v3"], ["v2", "v5"], ["v1", "v4"]])

            new_last_value = row["$timestamp:v4"]
            assert new_last_value > last_value
            return new_last_value

        check_aggregate(
            aggregate=True,
            v1="e",
            v4=4,
            expected_v4=7,
            last_value=check_aggregate(
                aggregate=False,
                v1="d",
                v4=3,
                expected_v4=3,
                last_value=row["$timestamp:v4"],
            ),
        )

        delete_rows(path, [{"k": 1}])
        _maybe_flush()
        assert lookup_rows(
            path,
            [{"k": 1}],
            column_names=["k", "$timestamp:v2", "v1", "v4", "v3", "v2", "v5", "$timestamp:v3", "$timestamp:v4", "$timestamp:v1", "$timestamp:v5"],
            with_timestamps=True,
        ) == []

    @authors("sabdenovch")
    @pytest.mark.parametrize("in_memory", [False, True])
    def test_migrate_to_query_pool(self, in_memory):
        create_user("u")
        create("map_node", "//sys/ql_pools/bassein", attributes={
            "weight": 10.0,
            "acl": [make_ace("allow", "u", "use")]
        })

        flag_name = f"use_query_pool_for{'_in_memory' if in_memory else ''}_lookups"

        set("//sys/cluster_nodes/@config", {"%true": {
            "query_agent": {
                flag_name: True
            }
        }})

        def _wait_func():
            return all([
                get(f"//sys/cluster_nodes/{node}/orchid/dynamic_config_manager/applied_config")
                .get("query_agent", {})
                .get(flag_name, None) for node in ls("//sys/cluster_nodes")])

        sync_create_cells(1)
        wait(_wait_func)

        table_path = "//tmp/t"

        self._create_simple_table(
            table_path,
            mount_config={
                "enable_key_filter_for_lookup": True,
            },
            in_memory_mode="uncompressed" if in_memory else "none",
        )
        sync_mount_table(table_path)

        keys = [{"key": i} for i in range(10000)]
        rows = [{"key": i, "value": str(i)} for i in range(1, 9999, 2)]
        insert_rows(table_path, rows)

        node = get(table_path + "/@tablets/0/cell_leader_address")

        wait(lambda: exists(f"//sys/cluster_nodes/{node}/orchid/sensors/yt"))

        def _wait_metrics():
            assert rows == lookup_rows(table_path, keys, execution_pool="bassein", authenticated_user="u")
            return any([x["tags"].get("thread") == "Query" and x["tags"].get("bucket") == "bassein" and x["value"] > 0
                        for x in get(f"//sys/cluster_nodes/{node}/orchid/sensors/yt/fair_share_queue/buckets")])

        wait(_wait_metrics)

    @authors("coteeq")
    def test_rls(self):
        sync_create_cells(1)
        create_user("u")
        self._create_simple_table(
            "//tmp/t",
        )
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": 15, "value": "asdf"}])

        acl = [
            make_ace("allow", "u", "read"),
            make_ace("allow", "u", "read"),
        ]
        acl[-1]["row_access_predicate"] = "key = 1"
        set("//tmp/t/@acl", acl)

        with raises_yt_error("Access denied .*: row-level ACL is present, but is not supported"):
            lookup_rows("//tmp/t", [{"key": 15}], authenticated_user="u")

    @authors("dtorilov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_alter_from_timestamp_to_any(self, optimize_for):
        sync_create_cells(1)
        schema1 = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value1", "type_v3": "timestamp"},
        ]
        schema2 = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value1", "type": "any"},
        ]
        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": optimize_for,
                "schema": schema1,
            },
        )

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 0, "value1": 1733781290151000}], update=True)
        keys = [{"key": 0}]
        before = lookup_rows("//tmp/t", keys)[0]
        sync_unmount_table("//tmp/t")
        alter_table("//tmp/t", schema=schema2)
        sync_mount_table("//tmp/t")
        after = lookup_rows("//tmp/t", keys)[0]
        assert after == before

    @classmethod
    def _get_key_repr_in_heavy_hitters(self, key: list):
        res = ", ".join([f'{i}#{f'"{key[i]}"' if type(key[i]) is str else str(key[i])}' for i in range(len(key))])
        return ''.join(["[", res, "]"])

    @authors("tem-shett", "navasardianna")
    @pytest.mark.parametrize("query_type", ["lookup", "versioned_lookup", "select"])
    def test_heavy_hitters_simple(self, query_type):
        sync_create_cells(1)

        create_dynamic_table(
            "//tmp/t",
            schema=[
                {"name": "key1", "type": "int64", "sort_order": "ascending"},
                {"name": "key2", "type": "string", "sort_order": "ascending"},
                {"name": "value", "type": "string"}
            ]
        )
        set("//tmp/t/@mount_config/lookup_heavy_hitters", {"enable": True})
        sync_mount_table("//tmp/t")

        rows = [{"key1": i, "key2": str(i), "value": "a" * (1 + 10 * i)} for i in range(10)]
        insert_rows("//tmp/t", rows)

        lookup_keys = [{"key1": row["key1"], "key2": row["key2"]} for row in rows]

        for _ in range(100):
            random.shuffle(lookup_keys)

            if query_type == "select":
                in_clause = ", ".join(f'({row["key1"]}, "{row["key2"]}")' for row in lookup_keys)

                select_rows(
                    f"key1, key2, value from [//tmp/t] WHERE (key1, key2) IN ({in_clause})",
                    verbose=False)
            else:
                lookup_rows("//tmp/t", lookup_keys, versioned=(query_type == "versioned_lookup"))

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        heavy_hitters = get(f"//sys/tablets/{tablet_id}/orchid/lookup_heavy_hitters")

        heavy_hitters_row_count_keys = list(map(lambda x: x["key"], heavy_hitters["row_count"]))
        for row in rows:
            assert self._get_key_repr_in_heavy_hitters([row["key1"], row["key2"]]) in heavy_hitters_row_count_keys

        for expected_key, actual_key in zip(
            map(lambda x: x["key"], heavy_hitters["data_weight"]),
            map(
                lambda x: self._get_key_repr_in_heavy_hitters([x["key1"], x["key2"]]),
                sorted(rows, key=lambda x: -len(x["value"])))
        ):
            assert expected_key == actual_key

    @authors("tem-shett")
    @pytest.mark.parametrize("is_versioned", [False, True])
    def test_heavy_hitters_changeable_parameters(self, is_versioned):
        if self.USE_SEQUOIA:
            pytest.skip("Test is too long and has no sequoia specifics")

        def _check(keys_expected, is_weighted: bool):
            heavy_hitters = get(f"//sys/tablets/{tablet_id}/orchid/lookup_heavy_hitters/{"data_weight" if is_weighted else "row_count"}")
            if len(keys_expected) != len(heavy_hitters):
                return False
            heavy_hitters_keys = list(map(lambda x: x["key"], heavy_hitters))
            for key in keys_expected:
                if self._get_key_repr_in_heavy_hitters(key) not in heavy_hitters_keys:
                    return False
            return True

        def _make_lookup_queries():
            lookup_queries = []
            for _ in range(100):
                lookup_keys = [{"key": row["key"]} for row in rows]
                random.shuffle(lookup_keys)
                lookup_queries.append(lookup_keys)

            map_in_parallel(
                lambda lookup_keys: lookup_rows("//tmp/t", lookup_keys, versioned=is_versioned, verbose=False),
                lookup_queries)

        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        set("//tmp/t/@mount_config/lookup_heavy_hitters", {"enable": True})
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")

        KEY_COUNT = 7
        rows = [{"key": i, "value": "a" * (3 ** min(KEY_COUNT - 2, i))} for i in range(KEY_COUNT)]
        insert_rows("//tmp/t", rows)

        _make_lookup_queries()
        wait(lambda: _check([[i] for i in range(KEY_COUNT)], is_weighted=False))

        # Enable (true -> false)
        set("//tmp/t/@mount_config/lookup_heavy_hitters/enable", False)
        remount_table("//tmp/t")
        wait(lambda: not get(f"//sys/tablets/{tablet_id}/orchid/config/lookup_heavy_hitters/enable"))
        _make_lookup_queries()
        wait(lambda: _check([], is_weighted=True))
        wait(lambda: _check([], is_weighted=False))

        set("//tmp/t/@mount_config/lookup_heavy_hitters/enable", True)
        remount_table("//tmp/t")
        wait(lambda: get(f"//sys/tablets/{tablet_id}/orchid/config/lookup_heavy_hitters/enable"))

        _make_lookup_queries()
        lookup_rows("//tmp/t", [{"key": KEY_COUNT - 1}], versioned=not is_versioned, verbose=False)

        # Threshold (0.001 -> 0.3)
        set("//tmp/t/@mount_config/lookup_heavy_hitters/threshold", 0.3)
        remount_table("//tmp/t")
        wait(lambda: _check([[KEY_COUNT - 2], [KEY_COUNT - 1]], is_weighted=True))

        # Default limit (50 -> 1)
        set("//tmp/t/@mount_config/lookup_heavy_hitters/default_limit", 1)
        remount_table("//tmp/t")
        wait(lambda: _check([[KEY_COUNT - 1]], is_weighted=True))

        # Window (10 minutes -> 1 second)
        time.sleep(5)
        for _ in range(10):
            lookup_rows("//tmp/t", [{"key": KEY_COUNT}], versioned=not is_versioned, verbose=False)
        wait(lambda: _check([[KEY_COUNT - 1]], is_weighted=False))
        set("//tmp/t/@mount_config/lookup_heavy_hitters/window", 1000)
        remount_table("//tmp/t")
        wait(lambda: get(f"//sys/tablets/{tablet_id}/orchid/config/lookup_heavy_hitters/window") == 1000)
        time.sleep(5)
        for _ in range(10):
            lookup_rows("//tmp/t", [{"key": KEY_COUNT + 1}], versioned=not is_versioned, verbose=False)
        wait(lambda: _check([[KEY_COUNT + 1]], is_weighted=False))


class TestAlternativeLookupMethods(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 4

    DELTA_NODE_CONFIG = {
        "resource_limits": {
            "memory_limits": {
                "lookup_rows_cache": {
                    "type": "static",
                    "value": 100 * 1024,
                },
            },
        },
    }

    @authors("akozhikhov")
    @pytest.mark.parametrize("enable_data_node_lookup, enable_hash_chunk_index", [
        (None, "hash_index"),
        ("dnl", None),
        ("dnl", "hash_index"),
    ])
    def test_alternative_lookup_simple(self, enable_data_node_lookup, enable_hash_chunk_index):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t", replication_factor=1)
        if enable_data_node_lookup:
            self._enable_data_node_lookup("//tmp/t")
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")
        sync_mount_table("//tmp/t")

        keys = [{"key": i} for i in range(1)]
        rows = [{"key": i, "value": str(i) * 2} for i in range(1)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        assert lookup_rows("//tmp/t", []) == []
        assert lookup_rows("//tmp/t", keys) == rows

        # TableSchema is cached on data node now
        assert lookup_rows("//tmp/t", keys) == rows

        # Nothing is returned upon nonexistent key request.
        keys.append({"key": 3})
        assert lookup_rows("//tmp/t", keys) == rows

    @authors("akozhikhov")
    @pytest.mark.parametrize("enable_data_node_lookup, enable_hash_chunk_index", [
        (None, "hash_index"),
        ("dnl", None),
        ("dnl", "hash_index"),
    ])
    def test_alternative_lookup_with_alter(self, enable_data_node_lookup, enable_hash_chunk_index):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        if enable_data_node_lookup:
            self._enable_data_node_lookup("//tmp/t")
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        sync_mount_table("//tmp/t")

        for iter in range(3):
            rows = [{"key": i, "value": str(i)} for i in range(iter * 3, (iter + 1) * 3)]
            insert_rows("//tmp/t", rows)
            sync_flush_table("//tmp/t")

        assert len(get("//tmp/t/@chunk_ids")) == 3

        keys = [{"key": 1}]
        rows = [{"key": 1, "value": str(1)}]
        assert lookup_rows("//tmp/t", keys) == rows

        keys = [{"key": i} for i in [0, 3, 6]]
        rows = [{"key": i, "value": str(i)} for i in [0, 3, 6]]
        assert lookup_rows("//tmp/t", keys) == rows

        sync_unmount_table("//tmp/t")
        alter_table("//tmp/t", schema=[
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "key2", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ])
        sync_mount_table("//tmp/t")

        keys = [{"key": i} for i in [0, 3, 6]]
        rows = [{"key": i, "key2": yson.YsonEntity(), "value": str(i)} for i in [0, 3, 6]]
        assert lookup_rows("//tmp/t", keys) == rows

        keys = [{"key": i, "key2": yson.YsonEntity()} for i in [0, 3, 6]]
        rows = [{"key": i, "key2": yson.YsonEntity(), "value": str(i)} for i in [0, 3, 6]]
        assert lookup_rows("//tmp/t", keys) == rows

    @authors("akozhikhov")
    @pytest.mark.parametrize("enable_data_node_lookup, enable_hash_chunk_index", [
        (None, "hash_index"),
        ("dnl", None),
        ("dnl", "hash_index"),
    ])
    def test_alternative_lookup_overlapping_chunks(self, enable_data_node_lookup, enable_hash_chunk_index):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        if enable_data_node_lookup:
            self._enable_data_node_lookup("//tmp/t")
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        sync_mount_table("//tmp/t")

        for iter in range(3):
            rows = [{"key": i, "value": str(i + iter)} for i in range(iter * 2, (iter + 1) * 2 + 1)]
            insert_rows("//tmp/t", rows)
            sync_flush_table("//tmp/t")

        assert len(get("//tmp/t/@chunk_ids")) == 3

        keys = [{"key": i} for i in range(7)]
        values = [0, 1, 3, 4, 6, 7, 8]
        rows = [{"key": i, "value": str(values[i])} for i in range(7)]

        assert lookup_rows("//tmp/t", keys) == rows

        sync_unmount_table("//tmp/t")
        alter_table("//tmp/t", schema=[
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "key2", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
            {"name": "value2", "type": "boolean"},
        ])
        sync_mount_table("//tmp/t")

        rows = [
            {
                "key": i,
                "key2": yson.YsonEntity(),
                "value": str(values[i]),
                "value2": yson.YsonEntity(),
            }
            for i in range(7)
        ]
        assert lookup_rows("//tmp/t", keys) == rows

        rows = [{"key2": yson.YsonEntity(), "value": str(values[i])} for i in range(7)]
        assert lookup_rows("//tmp/t", keys, column_names=["key2", "value"]) == rows

        rows = [{"key": i, "value2": yson.YsonEntity()} for i in range(7)]
        assert lookup_rows("//tmp/t", keys, column_names=["key", "value2"]) == rows

        rows = [{"key": i, "value": str(values[i])} for i in range(7)]
        assert (
            lookup_rows(
                "//tmp/t",
                keys + [{"key": 10}],
                column_names=["key", "value"],
                keep_missing_rows=True,
            )
            == rows + [None]
        )

    @authors("akozhikhov")
    @pytest.mark.parametrize("enable_data_node_lookup, enable_hash_chunk_index", [
        (None, "hash_index"),
        ("dnl", None),
        ("dnl", "hash_index"),
    ])
    def test_alternative_lookup_with_timestamp(self, enable_data_node_lookup, enable_hash_chunk_index):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        if enable_data_node_lookup:
            self._enable_data_node_lookup("//tmp/t")
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": 1, "value": "one"}])
        write_ts_1 = lookup_rows("//tmp/t", [{"key": 1}], versioned=True)[0].attributes["write_timestamps"][0]

        insert_rows("//tmp/t", [{"key": 2, "value": "two"}])
        write_ts_2 = lookup_rows("//tmp/t", [{"key": 2}], versioned=True)[0].attributes["write_timestamps"][0]

        assert write_ts_2 > write_ts_1

        sync_flush_table("//tmp/t")

        assert write_ts_1 == lookup_rows("//tmp/t", [{"key": 1}], versioned=True)[0].attributes["write_timestamps"][0]
        assert write_ts_2 == lookup_rows("//tmp/t", [{"key": 2}], versioned=True)[0].attributes["write_timestamps"][0]
        assert lookup_rows("//tmp/t", [{"key": 1}], timestamp=write_ts_1) == [{"key": 1, "value": "one"}]

        insert_rows("//tmp/t", [{"key": 1, "value": "oneone"}])
        sync_flush_table("//tmp/t")
        assert write_ts_1 < lookup_rows("//tmp/t", [{"key": 1}], versioned=True)[0].attributes["write_timestamps"][0]

        assert lookup_rows("//tmp/t", [{"key": 1}], timestamp=write_ts_1) == [{"key": 1, "value": "one"}]

    @authors("akozhikhov")
    @pytest.mark.parametrize("enable_data_node_lookup, enable_hash_chunk_index", [
        (None, "hash_index"),
        ("dnl", None),
        ("dnl", "hash_index"),
    ])
    def test_alternative_lookup_stress(self, enable_data_node_lookup, enable_hash_chunk_index):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        if enable_data_node_lookup:
            self._enable_data_node_lookup("//tmp/t")
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        sync_mount_table("//tmp/t")

        seq_keys = list(range(50))
        seq_values = list(range(1000))

        current_value = {}

        for _ in range(25):
            keys_subset = random.sample(seq_keys, 10)
            values_subset = random.sample(seq_values, 10)

            for i in range(10):
                current_value[keys_subset[i]] = str(values_subset[i])

            rows = [{"key": keys_subset[i], "value": str(values_subset[i])} for i in range(10)]
            insert_rows("//tmp/t", rows)
            sync_flush_table("//tmp/t")

        assert len(get("//tmp/t/@chunk_ids")) == 25

        expected_keys = []
        expected_values = []
        for key, value in current_value.items():
            expected_keys.append({"key": key})
            expected_values.append({"key": key, "value": value})

        assert lookup_rows("//tmp/t", expected_keys) == expected_values

    @authors("akozhikhov")
    @pytest.mark.parametrize("enable_data_node_lookup, enable_hash_chunk_index", [
        (None, "hash_index"),
        ("dnl", None),
        ("dnl", "hash_index"),
    ])
    def test_alternative_lookup_local_reader(self, enable_data_node_lookup, enable_hash_chunk_index):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t", replication_factor=self.NUM_NODES)
        if enable_data_node_lookup:
            self._enable_data_node_lookup("//tmp/t")
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")
        if exists("//tmp/t/@chunk_reader"):
            set("//tmp/t/@chunk_reader/prefer_local_replicas", True)
            set("//tmp/t/@chunk_reader/prefer_local_host", True)
        else:
            set("//tmp/t/@chunk_reader", {"prefer_local_replicas": True, "prefer_local_host": True})
        set("//tmp/t/@enable_compaction_and_partitioning", False)

        sync_mount_table("//tmp/t")

        row = [{"key": 1, "value": "one"}]
        insert_rows("//tmp/t", row)
        sync_flush_table("//tmp/t")
        assert lookup_rows("//tmp/t", [{"key": 1}]) == row

    @authors("akozhikhov")
    @pytest.mark.parametrize("enable_data_node_lookup, enable_hash_chunk_index", [
        (None, "hash_index"),
        ("dnl", None),
        ("dnl", "hash_index"),
    ])
    def test_parallel_alternative_lookup_stress(self, enable_data_node_lookup, enable_hash_chunk_index):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t", replication_factor=1, lookup_cache_rows_per_tablet=5)
        self._create_partitions(partition_count=5)
        if enable_data_node_lookup:
            self._enable_data_node_lookup("//tmp/t")
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        sync_mount_table("//tmp/t")

        reference = {}
        for i in range(0, 10):
            rows = [{"key": j, "value": str(random.randint(0, 100))} for j in range(i, i + 2)]
            for row in rows:
                reference[row["key"]] = row["value"]
            insert_rows("//tmp/t", rows)
            sync_flush_table("//tmp/t")

        random_keys = []
        random_rows = []
        all_keys = []
        all_rows = []

        for key, value in reference.items():
            all_keys.append({"key": key})
            all_rows.append({"key": key, "value": value})
            if bool(random.getrandbits(1)):
                random_keys.append({"key": key})
                random_rows.append({"key": key, "value": value})

        for use_lookup_cache in [False, True, True]:
            assert lookup_rows("//tmp/t", [], use_lookup_cache=use_lookup_cache) == []
            assert lookup_rows("//tmp/t", random_keys, use_lookup_cache=use_lookup_cache) == random_rows
        for use_lookup_cache in [False, True, True]:
            assert lookup_rows("//tmp/t", all_keys, use_lookup_cache=use_lookup_cache) == all_rows

    @authors("akozhikhov", "tea-mur")
    @pytest.mark.parametrize("throttler_type", ["net", "disk"])
    def test_read_throttling(self, throttler_type):
        if throttler_type == "disk":
            bundle_dynamic_config = {
                "%true": {
                    "config_annotation": "foo",
                    "medium_throughput_limits" : {
                        "default" : {
                            "read_byte_rate" : 50
                        }
                    }
                }
            }
            set("//sys/tablet_cell_bundles/@config", bundle_dynamic_config)

        sync_create_cells(1)
        # TODO(tea-mur): Unconditionally account disk usage in medium throttlers for collocated data nodes, YT-24813
        enable_local_throttling()

        self._create_simple_table("//tmp/t", chunk_reader={
            "use_block_cache": False,
            "use_uncompressed_block_cache": False,
            "prefer_local_replicas": False,
        })
        sync_mount_table("//tmp/t")

        row = [{"key": 1, "value": "1"}]
        insert_rows("//tmp/t", row)
        sync_flush_table("//tmp/t")

        def _get_lookup_time(lookup_count=1):
            start_time = time.time()

            for _ in range(lookup_count):
                assert lookup_rows("//tmp/t", [{"key": 1}]) == row

            return time.time() - start_time

        if is_sanitizer_build():
            assert _get_lookup_time(lookup_count=5) < 1.5
        else:
            assert _get_lookup_time(lookup_count=5) < 1

        if throttler_type == "disk":
            update_nodes_dynamic_config({
                "tablet_node" : {
                    "medium_throttlers" : {
                        "enable_blob_throttling" : True,
                    }
                }
            })
        elif throttler_type == "net":
            update_nodes_dynamic_config({
                "in_throttlers": {
                    "user_backend_in": {
                        "limit": 50,
                    }
                }
            })

        # Wait for throttler to update inner state
        wait(lambda: _get_lookup_time() > 3)

        # Verify that timings are consistent
        assert _get_lookup_time() > 3

    @authors("akozhikhov")
    @pytest.mark.parametrize("enable_data_node_lookup, enable_hash_chunk_index", [
        (None, "hash_index"),
        ("dnl", None),
        ("dnl", "hash_index"),
    ])
    def test_alternative_lookup_hedging_options(self, enable_data_node_lookup, enable_hash_chunk_index):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        if enable_data_node_lookup:
            self._enable_data_node_lookup("//tmp/t")
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")
        if not exists("//tmp/t/@chunk_reader"):
            set("//tmp/t/@chunk_reader", {})
        set("//tmp/t/@chunk_reader/lookup_rpc_hedging_delay", 0)
        set("//tmp/t/@chunk_reader/enable_local_throttling", True)
        sync_mount_table("//tmp/t")

        keys = [{"key": i} for i in range(1)]
        rows = [{"key": i, "value": str(i) * 2} for i in range(1)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        for _ in range(5):
            assert lookup_rows("//tmp/t", keys) == rows

        remove("//tmp/t/@chunk_reader/lookup_rpc_hedging_delay")
        set("//tmp/t/@chunk_reader/hedging_manager", {"secondary_request_ratio": 1.0, "max_hedging_delay": 0})
        sync_unmount_table("//tmp/t")
        sync_mount_table("//tmp/t")

        for _ in range(5):
            assert lookup_rows("//tmp/t", keys) == rows

    @authors("akozhikhov")
    @pytest.mark.parametrize("enable_data_node_lookup, enable_hash_chunk_index", [
        (None, "hash_index"),
        ("dnl", None),
        ("dnl", "hash_index"),
    ])
    def test_alternative_lookup_performance_counters(self, enable_data_node_lookup, enable_hash_chunk_index):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        if enable_data_node_lookup:
            self._enable_data_node_lookup("//tmp/t")
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")
        sync_mount_table("//tmp/t")

        rows = [{"key": 0, "value": "0"}]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        lookup_rows("//tmp/t", [{"key": 0}, {"key": 1}])

        row_count = "//tmp/t/@tablets/0/performance_counters/static_chunk_row_lookup_count"
        wait(lambda: get(row_count) > 0)
        assert get(row_count) == 1

    @authors("akozhikhov")
    @pytest.mark.parametrize("enable_data_node_lookup, enable_hash_chunk_index", [
        (None, "hash_index"),
        ("dnl", None),
        ("dnl", "hash_index"),
    ])
    def test_alternative_lookup_prefetch_from_partitions(self, enable_data_node_lookup, enable_hash_chunk_index):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        if enable_data_node_lookup:
            self._enable_data_node_lookup("//tmp/t")
        if enable_hash_chunk_index:
            self._enable_hash_chunk_index("//tmp/t")
        set("//tmp/t/@compression_codec", "none")
        if enable_hash_chunk_index:
            set("//tmp/t/@max_partition_data_size", 20000)
            set("//tmp/t/@desired_partition_data_size", 15000)
            set("//tmp/t/@min_partition_data_size", 10000)
            set("//tmp/t/@chunk_writer", {"block_size": 5000})
            value_length = 500
        else:
            set("//tmp/t/@max_partition_data_size", 640)
            set("//tmp/t/@desired_partition_data_size", 512)
            set("//tmp/t/@min_partition_data_size", 256)
            set("//tmp/t/@chunk_writer", {"block_size": 64})
            value_length = 32
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)
        assert len(self._find_tablet_orchid(address, tablet_id)["partitions"]) == 1

        rows = [{"key": i, "value": str(i) * value_length} for i in range(0, 100)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        wait(lambda: len(self._find_tablet_orchid(address, tablet_id)["partitions"]) > 10)
        assert lookup_rows("//tmp/t", [{"key": i} for i in range(0, 100)]) == rows

        set("//tmp/t/@mount_config/partition_reader_prefetch_key_limit", 50)
        remount_table("//tmp/t")
        assert lookup_rows("//tmp/t", [{"key": i} for i in range(0, 100)]) == rows

    @authors("sagishev")
    def test_data_node_lookup_waits_for_prefetched_partition_store_sessions(self):
        sync_create_cells(1)
        update_nodes_dynamic_config({
            "tablet_node": {
                "versioned_chunk_meta_cache": {"capacity": 1},
            },
            "out_throttlers": {
                "default": {"relative_limit": 0.000008},
            },
        })

        self._create_simple_table("//tmp/t", erasure_codec="reed_solomon_3_3")
        self._enable_data_node_lookup("//tmp/t")
        set("//tmp/t/@mount_config/enable_key_filter_for_lookup", True)
        set("//tmp/t/@compression_codec", "none")
        set("//tmp/t/@max_partition_data_size", 640)
        set("//tmp/t/@desired_partition_data_size", 512)
        set("//tmp/t/@min_partition_data_size", 256)
        set("//tmp/t/@min_partitioning_data_size", 1)
        set("//tmp/t/@chunk_writer", {
            "block_size": 64,
            "key_filter": {"enable": True},
        })
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)
        assert len(self._find_tablet_orchid(address, tablet_id)["partitions"]) == 1

        rows = [{"key": i, "value": str(i) * 32} for i in range(100)]
        for chunk_index in range(2):
            insert_rows("//tmp/t", rows[chunk_index * 50:(chunk_index + 1) * 50])
            sync_flush_table("//tmp/t")

        wait(lambda: len(self._find_tablet_orchid(address, tablet_id)["partitions"]) > 10)
        wait(lambda: any(
            partition["stores"]
            for partition in self._find_tablet_orchid(address, tablet_id)["partitions"]
        ))

        set("//tmp/t/@mount_config/partition_reader_prefetch_key_limit", 50)
        remount_table("//tmp/t")
        assert lookup_rows("//tmp/t", [{"key": 0}]) == rows[:1]
        keys = [{"key": 0}, {"key": 50}]
        assert lookup_rows("//tmp/t", keys) == [rows[0], rows[50]]

    @authors("akozhikhov")
    def test_indexed_format_and_hunk_erasure_incompatibility(self):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        self._enable_hash_chunk_index("//tmp/t")
        set("//tmp/t/@erasure_codec", "isa_reed_solomon_6_3")
        with raises_yt_error('only for tables with null "erasure_codec"'):
            sync_mount_table("//tmp/t")


class TestLookupWithRelativeNetworkThrottler(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_NODES = 2

    DELTA_NODE_CONFIG = {
        "network_bandwidth": 1000,
    }

    @authors("akozhikhov")
    def test_lookup_with_relative_network_throttler(self):
        sync_create_cells(1)

        self._create_simple_table("//tmp/t", replication_factor=1, chunk_reader={
            "use_block_cache": False,
            "use_uncompressed_block_cache": False,
            "prefer_local_replicas": False
        }, optimize_for="lookup")

        sync_mount_table("//tmp/t")

        row = [{"key": 1, "value": "1"}]
        insert_rows("//tmp/t", row)
        sync_flush_table("//tmp/t")

        def _check():
            start_time = time.time()
            for _ in range(3):
                assert lookup_rows("//tmp/t", [{"key": 1}]) == row
            return time.time() - start_time

        update_nodes_dynamic_config({
            "default": {
                "limit": 1000,
            }
        }, path="out_throttlers", replace=True)

        # TODO(akozhikhov): Check if overdraft instead.
        assert _check() < 1

        update_nodes_dynamic_config({
            "default": {
                "relative_limit": 0.1,
            }
        }, path="out_throttlers", replace=True)

        assert _check() > 1

################################################################################


class TestLookupCache(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 3

    DELTA_NODE_CONFIG = {
        "cluster_connection": {
            "timestamp_provider": {
                "update_period": 100,
            },
        },
        "resource_limits": {
            "memory_limits": {
                "lookup_rows_cache": {
                    "type": "static",
                    "value": 1 * 1024 * 1024,
                },
            },
        },
    }

    COUNTER_NAME = "lookup"
    TABLET_CELL_BUNDLE = "cauchy"

    def _performance_counter_type(self):
        return self.COUNTER_NAME if self.COUNTER_NAME == "lookup" else "read"

    def _read(self, table, keys, column_names=None, **kwargs):
        if "timestamp" not in kwargs:
            kwargs["timestamp"] = AsyncLastCommittedTimestamp
        return lookup_rows(
            table,
            [{"key": key} for key in keys],
            column_names=column_names,
            read_from="follower",
            **kwargs)

    def _create_simple_table(self, path, hunks, **kwargs):
        value_column_schema = {"name": "value", "type": "string"}
        if hunks:
            value_column_schema["max_inline_hunk_size"] = 12

        create_dynamic_table(
            path,
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                value_column_schema,
            ],
            **kwargs)

    def _setup_cell(self, peer_count):
        create_tablet_cell_bundle(self.TABLET_CELL_BUNDLE, attributes={"options": {"peer_count": peer_count}})
        return sync_create_cells(1, tablet_cell_bundle=self.TABLET_CELL_BUNDLE)[0]

    @authors("savrus")
    @pytest.mark.parametrize("flushed", [False, True])
    def test_nested_value_select_without_key_columns(self, flushed):
        self._setup_cell(peer_count=1)
        list_type = {"type_name": "list", "item": "int64"}
        create_dynamic_table(
            "//tmp/t",
            tablet_cell_bundle=self.TABLET_CELL_BUNDLE,
            lookup_cache_rows_per_tablet=16,
            mount_config={"row_merger_type": "new"},
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "nk", "type_v3": list_type, "aggregate": "nested_key(n)", "lock": "nested"},
                {"name": "nv", "type_v3": list_type, "aggregate": "nested_value(n, sum)", "lock": "nested"},
            ],
        )

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1, "nk": [1, 3], "nv": [10, 30]}])
        insert_rows("//tmp/t", [{"key": 1, "nk": [2, 3], "nv": [20, 5]}], update=True, aggregate=True)
        if flushed:
            sync_flush_table("//tmp/t")

        for use_lookup_cache in [False, True]:
            for _ in range(2):
                assert select_rows(
                    "nv from [//tmp/t] where key = 1",
                    use_lookup_cache=use_lookup_cache,
                ) == [{"nv": [10, 20, 35]}]

    @authors("lukyan")
    @pytest.mark.parametrize("hunks", [False, True])
    @pytest.mark.parametrize("peer_count", [1, 2])
    def test_lookup_cache(self, hunks, peer_count):
        self._setup_cell(peer_count)

        def _make_value(i):
            return str(i) + ("payload" * (i % 5) if hunks else "")

        self._create_simple_table(
            "//tmp/t",
            hunks,
            lookup_cache_rows_per_tablet=50,
            tablet_cell_bundle=self.TABLET_CELL_BUNDLE,
        )
        set("//tmp/t/@mount_config/insert_meta_upon_store_update", False)
        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": _make_value(i)} for i in range(0, 1000, 2)]
        insert_rows("//tmp/t", rows)

        sync_flush_table("//tmp/t")

        cache_hits = [0, 25, 42, 55]
        for index in range(4):
            step = 2 * (index + 1)
            expected = [{"key": i, "value": _make_value(i)} for i in range(100, 200, step)]
            actual = self._read("//tmp/t", range(100, 200, step), use_lookup_cache=True)
            assert_items_equal(actual, expected)

            if peer_count == 1 and cache_hits[index] > 0:
                path = f"//tmp/t/@tablets/0/performance_counters/dynamic_row_{self._performance_counter_type()}_count"
                wait(lambda: get(path) > cache_hits[index - 1])
                assert get(path) == cache_hits[index]

        # Lookup key without polluting cache to increment static_chunk_row_{lookup/read}_count.
        self._read("//tmp/t", [2])

        if peer_count == 1:
            path = f"//tmp/t/@tablets/0/performance_counters/static_chunk_row_{self._performance_counter_type()}_count"
            wait(lambda: get(path) > 50)
            assert get(path) == 51

        # Modify some rows.
        rows = [{"key": i, "value": _make_value(i + 1)} for i in range(100, 200, 2)]
        insert_rows("//tmp/t", rows)

        # Check lookup result.
        actual = self._read("//tmp/t", range(100, 200, 2), use_lookup_cache=True)
        assert_items_equal(actual, rows)

        # Flush table.
        sync_flush_table("//tmp/t")

        # And check that result after flush is equal.
        actual = self._read("//tmp/t", range(100, 200, 2), use_lookup_cache=True)
        assert_items_equal(actual, rows)

        # Lookup key without cache.
        self._read("//tmp/t", [2])

        if peer_count == 1:
            wait(lambda: get(path) > 51)
            assert get(path) == 52

        node = get_tablet_leader_address(get("//tmp/t/@tablets/0/tablet_id"))
        sync_unmount_table("//tmp/t")

        self._create_simple_table("//tmp/dummy", False, tablet_cell_bundle=self.TABLET_CELL_BUNDLE)
        sync_mount_table("//tmp/dummy")

        def _check():
            # Wake up some threads and trigger maintenance actions when they go to sleep.
            insert_rows("//tmp/dummy", [{"key": 1}])
            self._read("//tmp/dummy", [1])

            return get(f"//sys/cluster_nodes/{node}/@statistics/memory/lookup_rows_cache/used") == 0
        wait(_check)

    @authors("lukyan")
    @pytest.mark.parametrize("hunks", [False, True])
    @pytest.mark.parametrize("peer_count", [1, 2])
    def test_lookup_cache_options(self, hunks, peer_count):
        self._setup_cell(peer_count)

        def _make_value(i):
            return str(i) + ("payload" * (i % 5) if hunks else "")

        self._create_simple_table(
            "//tmp/t",
            hunks,
            tablet_cell_bundle=self.TABLET_CELL_BUNDLE,
        )

        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": _make_value(i)} for i in range(0, 1000, 2)]
        insert_rows("//tmp/t", rows)

        sync_flush_table("//tmp/t")

        # Cache is not configured yet.
        actual = self._read("//tmp/t", range(100, 200, 2), use_lookup_cache=False)
        expected = [{"key": i, "value": _make_value(i)} for i in range(100, 200, 2)]
        assert_items_equal(actual, expected)

        # Lookup key without polluting cache to increment static_chunk_row_{lookup/read}_count.
        self._read("//tmp/t", [2])

        if peer_count == 1:
            path = f"//tmp/t/@tablets/0/performance_counters/static_chunk_row_{self._performance_counter_type()}_count"
            wait(lambda: get(path) > 50)
            assert get(path) == 51

        set("//tmp/t/@lookup_cache_rows_ratio", 0.1)
        set("//tmp/t/@enable_lookup_cache_by_default", True)
        remount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        cell_id = get("//sys/tablets/" + tablet_id + "/@cell_id")
        address = get_cell_leader_address(cell_id)

        def _check_tablet_config():
            return get(f"//sys/cluster_nodes/{address}/orchid/tablet_cells/{cell_id}/tablets/{tablet_id}/config/enable_lookup_cache_by_default")

        wait(_check_tablet_config)

        # Populate cache and use it.
        for step in range(1, 5):
            expected = [{"key": i, "value": _make_value(i)} for i in range(100, 200, 2 * step)]
            actual = self._read("//tmp/t", range(100, 200, 2 * step))
            assert_items_equal(actual, expected)

        # Lookup key without cache.
        self._read("//tmp/t", [2], use_lookup_cache=False)

        if peer_count == 1:
            path = f"//tmp/t/@tablets/0/performance_counters/static_chunk_row_{self._performance_counter_type()}_count"
            wait(lambda: get(path) > 101)
            assert get(path) == 102

    @authors("lukyan")
    @pytest.mark.parametrize("hunks", [False, True])
    @pytest.mark.parametrize("peer_count", [1, 2])
    def test_lookup_cache_flush(self, hunks, peer_count):
        self._setup_cell(peer_count)

        def _make_value(i):
            return str(i) + ("payload" * (i % 5) if hunks else "")

        def _check_performance_counter(dynamic, old_value, expected):
            if peer_count == 1:
                counter_name = f"{'dynamic' if dynamic else 'static_chunk'}_row_{self._performance_counter_type()}"
                path = f"//tmp/t/@tablets/0/performance_counters/{counter_name}_count"
                wait(lambda: get(path) > old_value)
                assert get(path) == expected

        self._create_simple_table(
            "//tmp/t",
            hunks,
            lookup_cache_rows_per_tablet=50,
            tablet_cell_bundle=self.TABLET_CELL_BUNDLE,
        )

        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": _make_value(i)} for i in range(0, 300, 2)]
        insert_rows("//tmp/t", rows)

        expected = [{"key": i, "value": _make_value(i)} for i in range(100, 200, 2)]
        actual = self._read("//tmp/t", range(100, 200, 2), use_lookup_cache=True)
        assert_items_equal(actual, expected)

        _check_performance_counter(dynamic=True, old_value=0, expected=50)

        # Insert rows again to increase last store timestamp.
        rows = [{"key": i, "value": _make_value(2 * i)} for i in range(0, 300, 4)]
        insert_rows("//tmp/t", rows)

        sync_flush_table("//tmp/t")

        # Lookup again. Check that rows are in cache.
        expected = [{"key": i, "value": _make_value(2 * i if i % 4 == 0 else i)} for i in range(100, 200, 2)]
        actual = self._read("//tmp/t", range(100, 200, 2), use_lookup_cache=True)
        assert_items_equal(actual, expected)

        _check_performance_counter(dynamic=True, old_value=50, expected=100)

        # Lookup key without cache.
        self._read("//tmp/t", [2])

        _check_performance_counter(dynamic=False, old_value=0, expected=1)

    @authors("lukyan")
    @pytest.mark.timeout(200)
    @pytest.mark.parametrize("hunks", [False, True])
    def test_lookup_cache_stress(self, hunks):
        set("//sys/@config/chunk_manager/chunk_prolongator/enable", True)
        self._setup_cell(1)

        def _make_value(i):
            return str(i) + ("payload" * (i % 5) if hunks else "")

        create_dynamic_table(
            "//tmp/t",
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "v", "type": "int64"},
                {"name": "a", "type": "int64"},
                {"name": "b", "type": "int64"},
                {"name": "c", "type": "int64"},
                {"name": "s", "type": "string", "max_inline_hunk_size": 12 if hunks else None},
                {"name": "t", "type": "string", "max_inline_hunk_size": 12 if hunks else None}],
            mount_config={"enable_chunk_prolongation": True},
            lookup_cache_rows_per_tablet=100,
            tablet_cell_bundle=self.TABLET_CELL_BUNDLE,
        )

        sync_mount_table("//tmp/t")

        count = 500

        # Decorate to simplify grep.
        def _decorate_key(key):
            return 12300000 + key

        for wave in range(1, 30):
            rows = [{
                "key": _decorate_key(k),
                "v": wave * count + k,
                choice(["a", "b", "c"]): randint(1, 10000),
                choice(["s", "t"]): _make_value(randint(1, 10000))}
                for k in sample(list(range(1, count)), 200)]
            insert_rows("//tmp/t", rows, update=True)
            print_debug("Insert rows ", rows)

            keys = [{"key": _decorate_key(k)} for k in sample(list(range(1, count)), 100)]
            delete_rows("//tmp/t", keys)
            print_debug("Delete rows ", keys)

            for _ in range(1, 10):
                keys = [_decorate_key(k) for k in sample(list(range(1, count)), 10)]

                ts = generate_timestamp()
                no_cache = self._read("//tmp/t", keys, timestamp=ts)
                cache = self._read("//tmp/t", keys, use_lookup_cache=True, timestamp=ts)
                assert no_cache == cache

            sync_flush_table("//tmp/t")

        tablet_profiling = self._get_table_profiling("//tmp/t", tablet_cell_bundle=self.TABLET_CELL_BUNDLE)
        assert tablet_profiling.get_counter(f"{self.COUNTER_NAME}/cache_hits") > 0
        assert tablet_profiling.get_counter(f"{self.COUNTER_NAME}/cache_misses") > 0

    @authors("lukyan")
    @pytest.mark.timeout(200)
    @pytest.mark.parametrize("hunks", [False, True])
    @pytest.mark.parametrize("peer_count", [1, 2])
    def test_lookup_cache_stress2(self, hunks, peer_count):
        set("//sys/@config/chunk_manager/chunk_prolongator/enable", True)
        self._setup_cell(peer_count)

        def _make_value(i):
            return str(i) + ("payload" * (i % 5) if hunks else "")

        create_dynamic_table(
            "//tmp/t",
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "v", "type": "int64"},
                {"name": "i", "type": "int64"},
                {"name": "a", "type": "int64"},
                {"name": "b", "type": "int64"},
                {"name": "c", "type": "int64"},
                {"name": "s", "type": "string", "max_inline_hunk_size": 12 if hunks else None},
                {"name": "t", "type": "string", "max_inline_hunk_size": 12 if hunks else None},
                {"name": "md5", "type": "string"}],
            mount_config={"enable_chunk_prolongation": True},
            lookup_cache_rows_per_tablet=100,
            tablet_cell_bundle=self.TABLET_CELL_BUNDLE,
        )

        sync_mount_table("//tmp/t")

        count = 500

        verify_map = {}
        revision_map = {}

        optional_columns = ["a", "b", "c", "s", "t"]
        required_columns = ["v", "i"]

        def _get_checksum(row):
            row_data = " ".join(str(yson.dumps(row.get(col, yson.YsonEntity())))
                                for col in (required_columns + optional_columns))
            return row_data

        def _check_row(row, check):
            check_values = dict(list(zip(required_columns + optional_columns, check.split(" "))))
            for name, value in row.items():
                if name in ["key", "md5"]:
                    continue
                assert str(yson.dumps(value)) == check_values[name]

        # Decorate to simplify grep.
        def _decorate_key(key):
            return 12300000 + key

        for wave in range(1, 30):
            rows = [{
                "key": _decorate_key(k),
                "v": k,
                "i": wave,
                choice(["a", "b", "c"]): randint(1, 10000),
                choice(["s", "t"]): _make_value(randint(1, 10000))}
                for k in sample(list(range(1, count)), 200)]

            for row in rows:
                key = row["key"]
                item = verify_map.get(key, {})
                item.update(row)
                row["md5"] = _get_checksum(item)
                verify_map[key] = item

            print_debug("Insert rows ", rows)
            insert_rows("//tmp/t", rows, update=True)

            keys = [{"key": _decorate_key(k)} for k in sample(list(range(1, count)), 100)]
            for key in keys:
                if key["key"] in verify_map:
                    del verify_map[key["key"]]
            print_debug("Delete rows ", keys)
            delete_rows("//tmp/t", keys)

            for _ in range(1, 10):
                keys = [_decorate_key(k) for k in sample(list(range(1, count)), 10)]
                lookup_value_columns = \
                    ["key", "md5"] +\
                    required_columns +\
                    sample(optional_columns, randint(2, len(optional_columns)))
                result = self._read(
                    "//tmp/t",
                    keys,
                    column_names=lookup_value_columns,
                    use_lookup_cache=True)

                for row in result:
                    assert row["key"] == _decorate_key(row["v"])
                    _check_row(row, row["md5"])
                    revision = row["i"]
                    assert revision >= revision_map.get(row["key"], 0)
                    revision_map[row["key"]] = revision

            sync_flush_table("//tmp/t")

        if peer_count == 1:
            tablet_profiling = self._get_table_profiling("//tmp/t", tablet_cell_bundle=self.TABLET_CELL_BUNDLE)
            assert tablet_profiling.get_counter(f"{self.COUNTER_NAME}/cache_hits") > 0
            assert tablet_profiling.get_counter(f"{self.COUNTER_NAME}/cache_misses") > 0

    @authors("lukyan")
    @pytest.mark.parametrize("peer_count", [1, 2])
    def test_lookup_cache_hunks_cell_restart(self, peer_count):
        self._setup_cell(peer_count)

        def _make_value(i):
            return str(i) + ("payload" * (i % 5))

        self._create_simple_table(
            "//tmp/t",
            True,  # hunks
            lookup_cache_rows_per_tablet=50,
            tablet_cell_bundle=self.TABLET_CELL_BUNDLE,
        )

        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": _make_value(i)} for i in range(0, 300, 2)]
        insert_rows("//tmp/t", rows)

        cell_id = ls("//sys/tablet_cells")[0]
        peers = get("#" + cell_id + "/@peers")
        leader_address = list(x["address"] for x in peers if x["state"] == "leading")[0]

        build_snapshot(cell_id=cell_id)

        set_node_banned(leader_address, True)
        wait_for_cells([cell_id], decommissioned_addresses=[leader_address])

        expected = [{"key": i, "value": _make_value(i)} for i in range(100, 200, 2)]
        actual = self._read("//tmp/t", range(100, 200, 2), use_lookup_cache=True)
        assert_items_equal(actual, expected)

    @authors("dave11ar", "sabdenovch")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.parametrize("hunks", [False, True])
    @pytest.mark.parametrize("test_size", [30])
    @pytest.mark.parametrize("peer_count", [1, 2])
    def test_lookup_with_timestamp_columns_row_cache(self, optimize_for, hunks, test_size, peer_count):
        path = "//tmp/t"

        self._setup_cell(peer_count)

        def decision(probability):
            return random.random() < probability

        def _make_value(i):
            return str(i) + ("payload" * (i % 5) if hunks else "")

        def _make_value_schema(name):
            schema = {"name": name, "type": "string", "max_inline_hunk_size": 12}

            if hunks:
                schema["max_inline_hunk_size"] = 12

            return schema

        create_dynamic_table(
            path,
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                _make_value_schema("v0"),
                _make_value_schema("v1"),
                _make_value_schema("v2"),
                _make_value_schema("v3"),
                _make_value_schema("v4"),
            ],
            optimize_for=optimize_for,
            lookup_cache_rows_per_tablet=int(test_size / 2),
            tablet_cell_bundle=self.TABLET_CELL_BUNDLE,
        )

        sync_mount_table(path)

        different_values = test_size * 2
        columns = ["key", "v0", "v1", "v2", "$timestamp:v0", "$timestamp:v1", "$timestamp:v2"]
        keys = list(range(0, test_size))

        for k in keys:
            insert_rows(
                path,
                [{
                    "key": k,
                    "v0": _make_value(randint(0, different_values)),
                    "v1": _make_value(randint(0, different_values)),
                    "v2": _make_value(randint(0, different_values)),
                    "v3": _make_value(randint(0, different_values)),
                    "v4": _make_value(randint(0, different_values)),
                }]
            )

        def _update_rows(column):
            for k in keys:
                if decision(1 / 3):
                    insert_rows(
                        path,
                        [{
                            "key": k,
                            column: _make_value(randint(0, test_size)),
                        }],
                        update=True,
                    )

        _update_rows("v3")
        _update_rows("v4")
        _update_rows("v1")
        _update_rows("v2")

        sync_flush_table(path)

        rows = self._read(path, keys, with_timestamps=True)
        rows_map = {row["key"]: row for row in rows}

        assert rows == self._read(path, keys, with_timestamps=True, use_lookup_cache=True)

        for _ in range(test_size * 3):
            test_keys = []
            test_columns = []

            for key in keys:
                if decision(0.2):
                    test_keys.append(key)

            for column in columns:
                if decision(2 / 3):
                    test_columns.append(column)

            if not test_columns or not test_keys:
                continue

            shuffle(test_keys)
            shuffle(test_columns)

            test_rows = self._read(path, test_keys, column_names=test_columns, use_lookup_cache=True, with_timestamps=True)

            for i in range(len(test_keys)):
                row = rows_map[test_keys[i]]

                for column, value in test_rows[i].items():
                    assert value == row[column]

################################################################################


class TestLookupMulticell(TestLookup):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 4
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestLookupRpcProxy(TestLookup):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 4
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True

    @authors("akozhikhov", "alexelexa")
    def test_detailed_lookup_profiling(self):
        table_path = f"//tmp/{generate_uuid()}"
        sync_create_cells(1)
        self._create_simple_table(table_path)
        set(f"{table_path}/@enable_detailed_profiling", True)
        sync_mount_table(table_path)

        rows = [{"key": 1, "value": "one"}]
        insert_rows(table_path, rows)

        node_lookup_duration_histogram = profiler_factory().at_tablet_node(table_path).histogram(
            name="lookup/duration")

        rpc_proxy = ls("//sys/rpc_proxies")[0]

        rpc_driver_config = deepcopy(self.Env.configs["rpc_driver"])
        rpc_driver_config["proxy_addresses"] = [rpc_proxy]
        rpc_driver_config["api_version"] = 3
        rpc_driver = Driver(config=rpc_driver_config)

        proxy_lookup_duration_histogram = profiler_factory().at_rpc_proxy(rpc_proxy).histogram(
            name="rpc_proxy/detailed_table_statistics/lookup_duration",
            fixed_tags={"table_path": table_path, "user": "root"})

        def _check():
            def _check(lookup_duration_histogram):
                try:
                    bins = lookup_duration_histogram.get_bins(verbose=True)
                    bin_counters = [bin["count"] for bin in bins]
                    if sum(bin_counters) != 1:
                        return False
                    if len(bin_counters) < 20:
                        return False
                    return True
                except YtError as e:
                    # TODO(eshcherbin): get rid of this.
                    if "No sensors have been collected so far" not in str(e):
                        raise e

            assert lookup_rows(table_path, [{"key": 1}], driver=rpc_driver) == rows

            try:
                wait(lambda: _check(node_lookup_duration_histogram), iter=5, sleep_backoff=0.5)
                wait(lambda: _check(proxy_lookup_duration_histogram), iter=5, sleep_backoff=0.5)
                return True
            except WaitFailed:
                return False

        wait(lambda: _check())
        assert profiler_factory().at_rpc_proxy(rpc_proxy).get(
            name="rpc_proxy/detailed_table_statistics/lookup_mount_cache_wait_time",
            tags={"table_path": table_path},
            postprocessor=lambda data: data.get('all_time_max'),
            summary_as_max_for_all_time=True,
            export_summary_as_max=True,
            verbose=False,
            default=0) > 0

    @authors("akozhikhov")
    def test_lookup_request_timeout_slack(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")

        keys = [{"key": i} for i in range(100)]
        rows = [{"key": i, "value": str(i)} for i in range(100)]

        insert_rows("//tmp/t", rows)
        assert lookup_rows("//tmp/t", keys, timeout=1000) == rows

        def _set_timeout_slack_options(value):
            set("//sys/rpc_proxies/@config", {"cluster_connection": {"lookup_rows_request_timeout_slack": value}})

            def _config_updated():
                for proxy_name in ls("//sys/rpc_proxies"):
                    config = get("//sys/rpc_proxies/" + proxy_name + "/orchid/dynamic_config_manager/effective_config")
                    if config["cluster_connection"]["lookup_rows_request_timeout_slack"] != value:
                        return False
                return True
            wait(_config_updated)

        assert lookup_rows("//tmp/t", keys, timeout=1000, enable_partial_result=True) == rows

        _set_timeout_slack_options(1)
        assert lookup_rows("//tmp/t", keys, timeout=1000, enable_partial_result=True) == rows

        _set_timeout_slack_options(1000)
        assert lookup_rows("//tmp/t", keys, timeout=1000, enable_partial_result=True,) == []


class TestLookupSequoia(TestLookup):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True
    NUM_SECONDARY_MASTER_CELLS = 2
    NUM_TEST_PARTITIONS = 6

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "chunk_manager": {
            "sequoia_chunk_replicas": {
                "enable": True,
                "enable_sequoia_chunk_refresh": True,
                "enable_global_sequoia_chunk_refresh": False,  # TODO(grphil): Do not apply DELTA_DYNAMIC_MASTER_CONFIG to ground
                "sequoia_chunk_refresh_period": 100,
                "replicas_percentage": 100,
                "fetch_replicas_from_sequoia": True,
            }
        }
    }

    DELTA_NODE_CONFIG = {
        "cluster_connection": {
            "chunk_replica_cache": {
                "enable_sequoia_replicas_locate": True,
                "enable_sequoia_replicas_refresh": True,
                "sequoia_replicas_refresh_period": 1000,
            },
        },
    }

    @authors("aleksandra-zh")
    def test_sequoia_chunk_replica_cache(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": str(i)} for i in range(10)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        def replicas_stored_in_sequoia():
            chunk_ids = get("//tmp/t/@chunk_ids")
            chunk_replicas_rows = select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")
            stored_chunk_ids = {row["chunk_id"] for row in chunk_replicas_rows}
            return all(chunk_id in stored_chunk_ids for chunk_id in chunk_ids)

        wait(replicas_stored_in_sequoia)

        with Restarter(self.Env, NODES_SERVICE):
            pass

        wait(lambda: get("//sys/tablet_cell_bundles/default/@health") == "good")

        keys = [{"key": i} for i in range(10)]
        assert_items_equal(lookup_rows("//tmp/t", keys), rows)
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)

    @authors("aleksandra-zh")
    def test_chunk_replica_cache_switch_to_sequoia1(self):
        def set_sequoia_locate_enabled(enabled):
            update_nodes_dynamic_config({
                "cluster_connection": {
                    "chunk_replica_cache": {
                        "enable_sequoia_replicas_locate": enabled,
                        "enable_sequoia_replicas_refresh": enabled,
                    },
                },
            })

        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")

        set_sequoia_locate_enabled(False)

        rows = [{"key": i, "value": str(i)} for i in range(10)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        keys = [{"key": i} for i in range(10)]
        assert_items_equal(lookup_rows("//tmp/t", keys), rows)
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)

        set_sequoia_locate_enabled(True)

        more_rows = [{"key": i, "value": str(i)} for i in range(10, 20)]
        insert_rows("//tmp/t", more_rows)
        sync_flush_table("//tmp/t")

        all_rows = rows + more_rows
        all_keys = [{"key": i} for i in range(20)]
        assert_items_equal(lookup_rows("//tmp/t", all_keys), all_rows)
        assert_items_equal(select_rows("* from [//tmp/t]"), all_rows)

        set_sequoia_locate_enabled(False)

        even_more_rows = [{"key": i, "value": str(i)} for i in range(20, 30)]
        insert_rows("//tmp/t", even_more_rows)
        sync_flush_table("//tmp/t")

        all_rows += even_more_rows
        all_keys = [{"key": i} for i in range(30)]
        assert_items_equal(lookup_rows("//tmp/t", all_keys), all_rows)
        assert_items_equal(select_rows("* from [//tmp/t]"), all_rows)

    @authors("aleksandra-zh")
    def test_chunk_replica_cache_switch_to_sequoia2(self):
        replication_factor = 3

        def set_sequoia_locate_enabled(enabled):
            update_nodes_dynamic_config({
                "cluster_connection": {
                    "chunk_replica_cache": {
                        "enable_sequoia_replicas_locate": enabled,
                        "enable_sequoia_replicas_refresh": enabled,
                    },
                },
            })

        def replica_addresses(chunk_id):
            return sorted(str(r) for r in get(f"#{chunk_id}/@stored_replicas"))

        def replicas_stored_in_sequoia(chunk_id):
            for row in select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]"):
                if row["chunk_id"] == chunk_id:
                    return len(row["stored_replicas"]) == replication_factor
            return False

        def force_replica_change(chunk_id):
            replicas_before = replica_addresses(chunk_id)
            banned_node = replicas_before[0]
            set_node_banned(banned_node, True)

            def replicated():
                current = replica_addresses(chunk_id)
                return len(current) == replication_factor and banned_node not in current

            wait(replicated)
            assert replica_addresses(chunk_id) != replicas_before
            # Banning a node may unseat the tablet cell leader; wait for the cell
            # to recover before serving lookups.
            wait(lambda: get("//sys/tablet_cell_bundles/default/@health") == "good")
            return banned_node

        sync_create_cells(1)
        self._create_simple_table("//tmp/t", replication_factor=replication_factor)
        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": str(i)} for i in range(10)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        chunk_id = get("//tmp/t/@chunk_ids/0")
        wait(lambda: len(replica_addresses(chunk_id)) == replication_factor)

        keys = [{"key": i} for i in range(10)]
        assert_items_equal(lookup_rows("//tmp/t", keys), rows)

        set_sequoia_locate_enabled(False)

        banned_node = force_replica_change(chunk_id)
        assert_items_equal(lookup_rows("//tmp/t", keys), rows)
        set_node_banned(banned_node, False)

        set_sequoia_locate_enabled(True)
        wait(lambda: replicas_stored_in_sequoia(chunk_id))

        banned_node = force_replica_change(chunk_id)
        wait(lambda: replicas_stored_in_sequoia(chunk_id))
        assert_items_equal(lookup_rows("//tmp/t", keys), rows)
        set_node_banned(banned_node, False)

        set_sequoia_locate_enabled(False)

        banned_node = force_replica_change(chunk_id)
        assert_items_equal(lookup_rows("//tmp/t", keys), rows)
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)
        set_node_banned(banned_node, False)

    @authors("pavook")
    def test_map_chunk_relocation_with_sequoia_locate_and_filtered_node_directory(self):
        update_nodes_dynamic_config(
            value={
                "enable_sequoia_replicas_locate": True,
                "enable_sequoia_replicas_refresh": True,
            },
            path="cluster_connection/chunk_replica_cache",
        )
        update_nodes_dynamic_config(
            value=True,
            path="exec_node/job_controller/job_common/filter_input_node_directory",
        )
        banned_nodes = []
        try:
            create("table", "//tmp/t_seq", attributes={
                "replication_factor": 1,
                "chunk_writer": {"block_size": 4096},
            })
            create("table", "//tmp/t_seq_out")

            chunk0_rows = [{"key": i, "value": "x" * 1024} for i in range(256)]
            chunk1_rows = [{"key": 1000 + i, "value": f"v{i}"} for i in range(10)]
            write_table("//tmp/t_seq", chunk0_rows)
            write_table("<append=%true>//tmp/t_seq", chunk1_rows)

            chunk_ids = get("//tmp/t_seq/@chunk_ids")
            assert len(chunk_ids) == 2

            def replicas_of(cids):
                return {str(r) for cid in cids for r in get(f"#{cid}/@stored_replicas")}

            def get_sequoia_replicas(chunk_id):
                path = DESCRIPTORS.chunk_replicas.get_default_path()
                for row in select_rows_from_ground(f"* from [{path}]"):
                    if row["chunk_id"] == chunk_id:
                        return list(row["stored_replicas"])
                return []

            initial_sequoia_replicas = {}
            for chunk_id in chunk_ids:
                wait(lambda: len(replicas_of([chunk_id])) == 1)
                wait(lambda: len(get_sequoia_replicas(chunk_id)) == 1)
                initial_sequoia_replicas[chunk_id] = get_sequoia_replicas(chunk_id)

            initial_replicas = replicas_of(chunk_ids)
            assert len(initial_replicas) <= 2
            exec_node = next(n for n in ls("//sys/cluster_nodes") if n not in initial_replicas)

            op = map_operation(
                track=False,
                in_="//tmp/t_seq",
                out="//tmp/t_seq_out",
                command=with_breakpoint("BREAKPOINT; cat"),
                spec={
                    "ordered": True,
                    "job_count": 1,
                    "max_failed_job_count": 1,
                    "scheduling_tag_filter": exec_node,
                    "job_io": {
                        "table_reader": {
                            "fail_on_unresolved_node_id": True,
                            "window_size": 1024,
                            "group_size": 1024,
                            "max_buffer_size": 2048,
                            "max_parallel_readers": 1,
                        },
                    },
                },
            )

            (job_id,) = wait_breakpoint(op)

            job_spec = yson.loads(get_job_spec(job_id, omit_node_directory=False))
            items = job_spec["job_spec_ext"]["input_node_directory"]["items"]
            assert len(items) == len({item["node_id"] for item in items})
            spec_addresses = {
                entry["address"]
                for item in items
                for entry in item["node_descriptor"]["addresses"]["entries"]
                if entry["network"] == "default"
            }
            assert spec_addresses == initial_replicas
            assert len(spec_addresses) < self.NUM_NODES

            set("//tmp/t_seq/@replication_factor", len(initial_replicas) + 2)
            for chunk_id in chunk_ids:
                wait(lambda: len(replicas_of([chunk_id]) - initial_replicas) >= 2)

            for node in initial_replicas:
                set_node_banned(node, True)
                banned_nodes.append(node)

            set("//tmp/t_seq/@replication_factor", 2)

            for chunk_id in chunk_ids:
                wait(lambda: replicas_of([chunk_id]).isdisjoint(initial_replicas))
                wait(lambda: (
                    len(get_sequoia_replicas(chunk_id)) >= 1
                    and all(
                        r not in initial_sequoia_replicas[chunk_id]
                        for r in get_sequoia_replicas(chunk_id)
                    )
                ))

            release_breakpoint()
            op.track()

            assert read_table("//tmp/t_seq_out") == chunk0_rows + chunk1_rows
        finally:
            for node in banned_nodes:
                set_node_banned(node, False)
            for node in banned_nodes:
                wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")
            wait(lambda: get("//sys/tablet_cell_bundles/default/@health") == "good")
            update_nodes_dynamic_config(
                value=False,
                path="exec_node/job_controller/job_common/filter_input_node_directory",
            )


################################################################################


class TestLookupOutThrottlingLegacyThrottler(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    DELTA_NODE_CONFIG = {
        "enable_fair_throttler": False,
        "query_agent":  {
            "account_user_backend_out_traffic": True,
        }
    }

    @authors("capone212")
    def test_lookup_repeated_keys(self):
        update_nodes_dynamic_config({
            "query_agent" : {
                "account_user_backend_out_traffic" : True,
            }
        })
        sync_create_cells(1)

        self._create_simple_table("//tmp/t")
        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": str(i)} for i in range(10)]
        insert_rows("//tmp/t", rows)

        keys = [{"key": i % 2} for i in range(10)]
        expected = [{"key": i % 2, "value": str(i % 2)} for i in range(10)]
        assert lookup_rows("//tmp/t", keys) == expected

        expected = [{"value": str(i % 2)} for i in range(10)]
        assert lookup_rows("//tmp/t", keys, column_names=["value"]) == expected

################################################################################


class TestLookupOutThrottlingFairThrottler(TestLookupOutThrottlingLegacyThrottler):
    ENABLE_MULTIDAEMON = True
    DELTA_NODE_CONFIG = {
        "enable_fair_throttler": True,
        "query_agent":  {
            "account_user_backend_out_traffic": True,
        }
    }
