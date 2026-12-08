from collections import defaultdict
from . import test_lookup

from yt_env_setup import find_ut_file, skip_if_rpc_driver_backend

from yt_dynamic_tables_base import DynamicTablesBase

from yt_helpers import profiler_factory

from yt_commands import (
    alter_table, authors, create_dynamic_table, explain_query, wait, create, ls, get, set, move, create_user, make_ace,
    insert_rows, raises_yt_error, remount_table, select_rows, delete_rows, sorted_dicts, generate_timestamp, generate_uuid,
    write_local_file, reshard_table, sync_create_cells, sync_mount_table, sync_unmount_table, sync_flush_table,
    WaitFailed, create_table_replica, sync_enable_table_replica, update_nodes_dynamic_config,
    mount_table, freeze_table, unfreeze_table, wait_for_tablet_state, print_debug)


from yt_type_helpers import (
    decimal_type,
    make_column,
    make_sorted_column,
    optional_type,
    struct_type,
)

import yt_error_codes

from yt.environment.helpers import assert_items_equal
from yt.common import YtError
import yt.yson as yson

from yt_driver_bindings import Driver

from flaky import flaky
import pytest

from copy import deepcopy
from itertools import product
from random import randint, shuffle
from math import isnan
import os
import time
import builtins
import functools

##################################################################


class TestQuery(DynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 2
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1
    USE_DYNAMIC_TABLES = True

    DELTA_DRIVER_CONFIG = {
        "client_cache": {"capacity": 10, "shard_count": 1},
        "function_registry_cache": {
            "expire_after_successful_update_time": 3000,
            "expire_after_failed_update_time": 3000,
            "refresh_time": 2000
        },
    }

    DELTA_RPC_DRIVER_CONFIG = DELTA_DRIVER_CONFIG

    def _sample_data(self, path="//tmp/t", chunks=3, stripe=3):
        pivot_keys = [[]]
        if chunks > 1:
            pivot_keys += [[stripe * i] for i in range(1, chunks)]
        create(
            "table",
            path,
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64"},
                ],
                "pivot_keys": pivot_keys
            },
        )

        sync_mount_table(path)

        data = [
            {"a": (i * stripe + j), "b": (i * stripe + j) * 10}
            for i in range(chunks)
            for j in range(1, 1 + stripe)
        ]
        if data:
            insert_rows(path, data)

    def _create_table(self, path, schema, data, optimize_for="lookup"):
        create(
            "table",
            path,
            attributes={
                "dynamic": True,
                "optimize_for": optimize_for,
                "schema": schema,
            },
        )

        sync_mount_table(path)
        insert_rows(path, data)

    def _create_replicated_table(self, path, schema, data):
        create(
            "replicated_table",
            path,
            attributes={
                "dynamic": True,
                "schema": schema,
            },
        )
        replica_id = create_table_replica(path, self.get_cluster_name(0), path + "_replica", attributes={
            "mode": "sync"
        })
        create(
            "table",
            path + "_replica",
            attributes={
                "dynamic": True,
                "schema": schema,
                "upstream_replica_id": replica_id
            })

        sync_enable_table_replica(replica_id)

        sync_mount_table(path)
        sync_mount_table(path + "_replica")
        insert_rows(path, data)

    @authors("sandello")
    def test_simple(self):
        sync_create_cells(1)
        for i in range(0, 50, 10):
            path = "//tmp/t{0}".format(i)

            self._sample_data(path=path, chunks=i, stripe=10)
            result = select_rows("a, b from [{}]".format(path), verbose=False)

            assert len(result) == 10 * i

    @authors("lukyan")
    def test_response_parameters(self):
        sync_create_cells(3)
        self._sample_data(path="//tmp/t")
        response_parameters = {}
        select_rows(
            "sum(1) from [//tmp/t] group by b with totals limit 10",
            response_parameters=response_parameters,
            enable_statistics=True)
        assert "read_time" in response_parameters
        assert "grouped_row_count" in response_parameters

        response_parameters = {}
        select_rows(
            "sum(1) from [//tmp/t] join [//tmp/t] J on (b / 10) % 3 * 3 = J.a group by 1",
            response_parameters=response_parameters,
            enable_statistics=True)

        while "inner_statistics" in response_parameters:
            assert len(response_parameters["inner_statistics"]) == 1
            response_parameters = response_parameters["inner_statistics"][0]

    @authors("lukyan")
    def test_full_scan(self):
        sync_create_cells(1)
        self._sample_data(path="//tmp/t")
        with raises_yt_error("Primary table key is not used in the where clause"):
            select_rows("* from [//tmp/t]", allow_full_scan=False)

    @authors("lukyan")
    def test_execution_pool(self):
        create_user("u")
        sync_create_cells(1)
        self._sample_data(path="//tmp/t")

        create("map_node", "//sys/ql_pools/configured_pool", attributes={
            "weight": 10.0,
            "acl": [make_ace("allow", "u", "use")]
        })
        select_rows(
            "* from [//tmp/t]",
            allow_full_scan=True,
            execution_pool="configured_pool",
            authenticated_user="u",
        )

        select_rows(
            "* from [//tmp/t]",
            allow_full_scan=True,
            execution_pool="unconfigured_pool",
            authenticated_user="u",
        )

        create("map_node", "//sys/ql_pools/secured_pool")
        with raises_yt_error("Access denied"):
            select_rows(
                "* from [//tmp/t]",
                allow_full_scan=True,
                execution_pool="secured_pool",
                authenticated_user="u",
            )

    @authors("sandello")
    def test_project1(self):
        sync_create_cells(1)
        self._sample_data(path="//tmp/t")
        expected = [{"s": 2 * i + 10 * i - 1} for i in range(1, 10)]

        actual = select_rows("2 * a + b - 1 as s from [//tmp/t]")
        assert_items_equal(actual, expected)

        actual = select_rows("2 * a + b - 1 as s from [//tmp/t] limit 1000")
        assert expected == actual

    @authors("sandello")
    def test_group_by1(self):
        sync_create_cells(1)
        self._sample_data(path="//tmp/t")
        expected = [{"s": 450}]

        actual = select_rows("sum(b) as s from [//tmp/t] group by 1 as k")
        assert_items_equal(actual, expected)

    @authors("sandello", "lukyan", "asaitgalin")
    def test_group_by2(self):
        sync_create_cells(1)
        self._sample_data(path="//tmp/t")
        expected = [{"k": 0, "s": 200}, {"k": 1, "s": 250}]

        actual = select_rows("k, sum(b) as s from [//tmp/t] group by a % 2 as k")
        assert_items_equal(actual, expected)

    @authors("lukyan")
    def test_group_by_primary_prefix(self):
        sync_create_cells(1)

        tt = "//tmp/t"

        create(
            "table",
            tt,
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64", "sort_order": "ascending"},
                    {"name": "v", "type": "int64"},
                ],
            },
        )

        reshard_table(tt, [[], [3, 3], [6, 6]])
        sync_mount_table(tt)

        data = [{"a": i // 10, "b": i % 10, "v": i} for i in range(100)]
        insert_rows(tt, data)

        grouped = {}
        for item in data:
            key = (item["a"], item["v"] % 2)
            if key not in grouped:
                grouped[key] = 0
            grouped[key] += item["b"]

        expected = [{"k": k, "x": x, "s": s} for (k, x), s in list(grouped.items())]
        actual = select_rows("k, x, sum(b) as s from [//tmp/t] group by a as k, v % 2 as x")
        assert_items_equal(actual, expected)

    @authors("lukyan")
    def test_group_by_disjoint(self):
        sync_create_cells(1)

        tt = "//tmp/t"
        tj = "//tmp/j"

        create(
            "table",
            tt,
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "dummy", "type": "int64"},
                ],
            },
        )

        reshard_table(tt, [[], [3], [6]])
        sync_mount_table(tt)

        insert_rows(tt, [{"a": i} for i in range(10)])

        create(
            "table",
            tj,
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64", "sort_order": "ascending"},
                    {"name": "v", "type": "int64"},
                ],
            },
        )

        reshard_table(tj, [[], [3, 6], [6, 6]])
        sync_mount_table(tj)

        data = [{"a": i // 10, "b": i % 10, "v": i} for i in range(100)]
        insert_rows(tj, data)

        grouped = {}
        for item in data:
            key = (item["a"], item["v"] % 2)
            if key not in grouped:
                grouped[key] = 0
            grouped[key] += item["b"]

        expected = [{"k": k, "x": x, "s": s} for (k, x), s in list(grouped.items())]
        actual = select_rows("k, x, sum(b) as s from [//tmp/t] join [//tmp/j] using a group by a as k, v % 2 as x")
        assert_items_equal(actual, expected)

    @authors("lukyan")
    def test_having(self):
        sync_create_cells(3)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64"},
                ],
            },
        )

        sync_mount_table("//tmp/t")

        data = [{"a": i, "b": i * 10} for i in range(0, 100)]
        insert_rows("//tmp/t", data)

        expected = [{"k": 0, "aa": 49.0, "mb": 0, "ab": 490.0}]
        actual = select_rows(
            """
            k, avg(a) as aa, min(b) as mb, avg(b) as ab
            from [//tmp/t]
            group by a % 2 as k
            having mb < 5"""
        )
        assert expected == actual

    @authors("lbrown")
    def test_merging_group_by(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64"},
                ],
            },
        )

        pivots = [[i * 5] for i in range(0, 20)]
        pivots.insert(0, [])
        reshard_table("//tmp/t", pivots)

        sync_mount_table("//tmp/t")

        data = [{"a": i, "b": i * 10} for i in range(0, 100)]
        insert_rows("//tmp/t", data)

        expected = [
            {"k": 0, "aa": 49.0, "mb": 0, "ab": 490.0},
            {"k": 1, "aa": 50.0, "mb": 10, "ab": 500.0},
        ]
        actual = select_rows(
            """
            k, avg(a) as aa, min(b) as mb, avg(b) as ab
            from [//tmp/t]
            group by a % 2 as k
            order by k limit 2"""
        )
        assert expected == actual

    @authors("lbrown")
    def test_merging_group_by2(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "string"},
                ],
            },
        )

        pivots = [[i * 5] for i in range(0, 20)]
        pivots.insert(0, [])
        reshard_table("//tmp/t", pivots)

        sync_mount_table("//tmp/t")

        data = [{"a": i, "b": str(i)} for i in range(0, 100)]
        insert_rows("//tmp/t", data)

        expected = [{"k": 0, "m": "98"}, {"k": 1, "m": "99"}]
        actual = select_rows("k, max(b) as m from [//tmp/t] group by a % 2 as k order by k limit 2")
        assert expected == actual

    @authors("lukyan")
    def test_limit(self):
        sync_create_cells(1)

        self._sample_data(path="//tmp/t")

        expected = [{"a": 1, "b": 10}]
        actual = select_rows("* from [//tmp/t] limit 1")
        assert expected == actual

    @authors("lukyan")
    def test_order_by(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "k", "type": "int64", "sort_order": "ascending"},
                    {"name": "u", "type": "int64"},
                    {"name": "v", "type": "int64"},
                ],
            },
        )

        sync_mount_table("//tmp/t")

        values = [i for i in range(0, 300)]
        shuffle(values)

        data = [{"k": i, "v": values[i], "u": randint(0, 1000)} for i in range(0, 100)]
        insert_rows("//tmp/t", data)

        def pick_items(row, items):
            return dict((col, v) for col, v in row.items() if col in items)

        filtered = [pick_items(row, ["k", "v"]) for row in data if row["u"] > 500]
        expected = sorted(filtered, key=functools.cmp_to_key(lambda x, y: x["v"] - y["v"]))[0:10]

        actual = select_rows("k, v from [//tmp/t] where u > 500 order by v limit 10")
        assert expected == actual

        expected = sorted(filtered, key=functools.cmp_to_key(lambda x, y: x["v"] - y["v"]))[20:30]

        actual = select_rows("k, v from [//tmp/t] where u > 500 order by v offset 20 limit 10")
        assert expected == actual

    @authors("lukyan")
    def test_keys_coordination(self):
        sync_create_cells(1)

        # Test coordination of keys via join.
        # 1. Full keys
        # 2. Prefix

        # Pivot is prefix
        # Pivot is full key

        tt = "//tmp/t"
        tj = "//tmp/j"

        create(
            "table",
            tt,
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "dummy", "type": "int64"},
                ],
            },
        )

        reshard_table(tt, [[], [3], [6]])
        sync_mount_table(tt)

        insert_rows(tt, [{"a": i} for i in range(10)])

        create(
            "table",
            tj,
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "b", "type": "int64", "sort_order": "ascending"},
                    {"name": "c", "type": "int64", "sort_order": "ascending"},
                    {"name": "v", "type": "int64"},
                ],
            },
        )

        reshard_table(tj, [[], [3, 6], [6, 6]])
        sync_mount_table(tj)

        data = [{"b": i // 10, "c": i % 10, "v": i} for i in range(100)]
        insert_rows(tj, data)

        expected = [dict(list(row.items()) + [("a", row["b"])]) for row in data]

        actual = select_rows("a, b, c, v from [//tmp/t] join [//tmp/j] on a = b")
        assert_items_equal(actual, expected)

        actual = select_rows("a, b, c, v from [//tmp/t] join [//tmp/j] on (a + 0) = b")
        assert_items_equal(actual, expected)

        insert_rows(tt, [{"a": i} for i in range(100)])

        expected = [dict(list(row.items()) + [("a", row["b"] * 10 + row["c"])]) for row in data]

        actual = select_rows("a, b, c, v from [//tmp/t] join [//tmp/j] on (a / 10, a % 10) = (b, c)")
        assert_items_equal(actual, expected)

        actual = select_rows("a, b, c, v from [//tmp/t] join [//tmp/j] on (a / 10, a % 10) = (b, c) where a = 36")
        assert_items_equal(actual, [expected[36]])

    @authors("lukyan")
    def test_inefficient_join(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/jl",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64"},
            ],
            [],
            "scan",
        )

        self._create_table(
            "//tmp/jr",
            [
                {"name": "c", "type": "int64", "sort_order": "ascending"},
                {"name": "d", "type": "int64"},
            ],
            [],
            "scan",
        )

        with raises_yt_error("Foreign table key is not used in the join clause"):
            select_rows(
                "* from [//tmp/jl] join [//tmp/jr] on b = d",
                allow_join_without_index=False,
            )

    @authors("lukyan")
    def test_join_via_in(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/jl",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64"},
            ],
            [
                {"a": 1, "b": 1},
                {"a": 2, "b": 3},
                {"a": 3, "b": 6},
                {"a": 4, "b": 1},
                {"a": 5, "b": 3},
                {"a": 6, "b": 6}
            ],
            "scan",
        )

        self._create_table(
            "//tmp/jr",
            [
                {"name": "c", "type": "int64", "sort_order": "ascending"},
                {"name": "d", "type": "int64", "sort_order": "ascending"},
                {"name": "e", "type": "string"}
            ],
            [
                {"c": 1, "d": 2, "e": "a"},
                {"c": 2, "d": 1, "e": "b"},
                {"c": 2, "d": 2, "e": "c"},
                {"c": 2, "d": 3, "e": "d"},
                {"c": 2, "d": 4, "e": "e"},
                {"c": 2, "d": 5, "e": "f"},
                {"c": 2, "d": 6, "e": "g"},
                {"c": 3, "d": 1, "e": "h"},
            ],
            "scan",
        )

        expected = [
            {"a": 1, "b": 1, "c": 2, "d": 1, "e": "b"},
            {"a": 2, "b": 3, "c": 2, "d": 3, "e": "d"},
            {"a": 3, "b": 6, "c": 2, "d": 6, "e": "g"},
            {"a": 4, "b": 1, "c": 2, "d": 1, "e": "b"},
            {"a": 5, "b": 3, "c": 2, "d": 3, "e": "d"},
            {"a": 6, "b": 6, "c": 2, "d": 6, "e": "g"},
        ]

        actual = select_rows(
            "* from [//tmp/jl] join [//tmp/jr] on b = d and c = 2",
            allow_join_without_index=True,
            max_subqueries=1,
        )

        assert sorted_dicts(expected) == sorted_dicts(actual)

        read_count_path = "//tmp/jr/@tablets/0/performance_counters/dynamic_row_read_count"
        wait(lambda: get(read_count_path) > 0)
        assert get(read_count_path) == 3

    @authors("lukyan")
    def test_join(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/jl",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "int64"},
            ],
            [
                {"a": 1, "b": 2, "c": 80},
                {"a": 1, "b": 3, "c": 71},
                {"a": 1, "b": 4, "c": 62},
                {"a": 2, "b": 1, "c": 53},
                {"a": 2, "b": 2, "c": 44},
                {"a": 2, "b": 3, "c": 35},
                {"a": 2, "b": 4, "c": 26},
                {"a": 3, "b": 1, "c": 17},
            ],
            "scan",
        )

        self._create_table(
            "//tmp/jr",
            [
                {"name": "c", "type": "int64", "sort_order": "ascending"},
                {"name": "d", "type": "int64"},
                {"name": "e", "type": "int64"},
            ],
            [
                {"d": 1, "e": 2, "c": 80},
                {"d": 1, "e": 3, "c": 71},
                {"d": 1, "e": 4, "c": 62},
                {"d": 2, "e": 1, "c": 53},
                {"d": 2, "e": 2, "c": 44},
                {"d": 2, "e": 3, "c": 35},
                {"d": 2, "e": 4, "c": 26},
                {"d": 3, "e": 1, "c": 17},
            ],
            "scan",
        )

        expected = [
            {"a": 1, "b": 2, "c": 80, "d": 1, "e": 2},
            {"a": 1, "b": 3, "c": 71, "d": 1, "e": 3},
            {"a": 1, "b": 4, "c": 62, "d": 1, "e": 4},
            {"a": 2, "b": 1, "c": 53, "d": 2, "e": 1},
            {"a": 2, "b": 2, "c": 44, "d": 2, "e": 2},
            {"a": 2, "b": 3, "c": 35, "d": 2, "e": 3},
            {"a": 2, "b": 4, "c": 26, "d": 2, "e": 4},
            {"a": 3, "b": 1, "c": 17, "d": 3, "e": 1},
        ]

        actual = select_rows("* from [//tmp/jl] join [//tmp/jr] using c where a < 4")
        assert sorted_dicts(expected) == sorted_dicts(actual)

        expected = [{"a": 2, "b": 1, "c": 53, "d": 2, "e": 1}]

        actual = select_rows("* from [//tmp/jl] join [//tmp/jr] using c where (a, b) IN ((2, 1))")
        assert expected == actual

        expected = [{"l.a": 2, "l.b": 1, "l.c": 53, "r.c": 53, "r.d": 2, "r.e": 1}]

        actual = select_rows(
            """
            * from [//tmp/jl] as l
            join [//tmp/jr] as r on l.c + 1 = r.c + 1
             where (l.a, l.b) in ((2, 1))""",
            allow_join_without_index=True,
        )
        assert expected == actual

    @authors("lukyan")
    def test_join_common_prefix(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/jl",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "int64"},
            ],
            [
                {"a": 1, "b": 2, "c": 80},
                {"a": 1, "b": 3, "c": 71},
                {"a": 1, "b": 4, "c": 62},
                {"a": 2, "b": 1, "c": 53},
                {"a": 2, "b": 2, "c": 44},
                {"a": 2, "b": 3, "c": 35},
                {"a": 2, "b": 4, "c": 26},
                {"a": 3, "b": 1, "c": 17},
            ],
            "scan",
        )

        self._create_table(
            "//tmp/jr",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64", "sort_order": "ascending"},
                {"name": "d", "type": "int64"},
            ],
            [
                {"a": 1, "b": 2, "d": 80},
                {"a": 1, "b": 4, "d": 62},
                {"a": 2, "b": 1, "d": 53},
                {"a": 2, "b": 3, "d": 35},
                {"a": 3, "b": 1, "d": 17},
            ],
            "scan",
        )

        expected = [
            {"a": 1, "b": 2, "c": 80, "d": 80},
            {"a": 1, "b": 3, "c": 71, "d": None},
            {"a": 1, "b": 4, "c": 62, "d": 62},
            {"a": 2, "b": 1, "c": 53, "d": 53},
            {"a": 2, "b": 2, "c": 44, "d": None},
            {"a": 2, "b": 3, "c": 35, "d": 35},
            {"a": 2, "b": 4, "c": 26, "d": None},
            {"a": 3, "b": 1, "c": 17, "d": 17},
        ]

        actual = select_rows("* from [//tmp/jl] left join [//tmp/jr] using a, b")
        assert sorted_dicts(expected) == sorted_dicts(actual)

    @authors("lukyan")
    def test_join_common_prefix2(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/jl",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "int64"},
            ],
            [{"a": 1, "c": 3}],
            "scan",
        )

        self._create_table(
            "//tmp/jr",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64", "sort_order": "ascending"},
                {"name": "d", "type": "int64"},
            ],
            [{"a": 1, "b": 2, "d": 4}],
            "scan",
        )

        expected = [{"l.a": 1, "r.a": 1, "r.b": 2, "l.c": 3, "r.d": 4}]

        actual = select_rows("* from [//tmp/jl] l left join [//tmp/jr] r on (l.a, 2) = (r.a, r.b) where l.a = 1")
        assert sorted_dicts(expected) == sorted_dicts(actual)

    @authors("lukyan")
    def test_join_common_prefix3(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/jl",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "int64", "sort_order": "ascending"},
                {"name": "d", "type": "int64"},
            ],
            [
                {"a": 1, "c": 1},
                {"a": 1, "c": 2},
                {"a": 1, "c": 3},
                {"a": 1, "c": 4},
                {"a": 1, "c": 5},
                {"a": 1, "c": 6},
                {"a": 1, "c": 7},
                {"a": 1, "c": 8},
            ],
            "scan",
        )

        self._create_table(
            "//tmp/jr",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "int64"},
            ],
            [
                {"a": 1, "b": 1, "c": 2},
                {"a": 1, "b": 2, "c": 4},
                {"a": 1, "b": 3, "c": 3},
                {"a": 1, "b": 4, "c": 1},
                {"a": 1, "b": 5, "c": 5},
                {"a": 1, "b": 6, "c": 8},
                {"a": 1, "b": 7, "c": 7},
                {"a": 1, "b": 8, "c": 6},
            ],
            "scan",
        )

        expected = [
            {"l.a": 1, "l.c": 1, "r.a": 1, "r.b": 4, "r.c": 1},
            {"l.a": 1, "l.c": 2, "r.a": 1, "r.b": 1, "r.c": 2},
            {"l.a": 1, "l.c": 3, "r.a": 1, "r.b": 3, "r.c": 3},
            {"l.a": 1, "l.c": 4, "r.a": 1, "r.b": 2, "r.c": 4},
            {"l.a": 1, "l.c": 5, "r.a": 1, "r.b": 5, "r.c": 5},
            {"l.a": 1, "l.c": 6, "r.a": 1, "r.b": 8, "r.c": 6},
            {"l.a": 1, "l.c": 7, "r.a": 1, "r.b": 7, "r.c": 7},
            {"l.a": 1, "l.c": 8, "r.a": 1, "r.b": 6, "r.c": 8},
        ]

        actual = select_rows("l.a, l.c, r.a, r.b, r.c from [//tmp/jl] as l left join [//tmp/jr] as r on (l.a, l.c) = (r.a, r.c) where l.a = 1")
        assert sorted_dicts(expected) == sorted_dicts(actual)

    @authors("lukyan")
    def test_join_common_prefix_limit(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/jl",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64"},
            ],
            [
                {"a": 1, "b": 2},
                {"a": 2, "b": 3},
                {"a": 3, "b": 4},
                {"a": 4, "b": 1},
                {"a": 5, "b": 2},
                {"a": 6, "b": 3},
                {"a": 7, "b": 4},
                {"a": 8, "b": 1},
            ],
            "scan",
        )

        self._create_table(
            "//tmp/jr",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "int64"},
            ],
            [
                {"a": 1, "c": 80},
                {"a": 3, "c": 62},
                {"a": 4, "c": 53},
                {"a": 6, "c": 17},
            ],
            "scan",
        )

        expected = [
            {"a": 2, "b": 3, "c": None},
            {"a": 5, "b": 2, "c": None},
        ]

        actual = select_rows("* from [//tmp/jl] left join [//tmp/jr] using a where c = null and a between 2 and 7 limit 2")
        assert sorted_dicts(expected) == sorted_dicts(actual)

    @authors("lukyan")
    def test_join_many(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/a",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "string"},
            ],
            [
                {"a": 1, "c": "a"},
                {"a": 2, "c": "b"},
                {"a": 3, "c": "c"},
                {"a": 4, "c": "a"},
                {"a": 5, "c": "b"},
                {"a": 6, "c": "c"},
            ],
        )

        self._create_table(
            "//tmp/b",
            [
                {"name": "b", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "string"},
                {"name": "d", "type": "string"},
            ],
            [
                {"b": 100, "c": "a", "d": "X"},
                {"b": 200, "c": "b", "d": "Y"},
                {"b": 300, "c": "c", "d": "X"},
                {"b": 400, "c": "a", "d": "Y"},
                {"b": 500, "c": "b", "d": "X"},
                {"b": 600, "c": "c", "d": "Y"},
            ],
        )

        self._create_table(
            "//tmp/c",
            [
                {"name": "d", "type": "string", "sort_order": "ascending"},
                {"name": "e", "type": "int64"},
            ],
            [{"d": "X", "e": 1234}, {"d": "Y", "e": 5678}],
        )

        expected = [
            {"a": 2, "c": "b", "b": 200, "d": "Y", "e": 5678},
            {"a": 2, "c": "b", "b": 500, "d": "X", "e": 1234},
            {"a": 3, "c": "c", "b": 300, "d": "X", "e": 1234},
            {"a": 3, "c": "c", "b": 600, "d": "Y", "e": 5678},
            {"a": 4, "c": "a", "b": 100, "d": "X", "e": 1234},
            {"a": 4, "c": "a", "b": 400, "d": "Y", "e": 5678},
        ]

        actual = select_rows(
            "* from [//tmp/a] join [//tmp/b] using c join [//tmp/c] using d where a in (2,3,4)",
            allow_join_without_index=True,
        )
        assert sorted_dicts(expected) == sorted_dicts(actual)

    @authors("dtorilov")
    def test_yt_22385(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/t",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64"},
            ],
            [
                {"a": 0, "b": 1},
                {"a": 1, "b": 2},
            ],
        )

        expected = [
            {"t1.a": 0, "t1.b": 1, "t2.a": 0, "t2.b": 1, "t3.a": 0, "t3.b": 1},
            {"t1.a": 1, "t1.b": 2, "t2.a": 1, "t2.b": 2, "t3.a": 1, "t3.b": 2},
        ]

        actual = select_rows(
            "* from [//tmp/t] t1 join [//tmp/t] t2 on (t1.a + 0) = (t2.a) join [//tmp/t] t3 on (t1.a + 0) = (t3.a)",
            allow_join_without_index=True,
        )
        assert sorted_dicts(expected) == sorted_dicts(actual)

    @authors("lukyan")
    def test_types(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "boolean"},
                    {"name": "c", "type": "string"},
                    {"name": "d", "type": "uint64"},
                ],
            },
        )
        sync_mount_table("//tmp/t")

        format = yson.loads(b"<format=text>yson")
        insert_rows(
            "//tmp/t",
            b'{a=10;b=%false;c="hello";d=32u};{a=20;b=%true;c="world";d=64u};',
            input_format=format,
            is_raw=True,
        )

        assert (
            select_rows('a, b, c, d from [//tmp/t] where c="hello"', output_format=format)
            == b'{"a"=10;"b"=%false;"c"="hello";"d"=32u;};\n'
        )

    @authors("lukyan")
    def test_tablets(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "int64"},
                ],
            },
        )

        sync_mount_table("//tmp/t")

        stripe = 10

        for i in range(0, 10):
            data = [{"key": (i * stripe + j), "value": (i * stripe + j) * 10} for j in range(1, 1 + stripe)]
            insert_rows("//tmp/t", data)

        sync_unmount_table("//tmp/t")
        reshard_table("//tmp/t", [[], [10], [30], [50], [70], [90]])
        sync_mount_table("//tmp/t", first_tablet_index=0, last_tablet_index=2)

        select_rows("* from [//tmp/t] where key < 50")

        with raises_yt_error("Cannot read from tablet .*"):
            select_rows("* from [//tmp/t] where key < 51")

    @authors("babenko", "savrus", "lukyan")
    def test_computed_column_simple(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "schema": [
                    {
                        "name": "hash",
                        "type": "int64",
                        "expression": "key * 33",
                        "sort_order": "ascending",
                    },
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "int64"},
                ],
            },
        )
        reshard_table("//tmp/t", [[]] + [[i] for i in range(1, 100 * 33, 1000)])
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": i * 2} for i in range(0, 100)])

        expected = [{"hash": 42 * 33, "key": 42, "value": 42 * 2}]
        actual = select_rows("* from [//tmp/t] where key = 42")
        assert_items_equal(actual, expected)

        expected = [{"hash": i * 33, "key": i, "value": i * 2} for i in range(10, 80)]
        actual = sorted_dicts(select_rows("* from [//tmp/t] where key >= 10 and key < 80"))
        assert_items_equal(actual, expected)

        expected = [{"hash": i * 33, "key": i, "value": i * 2} for i in [10, 20, 30]]
        actual = sorted_dicts(select_rows("* from [//tmp/t] where key in (10, 20, 30)"))
        assert_items_equal(actual, expected)

    @authors("savrus")
    def test_computed_column_far_divide(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {
                        "name": "hash",
                        "type": "int64",
                        "expression": "key2 / 2",
                        "sort_order": "ascending",
                    },
                    {"name": "key1", "type": "int64", "sort_order": "ascending"},
                    {"name": "key2", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "int64"},
                ],
            },
        )

        reshard_table("//tmp/t", [[]] + [[i] for i in range(1, 500, 10)])
        sync_mount_table("//tmp/t")

        def expected(key_range):
            return [{"hash": i // 2, "key1": i, "key2": i, "value": i * 2} for i in key_range]

        insert_rows("//tmp/t", [{"key1": i, "key2": i, "value": i * 2} for i in range(0, 1000)])

        actual = select_rows("* from [//tmp/t] where key2 = 42")
        assert_items_equal(actual, expected([42]))

        actual = sorted_dicts(select_rows("* from [//tmp/t] where key2 >= 10 and key2 < 80"))
        assert_items_equal(actual, expected(range(10, 80)))

        actual = sorted_dicts(select_rows("* from [//tmp/t] where key2 in (10, 20, 30)"))
        assert_items_equal(actual, expected([10, 20, 30]))

        actual = sorted_dicts(select_rows("* from [//tmp/t] where key2 in (10, 20, 30) and key1 in (30, 40)"))
        assert_items_equal(actual, expected([30]))

    @authors("savrus")
    def test_computed_column_modulo(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {
                        "name": "hash",
                        "type": "int64",
                        "expression": "key2 % 2",
                        "sort_order": "ascending",
                    },
                    {"name": "key1", "type": "int64", "sort_order": "ascending"},
                    {"name": "key2", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "int64"},
                ],
            },
        )

        reshard_table("//tmp/t", [[]] + [[i] for i in range(1, 500, 10)])
        sync_mount_table("//tmp/t")

        def expected(key_range):
            return [{"hash": i % 2, "key1": i, "key2": i, "value": i * 2} for i in key_range]

        insert_rows("//tmp/t", [{"key1": i, "key2": i, "value": i * 2} for i in range(0, 1000)])

        actual = select_rows("* from [//tmp/t] where key2 = 42")
        assert_items_equal(actual, expected([42]))

        actual = sorted_dicts(select_rows("* from [//tmp/t] where key1 >= 10 and key1 < 80"))
        assert_items_equal(actual, expected(range(10, 80)))

        actual = sorted_dicts(select_rows("* from [//tmp/t] where key1 in (10, 20, 30)"))
        assert_items_equal(actual, expected([10, 20, 30]))

        actual = sorted_dicts(select_rows("* from [//tmp/t] where key1 in (10, 20, 30) and key2 in (30, 40)"))
        assert_items_equal(actual, expected([30]))

    @authors("lbrown")
    def test_udf(self):
        registry_path = "//tmp/udfs"
        create("map_node", registry_path)

        abs_path = os.path.join(registry_path, "abs_udf")
        create(
            "file",
            abs_path,
            attributes={
                "function_descriptor": {
                    "name": "abs_udf",
                    "argument_types": [{"tag": "concrete_type", "value": "int64"}],
                    "result_type": {"tag": "concrete_type", "value": "int64"},
                    "calling_convention": "simple",
                }
            },
        )

        local_implementation_path = find_ut_file("test_udfs.bc")
        write_local_file(abs_path, local_implementation_path)

        sync_create_cells(1)
        self._sample_data(path="//tmp/u")
        expected = [{"s": 2 * i} for i in range(1, 10)]
        actual = select_rows("abs_udf(-2 * a) as s from [//tmp/u]")
        assert_items_equal(actual, expected)

    @authors("prime")
    def test_empty_udf(self):
        registry_path = "//tmp/udfs"
        create("map_node", registry_path)

        abs_path = os.path.join(registry_path, "empty_udf")
        create(
            "file",
            abs_path,
            attributes={
                "function_descriptor": {
                    "name": "empty_udf",
                    "argument_types": [{"tag": "concrete_type", "value": "int64"}],
                    "result_type": {"tag": "concrete_type", "value": "int64"},
                    "calling_convention": "simple",
                }
            },
        )

        sync_create_cells(1)
        self._sample_data(path="//tmp/u")

        with raises_yt_error("UDF file is empty"):
            select_rows("empty_udf(-2 * a) as s from [//tmp/u]")

    @authors("lukyan")
    def test_udf_custom_path(self):
        registry_path = "//tmp/custom_udfs"
        create("map_node", registry_path)

        abs_path = os.path.join(registry_path, "abs_udf")
        create(
            "file",
            abs_path,
            attributes={
                "function_descriptor": {
                    "name": "abs_udf",
                    "argument_types": [{"tag": "concrete_type", "value": "int64"}],
                    "result_type": {"tag": "concrete_type", "value": "int64"},
                    "calling_convention": "simple",
                }
            },
        )

        local_implementation_path = find_ut_file("test_udfs.bc")
        write_local_file(abs_path, local_implementation_path)

        sync_create_cells(1)
        self._sample_data(path="//tmp/u")
        expected = [{"s": 2 * i} for i in range(1, 10)]
        actual = select_rows("abs_udf(-2 * a) as s from [//tmp/u]", udf_registry_path=registry_path)
        assert_items_equal(actual, expected)

    @authors("lukyan")
    def test_udf_fc(self):
        registry_path = "//tmp/udfs"
        create("map_node", registry_path)

        udf_fc_path = os.path.join(registry_path, "udf_fc")
        create(
            "file",
            udf_fc_path,
            attributes={
                "function_descriptor": {
                    "name": "udf_with_function_context",
                    "argument_types": [{"tag": "concrete_type", "value": "int64"}],
                    "result_type": {"tag": "concrete_type", "value": "int64"},
                    "calling_convention": "unversioned_value",
                    "use_function_context": True,
                }
            },
        )

        local_implementation_path = find_ut_file("test_udfs_fc.bc")
        write_local_file(udf_fc_path, local_implementation_path)

        sync_create_cells(1)
        self._sample_data(path="//tmp/u")
        expected = [{"s": 2 * i} for i in range(1, 10)]
        actual = select_rows("udf_fc(2 * a) as s from [//tmp/u]")
        assert_items_equal(actual, expected)

    @authors("lbrown")
    def test_udaf(self):
        registry_path = "//tmp/udfs"
        create("map_node", registry_path)

        avg_path = os.path.join(registry_path, "avg_udaf")
        create(
            "file",
            avg_path,
            attributes={
                "aggregate_descriptor": {
                    "name": "avg_udaf",
                    "argument_type": {"tag": "concrete_type", "value": "int64"},
                    "state_type": {"tag": "concrete_type", "value": "string"},
                    "result_type": {"tag": "concrete_type", "value": "double"},
                    "calling_convention": "unversioned_value",
                }
            },
        )

        local_implementation_path = find_ut_file("test_udfs.bc")
        write_local_file(avg_path, local_implementation_path)

        sync_create_cells(1)
        self._sample_data(path="//tmp/ua")
        expected = [{"x": 5.0}]
        actual = select_rows("avg_udaf(a) as x from [//tmp/ua] group by 1")
        assert_items_equal(actual, expected)

    @authors("lukyan")
    @skip_if_rpc_driver_backend
    @flaky(max_runs=5)
    def test_udf_cache(self):
        sync_create_cells(1)
        self._sample_data(path="//tmp/u")
        query = "a, xxx_udf(a, 2) as s from [//tmp/u]"

        registry_path = "//tmp/udfs"

        xxx_path = os.path.join(registry_path, "xxx_udf")
        create("map_node", registry_path)

        udfs_impl_path = find_ut_file("test_udfs.bc")

        create(
            "file",
            xxx_path,
            attributes={
                "function_descriptor": {
                    "name": "exp_udf",
                    "argument_types": [
                        {"tag": "concrete_type", "value": "int64"},
                        {"tag": "concrete_type", "value": "int64"},
                    ],
                    "result_type": {"tag": "concrete_type", "value": "int64"},
                    "calling_convention": "simple",
                }
            },
        )
        write_local_file(xxx_path, udfs_impl_path)

        expected_exp = [{"a": i, "s": i * i} for i in range(1, 10)]
        actual = select_rows(query)
        assert_items_equal(actual, expected_exp)

        move(xxx_path, xxx_path + ".bak")
        create(
            "file",
            xxx_path,
            attributes={
                "function_descriptor": {
                    "name": "sum_udf",
                    "argument_types": [{"tag": "concrete_type", "value": "int64"}],
                    "repeated_argument_type": {
                        "tag": "concrete_type",
                        "value": "int64",
                    },
                    "result_type": {"tag": "concrete_type", "value": "int64"},
                    "calling_convention": "unversioned_value",
                }
            },
        )
        write_local_file(xxx_path, udfs_impl_path)

        # Still use cache
        actual = select_rows(query)
        assert_items_equal(actual, expected_exp)

        time.sleep(5)

        expected_sum = [{"a": i, "s": i + 2} for i in range(1, 10)]
        actual = select_rows(query)
        assert_items_equal(actual, expected_sum)

    @authors("savrus", "lbrown")
    def test_aggregate_string_capture(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "a", "type": "string", "sort_order": "ascending"},
                    {"name": "b", "type": "int64"},
                ],
            },
        )

        sync_mount_table("//tmp/t")

        # Need at least 1024 items to ensure a second batch in the scan operator
        data = [{"a": "A" + str(j) + "BCD"} for j in range(1, 2048)]
        insert_rows("//tmp/t", data)

        expected = [{"m": "a1000bcd"}]
        actual = select_rows("min(lower(a)) as m from [//tmp/t] group by 1")
        assert_items_equal(actual, expected)

    @authors("lbrown")
    def test_cardinality(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/card",
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64"},
                ],
            },
        )

        pivots = [[i * 1000] for i in range(0, 20)]
        pivots.insert(0, [])
        reshard_table("//tmp/card", pivots)

        sync_mount_table("//tmp/card")

        data = [{"a": i} for i in range(0, 20000)]
        insert_rows("//tmp/card", data)
        insert_rows("//tmp/card", data)
        insert_rows("//tmp/card", data)
        insert_rows("//tmp/card", data)

        actual = select_rows("cardinality(a) as b from [//tmp/card] group by a % 2 as k with totals")
        assert actual[0]["b"] > 0.95 * 10000
        assert actual[0]["b"] < 1.05 * 10000
        assert actual[1]["b"] > 0.95 * 10000
        assert actual[1]["b"] < 1.05 * 10000
        assert actual[2]["b"] > 1.95 * 10000
        assert actual[2]["b"] < 2.05 * 10000

    @authors("babenko")
    def test_yt_2375(self):
        sync_create_cells(1)
        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "int64"},
                ],
            },
        )
        reshard_table("//tmp/t", [[]] + [[i] for i in range(1, 1000, 10)])
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": 10 * i} for i in range(0, 1000)])
        # should not raise
        select_rows(
            "sleep(value) from [//tmp/t]",
            output_row_limit=1,
            fail_on_incomplete_result=False,
        )

    @authors("savrus")
    def test_null(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64"},
                ],
            },
        )

        sync_mount_table("//tmp/t")

        data = [{"a": None, "b": 0}, {"a": 1, "b": 1}]
        insert_rows("//tmp/t", data)

        expected = data[0:1]
        actual = select_rows("* from [//tmp/t] where a = null")
        assert actual == expected

    @authors("ifsmirnov")
    def test_nan(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "double", "sort_order": "ascending"},
                    {"name": "b", "type": "double"},
                ],
            },
        )

        sync_mount_table("//tmp/t")

        nan = float("nan")
        str_nan = "(1.0 / 0 - 1.0 / 0)"

        with raises_yt_error("Key of type \"double\" cannot be NaN"):
            insert_rows("//tmp/t", [{"a": nan, "b": 1.0}])
        data = [{"a": 1.0, "b": nan}, {"a": 2.0, "b": 2.0}, {"a": 3.0}]
        insert_rows("//tmp/t", data)

        def _isnan(x):
            return isinstance(x, float) and isnan(x)

        # Comparison that respects NaN == NaN and YsonEntity == nothing.
        def _compare(lhs, rhs):
            if isinstance(lhs, list) or isinstance(lhs, tuple):
                return len(lhs) == len(rhs) and all(_compare(x, y) for x, y in zip(lhs, rhs))
            elif isinstance(lhs, dict):
                for key in builtins.set(list(lhs.keys())).union(list(rhs.keys())):
                    lhs_value = lhs.get(key)
                    if isinstance(lhs_value, yson.YsonEntity):
                        lhs_value = None
                    rhs_value = rhs.get(key)
                    if isinstance(rhs_value, yson.YsonEntity):
                        rhs_value = None
                    if not _compare(lhs_value, rhs_value):
                        return False
                return True
            else:
                if _isnan(lhs):
                    return _isnan(rhs)
                return lhs == rhs

        assert _compare(select_rows("* from [//tmp/t]"), data)
        assert _compare(select_rows("* from [//tmp/t] where is_nan(b)"), data[:1])
        assert _compare(select_rows("* from [//tmp/t] where is_null(b)"), data[2:])
        with raises_yt_error("Query evaluation failed"):
            select_rows("* from [//tmp/t] where b > 0")
        assert _compare(select_rows("* from [//tmp/t] where if(is_nan(b), false, b > 0)"), data[1:2])

        assert all(_isnan(list(x.values())[0]) for x in select_rows("if(true, {}, 1) from [//tmp/t]".format(str_nan)))
        with raises_yt_error("Query evaluation failed"):
            select_rows("* from [//tmp/t] where b = {}".format(str_nan))
        with raises_yt_error("Query evaluation failed"):
            select_rows("* from [//tmp/t] where b = if(true, {}, 0)".format(str_nan))
        with raises_yt_error("NaN value is not comparable"):
            select_rows("{} > 1 from [//tmp/t]".format(str_nan))
        with raises_yt_error("No matching function .*"):
            select_rows("if({}, 0, 1) from [//tmp/t]".format(str_nan))
        with raises_yt_error("Query evaluation failed"):
            select_rows("if(true, {}, 0) > 1 from [//tmp/t]".format(str_nan))

        assert list(select_rows("is_nan({}) from [//tmp/t]".format(str_nan))[0].values())[0]
        assert not list(select_rows("is_nan({}) from [//tmp/t]".format("123"))[0].values())[0]
        assert not list(select_rows("is_nan({}) from [//tmp/t]".format("#"))[0].values())[0]

    @authors("lukyan")
    def test_bad_limits(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64", "sort_order": "ascending"},
                    {"name": "c", "type": "int64", "sort_order": "ascending"},
                    {"name": "x", "type": "string"},
                ],
            },
        )

        pivots = [[i * 5] for i in range(0, 20)]
        pivots.insert(0, [])
        reshard_table("//tmp/t", pivots)

        sync_mount_table("//tmp/t")

        data = [{"a": i, "b": i, "c": i, "x": str(i)} for i in range(0, 100)]
        insert_rows("//tmp/t", data)

        select_rows("x from [//tmp/t] where (a = 18 and b = 10 and c >= 70) or (a = 18 and b >= 10) or (a >= 18)")

    @authors("lukyan")
    def test_multi_between(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64", "sort_order": "ascending"},
                    {"name": "c", "type": "int64"},
                ],
            },
        )

        sync_mount_table("//tmp/t")

        data = [{"a": i // 10, "b": i % 10, "c": i} for i in range(0, 100)]
        insert_rows("//tmp/t", data)

        expected = data[10:13] + data[23:25] + data[35:40] + data[40:60]

        actual = select_rows(
            """
        * from [//tmp/t] where
            (a, b) between (
                (1) and (1, 2),
                (2, 3) and (2, 4),
                (3, 5) and (3),
                4 and 5
            )
        """
        )
        assert actual == expected

    @authors("lukyan")
    def test_offset(self):
        sync_create_cells(1)

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64"},
                ],
            },
        )

        sync_mount_table("//tmp/t")

        data = [{"a": i, "b": i} for i in range(0, 11)]
        insert_rows("//tmp/t", data)

        expected = data[8:9]

        actual = select_rows("""* from [//tmp/t] offset 8 limit 1""")
        assert actual == expected

    @authors("levysotsky")
    # TODO(levysotsky): Test more builtin functions?
    def test_any_to_yson_string(self):
        sync_create_cells(1)
        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "any"},
                ],
            },
        )
        sync_mount_table("//tmp/t")

        data = [{"a": i, "b": {"x": i}} for i in range(0, 11)]
        insert_rows("//tmp/t", data)

        expected = [{"a": 7, "b_str": '{"x"=7;}'}]
        actual = select_rows(r"a, any_to_yson_string(b) as b_str from [//tmp/t] where a = 7")
        assert expected == actual

        length = 100000
        long_binary_string = b"\xFF" * length
        escaped_string = r"\xFF" * length
        long_yson_rows = [{"a": 13, "b": {"x": long_binary_string}}]
        expected = [{"a": 13, "b_str": '{"x"="' + escaped_string + '";}'}]
        insert_rows("//tmp/t", long_yson_rows)
        actual = select_rows(r"a, any_to_yson_string(b) as b_str from [//tmp/t] where a = 13")
        assert expected == actual

    @authors("ermolovd")
    def test_join_different_types(self):
        sync_create_cells(1)

        tt = "//tmp/t"
        tj = "//tmp/j"

        create_dynamic_table(tt, schema=[
            make_sorted_column("key", optional_type("int16")),
            make_column("value", "string")
        ])

        create_dynamic_table(tj, schema=[
            make_sorted_column("key", "int32"),
            make_column("value_value", "string"),
        ])

        sync_mount_table(tt)
        sync_mount_table(tj)

        insert_rows(tt, [{"key": i, "value": str(i)} for i in range(5)])
        insert_rows(tj, [{"key": i, "value_value": "{0}_{0}".format(str(i))} for i in range(10)])

        expected = [{"key": i, "value": str(i), "value_value": "{0}_{0}".format(str(i))} for i in range(5)]

        actual = select_rows("* from [//tmp/t] join [//tmp/j] using key")
        assert_items_equal(actual, expected)

    @authors("ermolovd")
    def test_join_nonv1_types(self):
        sync_create_cells(1)

        tt = "//tmp/t"
        tj = "//tmp/j"

        create_dynamic_table(tt, schema=[
            make_sorted_column("a", "string"),
            make_column("b", decimal_type(3, 2))
        ])

        create_dynamic_table(tj, schema=[
            make_sorted_column("b", "string"),
            make_column("c", "string"),
        ])

        sync_mount_table(tt)
        sync_mount_table(tj)

        insert_rows(tt, [{"a": "a", "b": b"\x80\x00\x00\x00"}])
        insert_rows(tj, [{"b": b"\x80\x00\x00\x00", "c": "c"}])

        with raises_yt_error("Cannot join column .* of nonsimple type"):
            select_rows("* from [//tmp/t] join [//tmp/j] using b")

    @authors("dtorilov")
    def test_select_with_placeholders(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/t",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64"},
                {"name": "c", "type": "int64"},
                {"name": "d", "type": "string"},
            ],
            [
                {"a": 1, "b": 0, "c": 1, "d": "a"},
                {"a": 2, "b": 0, "c": 5, "d": "f"},
                {"a": 3, "b": 1, "c": 3, "d": "a"},
                {"a": 4, "b": 1, "c": 1, "d": "d"},
                {"a": 5, "b": 1, "c": 3, "d": "d"},
                {"a": 6, "b": 0, "c": 1, "d": "a"},
                {"a": 7, "b": 0, "c": 1, "d": "a"},
                {"a": 8, "b": 1, "c": 5, "d": "f"},
            ],
            "scan",
        )

        expected = [
            {"a": 3, "b": 1, "c": 3, "d": "a"},
            {"a": 5, "b": 1, "c": 3, "d": "d"},
            {"a": 8, "b": 1, "c": 5, "d": "f"},
        ]

        requests = [
            (
                r"a, b, c, d from [//tmp/t] where b = {first} and (c, d) > {second} order by a limit 3",
                {"first": 1, "second": [2, "b"]},
            ),
            (
                r"a, b, c, d from [//tmp/t] where b = {first} and (c, d) > ({second}, {third}) order by a limit 3",
                {"first": 1, "second": 2, "third": "b"},
            ),
        ]

        for query, placeholders in requests:
            actual = select_rows(query, placeholder_values=placeholders)
            assert expected == actual

    @authors("akozhikhov", "dave11ar")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_filter_ranges(self, optimize_for):
        sync_create_cells(1)

        table_path = f"//tmp/t{generate_uuid()}"

        create(
            "table",
            table_path,
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64", "sort_order": "ascending"},
                    {"name": "c", "type": "int64", "sort_order": "ascending"},
                    {"name": "d", "type": "int64"},
                ],
                "chunk_writer": {
                    "key_prefix_filter" : {
                        "enable": True,
                        "prefix_lengths": [1, 3],
                    },
                },
                "mount_config": {
                    "enable_key_filter_for_lookup": True,
                },
                "optimize_for": optimize_for,
            },
        )

        sync_mount_table(table_path)

        rows = [
            {"a": 1, "b": 1, "c": 1, "d": 1},
            {"a": 3, "b": 3, "c": 3, "d": 3},
            {"a": 5, "b": 5, "c": 5, "d": 5},
        ]
        insert_rows(table_path, rows)

        sync_flush_table(table_path)

        profiling = self._get_key_filter_profiling_wrapper("select", table_path)

        def _check_query(expected, predicate, min_input):
            def _check_counters():
                input, filtered_out, false_positive = profiling.get_deltas()
                return input >= min_input and 0 <= filtered_out + false_positive <= input

            assert_items_equal(select_rows(f"* from [{table_path}] where {predicate}"), expected)
            wait(_check_counters)
            profiling.commit()

        _check_query(rows[0:1], "(a) in ((1), (2))", 1)
        _check_query(rows[0:1], "(a, b) in ((1, 1), (1, 2), (2, 1))", 3)
        _check_query(rows[0:2], "(a, b, c) in ((1, 1, 1), (2, 2, 2), (3, 3, 3))", 3)

        _check_query(rows[0:1], "(a) between (1) and (2)", 0)
        _check_query(rows[0:1], "(a, b) between ((1) and (1, 2))", 1)

        # No common prefix in ranges inferred in following query.
        _check_query([], "(a, b) between (1, 2) and (2, 1)", 0)
        _check_query([], "(a, b) between ((2) and (2, 1))", 1)
        _check_query([rows[1], rows[2]], """(a, b, c) between (
                     (3, 3, 2) and (3, 3, 4),
                     (5, 3) and (5, 4),
                     (5, 5, 5) and (5, 6))""", 1)

    @authors("timothyxp")
    def test_group_by_order_by_projection_number(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/t",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "string"},
            ],
            [
                {"a": 0, "b": "b"},
                {"a": 1, "b": "b"},
                {"a": 2, "b": "a"},
                {"a": 3, "b": "a"},
            ],
            "scan",
        )

        requests = [
            (
                "select a % 2 from `//tmp/t` group by 1",
                [
                    {"$projection_1": 0},
                    {"$projection_1": 1},
                ]
            ),
            (
                "select a, b from `//tmp/t` order by 2 desc, 1 desc limit 4",
                [
                    {"a": 1, "b": "b"},
                    {"a": 0, "b": "b"},
                    {"a": 3, "b": "a"},
                    {"a": 2, "b": "a"},
                ]
            ),
        ]

        for query, expected in requests:
            actual = select_rows(query, expression_builder_version=2, syntax_version=3)
            assert expected == actual

    @authors("dtorilov")
    def test_select_with_case_operator(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/t",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64"},
            ],
            [
                {"a": 0, "b": 0},
                {"a": 3, "b": 2},
                {"a": 1, "b": 2},
            ],
            "scan",
        )

        requests = [
            (
                """
                select case
                    when a = 0 then 'aaa'
                    when 15/a = 5 then 'bbb'
                    else 'ccc'
                end as m
                from [//tmp/t]
                order by m
                limit 3
                """,
                [
                    {"m": "aaa"},
                    {"m": "bbb"},
                    {"m": "ccc"},
                ]
            ),
            (
                """
                select case a
                    when 0 then b
                    when 1 then b + b * b
                    else 2
                end as m
                from [//tmp/t]
                order by m
                limit 3
                """,
                [
                    {"m": 0},
                    {"m": 2},
                    {"m": 6},
                ]
            ),
        ]

        for query, expected in requests:
            actual = select_rows(query)
            assert expected == actual

    @authors("fomasha")
    def test_select_with_in_operator_with_expressions(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/t",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64"},
                {"name": "c", "type": "int64"},
            ],
            [
                {"a": 0, "b": 1, "c": 2},
                {"a": 1, "b": 2, "c": 4},
                {"a": 2, "b": 3, "c": 4},
                {"a": 3, "b": 4, "c": 4},
            ],
            "scan",
        )

        requests = [
            (
                "select a, b from `//tmp/t` where (a, b) in ((b+1, c-1), (b+1, c-2))",
                []
            ),
            (
                "select a, b from `//tmp/t` where (a, b) in ((b-1, c-1), (b-1, c-2))",
                [
                    {"a": 0, "b": 1},
                    {"a": 1, "b": 2},
                    {"a": 2, "b": 3},
                ]
            )
        ]

        for query, expected in requests:
            actual = select_rows(query, expression_builder_version=2)
            assert expected == actual

    @authors("fomasha")
    def test_select_with_between_operator_with_expressions(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/t",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64"},
                {"name": "c", "type": "int64"},
            ],
            [
                {"a": 0, "b": 1, "c": 2},
                {"a": 1, "b": 2, "c": 4},
                {"a": 2, "b": 3, "c": 4},
                {"a": 3, "b": 4, "c": 4},
            ],
            "scan",
        )

        requests = [
            (
                "select a, b from `//tmp/t` where a between b+1 and c-2",
                []
            ),
            (
                "select a, b from `//tmp/t` where a between b-1 and c-2",
                [
                    {"a": 0, "b": 1},
                    {"a": 1, "b": 2},
                    {"a": 2, "b": 3},
                ]
            ),
            (
                "select a, b from `//tmp/t` where (a, b) between (b-1, c-1) and (b, c)",
                [
                    {"a": 0, "b": 1},
                    {"a": 2, "b": 3},
                    {"a": 3, "b": 4},
                ]
            )
        ]

        for query, expected in requests:
            actual = select_rows(query, expression_builder_version=2)
            assert expected == actual

    @authors("sabdenovch")
    def test_select_with_canonical_null_relations(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/t",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64"},
            ],
            [
                {"a": 0, "b": 0},
                {"a": 1, "b": 2},
                {"a": 3},
            ])

        assert_items_equal(
            select_rows("a from [//tmp/t] where b != 0 limit 3"),
            [{"a": 1}, {"a": 3}])
        assert_items_equal(
            select_rows("a from [//tmp/t] where b != 0 limit 3", use_canonical_null_relations=True),
            [{"a": 1}])

    @authors("sabdenovch")
    def test_union_all(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/t1",
            [
                {"name": "o", "type": "int64", "sort_order": "ascending"},
                {"name": "x", "type": "string"},
                {"name": "y", "type": "int64"},
            ],
            [
                {"o": 1, "x": "alpha", "y": 100},
                {"o": 2, "x": "beta",  "y": 200},
                {"o": 3, "x": "gamma", "y": 300},
            ])

        self._create_table(
            "//tmp/t2",
            [
                {"name": "r", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "string"},
                {"name": "a", "type": "int64"},
            ],
            [
                {"r": 1, "b": "delta",   "a": 400},
                {"r": 2, "b": "epsilon", "a": 500},
            ])

        # Both subqueries project to (name string, value int64) — schemas match.
        expected = [
            {"name": "alpha", "value": 100},
            {"name": "beta",  "value": 200},
            {"name": "gamma", "value": 300},
            {"name": "delta",   "value": 400},
            {"name": "epsilon", "value": 500},
        ]
        actual = select_rows(
            "name, value from ("
            "  select x as name, y as value from [//tmp/t1] order by o desc limit 100"
            "  union all"
            "  select b as name, a as value from [//tmp/t2]"
            ")")
        assert_items_equal(actual, expected)

        with raises_yt_error("UNION ALL subqueries name column"):
            select_rows(
                "v from ("
                "  select x as v from [//tmp/t1]"
                "  union all"
                "  select a as w from [//tmp/t2]"
                ")")

        with raises_yt_error("UNION ALL subqueries have incompatible types"):
            select_rows(
                "v from ("
                "  select x as v from [//tmp/t1]"
                "  union all"
                "  select a as v from [//tmp/t2]"
                ")",
            )

    @authors("lukyan")
    def test_read_without_merge_agg(self):
        sync_create_cells(1)

        int64_list = {"type_name": "list", "item": "int64"}
        optional_int64_list = {"type_name": "optional", "item": int64_list}

        schema = [
            {"name": "k1", "type": "int64", "sort_order": "ascending"},
            {"name": "k2", "type": "int64", "sort_order": "ascending"},
            {"name": "v1", "type": "int64", "aggregate": "sum"},
            {"name": "v2", "type": "int64", "aggregate": "sum"},
            {"name": "nk1", "type_v3": int64_list, "aggregate": "nested_key(n)"},
            {"name": "nk2", "type_v3": int64_list, "aggregate": "nested_key(n)"},
            {"name": "nv1", "type_v3": optional_int64_list, "aggregate": "nested_value(n, sum)"},
            {"name": "nv2", "type_v3": optional_int64_list, "aggregate": "nested_value(n, sum)"},
        ]

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": schema,
                "single_column_group_by_default": False,
            })

        set("//tmp/t/@mount_config/row_merger_type", "new")

        sync_mount_table("//tmp/t")

        insert_rows(
            "//tmp/t",
            [
                {"k1": 1, "k2": 10, "v1": 1, "v2": 10, "nk1": [1, 2], "nk2": [10, 20], "nv1": [100, 200], "nv2": [1000, 2000]},
                {"k1": 2, "k2": 10, "v1": 1, "v2": 10, "nk1": [2, 1], "nk2": [20, 10], "nv1": [200, 100]},
            ],
            update=True,
        )

        sync_flush_table("//tmp/t")

        insert_rows(
            "//tmp/t",
            [
                {"k1": 1, "k2": 10, "v1": 1, "v2": 10, "nk1": [2, 3], "nk2": [20, 30], "nv1": [200, 300], "nv2": [2000, 3000]},
                {"k1": 2, "k2": 10, "v1": 0, "v2": 0, "nk1": [1, 2], "nk2": [10, 20], "nv2": [1000, 2000]},
            ],
            update=True,
            aggregate=True,
        )

        def test_query(query):
            res1 = select_rows(query, merge_versioned_rows=False, expression_builder_version=2)
            res2 = select_rows(query, merge_versioned_rows=True, expression_builder_version=2)
            assert_items_equal(res1, res2)

        is_first_nested = "nk1_ = try_get_int64(nk1, \"/0\") and nk2_ = try_get_int64(nk2, \"/0\")"

        def make_query(gk, ngk):
            base_query = (
                "SELECT {}, {}_, "
                "sum(if({}, v1, 0)) as sv1, "
                "sum(if({}, v2, 0)) as sv2, "
                "sum(nv1_) as snv1, sum(nv2_) as snv2 "
                "FROM [//tmp/t] ARRAY JOIN nk1 as nk1_, nk2 as nk2_, nv1 as nv1_, nv2 as nv2_ "
                "GROUP BY {}, {}_").format(gk, ngk, is_first_nested, is_first_nested, gk, ngk)

            inner_query = (
                "SELECT {}, sum(snv1__) as snv1_, sum(snv2__) as snv2_ "
                "FROM (array_agg({}_, true) as {}, array_agg(snv1, true) as snv1__, array_agg(snv2, true) as snv2__) "
                "GROUP BY {}").format(ngk, ngk, ngk, ngk)

            return (
                "{}, sum(sv1) as sv1_, sum(sv2) as sv2_, ({}) as x "
                "FROM ({}) "
                "GROUP BY {}").format(gk, inner_query, base_query, gk)

        test_query(make_query("k1", "nk1"))
        test_query(make_query("k2", "nk1"))
        test_query(make_query("k1", "nk2"))
        test_query(make_query("k2", "nk2"))

    @authors("sabdenovch")
    def test_array_join(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/t",
            [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "nestedA", "type_v3": {"type_name": "optional", "item": {"type_name": "list", "item": "int64"}}},
                {"name": "nestedB", "type_v3": {"type_name": "list", "item": "string"}},
            ],
            [
                {"key": 1, "nestedA": [1, 2, 3], "nestedB": ["1", "2", "3"]},
                {"key": 2, "nestedA": [5, 6], "nestedB": ["5"]},
                {"key": 3, "nestedA": [7], "nestedB": ["7", "8"]},
                {"key": 4, "nestedA": None, "nestedB": []},
            ])

        actual = select_rows("key, flattenedA, flattenedB from [//tmp/t] array join nestedA as flattenedA, nestedB as flattenedB limit 100")
        expected = [
            {"key": 1, "flattenedA": 1, "flattenedB": "1"},
            {"key": 1, "flattenedA": 2, "flattenedB": "2"},
            {"key": 1, "flattenedA": 3, "flattenedB": "3"},

            {"key": 2, "flattenedA": 5, "flattenedB": "5"},
            {"key": 2, "flattenedA": 6, "flattenedB": None},

            {"key": 3, "flattenedA": 7, "flattenedB": "7"},
            {"key": 3, "flattenedA": None, "flattenedB": "8"},
        ]
        assert expected == actual

        expected.append({"key": 4, "flattenedA": None, "flattenedB": None})
        actual = select_rows("key, flattenedA, flattenedB from [//tmp/t] left array join nestedA as flattenedA, nestedB as flattenedB limit 100")
        assert expected == actual

    @authors("sabdenovch")
    def test_array_join_with_table_join(self):
        sync_create_cells(1)
        self._create_replicated_table(
            "//tmp/a",
            [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "nestedA", "type_v3": {"type_name": "list", "item": {"type_name": "optional", "item": "int64"}}},
            ],
            [
                {"key": 1, "nestedA": [1, None, 3]},
                {"key": 2, "nestedA": [5, 6]},
                {"key": 3, "nestedA": [7]},
                {"key": 4, "nestedA": []},
            ],
        )

        self._create_replicated_table(
            "//tmp/b",
            [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "nestedB", "type_v3": {"type_name": "list", "item": "string"}},
            ],
            [
                {"key": 1, "nestedB": ["1", "2", "3"]},
                {"key": 2, "nestedB": ["5"]},
                {"key": 3, "nestedB": ["7", "8"]},
                {"key": 4, "nestedB": []},
            ],
        )

        actual = select_rows(
            "key, flattenedA, flattenedB from [//tmp/a] "
            "array join nestedA as flattenedA "
            "join [//tmp/b] using key "
            "array join nestedB as flattenedB "
            "limit 100")
        expected = [
            {"key": 1, "flattenedA": 1, "flattenedB": "1"},
            {"key": 1, "flattenedA": 1, "flattenedB": "2"},
            {"key": 1, "flattenedA": 1, "flattenedB": "3"},
            {"key": 1, "flattenedA": None, "flattenedB": "1"},
            {"key": 1, "flattenedA": None, "flattenedB": "2"},
            {"key": 1, "flattenedA": None, "flattenedB": "3"},
            {"key": 1, "flattenedA": 3, "flattenedB": "1"},
            {"key": 1, "flattenedA": 3, "flattenedB": "2"},
            {"key": 1, "flattenedA": 3, "flattenedB": "3"},

            {"key": 2, "flattenedA": 5, "flattenedB": "5"},
            {"key": 2, "flattenedA": 6, "flattenedB": "5"},

            {"key": 3, "flattenedA": 7, "flattenedB": "7"},
            {"key": 3, "flattenedA": 7, "flattenedB": "8"},
        ]
        assert expected == actual

        actual = select_rows(
            "A.key, flattenedA, flattenedB from [//tmp/b] AS B "
            "array join B.nestedB as flattenedB "
            "join [//tmp/a] AS A on B.key = A.key "
            "array join A.nestedA as flattenedA "
            "limit 100")
        expected = [
            {"A.key": 1, "flattenedB": "1", "flattenedA": 1},
            {"A.key": 1, "flattenedB": "1", "flattenedA": None},
            {"A.key": 1, "flattenedB": "1", "flattenedA": 3},
            {"A.key": 1, "flattenedB": "2", "flattenedA": 1},
            {"A.key": 1, "flattenedB": "2", "flattenedA": None},
            {"A.key": 1, "flattenedB": "2", "flattenedA": 3},
            {"A.key": 1, "flattenedB": "3", "flattenedA": 1},
            {"A.key": 1, "flattenedB": "3", "flattenedA": None},
            {"A.key": 1, "flattenedB": "3", "flattenedA": 3},

            {"A.key": 2, "flattenedB": "5", "flattenedA": 5},
            {"A.key": 2, "flattenedB": "5", "flattenedA": 6},

            {"A.key": 3, "flattenedB": "7", "flattenedA": 7},
            {"A.key": 3, "flattenedB": "8", "flattenedA": 7},
        ]
        assert expected == actual

    @authors("sabdenovch")
    def test_array_join_descartes(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/t",
            [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "nestedA", "type_v3": {"type_name": "optional", "item": {"type_name": "list", "item": "int64"}}},
                {"name": "nestedB", "type_v3": {"type_name": "list", "item": "string"}},
            ],
            [
                {"key": 1, "nestedA": [1, 2, 3], "nestedB": ["1", "2", "3"]},
                {"key": 2, "nestedA": [5, 6], "nestedB": ["5"]},
                {"key": 3, "nestedA": [7], "nestedB": ["7", "8"]},
                {"key": 4, "nestedA": None, "nestedB": []},
            ],
        )

        actual = select_rows("key, flattenedA, flattenedB from [//tmp/t] array join nestedA as flattenedA array join nestedB as flattenedB limit 100")
        expected = [
            {"key": 1, "flattenedA": 1, "flattenedB": "1"},
            {"key": 1, "flattenedA": 1, "flattenedB": "2"},
            {"key": 1, "flattenedA": 1, "flattenedB": "3"},
            {"key": 1, "flattenedA": 2, "flattenedB": "1"},
            {"key": 1, "flattenedA": 2, "flattenedB": "2"},
            {"key": 1, "flattenedA": 2, "flattenedB": "3"},
            {"key": 1, "flattenedA": 3, "flattenedB": "1"},
            {"key": 1, "flattenedA": 3, "flattenedB": "2"},
            {"key": 1, "flattenedA": 3, "flattenedB": "3"},

            {"key": 2, "flattenedA": 5, "flattenedB": "5"},
            {"key": 2, "flattenedA": 6, "flattenedB": "5"},

            {"key": 3, "flattenedA": 7, "flattenedB": "7"},
            {"key": 3, "flattenedA": 7, "flattenedB": "8"},
        ]
        assert expected == actual

    @authors("dtorilov")
    def test_composite_types(self):
        sync_create_cells(1)

        path = "//tmp/t"

        create_dynamic_table(path, schema=[
            make_sorted_column("key", "int64"),
            make_column("value", struct_type([("a", "int16"), ("b", "int16"), ])),
        ])

        sync_mount_table(path)

        insert_rows(path, [{"key": i, "value": {"a": i, "b": i*2}} for i in range(100)])

        expected = [{"k": i, "v": i} for i in range(100)]

        actual = select_rows(f"t.key as k, t.value.a as v from `{path}` as t limit 100", syntax_version=2)
        assert expected == actual

    @authors("dave11ar")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_versioned_select(self, optimize_for):
        path = "//tmp/t"

        sync_create_cells(1)

        self._create_table(
            path=path,
            optimize_for=optimize_for,
            schema=[
                {"name": "k", "type": "int64", "sort_order": "ascending"},
                {"name": "v1", "type": "string"},
                {"name": "v2", "type": "string"},
                {"name": "v3", "type": "string"},
                {"name": "v4", "type": "int64", "aggregate": "sum"},
                {"name": "v5", "type": "string"},
            ],
            data=[{"k": 1, "v1": "a", "v2": "a", "v3": "a", "v4": 1, "v5": "a"}],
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

        row = select_rows("* from [//tmp/t]", with_timestamps=True)[0]
        check_vs(row, "b", "c", "b", 1, "c")
        check_timestamps(row, [["v4"], ["v1", "v3"], ["v2", "v5"]])

        first_timestamp = row["$timestamp:v4"]
        row = select_rows("* from [//tmp/t]", timestamp=first_timestamp, with_timestamps=True)[0]
        check_vs(row, "a", "a", "a", 1, "a")
        check_timestamps(row, [["v1", "v2", "v3", "v4", "v5"]])
        assert row["$timestamp:v1"] == first_timestamp

        row = select_rows(f"k, v1, [$timestamp:v1], v2, v3, [$timestamp:v5], v4, v5, [$timestamp:v4], [$timestamp:v3] from [{path}]", with_timestamps=True)[0]
        check_vs(row, "b", "c", "b", 1, "c")
        check_timestamps(row, [["v4"], ["v1", "v3"], ["v5"]])

        row = select_rows(f"k, [$timestamp:v2], [$timestamp:v1], [$timestamp:v5], [$timestamp:v3], [$timestamp:v4] from [{path}]", with_timestamps=True)[0]
        check_vs(row)
        check_timestamps(row, [["v4"], ["v1", "v3"], ["v2", "v5"]])

        row = select_rows(f"k, [$timestamp:v2], v1, v4, [$timestamp:v3], [$timestamp:v4] from [{path}]", with_timestamps=True)[0]
        check_vs(row, v1="b", v4=1)
        check_timestamps(row, [["v4"], ["v3"], ["v2"]])

        with raises_yt_error('Undefined reference "$timestamp:v3"'):
            select_rows(f"k, v1, v2, [$timestamp:v3], v4 from [{path}]")

        with raises_yt_error('Undefined reference "$timestamp:v42"'):
            select_rows(f"k, v1, v2, [$timestamp:v42], v4 from [{path}]", with_timestamps=True)

        renamed = select_rows(
            f"[$timestamp:v4] as tv4_2, [$timestamp:v4] as tv4_1, k as key, v4 as vv4, [$timestamp:v2] as tv2 from [{path}]",
            with_timestamps=True,
        )[0]
        assert len(renamed) == 5
        assert renamed["key"] == 1
        assert renamed["vv4"] == 1
        assert renamed["tv2"] > renamed["tv4_1"]
        assert renamed["tv4_1"] == renamed["tv4_2"]

        old_timestamp = renamed["tv2"]

        lookup = select_rows(f"[$timestamp:v2] from [{path}] where k = 1", with_timestamps=True)
        assert len(lookup) == 1
        assert lookup[0]["$timestamp:v2"] == old_timestamp

        insert_rows(
            path=path,
            data=[{"k": 2, "v1": "i", "v2": "i", "v3": "i", "v4": 10, "v5": "i"}])

        selected_with_where = select_rows(f"* from [{path}] where [$timestamp:v1] > {old_timestamp}", with_timestamps=True)
        assert len(selected_with_where) == 1
        assert selected_with_where[0]["k"] == 2

        delete_rows(path, [{"k": 2}])

        def check_aggregate(aggregate, v1, v4, expected_v4, last_value):
            insert_rows(
                path=path,
                data=[{"k": 1, "v1": v1, "v4": v4}],
                update=True,
                aggregate=aggregate,
            )

            row = select_rows(
                f"k, [$timestamp:v2], v1, v4, v3, v2, v5, [$timestamp:v3], [$timestamp:v4], [$timestamp:v1], [$timestamp:v5] from [{path}]",
                with_timestamps=True,
            )[0]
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
        assert select_rows(
            f"k, [$timestamp:v2], v1, v4, v3, v2, v5, [$timestamp:v3], [$timestamp:v4], [$timestamp:v1], [$timestamp:v5] from [{path}]",
            with_timestamps=True,
        ) == []

    @authors("sabdenovch")
    def test_select_from_ordered_table(self):
        sync_create_cells(1)

        path = "//tmp/t"

        create_dynamic_table(path, schema=[
            make_column("value", "int64"),
        ])

        sync_mount_table(path)

        insert_rows(path, [{"value": i} for i in range(10)])

        # full scan
        expected = [{"$tablet_index": 0, "$row_index": i, "value": i} for i in range(10)]
        actual = select_rows(f"* from [{path}] limit 10")
        assert expected == actual

        # prefix scan
        actual = select_rows(f"* from [{path}] where [$tablet_index] in (0) limit 10")
        assert expected == actual

        # full key scan
        expected = [{"$tablet_index": 0, "$row_index": i, "value": i} for i in range(1)]
        actual = select_rows(f"* from [{path}] where ([$tablet_index], [$row_index]) in ((0,0))")
        assert expected == actual

        # join on common key
        expected = [{"$tablet_index": 0, "$row_index": i, "value": i} for i in range(10)]
        actual = select_rows(f"* from [{path}] join [{path}] using [$tablet_index], [$row_index], value limit 10")
        assert expected == actual

        # join on common key prefix
        expected = [{"A.value": i} for i in range(10)]
        actual = select_rows(f"A.value from [{path}] A join [{path}] B on "
                             "(A.[$tablet_index], A.value) = (B.[$tablet_index], B.[$row_index]) limit 10")
        assert expected == actual

        # join on foreign key prefix
        expected = [{"A.value": i} for i in range(10)]
        actual = select_rows(f"A.value from [{path}] A join [{path}] B on "
                             "(0, A.value) = (B.[$tablet_index], B.[$row_index]) limit 10")
        assert expected == actual

    @authors("dtorilov")
    def test_yson_string_to_any(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/t",
            [
                {"name": "k", "type": "any", "sort_order": "ascending"},
                {"name": "v", "type": "any"},
            ],
            [
                {"k": [0, 1, 2], "v": 0},
                {"k": [1, 2, 3], "v": 1},
                {"k": [2, 3, 4], "v": "two"},
                {"k": [3, 4, 5], "v": "three"},
                {"k": [4, 5, 6], "v": 4},
            ],
            "scan",
        )

        expected = [{"v": "two"}, {"v": "three"}]
        actual = select_rows("""
            v
            from [//tmp/t]
            where
                (k >= yson_string_to_any('[1;2;4]')) and
                (k <= yson_string_to_any('[3;4;5]')) and
                (v = yson_string_to_any('two') or v = yson_string_to_any('three'))
            limit 3""")
        assert expected == actual

    @authors("sabdenovch")
    def test_join_range_inference_uses_predicate(self):
        sync_create_cells(1)
        self._create_table(
            "//tmp/t",
            [
                make_sorted_column("k0", "int64"),
                make_sorted_column("k1", "int64"),
                make_column("v0", "int64"),
            ],
            [
                {"k0": 0, "k1": 0, "v0": 0},
            ],
        )

        self._create_table(
            "//tmp/j",
            [
                make_sorted_column("k0", "int64"),
                make_sorted_column("k1", "int64"),
                make_sorted_column("k2", "int64"),
                make_column("v1", "int64"),
            ],
            [
                {"k0": 0, "k1": 0, "k2": 0, "v1": 1},
                {"k0": 0, "k1": 0, "k2": 10, "v1": 1},
            ],
        )

        self._create_table(
            "//tmp/j_eva",
            [
                {"name": "eva", "type": "int64", "sort_order": "ascending", "expression": "0*(k0 + k1 + k2)"},
                make_sorted_column("k0", "int64"),
                make_sorted_column("k1", "int64"),
                make_sorted_column("k2", "int64"),
                make_column("v1", "int64"),
            ],
            [
                {"k0": 0, "k1": 0, "k2": 0, "v1": 1},
                {"k0": 0, "k1": 0, "k2": 10, "v1": 1},
            ],
        )

        query = "k0, k1, k2, v1 from [//tmp/t] join [//tmp/j] using k0, k1 and k2 = 0"
        expected = [{"k0": 0, "k1": 0, "k2": 0, "v1": 1}]
        query_eva = "D.k0, D.k1, D.k2, D.v1 from [//tmp/t] T join [//tmp/j_eva] D on (T.k0, T.k1) = (D.k0, D.k1) AND D.k2 = 0"
        expected_eva = [{"D.k0": 0, "D.k1": 0, "D.k2": 0, "D.v1": 1}]

        sync_unmount_table("//tmp/j")
        reshard_table("//tmp/j", [[], [0, 0, 4]])
        sync_mount_table("//tmp/j", first_tablet_index=0, last_tablet_index=0)

        assert_items_equal(select_rows(query), expected)
        assert_items_equal(select_rows(query_eva, allow_join_without_index=True), expected_eva)

    @authors("sabdenovch")
    def test_subquery(self):
        sync_create_cells(1)

        create_dynamic_table("//tmp/t", schema=[
            make_sorted_column("k_1", "int64"),
            make_sorted_column("k_2", "int64"),
            make_column("v", "string"),
        ])

        reshard_table("//tmp/t", [[], [0, 5], [1, 7]])

        sync_mount_table("//tmp/t")
        rowset = [
            {"k_1": 0, "k_2": 4, "v": "Cecil"},
            {"k_1": 0, "k_2": 5, "v": "Quarantine"},
            {"k_1": 0, "k_2": 6, "v": "Boulevard"},
            {"k_1": 0, "k_2": 7, "v": "Limbo"},
            {"k_1": 1, "k_2": 4, "v": "Genos"},
            {"k_1": 1, "k_2": 5, "v": "Alpha"},
            {"k_1": 1, "k_2": 6, "v": "Enigma"},
            {"k_1": 1, "k_2": 7, "v": "Diaspora"},
        ]
        insert_rows("//tmp/t", rowset)

        assert rowset == select_rows("* FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM [//tmp/t] limit 100) limit 100) limit 100)")
        assert [{"k": 0}] == select_rows("B.[A.k_1] AS k FROM (SELECT A.k_1 from [//tmp/t] AS A limit 1) AS B limit 1")
        assert [{"k_1": 0}] == select_rows("k_1 FROM (SELECT * FROM [//tmp/t] limit 1)")
        assert [{"k_2": 4}] == select_rows("k_2 FROM (SELECT k_1, k_2 FROM [//tmp/t] limit 1)")
        assert [{"k_2": 4}] == select_rows("k_2 FROM (SELECT * FROM [//tmp/t] GROUP BY k_1, k_2 limit 1)")
        assert [{"k_2": 4}] == select_rows("k_2 FROM (SELECT k_1, k_2 FROM [//tmp/t] GROUP BY k_1, k_2 limit 1)")

        assert [{"v": "Alpha"}] == select_rows(
            "min(v) as v FROM (SELECT min(v) as v from [//tmp/t] group by k_1) group by 1")
        assert [{"v": "Quarantine"}] == select_rows(
            "max(v) as v FROM (SELECT max(v) as v from [//tmp/t] group by k_2) group by 1")
        assert [{"k_1": 0, "v": "Diaspora"}] == select_rows(
            "k_1, max(v) as v FROM (SELECT min(k_1) as k_1, min(v) as v from [//tmp/t] group by k_2) group by k_1")
        assert [{"k_1": 1, "v": "Enigma"}] == select_rows(
            "k_1, min(v) as v FROM (SELECT max(k_1) as k_1, max(v) as v from [//tmp/t] group by k_2) group by k_1")

        create_dynamic_table("//tmp/d", schema=[make_sorted_column("k_1", "int64"), make_column("s", "string")])
        sync_mount_table("//tmp/d")
        insert_rows("//tmp/d", [
            {"k_1": 0, "s": "Blind"},
            {"k_1": 0, "s": "Warrior"},
            {"k_1": 1, "s": "Traitor"},
            {"k_1": 3, "s": "Post Mortem"},
        ])

        assert_items_equal(
            [{"small": "Boulevard", "big": "Warrior"}, {"small": "Alpha", "big": "Traitor"}],
            select_rows("min(X.[T.v]) AS small, max(X.[D.s]) as big FROM "
                        "(SELECT T.k_1 as k_1, T.v, D.s FROM [//tmp/t] T JOIN [//tmp/d] D on T.k_1 = D.k_1) X group by X.k_1"))

        assert select_rows("""
            uniq_merge(Subquery_2.x) AS c
            FROM (
                SELECT uniq_merge_state(Subquery_1.y) AS x
                FROM (
                    SELECT uniq_state(k_2) as y, g
                    FROM `//tmp/t`
                    GROUP BY k_1 as g
                ) AS Subquery_1
                GROUP BY Subquery_1.g % 2 as g
            ) AS Subquery_2
            GROUP BY 1
        """)[0]["c"] == 4

    @authors("sabdenovch")
    def test_join_after_subquery(self):
        sync_create_cells(1)

        create_dynamic_table("//tmp/t", schema=[
            make_sorted_column("key", "int64"),
            make_column("v", "string"),
        ])
        create_dynamic_table("//tmp/fulltext_index", schema=[
            make_sorted_column("tri", "string"),
            make_sorted_column("key", "int64"),
            make_column("$empty", optional_type("int64")),
        ])

        sync_mount_table("//tmp/t")
        sync_mount_table("//tmp/fulltext_index")
        rowset = [
            {"key": 1, "v": "Lorem ipsum dolor sit amet, consectetur adipiscing elit. "},
            {"key": 2, "v": "Cras sed est et nisi tempor iaculis vel et ante. "},
            {"key": 3, "v": "Maecenas aliquet arcu sit amet venenatis ultrices. "},
            {"key": 4, "v": "Cras dolor lectus, rutrum sit amet ullamcorper eu, mollis non libero. "},
            {"key": 5, "v": "Aenean velit diam, pulvinar sit amet lacus a, tincidunt faucibus odio. "},
            {"key": 6, "v": "Vestibulum feugiat, nibh ut placerat fringilla, risus felis maximus arcu, at posuere metus dolor in est. "},
            {"key": 7, "v": "Curabitur rutrum odio non cursus suscipit. "},
        ]
        insert_rows("//tmp/t", rowset)

        def make_trigrams(text):
            if len(text) < 3:
                return []

            trigrams = []
            for i in range(len(text) - 2):
                trigram = text[i : i + 3]
                trigrams.append(trigram)

            return list(builtins.set(trigrams))

        for row in rowset:
            trigrams = make_trigrams(row["v"])
            insert_rows("//tmp/fulltext_index", [{"key": row["key"], "tri": t} for t in trigrams])

        searched_word = "placer##t fringilla risus"
        search_trigrams = ", ".join("\"" + t + "\"" for t in make_trigrams(searched_word))

        result = select_rows(f"""
            key, v
            from (
                select key, sum(1) as score
                from [//tmp/fulltext_index]
                where tri in ({search_trigrams})
                group by key
            )
            join [//tmp/t] using key
            order by score desc
            limit 1
        """)

        assert result[0]["key"] == 6
        assert result[0]["v"] == "Vestibulum feugiat, nibh ut placerat fringilla, risus felis maximus arcu, at posuere metus dolor in est. "

    @authors("sabdenovch")
    def test_push_down_group_by_primary_key(self):
        sync_create_cells(1)

        tables = [
            {"path": "//tmp/t", "schema": [
                {"name": "k", "type": "int64", "sort_order": "ascending"},
                {"name": "v", "type": "int64"},
            ]},
            {"path": "//tmp/d", "schema": [
                {"name": "k", "type": "int64", "sort_order": "ascending"},
                {"name": "k_", "type": "int64", "sort_order": "ascending"},
                {"name": "k_extra", "type": "int64", "sort_order": "ascending"},
                {"name": "clicks", "type": "int64"},
            ]},
        ]

        for table in tables:
            path = table["path"]
            schema = table["schema"]
            create("replicated_table", path, attributes={"dynamic": True, "schema": schema})
            replica_id = create_table_replica(
                path,
                self.get_cluster_name(0),
                f"{path}_replica", attributes={"mode": "sync", "enabled": True})
            create(
                "table",
                f"{path}_replica",
                attributes={
                    "dynamic": True,
                    "schema": schema,
                    "upstream_replica_id": replica_id
                })
            sync_mount_table(path)
            sync_mount_table(f"{path}_replica")

        insert_rows("//tmp/t", [{"k": i, "v": 0} for i in range(10)])
        insert_rows("//tmp/d", [{"k": i // 10, "k_": i // 10, "k_extra": i % 10, "clicks": i} for i in range(66)])

        query = """
            k, first(D.k_) AS k_, sum(D.clicks) AS sum FROM [//tmp/t] T
            LEFT JOIN [//tmp/d] D WITH HINT \"{push_down_group_by=%true}\" on T.k = D.k
            GROUP BY T.k AS k
            ORDER BY sum DESC LIMIT 2000"""
        result = defaultdict(int)
        for i in range(66):
            result[i // 10] += i
        for i in range(7, 10):
            result[i] = None
        assert_items_equal(select_rows(query), [{"k": k, "k_": k if k < 7 else None, "sum": v} for k, v in result.items()])

    @authors("nadya73")
    @skip_if_rpc_driver_backend
    def test_select_web_json(self):
        table = "//tmp/table"
        sync_create_cells(1)
        create_dynamic_table(table, schema=[{"name": "ts_column", "type": "timestamp"}])
        sync_mount_table(table)

        insert_rows(table, [{"ts_column": 0}])

        format = yson.loads(b"<column_names=[ts_column];value_format=yql>web_json")

        res = select_rows(f"* from [{table}]", output_format=format)
        assert b"Timestamp" in res
        res = select_rows(f"ts_column from [{table}]", output_format=format)
        assert b"Timestamp" in res

    @authors("sabdenovch")
    def test_cast(self):
        sync_create_cells(1)
        self._create_replicated_table(
            "//tmp/table",
            [
                make_sorted_column("key", "int64"),
                make_column("value", "string"),
                {"name": "lvalue", "type": "any"},
            ],
            [{"key": 15, "value": "[1;2.0;\"string\"]", "lvalue": [13, 23, 33]}])

        expected = [{
            "bool_to_int": 1,
            "int_to_double": 15.0,
            "typed_struct": {
                "integer_field": 1,
                "float_field": 2.0,
                "string_field": "string",
            },
        }]

        casting_query = """CAST(i = 13 AS Int64) AS bool_to_int, cast_operator(key, "Double?") as int_to_double,
            CAST(yson_string_to_any(value) AS `Struct<integer_field:Int32?, float_field:Float, string_field:String>`) AS typed_struct
            FROM `//tmp/table` ARRAY JOIN CAST(lvalue AS `List<Int64?>`) AS i LIMIT 1"""

        assert select_rows(casting_query, expression_builder_version=2, syntax_version=2) == expected

        with raises_yt_error("Function .* is not supported in expression builder v1"):
            select_rows("CAST(key AS Int64) from [//tmp/table]")
        with raises_yt_error("Function .* is not supported in expression builder v1"):
            select_rows("cast_operator(key, 'Int64') from [//tmp/table]")
        with raises_yt_error(code=yt_error_codes.SchemaViolation):
            select_rows("CAST(lvalue AS `Struct<x:String, y:List<Bool>>`) from [//tmp/table]", expression_builder_version=2)
        with raises_yt_error("Misuse of function \"cast_operator\""):
            select_rows("cast_operator(1, 1) from [//tmp/table]", expression_builder_version=2)
        with raises_yt_error("Expected two arguments for \"cast_operator\" function"):
            select_rows("cast_operator(1) from [//tmp/table]", expression_builder_version=2)

    @authors("coteeq")
    def test_rls(self):
        sync_create_cells(1)
        create_user("u")
        self._create_table(
            "//tmp/t",
            [
                make_sorted_column("key", "int64"),
                make_column("value", "string"),
            ],
            [{"key": 15, "value": "asdf"}]
        )

        acl = [
            make_ace("allow", "u", "read"),
            make_ace("allow", "u", "read"),
        ]
        acl[-1]["row_access_predicate"] = "key = 1"
        set("//tmp/t/@acl", acl)

        with raises_yt_error("Access denied .*: row-level ACL is present, but is not supported"):
            select_rows("* from [//tmp/t]", authenticated_user="u")

    @authors("dtorilov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_alter_uint_to_any(self, optimize_for):
        sync_create_cells(1)

        table_path = "//tmp/t"

        create(
            "table",
            table_path,
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "k", "type": "uint64", "sort_order": "ascending"},
                    {"name": "v", "type": "uint64"},
                ],
                "optimize_for": optimize_for,
            },
        )

        sync_mount_table(table_path)
        insert_rows(table_path, [{"k": 42, "v": 1733781290151000}])
        sync_flush_table(table_path)
        initial_chunk_ids = get(f"{table_path}/@chunk_ids")
        sync_unmount_table(table_path)
        alter_table(table_path, schema=[{"name": "k", "type": "uint64", "sort_order": "ascending"}, {"name": "v", "type": "any"}])
        sync_mount_table(table_path)
        insert_rows(table_path, [{"k": 42, "v": ["a", "b", 42]}])
        sync_flush_table(table_path)
        set(f"{table_path}/@forced_compaction_revision", 1)
        remount_table(table_path)

        def check():
            chunk_ids = get(f"{table_path}/@chunk_ids")
            intersection = builtins.set(chunk_ids[:-1]) & builtins.set(initial_chunk_ids[:-1])
            return len(intersection) == 0

        wait(check)
        assert select_rows(f"* from `{table_path}`") == [{'k': 42, 'v': ['a', 'b', 42]}]

    @authors("dtorilov")
    def test_hierarchical_join(self):
        sync_create_cells(1)

        foreign_key_range = 50
        right_row_count = 30
        left_row_count = 20
        foreign_keys_max_length = 10
        value_range = 100

        right_table_rows = [
            {"x": i, "val1": randint(0, value_range), "val2": randint(0, value_range)}
            for i in range(right_row_count)
        ]
        right_row_by_key = {row["x"]: row for row in right_table_rows}

        left_table_rows = []
        for primary_key in range(left_row_count):
            candidates = list(range(foreign_key_range))
            shuffle(candidates)
            foreign_keys = sorted(candidates[:randint(0, foreign_keys_max_length)])
            left_table_rows.append({"pk": primary_key, "fks": foreign_keys})

        self._create_table(
            "//tmp/l",
            [
                {"name": "pk", "type": "int64", "sort_order": "ascending"},
                {"name": "fks", "type_v3": {"type_name": "list", "item": "int64"}},
            ],
            left_table_rows,
        )
        self._create_table(
            "//tmp/r",
            [
                {"name": "x", "type": "int64", "sort_order": "ascending"},
                {"name": "val1", "type": "int64"},
                {"name": "val2", "type": "int64"},
            ],
            right_table_rows,
        )

        foreign_val1_threshold = 40
        mixed_sum_threshold = 60

        expected = []
        for left_row in left_table_rows:
            joined = []
            for foreign_key in left_row["fks"]:
                right_row = right_row_by_key.get(foreign_key)
                if right_row is None:
                    continue
                if right_row["val1"] > foreign_val1_threshold and foreign_key + right_row["val2"] > mixed_sum_threshold:
                    joined.append({"fk": foreign_key, "r.val1": right_row["val1"], "r.val2": right_row["val2"]})
            expected.append({"pk": left_row["pk"], "joined_data": joined})

        actual = select_rows(
            """
            l.pk as pk,
            (select fk, r.val1, r.val2
                from (l.fks as fk)
                join `//tmp/r` as r on fk = r.x
                where r.val1 > {foreign_val1_threshold} and fk + r.val2 > {mixed_sum_threshold}
            ) as joined_data
            from `//tmp/l` as l
            """,
            expression_builder_version=2,
            syntax_version=2,
            placeholder_values={
                "foreign_val1_threshold": foreign_val1_threshold,
                "mixed_sum_threshold": mixed_sum_threshold,
            },
        )
        assert expected == actual

    @authors("dtorilov")
    def test_hierarchical_join_in_where_clause(self):
        sync_create_cells(1)

        right_table_rows = [
            {"x": 10, "c": 100},
            {"x": 20, "c": 200},
            {"x": 30, "c": 300},
        ]

        left_table_rows = [
            {"pk": 1, "fks": [10, 20]},
            {"pk": 2, "fks": [99]},
            {"pk": 3, "fks": [30]},
            {"pk": 4, "fks": []},
        ]

        self._create_table(
            "//tmp/l",
            [
                {"name": "pk", "type": "int64", "sort_order": "ascending"},
                {"name": "fks", "type_v3": {"type_name": "list", "item": "int64"}},
            ],
            left_table_rows,
        )
        self._create_table(
            "//tmp/r",
            [
                {"name": "x", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "int64"},
            ],
            right_table_rows,
        )

        actual = select_rows(
            """
            l.pk as pk
            from `//tmp/l` as l
            where yson_length(
                (select r.c
                    from (l.fks as fk)
                    join `//tmp/r` as r on fk = r.x
                )
            ) > 0
            """,
            expression_builder_version=2,
            syntax_version=2,
        )
        assert actual == [{"pk": 1}, {"pk": 3}]

    @authors("dtorilov")
    def test_hierarchical_join_after_group_by(self):
        sync_create_cells(1)

        left_table_rows = [
            {"pk": 1, "grp": 1, "fk": 10},
            {"pk": 2, "grp": 1, "fk": 20},
            {"pk": 3, "grp": 1, "fk": 99},
            {"pk": 4, "grp": 2, "fk": 30},
            {"pk": 5, "grp": 2, "fk": 40},
            {"pk": 6, "grp": 3, "fk": 55},
        ]

        right_table_rows = [
            {"x": 10, "c": 100},
            {"x": 20, "c": 200},
            {"x": 30, "c": 300},
            {"x": 40, "c": 400},
        ]

        self._create_table(
            "//tmp/l",
            [
                {"name": "pk", "type": "int64", "sort_order": "ascending"},
                {"name": "grp", "type": "int64"},
                {"name": "fk", "type": "int64"},
            ],
            left_table_rows,
        )
        self._create_table(
            "//tmp/r",
            [
                {"name": "x", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "int64"},
            ],
            right_table_rows,
        )

        right_by_key = {row["x"]: row["c"] for row in right_table_rows}

        groups = {}
        for row in left_table_rows:
            groups.setdefault(row["grp"], []).append(row["fk"])

        expected = []
        for grp, fks in sorted(groups.items()):
            joined = []
            for fk in fks:
                if fk in right_by_key:
                    joined.append({"fk": fk, "r.c": right_by_key[fk]})
            expected.append({"grp": grp, "joined_data": joined})

        actual = select_rows(
            """
            l.grp as grp,
            (select fk, r.c
                from (array_agg(l.fk, true) as fk)
                join `//tmp/r` as r on fk = r.x
            ) as joined_data
            from `//tmp/l` as l
            group by grp
            order by grp
            limit 100
            """,
            expression_builder_version=2,
            syntax_version=2,
        )
        assert expected == actual

    @authors("dgolear")
    def test_hierarchical_join_orm_satellite_tables(self):
        sync_create_cells(1)

        object_key_schema = [
            {
                "name": "hash",
                "type": "uint64",
                "expression": "farm_hash([meta.publisher_id])",
                "sort_order": "ascending",
            },
            {"name": "meta.publisher_id", "type": "int64", "sort_order": "ascending"},
            {"name": "meta.id", "type": "int64", "sort_order": "ascending"},
            {"name": "meta.id2", "type": "int64", "sort_order": "ascending"},
        ]
        satellite_schema = object_key_schema + [
            {"name": "attribute_id", "type": "int64", "sort_order": "ascending"},
            {"name": "map_key", "type": "string", "sort_order": "ascending"},
            {"name": "value", "type": "uint64"},
        ]

        book_keys = [(1, 10, 100), (1, 11, 100), (2, 10, 100), (2, 10, 101)]
        self._create_table(
            "//tmp/books",
            object_key_schema + [{"name": "spec.year", "type": "int64"}],
            [
                {"meta.publisher_id": p, "meta.id": i, "meta.id2": i2, "spec.year": 2000 + n}
                for n, (p, i, i2) in enumerate(book_keys)
            ],
        )

        warehouse_attribute_id = 0
        other_attribute_id = 1
        orphan_key = (2, 10, 102)
        warehouse = {
            (1, 10, 100): {"north": 10, "south": 20, "east": 30},
            (2, 10, 100): {"west": 5},
            orphan_key: {"north": 1},
        }
        other = {
            (1, 10, 100): {"north": 999},
            (2, 10, 101): {"lost": 7},
        }
        capacity = {
            (1, 11, 100): {"a": 1, "b": 2},
            (2, 10, 100): {"c": 3},
        }

        def satellite_rows(maps_by_attribute_id):
            return [
                {
                    "meta.publisher_id": p,
                    "meta.id": i,
                    "meta.id2": i2,
                    "attribute_id": attribute_id,
                    "map_key": map_key,
                    "value": yson.YsonUint64(value),
                }
                for attribute_id, maps in maps_by_attribute_id.items()
                for (p, i, i2), entries in maps.items()
                for map_key, value in entries.items()
            ]

        self._create_table(
            "//tmp/books_warehouse",
            satellite_schema,
            satellite_rows({warehouse_attribute_id: warehouse, other_attribute_id: other}),
        )
        self._create_table(
            "//tmp/books_capacity",
            satellite_schema,
            satellite_rows({0: capacity}),
        )

        def expected_map(maps, key):
            return [{"s.map_key": k, "s.value": v} for k, v in sorted(maps.get(key, {}).items())]

        expected = [
            {
                "publisher_id": p,
                "id": i,
                "id2": i2,
                "warehouse": expected_map(warehouse, (p, i, i2)),
                "other": expected_map(other, (p, i, i2)),
                "capacity": expected_map(capacity, (p, i, i2)),
            }
            for p, i, i2 in sorted(book_keys)
        ]

        def satellite_subquery(name, table, attribute_id):
            return f"""
                (select s.map_key, s.value
                    from (cast(make_list(b.`meta.id`) as `List<Int64>`) as {name}_id)
                    join `{table}` as s
                        on (b.`meta.publisher_id`, {name}_id, b.`meta.id2`, {attribute_id}) =
                            (s.`meta.publisher_id`, s.`meta.id`, s.`meta.id2`, s.attribute_id)
                ) as {name}
            """

        actual = select_rows(
            f"""
            b.`meta.publisher_id` as publisher_id,
            b.`meta.id` as id,
            b.`meta.id2` as id2,
            {satellite_subquery("warehouse", "//tmp/books_warehouse", warehouse_attribute_id)},
            {satellite_subquery("other", "//tmp/books_warehouse", other_attribute_id)},
            {satellite_subquery("capacity", "//tmp/books_capacity", 0)}
            from `//tmp/books` as b
            """,
            expression_builder_version=2,
            syntax_version=2,
        )

        for row in actual:
            for column in ("warehouse", "other", "capacity"):
                row[column] = sorted(row[column], key=lambda entry: entry["s.map_key"])
        actual.sort(key=lambda row: (row["publisher_id"], row["id"], row["id2"]))
        assert expected == actual

    @authors("dgolear")
    @pytest.mark.parametrize("with_parent_table", [False, True])
    def test_hierarchical_join_orm_repeated_view(self, with_parent_table):
        sync_create_cells(1)

        self._create_table(
            "//tmp/authors",
            [
                {"name": "meta.id", "type": "utf8", "sort_order": "ascending"},
                {"name": "spec.name", "type": "utf8"},
            ],
            [
                {"meta.id": "a", "spec.name": "Alice"},
                {"meta.id": "b", "spec.name": "Bob"},
                {"meta.id": "c", "spec.name": "Carol"},
            ],
        )
        self._create_table(
            "//tmp/editions",
            [
                {"name": "meta.id", "type": "int64", "sort_order": "ascending"},
                {"name": "meta.id2", "type": "int64", "sort_order": "ascending"},
                {"name": "spec.name", "type": "utf8"},
            ],
            [
                {"meta.id": 1, "meta.id2": 10, "spec.name": "E1"},
                {"meta.id": 1, "meta.id2": 11, "spec.name": "E1b"},
                {"meta.id": 2, "meta.id2": 20, "spec.name": "E2"},
            ],
        )
        self._create_table(
            "//tmp/books",
            [
                {
                    "name": "hash",
                    "type": "uint64",
                    "expression": "farm_hash([meta.publisher_id])",
                    "sort_order": "ascending",
                },
                {"name": "meta.publisher_id", "type": "int64", "sort_order": "ascending"},
                {"name": "meta.id", "type": "int64", "sort_order": "ascending"},
                {"name": "meta.id2", "type": "int64", "sort_order": "ascending"},
                {"name": "spec.author_ids", "type": "any"},
                {"name": "status.related_books_ids", "type": "any"},
                {"name": "status.related_books_id2s", "type": "any"},
            ],
            [
                {
                    "meta.publisher_id": 100,
                    "meta.id": 1,
                    "meta.id2": 10,
                    "spec.author_ids": ["c", "a", "c", "missing"],
                    "status.related_books_ids": [2, 1, 1],
                    "status.related_books_id2s": [20, 10, 12],
                },
                {
                    "meta.publisher_id": 100,
                    "meta.id": 1,
                    "meta.id2": 20,
                    "spec.author_ids": [],
                    "status.related_books_ids": [],
                    "status.related_books_id2s": [],
                },
                {
                    "meta.publisher_id": 200,
                    "meta.id": 3,
                    "meta.id2": 10,
                    "spec.author_ids": ["b"],
                    "status.related_books_ids": [1],
                    "status.related_books_id2s": [11],
                },
            ],
        )

        book_source = "`//tmp/books` as b"
        if with_parent_table:
            self._create_table(
                "//tmp/books_to_publishers",
                [
                    {
                        "name": "hash",
                        "type": "uint64",
                        "expression": "farm_hash([meta.id], [meta.id2])",
                        "sort_order": "ascending",
                    },
                    {"name": "meta.id", "type": "int64", "sort_order": "ascending"},
                    {"name": "meta.id2", "type": "int64", "sort_order": "ascending"},
                    {"name": "meta.publisher_id", "type": "int64"},
                ],
                [
                    {"meta.id": 1, "meta.id2": 10, "meta.publisher_id": 100},
                    {"meta.id": 1, "meta.id2": 20, "meta.publisher_id": 100},
                    {"meta.id": 3, "meta.id2": 10, "meta.publisher_id": 200},
                ],
            )
            book_source = """
                `//tmp/books_to_publishers` as p
                join `//tmp/books` as b
                    on (p.`meta.publisher_id`, p.`meta.id`, p.`meta.id2`) =
                        (b.`meta.publisher_id`, b.`meta.id`, b.`meta.id2`)
            """

        actual = select_rows(
            f"""
            b.`meta.id` as id,
            b.`meta.id2` as id2,
            b.`meta.publisher_id` as publisher_id,
            (select a.`spec.name` as author_name
                from (cast(b.`spec.author_ids` as `List<String>`) as author_id)
                join `//tmp/authors` as a on author_id = a.`meta.id`
            ) as authors,
            (select left_author_id, la.`spec.name` as left_author_name
                from (cast(b.`spec.author_ids` as `List<String>`) as left_author_id)
                left join `//tmp/authors` as la on left_author_id = la.`meta.id`
            ) as authors_with_missing,
            (select e.`spec.name` as edition_name
                from (
                    cast(b.`status.related_books_ids` as `List<Int64>`) as related_id,
                    cast(b.`status.related_books_id2s` as `List<Int64>`) as related_id2)
                join `//tmp/editions` as e on (related_id, related_id2) = (e.`meta.id`, e.`meta.id2`)
            ) as related_books
            from {book_source}
            order by id, id2
            limit 100
            """,
            expression_builder_version=2,
            syntax_version=2,
        )

        assert actual == [
            {
                "id": 1,
                "id2": 10,
                "publisher_id": 100,
                "authors": [{"author_name": "Carol"}, {"author_name": "Alice"}, {"author_name": "Carol"}],
                "authors_with_missing": [
                    {"left_author_id": "c", "left_author_name": "Carol"},
                    {"left_author_id": "a", "left_author_name": "Alice"},
                    {"left_author_id": "c", "left_author_name": "Carol"},
                    {"left_author_id": "missing", "left_author_name": None},
                ],
                "related_books": [{"edition_name": "E2"}, {"edition_name": "E1"}],
            },
            {
                "id": 1,
                "id2": 20,
                "publisher_id": 100,
                "authors": [],
                "authors_with_missing": [],
                "related_books": [],
            },
            {
                "id": 3,
                "id2": 10,
                "publisher_id": 200,
                "authors": [{"author_name": "Bob"}],
                "authors_with_missing": [{"left_author_id": "b", "left_author_name": "Bob"}],
                "related_books": [{"edition_name": "E1b"}],
            },
        ]

    @authors("deep")
    def test_scan_order_in_statistics(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/t",
            [
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "int64"},
            ],
            [{"a": i, "b": i, "c": i} for i in range(10)],
        )

        def select_rows_returning_scan_order(query):
            response_parameters = {}
            select_rows(query, response_parameters=response_parameters, enable_statistics=True)
            # Response parameters arrive as YSON, so the scan order comes back as bytes.
            return response_parameters["scan_order"].decode()

        for query, scan_order in [
            ("* from [//tmp/t] order by a asc limit 10", "ordered"),
            ("* from [//tmp/t] where a > 5 order by a asc limit 10", "ordered"),
            ("* from [//tmp/t] order by b desc limit 10", "unordered"),
            ("* from [//tmp/t] where a in (1, 3, 5) order by b desc limit 10", "unordered"),
        ]:
            assert select_rows_returning_scan_order(query) == scan_order
            assert explain_query(query)["query"]["scan_order"] == scan_order


class TestQueryRpcProxy(TestQuery):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 3
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True

    @authors("dtorilov")
    def test_hierarchical_join_composite_key_top_distinct_values(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/t",
            [
                {"name": "hash", "type": "uint64", "sort_order": "ascending",
                 "expression": "farm_hash([meta.group_id])"},
                {"name": "meta.group_id", "type": "uint64", "sort_order": "ascending"},
                {"name": "meta.id", "type": "uint64", "sort_order": "ascending"},
                {"name": "dummy", "type": "int64"},
            ],
            [{"meta.group_id": 1, "meta.id": key_id} for key_id in (10, 20, 30)],
        )
        foreign_rows = [
            {"group_id": 1, "source_id": 10, "value_id": value_id}
            for value_id in range(1, 103)
        ] + [
            {"group_id": 1, "source_id": 20, "value_id": 200},
            {"group_id": 1, "source_id": 20, "value_id": 201},
            {"group_id": 2, "source_id": 10, "value_id": 0},
        ]
        self._create_table(
            "//tmp/foreign",
            [
                {"name": "hash", "type": "uint64", "sort_order": "ascending",
                 "expression": "farm_hash([group_id])"},
                {"name": "group_id", "type": "uint64", "sort_order": "ascending"},
                {"name": "source_id", "type": "uint64", "sort_order": "ascending"},
                {"name": "value_id", "type": "uint64", "sort_order": "ascending"},
                {"name": "dummy", "type": "int64"},
            ],
            foreign_rows,
        )

        query = """
        SELECT
            t.`meta.id` AS key_id,
            (
                SELECT value_id
                FROM (
                    CAST(make_list(t.`meta.group_id`) AS `List<Uint64>`) AS group_id,
                    CAST(make_list(t.`meta.id`) AS `List<Uint64>`) AS join_key
                )
                JOIN `//tmp/foreign` AS f
                    ON (group_id, join_key) =
                       (f.group_id, f.source_id)
                GROUP BY f.value_id AS value_id
                ORDER BY value_id ASC
                LIMIT 100
            ) AS value_ids
        FROM `//tmp/t` AS t
        """
        # COMPAT(dtorilov): Remove after 26.2.
        with self.RpcProxyDynamicConfig("/query_engine_config/enable_scalar_subquery_order_by_and_limit", True):
            actual = select_rows(query, expression_builder_version=2, syntax_version=2)

        expected = [
            {"key_id": 10, "value_ids": [{"value_id": value_id} for value_id in range(1, 101)]},
            {"key_id": 20, "value_ids": [{"value_id": 200}, {"value_id": 201}]},
            {"key_id": 30, "value_ids": []},
        ]
        assert sorted(actual, key=lambda row: row["key_id"]) == expected

    @authors("dtorilov")
    def test_hierarchical_join_filtered_top_values(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/t",
            [
                {"name": "hash", "type": "uint64", "sort_order": "ascending",
                 "expression": "farm_hash([meta.id])"},
                {"name": "meta.id", "type": "uint64", "sort_order": "ascending"},
                {"name": "dummy", "type": "int64"},
            ],
            [{"meta.id": 1}, {"meta.id": 2}],
        )
        foreign_rows = [
            {"id": 1, "kind": "selected", "name": f"item{index:02d}", "value": value}
            for index, value in enumerate([5, 100, 20, 20, 10, 9, 8, 7, 6, 4, 3, 2], start=1)
        ] + [
            {"id": 1, "kind": "selected", "name": "negative", "value": -1},
            {"id": 1, "kind": "selected", "name": "zero", "value": 0},
            {"id": 1, "kind": "unrelated", "name": "other", "value": 1000},
        ]
        self._create_table(
            "//tmp/foreign",
            [
                {"name": "hash", "type": "uint64", "sort_order": "ascending",
                 "expression": "farm_hash([id])"},
                {"name": "id", "type": "uint64", "sort_order": "ascending"},
                {"name": "kind", "type": "string", "sort_order": "ascending"},
                {"name": "name", "type": "string", "sort_order": "ascending"},
                {"name": "value", "type": "int64", "aggregate": "sum", "lock": "value", "group": "value"},
            ],
            foreign_rows,
        )

        query = """
        SELECT
            t.`meta.id` AS key_id,
            (
                SELECT f.name AS item, f.value AS score
                FROM (CAST(make_list(t.`meta.id`) AS `List<Uint64>`) AS join_key)
                JOIN `//tmp/foreign` AS f
                    ON join_key = f.id
                WHERE
                    f.kind = 'selected'
                    AND f.value > 0
                ORDER BY f.value DESC, f.name ASC
                LIMIT 10
            ) AS top_items
        FROM `//tmp/t` AS t
        """
        # COMPAT(dtorilov): Remove after 26.2.
        with self.RpcProxyDynamicConfig("/query_engine_config/enable_scalar_subquery_order_by_and_limit", True):
            actual = select_rows(query, expression_builder_version=2, syntax_version=2)

        expected = [
            {"key_id": 1, "top_items": [
                {"item": "item02", "score": 100},
                {"item": "item03", "score": 20},
                {"item": "item04", "score": 20},
                {"item": "item05", "score": 10},
                {"item": "item06", "score": 9},
                {"item": "item07", "score": 8},
                {"item": "item08", "score": 7},
                {"item": "item09", "score": 6},
                {"item": "item01", "score": 5},
                {"item": "item10", "score": 4},
            ]},
            {"key_id": 2, "top_items": []},
        ]
        assert sorted(actual, key=lambda row: row["key_id"]) == expected

    @authors("dtorilov")
    def test_hierarchical_join_filtered_top_aggregates(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/t",
            [
                {"name": "hash", "type": "uint64", "sort_order": "ascending",
                 "expression": "farm_hash([meta.group_id])"},
                {"name": "meta.group_id", "type": "uint64", "sort_order": "ascending"},
                {"name": "meta.id", "type": "uint64", "sort_order": "ascending"},
                {"name": "dummy", "type": "int64"},
            ],
            [{"meta.group_id": 1, "meta.id": key_id} for key_id in (10, 20, 30)],
        )
        foreign_rows = [
            {"key_id": 10, "category_id": 1, "timestamp": 999, "amount": 1000.0, "count": 100},
            {"key_id": 10, "category_id": 1, "timestamp": 1000, "amount": 40.25, "count": 2},
            {"key_id": 10, "category_id": 1, "timestamp": 1999, "amount": 59.75, "count": 3},
            {"key_id": 10, "category_id": 1, "timestamp": 2000, "amount": 1000.0, "count": 100},
            {"key_id": 10, "category_id": 2, "timestamp": 1500, "amount": 100.0, "count": 4},
        ] + [
            {"key_id": 10, "category_id": category_id, "timestamp": 1500,
             "amount": float(100 - category_id), "count": category_id}
            for category_id in range(3, 13)
        ] + [
            {"key_id": 10, "category_id": 99, "timestamp": 1500, "amount": 1000.0, "count": 100},
            {"key_id": 20, "category_id": 1, "timestamp": 1100, "amount": 1.5, "count": 1},
            {"key_id": 20, "category_id": 1, "timestamp": 1200, "amount": 2.5, "count": 2},
            {"key_id": 20, "category_id": 2, "timestamp": 1500, "amount": 4.0, "count": 5},
            {"key_id": 30, "category_id": 1, "timestamp": 2000, "amount": 1000.0, "count": 100},
        ]
        self._create_table(
            "//tmp/foreign",
            [
                {"name": "key_id", "type": "uint64", "sort_order": "ascending"},
                {"name": "category_id", "type": "uint64", "sort_order": "ascending"},
                {"name": "timestamp", "type": "uint64", "sort_order": "ascending"},
                {"name": "amount", "type": "double"},
                {"name": "count", "type": "int64"},
            ],
            foreign_rows,
        )

        query = """
        SELECT
            t.`meta.id` AS key_id,
            (
                SELECT
                    category_id,
                    sum(f.amount) AS amount,
                    sum(f.count) AS total_count
                FROM (CAST(make_list(t.`meta.id`) AS `List<Uint64>`) AS join_key)
                JOIN `//tmp/foreign` AS f
                    ON join_key = f.key_id
                WHERE
                    f.timestamp >= {from_time}
                    AND f.timestamp < {to_time}
                    AND f.category_id IN {category_ids}
                GROUP BY f.category_id AS category_id
                ORDER BY sum(f.amount) DESC, category_id ASC
                LIMIT 10
            ) AS top_groups
        FROM `//tmp/t` AS t
        """
        # COMPAT(dtorilov): Remove after 26.2.
        with self.RpcProxyDynamicConfig("/query_engine_config/enable_scalar_subquery_order_by_and_limit", True):
            actual = select_rows(
                query,
                expression_builder_version=2,
                syntax_version=2,
                placeholder_values={
                    "from_time": yson.YsonUint64(1000),
                    "to_time": yson.YsonUint64(2000),
                    "category_ids": [yson.YsonUint64(category_id) for category_id in range(1, 13)],
                },
            )

        expected = [
            {"key_id": 10, "top_groups": [
                {"category_id": 1, "amount": 100.0, "total_count": 5},
                {"category_id": 2, "amount": 100.0, "total_count": 4},
            ] + [
                {"category_id": category_id, "amount": float(100 - category_id), "total_count": category_id}
                for category_id in range(3, 11)
            ]},
            {"key_id": 20, "top_groups": [
                {"category_id": 1, "amount": 4.0, "total_count": 3},
                {"category_id": 2, "amount": 4.0, "total_count": 5},
            ]},
            {"key_id": 30, "top_groups": []},
        ]
        assert sorted(actual, key=lambda row: row["key_id"]) == expected

    @authors("akozhikhov", "alexelexa")
    def test_detailed_select_profiling(self):
        table_path = f"//tmp/{generate_uuid()}"
        sync_create_cells(1)
        create(
            "table",
            table_path,
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
                "enable_detailed_profiling": True,
            },
        )
        sync_mount_table(table_path)

        rows = [{"key": 1, "value": "one"}]
        insert_rows(table_path, rows)

        node_select_duration_histogram = profiler_factory().at_tablet_node(table_path).histogram(
            name="select/duration")

        rpc_proxy = ls("//sys/rpc_proxies")[0]

        rpc_driver_config = deepcopy(self.Env.configs["rpc_driver"])
        rpc_driver_config["proxy_addresses"] = [rpc_proxy]
        rpc_driver_config["api_version"] = 3
        rpc_driver = Driver(config=rpc_driver_config)

        proxy_select_duration_histogram = profiler_factory().at_rpc_proxy(rpc_proxy).histogram(
            name="rpc_proxy/detailed_table_statistics/select_duration",
            fixed_tags={"table_path": table_path})

        def check(select_duration_histogram):
            prev_bin_counters_sum = sum(bin["count"] for bin in select_duration_histogram.get_bins(verbose=True))

            def _check():
                try:
                    bins = select_duration_histogram.get_bins(verbose=True)
                    bin_counters = [bin["count"] for bin in bins]
                    if sum(bin_counters) == prev_bin_counters_sum:
                        return False
                    if len(bin_counters) < 20:
                        return False
                    return True
                except YtError as e:
                    # TODO(eshcherbin): get rid of this.
                    if "No sensors have been collected so far" not in str(e):
                        raise e

            assert select_rows(f"* from [{table_path}]", driver=rpc_driver) == rows

            try:
                wait(lambda: _check(), iter=5, sleep_backoff=0.5)
                return True
            except WaitFailed:
                return False

        wait(lambda: check(node_select_duration_histogram))
        wait(lambda: check(proxy_select_duration_histogram))

        assert profiler_factory().at_rpc_proxy(rpc_proxy).get(
            name="rpc_proxy/detailed_table_statistics/select_mount_cache_wait_time",
            tags={"table_path": table_path},
            postprocessor=lambda data: data.get('all_time_max'),
            summary_as_max_for_all_time=True,
            export_summary_as_max=True,
            verbose=False,
            default=0) > 0

    @authors("dtorilov")
    def test_ql_corpus(self):
        sync_create_cells(1)

        self._create_table(
            "//tmp/queue",
            [
                {"name": "query", "type": "string"},
            ],
            [],
            "scan",
        )

        set("//sys/rpc_proxies/@config", {})
        set("//sys/rpc_proxies/@config/api", {})
        set("//sys/rpc_proxies/@config/api/query_corpus_reporter", {"period": 1, "splay": 0, "jitter": 0, "table_path": "//tmp/queue", "enable": True})

        self._create_table(
            "//tmp/t",
            [
                {"name": "k", "type": "int64", "sort_order": "ascending"},
                {"name": "v", "type": "int64"},
            ],
            [],
            "scan",
        )

        queries = {
            "0 from [//tmp/t]",
            "42 from [//tmp/t]",
            "k + 42 from [//tmp/t] where k > 0",
        }

        for query in queries:
            select_rows(query)

        time.sleep(1)

        corpus = builtins.set(map(lambda x : x['query'], select_rows("query from [//tmp/queue]")))
        assert corpus == queries

    @authors("sabdenovch")
    def test_async_preference(self):
        sync_create_cells(1)

        path = "//tmp/t"
        schema = [
            make_sorted_column("key", "int32"),
            make_column("value", "int32"),
        ]
        create("replicated_table", path, attributes={"dynamic": True, "schema": schema})
        for replica in ("abel", "cain"):
            replica_id = create_table_replica(
                path,
                self.get_cluster_name(0),
                f"{path}_{replica}", attributes={"mode": "async"})
            create(
                "table",
                f"{path}_{replica}",
                attributes={
                    "dynamic": True,
                    "schema": schema,
                    "upstream_replica_id": replica_id
                })
            if replica == "abel":
                sync_enable_table_replica(replica_id)
            sync_mount_table(f"{path}_{replica}")

        sync_mount_table(path)
        data = [{"key": 0, "value": 0}]
        insert_rows(path, data, require_sync_replica=False)
        wait(lambda: select_rows("* from [//tmp/t_abel]"))

        sync_enable_table_replica(replica_id)  # enable cain.

        assert select_rows("* from [//tmp/t] with hint \"{require_sync_replica=%false}\"") == data

    @authors("dtorilov")
    def test_yt_27169(self):
        sync_create_cells(1)
        set("//sys/rpc_proxies/@config", {})
        set("//sys/rpc_proxies/@config/query_engine_config", {})
        set("//sys/rpc_proxies/@config/query_engine_config/allow_join_with_async_last_committed_timestamp_if_require_sync_replica_is_false", True)
        self._create_table("//tmp/l", [{"name": "k", "type": "int64", "sort_order": "ascending"}, {"name": "v", "type": "string"}], [], "scan")
        self._create_table("//tmp/r", [{"name": "k", "type": "int64", "sort_order": "ascending"}, {"name": "v", "type": "string"}], [], "scan")
        insert_rows("//tmp/l", [{"k": 1, "v": "old"}])
        insert_rows("//tmp/r", [{"k": 1, "v": "old"}])
        old_timestamp = generate_timestamp()
        insert_rows("//tmp/l", [{"k": 1, "v": "new"}], update=True)
        insert_rows("//tmp/r", [{"k": 1, "v": "new"}], update=True)
        result = select_rows("""l.v, r.v from [//tmp/l] l join [//tmp/r] r with hint "{require_sync_replica=%false}" on l.k = r.k""", timestamp=old_timestamp)
        expected = [{"l.v": "old", "r.v": "new"}]
        assert result == expected
        new_timestamp = generate_timestamp()
        result = select_rows("""l.v, r.v from [//tmp/l] l join [//tmp/r] r with hint "{require_sync_replica=%false}" on l.k = r.k """, timestamp=new_timestamp)
        expected = [{"l.v": "new", "r.v": "new"}]
        assert result == expected
        set("//sys/rpc_proxies/@config/query_engine_config/allow_join_with_async_last_committed_timestamp_if_require_sync_replica_is_false", False)
        time.sleep(1)
        result = select_rows("""l.v, r.v from [//tmp/l] l join [//tmp/r] r with hint "{require_sync_replica=%false}" on l.k = r.k """, timestamp=old_timestamp)
        expected = [{"l.v": "old", "r.v": "old"}]
        assert result == expected

    @authors("dtorilov")
    def test_select_with_limit_read_data_weight(self):
        length = 100
        sync_create_cells(3)
        path = "//tmp/t"
        schema = [
            make_sorted_column("key", "int64"),
            make_column("value", "int64"),
        ]
        create("table", path, attributes={"dynamic": True, "schema": schema})
        reshard_table(path, [[]] + [[i] for i in range(10, length * 10, 10)])
        sync_mount_table(path)
        insert_rows(path, [{"key": i, "value": i} for i in range(length * 10)])
        set("//sys/rpc_proxies/@config", {})
        set("//sys/rpc_proxies/@config/cluster_connection", {})
        set("//sys/rpc_proxies/@config/cluster_connection/disable_adaptive_ordered_schemaful_reader", True)
        time.sleep(1)
        select_rows(f"* from [{path}] where key > 500 limit 10")
        statistics = [get(f"{path}/@tablets/{i}/performance_counters/dynamic_row_read_count") for i in range(length)]
        assert all(map(lambda x : x == 0, statistics[:(length//2)]))
        assert statistics[length//2] != 0
        assert all(map(lambda x : x == 0, statistics[(length//2+2):]))
        set("//sys/rpc_proxies/@config/cluster_connection/disable_adaptive_ordered_schemaful_reader", False)
        time.sleep(1)
        select_rows(f"* from [{path}] where key > 500 limit 10")
        statistics = [get(f"{path}/@tablets/{i}/performance_counters/dynamic_row_read_count") for i in range(length)]
        assert all(map(lambda x : x == 0, statistics[:(length//2)]))
        assert statistics[length//2] != 0
        assert all(map(lambda x : x == 0, statistics[(length//2+3):]))

    @pytest.fixture
    def group_by_first_prefix_optimization(self):
        def configure(enabled):
            update_nodes_dynamic_config({
                "query_engine_config": {"enable_group_by_split_limited_scan_into_union_scans_optimization": enabled},
            })
        configure(False)
        try:
            yield configure
        finally:
            configure(False)

    @authors("dtorilov")
    def test_group_by_first_prefix_tablet_boundaries(self, group_by_first_prefix_optimization):
        group_by_first_prefix_optimization(True)
        sync_create_cells(2)
        tables = {False: "//tmp/plain", True: "//tmp/computed"}
        for computed, path in tables.items():
            schema = [
                make_sorted_column("prefix", "int64"),
                make_sorted_column("suffix", "int64"),
                make_column("value", optional_type("int64"), aggregate="max"),
            ]
            if computed:
                schema.insert(0, {
                    "name": "bucket", "type": "int64", "sort_order": "ascending", "expression": "prefix % 2",
                })
            create("table", path, attributes={"dynamic": True, "schema": schema})

            pivot = [10, 8]
            if computed:
                pivot.insert(0, 0)
            reshard_table(path, [[], pivot])
            mount_table(path)
        prefixes = [10, 11, 1000, 1001]
        rows = [
            {
                "prefix": prefix,
                "suffix": suffix,
                "value": yson.YsonEntity() if prefix == 1001 else prefix * 100,
            }
            for prefix in prefixes for suffix in range(32)
        ]
        for path in tables.values():
            wait_for_tablet_state(path, "mounted")
            insert_rows(path, rows)

        expected = [
            {"prefix": prefix, "value": yson.YsonEntity() if prefix == 1001 else prefix * 100}
            for prefix in reversed(prefixes)
        ]
        # These options only affect reads; reuse the tables for the complete matrix.
        for key_kind, ordered in product(["plain", "computed", "omitted_computed"], [False, True]):
            path = tables[key_kind != "plain"]
            group_by = "group by bucket, prefix" if key_kind == "computed" else "group by prefix"
            order_by = "order by prefix desc" if ordered else ""
            query = (
                f"prefix, first(value) as value from [{path}] "
                f"where prefix in (10, 11, 1000, 1001, 9999, 10) and suffix >= 2 "
                f"{group_by} {order_by} limit 500"
            )
            for merge_versioned_rows, range_expansion_limit in product([False, True], [1, 1000]):
                print_debug("Tablet boundary case:", key_kind, ordered, merge_versioned_rows, range_expansion_limit)
                result = select_rows(
                    query,
                    merge_versioned_rows=merge_versioned_rows,
                    new_range_inference=True,
                    range_expansion_limit=range_expansion_limit,
                )
                if ordered:
                    assert result == expected
                else:
                    assert_items_equal(result, expected)

    @staticmethod
    def _group_by_leaf_statistic(statistics, name):
        children = statistics.get("inner_statistics", [])
        if children:
            return sum(TestQueryRpcProxy._group_by_leaf_statistic(child, name) for child in children)
        return statistics[name]

    def _prepare_group_by_prefix_read_weight_tables(self, prefixes, rows_per_prefix, tables):
        sync_create_cells(1)
        for path, storage, computed in tables:
            schema = [
                make_sorted_column("prefix", "int64"),
                make_sorted_column("suffix", "int64"),
                make_column("payload", "string", aggregate="max"),
            ]
            if computed:
                schema.insert(0, {
                    "name": "bucket", "type": "int64", "sort_order": "ascending", "expression": "prefix % 2",
                })
            # Rotation during insertion can duplicate locked rows across stores,
            # inflating rows_read when merge_versioned_rows is false.
            create("table", path, attributes={
                "dynamic": True,
                "schema": schema,
                "optimize_for": "scan" if storage == "scan" else "lookup",
                "enable_store_rotation": False,
            })
            mount_table(path)
        for path, _, _ in tables:
            wait_for_tablet_state(path, "mounted")

        rows = [
            {"prefix": prefix, "suffix": suffix, "payload": "x" * 128}
            for prefix in prefixes for suffix in range(rows_per_prefix)
        ]
        # Overlap independent preparation, but finish every write before querying.
        responses = [insert_rows(path, rows, return_response=True) for path, _, _ in tables]
        for response in responses:
            response.wait()
            assert response.is_ok(), response.error()

        flushed_paths = [path for path, storage, _ in tables if storage != "dynamic"]
        for path in flushed_paths:
            freeze_table(path)
        for path in flushed_paths:
            wait_for_tablet_state(path, "frozen")
        for path in flushed_paths:
            unfreeze_table(path)
        for path in flushed_paths:
            wait_for_tablet_state(path, "mounted")

    @staticmethod
    def _select_group_by_prefix_with_statistics(query, **options):
        statistics = {}
        rows = select_rows(
            query,
            enable_statistics=True,
            statistics_aggregation="none",
            response_parameters=statistics,
            **options,
        )
        return rows, statistics

    def _assert_group_by_prefix_read_statistics(self, baseline, optimized, prefix_count, rows_per_prefix):
        def count_statistics(statistics):
            return 1 + sum(count_statistics(child) for child in statistics.get("inner_statistics", []))

        assert count_statistics(optimized) <= count_statistics(baseline)

        before_rows = self._group_by_leaf_statistic(baseline, "rows_read")
        after_rows = self._group_by_leaf_statistic(optimized, "rows_read")
        assert before_rows == prefix_count * rows_per_prefix
        assert 2 * prefix_count <= after_rows <= 3 * prefix_count

        before_weight = self._group_by_leaf_statistic(baseline, "data_weight_read")
        after_weight = self._group_by_leaf_statistic(optimized, "data_weight_read")
        assert after_weight > 0
        assert before_weight * after_rows == after_weight * before_rows

    @authors("dtorilov")
    @pytest.mark.parametrize("flush", [False, True])
    def test_group_by_first_single_prefix_read_data_weight(self, flush, group_by_first_prefix_optimization):
        rows_per_prefix = 4096
        path = "//tmp/t"
        self._prepare_group_by_prefix_read_weight_tables(
            [0], rows_per_prefix, [(path, "lookup" if flush else "dynamic", False)])
        keys = ", ".join(str(index * 1000) for index in range(500))
        query = (
            f"prefix, first(suffix) as suffix, first(payload) as payload from [{path}] "
            f"where prefix in ({keys}) group by prefix limit 500"
        )
        baseline_rows, baseline = self._select_group_by_prefix_with_statistics(query)
        group_by_first_prefix_optimization(True)
        reduced_rows, reduced = self._select_group_by_prefix_with_statistics(query)
        assert baseline_rows == reduced_rows == [{"prefix": 0, "suffix": 0, "payload": "x" * 128}]
        self._assert_group_by_prefix_read_statistics(baseline, reduced, 1, rows_per_prefix)
        assert self._group_by_leaf_statistic(reduced, "query_count") == 500

    @authors("dtorilov")
    def test_group_by_first_sparse_prefix_read_data_weight(self, group_by_first_prefix_optimization):
        prefixes = [index * 1000 for index in range(8)]
        rows_per_prefix = 4096
        tables = [
            (f"//tmp/t_{storage}_{computed}", storage, computed)
            for storage, computed in product(["dynamic", "lookup", "scan"], [False, True])
        ]
        self._prepare_group_by_prefix_read_weight_tables(prefixes, rows_per_prefix, tables)
        keys = ", ".join(str(index * 1000) for index in range(500))
        baselines = {}
        # Collect every baseline before enabling the optimization once for all cases.
        for (path, storage, computed), ordered, merge_versioned_rows in product(tables, [False, True], [False, True]):
            case = (storage, computed, ordered, merge_versioned_rows)
            print_debug("Sparse prefix baseline:", case)
            order_by = "order by payload desc, prefix desc" if ordered else ""
            query = (
                f"prefix, first(suffix) as suffix, first(payload) as payload from [{path}] "
                f"where prefix in ({keys}) group by prefix {order_by} limit 500"
            )
            baseline_rows, baseline = self._select_group_by_prefix_with_statistics(
                query, merge_versioned_rows=merge_versioned_rows)
            baselines[case] = (query, baseline_rows, baseline)

        group_by_first_prefix_optimization(True)
        expected = [{"prefix": prefix, "suffix": 0, "payload": "x" * 128} for prefix in prefixes]
        for case, (query, baseline_rows, baseline) in baselines.items():
            print_debug("Sparse prefix optimized:", case)
            _, _, ordered, merge_versioned_rows = case
            result, optimized = self._select_group_by_prefix_with_statistics(
                query, merge_versioned_rows=merge_versioned_rows)
            assert_items_equal(baseline_rows, expected)
            if ordered:
                assert result == list(reversed(expected))
            else:
                assert_items_equal(result, expected)
            # One tablet per query: local splitting must not turn the 500-key IN into RPC fanout.
            assert len(baseline["inner_statistics"]) == len(optimized["inner_statistics"]) == 1
            self._assert_group_by_prefix_read_statistics(baseline, optimized, len(prefixes), rows_per_prefix)

    @pytest.fixture
    def enable_heavy_range_inference_in_joins(self):
        set("//sys/rpc_proxies/@config", {})
        set("//sys/rpc_proxies/@config/query_engine_config", {})
        config_path = "//sys/rpc_proxies/@config/query_engine_config/allow_heavy_range_inference_in_joins"
        set(config_path, True)
        try:
            yield
        finally:
            set(config_path, False)

    @authors("dtorilov")
    def test_yt_27954_1(self, enable_heavy_range_inference_in_joins):
        sync_create_cells(1)
        self._create_table(
            "//tmp/l",
            [
                {"name": "pk", "type": "int64", "sort_order": "ascending"},
                {"name": "fk1", "type": "int64"},
            ],
            [
                {"pk": 1, "fk1": 10},
                {"pk": 2, "fk1": 20},
                {"pk": 3, "fk1": 30},
            ],
            "scan",
        )
        self._create_table(
            "//tmp/r",
            [
                {"name": "hash", "type": "uint64", "sort_order": "ascending",
                 "expression": "farm_hash(pk1, pk2)"},
                {"name": "pk1", "type": "int64", "sort_order": "ascending"},
                {"name": "pk2", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            [
                {"pk1": 10, "pk2": 1, "value": "a"},
                {"pk1": 10, "pk2": 2, "value": "b"},
                {"pk1": 10, "pk2": 3, "value": "c"},
                {"pk1": 20, "pk2": 1, "value": "d"},
                {"pk1": 20, "pk2": 3, "value": "e"},
                {"pk1": 30, "pk2": 2, "value": "f"},
            ],
            "scan",
        )
        query = (
            "l.pk, l.fk1, r.pk1, r.pk2, r.value "
            "from [//tmp/l] l join [//tmp/r] r "
            "on l.fk1 = r.pk1 and r.pk2 in (1, 2)"
            "limit 1024"
        )
        expected = [
            {"l.pk": 1, "l.fk1": 10, "r.pk1": 10, "r.pk2": 1, "r.value": "a"},
            {"l.pk": 1, "l.fk1": 10, "r.pk1": 10, "r.pk2": 2, "r.value": "b"},
            {"l.pk": 2, "l.fk1": 20, "r.pk1": 20, "r.pk2": 1, "r.value": "d"},
            {"l.pk": 3, "l.fk1": 30, "r.pk1": 30, "r.pk2": 2, "r.value": "f"},
        ]
        actual = select_rows(query, allow_join_without_index=False)
        assert expected == actual

    @authors("dtorilov")
    def test_yt_27954_2(self, enable_heavy_range_inference_in_joins):
        sync_create_cells(1)
        self._create_table(
            "//tmp/l",
            [
                {"name": "pk", "type": "int64", "sort_order": "ascending"},
                {"name": "fk1", "type": "int64"},
            ],
            [
                {"pk": 10, "fk1": 10},
                {"pk": 20, "fk1": 20},
                {"pk": 30, "fk1": 30},
            ],
            "scan",
        )
        self._create_table(
            "//tmp/r",
            [
                {"name": "hash", "type": "uint64", "sort_order": "ascending",
                 "expression": "farm_hash(pk1, pk2)"},
                {"name": "pk1", "type": "int64", "sort_order": "ascending"},
                {"name": "pk2", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            [
                {"pk1": 10, "pk2": 1, "value": "a"},
                {"pk1": 10, "pk2": 2, "value": "b"},
                {"pk1": 10, "pk2": 3, "value": "c"},
                {"pk1": 20, "pk2": 1, "value": "d"},
                {"pk1": 20, "pk2": 3, "value": "e"},
                {"pk1": 30, "pk2": 2, "value": "f"},
            ],
            "scan",
        )
        query = (
            "l.pk, l.fk1, r.pk1, r.pk2, r.value "
            "from [//tmp/l] l join [//tmp/r] r "
            "on l.pk = r.pk1 and r.pk2 in (1, 2)"
            "limit 1024"
        )
        expected = [
            {"l.pk": 10, "l.fk1": 10, "r.pk1": 10, "r.pk2": 1, "r.value": "a"},
            {"l.pk": 10, "l.fk1": 10, "r.pk1": 10, "r.pk2": 2, "r.value": "b"},
            {"l.pk": 20, "l.fk1": 20, "r.pk1": 20, "r.pk2": 1, "r.value": "d"},
            {"l.pk": 30, "l.fk1": 30, "r.pk1": 30, "r.pk2": 2, "r.value": "f"},
        ]
        actual = select_rows(query, allow_join_without_index=False)
        assert expected == actual

    @authors("dtorilov")
    def test_yt_27954_3(self, enable_heavy_range_inference_in_joins):
        sync_create_cells(1)
        self._create_table(
            "//tmp/l",
            [
                {"name": "pk", "type": "int64", "sort_order": "ascending"},
                {"name": "fk1", "type": "int64"},
            ],
            [
                {"pk": 10, "fk1": 10},
                {"pk": 20, "fk1": 20},
                {"pk": 30, "fk1": 30},
            ],
            "scan",
        )
        self._create_table(
            "//tmp/r",
            [
                {"name": "hash", "type": "uint64", "sort_order": "ascending",
                 "expression": "farm_hash(pk1, pk2)"},
                {"name": "pk1", "type": "int64", "sort_order": "ascending"},
                {"name": "pk2", "type": "int64", "sort_order": "ascending"},
                {"name": "pk3", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            [
                {"pk1": 10, "pk2": 1, "pk3": 1, "value": "a"},
                {"pk1": 10, "pk2": 2, "pk3": 2, "value": "b"},
                {"pk1": 10, "pk2": 3, "pk3": 3, "value": "c"},
                {"pk1": 20, "pk2": 1, "pk3": 1, "value": "d"},
                {"pk1": 20, "pk2": 3, "pk3": 3, "value": "e"},
                {"pk1": 30, "pk2": 2, "pk3": 2, "value": "f"},
            ],
            "scan",
        )
        query = (
            "l.pk, l.fk1, r.pk1, r.pk2, r.value "
            "from [//tmp/l] l join [//tmp/r] r "
            "on l.pk = r.pk1 and r.pk3 in (1, 2)"
            "limit 1024"
        )
        with raises_yt_error("Foreign table key is not used in the join clause"):
            select_rows(query, allow_join_without_index=False)

    @authors("dtorilov")
    def test_reverse_scan_for_order_by_1(self):
        num_tablets = 5
        rows_per_tablet = 4
        total_rows = num_tablets * rows_per_tablet

        sync_create_cells(1)

        set("//sys/rpc_proxies/@config/query_engine_config", {})
        set("//sys/rpc_proxies/@config/query_engine_config/allow_reverse_scan_for_order_by", True)

        path = "//tmp/t"
        schema = [
            make_sorted_column("key", "int64"),
            make_column("val", "int64"),
        ]
        create("table", path, attributes={"dynamic": True, "schema": schema})
        reshard_table(path, [[]] + [[i * rows_per_tablet] for i in range(1, num_tablets)])
        sync_mount_table(path)
        insert_rows(path, [{"key": i, "val": i} for i in range(total_rows)])

        path2 = "//tmp/t2"
        schema2 = [
            make_sorted_column("a", "int64"),
            make_sorted_column("b", "int64"),
            make_column("val", "int64"),
        ]
        create("table", path2, attributes={"dynamic": True, "schema": schema2})
        reshard_table(path2, [[]] + [[a, 0] for a in range(1, num_tablets)])
        sync_mount_table(path2)
        insert_rows(
            path2,
            [
                {"a": a, "b": b, "val": a * rows_per_tablet + b}
                for a in range(num_tablets)
                for b in range(rows_per_tablet)
            ]
        )

        def select_rows_returning_statistics(query):
            response_parameters = {}
            result = select_rows(query, response_parameters=response_parameters, enable_statistics=True)
            assert response_parameters['scan_order'].decode() == 'reversed'
            return result, response_parameters['inner_statistics'][0]['rows_read']

        result, rows_read = select_rows_returning_statistics(f"* from [{path}] order by key desc limit 4")
        assert result == [{"key": 19, "val": 19}, {"key": 18, "val": 18},
                          {"key": 17, "val": 17}, {"key": 16, "val": 16}]
        assert rows_read == rows_per_tablet

        result, rows_read = select_rows_returning_statistics(f"* from [{path}] order by key desc limit 5")
        assert result == [{"key": 19, "val": 19}, {"key": 18, "val": 18},
                          {"key": 17, "val": 17}, {"key": 16, "val": 16},
                          {"key": 15, "val": 15}]
        assert rows_read <= 3 * rows_per_tablet  # +1 tablet because of adaptive ordered schemaful reader

        result, rows_read = select_rows_returning_statistics(f"* from [{path}] where key >= 8 order by key desc limit 4")
        assert result == [{"key": 19, "val": 19}, {"key": 18, "val": 18},
                          {"key": 17, "val": 17}, {"key": 16, "val": 16}]
        assert rows_read == rows_per_tablet

        result, rows_read = select_rows_returning_statistics(f"* from [{path}] where key between 4 and 15 order by key desc limit 4")
        assert result == [{"key": 15, "val": 15}, {"key": 14, "val": 14},
                          {"key": 13, "val": 13}, {"key": 12, "val": 12}]
        assert rows_read == rows_per_tablet

        result, rows_read = select_rows_returning_statistics(f"* from [{path}] where key >= 4 and key < 12 order by key desc limit 4")
        assert result == [{"key": 11, "val": 11}, {"key": 10, "val": 10},
                          {"key": 9, "val": 9}, {"key": 8, "val": 8}]
        assert rows_read == rows_per_tablet

        result, rows_read = select_rows_returning_statistics(f"* from [{path}] where key < 12 order by key desc limit 4")
        assert result == [{"key": 11, "val": 11}, {"key": 10, "val": 10},
                          {"key": 9, "val": 9}, {"key": 8, "val": 8}]
        assert rows_read == rows_per_tablet

        result, rows_read = select_rows_returning_statistics(f"* from [{path2}] where a >= 2 order by a desc, b desc limit 4")
        assert result == [{"a": 4, "b": 3, "val": 19}, {"a": 4, "b": 2, "val": 18},
                          {"a": 4, "b": 1, "val": 17}, {"a": 4, "b": 0, "val": 16}]
        assert rows_read == rows_per_tablet

        result, rows_read = select_rows_returning_statistics(f"* from [{path2}] where a between 1 and 3 order by a desc, b desc limit 8")
        assert result == [{"a": 3, "b": 3, "val": 15}, {"a": 3, "b": 2, "val": 14},
                          {"a": 3, "b": 1, "val": 13}, {"a": 3, "b": 0, "val": 12},
                          {"a": 2, "b": 3, "val": 11}, {"a": 2, "b": 2, "val": 10},
                          {"a": 2, "b": 1, "val": 9}, {"a": 2, "b": 0, "val": 8}]
        assert rows_read <= 3 * rows_per_tablet  # +1 tablet because of adaptive ordered schemaful reader

        response = explain_query(f"* from [{path}] order by key desc limit 10")
        assert response["query"]["scan_order"] == "reversed"

        response = explain_query(f"* from [{path}] where key >= 8 order by key desc limit 10")
        assert response["query"]["scan_order"] == "reversed"

        response = explain_query(f"* from [{path2}] where a between 1 and 3 order by a desc, b desc limit 10")
        assert response["query"]["scan_order"] == "reversed"

        set("//sys/rpc_proxies/@config/query_engine_config/allow_reverse_scan_for_order_by", False)

    @authors("dtorilov")
    def test_reverse_scan_for_order_by_2(self):
        num_tablets = 5
        rows_per_tablet = 4
        total_rows = num_tablets * rows_per_tablet

        sync_create_cells(1)

        set("//sys/rpc_proxies/@config/query_engine_config", {})
        set("//sys/rpc_proxies/@config/query_engine_config/allow_reverse_scan_for_order_by", False)
        time.sleep(5)

        path = "//tmp/t"
        schema = [
            make_sorted_column("key", "int64"),
            make_column("val", "int64"),
        ]
        create("table", path, attributes={"dynamic": True, "schema": schema})
        reshard_table(path, [[]] + [[i * rows_per_tablet] for i in range(1, num_tablets)])
        sync_mount_table(path)
        insert_rows(path, [{"key": i, "val": i} for i in range(total_rows)])

        path2 = "//tmp/t2"
        schema2 = [
            make_sorted_column("a", "int64"),
            make_sorted_column("b", "int64"),
            make_column("val", "int64"),
        ]
        create("table", path2, attributes={"dynamic": True, "schema": schema2})
        reshard_table(path2, [[]] + [[a, 0] for a in range(1, num_tablets)])
        sync_mount_table(path2)
        insert_rows(
            path2,
            [
                {"a": a, "b": b, "val": a * rows_per_tablet + b}
                for a in range(num_tablets)
                for b in range(rows_per_tablet)
            ]
        )

        def select_rows_returning_statistics(query):
            response_parameters = {}
            result = select_rows(query, response_parameters=response_parameters, enable_statistics=True)
            assert response_parameters['scan_order'].decode() == 'unordered'
            return result, response_parameters['inner_statistics'][0]['rows_read']

        assert explain_query(f"* from [{path}] order by key desc limit 10")["query"]["scan_order"] == "unordered"

        result, rows_read = select_rows_returning_statistics(f"* from [{path}] order by key desc limit 4")
        assert result == [{"key": 19, "val": 19}, {"key": 18, "val": 18},
                          {"key": 17, "val": 17}, {"key": 16, "val": 16}]
        assert rows_read == total_rows

        result, rows_read = select_rows_returning_statistics(f"* from [{path}] where key >= 8 order by key desc limit 4")
        assert result == [{"key": 19, "val": 19}, {"key": 18, "val": 18},
                          {"key": 17, "val": 17}, {"key": 16, "val": 16}]
        assert rows_read == 3 * rows_per_tablet

        result, rows_read = select_rows_returning_statistics(f"* from [{path}] where key between 4 and 15 order by key desc limit 4")
        assert result == [{"key": 15, "val": 15}, {"key": 14, "val": 14},
                          {"key": 13, "val": 13}, {"key": 12, "val": 12}]
        assert rows_read == 3 * rows_per_tablet

        result, rows_read = select_rows_returning_statistics(f"* from [{path2}] where a between 1 and 3 order by a desc, b desc limit 8")
        assert result == [{"a": 3, "b": 3, "val": 15}, {"a": 3, "b": 2, "val": 14},
                          {"a": 3, "b": 1, "val": 13}, {"a": 3, "b": 0, "val": 12},
                          {"a": 2, "b": 3, "val": 11}, {"a": 2, "b": 2, "val": 10},
                          {"a": 2, "b": 1, "val": 9}, {"a": 2, "b": 0, "val": 8}]
        assert rows_read == 3 * rows_per_tablet

    @authors("dtorilov")
    def test_reverse_scan_for_order_by_3(self):
        num_tablets = 5
        rows_per_tablet = 4

        sync_create_cells(1)

        set("//sys/rpc_proxies/@config", {})
        set("//sys/rpc_proxies/@config/query_engine_config", {})
        set("//sys/rpc_proxies/@config/query_engine_config/allow_reverse_scan_for_order_by", True)

        path = "//tmp/t"
        schema = [
            make_sorted_column("k0", "int64"),
            make_sorted_column("k1", "int64"),
            make_column("payload", "int64"),
        ]
        create("table", path, attributes={"dynamic": True, "schema": schema})
        reshard_table(path, [[]] + [[i] for i in range(1, num_tablets)])
        sync_mount_table(path)
        insert_rows(
            path,
            [
                {"k0": k0, "k1": k1, "payload": 0}
                for k0 in range(num_tablets)
                for k1 in range(rows_per_tablet)
            ],
        )

        def select_rows_returning_statistics(query):
            response_parameters = {}
            result = select_rows(query, response_parameters=response_parameters, enable_statistics=True)
            assert response_parameters['scan_order'].decode() == 'reversed'
            return result, response_parameters['inner_statistics'][0]['rows_read']

        for k0_value in (4, 0):
            result, rows_read = select_rows_returning_statistics(
                f"* from [{path}] where k0 = {k0_value} order by k1 desc limit 3")
            assert result == [
                {"k0": k0_value, "k1": 3, "payload": 0},
                {"k0": k0_value, "k1": 2, "payload": 0},
                {"k0": k0_value, "k1": 1, "payload": 0},
            ]
            assert rows_read <= rows_per_tablet

        response = explain_query(f"* from [{path}] where k0 = 4 order by k1 desc limit 3")
        assert response["query"]["scan_order"] == "reversed"

        response = explain_query(f"* from [{path}] where k0 = 1 and k1 = 2 order by k1 desc limit 10")
        assert response["query"]["scan_order"] == "unordered"

        response = explain_query(f"* from [{path}] where k0 > 1 order by k1 desc limit 10")
        assert response["query"]["scan_order"] == "unordered"

        response = explain_query(f"* from [{path}] order by k0 desc, k1 desc limit 10")
        assert response["query"]["scan_order"] == "reversed"

        set("//sys/rpc_proxies/@config/query_engine_config/allow_reverse_scan_for_order_by", False)

    @authors("sabdenovch")
    def test_prefetch_join_table(self):
        set("//sys/rpc_proxies/@config", {
            "query_engine_config": {
                "prefetch_join_tables": True,
            },
        })

        sync_create_cells(2)

        table = "//tmp/t"
        create("table", table, attributes={"dynamic": True, "schema": [
            make_sorted_column("key", "int64"),
            make_column("value", "int64"),
            make_column("balue", "int64"),
        ]})
        reshard_table(table, [[], [50]])
        sync_mount_table(table)
        table_rows = [{"key": i, "value": i % 7, "balue": i} for i in range(100)]
        insert_rows(table, table_rows)

        dictionary = "//tmp/d"
        create("table", dictionary, attributes={"dynamic": True, "schema": [
            make_sorted_column("dkey1", "int64"),
            make_sorted_column("dkey2", "int64"),
            make_column("dvalue", "int64"),
        ]})
        sync_mount_table(dictionary)
        dictionary_rows = [{"dkey1": i, "dkey2": 0, "dvalue": i % 11} for i in range(100)]
        insert_rows(dictionary, dictionary_rows)

        def select_with_statistics(query):
            stats = {}
            return select_rows(query, response_parameters=stats, enable_statistics=True), stats

        result, stats = select_with_statistics(
            f"* from [{table}] left join [{dictionary}] ON (42, 0) = (dkey1, dkey2) limit 100000")
        assert "inner_statistics" not in stats["inner_statistics"][0]["inner_statistics"][0]
        assert result == [
            t | d for t, d in product(table_rows, dictionary_rows)
            if d["dkey1"] == 42 and d["dkey2"] == 0
        ]

        result, stats = select_with_statistics(
            f"* from [{table}] join [{dictionary}] ON (balue) = (dkey1) "
            "where balue in (3, 1, 4, 2) limit 100000")
        assert "inner_statistics" not in stats["inner_statistics"][0]["inner_statistics"][0]
        assert result == [
            t | d for t, d in product(table_rows, dictionary_rows)
            if d["dkey1"] in (1, 2, 3, 4) and t["balue"] == d["dkey1"]
        ]

        result, stats = select_with_statistics(
            f"* from [{table}] join [{dictionary}] ON (42, value) = (dkey1, dkey2) limit 100000")
        assert "inner_statistics" not in stats["inner_statistics"][0]["inner_statistics"][0]
        assert result == [
            t | d for t, d in product(table_rows, dictionary_rows)
            if d["dkey1"] == 42 and d["dkey2"] == t["value"]
        ]

        insert_rows("//tmp/d", [{"dkey1": 6006, "dkey2": i, "dvalue": 0} for i in range(50000)])
        insert_rows("//tmp/d", [{"dkey1": 6006, "dkey2": i, "dvalue": 0} for i in range(50000, 100005)])
        result, stats = select_with_statistics(
            f"* from [{table}] join [{dictionary}] ON (6006, value) = (dkey1, dkey2) limit 10000000")
        assert "inner_statistics" in stats["inner_statistics"][0]["inner_statistics"][0]

        sync_unmount_table(dictionary)
        reshard_table(dictionary, [[], [30, 0], [70, 0]])
        sync_mount_table(dictionary)
        result, stats = select_with_statistics(
            f"* from [{table}] join [{dictionary}] ON (key, value) = (dkey1, dkey2) where key in (0, 7, 14, 21) and value = 0 limit 100000")
        assert "inner_statistics" not in stats["inner_statistics"][0]["inner_statistics"][0]
        assert result == [
            t | d for t, d in product(table_rows, dictionary_rows)
            if t["key"] in (0, 7, 14, 21) and t["value"] == 0 and t["key"] == d["dkey1"]
        ]

    @authors("sabdenovch")
    def test_parallel_group_by(self):
        sync_create_cells(3)
        create_dynamic_table("//tmp/t", schema=[
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "int64"},
        ])
        reshard_table("//tmp/t", [[]] + [[i] for i in range(10, 100, 10)])
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": i % 7} for i in range(100)])

        query_prefix = """
            gk, uniq(value) AS u, sum(value) AS s, array_agg(value, false) as a
            FROM [//tmp/t] GROUP BY key % 5 AS gk
        """

        def run_queries():
            results = []
            for having_before, totals, having_after in (
                ("", "", ""),
                ("", "WITH TOTALS ", ""),
                ("HAVING s % 2 = 0 ", "", ""),
                ("HAVING sum(value % 3) > 4 ", "WITH TOTALS ", ""),
                ("", "WITH TOTALS ", "HAVING u % 3 = 0 "),
            ):
                for order_by in ("", "ORDER BY gk LIMIT 3", "ORDER BY s DESC, u DESC, gk DESC, gk ASC LIMIT 2"):
                    query = query_prefix + having_before + totals + having_after + order_by
                    statistics = {}
                    result = select_rows(
                        query,
                        response_parameters=statistics,
                        enable_statistics=True,
                        expression_builder_version=2)
                    for row in result:
                        # aggregation order is not deterministic
                        row["a"] = sorted(row["a"])
                        # YsonEntity is not hashable
                        row["gk"] = row["gk"] if not isinstance(row["gk"], yson.YsonEntity) else None
                    if not order_by:
                        result = {row["gk"] : (row["s"], row["u"], row["a"]) for row in result}
                    results.append((result, statistics["grouped_row_count"], query))
            return results

        baselines = run_queries()
        with self.RpcProxyDynamicConfig("/query_engine_config/enable_parallelize_unordered_group_by", True):
            sidelines = run_queries()
            for i in range(len(baselines)):
                assert baselines[i][0] == sidelines[i][0], "Mismatch in query: " + baselines[i][2]
                assert baselines[i][1] == sidelines[i][1], "Grouped row count differs for query: " + baselines[i][2]

            assert select_rows("* from [//tmp/t] where false group by key % 5 as gk") == []  # should not not hang

            # Correct handling of errors on various stages of execution
            with raises_yt_error("Division by zero"):
                select_rows("* from [//tmp/t] where 1 / (value - value) = 1 group by key % 5 as gk")
            with raises_yt_error("Division by zero"):
                select_rows("(1 / sum(0)) as s from [//tmp/t] group by key % 5 as gk")
            with raises_yt_error("Division by zero"):
                select_rows("sum(0) as s from [//tmp/t] group by key % 5 as gk having (1 / s) = 0")

    @authors("shamteev")
    def test_parallel_group_by_offset(self):
        sync_create_cells(3)
        create_dynamic_table("//tmp/t", schema=[
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "int64"},
        ])
        row_count = 1000
        reshard_table("//tmp/t", [[]] + [[i] for i in range(100, row_count, 100)])
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": i} for i in range(row_count)])

        queries = [
            "gk, sum(value) as s FROM [//tmp/t] "
            "GROUP BY key % 1000 AS gk ORDER BY gk DESC OFFSET {} LIMIT {}".format(offset, limit)
            for offset, limit in ((1, 1), (5, 1), (37, 1), (100, 1), (500, 1), (37, 10), (100, 50))
        ]

        def run_queries():
            return [select_rows(query, expression_builder_version=2) for query in queries]

        baselines = run_queries()
        with self.RpcProxyDynamicConfig("/query_engine_config/enable_parallelize_unordered_group_by", True):
            sidelines = run_queries()
            for baseline, sideline, query in zip(baselines, sidelines, queries):
                assert baseline == sideline, "OFFSET/LIMIT differs in parallel GROUP BY: " + query

    @authors("deep")
    def test_scan_order_with_prefetched_join(self):
        sync_create_cells(2)

        table = "//tmp/t"
        create("table", table, attributes={"dynamic": True, "schema": [
            make_sorted_column("key", "int64"),
            make_column("value", "int64"),
        ]})
        reshard_table(table, [[], [50]])
        sync_mount_table(table)
        insert_rows(table, [{"key": i, "value": i % 7} for i in range(100)])

        dictionary = "//tmp/d"
        create("table", dictionary, attributes={"dynamic": True, "schema": [
            make_sorted_column("dkey1", "int64"),
            make_sorted_column("dkey2", "int64"),
            make_column("dvalue", "int64"),
        ]})
        sync_mount_table(dictionary)
        insert_rows(dictionary, [{"dkey1": i, "dkey2": 0, "dvalue": i % 11} for i in range(100)])

        response_parameters = {}
        with self.RpcProxyDynamicConfig("/query_engine_config/prefetch_join_tables", True), \
                self.RpcProxyDynamicConfig("/query_engine_config/allow_reverse_scan_for_order_by", True):
            select_rows(
                f"* from [{table}] join [{dictionary}] ON (42, 0) = (dkey1, dkey2) order by key desc limit 10",
                response_parameters=response_parameters,
                enable_statistics=True,
                statistics_aggregation="depth_omit_node",
            )

        # Prefetched joins are not merged into the top-level statistics, so mixed is not reported.
        assert response_parameters["scan_order"].decode() == "reversed"
        assert [inner["scan_order"].decode() for inner in response_parameters["inner_statistics"]] == [
            "unordered",
            "ordered",
        ]


class TestSelectWithRowCache(test_lookup.TestLookupCache):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 4
    COUNTER_NAME = "select"

    def _read(self, table, keys, column_names=None, **kwargs):
        order = ",".join(str(i) for i in range(len(keys)))
        keys = str(list(keys))[1:-1]
        column_names = "*" if column_names is None else ", ".join(map(lambda x: f"`{x}`", column_names))
        return select_rows(
            f"""{column_names} from [{table}]
            where key in ({keys})
            order by transform(key, ({keys}), ({order})) limit 10000""",
            **kwargs)


class TestQuerySequoia(TestQuery):
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True
    NUM_SECONDARY_MASTER_CELLS = 2
    NUM_TEST_PARTITIONS = 4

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
