from yt_commands import (create, authors, write_table, insert_rows, get, sync_reshard_table, sync_mount_table,
                         read_table, get_singular_chunk_id, copy, raises_yt_error, alter_table, sync_unmount_table,
                         print_debug, select_rows, trim_rows, sync_flush_table, exists)

from yt_type_helpers import optional_type

from base import (ClickHouseTestBase, ClickHouseTestBaseWithSharedClique, Clique,
                  QueryFailedError, enable_sequoia, with_tablet_cell)

from helpers import get_disabled_cache_config

import yt.yson as yson

from yt.common import wait, update_inplace

from yt.test_helpers import assert_items_equal

import random
import builtins
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import pytest


class TestInputFetching(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 14

    @authors("ivanzhukov", "max42", "evgenstf")
    @pytest.mark.parametrize("where_prewhere", ["where", "prewhere"])
    def test_chunk_filter(self, where_prewhere):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "i", "type": "int64", "sort_order": "ascending"}]})
        for i in range(10):
            write_table(f"<append=%true>{self.tmp_path}/t", [{"i": i}])

        config_patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_min_max_filtering": False,
                    },
                }
            },
            "clickhouse": {
                "settings": {
                    "optimize_move_to_prewhere": False,
                }
            }
        }
        with Clique(1, config_patch=config_patch) as clique:
            clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t" {{}} i >= 3'.format(where_prewhere), exact=7
            )
            clique.make_query_and_validate_read_row_count(f'select * from "{self.tmp_path}/t" {{}} i < 2'.format(where_prewhere), exact=2)
            clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t" {{}} 5 <= i and i <= 8'.format(where_prewhere), exact=4
            )
            clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t" {{}} i in (-1, 2, 8, 8, 15)'.format(where_prewhere), exact=2
            )

    @authors("ivanzhukov", "max42")
    @pytest.mark.parametrize("enable_computed_column_deduction", [False, True])
    def test_computed_column_chunk_filter(self, enable_computed_column_deduction):
        # See also: computed_columns_ut.cpp.

        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "c", "type": "int64", "sort_order": "ascending", "expression": "i * 2"},
                    {"name": "i", "type": "int64", "sort_order": "ascending"},
                ]
            },
        )
        for i in range(5):
            write_table(f"<append=%true>{self.tmp_path}/t", [{"i": 2 * i}, {"i": 2 * i + 1}])

        with Clique(
                1,
                config_patch={
                    "yt": {"settings": {"enable_computed_column_deduction": enable_computed_column_deduction,
                                        "execution": {"enable_min_max_filtering": False}}},
                    "clickhouse": {"settings": {"optimize_move_to_prewhere": 0}},
                },
        ) as clique:
            def correct_row_count(row_count):
                return row_count if enable_computed_column_deduction else 10

            clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t" where i == 3', exact=correct_row_count(2)
            )
            clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t" where i == 6 or i == 7', exact=correct_row_count(2)
            )
            clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t" where i == 0 or i == 9', exact=correct_row_count(4)
            )
            clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t" where i in (-1, 2, 8, 8, 15)', exact=correct_row_count(4)
            )
            clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t" where i in tuple(-1, 2, 8, 8, 15)', exact=correct_row_count(4)
            )
            clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t" where i in (1)', exact=correct_row_count(2)
            )
            clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t" where i in tuple(1)', exact=correct_row_count(2)
            )

            # This case should not be optimized.
            clique.make_query_and_validate_read_row_count(f'select * from "{self.tmp_path}/t" where 5 <= i and i <= 8', exact=10)

    @with_tablet_cell
    @authors("ivanzhukov", "max42")
    def test_dynamic_table_farm_hash(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {
                        "name": "computed_key",
                        "type": "uint64",
                        "sort_order": "ascending",
                        "expression": "farm_hash(key)",
                    },
                    {"name": "key", "type": "string", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
                "dynamic": True,
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        tablet_count = 100
        sync_reshard_table(
            f"{self.tmp_path}/t", [[]] + [[yson.YsonUint64(i * 2 ** 64 // tablet_count)] for i in range(tablet_count)]
        )
        sync_mount_table(f"{self.tmp_path}/t")
        key_count = 5
        for i in range(key_count):
            insert_rows(f"{self.tmp_path}/t", [{"key": "k" + str(i), "value": "v" + str(i)}])

        with Clique(
                1,
                config_patch={
                    "yt": {
                        "settings": {
                            "enable_computed_column_deduction": True,
                            "execution": {
                                "enable_min_max_filtering": False
                            }
                        }
                    },
                    "clickhouse": {
                        "settings": {
                            "optimize_move_to_prewhere": False,
                        }
                    }
                },
        ) as clique:
            clique.make_query_and_validate_read_row_count(f"select * from `{self.tmp_path}/t`", exact=5)
            clique.make_query_and_validate_read_row_count(f"select * from `{self.tmp_path}/t` where key == 'k1' or key = 'k3'", exact=2)
            clique.make_query_and_validate_read_row_count(
                f"select * from (select * from `{self.tmp_path}/t` where key == 'k4')", exact=1
            )
            assert clique.make_query(f"select * from (select key, value from `{self.tmp_path}/t` where key in (select key from `{self.tmp_path}/t` where key = 'k1')) t") == [
                {"key": "k1", "value": "v1"}
            ]

    @with_tablet_cell
    @authors("ivanzhukov", "max42")
    def test_dynamic_table_farm_hash_two_components(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {
                        "name": "computed_key",
                        "type": "uint64",
                        "sort_order": "ascending",
                        "expression": "farm_hash(key, subkey)",
                    },
                    {"name": "key", "type": "string", "sort_order": "ascending"},
                    {"name": "subkey", "type": "string", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
                "dynamic": True,
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        tablet_count = 100
        sync_reshard_table(
            f"{self.tmp_path}/t", [[]] + [[yson.YsonUint64(i * 2 ** 64 // tablet_count)] for i in range(tablet_count)]
        )
        sync_mount_table(f"{self.tmp_path}/t")
        key_count = 5
        for i in range(key_count):
            insert_rows(f"{self.tmp_path}/t", [{"key": "k" + str(i), "subkey": "sk" + str(i), "value": "v" + str(i)}])

        config_patch = {
            "yt": {
                "settings": {
                    "enable_computed_column_deduction": True,
                    "execution": {
                        "enable_min_max_filtering": False
                    }
                }
            },
            "clickhouse": {
                "settings": {
                    "optimize_move_to_prewhere": False,
                }
            }
        }

        with Clique(1, config_patch=config_patch) as clique:
            assert len(clique.make_query_and_validate_read_row_count(f"select * from `{self.tmp_path}/t`", exact=5)) == 5
            assert (
                len(
                    clique.make_query_and_validate_read_row_count(
                        f"select * from `{self.tmp_path}/t` where "
                        # TODO (buyval01): CHYT-1254
                        # "(key, subkey) == ('k1', 'sk1') or (key, subkey) = ('k3', 'sk3')",
                        "(key, subkey) in (('k1', 'sk1')) or (key, subkey) in (('k3', 'sk3'))",
                        exact=2,
                    )
                )
                == 2
            )
            assert (
                len(
                    clique.make_query_and_validate_read_row_count(
                        # TODO (buyval01): CHYT-1254
                        # "select * from (select * from `//tmp/t` where (key, subkey) == ('k4', 'sk4'))", exact=1
                        f"select * from (select * from `{self.tmp_path}/t` where (key, subkey) in (('k4', 'sk4')))", exact=1
                    )
                )
                == 1
            )

    @authors("ivanzhukov", "dakovalkov")
    def test_common_schema_sorted(self):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "string", "sort_order": "ascending"},
                    {"name": "c", "type": "double"},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "c", "type": "double"},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t3",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "c", "type": "double"},
                ]
            },
        )

        write_table(f"{self.tmp_path}/t1", {"a": 42, "b": "x", "c": 3.14})
        write_table(f"{self.tmp_path}/t2", {"a": 18, "c": 2.71})
        write_table(f"{self.tmp_path}/t3", {"a": 18, "c": 2.71})

        with Clique(1, config_patch={"clickhouse": {"settings": {"optimize_move_to_prewhere": 0}},
                                     "yt": {"settings": {"execution": {"enable_min_max_filtering": False}}}}) as clique:
            # Column 'a' is sorted.
            clique.make_query_and_validate_read_row_count(
                f'select * from concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2") where a > 18', exact=1
            )
            # Column 'a' isn't sorted.
            clique.make_query_and_validate_read_row_count(
                f'select * from concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t3") where a > 18', exact=2
            )

    @authors("ivanzhukov", "dakovalkov", "buyval01")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("required", [False, True])
    def test_key_types(self, required):
        int_types = ["uint64", "uint32", "uint16", "uint8", "int64", "int32", "int16", "int8"]
        int_values = [i * 2 for i in range(3)]
        # TODO(dakovalkov): For some reason KeyCondition can not construct from Nullable(int8) now.
        # Delete this test till ClickHouse fix this.
        if not required:
            int_types.pop()

        float_types = ["float", "double"]
        float_values = [i * 2.0 for i in range(3)]

        string_types = ["string"]
        string_values = ["{abc=2}", "{zzz=3}"]

        day_scale = 1
        second_scale = 24 * 60 * 60
        microsecond_scale = second_scale * 10**6
        date_types = ["date", "date32", "datetime", "datetime64", "timestamp", "timestamp64"]
        date_scales = [day_scale, day_scale, second_scale, second_scale, microsecond_scale, microsecond_scale]
        date_values = [i * 10 for i in range(3)]

        # Note: Interval data type in CH is auxiliary and is not supported for data storage,
        # so this behavior is only appropriate for CHYT.
        interval_types = ["interval", "interval64"]
        interval_values = [i for i in range(3)]

        def create_type_table(type, values):
            path = f"{self.tmp_path}/t_{{}}".format(type)
            create(
                "table",
                path,
                attributes={
                    "schema": [
                        {
                            "name": "key",
                            "type": type,
                            "sort_order": "ascending",
                            "required": required,
                        },
                    ],
                }
            )
            for value in values:
                write_table("<append=%true>" + path, [{"key": value}])

        for type in int_types:
            create_type_table(type, int_values)

        for type in float_types:
            create_type_table(type, float_values)

        for type in string_types:
            create_type_table(type, string_values)

        for type, scale in zip(date_types, date_scales):
            create_type_table(type, [scale * value for value in date_values])

        for type in interval_types:
            create_type_table(type, interval_values)

        config_patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_min_max_filtering": False
                    }
                }
            },
            "clickhouse": {
                "settings": {
                    "optimize_move_to_prewhere": False,
                }
            }
        }
        with Clique(1, config_patch=config_patch) as clique:
            query1 = f'select * from "{self.tmp_path}/t_{{}}" where key = 2'
            query2 = f'select * from "{self.tmp_path}/t_{{}}" where 1 < key and key < 3'
            for type in (int_types + float_types):
                clique.make_query_and_validate_read_row_count(query1.format(type), exact=1)
                clique.make_query_and_validate_read_row_count(query2.format(type), exact=1)

            query = f'select * from "{self.tmp_path}/t_{{}}" where key = \'{{{{abc=2}}}}\''
            for type in string_types:
                clique.make_query_and_validate_read_row_count(query.format(type), exact=1)

            query = f'select * from "{self.tmp_path}/t_{{}}" where \'1970.01.10\' < key and key < \'1970.01.12\''
            for type in date_types:
                clique.make_query_and_validate_read_row_count(query.format(type), exact=1)

            query = f'select * from "{self.tmp_path}/t_{{}}" where INTERVAL 1 Microsecond < key and key < INTERVAL 3 Microsecond'
            for type in interval_types:
                clique.make_query_and_validate_read_row_count(query.format(type), exact=1)

    @authors("ivanzhukov", "max42")
    @pytest.mark.xfail(run="False", reason="Chunk slicing is temporarily not supported")
    def test_chunk_slicing(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "chunk_writer": {"block_size": 1024},
                "compression_codec": "none",
                # TODO(max42): investigate what happens when both columns are sorted.
                "schema": [{"name": "i", "type": "int64", "sort_order": "ascending"}, {"name": "s", "type": "string"}],
            },
        )

        write_table(f"{self.tmp_path}/t", [{"i": i, "s": str(i) * (10 * 1024)} for i in range(10)], verbose=False)
        chunk_id = get_singular_chunk_id(f"{self.tmp_path}/t")
        assert get("#" + chunk_id + "/@compressed_data_size") > 100 * 1024
        assert get("#" + chunk_id + "/@max_block_size") < 20 * 1024

        config_patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_min_max_filtering": False
                    }
                }
            },
            "clickhouse": {
                "settings": {
                    "optimize_move_to_prewhere": False
                }
            }
        }
        with Clique(1, config_patch=config_patch) as clique:
            # Due to inclusiveness issues each of the row counts should be correct with some error.
            clique.make_query_and_validate_read_row_count(f'select i from "{self.tmp_path}/t" where i >= 3', min=7, max=8)
            clique.make_query_and_validate_read_row_count(f'select i from "{self.tmp_path}/t" where i < 2', min=3, max=4)
            clique.make_query_and_validate_read_row_count(f'select i from "{self.tmp_path}/t" where 5 <= i and i <= 8', min=4, max=6)
            clique.make_query_and_validate_read_row_count(
                f'select i from "{self.tmp_path}/t" where i in (-1, 2, 8, 8, 15)', min=2, max=4
            )

        # Forcefully disable chunk slicing.
        config_patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_min_max_filtering": False
                    }
                },
                "subquery": {
                    "max_sliced_chunk_count": 0
                }
            },
            "clickhouse": {
                "settings": {
                    "optimize_move_to_prewhere": False
                }
            }
        }
        with Clique(1, config_patch=config_patch) as clique:
            # Due to inclusiveness issues each of the row counts should be correct with some error.
            clique.make_query_and_validate_read_row_count(f'select i from "{self.tmp_path}/t" where i >= 3', exact=10)
            clique.make_query_and_validate_read_row_count(f'select i from "{self.tmp_path}/t" where i < 2', exact=10)
            clique.make_query_and_validate_read_row_count(f'select i from "{self.tmp_path}/t" where 5 <= i and i <= 8', exact=10)
            clique.make_query_and_validate_read_row_count(f'select i from "{self.tmp_path}/t" where i in (-1, 2, 8, 8, 15)', exact=10)

    @authors("ivanzhukov", "max42", "gritukan")
    @pytest.mark.parametrize("use_block_sampling", [False, True])
    def test_sampling(self, use_block_sampling):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [{"name": "a", "type": "int64"}, {"name": "b", "type": "string"}],
                "chunk_writer": {"block_size": 1024},
            },
        )
        write_table(f"{self.tmp_path}/t", [{"a": i, "b": "A" * 1500} for i in range(1000)], verbose=False)
        with Clique(1, config_patch={"yt": {"settings": {"execution": {"enable_min_max_filtering": False}}}}) as clique:
            settings = {"chyt.use_block_sampling": int(use_block_sampling)}
            clique.make_query_and_validate_read_row_count(f'select a from "{self.tmp_path}/t" sample 0.1', min=60, max=170,
                                                          verbose=False, settings=settings)
            clique.make_query_and_validate_read_row_count(f'select a from "{self.tmp_path}/t" sample 100', min=60, max=170,
                                                          verbose=False, settings=settings)
            clique.make_query_and_validate_read_row_count(f'select a from "{self.tmp_path}/t" sample 2/20', min=60, max=170,
                                                          verbose=False, settings=settings)
            clique.make_query_and_validate_read_row_count(f'select a from "{self.tmp_path}/t" sample 0.1 offset 42', min=60, max=170,
                                                          verbose=False, settings=settings)
            clique.make_query_and_validate_read_row_count(f'select a from "{self.tmp_path}/t" sample 10000', exact=1000, verbose=False,
                                                          settings=settings)
            clique.make_query_and_validate_read_row_count(f'select a from "{self.tmp_path}/t" sample 10000', exact=1000, verbose=False,
                                                          settings=settings)
            clique.make_query_and_validate_read_row_count(f'select a from "{self.tmp_path}/t" sample 0', exact=0, verbose=False,
                                                          settings=settings)
            clique.make_query_and_validate_read_row_count(f'select a from "{self.tmp_path}/t" sample 0.000000000001', exact=0,
                                                          verbose=False, settings=settings)
            clique.make_query_and_validate_read_row_count(f'select a from "{self.tmp_path}/t" sample 1/100000000000', exact=0,
                                                          verbose=False, settings=settings)

    @authors("ivanzhukov", "max42")
    def disabled_test_min_data_weight_per_thread(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "string"}]})
        write_table(f"{self.tmp_path}/t", [{"a": "x" * 100} for _ in range(30)])

        def get_momentary_stats(instances):
            stats = []
            for instance in instances:
                wait(lambda: clique.get_orchid(instance, "/queries/users/root", verbose=False) is not None)
                query_registry = clique.get_orchid(instance, "/queries/users/root")
                stats.append(
                    (
                        (query_registry["historical_initial_query_count"]),
                        query_registry["historical_secondary_query_count"],
                    )
                )
            return stats

        def get_delta_stats(instances, initial_instance, query):
            old_stats = get_momentary_stats(instances)
            clique.make_direct_query(initial_instance, query, verbose=False)
            new_stats = get_momentary_stats(instances)
            return [(rhs[0] - lhs[0], rhs[1] - lhs[1]) for lhs, rhs in zip(old_stats, new_stats)]

        with Clique(3) as clique:
            instances = clique.get_active_instances()
            assert len(instances) == 3
            initial_instance = instances[random.randint(0, 2)]
            delta_stats = get_delta_stats(instances, initial_instance, f'select * from "{self.tmp_path}/t"')

            for delta_stat, instance in zip(delta_stats, instances):
                assert delta_stat[0] == (1 if instance == initial_instance else 0)
                assert delta_stat[1] == 1

        with Clique(3, config_patch={"yt": {"subquery": {"min_data_weight_per_thread": 5000}}}) as clique:
            instances = clique.get_active_instances()
            assert len(instances) == 3
            initial_instance = instances[random.randint(0, 2)]
            delta_stats = get_delta_stats(instances, initial_instance, f'select * from "{self.tmp_path}/t"')

            for delta_stat, instance in zip(delta_stats, instances):
                assert delta_stat[0] == (1 if instance == initial_instance else 0)
                assert delta_stat[1] == (1 if instance == initial_instance else 0)

    @authors("ivanzhukov", "max42")
    def test_duplicating_tables(self):
        create("map_node", f"{self.tmp_path}/d")
        create("table", f"{self.tmp_path}/d/t1", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/d/t1", [{"a": 1}])
        with Clique(1) as clique:
            assert clique.make_query(f"select * from concatYtTables(`{self.tmp_path}/d/t1`, `{self.tmp_path}/d/t1`)") == [{"a": 1}] * 2
        copy(f"{self.tmp_path}/d/t1", f"{self.tmp_path}/d/t2")
        with Clique(1) as clique:
            assert clique.make_query(f"select * from concatYtTables(`{self.tmp_path}/d/t1`, `{self.tmp_path}/d/t1`)") == [{"a": 1}] * 2
            assert clique.make_query(f"select * from concatYtTables(`{self.tmp_path}/d/t1`, `{self.tmp_path}/d/t1`, `{self.tmp_path}/d/t2`, "
                                     f"`{self.tmp_path}/d/t2`, `{self.tmp_path}/d/t2`)") == [{"a": 1}] * 5

    @with_tablet_cell
    @authors("ivanzhukov", "gudqeit")
    def test_reading_multiple_dynamic_tables(self):
        foo_data = [{"key": i, "value": "foo" + str(i)} for i in range(10)]

        for table_name in (f"{self.tmp_path}/dt_1", f"{self.tmp_path}/dt_2"):
            create(
                "table",
                table_name,
                attributes={
                    "dynamic": True,
                    "schema": [
                        {"name": "key", "type": "int64", "sort_order": "ascending"},
                        {"name": "value", "type": "string"},
                    ],
                    "enable_dynamic_store_read": True,
                    "dynamic_store_auto_flush_period": yson.YsonEntity(),
                },
            )
            sync_mount_table(table_name)
            insert_rows(table_name, foo_data)

        bar_data = [{"key": i, "value": "bar" + str(i)} for i in range(10)]
        sync_unmount_table(f"{self.tmp_path}/dt_2")
        sync_mount_table(f"{self.tmp_path}/dt_2")
        insert_rows(f"{self.tmp_path}/dt_2", bar_data)

        with Clique(1) as clique:
            query = f"select * from concatYtTables(`{self.tmp_path}/dt_1`)"
            assert_items_equal(clique.make_query(query), foo_data)

            query = f"select * from concatYtTables(`{self.tmp_path}/dt_1`, `{self.tmp_path}/dt_2`)"
            assert_items_equal(clique.make_query(query), foo_data + bar_data)

            query = f"select * from concatYtTables(`{self.tmp_path}/dt_1`, `{self.tmp_path}/dt_1`)"
            assert_items_equal(clique.make_query(query), foo_data * 2)

            query = f"select * from `{self.tmp_path}/dt_1` as a join `{self.tmp_path}/dt_2` as b using key where key = 0"
            assert_items_equal(clique.make_query(query), [{'key': 0, 'value': 'foo0', 'b.value': 'bar0'}])

    @with_tablet_cell
    @authors("ivanzhukov", "gudqeit")
    def test_reading_dynamic_and_static_tables(self):
        data = [{"key": 0, "value": "foo"}]

        create(
            "table",
            f"{self.tmp_path}/t_static",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
            },
        )
        write_table(f"{self.tmp_path}/t_static", data)

        create(
            "table",
            f"{self.tmp_path}/t_dynamic",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
                "dynamic": True,
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        sync_mount_table(f"{self.tmp_path}/t_dynamic")
        insert_rows(f"{self.tmp_path}/t_dynamic", data)

        with Clique(1) as clique:
            query = f"select * from concatYtTables(`{self.tmp_path}/t_dynamic`, `{self.tmp_path}/t_static`)"
            assert_items_equal(clique.make_query(query), data * 2)

            query = f"select * from `{self.tmp_path}/t_dynamic` as a join `{self.tmp_path}/t_static` as b using key"
            assert_items_equal(clique.make_query(query), [{'key': 0, 'value': 'foo', 'b.value': 'foo'}])

            query = f"select * from `{self.tmp_path}/t_static` as a join `{self.tmp_path}/t_dynamic` as b using key"
            assert_items_equal(clique.make_query(query), [{'key': 0, 'value': 'foo', 'b.value': 'foo'}])

    # CHYT-647
    @authors("ivanzhukov", "levysotsky")
    def test_renamed_columns_ascending(self):
        sort_order = "ascending"

        schema1 = [
            {"name": "a", "type": "int64", "sort_order": sort_order},
            {"name": "b", "type": "string"},
            {"name": "c", "type": "double"},
        ]
        schema2 = [
            {"name": "a", "type": "int64", "sort_order": sort_order},
            {"name": "c_new", "type": "double", "stable_name": "c"},
            {"name": "b_new", "type": "string", "stable_name": "b"},
        ]
        schema3 = [
            {"name": "a", "type": "int64", "sort_order": sort_order},
            {"name": "c_new", "type": "double", "stable_name": "c"},
            {"name": "d", "type_v3": optional_type("int64")},
            {"name": "b_newer", "type": "string", "stable_name": "b"},
        ]
        schema4 = [
            {"name": "a", "type": "int64", "sort_order": sort_order},
            {"name": "b", "type": "string"},
            {"name": "c", "type": "double"},
            {"name": "d", "type_v3": optional_type("int64")},
        ]

        table_path = f"{self.tmp_path}/t1"
        table_path_with_append = "<append=%true>" + table_path

        create(
            "table",
            table_path,
            attributes={
                "schema": schema1
            },
        )

        write_table(table_path, {"a": 42, "b": "x", "c": 3.14})

        with Clique(1, config_patch=get_disabled_cache_config()) as clique:
            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a > 41') == [
                {"a": 42, "b": "x", "c": 3.14},
            ]
            assert clique.make_query(f'select b from "{self.tmp_path}/t1" where a > 41') == [
                {"b": "x"},
            ]

            alter_table(table_path, schema=schema2)

            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a > 41') == [
                {"a": 42, "b_new": "x", "c_new": 3.14},
            ]
            assert clique.make_query(f'select b_new from "{self.tmp_path}/t1" where a > 41') == [
                {"b_new": "x"},
            ]

            write_table(table_path_with_append, {"a": 43, "b_new": "y", "c_new": 3.15})

            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a > 42') == [
                {"a": 43, "b_new": "y", "c_new": 3.15}
            ]
            assert clique.make_query(f'select b_new from "{self.tmp_path}/t1" where a > 42') == [
                {"b_new": "y"},
            ]

            alter_table(table_path, schema=schema3)

            # Column 'a' is sorted.
            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a > 42') == [
                {"a": 43, "b_newer": "y", "c_new": 3.15, "d": None}
            ]
            assert clique.make_query(f'select b_newer, d from "{self.tmp_path}/t1" where a > 42') == [
                {"b_newer": "y", "d": None},
            ]

            write_table(table_path_with_append, {"a": 44, "b_newer": "z", "c_new": 3.16, "d": 12})

            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a > 42 order by a') == [
                {"a": 43, "b_newer": "y", "c_new": 3.15, "d": None},
                {"a": 44, "b_newer": "z", "c_new": 3.16, "d": 12},
            ]
            assert clique.make_query(f'select b_newer, d from "{self.tmp_path}/t1" where a > 42 order by b_newer') == [
                {"b_newer": "y", "d": None},
                {"b_newer": "z", "d": 12},
            ]

            alter_table(table_path, schema=schema4)

            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a > 42 order by a') == [
                {"a": 43, "b": "y", "c": 3.15, "d": None},
                {"a": 44, "b": "z", "c": 3.16, "d": 12},
            ]
            assert clique.make_query(f'select b, d from "{self.tmp_path}/t1" where a > 42 order by b') == [
                {"b": "y", "d": None},
                {"b": "z", "d": 12},
            ]

    @authors("ivanzhukov", "levysotsky")
    def test_renamed_columns_descending(self):
        sort_order = "descending"

        schema1 = [
            {"name": "a", "type": "int64", "sort_order": sort_order},
            {"name": "b", "type": "string"},
            {"name": "c", "type": "double"},
        ]
        schema2 = [
            {"name": "a", "type": "int64", "sort_order": sort_order},
            {"name": "c_new", "type": "double", "stable_name": "c"},
            {"name": "b_new", "type": "string", "stable_name": "b"},
        ]
        schema3 = [
            {"name": "a", "type": "int64", "sort_order": sort_order},
            {"name": "c_new", "type": "double", "stable_name": "c"},
            {"name": "d", "type_v3": optional_type("int64")},
            {"name": "b_newer", "type": "string", "stable_name": "b"},
        ]
        schema4 = [
            {"name": "a", "type": "int64", "sort_order": sort_order},
            {"name": "b", "type": "string"},
            {"name": "c", "type": "double"},
            {"name": "d", "type_v3": optional_type("int64")},
        ]

        table_path = f"{self.tmp_path}/t1"
        table_path_with_append = "<append=%true>" + table_path

        create(
            "table",
            table_path,
            attributes={
                "schema": schema1
            },
        )

        write_table(table_path, {"a": 42, "b": "x", "c": 3.14})

        with Clique(1, config_patch=get_disabled_cache_config()) as clique:
            # Column 'a' is sorted.
            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a > 41') == [
                {"a": 42, "b": "x", "c": 3.14},
            ]
            assert clique.make_query(f'select b from "{self.tmp_path}/t1" where a > 41') == [
                {"b": "x"},
            ]

            alter_table(table_path, schema=schema2)

            # Column 'a' is sorted.
            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a > 41') == [
                {"a": 42, "b_new": "x", "c_new": 3.14},
            ]
            assert clique.make_query(f'select b_new from "{self.tmp_path}/t1" where a > 41') == [
                {"b_new": "x"},
            ]

            write_table(table_path_with_append, {"a": 41, "b_new": "y", "c_new": 3.15})

            # Column 'a' is sorted.
            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a < 42') == [
                {"a": 41, "b_new": "y", "c_new": 3.15}
            ]
            assert clique.make_query(f'select b_new from "{self.tmp_path}/t1" where a < 42') == [
                {"b_new": "y"},
            ]

            alter_table(table_path, schema=schema3)

            # Column 'a' is sorted.
            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a < 42') == [
                {"a": 41, "b_newer": "y", "c_new": 3.15, "d": None}
            ]
            assert clique.make_query(f'select b_newer, d from "{self.tmp_path}/t1" where a < 42') == [
                {"b_newer": "y", "d": None},
            ]

            write_table(table_path_with_append, {"a": 40, "b_newer": "z", "c_new": 3.16, "d": 12})

            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a < 42 order by a') == [
                {"a": 40, "b_newer": "z", "c_new": 3.16, "d": 12},
                {"a": 41, "b_newer": "y", "c_new": 3.15, "d": None},
            ]
            assert clique.make_query(f'select b_newer, d from "{self.tmp_path}/t1" where a < 42 order by b_newer') == [
                {"b_newer": "y", "d": None},
                {"b_newer": "z", "d": 12},
            ]

            alter_table(table_path, schema=schema4)

            assert clique.make_query(f'select * from "{self.tmp_path}/t1" where a < 42 order by a') == [
                {"a": 40, "b": "z", "c": 3.16, "d": 12},
                {"a": 41, "b": "y", "c": 3.15, "d": None},
            ]
            assert clique.make_query(f'select b, d from "{self.tmp_path}/t1" where a < 42 order by b') == [
                {"b": "y", "d": None},
                {"b": "z", "d": 12},
            ]

    @authors("ivanzhukov", "denvid")
    def test_chyt_banned(self):
        schema = [{"name": "a", "type": "int64"}]
        create(
            "table",
            f"{self.tmp_path}/table_banned",
            attributes={
                "chyt_banned": True,
                "schema": schema,
            },
        )
        create(
            "table",
            f"{self.tmp_path}/table_implicitly_not_banned",
            attributes={
                "schema": schema,
            },
        )
        create(
            "table",
            f"{self.tmp_path}/table_explicitly_not_banned",
            attributes={
                "chyt_banned": False,
                "schema": schema,
            },
        )
        data = [{"a": 1}]
        write_table(f"{self.tmp_path}/table_banned", data)
        write_table(f"{self.tmp_path}/table_implicitly_not_banned", data)
        write_table(f"{self.tmp_path}/table_explicitly_not_banned", data)

        with Clique(1) as clique:
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select * from "{self.tmp_path}/table_banned"')

            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'exists "{self.tmp_path}/table_banned"')

            assert clique.make_query(f'select * from "{self.tmp_path}/table_implicitly_not_banned"') == data
            assert clique.make_query(f'select * from "{self.tmp_path}/table_explicitly_not_banned"') == data
            assert clique.make_query(f'exists "{self.tmp_path}/table_surely_nonexisting"') == [{'result': 0}]

        with Clique(1, config_patch={"yt": {"check_chyt_banned": 0}}) as clique:
            assert clique.make_query(f'select * from "{self.tmp_path}/table_banned"') == data
            assert clique.make_query(f'exists "{self.tmp_path}/table_banned"') == [{'result': 1}]

    @authors("ivanzhukov", "denvid")
    def test_min_max_filtering(self):
        schema = [
            {"name": "a", "type": "int64"},
            {"name": "b", "type": "uint64"},
            {"name": "c", "type": "string"},
            {"name": "d", "type": "double"},
            {"name": "e", "type": "any"},
        ]
        table_path = f"{self.tmp_path}/t"
        create(
            "table",
            table_path,
            attributes={
                "schema": schema,
            },
        )

        write_table("<append=%true>" + table_path, [{"a": 5, "b": 8, "c": "polka", "d": 3.14, "e": "a"}])
        write_table("<append=%true>" + table_path, [{"a": -12, "b": 0, "c": "apple", "d": -1.414, "e": None}])
        write_table("<append=%true>" + table_path, [{"a": 65, "b": 74, "c": "ab" * 100, "d": None, "e": 2}])
        write_table("<append=%true>" + table_path, [{"a": 2, "b": 32, "c": "teapot", "d": None, "e": "c"}])
        write_table("<append=%true>" + table_path, [{"a": -33, "b": 91, "c": "ytsaurus", "d": 10.01, "e": []}])

        config_patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_min_max_filtering": True,
                    },
                }
            },
            "clickhouse": {
                "settings": {
                    # NB: prewhere filters rows before returning the block to CH,
                    # so "rows_read" is incorrect in this case.
                    "optimize_move_to_prewhere": False,
                }
            }
        }
        with Clique(1, config_patch=config_patch) as clique:
            assert clique.make_query_and_validate_read_row_count(f'select c from "{table_path}" where a > 2 or b == 0 order by c', exact=3) == \
                [{"c": "ab" * 100}, {"c": "apple"}, {"c": "polka"}]

            clique.make_query_and_validate_read_row_count(f'select d from "{table_path}" where c < \'axe\'', exact=2)

            clique.make_query_and_validate_read_row_count(f'select b from "{table_path}" where d is null', exact=2)
            clique.make_query_and_validate_read_row_count(f'select b from "{table_path}" where d is not null', exact=3)

            clique.make_query_and_validate_read_row_count(f'select b from "{table_path}" prewhere d is null', exact=2)

            # < and > conditions on 'any' columns should not prefilter any values.
            # But it may filter out chunks with only null values sometimes (depends on key condition details).
            clique.make_query_and_validate_read_row_count(f'select b from "{table_path}" where e < \'a\'', min=4, max=5)
            clique.make_query_and_validate_read_row_count(f'select b from "{table_path}" where e > \'a\'', min=4, max=5)
            # But isNull/isNotNull should work fine even with 'any' columns.
            clique.make_query_and_validate_read_row_count(f'select b from "{table_path}" where e is null', exact=1)
            clique.make_query_and_validate_read_row_count(f'select b from "{table_path}" where e is not null', exact=4)

    @authors("ivanzhukov", "buyval01")
    def test_predicate_pushdown_through_subquery(self):
        table_path = f"{self.tmp_path}/t"
        create("table", table_path, attributes={"schema": [{"name": "a", "type": "int64"}]})
        for chunk in [[0, 1, 2, 3, 4], [10, 11, 12, 13, 14], [16, 17, 18, 19, 20], [30, 31, 32, 33, 34]]:
            write_table("<append=%true>" + table_path, [{"a": v} for v in chunk])

        create("table", f"{self.tmp_path}/tt", attributes={"schema": [{"name": "a", "type": "int64"}, {"name": "b", "type": "int64"}]})
        write_table(f"<append=%true>{self.tmp_path}/tt", [{"a": 2, "b": 4}, {"a": 16, "b": 256}])
        write_table(f"<append=%true>{self.tmp_path}/tt", [{"a": 4, "b": 16}, {"a": 20, "b": 400}])

        config_patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_min_max_filtering": True,
                    },
                }
            }
        }
        with Clique(1, config_patch=config_patch) as clique:
            query = f"select aa as aaa, b from (select t1.a as aa, b from '{self.tmp_path}/t' t1 global join '{self.tmp_path}/tt' t2 on t1.a = t2.a) where aaa > 15"
            assert clique.make_query_and_validate_read_row_count(query, exact=18) == [
                {"aaa": 16, "b": 256},
                {"aaa": 20, "b": 400},
            ]

            for table_expression in [f"'{table_path}'", f"ytTables('{table_path}')"]:
                query = f'select a from (select * from {table_expression}) t where t.a > 19'
                result = clique.make_query_and_validate_read_row_count(query, exact=10)
                assert_items_equal([row["a"] for row in result], [20, 30, 31, 32, 33, 34])

    @authors("ivanzhukov", "buyval01")
    def test_explain_predicate_pushdown(self):
        table_path = f"{self.tmp_path}/t"
        create("table", table_path, attributes={"schema": [{"name": "a", "type": "int64"}]})
        for chunk in [[0, 1, 2, 3, 4], [10, 11, 12, 13, 14], [16, 17, 18, 19, 20], [30, 31, 32, 33, 34]]:
            write_table("<append=%true>" + table_path, [{"a": v} for v in chunk])

        config_patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_min_max_filtering": True,
                    },
                }
            }
        }
        with Clique(1, config_patch=config_patch) as clique:
            query = f'explain plan actions = 1 select a from (select * from \'{table_path}\') t where t.a > 19'
            assert any(expl["explain"].strip().startswith("Pushed filter:") for expl in clique.make_query(query))

    @authors("ivanzhukov", "buyval01")
    def test_timestamp_key_filtering(self):
        create(
            "table",
            f"{self.tmp_path}/t-ts",
            attributes={
                "schema": [{
                    "name": "ts",
                    "type": "timestamp",
                    "sort_order": "ascending",
                }]
            }
        )

        write_table(
            f"<append=%true>{self.tmp_path}/t-ts",
            [
                {"ts": int(datetime(2023, 1, 1).timestamp() * 10**6)},
                {"ts": int(datetime(2023, 5, 5).timestamp() * 10**6)},
                {"ts": int(datetime(2023, 10, 10).timestamp() * 10**6)},
            ]
        )
        write_table(
            f"<append=%true>{self.tmp_path}/t-ts",
            [
                {"ts": int(datetime(2023, 12, 12).timestamp() * 10**6)},
                {"ts": int(datetime(2024, 2, 2).timestamp() * 10**6)},
            ]
        )
        write_table(
            f"<append=%true>{self.tmp_path}/t-ts",
            [
                {"ts": int(datetime(2024, 5, 5).timestamp() * 10**6)},
                {"ts": int(datetime(2024, 10, 10).timestamp() * 10**6)}
            ]
        )

        config_patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_min_max_filtering": False,
                        "enable_read_range_inferring": False,
                    }
                }
            },
        }
        with Clique(1, config_patch=config_patch) as clique:
            query = f"select * from '{self.tmp_path}/t-ts' where ts > toDateTime('2024-01-01T00:00:00')"
            # the first chunk must be filtered and not read
            assert_items_equal(
                clique.make_query_and_validate_read_row_count(query, exact=4),
                [
                    {"ts": "2024-02-02 00:00:00.000000"},
                    {"ts": "2024-05-05 00:00:00.000000"},
                    {"ts": "2024-10-10 00:00:00.000000"},
                ])

    @with_tablet_cell
    @authors("ivanzhukov", "achulkov2")
    def test_queue_many_stores_yt_11825(self):
        create("table", f"{self.tmp_path}/t", attributes={"dynamic": True, "schema": [{"name": "a", "type": "int64"}], "enable_dynamic_store_read": True})
        sync_mount_table(f"{self.tmp_path}/t")

        chunk_count = 10

        for i in range(chunk_count):
            insert_rows(f"{self.tmp_path}/t", [{"a": i}])
            sync_flush_table(f"{self.tmp_path}/t")

        trimmed_chunk_count = 7

        # Now we trim some chunks.
        trim_rows(f"{self.tmp_path}/t", tablet_index=0, trimmed_row_count=trimmed_chunk_count)
        # Wait for chunks to be actually removed.
        # This check should work irrespective of enable_dynamic_store_read value.
        wait(lambda: len(get(f"{self.tmp_path}/t/@chunk_ids")) == chunk_count - trimmed_chunk_count)

        config_patch = {
            "yt": {
                "subquery": {
                    "max_chunks_per_fetch": 1,
                },
            },
        }

        with Clique(1, config_patch=config_patch) as clique:
            result = clique.make_query(f"select * from `{self.tmp_path}/t`")
            assert_items_equal(result, [{"a": i} for i in range(trimmed_chunk_count, chunk_count)])


class TestReadInOrder(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 6

    @staticmethod
    def make_query(clique, query, **kwargs):
        kwargs["full_response"] = True
        result = clique.make_query(query, **kwargs)
        return result.json()["data"], result.headers["X-ClickHouse-Query-Id"]

    @staticmethod
    def get_log_messages(log_table, *, query_id=None, query_ids=tuple(), type="QueryFinish", is_initial_query=1):
        if query_id is not None:
            assert not query_ids
            query_ids = (query_id,)
        assert query_ids

        query_id_filter = ", ".join(f"\"{query_id}\"" for query_id in query_ids)
        return select_rows(
            f"* from [{log_table}] where [initial_query_id] in ({query_id_filter}) and [type] = \"{type}\" and [is_initial_query] = {is_initial_query}",
            verbose=False)

    @staticmethod
    def wait_for_query_in_log(log_table, query_id=None, query_ids=tuple()):
        # Query log table is created on the first flush.
        wait(lambda: exists(log_table))
        wait(lambda: get(f"{log_table}/@tablet_state") == "mounted")
        wait(lambda: len(TestReadInOrder.get_log_messages(log_table, query_id=query_id, query_ids=query_ids)) == (1 if query_id is not None else len(query_ids)))

    @staticmethod
    def get_total_block_rows_read(log_table, query_id):
        secondary_queries = TestReadInOrder.get_log_messages(log_table, query_id=query_id, is_initial_query=0)

        block_rows = 0

        if secondary_queries:
            block_rows = sum([
                secondary_query["chyt_query_statistics"]["secondary_query_source"]["steps"]["0"]["block_rows"]["sum"]
                for secondary_query in secondary_queries
            ])
        else:
            initial_query = TestReadInOrder.get_log_messages(log_table, query_id=query_id, is_initial_query=1)
            block_rows = initial_query["chyt_query_statistics"]["secondary_query_source"]["steps"]["0"]["block_rows"]["sum"]

        print_debug(f"Block rows read by query {query_id}: {block_rows}")
        return block_rows

    @staticmethod
    def get_read_in_order_modes(log_table, query_ids):
        read_in_order_modes = {}
        for log_message in TestReadInOrder.get_log_messages(log_table, query_ids=query_ids):
            assert log_message["is_initial_query"] == 1
            assert log_message["type"] == "QueryFinish"
            read_in_order_modes[log_message["query_id"]] = log_message["chyt_query_runtime_variables"].get("read_in_order_mode", "none")
        return read_in_order_modes

    @authors("ivanzhukov", "achulkov2")
    @pytest.mark.skipif(True, reason="CHYT-1470")
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_optimize_read_in_order_optimizes(self, instance_count):
        schema = [
            {"name": "ts", "type": "int64", "sort_order": "ascending"},
            {"name": "log_level", "type": "string"},
            {"name": "message", "type": "string"},
        ]

        table_count = 3
        chunk_count = 10
        chunk_row_count = 20

        total_row_count = chunk_row_count * chunk_count * table_count
        small_query_size = 0.1 * total_row_count

        ts_column = []

        for table_index in range(table_count):
            table_name = f"{self.tmp_path}/table-{table_index}"
            create("table", table_name, attributes={"schema": schema, "chunk_writer": {"block_size": 16}})

            for chunk_index in range(chunk_count):
                write_table(f"<append=%true>{table_name}", [{
                    "ts": chunk_index * 256 + row_index,
                    "log_level": "info" if row_index % 2 else "debug",
                    "message": f"{row_index}, {chunk_index}, {table_index}"}
                    for row_index in range(chunk_row_count)])
                ts_column += [chunk_index * 256 + row_index for row_index in range(chunk_row_count)]

        with Clique(1, disable_logging=True, export_query_log=True, config_patch={
            "yt": {
                "settings": {
                    "execution": {
                        "enable_optimize_read_in_order": True,
                        "assume_no_null_keys": True,
                    },
                    "testing": {
                        # This is a workaround for simultaneous mounts when exporting query log in cliques with multiple instances.
                        "local_clique_size": instance_count,
                    },
                },
                "subquery": {
                    "min_data_weight_per_thread": 30,
                    "min_slice_data_weight": 1,
                },
            },
        }) as clique:
            log_table = clique.query_log_table_path

            result, query_id = self.make_query(
                clique,
                f'select message from concatYtTables("{self.tmp_path}/table-0","{self.tmp_path}/table-1","{self.tmp_path}/table-2") where log_level=\'info\' and ts>{7 * 256 + 2} order by ts limit 6',
                settings={"chyt.execution.input_streams_per_secondary_query": 4})
            assert builtins.set(r["message"] for r in result[:3]) == {f"3, 7, {table_index}" for table_index in range(table_count)}
            assert builtins.set(r["message"] for r in result[3:]) == {f"5, 7, {table_index}" for table_index in range(table_count)}

            self.wait_for_query_in_log(log_table, query_id)
            assert self.get_total_block_rows_read(log_table, query_id) < small_query_size

            result, query_id = self.make_query(
                clique,
                f'select message from concatYtTables("{self.tmp_path}/table-0", "{self.tmp_path}/table-1", "{self.tmp_path}/table-2") where log_level = \'info\' order by ts desc limit 6',
                settings={"chyt.execution.input_streams_per_secondary_query": 4})
            assert builtins.set(r["message"] for r in result[:3]) == {f"19, 9, {table_index}" for table_index in range(table_count)}
            assert builtins.set(r["message"] for r in result[3:]) == {f"17, 9, {table_index}" for table_index in range(table_count)}

            self.wait_for_query_in_log(log_table, query_id)
            assert self.get_total_block_rows_read(log_table, query_id) < small_query_size

            result, query_id = self.make_query(
                clique,
                f'select message from `{self.tmp_path}/table-1` where log_level = \'debug\' and ts < 1024 order by ts desc limit 5',
                settings={"chyt.execution.input_streams_per_secondary_query": 64})
            assert result == [{"message": f"{row_index}, 3, 1"} for row_index in range(18, 8, -2)]

            self.wait_for_query_in_log(log_table, query_id)
            assert self.get_total_block_rows_read(log_table, query_id) < small_query_size / 3

            result, query_id = self.make_query(
                clique,
                f'select message from concatYtTables("{self.tmp_path}/table-0", "{self.tmp_path}/table-1", "{self.tmp_path}/table-2") where message = \'13, 8, 1\' order by ts limit 1',
                settings={"chyt.execution.input_streams_per_secondary_query": 4})
            assert result == [{"message": "13, 8, 1"}]

            self.wait_for_query_in_log(log_table, query_id)
            # This query should read at least half of the input.
            assert self.get_total_block_rows_read(log_table, query_id) > 0.5 * total_row_count

            result, query_id = self.make_query(
                clique,
                f'select ts from concatYtTables("{self.tmp_path}/table-0", "{self.tmp_path}/table-1", "{self.tmp_path}/table-2") order by ts limit 10000',
                settings={"chyt.execution.input_streams_per_secondary_query": 8}, verbose=False)
            assert [r["ts"] for r in result] == sorted(ts_column)

            result, query_id = self.make_query(
                clique,
                f'select ts from concatYtTables("{self.tmp_path}/table-0", "{self.tmp_path}/table-1", "{self.tmp_path}/table-2") order by ts desc limit 10000',
                settings={"chyt.execution.input_streams_per_secondary_query": 8}, verbose=False)
            assert [r["ts"] for r in result] == sorted(ts_column, reverse=True)

    @authors("ivanzhukov", "ivanzhukov")
    def test_sort_description_gets_noticed_by_CH(self):
        sorted_table_path = f"{self.tmp_path}/t_sorted"
        unsorted_table_path = f"{self.tmp_path}/t_unsorted"
        create("table", sorted_table_path, attributes={"schema": [
            {"name": "a", "type": "int64", "sort_order": "ascending", "required": True}
        ]})
        create("table", unsorted_table_path, attributes={"schema": [{"name": "a", "type": "int64"}]})
        for path in [sorted_table_path, unsorted_table_path]:
            write_table(f'<append=%true>{path}', [{"a": 1}, {"a": 10}, {"a": 100}])

        with Clique(1, disable_logging=True, config_patch={
            "yt": {
                "settings": {
                    "execution": {
                        "enable_optimize_read_in_order": True,
                    },
                },
                "subquery": {
                    "min_data_weight_per_thread": 30,
                    "min_slice_data_weight": 1,
                },
            },
        }) as clique:
            query = 'SELECT a FROM \'{path}\' ORDER BY a LIMIT 1'
            query_sorted = query.format(path=sorted_table_path)
            query_unsorted = query.format(path=unsorted_table_path)

            output_sorted = clique.make_query(query_sorted, only_rows=False)
            output_unsorted = clique.make_query(query_unsorted, only_rows=False)
            assert output_sorted["statistics"]["rows_read"] < output_unsorted["statistics"]["rows_read"]

            explain = 'EXPLAIN PLAN actions=1, sorting=1, distributed=1'
            explain_sorted = f'{explain} {query_sorted}'
            explain_unsorted = f'{explain} {query_unsorted}'

            output_explain_sorted = [row["explain"] for row in clique.make_query(explain_sorted)]
            output_explain_unsorted = [row["explain"] for row in clique.make_query(explain_unsorted)]

            def does_merge_sorted_streams(output):
                return any(
                    "Merge sorted streams after aggregation stage for ORDER BY" in line
                    for line in output
                )

            assert not does_merge_sorted_streams(output_explain_unsorted)
            assert does_merge_sorted_streams(output_explain_sorted)

    def _register_query_check(self, expected_read_in_order_modes, clique, query, expected_read_in_order_mode, expected_result=None, query_settings=None):
        result, query_id = self.make_query(
            clique,
            query,
            settings=query_settings or {})
        if expected_result is not None:
            assert result == expected_result
        expected_read_in_order_modes[query_id] = (query, expected_read_in_order_mode)
        return result

    def _check_read_in_order_modes(self, log_table, expected_read_in_order_modes):
        self.wait_for_query_in_log(log_table, query_ids=tuple(expected_read_in_order_modes.keys()))
        read_in_order_modes = self.get_read_in_order_modes(log_table, query_ids=tuple(expected_read_in_order_modes.keys()))
        print_debug(expected_read_in_order_modes)
        print_debug(read_in_order_modes)
        for query_id, query_and_expected_result in expected_read_in_order_modes.items():
            assert read_in_order_modes[query_id] == query_and_expected_result[1], f"Mode differs from expected for query {query_and_expected_result[0]}"

    @with_tablet_cell
    @authors("ivanzhukov", "achulkov2")
    def test_optimize_read_in_order_nulls_and_nans(self):
        # TODO(ivanzhukov): (CHYT-1470) bring back after read-in-order for concatYtTables(...) is supported
        # table_count = 3
        table_count = 1

        def generate_test_params(key_column_type, required, add_nulls, add_nans):
            assert key_column_type in {"int", "float"}

            table_name_prefix = f"{self.tmp_path}/table-{key_column_type}-{required}-{add_nulls}-{add_nans}"

            schema = [
                {"name": "key", "type": "int64" if key_column_type == "int" else "float", "sort_order": "ascending", "required": required},
            ]

            data = [[5.7, 15.43], [20.07, 42.42]]
            if key_column_type == "int":
                data = [[int(str(k).replace(".", "")) for k in chunk_data] for chunk_data in data]
            if add_nulls:
                data[0] = [None] + data[0]
            if add_nans:
                assert key_column_type == "float"
                data[1] += [float("nan")]

            ordered_keys = sum(([x] * table_count for x in data[0] + data[1]), start=[])

            table_names = []
            for table_index in range(table_count):
                table_name = f"{table_name_prefix}-{table_index}"
                create("table", table_name, attributes={"schema": schema, "chunk_writer": {"block_size": 16}})
                table_names.append(table_name)

                for chunk_data in data:
                    write_table(f"<append=%true>{table_name}", [{"key": k} for k in chunk_data])

            concatenated_table_expression = ", ".join(f'"{name}"' for name in table_names)
            concatenated_table_expression = f"concatYtTables({concatenated_table_expression})"
            table_expression = f"'{table_names[0]}'" if table_count == 1 else concatenated_table_expression

            return {
                "table": table_expression,
                "ordered_table": [{"key": k if str(k) != "nan" else str(k)} for k in ordered_keys],
            }

        with Clique(1, disable_logging=True, export_query_log=True, config_patch={
            "yt": {
                "settings": {
                    "execution": {
                        "enable_optimize_read_in_order": True,
                    },
                },
                "subquery": {
                    "min_data_weight_per_thread": 30,
                    "min_slice_data_weight": 1,
                },
            },
        }) as clique:
            log_table = clique.query_log_table_path

            expected_read_in_order_modes = {}

            def register_query_check(query, read_in_order_mode, result, settings=None):
                settings = settings or {}
                settings.update({"chyt.execution.input_streams_per_secondary_query": 8})
                self._register_query_check(expected_read_in_order_modes, clique, query, expected_read_in_order_mode=read_in_order_mode, expected_result=result, query_settings=settings)

            # settings={"chyt.execution.assume_no_null_keys": 1}
            test_params = generate_test_params(key_column_type="int", required=True, add_nulls=False, add_nans=False)
            register_query_check(
                f'select * from {test_params["table"]} order by key limit 10000',
                read_in_order_mode="forward", result=test_params["ordered_table"])
            register_query_check(
                f'select * from {test_params["table"]} order by key nulls first limit 10000',
                read_in_order_mode="forward", result=test_params["ordered_table"])
            register_query_check(
                f'select * from {test_params["table"]} order by key desc limit 10000',
                read_in_order_mode="backward", result=test_params["ordered_table"][::-1])
            register_query_check(
                f'select * from {test_params["table"]} order by key desc nulls first limit 10000',
                read_in_order_mode="backward", result=test_params["ordered_table"][::-1])

            test_params = generate_test_params(key_column_type="int", required=False, add_nulls=False, add_nans=False)
            register_query_check(
                f'select * from {test_params["table"]} order by key limit 10000',
                read_in_order_mode="none", result=test_params["ordered_table"])
            register_query_check(
                f'select * from {test_params["table"]} order by key limit 10000',
                read_in_order_mode="forward", result=test_params["ordered_table"], settings={"chyt.execution.assume_no_null_keys": 1})
            # Default for desc is fine.
            register_query_check(
                f'select * from {test_params["table"]} order by key desc limit 10000',
                read_in_order_mode="backward", result=test_params["ordered_table"][::-1])
            register_query_check(
                f'select * from {test_params["table"]} order by key desc limit 10000',
                read_in_order_mode="backward", result=test_params["ordered_table"][::-1], settings={"chyt.execution.assume_no_null_keys": 1})

            test_params = generate_test_params(key_column_type="int", required=False, add_nulls=True, add_nans=False)
            register_query_check(
                f'select * from {test_params["table"]} order by key nulls first limit 10000',
                read_in_order_mode="forward", result=test_params["ordered_table"])
            # Default for desc is fine.
            register_query_check(
                f'select * from {test_params["table"]} order by key desc limit 10000',
                read_in_order_mode="backward", result=test_params["ordered_table"][::-1])

            test_params = generate_test_params(key_column_type="float", required=True, add_nulls=False, add_nans=False)
            # Default direction for ASC is fine.
            register_query_check(
                f'select * from {test_params["table"]} order by key limit 10000',
                read_in_order_mode="forward", result=test_params["ordered_table"])
            # Still fine.
            register_query_check(
                f'select * from {test_params["table"]} order by key limit 10000',
                read_in_order_mode="forward", result=test_params["ordered_table"], settings={"chyt.execution.assume_no_nan_keys": 1})
            # Default direction for DESC is not fine.
            register_query_check(
                f'select * from {test_params["table"]} order by key desc limit 10000',
                read_in_order_mode="none", result=test_params["ordered_table"][::-1])
            register_query_check(
                f'select * from {test_params["table"]} order by key desc limit 10000',
                read_in_order_mode="backward", result=test_params["ordered_table"][::-1], settings={"chyt.execution.assume_no_nan_keys": 1})
            register_query_check(
                f'select * from {test_params["table"]} order by key desc nulls first limit 10000',
                read_in_order_mode="backward", result=test_params["ordered_table"][::-1])

            test_params = generate_test_params(key_column_type="float", required=True, add_nulls=False, add_nans=True)
            # Default direction for ASC is fine.
            register_query_check(
                f'select * from {test_params["table"]} order by key limit 10000',
                read_in_order_mode="forward", result=test_params["ordered_table"])
            register_query_check(
                f'select * from {test_params["table"]} order by key desc nulls first limit 10000',
                read_in_order_mode="backward", result=test_params["ordered_table"][::-1])

            test_params = generate_test_params(key_column_type="float", required=False, add_nulls=False, add_nans=False)
            # No optimization if there could be both NULLs and NANs.
            register_query_check(
                f'select * from {test_params["table"]} order by key nulls last limit 10000',
                read_in_order_mode="none", result=test_params["ordered_table"])
            # No optimization if there could be both NULLs and NANs.
            register_query_check(
                f'select * from {test_params["table"]} order by key nulls first limit 10000',
                read_in_order_mode="none", result=test_params["ordered_table"])
            # No optimization if there could be both NULLs and NANs.
            register_query_check(
                f'select * from {test_params["table"]} order by key desc nulls last limit 10000',
                read_in_order_mode="none", result=test_params["ordered_table"][::-1])
            # No optimization if there could be both NULLs and NANs.
            register_query_check(
                f'select * from {test_params["table"]} order by key desc nulls first limit 10000',
                read_in_order_mode="none", result=test_params["ordered_table"][::-1])
            # Let's just check some of the combinations, I am tired of writing this test.
            register_query_check(
                f'select * from {test_params["table"]} order by key nulls first limit 10000',
                read_in_order_mode="forward", result=test_params["ordered_table"], settings={"chyt.execution.assume_no_nan_keys": 1})
            register_query_check(
                f'select * from {test_params["table"]} order by key desc nulls first limit 10000',
                read_in_order_mode="backward", result=test_params["ordered_table"][::-1], settings={"chyt.execution.assume_no_null_keys": 1})
            register_query_check(
                f'select * from {test_params["table"]} order by key limit 10000',
                read_in_order_mode="forward", result=test_params["ordered_table"], settings={"chyt.execution.assume_no_null_keys": 1, "chyt.execution.assume_no_nan_keys": 1})

            test_params = generate_test_params(key_column_type="float", required=False, add_nulls=True, add_nans=False)
            register_query_check(
                f'select * from {test_params["table"]} order by key nulls first limit 10000',
                read_in_order_mode="forward", result=test_params["ordered_table"], settings={"chyt.execution.assume_no_nan_keys": 1})

            test_params = generate_test_params(key_column_type="float", required=False, add_nulls=False, add_nans=True)
            register_query_check(
                f'select * from {test_params["table"]} order by key desc nulls first limit 10000',
                read_in_order_mode="backward", result=test_params["ordered_table"][::-1], settings={"chyt.execution.assume_no_null_keys": 1})

            test_params = generate_test_params(key_column_type="float", required=False, add_nulls=True, add_nans=True)
            # There is nothing we can actually do to make to optimize these queries.
            register_query_check(
                f'select * from {test_params["table"]} order by key nulls last limit 10000',
                # None values will be at the end instead of the beginning.
                read_in_order_mode="none", result=test_params["ordered_table"][table_count:] + test_params["ordered_table"][:table_count])

            self._check_read_in_order_modes(log_table, expected_read_in_order_modes)

    @with_tablet_cell
    @authors("ivanzhukov", "achulkov2")
    @pytest.mark.parametrize("instance_count", [1, 2])
    @pytest.mark.parametrize("second_sort_order", ["ascending", "descending"])
    def test_optimize_read_in_order_disabled(self, instance_count, second_sort_order):
        schema = [
            {"name": "ts", "type": "int64", "sort_order": "ascending"},
            {"name": "ts_2", "type": "int64", "sort_order": second_sort_order},
            {"name": "message", "type": "string"},
        ]

        chunk_count = 2
        chunk_row_count = 20

        table_name = f"{self.tmp_path}/table-0"
        create("table", table_name, attributes={"schema": schema, "chunk_writer": {"block_size": 16}})

        for chunk_index in range(chunk_count):
            write_table(f"<append=%true>{table_name}", [{
                "ts": chunk_index * 256 + row_index,
                "ts_2": chunk_index * 256 + row_index + 1543,
                "message": f"{row_index}, {chunk_index}, 0"}
                for row_index in range(chunk_row_count)])

        with Clique(1, disable_logging=True, export_query_log=True, config_patch={
            "yt": {
                "settings": {
                    "execution": {
                        "enable_optimize_read_in_order": True,
                        "assume_no_null_keys": True,
                    },
                    "testing": {
                        # This is a workaround for simultaneous mounts when exporting query log in cliques with multiple instances.
                        "local_clique_size": instance_count,
                    },
                },
                "subquery": {
                    "min_data_weight_per_thread": 30,
                    "min_slice_data_weight": 1,
                },
            },
        }) as clique:
            log_table = clique.query_log_table_path

            # Queries could have been a test parameter, but CHYT cliques take a while to start,
            # so we save execution time by performing the checks in one test invocation.
            # Also, query log takes a few seconds to write messages, so we run all checks in the end.
            expected_read_in_order_modes = {}

            def register_query_check(query, read_in_order_mode):
                settings = {"chyt.execution.input_streams_per_secondary_query": 8}
                self._register_query_check(expected_read_in_order_modes, clique, query, expected_read_in_order_mode=read_in_order_mode, query_settings=settings)

            register_query_check(f'select message from "{self.tmp_path}/table-0" order by ts limit 1', read_in_order_mode="forward")
            register_query_check(f'select message from "{self.tmp_path}/table-0" order by ts desc limit 1', read_in_order_mode="backward")
            # No LIMIT.
            register_query_check(f'select message from "{self.tmp_path}/table-0" order by ts desc', read_in_order_mode="none")
            # Incompatible read directions.
            register_query_check(f'select message from "{self.tmp_path}/table-0" order by ts desc, ts_2 limit 1', read_in_order_mode="none")
            # These are fine though.
            register_query_check(f'select message from "{self.tmp_path}/table-0" order by ts desc, ts_2 desc limit 1',
                                 read_in_order_mode="backward" if second_sort_order == "ascending" else "none")
            register_query_check(f'select message from "{self.tmp_path}/table-0" order by ts, ts_2 limit 1',
                                 read_in_order_mode="forward" if second_sort_order == "ascending" else "none")
            # No ORDER BY.
            register_query_check(f'select message from "{self.tmp_path}/table-0" limit 5', read_in_order_mode="none")
            # Complex expressions in ORDER BY.
            register_query_check(f'select message from "{self.tmp_path}/table-0" order by ts * 2 limit 1', read_in_order_mode="none")
            # It seems that CH flattens tuples in ORDER BY somewhere along the way, so this works.
            register_query_check(f'select message from "{self.tmp_path}/table-0" order by (ts, ts_2) desc limit 1',
                                 read_in_order_mode="backward" if second_sort_order == "ascending" else "none")
            # Positional arguments in ORDER BY are supported.
            register_query_check(f'select ts from "{self.tmp_path}/table-0" order by 1 limit 1', read_in_order_mode="forward")
            # Aliases also work.
            register_query_check(f'with ts as ts2 select message from "{self.tmp_path}/table-0" order by ts2 limit 1', read_in_order_mode="forward")
            # Ordering by non-key columns.
            register_query_check(f'select message from "{self.tmp_path}/table-0" order by 1 limit 1', read_in_order_mode="none")
            register_query_check(f'select message from "{self.tmp_path}/table-0" order by ts, ts_2, message limit 1', read_in_order_mode="none")

            self._check_read_in_order_modes(log_table, expected_read_in_order_modes)

    KEY_COLUMNS = ["k1", "k2", "k3"]

    @staticmethod
    def _create_table_for_read_in_order(table_path, chunk_count=20, chunk_row_count=10):
        # Key prefixes (k1) and (k1, k2) are heavily duplicated, so equal prefixes span chunk (and block) boundaries,
        # while the full key (k1, k2, k3) is unique. Column |value| is a unique row identifier.
        all_keys = [(k1, k2, k3) for k1 in range(10) for k2 in range(5) for k3 in "abcde"]
        keys = sorted(all_keys)
        values = list(range(len(keys)))
        rows = [
            {"k1": k1, "k2": k2, "k3": k3, "value": value, "payload": f"payload-{value}"}
            for (k1, k2, k3), value in zip(keys, values)
        ]

        create("table", table_path, attributes={
            "schema": [
                {"name": "k1", "type": "int64", "sort_order": "ascending", "required": True},
                {"name": "k2", "type": "int64", "sort_order": "ascending", "required": True},
                {"name": "k3", "type": "string", "sort_order": "ascending", "required": True},
                {"name": "value", "type": "int64", "required": True},
                {"name": "payload", "type": "string", "required": True},
            ],
            "chunk_writer": {"block_size": 16},
        })
        for chunk_index in range(chunk_count):
            write_table(f"<append=%true>{table_path}", rows[chunk_index * chunk_row_count:(chunk_index + 1) * chunk_row_count])

        return rows[:chunk_count * chunk_row_count]

    @staticmethod
    def _sort_rows(rows, order_by):
        # |order_by| is a list of (column, is_descending) pairs. Python's sort is stable, so sorting
        # by the least significant column first yields the lexicographical order.
        result = list(rows)
        for column, descending in reversed(order_by):
            result.sort(key=lambda row: row[column], reverse=descending)
        return result

    @staticmethod
    def _format_order_by(order_by):
        return ", ".join(f"{column} desc" if descending else column for column, descending in order_by)

    @staticmethod
    def _format_sort_description(sort_description):
        return ", ".join(f"{column} {'DESC' if descending else 'ASC'}" for column, descending in sort_description)

    @staticmethod
    def _get_coordinator_sort_description(order_by, selected_columns):
        # The coordinator keeps only the longest prefix of the ORDER BY columns that are present in the output.
        result = []
        for column, descending in order_by:
            if column not in selected_columns:
                break
            result.append((column, descending))
        return result

    @staticmethod
    def _get_step_sort_descriptions(explain_lines, step_name):
        # Extracts sort descriptions of all steps named |step_name| from the `EXPLAIN PLAN sorting = 1` output.
        # The sort description is None if the step doesn't have one.
        result = []
        for index, line in enumerate(explain_lines):
            if line.strip().split(" ")[0] != step_name:
                continue
            indent = len(line) - len(line.lstrip())
            sort_description = None
            for step_line in explain_lines[index + 1:]:
                if len(step_line) - len(step_line.lstrip()) != indent:
                    break
                if step_line.strip().startswith("Sorting: "):
                    sort_description = step_line.strip()[len("Sorting: "):]
                    break
            result.append(sort_description)
        return result

    @staticmethod
    def _check_ordered_result(result, rows, order_by, where=None, limit=None, offset=0):
        filtered_rows = [row for row in rows if where is None or where(row)]
        expected = TestReadInOrder._sort_rows(filtered_rows, order_by)[offset:]
        if limit is not None:
            expected = expected[:limit]

        # Rows with equal ORDER BY keys may legitimately come in any order (and may be cut by LIMIT arbitrarily),
        # so we compare the sequence of ORDER BY keys and check that each row is a real input row.
        def get_order_key(row):
            return tuple(row[column] for column, _ in order_by)

        assert [get_order_key(row) for row in result] == [get_order_key(row) for row in expected]

        rows_by_value = {row["value"]: row for row in filtered_rows}
        result_values = [row["value"] for row in result]
        assert len(builtins.set(result_values)) == len(result_values)
        for row in result:
            assert row["value"] in rows_by_value
            assert row == {column: rows_by_value[row["value"]][column] for column in row}

    @staticmethod
    def _get_read_in_order_config_patch(instance_count=1):
        return {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_optimize_read_in_order": True,
                    },
                    "testing": {
                        # This is a workaround for simultaneous mounts when exporting query log in cliques with multiple instances.
                        "local_clique_size": instance_count,
                    },
                },
                "subquery": {
                    "min_data_weight_per_thread": 30,
                    "min_slice_data_weight": 1,
                },
            },
        }

    @with_tablet_cell
    @authors("ivanzhukov", "ivanzhukov")
    @pytest.mark.timeout(300)
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_read_in_order_result_is_sorted(self, instance_count):
        table_path = f"{self.tmp_path}/t"
        rows = self._create_table_for_read_in_order(table_path)
        row_count = len(rows)

        with Clique(
            instance_count,
            disable_logging=True,
            export_query_log=True,
            config_patch={
                "clickhouse": {"settings": {"max_concurrent_queries_for_user": 20}},
                **self._get_read_in_order_config_patch(instance_count),
            },
        ) as clique:
            log_table = clique.query_log_table_path
            expected_read_in_order_modes = {}

            def _check_sort_description(query, explain, coordinator_sort_description, secondary_sort_description):
                explain_message = f"for query {query}:\n" + "\n".join(explain)

                def format_expected(sort_description):
                    return self._format_sort_description(sort_description) if sort_description else None

                coordinator_sort_descriptions = self._get_step_sort_descriptions(explain, "ReadFromYTCoordinator")
                assert coordinator_sort_descriptions == [format_expected(coordinator_sort_description)], \
                    f"Coordinator sort description {coordinator_sort_descriptions} differs from expected {explain_message}"

                secondary_sort_descriptions = self._get_step_sort_descriptions(explain, "ReadFromYTExecutor")
                assert secondary_sort_descriptions, f"No secondary query plans {explain_message}"
                assert all(
                    sort_description == format_expected(secondary_sort_description)
                    for sort_description in secondary_sort_descriptions
                ), f"Secondary sort description ({secondary_sort_descriptions}) differs from expected {explain_message}"

            def _run(query, read_in_order_mode, settings=None, coordinator_sort_description=None, secondary_sort_description=None):
                """Runs EXPLAIN and the query itself, returning everything needed for main-thread assertions.

                The returned dict is fed to |_check_sort_description| on the main thread; this function itself performs
                no assertions and mutates no shared state, so it is safe to call from a worker thread.
                """
                query_settings = {"chyt.execution.input_streams_per_secondary_query": 8}
                query_settings.update(settings or {})

                assert read_in_order_mode != "none" or not coordinator_sort_description
                assert read_in_order_mode == "forward" or not secondary_sort_description

                explain = [
                    row["explain"]
                    for row in clique.make_query(f"EXPLAIN PLAN sorting=1, distributed=1 {query}", settings=query_settings)
                ]

                result, query_id = self.make_query(clique, query, settings=query_settings)

                return {
                    "query": query,
                    "read_in_order_mode": read_in_order_mode,
                    "query_id": query_id,
                    "result": result,
                    "explain": explain,
                    "coordinator_sort_description": coordinator_sort_description,
                    "secondary_sort_description": secondary_sort_description,
                }

            def _build_and_run(order_by, read_in_order_mode, where_sql=None, where=None, limit=None, offset=0, settings=None, prewhere=False):
                query = f'select * from "{table_path}"'
                if where_sql is not None:
                    query += f' {"prewhere" if prewhere else "where"} {where_sql}'
                query += f" order by {self._format_order_by(order_by)}"
                if limit is not None:
                    query += f" limit {limit}"
                if offset:
                    query += f" offset {offset}"
                run = _run(
                    query, read_in_order_mode, settings,
                    coordinator_sort_description=order_by if read_in_order_mode != "none" else None,
                    secondary_sort_description=order_by if read_in_order_mode == "forward" else None)
                limit = limit if limit else settings["limit"]
                return {"run": run, "order_by": order_by, "where": where, "limit": limit, "offset": offset}

            with ThreadPoolExecutor(max_workers=8) as executor:
                def build_and_run(*args, **kwargs):
                    runs.append(executor.submit(_build_and_run, *args, **kwargs))

                def run(*args, **kwargs):
                    future = executor.submit(_run, *args, **kwargs)
                    runs.append(future)
                    return future

                runs = []
                expected_results = {}

                asc_cols = [(column, False) for column in self.KEY_COLUMNS]
                desc_cols = [(column, True) for column in self.KEY_COLUMNS]

                # Forward reads.
                for limit in [1, 5, 10, 11, 37, row_count - 1, row_count, row_count + 1, 10000]:
                    build_and_run(asc_cols[:1], "forward", limit=limit)
                build_and_run(asc_cols[:2], "forward", limit=23)
                build_and_run(asc_cols, "forward", limit=10000)
                build_and_run(asc_cols, "forward", limit=15, offset=42)
                build_and_run(asc_cols, "forward", limit=10000, offset=row_count - 3)
                build_and_run(asc_cols, "forward", where_sql="value % 3 = 0", where=lambda row: row["value"] % 3 == 0, limit=30)
                build_and_run(asc_cols[:2], "forward", where_sql="k1 between 3 and 6", where=lambda row: 3 <= row["k1"] <= 6, limit=50)
                build_and_run(asc_cols[:1], "forward", where_sql="k3 = 'c'", where=lambda row: row["k3"] == "c", limit=25, prewhere=True)
                build_and_run(asc_cols, "forward", where_sql="k2 = 4 and value > 50", where=lambda row: row["k2"] == 4 and row["value"] > 50, limit=10000)
                build_and_run(asc_cols, "forward", where_sql="value < 0", where=lambda row: row["value"] < 0, limit=10)
                # LIMIT set via settings instead of the query itself.
                build_and_run(asc_cols, "forward", settings={"limit": 17})
                build_and_run(asc_cols, "forward", limit=row_count - 5, settings={"chyt.execution.input_streams_per_secondary_query": 1})

                # Backward reads.
                for limit in [1, 10, 37, row_count, 10000]:
                    build_and_run(desc_cols[:1], "backward", limit=limit)
                build_and_run(desc_cols, "backward", limit=10000)
                build_and_run(desc_cols, "backward", limit=9, offset=100)
                build_and_run(desc_cols[:2], "backward", where_sql="value % 2 = 1", where=lambda row: row["value"] % 2 == 1, limit=40)

                # Mixed directions are not optimized, but still must be sorted.
                build_and_run([("k1", False), ("k2", True)], "none", limit=50)
                build_and_run([("k1", True), ("k2", False), ("k3", True)], "none", limit=10000)

                # Positional arguments.
                future = run(f'select k1, k2, k3, value from "{table_path}" order by 1, 2, 3 limit 31', "forward",
                             coordinator_sort_description=asc_cols, secondary_sort_description=asc_cols)
                expected_results[future] = [{column: row[column] for column in ["k1", "k2", "k3", "value"]} for row in rows[:31]]
                future = run(f'select k3, k2, k1, value from "{table_path}" order by k1, k2, k3 limit 31', "forward",
                             coordinator_sort_description=asc_cols, secondary_sort_description=asc_cols)
                expected_results[future] = [{column: row[column] for column in ["k3", "k2", "k1", "value"]} for row in rows[:31]]

                # Selecting only a part of the sorting key. The coordinator is able to merge streams only by the longest
                # prefix of the sorting key that is present in the output, but the result must be sorted by the whole key anyway.
                # Secondary nodes still read data sorted by the whole key.
                for columns in [["value"], ["k1", "value"], ["k1", "k2", "value"], ["k3", "k1", "value"], ["k1", "k3", "value"], ["k2", "k3", "value"]]:
                    for limit in [50, 10000]:
                        future = run(
                            f'select {", ".join(columns)} from "{table_path}" order by k1, k2, k3 limit {limit}', "forward",
                            coordinator_sort_description=self._get_coordinator_sort_description(asc_cols, columns),
                            secondary_sort_description=asc_cols)
                        expected_results[future] = [{column: row[column] for column in columns} for row in rows[:limit]]

                        future = run(
                            f'select {", ".join(columns)} from "{table_path}" order by k1 desc, k2 desc, k3 desc limit {limit}', "backward",
                            coordinator_sort_description=self._get_coordinator_sort_description(desc_cols, columns))
                        expected_results[future] = [{column: row[column] for column in columns} for row in rows[::-1][:limit]]

                future = run(f'select payload from "{table_path}" where value % 5 = 0 order by k1, k2, k3 limit 10000', "forward",
                             secondary_sort_description=asc_cols)
                expected_results[future] = [{"payload": row["payload"]} for row in rows if row["value"] % 5 == 0]

                # Aliases. Sort columns are matched against the output columns by name, so the coordinator
                # doesn't get a sort description for aliased columns. Secondary nodes are not affected by that.
                future = run(f'select k1 as x, k2 as y, value from "{table_path}" order by x, y, k3 limit 10000', "forward",
                             secondary_sort_description=asc_cols)
                expected_results[future] = [{"x": row["k1"], "y": row["k2"], "value": row["value"]} for row in rows]

                future = run(f'select k2 as k1, k1 as k2, k3, value from "{table_path}" order by k2, k1, k3 limit 10000', "none")
                expected_results[future] = [
                    {"k1": row["k1"], "k2": row["k2"], "k3": row["k3"], "value": row["value"]}
                    for row in sorted(rows, key=lambda x: (x["k2"], x["k1"], x["k3"]))
                ]
                # Here ORDER BY k2, k1 means ORDER BY k2, k2, which is not a prefix of the sorting key.
                future = run(f'select k2 as k1, k3, value from "{table_path}" order by k2, k1, k3 limit 10000', "none")
                expected_results[future] = "check_k1_k3_value"

                # With the distinct read optimization secondary nodes don't read rows in key order, so they don't get a sort description.
                distinct_settings = {"chyt.execution.enable_distinct_read_optimization": 1}
                for limit in [3, 100]:
                    future = run(f'select distinct k1 from "{table_path}" order by k1 limit {limit}', "forward", settings=distinct_settings,
                                 coordinator_sort_description=asc_cols[:1])
                    expected_results[future] = [{"k1": k1} for k1 in sorted(builtins.set(row["k1"] for row in rows))[:limit]]
                    future = run(f'select distinct k1 from "{table_path}" order by k1, k2, k3 limit {limit}', "forward", settings=distinct_settings,
                                 coordinator_sort_description=asc_cols[:1])
                    expected_results[future] = [{"k1": k1} for k1 in sorted(builtins.set(row["k1"] for row in rows))[:limit]]
                    future = run(f'select distinct k1 from "{table_path}" order by k1 desc limit {limit}', "backward", settings=distinct_settings,
                                 coordinator_sort_description=desc_cols[:1])
                    expected_results[future] = [{"k1": k1} for k1 in sorted(builtins.set(row["k1"] for row in rows), reverse=True)[:limit]]
                future = run(f'select distinct k3 from "{table_path}" where k1 = 3 order by k3 limit 100', "none", settings=distinct_settings)
                expected_results[future] = [{"k3": k3} for k3 in sorted(builtins.set(row["k3"] for row in rows if row["k1"] == 3))]

                # Randomized queries.
                rng = random.Random(1470 + instance_count)
                filters = [
                    (None, None),
                    ("value % 3 = 0", lambda row: row["value"] % 3 == 0),
                    ("value % 7 != 1", lambda row: row["value"] % 7 != 1),
                    ("k1 between 2 and 7", lambda row: 2 <= row["k1"] <= 7),
                    ("k1 = 5", lambda row: row["k1"] == 5),
                    ("k2 >= 3", lambda row: row["k2"] >= 3),
                    ("k3 in ('a', 'e')", lambda row: row["k3"] in ("a", "e")),
                    ("k1 > 4 and k3 != 'b'", lambda row: row["k1"] > 4 and row["k3"] != "b"),
                ]
                for _ in range(40):
                    prefix_length = rng.randint(1, len(self.KEY_COLUMNS))
                    descending = rng.choice([False, True])
                    order_by = [(column, descending) for column in self.KEY_COLUMNS[:prefix_length]]
                    where_sql, where = rng.choice(filters)
                    build_and_run(
                        order_by,
                        "backward" if descending else "forward",
                        where_sql=where_sql,
                        where=where,
                        limit=rng.choice([1, 2, 7, 10, 19, 50, 133, 10000]),
                        offset=rng.choice([0, 0, 0, 3, 25]),
                        settings={"chyt.execution.input_streams_per_secondary_query": rng.choice([1, 2, 3, 8, 64])},
                        prewhere=where_sql is not None and rng.choice([False, True]))

                # Collect all results on the main thread: register expected read-in-order modes and verify results.
                for future in runs:
                    outcome = future.result()
                    run = outcome["run"] if "run" in outcome else outcome
                    _check_sort_description(
                        run["query"], run["explain"],
                        run["coordinator_sort_description"], run["secondary_sort_description"])

                    if "run" in outcome:
                        self._check_ordered_result(
                            run["result"], rows,
                            outcome["order_by"], where=outcome["where"], limit=outcome["limit"], offset=outcome["offset"])
                    else:
                        result = outcome["result"]
                        expected = expected_results[future]
                        if expected == "check_k1_k3_value":
                            assert [(row["k1"], row["k3"]) for row in result] == sorted((row["k2"], row["k3"]) for row in rows)
                            assert sorted(row["value"] for row in result) == sorted(row["value"] for row in rows)
                        else:
                            assert result == expected

                    expected_read_in_order_modes[run["query_id"]] = (run["query"], run["read_in_order_mode"])

            self._check_read_in_order_modes(log_table, expected_read_in_order_modes)

    @with_tablet_cell
    @authors("ivanzhukov", "ivanzhukov")
    @pytest.mark.timeout(300)
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_read_in_order_distinct_truncates_pool_key(self, instance_count):
        # Look at this beautiful query:
        # ```
        # SELECT DISTINCT k1, value
        # FROM table -- ordered by (k1, k2, k3)
        # ORDER BY k1, k2, k3
        # SETTINGS chyt.execution.enable_optimize_read_in_order=1
        # ```
        # In this case the resulting set of (k1, value) should be ordered by (k1, k2, k3). But our query analyzer
        # will truncate key columns from (k1, k2, k3) to (k1) in |TQueryAnalyzer::OptimizeQueryProcessingStage|. Thus
        # the sorted chunk pool will slice and sort chunks only by (k1) and not by (k1, k2, k3). In the general case
        # the result of the query would be incorrect since chunks sorted by only (k1) could interleave by (k2, k3) and
        # a concatenation of secondary nodes' output on a coordinator would produce data in an incorrect order.
        # _However_, the sorted chunk pool guarantees that each stripe contains data slices in the order they follow
        # in the input (see the comment near |TSortedJobOptions::ValidateOrder| usage in |TSortedJobBuilder| and
        # |TSortedJobBuilder::SortPrimaryEndpoints|, which breaks ties between equal key bounds by the input order).
        # Our input slices are produced by |CombineVersionedChunkSlices| using the full key, so they do not overlap
        # by (k1, k2, k3) and are already ordered by it; the pool only keeps that order inside (k1) groups, which
        # in turn produces correct data for the whole query.
        # NB: Reduce operation relies on the same guarantee: the pool slices input by |reduce_by| columns only,
        # while rows inside a job are guaranteed to be sorted by a longer |sort_by| (see the reduce operation docs).
        # This test is more of a contract between the sorted chunk pool and us using it.
        table_path = f"{self.tmp_path}/dt"
        create("table", table_path, attributes={
            "schema": [
                {"name": "k1", "type": "int64", "sort_order": "ascending", "required": True},
                {"name": "k2", "type": "int64", "sort_order": "ascending", "required": True},
                {"name": "k3", "type": "string", "sort_order": "ascending", "required": True},
                {"name": "value", "type": "int64", "required": True},
                {"name": "payload", "type": "string", "required": True},
            ],
            "dynamic": True,
            "enable_dynamic_store_read": False,
            "dynamic_store_auto_flush_period": yson.YsonEntity(),
            "enable_compaction_and_partitioning": False,
            "chunk_writer": {"block_size": 16},
        })
        # Pivot keys are located both on k1 group boundaries and inside k1 groups.
        sync_reshard_table(table_path, [[], [2, 3, "c"], [5], [7, 1, "a"]])
        sync_mount_table(table_path)

        keys = sorted((k1, k2, k3) for k1 in range(10) for k2 in range(5) for k3 in "abcde")
        rows = [
            {"k1": k1, "k2": k2, "k3": k3, "value": value, "payload": f"payload-{value}"}
            for value, (k1, k2, k3) in enumerate(keys)
        ]
        row_count = len(rows)

        # Each batch covers a couple of k1 groups and takes every |batch_count|-th key of each group
        # with a shifting offset, so chunks of the same k1 group interleave by (k2, k3).
        batch_count = 3
        for k1_begin in range(0, 10, 2):
            for batch_index in reversed(range(batch_count)):
                batch = [
                    row for row in rows
                    if k1_begin <= row["k1"] < k1_begin + 2 and (
                        row["k2"] * 5 + "abcde".index(row["k3"])  # index within a group
                        + row["k1"]  # shifting within a group
                    ) % batch_count == batch_index  # to which batch a row is written: 2, 1, 0, 2, 1, 0, 2, 1, 0, ...
                ]
                insert_rows(table_path, batch)
                sync_flush_table(table_path)

        config_patch = self._get_read_in_order_config_patch(instance_count)
        config_patch["yt"]["settings"]["dynamic_table"] = {"enable_dynamic_store_read": 0}

        with Clique(instance_count, disable_logging=True, export_query_log=True, config_patch=config_patch) as clique:
            log_table = clique.query_log_table_path
            expected_read_in_order_modes = {}

            def make_query(query, read_in_order_mode, input_streams_per_secondary_query):
                return self._register_query_check(
                    expected_read_in_order_modes, clique, query,
                    expected_read_in_order_mode=read_in_order_mode,
                    query_settings={
                        "chyt.execution.enable_distinct_read_optimization": 0,
                        "chyt.execution.input_streams_per_secondary_query": input_streams_per_secondary_query,
                    })

            # Sanity check: without DISTINCT the pool uses the whole sorting key.
            for limit in [13, row_count]:
                result = make_query(f'select * from "{table_path}" order by k1, k2, k3 limit {limit}', "forward", 8)
                assert result == rows[:limit]

            # Column |value| is unique, so DISTINCT does not drop any rows and the result must be equal
            # to the prefix of the table in (k1, k2, k3) order.
            for columns in [["k1", "value"], ["k1", "k3", "value"], ["k1", "k2", "value"], ["k1", "value", "payload"]]:
                for input_streams_per_secondary_query in [1, 3, 8]:
                    for limit in [13, 100, row_count]:
                        result = make_query(
                            f'select distinct {", ".join(columns)} from "{table_path}" order by k1, k2, k3 limit {limit}',
                            "forward",
                            input_streams_per_secondary_query)
                        assert result == [{column: row[column] for column in columns} for row in rows[:limit]]

                        result = make_query(
                            f'select distinct {", ".join(columns)} from "{table_path}" order by k1 desc, k2 desc, k3 desc limit {limit}',
                            "backward",
                            input_streams_per_secondary_query)
                        assert result == [{column: row[column] for column in columns} for row in rows[::-1][:limit]]

            self._check_read_in_order_modes(log_table, expected_read_in_order_modes)

    @with_tablet_cell
    @authors("ivanzhukov")
    @pytest.mark.parametrize("instance_count, optimize_read_in_order", [(1, 1), (2, 0)])
    def test_read_in_order_with_fill(self, instance_count, optimize_read_in_order):
        table_path = f"{self.tmp_path}/t"
        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending", "required": True},
            {"name": "value", "type": "int64", "required": True},
        ]
        create("table", table_path, attributes={"schema": schema})
        for start in range(0, 100, 20):
            rows = [{"key": key, "value": key} for key in range(start + 1, start + 20, 2)]
            write_table(f"<append=%true>{table_path}", rows)

        # Filling each range independently loses real values when concatenating ordered
        # ranges and duplicates keys when merging results from multiple instances.
        config_patch = {"yt": {"subquery": {"min_data_weight_per_thread": 30, "min_slice_data_weight": 1}}}
        with Clique(instance_count, config_patch=config_patch, export_query_log=True) as clique:
            result, query_id = self.make_query(
                clique,
                f'select key, value from "{table_path}" order by key with fill from 0 to 100 limit 100',
                settings={
                    "chyt.execution.enable_optimize_read_in_order": optimize_read_in_order,
                    "chyt.execution.optimize_query_processing_stage": 1,
                    "chyt.execution.input_streams_per_secondary_query": 8,
                },
            )
            assert result == [{"key": key, "value": key if key % 2 else 0} for key in range(100)]

            initial_query, *secondary_queries = clique.wait_and_get_query_log_rows(query_id)
            expected_mode = "forward" if optimize_read_in_order else "none"
            assert initial_query["chyt_query_runtime_variables"]["read_in_order_mode"] == expected_mode
            assert len(secondary_queries) > 1

    @with_tablet_cell
    @authors("ivanzhukov", "ivanzhukov")
    def test_read_in_order_not_applicable_but_sorted(self):
        table_path = f"{self.tmp_path}/t"
        rows = self._create_table_for_read_in_order(table_path)
        copy(table_path, f"{self.tmp_path}/t_copy")

        asc_cols = [(column, False) for column in self.KEY_COLUMNS]

        with Clique(1, disable_logging=True, export_query_log=True, config_patch=self._get_read_in_order_config_patch()) as clique:
            log_table = clique.query_log_table_path
            expected_read_in_order_modes = {}

            def make_query(query, read_in_order_mode, settings=None):
                query_settings = {"chyt.execution.input_streams_per_secondary_query": 8}
                query_settings.update(settings or {})
                return self._register_query_check(
                    expected_read_in_order_modes, clique, query,
                    expected_read_in_order_mode=read_in_order_mode, query_settings=query_settings)

            # No LIMIT.
            result = make_query(f'select * from "{table_path}" order by k1, k2, k3', "none")
            assert result == rows

            # Data from several tables overlaps.
            for limit in [5, 10000]:
                result = make_query(f'select * from concatYtTables("{table_path}", "{self.tmp_path}/t_copy") order by k1, k2, k3 limit {limit}', "none")
                assert result == self._sort_rows(rows * 2, asc_cols)[:limit]

            # Non-trivial ranges.
            result = make_query(f'select * from "{table_path}[#17:#133]" order by k1, k2, k3 limit 10000', "none")
            assert result == rows[17:133]
            result = make_query(f'select * from "{table_path}[(3):(6)]" order by k1, k2, k3 limit 10000', "none")
            assert result == [row for row in rows if 3 <= row["k1"] < 6]
            result = make_query(f'select * from "{table_path}[#100:#110,#0:#10]" order by k1, k2, k3 limit 10000', "none")
            assert result == rows[0:10] + rows[100:110]

            # Input specs pulling is not compatible with read in order.
            result = make_query(
                f'select * from "{table_path}" order by k1, k2, k3 limit 50', "none",
                settings={"chyt.execution.enable_input_specs_pulling": 1})
            assert result == rows[:50]

            # Custom collation.
            result = make_query(f'select * from "{table_path}" order by k1, k2, k3 collate \'en\' limit 10000', "none")
            assert result == rows

            self._check_read_in_order_modes(log_table, expected_read_in_order_modes)

    @with_tablet_cell
    @authors("ivanzhukov", "ivanzhukov")
    @pytest.mark.parametrize("enable_dynamic_store_read", [False, True])
    def test_read_in_order_dynamic_table(self, enable_dynamic_store_read):
        table_path = f"{self.tmp_path}/dt"
        create("table", table_path, attributes={
            "schema": [
                {"name": "key", "type": "int64", "sort_order": "ascending", "required": True},
                {"name": "value", "type": "int64"},
            ],
            "dynamic": True,
            "enable_dynamic_store_read": enable_dynamic_store_read,
            "dynamic_store_auto_flush_period": yson.YsonEntity(),
            "chunk_writer": {"block_size": 16},
        })
        sync_reshard_table(table_path, [[], [100], [200]])
        sync_mount_table(table_path)

        # Each flush produces chunks with interleaving (overlapping) key ranges; later batches overwrite some keys.
        expected = {}
        batch_count = 5
        for batch_index in range(batch_count):
            batch = [{"key": key, "value": key} for key in range(batch_index, 300, 3 + batch_index)]
            insert_rows(table_path, batch)
            expected.update((row["key"], row["value"]) for row in batch)
            # With dynamic store read enabled, keep the last batch in dynamic stores.
            if not enable_dynamic_store_read or batch_index + 1 < batch_count:
                sync_flush_table(table_path)

        expected_rows = [{"key": key, "value": value} for key, value in sorted(expected.items())]

        config_patch = self._get_read_in_order_config_patch()
        config_patch["yt"]["settings"]["dynamic_table"] = {"enable_dynamic_store_read": (1 if enable_dynamic_store_read else 0)}

        with Clique(1, disable_logging=True, export_query_log=True, config_patch=config_patch) as clique:
            log_table = clique.query_log_table_path
            expected_read_in_order_modes = {}

            def make_query(query, read_in_order_mode):
                return self._register_query_check(
                    expected_read_in_order_modes, clique, query,
                    expected_read_in_order_mode=read_in_order_mode,
                    query_settings={"chyt.execution.input_streams_per_secondary_query": 8})

            # Read in order is not guaranteed for dynamic stores.
            asc_mode = "none" if enable_dynamic_store_read else "forward"
            desc_mode = "none" if enable_dynamic_store_read else "backward"
            for limit in [1, 10, 150, 10000]:
                result = make_query(f'select * from "{table_path}" order by key limit {limit}', asc_mode)
                assert result == expected_rows[:limit]
                result = make_query(f'select * from "{table_path}" order by key desc limit {limit}', desc_mode)
                assert result == expected_rows[::-1][:limit]
            result = make_query(f'select value from "{table_path}" where key % 2 = 0 order by key limit 10000', asc_mode)
            assert result == [{"value": row["value"]} for row in expected_rows if row["key"] % 2 == 0]

            self._check_read_in_order_modes(log_table, expected_read_in_order_modes)


class TestInferReadRange(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 2

    def _get_config_patch(self):
        return {
            "yt": {
                "query_settings": {
                    "execution": {
                        "enable_read_range_inferring": True,
                    },
                }
            }
        }

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("b_sort_order", ["ascending", "descending"])
    @pytest.mark.parametrize("a_sort_order", ["ascending", "descending"])
    def test_key_filtering_sort_orders(self, a_sort_order, b_sort_order):
        predicates = [
            ("a IN (1, 3) AND b IN (0, 5)", lambda a, b: a in (1, 3) and b in (0, 5)),
            ("a >= 1 AND a < 3", lambda a, b: 1 <= a < 3),
            ("(a = 1 AND b < 3) OR (a = 1 AND b > 1)", lambda a, b: a == 1),
            ("a > 1 OR (a = 1 AND b >= 2)", lambda a, b: a > 1 or (a == 1 and b >= 2)),
            ("(a, b) > (2, 2)", lambda a, b: (a, b) > (2, 2)),
            ("a = 2 AND b != 3", lambda a, b: a == 2 and b != 3),
            ("a = 2 AND b > 5", lambda a, b: False),
        ]
        with Clique(1) as clique:
            table = f"{self.tmp_path}/sort_order_{a_sort_order}_{b_sort_order}"
            schema = [
                {"name": "a", "type": "int64", "sort_order": a_sort_order},
                {"name": "b", "type": "int64", "sort_order": b_sort_order},
            ]
            create("table", table, attributes={"schema": schema})
            aa = list(range(4))[::1 if a_sort_order == "ascending" else -1]
            bb = list(range(6))[::1 if b_sort_order == "ascending" else -1]
            for a in aa:
                for start in range(0, len(bb), 2):
                    write_table(f"<append=%true>{table}",
                                [{"a": a, "b": b} for b in bb[start:start + 2]])

            for infer_ranges in [False, True]:
                settings = {
                    "chyt.execution.enable_read_range_inferring": int(infer_ranges),
                    "chyt.enable_key_condition_filtering": int(not infer_ranges),
                    "chyt.execution.enable_min_max_filtering": 0,
                    "optimize_move_to_prewhere": 0,
                }
                query = (f'SELECT a, b FROM "{table}" '
                         'WHERE a = 2 AND b >= 2 AND b < 4 ORDER BY a, b')
                result = clique.make_query_and_validate_read_row_count(
                    query, exact=2, settings=settings)
                assert result == [{"a": 2, "b": 2}, {"a": 2, "b": 3}]

                query = f'SELECT a, b FROM "{table}" WHERE a = 2 ORDER BY b'
                assert clique.make_query_and_validate_read_row_count(
                    query,
                    exact=6,
                    settings=settings,
                ) == [{"a": 2, "b": b} for b in range(6)]

                for predicate, matches in predicates:
                    query = f'SELECT a, b FROM "{table}" WHERE {predicate} ORDER BY a, b'
                    assert clique.make_query(query, settings=settings) == [
                        {"a": a, "b": b} for a in range(4) for b in range(6) if matches(a, b)]

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_simple_range(self):
        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]

        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})

        chunks_count = 2
        rows_per_chunk = 3
        for chunk_index in range(chunks_count):
            write_table(f"<append=%true>{self.tmp_path}/t", [{
                "key": chunk_index * rows_per_chunk + row_index,
                "value": f"{row_index}, {chunk_index}"}
                for row_index in range(rows_per_chunk)])

        with Clique(1, config_patch=self._get_config_patch(), export_query_log=True) as clique:
            query = f'select value from "{self.tmp_path}/t" where key > 1 and key < 4'
            res = clique.make_query_and_validate_prewhered_row_count(query, exact=2)
            assert_items_equal(res, [{"value": "2, 0"}, {"value": "0, 1"},])

            assert_items_equal(
                clique.make_query(f'select key from "{self.tmp_path}/t"'),
                [{"key": i} for i in range(chunks_count * rows_per_chunk)]
            )

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_supported_ranges(self):
        create(
            "table",
            f"{self.tmp_path}/t_ts64",
            attributes={
                "schema": [{"name": "ts", "type": "timestamp64", "sort_order": "ascending"}],
            }
        )

        create(
            "table",
            f"{self.tmp_path}/t_ts",
            attributes={
                "schema": [{"name": "ts", "type": "timestamp", "sort_order": "ascending"}],
            }
        )

        ts_pattern = '%Y-%m-%d %H:%M:%S'
        timestamps = [
            [
                "2025-01-01 12:21:00",
                "2025-02-02 12:22:00",
                "2025-03-03 12:23:00",
            ],
            [
                "2025-04-04 12:24:00",
                "2025-05-05 12:25:00",
                "2025-06-06 12:26:00",
            ],
            [
                "2025-07-07 12:27:00",
                "2025-08-08 12:28:00",
                "2025-09-09 12:29:00",
            ],
        ]

        for chunk_tss in timestamps:
            write_table(
                f"<append=%true>{self.tmp_path}/t_ts64",
                [{"ts": int(datetime.strptime(ts_str, ts_pattern).timestamp() * 10**6)} for ts_str in chunk_tss]
            )
            write_table(
                f"<append=%true>{self.tmp_path}/t_ts",
                [{"ts": int(datetime.strptime(ts_str, ts_pattern).timestamp() * 10**6)} for ts_str in chunk_tss]
            )

        create(
            "table",
            f"{self.tmp_path}/t_str",
            attributes={
                "schema": [{"name": "a", "type": "string", "sort_order": "ascending"}],
            }
        )
        write_table(f"<append=%true>{self.tmp_path}/t_str", [{"a": "aa"}, {"a": "ab"}])
        write_table(f"<append=%true>{self.tmp_path}/t_str", [{"a": "ba"}, {"a": "bb"}])

        with (
            Clique(1, config_patch=self._get_config_patch(), export_query_log=True) as clique,
            clique.batch_prewhered_row_count_checks() as query_with_row_count_check,
        ):
            def base_check(table, predicate, exact, expected=None):
                query = f"select * from '{table}' where {predicate}"
                rows = query_with_row_count_check(query, exact=exact)
                if expected is not None:
                    assert_items_equal(rows, expected)

            # Validation of the case of working with a timestamp type whose conversion differs between YT <-> CH.
            base_check(
                f"{self.tmp_path}/t_ts",
                "ts BETWEEN toDateTime('2025-07-07T00:00:00') AND toDateTime('2025-09-09T00:00:00')",
                2,
                expected=[{"ts": "2025-07-07 12:27:00.000000"}, {"ts": "2025-08-08 12:28:00.000000"}]
            )

            def check(predicate, exact, expected=None):
                base_check(f"{self.tmp_path}/t_ts64", predicate, exact, expected)

            check("ts < toDateTime('2025-02-01T00:00:00')", 1, expected=[{"ts": "2025-01-01 12:21:00.000000"}])
            check("ts >= toDateTime('2025-08-08T12:28:00')", 2, expected=[{"ts": "2025-08-08 12:28:00.000000"}, {"ts": "2025-09-09 12:29:00.000000"}])
            check("ts = toDateTime('2025-08-08T12:28:00')", 1)
            check(
                "ts < toDateTime('2025-04-04T00:00:00') AND not ts = toDateTime('2025-02-02T12:22:00')",
                2,
                expected=[{"ts": "2025-01-01 12:21:00.000000"}, {"ts": "2025-03-03 12:23:00.000000"}]
            )
            check("ts < toDateTime('2025-02-02T00:00:00') OR ts > toDateTime('2025-09-09T00:00:00')", 2)

            expected_result = [{"ts": "2025-07-07 12:27:00.000000"}, {"ts": "2025-08-08 12:28:00.000000"}]
            check("ts BETWEEN toDateTime('2025-07-07T00:00:00') AND toDateTime('2025-09-09T00:00:00')", 2, expected=expected_result)
            check("ts >= toDateTime('2025-07-07T00:00:00') AND ts <= toDateTime('2025-09-09T00:00:00')", 2, expected=expected_result)
            check("toDateTime('2025-07-07T00:00:00') <= ts  AND ts <= toDateTime('2025-09-09T00:00:00')", 2, expected=expected_result)

            for set_template in ["[{data}]", "({data})"]:
                set_data = "toDateTime('2025-05-05T12:25:00')"
                expected = [{"ts": "2025-05-05 12:25:00.000000"}]
                check(f"ts IN {set_template.format(data=set_data)}", 1, expected=expected)

                set_data = [
                    "toDateTime('2025-02-02T12:22:00')",
                    "toDateTime('2025-05-05T12:25:00')",
                    "toDateTime('2025-08-08T12:28:00')",
                ]
                expected = [
                    {"ts": "2025-02-02 12:22:00.000000"},
                    {"ts": "2025-05-05 12:25:00.000000"},
                    {"ts": "2025-08-08 12:28:00.000000"},
                ]
                check(f"ts IN {set_template.format(data=', '.join(set_data))}", 3, expected=expected)

                # Values are not sorted.
                set_data = [
                    "toDateTime('2025-05-05T12:25:00')",
                    "toDateTime('2025-02-02T12:22:00')",
                    "toDateTime('2025-08-08T12:28:00')",
                ]
                check(f"ts IN {set_template.format(data=', '.join(set_data))}", 3, expected=expected)

                base_check(f"{self.tmp_path}/t_str", f"a IN {set_template.format(data="\'ab\', \'bb\'")}", 2, [{"a": "ab"}, {"a": "bb"}])

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_clickhouse_bool(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={"schema": [
                {"name": "key", "type": "uint8", "sort_order": "ascending"},
            ]}
        )
        write_table(f"<append=%true>{self.tmp_path}/t", [
            {},
            {"key": 0},
            {"key": 1},
        ])

        with (
            Clique(1, config_patch=self._get_config_patch(), export_query_log=True) as clique,
            clique.batch_prewhered_row_count_checks() as query_with_row_count_check,
        ):
            def check(pred, exact, expected):
                query = f'select * from "{self.tmp_path}/t" where {pred}'
                res = query_with_row_count_check(query, exact=exact)
                assert_items_equal(res, expected)

            check('1', 3, [{"key": None}, {"key": 0}, {"key": 1},])
            check('0', 0, [])

            # CHYT converts [where key] -> [where key != 0] for proper processing by QL range inferrer.
            # This results in reading row with None.
            check('key', 2, [{"key": 1},])

            check('not key', 1, [{"key": 0},])
            check('not key and 1', 1, [{"key": 0},])
            check('not key and not 0', 1, [{"key": 0},])
            check('key IN (0, 1)', 2, [{"key": 0}, {"key": 1},])

            # Inferrer treats only columns as arguments to the IN operator.
            check('(key != 0) IN (0, 1)', 3, [{"key": 0}, {"key": 1},])

    # CHYT-1387
    @authors("ivanzhukov", "buyval01")
    def test_sorted_pool(self):
        create("table", f"{self.tmp_path}/t", attributes={
            "schema": [{"name": "id", "type": "int64", "required": True, "sort_order": "ascending"}]
        })

        value_cnt = 8
        data = []
        for i in range(4):
            data += [{"id": i} for _ in range(value_cnt)]
        # It is necessary to have approximately one block for each group of values.
        write_table(f"{self.tmp_path}/t", data, table_writer={"block_size": 8 * value_cnt},)

        config_patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_read_range_inferring": True,
                    },
                },
                "subquery": {
                    # The default minimum limit is too high for this test.
                    # It is necessary to save the value that will be calculated when constructing JobSizeConstraints.
                    "min_slice_data_weight": 1,
                },
            }
        }
        with Clique(1, config_patch=config_patch) as clique:
            # To have explicit key bounds on the input block, need to request a range within the chunk: [1, 2] in [0, 3].
            res = clique.make_query(f"select id, count(*) as cnt from `{self.tmp_path}/t` where id between 1 and 2 group by id")
            assert_items_equal(res, [{"id": 1, "cnt": value_cnt}, {"id": 2, "cnt": value_cnt}])

    @authors("ivanzhukov", "a-dyu")
    def test_optional_list_sort_key(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "key", "type_v3": "int64", "sort_order": "ascending"},
                    {"name": "arr", "type_v3": optional_type({"type_name": "list", "item": "string"}),
                     "sort_order": "ascending"},
                    {
                        "name": "tuple_key",
                        "type_v3": {
                            "type_name": "tuple",
                            "elements": [{"type": "string"}, {"type": "int64"}],
                        },
                        "sort_order": "ascending",
                    },
                    {"name": "value", "type_v3": "string"},
                ],
            },
        )

        write_table(f"<append=%true>{self.tmp_path}/t", [
            {"key": 1, "arr": ["a", "b"], "tuple_key": ["a", 1], "value": "v1"},
            {"key": 1, "arr": ["c"], "tuple_key": ["b", 2], "value": "v2"},
            {"key": 2, "arr": None, "tuple_key": ["c", 3], "value": "v3"},
        ])
        write_table(f"<append=%true>{self.tmp_path}/t", [
            {"key": 3, "arr": [], "tuple_key": ["d", 4], "value": "v4"},
            {"key": 3, "arr": ["x", "y", "z"], "tuple_key": ["e", 5], "value": "v5"},
            {"key": 4, "arr": ["d"], "tuple_key": ["f", 6], "value": "v6"},
        ])

        with Clique(1, config_patch=self._get_config_patch()) as clique:
            res = clique.make_query(f"select value from \"{self.tmp_path}/t\" where key = 3 order by value")
            assert res == [{"value": "v4"}, {"value": "v5"}]

            res = clique.make_query(f"select value from \"{self.tmp_path}/t\" where key >= 2 order by value")
            assert res == [{"value": "v3"}, {"value": "v4"}, {"value": "v5"}, {"value": "v6"}]

            res = clique.make_query(f"select value from \"{self.tmp_path}/t\" where key = 1 order by value")
            assert res == [{"value": "v1"}, {"value": "v2"}]

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_low_cardinality_key(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "key", "type": "string", "sort_order": "ascending"},
                    {"name": "value", "type": "int64"},
                ]
            }
        )
        write_table(f"<append=%true>{self.tmp_path}/t", [{"key": "aa", "value": 1}, {"key": "ab", "value": 2}])
        write_table(f"<append=%true>{self.tmp_path}/t", [{"key": "ba", "value": 3}, {"key": "bb", "value": 4}])

        config = {
            "yt": {"query_settings": {"composite": {"low_cardinality_mode": "all"}}}
        }
        update_inplace(config, self._get_config_patch())
        with (
            Clique(1, config_patch=config, export_query_log=True) as clique,
            clique.batch_prewhered_row_count_checks() as query_with_row_count_check,
        ):
            res = query_with_row_count_check(
                f'select value from "{self.tmp_path}/t" where key = \'aa\'', exact=1
            )
            assert res == [{"value": 1}]

            res = query_with_row_count_check(
                f'select value from "{self.tmp_path}/t" where key >= \'ba\'', exact=2
            )
            assert_items_equal(res, [{"value": 3}, {"value": 4}])

            res = query_with_row_count_check(
                f'select value from "{self.tmp_path}/t" where key IN (\'aa\', \'bb\')', exact=2
            )
            assert_items_equal(res, [{"value": 1}, {"value": 4}])


class TestInputFetchingYPath(ClickHouseTestBaseWithSharedClique):
    NUM_TEST_PARTITIONS = 2

    def _create_table(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "ki", "type": "int64", "sort_order": "ascending"},
                    {"name": "ks", "type": "string", "sort_order": "ascending"},
                    {"name": "v", "type": "string"},
                ]
            },
        )
        rows = []
        for ki in range(9):
            for ks in ("abc", "def", "ghi"):
                rows.append({"ki": ki, "ks": ks, "v": str(ki) + ks})
            if ki % 3 == 2:
                write_table(f"<append=%true>{self.tmp_path}/t", rows)
                rows = []

    @authors("ivanzhukov", "max42", "dakovalkov")
    @pytest.mark.timeout(250)
    def test_ypath_simple(self, clique):
        self._create_table()

        # Simple form.
        def check_simple(lower_limit, upper_limit):
            if upper_limit is not None:
                range_spec = "{}:{}".format(lower_limit, upper_limit)
            else:
                range_spec = lower_limit
            table_path = f"{self.tmp_path}/t[{{}}]".format(range_spec)
            expected_rows = read_table(table_path)
            actual_rows = clique.make_query("select * from `{}` order by (ki, ks)".format(table_path))
            assert actual_rows == expected_rows

        for lower_limit in ("", "#3", "#12", "()", "(0)", '(0, "def")', "(1)", '(1, "def")'):
            check_simple(lower_limit, None)
            for upper_limit in ("", "#24", "#15", "()", "(2)", '(2, "ghi")', "(1)", '(1, "ghi")'):
                check_simple(lower_limit, upper_limit)
                check_simple(upper_limit, lower_limit)

    @authors("buyval01")
    def test_ypath_unsigned_bounds_for_signed_key(self, clique):
        self._create_table()

        table_path = f"<ranges=[{{lower_limit={{key=[3u]}};upper_limit={{key=[4u]}}}}]>{self.tmp_path}/t"
        rows = clique.make_query(f"select * from concatYtTables('{table_path}') order by (ki, ks)")
        assert rows == [{"ki": 3, "ks": ks, "v": f"3{ks}"} for ks in ("abc", "def", "ghi")]

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("dynamic_ranges", [False, True], ids=["explicit", "dynamic"])
    def test_ypath_group_by_unordered_ranges(self, clique, dynamic_ranges):
        self._create_table()

        if dynamic_ranges:
            source = f"""
                ytTables(view(
                    select concat(
                        '{self.tmp_path}/t[',
                        arrayStringConcat(
                            arrayMap(
                                key -> concat('(', toString(key), ')'),
                                arrayReverseSort(groupUniqArray(ki))
                            ),
                            ','
                        ),
                        ']'
                    )
                    from `{self.tmp_path}/t`
                    where ki in (1, 6)
                ))
            """
        else:
            source = f"`{self.tmp_path}/t[(6),(1)]`"

        assert_items_equal(
            clique.make_query(f"select ki, count() as count from {source} group by ki"),
            [{"ki": 1, "count": 3}, {"ki": 6, "count": 3}],
        )

    @authors("ivanzhukov", "max42", "dakovalkov")
    @pytest.mark.timeout(500)
    def test_ypath_complex(self, clique):
        self._create_table()

        yson_max = yson.to_yson_type(None, attributes={"type": "max"})
        yson_min = yson.to_yson_type(None, attributes={"type": "min"})
        yson_null = yson.to_yson_type(None)

        # Complex form.
        def check_complex(lower_limit, upper_limit):
            if upper_limit is None:
                range_spec = {"exact": lower_limit}
            else:
                range_spec = {"lower": lower_limit, "upper": upper_limit}
            table_path = f"<ranges=[{{}}]>{self.tmp_path}/t".format(yson.dumps(range_spec, yson_format="text").decode())
            expected_rows = read_table(table_path)
            actual_rows = clique.make_query("select * from `{}` order by (ki, ks)".format(table_path))
            assert actual_rows == expected_rows, table_path

        futures = []
        with ThreadPoolExecutor(max_workers=4) as executor:
            for lower_limit in (
                    {},
                    {"row_index": 3},
                    {"row_index": 12},
                    {"key": []},
                    {"key": [0]},
                    {"key": [0, "def"]},
                    {"key": [1]},
                    {"key": [1, "def"]},
                    {"key": [0, yson_max]},
                    {"key": [0, yson_min]},
                    {"key": [0, yson_null]},
                    {"key": [1, yson_max]},
                    {"key": [1, yson_min]},
                    {"key": [1, yson_null]},
            ):
                # Empty exact range is invalid.
                if lower_limit != {}:
                    futures.append(executor.submit(check_complex, lower_limit, None))
                for upper_limit in (
                        {},
                        {"row_index": 24},
                        {"row_index": 15},
                        {"key": []},
                        {"key": [2]},
                        {"key": [2, "ghi"]},
                        {"key": [1]},
                        {"key": [1, "ghi"]},
                        {"key": [2, yson_max]},
                        {"key": [2, yson_min]},
                        {"key": [2, yson_null]},
                        {"key": [1, yson_max]},
                        {"key": [1, yson_min]},
                        {"key": [1, yson_null]},
                ):
                    futures.append(executor.submit(check_complex, lower_limit, upper_limit))
                    futures.append(executor.submit(check_complex, upper_limit, lower_limit))

            for future in futures:
                future.result()


class TestInputFetchingSharedClique(ClickHouseTestBaseWithSharedClique):
    NUM_TEST_PARTITIONS = 2

    @authors("ivanzhukov", "max42")
    def test_chyt_143(self, clique):
        # Issues with chunk name table ids, read schema ids and unversioned value row indices.
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={"schema": [{"name": "a", "type": "int64"}, {"name": "b", "type": "string"}]},
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={"schema": [{"name": "b", "type": "string"}, {"name": "a", "type": "int64"}]},
        )
        write_table(f"{self.tmp_path}/t1", [{"a": 42, "b": "asd"}])
        write_table(f"{self.tmp_path}/t2", [{"b": "qwe", "a": 27}])
        result = clique.make_query(f"select * from concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t2')")
        assert len(result) == 2
        assert len(result[0]) == 2

    @authors("ivanzhukov", "max42")
    def test_duplicating_table_functions(self, clique):
        # CHYT-194.
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 42}])
        result = clique.make_query(
            f"select * from concatYtTables('{self.tmp_path}/t') union all select * from concatYtTables('{self.tmp_path}/t')"
        )
        assert result == [{"a": 42}, {"a": 42}]

    @authors("ivanzhukov", "dakovalkov")
    def test_long_chunk_key(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t0",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64", "sort_order": "ascending"},
                ],
            },
        )

        write_table(f"{self.tmp_path}/t0", [{"a": 1, "b": 1}, {"a": 2, "b": 2}])
        write_table(f"<append=%true>{self.tmp_path}/t0", [{"a": 3, "b": 3}])

        alter_table(
            f"{self.tmp_path}/t0",
            schema=[
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64", "sort_order": None},
            ],
        )

        query = f'select a from "{self.tmp_path}/t0" order by a'
        assert clique.make_query(query) == [{"a": 1}, {"a": 2}, {"a": 3}]

        query = f'select a from "{self.tmp_path}/t0" where a = 1 order by a'
        assert clique.make_query(query) == [{"a": 1}]

    @authors("ivanzhukov", "levysotsky")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_renamed_columns_several_tables(self, sort_order, clique):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": sort_order},
                    {"name": "b", "type": "string", "sort_order": sort_order},
                    {"name": "c_new", "stable_name": "c", "type": "double"},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": sort_order},
                    {"name": "c_new", "stable_name": "c", "type": "double"},
                ]
            },
        )

        write_table(f"{self.tmp_path}/t1", {"a": 42, "b": "x", "c_new": 3.14})
        write_table(f"{self.tmp_path}/t2", {"a": 18, "c_new": 2.71})

        assert clique.make_query(f'select * from concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2") where a > 18') == [
            {"a": 42, "b": "x", "c_new": 3.14},
        ]

    @authors("ivanzhukov", "levysotsky")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_different_stable_names(self, sort_order, clique):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": sort_order},
                    {"name": "b", "type": "string", "sort_order": sort_order},
                    {"name": "c_new", "stable_name": "c", "type": "double"},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": sort_order},
                    {"name": "c_new", "stable_name": "c_other", "type": "double"},
                ]
            },
        )

        write_table(f"{self.tmp_path}/t1", {"a": 42, "b": "x", "c_new": 3.14})
        write_table(f"{self.tmp_path}/t2", {"a": 18, "c_new": 2.71})

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'select * from concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2") where a > 18')

    @authors("ivanzhukov", "levysotsky")
    def test_different_names_same_stable_names(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "b_1", "stable_name": "b", "type": "int64"},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "b_2", "stable_name": "b", "type": "int64"},
                ]
            },
        )

        write_table(f"{self.tmp_path}/t1", {"a": 42, "b_1": 12})
        write_table(f"{self.tmp_path}/t2", {"a": 18, "b_2": 78})

        assert clique.make_query(f'select * from concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2") order by a') == [
            {"a": 18, "b_1": None, "b_2": 78},
            {"a": 42, "b_1": 12, "b_2": None},
        ]

    @authors("ivanzhukov", "buyval01")
    def test_min_max_filtering_optional_tagged_string(self, clique):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [
            {"name": "key", "type": "int64"},
            {"name": "value", "type_v3": optional_type({
                "type_name": "tagged",
                "tag": "AggregateFunction(uniq, Nullable(String))",
                "item": "string",
            })},
        ]})
        write_table(f"{self.tmp_path}/t", [{"key": 1, "value": "foo"}])
        write_table(f"<append=%true>{self.tmp_path}/t", [{"key": 2, "value": None}])
        write_table(f"<append=%true>{self.tmp_path}/t", [{"key": 3, "value": "bar"}])

        assert clique.make_query(
            f'select key, value from "{self.tmp_path}/t" order by key'
        ) == [{"key": 1, "value": "foo"}, {"key": 2, "value": None}, {"key": 3, "value": "bar"}]
        assert clique.make_query_and_validate_read_row_count(
            f'select key from "{self.tmp_path}/t" where value = \'foo\' '
            'settings optimize_move_to_prewhere = 0', exact=1
        ) == [{"key": 1}]

    @authors("ivanzhukov", "buyval01")
    def test_predicate_pushdown_through_join(self, clique):
        # A predicate pushed into a joined table's read must reference that table by the alias
        # used in the re-serialized secondary query, not the coordinator-level one. See CHYT-1446.
        create("table", f"{self.tmp_path}/left", attributes={"schema": [
            {"name": "k", "type": "int64", "sort_order": "ascending"},
            {"name": "a", "type": "int64"},
        ]})
        write_table(f"{self.tmp_path}/left", [{"k": 0, "a": 1}, {"k": 1, "a": 2}, {"k": 2, "a": 3}])

        create("table", f"{self.tmp_path}/right", attributes={"schema": [
            {"name": "k", "type": "int64", "sort_order": "ascending"},
            {"name": "b", "type": "int64"},
            {"name": "c", "type": "int64"},
            {"name": "d", "type": "int64"},
        ]})
        write_table(f"{self.tmp_path}/right", [
            {"k": 0, "b": 1, "c": 100, "d": 1000},
            {"k": 1, "b": 2, "c": 200, "d": 2000},
            {"k": 2, "b": 3, "c": 100, "d": 3000},
        ])

        create("table", f"{self.tmp_path}/t1", attributes={"schema": [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "v", "type": "int64"},
        ]})
        write_table(f"{self.tmp_path}/t1", [{"key": 1, "v": 100}, {"key": 2, "v": 200}, {"key": 3, "v": 100}])

        create("table", f"{self.tmp_path}/t2", attributes={"schema": [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "v", "type": "int64"},
        ]})
        write_table(f"{self.tmp_path}/t2", [{"key": 1, "v": 10}, {"key": 2, "v": 20}, {"key": 3, "v": 30}])

        # Co-distributed sorted join whose tables share column "v"; the predicate lives in an
        # outer query over the subquery so it is pushed down as a filter rather than serialized
        # into the join. ClickHouse disambiguates the shared name to "v" (t1.v) and "t2.v".
        inner = (
            "select t1.key as key, t1.v, t2.v "
            f"from '{self.tmp_path}/t1' as t1 join '{self.tmp_path}/t2' as t2 using key"
        )
        settings = {"output_format_json_quote_64bit_integers": 0}

        # Non-key join: the right table is read as a separate single-table secondary query
        # with a renamed alias.
        query = (
            f"select l.a as a, r.d as d from '{self.tmp_path}/left' as l "
            f"left join '{self.tmp_path}/right' as r on r.b = l.a and r.c = 100 "
            "order by a"
        )
        assert clique.make_query(query) == [
            {"a": 1, "d": 1000},
            {"a": 2, "d": None},
            {"a": 3, "d": 3000},
        ]

        first_table_query = "select * from ({}) where v = 100 order by key".format(inner)
        assert clique.make_query(first_table_query, settings=settings) == [
            {"key": 1, "v": 100, "t2.v": 10},
            {"key": 3, "v": 100, "t2.v": 30},
        ]

        # 30 exists only in t2.v (t1.v is 100/200), so a misresolution to t1.v yields an empty
        # result instead of key 3.
        second_table_query = "select * from ({}) where `t2.v` = 30 order by key".format(inner)
        assert clique.make_query(second_table_query, settings=settings) == [
            {"key": 3, "v": 100, "t2.v": 30},
        ]

        explain_query = "explain plan actions = 1 select * from ({}) where `t2.v` = 30".format(inner)
        assert any(
            e["explain"].strip().startswith("Pushed filter:")
            for e in clique.make_query(explain_query)
        ), "predicate was not pushed down into the read"

    @authors("ivanzhukov", "ivanzhukov")
    def test_explain_distributed(self, clique):
        table_path = f"{self.tmp_path}/t"
        create("table", table_path, attributes={"schema": [{"name": "a", "type": "int64"}]})

        query_no_dist = f'EXPLAIN PLAN /*distributed=1*/ SELECT t.a FROM (SELECT * FROM \'{table_path}\') t'
        query_dist = f'EXPLAIN PLAN   distributed=1   SELECT t.a FROM (SELECT * FROM \'{table_path}\') t'
        output_no_dist = clique.make_query(query_no_dist)
        output_dist = clique.make_query(query_dist)

        # Check that the output for distributed=1 is an addition to the first one.
        assert output_dist[:len(output_no_dist)] == output_no_dist

        output_last_line_no_dist = output_no_dist[-1]["explain"].strip()
        output_last_line_dist = output_dist[-1]["explain"].strip()

        assert output_last_line_no_dist.endswith(f"ReadFromYTCoordinator (Tables: [{self.tmp_path}/t, ] )")
        assert output_last_line_dist.endswith("ReadFromYTExecutor (Read from NullSource)")

        query = f"SELECT a FROM `{table_path}` PREWHERE a = 1"
        plan = clique.make_query("EXPLAIN PLAN actions=1, distributed=1 " + query)
        lines = [row["explain"].strip() for row in plan]
        source_index = lines.index("ReadFromYTExecutor (Read from NullSource)")
        assert lines[source_index + 1] == "Prewhere info"
        assert clique.make_query(query) == []


@enable_sequoia
class TestInputFetchingSharedCliqueSequoia(TestInputFetchingSharedClique):
    pass


@enable_sequoia
class TestInputFetchingSequoia(TestInputFetching):
    pass


@enable_sequoia
class TestReadInOrderSequoia(TestReadInOrder):
    pass


@enable_sequoia
class TestInferReadRangeSequoia(TestInferReadRange):
    pass


@enable_sequoia
class TestInputFetchingYPathSequoia(TestInputFetchingYPath):
    pass
