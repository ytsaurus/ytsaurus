from helpers import (get_object_attribute_cache_config, get_schema_from_description, get_disabled_cache_config,
                     get_breakpoint_node, release_breakpoint, wait_breakpoint)

from yt_commands import (authors, raises_yt_error, create, create_user, make_ace, exists, abort_job, write_table, get,
                         get_table_columnar_statistics, set_node_banned, remove, read_table, sync_create_cells, sync_mount_table,
                         sync_unmount_table, insert_rows, print_debug, merge, set, remove_user, make_rl_ace)

from yt_sequoia_helpers import not_implemented_in_sequoia

from base import (ClickHouseTestBase, Clique, QueryFailedError, UserJobFailed, InstanceUnavailableCode, enable_sequoia,
                  grant_system_permissions_to_clickhouse_user, DEFAULT_ORCHID_ROOT, with_tablet_cell)

from yt.common import YtError, wait, parts_to_uuid, update_inplace, update as config_update

from yt.test_helpers import assert_items_equal

import yt.packages.requests as requests

import yt.yson as yson

import pytest
import itertools
import time
import threading
import random
import signal
import copy


class TestClickHouseCommon(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 16

    DELTA_NODE_CONFIG = {
        "job_resource_manager": {
            "resource_limits": {
                "cpu": 2,
            }
        }
    }

    @authors("ivanzhukov", "evgenstf", "dakovalkov")
    def test_show_tables(self):
        tables = ["/t11", "/t12", "/n1/t3", "/n1/t4"]

        def create_subtrees(root):
            create("map_node", root)
            create("map_node", root + "/n1")
            for table in tables:
                create("table", root + table, attributes={"schema": [{"name": "a", "type": "string"}]})

        roots = [f"{self.tmp_path}/root1", f"{self.tmp_path}/root2"]
        for root in roots:
            create_subtrees(root)

        # Dirs with opaque attribute are 'hidden', they should not be shown in 'show tables'
        create("map_node", f"{self.tmp_path}/root1/opaque_subdir")
        create("table", f"{self.tmp_path}/root1/opaque_subdir/t0", attributes={"schema": [{"name": "a", "type": "string"}]})
        set(f"{self.tmp_path}/root1/opaque_subdir/@opaque", True)

        with Clique(1, config_patch={"yt": {"show_tables": {"roots": roots}}}) as clique:
            shown_tables = {table["name"] for table in clique.make_query("show tables")}
            for root in roots:
                for table in tables:
                    assert root + table in shown_tables
                    shown_tables.remove(root + table)
            # NB: @opaque doesn't work in Sequoia.
            assert len(shown_tables) == 0 if not self.USE_SEQUOIA else 1

            shown_tables_like_t1 = {table["name"] for table in clique.make_query("show tables like '%t1%'")}
            for root in roots:
                assert root + "/t11" in shown_tables_like_t1
                shown_tables_like_t1.remove(root + "/t11")

                assert root + "/t12" in shown_tables_like_t1
                shown_tables_like_t1.remove(root + "/t12")

        with raises_yt_error(code=UserJobFailed):
            with Clique(
                    1,
                    config_patch={
                        "yt": {"show_tables": {"roots": ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"]}}
                    },
            ):
                pass

    @authors("ivanzhukov", "evgenstf")
    def test_subquery_columnar_data_weight(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={"schema": [{"name": "a", "type": "string"}, {"name": "b", "type": "string"}]},
        )
        write_table(f"{self.tmp_path}/t", [{"a": "2012-12-12 20:00:00", "b": "2012-12-12 20:00:00"}])
        column_weight = get_table_columnar_statistics(f'["{self.tmp_path}/t{{a,b}}"]')[0]["column_data_weights"]["a"]

        with Clique(1, config_patch={"yt": {
            "subquery": {"max_data_weight_per_subquery": column_weight - 1}
        }}) as clique:
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select a from "{self.tmp_path}/t"')
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select b from "{self.tmp_path}/t"')

        with Clique(1, config_patch={"yt": {
            "subquery": {"max_data_weight_per_subquery": column_weight + 1}
        }}) as clique:
            assert clique.make_query(f'select a from "{self.tmp_path}/t"') == [{"a": "2012-12-12 20:00:00"}]
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select a, b from "{self.tmp_path}/t"')

        with Clique(1, config_patch={
            "yt": {
                "subquery": {
                    "use_columnar_statistics": False,
                    "max_data_weight_per_subquery": column_weight + 1
                },
            },
        }) as clique:
            with raises_yt_error(code=QueryFailedError):
                assert clique.make_query(f'select a from "{self.tmp_path}/t"') == [{"a": "2012-12-12 20:00:00"}]
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select a, b from "{self.tmp_path}/t"')

    @authors("ivanzhukov", "evgenstf", "dakovalkov")
    def test_yson_extract_raw_functions(self):
        def convert_yson(s, format='binary'):
            return yson.dumps(yson.loads(s.encode()), yson_format=format).decode()

        with Clique(1) as clique:
            assert clique.make_query('select YSONExtractArrayRaw(\'["a";0;[1;2;3];{a=10}]\') as a, toTypeName(a) as t') == [
                {
                    "a": [
                        convert_yson('"a"'),
                        convert_yson('0'),
                        convert_yson('[1;2;3]'),
                        convert_yson('{a=10}'),
                    ],
                    "t": "Array(String)"
                },
            ]
            assert clique.make_query('select YSONExtractKeysAndValuesRaw(\'{a={b=3};b=[1;2;[20]];c=test}\') as a, toTypeName(a) as t') == [
                {
                    "a": [
                        ["a", convert_yson("{b=3}")],
                        ["b", convert_yson("[1;2;[20]]")],
                        ["c", convert_yson("test")],
                    ],
                    "t": "Array(Tuple(String, String))",
                },
            ]

    @authors("ivanzhukov", "evgenstf")
    def test_timezone(self):
        create("table", f"{self.tmp_path}/test_table", attributes={"schema": [{"name": "date_time", "type": "datetime"}]})
        write_table(f"{self.tmp_path}/test_table", [{"date_time": 100}])

        with Clique(1) as clique:
            assert clique.make_query("select timezone()") == [{"timezone()": "Europe/Moscow"}]
            assert clique.make_query(f'select date_time from "{self.tmp_path}/test_table"') == [
                {"date_time": "1970-01-01 03:01:40"}
            ]

        with Clique(1, config_patch={"clickhouse": {"timezone": "America/Los_Angeles"}}) as clique:
            assert clique.make_query("select timezone()") == [{"timezone()": "America/Los_Angeles"}]
            assert clique.make_query(f'select date_time from "{self.tmp_path}/test_table"') == [
                {"date_time": "1969-12-31 16:01:40"}
            ]

    @authors("ivanzhukov", "evgenstf")
    def test_not_table_in_query(self):
        with Clique(1) as clique:
            table_schema = [{"name": "value", "type": "int64"}]
            create("table", f"{self.tmp_path}/test_table", attributes={"schema": table_schema})
            write_table(f"{self.tmp_path}/test_table", [{"value": 1}])

            # TODO(evgenstf): CHYT-112 - use error code instead of the substring
            with raises_yt_error("point to attributes"):
                clique.make_query(f'select * from "{self.tmp_path}/test_table/@schema"')

    @authors("ivanzhukov", "evgenstf")
    def test_distinct_one_instance_several_threads(self):
        with Clique(1, config_patch={"clickhouse": {"settings": {"max_threads": 2}}}, cpu_limit=2) as clique:
            table_schema = [{"name": "value", "type": "int64"}]
            create("table", f"{self.tmp_path}/test_table", attributes={"schema": table_schema})

            write_table(f"{self.tmp_path}/test_table", [{"value": 1}])
            write_table(f"<append=%true>{self.tmp_path}/test_table", [{"value": 1}])

            assert get(f"{self.tmp_path}/test_table/@chunk_count") == 2
            assert clique.make_query(f'select distinct value from "{self.tmp_path}/test_table" where value = 1') == [{"value": 1}]

    @with_tablet_cell
    @authors("ivanzhukov", "a-dyu")
    @pytest.mark.timeout(150)
    def test_simple_distinct_optimization(self):
        table_schema = [{"name": "a", "type": "int64"}, {"name": "b", "type": "string"}, {"name": "c", "type": "int64"}]
        create("table", f"{self.tmp_path}/dictionary_encoded_table", attributes={"schema": table_schema, "optimize_for": "scan"})
        create("table", f"{self.tmp_path}/rle_encoded_table", attributes={"schema": table_schema, "optimize_for": "scan"})

        arr = []
        for _ in range(100):
            arr.append({"a": 1, "b": "a", "c": 1})
            arr.append({"a": 1, "b": "b", "c": 2})
            arr.append({"a": 2, "b": "c", "c": 3})
            arr.append({"a": None, "b": None, "c": 4})

        write_table(f"{self.tmp_path}/dictionary_encoded_table", arr)

        arr = []
        for _ in range(100):
            arr.append({"a": 1, "b": "a", "c": 1})

        for _ in range(100):
            arr.append({"a": 1, "b": "b", "c": 2})

        for _ in range(100):
            arr.append({"a": 2, "b": "c", "c": 3})

        for _ in range(100):
            arr.append({"a": None, "b": None, "c": 4})

        write_table(f"{self.tmp_path}/rle_encoded_table", arr)

        create("table", f"{self.tmp_path}/t_read_part_block", attributes={
            "schema": [{"name": "a", "type": "int64"}],
            "optimize_for": "scan",
        })
        arr = []
        for _ in range(100):
            arr.append({"a": 1})
        for _ in range(100):
            arr.append({"a": 2})
        for _ in range(100):
            arr.append({"a": 3})
        write_table(f"{self.tmp_path}/t_read_part_block", arr)

        patch = {
            "yt": {
                "settings": {
                    "execution": {"enable_distinct_read_optimization": True},
                },
            }
        }
        with (
            Clique(1, config_patch=patch, export_query_log=True) as clique,
            clique.batch_prewhered_row_count_checks() as query_with_row_count_check,
        ):
            def send_simple_distinct_queries(table_name):
                # Queries that are optimized by simple distinct optimization.
                assert query_with_row_count_check(f"select distinct a from {table_name}", exact=3) == [{"a": 1}, {"a": 2}, {"a": None}]

                assert query_with_row_count_check(f"select distinct b from {table_name}", exact=4) == [{"b": "a"}, {"b": "b"}, {"b": "c"}, {"b": None}]
                assert query_with_row_count_check(f"select uniqExact(a) from {table_name}", exact=3) == [{"uniqExact(a)": 2}]
                assert query_with_row_count_check(f"select uniq(a) from {table_name}", exact=3) == [{"uniq(a)": 2}]
                assert query_with_row_count_check(f"select uniqCombined(a) from {table_name}", exact=3) == [{"uniqCombined(a)": 2}]

                # These test cases conflict with minimum/maximum optimization. Disable it explicitly.
                settings = {"chyt.execution.enable_min_max_optimization": 0}
                assert query_with_row_count_check(f"select max(b) from {table_name}", exact=4, settings=settings) == [{"max(b)": "c"}]
                assert query_with_row_count_check(f"select min(b) from {table_name}", exact=4, settings=settings) == [{"min(b)": "a"}]
                assert query_with_row_count_check(f"select max(b), min(b) from {table_name}", exact=4, settings=settings) == [{"max(b)": "c", "min(b)": "a"}]

                assert query_with_row_count_check(
                    f"select distinct a, a * a, abs(a) from {table_name}",
                    exact=3,
                ) == [{"a": 1, "multiply(a, a)": 1, "abs(a)": 1}, {"a": 2, "multiply(a, a)": 4, "abs(a)": 2}, {"a": None, "multiply(a, a)": None, "abs(a)": None}]
                assert query_with_row_count_check(f"select max(abs(a)) from {table_name}", exact=3) == [{"max(abs(a))": 2}]
                assert query_with_row_count_check(f"select distinct a from {table_name} where a < 2", exact=3) == [{"a": 1}]
                assert query_with_row_count_check(f"select max(b) from {table_name} where b < 'c'", exact=4) == [{"max(b)": 'b'}]
                assert query_with_row_count_check(f"select distinct b from {table_name} prewhere a = 1", exact=2) == [{"b": "a"}, {"b": "b"}]
                assert query_with_row_count_check(f"select distinct b from {table_name} prewhere a >= 1 and a <= 2", exact=3) == [{"b": "a"}, {"b" : "b"}, {"b": "c"}]
                assert query_with_row_count_check(f"select distinct b from {table_name} prewhere a in (1, 2)", exact=3) == [{"b": "a"}, {"b": "b"}, {"b": "c"}]
                assert query_with_row_count_check(f"select distinct b from {table_name} prewhere a = c", exact=1) == [{"b": "a"}]
                assert query_with_row_count_check(f"select distinct b from {table_name} prewhere c = 4", exact=1) == [{"b": None}]
                assert query_with_row_count_check(
                    f"select distinct a from {table_name} group by a having a < 2",
                    exact=3,
                ) == [{"a": 1}]

                # Queries that are not optimized by simple distinct optimization.

                assert query_with_row_count_check(
                    f"select distinct b from {table_name} where a = 2",
                    exact=400,
                ) == [{"b" : "c"}]

                assert len(clique.make_query(f"select a from {table_name}")) == 400
                assert len(clique.make_query(f"select a * a from {table_name}")) == 400
                assert clique.make_query(f"select count(a) from {table_name}") == [{"count(a)": 300}]
                assert query_with_row_count_check(
                    f"select distinct a, b from {table_name}",
                    exact=400,
                ) == [{"a": 1, "b": "a"}, {"a": 1, "b": "b"}, {"a": 2, "b": "c"}, {"a": None, "b": None}]

                assert len(clique.make_query(f"select distinct a * rand() from {table_name}")) == 301
                assert clique.make_query(f"select count(a * rand()) from {table_name}") == [
                    {"count(multiply(a, rand()))": 300}
                ]

            send_simple_distinct_queries(f'"{self.tmp_path}/dictionary_encoded_table"')
            send_simple_distinct_queries(f'"{self.tmp_path}/rle_encoded_table"')

            assert query_with_row_count_check(
                f'select distinct a from concatYtTables("{self.tmp_path}/dictionary_encoded_table", "{self.tmp_path}/dictionary_encoded_table")',
                exact=6,
            ) == [{"a": 1}, {"a": 2}, {"a": None}]
            assert (
                clique.make_query(
                    f"""
                select distinct a from
                    "{self.tmp_path}/dictionary_encoded_table" as t1
                    inner join (select * from "{self.tmp_path}/dictionary_encoded_table") as t2
                    on true
                """
                )
                == [{"a": 1}, {"a": 2}, {"a": None}]
            )

            assert query_with_row_count_check(
                f'select distinct a from "{self.tmp_path}/t_read_part_block[#0:#100]"',
                exact=100,
            ) == [{"a": 1}]
            assert query_with_row_count_check(
                f'select distinct a from "{self.tmp_path}/t_read_part_block[#100:#200]"',
                exact=100,
            ) == [{"a": 2}]
            assert query_with_row_count_check(
                f'select distinct a from "{self.tmp_path}/t_read_part_block[#200:#300]"',
                exact=100,
            ) == [{"a": 3}]

    @authors("ivanzhukov", "evgenstf")
    def test_acl(self):
        with Clique(1) as clique:
            create_user("user_with_denied_column")
            create_user("user_with_allowed_one_column")
            create_user("user_with_allowed_all_columns")

            object_attribute_cache_hit_counter = clique.get_profiler_counter("clickhouse/yt/object_attribute_cache/hit")
            permission_cache_hit_counter = clique.get_profiler_counter("clickhouse/yt/permission_cache/hit")

            def create_and_fill_table(path):
                create(
                    "table",
                    path,
                    attributes={"schema": [{"name": "a", "type": "string"}, {"name": "b", "type": "string"}]},
                    recursive=True,
                )
                write_table(path, [{"a": "value1", "b": "value2"}])

            create_and_fill_table(f"{self.tmp_path}/t1")
            set(
                f"{self.tmp_path}/t1/@acl",
                [
                    make_ace("allow", "user_with_denied_column", "read"),
                    make_ace("deny", "user_with_denied_column", "read", columns="a"),
                ],
            )

            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select * from "{self.tmp_path}/t1"', user="user_with_denied_column")

            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select a from "{self.tmp_path}/t1"', user="user_with_denied_column")

            assert clique.make_query(f'select b from "{self.tmp_path}/t1"', user="user_with_denied_column") == [{"b": "value2"}]

            create_and_fill_table(f"{self.tmp_path}/t2")
            set(
                f"{self.tmp_path}/t2/@acl",
                [
                    make_ace("allow", "user_with_allowed_one_column", "read", columns="b"),
                    make_ace("allow", "user_with_allowed_all_columns", "read", columns="a"),
                    make_ace("allow", "user_with_allowed_all_columns", "read", columns="b"),
                ],
            )

            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select * from "{self.tmp_path}/t2"', user="user_with_allowed_one_column")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select a from "{self.tmp_path}/t2"', user="user_with_allowed_one_column")
            assert clique.make_query(f'select b from "{self.tmp_path}/t2"', user="user_with_allowed_one_column") == [
                {"b": "value2"}
            ]
            assert clique.make_query(f'select * from "{self.tmp_path}/t2"', user="user_with_allowed_all_columns") == [
                {"a": "value1", "b": "value2"}
            ]
            assert clique.make_query(f'select b from "{self.tmp_path}/t2"', user="user_with_allowed_one_column") == [
                {"b": "value2"}
            ]
            assert clique.make_query(f'select * from "{self.tmp_path}/t2"', user="user_with_allowed_all_columns") == [
                {"a": "value1", "b": "value2"}
            ]
            assert clique.make_query(f'select b from "{self.tmp_path}/t2"', user="user_with_allowed_one_column") == [
                {"b": "value2"}
            ]
            assert clique.make_query(f'select * from "{self.tmp_path}/t2"', user="user_with_allowed_all_columns") == [
                {"a": "value1", "b": "value2"}
            ]

            time.sleep(1.5)

            assert clique.make_query(f'select b from "{self.tmp_path}/t2"', user="user_with_allowed_one_column") == [
                {"b": "value2"}
            ]
            assert clique.make_query(f'select * from "{self.tmp_path}/t2"', user="user_with_allowed_all_columns") == [
                {"a": "value1", "b": "value2"}
            ]

            wait(lambda: object_attribute_cache_hit_counter.get_delta() > 0)
            wait(lambda: permission_cache_hit_counter.get_delta() > 0)

    @authors("ivanzhukov", "coteeq")
    def test_permission_cache_caches(self):
        create_user("u")

        patch = get_object_attribute_cache_config(100500, 100500, None, None)

        with Clique(1, config_patch=patch) as clique:
            permission_cache_hit_counter = clique.get_profiler_counter("clickhouse/yt/permission_cache/hit")

            def create_and_fill_table(path):
                create(
                    "table",
                    path,
                    attributes={"schema": [{"name": "a", "type": "string"}, {"name": "b", "type": "string"}]},
                    recursive=True,
                )
                write_table(path, [{"a": "value1", "b": "value2"}])

            create_and_fill_table(f"{self.tmp_path}/t")
            set(
                f"{self.tmp_path}/t/@acl",
                [
                    make_ace("allow", "u", "read"),
                ],
            )

            before = permission_cache_hit_counter.get_delta()
            assert clique.make_query(f'select b from "{self.tmp_path}/t"', user="u") == [{"b": "value2"}]
            wait(lambda: permission_cache_hit_counter.get_delta() == before)

            assert clique.make_query(f'select b from "{self.tmp_path}/t"', user="u") == [{"b": "value2"}]
            wait(lambda: permission_cache_hit_counter.get_delta() == before + 2)

            assert clique.make_query(f'select b from "{self.tmp_path}/t"', user="u") == [{"b": "value2"}]
            wait(lambda: permission_cache_hit_counter.get_delta() == before + 4)

    @authors("ivanzhukov", "evgenstf")
    def test_orchid_error_handle(self):
        create_user("test_user")
        set(
            DEFAULT_ORCHID_ROOT + "/@acl",
            [
                make_ace("allow", "test_user", ["write", "create", "remove", "modify_children"]),
                make_ace("deny", "test_user", "create"),
            ],
        )
        set("//sys/accounts/sys/@acl", [make_ace("allow", "test_user", "use")])

        with pytest.raises(YtError):
            with Clique(1, config_patch={"yt": {"user": "test_user"}}):
                pass

    @with_tablet_cell
    @authors("ivanzhukov", "a-dyu")
    def test_min_max_optimization(self):
        table_schema = [{"name": "a", "type": "int64"}, {"name": "b", "type": "string"}, {"name": "c", "type": "int64"}]
        create("map_node", f"{self.tmp_path}/t")
        create("table", f"{self.tmp_path}/t/1", attributes={"schema": table_schema})
        create("table", f"{self.tmp_path}/t/2", attributes={"schema": table_schema})
        create("table", f"{self.tmp_path}/t/empty", attributes={"schema": table_schema})

        write_table(f"{self.tmp_path}/t/1", [{"a": i, "b": str(i), "c": 4 - i} for i in range(5)])
        write_table(f"{self.tmp_path}/t/2", [{"a": i, "b": str(i), "c": 4 - i} for i in range(5, 10)])

        write_table(f"<append=%true>{self.tmp_path}/t/1", [{"a": None, "b": None, "c": None}])
        write_table(f"<append=%true>{self.tmp_path}/t/2", [{"a": None, "b": None, "c": None}])

        patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_min_max_optimization": True,
                        "allow_string_min_max_optimization": True,
                    },
                },
            }
        }
        with (
            Clique(1, config_patch=patch, export_query_log=True, disable_chunk_spec_cache=True) as clique,
            clique.batch_prewhered_row_count_checks() as query_with_row_count_check,
        ):
            assert clique.make_query(f"select min(a) from '{self.tmp_path}/t/empty'") == [{"min(a)": None}]
            assert query_with_row_count_check(f"select min(a) from '{self.tmp_path}/t/1'", exact=2) == [{"min(a)": 0}]
            assert query_with_row_count_check(f"select max(a) from '{self.tmp_path}/t/1'", exact=2) == [{"max(a)": 4}]
            assert query_with_row_count_check(f"select min(b) from '{self.tmp_path}/t/1'", exact=2) == [{"min(b)": "0"}]
            assert query_with_row_count_check(f"select max(b) from '{self.tmp_path}/t/1'", exact=2) == [{"max(b)": "4"}]
            assert query_with_row_count_check(f"select min(c) from '{self.tmp_path}/t/1'", exact=2) == [{"min(c)": 0}]
            assert query_with_row_count_check(f"select max(c) from '{self.tmp_path}/t/1'", exact=2) == [{"max(c)": 4}]
            assert query_with_row_count_check(f"select min(a), max(a) from '{self.tmp_path}/t/1'", exact=2) == [{"min(a)": 0, "max(a)": 4}]
            assert query_with_row_count_check(f"select min(b), max(b) from '{self.tmp_path}/t/1'", exact=2) == [{"min(b)": "0", "max(b)": "4"}]
            assert query_with_row_count_check(f"select min(a), max(b) from '{self.tmp_path}/t/1'", exact=2) == [{"min(a)": 0, "max(b)": "4"}]
            assert query_with_row_count_check(f"select min(b), max(a) from '{self.tmp_path}/t/1'", exact=2) == [{"min(b)": "0", "max(a)": 4}]
            assert query_with_row_count_check(f"select max(a), min(c) from '{self.tmp_path}/t/1'", exact=2) == [{"max(a)": 4, "min(c)": 0}]
            assert query_with_row_count_check(f"select max(b), min(c) from '{self.tmp_path}/t/1'", exact=2) == [{"max(b)": "4", "min(c)": 0}]
            assert query_with_row_count_check(f"select max(c), min(a) from '{self.tmp_path}/t/1'", exact=2) == [{"max(c)": 4, "min(a)": 0}]
            assert query_with_row_count_check(
                f"select max(c), min(b), max(a) from '{self.tmp_path}/t/1'",
                exact=2,
            ) == [{"max(c)": 4, "min(b)": "0", "max(a)": 4}]
            assert query_with_row_count_check(
                f"select max(a), min(b), max(c) from '{self.tmp_path}/t/1'",
                exact=2,
            ) == [{"max(a)": 4, "min(b)": "0", "max(c)": 4}]
            assert query_with_row_count_check(
                f"select max(c), min(a), max(b) from '{self.tmp_path}/t/1'",
                exact=2,
            ) == [{"max(c)": 4, "min(a)": 0, "max(b)": "4"}]
            assert query_with_row_count_check(
                f"select min(a), max(b), max(a), min(c), max(c), min(b) from '{self.tmp_path}/t/1'",
                exact=2,
            ) == [{"min(a)": 0, "max(b)": "4", "max(a)": 4, "min(c)": 0, "max(c)": 4, "min(b)": "0"}]

            assert query_with_row_count_check(
                f"select min(a), max(a) from concatYtTables('{self.tmp_path}/t/1', '{self.tmp_path}/t/2')",
                exact=2,
            ) == [{"min(a)": 0, "max(a)": 9}]
            assert query_with_row_count_check(
                f"select min(a), max(a) from concatYtTablesRange('{self.tmp_path}/t', '1', '2')",
                exact=2,
            ) == [{"min(a)": 0, "max(a)": 9}]

            assert query_with_row_count_check(f"select min(a), count(a) from '{self.tmp_path}/t/1'", exact=6) == [{"min(a)": 0, "count(a)": 5}]
            assert query_with_row_count_check(f"select min(a) from '{self.tmp_path}/t/1' where a > 0", exact=5) == [{"min(a)": 1}]
            assert query_with_row_count_check(f"select min(a) from '{self.tmp_path}/t/1' group by a having a < 1", exact=5) == [{"min(a)": 0}]

            assert query_with_row_count_check(f"select min($table_name) from '{self.tmp_path}/t/1'", exact=6) == [{"min($table_name)": "1"}]

            settings = {"chyt.execution.allow_string_min_max_optimization": 0}
            assert query_with_row_count_check(f"select max(b) from '{self.tmp_path}/t/1'", exact=6, settings=settings) == [{"max(b)": "4"}]

            write_table(f"<append=%true>{self.tmp_path}/t/1", {"a": 3, "b": "z" * 200, "c": 3})

            # Need to full scan because max string is shortened for statistics.
            assert query_with_row_count_check(f"select max(b) from '{self.tmp_path}/t/1'", exact=7) == [{"max(b)": "z" * 200}]

    @authors("ivanzhukov", "evgenstf")
    def test_orchid_nodes(self):
        node_to_ban = None
        try:
            with Clique(3) as clique:
                for i in range(3):
                    assert "monitoring" in clique.get_orchid(clique.get_active_instances()[i], "/")

                job_to_abort = str(clique.get_active_instances()[0])
                node_to_ban = clique.op.get_node(job_to_abort)

                abort_job(job_to_abort)
                set_node_banned(node_to_ban, True)

                def instances_relocated():
                    active_instances = [str(instance) for instance in clique.get_active_instances()]
                    if len(active_instances) != 3:
                        return False
                    return job_to_abort not in active_instances

                wait(instances_relocated)

                for i in range(3):
                    assert "monitoring" in clique.get_orchid(clique.get_active_instances()[i], "/")
        finally:
            if node_to_ban is not None:
                set_node_banned(node_to_ban, False)

    @authors("ivanzhukov", "buyval01")
    def test_no_default_orchid_root(self):
        with Clique(1, config_patch={"yt": {"orchid_root": ""}}) as clique:
            assert not exists("{}/{}".format(DEFAULT_ORCHID_ROOT, clique.op.id))

    @authors("ivanzhukov", "evgenstf")
    def test_subquery_data_weight_limit_exceeded(self):
        with Clique(1, config_patch={"yt": {"subquery": {"max_data_weight_per_subquery": 1}}}) as clique:
            create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "string"}]})
            write_table(f"{self.tmp_path}/t", [{"a": "2012-12-12 20:00:00"}])
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select CAST(a as datetime) from "{self.tmp_path}/t"')

    @authors("ivanzhukov", "max42")
    @pytest.mark.parametrize("instance_count", [1, 5])
    def test_avg(self, instance_count):
        with Clique(instance_count) as clique:
            create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
            for i in range(5):
                write_table(f"<append=%true>{self.tmp_path}/t", [{"a": 2 * i}, {"a": 2 * i + 1}])

            assert abs(clique.make_query(f'select avg(a) from "{self.tmp_path}/t"')[0]["avg(a)"] - 4.5) < 1e-6
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'select avg(b) from "{self.tmp_path}/t"')

            assert abs(clique.make_query(f'select avg(a) from "{self.tmp_path}/t[#2:#9]"')[0]["avg(a)"] - 5.0) < 1e-6

    # YT-9497
    @authors("ivanzhukov", "max42")
    def test_aggregation_with_multiple_string_columns(self):
        with Clique(1) as clique:
            create(
                "table",
                f"{self.tmp_path}/t",
                attributes={
                    "schema": [
                        {"name": "key1", "type": "string"},
                        {"name": "key2", "type": "string"},
                        {"name": "value", "type": "int64"},
                    ]
                },
            )
            for i in range(5):
                write_table(
                    f"<append=%true>{self.tmp_path}/t",
                    [{"key1": "dream", "key2": "theater", "value": i * 5 + j} for j in range(5)],
                )
            total = 24 * 25 // 2

            result = clique.make_query(f'select key1, key2, sum(value) from "{self.tmp_path}/t" group by key1, key2')
            assert result == [{"key1": "dream", "key2": "theater", "sum(value)": total}]

    @authors("ivanzhukov", "a-dyu")
    def test_having_group_by_null(self):
        with Clique(1) as clique:
            create(
                "table",
                f"{self.tmp_path}/t",
                attributes={
                    "schema": [
                        {"name": "key1", "type": "string"},
                        {"name": "key2", "type": "string"},
                    ]
                },
            )
            for i in range(5):
                write_table(
                    f"<append=%true>{self.tmp_path}/t",
                    [{"key1": str(i), "key2": str(i * i)} for i in range(5)],
                )

            result = clique.make_query(f"select k, count(*) from '{self.tmp_path}/t' group by null as k having k is not null")
            assert result == []

    @authors("ivanzhukov", "max42")
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_cast(self, instance_count):
        with Clique(instance_count) as clique:
            create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "string"}]})
            write_table(f"{self.tmp_path}/t", [{"a": "2012-12-12 20:00:00"}])

            result = clique.make_query(f'select CAST(a as datetime) from "{self.tmp_path}/t"')
            assert result == [{"CAST(a, 'datetime')": "2012-12-12 20:00:00"}]

    @authors("ivanzhukov", "max42")
    def test_settings(self):
        with Clique(1) as clique:
            # I took some random option from the documentation and changed it in config.yson.
            # Let's see if it changed in internal table with settings.
            result = clique.make_query("select * from system.settings where name = 'max_temporary_non_const_columns'")
            assert result[0]["value"] == "1234"
            assert result[0]["changed"] == 1

    @authors("ivanzhukov", "max42", "dakovalkov", "evgenstf")
    @pytest.mark.parametrize("remove_method", ["yt", "chyt"])
    def test_schema_caching(self, remove_method):
        patch = get_object_attribute_cache_config(2000, 2000, None, None)

        with Clique(1, config_patch=patch) as clique:
            create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
            write_table(f"{self.tmp_path}/t", [{"a": 1}])
            old_description = clique.make_query(f'describe "{self.tmp_path}/t"')
            assert old_description[0]["name"] == "a"
            if remove_method == "yt":
                remove(f"{self.tmp_path}/t")
            else:
                # Test assumes that there is no sync cache invalidation.
                settings = {"chyt.caching.table_attributes_invalidate_mode": "none"}
                clique.make_query(f'drop table "{self.tmp_path}/t"', settings=settings)
            cached_description = clique.make_query(f'describe "{self.tmp_path}/t"')
            assert cached_description == old_description
            create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "b", "type": "int64"}]})
            write_table(f"{self.tmp_path}/t", [{"b": 1}])
            time.sleep(5)
            new_description = clique.make_query(f'describe "{self.tmp_path}/t"')
            assert new_description[0]["name"] == "b"

    @authors("ivanzhukov", "dakovalkov")
    def test_cache_auto_update(self):
        # Will never expire.
        patch = get_object_attribute_cache_config(100500, 100500, 100, 100)

        with Clique(1, config_patch=patch) as clique:
            create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
            write_table(f"{self.tmp_path}/t", [{"a": 1}])
            old_description = clique.make_query(f'describe "{self.tmp_path}/t"')
            assert old_description[0]["name"] == "a"

            remove(f"{self.tmp_path}/t")
            time.sleep(0.5)
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'describe "{self.tmp_path}/t"')

            create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "b", "type": "int64"}]})
            write_table(f"{self.tmp_path}/t", [{"b": 1}])
            time.sleep(0.5)

            new_description = clique.make_query(f'describe "{self.tmp_path}/t"')
            assert new_description[0]["name"] == "b"

    @authors("ivanzhukov", "dakovalkov")
    def test_invalidate_cached_object_attributes(self):
        # Will never expire.
        patch = get_object_attribute_cache_config(100500, 100500, None, None)

        table_attributes = {"schema": [{"name": "a", "type": "int64"}]}

        with Clique(2, config_patch=patch) as clique:
            instances = clique.get_active_instances()
            assert len(instances) == 2

            create("table", f"{self.tmp_path}/t0", attributes=table_attributes)

            for instance in instances:
                # Warm up cache.
                assert clique.make_direct_query(instance, f'exists "{self.tmp_path}/t0"') == [{"result": 1}]

            # Disable cache invalidation (old behavior).
            settings = {"chyt.caching.table_attributes_invalidate_mode": "none"}
            clique.make_direct_query(instances[0], f'drop table "{self.tmp_path}/t0"', settings=settings)

            # All instances should see the table in cache.
            for instance in instances:
                assert clique.make_direct_query(instance, f'exists "{self.tmp_path}/t0"') == [{"result": 1}]

            create("table", f"{self.tmp_path}/t0", attributes=table_attributes)

            # Invalidate cache only on initiator (without any rpc requests).
            settings = {"chyt.caching.table_attributes_invalidate_mode": "local"}
            clique.make_direct_query(instances[0], f'drop table "{self.tmp_path}/t0"', settings=settings)

            # Instance 0 should invalidate its local cache.
            assert clique.make_direct_query(instances[0], f'exists "{self.tmp_path}/t0"') == [{"result": 0}]
            # Instance 1 should still see the table in cache.
            assert clique.make_direct_query(instances[1], f'exists "{self.tmp_path}/t0"') == [{"result": 1}]

            create("table", f"{self.tmp_path}/t0", attributes=table_attributes)
            for instance in instances:
                # Warm up cache
                assert clique.make_direct_query(instance, f'exists "{self.tmp_path}/t0"') == [{"result": 1}]

            # Invalidate cache synchronously on all instances.
            settings = {"chyt.caching.table_attributes_invalidate_mode": "sync"}
            clique.make_direct_query(instances[0], f'drop table"{self.tmp_path}/t0"', settings=settings)

            # Now all instances should invalidate cache.
            for instance in instances:
                assert clique.make_direct_query(instance, f'exists "{self.tmp_path}/t0"') == [{"result": 0}]

    @authors("ivanzhukov", "dakovalkov")
    def test_sequential_io_queries(self):
        create("table", f"{self.tmp_path}/t0", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t0", [{"a": 1}])

        # Will never expire.
        patch = get_object_attribute_cache_config(100500, 100500, None, None)

        with Clique(2, config_patch=patch) as clique:
            for i in range(10):
                clique.make_query(f'create table "{self.tmp_path}/t{{}}" engine=YtTable() as select * from "{self.tmp_path}/t{{}}"'.format(i + 1, i))
                assert read_table(f"{self.tmp_path}/t{{}}".format(i + 1)) == [{"a": 1}]

            for i in range(10):
                clique.make_query(f'insert into "{self.tmp_path}/t{{}}" select * from "{self.tmp_path}/t{{}}"'.format(i + 1, i))
                assert_items_equal(read_table(f"{self.tmp_path}/t{{}}".format(i + 1)), [{"a": 1}] * (i + 2))

    @authors("ivanzhukov", "evgenstf")
    def test_concat_directory_with_mixed_objects(self):
        with Clique(1) as clique:
            create("map_node", f"{self.tmp_path}/test_dir")

            # static table
            create("table", f"{self.tmp_path}/test_dir/table_1", attributes={"schema": [{"name": "i", "type": "int64"}]})
            write_table(f"{self.tmp_path}/test_dir/table_1", [{"i": 1}])

            # link to static table
            create("map_node", f"{self.tmp_path}/dir_with_static_table")
            create(
                "table", f"{self.tmp_path}/dir_with_static_table/table_2", attributes={"schema": [{"name": "i", "type": "int64"}]}
            )
            write_table(f"{self.tmp_path}/dir_with_static_table/table_2", [{"i": 2}])
            create(
                "link",
                f"{self.tmp_path}/test_dir/link_to_table_2",
                attributes={"target_path": f"{self.tmp_path}/dir_with_static_table/table_2"},
            )

            # dynamic table
            sync_create_cells(1)
            create(
                "table",
                f"{self.tmp_path}/test_dir/table_3",
                attributes={
                    "dynamic": True,
                    "schema": [{"name": "i", "type": "int64"}],
                    "dynamic_store_auto_flush_period": yson.YsonEntity(),
                },
            )
            sync_mount_table(f"{self.tmp_path}/test_dir/table_3")
            insert_rows(f"{self.tmp_path}/test_dir/table_3", [{"i": 3}])

            # link to dynamic table
            create("map_node", f"{self.tmp_path}/dir_with_dynamic_table")
            create(
                "table",
                f"{self.tmp_path}/dir_with_dynamic_table/table_4",
                attributes={
                    "dynamic": True,
                    "schema": [{"name": "i", "type": "int64"}],
                    "dynamic_store_auto_flush_period": yson.YsonEntity(),
                },
            )
            sync_mount_table(f"{self.tmp_path}/dir_with_dynamic_table/table_4", sync=True)
            insert_rows(f"{self.tmp_path}/dir_with_dynamic_table/table_4", [{"i": 4}])
            create(
                "link",
                f"{self.tmp_path}/test_dir/link_to_table_4",
                attributes={"target_path": f"{self.tmp_path}/dir_with_dynamic_table/table_4"},
            )

            # map_node
            create("map_node", f"{self.tmp_path}/test_dir/map_node")

            # link to map_node
            create("map_node", f"{self.tmp_path}/dir_with_map_node")
            create("map_node", f"{self.tmp_path}/dir_with_map_node/map_node")
            create(
                "link",
                f"{self.tmp_path}/test_dir/link_to_map_node",
                attributes={"target_path": f"{self.tmp_path}/dir_with_map_node/map_node"},
            )

            # link to link to static table
            create(
                "table", f"{self.tmp_path}/dir_with_static_table/table_5", attributes={"schema": [{"name": "i", "type": "int64"}]}
            )
            write_table(f"{self.tmp_path}/dir_with_static_table/table_5", [{"i": 5}])
            create("map_node", f"{self.tmp_path}/dir_with_link_to_static_table")
            create(
                "link",
                f"{self.tmp_path}/dir_with_link_to_static_table/link_to_table_5",
                attributes={"target_path": f"{self.tmp_path}/dir_with_static_table/table_5"},
            )
            create(
                "link",
                f"{self.tmp_path}/test_dir/link_to_link_to_table_5",
                attributes={"target_path": f"{self.tmp_path}/dir_with_link_to_static_table/link_to_table_5"},
            )

            assert clique.make_query(f"select * from concatYtTablesRange('{self.tmp_path}/test_dir') order by i") == [
                {"i": 1},
                {"i": 2},
                {"i": 5},
            ]

    @authors("ivanzhukov", "evgenstf")
    def test_concat_tables_filter_range(self):
        with Clique(1) as clique:
            create("map_node", f"{self.tmp_path}/test_dir")
            for table_index in range(1, 7):
                create(
                    "table",
                    f"{self.tmp_path}/test_dir/table_" + str(table_index),
                    attributes={"schema": [{"name": "i", "type": "int64"}]},
                    )
                write_table(f"{self.tmp_path}/test_dir/table_" + str(table_index), [{"i": table_index}])
            assert clique.make_query(
                f"select * from concatYtTablesRange('{self.tmp_path}/test_dir', 'table_2', 'table_5') order by i"
            ) == [{"i": 2}, {"i": 3}, {"i": 4}, {"i": 5}]

    @authors("ivanzhukov", "evgenstf")
    def test_concat_tables_filter_regexp(self):
        with Clique(1) as clique:
            create("map_node", f"{self.tmp_path}/test_dir")
            create("table", f"{self.tmp_path}/test_dir/t1", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/test_dir/table_2", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/test_dir/table_3", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/test_dir/table_4", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/test_dir/table_5", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/test_dir/t6", attributes={"schema": [{"name": "i", "type": "int64"}]})
            write_table(f"{self.tmp_path}/test_dir/t1", [{"i": 1}])
            write_table(f"{self.tmp_path}/test_dir/table_2", [{"i": 2}])
            write_table(f"{self.tmp_path}/test_dir/table_3", [{"i": 3}])
            write_table(f"{self.tmp_path}/test_dir/table_4", [{"i": 4}])
            write_table(f"{self.tmp_path}/test_dir/table_5", [{"i": 5}])
            write_table(f"{self.tmp_path}/test_dir/t6", [{"i": 6}])
            assert clique.make_query(f"select * from concatYtTablesRegexp('{self.tmp_path}/test_dir', 'table_*') order by i") == [
                {"i": 2},
                {"i": 3},
                {"i": 4},
                {"i": 5},
            ]

    @authors("ivanzhukov", "evgenstf")
    def test_concat_tables_filter_like(self):
        with Clique(1) as clique:
            create("map_node", f"{self.tmp_path}/test_dir")
            create("table", f"{self.tmp_path}/test_dir/t1", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/test_dir/table_3", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/test_dir/table.3", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/test_dir/table.4", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/test_dir/table_4", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/test_dir/t6", attributes={"schema": [{"name": "i", "type": "int64"}]})
            write_table(f"{self.tmp_path}/test_dir/t1", [{"i": 1}])
            write_table(f"{self.tmp_path}/test_dir/table_3", [{"i": 2}])
            write_table(f"{self.tmp_path}/test_dir/table.3", [{"i": 3}])
            write_table(f"{self.tmp_path}/test_dir/table.4", [{"i": 4}])
            write_table(f"{self.tmp_path}/test_dir/table_4", [{"i": 5}])
            write_table(f"{self.tmp_path}/test_dir/t6", [{"i": 6}])
            assert clique.make_query(f"select * from concatYtTablesLike('{self.tmp_path}/test_dir', 'table.*') order by i") == [
                {"i": 3},
                {"i": 4},
            ]

    @authors("ivanzhukov", "max42")
    def test_concat_tables_inside_link(self):
        with Clique(1) as clique:
            create("map_node", f"{self.tmp_path}/dir")
            create("link", f"{self.tmp_path}/link", attributes={"target_path": f"{self.tmp_path}/dir"})
            create("table", f"{self.tmp_path}/link/t1", attributes={"schema": [{"name": "i", "type": "int64"}]})
            create("table", f"{self.tmp_path}/link/t2", attributes={"schema": [{"name": "i", "type": "int64"}]})
            write_table(f"{self.tmp_path}/link/t1", [{"i": 0}])
            write_table(f"{self.tmp_path}/link/t2", [{"i": 1}])
            assert len(clique.make_query(f"select * from concatYtTablesRange('{self.tmp_path}/link')")) == 2

    @authors("ivanzhukov", "dakovalkov", "gudqeit")
    def test_system_clique(self):
        patch = {
            "yt": {
                "discovery": {
                    "version": 2
                }
            }
        }
        with Clique(3, config_patch=patch) as clique:
            instances = clique.get_active_instances()
            assert len(instances) == 3
            responses = []

            def get_clique_list(instance):
                clique_list = clique.make_direct_query(instance, "select * from system.clique")
                for item in clique_list:
                    assert item["self"] == (1 if str(instance) == item["job_id"] else 0)
                    del item["self"]
                return sorted(clique_list, key=lambda row: row["job_cookie"])

            for instance in instances:
                responses.append(get_clique_list(instance))
            assert len(responses[0]) == 3
            for node in responses[0]:
                assert "host" in node and "rpc_port" in node and "monitoring_port" in node
                assert "tcp_port" in node and "http_port" in node and "job_id" in node
                assert "start_time" in node and node["start_time"].startswith("20")
                assert node["clique_id"] == clique.get_clique_id()
                assert node["clique_incarnation"] == -1
            assert responses[0] == responses[1]
            assert responses[1] == responses[2]

            jobs = list(clique.op.get_running_jobs())
            assert len(jobs) == 3

            print_debug("Aborting job", jobs[0])
            abort_job(jobs[0])

            clique.wait_instance_count(3, unwanted_jobs=[jobs[0]], wait_discovery_sync=True)

            instances = clique.get_active_instances()
            assert len(instances) == 3
            responses2 = []
            for instance in instances:
                responses2.append(get_clique_list(instance))
            assert len(responses2[0]) == 3
            assert responses2[0] == responses2[1]
            assert responses2[1] == responses2[2]
            assert responses != responses2

    @authors("ivanzhukov", "a-dyu")
    def test_group_by_constant(self):
        with Clique(1) as clique:
            create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "i", "type": "int64"}]})
            write_table(f"{self.tmp_path}/t1", [{"i": 1}, {"i": 2}, {"i": 3}])
            assert clique.make_query(f"select i as res1, 90 as res2 from '{self.tmp_path}/t1' group by res1, res2") == [{"res1": 1, "res2": 90}, {"res1": 2, "res2": 90}, {"res1": 3, "res2": 90}]

    @authors("ivanzhukov", "dakovalkov")
    def test_ban_nodes(self):
        patch = {
            "yt": {
                "discovery": {
                    # Set big value to prevent node disappearing from discovery group.
                    "lease_timeout": 50000,
                }
            }
        }
        with Clique(2, config_patch=patch) as clique:
            time.sleep(1)
            old_instances = clique.get_active_instances()
            assert len(old_instances) == 2

            for instance in old_instances:
                assert len(clique.make_direct_query(instance, "select * from system.clique")) == 2

            jobs = list(clique.op.get_running_jobs())
            assert len(jobs) == 2
            abort_job(jobs[0])

            wait(lambda: clique.get_active_instance_count() == 3)

            time.sleep(1)

            instances = clique.get_active_instances()
            # One instance is dead, but still should be in discovery group.
            assert len(instances) == 3

            for instance in instances:
                if instance in old_instances:
                    # Avoid sending request to the dead instance.
                    continue

                wait(lambda: len(clique.make_direct_query(instance, "select * from system.clique")) == 2)

    @authors("ivanzhukov", "gudqeit")
    def test_ban_user_name(self):
        patch = {
            "yt": {
                "user_name_blacklist": "robot-.*",
                "user_name_whitelist": "robot-walker|gudqeit",
            }
        }
        with Clique(1, config_patch=patch) as clique:
            assert clique.make_query("select 1", user="gudqeit", full_response=True).status_code == 200
            assert clique.make_query("select 1", user="robot-walker", full_response=True).status_code == 200
            assert clique.make_query("select 1", user="robot-gudqeit", full_response=True).status_code == 403

        patch = {
            "yt": {
                "user_name_whitelist": "gudqeit",
            }
        }
        with Clique(1, config_patch=patch) as clique:
            assert clique.make_query("select 1", user="whoever", full_response=True).status_code == 200

        patch = {
            "yt": {
                "user_name_blacklist": "robot-.*",
            }
        }
        with Clique(1, config_patch=patch) as clique:
            assert clique.make_query("select 1", user="robot-gudqeit", full_response=True).status_code == 403

    @authors("ivanzhukov", "dakovalkov")
    def test_gossip_timeout(self):
        patch = {
            "yt": {
                "discovery": {
                    "lease_timeout": 10000,
                },
                "control_invoker_checker": {
                    # Disable control invoker checker to prevent instance from core dump.
                    "enabled": False,
                },
            },
        }
        with Clique(2, config_patch=patch) as clique:
            instances = clique.get_active_instances()
            assert len(instances) == 2
            wait(lambda: len(clique.make_direct_query(instances[0], "select * from system.clique")) == 2)

            # Set timeout because clique with hanged control invoker can never respond.
            try:
                clique.make_direct_query(
                    instances[1],
                    "select 1",
                    settings={"chyt.testing.hang_control_invoker": 1},
                    timeout=0.1)
            # 🔥 This is fine 🔥, just ignore timeout.
            except requests.exceptions.ReadTimeout:
                pass

            # First instance should figure out that second one is not responding.
            wait(lambda: len(clique.make_direct_query(instances[0], "select * from system.clique")) == 1)
            # But it is not dead completely, cypress node should exist.
            assert clique.get_active_instances() == instances
            # Abort job because it will never finish gracefully.
            abort_job(str(instances[1]))

    @authors("ivanzhukov", "dakovalkov")
    def test_control_invoker_checker(self):
        patch = {
            "yt": {
                "control_invoker_checker": {
                    # Speed up the test
                    "period": 500,
                    "timeout": 250,
                },
            },
        }
        with Clique(1, config_patch=patch, max_failed_job_count=2) as clique:
            instances = clique.get_active_instances()
            assert len(instances) == 1
            assert clique.op.get_job_count("failed") == 0

            # Set timeout because clique with hanged control invoker can never response.
            try:
                clique.make_direct_query(
                    instances[0],
                    "select 1",
                    settings={"chyt.testing.hang_control_invoker": 1},
                    timeout=0.1)
            except requests.exceptions.ReadTimeout:
                pass

            # Wait for instance core dump.
            wait(lambda: clique.op.get_job_count("failed") == 1)

    @authors("ivanzhukov", "dakovalkov")
    def test_single_interrupt(self):
        lock_path = f"{self.tmp_path}/single_interrupt_leader_lock"
        patch = {
            "graceful_interruption_delay": 5000,
            "yt": {"election_manager": {"lock_path": lock_path}},
        }
        with Clique(1, max_failed_job_count=2, config_patch=patch) as clique:
            instances = clique.get_active_instances()
            assert len(instances) == 1

            wait(lambda: get(lock_path + "/@locks/0/state", default=None) == "acquired")
            clique.op.suspend()
            self._signal_instance(instances[0].attributes["pid"], signal.SIGINT)

            wait(lambda: clique.make_direct_query(
                instances[0], "select 1", full_response=True).status_code == 301)
            wait(lambda: get(lock_path + "/@locks") == [], timeout=20)
            wait(lambda: len(clique.get_active_instances()) == 0)

            def check_instance_unavailable():
                try:
                    clique.make_direct_query(instances[0], "select 1", full_response=True)
                except YtError as error:
                    return error.contains_code(InstanceUnavailableCode)
                return False

            wait(check_instance_unavailable)

            clique.op.resume()
            clique.wait_instance_count(1, unwanted_jobs=instances)

            new_instances = clique.get_active_instances()
            assert len(new_instances) == 1
            assert new_instances != instances

    @authors("ivanzhukov", "dakovalkov")
    def test_double_interrupt(self):
        patch = {
            "graceful_interruption_delay": 10000,
        }
        with Clique(1, max_failed_job_count=2, config_patch=patch) as clique:
            instances = clique.get_active_instances()
            assert len(instances) == 1
            pid = instances[0].attributes["pid"]

            clique.op.suspend()
            self._signal_instance(pid, signal.SIGINT)

            wait(lambda: len(clique.get_active_instances()) == 0)
            assert clique.make_direct_query(instances[0], "select 1", full_response=True).status_code == 301

            self._signal_instance(pid, signal.SIGINT)
            time.sleep(1)
            with raises_yt_error(code=InstanceUnavailableCode):
                clique.make_direct_query(instances[0], "select 1")

            clique.op.resume()
            clique.wait_instance_count(1, unwanted_jobs=instances)

            new_instances = clique.get_active_instances()
            assert len(new_instances) == 1
            assert new_instances != instances

    @authors("ivanzhukov", "dakovalkov")
    def test_long_query_interrupt(self):
        patch = {
            "graceful_interruption_delay": 0,
        }
        with Clique(1, max_failed_job_count=2, config_patch=patch) as clique:
            instances = clique.get_active_instances()
            assert len(instances) == 1

            def signal_job_later():
                wait(lambda: clique.get_orchid(instances[0], "/queries/running_queries"))
                self._signal_instance(instances[0].attributes["pid"], signal.SIGINT)
                print_debug("SIGINT sent to the job")

            signal_thread = threading.Thread(target=signal_job_later)
            signal_thread.start()

            assert clique.make_direct_query(instances[0], "select sleep(3)") == [{"sleep(3)": 0}]

            def check_instance_stopped():
                try:
                    clique.make_direct_query(instances[0], "select 1")
                    raise YtError("Query completed without exception")
                except YtError as e:
                    return e.contains_code(InstanceUnavailableCode)

            clique.op.suspend()

            wait(check_instance_stopped, iter=10, sleep_backoff=0.2)

            clique.op.resume()
            clique.wait_instance_count(1, unwanted_jobs=instances)

            new_instances = clique.get_active_instances()
            assert len(new_instances) == 1
            assert new_instances != instances

    @authors("ivanzhukov", "dakovalkov")
    def test_convert_yson(self):
        create(
            "table",
            f"{self.tmp_path}/table",
            attributes={"schema": [{"name": "i", "type": "any"}, {"name": "fmt", "type": "string"}]},
        )
        value1 = 1
        value2 = [1, 2]
        value3 = {"key": "value"}
        write_table(
            f"{self.tmp_path}/table",
            [
                {"i": value1, "fmt": "binary"},
                {"i": value2, "fmt": "pretty"},
                {"i": value3, "fmt": "text"},
                {"i": None, "fmt": "text"},
            ],
        )
        with Clique(1) as clique:
            value = {"key": [1, 2]}
            func = "ConvertYson('" + yson.dumps(value, yson_format="text").decode() + "', 'pretty')"
            assert clique.make_query("select " + func) == [{func: yson.dumps(value, yson_format="pretty").decode()}]
            func = "ConvertYson(NULL, 'text')"
            assert clique.make_query("select " + func) == [{func: None}]
            func = "ConvertYson(i, 'text')"
            assert clique.make_query("select " + func + f' from "{self.tmp_path}/table"') == [
                {func: yson.dumps(value1, yson_format="text").decode()},
                {func: yson.dumps(value2, yson_format="text").decode()},
                {func: yson.dumps(value3, yson_format="text").decode()},
                {func: None},
            ]
            func = "ConvertYson(i, fmt)"
            assert clique.make_query("select " + func + f' from "{self.tmp_path}/table"') == [
                {func: yson.dumps(value1, yson_format="binary").decode()},
                {func: yson.dumps(value2, yson_format="pretty").decode()},
                {func: yson.dumps(value3, yson_format="text").decode()},
                {func: None},
            ]
            with raises_yt_error(code=QueryFailedError):
                clique.make_query("select ConvertYson('{key=[1;2]}', NULL)")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query("select ConvertYson('{key=[1;2]}', 'xxx')")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query("select ConvertYson('{{{{', 'binary')")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query("select ConvertYson(1, 'text')")

    @authors("ivanzhukov", "dakovalkov")
    def test_unescaped_yson(self):
        create(
            "table",
            f"{self.tmp_path}/table",
            attributes={"schema": [{"name": "i", "type": "any"}, {"name": "fmt", "type": "string"}]},
        )

        value1 = ["test", "АБВГДЕЖЗИЙКЛМНОПРСТУФХЦЧШЩЪЫЬЭЮЯ\nабвгдежзийклмнопрстуфхцчшщъыьэюя\n"]
        # yson.dumps does not support our unescaped formats, so hard code it :(
        value1_dumped = '["test";"АБВГДЕЖЗИЙКЛМНОПРСТУФХЦЧШЩЪЫЬЭЮЯ\\nабвгдежзийклмнопрстуфхцчшщъыьэюя\\n";]'.encode()
        assert yson.loads(value1_dumped) == value1
        assert yson.dumps(value1, 'text') != value1_dumped

        value2 = {"key": "\\знач\rение\""}
        value2_dumped = ('{\n' + '    "key" = "\\\\знач\\rение\\\"";\n' + '}').encode()
        assert yson.loads(value2_dumped) == value2
        assert yson.dumps(value2, 'pretty') != value2_dumped

        write_table(
            f"{self.tmp_path}/table",
            [
                {"i": value1, "fmt": "unescaped_text"},
                {"i": value2, "fmt": "unescaped_pretty"},
                {"i": None, "fmt": "unescaped_text"},
            ],
        )
        with Clique(1) as clique:
            result = clique.make_query(f'''select ConvertYson(i, fmt) as a from "{self.tmp_path}/table" ''')
            for row in result:
                if row["a"] is not None:
                    row["a"] = row["a"].encode('utf-8')

            assert result == [
                {"a": value1_dumped},
                {"a": value2_dumped},
                {"a": None},
            ]

    @authors("ivanzhukov", "dakovalkov")
    def test_reject_request(self):
        with Clique(1) as clique:
            instance = clique.get_active_instances()[0]

            host = instance.attributes["host"]
            port = instance.attributes["http_port"]
            query_id = parts_to_uuid(random.randint(0, 2 ** 64 - 1), random.randint(0, 2 ** 64 - 1))

            result = requests.post(
                "http://{}:{}/query?query_id={}".format(host, port, query_id),
                data="select 1",
                headers={"X-ClickHouse-User": "root", "X-Yt-Request-Id": query_id, "X-Clique-Id": "wrong-id"},
            )
            print_debug(result.content)
            assert result.status_code == 301

            result = requests.post(
                "http://{}:{}/query?query_id={}".format(host, port, query_id),
                data="select 1",
                headers={"X-ClickHouse-User": "root", "X-Yt-Request-Id": query_id, "X-Clique-Id": clique.op.id},
            )
            print_debug(result.content)
            assert result.status_code == 200

            self._signal_instance(instance.attributes["pid"], signal.SIGINT)

            def signaled():
                result = requests.post(
                    "http://{}:{}/query?query_id={}".format(host, port, query_id),
                    data="select 1",
                    headers={"X-ClickHouse-User": "root", "X-Yt-Request-Id": query_id, "X-Clique-Id": clique.op.id},
                )
                print_debug(result.content)
                return result.status_code == 301

            wait(signaled)

    @authors("ivanzhukov", "dakovalkov")
    def test_exists_table(self):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64"}]})
        with Clique(1) as clique:
            assert clique.make_query(f'exists table "{self.tmp_path}/t1"') == [{"result": 1}]
            # Table doesn't exist.
            assert clique.make_query(f'exists table "{self.tmp_path}/t123456"') == [{"result": 0}]
            # Not a table.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query('exists table "//sys"')

    @authors("ivanzhukov", "dakovalkov", "buyval01")
    def test_date_types(self):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "datetime", "type": "datetime"},
                    {"name": "datetime64", "type": "datetime64"},
                    {"name": "date", "type": "date"},
                    {"name": "date32", "type": "date32"},
                    {"name": "timestamp", "type": "timestamp"},
                    {"name": "timestamp64", "type": "timestamp64"},
                    {"name": "interval_", "type": "interval"},
                    {"name": "interval64_", "type": "interval64"},
                ]
            },
        )
        write_table(
            f"{self.tmp_path}/t1",
            [
                {
                    "datetime": 1,
                    "datetime64": -1,
                    "date": 2,
                    "date32": -2,
                    "timestamp": 3,
                    "timestamp64": -3,
                    "interval_": 4,
                    "interval64_": -4,
                },
            ],
        )
        with Clique(1) as clique:
            assert get_schema_from_description(clique.make_query(f'describe "{self.tmp_path}/t1"')) == [
                {"name": "datetime", "type": "Nullable(DateTime)"},
                {"name": "datetime64", "type": "Nullable(DateTime64(0))"},
                {"name": "date", "type": "Nullable(Date)"},
                {"name": "date32", "type": "Nullable(Date32)"},
                {"name": "timestamp", "type": "Nullable(DateTime64(6))"},
                {"name": "timestamp64", "type": "Nullable(DateTime64(6))"},
                {"name": "interval_", "type": "Nullable(IntervalMicrosecond)"},
                {"name": "interval64_", "type": "Nullable(IntervalMicrosecond)"},
            ]
            assert clique.make_query(
                "select "
                "toTimeZone(datetime, 'UTC') as datetime"
                ", toTimeZone(datetime64, 'UTC') as datetime64"
                ", date"
                ", date32"
                ", toTimeZone(timestamp, 'UTC') as timestamp"
                ", toTimeZone(timestamp64, 'UTC') as timestamp64"
                ", interval_"
                ", interval64_"
                f" from \"{self.tmp_path}/t1\""
            ) == [
                {
                    "datetime": "1970-01-01 00:00:01",
                    "datetime64": "1969-12-31 23:59:59",
                    "date": "1970-01-03",
                    "date32": "1969-12-30",
                    "timestamp": "1970-01-01 00:00:00.000003",
                    "timestamp64": "1969-12-31 23:59:59.999997",
                    "interval_": 4,
                    "interval64_": -4,
                }
            ]
            clique.make_query(f'create table "{self.tmp_path}/t2" engine YtTable() as select * from "{self.tmp_path}/t1"')
            assert get_schema_from_description(get(f"{self.tmp_path}/t2/@schema")) == [
                {"name": "datetime",    "type": "datetime"},
                {"name": "datetime64",  "type": "datetime64"},
                {"name": "date",        "type": "date"},
                {"name": "date32",      "type": "date32"},
                # Note: writing timestamp column back generates a column with timestamp64 type
                {"name": "timestamp",   "type": "timestamp64"},
                {"name": "timestamp64", "type": "timestamp64"},
                # Note: writing interval column back generates a column with interval64 type
                {"name": "interval_",   "type": "interval64"},
                {"name": "interval64_", "type": "interval64"},
            ]
            assert read_table(f"{self.tmp_path}/t1") == read_table(f"{self.tmp_path}/t2")

    DATE_MAX = 49673
    DATETIME_MAX = DATE_MAX * 86400
    TIMESTAMP_MAX = DATETIME_MAX * 1000000
    INTERVAL_MAX = TIMESTAMP_MAX
    INTERVAL_MIN = -TIMESTAMP_MAX
    DATE32_MAX = 53375808
    DATE32_MIN = -DATE32_MAX - 1
    DATETIME64_MAX = DATE32_MAX * 86400
    DATETIME64_MIN = DATE32_MIN * 86400
    TIMESTAMP64_MAX = DATETIME64_MAX * 1000000
    TIMESTAMP64_MIN = DATETIME64_MIN * 1000000
    INTERVAL64_MAX = TIMESTAMP64_MAX - TIMESTAMP64_MIN + 1
    INTERVAL64_MIN = -INTERVAL64_MAX

    @authors("ivanzhukov", "buyval01")
    def test_date_types_bounds(self):
        types = [
            "date",
            "date32",
            "datetime",
            "datetime64",
            "timestamp",
            "timestamp64",
            "interval",
            "interval64",
        ]
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [{"name": type, "type": type} for type in types],
            }
        )

        with Clique(1) as clique:
            query = f"insert into `{self.tmp_path}/t`({{}}) values ({{}})"

            def expect_error(type, value):
                with raises_yt_error(code=QueryFailedError):
                    clique.make_query(query.format(type, value))
                    # auxilary asserts if something went wrong to see what was inserted
                    rows = read_table(f"{self.tmp_path}/t")
                    assert len(rows) == 1
                    assert rows[-1][type] is None

            def expect_value_shrink(type, value):
                clique.make_query(query.format(type, value))
                rows = read_table(f"{self.tmp_path}/t")
                assert len(rows) == 1
                inserted_value = rows[0][type]
                assert abs(value) > abs(inserted_value)
                clique.make_query(f'truncate table  `{self.tmp_path}/t`')

            # Date in CH and YT is unsigned, so it has only upper bound
            expect_error("date", self.DATE_MAX)

            # The CH Data32 type has narrower value bounds than YT.
            # Anything outside these bounds is rounded up to them
            expect_value_shrink("date32", self.DATE32_MIN - 1)
            expect_value_shrink("date32", self.DATE32_MAX)

            # Datetime in CH and YT is unsigned, so it has only upper bound
            expect_error("datetime", self.DATETIME_MAX)

            expect_error("datetime64", self.DATETIME64_MIN - 1)
            expect_error("datetime64", self.DATETIME64_MAX)

            # YT timestamp is unsigned, but corresponding CH type is signed
            expect_error("timestamp", -1)
            expect_error("timestamp", self.TIMESTAMP_MAX)

            expect_error("timestamp64", self.TIMESTAMP64_MIN - 1)
            expect_error("timestamp64", self.TIMESTAMP64_MAX)

            expect_error("interval", self.INTERVAL_MIN)
            expect_error("interval", self.INTERVAL_MAX)

            expect_error("interval64", self.INTERVAL64_MIN)
            expect_error("interval64", self.INTERVAL64_MAX)

            # Сheck that inserting values that satisfy the boundary does not cause errors
            query = f"insert into `{self.tmp_path}/t` values ({{}})"
            # min values
            clique.make_query(query.format(', '.join(map(str, [
                0,
                self.DATE32_MIN,
                0,
                self.DATETIME64_MIN,
                0,
                self.TIMESTAMP64_MIN,
                self.INTERVAL_MIN + 1,
                self.INTERVAL64_MIN + 1,
            ]))))
            # max values
            clique.make_query(query.format(', '.join(map(str, [
                self.DATE_MAX - 1,
                self.DATE32_MAX - 1,
                self.DATETIME_MAX - 1,
                self.DATETIME64_MAX - 1,
                self.TIMESTAMP_MAX - 1,
                self.TIMESTAMP64_MAX - 1,
                self.INTERVAL_MAX - 1,
                self.INTERVAL64_MAX - 1,
            ]))))
            query = f"select * from '{self.tmp_path}/t'"
            assert clique.make_query_and_validate_read_row_count(query, exact=2)

    @authors("ivanzhukov", "a-dyu")
    def test_tz_dates(self):
        types = [
            {
                "name": "TzDate",
                "bytes": 2,
                "min": 0,
                "max": self.DATE_MAX - 1},
            {
                "name": "TzDatetime",
                "bytes": 4,
                "min": 0,
                "max": self.DATETIME_MAX - 1,
            },
            {
                "name": "TzTimestamp",
                "bytes": 8,
                "min": 0,
                "max": self.TIMESTAMP_MAX - 1,
            },
            {
                "name": "TzDate32",
                "bytes": 4,
                "min": -25567,
                "max": 47482,
            },
            {
                "name": "TzDatetime64",
                "bytes": 8,
                "min": self.DATETIME64_MIN,
                "max": self.DATETIME64_MAX - 1,
            },
            {
                "name": "TzTimestamp64",
                "bytes": 8,
                "min": self.TIMESTAMP64_MIN,
                "max": self.TIMESTAMP64_MAX - 1,
            },
        ]
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [{"name": t["name"], "type": t["name"]} for t in types],
                "optimize_for": "lookup",
            },
        )

        def timestamp_to_tz(timestamp, zone, t):
            signed = t["min"] < 0
            timestamp_bytes = bytearray(timestamp.to_bytes(t["bytes"], byteorder="big", signed=signed))
            if signed:
                timestamp_bytes[0] ^= 0x80
            zone_bytes = zone.to_bytes(2, byteorder="big", signed=False)
            return bytes(timestamp_bytes) + zone_bytes

        tzEuropeMoscow = 1
        arr = []
        arr.append({t["name"]: timestamp_to_tz(t["min"], tzEuropeMoscow, t) for t in types})
        arr.append({t["name"]: timestamp_to_tz(1, tzEuropeMoscow, t) for t in types})
        arr.append({t["name"]: timestamp_to_tz(t["max"], tzEuropeMoscow, t) for t in types})

        expected = [
            {
                "TzDate": "1970-01-01",
                "TzDatetime": "1970-01-01 03:00:00",
                "TzTimestamp": "1970-01-01 03:00:00.000000",
                "TzDate32": "1900-01-01",
                "TzDatetime64": "1900-01-01 00:00:00",
                "TzTimestamp64": "1900-01-01 00:00:00.000000",
            },
            {
                "TzDate": "1970-01-02",
                "TzDatetime": "1970-01-01 03:00:01",
                "TzTimestamp": "1970-01-01 03:00:00.000001",
                "TzDate32": "1970-01-02",
                "TzDatetime64": "1970-01-01 03:00:01",
                "TzTimestamp64": "1970-01-01 03:00:00.000001",
            },
            {
                "TzDate": "2105-12-31",
                "TzDate32": "2100-01-01",
                "TzDatetime": "2106-01-01 02:59:59",
                "TzDatetime64": "2299-12-31 23:59:59",
                "TzTimestamp": "2106-01-01 02:59:59.999999",
                "TzTimestamp64": "2299-12-31 23:59:59.999999",
            },
        ]

        write_table(f"{self.tmp_path}/t", arr)
        with Clique(1) as clique:
            assert clique.make_query(f"select * from `{self.tmp_path}/t`") == expected

            clique.make_query(f"insert into `<append=%false>{self.tmp_path}/t` select * from `{self.tmp_path}/t`")

            assert clique.make_query(f"select * from `{self.tmp_path}/t`") == expected

            clique.make_query(f"create table `{self.tmp_path}/t1` engine=YtTable() as select * from `{self.tmp_path}/t`")

            assert clique.make_query(f"select * from `{self.tmp_path}/t1`") == expected

    @authors("ivanzhukov", "dakovalkov")
    def test_yson_extract(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "any"}]})
        write_table(f"{self.tmp_path}/t", [{"a": {"a": {"b": "val", "c": 12}}}])

        with Clique(1) as clique:
            assert clique.make_query("select YSONHas('{a=5;b=6}', 'a') as a") == [{"a": 1}]
            assert clique.make_query("select YSONHas('{a=5;b=6}', 'c') as a") == [{"a": 0}]
            assert clique.make_query("select YSONHas('{a=5;b=[5; 4; 3]}', 'b', 1) as a") == [{"a": 1}]

            assert clique.make_query("select YSONLength('{a=5;b=6}') as a") == [{"a": 2}]
            assert clique.make_query("select YSONLength('{a=5;b=[5; 4; 3]}', 'b') as a") == [{"a": 3}]

            assert clique.make_query("select YSONKey('{a=5;b={c=4}}', 'b', 'c') as a") == [{"a": "c"}]

            assert clique.make_query("select YSONType('{a=5}') as a") == [{"a": "Object"}]
            assert clique.make_query("select YSONType('[1; 3; 4]') as a") == [{"a": "Array"}]
            assert clique.make_query("select YSONType('{a=5;b=4}', 'b') as a") == [{"a": "Int64"}]

            assert clique.make_query("select YSONExtractInt('{a=5;b=[5; 4; 3]}', 'b', 1) as a") == [{"a": 5}]

            assert clique.make_query("select YSONExtractUInt('{a=5;b=[5; 4; 3]}', 'b', 1) as a") == [{"a": 5}]

            assert clique.make_query("select YSONExtractFloat('[1; 2; 4.4]', 3) as a") == [{"a": 4.4}]

            assert clique.make_query("select YSONExtractBool('[%true; %false]', 1) as a") == [{"a": 1}]
            assert clique.make_query("select YSONExtractBool('[%true; %false]', 2) as a") == [{"a": 0}]

            assert clique.make_query("select YSONExtractString('[true; false]', 1) as a") == [{"a": "true"}]
            assert clique.make_query("select YSONExtractString('{a=true; b=false}', 'b') as a") == [{"a": "false"}]
            assert clique.make_query("select YSONExtractString('{a=#}', 'a') as a") == [{"a": ""}]

            assert clique.make_query("select YSONExtract('{a=5;b=[5; 4; 3]}', 'b', 'Array(Int64)') as a") == [
                {"a": [5, 4, 3]}
            ]

            assert sorted(
                clique.make_query("select YSONExtractKeysAndValues('[{a=5};{a=5;b=6;c=10}]', 2, 'Int8') as a")[0]["a"]
            ) == [["a", 5], ["b", 6], ["c", 10]]

            assert yson.loads(clique.make_query("select YSONExtractRaw('[{a=5};{a=5;b=6;c=10}]', 2) as a")
                              [0]["a"].encode()) == {
                "a": 5,
                "b": 6,
                "c": 10,
            }

            assert clique.make_query(f"select YSONExtractString(a, 'a', 'c') as v from '{self.tmp_path}/t'") == [{"v": "12"}]
            assert clique.make_query(f"select YSONExtractString(YSONExtractRaw(a, 'a'), 'b') as v from '{self.tmp_path}/t'") == [{"v": "val"}]

    @authors("ivanzhukov", "dakovalkov")
    def test_yson_extract_invalid(self):
        with Clique(1) as clique:
            assert clique.make_query("select YSONLength('{a=5;b=6}', 'invalid_key') as a") == [{"a": 0}]
            assert clique.make_query("select YSONKey('{a=5;b={c=4}}', 'b', 'c', 'invalid_key') as a") == [{"a": ""}]
            assert clique.make_query("select YSONType('{a=5}', 'invalid_key') as a") == [{"a": "Null"}]
            assert clique.make_query("select YSONExtractInt('{a=5;b=[5; 4; 3]}', 'b', 100500) as a") == [{"a": 0}]
            assert clique.make_query("select YSONExtractUInt('{a=5;b=[5; 4; 3]}', 'b', -100500) as a") == [{"a": 0}]
            assert clique.make_query("select YSONExtractFloat('[1; 2; 4.4]', 42) as a") == [{"a": 0.0}]
            assert clique.make_query("select YSONExtractBool('[%true; %false]', 10) as a") == [{"a": 0}]
            assert clique.make_query("select YSONExtractString('[true; false]', 10) as a") == [{"a": ""}]
            assert clique.make_query("select YSONExtractString('{a=true; b=false}', 'invalid_key') as a") == [{"a": ""}]
            assert clique.make_query("select YSONExtract('{a=5;b=[5; 4; 3]}', 'invalid_key', 'Array(Int64)') as a") == [
                {"a": []}
            ]
            assert (
                clique.make_query("select YSONExtractKeysAndValues('[{a=5};{a=5;b=6;c=10}]', 2, 10, 'Int8') as a")[0][
                    "a"
                ]
                == []
            )
            assert clique.make_query("select YSONExtractRaw('[{a=5};{a=5;b=6;c=10}]', 2, 1) as a") == [{"a": ""}]

            assert clique.make_query("select YSONExtractString('{Invalid_YSON') as a") == [{"a": ""}]

    @authors("ivanzhukov", "max42")
    def test_old_chunk_schema(self):
        # CHYT-256.
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64"}]})
        create(
            "table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "a", "type": "int64"}, {"name": "b", "type": "int64"}]}
        )
        write_table(f"{self.tmp_path}/t1", [{"a": 1}])
        merge(in_=[f"{self.tmp_path}/t1"], out=f"{self.tmp_path}/t2", mode="ordered")

        with Clique(1) as clique:
            assert clique.make_query(f'select b from "{self.tmp_path}/t2"') == [{"b": None}]

    @authors("ivanzhukov", "max42")
    def test_nothing(self):
        with Clique(5):
            pass

    @authors("ivanzhukov", "max42")
    def test_any_empty_result(self):
        # CHYT-338, CHYT-246.
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ]
            },
        )
        write_table(f"{self.tmp_path}/t", [{"key": 1, "value": "a"}])

        with Clique(1) as clique:
            assert clique.make_query(f"select any(value) from `{self.tmp_path}/t` where key = 2") == [{"any(value)": None}]

    @authors("ivanzhukov", "max42")
    def test_constants(self):
        # CHYT-400.
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={"schema": [{"name": "key", "type": "int64"}, {"name": "value", "type": "string"}]},
        )
        write_table(f"{self.tmp_path}/t", [{"key": 1, "value": "a"}])

        with Clique(1) as clique:
            assert clique.make_query(f"select 1 from `{self.tmp_path}/t`") == [{"1": 1}]

    @authors("ivanzhukov", "max42")
    def test_group_by(self):
        # CHYT-401.
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={"schema": [{"name": "key", "type": "int64"}, {"name": "value", "type": "int64"}]},
        )
        write_table(
            f"{self.tmp_path}/t", [{"key": 1, "value": 3}, {"key": 2, "value": 1}, {"key": 1, "value": 2}, {"key": 2, "value": 5}]
        )

        with Clique(1) as clique:
            assert clique.make_query(f"select key, min(value), max(value) from `{self.tmp_path}/t` group by key order by key") == [
                {"key": 1, "min(value)": 2, "max(value)": 3},
                {"key": 2, "min(value)": 1, "max(value)": 5},
            ]

    @authors("ivanzhukov", "dakovalkov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_virtual_columns(self, optimize_for):
        for i in range(4):
            table_path = f"{self.tmp_path}/t{{}}".format(i)
            create(
                "table",
                table_path,
                attributes={
                    "schema": [
                        {"name": "key", "type": "int64", "sort_order": "ascending"},
                    ],
                    "optimize_for": optimize_for,
                },
            )
            write_table(
                table_path, [{"key": i}]
            )

        with Clique(1) as clique:
            # Virtual columns are not visible via 'select *' and 'describe'.
            assert clique.make_query(f"select * from `{self.tmp_path}/t0`") == [{"key": 0}]
            query = f"select * from concatYtTables('{self.tmp_path}/t0', '{self.tmp_path}/t1', '{self.tmp_path}/t2', '{self.tmp_path}/t3') order by key"
            assert clique.make_query(query) == [{"key": index} for index in range(4)]
            assert len(clique.make_query(f"describe `{self.tmp_path}/t0`")) == 1
            assert len(clique.make_query(f"describe concatYtTables('{self.tmp_path}/t0', '{self.tmp_path}/t1')")) == 1

            def get_table_virtual_values(index):
                return {
                    "$table_index": index,
                    "$table_path": f"{self.tmp_path}/t{{}}".format(index),
                    "$table_name": "t{}".format(index),
                }

            def get_table_content(index):
                result = get_table_virtual_values(index)
                result["key"] = index
                return result

            query = f"select *, $table_index, $table_path, $table_name from `{self.tmp_path}/t0`"
            assert clique.make_query(query) == [get_table_content(0)]
            query = f'''
                select *, $table_index, $table_path, $table_name
                from concatYtTables('{self.tmp_path}/t0', '{self.tmp_path}/t1', '{self.tmp_path}/t2', '{self.tmp_path}/t3') order by key
            '''
            assert clique.make_query(query) == [get_table_content(index) for index in range(4)]

            # Select only virtual values.
            query = f'''
                select $table_index, $table_path, $table_name
                from concatYtTables('{self.tmp_path}/t0', '{self.tmp_path}/t1', '{self.tmp_path}/t2', '{self.tmp_path}/t3') order by key
            '''
            assert clique.make_query(query) == [get_table_virtual_values(index) for index in range(4)]

            # Join on virtual column.
            # XXX(dakovalkov): this does not work (https://github.com/ClickHouse/ClickHouse/issues/17860).
            # query = '''
            #     select * from concatYtTables("//tmp/t0", "//tmp/t1") as a
            #     global join "//tmp/t2" as b
            #     using $table_index
            # '''
            # assert sorted(clique.make_query(query)) == [
            #     {"key": 0, "b.key": 2},
            # ]

            query = f'''
                select * from concatYtTables("{self.tmp_path}/t0", "{self.tmp_path}/t1") as a
                global join (select *, $table_index from concatYtTables("{self.tmp_path}/t2", "{self.tmp_path}/t3")) as b
                using $table_index order by key
            '''
            # TODO(buyval01): 24.8 CH QueryAnalyzer resolve asterisk matcher including virtual column
            assert clique.make_query(query) == [
                {"$table_index": 0, "key": 0, "b.key": 2},
                {"$table_index": 1, "key": 1, "b.key": 3},
            ]

            # TODO(dakovalkov): This should not work since virtual columns are not key columns,
            # but the error is strange.
            # query = '''
            #     select * from concatYtTables("//tmp/t0", "//tmp/t1") as a
            #     join concatYtTables("//tmp/t2", "//tmp/t3") as b
            #     using $table_index
            # '''
            # assert sorted(clique.make_query(query)) == [
            #     {"key": 0, "b.key": 2},
            #     {"key": 1, "b.key": 3},
            # ]

    @authors("ivanzhukov", "dakovalkov")
    @pytest.mark.skipif(True, reason="Virtual columns are not supported in dynamic tables (CHYT-506)")
    def test_virtual_columns_in_dynamic_tables(self):
        for i in range(2):
            table_path = f"{self.tmp_path}/dt{{}}".format(i)
            create(
                "table",
                table_path,
                attributes={
                    "dynamic": True,
                    "schema": [
                        {"name": "key", "type": "int64", "sort_order": "ascending"},
                        {"name": "value", "type": "int64"},
                    ],
                    "enable_dynamic_store_read": True,
                    "dynamic_store_auto_flush_period": yson.YsonEntity(),
                },
            )
            sync_mount_table(table_path)
            insert_rows(table_path, [{"key": i, "value": i + 10}])

        with Clique(1) as clique:
            def get_table_virtual_values(index):
                return {
                    "$table_index": index,
                    "$table_path": f"{self.tmp_path}/dt{{}}".format(index),
                    "$table_name": "dt{}".format(index),
                }

            def get_table_content(index):
                result = get_table_virtual_values(index)
                result["key"] = index
                result["value"] = index + 10
                return result

            assert clique.make_query(f"select * from `{self.tmp_path}/dt0`") == [{"key": 0, "value": 10}]

            query = f"select *, $table_index, $table_path, $table_name from `{self.tmp_path}/dt0`"
            assert clique.make_query(query) == [get_table_content(0)]

            query = f'''
                select *, $table_index, $table_path, $table_name
                from concatYtTables("{self.tmp_path}/dt0", "{self.tmp_path}/dt1")
            '''
            assert sorted(clique.make_query(query)) == [get_table_content(index) for index in range(2)]

            query = f'''
                select $table_index, $table_path, $table_name
                from concatYtTables("{self.tmp_path}/dt0", "{self.tmp_path}/dt1")
            '''
            assert sorted(clique.make_query(query)) == [get_table_virtual_values(index) for index in range(2)]

    @authors("ivanzhukov", "dakovalkov")
    def test_virtual_column_index(self):
        rows_per_table = 10
        table_data = []

        for i in range(4):
            table_path = f"{self.tmp_path}/t{{}}".format(i)
            create(
                "table",
                table_path,
                attributes={
                    "schema": [
                        {"name": "key", "type": "int64"},
                        {"name": "subkey", "type": "int64"},
                    ],
                },
            )
            rows = [{"key": i, "subkey": j} for j in range(0, rows_per_table)]
            write_table(table_path, rows)
            table_data.append(rows)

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
            # Simple.
            query = f"select * from concatYtTablesRange('{self.tmp_path}') where $table_index = 2 order by (key, subkey)"
            assert clique.make_query_and_validate_read_row_count(query, exact=(1 * rows_per_table)) == \
                   table_data[2]

            # Non-monotonic transformation.
            query = f"select * from concatYtTablesRange('{self.tmp_path}') where $table_index % 2 = 0 order by (key, subkey)"
            assert clique.make_query_and_validate_read_row_count(query, exact=(2 * rows_per_table)) == \
                   table_data[0] + table_data[2]

            # Several expressions.
            query = f"""
            select * from concatYtTablesRange('{self.tmp_path}')
            where $table_index = 0 or $table_name = 't1' or $table_path = '{self.tmp_path}/t2' order by (key, subkey)
            """
            assert clique.make_query_and_validate_read_row_count(query, exact=(3 * rows_per_table)) == \
                   table_data[0] + table_data[1] + table_data[2]

            # Non-monotonic transformation + $table_index check.
            query = f"""
            select *, $table_index from concatYtTablesRange('{self.tmp_path}')
            where endsWith($table_path, '1') order by (key, subkey)
            """
            assert clique.make_query_and_validate_read_row_count(query, exact=(1 * rows_per_table)) == \
                   [{"key": 1, "$table_index": 1, "subkey": i} for i in range(0, rows_per_table)]

    @authors("ivanzhukov", "dakovalkov")
    def test_user_agent_blacklist(self):
        patch = {
            "yt": {
                "user_agent_blacklist": ["banned_user_agent"],
            },
        }
        with Clique(1, config_patch=patch) as clique:
            assert clique.make_query("select 1 as a") == [{"a": 1}]

            with raises_yt_error(code=QueryFailedError):
                clique.make_query("select 1 as a", headers={"User-Agent": "banned_user_agent"})

    @authors("ivanzhukov", "dakovalkov")
    def test_result_limits(self):
        create("table", f"{self.tmp_path}/t_in", attributes={"schema": [{"name": "a", "type": "int64"}]})
        create("table", f"{self.tmp_path}/t_out", attributes={"schema": [{"name": "a", "type": "int64"}]})

        # Create several chunks because result limits are block-based.
        row_count = 5
        for i in range(row_count):
            write_table(f"<append=%true>{self.tmp_path}/t_in", [{"a": i}])

        with Clique(1) as clique:
            select_query = f'select * from "{self.tmp_path}/t_in"'
            insert_query = f'insert into "<append=%false>{self.tmp_path}/t_out" ' + select_query

            def check_with_castom_settings(settings):
                # CH adds +1 to the result limits, so it actually can return 2 rows if the limit is 1.
                assert 1 <= len(clique.make_query(select_query, settings=settings)) <= 2
                # Limits should not be applied for 'insert' queries.
                clique.make_query(insert_query, settings=settings)
                assert get(f"{self.tmp_path}/t_out/@row_count") == row_count

            check_with_castom_settings({"max_result_rows": 1, "result_overflow_mode": "break"})
            check_with_castom_settings({"max_result_bytes": 1, "result_overflow_mode": "break"})

    @authors("ivanzhukov", "gudqeit")
    def test_query_sampling(self):
        patch = {
            "yt": {
                "query_sampling": {
                    "query_sampling_rate": 0,
                    "user_agent_regexp": "some_user_agent"
                }
            }
        }
        with Clique(1, config_patch=patch) as clique:
            assert clique.make_query("select 1 as a") == [{"a": 1}]

            with raises_yt_error(code=QueryFailedError):
                clique.make_query("select 1 as a", headers={"User-Agent": "some_user_agent"})

    @authors("ivanzhukov", "dakovalkov")
    def test_health_checker(self):
        patch = {
            "yt": {
                "health_checker": {
                    "period": 100,
                    "queries": [
                        f"select * from `{self.tmp_path}/t`",
                    ],
                },
            },
        }

        with Clique(1, config_patch=patch) as clique:
            hc = clique.get_profiler_gauge("clickhouse/yt/health_checker/success")

            wait(lambda: hc.get() == 0)

            create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
            wait(lambda: hc.get() == 1)

            remove(f"{self.tmp_path}/t")
            wait(lambda: hc.get() == 0)

    @authors("ivanzhukov", "dakovalkov")
    def test_wait_end_of_query(self):
        with Clique(1) as clique:
            query = "select * from numbers({})"
            settings = {
                "wait_end_of_query": 1,
                "buffer_size": 1024 ** 2,
            }
            # NB: Should fail since buffer_size is exceeded and temporary data disk space limit is 128 Mb.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(query.format(1000 * 1000 * 1000), settings=settings, verbose=False)

    @authors("ivanzhukov", "dakovalkov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_reader_memory_manager(self, optimize_for):
        create("table", f"{self.tmp_path}/st", attributes={"schema": [{"name": "a", "type": "int64"}], "optimize_for": optimize_for})
        write_table(f"{self.tmp_path}/st", [{"a": 1}])

        sync_create_cells(1)
        create("table", f"{self.tmp_path}/dt1", attributes={
            "dynamic": True,
            "enable_dynamic_store_read": True,
            "optimize_for": optimize_for,
            "schema": [{"name": "a", "type": "int64"}],
            "dynamic_store_auto_flush_period": yson.YsonEntity(),
        })
        create("table", f"{self.tmp_path}/dt2", attributes={
            "dynamic": True,
            "enable_dynamic_store_read": True,
            "optimize_for": optimize_for,
            "schema": [{"name": "a", "type": "int64"}],
            "dynamic_store_auto_flush_period": yson.YsonEntity(),
        })
        sync_mount_table(f"{self.tmp_path}/dt1")
        sync_mount_table(f"{self.tmp_path}/dt2")
        insert_rows(f"{self.tmp_path}/dt1", [{"a": 1}])
        insert_rows(f"{self.tmp_path}/dt2", [{"a": 1}])

        # flush dynamic store.
        sync_unmount_table(f"{self.tmp_path}/dt2")
        sync_mount_table(f"{self.tmp_path}/dt2")

        with Clique(1) as clique:
            mem = clique.get_profiler_gauge("chunk_reader/memory/usage")

            assert clique.make_query(f'select * from "{self.tmp_path}/st"') == [{"a": 1}]
            assert clique.make_query(f'select * from "{self.tmp_path}/dt1"') == [{"a": 1}]
            assert clique.make_query(f'select * from "{self.tmp_path}/dt2"') == [{"a": 1}]

            wait(lambda: mem.get() == 0)

    @authors("ivanzhukov", "dakovalkov")
    def test_trivial_count(self):
        create("table", f"{self.tmp_path}/st1", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/st1", [{"a": 1}, {"a": 2}])

        create("table", f"{self.tmp_path}/st2", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/st2", [{"a": 1}])

        sync_create_cells(1)

        create("table", f"{self.tmp_path}/sorted_dt", attributes={
            "dynamic": True,
            "schema": [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "int64"},
            ],
            "enable_dynamic_store_read": True,
            "dynamic_store_auto_flush_period": yson.YsonEntity(),
        })
        sync_mount_table(f"{self.tmp_path}/sorted_dt")
        insert_rows(f"{self.tmp_path}/sorted_dt", [{"key": 1, "value": 1}])
        insert_rows(f"{self.tmp_path}/sorted_dt", [{"key": 1, "value": 2}])

        create("table", f"{self.tmp_path}/ordered_dt", attributes={
            "dynamic": True,
            "enable_dynamic_store_read": True,
            "schema": [{"name": "a", "type": "int64"}],
            "dynamic_store_auto_flush_period": yson.YsonEntity(),
        })
        sync_mount_table(f"{self.tmp_path}/ordered_dt")
        insert_rows(f"{self.tmp_path}/ordered_dt", [{"a": 1}])
        insert_rows(f"{self.tmp_path}/ordered_dt", [{"a": 1}])

        # TODO(dakovalkov): optimization only works with new analyzer.
        # Remove this patch when CH is updated to 24.8 and the dafault analyzer is changed.
        patch = {
            "clickhouse": {
                "settings": {
                    "allow_experimental_analyzer": 1
                }
            }
        }

        with Clique(1, config_patch=patch) as clique:
            query = f'select count() as cnt from "{self.tmp_path}/st1"'
            assert "Optimized trivial count" in clique.make_query(f'explain {query}')[-1]["explain"]
            assert clique.make_query(query) == [{"cnt": 2}]

            query = f'select count() as cnt from concatYtTables("{self.tmp_path}/st1", "{self.tmp_path}/st2")'
            assert "Optimized trivial count" in clique.make_query(f'explain {query}')[-1]["explain"]
            assert clique.make_query(query) == [{"cnt": 3}]

            query = f'select count() as cnt from "{self.tmp_path}/sorted_dt"'
            assert "Optimized trivial count" not in clique.make_query(f'explain {query}')[-1]["explain"]
            assert clique.make_query(query) == [{"cnt": 1}]

            query = f'select count() as cnt from "{self.tmp_path}/ordered_dt"'
            assert "Optimized trivial count" not in clique.make_query(f'explain {query}')[-1]["explain"]
            assert clique.make_query(query) == [{"cnt": 2}]

    @authors("ivanzhukov", "barykinni")
    def test_select_from_system_databases(self):
        with Clique(1, config_patch={"yt": {"database_directories": {"my_db": self.tmp_path}}}) as clique:
            assert len(clique.make_query("SELECT * FROM system.databases WHERE database='YT'")) != 0
            assert len(clique.make_query("SELECT * FROM system.databases WHERE database='my_db'")) != 0

    @authors("ivanzhukov", "barykinni")
    def test_yt_directory_database_common(self):
        root = f"{self.tmp_path}/root"
        create("map_node", root)
        create("table", root + "/my_table", attributes={"schema": [{"name": "a", "type": "string"}]})

        # Things we don't want to know about when working with "my_db" ("//tmp/root").
        create("map_node", f"{self.tmp_path}/uninteresting_root")
        create("table", f"{self.tmp_path}/uninteresting_root/uninteresting_table", attributes={"schema": [{"name": "a", "type": "string"}]})

        with Clique(1, config_patch={"yt": {"database_directories": {"my_db": root}}}) as clique:
            clique.make_query("INSERT INTO my_db.my_table VALUES ('abracadabra')")

            assert clique.make_query("SELECT a FROM my_db.my_table") == [{"a": "abracadabra"}]

            assert clique.make_query("SHOW TABLES FROM my_db") == [{"name": "my_table"}]

    @authors("ivanzhukov", "barykinni")
    def test_default_database(self):
        root = f"{self.tmp_path}/root"
        create("map_node", root)
        create("table", root + "/my_table", attributes={"schema": [{"name": "a", "type": "string"}]})

        with Clique(1, config_patch={"yt": {"database_directories": {"my_db": root}}}) as clique:
            # We didn't specify target table in the patch ({"yt": {"show_tables": {...}}})
            # therefore we expect an empty list from 'SHOW TABLES FROM YT'.
            assert clique.make_query("SHOW TABLES") == []

        with Clique(1, config_patch={"yt": {"database_directories": {"my_db": root}}, "clickhouse": {"default_database": "my_db"}}) as clique:
            # Now default database is my_db instead of YT.
            assert clique.make_query("SHOW TABLES") == [{"name": "my_table"}]

    @authors("ivanzhukov", "barykinni")
    def test_database_drop(self):
        root = f"{self.tmp_path}/root"
        create("map_node", root)
        create("table", root + "/my_table", attributes={"schema": [{"name": "a", "type": "string"}]})

        with Clique(1, config_patch={"yt": {"database_directories": {"my_db": root}}}) as clique:
            with raises_yt_error("Not enough privileges"):
                clique.make_query("DROP DATABASE my_db")

            with raises_yt_error("Not enough privileges"):
                clique.make_query("DETACH DATABASE my_db")

            # Check that the table hasn't disappeared.
            assert clique.make_query("SHOW TABLES FROM my_db") == [{"name": "my_table"}]

    @authors("ivanzhukov", "barykinni")
    def test_show_columns(self):
        create("table", f"{self.tmp_path}/my_table", attributes={"schema": [{"name": "a", "type": "string"}]})

        with Clique(1, config_patch={"yt": {"database_directories": {"my_db": self.tmp_path}, "show_tables": {"roots": [self.tmp_path]}}}) as clique:
            assert clique.make_query('SHOW COLUMNS FROM my_db.my_table')[0]["field"] == "a"
            assert clique.make_query(f'SHOW COLUMNS FROM "{self.tmp_path}/my_table"')[0]["field"] == "a"

    @authors("ivanzhukov", "barykinni")
    def test_yt_directory_database_tables_visibility(self):
        create("map_node", f"{self.tmp_path}/subdir")
        create("table", f"{self.tmp_path}/table1", attributes={"schema": [{"name": "a", "type": "string"}]})
        create("table", f"{self.tmp_path}/subdir/table2", attributes={"schema": [{"name": "a", "type": "string"}]})

        with Clique(1, config_patch={"yt": {"database_directories": {"my_db": self.tmp_path}}}) as clique:
            # Table2 should be invisible.
            assert clique.make_query("SHOW TABLES FROM my_db") == [{"name": "table1"}]

            with raises_yt_error(code=QueryFailedError):
                clique.make_query('SELECT 1 FROM my_db."subdir/table2"')

    @authors("ivanzhukov", "dakovalkov")
    def test_query_cache(self):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64"}]})
        create("table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "a", "type": "int64"}]})

        write_table(f"{self.tmp_path}/t1", [{"a": 1}])
        write_table(f"{self.tmp_path}/t2", [{"a": 2}])

        patch = {
            "clickhouse": {
                "settings": {
                    "use_query_cache": 1,
                    "query_cache_system_table_handling": "ignore",
                    "query_cache_min_query_duration": 0,
                    "query_cache_min_query_runs": 0,
                }
            }
        }

        with Clique(1, config_patch=patch) as clique:
            query = f'select * from "{self.tmp_path}/{{}}" as t'
            assert clique.make_query(query.format("t1")) == [{"a": 1}]
            # The query result is cached, so it should work even after the table is deleted.
            clique.make_query(f'drop table "{self.tmp_path}/t1"')
            assert clique.make_query(query.format("t1")) == [{"a": 1}]
            # Check that second queries are not cached.
            # They are the same for both queries, but read different data.
            assert clique.make_query(query.format("t2")) == [{"a": 2}]

    @authors("ivanzhukov", "buyval01")
    def test_select_from_subquery(self):
        # This test checks that secondary query headers are calculated correctly.
        # The new CH analyzer creates unique table aliases for analysis that override the original aliases.
        # This functionality is also applied when executing secondary queries.
        # As a result, the secondary query header and the actual result received by the initiator may have different aliases,
        # resulting in an execution error.
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 27}, {"a": 3}, {"a": 9}])
        write_table(f"<append=%true>{self.tmp_path}/t", [{"a": 25}, {"a": 125}, {"a": 5}])

        with Clique(3) as clique:
            query = f'select toString(t1.sub_res) as res from (select max(a) as sub_res from "{self.tmp_path}/t") as t1'
            assert clique.make_query(query) == [{"res": "125"}]
            query = ('select t1.val_sqrt as res from '
                     f'(select tt.a as val, t.a as val_sqrt from "{self.tmp_path}/t" t inner join (select * from "{self.tmp_path}/t") tt on t.a * t.a = tt.a) as t1 '
                     'order by (t1.val)')
            assert clique.make_query(query) == [{"res": 3}, {"res": 5}]

    @authors("ivanzhukov", "coteeq")
    def test_rls(self):
        with Clique(1) as clique:
            create_user("u")

            create(
                "table",
                f"{self.tmp_path}/t",
                attributes={
                    "schema": [
                        {"name": "key", "type": "int64"},
                        {"name": "value", "type": "string"}
                    ],
                    "inherit_acl": False,
                },
            )
            write_table(f"{self.tmp_path}/t", [{"key": 15, "value": "value2"}, {"key": 16, "value": "value3"}])

            acl = [
                make_rl_ace("u"),
                make_rl_ace("u", "key = 15"),
            ]
            set(f"{self.tmp_path}/t/@acl", acl)

            def make_query(query):
                return clique.make_query(query, user="u", settings={"chyt.omit_inaccessible_rows": 1})

            assert make_query(f'select * from "{self.tmp_path}/t"') == [{"key": 15, "value": "value2"}]
            assert make_query(f'select key from "{self.tmp_path}/t"') == [{"key": 15}]
            assert make_query(f'select count(key) as cnt from "{self.tmp_path}/t"') == [{"cnt": 1}]
            assert make_query(f'select count() as cnt from "{self.tmp_path}/t"') == [{"cnt": 1}]

            with raises_yt_error("Cannot use ranges with \\\"row_index\\\""):
                make_query(f'select * from `<upper_limit={{row_index=100}}>{self.tmp_path}/t`')

            # Check again for sanity to account for various miscachings.
            with raises_yt_error("Cannot use ranges with \\\"row_index\\\""):
                make_query(f'select * from `<upper_limit={{row_index=100}}>{self.tmp_path}/t`')

            with raises_yt_error("Table has row-level ACL but \\\"omit_inaccessible_rows\\\" is set to false"):
                clique.make_query(f'select * from "{self.tmp_path}/t"', user="u")

    @authors("ivanzhukov", "coteeq")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_row_level_acl_authenticated_user(self, optimize_for):
        users = ["val_2", "val_7", "no_matching_rows"]
        for user in users:
            create_user(user)
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64"},
                    {"name": "value", "type": "string"},
                ],
                "optimize_for": optimize_for,
                "inherit_acl": False,
                "acl": [
                    make_rl_ace(users),
                    make_rl_ace(users, "value = [$authenticated_user]"),
                ],
            },
        )
        rows = [{"key": value, "value": f"val_{value}"} for value in [2, 7, 9]]
        for row in rows:
            write_table(f"<append=%true>{self.tmp_path}/t", [row])

        with Clique(2) as clique:
            for user in users:
                expected = [{"key": row["key"]} for row in rows if row["value"] == user]
                settings = {"chyt.omit_inaccessible_rows": 1}
                assert clique.make_query(
                    f'select key from "{self.tmp_path}/t" order by key',
                    user=user,
                    settings=settings,
                ) == expected
                assert clique.make_query(
                    f'select count() as cnt from "{self.tmp_path}/t"',
                    user=user,
                    settings=settings,
                ) == [{"cnt": len(expected)}]

    @authors("ivanzhukov", "coteeq")
    def test_dictionary_with_row_level_acl(self):
        create_user("u")

        grant_system_permissions_to_clickhouse_user()

        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "key", "type": "uint64", "required": True},
                    {"name": "value", "type": "string", "required": True}
                ]
            },
        )
        write_table(f"{self.tmp_path}/t", [{"key": 15, "value": "value15"}, {"key": 16, "value": "value16"}])

        acl = [
            make_rl_ace("u"),
            make_rl_ace("u", "key = 15"),
            make_rl_ace("yt-clickhouse"),
            make_rl_ace("yt-clickhouse", "key = 16"),
        ]
        set(f"{self.tmp_path}/t/@acl", acl)

        dict_config = {
            "name": "dict",
            "layout": {"flat": {}},
            "structure": {
                "id": {"name": "key"},
                "attribute": [
                    {"name": "value", "type": "String", "null_value": "n/a"},
                ],
            },
            "lifetime": 0,
            "source": {"yt": {"path": f"{self.tmp_path}/t"}},
        }

        config_patch = {
            "clickhouse": {
                "dictionaries": [dict_config],
            },
            "yt": {
                "user": "yt-clickhouse",
            },
        }

        with Clique(1, config_patch=config_patch) as clique:
            def dict_get(key):
                query = f"select dictGet('dict', 'value', cast({key} as UInt64)) as dict_get"
                return clique.make_query(query, user="u")
            # Regardless of query initiator, dictionary is read from yt-clickhouse user.
            assert dict_get(15) == [{"dict_get": "n/a"}]
            assert dict_get(16) == [{"dict_get": "value16"}]

    @authors("ivanzhukov", "buyval01")
    def test_complex_secondary_query_headers(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={"schema": [{"name": "val", "type": "int64"}]},
        )
        write_table(f"{self.tmp_path}/t", [{"val": 1}, {"val": 2}, {"val": 3},])

        with Clique(2) as clique:
            query = f'''
                SELECT if(0,
                        multiIf(t1.val % 2 = 0, 'even', t1.val % 2 = 1, 'odd', 'strage'),
                        'false'
                    ) as res
                FROM "{self.tmp_path}/t" AS t1
            '''
            assert clique.make_query(query) == [{"res": "false"}, {"res": "false"}, {"res": "false"}]

            # After analyzer pass the t3.val identifier in multiIf will be resolved to __table4.val.
            # But after table expressions are materialized in global joins, it will become __table3.val.
            # This may lead to header inconsistencies and NOT_FOUND_COLUMN_IN_BLOCK error.
            query = f'''
                SELECT sum(multiIf(t3.val IN (1, 3), 1, t3.val = 2, 2, 0)) as res
                FROM "{self.tmp_path}/t" as t1 GLOBAL LEFT JOIN
                (select * from "{self.tmp_path}/t") as t2
                ON t1.val = t2.val + 1

                GLOBAL LEFT JOIN
                (select * from "{self.tmp_path}/t") as t3
                ON t1.val = t3.val
            '''
            assert clique.make_query(query) == [{"res": 4}]

    @authors("ivanzhukov", "buyval01")
    def test_source_throttling(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        rowset = [{"a": i} for i in range(5)]
        chunk_count = 3
        for _ in range(chunk_count):
            write_table(f"<append=%true>{self.tmp_path}/t", rowset)

        bp_name = "long_read"

        class breakpoint:
            def __init__(self, bp_name):
                self.thread: threading.Thread = None
                self.bp_name: str = bp_name

            # Sleep for 10 seconds on first use ISource::generate to give an estimate of total time over 30 seconds.
            @staticmethod
            def hang_first_block_reading(bp_name):
                wait_breakpoint(bp_name)
                time.sleep(10)
                release_breakpoint(bp_name)

            def __enter__(self):
                self.thread = threading.Thread(target=breakpoint.hang_first_block_reading, args=(self.bp_name,))
                self.thread.start()

            def __exit__(self, exc_type, exc_value, traceback):
                self.thread.join()
                remove(get_breakpoint_node(self.bp_name), recursive=True)

        patch = {"yt": {"settings": {"testing": {"source_generate_call_breakpoint": get_breakpoint_node(bp_name)}}}}
        with Clique(1, config_patch=patch) as clique:
            query = f"select a from '{self.tmp_path}/t'"
            expected_result = rowset * chunk_count

            settings = {"max_estimated_execution_time": 15}
            with breakpoint(bp_name):
                assert_items_equal(clique.make_query(query, settings=settings), expected_result)

            settings["chyt.execution.disable_read_time_estimation"] = 0
            with breakpoint(bp_name):
                with raises_yt_error("TOO_SLOW"):
                    clique.make_query(query, settings=settings)

    @authors("ivanzhukov", "buyval01")
    def test_table_schema_cache(self):
        schema = [
            {"name": "key", "type": "int64"},
            {"name": "value1", "type": "string"},
            {"name": "value2", "type": "int64"},
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})

        rows = [{"key": 0, "value1": f"{self.tmp_path}/t", "value2": 0}]
        write_table(f"{self.tmp_path}/t", rows)

        patch = {
            "yt": {
                "enable_schema_id_fetching": 1,
                "table_schema_cache": {
                    "capacity": 10 * 1024**2,
                },
            }
        }
        patch = config_update(patch, get_disabled_cache_config())

        with Clique(1, config_patch=patch) as clique:
            table_schema_cache_hit_counter = clique.get_profiler_counter("clickhouse/yt/table_schema_cache/hit")

            before = table_schema_cache_hit_counter.get_delta()
            assert clique.make_query(f'select * from "{self.tmp_path}/t"') == rows
            wait(lambda: table_schema_cache_hit_counter.get_delta() == before)

            assert clique.make_query(f'select * from concatYtTables("{self.tmp_path}/t")') == rows
            wait(lambda: table_schema_cache_hit_counter.get_delta() > before)


class TestClickHouseNoCache(ClickHouseTestBase):
    @authors("ivanzhukov", "dakovalkov")
    def test_no_clickhouse_cache(self):
        patch = {
            "yt": {
                "permission_cache": {
                    "refresh_time": 250,
                    "expiration_period": 250,
                },
                "table_attribute_cache": {
                    "refresh_time": 250,
                    "expiration_period": 250,
                },
            }
        }
        remove_user("yt-clickhouse-cache")
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 123}])
        with Clique(1, config_patch=patch) as clique:
            for i in range(4):
                if i != 0:
                    time.sleep(0.5)
                assert clique.make_query(f'select * from "{self.tmp_path}/t"') == [{"a": 123}]


class TestDataTypeConversion(ClickHouseTestBase):
    def make_query_and_check_low_cardinality(self, clique, query, expected_result, exact_match=True, settings=None):
        result = clique.make_query(query, settings=settings, full_response=True)

        if exact_match:
            assert result.json()["data"] == expected_result
        else:
            assert_items_equal(result.json()["data"], expected_result)

        for col in result.json()["meta"]:
            assert col["type"].startswith("LowCardinality")

    def low_cardinality_config(self, lc_mode=None):
        config = {
            "clickhouse": {"settings": {"allow_suspicious_low_cardinality_types": 1}}
        }
        if lc_mode is not None:
            update_inplace(config, {
                "yt": {
                    "query_settings": {"conversion": {"low_cardinality": {"mode": lc_mode}}}
                }
            })

        return config

    @authors("ivanzhukov", "a-dyu")
    def test_low_cardinality_columns(self):
        schema = [
            {"name": "uint8_column", "type": "uint8"},
            {"name": "uint16_column", "type": "uint16"},
            {"name": "uint32_column", "type": "uint32"},
            {"name": "uint64_column", "type": "uint64"},
            {"name": "int8_column", "type": "int8"},
            {"name": "int16_column", "type": "int16"},
            {"name": "int32_column", "type": "int32"},
            {"name": "int64_column", "type": "int64"},
            {"name": "interval_column", "type": "interval"},
            {"name": "interval64_column", "type": "interval64"},
            {"name": "string_column", "type": "string"},
            {"name": "utf8_column", "type": "utf8"},
        ]

        create("table", f"{self.tmp_path}/t", attributes={"schema": schema, "optimize_for": "scan"})
        create("table", f"{self.tmp_path}/t0", attributes={"schema": schema, "optimize_for": "lookup"})

        short_schema = [{"name": "a", "type": "string"}, {"name": "b", "type": "string"}]
        create("table", f"{self.tmp_path}/rle_encoded", attributes={"schema": short_schema, "optimize_for": "scan"})
        create("table", f"{self.tmp_path}/dict_encoded", attributes={"schema": short_schema, "optimize_for": "scan"})
        create("table", f"{self.tmp_path}/t1", attributes={"schema": short_schema})
        create("table", f"{self.tmp_path}/t2", attributes={"schema": short_schema})
        create("table", f"{self.tmp_path}/different_cardinality", attributes={"schema": short_schema})
        create("table", f"{self.tmp_path}/t3", attributes={"schema": short_schema})
        nested_optional_schema = [
            {"name": "nested_optional_uint8", "type_v3": {"type_name": "optional", "item": {"type_name": "optional", "item": "uint8"}}},
            {"name": "nested_optional_string", "type_v3": {"type_name": "optional", "item": {"type_name": "optional", "item": "string"}}},
        ]
        create("table", f"{self.tmp_path}/nested_optional", attributes={"schema": nested_optional_schema})

        def get_row(value):
            str_value = str(value)
            return {
                "uint8_column": value,
                "uint16_column": value,
                "uint32_column": value,
                "uint64_column": value,
                "int8_column": value,
                "int16_column": value,
                "int32_column": value,
                "int64_column": value,
                "interval_column": value,
                "interval64_column": value,
                "string_column": str_value,
                "utf8_column": str_value,
            }

        data = []
        for i in range(3):
            data.append(get_row(i))
        data.append(get_row(None))
        write_table(f"{self.tmp_path}/t", data)

        with Clique(1, config_patch=self.low_cardinality_config(), disable_chunk_spec_cache=True) as clique:
            settings = {
                "chyt.conversion.low_cardinality.mode": "all",
            }

            self.make_query_and_check_low_cardinality(clique, f'select * from "{self.tmp_path}/t"', data, settings=settings)
            self.make_query_and_check_low_cardinality(clique, f'select * from "{self.tmp_path}/t" prewhere uint8_column = 1', [get_row(1)], settings=settings)

            clique.make_query(f"insert into `{self.tmp_path}/t0` select * from `{self.tmp_path}/t`", settings=settings)
            self.make_query_and_check_low_cardinality(clique, f'select * from "{self.tmp_path}/t0"', data, settings=settings)

            clique.make_query(f"create table `{self.tmp_path}/t_ch` engine=YtTable() as select * from `{self.tmp_path}/t`", settings=settings)
            self.make_query_and_check_low_cardinality(clique, f'select * from "{self.tmp_path}/t_ch"', data, settings=settings)

            arr = []
            for _ in range(1000):
                arr.append({"a": "a", "b": "b"})

            for _ in range(1000):
                arr.append({"a": "b", "b": "a"})

            for _ in range(1000):
                arr.append({"a": None, "b": None})

            write_table(f"{self.tmp_path}/rle_encoded", arr)
            self.make_query_and_check_low_cardinality(clique, f'select * from "{self.tmp_path}/rle_encoded"', arr, settings=settings)
            result = clique.make_query(f'select uniq(*) from "{self.tmp_path}/rle_encoded"', settings=settings)
            assert result == [{"uniq(a, b)": 2}]

            arr = []
            for _ in range(1000):
                arr.append({"a": "a", "b": "b"})
                arr.append({"a": "b", "b": "a"})
                arr.append({"a": None, "b": None})

            write_table(f"{self.tmp_path}/dict_encoded", arr)
            self.make_query_and_check_low_cardinality(clique, f'select * from "{self.tmp_path}/dict_encoded"', arr, settings=settings)

            result = clique.make_query(f'select uniq(*) from "{self.tmp_path}/dict_encoded"', settings=settings)
            assert result == [{"uniq(a, b)": 2}]

            result = clique.make_query(f'select uniq(*) from concatYtTables("{self.tmp_path}/rle_encoded", "{self.tmp_path}/dict_encoded")', settings=settings)
            assert result == [{"uniq(a, b)": 2}]

            arr = []
            for _ in range(1000):
                arr.append({"a": None, "b": None})

            settings["chyt.execution.enable_distinct_read_optimization"] = 1
            write_table(f"{self.tmp_path}/dict_encoded", arr)
            self.make_query_and_check_low_cardinality(clique, f'select * from "{self.tmp_path}/dict_encoded"', arr, settings=settings)

            result = clique.make_query(f'select distinct a from "{self.tmp_path}/dict_encoded"', settings=settings)
            assert result == [{"a": None}]
            settings["chyt.execution.enable_distinct_read_optimization"] = 0

            write_table(f"{self.tmp_path}/t1", [{"a": "a", "b": "b"}])
            write_table(f"{self.tmp_path}/t2", [{"a": "b", "b": "a"}])

            self.make_query_and_check_low_cardinality(
                clique,
                f'select * from "{self.tmp_path}/t1" as t1 inner join (select * from "{self.tmp_path}/t2") as t2 on t1.a != t2.a',
                [{"a": "a", "b": "b", "t2.a": "b", "t2.b": "a"}],
                settings=settings
            )

            result = clique.make_query(f'describe table "{self.tmp_path}/t"', settings=settings)
            assert all(t["type"].startswith("LowCardinality") for t in result)

            result = clique.make_query(f'describe table "{self.tmp_path}/t0"', settings=settings)
            assert all(t["type"].startswith("LowCardinality") for t in result)

            result = clique.make_query(f'describe table "{self.tmp_path}/t1"', settings=settings)
            assert all(t["type"].startswith("LowCardinality") for t in result)

            result = clique.make_query(f'describe table "{self.tmp_path}/rle_encoded"', settings=settings)
            assert all(t["type"].startswith("LowCardinality") for t in result)

            result = clique.make_query(f'describe table "{self.tmp_path}/dict_encoded"', settings=settings)
            assert all(t["type"].startswith("LowCardinality") for t in result)

            settings["chyt.conversion.low_cardinality.mode"] = "from_statistics"
            settings["chyt.conversion.low_cardinality.threshold"] = 10
            arr = []
            for i in range(20):
                arr.append({"a": "a", "b": str(i)})
            write_table(f"{self.tmp_path}/different_cardinality", arr)
            result = clique.make_query(f'describe table "{self.tmp_path}/different_cardinality"', settings=settings)
            assert result[0]["type"].startswith("LowCardinality")
            assert not result[1]["type"].startswith("LowCardinality")

            clique.make_query(f"insert into `{self.tmp_path}/t3` select * from `{self.tmp_path}/different_cardinality`", settings=settings)
            result = clique.make_query(f'select * from "{self.tmp_path}/t3"', settings=settings)
            assert result == arr

            clique.make_query(f"create table `{self.tmp_path}/t_ch1` engine=YtTable() as select * from `{self.tmp_path}/different_cardinality`", settings=settings)
            result = clique.make_query(f'select * from "{self.tmp_path}/t_ch1"', settings=settings)
            assert result == arr

            result = clique.make_query(f'describe table "{self.tmp_path}/nested_optional"', settings=settings)
            assert all(not t["type"].startswith("LowCardinality") for t in result)

            settings["chyt.conversion.low_cardinality.mode"] = "string_only"
            result = clique.make_query(f'describe table "{self.tmp_path}/t"', settings=settings)
            for t in result:
                if t["name"] == "string_column" or t["name"] == "utf8_column":
                    assert t["type"].startswith("LowCardinality")
                else:
                    assert not t["type"].startswith("LowCardinality")

            settings["chyt.conversion.low_cardinality.mode"] = "none"
            result = clique.make_query(f'describe table "{self.tmp_path}/t"', settings=settings)
            assert all(not t["type"].startswith("LowCardinality") for t in result)

            settings["chyt.conversion.low_cardinality.regexp"] = "uint8_column"
            result = clique.make_query(f'describe table "{self.tmp_path}/t"', settings=settings)
            for t in result:
                if t["name"] == "uint8_column":
                    assert t["type"].startswith("LowCardinality")
                else:
                    assert not t["type"].startswith("LowCardinality")

    @authors("ivanzhukov", "buyval01")
    def test_low_cardinality_over_encodings(self):
        create("table", f"{self.tmp_path}/t", attributes={
            "schema": [
                {"name": "ui64", "type": "uint64", "required": True},
                {"name": "i64", "type": "int64"},
                {"name": "str", "type": "string"},
                {"name": "str_req", "type": "string", "required": True},
            ],
            "optimize_for": "scan",
        })

        # Using patterns from integer_column_ut.cpp that are proven to trigger specific encodings.

        # 1. DirectDense: Sequential values (base + i).
        def direct_dense_generator(base_ui64, base_i64):
            result = []
            for i in range(100 * 100):
                result.append({
                    "ui64": base_ui64 + i,
                    "i64": base_i64 + i,
                    "str": f"dd_{i}",
                    "str_req": f"dd_req_{i}",
                })
            return result

        # 2. DictionaryDense: Small dictionary with alternating pattern.
        def dict_dense_generator(base_ui64, base_i64):
            result = []
            for _ in range(100):
                for j in range(100):
                    if j != 50:
                        result.append({
                            "ui64": base_ui64 + j * 1024,
                            "i64": base_i64 + j * 1024,
                            "str": f"dictd_{j}",
                            "str_req": f"dictd_req_{j}",
                        })
                    else:
                        result.append({
                            "ui64": 0,
                            "i64": 0,
                            "str": "",
                            "str_req": "",
                        })
            return result

        # 3. DictionaryRle: Very small dictionary (4 values) with long runs + nulls.
        def dict_rle_generator(base_ui64, base_i64):
            result = []
            for i in range(100):
                for j in range(100):
                    val_idx = j // 25
                    result.append({
                        "ui64": base_ui64 + val_idx * 1024,
                        "i64": base_i64 + val_idx * 1024,
                        "str": f"dictr_{val_idx}",
                        "str_req": f"dictr_req_{val_idx}",
                    })
                    if val_idx == 1:
                        result[-1]["ui64"] = 0
                        result[-1]["i64"] = 0
                        result[-1]["str"] = ""
                        result[-1]["str_req"] = ""

                null_row = copy.deepcopy(result[-1])
                null_row["i64"] = None
                null_row["str"] = None
                # Add nulls to create more runs
                for j in range(2):
                    result.append(null_row)

            return result

        # 4. DirectRle: Same value repeated in runs.
        def direct_rle_generator(base_ui64, base_i64):
            result = []
            for i in range(100):
                for j in range(100):
                    result.append({
                        "ui64": base_ui64 + i,
                        "i64": base_i64 + i,
                        "str": f"dr_{i}",
                        "str_req": f"dr_req_{i}_{"a" * 100}",
                    })
                null_row = copy.deepcopy(result[-1])
                null_row["i64"] = None
                null_row["str"] = None
                result.append(null_row)
            return result

        # We need to generate disjoint ranges.

        # [base .. base + 102400)
        dict_dense_data = dict_dense_generator(22222, 12345)
        write_table(f"<append=%true>{self.tmp_path}/t", dict_dense_data)

        # [base .. base + 4096)
        dict_rle_data = dict_rle_generator(333333, 333333)
        write_table(f"<append=%true>{self.tmp_path}/t", dict_rle_data)

        # [base .. base + 10000)
        direct_dense_data = direct_dense_generator(1000, -10001)
        write_table(f"<append=%true>{self.tmp_path}/t", direct_dense_data)

        direct_rle_data = direct_rle_generator(444444, 444444)
        write_table(f"<append=%true>{self.tmp_path}/t", direct_rle_data)

        expected_data = dict_rle_data + direct_rle_data + dict_dense_data + direct_dense_data

        expected_ui64_sum = sum(row["ui64"] for row in expected_data)
        expected_i64_sum = sum(row["i64"] for row in expected_data if row["i64"] is not None)
        expected_i64_nulls = sum(1 for row in expected_data if row["i64"] is None)
        expected_str_nulls = sum(1 for row in expected_data if row["str"] is None)

        from clickhouse_cityhash.cityhash import CityHash64
        import operator
        from functools import reduce

        expected_str_hash = reduce(operator.xor, [CityHash64(row["str"].encode("utf-8")) if row["str"] is not None else 0 for row in expected_data], 0)
        expected_str_req_hash = reduce(operator.xor, [CityHash64(row["str_req"].encode("utf-8")) for row in expected_data], 0)

        with Clique(1, config_patch=self.low_cardinality_config("all")) as clique:
            # Verify distinct values work correctly across all encoding types.
            # Should have:
            #   * 10000 from direct_dense;
            #   * 100 from dict_dense;
            #   * 4 from dict_rle - 1 for zero value overlap;
            #   * 100 from direct_rle.
            # Result: 10203
            assert clique.make_query(f'select count(distinct ui64) as cnt from "{self.tmp_path}/t"')[0]["cnt"] == 10203
            assert clique.make_query(f'select count(distinct i64) as cnt from "{self.tmp_path}/t"')[0]["cnt"] == 10203
            assert clique.make_query(f'select count(distinct str) as cnt from "{self.tmp_path}/t"')[0]["cnt"] == 10203
            assert clique.make_query(f'select count(distinct str_req) as cnt from "{self.tmp_path}/t"')[0]["cnt"] == 10203

            agg_result = clique.make_query(
                'select '
                '   sum(ui64) as ui64_sum, '
                '   sum(i64) as i64_sum, '
                '   countIf(i64 is null) as i64_nulls, '
                '   countIf(str is null) as str_nulls, '
                '   groupBitXor(cityHash64(str)) as str_hash, '
                '   groupBitXor(cityHash64(str_req)) as str_req_hash '
                f'from "{self.tmp_path}/t"')[0]

            assert agg_result["ui64_sum"] == expected_ui64_sum
            assert agg_result["i64_sum"] == expected_i64_sum

            assert agg_result["i64_nulls"] == expected_i64_nulls
            assert agg_result["str_nulls"] == expected_str_nulls

            assert agg_result["str_hash"] == expected_str_hash
            assert agg_result["str_req_hash"] == expected_str_req_hash

    @authors("ivanzhukov", "buyval01")
    def test_key_condition_with_lc_types(self):
        create("table", f"{self.tmp_path}/t", attributes={
            "schema": [
                {"name": "a", "type": "int64", "sort_order": "ascending", "required": True}
            ]
        })
        for i in range(3):
            data = 5 * [{"a": 3 * i}] + 5 * [{"a": 3 * i + 1}] + 5 * [{"a": 3 * i + 2}]
            write_table(f"<append=%true>{self.tmp_path}/t", data)

        with Clique(1, config_patch=self.low_cardinality_config("all")) as clique:
            self.make_query_and_check_low_cardinality(
                clique,
                f"select * from '{self.tmp_path}/t' where a > 2",
                5 * [{"a": 3 + i} for i in range(6)],
                exact_match=False
            )

            self.make_query_and_check_low_cardinality(
                clique,
                f"select * from '{self.tmp_path}/t' where CAST(a as Int8) = 7",
                5 * [{"a": 7}],
                exact_match=False
            )


class TestCustomSettings(ClickHouseTestBase):
    @authors("ivanzhukov", "max42")
    @pytest.mark.parametrize("throw_exception_in_distributor, throw_exception_in_subquery",
                             itertools.product([None, False, True], [None, False, True]))
    def test_simple(self, throw_exception_in_distributor, throw_exception_in_subquery):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 1}])
        with Clique(1) as clique:
            settings = {}
            if throw_exception_in_distributor is not None:
                settings["chyt.testing.throw_exception_in_distributor"] = int(throw_exception_in_distributor)
            if throw_exception_in_subquery is not None:
                settings["chyt.testing.throw_exception_in_subquery"] = int(throw_exception_in_subquery)
            if throw_exception_in_subquery is not None:
                assert clique.make_query(
                    "select CAST(getSetting('chyt.testing.throw_exception_in_subquery') as Int64) as v",
                    settings=settings,
                ) == [{"v": int(throw_exception_in_subquery)}]
            if throw_exception_in_distributor is not None:
                assert clique.make_query(
                    "select CAST(getSetting('chyt.testing.throw_exception_in_distributor') as Int64) as v",
                    settings=settings,
                ) == [{"v": int(throw_exception_in_distributor)}]
            if not bool(throw_exception_in_distributor) and not bool(throw_exception_in_subquery):
                assert clique.make_query(f"select * from `{self.tmp_path}/t`", settings=settings) == [{"a": 1}]
            else:
                if bool(throw_exception_in_distributor):
                    error_substr = "Testing exception in distributor"
                else:
                    error_substr = "Testing exception in subquery"
                with raises_yt_error(error_substr):
                    clique.make_query(f"select * from `{self.tmp_path}/t`", settings=settings)

    @authors("ivanzhukov", "max42")
    def test_defaults(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 1}])
        for default_value in (None, False, True):

            default_settings = {}
            if default_value is not None:
                default_settings = {
                    "testing": {
                        "throw_exception_in_distributor": int(default_value),
                    },
                }

            with Clique(1, config_patch={"yt": {"settings": default_settings}}) as clique:
                for override_value in (None, False, True):
                    value = False
                    if default_value is not None:
                        value = default_value
                    if override_value is not None:
                        value = override_value
                    settings = (
                        {"chyt.testing.throw_exception_in_distributor": int(override_value)}
                        if override_value is not None
                        else {}
                    )
                    if value:
                        with raises_yt_error("Testing exception in distributor"):
                            clique.make_query(f"select * from `{self.tmp_path}/t`", settings=settings)
                    else:
                        assert clique.make_query(f"select * from `{self.tmp_path}/t`", settings=settings) == [{"a": 1}]

    @authors("ivanzhukov", "buyval01")
    def test_dynamic_defaults(self):
        dynamic_config_path = f"{self.tmp_path}/chyt_dynamic_config"
        create("document", dynamic_config_path, attributes={"value": {
            "yt": {
                "query_settings": {
                    "testing": {
                        "throw_exception_in_distributor": True,
                        "throw_exception_in_subquery": True,
                    },
                },
            },
        }})
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 1}])

        config_patch = {
            "yt": {
                "query_settings": {
                    "testing": {
                        "throw_exception_in_subquery": False,
                    },
                },
            },
            "dynamic_config_path": dynamic_config_path,
            "dynamic_config_manager": {
                "update_period": 100,
            },
        }
        with Clique(1, config_patch=config_patch) as clique:
            instance = clique.get_active_instances()[0]

            def get_testing_config():
                dynamic_config = clique.get_orchid(
                    instance,
                    "/dynamic_config",
                    verbose=False,
                )
                yt_config = dynamic_config.get("effective_config", {}).get("yt", {})
                query_settings = yt_config.get("query_settings", {})
                return query_settings.get("testing", {})

            wait(lambda: get_testing_config().get("throw_exception_in_distributor"))
            assert not get_testing_config()["throw_exception_in_subquery"]

            with raises_yt_error("Testing exception in distributor"):
                clique.make_query(f"select * from `{self.tmp_path}/t`")

            assert clique.make_query(
                f"select * from `{self.tmp_path}/t`",
                settings={"chyt.testing.throw_exception_in_distributor": 0},
            ) == [{"a": 1}]

            set(dynamic_config_path, {
                "yt": {
                    "query_settings": {
                        "testing": {
                            "throw_exception_in_distributor": False,
                            "throw_exception_in_subquery": True,
                        },
                    },
                },
            })
            wait(lambda: not get_testing_config()["throw_exception_in_distributor"])
            assert not get_testing_config()["throw_exception_in_subquery"]
            assert clique.make_query(f"select * from `{self.tmp_path}/t`") == [{"a": 1}]

    @authors("ivanzhukov", "max42")
    def test_boolean(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "b", "type": "boolean", "required": True}]})
        write_table(f"{self.tmp_path}/t", [{"b": False}, {"b": True}])
        with Clique(1) as clique:
            assert clique.make_query(f"select b, 2 * b as two_b  from `{self.tmp_path}/t`") == \
                   [{"b": 0, "two_b": 0}, {"b": 1, "two_b": 2}]
            assert clique.make_query(f"select toTypeName(b) as tb, toTypeName(2 * b) as t2b from `{self.tmp_path}/t` limit 1") == \
                   [{"tb": "Bool", "t2b": "UInt16"}]
            assert get_schema_from_description(clique.make_query(f"describe `{self.tmp_path}/t`")) == \
                   [{"name": "b", "type": "Bool"}]

            clique.make_query(f"create table `{self.tmp_path}/t2` (b YtBoolean) engine=YtTable()")
            clique.make_query(f"insert into `{self.tmp_path}/t2` select b from `{self.tmp_path}/t`")
            assert_items_equal(clique.make_query(f"select b from `{self.tmp_path}/t2`"), [
                {"b": 0}, {"b": 1},
            ])
            clique.make_query(f"insert into `{self.tmp_path}/t2`(b) values (false), (true), (42)")
            assert_items_equal(clique.make_query(f"select b from `{self.tmp_path}/t2`"), [
                {"b": 0}, {"b": 1}, {"b": 0}, {"b": 1}, {"b": 1},
            ])
            assert get_schema_from_description(clique.make_query(f"describe `{self.tmp_path}/t2`")) == \
                   [{"name": "b", "type": "Bool"}]


class TestClickHouseWithMasterCache(ClickHouseTestBase):
    USE_MASTER_CACHE = True

    @authors("ivanzhukov", "a-dyu")
    @not_implemented_in_sequoia  # TODO(kvk1920): YT-26429.
    def test_create_and_drop_with_read_from_cache(self):
        patch = {
            "yt": {
                "table_attribute_cache": {
                    "master_read_options": {
                        "read_from": "cache",
                    }
                },
            },
        }
        with Clique(2, config_patch=patch) as clique:
            instances = clique.get_active_instances()
            assert len(instances) == 2

            clique.make_query(f"create table `{self.tmp_path}/t0`(a Int64) engine=YtTable()")
            for instance in instances:
                assert clique.make_direct_query(instance, f'exists "{self.tmp_path}/t0"') == [{"result": 1}]

            clique.make_query(f'drop table "{self.tmp_path}/t0"')
            for instance in instances:
                assert clique.make_direct_query(instance, f'exists "{self.tmp_path}/t0"') == [{"result": 0}]

            clique.make_query(f"create table `{self.tmp_path}/t0`(a Int64) engine=YtTable()")
            for instance in instances:
                assert clique.make_direct_query(instance, f'exists "{self.tmp_path}/t0"') == [{"result": 1}]

            clique.make_query(f"create table `{self.tmp_path}/t1` engine=YtTable() as select * from `{self.tmp_path}/t0`")
            for instance in instances:
                assert clique.make_direct_query(instance, f'exists "{self.tmp_path}/t1"') == [{"result": 1}]

            settings = {"parallel_distributed_insert_select": 1}
            clique.make_query(f"create table `{self.tmp_path}/t2` engine=YtTable() as select * from `{self.tmp_path}/t0`",
                              settings=settings)
            for instance in instances:
                assert clique.make_direct_query(instance, f'exists "{self.tmp_path}/t2"') == [{"result": 1}]


@enable_sequoia
class TestClickHouseCommonSequoia(TestClickHouseCommon):
    pass


@enable_sequoia
class TestClickHouseNoCacheSequoia(TestClickHouseNoCache):
    pass


@enable_sequoia
class TestCustomSettingsSequoia(TestCustomSettings):
    pass


@enable_sequoia
class TestClickHouseWithMasterCacheSequoia(TestClickHouseWithMasterCache):
    pass
