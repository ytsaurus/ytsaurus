from yt_commands import (authors, raises_yt_error, create, get, remove, write_table, read_table, exists)

from yt_type_helpers import make_schema, normalize_schema

from yt.test_helpers import assert_items_equal

from base import (
    ClickHouseTestBase, ClickHouseTestBaseWithSharedClique, QueryFailedError, Clique, enable_sequoia, with_tablet_cell,
)

from helpers import get_object_attribute_cache_config, get_schema_from_description

import pytest

import time
import copy
import random


class TestMutations(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 6

    @authors("ivanzhukov", "max42")
    def test_insert_values_complex(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "list_i64", "type_v3": {"type_name": "list", "item": "int64"}},
                    {"name": "tuple_dbl_bool",
                     "type_v3": {"type_name": "tuple",
                                 "elements": [{"type": "double"}, {"type": "bool"}]}},
                    {"name": "struct_ui8_str",
                     "type_v3": {"type_name": "struct",
                                 "members": [{"name": "ui8", "type": "uint8"}, {"name": "str", "type": "string"}]}},
                    {"name": "list_optional_i32",
                     "type_v3": {"type_name": "list", "item": {"type_name": "optional", "item": "int32"}}},
                ]
            },
        )
        with Clique(1) as clique:
            clique.make_query(f"insert into `{self.tmp_path}/t`(list_i64) values ([2,-3]), ([]), ([42])")
            clique.make_query(f"insert into `{self.tmp_path}/t`(tuple_dbl_bool) values ((3.14,1)), ((-2.71,0)), ((0.0,1))")
            clique.make_query(f"insert into `{self.tmp_path}/t`(struct_ui8_str) values ((42,'foo')), ((0,'bar')), ((255,'baz'))")
            clique.make_query(f"insert into `{self.tmp_path}/t`(list_optional_i32) values ([23, NULL]), ([]), ([57])")
            clique.make_query(f"insert into `{self.tmp_path}/t`(list_i64, tuple_dbl_bool, struct_ui8_str, list_optional_i32) "
                              "values ([9,8,7], (6.02,0), (17,'qux'), [NULL,57,NULL,18])")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t`(list_i64) values (42)")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t`(list_i64) values ('foo')")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t`(list_i64) values (('foo', 'bar'))")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t`(tuple_dbl_bool) values ((3.14))")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t`(tuple_dbl_bool) values ((3.14,1,'foo'))")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t`(tuple_dbl_bool) values (('foo',1))")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t`(struct_ui8_str) values ((42))")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t`(struct_ui8_str) values ((42,'foo',3.14))")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t`(struct_ui8_str) values (('foo',42))")
            # TODO(max42): this crashes due to CH bug: CHYT-535
            # with raises_yt_error(QueryFailedError):
            #     clique.make_query("insert into `//tmp/t`(struct_ui8_str) values ((NULL,'foo'))")

            def populate_with_defaults(rows):
                defaults = {"list_i64": [], "tuple_dbl_bool": [0.0, False], "struct_ui8_str": {"ui8": 0, "str": ""},
                            "list_optional_i32": []}
                result = []
                for row in rows:
                    cloned_row = copy.deepcopy(defaults)
                    cloned_row.update(row)
                    result.append(cloned_row)
                return result

            assert_items_equal(read_table(f"{self.tmp_path}/t"), populate_with_defaults([
                {"list_i64": [2, -3]},
                {"list_i64": []},
                {"list_i64": [42]},
                {"tuple_dbl_bool": [3.14, True]},
                {"tuple_dbl_bool": [-2.71, False]},
                {"tuple_dbl_bool": [0.0, True]},
                {"struct_ui8_str": {"ui8": 42, "str": "foo"}},
                {"struct_ui8_str": {"ui8": 0, "str": "bar"}},
                {"struct_ui8_str": {"ui8": 255, "str": "baz"}},
                {"list_optional_i32": [23, None]},
                {"list_optional_i32": []},
                {"list_optional_i32": [57]},
                {"list_i64": [9, 8, 7], "tuple_dbl_bool": [6.02, False], "struct_ui8_str": {"ui8": 17, "str": "qux"},
                 "list_optional_i32": [None, 57, None, 18]}
            ]))

    @authors("ivanzhukov", "max42")
    def test_insert_select(self):
        create(
            "table",
            f"{self.tmp_path}/s1",
            attributes={
                "schema": [
                    {"name": "i64", "type": "int64"},
                    {"name": "ui64", "type": "uint64"},
                    {"name": "str", "type": "string"},
                    {"name": "dbl", "type": "double"},
                    {"name": "bool", "type": "boolean"},
                ]
            },
        )
        write_table(
            f"{self.tmp_path}/s1",
            [
                {"i64": 2, "ui64": 3, "str": "abc", "dbl": 3.14, "bool": True},
                {"i64": -1, "ui64": 7, "str": "xyz", "dbl": 2.78, "bool": False},
            ],
        )

        # Table with different order of columns.
        create(
            "table",
            f"{self.tmp_path}/s2",
            attributes={
                "schema": [
                    {"name": "i64", "type": "int64"},
                    {"name": "str", "type": "string"},
                    {"name": "dbl", "type": "double"},
                    {"name": "ui64", "type": "uint64"},
                    {"name": "bool", "type": "boolean"},
                ]
            },
        )
        write_table(
            f"{self.tmp_path}/s2",
            [
                {"i64": 4, "ui64": 9, "str": "def", "dbl": 12.3, "bool": False},
                {"i64": -5, "ui64": 5, "str": "ijk", "dbl": -3.1, "bool": True},
            ],
        )

        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "i64", "type": "int64"},
                    {"name": "ui64", "type": "uint64"},
                    {"name": "str", "type": "string"},
                    {"name": "dbl", "type": "double"},
                    {"name": "bool", "type": "boolean"},
                ]
            },
        )
        with Clique(1) as clique:
            clique.make_query(f'insert into "{self.tmp_path}/t" select * from "{self.tmp_path}/s1"')
            assert_items_equal(read_table(f"{self.tmp_path}/t"), [
                {"i64": 2, "ui64": 3, "str": "abc", "dbl": 3.14, "bool": True},
                {"i64": -1, "ui64": 7, "str": "xyz", "dbl": 2.78, "bool": False},
            ])

            # Number of columns does not match.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'insert into "{self.tmp_path}/t" select i64, ui64 from "{self.tmp_path}/s1"')

            # Columns are matched according to positions. Values are best-effort casted due to CH logic.
            clique.make_query(f'insert into "<append=%false>{self.tmp_path}/t" select * from "{self.tmp_path}/s2"')
            assert_items_equal(read_table(f"{self.tmp_path}/t"), [
                {"i64": 4, "ui64": None, "str": "12.3", "dbl": 9.0, "bool": False},
                {"i64": -5, "ui64": None, "str": "-3.1", "dbl": 5.0, "bool": True},
            ])

            clique.make_query(f'insert into "<append=%false>{self.tmp_path}/t" select i64, ui64, str, dbl, bool from "{self.tmp_path}/s2"')
            assert_items_equal(read_table(f"{self.tmp_path}/t"), [
                {"i64": 4, "ui64": 9, "str": "def", "dbl": 12.3, "bool": False},
                {"i64": -5, "ui64": 5, "str": "ijk", "dbl": -3.1, "bool": True},
            ])

            clique.make_query(f'insert into "<append=%false>{self.tmp_path}/t" select * from "{self.tmp_path}/t"')
            assert_items_equal(read_table(f"{self.tmp_path}/t"), [
                {"i64": 4, "ui64": 9, "str": "def", "dbl": 12.3, "bool": False},
                {"i64": -5, "ui64": 5, "str": "ijk", "dbl": -3.1, "bool": True},
            ])

            clique.make_query(f'insert into "{self.tmp_path}/t"(i64, ui64) select max(i64), min(ui64) from "{self.tmp_path}/s2"')
            assert_items_equal(read_table(f"{self.tmp_path}/t"), [
                {"i64": 4, "ui64": 9, "str": "def", "dbl": 12.3, "bool": False},
                {"i64": -5, "ui64": 5, "str": "ijk", "dbl": -3.1, "bool": True},
                {"i64": 4, "ui64": 5, "str": None, "dbl": None, "bool": None},
            ])

    @authors("ivanzhukov", "buyval01")
    def test_insert_select_table_func_without_schema(self):
        schema = [
            {"name": "i64", "type": "int64"},
            {"name": "ui64", "type": "uint64"},
            {"name": "str", "type": "string"},
            {"name": "dbl", "type": "double"},
            {"name": "bool", "type": "boolean"},
        ]
        column_name_to_type = {}
        for schema_type in schema:
            column_name_to_type[schema_type['name']] = schema_type['type']

        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})
        with Clique(1) as clique:
            clique.make_query(f'insert into "{self.tmp_path}/t" select * from generateRandom(1) limit 10')
            assert get(f"{self.tmp_path}/t/@chunk_count") == 1
            assert len(read_table(f"{self.tmp_path}/t")) == 10

            result_schema = get(f"{self.tmp_path}/t/@schema")
            assert len(result_schema) == len(schema)
            for result_type in schema:
                assert result_type['type'] == column_name_to_type.get(result_type['name'], '')

            with raises_yt_error(code=QueryFailedError):
                clique.make_query(
                    f'insert into "{self.tmp_path}/t" select * from generateRandom(1) limit 10',
                    settings={"use_structure_from_insertion_table_in_table_functions": 0}
                )

    @authors("ivanzhukov", "max42")
    def test_distributed_insert_select(self):
        create("table", f"{self.tmp_path}/t_in", attributes={"schema": [{"name": "a", "type": "int64"}]})
        rows = [{"a": i} for i in range(100)]
        write_table(f"{self.tmp_path}/t_in", rows, verbose=False)
        create("table", f"{self.tmp_path}/t_out", attributes={"schema": [{"name": "a", "type": "int64"}]})
        with Clique(5, config_patch={"clickhouse": {"settings": {"max_threads": 1}},
                                     "yt": {"subquery": {"min_data_weight_per_subquery": 1}}}) as clique:
            clique.make_query(f"insert into `{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`")
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == 1

            # Distributed INSERT is suitable in cases below.
            write_table(f"{self.tmp_path}/t_out", [])

            clique.make_query(f"insert into `{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`",
                              settings={"parallel_distributed_insert_select": 1})
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == 5

            clique.make_query(f"insert into `{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`",
                              settings={"parallel_distributed_insert_select": 1})
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows + rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == 10

            write_table(f"{self.tmp_path}/t_out", [])

            distributed_multithread_settings = {
                "parallel_distributed_insert_select": 1,
                "max_insert_threads": 2
            }
            clique.make_query(f"insert into `{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`",
                              settings=distributed_multithread_settings)
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == 5

            clique.make_query(f"insert into `<append=%false>{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`",
                              settings={"parallel_distributed_insert_select": 1})
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == 5

            clique.make_query(f"insert into `<append=%false>{self.tmp_path}/t_in` select * from `{self.tmp_path}/t_in`",
                              settings={"parallel_distributed_insert_select": 1})
            assert_items_equal(read_table(f"{self.tmp_path}/t_in", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_in/@chunk_count") == 5

            # Distributed INSERT produces underaggregated result, but we did our best.
            write_table(f"{self.tmp_path}/t_out", [])
            clique.make_query(f"insert into `{self.tmp_path}/t_out` select sum(a) from `{self.tmp_path}/t_in`",
                              settings={"parallel_distributed_insert_select": 1})
            aggregated_rows = read_table(f"{self.tmp_path}/t_out")
            assert sum(row["a"] for row in aggregated_rows) == sum([row["a"] for row in rows])

            # Distributed INSERT is not suitable for cases below.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into concatYtTables(`{self.tmp_path}/t_out`, `{self.tmp_path}/t_out`) select * from `{self.tmp_path}/t_in`")

            clique.make_query(f"insert into `<append=%false>{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in` "
                              f"union all select * from `{self.tmp_path}/t_in`",
                              settings={"parallel_distributed_insert_select": 1})
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows + rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == 1

            clique.make_query(f"insert into `<append=%false>{self.tmp_path}/t_out` select 1 union all select 2 union all select 3")
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), [{"a": 1}, {"a": 2}, {"a": 3}])
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == 1

    @with_tablet_cell
    @authors("ivanzhukov")
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_distributed_insert_read_in_order(self, instance_count):
        source = f"{self.tmp_path}/source"
        target = f"{self.tmp_path}/target"
        source_schema = [{"name": "k", "type": "int64", "required": True, "sort_order": "ascending"}]
        create("table", source, attributes={"schema": source_schema})
        create("table", target, attributes={"schema": [{"name": "k", "type": "int64"}]})
        rows = [{"k": k} for k in range(100)]
        for start in range(0, len(rows), 10):
            write_table(f"<append=%true>{source}", rows[start : start + 10])

        config_patch = {"yt": {"subquery": {"min_data_weight_per_thread": 30, "min_slice_data_weight": 1}}}
        settings = {
            "parallel_distributed_insert_select": 1,
            "chyt.execution.distributed_insert_stage": "with_mergeable_state",
            "chyt.execution.enable_optimize_read_in_order": 1,
            "chyt.execution.input_streams_per_secondary_query": 8,
        }
        with Clique(instance_count, config_patch=config_patch, export_query_log=True) as clique:
            select = f"SELECT k FROM `{source}` ORDER BY k"
            response = clique.make_query(f"{select} LIMIT {len(rows)}", settings=settings, full_response=True)
            assert response.json()["data"] == rows
            query_id = response.headers["X-ClickHouse-Query-Id"]
            initial_query, *secondary_queries = clique.wait_and_get_query_log_rows(query_id)
            assert initial_query["chyt_query_runtime_variables"]["read_in_order_mode"] == "forward"
            assert len(secondary_queries) > instance_count

            response = clique.make_query(
                f"INSERT INTO `{target}` {select} LIMIT 1",
                settings=settings,
                full_response=True,
            )
            query_id = response.headers["X-ClickHouse-Query-Id"]
            initial_query, *secondary_queries = clique.wait_and_get_query_log_rows(query_id)
            assert initial_query["chyt_query_runtime_variables"]["read_in_order_mode"] == "forward"
            assert len(secondary_queries) == instance_count
            assert all(query["query_kind"] == "Insert" for query in secondary_queries)

            inserted = read_table(target)
            assert len(inserted) == instance_count
            assert rows[0] in inserted

    @with_tablet_cell
    @authors("buyval01")
    def test_distributed_insert_select_profile_offset(self):
        source = f"{self.tmp_path}/source"
        target = f"{self.tmp_path}/target"
        schema = [{"name": "k", "type": "int64"}]
        create("table", source, attributes={"schema": schema})
        create("table", target, attributes={"schema": schema})
        rows = [{"k": i} for i in range(10)]
        write_table(source, rows)

        config_patch = {
            "clickhouse": {
                "users": {"profiles": {"default": {"offset": 2}}},
                "settings": {"max_threads": 1},
            },
        }
        with Clique(1, export_query_log=True, config_patch=config_patch) as clique:
            def run_distributed(query, kind):
                response = clique.make_query(query, full_response=True)
                log = clique.wait_and_get_query_log_rows(response.headers["X-ClickHouse-Query-Id"])
                assert any(not row["is_initial_query"] and row["query_kind"] == kind for row in log)
                return response

            select = f"SELECT k FROM `{source}` ORDER BY k"
            for settings, expected in (("profile = 'default'", rows[2:]), ("profile = 'default', offset = 0", rows)):
                result = run_distributed(f"{select} SETTINGS {settings}", "Select")
                assert result.json()["data"] == expected

                run_distributed(
                    f"INSERT INTO `<append=%false>{target}` "
                    f"SETTINGS parallel_distributed_insert_select = 1, {settings} {select}",
                    "Insert",
                )
                assert read_table(target) == expected

            result = run_distributed(
                f"SELECT k FROM `{source}` WHERE k IN ("
                "SELECT toInt64(number) FROM ("
                "SELECT number FROM (SELECT number FROM numbers(10) ORDER BY number LIMIT 10) "
                "ORDER BY number LIMIT 10 SETTINGS profile = 'default') SETTINGS profile = 'default') "
                "ORDER BY k SETTINGS offset = 0",
                "Select",
            )
            assert result.json()["data"] == rows[4:]

    @authors("buyval01")
    @pytest.mark.parametrize(
        "constraint, insert_settings, select_settings",
        [
            ({"const": True}, "profile = 'default', limit = DEFAULT", ""),
            ({"min": 1}, "limit = DEFAULT", " SETTINGS profile = 'default'"),
        ],
        ids=["const", "min"],
    )
    def test_distributed_insert_with_locked_pagination_profile(self, constraint, insert_settings, select_settings):
        source = f"{self.tmp_path}/source"
        target = f"{self.tmp_path}/target"
        schema = [{"name": "a", "type": "int64"}]
        create("table", source, attributes={"schema": schema})
        create("table", target, attributes={"schema": schema})
        rows = [{"a": i} for i in range(10)]
        write_table(source, rows)

        config_patch = {
            "clickhouse": {
                "users": {"profiles": {"default": {"limit": 5, "constraints": {"limit": constraint}}}},
                "settings": {"max_threads": 1},
            },
            "yt": {"subquery": {"min_data_weight_per_subquery": 1}},
        }
        with Clique(2, config_patch=config_patch) as clique:
            clique.make_query(
                f"INSERT INTO `{target}` SETTINGS {insert_settings} SELECT a FROM `{source}`{select_settings}",
                settings={"parallel_distributed_insert_select": 1},
            )
            assert_items_equal(read_table(target), rows)
            assert get(f"{target}/@chunk_count") == 2

    @with_tablet_cell
    @authors("buyval01")
    def test_distributed_insert_applies_profile_offset_once(self):
        source = f"{self.tmp_path}/source"
        target = f"{self.tmp_path}/target"
        schema = [{"name": "a", "type": "int64"}]
        create("table", source, attributes={"schema": schema})
        create("table", target, attributes={"schema": schema})
        rows = [{"a": i} for i in range(10)]
        write_table(source, rows)

        config_patch = {
            "clickhouse": {
                "users": {"profiles": {"default": {"offset": 2, "constraints": {"offset": {"min": 1}}}}},
                "settings": {"max_threads": 1},
            },
        }
        with Clique(1, export_query_log=True, config_patch=config_patch) as clique:
            for insert_settings in ("", "SETTINGS profile = 'default' "):
                result = clique.make_query(
                    f"INSERT INTO `<append=%false>{target}` {insert_settings}SELECT a FROM `{source}` ORDER BY a",
                    settings={"parallel_distributed_insert_select": 1},
                    full_response=True,
                )
                assert_items_equal(read_table(target), rows[2:])
                query_id = result.headers["X-ClickHouse-Query-Id"]
                worker_rows = [
                    row for row in clique.wait_and_get_query_log_rows(query_id)
                    if not row["is_initial_query"]
                ]
                assert len(worker_rows) == 1
                assert worker_rows[0]["query"].startswith("INSERT INTO ")

    @authors("ivanzhukov", "a-dyu")
    def test_multithread_insert_select(self):
        create("table", f"{self.tmp_path}/t_in", attributes={"schema": [{"name": "a", "type": "int64"}]})
        rows = [{"a": i} for i in range(100)]
        write_table(f"{self.tmp_path}/t_in", rows, verbose=False)
        create("table", f"{self.tmp_path}/t_out", attributes={"schema": [{"name": "a", "type": "int64"}]})
        create("table", f"{self.tmp_path}/t_in_sorted", attributes={"schema": [{"name": "a", "type": "int64", "sort_order": "ascending"}]})
        write_table(f"{self.tmp_path}/t_in_sorted", rows, verbose=False)
        create("table", f"{self.tmp_path}/t_out_sorted", attributes={"schema": [{"name": "a", "type": "int64", "sort_order": "ascending"}]})
        create("table", f"{self.tmp_path}/t_out_dynamic", attributes={"dynamic": True, "schema": [{"name": "a", "type": "int64"}]})
        threads_count = 4
        config_patch = {
            "clickhouse": {
                "settings": {
                    "max_threads": threads_count,
                    "max_insert_threads": threads_count,
                    "min_insert_block_size_rows" : 16
                }
            }
        }
        with Clique(1, config_patch=config_patch) as clique:
            # Parallel write is forbidden for dynamic tables.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t_out_dynamic` select * from `{self.tmp_path}/t_in`")

            clique.make_query(f"insert into `{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`",
                              settings={"max_insert_threads": 1})
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == 1

            write_table(f"{self.tmp_path}/t_out", [])

            clique.make_query(f"insert into `{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`")
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == threads_count

            clique.make_query(f"insert into `{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`")
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows + rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == threads_count * 2

            # Parallel overwrite insert is forbidden.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `<append=%false>{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`")

            clique.make_query(f"insert into `<append=%false>{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`",
                              settings={"max_insert_threads": 1})
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == 1

            clique.make_query(f"insert into `<append=%false>{self.tmp_path}/t_in` select * from `{self.tmp_path}/t_in`",
                              settings={"max_insert_threads": 1})
            assert_items_equal(read_table(f"{self.tmp_path}/t_in", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_in/@chunk_count") == 1

            write_table(f"{self.tmp_path}/t_out", [])

            clique.make_query(f"insert into `{self.tmp_path}/t_out` select sum(a) from `{self.tmp_path}/t_in`")
            aggregated_rows = read_table(f"{self.tmp_path}/t_out")
            assert sum(row["a"] for row in aggregated_rows) == sum([row["a"] for row in rows])

            # Parallel insert is forbidden for sorted tables.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t_out_sorted` select * from `{self.tmp_path}/t_in_sorted`")

            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"insert into `{self.tmp_path}/t_out_sorted` select * from `{self.tmp_path}/t_in` order by a")

            write_table(f"{self.tmp_path}/t_out", [])

            # You can still insert ordered data into not sorted tables, but insert order is not guaranteed.
            clique.make_query(f"insert into `{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in` order by a")
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == threads_count

            write_table(f"{self.tmp_path}/t_out", [])

            clique.make_query(f"insert into `{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in_sorted`")
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == threads_count

            clique.make_query(f'create table "{self.tmp_path}/new_table" engine=YtTable() as (select * from "{self.tmp_path}/t_in")')
            assert_items_equal(read_table(f"{self.tmp_path}/new_table", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == threads_count

    @authors("ivanzhukov", "gudqeit")
    def test_distributed_insert_error(self):
        schema = [{"name": "a", "type": "int64"}]
        create("table", f"{self.tmp_path}/t_in", attributes={"schema": schema})
        rows = [{"a": i} for i in range(100)]
        write_table(f"{self.tmp_path}/t_in", rows, verbose=False)
        create("table", f"{self.tmp_path}/t_out", attributes={"schema": schema})

        config_patch = {
            "clickhouse": {
                "settings": {
                    "max_threads": 1,
                    "parallel_distributed_insert_select": 1,
                }
            },
            "yt": {
                "subquery": {
                    "min_data_weight_per_subquery": 1
                }
            }
        }
        with Clique(3, config_patch=config_patch) as clique:
            # Distributed insert as select.
            for _ in range(5):
                number = random.randint(0, 99)
                with raises_yt_error(code=QueryFailedError):
                    clique.make_query(f"insert into `{self.tmp_path}/t_out` select throwIf(a = {{}}, 'Generate error') from `{self.tmp_path}/t_in`".format(number))
                read_table(f"{self.tmp_path}/t_out", verbose=False) == []
                assert get(f"{self.tmp_path}/t_out/@chunk_count") == 0

            # Distributed create as select.
            for _ in range(5):
                number = random.randint(0, 99)
                query = f'create table "{self.tmp_path}/t1" engine YtTable() as select throwIf(a = {{}}, "Generate error") from "{self.tmp_path}/t_in"'.format(number)
                with raises_yt_error(code=QueryFailedError):
                    clique.make_query(query)
                assert not exists(f"{self.tmp_path}/t1")

    @authors("ivanzhukov", "max42")
    def test_create_table_simple(self):
        with Clique(1, config_patch={"yt": {"create_table_default_attributes": {"foo": 42}}}) as clique:
            clique.make_query(
                f'create table "{self.tmp_path}/t"(i64 Int64, ui64 UInt64, str String, dbl Float64, '
                'i32 Int32, dt Date, dtm DateTime) engine YtTable() order by (str, i64)'
            )
            assert normalize_schema(get(f"{self.tmp_path}/t/@schema")) == make_schema(
                [
                    {"name": "str", "type": "string", "sort_order": "ascending", "required": True},
                    {"name": "i64", "type": "int64", "sort_order": "ascending", "required": True},
                    {"name": "ui64", "type": "uint64", "required": True},
                    {"name": "dbl", "type": "double", "required": True},
                    {"name": "i32", "type": "int32", "required": True},
                    {"name": "dt", "type": "date", "required": True},
                    {"name": "dtm", "type": "datetime", "required": True},
                ],
                strict=True,
                unique_keys=False,
            )

            # Table already exists.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(
                    f'create table "{self.tmp_path}/t"(i64 Int64, ui64 UInt64, str String, dbl Float64, i32 Int32) '
                    "engine YtTable() order by (str, i64)"
                )

            clique.make_query(
                f'create table "{self.tmp_path}/t_nullable"(i64 Nullable(Int64), ui64 Nullable(UInt64), str Nullable(String), '
                + "dbl Nullable(Float64), i32 Nullable(Int32), dt Nullable(Date), dtm Nullable(DateTime))"
                  ""
                  "engine YtTable() order by (str, i64)"
            )
            assert normalize_schema(get(f"{self.tmp_path}/t_nullable/@schema")) == make_schema(
                [
                    {"name": "str", "type": "string", "sort_order": "ascending", "required": False},
                    {"name": "i64", "type": "int64", "sort_order": "ascending", "required": False},
                    {"name": "ui64", "type": "uint64", "required": False},
                    {"name": "dbl", "type": "double", "required": False},
                    {"name": "i32", "type": "int32", "required": False},
                    {"name": "dt", "type": "date", "required": False},
                    {"name": "dtm", "type": "datetime", "required": False},
                ],
                strict=True,
                unique_keys=False,
            )

            # No non-trivial expressions.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'create table "{self.tmp_path}/t2"(i64 Int64) engine YtTable() order by (i64 * i64)')

            # Missing key column.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'create table "{self.tmp_path}/t2"(i Int64) engine YtTable() order by j')

            clique.make_query(f"create table \"{self.tmp_path}/t_snappy\"(i Int64) engine YtTable('{{compression_codec=snappy}}')")
            assert get(f"{self.tmp_path}/t_snappy/@compression_codec") == "snappy"

            # Default optimize_for should be scan.
            assert get(f"{self.tmp_path}/t_snappy/@optimize_for") == "scan"

            assert get(f"{self.tmp_path}/t_snappy/@foo") == 42

            # Empty schema.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'create table "{self.tmp_path}/t2" engine YtTable()')

            # Underscore indicates that the columns should be ignored and schema from attributes should
            # be taken.
            clique.make_query(f"create table \"{self.tmp_path}/t2\"(_ UInt8) engine YtTable('{{schema=[{{name=a;type=int64}}]}}')")
            assert get(f"{self.tmp_path}/t2/@schema/0/name") == "a"

            # Column list has higher priority.
            clique.make_query(f"create table \"{self.tmp_path}/t3\"(b String) engine YtTable('{{schema=[{{name=a;type=int64}}]}}')")
            assert get(f"{self.tmp_path}/t3/@schema/0/name") == "b"

    @authors("ivanzhukov", "gudqeit")
    def test_create_table_with_yql_operation_id_and_trash(self):
        with Clique(1) as clique:
            headers = {
                "X-YQL-Operation-Id": "6151ee26d2b70ca7f86498ef5"
            }
            clique.make_query(
                f'create table "{self.tmp_path}/t1"(i64 Int64) engine YtTable()',
                headers=headers
            )
            assert get(f"{self.tmp_path}/t1/@_yql_op_id") == "6151ee26d2b70ca7f86498ef"
            assert len(get(f"{self.tmp_path}/t1/@_yql_op_id")) == 24

            headers = {
                "X-YQL-Operation-Id": "6151ee26d2b70ca7f86498ef56"
            }
            clique.make_query(
                f'create table "{self.tmp_path}/t2"(i64 Int64) engine YtTable()',
                headers=headers
            )
            assert get(f"{self.tmp_path}/t2/@_yql_op_id") == "6151ee26d2b70ca7f86498ef"
            assert len(get(f"{self.tmp_path}/t2/@_yql_op_id")) == 24

            headers = {
                "X-YQL-Operation-Id": "6151ee26d2b"
            }
            clique.make_query(
                f'create table "{self.tmp_path}/t3"(i64 Int64) engine YtTable()',
                headers=headers
            )
            assert get(f"{self.tmp_path}/t3/@_yql_op_id") == "6151ee26d2b"
            assert len(get(f"{self.tmp_path}/t3/@_yql_op_id")) == 11

    @authors("ivanzhukov", "gudqeit")
    def test_create_table_as_select_error(self):
        create("table", f"{self.tmp_path}/s1", attributes={"schema": [{"name": "str", "type": "string"}]})
        write_table(
            f"{self.tmp_path}/s1",
            [
                {"str": "def"},
                {"str": "xyz"},
            ],
        )

        with Clique(1) as clique:
            query = f'create table "{self.tmp_path}/t1" engine YtTable() order by str as select throwIf(str = "xyz", "Generate error") from "{self.tmp_path}/s1"'
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(query)
            assert not exists(f"{self.tmp_path}/t1")

            query = f'create table "{self.tmp_path}/t1" engine YtTable() as select * from "{self.tmp_path}/t1"'
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(query)
            assert not exists(f"{self.tmp_path}/t1")

    @authors("ivanzhukov", "a-dyu")
    def test_create_table_as_select_writer_finish_exception(self):
        create("table", f"{self.tmp_path}/s1", attributes={"schema": [{"name": "a", "type": "int64"}]})
        rows = [{"a": i} for i in range(100)]
        write_table(f"{self.tmp_path}/s1", rows, verbose=False)

        settings = {"chyt.testing.throw_exception_in_writer_finish": 1}

        with Clique(1) as clique:
            with raises_yt_error():
                clique.make_query(
                    f'create table "{self.tmp_path}/t1" engine YtTable() as select * from "{self.tmp_path}/s1"',
                    settings=settings,
                )

            assert clique.get_active_instance_count() == 1

            # This is wrong.
            # assert get("//tmp/s2/@compression_codec") == "snappy"

    @authors("ivanzhukov", "dakovalkov")
    def test_create_table_with_intermediate_nodes(self):
        with Clique(1, config_patch={"yt": {"create_table_default_attributes": {"foo": 42}}}) as clique:
            clique.make_query(
                f'create table "{self.tmp_path}/n1/n2/n3/n4/t"(test Int64) engine YtTable()'
            )
            assert normalize_schema(get(f"{self.tmp_path}/n1/n2/n3/n4/t/@schema")) == make_schema(
                [{"name": "test", "type": "int64", "required": True}],
                strict=True,
                unique_keys=False,
            )

    @authors("ivanzhukov", "dakovalkov")
    def test_create_table_clear_cache(self):
        patch = get_object_attribute_cache_config(15000, 15000, 500, 500)
        with Clique(1, config_patch=patch) as clique:
            create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})

            # Load attributes into cache.
            assert get_schema_from_description(clique.make_query(f'describe "{self.tmp_path}/t"')) == [
                {"name": "a", "type": "Nullable(Int64)"}
            ]

            remove(f"{self.tmp_path}/t")

            # Wait for clearing cache.
            time.sleep(1)

            clique.make_query(f'create table "{self.tmp_path}/t"(b String) engine YtTable()')

            assert get_schema_from_description(clique.make_query(f'describe "{self.tmp_path}/t"')) == [
                {"name": "b", "type": "String"}
            ]

    @authors("ivanzhukov", "dakvalkov")
    def test_automatic_distributed_insert_simple(self):
        schema = [
            {"name": "a", "type": "int64", "required": False},
        ]
        create("table", f"{self.tmp_path}/in", attributes={"schema": schema})
        create("table", f"{self.tmp_path}/out", attributes={"schema": schema})

        chunks = [
            [{"a": 1}, {"a": 1}, {"a": 2}],
            [{"a": 2}, {"a": 3}, {"a": 3}],
        ]
        for chunk in chunks:
            write_table(f"<append=%true>{self.tmp_path}/in", chunk)

        patch = {
            "yt": {
                "subquery": {
                    "min_data_weight_per_thread": 1,
                },
            },
        }

        with Clique(2, config_patch=patch) as clique:
            def get_settings(distributed_insert_stage):
                settings = {
                    "parallel_distributed_insert_select": 1,
                    "chyt.execution.optimize_query_processing_stage": 1,
                    "chyt.execution.distributed_insert_stage": distributed_insert_stage,
                }
                return settings

            def check_output_table(expected_rows, expected_chunk_count):
                assert get(f"{self.tmp_path}/out/@chunk_count") == expected_chunk_count
                rows = read_table(f"{self.tmp_path}/out")
                assert_items_equal(rows, expected_rows)

            expected_rows = [{"a": 1}, {"a": 1}, {"a": 2}, {"a": 2}, {"a": 3}, {"a": 3}]
            expected_distinct_rows = [{"a": 1}, {"a": 2}, {"a": 3}]
            expected_partially_distinct_rows = [{"a": 1}, {"a": 2}, {"a": 2}, {"a": 3}]

            # Simple.
            simple_query = f'insert into "<append=%false>{self.tmp_path}/out" select * from "{self.tmp_path}/in"'

            clique.make_query(simple_query, settings=get_settings('none'))
            check_output_table(expected_rows, 1)

            clique.make_query(simple_query, settings=get_settings('complete'))
            check_output_table(expected_rows, 2)

            # Join.
            join_query = f'''insert into "<append=%false>{self.tmp_path}/out"
                select * from "{self.tmp_path}/in" as x left any join (select * from "{self.tmp_path}/in") as y using a'''

            clique.make_query(join_query, settings=get_settings('none'))
            check_output_table(expected_rows, 1)

            settings = get_settings('complete')
            settings["chyt.execution.distribute_only_global_and_sorted_join"] = 0
            clique.make_query(join_query, settings=settings)
            check_output_table(expected_rows, 2)

            # Order by.
            order_by_query = f'insert into "<append=%false>{self.tmp_path}/out" select * from "{self.tmp_path}/in" order by a'

            clique.make_query(order_by_query, settings=get_settings('complete'))
            check_output_table(expected_rows, 1)

            clique.make_query(order_by_query, settings=get_settings('after_aggregation'))
            check_output_table(expected_rows, 2)

            # Limit.
            limit_query = f'insert into "<append=%false>{self.tmp_path}/out" select * from "{self.tmp_path}/in" limit 10'

            clique.make_query(limit_query, settings=get_settings('complete'))
            check_output_table(expected_rows, 1)

            clique.make_query(limit_query, settings=get_settings('after_aggregation'))
            check_output_table(expected_rows, 2)

            # Distinct.
            distinct_query = f'insert into "<append=%false>{self.tmp_path}/out" select distinct * from "{self.tmp_path}/in"'

            clique.make_query(distinct_query, settings=get_settings('after_aggregation'))
            check_output_table(expected_distinct_rows, 1)

            clique.make_query(distinct_query, settings=get_settings('with_mergeable_state'))
            check_output_table(expected_partially_distinct_rows, 2)

            # Group by.
            group_by_query = f'insert into "<append=%false>{self.tmp_path}/out" select * from "{self.tmp_path}/in" group by *'

            clique.make_query(group_by_query, settings=get_settings('after_aggregation'))
            check_output_table(expected_distinct_rows, 1)

            clique.make_query(group_by_query, settings=get_settings('with_mergeable_state'))
            check_output_table(expected_partially_distinct_rows, 2)

            # Limit by.
            limit_by_query = f'insert into "<append=%false>{self.tmp_path}/out" select * from "{self.tmp_path}/in" limit 1 by *'

            clique.make_query(limit_by_query, settings=get_settings('after_aggregation'))
            check_output_table(expected_distinct_rows, 1)

            clique.make_query(limit_by_query, settings=get_settings('with_mergeable_state'))
            check_output_table(expected_partially_distinct_rows, 2)

            # Simple aggregation.
            simple_aggregation_query = f'insert into "<append=%false>{self.tmp_path}/out" select sum(a) as a from "{self.tmp_path}/in"'

            clique.make_query(simple_aggregation_query, settings=get_settings('after_aggregation'))
            check_output_table([{"a": 12}], 1)

            clique.make_query(simple_aggregation_query, settings=get_settings('with_mergeable_state'))
            check_output_table([{"a": 4}, {"a": 8}], 2)

    @authors("ivanzhukov", "dakovalkov")
    def test_automatic_distributed_insert_ordered_table(self):
        input_schema = [
            {"name": "a", "type": "int64", "sort_order": "ascending", "required": False},
            {"name": "b", "type": "int64", "sort_order": "ascending", "required": False},
            # {"name": "c", "type": "int64", "sort_order": "ascending", "required": False},
            # {"name": "d", "type": "int64", "required": False},
        ]
        output_schema = [
            {"name": "a", "type": "int64", "required": False},
            # {"name": "b", "type": "int64", "required": False},
            # {"name": "c", "type": "int64", "required": False},
            # {"name": "d", "type": "int64", "required": False},
        ]
        create("table", f"{self.tmp_path}/in", attributes={"schema": input_schema})
        create("table", f"{self.tmp_path}/out", attributes={"schema": output_schema})

        chunks = [
            [{"a": 1, "b": 1}, {"a": 1, "b": 1}, {"a": 2, "b": 2}],
            [{"a": 2, "b": 2}, {"a": 3, "b": 3}, {"a": 3, "b": 3}],
        ]
        for chunk in chunks:
            write_table(f"<append=%true>{self.tmp_path}/in", chunk)

        patch = {
            "yt": {
                "subquery": {
                    "min_data_weight_per_thread": 1,
                },
            },
        }

        with Clique(2, config_patch=patch) as clique:
            def get_settings(distributed_insert_stage):
                settings = {
                    "parallel_distributed_insert_select": 1,
                    "chyt.execution.optimize_query_processing_stage": 1,
                    "chyt.execution.allow_switch_to_sorted_pool": 1,
                    "chyt.execution.allow_key_truncating": 1,
                    "chyt.execution.distributed_insert_stage": distributed_insert_stage,
                }
                return settings

            def check_output_table(expected_rows, expected_chunk_count):
                assert get(f"{self.tmp_path}/out/@chunk_count") == expected_chunk_count
                rows = read_table(f"{self.tmp_path}/out")
                assert_items_equal(rows, expected_rows)

            expected_distinct_rows = [{"a": 1}, {"a": 2}, {"a": 3}]

            group_by_key_column_query = f'insert into "<append=%false>{self.tmp_path}/out" select a from "{self.tmp_path}/in" group by a'
            clique.make_query(group_by_key_column_query, settings=get_settings('complete'))
            check_output_table(expected_distinct_rows, 2)

            group_by_subkey_column_query = f'insert into "<append=%false>{self.tmp_path}/out" select b as a from "{self.tmp_path}/in" group by b'
            clique.make_query(group_by_subkey_column_query, settings=get_settings('complete'))
            check_output_table(expected_distinct_rows, 1)

            group_by_long_key_query = f'insert into "<append=%false>{self.tmp_path}/out" select a from "{self.tmp_path}/in" group by a, b'
            clique.make_query(group_by_long_key_query, settings=get_settings('complete'))
            check_output_table(expected_distinct_rows, 2)

            group_by_with_join_query = f'''insert into "<append=%false>{self.tmp_path}/out"
                select a from "{self.tmp_path}/in" as x join "{self.tmp_path}/in" as y using a, b
                group by a'''
            clique.make_query(group_by_with_join_query, settings=get_settings('complete'))
            check_output_table(expected_distinct_rows, 2)

    @authors("ivanzhukov", "barykinni")
    def test_directory_database_modification(self):
        root = f"{self.tmp_path}/root"
        create("map_node", root)

        with Clique(1, config_patch={"yt": {"database_directories": {"my_db": root}}}) as clique:
            clique.make_query("CREATE TABLE my_db.my_table(str String) ENGINE YtTable()")
            assert clique.make_query("SHOW TABLES FROM my_db") == [{"name": "my_table"}]

            clique.make_query("INSERT INTO my_db.my_table VALUES ('privet')")
            assert clique.make_query("SELECT str FROM my_db.my_table") == [{"str": "privet"}]

            clique.make_query("RENAME TABLE my_db.my_table TO my_db.my_table_renamed")
            assert clique.make_query("SELECT str FROM my_db.my_table_renamed") == [{"str": "privet"}]
            assert clique.make_query("SHOW TABLES FROM my_db") == [{"name": "my_table_renamed"}]

            clique.make_query("CREATE TABLE my_db.other_table(i64 Int64) ENGINE YtTable()")
            clique.make_query("EXCHANGE TABLES my_db.my_table_renamed AND my_db.other_table")
            assert clique.make_query("SELECT str FROM my_db.other_table") == [{"str": "privet"}]

            clique.make_query("TRUNCATE TABLE my_db.other_table")
            assert clique.make_query("SELECT count(*) FROM my_db.other_table") == [{"count()": 0}]

            clique.make_query("DROP TABLE IF EXISTS my_db.unknown_table")

            clique.make_query("DROP TABLE my_db.my_table_renamed")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query("DROP TABLE my_db.my_table_renamed")

            assert clique.make_query("SHOW TABLES FROM my_db") == [{"name": "other_table"}]


class TestMutationsSharedClique(ClickHouseTestBaseWithSharedClique):
    NUM_TEST_PARTITIONS = 2

    @authors("ivanzhukov", "max42")
    def test_insert_values(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "i64", "type": "int64"},
                    {"name": "ui64", "type": "uint64"},
                    {"name": "str", "type": "string"},
                    {"name": "dbl", "type": "double"},
                    {"name": "bool", "type": "boolean"},
                ]
            },
        )
        clique.make_query(f'insert into "{self.tmp_path}/t"(i64) values (1), (-2)')
        clique.make_query(f'insert into "{self.tmp_path}/t"(ui64) values (7), (8)')
        clique.make_query(f'insert into "{self.tmp_path}/t"(str) values (2)')
        clique.make_query(f"insert into \"{self.tmp_path}/t\"(i64, ui64, str, dbl, bool) values (-1, 1, 'abc', 3.14, 1)")
        clique.make_query(f'insert into "{self.tmp_path}/t"(i64, ui64, str, dbl, bool) values (NULL, NULL, NULL, NULL, NULL)')
        assert_items_equal(read_table(f"{self.tmp_path}/t"), [
            {"i64": 1, "ui64": None, "str": None, "dbl": None, "bool": None},
            {"i64": -2, "ui64": None, "str": None, "dbl": None, "bool": None},
            {"i64": None, "ui64": 7, "str": None, "dbl": None, "bool": None},
            {"i64": None, "ui64": 8, "str": None, "dbl": None, "bool": None},
            {"i64": None, "ui64": None, "str": "2", "dbl": None, "bool": None},
            {"i64": -1, "ui64": 1, "str": "abc", "dbl": 3.14, "bool": True},
            {"i64": None, "ui64": None, "str": None, "dbl": None, "bool": None},
        ])
        assert get(f"{self.tmp_path}/t/@chunk_count") == 5
        clique.make_query(f"insert into \"<append=%false>{self.tmp_path}/t\" values (-2, 2, 'xyz', 2.71, 0)")
        assert_items_equal(read_table(f"{self.tmp_path}/t"), [
            {"i64": -2, "ui64": 2, "str": "xyz", "dbl": 2.71, "bool": False},
        ])
        assert get(f"{self.tmp_path}/t/@chunk_count") == 1

    @authors("ivanzhukov", "buyval01")
    def test_insert_datetime_values(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "datetime", "type": "datetime"},
                    {"name": "datetime64", "type": "datetime64"},
                    {"name": "timestamp", "type": "timestamp"},
                    {"name": "timestamp64", "type": "timestamp64"},
                    {"name": "interval", "type": "interval"},
                    {"name": "interval64", "type": "interval64"},
                ]
            },
        )
        clique.make_query(f'insert into "{self.tmp_path}/t"(datetime) values (42), (12)')
        clique.make_query(f'insert into "{self.tmp_path}/t"(datetime64) values (-42), (100)')
        clique.make_query(f'insert into "{self.tmp_path}/t"(timestamp) values (52)')
        clique.make_query(f'insert into "{self.tmp_path}/t"(timestamp64) values (-169)')
        clique.make_query(f'insert into "{self.tmp_path}/t"(interval) values (13)')
        clique.make_query(f'insert into "{self.tmp_path}/t"(interval64) values (-13)')
        clique.make_query(f'insert into "{self.tmp_path}/t" values (NULL, NULL, NULL, NULL, NULL, NULL)')
        assert_items_equal(read_table(f"{self.tmp_path}/t"), [
            {"datetime": 42, "datetime64": None, "timestamp": None, "timestamp64": None, "interval": None, "interval64": None},
            {"datetime": 12, "datetime64": None, "timestamp": None, "timestamp64": None, "interval": None, "interval64": None},
            {"datetime": None, "datetime64": -42, "timestamp": None, "timestamp64": None, "interval": None, "interval64": None},
            {"datetime": None, "datetime64": 100, "timestamp": None, "timestamp64": None, "interval": None, "interval64": None},
            {"datetime": None, "datetime64": None, "timestamp": 52, "timestamp64": None, "interval": None, "interval64": None},
            {"datetime": None, "datetime64": None, "timestamp": None, "timestamp64": -169, "interval": None, "interval64": None},
            {"datetime": None, "datetime64": None, "timestamp": None, "timestamp64": None, "interval": 13, "interval64": None},
            {"datetime": None, "datetime64": None, "timestamp": None, "timestamp64": None, "interval": None, "interval64": -13},
            {"datetime": None, "datetime64": None, "timestamp": None, "timestamp64": None, "interval": None, "interval64": None},
        ])

    @authors("ivanzhukov", "gudqeit")
    def test_create_table_with_yql_operation_id(self, clique):
        headers = {
            "X-YQL-Operation-Id": "6151ee26d2b70ca7f86498ef"
        }

        clique.make_query(
            f'create table "{self.tmp_path}/t"(i64 Int64) engine YtTable()',
            headers=headers
        )
        assert get(f"{self.tmp_path}/t/@_yql_op_id") == "6151ee26d2b70ca7f86498ef"

    @authors("ivanzhukov", "max42")
    def test_create_table_as_select(self, clique):
        create(
            "table",
            f"{self.tmp_path}/s1",
            attributes={
                "schema": [
                    {"name": "i64", "type": "int64"},
                    {"name": "ui64", "type": "uint64"},
                    {"name": "str", "type": "string"},
                    {"name": "dbl", "type": "double"},
                    {"name": "bool", "type": "boolean"},
                ]
            },
        )
        write_table(
            f"{self.tmp_path}/s1",
            [
                {"i64": -1, "ui64": 3, "str": "def", "dbl": 3.14, "bool": True},
                {"i64": 2, "ui64": 7, "str": "xyz", "dbl": 2.78, "bool": False},
            ],
        )

        clique.make_query(f'create table "{self.tmp_path}/t1" engine YtTable() order by i64 as select * from "{self.tmp_path}/s1"')

        assert read_table(f"{self.tmp_path}/t1") == [
            {"i64": -1, "ui64": 3, "str": "def", "dbl": 3.14, "bool": 1},
            {"i64": 2, "ui64": 7, "str": "xyz", "dbl": 2.78, "bool": 0},
        ]

    @authors("ivanzhukov", "max42")
    def test_create_table_as_table(self, clique):
        schema = [
            {"name": "i64", "type": "int64", "required": False, "sort_order": "ascending"},
            {"name": "ui64", "type": "uint64", "required": False},
            {"name": "str", "type": "string", "required": False},
            {"name": "dbl", "type": "double", "required": False},
            {"name": "bool", "type": "boolean", "required": False},
        ]
        create("table", f"{self.tmp_path}/s1", attributes={"schema": schema, "compression_codec": "snappy"})

        clique.make_query(f'show create table "{self.tmp_path}/s1"')
        clique.make_query(f'create table "{self.tmp_path}/s2" as "{self.tmp_path}/s1" engine YtTable() order by i64')
        assert normalize_schema(get(f"{self.tmp_path}/s2/@schema")) == make_schema(
            schema, strict=True, unique_keys=False
        )


@enable_sequoia
class TestMutationsSharedCliqueSequoia(TestMutationsSharedClique):
    pass


@enable_sequoia
class TestMutationsSequoia(TestMutations):
    pass
