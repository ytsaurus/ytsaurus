from base import (ClickHouseTestBase, ClickHouseTestBaseWithSharedClique, Clique,
                  QueryFailedError, enable_sequoia)

from yt_commands import (create, write_table, authors, raises_yt_error, print_debug, get, create_dynamic_table,
                         insert_rows, sync_mount_table, sync_create_cells)

import random
import copy
import pytest


class TestJoinAndIn(ClickHouseTestBaseWithSharedClique):
    NUM_TEST_PARTITIONS = 6

    @authors("ivanzhukov", "max42")
    def test_global_join(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={"schema": [{"name": "a", "type": "int64"}, {"name": "b", "type": "string"}]},
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={"schema": [{"name": "c", "type": "int64"}, {"name": "d", "type": "string"}]},
        )
        create(
            "table",
            f"{self.tmp_path}/t3",
            attributes={"schema": [{"name": "a", "type": "int64"}, {"name": "e", "type": "double"}]},
        )
        write_table(f"{self.tmp_path}/t1", [{"a": 42, "b": "qwe"}, {"a": 27, "b": "xyz"}])
        write_table(f"{self.tmp_path}/t2", [{"c": 42, "d": "asd"}, {"c": -1, "d": "xyz"}])
        write_table(f"{self.tmp_path}/t3", [{"a": 42, "e": 3.14}, {"a": 27, "e": 2.718}])
        expected = [{"a": 42, "b": "qwe", "c": 42, "d": "asd"}]
        assert clique.make_query(f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t2" t2 on t1.a = t2.c') == expected
        assert clique.make_query(f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t2" t2 on t2.c = t1.a') == expected

        expected_on = [{"a": 27, "b": "xyz", "t3.a": 27, "e": 2.718}, {"a": 42, "b": "qwe", "t3.a": 42, "e": 3.14}]
        expected_using = [{"a": 27, "b": "xyz", "e": 2.718}, {"a": 42, "b": "qwe", "e": 3.14}]
        assert clique.make_query(f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t3" t3'
                                 ' using a order by a') == expected_using
        assert clique.make_query(f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t3" t3'
                                 ' on t1.a = t3.a order by a') == expected_on
        assert clique.make_query(f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t3" t3 '
                                 'on t3.a = t1.a order by a') == expected_on
        assert clique.make_query(f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t3" t3 '
                                 'on t1.a = t3.a order by t1.a') == expected_on
        assert clique.make_query(f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t3" t3 '
                                 'on t3.a = t1.a order by t3.a') == expected_on

        assert clique.make_query(f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t2" t2 on t1.a = t2.c') == expected
        assert clique.make_query(f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t2" t2 on t2.c = t1.a') == expected
        assert (
            clique.make_query(f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t3" t3 using a order by a')
            == expected_using
        )

    @authors("ivanzhukov", "max42")
    def test_global_in(self, clique):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64", "required": True}]})
        create("table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "a", "type": "int64", "required": True}]})
        write_table(f"{self.tmp_path}/t1", [{"a": 1}, {"a": 3}, {"a": -42}])
        write_table(f"{self.tmp_path}/t2", [{"a": 5}, {"a": 42}, {"a": 3}, {"a": 1}])
        expected = [{"a": 1}, {"a": 3}]
        assert clique.make_query(f'select a from "{self.tmp_path}/t1" where a global in '
                                 f'(select * from "{self.tmp_path}/t2") order by a') == expected
        assert clique.make_query(f'select a from "{self.tmp_path}/t2" where a global in '
                                 f'(select * from "{self.tmp_path}/t1") order by a') == expected

        assert list(clique.make_query(f'select toInt64(42) global in (select * from "{self.tmp_path}/t2")')[0].values()) == [1]
        assert list(clique.make_query(f'select toInt64(43) global in (select * from "{self.tmp_path}/t2")')[0].values()) == [0]

        assert list(clique.make_query(f'select toInt64(42) global in (select * from "{self.tmp_path}/t2") '
                                      f'from "{self.tmp_path}/t1" limit 1')[0].values()) == [1]
        assert list(clique.make_query(f'select toInt64(43) global in (select * from "{self.tmp_path}/t2") '
                                      f'from "{self.tmp_path}/t1" limit 1')[0].values()) == [0]

    @authors("ivanzhukov", "max42")
    @pytest.mark.parametrize("key_sort_order, subkey_sort_order", [
        ("ascending", None),
        ("ascending", "ascending"),
        ("ascending", "descending"),
        ("descending", None),
    ])
    def test_sorted_join_simple(self, clique, key_sort_order, subkey_sort_order):
        subkey_schema = ([{"name": "subkey", "type": "int64", "sort_order": subkey_sort_order}]
                         if subkey_sort_order else [])
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "required": True, "sort_order": key_sort_order},
                    *subkey_schema,
                    {"name": "lhs", "type": "string", "required": True},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "required": True, "sort_order": key_sort_order},
                    *subkey_schema,
                    {"name": "rhs", "type": "string", "required": True},
                ]
            },
        )
        lhs_rows = [
            [{"key": 1, "lhs": "foo1"}],
            [{"key": 2, "lhs": "foo2"}, {"key": 3, "lhs": "foo3"}],
            [{"key": 4, "lhs": "foo4"}],
        ]
        rhs_rows = [
            [{"key": 1, "rhs": "bar1"}, {"key": 2, "rhs": "bar2"}],
            [{"key": 3, "rhs": "bar3"}, {"key": 4, "rhs": "bar4"}],
        ]

        if key_sort_order == "descending":
            lhs_rows = [rows[::-1] for rows in lhs_rows[::-1]]
            rhs_rows = [rows[::-1] for rows in rhs_rows[::-1]]

        if subkey_sort_order:
            for rows in lhs_rows + rhs_rows:
                for row in rows:
                    row["subkey"] = 0

        for rows in lhs_rows:
            write_table(f"<append=%true>{self.tmp_path}/t1", rows)
        for rows in rhs_rows:
            write_table(f"<append=%true>{self.tmp_path}/t2", rows)

        expected = [
            {"key": 1, "lhs": "foo1", "rhs": "bar1"},
            {"key": 2, "lhs": "foo2", "rhs": "bar2"},
            {"key": 3, "lhs": "foo3", "rhs": "bar3"},
            {"key": 4, "lhs": "foo4", "rhs": "bar4"},
        ]
        join_keys = "key, subkey" if subkey_sort_order else "key"
        # TODO(buyval01): Clarify why this test needs three instances.
        settings = {"chyt.testing.local_clique_size": 3}
        assert clique.make_query(
            f'select key, lhs, rhs from "{self.tmp_path}/t1" t1 join "{self.tmp_path}/t2" t2 '
            f'using ({join_keys}) order by key',
            settings=settings,
        ) == expected
        assert clique.make_query(
            f'select key, lhs, rhs from "{self.tmp_path}/t1" t1 join "{self.tmp_path}/t2" t2 '
            'on t1.key = t2.key order by key',
            settings=settings,
        ) == expected

    @authors("ivanzhukov", "max42")
    def test_right_or_full_join_simple(self):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "lhs", "type": "string", "required": True},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "rhs", "type": "string", "required": True},
                ]
            },
        )
        lhs_rows = [
            {"key": 0, "lhs": "foo0"},
            {"key": 1, "lhs": "foo1"},
            {"key": 3, "lhs": "foo3"},
            {"key": 7, "lhs": "foo7"},
            {"key": 8, "lhs": "foo8"},
        ]
        rhs_rows = [
            {"key": 0, "rhs": "bar0"},
            {"key": 0, "rhs": "bar0"},
            {"key": 2, "rhs": "bar2"},
            {"key": 4, "rhs": "bar4"},
            {"key": 9, "rhs": "bar9"},
        ]

        for row in lhs_rows:
            write_table(f"<append=%true>{self.tmp_path}/t1", [row])
        for row in rhs_rows:
            write_table(f"<append=%true>{self.tmp_path}/t2", [row])

        with Clique(2) as clique:
            expected_right = [
                {"key": 0, "lhs": "foo0", "rhs": "bar0"},
                {"key": 0, "lhs": "foo0", "rhs": "bar0"},
                {"key": 2, "lhs": None, "rhs": "bar2"},
                {"key": 4, "lhs": None, "rhs": "bar4"},
                {"key": 9, "lhs": None, "rhs": "bar9"},
            ]
            expected_full = [
                {"key": 0, "lhs": "foo0", "rhs": "bar0"},
                {"key": 0, "lhs": "foo0", "rhs": "bar0"},
                {"key": 1, "lhs": "foo1", "rhs": None},
                {"key": 2, "lhs": None, "rhs": "bar2"},
                {"key": 3, "lhs": "foo3", "rhs": None},
                {"key": 4, "lhs": None, "rhs": "bar4"},
                {"key": 7, "lhs": "foo7", "rhs": None},
                {"key": 8, "lhs": "foo8", "rhs": None},
                {"key": 9, "lhs": None, "rhs": "bar9"},
            ]
            assert (
                clique.make_query(
                    f'select key, lhs, rhs from "{self.tmp_path}/t1" t1 global right join "{self.tmp_path}/t2" t2 using key order by key'
                )
                == expected_right
            )
            assert (
                clique.make_query(
                    f'select key, lhs, rhs from "{self.tmp_path}/t1" t1 global full join "{self.tmp_path}/t2" t2 using key order by key'
                )
                == expected_full
            )

    @authors("ivanzhukov", "max42")
    def test_tricky_join(self):
        # CHYT-240.
        create(
            "table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]}
        )
        create(
            "table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]}
        )
        write_table(f"{self.tmp_path}/t1", [{"key": 0}, {"key": 1}])
        write_table(f"<append=%true>{self.tmp_path}/t1", [{"key": 2}, {"key": 3}])
        write_table(f"{self.tmp_path}/t2", [{"key": 0}, {"key": 1}])
        write_table(f"<append=%true>{self.tmp_path}/t2", [{"key": 4}, {"key": 5}])
        write_table(f"<append=%true>{self.tmp_path}/t2", [{"key": 6}, {"key": 7}])
        write_table(f"<append=%true>{self.tmp_path}/t2", [{"key": 8}, {"key": 9}])
        with Clique(2, config_patch={"yt": {"subquery": {"min_data_weight_per_thread": 5000}}}) as clique:
            assert clique.make_query(f'select * from "{self.tmp_path}/t1" t1 join "{self.tmp_path}/t2" t2 using key') == [
                {"key": 0},
                {"key": 1},
            ]

    @authors("ivanzhukov", "max42")
    def test_sorted_join_with_wider_key_condition(self):
        # CHYT-487.
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [
            {"name": "key", "type": "int64", "sort_order": "ascending"}
        ]})
        create("table", f"{self.tmp_path}/t2", attributes={"schema": [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "subkey", "type": "int64", "sort_order": "ascending"}
        ]})
        write_table(f"{self.tmp_path}/t1", [{"key": 1}, {"key": 5}, {"key": 7}, {"key": 10}])
        write_table(f"<append=%true>{self.tmp_path}/t2", [{"key": 5, "subkey": 42}])
        write_table(f"<append=%true>{self.tmp_path}/t2", [{"key": 7, "subkey": -1}])
        write_table(f"<append=%true>{self.tmp_path}/t2", [{"key": 10, "subkey": 42}])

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
            assert clique.make_query_and_validate_read_row_count(
                f'select * from "{self.tmp_path}/t1" t1 inner join "{self.tmp_path}/t2" t2 using key where t2.subkey == 42',
                exact=6) == [{"key": 5, "subkey": 42},
                             {"key": 10, "subkey": 42}]

    @authors("ivanzhukov", "max42")
    def test_join_under_different_names(self, clique):
        # CHYT-270.
        create(
            "table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "key1", "type": "int64", "sort_order": "ascending"}]}
        )
        create(
            "table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "key2", "type": "int64", "sort_order": "ascending"}]}
        )
        for i in range(3):
            write_table(f"<append=%true>{self.tmp_path}/t1", [{"key1": i}])
            write_table(f"<append=%true>{self.tmp_path}/t2", [{"key2": i}])
        assert (
            len(
                clique.make_query(
                    f'select * from "{self.tmp_path}/t1" A inner join "{self.tmp_path}/t2" B on A.key1 = B.key2 where '
                    "A.key1 in (1, 2) and B.key2 in (2, 3)"
                )
            )
            == 1
        )

    @authors("ivanzhukov", "max42")
    def test_tricky_join2(self, clique):
        # CHYT-273.
        create(
            "table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]}
        )
        create(
            "table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]}
        )
        write_table(f"{self.tmp_path}/t1", [{"key": 0}, {"key": 1}])
        write_table(f"{self.tmp_path}/t2", [{"key": 4}, {"key": 5}])
        assert (
            len(
                clique.make_query(
                    f'select * from "{self.tmp_path}/t1" A inner join "{self.tmp_path}/t2" B on A.key = B.key where ' "A.key = 1"
                )
            )
            == 0
        )

    @authors("ivanzhukov", "max42", "buyval01")
    def test_non_primitive_key_expression_join(self, clique):
        # CHYT-323.
        create(
            "table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]}
        )
        create(
            "table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]}
        )
        write_table(f"{self.tmp_path}/t1", [{"key": 42}])
        write_table(f"{self.tmp_path}/t2", [{"key": 43}])
        assert clique.make_query(f'select A.key as A_key, B.key as B_key from "{self.tmp_path}/t1" A inner join "{self.tmp_path}/t2" B on A.key + 1 = B.key') == [
            {"A_key": 42, "B_key": 43}
        ]

    @authors("ivanzhukov", "max42", "buyval01")
    def test_cross_join(self, clique):
        # CHYT-445.
        create(
            "table",
            f"{self.tmp_path}/t1_sorted",
            attributes={"schema": [{"name": "key1", "type": "int64", "sort_order": "ascending"}]},
        )
        create("table", f"{self.tmp_path}/t1_not_sorted", attributes={"schema": [{"name": "key1", "type": "int64"}]})
        create(
            "table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "key2", "type": "int64", "sort_order": "ascending"}]}
        )
        write_table(f"<append=%true>{self.tmp_path}/t1_sorted", [{"key1": 1}])
        write_table(f"<append=%true>{self.tmp_path}/t1_sorted", [{"key1": 2}])
        write_table(f"<append=%true>{self.tmp_path}/t1_not_sorted", [{"key1": 1}])
        write_table(f"<append=%true>{self.tmp_path}/t1_not_sorted", [{"key1": 2}])
        write_table(f"{self.tmp_path}/t2", [{"key2": 3}, {"key2": 4}])

        def expected_result(left_rows):
            result = []
            for row in left_rows:
                for key2 in (3, 4):
                    result_row = copy.deepcopy(row)
                    result_row["key2"] = key2
                    result.append(result_row)
            return result

        for tp in ("sorted", "not_sorted"):
            assert clique.make_query(
                f"select * from `{self.tmp_path}/t1_{{}}` t1 cross join `{self.tmp_path}/t2` t2 order by (key1, key2)".format(tp)
            ) == expected_result([{"key1": 1}, {"key1": 2}])
            assert clique.make_query(
                f"select * from `{self.tmp_path}/t1_{{}}` t1 cross join `{self.tmp_path}/t2` t2 "
                "where key1 == 1 order by (key1, key2)".format(tp)
            ) == expected_result([{"key1": 1}])

        query = f"""
            with candidate_a as (
                select max(key1) as key2 from "{self.tmp_path}/t1_{tp}"
            ), candidate_b as (
                select min(key1) as key3 from "{self.tmp_path}/t1_{tp}"
            )
            select logs.key1, key2, key3
            from "{self.tmp_path}/t1_{tp}" as logs
            cross join candidate_a
            cross join candidate_b
            order by logs.key1
        """
        assert clique.make_query(query) == [
            {"key1": 1, "key2": 2, "key3": 1},
            {"key1": 2, "key2": 2, "key3": 1},
        ]

    @authors("ivanzhukov", "max42")
    def test_join_dynamic_tables_with_dynamic_stores(self, clique):
        # CHYT-547.
        sync_create_cells(1)
        create_dynamic_table(f"{self.tmp_path}/t1", schema=[{"name": "k", "type": "int64", "sort_order": "ascending"},
                             {"name": "v", "type": "string"}], enable_dynamic_store_read=True)
        create_dynamic_table(f"{self.tmp_path}/t2", schema=[{"name": "k", "type": "int64", "sort_order": "ascending"},
                             {"name": "v", "type": "string"}], enable_dynamic_store_read=True)
        sync_mount_table(f"{self.tmp_path}/t1")
        sync_mount_table(f"{self.tmp_path}/t2")
        insert_rows(f"{self.tmp_path}/t1", [{"k": 1, "v": "a1"}, {"k": 3, "v": "a3"}, {"k": 4, "v": "a4"}, {"k": 7, "v": "a7"}])
        insert_rows(f"{self.tmp_path}/t2", [{"k": 2, "v": "b2"}, {"k": 3, "v": "b3"}, {"k": 6, "v": "b6"}, {"k": 7, "v": "b7"}])
        assert clique.make_query(f"select k, t1.v v1, t2.v v2 from `{self.tmp_path}/t1` t1 join `{self.tmp_path}/t2` t2 using k") == [
            {"k": 3, "v1": "a3", "v2": "b3"}, {"k": 7, "v1": "a7", "v2": "b7"},
        ]

    @authors("ivanzhukov", "dakovalkov")
    def test_filter_joined_subquery(self):
        create(
            "table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]}
        )
        create(
            "table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]}
        )
        for i in range(3):
            write_table(f"<append=%true>{self.tmp_path}/t1", [{"key": i}])
            write_table(f"<append=%true>{self.tmp_path}/t2", [{"key": i}])

        patch = {
            "yt": {
                "subquery": {
                    "min_data_weight_per_thread": 1,
                },
                "settings": {
                    "execution": {
                        "enable_min_max_filtering": False,
                    },
                },
            },
            "clickhouse": {
                "settings": {
                    "optimize_move_to_prewhere": False,
                },
            },
        }

        with Clique(3, config_patch=patch) as clique:
            expected_result = [{"key": i} for i in range(3)]

            settings = {
                # Disable limit explicitly.
                "chyt.execution.min_data_weight_per_secondary_query": 0,
                "chyt.execution.filter_joined_subquery_by_sort_key": 0,
                # This optimization is required to propagate where condition from subquery to table.
                "enable_optimize_predicate_expression": 1,
                "chyt.execution.distribute_only_global_and_sorted_join": 0,
            }

            query = f'select * from "{self.tmp_path}/t1" as a join "{self.tmp_path}/t2" as b using key order by key'

            # Two yt table sorted join. Secondary query reads 1 row from left and 1 row from right table.
            assert clique.make_query_and_validate_read_row_count(query, exact=6, settings=settings) == expected_result

            query = f'select * from "{self.tmp_path}/t1" as a join (select * from "{self.tmp_path}/t2") as b using key order by key'

            # Without bound conditions. Secondary query reads 1 row from left table and the whole right table (3 row).
            assert clique.make_query_and_validate_read_row_count(query, exact=12, settings=settings) == expected_result

            # With bound conditions. Secondary query reads only 1 row from left and 1 row from right table.
            settings["chyt.execution.filter_joined_subquery_by_sort_key"] = 1
            assert clique.make_query_and_validate_read_row_count(query, exact=6, settings=settings) == expected_result

    @authors("ivanzhukov", "dakovalkov")
    def test_complex_join_key(self):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "subkey", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "subkey2", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "lvalue", "type": "string", "required": True},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "subkey", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "subkey2", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "rvalue", "type": "string", "required": True},
                ]
            },
        )
        lhs_rows = [
            {"key": 0, "subkey": 0, "subkey2": 0, "lvalue": "value0"},
            {"key": 5, "subkey": 5, "subkey2": 5, "lvalue": "value5"},
        ]
        rhs_rows = [
            {"key": 0, "subkey": 0, "subkey2": 0, "rvalue": "value0"},
            {"key": 5, "subkey": 5, "subkey2": 5, "rvalue": "value5"},
        ]

        for row in lhs_rows:
            write_table(f"<append=%true>{self.tmp_path}/t1", [row])
        for row in rhs_rows:
            write_table(f"<append=%true>{self.tmp_path}/t2", [row])

        patch = {
            "yt": {
                "subquery": {
                    "min_data_weight_per_thread": 1,
                },
            },
        }

        with Clique(2, config_patch=patch) as clique:
            query = f'select key from "{self.tmp_path}/t1" join "{self.tmp_path}/t2" using key, subkey2 order by key'
            assert clique.make_query(query) == [{"key": 0}, {"key": 5}]

            query = f'select key from "{self.tmp_path}/t1" a join "{self.tmp_path}/t2" b on a.key=b.key and a.subkey=b.subkey2 order by key'
            assert clique.make_query(query) == [{"key": 0}, {"key": 5}]

            query = f'select key from "{self.tmp_path}/t1" a join "{self.tmp_path}/t2" b on a.lvalue=b.rvalue and a.key=b.key order by key'
            assert clique.make_query(query) == [{"key": 0}, {"key": 5}]

            # Not a key prefix.
            # TODO(buyval01): add checks that distribution goes according to the first table.
            query = f'select key from "{self.tmp_path}/t1" join "{self.tmp_path}/t2" using subkey, subkey2 order by key'

            # Expressions.
            query = f'''select key from "{self.tmp_path}/t1" a join "{self.tmp_path}/t2" b
                       on a.key = b.key and abs(a.subkey * 10 + 25) = abs(b.subkey * 20 - 25)
                       order by key'''
            assert clique.make_query(query) == [{"key": 0}, {"key": 5}]

            query = f'select key from "{self.tmp_path}/t1" a join "{self.tmp_path}/t2" b on a.key=b.subkey and a.subkey=b.key'
            assert clique.make_query(query) == [{"key": 0}, {"key": 5}]

            query = f'''select key from "{self.tmp_path}/t1" a
                       full join "{self.tmp_path}/t2" b
                       on a.key = (intDiv(b.subkey, 5) * 5)
                       order by key'''
            assert clique.make_query(query) == [{"key": 0}, {"key": 5}]

            query = f'''select key from "{self.tmp_path}/t1" a
                       full join (select * from "{self.tmp_path}/t2") b
                       on a.key = (intDiv(b.subkey, 5) * 5)
                       order by key'''
            assert clique.make_query(query) == [{"key": 0}, {"key": 5}]

    @authors("ivanzhukov", "dakovalkov")
    def test_nulls_in_right_and_full_join(self):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "subkey", "type": "int64", "sort_order": "ascending"},
                    {"name": "lvalue", "type": "string"},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64"},
                    {"name": "subkey", "type": "int64"},
                    {"name": "rvalue", "type": "string"},
                ]
            },
        )

        lhs_rows = [
            {"key": None, "subkey": 0, "lvalue": "value0"},
            {"key": 2, "subkey": 2, "lvalue": "value1"},
            {"key": 4, "subkey": None, "lvalue": "value2"},
            {"key": 6, "subkey": 6, "lvalue": "value3"},
        ]
        rhs_rows = [
            {"key": None, "subkey": 0, "rvalue": "value0"},
            {"key": 2, "subkey": 2, "rvalue": "value1"},
            {"key": 4, "subkey": None, "rvalue": "value2"},
            {"key": 6, "subkey": 6, "rvalue": "value3"},
        ]

        for row in lhs_rows:
            write_table(f"<append=%true>{self.tmp_path}/t1", [row])
        for row in rhs_rows:
            write_table(f"<append=%true>{self.tmp_path}/t2", [row])

        patch = {
            "yt": {
                "subquery": {
                    "min_data_weight_per_thread": 1,
                },
            },
        }

        with Clique(2, config_patch=patch) as clique:
            expected_right = [
                {"key": 2, "subkey": 2, "lvalue": "value1", "rvalue": "value1"},
                {"key": 4, "subkey": None, "lvalue": None, "rvalue": "value2"},
                {"key": 6, "subkey": 6, "lvalue": "value3", "rvalue": "value3"},
                {"key": None, "subkey": 0, "lvalue": None, "rvalue": "value0"},
            ]
            expected_full = [
                {"key": 2, "subkey": 2, "lvalue": "value1", "rvalue": "value1"},
                {"key": 4, "subkey": None, "lvalue": "value2", "rvalue": None},
                {"key": 4, "subkey": None, "lvalue": None, "rvalue": "value2"},
                {"key": 6, "subkey": 6, "lvalue": "value3", "rvalue": "value3"},
                {"key": None, "subkey": 0, "lvalue": "value0", "rvalue": None},
                {"key": None, "subkey": 0, "lvalue": None, "rvalue": "value0"},
            ]

            query = f'''select * from "{self.tmp_path}/t1"
                       {{}} join (select * from "{self.tmp_path}/t2") as b
                       using key, subkey
                       order by key, subkey, lvalue, rvalue'''

            assert clique.make_query(query.format("right")) == expected_right
            assert clique.make_query(query.format("full")) == expected_full

    @authors("ivanzhukov", "gudqeit")
    def test_join_and_missing_with_statement(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                ]
            },
        )
        rows = [{"a": 2}]
        write_table(f"{self.tmp_path}/t", rows)

        query = f'''with b as (select * from "{self.tmp_path}/t"),
                   c as (select * from "{self.tmp_path}/t")
                   select * from "{self.tmp_path}/t" as a
                   left join b as b
                   on a.a = b.a
                   left join c as c
                   on a.a = c.a'''
        settings = {
            "chyt.execution.distribute_only_global_and_sorted_join": 1,
        }
        assert clique.make_query(query, settings=settings) == [{"a.a": 2, "b.a": 2, "c.a": 2}]

    @authors("ivanzhukov", "gudqeit")
    def test_where_in_and_join(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "b", "type": "int64"},
                ]
            },
        )
        rows = [{"a": 0, "b": 0}]
        write_table(f"{self.tmp_path}/t", rows)

        filters_with_expected_results = [
            ("where not a.a = 0 or a.a in (select CAST(0, 'Nullable(Int64)'))", [{"count": 1}]),
            ("where a.a not in (select CAST(0, 'Nullable(Int64)'))", [{"count": 0}]),
            ("where (5 + (a.a in (select CAST(0, 'Nullable(Int64)')))) = 6", [{"count": 1}]),
            ("prewhere a.a in (select CAST(0, 'Nullable(Int64)'))", [{"count": 1}]),
            # CHYT-1270
            # ('where (a.a, a.b) in "//tmp/t"', [{"count": 1}]),
            ("where a.a global in (select CAST(0, 'Nullable(Int64)'))", [{"count": 1}]),
        ]
        for filter, expected in filters_with_expected_results:
            query = f'''select count(*) as count
                    from "{self.tmp_path}/t" a
                    left join (select 0 as a) b
                        on a.a = b.a
                    ''' + '{}'.format(filter)

            with raises_yt_error(code=QueryFailedError):
                clique.make_query(
                    query,
                    settings={"chyt.execution.join_policy": "local"},
                )

            assert clique.make_query(query) == expected

    @authors("ivanzhukov", "gudqeit")
    def test_in_operator_and_join(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "b", "type": "int64"},
                ]
            },
        )
        rows = [{"a": 0, "b": 0}]
        write_table(f"{self.tmp_path}/t", rows)

        query = f'''select 5 + (a.a in (select a from "{self.tmp_path}/t")) as sum
                from "{self.tmp_path}/t" a
                left join (select 0 as a) b
                    on a.a = b.a'''

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(
                query,
                settings={"chyt.execution.join_policy": "local"},
            )

        assert clique.make_query(query) == [{"sum": 6}]

    @authors("ivanzhukov", "gudqeit")
    def test_in_operator_and_local_join(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "b", "type": "int64"},
                ]
            },
        )
        rows = [{"a": 0, "b": 0}]
        write_table(f"{self.tmp_path}/t", rows)

        with Clique(1, config_patch={"yt": {"execution": {"join_policy": "local"}}}) as clique:
            query = f'''select count(*) as count
                    from "{self.tmp_path}/t" a
                    left join (select 0 as a) b
                        on a.a = b.a
                    where a.a = (select a from "{self.tmp_path}/t")'''
            assert clique.make_query(query) == [{"count": 1}]

            query = f'''select count(*) as count
                       from (select * from "{self.tmp_path}/t") a
                       left join (select 0 as a) b
                           on a.a = b.a
                       where a.a in (select 0)'''
            assert clique.make_query(query) == [{"count": 1}]

            query = f'''select count(*) as count
                    from "{self.tmp_path}/t" a
                    left join (select 0 as a) b
                        on a.a = b.a
                    having count in (select 1)'''
            assert clique.make_query(query) == [{"count": 1}]

    @authors("ivanzhukov", "a-dyu")
    def test_left_join_with_cte_and_in_operator(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"}
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"}
                ]
            },
        )
        rows = [{"a": 0}]
        write_table(f"{self.tmp_path}/t1", rows)
        write_table(f"{self.tmp_path}/t2", rows)
        query = f'''with cte as (select a from "{self.tmp_path}/t1")
                   select count(*) as count
                   from "{self.tmp_path}/t2" as t1
                   left join cte t2
                   on t1.a = t2.a
                   where t1.a in (0, 1)'''
        assert clique.make_query(query) == [{"count": 1}]

    @authors("ivanzhukov", "buyval01")
    def test_two_joins_tree(self, clique):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64", "sort_order": "ascending"}]})
        write_table(f"{self.tmp_path}/t1", [{"a": 0}, {"a": 2}])
        write_table(f"<append=%true>{self.tmp_path}/t1", [{"a": 4}, {"a": 8}])

        create("table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "b", "type": "int64", "sort_order": "ascending"}]})
        write_table(f"{self.tmp_path}/t2", [{"b": 4}])

        create("table", f"{self.tmp_path}/t3", attributes={"schema": [{"name": "c", "type": "int64", "sort_order": "ascending"}]})
        write_table(f"{self.tmp_path}/t3", [{"c": 2}])
        write_table(f"<append=%true>{self.tmp_path}/t3", [{"c": 4}, {"c": 8}])

        query = f'''
            select * from "{self.tmp_path}/t1" t1
            left join "{self.tmp_path}/t2" t2 on t1.a = t2.b
            inner join "{self.tmp_path}/t3" t3 on t1.a = t3.c
            order by a
        '''
        assert clique.make_query(query) == [
            {"a": 2, "b": None, "c": 2},
            {"a": 4, "b": 4, "c": 4},
            {"a": 8, "b": None, "c": 8},
        ]

    @authors("ivanzhukov", "gudqeit")
    def test_join_for_unsorted_tables(self, clique):
        schema = [{"name": "a", "type": "int64"}]
        create("table", f"{self.tmp_path}/t1", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t1", [{"a": 1}])
        create("table", f"{self.tmp_path}/t2", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t2", [{"a": 1}])

        query = f'''select * from "{self.tmp_path}/t1" as a
                   join "{self.tmp_path}/t2" as b
                   on a.a = b.a
                '''
        settings = {"chyt.execution.join_policy": "local"}
        assert clique.make_query(query, settings=settings) == [{"a": 1, "b.a": 1}]

        with raises_yt_error(code=QueryFailedError):
            assert clique.make_query(query)

    @authors("ivanzhukov", "dakovalkov")
    def test_join_table_and_array_join(self, clique):
        schema = [{"name": "a", "type": "int64", "sort_order": "ascending"}]
        create("table", f"{self.tmp_path}/t1", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t1", [{"a": 1}, {"a": 2}])
        create("table", f"{self.tmp_path}/t2", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t2", [{"a": 1}, {"a": 2}])

        query = f'''select a, b from "{self.tmp_path}/t1" as t1
                   join "{self.tmp_path}/t2" as t2
                   using a
                   array join [3, 4] as b
                   order by a, b'''
        assert clique.make_query(query) == [
            {"a": 1, "b": 3},
            {"a": 1, "b": 4},
            {"a": 2, "b": 3},
            {"a": 2, "b": 4}]

        query = f'''select a, b from "{self.tmp_path}/t1" as t1
                   array join [3, 4] as b
                   join "{self.tmp_path}/t2" as t2
                   using a
                   order by a, b'''
        assert clique.make_query(query) == [
            {"a": 1, "b": 3},
            {"a": 1, "b": 4},
            {"a": 2, "b": 3},
            {"a": 2, "b": 4}]

    # CHYT-1300
    @authors("ivanzhukov", "buyval01")
    def test_global_missing_aliases(self, clique):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64", "sort_order": "ascending"}]})
        write_table(f"<append=%true>{self.tmp_path}/t1", [{"a": 1}, {"a": 2}])
        write_table(f"<append=%true>{self.tmp_path}/t1", [{"a": 3}, {"a": 4}])

        create("table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "b", "type": "int64", "sort_order": "ascending"}]})
        write_table(f"<append=%true>{self.tmp_path}/t2", [{"b": -2}, {"b": -1}])
        write_table(f"<append=%true>{self.tmp_path}/t2", [{"b": 1}, {"b": 4}])

        query_join_template = '''
            SELECT a, b
            FROM (
                SELECT t1.a, t2.b
                FROM {lhs_table} t1
                GLOBAL LEFT JOIN {rhs_table} t2 ON t1.a = t2.b
            )
            ORDER BY a
        '''
        query_in_template = '''
            SELECT a
            FROM {lhs_table}
            WHERE a GLOBAL IN {rhs_table}
            ORDER BY a
        '''
        for lhs_table in [f'"{self.tmp_path}/t1"', f'(select * from "{self.tmp_path}/t1")']:
            for rhs_table in [f'"{self.tmp_path}/t2"', f'(select * from "{self.tmp_path}/t2")']:
                query = query_join_template.format(lhs_table=lhs_table, rhs_table=rhs_table)
                assert clique.make_query(query) == [
                    {"a": 1, "b": 1},
                    {"a": 2, "b": None},
                    {"a": 3, "b": None},
                    {"a": 4, "b": 4},
                ]

                query = query_in_template.format(lhs_table=lhs_table, rhs_table=rhs_table)
                assert clique.make_query(query) == [
                    {"a": 1}, {"a": 4},
                ]

    # CHYT-1311
    @authors("ivanzhukov", "buyval01")
    def test_in_with_cte(self, clique):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"<append=%true>{self.tmp_path}/t1", [{"a": 1}, {"a": 2}])
        write_table(f"<append=%true>{self.tmp_path}/t1", [{"a": 3}, {"a": 4}])

        create("table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "b", "type": "int64"}]})
        write_table(f"<append=%true>{self.tmp_path}/t2", [{"b": 2}, {"b": 4}])

        query = f'''
            WITH even_values as (
                select * from "{self.tmp_path}/t1" where a % 2 == 0
            ), filtered_values as (
                select * from "{self.tmp_path}/t2" where b in even_values
            )
            select * from filtered_values order by b
        '''
        assert clique.make_query(query) == [{"b": 2}, {"b": 4}]


class TestJoinAndInStress(ClickHouseTestBase):
    @authors("ivanzhukov", "max42")
    @pytest.mark.timeout(300)
    def test_sorted_join_stress(self):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "lhs", "type": "string", "required": True},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "rhs", "type": "string", "required": True},
                ]
            },
        )
        rnd = random.Random(x=42)

        # Small values (uncomment for debugging):
        # row_count, key_range, chunk_count = 5, 7, 2
        # Large values:
        row_count, key_range, chunk_count = 200, 400, 10

        def generate_rows(row_count, key_range, chunk_count, payload_column_name, payload_value):
            keys = [rnd.randint(0, key_range - 1) for _ in range(row_count)]
            keys = sorted(keys)
            delimiters = [0] + sorted([rnd.randint(0, row_count) for _ in range(chunk_count - 1)]) + [row_count]
            rows = []
            for i in range(chunk_count):
                rows.append(
                    [
                        {"key": key, payload_column_name: "%s%03d" % (payload_value, key)}
                        for key in keys[delimiters[i]:delimiters[i + 1]]
                    ]
                )
            return rows

        def write_multiple_chunks(path, row_batches):
            for row_batch in row_batches:
                write_table("<append=%true>" + path, row_batch)
            print_debug("Table {}".format(path))
            chunk_ids = get(path + "/@chunk_ids", verbose=False)
            for chunk_id in chunk_ids:
                attrs = get("#" + chunk_id + "/@", attributes=["min_key", "max_key", "row_count"], verbose=False)
                print_debug(
                    "{}: rc = {}, bk = ({}, {})".format(
                        chunk_id, attrs["row_count"], attrs["min_key"], attrs["max_key"]
                    )
                )

        lhs_rows = generate_rows(row_count, key_range, chunk_count, "lhs", "foo")
        rhs_rows = generate_rows(row_count, key_range, chunk_count, "rhs", "bar")

        write_multiple_chunks(f"{self.tmp_path}/t1", lhs_rows)
        write_multiple_chunks(f"{self.tmp_path}/t2", rhs_rows)

        lhs_rows = sum(lhs_rows, [])
        rhs_rows = sum(rhs_rows, [])

        def expected_result(kind, key_range, lhs_rows, rhs_rows):
            it_lhs = 0
            it_rhs = 0
            result = []
            for key in range(key_range):
                start_lhs = it_lhs
                while it_lhs < len(lhs_rows) and lhs_rows[it_lhs]["key"] == key:
                    it_lhs += 1
                finish_lhs = it_lhs
                start_rhs = it_rhs
                while it_rhs < len(rhs_rows) and rhs_rows[it_rhs]["key"] == key:
                    it_rhs += 1
                finish_rhs = it_rhs
                maybe_lhs_null = []
                maybe_rhs_null = []
                if start_lhs == finish_lhs and start_rhs == finish_rhs:
                    continue
                if kind in ("right", "full") and start_lhs == finish_lhs:
                    maybe_lhs_null.append({"key": key, "lhs": None})
                if kind in ("left", "full") and start_rhs == finish_rhs:
                    maybe_rhs_null.append({"key": key, "rhs": None})
                for lhs_row in lhs_rows[start_lhs:finish_lhs] + maybe_lhs_null:
                    for rhs_row in rhs_rows[start_rhs:finish_rhs] + maybe_rhs_null:
                        result.append({"key": key, "lhs": lhs_row["lhs"], "rhs": rhs_row["rhs"]})
            return result

        expected_results = {}
        for kind in ("inner", "left", "right", "full"):
            expected_results[kind] = expected_result(kind, key_range, lhs_rows, rhs_rows)

        index = 0
        for instance_count in range(1, 5):
            with Clique(instance_count) as clique:
                for lhs_arg in (f'"{self.tmp_path}/t1"', f'(select * from "{self.tmp_path}/t1")'):
                    for rhs_arg in (f'"{self.tmp_path}/t2"', f'(select * from "{self.tmp_path}/t2")'):
                        for globalness in ("", "global"):
                            for kind in ("inner", "left", "right", "full"):
                                query = (
                                    "select key, lhs, rhs from {lhs_arg} l {globalness} {kind} join {rhs_arg} r "
                                    "using key order by key, lhs, rhs nulls first".format(**locals())
                                )
                                result = list(clique.make_query(query, verbose=False))

                                expected = expected_results[kind]
                                print_debug(
                                    "Query #{}: '{}' produced {} rows, expected {} rows".format(
                                        index, query, len(result), len(expected)
                                    )
                                )
                                index += 1
                                result = list(map(str, result))
                                expected = list(map(str, expected))
                                if result != expected:
                                    print_debug("Produced:")
                                    for row in result:
                                        char = "+" if row not in expected else " "
                                        print_debug(char + " " + row)
                                    print_debug("Expected:")
                                    for row in expected:
                                        char = "-" if row not in result else " "
                                        print_debug(char + " " + row)
                                    assert False


@enable_sequoia
class TestJoinAndInSequoia(TestJoinAndIn):
    pass


@enable_sequoia
class TestJoinAndInStressSequoia(TestJoinAndInStress):
    pass
