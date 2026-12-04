from base import ClickHouseTestBaseWithSharedClique, QueryFailedError, enable_sequoia

from yt_commands import (authors, create, write_table, raises_yt_error)

from yt_type_helpers import make_schema, optional_type

from yt.wrapper import yson

import pytest


class TestClickHouseSchema(ClickHouseTestBaseWithSharedClique):
    NUM_TEST_PARTITIONS = 2

    @authors("ivanzhukov", "evgenstf")
    def test_int_types(self, clique):
        create(
            "table",
            f"{self.tmp_path}/test_table",
            attributes={
                "schema": [
                    {"name": "int64_value", "type": "int64"},
                    {"name": "int32_value", "type": "int32"},
                    {"name": "int16_value", "type": "int16"},
                    {"name": "int8_value", "type": "int8"},
                    {"name": "uint64_value", "type": "uint64"},
                    {"name": "uint32_value", "type": "uint32"},
                    {"name": "uint16_value", "type": "uint16"},
                    {"name": "uint8_value", "type": "uint8"},
                ]
            },
        )
        name_to_expected_type = {
            "int64_value": "Nullable(Int64)",
            "int32_value": "Nullable(Int32)",
            "int16_value": "Nullable(Int16)",
            "int8_value": "Nullable(Int8)",
            "uint64_value": "Nullable(UInt64)",
            "uint32_value": "Nullable(UInt32)",
            "uint16_value": "Nullable(UInt16)",
            "uint8_value": "Nullable(UInt8)",
        }
        table_description = clique.make_query(f'describe "{self.tmp_path}/test_table"')
        for column_description in table_description:
            assert name_to_expected_type[column_description["name"]] == column_description["type"]

    @authors("ivanzhukov", "max42")
    def test_missing_schema(self, clique):
        create("table", f"{self.tmp_path}/t")
        write_table(f"{self.tmp_path}/t", [{"key": 42, "value": "x"}])

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'select * from "{self.tmp_path}/t"')

    @staticmethod
    def _strip_description(rows):
        return [{key: value for key, value in row.items() if key in ("name", "type")} for row in rows]

    @authors("ivanzhukov", "max42", "dakovalkov")
    def test_common_schema_unsorted(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "b", "type": "string"},
                    {"name": "c", "type": "double"},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "d", "type": "double"},
                ]
            },
        )
        create("table", f"{self.tmp_path}/t3", attributes={"schema": [{"name": "a", "type": "string"}]})
        create("table", f"{self.tmp_path}/t4", attributes={"schema": [{"name": "a", "type": "string", "required": True}]})
        create("table", f"{self.tmp_path}/t5", attributes={"schema": [{"name": "b", "type": "string"}]})

        write_table(f"{self.tmp_path}/t1", {"a": 42, "b": "x", "c": 3.14})
        write_table(f"{self.tmp_path}/t2", {"a": 17, "d": 2.71})
        write_table(f"{self.tmp_path}/t3", {"a": "1"})
        write_table(f"{self.tmp_path}/t4", {"a": "2"})
        write_table(f"{self.tmp_path}/t5", {"b": "3"})

        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2")')) == [
            {"name": "a", "type": "Nullable(Int64)"},
            {"name": "b", "type": "Nullable(String)"},
            {"name": "c", "type": "Nullable(Float64)"},
            {"name": "d", "type": "Nullable(Float64)"},
        ]
        assert clique.make_query(f'select * from concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2") order by a') == [
            {"a": 17, "b": None, "c": None, "d": 2.71},
            {"a": 42, "b": "x", "c": 3.14, "d": None},
        ]

        settings = {"chyt.concat_tables.missing_column_mode": "throw"}
        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'describe concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2")', settings=settings)

        settings = {"chyt.concat_tables.missing_column_mode": "drop"}
        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2")', settings=settings)) == [
            {"name": "a", "type": "Nullable(Int64)"},
        ]
        assert clique.make_query(f'select * from concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2") order by a', settings=settings) == [
            {"a": 17},
            {"a": 42},
        ]

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'describe concatYtTables("{self.tmp_path}/t2", "{self.tmp_path}/t3")')

        settings = {
            "chyt.concat_tables.type_mismatch_mode": "drop",
            "chyt.concat_tables.allow_empty_schema_intersection": 1,
        }
        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t2", "{self.tmp_path}/t3")', settings=settings)) == [
            {"name": "d", "type": "Nullable(Float64)"},
        ]

        settings = {"chyt.concat_tables.type_mismatch_mode": "read_as_any"}
        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t2", "{self.tmp_path}/t3")', settings=settings)) == [
            {"name": "a", "type": "Nullable(String)"},
            {"name": "d", "type": "Nullable(Float64)"},
        ]
        assert clique.make_query(f'select * from concatYtTables("{self.tmp_path}/t2", "{self.tmp_path}/t3") order by a', settings=settings) == [
            {"a": yson.dumps("1", yson_format='binary').decode(), "d": None},
            {"a": yson.dumps(17, yson_format='binary').decode(), "d": 2.71},
        ]

        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t3", "{self.tmp_path}/t4")')) == [
            {"name": "a", "type": "Nullable(String)"}
        ]
        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t4")')) == [
            {"name": "a", "type": "String"}
        ]

        assert clique.make_query(f'select * from concatYtTables("{self.tmp_path}/t3", "{self.tmp_path}/t4") order by a') == [
            {"a": "1"},
            {"a": "2"},
        ]

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'describe concatYtTables("{self.tmp_path}/t3", "{self.tmp_path}/t5")')

        settings = {"chyt.concat_tables.allow_empty_schema_intersection": 1}
        assert clique.make_query(f'select * from concatYtTables("{self.tmp_path}/t3", "{self.tmp_path}/t5") order by a', settings=settings) == [
            {"a": "1", "b": None},
            {"a": None, "b": "3"},
        ]

    @authors("ivanzhukov", "max42", "dakovalkov")
    def test_common_schema_sorted(self, clique):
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
                    {"name": "d", "type": "double"},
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
        write_table(f"{self.tmp_path}/t2", {"a": 17, "d": 2.71})

        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2")')) == [
            {"name": "a", "type": "Nullable(Int64)"},
            {"name": "b", "type": "Nullable(String)"},
            {"name": "c", "type": "Nullable(Float64)"},
            {"name": "d", "type": "Nullable(Float64)"},
        ]
        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t2", "{self.tmp_path}/t1")')) == [
            {"name": "a", "type": "Nullable(Int64)"},
            {"name": "d", "type": "Nullable(Float64)"},
            {"name": "b", "type": "Nullable(String)"},
            {"name": "c", "type": "Nullable(Float64)"},
        ]
        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t3")')) == [
            {"name": "a", "type": "Nullable(Int64)"},
            {"name": "b", "type": "Nullable(String)"},
            {"name": "c", "type": "Nullable(Float64)"},
        ]

    @authors("ivanzhukov", "dakovalkov")
    def test_common_schema_non_strict(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "b", "type": "int64"},
                ],
            }
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": make_schema(
                    [
                        {"name": "a", "type": "int64"},
                        {"name": "b", "type": "int64"},
                        {"name": "c", "type": "int64"},
                    ],
                    strict=False),
            },
        )
        create("table", f"{self.tmp_path}/t3", attributes={"schema": make_schema([{"name": "a", "type": "int64"}], strict=False)})
        create("table", f"{self.tmp_path}/t4", attributes={"schema": make_schema([], strict=False)})

        write_table(f"{self.tmp_path}/t1", {"a": 10, "b": 20})
        write_table(f"{self.tmp_path}/t2", {"a": 20, "b": 30, "c": 40})
        write_table(f"{self.tmp_path}/t3", {"a": 30, "b": "40"})
        write_table(f"{self.tmp_path}/t4", {"a": 40})

        assert self._strip_description(clique.make_query(f"describe concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t2')")) == [
            {"name": "a", "type": "Nullable(Int64)"},
            {"name": "b", "type": "Nullable(Int64)"},
            {"name": "c", "type": "Nullable(Int64)"},
        ]
        assert clique.make_query(f"select * from concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t2') order by a") == [
            {"a": 10, "b": 20, "c": None},
            {"a": 20, "b": 30, "c": 40},
        ]

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f"describe concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t3')")

        settings = {"chyt.concat_tables.type_mismatch_mode": "read_as_any"}
        assert self._strip_description(clique.make_query(f"describe concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t3')", settings=settings)) == [
            {"name": "a", "type": "Nullable(Int64)"},
            {"name": "b", "type": "Nullable(String)"},
        ]
        assert clique.make_query(f"select * from concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t3') order by a", settings=settings) == [
            {"a": 10, "b": yson.dumps(20, yson_format="binary").decode()},
            {"a": 30, "b": yson.dumps("40", yson_format="binary").decode()},
        ]

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f"describe concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t4')")
        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f"describe concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t4')", settings=settings)

        settings = {
            "chyt.concat_tables.type_mismatch_mode": "read_as_any",
            "chyt.concat_tables.allow_empty_schema_intersection": 1,
        }
        assert self._strip_description(clique.make_query(f"describe concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t4')", settings=settings)) == [
            {"name": "a", "type": "Nullable(String)"},
            {"name": "b", "type": "Nullable(String)"},
        ]
        assert clique.make_query(f"select * from concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t4') order by a", settings=settings) == [
            {"a": yson.dumps(10, yson_format="binary").decode(), "b": yson.dumps(20, yson_format="binary").decode()},
            {"a": yson.dumps(40, yson_format="binary").decode(), "b": None},
        ]

    @authors("ivanzhukov", "dakovalkov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_concat_tables_optional_types(self, clique, optimize_for):
        # CHYT-896
        create("table", f"{self.tmp_path}/t1", attributes={
            "schema": [
                {"name": "a", "type_v3": "int64"},
                {"name": "b", "type_v3": "null"},
                {"name": "c", "type_v3": "null"},
                {"name": "d", "type_v3": optional_type("int64")},
            ],
            "optimize_for": optimize_for,
        })
        create("table", f"{self.tmp_path}/t2", attributes={
            "schema": [
                {"name": "a", "type_v3": optional_type("int32")},
                {"name": "b", "type_v3": "null"},
                {"name": "c", "type_v3": optional_type("null")},
                {"name": "d", "type_v3": optional_type(optional_type("int64"))},
            ],
            "optimize_for": optimize_for,
        })

        write_table(f"{self.tmp_path}/t1", [{
            "a": 1,
            "b": yson.YsonEntity(),
            "c": yson.YsonEntity(),
            "d": 2,
        }])

        write_table(f"{self.tmp_path}/t2", [{
            "a": yson.YsonEntity(),
            "b": yson.YsonEntity(),
            "c": [yson.YsonEntity()],
            "d": [3],
        }])

        settings = {"chyt.concat_tables.type_mismatch_mode": "drop"}

        expected_description = [
            {"name": "a", "type": "Nullable(Int64)"},
            {"name": "b", "type": "Nullable(Nothing)"},
            {"name": "c", "type": "Nullable(Nothing)"},
        ]

        query = f"describe concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t2')"
        assert self._strip_description(clique.make_query(query, settings=settings)) == expected_description

        expected_data = [
            {"a": 1, "b": yson.YsonEntity(), "c": yson.YsonEntity()},
            {"a": yson.YsonEntity(), "b": yson.YsonEntity(), "c": yson.YsonEntity()},
        ]

        query = f"select * from concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t2') order by a"
        assert clique.make_query(query, settings=settings) == expected_data

    @authors("ivanzhukov", "max42", "dakovalkov")
    def test_nulls_in_primary_key(self, clique):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64", "sort_order": "ascending"}]})

        content = [{"a": None}, {"a": -1}, {"a": 42}]
        write_table(f"{self.tmp_path}/t1", content)

        # CHYT-957
        create("table", f"{self.tmp_path}/t2", attributes={"schema": [
            {"name": "b", "type": "int64", "sort_order": "ascending"},
            {"name": "a", "type": "int64", "sort_order": "ascending"},
        ]})
        write_table(f"{self.tmp_path}/t2", [
            {"b": 1, "a": -1},
            {"b": 2, "a": None},
            {"b": 3, "a": 42},
        ])

        for source in [f'"{self.tmp_path}/t1"', f'"{self.tmp_path}/t2"', f"concatYtTables('{self.tmp_path}/t1')"]:
            assert clique.make_query("select a from {} order by a nulls first".format(source)) == content
            assert clique.make_query("select a from {} where isNull(a)".format(source)) == [{"a": None}]
            assert clique.make_query("select a from {} where isNotNull(a)".format(source)) == [{"a": -1}, {"a": 42}]

    # CHYT-981
    @authors("ivanzhukov", "dakovalkov")
    def test_float_and_double(self, clique):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "float"}], "optimize_for": "scan"})
        create("table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "a", "type": "double"}], "optimize_for": "scan"})
        write_table(f"{self.tmp_path}/t1", [{"a": 1.0}])
        write_table(f"{self.tmp_path}/t2", [{"a": 2.0}])

        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2")')) == [
            {"name": "a", "type": "Nullable(Float64)"},
        ]

        assert clique.make_query(f"select a from concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t2') order by a") == [{"a": 1.0}, {"a": 2.0}]

    @authors("ivanzhukov", "denmogilevec")
    def test_int_lists(self, clique):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type_v3":
                                                           {"type_name": "list", "item": "int64"}}]})
        create("table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "a", "type_v3":
                                                           {"type_name": "list", "item":
                                                            {"type_name": "optional", "item": "int32"}}}]})
        write_table(f"{self.tmp_path}/t1", [{"a": [1234]}])
        write_table(f"{self.tmp_path}/t2", [{"a": [1000]}])

        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2")')) == [
            {'name': 'a', 'type': 'Array(Nullable(Int64))'},
        ]

        assert clique.make_query(f"select a from concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t2') order by a") == [{'a': [1000]}, {'a': [1234]}]

    @authors("ivanzhukov", "denmogilevec")
    def test_concat_any_and_int(self, clique):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", 'type_v3':
                                                           {'type_name': 'optional', 'item': 'yson'}}]})
        create("table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "a", 'type_v3':
                                                           {'type_name': 'optional', 'item': 'int32'}}]})
        x = 12345
        write_table(f"{self.tmp_path}/t2", [{"a": x}])
        assert self._strip_description(clique.make_query(f'describe concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2")')) == [
            {'name': 'a', 'type': 'Nullable(String)'},
        ]
        result = clique.make_query(f"select a from concatYtTables('{self.tmp_path}/t1', '{self.tmp_path}/t2') order by a", format="TabSeparatedRaw")
        assert yson.dumps(x, yson_format='binary') == result.content[:-1]


@enable_sequoia
class TestClickHouseSchemaSequoia(TestClickHouseSchema):
    pass
