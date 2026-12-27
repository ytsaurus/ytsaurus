from base import ClickHouseTestBaseWithSharedClique, Clique, QueryFailedError, enable_sequoia

from helpers import get_schema_from_description

from yt_commands import write_table, authors, create, get, read_table, concatenate, raises_yt_error

from yt_type_helpers import (decimal_type, optional_type, list_type, tuple_type, make_schema, normalize_schema_v3)

from decimal_helpers import encode_decimal

from yt.test_helpers import assert_items_equal

import struct

import yt.yson as yson

import pytest


class TestComposite(ClickHouseTestBaseWithSharedClique):
    NUM_TEST_PARTITIONS = 2

    @authors("ivanzhukov")
    def test_tz_functions(self, clique: Clique) -> None:
        """Check registry IDs, return types and NULL propagation for both lookup directions."""
        assert clique.make_query(
            "select YTTzIndex('Europe/Moscow') as id, toTypeName(id) as id_type, "
            "YTTzName(toUInt16(0)) as zone, toTypeName(zone) as zone_type"
        ) == [{"id": 1, "id_type": "UInt16", "zone": "GMT", "zone_type": "String"}]
        assert clique.make_query("select YTTzIndex(NULL) as id, YTTzName(NULL) as zone") == [
            {"id": None, "zone": None},
        ]
        assert clique.make_query("select YTTzName(YTTzIndex(arrayJoin(['Asia/Tokyo', NULL, 'UTC']))) as zone") == [
            {"zone": "Asia/Tokyo"},
            {"zone": None},
            {"zone": "UTC"},
        ]
        assert clique.make_query("select YTTzIndex(toLowCardinality(arrayJoin(['GMT', 'Europe/Moscow']))) as id") == [
            {"id": 0},
            {"id": 1},
        ]
        assert clique.make_query(
            "select YTTzName(id) as zone from "
            "(select toLowCardinality(arrayJoin([toUInt16(1), toUInt16(65535)])) as id) where id = 1"
        ) == [{"zone": "Europe/Moscow"}]

    @authors("ivanzhukov")
    @pytest.mark.parametrize(
        "expression, error",
        [
            ("YTTzIndex('Unknown/Zone')", "Invalid timezone name"),
            ("YTTzIndex('')", "Invalid timezone name"),
            ("YTTzName(toUInt16(65535))", "Invalid timezone index"),
            ("YTTzName(toUInt16(586))", "Index of an empty timezone is not valid"),
            ("YTTzIndex(1)", "expected String"),
            ("YTTzName('GMT')", "expected UInt16"),
        ],
        ids=["unknown_name", "empty_name", "unknown_index", "empty_zone", "wrong_name_type", "wrong_index_type"],
    )
    def test_invalid_tz_argument(self, clique: Clique, expression: str, error: str) -> None:
        """Check that invalid names, IDs and argument types fail for the expected reason."""
        with raises_yt_error(error, code=QueryFailedError):
            clique.make_query(f"select {expression}")

    @authors("ivanzhukov")
    @pytest.mark.parametrize("as_tuple", [False, True])
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_tz_round_trip(self, clique, as_tuple, optimize_for):
        types = {
            "tz_date": ("Date", "H", 42),
            "tz_datetime": ("DateTime", "I", 43),
            "tz_timestamp": ("DateTime64(6)", "Q", 44_123_456),
            "tz_date32": ("Date32", "I", -42 + (1 << 31)),
            "tz_datetime64": ("DateTime64(0)", "Q", -43 + (1 << 63)),
            "tz_timestamp64": ("DateTime64(6)", "Q", -44_123_456 + (1 << 63)),
        }
        source = f"{self.tmp_path}/tz_source"
        target = f"{self.tmp_path}/tz_target"
        schema = [{"name": "id", "type_v3": "int64"}]
        schema += [{"name": name, "type_v3": name} for name in types]
        schema += [
            {"name": "maybe", "type_v3": optional_type("tz_timestamp64")},
            {"name": "items", "type_v3": list_type(optional_type("tz_timestamp64"))},
        ]
        create("table", source, attributes={"schema": schema, "optimize_for": optimize_for})
        create("table", target, attributes={"schema": schema, "optimize_for": optimize_for})

        # GMT and Europe/Moscow have stable registry IDs 0 and 1.
        rows = [{"id": zone, **{
            name: struct.pack(f">{wire_type}H", encoded_time, zone)
            for name, (_, wire_type, encoded_time) in types.items()
        }} for zone in (0, 1)]
        rows[0]["maybe"] = rows[0]["tz_timestamp64"]
        rows[0]["items"] = [rows[1]["tz_timestamp64"], yson.YsonEntity(), rows[0]["tz_timestamp64"]]
        rows[1]["maybe"] = yson.YsonEntity()
        rows[1]["items"] = []
        write_table(source, rows[:1])
        write_table(f"<append=%true>{source}", rows[1:])

        settings = {"chyt.conversion.tz_types_as_tuples": int(as_tuple)}
        actual_types = get_schema_from_description(clique.make_query(
            f'describe "{source}"', settings={**settings, "print_pretty_type_names": 0}))
        expected_types = [{"name": "id", "type": "Int64"}]
        expected_types += [
            {"name": name, "type": f"Tuple(value {plain_type}, tz UInt16)" if as_tuple else plain_type}
            for name, (plain_type, _, _) in types.items()
        ]
        optional = "Tuple(value Nullable(DateTime64(6)), tz Nullable(UInt16))" if as_tuple else "Nullable(DateTime64(6))"
        expected_types += [
            {"name": "maybe", "type": optional},
            {"name": "items", "type": f"Array({optional})"},
        ]
        assert actual_types == expected_types
        clique.make_query(f'insert into "{target}" select * from "{source}"', settings=settings)
        actual_rows = list(yson.loads(
            read_table(target, output_format="yson"), yson_type="list_fragment", encoding=None))
        actual_rows.sort(key=lambda row: row[b"id"])
        assert len(actual_rows) == len(rows)

        default_zone = actual_rows[0][b"tz_timestamp64"][-2:]

        def expected_value(value):
            return value if as_tuple else value[:-2] + default_zone

        for actual, expected in zip(actual_rows, rows):
            assert actual[b"id"] == expected["id"]
            for name in types:
                assert actual[name.encode()] == expected_value(expected[name])
            if expected["id"] == 0:
                assert actual[b"maybe"] == expected_value(expected["maybe"])
                assert actual[b"items"] == [
                    expected_value(expected["items"][0]), yson.YsonEntity(), expected_value(expected["items"][2])]
            else:
                assert actual.get(b"maybe", yson.YsonEntity()) == yson.YsonEntity()
                assert actual[b"items"] == []

    @authors("ivanzhukov")
    def test_tz_tuple_with_low_cardinality(self, clique: Clique) -> None:
        """Only reject tuple conversion and low cardinality on the same column."""
        table = f"{self.tmp_path}/tz_source"
        schema = [
            {"name": "label", "type_v3": "string"},
            {"name": "ts", "type_v3": "tz_timestamp"},
        ]
        create("table", table, attributes={"schema": schema})
        write_table(table, [{"label": "a", "ts": struct.pack(">QH", 42, 1)}])

        query = f'select toTypeName(label) as label_type, toTypeName(ts) as ts_type from "{table}"'
        settings = {
            "chyt.conversion.tz_types_as_tuples": 1,
            "chyt.conversion.low_cardinality.regexp": "label",
            "print_pretty_type_names": 0,
        }
        assert clique.make_query(query, settings=settings) == [
            {"label_type": "LowCardinality(String)", "ts_type": "Tuple(value DateTime64(6), tz UInt16)"}
        ]

        settings["chyt.conversion.low_cardinality.regexp"] = "ts"
        with raises_yt_error(
            r"cannot be used simultaneously on a column \"ts\"",
            code=QueryFailedError,
        ):
            clique.make_query(query, settings=settings)

    @authors("ivanzhukov")
    @pytest.mark.parametrize("as_list", [False, True], ids=["scalar", "list"])
    @pytest.mark.parametrize(
        "value",
        ["(NULL, 0)", "(fromUnixTimestamp64Micro(42), NULL)"],
        ids=["null_timestamp", "null_timezone"],
    )
    def test_tz_tuple_rejects_partial_nulls(self, clique, as_list, value):
        table = f"{self.tmp_path}/tz_target"
        column_type = optional_type("tz_timestamp64")
        if as_list:
            column_type = list_type(column_type)
            value = f"[{value}]"
        create("table", table, attributes={"schema": [{"name": "ts", "type_v3": column_type}]})

        with raises_yt_error("both tuple elements must be NULL or be present"):
            clique.make_query(
                f'insert into "{table}" select {value}',
                settings={"chyt.conversion.tz_types_as_tuples": 1},
            )

    @authors("ivanzhukov")
    @pytest.mark.parametrize("as_tuple", [False, True])
    def test_tz_sorted_predicates(self, clique, as_tuple):
        table = f"{self.tmp_path}/tz_sorted"
        create("table", table, attributes={"optimize_for": "scan", "schema": [
            {"name": "k", "type_v3": optional_type("tz_timestamp64"), "sort_order": "ascending"},
            {"name": "id", "type_v3": "int64", "sort_order": "ascending"},
        ]})
        write_table(table, [{"id": 0}])
        for time, zone, row_id in [(42, 0, 1), (42, 1, 2), (43, 0, 3)]:
            write_table(f"<append=%true>{table}", [
                {"k": struct.pack(">QH", (1 << 63) + time * 1_000_000, zone), "id": row_id},
            ])

        settings = {"chyt.conversion.tz_types_as_tuples": int(as_tuple)}
        unoptimized = {
            **settings,
            "chyt.execution.enable_read_range_inferring": 0,
            "chyt.execution.enable_min_max_filtering": 0,
            "chyt.execution.enable_min_max_optimization": 0,
        }
        target = "(toDateTime64(42, 6), toUInt16(1))" if as_tuple else "toDateTime64(42, 6)"
        null_check = "isNull(k.value)" if as_tuple else "isNull(k)"
        for op, tuple_ids, plain_ids in [
                ("=", [2], [1, 2]), ("<", [1], []), ("<=", [1, 2], [1, 2]),
                (">", [3], [3]), (">=", [2, 3], [1, 2, 3]), ("!=", [1, 3], [3])]:
            query = f'select id from "{table}" where id > 0 and k {op} {target} order by id'
            expected = [{"id": row_id} for row_id in (tuple_ids if as_tuple else plain_ids)]
            assert clique.make_query(query, settings=unoptimized) == expected
            assert clique.make_query(query, settings=settings) == expected

        assert clique.make_query(f'select id from "{table}" where {null_check}', settings=settings) == [{"id": 0}]
        query = f'select min(k) as minimum, max(k) as maximum from "{table}"'
        assert clique.make_query(query, settings=settings) == clique.make_query(query, settings=unoptimized)

    @authors("ivanzhukov", "max42", "buyval01")
    def test_dict(self, clique):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [
            {
                "name": "a",
                "type_v3": {
                    "type_name": "dict",
                    "key": "string",
                    "value": "string",
                },
            },
        ]})
        write_table(f"{self.tmp_path}/t", [{"a": []}, {"a": [["k1", "v1"], ["k2", "v2"]]}])

        assert get_schema_from_description(clique.make_query(f'describe `{self.tmp_path}/t`')) == [
            {"name": "a", "type": "Map(String, String)"},
        ]
        assert clique.make_query(f"select toTypeName(a) as ta from `{self.tmp_path}/t` limit 1") == [
            {"ta": "Map(String, String)"}
        ]
        assert clique.make_query(f"select * from `{self.tmp_path}/t`") == [
            {"a": {}},
            {"a": {"k1": "v1", "k2": "v2"}}
        ]
        clique.make_query(f"insert into `{self.tmp_path}/t`(a) values ({{'k1': 'v2', 'k3': 'v3'}}), (CAST((['k3', 'k4'], ['v3', 'v4']), 'Map(String, String)'))")
        assert_items_equal(clique.make_query(f"select mapKeys(a) as keys from `{self.tmp_path}/t`"), [
            {"keys": []},
            {"keys": ["k1", "k2"]},
            {"keys": ["k1", "k3"]},
            {"keys": ["k3", "k4"]},
        ])
        assert_items_equal(clique.make_query(f"select mapValues(a) as values from `{self.tmp_path}/t`"), [
            {"values": []},
            {"values": ["v1", "v2"]},
            {"values": ["v2", "v3"]},
            {"values": ["v3", "v4"]},
        ])
        assert_items_equal(clique.make_query(f"select a['k1'] as k1 from `{self.tmp_path}/t`"), [
            {"k1": ""},
            {"k1": "v1"},
            {"k1": "v2"},
            {"k1": ""},
        ])
        clique.make_query(f'create table "{self.tmp_path}/tt" engine YtTable() as select * from "{self.tmp_path}/t"')
        assert clique.make_query(f"select toTypeName(a) as ta from `{self.tmp_path}/tt` limit 1") == [
            {"ta": "Map(String, String)"}
        ]
        assert_items_equal(read_table(f"{self.tmp_path}/t"), read_table(f"{self.tmp_path}/tt"))

    @authors("ivanzhukov", "max42")
    def test_struct(self, clique):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [
            {
                "name": "a",
                "type_v3": {
                    "type_name": "struct",
                    "members": [
                        {
                            "name": "s",
                            "type": "string",
                        },
                        {
                            "name": "i",
                            "type": "int64",
                        },
                    ],
                },
            },
        ]})
        write_table(f"{self.tmp_path}/t", [{"a": {"s": "foo", "i": 42}}])

        assert get_schema_from_description(clique.make_query(f'describe `{self.tmp_path}/t`', settings={"print_pretty_type_names": 0})) == [
            {"name": "a", "type": "Tuple(s String, i Int64)"},
        ]
        assert clique.make_query(f"select toTypeName(a) as ta from `{self.tmp_path}/t`", settings={"print_pretty_type_names": 0}) == [
            {"ta": "Tuple(s String, i Int64)"}
        ]
        assert clique.make_query(f"select * from `{self.tmp_path}/t`") == [
            {"a": {"s": "foo", "i": 42}}
        ]
        assert clique.make_query(f"select a.1 as s, a.2 as i from `{self.tmp_path}/t`") == [
            {"s": "foo", "i": 42}
        ]
        # TODO(max42): CHYT-529.
        # assert clique.make_query("select a.1, a.2 from `//tmp/t`") == [
        #     {"a.s": "foo", "a.i": 42}
        # ]

        # TODO(max42): commented until untuple behavior is fixed (or it is completely removed from CH).
        # assert clique.make_query("select untuple(a) from `//tmp/t`") == [
        #     {"s": "foo", "i": 42}
        # ]

    @authors("ivanzhukov", "dakovalkov")
    def test_decimal(self, clique):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [
            {
                "name": "decimal32",
                "type_v3": decimal_type(9, 2),
            },
            {
                "name": "decimal64",
                "type_v3": decimal_type(15, 5),
            },
            {
                "name": "decimal128",
                "type_v3": decimal_type(30, 10),
            },
            {
                "name": "decimal128_no_yql",
                "type_v3": decimal_type(38, 10)
            },
            {
                "name": "decimal256",
                "type_v3": decimal_type(70, 10)
            }
        ]})

        row = {
            "decimal32": encode_decimal("1.1", 9, 2),
            "decimal64": encode_decimal("1234.1234", 15, 5),
            "decimal128": encode_decimal("123456789.123456789", 30, 10),
            "decimal128_no_yql": encode_decimal("123456789.123456789", 38, 10),
            "decimal256": encode_decimal("123456789.123456789", 70, 10),
        }
        write_table(f"{self.tmp_path}/t", [row])

        assert get_schema_from_description(clique.make_query(f'describe "{self.tmp_path}/t"')) == [
            {"name": "decimal32", "type": "Decimal(9, 2)"},
            {"name": "decimal64", "type": "Decimal(15, 5)"},
            {"name": "decimal128", "type": "Decimal(30, 10)"},
            {"name": "decimal128_no_yql", "type": "Decimal(38, 10)"},
            {"name": "decimal256", "type": "Decimal(70, 10)"},
        ]

        assert clique.make_query(f'select * from "{self.tmp_path}/t"') == [{
            "decimal32": 1.1,
            "decimal64": 1234.1234,
            "decimal128": 123456789.123456789,
            "decimal128_no_yql": 123456789.123456789,
            "decimal256": 123456789.123456789,
        }]

        create_query = f'''
                create table "{self.tmp_path}/tout" engine YtTable() as select
                    toDecimal32(10.5, 5) as decimal32,
                    toDecimal64(100.005, 10) as decimal64,
                    CAST(0.000005, 'Decimal(35, 15)') as decimal128,
                    toDecimal128(15.43, 2) as decimal128_no_yql,
                    toDecimal256(42.424242424242, 10) as decimal256'''

        clique.make_query(create_query)

        assert normalize_schema_v3(get(f"{self.tmp_path}/tout/@schema")) == make_schema(
            [
                {
                    "name": "decimal32",
                    "type_v3": decimal_type(9, 5),
                },
                {
                    "name": "decimal64",
                    "type_v3": decimal_type(18, 10),
                },
                {
                    "name": "decimal128",
                    "type_v3": decimal_type(35, 15),
                },
                {
                    "name": "decimal128_no_yql",
                    "type_v3": decimal_type(38, 2),
                },
                {
                    "name": "decimal256",
                    "type_v3": decimal_type(76, 10),
                },
            ],
            strict=True,
            unique_keys=False,
        )

        assert read_table(f"{self.tmp_path}/tout") == [{
            "decimal32": encode_decimal("10.5", 9, 5),
            "decimal64": encode_decimal("100.005", 18, 10),
            "decimal128": encode_decimal("0.000005", 35, 15),
            "decimal128_no_yql": encode_decimal("15.43", 38, 2),
            "decimal256": encode_decimal("42.4242424242", 76, 10),
        }]

    # CHYT-896
    @authors("ivanzhukov", "dakovalkov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_optional_null(self, clique, optimize_for):
        schema = [{"name": "a", "type_v3": "null"}]
        create("table", f"{self.tmp_path}/t1", attributes={"schema": schema, "optimize_for": optimize_for})
        write_table(f"{self.tmp_path}/t1", [{"a": yson.YsonEntity()}])

        schema = [{"name": "a", "type_v3": optional_type("null")}]
        create("table", f"{self.tmp_path}/t2", attributes={"schema": schema})
        concatenate([f"{self.tmp_path}/t1"], f"{self.tmp_path}/t2")

        assert get(f"{self.tmp_path}/t1/@chunk_ids") == get(f"{self.tmp_path}/t2/@chunk_ids")

        write_table(f"<append=%true>{self.tmp_path}/t2", [{"a": [yson.YsonEntity()]}])

        assert clique.make_query(f'select a from "{self.tmp_path}/t2"') == [{"a": yson.YsonEntity()}] * 2

    @authors("ivanzhukov", "dakovalkov")
    def test_low_cardinality(self, clique):
        clique.make_query(f"""
                create table "{self.tmp_path}/t0" engine YtTable() as
                select
                    toLowCardinality(str) as lc_str,
                    toLowCardinality(nullable_str) as lc_nullable_str,
                    toLowCardinality(int) as lc_int,
                    toLowCardinality(nullable_int) as lc_nullable_int
                from system.one
                array join ['a', 'bc', 'a', 'cde'] as str,
                    [Null, 'ab', 'b', 'ab'] as nullable_str,
                    [1, 2, 3, 1] as int,
                    [0, 1, 1, Null] as nullable_int
            """, settings={"allow_suspicious_low_cardinality_types": 1})

        assert normalize_schema_v3(get(f"{self.tmp_path}/t0/@schema")) == make_schema(
            [
                {
                    "name": "lc_str",
                    "type_v3": "string",
                },
                {
                    "name": "lc_nullable_str",
                    "type_v3": optional_type("string"),
                },
                {
                    "name": "lc_int",
                    "type_v3": "uint8",
                },
                {
                    "name": "lc_nullable_int",
                    "type_v3": optional_type("uint8"),
                },
            ],
            strict=True,
            unique_keys=False,
        )
        assert read_table(f"{self.tmp_path}/t0") == [
            {"lc_str": "a", "lc_nullable_str": None, "lc_int": 1, "lc_nullable_int": 0},
            {"lc_str": "bc", "lc_nullable_str": "ab", "lc_int": 2, "lc_nullable_int": 1},
            {"lc_str": "a", "lc_nullable_str": "b", "lc_int": 3, "lc_nullable_int": 1},
            {"lc_str": "cde", "lc_nullable_str": "ab", "lc_int": 1, "lc_nullable_int": None},
        ]

        clique.make_query(f"""
                create table "{self.tmp_path}/t1" engine YtTable() as
                select
                    CAST(['abc', 'bcd'], 'Array(LowCardinality(String))') as lc_arr,
                    CAST(tuple(1, 'abcd'), 'Tuple(LowCardinality(UInt8), LowCardinality(String))') as lc_tup
            """, settings={"allow_suspicious_low_cardinality_types": 1})

        assert normalize_schema_v3(get(f"{self.tmp_path}/t1/@schema")) == make_schema(
            [
                {
                    "name": "lc_arr",
                    "type_v3": list_type("string"),
                },
                {
                    "name": "lc_tup",
                    "type_v3": tuple_type(["uint8", "string"]),
                },
            ],
            strict=True,
            unique_keys=False,
        )
        assert read_table(f"{self.tmp_path}/t1") == [{"lc_arr": ["abc", "bcd"], "lc_tup": [1, "abcd"]}]


@enable_sequoia
class TestCompositeSequoia(TestComposite):
    pass
