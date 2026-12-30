from base import ClickHouseTestBaseWithSharedClique, Clique, enable_sequoia

from yt_commands import (write_table, authors, create, get, merge, read_table, sync_create_cells)

from yt_type_helpers import aggregate_state_type, make_column

import yt.yson as yson

import pytest


class TestColumnarRead(ClickHouseTestBaseWithSharedClique):
    DELTA_CHYT_CONFIG = {
        "yt": {
            "settings": {
                "enable_columnar_read": True,
            },
        }
    }

    @pytest.fixture(scope="class")
    def clique_with_query_log(self, _shared_clique_environment):
        sync_create_cells(1)
        with Clique(1, export_query_log=True) as clique:
            yield clique

    def _check_single_column(self, clique, type, required, values):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={"schema": [{"name": "x", "type": type, "required": required}], "optimize_for": "scan"},
            force=True,
        )
        write_table(f"{self.tmp_path}/t", [{"x": value} for value in values])

        data = [row["x"] for row in clique.make_query(f"select * from `{self.tmp_path}/t`")]
        assert data == values

    @authors("buyval01")
    @pytest.mark.parametrize("enable_columnar_read", [False, True])
    def test_min_max_aggregate_state_read(self, clique, enable_columnar_read):
        path = f"{self.tmp_path}/states"
        schema = [
            make_column("min_state", aggregate_state_type("min", "string")),
            make_column("max_state", aggregate_state_type("max", "double")),
            make_column("bool_state", aggregate_state_type("min", "bool")),
            make_column("float_state", aggregate_state_type("min", "float")),
        ]
        create("table", path, attributes={"schema": schema, "optimize_for": "scan"})
        write_table(
            path,
            [
                {"min_state": "pear", "max_state": -1.25, "bool_state": True, "float_state": 3.5},
                {"min_state": "apple", "max_state": -3.5, "bool_state": True, "float_state": 1.25},
                {"min_state": None, "max_state": None, "bool_state": None, "float_state": None},
            ],
            input_format=yson.loads(b"<complex_type_mode=positional>yson"),
        )

        assert clique.make_query(
            "select minMerge(min_state) as minimum, maxMerge(max_state) as maximum, "
            "toUInt8(minMerge(bool_state)) as bool_minimum, minMerge(float_state) as float_minimum "
            f"from `{path}`",
            settings={"chyt.enable_columnar_read": int(enable_columnar_read)},
        ) == [{"minimum": "apple", "maximum": -1.25, "bool_minimum": 1, "float_minimum": 1.25}]

    @authors("buyval01")
    @pytest.mark.parametrize("annotate_native_types", [False, True])
    def test_min_max_aggregate_state_write(self, clique, annotate_native_types):
        path = f"{self.tmp_path}/states"
        schema = [
            make_column("min_state", aggregate_state_type("min", "string")),
            make_column("max_state", aggregate_state_type("max", "double")),
        ]
        if annotate_native_types:
            clique.make_query(
                f"create table `{path}` (min_state AggregateFunction(min, String), "
                "max_state AggregateFunction(max, Float64)) engine=YtTable()",
                settings={"chyt.conversion.composite.annotate_result_schema_with_native_types": 1},
            )
            types = [column["type_v3"] for column in get(f"{path}/@schema")]
            assert [(type_["type_name"], type_["tag"]) for type_ in types] == [
                ("tagged", "AggregateFunction(min, String)"),
                ("tagged", "AggregateFunction(max, Float64)"),
            ]
        else:
            create("table", path, attributes={"schema": schema, "optimize_for": "scan"})
        clique.make_query(
            f"insert into `{path}` "
            "select minState(''), maxState(toFloat64(0)) from numbers(3)"
        )

        rows = read_table(path, output_format=yson.loads(b"<complex_type_mode=positional>yson"))
        assert list(yson.loads(rows, yson_type="list_fragment")) == [
            {"min_state": "", "max_state": 0.0},
        ]
        assert clique.make_query(
            "select minMerge(min_state) as minimum, maxMerge(max_state) as maximum"
            f" from `{path}`"
        ) == [{"minimum": "", "maximum": 0.0}]

    @authors("buyval01")
    @pytest.mark.parametrize("enable_columnar_read", [False, True])
    def test_sum_avg_aggregate_state_read(self, clique_with_query_log, enable_columnar_read):
        path = f"{self.tmp_path}/states"
        schema = [
            make_column("sum_state", aggregate_state_type("sum", "int8")),
            make_column("avg_state", aggregate_state_type("avg", "int8")),
        ]
        create("table", path, attributes={"schema": schema, "optimize_for": "scan"})
        write_table(
            path,
            [
                {"sum_state": 300, "avg_state": [300, 3]},
                {"sum_state": -20, "avg_state": [130, 1]},
                {"sum_state": 0, "avg_state": [0, 0]},
            ],
            input_format=yson.loads(b"<complex_type_mode=positional>yson"),
        )

        response = clique_with_query_log.make_query(
            f"select sumMerge(sum_state) as total, avgMerge(avg_state) as mean from `{path}`",
            settings={"chyt.enable_columnar_read": int(enable_columnar_read)},
            full_response=True,
        )
        assert response.json()["data"] == [{"total": 280, "mean": 107.5}]

        query_log_rows = clique_with_query_log.wait_and_get_query_log_rows(response.headers["X-ClickHouse-Query-Id"])
        for columnar, metric in [
            (True, "columnar_conversion_cpu_time_us"),
            (False, "non_columnar_conversion_cpu_time_us"),
        ]:
            count = sum(
                row.get("chyt_query_statistics", {})
                .get("secondary_query_source", {})
                .get(metric, {})
                .get("count", 0)
                for row in query_log_rows
            )
            assert (count > 0) == (columnar == enable_columnar_read), f"{metric}: {count} batches"

    @authors("buyval01")
    def test_sum_avg_aggregate_state_write(self, clique):
        path = f"{self.tmp_path}/states"
        schema = [
            make_column("sum_state", aggregate_state_type("sum", "int8")),
            make_column("avg_state", aggregate_state_type("avg", "int8")),
        ]
        create("table", path, attributes={"schema": schema, "optimize_for": "scan"})
        clique.make_query(
            f"insert into `{path}` "
            "select sumState(toInt8(100)), avgState(toInt8(number)) from numbers(3)"
        )

        rows = read_table(path, output_format=yson.loads(b"<complex_type_mode=positional>yson"))
        assert list(yson.loads(rows, yson_type="list_fragment")) == [
            {"sum_state": 300, "avg_state": [3, 3]},
        ]
        assert clique.make_query(
            "select "
            f"sumMerge(sum_state) as total, avgMerge(avg_state) as mean from `{path}`"
        ) == [{"total": 300, "mean": 1.0}]

    @authors("ivanzhukov", "babenko")
    @pytest.mark.timeout(240)
    def test_integer(self, clique):
        for type in ["int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64"]:
            self._check_single_column(clique, type, True, [i for i in range(10)])
            self._check_single_column(clique, type, True, [77] * 1000)
            self._check_single_column(clique, type, True, [1, 2, 3] * 100)
            self._check_single_column(clique, type, True, [11] * 1000 + [22] * 1000 + [33] * 1000)

            self._check_single_column(clique, type, False, [i if i % 3 == 0 else None for i in range(10)])
            self._check_single_column(clique, type, False, [None] * 1000)
            self._check_single_column(clique, type, False, [1, 2, 3, None] * 100)
            self._check_single_column(clique, type, False, [1] * 1000 + [None] * 1000 + [2] * 1000)

    @authors("ivanzhukov", "babenko")
    def test_signed_integer(self, clique):
        for type in [
            "int8",
            "int16",
            "int32",
            "int64",
        ]:
            self._check_single_column(clique, type, True, [-i for i in range(10)])

    @authors("ivanzhukov", "babenko")
    def test_boolean(self, clique):
        self._check_single_column(clique, "boolean", True, [i % 2 == 0 for i in range(10)])
        self._check_single_column(clique, "boolean", True, [False] * 100 + [True] * 200 + [True] * 100)

        self._check_single_column(clique, "boolean", False, [True, None, False, None, True, True, None, False])

    @authors("ivanzhukov", "babenko")
    def test_floating_point(self, clique):
        for type in ["double", "float"]:
            self._check_single_column(clique, type, True, [1.0, 2.0, 3.14, 2.7])

            self._check_single_column(clique, type, False, [1.0, 2.0, None, 3.14, 2.7, None])

    @authors("ivanzhukov", "babenko")
    def test_string(self, clique):
        self._check_single_column(clique, "string", True, ["hello", "world"])
        self._check_single_column(clique, "string", True, ["hello", "world"] * 100)
        self._check_single_column(clique, "string", True, ["hello"] * 1000)

        self._check_single_column(clique, "string", True, ["\x00" * 10, "some\x00nulls\x00inside", ""])

        self._check_single_column(clique, "string", False, ["hello", None, "world"])
        self._check_single_column(clique, "string", False, ["hello", "world", None] * 100)
        self._check_single_column(clique, "string", False, ["hello"] * 1000 + [None] * 1000 + ["world"] * 1000)

    @authors("ivanzhukov", "max42")
    def test_null_and_void(self, clique):
        self._check_single_column(clique, "null", False, [None] * 1000)
        self._check_single_column(clique, "void", False, [None] * 1000)

    @authors("ivanzhukov", "babenko")
    def test_yson(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={"schema": [{"name": "x", "type": "any"}], "optimize_for": "scan"},
            force=True,
        )
        row = {"x": {"some": {"yson": True}}}
        write_table(f"{self.tmp_path}/t", [row])
        assert yson.loads(clique.make_query(f"select * from `{self.tmp_path}/t`")[0]["x"].encode()) == row["x"]

    @authors("ivanzhukov", "babenko")
    def test_any_upcast(self, clique):
        schema = [
            {"name": "int64", "type": "int64"},
            {"name": "uint64", "type": "uint64"},
            {"name": "boolean", "type": "boolean"},
            {"name": "double", "type": "double"},
            {"name": "float", "type": "float"},
            {"name": "string", "type": "string"},
            {"name": "datetime", "type": "datetime"},
            {"name": "datetime64", "type": "datetime64"},
            {"name": "date", "type": "date"},
            {"name": "date32", "type": "date32"},
            {"name": "timestamp", "type": "timestamp"},
            {"name": "timestamp64", "type": "timestamp64"},
            {"name": "interval", "type": "interval"},
            {"name": "interval64", "type": "interval64"},
            {"name": "any", "type": "any"},
            {"name": "null", "type": "null"},
            {"name": "void", "type": "void"},
        ]
        create("table", f"{self.tmp_path}/s1", attributes={"schema": schema, "optimize_for": "scan"})
        create(
            "table",
            f"{self.tmp_path}/s2",
            attributes={"schema": [{"name": x["name"], "type": "any"} for x in schema], "optimize_for": "scan"},
        )
        row = {
            "int64": -123,
            "uint64": 456,
            "boolean": True,
            "double": 3.14,
            "float": -2.0,
            "string": "text",
            "datetime": 1,
            "datetime64": -1,
            "date": 2,
            "date32": -2,
            "timestamp": 3,
            "timestamp64": -3,
            "interval": 4,
            "interval64": -4,
            "any": {"hello": "world"},
            "null": None,
            "void": None,
        }
        null_row = {key: None for key in row.keys()}
        write_table(f"{self.tmp_path}/s1", [row, null_row])
        merge(in_=f"{self.tmp_path}/s1", out=f"{self.tmp_path}/s2")
        fields = ""
        for column in schema:
            if len(fields) > 0:
                fields += ", "
            fields += "ConvertYson({}, 'text') as {}".format(column["name"], column["name"])
        results = clique.make_query(f"select {{}} from `{self.tmp_path}/s2`".format(fields))
        for key, value in results[0].items():
            assert (yson.loads(value.encode()) if value is not None else None) == row[key]
        for key, value in results[1].items():
            assert value is None

    @authors("ivanzhukov", "babenko")
    def test_missing_column_becomes_null(self, clique):
        create("table", f"{self.tmp_path}/s1", attributes={"schema": [{"name": "a", "type": "int64"}], "optimize_for": "scan"})
        create(
            "table",
            f"{self.tmp_path}/s2",
            attributes={
                "schema": [{"name": "a", "type": "int64"}, {"name": "b", "type": "string"}],
                "optimize_for": "scan",
            },
        )
        write_table(f"{self.tmp_path}/s1", [{"a": 123}])
        merge(in_=f"{self.tmp_path}/s1", out=f"{self.tmp_path}/s2")
        assert clique.make_query(f"select * from `{self.tmp_path}/s2`")[0] == {"a": 123, "b": None}

    @authors("ivanzhukov", "babenko", "buyval01")
    def test_date_types(self, clique):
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
                ],
                "optimize_for": "scan",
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
        expected_result = [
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
        ) == expected_result

    @authors("ivanzhukov", "babenko")
    def test_nonuniform_nullability(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "x", "type": "string", "required": True},
                ],
                "optimize_for": "scan",
            },
        )
        write_table(f"{self.tmp_path}/t1", [{"x": "hello"}])
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "x", "type": "string", "required": False},
                ],
                "optimize_for": "scan",
            },
        )
        write_table(f"{self.tmp_path}/t2", [{"x": None}, {"x": "world"}])
        assert clique.make_query(f'select * from concatYtTables("{self.tmp_path}/t1", "{self.tmp_path}/t2") order by x') == [
            {"x": "hello"},
            {"x": "world"},
            {"x": None},
        ]

    @authors("ivanzhukov", "babenko")
    def test_integral_upcast(self, clique):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "x", "type": "int32", "required": True},
                ],
                "optimize_for": "scan",
            },
        )
        write_table(f"{self.tmp_path}/t1", [{"x": 1}])
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "x", "type": "int64", "required": True},
                ],
                "optimize_for": "scan",
            },
        )
        write_table(f"{self.tmp_path}/t2", [{"x": 2}])
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "x", "type": "int64", "required": True},
                ],
                "optimize_for": "scan",
            },
        )
        merge(in_=[f"{self.tmp_path}/t1", f"{self.tmp_path}/t2"], out=f"{self.tmp_path}/t")
        assert clique.make_query(f'select * from "{self.tmp_path}/t" order by x') == [{"x": 1}, {"x": 2}]


@enable_sequoia
class TestColumnarReadSequoia(TestColumnarRead):
    pass
