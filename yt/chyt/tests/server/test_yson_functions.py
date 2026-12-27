from base import ClickHouseTestBaseWithSharedClique, QueryFailedError

from yt_commands import (create, write_table, read_table, authors, raises_yt_error, merge)

import yt.yson as yson

import json


class TestYsonFunctions(ClickHouseTestBaseWithSharedClique):
    NUM_TEST_PARTITIONS = 3

    def setup_method(self, method):
        super().setup_method(method)
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "i", "type": "int64"},
                    {"name": "v", "type": "any"},
                    {"name": "key", "type": "string"},
                    {"name": "fmt", "type": "string"},
                ]
            },
        )
        write_table(
            f"{self.tmp_path}/t",
            [
                {
                    "i": 0,
                    "v": {
                        "i64": -42,
                        "ui64": yson.YsonUint64(23),
                        "bool": True,
                        "dbl": 3.14,
                        "str": "xyz",
                        "subnode": {
                            "i64": 123,
                        },
                        "arr_i64": [-1, 0, 1],
                        "arr_ui64": [1, 1, 2, 3, 5],
                        "arr_dbl": [-1.1, 2.71],
                        "arr_bool": [False, True, False],
                    },
                    "key": "/arr_i64/0",
                },
                {
                    "i": 1,
                    "v": {
                        "i64": "xyz",  # Wrong type.
                    },
                    "key": "/i64",
                    "fmt": "text",
                },
                {
                    "i": 2,
                    "v": {
                        "i64": yson.YsonUint64(2 ** 63 + 42),  # Out of range for getting value as i64.
                    },
                    "fmt": "text",
                },
                {
                    "i": 3,
                    "v": {},  # Key i64 is missing.
                    "fmt": "pretty",
                },
                {
                    "i": 4,
                    "v": {
                        "i64": 57,
                    },
                    "key": None,
                    "fmt": "pretty",
                },
                {
                    "i": 5,
                    "v": None,
                    "key": "/unknown",
                },
                {
                    "i": 6,
                    "v": {"x": 10},
                    "key": "/x/y/z"
                },
            ],
        )

    @authors("ivanzhukov", "max42")
    def test_read_int64_strict(self, clique):
        for i in range(4):
            query = f"select YPathInt64Strict(v, '/i64') from \"{self.tmp_path}/t\" where i = {i}"
            if i != 0:
                with raises_yt_error(code=QueryFailedError):
                    clique.make_query(query)
            else:
                result = clique.make_query(query)
                assert result[0].popitem()[1] == -42

    @authors("ivanzhukov", "max42")
    def test_read_uint64_strict(self, clique):
        result = clique.make_query(f"select YPathUInt64Strict(v, '/i64') from \"{self.tmp_path}/t\" where i = 4")
        assert result[0].popitem()[1] == 57

    @authors("ivanzhukov", "max42")
    def test_read_from_subnode(self, clique):
        result = clique.make_query(
            f"select YPathUInt64Strict(v, '/subnode/i64') from \"{self.tmp_path}/t\" where i = 0"
        )
        assert result[0].popitem()[1] == 123

    @authors("ivanzhukov", "max42", "dakovalkov")
    def test_read_int64_non_strict(self, clique):
        query = f"select YPathInt64(v, '/i64') from \"{self.tmp_path}/t\""
        result = clique.make_query(query)
        for i, item in enumerate(result):
            if i == 0:
                assert item.popitem()[1] == -42
            elif i == 4:
                assert item.popitem()[1] == 57
            else:
                assert item.popitem()[1] is None

    @authors("ivanzhukov", "max42")
    def test_read_all_types_strict(self, clique):
        query = (
            "select YPathInt64Strict(v, '/i64') as i64, YPathUInt64Strict(v, '/ui64') as ui64, "
            "YPathDoubleStrict(v, '/dbl') as dbl, YPathBooleanStrict(v, '/bool') as bool, "
            "YPathStringStrict(v, '/str') as str, YPathArrayInt64Strict(v, '/arr_i64') as arr_i64, "
            "YPathArrayUInt64Strict(v, '/arr_ui64') as arr_ui64, YPathArrayDoubleStrict(v, '/arr_dbl') as arr_dbl, "
            f"YPathArrayBooleanStrict(v, '/arr_bool') as arr_bool from \"{self.tmp_path}/t\" where i = 0"
        )
        result = clique.make_query(query)
        assert result == [
            {
                "i64": -42,
                "ui64": 23,
                "bool": True,
                "dbl": 3.14,
                "str": "xyz",
                "arr_i64": [-1, 0, 1],
                "arr_ui64": [1, 1, 2, 3, 5],
                "arr_dbl": [-1.1, 2.71],
                "arr_bool": [False, True, False],
            }
        ]

    @authors("ivanzhukov", "max42")
    def test_read_all_types_non_strict(self, clique):
        query = (
            "select YPathInt64(v, '/i64') as i64, YPathUInt64(v, '/ui64') as ui64, "
            "YPathDouble(v, '/dbl') as dbl, YPathBoolean(v, '/bool') as bool, "
            "YPathString(v, '/str') as str, YPathArrayInt64(v, '/arr_i64') as arr_i64, "
            "YPathArrayUInt64(v, '/arr_ui64') as arr_ui64, YPathArrayDouble(v, '/arr_dbl') as arr_dbl, "
            f"YPathArrayBoolean(v, '/arr_bool') as arr_bool from \"{self.tmp_path}/t\" where i = 3"
        )
        result = clique.make_query(query)
        assert result == [
            {
                "i64": None,
                "ui64": None,
                "bool": None,
                "dbl": None,
                "str": None,
                "arr_i64": [],
                "arr_ui64": [],
                "arr_dbl": [],
                "arr_bool": [],
            }
        ]

    @authors("ivanzhukov", "gudqeit")
    def test_parse_unexpected_type(self, clique):
        with raises_yt_error(code=QueryFailedError):
            clique.make_query("select YPathArrayInt64Strict('[[6];[7];[8]]', '')")

        result = clique.make_query("select YPathArrayInt64('[[6];[7];[8]]', '') as value")
        assert result == [{"value": []}]

    @authors("ivanzhukov", "max42")
    def test_const_args(self, clique):
        result = clique.make_query("select YPathString('{a=[1;2;{b=xyz}]}', '/a/2/b') as str")
        assert result == [{"str": "xyz"}]

    @authors("ivanzhukov", "max42", "dakovalkov")
    def test_nulls(self, clique):
        result = clique.make_query(
            "select YPathString(NULL, NULL) as a, YPathString(NULL, '/x') as b, " "YPathString('{a=1}', NULL) as c"
        )
        assert result == [{"a": None, "b": None, "c": None}]

        result = clique.make_query(f'select YPathInt64(v, key) from "{self.tmp_path}/t"')
        for i, item in enumerate(result):
            if i == 0:
                assert item.popitem()[1] == -1
            else:
                assert item.popitem()[1] is None

    # CHYT-157.
    @authors("ivanzhukov", "max42")
    def test_int64_as_any(self, clique):
        create("table", f"{self.tmp_path}/s1", attributes={"schema": [{"name": "a", "type": "int64"}]})
        create("table", f"{self.tmp_path}/s2", attributes={"schema": [{"name": "a", "type": "any"}]})
        lst = [{"a": -(2 ** 63)}, {"a": -42}, {"a": 123456789123456789}, {"a": 2 ** 63 - 1}]
        write_table(f"{self.tmp_path}/s1", lst)
        merge(in_=f"{self.tmp_path}/s1", out=f"{self.tmp_path}/s2")

        result = clique.make_query(f"select YPathInt64(a, '') as i from \"{self.tmp_path}/s2\" order by i")
        assert result == [{"i": row["a"]} for row in lst]

    @authors("ivanzhukov", "dakovalkov")
    def test_raw_yson_as_any(self, clique):
        object = {"a": [1, 2, {"b": "xxx"}]}
        create("table", f"{self.tmp_path}/s1", attributes={"schema": [{"name": "a", "type": "any"}]})
        write_table(f"{self.tmp_path}/s1", {"a": object})

        result = clique.make_query(f"select YPathRaw(a, '') as i from \"{self.tmp_path}/s1\"")
        assert result == [{"i": yson.dumps(object, "binary").decode()}]
        result = clique.make_query(f"select YPathRawStrict(a, '/a') as i from \"{self.tmp_path}/s1\"")
        assert result == [{"i": yson.dumps(object["a"], "binary").decode()}]
        result = clique.make_query(f"select YPathRaw(a, '', 'text') as i from \"{self.tmp_path}/s1\"")
        assert result == [{"i": yson.dumps(object, "text").decode()}]
        result = clique.make_query(f"select YPathRaw(a, '/b') as i from \"{self.tmp_path}/s1\"")
        assert result == [{"i": None}]
        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f"select YPathRawStrict(a, '/b') as i from \"{self.tmp_path}/s1\"")

    @authors("ivanzhukov", "dakovalkov")
    def test_ypath_extract(self, clique):
        object = {"a": [[1, 2, 3], [4, 5], [6, 7, 8, 9]]}
        create("table", f"{self.tmp_path}/s1", attributes={"schema": [{"name": "a", "type": "any"}]})
        write_table(f"{self.tmp_path}/s1", {"a": object})

        result = clique.make_query(f"select YPathExtract(a, '/a/1/1', 'UInt64') as i from \"{self.tmp_path}/s1\"")
        assert result == [{"i": object["a"][1][1]}]
        result = clique.make_query(f"select YPathExtract(a, '/a/2', 'Array(UInt64)') as i from \"{self.tmp_path}/s1\"")
        assert result == [{"i": object["a"][2]}]
        result = clique.make_query(
            f"select YPathExtract(a, '/a', 'Array(Array(UInt64))') as i from \"{self.tmp_path}/s1\""
        )
        assert result == [{"i": object["a"]}]
        result = clique.make_query(f"select YPathExtract(a, '/b', 'String') as i from \"{self.tmp_path}/s1\"")
        assert result == [{"i": ""}]
        # A numeric node extracted as String must be written in text form ("42"),
        # not as binary YSON (which would yield bytes like "\x02T").
        result = clique.make_query(
            "select YPathExtract('{key1={key2=42}}', '/key1/key2', 'String') as i")
        assert result == [{"i": "42"}]
        result = clique.make_query(
            "select YPathExtract('{key1={key2=42}}', '/key1/key2', 'Int64') as i")
        assert result == [{"i": 42}]

    # CHYT-370.
    @authors("ivanzhukov", "max42")
    def test_const_arguments(self, clique):
        assert clique.make_query("select YPathRaw('[foo; bar]', '', 'text') as a")[0] == {"a": '["foo";"bar";]'}
        with raises_yt_error(code=QueryFailedError):
            clique.make_query("select YPathRaw('[invalid_yson', '', 'text') as a")
            clique.make_query("select YPathRawStrict('[invalid_yson', '', 'text') as a")

    @authors("ivanzhukov", "max42")
    def test_different_format_per_row(self, clique):
        assert clique.make_query(f"select YPathRaw(v, '', fmt) as a from `{self.tmp_path}/t[#1:#5]`") == [
            {"a": yson.dumps(row["v"], row["fmt"]).decode()} for row in read_table(f"{self.tmp_path}/t[#1:#5]")
        ]

    @authors("ivanzhukov", "iharbychyk")
    def test_yson_extract_keys(self, clique):
        assert clique.make_query("select YSONExtractKeys('{a=hello;b=[-100;200.0;300]}') as res") == [{"res": ["a", "b"]}]
        assert clique.make_query("select YSONExtractKeys('{x={a=1;b=2};y={z={c=3}}}', 'y', 'z') as res") == [{"res": ["c"]}]
        assert clique.make_query("select YSONExtractKeys('{a=1;b=2}', 'c') as res") == [{"res": []}]
        assert clique.make_query("select YSONExtractKeys('[1;2;3]') as res") == [{"res": []}]
        assert clique.make_query("select YSONExtractKeys('{a=1,b=2}') as res") == [{"res": []}]

    @authors("buyval01")
    def test_yson_extract_string_serialization(self, clique):
        assert clique.make_query("""
            select YSONExtractString('%false') as yson, YSONExtractJSONString('%false') as json
        """) == [{"yson": "%false", "json": "false"}]

        text = "\u00a2\u20ac\U0001f600"
        assert clique.make_query("", settings={"query": f"""
            select YSONExtractString('["{text}"]') as yson,
                YSONExtractJSONString('["{text}"]') as json
        """}) == [{"yson": f"[\"{text}\";]", "json": f"[\"{text}\"]"}]

        assert clique.make_query(r"""
            select YSONExtractString('{a=[1;2]}') as yson,
                YSONExtractJSONString('{a=[1;2]}') as json,
                YSONExtractJSONString('[%nan;%inf;%-inf]') as non_finite,
                YSONExtractJSONString('["\\xFF"]') as invalid_value,
                isValidUTF8(invalid_value) as value_utf8,
                YSONExtractJSONString('{"\\xFF"=1}') as invalid_key,
                isValidUTF8(invalid_key) as key_utf8
        """) == [{
            "yson": "{\"a\"=[1;2;];}",
            "json": "{\"a\":[1,2]}",
            "non_finite": "[\"nan\",\"inf\",\"-inf\"]",
            "invalid_value": "[\"\ufffd\"]",
            "value_utf8": 1,
            "invalid_key": "{\"\ufffd\":1}",
            "key_utf8": 1,
        }]

        assert clique.make_query("""
            select YSONExtractJSONString('{a=[1];b=[2];c=hello;d=#}', key) as json,
                YSONExtractString('{a=[1];b=[2];c=hello;d=#}', key) as yson
            from (select arrayJoin(['a', 'b', 'c', 'd', 'missing']) as key)
            order by key
        """) == [
            {"json": "[1]", "yson": "[1;]"},
            {"json": "[2]", "yson": "[2;]"},
            {"json": "hello", "yson": "hello"},
            {"json": "", "yson": ""},
            {"json": "", "yson": ""},
        ]

    @authors("ivanzhukov", "a-dyu")
    def test_yson_to_json(self, clique):
        obj = {
            "a": {
                "i64": -42,
                "ui64": yson.YsonUint64(23),
                "bool": True,
                "dbl": 3.14,
                "str": "xyz",
                "subnode": {
                    "i64": 123,
                },
                "arr_i64": [-1, 0, 1],
                "arr_ui64": [1, 1, 2, 3, 5],
                "arr_dbl": [-1.1, 2.71],
                "arr_bool": [False, True, False],
                "null": None
            }
        }
        create("table", f"{self.tmp_path}/s1", attributes={"schema": [{"name": "a", "type": "any"}]})
        write_table(f"{self.tmp_path}/s1", {"a": obj})

        result = clique.make_query(f"select ConvertYsonToJson(a) as v from \"{self.tmp_path}/s1\"")
        json_res = json.loads(result[0]["v"])
        assert json_res == obj
        result = clique.make_query("select ConvertYsonToJson('[]') as v")
        json_res = json.loads(result[0]["v"])
        assert json_res == []
        result = clique.make_query("select ConvertYsonToJson('{a = 1}') as v")
        json_res = json.loads(result[0]["v"])
        assert json_res == {'a': 1}
        result = clique.make_query("select ConvertYsonToJson(null) as v")
        assert result[0]["v"] is None
