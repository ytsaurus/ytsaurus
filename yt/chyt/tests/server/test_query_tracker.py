from yt_commands import (authors,
                         create, exists, read_table, write_table,
                         raises_yt_error, create_user, set, make_ace, wait, get,
                         start_transaction, abort_transaction)

from yt.test_helpers import assert_items_equal

from yt_error_codes import AuthorizationErrorCode

from yt_type_helpers import decimal_type

from decimal_helpers import encode_decimal

import yt_queries
from yt_queries import start_query

from base import ClickHouseTestBase, Clique, enable_sequoia

from yt.wrapper import yson

from collections import defaultdict
import threading
import time
import queue
import pytest


class TestQueriesChyt(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 6

    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }

    def setup_method(self, method):
        super().setup_method(method)

    @authors("ivanzhukov", "gudqeit")
    def test_simple_query(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = start_query("chyt", "select 1", settings=settings)
            query.track()

            query_info = query.get()
            assert query_info["result_count"] == 1
            assert_items_equal(query.read_result(0), [{"1": 1}])

    @authors("ivanzhukov", "buyval01")
    def test_result_schema_contains_native_types(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query_text = (
                "select toUInt8(1) as uint8, "
                "CAST(2, 'Nullable(Int16)') as nullable_int16, "
                "toDateTime64('2019-01-01 00:00:00', 3, 'Asia/Istanbul') as datetime64, "
                "CAST([1], 'Array(UInt8)') as array_uint8, "
                "CAST('value', 'Variant(UInt64, String, Array(UInt64))') as variant"
            )

            query = start_query("chyt", query_text, settings=settings)
            query.track()
            schema = query.get_result(0)["schema"]
            assert schema[0]["type_v3"] == "uint8"
            assert schema[3]["type_v3"] == {
                "type_name": "list",
                "item": "uint8",
            }

            settings["annotate_result_schema_with_native_types"] = True
            query = start_query("chyt", query_text, settings=settings)
            query.track()
            schema = query.get_result(0)["schema"]
            assert [column["type_v3"]["tag"] for column in schema] == [
                "UInt8",
                "Nullable",
                "DateTime64(3, 'Asia/Istanbul')",
                "Array",
                "Variant(Array(UInt64), String, UInt64)",
            ]
            assert schema[3]["type_v3"] == {
                "type_name": "tagged",
                "tag": "Array",
                "item": {
                    "type_name": "list",
                    "item": {
                        "type_name": "tagged",
                        "tag": "UInt8",
                        "item": "uint8",
                    },
                },
            }

    @authors("ivanzhukov", "mpereskokova")
    def test_simple_query_not_indexed(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary", "is_indexed": False}
            query = start_query("chyt", "select 1", settings=settings)
            query.track()

            query_info = query.get()
            assert query_info["result_count"] == 1
            assert_items_equal(query.read_result(0), [{"1": 1}])

    @authors("ivanzhukov", "gudqeit")
    def test_read_table(self, query_tracker):
        table_schema = [{"name": "value", "type": "int64"}]
        create("table", f"{self.tmp_path}/test_table", attributes={"schema": table_schema})
        write_table(f"{self.tmp_path}/test_table", [{"value": 1}])

        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = start_query("chyt", f"select * from `{self.tmp_path}/test_table`", settings=settings)
            query.track()

            query_info = query.get()
            assert query_info["result_count"] == 1

            result_info = query.get_result(0)
            for column in result_info["schema"]:
                del column["type_v3"]
                del column["required"]
            result_info["schema"] = list(result_info["schema"])
            assert result_info["schema"] == table_schema
            assert_items_equal(query.read_result(0), [{"value": 1}])

    @authors("ivanzhukov", "gudqeit")
    def test_table_mutations(self, query_tracker):
        table_schema = [{"name": "value", "type": "int64"}]
        create("table", f"{self.tmp_path}/t1", attributes={"schema": table_schema})
        write_table(f"{self.tmp_path}/t1", [{"value": 1}])

        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = f"create table `{self.tmp_path}/t2` engine=YtTable() as select * from `{self.tmp_path}/t1`"
            query = start_query("chyt", query, settings=settings)
            query.track()

            query = f"insert into `{self.tmp_path}/t2` select * from `{self.tmp_path}/t1`"
            query = start_query("chyt", query, settings=settings)
            query.track()

            query = start_query("chyt", f"select * from `{self.tmp_path}/t2`", settings=settings)
            query.track()

            query_info = query.get()
            assert query_info["result_count"] == 1
            assert_items_equal(query.read_result(0), [{"value": 1}, {"value": 1}])

    @authors("ivanzhukov", "gudqeit")
    def test_query_settings(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            query_text = "select * from numbers(5)"
            expected = [{"number": 0}]
            settings = {
                "cluster": "primary",
                "clique": "ch_alias",
                "query_settings": {
                    "limit": "1",
                },
            }
            query = start_query("chyt", query_text, settings=settings)
            query.track()
            query_info = query.get()
            assert query_info["result_count"] == 1
            assert_items_equal(query.read_result(0), expected)

            # Unrecognized settings are flattened and passed as query settings.
            settings = {
                "cluster": "primary",
                "clique": "ch_alias",
                "limit": 1,
            }
            query = start_query("chyt", query_text, settings=settings)
            query.track()
            assert_items_equal(query.read_result(0), expected)

    @authors("ivanzhukov", "nadya73")
    def test_query_parameters(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {
                "cluster": "primary",
                "clique": "ch_alias",
                "query_settings": {
                    "param_word": "hello",
                    # An ordinary setting alongside it must still be applied as a
                    # setting: telling the two apart is the whole point.
                    "limit": "2",
                },
            }
            query = start_query(
                "chyt",
                "select number, {word:String} as word from numbers(10)",
                settings=settings)
            query.track()

            assert_items_equal(query.read_result(0), [
                {"number": 0, "word": "hello"},
                {"number": 1, "word": "hello"},
            ])

    @authors("ivanzhukov", "nadya73")
    def test_transaction_query_parameter(self, query_tracker):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "i", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"i": 1}])
        create("table", f"{self.tmp_path}/tt", attributes={"schema": [{"name": "i", "type": "int64"}]})

        with Clique(1, alias="*ch_alias"):
            tx = start_transaction(timeout=300000)
            try:
                settings = {
                    "cluster": "primary",
                    "clique": "ch_alias",
                    "query_settings": {"param__yt_transaction_id": tx},
                }

                # NB: `insert ... select` rather than `insert ... values`: inline
                # VALUES data does not survive the query tracker's transport.
                query = start_query(
                    "chyt", f'insert into "{self.tmp_path}/tt" select * from "{self.tmp_path}/t"', settings=settings)
                query.track()
                assert read_table(f"{self.tmp_path}/tt", tx=tx) == [{"i": 1}]
                # Had the parameter been dropped, the row would be here already.
                assert read_table(f"{self.tmp_path}/tt") == []

                query = start_query("chyt", f'select * from "{self.tmp_path}/tt"', settings=settings)
                query.track()
                assert_items_equal(query.read_result(0), [{"i": 1}])
            finally:
                abort_transaction(tx)

    @authors("ivanzhukov", "gudqeit")
    def test_query_error(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = start_query("chyt", f"select * from `{self.tmp_path}/t`", settings=settings)
            with raises_yt_error("failed"):
                query.track()
            assert query.get_state() == "failed"

    @authors("buyval01")
    def test_empty_query(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = start_query("chyt", "", settings=settings)
            with raises_yt_error("Query is empty"):
                query.track()
            assert query.get_state() == "failed"

    @authors("ivanzhukov", "gudqeit")
    def test_types(self, query_tracker):
        schema = [
            {
                "name": "list_int32",
                "type_v3": {
                    "type_name": "list",
                    "item": "int32",
                },
            },
            {
                "name": "decimal32",
                "type_v3": decimal_type(9, 2),
            },
            {
                "name": "string",
                "required": False,
                "type": "string",
            },
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t", [
            {
                "list_int32": [1, 2, 3],
                "decimal32": encode_decimal("1.1", 9, 2),
                "string": "some_str",
            },
            {
                "list_int32": [],
                "decimal32": encode_decimal("1.1", 9, 2),
                "string": None,
            }
        ])

        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = start_query("chyt", f"select * from `{self.tmp_path}/t`", settings=settings)
            query.track()

            assert_items_equal(query.read_result(0), [
                {
                    "list_int32": [1, 2, 3],
                    "decimal32": encode_decimal("1.1", 9, 2),
                    "string": "some_str",
                },
                {
                    "list_int32": [],
                    "decimal32": encode_decimal("1.1", 9, 2),
                    "string": yson.YsonEntity(),
                },
            ])

    @authors("ivanzhukov", "gudqeit")
    def test_user_has_no_access_to_clique(self, query_tracker):
        create_user("u1")

        table_schema = [{"name": "value", "type": "int64"}]
        create("table", f"{self.tmp_path}/test_table", attributes={"schema": table_schema})

        with Clique(1, alias="*ch_alias"):
            acl = [make_ace("deny", "u1", "use")]
            set("//sys/access_control_object_namespaces/chyt/ch_alias/principal/@acl", acl)
            settings = {
                "clique": "ch_alias",
                "cluster": "primary",
            }

            query = start_query(
                "chyt", f"select * from `{self.tmp_path}/test_table`",
                settings=settings,
                authenticated_user="u1",
            )

            with raises_yt_error("User \"u1\" has no access to clique \"ch_alias\""):
                query.track()

    @authors("ivanzhukov", "gudqeit")
    def test_user_has_no_access_to_data(self, query_tracker):
        create_user("u1")

        acl = [make_ace("deny", "u1", "read")]
        table_schema = [{"name": "value", "type": "int64"}]
        create("table", f"{self.tmp_path}/test_table", attributes={"schema": table_schema, "acl": acl})

        with Clique(1, alias="*ch_alias"):
            acl = [make_ace("allow", "u1", "use")]
            set("//sys/access_control_object_namespaces/chyt/ch_alias/principal/@acl", acl)
            settings = {
                "clique": "ch_alias",
                "cluster": "primary",
            }

            query = start_query(
                "chyt", f"select * from `{self.tmp_path}/test_table`",
                settings=settings,
                authenticated_user="u1",
            )

            with raises_yt_error(code=AuthorizationErrorCode):
                query.track()

    @authors("ivanzhukov", "mpereskokova")
    def test_query_ids(self, query_tracker):
        with Clique(1, alias="*ch_alias") as clique:
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = start_query("chyt", "select 1", settings=settings)
            query.track()

            wait(lambda: any(query.id == log["query_id"] for log in clique.make_query("select query_id from system.query_log")))

    @authors("ivanzhukov", "gudeqit", "dakovalkov")
    def test_conversion_for_const_columns(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}

            query = start_query("chyt", "select 1 as a from numbers(1000)", settings=settings)
            query.track()
            assert query.read_result(0) == [{"a": 1}] * 1000

            query = start_query("chyt", "select 'ab' as a from numbers(1000)", settings=settings)
            query.track()
            assert query.read_result(0) == [{"a": 'ab'}] * 1000

            query = start_query("chyt", "select [1, 2, 3] as a", settings=settings)
            query.track()
            assert query.read_result(0) == [{"a": [1, 2, 3]}]

            query = start_query("chyt", "select CAST(1, 'Nullable(UInt8)') as a", settings=settings)
            query.track()
            assert query.read_result(0) == [{"a": 1}]

            query = start_query("chyt", "select tuple(1, 'abc', 2) as a", settings=settings)
            query.track()
            assert query.read_result(0) == [{"a": [1, "abc", 2]}]

            query = start_query("chyt", "select CAST(123.23, 'Decimal(30, 2)') as a", settings=settings)
            query.track()
            assert query.read_result(0) == [{"a": encode_decimal("123.23", 30, 2)}]

    @authors("ivanzhukov", "gudqeit")
    def test_conversion_for_enums(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = start_query("chyt", "select CAST('a', 'Nullable(Enum8(\\'a\\' = 1))') as a", settings=settings)
            query.track()
            assert query.read_result(0) == [{"a": "a"}]

            query = start_query("chyt", "select CAST('a', 'Nullable(Enum16(\\'a\\' = 1))') as a", settings=settings)
            query.track()
            assert query.read_result(0) == [{"a": "a"}]

    @authors("ivanzhukov", "gudqeit")
    def test_conversion_for_ip_addresses(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = start_query("chyt", "select toIPv4('127.0.0.1') as ip", settings=settings)
            query.track()
            assert query.read_result(0) == [{"ip": "127.0.0.1"}]

            query = start_query("chyt", "select toIPv6('127.0.0.1') as ip", settings=settings)
            query.track()
            assert query.read_result(0) == [{"ip": "::ffff:127.0.0.1"}]

    @authors("ivanzhukov", "dakovalkov")
    def test_system_query_log(self, query_tracker):
        with Clique(1, alias="*ch_alias") as clique:
            wait(lambda: len(clique.make_query("select * from system.query_log limit 1")) > 0)

            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = start_query("chyt", "select * from system.query_log", settings=settings)
            query.track()

            assert len(query.read_result(0)) > 0

    @authors("ivanzhukov", "dakovalkov")
    def test_unsupported_types(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = """
                select
                    toDateTime64('2019-01-01 00:00:00', 2) as dt,
                    CAST(1, 'Enum(\\'hello\\' = 1, \\'world\\' = 2)') as en
            """
            query = start_query("chyt", query, settings=settings)
            query.track()

            assert query.read_result(0) == [{
                "dt": "2019-01-01 00:00:00.00",
                "en": "hello",
            }]

    @authors("ivanzhukov", "a-dyu")
    def test_multiquery(self, query_tracker):
        root_dir = f"{self.tmp_path}/exporter"
        create("map_node", root_dir)
        patch = {
            "yt": {
                "system_log_table_exporters": {
                    "cypress_root_directory": root_dir,
                    "default": {
                        "enabled": True,
                        "max_rows_to_keep": 100000,
                    },
                },
            }
        }
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 1}])
        with Clique(1, config_patch=patch, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}
            query = start_query(
                "chyt",
                f"""
                                select 1; // some comment
                                 set param_x=42; select {{x:UInt32}} as result; /* block comment */
                                 select a from '{self.tmp_path}/t';
                                """,
                settings=settings,
            )
            query.track()

            query_info = query.get()
            assert query_info["result_count"] == 3
            assert_items_equal(query.read_result(0), [{"1": 1}])
            assert_items_equal(query.read_result(1), [{"result": 42}])
            assert_items_equal(query.read_result(2), [{"a": 1}])

            def match(row):
                return row["initial_query_id"] == query.id and row["type"] == "QueryFinish" and row["is_initial_query"]

            table_path = root_dir + "/query_log/0"
            wait(lambda: exists(table_path))
            wait(lambda: len([r for r in read_table(table_path) if match(r)]) >= 4)
            rows = [r for r in read_table(table_path) if match(r)]
            assert len(rows) == 4

    @authors("ivanzhukov", "denmogilevec")
    def test_instance_specification(self, query_tracker):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "test_column", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"test_column" : i * 30} for i in range(3)])
        with Clique(4, export_query_log=True, alias="*ch_alias") as clique:
            queries = [
                start_query(
                    "chyt",
                    f"select * from `{self.tmp_path}/t`",
                    settings={"clique": "ch_alias", "cluster": "primary", "instance": cookie},
                )
                for cookie in range(4)
            ]
            for query in queries:
                query.track()

            rows = clique.wait_and_get_query_log_rows_batch(
                [query.id for query in queries], include_secondary_queries=False,
            )
            assert {row["query_id"]: row["chyt_instance_cookie"] for row in rows} == {
                query.id: cookie for cookie, query in enumerate(queries)
            }

    @authors("ivanzhukov", "denmogilevec")
    def test_query_cancel(self, query_tracker):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        for _ in range(10):
            write_table(f"<append=%true>{self.tmp_path}/t", [{"a": i} for i in range(100)])
        with Clique(1, export_query_log=True) as clique:
            settings = {"clique": clique.alias, "cluster": "primary"}
            query = f""" SELECT * FROM `{self.tmp_path}/t` WHERE NOT ignore(sleep(1));"""
            query = start_query("chyt", query, settings=settings)
            time.sleep(2)

            retry_limit = 3
            abort_attempt = 0
            while abort_attempt < retry_limit:
                try:
                    query.abort()
                except Exception:
                    abort_attempt += 1
                    time.sleep(0.3)
                    continue
                break
            assert abort_attempt < retry_limit

            def match(row):
                return row["initial_query_id"] == query.id and row["type"] != 'QueryStart'

            wait(lambda: exists(clique.query_log_table_path))
            wait(lambda: len([r for r in read_table(clique.query_log_table_path) if match(r)]) > 0)
            rows = [r for r in read_table(clique.query_log_table_path) if match(r)]
            print(rows)
            for row in rows:
                assert row["type"] in ("ExceptionBeforeStart", "ExceptionWhileProcessing")
                assert row["exception_code"] in (236, 394)


class TestQueriesChytWithRowLimit(ClickHouseTestBase):
    QUERY_TRACKER_DYNAMIC_CONFIG = {
        "chyt_engine": {
            "row_count_limit": 100,
        },
    }

    @authors("ivanzhukov", "ulya-sidorina")
    def test_result_truncation(self, query_tracker):
        with Clique(1, alias="*ch_alias"):
            settings = {"clique": "ch_alias", "cluster": "primary"}

            query = start_query("chyt", "select number from numbers(100)", settings=settings)
            query.track()
            assert not query.get_result(0)["is_truncated"]

            query = start_query("chyt", "select number from numbers(101)", settings=settings)
            query.track()
            assert query.get_result(0)["is_truncated"]


class TestChytEngineProgress(ClickHouseTestBase):
    def setup_method(self, method):
        super().setup_method(method)
        self._initialize_state()
        assert self.QUERY_QUEUE.qsize() == 0
        assert not self.QUERY_FINISHED.is_set()
        assert not self.QUERY_FAILED.is_set()

    def teardown_method(self, method):
        if self.TRACKING_THREAD is not None:
            self.TRACKING_THREAD.join()
            self.TRACKING_THREAD = None
        self.QUERY_FINISHED.clear()
        self.QUERY_FAILED.clear()

        super().teardown_method(method)

    def _initialize_state(self):
        if not hasattr(self, "_INITIALIZED"):
            self.QUERY_QUEUE = queue.Queue()
            self.QUERY_FINISHED = threading.Event()
            self.QUERY_FAILED = threading.Event()
            self.TRACKING_THREAD: threading.Thread = None
            self._INITIALIZED = True

    @staticmethod
    def _validate_progress_monotonicity(previous, current, expected_total_rows=None, expected_total_bytes=None):
        assert previous["read_rows"] <= current["read_rows"]
        assert previous["read_bytes"] <= current["read_bytes"]
        assert previous["total_rows_to_read"] <= current["total_rows_to_read"]
        assert previous["total_bytes_to_read"] <= current["total_bytes_to_read"]
        if expected_total_rows is not None:
            assert current["total_rows_to_read"] <= expected_total_rows
        if expected_total_bytes is not None:
            assert current["total_bytes_to_read"] <= expected_total_bytes

        keys = ["read_rows", "read_bytes", "total_rows_to_read", "total_bytes_to_read"]
        return any(previous[k] < current[k] for k in keys)

    @staticmethod
    def get_query_progress(query: yt_queries.Query):
        return query.get(attributes=["progress"])["progress"]

    def async_start_and_track_query(self, query, settings):
        def routine(query, settings):
            query = start_query("chyt", query, settings=settings)
            self.QUERY_QUEUE.put(query)

            try:
                query.track()
            except Exception:
                self.QUERY_FAILED.set()
                return

            self.QUERY_FINISHED.set()

        self.TRACKING_THREAD = threading.Thread(target=routine, args=(query, settings,))
        self.TRACKING_THREAD.start()

        return self.QUERY_QUEUE.get()

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("wait_progress_finish", [True, False])
    @pytest.mark.parametrize("enable_pull_mode", [False, True])
    def test_simple(self, query_tracker, wait_progress_finish, enable_pull_mode):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        for _ in range(10):
            write_table(f"<append=%true>{self.tmp_path}/t", [{"a": i} for i in range(100)])

        table_row_count = get(f"{self.tmp_path}/t/@row_count")
        table_data_weight = get(f"{self.tmp_path}/t/@data_weight")

        with Clique(1) as clique:
            settings = {"clique": clique.alias, "cluster": "primary"}
            if enable_pull_mode:
                settings["query_settings"] = {"chyt.execution.enable_input_specs_pulling": "1"}

            query = f""" SELECT * FROM `{self.tmp_path}/t` WHERE NOT ignore(sleep(1));"""
            query = self.async_start_and_track_query(query, settings)

            previous_total_progress = defaultdict(int)
            updates_count = 0

            def start_check():
                return self.QUERY_FAILED.is_set() or len(self.get_query_progress(query)) > 0
            wait(start_check)
            assert not self.QUERY_FAILED.is_set()

            while True:
                progress = query.get(attributes=["progress"])["progress"]
                assert progress.get("queries_count") == 1
                progress = progress["progress"][0]
                total_progress = progress["total_progress"]

                was_updated = self._validate_progress_monotonicity(
                    previous_total_progress,
                    total_progress,
                    expected_total_bytes=table_data_weight,
                    expected_total_rows=table_row_count,
                )
                if was_updated:
                    updates_count += 1

                previous_total_progress = total_progress
                if self.QUERY_FINISHED.is_set():
                    break
                time.sleep(0.5)

            if wait_progress_finish:
                wait(lambda: self.get_query_progress(query)["progress"][0]["total_progress"]["finished"])

            assert updates_count > 0
            assert previous_total_progress["read_rows"] == previous_total_progress["total_rows_to_read"]
            assert previous_total_progress["total_rows_to_read"] == table_row_count
            assert previous_total_progress["read_bytes"] == previous_total_progress["total_bytes_to_read"]
            assert previous_total_progress["total_bytes_to_read"] == table_data_weight


@enable_sequoia
class TestQueriesChytSequoia(TestQueriesChyt):
    pass
