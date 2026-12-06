from .base import QueriesTestBase

from yt_commands import (authors, raises_yt_error, create_dynamic_table,
                         sync_mount_table, insert_rows, create_user, get, ls, make_ace, set)

from yt_queries import start_query

from yt_type_helpers import (
    decimal_type,
    make_column,
    make_sorted_column,
    optional_type,
    list_type,
)

from yt.test_helpers import assert_items_equal

from decimal_helpers import encode_decimal

from yt.wrapper import yson

import pytest


class TestQueriesQL(QueriesTestBase):
    ENABLE_MULTIDAEMON = True
    USE_DYNAMIC_TABLES = True
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1

    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }

    @staticmethod
    def _create_simple_dynamic_table(path, sort_order="ascending", **attributes):
        attributes["dynamic_store_auto_flush_period"] = yson.YsonEntity()
        if "schema" not in attributes:
            attributes["schema"] = [
                make_sorted_column("key", optional_type("int64")),
                make_column("value", optional_type("string")),
            ]
        create_dynamic_table(path, **attributes)

    @staticmethod
    def _assert_select_result(path, settings, rows, is_truncated):
        q = start_query("ql", f"* from [{path}]", settings=settings)
        q.track()
        assert q.get()["result_count"] == 1
        assert_items_equal(q.read_result(0), rows)
        assert q.get_result(0)["is_truncated"] == yson.YsonBoolean(is_truncated)

    @authors("gudqeit", "sabdenovch")
    def test_simple_query(self, query_tracker):
        self._create_simple_dynamic_table("//tmp/t", enable_dynamic_store_read=True)
        sync_mount_table("//tmp/t")
        rows = [{"key": i, "value": str(i)} for i in range(2)]
        insert_rows("//tmp/t", rows)

        settings = {"cluster": "primary"}
        q = start_query("ql", "* from [//tmp/t]", settings=settings)
        q.track()

        info = q.get()
        assert info["result_count"] == 1
        assert_items_equal(q.read_result(0), rows)

        settings["allow_full_scan"] = False
        q = start_query("ql", "* from [//tmp/t]", settings=settings)
        with raises_yt_error():
            q.track()

    @authors("sinister")
    @pytest.mark.parametrize("role", [None, "default", "ql"])
    def test_rpc_proxy_role(self, query_tracker, role):
        self._create_simple_dynamic_table("//tmp/t", enable_dynamic_store_read=True)
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1, "value": "one"}])

        proxy = ls("//sys/rpc_proxies")[0]
        role_path = f"//sys/rpc_proxies/{proxy}/@role"
        original_role = get(role_path, default="default")
        set(role_path, role or "default")
        try:
            settings = {"cluster": "primary"}
            if role is not None:
                settings["rpc_proxy_role"] = role
            q = start_query("ql", "* from [//tmp/t]", settings=settings)
            q.track()
            assert_items_equal(q.read_result(0), [{"key": 1, "value": "one"}])
        finally:
            set(role_path, original_role)

    @authors("sinister")
    def test_missing_rpc_proxy_role(self, query_tracker):
        self._create_simple_dynamic_table("//tmp/t", enable_dynamic_store_read=True)
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1, "value": "one"}])

        q = start_query("ql", "* from [//tmp/t]", settings={
            "cluster": "primary",
            "rpc_proxy_role": "missing",
        })
        with raises_yt_error("No RPC proxies found"):
            q.track()
        assert q.get_state() == "failed"

    @authors("gudqeit")
    def test_query_error(self, query_tracker):
        settings = {"cluster": "primary"}
        q = start_query("ql", "* from [//tmp/t]", settings=settings)
        with raises_yt_error("Query .* failed"):
            q.track()
        assert q.get_state() == "failed"

    @authors("gudqeit")
    def test_types(self, query_tracker):
        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "str", "type": "string"},
            {"name": "list", "type_v3": {"type_name": "list", "item": "int32"}},
            {"name": "decimal32", "type_v3": decimal_type(9, 2)},
        ]
        self._create_simple_dynamic_table("//tmp/t", enable_dynamic_store_read=True, schema=schema)
        sync_mount_table("//tmp/t")
        rows = [
            {
                "key": 0,
                "list": [1, 2, 3],
                "decimal32": encode_decimal("1.1", 9, 2),
                "str": "some_str",
            },
            {
                "key": 1,
                "list": [],
                "decimal32": encode_decimal("1.1", 9, 2),
                "str": None,
            }
        ]
        insert_rows("//tmp/t", rows)

        settings = {"cluster": "primary"}
        q = start_query("ql", "* from [//tmp/t]", settings=settings)
        q.track()

        query_info = q.get()
        assert query_info["result_count"] == 1

        result_info = q.get_result(0)
        for column in result_info["schema"]:
            del column["type_v3"]
            del column["required"]
        result_info["schema"] = list(result_info["schema"])
        expected_schema = [
            {'name': 'key', 'type': 'int64'},
            {'name': 'str', 'type': 'string'},
            {'name': 'list', 'type': 'any'},
            {'name': 'decimal32', 'type': 'string'},
        ]
        assert result_info["schema"] == expected_schema
        assert_items_equal(q.read_result(0), rows)

    @authors("aleksandr.gaev")
    @pytest.mark.timeout(300)
    def test_big_result(self, query_tracker):
        self._create_simple_dynamic_table("//tmp/t", enable_dynamic_store_read=True)
        sync_mount_table("//tmp/t")

        value_size = 1024 * 1024
        settings = {"cluster": "primary"}

        # 14 MB
        rows = [{"key": i, "value": ''.join(['a' for _ in range(value_size)])} for i in range(14)]
        insert_rows("//tmp/t", rows)
        self._assert_select_result("//tmp/t", settings, rows, False)

        # 15 MB
        new_rows = [{"key": i, "value": ''.join(['b' for _ in range(value_size)])} for i in range(14, 15)]
        insert_rows("//tmp/t", new_rows)
        rows += new_rows
        self._assert_select_result("//tmp/t", settings, rows, False)

        # 16 MB
        new_rows = [{"key": i, "value": ''.join(['c' for _ in range(value_size)])} for i in range(15, 16)]
        insert_rows("//tmp/t", new_rows)
        rows += new_rows
        self._assert_select_result("//tmp/t", settings, rows[:15], True)

        # 17 MB
        new_rows = [{"key": i, "value": ''.join(['d' for _ in range(value_size)])} for i in range(16, 17)]
        insert_rows("//tmp/t", new_rows)
        rows += new_rows
        self._assert_select_result("//tmp/t", settings, rows[:15], True)

    @authors("sabdenovch")
    def test_supports_syntax_and_expression_builder_versions(self, query_tracker):
        self._create_simple_dynamic_table("//tmp/t", enable_dynamic_store_read=True, schema=[
            make_sorted_column("key", optional_type("int64")),
            make_column("list_v", list_type("int64"))

        ])
        sync_mount_table("//tmp/t")
        rows = [{"key": i, "list_v": [i * j for j in range(3)]} for i in range(2)]
        insert_rows("//tmp/t", rows)

        settings = {"cluster": "primary", "syntax_version": 2, "expression_builder_version": 2}
        q = start_query("ql", "select (T.list_v[1] + 2u) as p from `//tmp/t` as T", settings=settings)
        q.track()
        assert_items_equal(q.read_result(0), [{"p": p + 2} for p in range(2)])

    @authors("artemmashin")
    @pytest.mark.parametrize("stringify", [False, True])
    def test_output_row_limit(self, query_tracker, stringify):
        self._create_simple_dynamic_table("//tmp/t", enable_dynamic_store_read=True)
        sync_mount_table("//tmp/t")
        rows = [{"key": i, "value": str(i)} for i in range(3)]
        insert_rows("//tmp/t", rows)

        output_row_limit = 1
        settings = {
            "cluster": "primary",
            "output_row_limit": output_row_limit,
            "fail_on_incomplete_result": False,
        }
        if stringify:
            settings["output_row_limit"] = yson.dumps(output_row_limit)

        q = start_query("ql", "* from [//tmp/t] order by key limit 3", settings=settings)
        q.track()
        assert_items_equal(q.read_result(0), rows[:output_row_limit])

    @authors("artemmashin")
    @pytest.mark.parametrize("stringify", [False, True])
    @pytest.mark.parametrize("fail_on_incomplete_result", [False, True])
    def test_fail_on_incomplete_result(self, query_tracker, stringify, fail_on_incomplete_result):
        self._create_simple_dynamic_table("//tmp/t", enable_dynamic_store_read=True)
        sync_mount_table("//tmp/t")
        rows = [{"key": i, "value": str(i)} for i in range(3)]
        insert_rows("//tmp/t", rows)

        output_row_limit = 1
        settings = {
            "cluster": "primary",
            "output_row_limit": output_row_limit,
            "fail_on_incomplete_result": fail_on_incomplete_result,
        }
        if stringify:
            settings["fail_on_incomplete_result"] = yson.dumps(fail_on_incomplete_result)

        q = start_query("ql", "* from [//tmp/t] order by key limit 3", settings=settings)
        if fail_on_incomplete_result:
            with raises_yt_error("Query terminated prematurely due to excessive output"):
                q.track()
            assert q.get_state() == "failed"
        else:
            q.track()
            assert_items_equal(q.read_result(0), rows[:output_row_limit])

    @authors("artemmashin")
    @pytest.mark.parametrize("stringify", [False, True])
    def test_settings_parsing(self, query_tracker, stringify):
        self._create_simple_dynamic_table("//tmp/t", enable_dynamic_store_read=True)
        sync_mount_table("//tmp/t")
        rows = [{"key": i, "value": str(i)} for i in range(3)]
        insert_rows("//tmp/t", rows)

        for name, value in [
            ("cluster", "primary"),
            ("rpc_proxy_role", "default"),
            ("input_row_limit", 1_000_000),
            ("output_row_limit", 1_000_000),
            # A numeric-looking setting must remain a string, not be parsed as a YSON number.
            ("execution_pool", "123"),
            ("execution_backend", "native"),
            ("use_lookup_cache", False),
            ("udf_registry_path", "//tmp/udfs"),
            ("statistics_aggregation", "depth_omit_node"),
            ("enable_code_cache", True),
            ("use_canonical_null_relations", False),
            ("merge_versioned_rows", True),
            ("use_order_by_in_join_subqueries", False),
            ("syntax_version", 1),
            ("expression_builder_version", 1),
            ("allow_full_scan", True),
            ("allow_join_without_index", False),
            ("fail_on_incomplete_result", True),
        ]:
            if stringify and isinstance(value, (bool, int)):
                value = yson.dumps(value, yson_format="text")

            settings = {"cluster": "primary", name: value}
            self._assert_select_result("//tmp/t", settings, rows, False)

    @authors("artemmashin")
    def test_settings_parsing_error(self, query_tracker):
        for name, value in [
            ("cluster", 1),
            ("execution_backend", "invalid"),
            ("output_row_limit", "invalid"),
            ("syntax_version", "invalid"),
            ("fail_on_incomplete_result", "invalid"),
        ]:
            settings = {"cluster": "primary", name: value}
            q = start_query("ql", "* from [//tmp/t]", settings=settings)
            with raises_yt_error("Error parsing setting value") as err:
                q.track()
            parsing_error = err[0].find_matching_error(
                predicate=lambda error: error.message == "Error parsing setting value")
            assert parsing_error is not None
            assert parsing_error.attributes["key"] == name
            assert parsing_error.attributes["value"] == value
            assert q.get_state() == "failed"


##################################################################


@authors("apollo1321")
class TestQueriesQLRpcProxy(TestQueriesQL):
    ENABLE_MULTIDAEMON = True
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1


class TestQueriesQLAuthentication(TestQueriesQL):
    NUM_TEST_PARTITIONS = 2
    DELTA_RPC_PROXY_CONFIG = {
        "enable_authentication": True,
        "cypress_token_authenticator": {"secure": True},
    }

    @authors("sinister")
    def test_user_permissions(self, query_tracker):
        create_user("ql_user")
        create_user("ql_user_without_access")
        self._create_simple_dynamic_table("//tmp/t", enable_dynamic_store_read=True)
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1, "value": "one"}])
        set("//tmp/t/@inherit_acl", False)
        set("//tmp/t/@acl", [make_ace("allow", "ql_user", "read")])

        q = start_query("ql", "* from [//tmp/t]", settings={"cluster": "primary"}, authenticated_user="ql_user")
        q.track()
        assert_items_equal(q.read_result(0), [{"key": 1, "value": "one"}])

        q = start_query("ql", "* from [//tmp/t]", settings={"cluster": "primary"}, authenticated_user="ql_user_without_access")
        with raises_yt_error("Access denied"):
            q.track()
        assert q.get_state() == "failed"


class TestQueriesQLTls(TestQueriesQLAuthentication):
    # Cypress proxy only gets its TLS listener configuration outside multidaemon.
    ENABLE_MULTIDAEMON = False
    ENABLE_TLS = True
