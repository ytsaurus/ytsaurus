from .base import QueriesTestBase

from yt_commands import (
    abort_transaction, add_member, authors, create_access_control_object, create_group,
    remove, make_ace, raises_yt_error, wait, create_user, print_debug, select_rows,
    set, get, insert_rows, sync_compact_table, generate_uuid, ls)

from yt_error_codes import AuthorizationErrorCode, ResolveErrorCode

from yt_helpers import profiler_factory

from yt_queries import Query, start_query, list_queries, get_query_tracker_info, get_query

from yt.common import date_string_to_timestamp_mcs

from yt.test_helpers import assert_items_equal

from yt.wrapper import yson
from yt.wrapper.driver import make_formatted_request
import yt.packages.requests as requests

from yt.common import YtResponseError

import json

from collections import Counter
from builtins import set as Set

import pyarrow as pa

import pytest
import time


ADMIN_GROUPS = ("superusers", "qt_admins")


def add_query_tracker_admin(user, admin_group):
    if admin_group != "superusers":
        create_group(admin_group)

    add_member(user, admin_group)


def expect_queries(queries, list_result, incomplete=False):
    try:
        assert Set(q.id for q in queries) == Set(q["id"] for q in list_result["queries"])
        assert list_result["incomplete"] == incomplete
    except AssertionError:
        timestamp = list_result["timestamp"]
        print_debug(f"Assertion failed, dumping content of dynamic tables by timestamp {timestamp}")
        for table in ("active_queries", "finished_queries", "finished_queries_by_start_time", "finished_queries_by_aco_and_start_time", "finished_queries_by_user_and_start_time"):
            print_debug(f"{table}:")
            select_rows(f"* from [//sys/query_tracker/{table}]", timestamp=timestamp)
        raise


class TestMetrics(QueriesTestBase):
    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }

    @authors("mpereskokova")
    def test_active_queries_metrics(self, query_tracker):
        query_tracker = ls("//sys/query_tracker/instances")[0]
        profiler = profiler_factory().at_query_tracker(query_tracker)

        q = start_query("mock", "run_forever")

        active_queries_metric = profiler.gauge("query_tracker/active_queries")
        wait(lambda: active_queries_metric.get({"state": "Running"}) == 1)

        q.abort()
        wait(lambda: active_queries_metric.get({"state": "Running"}) == 0)

    @authors("mpereskokova")
    def test_state_time_metrics(self, query_tracker):
        query_tracker = ls("//sys/query_tracker/instances")[0]
        profiler = profiler_factory().at_query_tracker(query_tracker)
        state_time_metric = profiler.gauge("query_tracker/state_time")

        q1 = start_query("mock", "run_forever")
        wait(lambda: state_time_metric.get({"state": "Pending"}) is not None)
        assert state_time_metric.get({"state": "Running"}) is None
        assert state_time_metric.get({"state": "Aborting"}) is None

        q1.abort()
        wait(lambda: state_time_metric.get({"state": "Running"}) is not None)
        wait(lambda: state_time_metric.get({"state": "Aborting"}) is not None)
        assert state_time_metric.get({"state": "Failing"}) is None

        q2 = start_query("mock", "fail")
        with raises_yt_error("Query .* failed"):
            q2.track()
        wait(lambda: state_time_metric.get({"state": "Failing"}) is not None)
        assert state_time_metric.get({"state": "Completing"}) is None

        q3 = start_query("mock", "complete_after", settings={"duration": 0})
        q3.track()
        wait(lambda: state_time_metric.get({"state": "Completing"}) is not None)


class TestQueriesMock(QueriesTestBase):
    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }
    ENABLE_MULTIDAEMON = True

    @authors("mpereskokova")
    @pytest.mark.parametrize("settings", [None, {}, {"duration": 0}, {"cluster": "other", "duration": 0}])
    def test_start_query_default_cluster(self, query_tracker, settings):
        kwargs = {} if settings is None else {"settings": settings}
        q = start_query("mock", "complete_after", **kwargs)
        q.track()

        expected_settings = {"cluster": "primary", **(settings or {})}
        assert q.get()["settings"] == expected_settings

    @authors("max42")
    def test_fail(self, query_tracker):
        q = start_query("mock", "fail")
        with raises_yt_error("Query .* failed"):
            q.track()
        assert q.get_state() == "failed"

        q = start_query("mock", "fail_by_exception")
        with raises_yt_error("Query .* failed"):
            q.track()
        assert q.get_state() == "failed"

        q = start_query("mock", "fail_after", settings={"duration": 3000})
        with raises_yt_error("Query .* failed"):
            q.track()
        assert q.get_state() == "failed"

    @authors("max42")
    def test_abort(self, query_tracker):
        q = start_query("mock", "run_forever")
        wait(lambda: q.get_state() == "running")
        q.abort()
        q.track()
        assert q.get_state() == "aborted"

    @authors("ngc224")
    def test_fail_query_after_lease_loss(self, query_tracker):
        q = start_query("mock", "complete_after", settings={"duration": 60000})
        wait(lambda: q.get_state() == "running")

        active_query = q.get(attributes=["lease_transaction_id"])
        abort_transaction(active_query["lease_transaction_id"])

        with raises_yt_error("Query lease was lost; restarting query execution is unsafe"):
            q.track()

        assert q.get_state() == "failed"

    @authors("max42")
    def test_complete(self, query_tracker):
        error = {"code": 42, "message": "Mock query execution error", "attributes": {"some_attr": "some_value"}}
        schema = [{"name": "foo", "type": "int64"}, {"name": "bar", "type": "string"}]
        rows = [{"foo": 42, "bar": "abc"}, {"foo": -17, "bar": "def"}, {"foo": 123, "bar": "ghi"}]

        q = start_query("mock", "complete_after", settings={
            "duration": 3000,
            "results": [
                {"error": error},
                {"schema": schema, "rows": rows},
            ]
        })

        q.track()
        query_info = q.get()
        assert query_info["result_count"] == 2

        result_0_info = q.get_result(0)
        assert result_0_info["error"] == error
        with raises_yt_error("Mock query execution error"):
            q.read_result(0)

        result_1_info = q.get_result(1)
        for column in result_1_info["schema"]:
            del column["type_v3"]
            del column["required"]
        result_1_info["schema"] = list(result_1_info["schema"])
        assert result_1_info["data_statistics"]["row_count"] == 3
        assert result_1_info["data_statistics"]["data_weight"] == 36
        assert result_1_info["schema"] == schema
        assert_items_equal(q.read_result(1), rows)
        assert_items_equal(q.read_result(1, lower_row_index=1, upper_row_index=2), rows[1:2])
        assert_items_equal(q.read_result(1, lower_row_index=-1, upper_row_index=5), rows)
        assert_items_equal(q.read_result(1, lower_row_index=2, upper_row_index=1), [])
        assert_items_equal(q.read_result(1, columns=["foo"]), [{"foo": row["foo"]} for row in rows])
        assert q.read_result(1, columns=["bar", "foo", "bar"], output_format="dsv") == \
            b"""bar=abc\tfoo=42\nbar=def\tfoo=-17\nbar=ghi\tfoo=123\n"""

    @authors("dagorokhov")
    def test_read_empty_result(self, query_tracker):
        schema = [{"name": "foo", "type": "int64"}, {"name": "bar", "type": "string"}]

        q = start_query("mock", "complete_after", settings={
            "results": [
                {"schema": schema, "rows": []},
            ]
        })
        q.track()

        result = pa.ipc.open_stream(q.read_result(0, output_format=yson.YsonString(b"arrow"))).read_all()
        assert result.num_rows == 0
        assert result.column_names == ["foo", "bar"]

    @authors("kirsiv40")
    def test_assigned_tracker_attribute_saves_after_query_finishes(self, query_tracker):
        error = {"code": 42, "message": "Mock query execution error", "attributes": {"some_attr": "some_value"}}
        schema = [{"name": "foo", "type": "int64"}, {"name": "bar", "type": "string"}]
        rows = [{"foo": 42, "bar": "abc"}, {"foo": -17, "bar": "def"}, {"foo": 123, "bar": "ghi"}]

        q = start_query("mock", "complete_after", settings={
            "duration": 3000,
            "results": [
                {"error": error},
                {"schema": schema, "rows": rows},
            ]
        })

        wait(lambda: q.get_state() == "running")

        active_query_info = q.get()
        assert "assigned_tracker" in active_query_info

        q.track()

        finished_query_info = q.get()
        assert "assigned_tracker" in finished_query_info
        assert finished_query_info["assigned_tracker"] == active_query_info["assigned_tracker"]

    @authors("max42", "kirsiv40")
    def test_list(self, query_tracker):
        create_user("u1")
        create_user("u2")
        q0 = start_query("mock", "fail", authenticated_user="u1")
        q1 = start_query("mock", "complete_after", settings={"duration": 16000}, authenticated_user="u2")
        q2 = start_query("mock", "fail_by_exception", authenticated_user="u1")
        q3 = start_query("mock", "blahblah", authenticated_user="u2")
        q4 = start_query("mock", "fail_after", settings={"duration": 8000}, authenticated_user="u2")
        q5 = start_query("mock", "run_forever", authenticated_user="u1")
        q6 = start_query("mock", "run_forever", authenticated_user="u1")

        def collect_batch(attribute):
            queries = list_queries(cursor_direction="future", attributes=["id", attribute])
            result = []
            for q, expected_q in zip(queries["queries"], (q0, q1, q2, q3, q4, q5, q6)):
                assert q["id"] == expected_q.id
                result.append(q[attribute])
            return result

        q_times = collect_batch("start_time")

        wait(lambda: q6.get_state() == "running")
        q6.abort()

        def run_checks():
            expect_queries([q6, q5, q4, q3, q2, q1, q0], list_queries())
            expect_queries([q0, q1, q2, q3, q4, q5, q6], list_queries(cursor_direction="future"))

            expect_queries([q6, q5, q2, q0], list_queries(user="u1"))
            expect_queries([q4, q3, q1], list_queries(user="u2"))

            expect_queries([q5, q4],
                           list_queries(from_time=q_times[1], to_time=q_times[5], limit=2),
                           incomplete=True)
            expect_queries([q3, q2],
                           list_queries(from_time=q_times[1], to_time=q_times[5], limit=2, cursor_time=q_times[4]),
                           incomplete=True)
            expect_queries([q1],
                           list_queries(from_time=q_times[1], to_time=q_times[5], limit=2, cursor_time=q_times[2]))
            expect_queries([q1, q2, q3],
                           list_queries(from_time=q_times[1], to_time=q_times[5], limit=3, cursor_direction="future"),
                           incomplete=True)
            expect_queries([q4, q5],
                           list_queries(from_time=q_times[1], to_time=q_times[5], limit=3, cursor_direction="future",
                                        cursor_time=q_times[3]))

        while True:
            run_checks()
            q_states = collect_batch("state")
            print_debug("Query states:", q_states, "counts:", Counter(q_states))
            if q_states == ["failed", "completed", "failed", "failed", "failed", "running", "aborted"]:
                break

        expect_queries([q6], list_queries(state="aborted"))
        expect_queries([q4, q3, q2, q0], list_queries(state="failed"))
        expect_queries([q5], list_queries(state="running"))
        expect_queries([q1], list_queries(state="completed"))

        def check_sort_order(future_expected_asc, past_expected_asc, incomplete=False, **list_queries_kwargs):
            expect_queries(future_expected_asc, list_queries(cursor_direction="future", sort_order="ascending", **list_queries_kwargs), incomplete=incomplete)
            expect_queries(future_expected_asc[::-1], list_queries(cursor_direction="future", sort_order="descending", **list_queries_kwargs), incomplete=incomplete)
            expect_queries(future_expected_asc[::-1], list_queries(cursor_direction="future", sort_order="cursor", **list_queries_kwargs), incomplete=incomplete)
            expect_queries(future_expected_asc[::-1], list_queries(cursor_direction="future", **list_queries_kwargs), incomplete=incomplete)

            expect_queries(past_expected_asc, list_queries(cursor_direction="past", sort_order="ascending", **list_queries_kwargs), incomplete=incomplete)
            expect_queries(past_expected_asc[::-1], list_queries(cursor_direction="past", sort_order="descending", **list_queries_kwargs), incomplete=incomplete)
            expect_queries(past_expected_asc, list_queries(cursor_direction="past", sort_order="cursor", **list_queries_kwargs), incomplete=incomplete)
            expect_queries(past_expected_asc, list_queries(cursor_direction="past", **list_queries_kwargs), incomplete=incomplete)

        check_sort_order([q0, q1, q2, q3, q4, q5, q6], [q0, q1, q2, q3, q4, q5, q6], incomplete=False)
        check_sort_order([q0, q1], [q5, q6], incomplete=True, limit=2)
        check_sort_order([q4, q5, q6], [q0, q1, q2], incomplete=False, cursor_time=q_times[3])
        check_sort_order([q4, q5], [q1, q2], incomplete=True, limit=2, cursor_time=q_times[3])

    @authors("max42")
    def test_draft(self, query_tracker):
        q = start_query("mock", "blahblah", draft=True)
        q_info = q.get()
        assert q_info["state"] == "draft"
        assert q_info["query"] == "blahblah"
        assert list_queries()["queries"] == [q_info]

    @authors("max42")
    def test_annotations(self, query_tracker):
        q = start_query("mock", "complete_after", settings={"duration": 5000}, annotations={"foo": "bar"})
        wait(lambda: q.get_state() == "running")
        assert len(list_queries(filter="bar", use_full_text_search=False)["queries"]) == 1
        assert len(list_queries(filter="bar", use_full_text_search=True)["queries"]) == 1

        q.alter(annotations={"qux": "quux"})
        q_info = list_queries(filter="qux", attributes=["annotations", "state"], use_full_text_search=True)["queries"][0]
        assert q_info["annotations"] == {"qux": "quux"}
        assert q_info["state"] == "running"
        q_info = list_queries(filter="qux", attributes=["annotations", "state"], use_full_text_search=False)["queries"][0]
        assert q_info["annotations"] == {"qux": "quux"}
        assert q_info["state"] == "running"
        wait(lambda: q.get_state() == "completed")

        assert len(list_queries(filter="qux", use_full_text_search=False)["queries"]) > 0
        assert len(list_queries(filter="qux", use_full_text_search=True)["queries"]) > 0

        q.alter(annotations={"qwe": "asd"})
        assert len(list_queries(filter="asd", use_full_text_search=False)["queries"]) > 0
        assert len(list_queries(filter="asd", use_full_text_search=True)["queries"]) > 0

    @authors("mpereskokova")
    def test_rows_limit(self, query_tracker):
        schema = [{"name": "a", "type": "int64"}]
        rows = [{"a": 42}, {"a": 43}, {"a": 44}]
        q = start_query("mock", "complete_after", settings={
            "results": [
                {"schema": schema, "rows": rows, "is_truncated": True},
                {"schema": schema, "rows": rows, "is_truncated": False},
            ]
        })

        q.track()
        assert q.get_result(0)["is_truncated"]
        assert not q.get_result(1)["is_truncated"]

    @authors("kirsiv40")
    def test_is_indexed_flag(self, query_tracker):
        q = start_query("mock", "complete_after", settings={"duration": 1000})
        assert len(list_queries()["queries"]) == 1
        assert str(get_query(q.id)["is_indexed"]) == "true"
        q.track()
        assert len(list_queries()["queries"]) == 1
        assert str(get_query(q.id)["is_indexed"]) == "true"
        q = start_query("mock", "complete_after", settings={"duration": 1000, 'is_indexed': False})
        assert len(list_queries()["queries"]) == 1
        assert str(get_query(q.id)["is_indexed"]) == "false"
        q.track()
        assert len(list_queries()["queries"]) == 1
        assert str(get_query(q.id)["is_indexed"]) == "false"

    def _get_stored_finished_query_settings(self, query_id):
        rows = select_rows(f"settings from [//sys/query_tracker/finished_queries] where query_id = \"{query_id}\"")
        assert len(rows) == 1
        return rows[0]["settings"]

    @authors("mpereskokova")
    def test_tokens_are_stripped_from_completed_query_settings(self, query_tracker):
        settings = {
            "duration": 0,
            "cluster": "primary",
            "tokens": {"yql_auth_data": "secret_auth_data"},
        }
        q = start_query("mock", "complete_after", settings=settings)
        q.track()

        finished_settings = q.get()["settings"]
        assert "tokens" not in finished_settings
        assert finished_settings["cluster"] == "primary"
        assert finished_settings["duration"] == 0

        stored_settings = self._get_stored_finished_query_settings(q.id)
        assert "tokens" not in stored_settings
        assert stored_settings["cluster"] == "primary"

    @authors("mpereskokova")
    def test_tokens_are_stripped_from_aborted_query_settings(self, query_tracker):
        settings = {"tokens": {"yql_auth_data": "secret_auth_data"}}
        q = start_query("mock", "run_forever", settings=settings)
        wait(lambda: q.get_state() == "running")

        assert q.get()["settings"]["tokens"] == {"yql_auth_data": "secret_auth_data"}

        q.abort()
        q.track()

        assert "tokens" not in q.get()["settings"]
        assert "tokens" not in self._get_stored_finished_query_settings(q.id)

    @authors("mpereskokova")
    @pytest.mark.parametrize("finished", [False, True])
    def test_get_query_progress_parts(self, query_tracker, finished):
        q = start_query("mock", "run_forever")
        wait(lambda: q.get_state() == "running")

        if finished:
            q.abort()
            q.track()

        assert get_query(q.id)["progress"] == {}
        assert get_query(q.id, progress_options={})["progress"] == {}
        assert get_query(q.id, attributes=["progress"], progress_options={})["progress"] == {}

        query = get_query(q.id, attributes=["state"], progress_options={})
        assert query["state"] == ("aborted" if finished else "running")
        assert "progress" not in query

        for options in (
            {"progress_parts": ["yql_plan"]},
            {"after_main_revision": 5},
            {"after_progress_revision": 5},
            {"progress_parts": ["yql_plan"], "after_main_revision": 5, "after_progress_revision": 5},
            {"progress_parts": []},
            {"after_main_revision": 0, "after_progress_revision": 0},
        ):
            with raises_yt_error("stores progress in compact form"):
                get_query(q.id, progress_options=options)

            with raises_yt_error("Non-empty progress_options require the .*progress.* attribute to be requested"):
                get_query(q.id, attributes=["state"], progress_options=options)

    @authors("tinarsky")
    def test_start_query_retry(self, query_tracker):
        mutation_id = generate_uuid()
        q = start_query("mock", "run_forever", mutation_id=mutation_id)

        assert start_query("mock", "run_forever", mutation_id=mutation_id, retry=True).id == q.id
        with raises_yt_error("Duplicate request is not marked as"):
            start_query("mock", "run_forever", mutation_id=mutation_id)
        assert start_query("mock", "run_forever").id != q.id

    @authors("tinarsky")
    def test_start_query_retry_by_another_user(self, query_tracker):
        create_user("u1")
        create_user("u2")
        mutation_id = generate_uuid()
        q1 = start_query("mock", "run_forever", mutation_id=mutation_id, authenticated_user="u1")
        q2 = start_query("mock", "run_forever", mutation_id=mutation_id, authenticated_user="u2")

        assert q1.id != q2.id
        assert start_query("mock", "run_forever", mutation_id=mutation_id, retry=True, authenticated_user="u2").id == q2.id


class TestQueryTrackerBan(QueriesTestBase):
    NUM_QUERY_TRACKER = 1
    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }
    QUERY_TRACKER_DYNAMIC_CONFIG = {"state_check_period": 2000}
    ENABLE_MULTIDAEMON = True

    def _test_query_fails():
        start_query("mock", "run_forever")
        return False

    @authors("sinister")
    def test_active_queries_metrics_on_banned_tracker(self, query_tracker):
        address = query_tracker.query_tracker.addresses[0]
        instance_path = f"//sys/query_tracker/instances/{address}"
        monitoring_port = get(f"{instance_path}/orchid/config/monitoring_port")
        active_queries_metric = profiler_factory().at_query_tracker(address).gauge("query_tracker/active_queries")

        def exported_query_count(state):
            response = requests.get(f"http://localhost:{monitoring_port}/solomon/all", timeout=10)
            response.raise_for_status()
            for sensor in response.json()["sensors"]:
                labels = sensor["labels"]
                if (
                    labels.get("sensor") == "yt.query_tracker.active_queries"
                    and labels.get("state") == state
                    and "engine" not in labels
                    and "assigned_tracker" not in labels
                ):
                    return sensor.get("value")

        query = start_query("mock", "run_forever")
        wait(lambda: query.get_state() == "running")
        wait(lambda: active_queries_metric.get({"state": "Running"}) == 1)
        wait(lambda: exported_query_count("Running") == 1)

        set(f"{instance_path}/@banned", True)
        pending_query_ids = [generate_uuid() for _ in range(2)]
        try:
            wait(lambda: get(f"{instance_path}/orchid/state_checker/banned"))
            insert_rows("//sys/query_tracker/active_queries", [{
                "query_id": query_id,
                "engine": "mock",
                "user": "root",
                "query": "run_forever",
                "incarnation": 0,
                "start_time": 0,
                "execution_start_time": 0,
                "state": "pending",
                "settings": {},
                "annotations": {},
            } for query_id in pending_query_ids])

            wait(lambda: active_queries_metric.get({"state": "Pending"}) == 2)
            wait(lambda: exported_query_count("Pending") == 2)
            assert active_queries_metric.get({"state": "Running"}) == 1

            iterations_path = f"{instance_path}/orchid/query_tracker/acquisition_iterations"
            acquisition_iterations = get(iterations_path)
            wait(lambda: get(iterations_path) - acquisition_iterations >= 3)
            rows = select_rows("* from [//sys/query_tracker/active_queries]")
            assert {row["query_id"]: row["state"] for row in rows if row["query_id"] in pending_query_ids} == {
                query_id: "pending" for query_id in pending_query_ids
            }
        finally:
            set(f"{instance_path}/@banned", False)

        wait(lambda: active_queries_metric.get({"state": "Running"}) == 3)
        wait(lambda: active_queries_metric.get({"state": "Pending"}) == 0)
        wait(lambda: exported_query_count("Running") == 3)
        wait(lambda: query.get_state() == "running", ignore_exceptions=True)
        query.abort()
        for query_id in pending_query_ids:
            Query(query_id).abort()

    @authors("mpereskokova")
    def test_query_tracker_ban(self, query_tracker):
        address = query_tracker.query_tracker.addresses[0]
        set(f"//sys/query_tracker/instances/{address}/@banned", True)

        with raises_yt_error() as err:
            wait(TestQueryTrackerBan._test_query_fails)
        assert err[0].contains_text("No alive peers found")
        wait(lambda: get(f"//sys/query_tracker/instances/{address}/orchid/state_checker/banned"), ignore_exceptions=True)

        guid = generate_uuid()
        insert_rows("//sys/query_tracker/active_queries", [{
            "query_id": guid,
            "engine": "mock",
            "user": "root",
            "query": "run_forever",
            "incarnation": 0,
            "start_time": 0,
            "execution_start_time": 0,
            "state": "pending",
            "settings": {},
            "annotations": {},
        }])

        acquisition_iterations = get(f"//sys/query_tracker/instances/{address}/orchid/query_tracker/acquisition_iterations")
        wait(lambda: get(f"//sys/query_tracker/instances/{address}/orchid/query_tracker/acquisition_iterations") - acquisition_iterations >= 3)

        assert list(select_rows(f'* from [//sys/query_tracker/active_queries] WHERE query_id = "{guid}"'))[0]["state"] == "pending"

        set(f"//sys/query_tracker/instances/{address}/@banned", False)
        query = Query(guid)
        wait(lambda: query.get_state() == "running", ignore_exceptions=True)


class TestQueryTrackerResults(QueriesTestBase):
    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }
    ENABLE_MULTIDAEMON = True

    @authors("lucius")
    def test_query_tracker_results(self, query_tracker):
        guid = generate_uuid()
        insert_rows("//sys/query_tracker/finished_queries", [{
            "query_id": guid,
            "engine": "mock",
            "query": "select *",
            "files": None,
            "settings": None,
            "user": "test",
            "access_control_objects": None,
            "start_time": 0,
            "state": "completed",
            "progress": "",
            "error": {"attributes": {}, "code": 100, "message": ""},
            "result_count": 1,
            "finish_time": 0,
            "annotations": None,
        }])
        full_result = {"cluster": "test", "table_path": "tmp/test"}
        insert_rows("//sys/query_tracker/finished_query_results", [{
            "query_id": guid,
            "result_index": 0,
            "error": {"attributes": {}, "code": 100, "message": ""},
            "schema": [{"name": "a", "type": "int64"}],
            "data_statistics": {},
            "rowset": """[{"a": 1}]""",
            "is_truncated": False,
            "full_result": full_result,
        }])
        query = Query(guid)
        assert query.get_result(0)["full_result"] == yson.YsonMap(full_result)

    @authors("lucius")
    def test_query_tracker_results_empty(self, query_tracker):
        guid = generate_uuid()
        insert_rows("//sys/query_tracker/finished_queries", [{
            "query_id": guid,
            "engine": "mock",
            "query": "select *",
            "files": None,
            "settings": None,
            "user": "test",
            "access_control_objects": None,
            "start_time": 0,
            "state": "completed",
            "progress": "",
            "error": {"attributes": {}, "code": 100, "message": ""},
            "result_count": 1,
            "finish_time": 0,
            "annotations": None,
        }])
        insert_rows("//sys/query_tracker/finished_query_results", [{
            "query_id": guid,
            "result_index": 0,
            "error": {"attributes": {}, "code": 100, "message": ""},
            "schema": [{"name": "a", "type": "int64"}],
            "data_statistics": {},
            "rowset": """[{"a": 1}]""",
            "is_truncated": False,
            "full_result": None,
        }])
        query = Query(guid)
        assert query.get_result(0)["full_result"] == yson.YsonEntity()


class TestQueryTrackerQueryRestart(QueriesTestBase):
    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }
    ENABLE_MULTIDAEMON = True

    def _insert_query(self, state, query="run_forever", settings={}, error="", is_abort=False):
        guid = generate_uuid()
        query = {
            "query_id": guid,
            "engine": "mock",
            "user": "root",
            "query": query,
            "incarnation": 0,
            "start_time": 0,
            "execution_start_time": 0,
            "progress": "",
            "issues": {"code": 0, "message": "", "attributes": {}},
            "annotations": {},
            "state": state,
            "settings": settings,
        }
        if is_abort:
            query["abort_request"] = {"attributes": {}, "code": 100, "message": error}
        elif error:
            query["error"] = {"attributes": {}, "code": 100, "message": error}
            query["issues"] = query["error"]

        insert_rows("//sys/query_tracker/active_queries", [query])
        return guid

    @authors("mpereskokova")
    def test_query_tracker_aborting_query(self, query_tracker):
        error = "test_abort"
        guid = self._insert_query("aborting", error, is_abort=True)

        query = Query(guid)
        query.track()
        assert query.get_state() == "aborted"

    @authors("mpereskokova")
    def test_query_tracker_failing_query(self, query_tracker):
        guid = self._insert_query("failing", error="Test query failed")

        query = Query(guid)
        with raises_yt_error("Query .* failed"):
            query.track()

    @authors("mpereskokova")
    def test_query_tracker_completing_query(self, query_tracker):
        guid = self._insert_query("completing")

        query = Query(guid)
        query.track()

    @authors("mpereskokova")
    def test_query_tracker_running_query(self, query_tracker):
        guid = self._insert_query("running", query="complete_after", settings={"duration": 100})

        query = Query(guid)
        query.track()

    @authors("mpereskokova")
    def test_query_tracker_pending_query(self, query_tracker):
        guid = self._insert_query("pending", query="complete_after", settings={"duration": 100})

        query = Query(guid)
        query.track()


class TestAccessControl(QueriesTestBase):
    NUM_TEST_PARTITIONS = 16

    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }

    ENABLE_MULTIDAEMON = True

    @classmethod
    def modify_query_tracker_config(cls, config):
        config["admins_group"] = "qt_admins"

    @authors("krock21")
    def test_no_acos(self, query_tracker):
        create_user("u1")
        create_user("u2")
        q_u1 = start_query("mock", "u1", authenticated_user="u1")
        q_u2 = start_query("mock", "u2", authenticated_user="u2")
        q_u1.get(authenticated_user="u1")
        q_u2.get(authenticated_user="u2")
        with raises_yt_error(code=AuthorizationErrorCode):
            q_u1.get(authenticated_user="u2")
        with raises_yt_error(code=AuthorizationErrorCode):
            q_u2.get(authenticated_user="u1")

    @authors("krock21")
    def test_aco_does_not_exist(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_user("superuser_u3")
        add_member("superuser_u3", "superusers")
        create_access_control_object(
            "aco1",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u2", "use"),
                ]
            })
        q_u1 = start_query("mock", "run_forever", authenticated_user="u1", access_control_object="aco1")
        with raises_yt_error(code=ResolveErrorCode):
            start_query("mock", "run_forever", authenticated_user="u2", access_control_object="aco2")
        q_u1.get(authenticated_user="u2")

        # Delete ACO and verify that owner and superusers can still access it.
        remove("//sys/access_control_object_namespaces/queries/aco1")
        q_u1.get(authenticated_user="u1")
        q_u1.get(authenticated_user="superuser_u3")
        with raises_yt_error():
            q_u1.get(authenticated_user="u2")

    @authors("krock21")
    def test_aco_denies_author(self, query_tracker):
        create_user("u1")
        create_access_control_object(
            "aco_denies_author",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("deny", "u1", "use"),
                ]
            })
        q_u1 = start_query("mock", "run_forever", authenticated_user="u1", access_control_object="aco_denies_author")
        q_u1.get(authenticated_user="u1")

    @authors("ngc224")
    @pytest.mark.parametrize("admin_group", ADMIN_GROUPS)
    def test_query_tracker_admins_bypass_access_control(self, query_tracker, admin_group):
        create_user("u1")
        create_user("qt_admin")
        add_query_tracker_admin("qt_admin", admin_group)

        q = start_query(
            "mock",
            "run_forever",
            authenticated_user="u1",
            access_control_object="nobody",
        )

        q.get(authenticated_user="qt_admin")
        expect_queries([q], list_queries(authenticated_user="qt_admin"))
        q.alter(authenticated_user="qt_admin", annotations={"owner": "u1"})
        wait(lambda: q.get_state() == "running")
        q.abort(authenticated_user="qt_admin")

        finished = start_query(
            "mock",
            "complete_after",
            authenticated_user="u1",
            access_control_objects=["nobody"],
            settings={
                "duration": 0,
                "results": [{
                    "schema": [{"name": "value", "type": "int64"}],
                    "rows": [{"value": 42}],
                }],
            },
        )

        finished.track()

        assert finished.get_result(
            0, authenticated_user="qt_admin"
        )["schema"][0]["name"] == "value"

        assert list(finished.read_result(
            0, authenticated_user="qt_admin")
        ) == [{"value": 42}]

    @authors("krock21")
    def test_get(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_user("u3")
        create_access_control_object(
            "aco_get",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u2", "use"),
                    make_ace("allow", "u3", "read"),
                    make_ace("allow", "u3", "write"),
                    make_ace("allow", "u3", "administer"),
                ]
            })
        q_u1 = start_query("mock", "run_forever", authenticated_user="u1", access_control_object="aco_get")
        q_u1.get(authenticated_user="u2")
        with raises_yt_error(code=AuthorizationErrorCode):
            q_u1.get(authenticated_user="u3")

    @authors("krock21")
    def test_get_aco_in_response(self, query_tracker):
        create_user("u1")
        create_access_control_object(
            "aco_get_aco_in_response",
            "queries")
        q_active = start_query("mock", "run_forever", authenticated_user="u1", access_control_object="aco_get_aco_in_response")
        q_finished = start_query("mock", "complete_after", settings={"duration": 100}, authenticated_user="u1", access_control_object="aco_get_aco_in_response")
        q_without_aco_active = start_query("mock", "run_forever", authenticated_user="u1")
        q_without_aco_finished = start_query("mock", "complete_after", settings={"duration": 100}, authenticated_user="u1")

        wait(lambda: q_finished.get_state() == "completed")
        wait(lambda: q_without_aco_finished.get_state() == "completed")

        assert q_active.get()["access_control_object"] == "aco_get_aco_in_response"
        assert "access_control_object" not in q_active.get(attributes=["id"])

        assert q_finished.get()["access_control_object"] == "aco_get_aco_in_response"
        assert "access_control_object" not in q_finished.get(attributes=["id"])

        # We may want to change behaviour here to return "nobody" in this case
        assert "access_control_object" not in q_without_aco_active.get()
        assert "access_control_object" not in q_without_aco_active.get(attributes=["id"])

        assert "access_control_object" not in q_without_aco_finished.get()
        assert "access_control_object" not in q_without_aco_finished.get(attributes=["id"])

    @authors("krock21")
    def test_abort(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_user("u3")
        create_access_control_object(
            "aco_abort",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u2", "administer"),
                    make_ace("allow", "u3", "read"),
                    make_ace("allow", "u3", "write"),
                    make_ace("allow", "u3", "use"),
                ]
            })
        q_u1 = start_query("mock", "run_forever", authenticated_user="u1", access_control_object="aco_abort")
        wait(lambda: q_u1.get_state() == "running")
        with raises_yt_error(code=AuthorizationErrorCode):
            q_u1.abort(authenticated_user="u3")
        q_u1.abort(authenticated_user="u2")

    @authors("krock21")
    def test_get_query_result(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_user("u3")
        create_access_control_object(
            "aco_get_query_result",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u2", "read"),
                    make_ace("allow", "u3", "administer"),
                    make_ace("allow", "u3", "write"),
                    make_ace("allow", "u3", "use"),
                ]
            })
        q_u1 = start_query("mock", "complete_after", authenticated_user="u1", access_control_object="aco_get_query_result", settings={
            "duration": 3000,
            "results": [
                {"schema": [{"name": "foo", "type": "int64"}], "rows": [{"foo": 42}]},
            ]
        })
        q_u1.track()
        q_u1.get_result(0, authenticated_user="u2")
        with raises_yt_error(code=AuthorizationErrorCode):
            q_u1.get_result(0, authenticated_user="u3")

    @authors("krock21")
    def test_read_query_result(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_user("u3")
        create_access_control_object(
            "aco_read_query_result",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u2", "read"),
                    make_ace("allow", "u3", "administer"),
                    make_ace("allow", "u3", "write"),
                    make_ace("allow", "u3", "use"),
                ]
            })
        q_u1 = start_query("mock", "complete_after", authenticated_user="u1", access_control_object="aco_read_query_result", settings={
            "duration": 3000,
            "results": [
                {"schema": [{"name": "foo", "type": "int64"}], "rows": [{"foo": 42}]},
            ]
        })
        q_u1.track()
        q_u1.read_result(0, authenticated_user="u2")
        with raises_yt_error(code=AuthorizationErrorCode):
            q_u1.read_result(0, authenticated_user="u3")

    @authors("krock21")
    def test_alter(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_user("u3")
        create_access_control_object(
            "aco_alter",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u2", "administer"),
                    make_ace("allow", "u3", "read"),
                    make_ace("allow", "u3", "write"),
                    make_ace("allow", "u3", "use"),
                ]
            })
        q_u1 = start_query("mock", "run_forever", authenticated_user="u1", access_control_object="aco_alter")
        q_u1.alter(authenticated_user="u2", annotations={"qwe": "asd"})
        with raises_yt_error(code=AuthorizationErrorCode):
            q_u1.alter(authenticated_user="u3", annotations={"qwe2": "asd3"})

    @authors("krock21", "mpereskokova")
    def test_alter_aco(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_user("u3")
        create_access_control_object(
            "aco_alter_aco",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u2", "administer"),
                    make_ace("allow", "u3", "read"),
                    make_ace("allow", "u3", "write"),
                    make_ace("allow", "u3", "use"),
                ]
            })
        create_access_control_object(
            "aco_alter_aco_u3",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u3", "administer"),
                ]
            })
        q_u1 = start_query("mock", "run_forever", authenticated_user="u1", access_control_object="aco_alter_aco")
        q_u2 = start_query("mock", "complete_after", settings={"duration": 0}, authenticated_user="u1", access_control_object="everyone")
        q_u2.track()

        q_u2.alter(authenticated_user="u1", access_control_object="nobody")
        q_u2.alter(authenticated_user="u1", annotations={"qwe": "asd"}, access_control_object="everyone")

        q_u1.alter(authenticated_user="u1", access_control_object="aco_alter_aco")

        q_u1.alter(authenticated_user="u2", annotations={"qwe": "asd"}, access_control_object="nobody")
        with raises_yt_error(code=AuthorizationErrorCode):
            q_u1.alter(authenticated_user="u2", annotations={"qwe": "asd"}, access_control_object="aco_alter_aco")

        q_u1.alter(authenticated_user="u1", access_control_object="aco_alter_aco")

        with raises_yt_error(code=AuthorizationErrorCode):
            q_u1.alter(authenticated_user="u3", access_control_object="nobody")
        with raises_yt_error(code=AuthorizationErrorCode):
            q_u1.alter(authenticated_user="u3", access_control_object="aco_alter_aco")

        q_u1.alter(authenticated_user="u1", access_control_object="aco_alter_aco_u3")

        q_u1.alter(authenticated_user="u3", access_control_object="aco_alter_aco")
        with raises_yt_error(code=AuthorizationErrorCode):
            q_u1.alter(authenticated_user="u3", access_control_object="aco_alter_aco_u3")

        with raises_yt_error(code=ResolveErrorCode):
            q_u1.alter(authenticated_user="u1", access_control_object="nonexistent_aco")

    @authors("mpereskokova")
    def test_alter_filter_factors(self, query_tracker):
        q1 = start_query("mock", "run_forever")
        q2 = start_query("mock", "complete_after", settings={"duration": 1000})
        q2.track()

        expect_queries([q1], list_queries(filter="run_forever"))
        expect_queries([q2], list_queries(filter="complete_after"))
        expect_queries([], list_queries(filter="asd"))

        q1.alter(annotations={"qwe": "asd"})
        q2.alter(annotations={"qwe": "asd"})

        expect_queries([q1], list_queries(filter="run_forever"))
        expect_queries([q2], list_queries(filter="complete_after"))
        expect_queries([q1, q2], list_queries(filter="asd"))


class TestGetQueryTrackerInfo(QueriesTestBase):
    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }
    ENABLE_MULTIDAEMON = True
    SUPPORTED_FEATURES = {
        'access_control': True,
        'multiple_aco': True,
        'new_search_on_proxies': True,
        'new_search': True,
        'not_indexing': True,
        'not_indexing_on_proxies': True,
        'declare_params': True,
        'declare_params_on_proxies': True,
        'tutorials': True,
        'tutorials_on_proxies': True,
        'progress_v2': True,
        'progress_v2_on_proxies': True,
        'issues': True,
        'issues_on_proxies': True,
    }

    @authors("aleksandr.gaev", "kirsiv40", "mpereskokova")
    def test_get_query_tracker_info(self, query_tracker):
        def check_qt_info(expected=None, **kwargs):
            info = get_query_tracker_info(**kwargs)
            assert isinstance(info.pop("expected_tables_version"), int)
            assert info == expected

        supported_features = self.SUPPORTED_FEATURES

        check_qt_info(
            expected={
                'query_tracker_stage': 'production',
                'cluster_name': 'primary',
                'supported_features': supported_features,
                'access_control_objects': ['admin', 'everyone', 'everyone-share', 'nobody'],
                'clusters': ['primary'],
                'engines_info' : {},
            })
        check_qt_info(
            expected={
                'query_tracker_stage': 'production',
                'cluster_name': '',
                'supported_features': {},
                'access_control_objects': [],
                'clusters': [],
                'engines_info' : {},
            },
            attributes=[])
        check_qt_info(
            expected={
                'query_tracker_stage': 'production',
                'cluster_name': 'primary',
                'supported_features': {},
                'access_control_objects': [],
                'clusters': [],
                'engines_info' : {},
            },
            attributes=["cluster_name"])

        check_qt_info(
            expected={
                'query_tracker_stage': 'production',
                'cluster_name': '',
                'supported_features': supported_features,
                'access_control_objects': [],
                'clusters': [],
                'engines_info' : {},
            },
            attributes=["supported_features"])
        check_qt_info(
            expected={
                'query_tracker_stage': 'production',
                'cluster_name': '',
                'supported_features': {},
                'access_control_objects': ['admin', 'everyone', 'everyone-share', 'nobody'],
                'clusters': [],
                'engines_info' : {},
            },
            attributes=["access_control_objects"])
        check_qt_info(
            expected={
                'query_tracker_stage': 'production',
                'cluster_name': '',
                'supported_features': {},
                'access_control_objects': [],
                'clusters': ['primary'],
                'engines_info' : {},
            },
            attributes=["clusters"])
        check_qt_info(
            expected={
                'query_tracker_stage': 'production',
                'cluster_name': '',
                'supported_features': {},
                'access_control_objects': [],
                'clusters': [],
                'engines_info' : {},
            },
            attributes=["engines_info"])
        check_qt_info(
            expected={
                'query_tracker_stage': 'production',
                'cluster_name': 'primary',
                'supported_features': supported_features,
                'access_control_objects': ['admin', 'everyone', 'everyone-share', 'nobody'],
                'clusters': ['primary'],
                'engines_info' : {},
            },
            yql_agent_stage="some-invalid-stage")
        check_qt_info(
            expected={
                'query_tracker_stage': 'testing',
                'cluster_name': 'primary',
                'supported_features': supported_features,
                'access_control_objects': ['admin', 'everyone', 'everyone-share', 'nobody'],
                'clusters': ['primary'],
                'engines_info' : {},
            },
            stage='testing')


class TestShare(QueriesTestBase):
    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }
    ENABLE_MULTIDAEMON = True

    @authors("mpereskokova")
    def test_share(self, query_tracker):
        create_user("u1")
        create_user("u2")

        q = start_query("mock", "run_forever", authenticated_user="u1", access_control_object="everyone-share")

        q.get(authenticated_user="u2")
        expect_queries([q], list_queries(authenticated_user="u1"))
        expect_queries([], list_queries(authenticated_user="u2"))


class TestSecrets(QueriesTestBase):
    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }
    ENABLE_MULTIDAEMON = True

    @authors("mpereskokova")
    def test_secrets(self, query_tracker):
        secrets = [{'category': '', 'id': 'geheim', 'subcategory': '', 'ypath': '//tmp/secret_path_to_secret_value'}]

        q1 = start_query("mock", "complete_after", settings={"duration": 1000}, secrets=secrets)
        q1.track()
        q1_info = q1.get()
        assert q1_info["secrets"] == secrets

        q2 = start_query("mock", "fail", secrets=secrets)
        with raises_yt_error("Query .* failed"):
            q2.track()
        q2_info = q2.get()
        assert q2_info["secrets"] == secrets


class TestIndexTables(QueriesTestBase):
    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }
    ENABLE_MULTIDAEMON = True

    @authors("mpereskokova")
    def test_start_query(self, query_tracker):
        create_user("user")

        q = start_query("mock", "complete_after", settings={"duration": 0}, access_control_objects=["everyone", "everyone-share"], authenticated_user="user")
        q.track()
        q_info = q.get()

        queries_by_aco = list(select_rows("* from [//sys/query_tracker/finished_queries_by_aco_and_start_time]"))
        assert len(queries_by_aco) == 2

        assert queries_by_aco[0]["query_id"] == q_info["id"]
        assert queries_by_aco[0]["access_control_object"] == "everyone"
        assert queries_by_aco[0]["minus_start_time"] == -date_string_to_timestamp_mcs(q_info["start_time"])

        assert queries_by_aco[1]["query_id"] == q_info["id"]
        assert queries_by_aco[1]["access_control_object"] == "everyone-share"
        assert queries_by_aco[1]["minus_start_time"] == -date_string_to_timestamp_mcs(q_info["start_time"])

        queries_by_user = list(select_rows("* from [//sys/query_tracker/finished_queries_by_user_and_start_time]"))
        assert len(queries_by_user) == 1

        assert queries_by_user[0]["user"] == "user"
        assert queries_by_user[0]["minus_start_time"] == -date_string_to_timestamp_mcs(q_info["start_time"])

    @authors("mpereskokova")
    def test_list_queries(self, query_tracker):
        create_user("u1")
        create_user("u2")

        q1 = start_query("mock", "complete_after", settings={"duration": 0}, access_control_objects=["everyone"], authenticated_user="u2")
        q2 = start_query("mock", "complete_after", settings={"duration": 0}, access_control_objects=["everyone", "everyone-share"], authenticated_user="u1")
        q1.track()
        q2.track()

        expect_queries([q2, q1], list_queries(authenticated_user="u1", limit=2))


class TestMultipleAccessControl(QueriesTestBase):
    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }
    ENABLE_MULTIDAEMON = True

    @authors("mpereskokova")
    def test_start_query(self, query_tracker):
        create_user("u1")

        start_query("mock", "run_forever", authenticated_user="u1", access_control_object="nobody")
        start_query("mock", "run_forever", authenticated_user="u1", access_control_objects=["nobody"])
        with raises_yt_error():
            start_query("mock", "run_forever", authenticated_user="u1", access_control_objects=["nobody"], access_control_object="nobody")

    @authors("mpereskokova")
    def test_alter_aco(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_access_control_object(
            "aco",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u1", "read"),
                    make_ace("allow", "u1", "use"),
                ]
            })

        q = start_query("mock", "run_forever", authenticated_user="u2", access_control_object="nobody")
        with raises_yt_error(code=AuthorizationErrorCode):
            q.get(authenticated_user="u1")

        with raises_yt_error(code=AuthorizationErrorCode):
            q.alter(authenticated_user="u1", access_control_objects=["aco", "nobody"])
        q.alter(authenticated_user="u2", access_control_objects=["aco", "nobody"])

        q.get(authenticated_user="u1")

        q.alter(authenticated_user="u2", access_control_objects=[])
        with raises_yt_error(code=AuthorizationErrorCode):
            q.get(authenticated_user="u1")

    @authors("mpereskokova")
    def test_get_query(self, query_tracker):
        create_user("u1")
        create_access_control_object("yet_another_nobody", "queries")

        q1 = start_query("mock", "run_forever", authenticated_user="u1", access_control_object="nobody")
        q2 = start_query("mock", "run_forever", authenticated_user="u1", access_control_objects=["nobody", "yet_another_nobody"])

        query = q1.get(authenticated_user="u1")
        assert query["access_control_object"] == "nobody"
        assert query["access_control_objects"] == ["nobody"]

        query = q2.get(authenticated_user="u1")
        assert "access_control_object" not in query
        assert query["access_control_objects"] == ["nobody", "yet_another_nobody"]

    @authors("mpereskokova")
    def test_list_queries(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_access_control_object("yet_another_nobody", "queries")
        create_access_control_object(
            "aco",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u1", "read"),
                    make_ace("allow", "u1", "use"),
                ]
            })

        q1 = start_query("mock", "run_forever", authenticated_user="u1", access_control_objects=["nobody", "yet_another_nobody"])
        q2 = start_query("mock", "run_forever", authenticated_user="u2", access_control_objects=["aco"])

        expect_queries([q1, q2], list_queries(authenticated_user="u1"))
        expect_queries([q2], list_queries(authenticated_user="u2"))


class TestTutorials(QueriesTestBase):
    @authors("kirsiv40")
    def test_tutorials_are_not_listed_with_standart_queries(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_user("u3_superuser")
        add_member("u3_superuser", "superusers")
        create_access_control_object("yet_another_nobody", "queries")
        create_access_control_object(
            "aco",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u1", "read"),
                    make_ace("allow", "u1", "use"),
                ]
            })

        q1 = start_query(
            "mock",
            "some_query",
            draft=True,
            settings={"duration": 1000},
            access_control_objects=["nobody", "yet_another_nobody"],
        )
        q2 = start_query(
            "mock",
            "some_query",
            draft=True,
            settings={"duration": 1000},
            access_control_objects=["aco"],
        )
        q3 = start_query(
            "mock",
            "some_query",
            draft=True,
            settings={"duration": 1000},
            access_control_objects=["nobody", "yet_another_nobody"],
            annotations={"is_tutorial": False}
        )
        q4 = start_query(
            "mock",
            "some_query",
            draft=True,
            settings={"duration": 1000},
            access_control_objects=["aco"],
            annotations={"is_tutorial": "false"}
        )
        q5 = start_query(
            "mock",
            "some_query",
            draft=True,
            settings={"duration": 1000},
            access_control_objects=["nobody", "yet_another_nobody"],
            annotations={"is_tutorial": True}
        )
        q6 = start_query(
            "mock",
            "some_query",
            draft=True,
            settings={"duration": 1000},
            access_control_objects=["aco"],
            annotations={"is_tutorial": True}
        )

        def check_tutorial_queries():
            expect_queries([q2, q4], list_queries(authenticated_user="u1"))
            expect_queries([], list_queries(authenticated_user="u2"))
            expect_queries([q1, q2, q3, q4], list_queries(authenticated_user="u3_superuser"))

            expect_queries([q2, q4], list_queries(authenticated_user="u1", tutorial_filter=False))
            expect_queries([], list_queries(authenticated_user="u2", tutorial_filter=False))
            expect_queries([q1, q2, q3, q4], list_queries(authenticated_user="u3_superuser", tutorial_filter=False))

            expect_queries([q6], list_queries(authenticated_user="u1", tutorial_filter=True))
            expect_queries([], list_queries(authenticated_user="u2", tutorial_filter=True))
            expect_queries([q5, q6], list_queries(authenticated_user="u3_superuser", tutorial_filter=True))

        check_tutorial_queries()

    @authors("kirsiv40")
    def test_only_superusers_can_create_tutorials(self, query_tracker):
        create_user("u1_superuser")
        create_user("u2")
        add_member("u1_superuser", "superusers")

        u1q1 = start_query("mock", "complete_after", settings={"duration": 1000}, authenticated_user="u1_superuser", access_control_objects=["nobody"])
        u1q2 = start_query("mock", "complete_after", settings={"duration": 1000}, authenticated_user="u1_superuser", access_control_objects=["everyone"])
        u1q3 = start_query("mock", "some_query", draft=True, annotations={"is_tutorial": True}, authenticated_user="u1_superuser", access_control_objects=["nobody"])
        u1q4 = start_query("mock", "some_query", draft=True, annotations={"is_tutorial": True}, authenticated_user="u1_superuser", access_control_objects=["everyone"])

        u2q1 = start_query("mock", "complete_after", settings={"duration": 1000}, authenticated_user="u2", access_control_objects=["nobody"])
        u2q2 = start_query("mock", "complete_after", settings={"duration": 1000}, authenticated_user="u2", access_control_objects=["everyone"])
        u2q3 = start_query("mock", "complete_after", settings={"duration": 1000}, annotations={"is_tutorial": False}, authenticated_user="u2", access_control_objects=["nobody"])
        u2q4 = start_query("mock", "complete_after", settings={"duration": 1000}, annotations={"is_tutorial": False}, authenticated_user="u2", access_control_objects=["everyone"])

        with raises_yt_error("Users without Query Tracker admin access cannot create tutorial queries"):
            start_query("mock", "some_query", draft=True, annotations={"is_tutorial": True}, authenticated_user="u2", access_control_objects=["nobody"])
        with raises_yt_error("Users without Query Tracker admin access cannot create tutorial queries"):
            start_query("mock", "some_query", draft=True, annotations={"is_tutorial": True}, authenticated_user="u2", access_control_objects=["everyone"])

        def check_tutorial_queries():
            expect_queries([u1q1, u1q2, u2q1, u2q2, u2q3, u2q4], list_queries(authenticated_user="u1_superuser"))
            expect_queries([u1q2, u2q1, u2q2, u2q3, u2q4], list_queries(authenticated_user="u2"))

            expect_queries([u1q1, u1q2, u2q1, u2q2, u2q3, u2q4], list_queries(authenticated_user="u1_superuser", tutorial_filter=False))
            expect_queries([u1q2, u2q1, u2q2, u2q3, u2q4], list_queries(authenticated_user="u2", tutorial_filter=False))

            expect_queries([u1q3, u1q4], list_queries(authenticated_user="u1_superuser", tutorial_filter=True))
            expect_queries([u1q4], list_queries(authenticated_user="u2", tutorial_filter=True))

        check_tutorial_queries()

        u1q1.track()
        u1q2.track()
        u2q1.track()
        u2q2.track()
        u2q3.track()
        u2q4.track()

        check_tutorial_queries()

    @authors("mpereskokova")
    def test_alter_tutorials(self, query_tracker):
        create_user("u1_superuser")
        create_user("u2")
        add_member("u1_superuser", "superusers")

        with raises_yt_error("Tutorials should be in draft state"):
            start_query("mock", "complete_after", annotations={"is_tutorial": True}, settings={"duration": 1000}, authenticated_user="u1_superuser", access_control_objects=["everyone"])

        from_tutorial_to_ordinary = start_query("mock", "some_query", draft=True, annotations={"is_tutorial": True}, authenticated_user="u1_superuser", access_control_objects=["everyone"])
        from_tutorial_to_tutorial = start_query("mock", "some_query", draft=True, annotations={"is_tutorial": True}, authenticated_user="u1_superuser", access_control_objects=["nobody"])
        from_ordinary_to_tutorial = start_query("mock", "some_query", draft=True, authenticated_user="u1_superuser", access_control_objects=["everyone"])
        ordinary_not_tutorial = start_query("mock", "complete_after", settings={"duration": 1000}, authenticated_user="u1_superuser", access_control_objects=["nobody"])
        ordinary_not_superuser = start_query("mock", "some_query", draft=True, authenticated_user="u2", access_control_objects=["everyone"])

        # check that there are no tutorials in common search
        expect_queries([from_ordinary_to_tutorial, ordinary_not_tutorial, ordinary_not_superuser], list_queries(authenticated_user="u1_superuser"))
        expect_queries([from_ordinary_to_tutorial, ordinary_not_superuser], list_queries(authenticated_user="u2"))
        expect_queries([from_ordinary_to_tutorial, ordinary_not_tutorial, ordinary_not_superuser], list_queries(authenticated_user="u1_superuser", tutorial_filter=False))
        expect_queries([from_ordinary_to_tutorial, ordinary_not_superuser], list_queries(authenticated_user="u2", tutorial_filter=False))
        expect_queries([from_tutorial_to_ordinary, from_tutorial_to_tutorial], list_queries(authenticated_user="u1_superuser", tutorial_filter=True))
        expect_queries([from_tutorial_to_ordinary], list_queries(authenticated_user="u2", tutorial_filter=True))

        from_tutorial_to_ordinary.alter(annotations={"is_tutorial": False}, authenticated_user="u1_superuser")
        from_tutorial_to_tutorial.alter(access_control_objects=["everyone"], authenticated_user="u1_superuser")
        from_ordinary_to_tutorial.alter(annotations={"is_tutorial": True}, authenticated_user="u1_superuser")
        from_ordinary_to_tutorial.get()
        with raises_yt_error("Tutorials should be in draft state"):
            ordinary_not_tutorial.alter(annotations={"is_tutorial": True}, authenticated_user="u1_superuser")
        with raises_yt_error("Users without Query Tracker admin access cannot change tutorial flag"):
            ordinary_not_superuser.alter(annotations={"is_tutorial": True}, authenticated_user="u2")

        # check that there are no tutorials in common search
        expect_queries([from_tutorial_to_ordinary, ordinary_not_tutorial, ordinary_not_superuser], list_queries(authenticated_user="u1_superuser"))
        expect_queries([from_tutorial_to_ordinary, ordinary_not_superuser], list_queries(authenticated_user="u2"))
        expect_queries([from_tutorial_to_ordinary, ordinary_not_tutorial, ordinary_not_superuser], list_queries(authenticated_user="u1_superuser", tutorial_filter=False))
        expect_queries([from_tutorial_to_ordinary, ordinary_not_superuser], list_queries(authenticated_user="u2", tutorial_filter=False))
        expect_queries([from_tutorial_to_tutorial, from_ordinary_to_tutorial], list_queries(authenticated_user="u1_superuser", tutorial_filter=True))
        expect_queries([from_tutorial_to_tutorial, from_ordinary_to_tutorial], list_queries(authenticated_user="u2", tutorial_filter=True))


# Separate list to fit 480 seconds limit for a test class.
class TestAccessControlList(QueriesTestBase):
    NUM_TEST_PARTITIONS = 16

    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }

    ENABLE_MULTIDAEMON = True

    @pytest.mark.parametrize(
        "query_type,filter",
        [
            (["mock", "fail", {}], None),
            (["mock", "complete_after", {"settings": {"duration": 1000}}], None),
            (["mock", "fail_by_exception", {}], None),
            (["mock", "blahblah", {}], None),
            (["mock", "fail_after", {"settings": {"duration": 1000}}], None),
            (["mock", "run_forever", {}], None),
            (["mock", "fail", {}], "fail"),
            (["mock", "run_forever", {}], "run_forever"),
        ])
    @authors("krock21")
    def test_list(self, query_tracker, query_type, filter):
        create_user("u1")
        create_user("u2")
        create_user("u3")
        create_user("u4")
        create_user("u5")
        create_user("u6")
        create_user("superuser_u7")
        add_member("superuser_u7", "superusers")
        create_access_control_object(
            "aco_list_u1",
            "queries",
            attributes={
                "principal_acl": [
                    # Allow u2, deny everyone else.
                    make_ace("allow", "u2", "use"),
                    make_ace("allow", "u3", "read"),
                    make_ace("allow", "u4", "write"),
                    make_ace("allow", "u5", "administer"),
                ]
            })
        create_access_control_object(
            "aco_list_u2",
            "queries",
            attributes={
                "principal_acl": [
                    # Allow u3, deny everyone else.
                    make_ace("allow", "u3", "use"),
                    make_ace("allow", "u4", "use"),
                    make_ace("deny", "u4", "use"),
                    make_ace("deny", "u5", "use"),
                ]
            })
        create_access_control_object(
            "aco_list_u3",
            "queries",
            attributes={
                "principal_acl": [
                    # Allow everyone except u6.
                    make_ace("allow", "u1", "use"),
                    make_ace("allow", "u2", "use"),
                    make_ace("allow", "u4", "use"),
                    make_ace("allow", "u5", "use"),
                ]
            })
        create_access_control_object(
            "aco_list_u4",
            "queries",
            attributes={
                "principal_acl": [
                    # Allow everyone except u5.
                    make_ace("allow", "u1", "use"),
                    make_ace("allow", "u2", "use"),
                    make_ace("allow", "u3", "use"),
                ]
            })
        create_access_control_object(
            "aco_list_u5",
            "queries",
            attributes={
                "principal_acl": [
                    # Deny everyone implicitly.
                ]
            })

        create_access_control_object(
            "aco_list_u6",
            "queries",
            attributes={
                "principal_acl": [
                    # Deny everyone explicitly, even u6 themselves.
                    make_ace("deny", "u1", "use"),
                    make_ace("deny", "u2", "use"),
                    make_ace("deny", "u3", "use"),
                    make_ace("deny", "u4", "use"),
                    make_ace("deny", "u5", "use"),
                    make_ace("deny", "u6", "use"),
                ]
            })

        q_u1 = start_query(query_type[0], query_type[1], **query_type[2], authenticated_user="u1", access_control_object="aco_list_u1")
        q_u2 = start_query(query_type[0], query_type[1], **query_type[2], authenticated_user="u2", access_control_object="aco_list_u2")
        q_u3 = start_query(query_type[0], query_type[1], **query_type[2], authenticated_user="u3", access_control_object="aco_list_u3")
        q_u4 = start_query(query_type[0], query_type[1], **query_type[2], authenticated_user="u4", access_control_object="aco_list_u4")
        q_u5 = start_query(query_type[0], query_type[1], **query_type[2], authenticated_user="u5", access_control_object="aco_list_u5")
        q_u6 = start_query(query_type[0], query_type[1], **query_type[2], authenticated_user="u6", access_control_object="aco_list_u6")

        if "settings" in query_type[2] and "duration" in query_type[2]["settings"]:
            q_u1.track(raise_on_unsuccess=False)
            q_u2.track(raise_on_unsuccess=False)
            q_u3.track(raise_on_unsuccess=False)
            q_u4.track(raise_on_unsuccess=False)
            q_u5.track(raise_on_unsuccess=False)
            q_u6.track(raise_on_unsuccess=False)

        # Root user sees everything.
        expect_queries([q_u1, q_u2, q_u3, q_u4, q_u5, q_u6], list_queries(cursor_direction="future"))
        # Superuser sees everything.
        expect_queries([q_u1, q_u2, q_u3, q_u4, q_u5, q_u6], list_queries(cursor_direction="future", authenticated_user="superuser_u7"))
        expect_queries([q_u1, q_u3, q_u4], list_queries(cursor_direction="future", authenticated_user="u1"))
        expect_queries([q_u1, q_u2, q_u3, q_u4], list_queries(cursor_direction="future", authenticated_user="u2"))
        expect_queries([q_u2, q_u3, q_u4], list_queries(cursor_direction="future", authenticated_user="u3"))
        expect_queries([q_u3, q_u4], list_queries(cursor_direction="future", authenticated_user="u4"))
        expect_queries([q_u3, q_u5], list_queries(cursor_direction="future", authenticated_user="u5"))
        expect_queries([q_u6], list_queries(cursor_direction="future", authenticated_user="u6"))

        # Root user sees everything.
        expect_queries([q_u1, q_u2, q_u3, q_u4, q_u5, q_u6], list_queries(filter=filter, cursor_direction="future", use_full_text_search=True))
        # Superuser sees everything.
        expect_queries([q_u1, q_u2, q_u3, q_u4, q_u5, q_u6], list_queries(filter=filter, cursor_direction="future", authenticated_user="superuser_u7", use_full_text_search=True))
        expect_queries([q_u1, q_u3, q_u4], list_queries(filter=filter, cursor_direction="future", authenticated_user="u1", use_full_text_search=True))
        expect_queries([q_u1, q_u2, q_u3, q_u4], list_queries(filter=filter, cursor_direction="future", authenticated_user="u2", use_full_text_search=True))
        expect_queries([q_u2, q_u3, q_u4], list_queries(filter=filter, cursor_direction="future", authenticated_user="u3", use_full_text_search=True))
        expect_queries([q_u3, q_u4], list_queries(filter=filter, cursor_direction="future", authenticated_user="u4", use_full_text_search=True))
        expect_queries([q_u3, q_u5], list_queries(filter=filter, cursor_direction="future", authenticated_user="u5", use_full_text_search=True))
        expect_queries([q_u6], list_queries(filter=filter, cursor_direction="future", authenticated_user="u6", use_full_text_search=True))

    @authors("krock21")
    def test_list_by_aco(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_user("u3")
        create_access_control_object(
            "aco_list_by_aco1",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "users", "use"),
                ]
            })
        create_access_control_object(
            "aco_list_by_aco2",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "users", "use"),
                ]
            })
        create_access_control_object(
            "aco_list_by_aco3",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "users", "use"),
                ]
            })
        q_u1 = start_query("mock", "run_forever", authenticated_user="u1", access_control_object="aco_list_by_aco1")
        q_u2 = start_query("mock", "run_forever", authenticated_user="u2", access_control_object="aco_list_by_aco2")
        q_u3 = start_query("mock", "run_forever", authenticated_user="u3", access_control_object="aco_list_by_aco3")

        def check_filter_by_aco(query, num):
            expect_queries([], list_queries(filter="aco:", use_full_text_search=True))
            expect_queries([], list_queries(filter="\"aco:\"", use_full_text_search=True))
            expect_queries([], list_queries(filter=f"aco_list_by_aco{num}", use_full_text_search=True))
            expect_queries([query], list_queries(filter=f"\"aco:aco_list_by_aco{num}\"", use_full_text_search=True))
            expect_queries([query], list_queries(filter=f"'aco:aco_list_by_aco{num}'", use_full_text_search=True))

        check_filter_by_aco(q_u1, 1)
        check_filter_by_aco(q_u2, 2)
        check_filter_by_aco(q_u3, 3)

    @authors("mpereskokova")
    def test_list_sql_injection(self, query_tracker):
        create_user("u1")
        create_user("u2")
        q0 = start_query("mock", "fail", authenticated_user="u1")
        q1 = start_query("mock", "fail", authenticated_user="u2")

        expect_queries([q0], list_queries(cursor_direction="future", attributes=["id"], user="u1"))
        expect_queries([q1], list_queries(cursor_direction="future", attributes=["id"], user="u2"))
        expect_queries([], list_queries(cursor_direction="future", attributes=["id"], user="u1\") OR ([user]=\"u2"))


class TestSearch(QueriesTestBase):
    @authors("kirsiv40")
    @pytest.mark.timeout(900)
    def test_list_search_filters(self, query_tracker):
        create_user("u1")
        create_user("u2")
        create_user("superuser_u3")
        add_member("superuser_u3", "superusers")

        create_access_control_object(
            "some-aco'$%^'",
            "queries",
            attributes={
                "principal_acl": [
                    make_ace("allow", "u2", "use"),
                ]
            })
        q0 = start_query("mock", "select * from `//some/query/with/tables/first`", authenticated_user="u1")
        q1 = start_query("mock", "select * from [//some/other/query/with/tables]", authenticated_user="u2", access_control_object="everyone")
        q2 = start_query("mock", "select * from [//some/OTHER/query/with/tables]", authenticated_user="u2", access_control_objects=["nobody", "some-aco'$%^'"])
        q3 = start_query("mock", "select * from //some--broken--query/with/comments and select prefix 'sel'", authenticated_user="superuser_u3")

        def collect_batch(attribute):
            queries = list_queries(cursor_direction="future", attributes=["id", attribute])
            result = []
            for q, expected_q in zip(queries["queries"], (q0, q1, q2, q3)):
                assert q["id"] == expected_q.id
                result.append(q[attribute])
            return result

        q_times = collect_batch("start_time")

        exclude_by_visibility_map = {
            None: {},
            "u1": {q2, q3},
            "u2": {q0, q3},
            "superuser_u3": {},
        }

        exclude_by_user_filter_map = {
            None: {},
            "u1": {q1, q2, q3},
            "u2": {q0, q3},
            "superuser_u3": {q0, q1, q2},
        }

        exclude_by_engine_filter_map = {
            None: {},
            "mock": {},
            "yql": {q0, q1, q2, q3},
        }

        exclude_by_cursor_time_map = {
            None: {},
            q_times[1]: {q0, q1},
        }

        def expect_with_filters(queries_list, authenticated_user=None, user=None, engine=None, cursor_time=None, **kwargs):
            kwargs["authenticated_user"] = authenticated_user
            kwargs["user"] = user
            kwargs["engine"] = engine
            kwargs["cursor_time"] = cursor_time
            expect_queries([query for query in queries_list if
                            query not in exclude_by_user_filter_map[user] and
                            query not in exclude_by_visibility_map[authenticated_user] and
                            query not in exclude_by_engine_filter_map[engine] and
                            query not in exclude_by_cursor_time_map[cursor_time]], list_queries(**kwargs))

        params_map = {"use_full_text_search": True}
        for authenticated_user in exclude_by_visibility_map:
            params_map["authenticated_user"] = authenticated_user
            for user in exclude_by_user_filter_map:
                params_map["user"] = user
                for engine in exclude_by_engine_filter_map:
                    params_map["engine"] = engine
                    for cursor_time in exclude_by_cursor_time_map:
                        params_map["cursor_time"] = cursor_time
                        print_debug(f"AuthenticatedUser: {authenticated_user}, UserFilter: {user}, Engine: {engine}")
                        expect_with_filters([q0, q1, q2, q3], cursor_direction="future", attributes=["id"], filter="some some some", **params_map)
                        expect_with_filters([q1, q2], cursor_direction="future", attributes=["id"], filter="other", **params_map)
                        expect_with_filters([], cursor_direction="future", attributes=["id"], filter="select", **params_map)

                        expect_with_filters([q0, q1, q2, q3], cursor_direction="future", attributes=["id"], filter="so", search_by_token_prefix=True, **params_map)
                        expect_with_filters([q1, q2], cursor_direction="future", attributes=["id"], filter="oth", search_by_token_prefix=True, **params_map)
                        expect_with_filters([q3], cursor_direction="future", attributes=["id"], filter="se", search_by_token_prefix=True, **params_map)

                        expect_with_filters([q0, q1, q2, q3], cursor_direction="future", attributes=["id"], filter="other first broken", **params_map)
                        expect_with_filters([q0, q1, q2, q3], cursor_direction="future", attributes=["id"], filter="ot fir broke", search_by_token_prefix=True, **params_map)

                        expect_with_filters([q1, q2], cursor_direction="future", attributes=["id"], filter="'aco:'", search_by_token_prefix=True, **params_map)
                        expect_with_filters([q2], cursor_direction="future", attributes=["id"], filter="`aco:some-aco'$%^'`", search_by_token_prefix=True, **params_map)
                        expect_with_filters([], cursor_direction="future", attributes=["id"], filter="'aco:random-aco'", search_by_token_prefix=True, **params_map)
                        expect_with_filters([q1, q2], cursor_direction="future", attributes=["id"], filter="\"aco:some-aco'$%^'\" 'aco:everyone'", search_by_token_prefix=True, **params_map)


class TestTTL(QueriesTestBase):
    QUERY_TRACKER_DYNAMIC_CONFIG = {
        "not_indexed_queries_ttl": 1000,
        "proxy_config": {"queries_by_mutation_id_ttl": 1000},
    }

    @authors("mpereskokova")
    def test_ttl(self, query_tracker):
        set("//sys/query_tracker/finished_queries/@min_data_ttl", 1000)
        set("//sys/query_tracker/finished_query_results/@min_data_ttl", 1000)

        q0 = start_query("mock", "complete_after", settings={"duration": 1000, 'is_indexed': False})
        q1 = start_query("mock", "complete_after", settings={"duration": 1000, 'is_indexed': True})

        q0.track()
        q1.track()

        expect_queries([q1], list_queries())
        q0.get()
        q1.get()

        time.sleep(3)  # > row TTL (1 second)
        sync_compact_table("//sys/query_tracker/finished_queries")
        sync_compact_table("//sys/query_tracker/finished_query_results")

        expect_queries([q1], list_queries())
        q1.get()
        with raises_yt_error("Query .* is not found"):
            q0.get()

    @authors("tinarsky")
    def test_queries_by_mutation_id_ttl(self, query_tracker):
        set("//sys/query_tracker/queries_by_user_and_mutation_id/@min_data_ttl", 1000)

        mutation_id = generate_uuid()
        q = start_query("mock", "run_forever", mutation_id=mutation_id)
        assert start_query("mock", "run_forever", mutation_id=mutation_id, retry=True).id == q.id

        time.sleep(3)  # > row TTL (1 second)
        sync_compact_table("//sys/query_tracker/queries_by_user_and_mutation_id")

        assert start_query("mock", "run_forever", mutation_id=mutation_id, retry=True).id != q.id


##################################################################


@authors("apollo1321")
class TestQueriesMockRpcProxy(TestQueriesMock):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True


@authors("mpereskokova")
class TestQueryTrackerBanRpcProxy(TestQueryTrackerBan):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True


@authors("lucius")
class TestQueryTrackerResultsRpcProxy(TestQueryTrackerResults):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True


@authors("apollo1321")
class TestAccessControlRpcProxy(TestAccessControl):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True


@authors("mpereskokova")
class TestShareRpcProxy(TestShare):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True


@authors("mpereskokova")
class TestSecretsRpcProxy(TestSecrets):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True


@authors("apollo1321")
class TestAccessControlListRpcProxy(TestAccessControlList):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True


@authors("mpereskokova")
class TestMultipleAccessControlRpcProxy(TestMultipleAccessControl):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True


@authors("mpereskokova")
class TestTutorialsRpcProxy(TestTutorials):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True


@authors("mpereskokova")
class TestGetQueryTrackerInfoRpcProxy(TestGetQueryTrackerInfo):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True
    SUPPORTED_FEATURES = {
        'access_control': True,
        'multiple_aco': True,
        'new_search': True,
        'not_indexing': True,
        'declare_params': True,
        'tutorials': True,
        'progress_v2': True,
        'progress_v2_on_proxies': True,
        'issues': True,
    }


@authors("kirsiv40")
class TestSearchRpcProxy(TestSearch):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1
    ENABLE_MULTIDAEMON = True


class TestQueriesHttpProxy(QueriesTestBase):
    ENABLE_HTTP_PROXY = True
    NUM_HTTP_PROXIES = 1

    def _get_proxy_address(self):
        return "http://" + self.Env.get_proxy_address()

    def _get_query_declared_parameters_info_via_http(self, params):
        headers = {
            "X-YT-Parameters": yson.dumps(params),
            "X-YT-Header-Format": "<format=text>yson",
            "X-YT-Output-Format": "<format=text>yson",
            "X-YT-User-Name": "root",
        }
        return requests.post(
            "{}/api/v4/get_query_declared_parameters_info".format(self._get_proxy_address()),
            headers=headers)

    def _raise_for_yt_error(self, rsp):
        if "X-YT-Error" in rsp.headers:
            raise YtResponseError(json.loads(rsp.headers["X-YT-Error"]))
        rsp.raise_for_status()

    @authors("mpereskokova")
    @pytest.mark.parametrize("settings", [None, {}, {"duration": 0}, {"cluster": "other", "duration": 0}])
    def test_start_query_default_cluster_via_http_proxy(self, query_tracker, settings):
        client = self.Env.create_client()
        params = {"engine": "mock", "query": "complete_after"}
        if settings is not None:
            params["settings"] = settings
        response = make_formatted_request("start_query", params, format=None, client=client)
        q = Query(response["query_id"])
        q.track()

        expected_settings = {"cluster": "primary", **(settings or {})}
        assert q.get()["settings"] == expected_settings

    # YTADMINREQ-60283: Core dump on uninitialized "engine" in driver.
    @authors("achains")
    def test_get_query_declared_parameters_info_without_engine(self, query_tracker):
        rsp = self._get_query_declared_parameters_info_via_http({
            "query": "some query",
            "stage": "production",
        })
        with raises_yt_error():
            self._raise_for_yt_error(rsp)

        assert requests.get(self._get_proxy_address() + "/ping").ok

    @authors("achains")
    def test_get_query_declared_parameters_info(self, query_tracker):
        rsp = self._get_query_declared_parameters_info_via_http({
            "query": "some query",
            "engine": "mock",
            "stage": "production",
        })
        self._raise_for_yt_error(rsp)
        result = yson.loads(rsp.content)
        assert "parameters" in result
