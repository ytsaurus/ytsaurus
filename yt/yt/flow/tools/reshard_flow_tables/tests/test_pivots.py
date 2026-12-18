import argparse
import json
import math
import sys

import pytest

from yt.wrapper import yson

from yt.yt.flow.tools.reshard_flow_tables.lib import (
    ReshardRequest,
    computation_tablet_counts,
    get_args,
    key_sort_value,
    plan_key_visitor_states_table,
    plan_leases_table,
    plan_partition_table,
    plan_pipeline_tables,
    plan_timer_page_meta_table,
    plan_timer_pages_table,
    read_flow_view_partitions_file,
    read_static_spec_file,
)


def sort_keys(keys):
    return sorted(keys, key=key_sort_value)


def test_uniform_keys_sort_by_value():
    keys = [["stream", "b", 2], ["stream", "a", 10], ["stream", "a", 2]]
    assert sort_keys(keys) == [["stream", "a", 2], ["stream", "a", 10], ["stream", "b", 2]]


def test_mixed_shapes_sort_lexicographically():
    # A queue source mid-release: the old layout is [stream, index], the new one is
    # [stream, identity, index]. Plain sorted() raises TypeError on the int-vs-str
    # collision; the YT order puts ints before strings.
    old_keys = [["stream", i] for i in range(2)]
    new_keys = [["stream", "0f3269c66a45507fbd6ada2f1385b17c", i] for i in range(2)]
    assert sort_keys(new_keys + old_keys) == old_keys + new_keys


def test_prefix_sorts_first():
    assert sort_keys([["stream", "a", 0], ["stream", "a"]]) == [["stream", "a"], ["stream", "a", 0]]


def test_binary_source_keys_sort_as_bytes():
    # A source key that is not valid UTF-8 arrives from the flow view as a YsonStringProxy, which is
    # neither str nor bytes.
    binary = yson.make_byte_key(b"\xff\xfe")
    assert sort_keys([["stream", binary], ["stream", "a"], ["stream", 1]]) == [
        ["stream", 1],
        ["stream", "a"],
        ["stream", binary],
    ]


def test_type_order_matches_yt():
    # EValueType order: Int64 < Uint64 < Double < Boolean < String.
    columns = ["string", True, 1.5, yson.YsonUint64(7), -3]
    keys = [[column] for column in columns]
    assert sort_keys(keys) == [[-3], [yson.YsonUint64(7)], [1.5], [True], ["string"]]


def test_nan_sort_order_matches_yt():
    keys = [[float("nan"), 2], [float("inf")], [float("nan"), 1], [-float("inf")], [0.0]]
    ordered = sort_keys(keys)
    assert ordered[:3] == [[-float("inf")], [0.0], [float("inf")]]
    assert all(math.isnan(key[0]) for key in ordered[3:])
    assert [key[1] for key in ordered[3:]] == [1, 2]
    assert key_sort_value([float("nan"), 1]) == key_sort_value([float("nan"), 1])
    assert key_sort_value([-0.0]) == key_sort_value([0.0])
    assert key_sort_value([float("inf")]) < key_sort_value([float("nan")])
    assert key_sort_value([float("nan")]) < key_sort_value([False])


class FakeClient:
    def __init__(self, rows=None, error=None):
        self.rows = rows
        self.error = error
        self.queries = []

    def select_rows(self, query):
        self.queries.append(query)
        if self.error is not None:
            raise self.error
        return self.rows


FULL_WIDTH = ("//pipeline/leases", {"tablet_count": 6, "uniform": True})


def test_empty_leases_table_is_planned_to_a_single_tablet():
    client = FakeClient([])

    assert plan_leases_table(client, ["a", "b"], "//pipeline", 3) == (
        "//pipeline/leases",
        {"tablet_count": 1, "uniform": True},
    )
    assert client.queries == ["* FROM [//pipeline/leases] LIMIT 1"]


def test_empty_leases_table_honors_minimum_with_equal_computation_widths():
    client = FakeClient([])

    assert plan_leases_table(
        client,
        ["a", "b"],
        "//pipeline",
        3,
        min_tablet_count=30,
    ) == (
        "//pipeline/leases",
        {"tablet_count": 30, "uniform": True},
    )


def test_populated_leases_table_is_planned_to_the_full_width():
    client = FakeClient([{"key": "", "subkey": "expiration"}])

    assert plan_leases_table(client, ["a", "b"], "//pipeline", 3) == FULL_WIDTH


def test_forced_leases_table_is_planned_to_the_full_width_even_when_empty():
    client = FakeClient([])

    assert plan_leases_table(client, ["a", "b"], "//pipeline", 3, infer_unused=False) == FULL_WIDTH
    assert client.queries == []


def test_unreadable_leases_table_is_planned_to_the_full_width():
    client = FakeClient(error=RuntimeError("no in-sync replicas"))

    assert plan_leases_table(client, ["a", "b"], "//pipeline", 3) == FULL_WIDTH


# A pipeline whose spec carries no computations: the width of a partition table is a multiple of
# their number, so planning one at all yields zero tablets, and the reshard fails on it later with
# "Tablet count must be positive".
def test_partition_table_of_a_pipeline_without_computations_is_skipped():
    assert plan_partition_table([], "//pipeline/partition_states", 20) is None


def test_leases_table_of_a_pipeline_without_computations_is_skipped():
    client = FakeClient([{"key": "", "subkey": "expiration"}])

    assert plan_leases_table(client, [], "//pipeline", 20) is None
    assert client.queries == []


def test_empty_leases_table_of_a_pipeline_without_computations_is_skipped_with_a_minimum():
    client = FakeClient([])

    assert plan_leases_table(client, [], "//pipeline", 20, min_tablet_count=30) is None
    assert client.queries == []


def test_key_visitor_states_pivots_are_keyed_by_computation_and_stream():
    request = plan_key_visitor_states_table([("comp_b", "s1"), ("comp_a", "s2"), ("comp_a", "s1")], "//pipeline", 2)

    assert request.table == "//pipeline/key_visitor_states"
    assert request.computation_ids == ("comp_a", "comp_b")
    half = yson.YsonList([yson.YsonUint64(2**63)])
    assert request.parameters["pivot_keys"] == [
        [],
        ["comp_a", "s1", half],
        ["comp_a", "s2"],
        ["comp_a", "s2", half],
        ["comp_b"],
        ["comp_b", "s1", half],
    ]


def test_key_visitor_states_hash_pivots_are_uint64():
    request = plan_key_visitor_states_table([("comp", "visit")], "//pipeline", 4)

    hashes = [key[2][0] for key in request.parameters["pivot_keys"][1:]]
    assert hashes == [2**62, 2**63, 3 * 2**62]
    assert all(isinstance(value, yson.YsonUint64) for value in hashes)


def test_key_visitor_states_table_of_a_pipeline_without_such_streams_is_skipped():
    assert plan_key_visitor_states_table([], "//pipeline", 20) is None


class FakeSpecClient:
    def __init__(self, computations, minimums=None, partitions=None, missing_tables=()):
        self.computations = computations
        self.minimums = minimums or {}
        self.attribute_reads = []
        self.partitions = partitions or {}
        self.missing_tables = missing_tables

    def exists(self, path):
        return path not in self.missing_tables

    def get(self, path, attributes=None):
        assert attributes == ["type", "tablet_balancer_config"]
        self.attribute_reads.append(path)
        return {"type": "table", "tablet_balancer_config": {"min_tablet_count": self.minimums.get(path, 0)}}

    def get_pipeline_spec(self, path):
        return {"spec": {"computations": self.computations}}

    def get_flow_view(self, path, view, cache=False):
        assert view == "/state/execution_spec/layout/partitions"
        assert cache
        return self.partitions

    def select_rows(self, query):
        return []


@pytest.mark.parametrize(
    "flags, rows, minimum, target, probe",
    [
        ([], [], 0, 1, True),
        ([], [{}], 0, 6, True),
        ([], None, 0, 6, True),
        ([], [], 5, 6, True),
        (["--reshard-leases"], [], 0, 6, False),
        (["--reshard-leases"], None, 7, 8, False),
        (["--table", "leases"], [], 0, 6, False),
        (["--no-reshard-leases"], [{}], 0, None, False),
        (["--no-reshard-leases"], None, 0, None, False),
        (["--table", "leases", "--no-reshard-leases"], [{}], 0, None, False),
        (["--table", "partition_states", "--reshard-leases"], [{}], 0, None, False),
    ],
)
def test_cli_leases_policy(monkeypatch, flags, rows, minimum, target, probe):
    monkeypatch.setattr(
        sys, "argv", ["reshard_flow_tables", "--pipeline-path", "//pipeline", "--tablet-count", "3", *flags]
    )
    client = FakeSpecClient({"a": {}, "b": {}}, minimums={"//pipeline/leases/@": minimum})
    queries = []

    def select_rows(query):
        queries.append(query)
        if rows is None:
            raise RuntimeError("no in-sync replicas")
        return rows

    monkeypatch.setattr(client, "select_rows", select_rows)
    args = get_args()
    plans = plan_pipeline_tables(client, args)
    leases = [plan for plan in plans if isinstance(plan, tuple) and plan[0] == "//pipeline/leases"]
    assert leases == ([] if target is None else [("//pipeline/leases", {"tablet_count": target, "uniform": True})])
    assert queries == (["* FROM [//pipeline/leases] LIMIT 1"] if probe else [])
    assert ("//pipeline/leases/@" in client.attribute_reads) == (target is not None)
    if args.table != "leases":
        assert any(isinstance(plan, tuple) and plan[0] == "//pipeline/partition_states" for plan in plans)


def make_key_visitor_computation(first_column_type):
    return {
        "input_stream_ids": [],
        "output_stream_ids": [],
        "timer_streams": {},
        "source_streams": {},
        "key_visitor_streams": {"visit": {}},
        "group_by_schema": [{"name": "hash", "type": first_column_type}],
    }


@pytest.fixture
def empty_flow_view_file(tmp_path):
    path = tmp_path / "view.yson"
    path.write_bytes(b"{state={execution_spec={layout={partitions={}}}}}")
    return path


@pytest.mark.parametrize("wrapped", [False, True])
@pytest.mark.parametrize("suffix", ["yson", "json"])
def test_empty_layout_plan_uses_files_without_contacting_controller(tmp_path, empty_flow_view_file, wrapped, suffix):
    schema = yson.YsonList(
        [{"name": "hash", "type_v3": {"type_name": "tagged", "tag": "hash", "item": {"type_name": "uint64"}}}]
    )
    schema.attributes = {"strict": True}
    spec = {
        "computations": {
            "reader": {"computation_class_name": "Reader", "source_streams": {"queue": {}}},
            "writer": {
                "computation_class_name": "Writer",
                "input_stream_ids": ["data"],
                "group_by_schema": schema,
            },
        }
    }
    document = {"spec": spec, "dynamic_spec": {}} if wrapped else spec
    path = tmp_path / f"pipeline.{suffix}"
    path.write_bytes(yson.dumps(document) if suffix == "yson" else json.dumps(yson.yson_to_json(document)).encode())
    client = FakeSpecClient({})

    def unexpected_controller_call(*args, **kwargs):
        pytest.fail("Unexpected controller call")

    client.get_pipeline_spec = client.get_flow_view = unexpected_controller_call
    args = argparse.Namespace(
        spec_file=path,
        flow_view_file=empty_flow_view_file,
        pipeline_path="//pipeline",
        tablet_count=2,
        table="states",
    )

    (states,) = plan_pipeline_tables(client, args)
    assert states.parameters["pivot_keys"] == [[], ["writer"], ["writer", [yson.YsonUint64(2**63)]]]
    args.table = "compact_output_messages"
    (output,) = plan_pipeline_tables(client, args)
    assert output.parameters["pivot_keys"] == [[]]
    client.minimums["//pipeline/compact_output_messages/@"] = 3
    args.table = None
    plans = plan_pipeline_tables(client, args)
    assert states in plans
    assert all(getattr(plan, "table", None) != output.table for plan in plans)


def test_dynamic_spec_file_is_rejected_before_planning(tmp_path):
    path = tmp_path / "dynamic.yson"
    path.write_bytes(b"{computations={reader={parameters={}}}}")
    with pytest.raises(ValueError, match="computation_class_name"):
        read_static_spec_file(path)


def test_spec_file_reshards_timer_tables_for_graph_node_timers(tmp_path, empty_flow_view_file):
    path = tmp_path / "static.yson"
    graph = {"nodes": {"node": {"timer_streams": {"timer": {}}}}}
    computation = {"computation_class_name": "Graph", "process_function_graph": graph}
    path.write_bytes(yson.dumps({"computations": {"graph": computation}}))
    args = argparse.Namespace(
        spec_file=path, flow_view_file=empty_flow_view_file, pipeline_path="//pipeline", tablet_count=2, table=None
    )
    plans = plan_pipeline_tables(FakeSpecClient({}), args)
    tables = {plan[0] if isinstance(plan, tuple) else plan.table for plan in plans}
    assert {"//pipeline/timers", "//pipeline/timer_pages", "//pipeline/timer_page_meta"} <= tables


@pytest.mark.parametrize("local_files", [False, True])
@pytest.mark.parametrize(
    "source_keys",
    [
        [["queue", 0], ["queue", 1]],
        [[yson.YsonUint64(0)], [yson.YsonUint64(1)]],
        [[yson.make_byte_key(b"\x80")], [yson.make_byte_key(b"\xff")]],
    ],
)
def test_plan_uses_actual_source_keys(tmp_path, monkeypatch, source_keys, local_files):
    computations = {"reader": {"computation_class_name": "Reader", "source_streams": {"queue": {}}}}
    partitions = {
        "first": {"computation_id": "reader", "source_key": source_keys[0]},
        "second": {"computation_id": "reader", "source_key": source_keys[1]},
    }
    client = FakeSpecClient(computations, partitions=partitions)
    args = argparse.Namespace(pipeline_path="//pipeline", tablet_count=2, table="compact_output_messages")

    def unexpected_controller_call(*args, **kwargs):
        pytest.fail("Unexpected controller call")

    for argument, method, document in [
        ("spec_file", "get_pipeline_spec", {"computations": computations}),
        (
            "flow_view_file",
            "get_flow_view",
            {"state": {"execution_spec": {"layout": {"partitions": partitions}}}},
        ),
    ]:
        if local_files:
            path = tmp_path / f"{argument}.yson"
            path.write_bytes(yson.dumps(document))
            setattr(args, argument, path)
            monkeypatch.setattr(client, method, unexpected_controller_call)

    (request,) = plan_pipeline_tables(client, args)
    expected = [[], ["reader", source_keys[1]]]
    assert yson.dumps(request.parameters["pivot_keys"]) == yson.dumps(expected)


@pytest.fixture(params=[False, True], ids=["live", "files"])
def plan_from_view(request, tmp_path, monkeypatch):
    def plan(computations, partitions, table="states", minimum=0, tablet_count=2):
        client = FakeSpecClient(computations, minimums={f"//pipeline/{table}/@": minimum}, partitions=partitions)
        args = argparse.Namespace(pipeline_path="//pipeline", tablet_count=tablet_count, table=table)
        if request.param:
            args.spec_file = tmp_path / "spec.yson"
            args.flow_view_file = tmp_path / "view.yson"
            args.spec_file.write_bytes(yson.dumps({"computations": computations}))
            args.flow_view_file.write_bytes(
                yson.dumps({"state": {"execution_spec": {"layout": {"partitions": partitions}}}})
            )

            def unexpected_controller_call(*args, **kwargs):
                pytest.fail("Unexpected controller call")

            monkeypatch.setattr(client, "get_pipeline_spec", unexpected_controller_call)
            monkeypatch.setattr(client, "get_flow_view", unexpected_controller_call)
        return plan_pipeline_tables(client, args)

    return plan


@pytest.mark.parametrize("table", ["states", "compact_output_messages"])
@pytest.mark.parametrize(
    "key_counts, minimum, expected_counts",
    [([0, 3], 4, [1, 3]), ([1, 9], 8, [1, 7]), ([0, 4, 4], 9, [1, 4, 4])],
)
def test_source_minimum_uses_spare_keys(plan_from_view, table, key_counts, minimum, expected_counts):
    computations = {
        str(i): {"computation_class_name": "Reader", "source_streams": {"queue": {}}} for i in range(len(key_counts))
    }
    partitions = {
        f"{i}-{key}": {"computation_id": str(i), "source_key": ["queue", key]}
        for i, count in enumerate(key_counts)
        for key in range(count)
    }

    (request,) = plan_from_view(computations, partitions, table, minimum)

    pivots = request.parameters["pivot_keys"]
    assert len(pivots) == minimum
    assert computation_tablet_counts(pivots, computations) == dict(zip(computations, expected_counts))
    for pivot in pivots:
        if len(pivot) > 1:
            assert pivot[1] in [["queue", key] for key in range(key_counts[int(pivot[0])])]


@pytest.mark.parametrize("table", ["states", "compact_output_messages"])
def test_duplicate_source_partitions_do_not_inflate_capacity(plan_from_view, table):
    computations = {name: {"computation_class_name": "Reader", "source_streams": {"queue": {}}} for name in ["a", "b"]}
    partitions = {
        str(i): {"computation_id": "a", "source_key": ["queue", key]} for i, key in enumerate([2, 0, 1, 1, 2, 0])
    }

    (request,) = plan_from_view(computations, partitions, table, minimum=4)
    assert request.parameters["pivot_keys"] == [[], ["a", ["queue", 1]], ["a", ["queue", 2]], ["b"]]
    with pytest.raises(ValueError, match="without splitting rows of a source key"):
        plan_from_view(computations, partitions, table, minimum=5)


def test_distinct_source_key_types_preserve_capacity(plan_from_view):
    computations = {"a": {"computation_class_name": "Reader", "source_streams": {"queue": {}}}}
    partitions = {
        str(i): {"computation_id": "a", "source_key": [key]}
        for i, key in enumerate([True, yson.YsonUint64(1), 1, True, yson.YsonUint64(1), 1])
    }

    (request,) = plan_from_view(computations, partitions, minimum=3)
    expected = [[], ["a", [yson.YsonUint64(1)]], ["a", [True]]]
    assert yson.dumps(request.parameters["pivot_keys"]) == yson.dumps(expected)


@pytest.mark.parametrize("table", ["states", "compact_output_messages"])
def test_nan_source_keys_are_sorted_and_deduplicated(plan_from_view, table):
    computations = {name: {"computation_class_name": "Reader", "source_streams": {"queue": {}}} for name in ["a", "b"]}
    partitions = {
        str(i): {"computation_id": "a", "source_key": ["queue", key]}
        for i, key in enumerate([2.0, float("nan"), 1.0, float("nan")])
    }

    (request,) = plan_from_view(computations, partitions, table, minimum=4)
    pivots = request.parameters["pivot_keys"]
    assert len(pivots) == 4
    assert pivots[:2] == [[], ["a", ["queue", 2.0]]]
    assert pivots[2][0] == "a"
    assert pivots[2][1][0] == "queue"
    assert math.isnan(pivots[2][1][1])
    assert pivots[3] == ["b"]
    with pytest.raises(ValueError, match="without splitting rows of a source key"):
        plan_from_view(computations, partitions, table, minimum=5)


@pytest.mark.parametrize("key_type", ["uint64", "string"])
def test_old_source_keys_do_not_override_current_computation_role(plan_from_view, key_type):
    computations = {
        "a": {
            "computation_class_name": "Writer",
            "input_stream_ids": ["data"],
            "group_by_schema": [{"name": "key", "type": key_type}],
        }
    }
    partitions = {
        "old-0": {"computation_id": "a", "source_key": ["queue", 0]},
        "old-1": {"computation_id": "a", "source_key": ["queue", 1]},
        "removed": {"computation_id": "removed", "source_key": ["queue", 2]},
    }

    if key_type == "string":
        with pytest.raises(ValueError, match="uint64"):
            plan_from_view(computations, partitions)
    else:
        (request,) = plan_from_view(computations, partitions)
        expected = [[], ["a", [yson.YsonUint64(2**63)]]]
        assert yson.dumps(request.parameters["pivot_keys"]) == yson.dumps(expected)


def test_json_flow_view_is_rejected_before_planning(tmp_path):
    with pytest.raises(ValueError, match="Save the Flow View as YSON"):
        read_flow_view_partitions_file(tmp_path / "view.json")


@pytest.mark.parametrize("table", ["states", "compact_output_messages"])
def test_live_source_without_keys_is_not_split_by_hash(table):
    client = FakeSpecClient({"reader": {"source_streams": {"queue": {}}}})
    args = argparse.Namespace(pipeline_path="//pipeline", tablet_count=2, table=table)

    (request,) = plan_pipeline_tables(client, args)
    assert request.parameters["pivot_keys"] == [[]]
    client.minimums[f"//pipeline/{table}/@"] = 2
    assert plan_pipeline_tables(client, args) == []


@pytest.mark.parametrize("partitions", [None, [], "invalid"])
def test_flow_view_file_rejects_invalid_partitions(tmp_path, partitions):
    path = tmp_path / "view.yson"
    path.write_bytes(yson.dumps({"state": {"execution_spec": {"layout": {"partitions": partitions}}}}))
    with pytest.raises(ValueError, match="partitions map"):
        read_flow_view_partitions_file(path)


@pytest.mark.parametrize("document", [{}, {"state": {}}, {"state": {"execution_spec": None}}])
def test_flow_view_file_requires_full_view(tmp_path, document):
    path = tmp_path / "view.yson"
    path.write_bytes(yson.dumps(document))
    with pytest.raises(ValueError, match="/state/execution_spec/layout/partitions"):
        read_flow_view_partitions_file(path)


@pytest.mark.parametrize(
    "table",
    [
        "partition_states",
        "partition_transactions",
        "leases",
        "timer_pages",
        "timer_page_meta",
        "compact_partition_output_messages",
    ],
)
def test_string_group_key_does_not_block_unrelated_tables(tmp_path, empty_flow_view_file, table):
    computation = {
        "computation_class_name": "Writer",
        "input_stream_ids": ["data"],
        "output_stream_ids": ["output"],
        "timer_streams": {"timer": {}},
        "group_by_schema": [{"name": "key", "type": "string"}],
    }
    path = tmp_path / "spec.yson"
    path.write_bytes(yson.dumps({"computations": {"writer": computation}}))
    args = argparse.Namespace(
        spec_file=path, flow_view_file=empty_flow_view_file, pipeline_path="//pipeline", tablet_count=2, table=table
    )
    assert len(plan_pipeline_tables(FakeSpecClient({}), args)) == 1


@pytest.mark.parametrize("table", [None, "input_messages", "compact_input_messages", "states", "timers"])
def test_string_group_key_is_rejected_for_hash_pivots(table):
    client = FakeSpecClient(
        {
            "writer": {
                "input_stream_ids": ["data"],
                "timer_streams": {"timer": {}},
                "group_by_schema": [{"name": "key", "type": "string"}],
            }
        }
    )
    args = argparse.Namespace(pipeline_path="//pipeline", tablet_count=2, table=table)
    with pytest.raises(ValueError, match="uint64"):
        plan_pipeline_tables(client, args)


def test_wrapped_empty_spec_has_no_pipeline_tables(tmp_path, empty_flow_view_file):
    path = tmp_path / "spec.yson"
    path.write_bytes(b"{spec={};dynamic_spec={}}")
    args = argparse.Namespace(
        spec_file=path, flow_view_file=empty_flow_view_file, pipeline_path="//pipeline", tablet_count=2, table=None
    )
    assert plan_pipeline_tables(None, args) == []


@pytest.mark.parametrize("document", [{"spec": {"computations": []}}, {"spec": None}, {"dynamic_spec": {}}, []])
def test_invalid_spec_file_is_rejected(tmp_path, document):
    path = tmp_path / "spec.yson"
    path.write_bytes(yson.dumps(document))
    with pytest.raises(ValueError, match="spec"):
        read_static_spec_file(path)


def plan_key_visitor_states(computations, table="key_visitor_states"):
    args = argparse.Namespace(pipeline_path="//pipeline", tablet_count=2, table=table)
    return plan_pipeline_tables(FakeSpecClient(computations), args)


def key_visitor_states_plans(plans):
    return [plan for plan in plans if getattr(plan, "table", None) == "//pipeline/key_visitor_states"]


def test_key_visitor_streams_are_planned_from_the_spec():
    (request,) = plan_key_visitor_states({"comp": make_key_visitor_computation("uint64")})

    assert request.table == "//pipeline/key_visitor_states"
    assert request.computation_ids == ("comp",)
    half = yson.YsonList([yson.YsonUint64(2**63)])
    assert request.parameters["pivot_keys"] == [[], ["comp", "visit", half]]


def test_spec_without_key_visitor_streams_field_is_planned():
    computation = make_key_visitor_computation("uint64")
    del computation["key_visitor_streams"]

    plans = plan_key_visitor_states({"comp": computation}, table=None)

    assert plans
    assert key_visitor_states_plans(plans) == []


def test_key_visitor_streams_require_a_uint64_hash_column():
    with pytest.raises(ValueError, match="uint64"):
        plan_key_visitor_states({"comp": make_key_visitor_computation("string")})


def test_key_visitor_hash_column_is_checked_only_when_the_table_is_planned():
    assert plan_key_visitor_states({"comp": make_key_visitor_computation("string")}, table="timers") == []


def test_key_visitor_states_streams_get_exactly_the_requested_tablet_count():
    request = plan_key_visitor_states_table([("comp", "visit")], "//pipeline", 10)

    hashes = [pivot[2][0] for pivot in request.parameters["pivot_keys"][1:]]
    assert hashes == [(2**64 * k) // 10 for k in range(1, 10)]


def test_timer_page_meta_table_gets_exactly_the_tablet_count_when_it_does_not_divide_the_hash_space():
    plan = plan_timer_page_meta_table(["a"], "//pipeline", 3)

    step = 2**64 // 3
    assert plan.parameters["pivot_keys"] == [
        [],
        ["a", yson.YsonUint64(step)],
        ["a", yson.YsonUint64(2 * step)],
    ]


def test_timer_page_meta_table_is_cut_per_computation_over_the_family_id():
    plan = plan_timer_page_meta_table(["b", "a"], "//pipeline", 4)

    assert plan.table == "//pipeline/timer_page_meta"
    assert plan.parameters["pivot_keys"] == [
        [],
        ["a", yson.YsonUint64(2**62)],
        ["a", yson.YsonUint64(2**63)],
        ["a", yson.YsonUint64(3 * 2**62)],
        ["b"],
        ["b", yson.YsonUint64(2**62)],
        ["b", yson.YsonUint64(2**63)],
        ["b", yson.YsonUint64(3 * 2**62)],
    ]


def test_timer_pages_table_is_uniform_over_the_family_id():
    assert plan_timer_pages_table(["a", "b"], "//pipeline", 3) == (
        "//pipeline/timer_pages",
        {"tablet_count": 6, "uniform": True},
    )
    assert plan_timer_pages_table([], "//pipeline", 3) is None


@pytest.mark.parametrize(
    "table, expected_count, expected_computations",
    [
        ("key_visitor_states", 33, {"first": 22, "second": 11}),
        ("timer_pages", 32, None),
        ("timer_page_meta", 32, {"first": 16, "second": 16}),
    ],
)
def test_pipeline_plan_honors_minimum_for_key_visitors_and_paged_timers(table, expected_count, expected_computations):
    first = make_key_visitor_computation("uint64")
    first["key_visitor_streams"]["other"] = {}
    first["timer_streams"] = {"timer": {}}
    second = make_key_visitor_computation("uint64")
    second["timer_streams"] = {"timer": {}}
    client = FakeSpecClient({"first": first, "second": second}, {f"//pipeline/{table}/@": 31})
    args = argparse.Namespace(pipeline_path="//pipeline", tablet_count=2, table=table)

    (request,) = plan_pipeline_tables(client, args)

    assert client.attribute_reads == [f"//pipeline/{table}/@"]
    if table == "timer_pages":
        assert request == ("//pipeline/timer_pages", {"tablet_count": expected_count, "uniform": True})
    else:
        assert request.table == f"//pipeline/{table}"
        pivots = request.parameters["pivot_keys"]
        assert len(pivots) == expected_count
        assert computation_tablet_counts(pivots, expected_computations) == expected_computations


def test_key_visitor_minimum_is_distributed_equally_between_streams():
    streams = [("b", "visit"), ("a", "visit"), ("a", "other")]

    request = plan_key_visitor_states_table(streams, "//pipeline", 2, min_tablet_count=31)

    pivots = request.parameters["pivot_keys"]
    assert len(pivots) == 33
    for computation, stream in streams:
        hashes = [key[2][0] for key in pivots if len(key) == 3 and key[:2] == [computation, stream]]
        assert hashes == [(2**64 * k) // 11 for k in range(1, 11)]
        assert all(isinstance(value, yson.YsonUint64) for value in hashes)


@pytest.mark.parametrize("table", [None, "key_visitor_states", "timer_pages", "timer_page_meta"])
def test_pipeline_without_computations_does_not_read_table_attributes(table):
    client = FakeSpecClient({})
    args = argparse.Namespace(pipeline_path="//pipeline", tablet_count=2, table=table)

    assert plan_pipeline_tables(client, args) == []
    assert client.attribute_reads == []


@pytest.mark.parametrize("table", ["key_visitor_states", "timer_pages", "timer_page_meta"])
def test_unused_key_visitor_and_paged_timer_tables_do_not_read_attributes(table):
    computation = make_key_visitor_computation("uint64")
    computation["key_visitor_streams"] = {}
    client = FakeSpecClient({"comp": computation})
    args = argparse.Namespace(pipeline_path="//pipeline", tablet_count=2, table=table)

    assert plan_pipeline_tables(client, args) == []
    assert client.attribute_reads == []


@pytest.mark.parametrize("tablet_count", [0, -1])
@pytest.mark.parametrize("planner", [plan_key_visitor_states_table, plan_timer_pages_table, plan_timer_page_meta_table])
def test_key_visitor_and_paged_timer_planners_reject_non_positive_width(planner, tablet_count):
    ranges = [("comp", "visit")] if planner is plan_key_visitor_states_table else ["comp"]

    with pytest.raises(ValueError, match="Tablet count must be positive"):
        planner(ranges, "//pipeline", tablet_count, min_tablet_count=30)


def test_timer_page_meta_pivots_distribute_the_hash_space_evenly():
    plan = plan_timer_page_meta_table(["comp"], "//pipeline", 10)

    hashes = [pivot[1] for pivot in plan.parameters["pivot_keys"][1:]]
    assert hashes == [(2**64 * k) // 10 for k in range(1, 10)]
    assert all(isinstance(value, yson.YsonUint64) for value in hashes)


FRONTIER_COMPUTATIONS = {
    "b": {"input_deduplication": "frontier"},
    "a": {"input_deduplication": "frontier_shadow"},
    "c": {"input_deduplication": "input_messages"},
    "d": {},
}


def frontier_plans(plans):
    tables = [plan.table if isinstance(plan, ReshardRequest) else plan[0] for plan in plans]
    return {table: plan for table, plan in zip(tables, plans) if "frontier_deduplication" in table}


def test_frontier_deduplication_tables_are_planned_for_frontier_computations_only():
    client = FakeSpecClient(FRONTIER_COMPUTATIONS)
    args = argparse.Namespace(pipeline_path="//pipeline", tablet_count=3, table=None)

    plans = frontier_plans(plan_pipeline_tables(client, args))

    assert plans["//pipeline/frontier_deduplication"] == (
        "//pipeline/frontier_deduplication",
        {"tablet_count": 6, "uniform": True},
    )
    ranges = plans["//pipeline/frontier_deduplication_ranges"]
    assert ranges.parameters["pivot_keys"] == [[], ["b"]]
    assert ranges.computation_ids == ("a", "b")


def test_missing_frontier_deduplication_tables_are_skipped():
    missing = ("//pipeline/frontier_deduplication", "//pipeline/frontier_deduplication_ranges")
    client = FakeSpecClient(FRONTIER_COMPUTATIONS, missing_tables=missing)
    args = argparse.Namespace(pipeline_path="//pipeline", tablet_count=3, table=None)

    plans = plan_pipeline_tables(client, args)

    assert frontier_plans(plans) == {}
    assert not any("frontier_deduplication" in path for path in client.attribute_reads)
    assert any(isinstance(plan, tuple) and plan[0] == "//pipeline/partition_states" for plan in plans)
