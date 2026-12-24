from yt_env_setup import NODES_SERVICE, Restarter, YTEnvSetup

from yt_commands import (
    authors, print_debug, update_nodes_dynamic_config, wait, release_breakpoint, wait_breakpoint, with_breakpoint, events_on_fs, create, create_tmpdir,
    ls, get, sorted_dicts, make_random_string,
    set, remove, exists, create_user, make_ace, start_transaction, commit_transaction, write_file, read_table,
    write_table, map, reduce, map_reduce, sort, alter_table, start_op,
    abandon_job, abort_job, interrupt_job, get_job_spec, get_operation,
    raises_yt_error, list_jobs, sync_create_cells,
    set_node_banned, disable_write_sessions_on_node, enable_write_sessions_on_node,
    get_table_columnar_statistics, update_controller_agent_config)

from yt_type_helpers import struct_type, list_type, tuple_type, optional_type, make_schema, make_column

from yt_helpers import skip_if_old, skip_if_component_old, with_push_based_shuffle


import yt_error_codes
import yt.yson as yson

from yt.common import YtError
from yt.environment.helpers import assert_items_equal

import yt.environment.init_operations_archive as init_operations_archive

import pytest

from collections import defaultdict
from random import shuffle
import datetime
import json
import os
import random


##################################################################


class TestSchedulerMapReduceBase(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    ENABLE_UNIQUE_COUNT_CHECK = True

    def _find_intermediate_chunks(self):
        # Figure out the intermediate chunk
        chunks = ls("//sys/chunks", attributes=["requisition"])
        return [
            str(c)
            for c in chunks
            if c.attributes["requisition"][0]["account"] == "intermediate"
        ]

    def _ban_nodes_with_intermediate_chunks(self, ban_all=False):
        intermediate_chunk_ids = self._find_intermediate_chunks()

        assert len(intermediate_chunk_ids) == 1 or ban_all

        banned_nodes = []
        for chunk_id in intermediate_chunk_ids:
            replicas = get("#{}/@stored_replicas".format(chunk_id))
            if not replicas:
                continue

            node_id = replicas[0]

            set_node_banned(node_id, True)

            controller_agent_addresses = ls("//sys/controller_agents/instances")
            for controller_agent_address in controller_agent_addresses:
                wait(lambda: not exists("//sys/controller_agents/instances/{}/orchid/controller_agent/job_tracker/nodes/{}".format(
                    controller_agent_address, node_id)))

            banned_nodes.append(node_id)

        assert len(banned_nodes) >= 1

        return banned_nodes

    def _enable_multiple_jobs(self):
        """
        A little hack to serialize job scheduling one-by-one.
        """
        update_nodes_dynamic_config({
            "exec_node": {
                "job_controller": {
                    "allocation": {
                        "enable_multiple_jobs": True,
                    }
                }
            }
        })


##################################################################


class TestSchedulerMapReduceCommands(TestSchedulerMapReduceBase):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_TEST_PARTITIONS = 10
    NUM_MASTERS = 1
    NUM_NODES = 5
    NUM_SCHEDULERS = 1

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "operation_options": {
                "min_uncompressed_block_size": 1,
                "spec_template": {
                    "enable_table_index_if_has_trivial_mapper": True,
                }
            },
            "map_reduce_operation_options": {
                "data_balancer": {
                    "tolerance": 1.0,
                },
                "sorted_merge_job_size_adjuster": {},
                "enable_partition_map_job_size_adjustment": True,
                "enable_ordered_partition_map_job_size_adjustment": True,
                "enable_sorted_merge_in_sort_job_size_adjustment": True,
            },
        }
    }

    TWO_INPUT_SCHEMAFUL_REDUCER_TEMPLATE = """
import os, sys, json
table_index = 0
rows_got = 0
for l in sys.stdin:
    row = json.loads(l)
    if "$attributes" in row:
        assert row["$value"] is None
        table_index = row["$attributes"]["table_index"]
        continue
    if rows_got == 0:
        s = 0
    if table_index == 0:
        s += row["struct"]["a"]
        b = row["struct"]["b"]
    else:
        assert table_index == 1
        s += row["{second_struct}"]["{second_struct_a}"]
    rows_got += 1
    if rows_got == 2:
        sys.stdout.write(json.dumps({{"a": row["a"], "struct2": {{"a2": s, "b2": b}}}}) + "\\n")
        rows_got = 0
"""

    TWO_INPUT_SCHEMAFUL_REDUCER = TWO_INPUT_SCHEMAFUL_REDUCER_TEMPLATE.format(
        second_struct="struct1",
        second_struct_a="a1",
    ).encode()
    TWO_INPUT_SCHEMAFUL_REDUCER_IDENTICAL_SCHEMAS = TWO_INPUT_SCHEMAFUL_REDUCER_TEMPLATE.format(
        second_struct="struct",
        second_struct_a="a",
    ).encode()

    DROP_TABLE_INDEX_REDUCER = b"""
import sys, json
for l in sys.stdin:
    row = json.loads(l)
    if "$attributes" in row:
        assert row["$value"] is None
        assert "table_index" in row["$attributes"]
        continue
    sys.stdout.write(json.dumps(row) + "\\n")
"""

    TEXT_EXAMPLE = """
So, so you think you can tell Heaven from Hell,
blue skies from pain.
Can you tell a green field from a cold steel rail?
A smile from a veil?
Do you think you can tell?
And did they get you to trade your heroes for ghosts?
Hot ashes for trees?
Hot air for a cool breeze?
Cold comfort for change?
And did you exchange a walk on part in the war for a lead role in a cage?
How I wish, how I wish you were here.
We're just two lost souls swimming in a fish bowl, year after year,
Running over the same old ground.
What have you found? The same old fears.
Wish you were here.
"""

    TEXT_MAPPER = b"""
import sys

for line in sys.stdin:
    for word in line.lstrip("line=").split():
        print("word=%s\\tcount=1" % word)
"""

    def skip_if_compat(self):
        is_compat = "25_3" in getattr(self, "ARTIFACT_COMPONENTS", {})
        if is_compat:
            pytest.skip()

    @staticmethod
    def remove_punctiation(text: str):
        stop_symbols = ",.?"
        for s in stop_symbols:
            text = text.replace(s, " ")
        return text

    @pytest.mark.parametrize(
        "method",
        [
            "map_sort_reduce",
            "map_reduce",
            "map_reduce_1p",
            "reduce_combiner_dev_null",
            "force_reduce_combiners",
            "ordered_map_reduce",
            "map_reduce_with_hierarchical_partitions",
        ],
    )
    @authors("ignat")
    def test_simple(self, method):
        reducer = b"""
import sys

from itertools import groupby

def read_table():
    for line in sys.stdin:
        row = {}
        fields = line.strip().split("\t")
        for field in fields:
            key, value = field.split("=", 1)
            row[key] = value
        yield row

for key, rows in groupby(read_table(), lambda row: row["word"]):
    count = sum(int(row["count"]) for row in rows)
    print("word=%s\\tcount=%s" % (key, count))
"""

        tx = start_transaction(timeout=60000)

        create("table", "//tmp/t_in", tx=tx)
        create("table", "//tmp/t_map_out", tx=tx)
        create("table", "//tmp/t_reduce_in", tx=tx)
        create("table", "//tmp/t_out", tx=tx)

        text = self.remove_punctiation(self.TEXT_EXAMPLE)
        for line in text.split("\n"):
            write_table("<append=true>//tmp/t_in", {"line": line}, tx=tx)

        create("file", "//tmp/yt_streaming.py")
        create("file", "//tmp/mapper.py")
        create("file", "//tmp/reducer.py")

        write_file("//tmp/mapper.py", self.TEXT_MAPPER, tx=tx)
        write_file("//tmp/reducer.py", reducer, tx=tx)

        if method == "map_sort_reduce":
            map(
                in_="//tmp/t_in",
                out="//tmp/t_map_out",
                command="python3 mapper.py",
                file=["//tmp/mapper.py", "//tmp/yt_streaming.py"],
                spec={"mapper": {"format": "dsv"}},
                tx=tx,
            )

            sort(in_="//tmp/t_map_out", out="//tmp/t_reduce_in", sort_by="word", tx=tx)

            reduce(
                in_="//tmp/t_reduce_in",
                out="//tmp/t_out",
                reduce_by="word",
                command="python3 reducer.py",
                file=["//tmp/reducer.py", "//tmp/yt_streaming.py"],
                spec={"reducer": {"format": "dsv"}},
                tx=tx,
            )
        elif method == "map_reduce":
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                sort_by="word",
                mapper_command="python3 mapper.py",
                mapper_file=["//tmp/mapper.py", "//tmp/yt_streaming.py"],
                reduce_combiner_command="python3 reducer.py",
                reduce_combiner_file=["//tmp/reducer.py", "//tmp/yt_streaming.py"],
                reducer_command="python3 reducer.py",
                reducer_file=["//tmp/reducer.py", "//tmp/yt_streaming.py"],
                spec={
                    "partition_count": 2,
                    "map_job_count": 2,
                    "mapper": {"format": "dsv"},
                    "reduce_combiner": {"format": "dsv"},
                    "reducer": {"format": "dsv"},
                    "data_size_per_sort_job": 10,
                },
                tx=tx,
            )
        elif method == "map_reduce_1p":
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                sort_by="word",
                mapper_command="python3 mapper.py",
                mapper_file=["//tmp/mapper.py", "//tmp/yt_streaming.py"],
                reducer_command="python3 reducer.py",
                reducer_file=["//tmp/reducer.py", "//tmp/yt_streaming.py"],
                spec={
                    "partition_count": 1,
                    "mapper": {"format": "dsv"},
                    "reducer": {"format": "dsv"},
                },
                tx=tx,
            )
        elif method == "reduce_combiner_dev_null":
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                sort_by="word",
                mapper_command="python3 mapper.py",
                mapper_file=["//tmp/mapper.py", "//tmp/yt_streaming.py"],
                reduce_combiner_command="cat >/dev/null",
                reducer_command="python3 reducer.py",
                reducer_file=["//tmp/reducer.py", "//tmp/yt_streaming.py"],
                spec={
                    "partition_count": 2,
                    "map_job_count": 2,
                    "mapper": {"format": "dsv"},
                    "reduce_combiner": {"format": "dsv"},
                    "reducer": {"format": "dsv"},
                    "data_size_per_sort_job": 10,
                },
                tx=tx,
            )
        elif method == "force_reduce_combiners":
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                sort_by="word",
                mapper_command="python3 mapper.py",
                mapper_file=["//tmp/mapper.py", "//tmp/yt_streaming.py"],
                reduce_combiner_command="python3 reducer.py",
                reduce_combiner_file=["//tmp/reducer.py", "//tmp/yt_streaming.py"],
                reducer_command="cat",
                spec={
                    "partition_count": 2,
                    "map_job_count": 2,
                    "mapper": {"format": "dsv"},
                    "reduce_combiner": {"format": "dsv"},
                    "reducer": {"format": "dsv"},
                    "force_reduce_combiners": True,
                },
                tx=tx,
            )
        elif method == "ordered_map_reduce":
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                sort_by="word",
                mapper_command="python3 mapper.py",
                mapper_file=["//tmp/mapper.py", "//tmp/yt_streaming.py"],
                reduce_combiner_command="python3 reducer.py",
                reduce_combiner_file=["//tmp/reducer.py", "//tmp/yt_streaming.py"],
                reducer_command="python3 reducer.py",
                reducer_file=["//tmp/reducer.py", "//tmp/yt_streaming.py"],
                spec={
                    "partition_count": 2,
                    "map_job_count": 2,
                    "mapper": {"format": "dsv"},
                    "reduce_combiner": {"format": "dsv"},
                    "reducer": {"format": "dsv"},
                    "data_size_per_sort_job": 10,
                    "ordered": True,
                },
                tx=tx,
            )
        elif method == "map_reduce_with_hierarchical_partitions":
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                sort_by="word",
                mapper_command="python3 mapper.py",
                mapper_file=["//tmp/mapper.py", "//tmp/yt_streaming.py"],
                reduce_combiner_command="python3 reducer.py",
                reduce_combiner_file=["//tmp/reducer.py", "//tmp/yt_streaming.py"],
                reducer_command="python3 reducer.py",
                reducer_file=["//tmp/reducer.py", "//tmp/yt_streaming.py"],
                spec={
                    "partition_count": 7,
                    "max_partition_factor": 2,
                    "map_job_count": 2,
                    "mapper": {"format": "dsv"},
                    "reduce_combiner": {"format": "dsv"},
                    "reducer": {"format": "dsv"},
                    "data_size_per_sort_job": 10,
                },
                tx=tx,
            )
        else:
            assert False

        commit_transaction(tx)

        # count the desired output
        expected = defaultdict(int)
        for word in text.split():
            expected[word] += 1

        output = []
        if method != "reduce_combiner_dev_null":
            for word, count in expected.items():
                output.append({"word": word, "count": str(count)})
            assert_items_equal(read_table("//tmp/t_out"), output)
        else:
            assert_items_equal(read_table("//tmp/t_out"), output)

    @authors("ignat")
    @pytest.mark.parametrize("ordered", [False, True])
    def test_many_output_tables(self, ordered):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out1")
        create("table", "//tmp/t_out2")
        write_table("//tmp/t_in", {"line": "some_data"})
        map_reduce(
            in_="//tmp/t_in",
            out=["//tmp/t_out1", "//tmp/t_out2"],
            sort_by="line",
            reducer_command="cat",
            spec={"reducer": {"format": "dsv"}, "ordered": ordered},
        )

    @authors("faucct", "pogorelov")
    @pytest.mark.parametrize("ordered", [False, True])
    def test_map_reduce_job_collective(self, ordered):
        skip_if_component_old(self.Env, (25, 3), "controller-agent")
        skip_if_component_old(self.Env, (25, 3), "node")

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        write_table("//tmp/t_in", {"line": "some_data"})
        with pytest.raises(YtError, match="echo: write error:"):
            map_reduce(
                in_="//tmp/t_in",
                out=["//tmp/t_out"],
                sort_by="line",
                reducer_command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then sleep infinity; else echo "{foo=bar}"; fi',
                spec={"reducer": {"format": "dsv", "collective_options": {"size": 2}, "close_stdout_if_unused": True}, "ordered": ordered},
            )
        map_reduce(
            in_="//tmp/t_in",
            out=["//tmp/t_out"],
            sort_by="line",
            reducer_command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi',
            spec={"reducer": {"format": "dsv", "collective_options": {"size": 2}, "close_stdout_if_unused": True}, "ordered": ordered},
        )
        assert read_table("//tmp/t_out") == [{'line': 'some_data'}]

    @authors("coteeq")
    @pytest.mark.parametrize("op_type,mapper_tables", [
        ("map", None),
        ("reduce", None),
        ("map_reduce", 0),
        ("map_reduce", 1),
        ("map_reduce", 2),
    ])
    def test_duplicate_output_tables(self, op_type, mapper_tables):
        if self.Env.get_component_version("ytserver-controller-agent").abi <= (23, 2):
            pytest.skip()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        data = [
            {"line": "some_data"},
            {"line": "other_data"},
        ]
        write_table("//tmp/t_in", data)

        kwargs = dict(
            in_="//tmp/t_in",
            out=["//tmp/t_out", "//tmp/t_out", "//tmp/t_out"],
            spec={
                "mapper": {"format": "json"},
                "reducer": {"format": "json"},
            },
        )

        if mapper_tables:
            kwargs["spec"]["mapper_output_table_count"] = mapper_tables
        if op_type in ("map", "reduce"):
            kwargs["command"] = "cat"
        if op_type == "map_reduce":
            kwargs["mapper_command"] = "cat"
            kwargs["reducer_command"] = "cat"
            kwargs["sort_by"] = "line"
            kwargs["reduce_by"] = "line"

        with raises_yt_error("Duplicate entries in output_table_paths"):
            start_op(op_type, **kwargs)

    @authors("psushin")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    @with_push_based_shuffle()
    def test_reduce_with_sort(self, sort_order):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}, {"x": 1, "y": 1}, {"x": 1, "y": 3}])

        write_table(
            "<append=true>//tmp/t_in",
            [{"x": 2, "y": 3}, {"x": 2, "y": 2}, {"x": 2, "y": 4}],
        )

        reducer = b"""
import sys
for l in sys.stdin:
  l = l.strip('\\n')
  pairs = l.split('\\t')
  pairs = [a.split("=") for a in pairs]
  d = dict([(a[0], int(a[1])) for a in pairs])
  x = d['x']
  y = d['y']
  print(l)
print("x={0}\ty={1}".format(x, y))
"""

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", reducer)

        sorted_by = "[{{name=x; sort_order={0}}};{{name=y; sort_order={0}}}]".format(sort_order)
        sort_by = [{"name": name, "sort_order": sort_order} for name in ["x", "y"]]
        map_reduce(
            in_="//tmp/t_in",
            out="<sorted_by={}>//tmp/t_out".format(sorted_by),
            reduce_by="x",
            sort_by=sort_by,
            reducer_file=["//tmp/reducer.py"],
            reducer_command="python3 reducer.py",
            spec={"partition_count": 2, "reducer": {"format": "dsv"}},
        )

        if sort_order == "ascending":
            expected = [
                {"x": "1", "y": "1"},
                {"x": "1", "y": "2"},
                {"x": "1", "y": "3"},
                {"x": "1", "y": "3"},
                {"x": "2", "y": "2"},
                {"x": "2", "y": "3"},
                {"x": "2", "y": "4"},
                {"x": "2", "y": "4"},
            ]
        else:
            expected = [
                {"x": "2", "y": "4"},
                {"x": "2", "y": "3"},
                {"x": "2", "y": "2"},
                {"x": "2", "y": "2"},
                {"x": "1", "y": "3"},
                {"x": "1", "y": "2"},
                {"x": "1", "y": "1"},
                {"x": "1", "y": "1"},
            ]

        assert read_table("//tmp/t_out") == expected
        assert get("//tmp/t_out/@sorted")

    @authors("babenko")
    def test_row_count_limit(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}])
        write_table("<append=true>//tmp/t_in", [{"x": 2, "y": 3}])

        map_reduce(
            in_="//tmp/t_in",
            out="<row_count_limit=1>//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command="cat",
            spec={
                "partition_count": 2,
                "reducer": {"format": "dsv"},
                "resource_limits": {"user_slots": 1},
            },
        )

        assert len(read_table("//tmp/t_out")) == 1

    @authors("gritukan")
    def test_row_count_limit_sorted_reduce(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2, "z": "A" * 100000}])
        write_table("<append=true>//tmp/t_in", [{"x": 2, "y": 3, "z": "A" * 100000}])

        map_reduce(
            in_="//tmp/t_in",
            out="<row_count_limit=2>//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command="cat",
            spec={
                "partition_count": 1,
                "data_size_per_map_job": 1,
                "data_size_per_sort_job": 1,
                "reducer": {"format": "dsv"},
            },
        )

        assert len(read_table("//tmp/t_out", verbose=False)) == 2
        if self.ENABLE_UNIQUE_COUNT_CHECK:
            all_statistics = get_table_columnar_statistics("[\"//tmp/t_out{x,y,z}\"]")
            assert all_statistics[0]['column_estimated_unique_counts'] == {'x': 2, 'y': 2, 'z': 1}

    @authors("gritukan")
    def test_force_complete_sorted_reduce(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        for i in range(10):
            write_table("<append=true>//tmp/t_in", [{"x": i, "y": 2, "z": "A" * 100000}])

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=with_breakpoint("BREAKPOINT; cat"),
            spec={
                "partition_count": 2,
                "data_size_per_map_job": 1,
                "data_size_per_sort_job": 1,
                "reducer": {"format": "dsv"},
            },
            track=False,
        )

        some_job = wait_breakpoint(op)[0]
        release_breakpoint(job_id=some_job)

        def get_completed_reduce_job_count():
            path = op.get_path() + "/@progress/data_flow_graph/vertices/sorted_reduce/job_counter"
            if not exists(path):
                return 0
            return get(path)["completed"]["total"]

        wait(lambda: get_completed_reduce_job_count() > 0)
        op.complete()

        assert len(read_table("//tmp/t_out", verbose=False)) > 0

    @authors("levysotsky")
    def test_intermediate_live_preview(self):
        create_user("u")
        create("table", "//tmp/t1")
        write_table("//tmp/t1", {"foo": "bar"})
        create("table", "//tmp/t2")

        create_user("admin")
        set("//sys/@config/cypress_manager/graft_synchronization_period", 500)
        set(
            "//sys/operations&/@acl/end",
            make_ace("allow", "admin", ["read", "write", "manage"]),
        )
        wait(lambda: get("//sys/operations&/@acl") == get("//sys/operations/@acl"))

        def is_admin_in_base_acl():
            op = map(
                command="cat",
                in_="//tmp/t1",
                out="//tmp/t2",
            )
            return any(ace["subjects"] == ["admin"] for ace in get_operation(op.id)["runtime_parameters"]["acl"])

        wait(is_admin_in_base_acl)

        try:

            op = map_reduce(
                track=False,
                mapper_command="cat",
                reducer_command=with_breakpoint("cat; BREAKPOINT"),
                in_="//tmp/t1",
                out="//tmp/t2",
                sort_by=["foo"],
                spec={
                    "acl": [make_ace("allow", "u", ["read", "manage"])],
                },
            )

            wait(lambda: op.get_job_count("completed") == 1)

            operation_path = op.get_path()
            scheduler_transaction_id = get(operation_path + "/@async_scheduler_transaction_id")
            assert exists(operation_path + "/intermediate", tx=scheduler_transaction_id)

            intermediate_acl = get(operation_path + "/intermediate/@acl", tx=scheduler_transaction_id)
            assert sorted_dicts(intermediate_acl) == sorted_dicts(
                [
                    # "authenticated_user" of operation.
                    make_ace("allow", "root", "read"),
                    # User from operation ACL.
                    make_ace("allow", "u", "read"),
                    # User from operation base ACL (from "//sys/operations/@acl").
                    make_ace("allow", "admin", "read"),
                ]
            )

            release_breakpoint()
            op.track()
            assert read_table("//tmp/t2") == [{"foo": "bar"}]
        finally:
            remove("//sys/operations&/@acl/-1")
            wait(lambda: get("//sys/operations/@acl") == get("//sys/operations&/@acl"))

    @authors("levysotsky")
    def test_intermediate_new_live_preview(self):
        partition_map_vertex = "partition_map(0)"

        create_user("admin")
        set("//sys/@config/cypress_manager/graft_synchronization_period", 500)
        set(
            "//sys/operations&/@acl/end",
            make_ace("allow", "admin", ["read", "write", "manage"]),
        )
        wait(lambda: get("//sys/operations&/@acl") == get("//sys/operations/@acl"))
        try:
            create_user("u")
            create("table", "//tmp/t1")
            write_table("//tmp/t1", {"foo": "bar"})
            create("table", "//tmp/t2")

            op = map_reduce(
                track=False,
                mapper_command="cat",
                reducer_command=with_breakpoint("cat; BREAKPOINT"),
                in_="//tmp/t1",
                out="//tmp/t2",
                sort_by=["foo"],
                spec={
                    "acl": [make_ace("allow", "u", ["read"])],
                },
            )

            wait(lambda: op.get_job_count("completed") == 1)

            operation_path = op.get_path()
            get(operation_path + "/controller_orchid/data_flow_graph/vertices")

            live_preview_paths = [f"data_flow_graph/vertices/{partition_map_vertex}/live_previews/0"]
            if self.Env.get_component_version("ytserver-controller-agent").abi >= (23, 3):
                live_preview_paths.append("live_previews/intermediate")

            for live_preview_path in live_preview_paths:
                intermediate_live_data = read_table(
                    f"{operation_path}/controller_orchid/{live_preview_path}"
                )
                assert intermediate_live_data == [{"foo": "bar"}]

            release_breakpoint()
            op.track()
            assert read_table("//tmp/t2") == [{"foo": "bar"}]
        finally:
            remove("//sys/operations&/@acl/-1")

    @authors("dagorokhov")
    @pytest.mark.parametrize(
        "output_format,extract_names,expected_error",
        [
            (yson.to_yson_type("web_json", attributes={"value_format": "yql", "column_names": ["name"]}),
             lambda data: [row["name"][0] for row in json.loads(data)["rows"]],
             "MapReduce operation with multiple intermediate streams"),
            (yson.to_yson_type("web_json", attributes={"value_format": "schemaless", "column_names": ["name"]}),
             lambda data: [row["name"]["$value"] for row in json.loads(data)["rows"]],
             None),
            (yson.to_yson_type("json"),
             lambda data: [json.loads(line)["name"] for line in data.splitlines() if line.strip()],
             None),
            (yson.to_yson_type("yson"),
             lambda data: [row["name"] for row in yson.loads(data, yson_type="list_fragment")],
             None),
            (yson.to_yson_type("dsv"),
             lambda data: [line.split("=", 1)[1] for line in data.decode().splitlines()],
             None),
            (yson.to_yson_type("schemaful_dsv", attributes={"columns": ["name"]}),
             lambda data: data.decode().splitlines(),
             None),
            (yson.to_yson_type("skiff", attributes={"table_skiff_schemas": [{
                "wire_type": "tuple",
                "children": [{"wire_type": "string32", "name": "name"}],
            }] * 2}), None, "is not described by any table schema"),
            (yson.to_yson_type("skiff", attributes={"table_skiff_schemas": [{
                "wire_type": "tuple",
                "children": [{"wire_type": "string32", "name": "name"}],
            }]}), None, "is not described by Skiff schema"),
            (yson.to_yson_type("arrow"), None, "has no schema"),
        ],
        ids=["web_json_yql", "web_json_schemaless", "plain_json", "yson", "dsv", "schemaful", "skiff_two_schemas", "skiff_one_schema", "arrow"],
    )
    def test_live_preview_multiple_intermediate_tables(self, output_format, extract_names, expected_error):
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", [{"foo": "bar"}])
        create("table", "//tmp/t_out")

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", self.DROP_TABLE_INDEX_REDUCER)

        name_schema = [make_column("name", "string", sort_order="ascending")]
        op = map_reduce(
            track=False,
            mapper_command="""cat >/dev/null; echo '{"name": "bar"}' >&1; echo '{"name": "foo"}' >&4""",
            reducer_command=with_breakpoint("BREAKPOINT; python3 reducer.py"),
            reducer_file=["//tmp/reducer.py"],
            in_="//tmp/t_in",
            out="//tmp/t_out",
            sort_by=["name"],
            spec={
                "mapper": {
                    "output_streams": [{"schema": name_schema}, {"schema": name_schema}],
                    "format": "json",
                },
                "reducer": {"format": "json"},
            },
        )
        wait(lambda: op.get_job_count("completed") == 1)

        operation_path = op.get_path()
        live_preview_paths = ["data_flow_graph/vertices/partition_map(0)/live_previews/0"]
        if self.Env.get_component_version("ytserver-controller-agent").abi >= (23, 3):
            live_preview_paths.append("live_previews/intermediate")

        for live_preview_path in live_preview_paths:
            preview_path = f"{operation_path}/controller_orchid/{live_preview_path}"
            if expected_error is not None:
                with raises_yt_error(expected_error):
                    read_table(preview_path, output_format=output_format)
                continue
            data = read_table(preview_path, output_format=output_format)
            if extract_names is None:
                assert b"name" in data
            else:
                assert_items_equal(extract_names(data), ["bar", "foo"])

        release_breakpoint()
        op.track()
        assert_items_equal(read_table("//tmp/t_out"), [{"name": "foo"}, {"name": "bar"}])

    @authors("ignat")
    def test_intermediate_compression_codec(self):
        create("table", "//tmp/t1")
        write_table("//tmp/t1", {"foo": "bar"})
        create("table", "//tmp/t2")

        op = map_reduce(
            track=False,
            mapper_command="cat",
            reducer_command="sleep 5; cat",
            in_="//tmp/t1",
            out="//tmp/t2",
            sort_by=["foo"],
            spec={"intermediate_compression_codec": "brotli_3"},
        )
        operation_path = op.get_path()
        wait(lambda: exists(operation_path + "/@async_scheduler_transaction_id"))
        async_transaction_id = get(operation_path + "/@async_scheduler_transaction_id")
        wait(lambda: exists(operation_path + "/intermediate", tx=async_transaction_id))
        assert "brotli_3" == get(operation_path + "/intermediate/@compression_codec", tx=async_transaction_id)
        op.abort()

    @authors("savrus")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_query_simple(self, sort_order):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"a": "b"})

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_command="cat",
            reducer_command="cat",
            sort_by=[{"name": "a", "sort_order": sort_order}],
            spec={
                "input_query": "a",
                "input_schema": [{"name": "a", "type": "string"}],
            },
        )

        assert read_table("//tmp/t2") == [{"a": "b"}]

    @authors("babenko", "dakovalkov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    @with_push_based_shuffle()
    def test_rename_columns_simple(self, optimize_for, sort_order):
        create(
            "table",
            "//tmp/tin",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "b", "type": "int64"},
                ],
                "optimize_for": optimize_for,
            },
        )
        create("table", "//tmp/tout")
        write_table("//tmp/tin", [{"a": 42, "b": 25}])

        map_reduce(
            in_="<rename_columns={a=b;b=a}>//tmp/tin",
            out="//tmp/tout",
            mapper_command="cat",
            reducer_command="cat",
            sort_by=[{"name": "a", "sort_order": sort_order}],
        )

        assert read_table("//tmp/tout") == [{"b": 42, "a": 25}]

    @authors("levysotsky")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_rename_columns_alter_table(self, optimize_for, sort_order):
        input_table = "//tmp/tin"
        output_table = "//tmp/tout"

        schema1 = make_schema([
            make_column("a", "int64"),
            make_column("b", "string"),
            make_column("c", "bool"),
        ])
        create(
            "table",
            input_table,
            attributes={
                "schema": schema1,
                "optimize_for": optimize_for,
            },
        )
        create("table", output_table)
        write_table(input_table, [{"a": 42, "b": "42", "c": False}])

        schema2 = make_schema([
            make_column("b", "string"),
            make_column("c_new", "bool", stable_name="c"),
            make_column("a_new", "int64", stable_name="a"),
        ])
        alter_table(input_table, schema=schema2)

        write_table("<append=%true>" + input_table, [{"a_new": 43, "b": "43", "c_new": False}])

        map_reduce(
            in_=input_table,
            out=output_table,
            mapper_command="cat",
            reducer_command="cat",
            sort_by=[{"name": "a_new", "sort_order": sort_order}],
        )

        assert sorted(read_table(output_table), key=lambda r: r["a_new"]) == [
            {"a_new": 42, "b": "42", "c_new": False},
            {"a_new": 43, "b": "43", "c_new": False},
        ]

    def _abort_single_job_if_running_after_node_ban(self, op, job_id):
        jobs = op.get_running_jobs().keys()
        if len(jobs) > 0:
            assert len(jobs) == 1
            running_job = list(jobs)[0]
            if running_job == job_id:
                abort_job(running_job)

    @authors("psushin")
    @pytest.mark.parametrize("ordered", [False, True])
    @pytest.mark.parametrize("prioritize_unavailable_chunks", [True, False])
    def test_lost_jobs(self, ordered, prioritize_unavailable_chunks):
        update_controller_agent_config("chunk_scraper/prioritize_unavailable_chunks", prioritize_unavailable_chunks)

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}, {"x": 2, "y": 3}] * 5)

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=with_breakpoint("cat;BREAKPOINT"),
            spec={
                "sort_locality_timeout": 0,
                "sort_assignment_timeout": 0,
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "ordered": ordered,
            },
            track=False,
        )

        first_reduce_job = wait_breakpoint(op)[0]

        self._ban_nodes_with_intermediate_chunks()

        # We abort reducer and restarted job will fail
        # due to unavailable intermediate chunk.
        # This will lead to a lost map job.
        # It can happen that running job was on banned node,
        # so we must check that we are aborting the right job.
        self._abort_single_job_if_running_after_node_ban(op, first_reduce_job)

        release_breakpoint()
        op.track()

        assert get(op.get_path() + "/@progress/partition_jobs/lost") == 1

    @authors("psushin")
    @pytest.mark.parametrize("ordered", [False, True])
    @pytest.mark.parametrize("prioritize_unavailable_chunks", [True, False])
    def test_unavailable_intermediate_chunks(self, ordered, prioritize_unavailable_chunks):
        update_controller_agent_config("chunk_scraper/prioritize_unavailable_chunks", prioritize_unavailable_chunks)

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}, {"x": 2, "y": 3}] * 5)

        reducer_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("reducer_started"),
                events_on_fs().wait_event_cmd("continue_reducer"),
            ]
        )

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=reducer_cmd,
            spec={
                "enable_intermediate_output_recalculation": False,
                "sort_assignment_timeout": 0,
                "sort_locality_timeout": 0,
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "partition_count": 2,
                "resource_limits": {"user_slots": 1},
                "ordered": ordered,
            },
            track=False,
        )

        # We wait for the first reducer to start (the second one is pending due to resource_limits).
        events_on_fs().wait_event("reducer_started", timeout=datetime.timedelta(1000))

        banned_nodes = self._ban_nodes_with_intermediate_chunks()

        # The first reducer will probably complete successfully, but the second one
        # must fail due to unavailable intermediate chunk.
        # This will lead to a lost map job.
        events_on_fs().notify_event("continue_reducer")

        def get_unavailable_chunk_count():
            return get(op.get_path() + "/@progress/estimated_input_statistics/unavailable_chunk_count")

        # Wait till scheduler discovers that chunk is unavailable.
        wait(lambda: get_unavailable_chunk_count() > 0)

        # Make chunk available again.
        for node in banned_nodes:
            set_node_banned(node, False, wait_for_master=False)

        wait(lambda: get_unavailable_chunk_count() == 0)

        op.track()

        assert get(op.get_path() + "/@progress/partition_reduce_jobs/aborted/total") > 0
        assert get(op.get_path() + "/@progress/partition_jobs/lost") == 0

    @authors("max42")
    @pytest.mark.parametrize("ordered", [False, True])
    @with_push_based_shuffle()
    def test_progress_counter(self, ordered):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}])

        reducer_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("reducer_started"),
                events_on_fs().wait_event_cmd("continue_reducer"),
            ]
        )

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=reducer_cmd,
            spec={"partition_count": 1, "ordered": ordered},
            track=False,
        )

        events_on_fs().wait_event("reducer_started", timeout=datetime.timedelta(1000))

        job_ids = list(op.get_running_jobs())
        assert len(job_ids) == 1
        job_id = job_ids[0]

        abort_job(job_id)

        events_on_fs().notify_event("continue_reducer")

        op.track()

        partition_reduce_counter = get(
            op.get_path() + "/@progress/data_flow_graph/vertices/partition_reduce/job_counter"
        )

        assert partition_reduce_counter["aborted"]["total"] == 1
        assert partition_reduce_counter["pending"] == 0

    @authors("savrus")
    def test_query_reader_projection(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"a": "b", "c": "d"})

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_command="cat",
            reducer_command="cat",
            sort_by=["a"],
            spec={
                "input_query": "a",
                "input_schema": [{"name": "a", "type": "string"}],
            },
        )

        assert read_table("//tmp/t2") == [{"a": "b"}]

    @authors("savrus")
    def test_query_with_condition(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"a": i} for i in range(2)])

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_command="cat",
            reducer_command="cat",
            sort_by=["a"],
            spec={
                "input_query": "a where a > 0",
                "input_schema": [{"name": "a", "type": "int64"}],
            },
        )

        assert read_table("//tmp/t2") == [{"a": 1}]

    @authors("savrus", "psushin")
    def test_query_asterisk(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        rows = [{"a": 1, "b": 2, "c": 3}, {"b": 5, "c": 6}, {"a": 7, "c": 8}]
        write_table("//tmp/t1", rows)

        schema = [
            {"name": "z", "type": "int64"},
            {"name": "a", "type": "int64"},
            {"name": "y", "type": "int64"},
            {"name": "b", "type": "int64"},
            {"name": "x", "type": "int64"},
            {"name": "c", "type": "int64"},
            {"name": "u", "type": "int64"},
        ]

        for row in rows:
            for column in schema:
                if column["name"] not in row.keys():
                    row[column["name"]] = None

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_command="cat",
            reducer_command="cat",
            sort_by=["a"],
            spec={"input_query": "* where a > 0 or b > 0", "input_schema": schema},
        )

        assert_items_equal(read_table("//tmp/t2"), rows)

    @authors("babenko", "ignat", "klyachin")
    def test_bad_control_attributes(self):
        create("table", "//tmp/t1")
        write_table("//tmp/t1", {"foo": "bar"})
        create("table", "//tmp/t2")

        with raises_yt_error(".* control attribute is not supported by .* jobs in map-reduce operation"):
            map_reduce(
                mapper_command="cat",
                reducer_command="cat",
                in_="//tmp/t1",
                out="//tmp/t2",
                sort_by=["foo"],
                spec={"reduce_job_io": {"control_attributes": {"enable_row_index": "true"}}},
            )

    @authors("savrus")
    def test_schema_validation(self):
        create("table", "//tmp/input")
        create(
            "table",
            "//tmp/output",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64"},
                    {"name": "value", "type": "string"},
                ]
            },
        )

        for i in range(10):
            write_table("<append=true; sorted_by=[key]>//tmp/input", {"key": i, "value": "foo"})

        map_reduce(
            in_="//tmp/input",
            out="//tmp/output",
            sort_by="key",
            mapper_command="cat",
            reducer_command="cat",
        )

        assert get("//tmp/output/@schema_mode") == "strong"
        assert get("//tmp/output/@schema/@strict")
        assert_items_equal(read_table("//tmp/output"), [{"key": i, "value": "foo"} for i in range(10)])

        write_table("<sorted_by=[key]>//tmp/input", {"key": "1", "value": "foo"})

        with raises_yt_error("Invalid type"):
            map_reduce(
                in_="//tmp/input",
                out="//tmp/output",
                sort_by="key",
                mapper_command="cat",
                reducer_command="cat",
            )

    @authors("savrus")
    @with_push_based_shuffle()
    def test_computed_columns(self):
        create("table", "//tmp/t1")
        create(
            "table",
            "//tmp/t2",
            attributes={
                "schema": [
                    {"name": "k1", "type": "int64", "expression": "k2 * 2"},
                    {"name": "k2", "type": "int64"},
                ]
            },
        )

        write_table("//tmp/t1", [{"k2": i} for i in range(2)])

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            sort_by="k2",
            mapper_command="cat",
            reducer_command="cat",
        )

        assert get("//tmp/t2/@schema_mode") == "strong"
        assert read_table("//tmp/t2") == [{"k1": i * 2, "k2": i} for i in range(2)]

    @authors("klyachin", "coteeq")
    @pytest.mark.parametrize("ordered", [True, False])
    def test_map_reduce_job_size_adjuster_boost(self, ordered):
        skip_if_component_old(self.Env, (26, 2), "controller-agent")
        skip_if_old(self.Env, (25, 2), "No multiple_jobs in 25.1")

        create("table", "//tmp/t_input")
        # original_data should have at least 1Mb of data
        original_data = [{"index": "%05d" % i, "foo": "a" * 35000} for i in range(31)]
        for row in original_data:
            write_table("<append=true>//tmp/t_input", row, verbose=False)

        create("table", "//tmp/t_output")

        self._enable_multiple_jobs()

        map_reduce(
            in_="//tmp/t_input",
            out="//tmp/t_output",
            sort_by="lines",
            mapper_command="echo lines=`wc -l`",
            reducer_command="cat",
            spec={
                "ordered": ordered,
                "mapper": {"format": "dsv"},
                "map_job_io": {"table_writer": {"block_size": 1024}},
                "resource_limits": {"user_slots": 1},
                "job_testing_options": {
                    "fake_prepare_duration": 10000,
                },
                "enable_multiple_jobs_in_allocation": True,
            },
        )

        expected = [{"lines": str(2 ** i)} for i in range(5)]
        actual = read_table("//tmp/t_output")
        assert_items_equal(actual, expected)

    @authors("coteeq")
    @pytest.mark.timeout(300)
    def test_map_reduce_job_size_adjuster_sorted_merge(self):
        skip_if_component_old(self.Env, (26, 2), "controller-agent")

        create("table", "//tmp/t_input")
        original_data = [{"index": "%05d" % i, "foo": "a" * 35000} for i in range(15)]
        for row in original_data:
            write_table("<append=true>//tmp/t_input", row, verbose=False)

        create("table", "//tmp/t_output")

        self._enable_multiple_jobs()

        map_reduce(
            in_="//tmp/t_input",
            out="//tmp/t_output",
            reduce_by="index",
            mapper_command="cat",
            reducer_command="echo lines=`wc -l`",
            spec={
                "mapper": {"format": "dsv"},
                "reducer": {"format": "dsv"},
                "resource_limits": {"user_slots": 1},
                # Explicit map_job_count disables job_size_adjuster for map jobs.
                "map_job_count": 15,
                "data_size_per_sort_job": 36000,
                "partition_count": 1,
                "force_job_size_adjuster": True,
                "job_testing_options": {
                    "fake_prepare_duration": 10000,
                },
                "enable_multiple_jobs_in_allocation": True,
            },
        )

        # NB(coteeq): A little quirk of sorted job builder is that it checks for data weight too late.
        # So initially it will produce jobs with row counts [1, 2, 2, 2, 2, 2, 2, 2].
        # JobManager will then schedule fat jobs first, so we will schedule jobs starting from the second.
        # But this second job will not trigger enlargement, because the jobs are already too large.
        # So the job sizes will look like this (c means completed):
        # [1, 2, 2, 2, 2, 2, 2, 2]
        # [1, c, 2, 2, 2, 2, 2, 2]
        # [1, c, c, 4, 4, 2]
        # [1, c, c, c, 6]
        # [1, c, c, c, c]
        # [c, c, c, c, c]
        expected = [
            {"lines": "1"},
            {"lines": "2"},
            {"lines": "2"},
            {"lines": "4"},
            {"lines": "6"},
        ]
        actual = read_table("//tmp/t_output")
        assert_items_equal(actual, expected)

    @authors("max42")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending", None])
    @pytest.mark.parametrize("ordered", [False, True])
    def test_map_output_table(self, sort_order, ordered):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        create(
            "table",
            "//tmp/t_out_map",
            attributes={
                "schema": [
                    {
                        "name": "bypass_key",
                        "type": "int64",
                        "sort_order": sort_order,
                    }
                ]
            },
        )

        write_table("<append=%true>//tmp/t_in", [{"a": i} for i in range(10)])

        if sort_order == "descending":
            sort_by = [{"name": "shuffle_key", "sort_order": "descending"}]
        else:
            sort_by = [{"name": "shuffle_key", "sort_order": "ascending"}]
        map_reduce(
            in_="//tmp/t_in",
            out=["//tmp/t_out_map", "//tmp/t_out"],
            mapper_command="echo \"{bypass_key=$YT_JOB_INDEX}\" 1>&4; echo '{shuffle_key=23}'",
            reducer_command="cat",
            reduce_by=["shuffle_key"],
            sort_by=sort_by,
            spec={
                "mapper_output_table_count": 1,
                "max_failed_job_count": 1,
                "data_size_per_map_job": 1,
                "ordered": ordered,
            },
        )
        assert read_table("//tmp/t_out") == [{"shuffle_key": 23}] * 10
        assert len(read_table("//tmp/t_out_map")) == 10

    @authors("max42", "galtsev")
    def test_data_balancing(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        job_count = 20
        node_count = get("//sys/cluster_nodes/@count")
        write_table("//tmp/t1", [{"a": "x" * 10 ** 6} for i in range(job_count)])
        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            spec={
                "min_locality_input_data_weight": 1,
                "enable_partitioned_data_balancing": True,
                "data_size_per_map_job": 1,
                "mapper": {"format": "dsv"},
                "reducer": {"format": "dsv"},
            },
            sort_by=["cwd"],
            mapper_command="echo cwd=`pwd`",
            reducer_command="cat",
        )

        cnt = {}
        for row in read_table("//tmp/t2"):
            cnt[row["cwd"]] = cnt.get(row["cwd"], 0) + 1
        values = cnt.values()
        print_debug(values)
        assert max(values) <= 2 * job_count // node_count

    @authors("dakovalkov")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    @with_push_based_shuffle()
    def test_ordered_map_reduce(self, sort_order):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        for i in range(50):
            write_table("<append=%true>//tmp/t_in", [{"key": i}])
        map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            mapper_command="cat",
            reducer_command="cat",
            sort_by=[{"name": "key", "sort_order": sort_order}],
            map_job_count=1,
            ordered=True,
        )

        expected = read_table("//tmp/t_in")
        if sort_order == "descending":
            expected = expected[::-1]
        assert read_table("//tmp/t_out") == expected

    @authors("babenko")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    @with_push_based_shuffle()
    def test_commandless_user_job_spec(self, sort_order):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        for i in range(50):
            write_table("<append=%true>//tmp/t_in", [{"key": i}])
        map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reducer_command="cat",
            sort_by=[{"name": "key", "sort_order": sort_order}],
            spec={"mapper": {"cpu_limit": 1}, "reduce_combiner": {"cpu_limit": 1}},
        )

        assert_items_equal(read_table("//tmp/t_in"), read_table("//tmp/t_out"))

    @authors("faucct", "pogorelov")
    def test_user_job_spec_job_collective(self):
        skip_if_component_old(self.Env, (25, 3), "controller-agent")
        skip_if_component_old(self.Env, (25, 3), "node")

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        for i in range(50):
            write_table("<append=%true>//tmp/t_in", [{"key": i}])
        with pytest.raises(YtError, match="echo"):
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                mapper_command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then sleep infinity; else echo "{foo=bar}"; fi',
                reducer_command='cat',
                reduce_combiner_command='cat',
                sort_by=[{"name": "key", "sort_order": "ascending"}],
                spec={
                    "mapper": {"cpu_limit": 1, "collective_options": {"size": 2}, "close_stdout_if_unused": True},
                    "reducer": {"collective_options": {"size": 2}, "close_stdout_if_unused": True},
                    "reduce_combiner": {"cpu_limit": 1, "collective_options": {"size": 2}, "close_stdout_if_unused": True},
                    "force_reduce_combiners": True,
                },
            )
        with pytest.raises(YtError, match="echo"):
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                reducer_command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then sleep infinity; else echo "{foo=bar}"; fi',
                reduce_combiner_command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi',
                sort_by=[{"name": "key", "sort_order": "ascending"}],
                spec={
                    "mapper": {"cpu_limit": 1, "collective_options": {"size": 2}, "close_stdout_if_unused": True},
                    "reducer": {"collective_options": {"size": 2}, "close_stdout_if_unused": True},
                    "reduce_combiner": {"cpu_limit": 1, "collective_options": {"size": 2}, "close_stdout_if_unused": True},
                    "force_reduce_combiners": True,
                },
            )
        with pytest.raises(YtError, match="echo"):
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                reducer_command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi',
                reduce_combiner_command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then sleep infinity; else echo "{foo=bar}"; fi',
                sort_by=[{"name": "key", "sort_order": "ascending"}],
                spec={
                    "mapper": {"cpu_limit": 1, "collective_options": {"size": 2}, "close_stdout_if_unused": True},
                    "reducer": {"collective_options": {"size": 2}, "close_stdout_if_unused": True},
                    "reduce_combiner": {"cpu_limit": 1, "collective_options": {"size": 2}, "close_stdout_if_unused": True},
                    "force_reduce_combiners": True,
                },
            )
        map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reducer_command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi',
            reduce_combiner_command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi',
            sort_by=[{"name": "key", "sort_order": "ascending"}],
            spec={
                "mapper": {"cpu_limit": 1, "collective_options": {"size": 2}, "close_stdout_if_unused": True},
                "reducer": {"collective_options": {"size": 2}, "close_stdout_if_unused": True},
                "reduce_combiner": {"cpu_limit": 1, "collective_options": {"size": 2}, "close_stdout_if_unused": True},
                "force_reduce_combiners": True,
            },
        )

        assert_items_equal(read_table("//tmp/t_in"), read_table("//tmp/t_out"))

    @authors("max42")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_sampling(self, sort_order):
        create(
            "table",
            "//tmp/t1",
            attributes={
                "schema": [
                    {"name": "key", "type": "string"},
                    {"name": "value", "type": "string"},
                ]
            },
        )
        create("table", "//tmp/t2")  # This table is used for job counting.
        create("table", "//tmp/t3")  # This table will contain the cat'ed input.
        write_table(
            "//tmp/t1",
            [{"key": ("%02d" % (i // 100)), "value": "x" * 10 ** 2} for i in range(10000)],
            table_writer={"block_size": 1024},
        )

        sort_by = [{"name": "key", "sort_order": sort_order}]

        map_reduce(
            in_="//tmp/t1",
            out=["//tmp/t2", "//tmp/t3"],
            mapper_command="cat; echo '{a=1}' >&4",
            reducer_command="cat",
            sort_by=sort_by,
            spec={
                "sampling": {"sampling_rate": 0.5, "io_block_size": 10 ** 5},
                "mapper_output_table_count": 1,
            },
        )
        assert get("//tmp/t2/@row_count") == 1
        assert 0.25 * 10000 <= get("//tmp/t3/@row_count") <= 0.75 * 10000

        map_reduce(
            in_="//tmp/t1",
            out=["//tmp/t2", "//tmp/t3"],
            mapper_command="cat; echo '{a=1}' >&4",
            reducer_command="cat",
            sort_by=sort_by,
            spec={
                "sampling": {"sampling_rate": 0.5, "io_block_size": 10 ** 5},
                "map_job_count": 10,
                "mapper_output_table_count": 1,
            },
        )
        assert get("//tmp/t2/@row_count") > 1
        assert 0.25 * 10000 <= get("//tmp/t3/@row_count") <= 0.75 * 10000

        map_reduce(
            in_="//tmp/t1",
            out=["//tmp/t2", "//tmp/t3"],
            mapper_command="cat; echo '{a=1}' >&4",
            reducer_command="cat",
            sort_by=sort_by,
            spec={
                "sampling": {"sampling_rate": 1, "io_block_size": 10 ** 5},
                "map_job_count": 10,
                "mapper_output_table_count": 1,
            },
        )
        assert get("//tmp/t2/@row_count") > 1
        assert get("//tmp/t3/@row_count") == 10000

        map_reduce(
            in_="//tmp/t1",
            out=["//tmp/t2", "//tmp/t3"],
            mapper_command="cat; echo '{a=1}' >&4",
            reducer_command="cat",
            sort_by=sort_by,
            spec={
                "sampling": {"sampling_rate": 0.5, "io_block_size": 10 ** 5},
                "partition_count": 7,
                "max_partition_factor": 2,
                "map_job_count": 10,
                "mapper_output_table_count": 1,
            },
        )
        assert get("//tmp/t2/@row_count") > 1
        assert 0.25 * 10000 <= get("//tmp/t3/@row_count") <= 0.75 * 10000

    @authors("gritukan")
    @with_push_based_shuffle()
    def test_pivot_keys(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        create("table", "//tmp/t3")

        rows = [{"key": "%02d" % key} for key in range(50)]
        shuffle(rows)
        write_table("//tmp/t1", rows)

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_command="cat",
            reducer_command="cat",
            sort_by=["key"],
            spec={"pivot_keys": [["01"], ["43"]]},
        )

        assert_items_equal(read_table("//tmp/t2"), sorted_dicts(rows))
        chunk_ids = get("//tmp/t2/@chunk_ids")
        assert sorted([get("#" + chunk_id + "/@row_count") for chunk_id in chunk_ids]) == [1, 7, 42]

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t3",
            reducer_command="cat",
            sort_by=["key"],
            spec={"pivot_keys": [["01"], ["43"]]},
        )

        assert_items_equal(read_table("//tmp/t3"), sorted_dicts(rows))
        chunk_ids = get("//tmp/t3/@chunk_ids")
        assert sorted([get("#" + chunk_id + "/@row_count") for chunk_id in chunk_ids]) == [1, 7, 42]

    @authors("gritukan")
    @with_push_based_shuffle()
    def test_empty_pivot_key(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        create("table", "//tmp/t3")

        rows = [{"key": "%02d" % key} for key in range(50)]
        shuffle(rows)
        write_table("//tmp/t1", rows)

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_command="cat",
            reducer_command="cat",
            sort_by=["key"],
            spec={"pivot_keys": [[]]},
        )

        assert_items_equal(read_table("//tmp/t2"), sorted_dicts(rows))
        chunk_ids = get("//tmp/t2/@chunk_ids")
        assert sorted([get("#" + chunk_id + "/@row_count") for chunk_id in chunk_ids]) == [50]

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t3",
            reducer_command="cat",
            sort_by=["key"],
            spec={"pivot_keys": [[], ["25"]]},
        )

        assert_items_equal(read_table("//tmp/t3"), sorted_dicts(rows))
        chunk_ids = get("//tmp/t3/@chunk_ids")
        assert sorted([get("#" + chunk_id + "/@row_count") for chunk_id in chunk_ids]) == [25, 25]

    @authors("gritukan")
    def test_pivot_keys_incorrect_options(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")

        rows = [{"key": "%02d" % key} for key in range(50)]
        shuffle(rows)
        write_table("//tmp/t1", rows)

        with raises_yt_error("Pivot keys should form a strictly increasing sequence"):
            map_reduce(
                in_="//tmp/t1",
                out="//tmp/t2",
                mapper_command="cat",
                reducer_command="cat",
                sort_by=["key"],
                spec={"pivot_keys": [["73"], ["37"]]},
            )

        with raises_yt_error("Pivot key cannot be longer"):
            map_reduce(
                in_="//tmp/t1",
                out="//tmp/t2",
                mapper_command="cat",
                reducer_command="cat",
                sort_by=["key"],
                spec={"pivot_keys": [["37", 42], ["73", 10]]},
            )

    @authors("gritukan")
    def test_pivot_keys_with_hierarchical_partitions(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")

        rows = [{"key": "%02d" % key} for key in range(50)]
        shuffle(rows)
        write_table("//tmp/t1", rows)

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_command="cat",
            reducer_command="cat",
            sort_by=["key"],
            spec={"pivot_keys": [["01"], ["22"], ["43"]], "max_partition_factor": 2},
        )
        assert_items_equal(read_table("//tmp/t2"), sorted_dicts(rows))
        chunk_ids = get("//tmp/t2/@chunk_ids")
        assert sorted([get("#" + chunk_id + "/@row_count") for chunk_id in chunk_ids]) == [1, 7, 21, 21]

    @authors("gritukan")
    @with_push_based_shuffle()
    def test_pivot_keys_descending(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        create("table", "//tmp/t3")

        rows = [{"key": "%02d" % key} for key in range(50)]
        shuffle(rows)
        write_table("//tmp/t1", rows)

        sort_by = [{"name": "key", "sort_order": "descending"}]
        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_command="cat",
            reducer_command="cat",
            sort_by=sort_by,
            spec={"pivot_keys": [["43"], ["01"]]},
        )

        assert_items_equal(read_table("//tmp/t2"), sorted_dicts(rows))
        chunk_ids = get("//tmp/t2/@chunk_ids")
        # Partitions are (+oo, 43), [43, 01), [01, -oo).
        assert sorted([get("#" + chunk_id + "/@row_count") for chunk_id in chunk_ids]) == [2, 6, 42]

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t3",
            reducer_command="cat",
            sort_by=sort_by,
            spec={"pivot_keys": [["43"], ["01"]]},
        )

        assert_items_equal(read_table("//tmp/t3"), sorted_dicts(rows))
        chunk_ids = get("//tmp/t3/@chunk_ids")
        # Partitions are (+oo, 43), [43, 01), [01, -oo).
        assert sorted([get("#" + chunk_id + "/@row_count") for chunk_id in chunk_ids]) == [2, 6, 42]

    @authors("levysotsky")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_intermediate_schema(self, sort_order):
        schema = [
            {"name": "a", "type_v3": "int64", "sort_order": sort_order},
            {
                "name": "struct",
                "type_v3": struct_type(
                    [
                        ("a", "int64"),
                        ("b", "string"),
                        ("c", "bool"),
                    ]
                ),
            },
        ]
        output_schema = [
            {"name": "a", "type_v3": "int64"},
            {
                "name": "struct",
                "type_v3": struct_type(
                    [
                        ("a", "int64"),
                        ("b", "string"),
                        ("c", "bool"),
                    ]
                ),
            },
        ]

        create("table", "//tmp/t1")
        create("table", "//tmp/t2", attributes={"schema": output_schema})

        rows = [{"a": i, "b": str(i) * 3} for i in range(50)]
        write_table("//tmp/t1", rows)

        mapper = b"""
import sys, json
for l in sys.stdin:
    row = json.loads(l)
    a, b = row["a"], row["b"]
    sys.stdout.write(json.dumps({"a": a, "struct": {"a": a, "b": b, "c": True}}))
"""
        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper)

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_file=["//tmp/mapper.py"],
            mapper_command="python3 mapper.py",
            reducer_command="cat",
            reduce_combiner_command="cat",
            sort_by=[{"name": "a", "sort_order": sort_order}],
            spec={
                "mapper": {
                    "output_streams": [
                        {"schema": schema},
                    ],
                    "format": "json",
                },
                "reducer": {"format": "json"},
                "reduce_combiner": {
                    "format": "json",
                },
                "max_failed_job_count": 1,
                "force_reduce_combiners": True,
            },
        )

        result_rows = read_table("//tmp/t2")
        expected_rows = [{"a": r["a"], "struct": {"a": r["a"], "b": r["b"], "c": True}} for r in rows]
        assert sorted_dicts(expected_rows) == sorted_dicts(result_rows)

    @authors("ermolovd")
    def test_intermediate_schema_mapper_side_output(self):
        schema = [
            make_column("a", "int64", sort_order="ascending"),
            make_column("struct", struct_type([("a", "int64"), ("b", "string"), ("c", "bool")])),
        ]
        reducer_output_schema = [
            make_column("a", "int64"),
            make_column("struct", struct_type([("a", "int64"), ("b", "string"), ("c", "bool")])),
        ]

        create("table", "//tmp/input")
        create("table", "//tmp/reducer_output", attributes={"schema": reducer_output_schema})
        create("table", "//tmp/mapper_output")

        rows = [{"a": i, "b": str(i) * 3} for i in range(50)]
        write_table("//tmp/input", rows)

        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", b"""
import json, os, sys
for l in sys.stdin:
    row = json.loads(l)
    a, b = row["a"], row["b"]

    intermediate_row = json.dumps({"a": a, "struct": {"a": a, "b": b, "c": True}})
    sys.stdout.write(intermediate_row + "\\n")

    mapper_side_out_row = json.dumps({"b": b})
    os.write(4, mapper_side_out_row.encode("utf-8") + b"\\n")
""")

        map_reduce(
            in_="//tmp/input",
            out=["//tmp/mapper_output", "//tmp/reducer_output"],
            mapper_file=["//tmp/mapper.py"],
            mapper_command="python3 mapper.py",
            reducer_command="cat",
            reduce_by=["a"],
            spec={
                "mapper": {
                    "output_streams": [
                        {"schema": schema},
                        {"schema": [make_column("b", "string")]},
                    ],
                    "format": "json",
                },
                "reducer": {"format": "json"},
                "max_failed_job_count": 1,
                "mapper_output_table_count": 1,
            },
        )

        reducer_actual_rows = read_table("//tmp/reducer_output")
        reducer_expected_rows = [{"a": r["a"], "struct": {"a": r["a"], "b": r["b"], "c": True}} for r in rows]
        assert sorted_dicts(reducer_expected_rows) == sorted_dicts(reducer_actual_rows)

        mapper_actual_rows = read_table("//tmp/mapper_output")

        mapper_expected_rows = [{"b": r["b"]} for r in rows]
        assert mapper_expected_rows == mapper_actual_rows

    @authors("ermolovd")
    def test_intermediate_schema_column_filter(self):
        schema = [
            make_column("key", "string"),
            make_column("value1", "string"),
            make_column("value2", "string"),
        ]

        create("table", "//tmp/input", attributes={"schema": schema})
        create("table", "//tmp/output")

        rows = [{"key": "1", "value1": "one_1", "value2": "one_2"}]
        write_table("//tmp/input", rows)

        map_reduce(
            in_="//tmp/input{key,value1}",
            out=["//tmp/output"],
            reducer_command="cat",
            reduce_by=["key"],
            spec={
                "reducer": {
                    "format": "json",
                    "enable_input_table_index": True,
                },
            },
        )

        reducer_actual_rows = read_table("//tmp/output")
        assert sorted_dicts([{"key": "1", "value1": "one_1"}]) == sorted_dicts(reducer_actual_rows)

    @authors("levysotsky")
    @with_push_based_shuffle()
    def test_single_intermediate_schema_trivial_mapper(self):
        input_schema = output_schema = [
            {"name": "a", "type_v3": "int64"},
            {
                "name": "struct",
                "type_v3": struct_type(
                    [
                        ("a", "int64"),
                        ("b", "string"),
                    ]
                ),
            },
        ]

        create("table", "//tmp/in", attributes={"schema": input_schema})
        create("table", "//tmp/out", attributes={"schema": output_schema})

        row_count = 5
        rows = [{"a": i, "struct": {"a": i ** 2, "b": str(i) * 3}} for i in range(row_count)]
        write_table("//tmp/in", rows)

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", self.DROP_TABLE_INDEX_REDUCER)

        map_reduce(
            in_=["//tmp/in"],
            out="//tmp/out",
            reducer_file=["//tmp/reducer.py"],
            reducer_command="python3 reducer.py",
            sort_by=[{"name": "a", "sort_order": "ascending"}],
            spec={
                "partition_count": 1,
                "data_size_per_map_job": 1,
                "data_size_per_sort_job": 1,
                "resource_limits": {"user_slots": 1},
                "reducer": {
                    "format": "json",
                },
                "max_failed_job_count": 1,
            },
        )

        result_rows = read_table("//tmp/out")
        expected_rows = rows
        assert sorted_dicts(result_rows) == sorted_dicts(expected_rows)

    @authors("levysotsky")
    @pytest.mark.parametrize("with_intermediate_sort", [True, False])
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_several_intermediate_schemas_trivial_mapper(self, sort_order, with_intermediate_sort):
        first_schema = [
            {"name": "a", "type_v3": "int64", "sort_order": sort_order},
            {
                "name": "struct",
                "type_v3": struct_type(
                    [
                        ("a", "int64"),
                        ("b", "string"),
                    ]
                ),
            },
        ]
        second_schema = [
            {"name": "a", "type_v3": "int64", "sort_order": sort_order},
            {
                "name": "struct1",
                "type_v3": struct_type(
                    [
                        ("a1", "int64"),
                    ]
                ),
            },
        ]
        output_schema = [
            {"name": "a", "type_v3": "int64"},
            {
                "name": "struct2",
                "type_v3": struct_type(
                    [
                        ("a2", "int64"),
                        ("b2", "string"),
                    ]
                ),
            },
        ]

        create("table", "//tmp/in1", attributes={"schema": first_schema})
        create("table", "//tmp/in2", attributes={"schema": second_schema})
        create("table", "//tmp/out", attributes={"schema": output_schema})

        row_count = 5
        rows1 = [{"a": i, "struct": {"a": i ** 2, "b": str(i) * 3}} for i in range(row_count)]
        if sort_order == "descending":
            rows1 = rows1[::-1]
        write_table("//tmp/in1", rows1)
        rows2 = [{"a": i, "struct1": {"a1": i ** 3}} for i in range(row_count)]
        if sort_order == "descending":
            rows2 = rows2[::-1]
        write_table("//tmp/in2", rows2)

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", self.TWO_INPUT_SCHEMAFUL_REDUCER)

        spec = {
            "reducer": {"format": "json"},
            "max_failed_job_count": 1,
        }

        if with_intermediate_sort:
            spec.update({
                "partition_job_count": 10,
                "partition_count": 10,
                "max_partition_factor": 4,
                "data_weight_per_sort_job": 1,
                "data_size_per_sort_job": 1,
                "data_weight_per_intermediate_partition_job": 10,
                "partition_job_io": {
                    "table_writer": {
                        "desired_chunk_size": 1,
                        "block_size": 1024,
                    }
                },
            })

        map_reduce(
            in_=["//tmp/in1", "//tmp/in2"],
            out="//tmp/out",
            reducer_file=["//tmp/reducer.py"],
            reducer_command="python3 reducer.py",
            sort_by=[{"name": "a", "sort_order": sort_order}],
            spec=spec,
        )

        result_rows = read_table("//tmp/out")
        expected_rows = []
        for a in range(row_count):
            row = {"a": a, "struct2": {"a2": a ** 2 + a ** 3, "b2": 3 * str(a)}}
            expected_rows.append(row)
        assert sorted_dicts(expected_rows) == sorted_dicts(result_rows)

    @authors("levysotsky")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_several_intermediate_schemas_trivial_mapper_type_casting(self, sort_order):
        input_schemas = [
            [
                {"name": "a", "type_v3": "int64"},
                {
                    "name": "b",
                    "type_v3": struct_type(
                        [
                            ("x", "int64"),
                            ("y", optional_type("string")),
                        ]
                    ),
                },
            ],
            [
                {"name": "a", "type_v3": optional_type("int64")},
                {
                    "name": "b",
                    "type_v3": struct_type(
                        [
                            ("x", "int64"),
                        ]
                    ),
                },
            ],
            [
                {"name": "a", "type_v3": "int32"},
                {
                    "name": "b",
                    "type_v3": optional_type(struct_type(
                        [
                            ("x", optional_type("int64")),
                            ("y", optional_type("string")),
                            ("z", optional_type("int64")),
                        ]
                    )),
                },
            ],
        ]

        output_schema = [
            {"name": "a", "type_v3": optional_type("int64")},
            {
                "name": "b",
                "type_v3": optional_type(struct_type(
                    [
                        ("x", optional_type("int64")),
                        ("y", optional_type("string")),
                        ("z", optional_type("int64")),
                    ]
                )),
            },
        ]

        input_paths = ["//tmp/in_{}".format(i) for i in range(len(input_schemas))]
        for path, schema in zip(input_paths, input_schemas):
            create("table", path, attributes={"schema": schema})

        create("table", "//tmp/out", attributes={"schema": output_schema})

        row_count = 50
        all_rows = [[] for _ in input_schemas]
        rows0, rows1, rows2 = all_rows
        for i in range(row_count):
            rows0.append({
                "a": i,
                "b": {"x": i ** 2, "y": str(i) * 3 if i % 2 == 0 else None},
            })
            rows1.append({
                "a": row_count + i,
                "b": {"x": i ** 2},
            })
            rows2.append({
                "a": 2 * row_count + i,
                "b": {"x": i ** 2, "y": str(i) * 3 if i % 2 == 0 else None, "z": None}
            })
        for i, rows in enumerate(all_rows):
            write_table("//tmp/in_{}".format(i), rows)

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", self.DROP_TABLE_INDEX_REDUCER)

        map_reduce(
            in_=input_paths,
            out="//tmp/out",
            reducer_file=["//tmp/reducer.py"],
            reducer_command="python3 reducer.py",
            sort_by=[
                {"name": "a", "sort_order": sort_order},
                {"name": "b", "sort_order": sort_order},
            ],
            spec={
                "reducer": {"format": "json"},
                "max_failed_job_count": 1,
            },
        )

        result_rows = list(read_table("//tmp/out"))
        assert len(result_rows) == row_count * len(input_schemas)
        assert sorted([r["a"] for r in result_rows]) == list(range(row_count * len(input_schemas)))

    @authors("aleexfi")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    @pytest.mark.parametrize(
        "method",
        [
            "map_reduce",
            "map_reduce_1p",
            "map_reduce_with_hierarchical_partitions",
            "ordered_map_reduce",
        ],
    )
    def test_several_intermediate_schemas_passing(self, sort_order, method):
        first_schema = [
            {"name": "a", "type_v3": "int64", "sort_order": sort_order},
            {
                "name": "struct",
                "type_v3": struct_type(
                    [
                        ("a", "int64"),
                        ("b", "string"),
                    ]
                ),
            },
        ]
        second_schema = [
            {"name": "a", "type_v3": "int64", "sort_order": sort_order},
            {
                "name": "struct1",
                "type_v3": struct_type(
                    [
                        ("a1", "int64"),
                    ]
                ),
            },
        ]
        output_schema = [
            {"name": "a", "type_v3": "int64"},
            {
                "name": "struct2",
                "type_v3": struct_type(
                    [
                        ("a2", "int64"),
                        ("b2", "string"),
                    ]
                ),
            },
        ]

        create("table", "//tmp/t1")
        create("table", "//tmp/t2", attributes={"schema": output_schema})

        row_count = 50
        rows = [{"a": i, "b": str(i) * 3} for i in range(row_count)]
        write_table("//tmp/t1", rows)

        mapper = b"""
import os, sys, json
for l in sys.stdin:
    row = json.loads(l)
    a, b = row["a"], row["b"]
    if a % 2 == 0:
        out_row = {"a": a // 2, "struct": row}
        os.write(1, json.dumps(out_row).encode() + b"\\n")
    else:
        out_row = {"a": a // 2, "struct1": {"a1": a - 1}}
        os.write(4, json.dumps(out_row).encode() + b"\\n")
"""
        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper)

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", self.TWO_INPUT_SCHEMAFUL_REDUCER)

        if method == "map_reduce":
            map_reduce(
                in_="//tmp/t1",
                out="//tmp/t2",
                mapper_file=["//tmp/mapper.py"],
                mapper_command="python3 mapper.py",
                reducer_file=["//tmp/reducer.py"],
                reducer_command="python3 reducer.py",
                sort_by=[{"name": "a", "sort_order": sort_order}],
                spec={
                    "mapper": {
                        "output_streams": [
                            {"schema": first_schema},
                            {"schema": second_schema},
                        ],
                        "format": "json",
                    },
                    "reducer": {"format": "json"},
                    "max_failed_job_count": 1,
                    "time_limit": 60000,
                },
            )
        elif method == "map_reduce_1p":
            map_reduce(
                in_="//tmp/t1",
                out="//tmp/t2",
                mapper_file=["//tmp/mapper.py"],
                mapper_command="python3 mapper.py",
                reducer_file=["//tmp/reducer.py"],
                reducer_command="python3 reducer.py",
                sort_by=[{"name": "a", "sort_order": sort_order}],
                spec={
                    "partition_count": 1,
                    "mapper": {
                        "output_streams": [
                            {"schema": first_schema},
                            {"schema": second_schema},
                        ],
                        "format": "json",
                    },
                    "reducer": {"format": "json"},
                    "max_failed_job_count": 1,
                    "time_limit": 60000,
                },
            )
        elif method == "ordered_map_reduce":
            map_reduce(
                in_="//tmp/t1",
                out="//tmp/t2",
                mapper_file=["//tmp/mapper.py"],
                mapper_command="python3 mapper.py",
                reducer_file=["//tmp/reducer.py"],
                reducer_command="python3 reducer.py",
                sort_by=[{"name": "a", "sort_order": sort_order}],
                spec={
                    "partition_count": 2,
                    "map_job_count": 2,
                    "data_size_per_sort_job": 10,
                    "ordered": True,
                    "mapper": {
                        "output_streams": [
                            {"schema": first_schema},
                            {"schema": second_schema},
                        ],
                        "format": "json",
                    },
                    "reducer": {"format": "json"},
                    "max_failed_job_count": 1,
                    "time_limit": 60000,
                },
            )
        elif method == "map_reduce_with_hierarchical_partitions":
            map_reduce(
                in_="//tmp/t1",
                out="//tmp/t2",
                mapper_file=["//tmp/mapper.py"],
                mapper_command="python3 mapper.py",
                reducer_file=["//tmp/reducer.py"],
                reducer_command="python3 reducer.py",
                sort_by=[{"name": "a", "sort_order": sort_order}],
                spec={
                    "partition_count": 7,
                    "max_partition_factor": 2,
                    "map_job_count": 2,
                    "data_size_per_sort_job": 10,
                    "mapper": {
                        "output_streams": [
                            {"schema": first_schema},
                            {"schema": second_schema},
                        ],
                        "format": "json",
                    },
                    "reducer": {"format": "json"},
                    "max_failed_job_count": 1,
                    "time_limit": 60000,
                },
            )
        else:
            assert False

        result_rows = read_table("//tmp/t2")
        expected_rows = []
        for a in range(row_count // 2):
            row = {"a": a, "struct2": {"a2": 4 * a, "b2": 3 * str(2 * a)}}
            expected_rows.append(row)
        assert sorted_dicts(expected_rows) == sorted_dicts(result_rows)

    @authors("levysotsky")
    @pytest.mark.parametrize("cat_combiner", [False, True])
    @pytest.mark.xfail(reason="several streams with combiner are not currently supported")
    def test_several_intermediate_schemas_with_combiner(self, cat_combiner):
        first_schema = [
            {"name": "a", "type_v3": "int64", "sort_order": "ascending"},
            {
                "name": "struct",
                "type_v3": struct_type(
                    [
                        ("a", "int64"),
                        ("b", "string"),
                    ]
                ),
            },
        ]
        second_schema = [
            {"name": "a", "type_v3": "int64", "sort_order": "ascending"},
            {
                "name": "struct1",
                "type_v3": struct_type(
                    [
                        ("a1", "int64"),
                    ]
                ),
            },
        ]
        output_schema = [
            {"name": "a", "type_v3": "int64"},
            {
                "name": "struct2",
                "type_v3": struct_type(
                    [
                        ("a2", "int64"),
                        ("b2", "string"),
                    ]
                ),
            },
        ]

        create("table", "//tmp/t1")
        create("table", "//tmp/t2", attributes={"schema": output_schema})

        row_count = 50
        rows = [{"a": i, "b": str(i) * 3} for i in range(row_count)]
        write_table("//tmp/t1", rows)

        mapper = b"""
import os, sys, json
for l in sys.stdin:
    row = json.loads(l)
    a, b = row["a"], row["b"]
    if a % 2 == 0:
        out_row = {"a": a // 2, "struct": row}
        os.write(1, json.dumps(out_row).encode() + b"\\n")
    else:
        out_row = {"a": a // 2, "struct1": {"a1": a - 1}}
        os.write(4, json.dumps(out_row).encode() + b"\\n")
"""
        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper)

        reduce_combiner = b"""
import os, sys, json
table_index = 0
for l in sys.stdin:
    row = json.loads(l)
    if "$attributes" in row:
        assert row["$value"] is None
        table_index = row["$attributes"]["table_index"]
        continue
    if table_index == 0:
        row["struct"]["b"] += "_after_combiner"
    else:
        assert table_index == 1
        row["struct1"]["a1"] += 100
    os.write(table_index * 3 + 1, json.dumps(row).encode())
"""
        create("file", "//tmp/reduce_combiner.py")
        write_file("//tmp/reduce_combiner.py", reduce_combiner)

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", self.TWO_INPUT_SCHEMAFUL_REDUCER)

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_file=["//tmp/mapper.py"],
            mapper_command="python3 mapper.py",
            reduce_combiner_file=["//tmp/reduce_combiner.py"],
            reduce_combiner_command="cat" if cat_combiner else "python3 reduce_combiner.py",
            reducer_file=["//tmp/reducer.py"],
            reducer_command="python3 reducer.py",
            sort_by=["a"],
            spec={
                "mapper": {
                    "output_streams": [
                        {"schema": first_schema},
                        {"schema": second_schema},
                    ],
                    "format": "json",
                },
                "reducer": {"format": "json"},
                "reduce_combiner": {"format": "json"},
                "force_reduce_combiners": True,
                "max_failed_job_count": 1,
            },
        )

        result_rows = read_table("//tmp/t2")
        expected_rows = []
        for a in range(row_count // 2):
            if cat_combiner:
                row = {"a": a, "struct2": {"a2": 4 * a, "b2": 3 * str(2 * a)}}
            else:
                row = {
                    "a": a,
                    "struct2": {
                        "a2": 4 * a + 100,
                        "b2": 3 * str(2 * a) + "_after_combiner",
                    },
                }
            expected_rows.append(row)
        assert sorted_dicts(expected_rows) == sorted_dicts(result_rows)

    @authors("levysotsky")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_identical_intermediate_schemas(self, sort_order):
        schema = [
            {"name": "a", "type_v3": "int64", "sort_order": sort_order},
            {
                "name": "struct",
                "type_v3": struct_type(
                    [
                        ("a", "int64"),
                        ("b", "string"),
                    ]
                ),
            },
        ]
        output_schema = [
            {"name": "a", "type_v3": "int64"},
            {
                "name": "struct2",
                "type_v3": struct_type(
                    [
                        ("a2", "int64"),
                        ("b2", "string"),
                    ]
                ),
            },
        ]

        create("table", "//tmp/t1")
        create("table", "//tmp/t2", attributes={"schema": output_schema})

        row_count = 50
        rows = [{"a": i, "b": str(i) * 3} for i in range(row_count)]
        write_table("//tmp/t1", rows)

        mapper = b"""
import os, sys, json
for l in sys.stdin:
    row = json.loads(l)
    a, b = row["a"], row["b"]
    out_row = {"a": a, "struct": {"a": a**2, "b": str(a) * 3}}
    os.write(1, json.dumps(out_row).encode() + b"\\n")
    out_row = {"a": a, "struct": {"a": a**3, "b": str(a) * 5}}
    os.write(4, json.dumps(out_row).encode() + b"\\n")
"""
        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper)

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", self.TWO_INPUT_SCHEMAFUL_REDUCER_IDENTICAL_SCHEMAS)

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_file=["//tmp/mapper.py"],
            mapper_command="python3 mapper.py",
            reducer_file=["//tmp/reducer.py"],
            reducer_command="python3 reducer.py",
            sort_by=[{"name": "a", "sort_order": sort_order}],
            spec={
                "mapper": {
                    "output_streams": [
                        {"schema": schema},
                        {"schema": schema},
                    ],
                    "format": "json",
                },
                "reducer": {"format": "json"},
                "max_failed_job_count": 1,
            },
        )

        result_rows = read_table("//tmp/t2")
        expected_rows = []
        for a in range(row_count):
            row = {"a": a, "struct2": {"a2": a ** 2 + a ** 3, "b2": 3 * str(a)}}
            expected_rows.append(row)
        assert sorted_dicts(expected_rows) == sorted_dicts(result_rows)

    @authors("levysotsky")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_identical_intermediate_schemas_trivial_mapper(self, sort_order):
        input_schema = [
            {"name": "a", "type_v3": "int64", "sort_order": sort_order},
            {
                "name": "struct",
                "type_v3": struct_type(
                    [
                        ("a", "int64"),
                        ("b", "string"),
                    ]
                ),
            },
        ]
        output_schema = [
            {"name": "a", "type_v3": "int64"},
            {
                "name": "struct2",
                "type_v3": struct_type(
                    [
                        ("a2", "int64"),
                        ("b2", "string"),
                    ]
                ),
            },
        ]

        create("table", "//tmp/in1", attributes={"schema": input_schema})
        create("table", "//tmp/in2", attributes={"schema": input_schema})
        create("table", "//tmp/out", attributes={"schema": output_schema})

        row_count = 50
        rows1 = [{"a": i, "struct": {"a": i ** 2, "b": str(i) * 3}} for i in range(row_count)]
        if sort_order == "descending":
            rows1 = rows1[::-1]
        write_table("//tmp/in1", rows1)
        rows2 = [{"a": i, "struct": {"a": i ** 3, "b": str(i) * 5}} for i in range(row_count)]
        if sort_order == "descending":
            rows2 = rows2[::-1]
        write_table("//tmp/in2", rows2)

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", self.TWO_INPUT_SCHEMAFUL_REDUCER_IDENTICAL_SCHEMAS)

        map_reduce(
            in_=["//tmp/in1", "//tmp/in2"],
            out="//tmp/out",
            reducer_file=["//tmp/reducer.py"],
            reducer_command="python3 reducer.py",
            sort_by=[{"name": "a", "sort_order": sort_order}],
            spec={
                "reducer": {"format": "json"},
                "max_failed_job_count": 1,
            },
        )

        result_rows = read_table("//tmp/out")
        expected_rows = []
        for a in range(row_count):
            row = {"a": a, "struct2": {"a2": a ** 2 + a ** 3, "b2": 3 * str(a)}}
            expected_rows.append(row)
        assert sorted_dicts(expected_rows) == sorted_dicts(result_rows)

    @authors("levysotsky")
    def test_several_intermediate_schemas_composite_in_key(self):
        key_columns = [
            {
                "name": "key1",
                "type_v3": tuple_type(["int64", "string"]),
                "sort_order": "ascending",
            },
            {"name": "key2", "type_v3": list_type("int64"), "sort_order": "ascending"},
            {"name": "key3", "type_v3": "string", "sort_order": "ascending"},
        ]
        first_schema = key_columns + [
            {
                "name": "struct",
                "type_v3": struct_type(
                    [
                        ("a", "int64"),
                        ("b", "string"),
                    ]
                ),
            },
        ]
        second_schema = key_columns + [
            {
                "name": "struct1",
                "type_v3": struct_type(
                    [
                        ("a1", "int64"),
                        ("list1", list_type("int64")),
                    ]
                ),
            },
        ]
        output_schema = [
            {"name": "key1", "type_v3": tuple_type(["int64", "string"])},
            {
                "name": "struct2",
                "type_v3": struct_type(
                    [
                        ("a2", "int64"),
                        ("b2", "string"),
                        ("list2", list_type("int64")),
                    ]
                ),
            },
        ]

        create("table", "//tmp/t1")
        create("table", "//tmp/t2", attributes={"schema": output_schema})

        row_count = 50
        rows = [{"a": i} for i in range(row_count)]
        write_table("//tmp/t1", rows)

        mapper = """
import os, sys, json
row_count = {row_count}
for l in sys.stdin:
    a = json.loads(l)["a"]
    key = {{
        "key1": [(row_count - a - 1) // 10, str(a)],
        "key2": [a] * (a // 10),
        "key3": str(a) * 3,
    }}
    out_row_1 = {{
        "struct": {{
            "a": a,
            "b": str(a) * 3,
        }},
    }}
    out_row_1.update(key)
    os.write(1, json.dumps(out_row_1).encode() + b"\\n")
    out_row_2 = {{
        "struct1": {{
            "a1": a,
            "list1": [a] * (a // 10),
        }},
    }}
    out_row_2.update(key)
    os.write(4, json.dumps(out_row_2).encode() + b"\\n")
"""
        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper.format(row_count=row_count).encode())

        reducer = b"""
import os, sys, json
table_index = 0
rows_got = 0
for l in sys.stdin:
    row = json.loads(l)
    if "$attributes" in row:
        assert row["$value"] is None
        table_index = row["$attributes"]["table_index"]
        continue
    if rows_got == 0:
        key2_sum = 0
    key2_sum += sum(row["key2"])
    if table_index == 0:
        b = row["struct"]["b"]
    else:
        assert table_index == 1
        list2 = row["struct1"]["list1"]
    rows_got += 1
    if rows_got == 2:
        out_row = {
            "key1": row["key1"],
            "struct2": {
                "a2": key2_sum,
                "b2": b,
                "list2": list2,
            },
        }
        sys.stdout.write(json.dumps(out_row) + "\\n")
        rows_got = 0
"""

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", reducer)

        map_reduce(
            in_="//tmp/t1",
            out="//tmp/t2",
            mapper_file=["//tmp/mapper.py"],
            mapper_command="python3 mapper.py",
            reducer_file=["//tmp/reducer.py"],
            reducer_command="python3 reducer.py",
            sort_by=["key1", "key2", "key3"],
            spec={
                "mapper": {
                    "output_streams": [
                        {"schema": first_schema},
                        {"schema": second_schema},
                    ],
                    "format": "json",
                },
                "reducer": {"format": "json"},
                "max_failed_job_count": 1,
            },
        )

        result_rows = read_table("//tmp/t2")
        expected_rows = []
        for a in range(row_count):
            row = {
                "key1": [(row_count - a - 1) // 10, str(a)],
                "struct2": {
                    "a2": 2 * a * (a // 10),
                    "b2": str(a) * 3,
                    "list2": [a] * (a // 10),
                },
            }
            expected_rows.append(row)
        assert sorted_dicts(expected_rows) == sorted_dicts(result_rows)

    @authors("levysotsky")
    def test_distinct_intermediate_schemas_trivial_mapper_json(self):
        first_schema = [
            {"name": "key1", "type_v3": tuple_type(["int64", "string"])},
            {"name": "key3", "type_v3": "string"},
            {
                "name": "struct",
                "type_v3": struct_type(
                    [
                        ("a", "int64"),
                        ("b", "string"),
                    ]
                ),
            },
        ]
        second_schema = [
            {"name": "key2", "type_v3": list_type("int64")},
            {"name": "key3", "type_v3": "string"},
            {
                "name": "struct1",
                "type_v3": struct_type(
                    [
                        ("a1", "int64"),
                        ("list1", list_type("int64")),
                    ]
                ),
            },
        ]
        output_schema = [
            {"name": "key1", "type_v3": tuple_type(["int64", "string"])},
            {
                "name": "struct2",
                "type_v3": struct_type(
                    [
                        ("a2", "int64"),
                        ("b2", "string"),
                        ("list2", list_type("int64")),
                    ]
                ),
            },
        ]

        create("table", "//tmp/in1", attributes={"schema": first_schema})
        create("table", "//tmp/in2", attributes={"schema": second_schema})
        create("table", "//tmp/out", attributes={"schema": output_schema})

        row_count = 50
        first_rows = [
            {
                "key1": [(row_count - a - 1) // 10, str(a)],
                "key3": str(a) * 3,
                "struct": {
                    "a": a,
                    "b": str(a) * 3,
                },
            }
            for a in range(row_count)
        ]
        shuffle(first_rows)
        write_table("//tmp/in1", first_rows)
        second_rows = [
            {
                "key2": [a] * (a // 10),
                "key3": str(a) * 3,
                "struct1": {
                    "a1": a,
                    "list1": [a] * (a // 10),
                },
            }
            for a in range(row_count)
        ]
        shuffle(second_rows)
        write_table("//tmp/in2", second_rows)

        reducer = b"""
import os, sys, json
key2_sum = 0
list2 = []
first_batch_sent = False
for l in sys.stdin:
    row = json.loads(l)
    if "$attributes" in row:
        assert row["$value"] is None
        table_index = row["$attributes"]["table_index"]
        continue
    if row.get("key1") is None:
        assert table_index == 1
        list2 += row["struct1"]["list1"]
        key2_sum += sum(row["key2"])
    else:
        if not first_batch_sent:
            out_row = {
                "key1": [-111, "-111"],
                "struct2": {
                    "a2": key2_sum,
                    "b2": "nothing",
                    "list2": list2,
                },
            }
            sys.stdout.write(json.dumps(out_row) + "\\n")
            first_batch_sent = True
        b = row["struct"]["b"]
        assert table_index == 0
        out_row = {
            "key1": row.get("key1"),
            "struct2": {
                "a2": 0,
                "b2": b,
                "list2": [],
            },
        }
        sys.stdout.write(json.dumps(out_row) + "\\n")
"""
        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", reducer)

        map_reduce(
            in_=["//tmp/in1", "//tmp/in2"],
            out="//tmp/out",
            reducer_file=["//tmp/reducer.py"],
            reducer_command="python3 reducer.py",
            sort_by=["key1", "key2", "key3"],
            spec={
                "reducer": {"format": "json"},
                "max_failed_job_count": 1,
            },
        )

        result_rows = read_table("//tmp/out")
        expected_rows = []
        for a in range(row_count):
            row_1 = {
                "key1": [(row_count - a - 1) // 10, str(a)],
                "struct2": {
                    "a2": 0,
                    "b2": str(a) * 3,
                    "list2": [],
                },
            }
            expected_rows.append(row_1)
        row_2 = {
            "key1": [-111, "-111"],
            "struct2": {
                "a2": sum(a * (a // 10) for a in range(row_count)),
                "b2": "nothing",
                "list2": sum(([a] * (a // 10) for a in range(row_count)), []),
            },
        }
        expected_rows.append(row_2)
        assert sorted_dicts(expected_rows) == sorted_dicts(result_rows)

    @authors("levysotsky")
    def test_wrong_intermediate_schemas(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")

        rows = [{"a": i, "b": str(i) * 3} for i in range(50)]
        write_table("//tmp/t1", rows)

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", self.DROP_TABLE_INDEX_REDUCER)

        def run(sort_by, schemas):
            map_reduce(
                in_="//tmp/t1",
                out="//tmp/t2",
                mapper_command="cat",
                reducer_file=["//tmp/reducer.py"],
                reducer_command="python3 reducer.py",
                sort_by=sort_by,
                spec={
                    "mapper": {
                        "format": "json",
                        "output_streams": [{"schema": schema} for schema in schemas],
                    },
                    "reducer": {"format": "json"},
                    "max_failed_job_count": 1,
                },
            )

        with raises_yt_error("Key columns of mapper output streams should have the same names and types"):
            # Key column types must not differ.
            run(
                ["a", "b"],
                [
                    [
                        {"name": "a", "type_v3": "int64", "sort_order": "ascending"},
                        {"name": "b", "type_v3": "bool", "sort_order": "ascending"},
                    ],
                    [
                        {"name": "a", "type_v3": "int64", "sort_order": "ascending"},
                        {"name": "b", "type_v3": "string", "sort_order": "ascending"},
                    ],
                ],
            )

        # Non-key columns can differ.
        run(
            ["a"],
            [
                [
                    {"name": "a", "type_v3": "int64", "sort_order": "ascending"},
                    {"name": "b", "type_v3": "bool"},
                ],
                [
                    {"name": "a", "type_v3": "int64", "sort_order": "ascending"},
                    {"name": "b", "type_v3": "string"},
                ],
            ],
        )

        with raises_yt_error("Schemas of mapper output streams should have exactly the same"):
            # Key columns must correspond to sort_by.
            run(
                ["a"],
                [
                    [
                        {"name": "a", "type_v3": "int64", "sort_order": "ascending"},
                        {"name": "b", "type_v3": "bool", "sort_order": "ascending"},
                    ],
                    [
                        {"name": "a", "type_v3": "int64", "sort_order": "ascending"},
                        {"name": "b", "type_v3": "bool", "sort_order": "ascending"},
                    ],
                ],
            )

    @authors("levysotsky")
    def test_wrong_intermediate_schemas_trivial_mapper(self):
        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", self.DROP_TABLE_INDEX_REDUCER)

        def run(sort_by, schemas, rows):
            inputs = ["//tmp/in{}".format(i) for i in range(len(schemas))]
            for path, schema, table_rows in zip(inputs, schemas, rows):
                remove(path, force=True)
                create("table", path, attributes={"schema": schema})
                write_table(path, table_rows)
            remove("//tmp/out", force=True)
            create("table", "//tmp/out")
            map_reduce(
                in_=inputs,
                out="//tmp/out",
                reducer_file=["//tmp/reducer.py"],
                reducer_command="python3 reducer.py",
                sort_by=sort_by,
                spec={
                    "reducer": {"format": "json"},
                    "max_failed_job_count": 1,
                },
            )

        with raises_yt_error("Type of .* field is modified in non backward compatible manner"):
            # Key column types must be castable.
            run(
                ["a", "b"],
                [
                    [
                        {"name": "a", "type_v3": "int64"},
                        {"name": "b", "type_v3": "bool"},
                    ],
                    [
                        {"name": "a", "type_v3": "int64"},
                        {"name": "b", "type_v3": "string"},
                    ],
                ],
                [
                    [{"a": 10, "b": False}],
                    [{"a": 12, "b": "NotBool"}],
                ],
            )

        with raises_yt_error("Type of .* field is modified in non backward compatible manner"):
            # Key column types must be castable.
            run(
                ["a", "b"],
                [
                    [
                        {"name": "a", "type_v3": "int64"},
                        {"name": "b", "type_v3": "int64"},
                    ],
                    [
                        {"name": "a", "type_v3": "uint64"},
                        {"name": "b", "type_v3": "int64"},
                    ],
                ],
                [
                    [{"a": -10, "b": -20}],
                    [{"a": 12, "b": -20}],
                ],
            )

        # Key column types don't have to be identical.
        run(
            ["a", "b"],
            [
                [
                    {"name": "a", "type_v3": "int64"},
                    {"name": "b", "type_v3": optional_type("bool")},
                ],
                [
                    {"name": "a", "type_v3": optional_type("int64")},
                    {"name": "b", "type_v3": "bool"},
                ],
            ],
            [
                [{"a": 10, "b": None}],
                [{"a": None, "b": True}],
            ],
        )

        # Key column types don't have to be identical.
        run(
            ["a", "b"],
            [
                [
                    {"name": "a", "type_v3": "int32"},
                    {"name": "b", "type_v3": optional_type("string")},
                ],
                [
                    {"name": "a", "type_v3": optional_type("int64")},
                    {"name": "b", "type_v3": "utf8"},
                ],
            ],
            [
                [{"a": 10, "b": None}],
                [{"a": None, "b": b"\xd0\xa3\xd1\x85"}],
            ],
        )

        # Non-key columns can differ.
        run(
            ["a"],
            [
                [
                    {"name": "a", "type_v3": "int64"},
                    {"name": "b", "type_v3": "bool"},
                ],
                [
                    {"name": "a", "type_v3": "int64"},
                    {"name": "b", "type_v3": "string"},
                ],
            ],
            [
                [{"a": 10, "b": False}],
                [{"a": 12, "b": "NotBool"}],
            ],
        )

        # Key columns can intersect freely.
        run(
            ["a", "b", "c"],
            [
                [
                    {"name": "a", "type_v3": "int64"},
                    {"name": "b", "type_v3": "bool"},
                    {"name": "d", "type_v3": "string"},
                ],
                [
                    {"name": "b", "type_v3": "bool"},
                    {"name": "c", "type_v3": "string"},
                    {"name": "d", "type_v3": "double"},
                ],
            ],
            [
                [{"a": 10, "b": False, "d": "blh"}],
                [{"b": True, "c": "booh", "d": 2.71}],
            ],
        )

    @authors("gritukan")
    def test_empty_mapper_output(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", {"foo": "bar"})

        map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            mapper_command="true",
            reducer_command="cat",
            sort_by=["foo"],
            spec={
                "mapper": {"format": "dsv"},
                "reducer": {"format": "dsv"},
            })

        assert get("//tmp/t_out/@chunk_count") == 0

    @authors("gritukan")
    def test_empty_sort_by(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", {"foo": "bar"})

        with raises_yt_error("At least one of the \"sort_by\" or \"reduce_by\" fields should be specified"):
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                mapper_command="cat",
                reducer_command="cat")

    @authors("gritukan")
    @with_push_based_shuffle(mapper_output_schema=[
        {"name": "a", "type": "string", "sort_order": "ascending"},
        {"name": "b", "type": "string", "sort_order": "ascending"},
    ])
    def test_longer_sort_columns_sorted_reduce(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        expected = []
        for i in range(20):
            row = {"a": "a", "b": "%02d" % (20 - i)}
            write_table("<append=%true>//tmp/t_in", row)
            expected.append(row)
        expected = expected[::-1]

        map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            mapper_command="cat",
            reducer_command="cat",
            reduce_by=["a"],
            sort_by=["a", "b"],
            spec={
                "mapper": {"format": "dsv"},
                "reducer": {"format": "dsv"},
                "data_size_per_map_job": 1,
                "data_size_per_sort_job": 1,
            })

        assert read_table("//tmp/t_out") == expected

    @authors("max42")
    @pytest.mark.parametrize("stage", ["partition_map", "reduce_combiner", "sorted_reduce"])
    def test_data_weight_per_sorted_job_limit_exceeded(self, stage):
        create("table", "//tmp/t_in")

        light_row = "A"
        heavy_row = "A" * 20
        echo_heavy_row = "echo '{x=" + heavy_row + "}'"
        cat = "cat"

        write_table("//tmp/t_in", [{"x": heavy_row if stage == "partition_map" else light_row}])

        create("table", "//tmp/t_out")

        try:
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                mapper_command=cat,
                reduce_combiner_command=echo_heavy_row if stage == "reduce_combiner" else cat,
                reducer_command=echo_heavy_row if stage == "sorted_reduce" else cat,
                reduce_by=["x"],
                format="<format=text>yson",
                spec={
                    "force_reduce_combiners": True,
                    "max_data_weight_per_job": 10,
                }
            )
        except YtError as err:
            assert "Exception thrown in operation controller" not in str(err)

    @authors("gepardo")
    def test_yt17852(self):
        if self.Env.get_component_version("ytserver-controller-agent").abi <= (22, 3):
            pytest.skip()

        create("table", "//tmp/in",
               attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table("//tmp/in", [{"a": 1}, {"a": 42}, {"a": 84}])
        create("table", "//tmp/out")

        with raises_yt_error("Error parsing operation spec"):
            map_reduce(
                in_="//tmp/in",
                out="//tmp/out",
                reducer_command="cat",
                reduce_by=["a"],
                spec={
                    "mapper_output_table_count": 2,
                }
            )

    @authors("galtsev")
    @with_push_based_shuffle()
    def test_no_segfault_after_abandon_job(self):
        if self.Env.get_component_version("ytserver-controller-agent").abi < (23, 1):
            pytest.skip("In versions less than 23.1 the controller agent segfaults after an abandon job request")

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}, {"x": 2, "y": 3}] * 5)

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=with_breakpoint("cat; BREAKPOINT"),
            track=False,
        )

        job_id = wait_breakpoint(op)[0]
        abandon_job(job_id)

        release_breakpoint()
        op.track()

    @authors("ermolovd")
    def test_broken_convert_any_to_composite_YTADMINREQ_41748(self):
        schema = [
            make_column("key", "string"),
            make_column("value1", list_type("string")),
            make_column("value2", list_type("string")),
        ]
        # Same schema with composite column order inverted.
        # The order inversion triggers bug in above ticket.
        inverted_schema = [
            make_column("key", "string"),
            make_column("value2", list_type("string")),
            make_column("value1", list_type("string")),
        ]
        create("table", "//tmp/t_in1", attributes={"schema": schema})
        create("table", "//tmp/t_in2", attributes={"schema": inverted_schema})

        create("table", "//tmp/t_out1", attributes={"schema": schema})
        create("table", "//tmp/t_out2", attributes={"schema": schema})
        write_table("//tmp/t_in1", [
            {"key": "foo", "value1": ["item1"], "value2": ["item2"]}
        ])
        write_table("//tmp/t_in2", [
            {"key": "foo", "value1": ["item3"], "value2": ["item4"]}
        ])

        format = yson.YsonString(b"protobuf")
        format.attributes["file_descriptor_set_text"] = """
            file {
                name: "google/protobuf/descriptor.proto"
                package: "google.protobuf"
                options { optimize_for: SPEED }
            }
            file {
                name: "yt/yt_proto/yt/formats/extension.proto"
                package: "NYT"
                dependency: "google/protobuf/descriptor.proto"
            }
            file {
                name: "data.proto"
                dependency: "yt/yt_proto/yt/formats/extension.proto"
                message_type {
                    name: "TRow"
                    field { name: "key" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING options { } }
                    field { name: "value1" number: 2 label: LABEL_REPEATED type: TYPE_STRING options { } }
                    field { name: "value2" number: 3 label: LABEL_REPEATED type: TYPE_STRING options { } }
                    options { [NYT.default_field_flags]: SERIALIZATION_YT }
                }
                options { }
            }"""
        format.attributes["type_names"] = ["TRow", "TRow"]

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", b"""
import os
import struct

while True:
    len_proto_bytes = os.read(0, 4)
    if not len_proto_bytes:
        break
    len_proto, = struct.unpack("<i", len_proto_bytes)
    if len_proto == -1:
        os.read(0, 4)
    elif len_proto > 0:
        proto_bytes = os.read(0, len_proto)
        assert len(proto_bytes) == len_proto
        os.write(1, len_proto_bytes)
        os.write(1, proto_bytes)
    else:
        raise RuntimeError("unknown lenval tag: {}".format(len_proto))
""")

        # It's easier to use same format for input and output.
        # We need 2 input tables, so we create two output tables,
        # (since format encodes number of tables).
        # Second output table is not used.
        map_reduce(
            in_=["//tmp/t_in1", "//tmp/t_in2"],
            out=["//tmp/t_out1", "//tmp/t_out2"],
            reduce_by="key",
            reducer_command="python3 reducer.py",
            reducer_file=["//tmp/reducer.py"],
            spec={
                "reducer": {
                    "format": format,
                    "enable_input_table_index": True,
                },
            },
        )

        assert sorted(read_table("//tmp/t_out1"), key=lambda x: x["value1"]) == [
            {"key": "foo", "value1": ["item1"], "value2": ["item2"]},
            {"key": "foo", "value1": ["item3"], "value2": ["item4"]},
        ]

    @authors("ermolovd")
    def test_column_filter_intermediate_schema_YT_19087(self):
        create("table", "//tmp/t_in", attributes={
            "schema": [
                make_column("a", "string"),
                make_column("b", "string"),
            ]})

        create("table", "//tmp/t_out")
        write_table("//tmp/t_in", [
            {"a": "a one", "b": "b one"},
            {"a": "a two", "b": "b two"},
        ])

        map_reduce(
            in_="//tmp/t_in{b}",
            out="//tmp/t_out",
            reduce_by="b",
            reducer_command="cat",
            spec={
                "reducer": {
                    "enable_input_table_index": True
                },
            },
        )

        assert read_table("//tmp/t_out") == [
            {"b": "b one"},
            {"b": "b two"},
        ]

    @authors("coteeq")
    def test_mapper_does_not_duplicate_lost_chunk(self):
        if self.Env.get_component_version("ytserver-controller-agent").abi <= (23, 2):
            pytest.skip()

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        create("table", "//tmp/t_out_mapper")

        orig_data = [{"x": 1, "y": 2}, {"x": 2, "y": 3}] * 5
        write_table("//tmp/t_in", orig_data)

        op = map_reduce(
            in_="//tmp/t_in",
            out=[
                "//tmp/t_out_mapper",
                "//tmp/t_out",
            ],
            reduce_by="x",
            sort_by="x",
            mapper_command="tee /proc/self/fd/4",
            reducer_command=with_breakpoint("cat;BREAKPOINT"),
            spec={
                "sort_locality_timeout": 0,
                "sort_assignment_timeout": 0,
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "mapper_output_table_count": 1,
            },
            track=False,
        )

        first_reduce_job = wait_breakpoint(op)[0]

        assert self._ban_nodes_with_intermediate_chunks() != []
        self._abort_single_job_if_running_after_node_ban(op, first_reduce_job)

        release_breakpoint()
        op.track()

        assert get(op.get_path() + "/@progress/map_jobs/lost") == 1

        assert_items_equal(read_table("//tmp/t_out_mapper"), orig_data)
        assert_items_equal(read_table("//tmp/t_out"), orig_data)

    @authors("coteeq")
    @pytest.mark.xfail(
        reason=(
            "Restarted job pushes recalculated chunks only to those chunk pools, which reported "
            "chunk loss. This leads to inconsistency between mapper's and reducer's outputs."
            "In this test, intermediate chunk is lost and recalculated, but"
            "mapper's output chunk is still alive and has old data from lost job"
        )
    )
    def test_mapper_does_not_duplicate_lost_chunk_consistent_restart(self):
        if self.Env.get_component_version("ytserver-controller-agent").abi <= (23, 2):
            pytest.skip()
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        create("table", "//tmp/t_out_mapper")

        orig_data = [{"x": 1, "y": 2}, {"x": 2, "y": 3}] * 5
        write_table("//tmp/t_in", orig_data)

        op = map_reduce(
            in_="//tmp/t_in",
            out=[
                "//tmp/t_out_mapper",
                "//tmp/t_out",
            ],
            reduce_by="x",
            sort_by="x",
            mapper_command="""echo {x=\\"$(date +%Y-%m-%dT%H:%M:%S.%N)\\"} | tee /proc/self/fd/4""",
            # TODO(coteeq): in a number of places, CA assumes, that map job produces chunks of same size
            # mapper_command=(
            #     'for i in $(seq $(($(date +%N) / 50000000))); do'
            #     '    echo "{x=$i;}";'
            #     'done | tee /proc/self/fd/4'
            # ),
            reducer_command=with_breakpoint("cat;BREAKPOINT"),
            spec={
                "sort_locality_timeout": 0,
                "sort_assignment_timeout": 0,
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "mapper_output_table_count": 1,
            },
            track=False,
        )

        first_reduce_job = wait_breakpoint(op)[0]

        assert self._ban_nodes_with_intermediate_chunks() != []
        self._abort_single_job_if_running_after_node_ban(op, first_reduce_job)

        release_breakpoint()
        op.track()

        assert get(op.get_path() + "/@progress/map_jobs/lost") == 1

        assert_items_equal(read_table("//tmp/t_out_mapper"), read_table("//tmp/t_out"))

    def _remove_intermediate_chunks(self, ratio):
        intermediate_chunk_ids = self._find_intermediate_chunks()
        shuffle(intermediate_chunk_ids)

        removed_chunk_count = 0
        for chunk_id in intermediate_chunk_ids:
            removed = False

            for node in range(self.NUM_NODES):
                chunk_store_path = self.Env.configs["node"][node]["data_node"]["store_locations"][0]["path"]
                chunk_path = os.path.join(chunk_store_path, chunk_id[-2:], chunk_id)
                try:
                    os.remove(chunk_path)
                    os.remove(chunk_path + ".meta")
                    print_debug(f"Removed chunk {chunk_id} from node {node} at {chunk_path}")
                    removed = True
                except FileNotFoundError:
                    pass

            if removed:
                removed_chunk_count += 1

            if removed_chunk_count >= ratio * len(intermediate_chunk_ids):
                break

        return removed_chunk_count

    @authors("galtsev")
    @pytest.mark.timeout(600)
    def test_lost_chunks(self):
        jobs_dir = create_tmpdir("jobs")

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": x, "y": 1} for x in range(30)])

        job_io = {"table_writer": {"desired_chunk_size": 1}}

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            spec={
                "data_size_per_map_job": 1,
                "data_size_per_sort_job": 1,
                "data_size_per_partition_job": 1,
                "data_size_per_sorted_merge_job": 1,
                "data_size_per_reduce_job": 1,
                "map_job_io": job_io,
                "sort_job_io": job_io,
                "reduce_job_io": job_io,
                "try_avoid_duplicating_jobs": True,
                "partition_count": 1,
            },
            mapper_command=f"""
                date '+%Y-%m-%d %H:%M:%S,%N' | cut -c-26 >> {jobs_dir}/job.$YT_JOB_ID;
                echo mapper >> {jobs_dir}/job.$YT_JOB_ID;
                cat >> {jobs_dir}/job.data.$YT_JOB_ID;
                cat {jobs_dir}/job.data.$YT_JOB_ID;
                cat {jobs_dir}/job.data.$YT_JOB_ID;
                date '+%Y-%m-%d %H:%M:%S,%N' | cut -c-26 >> {jobs_dir}/job.$YT_JOB_ID
            """,
            reduce_combiner_command=f"""
                date '+%Y-%m-%d %H:%M:%S,%N' | cut -c-26 >> {jobs_dir}/job.$YT_JOB_ID;
                echo reduce_combiner >> {jobs_dir}/job.$YT_JOB_ID;
                cat >> {jobs_dir}/job.data.$YT_JOB_ID;
                cat {jobs_dir}/job.data.$YT_JOB_ID;
                cat {jobs_dir}/job.data.$YT_JOB_ID;
                date '+%Y-%m-%d %H:%M:%S,%N' | cut -c-26 >> {jobs_dir}/job.$YT_JOB_ID
            """,
            reducer_command=with_breakpoint(f"""
                BREAKPOINT;
                date '+%Y-%m-%d %H:%M:%S,%N' | cut -c-26 >> {jobs_dir}/job.$YT_JOB_ID;
                echo reducer >> {jobs_dir}/job.$YT_JOB_ID;
                cat >> {jobs_dir}/job.data.$YT_JOB_ID;
                cat {jobs_dir}/job.data.$YT_JOB_ID;
                cat {jobs_dir}/job.data.$YT_JOB_ID;
                date '+%Y-%m-%d %H:%M:%S,%N' | cut -c-26 >> {jobs_dir}/job.$YT_JOB_ID
            """),
            track=False,
        )

        wait_breakpoint(op)

        removed_chunk_count = self._remove_intermediate_chunks(0.5)
        assert removed_chunk_count > 10
        with Restarter(self.Env, NODES_SERVICE):
            pass

        release_breakpoint()
        op.track()

        assert 8 * get("//tmp/t_in/@row_count") == get("//tmp/t_out/@row_count")

    @authors("gritukan")
    def test_empty_input_due_to_sampling(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}])

        map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command="cat",
            spec={"sampling": {"sampling_rate": 0.0000001}},
        )

        assert read_table("//tmp/t_out") == []

    @authors("apollo1321")
    def test_empty_input_due_to_sampling_by_chunks(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        input_rows = [{"x": 1, "y": 2}, {"x": 3, "y": 4}]
        write_table("//tmp/t_in", [input_rows[0]])
        write_table("<append=%true>//tmp/t_in", [input_rows[1]])

        def run_sampled_map_reduce(seed):
            sampling = {"sampling_rate": 0.5}
            if seed is not None:
                sampling["sampling_seed"] = seed
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                reduce_by="x",
                sort_by="x",
                reducer_command="cat",
                spec={"sampling": sampling},
            )
            return read_table("//tmp/t_out")

        result = run_sampled_map_reduce(None)
        assert all(row in input_rows for row in result)

        # Find a seed for which chunk-level sampling discards the whole input:
        # the operation must still complete, producing empty output.
        empty_seed = None
        for seed in range(5):
            result = run_sampled_map_reduce(seed)
            assert all(row in input_rows for row in result)
            if not result:
                empty_seed = seed
                break

        assert empty_seed is not None

        # Sampling with a fixed seed is deterministic.
        assert run_sampled_map_reduce(empty_seed) == []

    @authors("whatsername")
    def test_map_reduce_any(self):
        create(
            "table",
            "//tmp/t_in",
            attributes={"schema": [{"name": "key", "type": "any"}]},
        )
        create("table", "//tmp/t_out")

        values = [
            [3, 3],
            [1, 1],
        ]

        def gen_data(values):
            data = []
            for v in values:
                data.append({"key": v})
            return data

        write_table("//tmp/t_in", gen_data(values))

        map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="key",
            sort_by="key",
            reducer_command="cat",
        )
        assert read_table("//tmp/t_out") == gen_data([values[1], values[0]])

        wrong_values = [
            [2, {}],
        ]
        write_table("//tmp/t_in", gen_data(wrong_values))

        with raises_yt_error(code=yt_error_codes.SchemaViolation):
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                reduce_by="key",
                sort_by="key",
                reducer_command="cat",
            )

    @pytest.mark.parametrize(
        "method", ["partition_reduce", "sorted_merge"],
    )
    @authors("apollo1321")
    def test_disable_sorted_input_in_reducer(self, method):
        reducer = b"""
import sys

from collections import defaultdict

counts = defaultdict(int)
order_violation_count = 0
prev_word = ""

for line in sys.stdin:
    row = {}
    fields = line.strip().split("\\t")
    for field in fields:
        key, value = field.split("=", 1)
        row[key] = value

    counts[row["word"]] += int(row["count"])

    if row["word"] < prev_word:
        order_violation_count += 1
    prev_word = row["word"]

assert order_violation_count > 0

for key, count in counts.items():
    print("word=%s\\tcount=%s" % (key, count))
"""

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        text = self.remove_punctiation(self.TEXT_EXAMPLE)
        for line in text.split("\n"):
            write_table("<append=true>//tmp/t_in", {"line": line})

        create("file", "//tmp/mapper.py")
        create("file", "//tmp/reducer.py")

        write_file("//tmp/mapper.py", self.TEXT_MAPPER)
        write_file("//tmp/reducer.py", reducer)

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="word",
            mapper_command="python3 mapper.py",
            mapper_file=["//tmp/mapper.py"],
            reducer_command="python3 reducer.py",
            reducer_file=["//tmp/reducer.py"],
            spec={
                "partition_count": 2,
                "map_job_count": 2,
                "sort_job_io": {
                    "table_writer": {
                        "desired_chunk_weight": 100,
                        "block_size": 100,
                    },
                    "buffer_row_count": 15,
                },
                "mapper": {"format": "dsv"},
                "reducer": {"format": "dsv"},
                "data_size_per_sort_job": 10 if method == "sorted_merge" else 1000,
                "data_size_per_reduce_job": 1000,
                "disable_sorted_input_in_reducer": True,
            },
        )

        # count the desired output
        expected = defaultdict(int)
        for word in text.split():
            expected[word] += 1

        output = []
        for word, count in expected.items():
            output.append({"word": word, "count": str(count)})
        assert_items_equal(read_table("//tmp/t_out"), output)

        tasks = get(op.get_path() + "/@progress/tasks")

        if method == "partition_reduce":
            expected_tasks = {
                "partition_map": 2,
                "partition_reduce": 2,
            }
        elif method == "sorted_merge":
            expected_tasks = {
                "partition_map": 2,
                "intermediate_sort": 4,
                "sorted_reduce": 2,
            }
        else:
            assert False

        assert expected_tasks == {
            task["job_type"]: task["job_counter"]["total"]
            for task in tasks
        }

    @authors("apollo1321")
    def test_disable_sorted_input_in_reducer_invalid_spec(self):
        with raises_yt_error("Error parsing operation spec"):
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                reduce_by=["x"],
                sort_by=["x", "y"],
                reducer_command="cat",
                spec={
                    "disable_sorted_input_in_reducer": True,
                },
            )

    @authors("apollo1321")
    @pytest.mark.parametrize(
        "with_intermediate_sort", [True, False],
    )
    def test_compute_pivot_keys_from_samples(self, with_intermediate_sort):
        create("table", "//tmp/t_in")
        create(
            "table",
            "//tmp/t_out",
            attributes={
                "schema": [
                    {"name": "x", "type": "int64", "sort_order": "ascending"},
                    {"name": "y", "type": "int64"},
                ]
            },
        )

        rows = []
        for i in range(20):
            for j in range(10):
                rows += [{"x": (i + 1), "y": (i + 1) * (j + 1)}]

        # Write 20 chunks of randomly shuffled data.
        shuffle(rows)
        for i in range(20):
            write_table("<append=%true>//tmp/t_in", rows[i * 10: (i + 1) * 10])

        assert len(get("//tmp/t_in/@chunk_ids")) == 20

        # It's crucial that the the output table is sorted. This test verifies that
        # partitioning was done by ranges, as improper partitioning could result in
        # overlapping key ranges in the job outputs. This property is checked by
        # internal validation.
        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by=["x"],
            sort_by=["x", "y"],
            reducer_command="cat",
            spec={
                "map_job_io": {"table_writer": {"desired_chunk_size": 1, "block_size": 1}},
                "sort_job_io": {
                    "table_writer": {
                        "desired_chunk_size": 1,
                        "desired_chunk_weight": 1,
                        "block_size": 1
                    },
                    "buffer_row_count": 15,
                },
                "partition_count": 6,
                "compute_pivot_keys_from_samples": True,
                "max_partition_factor": 2,
                "data_size_per_reduce_job": 1,
                "data_size_per_sort_job": 50 if with_intermediate_sort else 50000,
            },
        )

        tasks = get(op.get_path() + "/@progress/tasks")
        job_count_per_task = {
            task["job_type"]: task["job_counter"]["total"]
            for task in tasks
        }

        assert job_count_per_task["partition"] >= 2

        if with_intermediate_sort:
            assert {name for name in job_count_per_task} == {
                "partition",
                "intermediate_sort",
                "sorted_reduce"
            }

            assert job_count_per_task["intermediate_sort"] >= 1
            assert job_count_per_task["sorted_reduce"] >= 1
        else:
            assert {name for name in job_count_per_task} == {
                "partition",
                "partition_reduce",
            }

            assert job_count_per_task["partition_reduce"] >= 1

    @authors("apollo1321")
    @pytest.mark.parametrize("sort_by_index_first", [True, False])
    @pytest.mark.parametrize("sort_order", ["descending", "ascending"])
    @pytest.mark.parametrize(
        "with_intermediate_sort", [True, False],
    )
    def test_sort_by_table_index(self, sort_by_index_first, sort_order, with_intermediate_sort):
        reducer = b"""
import json
import sys

table_index = None

for line in sys.stdin:
    row = json.loads(line)
    if "$attributes" in row:
        table_index = row["$attributes"]["table_index"]
    else:
        assert table_index is not None
        assert "table_index" not in row
        row["table_index"] = table_index
        print(json.dumps(row))
"""

        create("table", "//tmp/t_in_1")
        create("table", "//tmp/t_in_2")
        create("table", "//tmp/t_in_3")

        column_names = ["x", "table_index", "y"] if sort_by_index_first else ["x", "y", "table_index"]

        create(
            "table",
            "//tmp/t_out",
            attributes={
                "schema": [
                    {"name": name, "type": "int64", "sort_order": sort_order} for name in column_names
                ]
            },
        )

        for i in range(12):
            write_table("<append=%true>//tmp/t_in_1", [{"x": i % 3, "y": i % 5}])
            write_table("<append=%true>//tmp/t_in_2", [{"x": i % 3, "y": i % 5}])
            write_table("<append=%true>//tmp/t_in_3", [{"x": i % 3, "y": i % 5}])

        create("file", "//tmp/reducer.py")
        write_file("//tmp/reducer.py", reducer)

        sort_by = [
            {"name": name.replace("table_index", "$table_index"), "sort_order": sort_order, "type": "int64"}
            for name in column_names
        ]

        pivot_keys = [[1], [2]] if sort_order == "ascending" else [[1], [0]]

        # Testing with reduce_combiner_command is unnecessary because a nontrivial
        # reduce combiner is not permitted with multiple intermediate streams.
        op = map_reduce(
            in_=["//tmp/t_in_1", "//tmp/t_in_2", "//tmp/t_in_3"],
            out="//tmp/t_out",
            reduce_by=["x"],
            sort_by=sort_by,
            reducer_command="python3 reducer.py",
            reducer_file=["//tmp/reducer.py"],
            spec={
                "sort_job_io": {
                    "table_writer": {
                        "desired_chunk_size": 1,
                        "desired_chunk_weight": 1,
                        "block_size": 1
                    },
                    "buffer_row_count": 1,
                },
                "map_job_io": {"table_writer": {"desired_chunk_size": 1, "block_size": 1}},
                "pivot_keys": pivot_keys,
                "reducer": {
                    "format": "json",
                },
                "data_size_per_reduce_job": 1,
                "data_size_per_sort_job": 50 if with_intermediate_sort else 500000,
            },
        )

        tasks = get(op.get_path() + "/@progress/tasks")
        job_count_per_task = {
            task["job_type"]: task["job_counter"]["total"]
            for task in tasks
        }

        if with_intermediate_sort:
            assert {name for name in job_count_per_task} == {
                "partition",
                "intermediate_sort",
                "sorted_reduce"
            }

            assert job_count_per_task["intermediate_sort"] >= 1
            assert job_count_per_task["sorted_reduce"] == 3
        else:
            assert {name for name in job_count_per_task} == {
                "partition",
                "partition_reduce",
            }

            assert job_count_per_task["partition_reduce"] == 3

    @authors("apollo1321")
    @with_push_based_shuffle()
    def test_explicit_map_job_count(self):
        create("table", "//tmp/t_in")

        rows = [{"x": 1}]
        write_table("<append=%true>//tmp/t_in", rows)

        op = map_reduce(
            in_="//tmp/t_in",
            out="<create=%true>//tmp/t_out",
            reduce_by=["x"],
            reducer_command="cat",
            spec={
                "map_job_count": 100,
            },
        )

        assert read_table("//tmp/t_in") == rows
        tasks = get(op.get_path() + "/@progress/tasks")
        assert len(tasks) == 2
        assert {"partition", "partition_reduce"} == {task["job_type"] for task in tasks}

    @authors("pavook")
    @with_push_based_shuffle()
    def test_max_map_job_count(self):
        skip_if_component_old(self.Env, (26, 1), "controller-agent")
        create("table", "//tmp/t_in")

        rows = [{"key": "{:015d}".format(i), "value": "x" * 100} for i in range(100)]
        write_table("<append=%true>//tmp/t_in", rows)

        max_map_job_count = 3
        op = map_reduce(
            in_="//tmp/t_in",
            out="<create=%true>//tmp/t_out",
            sort_by=["key"],
            mapper_command="cat",
            reducer_command="cat",
            spec={
                # Without the limit this would produce one job per row.
                "data_weight_per_map_job": 1,
                "max_map_job_count": max_map_job_count,
            },
        )

        job_counter_path = op.get_path() + "/@progress/data_flow_graph/vertices/partition_map(0)/job_counter"
        assert get(job_counter_path + "/completed/total") <= max_map_job_count

    @authors("pavook")
    @pytest.mark.parametrize("ordered", [False, True])
    def test_interrupt_partition_map_job(self, ordered):
        skip_if_component_old(self.Env, (26, 3), "controller-agent")

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        rows = [{"key": i, "payload": "x" * (256 * 1024)} for i in range(10)]
        for row in rows:
            write_table("<append=%true>//tmp/t_in", row)

        op = map_reduce(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            sort_by="key",
            reduce_by="key",
            mapper_command=with_breakpoint('read ROW; echo "$ROW"; BREAKPOINT; cat'),
            reducer_command="cat",
            spec={
                "mapper": {"format": "json"},
                "reducer": {"format": "json"},
                "ordered": ordered,
                "enable_job_interrupts": True,
                "enable_intermediate_output_recalculation": False,
                "enable_job_splitting": False,
                "max_speculative_job_count_per_task": 0,
                "partition_count": 2,
                "data_weight_per_map_job": 10**9,
                "map_job_io": {"buffer_row_count": 1},
            },
        )

        job_id, = wait_breakpoint(op)
        try:
            op.interrupt_job(job_id)
        finally:
            release_breakpoint()

        op.track()
        assert sorted_dicts(read_table("//tmp/t_out", verbose=False)) == sorted_dicts(rows)
        completed = get(op.get_path() + "/@progress/partition_map/completed")
        assert completed["interrupted"]["user_request"] == 1
        assert completed["total"] >= 2

    @authors("pavook")
    @pytest.mark.parametrize(
        "extra_spec",
        [
            {
                "enable_intermediate_output_recalculation": False,
                "data_weight_per_map_job": 10**9,
            },
            {
                "enable_job_interrupts": True,
                "enable_intermediate_output_recalculation": True,
                "data_weight_per_map_job": 10**9,
            },
            {
                "enable_job_interrupts": True,
                "enable_intermediate_output_recalculation": False,
                "map_job_count": 1,
            },
            {
                "enable_job_interrupts": True,
                "enable_intermediate_output_recalculation": False,
                "enable_partitioned_data_balancing": True,
                "data_weight_per_map_job": 10**9,
            },
        ],
    )
    def test_partition_map_interruption_disabled_by_guards(self, extra_spec):
        skip_if_component_old(self.Env, (26, 3), "controller-agent")

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        rows = [{"key": i} for i in range(5)]
        write_table("//tmp/t_in", rows)

        op = map_reduce(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            sort_by="key",
            reduce_by="key",
            mapper_command=with_breakpoint('read ROW; echo "$ROW"; BREAKPOINT; cat'),
            reducer_command="cat",
            spec={
                "mapper": {"format": "json"},
                "reducer": {"format": "json"},
                "enable_job_splitting": False,
                "max_speculative_job_count_per_task": 0,
                "partition_count": 2,
                "map_job_io": {"buffer_row_count": 1},
                **extra_spec,
            },
        )

        job_id, = wait_breakpoint(op)
        try:
            with raises_yt_error("Error interrupting job"):
                interrupt_job(job_id)
            assert job_id in op.get_running_jobs()
        finally:
            release_breakpoint()

        op.track()
        assert sorted_dicts(read_table("//tmp/t_out")) == sorted_dicts(rows)


##################################################################


class TestSchedulerMapReduceCommandsMulticell(TestSchedulerMapReduceCommands):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_SECONDARY_MASTER_CELLS = 3

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["transaction_coordinator"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["chunk_host"]},
    }


##################################################################


class TestSchedulerMapReduceCommandsPortal(TestSchedulerMapReduceCommandsMulticell):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    ENABLE_TMP_PORTAL = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "transaction_coordinator"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["chunk_host"]},
    }


##################################################################


class TestSchedulerMapReduceCommandsSysOperationsRootstock(TestSchedulerMapReduceCommandsPortal):
    ENABLE_MULTIDAEMON = False
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_SYS_OPERATIONS_ROOTSTOCK = True
    NUM_SECONDARY_MASTER_CELLS = 4
    NUM_TEST_PARTITIONS = 25

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "transaction_coordinator"]},
        "12": {"roles": ["sequoia_node_host"]},
        "13": {"roles": ["chunk_host"]},
        "14": {"roles": ["chunk_host"]},
    }


class TestSchedulerMapReduceCommandsSequoia(TestSchedulerMapReduceCommandsSysOperationsRootstock):
    ENABLE_MULTIDAEMON = False
    ENABLE_TMP_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "sequoia_node_host", "transaction_coordinator"]},
        "12": {"roles": ["sequoia_node_host"]},
        "13": {"roles": ["chunk_host"]},
        "14": {"roles": ["chunk_host"]},
    }


##################################################################


class TestCompletedSortedPartitionReplay(TestSchedulerMapReduceBase):
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    DELTA_NODE_CONFIG = {
        "job_resource_manager": {
            "resource_limits": {
                "user_slots": 5,
                "cpu": 5,
                "memory": 5 * 1024 ** 3,
            },
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "map_reduce_operation_options": {"min_uncompressed_block_size": 1},
        },
    }

    @authors("pogorelov")
    @pytest.mark.parametrize("scenario", ["loss_after_completion", "replay_before_completion"])
    def test_completed_partition_is_not_reopened(self, scenario):
        """
        Check that lost intermediate chunks do not reopen a completed sorted partition.

        Initial intermediate chunks are placed on one node, while their reducers read
        the input and stop at breakpoints. The node is then banned to trigger recovery.
        The test covers both recovery started after partition completion and a producer
        replay that is already running when the partition completes.

        See YT-29628.
        """
        replay_before_completion = scenario == "replay_before_completion"

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        rows = [{"key": f"{i:04d}", "value": "a" * 1000} for i in range(100)]
        rows.append({"key": "1000", "value": "blocker"})
        write_table("//tmp/t_in", rows[:50])
        write_table("<append=%true>//tmp/t_in", rows[50:])

        nodes = ls("//sys/cluster_nodes")
        producer_node = nodes[0]
        set(f"//sys/cluster_nodes/{producer_node}/@user_tags", ["run_here"])
        for node in nodes[1:]:
            disable_write_sessions_on_node(node)

        events = events_on_fs()
        combiner_command = f"""
cat > input
# Task job indices 0 and 1 belong to the two initial reduce-combiner jobs;
# subsequent indices belong to replays of their lost output.
if [ "$YT_TASK_JOB_INDEX" -lt 2 ]; then
    cat input
    {events.breakpoint_cmd("original_combiner", timeout=datetime.timedelta(seconds=300))}
else
    {events.breakpoint_cmd("replay", timeout=datetime.timedelta(seconds=300))}
    # Preserve key order and boundary keys, but change the row count.
    awk '{{print; print}}' input
fi
"""
        reducer_command = f"""
cat > input
if grep -q 'value=blocker' input; then
    {events.breakpoint_cmd("partition_reduce", timeout=datetime.timedelta(seconds=300))}
else
    {events.breakpoint_cmd("sorted_reduce", timeout=datetime.timedelta(seconds=300))}
fi
cat input
"""
        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="key",
            sort_by="key",
            mapper_command="cat",
            reduce_combiner_command=combiner_command,
            reducer_command=reducer_command,
            spec={
                "mapper": {"format": "dsv"},
                "reduce_combiner": {"format": "dsv"},
                "reducer": {
                    "format": "dsv",
                    # Delay speculation until the initial reducers reach their breakpoints.
                    **({"job_speculation_timeout": 10000} if replay_before_completion else {}),
                },
                "job_splitter": {
                    "enable_job_speculation": replay_before_completion,
                },
                "map_job_count": 2,
                "pivot_keys": [["1000"]],
                "data_size_per_sort_job": 60000,
                "enable_intermediate_output_recalculation": True,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "scheduling_tag_filter": "run_here",
            },
            track=False,
        )
        op.wait_for_state("running")

        # Store the initial intermediate chunks on producer_node before moving
        # subsequent scheduling to the other nodes.
        wait_breakpoint(op, "original_combiner", job_count=2)
        op.suspend()
        events.release_breakpoint("original_combiner")
        wait(lambda: get(op.get_path() + "/@progress/reduce_combiner/completed/total", default=0) == 2)
        for chunk_id in self._find_intermediate_chunks():
            assert [str(replica) for replica in get(f"#{chunk_id}/@stored_replicas")] == [producer_node]
        set(f"//sys/cluster_nodes/{producer_node}/@user_tags", [])
        for node in nodes[1:]:
            enable_write_sessions_on_node(node)
            set(f"//sys/cluster_nodes/{node}/@user_tags", ["run_here"])
        wait(lambda: "run_here" not in get(f"//sys/scheduler/orchid/scheduler/nodes/{producer_node}/tags"))
        op.resume()

        def get_original_jobs_at_breakpoint(jobs, job_type):
            running_jobs = op.get_running_jobs()
            return [
                job_id
                for job_id in jobs
                if job_id in running_jobs
                and running_jobs[job_id]["job_type"] == job_type
                and not running_jobs[job_id]["speculative"]
            ]

        def all_original_sorted_reduce_jobs_started(jobs):
            originals = get_original_jobs_at_breakpoint(jobs, "sorted_reduce")
            return bool(originals) and len(originals) == get(op.get_path() + "/@progress/sorted_reduce/total")

        reduce_jobs = wait_breakpoint(
            op,
            "sorted_reduce",
            check_fn=all_original_sorted_reduce_jobs_started,
        )
        wait_breakpoint(
            op,
            "partition_reduce",
            check_fn=lambda jobs: bool(get_original_jobs_at_breakpoint(jobs, "partition_reduce")),
        )

        original_sorted_reduce_jobs = get_original_jobs_at_breakpoint(reduce_jobs, "sorted_reduce")
        original_sorted_reduce_count = get(op.get_path() + "/@progress/sorted_reduce/total")

        # Two input chunks together with map_job_count=2 produce two partition-map jobs.
        # Both jobs contribute data to the large partition. Its total data weight is about
        # 100 KB, so data_size_per_sort_job=60 KB produces two reduce-combiner jobs.
        # Depending on how rows are split between reduce-combiner outputs, the sorted pool
        # builds one or two sorted-reduce jobs. Preserve this initial count. The small
        # partition has one partition-reduce job.
        assert get(op.get_path() + "/@progress/partition_map/total") == 2
        assert get(op.get_path() + "/@progress/reduce_combiner/total") == 2
        assert get(op.get_path() + "/@progress/partition_reduce/total") == 1

        def get_sorted_reduce_task():
            return next(
                task for task in get(op.get_path() + "/@progress/tasks")
                if task["task_name"] == "sorted_reduce")

        if not replay_before_completion:
            for job_id in original_sorted_reduce_jobs:
                events.release_breakpoint("sorted_reduce", job_id=job_id)
            wait(lambda: get_sorted_reduce_task()["completed"])

            # Let any replay reach stripe registration instead of stopping at the breakpoint.
            events.release_breakpoint("replay")

        # Stop scheduling and abort every partition-reduce job that may already have read
        # its input before banning the producer node. New attempts detect the lost
        # partition-map chunk and start the intermediate chunk scraper.
        op.suspend()
        for job_id, info in op.get_running_jobs().items():
            if info["job_type"] == "partition_reduce":
                abort_job(job_id)
        set_node_banned(producer_node, True)
        op.resume()

        if replay_before_completion:
            replay_jobs = wait_breakpoint(op, "replay", job_count=2)
            for job_id in original_sorted_reduce_jobs:
                events.release_breakpoint("sorted_reduce", job_id=job_id)
            wait(lambda: get_sorted_reduce_task()["completed"])

            events.release_breakpoint("replay", job_id=replay_jobs[0])
            wait(lambda: get(op.get_path() + "/@progress/reduce_combiner/completed/total") == 1)
            # Wait until jobs created by a possible reset are extracted. If the task
            # remains completed, there are no pending jobs.
            wait(lambda: get(op.get_path() + "/@progress/sorted_reduce/pending") == 0)
            partition_reopened = not get_sorted_reduce_task()["completed"]

            # If the task becomes incomplete, continue with a speculative candidate
            # and invalidate its cookie with the next replay.
            if partition_reopened:
                def get_intermediate_generation_jobs():
                    return {
                        job_id for job_id, info in op.get_running_jobs().items()
                        if info["job_type"] == "sorted_reduce" and not info["speculative"]
                        and job_id not in original_sorted_reduce_jobs
                    }

                wait(lambda: bool(get_intermediate_generation_jobs()))
                op.suspend()
                # If speculation has already started, return to a single original job
                # before waiting for a queued candidate.
                for job_id, info in op.get_running_jobs().items():
                    if info["job_type"] == "sorted_reduce" and info["speculative"]:
                        abort_job(job_id)
                intermediate_generation_jobs = get_intermediate_generation_jobs()
                wait_breakpoint(
                    op,
                    "sorted_reduce",
                    check_fn=lambda jobs: intermediate_generation_jobs.issubset(jobs),
                )
                # Suspension prevents the speculative candidate from being scheduled
                # before its cookie is invalidated by the second replay.
                wait(lambda: get_sorted_reduce_task()["speculative_job_counter"]["pending"] > 0)
            else:
                op.suspend()

            # Let the second replay register its incompatible output while scheduling is
            # suspended, so its invalidation precedes speculative candidate scheduling.
            events.release_breakpoint("replay", job_id=replay_jobs[1])
            wait(lambda: get(op.get_path() + "/@progress/reduce_combiner/completed/total") == 2)
            # The completed job event has registered both incompatible replay outputs
            # in the controller before scheduling resumes.
            op.resume()
            if partition_reopened:
                # Exercise scheduling of the speculative candidate after its cookie
                # has been invalidated.
                wait(lambda: get_sorted_reduce_task()["speculative_job_counter"]["running"] > 0)

        events.release_breakpoint("partition_reduce")
        # All replay breakpoints have been released above, so no regenerated output
        # remains blocked inside a job while operation completion is tracked.
        op.track()

        if not replay_before_completion:
            assert get(op.get_path() + "/@progress/reduce_combiner/lost") == 0
        assert get(op.get_path() + "/@progress/sorted_reduce/total") == original_sorted_reduce_count
        assert_items_equal(read_table("//tmp/t_out"), rows)


##################################################################


class TestSchedulerMapReduceDeterminism(TestSchedulerMapReduceBase):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "map_reduce_operation_options": {
                "min_uncompressed_block_size": 1,
            },
        }
    }

    @authors("apollo1321")
    def test_map_deterministic_job_lost(self):
        """
        Test the deterministic behavior of the "partition_map" job to ensure
        that it triggers no false-positive alerts.

        Given that only a single user_slot is provided, the jobs are executed
        sequentially in the specified order:

          input       =| x=1 y=2 | x=2 y=3 |     -> [partition_map]    -> | a=2 b=3 x=1 c=10 d=20 | x=7 b=4 |
          partition[0]=| a=2 b=3 x=1 c=10 d=20 | -> [partition_reduce] -> | a=2 b=3 x=1 c=10 d=20 |
          partition[1]=CHUNK LOST                -> [partition_reduce] -> ERROR
          input       =| x=1 y=2 | x=2 y=3 |     -> [partition_map]    -> | x=1 c=10 b=3 d=20 a=2 | b=4 x=7 |
          partition[1]=| x=7 b=4 |               -> [partition_reduce] -> | x=7 b=4 |

        Importantly, the ordering of columns within each row does not
        influence the outcome of the hash digest calculations. This is due to
        the internal sorting of row values by their respective header names
        before computation.

        For each value, the hash-sum is updated using a tuple of
        (column_name, column_type, data), ensuring the consistency of the hash
        value across different job runs.
        """

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}, {"x": 2, "y": 3}])

        reducer_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("reducer_started"),
                events_on_fs().wait_event_cmd("continue_reducer"),
            ]
        )

        mapper_cmd = """
if [[ ${YT_TASK_JOB_INDEX} == 0 ]]; then
    echo 'a=2\tb=3\tx=1\tc=10\td=20\nx=7\tb=4'
else
    echo 'x=1\tc=10\tb=3\td=20\ta=2\nb=4\tx=7'
fi
"""

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=reducer_cmd,
            mapper_command=mapper_cmd,
            spec={
                "enable_intermediate_output_recalculation": True,
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "partition_count": 2,
                "resource_limits": {"user_slots": 1},
                "mapper": {"format": "dsv"},
                "reducer": {"format": "dsv"}
            },
            track=False,
        )

        events_on_fs().wait_event("reducer_started", timeout=datetime.timedelta(1000))
        self._ban_nodes_with_intermediate_chunks()
        events_on_fs().notify_event("continue_reducer")

        op.track()

        assert ls(op.get_path() + "/@alerts") == ["lost_intermediate_chunks"]

        tasks = get(op.get_path() + "/@progress/tasks")

        assert len(tasks) == 2

        assert tasks[0]["task_name"] == "partition_map(0)"
        assert tasks[0]["received_output_digest_count"] == 2

        assert tasks[1]["task_name"] == "partition_reduce"
        assert tasks[1]["received_output_digest_count"] == 0

        assert get(op.get_path() + "/@progress/partition_map/total") == 1
        assert get(op.get_path() + "/@progress/partition_map/lost") == 1

        assert get(op.get_path() + "/@progress/partition_reduce/total") == 2
        assert get(op.get_path() + "/@progress/partition_reduce/aborted/total") >= 1

        assert_items_equal(
            read_table("//tmp/t_out"),
            [{"x": "1", "a": "2", "b": "3", "c": "10", "d": "20"}, {"x": "7", "b": "4"}]
        )

    @authors("apollo1321")
    @pytest.mark.parametrize("error_type", ["header", "value", "type", "row_reorder", "line_count"])
    def test_map_non_deterministic_job_lost(self, error_type):
        """
        Test the non-determhnistih behavior of the "partition_map" job to
        ensure that it triggers alert.

        As we provide only single user_slot, jobs are executed sequentially, in
        the following order:

          [partition_map] -> [{"x": 0, "y": 1}, {"x": 2, "y": 3}]
          partition[0] -> [partition_reduce],  -> [{"x": 0, "y": 1}]
          partition[1] CHUNK LOST -> [partition_reduce]-> ERROR
          [partition_map] -> INCONSISTENT OUTPUT
          partition[1] -> [partition_reduce] -> UNDEFINED OUTPUT
        """

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 0, "y": 1}])

        reducer_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("reducer_started"),
                events_on_fs().wait_event_cmd("continue_reducer"),
            ]
        )

        first_output = '{"x": 0, "y": 1}\n{"x": 2, "y": 3}'

        if error_type == "header":
            second_output = '{"x": 0, "yy": 1}\n{"xx": 2, "y": 3}'
        elif error_type == "value":
            second_output = '{"x": 0, "y": 1}\n{"x": 3, "y": 3}'
        elif error_type == "type":
            second_output = '{"x": "0", "y": 1}\n{"x": 2, "y": 3}'
        elif error_type == "row_reorder":
            second_output = '{"x": 2, "y": 3}\n{"x": "0", "y": 1}'
        elif error_type == "line_count":
            second_output = '{"x": "0", "y": 1}'

        mapper_cmd = f"""
if [[ ${{YT_TASK_JOB_INDEX}} == 0 ]]; then
    echo '{first_output}'
else
    echo '{second_output}'
fi
"""

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=reducer_cmd,
            mapper_command=mapper_cmd,
            spec={
                "enable_intermediate_output_recalculation": True,
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "partition_count": 2,
                "resource_limits": {"user_slots": 1},
                "mapper": {"format": "json"},
                "reducer": {"format": "json"}
            },
            track=False,
        )

        events_on_fs().wait_event("reducer_started", timeout=datetime.timedelta(1000))
        self._ban_nodes_with_intermediate_chunks()
        events_on_fs().notify_event("continue_reducer")

        op.track()

        tasks = get(op.get_path() + "/@progress/tasks")
        assert len(tasks) == 2
        assert tasks[0]["task_name"] == "partition_map(0)"
        assert tasks[0]["received_output_digest_count"] == 2
        assert tasks[1]["task_name"] == "partition_reduce"
        assert tasks[1]["received_output_digest_count"] == 0

        assert sorted(ls(op.get_path() + "/@alerts")) == ["job_is_not_deterministic", "lost_intermediate_chunks"]

        assert get(op.get_path() + "/@progress/partition_map/total") == 1
        assert get(op.get_path() + "/@progress/partition_map/lost") == 1

        assert get(op.get_path() + "/@progress/partition_reduce/total") == 2
        assert get(op.get_path() + "/@progress/partition_reduce/aborted/total") >= 1

    @authors("apollo1321", "dann239")
    @pytest.mark.parametrize("enable_chunk_probation", [False, True])
    def test_map_job_lost_without_recalculation(self, enable_chunk_probation):
        """
        Test that "partition_map" job output digest is not computed when
        recalculation is disabled.

        As we provide only single user_slot, jobs are executed sequentially, in
        the following order:
          [partition_map] -> [{"x": 1, "y": 2}, {"x": 2, "y": 3}]
          [partition_reduce], partition 0 -> [{"x": 1, "y": 2}]
          [partition_reduce], partition 1 -> ERROR, CHUNK LOST
        """

        if enable_chunk_probation:
            skip_if_component_old(self.Env, (26, 3), "controller-agent")
            update_controller_agent_config("enable_chunk_probation_for_fail_tactics", True)

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}, {"x": 2, "y": 3}])

        reducer_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("reducer_started"),
                events_on_fs().wait_event_cmd("continue_reducer"),
            ]
        )

        mapper_cmd = "cat"

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=reducer_cmd,
            mapper_command=mapper_cmd,
            spec={
                "enable_intermediate_output_recalculation": False,
                "unavailable_chunk_tactics": "fail",
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "partition_count": 2,
                "resource_limits": {"user_slots": 1},
            },
            track=False,
        )

        events_on_fs().wait_event("reducer_started", timeout=datetime.timedelta(1000))
        update_controller_agent_config("chunk_location_throttler/limit", 0.0)
        self._ban_nodes_with_intermediate_chunks()
        events_on_fs().notify_event("continue_reducer")
        if enable_chunk_probation:
            count_path = op.get_path() + "/@progress/estimated_input_statistics/unavailable_chunk_count"
            wait(lambda: get(count_path, default=0) > 0, timeout=60)
            remove("//sys/controller_agents/config/chunk_location_throttler")

        with raises_yt_error("Intermediate chunk is unavailable"):
            op.track()

        tasks = get(op.get_path() + "/@progress/tasks")
        assert len(tasks) >= 1
        assert tasks[0]["task_name"] == "partition_map(0)"
        assert tasks[0]["received_output_digest_count"] == 0

    @authors("apollo1321")
    def test_map_job_lost_trivial(self):
        """
        Test that "partition_map" job output digest is not computed when
        map phase of map-reduce operation is trivial.
        """

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}, {"x": 2, "y": 3}])

        reducer_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("reducer_started"),
                events_on_fs().wait_event_cmd("continue_reducer"),
            ]
        )

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=reducer_cmd,
            spec={
                "enable_intermediate_output_recalculation": True,
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "partition_count": 2,
                "resource_limits": {"user_slots": 1},
            },
            track=False,
        )

        events_on_fs().wait_event("reducer_started", timeout=datetime.timedelta(1000))
        self._ban_nodes_with_intermediate_chunks()
        events_on_fs().notify_event("continue_reducer")

        op.track()

        tasks = get(op.get_path() + "/@progress/tasks")
        assert len(tasks) >= 1
        assert tasks[0]["task_name"] == "partition(0)"
        assert tasks[0]["received_output_digest_count"] == 0

    @authors("apollo1321")
    def test_map_job_lost_multilevel_shuffle(self):
        """
        Test that digest is not computed for "partition" tasks in multilevel shuffle.
        """

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [
            {"x": 1, "y": True},
            {"x": 2, "y": False},
            {"x": 3, "y": True}
        ])

        format = yson.YsonString(b"skiff")
        format.attributes["table_skiff_schemas"] = [{
            "wire_type": "tuple",
            "children": [
                {
                    "wire_type": "int64",
                    "name": "x",
                },
                {
                    "wire_type": "boolean",
                    "name": "y",
                },
            ],
        }]

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command="cat",
            mapper_command="cat",
            spec={
                "enable_intermediate_output_recalculation": True,
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "partition_count": 3,
                "max_partition_factor": 2,
                "resource_limits": {"user_slots": 1},
                "mapper": {"format": format},
                "reducer": {"format": format}
            },
            track=False,
        )

        op.track()

        tasks = get(op.get_path() + "/@progress/tasks")
        assert len(tasks) == 3

        assert tasks[0]["task_name"] == "partition_map(0)"
        assert tasks[0]["received_output_digest_count"] == 1

        assert tasks[1]["task_name"] == "partition(1)"
        assert tasks[1]["received_output_digest_count"] == 0

        assert tasks[2]["task_name"] == "partition_reduce"
        assert tasks[2]["received_output_digest_count"] == 0

        assert_items_equal(
            read_table("//tmp/t_out"),
            [{"x": 1, "y": True}, {"x": 2, "y": False}, {"x": 3, "y": True}]
        )

    @authors("apollo1321")
    def test_map_job_lost_with_intermediate_output(self):
        """
        Verify that the digest computation excludes intermediate mapper output
        tables.
        """

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        create("table", "//tmp/t_out_mapper")

        write_table("//tmp/t_in", [
            {"x": 1, "y": 3},
            {"x": 2, "y": 4},
        ])

        reducer_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("reducer_started"),
                events_on_fs().wait_event_cmd("continue_reducer"),
            ]
        )

        mapper_cmd = """
if [[ ${YT_TASK_JOB_INDEX} == 0 ]]; then
    echo '{"x": 5, "y": 6}\n{"x": 7, "y": 8}'
    echo '{"a": 8, "b": 9}\n{"a": 10, "b": 11}' > /proc/self/fd/4
else
    echo '{"x": 5, "y": 6}\n{"x": 7, "y": 8}'
    echo '{"a": 0, "b": 0}\n{"a": 0, "c": 0}' > /proc/self/fd/4
fi
"""

        op = map_reduce(
            in_="//tmp/t_in",
            out=["//tmp/t_out_mapper", "//tmp/t_out"],
            reduce_by="x",
            sort_by="x",
            reducer_command=reducer_cmd,
            mapper_command=mapper_cmd,
            spec={
                "enable_intermediate_output_recalculation": True,
                "enable_partitioned_data_balancing": False,
                "mapper_output_table_count": 1,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "partition_count": 2,
                "resource_limits": {"user_slots": 1},
                "mapper": {"format": "json"},
                "reducer": {"format": "json"}
            },
            track=False,
        )

        events_on_fs().wait_event("reducer_started", timeout=datetime.timedelta(1000))
        self._ban_nodes_with_intermediate_chunks()
        events_on_fs().notify_event("continue_reducer")

        op.track()

        tasks = get(op.get_path() + "/@progress/tasks")
        assert len(tasks) == 2
        assert tasks[0]["task_name"] == "partition_map(0)"
        assert tasks[0]["received_output_digest_count"] == 2
        assert tasks[1]["task_name"] == "partition_reduce"
        assert tasks[1]["received_output_digest_count"] == 0

        assert sorted(ls(op.get_path() + "/@alerts")) == ["lost_intermediate_chunks"]

        assert get(op.get_path() + "/@progress/partition_map/total") == 1
        assert get(op.get_path() + "/@progress/partition_map/lost") == 1

        assert get(op.get_path() + "/@progress/partition_reduce/total") == 2
        assert get(op.get_path() + "/@progress/partition_reduce/aborted/total") >= 1

        assert_items_equal(
            read_table("//tmp/t_out"),
            [{"x": 5, "y": 6}, {"x": 7, "y": 8}]
        )

        assert_items_equal(
            read_table("//tmp/t_out_mapper"),
            [{"a": 8, "b": 9}, {"a": 10, "b": 11}]
        )

    @authors("apollo1321")
    def test_reduce_combiner_non_deterministic_job_lost(self):
        """
        Test the non-deterministic behavior of the "reduce_combiner" job to
        ensure that it triggers alert.

        As we provide only single user_slot, jobs are executed sequentially, in
        the following order:

          input=[{"x": 0, "y": 1}, {"x": 2, "y": 3}] -> [partition_map]   -> [{"x": 0, "y": 1}, {"x": 2, "y": 3}]
          partition[0]=[{"x": 0, "y": 1}]            -> [reduce_combiner] -> [{"x": 0, "y": 1}]
          partition[1]=[{"x": 2, "y": 3}]            -> [reduce_combiner] -> [{"x": 2, "y": 3}]
          partition`[0]=[{"x": 0, "y": 10}]          -> [sorted_reduce]   -> [{"z": 20}]
          partition`[1]=CHUNK LOST                   -> [sorted_reduce]   -> ERROR
          input=[{"x": 0, "y": 1}, {"x": 2, "y": 3}] -> [partition_map]   -> [{"x": 0, "y": 1}, {"x": 2, "y": 3}]
          partition[0]=[{"x": 0, "y": 1}]            -> [reduce_combiner] -> [{"x": 0, "y": 1}]
          partition[1]=[{"x": 2, "y": 3}]            -> [reduce_combiner] -> INCONSISTENT OUTPUT
          partition`[1]=INCONSISTENT DATA            -> [sorted_reduce]   -> UNDEFINED OUTPUT
        """

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 0, "y": 1}, {"x": 2, "y": 3}])

        reducer_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("reducer_started"),
                events_on_fs().wait_event_cmd("continue_reducer"),
            ]
        )

        mapper_cmd = "cat"
        reduce_combiner_cmd = """
if [[ ${YT_TASK_JOB_INDEX} != 3 ]]; then
    cat
else
    echo '{"x": 2, "y": 4}'
fi
"""

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=reducer_cmd,
            mapper_command=mapper_cmd,
            reduce_combiner_command=reduce_combiner_cmd,
            spec={
                "enable_intermediate_output_recalculation": True,
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "partition_count": 2,
                "resource_limits": {"user_slots": 1},
                "mapper": {"format": "json"},
                "reducer": {"format": "json"},
                "reduce_combiner": {"format": "json"},
                "force_reduce_combiners": True,
            },
            track=False,
        )

        events_on_fs().wait_event("reducer_started", timeout=datetime.timedelta(1000))
        self._ban_nodes_with_intermediate_chunks(ban_all=True)
        events_on_fs().notify_event("continue_reducer")

        op.track()

        tasks = get(op.get_path() + "/@progress/tasks")
        assert len(tasks) == 3
        assert tasks[0]["task_name"] == "partition_map(0)"
        assert tasks[0]["received_output_digest_count"] == 2
        assert tasks[1]["task_name"] == "reduce_combiner"
        assert tasks[1]["received_output_digest_count"] == 4
        assert tasks[2]["task_name"] == "sorted_reduce"
        assert tasks[2]["received_output_digest_count"] == 0

        alerts = ls(op.get_path() + "/@alerts")
        # NB: There may be another alert: "invalidated_job_found"
        assert "job_is_not_deterministic" in alerts
        assert "lost_intermediate_chunks" in alerts

        assert get(op.get_path() + "/@progress/partition_map/total") == 1
        assert get(op.get_path() + "/@progress/partition_map/lost") == 1

        assert get(op.get_path() + "/@progress/reduce_combiner/total") == 2
        assert get(op.get_path() + "/@progress/reduce_combiner/lost") == 2

        assert get(op.get_path() + "/@progress/sorted_reduce/total") == 2
        # NB: There is a race condition between the completion of the sorted_reduce task
        # and node unregistering. The number of aborted jobs can be either 1 or 2.
        assert get(op.get_path() + "/@progress/sorted_reduce/aborted/total") >= 1

    @authors("coteeq")
    @pytest.mark.xfail(
        reason="This little maneuver is gonna cost us sizeof(NProto::TDataStatistics) "
        "bytes for each job (112 at the time of writing), since we will need to store these"
        "statistics for all restartable jobs"
    )
    def test_regenerate_in_data_flow(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"x": 1, "y": 2}, {"x": 2, "y": 3}])

        reducer_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("reducer_started"),
                events_on_fs().wait_event_cmd("continue_reducer"),
            ]
        )

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by="x",
            sort_by="x",
            reducer_command=reducer_cmd,
            spec={
                "enable_intermediate_output_recalculation": True,
                "enable_partitioned_data_balancing": False,
                "intermediate_data_replication_factor": 1,
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "partition_count": 2,
                "resource_limits": {"user_slots": 1},
            },
            track=False,
        )

        events_on_fs().wait_event("reducer_started", timeout=datetime.timedelta(1000))
        self._ban_nodes_with_intermediate_chunks()
        events_on_fs().notify_event("continue_reducer")

        op.track()

        data_flow = get(op.get_path() + "/@progress/data_flow")

        def find_edge(src, dst):
            matching = [edge for edge in data_flow if edge["source_name"] == src and edge["target_name"] == dst]
            assert len(matching) == 1
            return matching[0]

        source_row_count = find_edge("source", "partition(0)")["job_data_statistics"]["row_count"]
        output_row_count = find_edge("partition_reduce", "sink")["job_data_statistics"]["row_count"]

        assert source_row_count == output_row_count


##################################################################


class TestMaxPartitionCount(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 5
    NUM_SCHEDULERS = 1

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "sort_operation_options": {
                "max_new_partition_count": 5,
                "max_partition_count": 5,
            }
        }
    }

    @authors("apollo1321")
    def test_pivot_keys_count_exceeds_limits(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")

        rows = [{"key": "%02d" % key} for key in range(50)]
        write_table("//tmp/t1", rows)

        with raises_yt_error("Pivot keys count .* exceeds maximum number of pivot keys .*"):
            sort(
                in_="//tmp/t1",
                out="//tmp/t2",
                sort_by=["key"],
                spec={
                    "pivot_keys": [["01"], ["05"], ["10"], ["15"], ["20"]],
                },
            )


##################################################################


class TestPartitionsMerging(TestSchedulerMapReduceBase):
    NUM_TEST_PARTITIONS = 10
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "enable_operation_progress_archivation": False,
            "operation_options": {
                "min_uncompressed_block_size": 1,
                "min_partition_weight": 1,
                "default_partition_data_weight_for_merging": 50,
            },
        }
    }

    FILTERING_MAPPER = b"""
python3 -c '
import sys
import json

for line in sys.stdin:
    row = json.loads(line.strip())
    x_value = int(row["x"])
    if x_value % 10 == 0:
        print(json.dumps({"x": x_value // 10}))
'"""

    @authors("apollo1321")
    @pytest.mark.parametrize("enable_final_partitions_merging", [False, True])
    def test_many_empty_partitions_on_multiple_levels(self, enable_final_partitions_merging):
        create("table", "//tmp/t_in")
        # 10 rows of 9 bytes make 1 + 90 = 91 final partitions: a 3-level tree with max_partition_factor 5.
        rows = [{"x": i} for i in range(10)]
        write_table("<append=%true>//tmp/t_in", rows)
        op = map_reduce(
            in_="//tmp/t_in",
            out="<create=%true>//tmp/t_out",
            reduce_by=["x"],
            reducer_command="cat",
            spec={
                "partition_data_weight": 1,
                "max_partition_factor": 5,
                "enable_final_partitions_merging": enable_final_partitions_merging,
                # COMPAT(apollo1321)
                "use_new_partitions_heuristic": self.Env.get_component_version("ytserver-controller-agent").abi < (25, 3)
            } | ({"partition_data_weight_for_merging": 20} if enable_final_partitions_merging else {}),
        )
        tasks = get_operation(op.id, attributes=["progress"])["progress"]["tasks"]
        assert len(tasks) == 4
        for i, task in enumerate(tasks[:3]):
            assert task["task_name"] == f"partition({i})"
        assert tasks[3]["task_name"] == "partition_reduce"
        assert_items_equal(read_table("//tmp/t_out"), rows)

    @authors("apollo1321")
    def test_final_partitions_merging_invalid_spec(self):
        with raises_yt_error("Option .* cannot be specified when \"enable_final_partitions_merging\" is enabled"):
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                reduce_by=["x"],
                sort_by=["x", "y"],
                reducer_command="cat",
                spec={
                    "enable_final_partitions_merging": True,
                    "partition_count": 100,
                },
            )

        with raises_yt_error("Option .* cannot be specified when \"enable_final_partitions_merging\" is enabled"):
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                reduce_by=["x"],
                sort_by=["x", "y"],
                reducer_command="cat",
                spec={
                    "enable_final_partitions_merging": True,
                    "pivot_keys": [["01"], ["43"]],
                },
            )

        with raises_yt_error("Option .* cannot be greater than .*"):
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                reduce_by=["x"],
                sort_by=["x", "y"],
                reducer_command="cat",
                spec={
                    "enable_final_partitions_merging": True,
                    "partition_data_weight_for_merging": 2**30,
                    "data_weight_per_sort_job": 2**28,
                },
            )

        with raises_yt_error("Option .* cannot be specified when \"enable_final_partitions_merging\" is not enabled"):
            map_reduce(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                reduce_by=["x"],
                sort_by=["x", "y"],
                reducer_command="cat",
                spec={
                    "enable_final_partitions_merging": False,
                    "partition_data_weight_for_merging": 80,
                },
            )

    @authors("apollo1321")
    @pytest.mark.parametrize("enable_final_partitions_merging", [False, True])
    @pytest.mark.parametrize("use_default_partition_data_weight_for_merging", [False, True])
    def test_final_partitions_merging(self, enable_final_partitions_merging, use_default_partition_data_weight_for_merging):
        if use_default_partition_data_weight_for_merging and not enable_final_partitions_merging:
            pytest.skip("Default partition data weight for merging only applies when merging is enabled")

        create("table", "//tmp/t_in")

        rows = [{"x": i} for i in range(100)]
        write_table("<append=%true>//tmp/t_in", rows)

        op = map_reduce(
            in_="//tmp/t_in",
            out="<create=%true>//tmp/t_out",
            reduce_by=["x"],
            reducer_command="cat",
            mapper_command=self.FILTERING_MAPPER,
            spec={
                "enable_final_partitions_merging": enable_final_partitions_merging,
                "mapper": {"format": "json"},
                "map_job_io": {"table_writer": {"block_size": 1}},
            } | ({
                "partition_data_weight_for_merging": 100,
            } if not use_default_partition_data_weight_for_merging and enable_final_partitions_merging else {}),
        )

        progress = get_operation(op.id, attributes=["progress"])["progress"]

        assert_items_equal(read_table("//tmp/t_out"), [{"x": i} for i in range(10)])

        actual_partition_count = progress["partitions"]["total"]
        assert progress["partitions"]["completed"] == actual_partition_count
        assert progress["partition_reduce"]["total"] <= actual_partition_count

        assert len(progress["tasks"]) == 2

        if enable_final_partitions_merging:
            expected_partition_count = 2 if use_default_partition_data_weight_for_merging else 1
            assert actual_partition_count == expected_partition_count
            assert progress["partition_reduce"]["total"] == expected_partition_count
        else:
            assert actual_partition_count > 5
            assert progress["partition_reduce"]["total"] > 1

    @authors("apollo1321")
    def test_final_partitions_merging_limit_map_reduce(self):
        create("table", "//tmp/t_in")

        rows = [{"x": i} for i in range(100)]
        write_table("<append=%true>//tmp/t_in", rows)

        map_job_count = 6
        op = map_reduce(
            in_="//tmp/t_in",
            out="<create=%true>//tmp/t_out",
            reduce_by=["x"],
            reducer_command="cat",
            mapper_command=self.FILTERING_MAPPER,
            spec={
                "enable_final_partitions_merging": True,
                "mapper": {"format": "json"},
                "map_job_count": map_job_count,
                "partition_data_weight": 35,
                "partition_data_weight_for_merging": 35,
            },
        )

        progress = get_operation(op.id, attributes=["progress"])["progress"]

        assert_items_equal(read_table("//tmp/t_out"), [{"x": i} for i in range(10)])

        actual_partition_count = progress["partitions"]["total"]
        assert progress["partitions"]["completed"] == actual_partition_count
        assert progress["partition_reduce"]["total"] <= actual_partition_count

        assert len(progress["tasks"]) == 2
        assert actual_partition_count == 3

    @authors("apollo1321")
    def test_final_partitions_merging_limit_sort(self):
        create("table", "//tmp/t_in")

        rows = [{"x": i} for i in range(100)]
        write_table("<append=%true>//tmp/t_in", rows)

        op = sort(
            in_="//tmp/t_in",
            out="<create=%true>//tmp/t_out",
            sort_by=["x"],
            spec={
                "enable_final_partitions_merging": True,
                "partition_data_weight": 35,
                "partition_job_count": 3,
                "partition_data_weight_for_merging": 600,
            },
        )

        progress = get_operation(op.id, attributes=["progress"])["progress"]

        assert read_table("//tmp/t_out") == [{"x": i} for i in range(100)]

        actual_partition_count = progress["partitions"]["total"]
        assert progress["partitions"]["completed"] == actual_partition_count
        assert progress["final_sort"]["total"] <= actual_partition_count

        assert len(progress["tasks"]) == 2
        assert actual_partition_count == 2

    @authors("apollo1321")
    def test_final_partitions_merging_with_lost_intermediate_data(self):
        create("table", "//tmp/t_in")

        rows = [{"x": i} for i in range(100)]
        write_table("<append=%true>//tmp/t_in", rows)

        reducer_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("reducer_started"),
                events_on_fs().wait_event_cmd("continue_reducer"),
            ]
        )

        map_job_count = 3
        op = map_reduce(
            in_="//tmp/t_in",
            out="<create=%true>//tmp/t_out",
            reduce_by=["x"],
            reducer_command=reducer_cmd,
            mapper_command=self.FILTERING_MAPPER,
            spec={
                "enable_intermediate_output_recalculation": True,
                "enable_final_partitions_merging": True,
                "intermediate_data_replication_factor": 1,
                "map_job_count": map_job_count,
                "mapper": {"format": "json"},
                "partition_data_weight": 50,
                "partition_data_weight_for_merging": 50,
                "resource_limits": {"user_slots": 1},
                "sort_job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
            },
            track=False,
        )

        events_on_fs().wait_event("reducer_started", timeout=datetime.timedelta(1000))
        self._ban_nodes_with_intermediate_chunks(ban_all=True)
        events_on_fs().notify_event("continue_reducer")

        op.track()

        assert ls(op.get_path() + "/@alerts") == ["lost_intermediate_chunks"]

        assert_items_equal(read_table("//tmp/t_out"), [{"x": i} for i in range(10)])

        progress = get_operation(op.id, attributes=["progress"])["progress"]

        assert len(progress["tasks"]) == 2

        assert progress["partition_map"]["total"] == map_job_count
        assert progress["partition_map"]["lost"] == map_job_count
        assert progress["partition_reduce"]["total"] == 2
        assert progress["partition_reduce"]["completed"]["total"] == 2
        assert progress["partition_reduce"]["aborted"]["total"] >= 1

        assert progress["partitions"]["completed"] == 2
        assert progress["partitions"]["total"] == 2

    @authors("dann239")
    def test_lost_combiner_output_in_merged_partitions(self):
        create("table", "//tmp/t_in")
        # The reducer must be able to write its output with two of the three nodes banned.
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})
        rows = [{"x": i} for i in range(100)]
        write_table("//tmp/t_in", rows)

        op = map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            reduce_by=["x"],
            mapper_command="cat",
            reduce_combiner_command=with_breakpoint("BREAKPOINT; cat"),
            reducer_command="cat",
            spec={
                "map_job_count": 1,
                "enable_final_partitions_merging": True,
                "partition_data_weight": 100,
                "partition_data_weight_for_merging": 10000,
                "force_reduce_combiners": True,
                "intermediate_data_replication_factor": 1,
            },
            track=False,
        )

        combiner, = wait_breakpoint(op)
        assert len(yson.loads(get_job_spec(combiner))["job_spec_ext"]["partition_tags"]) > 1

        # Keep the reducer from reading the combiner's output before we lose it.
        op.suspend()
        release_breakpoint()
        wait(lambda: get(op.get_path() + "/@progress/reduce_combiner/completed/total", default=0) == 1)
        self._ban_nodes_with_intermediate_chunks(ban_all=True)
        op.resume()
        op.track(timeout=datetime.timedelta(minutes=1))

        assert get(op.get_path() + "/@progress/reduce_combiner/lost") > 0
        assert_items_equal(read_table("//tmp/t_out"), rows)

    @authors("apollo1321")
    @pytest.mark.parametrize("data_weight_per_sort_job", [500, 2100, 30000])
    @pytest.mark.parametrize("operation", ["map_reduce", "sort"])
    def test_final_partitions_merging_stress(self, data_weight_per_sort_job, operation):
        sync_create_cells(1)
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

        create("table", "//tmp/t_in")
        create(
            "table",
            "//tmp/t_out",
            attributes={
                "schema": [
                    {"name": "x", "type": "string", "sort_order": "ascending"},
                ]
            },
        )

        def sample_size():
            rand = random.random()

            if rand < 0.05:
                return 5000
            elif rand < 0.55:
                value = random.gauss(10, 10)
            else:
                value = random.gauss(230, 50)

            return max(1, int(value))

        rows = []
        for _ in range(20):
            duplicate_rows = random.choices(rows, k=min(len(rows), 3))
            rows_batch = [{"x": make_random_string(sample_size())} for _ in range(10 - len(duplicate_rows))] + duplicate_rows
            write_table("<append=%true>//tmp/t_in", rows_batch)
            rows += rows_batch

        data_weight = get("//tmp/t_in/@data_weight")

        common_args = {
            "in_": "//tmp/t_in",
            "out": "//tmp/t_out",
        }

        common_spec = {
            "data_weight_per_sort_job": data_weight_per_sort_job,
            "enable_final_partitions_merging": True,
        }

        match operation:
            case "map_reduce":
                op = map_reduce(
                    **common_args,
                    reduce_by=["x"],
                    reducer_command="cat",
                    spec=common_spec | {
                        "map_job_io": {
                            "table_writer": {
                                "block_size": 128,
                                "desired_chunk_size": 1,
                            }
                        },
                        "data_weight_per_map_job": data_weight // random.randint(1, 3),
                        "compute_pivot_keys_from_samples": True,
                    },
                )
            case "sort":
                op = sort(
                    **common_args,
                    sort_by=["x"],
                    spec=common_spec | {
                        "partition_job_io": {
                            "table_writer": {
                                "block_size": 128,
                                "desired_chunk_size": 1,
                            }
                        },
                        "data_weight_per_partition_job": data_weight // random.randint(1, 3),
                    },
                )
            case _:
                assert False

        assert read_table("//tmp/t_out") == sorted(rows, key=lambda row : row["x"])

        checked_jobs = []

        def fetch_jobs():
            nonlocal checked_jobs
            jobs = list_jobs(op.id, attributes=["type", "statistics"])["jobs"]
            checked_jobs = [job for job in jobs if job["type"] not in ("sorted_merge", "sorted_reduce", "partition")]
            return jobs and all("data" in job.get("statistics", {}) for job in checked_jobs)

        wait(fetch_jobs)
        for job in checked_jobs:
            statistics = job["statistics"]
            assert statistics["data"]["input"]["chunk_count"]["sum"] == 1 or \
                statistics["data"]["input"]["data_weight"]["sum"] <= data_weight_per_sort_job, job["id"]


##################################################################


class TestSchedulerMapReduceCodegenComparator(TestSchedulerMapReduceBase):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 5
    NUM_SCHEDULERS = 1

    @authors("pavook")
    @pytest.mark.parametrize("comparator", ["generic", "codegen"])
    @pytest.mark.parametrize("reduce_key_count,sort_key_count", [(1, 1), (1, 2), (2, 2)])
    @with_push_based_shuffle()
    def test_map_reduce_with_codegen_comparator(self, comparator, reduce_key_count, sort_key_count):
        create(
            "table",
            "//tmp/t_in",
            attributes={
                "schema": [
                    {"name": "key1", "type": "int64"},
                    {"name": "key2", "type": "string"},
                    {"name": "value", "type": "int64"},
                ]
            },
        )
        create("table", "//tmp/t_out")

        rows = [
            {"key1": 2, "key2": "b", "value": 1},
            {"key1": 1, "key2": "a", "value": 2},
            {"key1": 1, "key2": "b", "value": 3},
            {"key1": 2, "key2": "a", "value": 4},
            {"key1": 1, "key2": "a", "value": 5},
        ]
        write_table("//tmp/t_in", rows)

        spec = {
            "partition_count": 1,
            "max_failed_job_count": 1,
        }
        spec["enable_codegen_comparator"] = comparator == "codegen"

        key_names = ["key1", "key2"]
        map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            sort_by=key_names[:sort_key_count],
            reduce_by=key_names[:reduce_key_count],
            reducer_command="cat",
            spec=spec,
        )

        result = read_table("//tmp/t_out")
        # Only check that output is sorted by the columns specified in sort_by
        keys = [tuple(r[key_names[i]] for i in range(sort_key_count)) for r in result]
        assert keys == sorted(keys)

    @authors("pavook")
    @pytest.mark.parametrize("comparator", ["generic", "codegen"])
    @pytest.mark.parametrize("key_type", ["int64", "uint64", "string", "double"])
    @with_push_based_shuffle()
    def test_map_reduce_codegen_comparator_various_types(self, comparator, key_type):
        create(
            "table",
            "//tmp/t_in",
            attributes={
                "schema": [
                    {"name": "key", "type": key_type},
                    {"name": "value", "type": "int64"},
                ]
            },
        )
        create("table", "//tmp/t_out")

        if key_type == "int64":
            rows = [{"key": 3, "value": 1}, {"key": 1, "value": 2}, {"key": 2, "value": 3}]
            expected_keys = [1, 2, 3]
        elif key_type == "uint64":
            rows = [{"key": 3, "value": 1}, {"key": 1, "value": 2}, {"key": 2, "value": 3}]
            expected_keys = [1, 2, 3]
        elif key_type == "string":
            rows = [{"key": "c", "value": 1}, {"key": "a", "value": 2}, {"key": "b", "value": 3}]
            expected_keys = ["a", "b", "c"]
        elif key_type == "double":
            rows = [{"key": 3.0, "value": 1}, {"key": 1.0, "value": 2}, {"key": 2.0, "value": 3}]
            expected_keys = [1.0, 2.0, 3.0]

        write_table("//tmp/t_in", rows)

        spec = {
            "partition_count": 1,
            "max_failed_job_count": 1,
            "enable_codegen_comparator": comparator == "codegen",
        }

        map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            sort_by="key",
            reduce_by="key",
            reducer_command="cat",
            spec=spec,
        )

        result = read_table("//tmp/t_out")
        result_keys = [r["key"] for r in result]
        assert result_keys == expected_keys

    @authors("pavook")
    @pytest.mark.parametrize("comparator", ["generic", "codegen"])
    def test_map_reduce_with_reduce_combiner_codegen(self, comparator):
        create(
            "table",
            "//tmp/t_in",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64"},
                    {"name": "value", "type": "int64"},
                ]
            },
        )
        create("table", "//tmp/t_out")

        rows = [{"key": i % 3, "value": i} for i in range(100)]
        write_table("//tmp/t_in", rows)

        spec = {
            "partition_count": 1,
            "data_size_per_sort_job": 1,
            "max_failed_job_count": 1,
            "force_reduce_combiners": True,
            "enable_codegen_comparator": comparator == "codegen"
        }

        map_reduce(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            sort_by="key",
            reduce_by="key",
            reduce_combiner_command="cat",
            reducer_command="cat",
            spec=spec,
        )

        result = read_table("//tmp/t_out")
        assert len(result) == 100
        keys = [r["key"] for r in result]
        assert keys == sorted(keys)

    @authors("pavook")
    @pytest.mark.parametrize("comparator", ["generic", "codegen"])
    def test_map_reduce_codegen_with_bypass_stream(self, comparator):
        """
        This test verifies that schema selection for codegen works correctly
        when bypass streams are present (it should use the first reducer input table,
        not the bypass table).
        """
        schema = [
            {"name": "key", "type": "int64"},
            {"name": "value", "type": "int64"},
        ]
        intermediate_schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "int64"},
        ]
        create(
            "table",
            "//tmp/t_in",
            attributes={"schema": schema},
        )
        create("table", "//tmp/t_bypass")
        create("table", "//tmp/t_out")

        rows = [{"key": i, "value": i * 10} for i in range(50, 0, -1)]
        write_table("//tmp/t_in", rows)

        spec = {
            "mapper": {
                "output_streams": [
                    {"schema": intermediate_schema},  # intermediate stream to shuffle/reduce (comes first)
                    {"schema": schema},  # bypass stream (table 0)
                ],
            },
            "partition_count": 1,
            "max_failed_job_count": 1,
            "mapper_output_table_count": 1,
            "data_size_per_map_job": 10,
            "enable_codegen_comparator": comparator == "codegen"
        }

        map_reduce(
            in_="//tmp/t_in",
            out=["//tmp/t_bypass", "//tmp/t_out"],
            mapper_command="tee /proc/self/fd/4",
            sort_by="key",
            reduce_by="key",
            reducer_command="cat",
            spec=spec,
        )

        result = read_table("//tmp/t_out")
        result_keys = [r["key"] for r in result]
        assert result_keys == sorted([r["key"] for r in rows])

        bypass = read_table("//tmp/t_bypass")
        assert len(bypass) == len(rows)

    @authors("pavook")
    @pytest.mark.parametrize("comparator", ["generic", "codegen"])
    def test_map_reduce_codegen_with_multiple_mapper_streams(self, comparator):
        schema = [
            # all output_streams schemas should have the same sort columns.
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "int64"},
        ]
        create(
            "table",
            "//tmp/t_in",
            attributes={
                "schema": schema,
            },
        )
        create("table", "//tmp/t_bypass")
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")

        rows = [{"key": i, "value": i * 10} for i in range(50)]
        write_table("//tmp/t_in", rows)

        spec = {
            "mapper": {
                "output_streams": [
                    {"schema": schema},
                    {"schema": schema},
                ],
                "format": "json",
            },
            "partition_count": 1,
            "max_failed_job_count": 1,
            "data_size_per_map_job": 10,
            "enable_codegen_comparator": comparator == "codegen"
        }

        map_reduce(
            in_="//tmp/t_in",
            out=["//tmp/t1", "//tmp/t2"],
            mapper_command="tee /proc/self/fd/4",
            sort_by="key",
            reduce_by="key",
            reducer_command="cat",
            spec=spec,
        )

        stream1 = read_table("//tmp/t1")
        stream1_keys = [r["key"] for r in stream1]
        assert stream1_keys == sorted(stream1_keys), "Stream 1 should be sorted by key"
        assert len(stream1) == 50

        stream2 = read_table("//tmp/t2")
        stream2_keys = [r["key"] for r in stream2]
        assert stream2_keys == sorted(stream2_keys), "Stream 2 should be sorted by key"
        assert len(stream2) == 50
