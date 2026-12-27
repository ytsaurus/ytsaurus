from yt_env_setup import (
    YTEnvSetup,
    with_cypress_dir,
    skip_if_porto,
    is_asan_build,
)

from yt_commands import (
    authors, events_on_fs, print_debug, raises_yt_error, remove, set_nodes_banned, wait,
    wait_breakpoint, release_breakpoint, with_breakpoint, create,
    ls, get, link, sorted_dicts, check_permission,
    set, exists, create_user, make_ace, alter_table, write_file, read_table, write_table,
    map, merge, sort, interrupt_job, get_first_chunk_id, abort_job, abandon_job,
    get_job, get_operation, get_singular_chunk_id, check_all_stderrs, make_random_string,
    create_test_tables, assert_statistics, extract_statistic_v2, sync_create_cells,
    set_node_banned, update_inplace, update_controller_agent_config, update_nodes_dynamic_config,
    get_table_columnar_statistics, update_scheduler_config,
)

from yt_type_helpers import (
    make_schema, normalize_schema, make_column, list_type, tuple_type, optional_type,
)

from yt_helpers import (
    skip_if_component_old, skip_if_old, skip_if_delivery_fenced_pipe_writer_not_supported,
)

from yt_sequoia_helpers import not_implemented_in_sequoia

import yt.environment.init_operations_archive as init_operations_archive
import yt.yson as yson
from yt.test_helpers import assert_items_equal, job_events
from yt.common import YtError, date_string_to_datetime

from flaky import flaky

import base64
from datetime import datetime, timedelta
import itertools
import math
import pytest
import random
import string
import time

##################################################################


def get_job_phase_durations(events):
    phase_events = sorted(
        (event for event in events if "phase" in event),
        key=lambda event: date_string_to_datetime(event["time"]),
    )
    durations = {}
    for event, next_event in zip(phase_events, phase_events[1:]):
        duration = (date_string_to_datetime(next_event["time"])
                    - date_string_to_datetime(event["time"]))
        phase = event["phase"]
        assert phase not in durations
        durations[phase] = duration
    return durations


##################################################################


class TestSchedulerMapCommands(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 12
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1
    ENABLE_UNIQUE_COUNT_CHECK = True

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "watchers_update_period": 100,
            "operations_update_period": 10,
            "running_allocations_update_period": 10,
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "operations_update_period": 10,
            "map_operation_options": {
                "job_splitter": {
                    "min_job_time": 5000,
                    "min_total_data_weight": 1024,
                    "update_period": 100,
                    "candidate_percentile": 0.8,
                    "max_jobs_per_split": 3,
                    "max_input_table_count": 5,
                },
                "min_slice_data_weight": 1024,
            },
        }
    }

    DELTA_NODE_CONFIG = {
        "job_resource_manager": {
            "resource_limits": {
                "user_slots": 5,
                "cpu": 5,
                "memory": 5 * 1024 ** 3,
            }
        },
    }

    @authors("ignat")
    def test_empty_table(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        map(in_="//tmp/t1", out="//tmp/t2", command="cat")

        assert read_table("//tmp/t2") == []

    @authors("babenko")
    def test_no_outputs(self):
        create("table", "//tmp/t1")
        write_table("//tmp/t1", [{"key": "value"}])
        op = map(in_="//tmp/t1", command="cat > /dev/null; echo stderr>&2")
        check_all_stderrs(op, b"stderr\n", 1)

    @authors("acid", "ignat")
    def test_empty_range(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")

        original_data = [{"index": i} for i in range(10)]
        write_table("//tmp/t1", original_data)

        command = "cat"
        map(
            in_="<ranges=[{lower_limit={row_index=1}; upper_limit={row_index=1}}]>//tmp/t1",
            out="//tmp/t2",
            command=command,
        )

        assert [] == read_table("//tmp/t2", verbose=False)

    @authors("ignat")
    def test_one_chunk(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"a": "b"})
        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command=r'cat; echo "{v1=\"$V1\"};{v2=\"$TMPDIR\"}"',
            spec={
                "mapper": {"environment": {"V1": "Some data", "TMPDIR": "$(SandboxPath)/mytmp"}},
                "title": "MyTitle",
            },
        )

        get(op.get_path() + "/@spec")
        op.track()

        res = read_table("//tmp/t2")
        assert len(res) == 3
        assert res[0] == {"a": "b"}
        assert res[1] == {"v1": "Some data"}
        assert "v2" in res[2]
        assert res[2]["v2"].endswith("/mytmp")
        assert res[2]["v2"].startswith("/")

        if self.ENABLE_UNIQUE_COUNT_CHECK:
            all_statistics = get_table_columnar_statistics("[\"//tmp/t2{v1,v2}\"]")
            assert all_statistics[0]['column_estimated_unique_counts'] == {'v1': 1, 'v2': 1}

    @authors("ignat")
    @pytest.mark.skipif(is_asan_build(), reason="Test is too slow to fit into timeout")
    @pytest.mark.timeout(150)
    def test_big_input(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")

        count = 1000 * 1000
        original_data = [{"index": i} for i in range(count)]
        write_table("//tmp/t1", original_data)

        command = "cat"
        map(in_="//tmp/t1", out="//tmp/t2", command=command)

        new_data = read_table("//tmp/t2", verbose=False)
        assert sorted_dicts(new_data) == sorted_dicts([{"index": i} for i in range(count)])

        if self.ENABLE_UNIQUE_COUNT_CHECK:
            all_statistics = get_table_columnar_statistics("[\"//tmp/t2{index}\"]")
            assert all_statistics[0]['column_estimated_unique_counts'] == {'index': 1135017}

    @authors("ignat")
    def test_two_outputs_at_the_same_time(self):
        create("table", "//tmp/t_input")
        create("table", "//tmp/t_output1")
        create("table", "//tmp/t_output2")

        count = 1000
        original_data = [{"index": i} for i in range(count)]
        write_table("//tmp/t_input", original_data)

        file = "//tmp/some_file.txt"
        create("file", file)
        write_file(file, b"{value=42};\n")

        command = 'bash -c "cat <&0 & sleep 0.1; cat some_file.txt >&4; wait;"'
        map(
            in_="//tmp/t_input",
            out=["//tmp/t_output1", "//tmp/t_output2"],
            command=command,
            file=[file],
            verbose=True,
        )

        assert read_table("//tmp/t_output2") == [{"value": 42}]
        assert sorted_dicts(read_table("//tmp/t_output1")) == [{"index": i} for i in range(count)]

        if self.ENABLE_UNIQUE_COUNT_CHECK:
            all_statistics = get_table_columnar_statistics("[\"//tmp/t_output1{index}\";\"//tmp/t_output2{value}\"]")
            assert all_statistics[0]['column_estimated_unique_counts'] == {'index': 1121}
            assert all_statistics[1]['column_estimated_unique_counts'] == {'value': 1}

    @authors("ignat")
    def test_write_two_outputs_consistently(self):
        create("table", "//tmp/t_input")
        create("table", "//tmp/t_output1")
        create("table", "//tmp/t_output2")

        count = 10000
        original_data = [{"index": i} for i in range(count)]
        write_table("//tmp/t_input", original_data)

        file1 = "//tmp/some_file.txt"
        create("file", file1)
        write_file(file1, b"}}}}};\n")

        with raises_yt_error("Unexpected .* while parsing node"):
            map(
                in_="//tmp/t_input",
                out=["//tmp/t_output1", "//tmp/t_output2"],
                command='cat some_file.txt >&4; cat >&4; echo "{value=42}"',
                file=[file1],
                verbose=True,
            )

    @authors("psushin")
    def test_in_equal_to_out(self):
        create("table", "//tmp/t1")
        write_table("//tmp/t1", {"foo": "bar"})

        map(in_="//tmp/t1", out="<append=true>//tmp/t1", command="cat")

        assert read_table("//tmp/t1") == [{"foo": "bar"}, {"foo": "bar"}]

    @authors("psushin")
    def test_input_row_count(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"key": i} for i in range(5)])

        sort(in_="//tmp/t1", out="//tmp/t1", sort_by="key")
        op = map(command="cat", in_="//tmp/t1[:1]", out="//tmp/t2")

        assert get("//tmp/t2/@row_count") == 1

        wait(lambda: assert_statistics(op, "data.input.row_count", lambda row_count: row_count == 1))

    @authors("psushin")
    def test_multiple_output_row_count(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        create("table", "//tmp/t3")
        write_table("//tmp/t1", [{"key": i} for i in range(5)])

        op = map(
            command="cat; echo {hello=world} >&4",
            in_="//tmp/t1",
            out=["//tmp/t2", "//tmp/t3"],
        )
        assert get("//tmp/t2/@row_count") == 5

        wait(lambda: assert_statistics(op, "data.output.0.row_count", lambda row_count: row_count == 5))
        wait(lambda: assert_statistics(op, "data.output.1.row_count", lambda row_count: row_count == 1))

    @authors("pogorelov")
    @pytest.mark.parametrize("compact_job_statistics", [False, True])
    def test_job_statistics_wire_mode(self, compact_job_statistics):
        update_nodes_dynamic_config({
            "exec_node": {
                "controller_agent_connector": {
                    "omit_data_statistics_from_yson": True,
                    "compact_job_statistics": compact_job_statistics,
                },
            },
        })

        create("table", "//tmp/wire_input")
        create("table", "//tmp/wire_output_0")
        create("table", "//tmp/wire_output_1")
        write_table("//tmp/wire_input", [
            {
                "key": 1,
            },
            {
                "key": 2,
            },
        ])

        op = map(
            command="cat; echo {key=3} >&4",
            in_="//tmp/wire_input",
            out=["//tmp/wire_output_0", "//tmp/wire_output_1"],
        )

        wait(lambda: assert_statistics(op, "data.input.row_count", lambda count: count == 2))
        wait(lambda: assert_statistics(op, "data.output.0.row_count", lambda count: count == 2))
        wait(lambda: assert_statistics(op, "data.output.1.row_count", lambda count: count == 1))
        wait(lambda: assert_statistics(
            op, "data.input.not_fully_consumed", lambda count: count == 0,
        ))

    @authors("renadeen")
    def test_codec_statistics(self):
        create("table", "//tmp/t1", attributes={"compression_codec": "lzma_9"})
        create("table", "//tmp/t2", attributes={"compression_codec": "lzma_1"})

        def random_string(n):
            return "".join(random.choice(string.printable) for _ in range(n))

        write_table(
            "//tmp/t1", [{str(i): random_string(1000)} for i in range(100)]
        )  # so much to see non-zero decode CPU usage in release mode

        op = map(command="cat", in_="//tmp/t1", out="//tmp/t2")
        wait(lambda: assert_statistics(op, "codec.cpu.decode.lzma_9", lambda decode_time: decode_time > 0))
        wait(lambda: assert_statistics(op, "codec.cpu.encode.0.lzma_1", lambda encode_time: encode_time > 0))

    @authors("psushin")
    @pytest.mark.parametrize("sort_kind", ["sorted_by", "ascending", "descending"])
    def test_sorted_output(self, sort_kind):
        create("table", "//tmp/t1")
        for i in range(2):
            write_table("<append=true>//tmp/t1", {"key": "foo", "value": "ninja"})

        echoed_rows = ["{key=$k1; value=one}", "{key=$k2; value=two}"]
        if sort_kind == "descending":
            echoed_rows = echoed_rows[::-1]

        command = """cat >/dev/null;
           if [ "$YT_JOB_INDEX" = "0" ]; then
               k1=0; k2=1;
           else
               k1=0; k2=0;
           fi
           echo "{}"
        """.format("; ".join(echoed_rows))

        attributes = {}
        if sort_kind == "sorted_by":
            out_table = "<sorted_by=[key];append=true>//tmp/t2"
        else:
            out_table = "<append=true>//tmp/t2"
            attributes["schema"] = [{"name": "key", "sort_order": sort_kind, "type": "int64"},
                                    {"name": "value", "type": "string"}]
        create("table", "//tmp/t2", attributes=attributes)

        map(
            in_="//tmp/t1",
            out=out_table,
            command=command,
            spec={"job_count": 2},
        )

        expected_rows = [
            {"key": 0, "value": "one"},
            {"key": 0, "value": "two"},
            {"key": 0, "value": "one"},
            {"key": 1, "value": "two"},
        ]

        if sort_kind == "descending":
            expected_rows = expected_rows[::-1]

        assert get("//tmp/t2/@sorted")
        assert get("//tmp/t2/@sorted_by") == ["key"]
        assert read_table("//tmp/t2") == expected_rows

    @authors("psushin")
    @pytest.mark.parametrize("sort_kind", ["sorted_by", "ascending", "descending"])
    def test_sorted_output_overlap(self, sort_kind):
        create("table", "//tmp/t1")
        for i in range(2):
            write_table("<append=true>//tmp/t1", {"key": "foo", "value": "ninja"})

        echoed_rows = ["{key=1; value=one}", "{key=2; value=two}"]
        if sort_kind == "descending":
            echoed_rows = echoed_rows[::-1]

        command = 'cat >/dev/null; echo "{}"'.format("; ".join(echoed_rows))

        attributes = {}
        if sort_kind == "sorted_by":
            out_table = "<sorted_by=[key];append=true>//tmp/t2"
        else:
            out_table = "<append=true>//tmp/t2"
            attributes["schema"] = [{"name": "key", "sort_order": sort_kind, "type": "int64"},
                                    {"name": "value", "type": "string"}]
        create("table", "//tmp/t2", attributes=attributes)

        with raises_yt_error("Output table .* is not sorted: job outputs have overlapping key ranges"):
            map(
                in_="//tmp/t1",
                out=out_table,
                command=command,
                spec={"job_count": 2},
            )

    @authors("psushin")
    @pytest.mark.parametrize("sort_kind", ["sorted_by", "ascending", "descending"])
    def test_sorted_output_job_failure(self, sort_kind):
        create("table", "//tmp/t1")
        for i in range(2):
            write_table("<append=true>//tmp/t1", {"key": "foo", "value": "ninja"})

        echoed_rows = ["{key=2; value=one}", "{key=1; value=two}"]
        if sort_kind == "descending":
            echoed_rows = echoed_rows[::-1]

        command = 'cat >/dev/null; echo "{}"'.format("; ".join(echoed_rows))

        attributes = {}
        if sort_kind == "sorted_by":
            out_table = "<sorted_by=[key];append=true>//tmp/t2"
        else:
            out_table = "<append=true>//tmp/t2"
            attributes["schema"] = [{"name": "key", "sort_order": sort_kind, "type": "int64"},
                                    {"name": "value", "type": "string"}]
        create("table", "//tmp/t2", attributes=attributes)

        with raises_yt_error("Sort order violation"):
            map(
                in_="//tmp/t1",
                out=out_table,
                command=command,
                spec={"job_count": 2},
            )

    @authors("psushin")
    def test_job_count(self):
        create("table", "//tmp/t1")
        for i in range(5):
            write_table("<append=true>//tmp/t1", {"foo": "bar"})

        command = "cat > /dev/null; echo {hello=world}"

        def check(table_name, job_count, expected_num_records):
            create("table", table_name)
            map(
                in_="//tmp/t1",
                out=table_name,
                command=command,
                spec={"job_count": job_count},
            )
            assert read_table(table_name) == [{"hello": "world"} for _ in range(expected_num_records)]

        check("//tmp/t2", 3, 3)
        check("//tmp/t3", 10, 5)  # number of jobs cannot be more than number of rows.

    @authors("max42")
    def test_skewed_rows(self):
        create("table", "//tmp/t1")
        # 5 small rows
        write_table("<append=true>//tmp/t1", [{"foo": "bar"}] * 5)
        # and one large row
        write_table("<append=true>//tmp/t1", {"foo": "".join(["r"] * 1024)})

        create("table", "//tmp/t2")
        map(
            in_="//tmp/t1",
            out="//tmp/t2",
            command="cat > /dev/null; echo {hello=world}",
            spec={"job_count": 6},
        )
        assert read_table("//tmp/t2") == [{"hello": "world"} for _ in range(6)]

    # We skip this one in Porto because it requires a lot of interaction with Porto
    # (since there are a lot of operations with large number of jobs).
    # There is completely nothing Porto-specific here.
    @authors("ignat")
    @skip_if_porto
    @pytest.mark.timeout(120)
    def test_job_per_row(self):
        create("table", "//tmp/input")

        job_count = 976
        original_data = [{"index": str(i)} for i in range(job_count)]
        write_table("//tmp/input", original_data)

        create("table", "//tmp/output", ignore_existing=True)

        for job_count in range(976, 960, -1):
            op = map(
                track=False,
                in_="//tmp/input",
                out="//tmp/output",
                command="sleep 100",
                spec={"job_count": job_count},
            )

            wait(lambda: len(op.get_running_jobs()) > 1)

            assert op.get_job_count("total") == job_count
            op.abort()

    def run_many_output_tables(self, yamr_mode=False):
        output_tables = ["//tmp/t%d" % i for i in range(3)]

        create("table", "//tmp/t_in")
        for table_path in output_tables:
            create("table", table_path)

        write_table("//tmp/t_in", {"a": "b"})

        if yamr_mode:
            mapper = b"cat  > /dev/null; echo {v = 0} >&3; echo {v = 1} >&4; echo {v = 2} >&5"
        else:
            mapper = b"cat  > /dev/null; echo {v = 0} >&1; echo {v = 1} >&4; echo {v = 2} >&7"

        create("file", "//tmp/mapper.sh")
        write_file("//tmp/mapper.sh", mapper)

        map(
            in_="//tmp/t_in",
            out=output_tables,
            command="bash mapper.sh",
            file="//tmp/mapper.sh",
            spec={"mapper": {"use_yamr_descriptors": yamr_mode}},
        )

        assert read_table(output_tables[0]) == [{"v": 0}]
        assert read_table(output_tables[1]) == [{"v": 1}]
        assert read_table(output_tables[2]) == [{"v": 2}]

    @authors("ignat")
    def test_many_output_yt(self):
        self.run_many_output_tables()

    @authors("ignat")
    def test_many_output_yamr(self):
        self.run_many_output_tables(True)

    @authors("ignat")
    def test_output_tables_switch(self):
        output_tables = ["//tmp/t%d" % i for i in range(3)]

        create("table", "//tmp/t_in")
        for table_path in output_tables:
            create("table", table_path)

        write_table("//tmp/t_in", {"a": "b"})
        mapper = b'cat  > /dev/null; echo "<table_index=2>#;{v = 0};{v = 1};<table_index=0>#;{v = 2}"'

        create("file", "//tmp/mapper.sh")
        write_file("//tmp/mapper.sh", mapper)

        map(
            in_="//tmp/t_in",
            out=output_tables,
            command="bash mapper.sh",
            file="//tmp/mapper.sh",
        )

        assert read_table(output_tables[0]) == [{"v": 2}]
        assert read_table(output_tables[1]) == []
        assert read_table(output_tables[2]) == [{"v": 0}, {"v": 1}]

    @authors("ignat")
    def test_executable_mapper(self):
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", {"foo": "bar"})

        mapper = b"""
#!/bin/bash
cat > /dev/null; echo {hello=world}
"""

        create("file", "//tmp/mapper.sh")
        write_file("//tmp/mapper.sh", mapper)

        set("//tmp/mapper.sh/@executable", True)

        create("table", "//tmp/t_out")
        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="./mapper.sh",
            file="//tmp/mapper.sh",
        )

        assert read_table("//tmp/t_out") == [{"hello": "world"}]

    @authors("ignat")
    @pytest.mark.ignore_in_opensource_ci
    def test_table_index(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        create("table", "//tmp/out")

        write_table("//tmp/t1", {"key": "a", "value": "value"})
        write_table("//tmp/t2", {"key": "b", "value": "value"})

        mapper = b"""
import sys
table_index = sys.stdin.readline().strip()
row = sys.stdin.readline().strip()
print(row + table_index)

table_index = sys.stdin.readline().strip()
row = sys.stdin.readline().strip()
print(row + table_index)
"""

        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper)

        map(
            in_=["//tmp/t1", "//tmp/t2"],
            out="//tmp/out",
            command="python3 mapper.py",
            file="//tmp/mapper.py",
            spec={"mapper": {"format": yson.loads(b"<enable_table_index=true>yamr")}},
        )

        expected = [{"key": "a", "value": "value0"}, {"key": "b", "value": "value1"}]
        assert_items_equal(read_table("//tmp/out"), expected)

    @authors("ignat")
    @pytest.mark.parametrize("sort_order", ["ascending", "descending"])
    def test_range_index(self, sort_order):
        create("table", "//tmp/t_in", attributes={
            "schema": make_schema([
                {"name": "key", "type": "string", "sort_order": sort_order},
                {"name": "value", "type": "string", "sort_order": sort_order},
            ])})
        create("table", "//tmp/out")

        rows = [0, 1, 2]
        if sort_order == "descending":
            rows = rows[::-1]
        for row in rows:
            write_table(
                "<append=true>//tmp/t_in",
                [
                    {"key": "%05d" % row, "value": "value"},
                ],
            )

        if sort_order == "ascending":
            t_in = '<ranges=['\
                '{lower_limit={key=["00002"]};upper_limit={key=["00003"]}};'\
                '{lower_limit={key=["00002"]};upper_limit={key=["00003"]}}'\
                ']>//tmp/t_in'
        else:
            t_in = '<ranges=['\
                '{lower_limit={key=["00002"]};upper_limit={key=["00001"]}};'\
                '{lower_limit={key=["00002"]};upper_limit={key=["00001"]}}'\
                ']>//tmp/t_in'

        op = map(
            track=False,
            in_=[t_in],
            out="//tmp/out",
            command="cat >& 2",
            spec={
                "job_io": {
                    "control_attributes": {
                        "enable_range_index": True,
                        "enable_row_index": True,
                    }
                },
                "mapper": {
                    "input_format": yson.loads(b"<format=text>yson"),
                    "output_format": "dsv",
                },
            },
        )

        op.track()
        check_all_stderrs(op, b'"range_index"=0;', 1, substring=True)
        check_all_stderrs(op, b'"range_index"=1;', 1, substring=True)

    @authors("ogorod")
    def test_insane_demand(self):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", {"cool": "stuff"})

        with raises_yt_error("Found no nodes with enough resources to schedule an allocation|No online node can satisfy the resource demand"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                command="cat",
                spec={"mapper": {"memory_limit": 1000000000000}},
            )

    def check_input_fully_consumed_statistics_base(
        self, cmd, throw_on_failure=False, expected_value=1, expected_output=None
    ):
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"foo": "bar"} for _ in range(10000)])

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            track=False,
            command=cmd,
            spec={
                "mapper": {
                    "input_format": "dsv",
                    "output_format": "dsv",
                    "max_failed_job_count": 1,
                    "check_input_fully_consumed": throw_on_failure,
                }
            },
        )

        if throw_on_failure:
            with raises_yt_error("Failed jobs limit exceeded"):
                op.track()
        else:
            op.track()

        if expected_output is not None:
            assert read_table("//tmp/t_out") == expected_output

        wait(lambda: assert_statistics(
            op,
            key="data.input.not_fully_consumed",
            assertion=lambda value: value == expected_value,
            job_state="failed" if throw_on_failure else "completed",
            job_type="map",
            summary_type="max"))

    @authors("ogorod")
    def test_check_input_fully_consumed_statistics_simple(self):
        self.check_input_fully_consumed_statistics_base("python3 -c 'print(input())'", expected_output=[{"foo": "bar"}])

    @authors("acid", "ogorod")
    def test_check_input_fully_consumed_statistics_all_consumed(self):
        self.check_input_fully_consumed_statistics_base("cat", expected_value=0)

    @authors("tramsmm", "ogorod")
    def test_check_input_fully_consumed_statistics_throw_on_failure(self):
        self.check_input_fully_consumed_statistics_base("exit 0", throw_on_failure=True, expected_output=[])

    @authors("max42")
    def test_live_preview(self):
        create_user("u")

        data = [{"foo": i} for i in range(5)]

        create("table", "//tmp/t1")
        write_table("//tmp/t1", data)

        create("table", "//tmp/t2")
        set("//tmp/t2/@acl", [make_ace("allow", "u", "write")])
        effective_acl = get("//tmp/t2/@effective_acl")

        schema = make_schema(
            [{"name": "foo", "type": "int64", "required": False}],
            strict=True,
            unique_keys=False,
        )
        alter_table("//tmp/t2", schema=schema)

        op = map(
            track=False,
            command=with_breakpoint("cat && BREAKPOINT"),
            in_="//tmp/t1",
            out="//tmp/t2",
            spec={"data_size_per_job": 1},
        )
        jobs = wait_breakpoint(op, job_count=2)

        operation_path = op.get_path()
        async_transaction_id = get(operation_path + "/@async_scheduler_transaction_id")
        assert exists(operation_path + "/output_0", tx=async_transaction_id)
        assert effective_acl == get(operation_path + "/output_0/@acl", tx=async_transaction_id)
        assert schema == normalize_schema(get(operation_path + "/output_0/@schema", tx=async_transaction_id))

        for job_id in jobs[:2]:
            release_breakpoint(job_id=job_id)

        wait(lambda: op.get_job_count("completed") >= 2)

        def check():
            live_preview_data = read_table(operation_path + "/output_0", tx=async_transaction_id)
            return len(live_preview_data) == 2 and all(record in data for record in live_preview_data)

        wait(check)

        release_breakpoint()
        op.track()
        assert sorted_dicts(read_table("//tmp/t2")) == sorted_dicts(data)

    @authors("max42")
    def test_new_live_preview_multiple_output_tables(self):
        create_user("u")

        data = [{"foo": i} for i in range(5)]

        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", data)

        create("table", "//tmp/t_out1")
        create("table", "//tmp/t_out2")

        op = map(
            track=False,
            command=with_breakpoint('echo "{a=$YT_JOB_INDEX}" >&1; echo "{b=$YT_JOB_INDEX}" >&4; BREAKPOINT'),
            in_="//tmp/t_in",
            out=["//tmp/t_out1", "//tmp/t_out2"],
            spec={"data_size_per_job": 1},
        )

        jobs = wait_breakpoint(op, job_count=2)
        operation_path = op.get_path()
        for job_id in jobs[:2]:
            release_breakpoint(job_id=job_id)

        wait(lambda: op.get_job_count("completed") == 2)
        wait(lambda: exists(operation_path + "/controller_orchid"))

        live_preview_paths = ["data_flow_graph/vertices/map/live_previews/"]
        if self.Env.get_component_version("ytserver-controller-agent").abi >= (23, 3):
            live_preview_paths.append("live_previews/output_")

        for live_preview_path in live_preview_paths:
            live_preview_data1 = read_table(
                f"{operation_path}/controller_orchid/{live_preview_path}0"
            )
            live_preview_data2 = read_table(
                f"{operation_path}/controller_orchid/{live_preview_path}1"
            )
            live_preview_data1 = [d["a"] for d in live_preview_data1]
            live_preview_data2 = [d["b"] for d in live_preview_data2]
            assert sorted(live_preview_data1) == sorted(live_preview_data2)
            assert len(live_preview_data1) == 2

        if self.Env.get_component_version("ytserver-master").abi >= (26, 2):
            with raises_yt_error("\"CheckPermission\" method is not supported"):
                path = f"{operation_path}/controller_orchid/{live_preview_path}0"
                check_permission("everyone", "read", path)

        release_breakpoint()
        op.track()

    @authors("max42", "ignat")
    def test_row_sampling(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        create("table", "//tmp/t3")

        count = 1000
        original_data = [{"index": i} for i in range(count)]
        write_table("//tmp/t1", original_data)

        command = "cat"
        sampling_rate = 0.5
        spec = {"job_io": {"table_reader": {"sampling_seed": 42, "sampling_rate": sampling_rate}}}

        map(in_="//tmp/t1", out="//tmp/t2", command=command, spec=spec)
        map(in_="//tmp/t1", out="//tmp/t3", command=command, spec=spec)

        new_data_t2 = read_table("//tmp/t2", verbose=False)
        new_data_t3 = read_table("//tmp/t3", verbose=False)

        assert sorted_dicts(new_data_t2) == sorted_dicts(new_data_t3)

        actual_rate = len(new_data_t2) * 1.0 / len(original_data)
        variation = sampling_rate * (1 - sampling_rate)
        assert sampling_rate - variation <= actual_rate <= sampling_rate + variation

    @authors("achulkov2")
    def test_truncate_composite_partitioning_sample(self):
        # TODO(achulkov2): Lower/remove after cherry-picks.
        if self.Env.get_component_version("ytserver-job-proxy").abi <= (24, 1):
            pytest.skip()

        max_sample_size = 64 * 1024  # 64KiB
        big_size = 15 * 1024 * 1024  # 15MiB, a bit smaller than the default row limit.

        schema = [{"name": "data", "type_v3": tuple_type(["string", optional_type("int64"), list_type("string")])}]

        create("table", "//tmp/t_in", attributes={"schema": schema})
        create("table", "//tmp/t_out", attributes={"schema": schema})

        # The last two strings are pretty big and definitely shouldn't be in the sample.
        data = [{"data": ["is", 42, ["the", "answer", "to", "life" * (max_sample_size // 8), "the" * (max_sample_size // 9),
                                     "universe" * (max_sample_size // 32), "and" , "everything" * (big_size // 10)]]}]

        write_table("//tmp/t_in", data, verbose=False)
        map(in_="//tmp/t_in", out="//tmp/t_out", command="cat", spec={"max_failed_job_count": 1})

        assert read_table("//tmp/t_out") == data

        chunk_ids = get("//tmp/t_out/@chunk_ids")
        assert len(chunk_ids) == 1

        assert get(f"#{chunk_ids[0]}/@meta_size") < 2 * max_sample_size

    @authors("psushin")
    @pytest.mark.parametrize("ordered", [False, True])
    def test_map_row_count_limit(self, ordered):
        create("table", "//tmp/input")
        for i in range(5):
            write_table("<append=true>//tmp/input", {"key": "%05d" % i, "value": "foo"})

        create("table", "//tmp/output")
        op = map(
            track=False,
            in_="//tmp/input",
            out="<row_count_limit=3>//tmp/output",
            command=with_breakpoint("cat ; BREAKPOINT"),
            ordered=ordered,
            spec={"data_size_per_job": 1, "max_failed_job_count": 1},
        )
        jobs = wait_breakpoint(op, job_count=5)
        assert len(jobs) == 5

        for job_id in jobs[:3]:
            release_breakpoint(job_id=job_id)

        op.track()
        assert len(read_table("//tmp/output")) == 3

    @authors("psushin")
    def test_job_controller_orchid(self):
        create("table", "//tmp/input")
        for i in range(5):
            write_table("<append=true>//tmp/input", {"key": "%05d" % i, "value": "foo"})

        create("table", "//tmp/output")
        op = map(
            track=False,
            in_="//tmp/input",
            out="//tmp/output",
            command=with_breakpoint("cat && BREAKPOINT"),
            spec={"data_size_per_job": 1, "max_failed_job_count": 1},
        )
        wait_breakpoint(op, job_count=5)

        nodes_with_flavors = get("//sys/cluster_nodes", attributes=["flavors"])

        exec_nodes = [
            node
            for node, attr in nodes_with_flavors.items() if "exec" in attr.attributes.get("flavors", ["exec"])
        ]

        for node in exec_nodes:
            scheduler_jobs = get("//sys/cluster_nodes/{0}/orchid/exec_node/job_controller/active_jobs".format(node))
            slot_manager = get("//sys/cluster_nodes/{0}/orchid/exec_node/slot_manager".format(node))

            for job_id, values in scheduler_jobs.items():
                assert "start_time" in values
                assert "operation_id" in values
                assert "statistics" in values
                assert "job_type" in values
                assert "duration" in values

            assert "free_slot_count" in slot_manager
            assert "slot_count" in slot_manager

        op.abort()

    @authors("psushin")
    def test_map_row_count_limit_second_output(self):
        create("table", "//tmp/input")
        for i in range(5):
            write_table("<append=true>//tmp/input", {"key": "%05d" % i, "value": "foo"})

        create("table", "//tmp/out_1")
        create("table", "//tmp/out_2")
        op = map(
            track=False,
            in_="//tmp/input",
            out=["//tmp/out_1", "<row_count_limit=3>//tmp/out_2"],
            command=with_breakpoint("cat >&4 ; BREAKPOINT"),
            spec={"data_size_per_job": 1, "max_failed_job_count": 1},
        )

        jobs = wait_breakpoint(op, job_count=5)
        for job_id in jobs[:3]:
            release_breakpoint(job_id=job_id)

        op.track()
        assert len(read_table("//tmp/out_1")) == 0
        assert len(read_table("//tmp/out_2")) == 3

    @authors("psushin")
    def test_multiple_row_count_limit(self):
        create("table", "//tmp/input")
        create("table", "//tmp/out_1")
        create("table", "//tmp/out_2")
        with raises_yt_error("Only one output table with (\"row_count_limit\"|row_count_limit) is supported"):
            map(
                in_="//tmp/input",
                out=[
                    "<row_count_limit=1>//tmp/out_1",
                    "<row_count_limit=1>//tmp/out_2",
                ],
                command="cat",
            )

    @authors("gritukan")
    def test_negative_row_count_limit(self):
        create("table", "//tmp/input")
        create("table", "//tmp/output")
        with raises_yt_error("Row count limit should be non-negative"):
            map(
                in_="//tmp/input",
                out=[
                    "<row_count_limit=-1>//tmp/output",
                ],
                command="cat",
            )

    @authors("psushin")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_schema_validation(self, optimize_for):
        schema = make_schema(
            [
                {"name": "key", "type": "int64", "required": False},
                {"name": "value", "type": "string", "required": False},
            ],
            strict=True,
            unique_keys=False,
        )
        create("table", "//tmp/input")
        create(
            "table",
            "//tmp/output",
            attributes={"optimize_for": optimize_for, "schema": schema},
        )
        create("table", "//tmp/output2")

        for i in range(10):
            write_table("<append=true>//tmp/input", {"key": i, "value": "foo"})

        map(in_="//tmp/input", out="//tmp/output", command="cat")

        assert get("//tmp/output/@schema_mode") == "strong"
        assert get("//tmp/output/@schema/@strict")
        assert normalize_schema(get("//tmp/output/@schema")) == schema
        assert_items_equal(read_table("//tmp/output"), [{"key": i, "value": "foo"} for i in range(10)])

        map(
            in_="//tmp/input",
            out="<schema=%s>//tmp/output2" % yson.dumps(schema).decode(),
            command="cat",
        )

        assert get("//tmp/output2/@schema_mode") == "strong"
        assert get("//tmp/output2/@schema/@strict")
        assert normalize_schema(get("//tmp/output2/@schema")) == schema
        assert_items_equal(
            read_table("//tmp/output2"),
            [{"key": i, "value": "foo"} for i in range(10)],
        )

        write_table("//tmp/input", {"key": "1", "value": "foo"})

        with raises_yt_error("Invalid type"):
            map(in_="//tmp/input", out="//tmp/output", command="cat")

    @authors("dakovalkov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_rename_columns_simple(seld, optimize_for):
        create(
            "table",
            "//tmp/tin",
            attributes={
                "schema": [{"name": "a", "type": "int64"}],
                "optimize_for": optimize_for,
            },
        )
        create("table", "//tmp/tout")
        write_table("//tmp/tin", [{"a": 42}])

        map(in_="<rename_columns={a=b}>//tmp/tin", out="//tmp/tout", command="cat")
        assert read_table("//tmp/tout") == [{"b": 42}]

    @authors("dakovalkov")
    def test_rename_columns_without_schema(self):
        create("table", "//tmp/tin")
        create("table", "//tmp/tout")
        write_table("//tmp/tin", [{"a": 42}])

        with raises_yt_error("Error renaming columns"):
            map(in_="<rename_columns={a=b}>//tmp/tin", out="//tmp/tout", command="cat")

    @authors("dakovalkov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_raname_columns_overlapping_names_in_schema(self, optimize_for):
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
        write_table("//tmp/tin", [{"a": 42, "b": 34}])

        with raises_yt_error("Error renaming columns"):
            map(in_="<rename_columns={a=b}>//tmp/tin", out="//tmp/tout", command="cat")

    @authors("dakovalkov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_rename_columns_overlapping_names_in_chunk(self, optimize_for):
        create("table", "//tmp/tin", attributes={"optimize_for": optimize_for})
        create("table", "//tmp/tout")
        write_table("//tmp/tin", [{"a": 42, "b": 34}])

        # Set weak schema
        sort(in_="//tmp/tin", out="//tmp/tin", sort_by="a")

        with raises_yt_error("Duplicate (column .*|.* column) in unversioned row"):
            map(in_="<rename_columns={a=b}>//tmp/tin", out="//tmp/tout", command="cat")

    @authors("dakovalkov")
    def test_rename_columns_wrong_name(self):
        create(
            "table",
            "//tmp/tin",
            attributes={
                "schema": [{"name": "a", "type": "int64"}],
            },
        )
        create("table", "//tmp/tout")
        write_table("//tmp/tin", [{"a": 42}])
        with raises_yt_error("Error renaming columns"):
            map(
                in_='<rename_columns={a="$wrong_name"}>//tmp/tin',
                out="//tmp/tout",
                command="cat",
            )

        with raises_yt_error("Error renaming columns"):
            map(in_='<rename_columns={a=""}>//tmp/tin', out="//tmp/tout", command="cat")

        with raises_yt_error("Error renaming columns"):
            map(
                in_="<rename_columns={a=" + "b" * 1000 + "}>//tmp/tin",
                out="//tmp/tout",
                command="cat",
            )

    @authors("dakovalkov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_rename_columns_swap(self, optimize_for):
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
        write_table("//tmp/tin", [{"a": 42, "b": 34}])

        map(in_="<rename_columns={a=b;b=a}>//tmp/tin", out="//tmp/tout", command="cat")

        assert read_table("//tmp/tout") == [{"b": 42, "a": 34}]

    @authors("dakovalkov")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_rename_columns_filter(self, optimize_for):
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
        write_table("//tmp/tin", [{"a": 42, "b": 34}])

        map(in_="<rename_columns={a=d}>//tmp/tin{d}", out="//tmp/tout", command="cat")

        assert read_table("//tmp/tout") == [{"d": 42}]

    @authors("levysotsky")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_rename_schema(self, optimize_for):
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

        map(in_=input_table, out=output_table, command="cat")
        assert sorted(read_table(output_table), key=lambda r: r["a_new"]) == [
            {"a_new": 42, "b": "42", "c_new": False},
            {"a_new": 43, "b": "43", "c_new": False},
        ]

        input_table_with_filter = "<columns=[a_new;b]>" + input_table
        map(in_=input_table_with_filter, out=output_table, command="cat")
        assert sorted(read_table(output_table), key=lambda r: r["a_new"]) == [
            {"a_new": 42, "b": "42"},
            {"a_new": 43, "b": "43"},
        ]

        input_table_with_rename = "<rename_columns={a_new=a_renamed;b=b_renamed}>" + input_table
        map(in_=input_table_with_rename, out=output_table, command="cat")
        assert sorted(read_table(output_table), key=lambda r: r["a_renamed"]) == [
            {"a_renamed": 42, "b_renamed": "42", "c_new": False},
            {"a_renamed": 43, "b_renamed": "43", "c_new": False},
        ]

        attributes = "<columns=[a_renamed;c_new]; rename_columns={a_new=a_renamed;b=b_renamed}>"
        input_table_with_rename_and_filter = attributes + input_table
        map(in_=input_table_with_rename_and_filter, out=output_table, command="cat")
        assert sorted(read_table(output_table), key=lambda r: r["a_renamed"]) == [
            {"a_renamed": 42, "c_new": False},
            {"a_renamed": 43, "c_new": False},
        ]

    @authors("levysotsky")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    @pytest.mark.parametrize("strict_schema", [True, False])
    def test_rename_with_both_columns_in_filter(self, optimize_for, strict_schema):
        input_table = "//tmp/tin"
        output_table = "//tmp/tout"

        create(
            "table",
            input_table,
            attributes={
                "schema": make_schema(
                    [
                        {"name": "original", "type": "int64"},
                    ],
                    strict=strict_schema,
                ),
            }
        )
        write_table(input_table, [{"original": None}, {"original": 1}])

        create("table", output_table)
        map(
            in_=[
                '<columns=["original";"new"]; rename_columns={"original"="new"}>' + input_table,
            ],
            out=[output_table],
            command="cat",
        )

        result = read_table(output_table)
        assert result == [
            {"new": None},
            {"new": 1},
        ]

    @authors("evgenstf")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    def test_two_tables_with_column_filter(self, optimize_for):
        create(
            "table",
            "//tmp/input_table_1",
            attributes={
                "schema": [
                    {"name": "first_column_1", "type": "int64"},
                    {"name": "second_column_1", "type": "int64"},
                    {"name": "third_column_1", "type": "int64"},
                ],
                "optimize_for": optimize_for,
            },
        )
        write_table(
            "//tmp/input_table_1",
            [{"first_column_1": 1001, "second_column_1": 2001, "third_column_1": 3001}],
        )

        create(
            "table",
            "//tmp/input_table_2",
            attributes={
                "schema": [
                    {"name": "first_column_2", "type": "int64"},
                    {"name": "second_column_2", "type": "int64"},
                    {"name": "third_column_2", "type": "int64"},
                ],
                "optimize_for": optimize_for,
            },
        )
        write_table(
            "//tmp/input_table_2",
            [{"first_column_2": 1002, "second_column_2": 2002, "third_column_2": 3002}],
        )

        create(
            "table",
            "//tmp/input_table_3",
            attributes={
                "schema": [
                    {"name": "first_column_2", "type": "int64"},
                    {"name": "second_column_2", "type": "int64"},
                    {"name": "third_column_2", "type": "int64"},
                ],
                "optimize_for": optimize_for,
            },
        )
        write_table(
            "//tmp/input_table_3",
            [{"first_column_2": 1002, "second_column_2": 2002, "third_column_2": 3002}],
        )

        create("table", "//tmp/output_table_1")
        create("table", "//tmp/output_table_2")
        create("table", "//tmp/output_table_3")

        map(
            in_=[
                '<columns=["first_column_1";"third_column_1"]>//tmp/input_table_1',
                '<columns=["first_column_2";"second_column_2"]>//tmp/input_table_2',
                '<columns=["first_column_2";"second_column_2"]>//tmp/input_table_3',
            ],
            out=[
                "//tmp/output_table_1",
                "//tmp/output_table_2",
                "//tmp/output_table_3",
            ],
            command="cat",
        )

        assert read_table("//tmp/output_table_1") == [{"first_column_1": 1001, "third_column_1": 3001}]
        assert read_table("//tmp/output_table_2") == [{"first_column_2": 1002, "second_column_2": 2002}]
        assert read_table("//tmp/output_table_3") == [{"first_column_2": 1002, "second_column_2": 2002}]

    @authors("lukyan")
    @pytest.mark.parametrize("mode", ["unordered", "ordered"])
    def test_computed_columns(self, mode):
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

        map(mode=mode, in_="//tmp/t1", out="//tmp/t2", command="cat")

        assert get("//tmp/t2/@schema_mode") == "strong"
        assert read_table("//tmp/t2") == [{"k1": i * 2, "k2": i} for i in range(2)]

    @authors("psushin", "ignat")
    def test_map_max_data_size_per_job(self):
        create("table", "//tmp/t_input")
        create("table", "//tmp/t_output")
        write_table("//tmp/t_input", {"foo": "bar"})

        op = map(
            track=False,
            in_="//tmp/t_input",
            out="//tmp/t_output",
            command="cat",
            spec={"max_data_size_per_job": 1},
        )

        with raises_yt_error("Maximum allowed data weight per job exceeds the limit"):
            op.track()

    @authors("psushin")
    def test_ordered_map_multiple_ranges(self):
        create("table", "//tmp/t_input")
        create("table", "//tmp/t_output")
        rows = [
            {"field": 1},
            {"field": 42},
            {"field": 63},
            {"field": 100500},
        ]
        write_table("<sorted_by=[field]>//tmp/t_input", rows)

        map(
            ordered=True,
            in_="//tmp/t_input[1,42,63,100500]",
            out="<sorted_by=[field]>//tmp/t_output",
            command="cat",
        )

        assert read_table("//tmp/t_output") == rows

    def _run_interruptible_map_operation(self, ordered, output, spec_patch={}):
        spec = {
            "mapper": {"format": "json"},
            "max_failed_job_count": 1,
            "job_io": {
                "buffer_row_count": 1,
            },
            "enable_job_splitting": False,
            "max_speculative_job_count_per_task": 0,
        }

        update_inplace(spec, spec_patch)

        mapper = b"""#!/usr/bin/env python3
import json
import os
import sys

unbuffered_stdin = os.fdopen(sys.stdin.fileno(), "rb", buffering=0)
input = json.loads(unbuffered_stdin.readline())

old_value = input["value"]
input["value"] = "(job)"
print(json.dumps(input))
input["value"] = old_value
print(json.dumps(input))
"""

        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper)

        # NB(arkady-e1ppa): we force no bufferisation because otherwise we may read something like
        # "row1End\nrow2Start" and discard row2start completely.
        map_cmd = """set -e; python3 -u mapper.py; BREAKPOINT; cat"""

        op = map(
            ordered=ordered,
            track=False,
            in_="//tmp/in_1",
            out=output,
            file="//tmp/mapper.py",
            command=with_breakpoint(map_cmd),
            spec=spec,
        )

        try:
            jobs = wait_breakpoint(op)

            op.interrupt_job(jobs[0])

            release_breakpoint()
        finally:
            op.track()

        return op

    @authors("pavook")
    def test_map_job_interrupts_disabled_by_operation_spec(self):
        skip_if_component_old(self.Env, (26, 2), "controller-agent")

        rows = [{"key": index} for index in range(3)]
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", rows)
        create("table", "//tmp/t_out")

        op = map(
            track=False,
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command=with_breakpoint('read ROW; echo "$ROW"; BREAKPOINT; cat'),
            spec={
                "mapper": {"format": "json"},
                "enable_job_interrupts": False,
                "enable_job_splitting": False,
                "job_io": {
                    "buffer_row_count": 1,
                },
            },
        )

        job_id, = wait_breakpoint(op)
        try:
            with raises_yt_error("Error interrupting job"):
                interrupt_job(job_id)
        finally:
            release_breakpoint()
            op.track()

        assert read_table("//tmp/t_out") == rows

    @authors("klyachin")
    @pytest.mark.parametrize("ordered", [False, True])
    def test_map_interrupt_job(self, ordered):
        create("table", "//tmp/in_1")
        write_table(
            "//tmp/in_1",
            [{"key": "%08d" % i, "value": "(t_1)", "data": "a" * (2 * 1024 * 1024)} for i in range(3)],
            table_writer={"block_size": 1024, "desired_chunk_size": 1024},
            output_format="json",
        )

        output = "//tmp/output"
        job_type = "map"
        if ordered:
            output = "<sorted_by=[key]>" + output
            job_type = "ordered_map"
        create("table", output)

        op = self._run_interruptible_map_operation(ordered=ordered, output=output)

        result = read_table("//tmp/output", verbose=False)
        for row in result:
            print_debug(f"Key: {row['key']}, value: {row['value']}")
        assert len(result) == 5
        if not ordered:
            result = sorted_dicts(result)
        row_index = 0
        job_indexes = []
        for row in result:
            assert row["key"] == "%08d" % row_index
            if row["value"] == "(job)":
                job_indexes.append(int(row["key"]))
            else:
                row_index += 1
        assert 0 < job_indexes[1] < 99999

        wait(lambda: assert_statistics(
            op,
            key="data.input.row_count",
            assertion=lambda row_count: row_count == len(result) - 2,
            job_type=job_type))

    @authors("arkady-e1ppa")
    # Exhausting the per-user pipe page limit can make F_SETPIPE_SZ fail with EPERM
    # before the mapper reaches the interruption breakpoint.
    @pytest.mark.skip(reason="Flaky: setting pipe capacity may fail with EPERM in CI")
    @pytest.mark.parametrize("ordered", [False, True])
    @pytest.mark.parametrize("small_pipe", [False, True])
    @pytest.mark.ignore_in_opensource_ci
    def test_map_interrupt_job_with_pipe_capacity(self, ordered, small_pipe):
        create("table", "//tmp/in_1")
        write_table(
            "//tmp/in_1",
            [{"key": "%08d" % i, "value": "(t_1)", "data": "a" * (1 * 4 * 1024)} for i in range(3)],
            table_writer={"block_size": 1024, "desired_chunk_size": 1024},
            output_format="json",
        )

        output = "//tmp/output"
        job_type = "map"
        if ordered:
            output = "<sorted_by=[key]>" + output
            job_type = "ordered_map"
        create("table", output)

        pipe_capacity = 4096
        if not small_pipe:
            pipe_capacity = 16 * 4096

        op = self._run_interruptible_map_operation(ordered, output, spec_patch={
            "job_io": {
                "pipe_capacity": pipe_capacity,
            },
        })

        result = read_table("//tmp/output")
        print_debug(result)
        for row in result:
            print_debug("key:", row["key"], "value:", row["value"], "data size:", len(row["data"]))

        added_rows = 2
        if not small_pipe:
            added_rows = 1

        assert len(result) == 3 + added_rows
        if not ordered:
            result = sorted_dicts(result)
        row_index = 0
        job_indexes = []
        for row in result:
            assert row["key"] == "%08d" % row_index
            if row["value"] == "(job)":
                job_indexes.append(int(row["key"]))
            else:
                row_index += 1

        if small_pipe:
            assert job_indexes[1] > 0

        wait(lambda: assert_statistics(
            op,
            key="data.input.row_count",
            assertion=lambda row_count: row_count == len(result) - added_rows,
            job_type=job_type))

    @authors("pogorelov", "arkady-e1ppa")
    @pytest.mark.parametrize("ordered", [False, True])
    @pytest.mark.parametrize("fmt", ["json", "dsv"])
    @pytest.mark.parametrize(
        "use_new_delivery_fenced_connection", [
            False,
            True,
        ]
    )
    @pytest.mark.ignore_in_opensource_ci
    def test_map_interrupt_job_with_delivery_fenced_pipe_writer(self, ordered, fmt, use_new_delivery_fenced_connection):
        if any(version in getattr(self, "ARTIFACT_COMPONENTS", {}) for version in ["23_2", "24_1", "24_2", "25_1"]):
            pytest.xfail("Is not supported for older versions of server components")

        skip_if_delivery_fenced_pipe_writer_not_supported(use_new_delivery_fenced_connection)

        update_nodes_dynamic_config(value=use_new_delivery_fenced_connection, path="exec_node/job_controller/job_proxy/use_new_delivery_fenced_connection")

        # Test explanation:
        # Each job reads one row and writes it twice
        # first time with a marker, which indicates
        # that a job has started and read something
        # and then job dumps whatever is left in the pipe.
        # This way, total row count indicates, how many
        # lines each job has received.
        # We have a very small table which ensures job count
        # up to 2 (including the one after interruption)
        # Since the row count is 3, then we either see
        # each job read at least one row (thus writing >= 2 rows)
        # or the test fails.
        create("table", "//tmp/in_1")
        write_table(
            "//tmp/in_1",
            [{"key": "%08d" % i, "value": "(t_1)"} for i in range(3)],
            table_writer={"block_size": 1024, "desired_chunk_size": 1024},
            output_format=fmt,
        )

        output = "//tmp/output"
        job_type = "map"
        if ordered:
            output = "<sorted_by=[key]>" + output
            job_type = "ordered_map"
        create("table", output)

        # Read line -> find pattern (???) in line and replace it with (job)
        # -> print modified line -> prinit initial line -> wait at BREAKPOINT
        # -> print whatever is left in pipe.
        map_cmd = """read; echo "${REPLY/(???)/(job)}"; echo "$REPLY"; BREAKPOINT ; cat """

        op = map(
            ordered=ordered,
            track=False,
            in_="//tmp/in_1",
            out=output,
            command=with_breakpoint(map_cmd),
            spec={
                "mapper": {"format": fmt},
                "max_failed_job_count": 1,
                "job_io": {
                    "buffer_row_count": 1,
                    "use_delivery_fenced_pipe_writer": True,
                },
                "enable_job_splitting": False,
            },
        )

        jobs = wait_breakpoint(op)
        op.interrupt_job(jobs[0])

        release_breakpoint()
        op.track()

        result = read_table("//tmp/output")
        print_debug(result)
        for row in result:
            print_debug("key:", row["key"], "value:", row["value"])

        assert len(result) == 5
        if not ordered:
            result = sorted_dicts(result)
        row_index = 0
        job_indexes = []
        for row in result:
            assert row["key"] == "%08d" % row_index
            if row["value"] == "(job)":
                job_indexes.append(int(row["key"]))
            else:
                row_index += 1

        assert job_indexes[1] > 0

        wait(lambda: assert_statistics(
            op,
            key="data.input.row_count",
            assertion=lambda row_count: row_count == len(result) - 2,
            job_type=job_type))

    @authors("pogorelov", "arkady-e1ppa")
    @pytest.mark.parametrize("ordered", [False, True])
    @pytest.mark.parametrize(
        "use_new_delivery_fenced_connection", [
            False,
            True,
        ]
    )
    def test_adaptive_buffer_row_count(self, ordered, use_new_delivery_fenced_connection):
        skip_if_old(self.Env, (25, 2), "Option is not present in older binaries")

        skip_if_delivery_fenced_pipe_writer_not_supported(use_new_delivery_fenced_connection)

        update_nodes_dynamic_config(value=use_new_delivery_fenced_connection, path="exec_node/job_controller/job_proxy/use_new_delivery_fenced_connection")

        input_table = "//tmp/in"
        output_table = "//tmp/out"
        row_count = 1000

        create("table", input_table)
        write_table(
            input_table,
            [{"value": f"{i}"} for i in range(row_count + 1)]
        )

        attributes = "<sorted_by=[key]>" if ordered else ""
        output = f"{attributes}{output_table}"
        create("table", output)

        update_nodes_dynamic_config(value=row_count * 100, path="exec_node/job_controller/job_proxy/pipe_reader_timeout_threshold")

        op = map(
            ordered=ordered,
            track=False,
            in_=input_table,
            out=output,
            command=with_breakpoint("""read row; echo $row; read row; echo $row; BREAKPOINT; cat"""),
            spec={
                "mapper": {"format": "json"},
                "job_count": 1,
                "job_io": {
                    "buffer_row_count": 1,
                    "use_adaptive_buffer_row_count": True,
                    "use_delivery_fenced_pipe_writer": True,
                },
                "max_failed_job_count": 1,
            },
        )

        (job_id, ) = wait_breakpoint(op)

        buffer_row_count = -1

        for node in ls("//sys/cluster_nodes"):
            orchid_prefix = f"//sys/cluster_nodes/{node}/orchid/exec_node/job_controller/active_jobs"
            orchid_suffix = "job_proxy/job_io/buffer_row_count"
            if job_id not in get(orchid_prefix):
                continue

            buffer_row_count = get(f"{orchid_prefix}/{job_id}/{orchid_suffix}")
            break

        assert buffer_row_count > 1

        release_breakpoint()
        op.track()

    @authors("galtsev")
    @pytest.mark.parametrize("job_count", list(range(1, 4)))
    @pytest.mark.parametrize("ordered", [False, True])
    @pytest.mark.ignore_in_opensource_ci
    def test_force_allow_job_interruption(self, job_count, ordered):
        input_table = "//tmp/in"
        output_table = "//tmp/out"

        create("table", input_table)
        write_table(
            input_table,
            [{"key": f"{i:08d}", "data": "a" * (2 * 1024 * 1024)} for i in range(10 * job_count)],
        )

        attributes = "<sorted_by=[key]>" if ordered else ""
        output = f"{attributes}{output_table}"
        create("table", output)

        op = map(
            ordered=ordered,
            track=False,
            in_=input_table,
            out=output,
            command=with_breakpoint("""read row; echo $row; BREAKPOINT; python3 -c '
import sys
import time

for row in sys.stdin.buffer:
    sys.stdout.buffer.write(row)
    sys.stdout.buffer.flush()
    time.sleep(1)
'"""),
            spec={
                "force_allow_job_interruption": True,
                "job_count": job_count,
                "job_io": {
                    "buffer_row_count": 1,
                },
                "mapper": {"format": "json"},
            },
        )

        jobs = wait_breakpoint(op)
        # The deadline also covers collecting Porto statistics before reporting the result.
        interrupt_job(jobs[0], interrupt_timeout=60_000)
        release_breakpoint()
        op.track()

        assert get(f"{input_table}/@row_count") == get(f"{output_table}/@row_count")

        assert op.get_job_count("completed") > job_count

    @authors("dakovalkov", "gritukan")
    @pytest.mark.xfail(run=False, reason="YT-14467")
    @flaky(max_runs=3)
    def test_map_soft_interrupt_job(self):
        create_test_tables(row_count=1)

        command = """(trap "echo '{interrupt=42}'; exit 0" SIGINT; BREAKPOINT;)"""

        op = map(
            track=False,
            command=with_breakpoint(command),
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "mapper": {
                    "interruption_signal": "SIGINT",
                },
            },
        )

        jobs = wait_breakpoint(op)
        interrupt_job(jobs[0])
        op.track()

        assert read_table("//tmp/t_out") == [{"interrupt": 42}]

    # YT-6324: false job interrupt when it does not consume any input data.
    @authors("klyachin")
    @pytest.mark.parametrize("ordered", [False, True])
    def test_map_no_consumption(self, ordered):
        create("table", "//tmp/in_1")
        write_table(
            "//tmp/in_1",
            [{"key": "%08d" % i, "value": "(t_1)", "data": "a" * (2 * 1024 * 1024)} for i in range(3)],
            table_writer={"block_size": 1024, "desired_chunk_size": 1024},
        )

        output = "//tmp/output"
        if ordered:
            output = "<sorted_by=[key]>" + output
        create("table", output)

        op = map(
            ordered=ordered,
            track=False,
            in_="//tmp/in_1",
            out=output,
            command="true",
            spec={
                "mapper": {"format": "dsv"},
                "max_failed_job_count": 1,
                "job_io": {
                    "buffer_row_count": 1,
                },
                "enable_job_splitting": False,
            },
        )
        op.track()

        assert get(op.get_path() + "/@progress/jobs/completed/total") == 1
        assert get(op.get_path() + "/@progress/jobs/completed/non-interrupted") == 1

    @authors("savrus")
    def test_ordered_map_many_jobs(self):
        create("table", "//tmp/t_input")
        create("table", "//tmp/t_output")
        original_data = [{"index": i} for i in range(10)]
        for row in original_data:
            write_table("<append=true>//tmp/t_input", row)

        op = map(
            in_="//tmp/t_input",
            out="//tmp/t_output",
            command="cat; echo stderr 1>&2",
            ordered=True,
            spec={"data_size_per_job": 1},
        )

        assert len(op.list_jobs()) == 10
        assert read_table("//tmp/t_output") == original_data

    @authors("achulkov2")
    def test_batch_row_count(self):
        # TODO(achulkov2): Lower/remove after cherry-picks.
        if self.Env.get_component_version("ytserver-controller-agent").abi <= (24, 1):
            pytest.skip()

        create("table", "//tmp/t_input")
        create("table", "//tmp/t_output")

        chunk_sizes = [15, 43, 57, 179, 2, 239, 13, 29, 315]
        original_data = [
            [{"chunk": chunk_index, "index": i} for i in range(chunk_sizes[chunk_index])]
            for chunk_index in range(len(chunk_sizes))
        ]
        for rows in original_data:
            write_table("<append=true>//tmp/t_input", rows)

        batch_row_count = 32

        map(
            in_="//tmp/t_input",
            out="//tmp/t_output",
            command="cat; echo stderr 1>&2",
            ordered=True,
            spec={"data_size_per_job": 1000, "batch_row_count": batch_row_count},
        )

        assert read_table("//tmp/t_output") == sum(original_data, start=[])
        chunk_ids = get("//tmp/t_output/@chunk_ids")
        assert sum(get(f"#{chunk_id}/@row_count") % batch_row_count == 0 for chunk_id in chunk_ids) >= len(chunk_ids) - 1

    @authors("max42", "savrus")
    @pytest.mark.parametrize("with_output_schema", [False, True])
    def test_ordered_map_remains_sorted(self, with_output_schema):
        create(
            "table",
            "//tmp/t_input",
            attributes={"schema": [{"name": "key", "sort_order": "ascending", "type": "int64"}]},
        )
        create("table", "//tmp/t_output")
        original_data = [{"key": i} for i in range(1000)]
        for i in range(10):
            write_table("<append=true>//tmp/t_input", original_data[100 * i:100 * (i + 1)])

        map(
            in_="//tmp/t_input",
            out="<sorted_by=[key]>//tmp/t_output" if with_output_schema else "//tmp/t_output",
            command="cat; sleep $(($RANDOM % 5)); echo stderr 1>&2",
            ordered=True,
            spec={"job_count": 5},
        )

        if with_output_schema:
            assert get("//tmp/t_output/@sorted")
            assert get("//tmp/t_output/@sorted_by") == ["key"]
        assert read_table("//tmp/t_output") == original_data

    # This is a really strange case that was added after YT-7507.
    @authors("max42")
    def test_ordered_map_job_count_consider_only_primary_size(self):
        create("table", "//tmp/t_input")
        create("table", "//tmp/t_output")
        for i in range(20):
            write_table("<append=true>//tmp/t_input", [{"a": "x" * 1024 * 1024}])

        op = map(
            in_="//tmp/t_input",
            out="//tmp/t_output",
            ordered=True,
            command="cat >/dev/null; echo stderr 1>&2",
            spec={"job_count": 10, "consider_only_primary_size": True},
        )

        assert len(op.list_jobs()) == 10

    @authors("faucct", "pogorelov")
    def test_job_collective(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"a": "b"})

        with pytest.raises(YtError, match="User job failed"):
            map(
                in_="//tmp/t1",
                out="//tmp/t2",
                command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then exit 1; fi',
                spec={"mapper": {"collective_options": {"size": 2}, "close_stdout_if_unused": True}},
            )
        with pytest.raises(YtError, match="echo"):
            map(
                in_="//tmp/t1",
                out="//tmp/t2",
                command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then sleep infinity; else echo "{foo=bar}"; fi',
                spec={"mapper": {"collective_options": {"size": 2}, "close_stdout_if_unused": True}},
            )
        map(
            in_="//tmp/t1",
            out="//tmp/t2",
            command='if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi',
            spec={"mapper": {"collective_options": {"size": 2}, "close_stdout_if_unused": True}},
        )

        res = read_table("//tmp/t2")
        assert res == [{"a": "b"}]

    @authors("pogorelov")
    def test_master_job_completed_before_secondary_scheduled(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"a": "b"}])
        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command="""if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi""",
            spec={
                "mapper": {
                    "collective_options": {
                        "size": 2,
                    },
                    "close_stdout_if_unused": True,
                },
                "data_weight_per_job": 1,
                "resource_limits": {"user_slots": 1},
            },
        )

        op.track()
        assert op.get_job_count("aborted") == 0

    @authors("faucct", "pogorelov")
    def test_job_collective_aborting(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"a": "b"})
        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command=with_breakpoint("""if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi; BREAKPOINT;"""),
            spec={"mapper": {"collective_options": {"size": 2}}},
        )
        wait_breakpoint(op, job_count=2)

        abort_job(get_job(op.id, wait_breakpoint(op, job_count=2)[0], attributes=["collective_id"])["collective_id"])

        wait(lambda: op.get_job_count("aborted") == 2)
        release_breakpoint()
        op.track()
        assert read_table("//tmp/t2") == [{"a": "b"}]

    @authors("faucct", "pogorelov")
    def test_job_collective_interrupting(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"a": "b"})
        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command=with_breakpoint("""if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then read row; echo $row; fi; BREAKPOINT; if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi"""),
            spec={"mapper": {"collective_options": {"size": 2}}},
        )
        job_ids = wait_breakpoint(op, job_count=2)
        print_debug("Fetched jobs: ", get_job(op.id, job_ids[0]))
        # collective_id equals master job id.
        collective_id = get_job(op.id, job_ids[0], attributes=["collective_id"])["collective_id"]
        with pytest.raises(YtError, match="Error interrupting job"):
            interrupt_job(({*job_ids} - {collective_id}).pop())
        interrupt_job(collective_id)
        release_breakpoint()
        op.track()
        assert op.get_job_count("aborted") == 0

    @authors("faucct", "pogorelov")
    def test_job_collective_with_slave_job_fail_and_operation_completion(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"a": "b"})
        op = map(
            in_="//tmp/t1",
            out="//tmp/t2",
            command=with_breakpoint(
                """BREAKPOINT; if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; elif (( "$YT_JOB_INDEX" < 2 )); then exit 1; fi"""
            ),
            spec={"mapper": {"collective_options": {"size": 2}}, "max_failed_job_count": 2},
            track=False,
        )
        first_incarnation = wait_breakpoint(op, job_count=2)
        collective_id = get_job(op.id, first_incarnation[0], attributes=["collective_id"])["collective_id"]
        secondary_job_id, = {*first_incarnation} - {collective_id}
        release_breakpoint(job_id=secondary_job_id)
        wait(lambda: get_job(op.id, secondary_job_id)["state"] == "failed", ignore_exceptions=True)
        wait_breakpoint(op, job_count=2)
        release_breakpoint()
        op.track()
        assert read_table("//tmp/t2") == [{"a": "b"}]

    @authors("pogorelov")
    def test_master_job_completed_operation_waits_for_slave(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"a": "b"}])
        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command=with_breakpoint(
                """BREAKPOINT; if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi"""
            ),
            spec={
                "mapper": {
                    "collective_options": {"size": 2},
                    "close_stdout_if_unused": True,
                },
            },
        )
        job_ids = wait_breakpoint(op, job_count=2)
        collective_id = get_job(op.id, job_ids[0], attributes=["collective_id"])["collective_id"]
        secondary_job_id, = {*job_ids} - {collective_id}

        release_breakpoint(job_id=collective_id)
        wait(lambda: op.get_job_count("completed") >= 1)
        time.sleep(2)
        assert op.get_state() == "running"

        release_breakpoint(job_id=secondary_job_id)
        op.track()

        assert read_table("//tmp/t2") == [{"a": "b"}]
        assert op.get_job_count("aborted") == 0

    @authors("pogorelov")
    def test_master_job_completed_slave_aborted(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"a": "b"}])
        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command=with_breakpoint(
                """BREAKPOINT; if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi"""
            ),
            spec={
                "mapper": {
                    "collective_options": {"size": 2},
                    "close_stdout_if_unused": True,
                },
            },
        )
        job_ids = wait_breakpoint(op, job_count=2)
        collective_id = get_job(op.id, job_ids[0], attributes=["collective_id"])["collective_id"]
        secondary_job_id, = {*job_ids} - {collective_id}

        release_breakpoint(job_id=collective_id)
        wait(lambda: op.get_job_count("completed") >= 1)

        abort_job(secondary_job_id)
        op.track()

        assert read_table("//tmp/t2") == [{"a": "b"}]
        assert op.get_job_count("aborted") == 1

    @authors("pogorelov")
    def test_master_job_completed_slave_failed(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"a": "b"}])
        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command=with_breakpoint(
                """BREAKPOINT; if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; else exit 1; fi"""
            ),
            spec={
                "mapper": {
                    "collective_options": {"size": 2},
                    "close_stdout_if_unused": True,
                },
                "max_failed_job_count": 2,
            },
        )
        job_ids = wait_breakpoint(op, job_count=2)
        collective_id = get_job(op.id, job_ids[0], attributes=["collective_id"])["collective_id"]
        secondary_job_id, = {*job_ids} - {collective_id}

        release_breakpoint(job_id=collective_id)
        wait(lambda: op.get_job_count("completed") >= 1)

        release_breakpoint(job_id=secondary_job_id)
        op.track()

        assert read_table("//tmp/t2") == [{"a": "b"}]
        assert op.get_job_count("failed") == 1

    @authors("pogorelov")
    def test_slave_aborted_before_master_completed_collective_restarts(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"a": "b"}])
        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command=with_breakpoint(
                """BREAKPOINT; if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; fi"""
            ),
            spec={
                "mapper": {
                    "collective_options": {"size": 2},
                    "close_stdout_if_unused": True,
                },
            },
        )
        first_incarnation = wait_breakpoint(op, job_count=2)
        collective_id = get_job(op.id, first_incarnation[0], attributes=["collective_id"])["collective_id"]
        secondary_job_id, = {*first_incarnation} - {collective_id}

        abort_job(secondary_job_id)
        wait(lambda: get_job(op.id, secondary_job_id)["state"] == "aborted", ignore_exceptions=True)

        release_breakpoint(job_id=collective_id)
        release_breakpoint(job_id=secondary_job_id)

        wait_breakpoint(op, job_count=2)
        release_breakpoint()
        op.track()

        assert read_table("//tmp/t2") == [{"a": "b"}]

    @authors("pogorelov")
    def test_slave_failed_before_master_completed_collective_restarts(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", [{"a": "b"}])
        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command=with_breakpoint(
                """BREAKPOINT; if [ "$YT_COLLECTIVE_MEMBER_RANK" == 0 ]; then cat; elif (( "$YT_JOB_INDEX" < 2 )); then exit 1; fi"""
            ),
            spec={
                "mapper": {
                    "collective_options": {"size": 2},
                    "close_stdout_if_unused": True,
                },
                "max_failed_job_count": 2,
            },
        )
        first_incarnation = wait_breakpoint(op, job_count=2)
        collective_id = get_job(op.id, first_incarnation[0], attributes=["collective_id"])["collective_id"]
        secondary_job_id, = {*first_incarnation} - {collective_id}

        release_breakpoint(job_id=secondary_job_id)
        wait(lambda: get_job(op.id, secondary_job_id)["state"] == "failed", ignore_exceptions=True)

        release_breakpoint(job_id=collective_id)

        wait_breakpoint(op, job_count=2)
        release_breakpoint()
        op.track()

        assert read_table("//tmp/t2") == [{"a": "b"}]

    @authors("ifsmirnov")
    def test_disallow_partially_sorted_output(self):
        create(
            "table",
            "//tmp/t",
            attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]},
        )
        write_table("//tmp/t", [{"key": 1}])

        with raises_yt_error("YPath attribute \"partially_sorted\" can be set only for dynamic tables"):
            map(in_="//tmp/t", out="<partially_sorted=%true>//tmp/t", command="cat")

    @authors("gritukan")
    def test_data_flow(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"a": "b"})

        def get_directions(op):
            data_flow = get(op.get_path() + "/@progress/data_flow")
            directions = {}
            for direction in data_flow:
                directions[(direction["source_name"], direction["target_name"])] = direction
            return directions

        op = map(track=False, in_="//tmp/t1", out="//tmp/t2", command="cat")
        op.track()

        directions = get_directions(op)
        assert len(directions) == 2
        assert directions[("input", "map")]["job_data_statistics"]["data_weight"] == 0
        assert directions[("input", "map")]["teleport_data_statistics"]["data_weight"] == 2
        assert directions[("map", "output")]["job_data_statistics"]["data_weight"] == 2
        assert directions[("map", "output")]["teleport_data_statistics"]["data_weight"] == 0

        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command="cat",
            spec={"auto_merge": {"mode": "relaxed"}},
        )
        op.track()
        assert read_table("//tmp/t2") == [{"a": "b"}]

        directions = get_directions(op)
        assert len(directions) == 3
        assert directions[("input", "map")]["job_data_statistics"]["data_weight"] == 0
        assert directions[("input", "map")]["teleport_data_statistics"]["data_weight"] == 2
        assert directions[("map", "auto_merge")]["job_data_statistics"]["data_weight"] == 2
        assert directions[("map", "auto_merge")]["teleport_data_statistics"]["data_weight"] == 0
        assert directions[("auto_merge", "output")]["job_data_statistics"]["data_weight"] + directions[("auto_merge", "output")]["teleport_data_statistics"]["data_weight"] == 2

    @authors("gritukan")
    def test_data_flow_graph(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"a": "b"})

        def get_edges(graph):
            result = {}
            for from_ in graph["edges"].keys():
                for to in graph["edges"][from_].keys():
                    result[(from_, to)] = graph["edges"][from_][to]

            return result

        op = map(track=False, in_="//tmp/t1", out="//tmp/t2", command="cat")
        op.track()

        data_flow_graph = get(op.get_path() + "/@progress/data_flow_graph")
        assert data_flow_graph["topological_ordering"] == ["source", "map", "sink"]

        edges = get_edges(data_flow_graph)
        assert len(edges) == 2
        assert edges[("source", "map")]["statistics"]["row_count"] == 1
        assert edges[("map", "sink")]["statistics"]["row_count"] == 1

        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command="cat",
            spec={"auto_merge": {"mode": "relaxed"}},
        )
        op.track()

        data_flow_graph = get(op.get_path() + "/@progress/data_flow_graph")
        assert data_flow_graph["topological_ordering"] == [
            "source",
            "map",
            "auto_merge",
            "sink",
        ]

        edges = get_edges(data_flow_graph)
        assert len(edges) == 3
        assert edges[("source", "map")]["statistics"]["row_count"] == 1
        assert edges[("map", "auto_merge")]["statistics"]["row_count"] == 1
        assert edges[("auto_merge", "sink")]["statistics"]["row_count"] == 1

    @authors("gritukan")
    def test_end_of_stream(self):
        create("table", "//tmp/in1")
        create("table", "//tmp/in2")
        create("table", "//tmp/out")

        write_table("//tmp/in1", [{"x": 1}])
        write_table("//tmp/in2", [{"x": 2}])

        op = map(
            ordered=True,
            in_=["//tmp/in1", "//tmp/in2"],
            out="//tmp/out",
            command="cat 1>&2",
            spec={
                "job_io": {"control_attributes": {"enable_end_of_stream": True}},
                "mapper": {"format": yson.loads(b"<format=text>yson")},
                "job_count": 1,
            },
        )

        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        stderr_bytes = op.read_stderr(job_ids[0])

        assert (
            stderr_bytes
            == b"""<"table_index"=0;>#;
{"x"=1;};
<"table_index"=1;>#;
{"x"=2;};
<"end_of_stream"=%true;>#;
"""
        )

    @authors("gritukan")
    def test_block_cache(self):
        if self.Env.get_component_version("ytserver-job-proxy").abi <= (20, 3):
            pytest.skip()
        if self.Env.get_component_version("ytserver-controller-agent").abi <= (21, 3):
            pytest.skip()

        create("table", "//tmp/in")
        create("table", "//tmp/out")
        write_table("//tmp/in", [{"x": i, "y": "A" * 10000} for i in range(100)])

        input_tables = ["//tmp/in[#{}:#{}]".format(i, i + 1) for i in range(100)]

        op = map(
            in_=input_tables,
            out="//tmp/out",
            command="grep xx || true",
            spec={
                "job_count": 1,
                "job_io": {
                    "table_reader": {
                        "use_async_block_cache": True,
                    },
                    "block_cache": {
                        "compressed_data": {
                            "capacity": 1024 ** 2
                        },
                    },
                },
            },
        )
        op.track()

        statistics = get(op.get_path() + "/@progress/job_statistics_v2")

        read_from_disk = extract_statistic_v2(statistics, "chunk_reader_statistics.data_bytes_read_from_disk")
        read_from_cache = extract_statistic_v2(statistics, "chunk_reader_statistics.data_bytes_read_from_cache")
        assert read_from_cache == 99 * read_from_disk

    @authors("alexkolodezny")
    def test_chunk_reader_timing_statistics(self):
        if self.Env.get_component_version("ytserver-job-proxy").abi < (21, 3):
            pytest.skip()
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")
        write_table("//tmp/t_in", [{"x": i, "y": "A" * 10000} for i in range(100)])

        op = map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="sleep 1",
        )

        wait(lambda: assert_statistics(op, "chunk_reader_statistics.idle_time", lambda idle_time: idle_time > 1000))

    @authors("egor-gutrov")
    def test_auto_create(self):
        create("table", "//tmp/t_input")
        write_table("//tmp/t_input", [{"a": "b"}])

        with raises_yt_error("Node .* has no child with key .*"):
            map(
                in_="//tmp/t_input",
                out="//tmp/t_output",
                command="cat",
            )
        map(
            in_="//tmp/t_input",
            out="<create=true>//tmp/t_output",
            spec={
                "core_table_path": "<create=true>//tmp/core_table",
                "stderr_table_path": "<create=true>//tmp/stderr_table",
            },
            command="cat",
        )
        assert read_table("//tmp/t_output") == [{"a": "b"}]
        assert exists("//tmp/stderr_table")
        assert exists("//tmp/core_table")

        with raises_yt_error("Failed jobs limit exceeded"):
            map(
                in_="//tmp/t_input",
                out="<create=true>//tmp/t_output1",
                spec={
                    "core_table_path": "<create=true>//tmp/core_table1",
                    "stderr_table_path": "<create=true>//tmp/stderr_table1",
                },
                command="exit 1",
            )
        assert not exists("//tmp/t_output1")
        assert exists("//tmp/stderr_table1")
        assert exists("//tmp/core_table1")

    @authors("dann239")
    def test_auto_create_with_attributes(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"foo": "bar"}])

        map(
            in_="//tmp/in",
            out='<create={}>//tmp/out',
            command="cat",
        )

        assert exists("//tmp/out")

        map(
            in_="//tmp/in",
            out='<create={abacaba="dabacaba"}>//tmp/out2',
            command="cat",
        )

        assert exists("//tmp/out2")
        assert get("//tmp/out2/@abacaba") == "dabacaba"

        with pytest.raises(YtError, match='Attribute "create" cannot be of type "int64"'):
            map(
                in_="//tmp/in",
                out="<create=42>//tmp/out3",
                command="cat",
            )

        with pytest.raises(YtError, match="Error parsing boolean value"):
            map(
                in_="//tmp/in",
                out="<create=please>//tmp/out4",
                command="cat",
            )

        with raises_yt_error("Failed jobs limit exceeded"):
            map(
                in_="//tmp/in",
                out='<create={}>//tmp/out2',
                command="exit 1",
                spec={
                    "core_table_path": '<create={abacaba="daba"}>//tmp/core_table2',
                    "stderr_table_path": '<create={abacaba="caba"}>//tmp/stderr_table2',
                },
            )

        assert exists("//tmp/core_table2")
        assert get("//tmp/core_table2/@abacaba") == "daba"
        assert exists("//tmp/stderr_table2")
        assert get("//tmp/stderr_table2/@abacaba") == "caba"

    @authors("galtsev")
    @pytest.mark.parametrize("hunks", [True, False])
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_interrupts_disabled_for_static_table_with_hunks(self, hunks, optimize_for):
        if self.Env.get_component_version("ytserver-controller-agent").abi <= (23, 2):
            pytest.skip()

        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "any"},
        ]

        if hunks:
            schema[1]["max_inline_hunk_size"] = 10

        create("table", "//tmp/t_in", attributes={
            "optimize_for": optimize_for,
            "schema": schema,
        })
        create("table", "//tmp/t_out")

        rows = [{"key": 0, "value": "0"}, {"key": 2, "value": "z" * 100}]
        write_table("//tmp/t_in", rows)

        def run_map():
            op = map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                spec={"mapper": {"format": "json"}},
                command=with_breakpoint("""read row; echo $row; BREAKPOINT; cat"""),
                track=False,
            )

            jobs = wait_breakpoint(op)
            interrupt_job(jobs[0])
            release_breakpoint()
            op.track()

        if hunks:
            with pytest.raises(YtError, match="Error interrupting job"):
                run_map()
        else:
            run_map()

            assert read_table("//tmp/t_out") == rows

    @authors("coteeq")
    def test_preallocate_chunk_lists(self):
        if self.Env.get_component_version("ytserver-controller-agent").abi <= (23, 2):
            pytest.skip()

        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"foo": "bar"})

        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command=with_breakpoint("cat && echo stderr > /proc/self/fd/2 && BREAKPOINT"),
            spec={
                # Chunk lists creation may be slow.
                # We allocate them in materialization,
                # so we should have them ready for the first job.
                "suspend_operation_after_materialization": True,
            }
        )

        # Wait for the CreateChunkLists to complete.
        wait(lambda: get(op.get_path() + "/@suspended"))
        time.sleep(1)
        op.resume()

        # orchid does not outlive operation, so we need to inspect it in the middle of the operation
        wait_breakpoint(op)

        assert get(
            op.get_path() + "/controller_orchid/progress/schedule_job_statistics/failed/not_enough_chunk_lists"
        ) == 0

        release_breakpoint()
        op.track()

    @authors("coteeq", "dann239")
    @pytest.mark.parametrize("tactics,restore_before_scrape", [
        ("wait", False),
        ("fail", True),
        ("fail", False),
    ])
    def test_map_unavailable_chunk_on_job(self, tactics, restore_before_scrape):
        if tactics == "fail":
            skip_if_component_old(self.Env, (27, 1), "controller-agent")
            update_controller_agent_config("enable_chunk_probation_for_fail_tactics", True)

        create("table", "//tmp/t_in", attributes={
            "schema": [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "int64"},
            ],
            "replication_factor": 1,
        })
        data = [
            {"key": 1, "value": 1},
            {"key": 2, "value": 1},
            {"key": 3, "value": 1},
        ]
        write_table("//tmp/t_in", data)

        # Filter out nodes which host the input table,
        # so we do not accidentally ban nodes with jobs.
        chunk_ids = get("//tmp/t_in/@chunk_ids")
        assert len(chunk_ids) == 1
        table_nodes = [str(node) for node in get("#" + str(chunk_ids[0]) + "/@stored_replicas")]
        assert len(table_nodes) == 1
        all_nodes = get("//sys/cluster_nodes")
        non_table_nodes = [node for node in all_nodes if node not in table_nodes]
        assert len(non_table_nodes) == self.NUM_NODES - 1
        scheduling_filter = " | ".join(non_table_nodes)

        try:
            update_controller_agent_config("chunk_location_throttler/limit", 0.0)

            op = map(
                track=False,
                command=";".join([
                    events_on_fs().wait_event_cmd("run_job"),
                    "cat",
                ]),
                in_=["//tmp/t_in"],
                out=["<create=%true>//tmp/t_out"],
                spec={
                    "testing": {
                        # Need some delay, so we can ban nodes before job started
                        "build_job_spec_proto_delay": 2000,
                    },
                    "scheduling_tag_filter": scheduling_filter,
                    "unavailable_chunk_tactics": tactics,
                    "job_io": {
                        "table_reader": {
                            # Fail fast
                            "retry_count": 1,
                        }
                    },
                }
            )

            # Wait until controller fetches tables.
            wait(lambda: op.get_state() == "running")

            # Lose the chunk. Hopefully we will do this while controller prepares
            # jobspec (thus build_job_spec_proto_delay in operation spec).
            set_nodes_banned(table_nodes, True)
            wait(lambda: get("#{0}/@replication_status/default/lost".format(chunk_ids[0])))

            # Wait for the job to be aborted due to failed chunks.
            # NB(coteeq): The abort may hang for a bit in the CI, so the timeout is increased.
            wait(lambda: op.get_job_count("aborted") > 0, timeout=60)

            def get_unavailable_chunks_orchid():
                path = "/controller_orchid/unavailable_input_chunks"
                if self.Env.get_component_version("ytserver-controller-agent").abi >= (24, 1):
                    path += "/<local>"
                return path
            assert get(op.get_path() + get_unavailable_chunks_orchid()) == [chunk_ids[0]]

            if restore_before_scrape:
                set_nodes_banned(table_nodes, False)
                wait(lambda: not get(f"#{chunk_ids[0]}/@replication_status/default/lost"))

            # Allow to locate chunk
            remove("//sys/controller_agents/config/chunk_location_throttler")

            # Allow jobs to finish
            events_on_fs().notify_event("run_job")
            if tactics == "fail" and not restore_before_scrape:
                with raises_yt_error(f"Input chunk {chunk_ids[0]} is unavailable"):
                    op.track()
                return

            if not restore_before_scrape:
                set_nodes_banned(table_nodes, False)
            op.track()

        finally:
            remove("//sys/controller_agents/config/chunk_location_throttler", force=True)
            set_nodes_banned(table_nodes, False)

        assert sorted_dicts(read_table("//tmp/t_out")) == sorted_dicts(data)

    @authors("coteeq")
    @pytest.mark.parametrize("mode", ["query", "passthrough"])
    def test_latency_statistics(self, mode):
        skip_if_component_old(self.Env, (25, 1), "controller-agent")
        skip_if_component_old(self.Env, (25, 1), "node")
        create("table", "//tmp/t1")
        create("table", "//tmp/t_out0")
        create("table", "//tmp/t_out1")
        create("table", "//tmp/t_out2")

        maybe_input_query = {}
        if mode == "query":
            maybe_input_query = {
                "input_query": "key * 2, value"
            }
            alter_table(
                "//tmp/t1",
                schema=[
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ]
            )

        write_table("//tmp/t1", [{"key": i, "value": "val_{i}"} for i in range(10)])
        op = map(
            in_=["//tmp/t1"],
            out=["//tmp/t_out0", "//tmp/t_out1", "//tmp/t_out2"],
            # For non-native bash speakers:
            # this command sleeps 1 sec, writes to descriptor 4,
            # sleeps 1 more sec and writes to stdout (aka descriptor 1).
            command="sleep 1 && tee /proc/self/fd/4 | (sleep 1 && cat)",
            spec={
                **maybe_input_query
            }
        )
        op.track()

        statistics = get(op.get_path() + "/@progress/job_statistics_v2")

        first_read = extract_statistic_v2(statistics, "latency.input.time_to_first_read_batch")
        first_written = extract_statistic_v2(statistics, "latency.input.time_to_first_written_batch")

        first_read_from_job_0 = extract_statistic_v2(statistics, "latency.output.0.time_to_first_read_batch")
        first_read_from_job_1 = extract_statistic_v2(statistics, "latency.output.1.time_to_first_read_batch")
        first_read_from_job_2 = extract_statistic_v2(statistics, "latency.output.2.time_to_first_read_batch")

        first_read_from_job_total = extract_statistic_v2(statistics, "latency.output.total.min_time_to_first_read_batch")

        assert 0 < first_read <= first_written
        assert first_written <= first_read_from_job_0
        assert first_written <= first_read_from_job_1
        # No writes to third table.
        assert first_read_from_job_2 is None

        assert first_read_from_job_total == min(first_read_from_job_0, first_read_from_job_1)

        assert first_read_from_job_0 >= 2000
        assert first_read_from_job_1 >= 1000

    @authors("apollo1321")
    def test_job_count_with_skewed_row_sizes(self):
        skip_if_component_old(self.Env, (25, 2), "controller-agent")
        create("table", "//tmp/t_in")
        rows_batches = [
            [{"k": "v"}, {"k": "v"}],
            [{"k": "v"}, {"k": "v"}],
            [{"k": "v" * 5000}],
            [{"k": "v"}],
        ]

        for rows in rows_batches:
            write_table("<append=true>//tmp/t_in", rows)

        for job_count in [1, 2, 5, 6]:
            op = map(
                in_="//tmp/t_in",
                out="<create=true>//tmp/t_out",
                command="cat > /dev/null",
                spec={
                    "job_count": job_count,
                },
            )

            assert op.get_job_count("completed") == job_count

    @authors("apollo1321")
    def test_job_count_with_small_max_data_slices_per_job(self):
        skip_if_component_old(self.Env, (25, 3), "controller-agent")
        create("table", "//tmp/t_in")

        for _ in range(5):
            write_table("<append=%true>//tmp/t_in", [
                {"col": "a" * 1024},
                {"col": "a" * 1024},
                {"col": "a" * 1024},
                {"col": "a" * 1024},
            ])

        op = map(
            in_="//tmp/t_in",
            out="<create=true>//tmp/t_out",
            command="cat > /dev/null",
            spec={
                "job_count": 5,
                "max_data_slices_per_job": 1,
            },
        )

        assert op.get_job_count("completed") == 5
        max_data_weight = extract_statistic_v2(op.get_statistics(), "data.input.data_weight", summary_type="max")

        assert 4_000 <= max_data_weight <= 4_200
        assert "too_many_slices_in_jobs" in op.get_alerts()

    @authors("coteeq")
    @not_implemented_in_sequoia
    def test_columnar_acl_rename_columns(self):
        create_user("u")
        create(
            "table",
            "//tmp/t_in",
            attributes={
                "schema": make_schema(
                    [
                        {"name": "public", "type": "string"},
                        {"name": "secret", "type": "string"},
                    ],
                ),
                "acl": [make_ace("deny", "u", "read", columns="secret")],
            },
        )

        write_table("//tmp/t_in", {"secret": "secret_value", "public": "public_value"})

        create("table", "//tmp/t_out")

        map(
            in_="<rename_columns={secret=public;public=secret}>//tmp/t_in",
            out="//tmp/t_out",
            command="cat",
            spec={
                "omit_inaccessible_columns": True,
            },
            authenticated_user="u",
        )

        assert read_table("//tmp/t_out") == [{"secret": "public_value"}]

        create("table", "//tmp/t_out_as_file")

        def run_with_file(file_attributes):
            attributes = {
                "format": "yson",
                "file_name": "as_file.yson",
            }
            attributes.update(file_attributes)
            file_path = yson.to_yson_type("//tmp/t_in", attributes=attributes)

            map(
                in_="//tmp/t_in{public}",
                out="//tmp/t_out_as_file",
                command="cat ./as_file.yson",
                spec={
                    "mapper": {
                        "file_paths": [
                            file_path,
                        ],
                        "format": yson.loads(b"<format=text>yson"),
                    }
                },
                authenticated_user="u",
            )

        run_with_file({
            "rename_columns": {
                "secret": "public",
                "public": "secret",
            },
            "columns": [
                "secret",
            ],
        })

        assert read_table("//tmp/t_out_as_file") == [{"secret": "public_value"}]

        with raises_yt_error("Access denied for user .* permission for column .* of node .* is denied for .* by ACE at node .*"):
            run_with_file({
                "rename_columns": {
                    "secret": "public",
                    "public": "secret",
                },
                "columns": [
                    "public",
                ],
            })

    @authors("coteeq")
    def test_rename_columns_for_output_tables(self):
        # NB: Renaming is _not_ supported here. This test just checks that controller does not mind
        # having "rename_columns" in path.
        create_user("u")
        create("table", "//tmp/t_in")
        create(
            "table",
            "//tmp/t_out",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
            },
        )

        write_table("//tmp/t_in", [{"key": 42, "value": "hi"}])

        map(
            in_="//tmp/t_in",
            out="<rename_columns={key=key1;value=value2;non_existent=non_existent}>//tmp/t_out",
            command="cat",
        )

    @authors("apollo1321")
    @pytest.mark.parametrize("ordered", [False, True])
    def test_interruption_with_inaccurate_columnar_statistics_estimation(self, ordered):
        MAPPER = """
python3 -u -c '
import json
import os
import sys

unbuffered_stdin = os.fdopen(sys.stdin.fileno(), "rb", buffering=0)
input = json.loads(unbuffered_stdin.readline())

print(json.dumps(input))
'"""

        table_count = 2
        column_count = 20
        for j in range(table_count):
            create("table", f"//tmp/t_in{j}", attributes={
                "schema": make_schema([
                    {"name": f"col{i}", "type": "string"}
                    for i in range(column_count)
                ]),
                "optimize_for": "scan",
            })

        def sample_size():
            return max(int(random.gauss(200, 100)), 1)

        set("//sys/@config/chunk_manager/max_heavy_columns", 1)

        for q in range(table_count):
            for _ in range(1 if ordered else 2):
                write_table(
                    f"<append=%true>//tmp/t_in{q}",
                    [{f"col{i}": make_random_string(sample_size()) for i in range(column_count)} for _ in range(2)],
                    table_writer={"block_size": 1, "desired_chunk_size": 1},
                )

        columns = [f"col{i}" for i in range(column_count)]

        def choose_columns():
            selected_columns = random.sample(columns, k=column_count - 1)
            return "{{{}}}".format(",".join(selected_columns))

        op = map(
            ordered=True,
            track=False,
            in_=[f"//tmp/t_in{i}{choose_columns()}" for i in range(table_count)],
            out=[f"<create=%true>//tmp/t_out{i}" for i in range(table_count)],
            command=with_breakpoint(MAPPER + "; BREAKPOINT; cat"),
            spec={
                "mapper": {"format": "json"},
                "max_failed_job_count": 1,
                "ordered": ordered,
                "job_io": {
                    "buffer_row_count": 1,
                    "pipe_capacity": 200,
                },
                "enable_job_splitting": False,
                "max_speculative_job_count_per_task": 0,
                "input_table_columnar_statistics": {
                    "enabled": True,
                    "mode": "from_master",
                },
                "job_count": 1,
                "force_allow_job_interruption": True,
            },
        )

        jobs = wait_breakpoint(op, job_count=1)

        op.interrupt_job(jobs[0])

        release_breakpoint()

        op.track()

    @authors("apollo1321")
    def test_interruption_does_not_increase_compressed_data_size(self):
        skip_if_component_old(self.Env, (26, 2), "controller-agent")
        create("table", "//tmp/t_in", attributes={
            "schema": make_schema([
                {"name": "selected", "type": "string"},
                {"name": "payload", "type": "string"},
            ]),
            "optimize_for": "scan",
            "replication_factor": 1,
        })
        write_table(
            "//tmp/t_in",
            [{"selected": "", "payload": "x" * 1000}] * 2050,
        )
        create("table", "//tmp/t_out", attributes={"replication_factor": 1})

        op = map(
            track=False,
            in_="//tmp/t_in{selected}",
            out="//tmp/t_out",
            command=with_breakpoint("read row; BREAKPOINT; cat"),
            spec={
                "mapper": {"format": "json"},
                "job_count": 1,
                "job_io": {
                    "buffer_row_count": 1,
                    "pipe_capacity": 200,
                },
                "enable_job_splitting": False,
                "max_speculative_job_count_per_task": 0,
                "input_table_columnar_statistics": {
                    "enabled": True,
                    "mode": "from_master",
                },
                "force_allow_job_interruption": True,
            },
        )

        job_id, = wait_breakpoint(op, job_count=1)
        op.interrupt_job(job_id)
        release_breakpoint()
        op.track()

    @authors("apollo1321")
    def test_fail_tactics_with_chunk_scraper(self):
        create("table", "//tmp/t_in")
        set("//tmp/t_in/@replication_factor", 1)

        write_table("<append=%true>//tmp/t_in", [
            {"col": "1"},
            {"col": "2"},
        ])

        mapper_cmd = " ; ".join(
            [
                "cat",
                events_on_fs().notify_event_cmd("mapper_started"),
                events_on_fs().wait_event_cmd("continue_mapper"),
            ]
        )

        op = map(
            in_="//tmp/t_in",
            out="<create=true>//tmp/t_out",
            command=mapper_cmd,
            spec={
                "job_count": 2,
                "unavailable_chunk_strategy": "fail",
                "unavailable_chunk_tactics": "fail",
                "resource_limits": {"user_slots": 1},
                "job_io": {"table_reader": {"retry_count": 1, "pass_count": 1}},
                "testing": {
                    "fail_operation_delay": "10s",
                }
            },
            track=False,
        )

        events_on_fs().wait_event("mapper_started", timeout=timedelta(1000))

        chunk_id = get_singular_chunk_id("//tmp/t_in")
        replicas = get("#{0}/@stored_replicas".format(chunk_id))
        set_nodes_banned(replicas, True)

        events_on_fs().notify_event("continue_mapper")

        time.sleep(5)

        set_nodes_banned(replicas, False)

        with raises_yt_error(f"Input chunk {chunk_id} is unavailable"):
            op.track()

    @authors("apollo1321")
    def test_fail_tactics_with_chunk_available_again(self):
        skip_if_component_old(self.Env, (27, 1), "controller-agent")

        update_scheduler_config(
            "testing_options/finish_operation_transition_delay",
            {"duration": 20000, "type": "async"})

        create("table", "//tmp/t_in", attributes={"replication_factor": 1})

        write_table("<append=%true>//tmp/t_in", [{"col": "1"}])
        skipped_chunk_id = get_first_chunk_id("//tmp/t_in")
        set_nodes_banned(get(f"#{skipped_chunk_id}/@stored_replicas"), True)

        write_table("<append=%true>//tmp/t_in", [{"col": "2"}])
        chunk_id = get("//tmp/t_in/@chunk_ids/1")
        replicas = get(f"#{chunk_id}/@stored_replicas")

        op = map(
            in_="//tmp/t_in",
            out="<create=true>//tmp/t_out",
            command=with_breakpoint("BREAKPOINT ; cat"),
            spec={
                "unavailable_chunk_strategy": "skip",
                "unavailable_chunk_tactics": "fail",
            },
            track=False,
        )
        wait_breakpoint(op)

        unavailable_chunks_path = op.get_orchid_path() + "/unavailable_input_chunks/<local>"

        set_nodes_banned(replicas, True)
        wait(lambda: op.get_state() == "failing")

        set_nodes_banned(replicas, False)
        wait(lambda: get(unavailable_chunks_path) == [skipped_chunk_id])

        with raises_yt_error(f"Input chunk {chunk_id} is unavailable"):
            op.track()


##################################################################


class TestSchedulerMapCommandsPorto(TestSchedulerMapCommands):
    ENABLE_MULTIDAEMON = False  # Use porto.
    USE_PORTO = True


##################################################################


class TestSchedulerMapCommandsMulticell(TestSchedulerMapCommands):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 15
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    @authors("babenko")
    def test_multicell_input_fetch(self):
        create("table", "//tmp/t1", attributes={"external_cell_tag": self.CHUNK_HOST_CELL_TAGS[0]})
        write_table("//tmp/t1", [{"a": 1}])
        create("table", "//tmp/t2", attributes={"external_cell_tag": self.CHUNK_HOST_CELL_TAGS[1]})
        write_table("//tmp/t2", [{"a": 2}])

        create("table", "//tmp/t_in")
        merge(mode="ordered", in_=["//tmp/t1", "//tmp/t2"], out="//tmp/t_in")

        create("table", "//tmp/t_out")
        map(in_="//tmp/t_in", out="//tmp/t_out", command="cat")

        assert_items_equal(read_table("//tmp/t_out"), [{"a": 1}, {"a": 2}])


##################################################################


class TestSchedulerMapCommandsPortal(TestSchedulerMapCommandsMulticell):
    ENABLE_MULTIDAEMON = True
    ENABLE_TMP_PORTAL = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestSchedulerMapCommandsShardedTx(TestSchedulerMapCommandsPortal):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 5
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "chunk_host"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["cypress_node_host"]},
        "14": {"roles": ["transaction_coordinator"]},
        "15": {"roles": ["transaction_coordinator"]},
    }


class TestSchedulerMapCommandsSysOperationsRootstock(TestSchedulerMapCommandsShardedTx):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    NUM_TEST_PARTITIONS = 24
    ENABLE_SYS_OPERATIONS_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "sequoia_node_host", "transaction_coordinator"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["sequoia_node_host"]},
        "14": {"roles": ["chunk_host"]},
        "15": {"roles": ["transaction_coordinator"]},
    }


class TestSchedulerMapCommandsSequoia(TestSchedulerMapCommandsSysOperationsRootstock):
    ENABLE_MULTIDAEMON = True
    ENABLE_TMP_ROOTSTOCK = True

    @authors("babenko")
    @with_cypress_dir
    def test_input_locks_with_links_outside_sequoia(self):
        inputs = []
        rows = [{"index": i} for i in range(12)]
        for i, row in enumerate(rows):
            path = f"//tmp/in{i}"
            target = f"//cypress/in{i}" if i % 2 else path
            create("table", target)
            write_table(target, [row])
            if target != path:
                link(target, path)
            inputs.append(path)

        create("table", "//tmp/out")
        merge(mode="ordered", in_=inputs, out="//tmp/out")
        assert read_table("//tmp/out") == rows


##################################################################


class TestWriterTimingStatistics(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1
    USE_DYNAMIC_TABLES = True

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "exec_node": {
                "job_reporter": {
                    "min_repeat_delay": 1000,
                    "max_repeat_delay": 5000,
                },
            },
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "job_reporter": {
                "min_repeat_delay": 1000,
                "max_repeat_delay": 5000,
            },
        },
    }

    def setup_method(self, method):
        super().setup_method(method)
        sync_create_cells(1)
        init_operations_archive.create_tables_latest_version(
            self.Env.create_native_client(), override_tablet_cell_bundle="default"
        )

    @authors("coteeq")
    def test_writer_timing_statistics(self):
        skip_if_component_old(self.Env, (26, 2), "node")
        create("table", "//tmp/t1")
        create("table", "//tmp/t_out0", attributes={"chunk_writer": {"testing_delay_before_chunk_close": 100}})
        create("table", "//tmp/t_out1", attributes={"chunk_writer": {"testing_delay_before_chunk_close": 100}})
        create("table", "//tmp/t_out2", attributes={"chunk_writer": {"testing_delay_before_chunk_close": 100}})

        write_table("//tmp/t1", [{"key": i, "value": "val_{i}"} for i in range(10000)])
        op = map(
            in_=["//tmp/t1"],
            out=["//tmp/t_out0", "//tmp/t_out1", "//tmp/t_out2"],
            command="sleep 1 && tee /proc/self/fd/4 | (sleep 1 && cat)",
            spec={
                "job_io": {
                    # Try really hard to write as slow as possible
                    "table_writer": {
                        "block_size": 1,
                        "desired_chunk_size": 1,
                    }
                }
            }
        )

        progress = get_operation(op.id, attributes=["progress"])["progress"]
        statistics = progress["job_statistics_v2"]
        chunk_count = len(get("//tmp/t_out0/@chunk_ids"))

        assert progress["jobs"]["completed"]["total"] == 1
        wait(lambda: len(op.list_jobs()) == 1)
        job_id, = op.list_jobs()
        wait(lambda: "running" in get_job_phase_durations(get_job(op.id, job_id).get("events", [])))
        phase_durations = get_job_phase_durations(get_job(op.id, job_id)["events"])
        writer_lifetime_ms = (phase_durations["preparing_job"] + phase_durations["running"]).total_seconds() * 1000

        eps_ms = 20
        # The empty writer's Close() shares the single-threaded ChunkWriter queue with the two
        # writers closing real chunks, so its overhead over the injected delay is not tiny.
        close_eps_ms = 1000

        def assert_total_time(total_time):
            # Not very precise :(.
            assert abs(writer_lifetime_ms - total_time) < 1000

        for table_index in [0, 1]:
            wait_time = extract_statistic_v2(statistics, f"chunk_writer_statistics.{table_index}.wait_time")
            write_time = extract_statistic_v2(statistics, f"chunk_writer_statistics.{table_index}.write_time")
            idle_time = extract_statistic_v2(statistics, f"chunk_writer_statistics.{table_index}.idle_time")
            close_time = extract_statistic_v2(statistics, f"chunk_writer_statistics.{table_index}.close_time")

            assert wait_time > eps_ms
            assert write_time > eps_ms
            assert close_time >= 100 * chunk_count
            assert_total_time(idle_time + wait_time + write_time + close_time)

        for table_index in [2]:
            wait_time = extract_statistic_v2(statistics, f"chunk_writer_statistics.{table_index}.wait_time")
            write_time = extract_statistic_v2(statistics, f"chunk_writer_statistics.{table_index}.write_time")
            idle_time = extract_statistic_v2(statistics, f"chunk_writer_statistics.{table_index}.idle_time")
            close_time = extract_statistic_v2(statistics, f"chunk_writer_statistics.{table_index}.close_time")

            assert wait_time == 0
            assert write_time == 0
            assert 100 <= close_time < 100 + close_eps_ms  # testing_delay_before_chunk_close + eps.
            assert_total_time(idle_time + wait_time + write_time + close_time)


##################################################################


class TestWriteBufferEstimation(YTEnvSetup):
    NUM_NODES = 1
    NUM_SCHEDULERS = 1

    @authors("don-dron")
    def test_write_buffer_estimation(self):
        columns = []

        for i in range(32):
            columns.append("c{}".format(i))

        schema = []

        for c in columns:
            schema.append({"name": c, "type": "string"})

        create("table", "//tmp/t_input", attributes={"schema": schema, "optimize_for": "scan", "replication_factor": 1})
        create("table", "//tmp/t_output", attributes={"schema": schema, "optimize_for": "scan", "replication_factor": 1})

        for row in range(1):
            values = []

            for c in columns:
                values.append({c: "{}".format(row)})

            write_table("<append=true>//tmp/t_input", values, verbose=False)

        op = map(
            in_="//tmp/t_input",
            out="//tmp/t_output",
            command="cat",
            spec={
                "mapper": {"format": "dsv"},
                "resource_limits": {"user_slots": 10},
                "job_count": 10,
                "max_speculative_job_count_per_task": 0,
                "enable_job_splitting": False,
                "auto_merge": {
                    "mode": "disabled"
                }
            },
        )

        op.track()

        statistics = get(op.get_path() + "/controller_orchid/progress/job_statistics_v2")

        memory_with_fixed_buffers = extract_statistic_v2(
            statistics,
            key="job_proxy.estimated_memory",
            summary_type="sum")
        print_debug("Estimated memory with fixed write buffers {}".format(memory_with_fixed_buffers))
        assert memory_with_fixed_buffers >= 16 * 10 * 1024**2

        op = map(
            in_="//tmp/t_input",
            out="//tmp/t_output",
            command="cat",
            spec={
                "enable_write_buffer_size_estimation": True,
                "mapper": {"format": "dsv"},
                "resource_limits": {"user_slots": 10},
                "max_speculative_job_count_per_task": 0,
                "enable_job_splitting": False,
                "job_count": 10,
                "auto_merge": {
                    "mode": "disabled"
                }
            },
        )

        op.track()

        statistics = get(op.get_path() + "/controller_orchid/progress/job_statistics_v2")

        memory_with_estimated_buffers = extract_statistic_v2(
            statistics,
            key="job_proxy.estimated_memory",
            summary_type="sum")
        print_debug("Estimated memory with estimated write buffers {}".format(
            memory_with_estimated_buffers))
        # Each of the 10 jobs replaces a 16 MiB buffer with 32 buffers of 2 MiB each.
        assert memory_with_estimated_buffers - memory_with_fixed_buffers == 10 * (32 * 2 - 16) * 1024**2

        alerts = op.get_alerts()
        assert "write_buffer_memory_overrun" in alerts
        assert len(alerts) == 1

        alert = alerts["write_buffer_memory_overrun"]

        for inner in alert["inner_errors"]:
            estimated = inner["attributes"]["memory_with_estimated_buffers"]
            fixed = inner["attributes"]["memory_with_fixed_buffers"]
            print_debug("Write buffers {} {}".format(estimated, fixed))
            assert estimated - fixed == 32 * 2 * 1024**2 - 16 * 1024**2


##################################################################


class TestJobSizeAdjuster(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 5
    NUM_SCHEDULERS = 1

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "map_operation_options": {
                "data_size_per_job": 1,
                "enable_ordered_map_job_size_adjustment": True,
            },
        },
    }

    @authors("max42")
    def test_map_job_size_adjuster_boost(self):
        create("table", "//tmp/t_input")
        original_data = [{"index": "%05d" % i} for i in range(31)]
        for row in original_data:
            write_table("<append=true>//tmp/t_input", row, verbose=False)

        create("table", "//tmp/t_output")

        # A little hack to serialize job scheduling one-by-one.
        update_nodes_dynamic_config({
            "exec_node": {
                "job_controller": {
                    "allocation": {
                        "enable_multiple_jobs": True,
                    }
                }
            }
        })

        op = map(
            in_="//tmp/t_input",
            out="//tmp/t_output",
            command="echo lines=`wc -l`",
            spec={
                "mapper": {"format": "dsv"},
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
        estimated = get(op.get_path() + "/@progress/tasks/0/estimated_input_data_weight_histogram")
        histogram = get(op.get_path() + "/@progress/tasks/0/input_data_weight_histogram")
        assert estimated == histogram
        # NB(coteeq): THistogram is a little weird here and will pessimize max.
        # assert histogram["max"] / histogram["min"] == 16
        assert histogram["max"] / histogram["min"] >= 16
        assert histogram["count"][0] == 1
        assert sum(histogram["count"]) == 5

    @authors("max42")
    def test_map_job_size_adjuster_max_limit(self):
        create("table", "//tmp/t_input")
        original_data = [{"index": "%05d" % i} for i in range(31)]
        for row in original_data:
            write_table("<append=true>//tmp/t_input", row, verbose=False)
        chunk_id = get_first_chunk_id("//tmp/t_input")
        chunk_size = get("#{0}/@data_weight".format(chunk_id))
        create("table", "//tmp/t_output")

        map(
            in_="//tmp/t_input",
            out="//tmp/t_output",
            command="echo lines=`wc -l`",
            spec={
                "mapper": {"format": "dsv"},
                "max_data_size_per_job": chunk_size * 4,
                "resource_limits": {"user_slots": 3},
            },
        )

        for row in read_table("//tmp/t_output"):
            assert int(row["lines"]) < 5

    @authors("coteeq")
    def test_ordered_map_adjustment(self):
        create("table", "//tmp/in")
        data = [{"index": "%05d" % i} for i in range(31)]
        for row in data:
            write_table("<append=true>//tmp/in", row, verbose=False)

        create("table", "//tmp/out")
        create("table", "//tmp/line_counts")

        map(
            in_="//tmp/in",
            out=["//tmp/line_counts", "//tmp/out"],
            command="echo lines=$(tee /proc/self/fd/4 | wc -l) cookie=$YT_JOB_COOKIE",
            spec={
                "ordered": True,
                "mapper": {"format": yson.loads(b"<field_separator=\" \">dsv")},
                "resource_limits": {"user_slots": 3},
                "job_testing_options": {
                    "fake_prepare_duration": 10000,
                },
                "force_job_size_adjuster": True,
            },
        )

        assert data == read_table("//tmp/out")

        counts = read_table("//tmp/line_counts")
        print_debug(counts)

        assert any(
            # NB: 5 is chosen kind of arbitrarily. I just wanted to assert that the latter jobs
            # are large enough (5 means enlargement happened at least 3 times).
            int(row["lines"]) > 5 for row in counts
        )

    @authors("ignat", "dann239")
    @pytest.mark.parametrize("tactics", ["wait", "fail"])
    def test_map_unavailable_chunk(self, tactics):
        if tactics == "fail":
            skip_if_component_old(self.Env, (27, 1), "controller-agent")
            update_controller_agent_config("enable_chunk_probation_for_fail_tactics", True)

        create("table", "//tmp/t_input", attributes={"replication_factor": 1})
        original_data = [{"index": "%05d" % i} for i in range(20)]
        write_table("<append=true>//tmp/t_input", original_data[0], verbose=False)
        chunk_id = get_singular_chunk_id("//tmp/t_input")

        chunk_size = get("#{0}/@uncompressed_data_size".format(chunk_id))
        replicas = get("#{0}/@stored_replicas".format(chunk_id))
        assert len(replicas) == 1
        replica_to_ban = str(replicas[0])  # str() is for attribute stripping.

        banned = False
        for node in ls("//sys/cluster_nodes"):
            if node == replica_to_ban:
                set_node_banned(node, True)
                banned = True
        assert banned

        wait(lambda: get("#{0}/@replication_status/default/lost".format(chunk_id)))

        for row in original_data[1:]:
            write_table("<append=true>//tmp/t_input", row, verbose=False)
        chunk_ids = get("//tmp/t_input/@chunk_ids")
        assert len(chunk_ids) == len(original_data)

        create("table", "//tmp/t_output")
        op = map(
            track=False,
            command="sleep $YT_JOB_INDEX; cat",
            in_="//tmp/t_input",
            out="//tmp/t_output",
            spec={
                "data_size_per_job": chunk_size * 2,
                "unavailable_chunk_tactics": tactics,
            },
        )

        wait(lambda: op.get_job_count("completed") > 3)

        unbanned = False
        for node in ls("//sys/cluster_nodes"):
            if node == replica_to_ban:
                set_node_banned(node, False)
                unbanned = True
        assert unbanned

        op.track()
        assert op.get_state() == "completed"

    @authors("coteeq")
    @pytest.mark.timeout(180)
    @pytest.mark.skipif(is_asan_build(), reason="Test is too slow to fit into timeout")
    def test_ordered_interrupted_adjusted(self):
        create(
            "table",
            "//tmp/in",
            attributes={"schema": [
                {"name": "index", "type": "int64"},
                {"name": "payload", "type": "string"},
            ]},
        )

        # We need random to make chunk pool schedule jobs from the middle.
        # If we schedule jobs left-to-right, the probability of the misadjusment is much lower.
        payload_size = (800, 1000)
        seed = random.randint(0, 2**16)
        print_debug(f"Seed: {seed}")
        rng = random.Random(seed)

        def rows(*indices):
            return [{"index": i, "payload": rng.randint(payload_size[0], payload_size[1]) * "x"} for i in indices]

        for indices in itertools.batched(range(1000), n=50):
            write_table("<append=%true>//tmp/in", rows(*indices))

        ranges = [
            "{lower_limit={row_index=%s};upper_limit={row_index=%s}}" % (range[0], range[-1] + 1)
            for range in itertools.batched(range(1000), n=100)
        ]

        op = map(
            track=False,
            in_=[
                f"<ranges=[{';'.join(ranges)}]>//tmp/in",
            ],
            out="<create=%true>//tmp/t_output",
            command="cat",
            ordered=True,
            spec={
                "data_weight_per_job": 10_000,
                "mapper": {"format": "json"},
                "resource_limits": {"user_slots": 3},
                "force_allow_job_interruption": True,
                "force_job_size_adjuster": True,
                "job_io": {
                    "testing_options": {"pipe_delay": 100},
                    "buffer_row_count": 1,
                    "pipe_capacity": 1,
                },
            }
        )

        op.wait_for_state("running")

        def get_and_print_progress():
            try:
                progress = get(
                    op.get_path() + "/@brief_progress/jobs",
                    verbose=False
                )
            except YtError as e:
                if e.contains_code(500):
                    return None
                else:
                    raise

            print_debug("Progress: ", (", ".join(f"{category}={count}" for category, count in progress.items())))
            return progress

        while op.get_state() == "running":
            progress = get_and_print_progress()
            if not progress:
                continue

            # No point in interrupting final jobs. They are not going to be adjusted anyway.
            if progress["pending"] <= 5:
                break

            progress = op.build_progress()
            jobs = op.get_running_jobs(verbose=False)
            if len(jobs) >= 1:
                job_id = next(iter(jobs))
                try:
                    time.sleep(1.5)  # Wait a bit until job starts reading.
                    op.interrupt_job(job_id, raise_on_failed_interruption=False)
                    print_debug(f"Successfully interrupted {job_id}")
                except YtError:
                    print_debug(f"Failed to interrupt {job_id}")
                    pass

        op.track()

        # Otherwise payload shows up in diff
        def strip_payload(rows):
            return [
                {"index": row["index"]}
                for row in rows
            ]

        assert strip_payload(read_table("//tmp/t_output", verbose=False)) == strip_payload(rows(*range(1000)))


##################################################################


class TestSlowStartManager(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 5
    NUM_SCHEDULERS = 1

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "map_operation_options": {
                "data_size_per_job": 1,
            },
        },
    }

    def _wait_for_slow_start(self, op, **expected):
        path = f"{op.get_path()}/controller_orchid/progress/tasks/0/slow_start"
        wait(lambda: get(path, default={}) == expected)

    @authors("dann239")
    @pytest.mark.parametrize("sample_ratio", [None, 0.5, 1.0])
    def test_slow_start(self, sample_ratio):
        skip_if_component_old(self.Env, (27, 1), "controller-agent")

        create("table", "//tmp/t_input")
        rows = [{"index": i} for i in range(5)]
        for row in rows:
            write_table("<append=%true>//tmp/t_input", row)

        starting_job_count = 2
        slow_start_spec = {
            "enable": sample_ratio is not None,
            "starting_job_count": starting_job_count,
            "growth_factor": 20,
        }
        if sample_ratio is not None:
            slow_start_spec["sample_ratio"] = sample_ratio

        op = map(
            in_="//tmp/t_input",
            out="<create=%true>//tmp/t_output",
            command=with_breakpoint("BREAKPOINT; echo lines=$(wc -l)"),
            spec={
                "mapper": {"format": "dsv"},
                "job_testing_options": {"fake_prepare_duration": 10000},
                "slow_start": slow_start_spec,
            },
            track=False,
        )

        job_ids = wait_breakpoint(
            op,
            job_count=starting_job_count if sample_ratio is not None else len(rows),
        )
        if sample_ratio is not None:
            with pytest.raises(job_events.TimeoutError):
                wait_breakpoint(op, job_count=starting_job_count + 1, timeout=timedelta(seconds=2))

            release_breakpoint(job_id=job_ids[0])
            wait(lambda: op.get_job_count("completed") == 1)
            if sample_ratio == 1.0:
                self._wait_for_slow_start(
                    op,
                    registered_job_count=1,
                    completed_job_count=1,
                    job_count_limit=2,
                    sample_job_count=math.ceil(starting_job_count * sample_ratio),
                    remaining_available_job_count=0,
                )
                with pytest.raises(job_events.TimeoutError):
                    wait_breakpoint(op, job_count=starting_job_count, timeout=timedelta(seconds=2))
            else:
                wait_breakpoint(op, job_count=starting_job_count)

        release_breakpoint()
        op.track()

        counts = [int(row["lines"]) for row in read_table("//tmp/t_output")]
        assert sum(counts) == len(rows)
        if sample_ratio is not None:
            assert len(counts) < len(rows)
            self._wait_for_slow_start(
                op,
                registered_job_count=0,
                completed_job_count=len(counts),
                job_count_limit=40,
                sample_job_count=math.ceil(40 * sample_ratio),
                remaining_available_job_count=40 - len(counts),
            )
        else:
            assert counts == [1] * len(rows)
            assert "slow_start" not in get(f"{op.get_path()}/@progress/tasks/0")

    @authors("dann239")
    @pytest.mark.parametrize("termination", ["failure", "abort", "abandonment"])
    def test_slow_start_job_termination(self, termination):
        skip_if_component_old(self.Env, (27, 1), "controller-agent")

        create("table", "//tmp/t_input")
        rows = [{"index": i} for i in range(6)]
        for row in rows:
            write_table("<append=%true>//tmp/t_input", row)

        spec = {
            "job_count": len(rows),
            "slow_start": {
                "enable": True,
                "starting_job_count": 2,
                "sample_ratio": 0.5,
                "growth_factor": 20,
            },
        }
        command = "BREAKPOINT; cat"
        if termination == "failure":
            command = f"BREAKPOINT; {events_on_fs().execute_once('exit 1')}cat"
            spec["max_failed_job_count"] = 2

        op = map(
            in_="//tmp/t_input",
            out="<create=%true>//tmp/t_output",
            command=with_breakpoint(command),
            spec=spec,
            track=False,
        )

        job_ids = wait_breakpoint(op, job_count=2)
        if termination == "failure":
            release_breakpoint(job_id=job_ids[0])
            wait(lambda: op.get_job_count("failed") == 1)
        elif termination == "abort":
            abort_job(job_ids[0])
            wait(lambda: op.get_job_count("aborted") == 1)
        else:
            abandon_job(job_ids[0])
            wait(lambda: op.get_job_count("completed") == 1)

        if termination != "failure":
            # Remove the breakpoint marker left by the terminated job.
            release_breakpoint(job_id=job_ids[0])

        new_job_ids = wait_breakpoint(op, job_count=2)
        assert any(job_id not in job_ids for job_id in new_job_ids)
        with pytest.raises(job_events.TimeoutError):
            wait_breakpoint(op, job_count=3, timeout=timedelta(seconds=2))

        release_breakpoint(job_id=job_ids[1])
        wait_breakpoint(op, job_count=3)

        release_breakpoint()
        op.track()

        if termination == "abandonment":
            assert len(read_table("//tmp/t_output")) == len(rows) - 1
        else:
            assert_items_equal(read_table("//tmp/t_output"), rows)

        completed_job_count = len(rows) - 1 if termination == "abandonment" else len(rows)
        self._wait_for_slow_start(
            op,
            registered_job_count=0,
            completed_job_count=completed_job_count,
            job_count_limit=40,
            sample_job_count=20,
            remaining_available_job_count=40 - completed_job_count,
        )

    @authors("dann239")
    def test_slow_start_collective(self):
        skip_if_component_old(self.Env, (27, 1), "controller-agent")

        create("table", "//tmp/t_input")
        rows = [{"index": i} for i in range(2)]
        for row in rows:
            write_table("<append=%true>//tmp/t_input", row)

        op = map(
            in_="//tmp/t_input",
            out="<create=%true>//tmp/t_output",
            command=with_breakpoint(
                'BREAKPOINT; if [ "$YT_COLLECTIVE_MEMBER_RANK" = 0 ]; then cat; fi',
            ),
            spec={
                "job_count": len(rows),
                "mapper": {"collective_options": {"size": 3}},
                "slow_start": {
                    "enable": True,
                    "starting_job_count": 1,
                    "sample_ratio": 0.5,
                    "growth_factor": 20,
                },
            },
            track=False,
        )

        job_ids = wait_breakpoint(op, job_count=3)
        with pytest.raises(job_events.TimeoutError):
            wait_breakpoint(op, job_count=4, timeout=timedelta(seconds=2))

        for job_id in job_ids:
            release_breakpoint(job_id=job_id)
        new_job_ids = wait_breakpoint(op, job_count=3)
        assert all(job_id not in job_ids for job_id in new_job_ids)
        self._wait_for_slow_start(
            op,
            registered_job_count=3,
            completed_job_count=3,
            job_count_limit=20,
            sample_job_count=10,
            remaining_available_job_count=14,
        )

        release_breakpoint()
        op.track()
        assert_items_equal(read_table("//tmp/t_output"), rows)
        self._wait_for_slow_start(
            op,
            registered_job_count=0,
            completed_job_count=6,
            job_count_limit=20,
            sample_job_count=10,
            remaining_available_job_count=14,
        )

    @authors("dann239")
    def test_slow_start_simple_sort(self):
        create("table", "//tmp/in")
        write_table("//tmp/in", [{"key": 1}])
        op = sort(
            in_="//tmp/in",
            out="<create=%true>//tmp/out",
            sort_by="key",
            spec={"partition_count": 1, "slow_start": {"enable": True}},
        )
        assert get(f"{op.get_path()}/@progress/tasks/0/slow_start/completed_job_count") == 1


##################################################################


class TestInputOutputFormats(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "watchers_update_period": 100,
            "operations_update_period": 10,
            "running_allocations_update_period": 10,
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "operations_update_period": 10,
            "map_operation_options": {
                "job_splitter": {
                    "min_job_time": 5000,
                    "min_total_data_weight": 1024,
                    "update_period": 100,
                    "candidate_percentile": 0.8,
                    "max_jobs_per_split": 3,
                },
            },
        }
    }

    DELTA_NODE_CONFIG = {
        "job_resource_manager": {
            "resource_limits": {
                "user_slots": 5,
                "cpu": 5,
                "memory": 5 * 1024 ** 3,
            }
        },
    }

    @authors("ignat")
    @pytest.mark.ignore_in_opensource_ci
    def test_tskv_input_format(self):
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", {"foo": "bar"})

        mapper = b"""
import sys
input = sys.stdin.readline().strip('\\n').split('\\t')
assert input == ['tskv', 'foo=bar']
print('{hello=world}')

"""
        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper)

        create("table", "//tmp/t_out")
        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="python3 mapper.py",
            file="//tmp/mapper.py",
            spec={"mapper": {"input_format": yson.loads(b"<line_prefix=tskv>dsv")}},
        )

        assert read_table("//tmp/t_out") == [{"hello": "world"}]

    @authors("ignat")
    @pytest.mark.ignore_in_opensource_ci
    def test_tskv_output_format(self):
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", {"foo": "bar"})

        mapper = b"""
import sys
input = sys.stdin.readline().strip('\\n')
assert input == '<"table_index"=0;>#;'
input = sys.stdin.readline().strip('\\n')
assert input == '{"foo"="bar";};'
print("tskv" + "\\t" + "hello=world")
"""
        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper)

        create("table", "//tmp/t_out")
        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="python3 mapper.py",
            file="//tmp/mapper.py",
            spec={
                "mapper": {
                    "enable_input_table_index": True,
                    "input_format": yson.loads(b"<format=text>yson"),
                    "output_format": yson.loads(b"<line_prefix=tskv>dsv"),
                }
            },
        )

        assert read_table("//tmp/t_out") == [{"hello": "world"}]

    @authors("ignat")
    @pytest.mark.ignore_in_opensource_ci
    def test_yamr_output_format(self):
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", {"foo": "bar"})

        mapper = b"""
import sys
input = sys.stdin.readline().strip('\\n')
assert input == '{"foo"="bar";};'
print("key\\tsubkey\\tvalue")

"""
        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper)

        create("table", "//tmp/t_out")
        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="python3 mapper.py",
            file="//tmp/mapper.py",
            spec={
                "mapper": {
                    "input_format": yson.loads(b"<format=text>yson"),
                    "output_format": yson.loads(b"<has_subkey=true>yamr"),
                }
            },
        )

        assert read_table("//tmp/t_out") == [{"key": "key", "subkey": "subkey", "value": "value"}]

    @authors("ignat")
    @pytest.mark.ignore_in_opensource_ci
    def test_yamr_input_format(self):
        create("table", "//tmp/t_in")
        write_table(
            "//tmp/t_in",
            {"value": "value", "subkey": "subkey", "key": "key", "a": "another"},
        )

        mapper = b"""
import sys
input = sys.stdin.readline().strip('\\n').split('\\t')
assert input == ['key', 'subkey', 'value']
print('{hello=world}')

"""
        create("file", "//tmp/mapper.py")
        write_file("//tmp/mapper.py", mapper)

        create("table", "//tmp/t_out")
        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            command="python3 mapper.py",
            file="//tmp/mapper.py",
            spec={"mapper": {"input_format": yson.loads(b"<has_subkey=true>yamr")}},
        )

        assert read_table("//tmp/t_out") == [{"hello": "world"}]

    @authors("ignat")
    def test_type_conversion(self):
        create("table", "//tmp/s")
        write_table("//tmp/s", {"foo": "42"})

        create(
            "table",
            "//tmp/t",
            attributes={
                "schema": make_schema(
                    [
                        {"name": "int64", "type": "int64", "sort_order": "ascending"},
                        {"name": "uint64", "type": "uint64"},
                        {"name": "boolean", "type": "boolean"},
                        {"name": "double", "type": "double"},
                        {"name": "any", "type": "any"},
                    ],
                    strict=False,
                )
            },
        )

        row = '{int64=3u; uint64=42; boolean="false"; double=18; any={}; extra=qwe}'

        with raises_yt_error("Failed jobs limit exceeded"):
            map(
                in_="//tmp/s",
                out="//tmp/t",
                command="echo '{0}'".format(row),
                spec={"max_failed_job_count": 1},
            )

        yson_with_type_conversion = yson.loads(b"<enable_type_conversion=%true>yson")
        map(
            in_="//tmp/s",
            out="//tmp/t",
            command="echo '{0}'".format(row),
            format=yson_with_type_conversion,
            spec={
                "max_failed_job_count": 1,
                "mapper": {"output_format": yson_with_type_conversion},
            },
        )

    @authors("max42")
    def test_invalid_row_indices(self):
        create("table", "//tmp/t_in")
        write_table("<append=%true>//tmp/t_in", [{"a": i} for i in range(10)])
        write_table("<append=%true>//tmp/t_in", [{"a": i} for i in range(10, 20)])

        create("table", "//tmp/t_out")

        # None of this operations should fail.

        map(in_="//tmp/t_in[#18:#2]", out="//tmp/t_out", command="cat")

        map(in_="//tmp/t_in[#8:#2]", out="//tmp/t_out", command="cat")

        map(in_="//tmp/t_in[#18:#12]", out="//tmp/t_out", command="cat")

        map(in_="//tmp/t_in[#8:#8]", out="//tmp/t_out", command="cat")

        map(in_="//tmp/t_in[#10:#10]", out="//tmp/t_out", command="cat")

        map(in_="//tmp/t_in[#12:#12]", out="//tmp/t_out", command="cat")

    @pytest.mark.ignore_in_opensource_ci
    @authors("max42")
    def test_ordered_several_ranges(self):
        # YT-11322
        create(
            "table",
            "//tmp/t_in",
            attributes={"schema": [{"name": "key", "type": "int64", "sort_order": "ascending"}]},
        )
        create("table", "//tmp/t_out")
        write_table("//tmp/t_in", [{"key": 0}, {"key": 1}, {"key": 2}])

        script = b"\n".join(
            [
                b"#!/usr/bin/env python3",
                b"import sys",
                b"import base64",
                b"print('{out=\"' + base64.standard_b64encode(sys.stdin.buffer.read()).decode() + '\"}')",
            ]
        )

        create("file", "//tmp/script.py", attributes={"executable": True})
        write_file("//tmp/script.py", script)

        expected_content = [
            {"key": 0, "table_index": 0, "row_index": 0, "range_index": 0},
            {"key": 1, "table_index": 0, "row_index": 1, "range_index": 1},
            {"key": 2, "table_index": 1, "row_index": 2, "range_index": 0},
        ]

        map(
            in_=[
                "<ranges=[{exact={row_index=0}};{exact={row_index=1}}]>//tmp/t_in",
                "<ranges=[{exact={row_index=2}}]>//tmp/t_in",
            ],
            out="//tmp/t_out",
            ordered=True,
            spec={
                "job_count": 1,
                "mapper": {
                    "file_paths": ["//tmp/script.py"],
                    "format": yson.loads(b"<format=text>yson"),
                },
                "max_failed_job_count": 1,
                "job_io": {
                    "control_attributes": {
                        "enable_range_index": True,
                        "enable_row_index": True,
                        "enable_table_index": True,
                    }
                },
            },
            command="./script.py",
        )

        job_input = read_table("//tmp/t_out")[0]["out"]
        job_input = base64.standard_b64decode(job_input)
        rows = yson.loads(job_input, yson_type="list_fragment")
        actual_content = []
        current_attrs = {}
        for row in rows:
            if type(row) is yson.yson_types.YsonEntity:
                for key, value in row.attributes.items():
                    current_attrs[key] = value
            else:
                new_row = dict(row)
                for key, value in current_attrs.items():
                    new_row[key] = value
                actual_content.append(new_row)

        assert actual_content == expected_content


##################################################################


class TestInputOutputFormatsMulticell(TestInputOutputFormats):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


##################################################################


class TestNestingLevelLimitOperations(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    YSON_DEPTH_LIMIT = 100

    DELTA_DRIVER_CONFIG = {
        "cypress_write_yson_nesting_level_limit": YSON_DEPTH_LIMIT,
    }

    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "watchers_update_period": 100,
            "operations_update_period": 10,
            "running_allocations_update_period": 10,
        },
        "cluster_connection": {
            "cypress_write_yson_nesting_level_limit": YSON_DEPTH_LIMIT,
        },
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "operations_update_period": 10,
        },
        "cluster_connection": {
            "cypress_write_yson_nesting_level_limit": YSON_DEPTH_LIMIT,
        },
    }

    @staticmethod
    def _create_deep_object(depth):
        result = {}
        current = result
        for _ in range(depth):
            current["a"] = {}
            current = current["a"]
        return result

    @authors("levysotsky")
    def test_map_operation(self):
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", [{"a": "b"}])
        create("table", "//tmp/t_out")

        good_obj = self._create_deep_object(self.YSON_DEPTH_LIMIT - 5)
        map(in_="//tmp/t_in", out="//tmp/t_out", command="cat", spec={"annotations": good_obj})

        bad_obj = self._create_deep_object(self.YSON_DEPTH_LIMIT + 1)
        with raises_yt_error("Depth limit exceeded"):
            map(in_="//tmp/t_in", out="//tmp/t_out", command="cat", spec={"annotations": bad_obj})


##################################################################


class TestJobDataLocality(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_SCHEDULERS = 1
    NUM_NODES = 3
    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "watchers_update_period": 100,
            "operations_update_period": 10,
            "running_allocations_update_period": 10,
        }
    }

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "operations_update_period": 10,
        }
    }

    @authors("renadeen")
    def test_disabling_locality(self):
        create_test_tables(row_count=3, replication_factor=1)

        op = map(
            track=False,
            command=with_breakpoint("BREAKPOINT; cat"),
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "job_count": 3,
                "min_locality_input_data_weight": 0
            },
        )
        wait_breakpoint(op)

        now = datetime.now()
        wait(lambda: get(op.get_path() + "/@progress/schedule_job_statistics/failed/task_delayed") > 0)
        elapsed = (datetime.now() - now).total_seconds()
        print_debug("Waited {} seconds".format(elapsed))
        op.abort()

        update_controller_agent_config("operation_options/allow_locality", False)

        op = map(
            track=False,
            command=with_breakpoint("BREAKPOINT; cat"),
            in_="//tmp/t_in",
            out="//tmp/t_out",
            spec={
                "job_count": 3,
                "min_locality_input_data_weight": 0
            },
        )
        wait_breakpoint(op)
        time.sleep(elapsed)
        wait(lambda: exists(op.get_path() + "/@progress/schedule_job_statistics/failed/task_delayed"))
        assert get(op.get_path() + "/@progress/schedule_job_statistics/failed/task_delayed") == 0


class TestEnvironment(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    HOME_PATH_FROM_CONFIG = "//tmp/other/path"

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "operations_update_period": 10,
            "environment": {
                "HOME": HOME_PATH_FROM_CONFIG
            }
        },
    }

    @authors("nadya73")
    def test_map_operation(self):
        create("table", "//tmp/t1")
        create("table", "//tmp/t2")
        write_table("//tmp/t1", {"a": "b"})

        op = map(
            track=False,
            in_="//tmp/t1",
            out="//tmp/t2",
            command=r'cat; echo "{v1=\"$TMPDIR\"};{v2=\"$HOME\"}"',
        )

        op.track()

        res = read_table("//tmp/t2")
        assert len(res) == 3
        assert res[0] == {"a": "b"}
        assert "v1" in res[1]
        assert res[1]["v1"].startswith("/")

        assert "v2" in res[2]
        assert res[2]["v2"] == TestEnvironment.HOME_PATH_FROM_CONFIG


##################################################################
