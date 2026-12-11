from yt_env_setup import YTEnvSetup, parametrize_external, Restarter, NODES_SERVICE
from yt_commands import (
    authors, print_debug, wait, create, remove, get, set, copy, insert_rows, trim_rows, delete_rows,
    alter_table, write_file, read_table, write_table, map, sort, reduce, map_reduce, generate_timestamp,
    sync_create_cells, sync_mount_table, sync_unmount_table, merge, join_reduce,
    sync_freeze_table, sync_unfreeze_table, sync_reshard_table, sync_flush_table, sync_compact_table,
    create_dynamic_table, extract_statistic_v2, MinTimestamp, sorted_dicts, get_singular_chunk_id,
    lookup_rows, raises_yt_error, select_rows, generate_uuid, set_node_banned,
    get_account_disk_space_limit, set_account_disk_space_limit)

from yt_helpers import get_master_locate_counters, get_master_locate_count_delta

from yt_type_helpers import (
    make_schema,
    make_column,
    make_sorted_column,
    optional_type,
    list_type,
)

from yt_dynamic_tables_base import map_in_parallel, DynamicTablesBase

from yt.test_helpers import assert_items_equal
import yt.yson as yson

import pytest

import base64
import random
import time
from functools import partial

##################################################################


class TestMapOnDynamicTables(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 8

    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1
    USE_DYNAMIC_TABLES = True

    def _create_simple_dynamic_table(self, path, sort_order="ascending", **attributes):
        if "schema" not in attributes:
            schema = [
                {"name": "key", "type": "int64", "sort_order": sort_order},
                {"name": "value", "type": "string"},
            ]
            if "max_inline_hunk_size" in attributes:
                schema[1]["max_inline_hunk_size"] = attributes.pop("max_inline_hunk_size")
            attributes.update({"schema": schema})
        create_dynamic_table(path, **attributes)

    @authors("atalmenev")
    @pytest.mark.parametrize("op_type", ["map", "reduce", "map_reduce"])
    def test_hunk_chunk_replica_prefetch_locates(self, op_type):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t_in", max_inline_hunk_size=1)
        sync_mount_table("//tmp/t_in")
        rows = [{"key": i, "value": "x" * 100} for i in range(20)]
        insert_rows("//tmp/t_in", rows)
        sync_unmount_table("//tmp/t_in")

        create("table", "//tmp/t_out")
        run_op = {
            "map": partial(map, command="cat"),
            "reduce": partial(reduce, command="cat", reduce_by="key"),
            "map_reduce": partial(
                map_reduce,
                mapper_command="cat",
                reducer_command="cat",
                sort_by="key",
                reduce_by="key"),
        }[op_type]

        locate_counters = get_master_locate_counters()
        run_op(in_="//tmp/t_in", out="//tmp/t_out")

        assert_items_equal(read_table("//tmp/t_out"), rows)
        assert get_master_locate_count_delta(locate_counters) == 0

    @authors("atalmenev")
    @pytest.mark.parametrize("path", [
        "//tmp/t_in",
        "//tmp/t_in{key,value}",
        "//tmp/t_in{value}",
        "//tmp/t_in{key}",
        "<rename_columns={value=payload}>//tmp/t_in{payload}",
        "<rename_columns={value=payload}>//tmp/t_in{key}",
    ])
    def test_hunk_chunk_replica_prefetch_column_selectors(self, path):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t_in", max_inline_hunk_size=1)
        sync_mount_table("//tmp/t_in")
        rows = [{"key": i, "value": "x" * 100} for i in range(20)]
        insert_rows("//tmp/t_in", rows)
        sync_unmount_table("//tmp/t_in")

        create("table", "//tmp/t_out")
        locate_counters = get_master_locate_counters()
        map(in_=path, out="//tmp/t_out", command="cat")

        if "{key}" in path:
            expected_rows = [{"key": row["key"]} for row in rows]
        elif "{payload}" in path:
            expected_rows = [{"payload": row["value"]} for row in rows]
        elif "{value}" in path:
            expected_rows = [{"value": row["value"]} for row in rows]
        else:
            expected_rows = rows
        assert_items_equal(read_table("//tmp/t_out"), expected_rows)
        assert get_master_locate_count_delta(locate_counters) == 0

    @authors("atalmenev")
    @pytest.mark.parametrize("op_type", ["merge", "sort"])
    def test_hunk_chunk_replica_prefetch_specs(self, op_type):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t_in", max_inline_hunk_size=1)
        sync_mount_table("//tmp/t_in")
        rows = [{"key": i, "value": "x" * 100} for i in range(20)]
        insert_rows("//tmp/t_in", rows)
        sync_unmount_table("//tmp/t_in")

        create("table", "//tmp/t_out")
        run_op = {
            "merge": partial(merge, force_transform=True),
            "sort": partial(sort, sort_by=["key"]),
        }[op_type]

        locate_counters = get_master_locate_counters()
        run_op(in_="//tmp/t_in", out="//tmp/t_out")

        assert_items_equal(read_table("//tmp/t_out"), rows)
        assert get_master_locate_count_delta(locate_counters) == 0

    @staticmethod
    def _make_map_input_row_batches():
        return [
            [{"key": i, "value": str(i)} for i in range(10)],
            [{"key": i, "value": str(i + 1)} for i in range(3)],
            [{"key": i, "value": str(i + 2)} for i in range(2, 6)],
            [{"key": i, "value": str(i + 3)} for i in range(7, 8)],
        ]

    @authors("savrus", "apollo1321")
    @parametrize_external
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.parametrize("sort_order", [None, "ascending"])
    @pytest.mark.parametrize("ordered", [False, True])
    def test_map_on_dynamic_table(self, external, ordered, sort_order, optimize_for):
        sync_create_cells(1)
        self._create_simple_dynamic_table(
            "//tmp/t",
            sort_order=sort_order,
            optimize_for=optimize_for,
            external=external,
        )
        set("//tmp/t/@min_compaction_store_count", 5)
        create("table", "//tmp/t_out")

        rows, rows1, rows2, rows3 = self._make_map_input_row_batches()
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows)
        sync_unmount_table("//tmp/t")

        map(in_="//tmp/t", out="//tmp/t_out", ordered=ordered, command="cat")

        assert_items_equal(read_table("//tmp/t_out"), rows)

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows1)
        sync_unmount_table("//tmp/t")

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows2)
        sync_unmount_table("//tmp/t")

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows3)
        sync_unmount_table("//tmp/t")

        assert len(get("//tmp/t/@chunk_ids")) == 4

        def update(new):
            def update_row(row):
                if sort_order == "ascending":
                    for r in rows:
                        if r["key"] == row["key"]:
                            r["value"] = row["value"]
                            return
                rows.append(row)

            for row in new:
                update_row(row)

        update(rows1)
        update(rows2)
        update(rows3)

        map(in_="//tmp/t", out="//tmp/t_out", ordered=ordered, command="cat")

        assert_items_equal(read_table("//tmp/t_out"), rows)

    def _create_multi_chunk_map_input(self, external, sort_order, optimize_for):
        sync_create_cells(1)
        self._create_simple_dynamic_table(
            "//tmp/t",
            sort_order=sort_order,
            optimize_for=optimize_for,
            external=external,
        )
        set("//tmp/t/@min_compaction_store_count", 5)

        row_batches = self._make_map_input_row_batches()
        expected_rows = [row for row_batch in row_batches for row in row_batch]
        if sort_order == "ascending":
            latest_rows_by_key = {row["key"]: row for row in expected_rows}
            expected_rows = list(latest_rows_by_key.values())

        sync_mount_table("//tmp/t")
        for row_batch in row_batches:
            insert_rows("//tmp/t", row_batch)
            sync_flush_table("//tmp/t")
        sync_unmount_table("//tmp/t")

        assert len(get("//tmp/t/@chunk_ids")) == 4
        return expected_rows

    @authors("savrus", "apollo1321")
    @parametrize_external
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.parametrize("sort_order", [None, "ascending"])
    def test_map_on_dynamic_table_with_job_counts(self, external, sort_order, optimize_for):
        expected_rows = self._create_multi_chunk_map_input(
            external=external,
            sort_order=sort_order,
            optimize_for=optimize_for,
        )

        operations = []
        for job_count in [1, 5]:
            output = f"//tmp/t_out_{job_count}"
            create("table", output)
            op = map(
                in_="//tmp/t",
                out=output,
                ordered=False,
                command="cat",
                track=False,
                spec={
                    "job_count": job_count,
                }
            )
            operations.append((op, output))

        for op, output in operations:
            op.track()
            assert_items_equal(read_table(output), expected_rows)

    @authors("savrus", "apollo1321")
    @parametrize_external
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.parametrize("sort_order", [None, "ascending"])
    @pytest.mark.parametrize("extra_job_count", [0, 1])
    def test_map_on_dynamic_table_with_many_jobs(self, external, sort_order, optimize_for, extra_job_count):
        expected_rows = self._create_multi_chunk_map_input(
            external=external,
            sort_order=sort_order,
            optimize_for=optimize_for,
        )
        create("table", "//tmp/t_out")
        map(
            in_="//tmp/t",
            out="//tmp/t_out",
            ordered=False,
            command="cat",
            spec={"job_count": len(expected_rows) + extra_job_count},
        )
        assert_items_equal(read_table("//tmp/t_out"), expected_rows)

    @authors("savrus")
    @parametrize_external
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_sorted_dynamic_table_as_user_file(self, external, optimize_for):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t", optimize_for=optimize_for, external=external)
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        rows = [{"key": i, "value": str(i)} for i in range(5)]
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows)
        sync_unmount_table("//tmp/t")

        rows1 = [{"key": i, "value": str(i + 1)} for i in range(3, 8)]
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows1)
        sync_unmount_table("//tmp/t")

        write_table("//tmp/t_in", [{"a": "b"}])

        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            file=["<format=<format=text>yson>//tmp/t"],
            command="cat t",
            spec={"mapper": {"format": yson.loads(b"<format=text>yson")}},
        )

        def update(new):
            def update_row(row):
                for r in rows:
                    if r["key"] == row["key"]:
                        r["value"] = row["value"]
                        return
                rows.append(row)

            for row in new:
                update_row(row)

        update(rows1)
        rows = sorted(rows, key=lambda r: r["key"])
        assert read_table("//tmp/t_out") == rows

    @authors("savrus")
    @parametrize_external
    def test_ordered_dynamic_table_as_user_file(self, external):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t", sort_order=None, external=external)
        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        rows = [{"key": i, "value": str(i)} for i in range(5)]
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows)
        sync_unmount_table("//tmp/t")

        rows1 = [{"key": i, "value": str(i + 1)} for i in range(3, 8)]
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows1)
        sync_unmount_table("//tmp/t")

        write_table("//tmp/t_in", [{"a": "b"}])

        map(
            in_="//tmp/t_in",
            out="//tmp/t_out",
            file=["<format=<format=text>yson>//tmp/t"],
            command="cat t",
            spec={"mapper": {"format": yson.loads(b"<format=text>yson")}},
        )

        assert read_table("//tmp/t_out") == rows + rows1

    @authors("gritukan")
    def test_do_not_fetch_dynamic_stores_for_user_file(self):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t", dynamic_store_auto_flush_period=yson.YsonEntity())
        set("//tmp/t/@enable_dynamic_store_read", True)
        sync_mount_table("//tmp/t")
        flushed_rows = [{"key": i, "value": "foo"} for i in range(1, 10, 2)]
        insert_rows("//tmp/t", flushed_rows)
        sync_flush_table("//tmp/t")
        unflushed_rows = [{"key": i, "value": "foo"} for i in range(0, 10, 2)]
        insert_rows("//tmp/t", unflushed_rows)

        create("table", "//tmp/t_in")
        create("table", "//tmp/t_out")

        write_table("//tmp/t_in", [{"a": "b"}])

        with raises_yt_error("Dynamic store read is not supported for user files but it is enabled for user file"):
            map(
                in_="//tmp/t_in",
                out="//tmp/t_out",
                file=["<format=<format=text>yson>//tmp/t"],
                command="cat t",
                spec={"mapper": {"format": yson.loads(b"<format=text>yson")}},
            )

    @authors("savrus")
    @parametrize_external
    def test_dynamic_table_timestamp(self, external):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t", external=external, enable_dynamic_store_read=False)
        create("table", "//tmp/t_out")

        rows = [{"key": i, "value": str(i)} for i in range(2)]
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows)

        time.sleep(1)
        ts = generate_timestamp()

        sync_flush_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": i, "value": str(i + 1)} for i in range(2)])
        sync_flush_table("//tmp/t")
        sync_compact_table("//tmp/t")

        map(in_="<timestamp=%s>//tmp/t" % ts, out="//tmp/t_out", command="cat")

        assert_items_equal(read_table("//tmp/t_out"), rows)

        with raises_yt_error("Requested timestamp is out of range for table"):
            map(
                in_="<timestamp=%s>//tmp/t" % MinTimestamp,
                out="//tmp/t_out",
                command="cat",
            )

        insert_rows("//tmp/t", rows)

        with raises_yt_error("Requested timestamp is out of range for table"):
            map(
                in_="<timestamp=%s>//tmp/t" % generate_timestamp(),
                out="//tmp/t_out",
                command="cat",
            )

    @authors("ifsmirnov")
    def test_retention_timestamp_map(self):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t")

        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": 1, "value": "a"}])
        ts2 = generate_timestamp()
        insert_rows("//tmp/t", [{"key": 2, "value": "b"}])
        ts3 = generate_timestamp()
        insert_rows("//tmp/t", [{"key": 3, "value": "c"}])

        create("table", "//tmp/t_out")
        map(
            in_="<timestamp={};retention_timestamp={}>//tmp/t".format(ts3, ts2),
            out="//tmp/t_out",
            command="cat")
        assert read_table("//tmp/t_out") == [{"key": 2, "value": "b"}]

    @authors("savrus")
    @parametrize_external
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_dynamic_table_input_data_statistics(self, external, optimize_for):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t", optimize_for=optimize_for, external=external)
        create("table", "//tmp/t_out")

        rows = [{"key": i, "value": str(i)} for i in range(2)]
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows)
        sync_unmount_table("//tmp/t")

        op = map(in_="//tmp/t", out="//tmp/t_out", command="cat")

        statistics = get(op.get_path() + "/@progress/job_statistics_v2")
        assert extract_statistic_v2(statistics, "data.input.chunk_count") == 1
        assert extract_statistic_v2(statistics, "data.input.row_count") == 2
        assert extract_statistic_v2(statistics, "data.input.uncompressed_data_size") > 0
        assert extract_statistic_v2(statistics, "data.input.compressed_data_size") > 0
        assert extract_statistic_v2(statistics, "data.input.data_weight") > 0

    @authors("savrus")
    @parametrize_external
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_dynamic_table_column_filter(self, optimize_for, external):
        sync_create_cells(1)
        create(
            "table",
            "//tmp/t",
            attributes={
                "external": external,
                "optimize_for": optimize_for,
                "schema": make_schema(
                    [
                        {"name": "k", "type": "int64", "sort_order": "ascending"},
                        {"name": "u", "type": "int64"},
                        {"name": "v", "type": "int64"},
                    ],
                    unique_keys=True,
                ),
            },
        )
        create("table", "//tmp/t_out")

        row = {"k": 0, "u": 1, "v": 2}
        write_table("//tmp/t", [row])
        alter_table("//tmp/t", dynamic=True)

        def get_data_size(statistics):
            return {
                "uncompressed_data_size": extract_statistic_v2(statistics, "data.input.uncompressed_data_size"),
                "compressed_data_size": extract_statistic_v2(statistics, "data.input.compressed_data_size"),
            }

        op = map(in_="//tmp/t", out="//tmp/t_out", command="cat")
        stat1 = get_data_size(get(op.get_path() + "/@progress/job_statistics_v2"))
        assert read_table("//tmp/t_out") == [row]

        # FIXME(savrus) investigate test flapping
        print_debug(get("//tmp/t/@compression_statistics"))

        for columns in (["k"], ["u"], ["v"], ["k", "u"], ["k", "v"], ["u", "v"]):
            op = map(
                in_="<columns=[{0}]>//tmp/t".format(";".join(columns)),
                out="//tmp/t_out",
                command="cat",
            )
            stat2 = get_data_size(get(op.get_path() + "/@progress/job_statistics_v2"))
            assert read_table("//tmp/t_out") == [{c: row[c] for c in columns}]

            if columns == ["u", "v"] or optimize_for == "lookup":
                assert stat1["uncompressed_data_size"] == stat2["uncompressed_data_size"]
                assert stat1["compressed_data_size"] == stat2["compressed_data_size"]
            else:
                assert stat1["uncompressed_data_size"] > stat2["uncompressed_data_size"]
                assert stat1["compressed_data_size"] > stat2["compressed_data_size"]

    @authors("ifsmirnov", "sabdenovch")
    def test_bizarre_column_filters(self):
        sync_create_cells(1)
        value_type = list_type("int64")
        schema = [
            make_sorted_column("tablet_hash", optional_type("int64"), expression="1"),
            make_sorted_column("k_1", "string"),
            make_sorted_column("k_2", "string"),
            make_column("v_3", "string"),
            make_column("v_4", "string"),
            make_column("v_5", value_type, aggregate="nested_key(N)"),
            make_column("v_6", value_type, aggregate="nested_key(N)"),
            make_column("v_7", value_type, aggregate="nested_value(N, sum)"),
            make_column("v_8", value_type, aggregate="nested_value(N, sum)"),
            make_column("v_9", value_type, aggregate="nested_value(N, sum)"),
            make_column("v_10", "string"),
            make_column("v_11", "string"),
            make_column("v_12", "string"),
        ]
        create("table", "//tmp/t", attributes={
            "dynamic": True,
            "schema": schema,
            "enable_dynamic_store_read": True,
            "mount_config": {
                "row_merger_type": "new"
            },
        })
        sync_mount_table("//tmp/t")

        def make_value(i, column, store_name):
            if "aggregate" not in column:
                return f"{column["name"]}_{i}_{store_name}"
            else:
                return [int(column["name"][-1]) * 1000 + i]

        chunk_rows = [{col["name"] : make_value(i, col, "chunk") for col in schema if "expression" not in col} for i in range(100)]
        insert_rows("//tmp/t", chunk_rows)
        sync_flush_table("//tmp/t")
        dynstore_rows = [{col["name"] : make_value(i, col, "dynstore") for col in schema if "expression" not in col} for i in range(0, 200, 2)]
        insert_rows("//tmp/t", dynstore_rows, aggregate=True)
        rows = select_rows("* from [//tmp/t] limit 1000000")

        def _check(arguments):
            out_table = f"//tmp/o_{arguments[0]}"
            columns = arguments[1:]
            expected = [{column: row[column] for column in columns if column in row} for row in rows]
            ypath = "//tmp/t{" + ",".join(columns) + "}"
            actual = read_table(ypath)
            assert expected == actual

            create("table", out_table)
            merge(in_=ypath, out=out_table, mode="ordered")
            assert expected == read_table(out_table)
            remove(out_table)

        map_in_parallel(_check, (
            (1, "k_1",),
            (2, "v_3",),
            (3, "k_1", "k_1"),
            (4, "v_3", "k_1"),
            (5, "v_4", "v_4", "k_1"),
            (6, "v_5", "k_1", "v_5", "k_1"),
            (7, "oops",),
            (8, "oops", "yup"),
            (9, "oops", "v_6", "yup"),
            (10, "oops", "v_7", "k_1"),
            (11, "k_1", "k_2", "v_8", "v_4", "v_9", "v_7", "v_5"),
        ))

    @authors("savrus")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_rename_columns_dynamic_table_simple(self, optimize_for):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t", optimize_for=optimize_for)
        create("table", "//tmp/t_out")

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1, "value": str(2)}])
        sync_unmount_table("//tmp/t")

        map(
            in_="<rename_columns={key=first;value=second}>//tmp/t",
            out="//tmp/t_out",
            command="cat",
        )

        assert read_table("//tmp/t_out") == [{"first": 1, "second": str(2)}]

    def _print_chunk_list_recursive(self, chunk_list):
        result = []

        def recursive(chunk_list, level):
            t = get("#{0}/@type".format(chunk_list))
            result.append([level, chunk_list, t, None, None])
            if t == "chunk":
                r = get("#{0}/@row_count".format(chunk_list))
                u = get("#{0}/@uncompressed_data_size".format(chunk_list))
                result[-1][3] = {"row_count": r, "data_size": u}
            if t == "chunk_list":
                s = get("#{0}/@statistics".format(chunk_list))
                # cs = get("#{0}/@cumulative_statistics".format(chunk_list))
                cs = None
                result[-1][3] = s
                result[-1][4] = cs
                for c in get("#{0}/@child_ids".format(chunk_list)):
                    recursive(c, level + 1)

        recursive(chunk_list, 0)
        for r in result:
            print(("%s%s %s %s %s" % ("   " * r[0], r[1], r[2], r[3], r[4])))

    @authors("ifsmirnov")
    def test_output_timestamp(self):
        sync_create_cells(1)
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", [{"key": 1, "value": "foo"}])
        create("table", "//tmp/t_out", attributes={
            "schema": make_schema(
                [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
                unique_keys=True,
            )})
        for bad_ts in [0, 0x3fffffffffffff01]:
            with raises_yt_error():
                merge(
                    in_="//tmp/t_in",
                    out=f"<output_timestamp={bad_ts}>//tmp/t_out",
                    mode="ordered")
        merge(
            in_="//tmp/t_in",
            out="<output_timestamp=123>//tmp/t_out",
            mode="ordered")
        chunk_id = get_singular_chunk_id("//tmp/t_out")
        assert get(f"#{chunk_id}/@min_timestamp") == 123
        alter_table("//tmp/t_out", dynamic=True)
        sync_mount_table("//tmp/t_out")
        lookup_result = lookup_rows("//tmp/t_out", [{"key": 1}], versioned=True)
        assert lookup_result[0].attributes["write_timestamps"][0] == 123

    @authors("ifsmirnov")
    def test_output_timestamp_no_teleport(self):
        create("table", "//tmp/t_in")
        write_table("//tmp/t_in", [{"key": 1, "value": "foo"}])
        create("table", "//tmp/t_out")
        merge(
            in_="//tmp/t_in",
            out="<output_timestamp=123>//tmp/t_out")
        chunk_id = get_singular_chunk_id("//tmp/t_out")
        assert get(f"#{chunk_id}/@min_timestamp") == 123

    @authors("dave11ar")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("enable_dynamic_store_read", [False, True])
    def test_versioned_map_reduce_read(self, enable_dynamic_store_read):
        input = "//tmp/t_input"
        schema = [
            {"name": "k", "type": "int64", "sort_order": "ascending"},
            {"name": "v1", "type": "string"},
            {"name": "v2", "type": "string"},
            {"name": "v3", "type": "string"},
            {"name": "v4", "type": "int64", "aggregate": "sum"},
            {"name": "v5", "type": "string"},
        ]

        def flush_optionally():
            if not enable_dynamic_store_read:
                sync_flush_table(input)

        sync_create_cells(1)

        create_dynamic_table(input, schema=schema, enable_dynamic_store_read=enable_dynamic_store_read)
        sync_mount_table(input)
        insert_rows(
            path=input,
            data=[{"k": 1, "v1": "a", "v2": "a", "v3": "a", "v4": 1, "v5": "a"}],
        )
        insert_rows(
            path=input,
            data=[{"k": 1, "v1": "b", "v3": "b"}],
            update=True,
        )
        insert_rows(
            path=input,
            data=[{"k": 1, "v2": "c", "v5": "c"}],
            update=True,
        )
        flush_optionally()

        def get_rows_from_output(operation, **kwargs):
            output = f"//tmp/t_output{generate_uuid()}"
            create("table", output)

            operation(
                in_=f"<versioned_read_options={{read_mode=latest_timestamp}}>{input}",
                out=output,
                **kwargs,
            )

            return read_table(output)

        def check_all_operations(checker, only_input_query=False):
            checker(map, command="cat")
            checker(merge, mode="ordered")
            checker(merge, mode="unordered")
            if not only_input_query:
                checker(reduce, reduce_by="k", command="cat")
                checker(map_reduce, reduce_by="k", mapper_command="cat", reducer_command="cat")
                checker(sort, sort_by="k")

        def check_simple(operation, **kwargs):
            for row in get_rows_from_output(operation, **kwargs):
                assert row == select_rows(
                    f"* from [{input}] where k = {row['k']}",
                    versioned_read_options={"read_mode": "latest_timestamp"}
                )[0]

        check_all_operations(check_simple)

        insert_rows(
            path=input,
            data=[{"k": 2, "v1": "a", "v2": "a", "v3": "a", "v4": 1, "v5": "a"}],
        )
        flush_optionally()

        def get_column_type(column):
            ts_pref = "$timestamp:"
            column_to_type = {
                "k": "int64",
                "v1": "string",
                "v2": "string",
                "v3": "string",
                "v4": "int64",
                "v5": "string",
            }

            if column.startswith(ts_pref):
                assert column[len(ts_pref):] in column_to_type
                return "uint64"

            return column_to_type[column]

        def check_spec(input_query_before_from, input_query_after_from, input_schema_columns):
            def checker(operation, **kwargs):
                input_query = f"{input_query_before_from} {input_query_after_from}"
                input_schema = (
                    [{"name": name, "type": get_column_type(name)} for name in input_schema_columns]
                    if input_schema_columns is not None
                    else None
                )
                expected = select_rows(
                    f"{input_query_before_from} from [{input}] {input_query_after_from}",
                    versioned_read_options={"read_mode": "latest_timestamp"},
                )

                assert_items_equal(
                    get_rows_from_output(
                        operation,
                        spec={
                            "input_query": input_query,
                            "input_schema": input_schema,
                        },
                        **kwargs
                    ),
                    expected,
                )

            check_all_operations(checker, only_input_query=True)

        check_spec("*", "", None)
        check_spec("k, v1, [$timestamp:v1]", "", ["k", "v1", "$timestamp:v1"])
        check_spec("k, [$timestamp:v5], [$timestamp:v2], v3", "where k = 2", ["k", "$timestamp:v2", "v3", "$timestamp:v5", "v4"])
        check_spec(
            "k, [$timestamp:v5] as t5, [$timestamp:v5] as t5_2, [$timestamp:v1], [$timestamp:v3], v5",
            "where k = 1",
            ["k", "v5", "$timestamp:v5", "$timestamp:v1", "$timestamp:v3"]
        )

        def error_checker(operation, **kwargs):
            with raises_yt_error('Undefined reference "$timestamp:v1"'):
                get_rows_from_output(
                    operation,
                    spec={
                        "input_query": "k, [$timestamp:v1]",
                        "input_schema": [
                            {"name": "k", "type": "int64"},
                            {"name": "v1", "type": "string"},
                        ],
                    },
                    **kwargs,
                )

        check_all_operations(error_checker, only_input_query=True)

    @authors("dave11ar")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("enable_dynamic_store_read", [False, True])
    def test_versioned_map_reduce_write(self, enable_dynamic_store_read):
        versioned_read_options = {"read_mode": "latest_timestamp"}
        operation_read_options = "<versioned_read_options={read_mode=latest_timestamp}>"
        operation_write_options = "<versioned_write_options={write_mode=latest_timestamp}>"

        input = "//tmp/t_input"
        default_schema = [
            {"name": "k", "type": "int64", "sort_order": "ascending"},
            {"name": "v1", "type": "int64"},
            {"name": "v2", "type": "int64"},
            {"name": "v3", "type": "int64"},
        ]

        sync_create_cells(1)

        create_dynamic_table(input, schema=default_schema, enable_dynamic_store_read=enable_dynamic_store_read)
        sync_mount_table(input)

        def check_all_operations(checker, only_input_query=False):
            checker(map, command="cat", ordered=True)
            checker(merge, mode="ordered")
            if not only_input_query:
                checker(reduce, reduce_by="k", command="cat")
                checker(map_reduce, reduce_by="k", mapper_command="cat", reducer_command="cat")

                with raises_yt_error('Versioned write mode "latest_timestamp" is not supported for sort operation'):
                    checker(sort, sort_by="k")

        eq_timestamp_rows_count = 10
        rows = [{"k": i, "v1": i * 2, "v2": i * 3, "v3": i * 4} for i in range(eq_timestamp_rows_count)]
        insert_rows(input, rows)

        insert_rows(input, [{"k": eq_timestamp_rows_count, "v1": 1, "v2": 2, "v3": 3}])
        insert_rows(input, [{"k": eq_timestamp_rows_count, "v2": 4}], update=True)
        insert_rows(input, [{"k": eq_timestamp_rows_count, "v3": 5}], update=True)
        sync_flush_table(input)

        def create_output_table(schema):
            output = f"//tmp/t_output{generate_uuid()}"
            create_dynamic_table(output, schema=schema)
            sync_mount_table(output)
            return output

        def get_input_schema(input_schema_columns):
            return (
                [{"name": name, "type": "uint64" if name.startswith("$timestamp:") else "int64"} for name in input_schema_columns]
                if input_schema_columns is not None
                else None
            )

        input_row_eq_timestamp = select_rows(
            f"* from [{input}] where k = {eq_timestamp_rows_count}",
            versioned_read_options=versioned_read_options,
        )[0]

        input_v_ts = {}

        for i in range(1, 4):
            input_v_ts[i] = input_row_eq_timestamp[f"$timestamp:v{i}"]

        output = create_output_table(default_schema)

        def timestamp_checker(operation, **args):
            operation(
                in_=f"{operation_read_options}{input}",
                out=f"{operation_write_options}{output}",
                **args,
            )

            for i in range(1, 4):
                row = select_rows(
                    f"k from [{output}] where [$timestamp:v{i}] = {input_v_ts[i]}",
                    versioned_read_options=versioned_read_options,
                )
                assert len(row) == 1
                assert row[0]["k"] == eq_timestamp_rows_count

        check_all_operations(timestamp_checker)

        def chunk_view_timestamp_checker(input_query, input_schema_columns, no_ts_column):
            output = create_output_table(default_schema)

            column_ts = f"$timestamp:{no_ts_column}"

            def get_query(path):
                return f"[{column_ts}] from [{path}] where k = {eq_timestamp_rows_count}"

            input_row = select_rows(
                get_query(input),
                versioned_read_options=versioned_read_options,
            )

            def checker(operation, **args):
                operation(
                    in_=f"{operation_read_options}{input}",
                    out=f"{operation_write_options}{output}",
                    spec={
                        "input_query": input_query,
                        "input_schema": get_input_schema(input_schema_columns),
                    },
                    **args,
                )

                rows = select_rows(
                    get_query(output),
                    versioned_read_options=versioned_read_options,
                )
                assert len(rows) == 1
                assert rows[0][column_ts] > input_row[0][column_ts]

            check_all_operations(checker, only_input_query=True)

        chunk_view_timestamp_checker(
            "k, v1, v2, v3, [$timestamp:v1], [$timestamp:v2]",
            ["k", "v1", "v2", "v3", "$timestamp:v1", "$timestamp:v2"],
            "v3",
        )
        chunk_view_timestamp_checker(
            "k, v1, v2, v3, [$timestamp:v1], [$timestamp:v3]",
            ["k", "v1", "v2", "v3", "$timestamp:v1", "$timestamp:v3"],
            "v2",
        )
        chunk_view_timestamp_checker(
            "k, v1, v2, v3, [$timestamp:v2], [$timestamp:v3]",
            ["k", "v1", "v2", "v3", "$timestamp:v2", "$timestamp:v3"],
            "v1",
        )

        def check_query(output_schema_columns, input_query, input_schema_columns, name_mapping):
            output_schema = [{"name": output_schema_columns[0], "type": "int64", "sort_order": "ascending"}]
            for i in range(1, len(output_schema_columns)):
                output_schema.append({"name": output_schema_columns[i], "type": "int64"})

            output = create_output_table(output_schema)

            def get_rows(path, key_column):
                return select_rows(
                    f'* from [{path}] where {key_column} = {eq_timestamp_rows_count}',
                    versioned_read_options=versioned_read_options,
                )

            input_rows = get_rows(input, input_schema_columns[0])

            def checker(operation, **args):
                operation(
                    in_=f"{operation_read_options}{input}",
                    out=f"{operation_write_options}{output}",
                    spec={
                        "input_query": input_query,
                        "input_schema": get_input_schema(input_schema_columns),
                    },
                    **args,
                )

                input_columns = []
                output_columns = []
                for (i, o) in name_mapping.items():
                    input_columns.append(i)
                    output_columns.append(o)

                output_rows = get_rows(output, output_schema_columns[0])

                assert len(input_rows) == len(output_rows) == 1

                for (i, o) in name_mapping.items():
                    assert input_rows[0][i] == output_rows[0][o]
                    if i != input_schema_columns[0]:
                        assert input_rows[0][f"$timestamp:{i}"] == output_rows[0][f"$timestamp:{o}"]

            check_all_operations(checker, only_input_query=True)

        check_query(
            output_schema_columns=["kk", "vv1", "vv2"],
            input_query="k as kk, v1 as vv1, v2 as vv2, [$timestamp:v1] as [$timestamp:vv1], [$timestamp:v2] as [$timestamp:vv2]",
            input_schema_columns=["k", "v1", "v2", "$timestamp:v1", "$timestamp:v2"],
            name_mapping={"k": "kk", "v1": "vv1", "v2": "vv2"},
        )

    @authors("dave11ar")
    def test_versioned_map_reduce_read_with_column_filter(self):
        foreign_schema = make_schema(
            [
                {"name": "k0", "type": "uint64", "sort_order": "ascending"},
                {"name": "k1", "type": "uint64", "sort_order": "ascending"},
                {"name": "k2", "type": "uint64", "sort_order": "ascending"},
                {"name": "v0", "type": "uint64"},
                {"name": "v1", "type": "uint64"},
                {"name": "v2", "type": "uint64"},
                {"name": "v3", "type": "uint64"},
                {"name": "v4", "type": "uint64"},
            ],
            unique_keys=True,
            strict=True,
        )
        primary_schema = make_schema(
            [
                {"name": "k0", "type": "uint64", "sort_order": "ascending"},
                {"name": "v4", "type": "uint64"},
            ],
            unique_keys=True,
            strict=True,
        )

        foreign = "//tmp/foreign"
        primary = "//tmp/primary"

        foreign_rich = f"<foreign=true;columns=[k0;v4]>{foreign}"
        primary_rich = f"<primary=true;columns=[k0;v4]>{primary}"

        create("table", foreign, attributes={"schema": foreign_schema})
        create("table", primary, attributes={"schema": primary_schema})

        write_table(foreign, [{"k0": 1, "k1": 0, "k2": 0, "v0": 0, "v1": 0, "v2": 0, "v3": 0, "v4": 2}])
        write_table(primary, [{"k0": 1, "v4": 42}])

        alter_table(foreign, dynamic=True)

        output = "//tmp/out"
        create("table", output)

        join_reduce(
            in_=[primary_rich, foreign_rich],
            out=output,
            command="cat",
            join_by=["k0"],
            enable_key_guarantee=False,
            spec={"reducer": {"format": yson.loads(b"dsv")}},
        )

        assert_items_equal(read_table(output), [{"k0": "1", "v4": "42"}, {"k0": "1", "v4": "2"}])

    @authors("lucius")
    def test_map_input_query_row_index(self):
        sync_create_cells(1)
        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": "scan",
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "int64"},
                ],
            },
        )
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"a": 1, "b": 2}])
        sync_flush_table("//tmp/t")

        create("table", "//tmp/t_out")

        # Shouldn't have row_index in result even with use_system_columns and enable_row_index
        op = map(
            in_="//tmp/t",
            out="//tmp/t_out",
            command="cat >&2",
            spec={
                "input_query": "*",
                "input_query_options": {
                    "use_system_columns": True,
                },
                "mapper": {
                    "format": yson.loads(b"<format=text>yson"),
                },
                "job_io": {
                    "control_attributes" : {
                        "enable_row_index" : True,
                    },
                },
            },
        )
        job_ids = op.list_jobs()
        assert len(job_ids) == 1
        stderr_bytes = op.read_stderr(job_ids[0])
        assert stderr_bytes == b'{"a"=1;"b"=2;};\n'

    @authors("dave11ar")
    def test_versioned_read_table(self):
        sync_create_cells(1)

        table = "//tmp/t"

        self._create_simple_dynamic_table(table)
        sync_mount_table(table)

        for i in range(5):
            insert_rows(table, [{"key": i, "value": str(i)}])
            sync_flush_table(table)

        table_read_path = f"<versioned_read_options={{read_mode=latest_timestamp}}>{table}"

        assert read_table(table_read_path) == select_rows(f"* from [{table}]", with_timestamps=True)

    @authors("ifsmirnov")
    def test_stderr_table_cannot_be_dynamic(self):
        sync_create_cells(1)
        self._create_simple_dynamic_table("//tmp/t")
        sync_mount_table("//tmp/t")
        create("table", "//tmp/p")

        with raises_yt_error("Stderr table cannot be dynamic"):
            map(
                in_="//tmp/p",
                out="//tmp/p",
                command="cat",
                spec={
                    "stderr_table_path": "//tmp/t",
                })

        with raises_yt_error("Core table cannot be dynamic"):
            map(
                in_="//tmp/p",
                out="//tmp/p",
                command="cat",
                spec={
                    "core_table_path": "//tmp/t",
                })

        schema = get("//tmp/t/@schema")
        assert len(schema) == 2
        assert schema[0]["name"] == "key"
        assert schema[1]["name"] == "value"

    @authors("apollo1321")
    @pytest.mark.parametrize("lose_after_materialization", [True, False])
    def test_unavailable_versioned_chunks(self, lose_after_materialization):
        sync_create_cells(1)

        create_dynamic_table(
            "//tmp/t_input",
            schema=[
                {"name": "k", "type": "int64", "sort_order": "ascending"},
                {"name": "v", "type": "string"},
            ],
            replication_factor=1)
        sync_mount_table("//tmp/t_input")
        insert_rows(
            path="//tmp/t_input",
            data=[{"k": 1, "v": "b"}],
            update=True,
        )
        sync_flush_table("//tmp/t_input")
        insert_rows(
            path="//tmp/t_input",
            data=[{"k": 1, "v": "c"}],
            update=True,
        )
        sync_flush_table("//tmp/t_input")
        sync_unmount_table("//tmp/t_input")

        chunk_ids = get("//tmp/t_input/@chunk_ids")

        replicas_to_ban = []
        for chunk_id in chunk_ids:
            replicas = get(f"#{chunk_id}/@stored_replicas")
            assert len(replicas) == 1
            replicas_to_ban.append(str(replicas[0]))

        def lose_chunks():
            for replica in replicas_to_ban:
                set_node_banned(replica, True)

            for chunk_id in chunk_ids:
                wait(lambda: get(f"#{chunk_id}/@replication_status/default/lost"))

        if not lose_after_materialization:
            lose_chunks()

        op = map(
            in_="//tmp/t_input",
            out="<create=%true>//tmp/t_output",
            command="cat",
            track=False,
            spec={
                "suspend_operation_after_materialization": lose_after_materialization,
                "job_io": {
                    "table_reader": {"retry_count": 1, "pass_count": 1},
                },
            }
        )

        if lose_after_materialization:
            wait(lambda: get(op.get_path() + "/@suspended"))
            lose_chunks()
            op.resume()
            wait(lambda: get(op.get_path() + "/@progress/jobs/aborted/total", default=False) > 0)

        for replica in replicas_to_ban:
            set_node_banned(replica, False)

        op.track()

        assert_items_equal(read_table("//tmp/t_output"), [{"k": 1, "v": "c"}])

    @authors("sabdenovch")
    def test_index_deletions_preserved(self):
        sync_create_cells(1)

        create("table", "//tmp/indexed_table_snapshot")
        write_table("//tmp/indexed_table_snapshot", [{"key": 1, "value": "foo"}])

        create_dynamic_table(
            "//tmp/index_table",
            schema=[
                {"name": "value", "type": "string", "sort_order": "ascending"},
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "$empty", "type": "int64"},
            ],
            mount_config={
                "force_zero_major_timestamp": True,
                "min_data_ttl": 0,
                "max_data_ttl": 0,
            })
        sync_mount_table("//tmp/index_table")

        ts = generate_timestamp()
        delete_rows("//tmp/index_table", [{"value": "foo", "key": 1}])
        insert_rows("//tmp/index_table", [{"value": "boo", "key": 1}])

        sync_unmount_table("//tmp/index_table")
        set("//tmp/index_table/@forced_compaction_revision", 0)
        chunk_id = get("//tmp/index_table/@chunk_ids/0")
        sync_mount_table("//tmp/index_table")

        wait(lambda: chunk_id not in get("//tmp/index_table/@chunk_ids"))

        assert select_rows("value from [//tmp/index_table]") == [{"value": "boo"}]
        merge(
            in_="//tmp/indexed_table_snapshot",
            out=f"<append=%true;output_timestamp={ts}>//tmp/index_table",
            mode="ordered")
        assert select_rows("value from [//tmp/index_table]") == [{"value": "boo"}]

    @authors("apollo1321")
    def test_unavailable_versioned_chunk_skip_tactics(self):
        sync_create_cells(1)

        create_dynamic_table(
            "//tmp/t_input",
            schema=[
                {"name": "k", "type": "int64", "sort_order": "ascending"},
                {"name": "v", "type": "string"},
            ],
            replication_factor=1)
        sync_mount_table("//tmp/t_input")
        insert_rows("//tmp/t_input", [{"k": 1, "v": "a"}])
        sync_unmount_table("//tmp/t_input")

        chunk_id = get_singular_chunk_id("//tmp/t_input")
        replicas = get(f"#{chunk_id}/@stored_replicas")
        assert len(replicas) == 1
        replica = str(replicas[0])

        op = merge(
            in_="//tmp/t_input",
            out="<create=%true>//tmp/t_output",
            mode="sorted",
            track=False,
            spec={
                "suspend_operation_after_materialization": True,
                "unavailable_chunk_strategy": "skip",
                "unavailable_chunk_tactics": "skip",
                "job_io": {
                    "table_reader": {"retry_count": 1, "pass_count": 1},
                },
            })

        wait(lambda: get(op.get_path() + "/@suspended"))
        set_node_banned(replica, True)
        try:
            wait(lambda: get(f"#{chunk_id}/@replication_status/default/lost"))
            op.resume()
            with raises_yt_error("Dynamic table chunk .* became unavailable"):
                op.track()
        finally:
            set_node_banned(replica, False)


##################################################################


class TestMapOnDynamicTablesMulticell(TestMapOnDynamicTables):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestMapOnDynamicTablesPortal(TestMapOnDynamicTablesMulticell):
    ENABLE_MULTIDAEMON = True
    ENABLE_TMP_PORTAL = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestMapOnDynamicTablesSequoia(TestMapOnDynamicTablesMulticell):
    NUM_TEST_PARTITIONS = 11

    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host", "sequoia_node_host"]},
    }


##################################################################


class MROverOrderedDynTablesHelper(YTEnvSetup):
    CONTROL_ATTRIBUTES_SPEC = {
        "control_attributes": {
            "enable_tablet_index": True,
            "enable_range_index": True,
            "enable_row_index": True,
            "enable_table_index": True,
        }
    }

    @staticmethod
    def _run_map_operation(input_ranges, input_table_name="//tmp/t"):
        map(
            in_=["{0}{1}".format(input_ranges, input_table_name)],
            out="//tmp/t_out",
            command="./script.py",
            file=["//tmp/script.py"],
            spec={
                "job_count": 1,
                "job_io": MROverOrderedDynTablesHelper.CONTROL_ATTRIBUTES_SPEC,
                "max_failed_job_count": 1,
                "mapper": {
                    "format": yson.loads(b"<format=text>yson"),
                },
            },
        )

    @staticmethod
    def _run_map_reduce_operation(input_ranges, input_table_name="//tmp/t"):
        map_reduce(
            sort_by="key",
            reduce_by="key",
            in_=["{0}{1}".format(input_ranges, input_table_name)],
            out="//tmp/t_out",
            mapper_command="./script.py",
            reducer_command="cat",
            mapper_file=["//tmp/script.py"],
            spec={
                "job_count": 1,
                "max_failed_job_count": 1,
                "mapper": {
                    "format": yson.loads(b"<format=text>yson"),
                },
                "reducer": {
                    "format": yson.loads(b"<format=text>yson"),
                },
                "map_job_io": MROverOrderedDynTablesHelper.CONTROL_ATTRIBUTES_SPEC,
            },
        )

    @staticmethod
    def _insert_chunk(first_value, tablet_index):
        rows = [{"$tablet_index": tablet_index, "key": i} for i in range(first_value, first_value + 3)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

    @staticmethod
    def _validate_output(expected_content):
        output_table = read_table("//tmp/t_out")
        if not expected_content:
            assert not output_table
            return

        job_input = output_table[0]["out"]
        job_input = base64.standard_b64decode(job_input)
        actual_content = []
        current_attrs = {}
        for row in yson.loads(job_input, yson_type="list_fragment"):
            if type(row) is yson.yson_types.YsonEntity:
                for key, value in list(row.attributes.items()):
                    # row_index is set only once per sequence of contiguous chunks,
                    # but chunks are written asynchronously, so output row_index values may vary
                    if key == "row_index":
                        continue
                    current_attrs[key] = value
            else:
                new_row = dict(row)
                new_row.update(iter(list(current_attrs.items())))
                actual_content.append(new_row)

        assert sorted_dicts(expected_content) == sorted_dicts(actual_content)

    @staticmethod
    def _prologue(shard_count, optimize_for):
        sync_create_cells(1)
        schema = [{"name": "key", "type": "int64"}]
        create_dynamic_table("//tmp/t", schema=schema, optimize_for=optimize_for, enable_dynamic_store_read=False)
        sync_reshard_table("//tmp/t", shard_count)
        sync_mount_table("//tmp/t")

        schema2 = make_schema([{"name": "key", "type": "int64"}], unique_keys=True, strict=True)
        create("table", "//tmp/t_out", schema=schema2)

        script = "\n".join(
            [
                "#!/usr/bin/env python3",
                "import sys",
                "import base64",
                "print('{out=\"' + base64.standard_b64encode(sys.stdin.buffer.read()).decode() + '\"}')",
            ]
        )
        create(b"file", b"//tmp/script.py", attributes={"executable": True})
        write_file(b"//tmp/script.py", str.encode(script))


class TestInputOutputForOrderedWithTabletIndex(MROverOrderedDynTablesHelper):
    ENABLE_MULTIDAEMON = True
    NUM_TEST_PARTITIONS = 2

    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1
    USE_DYNAMIC_TABLES = True

    @authors("akozhikhov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.ignore_in_opensource_ci
    def test_ordered_tablet_index_correctness(self, optimize_for):
        self._prologue(shard_count=2, optimize_for=optimize_for)

        self._insert_chunk(first_value=0, tablet_index=0)
        self._insert_chunk(first_value=4, tablet_index=1)

        with raises_yt_error("In ordered dynamic tables row index selector can only be .*"):
            self._run_map_operation("<ranges=[{exact={row_index=0}}]>")

        self._run_map_operation(
            "<ranges=["
            "{exact={tablet_index=2}};"
            "{exact={tablet_index=1; row_index=3}};"
            "{lower_limit={tablet_index=0; row_index=1}; upper_limit={tablet_index=0; row_index=0}};"
            "{lower_limit={tablet_index=0; row_index=3}; upper_limit={tablet_index=0; row_index=0}};"
            "{lower_limit={tablet_index=2; row_index=0}; upper_limit={tablet_index=3; row_index=1}};"
            "{lower_limit={tablet_index=2;}; upper_limit={tablet_index=3;}};"
            "]>"
        )
        self._validate_output([])

        self._run_map_operation(
            "<ranges=["
            "{lower_limit={tablet_index=0; row_index=1}; upper_limit={tablet_index=0; row_index=4}};"
            "{lower_limit={tablet_index=0; row_index=5}; upper_limit={tablet_index=1; row_index=2}};"
            "{lower_limit={tablet_index=1; row_index=1}; upper_limit={tablet_index=2; row_index=1}};"
            "{lower_limit={tablet_index=0;}; upper_limit={tablet_index=1;}};"
            "]>"
        )
        self._validate_output(
            [
                {"key": 1, "tablet_index": 0, "range_index": 0},
                {"key": 2, "tablet_index": 0, "range_index": 0},
                {"key": 4, "tablet_index": 1, "range_index": 1},
                {"key": 5, "tablet_index": 1, "range_index": 1},
                {"key": 5, "tablet_index": 1, "range_index": 2},
                {"key": 6, "tablet_index": 1, "range_index": 2},
                {"key": 0, "tablet_index": 0, "range_index": 3},
                {"key": 1, "tablet_index": 0, "range_index": 3},
                {"key": 2, "tablet_index": 0, "range_index": 3},
            ]
        )

        # tabletIndex is supported only for ordered tables
        schema = make_schema(
            [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ]
        )
        create_dynamic_table("//tmp/sorted_t", schema=schema)
        sync_mount_table("//tmp/sorted_t")
        insert_rows("//tmp/sorted_t", [{"key": 1, "value": str(2)}])
        sync_unmount_table("//tmp/sorted_t")
        with raises_yt_error("Tablet index selectors are only supported for ordered"):
            self._run_map_operation("<ranges=[{exact={tablet_index=0}}]>", input_table_name="//tmp/sorted_t")

    @authors("akozhikhov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.ignore_in_opensource_ci
    def test_ordered_tablet_index_general(self, optimize_for):
        self._prologue(shard_count=3, optimize_for=optimize_for)

        self._insert_chunk(first_value=0, tablet_index=0)
        self._insert_chunk(first_value=3, tablet_index=0)
        self._insert_chunk(first_value=6, tablet_index=0)
        self._insert_chunk(first_value=9, tablet_index=1)
        self._insert_chunk(first_value=12, tablet_index=2)

        self._run_map_operation(
            "<ranges=["
            "{exact={tablet_index=1}};"
            "{exact={tablet_index=0; row_index=1}};"
            "{exact={tablet_index=0; row_index=5}};"
            "{lower_limit={tablet_index=0; row_index=4}; upper_limit={tablet_index=1; row_index=2}};"
            "{lower_limit={tablet_index=0; row_index=8}; upper_limit={tablet_index=2; row_index=2}}]>"
        )

        expected_content = [
            {"key": 9, "tablet_index": 1, "range_index": 0},
            {"key": 10, "tablet_index": 1, "range_index": 0},
            {"key": 11, "tablet_index": 1, "range_index": 0},
            {"key": 1, "tablet_index": 0, "range_index": 1},
            {"key": 5, "tablet_index": 0, "range_index": 2},
            # check multiple chunks and multiple tablet ranges
            {"key": 4, "tablet_index": 0, "range_index": 3},
            {"key": 5, "tablet_index": 0, "range_index": 3},
            {"key": 6, "tablet_index": 0, "range_index": 3},
            {"key": 7, "tablet_index": 0, "range_index": 3},
            {"key": 8, "tablet_index": 0, "range_index": 3},
            {"key": 9, "tablet_index": 1, "range_index": 3},
            {"key": 10, "tablet_index": 1, "range_index": 3},
            {"key": 8, "tablet_index": 0, "range_index": 4},
            {"key": 9, "tablet_index": 1, "range_index": 4},
            {"key": 10, "tablet_index": 1, "range_index": 4},
            {"key": 11, "tablet_index": 1, "range_index": 4},
            {"key": 12, "tablet_index": 2, "range_index": 4},
            {"key": 13, "tablet_index": 2, "range_index": 4},
        ]
        self._validate_output(expected_content)

        # Check two trim scenarios:
        # 1) a chunks is partly trimmed (it will be shown because of some trim mechanics specifics).
        # 2) a chunk is completely trimmed (and hence it won't be shown).
        trim_rows("//tmp/t", 0, 2)
        trim_rows("//tmp/t", 1, 2)

        self._run_map_operation(
            "<ranges=["
            "{lower_limit={tablet_index=0; row_index=0}; upper_limit={tablet_index=0; row_index=4}};"
            "{exact={tablet_index=1; row_index=1}}]>"
        )

        expected_content = [
            {"key": 0, "tablet_index": 0, "range_index": 0},
            {"key": 1, "tablet_index": 0, "range_index": 0},
            {"key": 2, "tablet_index": 0, "range_index": 0},
            {"key": 3, "tablet_index": 0, "range_index": 0},
            {"key": 10, "tablet_index": 1, "range_index": 1},
        ]
        self._validate_output(expected_content)

        assert get("//tmp/t/@chunk_count") == 5
        trim_rows("//tmp/t", 0, 4)
        wait(lambda: get("//tmp/t/@chunk_count") == 4)

        self._run_map_operation(
            "<ranges=["
            "{exact={tablet_index=0; row_index=1}};"
            "{lower_limit={tablet_index=0; row_index=2}; upper_limit={tablet_index=0; row_index=5}};"
            "{exact={tablet_index=1; row_index=1}}]>"
        )

        expected_content = [
            {"key": 3, "tablet_index": 0, "range_index": 1},
            {"key": 4, "tablet_index": 0, "range_index": 1},
            {"key": 10, "tablet_index": 1, "range_index": 2},
        ]
        self._validate_output(expected_content)

    @authors("akozhikhov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.ignore_in_opensource_ci
    def test_ordered_tablet_index_multiple_parents(self, optimize_for):
        self._prologue(shard_count=2, optimize_for=optimize_for)

        self._insert_chunk(0, tablet_index=0)
        self._insert_chunk(3, tablet_index=1)

        sync_unmount_table("//tmp/t")
        copy("//tmp/t", "//tmp/t_copied")

        # Second tablet is not physically copied, so it has two different tabletIndex values
        # which correspond to two parents of this tablet.
        sync_reshard_table("//tmp/t", 2, first_tablet_index=0, last_tablet_index=0)

        self._run_map_operation("<ranges=[{exact={tablet_index=1}};]>", input_table_name="//tmp/t_copied")

        expected_content = [
            {"key": 3, "range_index": 0, "tablet_index": 1},
            {"key": 4, "range_index": 0, "tablet_index": 1},
            {"key": 5, "range_index": 0, "tablet_index": 1},
        ]

        self._validate_output(expected_content)

    @authors("ifsmirnov")
    @pytest.mark.timeout(180)
    def test_ordered_tablet_index_stress(self):
        sync_create_cells(1)
        create_dynamic_table(
            "//tmp/t",
            schema=[{"name": "key", "type": "int64"}],
            enable_dynamic_store_read=True,
            dynamic_store_auto_flush_period=yson.YsonEntity())

        random.seed(152314)

        tablet_count = 10
        max_row_count_per_chunk = 100
        chunk_count_per_tablet = 10
        request_count = 200

        sync_reshard_table("//tmp/t", tablet_count)
        sync_mount_table("//tmp/t")

        data = [[] for i in range(tablet_count)]

        data_gen = (i for i in range(10**9))

        for wave in range(chunk_count_per_tablet):
            rows = []
            for tablet_index in range(tablet_count):
                row_count = random.randint(0, max_row_count_per_chunk)
                for i in range(row_count):
                    x = next(data_gen)
                    data[tablet_index].append(x)
                    rows.append({"$tablet_index": tablet_index, "key": x})
            insert_rows("//tmp/t", rows)
            if wave + 1 < chunk_count_per_tablet:
                sync_flush_table("//tmp/t")

        table_reader = {
            "dynamic_store_reader": {
                "max_rows_per_server_read": 10,
                "streaming_subrequest_failure_probability": 0.005,
                "window_size": 1,
            },
        }

        def _validate(start_tablet_index, start_row_index, end_tablet_index, end_row_index):
            expected = []
            if start_tablet_index == end_tablet_index:
                if start_tablet_index < tablet_count:
                    expected.extend(data[start_tablet_index][start_row_index:end_row_index])
            elif start_tablet_index < end_tablet_index:
                if start_tablet_index < tablet_count:
                    expected.extend(data[start_tablet_index][start_row_index:])
                for tablet_index in range(start_tablet_index + 1, min(tablet_count, end_tablet_index)):
                    expected.extend(data[tablet_index])
                if end_tablet_index < tablet_count:
                    expected.extend(data[end_tablet_index][:end_row_index])

            read_range = {
                "lower_limit": {"tablet_index": start_tablet_index, "row_index": start_row_index},
                "upper_limit": {"tablet_index": end_tablet_index, "row_index": end_row_index}}

            rows = read_table(
                "<ranges=[{}]>//tmp/t".format(yson.dumps(read_range).decode("utf-8")),
                verbose=False,
                table_reader=table_reader)
            actual = [row["key"] for row in rows]

            assert expected == actual

        for iter in range(request_count):
            if iter % 20 == 0:
                print_debug("Iteration {} of {}".format(iter, request_count))

            # Off-by-one error is intentional. start > end is also possible.
            start_tablet_index = random.randint(0, tablet_count + 1)
            end_tablet_index = random.randint(0, tablet_count + 1)

            if start_tablet_index < tablet_count:
                start_row_index = random.randint(0, len(data[start_tablet_index]) * 2)
            else:
                start_row_index = random.randint(0, 100)
            if end_tablet_index < tablet_count:
                end_row_index = random.randint(0, len(data[end_tablet_index]) * 2)
            else:
                end_row_index = random.randint(0, 100)

            _validate(start_tablet_index, start_row_index, end_tablet_index, end_row_index)

    @authors("ifsmirnov")
    @pytest.mark.parametrize("enable_dynamic_store_read", [True, False])
    def test_read_fully_trimmed_table(self, enable_dynamic_store_read):
        sync_create_cells(1)
        create_dynamic_table(
            "//tmp/t",
            schema=[{"name": "key", "type": "int64"}],
            enable_dynamic_store_read=enable_dynamic_store_read,
            dynamic_store_auto_flush_period=yson.YsonEntity())
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1}])
        sync_flush_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 2}])
        trim_rows("//tmp/t", 0, 2)

        path_with_ranges = (
            "<ranges=["
            "{lower_limit={tablet_index=0; row_index=5};"
            "upper_limit={tablet_index=0; row_index=10}}]>//tmp/t"
        )

        # We don't care about result since read_table does not always respect
        # trimmed rows.
        read_table("//tmp/t")
        read_table(path_with_ranges)

        # Now trim those chunks for sure.
        sync_freeze_table("//tmp/t")
        sync_unfreeze_table("//tmp/t")
        wait(lambda: get("//tmp/t/@chunk_ids") == [])
        sync_freeze_table("//tmp/t")

        assert read_table("//tmp/t") == []
        assert read_table(path_with_ranges) == []


##################################################################


class TestInputOutputForOrderedWithTabletIndexMulticell(TestInputOutputForOrderedWithTabletIndex):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestInputOutputForOrderedWithTabletIndexPortal(TestInputOutputForOrderedWithTabletIndexMulticell):
    ENABLE_MULTIDAEMON = True
    ENABLE_TMP_PORTAL = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestInputOutputForOrderedWithTabletIndexSequoia(TestInputOutputForOrderedWithTabletIndexMulticell):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host", "sequoia_node_host"]},
    }


##################################################################


class TestSchedulerMapReduceDynamic(MROverOrderedDynTablesHelper):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 5
    NUM_SCHEDULERS = 1
    USE_DYNAMIC_TABLES = True

    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "operation_options": {
                "min_uncompressed_block_size": 1,
            },
            "map_reduce_operation_options": {
                "enable_partition_map_job_size_adjustment": True,
            },
        }
    }

    def _create_simple_dynamic_table(self, path, sort_order="ascending", **attributes):
        if "schema" not in attributes:
            attributes.update(
                {
                    "schema": [
                        {"name": "key", "type": "int64", "sort_order": sort_order},
                        {"name": "value", "type": "string"},
                    ]
                }
            )
        create_dynamic_table(path, **attributes)

    @authors("savrus")
    @parametrize_external
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.parametrize("sort_order", [None, "ascending"])
    def test_map_reduce_on_dynamic_table(self, external, sort_order, optimize_for):
        sync_create_cells(1)
        self._create_simple_dynamic_table(
            "//tmp/t",
            sort_order=sort_order,
            optimize_for=optimize_for,
            external=external,
        )

        create("table", "//tmp/t_out")

        rows = [{"key": i, "value": str(i)} for i in range(6)]
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows)
        sync_unmount_table("//tmp/t")

        map_reduce(
            in_="//tmp/t",
            out="//tmp/t_out",
            sort_by="key",
            mapper_command="cat",
            reducer_command="cat",
            spec={"max_failed_job_count": 1},
        )

        assert_items_equal(read_table("//tmp/t_out"), rows)

        rows1 = [{"key": i, "value": str(i + 1)} for i in range(3, 10)]
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", rows1)
        sync_unmount_table("//tmp/t")

        map_reduce(
            in_="//tmp/t",
            out="//tmp/t_out",
            sort_by="key",
            mapper_command="cat",
            reducer_command="cat",
        )

        def update(new):
            def update_row(row):
                if sort_order == "ascending":
                    for r in rows:
                        if r["key"] == row["key"]:
                            r["value"] = row["value"]
                            return
                rows.append(row)

            for row in new:
                update_row(row)

        update(rows1)

        assert_items_equal(read_table("//tmp/t_out"), rows)

    @authors("akozhikhov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_ordered_tables_tablet_index_in_map_reduce(self, optimize_for):
        self._prologue(2, optimize_for=optimize_for)

        self._insert_chunk(first_value=0, tablet_index=0)
        self._insert_chunk(first_value=3, tablet_index=0)
        self._insert_chunk(first_value=6, tablet_index=1)

        map_reduce(
            sort_by="key",
            reduce_by="key",
            in_=[
                "<ranges=[{lower_limit={tablet_index=0; row_index=2}; upper_limit={tablet_index=1; row_index=2}}]>"
                "//tmp/t"
            ],
            out="//tmp/t_out",
            mapper_command="cat",
            reducer_command="cat",
            spec={
                "job_count": 1,
                "max_failed_job_count": 1,
                "mapper": {
                    "format": yson.loads(b"<format=text>yson"),
                },
                "reducer": {
                    "format": yson.loads(b"<format=text>yson"),
                },
            },
        )

        assert read_table("//tmp/t_out") == [{"key": i} for i in range(2, 8)]

    @authors("akozhikhov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_ordered_tablet_index_in_map_reduce_general(self, optimize_for):
        self._prologue(2, optimize_for)

        self._insert_chunk(first_value=0, tablet_index=0)
        self._insert_chunk(first_value=3, tablet_index=0)
        self._insert_chunk(first_value=6, tablet_index=1)

        self._run_map_reduce_operation(
            "<ranges=[{lower_limit={tablet_index=0; row_index=2}; upper_limit={tablet_index=1; row_index=2}}]>"
        )

        expected_content = [
            {"key": 2, "tablet_index": 0, "range_index": 0},
            {"key": 3, "tablet_index": 0, "range_index": 0},
            {"key": 4, "tablet_index": 0, "range_index": 0},
            {"key": 5, "tablet_index": 0, "range_index": 0},
            {"key": 6, "tablet_index": 1, "range_index": 0},
            {"key": 7, "tablet_index": 1, "range_index": 0},
        ]
        self._validate_output(expected_content)

    @authors("akozhikhov")
    def test_indexed_format_in_operation(self):
        sync_create_cells(1)
        self._create_simple_dynamic_table(
            "//tmp/t",
            sort_order="ascending",
            chunk_format="table_versioned_indexed",
            compression_codec="none")
        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": "value" + str(i)} for i in range(10)]
        insert_rows("//tmp/t", rows)
        sync_unmount_table("//tmp/t")

        create("table", "//tmp/t_out")
        map(
            in_="//tmp/t",
            out="//tmp/t_out",
            command="cat",
        )
        assert read_table("//tmp/t_out") == rows

    @authors("apollo1321")
    @pytest.mark.parametrize("row_batches", [
        [
            [{"k": 1, "v": "b"}],
            [{"k": 2, "v": "c" * 100}],
        ],
        [
            [{"k": 1, "v": "b"}, {"k": 2, "v": "c" * 100}],
        ],
    ])
    def test_sort_without_partitioning(self, row_batches):
        sync_create_cells(1)
        create_dynamic_table(
            "//tmp/t_input",
            schema=[
                {"name": "k", "type": "int64", "sort_order": "ascending"},
                {"name": "v", "type": "string"},
            ],
            replication_factor=1)
        sync_mount_table("//tmp/t_input")

        for row_batch in row_batches:
            insert_rows(
                path="//tmp/t_input",
                data=row_batch,
                update=True,
            )
            sync_flush_table("//tmp/t_input")

        sync_unmount_table("//tmp/t_input")
        op = sort(
            sort_by="k",
            in_=[
                "//tmp/t_input"
            ],
            out="<create=%true>//tmp/t_output",
            spec={
                "data_weight_per_sort_job": 50,
            },
        )
        progress = get(op.get_path() + "/@progress")
        tasks = progress["tasks"]
        assert len(tasks) == 1
        assert tasks[0]["task_name"] == "simple_sort"
        assert progress["final_sort"]["total"] == 1
        assert_items_equal(read_table("//tmp/t_output"), [{"k": 1, "v": "b"}, {"k": 2, "v": "c" * 100}])


##################################################################


class TestSchedulerMapReduceDynamicMulticell(TestSchedulerMapReduceDynamic):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestSchedulerMapReduceDynamicPortal(TestSchedulerMapReduceDynamicMulticell):
    ENABLE_MULTIDAEMON = True
    ENABLE_TMP_PORTAL = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestSchedulerMapReduceDynamicSequoia(TestSchedulerMapReduceDynamicMulticell):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host", "sequoia_node_host"]},
    }


##################################################################


class TestHunkChunkReplicaPrefetchOnSeparateMedium(DynamicTablesBase):
    ENABLE_MULTIDAEMON = False

    NUM_NODES = 5
    NUM_SCHEDULERS = 1

    HUNK_MEDIUM = "hunk_medium"
    HUNK_NODE_INDEX = 0

    # NB: node #HUNK_NODE_INDEX comes first; a comprehension would not see the names of the class body.
    MEDIUM_CONFIG = {
        "default": {"locations_per_node": dict.fromkeys(range(HUNK_NODE_INDEX + 1, NUM_NODES), 1)},
        HUNK_MEDIUM: {"locations_per_node": {HUNK_NODE_INDEX: 1}},
    }

    @classmethod
    def setup_class(cls):
        super(TestHunkChunkReplicaPrefetchOnSeparateMedium, cls).setup_class()
        disk_space_limit = get_account_disk_space_limit("tmp", "default")
        set_account_disk_space_limit("tmp", disk_space_limit, cls.HUNK_MEDIUM)

    @authors("atalmenev")
    @pytest.mark.parametrize("unavailable_chunk_strategy", ["wait", "skip", "fail"])
    def test_unavailable_hunk_chunk(self, unavailable_chunk_strategy):
        sync_create_cells(1)

        self._create_sorted_table(
            "//tmp/t",
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string", "max_inline_hunk_size": 10},
            ],
            replication_factor=1,
            hunk_primary_medium=self.HUNK_MEDIUM)
        sync_mount_table("//tmp/t")
        rows = [{"key": i, "value": "x" * 100} for i in range(20)]
        insert_rows("//tmp/t", rows)
        sync_unmount_table("//tmp/t")

        hunk_chunk_id = self._get_hunk_chunk_ids("//tmp/t")[0]
        data_chunk_id = self._get_store_chunk_ids("//tmp/t")[0]

        hunk_node = str(get(f"#{hunk_chunk_id}/@stored_replicas")[0])
        data_node = str(get(f"#{data_chunk_id}/@stored_replicas")[0])
        assert hunk_node != data_node

        create("table", "//tmp/t_out")
        with Restarter(self.Env, NODES_SERVICE, addresses=[hunk_node]):
            wait(lambda: get(f"#{hunk_chunk_id}/@replication_status/{self.HUNK_MEDIUM}/lost"))

            op = map(
                in_="//tmp/t",
                out="//tmp/t_out",
                command="cat",
                spec={"unavailable_chunk_strategy": unavailable_chunk_strategy},
                track=False)

            unavailable_chunks_path = f"{op.get_path()}/controller_orchid/unavailable_input_chunks/<local>"
            if unavailable_chunk_strategy != "wait":
                wait(lambda: op.get_job_count("running") > 0 or op.get_job_count("failed") > 0)
                assert hunk_chunk_id not in get(unavailable_chunks_path, default=[])
                op.abort()
                return

            wait(lambda: hunk_chunk_id in get(unavailable_chunks_path, default=[]))
            assert op.get_job_count("completed") == 0
            assert op.get_job_count("running") == 0

        wait(lambda: hunk_chunk_id not in get(unavailable_chunks_path, default=[]))
        wait(lambda: op.get_job_count("running") > 0 or op.get_job_count("completed") > 0)

        op.track()
        assert_items_equal(read_table("//tmp/t_out"), rows)
