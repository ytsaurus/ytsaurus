from yt_dynamic_tables_base import DynamicTablesBase
from yt_env_setup import YTEnvSetup

from yt_commands import (
    alter_table, authors, create, create_user, get, insert_rows, partition_tables, raises_yt_error, read_table, read_table_partition,
    sorted_dicts, sync_create_cells, sync_flush_table, sync_mount_table, sync_reshard_table, write_table, make_rl_ace,
    ls, wait, set as yt_set)

from yt.yson import dumps, to_yson_type

from collections import defaultdict

import pytest


class TestPartitionTablesBase(YTEnvSetup):
    ENABLE_MULTIDAEMON = True

    def setup_method(self, method):
        super(TestPartitionTablesBase, self).setup_method(method)
        sync_create_cells(1)

    @staticmethod
    def _create_table(
        table,
        chunk_count,
        rows_per_chunk,
        row_weight,
        dynamic=False,
        sorted=True,
        columnar=False,
        shard_count=None,
        enable_dynamic_store_read=False,
    ):
        schema = [
            {"name": "key_0", "type": "string"},
            {"name": "key_1", "type": "string"},
            {"name": "value_0", "type": "string"},
            {"name": "value_1", "type": "string"},
        ]
        if sorted:
            for i in range(len(schema)):
                if schema[i]["name"].startswith("key"):
                    schema[i]["sort_order"] = "ascending"
        create("table", table, attributes={
            "schema": schema,
            "replication_factor": 1,
            "dynamic": dynamic,
            "optimize_for": "scan" if columnar else "lookup",
            "enable_dynamic_store_read": enable_dynamic_store_read,
        })
        if shard_count is not None:
            sync_reshard_table(table, shard_count)

        if dynamic:
            sync_mount_table(table)

        for chunk in range(chunk_count):
            rows = []
            for i in range(rows_per_chunk):
                row = {"key_0": "{:010d}".format(chunk), "key_1": "{:010d}".format(i), "value_0": "", "value_1": ""}
                value_weight = row_weight - len(dumps(row, yson_format="binary"))
                row["value_0"] = "x" * (value_weight // 2)
                row["value_1"] = "x" * (value_weight - len(row["value_0"]))
                rows.append(row)
            if dynamic:
                insert_rows(table, rows)
                sync_flush_table(table)
            else:
                write_table(f"<append=%true>{table}", rows)

        return get(f"{table}/@data_weight")

    # NB(achains): Checks the ascending order of row ranges of partitions of a SINGLE table.
    @staticmethod
    def check_partitions_row_order(partitions):
        lower_limits = []
        for p in partitions:
            table_ranges = p["table_ranges"]
            assert len(table_ranges) == 1

            ranges = table_ranges[0].attributes["ranges"]
            for r in ranges:
                lower_limits.append(r["lower_limit"]["row_index"])

        assert sorted(lower_limits) == lower_limits

    # NB(achains): Checks the ascending order of row ranges of partitions of a SINGLE table.
    @staticmethod
    def check_partitions(tables, partitions, check_cookies=False, check_row_order=False):
        if check_row_order:
            assert len(tables) == 1, "check_row_order supported only for a single table partitions"
            TestPartitionTablesBase.check_partitions_row_order(partitions)

        rows = []
        for t in tables:
            rows += read_table(t)

        partitioned_rows = []
        partitioned_rows_by_cookie = []
        for partition in partitions:
            current_partition_rows = []
            for table_range in partition["table_ranges"]:
                current_partition_rows += read_table(table_range)
            partitioned_rows += current_partition_rows
            if check_cookies:
                current_partition_rows_by_cookie = read_table_partition(partition["cookie"])
                assert sorted_dicts(current_partition_rows) == sorted_dicts(current_partition_rows_by_cookie)
                partitioned_rows_by_cookie += current_partition_rows_by_cookie
        assert sorted_dicts(rows) == sorted_dicts(partitioned_rows)

        if check_cookies:
            assert sorted_dicts(rows) == sorted_dicts(partitioned_rows_by_cookie)


class TestPartitionTablesCommand(TestPartitionTablesBase):
    NUM_TEST_PARTITIONS = 2
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 1
    NUM_SCHEDULERS = 1
    USE_DYNAMIC_TABLES = True

    @staticmethod
    def check_aggregate_statistics(
        partitions,
        chunk_count,
        row_count,
        data_weight=None,
        allowed_absolute_difference=0,
        compressed_data_size=None,
        value_count=None
    ):
        aggregate_statistics = defaultdict(int)
        for partition in partitions:
            assert partition["aggregate_statistics"].keys() == {"chunk_count", "data_weight", "row_count", "compressed_data_size", "value_count", "max_block_size"}
            for statistics, value in partition["aggregate_statistics"].items():
                aggregate_statistics[statistics] += value
                assert value > 0
            del partition["aggregate_statistics"]
        if data_weight is None:
            data_weight = aggregate_statistics["data_weight"]
        if compressed_data_size is None:
            compressed_data_size = aggregate_statistics["compressed_data_size"]
        if value_count is None:
            value_count = aggregate_statistics["value_count"]
        if chunk_count is None:
            chunk_count = aggregate_statistics["chunk_count"]
        expected_aggregate_statistics = {
            "chunk_count": chunk_count,
            "data_weight": data_weight,
            "row_count": row_count,
            "compressed_data_size": compressed_data_size,
            "value_count": value_count,
            "max_block_size": aggregate_statistics["max_block_size"],
        }
        assert aggregate_statistics == pytest.approx(expected_aggregate_statistics, abs=allowed_absolute_difference)

    @staticmethod
    def strip_cookies(partitions):
        filtered_partitions = []
        for p in partitions:
            filtered_partitions.append({"table_ranges": p["table_ranges"]})
        return filtered_partitions

    @authors("galtsev")
    def test_empty_input(self):
        partitions = partition_tables([], data_weight_per_partition=1)
        assert partitions == []

    @authors("galtsev,pavook")
    def test_invalid_options(self):
        table = "//tmp/sorted-static"
        self._create_table(table, chunk_count=1, rows_per_chunk=1, row_weight=1)

        with raises_yt_error("Validation failed at .*"):
            partition_tables([table], data_weight_per_partition=-1)

        with raises_yt_error("Validation failed at .*"):
            partition_tables([table], compressed_data_size_per_partition=-1)

        with raises_yt_error("Validation failed at .*"):
            partition_tables([table], data_weight_per_partition=1, max_partition_count=-1)

        with raises_yt_error("Must specify either \"data_weight_per_partition\" or \"compressed_data_size_per_partition\""):
            partition_tables([table])

        dynamic_table = "//tmp/sorted-dynamic"
        self._create_table(dynamic_table, chunk_count=1, rows_per_chunk=1, row_weight=1, dynamic=True)
        with raises_yt_error("Partitioning versioned table by compressed data size is unimplemented"):
            partition_tables([dynamic_table], compressed_data_size_per_partition=1)

    @authors("achains")
    def test_row_range_partition_validation(self):
        table = "//tmp/t"
        self._create_table(table, chunk_count=1, rows_per_chunk=3, row_weight=1)

        with raises_yt_error("Maximum partition count exceeded"):
            partition_tables([f"{table}[#0,#0:#0]"], enable_cookies=True, max_partition_count=1)
        with raises_yt_error("Maximum partition count exceeded"):
            partition_tables([f"{table}[#2:,#1:#1,#0]"], enable_cookies=True, max_partition_count=2)
        with raises_yt_error("nonnegative row index"):
            partition_tables([f"{table}[#0:,\"a\":\"b\"]"], enable_cookies=True)
        with raises_yt_error("key guarantee"):
            partition_tables([table], enable_cookies=True, enable_key_guarantee=True)
        with raises_yt_error("requires ordered or unordered mode"):
            partition_tables([table], enable_cookies=True, partition_mode="sorted")
        dynamic_table = "//tmp/dynamic"
        create("table", dynamic_table, attributes={"dynamic": True, "schema": [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]})
        with raises_yt_error("requires a static table"):
            partition_tables([f"{dynamic_table}[#0,#2]"], enable_cookies=True)

    @authors("galtsev")
    @pytest.mark.parametrize("dynamic,sorted", [(False, False), (False, True), (True, False)])
    def test_unordered_partitioning_one_table(self, dynamic, sorted):
        table = "//tmp/{}-{}".format(
            "ordered" if not sorted else "sorted",
            "dynamic" if dynamic else "static")
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        data_weight = self._create_table(table, chunk_count, rows_per_chunk, row_weight, dynamic=dynamic, sorted=sorted)

        enable_cookies = not dynamic

        # TODO(galtsev): yields unequal partitions for data_weight_per_partition=int(2 * row_weight * rows_per_chunk)
        partitions = partition_tables([table], data_weight_per_partition=data_weight // 3, enable_cookies=enable_cookies)
        self.check_partitions([table], partitions, check_cookies=enable_cookies)
        self.check_aggregate_statistics(partitions, chunk_count, chunk_count * rows_per_chunk, data_weight)

        expected_partitions = []
        for lower_limit in range(0, 6000, 2000):
            limits = {"lower_limit": {"row_index": lower_limit}, "upper_limit": {"row_index": lower_limit + 2000}}
            if dynamic and not sorted:
                limits["lower_limit"]["tablet_index"] = 0
                limits["upper_limit"]["tablet_index"] = 0
            partition = {"table_ranges": [to_yson_type(table, attributes={"ranges": [limits]})]}
            expected_partitions.append(partition)

        assert self.strip_cookies(partitions) == expected_partitions

    @authors("pavook")
    @pytest.mark.parametrize("sorted", [False, True])
    @pytest.mark.parametrize("partition_mode", ["unordered", "ordered"])
    def test_partition_by_compressed_data_size(self, sorted: bool, partition_mode: str):
        table = "//tmp/{}-table".format("ordered" if not sorted else "sorted")
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 2000
        data_weight = self._create_table(table, chunk_count, rows_per_chunk, row_weight, sorted=sorted)
        compressed_data_size = get(f"{table}/@compressed_data_size")
        assert compressed_data_size < data_weight // 4

        partitions = partition_tables([table], partition_mode=partition_mode, compressed_data_size_per_partition=compressed_data_size // 3, enable_cookies=True)
        self.check_partitions([table], partitions, check_cookies=True)
        self.check_aggregate_statistics(partitions, chunk_count if partition_mode == "unordered" else None, chunk_count * rows_per_chunk, data_weight)
        assert len(partitions) == 3

    @authors("galtsev")
    @pytest.mark.parametrize("enable_dynamic_store_read", [False, True])
    @pytest.mark.parametrize("one_row_per_partition", [False, True])
    def test_multishard_ordered_dynamic_table(self, enable_dynamic_store_read, one_row_per_partition):
        table = "//tmp/multishard_ordered_dynamic_table-{}-{}".format(
            "with_dynamic_store_read" if enable_dynamic_store_read else "without_dynamic_store_read",
            "one_row_per_partition" if one_row_per_partition else "many_rows_per_partition")
        chunk_count = 6
        rows_per_chunk = 10 if one_row_per_partition else 1000
        row_weight = 1000
        row_count = chunk_count * rows_per_chunk

        data_weight = self._create_table(
            table,
            chunk_count,
            rows_per_chunk,
            row_weight,
            dynamic=True,
            sorted=False,
            shard_count=4,
            enable_dynamic_store_read=enable_dynamic_store_read,
        )

        if enable_dynamic_store_read:
            insert_rows(table, [{"key_0": "dynamic store", "key_1": "", "value_0": "", "value_1": ""}])

        partitions = partition_tables([table], data_weight_per_partition=1 if one_row_per_partition else data_weight // 3)

        self.check_partitions([table], partitions)

        allowed_absolute_difference = 10 if enable_dynamic_store_read else 0
        expected_chunk_count = row_count if one_row_per_partition else chunk_count

        self.check_aggregate_statistics(
            partitions,
            expected_chunk_count,
            row_count,
            data_weight,
            allowed_absolute_difference,
        )

        if one_row_per_partition:
            assert len(partitions) == pytest.approx(row_count, abs=allowed_absolute_difference)
        else:
            assert len(partitions) >= 3

    @authors("galtsev")
    def test_unordered_one_table_with_columnar_statistics(self):
        table = "//tmp/sorted-static"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        data_weight = self._create_table(table, chunk_count, rows_per_chunk, row_weight, columnar=True)

        partitions_full = partition_tables([table], data_weight_per_partition=data_weight // 3, enable_cookies=True)
        partitions_half = partition_tables([table + "{key_0,value_1}"],  data_weight_per_partition=data_weight // 3, enable_cookies=True)

        self.check_partitions([table], partitions_full, check_cookies=True)
        self.check_partitions([table + "{key_0,value_1}"], partitions_half, check_cookies=True)

        assert len(partitions_half) > 0
        assert len(partitions_half) < len(partitions_full)

    @authors("galtsev")
    def test_unordered_one_sorted_dynamic_table(self):
        table = "//tmp/sorted-dynamic"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        self._create_table(table, chunk_count, rows_per_chunk, row_weight, dynamic=True)

        partitions = partition_tables([table], data_weight_per_partition=2 * row_weight * rows_per_chunk)

        self.check_partitions([table], partitions)

        assert len(partitions) > 1

        def key_into_linear(key, rows_per_chunk):
            return int(key[0]) * rows_per_chunk + int(key[1])

        def key_from_linear(linear_key, rows_per_chunk):
            return ("{:010d}".format(linear_key // rows_per_chunk), "{:010d}".format(linear_key % rows_per_chunk))

        def occurs(key, key_range):
            for limit in ("lower_limit", "upper_limit"):
                operation, bound = key_range[limit]["key_bound"]
                bound = tuple(bound)
                if (
                    (operation == ">=" and key < bound) or
                    (operation == "<=" and key > bound) or
                    (operation == ">" and key <= bound) or
                    (operation == "<" and key >= bound)
                ):
                    return False
            return True

        def test_keys_from_chunks(chunk_count, rows_per_chunk):
            test_keys = set()
            for chunk in range(chunk_count):
                for row in (0, 1, rows_per_chunk - 2, rows_per_chunk - 1):
                    test_keys.add(("{:010d}".format(chunk), "{:010d}".format(row)))
            return test_keys

        def test_keys_from_partitions(partitions):
            test_keys = set()
            for partition in partitions:
                for table_range in partition["table_ranges"]:
                    for key_range in table_range.attributes["ranges"]:
                        for limit in ("lower_limit", "upper_limit"):
                            key = key_range[limit]["key_bound"][1]
                            for delta in (-1, 0, 1):
                                linear_key = key_into_linear(key, rows_per_chunk) + delta
                                if 0 <= linear_key and linear_key < chunk_count * rows_per_chunk:
                                    test_keys.add(key_from_linear(linear_key, rows_per_chunk))
            return test_keys

        def count_occurrences(key, partitions):
            occurrences = 0
            for partition in partitions:
                for table_range in partition["table_ranges"]:
                    for key_range in table_range.attributes["ranges"]:
                        if occurs(key, key_range):
                            occurrences += 1
            return occurrences

        for key in test_keys_from_chunks(chunk_count, rows_per_chunk) | test_keys_from_partitions(partitions):
            assert count_occurrences(key, partitions) == 1

    @authors("galtsev")
    def test_slice_chunk_into_rows(self):
        table = "//tmp/sorted-static"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        self._create_table(table, chunk_count, rows_per_chunk, row_weight)

        requested_rows = 10

        in_table = '<"ranges"=[{"lower_limit"={"row_index"=0}; "upper_limit"={"row_index"=' + str(requested_rows) + '}}]>' + table
        partitions = partition_tables([in_table], data_weight_per_partition=1, enable_cookies=True)

        self.check_partitions([in_table], partitions, check_cookies=True)

        assert len(partitions) == requested_rows

    @authors("galtsev")
    @pytest.mark.parametrize("partition_mode", ["ordered", "unordered"])
    @pytest.mark.parametrize(
        "tables_parameters", [
            [("//tmp/sorted-static", 6, 1000, 1000)],
            [("//tmp/sorted-static-1", 6, 1000, 1000), ("//tmp/sorted-static-2", 6, 1000, 100)],
        ],
    )
    def test_max_partition_count_exceeded_strict(self, partition_mode, tables_parameters):
        data_weight = 0
        tables = []
        for (table, chunk_count, rows_per_chunk, row_weight) in tables_parameters:
            data_weight += self._create_table(table, chunk_count, rows_per_chunk, row_weight)
            tables.append(table)

        max_partition_count = 2
        with raises_yt_error("Maximum partition count exceeded"):
            partition_tables(
                tables,
                partition_mode=partition_mode,
                data_weight_per_partition=data_weight // 6,
                max_partition_count=max_partition_count,
                adjust_data_weight_per_partition=False,
            )

    @authors("galtsev")
    @pytest.mark.parametrize("partition_mode", ["ordered", "unordered"])
    @pytest.mark.parametrize(
        "tables_parameters", [
            [("//tmp/sorted-static", 6, 1000, 1000)],
            [("//tmp/sorted-static-1", 6, 1000, 1000), ("//tmp/sorted-static-2", 6, 1000, 100)],
        ],
    )
    def test_adjust_data_weight_per_partition(self, partition_mode, tables_parameters):
        data_weight = 0
        tables = []
        for (table, chunk_count, rows_per_chunk, row_weight) in tables_parameters:
            data_weight += self._create_table(table, chunk_count, rows_per_chunk, row_weight)
            tables.append(table)

        max_partition_count = 2
        partitions = partition_tables(
            tables,
            partition_mode=partition_mode,
            data_weight_per_partition=data_weight // 6,
            max_partition_count=max_partition_count,
        )
        assert len(partitions) == max_partition_count

    @authors("galtsev")
    def test_unordered_two_equal_tables(self):
        table = "//tmp/sorted-static"
        table1 = table + "-1"
        table2 = table + "-2"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        data_weight1 = self._create_table(table1, chunk_count, rows_per_chunk, row_weight)
        data_weight2 = self._create_table(table2, chunk_count, rows_per_chunk, row_weight)
        data_weight = data_weight1 + data_weight2

        partitions = partition_tables([table1, table2], data_weight_per_partition=data_weight // 3, enable_cookies=True)
        self.check_aggregate_statistics(partitions, 2 * chunk_count, 2 * chunk_count * rows_per_chunk, data_weight)
        self.check_partitions([table1, table2], partitions, check_cookies=True)
        assert self.strip_cookies(partitions) == [
            {
                "table_ranges": [
                    to_yson_type(table1, attributes={"ranges": [{"lower_limit": {"row_index": 0}, "upper_limit": {"row_index": 4000}}]}),
                    to_yson_type(table2, attributes={"ranges": []}),
                ],
            },
            {
                "table_ranges": [
                    to_yson_type(table1, attributes={"ranges": [{"lower_limit": {"row_index": 4000}, "upper_limit": {"row_index": 6000}}]}),
                    to_yson_type(table2, attributes={"ranges": [{"lower_limit": {"row_index": 0}, "upper_limit": {"row_index": 2000}}]}),
                ],
            },
            {
                "table_ranges": [
                    to_yson_type(table1, attributes={"ranges": []}),
                    to_yson_type(table2, attributes={"ranges": [{"lower_limit": {"row_index": 2000}, "upper_limit": {"row_index": 6000}}]}),
                ],
            },
        ]

    @authors("galtsev")
    def test_unordered_two_unequal_tables(self):
        table = "//tmp/sorted-static"
        table1 = table + "-1"
        table2 = table + "-2"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight1 = 1000
        row_weight2 = 100
        data_weight1 = self._create_table(table1, chunk_count, rows_per_chunk, row_weight1)
        data_weight2 = self._create_table(table2, chunk_count, rows_per_chunk, row_weight2)
        data_weight = data_weight1 + data_weight2

        partitions = partition_tables([table1, table2], data_weight_per_partition=data_weight // 3, enable_cookies=True)
        self.check_partitions([table1, table2], partitions, check_cookies=True)
        self.check_aggregate_statistics(partitions, 2 * chunk_count, 2 * chunk_count * rows_per_chunk, data_weight)
        assert self.strip_cookies(partitions) == [
            {
                "table_ranges": [
                    to_yson_type(table1, attributes={"ranges": [{"lower_limit": {"row_index": 0}, "upper_limit": {"row_index": 3000}}]}),
                    to_yson_type(table2, attributes={"ranges": []}),
                ],
            },
            {
                "table_ranges": [
                    to_yson_type(table1, attributes={"ranges": [{"lower_limit": {"row_index": 3000}, "upper_limit": {"row_index": 6000}}]}),
                    to_yson_type(table2, attributes={"ranges": []}),
                ],
            },
            {
                "table_ranges": [
                    to_yson_type(table1, attributes={"ranges": []}),
                    to_yson_type(table2, attributes={"ranges": [{"lower_limit": {"row_index": 0}, "upper_limit": {"row_index": 6000}}]}),
                ],
            },
        ]

    @authors("galtsev")
    def test_empty_range_does_not_break_output_order(self):
        table = "//tmp/sorted-static"
        table1 = table + "-1"
        table2 = table + "-2"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight1 = 1000
        row_weight2 = 100
        data_weight1 = self._create_table(table1, chunk_count, rows_per_chunk, row_weight1)
        data_weight2 = self._create_table(table2, chunk_count, rows_per_chunk, row_weight2)
        data_weight = data_weight1 + data_weight2

        input = [table1, f"{table2}[#3141:#3141]", table2]
        partitions = partition_tables(input, data_weight_per_partition=data_weight // 3, enable_cookies=True)
        self.check_partitions(input, partitions, check_cookies=True)
        self.check_aggregate_statistics(partitions, 2 * chunk_count, 2 * chunk_count * rows_per_chunk, data_weight1 + data_weight2)
        assert self.strip_cookies(partitions) == [
            {
                "table_ranges": [
                    to_yson_type(table1, attributes={"ranges": [{"lower_limit": {"row_index": 0}, "upper_limit": {"row_index": 3000}}]}),
                    to_yson_type(table2, attributes={"ranges": []}),
                    to_yson_type(table2, attributes={"ranges": []}),
                ],
            },
            {
                "table_ranges": [
                    to_yson_type(table1, attributes={"ranges": [{"lower_limit": {"row_index": 3000}, "upper_limit": {"row_index": 6000}}]}),
                    to_yson_type(table2, attributes={"ranges": []}),
                    to_yson_type(table2, attributes={"ranges": []}),
                ],
            },
            {
                "table_ranges": [
                    to_yson_type(table1, attributes={"ranges": []}),
                    to_yson_type(table2, attributes={"ranges": []}),
                    to_yson_type(table2, attributes={"ranges": [{"lower_limit": {"row_index": 0}, "upper_limit": {"row_index": 6000}}]}),
                ],
            },
        ]

    @authors("galtsev")
    def test_empty_range(self):
        table = "//tmp/sorted-static"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        data_weight = self._create_table(table, chunk_count, rows_per_chunk, row_weight)

        partitions = partition_tables([f"{table}[#3141:#3141]"], data_weight_per_partition=data_weight // 3)
        assert partitions == []

    @authors("galtsev")
    def test_unordered_one_table_row_range(self):
        table = "//tmp/sorted-static"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        data_weight = self._create_table(table, chunk_count, rows_per_chunk, row_weight)
        row_lower_limit = 111
        row_upper_limit = 5888

        in_table = f"{table}[#{row_lower_limit}:#{row_upper_limit}]"
        partitions = partition_tables([in_table], data_weight_per_partition=data_weight // 3, enable_cookies=True)
        self.check_partitions([in_table], partitions, check_cookies=True)
        self.check_aggregate_statistics(partitions, chunk_count, row_upper_limit - row_lower_limit)
        assert self.strip_cookies(partitions) == [
            {
                "table_ranges": [to_yson_type(table, attributes={"ranges": [{"lower_limit": {"row_index": 111}, "upper_limit": {"row_index": 3000}}]})],
            },
            {
                "table_ranges": [to_yson_type(table, attributes={"ranges": [{"lower_limit": {"row_index": 3000}, "upper_limit": {"row_index": 5000}}]})],
            },
            {
                "table_ranges": [to_yson_type(table, attributes={"ranges": [{"lower_limit": {"row_index": 5000}, "upper_limit": {"row_index": 5888}}]})],
            },
        ]

    @authors("galtsev")
    def test_reversed_input_ranges(self):
        table = "//tmp/sorted-static"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        data_weight = self._create_table(table, chunk_count, rows_per_chunk, row_weight)

        for ranges in (
            "<ranges = [{lower_limit = {row_index = 10}; upper_limit = {row_index = 10}}]>",
            "<ranges = [{lower_limit = {row_index = 50}; upper_limit = {row_index = 10}}]>",
            "<ranges = [{lower_limit = {row_index = 5000}; upper_limit = {row_index = 10}}]>",
        ):
            partitions = partition_tables([ranges + table], data_weight_per_partition=data_weight)
            assert not partitions

    @authors("galtsev")
    def test_unordered_one_table_with_columns(self):
        table = "//tmp/sorted-static"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        data_weight = self._create_table(table, chunk_count, rows_per_chunk, row_weight)

        in_table = table + "{key_1, value_1}"
        partitions = partition_tables([in_table], data_weight_per_partition=data_weight // 3, enable_cookies=True)
        self.check_partitions([in_table], partitions, check_cookies=True)
        self.check_aggregate_statistics(partitions, chunk_count, chunk_count * rows_per_chunk)
        assert self.strip_cookies(partitions) == [
            {
                "table_ranges": [
                    to_yson_type(
                        table,
                        attributes={
                            "columns": ["key_1", "value_1"],
                            "ranges": [
                                {
                                    "lower_limit": {"row_index": lower_limit},
                                    "upper_limit": {"row_index": upper_limit},
                                },
                            ],
                        },
                    ),
                ],
            }
            for lower_limit, upper_limit in [(0, 4000), (4000, 6000)]
        ]

    @authors("galtsev")
    def test_attributes_and_columns(self):
        table = "//tmp/sorted-static"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        data_weight = self._create_table(table, chunk_count, rows_per_chunk, row_weight)

        attributes = "<int=0; list=[1; [2; [3]]]; my_attribute=my_value; three_eighths=0.375; yes=%true>"
        in_table = attributes + table + "{key_1, value_1}"
        partitions = partition_tables([in_table], data_weight_per_partition=data_weight // 3, enable_cookies=True)
        self.check_partitions([in_table], partitions, check_cookies=True)
        self.check_aggregate_statistics(partitions, chunk_count, chunk_count * rows_per_chunk)
        assert self.strip_cookies(partitions) == [
            {
                "table_ranges": [
                    to_yson_type(
                        table,
                        attributes={
                            "columns": ["key_1", "value_1"],
                            "list": [1, [2, [3]]],
                            "my_attribute": "my_value",
                            "three_eighths": 0.375,
                            "int": 0,
                            "yes": True,
                            "ranges": [
                                {
                                    "lower_limit": {"row_index": lower_limit},
                                    "upper_limit": {"row_index": upper_limit},
                                },
                            ],
                        },
                    ),
                ],
            }
            for lower_limit, upper_limit in [(0, 4000), (4000, 6000)]
        ]

    @authors("galtsev")
    def test_chunk_keys_wider_than_table_keys(self):
        table = "//tmp/different-key-width"
        wide_key_schema = [
            {"name": name, "type": "int64", "sort_order": "ascending"}
            for name in ["a", "b", "c"]
        ]
        create("table", table, attributes={
            "replication_factor": 1,
            "schema": wide_key_schema,
        })

        write_table(f"<append=%true>{table}", [{"a": i, "b": i, "c": i} for i in range(10)])

        narrow_key_schema = wide_key_schema.copy()
        del narrow_key_schema[-1]["sort_order"]
        alter_table(table, schema=narrow_key_schema)

        chunk_id = get(f"{table}/@chunk_ids")[0]
        assert len(get(f"{table}/@key_columns")) < len(get(f"#{chunk_id}/@min_key"))

        in_table = f"{table}[3:4]"
        partitions = partition_tables([in_table], data_weight_per_partition=1, enable_cookies=True)
        self.check_partitions([in_table], partitions, check_cookies=True)

    @authors("ermolovd")
    def test_partition_tables_with_cookie_other_user(self):
        create_user("user1")
        create_user("user2")

        table = "//tmp/table"
        chunk_count = 6
        rows_per_chunk = 1000
        row_weight = 1000
        data_weight = self._create_table(table, chunk_count, rows_per_chunk, row_weight)

        partitions = partition_tables([table], data_weight_per_partition=data_weight // 3, enable_cookies=True, authenticated_user="user1")

        with raises_yt_error("Partition must be read by the same user who created it"):
            read_table_partition(partitions[0]["cookie"], authenticated_user="user2")

    @authors("ermolovd")
    def test_partition_tables_respects_partition_mode(self):
        table = "//tmp/table"

        create("table", table, attributes={
            "replication_factor": 1,
        })

        count = 100

        for i in range(count):
            write_table(f"<append=%true>{table}", [{"key": i}])

        data_weight = 8 * count // 10
        partition_list = partition_tables([table], partition_mode="ordered", data_weight_per_partition=data_weight, enable_cookies=True)

        all_rows = []
        for partition in partition_list:
            rows = list(read_table_partition(partition["cookie"]))
            assert rows == sorted(rows, key=lambda x: x["key"])
            all_rows += rows

        assert sorted(all_rows, key=lambda x: x["key"]) == [{"key": i} for i in range(count)]

    @authors("apollo1321")
    def test_ordered_single_table(self):
        table = "//tmp/static-table"
        chunk_count = 2
        rows_per_chunk = 1000
        row_weight = 1000
        data_weight = self._create_table(table, chunk_count, rows_per_chunk, row_weight, sorted=False)

        partitions = partition_tables([table], data_weight_per_partition=data_weight * 2, partition_mode="ordered")

        self.check_partitions([table], partitions, check_row_order=True)

    @authors("psushin")
    def test_read_ordered_dynamic_table_partition(self):
        table = "//tmp/ordered-dynamic-table"
        chunk_count = 3
        rows_per_chunk = 100
        row_weight = 500

        data_weight = self._create_table(
            table,
            chunk_count,
            rows_per_chunk,
            row_weight,
            dynamic=True,
            sorted=False,
            shard_count=4,
        )

        partitions = partition_tables(
            [table],
            data_weight_per_partition=data_weight // 2,
            partition_mode="ordered",
            enable_cookies=True
        )

        assert len(partitions) > 0
        for partition in partitions:
            assert "cookie" in partition
            assert partition["cookie"] is not None

        expected_rows = read_table(table)

        actual_rows = []
        for partition in partitions:
            partition_rows = list(read_table_partition(partition["cookie"]))
            actual_rows.extend(partition_rows)

        assert len(actual_rows) == len(expected_rows)
        assert actual_rows == expected_rows


class PartitionTablesDistributionBase(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 1

    @staticmethod
    def _create_distribution_table(table):
        chunk_count = 4
        rows_per_chunk = 2
        create("table", table, attributes={
            "schema": [{"name": "value", "type": "int64"}],
            "replication_factor": 1,
        })
        for chunk_index in range(chunk_count):
            write_table(f"<append=%true>{table}", [
                {"value": chunk_index * rows_per_chunk + row_index}
                for row_index in range(rows_per_chunk)
            ])

        assert get(f"{table}/@chunk_count") == chunk_count
        return chunk_count * rows_per_chunk

    @authors("godgiven")
    @pytest.mark.parametrize("partition_mode", ["ordered", "unordered"])
    @pytest.mark.parametrize("include_empty_ranges", [False, True])
    def test_adjusted_partition_distribution(self, partition_mode, include_empty_ranges):
        table = "//tmp/partition-distribution"
        row_count = self._create_distribution_table(table)
        max_partition_count = 4
        input_path = table
        if include_empty_ranges:
            # Empty ranges inside a chunk can still yield weighted chunk specs.
            input_path = f"{table}[#0:#{row_count},#1:#1,#3:#3,#5:#5]"
        options = {
            "partition_mode": partition_mode,
            "data_weight_per_partition": 1,
            "max_partition_count": max_partition_count,
        }
        partitions = partition_tables(
            [input_path],
            adjust_data_weight_per_partition=True,
            **options,
        )

        if include_empty_ranges:
            assert 0 < len(partitions) <= max_partition_count
        else:
            assert len(partitions) == max_partition_count
        weights = [partition["aggregate_statistics"]["data_weight"] for partition in partitions]
        assert min(weights) > 0
        assert 2 * max(weights) < sum(weights), weights

        TestPartitionTablesBase.check_partitions(
            [table],
            partitions,
            check_row_order=partition_mode == "ordered",
        )

        if not include_empty_ranges:
            with raises_yt_error("Maximum partition count exceeded"):
                partition_tables([table], adjust_data_weight_per_partition=False, **options)

    @authors("godgiven")
    @pytest.mark.parametrize("partition_mode", ["ordered", "unordered"])
    def test_adjusted_partition_empty_input(self, partition_mode):
        options = {
            "partition_mode": partition_mode,
            "data_weight_per_partition": 1,
            "max_partition_count": 4,
            "adjust_data_weight_per_partition": True,
        }
        assert partition_tables([], **options) == []

        table = "//tmp/partition-empty"
        create("table", table, attributes={"replication_factor": 1})
        assert partition_tables([table], **options) == []

        write_table(table, [{"value": 0}, {"value": 1}])
        assert partition_tables([f"{table}[#1:#1]"], **options) == []


class TestPartitionTablesDistributionNative(PartitionTablesDistributionBase):
    DRIVER_BACKEND = "native"


class TestPartitionTablesDistributionRpc(PartitionTablesDistributionBase):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1

    @authors("godgiven")
    def test_partition_distribution_dynamic_config(self):
        table = "//tmp/partition-distribution-toggle"
        self._create_distribution_table(table)
        options = {
            "data_weight_per_partition": 1,
            "max_partition_count": 4,
            "adjust_data_weight_per_partition": True,
        }

        def check_unordered_distribution(expect_skew):
            partitions = partition_tables([table], partition_mode="unordered", **options)
            assert len(partitions) == options["max_partition_count"]
            statistics = [partition["aggregate_statistics"] for partition in partitions]
            weights = [stats["data_weight"] for stats in statistics]
            assert min(weights) > 0
            if expect_skew:
                assert 2 * max(weights) > sum(weights), weights
                assert sorted(stats["row_count"] for stats in statistics) == [1, 1, 1, 5]
            else:
                assert 2 * max(weights) < sum(weights), weights
                assert sorted(stats["row_count"] for stats in statistics) == [2, 2, 2, 2]
            TestPartitionTablesBase.check_partitions([table], partitions)

        check_unordered_distribution(expect_skew=False)

        flag = "use_precomputed_input_size_in_partition_tables"
        proxy, = ls("//sys/rpc_proxies")
        orchid = f"//sys/rpc_proxies/{proxy}/orchid/cluster_connection/dynamic_config/{flag}"
        with DynamicTablesBase.RpcProxyDynamicConfig(f"/cluster_connection/{flag}", False):
            wait(lambda: not get(orchid))
            check_unordered_distribution(expect_skew=True)

            partitions = partition_tables([table], partition_mode="ordered", **options)
            assert len(partitions) <= options["max_partition_count"]
            TestPartitionTablesBase.check_partitions([table], partitions, check_row_order=True)

            for mode in ("ordered", "unordered"):
                assert partition_tables([f"{table}[#1:#1]"], partition_mode=mode, **options) == []

        wait(lambda: get(orchid))
        check_unordered_distribution(expect_skew=False)


class TestTableRowRangePartitionBudget(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 1
    DELTA_DRIVER_CONFIG = {
        "max_chunk_specs_per_table_row_range_partition_request": 5,
        "table_reader": {"max_chunks_per_fetch": 2},
    }

    @authors("achains")
    def test_chunk_spec_budget(self):
        table = "//tmp/t"
        create("table", table, attributes={
            "schema": [{"name": "value", "type": "int64"}],
            "replication_factor": 1,
        })
        rows = [{"value": i} for i in range(6)]
        for row in rows:
            write_table(f"<append=%true>{table}", [row])
        assert get(f"{table}/@chunk_count") == 6

        for paths in (
            [f"{table}[#0:#6]"],
            [f"{table}[#0:#3,#0:#3]"],
            [f"{table}[#0:#2,#4:#6,#0:#2]"],
            [f"{table}[#0:#3]", f"{table}[#0:#3]"],
            [f"{table}{{value}}[#0:#3,#0:#3]"],
        ):
            with raises_yt_error(
                "Total number of chunk specs in table partition cookies exceeds the limit"
            ):
                partition_tables(paths, enable_cookies=True)

        partitions = partition_tables([f"{table}[#0:#2,#0:#3,#3:#3]"], enable_cookies=True)
        partition_rows = [read_table_partition(part["cookie"]) for part in partitions]
        assert [sorted_dicts(part_rows) for part_rows in partition_rows] == [rows[:2], rows[:3], []]

        partitions = partition_tables([f"{table}[#4:#6,#0:#3]"], enable_cookies=True)
        assert [sorted_dicts(read_table_partition(part["cookie"])) for part in partitions] == [
            rows[4:],
            rows[:3],
        ]


class OrderedPartitionSmallChunksBase(TestPartitionTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_NODES = 3
    ENABLE_RPC_PROXY = True

    @authors("achains")
    @pytest.mark.parametrize("partition_mode", ["ordered", "unordered"])
    def test_disjoint_row_range_cookies(self, partition_mode: str) -> None:
        """Preserve input order for disjoint and empty ranges within one chunk."""
        table = "//tmp/t"
        rows = [{"value": index} for index in range(3)]
        create("table", table)
        write_table(table, rows)

        partitions = partition_tables(
            [f"{table}[#2:,#1:#1,#0]"],
            partition_mode=partition_mode,
            enable_cookies=True,
        )
        assert [part["aggregate_statistics"]["chunk_count"] for part in partitions] == [1, 0, 1]
        for partition, expected in zip(partitions, [rows[2:], [], rows[:1]]):
            assert read_table_partition(partition["cookie"]) == expected
            assert read_table(partition["table_ranges"][0]) == expected
            assert partition["aggregate_statistics"]["row_count"] == len(expected)

    @authors("achains")
    def test_ordered_row_range_cookies(self):
        table = "//tmp/t"
        other = "//tmp/u"
        rows = [{"a": i, "b": str(i)} for i in range(6)]
        create("table", table, attributes={"schema": [
            {"name": "a", "type": "int64", "sort_order": "ascending"},
            {"name": "b", "type": "string"},
        ]})
        write_table(table, rows[:3])
        write_table(f"<append=%true>{table}", rows[3:])
        create("table", other, attributes={"schema": [{"name": "c", "type": "int64"}]})
        write_table(other, [{"c": 42}])

        paths = [
            f"{table}{{a}}[#2:#5,#1:#3,#20:#20,#0]",
            other,
            f"{table}{{b}}[#4:,#1:#5,#2:#3]",
            f"{table}{{a}}[#2:#5,#0,#3:#4,#0]",
            f"{table}{{a}}[#10:,#5,#0]",
            to_yson_type(other, attributes={"ranges": []}),
        ]
        expected = [
            (0, [{"a": 2}, {"a": 3}, {"a": 4}]),
            (0, [{"a": 1}, {"a": 2}]),
            (0, []),
            (0, [{"a": 0}]),
            (1, [{"c": 42}]),
            (2, [{"b": "4"}, {"b": "5"}]),
            (2, [{"b": "1"}, {"b": "2"}, {"b": "3"}, {"b": "4"}]),
            (2, [{"b": "2"}]),
            (3, [{"a": 2}, {"a": 3}, {"a": 4}]),
            (3, [{"a": 0}]),
            (3, [{"a": 3}]),
            (3, [{"a": 0}]),
            (4, []),
            (4, [{"a": 5}]),
            (4, [{"a": 0}]),
        ]
        partitions = partition_tables(paths, partition_mode="ordered", enable_cookies=True)
        assert len(partitions) == len(expected)
        for partition, (path_index, expected_rows) in zip(partitions, expected):
            assert read_table_partition(partition["cookie"]) == expected_rows
            assert partition["aggregate_statistics"]["row_count"] == len(expected_rows)
            table_ranges = partition["table_ranges"]
            assert len(table_ranges) == len(paths)
            for index, path in enumerate(table_ranges):
                assert len(path.attributes["ranges"]) == (1 if index == path_index else 0)
            assert read_table(table_ranges[path_index]) == expected_rows

    @authors("achains")
    def test_ordered_partition_small_chunks(self):
        table = "//tmp/static-table"
        create("table", table, attributes={"replication_factor": 1})

        # Setup for wrong partiiton order, fixed in YT-27013.
        write_table(f"<append=%true>{table}", [{"a": i, "b": "x" * 1024} for i in range(150)])
        write_table(f"<append=%true>{table}", [{"a": 150 + i, "b": "x" * (30 * 1024)} for i in range(4)])
        assert get(f"{table}/@chunk_count") == 2

        partitions = partition_tables([table], data_weight_per_partition=100 * 1024, partition_mode="ordered")

        assert len(partitions) > 1
        weights = [partition["aggregate_statistics"]["data_weight"] for partition in partitions]
        assert weights != sorted(weights, reverse=True)

        self.check_partitions([table], partitions, check_row_order=True)


class TestOrderedPartitionSmallChunksNative(OrderedPartitionSmallChunksBase):
    DRIVER_BACKEND = "native"


class TestOrderedPartitionSmallChunksRpc(OrderedPartitionSmallChunksBase):
    DRIVER_BACKEND = "rpc"


class PartitionTablesRlsBase(TestPartitionTablesBase):
    ENABLE_HTTP_PROXY = True
    ENABLE_RPC_PROXY = True

    @authors("coteeq")
    def test_read_partition_rls(self):
        create_user("u")
        self._create_table("//tmp/t", chunk_count=2, rows_per_chunk=4, row_weight=1)
        yt_set("//tmp/t/@acl", [
            make_rl_ace("u", 'key_1 = "0000000001"'),
            make_rl_ace("u", 'key_1 = "0000000002"'),
        ])

        partitions = partition_tables(
            ["//tmp/t"],
            data_weight_per_partition=1,
            enable_cookies=True,
            omit_inaccessible_rows=True,
            authenticated_user="u",
        )

        collected_rows = []
        for partition in partitions:
            collected_rows.extend(read_table_partition(partition["cookie"], authenticated_user="u"))

        expected_rows = read_table("//tmp/t")
        expected_rows = [
            row
            for row in expected_rows
            if row["key_1"] in ("0000000001", "0000000002")
        ]
        assert sorted_dicts(collected_rows) == expected_rows

    @authors("coteeq")
    @pytest.mark.parametrize("optimize_for", ["scan", "lookup"])
    @pytest.mark.parametrize("path, partition_options", [
        ("//tmp/t{int}", {"data_weight_per_partition": 1}),
        ("//tmp/t{int}[#1:#6,#6:#9]", {}),
    ], ids=["by_weight", "by_row_ranges"])
    def test_read_partition_rls_authenticated_user(self, optimize_for, path, partition_options):
        users = ["val_2", "val_7", "no_matching_rows"]
        for user in users:
            create_user(user)
        create("table", "//tmp/t", attributes={
            "schema": [
                {"name": "int", "type": "int64"},
                {"name": "str", "type": "string"},
            ],
            "optimize_for": optimize_for,
            "inherit_acl": False,
            "acl": [
                make_rl_ace(users),
                make_rl_ace(users, "str = [$authenticated_user]"),
            ],
        })
        rows = [{"int": value, "str": f"val_{value}"} for value in range(10)]
        write_table("//tmp/t", rows[:5])
        write_table("<append=%true>//tmp/t", rows[5:])

        for user in users:
            partitions = partition_tables(
                [path],
                enable_cookies=True,
                omit_inaccessible_rows=True,
                authenticated_user=user,
                **partition_options,
            )
            assert len(partitions) > 1

            collected_rows = []
            for partition in partitions:
                collected_rows.extend(read_table_partition(partition["cookie"], authenticated_user=user))
            expected_rows = [
                {"int": row["int"]} for row in rows if row["str"] == user
            ]
            assert sorted_dicts(collected_rows) == sorted_dicts(expected_rows)


class TestPartitionTablesRlsNative(PartitionTablesRlsBase):
    DRIVER_BACKEND = "native"


class TestPartitionTablesRlsRpc(PartitionTablesRlsBase):
    DRIVER_BACKEND = "rpc"

    NUM_RPC_PROXIES = 1
