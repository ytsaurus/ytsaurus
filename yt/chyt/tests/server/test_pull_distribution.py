from yt_commands import (authors, create, write_table)

from base import ClickHouseTestBase, Clique, enable_sequoia, with_tablet_cell

from yt.test_helpers import assert_items_equal

import pytest


@with_tablet_cell
class TestPullDistributionMode(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 4

    CHUNKS_COUNT = 10

    STREAMS_PER_SECONDARY_QUERY = 2
    TASK_COUNT_INCREASE_FACTOR = 2.

    @classmethod
    def _get_config_patch(cls):
        return {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_input_specs_pulling": True,
                        "task_count_increase_factor": cls.TASK_COUNT_INCREASE_FACTOR,
                        "input_streams_per_secondary_query": cls.STREAMS_PER_SECONDARY_QUERY,
                    }
                }
            }
        }

    @staticmethod
    def extract_pulling_stats(clique, query_id):
        query_log_rows = clique.wait_and_get_query_log_rows(query_id)

        secondary_queries_count = 0
        pull_mode_queries_count = 0
        processed_reader_count = 0
        pull_request_count = 0

        for row in query_log_rows:
            statistics = row["chyt_query_statistics"]
            if "secondary_query_source" in statistics:
                secondary_queries_count += 1
                processed_reader_count += statistics["secondary_query_source"]["processed_reader_count"]["sum"]

            if "secondary_query_read_task_puller" in statistics:
                pull_mode_queries_count += 1
                pull_request_count += statistics["secondary_query_read_task_puller"]["do_pull_task_us"]["count"]

        return {
            "secondary_queries_count": secondary_queries_count,
            "pull_mode_queries_count": pull_mode_queries_count,
            "processed_reader_count": processed_reader_count,
            "pull_request_count": pull_request_count,
        }

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_simple_select(self, instance_count):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        for i in range(self.CHUNKS_COUNT):
            write_table(f"<append=%true>{self.tmp_path}/t", [{"a": 2 * i}, {"a": 2 * i + 1}])

        with Clique(instance_count, export_query_log=True, config_patch=self._get_config_patch()) as clique:
            query = f'select * from "{self.tmp_path}/t"'
            result = clique.make_query(query, full_response=True)
            assert_items_equal(result.json()["data"], [{"a": i} for i in range(2 * self.CHUNKS_COUNT)])

            pulling_stats = self.extract_pulling_stats(
                clique,
                result.headers["X-ClickHouse-Query-Id"]
            )
            tasks_count = instance_count * self.STREAMS_PER_SECONDARY_QUERY * self.TASK_COUNT_INCREASE_FACTOR
            assert pulling_stats['processed_reader_count'] == tasks_count
            assert pulling_stats['pull_request_count'] >= tasks_count

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_sorted_join(self, instance_count):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64", "sort_order": "ascending"}]})
        for chunk_index in range(self.CHUNKS_COUNT):
            row = [{"a": i} for i in range(self.CHUNKS_COUNT * chunk_index, self.CHUNKS_COUNT * (chunk_index + 1))]
            write_table(f"<append=%true>{self.tmp_path}/t1", row)

        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64", "sort_order": "ascending"},
                    {"name": "b", "type": "string"}
                ]
            }
        )

        str_size = 1000
        for chunk_index in range(self.CHUNKS_COUNT):
            row = [{"a": i, "b": "a" * str_size} for i in range(self.CHUNKS_COUNT * chunk_index, self.CHUNKS_COUNT * (chunk_index + 1), 2)]
            write_table(f"<append=%true>{self.tmp_path}/t2", row)

        with Clique(instance_count, export_query_log=True, config_patch=self._get_config_patch()) as clique:
            query = f'select * from "{self.tmp_path}/t1" t1 inner join "{self.tmp_path}/t2" t2 using a order by a'
            result = clique.make_query(query, full_response=True)
            assert_items_equal(result.json()["data"], [{"a": i, "b": "a" * str_size} for i in range(0, self.CHUNKS_COUNT * self.CHUNKS_COUNT, 2)])

            pulling_stats = self.extract_pulling_stats(
                clique,
                result.headers["X-ClickHouse-Query-Id"])

            tasks_count = instance_count * self.STREAMS_PER_SECONDARY_QUERY * self.TASK_COUNT_INCREASE_FACTOR
            # It is necessary to multiply by two,
            # because in one task there will be two readers for each of the tables
            assert pulling_stats['processed_reader_count'] == 2 * (tasks_count + 1)
            assert pulling_stats['pull_request_count'] >= tasks_count

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_concat_tables(self, instance_count):
        create("map_node", f"{self.tmp_path}/test_dir")
        for table_index in range(1, 5):
            create(
                "table",
                f"{self.tmp_path}/test_dir/table_" + str(table_index),
                attributes={"schema": [{"name": "i", "type": "int64"}]},
                )
            for chunk_index in range(self.CHUNKS_COUNT):
                write_table(f"<append=%true>{self.tmp_path}/test_dir/table_" + str(table_index), [{"i": self.CHUNKS_COUNT * (table_index - 1) + chunk_index}])
        with Clique(instance_count, export_query_log=True, config_patch=self._get_config_patch()) as clique:
            result = clique.make_query(
                f"select * from concatYtTablesRange('{self.tmp_path}/test_dir', 'table_1', 'table_4') order by i",
                full_response=True
            )
            assert result.json()['data'] == [{"i": i} for i in range(4 * self.CHUNKS_COUNT)]

            pulling_stats = self.extract_pulling_stats(
                clique,
                result.headers["X-ClickHouse-Query-Id"])

            assert pulling_stats["pull_mode_queries_count"] == instance_count

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_global_join(self, instance_count):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64"}]})
        for i in range(self.CHUNKS_COUNT):
            write_table(f"<append=%true>{self.tmp_path}/t1", [{"a": 2 * i}, {"a": 2 * i + 1}])
        create("table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "a", "type": "int64"}]})
        for i in range(self.CHUNKS_COUNT):
            write_table(f"<append=%true>{self.tmp_path}/t2", [{"a": 2 * i}])

        with Clique(instance_count, export_query_log=True, config_patch=self._get_config_patch()) as clique:
            query = f'select * from "{self.tmp_path}/t1" t1 global join "{self.tmp_path}/t2" t2 using a'
            result = clique.make_query(query, full_response=True)
            assert_items_equal(
                result.json()["data"],
                [{"a": 2 * i} for i in range(self.CHUNKS_COUNT)],
            )

            pulling_stats = self.extract_pulling_stats(
                clique,
                result.headers["X-ClickHouse-Query-Id"])

            # Right table will be read by separate secondary queries using pull mode
            assert pulling_stats["secondary_queries_count"] == 2 * instance_count
            assert pulling_stats["pull_mode_queries_count"] == 2 * instance_count

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_filter_joined_subquery(self, instance_count):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [{"name": "a", "type": "int64", "sort_order": "ascending"}]})
        write_table(f"{self.tmp_path}/t1", [
            {"a": 1},
            {"a": 3},
        ])
        write_table(f"<append=%true>{self.tmp_path}/t1", [
            {"a": 13},
            {"a": 17},
        ])
        # Enlarge table to get enough tasks count.
        for chunk_index in range(2, self.CHUNKS_COUNT):
            write_table(f"<append=%true>{self.tmp_path}/t1", [{"a": 20 + chunk_index}])

        create("table", f"{self.tmp_path}/t2", attributes={"schema": [{"name": "b", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t2", [
            {"b": 1},
            {"b": 2},
            {"b": 3},
        ])
        write_table(f"<append=%true>{self.tmp_path}/t2", [
            {"b": 13},
            {"b": 15},
            {"b": 17},
        ])
        # Enlarge table to get enough tasks count.
        for chunk_index in range(2, self.CHUNKS_COUNT):
            write_table(f"<append=%true>{self.tmp_path}/t2", [{"b": 0}])

        with Clique(instance_count, export_query_log=True, config_patch=self._get_config_patch()) as clique:
            query = f'''
                select * from "{self.tmp_path}/t1" t1 right join (select * from "{self.tmp_path}/t2") t2 on t1.a = t2.b order by b
            '''
            result = clique.make_query(query, full_response=True)
            assert result.json()["data"] == [{"a": None, "b": 0} for i in range(2, self.CHUNKS_COUNT)] + [
                {"a": 1, "b": 1},
                {"a": None, "b": 2},
                {"a": 3, "b": 3},
                {"a": 13, "b": 13},
                {"a": None, "b": 15},
                {"a": 17, "b": 17},
            ]

            pulling_stats = self.extract_pulling_stats(
                clique,
                result.headers["X-ClickHouse-Query-Id"])

            # By default CHYT distributes only global and sorted joins.
            # That is why join will be executed on coordinator.
            # Separate tables will be read using pull mode.
            assert pulling_stats["secondary_queries_count"] == 2 * instance_count
            assert pulling_stats["pull_mode_queries_count"] == 2 * instance_count

    @authors("buyval01")
    def test_join_key_filtering_disables_pull(self):
        path = f"{self.tmp_path}/t"
        create("table", path, attributes={
            "schema": [{"name": "a", "type": "int64", "required": True, "sort_order": "ascending"}],
        })
        write_table(path, [{"a": 0}])

        with Clique(1, export_query_log=True, config_patch=self._get_config_patch()) as clique:
            result = clique.make_query(
                f"""
                    select lhs.a as a from `{path}` as lhs
                    inner join (select toInt64(number) as a from numbers(1)) as rhs on lhs.a = rhs.a
                """,
                settings={
                    "chyt.execution.distribute_only_global_and_sorted_join": 0,
                    "chyt.execution.filter_joined_subquery_by_sort_key": 1,
                },
                full_response=True,
            )
            assert result.json()["data"] == [{"a": 0}]

            query_id = result.headers["X-ClickHouse-Query-Id"]
            initial_row, secondary_row = clique.wait_and_get_query_log_rows(query_id)
            runtime_variables = initial_row["chyt_query_runtime_variables"]
            assert runtime_variables["joined_by_key_columns"]
            # With one input slice this variable records pull eligibility.
            assert not runtime_variables["use_input_specs_pulling"]
            statistics = secondary_row["chyt_query_statistics"]
            assert "secondary_query_source" in statistics
            assert "secondary_query_read_task_puller" not in statistics

    @authors("ivanzhukov", "buyval01")
    def test_subquery_with_url(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "id", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"id": 1}])

        with Clique(1, export_query_log=True, config_patch=self._get_config_patch()) as clique:
            table_url = self._get_proxy_address() + f"/api/v3/read_table?path={self.tmp_path}/t&output_format=json"

            # The clique speclet orders 4 tasks per secondary query.
            # The table is too small and has only one block with one row, which gives only one task.
            # So regardless of specs pulling being enabled, the query will be executed in push mode.
            query = f'''
                select * from "{self.tmp_path}/t" where id in (select id from url('{table_url}', 'JSONEachRow', 'id Int64'))
            '''
            assert clique.make_query(query) == [{"id": 1}]


@enable_sequoia
class TestPullDistributionModeSequoia(TestPullDistributionMode):
    pass
