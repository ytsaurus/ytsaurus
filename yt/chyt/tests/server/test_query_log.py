from base import ClickHouseTestBase, Clique, enable_sequoia, with_tablet_cell

from yt_commands import (authors, abort_transaction, create, exists, lock, read_table, start_transaction,
                         sync_unmount_table, unmount_table, get, alter_table, write_table,
                         print_debug, raises_yt_error, update_nodes_dynamic_config)

import yt_error_codes

from yt.common import YtError, wait, update

import yt.yson as yson

from contextlib import ExitStack
from pathlib import Path
import time

import pytest


class TestQueryLog(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 3

    @staticmethod
    def _get_query_log_patch(root_dir=None, max_rows_to_keep=None, log_queries=True):
        return {
            "clickhouse": {
                "settings": {
                    "log_queries": log_queries,
                },
            },
            "yt": {
                "system_log_table_exporters": {
                    "cypress_root_directory": root_dir or "",
                    "default": {
                        "enabled": root_dir is not None,
                        "max_rows_to_keep": max_rows_to_keep or 100000,
                        "create_table_tablet_count": 1,
                    },
                },
            },
        }

    @authors("ivanzhukov", "dakovalkov")
    def test_query_log_rotation(self):
        with Clique(1, config_patch=self._get_query_log_patch(max_rows_to_keep=10)) as clique:
            for i in range(11):
                query_id = clique.make_query("select queryID() as query_id")[0]["query_id"]

                wait(lambda: {"query_id": query_id} in clique.make_query("select query_id from system.query_log"))

                log_size = len(clique.make_query("select query_id from system.query_log"))
                assert 0 < log_size and log_size <= 10

    @with_tablet_cell
    @authors("ivanzhukov", "dakovalkov")
    def test_query_log_exporter_simple(self):
        root_dir = f"{self.tmp_path}/exporter"

        with Clique(1, config_patch=self._get_query_log_patch(root_dir, log_queries=False)) as clique:
            wait(lambda: any(
                "Failed to prepare Cypress table during startup" in log.read_text()
                for log in Path(clique.log_root).glob("*.log")
            ))
            table_path = root_dir + "/query_log/0"
            assert not exists(table_path)
            create("map_node", root_dir)

            query_id = clique.make_query(
                "select queryID() as query_id", settings={"log_queries": 1},
            )[0]["query_id"]
            wait(lambda: exists(table_path))
            wait(lambda: get(table_path + "/@tablet_state") == "mounted")
            wait(lambda: {"query_id": query_id} in read_table(table_path + "{query_id}"))

    @with_tablet_cell
    @authors("buyval01")
    def test_query_log_exporter_unmounting(self):
        root_dir = f"{self.tmp_path}/exporter"
        create("map_node", root_dir)
        table_path = root_dir + "/query_log/0"
        patch = self._get_query_log_patch(root_dir, log_queries=False)

        with ExitStack() as stack:
            try:
                update_nodes_dynamic_config({"tablet_node": {"store_flusher": {"enable": False}}})
                with Clique(1, config_patch=patch) as clique:
                    query_id = clique.make_query(
                        "select queryID() as query_id", settings={"log_queries": 1},
                    )[0]["query_id"]
                    wait(lambda: exists(table_path))
                    wait(lambda: get(table_path + "/@tablet_state") == "mounted")
                    wait(lambda: {"query_id": query_id} in read_table(table_path + "{query_id}"))

                unmount_table(table_path)
                wait(lambda: get(table_path + "/@tablets/0/state") == "unmounting")

                clique = stack.enter_context(Clique(1, config_patch=patch))
                query_id = clique.make_query(
                    "select queryID() as query_id", settings={"log_queries": 1},
                )[0]["query_id"]
                mount_retries = clique.get_profiler().counter(
                    "system_log_table_exporter/mount_retry_count",
                    tags={"table_name": "query_log"},
                )
                wait(lambda: mount_retries.get(default=0) > 0)
                assert get(table_path + "/@tablets/0/state") == "unmounting"
            finally:
                update_nodes_dynamic_config({"tablet_node": {"store_flusher": {"enable": True}}})

            wait(lambda: get(table_path + "/@tablet_state") == "mounted")
            wait(lambda: {"query_id": query_id} in read_table(table_path + "{query_id}"))

    @with_tablet_cell
    @authors("ivanzhukov", "dakovalkov")
    @pytest.mark.timeout(120)
    def test_change_log_version(self):
        root_dir = f"{self.tmp_path}/exporter"
        create("map_node", root_dir)

        table_path_0 = root_dir + "/query_log/0"
        table_path_1 = root_dir + "/query_log/1"
        table_path_2 = root_dir + "/query_log/2"

        patch = self._get_query_log_patch(root_dir)

        with Clique(1, config_patch=patch) as clique:
            clique.make_query("select 1")
            wait(lambda: exists(table_path_0))

        sync_unmount_table(table_path_0)

        with Clique(1, config_patch=patch) as clique:
            clique.make_query("select 1")
            wait(lambda: get(table_path_0 + "/@tablet_state") == "mounted")

        assert not exists(table_path_1)

        sync_unmount_table(table_path_0)
        schema = get(table_path_0 + "/@schema")
        schema.append({"name": "new_super_puper_column", "type": "string"})
        alter_table(table_path_0, schema=schema)

        with Clique(1, config_patch=patch) as clique:
            clique.make_query("select 1")
            wait(lambda: exists(table_path_1))

        assert not exists(table_path_2)

        patch = update(
            patch,
            {
                "yt": {
                    "system_log_table_exporters": {
                        "default": {
                            "create_table_tablet_count": 2,
                        },
                    },
                },
            }
        )
        with Clique(1, config_patch=patch) as clique:
            clique.make_query("select 1")
            wait(lambda: exists(table_path_2))
            assert get(table_path_2 + "/@tablet_count") == 2

    @with_tablet_cell
    @authors("ivanzhukov", "dakovalkov")
    def test_log_table_extender(self):
        root_dir = f"{self.tmp_path}/exporter"
        create("map_node", root_dir)

        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 1}])

        with Clique(1, config_patch=self._get_query_log_patch(root_dir)) as clique:
            query_id = clique.make_query(f"select initialQueryID() as query_id, a from `{self.tmp_path}/t`")[0]["query_id"]

            table_path = root_dir + "/query_log/0"
            wait(lambda: exists(table_path))
            wait(lambda: len(read_table(table_path)) > 0)

            row = read_table(table_path)[0]
            assert len(row["chyt_version"]) > 0
            assert row["chyt_instance_cookie"] == 0

            def match(row, fields):
                for key, value in fields.items():
                    if key not in row or row[key] != value:
                        return False
                return True

            initial_query_fields = {"query_id": query_id, "type": "QueryFinish"}
            secondary_query_fields = {"initial_query_id": query_id, "type": "QueryFinish", "is_initial_query": 0}

            wait(lambda: len([r for r in read_table(table_path) if match(r, initial_query_fields)]) == 1)
            wait(lambda: len([r for r in read_table(table_path) if match(r, secondary_query_fields)]) == 1)

            initial_query_entry = [r for r in read_table(table_path) if match(r, initial_query_fields)][0]
            secondary_query_entry = [r for r in read_table(table_path) if match(r, secondary_query_fields)][0]

            print_debug(initial_query_entry)
            print_debug(secondary_query_entry)

            assert secondary_query_entry["chyt_secondary_query_ids"] == []
            assert initial_query_entry["chyt_secondary_query_ids"] == [secondary_query_entry["query_id"]]

            assert 'storage_distributor' in initial_query_entry["chyt_query_statistics"]
            assert 'storage_subquery' not in initial_query_entry["chyt_query_statistics"]
            assert 'secondary_query_source' not in initial_query_entry["chyt_query_statistics"]

            assert 'storage_distributor' not in secondary_query_entry["chyt_query_statistics"]
            assert 'storage_subquery' in secondary_query_entry["chyt_query_statistics"]
            assert 'secondary_query_source' in secondary_query_entry["chyt_query_statistics"]

    @with_tablet_cell
    @authors("ivanzhukov", "a-dyu")
    def test_http_header_logs(self):
        root_dir = f"{self.tmp_path}/exporter"
        create("map_node", root_dir)
        patch = self._get_query_log_patch(root_dir)
        patch["yt"]["http_header_blacklist"] = "authentication|x-clickhouse-user"

        def make_query_and_get_loged_query_headers(patch):
            with Clique(1, config_patch=patch) as clique:
                query_id = clique.make_query(
                    "select queryID() as query_id",
                    headers={
                        "Authentication": "some value",
                        "X-Clickhouse-User": "some value",
                        "Allowed-Header": "some value",
                    },
                )[0]["query_id"]
                table_path = root_dir + "/query_log/0"
                wait(lambda: exists(table_path))

                def match(row):
                    return row["query_id"] == query_id and row["type"] == "QueryFinish"

                wait(lambda: len([r for r in read_table(table_path) if match(r)]) > 0)

                row = [r for r in read_table(table_path) if match(r)][0]
                query_headers = row["http_headers"]
                return query_headers

        def get_headers(query_headers, expected_header):
            for [header, value] in query_headers:
                if header == expected_header:
                    return value
            return None

        query_headers = make_query_and_get_loged_query_headers(patch)
        assert get_headers(query_headers, "Authentication") is None
        assert get_headers(query_headers, "X-Clickhouse-User") is None
        assert get_headers(query_headers, "Allowed-Header") is None
        patch["yt"]["enable_http_header_log"] = True
        query_headers = make_query_and_get_loged_query_headers(patch)
        assert get_headers(query_headers, "Authentication") is None
        assert get_headers(query_headers, "X-Clickhouse-User") is None
        assert get_headers(query_headers, "Allowed-Header") == "some value"

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_multiple_instances(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 1}])
        write_table(f"<append=%true>{self.tmp_path}/t", [{"a": 2}])

        root_dir = f"{self.tmp_path}/exporter"
        create("map_node", root_dir)

        with Clique(2, config_patch=self._get_query_log_patch(root_dir, log_queries=False)) as clique:
            table_path = root_dir + "/query_log/0"
            wait(lambda: exists(table_path))
            wait(lambda: get(table_path + "/@tablet_state") == "mounted")
            assert not read_table(table_path)

            def try_unmount():
                try:
                    unmount_table(table_path)
                except YtError as error:
                    state_error = error.find_matching_error(code=yt_error_codes.InvalidTabletState)
                    if state_error is None or "current_mount_transaction_id" not in state_error.attributes:
                        raise
                    return False
                return True

            wait(try_unmount, error_message="Query log table remained locked by a mount transaction")

            result = clique.make_query(
                f'select a from "{self.tmp_path}/t" order by a',
                settings={"log_queries": 1},
                full_response=True,
            )
            assert result.json()["data"] == [{"a": 1}, {"a": 2}]

            query_id = result.headers["X-ClickHouse-Query-Id"]

            def match(row, fields, is_initial):
                fields["is_initial_query"] = is_initial
                for key, value in fields.items():
                    if key not in row or row[key] != value:
                        return False
                return True
            filter = {"initial_query_id": query_id, "type": "QueryFinish"}

            wait(lambda: len([r for r in read_table(table_path) if match(r, filter, 0)]) == 2)

            query_log_rows = read_table(table_path)
            assert len([r for r in query_log_rows if match(r, filter, 1)]) == 1
            assert len([r for r in query_log_rows if match(r, filter, 0)]) == 2

    @with_tablet_cell
    @authors("ivanzhukov", "denmogielevec")
    def test_failed_statistics(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 1}])
        with Clique(1, export_query_log=True) as clique:
            settings = {
                "chyt.testing.throw_exception_in_subquery": 1
            }
            with raises_yt_error("Testing exception in subquery"):
                clique.make_query(f"select * from `{self.tmp_path}/t`", settings=settings)

            def match(row):
                return row["type"] == "ExceptionWhileProcessing"

            wait(lambda: exists(clique.query_log_table_path))
            wait(lambda: len([r for r in read_table(clique.query_log_table_path) if match(r)]) > 0)
            rows = [r for r in read_table(clique.query_log_table_path) if match(r)]

            for row in rows:
                assert yson.dumps(row["chyt_query_statistics"]) != b'#'

    @with_tablet_cell
    @authors("ivanzhukov", "denmogielevec")
    def test_output_tables(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 1}])
        with Clique(1, export_query_log=True) as clique:
            result = clique.make_query(f"INSERT INTO `{self.tmp_path}/t` (a) VALUES (42)", full_response=True)
            query_id = result.headers["X-ClickHouse-Query-Id"]
            rows = clique.wait_and_get_query_log_rows(query_id, include_secondary_queries=False)
            for row in rows:
                assert row["chyt_query_runtime_variables"]["output_table"] == f'YT.`{self.tmp_path}/t`'

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_secondary_query_runtime_variables(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"a": 1}])
        with Clique(1, export_query_log=True) as clique:
            result = clique.make_query(f'select * from "{self.tmp_path}/t"', full_response=True)
            assert result.json()["data"] == [{"a": 1}]

            query_id = result.headers["X-ClickHouse-Query-Id"]

            log_rows = clique.wait_and_get_query_log_rows(query_id)
            secondary_rows = [row for row in log_rows if row['is_initial_query'] == 0]
            assert len(secondary_rows) == 1
            changed_settings = dict(secondary_rows[0]["Settings"])
            assert "limit" not in changed_settings
            assert "offset" not in changed_settings

            expected_values = {
                'distribution_operands': f'[{self.tmp_path}/t]',
                'query_processing_stage': 'Complete',
            }
            for key, value in expected_values.items():
                assert key in secondary_rows[0]['chyt_query_runtime_variables']
                assert secondary_rows[0]['chyt_query_runtime_variables'][key] == value

    @with_tablet_cell
    @authors("buyval01")
    def test_worker_applies_nested_profile_offset_once(self):
        path = f"{self.tmp_path}/t"
        create("table", path, attributes={"schema": [{"name": "a", "type": "int64"}]})
        write_table(path, [{"a": i} for i in range(4)])

        config_patch = {"clickhouse": {"users": {"profiles": {"nested_pagination": {"offset": 1}}}}}
        with Clique(1, export_query_log=True, config_patch=config_patch) as clique:
            result = clique.make_query(
                f'SELECT a FROM "{path}" WHERE a IN ('
                "SELECT toInt64(number) FROM (SELECT number FROM numbers(4) ORDER BY number LIMIT 4) "
                "SETTINGS profile = 'nested_pagination') ORDER BY a",
                full_response=True,
            )
            assert result.json()["data"] == [{"a": 1}, {"a": 2}, {"a": 3}]

            rows = clique.wait_and_get_query_log_rows(result.headers["X-ClickHouse-Query-Id"])
            worker_queries = [row["query"] for row in rows if not row["is_initial_query"]]
            assert worker_queries
            for query in worker_queries:
                assert "nested_pagination" in query

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_log_table_is_created_by_leader(self):
        clique = Clique(
            1,
            export_query_log=True,
            config_patch={"clickhouse": {"settings": {"log_queries": False}}},
        )

        create("map_node", clique.election_lock_path)
        tx = start_transaction(timeout=180000)
        lock(clique.election_lock_path, mode="exclusive", tx=tx)

        with clique:
            # The foreign transaction prevents this instance from becoming a leader.
            time.sleep(3)
            assert clique.get_leader_instance_cookie() is None
            assert not exists(clique.query_log_table_path)

            abort_transaction(tx)

            wait(lambda: clique.get_leader_instance_cookie() == 0)
            wait(lambda: exists(clique.query_log_table_path))
            wait(lambda: get(clique.query_log_table_path + "/@tablet_state") == "mounted")
            assert not read_table(clique.query_log_table_path)

            query_id = clique.make_query(
                "select queryID() as query_id", settings={"log_queries": 1},
            )[0]["query_id"]
            wait(lambda: {"query_id": query_id} in read_table(clique.query_log_table_path + "{query_id}"))

    @with_tablet_cell
    @authors("ivanzhukov", "denmogilevec")
    def test_insert_statistics(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "int64"}]})
        with Clique(1, export_query_log=True) as clique:
            query = f"insert into `{self.tmp_path}/t` (a) values (1), (2), (3), (4), (5);"
            result = clique.make_query(query, full_response=True)
            assert result.status_code == 200
            rows = clique.wait_and_get_query_log_rows(result.headers["X-ClickHouse-Query-Id"])
            for row in rows:
                assert len(row["chyt_query_statistics"]["sink_to_storage"]["chunk_columns"]) > 0
                assert len(row["chyt_query_statistics"]["sink_to_storage"]["chunk_bytes"]) > 0
                assert len(row["chyt_query_statistics"]["sink_to_storage"]["chunk_rows"]) > 0
                assert len(row["chyt_query_statistics"]["sink_to_storage"]["write_time"]) > 0
                assert len(row["chyt_query_statistics"]["sink_to_storage"]["convertation_time"]) > 0


@enable_sequoia
class TestQueryLogSequoia(TestQueryLog):
    pass
