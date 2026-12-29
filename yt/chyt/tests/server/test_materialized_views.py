from base import ClickHouseTestBase, Clique, QueryFailedError, with_tablet_cell

from helpers import get_breakpoint_node, release_breakpoint, wait_breakpoint

from yt_commands import (abort_transaction, advance_consumer, authors, create, create_user,
                         delete_rows, exists, get, get_tablet_infos, insert_rows, list_queue_consumer_registrations,
                         lock, ls, make_ace, move, raises_yt_error, read_table, remove, retry,
                         select_rows, set, start_transaction, sync_mount_table, sync_reshard_table,
                         sync_unmount_table, trim_rows, unregister_queue_consumer, wait, write_table)
from yt_queue_agent_test_base import TestQueueAgentBase as _QueueAgentTestBase

from yt.common import update
import yt.yson as yson

import pytest
import threading


class MaterializedViewsTestBase:
    SCHEMA = [
        {"name": "key", "type": "int64"},
        {"name": "value", "type": "string"},
    ]

    SELECT_MV_QUERY = "SELECT key, value FROM mv ORDER BY key"

    def _create_mv_query(self):
        return (
            f'CREATE MATERIALIZED VIEW mv TO "{self.tmp_path}/target" '
            f'AS SELECT key, value FROM "{self.tmp_path}/source"'
        )

    def _persisted_mv_statement(self):
        return (
            f"ATTACH MATERIALIZED VIEW mv TO YT.`{self.tmp_path}/target`\n"
            "(\n"
            "    `key` Nullable(Int64),\n"
            "    `value` Nullable(String)\n"
            ")\n"
            "DEFINER = root SQL SECURITY DEFINER\n"
            "AS SELECT\n"
            "    key,\n"
            "    value\n"
            f"FROM YT.`{self.tmp_path}/source`\n"
        )

    def setup_method(self, method):
        super().setup_method(method)
        create("table", f"{self.tmp_path}/source", attributes={"schema": self.SCHEMA})
        create("table", f"{self.tmp_path}/target", attributes={"schema": self.SCHEMA})

    @staticmethod
    def _statement_path(clique, database="YT", name="mv"):
        return clique.storage_artifacts_path + "/{}.{}".format(database, name)

    @staticmethod
    def _partition_offsets(partition):
        return {
            key: partition[key]
            for key in ("object_id", "next_row_index", "total_row_count")
        }

    def _make_clique(self, instance_count, *, config_patch=None, export_query_log=False, **kwargs):
        config = {}
        if not export_query_log:
            config = {"yt": {"election_manager": {
                "lock_path": f"{self.tmp_path}/leader_lock",
                "lock_acquisition_period": 300,
            }}}
        return Clique(
            instance_count,
            config_patch=update(config, config_patch or {}),
            export_query_log=export_query_log,
            **kwargs,
        )

    def _leader_transaction(self, clique):
        lock_path = clique.election_lock_path or f"{self.tmp_path}/leader_lock"
        return next((
            entry["transaction_id"]
            for entry in get(lock_path + "/@locks")
            if entry["state"] == "acquired"
        ), None)

    def _check_populate(self, source_expression, append_rows):
        initial_rows = [{"key": i, "value": str(i)} for i in range(3)]
        new_rows = [{"key": 3, "value": "3"}]
        append_rows(initial_rows)
        config_patch = {"yt": {"materialized_views": {"scan_period": 100, "max_rows_per_refresh": 1}}}
        with self._make_clique(1, config_patch=config_patch) as clique:
            transaction_id = start_transaction(timeout=60000)
            try:
                lock(f"{self.tmp_path}/target", mode="exclusive", tx=transaction_id)
                clique.make_query(
                    f'CREATE MATERIALIZED VIEW mv TO "{self.tmp_path}/target" '
                    f'AS SELECT key, value FROM {source_expression}',
                    settings={"chyt.materialized_view_populate": 1})
                view_id = get(self._statement_path(clique) + "/@id")
                progress_path = clique.materialized_views_path + "/progress/" + view_id
                partitions = get(progress_path)["partitions"]
                assert all(partition["next_row_index"] == 0 for partition in partitions)
                assert sum(partition["total_row_count"] for partition in partitions) == len(initial_rows)
                assert read_table(f"{self.tmp_path}/target") == []
            finally:
                abort_transaction(transaction_id)

            def target_rows():
                return sorted(read_table(f"{self.tmp_path}/target"), key=lambda row: row["key"])

            wait(lambda: target_rows() == initial_rows)
            append_rows(new_rows)
            wait(lambda: target_rows() == initial_rows + new_rows)
            wait(lambda: all(
                partition["next_row_index"] == partition["total_row_count"]
                for partition in get(progress_path)["partitions"]))


class ClickHouseQueueAgentTestBase(_QueueAgentTestBase):
    # NB: ClickHouseTestBase forwards test_name/run_id, which TestQueueAgentBase.setup_class does not accept.
    @classmethod
    def setup_class(cls, test_name=None, run_id=None):
        super().setup_class()


class TestMaterializedViews(MaterializedViewsTestBase, ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 4

    @authors("buyval01")
    @pytest.mark.parametrize("select, expected_error", [
        pytest.param(
            "SELECT key, value FROM {source} "
            "SETTINGS max_block_size = 1, max_rows_to_read = 1, read_overflow_mode = 'break'",
            "Limit for rows or bytes to read exceeded",
            id="read_limit",
        ),
        pytest.param(
            "SELECT DISTINCT key, value FROM {source} "
            "SETTINGS max_rows_in_distinct = 1, distinct_overflow_mode = 'break'",
            "Limit for DISTINCT exceeded",
            id="distinct_limit",
        ),
        pytest.param(
            "SELECT DISTINCT key, value FROM {source} SETTINGS profile = 'distinct_limit'",
            "Limit for DISTINCT exceeded",
            id="profile",
        ),
        pytest.param(
            "SELECT key, value FROM {source} WHERE key IN ("
            "SELECT DISTINCT toInt64(number % 3) FROM numbers(6) SETTINGS profile = 'distinct_limit')",
            "Limit for DISTINCT exceeded",
            id="nested_profile",
        ),
    ])
    def test_refresh_overflow_fails(self, select: str, expected_error: str) -> None:
        """Check that overflow leaves the target and checkpoint unchanged."""
        config_patch = {
            "yt": {"materialized_views": {"scan_period": 100, "max_rows_per_refresh": 3}},
            "clickhouse": {
                "users": {
                    "profiles": {
                        "default": {"read_overflow_mode": "break", "distinct_overflow_mode": "break"},
                        "distinct_limit": {"max_rows_in_distinct": 1, "distinct_overflow_mode": "break"},
                    },
                },
            },
        }
        with self._make_clique(1, config_patch=config_patch) as clique:
            source = f"\"{self.tmp_path}/source\""
            clique.make_query(
                f"CREATE MATERIALIZED VIEW mv TO \"{self.tmp_path}/target\" AS " + select.format(source=source)
            )
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = f"{clique.materialized_views_path}/progress/{view_id}"

            write_table(f"{self.tmp_path}/source", [{"key": i, "value": str(i)} for i in range(3)])

            wait(lambda: expected_error in get(progress_path)["partitions"][0].get("last_error", ""))
            assert get(progress_path)["partitions"][0]["next_row_index"] == 0
            assert read_table(f"{self.tmp_path}/target") == []

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("table_range", [False, True])
    def test_populate(self, table_range):
        source_path = f"{self.tmp_path}/source"
        source_expression = f'"{self.tmp_path}/source"'
        if table_range:
            create("map_node", f"{self.tmp_path}/source_directory")
            source_path = f"{self.tmp_path}/source_directory/part"
            create("table", source_path, attributes={"schema": self.SCHEMA})
            create("table", f"{self.tmp_path}/source_directory/empty", attributes={"schema": self.SCHEMA})
            source_expression = f'concatYtTablesRange("{self.tmp_path}/source_directory")'
        self._check_populate(source_expression, lambda rows: write_table("<append=%true>" + source_path, rows))

    @with_tablet_cell
    @authors("buyval01")
    def test_dynamic_target_backlog_exceeds_transaction_limit(self):
        target = f"{self.tmp_path}/target"
        create("table", target, attributes={"dynamic": True, "schema": self.SCHEMA}, force=True)
        set(target + "/@acl/end", make_ace("allow", Clique.base_config["yt"]["user"], "write"))
        sync_mount_table(target)

        row_count = 100_001
        write_table(f"{self.tmp_path}/source", [{"key": i, "value": "v"} for i in range(row_count)])
        config_patch = {"yt": {"materialized_views": {"scan_period": 100}}}
        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(self._create_mv_query(), settings={"chyt.materialized_view_populate": 1})
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            wait(lambda: get(progress_path)["partitions"][0]["next_row_index"] == row_count)
            assert get_tablet_infos(target, [0])["tablets"][0]["total_row_count"] == row_count

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_lifecycle(self):
        rows = [{"key": i, "value": str(i)} for i in range(3)]
        write_table(f"{self.tmp_path}/target", rows)

        config_patch = {"yt": {"materialized_views": {"scan_period": 100}}}
        with self._make_clique(2, config_patch=config_patch, export_query_log=True) as clique:
            instances = clique.get_active_instances()
            statement_path = self._statement_path(clique)
            progress_root = clique.materialized_views_path + "/progress"

            clique.make_query(self._create_mv_query())

            assert exists(statement_path)
            assert get(statement_path + "/@chyt_object_type") == "materialized_view"
            persisted_config = yson.loads(yson.get_bytes(get(statement_path + "/@value")))
            assert persisted_config["create_statement"] == self._persisted_mv_statement()
            assert persisted_config["source_path"] == f"{self.tmp_path}/source"
            assert persisted_config["target_path"] == f"{self.tmp_path}/target"

            view_id = get(statement_path + "/@id")
            progress_path = progress_root + "/" + view_id
            assert exists(progress_path)
            persisted_progress = get(progress_path)
            partition = persisted_progress["partitions"][0]
            assert self._partition_offsets(partition) == {
                "object_id": get(f"{self.tmp_path}/source/@id"),
                "next_row_index": 0,
                "total_row_count": 0,
            }
            assert not partition.get("last_update")
            assert partition["last_error"] == ""
            assert persisted_progress["last_error"] == ""

            for instance in instances:
                assert clique.make_direct_query(instance, self.SELECT_MV_QUERY) == rows

            assert clique.make_query("EXISTS TABLE mv") == [{"result": 1}]
            show_create = clique.make_query("SHOW CREATE TABLE mv")
            assert "CREATE MATERIALIZED VIEW" in show_create[0]["statement"]
            assert f"{self.tmp_path}/target" in show_create[0]["statement"]

            clique.make_direct_query(instances[0], "DROP TABLE mv")
            assert not exists(statement_path)
            with raises_yt_error(code=QueryFailedError):
                clique.make_direct_query(instances[1], self.SELECT_MV_QUERY)

            clique.make_query(self._create_mv_query())
            clique.make_query("DROP VIEW mv")
            assert not exists(statement_path)

            with raises_yt_error(code=QueryFailedError):
                clique.make_query("DROP TABLE no_such_mv")

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_rejections(self):
        dict_schema = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": dict_schema})
        write_table(f"{self.tmp_path}/t", [{"a": 0, "b": 1}])
        create_dictionary_query = (
            "CREATE DICTIONARY {} (`a` Int64, `b` Int64) PRIMARY KEY a "
            f"SOURCE(Yt(Path '{self.tmp_path}/t')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600)"
        )

        with self._make_clique(1) as clique:
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'CREATE MATERIALIZED VIEW mv ENGINE = YtTable() AS SELECT key, value FROM "{self.tmp_path}/source"')
            with raises_yt_error(message_pattern="does not exist"):
                clique.make_query(f'CREATE MATERIALIZED VIEW mv TO "{self.tmp_path}/no_such_target" AS SELECT key, value FROM "{self.tmp_path}/source"')

            for clause, error in [
                ("EVERY 1 SECOND DEPENDS ON other", "DEPENDS ON is not supported"),
                ("EVERY 1 SECOND SETTINGS refresh_retries = 1", "SETTINGS are not supported"),
            ]:
                with raises_yt_error(message_pattern=error):
                    clique.make_query(
                        f'CREATE MATERIALIZED VIEW mv REFRESH {clause} TO "{self.tmp_path}/target" '
                        f'AS SELECT key, value FROM "{self.tmp_path}/source"')

            # An explicit definer matching the query user is allowed.
            clique.make_query(
                f'CREATE MATERIALIZED VIEW mv TO "{self.tmp_path}/target" '
                'DEFINER = root SQL SECURITY DEFINER '
                f'AS SELECT key, value FROM "{self.tmp_path}/source"')
            with raises_yt_error(message_pattern="source table must be a YT table"):
                clique.make_query(
                    f'CREATE MATERIALIZED VIEW mv2 TO "{self.tmp_path}/target" '
                    'AS SELECT key, value FROM mv')
            clique.make_query("DROP TABLE mv")

            # Non-definer security types are rejected.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(
                    f'CREATE MATERIALIZED VIEW mv TO "{self.tmp_path}/target" '
                    'SQL SECURITY NONE '
                    f'AS SELECT key, value FROM "{self.tmp_path}/source"')

            # Setting a foreign definer is rejected by the ClickHouse SET_DEFINER access check.
            create_user("u2")
            clique.make_query("SELECT 1", user="u2")
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(
                    f'CREATE MATERIALIZED VIEW mv TO "{self.tmp_path}/target" '
                    'DEFINER = u2 SQL SECURITY DEFINER '
                    f'AS SELECT key, value FROM "{self.tmp_path}/source"')

            # Names are claimed atomically across clique object kinds.
            clique.make_query(create_dictionary_query.format("obj"))
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'CREATE MATERIALIZED VIEW obj TO "{self.tmp_path}/target" AS SELECT key, value FROM "{self.tmp_path}/source"')
            clique.make_query(self._create_mv_query())
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(create_dictionary_query.format("mv"))

        remove(f"{self.tmp_path}/source")
        sorted_schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]
        create("table", f"{self.tmp_path}/source", attributes={
            "dynamic": True,
            "schema": sorted_schema,
            "enable_dynamic_store_read": True,
        })
        sync_mount_table(f"{self.tmp_path}/source")
        with self._make_clique(1) as clique:
            with raises_yt_error(message_pattern="dynamic source must be an ordered table"):
                clique.make_query(
                    f'CREATE MATERIALIZED VIEW dynamic_mv TO "{self.tmp_path}/target" '
                    f'AS SELECT key, value FROM "{self.tmp_path}/source"')

            create("table", f"{self.tmp_path}/source_without_dynamic_store_read", attributes={
                "dynamic": True,
                "schema": self.SCHEMA,
                "enable_dynamic_store_read": False,
            })
            sync_mount_table(f"{self.tmp_path}/source_without_dynamic_store_read")
            with raises_yt_error(message_pattern="dynamic source must have enable_dynamic_store_read"):
                clique.make_query(
                    f'CREATE MATERIALIZED VIEW dynamic_mv TO "{self.tmp_path}/target" '
                    f'AS SELECT key, value FROM "{self.tmp_path}/source_without_dynamic_store_read"',
                    settings={"chyt.dynamic_table.enable_dynamic_store_read": 0})

        remove(f"{self.tmp_path}/source")
        create("table", f"{self.tmp_path}/source", attributes={"schema": self.SCHEMA})
        with self._make_clique(1, enable_object_repository=False) as clique:
            with raises_yt_error(message_pattern="Clique has no configured CypressObjectRepository"):
                clique.make_query(self._create_mv_query())

    @authors("ivanzhukov", "buyval01")
    def test_persistence(self):
        rows = [{"key": i, "value": str(i)} for i in range(2)]
        write_table(f"{self.tmp_path}/target", rows)

        test_alias = "mv_persistence_alias"
        with self._make_clique(1, alias=test_alias, remove_storage_artifacts_on_exit=False) as clique:
            clique.make_query(self._create_mv_query())

        # A new clique incarnation with the same alias picks the view up from Cypress.
        with self._make_clique(1, alias=test_alias) as clique:
            wait(lambda: clique.make_query("EXISTS TABLE mv") == [{"result": 1}])
            assert clique.make_query(self.SELECT_MV_QUERY) == rows
            assert "CREATE MATERIALIZED VIEW" in clique.make_query("SHOW CREATE TABLE mv")[0]["statement"]

    @authors("ivanzhukov", "buyval01")
    def test_broken_view_does_not_stop_background_refresh(self):
        config_patch = {"yt": {"materialized_views": {"scan_period": 100}}}
        with self._make_clique(1, config_patch=config_patch) as clique:
            create(
                "document",
                clique.storage_artifacts_path + "/YT.broken_mv",
                attributes={
                    "value": "not a materialized view statement",
                    "chyt_object_type": "materialized_view",
                })
            clique.make_query(self._create_mv_query())

            rows = [{"key": 1, "value": "new"}]
            write_table(f"{self.tmp_path}/source", rows)
            wait(lambda: read_table(f"{self.tmp_path}/target") == rows)

    @authors("ivanzhukov", "buyval01")
    def test_progress_is_reloaded(self):
        for throw_after_commit in (True, False):
            write_table(f"{self.tmp_path}/source", [])
            write_table(f"{self.tmp_path}/target", [])
            config_patch = {
                "yt": {
                    "settings": {
                        "testing": {"throw_exception_after_refresh_commit": throw_after_commit},
                    },
                    "election_manager": {"transaction_ping_period": 50},
                    "materialized_views": {"scan_period": 100},
                },
            }
            with self._make_clique(1, config_patch=config_patch) as clique:
                clique.make_query(self._create_mv_query())
                view_id = get(self._statement_path(clique) + "/@id")
                progress_path = clique.materialized_views_path + "/progress/" + view_id
                reads = clique.get_profiler_counter(
                    "clickhouse/yt/materialized_views/progress_read_count")
                refreshes = clique.get_profiler_counter(
                    "clickhouse/yt/materialized_views/refresh_count")
                wait(lambda: refreshes.get(default=0) >= 1)
                assert reads.get(default=0) == 1

                rows = [{"key": 1, "value": "new"}]
                write_table(f"{self.tmp_path}/source", rows)
                wait(lambda: read_table(f"{self.tmp_path}/target") == rows)
                if not throw_after_commit:
                    transaction_id = self._leader_transaction(clique)
                    assert transaction_id is not None
                    abort_transaction(transaction_id)
                    wait(
                        lambda: self._leader_transaction(clique) not in (None, transaction_id),
                        timeout=3)
                    refresh_count = refreshes.get(default=0)
                    wait(lambda: refreshes.get(default=0) >= refresh_count + 3)

                wait(lambda: reads.get(default=0) >= 2, timeout=10)
                read_count = reads.get(default=0)
                if throw_after_commit:
                    assert read_count == 2
                assert get(progress_path)["last_error"] == ""
                assert read_table(f"{self.tmp_path}/target") == rows

                refresh_count = refreshes.get(default=0)
                wait(lambda: refreshes.get(default=0) >= refresh_count + 3)
                assert reads.get(default=0) == read_count
                assert read_table(f"{self.tmp_path}/target") == rows
                transaction_id = self._leader_transaction(clique)

            abort_transaction(transaction_id)

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_background_refresh(self):
        write_table(f"{self.tmp_path}/source", [
            {"key": 0, "value": "initial-0"},
            {"key": 1, "value": "initial-1"},
        ])
        expected_rows = [
            {"key": i, "value": "new-{}".format(i)}
            for i in range(2, 6)
        ]
        config_patch = {
            "yt": {
                "settings": {
                    "testing": {
                        "materialized_view_consumer_commit_breakpoint":
                            get_breakpoint_node("refresh_progress"),
                    },
                },
                "materialized_views": {
                    "scan_period": 100,
                    "max_rows_per_refresh": 1,
                },
            },
        }

        with self._make_clique(1, config_patch=config_patch, export_query_log=True) as clique:
            clique.make_query(self._create_mv_query())
            assert clique.make_query(self.SELECT_MV_QUERY) == []

            statement_path = self._statement_path(clique)
            view_id = get(statement_path + "/@id")
            progress_root = clique.materialized_views_path + "/progress"
            progress_path = progress_root + "/" + view_id
            source_id = get(f"{self.tmp_path}/source/@id")
            partition = get(progress_path)["partitions"][0]
            assert self._partition_offsets(partition) == {
                "object_id": source_id,
                "next_row_index": 2,
                "total_row_count": 2,
            }
            assert not partition.get("last_update")
            assert partition["last_error"] == ""
            assert read_table(f"{self.tmp_path}/target") == []

            reads = clique.get_profiler_counter(
                "clickhouse/yt/materialized_views/progress_read_count")
            writes = clique.get_profiler_counter(
                "clickhouse/yt/materialized_views/progress_write_count")
            refreshes = clique.get_profiler_counter(
                "clickhouse/yt/materialized_views/refresh_count")
            transaction_starts = clique.get_profiler_counter(
                "clickhouse/yt/materialized_views/refresh_transaction_start_count")
            profiler = clique.get_profiler()
            tags = {"view": "YT.mv", "view_id": view_id}
            processed = profiler.counter(
                "clickhouse/yt/materialized_views/processed_offset_count", tags=tags)
            lag = profiler.gauge("clickhouse/yt/materialized_views/lag_offset_count", fixed_tags=tags)

            wait(lambda: refreshes.get(default=0) >= 3)
            wait(lambda: processed.get() == 0 and lag.get() == 0)
            assert reads.get(default=0) == 1
            revision = get(progress_path + "/@revision")
            refresh_count = refreshes.get(default=0)
            wait(lambda: refreshes.get(default=0) >= refresh_count + 3)
            assert get(progress_path + "/@revision") == revision
            assert reads.get(default=0) == 1
            assert writes.get(default=0) == 0
            assert transaction_starts.get(default=0) == 0

            write_table(f"<append=%true>{self.tmp_path}/source", expected_rows)
            wait_breakpoint("refresh_progress")
            try:
                wait(lambda: processed.get() == 1 and lag.get() == len(expected_rows) - 1)
            finally:
                release_breakpoint("refresh_progress")
            wait(lambda: read_table(f"{self.tmp_path}/target") == expected_rows)
            wait(lambda: processed.get() == len(expected_rows) and lag.get() == 0)

            wait(lambda: transaction_starts.get(default=0) >= len(expected_rows))
            transaction_start_count = transaction_starts.get()
            refresh_count = refreshes.get(default=0)
            wait(lambda: refreshes.get(default=0) >= refresh_count + 3)
            assert reads.get(default=0) == 1
            assert writes.get(default=0) == len(expected_rows)
            assert transaction_starts.get() == transaction_start_count

            assert ls(progress_root) == [view_id]
            assert get(progress_path + "/@type") == "document"
            progress = get(progress_path)
            partition = progress["partitions"][0]
            assert self._partition_offsets(partition) == {
                "object_id": source_id,
                "next_row_index": 6,
                "total_row_count": 6,
            }
            assert partition["last_update"]
            assert partition["last_error"] == ""

            target_id = get(f"{self.tmp_path}/target/@id")

            def get_refresh_queries():
                return {
                    row["query_id"]
                    for row in read_table(clique.query_log_table_path)
                    if row.get("type") == "QueryFinish"
                    and row.get("query_kind") == "Insert"
                    and row.get("is_initial_query") == 1
                    and target_id in row.get("query", "")
                }

            # max_rows_per_refresh is 1, so each refresh query must move 1 row.
            wait(lambda: len(get_refresh_queries()) == len(expected_rows))

            leadership_transaction_id = self._leader_transaction(clique)
            assert leadership_transaction_id is not None
            transaction_id = start_transaction(timeout=60000)
            try:
                lock_id = lock(
                    clique.election_lock_path, mode="exclusive", tx=transaction_id, waitable=True,
                )["lock_id"]
                abort_transaction(leadership_transaction_id)
                wait(lambda: get(f"#{lock_id}/@state") == "acquired")
                wait(lambda: lag.get() is None and processed.get() is None)
            finally:
                abort_transaction(transaction_id)
            wait(lambda: lag.get() == 0 and processed.get() == 0)

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("partition_limit", [0, 1, 2, 10])
    @pytest.mark.parametrize("idle_partition", [False, True])
    def test_partition_refresh_round_limit(self, partition_limit, idle_partition):
        create("map_node", f"{self.tmp_path}/source_directory")
        partition_count = 5
        source_rows = {}
        for index in range(partition_count):
            path = f"{self.tmp_path}/source_directory/{index}"
            source_id = create("table", path, attributes={"schema": self.SCHEMA})
            row = None if idle_partition and index == 0 else {"key": index, "value": str(index)}
            source_rows[source_id] = row
            if row is not None:
                write_table(path, [row])
        failed_index = int(idle_partition)
        config_patch = {
            "yt": {
                "settings": {
                    "testing": {
                        "materialized_view_consumer_commit_breakpoint": get_breakpoint_node("refresh_round"),
                        "fail_materialized_view_refresh_query_response_for_partition": failed_index,
                    },
                },
                "materialized_views": {
                    "scan_period": 100,
                    "max_partitions_per_refresh": partition_limit,
                    "max_rows_per_refresh": 1,
                },
            },
        }

        with self._make_clique(1, config_patch=config_patch) as clique:
            transaction_id = start_transaction(timeout=60000)
            try:
                lock(f"{self.tmp_path}/target", mode="exclusive", tx=transaction_id)
                clique.make_query(
                    f'CREATE MATERIALIZED VIEW mv TO "{self.tmp_path}/target" '
                    f'AS SELECT key, value FROM concatYtTablesRange("{self.tmp_path}/source_directory")',
                    settings={"chyt.materialized_view_populate": 1})
                view_id = get(self._statement_path(clique) + "/@id")
                progress_path = clique.materialized_views_path + "/progress/" + view_id
                progress = get(progress_path)
                partitions = progress["partitions"]
                partition_rows = [source_rows[partition["object_id"]] for partition in partitions]
                assert progress["next_partition_index"] == 0
                assert all(partition["next_row_index"] == 0 for partition in partitions)
                assert sum(partition["total_row_count"] for partition in partitions) == (
                    partition_count - int(idle_partition))
                assert read_table(f"{self.tmp_path}/target") == []
            finally:
                abort_transaction(transaction_id)

            wait_breakpoint("refresh_round")
            try:
                progress = get(progress_path)
                partitions = progress["partitions"]
                task_indexes = [index for index, row in enumerate(partition_rows) if row is not None]
                task_indexes = task_indexes[:partition_limit or partition_count]
                if failed_index in task_indexes:
                    assert partitions[failed_index]["last_error"]
                final_offsets = [
                    int(row is not None and index != failed_index)
                    for index, row in enumerate(partition_rows)
                ]
                first_offsets = [
                    offset if index in task_indexes else 0
                    for index, offset in enumerate(final_offsets)
                ]
                assert [partition["next_row_index"] for partition in partitions] == first_offsets
                assert progress["next_partition_index"] == (task_indexes[-1] + 1) % partition_count
                assert len(read_table(f"{self.tmp_path}/target")) == sum(first_offsets)
            finally:
                release_breakpoint("refresh_round")

            wait(lambda: [partition["next_row_index"] for partition in get(progress_path)["partitions"]]
                 == final_offsets)
            expected_rows = sorted(
                (row for row, offset in zip(partition_rows, final_offsets) if offset),
                key=lambda row: row["key"])
            assert sorted(read_table(f"{self.tmp_path}/target"), key=lambda row: row["key"]) == expected_rows

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_table_range_background_refresh(self):
        create("map_node", f"{self.tmp_path}/source_directory")
        create("table", f"{self.tmp_path}/source_directory/initial", attributes={"schema": self.SCHEMA})
        write_table(f"{self.tmp_path}/source_directory/initial", [{"key": 0, "value": "initial"}])
        test_alias = "mv_table_range_alias"

        config_patch = {
            "yt": {
                "election_manager": {
                    "lock_path": f"//sys/strawberry/chyt/{test_alias}/leader_lock",
                    "lock_acquisition_period": 300,
                    "transaction_timeout": 5000,
                    "transaction_ping_period": 1000,
                },
                "materialized_views": {
                    "scan_period": 100,
                    "max_rows_per_refresh": 1,
                    "transaction_timeout": 5000,
                },
            },
        }

        with self._make_clique(
                2,
                alias=test_alias,
                config_patch=config_patch,
                export_query_log=True,
                remove_storage_artifacts_on_exit=False) as clique:
            clique.make_query(
                f'CREATE MATERIALIZED VIEW range_mv TO "{self.tmp_path}/target" '
                "AS SELECT key, concat(value, '-processed') AS value "
                f'FROM concatYtTablesRange("{self.tmp_path}/source_directory") WHERE key != 2')

            statement_path = self._statement_path(clique, name="range_mv")
            initial_id = get(f"{self.tmp_path}/source_directory/initial/@id")

            view_id = get(statement_path + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            target_id = get(f"{self.tmp_path}/target/@id")

            def get_partitions():
                return {
                    partition["object_id"]: self._partition_offsets(partition)
                    for partition in get(progress_path)["partitions"]
                }

            def get_refresh_query_count():
                return len({
                    row["query_id"]
                    for row in read_table(clique.query_log_table_path)
                    if row.get("type") == "QueryFinish"
                    and row.get("query_kind") == "Insert"
                    and row.get("is_initial_query") == 1
                    and target_id in row.get("query", "")
                })

            assert get_partitions() == {
                initial_id: {
                    "object_id": initial_id,
                    "next_row_index": 1,
                    "total_row_count": 1,
                },
            }
            assert read_table(f"{self.tmp_path}/target") == []

            wait(lambda: exists(clique.query_log_table_path))
            wait(lambda: get(clique.query_log_table_path + "/@tablet_state") == "mounted")

            refresh_query_count = get_refresh_query_count()
            create("table", f"{self.tmp_path}/empty_part", attributes={"schema": self.SCHEMA})
            move(f"{self.tmp_path}/empty_part", f"{self.tmp_path}/source_directory/empty_part")
            empty_part_id = get(f"{self.tmp_path}/source_directory/empty_part/@id")
            wait(lambda: empty_part_id in get_partitions())
            empty_partition = next(
                partition
                for partition in get(progress_path)["partitions"]
                if partition["object_id"] == empty_part_id)
            assert self._partition_offsets(empty_partition) == {
                "object_id": empty_part_id,
                "next_row_index": 0,
                "total_row_count": 0,
            }
            assert not empty_partition.get("last_update")
            assert get_refresh_query_count() == refresh_query_count
            move(f"{self.tmp_path}/source_directory/empty_part", f"{self.tmp_path}/empty_part")
            wait(lambda: empty_part_id not in get_partitions())

            source_rows = [
                {"key": 1, "value": "new"},
                {"key": 2, "value": "filtered"},
            ]
            rows = [{"key": 1, "value": "new-processed"}]
            create("table", f"{self.tmp_path}/part", attributes={"schema": self.SCHEMA})
            write_table(f"{self.tmp_path}/part", source_rows)
            move(f"{self.tmp_path}/part", f"{self.tmp_path}/source_directory/part")
            part_id = get(f"{self.tmp_path}/source_directory/part/@id")
            wait(lambda: read_table(f"{self.tmp_path}/target") == rows)
            wait(lambda: get_refresh_query_count() == 2)
            assert get_partitions() == {
                initial_id: {
                    "object_id": initial_id,
                    "next_row_index": 1,
                    "total_row_count": 1,
                },
                part_id: {
                    "object_id": part_id,
                    "next_row_index": 2,
                    "total_row_count": 2,
                },
            }

            appended_source_rows = [{"key": 3, "value": "appended"}]
            appended_rows = [{"key": 3, "value": "appended-processed"}]
            write_table(f"<append=%true>{self.tmp_path}/source_directory/part", appended_source_rows)
            wait(lambda: read_table(f"{self.tmp_path}/target") == rows + appended_rows)
            wait(lambda: get_refresh_query_count() == 3)
            assert get_partitions()[part_id] == {
                "object_id": part_id,
                "next_row_index": 3,
                "total_row_count": 3,
            }

            move(f"{self.tmp_path}/source_directory/part", f"{self.tmp_path}/detached_part")
            wait(lambda: get_partitions().keys() == {initial_id})

            move(f"{self.tmp_path}/detached_part", f"{self.tmp_path}/source_directory/part")
            reattached_part_id = get(f"{self.tmp_path}/source_directory/part/@id")
            wait(lambda: read_table(f"{self.tmp_path}/target") == (rows + appended_rows) * 2)
            wait(lambda: get_refresh_query_count() == 6)
            assert get_partitions().keys() == {initial_id, reattached_part_id}
            assert get_partitions()[reattached_part_id] == {
                "object_id": reattached_part_id,
                "next_row_index": 3,
                "total_row_count": 3,
            }

        with self._make_clique(2, alias=test_alias, config_patch=config_patch) as clique:
            wait(lambda: clique.make_query("EXISTS TABLE range_mv") == [{"result": 1}])
            assert "concatYtTablesRange" in clique.make_query("SHOW CREATE TABLE range_mv")[0]["statement"]

            restart_rows = [{"key": 4, "value": "after-restart"}]
            create("table", f"{self.tmp_path}/after_restart", attributes={"schema": self.SCHEMA})
            write_table(f"{self.tmp_path}/after_restart", restart_rows)
            move(f"{self.tmp_path}/after_restart", f"{self.tmp_path}/source_directory/after_restart")
            wait(lambda: read_table(f"{self.tmp_path}/target") == (rows + appended_rows) * 2 + [
                {"key": 4, "value": "after-restart-processed"},
            ])

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_background_refresh_handles_source_replacement(self):
        config_patch = {
            "yt": {
                "materialized_views": {
                    "scan_period": 3000,
                },
            },
        }

        with self._make_clique(2, config_patch=config_patch, export_query_log=True) as clique:
            clique.make_query(self._create_mv_query())
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id

            remove(f"{self.tmp_path}/source")
            create("table", f"{self.tmp_path}/source", attributes={"schema": self.SCHEMA})
            source_id = get(f"{self.tmp_path}/source/@id")
            rows = [{"key": 1, "value": "new-1"}]
            write_table(f"{self.tmp_path}/source", rows)

            wait(lambda: read_table(f"{self.tmp_path}/target") == rows, timeout=10)
            progress = get(progress_path)
            assert progress["last_error"] == ""
            assert [self._partition_offsets(partition) for partition in progress["partitions"]] == [{
                "object_id": source_id,
                "next_row_index": 1,
                "total_row_count": 1,
            }]

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_background_refresh_handles_target_replacement(self):
        config_patch = {"yt": {"materialized_views": {"scan_period": 100}}}

        with self._make_clique(1, config_patch=config_patch, export_query_log=True) as clique:
            clique.make_query(self._create_mv_query())

            initial_rows = [{"key": 1, "value": "initial"}]
            write_table(f"<append=%true>{self.tmp_path}/source", initial_rows)
            wait(lambda: read_table(f"{self.tmp_path}/target") == initial_rows, timeout=10)

            old_target_id = get(f"{self.tmp_path}/target/@id")
            retry(lambda: remove(f"{self.tmp_path}/target"))
            create("table", f"{self.tmp_path}/target", attributes={"schema": self.SCHEMA})
            assert get(f"{self.tmp_path}/target/@id") != old_target_id

            new_rows = [{"key": 2, "value": "new"}]
            write_table(f"<append=%true>{self.tmp_path}/source", new_rows)
            wait(lambda: read_table(f"{self.tmp_path}/target") == new_rows, timeout=10)

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_background_refresh_lock_contention(self):
        config_patch = {"yt": {"materialized_views": {"scan_period": 1000}}}
        expected_rows = [{"key": 1, "value": "new"}]

        with self._make_clique(2, config_patch=config_patch, export_query_log=True) as clique:
            clique.make_query(self._create_mv_query())
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id

            transaction_id = start_transaction(timeout=60000)
            try:
                lock(f"{self.tmp_path}/target", mode="exclusive", tx=transaction_id)
                write_table(f"<append=%true>{self.tmp_path}/source", expected_rows)
                wait(lambda: get(progress_path)["partitions"][0]["total_row_count"] == len(expected_rows), timeout=5)

                progress = get(progress_path)
                partition = progress["partitions"][0]
                assert partition["next_row_index"] == 0
                assert partition["last_error"] == ""
                assert progress["last_error"] == ""
                assert read_table(f"{self.tmp_path}/target") == []
            finally:
                abort_transaction(transaction_id)

            wait(lambda: read_table(f"{self.tmp_path}/target") == expected_rows, timeout=10)

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_background_refresh_query_failure(self):
        int_schema = [
            {"name": "key", "type": "int64"},
            {"name": "value", "type": "int64"},
        ]
        create("map_node", f"{self.tmp_path}/source_directory")
        create("table", f"{self.tmp_path}/source_directory/good", attributes={"schema": self.SCHEMA})
        create("table", f"{self.tmp_path}/source_directory/bad", attributes={"schema": self.SCHEMA})
        create("table", f"{self.tmp_path}/int_target", attributes={"schema": int_schema})
        good_rows = [{"key": 1, "value": 42}]
        write_table(f"{self.tmp_path}/source_directory/good", [{"key": 1, "value": "42"}])
        write_table(f"{self.tmp_path}/source_directory/bad", [
            {"key": 2, "value": "not-an-integer"},
            {"key": 4, "value": "not-an-integer"},
        ])
        config_patch = {
            "yt": {
                "settings": {
                    "testing": {
                        "materialized_view_consumer_commit_breakpoint":
                            get_breakpoint_node("refresh_commit"),
                    },
                },
                "materialized_views": {
                    "scan_period": 100,
                },
            },
        }

        with self._make_clique(1, config_patch=config_patch, export_query_log=True) as clique:
            clique.make_query(
                f'CREATE MATERIALIZED VIEW mv TO "{self.tmp_path}/int_target" '
                'AS SELECT key, accurateCast(value, \'Int64\') AS value '
                f'FROM concatYtTablesRange("{self.tmp_path}/source_directory")',
                settings={"chyt.materialized_view_populate": 1})
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            good_part_id = get(f"{self.tmp_path}/source_directory/good/@id")
            bad_part_id = get(f"{self.tmp_path}/source_directory/bad/@id")
            profiler = clique.get_profiler()
            tags = {"view": "YT.mv", "view_id": view_id}
            max_partition_lag = profiler.gauge(
                "clickhouse/yt/materialized_views/max_partition_lag_offset_count", fixed_tags=tags)
            pending_partitions = profiler.gauge(
                "clickhouse/yt/materialized_views/pending_partition_count", fixed_tags=tags)
            failed_partitions = profiler.gauge(
                "clickhouse/yt/materialized_views/failed_partition_count", fixed_tags=tags)

            def wait_partition_gauges(max_lag, pending, failed):
                wait(lambda: (
                    max_partition_lag.get(), pending_partitions.get(), failed_partitions.get(),
                ) == (max_lag, pending, failed), timeout=10)

            def read_target_rows():
                return sorted(read_table(f"{self.tmp_path}/int_target"), key=lambda row: row["key"])

            wait_breakpoint("refresh_commit")
            try:
                assert read_table(f"{self.tmp_path}/int_target") == good_rows
                progress = get(progress_path)
                partitions = {partition["object_id"]: partition for partition in progress["partitions"]}
                assert progress["last_error"] == ""
                assert partitions[good_part_id]["next_row_index"] == 1
                assert partitions[good_part_id]["last_update"]
                assert partitions[good_part_id]["last_error"] == ""
                assert partitions[bad_part_id]["next_row_index"] == 0
                assert not partitions[bad_part_id].get("last_update")
                assert partitions[bad_part_id]["last_error"]
                wait_partition_gauges(max_lag=2, pending=1, failed=1)
            finally:
                release_breakpoint("refresh_commit")

            write_table(f"<append=%true>{self.tmp_path}/source_directory/good", [{"key": 3, "value": "invalid"}])
            wait(lambda: all(partition["last_error"] for partition in get(progress_path)["partitions"]), timeout=10)
            assert get(progress_path)["last_error"] == "All materialized view partitions are in a failed state"
            assert read_table(f"{self.tmp_path}/int_target") == good_rows
            wait_partition_gauges(max_lag=2, pending=2, failed=2)

            recovered_rows = [{"key": 2, "value": "43"}, {"key": 4, "value": "45"}]
            expected_rows = good_rows + [
                {"key": row["key"], "value": int(row["value"])} for row in recovered_rows
            ]
            write_table(f"{self.tmp_path}/source_directory/bad", recovered_rows)
            wait(lambda: read_target_rows() == expected_rows, timeout=10)
            progress = get(progress_path)
            partitions = {partition["object_id"]: partition for partition in progress["partitions"]}
            assert progress["last_error"] == ""
            assert partitions[bad_part_id]["next_row_index"] == len(recovered_rows)
            assert partitions[bad_part_id]["last_update"]
            assert partitions[bad_part_id]["last_error"] == ""
            assert partitions[good_part_id]["last_error"]
            wait_partition_gauges(max_lag=1, pending=1, failed=1)

            write_table(f"{self.tmp_path}/source_directory/good", [
                {"key": 1, "value": "42"},
                {"key": 3, "value": "44"},
            ])
            expected_rows += [{"key": 3, "value": 44}]
            expected_rows.sort(key=lambda row: row["key"])
            wait(lambda: read_target_rows() == expected_rows, timeout=10)
            progress = get(progress_path)
            assert progress["last_error"] == ""
            assert all(not partition["last_error"] for partition in progress["partitions"])
            wait_partition_gauges(max_lag=0, pending=0, failed=0)

    @with_tablet_cell
    @authors("ivanzhukov", "buyval01")
    def test_background_refresh_parent_transaction_abort(self):
        config_patch = {
            "yt": {
                "settings": {
                    "testing": {
                        "throw_exception_after_refresh_query": True,
                    },
                },
                "materialized_views": {
                    "scan_period": 100,
                },
            },
        }

        with self._make_clique(1, config_patch=config_patch, export_query_log=True) as clique:
            clique.make_query(self._create_mv_query())
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            target_id = get(f"{self.tmp_path}/target/@id")
            initial_last_update = get(progress_path)["partitions"][0].get("last_update")

            write_table(f"{self.tmp_path}/source", [{"key": 1, "value": "new-1"}])
            wait(
                lambda: "Testing exception after materialized view refresh query"
                in get(progress_path)["last_error"],
                ignore_exceptions=True,
                timeout=10)

            wait(
                lambda: any(
                    row.get("type") == "QueryFinish"
                    and row.get("is_initial_query") == 1
                    and target_id in row.get("query", "")
                    for row in read_table(clique.query_log_table_path)),
                ignore_exceptions=True)

            assert read_table(f"{self.tmp_path}/target") == []
            partition = get(progress_path)["partitions"][0]
            assert partition["next_row_index"] == 0
            assert partition.get("last_update") == initial_last_update

    @authors("ivanzhukov", "buyval01")
    def test_database_scoping(self):
        create("map_node", f"{self.tmp_path}/my_db")
        create("table", f"{self.tmp_path}/target2", attributes={"schema": self.SCHEMA})
        write_table(f"{self.tmp_path}/target", [{"key": 1, "value": "yt"}])
        write_table(f"{self.tmp_path}/target2", [{"key": 2, "value": "my_db"}])

        config_patch = {"yt": {"database_directories": {"my_db": f"{self.tmp_path}/my_db"}}}
        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(
                f'CREATE MATERIALIZED VIEW YT.mv TO "{self.tmp_path}/target" '
                f'AS SELECT key, value FROM "{self.tmp_path}/source"')
            clique.make_query(
                f'CREATE MATERIALIZED VIEW my_db.mv TO "{self.tmp_path}/target2" '
                f'AS SELECT key, value FROM "{self.tmp_path}/source"')

            assert exists(self._statement_path(clique, "YT"))
            assert exists(self._statement_path(clique, "my_db"))
            assert clique.make_query("SELECT key, value FROM YT.mv") == [{"key": 1, "value": "yt"}]
            assert clique.make_query("SELECT key, value FROM my_db.mv") == [{"key": 2, "value": "my_db"}]

            clique.make_query("DROP VIEW my_db.mv")
            assert exists(self._statement_path(clique, "YT"))
            assert not exists(self._statement_path(clique, "my_db"))
            assert clique.make_query("SELECT key, value FROM YT.mv") == [{"key": 1, "value": "yt"}]

    @authors("ivanzhukov", "buyval01")
    def test_drop_does_not_remove_recreated_view(self):
        create("table", f"{self.tmp_path}/target2", attributes={"schema": self.SCHEMA})

        with self._make_clique(2) as clique:
            instances = clique.get_active_instances()
            clique.make_query(self._create_mv_query())

            def replace_view():
                wait_breakpoint("drop_mv")
                clique.make_direct_query(instances[0], "DROP VIEW mv")
                clique.make_direct_query(
                    instances[0],
                    f'CREATE MATERIALIZED VIEW mv TO "{self.tmp_path}/target2" '
                    f'AS SELECT key, value FROM "{self.tmp_path}/source"')
                release_breakpoint("drop_mv")

            thread = threading.Thread(target=replace_view)
            thread.start()

            with raises_yt_error(code=QueryFailedError):
                clique.make_direct_query(
                    instances[1],
                    "DROP VIEW mv",
                    settings={"chyt.testing.drop_table_breakpoint": get_breakpoint_node("drop_mv")})

            thread.join()

            statement_path = self._statement_path(clique)
            assert exists(statement_path)
            persisted_config = yson.loads(yson.get_bytes(get(statement_path + "/@value")))
            assert persisted_config["target_path"] == f"{self.tmp_path}/target2"


class TestRefreshableMaterializedViews(MaterializedViewsTestBase, ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 2

    @authors("buyval01")
    def test_full_refresh(self):
        source = f"{self.tmp_path}/source"
        target = f"{self.tmp_path}/target"

        old_rows = [{"key": 0, "value": "old"}]
        initial_rows = [{"key": 1, "value": "initial"}]
        replacement_rows = [{"key": 2, "value": "new"}, {"key": 3, "value": "newer"}]
        write_table(target, old_rows)
        write_table(source, initial_rows)
        config_patch = {
            "yt": {
                "materialized_views": {"scan_period": 100, "max_rows_per_refresh": 1},
                "table_attribute_cache": {
                    "expire_after_access_time": 600000,
                    "expire_after_successful_update_time": 600000,
                    "refresh_time": 300000,
                },
            },
        }
        with self._make_clique(2, config_patch=config_patch) as clique:
            instances = clique.get_active_instances()
            select_target = f'SELECT key, value FROM "{target}" ORDER BY key'
            for instance in instances:
                assert clique.make_direct_query(instance, select_target) == old_rows

            transaction_id = start_transaction(timeout=60000)
            try:
                lock(target, mode="exclusive", tx=transaction_id)
                clique.make_query(
                    "CREATE MATERIALIZED VIEW mv "
                    "REFRESH EVERY 2 SECOND OFFSET 1 SECOND RANDOMIZE FOR 1 SECOND "
                    f'TO "{target}" AS SELECT key, value FROM "{source}"')
                statement_path = self._statement_path(clique)
                view_id = get(statement_path + "/@id")
                progress_path = clique.materialized_views_path + "/progress/" + view_id
                assert not get(progress_path).get("last_completed_timeslot")
                assert read_table(target) == old_rows
            finally:
                abort_transaction(transaction_id)

            persisted_config = yson.loads(yson.get_bytes(get(statement_path + "/@value")))
            assert persisted_config["source_type"] == "query"
            wait(lambda: read_table(target) == initial_rows)
            progress = get(progress_path)
            assert progress["last_completed_timeslot"]
            assert progress["next_refresh_time"] > progress["last_completed_timeslot"]

            write_table(source, replacement_rows)
            for instance in instances:
                wait(lambda: clique.make_direct_query(instance, select_target) == replacement_rows)
            wait(lambda: clique.make_query(self.SELECT_MV_QUERY) == replacement_rows)

            write_table(source, [])
            wait(lambda: read_table(target) == [])

    @authors("buyval01")
    def test_full_refresh_query(self):
        source = f"{self.tmp_path}/source"
        other = f"{self.tmp_path}/other"
        target = f"{self.tmp_path}/target"

        write_table(source, [{"key": 1, "value": "a"}, {"key": 2, "value": "a"}])
        create("table", other, attributes={"schema": self.SCHEMA})
        write_table(other, [{"key": 1, "value": "b"}, {"key": 2, "value": "b"}])
        config_patch = {
            "yt": {"materialized_views": {"scan_period": 100, "max_rows_per_refresh": 1}},
            "clickhouse": {"settings": {"max_insert_threads": 4}},
        }
        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(
                f'CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 SECOND TO "{target}" AS '
                'SELECT sum(s.key) AS key, any(o.value) AS value '
                f'FROM (SELECT * FROM "{source}") s '
                f'INNER JOIN (SELECT * FROM "{other}") o ON s.key = o.key')
            wait(lambda: read_table(target) == [{"key": 3, "value": "b"}])
            write_table(other, [{"key": 1, "value": "c"}])
            wait(lambda: read_table(target) == [{"key": 1, "value": "c"}])

    @authors("buyval01")
    def test_full_refresh_append(self):
        target = f"{self.tmp_path}/target"

        config_patch = {"yt": {"materialized_views": {"scan_period": 100}}}
        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(
                f'CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 SECOND APPEND TO "{target}" AS '
                "SELECT toInt64(1) AS key, 'a' AS value "
                "UNION ALL SELECT toInt64(2) AS key, 'b' AS value")
            wait(lambda: len(read_table(target)) >= 4)
            rows = read_table(target)
            assert rows.count({"key": 1, "value": "a"}) == rows.count({"key": 2, "value": "b"})

    @authors("buyval01")
    def test_full_refresh_rollback_and_restart(self):
        target = f"{self.tmp_path}/target"
        source = f"{self.tmp_path}/source"
        canary = f"{self.tmp_path}/canary"

        old_rows = [{"key": 0, "value": "old"}]
        new_rows = [{"key": 1, "value": "new"}]
        write_table(target, old_rows)
        write_table(source, new_rows)
        config_patch = {
            "yt": {
                "materialized_views": {"scan_period": 100, "transaction_timeout": 5000},
                "settings": {"testing": {"throw_exception_after_refresh_query": True}},
            },
        }
        alias = "full_refresh_restart"
        config_patch["yt"]["election_manager"] = {
            "transaction_timeout": 5000,
            "transaction_ping_period": 1000,
        }
        with self._make_clique(
                1,
                alias=alias,
                config_patch=config_patch,
                remove_storage_artifacts_on_exit=False) as clique:
            clique.make_query(
                f'CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 DAY TO "{target}" '
                f'AS SELECT key, value FROM "{source}"')
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            wait(lambda: "Testing exception after materialized view refresh query" in
                 get(progress_path)["last_error"])
            assert read_table(target) == old_rows
            assert not get(progress_path).get("last_completed_timeslot")
            assert not get(progress_path).get("next_refresh_time")

        config_patch["yt"]["settings"]["testing"]["throw_exception_after_refresh_query"] = False
        with self._make_clique(
                1,
                alias=alias,
                config_patch=config_patch,
                remove_storage_artifacts_on_exit=False) as clique:
            wait(lambda: read_table(target) == new_rows)
            progress = get(progress_path)
            assert not progress["last_error"]
            assert progress["next_refresh_time"] > progress["last_completed_timeslot"]

        with self._make_clique(1, alias=alias, config_patch=config_patch) as clique:
            assert clique.make_query(self.SELECT_MV_QUERY) == new_rows
            assert get(progress_path) == progress
            create("table", canary, attributes={"schema": self.SCHEMA})
            clique.make_query(
                f'CREATE MATERIALIZED VIEW canary REFRESH AFTER 1 DAY TO "{canary}" '
                f'AS SELECT key, value FROM "{source}"')
            wait(lambda: read_table(canary) == new_rows)
            assert read_table(target) == new_rows
            assert get(progress_path) == progress

    @authors("buyval01")
    def test_full_refresh_query_failure(self):
        source = f"{self.tmp_path}/source"
        target = f"{self.tmp_path}/target"

        write_table(source, [{"key": 0, "value": "1"}])
        config_patch = {"yt": {"materialized_views": {"scan_period": 100}}}
        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(
                f'CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 SECOND TO "{target}" '
                f"AS SELECT accurateCast(value, 'Int64') AS key, value FROM \"{source}\"")
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            wait(lambda: read_table(target) == [{"key": 1, "value": "1"}])
            write_table(source, [{"key": 0, "value": "invalid"}])
            wait(lambda: bool(get(progress_path)["last_error"]))
            assert read_table(target) == [{"key": 1, "value": "1"}]
            failed_progress = get(progress_path)
            refreshes = clique.get_profiler_counter("clickhouse/yt/materialized_views/refresh_count")
            refresh_count = refreshes.get(default=0)
            wait(lambda: refreshes.get(default=0) >= refresh_count + 3)
            progress = get(progress_path)
            assert progress["last_completed_timeslot"] == failed_progress["last_completed_timeslot"]
            assert progress["next_refresh_time"] == failed_progress["next_refresh_time"]
            write_table(source, [{"key": 0, "value": "2"}])
            wait(lambda: read_table(target) == [{"key": 2, "value": "2"}])
            assert not get(progress_path)["last_error"]

    @authors("buyval01")
    def test_full_refresh_empty(self):
        source = f"{self.tmp_path}/source"
        target = f"{self.tmp_path}/target"

        rows = [{"key": 1, "value": "new"}]
        write_table(source, rows)
        config_patch = {"yt": {"materialized_views": {"scan_period": 100}}}
        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(
                f'CREATE MATERIALIZED VIEW mv REFRESH AFTER 4 SECOND TO "{target}" '
                f'EMPTY AS SELECT key, value FROM "{source}"')
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            progress = get(progress_path)
            assert progress["last_completed_timeslot"]
            assert progress["next_refresh_time"]
            assert read_table(target) == []
            wait(lambda: read_table(target) == rows)

            refreshes = clique.get_profiler_counter("clickhouse/yt/materialized_views/refresh_count")
            transaction_starts = clique.get_profiler_counter(
                "clickhouse/yt/materialized_views/refresh_transaction_start_count")
            wait(lambda: refreshes.get(default=0) > transaction_starts.get(default=0))


class TestMaterializedViewsQueue(MaterializedViewsTestBase, ClickHouseTestBase, ClickHouseQueueAgentTestBase):
    NUM_TEST_PARTITIONS = 3

    def _create_queue_source(self, partition_count=1):
        remove(f"{self.tmp_path}/source")
        self._create_queue(
            f"{self.tmp_path}/source",
            partition_count=partition_count,
            enable_timestamp_column=False,
            enable_cumulative_data_weight_column=False,
            schema=self.SCHEMA,
            enable_dynamic_store_read=True)

    @authors("ivanzhukov", "buyval01")
    def test_populate_queue(self):
        self._create_queue_source(partition_count=2)
        self._check_populate(f'"{self.tmp_path}/source"', lambda rows: insert_rows(f"{self.tmp_path}/source", [
            {"$tablet_index": row["key"] % 2, **row} for row in rows
        ]))

    @authors("ivanzhukov", "buyval01")
    def test_queue_consumer_is_initialized_by_coordinator(self):
        self._create_queue_source()
        creator = "mv_creator"
        create_user(creator)
        set(f"{self.tmp_path}/source/@acl/end", make_ace("allow", creator, "read"))
        set(f"{self.tmp_path}/source/@acl/end", {
            **make_ace("allow", creator, "register_queue_consumer"),
            "vital": True,
        })
        set(f"{self.tmp_path}/target/@acl/end", make_ace("allow", creator, ["read", "write"]))
        config_patch = {"yt": {"materialized_views": {"scan_period": 100}}}

        with self._make_clique(1, config_patch=config_patch) as clique:
            set(f"//sys/access_control_object_namespaces/chyt/{clique.alias}/principal/@acl", [
                make_ace("allow", creator, ["use", "manage"]),
            ])
            set(clique.materialized_views_path + "/@acl/end", make_ace("allow", creator, "read"))
            clique.make_query(self._create_mv_query(), user=creator)
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            consumer_path = clique.materialized_views_path + "/consumers/" + view_id

            progress_ace = make_ace(
                "allow", creator, ["read", "write"], inheritance_mode="object_only")
            consumer_ace = make_ace(
                "allow", creator, ["read", "write", "mount"], inheritance_mode="object_only")
            assert progress_ace in get(progress_path + "/@acl")
            assert consumer_ace in get(consumer_path + "/@acl")

            wait(lambda: get(progress_path + "/queue_consumer_initialized"))
            wait(lambda: get(consumer_path + "/@tablet_state") == "mounted")
            wait(lambda: len(list_queue_consumer_registrations(
                queue_path=f"{self.tmp_path}/source",
                consumer_path=consumer_path,
            )) == 1)
            registrations = list_queue_consumer_registrations(
                queue_path=f"{self.tmp_path}/source",
                consumer_path=consumer_path,
            )
            assert len(registrations) == 1
            assert registrations[0]["vital"]

            rows = [{"key": 1, "value": "new"}]
            insert_rows(f"{self.tmp_path}/source", rows)
            wait(lambda: read_table(f"{self.tmp_path}/target") == rows)

            for unmount_source in (False, True):
                transaction_id = start_transaction()
                try:
                    retry(lambda: lock(progress_path, mode="exclusive", tx=transaction_id))
                    if unmount_source:
                        sync_unmount_table(f"{self.tmp_path}/source")
                    sync_unmount_table(consumer_path)
                finally:
                    abort_transaction(transaction_id)

                wait(lambda: get(consumer_path + "/@tablet_state") == "mounted")

    @authors("ivanzhukov", "buyval01")
    def test_queue_consumer_initialization_is_recovered_from_progress(self):
        self._create_queue_source()
        config_patch = {"yt": {"materialized_views": {"scan_period": 3000}}}

        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(self._create_mv_query())
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            consumer_path = clique.materialized_views_path + "/consumers/" + view_id

            wait(lambda: get(progress_path + "/queue_consumer_initialized"), timeout=10)
            unregister_queue_consumer(f"{self.tmp_path}/source", consumer_path)
            set(progress_path + "/queue_consumer_initialized", False)
            transaction_id = self._leader_transaction(clique)
            abort_transaction(transaction_id)
            wait(lambda: self._leader_transaction(clique) not in (None, transaction_id))

            rows = [{"key": 1, "value": "new"}]
            insert_rows(f"{self.tmp_path}/source", rows)

            wait(lambda: get(progress_path + "/queue_consumer_initialized"), timeout=10)
            wait(
                lambda: len(list_queue_consumer_registrations(
                    queue_path=f"{self.tmp_path}/source",
                    consumer_path=consumer_path,
                )) == 1,
                timeout=10)
            wait(lambda: read_table(f"{self.tmp_path}/target") == rows, timeout=10)

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("source_change", ["trim", "replace", "add_tablet_and_trim"])
    def test_queue_fails_if_source_rows_are_lost(self, source_change: str) -> None:
        source_path = f"{self.tmp_path}/source"
        self._create_queue_source()
        config_patch = {"yt": {"materialized_views": {"scan_period": 100}}}

        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(self._create_mv_query())
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            consumer_path = clique.materialized_views_path + "/consumers/" + view_id
            wait(lambda: get(progress_path + "/queue_consumer_initialized"))
            wait(lambda: any(registration["vital"] for registration in list_queue_consumer_registrations(
                queue_path=source_path,
                consumer_path=consumer_path,
            )))

            transaction_id = start_transaction()
            try:
                retry(lambda: lock(progress_path, mode="exclusive", tx=transaction_id))
                initial_partitions = get(progress_path + "/partitions")
                tablet_index = 0
                if source_change == "replace":
                    sync_unmount_table(source_path)
                    self._create_queue_source()
                    message = "source queue has been replaced"
                else:
                    if source_change == "add_tablet_and_trim":
                        sync_unmount_table(source_path)
                        sync_reshard_table(source_path, 2)
                        sync_mount_table(source_path)
                        tablet_index = 1
                    insert_rows(source_path, [{"$tablet_index": tablet_index, "key": 0, "value": "trimmed"}])
                    trim_rows(source_path, tablet_index, 1)
                    message = "source rows were trimmed"
                insert_rows(source_path, [{"$tablet_index": tablet_index, "key": 1, "value": "new"}])
            finally:
                abort_transaction(transaction_id)

            wait(lambda: message in get(progress_path + "/last_error"))
            assert get(progress_path + "/partitions") == initial_partitions
            assert read_table(f"{self.tmp_path}/target") == []

    @authors("ivanzhukov", "buyval01")
    def test_missing_queue_consumer_fails_refresh(self):
        self._create_queue_source()
        config_patch = {"yt": {"materialized_views": {"scan_period": 3000}}}

        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(self._create_mv_query())
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            consumer_path = clique.materialized_views_path + "/consumers/" + view_id

            wait(lambda: get(progress_path + "/queue_consumer_initialized"), timeout=10)
            unregister_queue_consumer(f"{self.tmp_path}/source", consumer_path)
            remove(consumer_path)

            rows = [{"key": 1, "value": "new"}]
            insert_rows(f"{self.tmp_path}/source", rows)

            wait(lambda: get(progress_path + "/last_error"), timeout=10)
            assert not exists(consumer_path)
            assert read_table(f"{self.tmp_path}/target") == []

    @authors("ivanzhukov", "buyval01")
    def test_background_refresh_from_queue(self):
        self._create_queue_source(partition_count=2)
        insert_rows(f"{self.tmp_path}/source", [
            {"$tablet_index": 0, "key": 0, "value": "initial-0"},
            {"$tablet_index": 1, "key": 1, "value": "initial-1"},
        ])
        expected_rows = [
            {"key": 2, "value": "new-2"},
            {"key": 3, "value": "new-3"},
            {"key": 4, "value": "new-4"},
            {"key": 5, "value": "new-5"},
        ]
        config_patch = {
            "yt": {
                "settings": {
                    "dynamic_table": {
                        "enable_dynamic_store_read": False,
                    },
                },
                "materialized_views": {
                    "scan_period": 100,
                    "max_rows_per_refresh": 1,
                },
            },
        }

        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(
                self._create_mv_query(),
                settings={"chyt.dynamic_table.enable_dynamic_store_read": 1})
            assert clique.make_query(self.SELECT_MV_QUERY) == []

            persisted_config = yson.loads(yson.get_bytes(get(self._statement_path(clique) + "/@value")))
            assert persisted_config["source_type"] == "queue"

            view_id = get(self._statement_path(clique) + "/@id")
            progress = get(clique.materialized_views_path + "/progress/" + view_id)
            assert sorted(
                (partition["partition_index"], partition["next_row_index"], partition["total_row_count"])
                for partition in progress["partitions"]
            ) == [(0, 1, 1), (1, 1, 1)]

            insert_rows(f"{self.tmp_path}/source", [
                {"$tablet_index": 0, **expected_rows[0]},
                {"$tablet_index": 1, **expected_rows[1]},
                {"$tablet_index": 0, **expected_rows[2]},
                {"$tablet_index": 1, **expected_rows[3]},
            ])
            wait(lambda: sorted(read_table(f"{self.tmp_path}/target"), key=lambda row: row["key"]) == expected_rows)

            progress = get(clique.materialized_views_path + "/progress/" + view_id)
            assert sorted(
                (partition["partition_index"], partition["next_row_index"])
                for partition in progress["partitions"]
            ) == [(0, 3), (1, 3)]

            consumer_path = clique.materialized_views_path + "/consumers/" + view_id
            wait(lambda: sorted(
                row["offset"]
                for row in select_rows("[offset] from [{}]".format(consumer_path))
            ) == [3, 3])

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("target_kind", ["static", "ordered", "sorted"])
    def test_background_refresh_from_queue_handles_partition_failure(self, target_kind):
        self._create_queue_source(partition_count=2)
        target = f"{self.tmp_path}/int_target"
        dynamic = target_kind != "static"
        int_schema = [
            {"name": "key", "type": "int64"},
            {"name": "value", "type": "int64"},
        ]
        key_expression = "key"
        bad_value = "not-an-integer"
        if target_kind == "sorted":
            # A NaN key fails during tablet commit, after both INSERTs have finished.
            int_schema[0] = {"name": "key", "type": "double", "sort_order": "ascending"}
            key_expression = "if(key = 1, nan, toFloat64(key)) AS key"
            bad_value = "1"
        attributes = {"schema": int_schema}
        if dynamic:
            attributes.update(dynamic=True, enable_dynamic_store_read=False)
        create("table", target, attributes=attributes)
        if dynamic:
            set(target + "/@acl/end", make_ace("allow", Clique.base_config["yt"]["user"], "write"))
            sync_mount_table(target)
        config_patch = {"yt": {"materialized_views": {"scan_period": 100, "transaction_timeout": 5000}}}

        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(
                f"CREATE MATERIALIZED VIEW mv TO \"{target}\" "
                f"AS SELECT {key_expression}, accurateCast(value, 'Int64') AS value FROM \"{self.tmp_path}/source\"",
                settings={"chyt.dynamic_table.enable_dynamic_store_read": 1})
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            consumer_path = clique.materialized_views_path + "/consumers/" + view_id

            insert_rows(f"{self.tmp_path}/source", [
                {"$tablet_index": 0, "key": 1, "value": bad_value},
                {"$tablet_index": 1, "key": 2, "value": "42"},
            ])

            def read_target():
                return select_rows(f"[key], [value] from [{target}]") if dynamic else read_table(target)

            def get_partitions():
                return {
                    partition["partition_index"]: partition
                    for partition in get(progress_path)["partitions"]
                }

            def progress_published():
                partitions = get_partitions()
                return partitions[0]["last_error"] and partitions[1]["next_row_index"] == 1

            expected_key = 2.0 if target_kind == "sorted" else 2
            wait(lambda: read_target() == [{"key": expected_key, "value": 42}], timeout=10)
            wait(progress_published, timeout=10)
            partitions = get_partitions()
            assert partitions[0]["next_row_index"] == 0
            assert partitions[0]["last_error"]
            assert partitions[1]["next_row_index"] == 1
            assert partitions[1]["last_error"] == ""

            def get_consumer_offsets():
                return {
                    row["partition_index"]: row["offset"]
                    for row in select_rows("* from [{}]".format(consumer_path))
                }

            wait(lambda: get_consumer_offsets().get(1) == 1)
            assert get_consumer_offsets().get(0, 0) == 0
            if dynamic:
                checkpoint_path = clique.materialized_views_path + "/progress/checkpoints"
                checkpoint_query = f"[part_index], [progress] from [{checkpoint_path}] where [view_id] = '{view_id}'"
                data = select_rows(checkpoint_query, output_format="yson")
                row, = yson.loads(data, yson_type="list_fragment", encoding=None)
                assert row[b"part_index"] == 0
                checkpoint = yson.loads(row[b"progress"])
                assert {p["partition_index"]: p["next_row_index"] for p in checkpoint["partitions"]} == {0: 0, 1: 1}

    @authors("ivanzhukov", "buyval01")
    def test_background_refresh_lost_query_response(self):
        self._create_queue_source(partition_count=2)
        config_patch = {
            "yt": {
                "settings": {
                    "testing": {
                        "fail_materialized_view_refresh_query_response_for_partition": 0,
                    },
                },
                "materialized_views": {"scan_period": 100},
            },
        }

        with self._make_clique(1, config_patch=config_patch, export_query_log=True) as clique:
            clique.make_query(self._create_mv_query())
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            consumer_path = clique.materialized_views_path + "/consumers/" + view_id
            target_id = get(f"{self.tmp_path}/target/@id")
            insert_rows(f"{self.tmp_path}/source", [
                {"$tablet_index": 0, "key": 1, "value": "lost response"},
                {"$tablet_index": 1, "key": 2, "value": "success"},
            ])

            def get_partitions():
                return {
                    partition["partition_index"]: partition
                    for partition in get(progress_path)["partitions"]
                }

            wait(lambda: get_partitions()[1]["next_row_index"] == 1, timeout=10)
            clique.wait_for_query_log_table()
            wait(lambda: len([
                row for row in read_table(clique.query_log_table_path)
                if row.get("type") == "QueryFinish"
                and row.get("is_initial_query") == 1
                and target_id in row.get("query", "")
            ]) >= 3)

            assert read_table(f"{self.tmp_path}/target") == [{"key": 2, "value": "success"}]
            partitions = get_partitions()
            assert partitions[0]["next_row_index"] == 0
            assert "Testing lost" in partitions[0]["last_error"]

            def get_consumer_offsets():
                return {
                    row["partition_index"]: row["offset"]
                    for row in select_rows("* from [{}]".format(consumer_path))
                }

            wait(lambda: get_consumer_offsets().get(1) == 1)
            assert get_consumer_offsets().get(0, 0) == 0

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.parametrize("dynamic", [False, True])
    def test_queue_consumer_recovers_after_refresh_commit(self, dynamic):
        self._create_queue_source()
        target = f"{self.tmp_path}/target"
        if dynamic:
            create("table", target, attributes={"dynamic": True, "schema": self.SCHEMA}, force=True)
            set(target + "/@acl/end", make_ace("allow", Clique.base_config["yt"]["user"], "write"))
            sync_mount_table(target)

        def read_target():
            return select_rows(f"[key], [value] from [{target}]") if dynamic else read_table(target)

        config_patch = {
            "yt": {
                "settings": {
                    "testing": {
                        "throw_exception_after_refresh_commit": True,
                    },
                },
                "materialized_views": {
                    "scan_period": 100,
                },
            },
        }

        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(self._create_mv_query())
            view_id = get(self._statement_path(clique) + "/@id")
            consumer_path = clique.materialized_views_path + "/consumers/" + view_id
            rows = [{"key": 1, "value": "new"}]
            insert_rows(f"{self.tmp_path}/source", rows)

            wait(lambda: read_target() == rows)

            def offset_is_restored():
                offsets = select_rows("[offset] from [{}]".format(consumer_path))
                return [row["offset"] for row in offsets] == [1]

            wait(offset_is_restored)
            refreshes = clique.get_profiler_counter("clickhouse/yt/materialized_views/refresh_count")
            transaction_starts = clique.get_profiler_counter(
                "clickhouse/yt/materialized_views/refresh_transaction_start_count")
            refresh_count = refreshes.get(default=0)
            wait(lambda: refreshes.get(default=0) > refresh_count)
            transaction_start_count = transaction_starts.get(default=0)
            assert transaction_start_count > 0

            refresh_count = refreshes.get(default=0)
            wait(lambda: refreshes.get(default=0) >= refresh_count + 3)
            assert transaction_starts.get() == transaction_start_count

            advance_consumer(
                consumer_path, f"{self.tmp_path}/source", partition_index=0, old_offset=1, new_offset=0)
            wait(offset_is_restored)
            keys = select_rows(
                "[queue_cluster], [queue_path], [partition_index] from [{}]".format(consumer_path))
            delete_rows(consumer_path, keys)
            wait(offset_is_restored)
            assert read_target() == rows
            processed = clique.get_profiler().counter(
                "clickhouse/yt/materialized_views/processed_offset_count",
                tags={"view": "YT.mv", "view_id": view_id})
            wait(lambda: processed.get() == 1)

    @authors("ivanzhukov", "buyval01")
    def test_delayed_refresh_does_not_overwrite_consumer_offset(self):
        self._create_queue_source()
        config_patch = {
            "yt": {
                "settings": {
                    "testing": {
                        "materialized_view_consumer_commit_breakpoint":
                            get_breakpoint_node("consumer_commit"),
                    },
                },
                "materialized_views": {
                    "scan_period": 10000,
                    "max_rows_per_refresh": 1,
                },
            },
        }

        with self._make_clique(1, config_patch=config_patch) as clique:
            clique.make_query(self._create_mv_query())
            view_id = get(self._statement_path(clique) + "/@id")
            progress_path = clique.materialized_views_path + "/progress/" + view_id
            consumer_path = clique.materialized_views_path + "/consumers/" + view_id
            refreshes = clique.get_profiler_counter("clickhouse/yt/materialized_views/refresh_count")
            wait(lambda: refreshes.get(default=0) >= 1)

            insert_rows(f"{self.tmp_path}/source", [
                {"key": 1, "value": "first"},
                {"key": 2, "value": "second"},
            ])
            wait_breakpoint("consumer_commit")
            try:
                progress = get(progress_path)
                refresh_count = refreshes.get(default=0)
                assert progress["partitions"][0]["next_row_index"] == 1
                advance_consumer(
                    consumer_path,
                    f"{self.tmp_path}/source",
                    partition_index=0,
                    old_offset=0,
                    new_offset=2)
            finally:
                release_breakpoint("consumer_commit")

            wait(lambda: refreshes.get(default=0) > refresh_count, timeout=3)
            assert get(progress_path) == progress
            assert [
                row["offset"]
                for row in select_rows("[offset] from [{}]".format(consumer_path))
            ] == [2]
