from helpers import get_breakpoint_node, release_breakpoint, wait_breakpoint

from yt_commands import (alter_table, authors, create, create_dynamic_table, create_user, exists, get_driver,
                         insert_rows, make_rl_ace, raises_yt_error, remove, set as yt_set, sync_create_cells,
                         sync_flush_table, sync_mount_table, write_table)
from yt.common import wait
import yt.yson as yson
from yt_env_setup import MASTERS_SERVICE, Restarter

from base import ClickHouseTestBase, Clique

import threading

import pytest


@authors("a-romanov")
class TestClickHouseCrossCluster(ClickHouseTestBase):
    NUM_REMOTE_CLUSTERS = 2
    NUM_TEST_PARTITIONS = 8

    NUM_NODES_REMOTE_0 = 2
    NUM_NODES_REMOTE_1 = 2

    NUM_SCHEDULERS_REMOTE_0 = 0
    NUM_SCHEDULERS_REMOTE_1 = 0

    NUM_DISCOVERY_SERVERS_REMOTE_0 = 0
    NUM_DISCOVERY_SERVERS_REMOTE_1 = 0

    ENABLE_HTTP_PROXY_REMOTE_0 = False
    ENABLE_HTTP_PROXY_REMOTE_1 = False

    ENABLE_CHYT_HTTP_PROXIES_REMOTE_0 = False
    ENABLE_CHYT_HTTP_PROXIES_REMOTE_1 = False

    NUM_CYPRESS_PROXIES_REMOTE_0 = 0
    NUM_CYPRESS_PROXIES_REMOTE_1 = 0

    def setup_method(self, method):
        super().setup_method(method)
        sync_create_cells(1, driver=get_driver(cluster="remote_0"))
        sync_create_cells(1, driver=get_driver(cluster="remote_1"))

    @pytest.mark.parametrize("clusters", [
        ["primary"], ["remote_0"], ["primary", "remote_0", "remote_1"],
    ], ids=["local", "remote", "mixed"])
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_chunk_reader_statistics(self, clusters, instance_count):
        sync_create_cells(1)
        paths = []
        for cluster in clusters:
            driver = get_driver(cluster=cluster)
            path = "//tmp/reader_statistics"
            create("table", path, attributes={
                "schema": [{"name": "value", "type": "string"}],
            }, driver=driver)
            write_table(path, [{"value": "x" * 1024}], driver=driver)
            paths.append(path if cluster == "primary" else f"{cluster}:{path}")

        with Clique(instance_count, export_query_log=True) as clique:
            tables = ", ".join(f"'{path}'" for path in paths)
            response = clique.make_query(
                f"SELECT sum(length(value)) AS total_length FROM concatYtTables({tables})",
                full_response=True)
            assert response.json()["data"] == [{"total_length": 1024 * len(clusters)}]
            rows = clique.wait_and_get_query_log_rows(response.headers["X-ClickHouse-Query-Id"])
            statistics = [
                row["chyt_query_statistics"]["secondary_query_source"]["chunk_reader"]
                for row in rows if not row["is_initial_query"]
            ]
            assert statistics
            # Either network I/O or a cache hit must account for the scanned data.
            assert sum(
                stats["data_bytes_transmitted"]["sum"] + stats["data_bytes_read_from_cache"]["sum"]
                for stats in statistics
            ) > 0

    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_remote_rls_count(self, instance_count):
        remote_driver = get_driver(cluster="remote_0")
        user = "rls_reader"
        create_user(user)
        create_user(user, driver=remote_driver)
        path = "//tmp/remote_rls_count"
        create("table", path, attributes={
            "schema": [{"name": "key", "type": "int64"}],
            "inherit_acl": False,
        }, driver=remote_driver)
        write_table(path, [{"key": 15}, {"key": 16}], driver=remote_driver)
        yt_set(path + "/@acl", [make_rl_ace(user), make_rl_ace(user, "key = 15")], driver=remote_driver)

        with Clique(instance_count) as clique:
            query = f"SELECT count() AS cnt FROM `remote_0:{path}`"
            settings = {"optimize_trivial_count_query": 1, "chyt.omit_inaccessible_rows": 1}
            # Count first, before any full scan can validate permissions or apply RLS.
            assert clique.make_query(query, user=user, settings=settings) == [{"cnt": 1}]
            assert clique.make_query(
                f"SELECT key FROM `remote_0:{path}`", user=user, settings=settings) == [{"key": 15}]
            assert clique.make_query(query, settings={"optimize_trivial_count_query": 1}) == [{"cnt": 2}]

            with raises_yt_error("Table has row-level ACL"):
                clique.make_query(query, user=user, settings={
                    "optimize_trivial_count_query": 1,
                    "chyt.omit_inaccessible_rows": 0,
                })

    def test_static_table_join(self):
        remote_driver = get_driver(cluster="remote_0")
        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]

        create("table", "//tmp/local", attributes={"schema": schema})
        create("table", "//tmp/remote", attributes={"schema": schema}, driver=remote_driver)
        write_table("//tmp/local", [{"key": 1, "value": "local-1"}, {"key": 2, "value": "local-2"}])
        write_table(
            "//tmp/remote",
            [{"key": 2, "value": "remote-2"}, {"key": 3, "value": "remote-3"}],
            driver=remote_driver)

        with Clique(2) as clique:
            assert clique.make_query(
                "select key, value from `remote_0://tmp/remote` order by key") == [
                    {"key": 2, "value": "remote-2"},
                    {"key": 3, "value": "remote-3"},
                ]

            assert clique.make_query("""
                select l.key as key, l.value as local_value, r.value as remote_value
                from `//tmp/local` as l
                join `remote_0://tmp/remote` as r using key
                order by key
            """) == [
                {"key": 2, "local_value": "local-2", "remote_value": "remote-2"},
            ]

            description = clique.make_query(
                "describe table `remote_0://tmp/remote`",
                settings={
                    "chyt.conversion.low_cardinality.mode": "from_statistics",
                    "chyt.conversion.low_cardinality.threshold": 10,
                })
            value_column = next(column for column in description if column["name"] == "value")
            assert value_column["type"].startswith("LowCardinality")

    def test_sorted_remote_table_slicing(self):
        remote_driver = get_driver(cluster="remote_0")
        schema = [
            {"name": "key", "type": "int64", "required": True, "sort_order": "ascending"},
        ]
        rows = [{"key": key} for key in range(4) for _ in range(8)]
        create("table", "//tmp/sorted", attributes={"schema": schema}, driver=remote_driver)
        write_table(
            "//tmp/sorted",
            rows,
            table_writer={"block_size": 64},
            driver=remote_driver)

        config_patch = {
            "yt": {
                "settings": {
                    "execution": {
                        "enable_read_range_inferring": True,
                    },
                },
                "subquery": {
                    "min_slice_data_weight": 1,
                },
            },
        }
        with Clique(1, config_patch=config_patch) as clique:
            assert clique.make_query("""
                select key, count(*) as count
                from `remote_0://tmp/sorted`
                where key between 1 and 2
                group by key
                order by key
            """) == [{"key": 1, "count": 8}, {"key": 2, "count": 8}]

    def test_rejects_remote_writes(self):
        remote_driver = get_driver(cluster="remote_0")
        schema = [{"name": "key", "type": "int64"}]
        create("table", "//tmp/static", attributes={"schema": schema}, driver=remote_driver)

        with Clique(1) as clique:
            with raises_yt_error("Cross-cluster tables are supported only in SELECT queries"):
                clique.make_query("insert into `remote_0://tmp/static` values (1)")

            create("table", "//tmp/output", attributes={"schema": schema})
            with raises_yt_error("Cross-cluster tables are supported only in SELECT queries"):
                clique.make_query(
                    "insert into `//tmp/output` select * from `remote_0://tmp/static`")

    def test_rejects_remote_truncate(self):
        remote_driver = get_driver(cluster="remote_0")
        schema = [{"name": "key", "type": "int64"}]
        path = "//tmp/truncate_target"

        create("table", path, attributes={"schema": schema})
        create("table", path, attributes={"schema": schema}, driver=remote_driver)
        write_table(path, [{"key": 1}])
        write_table(path, [{"key": 2}], driver=remote_driver)

        with Clique(1) as clique:
            with raises_yt_error("Cross-cluster tables are supported only in SELECT queries"):
                clique.make_query(f"truncate table `remote_0:{path}`")

            assert clique.make_query(f"select * from `{path}`") == [{"key": 1}]
            assert clique.make_query(f"select * from `remote_0:{path}`") == [{"key": 2}]

    def test_sorted_dynamic_table_with_dynamic_store(self):
        sync_create_cells(1)
        remote_driver = get_driver(cluster="remote_0")
        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]
        attributes = {"dynamic_store_auto_flush_period": yson.YsonEntity()}

        create_dynamic_table("//tmp/local_dynamic", schema=schema, **attributes)
        create_dynamic_table("//tmp/remote_dynamic", schema=schema, driver=remote_driver, **attributes)
        sync_mount_table("//tmp/local_dynamic")
        sync_mount_table("//tmp/remote_dynamic", driver=remote_driver)

        local_rows = [{"key": 1, "value": "local-1"}, {"key": 2, "value": "local-2"}]
        remote_rows = [{"key": 2, "value": "remote-2"}, {"key": 3, "value": "remote-3"}]
        insert_rows("//tmp/local_dynamic", local_rows)
        insert_rows("//tmp/remote_dynamic", remote_rows, driver=remote_driver)

        with Clique(2) as clique:
            assert clique.make_query(
                "select * from `remote_0://tmp/remote_dynamic` order by key") == remote_rows
            assert clique.make_query("""
                select l.key as key, l.value as local_value, r.value as remote_value
                from `//tmp/local_dynamic` as l
                join `remote_0://tmp/remote_dynamic` as r using key
                order by key
            """) == [{"key": 2, "local_value": "local-2", "remote_value": "remote-2"}]

    def test_flushed_and_ordered_dynamic_tables(self):
        remote_driver = get_driver(cluster="remote_0")

        sorted_schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]
        sorted_rows = [{"key": 1, "value": "one"}, {"key": 2, "value": "two"}]
        create_dynamic_table(
            "//tmp/remote_flushed",
            schema=sorted_schema,
            driver=remote_driver,
            enable_dynamic_store_read=False,
            replication_factor=1)
        sync_mount_table("//tmp/remote_flushed", driver=remote_driver)
        insert_rows("//tmp/remote_flushed", sorted_rows, driver=remote_driver)
        sync_flush_table("//tmp/remote_flushed", driver=remote_driver)

        ordered_rows = [{"value": "one"}, {"value": "two"}]
        create_dynamic_table(
            "//tmp/remote_ordered",
            schema=[{"name": "value", "type": "string"}],
            driver=remote_driver,
            dynamic_store_auto_flush_period=yson.YsonEntity(),
            replication_factor=1)
        sync_mount_table("//tmp/remote_ordered", driver=remote_driver)
        insert_rows("//tmp/remote_ordered", ordered_rows[:1], driver=remote_driver)
        sync_flush_table("//tmp/remote_ordered", driver=remote_driver)
        insert_rows("//tmp/remote_ordered", ordered_rows[1:], driver=remote_driver)

        with Clique(1) as clique:
            assert clique.make_query(
                "select * from `remote_0://tmp/remote_flushed` order by key",
                settings={"chyt.dynamic_table.enable_dynamic_store_read": 0}) == sorted_rows
            assert clique.make_query(
                "select * from `remote_0://tmp/remote_ordered` order by value") == ordered_rows

    def test_independent_dynamic_table_snapshots(self):
        remote_0_driver = get_driver(cluster="remote_0")
        remote_1_driver = get_driver(cluster="remote_1")
        schema = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value", "type": "string"},
        ]
        attributes = {"dynamic_store_auto_flush_period": yson.YsonEntity()}

        create_dynamic_table("//tmp/dynamic_snapshot", schema=schema, driver=remote_0_driver, **attributes)
        create_dynamic_table("//tmp/dynamic_snapshot", schema=schema, driver=remote_1_driver, **attributes)
        sync_mount_table("//tmp/dynamic_snapshot", driver=remote_0_driver)
        sync_mount_table("//tmp/dynamic_snapshot", driver=remote_1_driver)
        insert_rows("//tmp/dynamic_snapshot", [{"key": 1, "value": "remote-0"}], driver=remote_0_driver)
        insert_rows("//tmp/dynamic_snapshot", [{"key": 1, "value": "remote-1"}], driver=remote_1_driver)

        with Clique(2) as clique:
            def update_tables():
                wait_breakpoint("cross_cluster_dynamic_snapshot")
                insert_rows("//tmp/dynamic_snapshot", [{"key": 2, "value": "late-0"}], driver=remote_0_driver)
                insert_rows("//tmp/dynamic_snapshot", [{"key": 2, "value": "late-1"}], driver=remote_1_driver)
                release_breakpoint("cross_cluster_dynamic_snapshot")

            thread = threading.Thread(target=update_tables)
            thread.start()

            settings = {
                "chyt.execution.table_read_lock_mode": "sync",
                "chyt.testing.chunk_spec_fetcher_breakpoint": get_breakpoint_node(
                    "cross_cluster_dynamic_snapshot"),
            }
            result = clique.make_query("""
                select l.key as key
                from `remote_0://tmp/dynamic_snapshot` as l
                join `remote_1://tmp/dynamic_snapshot` as r using key
                order by key
            """, settings=settings)

            thread.join()
            assert result == [{"key": 1}]

    def test_independent_cross_cluster_snapshots(self):
        remote_driver = get_driver(cluster="remote_0")
        schema = [{"name": "key", "type": "int64", "sort_order": "ascending"}]
        rows = [{"key": 1}, {"key": 2}]

        create("table", "//tmp/local_snapshot", attributes={"schema": schema})
        create(
            "table",
            "//tmp/remote_snapshot",
            attributes={"schema": schema},
            driver=remote_driver)
        write_table("//tmp/local_snapshot", rows)
        write_table("//tmp/remote_snapshot", rows, driver=remote_driver)

        with Clique(1) as clique:
            def remove_tables():
                wait_breakpoint("cross_cluster_snapshot")
                remove("//tmp/local_snapshot")
                remove("//tmp/remote_snapshot", driver=remote_driver)
                release_breakpoint("cross_cluster_snapshot")

            thread = threading.Thread(target=remove_tables)
            thread.start()

            settings = {
                "chyt.execution.table_read_lock_mode": "sync",
                "chyt.testing.chunk_spec_fetcher_breakpoint": get_breakpoint_node("cross_cluster_snapshot"),
            }
            result = clique.make_query("""
                select l.key as key
                from `//tmp/local_snapshot` as l
                join `remote_0://tmp/remote_snapshot` as r using key
                order by key
            """, settings=settings)

            thread.join()
            assert result == rows

    def test_remote_schema_cache(self):
        remote_driver = get_driver(cluster="remote_0")
        schema = [{"name": "key", "type": "int64"}]
        rows = [{"key": 1}]
        create("table", "//tmp/schema_cache", attributes={"schema": schema}, driver=remote_driver)
        write_table("//tmp/schema_cache", rows, driver=remote_driver)

        patch = {
            "yt": {
                "table_schema_cache": {
                    "capacity": 10 * 1024**2,
                },
            },
        }

        with Clique(1, config_patch=patch) as clique:
            hit_counter = clique.get_profiler().counter(
                "clickhouse/yt/table_schema_cache/hit",
                tags={"remote_cluster": "remote_0"})

            before = hit_counter.get_delta()
            assert clique.make_query("select * from `remote_0://tmp/schema_cache`") == rows
            wait(lambda: hit_counter.get_delta() == before)

            assert clique.make_query("select * from `remote_0://tmp/schema_cache`") == rows
            wait(lambda: hit_counter.get_delta() > before)

            updated_schema = schema + [{"name": "value", "type": "string"}]
            alter_table("//tmp/schema_cache", schema=updated_schema, driver=remote_driver)
            assert clique.make_query("select * from `remote_0://tmp/schema_cache`") == [
                {"key": 1, "value": None},
            ]

    def test_missing_remote_metadata_in_secondary_query(self):
        remote_driver = get_driver(cluster="remote_0")
        schema = [{"name": "key", "type": "int64"}]
        create("table", "//tmp/missing_remote_metadata", attributes={"schema": schema}, driver=remote_driver)
        write_table("//tmp/missing_remote_metadata", [{"key": 1}], driver=remote_driver)

        with Clique(2) as clique:
            for setting, error in [
                (
                    "chyt.testing.omit_remote_read_transaction_in_secondary_query",
                    "Missing remote read transaction in secondary query",
                ),
                (
                    "chyt.testing.omit_remote_snapshot_locks_in_secondary_query",
                    "Missing snapshot locks for remote cluster in secondary query",
                ),
            ]:
                with raises_yt_error(error):
                    clique.make_query(
                        "select * from `remote_0://tmp/missing_remote_metadata`",
                        settings={setting: 1})

            with raises_yt_error("Missing remote read transaction in secondary query"):
                clique.make_query(
                    "select * from `remote_0://tmp/missing_remote_metadata`",
                    settings={
                        "chyt.testing.omit_remote_read_transaction_in_secondary_query": 1,
                        "chyt.testing.omit_remote_snapshot_locks_in_secondary_query": 1,
                    })

    def test_unreachable_remote_cluster(self):
        remote_driver = get_driver(cluster="remote_0")
        schema = [{"name": "key", "type": "int64"}]
        create("table", "//tmp/unreachable", attributes={"schema": schema}, driver=remote_driver)
        write_table("//tmp/unreachable", [{"key": 1}], driver=remote_driver)

        with Clique(1) as clique:
            with Restarter(self.remote_envs[0], MASTERS_SERVICE):
                with raises_yt_error():
                    clique.make_query("select * from `remote_0://tmp/unreachable`")

            assert clique.make_query("select 1 as value") == [{"value": 1}]

    def test_partitioned_tables(self):
        remote_0_driver = get_driver(cluster="remote_0")
        remote_1_driver = get_driver(cluster="remote_1")
        schema = [{"name": "value", "type": "int64"}]

        for driver, directory, partitions in [
            (remote_0_driver, "//tmp/orders", [("2026-09-08", 8), ("2026-09-09", 9)]),
            (remote_1_driver, "//tmp/archive", [("2026-09-10", 10)]),
        ]:
            create("map_node", directory, driver=driver)
            for partition, value in partitions:
                path = f"{directory}/{partition}"
                create("table", path, attributes={"schema": schema}, driver=driver)
                write_table(path, [{"value": value}], driver=driver)

        with Clique(1) as clique:
            assert clique.make_query("""
                select *, $table_name
                from ytTables(ytListTables('remote_0://tmp/orders'))
                where $table_name = '2026-09-09'
            """) == [{"value": 9, "$table_name": "2026-09-09"}]

            assert clique.make_query("""
                select $path
                from ytListTables('remote_0://tmp/orders')
                order by $path
            """) == [
                {"$path": "remote_0://tmp/orders/2026-09-08"},
                {"$path": "remote_0://tmp/orders/2026-09-09"},
            ]

            assert clique.make_query("""
                select value
                from ytTables(
                    ytListTables('remote_0://tmp/orders'),
                    ytListTables('remote_1://tmp/archive'))
                order by value
            """) == [{"value": 8}, {"value": 9}, {"value": 10}]

            assert clique.make_query("""
                select value
                from concatYtTablesRange(
                    'remote_0://tmp/orders',
                    '2026-09-09',
                    '2026-09-09')
            """) == [{"value": 9}]

    def test_partitioned_tables_snapshot(self):
        remote_driver = get_driver(cluster="remote_0")
        directory = "//tmp/snapshot_orders"
        schema = [{"name": "value", "type": "int64"}]
        rows = [{"value": 8}, {"value": 9}]

        create("map_node", directory, driver=remote_driver)
        for row in rows:
            path = f"{directory}/2026-09-{row['value']:02d}"
            create("table", path, attributes={"schema": schema}, driver=remote_driver)
            write_table(path, [row], driver=remote_driver)

        breakpoint_name = "cross_cluster_list_tables"
        breakpoint_path = get_breakpoint_node(breakpoint_name)
        create("map_node", "//sys/clickhouse/breakpoints", recursive=True, driver=remote_driver)

        with Clique(1) as clique:
            def remove_partitions():
                wait(lambda: exists(breakpoint_path, driver=remote_driver))
                remove(directory, recursive=True, driver=remote_driver)
                create("document", breakpoint_path + "/release", driver=remote_driver)

            thread = threading.Thread(target=remove_partitions)
            thread.start()

            result = clique.make_query("""
                select value
                from ytTables(ytListTables('remote_0://tmp/snapshot_orders'))
                order by value
            """, settings={
                "chyt.testing.list_dirs_breakpoint": breakpoint_path,
            })

            thread.join()
            assert result == rows

    def test_set_operations_over_three_clusters(self):
        schema = [{"name": "key", "type": "int64"}]
        table_path = "//tmp/set_operations"

        create("table", table_path, attributes={"schema": schema})
        write_table(table_path, [{"key": 1}, {"key": 2}])

        remote_0_driver = get_driver(cluster="remote_0")
        create("table", table_path, attributes={"schema": schema}, driver=remote_0_driver)
        write_table(table_path, [{"key": 2}, {"key": 3}], driver=remote_0_driver)

        remote_1_driver = get_driver(cluster="remote_1")
        create("table", table_path, attributes={"schema": schema}, driver=remote_1_driver)
        write_table(table_path, [{"key": 2}, {"key": 4}], driver=remote_1_driver)

        with Clique(1) as clique:
            assert clique.make_query(f"""
                select key from (
                    select key from `{table_path}`
                    union all
                    select key from `remote_0:{table_path}`
                    union all
                    select key from `remote_1:{table_path}`
                ) order by key
            """) == [
                {"key": 1},
                {"key": 2},
                {"key": 2},
                {"key": 2},
                {"key": 3},
                {"key": 4},
            ]

            assert clique.make_query(f"""
                select key from (
                    select key from `{table_path}`
                    intersect distinct
                    select key from `remote_0:{table_path}`
                    intersect distinct
                    select key from `remote_1:{table_path}`
                ) order by key
            """) == [{"key": 2}]

            assert clique.make_query(f"""
                select key from (
                    select key from `{table_path}`
                    except distinct
                    select key from `remote_0:{table_path}`
                    except distinct
                    select key from `remote_1:{table_path}`
                ) order by key
            """) == [{"key": 1}]
