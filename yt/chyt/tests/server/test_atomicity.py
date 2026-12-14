from helpers import get_breakpoint_node, release_breakpoint, wait_breakpoint

import yt_commands
from yt_commands import (authors, raises_yt_error, create, write_table, remove, read_table,
                         get, link, insert_rows, sync_mount_table, sync_unmount_table, lock,
                         start_transaction, abort_transaction, exists, create_dynamic_table,
                         select_rows)

from yt.common import wait, update as config_update

from yt.test_helpers import assert_items_equal

from base import ClickHouseTestBase, Clique, QueryFailedError, enable_sequoia, with_tablet_cell

import yt.yson as yson

import threading
import time
import pytest


class TestClickHouseAtomicity(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 2

    def get_config_for_dynamic_table_tests(self):
        return {
            "yt": {
                "subquery": {
                    "min_data_weight_per_thread": 0,
                },
                "settings": {
                    "dynamic_table": {
                        "max_rows_per_write": 5000,
                    },
                },
            },
        }

    @authors("ivanzhukov", "gudqeit", "dakovalkov")
    @pytest.mark.parametrize("table_read_lock_mode", ["none", "sync"])
    def test_read_for_static_table(self, table_read_lock_mode):
        create("table", f"{self.tmp_path}/t_in", attributes={"schema": [{"name": "a", "type": "int64"}]})
        rows = [{"a": i} for i in range(10)]
        write_table(f"{self.tmp_path}/t_in", rows, verbose=False)
        with Clique(1, disable_chunk_spec_cache=True) as clique:
            def remove_table():
                wait_breakpoint("static")
                remove(f"{self.tmp_path}/t_in")
                release_breakpoint("static")

            thread = threading.Thread(target=remove_table)
            thread.start()

            settings = {
                "chyt.execution.table_read_lock_mode": table_read_lock_mode,
                "chyt.testing.chunk_spec_fetcher_breakpoint": get_breakpoint_node("static"),
            }

            query = f"select * from `{self.tmp_path}/t_in`"

            if table_read_lock_mode == "sync":
                result = clique.make_query(query, settings=settings)
                assert_items_equal(result, rows)

            elif table_read_lock_mode == "none":
                with raises_yt_error(code=QueryFailedError):
                    clique.make_query(query, settings=settings)

            thread.join()

    @authors("ivanzhukov", "gudqeit")
    def test_read_and_write_transactions(self):
        create("table", f"{self.tmp_path}/t_in", attributes={"schema": [{"name": "a", "type": "int64"}]})
        rows = [{"a": i} for i in range(100)]
        write_table(f"{self.tmp_path}/t_in", rows, verbose=False)
        create("table", f"{self.tmp_path}/t_out", attributes={"schema": [{"name": "a", "type": "int64"}]})

        with Clique(3, config_patch={"clickhouse": {"settings": {"max_threads": 1}},
                                     "yt": {"subquery": {"min_data_weight_per_subquery": 1}}}) as clique:
            settings = {
                "parallel_distributed_insert_select": 1,
                "chyt.execution.table_read_lock_mode": "sync",
            }

            with raises_yt_error(code=QueryFailedError):
                query = f"insert into `{self.tmp_path}/t_out` select throwIf(a = 50, 'Generate error') from `{self.tmp_path}/t_in`"
                clique.make_query(query, settings=settings)
            assert read_table(f"{self.tmp_path}/t_out", verbose=False) == []

            clique.make_query(f"insert into `{self.tmp_path}/t_out` select * from `{self.tmp_path}/t_in`", settings=settings)
            assert_items_equal(read_table(f"{self.tmp_path}/t_out", verbose=False), rows)
            assert get(f"{self.tmp_path}/t_out/@chunk_count") == 3

            clique.make_query(f"insert into `<append=%false>{self.tmp_path}/t_in` select * from `{self.tmp_path}/t_in`",
                              settings={"parallel_distributed_insert_select": 1})
            assert_items_equal(read_table(f"{self.tmp_path}/t_in", verbose=False), rows)

            query = f'create table "{self.tmp_path}/s_out" engine YtTable() as select * from "{self.tmp_path}/t_in"'
            clique.make_query(query, settings=settings)
            assert_items_equal(read_table(f"{self.tmp_path}/s_out", verbose=False), rows)

    @authors("ivanzhukov", "gudqeit")
    def test_join_with_locks(self):
        create(
            "table",
            f"{self.tmp_path}/t1",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "lhs", "type": "string", "required": True},
                ]
            },
        )
        create(
            "table",
            f"{self.tmp_path}/t2",
            attributes={
                "schema": [
                    {"name": "key", "type": "int64", "required": True, "sort_order": "ascending"},
                    {"name": "rhs", "type": "string", "required": True},
                ]
            },
        )
        lhs_rows = [
            [{"key": 1, "lhs": "foo1"}],
            [{"key": 2, "lhs": "foo2"}, {"key": 3, "lhs": "foo3"}],
            [{"key": 4, "lhs": "foo4"}],
        ]
        rhs_rows = [
            [{"key": 1, "rhs": "bar1"}, {"key": 2, "rhs": "bar2"}],
            [{"key": 3, "rhs": "bar3"}, {"key": 4, "rhs": "bar4"}],
        ]

        for rows in lhs_rows:
            write_table(f"<append=%true>{self.tmp_path}/t1", rows)
        for rows in rhs_rows:
            write_table(f"<append=%true>{self.tmp_path}/t2", rows)

        with Clique(1) as clique:
            expected = [
                {"key": 1, "lhs": "foo1", "rhs": "bar1"},
                {"key": 2, "lhs": "foo2", "rhs": "bar2"},
                {"key": 3, "lhs": "foo3", "rhs": "bar3"},
                {"key": 4, "lhs": "foo4", "rhs": "bar4"},
            ]

            # Test without any interruption
            query = (f"select key, lhs, rhs from `{self.tmp_path}/t1` t1 join `{self.tmp_path}/t2` t2 "
                     "on t1.key = t2.key order by key")
            settings = {"chyt.execution.table_read_lock_mode": "sync"}
            assert clique.make_query(query, settings=settings) == expected

            # Test with table removing during the query
            def remove_tables():
                wait_breakpoint("join")

                remove(f"{self.tmp_path}/t1")
                remove(f"{self.tmp_path}/t2")

                release_breakpoint("join")

            thread = threading.Thread(target=remove_tables)
            thread.start()

            settings = {
                "chyt.execution.table_read_lock_mode": "sync",
                "chyt.testing.chunk_spec_fetcher_breakpoint": get_breakpoint_node("join"),
            }

            query = (f"select key, lhs, rhs from `{self.tmp_path}/t1` t1 join (select * from `{self.tmp_path}/t2`) t2 "
                     "on t1.key = t2.key order by key")
            assert clique.make_query(query, settings=settings) == expected

            thread.join()

    @authors("ivanzhukov", "gudqeit")
    def test_read_for_link(self):
        create("table", f"{self.tmp_path}/t_in1", attributes={"schema": [{"name": "a", "type": "int64"}]})
        rows = [{"a": i} for i in range(10)]
        write_table(f"{self.tmp_path}/t_in1", rows, verbose=False)

        create("table", f"{self.tmp_path}/t_in2", attributes={"schema": [{"name": "a", "type": "int64"}]})

        link(f"{self.tmp_path}/t_in1", f"{self.tmp_path}/link")

        with Clique(1) as clique:
            def change_link():
                wait_breakpoint("link")

                link(f"{self.tmp_path}/t_in2", f"{self.tmp_path}/link", force=True)
                assert read_table(f"{self.tmp_path}/link") == []
                remove(f"{self.tmp_path}/t_in1")

                release_breakpoint("link")

            thread = threading.Thread(target=change_link)
            thread.start()

            settings = {
                "chyt.execution.table_read_lock_mode": "sync",
                "chyt.testing.chunk_spec_fetcher_breakpoint": get_breakpoint_node("link"),
            }

            query = f"select * from `{self.tmp_path}/link`"
            result = clique.make_query(query, settings=settings)
            assert_items_equal(result, rows)

            thread.join()

    @authors("ivanzhukov", "gudqeit")
    def test_yt_tables_function(self):
        create("map_node", f"{self.tmp_path}/dir")

        def create_test_table(path, table_num):
            create(
                "table",
                path,
                attributes={
                    "schema": [
                        {"name": "a", "type": "int64"},
                    ],
                },
            )
            write_table(path, [{"a": table_num}])

        create_test_table(f"{self.tmp_path}/dir/t0", 0)
        create_test_table(f"{self.tmp_path}/dir/t1", 1)

        with Clique(1) as clique:
            def remove_tables():
                wait_breakpoint("yt_tables")

                remove(f"{self.tmp_path}/dir/t0")
                remove(f"{self.tmp_path}/dir/t1")

                release_breakpoint("yt_tables")

            thread = threading.Thread(target=remove_tables)
            thread.start()

            settings = {
                "chyt.execution.table_read_lock_mode": "sync",
                "chyt.testing.chunk_spec_fetcher_breakpoint": get_breakpoint_node("yt_tables"),
            }

            query = f"select * from ytTables('{self.tmp_path}/dir/t0', '{self.tmp_path}/dir/t1') order by a"
            assert clique.make_query(query, settings=settings) == [{"a": 0}, {"a": 1}]

            thread.join()

    @with_tablet_cell
    @authors("buyval01")
    @pytest.mark.parametrize("use_single_transaction", [False, True])
    def test_dynamic_insert_write_transaction(self, use_single_transaction):
        source = f"{self.tmp_path}/source"
        target = f"{self.tmp_path}/target"
        rows = [{"key": key, "value": key * 2} for key in range(6)]
        schema = [
            {"name": "key", "type": "int64"},
            {"name": "value", "type": "int64"},
        ]
        create("table", source, attributes={"schema": schema})
        write_table(source, rows[:3])
        write_table(f"<append=%true>{source}", rows[3:])
        create_dynamic_table(target, schema=[dict(schema[0], sort_order="ascending"), schema[1]])
        sync_mount_table(target)

        settings = {
            "max_insert_threads": 1,
            "parallel_distributed_insert_select": int(use_single_transaction),
            "chyt.dynamic_table.max_rows_per_write": 2,
        }
        if use_single_transaction:
            settings["chyt.dynamic_table.use_single_transaction"] = 1

        config_patch = {"yt": {"subquery": {"min_data_weight_per_subquery": 1}}}
        with Clique(2, config_patch=config_patch) as clique:
            if use_single_transaction:
                with raises_yt_error("A single write transaction requires full atomicity"):
                    clique.make_query(
                        f"insert into `{target}` values (1, 2)",
                        settings={**settings, "chyt.dynamic_table.transaction_atomicity": "none"},
                    )
                assert select_rows(f"* from [{target}]") == []

            clique.make_query(
                f"insert into `{target}` select * from `{source}`", settings=settings
            )
            assert_items_equal(select_rows(f"* from [{target}]"), rows)

            with raises_yt_error("Testing exception in writer finish"):
                clique.make_query(
                    f"insert into `{target}` select key + 10, value from `{source}`",
                    settings={**settings, "chyt.testing.throw_exception_in_writer_finish": 1},
                )

            expected_rows = rows if use_single_transaction else rows + [
                {**row, "key": row["key"] + 10} for row in rows
            ]
            assert_items_equal(select_rows(f"* from [{target}]"), expected_rows)

    @with_tablet_cell
    @authors("ivanzhukov", "gudqeit")
    @pytest.mark.parametrize("table_read_lock_mode", ["none", "sync"])
    def test_read_for_dynamic_table(self, table_read_lock_mode):
        with Clique(1, config_patch=self.get_config_for_dynamic_table_tests()) as clique:
            create(
                "table",
                f"{self.tmp_path}/dt",
                attributes={
                    "dynamic": True,
                    "schema": [
                        {"name": "key", "type": "int64", "sort_order": "ascending"},
                        {"name": "value", "type": "string"},
                    ],
                    "enable_dynamic_store_read": True,
                    "dynamic_store_auto_flush_period": yson.YsonEntity(),
                },
            )
            sync_mount_table(f"{self.tmp_path}/dt")

            data = [{"key": i, "value": "foo" + str(i)} for i in range(10)]

            for i in range(10):
                insert_rows(f"{self.tmp_path}/dt", [data[i]])

            extra_row = {"key": 10, "value": "foo10"}

            def edit_table():
                wait_breakpoint("dynamic")
                insert_rows(f"{self.tmp_path}/dt", [extra_row])
                release_breakpoint("dynamic")

            thread = threading.Thread(target=edit_table)
            thread.start()

            settings = {
                "chyt.execution.table_read_lock_mode": table_read_lock_mode,
                "chyt.testing.chunk_spec_fetcher_breakpoint": get_breakpoint_node("dynamic"),
            }

            query = f"select * from `{self.tmp_path}/dt` order by key"
            result = clique.make_query(query, settings=settings)

            if table_read_lock_mode == "sync":
                for row in result:
                    assert row in data

            elif table_read_lock_mode == "none":
                assert result == data + [extra_row]

            thread.join()

    @with_tablet_cell
    @authors("ivanzhukov", "gudqeit")
    @pytest.mark.parametrize("table_read_lock_mode", ["best_effort", "sync"])
    def test_locks_and_chunk_removing(self, table_read_lock_mode):
        create(
            "table",
            f"{self.tmp_path}/dt",
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        sync_mount_table(f"{self.tmp_path}/dt")

        data = [{"key": i, "value": "foo" + str(i)} for i in range(10)]
        insert_rows(f"{self.tmp_path}/dt", data)

        sync_unmount_table(f"{self.tmp_path}/dt")
        sync_mount_table(f"{self.tmp_path}/dt")

        with Clique(1, config_patch=self.get_config_for_dynamic_table_tests()) as clique:
            def remove_table():
                wait_breakpoint("stream")

                chunks = get(f"{self.tmp_path}/dt/@chunk_ids")
                assert len(chunks) == 1
                remove(f"{self.tmp_path}/dt")

                def chunk_is_removed():
                    try:
                        get("#{}".format(chunks[0]))
                        return False
                    except Exception:
                        return True

                wait(chunk_is_removed)

                release_breakpoint("stream")

            thread = threading.Thread(target=remove_table)
            thread.start()

            settings = {
                "chyt.execution.table_read_lock_mode": table_read_lock_mode,
                "chyt.testing.input_stream_factory_breakpoint": get_breakpoint_node("stream"),
            }

            query = f"select * from `{self.tmp_path}/dt` order by key"

            assert clique.make_query(query, settings=settings) == data

            thread.join()

    @authors("ivanzhukov", "gudqeit", "kvk1920")
    @pytest.mark.parametrize("table_read_lock_mode", ["none", "sync"])
    def test_concat_tables_range_function(self, table_read_lock_mode):
        create("map_node", f"{self.tmp_path}/test_dir")
        for table_index in range(1, 4):
            create(
                "table",
                f"{self.tmp_path}/test_dir/table_" + str(table_index),
                attributes={"schema": [{"name": "i", "type": "int64"}]},
            )
            write_table(f"{self.tmp_path}/test_dir/table_" + str(table_index), [{"i": table_index}])

        with Clique(1) as clique:
            def modify_tables():
                wait_breakpoint("concat")

                remove(f"{self.tmp_path}/test_dir/table_1")
                write_table(f"{self.tmp_path}/test_dir/table_2", [{"i": 4}])
                write_table(f"<append=%true>{self.tmp_path}/test_dir/table_3", [{"i": 5}])

                release_breakpoint("concat")

            thread = threading.Thread(target=modify_tables)
            thread.start()

            settings = {
                "chyt.execution.table_read_lock_mode": table_read_lock_mode,
                "chyt.testing.concat_table_range_breakpoint": get_breakpoint_node("concat"),
            }

            query = f"select * from concatYtTablesRange('{self.tmp_path}/test_dir', 'table_1') order by i"

            if table_read_lock_mode == "none":
                # Table contents were [1], [2] and [3] before requests.
                # The first table was removed.
                # The second table was fully rewritten with [4].
                # Additional row [5] was appended to the third table so its
                # content became [3, 5].
                # Therefore, expected result is [] + [4] + [3, 5] = [3, 4, 5]
                # because of sort.
                assert clique.make_query(query, settings=settings) == [{"i": 3}, {"i": 4}, {"i": 5}]
            elif table_read_lock_mode == "sync":
                assert clique.make_query(query, settings=settings) == [{"i": 1}, {"i": 2}, {"i": 3}]

            thread.join()

    @authors("ivanzhukov", "gudqeit")
    @pytest.mark.parametrize("table_read_lock_mode", ["none", "sync"])
    def test_yt_list_nodes(self, table_read_lock_mode):
        create("map_node", f"{self.tmp_path}/test_dir")
        for table_index in range(1, 3):
            create(
                "table",
                f"{self.tmp_path}/test_dir/table_" + str(table_index),
                attributes={"schema": [{"name": "i", "type": "int64"}], "annotation": "A"},
            )

        with Clique(1) as clique:
            def edit_test_dir():
                wait_breakpoint("list_nodes")

                yt_commands.set(f"{self.tmp_path}/test_dir/table_1/@annotation", "B")
                # NB: set of "annotation" attribute doesn't change revision so
                # use write_table here to make ListDir() implementation to
                # notice node change between list and lock.
                write_table(f"{self.tmp_path}/test_dir/table_1", [{"i": 23}])
                remove(f"{self.tmp_path}/test_dir/table_2")
                create(
                    "table",
                    f"{self.tmp_path}/test_dir/table_3",
                    attributes={"schema": [{"name": "i", "type": "int64"}]},
                )

                release_breakpoint("list_nodes")

            thread = threading.Thread(target=edit_test_dir)
            thread.start()

            settings = {
                "chyt.execution.table_read_lock_mode": table_read_lock_mode,
                "chyt.testing.list_dirs_breakpoint": get_breakpoint_node("list_nodes"),
            }

            query = f"select $path, annotation from ytListNodes('{self.tmp_path}/test_dir') order by $path"

            if table_read_lock_mode == "none":
                expected = [
                    {"$path": f"{self.tmp_path}/test_dir/table_1", "annotation": "A"},
                    {"$path": f"{self.tmp_path}/test_dir/table_2", "annotation": "A"}
                ]
            elif table_read_lock_mode == "sync":
                # ytListNodes(D) consists of 3 steps:
                # 1. acquire snapshot lock for map-node D;
                # 2. execute "list" verb to get D's children with attributes;
                # 3. acquire snapshot locks for children if needed.
                # In Cypress, snapshot lock for map-node prolongs lifetime for
                # its children but _not_ locks them. So children set is not
                # changed between steps (1) and (3) but children's attributes
                # may be changed before children are locked.
                # In Sequoia, snapshot lock for map-node doesn't prolongs
                # children lifetime so it's necessary to acquire lock for every
                # children and filter out those children which were removed
                # after fetched via "list" verb. Sequoia implementation is more
                # consistent that Cypress one: after every child is locked
                # child's revision is checked and attributes are re-read if
                # there is a chance that they're obsolete.
                if self.USE_SEQUOIA:
                    # Attribute revisions of "table_1" was changed between
                    # attribute fetch and lock acquisition so its annotation was
                    # re-read. Hence, annotation in query result is actual.
                    # "table_2" had been removed after it's listed but before
                    # it's locked. Such situations still shouldn't cause resolve
                    # errors during query execution.
                    expected = [{"$path": f"{self.tmp_path}/test_dir/table_1", "annotation": "B"}]
                else:
                    # Annotation of "table_1" was changed before lock is
                    # acquired but attributes were read before lock acquisition
                    # to reduce number of requests to master server. It's a bit
                    # inconsistent but this behavior has been existed for too
                    # long so it should be ok.
                    # "table_2" had been removed before it's locked but snapshot
                    # lock of test_dir prolonged its lifetime.
                    expected = [
                        {"$path": f"{self.tmp_path}/test_dir/table_1", "annotation": "A"},
                        {"$path": f"{self.tmp_path}/test_dir/table_2", "annotation": "A"},
                    ]

            assert clique.make_query(query, settings=settings) == expected

            thread.join()


class TestQueryWithExternalTransaction(ClickHouseTestBase):
    class ChytParentTransaction:
        def __init__(self):
            self.tx = None

        def __enter__(self):
            self.tx = start_transaction(timeout=60000)
            return (self.tx, {"param__yt_transaction_id": self.tx})

        def __exit__(self, type, value, traceback):
            abort_transaction(self.tx)

    @authors("ivanzhukov", "buyval01")
    def test_read(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "i", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"i": 1}])

        with Clique(2) as clique:
            with self.ChytParentTransaction() as (tx, tx_settings):
                node_id = lock(f"{self.tmp_path}/t", tx=tx, mode="snapshot")['node_id']
                write_table(f"<append=%true>{self.tmp_path}/t", [{"i": 2}])
                assert clique.make_query(f"select * from `{self.tmp_path}/t`", settings=tx_settings) == [{"i": 1}]
                time.sleep(5)
                # There are no hanging locks left.
                assert get(f"#{node_id}/@lock_count") == 1

    @authors("ivanzhukov", "buyval01")
    def test_write(self):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "i", "type": "int64"}]})
        write_table(f"{self.tmp_path}/t", [{"i": 1}])

        create("table", f"{self.tmp_path}/tt", attributes={"schema": [{"name": "i", "type": "int64"}]})

        with Clique(2) as clique:
            cached_instances = set()

            # Mutating queries within an external transaction should not invalidate clique's cache.
            # After each such query, we need to check the cache on every instance.
            def check_cache_hit():
                clique.wait_instance_count(2)
                for inst in clique.get_active_instances():
                    for _ in range(1 if str(inst) in cached_instances else 2):
                        cache_hit_counter = clique.get_profiler_counter(
                            "clickhouse/yt/object_attribute_cache/hit",
                            instance_id=inst.attributes["job_cookie"],
                        )
                        cache_miss_counter = clique.get_profiler_counter(
                            "clickhouse/yt/object_attribute_cache/miss",
                            instance_id=inst.attributes["job_cookie"],
                        )

                        clique.make_direct_query(inst, f"select * from `{self.tmp_path}/t`")

                        wait(lambda: cache_miss_counter.get_delta() != 0 or
                             cache_hit_counter.get_delta() > 0)
                        if str(inst) in cached_instances:
                            assert cache_miss_counter.get_delta() == 0
                        cached_instances.add(str(inst))

            # Populate cache.
            check_cache_hit()

            with self.ChytParentTransaction() as (tx, tx_settings):
                query = f"insert into `{self.tmp_path}/tt` select * from `{self.tmp_path}/t`"
                clique.make_query(query, settings=config_update({"parallel_distributed_insert_select": 1}, tx_settings))
                assert read_table(f"{self.tmp_path}/tt", tx=tx) == [{"i": 1}]
                assert read_table(f"{self.tmp_path}/tt") == []

            check_cache_hit()

            with self.ChytParentTransaction() as (tx, tx_settings):
                query = f'insert into "{self.tmp_path}/t" (*) values (3)'
                clique.make_query(query, settings=tx_settings)
                assert read_table(f"{self.tmp_path}/t", tx=tx) == [{"i": 1}, {"i": 3}]
                assert read_table(f"{self.tmp_path}/t") == [{"i": 1}]

            check_cache_hit()

            with self.ChytParentTransaction() as (tx, tx_settings):
                query = f'create table "{self.tmp_path}/t_copy" engine YtTable() as select * from "{self.tmp_path}/t"'
                clique.make_query(query, settings=tx_settings)
                assert exists(f"{self.tmp_path}/t_copy", tx=tx)
                assert not exists(f"{self.tmp_path}/t_copy")

            check_cache_hit()

            with self.ChytParentTransaction() as (tx, tx_settings):
                query = f'truncate table "{self.tmp_path}/t"'
                clique.make_query(query, settings=tx_settings)
                assert read_table(f"{self.tmp_path}/t", tx=tx) == []
                assert read_table(f"{self.tmp_path}/t") == [{"i": 1}]

            check_cache_hit()

            with self.ChytParentTransaction() as (tx, tx_settings):
                query = f'rename table "{self.tmp_path}/t" to "{self.tmp_path}/t_renamed"'
                clique.make_query(query, settings=tx_settings)
                assert not exists(f"{self.tmp_path}/t", tx=tx)
                assert exists(f"{self.tmp_path}/t_renamed", tx=tx)
                assert exists(f"{self.tmp_path}/t")
                assert not exists(f"{self.tmp_path}/t_renamed")

            check_cache_hit()

            with self.ChytParentTransaction() as (tx, tx_settings):
                query = f'drop table "{self.tmp_path}/t"'
                clique.make_query(query, settings=tx_settings)
                assert not exists(f"{self.tmp_path}/t", tx=tx)
                assert exists(f"{self.tmp_path}/t")

            check_cache_hit()


@enable_sequoia
class TestClickHouseAtomicitySequoia(TestClickHouseAtomicity):
    pass


@enable_sequoia
class TestQueryWithExternalTransactionSequoia(TestQueryWithExternalTransaction):
    pass
