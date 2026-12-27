from base import (ClickHouseTestBase, ClickHouseTestBaseWithSharedClique, Clique,
                  enable_sequoia, with_tablet_cell)
from helpers import get_disabled_cache_config

from yt_commands import (create_dynamic_table, set, get, read_table, write_table, authors,
                         sync_mount_table, insert_rows, create, sync_unmount_table, raises_yt_error,
                         generate_timestamp, sync_flush_table, sync_compact_table, sync_freeze_table)

from yt.common import YtError

from yt.test_helpers import assert_items_equal

import yt.yson as yson

import pytest
import time


class DynamicTablesTestBase:
    DELTA_CHYT_CONFIG = {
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

    @staticmethod
    def _create_simple_dynamic_table(path, sort_order="ascending", **attributes):
        attributes["dynamic_store_auto_flush_period"] = yson.YsonEntity()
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


@with_tablet_cell
class TestClickHouseDynamicTables(DynamicTablesTestBase, ClickHouseTestBaseWithSharedClique):
    NUM_TEST_PARTITIONS = 2

    @authors("ivanzhukov", "max42")
    def test_simple(self, clique):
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

        assert clique.make_query(f"select * from `{self.tmp_path}/dt` order by key") == data
        assert clique.make_query(f"select value from `{self.tmp_path}/dt` where key == 5 order by key") == [{"value": "foo5"}]
        assert clique.make_query(f"select key from `{self.tmp_path}/dt` where value == 'foo7' order by key") == [{"key": 7}]

        sync_unmount_table(f"{self.tmp_path}/dt")

        assert clique.make_query(f"select * from `{self.tmp_path}/dt` order by key") == data
        assert clique.make_query(f"select value from `{self.tmp_path}/dt` where key == 5 order by key") == [{"value": "foo5"}]
        assert clique.make_query(f"select key from `{self.tmp_path}/dt` where value == 'foo7' order by key") == [{"key": 7}]

        sync_mount_table(f"{self.tmp_path}/dt")

        assert clique.make_query(f"select * from `{self.tmp_path}/dt` order by key") == data
        assert clique.make_query(f"select value from `{self.tmp_path}/dt` where key == 5 order by key") == [{"value": "foo5"}]
        assert clique.make_query(f"select key from `{self.tmp_path}/dt` where value == 'foo7' order by key") == [{"key": 7}]

        with raises_yt_error("CHYT-462"):
            settings = {
                "chyt.prewhere.prefilter_data_slices": 1,
            }
            assert clique.make_query(f"select value from `{self.tmp_path}/dt` prewhere key == 5 order by key", settings=settings) == [
                {"value": "foo5"}
            ]

    @authors("buyval01")
    def test_key_condition_with_empty_integer_slice(self, clique):
        table = f"{self.tmp_path}/dt"
        self._create_simple_dynamic_table(
            table,
            enable_compaction_and_partitioning=False,
            enable_dynamic_store_read=False,
        )
        sync_mount_table(table)

        # The first chunk overlaps both singleton chunks, creating a slice for (1, 2).
        for keys in ([0, 3], [1], [2]):
            insert_rows(table, [{"key": key, "value": str(key)} for key in keys])
            sync_flush_table(table)

        assert clique.make_query(
            f"select key from `{table}` where key >= 1 order by key",
            settings={
                "chyt.dynamic_table.enable_dynamic_store_read": 0,
                "chyt.execution.enable_min_max_filtering": 0,
                "chyt.execution.enable_read_range_inferring": 0,
                "chyt.make_upper_bound_inclusive": 1,
                "optimize_move_to_prewhere": 0,
            },
        ) == [{"key": 1}, {"key": 2}, {"key": 3}]

    @authors("ivanzhukov", "achulkov2")
    def test_simple_ordered_table(self, clique):
        create(
            "table",
            f"{self.tmp_path}/dt",
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "data", "type": "string"},
                ],
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        sync_mount_table(f"{self.tmp_path}/dt")

        data = [{"data": f"foo{i}"} for i in range(10)]

        for i in range(0, 2):
            insert_rows(f"{self.tmp_path}/dt", [data[i]])

        sync_flush_table(f"{self.tmp_path}/dt")

        for i in range(2, 5):
            insert_rows(f"{self.tmp_path}/dt", [data[i]])

        sync_flush_table(f"{self.tmp_path}/dt")

        for i in range(5, 10):
            insert_rows(f"{self.tmp_path}/dt", [data[i]])

        # Two chunks + dynamic stores.

        range_specifier = "{lower_limit={tablet_index=0; row_index=3};upper_limit={tablet_index=0; row_index=8}}"

        assert clique.make_query(f"select * from `{self.tmp_path}/dt` order by data") == data
        assert clique.make_query(f"select * from `{self.tmp_path}/dt` where data == 'foo7'") == [data[7]]
        assert clique.make_query(f"select * from `<ranges=[{range_specifier}]>{self.tmp_path}/dt` order by data") == data[3:8]

        sync_unmount_table(f"{self.tmp_path}/dt")
        # Now everything is flushed. There is still an empty dynamic store though.

        assert clique.make_query(f"select * from `{self.tmp_path}/dt` order by data") == data
        assert clique.make_query(f"select * from `{self.tmp_path}/dt` where data == 'foo7'") == [data[7]]
        assert clique.make_query(f"select * from `<ranges=[{range_specifier}]>{self.tmp_path}/dt` order by data") == data[3:8]

        sync_mount_table(f"{self.tmp_path}/dt")

        assert clique.make_query(f"select * from `{self.tmp_path}/dt` order by data") == data
        assert clique.make_query(f"select * from `{self.tmp_path}/dt` where data == 'foo7'") == [data[7]]
        assert clique.make_query(f"select * from `<ranges=[{range_specifier}]>{self.tmp_path}/dt` order by data") == data[3:8]

    @authors("ivanzhukov", "achulkov2")
    def test_ordered_table_partial_select(self, clique):
        schema = [
            {"name": "data1", "type": "string"},
            {"name": "data2", "type": "string"},
            {"name": "data3", "type": "string"},
        ]

        create(
            "table",
            f"{self.tmp_path}/dt",
            attributes={
                "dynamic": True,
                "schema": schema,
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        sync_mount_table(f"{self.tmp_path}/dt")

        data = [{"data1": f"foo{i}", "data2": f"foo2-{i}", "data3": f"foo3-{i}"} for i in range(10)]

        for i in range(0, 2):
            insert_rows(f"{self.tmp_path}/dt", [data[i]])

        sync_flush_table(f"{self.tmp_path}/dt")

        for i in range(2, 5):
            insert_rows(f"{self.tmp_path}/dt", [data[i]])

        sync_flush_table(f"{self.tmp_path}/dt")

        for i in range(5, 10):
            insert_rows(f"{self.tmp_path}/dt", [data[i]])

        # Two chunks + dynamic stores.

        assert clique.make_query(f"select `data1`, `data3` from `{self.tmp_path}/dt` order by data1") == [{"data1": row["data1"], "data3": row["data3"]} for row in data]

    @authors("ivanzhukov", "achulkov2")
    def test_ordered_table_concat(self, clique):
        schema = [
            {"name": "data", "type": "string"},
        ]

        create(
            "table",
            f"{self.tmp_path}/dt",
            attributes={
                "dynamic": True,
                "schema": schema,
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        sync_mount_table(f"{self.tmp_path}/dt")

        data = [{"data": f"foo{i}"} for i in range(10)]

        for i in range(0, 2):
            insert_rows(f"{self.tmp_path}/dt", [data[i]])

        sync_flush_table(f"{self.tmp_path}/dt")

        for i in range(2, 5):
            insert_rows(f"{self.tmp_path}/dt", [data[i]])

        sync_flush_table(f"{self.tmp_path}/dt")

        for i in range(5, 10):
            insert_rows(f"{self.tmp_path}/dt", [data[i]])

        # Two chunks + dynamic stores.

        create("table", f"{self.tmp_path}/st", attributes={"schema": schema}, force=True)
        write_table(f"{self.tmp_path}/st", data)

        assert clique.make_query(f"select * from concatYtTables(`{self.tmp_path}/dt`) order by data") == data
        assert clique.make_query(f"select * from concatYtTables(`{self.tmp_path}/dt`, `{self.tmp_path}/dt`) order by data") == sorted(data * 2, key=lambda row: row["data"])
        assert clique.make_query(f"select * from concatYtTables(`{self.tmp_path}/dt`, `{self.tmp_path}/st`) order by data") == sorted(data * 2, key=lambda row: row["data"])
        assert clique.make_query(f"select * from concatYtTables(`{self.tmp_path}/st`, `{self.tmp_path}/dt`) order by data") == sorted(data * 2, key=lambda row: row["data"])

    @authors("ivanzhukov", "dakovalkov")
    def test_ordered_table_insert(self, clique):
        create(
            "table",
            f"{self.tmp_path}/dt",
            attributes={
                "dynamic": True,
                "schema": [{"name": "data", "type": "string"}],
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        sync_mount_table(f"{self.tmp_path}/dt")

        clique.make_query(f"insert into `{self.tmp_path}/dt` select 'abcd' as data")
        assert clique.make_query(f"select data from `{self.tmp_path}/dt`") == [{"data": "abcd"}]

    @authors("ivanzhukov", "dakovalkov")
    @pytest.mark.skipif(True, reason="CHYT-506")
    def test_ordered_table_virtual_columns(self, clique):
        schema = [
            {"name": "data", "type": "string"},
        ]

        create(
            "table",
            f"{self.tmp_path}/dt",
            attributes={
                "dynamic": True,
                "schema": schema,
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        sync_mount_table(f"{self.tmp_path}/dt")

        insert_rows(f"{self.tmp_path}/dt", [{"data": "abcd_1"}])
        sync_flush_table(f"{self.tmp_path}/dt")

        insert_rows(f"{self.tmp_path}/dt", [{"data": "abcd_2"}])

        # One chunks + dynamic stores.

        create("table", f"{self.tmp_path}/st", attributes={"schema": schema}, force=True)
        write_table(f"{self.tmp_path}/st", [{"data": "abcd_3"}])

        query = f'''
            select data, $table_name, $table_path, $table_index
            from ytTables('{self.tmp_path}/dt', '{self.tmp_path}/st')
            order by data
        '''
        assert clique.make_query(query) == [
            {"data": "abcd_1", "$table_name": "dt", "$table_path": f"{self.tmp_path}/dt", "$table_index": 0},
            {"data": "abcd_2", "$table_name": "dt", "$table_path": f"{self.tmp_path}/dt", "$table_index": 0},
            {"data": "abcd_3", "$table_name": "st", "$table_path": f"{self.tmp_path}/st", "$table_index": 1},
        ]

    @authors("ivanzhukov", "dakovalkov")
    @pytest.mark.timeout(150)
    def test_write_to_dynamic_table(self, clique):
        self._create_simple_dynamic_table(f"{self.tmp_path}/t", enable_dynamic_store_read=True)
        sync_mount_table(f"{self.tmp_path}/t")

        clique.make_query(f"insert into `{self.tmp_path}/t` select number as key, toString(number) as value from numbers(10) "
                          "order by key")
        assert read_table(f"{self.tmp_path}/t") == [{"key": i, "value": str(i)} for i in range(10)]

        clique.make_query(
            f"insert into `{self.tmp_path}/t` select number as key, toString(number) as value from numbers(25000)"
        )
        rows = [{"key": i, "value": str(i)} for i in range(25000)]
        # Somehow select * from ... works faster than read_table.
        written_rows = clique.make_query(f"select * from `{self.tmp_path}/t` order by key", verbose=False)
        # "assert rows == written_rows" is a bad idea. In case of error printing diff will take too long.
        # These checks can detect simple failures and avoid printing 500'000 rows.
        assert len(rows) == len(written_rows)
        assert rows[0] == written_rows[0]
        assert rows[-1] == written_rows[-1]
        rows_are_equal = rows == written_rows
        assert rows_are_equal

        with raises_yt_error("Overriding dynamic tables"):
            clique.make_query(
                f"insert into `<append=%false>{self.tmp_path}/t` select number as key, "
                "toString(number) as value from numbers(10)")

    @authors("ivanzhukov", "dakovalkov")
    def test_write_to_unmounted_dynamic_table(self, clique):
        self._create_simple_dynamic_table(f"{self.tmp_path}/t", enable_dynamic_store_read=True)

        # To speed up the test we disable the backoff timeout.
        fast_error_settings = {"chyt.dynamic_table.write_retry_backoff": 0}
        with pytest.raises(YtError):
            clique.make_query(
                f"insert into `{self.tmp_path}/t` select number as key, toString(number) as value from numbers(10)",
                settings=fast_error_settings,
            )

        t = clique.make_async_query(
            f"insert into `{self.tmp_path}/t` select number as key, toString(number) as value from numbers(20) "
            "order by key"
        )
        time.sleep(2)
        sync_mount_table(f"{self.tmp_path}/t")
        t.join()
        assert read_table(f"{self.tmp_path}/t") == [{"key": i, "value": str(i)} for i in range(20)]


class TestClickHouseDynamicTablesDedicated(DynamicTablesTestBase, ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 4

    # Tests below are obtained from similar already existing tests on dynamic tables.

    @with_tablet_cell
    @authors("ivanzhukov", "max42")
    @pytest.mark.timeout(240)
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_map_on_dynamic_table(self, instance_count):
        self._create_simple_dynamic_table(f"{self.tmp_path}/t", sort_order="ascending")
        set(f"{self.tmp_path}/t/@min_compaction_store_count", 5)

        rows = [{"key": i, "value": str(i)} for i in range(10)]
        sync_mount_table(f"{self.tmp_path}/t")
        insert_rows(f"{self.tmp_path}/t", rows)
        sync_unmount_table(f"{self.tmp_path}/t")

        with Clique(instance_count) as clique:
            assert_items_equal(clique.make_query(f"select * from `{self.tmp_path}/t`"), rows)

            rows1 = [{"key": i, "value": str(i + 1)} for i in range(3)]
            sync_mount_table(f"{self.tmp_path}/t")
            insert_rows(f"{self.tmp_path}/t", rows1)
            sync_unmount_table(f"{self.tmp_path}/t")

            rows2 = [{"key": i, "value": str(i + 2)} for i in range(2, 6)]
            sync_mount_table(f"{self.tmp_path}/t")
            insert_rows(f"{self.tmp_path}/t", rows2)
            sync_unmount_table(f"{self.tmp_path}/t")

            rows3 = [{"key": i, "value": str(i + 3)} for i in range(7, 8)]
            sync_mount_table(f"{self.tmp_path}/t")
            insert_rows(f"{self.tmp_path}/t", rows3)
            sync_unmount_table(f"{self.tmp_path}/t")

            assert len(get(f"{self.tmp_path}/t/@chunk_ids")) == 4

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
            update(rows2)
            update(rows3)

            assert_items_equal(clique.make_query(f"select * from `{self.tmp_path}/t`"), rows)

    @with_tablet_cell
    @authors("ivanzhukov", "max42")
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_dynamic_table_timestamp(self, instance_count):
        self._create_simple_dynamic_table(f"{self.tmp_path}/t", enable_dynamic_store_read=False)

        rows = [{"key": i, "value": str(i)} for i in range(2)]
        sync_mount_table(f"{self.tmp_path}/t")
        insert_rows(f"{self.tmp_path}/t", rows)

        time.sleep(1)
        ts = generate_timestamp()

        sync_flush_table(f"{self.tmp_path}/t")
        insert_rows(f"{self.tmp_path}/t", [{"key": i, "value": str(i + 1)} for i in range(2)])
        sync_flush_table(f"{self.tmp_path}/t")
        sync_compact_table(f"{self.tmp_path}/t")

        settings = {"chyt.dynamic_table.enable_dynamic_store_read": 0}

        with Clique(instance_count) as clique:
            assert_items_equal(clique.make_query(f"select * from `<timestamp=%s>{self.tmp_path}/t`" % ts, settings=settings), rows)

            # TODO(max42): these checks are not working for now but TBH I can't imagine
            # anybody using dynamic table timestamps in CHYT.
            # To make them work, invoke ValidateDynamicTableTimestamp helper somewhere
            # in table preparation pipeline. Note that required table attributes are
            # taken from cache, thus are stale.
            #
            # with pytest.raises(YtError):
            #     clique.make_query("select * from `<timestamp=%s>//tmp/t`" % MinTimestamp)
            # insert_rows("//tmp/t", rows)
            # with pytest.raises(YtError):
            #     clique.make_query("select * from `<timestamp=%s>//tmp/t`" % generate_timestamp())

    @with_tablet_cell
    @authors("ivanzhukov", "max42")
    @pytest.mark.parametrize("instance_count", [1, 2])
    def test_basic_read1(self, instance_count):
        self._create_simple_dynamic_table(f"{self.tmp_path}/t")
        set(f"{self.tmp_path}/t/@enable_dynamic_store_read", True)
        sync_mount_table(f"{self.tmp_path}/t")

        rows = [{"key": i, "value": str(i)} for i in range(300)]

        insert_rows(f"{self.tmp_path}/t", rows[:150])

        with Clique(instance_count) as clique:
            assert clique.make_query(f"select * from `{self.tmp_path}/t` order by key", verbose=False) == rows[:150]
            assert clique.make_query(f"select * from `{self.tmp_path}/t[10:50]` order by key", verbose=False) == rows[10:50]

            ts = generate_timestamp()
            ypath_with_ts = f"<timestamp={{}}>{self.tmp_path}/t".format(ts)

            insert_rows(f"{self.tmp_path}/t", rows[150:])

            assert clique.make_query(f"select * from `{self.tmp_path}/t` order by key", verbose=False) == rows
            assert clique.make_query("select * from `{}` order by key".format(ypath_with_ts),
                                     verbose=False) == rows[:150]

            sync_freeze_table(f"{self.tmp_path}/t")
            assert clique.make_query(f"select * from `{self.tmp_path}/t` order by key", verbose=False) == rows

    @with_tablet_cell
    @authors("ivanzhukov", "dakovalkov")
    @pytest.mark.parametrize("sorted", [True, False])
    def test_enable_dynamic_store_read(self, sorted):
        schema = [
            {"name": "key", "type": "int64"},
            {"name": "value", "type": "string"},
        ]
        if sorted:
            schema[0]["sort_order"] = "ascending"

        rows = [{"key": i, "value": str(i)} for i in range(30)]

        create("table", f"{self.tmp_path}/t", attributes={"schema": schema}, force=True)
        write_table(f"{self.tmp_path}/t", rows)

        create_dynamic_table(
            f"{self.tmp_path}/dyn_on",
            schema=schema,
            enable_dynamic_store_read=True,
            dynamic_store_auto_flush_period=yson.YsonEntity(),
        )
        sync_mount_table(f"{self.tmp_path}/dyn_on")
        insert_rows(f"{self.tmp_path}/dyn_on", rows)

        create_dynamic_table(
            f"{self.tmp_path}/dyn_off",
            schema=schema,
            enable_dynamic_store_read=False,
            dynamic_store_auto_flush_period=yson.YsonEntity(),
        )
        sync_mount_table(f"{self.tmp_path}/dyn_off")

        settings = {"chyt.dynamic_table.enable_dynamic_store_read": 0}

        with Clique(2, config_patch=get_disabled_cache_config()) as clique:
            assert clique.make_query(f"select * from `{self.tmp_path}/t` order by key") == rows
            assert clique.make_query(f"select * from `{self.tmp_path}/t` order by key", settings=settings) == rows

            assert clique.make_query(f"select * from `{self.tmp_path}/dyn_on` order by key") == rows
            assert clique.make_query(f"select * from `{self.tmp_path}/dyn_on` order by key", settings=settings) == []

            clique.make_query(
                f"insert into `{self.tmp_path}/dyn_off` select * from `{self.tmp_path}/dyn_on`",
                settings={"chyt.conversion.low_cardinality.mode": "from_statistics"},
            )
            query = f"select * from `{self.tmp_path}/dyn_off` order by key"
            with raises_yt_error("Dynamic store read for table"):
                clique.make_query(query)
            assert clique.make_query(query, settings=settings) == []

            sync_flush_table(f"{self.tmp_path}/dyn_off")
            assert clique.make_query(query, settings=settings) == rows


class TestClickHouseDynamicTablesFetchFromTablets(TestClickHouseDynamicTables):
    DELTA_CHYT_CONFIG = {
        "yt": {
            "settings": {
                "dynamic_table": {
                    "fetch_from_tablets": True,
                },
            },
        },
    }


class TestClickHouseDynamicTablesDedicatedFetchFromTablets(TestClickHouseDynamicTablesDedicated):
    DELTA_CHYT_CONFIG = {
        "yt": {
            "settings": {
                "dynamic_table": {
                    "fetch_from_tablets": True,
                },
            },
        },
    }


@enable_sequoia
class TestClickHouseDynamicTablesSequoia(TestClickHouseDynamicTables):
    pass


@enable_sequoia
class TestClickHouseDynamicTablesFetchFromTabletsSequoia(TestClickHouseDynamicTablesFetchFromTablets):
    pass


@enable_sequoia
class TestClickHouseDynamicTablesDedicatedSequoia(TestClickHouseDynamicTablesDedicated):
    pass


@enable_sequoia
class TestClickHouseDynamicTablesDedicatedFetchFromTabletsSequoia(
    TestClickHouseDynamicTablesDedicatedFetchFromTablets,
):
    pass
