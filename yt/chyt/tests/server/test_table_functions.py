from yt_commands import (create, authors, write_table, get, set,
                         raises_yt_error)

from base import ClickHouseTestBaseWithSharedClique, QueryFailedError, enable_sequoia

import yt.yson as yson


class TestTableFunctions(ClickHouseTestBaseWithSharedClique):
    NUM_TEST_PARTITIONS = 2

    @authors("ivanzhukov", "dakovalkov")
    def test_yt_list_dir(self, clique):
        create("map_node", f"{self.tmp_path}/dir")

        create(
            "table",
            f"{self.tmp_path}/dir/t0",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                ],
            },
        )
        create(
            "table",
            f"{self.tmp_path}/dir/t1",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                ],
            },
        )
        write_table(f"{self.tmp_path}/dir/t1", [{"a": 1}, {"a": 2}, {"a": 3}])

        create("map_node", f"{self.tmp_path}/dir/subdir")

        # Explicit attributes.
        query = f'''select $key, $path, type, dynamic, row_count from ytListNodes('{self.tmp_path}/dir') order by $key'''
        assert clique.make_query(query) == [
            {
                "$key": "subdir",
                "$path": f"{self.tmp_path}/dir/subdir",
                "type": "map_node",
                "dynamic": None,
                "row_count": None,
            },
            {
                "$key": "t0",
                "$path": f"{self.tmp_path}/dir/t0",
                "type": "table",
                "dynamic": 0,
                "row_count": 0,
            },
            {
                "$key": "t1",
                "$path": f"{self.tmp_path}/dir/t1",
                "type": "table",
                "dynamic": 0,
                "row_count": 3,
            },
        ]

        query = f'''select key from ytListTables('{self.tmp_path}/dir') order by key'''
        assert clique.make_query(query) == [{"key": "t0"}, {"key": "t1"}]

        # Implicit attributes and resource_usage attributes.
        query = f'''select $key, id, tablet_count, disk_space, compression_ratio
                from ytListTables('{self.tmp_path}/dir') order by $key'''
        assert clique.make_query(query) == [
            {
                "$key": "t0",
                "id": get(f"{self.tmp_path}/dir/t0/@id"),
                "tablet_count": 0,
                "disk_space": 0,
                "compression_ratio": 0,
            },
            {
                "$key": "t1",
                "id": get(f"{self.tmp_path}/dir/t1/@id"),
                "tablet_count": 0,
                "disk_space": get(f"{self.tmp_path}/dir/t1/@resource_usage/disk_space"),
                "compression_ratio": get(f"{self.tmp_path}/dir/t1/@compression_ratio"),
            },
        ]

        # Yson attributes.
        query = f'''select ConvertYson(resource_usage, 'text') as resource_usage from ytListTables('{self.tmp_path}/dir') order by $key'''
        resource_usages = [yson.loads(x["resource_usage"].encode()) for x in clique.make_query(query)]
        assert resource_usages == [
            get(f"{self.tmp_path}/dir/t0/@resource_usage"),
            get(f"{self.tmp_path}/dir/t1/@resource_usage"),
        ]

    @authors("ivanzhukov", "dakovalkov")
    def test_yt_list_dir_link(self, clique):
        create("map_node", f"{self.tmp_path}/dir")
        create("map_node", f"{self.tmp_path}/dir/subdir")
        create("table", f"{self.tmp_path}/dir/table")
        create("link", f"{self.tmp_path}/dir/table_link", attributes={"target_path": f"{self.tmp_path}/dir/table"})
        create("link", f"{self.tmp_path}/dir/subdir_link", attributes={"target_path": f"{self.tmp_path}/dir/subdir"})
        create("link", f"{self.tmp_path}/dir/broken_link", attributes={"target_path": "//this_path_does_not_exist"})

        query = f'''select $key, type from {{}}('{self.tmp_path}/dir') order by $key'''

        assert clique.make_query(query.format('ytListNodes')) == [
            {"$key": "broken_link", "type": "link"},
            {"$key": "subdir", "type": "map_node"},
            {"$key": "subdir_link", "type": "link"},
            {"$key": "table", "type": "table"},
            {"$key": "table_link", "type": "link"},
        ]

        assert clique.make_query(query.format('ytListTables')) == [
            {"$key": "table", "type": "table"},
        ]

        assert clique.make_query(query.format('ytListNodesL')) == [
            {"$key": "broken_link", "type": "link"},
            {"$key": "subdir", "type": "map_node"},
            {"$key": "subdir_link", "type": "map_node"},
            {"$key": "table", "type": "table"},
            {"$key": "table_link", "type": "table"},
        ]

        assert clique.make_query(query.format('ytListTablesL')) == [
            {"$key": "table", "type": "table"},
            {"$key": "table_link", "type": "table"},
        ]

        query = f'''select $key, key, type from ytListNodesL('{self.tmp_path}/dir') order by $key'''
        assert clique.make_query(query) == [
            {"$key": "broken_link", "key": "broken_link", "type": "link"},
            {"$key": "subdir", "key": "subdir", "type": "map_node"},
            {"$key": "subdir_link", "key": "subdir", "type": "map_node"},
            {"$key": "table", "key": "table", "type": "table"},
            {"$key": "table_link", "key": "table", "type": "table"},
        ]

    @authors("ivanzhukov", "dakovalkov")
    def test_yt_node_attributes(self, clique):
        create("table", f"{self.tmp_path}/t0")
        create("table", f"{self.tmp_path}/t1")
        create("link", f"{self.tmp_path}/link", attributes={"target_path": f"{self.tmp_path}/t1"})

        query = f'''select $key, key, type from ytNodeAttributes('{self.tmp_path}/t0')'''
        assert clique.make_query(query) == [
            {"$key": "t0", "key": "t0", "type": "table"},
        ]
        query = f'''select $key, key, type
                from ytNodeAttributes('{self.tmp_path}/t0', '{self.tmp_path}/t1', '{self.tmp_path}/t1', '{self.tmp_path}/link', '{self.tmp_path}/link&')'''
        assert clique.make_query(query) == [
            {"$key": "t0", "key": "t0", "type": "table"},
            {"$key": "t1", "key": "t1", "type": "table"},
            {"$key": "t1", "key": "t1", "type": "table"},
            {"$key": "link", "key": "t1", "type": "table"},
            {"$key": "link&", "key": "link", "type": "link"},
        ]

        with raises_yt_error(code=QueryFailedError):
            clique.make_query('select key from ytNodeAttributes()')

        with raises_yt_error(code=QueryFailedError):
            clique.make_query("select key from ytNodeAttributes('//this_table_does_not_exist')")

    @authors("ivanzhukov", "dakovalkov")
    def test_yt_list_log_tables(self, clique):
        def create_log_table(path, table_num):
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

        create("map_node", f"{self.tmp_path}/dir1")
        create("map_node", f"{self.tmp_path}/dir1/1d")
        create("map_node", f"{self.tmp_path}/dir1/1h")
        create("map_node", f"{self.tmp_path}/dir1/30min")
        create("map_node", f"{self.tmp_path}/dir1/stream")
        create("map_node", f"{self.tmp_path}/dir1/stream/5min")

        table_paths = [
            f"{self.tmp_path}/dir1/1d/2021-01-01",
            f"{self.tmp_path}/dir1/1d/2021-01-02",
            f"{self.tmp_path}/dir1/1h/2021-01-03T00:00:00",
            f"{self.tmp_path}/dir1/1h/2021-01-03T01:00:00",
            f"{self.tmp_path}/dir1/30min/2021-01-03T02:00:00",
            f"{self.tmp_path}/dir1/30min/2021-01-03T02:30:00",
            f"{self.tmp_path}/dir1/stream/5min/2021-01-03T03:00:00",
            f"{self.tmp_path}/dir1/stream/5min/2021-01-03T03:05:00",
        ]

        for path in table_paths:
            create("table", path)

        create("map_node", f"{self.tmp_path}/dir2")
        create("map_node", f"{self.tmp_path}/dir2/30min")

        create("map_node", f"{self.tmp_path}/dir3")

        query = f"select $path from ytListLogTables('{self.tmp_path}/dir1') order by $key"
        assert clique.make_query(query) == [{"$path": path} for path in table_paths]

        # Some time intervals already covered by existing tables.
        create("table", f"{self.tmp_path}/dir1/1h/2021-01-02T05:00:00")
        create("table", f"{self.tmp_path}/dir1/30min/2021-01-03T01:00:00")
        create("table", f"{self.tmp_path}/dir1/stream/5min/2021-01-03T02:30:00")
        create("table", f"{self.tmp_path}/dir1/stream/5min/2021-01-03T02:35:00")

        assert clique.make_query(query) == [{"$path": path} for path in table_paths]

        query = f"select $path from ytListLogTables('{self.tmp_path}/dir1', '2021-01-02') order by $key"
        assert clique.make_query(query) == [{"$path": path} for path in table_paths[1:]]

        query = f"select $path from ytListLogTables('{self.tmp_path}/dir1', '2021-01-02T20:00', '2021-01-03 02:40') order by $key"
        assert clique.make_query(query) == [{"$path": path} for path in table_paths[1:-2]]

        query = f"select $path from ytListLogTables('{self.tmp_path}/dir1', '', '2021-01-03 02:30') order by $key"
        assert clique.make_query(query) == [{"$path": path} for path in table_paths[:-3]]

        # Covers all 1d, 30min and 5min tables.
        create("table", f"{self.tmp_path}/dir1/1d/2021-01-03")

        query = f"select $path from ytListLogTables('{self.tmp_path}/dir1') order by $key"
        assert clique.make_query(query) == [
            {"$path": f"{self.tmp_path}/dir1/1d/2021-01-01"},
            {"$path": f"{self.tmp_path}/dir1/1d/2021-01-02"},
            {"$path": f"{self.tmp_path}/dir1/1d/2021-01-03"},
        ]

        query = f"select $path from ytListLogTables('{self.tmp_path}/dir2')"
        assert clique.make_query(query) == []

        create("file", f"{self.tmp_path}/dir2/30min/2021-01-03T01:00:00")

        assert clique.make_query(query) == []

        create("table", f"{self.tmp_path}/dir2/30min/2021-01-03T02:00:00")

        assert clique.make_query(query) == [
            {"$path": f"{self.tmp_path}/dir2/30min/2021-01-03T02:00:00"},
        ]

        with raises_yt_error(code=QueryFailedError):
            clique.make_query("select $path from ytListLogTables('//this_dir_does_not_exist')")

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f"select $path from ytListLogTables('{self.tmp_path}/dir3')")

        # Passing unix timestamps via toDateTime() should work correctly regardless of session timezone.
        # Range [1609624800, 1609639200] = [2021-01-02T22:00:00Z, 2021-01-03T02:00:00Z].
        query = f"select $path from ytListLogTables('{self.tmp_path}/dir1', toDateTime(1609624800), toDateTime(1609639200)) order by $key"
        assert clique.make_query(query, settings={"session_timezone": "Europe/Moscow"}) == [
            {"$path": f"{self.tmp_path}/dir1/1d/2021-01-02"},
            {"$path": f"{self.tmp_path}/dir1/1d/2021-01-03"},
        ]

    @authors("ivanzhukov", "iharbychyk")
    def test_yt_list_queue_exports(self, clique):
        queue_path = f"{self.tmp_path}/queue"
        queue_id = create(
            "table",
            queue_path,
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "data", "type": "string"},
                ],
            },
        )

        export_dir = f"{self.tmp_path}/export"
        create("map_node", export_dir)
        set(f"{export_dir}/@queue_static_export_destination", {"originating_queue_id": queue_id})

        cron_export_dir = f"{self.tmp_path}/cron_export"
        create("map_node", cron_export_dir)
        set(f"{cron_export_dir}/@queue_static_export_destination", {"originating_queue_id": queue_id})

        period = 3600
        set(f"{queue_path}/@static_export_config", {
            "default": {
                "export_directory": export_dir,
                "export_period": period * 1000,
            },
            "cron": {
                "export_directory": cron_export_dir,
                "export_cron_schedule": "0 * * * *",
            },
        })

        def create_export_table(unix_ts):
            path = f"{export_dir}/{unix_ts}-{period}"
            create(
                "table",
                path,
                attributes={
                    "schema": [
                        {"name": "a", "type": "int64"},
                    ],
                },
            )
            return path

        t0 = 1609459200  # 2021-01-01T00:00:00Z
        table_paths = [
            create_export_table(t0),
            create_export_table(t0 + period),
            create_export_table(t0 + 2 * period),
        ]

        query = f"select $path from ytListQueueExports('{export_dir}') order by $key"
        assert clique.make_query(query) == [{"$path": path} for path in table_paths]

        query = f"select $path from ytListQueueExports('{export_dir}', '2021-01-01T01:00:00') order by $key"
        assert clique.make_query(query) == [{"$path": path} for path in table_paths[1:]]

        query = f"select $path from ytListQueueExports('{export_dir}', '', '2021-01-01T02:00:00') order by $key"
        assert clique.make_query(query) == [{"$path": path} for path in table_paths[:-1]]

        query = (
            f"select $path from ytListQueueExports('{export_dir}', "
            "'2021-01-01T01:00:00', '2021-01-01T02:00:00') order by $key"
        )
        assert clique.make_query(query) == [{"$path": path} for path in table_paths[1:-1]]

        query = (
            f"select $path from ytListQueueExports('{export_dir}', "
            "'2021-01-01T00:15:00', '2021-01-01T02:25:00') order by $key"
        )
        assert clique.make_query(query) == [{"$path": path} for path in table_paths]

        query = (
            f"select $path from ytListQueueExports('{export_dir}', "
            "'2021-01-01T01:10:00', '2021-01-01T01:45:00') order by $key"
        )
        assert clique.make_query(query) == [{"$path": table_paths[1]}]

        create("map_node", f"{self.tmp_path}/not_an_export_dir")
        with raises_yt_error("does not correspond to a queue static export directory", code=QueryFailedError):
            clique.make_query(f"select $path from ytListQueueExports('{self.tmp_path}/not_an_export_dir')")

        create("map_node", f"{self.tmp_path}/unconfigured_export")
        set(f"{self.tmp_path}/unconfigured_export/@queue_static_export_destination", {"originating_queue_id": queue_id})
        with raises_yt_error("No static export configured with export directory", code=QueryFailedError):
            clique.make_query(f"select $path from ytListQueueExports('{self.tmp_path}/unconfigured_export')")

        with raises_yt_error("uses a CRON schedule", code=QueryFailedError):
            clique.make_query(f"select $path from ytListQueueExports('{cron_export_dir}')")

    @authors("ivanzhukov", "dakovalkov", "buyval01")
    def test_yt_tables(self, clique):
        create("map_node", f"{self.tmp_path}/dir1")
        create("map_node", f"{self.tmp_path}/dir2")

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

        create_test_table(f"{self.tmp_path}/dir1/t0", 0)
        create_test_table(f"{self.tmp_path}/dir1/t1", 1)
        create_test_table(f"{self.tmp_path}/dir2/t2", 2)
        create_test_table(f"{self.tmp_path}/dir2/t3", 3)
        create("map_node", f"{self.tmp_path}/dir1/subdir")

        create("map_node", f"{self.tmp_path}/log_dir")
        create("map_node", f"{self.tmp_path}/log_dir/1d")
        create("map_node", f"{self.tmp_path}/log_dir/1h")
        create_test_table(f"{self.tmp_path}/log_dir/1d/2021-01-01", 0)
        create_test_table(f"{self.tmp_path}/log_dir/1h/2021-01-01T23:00:00", 1)
        create_test_table(f"{self.tmp_path}/log_dir/1h/2021-01-02T00:00:00", 2)

        query = f'''select * from ytTables('{self.tmp_path}/dir1/t0', '{self.tmp_path}/dir2/t2') order by a'''
        assert clique.make_query(query) == [{"a": 0}, {"a": 2}]

        query = f'''select * from ytTables(ytListTables('{self.tmp_path}/dir1')) order by a'''
        assert clique.make_query(query) == [{"a": 0}, {"a": 1}]

        query = f'''
                select * from ytTables((
                    select path from ytListNodes('{self.tmp_path}/dir2')
                    where key = 't2'
                ))
                order by a'''
        assert clique.make_query(query) == [{"a": 2}]

        query = f'''select * from ytTables(ytListLogTables('{self.tmp_path}/log_dir')) order by a'''
        assert clique.make_query(query) == [
            {"a": 0},
            {"a": 2},
        ]

        with raises_yt_error(code=QueryFailedError):
            clique.make_query('select * form ytTables()')

        with raises_yt_error(code=QueryFailedError):
            # dir1 contains subdir.
            clique.make_query(f"select * from ytTables(ytListNodes('{self.tmp_path}/dir1'))")

        with raises_yt_error("No tables to read from"):
            clique.make_query(f"select * from ytTables(ytListNodes('{self.tmp_path}/dir1/subdir'))")

        subquery = f"select $path from ytListTables('{self.tmp_path}/dir1') where splitByChar('/',assumeNotNull($path))[-1] = 't0'"
        assert clique.make_query(subquery) == [
            {"$path": f"{self.tmp_path}/dir1/t0"},
        ]
        # The new CH analyzer does not work with subqueries not wrapped in a table view function as function arguments.
        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f"select * from ytTables({subquery})")
        assert clique.make_query(f"select * from ytTables(view({subquery})) order by a") == [
            {"a": 0},
        ]

    @authors("ivanzhukov", "buyval01")
    def test_join_and_group_by_table_name(self, clique):
        create("map_node", f"{self.tmp_path}/dir")

        schema = [{"name": "a", "type": "int64"}]
        create("table", f"{self.tmp_path}/dir/t1", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/dir/t1", [{"a": 1}, {"a": 3}])
        create("table", f"{self.tmp_path}/dir/t2", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/dir/t2", [{"a": 2}, {"a": 4}])

        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})
        write_table(f"<append=%true>{self.tmp_path}/t", [{"a": 1}, {"a": 2}])
        write_table(f"<append=%true>{self.tmp_path}/t", [{"a": 3}, {"a": 4}])

        query = f'select $table_name, sum(t2.a) as result from concatYtTablesRange("{self.tmp_path}/dir") t1 join (select * from "{self.tmp_path}/t") t2 on t1.a = t2.a group by 1 order by 1'
        assert clique.make_query(query) == [
            {"$table_name": "t1", "result": 4},
            {"$table_name": "t2", "result": 6},
        ]


@enable_sequoia
class TestTableFunctionsSequoia(TestTableFunctions):
    pass
