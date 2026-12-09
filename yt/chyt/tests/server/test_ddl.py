from helpers import get_object_attribute_cache_config

from yt_commands import (authors, raises_yt_error, create, create_dynamic_table, exists, sync_mount_table, write_table,
                         sync_create_cells, create_user, get, make_ace, set, remove, wait)

from base import ClickHouseTestBaseWithSharedClique, Clique, QueryFailedError, enable_sequoia

import yt.yson as yson

import time


class TestClickHouseDdl(ClickHouseTestBaseWithSharedClique):
    NUM_TEST_PARTITIONS = 3

    @authors("ivanzhukov", "buyval01")
    def test_sql_object_ddl_permissions(self):
        create_user("manager")
        create_user("reader")
        schema = [
            {"name": "a", "type": "uint64", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        create("table", f"{self.tmp_path}/source", attributes={"schema": schema})
        create("table", f"{self.tmp_path}/target", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/source", [{"a": 1, "b": 2}])

        with Clique(1, alias="test_alias") as clique:
            set("//sys/access_control_object_namespaces/chyt/test_alias/principal/@acl", [
                make_ace("allow", ["manager", "reader"], "use"),
                make_ace("allow", "manager", "manage"),
            ])
            for path in (clique.storage_artifacts_path, clique.materialized_views_path):
                set(path + "/@acl/end", make_ace(
                    "deny", ["manager", "reader"], ["write", "remove"],
                ))

            objects = [
                ("t_dict", "DROP DICTIONARY t_dict",
                 "CREATE DICTIONARY t_dict (a UInt64, b Int64) PRIMARY KEY a "
                 f"SOURCE(Yt(Path '{self.tmp_path}/source')) LAYOUT(FLAT()) LIFETIME(0)"),
                ("mv", "DROP TABLE mv",
                 f'CREATE MATERIALIZED VIEW mv TO "{self.tmp_path}/target" '
                 f'AS SELECT a, b FROM "{self.tmp_path}/source"'),
            ]
            for name, drop_query, create_query in objects:
                statement_path = clique.storage_artifacts_path + "/YT." + name
                with raises_yt_error("Access denied"):
                    clique.make_query(create_query, user="reader")
                assert not exists(statement_path)

                clique.make_query(create_query, user="manager")
                if name == "mv":
                    config = yson.loads(yson.get_bytes(get(statement_path + "/@value")))
                    assert config["creator"] == "manager"
                    view_id = get(statement_path + "/@id")
                    assert exists(clique.materialized_views_path + "/progress/" + view_id)
                else:
                    assert clique.make_query(
                        "SELECT dictGetInt64('t_dict', 'b', toUInt64(1)) AS b",
                    ) == [{"b": 2}]

                with raises_yt_error("Access denied"):
                    clique.make_query(drop_query, user="reader")
                assert exists(statement_path)

                clique.make_query(drop_query, user="manager")
                assert not exists(statement_path)

    @authors("buyval01")
    def test_broker_table_ddl(self):
        create_user("broker_ddl_manager")
        config_patch = {
            "clickhouse": {
                "named_collections": {
                    "events": {
                        "kafka_broker_list": "127.0.0.1:1",
                        "kafka_topic_list": " events ",
                        "kafka": {
                            "security_protocol": "SASL_PLAINTEXT",
                            "sasl_mechanisms": "SCRAM-SHA-512",
                            "sasl_username": "/Root/test",
                            "sasl_password": yson.to_yson_type(
                                "", attributes={"from_env": "CHYT_TEST_BROKER_TOKEN"}
                            ),
                        },
                    },
                },
            },
        }
        definition = "broker_events (payload String) ENGINE = BrokerTopic(events)"
        with Clique(1, alias="broker_ddl", config_patch=config_patch) as clique:
            set("//sys/access_control_object_namespaces/chyt/broker_ddl/principal/@acl", [
                make_ace("allow", "broker_ddl_manager", ["use", "manage"]),
            ])
            definition_path = clique.storage_artifacts_path + "/YT.broker_events"

            with raises_yt_error(message_pattern="Unknown raw broker column"):
                clique.make_query(
                    "CREATE TABLE broker_events (a UInt8) ENGINE = BrokerTopic(events)"
                )
            assert not exists(definition_path)

            clique.make_query("CREATE TABLE " + definition, user="broker_ddl_manager")
            assert get(definition_path + "/@type") == "document"
            assert get(definition_path + "/@chyt_object_type") == "table"
            definition_id = get(definition_path + "/@id")
            clique.make_query("CREATE TABLE IF NOT EXISTS " + definition)
            assert get(definition_path + "/@id") == definition_id

            show_create = clique.make_query("SHOW CREATE TABLE broker_events")[0]["statement"]
            assert "BrokerTopic" in show_create
            assert "payload String" in show_create.replace("`", "")
            with raises_yt_error(message_pattern="CHYT_TEST_BROKER_TOKEN.* is empty"):
                clique.make_query("SELECT payload, _partition, _offset, _key FROM broker_events")

            clique.make_query("DROP TABLE broker_events")
            assert not exists(definition_path)

    @authors("buyval01")
    def test_broker_table_with_unusable_definition(self):
        clique = Clique(1)
        definitions = [
            ("missing_collection", "(payload String)", "BrokerTopic(missing)",
             "requires a server-configured named collection"),
            ("wrong_type", "(payload UInt8)", "BrokerTopic(missing)",
             "Broker column .* must have type"),
            ("wrong_engine", "(payload String)", "Memory",
             "Persisted broker table requires engine"),
            ("missing_columns", "", "BrokerTopic(missing)", "has no column declarations"),
        ]
        schema = [{"name": "payload", "type": "string"}]
        cases = []
        for name, columns, engine, error in definitions:
            table_path = f"{self.tmp_path}/{name}"
            create("table", table_path, attributes={"schema": schema})
            write_table(table_path, [{"payload": "yt"}])

            object_name = f"YT.`{table_path}`".replace("/", "\\/")
            definition_path = f"{clique.storage_artifacts_path}/{object_name}"
            create("document", definition_path, attributes={
                "chyt_object_type": "table",
                "value": f"CREATE TABLE YT.`{table_path}` {columns} ENGINE = {engine}",
            })
            cases.append((table_path, definition_path, error))

        with clique:
            clique_settings = {"chyt.storage_conflict_resolve_mode": "clique"}
            first_table_path = cases[0][0]
            wait(lambda: "BrokerTopic" in clique.make_query(
                f"SHOW CREATE TABLE `{first_table_path}`", settings=clique_settings,
            )[0]["statement"])

            for table_path, definition_path, error in cases:
                query = f"SELECT payload FROM `{table_path}`"
                with raises_yt_error(message_pattern="both a YT table and a clique object exist"):
                    clique.make_query(query)
                assert clique.make_query(query, settings={
                    "chyt.storage_conflict_resolve_mode": "yt",
                }) == [{"payload": "yt"}]
                with raises_yt_error(message_pattern=error):
                    clique.make_query(query, settings=clique_settings)

                clique.make_query(f"DROP TABLE `{table_path}`", settings=clique_settings)
                assert not exists(definition_path)
                assert clique.make_query(query) == [{"payload": "yt"}]

    @authors("ivanzhukov", "evgenstf")
    def test_drop_nonexistent_table(self):
        patch = get_object_attribute_cache_config(500, 500, None, None)
        with Clique(1, config_patch=patch) as clique:
            assert not exists(f"{self.tmp_path}/t")
            assert clique.make_query(f'exists "{self.tmp_path}/t"') == [{"result": 0}]
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f'drop table "{self.tmp_path}/t"')

    @authors("ivanzhukov", "evgenstf")
    def test_drop_table(self):
        patch = get_object_attribute_cache_config(500, 500, None, None)
        with Clique(1, config_patch=patch) as clique:
            create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "string"}]})
            write_table(f"{self.tmp_path}/t", [{"a": "2012-12-12 20:00:00"}])
            assert clique.make_query(f'select * from "{self.tmp_path}/t"') == [{"a": "2012-12-12 20:00:00"}]
            clique.make_query(f'drop table "{self.tmp_path}/t"')
            time.sleep(1)
            assert not exists(f"{self.tmp_path}/t")
            assert clique.make_query(f'exists "{self.tmp_path}/t"') == [{"result": 0}]

    @authors("ivanzhukov", "gudqeit")
    def test_rename_table_error(self, clique):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "string"}]})
        write_table(f"{self.tmp_path}/t", [{"a": "2012-12-12 20:00:00"}])
        create("table", f"{self.tmp_path}/s", attributes={"schema": [{"name": "a", "type": "string"}]})
        assert exists(f"{self.tmp_path}/t") and exists(f"{self.tmp_path}/s")
        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'rename table "{self.tmp_path}/t" to "{self.tmp_path}/s"')
        assert clique.make_query(f'select * from "{self.tmp_path}/s"') == []

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'rename table "{self.tmp_path}/tt" to "{self.tmp_path}/ss"')
        assert not exists(f"{self.tmp_path}/tt") and not exists(f"{self.tmp_path}/ss")

    @authors("ivanzhukov", "gudqeit")
    def test_rename_table(self, clique):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "string"}]})
        write_table(f"{self.tmp_path}/t", [{"a": "2012-12-12 20:00:00"}])
        assert exists(f"{self.tmp_path}/t")
        clique.make_query(f'rename table "{self.tmp_path}/t" to "{self.tmp_path}/tt"')
        assert not exists(f"{self.tmp_path}/t")
        assert clique.make_query(f'select * from "{self.tmp_path}/tt"') == [{"a": "2012-12-12 20:00:00"}]

    @authors("ivanzhukov", "gudqeit")
    def test_exchange_tables_error(self, clique):
        source_path = f"{self.tmp_path}/exchange/t"
        target_path = f"{self.tmp_path}/exchange/s"

        create("map_node", f"{self.tmp_path}/exchange")
        create("table", source_path, attributes={"schema": [{"name": "a", "type": "string"}]})
        write_table(source_path, [{"a": "2012-12-12 20:00:00"}])
        assert exists(source_path)
        missing_table_error = f"Node {self.tmp_path}/exchange has no child with key \"s\""
        with raises_yt_error(missing_table_error, code=QueryFailedError):
            clique.make_query(f'exchange tables "{source_path}" and "{target_path}"')
        remove(source_path)
        assert not exists(target_path)

    @authors("ivanzhukov", "gudqeit")
    def test_exchange_tables(self, clique):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "string"}]})
        write_table(f"{self.tmp_path}/t", [{"a": "2012-12-12 20:00:00"}])
        create("table", f"{self.tmp_path}/s", attributes={"schema": [{"name": "a", "type": "string"}]})
        write_table(f"{self.tmp_path}/s", [{"a": "string"}])
        clique.make_query(f'exchange tables "{self.tmp_path}/t" and "{self.tmp_path}/s"')
        assert clique.make_query(f'select * from "{self.tmp_path}/t"') == [{"a": "string"}]
        assert clique.make_query(f'select * from "{self.tmp_path}/s"') == [{"a": "2012-12-12 20:00:00"}]

    @authors("ivanzhukov", "gudqeit")
    def test_truncate_error(self, clique):
        sync_create_cells(1)

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'truncate table "{self.tmp_path}/t"')

        create_dynamic_table(f"{self.tmp_path}/t1", schema=[{"name": "k", "type": "int64", "sort_order": "ascending"},
                             {"name": "v", "type": "string"}], enable_dynamic_store_read=True)
        sync_mount_table(f"{self.tmp_path}/t1")
        assert exists(f"{self.tmp_path}/t1")
        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'truncate table "{self.tmp_path}/t1"')

    @authors("ivanzhukov", "gudqeit")
    def test_truncate(self, clique):
        create("table", f"{self.tmp_path}/t", attributes={"schema": [{"name": "a", "type": "string"}]})
        write_table(f"{self.tmp_path}/t", [{"a": "2012-12-12 20:00:00"}])
        assert clique.make_query(f'select * from "{self.tmp_path}/t"') == [{"a": "2012-12-12 20:00:00"}]
        clique.make_query(f'truncate table "{self.tmp_path}/t"')
        assert clique.make_query(f'select * from "{self.tmp_path}/t"') == []

        clique.make_query(f'truncate table if exists "{self.tmp_path}/s"')

    @authors("ivanzhukov", "dakovalkov")
    def test_create_table_unsupported_engine(self, clique):
        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'create table "{self.tmp_path}/t_unsupported" (a String) engine Memory')

    @authors("ivanzhukov", "iharbychyk")
    def test_create_table_wrong_sort_order(self, clique):
        create("table", f"{self.tmp_path}/t1", attributes={"schema": [
            {"name": "s", "type": "string"},
            {"name": "n", "type": "int64"},
        ]})
        write_table(f"{self.tmp_path}/t1", [
            {"s": "aba", "n": 4},
            {"s": "aaa", "n": 3},
            {"s": "cba", "n": 1},
            {"s": "aab", "n": 2},
        ])

        with raises_yt_error(code=QueryFailedError):
            clique.make_query(f'''
                create table "{self.tmp_path}/t2" engine YtTable() order by n as
                select * from "{self.tmp_path}/t1"
            ''')

        assert not exists(f"{self.tmp_path}/t2")


@enable_sequoia
class TestClickHouseDdlSequoia(TestClickHouseDdl):
    pass
