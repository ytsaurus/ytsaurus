from helpers import get_object_attribute_cache_config

from yt_commands import (authors, create, create_dynamic_table, create_user, exists, get,
                         insert_rows, issue_token, make_ace, raises_yt_error, read_table, remove, set,
                         sync_create_cells, sync_mount_table, sync_unmount_table, trim_rows, wait, write_table)

from base import (ClickHouseTestBase, ClickHouseTestBaseWithSharedClique, Clique, QueryFailedError,
                  enable_sequoia)

import yt.yson as yson

import pytest

from confluent_kafka import Consumer, TopicPartition
from google.protobuf import descriptor_pb2, message_factory

import gzip
import re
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

            create("map_node", definition_path)
            with raises_yt_error(message_pattern="already exists and has type"):
                clique.make_query("CREATE TABLE IF NOT EXISTS " + definition, user="broker_ddl_manager")
            assert get(definition_path + "/@type") == "map_node"
            remove(definition_path)

            with raises_yt_error(message_pattern="kafka_broker_list.* cannot override the named collection"):
                clique.make_query(
                    "CREATE TABLE " + definition + " SETTINGS kafka_broker_list = '127.0.0.1:2'",
                    user="broker_ddl_manager",
                )
            assert not exists(definition_path)

            clique.make_query(
                "CREATE TABLE " + definition + " SETTINGS kafka_group_name = 'events-reader'",
                user="broker_ddl_manager",
            )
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

            inline_definition = "CREATE TABLE broker_events (payload String) ENGINE = BrokerTopic SETTINGS "
            for name, value, error in (
                ("kafka_topic_list", r"events\0other", "kafka_topic_list.* contains a NUL byte"),
                ("kafka_broker_list", r"127.0.0.1:1\0other", "kafka_broker_list.* contains a NUL byte"),
                ("kafka_group_name", r"group\0other", "kafka_group_name.* contains a NUL byte"),
                ("kafka_broker_list", " , , ", "requires at least one broker"),
            ):
                settings = {
                    "kafka_broker_list": "127.0.0.1:1",
                    "kafka_topic_list": "events",
                }
                settings[name] = value
                settings_clause = ", ".join(f"{key} = '{setting}'" for key, setting in settings.items())
                with raises_yt_error(message_pattern=error):
                    clique.make_query(inline_definition + settings_clause)
                assert not exists(definition_path)

            clique.make_query(inline_definition + "kafka_broker_list = '127.0.0.1:1', kafka_topic_list = 'events'")
            show_create = clique.make_query("SHOW CREATE TABLE broker_events")[0]["statement"]
            assert "kafka_broker_list = '127.0.0.1:1'" in show_create
            clique.make_query("DROP TABLE broker_events")
            assert not exists(definition_path)

            typed_definition = (
                "CREATE TABLE broker_events (a UInt8, b UInt8) ENGINE = BrokerTopic(events) "
                "SETTINGS kafka_format = "
            )
            for input_format, error in (("Pretty", "requires an input format"),
                                        ("protobufsingle", "kafka_schema must have")):
                with raises_yt_error(message_pattern=error):
                    clique.make_query(typed_definition + f"'{input_format}'")
                assert not exists(definition_path)

            clique.make_query(typed_definition + "'RowBinary', logbroker_payload_codec = 'gzip'")
            show_create = clique.make_query("SHOW CREATE TABLE broker_events")[0]["statement"]
            assert "kafka_format = 'RowBinary'" in show_create
            assert "logbroker_payload_codec = 'gzip'" in show_create
            with raises_yt_error(message_pattern="CHYT_TEST_BROKER_TOKEN.* is empty"):
                clique.make_query("SELECT b FROM broker_events")

            clique.make_query("DROP TABLE broker_events")
            assert not exists(definition_path)

    @authors("buyval01")
    def test_broker_table_with_unusable_definition(self):
        clique = Clique(1)
        definitions = [
            ("missing_collection", "(payload String)", "BrokerTopic(missing)",
             "requires a server-configured named collection"),
            ("wrong_type", "(payload UInt8)", "BrokerTopic",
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


class TestClickHouseBrokerRead(ClickHouseTestBase):
    NUM_KAFKA_PROXIES = 1

    def _create_broker_queue(self):
        sync_create_cells(1)
        create_user("broker_reader")
        token, _ = issue_token("broker_reader")
        queue_path = f"{self.tmp_path}/events"
        create_dynamic_table(queue_path, tablet_count=2, schema=[
            {"name": "key", "type": "string"},
            {"name": "value", "type": "string", "required": True},
        ])
        set(queue_path + "/@acl/end", make_ace("allow", "broker_reader", "read"))
        sync_mount_table(queue_path)

        config_patch = {
            "clickhouse": {
                "named_collections": {
                    "events": {
                        "kafka_broker_list": self.Env.get_kafka_proxy_address(),
                        "kafka_topic_list": queue_path,
                        "kafka": {
                            "security_protocol": "SASL_PLAINTEXT",
                            "sasl_username": "broker_reader",
                            "sasl_password": token,
                        },
                    },
                },
            },
        }
        return queue_path, config_patch

    @authors("buyval01")
    def test_broker_table_read(self):
        queue_path, config_patch = self._create_broker_queue()
        collection = config_patch["clickhouse"]["named_collections"]["events"]
        brokers = collection["kafka_broker_list"]
        collection["kafka_broker_list"] = yson.to_yson_type("", attributes={"overridable": True})
        collection["kafka_topic_list"] = "//nonexistent"
        collection["kafka_format"] = "RowBinary"
        insert_rows(queue_path, [
            {"$tablet_index": 0, "key": "event", "value": gzip.compress(bytes((1, 11)))},
            {"$tablet_index": 0, "key": "event", "value": gzip.compress(bytes((2, 22)))},
            {"$tablet_index": 1, "key": "event", "value": gzip.compress(bytes((3, 33)))},
            {"$tablet_index": 1, "key": "event", "value": gzip.compress(bytes((4, 44)))},
        ])

        with Clique(1, config_patch=config_patch) as clique:
            clique.make_query(
                "CREATE TABLE broker_events (a UInt8, b UInt8) ENGINE = BrokerTopic(events) "
                f"SETTINGS kafka_broker_list = '{brokers}', kafka_topic_list = '{queue_path}', "
                "kafka_poll_timeout_ms = 60000, logbroker_payload_codec = 'gzip'",
            )
            assert clique.make_query(
                "SELECT b, _partition, _offset FROM broker_events ORDER BY _partition, _offset",
            ) == [
                {"b": 11, "_partition": 0, "_offset": 0},
                {"b": 22, "_partition": 0, "_offset": 1},
                {"b": 33, "_partition": 1, "_offset": 0},
                {"b": 44, "_partition": 1, "_offset": 1},
            ]

            insert_rows(queue_path, [{"$tablet_index": 1, "key": "event", "value": b"bad gzip"}])
            assert clique.make_query(
                "SELECT _partition, _offset FROM broker_events ORDER BY _partition, _offset",
            ) == [
                {"_partition": 0, "_offset": 0},
                {"_partition": 0, "_offset": 1},
                {"_partition": 1, "_offset": 0},
                {"_partition": 1, "_offset": 1},
                {"_partition": 1, "_offset": 2},
            ]
            with raises_yt_error("Cannot decode record from broker topic") as errors:
                clique.make_query("SELECT b FROM broker_events")
            assert re.search(r"\bpartition[ :]+1\b", str(errors[0]))
            assert re.search(r"\boffset[ :]+2\b", str(errors[0]))

    @authors("buyval01")
    def test_broker_table_materialized_view_requires_topic_id(self):
        _, config_patch = self._create_broker_queue()
        target_path = f"{self.tmp_path}/target"
        create("table", target_path, attributes={"schema": [{"name": "payload", "type": "string"}]})
        with Clique(1, config_patch=config_patch) as clique:
            clique.make_query("CREATE TABLE broker_events (payload String) ENGINE = BrokerTopic(events)")
            with raises_yt_error("Broker does not expose a topic ID"):
                clique.make_query(
                    f"CREATE MATERIALIZED VIEW mv TO \"{target_path}\" AS SELECT payload FROM broker_events",
                )
            assert not exists(f"{clique.storage_artifacts_path}/YT.mv")
            assert not read_table(target_path)

    @authors("buyval01")
    def test_broker_table_materialized_view_creation(self):
        queue_path, config_patch = self._create_broker_queue()
        config_patch["yt"] = {"materialized_views": {"allow_broker_topics_without_id": True}}
        insert_rows(queue_path, [
            {"$tablet_index": 0, "key": "event", "value": "trimmed"},
            {"$tablet_index": 0, "key": "event", "value": "first"},
            {"$tablet_index": 0, "key": "event", "value": "second"},
            {"$tablet_index": 1, "key": "event", "value": "third"},
        ])
        trim_rows(queue_path, 0, 1)

        collection = config_patch["clickhouse"]["named_collections"]["events"]
        consumer = Consumer({
            "bootstrap.servers": collection["kafka_broker_list"],
            "group.id": "broker_mv",
            "security.protocol": collection["kafka"]["security_protocol"],
            "sasl.mechanisms": "PLAIN",
            "sasl.username": collection["kafka"]["sasl_username"],
            "sasl.password": collection["kafka"]["sasl_password"],
        })
        try:
            first_offset, end_offset = consumer.get_watermark_offsets(TopicPartition(queue_path, 0), timeout=5)
            assert first_offset in (0, 1)
            assert end_offset == 3
        finally:
            consumer.close()

        target_path = f"{self.tmp_path}/target"
        create("table", target_path, attributes={"schema": [{"name": "payload", "type": "string"}]})
        with Clique(1, config_patch=config_patch) as clique:
            clique.make_query("CREATE TABLE broker_events (payload String) ENGINE = BrokerTopic(events)")
            source_id = get(f"{clique.storage_artifacts_path}/YT.broker_events/@id")
            for name, populate, expected in [
                ("mv", 0, [(0, 3, 3), (1, 1, 1)]),
                ("mv_populate", 1, [(0, first_offset, 3), (1, 0, 1)]),
            ]:
                clique.make_query(
                    f"CREATE MATERIALIZED VIEW {name} TO \"{target_path}\" AS SELECT payload FROM broker_events",
                    settings={"chyt.materialized_view_populate": populate},
                )
                path = f"{clique.storage_artifacts_path}/YT.{name}"
                config = yson.loads(yson.get_bytes(get(path + "/@value")))
                assert config["source_type"] == "broker_topic"
                assert config["source_object_id"] == source_id
                assert config["broker_source_identity"]
                assert "broker_topic_id" not in config

                view_id = get(path + "/@id")
                progress = get(f"{clique.materialized_views_path}/progress/{view_id}")
                assert all(p["object_id"] == source_id for p in progress["partitions"])
                assert sorted(
                    (p["partition_index"], p["next_row_index"], p["total_row_count"])
                    for p in progress["partitions"]
                ) == expected
            assert not read_table(target_path)

    @authors("buyval01")
    @pytest.mark.parametrize(("recreate_topic", "repeat_source"), [(False, False), (True, False), (False, True)])
    def test_broker_table_materialized_view(self, recreate_topic: bool, repeat_source: bool) -> None:
        """Check one-row refresh batches and how source changes affect progress."""
        queue_path, config_patch = self._create_broker_queue()
        config_patch["yt"] = {
            "election_manager": {
                "lock_path": f"{self.tmp_path}/leader_lock",
                "lock_acquisition_period": 300,
            },
            "materialized_views": {
                "scan_period": 100,
                "max_rows_per_refresh": 1,
                "allow_broker_topics_without_id": True,
            },
        }
        target_path = f"{self.tmp_path}/target"
        broker_path = f"{self.tmp_path}/broker.events"
        output_schema = [{"name": "b", "type": "uint64"}]
        create("table", target_path, attributes={"schema": output_schema})

        with Clique(1, config_patch=config_patch) as clique:
            for name in (f"`{broker_path}`", "broker_lookup"):
                clique.make_query(
                    f"CREATE TABLE {name} (a UInt8, b UInt8) ENGINE = BrokerTopic(events) "
                    "SETTINGS kafka_format = 'RowBinary'",
                )
            source = f"YT.`{broker_path}`"
            if recreate_topic:
                select = f"SELECT b FROM {source} LIMIT 1 SETTINGS enable_analyzer = 0"
            else:
                predicate = (
                    f"src.b < (SELECT max(b) FROM {source})" if repeat_source
                    else "src.b <= (SELECT max(b) FROM YT.broker_lookup)"
                )
                select = (
                    f"SELECT src.* EXCEPT (a) REPLACE (sum(src.b) AS b) FROM {source} AS src "
                    f"WHERE {predicate} HAVING count() > 0 "
                    "SETTINGS chyt.storage_conflict_resolve_mode = 'yt'"
                )
            clique.make_query(
                f"CREATE MATERIALIZED VIEW mv TO \"{target_path}\" AS {select}",
            )

            if not repeat_source:
                create("table", broker_path, attributes={"schema": output_schema})
                write_table(broker_path, [{"b": 99}])
            insert_rows(queue_path, [
                {"$tablet_index": 0, "key": "event", "value": bytes((1, 11))},
                {"$tablet_index": 0, "key": "event", "value": bytes((2, 22))},
                {"$tablet_index": 1, "key": "event", "value": bytes((3, 33))},
            ])
            view_path = f"{clique.storage_artifacts_path}/YT.mv"
            view_id = get(view_path + "/@id")
            progress_path = f"{clique.materialized_views_path}/progress/{view_id}"

            def get_offsets():
                return sorted(
                    (partition["partition_index"], partition["next_row_index"])
                    for partition in get(progress_path)["partitions"]
                )

            wait(lambda: get_offsets() == [(0, 2), (1, 1)])
            config = yson.loads(yson.get_bytes(get(view_path + "/@value")))
            assert all(p["object_id"] == config["source_object_id"] for p in get(progress_path)["partitions"])
            expected = [{"b": 11}, {"b": 22}] if repeat_source else [{"b": 11}, {"b": 22}, {"b": 33}]
            assert sorted(read_table(target_path), key=lambda row: row["b"]) == expected

            if recreate_topic:
                error_path = progress_path + "/last_error"
                if "broker_topic_id" not in config:
                    # Wait for the coordinator to see the simulated ID before replacing the topic.
                    config["broker_topic_id"] = "AAAAAAAAAAAAAAAAAAAAAQ"
                    set(view_path, yson.dumps(config, yson_format="text"))
                    clique.make_query("DROP TABLE broker_lookup")
                    wait(lambda: "Broker topic ID changed" in get(error_path))

                sync_unmount_table(queue_path)
                remove(queue_path)
                create_dynamic_table(queue_path, tablet_count=2, schema=[
                    {"name": "key", "type": "string"},
                    {"name": "value", "type": "string", "required": True},
                ])
                set(queue_path + "/@acl/end", make_ace("allow", "broker_reader", "read"))
                sync_mount_table(queue_path)
                insert_rows(queue_path, [
                    {"$tablet_index": 0, "key": "event", "value": bytes((4, 44))},
                    {"$tablet_index": 0, "key": "event", "value": bytes((5, 55))},
                    {"$tablet_index": 0, "key": "event", "value": bytes((6, 66))},
                    {"$tablet_index": 1, "key": "event", "value": bytes((7, 77))},
                ])
                revision_path = progress_path + "/@revision"
                revision = get(revision_path)
                wait(lambda: get(revision_path) != revision and "Broker topic ID changed" in get(error_path))
                assert get_offsets() == [(0, 2), (1, 1)]
            else:
                clique.make_query(f"DROP TABLE `{broker_path}`", settings={
                    "chyt.storage_conflict_resolve_mode": "clique",
                })
                wait(lambda: "changed after the materialized view was created" in get(progress_path)["last_error"])
            assert sorted(read_table(target_path), key=lambda row: row["b"]) == expected

    @authors("buyval01")
    def test_broker_table_protobuf_read(self, tmp_path):
        queue_path, config_patch = self._create_broker_queue()
        config_patch["clickhouse"]["format_schema_path"] = str(tmp_path)
        (tmp_path / "events.proto").write_text(
            'syntax = "proto3"; message Event { uint64 score = 1; }',
        )
        descriptor_default_score = 17
        descriptor_set = descriptor_pb2.FileDescriptorSet()
        schema = descriptor_set.file.add(name="events.proto", syntax="proto2")
        schema.message_type.add(name="Event").field.add(
            name="score",
            number=1,
            label=descriptor_pb2.FieldDescriptorProto.LABEL_OPTIONAL,
            type=descriptor_pb2.FieldDescriptorProto.TYPE_UINT64,
            default_value=str(descriptor_default_score),
        )
        (tmp_path / "events.desc").write_bytes(descriptor_set.SerializeToString())
        event_class = message_factory.GetMessages(descriptor_set.file)["Event"]
        event = gzip.compress(event_class(score=42).SerializeToString())
        insert_rows(queue_path, [
            {"$tablet_index": 0, "key": "event", "value": event},
            {"$tablet_index": 0, "key": "event", "value": gzip.compress(b"")},
            {"$tablet_index": 0, "key": "event", "value": b""},
        ])

        with Clique(1, config_patch=config_patch) as clique:
            for extension, default_score in (("proto", 0), ("desc", descriptor_default_score)):
                table = f"events_{extension}"
                clique.make_query(
                    f"CREATE TABLE {table} (score UInt64) ENGINE = BrokerTopic(events) "
                    "SETTINGS kafka_format = 'ProtobufSingle', logbroker_payload_codec = 'gzip', "
                    f"kafka_schema = 'events.{extension}:Event'",
                )
                assert clique.make_query(f"SELECT score, _offset FROM {table} ORDER BY _offset") == [
                    {"score": 42, "_offset": 0},
                    {"score": default_score, "_offset": 1},
                    {"score": default_score, "_offset": 2},
                ]
