from base import ClickHouseTestBase, Clique, QueryFailedError, enable_sequoia, with_tablet_cell

from helpers import get_async_expiring_cache_config, get_disabled_cache_config, get_breakpoint_node, release_breakpoint, wait_breakpoint

from yt_commands import (authors, write_table, create, remove, get, ls, raises_yt_error, insert_rows, sync_mount_table,
                         exists, read_table, create_user, set as yt_set, make_ace, wait)

from yt.common import update as config_update

import yt.yson as yson

import time
import threading
from flaky import flaky
import pytest


class TestYtDictionaries(ClickHouseTestBase):
    NUM_TEST_PARTITIONS = 3

    @authors("ivanzhukov", "max42")
    def test_int_key_flat(self):
        create(
            "table",
            f"{self.tmp_path}/dict",
            attributes={
                "schema": [
                    {"name": "key", "type": "uint64", "required": True},
                    {"name": "value_str", "type": "string", "required": True},
                    {"name": "value_i64", "type": "int64", "required": True},
                ]
            },
        )
        write_table(f"{self.tmp_path}/dict", [{"key": i, "value_str": "str" + str(i), "value_i64": i * i} for i in [1, 3, 5]])

        with Clique(
                1,
                config_patch={
                    "clickhouse": {
                        "dictionaries": [
                            {
                                "name": "dict",
                                "layout": {"flat": {}},
                                "structure": {
                                    "id": {"name": "key"},
                                    "attribute": [
                                        {"name": "value_str", "type": "String", "null_value": "n/a"},
                                        {"name": "value_i64", "type": "Int64", "null_value": 42},
                                    ],
                                },
                                "lifetime": 0,
                                "source": {"yt": {"path": f"{self.tmp_path}/dict"}},
                            }
                        ]
                    }
                },
        ) as clique:
            expected_result = [
                {"number": 0, "str": "n/a", "i64": 42},
                {"number": 1, "str": "str1", "i64": 1},
                {"number": 2, "str": "n/a", "i64": 42},
                {"number": 3, "str": "str3", "i64": 9},
                {"number": 4, "str": "n/a", "i64": 42},
            ]
            result = clique.make_query(
                "select number, dictGetString('dict', 'value_str', number) as str, "
                "dictGetInt64('dict', 'value_i64', number) as i64 from numbers(5)"
            )
            assert result == expected_result

            settings = {"chyt.execution.enable_distinct_read_optimization": 1}
            result = clique.make_query(
                "select number, dictGetString('dict', 'value_str', number) as str, "
                "dictGetInt64('dict', 'value_i64', number) as i64 from numbers(5)", settings=settings)
            assert result == expected_result

    @authors("ivanzhukov", "max42")
    def test_composite_key_hashed(self):
        create(
            "table",
            f"{self.tmp_path}/dict",
            attributes={
                "schema": [
                    {"name": "key", "type": "string", "required": True},
                    {"name": "subkey", "type": "int64", "required": True},
                    {"name": "value", "type": "string", "required": True},
                ]
            },
        )
        write_table(
            f"{self.tmp_path}/dict",
            [
                {"key": "a", "subkey": 1, "value": "a1"},
                {"key": "a", "subkey": 2, "value": "a2"},
                {"key": "b", "subkey": 1, "value": "b1"},
            ],
        )

        create(
            "table",
            f"{self.tmp_path}/queries",
            attributes={
                "schema": [
                    {"name": "key", "type": "string", "required": True},
                    {"name": "subkey", "type": "int64", "required": True},
                ]
            },
        )
        write_table(
            f"{self.tmp_path}/queries",
            [
                {"key": "a", "subkey": 1},
                {"key": "a", "subkey": 2},
                {"key": "b", "subkey": 1},
                {"key": "b", "subkey": 2},
            ],
        )

        with Clique(
                1,
                config_patch={
                    "clickhouse": {
                        "dictionaries": [
                            {
                                "name": "dict",
                                "layout": {"complex_key_hashed": {}},
                                "structure": {
                                    "key": {
                                        "attribute": [
                                            {"name": "key", "type": "String"},
                                            {"name": "subkey", "type": "Int64"},
                                        ]
                                    },
                                    "attribute": [{"name": "value", "type": "String", "null_value": "n/a"}],
                                },
                                "lifetime": 0,
                                "source": {"yt": {"path": f"{self.tmp_path}/dict"}},
                            }
                        ]
                    }
                },
        ) as clique:
            result = clique.make_query(
                f"select dictGetString('dict', 'value', tuple(key, subkey)) as value from \"{self.tmp_path}/queries\""
            )
        assert result == [{"value": "a1"}, {"value": "a2"}, {"value": "b1"}, {"value": "n/a"}]

    @authors("ivanzhukov", "buyval01")
    def test_sparse_table_read(self):
        create(
            "table",
            f"{self.tmp_path}/dict",
            attributes={
                "schema": [
                    {"name": "tmp1", "type": "int64", "required": True},
                    {"name": "key", "type": "uint64", "required": True},
                    {"name": "value_i64", "type": "int64", "required": True},
                    {"name": "tmp2", "type": "int64", "required": True},
                    {"name": "value_str", "type": "string", "required": True},
                ]
            },
        )
        write_table(
            f"{self.tmp_path}/dict",
            [
                {
                    "tmp1": i,
                    "key": i,
                    "value_i64": i * i,
                    "tmp2": i,
                    "value_str": "str" + str(i),
                }
                for i in [1, 3, 5]
            ],
        )

        with Clique(
                1,
                config_patch={
                    "clickhouse": {
                        "dictionaries": [
                            {
                                "name": "dict1",
                                "layout": {"flat": {}},
                                "structure": {
                                    "id": {"name": "key"},
                                    # Attribute order intentionally differs from the table column order.
                                    "attribute": [
                                        {"name": "value_str", "type": "String", "null_value": "n/a"},
                                        {"name": "value_i64", "type": "Int64", "null_value": 42},
                                    ],
                                },
                                "lifetime": 0,
                                "source": {"yt": {"path": f"{self.tmp_path}/dict"}},
                            },
                            {
                                "name": "dict2",
                                "layout": {"flat": {}},
                                "structure": {
                                    "id": {"name": "key"},
                                    "attribute": [
                                        {"name": "value_str", "type": "String", "null_value": "n/a"},
                                        {"name": "absent", "type": "Int64", "null_value": 0},
                                    ],
                                },
                                "lifetime": 0,
                                "source": {"yt": {"path": f"{self.tmp_path}/dict"}},
                            }
                        ]
                    }
                },
        ) as clique:
            assert clique.make_query(
                "select number, dictGetString('dict1', 'value_str', number) as str, "
                "dictGetInt64('dict1', 'value_i64', number) as i64 from numbers(5)"
            ) == [
                {"number": 0, "str": "n/a", "i64": 42},
                {"number": 1, "str": "str1", "i64": 1},
                {"number": 2, "str": "n/a", "i64": 42},
                {"number": 3, "str": "str3", "i64": 9},
                {"number": 4, "str": "n/a", "i64": 42},
            ]

            with raises_yt_error(message_pattern="is missing in the source table schema"):
                clique.make_query("select dictGetInt64('dict2', 'absent', CAST(1 as UInt64))")

    @authors("ivanzhukov", "max42")
    @flaky(max_runs=3)
    def test_lifetime(self):
        create(
            "table",
            f"{self.tmp_path}/dict",
            attributes={
                "schema": [
                    {"name": "key", "type": "uint64", "required": True},
                    {"name": "value", "type": "string", "required": True},
                ]
            },
        )
        write_table(f"{self.tmp_path}/dict", [{"key": 42, "value": "x"}])

        patch = {
            # Disable background update.
            "yt": {
                "table_attribute_cache": get_async_expiring_cache_config(2000, 2000, None, None),
                "permission_cache": get_async_expiring_cache_config(2000, 2000, None, None),
            },
            "clickhouse": {
                "dictionaries": [
                    {
                        "name": "dict",
                        "layout": {"flat": {}},
                        "structure": {
                            "id": {"name": "key"},
                            "attribute": [{"name": "value", "type": "String", "null_value": "n/a"}],
                        },
                        "lifetime": 1,
                        "source": {"yt": {"path": f"{self.tmp_path}/dict"}},
                    }
                ]
            },
        }

        with Clique(1, config_patch=patch) as clique:
            assert (
                clique.make_query("select dictGetString('dict', 'value', CAST(42 as UInt64)) as value")[0]["value"]
                == "x"
            )

            write_table(f"{self.tmp_path}/dict", [{"key": 42, "value": "y"}])
            # TODO(max42): make update time customizable in CH and reduce this constant.
            time.sleep(7)
            assert (
                clique.make_query("select dictGetString('dict', 'value', CAST(42 as UInt64)) as value")[0]["value"]
                == "y"
            )

            remove(f"{self.tmp_path}/dict")
            time.sleep(7)
            assert (
                clique.make_query("select dictGetString('dict', 'value', CAST(42 as UInt64)) as value")[0]["value"]
                == "y"
            )

            create(
                "table",
                f"{self.tmp_path}/dict",
                attributes={
                    "schema": [
                        {"name": "key", "type": "uint64", "required": True},
                        {"name": "value", "type": "string", "required": True},
                    ]
                },
            )
            write_table(f"{self.tmp_path}/dict", [{"key": 42, "value": "z"}])
            time.sleep(7)
            assert (
                clique.make_query("select dictGetString('dict', 'value', CAST(42 as UInt64)) as value")[0]["value"]
                == "z"
            )

    # CHYT-611
    @authors("ivanzhukov", "dakovalkov")
    def test_dict_does_not_exist(self):
        with Clique(1) as clique:
            with raises_yt_error(code=QueryFailedError):
                clique.make_query("select dictGetString('this_dict_does_not_exist', 'value', 1)")

    @authors("ivanzhukov", "denmogilevec")
    def test_create_dictionary(self):
        schema = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t", [{"a": i, "b": 2 * i} for i in range(3)])
        with Clique(2, alias="test_alias") as clique:
            for name, object_type in [
                ("future_object", "future_object"),
                ("future_numeric_object", 1_000),
            ]:
                create("document", clique.storage_artifacts_path + "/YT." + name, attributes={
                    "chyt_object_type": object_type,
                    "value": "future object definition",
                })
            clique.make_query(f"CREATE DICTIONARY t_dict (`a` Int64, `b` Int64) PRIMARY KEY a SOURCE(Yt(Path '{self.tmp_path}/t')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600);")
            test_query = "Select dictGetInt64('t_dict', 'b', CAST(1 as Int64)) as value"
            instances = clique.get_active_instances()
            for instance in instances:
                assert clique.make_direct_query(instance, test_query) == [{"value": 2}]

            system_query = "select database, name from system.dictionaries where name = 't_dict'"
            for instance in instances:
                assert clique.make_direct_query(instance, system_query) == [{"database": "YT", "name": "t_dict"}]

        with Clique(1, enable_object_repository=False) as clique:
            with raises_yt_error(message_pattern="Clique has no configured CypressObjectRepository"):
                clique.make_query(f"CREATE DICTIONARY t_dict (`a` Int64, `b` Int64) PRIMARY KEY a SOURCE(Yt(Path '{self.tmp_path}/t')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600);")

    @authors("ivanzhukov", "buyval01")
    def test_name_collision(self):
        schema = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t", [{"a": 0, "b": 1}])

        def run_test(clique, name, table_path):
            clique.make_query(f"CREATE DICTIONARY `{name}` (`a` Int64, `b` Int64) PRIMARY KEY a SOURCE(Yt(Path '{self.tmp_path}/t')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600);")

            # Create table after dictionary creation to prevent conflict.
            create("table", table_path, attributes={"schema": schema})

            # Test different resolve modes.
            with raises_yt_error(code=QueryFailedError):
                clique.make_query(f"select * from `{name}`")

            assert clique.make_query(f"select * from `{name}` settings chyt.storage_conflict_resolve_mode='yt'") == []
            assert clique.make_query(f"select * from `{name}` settings chyt.storage_conflict_resolve_mode='clique'") == [{"a": 0, "b": 1}]

            instances = clique.get_active_instances()

            clique.make_query(f"DROP TABLE `{name}`", settings={
                "chyt.storage_conflict_resolve_mode": "yt",
            })
            for inst in instances:
                assert clique.make_direct_query(inst, f"exists dictionary `{name}`") == [{"result": 1}]
            assert not exists(table_path)

            with raises_yt_error(code=QueryFailedError):
                # drop TABLE on the remaining DICTIONARY should raises.
                clique.make_query(f"DROP TABLE `{name}`")
            for inst in instances:
                assert clique.make_direct_query(inst, f"exists dictionary `{name}`") == [{"result": 1}]

            create("table", table_path, attributes={"schema": schema})

            [dictionary_object_name] = ls(clique.storage_artifacts_path)
            dictionary_path = clique.storage_artifacts_path + "/" + dictionary_object_name.replace("/", "\\/")
            dictionary_config = get(dictionary_path)

            def concurrent_overwrite_dictionary():
                wait_breakpoint("drop")
                yt_set(dictionary_path, dictionary_config)
                release_breakpoint("drop")

            thread = threading.Thread(target=concurrent_overwrite_dictionary)
            thread.start()

            with raises_yt_error(message_pattern="concurrent object overwrite"):
                clique.make_direct_query(instances[1], f"DROP DICTIONARY `{name}`", settings={
                    "chyt.storage_conflict_resolve_mode": "clique",
                    "chyt.testing.drop_table_breakpoint": get_breakpoint_node("drop")
                })

            thread.join()

            assert exists(table_path)
            for inst in instances:
                assert clique.make_direct_query(inst, f"exists dictionary `{name}`") == [{"result": 1}]

        with Clique(2) as clique:
            run_test(clique, f"{self.tmp_path}/dict", f"{self.tmp_path}/dict")

        root = f"{self.tmp_path}/root"
        create("map_node", root)

        with Clique(2, config_patch={"yt": {"database_directories": {"my_db": root}}, "clickhouse": {"default_database": "my_db"}}) as clique:
            run_test(clique, "dict", f"{self.tmp_path}/root/dict")

    @authors("ivanzhukov", "buyval01")
    def test_concurrent_dictionary_drop_after_loader_removal(self):
        schema = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})

        with Clique(2) as clique:
            clique.make_query(
                "CREATE DICTIONARY t_dict (`a` Int64, `b` Int64) PRIMARY KEY a "
                f"SOURCE(Yt(Path '{self.tmp_path}/t')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600)")
            instances = clique.get_active_instances()
            concurrent_drop_errors = []

            def concurrent_drop_dictionary():
                wait_breakpoint("drop_after_loader_removal")
                try:
                    clique.make_direct_query(instances[0], "DROP DICTIONARY t_dict")
                    wait(lambda: clique.make_direct_query(
                        instances[1],
                        "EXISTS DICTIONARY t_dict") == [{"result": 0}])
                except Exception as ex:
                    concurrent_drop_errors.append(ex)
                finally:
                    release_breakpoint("drop_after_loader_removal")

            thread = threading.Thread(target=concurrent_drop_dictionary)
            thread.start()

            with raises_yt_error(message_pattern="concurrent object overwrite"):
                clique.make_direct_query(instances[1], "DROP DICTIONARY t_dict", settings={
                    "chyt.testing.drop_table_breakpoint": get_breakpoint_node("drop_after_loader_removal"),
                })

            thread.join()
            if concurrent_drop_errors:
                raise concurrent_drop_errors[0]

    @authors("ivanzhukov", "denmogilevec")
    def test_dictionary_persistence(self):
        schema = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t", [{"a": i, "b": 2 * i} for i in range(3)])
        test_alias = "test_alias"
        with Clique(2, alias=test_alias) as clique:
            clique.make_query(f"CREATE DICTIONARY t_dict (`a` Int64, `b` Int64) PRIMARY KEY a SOURCE(Yt(Path '{self.tmp_path}/t')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600);")

            test_query = "Select dictGetInt64('t_dict', 'b', CAST(1 as Int64)) as value"
            dictionary_path = f"//sys/strawberry/chyt/{test_alias}/storage_artifacts/YT.t_dict"
            clique.op.suspend()
            time.sleep(5)
            clique.op.resume()
            assert clique.make_query(test_query) == [{"value": 2}]
            assert exists(dictionary_path)

    @authors("ivanzhukov", "buyval01")
    def test_dictionary_database_scoping(self):
        schema = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t", [{"a": 0, "b": 1}])
        create("map_node", f"{self.tmp_path}/my_db")

        config_patch = {"yt": {"database_directories": {"my_db": f"{self.tmp_path}/my_db"}}}
        with Clique(1, config_patch=config_patch) as clique:
            create_query = (
                "CREATE DICTIONARY {} (`a` Int64, `b` Int64) PRIMARY KEY a "
                f"SOURCE(Yt(Path '{self.tmp_path}/t')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600)"
            )
            clique.make_query(create_query.format("YT.dict"))
            clique.make_query(create_query.format("my_db.dict"))

            root = clique.storage_artifacts_path
            assert exists(root + "/YT.dict")
            assert exists(root + "/my_db.dict")
            assert clique.make_query("EXISTS DICTIONARY YT.dict") == [{"result": 1}]
            assert clique.make_query("EXISTS DICTIONARY my_db.dict") == [{"result": 1}]

            clique.make_query("DROP DICTIONARY my_db.dict")
            assert exists(root + "/YT.dict")
            assert not exists(root + "/my_db.dict")
            assert clique.make_query("EXISTS DICTIONARY YT.dict") == [{"result": 1}]

    @authors("ivanzhukov", "denmogilevec")
    def test_dictionary_underlying_table_invalidation(self):
        schema = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t", [{"a": i, "b": 2 * i} for i in range(3)])
        with Clique(2, alias="test_alias") as clique:
            instances = clique.get_active_instances()
            clique.make_query(f"CREATE DICTIONARY t_dict (`a` Int64, `b` Int64) PRIMARY KEY a SOURCE(Yt(Path '{self.tmp_path}/t')) LAYOUT(FLAT()) LIFETIME(MIN 1 MAX 1);")
            test_query = "Select dictGetInt64('t_dict', 'b', CAST(1 as Int64)) as value"

            for instance in instances:
                assert clique.make_direct_query(instance, test_query) == [{"value": 2}]

            write_table(f"{self.tmp_path}/t", [{"a": i, "b": 3 * i} for i in range(3)])

            for instance in instances:
                wait(lambda: clique.make_direct_query(instance, test_query) == [{"value": 3}])

    @authors("ivanzhukov", "denmogilevec")
    def test_drop_dictionary(self):
        schema = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t", [{"a": i, "b": 2 * i} for i in range(3)])
        with Clique(2, alias="test_alias") as clique:
            instances = clique.get_active_instances()
            clique.make_query(f"CREATE DICTIONARY t_dict (`a` Int64, `b` Int64) PRIMARY KEY a SOURCE(Yt(Path '{self.tmp_path}/t')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600);")
            test_query = "Select dictGetInt64('t_dict', 'b', CAST(1 as Int64)) as value"

            assert clique.make_query(test_query) == [{"value": 2}]

            clique.make_direct_query(instances[0], "DROP DICTIONARY t_dict")

            with raises_yt_error(code=QueryFailedError):
                clique.make_direct_query(instances[1], test_query)

    @authors("ivanzhukov", "denmogilevec")
    def test_dictionary_ddl_consistency(self):
        schema1 = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        schema2 = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "string", "required": True},
        ]
        create("table", f"{self.tmp_path}/t1", attributes={"schema": schema1})
        create("table", f"{self.tmp_path}/t2", attributes={"schema": schema2})
        write_table(f"{self.tmp_path}/t1", [{"a": i, "b": 2 * i} for i in range(3)])
        write_table(f"{self.tmp_path}/t2", [{"a": i, "b": str(i)} for i in range(3)])
        with Clique(2, alias="test_alias") as clique:
            instances = clique.get_active_instances()
            clique.make_direct_query(instances[0], f"CREATE DICTIONARY t_dict (`a` Int64, `b` Int64) PRIMARY KEY a SOURCE(Yt(Path '{self.tmp_path}/t1')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600);")
            test_query_1 = "Select dictGetInt64('t_dict', 'b', CAST(1 as Int64)) as value"
            assert clique.make_direct_query(instances[1], test_query_1) == [{"value": 2}]

            clique.make_direct_query(instances[1], "DROP DICTIONARY t_dict")
            with raises_yt_error(code=QueryFailedError):
                clique.make_direct_query(instances[0], test_query_1)

            clique.make_direct_query(instances[1], f"CREATE DICTIONARY t_dict (`a` Int64, `b` String) PRIMARY KEY a SOURCE(Yt(Path '{self.tmp_path}/t2')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600);")
            test_query_2 = "Select dictGetString('t_dict', 'b', CAST(2 as Int64)) as value"
            assert clique.make_direct_query(instances[0], test_query_2) == [{"value": "2"}]

    @authors("ivanzhukov", "denmogilevec")
    def test_drop_not_existing_dictionary(self):
        with Clique(1) as clique:
            with raises_yt_error(code=QueryFailedError):
                clique.make_query("DROP DICTIONARY this_dict_does_not_exist")

    @with_tablet_cell
    @authors("ivanzhukov", "denmogilevec")
    def test_direct_dictionary(self):
        create(
            "table",
            f"{self.tmp_path}/dict",
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "key", "type": "uint64", "required": True},
                    {"name": "value_str", "type": "string", "required": True},
                    {"name": "value_i64", "type": "int64", "required": True},
                ],
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        sync_mount_table(f"{self.tmp_path}/dict")
        insert_rows(f"{self.tmp_path}/dict", [{"key": i, "value_str": "str" + str(i), "value_i64": i * i} for i in [1, 3, 5]])

        with Clique(
                3,
                config_patch={
                    "clickhouse": {
                        "dictionaries": [
                            {
                                "name": "dict",
                                "layout": {"direct": {}},
                                "structure": {
                                    "id": {"name": "key"},
                                    "attribute": [
                                        {"name": "value_str", "type": "String", "null_value": "n/a"},
                                        {"name": "value_i64", "type": "Int64", "null_value": 42},
                                    ],
                                },
                                "lifetime": 0,
                                "source": {"yt": {"path": f"{self.tmp_path}/dict"}},
                            }
                        ]
                    }
                }, export_query_log=True) as clique:
            result = clique.make_query(
                "select number, dictGetString('dict', 'value_str', number) as str, "
                "dictGetInt64('dict', 'value_i64', number) as i64 from numbers(5)",
                full_response=True
            )
            rows = clique.wait_and_get_query_log_rows(result.headers["X-ClickHouse-Query-Id"])
            rows = read_table(clique.query_log_table_path)
            for row in rows:
                print(row)

            def match(row):
                return ("subquery_db.subquery" in row["tables"]) and row["type"] == "QueryFinish"
                # subquery_db.subquery is special clickhouse storage name for tables in queries generated by other queries

            assert len([row for row in rows if match(row)]) == 2
            # One row for initial query on current instance and one for secondary query on it
            assert result.json()["data"] == [
                {"number": 0, "str": "n/a", "i64": 42},
                {"number": 1, "str": "str1", "i64": 1},
                {"number": 2, "str": "n/a", "i64": 42},
                {"number": 3, "str": "str3", "i64": 9},
                {"number": 4, "str": "n/a", "i64": 42},
            ]

    @with_tablet_cell
    @authors("ivanzhukov", "denmogilevec")
    def test_composite_key_direct_dictionary(self):
        create(
            "table",
            f"{self.tmp_path}/dict",
            attributes={
                "dynamic": True,
                "schema": [
                    {"name": "key", "type": "string", "required": True},
                    {"name": "value_str", "type": "string", "required": True},
                    {"name": "value_i64", "type": "int64", "required": True},
                ],
                "enable_dynamic_store_read": True,
                "dynamic_store_auto_flush_period": yson.YsonEntity(),
            },
        )
        sync_mount_table(f"{self.tmp_path}/dict")
        insert_rows(f"{self.tmp_path}/dict", [{"key": i, "value_str": "str" + i, "value_i64": int(i)} for i in ["1", "3", "5"]])

        with Clique(
                1,
                config_patch={
                    "clickhouse": {
                        "dictionaries": [
                            {
                                "name": "dict",
                                "layout": {"complex_key_direct": {}},
                                "structure": {
                                    "key": {
                                        "attribute": [
                                            {"name": "key", "type": "String"},
                                        ],
                                    },
                                    "attribute": [
                                        {"name": "value_str", "type": "String", "null_value": "n/a"},
                                        {"name": "value_i64", "type": "Int64", "null_value": 42},
                                    ],
                                },
                                "lifetime": 0,
                                "source": {"yt": {"path": f"{self.tmp_path}/dict"}},
                            }
                        ]
                    }
                },
        ) as clique:
            result = clique.make_query(
                """select dictGetString('dict', 'value_str', CAST(1 as String)) as str"""
            )
            assert result == [
                {"str": "str1"},
            ]

    @authors("ivanzhukov", "buyval01")
    @pytest.mark.timeout(0)
    def test_dictionary_source_acl(self):
        schema = [
            {"name": "a", "type": "uint64", "sort_order": "ascending", "required": True},
            {"name": "b", "type": "int64", "required": True},
        ]
        create("table", f"{self.tmp_path}/t", attributes={"schema": schema})
        write_table(f"{self.tmp_path}/t", [{"a": i, "b": 2 * i} for i in range(3)])

        create_user("u1")
        create_user("u2")
        yt_set(
            f"{self.tmp_path}/t/@acl",
            [
                make_ace("deny", "u1", "read"),
                make_ace("deny", "u2", "read"),
            ],
        )

        patch = {
            "yt": {
                "dictionary_access_control" : {
                    "cache_config" : {
                        "refresh_time": 300,
                    },
                    "collect_loaded_dictionaries_period": 200,
                }
            }
        }
        patch = config_update(patch, get_disabled_cache_config())

        with Clique(1, config_patch=patch) as clique:
            create_query = f"CREATE DICTIONARY t_dict (`a` Int64, `b` Int64) PRIMARY KEY a SOURCE(Yt(Path '{self.tmp_path}/t')) LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600);"
            clique.make_query(create_query)

            dict_get_q = ("select dictGetInt64('t_dict', 'b', CAST(1 as Int64)) as value", [{"value": 2}])
            select_q = ("select * from t_dict", [{"a": 0, "b": 0}, {"a": 1, "b": 2}, {"a": 2, "b": 4}])

            def success(user, query_and_result):
                def closure():
                    result = clique.make_query(query_and_result[0], user=user, full_response=True)
                    return result.status_code == 200 and result.json()["data"] == query_and_result[1]

                return closure

            def failure(user, query_and_result):
                def closure():
                    result = clique.make_query(query_and_result[0], user=user, full_response=True)
                    return result.status_code != 200 and "Not enough privileges" in result.json().get("exception", "")

                return closure

            # clique.attach_gdb(ex=['b contrib/clickhouse/src/Storages/StorageDictionary.cpp:194', 'set substitute-path /home/buyval01 /home/buyval01/arcadia'], autoresume=False)
            # Initially both users don't have access.
            assert failure("u1", dict_get_q)()
            assert failure("u1", select_q)()
            assert failure("u2", dict_get_q)()
            assert failure("u2", select_q)()

            yt_set(
                f"{self.tmp_path}/t/@acl",
                [
                    make_ace("allow", "u1", "read"),
                    make_ace("deny", "u2", "read"),
                ],
            )

            wait(success("u1", dict_get_q))
            wait(success("u1", select_q))
            wait(failure("u2", dict_get_q))
            wait(failure("u2", select_q))

            acl = [
                make_ace("allow", "u1", "read"),
                make_ace("allow", "u2", "read"),
            ]
            yt_set(f"{self.tmp_path}/t/@acl", acl)

            wait(success("u1", dict_get_q))
            wait(success("u1", select_q))
            wait(success("u2", dict_get_q))
            wait(success("u2", select_q))

            acl[0]["row_access_predicate"] = "a = 42"
            acl[1]["row_access_predicate"] = "a = 42"
            yt_set(f"{self.tmp_path}/t/@acl", acl)

            # If there is rls, user does not have access to the dictionary.
            wait(failure("u1", dict_get_q))
            wait(failure("u1", select_q))
            wait(failure("u2", dict_get_q))
            wait(failure("u2", select_q))

            yt_set(
                f"{self.tmp_path}/t/@acl",
                [
                    make_ace("deny", "u1", "read"),
                    make_ace("deny", "u2", "read"),
                ],
            )

            wait(failure("u1", dict_get_q))
            wait(failure("u1", select_q))
            wait(failure("u2", dict_get_q))
            wait(failure("u2", select_q))

    @authors("ivanzhukov", "buyval01")
    def test_drop_broken_dictionary_with_access_control(self):
        create(
            "table",
            f"{self.tmp_path}/t",
            attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "b", "type": "int64"},
                ],
            },
        )

        patch = config_update(
            {"yt": {"dictionary_access_control": {}}},
            get_disabled_cache_config(),
        )
        with Clique(1, config_patch=patch) as clique:
            clique.make_query(
                "CREATE DICTIONARY t_dict (`a` Int64, `b` Int64) "
                f"PRIMARY KEY a SOURCE(Yt(Path '{self.tmp_path}/t')) "
                "LAYOUT(FLAT()) LIFETIME(MIN 300 MAX 600)"
            )

            clique.make_query("DROP DICTIONARY t_dict")
            assert clique.make_query("EXISTS DICTIONARY t_dict") == [{"result": 0}]


@enable_sequoia
class TestYtDictionariesSequoia(TestYtDictionaries):
    pass
