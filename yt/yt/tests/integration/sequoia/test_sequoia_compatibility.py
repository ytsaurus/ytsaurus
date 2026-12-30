from yt_env_setup import YTEnvSetup

from yt_commands import (
    authors, create, get, alter_table, sync_mount_table, remove,
    sync_unmount_table, sync_flush_table, ls, set, wait, raises_yt_error
)

from sequoia_reconstructor import TABLE_NAMES
from yt_sequoia_helpers import create_sequoia_tool, get_ground_driver

from yt.sequoia_tools import backup, initialization

import pytest


##################################################################


class TestSequoiaCompatibility(YTEnvSetup):
    ENABLE_MULTIDAEMON = True

    USE_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True
    VALIDATE_SEQUOIA_TREE_CONSISTENCY = True
    NUM_CYPRESS_PROXIES = 1

    # To flush tablet store.
    NUM_NODES_GROUND = 3

    NUM_SECONDARY_MASTER_CELLS = 3
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["sequoia_node_host"]},
        # Master cell with tag 11 is reserved for portals.
        "11": {"roles": ["cypress_node_host"]},
        "12": {"roles": ["sequoia_node_host"]},
    }

    DELTA_CYPRESS_PROXY_CONFIG = {
        "logging": {
            "abort_on_alert": False,  # Incompatible schemas of Sequoia table.
        }
    }

    # To observe table schema change.
    ENABLE_GROUND_TABLE_MOUNT_CACHE = False

    @authors("kvk1920")
    @pytest.mark.parametrize("bypass_master_resolve", [False, True])
    def test_sequoia_table_schema_validation(self, bypass_master_resolve):
        CONFIG = {
            "object_service": {
                "allow_bypass_master_resolve": bypass_master_resolve
            }
        }
        set("//sys/cypress_proxies/@config", CONFIG)

        def check_config():
            for proxy in ls("//sys/cypress_proxies"):
                applied_config_path = f"//sys/cypress_proxies/{proxy}/orchid/dynamic_config_manager/applied_config"
                if get(f"{applied_config_path}/object_service/allow_bypass_master_resolve") != bypass_master_resolve:
                    return False
            return True

        wait(check_config)

        TABLE_PATH = "//sys/sequoia/child_nodes"
        TABLE_NAME = "child_nodes"

        ground_driver = get_ground_driver()
        schema = get(TABLE_PATH + "/@schema", driver=ground_driver)
        new_schema = schema + [{"name": "invalid_column", "type": "string"}]

        try:
            sync_unmount_table(TABLE_PATH, driver=ground_driver)
            alter_table(TABLE_PATH, schema=new_schema, driver=ground_driver)
            sync_mount_table(TABLE_PATH, driver=ground_driver)

            with raises_yt_error(f"Sequoia table \"{TABLE_NAME}\" has unexpected schema"):
                node_id = create("int64_node", "//tmp/some_node")
                get(f"#{node_id}/@path") == "//tmp/some_node"

            # Cypress still works.
            assert len(ls("//sys")) > 0
        finally:
            sync_unmount_table(TABLE_PATH, driver=ground_driver)
            remove(TABLE_PATH, driver=ground_driver)
            create(
                "table",
                TABLE_PATH,
                attributes={
                    "dynamic": True,
                    "schema": schema,
                    "tablet_cell_bundle": "sequoia-cypress",
                    "account": "sequoia",
                    "in_memory_mode": "uncompressed",
                },
                driver=ground_driver)
            sync_mount_table(TABLE_PATH, driver=ground_driver)

        node_id = create("int64_node", "//tmp/some_node")
        assert get(f"#{node_id}/@path") == "//tmp/some_node"


class TestSequoiaGroundBackup(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True
    VALIDATE_SEQUOIA_TREE_CONSISTENCY = True
    MASTER_CELL_DESCRIPTORS = {"10": {"roles": ["sequoia_node_host"]}}

    NUM_NODES_GROUND = 3
    NUM_SCHEDULERS_GROUND = 1
    NUM_CONTROLLER_AGENTS_GROUND = 1

    @authors("danilalexeev")
    @pytest.mark.timeout(300)
    def test_backup_unmounted_tables(self, monkeypatch):
        app = create_sequoia_tool()
        ground = app.ground_client
        reign = app.try_get_current_reign()
        source = (
            app.config_provider.get_ground_config().sequoia_root_cypress_path
        )
        parent = "//tmp/backup-sentinel"
        parent_id = create("map_node", parent)
        original_children = {
            key: create("map_node", f"{parent}/{key}") for key in ("updated", "removed")
        }
        live_children = {}
        destination = "//tmp/sequoia-backup"
        transactions = f"{source}/transactions"
        child_nodes = f"{source}/child_nodes"
        pin_tables = backup._pin_unmounted_tables

        def pin_and_remount(client, source_root):
            pinned = pin_tables(client, source_root)
            # The operator remounts the live tables outside the backup transaction.
            initialization.mount_tables(create_sequoia_tool(), reign)
            remove(f"{parent}/updated")
            live_children["updated"] = create("map_node", f"{parent}/updated")
            remove(f"{parent}/removed")
            live_children["inserted"] = create("map_node", f"{parent}/inserted")
            sync_flush_table(child_nodes, driver=get_ground_driver())
            return pinned

        def children(rows):
            return {row["child_key"]: row["child_id"] for row in rows if row["parent_id"] == parent_id}

        try:
            initialization.unmount_tables(app, reign)
            ground.mount_table(transactions, sync=True)
            with pytest.raises(ValueError, match="transactions"):
                backup.backup_ground(app, reign, destination)
            assert not ground.exists(destination)

            ground.unmount_table(transactions, sync=True)
            original_rows = list(ground.read_table(child_nodes))
            monkeypatch.setattr(backup, "_pin_unmounted_tables", pin_and_remount)
            backup.backup_ground(app, reign, destination)
            assert sorted(ground.list(destination)) == sorted(TABLE_NAMES)
            assert ground.get(f"{destination}/@ground_reign") == reign
            assert ground.get(f"{destination}/@source_root") == source
            for name in TABLE_NAMES:
                table = f"{destination}/{name}"
                assert not ground.get(f"{table}/@dynamic")
                assert ground.get(f"{table}/@sorted_by") == ground.get(f"{source}/{name}/@sorted_by")

            table = f"{destination}/child_nodes"
            assert ground.get(f"{table}/@source_schema") == ground.get(f"{child_nodes}/@schema")
            schema = ground.get(f"{table}/@schema")
            assert schema.attributes["unique_keys"]
            assert all("expression" not in column for column in schema)
            rows = list(ground.read_table(table))
            assert rows == original_rows
            assert children(rows) == original_children
            assert children(ground.read_table(child_nodes)) == live_children
        finally:
            ground.remove(destination, recursive=True, force=True)
            initialization.mount_tables(app, reign)
