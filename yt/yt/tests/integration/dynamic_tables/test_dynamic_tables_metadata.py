from .test_sorted_dynamic_tables import TestSortedDynamicTablesBase
from .test_ordered_dynamic_tables import TestOrderedDynamicTablesBase

from yt_env_setup import skip_if_rpc_driver_backend

from yt_commands import (
    authors, print_debug, wait, sync_mount_table, sync_unmount_table,
    ls, remove, insert_rows, select_rows, lookup_rows, alter_table,
    wait_for_tablet_state, sync_create_cells, pull_queue,
    clear_metadata_caches, execute_command, raises_yt_error, generate_uuid)

from yt_helpers import profiler_factory

from yt.common import YtError
from yt.environment.helpers import assert_items_equal

from yt_driver_bindings import Driver

import pytest  # noqa: F401

from copy import deepcopy

##################################################################


class TestSortedDynamicTablesMetadataCaching(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    USE_MASTER_CACHE = True

    DELTA_DRIVER_CONFIG = {
        "max_rows_per_write_request": 2,
        "table_mount_cache": {
            "expire_after_successful_update_time": 60000,
            "refresh_time": 60000,
            "expiration_period": 60000,
            "expire_after_failed_update_time": 1000,
            "expire_after_access_time": 300000,
        },
        "permission_cache": {
            "expire_after_successful_update_time": 60000,
            "refresh_time": 60000,
            "expire_after_failed_update_time": 1000,
            "expire_after_access_time": 300000,
        },
    }

    DELTA_NODE_CONFIG = {"tablet_node": {"tablet_snapshot_eviction_timeout": 0}}

    # Reimplement dynamic table commands without calling clear_metadata_caches()

    def _mount_table(self, path, **kwargs):
        kwargs["path"] = path
        return execute_command("mount_table", kwargs)

    def _unmount_table(self, path, **kwargs):
        kwargs["path"] = path
        return execute_command("unmount_table", kwargs)

    def _reshard_table(self, path, arg, **kwargs):
        kwargs["path"] = path
        kwargs["pivot_keys"] = arg
        return execute_command("reshard_table", kwargs)

    def _sync_mount_table(self, path, **kwargs):
        self._mount_table(path, **kwargs)
        print_debug("Waiting for tablets to become mounted")
        wait_for_tablet_state(path, "mounted", **kwargs)

    def _sync_unmount_table(self, path, **kwargs):
        self._unmount_table(path, **kwargs)
        print_debug("Waiting for tablets to become unmounted")
        wait_for_tablet_state(path, "unmounted", **kwargs)

    @authors("savrus")
    def test_select_with_expired_schema(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t")
        self._reshard_table("//tmp/t", [[], [1]])
        self._sync_mount_table("//tmp/t")
        rows = [{"key": i, "value": str(i)} for i in range(2)]
        insert_rows("//tmp/t", rows)
        assert_items_equal(select_rows("* from [//tmp/t]"), rows)
        self._sync_unmount_table("//tmp/t")
        alter_table(
            "//tmp/t",
            schema=[
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "key2", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
        )
        self._sync_mount_table("//tmp/t")
        expected = [{"key": i, "key2": None, "value": str(i)} for i in range(2)]
        assert_items_equal(select_rows("* from [//tmp/t]"), expected)

    @authors("savrus")
    def test_lookup_from_removed_table(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t2")
        self._sync_mount_table("//tmp/t2")
        rows = [{"key": i, "value": str(i)} for i in range(2)]

        # Do lookup to clear metadata and master cache.
        # Unfortunately master cache has old schema and it is retrieved in driver where key is constructed.
        # Client invalidate&retry doesn't rebuild driver's key so this lookup has no chances to be completed.
        try:
            lookup_rows("//tmp/t2", [{"key": 0}])
        except YtError:
            pass

        insert_rows("//tmp/t2", rows)
        assert_items_equal(select_rows("* from [//tmp/t2]"), rows)
        remove("//tmp/t2")
        self._create_simple_table("//tmp/t2")
        self._sync_mount_table("//tmp/t2")
        actual = lookup_rows("//tmp/t2", [{"key": 0}])
        assert actual == []


class TestSortedDynamicTablesMetadataCaching2(TestSortedDynamicTablesMetadataCaching):
    ENABLE_MULTIDAEMON = True
    USE_MASTER_CACHE = False

    @authors("savrus")
    @skip_if_rpc_driver_backend
    def test_metadata_cache_invalidation(self):
        sync_create_cells(1)
        self._create_simple_table("//tmp/t1", enable_compaction_and_partitioning=False)
        self._sync_mount_table("//tmp/t1")

        rows = [{"key": i, "value": str(i)} for i in range(3)]
        keys = [{"key": row["key"]} for row in rows]
        insert_rows("//tmp/t1", rows)
        assert_items_equal(lookup_rows("//tmp/t1", keys), rows)

        self._sync_unmount_table("//tmp/t1")
        with raises_yt_error("Cannot read from tablet .*"):
            lookup_rows("//tmp/t1", keys)
        clear_metadata_caches()
        self._sync_mount_table("//tmp/t1")

        assert_items_equal(lookup_rows("//tmp/t1", keys), rows)

        self._sync_unmount_table("//tmp/t1")
        with raises_yt_error("Cannot read from tablet .*"):
            select_rows("* from [//tmp/t1]")
        clear_metadata_caches()
        self._sync_mount_table("//tmp/t1")

        assert_items_equal(select_rows("* from [//tmp/t1]"), rows)

        def reshard_mounted_table(path, pivots):
            self._sync_unmount_table(path)
            self._reshard_table(path, pivots)
            self._sync_mount_table(path)

        reshard_mounted_table("//tmp/t1", [[], [1]])
        assert_items_equal(lookup_rows("//tmp/t1", keys), rows)

        reshard_mounted_table("//tmp/t1", [[], [1], [2]])
        assert_items_equal(select_rows("* from [//tmp/t1]"), rows)

        reshard_mounted_table("//tmp/t1", [[]])
        rows = [{"key": i, "value": str(i + 1)} for i in range(3)]
        with raises_yt_error("Error committing transaction"):
            insert_rows("//tmp/t1", rows)
        insert_rows("//tmp/t1", rows)

        insert_rows("//tmp/t1", rows)
        assert_items_equal(lookup_rows("//tmp/t1", keys), rows)


##################################################################


class TestSortedDynamicTablesMetadataCachingMulticell(TestSortedDynamicTablesMetadataCaching):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestSortedDynamicTablesMetadataCachingMulticell2(TestSortedDynamicTablesMetadataCaching2):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


###################################################################


class TestSortedDynamicTablesMetadataCachingRpcProxy(TestSortedDynamicTablesMetadataCaching):
    ENABLE_MULTIDAEMON = True
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True


class TestSortedDynamicTablesMetadataCachingRpcProxy2(TestSortedDynamicTablesMetadataCaching2):
    ENABLE_MULTIDAEMON = True
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True


###################################################################


class TestSortedDynamicTablesMetadataCachingOnRpcProxy(TestSortedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True

    DELTA_RPC_PROXY_CONFIG = {
        "cluster_connection": {
            "table_mount_cache": {
                "expire_after_successful_update_time": 5000,
                "expire_after_access_time": 5000,
            },
        }
    }

    @authors("akozhikhov")
    def test_profile_mount_cache_retries(self):
        table_path = f"//tmp/{generate_uuid()}"
        sync_create_cells(1)
        self._create_simple_table(table_path, enable_detailed_profiling=True)
        sync_mount_table(table_path)

        rows = [{"key": 1, "value": "one"}]
        insert_rows(table_path, rows)

        rpc_proxy = ls("//sys/rpc_proxies")[0]

        rpc_driver_config = deepcopy(self.Env.configs["rpc_driver"])
        rpc_driver_config["proxy_addresses"] = [rpc_proxy]
        rpc_driver_config["api_version"] = 3
        rpc_driver = Driver(config=rpc_driver_config)

        proxy_lookup_retry_count = profiler_factory().at_rpc_proxy(rpc_proxy).counter(
            name="rpc_proxy/detailed_table_statistics/retry_count",
            tags={"table_path": table_path})

        assert lookup_rows(table_path, [{"key": 1}], driver=rpc_driver) == rows

        sync_unmount_table(table_path)
        sync_mount_table(table_path)

        assert lookup_rows(table_path, [{"key": 1}], driver=rpc_driver) == rows
        wait(lambda: proxy_lookup_retry_count.get_delta() > 0)


class TestOrderedDynamicTablesMetadataCachingOnRpcProxy(TestOrderedDynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    NUM_RPC_PROXIES = 1

    DELTA_RPC_PROXY_CONFIG = {
        "cluster_connection": {
            "table_mount_cache": {
                "expire_after_successful_update_time": 5000,
                "expire_after_access_time": 5000,
            },
        }
    }

    @authors("nadya73")
    def test_profile_pull_queue_mount_cache_retries(self):
        table_path = f"//tmp/{generate_uuid()}"
        sync_create_cells(1)
        self._create_ordered_table(table_path, enable_detailed_profiling=True)
        sync_mount_table(table_path)

        rows = [{"key": 1, "value": "one"}]
        insert_rows(table_path, rows)

        rpc_proxy = ls("//sys/rpc_proxies")[0]

        proxy_pull_queue_retry_count = profiler_factory().at_rpc_proxy(rpc_proxy).counter(
            name="rpc_proxy/detailed_table_statistics/retry_count",
            tags={"table_path": table_path})

        def _remove_system_columns(rows):
            return [{"key": row["key"], "value": row["value"]} for row in rows]

        assert _remove_system_columns(pull_queue(table_path, offset=0, partition_index=0)) == rows

        sync_unmount_table(table_path)
        sync_mount_table(table_path)

        assert _remove_system_columns(pull_queue(table_path, offset=0, partition_index=0)) == rows
        wait(lambda: proxy_pull_queue_retry_count.get_delta() > 0)
