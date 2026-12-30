import builtins
import time

from yt.common import YtError
from yt_env_setup import (
    YTEnvSetup,
    Restarter,
    NODES_SERVICE,
    MASTERS_SERVICE
)

from yt_sequoia_helpers import (
    select_rows_from_ground, lookup_rows_in_ground, mangle_sequoia_path,
    get_ground_driver, resolve_sequoia_id, resolve_sequoia_path,
)

from yt.sequoia_tools import DESCRIPTORS

from yt_commands import (
    authors, commit_transaction, create, create_host, get, get_cell_tag, raises_yt_error,
    remove, get_singular_chunk_id, remove_host, write_table, read_table, wait, exists,
    ls, set, link, lock, build_master_snapshots,
    start_transaction, abort_transaction, sync_mount_table, sync_unmount_table,
    sync_compact_table, set_nodes_banned, set_node_banned,
    get_account_disk_space_limit, set_account_disk_space_limit,
    get_active_primary_master_leader_address, gc_collect, copy, get_driver, wait_for_sys_config_sync,
    execute_batch, make_batch_request, get_batch_output, get_batch_error,
)

from yt.wrapper import yson

from yt_helpers import profiler_factory

import pytest

##################################################################


def sequoia_tables_empty():
    return all(
        select_rows_from_ground(f"* from [{table.get_default_path()}]") == []
        for table in DESCRIPTORS.get_group("chunk_tables"))


class TestSequoiaReplicas(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    USE_SEQUOIA = True
    NUM_SECONDARY_MASTER_CELLS = 0
    NUM_NODES = 9
    NUM_TEST_PARTITIONS = 6
    NUM_MASTERS = 5

    TABLE_MEDIUM_1 = "table_medium_1"
    TABLE_MEDIUM_2 = "table_medium_2"

    MEDIUM_CONFIG = {
        TABLE_MEDIUM_1: {"locations_per_node": {0: 1, 1: 1, 2: 1}},
        TABLE_MEDIUM_2: {"locations_per_node": {3: 1, 4: 1, 5: 1}},
        "default": {"locations_per_node": {6: 1, 7: 1, 8: 1}},
    }

    table_node_indexes = [0, 1, 2]

    DELTA_MASTER_CONFIG = {
        "chunk_manager": {
            "allow_multiple_erasure_parts_per_node": True,
        },
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "sequoia_manager": {
            # Making sure we do not use it for replicas.
            "enable": False
        },
        "chunk_manager": {
            "replica_approve_timeout": 5000,
            # COMPAT(grphil): We keep sequoia store configs in compat format to test config migrations
            "sequoia_chunk_replicas": {
                "replicas_percentage": 100,
                "enable_sequoia_chunk_refresh": True,
                "sequoia_chunk_refresh_period": 100,
                "fetch_replicas_from_sequoia": True,
                "validate_sequoia_replicas_fetch": True,
                "batch_chunk_confirmation": True
            },
            "data_node_tracker": {
                "enable_location_indexes_in_data_node_heartbeats": True
            }
        }
    }

    # It doesn't works with table unmounts.
    ENABLE_GROUND_TABLE_MOUNT_CACHE = False

    def _get_purgatory_size(self):
        total_purgatory_size = 0
        secondary_masters = get("//sys/secondary_masters")
        for cell_tag in secondary_masters:
            for address in secondary_masters[cell_tag]:
                if not get("//sys/secondary_masters/{}/{}/orchid/monitoring/hydra/active_leader".format(cell_tag, address)):
                    continue
                profiler = profiler_factory().at_secondary_master(cell_tag, address)
                total_purgatory_size += profiler.gauge("chunk_server/sequoia_chunk_purgatory_size").get()

        profiler = profiler_factory().at_primary_master(get_active_primary_master_leader_address(self))
        total_purgatory_size += profiler.gauge("chunk_server/sequoia_chunk_purgatory_size").get()
        return total_purgatory_size

    def _is_purgatory_empty(self):
        return self._get_purgatory_size() == 0

    def _get_refresh_queue_size(self):
        total_refresh_queue_size = 0
        cell_tags = list(ls("//sys/secondary_masters")) + ["10"]
        for cell_tag in cell_tags:
            queue_path = DESCRIPTORS.chunk_refresh_queue.get_default_path() + "_" + cell_tag
            total_refresh_queue_size += len(select_rows_from_ground(f"* from [{queue_path}] where [$tablet_index] >= -1"))
        return total_refresh_queue_size

    def _is_refresh_queue_empty(self):
        return self._get_refresh_queue_size() == 0

    def _get_global_sequoia_chunk_refresh_cell_status(self, cell_tag, master_statuses):
        enabled = None
        total_chunks_processed = 0
        completed_shards = 0
        active_shards = builtins.set()
        epochs = dict()

        shards = [None] * 60

        for master, status in master_statuses.items():
            chunks_processed = 0
            if enabled is None:
                enabled = status["global_refresh_enabled"]
            if status["global_refresh_enabled"] != enabled:
                return {"status": "unknown", "chunks_processed": 0, "completed": False}
            epochs[master] = status["global_refresh_epoch"]

            for shard_index in range(len(status["shards"])):
                shard = status["shards"][shard_index]

                if shard["active"]:
                    if shard_index in active_shards:
                        return {"status": "unknown", "chunks_processed": 0, "completed": False}
                    active_shards.add(shard_index)
                    assert shard["global_refresh_status"] != "disabled"
                    shards[shard_index] = shard
                    shards[shard_index]["master"] = master
                else:
                    assert shard["global_refresh_status"] == "disabled"
                    assert shard["global_refresh_chunks_processed"] == 0

                if shard["global_refresh_status"] == "completed":
                    completed_shards += 1
                    assert enabled

                chunks_processed += shard["global_refresh_chunks_processed"]
            assert status["global_refresh_chunks_processed"] == chunks_processed
            total_chunks_processed += chunks_processed

        if len(active_shards) != 60:
            return {"status": "unknown", "chunks_processed": 0, "completed": False}

        return {
            "status": "enabled" if enabled else "disabled",
            "chunks_processed": total_chunks_processed,
            "completed": completed_shards == 60,
            "shards": {cell_tag: shards},
            "epochs": epochs,
        }

    def _get_global_sequoia_chunk_refresh_status(self):
        primary_cell_tag = str(self.Env.yt_config.primary_cell_tag)
        cell_dirs = {primary_cell_tag: "//sys/primary_masters"}
        cell_dirs.update({cell_tag: f"//sys/secondary_masters/{cell_tag}" for cell_tag in ls("//sys/secondary_masters")})
        master_lists = execute_batch([
            make_batch_request("list", path=cell_dir, return_only_value=True)
            for cell_dir in cell_dirs.values()
        ])
        masters = [
            (cell_tag, master)
            for cell_tag, result in zip(cell_dirs, master_lists)
            for master in get_batch_output(result)
        ]
        results = execute_batch([
            make_batch_request(
                "get",
                path=f"{cell_dirs[cell_tag]}/{master}/orchid/chunk_manager/sequoia_chunk_refresher_status",
                return_only_value=True,
            )
            for cell_tag, master in masters
        ])
        master_statuses = {cell_tag: {} for cell_tag in cell_dirs}
        for (cell_tag, master), result in zip(masters, results):
            if get_batch_error(result) is None:
                master_statuses[cell_tag][master] = get_batch_output(result)

        status = self._get_global_sequoia_chunk_refresh_cell_status(primary_cell_tag, master_statuses[primary_cell_tag])

        if status["status"] == "unknown":
            return status

        for cell_tag in cell_dirs:
            if cell_tag == primary_cell_tag:
                continue
            secondary_status = self._get_global_sequoia_chunk_refresh_cell_status(cell_tag, master_statuses[cell_tag])
            if secondary_status["status"] == "unknown" or secondary_status["status"] != status["status"]:
                return {"status": "unknown", "chunks_processed": 0, "completed": False}
            status["chunks_processed"] += secondary_status["chunks_processed"]
            status["completed"] = status["completed"] and secondary_status["completed"]
            status["shards"][cell_tag] = secondary_status["shards"][cell_tag]
            status["shards"] |= secondary_status["shards"]

        return status

    def _check_location_refresh_queue_size(self, expected_size):
        cell_dirs = ["//sys/primary_masters"] + [f"//sys/secondary_masters/{cell_tag}" for cell_tag in ls("//sys/secondary_masters")]
        for cell_dir in cell_dirs:
            for master in ls(cell_dir):
                wait(lambda: get(f"{cell_dir}/{master}/orchid/chunk_manager/sequoia_chunk_refresher_status/awaiting_refresh_location_count") == expected_size)

    def teardown_method(self, method):
        try:
            chunk_manager_config = get("//sys/@config/chunk_manager")
            chunk_manager_config.setdefault("testing", {})["disable_sequoia_chunk_refresh"] = False
            replicas_config = chunk_manager_config["sequoia_chunk_replicas"]
            replicas_config["enable_sequoia_chunk_refresh"] = True
            replicas_config["enable_chunk_purgatory"] = True
            set("//sys/@config/chunk_manager", chunk_manager_config)

            ground_driver = get_ground_driver()
            chunk_tables = {table.get_default_path() for table in DESCRIPTORS.get_group("chunk_tables")}
            for table in ls("//sys/sequoia", attributes=["tablet_state"], driver=ground_driver):
                path = f"//sys/sequoia/{table}"
                if path not in chunk_tables or table.attributes["tablet_state"] == "mounted":
                    continue
                wait(lambda: get(f"{path}/@tablet_state", driver=ground_driver) in ("mounted", "unmounted"))
                if get(f"{path}/@tablet_state", driver=ground_driver) == "unmounted":
                    sync_mount_table(path, driver=ground_driver)

            unapproved_replicas_path = DESCRIPTORS.unapproved_chunk_replicas.get_default_path()
            mount_config = get(f"{unapproved_replicas_path}/@mount_config", driver=ground_driver)
            mount_config["min_data_versions"] = 0
            set(f"{unapproved_replicas_path}/@mount_config", {
                **mount_config,
                "max_data_ttl": 0,
            }, driver=ground_driver)
            try:
                sync_compact_table(unapproved_replicas_path, driver=ground_driver)
                wait(sequoia_tables_empty)
            finally:
                sync_unmount_table(unapproved_replicas_path, driver=ground_driver)
                set(f"{unapproved_replicas_path}/@mount_config", mount_config, driver=ground_driver)
                sync_mount_table(unapproved_replicas_path, driver=ground_driver)
        finally:
            super(TestSequoiaReplicas, self).teardown_method(method)

    @authors("grphil")
    def test_table_created_and_removed(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        create("table", "//tmp/t", attributes={"primary_medium": self.TABLE_MEDIUM_1})
        write_table("//tmp/t", [{"x": 1}])

        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 3)
        rows = select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")
        assert len(rows) == 1
        assert len(rows[0]["stored_replicas"]) == 3

        remove("//tmp/t")

        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 0)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 0)

    @authors("aleksandra-zh")
    @pytest.mark.parametrize("erasure_codec", ["none", "lrc_12_2_2"])
    def test_chunk_replicas_node_offline1(self, erasure_codec):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1, "erasure_codec": erasure_codec})

        write_table("//tmp/t", [{"x": 1}])
        assert read_table("//tmp/t") == [{"x": 1}]

        chunk_id = get_singular_chunk_id("//tmp/t")

        get("//tmp/t/@chunk_media_statistics")

        desired_replica_count = 3 if erasure_codec == "none" else 16
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == desired_replica_count)

        rows = select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")
        assert len(rows) == 1
        assert len(rows[0]["stored_replicas"]) == desired_replica_count

        with Restarter(self.Env, NODES_SERVICE, indexes=self.table_node_indexes):
            assert len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 0
            assert len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}] where yson_length(stored_replicas) > 0")) == 0

        remove("//tmp/t")

        wait(lambda: not exists("#{}".format(chunk_id)))
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 0)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 0)

    @authors("aleksandra-zh")
    @pytest.mark.parametrize("erasure_codec", ["none", "lrc_12_2_2"])
    def test_chunk_replicas_node_offline2(self, erasure_codec):
        def no_chunk():
            for node in ls("//sys/cluster_nodes"):
                if chunk_id in ls("//sys/cluster_nodes/{0}/orchid/data_node/stored_chunks".format(node)):
                    return False

            return True

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)
        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1, "erasure_codec": erasure_codec})

        write_table("//tmp/t", [{"x": 1}])
        assert read_table("//tmp/t") == [{"x": 1}]

        chunk_id = get_singular_chunk_id("//tmp/t")

        desired_replica_count = 3 if erasure_codec == "none" else 16
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == desired_replica_count)

        with Restarter(self.Env, NODES_SERVICE, indexes=self.table_node_indexes):
            remove("//tmp/t")
            wait(lambda: not exists("#{}".format(chunk_id)))
            wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 0)
            wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 0)
            wait(self._is_purgatory_empty)

        wait(no_chunk)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 0)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 0)

    @authors("aleksandra-zh")
    def test_chunk_replicas_purgatory(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)
        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1})

        write_table("//tmp/t", [{"x": 1}])
        assert read_table("//tmp/t") == [{"x": 1}]

        chunk_id = get_singular_chunk_id("//tmp/t")

        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 3)

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_chunk_purgatory", False)
        remove("//tmp/t")
        wait(lambda: not exists("#{}".format(chunk_id)))
        wait(lambda: not self._is_purgatory_empty())

        with Restarter(self.Env, NODES_SERVICE, indexes=self.table_node_indexes):
            pass

        def no_destroyed_replicas():
            for node_address in ls("//sys/cluster_nodes"):
                if get("//sys/cluster_nodes/{0}/@destroyed_chunk_replica_count".format(node_address)) > 0:
                    return False
            return True
        wait(no_destroyed_replicas)

        def no_sequoia_chunk_replicas():
            for node_address in ls("//sys/cluster_nodes"):
                chunk_replica_count = get("//sys/cluster_nodes/{0}/@chunk_replica_count".format(node_address))
                if chunk_replica_count.get(self.TABLE_MEDIUM_1, 0) > 0:
                    return False
            return True
        wait(no_sequoia_chunk_replicas)

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_chunk_purgatory", True)

        wait(self._is_purgatory_empty)
        wait(no_destroyed_replicas)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 0)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 0)

    @authors("grphil")
    @pytest.mark.parametrize("purgatory_enabled_during_restart", [True, False])
    def test_dead_chunks_are_removed(self, purgatory_enabled_during_restart):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)
        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1})

        write_table("//tmp/t", [{"x": 1}])
        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 3)

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_chunk_purgatory", False)
        with Restarter(self.Env, NODES_SERVICE, indexes=self.table_node_indexes):
            remove("//tmp/t")
            wait(lambda: not exists("#{}".format(chunk_id)))
            wait(lambda: not self._is_purgatory_empty())
            wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 0)

            def check_chunk_replica():
                chunk_replicas = select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")
                if len(chunk_replicas) != 1:
                    return False
                return len(chunk_replicas[0]["stored_replicas"]) == 0

            wait(check_chunk_replica)

            if purgatory_enabled_during_restart:
                set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_chunk_purgatory", True)
                wait(self._is_purgatory_empty)
                wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 0)
                set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_chunk_purgatory", False)

        if (isinstance(self, TestOnlySequoiaReplicas)):
            wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)
            wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 3)

        wait(lambda: not self._is_purgatory_empty())
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_chunk_purgatory", True)

        wait(self._is_purgatory_empty)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 0)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 0)

    @authors("aleksandra-zh")
    def test_replication(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)
        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1, "replication_factor": 2})

        write_table("//tmp/t", [{"x": 1}], table_writer={"upload_replication_factor": 2})
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 2)

        assert read_table("//tmp/t") == [{"x": 1}]

        chunk_id = get_singular_chunk_id("//tmp/t")

        set("//tmp/t/@replication_factor", 3)

        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_id))) == 3)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 3)

        remove("//tmp/t")

    @authors("aleksandra-zh")
    def test_last_seen_replicas(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1})

        write_table("//tmp/t", [{"x": 1}])
        assert read_table("//tmp/t") == [{"x": 1}]

        chunk_id = get_singular_chunk_id("//tmp/t")

        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 3)

        rows = select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")
        assert len(rows) == 1
        assert len(rows[0]["last_seen_replicas"]) == 3

        assert read_table("//tmp/t") == [{"x": 1}]
        chunk_id = get_singular_chunk_id("//tmp/t")

        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_id))) == 3)
        wait(lambda: len(get("#{}/@last_seen_replicas".format(chunk_id))) == 3)

        remove("//tmp/t")

    @authors("kvk1920")
    def test_last_seen_replicas_fairness(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", [{"key": 42, "value": "hello!"}])
        chunk_id = get_singular_chunk_id("//tmp/t")

        def get_stored_replicas():
            return {str(r) for r in get(f"#{chunk_id}/@stored_replicas")}

        wait(lambda: len(get_stored_replicas()) == 3)

        replicas = get_stored_replicas()
        # This makes current test deterministic.
        set_nodes_banned([node for node in ls("//sys/cluster_nodes") if node not in replicas], True)

        def get_last_seen_replicas():
            return {str(r) for r in get(f"#{chunk_id}/@last_seen_replicas")}

        flaky_node = list(replicas)[0]

        # Last seen replica count is 3 for Sequoia.
        for _ in range(4):
            wait(lambda: len(get_stored_replicas()) == 3)
            set_node_banned(flaky_node, True)
            wait(lambda: len(get_stored_replicas()) == 2)
            set_node_banned(flaky_node, False)
            wait(lambda: len(get_stored_replicas()) == 3)

        stored_replicas = get_stored_replicas()
        last_seen_replicas = get_last_seen_replicas()
        assert stored_replicas == last_seen_replicas

        remove("//tmp/t")

    @authors("aleksandra-zh")
    @pytest.mark.parametrize("erasure_codec", ["none", "lrc_12_2_2"])
    def test_refresh(self, erasure_codec):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1, "erasure_codec": erasure_codec})

        write_table("//tmp/t", [{"x": 1}])
        assert read_table("//tmp/t") == [{"x": 1}]

        chunk_id = get_singular_chunk_id("//tmp/t")

        desired_replica_count = 3 if erasure_codec == "none" else 16

        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == desired_replica_count)

        with Restarter(self.Env, NODES_SERVICE):
            wait(lambda: chunk_id in get("//sys/lost_chunks"))
            set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/validate_sequoia_replicas_fetch", False)
            set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_sequoia_replicas_on_master", False)

        wait(lambda: chunk_id not in get("//sys/lost_chunks"))

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/process_removed_sequoia_replicas_on_master", False)

        with Restarter(self.Env, NODES_SERVICE):
            wait(lambda: chunk_id in get("//sys/lost_chunks"))

        remove("//tmp/t")

    @authors("aleksandra-zh")
    def test_unapproved(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        ground_driver = get_ground_driver()
        unapproved_replicas_path = DESCRIPTORS.unapproved_chunk_replicas.get_default_path()
        sync_unmount_table(unapproved_replicas_path, driver=ground_driver)
        set("{}/@mount_config/min_data_versions".format(unapproved_replicas_path), 1, driver=ground_driver)
        sync_mount_table(unapproved_replicas_path, driver=ground_driver)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1})

        write_table("//tmp/t", [{"x": 1}])
        assert read_table("//tmp/t") == [{"x": 1}]

        chunk_id = get_singular_chunk_id("//tmp/t")

        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 3)

        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.unapproved_chunk_replicas.get_default_path()}]")) == 1)

        set("//sys/@config/chunk_manager/replica_approve_timeout", 100000)
        assert len(get("#{}/@unapproved_sequoia_replicas".format(chunk_id))) > 0
        set("//sys/@config/chunk_manager/replica_approve_timeout", 0)
        assert len(get("#{}/@unapproved_sequoia_replicas".format(chunk_id))) == 0

        set("//sys/@config/chunk_manager/replica_approve_timeout", 5000)

        sync_unmount_table(unapproved_replicas_path, driver=ground_driver)
        set("{}/@mount_config/min_data_versions".format(unapproved_replicas_path), 0, driver=ground_driver)
        sync_mount_table(unapproved_replicas_path, driver=ground_driver)

        remove("//tmp/t")

    @authors("aleksandra-zh")
    @pytest.mark.parametrize("erasure_codec", ["none", "lrc_12_2_2"])
    def test_sequoia_refresh(self, erasure_codec):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", True)
        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1, "erasure_codec": erasure_codec})

        write_table("//tmp/t", [{"x": 1}])

        chunk_id = get_singular_chunk_id("//tmp/t")
        parts = chunk_id.split("-")
        cell_tag = parts[2][:-4]

        queue_path = DESCRIPTORS.chunk_refresh_queue.get_default_path() + "_" + str(int(cell_tag, 16))
        wait(lambda: len(select_rows_from_ground(f"* from [{queue_path}] where [$tablet_index] >= -1")) > 0)

        set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", False)

        with Restarter(self.Env, NODES_SERVICE):
            wait(lambda: chunk_id in get("//sys/lost_chunks"))

        wait(lambda: chunk_id not in get("//sys/lost_chunks"))
        wait(lambda: len(select_rows_from_ground(f"* from [{queue_path}] where [$tablet_index] >= -1")) == 0)

        remove("//tmp/t")

    @authors("grphil")
    @pytest.mark.timeout(180)
    def test_global_sequoia_refresh_batches(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/global_sequoia_chunk_refresh_period", 100)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/global_sequoia_chunk_refresh_batch_size", 1)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", False)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 100000)

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "disabled")

        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1})

        # We need at least 61 chunks to have shard with multiple chunks
        chunk_count = 61
        for i in range(chunk_count):
            write_table("<append=%true>//tmp/t", [{str(i): i}])

        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == chunk_count)

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", True)

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "enabled")
        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["completed"])
        assert self._get_global_sequoia_chunk_refresh_status()["chunks_processed"] == chunk_count

        remove("//tmp/t")

    @authors("grphil")
    def test_global_sequoia_refresh_with_purgatory(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", False)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/global_sequoia_chunk_refresh_period", 100)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/global_sequoia_chunk_refresh_batch_size", 4)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "disabled")

        tables = [f"//tmp/t{i}" for i in range(10)]
        chunks = []
        cell_tags = builtins.set()
        for table in tables:
            create("table", table,  attributes={"primary_medium": self.TABLE_MEDIUM_1})
            write_table(table, [{"x": table}])
            chunk_id = get_singular_chunk_id(table)
            chunks.append(chunk_id)
            cell_tag_in_id = chunk_id.split("-")[2][:-4]
            cell_tags.add(str(int(cell_tag_in_id, 16)))

        def check_has_replicas_count(expected_count):
            chunk_replicas = select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")
            if len(chunk_replicas) != len(chunks):
                return False
            for chunk in chunk_replicas:
                if len(chunk["stored_replicas"]) != expected_count:
                    return False
            return True

        wait(lambda: check_has_replicas_count(3))

        wait(self._is_refresh_queue_empty)

        set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", False)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", True)

        assert self._get_global_sequoia_chunk_refresh_status()["status"] == "disabled"

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_chunk_purgatory", False)

        for table in tables:
            remove(table)

        assert self._is_refresh_queue_empty()
        for chunk_id in chunks:
            wait(lambda: not exists("#{}".format(chunk_id)))

        assert self._is_refresh_queue_empty()
        wait(lambda: self._get_purgatory_size() == len(chunks))
        assert self._is_refresh_queue_empty()

        if not get("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_sequoia_replicas_on_master"):
            assert check_has_replicas_count(3)
            set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_chunk_purgatory", True)
            wait(self._is_purgatory_empty)
            set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_chunk_purgatory", False)
            wait(self._is_purgatory_empty)

        wait(lambda: check_has_replicas_count(0))
        assert self._is_refresh_queue_empty()

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)

        def check_global_refresh_completed():
            status = self._get_global_sequoia_chunk_refresh_status()
            if not status["completed"]:
                return False
            assert status["chunks_processed"] == len(chunks)
            return True

        wait(check_global_refresh_completed)

        if get("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_sequoia_replicas_on_master"):
            wait(lambda: self._get_purgatory_size() == len(chunks))
        else:
            wait(self._is_purgatory_empty)

        # We should not refresh any chunk because the testing/disable_sequoia_chunk_refresh is set to True.
        wait(lambda: not self._is_refresh_queue_empty())

        set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", False)
        wait(self._is_refresh_queue_empty)
        wait(lambda: not self._is_purgatory_empty())
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_chunk_purgatory", True)
        wait(self._is_purgatory_empty)
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 0)

    @authors("grphil")
    @pytest.mark.timeout(120)
    def test_global_sequoia_refresh_reshard(self):
        if self.NUM_SECONDARY_MASTER_CELLS > 0:
            pytest.skip("Unsupported for multicell")

        set("//sys/@config/incumbent_manager", {
            "scheduler": {
                "incumbents": {
                    "chunk_replicator": {
                        "use_followers": True,
                        "weight": 10**6,
                    }
                }
            },
            "peer_lease_duration": 1000,
            "peer_grace_period": 2000,
            "banned_peers": [],
        })

        # Recreate leases with new durations.
        with Restarter(self.Env, MASTERS_SERVICE):
            pass

        def check_up():
            for master in ls("//sys/primary_masters"):
                address = f"//sys/primary_masters/{master}/orchid"
                if get(f"{address}/monitoring/hydra/state") not in ["leading", "following"]:
                    return False
            return True

        wait(check_up, ignore_exceptions=True)
        self.Env.synchronize()

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/global_sequoia_chunk_refresh_period", 100)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", False)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        create("table", "//tmp/t", attributes={"primary_medium": self.TABLE_MEDIUM_1})
        write_table("//tmp/t", [{"x": "y"}])

        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")) == 1)

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", True)

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "enabled")
        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["completed"])
        assert self._get_global_sequoia_chunk_refresh_status()["chunks_processed"] == 1

        for _ in range(2):
            master = None
            chunk_shard_index = None

            global_refresh_status = self._get_global_sequoia_chunk_refresh_status()
            for shard_index in range(60):
                shard = global_refresh_status["shards"]["10"][shard_index]
                if shard["global_refresh_chunks_processed"] == 1:
                    assert master is None
                    master = shard["master"]
                    chunk_shard_index = shard_index

            assert master is not None
            index_to_stop = self.Env.configs["master"][0]["primary_master"]["addresses"].index(master)

            self.Env.kill_service("master", indexes=[index_to_stop])

            def is_reshard_completed():
                status = self._get_global_sequoia_chunk_refresh_status()

                return status["status"] == "enabled" and \
                    status["completed"] and \
                    status["chunks_processed"] == 1 and \
                    status["shards"]["10"][chunk_shard_index]["global_refresh_chunks_processed"] == 1 and \
                    status["shards"]["10"][chunk_shard_index]["master"] != master

            wait(is_reshard_completed)

            self.Env.start_master_cell(set_config=False)

            wait(lambda: get(f"//sys/primary_masters/{master}/orchid/monitoring/hydra/active", default=False), ignore_exceptions=True)

            def is_master_returned():
                status = self._get_global_sequoia_chunk_refresh_status()
                if status["status"] != "enabled" or not status["completed"] or status["chunks_processed"] != 1:
                    return False

                for shard in status["shards"]["10"]:
                    if shard["master"] == master:
                        return True
                return False
            wait(is_master_returned)

        remove("//tmp/t")

    def _schedule_all_location_refresh(self):
        create("table", "//tmp/t",  attributes={"primary_medium": self.TABLE_MEDIUM_1})
        write_table("//tmp/t", [{"x": 1}])

        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.location_replicas.get_default_path()}]")) == 3)
        wait(self._is_refresh_queue_empty)

        set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", True)
        assert get("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_location_refresh")
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_concurrent_locations_to_refresh", 0)

        # The easiest way to refresh node without any state changes is to change it's host.
        nodes = ls("//sys/cluster_nodes")
        for i, node in enumerate(nodes):
            host = f"h{i}"
            create_host(host)
            set(f"//sys/cluster_nodes/{node}/@host", host)

    def _clear_hosts(self):
        for node in ls("//sys/cluster_nodes"):
            set(f"//sys/cluster_nodes/{node}/@host", node)

        for host in ls("//sys/hosts"):
            try:
                remove_host(host)
            except YtError:
                pass

    @authors("grphil")
    def test_location_refresh(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", False)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        self._schedule_all_location_refresh()
        self._check_location_refresh_queue_size(self.NUM_NODES)

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_concurrent_locations_to_refresh", 10)
        self._check_location_refresh_queue_size(0)
        wait(lambda: self._get_refresh_queue_size() == 3)

        set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", False)
        wait(self._is_refresh_queue_empty)

        remove("//tmp/t")
        self._clear_hosts()

    def _check_global_refresh_restarted(self, old_status):
        new_status = self._get_global_sequoia_chunk_refresh_status()
        if new_status["status"] != "enabled" or new_status["completed"] or new_status["chunks_processed"] != 0:
            return False

        for master, epoch in new_status["epochs"].items():
            if epoch != old_status["epochs"][master] + 1:
                return False
        return True

    @authors("grphil")
    def test_location_refresh_trigger_global_refresh1(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", False)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "disabled")

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", True)
        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["completed"])

        old_status = self._get_global_sequoia_chunk_refresh_status()
        assert old_status["status"] == "enabled"
        assert old_status["completed"]
        assert old_status["chunks_processed"] == 0

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/global_sequoia_chunk_refresh_batch_size", 0)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_locations_awaiting_refresh", self.NUM_NODES - 2)

        self._schedule_all_location_refresh()
        self._check_location_refresh_queue_size(1)
        wait(lambda: self._check_global_refresh_restarted(old_status))

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/global_sequoia_chunk_refresh_batch_size", 10)
        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["completed"])
        assert self._get_global_sequoia_chunk_refresh_status()["chunks_processed"] == 1

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_concurrent_locations_to_refresh", 10)
        self._check_location_refresh_queue_size(0)
        set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", False)
        remove("//tmp/t")
        self._clear_hosts()

    @authors("grphil")
    def test_location_refresh_trigger_global_refresh2(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", False)
        set("//sys/accounts/tmp/@resource_limits/disk_space_per_medium/{}".format(self.TABLE_MEDIUM_1), 10000)

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "disabled")

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", True)
        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["completed"])

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["completed"])
        old_status = self._get_global_sequoia_chunk_refresh_status()
        assert old_status["status"] == "enabled"
        assert old_status["completed"]
        assert old_status["chunks_processed"] == 0

        self._schedule_all_location_refresh()
        self._check_location_refresh_queue_size(self.NUM_NODES)

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/global_sequoia_chunk_refresh_batch_size", 0)

        ground_driver = get_ground_driver()
        location_replicas_path = DESCRIPTORS.location_replicas.get_default_path()
        sync_unmount_table(location_replicas_path, driver=ground_driver)

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_unsuccessful_location_refresh_attempts", 1)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_concurrent_locations_to_refresh", 10)

        self._check_location_refresh_queue_size(0)
        assert self._is_refresh_queue_empty()
        wait(lambda: self._check_global_refresh_restarted(old_status))

        sync_mount_table(location_replicas_path, driver=ground_driver)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/global_sequoia_chunk_refresh_batch_size", 10)

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["completed"])
        assert self._get_global_sequoia_chunk_refresh_status()["chunks_processed"] == 1
        set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", False)
        remove("//tmp/t")
        self._clear_hosts()

    @authors("grphil")
    def test_fill_replicas_using_validation_heartbeat_fixes(self):
        if not get("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_sequoia_replicas_on_master"):
            pytest.skip("store_sequoia_replicas_on_master is enabled")

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", False)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", False)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)

        create("table", "//tmp/t")

        # Create multiple chunks
        chunk_count = 10
        for i in range(chunk_count):
            write_table("<append=%true>//tmp/t", [{str(i): i}])

        chunk_ids = get("//tmp/t/@chunk_ids")
        for chunk_id in chunk_ids:
            wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

        set("//sys/@config/chunk_manager/data_node_tracker/enable_validation_full_heartbeats", False)
        time.sleep(1)

        set("//sys/@config/cell_master/logging/message_level_overrides",
            {
                "Sequoia replicas validation failed": "debug",
            })
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/fix_sequoia_replicas_if_replica_validation_failed", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)

        set("//sys/@config/chunk_manager/data_node_tracker/enable_validation_full_heartbeats", True)

        time.sleep(2)

        for chunk_id in chunk_ids:
            wait(lambda: len(get(f"#{chunk_id}/@stored_sequoia_replicas")) == 3)
            # We additionally get stored replicas to trigger validation of replica fetch.
            get(f"#{chunk_id}/@stored_sequoia_replicas")

        set("//sys/@config/cell_master/logging/message_level_overrides", {})
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/fix_sequoia_replicas_if_replica_validation_failed", False)

        time.sleep(2)

        remove("//tmp/t")

    @authors("grphil")
    def test_sequoia_replica_modifications_throttling(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)
        set("//sys/@config/chunk_manager/data_node_tracker/validate_sequoia_replicas", False)

        create("table", "//tmp/t1")
        write_table("//tmp/t1", [{"a": "b"}])
        chunk_id = get_singular_chunk_id("//tmp/t1")

        wait(lambda: len(get(f"#{chunk_id}/@stored_sequoia_replicas")) == 3)

        def get_node_count(state):
            node_count = 0
            for node in ls("//sys/data_nodes", attributes=["state"]):
                if node.attributes["state"] == state:
                    node_count += 1
            return node_count

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/throttle_sequoia_replica_modifications", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_concurrent_sequoia_replica_modifications", 0)

        self.Env.kill_nodes(wait_offline=False)
        time.sleep(2)
        assert get_node_count("offline") < self.NUM_NODES

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_concurrent_sequoia_replica_modifications", 1)
        wait(lambda: get_node_count("offline") == self.NUM_NODES)

        set("//sys/@config/chunk_manager/testing/sleep_duration_before_sequoia_replica_modifications", 1000)
        self.Env.start_nodes(sync=False)

        time.sleep(3)
        assert get_node_count("online") < self.NUM_NODES

        set("//sys/@config/chunk_manager/testing/sleep_duration_before_sequoia_replica_modifications", 0)
        self.Env.synchronize()

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_concurrent_sequoia_replica_modifications", 0)
        create("table", "//tmp/t2")
        write_table("//tmp/t2", [{"a": "b"}])
        chunk_id = get_singular_chunk_id("//tmp/t2")

        time.sleep(3)
        assert len(get(f"#{chunk_id}/@stored_sequoia_replicas")) < 3

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_concurrent_sequoia_replica_modifications", 1)
        wait(lambda: len(get(f"#{chunk_id}/@stored_sequoia_replicas")) == 3)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/throttle_incremental_heartbeat_sequoia_replica_modifications", False)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_concurrent_sequoia_replica_modifications", 0)

        create("table", "//tmp/t3")
        write_table("//tmp/t3", [{"a": "b"}])

        create("table", "//tmp/t4")
        write_table("//tmp/t4", [{"a": "b"}])

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/throttle_sequoia_replica_modifications", False)

        self.Env.kill_nodes(wait_offline=True)

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/throttle_sequoia_replica_modifications", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_per_replica_sequoia_modifications_throttling", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/max_concurrent_replicas_in_sequoia_replica_modifications", 1)
        set("//sys/@config/chunk_manager/testing/sleep_duration_before_sequoia_replica_modifications", 1000)

        self.Env.start_nodes(sync=False)

        time.sleep(3)
        assert get_node_count("online") < self.NUM_NODES

        set("//sys/@config/chunk_manager/testing/sleep_duration_before_sequoia_replica_modifications", 0)
        self.Env.synchronize()

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/throttle_sequoia_replica_modifications", False)

        remove("//tmp/t1")
        remove("//tmp/t2")
        remove("//tmp/t3")
        remove("//tmp/t4")


class TestSequoiaReplicasNonBatchHeartbeats(TestSequoiaReplicas):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_TEST_PARTITIONS = 6

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "sequoia_manager": {
            # Making sure we do not use it for replicas.
            "enable": False
        },
        "chunk_manager": {
            "replica_approve_timeout": 5000,
            # COMPAT(grphil): We keep sequoia store configs in compat format to test config migrations
            "sequoia_chunk_replicas": {
                "replicas_percentage": 100,
                "enable_sequoia_chunk_refresh": True,
                "sequoia_chunk_refresh_period": 100,
                "fetch_replicas_from_sequoia": True,
                "validate_sequoia_replicas_fetch": True,
                "batch_chunk_confirmation": True,
                "batch_incremental_heartbeat": False,
            },
            "data_node_tracker": {
                "enable_location_indexes_in_data_node_heartbeats": True
            }
        }
    }


class TestOnlySequoiaReplicas(TestSequoiaReplicas):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_TEST_PARTITIONS = 8

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "sequoia_manager": {
            # Making sure we do not use it for replicas.
            "enable": False
        },
        "chunk_manager": {
            "replica_approve_timeout": 5000,
            "profiling_period": 100,
            # COMPAT(grphil): We keep sequoia store configs in compat format to test config migrations
            "sequoia_chunk_replicas": {
                "replicas_percentage": 100,
                "enable_sequoia_chunk_refresh": True,
                "sequoia_chunk_refresh_period": 100,
                "fetch_replicas_from_sequoia": True,
                "store_sequoia_replicas_on_master": False,
                "processed_removed_sequoia_replicas_on_master": False,
                "validate_sequoia_replicas_fetch": False,
            }
        }
    }

    @classmethod
    def setup_class(cls):
        super(TestOnlySequoiaReplicas, cls).setup_class()

    @authors("aleksandra-zh")
    def test_empty_sequoia_handler(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)

        table = "//tmp/t"
        create("table", table, attributes={"replication_factor": 1})
        write_table("<append=%true>" + table, {"foo": "bar"}, table_writer={"upload_replication_factor": 1})

        chunk_id = get_singular_chunk_id(table)
        wait(lambda: len(get("#{}/@stored_sequoia_replicas".format(chunk_id))) > 0)
        wait(lambda: len(get("#{}/@stored_master_replicas".format(chunk_id))) == 0)
        remove(table)

    @authors("aleksandra-zh")
    def test_master_sequoia_replicas_handler(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)

        disk_space_limit = get_account_disk_space_limit("tmp", "default")
        set_account_disk_space_limit("tmp", disk_space_limit, self.TABLE_MEDIUM_1)
        set_account_disk_space_limit("tmp", disk_space_limit, self.TABLE_MEDIUM_2)

        table = "//tmp/t"
        create("table", table, attributes={
            "media": {
                self.TABLE_MEDIUM_1: {"replication_factor": 1, "data_parts_only": False},
                self.TABLE_MEDIUM_2: {"replication_factor": 1, "data_parts_only": False},
            },
            "primary_medium": self.TABLE_MEDIUM_1
        })
        write_table(table, {"foo": "bar"})

        chunk_id = get(table + "/@chunk_ids")[0]

        def process_yson_medium(data):
            json_data = yson.yson_to_json(data)
            return json_data['$attributes']['medium']

        def check_sequoia_replicas(chunk_id, medium):
            stored_sequoia_replicas = get("#{}/@stored_sequoia_replicas".format(chunk_id))
            results = [data for data in stored_sequoia_replicas if process_yson_medium(data) == medium]
            return len(results) > 0

        wait(lambda: check_sequoia_replicas(chunk_id, self.TABLE_MEDIUM_1))
        wait(lambda: check_sequoia_replicas(chunk_id, self.TABLE_MEDIUM_2))

        def check_stored_replicas(chunk_id):
            stored_replicas = get("#{}/@stored_replicas".format(chunk_id))
            stored_sequoia_replicas = get("#{}/@stored_sequoia_replicas".format(chunk_id))
            stored_master_replicas = get("#{}/@stored_master_replicas".format(chunk_id))

            if len(stored_replicas) != 2 or len(stored_sequoia_replicas) != 2 or len(stored_master_replicas) != 0:
                return False

            for replica in stored_replicas:
                if (process_yson_medium(replica) == self.TABLE_MEDIUM_1 and replica not in stored_sequoia_replicas) or \
                        (process_yson_medium(replica) == self.TABLE_MEDIUM_2 and replica not in stored_sequoia_replicas):
                    return False
            return True

        wait(lambda: check_stored_replicas(chunk_id))
        remove(table)

    @authors("aleksandra-zh")
    def test_chunk_attributes(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)

        table = "//tmp/t"
        create("table", table, attributes={"replication_factor": 1})
        write_table("<append=%true>" + table, {"foo": "bar"}, table_writer={"upload_replication_factor": 1})

        chunk_id = get_singular_chunk_id(table)
        attribute_list = ls("#{}/@".format(chunk_id))
        for attr in attribute_list:
            get("#{}/@{}".format(chunk_id, attr))
        remove(table)

    @authors("grphil")
    def test_global_sequoia_refresh_late_updates(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_global_sequoia_chunk_refresh", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/global_sequoia_chunk_refresh_period", 100)

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "enabled")
        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["completed"])

        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        def get_replicas_count():
            chunk_replicas = select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")
            if len(chunk_replicas) != 1:
                return 0
            return len(chunk_replicas[0]["stored_replicas"])

        wait(lambda: get_replicas_count() == 3)
        wait(self._is_refresh_queue_empty)

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", False)

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "disabled")
        wait(self._is_refresh_queue_empty)

        def is_replicator_queue_empty():
            masters = ls("//sys/primary_masters")
            for master in masters:
                profiler = profiler_factory().at_primary_master(master)
                if profiler.gauge("chunk_server/blob_refresh_queue_size").get() > 0:
                    return False
            return True

        # The chunk may be located not in primary master incumbent,
        # and the replicator queue is stored in profiler that updates periodically.
        # So we need to wait before accessing replicator queue size.
        time.sleep(1)
        wait(lambda: len(get("//sys/lost_chunks")) == 0)
        wait(lambda: len(get("//sys/underreplicated_chunks")) == 0)
        wait(is_replicator_queue_empty)

        with Restarter(self.Env, NODES_SERVICE):
            wait(lambda: get_replicas_count() == 0)

            assert self._is_refresh_queue_empty()
            assert is_replicator_queue_empty()
            # If chunk was waiting for refresh, it will be refreshed by now and become lost.
            assert len(get("//sys/lost_chunks")) == 0

            set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", True)
            set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)

            wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "enabled")
            wait(lambda: self._get_global_sequoia_chunk_refresh_status()["completed"])
            assert self._get_global_sequoia_chunk_refresh_status()["chunks_processed"] == 1

            wait(lambda: not self._is_refresh_queue_empty())
            assert len(get("//sys/lost_chunks")) == 0

            set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", False)

            wait(self._is_refresh_queue_empty)
            wait(lambda: chunk_id in get("//sys/lost_chunks"))

            set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", True)
            set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", False)

            wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "disabled")

            # The chunk may be located not in primary master incumbent,
            # and the replicator queue is stored in profiler that updates periodically.
            # So we need to wait before accessing replicator queue size.
            time.sleep(1)
            wait(is_replicator_queue_empty)

        wait(lambda: get_replicas_count() == 3)
        assert chunk_id in get("//sys/lost_chunks")

        assert self._is_refresh_queue_empty()
        assert is_replicator_queue_empty()
        # If chunk was waiting for refresh, it will be refreshed by now and become lost.
        assert chunk_id in get("//sys/lost_chunks")

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable_sequoia_chunk_refresh", True)

        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["status"] == "enabled")
        wait(lambda: self._get_global_sequoia_chunk_refresh_status()["completed"])
        assert self._get_global_sequoia_chunk_refresh_status()["chunks_processed"] == 1

        wait(lambda: not self._is_refresh_queue_empty())
        assert chunk_id in get("//sys/lost_chunks")

        set("//sys/@config/chunk_manager/testing/disable_sequoia_chunk_refresh", False)

        wait(self._is_refresh_queue_empty)
        wait(lambda: len(get("//sys/lost_chunks")) == 0)

        remove("//tmp/t")


class TestSequoiaReplicasLocationReplacementInHeartbeats(TestSequoiaReplicas):
    ENABLE_MULTIDAEMON = False  # There are component restarts.

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "sequoia_manager": {
            # Making sure we do not use it for replicas.
            "enable": False
        },
        "chunk_manager": {
            "replica_approve_timeout": 5000,
            # COMPAT(grphil): We keep sequoia store configs in compat format to test config migrations
            "sequoia_chunk_replicas": {
                "replicas_percentage": 100,
                "enable_sequoia_chunk_refresh": True,
                "sequoia_chunk_refresh_period": 100,
                "fetch_replicas_from_sequoia": True,
                "use_location_replacement_for_location_full_heartbeat": True
            }
        }
    }

    @classmethod
    def setup_class(cls):
        super(TestSequoiaReplicasLocationReplacementInHeartbeats, cls).setup_class()


class TestSequoiaReplicasMulticell(TestSequoiaReplicas):
    ENABLE_MULTIDAEMON = False  # There are components restarts.
    NUM_SECONDARY_MASTER_CELLS = 3

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["chunk_host"]},
    }

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        super(TestSequoiaReplicasMulticell, cls).modify_node_config(config, cluster_index)

    @classmethod
    def setup_class(cls):
        super(TestSequoiaReplicasMulticell, cls).setup_class()

    def teardown_method(self, method):
        super(TestSequoiaReplicasMulticell, self).teardown_method(method)

    @authors("grphil")
    def test_sequoia_replicas_percentage(self):
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/enable", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_in_sequoia", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/replicas_percentage", 66)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/blob_chunk_replicas/store_sequoia_replicas_on_master_percentage", 33)

        only_master_chunk_created = False
        only_sequoia_chunk_created = False
        sequoia_and_master_chunk_created = False

        while not only_master_chunk_created or not only_sequoia_chunk_created or not sequoia_and_master_chunk_created:
            tables = [f"//tmp/t{i}" for i in range(10)]
            for table in tables:
                create("table", table)
                write_table(table, [{"a": "b"}])

            for table in tables:
                chunk_id = get_singular_chunk_id(table)
                wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

                sequoia_replicas = get(f"#{chunk_id}/@stored_sequoia_replicas")
                master_replicas = get(f"#{chunk_id}/@stored_master_replicas")
                replicas = get(f"#{chunk_id}/@stored_replicas")
                assert len(sequoia_replicas) == 0 or len(replicas) == len(sequoia_replicas)
                assert len(master_replicas) == 0 or len(replicas) == len(master_replicas)

                if len(sequoia_replicas) > 0:
                    if len(master_replicas) > 0:
                        sequoia_and_master_chunk_created = True
                    else:
                        only_sequoia_chunk_created = True
                else:
                    assert len(master_replicas) > 0
                    only_master_chunk_created = True

                remove(table)


class TestSequoiaReplicasProcessRemovedSequoiaReplicasOnMaster(TestSequoiaReplicas):
    ENABLE_MULTIDAEMON = False  # There are components restarts.

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "sequoia_manager": {
            # Making sure we do not use it for replicas.
            "enable": False
        },
        "chunk_manager": {
            "replica_approve_timeout": 5000,
            # COMPAT(grphil): We keep sequoia store configs in compat format to test config migrations
            "sequoia_chunk_replicas": {
                "enable": True,
                "replicas_percentage": 100,
                "fetch_replicas_from_sequoia": True,
                "processed_removed_sequoia_replicas_on_master": True,
                "enable_sequoia_chunk_refresh": True,
                "sequoia_chunk_refresh_period": 100,
                "store_sequoia_replicas_on_master": False,
                "validate_sequoia_replicas_fetch": False,
                "batch_chunk_confirmation": True,
                "always_include_unapproved_replicas": False,
            }
        }
    }

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        super(TestSequoiaReplicasProcessRemovedSequoiaReplicasOnMaster, cls).modify_node_config(config, cluster_index)

    @classmethod
    def setup_class(cls):
        super(TestSequoiaReplicasProcessRemovedSequoiaReplicasOnMaster, cls).setup_class()

    def teardown_method(self, method):
        super(TestSequoiaReplicasProcessRemovedSequoiaReplicasOnMaster, self).teardown_method(method)


class TestGhostSequoiaReplicas(YTEnvSetup):
    USE_SEQUOIA = True
    ENABLE_MULTIDAEMON = False  # There are component restarts.

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "chunk_manager": {
            "replica_approve_timeout": 5000,
            "sequoia_chunk_replicas": {
                "enable_in_ghost_mode": True,
                "ghost_validation_heartbeats": True,
            },
        }
    }

    @authors("grphil")
    @pytest.mark.parametrize("enable_incremental_heartbeats", [True, False])
    @pytest.mark.parametrize("restart_nodes", [True, False])
    def test_chunk_created_and_removed(self, enable_incremental_heartbeats, restart_nodes):
        if enable_incremental_heartbeats:
            set("//sys/@config/chunk_manager/sequoia_chunk_replicas/ghost_incremental_heartbeats", True)
        if restart_nodes:
            set("//sys/@config/chunk_manager/sequoia_chunk_replicas/ghost_full_heartbeats", True)

        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk = get_singular_chunk_id("//tmp/t")

        def check_has_replicas_in_sequoia(expected):
            rows = select_rows_from_ground(f"* from [{DESCRIPTORS.chunk_replicas.get_default_path()}]")
            for row in rows:
                if row["chunk_id"] != chunk:
                    continue
                return len(row["stored_replicas"]) == expected
            return False

        # All replicas of chunk should be in sequoia even if heartbeats fail, because of repeating validation heartbeats
        wait(lambda: check_has_replicas_in_sequoia(3))

        if restart_nodes:
            with Restarter(self.Env, NODES_SERVICE):
                # Disposal is unsupported in ghost mode, so replicas should remain in sequoia
                wait(lambda: check_has_replicas_in_sequoia(3))
        wait(lambda: check_has_replicas_in_sequoia(3))

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/ghost_empty_validation_heartbeats", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/ghost_validation_heartbeats", False)

        wait(lambda: check_has_replicas_in_sequoia(0))

        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/ghost_validation_heartbeats", True)
        set("//sys/@config/chunk_manager/sequoia_chunk_replicas/ghost_empty_validation_heartbeats", False)

        wait(lambda: check_has_replicas_in_sequoia(3))

        remove("//tmp/t")
        wait(lambda: check_has_replicas_in_sequoia(0))


class TestCypressLinksMulticell(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    USE_SEQUOIA = True
    NUM_SECONDARY_MASTER_CELLS = 1

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["sequoia_node_host"]},
        "11": {"roles": ["cypress_node_host", "chunk_host"]},
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "sequoia_manager": {
            "enable_ground_update_queues": True
        },
        "ground_update_queue_manager": {
            "profiling_period": 100
        }
    }

    def _pause_sequoia_queue(self):
        set("//sys/@config/ground_update_queue_manager/queues/sequoia", {"pause_flush": True})

    def _resume_sequoia_queue(self):
        remove("//sys/@config/ground_update_queue_manager/queues/sequoia")

    def _lookup_link_resolve_rows(self, path, node_id, transaction_id=None):
        path_rows = lookup_rows_in_ground(
            DESCRIPTORS.path_to_node_id.get_default_path(),
            [{"path": mangle_sequoia_path(path), "transaction_id": transaction_id}])
        node_rows = lookup_rows_in_ground(
            DESCRIPTORS.node_id_to_path.get_default_path(),
            [{"node_id": node_id, "transaction_id": transaction_id}])
        return (
            [row["node_id"] for row in path_rows],
            [(row["path"], row["target_path"]) for row in node_rows],
        )

    @authors("danilalexeev")
    def test_symlink_backfill(self):
        # Create links without resolve rows so enabling backfill must populate them.
        set("//sys/@config/sequoia_manager/enable_ground_update_queues", False)
        create("map_node", "//tmp/target")
        link_id = link("//tmp/target", "//tmp/old_link")
        removed_link_id = link("//tmp/target", "//tmp/removed_link")

        tx = start_transaction()
        tx_link_id = link("//tmp/target", "//tmp/tx_link", tx=tx)
        lock("//tmp/old_link&", mode="snapshot", tx=tx)
        lock("//tmp/removed_link&", mode="snapshot", tx=tx)
        remove("//tmp/removed_link&")

        annotation_tx = start_transaction()
        set("//tmp/old_link&/@annotation", "branched", tx=annotation_tx)

        link_versions = [
            ("//tmp/old_link", link_id, None),
            ("//tmp/tx_link", tx_link_id, tx),
        ]
        for path, node_id, transaction_id in link_versions:
            assert self._lookup_link_resolve_rows(path, node_id, transaction_id) == ([], [])

        set("//sys/@config/sequoia_manager/enable_ground_update_queues", True)
        set("//sys/@config/cypress_manager/enable_symlink_backfill", True)
        build_master_snapshots()
        with Restarter(self.Env, MASTERS_SERVICE):
            pass

        for path, node_id, transaction_id in link_versions:
            wait(lambda: self._lookup_link_resolve_rows(path, node_id, transaction_id)
                 == ([node_id], [(path, "//tmp/target")]))

        # Snapshot and annotation branches use the originator's rows.
        assert get("//tmp/old_link&/@reachable", tx=annotation_tx)
        for branch_tx in (tx, annotation_tx):
            assert self._lookup_link_resolve_rows("//tmp/old_link", link_id, branch_tx) == ([], [])

        assert self._lookup_link_resolve_rows("//tmp/tx_link", tx_link_id) == ([], [])
        assert self._lookup_link_resolve_rows("//tmp/removed_link", removed_link_id) == ([], [])

        abort_transaction(annotation_tx)
        remove("//tmp/old_link&")
        wait(lambda: self._lookup_link_resolve_rows("//tmp/old_link", link_id) == ([], []))

        abort_transaction(tx)

        # Replay from the same snapshot after deleting the links.
        with Restarter(self.Env, MASTERS_SERVICE):
            pass

        new_link_id = link("//tmp/target", "//tmp/new_link")
        wait(lambda: self._lookup_link_resolve_rows("//tmp/new_link", new_link_id)
             == ([new_link_id], [("//tmp/new_link", "//tmp/target")]))
        for path, node_id, transaction_id in link_versions:
            assert self._lookup_link_resolve_rows(path, node_id, transaction_id) == ([], [])
        assert self._lookup_link_resolve_rows("//tmp/removed_link", removed_link_id) == ([], [])

    @authors("danilalexeev")
    @pytest.mark.parametrize("backfill", [False, True], ids=["on_creation", "backfill"])
    def test_primary_and_secondary_links_at_the_same_path(self, backfill):
        enable_queues = "//sys/@config/sequoia_manager/enable_ground_update_queues"
        if backfill:
            set(enable_queues, False)
        wait_for_sys_config_sync()

        secondary = get_driver(1)
        root_link = "//tmp/link"
        portal_link = "//tmp/portal/link"
        create("portal_entrance", "//tmp/portal", attributes={"exit_cell_tag": 11})
        primary_id = link("//sys", root_link)
        secondary_id = link("//sys", root_link, driver=secondary)
        try:
            portal_id = link("//sys", portal_link)
            if backfill:
                assert resolve_sequoia_id(portal_id) is None
                set(enable_queues, True)
                set("//sys/@config/cypress_manager/enable_symlink_backfill", True)

            wait(lambda: resolve_sequoia_id(primary_id) == root_link)
            wait(lambda: resolve_sequoia_id(portal_id) == portal_link)
            assert resolve_sequoia_path(portal_link) == portal_id
            assert resolve_sequoia_path(root_link) == primary_id
            assert resolve_sequoia_id(secondary_id) is None
            assert get(f"#{secondary_id}&/@id") == secondary_id
        finally:
            remove(root_link + "&", driver=secondary)

        # Both unlinks run on the secondary. Its portal row disappears once the queue has flushed.
        remove(portal_link + "&")
        wait(lambda: resolve_sequoia_id(portal_id) is None)
        assert resolve_sequoia_path(root_link) == primary_id

    @authors("aleksandra-zh")
    def test_link(self):
        create("map_node", "//tmp/m1")

        link_count = len(select_rows_from_ground(f"* from [{DESCRIPTORS.path_to_node_id.get_default_path()}]"))

        link("//tmp/m1", "//tmp/m2")
        wait(lambda: len(select_rows_from_ground(f"* from [{DESCRIPTORS.path_to_node_id.get_default_path()}]")) > link_count)

        def get_row(path):
            return lookup_rows_in_ground(DESCRIPTORS.path_to_node_id.get_default_path(), [{"path": mangle_sequoia_path(path)}])

        wait(lambda: len(get_row('//tmp/m2')) == 1)

        remove("//tmp/m2")
        wait(lambda: len(get_row('//tmp/m2')) == 0)

    @authors("danilalexeev")
    def test_link_unreachable(self):
        create("table", "//tmp/t1")
        link("//tmp/t1", "//tmp/a/b/c/d/l1", recursive=True)

        def get_row(path):
            return lookup_rows_in_ground(DESCRIPTORS.path_to_node_id.get_default_path(), [{"path": mangle_sequoia_path(path)}])

        try:
            set("//sys/@config/object_manager/enable_gc", False)
            wait(lambda: len(get_row('//tmp/a/b/c/d/l1')) == 1)
            remove("//tmp/a", recursive=True)

            wait(lambda: len(get_row('//tmp/a/b/c/d/l1')) == 0)
        finally:
            set("//sys/@config/object_manager/enable_gc", True)

    @authors("aleksandra-zh")
    def test_restart(self):
        self._pause_sequoia_queue()

        create("map_node", "//tmp/m1")
        # TODO(shakurov): replace ignore_result with suppress_guqm_sync once it's implemented.
        link("//tmp/m1", "//tmp/m2", ignore_result=True)

        build_master_snapshots()

        with Restarter(self.Env, MASTERS_SERVICE):
            pass

        master = get_active_primary_master_leader_address(self)
        master_orchid_path = "//sys/primary_masters/{0}/orchid/ground_update_queue_manager/sequoia".format(master)
        profiler = profiler_factory().at_primary_master(master)

        wait(lambda: get(master_orchid_path + "/record_count") > 0)
        wait(lambda: profiler.with_tags({"queue": "sequoia"}).gauge("sequoia_server/ground_update_queue_manager/record_count").get() > 0, ignore_exceptions=True)

        old_orchid_value = get(master_orchid_path)

        self._resume_sequoia_queue()

        def get_row(path):
            return lookup_rows_in_ground(DESCRIPTORS.path_to_node_id.get_default_path(), [{"path": mangle_sequoia_path(path)}])

        wait(lambda: len(get_row('//tmp/m2')) == 1)

        self._pause_sequoia_queue()

        # TODO(shakurov): replace ignore_result with suppress_guqm_sync once it's implemented.
        remove("//tmp/m2", ignore_result=True)

        build_master_snapshots()

        with Restarter(self.Env, MASTERS_SERVICE):
            pass

        # Leader might've changed, update orchid path and profiler.
        master = get_active_primary_master_leader_address(self)
        master_orchid_path = "//sys/primary_masters/{0}/orchid/ground_update_queue_manager/sequoia".format(master)
        profiler = profiler_factory().at_primary_master(master)

        self._resume_sequoia_queue()

        wait(lambda: len(get_row('//tmp/m2')) == 0)
        assert get(master_orchid_path + "/last_flushed_sequence_number") > old_orchid_value["last_flushed_sequence_number"]

    @authors("aleksandra-zh")
    def test_branched_link(self):
        create("map_node", "//tmp/m1")

        tx = start_transaction()
        link("//tmp/m1", "//tmp/m2", tx=tx)
        abort_transaction(tx)

        def get_row(path):
            return lookup_rows_in_ground(DESCRIPTORS.path_to_node_id.get_default_path(), [{"path": mangle_sequoia_path(path)}])

        assert len(get_row('//tmp/m2')) == 0


class TestSequoiaObjects(YTEnvSetup):
    USE_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True
    NUM_SECONDARY_MASTER_CELLS = 3
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["sequoia_node_host", "transaction_coordinator"]},
        "13": {"roles": ["chunk_host", "transaction_coordinator"]},
    }

    DELTA_CYPRESS_PROXY_DYNAMIC_CONFIG = {
        "object_service": {
            "allow_bypass_master_resolve": True,
        },
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "transaction_manager": {
            "enable_cypress_mirrorred_to_sequoia_prerequisite_transaction_validation_via_leases": True,
        },
    }

    @authors("kvk1920")
    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_read_with_prerequisite_tx(self, finish_tx):
        tx = start_transaction()
        t = create("table", "//tmp/t")

        assert get("//tmp/t/@id", prerequisite_transaction_ids=[tx]) == t

        finish_tx(tx)
        gc_collect()
        assert not exists(f"//sys/transactions/{tx}")

        with raises_yt_error(f"Prerequisite check failed: transaction {tx} is missing in Sequoia"):
            get("//tmp/t/@id", prerequisite_transaction_ids=[tx])

    @authors("cherepashka", "kvk1920")
    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_write_with_prerequisite_tx(self, finish_tx):
        tx = start_transaction()
        create("table", "//tmp/t", prerequisite_transaction_ids=[tx])
        tx2 = start_transaction(prerequisite_transaction_ids=[tx])
        commit_transaction(tx2, prerequisite_transaction_ids=[tx])

        finish_tx(tx)
        gc_collect()
        assert not exists(f"//sys/transactions/{tx}")

        with raises_yt_error(f"Prerequisite check failed: transaction {tx} is missing in Sequoia"):
            create("table", "//tmp/t", prerequisite_transaction_ids=[tx])

        tx3 = start_transaction()
        with raises_yt_error(f"No such transaction {tx}"):
            commit_transaction(tx3, prerequisite_transaction_ids=[tx])

    @authors("cherepashka")
    def test_commited_prerequisite_tx(self):
        tx = start_transaction()
        commit_transaction(tx)

        tx2 = start_transaction()

        with raises_yt_error("No such transaction .*"):
            commit_transaction(tx2, prerequisite_transaction_ids=[tx])

        with raises_yt_error(f"Prerequisite check failed: transaction {tx} is missing in Sequoia"):
            create("table", "//tmp/d", prerequisite_transaction_ids=[tx])

    @authors("cherepashka")
    @pytest.mark.parametrize("finish_tx", [commit_transaction, abort_transaction])
    def test_leases_revokation(self, finish_tx):
        tx = start_transaction()
        create("table", "//tmp/t1", prerequisite_transaction_ids=[tx], attributes={"external_cell_tag": self.CHUNK_HOST_CELL_TAGS[1]})
        create("table", "//tmp/t2", prerequisite_transaction_ids=[tx], attributes={"external_cell_tag": self.CHUNK_HOST_CELL_TAGS[0]})
        finish_tx(tx)
        with raises_yt_error(f"Prerequisite check failed: transaction {tx} is missing in Sequoia"):
            create("table", "//tmp/t3", prerequisite_transaction_ids=[tx], attributes={"external_cell_tag": self.CHUNK_HOST_CELL_TAGS[1]})
        with raises_yt_error(f"Prerequisite check failed: transaction {tx} is missing in Sequoia"):
            create("table", "//tmp/t3", prerequisite_transaction_ids=[tx], attributes={"external_cell_tag": self.CHUNK_HOST_CELL_TAGS[0]})

    @authors("cherepashka")
    def test_start_tx_with_prerequisite(self):
        tx1 = start_transaction(coordinator_master_cell_tag=11)
        tx2 = start_transaction(coordinator_master_cell_tag=12)
        assert get_cell_tag(tx1) == 11 and get_cell_tag(tx2) == 12
        with raises_yt_error("Multiple prerequisite transactions from different cells specified"):
            start_transaction(prerequisite_transaction_ids=[tx1, tx2])

    @authors("cherepashka")
    def test_copy_with_prerequisite_revision(self):
        create("table", "//tmp/t1", attributes={"external_cell_tag": 11})
        set("//tmp/t2", "aba", attributes={"external_cell_tag": 12})
        revision = get("//tmp/t1/@revision")
        copy(
            "//tmp/t1",
            "//tmp/t2",
            force=True,
            prerequisite_revisions=[
                {
                    "path": "//tmp/t1",
                    "revision": revision,
                }
            ])
        write_table("<append=%true>//tmp/t1", {"foo": "bar"})
        new_revision = get("//tmp/t1/@revision")
        assert new_revision > revision

        with raises_yt_error("Prerequisite check failed: node .* revision mismatch"):
            copy(
                "//tmp/t1",
                "//tmp/t2",
                force=True,
                prerequisite_revisions=[
                    {
                        "path": "//tmp/t1",
                        "revision": revision,
                    }
                ])

        copy(
            "//tmp/t1",
            "//tmp/t2",
            force=True,
            prerequisite_revisions=[
                {
                    "path": "//tmp/t1",
                    "revision": new_revision,
                }
            ])
