from yt_env_setup import YTEnvSetup, Restarter, NODES_SERVICE, MASTERS_SERVICE, with_additional_threads, with_portals_dir

from yt_commands import (
    authors, copy, create_user, get_driver, print_debug, set_nodes_banned, wait, create, ls, get, set, remove, exists,
    start_transaction, insert_rows, build_snapshot, gc_collect, concatenate, create_account, create_rack,
    read_table, write_table, write_journal, merge, sync_create_cells, sync_mount_table, sync_unmount_table,
    sync_control_chunk_replicator, get_singular_chunk_id, multicell_sleep, update_nodes_dynamic_config,
    switch_leader, set_node_banned, add_maintenance, remove_maintenance, set_node_decommissioned, execute_command,
    is_active_primary_master_leader, is_active_primary_master_follower, get_active_primary_master_leader_address,
    get_active_primary_master_follower_address, create_tablet_cell_bundle, get_nodes, raises_yt_error,
    create_domestic_medium, make_batch_request, execute_batch, get_batch_error, wait_no_assert
)

from yt_helpers import profiler_factory

from yt_sequoia_helpers import cannot_be_implemented_in_sequoia

from yt.environment.helpers import are_items_equal
import yt.yson as yson

import pytest
from flaky import flaky

from collections import defaultdict

import yt.wrapper as yt

import builtins
import json
import os
import shutil
from concurrent.futures import ThreadPoolExecutor
from time import sleep, time

##################################################################


class TestChunkServer(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_MASTERS = 3
    NUM_NODES = 9
    NUM_TEST_PARTITIONS = 4

    DELTA_NODE_CONFIG = {
        "data_node": {
            "store_locations": [{"disk_health_checker": {"check_period": 1000}}],
        },
    }

    def _get_replicator_queue_size(self):
        refresh_queue_size = 0

        masters = ls("//sys/primary_masters")
        for master in masters:
            profiler = profiler_factory().at_primary_master(master)
            count = profiler.gauge("chunk_server/blob_refresh_queue_size").get()
            if count is None:
                return None
            refresh_queue_size += count

        secondary_master_cell_tags = get("//sys/secondary_masters")
        for tag in secondary_master_cell_tags:
            for master in secondary_master_cell_tags[tag]:
                profiler = profiler_factory().at_secondary_master(tag, master)
                count = profiler.gauge("chunk_server/blob_refresh_queue_size").get()
                if count is None:
                    return None
                refresh_queue_size += count
        return refresh_queue_size

    @classmethod
    def on_masters_started(cls):
        create_domestic_medium("non_default")

    def teardown_method(self, method):
        requests = [
            make_batch_request(
                "remove",
                path=f"//sys/chunk_locations/{str(location)}/@medium_override",
            )
            for location in ls("//sys/chunk_locations", attributes=["medium_override"])
            if "medium_override" in location.attributes
        ]
        for response in execute_batch(requests):
            assert not get_batch_error(response)

        super().teardown_method(method)

    @authors("kvk1920")
    def test_invalid_medium_name(self):
        with raises_yt_error("Invalid object name: starts with #"):
            create_domestic_medium("#invalid-name")

    @authors("babenko", "ignat")
    def test_owning_nodes1(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")
        assert get("#" + chunk_id + "/@owning_nodes") == ["//tmp/t"]

    @authors("babenko", "ignat")
    def test_owning_nodes2(self):
        create("table", "//tmp/t")
        tx = start_transaction()
        write_table("//tmp/t", {"a": "b"}, tx=tx)
        chunk_id = get_singular_chunk_id("//tmp/t", tx=tx)
        assert get("#" + chunk_id + "/@owning_nodes") == \
            [yson.to_yson_type("//tmp/t", attributes={"transaction_id": tx})]

    @authors("babenko", "shakurov")
    def test_replication(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})

        assert get("//tmp/t/@replication_factor") == 3

        chunk_id = get_singular_chunk_id("//tmp/t")

        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

    def _test_decommission(self, path, replica_count, node_to_decommission_count=1):
        assert replica_count >= node_to_decommission_count

        chunk_id = get_singular_chunk_id(path)

        nodes_to_decommission = self._decommission_chunk_replicas(chunk_id, replica_count, node_to_decommission_count)

        wait(
            lambda: len(get(f"#{chunk_id}/@stored_replicas")) == replica_count and
            not self._nodes_have_chunk(nodes_to_decommission, chunk_id)
        )

    def _decommission_chunk_replicas(self, chunk_id, replica_count, node_to_decommission_count):
        nodes_to_decommission = get(f"#{chunk_id}/@stored_replicas")
        assert len(nodes_to_decommission) == replica_count

        nodes_to_decommission = nodes_to_decommission[:node_to_decommission_count]
        assert self._nodes_have_chunk(nodes_to_decommission, chunk_id)

        for node in nodes_to_decommission:
            set_node_decommissioned(node, True)

        return nodes_to_decommission

    def _nodes_have_chunk(self, nodes, id):
        def id_to_hash(id):
            return id.split("-")[3]

        for node in nodes:
            if not (
                id_to_hash(id) in [id_to_hash(id_) for id_ in ls(f"//sys/cluster_nodes/{node}/orchid/data_node/stored_chunks")]
            ):
                return False
        return True

    @authors("babenko")
    def test_decommission_regular1(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 3})
        self._test_decommission("//tmp/t", 3)

    @authors("shakurov")
    def test_decommission_regular2(self):
        create("table", "//tmp/t", attributes={"replication_factor": 4})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 4})

        chunk_id = get_singular_chunk_id("//tmp/t")

        self._decommission_chunk_replicas(chunk_id, 4, 2)
        set("//tmp/t/@replication_factor", 3)
        # Now 2 replicas are decommissioned and 2 aren't.
        # The chunk should be both under- and overreplicated.

        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)
        nodes = get(f"#{chunk_id}/@stored_replicas")
        for node in nodes:
            assert not get(f"//sys/cluster_nodes/{node}/@decommissioned")

    @authors("babenko")
    def test_decommission_erasure1(self):
        create("table", "//tmp/t")
        set("//tmp/t/@erasure_codec", "reed_solomon_3_3")
        write_table("//tmp/t", {"a": "b"})
        self._test_decommission("//tmp/t", 6)

    @authors("shakurov")
    def test_decommission_erasure2(self):
        create("table", "//tmp/t")
        set("//tmp/t/@erasure_codec", "reed_solomon_3_3")
        write_table("//tmp/t", {"a": "b"})
        self._test_decommission("//tmp/t", 6, 3)

    @authors("ignat")
    def test_decommission_erasure3(self):
        create("table", "//tmp/t")
        set("//tmp/t/@erasure_codec", "reed_solomon_3_3")
        write_table("//tmp/t", {"a": "b"})

        sync_control_chunk_replicator(False)

        chunk_id = get_singular_chunk_id("//tmp/t")
        nodes = get(f"#{chunk_id}/@stored_replicas")

        for index in (1, 3, 4):
            set_node_banned(nodes[index], True, wait_for_master=False)
        set_node_decommissioned(nodes[0], True)

        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

        sync_control_chunk_replicator(True)

        wait(lambda: get(f"//sys/cluster_nodes/{nodes[0]}/@decommissioned"))
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 6)

    def _get_chunk_replicator_profiler(self, chunk_id):
        replicator_address = get(f"#{chunk_id}/@chunk_replicator_address")
        if self.is_multicell():
            cell_tag = get(f"#{chunk_id}/@native_cell_tag")
            return profiler_factory().at_secondary_master(cell_tag, replicator_address)
        else:
            return profiler_factory().at_primary_master(replicator_address)

    @authors("aleksandra-zh")
    def test_repair_queue_size_profiling(self):
        create("table", "//tmp/t")
        set("//tmp/t/@erasure_codec", "reed_solomon_3_3")
        write_table("//tmp/t", {"a": "b"})

        sync_control_chunk_replicator(False)

        chunk_id = get_singular_chunk_id("//tmp/t")
        nodes = get(f"#{chunk_id}/@stored_replicas")

        profiler = self._get_chunk_replicator_profiler(chunk_id)

        def get_missing_repair_queue_size():
            return sum(
                projection["value"]
                for projection in profiler.get_all("chunk_server/repair_queue_size", tags={})
            )

        set_node_banned(nodes[0], True, wait_for_master=False)

        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 5)
        wait(lambda: get_missing_repair_queue_size() > 0)

        sync_control_chunk_replicator(True)

        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 6)
        wait(lambda: get_missing_repair_queue_size() == 0)

    @authors("aleksandra-zh")
    def test_replication_queue_size_profiling(self):
        set("//sys/@config/chunk_manager/destroyed_replicas_profiling_period", 100)

        create("table", "//tmp/t", attributes={"replication_factor": 3})
        write_table("//tmp/t", {"a": "b"})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

        sync_control_chunk_replicator(False)

        nodes = get(f"#{chunk_id}/@stored_replicas")
        set_node_banned(nodes[0], True, wait_for_master=False)

        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 2)

        profiler = self._get_chunk_replicator_profiler(chunk_id)

        def get_total_push_replication_queue_size():
            return sum(
                projection["value"]
                for projection in profiler.get_all("chunk_server/push_replication_queue_size", tags={})
            )

        wait(lambda: get_total_push_replication_queue_size() > 0)

        sync_control_chunk_replicator(True)

        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)
        wait(lambda: get_total_push_replication_queue_size() == 0)

    @authors("aleksandra-zh")
    def test_decommission_erasure_via_replication(self):
        set("//sys/@config/chunk_manager/enable_repair_via_replication", True)
        for node in ls("//sys/cluster_nodes"):
            set(f"//sys/cluster_nodes/{node}/@resource_limits_overrides/repair_slots", 0)

        create("table", "//tmp/t")
        set("//tmp/t/@erasure_codec", "reed_solomon_3_3")
        write_table("//tmp/t", {"a": "b"})
        self._test_decommission("//tmp/t", 6)

    @authors("ifsmirnov")
    def test_decommission_lost_erasure_via_replication(self):
        set("//sys/@config/chunk_manager/enable_repair_via_replication", True)
        set("//sys/@config/chunk_manager/enable_repair_via_replication_for_lost_chunks", True)
        set("//sys/@config/chunk_manager/safe_lost_chunk_fraction", 1.0)

        create("table", "//tmp/t", attributes={"erasure_codec": "reed_solomon_3_3"})
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 6)

        sync_control_chunk_replicator(False)
        replicas = get(f"#{chunk_id}/@stored_replicas")
        set_nodes_banned(replicas[:4], True)
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 2)

        live_replicas = get(f"#{chunk_id}/@stored_replicas")
        live_node_addresses = {str(replica) for replica in live_replicas}
        live_part_indexes = {replica.attributes["index"] for replica in live_replicas}
        for node in live_replicas:
            set_node_decommissioned(node, True)

        sync_control_chunk_replicator(True)
        wait(lambda: chunk_id in ls("//sys/lost_chunks"))

        def check_live_parts_relocated():
            replicas = get(f"#{chunk_id}/@stored_replicas")
            assert len(replicas) == len(live_replicas)
            assert {replica.attributes["index"] for replica in replicas} == live_part_indexes
            assert all(str(replica) not in live_node_addresses for replica in replicas), replicas
            for node in live_replicas:
                assert not self._nodes_have_chunk([node], chunk_id)

        wait_no_assert(check_live_parts_relocated)
        assert chunk_id in ls("//sys/lost_chunks")

    @authors("ifsmirnov")
    def test_decommission_lost_erasure_via_cross_medium_replication(self):
        set("//sys/@config/chunk_manager/enable_repair_via_replication", True)
        set("//sys/@config/chunk_manager/enable_repair_via_replication_for_lost_chunks", False)
        set("//sys/@config/chunk_manager/safe_lost_chunk_fraction", 1.0)

        create("table", "//tmp/t", attributes={"erasure_codec": "reed_solomon_3_3"})
        write_table("//tmp/t", {"a": "b"})
        assert builtins.set(get("//tmp/t/@media")) == {"default"}
        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 6)

        sync_control_chunk_replicator(False)
        replicas = get(f"#{chunk_id}/@stored_replicas")
        set_nodes_banned(replicas[:4], True)
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 2)

        live_replicas = get(f"#{chunk_id}/@stored_replicas")
        other_medium_part_index = live_replicas[0].attributes["index"]
        location_uuid = live_replicas[0].attributes["location_uuid"]
        set(f"//sys/chunk_locations/{location_uuid}/@medium_override", "non_default")
        wait(lambda: any(
            replica.attributes["index"] == other_medium_part_index and
            replica.attributes["medium"] == "non_default"
            for replica in get(f"#{chunk_id}/@stored_replicas")
        ))

        source_node = str(live_replicas[0])
        set_node_decommissioned(live_replicas[0], True)

        sync_control_chunk_replicator(True)

        def check_part_replicated_to_default():
            replicas = get(f"#{chunk_id}/@stored_replicas")
            assert any(
                replica.attributes["index"] == other_medium_part_index and
                replica.attributes["medium"] == "default" and
                str(replica) != source_node
                for replica in replicas
            ), replicas

        wait_no_assert(check_part_replicated_to_default)

        def check_source_evacuated():
            replicas = get(f"#{chunk_id}/@stored_replicas")
            assert all(str(replica) != source_node for replica in replicas), replicas
            assert not self._nodes_have_chunk([source_node], chunk_id)

        wait_no_assert(check_source_evacuated)

    @authors("babenko")
    def test_decommission_journal(self):
        create("journal", "//tmp/j")
        write_journal("//tmp/j", [{"payload": "payload" + str(i)} for i in range(0, 10)], enable_chunk_preallocation=False)
        self._test_decommission("//tmp/j", 3)

    @authors("babenko")
    def test_list_chunk_owners(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", [{"a": "b"}])
        ls("//sys/chunks", attributes=["owning_nodes"])

    @authors("babenko")
    def test_disable_replicator_when_few_nodes_are_online(self):
        set("//sys/@config/chunk_manager/safe_online_node_count", 3)

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) == 9

        wait(lambda: get("//sys/@chunk_replicator_enabled"))

        for i in range(7):
            set_node_banned(nodes[i], True, wait_for_master=False)

        wait(lambda: not get("//sys/@chunk_replicator_enabled"))

    @authors("babenko")
    def test_disable_replicator_when_explicitly_requested_so(self):
        wait(lambda: get("//sys/@chunk_replicator_enabled"))

        set("//sys/@config/chunk_manager/enable_chunk_replicator", False, recursive=True)

        wait(lambda: not get("//sys/@chunk_replicator_enabled"))

    @authors("babenko", "ignat")
    def test_hide_chunk_attrs(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunks = ls("//sys/chunks")
        for c in chunks:
            assert len(c.attributes) == 0

        chunks_json = execute_command("list", {"path": "//sys/chunks", "output_format": "json"})
        for c in json.loads(chunks_json):
            assert isinstance(c, str)

    @authors("shakurov")
    def test_chunk_requisition_registry_orchid(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})

        # The upload requisition is replaced by the committed one asynchronously.
        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: all(entry["committed"] for entry in get(f"#{chunk_id}/@requisition")))

        master = get_active_primary_master_leader_address(self)
        master_orchid_path = "//sys/primary_masters/{0}/orchid/chunk_manager/requisition_registry".format(master)

        known_requisition_indexes = frozenset(ls(master_orchid_path))
        set("//tmp/t/@replication_factor", 4)

        new_requisition_indexes = None

        def has_new_requisition_index():
            nonlocal new_requisition_indexes
            new_requisition_indexes = frozenset(ls(master_orchid_path)) - known_requisition_indexes
            return len(new_requisition_indexes) == 1

        wait(has_new_requisition_index)
        new_requisition_index = next(iter(new_requisition_indexes))

        new_requisition = get("{0}/{1}".format(master_orchid_path, new_requisition_index))
        assert new_requisition["ref_counter"] == 2  # one for 'local', one for 'aggregated' requisition
        assert new_requisition["vital"]
        assert len(new_requisition["entries"]) == 1
        assert new_requisition["entries"][0]["replication_policy"]["replication_factor"] == 4

    @authors("shakurov")
    def test_node_chunk_replica_count(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get("#{0}/@stored_replicas".format(chunk_id))) == 3)

        def check_replica_count():
            nodes = get("#{0}/@stored_replicas".format(chunk_id))
            for node in nodes:
                if get("//sys/cluster_nodes/{0}/@chunk_replica_count/default".format(node)) == 0:
                    return False
            return True

        wait(check_replica_count, sleep_backoff=1.0)

    @authors("babenko", "aleksandra-zh")
    def test_max_replication_factor(self):
        MAX_RF = 5
        set("//sys/media/default/@config/max_replication_factor", MAX_RF)

        multicell_sleep()

        create("table", "//tmp/t", attributes={"replication_factor": 8})
        assert get("//tmp/t/@replication_factor") == 8

        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        def ok_replication_status():
            status = get("#{}/@replication_status/default".format(chunk_id))
            return not status["underreplicated"] and not status["overreplicated"]
        wait(ok_replication_status)

        assert len(get("#{0}/@stored_replicas".format(chunk_id))) == MAX_RF

    @authors("gritukan")
    def test_disable_store_location(self):
        update_nodes_dynamic_config({"data_node": {"abort_on_location_disabled": False}})
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get("#{0}/@stored_replicas".format(chunk_id))) == 3)

        node_id = get("#{0}/@stored_replicas".format(chunk_id))[0]
        location_path = get("//sys/cluster_nodes/{}/orchid/data_node/stored_chunks/{}/location".format(node_id, chunk_id))

        with open("{}/disabled".format(location_path), "wb") as f:
            f.write(b"{foo=bar}")

        wait(lambda: node_id not in get("#{0}/@stored_replicas".format(chunk_id)))
        assert not exists("//sys/cluster_nodes/{}/orchid/data_node/stored_chunks/{}".format(node_id, chunk_id))

        # Repair node for future tests.
        os.remove("{}/disabled".format(location_path))
        with Restarter(self.Env, NODES_SERVICE):
            pass

    @authors("kvk1920")
    def test_last_finished_job(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        def check_if_job_finished():
            jobs = get("//sys/chunks/{}/@jobs".format(chunk_id))
            return len(jobs) == 1 and jobs[0]["state"] in {"completed", "aborted", "failed"}

        wait(check_if_job_finished)

    @authors("kvk1920")
    @flaky(max_runs=3)
    def test_missing_requisition_update_yt17756(self):
        create_account("a")
        create_account("b")
        create("table", "//tmp/a", attributes={"account": "a"})
        write_table("//tmp/a", {"a": 1, "b": 2})
        create("table", "//tmp/b", attributes={"account": "b"})
        concatenate(["//tmp/a"], "//tmp/b")
        chunk = get_singular_chunk_id("//tmp/a")
        assert chunk == get_singular_chunk_id("//tmp/b")
        assert get("//tmp/b/@account") == "b"
        wait(lambda: {req["account"] for req in get(f"#{chunk}/@requisition")} == {"a", "b"})
        write_table("//tmp/a", {"a": 2, "b": 3})
        wait(lambda: {req["account"] for req in get(f"#{chunk}/@requisition")} == {"b"})

    @authors("gritukan")
    def test_historically_non_vital_simple(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        assert not get(f"#{chunk_id}/@historically_non_vital")

        set("//tmp/t/@replication_factor", 1)
        wait(lambda: get(f"#{chunk_id}/@historically_non_vital"))
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 1)

        for node in get(f"#{chunk_id}/@stored_replicas"):
            set_node_banned(node, True)

        wait(lambda: chunk_id in get("//sys/lost_chunks"))
        assert get("//sys/@lost_vital_chunk_count") == 0
        assert chunk_id not in get("//sys/lost_vital_chunks")

    @authors("kvk1920")
    def test_historically_non_vitality_recompute(self):
        create("table", "//tmp/t")
        # NB: upload_replication_factor is important here because without it
        # set_nodes_banned() may ban not all replicas.
        write_table("//tmp/t", {"a": "b"}, table_writer={
            "upload_replication_factor": 3,
            "min_upload_replication_factor": 3,
        })
        chunk_id = get_singular_chunk_id("//tmp/t")

        nodes = get(f"#{chunk_id}/@stored_replicas")

        set_nodes_banned(nodes, True)
        wait(lambda: chunk_id in get("//sys/lost_chunks"))
        assert chunk_id in get("//sys/lost_vital_chunks")

        set("//tmp/t/@replication_factor", 1)
        wait(lambda: chunk_id not in get("//sys/lost_vital_chunks"))
        wait(lambda: get(f"#{chunk_id}/@historically_non_vital"))

        set("//tmp/t/@replication_factor", 3)
        wait(lambda: get(f"#{chunk_id}/@requisition")[0]["replication_policy"]["replication_factor"] == 3)
        assert get(f"#{chunk_id}/@historically_non_vital")
        assert chunk_id not in get("//sys/lost_vital_chunks")

        set("//sys/@config/chunk_manager/recompute_historically_non_vital_on_requisition_update", True)

        # Just to cause requisition update.
        set("//tmp/t/@vital", False)
        wait(lambda: not get(f"#{chunk_id}/@vital"))
        set("//tmp/t/@vital", True)
        wait(lambda: get(f"#{chunk_id}/@vital"))

        assert not get(f"#{chunk_id}/@historically_non_vital")
        wait(lambda: chunk_id in get("//sys/lost_vital_chunks"))

    @authors("achulkov2")
    def test_historically_non_vital_with_erasure(self):
        create("table", "//tmp/t", attributes={"erasure_codec": "isa_reed_solomon_3_3"})
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        assert get(f"#{chunk_id}/@vital")
        assert not get(f"#{chunk_id}/@historically_non_vital")

        nodes = list(get("//sys/cluster_nodes"))
        for node in nodes:
            set_node_banned(node, True)

        wait(lambda: get("//sys/@lost_vital_chunk_count") == 1)
        wait(lambda: chunk_id in get("//sys/lost_vital_chunks"))

        set("//tmp/t/@vital", False)
        wait(lambda: get("//sys/@lost_vital_chunk_count") == 0)
        wait(lambda: chunk_id not in get("//sys/lost_vital_chunks"))
        assert chunk_id in get("//sys/lost_chunks")

        for node in nodes:
            set_node_banned(node, False)

        wait(lambda: chunk_id not in get("//sys/lost_chunks"))

    @authors("achulkov2")
    def test_historically_non_vital_explicit_vitality_change(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        assert get(f"#{chunk_id}/@vital")
        assert not get(f"#{chunk_id}/@historically_non_vital")

        set("//tmp/t/@vital", False)

        wait(lambda: not get(f"#{chunk_id}/@vital"))
        assert not get(f"#{chunk_id}/@historically_non_vital")

        set("//tmp/t/@vital", True)
        wait(lambda: get(f"#{chunk_id}/@vital"))
        assert not get(f"#{chunk_id}/@historically_non_vital")

        nodes = list(get("//sys/cluster_nodes"))
        for node in nodes:
            set_node_banned(node, True)

        wait(lambda: get("//sys/@lost_vital_chunk_count") == 1)
        wait(lambda: chunk_id in get("//sys/lost_vital_chunks"))

        for node in nodes:
            set_node_banned(node, False)

        wait(lambda: get("//sys/@lost_vital_chunk_count") == 0)
        wait(lambda: chunk_id not in get("//sys/lost_vital_chunks"))

    @authors("kvk1920")
    def test_cross_medium_historically_non_vital(self):
        non_default_location = ls("//sys/chunk_locations")[0]
        set(f"//sys/chunk_locations/{non_default_location}/@medium_override", "non_default")
        wait(lambda: get(f"//sys/chunk_locations/{non_default_location}/@statistics/medium_name") == "non_default")

        create("table", "//tmp/t", attributes={"replication_factor": 3})
        write_table("//tmp/t", [{"key": "abc", "value": 42}])
        chunk_id = get_singular_chunk_id("//tmp/t")

        def get_replication_factors():
            rf = {}
            for r in get(f"#{chunk_id}/@stored_replicas"):
                medium = r.attributes["medium"]
                rf[medium] = rf.get(medium, 0) + 1
            return rf

        wait(lambda: get_replication_factors() == {"default": 3})

        set("//tmp/t/@media", {
            "default": {
                "replication_factor": 2,
                "data_parts_only": False,
            },
            "non_default": {
                "replication_factor": 1,
                "data_parts_only": False,
            },
        })

        wait(lambda: get_replication_factors() == {
            "default": 2,
            "non_default": 1,
        })

        assert not get(f"#{chunk_id}/@historically_non_vital")
        assert get(f"#{chunk_id}/@vital")

        set_nodes_banned(ls("//sys/data_nodes"), True)
        wait(lambda: chunk_id in ls("//sys/lost_vital_chunks"))

    @authors("danilalexeev")
    def test_unexpected_overreplicated_chunks(self):
        create("table", "//tmp/t", attributes={"replication_factor": 8})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 8})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 8)

        set("//tmp/t/@replication_factor", 3)
        wait(lambda: chunk_id in get("//sys/unexpected_overreplicated_chunks"))

        gc_collect()
        wait(lambda: chunk_id not in get("//sys/unexpected_overreplicated_chunks"))

    @authors("gritukan")
    def test_replication_queue_fairness(self):
        set("//sys/@config/incumbent_manager/scheduler/incumbents/chunk_replicator/use_followers", False)
        sleep(1.0)

        create("table", "//tmp/t1")
        write_table("<append=%true>//tmp/t1", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t1")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

        set("//sys/@config/chunk_manager/max_misscheduled_replication_jobs_per_heartbeat", 1)

        create_rack("r1")
        create_rack("r2")

        for idx, node in enumerate(ls("//sys/cluster_nodes")):
            set(f"//sys/cluster_nodes/{node}/@rack", "r1" if idx % 2 == 0 else "r2")
            set(f"//sys/cluster_nodes/{node}/@resource_limits_overrides/replication_slots", 1)
            wait(lambda: get(f"//sys/cluster_nodes/{node}/@resource_limits/replication_slots") == 1)

        # Now we try to replicate at most one chunk per job heartbeat.

        # Make sure that all replication queues are filled with some chunks that
        # cannot be placed safely.
        create("table", "//tmp/t2", attributes={"erasure_codec": "isa_reed_solomon_6_3"})
        chunk_count = 30
        for _ in range(chunk_count):
            write_table("<append=%true>//tmp/t2", {"a": "b"})

        wait(lambda: len(get("//sys/unsafely_placed_chunks")) == chunk_count)

        # Replication should still work.
        set("//tmp/t1/@replication_factor", 4)
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 4)

    @authors("kvk1920")
    @pytest.mark.parametrize("erasure", [False, True])
    def test_last_seen_replicas(self, erasure):
        expected_replica_count = 6 if erasure else 3

        # This makes current test deterministic.
        nodes = ls("//sys/data_nodes")
        set_nodes_banned(nodes[expected_replica_count:], True)

        create("table", "//tmp/t")
        if erasure:
            set("//tmp/t/@erasure_codec", "reed_solomon_3_3")

        write_table("//tmp/t", [{"key": 42, "value": "hello!"}])
        chunk_id = get_singular_chunk_id("//tmp/t")

        def get_stored_replicas():
            return {str(r) for r in get(f"#{chunk_id}/@stored_replicas")}

        def get_last_seen_replicas():
            return [str(r) for r in get(f"#{chunk_id}/@last_seen_replicas")]

        for _ in range(6):
            wait(lambda: len(get_stored_replicas()) == expected_replica_count)
            set_node_banned(nodes[0], True)
            wait(lambda: len(get_stored_replicas()) == expected_replica_count - 1)
            set_node_banned(nodes[0], False)
            wait(lambda: len(get_stored_replicas()) == expected_replica_count)

        stored_replicas = get_stored_replicas()
        last_seen_replicas = get_last_seen_replicas()
        assert stored_replicas == builtins.set(last_seen_replicas)

        if not erasure:
            # First last seen replica is the newest one.
            assert nodes[0] == last_seen_replicas[0]

    @authors("grphil")
    def test_fetch_only_online_replicas(self):
        set("//sys/@config/chunk_manager/always_fetch_non_online_replicas", False)

        create("table", "//tmp/t")
        write_table("//tmp/t", [{"a": "b"}])
        chunk_id = get_singular_chunk_id("//tmp/t")

        set("//sys/@config/node_tracker/max_locations_being_disposed", 0)

        with Restarter(self.Env, NODES_SERVICE, wait_offline=False):
            wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 0)
            set("//sys/@config/node_tracker/max_locations_being_disposed", 10)

        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

    @authors("grphil")
    def test_refresh_delay(self):
        wait(lambda: self._get_replicator_queue_size() is not None)

        create("table", "//tmp/t")
        write_table("//tmp/t", [{"a": "b"}])
        chunk_id = get_singular_chunk_id("//tmp/t")

        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

        # Wait for approve timeout and profiler update.
        sleep(2 + get("//sys/@config/chunk_manager/replica_approve_timeout") // 1000)
        wait(lambda: self._get_replicator_queue_size() == 0)

        set("//sys/@config/chunk_manager/enable_chunk_replicator", False)
        set("//sys/@config/chunk_manager/chunk_refresh_delay", 15000)

        with Restarter(self.Env, NODES_SERVICE):
            set("//sys/@config/chunk_manager/enable_chunk_replicator", True)

            sleep(2)
            assert chunk_id not in get("//sys/lost_vital_chunks")
            wait(lambda: chunk_id in get("//sys/lost_vital_chunks"))

    @authors("grphil")
    def test_no_refresh_for_recently_confirmed_chunks(self):
        wait(lambda: self._get_replicator_queue_size() is not None)

        set("//sys/@config/chunk_manager/chunk_refresh_delay", 1000)
        set("//sys/@config/chunk_manager/replica_approve_timeout", 20000)

        create("table", "//tmp/t1")
        write_table("//tmp/t1", [{"a": "b"}])

        wait(lambda: self._get_replicator_queue_size() > 0)

        sleep(2)
        wait(lambda: self._get_replicator_queue_size() > 0)

        set("//sys/@config/chunk_manager/replica_approve_timeout", 2000)
        wait(lambda: self._get_replicator_queue_size() == 0)

    @authors("grphil")
    def test_fetch_chunk_multiple_times(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", [{"a": "b"}])
        concatenate(["//tmp/t", "//tmp/t"], "//tmp/t")
        assert get("//tmp/t/@chunk_count") == 2

        # This will fetch replicas for chunk twice.
        get("//tmp/t/@chunk_media_statistics")


##################################################################


class TestMaxWriteSessionLimit(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_MASTERS = 3
    NUM_NODES = 6
    ENABLE_HTTP_PROXY = True
    NUM_HTTP_PROXIES = 1

    DELTA_NODE_CONFIG = {
        "data_node": {
            "max_write_sessions": 1000,
            "incremental_heartbeat_period": 100,
        },
    }

    @authors("koloshmet")
    def test_zero_limits(self):
        set("//sys/@config/chunk_manager/enable_node_write_session_limit_on_write_target_allocation", True)
        set("//sys/@config/chunk_manager/enable_node_write_session_limit_for_user_on_write_target_allocation", True)

        def trivial(c):
            c[0] += 1
            with raises_yt_error("Not enough data nodes available to write chunk"):
                create("table", f"//tmp/t{c[0]}")
                write_table(f"//tmp/t{c[0]}", {"a": "b"})
            return True

        set("//sys/@config/chunk_manager/node_write_session_limit_fraction_on_write_target_allocation", .0)

        counter = [0]
        trivial(counter)

        set("//sys/@config/chunk_manager/node_write_session_limit_fraction_on_write_target_allocation", 1.0)

        update_nodes_dynamic_config({
            "data_node": {
                "store_location_config_per_medium": {
                    "default": {
                        "session_count_limit": 0,
                    }
                }
            }
        })

        wait(lambda: trivial(counter), ignore_exceptions=True)

    @authors("koloshmet")
    @pytest.mark.timeout(120)
    def test_dynamic_limits(self):
        set("//sys/@config/chunk_manager/enable_node_write_session_limit_on_write_target_allocation", True)
        set("//sys/@config/chunk_manager/enable_node_write_session_limit_for_user_on_write_target_allocation", True)

        def gen():
            start = time()
            while start + 10 > time():
                yield yson.dumps({"a": "b"}) + ';'.encode()
                sleep(0.1)
            return None

        def write_tables(table_prefix, expect_exceptions):
            # The per-location write-session limit is observed only when many
            # write-target allocations reach the master simultaneously, before
            # the in-flight sessions are reconciled. Spreading the writers out
            # (or using too few) lets them all slip in under the limit, which is
            # exactly what made write_tables_until_failure retry for a long time
            # and time out. When we expect the limit to be hit, fire a larger
            # simultaneous burst so it is tripped within the first attempt or two.
            table_count = 30 if expect_exceptions else 10
            tables = []
            for i in range(table_count):
                table_name = table_prefix.format(i)
                create("table", table_name)
                tables.append(table_name)

            def write(table_name):
                yw = yt.YtClient(proxy=self.Env.get_proxy_address(), config={"write_retries": {"enable": False}})
                yw.write_table(table_name, gen(), raw=True, format=yt.YsonFormat())

            with ThreadPoolExecutor(max_workers=table_count) as executor:
                futures = [executor.submit(write, table_name) for table_name in tables]
            exceptions = [future.exception() for future in futures if future.exception() is not None]

            not_enough_data_nodes_available = False
            for e in exceptions:
                if "Not enough data nodes available to write chunk" in str(e):
                    not_enough_data_nodes_available = True

            if expect_exceptions:
                assert exceptions
                assert not_enough_data_nodes_available
            else:
                assert not exceptions
                for table_name in tables:
                    chunk_id = get_singular_chunk_id(table_name)
                    wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

        # Mirror the retry pattern used in test_zero_limits: even with the
        # config in place, the session-count tracking can racily admit all
        # writers before any node-side feedback arrives, so retry the
        # contended write with a fresh table prefix until the limit is
        # actually observed.
        def write_tables_until_failure(table_prefix):
            attempt = [0]

            def try_once():
                attempt[0] += 1
                write_tables(f"{table_prefix}_a{attempt[0]}_{{}}", True)
                return True
            wait(try_once, ignore_exceptions=True)

        def set_session_count_limit(limit):
            update_nodes_dynamic_config({
                "data_node": {
                    "store_location_config_per_medium": {
                        "default": {
                            "session_count_limit": limit,
                        }
                    }
                }
            })
            wait(lambda: all(
                get(f"//sys/cluster_nodes/{node}/@statistics/media/default/max_write_sessions_per_location",
                    default=None) == limit
                for node in ls("//sys/cluster_nodes")))

        set_session_count_limit(10)

        write_tables("//tmp/t1{}", False)

        set("//sys/@config/chunk_manager/node_write_session_limit_fraction_on_write_target_allocation", 0.1)
        multicell_sleep()

        write_tables_until_failure("//tmp/t2")

        set_session_count_limit(100)

        write_tables("//tmp/t3{}", False)

        set("//sys/@config/chunk_manager/node_write_session_limit_fraction_on_write_target_allocation", 0.001)
        multicell_sleep()

        write_tables_until_failure("//tmp/t4")


##################################################################

def _find_median(series):
    sorted_series = sorted(series)
    series_size = len(sorted_series)

    if series_size == 1:
        return series[0]

    return sorted_series[series_size // 2]


def _find_median_absolute_deviation(series):
    median = _find_median(series)
    absolute_deviations = []

    for point in series:
        absolute_deviations.append(abs(point - median))

    absolute_deviations.sort()
    return _find_median(absolute_deviations)


class TestTwoRandomChoicesWriteTargetAllocation(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 10

    @authors("h0pless")
    @pytest.mark.timeout(180)
    def test_power_of_two_choices_write_target_allocation(self):
        set("//sys/@config/chunk_manager/enable_two_random_choices_write_target_allocation", True)
        set("//sys/@config/chunk_manager/nodes_to_check_before_giving_up_on_write_target_allocation", 8)

        for i in range(10):
            create("table", f"//tmp/table{i}")

        for i in range(200):
            write_table(f"<append=%true>//tmp/table{i % 10}", [{"hi": i}])

        sleep(1.0)
        node_to_replica_count = defaultdict(int)
        for i in range(10):
            chunk_ids = get(f"//tmp/table{i}/@chunk_ids")

            for chunk_id in chunk_ids:
                stored_replicas = get(f"#{chunk_id}/@stored_replicas")

                for node in stored_replicas:
                    node_to_replica_count[f"{node}"] += 1

        mad = _find_median_absolute_deviation(node_to_replica_count.values())
        assert mad <= 10


##################################################################


class TestTwoRandomChoicesWriteTargetAllocationMulticell(TestTwoRandomChoicesWriteTargetAllocation):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


##################################################################


class TestNodePendingRestartBase(YTEnvSetup):
    NUM_MASTERS = 3
    NUM_NODES = 9
    NUM_SECONDARY_MASTER_CELLS = 2

    DELTA_NODE_CONFIG = {
        "data_node": {
            "lease_transaction_timeout": 2000,
            "lease_transaction_ping_period": 1000,
        },
    }

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "chunk_manager": {
            "disposed_pending_restart_node_chunk_refresh_delay": 0,
        },
    }

    @classmethod
    def setup_class(cls):
        super(TestNodePendingRestartBase, cls).setup_class()

        for i, node in enumerate(get_nodes()):
            rack = f"r{i}"
            create_rack(rack)
            set("//sys/cluster_nodes/" + node + "/@rack", rack)

        set("//sys/media/default/@config/max_replicas_per_rack", 1)

    def setup_method(self, method):
        super(TestNodePendingRestartBase, self).setup_method(method)
        set("//sys/media/default/@config/max_replicas_per_rack", 1)


class TestNodePendingRestart(TestNodePendingRestartBase):
    ENABLE_MULTIDAEMON = False  # Kill specific components.

    @authors("danilalexeev")
    def test_pending_restart_request(self):
        create("table", "//tmp/t", attributes={"replication_factor": 3})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 3})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

        node = str(get(f"#{chunk_id}/@stored_replicas")[0])
        maintenance_id = add_maintenance("cluster_node", node, "pending_restart", "")[node]

        assert get(f"//sys/cluster_nodes/{node}/@pending_restart")
        wait(lambda: chunk_id in get("//sys/replica_temporarily_unavailable_chunks"))

        assert remove_maintenance("cluster_node", node, id=maintenance_id) == {
            node: {"pending_restart": 1}
        }

        assert not get(f"//sys/cluster_nodes/{node}/@pending_restart")
        wait(lambda: chunk_id not in get("//sys/replica_temporarily_unavailable_chunks"))

    @authors("danilalexeev")
    def test_temporarily_unavailable_regular_replicas(self):
        set("//sys/media/default/@config/max_replicas_per_rack", 2)

        create("table", "//tmp/t", attributes={"replication_factor": 3})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 3})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

        node = get(f"#{chunk_id}/@stored_replicas")[0]
        add_maintenance("cluster_node", node, "pending_restart", "")

        # 1 temporarily unavailable and 3 active (1 + 2 because of rack awareness)
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 4)
        assert node in get(f"#{chunk_id}/@stored_replicas")

    @authors("danilalexeev")
    def test_temporarily_unavailable_regular_replicas2(self):
        create("table", "//tmp/t", attributes={"replication_factor": 4})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 4})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 4)
        if self.USE_SEQUOIA:
            wait(lambda: len(get(f"#{chunk_id}/@unapproved_sequoia_replicas")) == 0)

        nodes = get(f"#{chunk_id}/@stored_replicas")
        for node in nodes[:2]:
            add_maintenance("cluster_node", node, "pending_restart", "")

        wait(lambda: get(f"#{chunk_id}/@replication_status/default/temporarily_unavailable"))

        status = get(f"#{chunk_id}/@replication_status/default")
        assert not status["underreplicated"]
        assert len(get(f"#{chunk_id}/@stored_replicas")) == 4

    @authors("danilalexeev")
    def test_temporarily_unavailable_erasure_replicas(self):
        create("table", "//tmp/t", attributes={"erasure_codec": "reed_solomon_3_3"})
        write_table("//tmp/t", {"a": "b"})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 6)

        nodes = get(f"#{chunk_id}/@stored_replicas")
        for node in nodes[:2]:
            add_maintenance("cluster_node", node, "pending_restart", "")

        sleep(0.5)
        assert len(get(f"#{chunk_id}/@stored_replicas")) == 6

        status = get("#" + chunk_id + "/@replication_status/default")
        assert status["temporarily_unavailable"]
        assert not status["data_missing"]
        assert not status["parity_missing"]

        add_maintenance("cluster_node", nodes[3], "pending_restart", "")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 9)

    @authors("danilalexeev")
    def test_decommissioned_and_temporarily_unavailable_replicas(self):
        create("table", "//tmp/t", attributes={"replication_factor": 3})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 3})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

        nodes = get(f"#{chunk_id}/@stored_replicas")

        add_maintenance("cluster_node", nodes[0], "decommission", "")
        add_maintenance("cluster_node", nodes[1], "pending_restart", "")

        wait(lambda: nodes[0] not in get(f"#{chunk_id}/@stored_replicas"))
        assert nodes[1] in get(f"#{chunk_id}/@stored_replicas")

    @authors("danilalexeev")
    def test_pending_restart_lease_expired(self):
        set("//sys/@config/node_tracker/pending_restart_lease_timeout", 3000)

        create("table", "//tmp/t", attributes={"replication_factor": 3})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 3})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 3)

        node = get(f"#{chunk_id}/@stored_replicas")[0]
        node_index = get("//sys/cluster_nodes/{}/@annotations/yt_env_index".format(node))

        add_maintenance("cluster_node", node, "pending_restart", "")

        self.Env.kill_service("node", indexes=[node_index])

        sleep(1.5)
        assert get("//sys/cluster_nodes/{}/@state".format(node)) == "online"

        wait(lambda: get("//sys/cluster_nodes/{}/@state".format(node)) == "offline")
        wait(lambda: not get(f"//sys/cluster_nodes/{node}/@pending_restart"))

        self.Env.start_nodes()

    @authors("danilalexeev")
    @pytest.mark.parametrize("wait_for_removal", [True, False])
    def test_auto_remove_pending_restart1(self, wait_for_removal):
        set("//sys/@config/node_tracker/pending_restart_lease_timeout", 2000)

        node = ls("//sys/cluster_nodes")[0]
        for _ in range(4):
            add_maintenance("cluster_node", node, "pending_restart", "")[node]

        assert get(f"//sys/cluster_nodes/{node}/@pending_restart")

        if wait_for_removal:
            wait(lambda: not get(f"//sys/cluster_nodes/{node}/@pending_restart"), sleep_backoff=1.0)
            assert remove_maintenance("cluster_node", node, type_="pending_restart") == {node: {}}
        else:
            assert remove_maintenance("cluster_node", node, type_="pending_restart") == {node: {"pending_restart": 4}}

    @authors("danilalexeev")
    def test_auto_remove_pending_restart2(self):
        set("//sys/@config/node_tracker/pending_restart_lease_timeout", 2000)

        nodes = ls("//sys/cluster_nodes")

        maintenance_ids = {}
        for node in nodes:
            maintenance_ids.update(add_maintenance("cluster_node", node, "pending_restart", ""))

        for _ in range(4):
            for node in nodes:
                remove_maintenance("cluster_node", node, id=maintenance_ids[node])
                maintenance_ids.update(add_maintenance("cluster_node", node, "pending_restart", ""))

        for node in nodes:
            assert get(f"//sys/cluster_nodes/{node}/@pending_restart")

        for node in nodes:
            wait(lambda: not get(f"//sys/cluster_nodes/{node}/@pending_restart"), sleep_backoff=1.0)


##################################################################


class TestNoDisposalForRestartingNodes(TestNodePendingRestart):
    ENABLE_MULTIDAEMON = False  # Kill specific components.

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "node_tracker": {
            "no_restarting_nodes_disposal": True,
            "profiling_period": 100,
        },
        "chunk_manager": {
            "disposed_pending_restart_node_chunk_refresh_delay": 0,
            "always_fetch_non_online_replicas": False,
            "refresh_node_on_online": True,
            "refresh_node_on_registered": False,
        },
        "cell_master": {
            "logging": {
                "message_level_overrides": {
                    "Computed regular chunk statistics": "debug",
                    "Computed chunk statistics on refresh": "debug",
                },
            },
        },
    }

    DELTA_NODE_CONFIG = {
        "data_node": {
            "lease_transaction_timeout": 5000,
            "lease_transaction_ping_period": 1000,
        },
    }

    def _get_profiler_gauge(self, name):
        leader_address = get_active_primary_master_leader_address(self)
        profiler = profiler_factory().at_primary_master(leader_address)
        return profiler.gauge(name).get()

    def _wait_for_profiler_ready(self):
        wait(lambda: self._get_profiler_gauge("node_tracker/chunk_locations_being_disposed") is not None)
        wait(lambda: self._get_locations_being_disposed_count() == 0)

    def _get_locations_being_disposed_count(self):
        return self._get_profiler_gauge("node_tracker/chunk_locations_being_disposed") + self._get_profiler_gauge("node_tracker/chunk_locations_awaiting_disposal")

    def _wait_chunk_is_replicated(self, chunk_id, replicas_count):
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == replicas_count)
        if self.is_sequoia_used():
            wait(lambda: len(get(f"#{chunk_id}/@unapproved_sequoia_replicas")) == 0)
        else:
            wait(lambda: get(f"#{chunk_id}/@approved_replica_count") == replicas_count)

    @authors("grphil")
    def test_restarted_state(self):
        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "full_heartbeat_session_sleep_duration": 2000,
                },
            },
            "node_tracker": {
                "pending_restart_lease_timeout": 100000
            },
        })
        self._wait_for_profiler_ready()

        create("table", "//tmp/t", attributes={"replication_factor": 3})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 3})

        chunk_id = get_singular_chunk_id("//tmp/t")
        self._wait_chunk_is_replicated(chunk_id, 3)

        node = get(f"#{chunk_id}/@stored_replicas")[0]
        node_index = get("//sys/cluster_nodes/{}/@annotations/yt_env_index".format(node))

        add_maintenance("cluster_node", node, "pending_restart", "")
        set("//sys/@config/node_tracker/max_locations_being_disposed", 0)
        set("//sys/@config/chunk_manager/enable_chunk_refresh", False)

        self.Env.kill_service("node", indexes=[node_index])

        sleep(1)

        assert self._get_locations_being_disposed_count() == 0

        assert get("//sys/cluster_nodes/{}/@state".format(node)) == "online"

        # Observe the intermediate state before waiting for node readiness.
        self.Env.start_nodes(sync=False)

        wait(lambda: get("//sys/cluster_nodes/{}/@state".format(node)) == "restarted")
        assert node not in get(f"#{chunk_id}/@stored_replicas")
        assert len(get(f"#{chunk_id}/@stored_replicas")) == 2

        wait(lambda: get("//sys/cluster_nodes/{}/@state".format(node)) == "online")
        assert node in get(f"#{chunk_id}/@stored_replicas")
        assert len(get(f"#{chunk_id}/@stored_replicas")) == 3

        set("//sys/@config/chunk_manager/enable_chunk_refresh", True)

        # Wait until refresh is finished.
        sleep(4 + get("//sys/@config/chunk_manager/replica_approve_timeout") // 1000)

        assert len(get(f"#{chunk_id}/@stored_replicas")) == 3
        assert node in get(f"#{chunk_id}/@stored_replicas")

        assert self._get_locations_being_disposed_count() == 0

    @authors("grphil")
    def test_table_removed_during_restart(self):
        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "full_heartbeat_session_sleep_duration": 2000,
                },
            },
            "node_tracker": {
                "pending_restart_lease_timeout": 100000,
            },
        })

        create("table", "//tmp/t", attributes={"replication_factor": 3})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 3})

        chunk_id = get_singular_chunk_id("//tmp/t")
        self._wait_chunk_is_replicated(chunk_id, 3)

        node = get(f"#{chunk_id}/@stored_replicas")[0]
        node_index = get("//sys/cluster_nodes/{}/@annotations/yt_env_index".format(node))

        add_maintenance("cluster_node", node, "pending_restart", "")
        set("//sys/@config/node_tracker/max_locations_being_disposed", 0)

        self.Env.kill_service("node", indexes=[node_index])

        # Observe the intermediate state before waiting for node readiness.
        self.Env.start_nodes(sync=False)
        wait(lambda: get("//sys/cluster_nodes/{}/@state".format(node)) == "restarted")
        remove("//tmp/t")
        assert get("//sys/cluster_nodes/{}/@state".format(node)) == "restarted"
        wait(lambda: get("//sys/cluster_nodes/{}/@state".format(node)) == "online")

        location_uuid = ls(f"//sys/cluster_nodes/{node}/@chunk_locations")[0]
        wait(lambda: get(f"//sys/cluster_nodes/{node}/@chunk_locations/{location_uuid}/chunk_count") == 0)

    @authors("grphil")
    def test_lost_location_during_restart(self):
        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "full_heartbeat_session_sleep_duration": 2000,
                },
            },
            "node_tracker": {
                "pending_restart_lease_timeout": 100000,
            },
        })
        self._wait_for_profiler_ready()

        create("table", "//tmp/t", attributes={"replication_factor": 3})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 3})

        chunk_id = get_singular_chunk_id("//tmp/t")
        self._wait_chunk_is_replicated(chunk_id, 3)

        node = get(f"#{chunk_id}/@stored_replicas")[0]
        node_index = get("//sys/cluster_nodes/{}/@annotations/yt_env_index".format(node))

        set("//sys/@config/node_tracker/max_locations_being_disposed", 0)
        set("//sys/@config/chunk_manager/enable_chunk_replicator", False)

        assert self._get_locations_being_disposed_count() == 0

        add_maintenance("cluster_node", node, "pending_restart", "")
        self.Env.kill_service("node", indexes=[node_index])

        shutil.rmtree(self.Env.configs["node"][node_index]["data_node"]["store_locations"][0]["path"])

        assert self._get_locations_being_disposed_count() == 0

        self.Env.start_nodes(sync=False)
        wait(lambda: self._get_locations_being_disposed_count() == 1)
        wait(lambda: get("//sys/cluster_nodes/{}/@state".format(node)) == "being_disposed")

        set("//sys/@config/node_tracker/max_locations_being_disposed", 10)

        wait(lambda: self._get_locations_being_disposed_count() == 0)
        wait(lambda: get("//sys/cluster_nodes/{}/@state".format(node)) == "online")

    @authors("grphil")
    def test_chunks_are_changed(self):
        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "full_heartbeat_session_sleep_duration": 2000,
                },
            },
            "node_tracker": {
                "pending_restart_lease_timeout": 100000,
            },
        })
        self._wait_for_profiler_ready()

        create("table", "//tmp/t1", attributes={"replication_factor": 1})
        write_table("//tmp/t1", {"a": "b"}, table_writer={"upload_replication_factor": 1})

        chunk1 = get_singular_chunk_id("//tmp/t1")
        self._wait_chunk_is_replicated(chunk1, 1)

        chunk1_node = get(f"#{chunk1}/@stored_replicas")[0]
        chunk1_node_index = get("//sys/cluster_nodes/{}/@annotations/yt_env_index".format(chunk1_node))

        self.Env.kill_service("node", indexes=[chunk1_node_index])

        wait(lambda: self._get_locations_being_disposed_count() == 0)
        wait(lambda: get("//sys/cluster_nodes/{}/@state".format(chunk1_node)) == "offline")

        create("table", "//tmp/t2", attributes={"replication_factor": 1})
        write_table("//tmp/t2", {"a": "b"}, table_writer={"upload_replication_factor": 1})

        chunk2 = get_singular_chunk_id("//tmp/t2")
        self._wait_chunk_is_replicated(chunk2, 1)

        node = get(f"#{chunk2}/@stored_replicas")[0]
        node_index = get("//sys/cluster_nodes/{}/@annotations/yt_env_index".format(node))

        set("//sys/@config/node_tracker/max_locations_being_disposed", 0)

        add_maintenance("cluster_node", node, "pending_restart", "")
        self.Env.kill_service("node", indexes=[node_index])

        with open(os.path.join(self.Env.configs["node"][node_index]["data_node"]["store_locations"][0]["path"], "uuid")) as fin:
            uuid = fin.read()

        shutil.rmtree(self.Env.configs["node"][node_index]["data_node"]["store_locations"][0]["path"])
        shutil.copytree(
            self.Env.configs["node"][chunk1_node_index]["data_node"]["store_locations"][0]["path"],
            self.Env.configs["node"][node_index]["data_node"]["store_locations"][0]["path"])

        with open(os.path.join(self.Env.configs["node"][node_index]["data_node"]["store_locations"][0]["path"], "uuid"), "w") as fout:
            fout.write(uuid)

        shutil.rmtree(self.Env.configs["node"][chunk1_node_index]["data_node"]["store_locations"][0]["path"])

        self.Env.start_nodes(sync=False)

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "restarted")
        assert self._get_locations_being_disposed_count() == 0

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")
        wait(lambda: get(f"//sys/cluster_nodes/{chunk1_node}/@state") == "online")
        assert self._get_locations_being_disposed_count() == 0

        wait(lambda: node in get(f"#{chunk1}/@stored_replicas"))
        wait(lambda: node not in get(f"#{chunk2}/@stored_replicas"))

    @authors("grphil")
    def test_chunk_moved(self):
        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "full_heartbeat_session_sleep_duration": 1000,
                },
            },
            "node_tracker": {
                "pending_restart_lease_timeout": 100000
            },
        })

        create("table", "//tmp/t1", attributes={"replication_factor": 1})
        write_table("//tmp/t1", {"a": "b"}, table_writer={"upload_replication_factor": 1})

        chunk = get_singular_chunk_id("//tmp/t1")
        self._wait_chunk_is_replicated(chunk, 1)

        node1 = str(get(f"#{chunk}/@stored_replicas")[0])
        node1_index = get("//sys/cluster_nodes/{}/@annotations/yt_env_index".format(node1))

        nodes = list(map(str, ls("//sys/cluster_nodes")))
        if node1 == nodes[0]:
            node2 = nodes[1]
        else:
            node2 = nodes[0]

        node2_index = get("//sys/cluster_nodes/{}/@annotations/yt_env_index".format(node2))

        set("//sys/@config/node_tracker/max_locations_being_disposed", 0)
        add_maintenance("cluster_node", node1, "pending_restart", "")
        add_maintenance("cluster_node", node2, "pending_restart", "")

        self.Env.kill_service("node", indexes=[node1_index, node2_index])

        with open(os.path.join(self.Env.configs["node"][node1_index]["data_node"]["store_locations"][0]["path"], "uuid")) as fin:
            uuid1 = fin.read()

        with open(os.path.join(self.Env.configs["node"][node2_index]["data_node"]["store_locations"][0]["path"], "uuid")) as fin:
            uuid2 = fin.read()

        shutil.move(
            self.Env.configs["node"][node1_index]["data_node"]["store_locations"][0]["path"],
            self.Env.configs["node"][node1_index]["data_node"]["store_locations"][0]["path"] + "tmp")

        shutil.move(
            self.Env.configs["node"][node2_index]["data_node"]["store_locations"][0]["path"],
            self.Env.configs["node"][node1_index]["data_node"]["store_locations"][0]["path"])

        shutil.move(
            self.Env.configs["node"][node1_index]["data_node"]["store_locations"][0]["path"] + "tmp",
            self.Env.configs["node"][node2_index]["data_node"]["store_locations"][0]["path"])

        with open(os.path.join(self.Env.configs["node"][node1_index]["data_node"]["store_locations"][0]["path"], "uuid"), "w") as fout:
            fout.write(uuid1)

        with open(os.path.join(self.Env.configs["node"][node2_index]["data_node"]["store_locations"][0]["path"], "uuid"), "w") as fout:
            fout.write(uuid2)

        self.Env.start_nodes(indexes=[node1_index], sync=False)
        wait(lambda: get(f"//sys/cluster_nodes/{node1}/@state") == "restarted")

        self.Env.start_nodes(indexes=[node2_index], sync=False)
        wait(lambda: get(f"//sys/cluster_nodes/{node2}/@state") == "restarted")
        assert self._get_locations_being_disposed_count() == 0

        wait(lambda: get(f"//sys/cluster_nodes/{node1}/@state") == "online")
        wait(lambda: get(f"//sys/cluster_nodes/{node2}/@state") == "online")
        assert self._get_locations_being_disposed_count() == 0

        replicas = list(map(str, get(f"#{chunk}/@stored_replicas")))
        wait(lambda: node2 in replicas)
        wait(lambda: node1 not in replicas)

    @authors("grphil")
    def test_replica_state_changes(self):
        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "full_heartbeat_session_sleep_duration": 1000,
                },
            },
            "node_tracker": {
                "pending_restart_lease_timeout": 100000
            },
        })

        set("//sys/@config/chunk_manager/enable_chunk_sealer", False)
        create("journal", "//tmp/j")
        write_journal(
            "//tmp/j",
            [{"payload": "xxx"}],
            journal_writer={
                "dont_close": False,
                "dont_seal": True,
            }
        )
        chunk_id = get("//tmp/j/@chunk_ids")[0]
        self._wait_chunk_is_replicated(chunk_id, 3)

        def check_replicas(expected_state):
            replicas = get(f"#{chunk_id}/@stored_replicas")
            if len(replicas) != 3:
                return False
            for replica in replicas:
                if replica.attributes["state"] != expected_state:
                    return False
            return True

        wait(lambda: check_replicas("unsealed"))

        sleep(5)

        assert check_replicas("unsealed")

        node = str(get(f"#{chunk_id}/@stored_replicas")[0])
        node_index = get("//sys/cluster_nodes/{}/@annotations/yt_env_index".format(node))

        shutil.copytree(
            self.Env.configs["node"][node_index]["data_node"]["store_locations"][0]["path"],
            self.Env.configs["node"][node_index]["data_node"]["store_locations"][0]["path"] + "tmp")

        set("//sys/@config/chunk_manager/enable_chunk_sealer", True)
        wait(lambda: check_replicas("sealed"))

        def get_replica_state():
            replicas = get(f"#{chunk_id}/@stored_replicas")
            for replica in replicas:
                if str(replica) == node:
                    return replica.attributes["state"]
            return None

        assert get_replica_state() == "sealed"

        set("//sys/@config/chunk_manager/enable_chunk_sealer", False)
        set("//sys/@config/chunk_manager/enable_chunk_refresh", False)

        set("//sys/@config/node_tracker/max_locations_being_disposed", 0)
        add_maintenance("cluster_node", node, "pending_restart", "")
        self.Env.kill_service("node", indexes=[node_index])

        shutil.rmtree(self.Env.configs["node"][node_index]["data_node"]["store_locations"][0]["path"])
        shutil.move(
            self.Env.configs["node"][node_index]["data_node"]["store_locations"][0]["path"] + "tmp",
            self.Env.configs["node"][node_index]["data_node"]["store_locations"][0]["path"])

        self.Env.start_nodes(sync=False)

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "restarted")
        assert self._get_locations_being_disposed_count() == 0

        wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")
        assert self._get_locations_being_disposed_count() == 0

        assert get_replica_state() == "unsealed"


class TestNoDisposalForRestartingNodesSequoia(TestNoDisposalForRestartingNodes):
    USE_SEQUOIA = True

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "node_tracker": {
            "no_restarting_nodes_disposal": True,
            "profiling_period": 100,
        },
        "chunk_manager": {
            "disposed_pending_restart_node_chunk_refresh_delay": 0,
            "always_fetch_non_online_replicas": False,
            "refresh_node_on_online": True,
            "refresh_node_on_registered": False,
            "replica_approve_timeout": 5000,
            "sequoia_chunk_replicas": {
                "enable": True,
                "blob_chunk_replicas": {
                    "store_in_sequoia": True,
                    "replicas_percentage": 100,
                    "fetch_replicas_from_sequoia": True,
                    "store_sequoia_replicas_on_master": True,
                    "process_removed_sequoia_replicas_on_master": True,
                    "validate_sequoia_replicas_fetch": True,
                    "allow_extra_master_replicas_during_validation": False,
                },
                "journal_chunk_replicas": {
                    "store_in_sequoia": True,
                    "replicas_percentage": 100,
                    "fetch_replicas_from_sequoia": True,
                    "store_sequoia_replicas_on_master": True,
                    "process_removed_sequoia_replicas_on_master": True,
                    "validate_sequoia_replicas_fetch": True,
                    "allow_extra_master_replicas_during_validation": False,
                },
                "enable_sequoia_chunk_refresh": True,
                "sequoia_chunk_refresh_period": 100,
            }
        },
    }
    # TODO(grphil): Add tests for location refresh after node restart is fixed.


class TestNoDisposalForRestartingNodesSequoiaOnly(TestNoDisposalForRestartingNodes):
    USE_SEQUOIA = True

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "node_tracker": {
            "no_restarting_nodes_disposal": True,
            "profiling_period": 100,
        },
        "chunk_manager": {
            "disposed_pending_restart_node_chunk_refresh_delay": 0,
            "always_fetch_non_online_replicas": False,
            "refresh_node_on_online": True,
            "refresh_node_on_registered": False,
            "replica_approve_timeout": 5000,
            "sequoia_chunk_replicas": {
                "enable": True,
                "blob_chunk_replicas": {
                    "store_in_sequoia": True,
                    "replicas_percentage": 100,
                    "fetch_replicas_from_sequoia": True,
                    "store_sequoia_replicas_on_master": False,
                    "process_removed_sequoia_replicas_on_master": False,
                },
                "journal_chunk_replicas": {
                    "store_in_sequoia": True,
                    "replicas_percentage": 100,
                    "fetch_replicas_from_sequoia": True,
                    "store_sequoia_replicas_on_master": False,
                    "process_removed_sequoia_replicas_on_master": False,
                },
                "enable_sequoia_chunk_refresh": True,
                "sequoia_chunk_refresh_period": 100,
            }
        },
    }


##################################################################


class TestFullHeartbeatLocationBackpressure(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_NODES = 1

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "node_tracker": {
            "profiling_period": 100,
        },
        "chunk_manager": {
            "data_node_tracker": {
                "testing": {
                    "suppress_registration_revision_validation": True,
                },
            },
        },
    }

    DELTA_NODE_CONFIG = {
        "data_node": {
            "master_connector": {
                "heartbeat_period": 300,
                "heartbeat_period_splay": 50,
            },
        },
    }

    @authors("aleksandra-zh")
    def test_overlapping_full_heartbeat_for_location_rejected(self):
        node = ls("//sys/cluster_nodes")[0]

        update_nodes_dynamic_config({
            "data_node": {
                "master_connector": {
                    "full_heartbeat_timeout": 1000,
                    "location_full_heartbeat_timeout": 1000,
                },
            },
        })

        leader_address = get_active_primary_master_leader_address(self)
        profiler = profiler_factory().at_primary_master(leader_address)

        set("//sys/@config/chunk_manager/data_node_tracker/expected_data_node_heartbeat_duration", 100)
        set("//sys/@config/chunk_manager/data_node_tracker/testing/full_heartbeat_delay", 5000)

        self.Env.kill_nodes()
        self.Env.start_nodes(sync=False)

        wait(lambda: profiler.gauge("node_tracker/locations_with_ongoing_full_heartbeat").get() >= 1)
        wait(lambda: profiler.counter("node_tracker/full_heartbeats_rejected_due_to_ongoing_heartbeat").get() >= 1)

        set("//sys/@config/chunk_manager/data_node_tracker/testing/full_heartbeat_delay", 0)

        wait(lambda: get("//sys/cluster_nodes/{}/@state".format(node)) == "online")


##################################################################


class TestSequoiaReplicasBatchingWithHeartbeatThrottling(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    USE_SEQUOIA = True

    NUM_NODES = 1

    DELTA_MASTER_CONFIG = {
        "logging": {
            "abort_on_alert": False,
        },
        "chunk_manager": {
            "allow_multiple_erasure_parts_per_node": True
        }
    }

    DELTA_NODE_CONFIG = {
        "data_node": {
            "master_connector": {
                "heartbeat_period": 500,
                "heartbeat_period_splay": 50,
            },
        },
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "node_tracker": {
            "profiling_period": 100,
        },
        "chunk_manager": {
            "data_node_tracker": {
                "max_concurrent_location_full_heartbeats": 1,
                "max_concurrent_incremental_heartbeats": 2,
                "max_concurrent_chunk_replicas_during_full_heartbeat": 1,
                "max_concurrent_chunk_replicas_during_incremental_heartbeat": 2,
            },
            "replica_approve_timeout": 5000,
            "refresh_delay": 100,
            "sequoia_chunk_replicas": {
                "enable": True,
                "blob_chunk_replicas": {
                    "store_in_sequoia": True,
                    "replicas_percentage": 100,
                    "fetch_replicas_from_sequoia": True,
                    "store_sequoia_replicas_on_master": True,
                    "process_removed_sequoia_replicas_on_master": True,
                    "validate_sequoia_replicas_fetch": True,
                    "allow_extra_master_replicas_during_validation": False,
                },
                "enable_sequoia_chunk_refresh": True,
                "sequoia_chunk_refresh_period": 100,
                "batch_incremental_heartbeat": True,
                "batch_incremental_heartbeat_period": 1000000,
                "max_requests_in_incremental_heartbeat_batch": 1,
                "max_replicas_in_incremental_heartbeat_batch": 1,
            }
        },
    }

    @authors("grphil")
    @pytest.mark.parametrize("replicas_throttling", [True, False])
    @pytest.mark.parametrize("flush_on_throttling", [True, False])
    def test_incremental_heartbeat_batches_are_flushed(self, replicas_throttling, flush_on_throttling):
        set("//sys/@config/chunk_manager/data_node_tracker/enable_chunk_replicas_throttling_in_heartbeats", replicas_throttling)
        set("//sys/@config/chunk_manager/data_node_tracker/flush_batched_incremental_heartbeats_on_throttling", flush_on_throttling)

        create("table", "//tmp/t", attributes={"erasure_codec": "reed_solomon_3_3"})
        write_table("//tmp/t", {"a": "b"})
        chunk = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk}/@stored_sequoia_replicas")) == 6)


##################################################################


class TestPendingRestartNodeDisposal(TestNodePendingRestartBase):
    ENABLE_MULTIDAEMON = False  # There are specific component kills.
    DELTA_NODE_CONFIG = {
        "data_node": {
            "lease_transaction_timeout": 2000,
            "lease_transaction_ping_period": 1000,
        },
    }

    @authors("danilalexeev")
    def test_no_missing_replicas_erasure(self):
        update_nodes_dynamic_config({
            "data_node": {
                "testing_options": {
                    "full_heartbeat_session_sleep_duration": 4000,
                },
            },
        })
        set("//sys/@config/chunk_manager/disposed_pending_restart_node_chunk_refresh_delay", 10000)

        create("table", "//tmp/t", attributes={"erasure_codec": "reed_solomon_3_3"})
        write_table("//tmp/t", {"a": "b"})

        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 6)

        # Wait until chunk refresh is finished.
        sleep(2 + get("//sys/@config/chunk_manager/replica_approve_timeout") // 1000)

        nodes = get(f"#{chunk_id}/@stored_replicas")[:2]
        node_indexes = [get("//sys/cluster_nodes/{}/@annotations/yt_env_index".format(node)) for node in nodes]

        maintenance_ids = {}
        for node in nodes:
            maintenance_ids.update(add_maintenance("cluster_node", node, "pending_restart", ""))

        sleep(1)

        status = get("#" + chunk_id + "/@replication_status/default")
        assert status["temporarily_unavailable"]
        assert not status["data_missing"]
        assert not status["parity_missing"]

        self.Env.kill_service("node", indexes=node_indexes)
        self.Env.start_nodes(sync=False)

        # explicit statistics
        def check1():
            status = get("#" + chunk_id + "/@replication_status/default")
            return (
                not status["temporarily_unavailable"] and
                (status["data_missing"] or status["parity_missing"])
            )
        wait(check1)

        # general statistics
        assert chunk_id in ls("//sys/replica_temporarily_unavailable_chunks")
        assert get("//sys/@data_missing_chunk_count") == 0
        assert get("//sys/@parity_missing_chunk_count") == 0

        for node in nodes:
            wait(lambda: get(f"//sys/cluster_nodes/{node}/@state") == "online")
            remove_maintenance("cluster_node", node, id=maintenance_ids[str(node)])

        # explicit statistics
        status = get("#" + chunk_id + "/@replication_status/default")
        assert not status["temporarily_unavailable"]
        assert not status["data_missing"]
        assert not status["parity_missing"]
        assert not status["overreplicated"]

        # general statistics
        assert chunk_id in ls("//sys/replica_temporarily_unavailable_chunks")
        assert get("//sys/@data_missing_chunk_count") == 0
        assert get("//sys/@parity_missing_chunk_count") == 0

        wait(lambda: chunk_id not in ls("//sys/replica_temporarily_unavailable_chunks"))


##################################################################


class TestChunkServerMulticell(TestChunkServer):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_SECONDARY_MASTER_CELLS = 3
    NUM_SCHEDULERS = 1

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "multicell_manager": {
            # NB: Allow to remove secondary cell default roles from cells with chunks and nodes behind portal.
            "allow_master_cell_role_invariant_check": False,
        },
    }

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["chunk_host"]},
    }

    @authors("babenko")
    def test_validate_chunk_host_cell_role1(self):
        set("//sys/@config/multicell_manager/cell_descriptors/12", {"roles": ["cypress_node_host"]})
        with raises_yt_error("Cell with tag .* cannot host chunks"):
            create("table", "//tmp/t", attributes={"external": True, "external_cell_tag": 12})

    @authors("aleksandra-zh")
    @cannot_be_implemented_in_sequoia("to be dropped")
    def test_validate_chunk_host_cell_role2(self):
        set("//sys/@config/multicell_manager/cell_descriptors", {})
        with raises_yt_error("Cell with tag .* cannot host chunks"):
            create("table", "//tmp/t", attributes={"external": True, "external_cell_tag": 12})

        set("//sys/@config/multicell_manager/remove_secondary_cell_default_roles", False)
        create("table", "//tmp/t", attributes={"external": True, "external_cell_tag": 12})

    @authors("aleksandra-zh")
    @with_portals_dir
    def test_multicell_with_primary_chunk_host(self):
        set("//sys/@config/multicell_manager/cell_descriptors", {"10": {"roles": ["cypress_node_host", "chunk_host"]}})

        create("table", "//portals/t")

    @authors("babenko")
    def test_owning_nodes3(self):
        create("table", "//tmp/t1", attributes={"external_cell_tag": 11})
        create("table", "//tmp/t2", attributes={"external_cell_tag": 12})

        write_table("//tmp/t1", {"a": "b"})
        merge(mode="ordered", in_="//tmp/t1", out="//tmp/t2")

        chunk_ids = get("//tmp/t1/@chunk_ids")
        assert chunk_ids == get("//tmp/t2/@chunk_ids")
        assert len(chunk_ids) == 1
        chunk_id = chunk_ids[0]

        expected = ["//tmp/t1", "//tmp/t2"]
        wait(lambda: are_items_equal(get("#" + chunk_id + "/@owning_nodes"), expected))

    @authors("babenko")
    @cannot_be_implemented_in_sequoia("non-external chunk owners")
    def test_owning_nodes_non_external(self):
        create("table", "//tmp/t0", attributes={"external": False})
        create("table", "//tmp/t1", attributes={"external_cell_tag": 11})
        create("table", "//tmp/t2", attributes={"external_cell_tag": 12})
        write_table("//tmp/t1", {"a": "b"})
        merge(mode="ordered", in_="//tmp/t1", out="//tmp/t0")
        merge(mode="ordered", in_="//tmp/t1", out="//tmp/t2")

        chunk_ids = get("//tmp/t0/@chunk_ids")
        assert chunk_ids == get("//tmp/t1/@chunk_ids")
        assert chunk_ids == get("//tmp/t2/@chunk_ids")
        assert len(chunk_ids) == 1
        expected = ["//tmp/t0", "//tmp/t1", "//tmp/t2"]
        wait(lambda: are_items_equal(get(f"#{chunk_ids[0]}/@owning_nodes"), expected))

    @authors("cherepashka")
    @pytest.mark.parametrize("to_concatenate", [True, False])
    @with_portals_dir
    def test_owning_nodes4(self, to_concatenate):
        def check_owning_nodes(object_id, owning_nodes):
            cell_indices = {0}  # primary cell
            cell_indices.add(get(f"#{object_id}/@native_cell_tag") - 10)

            print_debug(f"Will check #{object_id} for {cell_indices} cells")
            for cell_index in cell_indices:
                print_debug(f"Check #{object_id} for master cell {cell_index}, expect {owning_nodes} owning nodes")
                wait(lambda: are_items_equal(get(f"#{object_id}/@owning_nodes", driver=get_driver(cell_index)), owning_nodes))

        create("table", "//tmp/t", attributes={"external_cell_tag": self.CHUNK_HOST_CELL_TAGS[1]})
        write_table("//tmp/t", [{"key": 42, "value": "hello!"}])
        chunk_id = get("//tmp/t/@chunk_ids")[0]
        chunk_list_id = get("//tmp/t/@chunk_list_id")
        chunk_list_owning_nodes = ["//tmp/t"]
        if to_concatenate:
            create("table", "//portals/t", attributes={"external_cell_tag": self.CHUNK_HOST_CELL_TAGS[0]})
            concatenate(["//tmp/t", "//tmp/t"], "//portals/t")

            create("table", "//tmp/t1", attributes={"external_cell_tag": self.CHUNK_HOST_CELL_TAGS[2]})
            concatenate(["//portals/t", "//portals/t"], "//tmp/t1")
        else:
            copy("//tmp/t", "//portals/t")
            copy("//portals/t", "//tmp/t1")
            chunk_list_owning_nodes.append("//portals/t")
            chunk_list_owning_nodes.append("//tmp/t1")

        check_owning_nodes(chunk_id, ["//tmp/t", "//portals/t", "//tmp/t1"])
        check_owning_nodes(chunk_list_id, chunk_list_owning_nodes)

    @authors("babenko")
    def test_chunk_requisition_registry_orchid(self):
        pass

    @authors("h0pless")
    def test_dedicated_chunk_host_role_alert(self):
        def has_alert(msg):
            for alert in get("//sys/@master_alerts"):
                if msg in str(alert):
                    return True
            return False

        set("//sys/@config/multicell_manager/cell_descriptors",
            {"12": {"roles": ["chunk_host", "dedicated_chunk_host"]}})
        wait(lambda: has_alert('Cell received conflicting "chunk_host" and "dedicated_chunk_host" roles'))

        set("//sys/@config/multicell_manager/cell_descriptors",
            {"12": {"roles": ["chunk_host"]}})
        wait(lambda: not has_alert('Cell received conflicting "chunk_host" and "dedicated_chunk_host" roles'))

    @authors("h0pless")
    def test_dedicated_chunk_host_roles_only(self):
        # NB: Do not drop the "sequoia_node_host" role from cells to avoid
        # the "cannot host Sequoia nodes" error.
        set("//sys/@config/multicell_manager/cell_descriptors", {
            "10": {"roles": ["sequoia_node_host"]},
            "11": {"roles": ["dedicated_chunk_host", "cypress_node_host"]},
            "12": {"roles": ["dedicated_chunk_host"]},
            "13": {"roles": ["dedicated_chunk_host", "sequoia_node_host"]}})

        with raises_yt_error("No secondary masters with a chunk host role were found"):
            create("table", "//tmp/t", attributes={
                "schema": [
                    {"name": "a", "type": "int64"},
                    {"name": "b", "type": "int64"},
                    {"name": "c", "type": "int64"}
                ]})

    @authors("h0pless")
    def test_dedicated_chunk_host_role(self):
        dedicated_host_cell_tag = 12
        chunk_host_cell_tag = 11

        set("//sys/@config/multicell_manager/cell_descriptors", {
            "10": {"roles": ["sequoia_node_host"]},
            "11": {"roles": ["chunk_host", "cypress_node_host"]},
            "12": {"roles": ["dedicated_chunk_host"]},
            "13": {"roles": ["sequoia_node_host"]}})

        create("table", "//tmp/t1", attributes={
            "schema": [
                {"name": "a", "type": "int64"},
                {"name": "b", "type": "int64"},
                {"name": "c", "type": "int64"}
            ],
            "external_cell_tag": dedicated_host_cell_tag})

        create("table", "//tmp/t2", attributes={
            "schema": [
                {"name": "a", "type": "int64"},
                {"name": "b", "type": "int64"},
                {"name": "c", "type": "int64"}
            ],
            "external_cell_tag": chunk_host_cell_tag})

        create("table", "//tmp/t3", attributes={
            "schema": [
                {"name": "a", "type": "int64"},
                {"name": "b", "type": "int64"},
                {"name": "c", "type": "int64"}
            ]})

        create_tablet_cell_bundle("b1")
        create_tablet_cell_bundle("b2")

        set("//sys/tablet_cell_bundles/b1/@options/changelog_external_cell_tag", dedicated_host_cell_tag)
        set("//sys/tablet_cell_bundles/b2/@options/changelog_external_cell_tag", chunk_host_cell_tag)

        sync_create_cells(2, tablet_cell_bundle="b1")
        sync_create_cells(2, tablet_cell_bundle="b2")

        multicell_sleep()

        tablet_cells = ls("//sys/tablet_cells")
        for cell in tablet_cells:
            if (get("//sys/tablet_cells/{0}/@tablet_cell_bundle".format(cell)) == "b1"):
                expected_cell_tag = dedicated_host_cell_tag
            else:
                expected_cell_tag = chunk_host_cell_tag
            changelogs = ls("//sys/tablet_cells/{0}/changelogs".format(cell))
            assert changelogs
            for changelog in changelogs:
                changelog_path = "//sys/tablet_cells/{0}/changelogs/{1}".format(cell, changelog)
                is_external = get("{0}/@external".format(changelog_path))
                if is_external:
                    assert get("{0}/@external_cell_tag".format(changelog_path)) == expected_cell_tag
                else:
                    assert get("{0}/@native_cell_tag".format(changelog_path)) == expected_cell_tag
                for chunk_id in get("{0}/@chunk_ids".format(changelog_path)):
                    assert get("#{}/@native_cell_tag".format(chunk_id)) == expected_cell_tag

    @authors("cherepashka")
    def test_revoke_chunk_host_role_validation(self):
        set("//sys/@config/multicell_manager/allow_master_cell_role_invariant_check", True)
        set("//sys/@config/multicell_manager/cell_descriptors/11", {"roles": ["chunk_host", "cypress_node_host"]})
        create("table", "//tmp/t", attributes={"external_cell_tag": 11})
        for i in range(10):
            write_table("<append=%true>//tmp/t", [{"a": i}])
        with raises_yt_error("Role .* cannot be removed from master cell .*, because it still hosts chunks"):
            set("//sys/@config/multicell_manager/cell_descriptors/11", {"roles": ["cypress_node_host"]})

        set("//sys/@config/multicell_manager/cell_descriptors/11", {"roles": ["dedicated_chunk_host", "cypress_node_host"]})
        with raises_yt_error("Role .* cannot be removed from master cell .*, because it still hosts chunks"):
            set("//sys/@config/multicell_manager/cell_descriptors/11", {"roles": ["cypress_node_host"]})

    @authors("danilalexeev", "koloshmet")
    def test_historically_non_vital_multicell(self):
        set("//sys/@config/chunk_manager/update_historically_non_vital_in_unexport", True)

        create("table", "//tmp/t1", attributes={"external_cell_tag": 11})
        write_table("//tmp/t1", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t1")

        create("table", "//tmp/t2", attributes={"external_cell_tag": 12})
        write_table("//tmp/t2", {"a": "c"})

        create("table", "//tmp/concat", attributes={"external_cell_tag": 12})
        concatenate(["//tmp/t1", "//tmp/t2"], "//tmp/concat")

        assert not get(f"#{chunk_id}/@historically_non_vital")
        assert len(get(f"#{chunk_id}/@exports")) == 1

        # Wait for the destination's requisition before lowering the source's replication factor.
        wait(lambda: get(
            f"#{chunk_id}/@external_requisitions/12/0/replication_policy/replication_factor",
            default=0) == 3)

        set("//tmp/t1/@replication_factor", 1)
        wait(lambda: get(f"#{chunk_id}/@local_requisition/0/replication_policy/replication_factor") == 1)
        assert not get(f"#{chunk_id}/@historically_non_vital")

        remove("//tmp/concat")
        wait(lambda: not get(f"#{chunk_id}/@exports"))
        wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == 1)
        assert get(f"#{chunk_id}/@historically_non_vital")

        node = get(f"#{chunk_id}/@stored_replicas")[0]
        set_node_banned(node, True)

        wait(lambda: chunk_id in get("//sys/lost_chunks"))
        assert get("//sys/@lost_vital_chunk_count") == 0
        assert chunk_id not in get("//sys/lost_vital_chunks")

    @authors("grphil")
    def test_detailed_replication_statistics(self):
        create("table", "//tmp/t1", attributes={"external_cell_tag": 11})
        write_table("//tmp/t1", {"a": "b"})

        def check_replication_statistics(chunks, local_chunks, available):
            def check_response(statistics, lost_chunks, local):
                if local:
                    chunk_count = len(local_chunks)
                    chunks_list = local_chunks
                else:
                    chunk_count = len(chunks)
                    chunks_list = chunks
                if statistics["dead"] != 0:
                    return False
                if statistics["available"] + statistics["lost"] != chunk_count:
                    return False
                if available:
                    return statistics["lost"] == 0 and len(lost_chunks) == 0
                else:
                    if statistics["available"] != 0:
                        return False
                    if len(lost_chunks) != chunk_count:
                        return False
                    for chunk in lost_chunks:
                        if chunk not in chunks_list:
                            return False
                    return True

            return \
                check_response(
                    get("//tmp/t1/@local_detailed_chunk_replication_statistics"),
                    get("//tmp/t1/@local_lost_chunk_ids"),
                    True) and \
                check_response(
                    get("//tmp/t1/@detailed_chunk_replication_statistics"),
                    get("//tmp/t1/@lost_chunk_ids"),
                    False)

        local_chunks = get("//tmp/t1/@chunk_ids")
        wait(lambda: check_replication_statistics(local_chunks, local_chunks, True))

        create("table", "//tmp/t2", attributes={"external_cell_tag": 12})
        write_table("//tmp/t2", {"a": "b"})
        concatenate(["//tmp/t2"], "<append=true>//tmp/t1")

        chunks = get("//tmp/t1/@chunk_ids")
        assert len(chunks) == 2
        wait(lambda: check_replication_statistics(chunks, local_chunks, True))

        with Restarter(self.Env, NODES_SERVICE):
            wait(lambda: check_replication_statistics(chunks, local_chunks, False))
            set("//sys/@config/chunk_manager/max_lost_chunks_to_report_in_detailed_replication_statistics", 1)
            lost_chunks = get("//tmp/t1/@lost_chunk_ids")
            assert len(lost_chunks) == 1
            assert lost_chunks.attributes["incomplete"]

        wait(lambda: check_replication_statistics(chunks, local_chunks, True))


class TestChunkServerPortal(TestChunkServerMulticell):
    ENABLE_TMP_PORTAL = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["chunk_host"]},
    }

    @authors("danilalexeev")
    def test_cluster_statistics_reach_all_secondary_cells(self):
        drivers = [get_driver(index) for index in range(self.NUM_SECONDARY_MASTER_CELLS + 1)]
        statistic_path = "//sys/@lost_vital_chunk_count"

        wait(lambda: all(get(statistic_path, driver=driver) == 0 for driver in drivers))

        chunk_ids = {}
        for cell_tag in (11, 12):
            path = f"//tmp/missing_chunk_{cell_tag}"
            create("table", path, attributes={
                "external_cell_tag": cell_tag,
                "replication_factor": 3,
            })
            write_table(path, {"key": "value"})
            chunk_id = get_singular_chunk_id(path)
            assert get(f"#{chunk_id}/@vital")
            assert not get(f"#{chunk_id}/@historically_non_vital")
            chunk_ids[cell_tag] = chunk_id
        nodes = ls("//sys/cluster_nodes")

        def all_cells_report_missing_chunks():
            expected_count = sum(
                get("//sys/local_lost_vital_chunks/@count", driver=driver)
                for driver in drivers
            )
            return expected_count > 0 and all(
                get(statistic_path, driver=driver) == expected_count
                for driver in drivers
            )

        try:
            set_nodes_banned(nodes, True)
            wait(lambda: all(
                chunk_id in ls("//sys/local_lost_vital_chunks", driver=drivers[cell_tag - 10])
                for cell_tag, chunk_id in chunk_ids.items()
            ))
            # Cells 12 and 13 receive aggregate statistics; node host 11
            # recomputes the total, including its own missing chunk.
            wait(all_cells_report_missing_chunks)
        finally:
            set_nodes_banned(nodes, False)

        wait(lambda: all(get(statistic_path, driver=driver) == 0 for driver in drivers))


class TestChunkServerSequoia(TestChunkServerMulticell):
    ENABLE_MULTIDAEMON = True
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["chunk_host"]},
    }


##################################################################


class TestChunksSamples(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_MASTERS = 3
    NUM_SECONDARY_MASTER_CELLS = 3
    NUM_NODES = 16

    DELTA_NODE_CONFIG = {
        "data_node": {
            "store_locations": [{"disk_health_checker": {"check_period": 1000}}],
        },
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "chunk_manager": {
            "chunk_samples_update_period": 1000
        }
    }

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host", "cypress_node_host"]},
    }

    def prepare_tables(self, attributes, different_cells=False):
        create("table", "//tmp/t0", attributes={"external": False} | attributes)
        create("table", "//tmp/t1", attributes={"external_cell_tag": 11} | attributes)
        create("table", "//tmp/t2", attributes={"external_cell_tag": 12} | attributes)

        write_table("//tmp/t0", {"a": "b"})
        write_table("//tmp/t1", {"c": "d"})
        write_table("//tmp/t2", {"e": "f"})

        chunks = [
            get_singular_chunk_id("//tmp/t0"),
            get_singular_chunk_id("//tmp/t1"),
            get_singular_chunk_id("//tmp/t2"),
        ]

        if not different_cells:
            create("table", "//tmp/t3", attributes={"external_cell_tag": 11} | attributes)
            write_table("//tmp/t3", {"g": "h"})
            chunks.append(get_singular_chunk_id("//tmp/t3"))

        return chunks

    def check_all_chunks_in_list(self, chunks, list_name):
        wait(lambda: get(f"//sys/@{list_name}_chunk_count") == len(chunks))
        wait(lambda: get(f"//sys/{list_name}_chunks_sample/@count") == len(chunks))

        chunks_sample = get(f"//sys/{list_name}_chunks_sample")
        chunks_sample_ids = get(f"//sys/{list_name}_chunks_sample", attributes=["id"])

        assert len(chunks_sample) == len(chunks)
        assert len(chunks_sample_ids) == len(chunks)

        for chunk in chunks:
            assert chunk in chunks_sample
            assert chunk in chunks_sample_ids
            assert get(f"//sys/{list_name}_chunks_sample/{chunk}/@id") == chunk

    def check_chunks_in_limited_list(self, chunks, list_name):
        wait(lambda: get(f"//sys/@{list_name}_chunk_count") == 4)
        wait(lambda: get(f"//sys/{list_name}_chunks_sample/@count") == 3)

        chunks_sample = get(f"//sys/{list_name}_chunks_sample")

        assert chunks[0] in chunks_sample and chunks[2] in chunks_sample
        assert chunks[1] in chunks_sample or chunks[3] in chunks_sample

    def check_no_chunks_in_list(self, list_name):
        wait(lambda: get(f"//sys/@{list_name}_chunk_count") == 0)
        wait(lambda: get(f"//sys/{list_name}_chunks_sample/@count") == 0)

    @authors("koloshmet")
    def test_lost_vital_chunks_sample(self):
        chunks = self.prepare_tables({})

        nodes = list(get("//sys/cluster_nodes"))
        for node in nodes:
            set_node_banned(node, True)

        self.check_all_chunks_in_list(chunks, "lost_vital")

        set("//sys/@config/chunk_manager/max_chunks_sample_size_per_cell", 1)

        self.check_chunks_in_limited_list(chunks, "lost_vital")

        for node in nodes:
            set_node_banned(node, False)

        self.check_no_chunks_in_list("lost_vital")

    @authors("grphil")
    def test_data_and_parity_missing_chunks_samples(self):
        chunks = self.prepare_tables({"erasure_codec": "reed_solomon_3_3"})

        nodes = list(get("//sys/cluster_nodes"))
        for node in nodes:
            set_node_banned(node, True)

        self.check_all_chunks_in_list(chunks, "data_missing")
        self.check_all_chunks_in_list(chunks, "parity_missing")

        set("//sys/@config/chunk_manager/max_chunks_sample_size_per_cell", 1)

        self.check_chunks_in_limited_list(chunks, "data_missing")
        self.check_chunks_in_limited_list(chunks, "parity_missing")

        for node in nodes:
            set_node_banned(node, False)

        self.check_no_chunks_in_list("data_missing")
        self.check_no_chunks_in_list("parity_missing")
        self.check_no_chunks_in_list("oldest_part_missing")

    @authors("grphil")
    def test_oldest_part_missing_chunks_samples(self):
        chunks = self.prepare_tables({"erasure_codec": "lrc_12_2_2"}, different_cells=True)

        nodes = list(get("//sys/cluster_nodes"))
        for node in nodes:
            set_node_banned(node, True)

        self.check_all_chunks_in_list(chunks, "oldest_part_missing")

        for node in nodes:
            set_node_banned(node, False)

        self.check_no_chunks_in_list("oldest_part_missing")

    @authors("grphil")
    def test_quorum_missing_chunks_sample(self):
        set("//sys/@config/chunk_manager/enable_chunk_sealer", False)
        create("journal", "//tmp/j")
        write_journal("//tmp/j", [{"payload": "xxx"}])
        nodes = list(get("//sys/cluster_nodes"))
        chunk_id = get("//tmp/j/@chunk_ids")[0]
        for node in nodes:
            set_node_banned(node, True)

        wait(lambda: get("//sys/@quorum_missing_chunk_count") > 0)
        wait(lambda: chunk_id in get("//sys/quorum_missing_chunks_sample"))


##################################################################


class TestChunkServerReplicaRemoval(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_MASTERS = 3
    NUM_NODES = 8

    DELTA_NODE_CONFIG = {
        "data_node": {
            "store_locations": [{"disk_health_checker": {"check_period": 1000}}],
        },
    }

    def _wait_for_replicas_removal(self, path, service_to_restart):
        chunk_id = get_singular_chunk_id(path)
        wait(lambda: len(get("#{0}/@stored_replicas".format(chunk_id))) > 0)
        node = get("#{0}/@stored_replicas".format(chunk_id))[0]

        wait(lambda: get("//sys/cluster_nodes/{0}/@destroyed_chunk_replica_count".format(node)) == 0)

        set(
            "//sys/cluster_nodes/{0}/@resource_limits_overrides/removal_slots".format(node),
            0,
        )

        remove(path)
        wait(lambda: get("//sys/cluster_nodes/{0}/@destroyed_chunk_replica_count".format(node)) > 0)

        with Restarter(self.Env, service_to_restart):
            pass

        remove("//sys/cluster_nodes/{0}/@resource_limits_overrides/removal_slots".format(node))
        wait(lambda: get("//sys/cluster_nodes/{0}/@destroyed_chunk_replica_count".format(node)) == 0)

    @authors("aleksandra-zh", "danilalexeev")
    @pytest.mark.parametrize("service_to_restart", [NODES_SERVICE, MASTERS_SERVICE])
    @pytest.mark.parametrize("wait_for_barrier", [True, False])
    def test_chunk_replica_removal(self, service_to_restart, wait_for_barrier):
        update_nodes_dynamic_config({
            "data_node": {
                "remove_chunk_job" : {
                    "wait_for_incremental_heartbeat_barrier": wait_for_barrier,
                }
            }
        })
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})

        self._wait_for_replicas_removal("//tmp/t", service_to_restart)

    @authors("aleksandra-zh")
    def test_nonexistent_chunk_replica_removal(self):
        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: len(get("#{0}/@stored_replicas".format(chunk_id))) > 0)
        node = get("#{0}/@stored_replicas".format(chunk_id))[0]

        wait(lambda: get("//sys/cluster_nodes/{0}/@destroyed_chunk_replica_count".format(node)) == 0)

        set("//sys/@config/chunk_manager/testing/disable_removing_replicas_from_destroyed_queue", True)

        remove("//tmp/t")
        wait(lambda: get("//sys/cluster_nodes/{0}/@destroyed_chunk_replica_count".format(node)) > 0)

        sleep(1)

        set("//sys/@config/chunk_manager/testing/disable_removing_replicas_from_destroyed_queue", False)
        wait(lambda: get("//sys/cluster_nodes/{0}/@destroyed_chunk_replica_count".format(node)) == 0)

    @authors("aleksandra-zh", "danilalexeev")
    @pytest.mark.parametrize("service_to_restart", [NODES_SERVICE, MASTERS_SERVICE])
    @pytest.mark.parametrize("wait_for_barrier", [True, False])
    def test_journal_chunk_replica_removal(self, service_to_restart, wait_for_barrier):
        update_nodes_dynamic_config({
            "data_node": {
                "remove_chunk_job" : {
                    "wait_for_incremental_heartbeat_barrier": wait_for_barrier,
                }
            }
        })
        create("journal", "//tmp/j")
        write_journal("//tmp/j", [{"payload": "payload" + str(i)} for i in range(0, 10)], enable_chunk_preallocation=False)

        self._wait_for_replicas_removal("//tmp/j", service_to_restart)


class TestChunkServerReplicaRemovalMulticell(TestChunkServerReplicaRemoval):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_SECONDARY_MASTER_CELLS = 2
    NUM_SCHEDULERS = 1

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


##################################################################


class TestLastFinishedJobStoreLimit(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 4

    @authors("kvk1920")
    @pytest.mark.timeout(150)
    @pytest.mark.parametrize("limit", [0, 1, 10])
    def test_last_finished_job_limit(self, limit):
        set("//sys/@config/chunk_manager/finished_jobs_queue_size", limit)

        finished_jobs = []

        for table_num in range(limit + 1):
            table = "//tmp/t{}".format(table_num)
            create("table", table)
            write_table(table, {"a": "b"})
            chunk_id = get_singular_chunk_id(table)

            def check_if_job_finished():
                if len(get("#{}/@stored_replicas".format(chunk_id))) != 3:
                    return False
                jobs = get("//sys/chunks/{}/@jobs".format(chunk_id))
                if (0 == limit and 0 == len(jobs)) or (1 == len(jobs) and "completed" == jobs[0]["state"]):
                    if jobs:
                        finished_jobs.append(jobs[0])
                    return True
                else:
                    return False

            wait(check_if_job_finished)

        if limit == 0:
            assert len(finished_jobs) == 0
        else:
            chunk_id = get_singular_chunk_id("//tmp/t0")
            assert finished_jobs[0] not in get("//sys/chunks/{}/@jobs".format(chunk_id))


##################################################################


class TestMultipleErasurePartsPerNode(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 1

    DELTA_MASTER_CONFIG = {
        "chunk_manager": {
            "allow_multiple_erasure_parts_per_node": True
        }
    }

    @authors("babenko")
    def test_allow_multiple_erasure_parts_per_node(self):
        create("table", "//tmp/t", attributes={"erasure_codec": "reed_solomon_3_3"})
        rows = [{"a": "b"}]
        write_table("//tmp/t", rows)
        assert read_table("//tmp/t") == rows

        chunk_id = get_singular_chunk_id("//tmp/t")

        status = get("#" + chunk_id + "/@replication_status/default")
        assert not status["data_missing"]
        assert not status["parity_missing"]
        assert not status["overreplicated"]
        assert not status["underreplicated"]


##################################################################


class TestConsistentChunkReplicaPlacementBase(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 3
    NUM_NODES = 10
    USE_DYNAMIC_TABLES = True

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "chunk_manager": {
            "consistent_replica_placement": {
                "enable": True,
                "token_redistribution_period": 500,
            },
        },
    }

    def _mount_insert_unmount(self, table_path, row):
        sync_mount_table(table_path)
        insert_rows(table_path, [row])
        sync_unmount_table(table_path)

    def _create_table_with_two_consistently_placed_chunks(self, table_path, attributes=None):
        if attributes is None:
            attributes = {}

        schema = [
            {"name": "key", "type": "string", "sort_order": "ascending"},
            {"name": "value", "type": "string"}
        ]

        attributes["dynamic"] = True
        attributes["enable_consistent_chunk_replica_placement"] = True
        attributes["schema"] = schema

        sync_create_cells(1)
        create("table", table_path, attributes=attributes)

        row1 = {"key": "k1", "value": "v1"}
        self._mount_insert_unmount(table_path, row1)

        row2 = {"key": "k2", "value": "v2"}
        self._mount_insert_unmount(table_path, row2)

        chunk_ids = get("{}/@chunk_ids".format(table_path))
        assert len(chunk_ids) == 2

        assert get("#{}/@consistent_replica_placement_hash".format(chunk_ids[0])) == \
            get("#{}/@consistent_replica_placement_hash".format(chunk_ids[1]))

    def _disable_token_redistribution(self):
        old_period = get("//sys/@config/chunk_manager/consistent_replica_placement/token_redistribution_period")
        remove("//sys/@config/chunk_manager/consistent_replica_placement/token_redistribution_period")
        sleep(old_period / 1000.0)

    def _are_chunk_replicas_collocated(self, *stored_replicas):
        def by_index_then_node_address(replica):
            # NB: -1 is for regular chunks.
            # NB: media are ignored.
            return (replica.attributes.get("index", -1), str(replica))

        def to_addresses(replicas):
            return [str(replica) for replica in replicas]

        stored_replicas = [to_addresses(sorted(replicas, key=by_index_then_node_address)) for replicas in stored_replicas]

        return all(str(replicas) == str(stored_replicas[0]) for replicas in stored_replicas[1:])

    def _are_chunks_collocated(self, chunk_ids):
        stored_replicas = [get("#{}/@stored_replicas".format(chunk_id)) for chunk_id in chunk_ids]
        return self._are_chunk_replicas_collocated(stored_replicas)


##################################################################


class TestConsistentChunkReplicaPlacement(TestConsistentChunkReplicaPlacementBase):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_TEST_PARTITIONS = 3
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    @authors("shakurov")
    def test_token_count_attribute(self):
        set("//sys/@config/chunk_manager/consistent_replica_placement", {
            "token_distribution_bucket_count": 10,
            "tokens_per_node": 7,
            "token_redistribution_period": 500
        })
        sleep(1.5)

        for node in ls("//sys/cluster_nodes", attributes=["consistent_replica_placement_token_count"]):
            token_count = node.attributes["consistent_replica_placement_token_count"]["default"]
            assert token_count >= 7
            assert token_count <= 70

    @authors("shakurov")
    def test_regular(self):
        self._create_table_with_two_consistently_placed_chunks("//tmp/t1")
        assert get("//tmp/t1/@enable_consistent_chunk_replica_placement")
        chunk_ids = get("//tmp/t1/@chunk_ids")
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids[0]))) == 3)
        wait(lambda: self._are_chunks_collocated(chunk_ids))

    @authors("shakurov")
    def test_chunk_destruction(self):
        self._create_table_with_two_consistently_placed_chunks("//tmp/t4")
        chunk_ids = get("//tmp/t4/@chunk_ids")
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        remove("//tmp/t4")

        # Must not crash here.
        gc_collect()

        self._create_table_with_two_consistently_placed_chunks("//tmp/t4")
        chunk_ids = get("//tmp/t4/@chunk_ids")
        wait(lambda: self._are_chunks_collocated(chunk_ids))

    @authors("shakurov")
    @pytest.mark.parametrize("trouble_mode", ["ban", "decommission", "disable_write_sessions"])
    def test_node_trouble(self, trouble_mode):
        self._disable_token_redistribution()

        self._create_table_with_two_consistently_placed_chunks("//tmp/t5")
        chunk_ids = get("//tmp/t5/@chunk_ids")

        troubled_node = get("#{}/@stored_replicas".format(chunk_ids[0]))[1]
        add_maintenance("cluster_node", troubled_node, trouble_mode, "test node trouble")

        def are_chunks_collocated():
            chunk0_replicas = get("#{}/@stored_replicas".format(chunk_ids[0]))
            if len(chunk0_replicas) != 3:
                return False

            if troubled_node in chunk0_replicas:
                return False  # Wait for banning/decommissioning to take effect.

            chunk1_replicas = get("#{}/@stored_replicas".format(chunk_ids[1]))

            if len(chunk1_replicas) != 3:
                return False

            if troubled_node in chunk1_replicas:
                return False  # Wait for banning/decommissioning to take effect.

            return self._are_chunk_replicas_collocated(chunk0_replicas, chunk1_replicas)

        # Decommissioning may take some time.
        wait(are_chunks_collocated, iter=30, sleep_backoff=1.0)

    @authors("shakurov")
    @pytest.mark.parametrize("trouble_mode", ["ban", "decommission", "disable_write_sessions"])
    def test_troubled_node_restart(self, trouble_mode):
        self._disable_token_redistribution()

        self._create_table_with_two_consistently_placed_chunks("//tmp/t5")
        chunk_ids = get("//tmp/t5/@chunk_ids")

        troubled_node = str(get("#{}/@stored_replicas".format(chunk_ids[0]))[1])
        maintenance_id = add_maintenance("cluster_node", troubled_node, trouble_mode, "test roubled node restart")[troubled_node]

        def are_chunks_collocated(troubled_node_ok):
            chunk0_replicas = get("#{}/@stored_replicas".format(chunk_ids[0]))

            if len(chunk0_replicas) != 3:
                return False

            if not troubled_node_ok and (troubled_node in chunk0_replicas):
                return False  # Wait for banning/decommissioning to take effect.

            chunk1_replicas = get("#{}/@stored_replicas".format(chunk_ids[1]))

            if len(chunk1_replicas) != 3:
                return False

            if not troubled_node_ok and (troubled_node in chunk1_replicas):
                return False  # Wait for banning/decommissioning to take effect.

            return self._are_chunk_replicas_collocated(chunk0_replicas, chunk1_replicas)

        wait(lambda: are_chunks_collocated(False), iter=120, sleep_backoff=1.0)

        with Restarter(self.Env, NODES_SERVICE):
            if trouble_mode == "ban":
                # Otherwise the node won't restart.
                remove_maintenance("cluster_node", troubled_node, id=maintenance_id)

        wait(lambda: are_chunks_collocated(True), iter=120, sleep_backoff=1.0)

    @authors("shakurov")
    def test_rf_change(self):
        self._create_table_with_two_consistently_placed_chunks("//tmp/t6")
        chunk_ids = get("//tmp/t6/@chunk_ids")
        wait(lambda: self._are_chunks_collocated(chunk_ids))
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        set("//tmp/t6/@replication_factor", 7)
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids[0]))) == 7)
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        set("//tmp/t6/@replication_factor", 2)
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids[0]))) == 2)
        wait(lambda: self._are_chunks_collocated(chunk_ids))

    def _pull_replication_queues_empty(self):
        nodes = ls("//sys/cluster_nodes")
        for node in nodes:
            if get("//sys/cluster_nodes/{}/@pull_replication_queue_size".format(node)) > 0:
                return False
            if get("//sys/cluster_nodes/{}/@pull_replication_chunk_count".format(node)) > 0:
                return False
        return True

    @authors("aleksandra-zh")
    def test_crp_pull_replication_simple(self):
        set("//sys/@config/chunk_manager/consistent_replica_placement/enable_pull_replication", True)
        self._create_table_with_two_consistently_placed_chunks("//tmp/t6")

        chunk_ids = get("//tmp/t6/@chunk_ids")
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        set("//tmp/t6/@replication_factor", 7)
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids[0]))) == 7)
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        set("//tmp/t6/@replication_factor", 2)
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids[0]))) == 2)

        set("//tmp/t6/@replication_factor", 7)
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids[0]))) == 7)

        wait(self._pull_replication_queues_empty)

    @authors("aleksandra-zh")
    def test_crp_pull_replication_dead_chunk(self):
        set("//sys/@config/chunk_manager/consistent_replica_placement/enable_pull_replication", True)
        self._create_table_with_two_consistently_placed_chunks("//tmp/t6")

        chunk_ids = get("//tmp/t6/@chunk_ids")
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        set("//tmp/t6/@replication_factor", 2)
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids[0]))) == 2)

        set("//tmp/t6/@replication_factor", 7)
        remove("//tmp/t6")

        wait(self._pull_replication_queues_empty)

    @authors("shakurov")
    def test_rf_change_consistency(self):
        self._disable_token_redistribution()

        self._create_table_with_two_consistently_placed_chunks("//tmp/t7")
        chunk_ids = get("//tmp/t7/@chunk_ids")
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        wait(lambda: self._are_chunk_replicas_collocated(
            get("#{}/@stored_replicas".format(chunk_ids[0])),
            get("#{}/@consistent_replica_placement".format(chunk_ids[0]))))

        replicas_before = get("#{}/@stored_replicas".format(chunk_ids[0]))

        set("//tmp/t7/@replication_factor", 7)
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids[0]))) == 7)
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        set("//tmp/t7/@replication_factor", 3)
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids[0]))) == 3)
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        wait(lambda: self._are_chunk_replicas_collocated(
            get("#{}/@stored_replicas".format(chunk_ids[0])),
            get("#{}/@consistent_replica_placement".format(chunk_ids[0]))))

        replicas_after = get("#{}/@stored_replicas".format(chunk_ids[0]))

        assert self._are_chunk_replicas_collocated(replicas_before, replicas_after)

    @authors("shakurov")
    def test_disable_enable(self):
        set("//sys/@config/chunk_manager/consistent_replica_placement/enable", False)
        assert len(ls("//sys/inconsistently_placed_chunks")) == 0

        self._create_table_with_two_consistently_placed_chunks("//tmp/t8")
        chunk_ids = get("//tmp/t8/@chunk_ids")

        set("//sys/@config/chunk_manager/consistent_replica_placement/enable", True)

        wait(lambda: self._are_chunks_collocated(chunk_ids))

    @authors("shakurov")
    def test_enable_disable(self):
        set("//sys/@config/chunk_manager/consistent_replica_placement/enable", True)

        self._create_table_with_two_consistently_placed_chunks("//tmp/t9")
        chunk_ids = get("//tmp/t9/@chunk_ids")
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        set("//sys/@config/chunk_manager/consistent_replica_placement/enable", False)
        assert len(ls("//sys/inconsistently_placed_chunks")) == 0

    @authors("shakurov")
    def test_replica_count_change(self):
        self._disable_token_redistribution()

        self._create_table_with_two_consistently_placed_chunks("//tmp/t10")
        chunk_ids_1 = get("//tmp/t10/@chunk_ids")
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids_1[0]))) == 3)
        wait(lambda: self._are_chunks_collocated(chunk_ids_1))

        self._create_table_with_two_consistently_placed_chunks("//tmp/t11", {"replication_factor": 6})
        chunk_ids_2 = get("//tmp/t11/@chunk_ids")
        wait(lambda: len(get("#{}/@stored_replicas".format(chunk_ids_2[0]))) == 6)
        wait(lambda: self._are_chunks_collocated(chunk_ids_2))

        set("//sys/@config/chunk_manager/consistent_replica_placement/replicas_per_chunk", 50)
        wait(lambda: self._are_chunks_collocated(chunk_ids_1))
        wait(lambda: self._are_chunks_collocated(chunk_ids_2))


##################################################################


class TestChunkLocationDecommission(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 3
    NUM_NODES = 8

    MEDIUM_CONFIG = {
        "default": {"locations_per_node": 2},
    }

    @authors("evanevannnn")
    @pytest.mark.parametrize("erasure_codec, replica_count", [("none", 3), ("reed_solomon_3_3", 6)])
    def test_evacuation(self, erasure_codec, replica_count):
        """Validate that a decommissioned location drains completely without losing data or replicas."""
        create("table", "//tmp/t", attributes={"erasure_codec": erasure_codec})
        rows = [{"value": i} for i in range(10)]
        for row in rows:
            write_table("<append=%true>//tmp/t", [row])

        chunk_ids = get("//tmp/t/@chunk_ids")
        assert len(chunk_ids) == len(rows)
        location_replica_counts = defaultdict(int)
        for chunk_id in chunk_ids:
            wait(lambda: len(get(f"#{chunk_id}/@stored_replicas")) == replica_count)
            for replica in get(f"#{chunk_id}/@stored_replicas"):
                location_replica_counts[replica.attributes["location_uuid"]] += 1

        location = max(location_replica_counts, key=location_replica_counts.get)
        assert location_replica_counts[location] > 1
        chunk_count_path = f"//sys/chunk_locations/{location}/@statistics/chunk_count"
        wait(lambda: get(chunk_count_path) > 1)

        maintenance_id = add_maintenance("chunk_location", location, "decommission", "evacuate replicas")[location]
        try:
            def evacuated():
                for chunk_id in chunk_ids:
                    replicas = get(f"#{chunk_id}/@stored_replicas")
                    if len(replicas) != replica_count:
                        return False
                    if any(replica.attributes["location_uuid"] == location for replica in replicas):
                        return False
                return True

            wait(evacuated)
            wait(lambda: get(chunk_count_path) == 0)
            assert read_table("//tmp/t") == rows
            assert get(f"//sys/chunk_locations/{location}/@decommissioned")
        finally:
            remove_maintenance("chunk_location", location, id_=maintenance_id)


##################################################################


class TestChunkLocationDecommissionWithConsistentPlacement(TestConsistentChunkReplicaPlacementBase):
    NUM_NODES = 5
    NUM_SECONDARY_MASTER_CELLS = 1

    MEDIUM_CONFIG = {
        "default": {"locations_per_node": 2},
    }

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "chunk_manager": {
            "consistent_replica_placement": {
                "token_distribution_bucket_count": 1,
            },
        },
    }

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
    }

    @authors("evanevannnn")
    @pytest.mark.parametrize("enable_pull_replication", [False, True])
    def test_evacuation_and_return_to_healthy_location(self, enable_pull_replication):
        """Validate evacuation, removal order, and return to a healthy location under consistent placement."""
        set("//sys/@config/chunk_manager/consistent_replica_placement/enable_pull_replication", enable_pull_replication)

        nodes = ls("//sys/cluster_nodes")
        for cell_index in range(self.NUM_SECONDARY_MASTER_CELLS + 1):
            driver = get_driver(cell_index)
            wait(lambda driver=driver: all(
                get(
                    f"//sys/cluster_nodes/{node}/@consistent_replica_placement_token_count/default",
                    driver=driver,
                ) == 1
                for node in nodes
            ))

        self._create_table_with_two_consistently_placed_chunks("//tmp/t")
        chunk_id = get("//tmp/t/@chunk_ids")[0]

        def replicas():
            return get(f"#{chunk_id}/@stored_replicas")

        preferred = get(f"#{chunk_id}/@consistent_replica_placement")
        wait(lambda: len(replicas()) == 3 and self._are_chunk_replicas_collocated(replicas(), preferred))

        draining_replica = replicas()[0]
        draining_node = str(draining_replica)
        location = draining_replica.attributes["location_uuid"]

        original_limits = {
            node: get(f"//sys/cluster_nodes/{node}/@resource_limits_overrides") for node in nodes
        }

        def freeze_jobs(kind):
            for node in nodes:
                set(f"//sys/cluster_nodes/{node}/@resource_limits_overrides/{kind}_slots", 0)

            for node in nodes:
                wait(lambda: get(f"//sys/cluster_nodes/{node}/@resource_limits/{kind}_slots") == 0)
                wait(lambda: get(f"//sys/cluster_nodes/{node}/@resource_usage/{kind}_slots") == 0)

        def unfreeze_jobs(kind):
            for node in nodes:
                remove(f"//sys/cluster_nodes/{node}/@resource_limits_overrides/{kind}_slots", force=True)

        maintenance_id = None
        try:
            freeze_jobs("removal")
            maintenance_id = add_maintenance(
                "chunk_location", location, "decommission", "evacuate one location")[location]

            # All preferred nodes still have a replica, so there are no missing pull targets.
            # Push must create a fourth replica before the draining copy may be removed.
            wait(lambda: len(replicas()) == 4)
            freeze_jobs("replication")

            evacuated_replicas = replicas()
            assert len(evacuated_replicas) == 4
            assert self._are_chunk_replicas_collocated(
                get(f"#{chunk_id}/@consistent_replica_placement"), preferred,
            )

            draining_copies = [r for r in evacuated_replicas if r.attributes["location_uuid"] == location]
            assert len(draining_copies) == 1
            assert draining_copies[0].attributes["decommissioned"]

            replacement_nodes = {str(r) for r in evacuated_replicas} - {str(r) for r in preferred}
            assert len(replacement_nodes) == 1

            # With replication stopped, dropping the temporary replacement first would stall evacuation.
            unfreeze_jobs("removal")
            wait(lambda: len(replicas()) == 3 and all(str(r) != draining_node for r in replicas()))
            assert replacement_nodes <= {str(r) for r in replicas()}

            # Keep maintenance active: normal placement must return to the healthy sibling location.
            unfreeze_jobs("replication")
            wait(lambda: len(replicas()) == 3 and self._are_chunk_replicas_collocated(replicas(), preferred))
            assert all(r.attributes["location_uuid"] != location for r in replicas())
            assert all(not r.attributes.get("decommissioned", False) for r in replicas())
            assert read_table("//tmp/t") == [{"key": "k1", "value": "v1"}, {"key": "k2", "value": "v2"}]
        finally:
            for node, limits in original_limits.items():
                set(f"//sys/cluster_nodes/{node}/@resource_limits_overrides", limits)
            if maintenance_id is not None:
                remove_maintenance("chunk_location", location, id_=maintenance_id)


##################################################################


class TestConsistentChunkReplicaPlacementSnapshotLoading(TestConsistentChunkReplicaPlacementBase):
    ENABLE_MULTIDAEMON = False  # There are component restarts.

    @authors("shakurov")
    def test_after_snapshot_loading_consistency(self):
        self._disable_token_redistribution()

        self._create_table_with_two_consistently_placed_chunks("//tmp/t1")
        chunk_ids = get("//tmp/t1/@chunk_ids")
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        replicas_before = get("#{}/@stored_replicas".format(chunk_ids[0]))

        build_snapshot(cell_id=get("//sys/@cell_id"))

        with Restarter(self.Env, MASTERS_SERVICE):
            pass

        wait(lambda: self._are_chunks_collocated(chunk_ids))
        replicas_after = get("#{}/@stored_replicas".format(chunk_ids[0]))

        assert self._are_chunk_replicas_collocated(replicas_before, replicas_after)


##################################################################


class TestConsistentChunkReplicaPlacementLeaderSwitch(TestConsistentChunkReplicaPlacementBase):
    ENABLE_MULTIDAEMON = False  # There are component restarts.

    @authors("shakurov")
    def test_leader_switch_consistency(self):
        self._disable_token_redistribution()

        self._create_table_with_two_consistently_placed_chunks("//tmp/t1")
        chunk_ids = get("//tmp/t1/@chunk_ids")
        wait(lambda: self._are_chunks_collocated(chunk_ids))

        replicas_before = get("#{}/@stored_replicas".format(chunk_ids[0]))

        old_leader_rpc_address = get_active_primary_master_leader_address(self)
        new_leader_rpc_address = get_active_primary_master_follower_address(self)
        cell_id = get("//sys/@cell_id")
        switch_leader(cell_id, new_leader_rpc_address)
        wait(lambda: is_active_primary_master_leader(new_leader_rpc_address))
        wait(lambda: is_active_primary_master_follower(old_leader_rpc_address))

        wait(lambda: self._are_chunks_collocated(chunk_ids))
        replicas_after = get("#{}/@stored_replicas".format(chunk_ids[0]))

        assert self._are_chunk_replicas_collocated(replicas_before, replicas_after)


##################################################################


class TestChunkWeightStatisticsHistogram(YTEnvSetup):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_MASTERS = 1
    NUM_NODES = 3

    def _validate_chunk_weight_statistic_histograms(self, histogram_name, attribute_name):
        chunk_ids = get("//tmp/t/@chunk_ids")

        bounds = [1, 2, 4, 8, 16, 32, 64, 125, 250, 500]
        for i in range(0, 28):
            bounds.append(bounds[i] * 1000)

        def find_correct_bucket(bounds, value):
            if value <= bounds[0]:
                return 0

            for i in range(1, len(bounds)):
                if bounds[i - 1] < value <= bounds[i]:
                    return i

            return len(bounds)

        def validate_histogram(histogram_name, attribute_name, bounds, chunk_ids):
            result = []
            for i in range(0, 39):
                result.append(0)

            for chunk_id in chunk_ids:
                value = get("#{0}/@{1}".format(chunk_id, attribute_name))
                result[find_correct_bucket(bounds, value)] += 1

            master_address = ls("//sys/primary_masters")[0]
            profiler = profiler_factory().at_primary_master(master_address)
            histogram = profiler.histogram("chunk_server/histograms/" + histogram_name)

            histogram_bins = histogram.get_bins()
            for i in range(0, 39):
                assert int(histogram_bins[i]['count']) == result[i]

        validate_histogram(histogram_name, attribute_name, bounds, chunk_ids)

    def _check_chunk_weight_statistics_snapshot(self):
        create("table", "//tmp/t")
        value1 = ""
        for i in range(0, 1000):
            value1 += "a"
        value2 = ""
        for i in range(0, 500):
            value2 += "a"
        value3 = ""
        for i in range(0, 50):
            value3 += "a"

        write_table("<append=%true>//tmp/t", {"a": "b"})
        write_table("<append=%true>//tmp/t", {"a": value1})
        write_table("<append=%true>//tmp/t", {"a": value2})
        write_table("<append=%true>//tmp/t", {"a": value3})
        write_table("<append=%true>//tmp/t", {"a": "c"})
        write_table("<append=%true>//tmp/t", {"a": "d"})
        write_table("<append=%true>//tmp/t", {"a": "e"})

        yield

        sleep(10)

        self._validate_chunk_weight_statistic_histograms("chunk_row_count_histogram", "row_count")
        self._validate_chunk_weight_statistic_histograms("chunk_compressed_data_size_histogram", "compressed_data_size")
        self._validate_chunk_weight_statistic_histograms("chunk_uncompressed_data_size_histogram", "uncompressed_data_size")
        self._validate_chunk_weight_statistic_histograms("chunk_data_weight_histogram", "data_weight")

    @authors("h0pless")
    def test_chunk_weight_statistics_histogram(self):
        create("table", "//tmp/t")
        value1 = ""
        for i in range(0, 1000):
            value1 += "a"
        value2 = ""
        for i in range(0, 500):
            value2 += "a"
        value3 = ""
        for i in range(0, 50):
            value3 += "a"

        write_table("<append=%true>//tmp/t", {"a": "b"})
        write_table("<append=%true>//tmp/t", {"a": value1})
        write_table("<append=%true>//tmp/t", {"a": value2})
        write_table("<append=%true>//tmp/t", {"a": value3})
        write_table("<append=%true>//tmp/t", {"a": "c"})
        write_table("<append=%true>//tmp/t", {"a": "d"})
        write_table("<append=%true>//tmp/t", {"a": "e"})

        sleep(10)

        self._validate_chunk_weight_statistic_histograms("chunk_row_count_histogram", "row_count")
        self._validate_chunk_weight_statistic_histograms("chunk_compressed_data_size_histogram", "compressed_data_size")
        self._validate_chunk_weight_statistic_histograms("chunk_uncompressed_data_size_histogram", "uncompressed_data_size")
        self._validate_chunk_weight_statistic_histograms("chunk_data_weight_histogram", "data_weight")

    @authors("h0pless")
    def test_chunk_weight_statistics_histogram_snapshots(self):

        checker_state = iter(self._check_chunk_weight_statistics_snapshot())

        next(checker_state)

        build_snapshot(cell_id=get("//sys/@cell_id"))

        with Restarter(self.Env, MASTERS_SERVICE):
            pass

        with pytest.raises(StopIteration):
            next(checker_state)

    def teardown_method(self, method):
        leader_address = get_active_primary_master_leader_address(self)
        orchid_path = f"//sys/primary_masters/{leader_address}/orchid/chunk_manager/verbosely_logged_chunks"
        for chunk_id in get(orchid_path, default=[]):
            set(f"#{chunk_id}/@enable_verbose_logging", False)
        super().teardown_method(method)

    def _get_verbose_logging_chunk_count(self):
        leader_address = get_active_primary_master_leader_address(self)
        profiler = profiler_factory().at_primary_master(leader_address)
        return profiler.gauge("chunk_server/verbosely_logged_chunk_count").get()

    @authors("evanevannnn")
    def test_verbose_chunk_logging_attribute(self):
        set("//sys/@config/chunk_manager/max_verbosely_logged_chunks", 10)

        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        # Default value must be false.
        assert not get(f"#{chunk_id}/@enable_verbose_logging")

        set(f"#{chunk_id}/@enable_verbose_logging", True)
        assert get(f"#{chunk_id}/@enable_verbose_logging")

        set(f"#{chunk_id}/@enable_verbose_logging", False)
        assert not get(f"#{chunk_id}/@enable_verbose_logging")

    @authors("evanevannnn")
    def test_verbose_chunk_logging_limit(self):
        set("//sys/@config/chunk_manager/max_verbosely_logged_chunks", 2)

        chunk_ids = []
        for i in range(3):
            create("table", f"//tmp/t{i}")
            write_table(f"//tmp/t{i}", {"a": "b"})
            chunk_ids.append(get_singular_chunk_id(f"//tmp/t{i}"))

        set(f"#{chunk_ids[0]}/@enable_verbose_logging", True)
        set(f"#{chunk_ids[1]}/@enable_verbose_logging", True)

        with raises_yt_error("Too many chunks with verbose logging enabled"):
            set(f"#{chunk_ids[2]}/@enable_verbose_logging", True)

        # Disabling logging for one chunk should free up a slot.
        set(f"#{chunk_ids[0]}/@enable_verbose_logging", False)
        set(f"#{chunk_ids[2]}/@enable_verbose_logging", True)
        assert get(f"#{chunk_ids[2]}/@enable_verbose_logging")

    @authors("evanevannnn")
    def test_verbose_chunk_logging_superuser_only(self):
        set("//sys/@config/chunk_manager/max_verbosely_logged_chunks", 10)

        create_user("u")

        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        with raises_yt_error("Access denied"):
            set(f"#{chunk_id}/@enable_verbose_logging", True, authenticated_user="u")

        assert not get(f"#{chunk_id}/@enable_verbose_logging")

    @authors("evanevannnn")
    def test_verbose_chunk_logging_cleanup_on_destroy(self):
        set("//sys/@config/chunk_manager/max_verbosely_logged_chunks", 10)

        wait(lambda: self._get_verbose_logging_chunk_count() == 0)

        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        set(f"#{chunk_id}/@enable_verbose_logging", True)
        wait(lambda: self._get_verbose_logging_chunk_count() == 1)

        # Removing the table destroys the chunk and must free its slot.
        remove("//tmp/t")
        gc_collect()
        wait(lambda: self._get_verbose_logging_chunk_count() == 0)

    @authors("evanevannnn")
    def test_verbose_chunk_logging_persistence(self):
        set("//sys/@config/chunk_manager/max_verbosely_logged_chunks", 10)

        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        set(f"#{chunk_id}/@enable_verbose_logging", True)
        assert get(f"#{chunk_id}/@enable_verbose_logging")

        build_snapshot(cell_id=get("//sys/@cell_id"))

        with Restarter(self.Env, MASTERS_SERVICE):
            pass

        assert get(f"#{chunk_id}/@enable_verbose_logging")

    @authors("evanevannnn")
    def test_verbose_chunk_logging_alert(self):
        def has_alert(msg):
            for alert in get("//sys/@master_alerts"):
                if msg in str(alert):
                    return True
            return False

        set("//sys/@config/chunk_manager/max_verbosely_logged_chunks", 10)
        set("//sys/@config/chunk_manager/max_verbose_logging_enabled_duration", 1000)

        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        chunk_id = get_singular_chunk_id("//tmp/t")

        assert not has_alert("Chunk stays in verbose logging set for too long")

        set(f"#{chunk_id}/@enable_verbose_logging", True)

        # The alert must eventually fire once the chunk stays in the set past the threshold.
        wait(lambda: has_alert("Chunk stays in verbose logging set for too long"))

        # Disabling logging must clear the alert (the alert source is self-clearing).
        set(f"#{chunk_id}/@enable_verbose_logging", False)
        wait(lambda: not has_alert("Chunk stays in verbose logging set for too long"))


##################################################################


class TestChunkCreationThrottler(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 3
    NUM_SCHEDULERS = 1

    @authors("h0pless")
    def test_per_user_bytes_throttler_root(self):
        with raises_yt_error("Cannot set"):
            set("//sys/users/root/@chunk_service_request_bytes_throttler", {"limit": 1337})

    @authors("h0pless")
    @with_additional_threads
    def test_per_user_bytes_throttler_profiling(self):
        user_name = "GregorzBrzeczyszczykiewicz"
        create_user(user_name)

        create("table", "//tmp/t")

        set("//sys/@config/chunk_service/enable_per_user_request_bytes_throttling", True)
        set(f"//sys/users/{user_name}/@chunk_service_request_bytes_throttler", {"limit": 300})
        sleep(1)

        master_address = ls("//sys/primary_masters")[0]
        profiler = profiler_factory().at_primary_master(master_address)
        value_counter = profiler.counter("chunk_service/bytes_throttler/value", tags={"user": user_name, "method": "create_chunk"})

        def wait_for_counter_to_change():
            wait(lambda: value_counter.get() > 0, ignore_exceptions=True)

        checker = self.submit_additional_task(wait_for_counter_to_change)

        write_table("//tmp/t", {"place": "gmina Grzmiszczoslawice"}, timeout=20, authenticated_user=user_name)
        write_table("//tmp/t", {"place": "powiat lekolody"}, timeout=20, authenticated_user=user_name)

        checker.result()


##################################################################


class TestChunkServerCypressIntegration(YTEnvSetup):
    ENABLE_MULTIDAEMON = True

    @authors("danilalexeev")
    def test_filtered_virtual_map_mutating_attribute_request(self):
        # Create lost chunk on purpose
        create("table", "//tmp/t", attributes={"replication_factor": 1})
        write_table("//tmp/t", {"a": "b"}, table_writer={"upload_replication_factor": 8})
        chunk_id = get_singular_chunk_id("//tmp/t")
        node = get(f"#{chunk_id}/@stored_replicas")[0]
        set_node_banned(node, True)
        wait(lambda: chunk_id in get("//sys/lost_chunks"))

        with raises_yt_error("Mutating requests through filtered virtual maps are forbidden"):
            set(f"//sys/lost_chunks/{chunk_id}/@a", "a")

        # Should not raise
        set(f"//sys/chunks/{chunk_id}/@a", "a")
        assert get(f"//sys/chunks/{chunk_id}/@a") == "a"


##################################################################


class TestChunkRefreshQueueWaitTime(YTEnvSetup):
    ENABLE_MULTIDAEMON = False
    NUM_MASTERS = 1
    NUM_NODES = 3

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "chunk_manager": {
            "chunk_refresh_period": 100,
            "chunk_refresh_delay": 0,
        }
    }

    def _get_master_profiler(self):
        return profiler_factory().at_primary_master(ls("//sys/primary_masters")[0])

    @authors("aleksandra-zh")
    def test_refresh_queue_wait_time_counter(self):
        profiler = self._get_master_profiler()
        blob_gauge = profiler.gauge("chunk_server/blob_refresh_queue_wait_time")

        # Disable refresh so the chunk sits in the queue long enough for us to observe wait time.
        set("//sys/@config/chunk_manager/enable_chunk_refresh", False)

        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        wait(lambda: get_singular_chunk_id("//tmp/t") is not None)

        sleep(0.5)

        set("//sys/@config/chunk_manager/enable_chunk_refresh", True)

        # The blob gauge must report a nonzero wait time once the chunk is dequeued.
        wait(lambda: blob_gauge.get() is not None and blob_gauge.get() > 0)
