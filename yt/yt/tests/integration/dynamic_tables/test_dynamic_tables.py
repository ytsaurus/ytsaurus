from yt_env_setup import (
    parametrize_external,
    Restarter,
    MASTERS_SERVICE,
    is_asan_build,
    with_portals_dir,
)

from yt_dynamic_tables_base import DynamicTablesBase

from yt_helpers import profiler_factory

from yt_sequoia_helpers import not_implemented_in_sequoia

from yt_commands import (
    authors, wait, create, ls, get, set, copy,
    move, remove, link,
    exists, create_account, create_user, make_ace,
    create_tablet_cell_bundle, remove_tablet_cell_bundle,
    create_area, remove_area, create_tablet_cell, remove_tablet_cell,
    execute_command, get_active_primary_master_leader_address,
    start_transaction, abort_transaction, commit_transaction, lock, insert_rows,
    select_rows, lookup_rows, trim_rows, alter_table, read_table, write_table,
    mount_table, unmount_table, freeze_table, unfreeze_table, reshard_table,
    remount_table, generate_timestamp, wait_for_tablet_state, wait_for_cells,
    get_tablet_infos, get_table_pivot_keys, get_tablet_leader_address,
    sync_create_cells, sync_mount_table, sync_unmount_table, sync_freeze_table,
    sync_unfreeze_table, sync_reshard_table, sync_flush_table, sync_compact_table,
    sync_remove_tablet_cells, set_node_decommissioned, create_dynamic_table, build_snapshot, get_driver,
    AsyncLastCommittedTimestamp, create_domestic_medium, raises_yt_error, get_tablet_errors,
    suspend_tablet_cells, resume_tablet_cells, update_nodes_dynamic_config, externalize,
    set_node_banned, decommission_node, recommission_node, disable_tablet_cells_on_node, enable_tablet_cells_on_node,
    check_cluster_liveness)

from yt_type_helpers import make_schema, optional_type
import yt_error_codes

from yt.environment.helpers import assert_items_equal
from yt.common import YtError, WaitFailed, update, update_inplace
import yt.yson as yson

import pytest
from flaky import flaky
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
import time
import random
import string
import builtins
from random import shuffle, randrange

##################################################################


class WriteAceRemoved:
    def __init__(self, path):
        self._path = path

    def __enter__(self):
        acl = get(self._path + "/@acl")
        self._aces = [ace for ace in acl if "write" in ace["permissions"]]
        acl = [ace for ace in acl if "write" not in ace["permissions"]]
        set(self._path + "/@acl", acl)

    def __exit__(self, exc_type, exc_val, exc_tb):
        acl = get(self._path + "/@acl")
        set(self._path + "/@acl", acl + self._aces)
        return False


##################################################################


class DynamicTablesSingleCellBase(DynamicTablesBase):
    NUM_TEST_PARTITIONS = 8

    DELTA_NODE_CONFIG = {
        "resource_limits": {
            "cpu_per_tablet_slot": 1.0,
            "memory_limits": {
                "lookup_rows_cache": {
                    "type": "static",
                    "value": 1 * 1024 * 1024
                }
            },
        },
        "tablet_node": {
            "changelogs": {
                "writer": {
                    "validate_erasure_coding": True
                }
            }
        }
    }

    @authors("babenko")
    def test_barrier_timestamp(self):
        sync_create_cells(1)
        self._create_ordered_table("//tmp/t")
        sync_mount_table("//tmp/t")
        ts = generate_timestamp()
        wait(lambda: get_tablet_infos("//tmp/t", [0])["tablets"][0]["barrier_timestamp"] >= ts)

    @authors("babenko")
    def test_follower_start(self):
        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 2}})
        sync_create_cells(1, tablet_cell_bundle="b")
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        sync_mount_table("//tmp/t")

        for i in range(0, 10):
            rows = [{"key": i, "value": "test"}]
            keys = [{"key": i}]
            insert_rows("//tmp/t", rows)
            assert lookup_rows("//tmp/t", keys) == rows

    def _check_cell_stable(self, cell_id):

        addresses = [peer["address"] for peer in get("#" + cell_id + "/@peers")]

        sensors = [
            profiler_factory().at_node(address).counter("hydra/restart_count", tags={"cell_id": cell_id})
            for address in addresses
        ]

        time.sleep(10.0)

        counts = []
        for sensor in sensors:
            counts.append(sensor.get_delta())

        time.sleep(10.0)

        for i, sensor in enumerate(sensors):
            assert sensor.get_delta() == counts[i]

    @authors("gritukan")
    @pytest.mark.parametrize("decommission_through_extra_peers", [False, True])
    def test_follower_catchup(self, decommission_through_extra_peers):
        set(
            "//sys/@config/tablet_manager/decommission_through_extra_peers",
            decommission_through_extra_peers,
        )
        set("//sys/@config/tablet_manager/extra_peer_drop_delay", 2000)

        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 2}})
        sync_create_cells(1, tablet_cell_bundle="b")
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        sync_mount_table("//tmp/t")

        cell_id = ls("//sys/tablet_cells")[0]
        peers = get("#" + cell_id + "/@peers")
        follower_address = list(x["address"] for x in peers if x["state"] == "following")[0]

        set_node_decommissioned(follower_address, True)
        wait_for_cells([cell_id], decommissioned_addresses=[follower_address])

        for i in range(0, 10):
            rows = [{"key": i, "value": "test"}]
            keys = [{"key": i}]
            insert_rows("//tmp/t", rows)
            assert lookup_rows("//tmp/t", keys) == rows

    @authors("gritukan")
    @pytest.mark.parametrize("decommission_through_extra_peers", [False, True])
    def test_run_reassign_leader(self, decommission_through_extra_peers):
        set(
            "//sys/@config/tablet_manager/decommission_through_extra_peers",
            decommission_through_extra_peers,
        )
        set("//sys/@config/tablet_manager/extra_peer_drop_delay", 2000)

        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 2}})
        sync_create_cells(1, tablet_cell_bundle="b")
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        sync_mount_table("//tmp/t")

        rows = [{"key": 1, "value": "2"}]
        keys = [{"key": 1}]
        insert_rows("//tmp/t", rows)

        cell_id = ls("//sys/tablet_cells")[0]
        peers = get("#" + cell_id + "/@peers")
        leader_address = list(x["address"] for x in peers if x["state"] == "leading")[0]
        follower_address = list(x["address"] for x in peers if x["state"] == "following")[0]

        set_node_decommissioned(leader_address, True)
        wait_for_cells([cell_id], decommissioned_addresses=[leader_address])

        assert get("#" + cell_id + "/@health") == "good"
        peers = get("#" + cell_id + "/@peers")
        leaders = list(x["address"] for x in peers if x["state"] == "leading")
        assert len(leaders) == 1
        assert leaders[0] == follower_address

        assert lookup_rows("//tmp/t", keys) == rows

    @authors("capone212")
    def test_decommission_through_extra_peers_preload(self):
        set(
            "//sys/@config/tablet_manager/decommission_through_extra_peers",
            True,
        )
        set("//sys/@config/tablet_manager/extra_peer_drop_delay", 2000)

        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 1}})
        sync_create_cells(1, tablet_cell_bundle="b")
        self._create_sorted_table(
            "//tmp/t",
            tablet_cell_bundle="b",
            in_memory_mode="uncompressed")

        set("//tmp/t/@mount_config/testing", {
            "simulated_tablet_snapshot_delay": 1000,
            "simulated_store_preload_delay": 3000,
        })

        sync_mount_table("//tmp/t")

        rows = [{"key": 1, "value": "2"}]
        keys = [{"key": 1}]
        insert_rows("//tmp/t", rows)

        many_rows = [{"key": i, "value": str(i)} for i in range(4, 300, 2)]
        insert_rows("//tmp/t", many_rows)
        sync_flush_table("//tmp/t")
        wait(lambda: get("//tmp/t/@preload_state") == "complete")

        cell_id = ls("//sys/tablet_cells")[0]
        peers = get("#" + cell_id + "/@peers")
        leader_address = list(x["address"] for x in peers if x["state"] == "leading")[0]

        set_node_decommissioned(leader_address, True)
        wait_for_cells([cell_id], decommissioned_addresses=[leader_address])

        assert get("#" + cell_id + "/@health") == "good"
        peers = get("#" + cell_id + "/@peers")
        leaders = list(x["address"] for x in peers if x["state"] == "leading")
        assert len(leaders) == 1
        assert leaders[0] != leader_address
        assert get("#{}/@total_statistics/preload_completed_store_count".format(cell_id)) != 0
        assert get("//sys/cluster_nodes/{0}/orchid/tablet_cells/{1}/config_version".format(leaders[0], cell_id))
        assert lookup_rows("//tmp/t", keys) == rows

    @authors("ifsmirnov")
    def DISABLED_test_decommission_through_extra_peers_limited_preload_wait(self):
        set(
            "//sys/@config/tablet_manager/decommission_through_extra_peers",
            True,
        )

        cell_id = sync_create_cells(1)[0]
        self._create_sorted_table("//tmp/t", in_memory_mode="uncompressed")
        sync_mount_table("//tmp/t")

        rows = [{"key": 1, "value": "2"}]
        insert_rows("//tmp/t", rows)
        sync_freeze_table("//tmp/t")

        update_nodes_dynamic_config({
            "resource_limits": {
                "tablet_static": {
                    "value": 0,
                    "type": "static",
                }
            }
        })
        for node in ls("//sys/cluster_nodes"):
            wait(
                lambda: get(f"//sys/cluster_nodes/{node}/orchid/node_resource_manager/memory_limit_per_category/tablet_static") == 0)

        # Memory limits are updated asynchronously and there is no way do detect
        # if there are applied from the observable state.
        time.sleep(1)

        leader_address = get("//tmp/t/@tablets/0/cell_leader_address")
        set_node_decommissioned(leader_address, True)
        wait(lambda: len(get(f"#{cell_id}/@peers")) == 2)

        time.sleep(5)
        peers = get(f"#{cell_id}/@peers")
        assert len(peers) == 2
        assert peers[0]["address"] == leader_address
        assert peers[0]["state"] == "leading"

        set("//sys/@config/tablet_manager/max_preload_wait_time_before_leader_switch", 1000)
        wait(lambda: len(get(f"#{cell_id}/@peers")) == 1)
        assert get(f"#{cell_id}/@peers/0/address") != leader_address
        assert get("//tmp/t/@preload_state") != "complete"

    @authors("gritukan")
    @pytest.mark.parametrize("decommission_through_extra_peers", [False, True])
    def test_run_reassign_all_peers(self, decommission_through_extra_peers):
        set(
            "//sys/@config/tablet_manager/decommission_through_extra_peers",
            decommission_through_extra_peers,
        )
        set("//sys/@config/tablet_manager/extra_peer_drop_delay", 2000)

        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 2}})
        sync_create_cells(1, tablet_cell_bundle="b")
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        sync_mount_table("//tmp/t")

        rows = [{"key": 1, "value": "2"}]
        keys = [{"key": 1}]
        insert_rows("//tmp/t", rows)

        cell_id = ls("//sys/tablet_cells")[0]

        addresses = self._decommission_all_peers(cell_id)
        wait_for_cells([cell_id], decommissioned_addresses=addresses)

        assert lookup_rows("//tmp/t", keys) == rows

    @authors("babenko")
    @pytest.mark.parametrize("peer_count", [1, 2])
    def test_recover_after_prerequisite_failure(self, peer_count):
        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": peer_count}})
        sync_create_cells(1, tablet_cell_bundle="b")
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": 1, "value": "1"}])

        cell_id = get("//tmp/t/@tablets/0/cell_id")
        tx_id = get("#{}/@prerequisite_transaction_id".format(cell_id))
        old_config_version = get("#{}/@config_version".format(cell_id))

        abort_transaction(tx_id)

        def check_config_version():
            new_config_version = get("#{}/@config_version".format(cell_id))
            return new_config_version > old_config_version

        wait(check_config_version)

        wait_for_cells([cell_id])

        def check_insert():
            try:
                insert_rows("//tmp/t", [{"key": 2, "value": "2"}])
                return True
            except YtError:
                return False

        wait(check_insert)

        assert select_rows("* from [//tmp/t]") == [
            {"key": 1, "value": "1"},
            {"key": 2, "value": "2"},
        ]

    @authors("gritukan")
    def test_decommission_through_extra_peers(self):
        set("//sys/@config/tablet_manager/decommission_through_extra_peers", True)
        set(
            "//sys/@config/tablet_manager/decommissioned_leader_reassignment_timeout",
            7000,
        )
        set("//sys/@config/tablet_manager/extra_peer_drop_delay", 15000)

        # Check that client-side chunk seal is used during all the reconfigurations.
        set("//sys/@config/chunk_manager/enable_chunk_sealer", False)

        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 1}})
        sync_create_cells(1, tablet_cell_bundle="b")
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        sync_mount_table("//tmp/t")

        first_rows = [{"key": i, "value": str(i + 5)} for i in range(5)]
        first_keys = [{"key": i} for i in range(5)]
        insert_rows("//tmp/t", first_rows)

        def _get_peers():
            return get("#" + cell_id + "/@peers")

        cell_id = ls("//sys/tablet_cells")[0]
        first_peer_address = _get_peers()[0]["address"]

        set_node_decommissioned(first_peer_address, True)
        wait(lambda: len(_get_peers()) == 2 and _get_peers()[1]["state"] == "following")
        second_peer_address = _get_peers()[1]["address"]
        wait(lambda: len(_get_peers()) == 2 and _get_peers()[1]["state"] == "leading")
        time.sleep(5)
        assert len(_get_peers()) == 2 and _get_peers()[1]["state"] == "leading"
        wait(lambda: len(_get_peers()) == 1)
        assert _get_peers()[0]["address"] == second_peer_address
        wait(lambda: _get_peers()[0]["state"] == "leading")
        wait_for_cells([cell_id], decommissioned_addresses=[first_peer_address])

        if get("//sys/@config/tablet_manager/abandon_leader_lease_during_recovery"):
            assert (
                get(
                    "//sys/cluster_nodes/{}/orchid/tablet_cells/{}/hydra/grace_delay_status".format(
                        second_peer_address, cell_id
                    )
                )
                == "previous_lease_abandoned"
            )

        assert lookup_rows("//tmp/t", first_keys) == first_rows

    @authors("gritukan")
    def test_decommission_interrupted(self):
        set("//sys/@config/tablet_manager/decommission_through_extra_peers", True)
        set(
            "//sys/@config/tablet_manager/decommissioned_leader_reassignment_timeout",
            7000,
        )
        set("//sys/@config/tablet_manager/extra_peer_drop_delay", 2000)

        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 1}})
        sync_create_cells(1, tablet_cell_bundle="b")
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        sync_mount_table("//tmp/t")

        first_rows = [{"key": i, "value": str(i + 5)} for i in range(5)]
        first_keys = [{"key": i} for i in range(5)]
        insert_rows("//tmp/t", first_rows)

        def _get_peers():
            return get("#" + cell_id + "/@peers")

        cell_id = ls("//sys/tablet_cells")[0]
        first_peer_address = _get_peers()[0]["address"]

        set_node_decommissioned(first_peer_address, True)
        wait(lambda: len(_get_peers()) == 2 and _get_peers()[1]["state"] == "following")

        set_node_decommissioned(first_peer_address, False)
        wait(lambda: len(_get_peers()) == 1)
        assert _get_peers()[0]["address"] == first_peer_address

        wait_for_cells([cell_id], decommissioned_addresses=["non_existent_address"])

        assert lookup_rows("//tmp/t", first_keys) == first_rows

    @authors("gritukan")
    def test_follower_decommissioned_during_decommission(self):
        set("//sys/@config/tablet_manager/decommission_through_extra_peers", True)
        set("//sys/@config/tablet_manager/decommissioned_leader_reassignment_timeout", 5000)
        set("//sys/@config/tablet_manager/extra_peer_drop_delay", 5000)

        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 1}})
        sync_create_cells(1, tablet_cell_bundle="b")
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        sync_mount_table("//tmp/t")

        first_rows = [{"key": i, "value": str(i + 5)} for i in range(5)]
        first_keys = [{"key": i} for i in range(5)]
        insert_rows("//tmp/t", first_rows)

        def _get_peers():
            return get("#" + cell_id + "/@peers")

        cell_id = ls("//sys/tablet_cells")[0]
        first_peer_address = _get_peers()[0]["address"]

        set_node_decommissioned(first_peer_address, True)
        wait(lambda: len(_get_peers()) == 2 and _get_peers()[1]["state"] == "following")
        second_peer_address = _get_peers()[1]["address"]

        set_node_decommissioned(second_peer_address, True)

        def _has_single_replacement_peer():
            peers = _get_peers()
            if len(peers) != 1:
                return False
            address = peers[0].get("address")
            return address is not None and address not in (first_peer_address, second_peer_address)

        wait(_has_single_replacement_peer)

        wait_for_cells(
            [cell_id],
            decommissioned_addresses=[first_peer_address, second_peer_address],
        )

        assert lookup_rows("//tmp/t", first_keys) == first_rows

    @authors("gritukan")
    def test_dynamic_peer_count(self):
        # We don't want decommission to interfere with manual peer count changes.
        set(
            "//sys/@config/tablet_manager/decommission_through_extra_peers",
            False,
        )

        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 1}})
        sync_create_cells(1, tablet_cell_bundle="b")
        cell_id = ls("//sys/tablet_cells")[0]

        def _get_peers():
            return get("#" + cell_id + "/@peers")

        assert len(_get_peers()) == 1
        first_peer_address = _get_peers()[0]["address"]

        wait_for_cells([cell_id])

        set("//sys/tablet_cells/{}/@peer_count".format(cell_id), 2)

        with raises_yt_error("Peer count for cell"):
            set("//sys/tablet_cells/{}/@peer_count".format(cell_id), 1)

        wait_for_cells([cell_id])

        assert len(_get_peers()) == 2
        second_peer_address = _get_peers()[1]["address"]
        assert first_peer_address != second_peer_address

        self._check_cell_stable(cell_id)

        set_node_decommissioned(first_peer_address, True)
        wait_for_cells([cell_id], decommissioned_addresses=[first_peer_address])

        assert len(_get_peers()) == 2
        assert _get_peers()[1]["address"] == second_peer_address

        remove("//sys/tablet_cells/{}/@peer_count".format(cell_id))

        wait_for_cells([cell_id])

        assert len(_get_peers()) == 1
        assert _get_peers()[0]["address"] == second_peer_address

        self._check_cell_stable(cell_id)

    @authors("ifsmirnov")
    def test_leader_smoothing(self):
        set("//sys/@config/tablet_manager/peer_revocation_timeout", 3000)
        set("//sys/@config/tablet_manager/leader_reassignment_timeout", 2000)

        nodes = ls("//sys/cluster_nodes")
        assert len(nodes) >= 6

        # Pick 4 nodes for the bundle and 1 extra node for later.
        tagged_nodes = nodes[:4]
        extra_node = nodes[4]

        for node in tagged_nodes:
            set(f"//sys/cluster_nodes/{node}/@user_tags", ["smoothing"])

        # Create bundle with peer_count=2 and node_tag_filter.
        create_tablet_cell_bundle("b", attributes={
            "options": {"peer_count": 2},
            "node_tag_filter": "smoothing",
        })

        # Set slot count to 6 on each node via dynamic config.
        # 4 nodes * 6 slots = 24 slots, peer_count=2 => 12 cells to fill all slots.
        update_nodes_dynamic_config({"slots": 6}, path="tablet_node", replace=True)

        cell_count = 12
        cell_ids = sync_create_cells(cell_count, tablet_cell_bundle="b")

        set("//sys/@config/tablet_manager/tablet_cell_balancer/enable_leader_smoothing", True)

        def _get_leader_counts():
            """Returns a dict: node_address -> number of leaders on that node."""
            nodes = ls("//sys/tablet_nodes", attributes=["tablet_slots"], verbose=False)
            return {
                str(node): sum(1 for slot in node.attributes.get("tablet_slots", []) if slot.get("state") == "leading")
                for node in nodes
            }

        def _is_balanced(expected_nodes):
            counts = _get_leader_counts()
            # Only count leaders on expected nodes.
            counts = {n: c for n, c in counts.items() if n in expected_nodes}
            if not counts:
                return False
            max_count = max(counts.values())
            min_count = min(counts.values())
            return min_count >= cell_count // len(expected_nodes) and \
                max_count <= (cell_count + len(expected_nodes) - 1) // len(expected_nodes)

        # Wait until leaders are balanced across the 4 tagged nodes.
        wait(lambda: _is_balanced(builtins.set(tagged_nodes)))

        # Now ban one of the nodes and add the tag to a new node.
        banned_node = tagged_nodes[0]
        set_node_banned(banned_node, True)

        set(f"//sys/cluster_nodes/{extra_node}/@user_tags", ["smoothing"])
        new_tagged_nodes = tagged_nodes[1:] + [extra_node]

        # Wait for cells to recover after ban.
        wait_for_cells(cell_ids)

        # Wait until leaders are balanced across the new set of 4 nodes.
        wait(lambda: _is_balanced(builtins.set(new_tagged_nodes)))

    @authors("savrus")
    def test_tablet_cell_health_status(self):
        cell_id = sync_create_cells(1)[0]
        wait(lambda: get("#{0}/@health".format(cell_id)) == "good")

    @authors("akozhikhov")
    def test_tablet_cell_local_health(self):
        cell_id = sync_create_cells(1)[0]
        wait(lambda: get("#{0}/@local_health".format(cell_id)) == "good")

    @authors("ifsmirnov")
    def test_distributed_commit(self):
        cell_count = 5
        sync_create_cells(cell_count)
        cell_ids = ls("//sys/tablet_cells")
        self._create_sorted_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[]] + [[i * 100] for i in range(cell_count - 1)])
        for i in range(len(cell_ids)):
            mount_table(
                "//tmp/t",
                first_tablet_index=i,
                last_tablet_index=i,
                cell_id=cell_ids[i],
            )
        wait_for_tablet_state("//tmp/t", "mounted")
        rows = [{"key": i * 100 - j, "value": "payload" + str(i)} for i in range(cell_count) for j in range(10)]
        insert_rows("//tmp/t", rows)
        actual = select_rows("* from [//tmp/t]")
        assert_items_equal(actual, rows)

    @authors("ifsmirnov")
    def test_update_only_key_columns(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        with raises_yt_error("At least one non-key column must be specified"):
            insert_rows("//tmp/t", [{"key": 1}], update=True)

        assert len(select_rows("* from [//tmp/t]")) == 0

        insert_rows("//tmp/t", [{"key": 1, "value": "x"}])
        with raises_yt_error("At least one non-key column must be specified"):
            insert_rows("//tmp/t", [{"key": 1}], update=True)

        assert len(select_rows("* from [//tmp/t]")) == 1

    @authors("kiselyovp")
    def test_get_table_pivot_keys(self):
        create("file", "//tmp/f")
        with raises_yt_error(".* method is not supported"):
            get_table_pivot_keys("//tmp/f")

        create("table", "//tmp/t")
        write_table("//tmp/t", {"a": "b"})
        with raises_yt_error(".* is not dynamic"):
            get_table_pivot_keys("//tmp/t")
        remove("//tmp/t")

        sync_create_cells(1)
        self._create_ordered_table("//tmp/t")
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1, "value": "abacaba"}])
        with raises_yt_error("Table .* is not sorted"):
            get_table_pivot_keys("//tmp/t")
        remove("//tmp/t")

        self._create_sorted_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [100], [200], [300]])
        assert get_table_pivot_keys("//tmp/t") == [
            {},
            {"key": 100},
            {"key": 200},
            {"key": 300},
        ]
        assert get_table_pivot_keys("//tmp/t", represent_key_as_list=True) == [
            [],
            [100],
            [200],
            [300],
        ]

        remove("//tmp/t")

        create_dynamic_table(
            "//tmp/t",
            schema=[
                {
                    "name": "key1",
                    "type_v3": optional_type("int64"),
                    "sort_order": "ascending",
                },
                {"name": "key2", "type": "string", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
        )
        sync_reshard_table("//tmp/t", [[], [100, "lol"], [200], [300, "abacaba"]])
        assert get_table_pivot_keys("//tmp/t") == [
            {},
            {"key1": 100, "key2": "lol"},
            {"key1": 200},
            {"key1": 300, "key2": "abacaba"},
        ]
        assert get_table_pivot_keys("//tmp/t", represent_key_as_list=True) == [
            [],
            [100, "lol"],
            [200],
            [300, "abacaba"],
        ]

    @authors("akozhikhov")
    @pytest.mark.ignore_in_opensource_ci
    def test_override_profiling_mode_attribute(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        table_profiling = self._get_table_profiling("//tmp/t")

        def _check(expected_tags, missing_tags=None):
            insert_rows("//tmp/t", [{"key": 0, "value": "0"}])
            if not table_profiling.has_projections_with_tags("commit/row_count", expected_tags):
                return False
            if missing_tags is not None and \
                    table_profiling.has_projections_with_tags("commit/row_count", missing_tags):
                return False
            return True

        wait(lambda: _check({"table_path": "//tmp/t"}), sleep_backoff=0.1)

        set("//sys/@config/tablet_manager/dynamic_table_profiling_mode", "tag")
        set("//tmp/t/@profiling_tag", "custom_tag")
        remount_table("//tmp/t")
        wait(lambda: _check({"table_tag": "custom_tag"}, {"table_path": "//tmp/t"}), sleep_backoff=0.1)

        update_nodes_dynamic_config({"profiling_tag_export_mode": "both"}, path="tablet_node")
        wait(lambda: _check({"table_tag": "custom_tag", "table_path": "tag:custom_tag"}), sleep_backoff=0.1)

        update_nodes_dynamic_config({"profiling_tag_export_mode": "table_path"}, path="tablet_node")
        wait(lambda: _check({"table_path": "tag:custom_tag"}, {"table_tag": "custom_tag"}), sleep_backoff=0.1)

        set("//tmp/t/@profiling_mode", "path")
        remount_table("//tmp/t")
        wait(lambda: _check({"table_path": "//tmp/t"}, {"table_tag": "custom_tag"}), sleep_backoff=0.1)

    @authors("akozhikhov")
    def test_simple_profiling_mode_inheritance(self):
        sync_create_cells(1)

        set("//tmp/@profiling_mode", "path")
        set("//tmp/@profiling_tag", "tag")

        self._create_sorted_table("//tmp/t1")
        create("table", "//tmp/t2")
        create("document", "//tmp/d")
        create("file", "//tmp/f")

        assert get("//tmp/t1/@profiling_mode") == "path"
        assert get("//tmp/t1/@profiling_tag") == "tag"
        assert get("//tmp/t2/@profiling_mode") == "path"
        assert get("//tmp/t2/@profiling_tag") == "tag"
        assert not exists("//tmp/d/@profiling_mode")
        assert not exists("//tmp/d/@profiling_tag")
        assert not exists("//tmp/f/@profiling_mode")
        assert not exists("//tmp/f/@profiling_tag")

        set("//tmp/t2/@profiling_mode", "tag")
        assert get("//tmp/t2/@profiling_mode") == "tag"

    @authors("ifsmirnov")
    def test_update_content_revision(self):
        if self.USE_SEQUOIA:
            pytest.skip("YT-29373: Sequoia content revision should be handled separately")
        set("//sys/@config/tablet_manager/update_table_content_revision_on_heartbeat", True)

        sync_create_cells(1)

        attributes = {"external_cell_tag": 11} if self.NUM_SECONDARY_MASTER_CELLS > 1 else {}
        attributes.update({"dynamic_store_auto_flush_period": yson.YsonEntity()})
        self._create_sorted_table("//tmp/t", **attributes)
        sync_mount_table("//tmp/t")

        driver = get_driver(1 if self.NUM_SECONDARY_MASTER_CELLS > 0 else 0)
        table_id = get("//tmp/t/@id")

        for i in range(0, 3):
            # Waiting for all content revision updates to reach the master.
            time.sleep(2)
            old_content_revision_native = get(f"#{table_id}/@content_revision")
            old_content_revision_external = get(f"#{table_id}/@content_revision", driver=driver)
            insert_rows("//tmp/t", [{"key": i, "value": "0"}])
            wait(lambda: get(f"#{table_id}/@content_revision") != old_content_revision_native)
            wait(lambda: get(f"#{table_id}/@content_revision", driver=driver) != old_content_revision_external)

        # Waiting for all content revision updates to reach the master.
        time.sleep(2)

        content_revision_native = get(f"#{table_id}/@content_revision")
        content_revision_external = get(f"#{table_id}/@content_revision", driver=driver)
        time.sleep(3)
        assert get(f"#{table_id}/@content_revision") == content_revision_native
        assert get(f"#{table_id}/@content_revision", driver=driver) == content_revision_external

    @authors("akozhikhov")
    def test_inherited_profiling_mode_without_tag(self):
        sync_create_cells(1)

        set("//tmp/@profiling_mode", "tag")
        self._create_sorted_table("//tmp/t1")
        sync_mount_table("//tmp/t1")

        assert exists("//tmp/t1/@profiling_mode")
        assert not exists("//tmp/t1/@profiling_tag")

    @authors("akozhikhov")
    def test_profiling_mode_inheritance(self):
        sync_create_cells(1)
        set("//tmp/@profiling_mode", "tag")

        self._create_sorted_table("//tmp/t0")
        assert get("//tmp/t0/@profiling_mode") == "tag"
        assert not exists("//tmp/t0/@profiling_tag")

        create("map_node", "//tmp/d", attributes={"profiling_tag": "custom_tag0"})

        self._create_sorted_table("//tmp/d/t0")
        self._create_sorted_table("//tmp/d/t1", profiling_tag="custom_tag1")
        assert get("//tmp/d/t0/@profiling_mode") == "tag" and get("//tmp/d/t1/@profiling_mode") == "tag"
        assert get("//tmp/d/t0/@profiling_tag") == "custom_tag0" and get("//tmp/d/t1/@profiling_tag") == "custom_tag1"
        sync_mount_table("//tmp/d/t0")
        sync_mount_table("//tmp/d/t1")

        def _check(table_profiling, expected_tag, expected_value):
            return table_profiling.has_projections_with_tags("commit/row_count", {expected_tag: expected_value})

        table_profiling0 = self._get_table_profiling("//tmp/d/t0")
        time.sleep(5)
        insert_rows("//tmp/d/t0", [{"key": 0, "value": "0"}])
        wait(lambda: _check(table_profiling0, "table_tag", "custom_tag0"))

        table_profiling1 = self._get_table_profiling("//tmp/d/t1")
        time.sleep(5)
        insert_rows("//tmp/d/t1", [{"key": 0, "value": "0"}])
        wait(lambda: _check(table_profiling1, "table_tag", "custom_tag1"))

    @authors("akozhikhov")
    def test_profiling_mode_under_transaction_simple(self):
        set("//tmp/@profiling_mode", "path")

        tx = start_transaction()
        create("table", "//tmp/t1", tx=tx)
        assert get("//tmp/t1/@profiling_mode", tx=tx) == "path"
        commit_transaction(tx)

        assert get("//tmp/t1/@profiling_mode") == "path"

    @authors("akozhikhov")
    def test_profiling_mode_under_transaction_with_remove(self):
        set("//tmp/@profiling_mode", "path")

        tx = start_transaction()

        create("table", "//tmp/t1", tx=tx)

        assert not exists("//tmp/@profiling_tag", tx=tx)
        set("//tmp/@profiling_tag", "dir_tag", tx=tx)
        assert get("//tmp/@profiling_tag", tx=tx) == "dir_tag"

        assert get("//tmp/t1/@profiling_mode", tx=tx) == "path"
        assert not exists("//tmp/t1/@profiling_tag", tx=tx)

        assert not exists("//tmp/t1/@profiling_tag", tx=tx)
        set("//tmp/t1/@profiling_tag", "custom", tx=tx)
        assert get("//tmp/t1/@profiling_tag", tx=tx) == "custom"

        remove("//tmp/t1/@profiling_mode", tx=tx)
        assert not exists("//tmp/t1/@profiling_mode", tx=tx)

        assert get("//tmp/@profiling_mode", tx=tx) == "path"
        remove("//tmp/@profiling_mode", tx=tx)
        assert not exists("//tmp/@profiling_mode", tx=tx)
        assert get("//tmp/@profiling_mode") == "path"

        commit_transaction(tx)

        assert not exists("//tmp/@profiling_mode")
        assert get("//tmp/@profiling_tag") == "dir_tag"

        assert not exists("//tmp/t1/@profiling_mode")
        assert get("//tmp/t1/@profiling_tag") == "custom"

    @authors("sabdenovch")
    def test_no_column_meta_in_chunk_meta(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t", lookup_cache_rows_per_tablet=50, optimize_for="scan")

        set("//tmp/t/@chunk_writer", {
            "enable_column_meta_in_chunk_meta": True,
            "enable_segment_meta_in_blocks": False,
        })

        sync_mount_table("//tmp/t")

        rows = [{"key": i, "value": f"payload_{i}"} for i in range(10)]
        insert_rows("//tmp/t", rows)
        sync_flush_table("//tmp/t")

        chunk_id = get("//tmp/t/@chunk_ids")[0]
        meta_size_before_migration = get(f"#{chunk_id}/@meta_size")

        set("//tmp/t/@chunk_writer", {
            "enable_column_meta_in_chunk_meta": False,
            "enable_segment_meta_in_blocks": True,
        })

        sync_compact_table("//tmp/t")

        chunk_id = get("//tmp/t/@chunk_ids")[0]
        meta_size_after_migration = get(f"#{chunk_id}/@meta_size")

        assert meta_size_after_migration < meta_size_before_migration, "Expected meta to become smaller"

    @authors("cherepashka")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_non_materialized_computed_columns(self, optimize_for):
        sync_create_cells(1)
        self._create_sorted_table(
            "//tmp/t",
            schema=[
                {"name": "a", "type": "int64", "sort_order": "ascending"},
                {"name": "b", "type": "int64", "sort_order": "ascending"},
                {"name": "c", "type": "int64"},
                {
                    "name": "mul",
                    "type": "int64",
                    "expression": "a * b",
                    "materialized": False,
                },
            ],
            optimize_for=optimize_for,
        )

        sync_mount_table("//tmp/t")

        rows = [{"a": i, "b": -i, "c": i} for i in range(1, 4)]
        insert_rows("//tmp/t", rows)

        # Evaluation of non materializied computed columns is not implemented yet.
        assert lookup_rows("//tmp/t", [{"a": r["a"], "b": r["b"]} for r in rows]) == [{"a": i, "b": -i, "c": i, "mul": yson.YsonEntity()} for i in range(1, 4)]
        assert select_rows("mul from [//tmp/t]") == [{"mul": yson.YsonEntity()} for i in range(1, 4)]

    @authors("dtorilov")
    def test_yt_28005_01(self):
        sync_create_cells(1)

        create_dynamic_table("//tmp/t1", schema=[
            {"name": "k0", "type": "uint64", "sort_order": "ascending", "expression": "farm_hash(k2)"},
            {"name": "k1", "type": "int64", "sort_order": "ascending"},
            {"name": "k2", "type": "int64", "sort_order": "ascending"},
            {"name": "v0", "type": "int64"},
        ])
        sync_mount_table("//tmp/t1")

        create_dynamic_table("//tmp/t2", schema=[
            {"name": "k0", "type": "uint64", "sort_order": "ascending", "expression": "farm_hash(k2)"},
            {"name": "k2", "type": "int64", "sort_order": "ascending"},
            {"name": "k1", "type": "int64", "sort_order": "ascending"},
            {"name": "v0", "type": "int64"},
        ])
        sync_mount_table("//tmp/t2")

        insert_rows("//tmp/t1", [{"k1": 1, "k2": 2, "v0": 42}])
        insert_rows("//tmp/t2", [{"k1": 1, "k2": 2, "v0": 42}])

        rows_t1 = select_rows("* from [//tmp/t1]")
        rows_t2 = select_rows("* from [//tmp/t2]")

        assert len(rows_t1) == 1
        assert len(rows_t2) == 1

        farm_hash_of_2 = yson.YsonUint64(3427386618069609762)
        assert rows_t1[0]["k0"] == farm_hash_of_2
        assert rows_t2[0]["k0"] == farm_hash_of_2

    @authors("sabdenovch")
    def test_validate_reshard_complexity(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": i, "value": str(i)} for i in range(100)])
        sync_unmount_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [50]])

        set("//sys/@config/tablet_manager/max_reshard_complexity", 10)

        alter_table("//tmp/t", schema=(
            [{"name": "key", "type": "int64", "sort_order": "ascending"}]
            + [{"name": f"k_{i}", "type": "int64", "sort_order": "ascending"} for i in range(11)]
            + [{"name": "value", "type": "string"}]
        ))

        with raises_yt_error("Reshard complexity exceeds maximum allowed complexity"):
            sync_reshard_table("//tmp/t", [[], [30], [70]])

        set("//sys/@config/tablet_manager/max_reshard_complexity", 30)
        sync_reshard_table("//tmp/t", [[], [30], [70]])


##################################################################


class TestDynamicTablesSingleCell(DynamicTablesSingleCellBase):
    # TODO(nadya73): Split this test suite.
    ENABLE_MULTIDAEMON = False  # There are components restarts.
    NUM_TEST_PARTITIONS = 16

    DELTA_DRIVER_CONFIG = {"use_uniform_prepare_signatures": True}
    DELTA_NODE_CONFIG = {"cluster_connection": {"use_uniform_prepare_signatures": True}}

    @staticmethod
    def _setup_flush_error(table_path):
        sync_reshard_table(table_path, [[], [33], [66]])
        sync_mount_table(table_path)

        # Decommission all unused nodes to make flush fail due to
        # high replication factor.
        cell = get(f"{table_path}/@tablets/0/cell_id")
        nodes_to_save = builtins.set()
        for peer in get("#" + cell + "/@peers"):
            nodes_to_save.add(peer["address"])

        for node in ls("//sys/cluster_nodes"):
            if node not in nodes_to_save:
                set_node_decommissioned(node, True)

        sync_unmount_table(table_path)
        set(f"{table_path}/@replication_factor", 10)

        sync_mount_table(table_path)
        rows = [{"key": i * 40, "value": str(i)} for i in range(3)]
        insert_rows(table_path, rows)
        unmount_table(table_path)

    @authors("babenko")
    def test_force_unmount_on_remove(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)
        assert self._find_tablet_orchid(address, tablet_id) is not None

        remove("//tmp/t")
        wait(lambda: self._find_tablet_orchid(address, tablet_id) is None)

    @authors("babenko")
    def test_no_copy_mounted(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t1")
        sync_mount_table("//tmp/t1")

        with raises_yt_error("Cannot copy dynamic table"):
            copy("//tmp/t1", "//tmp/t2")

    @authors("savrus", "babenko")
    @pytest.mark.parametrize("freeze", [False, True])
    def test_no_move_mounted(self, freeze):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t1")
        sync_mount_table("//tmp/t1", freeze=freeze)

        with raises_yt_error("Cannot move dynamic table"):
            move("//tmp/t1", "//tmp/t2")

    @authors("babenko")
    def test_move_unmounted(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t1")
        sync_mount_table("//tmp/t1")
        sync_unmount_table("//tmp/t1")

        table_id1 = get("//tmp/t1/@id")
        tablet_id1 = get("//tmp/t1/@tablets/0/tablet_id")
        assert get("#" + tablet_id1 + "/@table_id") == table_id1

        move("//tmp/t1", "//tmp/t2")

        sync_mount_table("//tmp/t2")

        table_id2 = get("//tmp/t2/@id")
        tablet_id2 = get("//tmp/t2/@tablets/0/tablet_id")
        assert get("#" + tablet_id2 + "/@table_id") == table_id2
        assert get("//tmp/t2/@tablets/0/tablet_id") == tablet_id2

    @authors("babenko")
    def test_swap(self):
        self.test_move_unmounted()

        self._create_sorted_table("//tmp/t3")
        sync_mount_table("//tmp/t3")
        sync_unmount_table("//tmp/t3")

        sync_reshard_table("//tmp/t3", [[], [100], [200], [300], [400]])

        sync_mount_table("//tmp/t3")
        sync_unmount_table("//tmp/t3")

        move("//tmp/t3", "//tmp/t1")

        assert self._get_pivot_keys("//tmp/t1") == [[], [100], [200], [300], [400]]

    @authors("babenko")
    def test_move_multiple_rollback(self):
        sync_create_cells(1)

        set("//tmp/x", {})
        self._create_sorted_table("//tmp/x/a")
        self._create_sorted_table("//tmp/x/b")
        sync_mount_table("//tmp/x/a")
        sync_unmount_table("//tmp/x/a")
        sync_mount_table("//tmp/x/b")

        def get_tablet_ids(path):
            return list(x["tablet_id"] for x in get(path + "/@tablets"))

        # NB: Children are moved in lexicographic order
        # //tmp/x/a is fine to move
        # //tmp/x/b is not
        tablet_ids_a = get_tablet_ids("//tmp/x/a")
        tablet_ids_b = get_tablet_ids("//tmp/x/b")

        with raises_yt_error("Cannot move dynamic table"):
            move("//tmp/x", "//tmp/y")

        assert get("//tmp/x/a/@dynamic")
        assert get("//tmp/x/b/@dynamic")
        assert_items_equal(get_tablet_ids("//tmp/x/a"), tablet_ids_a)
        assert_items_equal(get_tablet_ids("//tmp/x/b"), tablet_ids_b)

    @authors("babenko")
    def test_move_in_tx_commit(self):
        self._create_sorted_table("//tmp/t1")
        tx = start_transaction()
        move("//tmp/t1", "//tmp/t2", tx=tx)
        assert len(get("//tmp/t1/@tablets")) == 1
        assert len(get("//tmp/t2/@tablets", tx=tx)) == 1
        commit_transaction(tx)
        assert len(get("//tmp/t2/@tablets")) == 1

    @authors("babenko")
    def test_move_in_tx_abort(self):
        self._create_sorted_table("//tmp/t1")
        tx = start_transaction()
        move("//tmp/t1", "//tmp/t2", tx=tx)
        assert len(get("//tmp/t1/@tablets")) == 1
        assert len(get("//tmp/t2/@tablets", tx=tx)) == 1
        abort_transaction(tx)
        assert len(get("//tmp/t1/@tablets")) == 1

    @authors("babenko")
    def test_tablet_assignment(self):
        sync_create_cells(3)
        self._create_sorted_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[]] + [[i] for i in range(11)])
        assert get("//tmp/t/@tablet_count") == 12

        sync_mount_table("//tmp/t")

        cells = ls("//sys/tablet_cells", attributes=["tablet_count"])
        assert len(cells) == 3
        for cell in cells:
            assert cell.attributes["tablet_count"] == 4

    @authors("lukyan")
    @pytest.mark.parametrize("mode", ["compressed", "uncompressed"])
    def test_in_memory_flush(self, mode):
        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 2}})
        sync_create_cells(1, tablet_cell_bundle="b")
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        set("//tmp/t/@in_memory_mode", mode)
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": 0, "value": "0"}])
        sync_flush_table("//tmp/t")
        wait(
            lambda: lookup_rows(
                "//tmp/t",
                [{"key": 0}],
                read_from="follower",
                timestamp=AsyncLastCommittedTimestamp,
            )
            == [{"key": 0, "value": "0"}]
        )

    @authors("babenko")
    def test_tablet_cell_create_permission(self):
        create_user("u")
        with raises_yt_error("Access denied"):
            create_tablet_cell(authenticated_user="u")
        set("//sys/schemas/tablet_cell/@acl/end", make_ace("allow", "u", "create"))
        id = create_tablet_cell(authenticated_user="u")
        wait(lambda: exists(f"//sys/tablet_cells/{id}/changelogs"))
        wait(lambda: exists(f"//sys/tablet_cells/{id}/snapshots"))

    @authors("savrus")
    def test_tablet_cell_journal_acl(self):
        create_user("u")
        acl = [make_ace("allow", "u", "read")]
        create_tablet_cell_bundle("b", attributes={"options": {"snapshot_acl": acl, "changelog_acl": acl}})
        cell_id = sync_create_cells(1, tablet_cell_bundle="b")[0]
        assert not get("//sys/tablet_cells/{0}/changelogs/@inherit_acl".format(cell_id))
        assert not get("//sys/tablet_cells/{0}/snapshots/@inherit_acl".format(cell_id))
        assert get("//sys/tablet_cells/{0}/changelogs/@effective_acl".format(cell_id)) == acl
        assert get("//sys/tablet_cells/{0}/snapshots/@effective_acl".format(cell_id)) == acl

    @authors("ifsmirnov")
    @pytest.mark.parametrize("domain", ["snapshot_acl", "changelog_acl"])
    def test_create_tablet_cell_with_broken_acl(self, domain):
        create_user("u")
        acl = [make_ace("allow", "unknown_user", "read")]
        with raises_yt_error("Some subjects mentioned in ACL are missing"):
            create_tablet_cell_bundle("b", attributes={"options": {domain: acl}})

        acl = [make_ace("allow", "u", "read")]
        create_tablet_cell_bundle("b", attributes={"options": {domain: acl}})

        sync_create_cells(1, tablet_cell_bundle="b")
        assert len(ls("//sys/tablet_cells")) == 1

    @authors("babenko")
    def test_tablet_cell_bundle_create_permission(self):
        create_user("u")
        with raises_yt_error("Access denied"):
            create_tablet_cell_bundle("b", authenticated_user="u")
        set(
            "//sys/schemas/tablet_cell_bundle/@acl/end",
            make_ace("allow", "u", "create"),
        )
        create_tablet_cell_bundle("b", authenticated_user="u")

    @authors("savrus")
    def test_tablet_cell_acl_change(self):
        create_user("u")
        create_tablet_cell_bundle("b")
        cell_id = sync_create_cells(1, tablet_cell_bundle="b")[0]

        with raises_yt_error("Access denied"):
            get(
                "//sys/tablet_cells/{}/changelogs".format(cell_id),
                authenticated_user="u",
            )

        set(
            "//sys/tablet_cell_bundles/b/@options/changelog_acl",
            [make_ace("allow", "u", "read")],
        )
        wait(lambda: get(f"//sys/tablet_cells/{cell_id}/changelogs/@acl") == [make_ace("allow", "u", "read")])

        get(f"//sys/tablet_cells/{cell_id}/changelogs", authenticated_user="u")
        wait_for_cells([cell_id])

    @authors("savrus")
    def test_tablet_cell_multiplexing_change(self):
        create_tablet_cell_bundle("b")
        cell_id = sync_create_cells(1, tablet_cell_bundle="b")[0]
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": 1, "value": "1"}])
        set("//sys/tablet_cell_bundles/b/@options/enable_changelog_multiplexing", False)
        time.sleep(0.5)
        wait_for_cells([cell_id])
        assert lookup_rows("//tmp/t", [{"key": 1}]) == [{"key": 1, "value": "1"}]

        insert_rows("//tmp/t", [{"key": 1, "value": "2"}])
        set("//sys/tablet_cell_bundles/b/@options/enable_changelog_multiplexing", True)
        time.sleep(0.5)
        wait_for_cells([cell_id])
        assert lookup_rows("//tmp/t", [{"key": 1}]) == [{"key": 1, "value": "2"}]

    @authors("savrus")
    def test_bundle_creation_fails(self):
        with raises_yt_error("Missing required parameter"):
            execute_command("create", {
                "type": "tablet_cell_bundle",
                "attributes": {
                    "name": "test_bundle",
                    "abc": {"id": 42},
                    "options": {"changelog_account": "sys", "snapshot_account": "sys"},
                },
            })

    @authors("babenko")
    def test_validate_dynamic_attr(self):
        create("table", "//tmp/t")
        assert not get("//tmp/t/@dynamic")
        with raises_yt_error("Cannot mount a static table"):
            mount_table("//tmp/t")
        with raises_yt_error("Cannot unmount a static table"):
            unmount_table("//tmp/t")
        with raises_yt_error("Cannot remount a static table"):
            remount_table("//tmp/t")
        with raises_yt_error("Cannot reshard a static table"):
            reshard_table("//tmp/t", [[]])

    @authors("babenko")
    def test_dynamic_table_schema_validation(self):
        with raises_yt_error("Column name cannot be empty"):
            create(
                "table",
                "//tmp/t",
                attributes={"dynamic": True, "schema": [{"data": "string"}]},
            )

    @authors("savrus")
    def test_mount_map_node_failure(self):
        sync_create_cells(1)
        with raises_yt_error(".* is not a tablet owner"):
            mount_table("//tmp")
        with raises_yt_error(".* is not a tablet owner"):
            unmount_table("//tmp")
        with raises_yt_error(".* is not a tablet owner"):
            freeze_table("//tmp")
        with raises_yt_error(".* is not a tablet owner"):
            unfreeze_table("//tmp")
        with raises_yt_error(".* is not a tablet owner"):
            reshard_table("//tmp", [[]])

    @authors("babenko")
    def test_mount_permission_denied(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        create_user("u")
        set("//tmp/t/@acl/end", make_ace("deny", "u", "mount"))
        with raises_yt_error("Access denied"):
            mount_table("//tmp/t", authenticated_user="u")
        with raises_yt_error("Access denied"):
            unmount_table("//tmp/t", authenticated_user="u")
        with raises_yt_error("Access denied"):
            remount_table("//tmp/t", authenticated_user="u")
        with raises_yt_error("Access denied"):
            reshard_table("//tmp/t", [[]], authenticated_user="u")

    @authors("babenko", "levysotsky")
    def test_mount_permission_allowed(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        create_user("u")
        set("//tmp/t/@acl/end", make_ace("allow", "u", "mount"))
        sync_mount_table("//tmp/t", authenticated_user="u")
        sync_unmount_table("//tmp/t", authenticated_user="u")
        remount_table("//tmp/t", authenticated_user="u")
        sync_reshard_table("//tmp/t", [[]], authenticated_user="u")

    @authors("lexolordan")
    def test_force_unmount_allowed_and_denied(self):
        create_tablet_cell_bundle("b")
        sync_create_cells(1, tablet_cell_bundle="b")
        create_user("u")
        set("//sys/tablet_cell_bundles/b/@acl/end", make_ace("allow", "u", "use"))
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b", authenticated_user="u")
        set("//tmp/t/@acl/end", make_ace("allow", "u", "mount"))
        sync_mount_table("//tmp/t", authenticated_user="u")
        with raises_yt_error("Access denied"):
            sync_unmount_table("//tmp/t", force=True, authenticated_user="u")
        set("//sys/tablet_cell_bundles/b/@acl/end", make_ace("allow", "u", "administer"))
        sync_unmount_table("//tmp/t", force=True, authenticated_user="u")

    @authors("lexolordan")
    def test_cell_bundle_use_permission(self):
        create_tablet_cell_bundle("b")
        sync_create_cells(1, tablet_cell_bundle="b")
        create_user("u")
        set("//sys/tablet_cell_bundles/b/@acl/end", make_ace("allow", "u", "use"))
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b", authenticated_user="u")
        set("//tmp/t/@acl/end", make_ace("allow", "u", "mount"))
        sync_mount_table("//tmp/t", authenticated_user="u")

        set("//sys/tablet_cell_bundles/b/@acl", [make_ace("deny", "u", "use")])
        with raises_yt_error("Access denied"):
            sync_unmount_table("//tmp/t", authenticated_user="u")
        with raises_yt_error("Access denied"):
            sync_freeze_table("//tmp/t", authenticated_user="u")
        with raises_yt_error("Access denied"):
            sync_unfreeze_table("//tmp/t", authenticated_user="u")
        with raises_yt_error("Access denied"):
            remount_table("//tmp/t", authenticated_user="u")

        set("//sys/tablet_cell_bundles/b/@acl", [make_ace("allow", "u", "use")])
        sync_freeze_table("//tmp/t", authenticated_user="u")
        sync_unfreeze_table("//tmp/t", authenticated_user="u")
        remount_table("//tmp/t", authenticated_user="u")
        sync_unmount_table("//tmp/t", authenticated_user="u")

    @authors("capone212")
    def test_cell_bundle_manage_permission(self):
        create_tablet_cell_bundle("bundle212")
        create_user("user212")
        set("//sys/tablet_cell_bundles/bundle212/@acl/end", make_ace("allow", "user212", "manage"))

        # try to exercise our permissions
        bundle_controller_config = {
            "tablet_node_count" : 10,
        }
        config_path = "//sys/tablet_cell_bundles/bundle212/@bundle_controller_target_config"

        set(config_path, bundle_controller_config, authenticated_user="user212")

        create_user("looser212")
        set("//sys/tablet_cell_bundles/bundle212/@acl/end", make_ace("allow", "looser212", "use"))

        with raises_yt_error("Access denied"):
            set(config_path, bundle_controller_config, authenticated_user="looser212")

        assert bundle_controller_config == get(config_path, authenticated_user="looser212")

    @authors("danilalexeev")
    def test_mount_permission_denied_by_ancestor(self):
        sync_create_cells(1)
        create("map_node", "//tmp/d")
        self._create_sorted_table("//tmp/d/t")
        create_user("u")
        set("//tmp/d/@acl/end", make_ace("deny", "u", "mount"))
        with raises_yt_error("Access denied"):
            sync_mount_table("//tmp/d/t", authenticated_user="u")
        with raises_yt_error("Access denied"):
            sync_unmount_table("//tmp/d/t", authenticated_user="u")
        with raises_yt_error("Access denied"):
            remount_table("//tmp/d/t", authenticated_user="u")
        with raises_yt_error("Access denied"):
            sync_reshard_table("//tmp/d/t", [[]], authenticated_user="u")

    @authors("savrus")
    def test_mount_permission_allowed_by_ancestor(self):
        sync_create_cells(1)
        create("map_node", "//tmp/d")
        self._create_sorted_table("//tmp/d/t")
        create_user("u")
        set("//tmp/d/@acl/end", make_ace("allow", "u", "mount"))
        sync_mount_table("//tmp/d/t", authenticated_user="u")
        sync_unmount_table("//tmp/d/t", authenticated_user="u")
        remount_table("//tmp/d/t", authenticated_user="u")
        sync_reshard_table("//tmp/d/t", [[]], authenticated_user="u")

    @authors("babenko")
    def test_default_cell_bundle(self):
        assert_items_equal(ls("//sys/tablet_cell_bundles"), ["default"])
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        assert get("//tmp/t/@tablet_cell_bundle") == "default"
        cells = get("//sys/tablet_cells", attributes=["tablet_cell_bundle"])
        assert len(cells) == 1
        assert list(cells.values())[0].attributes["tablet_cell_bundle"] == "default"

    @authors("babenko")
    def test_cell_bundle_name_validation(self):
        with raises_yt_error("Cell bundle name cannot be empty"):
            create_tablet_cell_bundle("")

    @authors("babenko")
    def test_cell_bundle_name_create_uniqueness_validation(self):
        create_tablet_cell_bundle("b")
        with raises_yt_error(".* already exists"):
            create_tablet_cell_bundle("b")

    @authors("babenko")
    def test_cell_bundle_rename(self):
        create_tablet_cell_bundle("b")
        set("//sys/tablet_cell_bundles/b/@name", "b1")
        assert get("//sys/tablet_cell_bundles/b1/@name") == "b1"

    @authors("babenko")
    def test_cell_bundle_rename_uniqueness_validation(self):
        create_tablet_cell_bundle("b1")
        create_tablet_cell_bundle("b2")
        with raises_yt_error(".* already exists"):
            set("//sys/tablet_cell_bundles/b1/@name", "b2")

    @authors("babenko")
    def test_table_with_custom_cell_bundle(self):
        create_tablet_cell_bundle("b")
        create("table", "//tmp/t", attributes={"tablet_cell_bundle": "b"})
        assert get("//tmp/t/@tablet_cell_bundle") == "b"
        remove_tablet_cell_bundle("b")
        assert get("//sys/tablet_cell_bundles/b/@life_stage") in [
            "removal_started",
            "removal_pre_committed",
        ]
        remove("//tmp/t")
        wait(lambda: not exists("//sys/tablet_cell_bundles/b"))

    @authors("babenko")
    def test_table_with_custom_cell_bundle_name_validation(self):
        with raises_yt_error("No such tablet cell bundle .*"):
            create("table", "//tmp/t", attributes={"tablet_cell_bundle": "b"})

    @authors("babenko")
    def test_cell_bundle_requires_use_permission_on_mount(self):
        create_tablet_cell_bundle("b")
        sync_create_cells(1, tablet_cell_bundle="b")
        create_user("u")
        # create does not require use
        create(
            "table",
            "//tmp/t",
            attributes={
                "tablet_cell_bundle": "b",
                "dynamic": True,
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"},
                ],
            },
            authenticated_user="u",
        )
        # copy also does not require use
        copy("//tmp/t", "//tmp/t2", authenticated_user="u")
        set("//tmp/t/@acl/end", make_ace("allow", "u", "mount"))
        # mount requires use
        with raises_yt_error("Access denied"):
            mount_table("//tmp/t", authenticated_user="u")
        set("//sys/tablet_cell_bundles/b/@acl/end", make_ace("allow", "u", "use"))
        mount_table("//tmp/t", authenticated_user="u")

    @authors("savrus", "babenko")
    def test_cell_bundle_attr_change_requires_use_not_write(self):
        create_tablet_cell_bundle("b")
        create_user("u")
        set("//sys/tablet_cell_bundles/b/@acl/end", make_ace("allow", "u", "use"))
        with WriteAceRemoved("//sys/schemas/tablet_cell_bundle"):
            set(
                "//sys/tablet_cell_bundles/b/@tablet_balancer_config/enable_cell_balancer",
                False,
                authenticated_user="u",
            )
            with raises_yt_error("Access denied"):
                set(
                    "//sys/tablet_cell_bundles/b/@node_tag_filter",
                    "b",
                    authenticated_user="u",
                )

    @authors("babenko")
    def test_cell_bundle_with_custom_peer_count(self):
        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 2}})
        get("//sys/tablet_cell_bundles/b/@options")
        assert get("//sys/tablet_cell_bundles/b/@options/peer_count") == 2
        cell_id = create_tablet_cell(attributes={"tablet_cell_bundle": "b"})
        assert cell_id in get("//sys/tablet_cell_bundles/b/@tablet_cell_ids")
        assert get("//sys/tablet_cells/" + cell_id + "/@tablet_cell_bundle") == "b"
        assert len(get("//sys/tablet_cells/" + cell_id + "/@peers")) == 2

    @authors("babenko")
    @pytest.mark.ignore_in_opensource_ci
    def test_tablet_ops_require_exclusive_lock(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        tx = start_transaction()
        lock("//tmp/t", mode="exclusive", tx=tx)
        with raises_yt_error("Cannot take .* lock for node .* since .* lock is taken by concurrent transaction .*"):
            mount_table("//tmp/t")
        with raises_yt_error("Cannot take .* lock for node .* since .* lock is taken by concurrent transaction .*"):
            unmount_table("//tmp/t")
        with raises_yt_error("Cannot take .* lock for node .* since .* lock is taken by concurrent transaction .*"):
            reshard_table("//tmp/t", [[], [1]])
        with raises_yt_error("Cannot take .* lock for node .* since .* lock is taken by concurrent transaction .*"):
            freeze_table("//tmp/t")
        with raises_yt_error("Cannot take .* lock for node .* since .* lock is taken by concurrent transaction .*"):
            unfreeze_table("//tmp/t")

    @authors("babenko")
    def test_no_storage_change_for_mounted(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")
        with raises_yt_error("Cannot change storage parameters since"):
            set("//tmp/t/@vital", False)
        with raises_yt_error("Cannot change storage parameters since"):
            set("//tmp/t/@replication_factor", 2)
        with raises_yt_error("Cannot change storage parameters since"):
            set("//tmp/t/@media", {"default": {"replication_factor": 2}})

    @authors("savrus")
    def test_cell_bundle_node_tag_filter(self):
        node = list(get("//sys/cluster_nodes"))[0]
        with raises_yt_error("Invalid character .* in variable"):
            set("//sys/cluster_nodes/{0}/@user_tags".format(node), ["custom!"])
        set("//sys/cluster_nodes/{0}/@user_tags".format(node), ["custom"])
        set("//sys/tablet_cell_bundles/default/@node_tag_filter", "!custom")

        create_tablet_cell_bundle("custom", attributes={"node_tag_filter": "custom"})
        default_cell = sync_create_cells(1)[0]
        custom_cell = sync_create_cells(1, tablet_cell_bundle="custom")[0]

        for peer in get("#{0}/@peers".format(custom_cell)):
            assert peer["address"] == node

        for peer in get("#{0}/@peers".format(default_cell)):
            assert peer["address"] != node

    @authors("savrus")
    def test_bundle_areas(self):
        nodes = list(get("//sys/cluster_nodes"))
        set("//sys/cluster_nodes/{0}/@user_tags".format(nodes[1]), ["a"])
        set("//sys/cluster_nodes/{0}/@user_tags".format(nodes[2]), ["b"])
        set("//sys/cluster_nodes/{0}/@user_tags".format(nodes[3]), ["c"])
        set("//sys/cluster_nodes/{0}/@user_tags".format(nodes[0]), ["d"])

        set("//sys/tablet_cell_bundles/default/@node_tag_filter", "a")
        default_area_id = get("//sys/tablet_cell_bundles/default/@areas/default/id")

        default_bundle_id = get("//sys/tablet_cell_bundles/default/@id")
        custom_area_id = create_area("custom", cell_bundle_id=default_bundle_id, node_tag_filter="b")

        def _validate(area_id, name, tag, cell, node):
            assert get("#{0}/@cell_ids".format(area_id)) == [cell]
            assert get("#{0}/@node_tag_filter".format(area_id)) == tag
            assert get("#{0}/@nodes".format(area_id)) == [node]
            assert get("//sys/tablet_cell_bundles/default/@areas/{0}/id".format(name)) == area_id
            assert get("//sys/tablet_cell_bundles/default/@areas/{0}/cell_count".format(name)) == 1
            assert get("//sys/tablet_cell_bundles/default/@area_nodes/{0}".format(name)) == [node]
            with raises_yt_error("Cannot remove area .* since it has .* cell(s)"):
                remove("#{0}".format(area_id))

        def _get_peer(cell):
            try:
                return get("#{0}/@peers/0/address".format(cell))
            except YtError:
                return None

        default_cell = sync_create_cells(1)[0]
        custom_cell = sync_create_cells(1, area="custom")[0]

        _validate(default_area_id, "default", "a", default_cell, nodes[1])
        _validate(custom_area_id, "custom", "b", custom_cell, nodes[2])

        assert get("#{0}/@peers/0/address".format(default_cell)) == nodes[1]
        assert get("#{0}/@peers/0/address".format(custom_cell)) == nodes[2]

        set("#{0}/@node_tag_filter".format(default_area_id), "c")
        set("#{0}/@node_tag_filter".format(custom_area_id), "d")

        _validate(default_area_id, "default", "c", default_cell, nodes[3])
        _validate(custom_area_id, "custom", "d", custom_cell, nodes[0])

        wait(lambda: _get_peer(default_cell) == nodes[3])
        wait(lambda: _get_peer(custom_cell) == nodes[0])

        remove_tablet_cell(custom_cell)
        wait(lambda: not exists("#{0}".format(custom_cell)))

        remove_area(custom_area_id)
        set("#{0}/@node_tag_filter".format(default_area_id), "")

    @authors("savrus")
    def test_bundle_areas_removal(self):
        create_tablet_cell_bundle("custom", attributes={"node_tag_filter": "a"})
        custom_bundle_id = get("//sys/tablet_cell_bundles/custom/@id")
        default_area = get("//sys/tablet_cell_bundles/custom/@areas/default/id")
        custom_area = create_area("custom", cell_bundle_id=custom_bundle_id)

        assert get("#{0}/@node_tag_filter".format(default_area)) == "a"
        assert not exists("#{0}/@node_tag_filter".format(custom_area))

        remove_tablet_cell_bundle("custom")
        wait(lambda: not exists("#{0}".format(default_area)))
        wait(lambda: not exists("#{0}".format(custom_area)))
        wait(lambda: not exists("//sys/tablet_cell_bundles/custom"))

    @authors("savrus")
    def test_invalid_area(self):
        with raises_yt_error("No such cell bundle .*"):
            create_area("custom", cell_bundle_id="0-1-2-3")

        with raises_yt_error("Both \"cell_bundle_id\" and \"cell_bundle\" cannot be specified"):
            create_area("custom", cell_bundle_id=get("//sys/tablet_cell_bundles/default/@id"), cell_bundle="default")

        with raises_yt_error("When specifying \"cell_bundle\" it is required to specify \"cellar_type\""):
            create_area("custom", cell_bundle="default")

    @authors("savrus")
    def test_area_attributes(self):
        create_tablet_cell_bundle("custom", attributes={"node_tag_filter": "a"})
        default_area = get("//sys/tablet_cell_bundles/custom/@areas/default/id")
        custom_area = create_area("custom", cell_bundle="custom", cellar_type="tablet", node_tag_filter="b")

        nodes = list(get("//sys/cluster_nodes"))
        set(f"//sys/cluster_nodes/{nodes[0]}/@user_tags", ["a"])
        set(f"//sys/cluster_nodes/{nodes[1]}/@user_tags", ["b"])

        cell = sync_create_cells(1, tablet_cell_bundle="custom")[0]
        assert get(f"#{cell}/@area") == "default"
        assert get(f"#{cell}/@area_id") == default_area
        assert get(f"#{cell}/@peers/0/address") == nodes[0]

        set(f"#{cell}/@area", "custom")
        assert get(f"#{cell}/@area") == "custom"
        assert get(f"#{cell}/@area_id") == custom_area

        wait(lambda: get(f"#{cell}/@peers/0/address") == nodes[1], ignore_exceptions=True)

    def _test_cell_bundle_distribution(self, test_decommission=False):
        set("//sys/@config/tablet_manager/tablet_cell_balancer/rebalance_wait_time", 500)
        set(
            "//sys/@config/tablet_manager/decommission_through_extra_peers",
            test_decommission,
        )
        set(
            "//sys/@config/tablet_manager/decommissioned_leader_reassignment_timeout",
            100,
        )
        set("//sys/@config/tablet_manager/extra_peer_drop_delay", 100)

        create_tablet_cell_bundle("custom")
        nodes = ls("//sys/cluster_nodes")
        node_count = len(nodes)
        bundles = ["default", "custom"]

        cell_ids = {}
        for _ in range(node_count):
            for bundle in bundles:
                cell_id = create_tablet_cell(attributes={"tablet_cell_bundle": bundle})
                cell_ids[cell_id] = bundle
        wait_for_cells(list(cell_ids.keys()))

        def _check(nodes, floor, ceil):
            def predicate():
                for node in nodes:
                    slots = get("//sys/cluster_nodes/{0}/@tablet_slots".format(node))
                    count = Counter([cell_ids[slot["cell_id"]] for slot in slots if slot["state"] != "none"])
                    for bundle in bundles:
                        if not floor <= count[bundle] <= ceil:
                            return False
                return True

            wait(predicate)
            wait_for_cells(list(cell_ids.keys()))

        if test_decommission:
            for iteration in range(2):
                idx = randrange(node_count)
                node = nodes[idx]
                set_node_decommissioned(node, True)
                _check([node], 0, 0)
                _check(nodes[:idx], 1, 2)
                _check(nodes[idx + 1:], 1, 2)
                set_node_decommissioned(node, False)
                _check(nodes, 1, 1)
        _check(nodes, 1, 1)

        nodes = ls("//sys/cluster_nodes")

        disable_tablet_cells_on_node(nodes[0], "test cell bundle distribution")
        _check(nodes[:1], 0, 0)
        _check(nodes[1:], 1, 2)

        enable_tablet_cells_on_node(nodes[0])
        _check(nodes, 1, 1)

        for node in nodes[: len(nodes) // 2]:
            disable_tablet_cells_on_node(node, "test cell bundle distribution")
        _check(nodes[len(nodes) // 2:], 2, 2)

        for node in nodes[: len(nodes) // 2]:
            enable_tablet_cells_on_node(node)
        _check(nodes, 1, 1)

    @authors("savrus")
    @pytest.mark.timeout(150)
    def test_cell_bundle_distribution(self):
        self._test_cell_bundle_distribution(test_decommission=False)

    @authors("gritukan")
    @pytest.mark.timeout(150)
    @pytest.mark.skipif(is_asan_build(), reason="Test is too slow to fit into timeout")
    def test_tablet_cell_balancer_works_after_decommission(self):
        if self.USE_SEQUOIA:
            pytest.skip("Test is too long and has no Sequoia specifics")
        self._test_cell_bundle_distribution(test_decommission=True)

    @authors("savrus")
    def test_cell_bundle_options(self):
        set(
            "//sys/schemas/tablet_cell_bundle/@options",
            {
                "changelog_read_quorum": 3,
                "changelog_write_quorum": 3,
                "changelog_replication_factor": 5,
            },
        )
        create_tablet_cell_bundle(
            "custom",
            attributes={"options": {"changelog_account": "tmp", "snapshot_account": "tmp"}},
        )
        options = get("//sys/tablet_cell_bundles/custom/@options")
        assert options["changelog_read_quorum"] == 3
        assert options["changelog_write_quorum"] == 3
        assert options["changelog_replication_factor"] == 5
        assert options["snapshot_account"] == "tmp"
        assert options["changelog_account"] == "tmp"

        remove("//sys/schemas/tablet_cell_bundle/@options")
        with raises_yt_error("Missing required parameter"):
            set("//sys/tablet_cell_bundles/default/@options", {})
        with raises_yt_error("Error parsing attribute|Attribute .* is not found"):
            create_tablet_cell_bundle("invalid", initialize_options=False)
        with raises_yt_error("Error parsing attribute|Attribute .* is not found"):
            create_tablet_cell_bundle("invalid", initialize_options=False, attributes={"options": {}})

    @authors("akozhikhov")
    def test_bundle_options_reconfiguration(self):
        def _check_snapshot_and_changelog(expected_account):
            changelogs = ls("//sys/tablet_cells/{0}/changelogs".format(cell_id))
            snapshots = ls("//sys/tablet_cells/{0}/snapshots".format(cell_id))
            if len(changelogs) == 0 or len(snapshots) == 0:
                return False

            last_changelog = sorted(changelogs)[-1]
            last_snapshot = sorted(snapshots)[-1]

            if (
                get("//sys/tablet_cells/{0}/changelogs/{1}/@account".format(cell_id, last_changelog))
                != expected_account
            ):
                return False
            if get("//sys/tablet_cells/{0}/snapshots/{1}/@account".format(cell_id, last_snapshot)) != expected_account:
                return False

            return True

        create_tablet_cell_bundle("custom")
        cell_id = sync_create_cells(1, tablet_cell_bundle="custom")[0]

        self._create_sorted_table("//tmp/t", tablet_cell_bundle="custom")
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": 0, "value": "0"}])
        build_snapshot(cell_id=cell_id)
        wait(lambda: _check_snapshot_and_changelog(expected_account="sys"))

        config_version = get("//sys/tablet_cells/{}/@config_version".format(cell_id))
        set("//sys/tablet_cell_bundles/custom/@options/changelog_account", "tmp")
        set("//sys/tablet_cell_bundles/custom/@options/snapshot_account", "tmp")
        wait(lambda: config_version + 2 <= get("//sys/tablet_cells/{}/@config_version".format(cell_id)))

        wait_for_cells([cell_id])

        def _check_insert():
            try:
                insert_rows("//tmp/t", [{"key": 1, "value": "1"}])
                return True
            except YtError:
                return False

        wait(_check_insert)

        build_snapshot(cell_id=cell_id)
        wait(lambda: _check_snapshot_and_changelog(expected_account="tmp"))

    @authors("akozhikhov")
    def test_bundle_options_account_reconfiguration(self):
        create_tablet_cell_bundle("custom")

        assert "account" not in ls("//sys/accounts")
        with raises_yt_error("No such account .*"):
            set("//sys/tablet_cell_bundles/custom/@options/changelog_account", "account")
        with raises_yt_error("No such account .*"):
            set("//sys/tablet_cell_bundles/custom/@options/snapshot_account", "account")

        create_user("user")
        set(
            "//sys/tablet_cell_bundles/custom/@acl/end",
            make_ace("allow", "user", ["use"]),
        )
        create_account("account")

        assert "account" not in get("//sys/users/user/@usable_accounts")
        with raises_yt_error("Access denied"):
            set(
                "//sys/tablet_cell_bundles/custom/@options/changelog_account",
                "account",
                authenticated_user="user",
            )
        with raises_yt_error("Access denied"):
            set(
                "//sys/tablet_cell_bundles/custom/@options/snapshot_account",
                "account",
                authenticated_user="user",
            )

        set("//sys/accounts/account/@acl", [make_ace("allow", "user", "use")])
        assert "account" in get("//sys/users/user/@usable_accounts")
        set(
            "//sys/tablet_cell_bundles/custom/@options/changelog_account",
            "account",
            authenticated_user="user",
        )
        set(
            "//sys/tablet_cell_bundles/custom/@options/snapshot_account",
            "account",
            authenticated_user="user",
        )

    @authors("akozhikhov")
    @pytest.mark.parametrize("target", ["changelog", "snapshot"])
    def test_bundle_options_acl_reconfiguration(self, target):
        create_tablet_cell_bundle("custom")
        cell_ids = sync_create_cells(2, tablet_cell_bundle="custom")

        create_user("user1")
        create_user("user2")
        create_account("account")

        def _set_acl():
            set(
                "//sys/tablet_cell_bundles/custom/@options/{}_acl/end".format(target),
                make_ace("allow", "user2", ["write"]),
                authenticated_user="user1",
            )

        def _get_cell_acl(cell_id):
            return get("//sys/tablet_cells/{}/{}s/@acl".format(cell_id, target))

        with raises_yt_error("Access denied for user .*: .* permission for .* is not allowed by any matching ACE"):
            _set_acl()
        for cell_id in cell_ids:
            assert _get_cell_acl(cell_id) == []

        set(
            "//sys/tablet_cell_bundles/custom/@acl/end",
            make_ace("allow", "user1", ["use"]),
        )

        _set_acl()
        for cell_id in cell_ids:
            wait(lambda: _get_cell_acl(cell_id) == [make_ace("allow", "user2", ["write"])])

    @authors("savrus")
    def test_bundle_bad_options(self):
        sync_create_cells(1)
        with raises_yt_error("Cannot change peer count"):
            set("//sys/tablet_cell_bundles/default/@options/peer_count", 2)
        with raises_yt_error("Cannot change peer independency"):
            set("//sys/tablet_cell_bundles/default/@options/independent_peers", True)

    @authors("savrus")
    def test_tablet_count_by_state(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")

        def _verify(unmounted, frozen, mounted):
            count_by_state = get("//tmp/t/@tablet_count_by_state")
            assert count_by_state["unmounted"] == unmounted
            assert count_by_state["frozen"] == frozen
            assert count_by_state["mounted"] == mounted
            for state, count in list(count_by_state.items()):
                if state not in ["unmounted", "mounted", "frozen"]:
                    assert count == 0

        _verify(1, 0, 0)
        sync_reshard_table("//tmp/t", [[], [0], [1]])
        _verify(3, 0, 0)
        sync_mount_table("//tmp/t", first_tablet_index=1, last_tablet_index=1, freeze=True)
        _verify(2, 1, 0)
        sync_mount_table("//tmp/t", first_tablet_index=2, last_tablet_index=2)
        _verify(1, 1, 1)
        sync_unmount_table("//tmp/t")
        _verify(3, 0, 0)

    @authors("iskhakovt", "gritukan")
    def test_tablet_table_path_attribute(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        assert get("#{}/@table_path".format(tablet_id)) == "//tmp/t"
        assert get("#{}/@owner_path".format(tablet_id)) == "//tmp/t"

    @authors("ifsmirnov", "alexelexa")
    def test_tablet_error_attributes(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        self._setup_flush_error("//tmp/t")
        tablet_count = 3

        def check_orchid(tablet_index):
            if get("//tmp/t/@tablet_error_count") == 0:
                return False

            tablet = get("//tmp/t/@tablets/{}/tablet_id".format(tablet_index))
            address = get_tablet_leader_address(tablet)
            orchid = self._find_tablet_orchid(address, tablet)
            errors = orchid["errors"]
            return (
                len(errors) == 1
                and errors[0]["attributes"]["background_activity"] == "flush"
                and errors[0]["attributes"]["tablet_id"] == tablet
                and get("#" + tablet + "/@state") == "unmounting"
                and get("//tmp/t/@tablets/{}/error_count".format(tablet_index)) == 1
                and get("//tmp/t/@tablet_error_count") == tablet_count
            )

        def check_get_tablet_infos(tablet_index):
            tablet = get("//tmp/t/@tablets/{}/tablet_id".format(tablet_index))
            tablet_infos = get_tablet_infos("//tmp/t", [tablet_index], request_errors=True)
            errors = tablet_infos["tablets"][0]["tablet_errors"]
            return (
                len(errors) == 1
                and errors[0]["attributes"]["background_activity"] == "flush"
                and errors[0]["attributes"]["tablet_id"] == tablet
            )

        def check_get_tablet_errors(tablet_index, limit=None, expected_incomplete=False):
            tablet = get("//tmp/t/@tablets/{}/tablet_id".format(tablet_index))
            if limit is not None:
                response = get_tablet_errors("//tmp/t", limit=limit)
            else:
                response = get_tablet_errors("//tmp/t")
            tablet_errors = response["tablet_errors"]
            return (
                len(tablet_errors) == (tablet_count if limit is None else limit)
                and tablet in tablet_errors
                and len(tablet_errors[tablet]) == 1
                and tablet_errors[tablet][0]["attributes"]["background_activity"] == "flush"
                and tablet_errors[tablet][0]["attributes"]["tablet_id"] == tablet
                and response.get("incomplete", False) == expected_incomplete
            )

        wait(lambda: all(check_orchid(idx) for idx in range(tablet_count)))
        wait(lambda: all(check_get_tablet_infos(idx) for idx in range(tablet_count)))
        assert all(check_get_tablet_errors(idx) for idx in range(tablet_count))
        assert check_get_tablet_errors(tablet_index=0, limit=1, expected_incomplete=True)

    @authors("ifsmirnov")
    @pytest.mark.timeout(150)
    def test_tablet_error_count(self):
        LARGE_STRING = "a" * 15 * 1024 * 1024
        MAX_UNVERSIONED_ROW_WEIGHT = 512 * 1024 * 1024

        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        sync_mount_table("//tmp/t")

        # Create several versions such that their total weight exceeds
        # MAX_UNVERSIONED_ROW_WEIGHT. No error happens in between because rows
        # are flushed chunk by chunk.
        row = [{"key": 0, "value": LARGE_STRING}]
        for i in range(MAX_UNVERSIONED_ROW_WEIGHT // len(LARGE_STRING) + 2):
            insert_rows("//tmp/t", row)
        sync_freeze_table("//tmp/t")

        chunk_count = get("//tmp/t/@chunk_count")
        set("//tmp/t/@min_compaction_store_count", chunk_count)
        set("//tmp/t/@max_compaction_store_count", chunk_count)
        set(
            "//tmp/t/@compaction_data_size_base",
            get("//tmp/t/@compressed_data_size") - 100,
        )

        sync_unfreeze_table("//tmp/t")
        set("//tmp/t/@forced_compaction_revision", 1)
        set("//tmp/t/@enable_compaction_and_partitioning", True)
        remount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)

        def _get_errors():
            orchid = self._find_tablet_orchid(address, tablet_id)
            return orchid["errors"]

        # Compaction fails with "Versioned row data weight is too large".
        # Temporary debug output by ifsmirnov
        def wait_func():
            get("//tmp/t/@tablets")
            get("//tmp/t/@chunk_ids")
            get("//tmp/t/@tablet_statistics")
            return bool(_get_errors())

        wait(wait_func)

        assert len(_get_errors()) == 1
        wait(lambda: get("//tmp/t/@tablet_error_count") == 1)

        sync_unmount_table("//tmp/t")
        set("//tmp/t/@enable_compaction_and_partitioning", False)

        assert get("//tmp/t/@tablet_error_count") == 0
        assert get("//tmp/t/@tablets/0/error_count") == 0

        sync_reshard_table("//tmp/t", [[], [1]])
        sync_mount_table("//tmp/t")

        # After reshard all errors should be gone.
        assert get("//tmp/t/@tablet_error_count") == 0

    @authors("savrus", "babenko", "h0pless")
    @not_implemented_in_sequoia
    def test_disallowed_dynamic_table_alter(self):
        sync_create_cells(1)
        sorted_schema = make_schema(
            [
                {"name": "key", "type": "string", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            unique_keys=True,
            strict=True,
        )
        ordered_schema = make_schema(
            [
                {"name": "key", "type": "string"},
                {"name": "value", "type": "string"},
            ],
            strict=True,
        )

        create("table", "//tmp/t1", attributes={"schema": ordered_schema, "dynamic": True})
        create("table", "//tmp/t2", attributes={"schema": sorted_schema, "dynamic": True})
        with pytest.raises(YtError, match="Cannot change dynamic table type from sorted to ordered or vice versa"):
            alter_table("//tmp/t1", schema=sorted_schema)
        with pytest.raises(YtError, match="Cannot change dynamic table type from sorted to ordered or vice versa"):
            alter_table("//tmp/t2", schema=ordered_schema)

        sorted_schema_id = get("//tmp/t2/@schema_id")
        sync_mount_table("//tmp/t1")
        with pytest.raises(YtError, match="Cannot change table schema"):
            alter_table("//tmp/t1", schema=sorted_schema)
        with pytest.raises(YtError, match="Cannot change table schema"):
            alter_table("//tmp/t1", schema_id=sorted_schema_id)

    @authors("savrus")
    def test_disable_tablet_cells(self):
        cell = sync_create_cells(1)[0]
        self._disable_tablet_cells_on_peer(cell)

    @authors("savrus", "gritukan")
    def test_tablet_slot_charges_cpu_resource_limit(self):
        get_cpu = lambda x: get("//sys/cluster_nodes/{0}/orchid/exec_node/job_resource_manager/resource_limits/cpu".format(x))  # noqa

        create_tablet_cell_bundle("b")
        cell = sync_create_cells(1, tablet_cell_bundle="b")[0]
        peer = get("#{0}/@peers/0/address".format(cell))

        node = list(builtins.set(ls("//sys/cluster_nodes")) - builtins.set([peer]))[0]

        def get_cpu_delta():
            empty_node_cpu = get_cpu(node)
            assigned_node_cpu = get_cpu(peer)
            return empty_node_cpu - assigned_node_cpu

        wait(lambda: int(get_cpu_delta()) == 1)

        def _get_orchid(path):
            return get("//sys/cluster_nodes/{0}/orchid/tablet_cells/{1}{2}".format(peer, cell, path))

        assert _get_orchid("/dynamic_config_version") == 0

        set("//sys/tablet_cell_bundles/b/@dynamic_options/cpu_per_tablet_slot", 0.0)
        wait(lambda: _get_orchid("/dynamic_config_version") == 1)
        assert _get_orchid("/dynamic_options/cpu_per_tablet_slot") == 0.0

        wait(lambda: int(get_cpu_delta()) == 0)

    @authors("savrus", "babenko")
    def test_bundle_node_list(self):
        create_tablet_cell_bundle("b", attributes={"node_tag_filter": "b"})

        node = ls("//sys/cluster_nodes")[0]
        set("//sys/cluster_nodes/{0}/@user_tags".format(node), ["b"])
        assert get("//sys/tablet_cell_bundles/b/@nodes") == [node]

        set_node_banned(node, True)
        assert get("//sys/tablet_cell_bundles/b/@nodes") == []
        set_node_banned(node, False)
        assert get("//sys/tablet_cell_bundles/b/@nodes") == [node]

        decommission_node(node, "test bunle node list")
        assert get("//sys/tablet_cell_bundles/b/@nodes") == []
        recommission_node(node)
        assert get("//sys/tablet_cell_bundles/b/@nodes") == [node]

        disable_tablet_cells_on_node(node, "test bunle node list")
        assert get("//sys/tablet_cell_bundles/b/@nodes") == []
        enable_tablet_cells_on_node(node)
        assert get("//sys/tablet_cell_bundles/b/@nodes") == [node]

        build_snapshot(cell_id=get("//sys/@cell_id"))
        with Restarter(self.Env, MASTERS_SERVICE):
            pass

        assert get("//sys/tablet_cell_bundles/b/@nodes") == [node]

    @authors("ifsmirnov")
    @pytest.mark.parametrize("is_sorted", [True, False])
    def test_column_selector_dynamic_tables(self, is_sorted):
        sync_create_cells(1)

        key_schema = {"name": "key", "type": "int64"}
        value_schema = {"name": "value", "type": "int64"}
        if is_sorted:
            key_schema["sort_order"] = "ascending"

        schema = make_schema(
            [key_schema, value_schema],
            strict=True,
            unique_keys=True if is_sorted else False,
        )
        create("table", "//tmp/t", attributes={"schema": schema})

        write_table("//tmp/t", [{"key": 0, "value": 1}])

        def check_reads(is_dynamic_sorted):
            assert read_table("//tmp/t{key}") == [{"key": 0}]
            assert read_table("//tmp/t{value}") == [{"value": 1}]
            assert read_table("//tmp/t{key,value}") == [{"key": 0, "value": 1}]
            assert read_table("//tmp/t") == [{"key": 0, "value": 1}]
            assert read_table("//tmp/t{zzzzz}") == [{}]

        write_table("//tmp/t", [{"key": 0, "value": 1}])
        check_reads(False)
        alter_table("//tmp/t", dynamic=True, schema=schema)
        check_reads(is_sorted)

        if is_sorted:
            sync_mount_table("//tmp/t")
            sync_compact_table("//tmp/t")
            check_reads(True)

    @authors("ifsmirnov")
    @parametrize_external
    def test_mount_with_target_cell_ids(self, external):
        cells = sync_create_cells(4)

        set(
            "//sys/@config/tablet_manager/tablet_cell_decommissioner/enable_tablet_cell_decommission",
            False,
        )
        remove("#{0}".format(cells[3]))
        assert get("#{0}/@tablet_cell_life_stage".format(cells[3])) != "running"

        if external:
            self._create_sorted_table("//tmp/t", external_cell_tag=11)
        else:
            self._create_sorted_table("//tmp/t", external=False)

        sync_reshard_table("//tmp/t", [[], [1], [2]])

        # At most one of `cell_id` and `target_cell_ids` must be set.
        with raises_yt_error("At most one of .* must be specified"):
            sync_mount_table("//tmp/t", cell_id=cells[0], target_cell_ids=cells[:3])

        # `target_cell_ids` must not contain invalid cell ids.
        with raises_yt_error("No such tablet cell .*"):
            sync_mount_table("//tmp/t", target_cell_ids=[cells[0], cells[1], "1-2-3-4"])

        # `target_cell_ids` must be of corresponding size.
        with raises_yt_error("\"target_cell_ids\" must either be empty or contain exactly .* entries"):
            sync_mount_table("//tmp/t", target_cell_ids=cells[:2])
        with raises_yt_error("\"target_cell_ids\" must either be empty or contain exactly .* entries"):
            sync_mount_table(
                "//tmp/t",
                first_tablet_index=0,
                last_tablet_index=1,
                target_cell_ids=cells[:3],
            )

        # Target cells may not be decommissioned.
        with raises_yt_error("Cannot mount tablet into cell"):
            sync_mount_table(
                "//tmp/t",
                first_tablet_index=0,
                last_tablet_index=0,
                target_cell_ids=[cells[3]],
            )
        assert exists("#{0}".format(cells[3]))

        target_cell_ids = [cells[0], cells[0], cells[1]]
        sync_mount_table("//tmp/t", target_cell_ids=target_cell_ids)
        assert target_cell_ids == [tablet["cell_id"] for tablet in get("//tmp/t/@tablets")]

        # Cells are not changed for mounted tablets.
        sync_mount_table("//tmp/t", target_cell_ids=[cells[0], cells[2], cells[2]])
        assert target_cell_ids == [tablet["cell_id"] for tablet in get("//tmp/t/@tablets")]

        sync_unmount_table("//tmp/t", first_tablet_index=0, last_tablet_index=1)
        sync_mount_table("//tmp/t", target_cell_ids=[cells[2], cells[1], cells[0]])
        assert [cells[2], cells[1], cells[1]] == [tablet["cell_id"] for tablet in get("//tmp/t/@tablets")]

        sync_unmount_table("//tmp/t")
        sync_mount_table(
            "//tmp/t",
            first_tablet_index=1,
            last_tablet_index=2,
            target_cell_ids=[cells[1], cells[2]],
        )
        assert [None, cells[1], cells[2]] == [tablet.get("cell_id") for tablet in get("//tmp/t/@tablets")]

    @authors("aozeritsky")
    def test_modification_access_time(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        rows = [{"key": 0, "value": "test"}]
        time_before = get("//tmp/t/@modification_time")
        insert_rows("//tmp/t", rows)
        wait(lambda: get("//tmp/t/@modification_time") != time_before)
        time_after = get("//tmp/t/@modification_time")
        assert time_after > time_before

        time_before = get("//tmp/t/@access_time")
        keys = [{"key": r["key"]} for r in rows]
        assert lookup_rows("//tmp/t", keys) == rows
        wait(lambda: get("//tmp/t/@access_time") != time_before)
        time_after = get("//tmp/t/@access_time")
        assert time_after > time_before

        time_before = time_after
        select_rows("* from [//tmp/t]")
        wait(lambda: get("//tmp/t/@access_time") != time_before)
        time_after = get("//tmp/t/@access_time")
        assert time_after > time_before

    @authors("savrus")
    def test_remove_tablet_cell(self):
        cells = sync_create_cells(1)
        remove("#" + cells[0])
        wait(lambda: not exists("//sys/tablet_cells/{0}".format(cells[0])))

    @authors("savrus")
    def test_tablet_cell_decommission(self):
        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 1}})
        cell = sync_create_cells(1, tablet_cell_bundle="b")[0]
        self._create_sorted_table("//tmp/t", tablet_cell_bundle="b")
        sync_reshard_table("//tmp/t", [[], [1]])
        sync_mount_table("//tmp/t")

        rows1 = [{"key": i, "value": str(i)} for i in range(2)]
        rows2 = [{"key": i, "value": str(i + 1)} for i in range(2)]

        insert_rows("//tmp/t", rows1)

        set(
            "//sys/@config/tablet_manager/tablet_cell_decommissioner/enable_tablet_cell_removal",
            False,
        )
        set(
            "//sys/tablet_cell_bundles/b/@dynamic_options/suppress_tablet_cell_decommission",
            True,
        )

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)

        version = get("//sys/tablet_cell_bundles/b/@dynamic_config_version")
        wait(
            lambda: get("//sys/cluster_nodes/{0}/orchid/tablet_cells/{1}/dynamic_config_version".format(address, cell))
            == version
        )

        remove("#{0}".format(cell))
        wait(
            lambda: get("//sys/cluster_nodes/{0}/orchid/tablet_cells/{1}/life_stage".format(address, cell))
            == "decommissioning_on_node"
        )

        with raises_yt_error(".* .* has no mounted tablets"):
            insert_rows("//tmp/t", rows2)

        self._create_sorted_table("//tmp/t2", tablet_cell_bundle="b")
        with raises_yt_error("No healthy tablet cells in bundle .*"):
            mount_table("//tmp/t2")

        assert get("#{0}/@tablet_cell_life_stage".format(cell)) == "decommissioning_on_node"
        set(
            "//sys/tablet_cell_bundles/b/@dynamic_options/suppress_tablet_cell_decommission",
            False,
        )
        wait(
            lambda: get("//sys/cluster_nodes/{0}/orchid/tablet_cells/{1}/life_stage".format(address, cell))
            == "decommissioned"
        )

        set(
            "//sys/@config/tablet_manager/tablet_cell_decommissioner/enable_tablet_cell_removal",
            True,
        )
        wait(lambda: not exists("#{0}".format(cell)))

    @authors("savrus")
    def test_force_remove_tablet_cell(self):
        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 1}})
        set(
            "//sys/tablet_cell_bundles/b/@dynamic_options/suppress_tablet_cell_decommission",
            True,
        )
        cell = sync_create_cells(1, tablet_cell_bundle="b")[0]

        remove("#{0}".format(cell), force=True)
        wait(lambda: not exists("#" + cell))

    @authors("savrus")
    def test_force_remove_tablet_cell_after_decommission(self):
        create_tablet_cell_bundle("b", attributes={"options": {"peer_count": 1}})
        set(
            "//sys/tablet_cell_bundles/b/@dynamic_options/suppress_tablet_cell_decommission",
            True,
        )
        cell = sync_create_cells(1, tablet_cell_bundle="b")[0]

        remove("#{0}".format(cell))
        wait(lambda: get("#{0}/@tablet_cell_life_stage".format(cell)) == "decommissioning_on_node")

        remove("#{0}".format(cell), force=True)
        wait(lambda: not exists("#" + cell))

    @authors("savrus")
    def test_cumulative_statistics(self):
        cell = sync_create_cells(1)[0]
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        rows = [{"key": 0, "value": "0"}]
        insert_rows("//tmp/t", rows)
        insert_rows("//tmp/t", rows)

        self._disable_tablet_cells_on_peer(cell)

        def check():
            changelog = "//sys/tablet_cells/{0}/changelogs/000000001".format(cell)
            if not exists(changelog):
                return False
            if not get("{}/@sealed".format(changelog)):
                return False
            chunk_list = get(changelog + "/@chunk_list_id")
            statistics = get("#{0}/@statistics".format(chunk_list))
            cumulative_statistics = get("#{0}/@cumulative_statistics".format(chunk_list))
            assert cumulative_statistics[-1]["row_count"] == statistics["row_count"]
            assert cumulative_statistics[-1]["chunk_count"] == statistics["chunk_count"]
            assert cumulative_statistics[-1]["data_size"] == statistics["uncompressed_data_size"]
            return True

        wait(check)

    @authors("ifsmirnov")
    def test_chunk_view_attributes(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        set("//tmp/t/@enable_compaction_and_partitioning", False)
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": i, "value": "a"} for i in range(5)])
        sync_unmount_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [2]])

        sync_mount_table("//tmp/t")
        chunk_views = get("//sys/chunk_views", attributes=["chunk_id", "lower_limit", "upper_limit"])
        for value in list(chunk_views.values()):
            attrs = value.attributes
            if attrs["lower_limit"] == {} and attrs["upper_limit"] == {"key": [2]}:
                break
        else:
            assert False

        table_chunks = get("//tmp/t/@chunk_ids")
        assert len(table_chunks) == 2
        assert table_chunks[0] == table_chunks[1]
        assert len(chunk_views) == 2
        assert all(attr.attributes["chunk_id"] == table_chunks[0] for attr in list(chunk_views.values()))
        chunk_tree = get("#{}/@tree".format(get("//tmp/t/@chunk_list_id")))
        assert chunk_tree.attributes["rank"] == 2
        assert len(chunk_tree) == 2
        for tablet in chunk_tree:
            for store in tablet:
                if store.attributes["type"] == "chunk_view":
                    assert store.attributes["id"] in chunk_views
                    assert store.attributes["type"] == "chunk_view"
                    assert len(store) == 1
                    assert store[0] == table_chunks[0]
                else:
                    assert store.attributes["type"] == "dynamic_store"

    @authors("cherepashka")
    @with_portals_dir
    def test_owning_nodes(self):
        def check_owning_nodes(object_id, owning_nodes):
            cell_indicies = {0}  # primary cell
            cell_indicies.add(get(f"#{object_id}/@native_cell_tag") - 10)

            for cell_index in cell_indicies:
                assert_items_equal(get(f"#{object_id}/@owning_nodes", driver=get_driver(cell_index)), owning_nodes)

        sync_create_cells(1)
        self._create_sorted_table("//tmp/t", attributes={"external": True})
        set("//tmp/t/@enable_compaction_and_partitioning", False)

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": i, "value": f"{i}a"} for i in range(8)])
        sync_unmount_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [4]])

        chunk_tree = get("#{}/@tree".format(get("//tmp/t/@chunk_list_id")))
        chunk_views_ids = builtins.set()

        for tablet in chunk_tree:
            for store in tablet:
                if store.attributes["type"] == "chunk_view":
                    assert len(store) == 1
                    chunk_views_ids.add(str(store[0]))
                else:
                    # Dynamic stores will be flushed during unmount/freeze
                    # (to perform copy of dynamic table it should be unmounted or freezed),
                    # so technicaly dynamic stores cannot be exported.
                    assert store.attributes["type"] == "dynamic_store"
        assert len(chunk_views_ids) > 0

        copy("//tmp/t", "//portals/t")
        copy("//portals/t", "//tmp/t1")
        for chunk_view_id in chunk_views_ids:
            check_owning_nodes(chunk_view_id, ["//tmp/t", "//portals/t", "//tmp/t1"])

    @authors("savrus", "ifsmirnov")
    def test_select_rows_access_tracking(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t1")
        self._create_sorted_table("//tmp/t2")
        sync_mount_table("//tmp/t1")
        sync_mount_table("//tmp/t2")

        t1_access_time = get("//tmp/t1/@access_time")
        t2_access_time = get("//tmp/t2/@access_time")

        select_rows("* from [//tmp/t1]", suppress_access_tracking=True)
        select_rows("* from [//tmp/t2]")

        # Wait for node heartbeat to arrive.
        wait(lambda: get("//tmp/t2/@access_time") != t2_access_time)
        assert get("//tmp/t1/@access_time") == t1_access_time

    @authors("ifsmirnov")
    def test_changelog_id_attribute(self):
        cell_id = sync_create_cells(1)[0]

        def _get_latest_file(dir_name):
            files = ls("//sys/tablet_cells/{}/{}".format(cell_id, dir_name))
            return int(max(files)) if files else -1

        def _get_attr(attr):
            return get("#{}/@{}".format(cell_id, attr))

        wait(lambda: _get_attr("health") == "good")
        wait(lambda: _get_latest_file("snapshots") == _get_attr("max_snapshot_id"))
        wait(lambda: _get_latest_file("changelogs") == _get_attr("max_changelog_id"))

        def _try_build_snapshot():
            try:
                build_snapshot(cell_id=cell_id)
                return True
            except YtError:
                return False

        wait(_try_build_snapshot)
        wait(lambda: _get_latest_file("snapshots") == _get_attr("max_snapshot_id"))
        wait(lambda: _get_latest_file("changelogs") == _get_attr("max_changelog_id"))

    @authors("akozhikhov")
    @pytest.mark.ignore_in_opensource_ci
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    def test_traverse_dynamic_table_with_alter_and_ranges(self, optimize_for):
        sync_create_cells(1)
        schema1 = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "value1", "type": "string"},
        ]
        schema2 = [
            {"name": "key", "type": "int64", "sort_order": "ascending"},
            {"name": "key2", "type": "int64", "sort_order": "ascending"},
            {"name": "value1", "type": "string"},
            {"name": "value2", "type": "string"},
        ]

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": optimize_for,
                "schema": schema1,
            },
        )

        sync_mount_table("//tmp/t")
        rows = [{"key": 0, "value1": "0"}]
        insert_rows("//tmp/t", rows, update=True)
        sync_flush_table("//tmp/t")

        assert read_table("<ranges=[{lower_limit={key=[0;]}; upper_limit={key=[0; <type=min>#]}}]>//tmp/t") == rows

        sync_unmount_table("//tmp/t")
        alter_table("//tmp/t", schema=schema2)
        sync_mount_table("//tmp/t")

        assert read_table("<ranges=[{lower_limit={key=[0;]}; upper_limit={key=[0; <type=min>#]}}]>//tmp/t") == []

    @authors("akozhikhov")
    @pytest.mark.parametrize("optimize_for", ["lookup", "scan"])
    @pytest.mark.skipif(is_asan_build(), reason="Test is too slow to fit into timeout")
    @pytest.mark.timeout(120)
    def test_traverse_table_with_alter_and_ranges_stress(self, optimize_for):
        sync_create_cells(1)
        schema1 = [
            {"name": "key1", "type": "int64", "sort_order": "ascending"},
            {"name": "value1", "type": "string"},
        ]
        schema2 = [
            {"name": "key1", "type": "int64", "sort_order": "ascending"},
            {"name": "key2", "type": "int64", "sort_order": "ascending"},
            {"name": "value1", "type": "string"},
            {"name": "value2", "type": "string"},
        ]

        create(
            "table",
            "//tmp/t",
            attributes={
                "dynamic": True,
                "optimize_for": optimize_for,
                "schema": schema1,
            },
        )

        set("//tmp/t/@enable_compaction_and_partitioning", False)

        sync_reshard_table("//tmp/t", [[], [4]])
        sync_mount_table("//tmp/t")

        all_rows = []
        for i in range(3):
            rows = [{"key1": i * 2 + j, "value1": str(i * 2 + j)} for j in range(2)]
            insert_rows("//tmp/t", rows)
            sync_flush_table("//tmp/t")
            for row in rows:
                row.update({"key2": yson.YsonEntity(), "value2": yson.YsonEntity()})
            all_rows += rows

        sync_unmount_table("//tmp/t")
        alter_table("//tmp/t", schema=schema2)
        sync_mount_table("//tmp/t")

        def _generate_read_ranges(lower_key, upper_key):
            ranges = []
            lower_sentinels = ["", "<type=min>#", "<type=null>#", "<type=max>#"] if lower_key is not None else [""]
            upper_sentinels = ["", "<type=min>#", "<type=null>#", "<type=max>#"] if upper_key is not None else [""]

            for lower_sentinel in lower_sentinels:
                for upper_sentinel in upper_sentinels:
                    ranges.append(
                        "<ranges=[{{ {lower_limit} {upper_limit} }}]>//tmp/t".format(
                            lower_limit="lower_limit={{key=[{key}; {sentinel}]}};".format(
                                key=lower_key,
                                sentinel=lower_sentinel,
                            )
                            if lower_key is not None
                            else "",
                            upper_limit="upper_limit={{key=[{key}; {sentinel}]}};".format(
                                key=upper_key,
                                sentinel=upper_sentinel,
                            )
                            if upper_key is not None
                            else "",
                        )
                    )

            return ranges

        for i in range(len(all_rows)):
            # lower_limit only
            read_ranges = _generate_read_ranges(lower_key=i, upper_key=None)
            for j in range(3):
                assert read_table(read_ranges[j]) == all_rows[i:]
            assert read_table(read_ranges[3]) == all_rows[i + 1:]

            # upper_limit only
            read_ranges = _generate_read_ranges(lower_key=None, upper_key=i)
            for j in range(3):
                assert read_table(read_ranges[j]) == all_rows[:i]
            assert read_table(read_ranges[3]) == all_rows[: i + 1]

            # both limits
            for j in range(i, len(all_rows)):
                read_ranges = _generate_read_ranges(lower_key=i, upper_key=j)
                assert len(read_ranges) == 16

                for k in range(3):
                    for m in range(3):
                        assert read_table(read_ranges[k * 4 + m]) == all_rows[i:j]
                    assert read_table(read_ranges[k * 4 + 3]) == all_rows[i:j + 1]
                for m in range(3):
                    assert read_table(read_ranges[12 + m]) == all_rows[i + 1:j]
                assert read_table(read_ranges[15]) == all_rows[i + 1:j + 1]

    @authors("babenko")
    def test_erasure_snapshots(self):
        create_tablet_cell_bundle("b", attributes={"options": {"snapshot_erasure_codec": "isa_lrc_12_2_2"}})
        cell_id = sync_create_cells(1, tablet_cell_bundle="b")[0]

        def _try_build_snapshot():
            try:
                build_snapshot(cell_id=cell_id)
                return True
            except YtError:
                return False

        wait(_try_build_snapshot)

        def _get_latest_snapshot():
            root = "//sys/tablet_cells/{}/snapshots".format(cell_id)
            files = ls(root)
            assert len(files) <= 1
            if len(files) == 0:
                return None
            return root + "/" + files[0]

        wait(lambda: _get_latest_snapshot() is not None)

        set("//sys/@config/chunk_manager/enable_chunk_replicator", False)

        snapshot = _get_latest_snapshot()
        chunk_id = get(snapshot + "/@chunk_ids")[0]
        chunk_replica_address = list(
            [str(r) for r in get("#{}/@stored_replicas".format(chunk_id)) if r.attributes["index"] == 0]
        )[0]
        set_node_banned(chunk_replica_address, True)

        wait_for_cells([cell_id], decommissioned_addresses=[chunk_replica_address])

        tablet_address = get("#{}/@peers/0/address".format(cell_id))
        decommission_node(tablet_address, "test erasure snapshots")

        wait_for_cells([cell_id], decommissioned_addresses=[tablet_address])

    @authors("ifsmirnov")
    @flaky(max_runs=5)
    def test_kick_orphans_throttler(self):
        cell_count = 3
        tablet_count = 10

        self._create_sorted_table("//tmp/t", pivot_keys=[[]] + [[i] for i in range(1, tablet_count)])

        set(
            "//sys/@config/tablet_manager/tablet_cell_decommissioner/decommission_check_period",
            1000,
        )
        set(
            "//sys/@config/tablet_manager/tablet_cell_decommissioner/orphans_check_period",
            1000,
        )

        def _initialize_fixed_value_throttler(path, limit):
            # Configure the throttler in such a way that it:
            #  - gives `limit` units of the resource immediately;
            #  - gives no more resource for at least 10 seconds.

            # Wait until `limit` resource is available.
            set(path, {"limit": 1000000, "period": 1000})
            time.sleep(1)

            # `limit` resource is still available, but new resource will come
            # in a very long time.
            # 0.999 comes for rounding errors.
            period = 10 ** 9
            set(path, {"limit": limit * 1000.0 / period * 0.999, "period": period})

        decommission_throttler = "//sys/@config/tablet_manager/tablet_cell_decommissioner/decommission_throttler"
        kick_orphans_throttler = "//sys/@config/tablet_manager/tablet_cell_decommissioner/kick_orphans_throttler"

        # Both decommission and kick_orphans throttlers are loose enough.
        cell_ids = sync_create_cells(cell_count)
        sync_mount_table("//tmp/t")
        set(decommission_throttler, {"period": 1000, "limit": 6})
        set(kick_orphans_throttler, {"period": 1000, "limit": 6})
        for cell_id in cell_ids:
            remove("//sys/tablet_cells/{}".format(cell_id))
        wait(lambda: get("//tmp/t/@tablet_count_by_state/unmounted") == tablet_count)
        wait(lambda: len(get("//sys/tablet_cells")) == 0)

        # Decommission throttler is tight.
        cell_ids = sync_create_cells(cell_count)
        wait(lambda: get("//tmp/t/@tablet_count_by_state/mounted") == tablet_count)
        _initialize_fixed_value_throttler(decommission_throttler, 3)
        for cell_id in cell_ids:
            remove("//sys/tablet_cells/{}".format(cell_id))

        wait(lambda: get("//tmp/t/@tablet_count_by_state/unmounted") == 3)
        time.sleep(2)
        tablet_count_by_state = get("//tmp/t/@tablet_count_by_state")
        assert tablet_count_by_state["unmounted"] == 3
        assert tablet_count_by_state["mounted"] == tablet_count - 3

        # Relax decommission throttler.
        set(decommission_throttler, {"period": 1000, "limit": 1000})
        wait(lambda: len(get("//sys/tablet_cells")) == 0)

        # Set tight kick_orphans throttler.
        _initialize_fixed_value_throttler(kick_orphans_throttler, 4)
        cell_ids = sync_create_cells(cell_count)

        get("//tmp/t/@tablet_count_by_state")
        wait(lambda: get("//tmp/t/@tablet_count_by_state/mounted") == 4)
        time.sleep(2)
        tablet_count_by_state = get("//tmp/t/@tablet_count_by_state")
        assert tablet_count_by_state["mounted"] == 4
        assert tablet_count_by_state["unmounted"] == tablet_count - 4

    @authors("gritukan")
    @pytest.mark.parametrize("is_sorted", [True])
    def test_block_sampling_dynamic_tables(self, is_sorted):
        # TODO(gritukan): Test ordered dynamic tables after dynamic store read for ordered tables.
        sync_create_cells(1)

        key_schema = {"name": "key", "type": "int64"}
        value_schema = {"name": "value", "type": "int64"}
        if is_sorted:
            key_schema["sort_order"] = "ascending"

        schema = make_schema(
            [key_schema, value_schema],
            strict=True,
            unique_keys=True if is_sorted else False,
        )
        create("table", "//tmp/t", attributes={"schema": schema})

        write_table("//tmp/t", [{"key": 0, "value": 1}])
        alter_table("//tmp/t", dynamic=True, schema=schema)
        assert get("//tmp/t/@dynamic")
        table_reader_options = {"sampling_mode": "block", "sampling_rate": 0.5}
        with raises_yt_error("Block sampling is not yet supported for sorted dynamic tables"):
            read_table("//tmp/t", table_reader=table_reader_options)

    @pytest.mark.parametrize("optimize_for, chunk_format", [
        ("lookup", "table_versioned_slim"),
        ("lookup", "table_versioned_simple"),
        ("scan", "table_versioned_columnar"),
    ])
    @authors("akozhikhov", "sabdenovch")
    def test_max_key_column_count(self, optimize_for, chunk_format):
        MAX_KEY_COLUMN_COUNT = 128
        cell_id = sync_create_cells(1)[0]

        def _create_key_schema(key_count):
            return [{"name": f"key{i}", "type": "int64", "sort_order": "ascending"} for i in range(key_count)]

        key_schema = _create_key_schema(MAX_KEY_COLUMN_COUNT)
        value_schema = [{"name": "value", "type": "int64"}]
        self._create_sorted_table(
            "//tmp/t1",
            schema=key_schema + value_schema,
            optimize_for=optimize_for,
            chunk_format=chunk_format)
        sync_mount_table("//tmp/t1")

        rows = [{f"key{i}": None if i % 5 == 3 else i + j for i in range(MAX_KEY_COLUMN_COUNT)} | {"value": 123} for j in range(100)]

        insert_rows("//tmp/t1", rows)
        assert_items_equal(select_rows("* FROM [//tmp/t1] limit 100"), rows)

        with self.CellsDisabled(clusters=["primary"], tablet_bundles=[get(f'#{cell_id}/@tablet_cell_bundle')]):
            pass
        assert_items_equal(select_rows("* FROM [//tmp/t1] limit 100"), rows)

        build_snapshot(cell_id=cell_id)

        with self.CellsDisabled(clusters=["primary"], tablet_bundles=[get(f'#{cell_id}/@tablet_cell_bundle')]):
            pass
        assert_items_equal(select_rows("* FROM [//tmp/t1] limit 100"), rows)

        sync_flush_table("//tmp/t1")
        assert_items_equal(select_rows("* FROM [//tmp/t1] limit 100"), rows)

        sync_unmount_table("//tmp/t1")

        key_schema = _create_key_schema(MAX_KEY_COLUMN_COUNT + 1)
        with raises_yt_error("Too many key columns"):
            alter_table("//tmp/t1", schema=key_schema + value_schema)
        with raises_yt_error("Too many key columns"):
            self._create_sorted_table("//tmp/t2", schema=key_schema + value_schema)

    @authors("akozhikhov")
    def test_tablet_stores_update_throttler(self):
        sync_create_cells(1)

        self._create_sorted_table("//tmp/t")
        # 1 RPS.
        set("//tmp/t/@throttlers", {"tablet_stores_update": {"limit": 1}})
        sync_mount_table("//tmp/t")

        start_time = time.time()
        for i in range(4):
            insert_rows("//tmp/t", [{"key": i, "value": str(i)}])
            sync_flush_table("//tmp/t")
        delta = time.time() - start_time
        assert delta > 3

    def _retry_while_throttling(self, action, check_result):
        while True:
            try:
                result = action()
                if check_result:
                    assert result
                break
            except YtError as e:
                if not e.contains_code(yt_error_codes.RequestThrottled):
                    raise e
                time.sleep(0.5)

    @authors("akozhikhov")
    def test_lookup_throttler(self):
        sync_create_cells(1)

        self._create_sorted_table("//tmp/t")
        # 5 bytes per second.
        set("//tmp/t/@throttlers", {"lookup": {"limit": 5}})
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": str(i)} for i in range(5)])
        sync_flush_table("//tmp/t")

        throttled_lookup_count = self._init_tablet_sensor(
            "//tmp/t",
            "tablet/throttled_lookup_count")

        start_time = time.time()
        for i in range(5):
            self._retry_while_throttling(
                lambda: lookup_rows("//tmp/t", [{"key": i}]) == [{"key": i, "value": str(i)}],
                check_result=True)
        delta = time.time() - start_time
        assert delta > 5
        assert throttled_lookup_count.get_delta() > 0

    @authors("akozhikhov")
    def test_select_throttler(self):
        sync_create_cells(1)

        self._create_sorted_table("//tmp/t")
        # 5 bytes per second.
        set("//tmp/t/@throttlers", {"select": {"limit": 5}})
        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": str(i)} for i in range(5)])
        sync_flush_table("//tmp/t")

        throttled_select_count = self._init_tablet_sensor(
            "//tmp/t",
            "tablet/throttled_select_count")

        start_time = time.time()
        for i in range(5):
            self._retry_while_throttling(
                lambda:
                    select_rows("key, value from [//tmp/t] where key = {}".format(i)) ==  # noqa
                    [{"key": i, "value": str(i)}],
                check_result=True)
        delta = time.time() - start_time
        assert delta > 5
        assert throttled_select_count.get_delta() > 0

    @authors("akozhikhov")
    def test_write_throttler(self):
        sync_create_cells(1)

        self._create_sorted_table("//tmp/t")
        set("//tmp/t/@throttlers", {"write": {"limit": 10}})
        sync_mount_table("//tmp/t")

        throttled_write_count = self._init_tablet_sensor(
            "//tmp/t",
            "tablet/throttled_write_count")

        def _insert(overdraft_expected, max_attempts=20):
            overdrafted = False
            for i in range(max_attempts):
                try:
                    insert_rows("//tmp/t", [{"key": i, "value": str(i)}])
                except YtError as e:
                    if not e.contains_code(yt_error_codes.RequestThrottled):
                        raise e
                    overdrafted = True
                    break

            return overdraft_expected == overdrafted

        assert _insert(True)
        wait(lambda: throttled_write_count.get_delta() > 0)

        remove("//tmp/t/@throttlers")
        sync_unmount_table("//tmp/t")
        sync_mount_table("//tmp/t")

        assert _insert(False)

    def _get_random_string(self, length):
        return ''.join(random.choice(string.ascii_uppercase + string.digits) for _ in range(length))

    @authors("capone212")
    def test_changelog_write_throttler(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        update_nodes_dynamic_config({
            "tablet_node" : {
                "medium_throttlers" : {
                    "enable_changelog_throttling" : True,
                }
            }
        })

        def _get_insert_time(rows_count):
            start_time = time.time()
            for i in range(rows_count):
                insert_rows("//tmp/t", [{"key": i, "value": self._get_random_string(100)}])
            return time.time() - start_time

        expected_max_time = 9

        bundle_dynamic_config = {
            "%true": {
                "config_annotation": "foo",
                "medium_throughput_limits" : {
                    "default" : {
                        "write_byte_rate" : 50
                    }
                }
            }
        }
        set("//sys/tablet_cell_bundles/@config", bundle_dynamic_config)

        # Wait while changes actually take place
        wait(lambda: _get_insert_time(5) > expected_max_time)

        # Verify that timings are consistent
        assert _get_insert_time(5) > expected_max_time

        bundle_dynamic_config = {
            "%true": {
                "config_annotation": "foo",
            }
        }
        set("//sys/tablet_cell_bundles/@config", bundle_dynamic_config)

        # Wait while changes actually take place
        wait(lambda: _get_insert_time(5) < expected_max_time)
        # Verify that timings are consistent
        assert _get_insert_time(5) < expected_max_time

        update_nodes_dynamic_config({})

    @authors("savrus")
    def test_mounted_table_attributes_update_validation(self):
        create_account("test_account")
        set("//sys/accounts/test_account/@resource_limits/tablet_count", 10)
        set("//sys/accounts/test_account/@resource_limits/tablet_static_memory", 1024)

        sync_create_cells(1)
        self._create_ordered_table("//tmp/t")
        mount_table("//tmp/t")

        with raises_yt_error("Cannot change storage parameters"):
            set("//tmp/t/@account", "test_account")
        with raises_yt_error("Cannot change table .* mode"):
            set("//tmp/t/@atomicity", "none")
        with raises_yt_error("Cannot change table .* mode"):
            set("//tmp/t/@commit_ordering", "weak")
        with raises_yt_error("Cannot change table .* mode"):
            set("//tmp/t/@in_memory_mode", "compressed")

    @authors("ifsmirnov")
    @pytest.mark.parametrize("table_type", ["sorted", "ordered", "replicated"])
    def test_dynamic_table_change_medium(self, table_type):
        sync_create_cells(1)
        if table_type == "sorted":
            self._create_sorted_table("//tmp/t", replication_factor=1)
        elif table_type == "ordered":
            self._create_ordered_table("//tmp/t", replication_factor=1)
        else:
            schema = yson.YsonList([
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ])
            create("replicated_table", "//tmp/t", attributes={
                "dynamic": True,
                "schema": schema,
                "replication_factor": 1})
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1, "value": "foo"}], require_sync_replica=False)
        sync_unmount_table("//tmp/t")

        def _validate(disk_space, medium):
            assert get("//tmp/t/@tablet_statistics/disk_space_per_medium") == \
                {medium: disk_space}
            assert get("//tmp/t/@tablets/0/statistics/disk_space_per_medium") == \
                {medium: disk_space}

        disk_space = get("//tmp/t/@resource_usage/disk_space")
        _validate(disk_space, "default")

        if "test_medium" not in ls("//sys/media"):
            create_domestic_medium("test_medium")
        set("//tmp/t/@primary_medium", "test_medium", force=True)
        _validate(disk_space, "test_medium")

        set("//tmp/t/@replication_factor", 10)
        _validate(disk_space * 10, "test_medium")

    @authors("ifsmirnov")
    def test_copy_static_table_with_dynamic_table_attributes(self):
        attributes = {
            "atomicity": "full",
            "commit_ordering": "weak",
            "in_memory_mode": "uncompressed",
            "enable_dynamic_store_read": True,
            "profiling_mode": "tag",
            "profiling_tag": "some_tag",
        }
        create("table", "//tmp/t", attributes=attributes)

        copy("//tmp/t", "//tmp/p")

        copy_attributes = get("//tmp/p/@")
        for k, v in list(attributes.items()):
            assert copy_attributes[k] == v

    @authors("ifsmirnov")
    @pytest.mark.parametrize("enable_root_interop", [True, False])
    def test_mount_config_old_attrs_interop(self, enable_root_interop):
        set(
            "//sys/@config/tablet_manager/include_mount_config_attributes_in_user_attributes",
            enable_root_interop)

        create("table", "//tmp/t", attributes={
            "min_data_ttl": 123,
            "auto_compaction_period": 456,
            "mount_config": {
                "periodic_compaction_mode": "partition",
            }})
        assert get("//tmp/t/@min_data_ttl") == 123
        assert get("//tmp/t/@auto_compaction_period") == 456
        assert get("//tmp/t/@periodic_compaction_mode") == "partition"

        if enable_root_interop:
            assert get("//tmp/t/@user_attributes") == {
                "periodic_compaction_mode": "partition",
                "min_data_ttl": 123,
                "auto_compaction_period": 456,
            }
            assert_items_equal(
                get("//tmp/t/@user_attribute_keys"),
                [
                    "periodic_compaction_mode",
                    "min_data_ttl",
                    "auto_compaction_period",
                ]
            )
            assert get("//tmp/t/@")["periodic_compaction_mode"] == "partition"
            assert "periodic_compaction_mode" in ls("//tmp/t/@")
        else:
            assert get("//tmp/t/@user_attributes") == {}
            assert get("//tmp/t/@user_attribute_keys") == []
            assert "periodic_compaction_mode" not in get("//tmp/t/@")
            assert "periodic_compaction_mode" not in ls("//tmp/t/@")

        set("//tmp/t/@max_data_ttl", 789)
        set("//tmp/t/@mount_config/min_compaction_store_count", 2)

        if enable_root_interop:
            assert get("//tmp/t/@user_attributes") == get("//tmp/t/@mount_config")
        else:
            assert get("//tmp/t/@user_attributes") == {}

        remove("//tmp/t/@mount_config/min_data_ttl")
        remove("//tmp/t/@periodic_compaction_mode")

        expected = {
            "auto_compaction_period": 456,
            "max_data_ttl": 789,
            "min_compaction_store_count": 2,
        }
        assert get("//tmp/t/@mount_config") == expected

        effective_config = get("//tmp/t/@effective_mount_config")
        assert len(effective_config) > len(expected)
        for k, v in expected.items():
            assert effective_config[k] == v

    @authors("ifsmirnov")
    def test_mount_config_create(self):
        create("table", "//tmp/t1", attributes={
            "min_data_ttl": 123,
            "max_data_ttl": 456,
        })
        create("table", "//tmp/t2", attributes={
            "min_data_ttl": 123,
            "mount_config": {"max_data_ttl": 456},
        })
        create("table", "//tmp/t3", attributes={
            "mount_config": {
                "min_data_ttl": 123,
                "max_data_ttl": 456,
            },
        })
        create("table", "//tmp/t4", attributes={
            "min_data_ttl": "ignored",
            "mount_config": {
                "min_data_ttl": 123,
                "max_data_ttl": 456,
            },
        })

        for table in (1, 2, 3, 4):
            assert get(f"//tmp/t{table}/@mount_config") == {
                "min_data_ttl": 123,
                "max_data_ttl": 456,
            }

    @authors("ifsmirnov")
    def test_mount_config_validation(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        set("//tmp/t/@min_compaction_store_count", 10)
        with raises_yt_error():
            remount_table("//tmp/t")

        set("//tmp/t/@max_compaction_store_count", 20)
        remount_table("//tmp/t")

        set("//tmp/t/@enable_lookup_hash_table", True)
        with raises_yt_error():
            remount_table("//tmp/t")

    @authors("ifsmirnov")
    def test_mount_config_copy(self):
        create("table", "//tmp/t")
        set("//tmp/t/@mount_config/min_data_ttl", 123)
        copy("//tmp/t", "//tmp/copy")
        assert get("//tmp/copy/@min_data_ttl") == 123

        set("//tmp/copy/@min_compaction_store_count", 2)
        assert not exists("//tmp/t/@min_compaction_store_count")
        assert not exists("//tmp/t/@mount_config/min_compaction_store_count")

        set("//tmp/t/@max_compaction_store_count", 5)
        assert not exists("//tmp/copy/@max_compaction_store_count")
        assert not exists("//tmp/copy/@mount_config/max_compaction_store_count")

        assert get("//tmp/t/@resource_usage/detailed_master_memory/attributes") > 0
        assert get("//tmp/copy/@resource_usage/detailed_master_memory/attributes") > 0

    @authors("ifsmirnov")
    def test_mount_config_orchid(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        set("//tmp/t/@mount_config", {
            "min_data_ttl": 1,
            "unrecognized": [2, "foo", {}],
        })
        sync_mount_table("//tmp/t")
        tablet_id = get("//tmp/t/@tablets/0/tablet_id")

        effective = get(f"//sys/tablets/{tablet_id}/orchid/config")
        provided = get(f"//sys/tablets/{tablet_id}/orchid/raw_settings/provided_config")
        provided_extra = get(f"//sys/tablets/{tablet_id}/orchid/raw_settings/provided_extra_config")

        assert effective["min_data_ttl"] == 1
        assert "unrecognized" not in effective
        assert "max_data_ttl" in effective

        assert provided["min_data_ttl"] == 1
        assert "unrecognized" not in provided
        assert "max_data_ttl" not in provided

        assert dict(provided_extra) == {"unrecognized": [2, "foo", {}]}

    @authors("ifsmirnov")
    def test_mount_config_shared_lock(self):
        self._create_sorted_table("//tmp/t")
        tx = start_transaction()
        lock("//tmp/t", mode="shared", tx=tx)
        set("//tmp/t/@mount_config/min_data_ttl", 123)
        set("//tmp/t/@max_data_ttl", 456)
        assert get("//tmp/t/@mount_config") == {"min_data_ttl": 123, "max_data_ttl": 456}

    @authors("dave11ar")
    def test_mount_config_under_transaction(self):
        def check_both(field, value, **kwargs):
            assert get(f"//tmp/t/@mount_config/{field}", **kwargs) == value
            assert get(f"//tmp/t/@{field}", **kwargs) == value

        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        # init
        set("//tmp/t/@mount_config/min_data_ttl", 0)
        set("//tmp/t/@mount_config/max_data_ttl", 0)

        # commit transaction
        tx = start_transaction(timeout=60000)
        set("//tmp/t/@mount_config/min_data_ttl", 1, tx=tx)
        check_both(field="min_data_ttl", value=1, tx=tx)
        set("//tmp/t/@min_data_ttl", 2, tx=tx)
        check_both(field="min_data_ttl", value=2, tx=tx)

        commit_transaction(tx)
        check_both(field="min_data_ttl", value=2)

        # nested transactions
        tx = start_transaction(timeout=60000)
        set("//tmp/t/@mount_config/min_data_ttl", 3, tx=tx)
        tx_nested = start_transaction(tx=tx, timeout=60000)
        check_both(field="min_data_ttl", value=3, tx=tx_nested)
        set("//tmp/t/@mount_config/min_data_ttl", 4, tx=tx_nested)

        check_both(field="min_data_ttl", value=4, tx=tx_nested)
        check_both(field="min_data_ttl", value=3, tx=tx)
        commit_transaction(tx_nested)
        check_both(field="min_data_ttl", value=4, tx=tx)
        commit_transaction(tx)
        check_both(field="min_data_ttl", value=4)

        # aborted transactions
        tx = start_transaction(timeout=60000)
        set("//tmp/t/@mount_config/min_data_ttl", 5, tx=tx)
        set("//tmp/t/@max_data_ttl", 1, tx=tx)
        check_both(field="min_data_ttl", value=5, tx=tx)
        check_both(field="max_data_ttl", value=1, tx=tx)
        abort_transaction(tx)
        check_both(field="min_data_ttl", value=4)
        check_both(field="max_data_ttl", value=0)

        # concurrent transactions
        set("//tmp/t/@mount_config/max_data_ttl", 42)

        tx0 = start_transaction(timeout=60000)
        set("//tmp/t/@min_data_ttl", 6, tx=tx0)
        tx1 = start_transaction(timeout=60000)
        with raises_yt_error():
            set("//tmp/t/@max_data_ttl", 4, tx=tx1)

        commit_transaction(tx1)
        commit_transaction(tx0)

        check_both(field="min_data_ttl", value=6)
        check_both(field="max_data_ttl", value=42)

    @authors("gritukan")
    def test_suspend_tablet_cell(self):
        sync_create_cells(1)
        cell_id = ls("//sys/tablet_cells")[0]
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        assert not get(f"#{cell_id}/@suspended")

        insert_rows("//tmp/t", [{"key": 0, "value": "x"}])

        suspend_tablet_cells([cell_id])
        wait(lambda: get(f"#{cell_id}/@suspended"))
        with raises_yt_error("Tablet cell is decommissioned"):
            insert_rows("//tmp/t", [{"key": 1, "value": "y"}])

        resume_tablet_cells([cell_id])
        wait(lambda: not get(f"#{cell_id}/@suspended"))
        insert_rows("//tmp/t", [{"key": 2, "value": "z"}])

        expected = [{"key": 0, "value": "x"}, {"key": 2, "value": "z"}]
        assert_items_equal(select_rows("* from [//tmp/t]"), expected)

    @authors("alexelexa")
    @pytest.mark.ignore_in_opensource_ci
    def test_tablet_mount_attributes(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")

        def _check_tablet(tablet, mounted=True):
            assert (tablet.get("mount_time") is not None) == mounted
            if mounted:
                assert tablet.get("mount_revision") > 0
            else:
                assert tablet.get("mount_revision") is None

        tablet = get("//tmp/t/@tablets/0")
        _check_tablet(tablet, False)
        tablet_id = tablet["tablet_id"]
        tablet_by_id = get(f"#{tablet_id}/@")
        _check_tablet(tablet_by_id, False)

        sync_mount_table("//tmp/t")

        tablet = get("//tmp/t/@tablets/0")
        _check_tablet(tablet, True)
        tablet_by_id = get(f"#{tablet_id}/@")
        _check_tablet(tablet_by_id, True)

        sync_unmount_table("//tmp/t")

        tablet = get("//tmp/t/@tablets/0")
        _check_tablet(tablet, False)
        tablet_by_id = get(f"#{tablet_id}/@")
        _check_tablet(tablet_by_id, False)

    @authors("alexelexa")
    def test_null_column_mount(self):
        sync_create_cells(1)
        schema = make_schema([
            {"name": "key", "type": "string", "sort_order": "ascending"},
            {"name": "value", "type_v3": "null"}
        ], unique_keys=True)
        self._create_sorted_table("//tmp/t", schema=schema)

        with pytest.raises(YtError, match="Cannot mount table since it has column \"value\" with value type \"null\""):
            sync_mount_table("//tmp/t")

    @authors("alexelexa")
    def test_performance_counters_attribute(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")

        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 0, "value": "0"}])

        tablets = get("//tmp/t/@tablets")
        tablet_id = tablets[0]["tablet_id"]

        assert "performance_counters" in tablets[0]
        assert get("#" + tablet_id + "/@")["performance_counters"]

        set("//sys/@config/tablet_manager/add_perf_counters_to_tablets_attribute", False)

        assert "performance_counters" not in get("//tmp/t/@tablets")[0]
        assert not get("#" + tablet_id + "/@")["performance_counters"]

        tablet_performance_counters = get("//tmp/t/@tablet_performance_counters")
        assert len(tablet_performance_counters) == len(tablets)
        assert tablet_performance_counters[0]["tablet_id"] == tablet_id
        assert "dynamic_row_write_count" in get("#" + tablet_id + "/@performance_counters")

    @authors("atalmenev")
    def test_originator_tablets(self):
        sync_create_cells(1)
        self._create_sorted_table(
            "//tmp/t",
            tablet_balancer_config={"enable_auto_reshard": False}
        )
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 0, "value": "f"}, {"key": 103, "value": "FF"}])

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        assert get(f"#{tablet_id}/@originator_tablets") == []

        sync_unmount_table("//tmp/t")
        sync_reshard_table("//tmp/t", [[], [100]])

        def _check_originators(actual_originator_tablets, expected_tablet_ids):
            return {t["tablet_id"] for t in actual_originator_tablets} == {*expected_tablet_ids}

        tablet_ids = [tablet["tablet_id"] for tablet in get("//tmp/t/@tablets")]
        originator_tablets = get(f"#{tablet_ids[0]}/@originator_tablets")
        assert _check_originators(originator_tablets, [tablet_id])

        originator_tablets = get(f"#{tablet_ids[1]}/@originator_tablets")
        assert _check_originators(originator_tablets, [tablet_id])

        sync_reshard_table("//tmp/t", [[]])

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        originator_tablets = get(f"#{tablet_id}/@originator_tablets")
        assert _check_originators(originator_tablets, tablet_ids)

    @authors("atalmenev", "dave11ar")
    def test_originator_tablet_size(self):
        sync_create_cells(1)

        self._create_sorted_table(
            "//tmp/t",
            pivot_keys=[[]] + [[pivot] for pivot in [3, 5, 7, 10, 15]],
            compression_codec="none",
            enable_compaction_and_partitioning=False,
            tablet_balancer_config={"enable_auto_reshard": False}
        )

        sync_mount_table("//tmp/t")

        insert_rows("//tmp/t", [{"key": i, "value": "xx"} for i in range(20)])
        sync_unmount_table("//tmp/t")

        chunk_sizes = [
            get(f"#{chunk_id}/@compressed_data_size")
            for chunk_id in get("//tmp/t/@chunk_ids")
        ]

        left_share = [(size + 1) // 2 for size in chunk_sizes]
        right_share = [size // 2 for size in chunk_sizes]

        @dataclass(kw_only=True)
        class Originator:
            chunks: list[int]
            inherited_size: int

        @dataclass(kw_only=True)
        class Tablet:
            originators: list[Originator]

        def _check_size(tablet_ids, expected_tablets):
            for tablet_id, expected_tablet in zip(tablet_ids, expected_tablets, strict=True):
                originators = get(f"#{tablet_id}/@originator_tablets")
                for originator, expected in zip(originators, expected_tablet.originators, strict=True):
                    assert originator["originator_compressed_data_size"] == sum(chunk_sizes[i] for i in expected.chunks)
                    assert originator["inherited_compressed_data_size"] == expected.inherited_size

        # old_pivot_keys 0          3          5          7          10         15         20
        # old_tablets    | tablet_0 | tablet_1 | tablet_2 | tablet_3 | tablet_4 | tablet_5 |
        #
        # chunks         | chunk_0  | chunk_1  | chunk_2  | chunk_3  | chunk_4  | chunk_5  |
        #                     \      /        \      |       /   \         |         |
        # new_pivot_keys 0                4                   8                            20
        # new_tablets    |    tablet_0    |     tablet_1      |          tablet_2          |

        sync_reshard_table("//tmp/t", [[]] + [[pivot] for pivot in [4, 8]])

        tablet_ids = [tablet["tablet_id"] for tablet in get("//tmp/t/@tablets")]

        _check_size(tablet_ids, [
            Tablet(originators=[
                Originator(chunks=[0], inherited_size=chunk_sizes[0]),
                Originator(chunks=[1], inherited_size=left_share[1]),
            ]),
            Tablet(originators=[
                Originator(chunks=[1], inherited_size=right_share[1]),
                Originator(chunks=[2], inherited_size=chunk_sizes[2]),
                Originator(chunks=[3], inherited_size=left_share[3]),
            ]),
            Tablet(originators=[
                Originator(chunks=[3], inherited_size=right_share[3]),
                Originator(chunks=[4], inherited_size=chunk_sizes[4]),
                Originator(chunks=[5], inherited_size=chunk_sizes[5]),
            ]),
        ])

        # old_pivot_keys 0                     4                      8                                                20
        # old_tablets    |      tablet_0       |       tablet_1       |                   tablet_2                     |
        #
        #                0                3          5          7                    10                      15        20
        # chunks         |     chunk_0    | chunk_1  | chunk_2  |      chunk_3       |        chunk_4        | chunk_5 |
        #                      |       \    /      \    /     \     /         \                   |         \     |
        # new_pivot_keys 0          2          4           6              9          10                    14          20
        # new_tablets    | tablet_0 | tablet_1 | tablet_2  |  tablet_3    | tablet_4  |        tablet_5     |  tablet_6 |

        sync_reshard_table("//tmp/t", [[]] + [[pivot] for pivot in [2, 4, 6, 9, 10, 14]])

        tablet_ids = [tablet["tablet_id"] for tablet in get("//tmp/t/@tablets")]
        _check_size(tablet_ids, [
            Tablet(originators=[Originator(chunks=[0, 1], inherited_size=left_share[0])]),
            Tablet(originators=[Originator(chunks=[0, 1], inherited_size=right_share[0] + chunk_sizes[1])]),
            Tablet(originators=[Originator(chunks=[1, 2, 3], inherited_size=chunk_sizes[1] + left_share[2])]),
            Tablet(originators=[
                Originator(chunks=[1, 2, 3], inherited_size=right_share[2] + chunk_sizes[3]),
                Originator(chunks=[3, 4, 5], inherited_size=left_share[3]),
            ]),
            Tablet(originators=[Originator(chunks=[3, 4, 5], inherited_size=right_share[3])]),
            Tablet(originators=[Originator(chunks=[3, 4, 5], inherited_size=left_share[4])]),
            Tablet(originators=[Originator(chunks=[3, 4, 5], inherited_size=right_share[4] + chunk_sizes[5])]),
        ])

        # Split old tablets [4, 6) and [6, 9) into [4, 5), [5, 7), and [7, 9).
        sync_reshard_table("//tmp/t", [[4], [5], [7]], first_tablet_index=2, last_tablet_index=3)
        tablet_ids = [tablet["tablet_id"] for tablet in get("//tmp/t/@tablets")]
        _check_size(tablet_ids[2:5], [
            Tablet(originators=[Originator(chunks=[1, 2], inherited_size=chunk_sizes[1])]),
            Tablet(originators=[
                Originator(chunks=[1, 2], inherited_size=chunk_sizes[2]),
                Originator(chunks=[2, 3], inherited_size=chunk_sizes[2]),
            ]),
            Tablet(originators=[Originator(chunks=[2, 3], inherited_size=chunk_sizes[3])]),
        ])

    @authors("atalmenev")
    def test_reshard_many_to_many_tablets(self):
        sync_create_cells(1)

        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": i, "value": "Press F"} for i in range(100000)])
        sync_unmount_table("//tmp/t")

        first_pivot_keys = [[]] + [[i] for i in range(2, 10000, 2)]
        second_pivot_keys = [[]] + [[i] for i in range(1, 10000, 2)]

        start_time = time.time()
        sync_reshard_table("//tmp/t", first_pivot_keys)
        sync_reshard_table("//tmp/t", second_pivot_keys)
        delta = time.time() - start_time
        assert delta < 15

    @authors("alexelexa")
    def test_bundle_ban(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        rows = [{"key": 0, "value": "0"}]
        keys = [{"key": r["key"]} for r in rows]
        insert_rows("//tmp/t", rows)
        assert lookup_rows("//tmp/t", keys) == rows
        assert select_rows("* from [//tmp/t]") == rows

        set(
            "//sys/tablet_cell_bundles/default/@dynamic_options/ban_message",
            "I'm banned",
        )

        def check_error(func):
            try:
                func()
                return False
            except YtError as e:
                return e.contains_code(yt_error_codes.BundleIsBanned)

        wait(lambda: check_error(lambda: insert_rows("//tmp/t", rows)))
        assert check_error(lambda: lookup_rows("//tmp/t", keys))
        assert check_error(lambda: select_rows("* from [//tmp/t]"))

        remove("//sys/tablet_cell_bundles/default/@dynamic_options/ban_message")

        row = {"key": 1, "value": "1"}
        rows.append(row)
        keys = [{"key": r["key"]} for r in rows]

        def check_no_error(func):
            try:
                func()
                return True
            except YtError:
                return False

        wait(lambda: check_no_error(lambda: insert_rows("//tmp/t", [row])))
        assert lookup_rows("//tmp/t", keys) == rows
        assert select_rows("* from [//tmp/t]") == rows

    @authors("atalmenev")
    def test_ban_user_in_bundle(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")
        create_user("robot-yt")

        rows = [{"key": 0, "value": "A"}]
        keys = [{"key": 0}]
        insert_rows("//tmp/t", rows, authenticated_user="robot-yt")
        assert lookup_rows("//tmp/t", keys,  authenticated_user="robot-yt") == rows
        assert select_rows("* from [//tmp/t]", authenticated_user="robot-yt") == rows

        def _update_user_ban(**attributes):
            update_nodes_dynamic_config({
                "tablet_node": {
                    "user_ban": attributes
                },
            })

        ban_message = "You are banned"
        _update_user_ban(
            ban_message=ban_message,
            banned_user_regex="robot-[a-z].*",
            failure_probability=1.0)

        with raises_yt_error(ban_message):
            insert_rows("//tmp/t", rows, authenticated_user="robot-yt")

        with raises_yt_error(ban_message):
            lookup_rows("//tmp/t", keys, authenticated_user="robot-yt")

        with raises_yt_error(ban_message):
            select_rows("* from [//tmp/t]", authenticated_user="robot-yt")

        insert_rows("//tmp/t", rows)
        assert lookup_rows("//tmp/t", keys) == rows
        assert select_rows("* from [//tmp/t]") == rows

        current_config = get("//sys/cluster_nodes/@config")
        update_inplace(current_config["%true"], patch={
            "tablet_node": {
                "user_ban": {
                    "banned_user_regex": "robot-[a-z",
                },
            },
        })

        set("//sys/cluster_nodes/@config", current_config)
        time.sleep(1.0)
        assert lookup_rows("//tmp/t", keys) == rows

        _update_user_ban(
            banned_user_regex="robot-[a-z].*",
            allowed_users=["robot-yt"])
        insert_rows("//tmp/t", rows, authenticated_user="robot-yt")

    @authors("akozhikhov")
    def test_batched_get_tablet_infos(self):
        cell_ids = sync_create_cells(22)
        node_addresses = [get("#{}/@peers/0/address".format(cell_id)) for cell_id in cell_ids]
        slots_per_node = 4
        assert len(builtins.set(node_addresses)) > (22 // slots_per_node)

        self._create_ordered_table("//tmp/t")
        sync_reshard_table("//tmp/t", 22)
        for i in range(22):
            sync_mount_table("//tmp/t", first_tablet_index=i, last_tablet_index=i, cell_id=cell_ids[i])

        for i in range(22):
            rows = [{"$tablet_index": i, "key": j, "value": str(j)} for j in range(i)]
            insert_rows("//tmp/t", rows)

        tablet_indexes = list(range(22))
        shuffle(tablet_indexes)
        tablet_infos = get_tablet_infos("//tmp/t", tablet_indexes)
        assert len(tablet_infos["tablets"]) == 22
        for i in range(22):
            assert tablet_infos["tablets"][i]["total_row_count"] == tablet_indexes[i]

    @authors("alexelexa")
    def test_max_chunks_per_tablet(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 0, "value": "0"}])
        sync_flush_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 1, "value": "0"}])
        sync_unmount_table("//tmp/t")
        tablet_id = get("//tmp/t/@tablets/0/tablet_id")

        chunk_count = get(f"#{tablet_id}/@statistics/chunk_count")
        assert chunk_count > 1

        set("//sys/@config/tablet_manager/max_chunks_per_mounted_tablet", 1)

        with pytest.raises(YtError, match=f"Cannot mount tablet {tablet_id} since it has too many chunks"):
            sync_mount_table("//tmp/t")

        set("//sys/@config/tablet_manager/max_chunks_per_mounted_tablet", 5)
        assert chunk_count < 5

        sync_mount_table("//tmp/t")

    @authors("atalmenev")
    def test_max_chunk_size(self):
        sync_create_cells(1)
        create_user("user")
        KB = 1024

        self._create_sorted_table("//tmp/t", dynamic=False)
        set("//tmp/t/@compression_codec", "none")

        rows = [{"key": key, "value": self._get_random_string(KB)} for key in range(1, 100)]
        write_table(
            "//tmp/t",
            rows,
            table_writer={"block_size": 10 * KB, "desired_chunk_size": 100 * KB},
        )

        set("//tmp/t/@acl/end", make_ace("allow", "user", "mount"))
        set("//tmp/t/@max_unversioned_block_size", 1 * KB)
        set("//sys/@config/tablet_manager/max_unversioned_chunk_size", 1000 * KB)

        alter_table("//tmp/t", dynamic=True)

        leader_address = get_active_primary_master_leader_address(self)
        leader_profiler = profiler_factory().at_primary_master(leader_address)
        user_counter = leader_profiler.counter(
            "tablet_server/chunk_constraint_validation_errors",
            tags={"user": "user"}
        )

        sync_mount_table("//tmp/t", authenticated_user="user")
        sync_unmount_table("//tmp/t")

        if not self.is_multicell():
            wait(lambda: user_counter.get_delta() == 1)

        set("//sys/@config/tablet_manager/enable_unversioned_chunk_constraint_validation", True)

        with raises_yt_error("Cannot mount tablet .* since it has chunks with too large block size"):
            sync_mount_table("//tmp/t", authenticated_user="user")

        if not self.is_multicell():
            wait(lambda: user_counter.get_delta() == 2)

        set("//sys/users/user/@suppress_dynamic_table_chunk_size_validation", True)
        sync_mount_table("//tmp/t", authenticated_user="user")
        sync_unmount_table("//tmp/t")

        if not self.is_multicell():
            wait(lambda: user_counter.get_delta() == 3)

        with raises_yt_error("Cannot mount tablet .* since it has chunks with too large block size"):
            sync_mount_table("//tmp/t")

        set("//sys/users/user/@suppress_dynamic_table_chunk_size_validation", False)

        set("//tmp/t/@max_unversioned_block_size", 100 * KB)
        set("//sys/@config/tablet_manager/max_unversioned_chunk_size", 1 * KB)

        with raises_yt_error("Cannot mount tablet .* since it has too large chunks"):
            sync_mount_table("//tmp/t", authenticated_user="user")

        if not self.is_multicell():
            wait(lambda: user_counter.get_delta() == 4)

        set("//sys/users/user/@suppress_dynamic_table_chunk_size_validation", True)
        sync_mount_table("//tmp/t", authenticated_user="user")
        sync_unmount_table("//tmp/t")

        if not self.is_multicell():
            wait(lambda: user_counter.get_delta() == 5)

        with raises_yt_error("Cannot mount tablet .* since it has too large chunks"):
            sync_mount_table("//tmp/t")

        set("//sys/users/user/@suppress_dynamic_table_chunk_size_validation", False)
        set("//sys/@config/tablet_manager/max_unversioned_chunk_size", 1000 * KB)
        sync_mount_table("//tmp/t", authenticated_user="user")

        if not self.is_multicell():
            time.sleep(1)
            assert user_counter.get_delta() == 5

    @authors("atalmenev")
    def test_max_chunk_size_validation_ordered_table(self):
        sync_create_cells(1)
        KB = 1024

        self._create_ordered_table("//tmp/t", dynamic=False)
        set("//tmp/t/@compression_codec", "none")

        rows = [{"key": key, "value": self._get_random_string(KB)} for key in range(1, 100)]
        write_table(
            "//tmp/t",
            rows,
            table_writer={"block_size": 10 * KB, "desired_chunk_size": 100 * KB},
        )

        set("//tmp/t/@max_unversioned_block_size", 1 * KB)
        set("//sys/@config/tablet_manager/max_unversioned_chunk_size", 5 * KB)

        alter_table("//tmp/t", dynamic=True)

        sync_mount_table("//tmp/t")
        sync_unmount_table("//tmp/t")

        set("//sys/@config/tablet_manager/enable_unversioned_chunk_constraint_validation", True)

        sync_mount_table("//tmp/t")

    @authors("atalmenev")
    def test_table_values_size_validation(self):
        sync_create_cells(1)
        MB = 1024 * 1024

        self._create_sorted_table("//tmp/t", dynamic=False)
        set("//tmp/t/@compression_codec", "none")

        rows = [{"key": 1, "value": "A" * (17 * MB)}]
        write_table(
            "//tmp/t",
            rows,
            table_writer={"max_row_weight": 20 * MB}
        )

        alter_table("//tmp/t", dynamic=True)

        sync_mount_table("//tmp/t")
        sync_unmount_table("//tmp/t")

        set("//sys/@config/tablet_manager/enable_unversioned_chunk_constraint_validation", True)

        with raises_yt_error("Cannot mount tablet .* since chunk .* has too large row or value size"):
            sync_mount_table("//tmp/t")

    @authors("dave11ar")
    def test_errors_expiration(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        self._setup_flush_error("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        address = get_tablet_leader_address(tablet_id)

        def _get_errors():
            orchid = self._find_tablet_orchid(address, tablet_id)
            return orchid["errors"]

        set("//tmp/t/@enable_compaction_and_partitioning", False)
        remount_table("//tmp/t")

        wait(lambda: bool(_get_errors()))

        update_nodes_dynamic_config({
            "tablet_node": {
                "error_manager": {
                    "error_expiration_timeout": 1,
                },
            },
        })

        wait(lambda: not bool(_get_errors()))

    @authors("gryzlov-ad")
    def test_custom_runtime_data(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        assert not exists("//tmp/t/@custom_runtime_data")

        def get_tablet_custom_runtime_data():
            return get(f"//sys/tablets/{tablet_id}/orchid/custom_runtime_data", default=None)

        def set_custom_runtime_data(table, value):
            set(f"{table}/@custom_runtime_data", value)
            assert get(f"{table}/@custom_runtime_data") == value

        def check_custom_runtime_data_delivery(value):
            set_custom_runtime_data("//tmp/t", value)
            wait(lambda: get_tablet_custom_runtime_data() == value)

        check_custom_runtime_data_delivery(yson.YsonEntity())
        check_custom_runtime_data_delivery({"hello" : "world"})

        latest_data = {"goodbye": "world"}
        check_custom_runtime_data_delivery(latest_data)

        sync_unmount_table("//tmp/t")
        sync_mount_table("//tmp/t")

        assert get_tablet_custom_runtime_data() == latest_data

        with self.CellsDisabled(clusters=["primary"], tablet_bundles=["default"]):
            pass

        assert get_tablet_custom_runtime_data() == latest_data

        remove("//tmp/t/@custom_runtime_data")
        wait(lambda: get_tablet_custom_runtime_data() is None)

        create("table", "//tmp/t_static")
        set_custom_runtime_data("//tmp/t_static", {"salut": "le monde"})

    @authors("alexelexa")
    @pytest.mark.parametrize("is_sorted", [True, False])
    def test_tablet_orchid(self, is_sorted):
        sync_create_cells(1)
        if is_sorted:
            self._create_sorted_table("//tmp/t")
        else:
            self._create_ordered_table("//tmp/t")
        sync_mount_table("//tmp/t")

        tablet_id = get("//tmp/t/@tablets/0/tablet_id")

        mount_revision = get(f"//sys/tablets/{tablet_id}/orchid/mount_revision")
        mount_time = get(f"//sys/tablets/{tablet_id}/orchid/mount_time")

        assert mount_revision == get("//tmp/t/@tablets/0/mount_revision")
        assert mount_time >= get("//tmp/t/@tablets/0/mount_time")

        sync_unmount_table("//tmp/t")
        sync_mount_table("//tmp/t")

        new_mount_revision = get(f"//sys/tablets/{tablet_id}/orchid/mount_revision")
        new_mount_time = get(f"//sys/tablets/{tablet_id}/orchid/mount_time")

        assert mount_revision < new_mount_revision
        assert mount_time < new_mount_time
        assert new_mount_revision == get("//tmp/t/@tablets/0/mount_revision")
        assert new_mount_time >= get("//tmp/t/@tablets/0/mount_time")

    @authors("ifsmirnov")
    def test_link_to_tablet(self):
        cell_id = sync_create_cells(1)[0]
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")
        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        leader_address = get(f"#{cell_id}/@peers/0/address")

        # YT-25500.
        if self.ENABLE_TMP_PORTAL:
            return

        link(f"#{tablet_id}", "//tmp/tablet")
        assert get("//tmp/tablet/orchid/state") == "mounted"

        if self.NUM_SECONDARY_MASTER_CELLS == 1:
            link(f"//sys/tablets/{tablet_id}", "//tmp/tablet", force=True)
            assert get("//tmp/tablet/orchid/state") == "mounted"

        link(f"#{tablet_id}/orchid", "//tmp/tablet_orchid")
        assert get("//tmp/tablet_orchid/state") == "mounted"

        link(f"#{cell_id}/orchid/tablets/{tablet_id}", "//tmp/tablet_orchid", force=True)
        assert get("//tmp/tablet_orchid/state") == "mounted"

        link(f"//sys/cluster_nodes/{leader_address}/orchid/tablet_cells/{cell_id}/tablets/{tablet_id}", "//tmp/tablet", force=True)
        assert get("//tmp/tablet/state") == "mounted"

    @authors("danilalexeev")
    def test_chunk_count_limit_reached_yt27645(self):
        create_account("account")
        set("//sys/accounts/account/@resource_limits/chunk_count", 0)
        set("//sys/accounts/account/@resource_limits/node_count", 10000)

        create_tablet_cell_bundle(
            "custom",
            attributes={"options": {"changelog_account": "account"}})

        cell_id = create_tablet_cell(attributes={"tablet_cell_bundle": "custom"})
        wait(lambda: exists(f"#{cell_id}/changelogs"))

        with pytest.raises(WaitFailed):
            wait(lambda: get(f"#{cell_id}/changelogs/@count") > 5, timeout=5)

        assert get(f"#{cell_id}/@health") == "failed"

        set("//sys/accounts/account/@resource_limits/chunk_count", 10000)
        wait_for_cells([cell_id])

    @authors("ifsmirnov")
    def test_cell_diagnostic_errors(self):
        cell_id = sync_create_cells(1)[0]

        def _check():
            path = f"#{cell_id}/@peers/0/last_hydra_restart_reason"
            if not exists(path):
                return False
            error = YtError.from_dict(get(path))
            return error.find_matching_error(yt_error_codes.AccountLimitExceeded)

        create_account("foo", empty=True)
        set("//sys/tablet_cell_bundles/default/@options/changelog_account", "foo")
        wait(_check)

    HEALTH_HISTORY_MAX_SIZE_CONFIG_PATH = "//sys/@config/cell_manager/cell_health_history_max_size"
    HEALTH_HISTORY_EXPIRATION_TIME_CONFIG_PATH = "//sys/@config/cell_manager/cell_health_history_expiration_time"

    def _prepare_health_history_cell(self):
        set(self.HEALTH_HISTORY_MAX_SIZE_CONFIG_PATH, 100)
        set(self.HEALTH_HISTORY_EXPIRATION_TIME_CONFIG_PATH, 7 * 24 * 60 * 60 * 1000)
        for node in ls("//sys/tablet_nodes")[:2]:
            set(f"//sys/cluster_nodes/{node}/@user_tags", ["health_history"])
        create_tablet_cell_bundle("health_history", attributes={
            "options": {"peer_count": 2},
            "node_tag_filter": "health_history",
        })
        cell_id = sync_create_cells(1, tablet_cell_bundle="health_history")[0]
        cell_path = f"//sys/tablet_cells/{cell_id}"
        wait(lambda: get(f"{cell_path}/@health") == "good")
        set(self.HEALTH_HISTORY_MAX_SIZE_CONFIG_PATH, 0)
        wait(lambda: get(f"{cell_path}/@health_history") == [])
        set(self.HEALTH_HISTORY_MAX_SIZE_CONFIG_PATH, 100)
        return cell_path

    @contextmanager
    def _tablet_cells_disabled_on_peer(self, cell_path, peer_id):
        address = get(f"{cell_path}/@peers/{peer_id}/address")
        disable_tablet_cells_on_node(address, "test cell health history")
        try:
            yield
        finally:
            enable_tablet_cells_on_node(address)

    def _wait_for_health_history(self, cell_path, expected_healths):
        def check():
            history = get(f"{cell_path}/@health_history")
            return [item["health"] for item in history][-len(expected_healths):] == expected_healths

        wait(check)
        return get(f"{cell_path}/@health_history")

    def _wait_for_last_health_history_item(self, cell_path, expected_health):
        def check():
            history = get(f"{cell_path}/@health_history")
            return history and history[-1]["health"] == expected_health

        wait(check)

    @authors("fomasha")
    def test_cell_health_history_transitions(self):
        cell_path = self._prepare_health_history_cell()
        leading_peer_id = get(f"{cell_path}/@leading_peer_id")
        following_peer_id = 1 - leading_peer_id

        with self._tablet_cells_disabled_on_peer(cell_path, following_peer_id):
            wait(lambda: get(f"{cell_path}/@health") == "degraded")
            self._wait_for_health_history(cell_path, ["degraded"])

            with self._tablet_cells_disabled_on_peer(cell_path, leading_peer_id):
                wait(lambda: get(f"{cell_path}/@health") == "failed")
                self._wait_for_health_history(cell_path, ["degraded", "failed"])

        wait(lambda: get(f"{cell_path}/@health") == "good")
        wait(lambda: get(f"{cell_path}/@health_history")[-1]["health"] == "good")
        history = get(f"{cell_path}/@health_history")
        healths = [item["health"] for item in history]
        assert any(
            healths[index:index + 2] == ["degraded", "failed"]
            for index in range(len(healths) - 1)
        )
        assert healths[-1] == "good"
        assert all(lhs["time"] < rhs["time"] for lhs, rhs in zip(history, history[1:]))

    @authors("fomasha")
    def test_cell_health_history_limits(self):
        cell_path = self._prepare_health_history_cell()
        set(self.HEALTH_HISTORY_MAX_SIZE_CONFIG_PATH, 2)

        with self._tablet_cells_disabled_on_peer(cell_path, get(f"{cell_path}/@leading_peer_id")):
            wait(lambda: get(f"{cell_path}/@health") == "failed")
            self._wait_for_last_health_history_item(cell_path, "failed")
        wait(lambda: get(f"{cell_path}/@health") == "good")
        self._wait_for_last_health_history_item(cell_path, "good")

        with self._tablet_cells_disabled_on_peer(cell_path, get(f"{cell_path}/@leading_peer_id")):
            wait(lambda: get(f"{cell_path}/@health") == "failed")
            self._wait_for_last_health_history_item(cell_path, "failed")
            history = get(f"{cell_path}/@health_history")
            assert len(history) == 2

            set(self.HEALTH_HISTORY_EXPIRATION_TIME_CONFIG_PATH, 0)
            oldest_item_time = history[0]["time"]
            wait(lambda: all(
                item["time"] != oldest_item_time
                for item in get(f"{cell_path}/@health_history")
            ))

    @authors("sabdenovch")
    def test_chunk_prolongation(self):
        set("//sys/@config/chunk_manager/chunk_prolongator/enable", True)
        sync_create_cells(1)
        create("table", "//tmp/a", attributes={
            "dynamic": True,
            "schema": [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type_v3": {"type_name": "list", "item": "int64"}},
            ],
            "mount_config": {
                "enable_chunk_prolongation": True,
            }
        })
        sync_mount_table("//tmp/a")
        insert_rows("//tmp/a", [{"key": 0, "value": list(range(5))}])
        sync_flush_table("//tmp/a")
        initial_chunk_id = get("//tmp/a/@chunk_ids/0")
        tablet_id = get("//tmp/a/@tablets/0/tablet_id")

        set("//tmp/a/@forced_compaction_revision", 1)
        remount_table("//tmp/a")
        wait(lambda: get("//tmp/a/@chunk_ids/0") != initial_chunk_id)

        assert exists(f"#{initial_chunk_id}")
        wait(lambda: [initial_chunk_id] == get(f"#{tablet_id}/orchid/prolonged_chunk_ids"))

        set("//tmp/a/@forced_compaction_revision", 1)
        remount_table("//tmp/a")
        wait(lambda: not exists(f"#{initial_chunk_id}"))
        wait(lambda: initial_chunk_id not in get(f"#{tablet_id}/orchid/prolonged_chunk_ids"))

        assert get(f"#{tablet_id}/orchid/prolonged_chunk_ids") != []
        sync_unmount_table("//tmp/a", force=True)
        tablet_id = get("//tmp/a/@tablets/0/tablet_id")
        assert get(f"#{tablet_id}/@prolonged_chunk_count") == 0

    @authors("sabdenovch")
    def test_chunk_view_prolongation(self):
        set("//sys/@config/chunk_manager/chunk_prolongator/enable", True)
        sync_create_cells(1)
        create("table", "//tmp/a", attributes={
            "dynamic": True,
            "schema": [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "int64"},
            ],
            "mount_config": {
                "enable_chunk_prolongation": True,
                "min_data_ttl": 0,
                "max_data_ttl": 0,
                "min_data_versions": 0,
                "max_data_versions": 0,
            },
        })
        sync_mount_table("//tmp/a")
        insert_rows("//tmp/a", [{"key": i, "value": 0} for i in range(9)])
        sync_unmount_table("//tmp/a")
        initial_chunk_id = get("//tmp/a/@chunk_ids/0")

        # Single chunk behind three chunk views, two in the first tablet, one in the second.
        # Cut the middle out of the chunk to prevent chunk views from remerging.
        sync_reshard_table("//tmp/a", [[], [2], [3], [6]])
        set("//tmp/a/@forced_compaction_revision", 1)
        sync_mount_table("//tmp/a", first_tablet_index=1, last_tablet_index=1)
        wait(lambda: get("//tmp/a/@tablets/1/statistics/chunk_count") == 0)
        sync_unmount_table("//tmp/a", first_tablet_index=1, last_tablet_index=1)
        set("//tmp/a/@mount_config", {"enable_chunk_prolongation": True})
        sync_reshard_table("//tmp/a", [[], [6]])
        first_tablet_id = get("//tmp/a/@tablets/0/tablet_id")
        second_tablet_id = get("//tmp/a/@tablets/1/tablet_id")

        chunk_tree = get(f"#{get('//tmp/a/@chunk_list_id')}/@tree")
        assert chunk_tree[0][0].attributes["type"] == "chunk_view"
        assert list(chunk_tree[0][0]) == [initial_chunk_id]
        assert chunk_tree[0][1].attributes["type"] == "chunk_view"
        assert list(chunk_tree[0][1]) == [initial_chunk_id]
        assert chunk_tree[1][0].attributes["type"] == "chunk_view"
        assert list(chunk_tree[1][0]) == [initial_chunk_id]

        # Tablet node should handle a chunk being "prolonged twice".
        # Master should handle same chunk being prolonged and deprolonged by two tablets.
        set("//tmp/a/@forced_compaction_revision", 1)
        sync_mount_table("//tmp/a")
        wait(lambda: initial_chunk_id not in get("//tmp/a/@chunk_ids"))
        assert exists(f"#{initial_chunk_id}")
        wait(lambda: [initial_chunk_id] == get(f"#{first_tablet_id}/orchid/prolonged_chunk_ids"))
        wait(lambda: [initial_chunk_id] == get(f"#{second_tablet_id}/orchid/prolonged_chunk_ids"))

        set("//tmp/a/@forced_compaction_revision", 1)
        remount_table("//tmp/a")
        wait(lambda: not exists(f"#{initial_chunk_id}"))
        wait(lambda: initial_chunk_id not in get(f"#{first_tablet_id}/orchid/prolonged_chunk_ids"))
        wait(lambda: initial_chunk_id not in get(f"#{second_tablet_id}/orchid/prolonged_chunk_ids"))


##################################################################


class TestDynamicTablesErasureJournals(TestDynamicTablesSingleCell):
    ENABLE_MULTIDAEMON = False  # There are component restarts in the base class.
    NUM_NODES = 8

    def setup_method(self, method):
        super(DynamicTablesSingleCellBase, self).setup_method(method)
        set(
            "//sys/tablet_cell_bundles/default/@options",
            {
                "changelog_account": "sys",
                "changelog_erasure_codec": "isa_reed_solomon_3_3",
                "changelog_replication_factor": 1,
                "changelog_read_quorum": 4,
                "changelog_write_quorum": 5,
                "snapshot_account": "sys",
                "snapshot_replication_factor": 3,
            },
        )


##################################################################


class TestDynamicTablesHighParityErasureJournals(DynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_NODES = 10

    DELTA_NODE_CONFIG = {
        "tablet_node": {
            "hydra_manager": {"snapshot_build_period": 100000000},
            "changelogs": {"writer": {"validate_erasure_coding": True}},
        },
    }

    @authors("savrus")
    @pytest.mark.parametrize("erasure_codec, read_quorum, write_quorum", [
        ("reed_solomon_3_3", 4, 5),
        ("reed_solomon_4_6", 5, 9),
        ("reed_solomon_5_5", 6, 9),
    ])
    def test_tablet_cell_journal_recovery(self, erasure_codec, read_quorum, write_quorum):
        set("//sys/tablet_cell_bundles/default/@options", {
            "changelog_account": "sys",
            "changelog_erasure_codec": erasure_codec,
            "changelog_replication_factor": 1,
            "changelog_read_quorum": read_quorum,
            "changelog_write_quorum": write_quorum,
            "snapshot_account": "sys",
            "snapshot_replication_factor": 3,
        })
        cell_id = sync_create_cells(1)[0]
        self._create_sorted_table("//tmp/t", mount_config={"enable_store_flush": False})
        sync_mount_table("//tmp/t", cell_id=cell_id)

        snapshot_id = build_snapshot(cell_id=cell_id)
        wait(lambda: get(f"#{cell_id}/@max_snapshot_id") == snapshot_id)
        rows = [{"key": key, "value": f"value-{key}"} for key in range(20)]
        insert_rows("//tmp/t", rows)
        assert lookup_rows("//tmp/t", [{"key": key} for key in range(20)]) == rows
        assert get("//tmp/t/@chunk_ids") == []

        changelogs_path = f"//sys/tablet_cells/{cell_id}/changelogs"
        changelogs = ls(changelogs_path, attributes=["erasure_codec", "replication_factor", "read_quorum", "write_quorum"])
        assert changelogs
        for changelog in changelogs:
            assert changelog.attributes["erasure_codec"] == erasure_codec
            assert changelog.attributes["replication_factor"] == 1
            assert changelog.attributes["read_quorum"] == read_quorum
            assert changelog.attributes["write_quorum"] == write_quorum

        with self.CellsDisabled(clusters=["primary"], tablet_bundles=["default"]):
            assert get(f"#{cell_id}/@max_snapshot_id") == snapshot_id

        assert lookup_rows("//tmp/t", [{"key": key} for key in range(20)]) == rows
        insert_rows("//tmp/t", [{"key": 20, "value": "after-recovery"}])
        assert lookup_rows("//tmp/t", [{"key": 20}]) == [{"key": 20, "value": "after-recovery"}]


##################################################################


class TestDynamicTablesAvailability(DynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    USE_PERMISSION_CACHE = False

    DELTA_NODE_CONFIG = {
        "master_cache_service": {"capacity": 0}
    }

    @authors("savrus")
    def test_safe_mode(self):
        sync_create_cells(1)
        create_user("u")
        self._create_ordered_table("//tmp/t")
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 0, "value": "0"}], authenticated_user="u")
        set("//sys/@config/enable_safe_mode", True)
        with raises_yt_error("Access denied"):
            insert_rows("//tmp/t", [{"key": 0, "value": "0"}], authenticated_user="u")
        with raises_yt_error("Access denied"):
            trim_rows("//tmp/t", 0, 1, authenticated_user="u")
        assert select_rows("key, value from [//tmp/t]", authenticated_user="u") == [{"key": 0, "value": "0"}]
        set("//sys/@config/enable_safe_mode", False)
        trim_rows("//tmp/t", 0, 1, authenticated_user="u")
        insert_rows("//tmp/t", [{"key": 1, "value": "1"}], authenticated_user="u")
        assert select_rows("key, value from [//tmp/t]", authenticated_user="u") == [{"key": 1, "value": "1"}]

    @authors("savrus")
    def test_check_cluster_liveness(self):
        bundle_name = "b"
        create_tablet_cell_bundle(bundle_name)
        sync_create_cells(1, tablet_cell_bundle=bundle_name)
        wait(lambda : get("//sys/tablet_cell_bundles/{0}/@health".format(bundle_name)) == "good")

        check_cluster_liveness(check_tablet_cell_bundle=bundle_name)

        with self.CellsDisabled(clusters=["primary"], tablet_bundles=[bundle_name]):
            with raises_yt_error("Tablet cell bundle health subrequest failed"):
                check_cluster_liveness(check_tablet_cell_bundle=bundle_name)

##################################################################


class TestDynamicTablesMulticell(TestDynamicTablesSingleCell):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    @authors("savrus")
    def test_external_dynamic(self):
        cells = sync_create_cells(1)
        self._create_sorted_table("//tmp/t", external=True, external_cell_tag=12)
        assert get("//tmp/t/@external")
        cell_tag = get("//tmp/t/@external_cell_tag")
        table_id = get("//tmp/t/@id")

        driver = get_driver(2)
        assert get("#{0}/@dynamic".format(table_id), driver=driver)
        assert get("#{0}/@dynamic".format(table_id))

        sync_mount_table("//tmp/t")

        wait(lambda: get("//sys/tablet_cells/{0}/@tablet_count".format(cells[0]), driver=driver) == 1)
        wait(lambda: get("//sys/tablet_cells/{0}/@tablet_count".format(cells[0])) == 1)

        tablet = get("//tmp/t/@tablets/0")
        assert get("//sys/tablet_cells/{0}/@tablet_ids".format(cells[0]), driver=driver) == [tablet["tablet_id"]]
        assert get("//sys/tablet_cells/{0}/@tablet_ids".format(cells[0])) == [tablet["tablet_id"]]

        assert get("//sys/tablet_cells/{0}/@tablets".format(cells[0]), driver=driver) == {tablet["tablet_id"]: {"table_id": table_id}}
        assert get("//sys/tablet_cells/{0}/@tablets".format(cells[0])) == {tablet["tablet_id"]: {"table_id": table_id}}

        wait(
            lambda: get("//sys/tablet_cells/{0}/@multicell_statistics".format(cells[0]))[str(cell_tag)]["tablet_count"]
            == 1
        )
        wait(lambda: get("//sys/tablet_cells/{0}/@total_statistics".format(cells[0]))["tablet_count"] == 1)

        rows = [{"key": 0, "value": "0"}]
        keys = [{"key": r["key"]} for r in rows]
        insert_rows("//tmp/t", rows)
        assert lookup_rows("//tmp/t", keys) == rows

        sync_freeze_table("//tmp/t")

        wait(
            lambda: get("//tmp/t/@uncompressed_data_size")
            == get("#{}/@uncompressed_data_size".format(table_id), driver=driver)
        )

        sync_compact_table("//tmp/t")
        sync_unmount_table("//tmp/t")

        wait(
            lambda: get("//tmp/t/@uncompressed_data_size")
            == get("#{}/@uncompressed_data_size".format(table_id), driver=driver)
        )

    @authors("savrus")
    @pytest.mark.parametrize("freeze", [False, True])
    def test_mount_orphaned(self, freeze):
        self._create_sorted_table("//tmp/t")
        cell_id = sync_create_cells(1)[0]
        cell_path = "#" + cell_id

        removal_config_path = "//sys/@config/tablet_manager/tablet_cell_decommissioner/enable_tablet_cell_removal"
        set(removal_config_path, False)
        try:
            remove(cell_path)
            for cell_index in range(self.NUM_SECONDARY_MASTER_CELLS + 1):
                driver = get_driver(cell_index)
                wait(lambda: get(cell_path + "/@tablet_cell_life_stage", driver=driver) == "decommissioned")
            mount_table("//tmp/t", cell_id=cell_id, freeze=freeze)
        finally:
            set(removal_config_path, True)

        wait(lambda: not exists(cell_path))

        expected_state = "frozen" if freeze else "mounted"
        assert get("//tmp/t/@expected_tablet_state") == expected_state
        assert get("//tmp/t/@tablets/0/state") == "unmounted"

        actions = get("//sys/tablet_actions")
        assert len(actions) == 1
        assert get("#{0}/@state".format(list(actions)[0])) == "orphaned"

        sync_create_cells(1)
        wait_for_tablet_state("//tmp/t", expected_state)
        assert get("//tmp/t/@tablets/0/state") == expected_state

    @authors("ifsmirnov")
    def test_cannot_change_bundle_of_mounted_table(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")
        create_tablet_cell_bundle("b")
        with raises_yt_error("Cannot change tablet cell bundle"):
            set("//tmp/t/@tablet_cell_bundle", "b")

    @authors("ermolovd")
    def test_convert_null_to_yson_entity(self):
        # NB. For historical reasons nulls that are inserted in `any` columns are converted to yson entity objects.
        # Check YT-13469.
        sync_create_cells(1)
        schema = make_schema([
            {"name": "key", "type": "string", "sort_order": "ascending"},
            {"name": "value", "type": "any"}
        ], unique_keys=True)
        self._create_sorted_table("//tmp/t", schema=schema)
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": "foo", "value": None}])
        rows = select_rows("* from [//tmp/t] where is_null(value)")
        assert len(rows) == 0

        format = yson.YsonString(b"yson")
        format.attributes["enable_null_to_yson_entity_conversion"] = False
        insert_rows("//tmp/t", [{"key": "bar", "value": None}], input_format=format)
        rows = select_rows("* from [//tmp/t] where is_null(value)")
        assert rows == [{"key": "bar", "value": None}]

    @authors("ifsmirnov")
    def test_mount_config_copy_portal(self):
        if self.ENABLE_TMP_PORTAL or self.ENABLE_TMP_ROOTSTOCK:
            pytest.skip()

        create("portal_entrance", "//tmp/p", attributes={"exit_cell_tag": 11})
        create("table", "//tmp/t", attributes={"external_cell_tag": 12})
        set("//tmp/t/@mount_config/min_data_ttl", 123)
        copy("//tmp/t", "//tmp/p/t")
        assert get("//tmp/t/@shard_id") != get("//tmp/p/t/@shard_id")
        assert get("//tmp/p/t/@mount_config") == {"min_data_ttl": 123}
        set("//tmp/t/@mount_config/max_data_ttl", 456)
        assert get("//tmp/p/t/@mount_config") == {"min_data_ttl": 123}

    @authors("ifsmirnov")
    def test_remount_needed_tablet_count(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_reshard_table("//tmp/t", 10, uniform=True)
        sync_mount_table("//tmp/t", first_tablet_index=0, last_tablet_index=4)

        assert get("//tmp/t/@remount_needed_tablet_count") == 0

        set("//tmp/t/@mount_config/min_data_ttl", 0)
        assert get("//tmp/t/@remount_needed_tablet_count") == 5
        remount_table("//tmp/t")
        assert get("//tmp/t/@remount_needed_tablet_count") == 0

        set("//tmp/t/@max_data_ttl", 1)
        assert get("//tmp/t/@remount_needed_tablet_count") == 5
        remount_table("//tmp/t", first_tablet_index=0, last_tablet_index=1)
        assert get("//tmp/t/@remount_needed_tablet_count") == 3
        remount_table("//tmp/t", first_tablet_index=1, last_tablet_index=2)
        assert get("//tmp/t/@remount_needed_tablet_count") == 2

        sync_mount_table("//tmp/t")
        assert get("//tmp/t/@remount_needed_tablet_count") == 2
        remount_table("//tmp/t", first_tablet_index=3, last_tablet_index=3)
        assert get("//tmp/t/@remount_needed_tablet_count") == 1
        sync_unmount_table("//tmp/t")
        assert get("//tmp/t/@remount_needed_tablet_count") == 0


class TestDynamicTablesDecommissionStall(DynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2
    DELTA_NODE_CONFIG = {
        "logging": {
            "abort_on_alert": False,
        },
    }

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    @authors("savrus")
    def test_decommission_stall(self):
        cells = sync_create_cells(1)
        set("//sys/@config/tablet_manager/multicell_gossip/tablet_cell_statistics_gossip_period", 30 * 1000)

        self._create_sorted_table("//tmp/t", external=True, external_cell_tag=12)
        sync_mount_table("//tmp/t")

        driver = get_driver(2)
        set("//sys/@config/tablet_manager/tablet_cell_decommissioner/decommission_check_period", 5 * 1000,
            driver=driver)
        cell_path = "#{0}".format(cells[0])
        remove(cell_path)

        wait(lambda: not exists(cell_path))


class TestDynamicTablesPortal(TestDynamicTablesMulticell):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    ENABLE_TMP_PORTAL = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["cypress_node_host", "chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestDynamicTablesShardedTx(TestDynamicTablesPortal):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    NUM_SECONDARY_MASTER_CELLS = 3

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["transaction_coordinator"]},
    }


class TestDynamicTablesSequoia(TestDynamicTablesShardedTx):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
        "13": {"roles": ["transaction_coordinator", "sequoia_node_host"]},
    }


class TestDynamicTablesSequoiaAndMasterJournalReplicas(TestDynamicTablesMulticell):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    USE_SEQUOIA = True

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "chunk_manager": {
            "replica_approve_timeout": 5000,
            "sequoia_chunk_replicas": {
                "enable": True,
                "enable_sequoia_chunk_refresh": True,
                "schedule_chunk_seal_in_sequoia_refresh": True,
                "sequoia_chunk_refresh_period": 100,
                "batch_chunk_confirmation": True,
                "journal_chunk_replicas": {
                    "store_in_sequoia": True,
                    "replicas_percentage": 100,
                    "fetch_replicas_from_sequoia": True,
                    "store_sequoia_replicas_on_master": True,
                    "store_sequoia_replicas_on_master_percentage": 100,
                    "validate_sequoia_replicas_fetch": True,
                    "allow_extra_master_replicas_during_validation": False,
                },
            },
        },
    }


class TestDynamicTablesOnlySequoiaJournalReplicas(TestDynamicTablesSequoiaAndMasterJournalReplicas):
    ENABLE_MULTIDAEMON = False  # There are component restarts.

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "chunk_manager": {
            "replica_approve_timeout": 5000,
            "sequoia_chunk_replicas": {
                "enable": True,
                "enable_sequoia_chunk_refresh": True,
                "schedule_chunk_seal_in_sequoia_refresh": True,
                "sequoia_chunk_refresh_period": 100,
                "batch_chunk_confirmation": True,
                "journal_chunk_replicas": {
                    "store_in_sequoia": True,
                    "replicas_percentage": 100,
                    "fetch_replicas_from_sequoia": True,
                    "store_sequoia_replicas_on_master": False,
                    "process_removed_sequoia_replicas_on_master": False,
                    "validate_sequoia_replicas_fetch": False,
                },
            },
        },
    }


##################################################################


class TestDynamicTablesRpcProxy(TestDynamicTablesSingleCell):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True
    ENABLE_HTTP_PROXY = True

    DELTA_RPC_PROXY_CONFIG = {"cluster_connection": {"use_uniform_prepare_signatures": True}}

    DELTA_DYNAMIC_RPC_PROXY_CONFIG = {
        "use_worker_pool_for_bus_xfer": True,
    }

    @authors("gritukan")
    def test_suspend_tablet_cell(self):
        # Tablet cell suspension via RPC proxies is not supported.
        pass

    @authors("atalmenev")
    def test_table_path_in_max_value_error(self):
        sync_create_cells(1)

        self._create_sorted_table("//tmp/t_1")
        sync_mount_table("//tmp/t_1")
        set("//tmp/t_1/@compression_codec", "none")

        self._create_sorted_table("//tmp/t_2")
        sync_mount_table("//tmp/t_2")
        set("//tmp/t_2/@compression_codec", "none")

        MB = 1024 ** 2
        large_rows = [{"key": 0, "value": "F" * (17 * MB)}]
        small_rows = [{"key": 0, "value": "f" * (1 * MB)}]

        with raises_yt_error() as err:
            insert_rows("//tmp/t_1", large_rows, table_writer={"max_row_weight": 20 * MB})

        assert f'Value of type "string" is too long: length {17 * MB}, limit {16 * MB}' in str(err)
        assert "//tmp/t_1" in str(err)

        tx = start_transaction(type="tablet")
        insert_rows("//tmp/t_1", small_rows, table_writer={"max_row_weight": 20 * MB}, transaction_id=tx)
        insert_rows("//tmp/t_2", large_rows, table_writer={"max_row_weight": 20 * MB}, transaction_id=tx)

        with raises_yt_error() as err:
            commit_transaction(tx)

        assert f'Value of type "string" is too long: length {17 * MB}, limit {16 * MB}' in str(err)
        assert "//tmp/t_2" in str(err)


class TestDynamicTablesWithAbandoningLeaderLeaseDuringRecovery(DynamicTablesSingleCellBase):
    ENABLE_MULTIDAEMON = True
    DELTA_NODE_CONFIG = update(
        DynamicTablesSingleCellBase.DELTA_NODE_CONFIG,
        {
            "tablet_node": {
                "hydra_manager": {
                    "leader_lease_grace_delay": 6000,
                    "leader_lease_timeout": 5000,
                    "disable_leader_lease_grace_delay": False,
                }
            }
        }
    )

    def setup_method(self, method):
        super(DynamicTablesSingleCellBase, self).setup_method(method)
        set("//sys/@config/tablet_manager/abandon_leader_lease_during_recovery", True)


##################################################################


class TestTabletOrchid(DynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    DELTA_NODE_CONFIG = {
        "resource_limits": {
            "memory_limits": {
                "lookup_rows_cache": {
                    "type": "static",
                    "value": 1 * 1024 * 1024
                }
            }
        }
    }

    @authors("capone212")
    def test_at_tablet_snapshot(self):
        sync_create_cells(1)
        self._create_sorted_table("//tmp/t")
        sync_mount_table("//tmp/t")
        insert_rows("//tmp/t", [{"key": 0, "value": "test"}])
        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        node_address = get_tablet_leader_address(tablet_id)
        snapshot_tablet_ids = ls("//sys/cluster_nodes/" + node_address + "/orchid/tablet_snapshot_store")
        assert tablet_id in snapshot_tablet_ids
        tablet_snapshots = get("//sys/cluster_nodes/" + node_address + "/orchid/tablet_snapshot_store/" + tablet_id)
        assert len(tablet_snapshots) != 0
        # Ensure orchid returns something sane for tablet snapshot.
        assert tablet_snapshots[0]["table_path"] == "//tmp/t"

    @authors("capone212")
    def test_memory_usage_statistics(self):
        sync_create_cells(1)
        self._create_sorted_table(
            "//tmp/t",
            lookup_cache_rows_per_tablet=50,
            replication_factor=1,
            in_memory_mode="uncompressed",
            dynamic_store_auto_flush_period=yson.YsonEntity(),
            dynamic_store_flush_period_splay=0)
        sync_mount_table("//tmp/t")

        # Get tablet memory detailed statistics.
        tablet_id = get("//tmp/t/@tablets/0/tablet_id")
        node_address = get_tablet_leader_address(tablet_id)

        def get_stats():
            return get("//sys/cluster_nodes/" + node_address + "/orchid/tablet_slot_manager/memory_usage_statistics")

        # Create table and populate dynamic store.
        rows = [{"key": i, "value": str(i)} for i in range(0, 300, 2)]
        insert_rows("//tmp/t", rows)
        wait(lambda: get("//tmp/t/@preload_state") == "complete")

        stats = get_stats()
        assert stats["total"]["tablet_dynamic"]["usage"] > 0
        assert stats["total"]["tablet_dynamic"]["active"] > 0

        # Flush table without freezing it to keep the backing store.
        set("//tmp/t/@dynamic_store_auto_flush_period", 1)
        remount_table("//tmp/t")
        # Insert something to trigger rotation (see YT-16320).
        insert_rows("//tmp/t", [{"key": 0, "value": "0"}])
        wait(lambda: len(get("//tmp/t/@chunk_ids")) > 0)

        # Execute lookup to trigger row cache usage.
        expected = [{"key": i, "value": str(i)} for i in range(100, 200, 2)]
        actual = lookup_rows("//tmp/t", [{"key": i} for i in range(100, 200, 2)], use_lookup_cache=True)
        assert_items_equal(actual, expected)

        # NB: @chunk_ids appears at the master before the node adds the chunk store and its backing
        # store; passive memory is already zero in that window, so it alone is not a valid barrier.
        def check_flush_applied_at_node():
            memory_stats = get_stats()
            total = memory_stats["total"]
            return (
                total["tablet_dynamic"]["passive"] == 0 and
                total["tablet_dynamic"]["backing"] > 0 and
                total["tablet_static"]["usage"] > 0)

        wait(check_flush_applied_at_node)

        memory_stats = get_stats()
        total = memory_stats["total"]
        assert total["tablet_dynamic"]["usage"] > 0
        assert total["tablet_dynamic"]["active"] == 0
        assert total["tablet_dynamic"]["backing"] > 0
        assert total["tablet_dynamic"]["limit"] > 0
        assert total["tablet_static"]["usage"] > 0
        assert total["tablet_static"]["limit"] > 0
        assert total["row_cache"]["usage"] > 0
        assert total["row_cache"]["limit"] > 0

        assert len(memory_stats["bundles"]) > 0
        default_bundle = memory_stats["bundles"]["default"]
        assert default_bundle["total"]["tablet_dynamic"]["usage"] > 0
        assert default_bundle["total"]["tablet_dynamic"]["backing"] > 0
        assert default_bundle["total"]["tablet_dynamic"]["limit"] > 0
        assert default_bundle["total"]["tablet_static"]["usage"] > 0
        assert "limit" not in default_bundle["total"]["tablet_static"]

        table_stat = memory_stats["tables"]["//tmp/t"]
        assert "limit" not in table_stat["tablet_dynamic"]
        assert "usage" not in table_stat["tablet_dynamic"]
        assert table_stat["tablet_dynamic"]["backing"] > 0
        assert table_stat["tablet_static"]["usage"] > 0
        assert table_stat["row_cache"]["usage"] > 0


##################################################################


class TestTabletCellJanitor(DynamicTablesBase):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 3
    NUM_SECONDARY_MASTER_CELLS = 2

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "tablet_manager": {
            "max_snapshot_count_to_keep": 2,
            "tablet_cells_cleanup_period": 1000
        }
    }

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    @authors("babenko")
    def test_cleanup(self):
        CELL_COUNT = 5
        SNAPSHOT_COUNT = 4
        EXPECTED_SNAPSHOT_IDS = [4, 5]

        create_tablet_cell_bundle("b")
        set("//sys/tablet_cell_bundles/b/@cell_balancer_config/enable_tablet_cell_smoothing", False)

        cell_ids = sync_create_cells(CELL_COUNT, tablet_cell_bundle="b")

        for cell_id in cell_ids:
            for _ in range(SNAPSHOT_COUNT):
                build_snapshot(cell_id=cell_id)

        def _check(cell_id):
            snapshot_ids = [int(id) for id in ls(f"//sys/tablet_cells/{cell_id}/snapshots")]
            changelog_ids = [int(id) for id in ls(f"//sys/tablet_cells/{cell_id}/changelogs")]
            return sorted(snapshot_ids) == EXPECTED_SNAPSHOT_IDS and sorted(changelog_ids) == EXPECTED_SNAPSHOT_IDS

        for cell_id in cell_ids:
            wait(lambda: _check(cell_id))


##################################################################


class TestDynamicTablesHydraPersistenceMigrationPortal(TestDynamicTablesMulticell):
    ENABLE_MULTIDAEMON = False  # There are component restarts.
    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host"]},
        "11": {"roles": ["cypress_node_host", "chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    @classmethod
    def setup_class(cls):
        super(TestDynamicTablesHydraPersistenceMigrationPortal, cls).setup_class()
        externalize("//sys/hydra_persistence", 11)

    @authors("danilalexeev")
    def test_externalized_hydra_persistence_storage(self):
        assert get("//sys/hydra_persistence&/@type") == "portal_entrance"
        assert get("//sys/hydra_persistence/@type") == "portal_exit"

        cell_id = sync_create_cells(1)[0]

        path = f"//sys/hydra_persistence/tablet_cells/{cell_id}"
        assert len(ls(f"{path}/snapshots")) == 0

        snapshot_id = build_snapshot(cell_id=cell_id)
        assert [int(x) for x in ls(f"{path}/snapshots")] == [snapshot_id]

        wait(lambda: get(f"//sys/tablet_cells/{cell_id}/@max_snapshot_id") == snapshot_id)
        get(f"//sys/tablet_cells/{cell_id}/@max_changelog_id")

        remove(f"//sys/tablet_cells/{cell_id}", force=True)
        wait(lambda: not exists(path))

    @authors("danilalexeev")
    def test_virtual_tablet_cell_map(self):
        cell_id = sync_create_cells(1)[0]

        assert ls("//sys/tablet_cells") == [f"{cell_id}"]
        assert sorted(ls(f"//sys/tablet_cells/{cell_id}")) == ["changelogs", "orchid", "snapshots"]
        assert get(f"//sys/tablet_cells/{cell_id}/orchid/hydra/state") == "leading"

        assert get(f"//sys/tablet_cells/{cell_id}/snapshots/@id") == \
            get(f"//sys/hydra_persistence/tablet_cells/{cell_id}/snapshots/@id")

        build_snapshot(cell_id=cell_id)
        assert len(ls(f"//sys/tablet_cells/{cell_id}/snapshots")) == 1

        # Should not fail.
        sync_remove_tablet_cells([cell_id])


##################################################################


class TestTwoPhaseTableAlter(DynamicTablesBase):
    ENABLE_MULTIDAEMON = True

    DELTA_DRIVER_CONFIG = {"use_two_phase_dynamicity_alter": True}

    @authors("ifsmirnov")
    @pytest.mark.parametrize("is_sorted", [True, False])
    def test_alter_dynamicity(self, is_sorted):
        key_schema = {"name": "key", "type": "int64"}
        if is_sorted:
            key_schema["sort_order"] = "ascending"

        schema = make_schema(
            [
                key_schema,
                {"name": "value", "type": "string"},
            ],
            strict=True,
            unique_keys=is_sorted,
        )
        create("table", "//tmp/t", attributes={"schema": schema})

        if self.USE_SEQUOIA:
            with raises_yt_error("is not supported for Sequoia table"):
                alter_table("//tmp/t", dynamic=True)
            return

        transaction_id = start_transaction()
        with raises_yt_error("Cannot alter table dynamicity in transaction"):
            alter_table("//tmp/t", dynamic=True, tx=transaction_id)
        abort_transaction(transaction_id)

        with raises_yt_error("Only .*dynamic.* can be specified for two-phase table alter"):
            alter_table("//tmp/t", dynamic=True, schema=schema)

        with raises_yt_error("Only .*dynamic.* can be specified for two-phase table alter"):
            alter_table("//tmp/t", dynamic=True, upstream_replica_id="1-2-3-4")

        alter_table("//tmp/t", dynamic=True)
        assert get("//tmp/t/@dynamic")

        sync_create_cells(1)
        sync_mount_table("//tmp/t")
        assert get("//tmp/t/@tablet_state") == "mounted"

        if not is_sorted:
            sync_unmount_table("//tmp/t")
            alter_table("//tmp/t", dynamic=False)
            assert not get("//tmp/t/@dynamic")


class TestTwoPhaseTableAlterMulticell(TestTwoPhaseTableAlter):
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestTwoPhaseTableAlterRpcProxy(TestTwoPhaseTableAlter):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True

    DELTA_RPC_PROXY_CONFIG = {
        "cluster_connection": {
            "use_two_phase_dynamicity_alter": True,
        },
    }


class TestTwoPhaseTableAlterPortal(TestTwoPhaseTableAlterMulticell):
    ENABLE_TMP_PORTAL = True

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host", "cypress_node_host"]},
        "12": {"roles": ["chunk_host"]},
    }


class TestTwoPhaseTableAlterSequoia(TestTwoPhaseTableAlterMulticell):
    USE_SEQUOIA = True
    ENABLE_CYPRESS_TRANSACTIONS_IN_SEQUOIA = True
    ENABLE_TMP_ROOTSTOCK = True

    MASTER_CELL_DESCRIPTORS = {
        "10": {"roles": ["cypress_node_host", "sequoia_node_host"]},
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host", "sequoia_node_host"]},
    }
