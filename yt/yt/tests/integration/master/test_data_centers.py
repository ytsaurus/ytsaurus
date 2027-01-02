from yt_env_setup import YTEnvSetup

from yt_commands import (
    authors, create, ls, get, set, exists, remove, create_data_center, create_rack,
    create_domestic_medium, get_account_disk_space_limit, set_account_disk_space_limit,
    remove_data_center, write_file, wait, sync_control_chunk_replicator,
    read_journal, write_journal, write_table, wait_until_sealed,
    get_nodes, set_nodes_banned, get_racks, get_data_centers, get_singular_chunk_id, raises_yt_error,
    add_maintenance, remove_maintenance,
)

from yt.environment.helpers import assert_items_equal

from yt.common import YtError, WaitFailed

import pytest

import builtins
import math

##################################################################


class TestDataCentersBase(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 20

    JOURNAL_DATA = [{"payload": "payload" + str(i)} for i in range(0, 10)]
    FILE_DATA = b"payload"

    def _get_replica_nodes(self, chunk_id):
        return list(str(x) for x in get("#" + chunk_id + "/@stored_replicas"))

    def _get_replica_racks(self, chunk_id):
        return [get("//sys/cluster_nodes/{}/@rack".format(n)) for n in self._get_replica_nodes(chunk_id)]

    def _get_replica_data_centers(self, chunk_id):
        return [get("//sys/cluster_nodes/{}/@data_center".format(n)) for n in self._get_replica_nodes(chunk_id)]

    def _wait_for_safely_placed(self, chunk_id):
        def check():
            stat = get("#{0}/@replication_status/default".format(chunk_id))
            return not stat["unsafely_placed"] and not stat["overreplicated"]

        wait(lambda: check())

    def _set_rack(self, node, rack):
        set("//sys/cluster_nodes/" + node + "/@rack", rack)

    def _set_data_center(self, rack, dc):
        set("//sys/racks/" + rack + "/@data_center", dc)

    def _unset_data_center(self, rack):
        remove("//sys/racks/" + rack + "/@data_center")

    def _reset_rack(self, node):
        remove("//sys/cluster_nodes/" + node + "/@rack")

    def _reset_data_center(self, rack):
        remove("//sys/racks/" + rack + "/@data_center")

    def _get_rack(self, node):
        return get("//sys/cluster_nodes/" + node + "/@rack")

    def _get_data_center(self, rack):
        return get("//sys/racks/" + rack + "/@data_center")

    def _has_rack(self, node):
        return "rack" in ls("//sys/cluster_nodes/" + node + "/@")

    def _has_data_center(self, rack):
        return "data_center" in ls("//sys/racks/" + rack + "/@")

    def _init_n_racks(self, n):
        node_to_rack_map = {}
        nodes = get_nodes()
        index = 0
        created_indexes = builtins.set()
        for node in nodes:
            rack = "r" + str(index)
            if index not in created_indexes:
                create_rack(rack)
                created_indexes.add(index)
            self._set_rack(node, rack)
            node_to_rack_map[node] = rack
            index = (index + 1) % n
        return node_to_rack_map

    def _init_n_data_centers(self, n):
        rack_to_dc_map = {}
        racks = get_racks()
        index = 0
        created_indexes = builtins.set()
        for rack in racks:
            dc = "d" + str(index)
            if index not in created_indexes:
                create_data_center(dc)
                created_indexes.add(index)
            self._set_data_center(rack, dc)
            rack_to_dc_map[rack] = dc
            index = (index + 1) % n
        return rack_to_dc_map

    def _reset_all_racks(self):
        nodes = get_nodes()
        for node in nodes:
            self._reset_rack(node)

    def _reset_all_data_centers(self):
        racks = get_racks()
        for rack in racks:
            self._reset_data_center(rack)

    def _set_rack_map(self, node_to_rack_map):
        racks = frozenset(node_to_rack_map.values())
        for rack in racks:
            create_rack(rack)
        for node, rack in node_to_rack_map.items():
            set("//sys/cluster_nodes/" + node + "/@rack", rack)

    def _set_data_center_map(self, rack_to_dc_map):
        dcs = frozenset(rack_to_dc_map.values())
        for dc in dcs:
            create_data_center(dc)
        for rack, dc in rack_to_dc_map.items():
            set("//sys/racks/" + rack + "/@data_center", dc)

    def _get_max_replicas_per_rack(self, node_to_rack_map, chunk_id):
        replicas = self._get_replica_nodes(chunk_id)
        rack_to_counter = {}
        for replica in replicas:
            rack = node_to_rack_map[replica]
            rack_to_counter.setdefault(rack, 0)
            rack_to_counter[rack] += 1
        return max(rack_to_counter.values())

    def _get_max_replicas_per_data_center(self, node_to_rack_map, rack_to_dc_map, chunk_id):
        replicas = self._get_replica_nodes(chunk_id)
        dc_to_counter = {}
        for replica in replicas:
            rack = node_to_rack_map[replica]
            dc = rack_to_dc_map[rack]
            dc_to_counter.setdefault(dc, 0)
            dc_to_counter[rack] += 1
        return max(dc_to_counter.values())

    def _create_chunk(self, replication_factor=None, erasure_codec=None):
        if exists("//tmp/t"):
            remove("//tmp/t")
        if replication_factor:
            create("table", "//tmp/t", attributes={"replication_factor": replication_factor})
        else:
            create("table", "//tmp/t", attributes={"erasure_codec": erasure_codec})
        write_table("//tmp/t", [{"x": 42}])
        chunk_id = get_singular_chunk_id("//tmp/t")
        if replication_factor:
            wait(lambda: len(self._get_replica_nodes(chunk_id)) == replication_factor)
        return chunk_id

    def _get_rack_counters(self, chunk_id):
        counters = {}
        for rack in self._get_replica_racks(chunk_id):
            if rack in counters:
                counters[rack] += 1
            else:
                counters[rack] = 1
        return list(counters.values())

    def _get_data_center_counters(self, chunk_id):
        counters = {}
        for data_center in self._get_replica_data_centers(chunk_id):
            if data_center in counters:
                counters[data_center] += 1
            else:
                counters[data_center] = 1
        return list(counters.values())

    def _init_data_center_aware_replicator(self):
        self._init_n_racks(10)
        self._init_n_data_centers(3)
        set("//sys/@config/chunk_manager/use_data_center_aware_replicator", True)
        set("//sys/@config/chunk_manager/storage_data_centers", ["d0", "d1", "d2"])

    def _ban_data_centers(self, data_centers):
        set("//sys/@config/chunk_manager/banned_storage_data_centers", data_centers)

##################################################################


class TestDataCenters(TestDataCentersBase):
    ENABLE_MULTIDAEMON = True

    @authors("shakurov")
    def test_create(self):
        create_data_center("d")
        assert get_data_centers() == ["d"]
        assert get("//sys/data_centers/d/@name") == "d"

    @authors("shakurov")
    def test_empty_name_fail(self):
        with raises_yt_error("Data center name cannot be empty"):
            create_data_center("")

    @authors("shakurov")
    def test_duplicate_name_fail(self):
        create_data_center("d")
        with raises_yt_error(".* already exists"):
            create_data_center("d")

    @authors("xeemoff")
    def test_create_ignore_existing(self):
        data_center_id = create_data_center("d", ignore_existing=True)
        assert get("//sys/data_centers/d/@id") == data_center_id
        assert create_data_center("d", ignore_existing=True) == data_center_id

    @authors("shakurov")
    def test_rename_success(self):
        create_data_center("d1")
        create_rack("r1")
        create_rack("r2")

        nodes = get_nodes()
        n1 = nodes[0]
        n2 = nodes[1]
        self._set_rack(n1, "r1")
        self._set_rack(n2, "r2")

        self._set_data_center("r1", "d1")
        # r2 is kept out of d1 deliberately.

        set("//sys/data_centers/d1/@name", "d2")
        assert get("//sys/data_centers/d2/@name") == "d2"
        assert self._get_data_center("r1") == "d2"

    @authors("shakurov")
    def test_rename_fail(self):
        create_data_center("d1")
        create_data_center("d2")
        with raises_yt_error(".* already exists"):
            set("//sys/data_centers/d1/@name", "d2")

    @authors("shakurov")
    def test_assign_success1(self):
        create_data_center("d")
        create_rack("r")
        n = get_nodes()[0]
        self._set_rack(n, "r")
        self._set_data_center("r", "d")
        assert self._get_data_center("r") == "d"
        assert self._get_data_center(self._get_rack(n)) == "d"

    @authors("shakurov")
    def test_assign_success2(self):
        self._init_n_racks(10)
        self._init_n_data_centers(1)
        nodes = get_nodes()
        for node in nodes:
            assert self._get_data_center(self._get_rack(node)) == "d0"
        assert_items_equal(get("//sys/data_centers/d0/@racks"), get_racks())

    @authors("shakurov")
    def test_unassign(self):
        create_data_center("d")
        create_rack("r")
        n = get_nodes()[0]
        self._set_rack(n, "r")
        self._set_data_center("r", "d")
        self._unset_data_center("r")
        assert not self._has_data_center("r")

    @authors("shakurov")
    def test_tags(self):
        n = get_nodes()[0]

        tags = get("//sys/cluster_nodes/{0}/@tags".format(n))
        assert "r" not in tags
        assert "d" not in tags

        create_data_center("d")
        create_rack("r")
        self._set_rack(n, "r")

        tags = get("//sys/cluster_nodes/{0}/@tags".format(n))
        assert "r" in tags
        assert "d" not in tags

        self._set_data_center("r", "d")
        tags = get("//sys/cluster_nodes/{0}/@tags".format(n))
        assert "r" in tags
        assert "d" in tags

        self._unset_data_center("r")

        tags = get("//sys/cluster_nodes/{0}/@tags".format(n))
        assert "r" in tags
        assert "d" not in tags

    @authors("shakurov")
    def test_remove(self):
        self._init_n_racks(10)
        self._init_n_data_centers(1)
        remove_data_center("d0")
        racks = get_racks()
        for rack in racks:
            assert not self._has_data_center(rack)

    @authors("shakurov")
    def test_assign_fail(self):
        create_rack("r")
        n = get_nodes()[0]
        self._set_rack(n, "r")
        with raises_yt_error("No such data center .*"):
            self._set_data_center("r", "d")

    @authors("shakurov")
    def test_write_regular(self):
        self._init_n_racks(10)
        self._init_n_data_centers(3)
        create("file", "//tmp/file")
        write_file("//tmp/file", self.FILE_DATA, file_writer={"upload_replication_factor": 3})

    @authors("shakurov")
    def test_write_erasure(self):
        self._init_n_racks(10)
        self._init_n_data_centers(3)
        create("file", "//tmp/file", attributes={"erasure_codec": "lrc_12_2_2"})
        write_file("//tmp/file", self.FILE_DATA)

    @authors("shakurov")
    def test_write_journal(self):
        self._init_n_racks(10)
        self._init_n_data_centers(3)
        create("journal", "//tmp/j")
        write_journal("//tmp/j", self.JOURNAL_DATA)

    @authors("shakurov")
    def test_journals_with_degraded_data_centers(self):
        self._init_n_racks(10)
        self._init_n_data_centers(2)

        create("journal", "//tmp/j")
        write_journal("//tmp/j", self.JOURNAL_DATA)
        wait_until_sealed("//tmp/j")

        assert read_journal("//tmp/j") == self.JOURNAL_DATA

    @authors("shakurov")
    def test_data_center_count_limit(self):
        for i in range(16):
            create_data_center("d" + str(i))
        with raises_yt_error("Data center count limit .* is reached"):
            create_data_center("too_many")

    @authors("gritukan")
    def test_replica_uniformity(self):
        self._init_data_center_aware_replicator()

        chunk_id = self._create_chunk(replication_factor=1)
        assert sorted(self._get_data_center_counters(chunk_id)) == [1]

        chunk_id = self._create_chunk(replication_factor=3)
        assert sorted(self._get_data_center_counters(chunk_id)) == [1, 1, 1]

        chunk_id = self._create_chunk(replication_factor=5)
        assert sorted(self._get_data_center_counters(chunk_id)) == [1, 2, 2]

        chunk_id = self._create_chunk(erasure_codec="isa_reed_solomon_3_3")
        assert sorted(self._get_data_center_counters(chunk_id)) == [2, 2, 2]

        chunk_id = self._create_chunk(erasure_codec="isa_reed_solomon_6_3")
        assert sorted(self._get_data_center_counters(chunk_id)) == [3, 3, 3]

    @authors("gritukan")
    @pytest.mark.parametrize("erasure", [False, True])
    @pytest.mark.parametrize("per_medium", [False, True])
    def test_ban_data_center(self, erasure, per_medium):
        self._init_data_center_aware_replicator()

        def ban_data_centers(data_centers):
            path = "//sys/media/default/@config" if per_medium else "//sys/@config/chunk_manager"
            set(path + "/banned_storage_data_centers", data_centers)

        def check_no_ban(chunk_id):
            expected_counters = [2, 2, 2] if erasure else [1, 1, 1]
            return sorted(self._get_data_center_counters(chunk_id)) == expected_counters

        def check_ban(chunk_id, data_center):
            expected_counters = [3, 3] if erasure else [1, 2]
            if sorted(self._get_data_center_counters(chunk_id)) != expected_counters:
                return False
            return data_center not in self._get_replica_data_centers(chunk_id)

        if erasure:
            chunk_id = self._create_chunk(erasure_codec="isa_reed_solomon_3_3")
        else:
            chunk_id = self._create_chunk(replication_factor=3)
        assert check_no_ban(chunk_id)

        ban_data_centers(["d0"])
        wait(lambda: check_ban(chunk_id, "d0"))

        ban_data_centers([])
        wait(lambda: check_no_ban(chunk_id))

        ban_data_centers(["d2"])
        wait(lambda: check_ban(chunk_id, "d2"))

        if erasure:
            chunk_id = self._create_chunk(erasure_codec="isa_reed_solomon_3_3")
        else:
            chunk_id = self._create_chunk(replication_factor=3)
        assert check_ban(chunk_id, "d2")

    @authors("gritukan")
    @pytest.mark.parametrize("per_medium", [False, True])
    def test_ban_too_many_data_centers(self, per_medium):
        self._init_data_center_aware_replicator()

        def ban_data_centers(data_centers):
            path = "//sys/media/default/@config" if per_medium else "//sys/@config/chunk_manager"
            set(path + "/banned_storage_data_centers", data_centers)

        ban_data_centers(["d0", "d1"])
        chunk_id = self._create_chunk(erasure_codec="isa_reed_solomon_3_3")
        assert self._get_replica_data_centers(chunk_id) == ["d2"] * 6

        assert not get("#{}/@replication_status/default/unsafely_placed".format(chunk_id))

    @authors("gritukan")
    @pytest.mark.parametrize("per_medium", [False, True])
    def test_ban_all_data_centers(self, per_medium):
        self._init_data_center_aware_replicator()

        def ban_data_centers(data_centers):
            path = "//sys/media/default/@config" if per_medium else "//sys/@config/chunk_manager"
            set(path + "/banned_storage_data_centers", data_centers)

        ban_data_centers(["d0", "d1", "d2"])
        with pytest.raises(YtError):
            self._create_chunk(erasure_codec="isa_reed_solomon_3_3")

    @authors("gritukan")
    def test_invalid_data_center_sets(self):
        self._init_data_center_aware_replicator()

        def has_alert(msg):
            for alert in get("//sys/@master_alerts"):
                if msg in str(alert):
                    return True
            return False

        set("//sys/@config/chunk_manager/storage_data_centers", ["d"])
        wait(lambda: has_alert("Storage data center \"d\" is unknown"))

        set("//sys/@config/chunk_manager/storage_data_centers", ["d0", "d1", "d2"])
        wait(lambda: not has_alert("Storage data center \"d\" is unknown"))

        set("//sys/@config/chunk_manager/banned_storage_data_centers", ["d"])
        wait(lambda: has_alert("Banned data center \"d\" is unknown"))

        set("//sys/@config/chunk_manager/banned_storage_data_centers", [])
        wait(lambda: not has_alert("Banned data center \"d\" is unknown"))

        set("//sys/@config/chunk_manager/storage_data_centers", ["d1", "d2"])
        set("//sys/@config/chunk_manager/banned_storage_data_centers", ["d0"])
        wait(lambda: has_alert("Banned data center \"d0\" is not a storage data center"))

    @authors("koloshmet")
    @pytest.mark.parametrize("erasure", [False, True])
    def test_replicate_unsafely_placed_chunk(self, erasure):
        self._init_data_center_aware_replicator()

        if erasure:
            chunk_id = self._create_chunk(erasure_codec="isa_reed_solomon_3_3")
        else:
            chunk_id = self._create_chunk(replication_factor=6)
        replicas = builtins.set(self._get_replica_nodes(chunk_id))

        sync_control_chunk_replicator(False)

        set("//sys/media/default/@config/max_replicas_per_rack", 1)

        node_to_dc = {}
        for node in ls("//sys/cluster_nodes"):
            node_to_dc[node] = get("//sys/cluster_nodes/{}/@data_center".format(node))

        solid_racks = {"d0": "r0", "d1": "r1", "d2": "r2"}
        hollow_racks = {"d0": "r3", "d1": "r4", "d2": "r5"}

        for dc, rack in solid_racks.items():
            set("//sys/racks/{}/@data_center".format(rack), dc)
        for dc, rack in hollow_racks.items():
            set("//sys/racks/{}/@data_center".format(rack), dc)
        for node in ls("//sys/cluster_nodes"):
            dc = node_to_dc[node]
            if node in replicas:
                rack = solid_racks[dc]
            else:
                rack = hollow_racks[dc]
            set("//sys/cluster_nodes/{}/@rack".format(node), rack)

        wait(lambda: get("#{}/@replication_status/default/unsafely_placed".format(chunk_id)))

        sync_control_chunk_replicator(True)

        wait(lambda: not get("#{}/@replication_status/default/unsafely_placed".format(chunk_id)))

    @authors("shakurov")
    def test_dc_awareness_with_rf_capped_for_medium_yt_23541(self):
        self._init_data_center_aware_replicator()

        chunk_id = self._create_chunk(replication_factor=10)
        # NB: _create_chunk waits for all the replicas to appear. Avoid capping RF before that.
        set("//sys/media/default/@config/max_replication_factor", 3)

        wait(lambda: sorted(self._get_replica_data_centers(chunk_id)) == ["d0", "d1", "d2"])


##################################################################


class TestTemporarilyUnavailableDataCenter(TestDataCentersBase):
    ENABLE_MULTIDAEMON = False  # Restart a specific master or node.
    NUM_MASTERS = 3
    NUM_NODES = 6
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }

    DATA_CENTERS = ["d0", "d1", "d2"]
    PENDING_RESTART_LEASE_TIMEOUT = 600000
    TEMPORARY_LEASE_TIMEOUT = 180000

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "chunk_manager": {
            "temporarily_unavailable_storage_data_centers": [],
            "use_data_center_aware_replicator": True,
            "storage_data_centers": DATA_CENTERS,
        },
        "node_tracker": {
            "pending_restart_lease_timeout": PENDING_RESTART_LEASE_TIMEOUT,
            "temporarily_unavailable_data_center_lease_timeout": TEMPORARY_LEASE_TIMEOUT,
            "temporarily_unavailable_data_center_lease_timeout_splay": 0,
        },
    }

    def setup_method(self, method):
        super(TestTemporarilyUnavailableDataCenter, self).setup_method(method)

        self._init_n_racks(self.NUM_NODES)
        self._init_n_data_centers(len(self.DATA_CENTERS))

        self._nodes_by_data_center = {}
        for node in sorted(ls("//sys/cluster_nodes")):
            data_center = get(f"//sys/cluster_nodes/{node}/@data_center")
            self._nodes_by_data_center.setdefault(data_center, node)

    @authors("danilalexeev")
    @pytest.mark.parametrize("extra_failure_domain_tolerance", [0, 1])
    def test_temporarily_unavailable_data_center_replication(self, extra_failure_domain_tolerance):
        set("//sys/media/default/@config/max_replicas_per_rack", 1)
        set("//sys/@config/chunk_manager/temporarily_unavailable_extra_failure_domain_tolerance",
            extra_failure_domain_tolerance)

        chunk_id = self._create_chunk(replication_factor=3)
        status_path = f"#{chunk_id}/@replication_status/default"
        temporary_data_centers_path = (
            "//sys/@config/chunk_manager/temporarily_unavailable_storage_data_centers")

        def check_replication(expected_data_centers, temporarily_unavailable):
            status = get(status_path)
            return (
                sorted(self._get_replica_data_centers(chunk_id)) == expected_data_centers and
                status["temporarily_unavailable"] == temporarily_unavailable and
                not status["underreplicated"])

        wait(lambda: check_replication(["d0", "d1", "d2"], False))

        # The sole active DC gets the configured number of reserve replicas.
        set(temporary_data_centers_path, ["d0", "d1"])
        expected_data_centers = ["d0", "d1"] + ["d2"] * (1 + extra_failure_domain_tolerance)
        wait(lambda: (
            check_replication(expected_data_centers, True) and
            len(builtins.set(self._get_replica_racks(chunk_id))) == len(expected_data_centers)))

        set(temporary_data_centers_path, [])
        wait(lambda: (
            check_replication(["d0", "d1", "d2"], False) and
            not get(status_path)["overreplicated"]))

    def _set_temporarily_unavailable_data_centers(self, *data_centers):
        set(
            "//sys/@config/chunk_manager/temporarily_unavailable_storage_data_centers",
            list(data_centers))

    def _get_lease_transaction_id(self, node):
        return get(f"//sys/cluster_nodes/{node}/@lease_transaction_id")

    def _get_lease_timeout(self, node):
        return get(f"#{self._get_lease_transaction_id(node)}/@timeout")

    def _get_lease_timeouts(self, nodes):
        return {node: self._get_lease_timeout(node) for node in nodes}

    def _set_lease_timeouts(self, lease_timeouts):
        for node, timeout in lease_timeouts.items():
            set(f"#{self._get_lease_transaction_id(node)}/@timeout", timeout)

    def _wait_for_lease_timeouts(self, expected_timeouts):
        wait(lambda: self._get_lease_timeouts(expected_timeouts) == expected_timeouts)

    @authors("danilalexeev")
    def test_lease_timeout_precedence_and_restoration(self):
        nodes = [self._nodes_by_data_center[data_center] for data_center in self.DATA_CENTERS]
        node_a, node_b, node_c = nodes

        initial_timeouts = self._get_lease_timeouts(nodes)
        baseline_timeouts = {
            node_a: 45000,
            node_b: 50000,
            node_c: 55000,
        }
        self._set_lease_timeouts(baseline_timeouts)

        expected_timeouts = baseline_timeouts.copy()
        self._wait_for_lease_timeouts(expected_timeouts)

        maintenance_b = add_maintenance("cluster_node", node_b, "pending_restart", "")[node_b]
        expected_timeouts[node_b] = self.PENDING_RESTART_LEASE_TIMEOUT
        self._wait_for_lease_timeouts(expected_timeouts)

        self._set_temporarily_unavailable_data_centers(self.DATA_CENTERS[0])
        expected_timeouts[node_a] = self.TEMPORARY_LEASE_TIMEOUT
        self._wait_for_lease_timeouts(expected_timeouts)

        maintenance_a = add_maintenance("cluster_node", node_a, "pending_restart", "")[node_a]
        self._wait_for_lease_timeouts(expected_timeouts)

        updated_temporary_lease_timeout = 240000
        set("//sys/@config/node_tracker/temporarily_unavailable_data_center_lease_timeout",
            updated_temporary_lease_timeout)
        assert self._get_lease_timeouts(nodes) == expected_timeouts

        self._set_temporarily_unavailable_data_centers(self.DATA_CENTERS[1])
        expected_timeouts[node_a] = self.PENDING_RESTART_LEASE_TIMEOUT
        expected_timeouts[node_b] = updated_temporary_lease_timeout
        self._wait_for_lease_timeouts(expected_timeouts)

        remove_maintenance("cluster_node", node_a, id=maintenance_a)
        expected_timeouts[node_a] = baseline_timeouts[node_a]
        self._wait_for_lease_timeouts(expected_timeouts)

        remove_maintenance("cluster_node", node_b, id=maintenance_b)
        self._wait_for_lease_timeouts(expected_timeouts)

        self._set_temporarily_unavailable_data_centers()
        expected_timeouts[node_b] = baseline_timeouts[node_b]
        self._wait_for_lease_timeouts(expected_timeouts)

        self._set_lease_timeouts(initial_timeouts)

    @authors("danilalexeev")
    def test_reregistration(self):
        target_node = self._nodes_by_data_center[self.DATA_CENTERS[0]]
        control_node = self._nodes_by_data_center[self.DATA_CENTERS[2]]
        node_index = get(f"//sys/cluster_nodes/{target_node}/@annotations/yt_env_index")
        old_transaction_id = self._get_lease_transaction_id(target_node)
        location_uuids = ls(f"//sys/cluster_nodes/{target_node}/@chunk_locations")
        baseline_timeouts = self._get_lease_timeouts([target_node, control_node])

        set("//sys/@config/node_tracker/no_restarting_nodes_disposal", True)
        # Block the fallback disposal path: successful registration must preserve the old locations.
        set("//sys/@config/node_tracker/max_locations_being_disposed", 0)
        assert not get(f"//sys/cluster_nodes/{target_node}/@pending_restart")

        self._set_temporarily_unavailable_data_centers(self.DATA_CENTERS[0])
        expected_timeouts = baseline_timeouts.copy()
        expected_timeouts[target_node] = self.TEMPORARY_LEASE_TIMEOUT
        self._wait_for_lease_timeouts(expected_timeouts)

        # Keep the old lease alive so registration reaches address-conflict handling.
        self.Env.kill_service("node", indexes=[node_index])
        self.Env.start_nodes(indexes=[node_index], sync=False)

        wait(lambda: self._get_lease_transaction_id(target_node) != old_transaction_id)
        assert_items_equal(
            ls(f"//sys/cluster_nodes/{target_node}/@chunk_locations"),
            location_uuids)
        self._wait_for_lease_timeouts(expected_timeouts)

        self._set_temporarily_unavailable_data_centers()
        self._wait_for_lease_timeouts(baseline_timeouts)


##################################################################


class TestFaultyDataCenters(TestDataCentersBase):
    ENABLE_MULTIDAEMON = True

    def _init_faulty_data_center_aware_replicator(self):
        self._init_data_center_aware_replicator()
        set("//sys/@config/chunk_manager/replicator_enabled_check_period", 2000)
        set("//sys/@config/chunk_manager/data_center_failure_detector/enable", True)

    @authors("koloshmet")
    def test_faulty_data_center_detection_default(self):
        self._init_faulty_data_center_aware_replicator()

        assert get("//sys/@chunk_replicator_enabled")
        assert not get("//sys/@faulty_storage_data_centers")
        assert not get("//sys/@config/chunk_manager/data_center_failure_detector/data_center_thresholds")

        default_thresholds = {
            "online_node_count_to_disable": 0,
            "online_node_count_to_enable": 0,
            "online_node_fraction_to_disable": 0.0,
            "online_node_fraction_to_enable": 0.0,
        }
        assert get("//sys/@config/chunk_manager/data_center_failure_detector/default_thresholds") == default_thresholds

        nodes = get_nodes()

        set_nodes_banned(nodes, True)

        with pytest.raises(WaitFailed):
            wait(lambda: len(get("//sys/@faulty_storage_data_centers")) > 0, timeout=10)

        with raises_yt_error("Not enough data nodes available to write chunk"):
            self._create_chunk(replication_factor=3)

    @authors("koloshmet")
    def test_faulty_data_center_detection_default_preset(self):
        self._init_faulty_data_center_aware_replicator()

        nodes = get_nodes()

        def has_alert(msg):
            for alert in get("//sys/@master_alerts"):
                print(alert)
                if msg in str(alert):
                    return True
            return False

        default_thresholds = {
            "online_node_fraction_to_disable": 0.5,
            "online_node_fraction_to_enable": 0.5,
        }
        set("//sys/@config/chunk_manager/data_center_failure_detector/default_thresholds", default_thresholds)
        set_nodes_banned(nodes, True)

        wait(lambda: has_alert("Storage data center \"d0\" considered faulty"))
        wait(lambda: sorted(get("//sys/@faulty_storage_data_centers")) == ["d0", "d1", "d2"])

        with raises_yt_error("Not enough data nodes available to write chunk"):
            self._create_chunk(replication_factor=3)

        set_nodes_banned(nodes, False)

        wait(lambda: not get("//sys/@faulty_storage_data_centers"))

        default_thresholds = {
            "online_node_count_to_disable": 1,
            "online_node_count_to_enable": 1,
        }
        set("//sys/@config/chunk_manager/data_center_failure_detector/default_thresholds", default_thresholds)
        set_nodes_banned(nodes, True)

        wait(lambda: has_alert("Storage data center \"d2\" considered faulty"))
        wait(lambda: sorted(get("//sys/@faulty_storage_data_centers")) == ["d0", "d1", "d2"])

        with raises_yt_error("Not enough data nodes available to write chunk"):
            self._create_chunk(replication_factor=3)

    @authors("koloshmet")
    def test_faulty_data_center_detection_dc_preset(self):
        self._init_faulty_data_center_aware_replicator()

        nodes = get_nodes()

        def has_alert(msg):
            for alert in get("//sys/@master_alerts"):
                print(alert)
                if msg in str(alert):
                    return True
            return False

        d0_thresholds = {
            "online_node_count_to_disable": 1,
            "online_node_count_to_enable": 1,
        }
        set("//sys/@config/chunk_manager/data_center_failure_detector/data_center_thresholds", {"d0": d0_thresholds})
        set_nodes_banned(nodes, True)

        wait(lambda: has_alert("Storage data center \"d0\" considered faulty"))
        wait(lambda: get("//sys/@faulty_storage_data_centers") == ["d0"])

        set_nodes_banned(nodes, False)

        wait(lambda: not get("//sys/@faulty_storage_data_centers"))

    @authors("koloshmet")
    def test_faulty_data_center_detection_real_preset(self):
        self._init_faulty_data_center_aware_replicator()

        nodes = get_nodes()

        def has_alert(msg):
            for alert in get("//sys/@master_alerts"):
                print(alert)
                if msg in str(alert):
                    return True
            return False

        d0_nodes = []
        for node in nodes:
            if get("//sys/cluster_nodes/{}/@data_center".format(node)) == "d0":
                d0_nodes.append(node)

        d0_thresholds = {
            "online_node_fraction_to_disable": 0.5,
            "online_node_fraction_to_enable": 0.5,
        }
        set("//sys/@config/chunk_manager/data_center_failure_detector/data_center_thresholds", {"d0": d0_thresholds})
        set_nodes_banned(d0_nodes, True)

        wait(lambda: has_alert("Storage data center \"d0\" considered faulty"))
        wait(lambda: get("//sys/@faulty_storage_data_centers") == ["d0"])

        chunk_id = self._create_chunk(replication_factor=3)
        assert "d0" not in self._get_replica_data_centers(chunk_id)

        set_nodes_banned(d0_nodes, False)

        wait(lambda: not get("//sys/@faulty_storage_data_centers"))
        wait(lambda: "d0" in self._get_replica_data_centers(chunk_id))

    @authors("koloshmet")
    def test_faulty_data_center_detection_thresholds_preset(self):
        self._init_faulty_data_center_aware_replicator()

        d0_thresholds = {
            "online_node_fraction_to_disable": 0.4,
            "online_node_fraction_to_enable": 0.6,
        }
        set("//sys/@config/chunk_manager/data_center_failure_detector/data_center_thresholds", {"d0": d0_thresholds})

        d0_nodes = []
        for node in get_nodes():
            if get("//sys/cluster_nodes/{}/@data_center".format(node)) == "d0":
                d0_nodes.append(node)

        mid = len(d0_nodes) // 2
        first_quartile = mid // 2
        last_quartile = math.ceil(len(d0_nodes) * 3 / 4)

        set_nodes_banned(d0_nodes[:mid], True)
        with pytest.raises(WaitFailed):
            wait(lambda: len(get("//sys/@faulty_storage_data_centers")) > 0, timeout=10)

        set_nodes_banned(d0_nodes[mid:last_quartile], True)
        wait(lambda: get("//sys/@faulty_storage_data_centers") == ["d0"])

        set_nodes_banned(d0_nodes[mid:last_quartile], False)
        with pytest.raises(WaitFailed):
            wait(lambda: not get("//sys/@faulty_storage_data_centers"), timeout=10)

        set_nodes_banned(d0_nodes[:first_quartile], False)
        wait(lambda: not get("//sys/@faulty_storage_data_centers"))

    @authors("koloshmet")
    def test_faulty_data_center_detection_replicator_disabled(self):
        self._init_faulty_data_center_aware_replicator()

        nodes = get_nodes()

        default_thresholds = {
            "online_node_fraction_to_disable": 0.5,
            "online_node_fraction_to_enable": 0.5,
        }
        set("//sys/@config/chunk_manager/data_center_failure_detector/default_thresholds", default_thresholds)
        set("//sys/@config/chunk_manager/safe_online_node_count", self.NUM_NODES // 2)
        set_nodes_banned(nodes, True)

        with pytest.raises(WaitFailed):
            wait(lambda: len(get("//sys/@faulty_storage_data_centers")) > 0, timeout=10)

##################################################################


class TestDataCentersMulticell(TestDataCenters):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }

##################################################################


class TestFaultyDataCentersMulticell(TestFaultyDataCenters):
    ENABLE_MULTIDAEMON = True
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["chunk_host"]},
        "12": {"roles": ["chunk_host"]},
    }


@pytest.mark.enabled_multidaemon
class TestPerMediumDataCenterBans(TestDataCentersBase):
    STORE_LOCATION_COUNT = 2
    MEDIUM_CONFIG = {"default": {}, "ssd": {}}

    @classmethod
    def modify_node_config(cls, config, cluster_index):
        config["data_node"]["store_locations"][0]["medium_name"] = "default"
        config["data_node"]["store_locations"][1]["medium_name"] = "ssd"

    @authors("aleksandra-zh")
    @pytest.mark.parametrize("erasure", [False, True])
    def test_independent_bans(self, erasure):
        self._init_data_center_aware_replicator()
        set_account_disk_space_limit("tmp", get_account_disk_space_limit("tmp", "default"), "ssd")

        chunks = {}
        for medium in self.MEDIUM_CONFIG:
            path = "//tmp/" + medium
            attributes = {"primary_medium": medium}
            if erasure:
                attributes["erasure_codec"] = "isa_reed_solomon_3_3"
            else:
                attributes["replication_factor"] = 3
            create("table", path, attributes=attributes)
            write_table(path, [{"x": 42}])
            chunks[medium] = get_singular_chunk_id(path)

        def check(medium, data_centers):
            replicas = self._get_replica_data_centers(chunks[medium])
            return len(replicas) == (6 if erasure else 3) and builtins.set(replicas) == builtins.set(data_centers)

        for medium in chunks:
            wait(lambda: check(medium, ["d0", "d1", "d2"]))

        set("//sys/media/ssd/@config/banned_storage_data_centers", ["d0"])
        wait(lambda: check("ssd", ["d1", "d2"]))
        wait(lambda: check("default", ["d0", "d1", "d2"]))

        # Global and medium-specific bans are additive, including an overlapping ban.
        self._ban_data_centers(["d0", "d1"])
        for medium in chunks:
            wait(lambda: check(medium, ["d2"]))
        self._ban_data_centers([])
        wait(lambda: check("default", ["d0", "d1", "d2"]))
        wait(lambda: check("ssd", ["d1", "d2"]))

        # Moving a medium ban must also make the previously banned targets available again.
        set("//sys/media/ssd/@config/banned_storage_data_centers", ["d1"])
        wait(lambda: check("ssd", ["d0", "d2"]))
        wait(lambda: check("default", ["d0", "d1", "d2"]))

        set("//sys/media/ssd/@config/banned_storage_data_centers", [])
        wait(lambda: check("ssd", ["d0", "d1", "d2"]))

    @authors("aleksandra-zh")
    def test_storage_data_centers_on_creation(self):
        self._init_data_center_aware_replicator()
        set("//sys/@config/chunk_manager/banned_storage_data_centers", ["d0"])
        create_domestic_medium("copied")
        assert_items_equal(get("//sys/media/copied/@config/storage_data_centers"), ["d0", "d1", "d2"])
        assert_items_equal(get("//sys/media/copied/@config/banned_storage_data_centers"), ["d0"])
        set("//sys/@config/chunk_manager/banned_storage_data_centers", ["d1"])
        set("//sys/@config/chunk_manager/storage_data_centers", ["d1", "d2"])
        assert_items_equal(get("//sys/media/copied/@config/storage_data_centers"), ["d0", "d1", "d2"])
        assert_items_equal(get("//sys/media/copied/@config/banned_storage_data_centers"), ["d0"])
        create_domestic_medium("copied_later")
        assert_items_equal(get("//sys/media/copied_later/@config/storage_data_centers"), ["d1", "d2"])
        assert_items_equal(get("//sys/media/copied_later/@config/banned_storage_data_centers"), ["d1"])
        set("//sys/@config/chunk_manager/banned_storage_data_centers", [])
        set("//sys/@config/chunk_manager/storage_data_centers", [])
        create_domestic_medium("empty")
        config = get("//sys/media/empty/@config")
        assert "storage_data_centers" not in config
        assert "banned_storage_data_centers" not in config

    @authors("aleksandra-zh")
    @pytest.mark.parametrize("erasure", [False, True])
    @pytest.mark.parametrize("two_random_choices", [False, True])
    def test_storage_data_centers_override_and_fallback(self, erasure, two_random_choices):
        self._init_data_center_aware_replicator()
        set("//sys/@config/chunk_manager/enable_two_random_choices_write_target_allocation", two_random_choices)
        set_account_disk_space_limit("tmp", get_account_disk_space_limit("tmp", "default"), "ssd")
        chunks = {}

        def write_chunk(medium):
            path = "//tmp/" + medium
            attributes = {"primary_medium": medium}
            if erasure:
                attributes["erasure_codec"] = "isa_reed_solomon_3_3"
            else:
                attributes["replication_factor"] = 3
            if exists(path):
                remove(path)
            create("table", path, attributes=attributes)
            write_table(path, [{"x": 42}])
            chunks[medium] = get_singular_chunk_id(path)
            wait(lambda: len(self._get_replica_nodes(chunks[medium])) == (6 if erasure else 3))

        def check(medium, data_centers):
            replicas = self._get_replica_data_centers(chunks[medium])
            return len(replicas) == (6 if erasure else 3) and builtins.set(replicas) == builtins.set(data_centers)

        for medium in self.MEDIUM_CONFIG:
            set("//sys/media/{}/@config/storage_data_centers".format(medium), [])
            write_chunk(medium)
            wait(lambda: check(medium, ["d0", "d1", "d2"]))

        set("//sys/media/ssd/@config/storage_data_centers", ["d0", "d1"])
        wait(lambda: check("ssd", ["d0", "d1"]))
        assert check("default", ["d0", "d1", "d2"])
        write_chunk("ssd")
        assert check("ssd", ["d0", "d1"])

        # The union stays unchanged, but the fallback medium must refresh its targets.
        # The explicit medium still uses d0, now outside the common config.
        set("//sys/@config/chunk_manager/storage_data_centers", ["d1", "d2"])
        wait(lambda: check("default", ["d1", "d2"]))
        assert check("ssd", ["d0", "d1"])
        write_chunk("default")
        assert check("default", ["d1", "d2"])

        set("//sys/media/ssd/@config/storage_data_centers", [])
        wait(lambda: check("ssd", ["d1", "d2"]))
        set("//sys/@config/chunk_manager/storage_data_centers", ["d0", "d2"])
        for medium in self.MEDIUM_CONFIG:
            wait(lambda: check(medium, ["d0", "d2"]))
        set("//sys/media/ssd/@config/banned_storage_data_centers", ["d0"])
        wait(lambda: check("ssd", ["d2"]))
        assert check("default", ["d0", "d2"])


@pytest.mark.enabled_multidaemon
class TestMediumCreationDataCenterPlacement(TestDataCentersBase):
    NUM_NODES = 6
    STORE_LOCATION_COUNT = 1

    def teardown_method(self, method):
        locations = ls("//sys/chunk_locations")
        for location in locations:
            remove(f"//sys/chunk_locations/{location}/@medium_override", force=True)
        wait(lambda: all(
            get(f"//sys/chunk_locations/{location}/@statistics/medium_name") == "default"
            for location in locations
        ))
        super().teardown_method(method)

    @authors("aleksandra-zh")
    @pytest.mark.parametrize("two_random_choices", [False, True])
    def test_new_medium_placement(self, two_random_choices):
        self._init_data_center_aware_replicator()
        set(
            "//sys/@config/chunk_manager/enable_two_random_choices_write_target_allocation",
            two_random_choices,
        )
        set("//sys/@config/chunk_manager/banned_storage_data_centers", ["d0"])
        set("//sys/@config/chunk_manager/temporarily_unavailable_storage_data_centers", ["d1"])

        # Keep placement configuration unchanged after creating the medium.
        medium = f"created_{two_random_choices}"
        create_domestic_medium(medium)
        set_account_disk_space_limit("tmp", get_account_disk_space_limit("tmp", "default"), medium)
        locations = ls("//sys/chunk_locations")
        for location in locations:
            set(f"//sys/chunk_locations/{location}/@medium_override", medium)
        wait(lambda: all(
            get(f"//sys/chunk_locations/{location}/@statistics/medium_name") == medium
            for location in locations
        ))

        create("table", "//tmp/t", attributes={
            "primary_medium": medium,
            "replication_factor": 2,
        })
        write_table("//tmp/t", [{"x": 42}])
        chunk_id = get_singular_chunk_id("//tmp/t")
        wait(lambda: self._get_replica_data_centers(chunk_id) == ["d2", "d2"])
