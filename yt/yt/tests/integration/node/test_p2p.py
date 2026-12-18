from yt_env_setup import YTEnvSetup

from yt_commands import (
    authors, update_nodes_dynamic_config, wait,
    get, set, ls, create, read_table, write_table,
    get_singular_chunk_id)

from yt_helpers import profiler_factory

from yt_driver_bindings import Driver

from copy import deepcopy
import time
import threading


class TestP2P(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 4
    NUM_SCHEDULERS = 0

    DELTA_NODE_CONFIG = {
        "data_node": {
            "p2p_block_distributor": {
                "enabled": False,
            },
            "p2p": {
                "enabled": True,
                "node_refresh_period": 1000,
                "chunk_cooldown_timeout": 10000,
                "hot_block_threshold": 3,
                "second_hot_block_threshold": 3,
                "node_tag_filter": "!tag42",
                "snooper_cache_override": {},
                "max_block_size": 128 * 1024 * 1024,
            }
        }
    }

    def setup_method(self):
        self.write_table()

        eligible_nodes = profiler_factory().at_node(self.seed).gauge("data_node/p2p/eligible_nodes")

        def check():
            count = eligible_nodes.get()
            return count is not None and count > 0
        wait(check)

        create("table", "//tmp/sync_node_directory", force=True)
        set("//tmp/sync_node_directory/@replication_factor", len(ls("//sys/cluster_nodes")))
        write_table("//tmp/sync_node_directory", [{"a": 1}])
        read_table("//tmp/sync_node_directory")

    def teardown_method(self):
        for node in ls("//sys/cluster_nodes"):
            set("//sys/cluster_nodes/{0}/@user_tags".format(node), [])

    def write_table(self):
        create("table", "//tmp/t", force=True)
        set("//tmp/t/@replication_factor", 1)
        write_table("//tmp/t", [{"a": 1}])
        chunk_id = get_singular_chunk_id("//tmp/t")

        # Node that is the seed for the only existing chunk.
        self.seed = str(get("#{0}/@stored_replicas/0".format(chunk_id)))
        self.nodes = ls("//sys/cluster_nodes")
        self.non_seeds = ls("//sys/cluster_nodes")
        self.non_seeds.remove(self.seed)
        assert len(self.non_seeds) == 3

    def access_table(self):
        read_table("//tmp/t")

    def seed_counter(self, path):
        return profiler_factory().at_node(self.seed).counter(path)

    def peer_counter(self, peer, path):
        return profiler_factory().at_node(peer).counter(path)

    @authors("achains")
    def test_per_request_disable_p2p_prevents_peer_reads(self):
        throttled = self.seed_counter("data_node/p2p/throttled_bytes")
        distributed = self.seed_counter("data_node/p2p/distributed_bytes")
        peer_hit = [self.peer_counter(peer, "data_node/p2p/hit_bytes") for peer in self.non_seeds]

        def read_with_p2p_disabled():
            return read_table(
                "//tmp/t",
                table_reader={
                    "fetch_from_peers": False,
                })

        for _ in range(10):
            assert read_with_p2p_disabled() == [{"a": 1}]

        time.sleep(2)

        disabled_peer_hit = sum(c.get_delta() for c in peer_hit)
        assert disabled_peer_hit == 0

        for _ in range(6):
            self.access_table()

        wait(lambda: throttled.get_delta() > 0)
        wait(lambda: distributed.get_delta() > 0)

        wait(lambda: sum(c.get_delta() for c in peer_hit) > disabled_peer_hit)

    @authors("prime")
    def test_no_distribution(self):
        throttled = self.seed_counter("data_node/p2p/throttled_bytes")

        for _ in range(2):
            self.access_table()
        time.sleep(2)

        assert throttled.get_delta() == 0

    @authors("prime")
    def test_simple_distribution(self):

        throttled = self.seed_counter("data_node/p2p/throttled_bytes")
        distributed = self.seed_counter("data_node/p2p/distributed_bytes")
        peer_hit = [self.peer_counter(peer, "data_node/p2p/hit_bytes") for peer in self.non_seeds]

        for _ in range(6):
            self.access_table()

        wait(lambda: throttled.get_delta() > 0)
        wait(lambda: distributed.get_delta() > 0)

        wait(lambda: sum(c.get_delta() for c in peer_hit) > 0)

    @authors("prime")
    def test_node_filter_tags(self):
        for non_seed in self.non_seeds:
            set("//sys/cluster_nodes/{0}/@user_tags".format(non_seed), ["tag42"])

        eligible_nodes = profiler_factory().at_node(self.seed).gauge("data_node/p2p/eligible_nodes")
        wait(lambda: eligible_nodes.get() == 0.0)

    @authors("prime")
    def test_chunk_cooldown(self):
        hot_chunk_count = profiler_factory().at_node(self.seed).gauge("data_node/p2p/hot_chunks")

        for _ in range(6):
            self.access_table()

        wait(lambda: hot_chunk_count.get() == 1)
        wait(lambda: hot_chunk_count.get() == 0)

    @authors("prime")
    def test_stress(self):
        def stress_table(i):
            path = "//tmp/t" + str(i)
            create("table", path, force=True)

            for i in range(16):
                write_table("<append=%true>" + path, [{"a": 1}])

            def run_reader():
                for _ in range(4):
                    read_table(path)

            readers = []
            for i in range(3):
                t = threading.Thread(target=run_reader)
                t.start()
                readers.append(t)

            for t in readers:
                t.join()

        threads = []
        for i in range(3):
            t = threading.Thread(target=stress_table, args=(i,))
            t.start()
            threads.append(t)

        for t in threads:
            t.join()

    @authors("prime")
    def test_dynamic_config(self):
        throttled = self.seed_counter("data_node/p2p/throttled_bytes")

        update_nodes_dynamic_config({
            "p2p": {"enabled": False},
        }, path="data_node", replace=True)

        for _ in range(10):
            self.access_table()
        time.sleep(2)

        assert throttled.get_delta() == 0

        update_nodes_dynamic_config({}, path="data_node", replace=True)

    @authors("prime")
    def test_last_seen_online(self):
        eligible_nodes = profiler_factory().at_node(self.seed).gauge("data_node/p2p/eligible_nodes")
        assert eligible_nodes.get() > 0

        update_nodes_dynamic_config({
            "p2p": {
                "enabled": True,
                "node_refresh_period": 1000,
                "node_staleness_timeout": 0,
            },
        }, path="data_node", replace=True)

        wait(lambda: eligible_nodes.get() == 0)

        update_nodes_dynamic_config({}, path="data_node", replace=True)


class TestP2PWithoutNodeDirectorySynchronizer(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 4
    NUM_SCHEDULERS = 0

    DELTA_NODE_CONFIG = {
        "data_node": {
            "p2p_block_distributor": {
                "enabled": False,
            },
            "p2p": {
                "enabled": True,
                "node_refresh_period": 1000,
                "chunk_cooldown_timeout": 10000,
                "hot_block_threshold": 3,
                "second_hot_block_threshold": 3,
                "node_tag_filter": "!tag42",
                "snooper_cache_override": {},
                "max_block_size": 128 * 1024 * 1024,
            }
        }
    }

    def setup_method(self):
        self.write_table()

        eligible_nodes = profiler_factory().at_node(self.seed).gauge("data_node/p2p/eligible_nodes")

        def check():
            count = eligible_nodes.get()
            return count is not None and count > 0
        wait(check)

        # NB(achains): Do not create sync node directory unlike the TestP2P::setup_method
        return

    def teardown_method(self):
        for node in ls("//sys/cluster_nodes"):
            set("//sys/cluster_nodes/{0}/@user_tags".format(node), [])

    def write_table(self):
        create("table", "//tmp/t", force=True)
        set("//tmp/t/@replication_factor", 1)
        write_table("//tmp/t", [{"a": 1}])
        chunk_id = get_singular_chunk_id("//tmp/t")

        # Node that is the seed for the only existing chunk.
        self.seed = str(get("#{0}/@stored_replicas/0".format(chunk_id)))
        self.nodes = ls("//sys/cluster_nodes")
        self.non_seeds = ls("//sys/cluster_nodes")
        self.non_seeds.remove(self.seed)
        assert len(self.non_seeds) == 3

    def access_table(self):
        return read_table("//tmp/t")

    def seed_counter(self, path):
        return profiler_factory().at_node(self.seed).counter(path)

    def peer_counter(self, peer, path):
        return profiler_factory().at_node(peer).counter(path)

    @authors("achains")
    def test_peer_reads_without_node_directory_synchronizer(self):
        throttled = self.seed_counter("data_node/p2p/throttled_bytes")
        distributed = self.seed_counter("data_node/p2p/distributed_bytes")
        peer_hit = [self.peer_counter(peer, "data_node/p2p/hit_bytes") for peer in self.non_seeds]

        def check_distribution_started():
            assert self.access_table() == [{"a": 1}]
            return throttled.get_delta() > 0 and distributed.get_delta() > 0

        wait(check_distribution_started)

        def check_peer_hit():
            assert self.access_table() == [{"a": 1}]
            return sum(c.get_delta() for c in peer_hit) > 0

        wait(check_peer_hit)

    @authors("pavook")
    def test_peer_reads_via_probe_block_set_without_node_directory_synchronizer(self):
        create("table", "//tmp/t_rf2", force=True)
        set("//tmp/t_rf2/@replication_factor", 2)
        write_table("//tmp/t_rf2", [{"a": 1}])
        chunk_id = get_singular_chunk_id("//tmp/t_rf2")
        wait(lambda: len(get("#{0}/@stored_replicas".format(chunk_id))) == 2)

        seeds = [str(r) for r in get("#{0}/@stored_replicas".format(chunk_id))]
        non_seeds = [n for n in ls("//sys/cluster_nodes") if n not in seeds]
        assert len(non_seeds) == 2

        for seed in seeds:
            eligible_nodes = profiler_factory().at_node(seed).gauge("data_node/p2p/eligible_nodes")
            wait(lambda: eligible_nodes.get() is not None and eligible_nodes.get() > 0)

        throttled = [self.peer_counter(seed, "data_node/p2p/throttled_bytes") for seed in seeds]
        distributed = [self.peer_counter(seed, "data_node/p2p/distributed_bytes") for seed in seeds]
        peer_hit = [self.peer_counter(peer, "data_node/p2p/hit_bytes") for peer in non_seeds]

        # Fresh driver with an empty NodeDirectory and no NodeDirectorySynchronizer so
        # non-seed peer descriptors must be fetched via ProbeBlockSet/GetBlockSet.
        driver_config = deepcopy(self.Env.configs["driver"])
        driver_config["api_version"] = 4
        fresh_driver = Driver(driver_config)

        def read_rf2():
            return read_table(
                "//tmp/t_rf2",
                table_reader={
                    "probe_peer_count": 2,
                    "use_chunk_prober": True,
                },
                driver=fresh_driver,
            )

        def check_distribution_started():
            assert read_rf2() == [{"a": 1}]
            return sum(c.get_delta() for c in throttled) > 0 and sum(c.get_delta() for c in distributed) > 0

        wait(check_distribution_started)

        def check_peer_hit():
            assert read_rf2() == [{"a": 1}]
            return sum(c.get_delta() for c in peer_hit) > 0

        wait(check_peer_hit)


class TestNodeDirectorySynchronizationOnTableRead(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 4
    NUM_SCHEDULERS = 0

    DELTA_NODE_CONFIG = {
        "data_node": {
            "p2p_block_distributor": {
                "enabled": False,
            },
            "p2p": {
                "enabled": True,
                "node_refresh_period": 1000,
                "chunk_cooldown_timeout": 10000,
                "hot_block_threshold": 3,
                "second_hot_block_threshold": 3,
                "node_tag_filter": "!tag42",
                "snooper_cache_override": {},
                "max_block_size": 128 * 1024 * 1024,
            }
        }
    }

    DELTA_DRIVER_CONFIG = {
        "enable_node_directory_synchronization_on_table_read": True,
    }

    def setup_method(self):
        self.write_table()

        eligible_nodes = profiler_factory().at_node(self.seed).gauge("data_node/p2p/eligible_nodes")

        def check():
            count = eligible_nodes.get()
            return count is not None and count > 0
        wait(check)

        # NB(achains): Do not create sync node directory unlike the TestP2P::setup_method
        return

    def teardown_method(self):
        for node in ls("//sys/cluster_nodes"):
            set("//sys/cluster_nodes/{0}/@user_tags".format(node), [])

    def write_table(self):
        create("table", "//tmp/t", force=True)
        set("//tmp/t/@replication_factor", 1)
        write_table("//tmp/t", [{"a": 1}])
        chunk_id = get_singular_chunk_id("//tmp/t")

        # Node that is the seed for the only existing chunk.
        self.seed = str(get("#{0}/@stored_replicas/0".format(chunk_id)))
        self.nodes = ls("//sys/cluster_nodes")
        self.non_seeds = ls("//sys/cluster_nodes")
        self.non_seeds.remove(self.seed)
        assert len(self.non_seeds) == 3

    def access_table(self):
        return read_table("//tmp/t")

    def seed_counter(self, path):
        return profiler_factory().at_node(self.seed).counter(path)

    def peer_counter(self, peer, path):
        return profiler_factory().at_node(peer).counter(path)

    @authors("achains")
    def test_p2p_distribution_with_sync_on_table_read(self):
        # Flag enable_node_directory_synchronization_on_table_read forces RecentSync on the first read, populating NodeDirectory
        # so peer descriptors resolve. peer_hit is therefore expected to be > 0.
        throttled = self.seed_counter("data_node/p2p/throttled_bytes")
        distributed = self.seed_counter("data_node/p2p/distributed_bytes")
        peer_hit = [self.peer_counter(peer, "data_node/p2p/hit_bytes") for peer in self.non_seeds]

        # Reach hot_block_threshold, no P2P yet.
        for _ in range(3):
            assert self.access_table() == [{"a": 1}]

        # Now we should hit peers
        for _ in range(6):
            assert self.access_table() == [{"a": 1}]

        wait(lambda: throttled.get_delta() > 0)
        wait(lambda: distributed.get_delta() > 0)

        wait(lambda: sum(c.get_delta() for c in peer_hit) > 0)
