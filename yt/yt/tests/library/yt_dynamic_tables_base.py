from yt_env_setup import YTEnvSetup

from yt_helpers import profiler_factory

from yt_commands import (
    wait, ls, get, set, exists, create_dynamic_table, set_node_decommissioned,
    disable_tablet_cells_on_node, get_driver, get_cluster_drivers, print_debug,
    remove, insert_rows, write_hunks, build_snapshot, enable_tablet_cells_on_node, alter_table,
    sync_mount_table, sync_unmount_table,
    execute_batch, make_batch_request, get_batch_output
)

# Used by SmoothMovementHelper by name lookup.
from yt_commands import ( # noqa
    remount_table, create
)

from yt.yt.tests.library.smooth_movement_helper import (
    SmoothMovementHelperBase, CommandProvider as SmoothMomentHelperCommandProvider
)

from yt.common import YtError

import yt.yson as yson

import yt_error_codes

from concurrent.futures import ThreadPoolExecutor

import builtins
import time

##################################################################


def map_in_parallel(mapper, args):
    with ThreadPoolExecutor() as executor:
        return list(executor.map(mapper, args))


class DynamicTablesBase(YTEnvSetup):
    NUM_MASTERS = 1
    NUM_NODES = 6
    NUM_SCHEDULERS = 0
    USE_DYNAMIC_TABLES = True

    DELTA_DYNAMIC_MASTER_CONFIG = {
        "tablet_manager": {
            "leader_reassignment_timeout": 2000,
            "peer_revocation_timeout": 3000,
        }
    }

    DELTA_MASTER_CONFIG = {
        "chunk_manager": {
            "allow_multiple_erasure_parts_per_node": True
        }
    }

    @staticmethod
    def _testing_delay(delay=30):
        return {"testing": {"random_delay": delay}}

    DELTA_NODE_CONFIG = {
        "tablet_node": {
            "hydra_manager": {
                "recovery_min_log_level": "debug",
            },
        },
        "rpc_server": {
            "services": {
                "TabletService": {
                    "methods": {
                        "Write": _testing_delay(),
                        "RegisterTransactionActions": _testing_delay(),
                    },
                },
                "TransactionSupervisorService": {
                    "methods": {
                        "CommitTransaction": _testing_delay(),
                    },
                },
                "TransactionParticipantService": {
                    "methods": {
                        "CommitTransaction": _testing_delay(),
                        "PrepareTransaction": _testing_delay(),
                    },
                },
            },
        },
    }

    DELTA_DYNAMIC_NODE_CONFIG = {
        "%true": {
            "tablet_node": {
                "tablet_manager": {
                    "yield_before_building_lsm_actions": True,
                }
            }
        }
    }

    class CellsDisabled():
        def __init__(self, clusters, tablet_bundles=[], chaos_bundles=[], area_ids=[]):
            self._clusters = clusters
            self._tablet_bundles = tablet_bundles
            self._chaos_bundles = chaos_bundles
            self._area_ids = area_ids

        def __enter__(self):
            cell_orchids = self._capture_cell_orchids()
            self._set_tag_filters("invalid")
            self._wait_for_cells_failed(cell_orchids)

        def __exit__(self, exc_type, exception, traceback):
            self._set_tag_filters("")
            self._wait_for_cells_good()

        def _set_tag_filters(self, tag_filter):
            for cluster in self._clusters:
                driver = get_driver(cluster=cluster)
                for bundle in self._tablet_bundles:
                    set("//sys/tablet_cell_bundles/{0}/@node_tag_filter".format(bundle), tag_filter, driver=driver)
                for bundle in self._chaos_bundles:
                    set("//sys/chaos_cell_bundles/{0}/@node_tag_filter".format(bundle), tag_filter, driver=driver)
                for area_id in self._area_ids:
                    set("#{0}/@node_tag_filter".format(area_id), tag_filter, driver=driver)

        def _peer_orchid(self, node_address, cell_id):
            cell_type = int(cell_id.split("-")[2], 16) & 0xffff
            return "//sys/cluster_nodes/{0}/orchid/{1}_cells/{2}".format(
                node_address,
                {700: "tablet", 1200: "chaos"}[cell_type],
                cell_id
            )

        def _get_values(self, paths, driver):
            if not paths:
                return {}
            responses = execute_batch([
                make_batch_request("get", path=path, return_only_value=True)
                for path in paths
            ], driver=driver)
            return {path: get_batch_output(response) for path, response in zip(paths, responses)}

        def _capture_cell_orchids(self, strict=False):
            cells_by_cluster = {}
            for cluster in self._clusters:
                driver = get_driver(cluster=cluster)
                paths = [
                    "//sys/tablet_cell_bundles/{0}/@tablet_cell_ids".format(bundle)
                    for bundle in self._tablet_bundles
                ] + [
                    "//sys/chaos_cell_bundles/{0}/@tablet_cell_ids".format(bundle)
                    for bundle in self._chaos_bundles
                ] + ["#{0}/@cell_ids".format(area_id) for area_id in self._area_ids]
                cell_ids = [cell_id for ids in self._get_values(paths, driver).values() for cell_id in ids]
                peers_paths = ["#{0}/@peers".format(cell_id) for cell_id in cell_ids]
                peers_by_cell = self._get_values(peers_paths, driver)

                if strict and any("address" not in peer for peers in peers_by_cell.values() for peer in peers):
                    return None

                cells_by_cluster[cluster] = {
                    cell_id: [
                        self._peer_orchid(peer["address"], cell_id)
                        for peer in peers_by_cell["#{0}/@peers".format(cell_id)]
                        if not peer.get("alien", False)
                    ]
                    for cell_id in cell_ids
                }

            return cells_by_cluster

        def _wait_for_cells_good(self):
            print_debug("Waiting for cells to become good after reenabling...")

            def _check_orchids():
                cell_orchids = self._capture_cell_orchids(strict=True)
                if cell_orchids is None:
                    return False

                for cluster in self._clusters:
                    driver = get_driver(cluster=cluster)
                    cells = cell_orchids[cluster]
                    paths = ["#{0}/@config_version".format(cell_id) for cell_id in cells] + [
                        "{0}/{1}".format(orchid, suffix)
                        for peers_orchids in cells.values()
                        for orchid in peers_orchids
                        for suffix in ["config_version", "hydra/active"]
                    ]
                    health_paths = ["#{0}/@health".format(cell_id) for cell_id in cells]
                    try:
                        values = self._get_values(paths, driver)
                        health_values = [
                            self._get_values(health_paths, other_driver)
                            for other_driver in get_cluster_drivers(driver)
                        ]
                        for cell_id, peers_orchids in cells.items():
                            expected_config_version = values["#{0}/@config_version".format(cell_id)]
                            config_versions = [values["{0}/config_version".format(orchid)] for orchid in peers_orchids]
                            if any(version != expected_config_version for version in config_versions):
                                print_debug("Cell {0} is not ready: expected config version: {1}, versions got: {2}".format(
                                    cell_id,
                                    expected_config_version,
                                    config_versions
                                ))
                                return False

                            peers_active = [values["{0}/hydra/active".format(orchid)] for orchid in peers_orchids]
                            if not all(peers_active):
                                print_debug("Cell {0} is not ready: some peers are not active: {1}".format(cell_id, peers_active))
                                return False

                            peers_healths = [health["#{0}/@health".format(cell_id)] for health in health_values]
                            if not all(health == "good" for health in peers_healths):
                                print_debug("Cell {0} is not ready: some peers are not healthy: {1}".format(cell_id, peers_healths))
                                return False
                    except YtError:
                        return False

                return True

            wait(_check_orchids)

        def _wait_for_cells_failed(self, cell_orchids):
            print_debug("Waiting for cells to fail after disabling...")
            for cluster in self._clusters:
                driver = get_driver(cluster=cluster)
                cells = cell_orchids[cluster]
                requests = [
                    make_batch_request("exists", path=orchid, return_only_value=True)
                    for peers_orchids in cells.values()
                    for orchid in peers_orchids
                ]

                def all_orchids_gone():
                    outputs = [get_batch_output(response) for response in execute_batch(requests, driver=driver)]
                    if driver.get_config()["api_version"] == 4:
                        outputs = [output["value"] for output in outputs]
                    return not any(outputs)

                if requests:
                    wait(all_orchids_gone)

                health_paths = ["#{0}/@health".format(cell_id) for cell_id in cells]
                for other_driver in get_cluster_drivers(driver):
                    wait(lambda: all(
                        health in ["failed", "degraded"]
                        for health in self._get_values(health_paths, other_driver).values()
                    ))

                peers_paths = ["#{0}/@peers".format(cell_id) for cell_id in cells]
                peers_by_cell = self._get_values(peers_paths, driver)
                assert all(
                    peer.get("alien", False) or peer["state"] == "none"
                    for peers in peers_by_cell.values()
                    for peer in peers
                )

    class RpcProxyDynamicConfig:
        def __init__(self, config_path, new_value, driver=None):
            self._config_path = config_path
            self._driver = driver
            self._new_value = new_value
            self._old_config = None
            if exists("//sys/rpc_proxies/@config", driver=driver):
                self._old_config = get("//sys/rpc_proxies/@config", driver=driver)

        def __enter__(self):
            self._set_proxies_config(self._config_path, self._new_value, self._driver)

        def __exit__(self, exc_type, exception, traceback):
            self._set_proxies_config("", self._old_config, self._driver)

        def _update_and_wait(self, callback, driver):
            proxies = ls("//sys/rpc_proxies", driver=driver)
            orchid_path = "orchid/dynamic_config_manager/last_config_change_time"
            update_times = {proxy: get(f"//sys/rpc_proxies/{proxy}/{orchid_path}", driver=driver) for proxy in proxies}
            callback()
            wait(lambda: all(get(f"//sys/rpc_proxies/{proxy}/{orchid_path}", driver=driver) != update_times[proxy] for proxy in proxies))

        def _set_proxies_config(self, config_path, config_value, driver=None):
            if config_value is not None:
                prev = 0
                while config_path.find('/', prev) != -1:
                    next = config_path.find('/', prev)
                    path = "//sys/rpc_proxies/@config" + config_path[:next]
                    if not exists(path, driver=driver):
                        set(path, {}, driver=driver)
                    prev = next + 1

                self._update_and_wait(lambda: set(f"//sys/rpc_proxies/@config{config_path}", config_value, driver=driver), driver)

                if config_path != "":
                    proxies = ls("//sys/rpc_proxies", driver=driver)
                    orchid_path = f"orchid/dynamic_config_manager/effective_config{config_path}"
                    for proxy in proxies:
                        wait(lambda: get(f"//sys/rpc_proxies/{proxy}/{orchid_path}", driver=driver) == config_value, ignore_exceptions=True)
            else:
                assert config_path == ""
                self._update_and_wait(lambda: remove("//sys/rpc_proxies/@config", driver=driver), driver)

                proxies = ls("//sys/rpc_proxies", driver=driver)
                orchid_path = "orchid/dynamic_config_manager/raw_config_patch"
                for proxy in proxies:
                    wait(lambda: not exists(f"//sys/rpc_proxies/{proxy}/{orchid_path}", driver=driver))

    def _create_sorted_table(self, path, **attributes):
        if "schema" not in attributes:
            schema = yson.YsonList([
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ])
            schema.attributes["unique_keys"] = True
            attributes.update({"schema": schema})
        create_dynamic_table(path, **attributes)

    def _create_ordered_table(self, path, **attributes):
        if "schema" not in attributes:
            attributes.update(
                {
                    "schema": [
                        {"name": "key", "type": "int64"},
                        {"name": "value", "type": "string"},
                    ]
                }
            )
        create_dynamic_table(path, **attributes)

    def _create_table(self, path, sorted, **attributes):
        if sorted:
            self._create_sorted_table(path, **attributes)
        else:
            self._create_ordered_table(path, **attributes)

    def _get_recursive(self, path, result=None, driver=None):
        if result is None or result.attributes.get("opaque", False):
            result = get(path, attributes=["opaque"], driver=driver)
        if isinstance(result, dict):
            for key, value in list(result.items()):
                result[key] = self._get_recursive(path + "/" + key, value, driver=driver)
        if isinstance(result, list):
            for index, value in enumerate(result):
                result[index] = self._get_recursive(path + "/" + str(index), value, driver=driver)
        return result

    def _find_tablet_orchid(self, address, tablet_id, driver=None):
        def _do():
            path = "//sys/cluster_nodes/{}/orchid/tablet_cells".format(address)
            cells = ls(path, driver=driver)
            for cell_id in cells:
                if get("{}/{}/hydra/active".format(path, cell_id), False, driver=driver):
                    tablets = ls("{}/{}/tablets".format(path, cell_id), driver=driver)
                    if tablet_id in tablets:
                        try:
                            return self._get_recursive("{}/{}/tablets/{}".format(path, cell_id, tablet_id), driver=driver)
                        except YtError:
                            return None
            return None

        for attempt in range(5):
            result = _do()
            if result is not None:
                return result
        return None

    def _get_pivot_keys(self, path):
        tablets = get(path + "/@tablets")
        return [tablet["pivot_key"] for tablet in tablets]

    def _decommission_all_peers(self, cell_id):
        addresses = []
        peers = get("#" + cell_id + "/@peers")
        for x in peers:
            addr = x["address"]
            addresses.append(addr)
            set_node_decommissioned(addr, True)
        return addresses

    def _get_table_profiling(self, table, user=None, tablet_cell_bundle="default", driver=None):
        class Profiling:
            def __init__(self):
                self.profiler = profiler_factory(driver=driver).at_tablet_node(table, tablet_cell_bundle)
                self.tags = {
                    "table_path": table,
                }
                if user is not None:
                    self.tags["user"] = user

            def get_counter(self, counter_name, tags={}):
                return self.profiler.get(
                    counter_name,
                    dict(self.tags, **tags),
                    postprocessor=float,
                    verbose=False,
                    default=0)

            def get_all_time_max(self, counter_name, tags={}):
                return self.profiler.get(
                    counter_name,
                    dict(self.tags, **tags),
                    postprocessor=lambda data: data.get('all_time_max'),
                    summary_as_max_for_all_time=True,
                    export_summary_as_max=True,
                    verbose=False,
                    default=0)

            def has_projections_with_tags(self, counter_name, required_tags):
                return len(self.profiler.get_all(counter_name, required_tags, verbose=False)) > 0

        return Profiling()

    def _disable_tablet_cells_on_peer(self, cell):
        peer = get("#{0}/@peers/0/address".format(cell))
        disable_tablet_cells_on_node(peer, "disable tablet cells on peer")

        def check():
            peers = get("#{0}/@peers".format(cell))
            if len(peers) == 0:
                return False
            if "address" not in peers[0]:
                return False
            if peers[0]["address"] == peer:
                return False
            return True

        wait(check)

    def _enable_data_node_lookup(self, path):
        set("{}/@enable_data_node_lookup".format(path), True)
        if exists("{}/@chunk_reader".format(path)):
            set("{}/@chunk_reader/prefer_local_replicas".format(path), False)
        else:
            set("{}/@chunk_reader".format(path), {"prefer_local_replicas": False})

    def _get_store_chunk_ids(self, path, driver=None):
        for _ in range(5):
            try:
                chunk_ids = get(path + "/@chunk_ids", driver=driver)
                return [chunk_id for chunk_id in chunk_ids if get("#{}/@chunk_type".format(chunk_id), driver=driver) == "table"]
            except YtError as err:
                if not err.is_resolve_error():
                    raise
        raise RuntimeError("Method get_store_chunk_ids failed")

    def _get_chunk_ids(self, path="//tmp/t"):
        chunk_ids = get("{}/@chunk_ids".format(path))
        store_chunk_ids = builtins.set(self._get_store_chunk_ids(path))
        hunk_chunk_ids = builtins.set([chunk_id for chunk_id in chunk_ids if chunk_id not in store_chunk_ids])
        return store_chunk_ids, hunk_chunk_ids

    def _get_hunk_chunk_ids(self, path):
        for _ in range(5):
            try:
                chunk_ids = get(path + "/@chunk_ids")
                return [chunk_id for chunk_id in chunk_ids if get("#{}/@chunk_type".format(chunk_id)) == "hunk"]
            except YtError as err:
                if not err.is_resolve_error():
                    raise
        raise RuntimeError("Method get_hunk_chunk_ids failed")

    def _setup_for_value_dictionary_compression(self, path):
        set(f"{path}/@mount_config/enable_lsm_verbose_logging", True)
        set(f"{path}/@mount_config/value_dictionary_compression", {
            "enable": True,
            "column_dictionary_size": 256,
            "max_processed_chunk_count": 2,
            "backoff_period": 1000,
        })
        set(f"{path}/@hunk_chunk_reader/max_decompression_blob_size", 100)

    def _wait_value_dictionaries_built(self, path, previous_hunk_chunk_count):
        # One dictionary hunk chunk for each of two policies.
        wait(lambda: len(self._get_hunk_chunk_ids(path)) == previous_hunk_chunk_count + 2)

    def _find_data_hunk_chunks(self, path):
        data_hunk_chunk_ids = builtins.set()
        for chunk_id in self._get_store_chunk_ids(path):
            for ref in get("#{}/@hunk_chunk_refs".format(chunk_id)):
                if ref["hunk_count"] != 0:
                    data_hunk_chunk_ids.add(ref["chunk_id"])
        return list(data_hunk_chunk_ids)

    def _find_referenced_dictionary_hunk_chunks(self, path, expected_count):
        def _do_find_referenced_dictionary_hunk_chunks():
            data_hunk_chunk_ids = self._find_data_hunk_chunks(path)
            dictionary_hunk_chunk_ids = [
                chunk_id
                for chunk_id in self._get_hunk_chunk_ids(path)
                if chunk_id not in data_hunk_chunk_ids
            ]
            tablet_info = get("{}/@tablets/0".format(path))

            def is_referenced_dictionary(chunk_id):
                try:
                    hunk_chunk_info = get(
                        "//sys/cluster_nodes/{}/orchid/tablet_cells/{}/tablets/{}/hunk_chunks/{}".format(
                            tablet_info["cell_leader_address"],
                            tablet_info["cell_id"],
                            tablet_info["tablet_id"],
                            chunk_id,
                        )
                    )
                    return (
                        "dictionary_compression_policy" in hunk_chunk_info and
                        not hunk_chunk_info["dangling"]
                    )
                except YtError as err:
                    if err.contains_code(yt_error_codes.ResolveErrorCode):
                        return False
                    raise

            return [
                chunk_id for chunk_id in dictionary_hunk_chunk_ids
                if is_referenced_dictionary(chunk_id)
            ]

        if expected_count is None:
            return _do_find_referenced_dictionary_hunk_chunks()

        wait(lambda: len(_do_find_referenced_dictionary_hunk_chunks()) == expected_count)
        return _do_find_referenced_dictionary_hunk_chunks()

    def _get_delta_profiling_wrapper(self, profiling_path, counters, table, user=None):
        self_ = self

        class Wrapper:
            def __init__(self):
                self.tablet_profiling = self_._get_table_profiling(table, user)
                self.profiling_path = profiling_path
                self.amount = len(counters)
                self.counters = counters
                self.values = [self._get_counter(counters[i]) for i in range(self.amount)]
                self.deltas = [0] * self.amount

            def _get_counter(self, counter):
                return self.tablet_profiling.get_counter(f"{self.profiling_path}/{counter}")

            def get_deltas(self):
                self.deltas = [self._get_counter(self.counters[i]) - self.values[i] for i in range(self.amount)]
                return self.deltas

            def commit(self):
                for i in range(self.amount):
                    self.values[i] += self.deltas[i]
                    self.deltas[i] = 0

        return Wrapper()

    def _get_key_filter_profiling_wrapper(self, method, table, user=None):
        entry = "range" if method == "select" else "key"

        def get_counter(counter_pref):
            return f"{counter_pref}_{entry}_count"

        return self._get_delta_profiling_wrapper(
            f"{method}/{entry}_filter",
            [get_counter("input"), get_counter("filtered_out"), get_counter("false_positive")],
            table,
            user,
        )

    def _init_tablet_sensor(self, path, name, tags=None, fixed_tags=None):
        sensors = [None]

        def _do_init():
            sensors[0] = profiler_factory().at_tablet_node(
                path,
                fixed_tags=fixed_tags).counter(name=name, tags=tags)
            if sensors[0].start_value != 0:
                return False
            return True

        wait(lambda: _do_init())

        return sensors[0]

    def _create_hunk_storage(self, name, driver=None, **attributes):
        attributes.setdefault("store_rotation_period", 10000)
        attributes.setdefault("store_removal_grace_period", 10000)
        attributes.setdefault("scan_backoff_period", 1000)
        return create("hunk_storage", name, attributes=attributes, driver=driver)

    def _attach_hunk_storage(self, table_path, hunk_storage_path, driver=None, mount=True):
        attributes = {"external": get(f"{table_path}/@external", driver=driver)}
        if attributes["external"]:
            attributes["external_cell_tag"] = get(f"{table_path}/@external_cell_tag", driver=driver)
        hunk_storage_id = self._create_hunk_storage(hunk_storage_path, driver=driver, **attributes)
        set(f"{table_path}/@hunk_storage_id", hunk_storage_id, driver=driver)
        if mount:
            sync_mount_table(hunk_storage_path, driver=driver)
        return hunk_storage_id

    def _flush_and_check_hunk_chunk_refs(self, path, payloads, driver=None):
        sync_unmount_table(path, driver=driver)
        chunk_ids = self._get_store_chunk_ids(path, driver=driver)
        assert chunk_ids
        refs = [ref for chunk_id in chunk_ids
                for ref in get(f"#{chunk_id}/@hunk_chunk_refs", driver=driver)]
        assert sum(ref["hunk_count"] for ref in refs) == len(payloads)
        assert sum(ref["total_hunk_length"] for ref in refs) == sum(map(len, payloads))
        assert all(get("#{}/@chunk_type".format(ref["chunk_id"]), driver=driver) == "journal" for ref in refs)
        sync_mount_table(path, driver=driver)
        return {ref["chunk_id"] for ref in refs}

    def _insert_rows_with_hunk_storage(self, path, rows, tx=None, retry_count=100, driver=None):
        last_error = None
        iteration = 0
        while iteration < retry_count:
            iteration += 1
            try:
                if tx is not None:
                    insert_rows(path, rows, tx=tx, driver=driver)
                else:
                    insert_rows(path, rows, driver=driver)
                return
            except YtError as e:
                if not e.contains_code(yt_error_codes.HunkTabletStoreToggleConflict) and \
                   not e.contains_code(yt_error_codes.HunkStoreAllocationFailed):
                    raise e
                last_error = e
                time.sleep(0.1)
        raise last_error

    def _write_hunks_with_retries(self, path, rows, tablet_index=0, retry_count=100):
        last_error = None
        iteration = 0
        while iteration < retry_count:
            iteration += 1
            try:
                result = write_hunks(path, rows, tablet_index=tablet_index)
                return result
            except YtError as e:
                if not e.contains_code(yt_error_codes.HunkTabletStoreToggleConflict) and \
                   not e.contains_code(yt_error_codes.HunkStoreAllocationFailed):
                    raise e
                last_error = e
                time.sleep(0.1)
        raise last_error

    def _restart_cell(self, cell_id, sync=True, with_snapshot=False):
        def _get_peer_address():
            for peer in get(f"#{cell_id}/@peers"):
                if address := peer.get("address"):
                    return address

        node_address = _get_peer_address()
        if with_snapshot:
            build_snapshot(cell_id)
        disable_tablet_cells_on_node(node_address)
        wait(lambda: _get_peer_address() != node_address)
        enable_tablet_cells_on_node(node_address)
        if sync:
            wait(lambda: get(f"#{cell_id}/@health") == "good")

    def _alter_to_static(self, path="//tmp/t"):
        def _wait_sealed():
            _, hunk_chunk_ids = self._get_chunk_ids(path)
            for hunk_chunk_id in hunk_chunk_ids:
                if not get("#{}/@sealed".format(hunk_chunk_id)):
                    return False
            return True

        wait(lambda: _wait_sealed())
        set("//sys/@config/tablet_manager/enable_alter_to_static_with_hunks", True)
        alter_table(path, dynamic=False)


##################################################################


class IntegrationTestCommandProvider(SmoothMomentHelperCommandProvider):
    _command_mapping = {
        "list": "ls",
        "wait": "wait",
        "print_debug": "print_debug",
    }

    _driverless_commands = {
        "wait",
        "print_debug",
    }

    driver = None

    @classmethod
    def _make_command(cls, command_name):
        if command_name in cls._driverless_commands:
            return lambda self, *args, **kwargs: globals()[command_name](*args, **kwargs)
        else:
            return lambda self, *args, **kwargs: globals()[command_name](*args, **(kwargs | {"driver": self.driver}))


class SmoothMovementHelper(
    SmoothMovementHelperBase,
    IntegrationTestCommandProvider
):
    def __init__(self, *args, **kwargs):
        self.driver = kwargs.pop("driver", None)
        super().__init__(*args, **kwargs)
