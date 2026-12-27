from yt_driver_bindings import Driver
from yt_dynamic_tables_base import DynamicTablesBase, map_in_parallel

from yt_commands import (
    print_debug, wait, get_driver, get, set, ls, exists, create, alter_table, insert_rows, pull_rows,
    create_replication_card, create_chaos_table_replica, alter_table_replica,
    create_tablet_cell, wait_for_cells, mount_table, wait_for_tablet_state,
    sync_create_chaos_cell, create_chaos_cell_bundle, generate_chaos_cell_id, migrate_replication_cards,
    align_chaos_cell_tag)

import yt_error_codes

from yt.common import YtError
import yt.yson as yson

import builtins

##################################################################

MAX_KEY = [yson.to_yson_type(None, attributes={"type": "max"})]


class ChaosTestBase(DynamicTablesBase):
    SETUP_DEFAULT_BUNDLE_CLOCK_CLUSTER_TAG = True

    NUM_CLOCKS = 1
    NUM_MASTER_CACHES = 1
    NUM_NODES = 4
    NUM_CHAOS_NODES = 1

    DELTA_CHAOS_NODE_CONFIG = {
        "chaos_node": {
            "chaos_manager": {
                "era_commencing_period": 2,
            },
        },
    }

    def _get_drivers(self):
        return [get_driver(cluster=cluster_name) for cluster_name in self.get_cluster_names()]

    def _create_chaos_cell_bundle(
        self,
        name="c",
        peer_cluster_names=None,
        meta_cluster_names=[],
        clock_cluster_tag=None,
        node_tag_filter=None,
        options=None
    ):
        if peer_cluster_names is None:
            peer_cluster_names = self.get_cluster_names()
        return create_chaos_cell_bundle(
            name,
            peer_cluster_names,
            meta_cluster_names=meta_cluster_names,
            clock_cluster_tag=clock_cluster_tag,
            node_tag_filter=node_tag_filter,
            options=options)

    def _sync_create_chaos_cell(self, name="c", peer_cluster_names=None, meta_cluster_names=[], area="default", align_cell_tags=False):
        if peer_cluster_names is None:
            peer_cluster_names = self.get_cluster_names()
        if align_cell_tags:
            align_chaos_cell_tag()
        cell_id = generate_chaos_cell_id()
        sync_create_chaos_cell(name, cell_id, peer_cluster_names, meta_cluster_names=meta_cluster_names, area=area)
        return cell_id

    def _sync_create_chaos_bundle_and_cell(
        self,
        name="c",
        peer_cluster_names=None,
        meta_cluster_names=[],
        clock_cluster_tag=None,
        node_tag_filter=None,
        chaos_bundle_options=None,
        align_cell_tags=False,
    ):
        if peer_cluster_names is None:
            peer_cluster_names = self.get_cluster_names()
        self._create_chaos_cell_bundle(
            name=name,
            peer_cluster_names=peer_cluster_names,
            meta_cluster_names=meta_cluster_names,
            clock_cluster_tag=clock_cluster_tag,
            node_tag_filter=node_tag_filter,
            options=chaos_bundle_options)
        return self._sync_create_chaos_cell(
            name=name,
            peer_cluster_names=peer_cluster_names,
            meta_cluster_names=meta_cluster_names,
            align_cell_tags=align_cell_tags)

    def _sync_chaos_cell_peers(self, cell_id, peer_cluster_names):
        peer_orchids = []
        for peer_index, cluster_name in enumerate(peer_cluster_names):
            driver = get_driver(cluster=cluster_name)
            address = get(f"#{cell_id}/@peers/{peer_index}/address", driver=driver)
            orchid_path = f"//sys/cluster_nodes/{address}/orchid/chaos_cells/{cell_id}"
            peer_orchids.append((driver, orchid_path))

        def peer_orchids_are_ready():
            states = [get(f"{path}/hydra/state", driver=driver) for driver, path in peer_orchids]
            return states.count("leading") == 1 and all(
                state in ("leading", "following") for state in states)

        wait(peer_orchids_are_ready, ignore_exceptions=True)

    def _list_chaos_nodes(self, driver=None):
        nodes = ls("//sys/cluster_nodes", attributes=["state", "flavors"], driver=driver)
        return [node for node in nodes if ("chaos" in node.attributes["flavors"])]

    def _get_table_orchids(self, path, driver=None):
        tablets = get("{0}/@tablets".format(path), driver=driver)
        tablet_ids = [tablet["tablet_id"] for tablet in tablets]
        orchids = map_in_parallel(
            lambda tablet_id: get("#{0}/orchid".format(tablet_id), driver=driver),
            tablet_ids,
        )
        return orchids

    def _get_chaos_cell_orchid_path(self, cell_id, driver=None):
        address = get("#{0}/@peers/0/address".format(cell_id), driver=driver)
        return "//sys/cluster_nodes/{0}/orchid/chaos_cells/{1}".format(address, cell_id)

    def _get_chaos_cell_orchid(self, cell_id, path, driver=None):
        orchid_path = self._get_chaos_cell_orchid_path(cell_id, driver=driver)
        return get("{0}{1}".format(orchid_path, path), driver=driver)

    def _has_chaos_cell_orchid(self, cell_id, path, driver=None):
        orchid_path = self._get_chaos_cell_orchid_path(cell_id, driver=driver)
        return exists("{0}{1}".format(orchid_path, path), driver=driver)

    def _wait_for_chaos_lease_shortcuts(self, cell_id, lease_id, driver=None):
        def _are_shortcuts_granted():
            coordinators = self._get_chaos_cell_orchid(
                cell_id,
                f"/chaos_lease_manager/chaos_leases/{lease_id}/coordinators",
                driver=driver)
            return coordinators and all(state == "granted" for state in coordinators.values())

        wait(_are_shortcuts_granted)

    def _wait_for_card_era(self, replica, card_id, era=1, driver=None):
        import logging
        logger = logging.getLogger()

        def _find_replica(card, cluster_name, path):
            replica = next(filter(lambda r: r["cluster_name"] == cluster_name and r["replica_path"] == path, card["replicas"].values()), None)
            assert replica, f"Replica {cluster_name}:{path} is not found in the replication card"
            return replica

        def _enabled(replica):
            return replica["enabled"] if "enabled" in replica else (replica["state"] in ["enabled", "enabling"])

        def _check():
            nonlocal era
            nonlocal replica

            check_write = replica["mode"] == "sync" and _enabled(replica)
            path = replica["replica_path"]

            for orchid in self._get_table_orchids(path, driver=driver):
                if not orchid["replication_card"] or orchid["replication_card"]["era"] != era:
                    logger.debug("Waiting {0} for era {1} got {2}".format(path, era, orchid["replication_card"]["era"] if orchid["replication_card"] else None))
                    if orchid["replication_card"] and orchid["replication_card"]["era"] > era:
                        logger.debug("Renewing replication card era")
                        card = self._sync_replication_card(card_id)
                        era = card["era"]
                        cluster_name = replica["cluster_name"]
                        replica = _find_replica(card, cluster_name, path)
                    return False
                if check_write and orchid["write_mode"] != "direct":
                    logger.debug("Waiting {0} for direct write mode but got {1}".format(path, orchid["write_mode"]))
                    return False
            return True
        wait(_check)

    def _wait_for_table_card_timestamp(self, path, timestamp, driver=None):
        def _check():
            for orchid in self._get_table_orchids(path, driver=driver):
                if not orchid["replication_card"] or orchid["replication_card"]["current_timestamp"] < timestamp:
                    return False
            return True
        wait(_check)

    def _mount_replicas_list(self, replicas_list : list[tuple[str, Driver]]):
        def mount_and_wait(replica_path_and_driver):
            path, driver = replica_path_and_driver
            mount_table(path, driver=driver)
            wait_for_tablet_state(path, "mounted", driver=driver)

        map_in_parallel(mount_and_wait, replicas_list)

    def _mount_replicas(self, replicas : list[dict[str, any]]):
        self._mount_replicas_list(
            [(replica["replica_path"], get_driver(cluster=replica["cluster_name"])) for replica in replicas]
        )

    def _mount_replicas_with_hunk_storage(self, replicas, mount_hunk_storage=True):
        def attach_hunk_storage(replica):
            path = replica["replica_path"]
            driver = get_driver(cluster=replica["cluster_name"])
            self._attach_hunk_storage(path, path + "_hunks", driver=driver, mount=mount_hunk_storage)

        map_in_parallel(attach_hunk_storage, replicas)
        self._mount_replicas(replicas)

    def _sync_replication_card(self, card_id):
        def _check():
            card = get("#{0}/@".format(card_id))
            replicas = card["replicas"]
            return all(replica["state"] in ["enabled", "disabled"] and replica["mode"] in ["sync", "async"] for replica in replicas.values()) and len(card["coordinator_cell_ids"]) > 0
        wait(_check)
        return get("#{0}/@".format(card_id))

    def _create_chaos_table_replica(self, replica, **kwargs):
        attributes = {
            "enabled": replica.get("enabled", False)
        }
        for key in ["content_type", "mode", "replication_card_id", "table_path", "catchup", "replication_progress", "enable_replicated_table_tracker"]:
            if key in replica:
                attributes[key] = replica[key]
            if kwargs.get(key, None) is not None:
                attributes[key] = kwargs[key]
        return create_chaos_table_replica(replica["cluster_name"], replica["replica_path"], attributes=attributes)

    def _create_chaos_table_replicas(self, replicas, replication_card_id=None, table_path=None, catchup=None):
        return [self._create_chaos_table_replica(
            replica,
            replication_card_id=replication_card_id,
            table_path=table_path,
            catchup=catchup
        ) for replica in replicas]

    def _prepare_replica_tables(self, replicas, replica_ids, create_tablet_cells=True, mount_tables=True):
        created_cells = []
        created_tables = []

        def alter_table_and_create_cell(zipped_args):
            replica, replica_id = zipped_args
            path = replica["replica_path"]
            driver = get_driver(cluster=replica["cluster_name"])
            alter_table(path, upstream_replica_id=replica_id, driver=driver)
            created_tables.append((path, driver))
            if create_tablet_cells and len(ls("//sys/tablet_cells", driver=driver)) == 0:
                cell_id = create_tablet_cell(driver=driver)
                created_cells.append((cell_id, driver))

        map_in_parallel(alter_table_and_create_cell, zip(replicas, replica_ids))

        def wait_for_cell(created_cell):
            cell_id, driver = created_cell
            wait_for_cells([cell_id], driver=driver)

        map_in_parallel(wait_for_cell, created_cells)

        if mount_tables:
            self._mount_replicas_list(created_tables)

    def _create_replica_tables(self, replicas, replica_ids,
                               create_tablet_cells=True,
                               mount_tables=True,
                               ordered=False,
                               schema=None,
                               pivot_keys=None,
                               replication_progress=None,
                               tablet_cell_bundle=None,
                               trimmed_row_counts=None,
                               cumulative_data_weights=None,
                               tablet_count=None,
                               external_cell_tag=None):
        def create_replica(zipped_args):
            replica, replica_id = zipped_args
            path = replica["replica_path"]
            driver = get_driver(cluster=replica["cluster_name"])
            create_table = self._create_queue_table
            if ordered:
                create_table = self._create_ordered_table
            elif replica["content_type"] == "data":
                create_table = self._create_sorted_table
            kwargs = {"driver": driver, "upstream_replica_id": replica_id}
            if schema:
                kwargs["schema"] = schema
            if pivot_keys:
                kwargs["pivot_keys"] = pivot_keys
            if replication_progress:
                kwargs["replication_progress"] = replication_progress
            if tablet_cell_bundle:
                kwargs["tablet_cell_bundle"] = tablet_cell_bundle
            if replica["content_type"] == "queue":
                if trimmed_row_counts:
                    kwargs["trimmed_row_counts"] = trimmed_row_counts
                if cumulative_data_weights:
                    kwargs["cumulative_data_weights"] = cumulative_data_weights
            if tablet_count:
                if ordered:
                    kwargs["tablet_count"] = tablet_count
                else:
                    raise AttributeError(
                        "tablet_count is only supported for ordered tables, for other types use pivot keys instead"
                    )
            if external_cell_tag:
                kwargs["external"] = True
                kwargs["external_cell_tag"] = external_cell_tag

            create_table(path, **kwargs)

        map_in_parallel(create_replica, zip(replicas, replica_ids))

        self._prepare_replica_tables(replicas, replica_ids, create_tablet_cells=create_tablet_cells, mount_tables=mount_tables)

    def _sync_replication_era(self, card_id, replicas=None):
        replication_card = self._sync_replication_card(card_id)
        card_replicas = replication_card["replicas"].values()

        def _present(replica):
            return any([r["cluster_name"] == replica["cluster_name"] and r["replica_path"] == replica["replica_path"] for r in replicas])

        replicas = [replica for replica in card_replicas if _present(replica)] if replicas else card_replicas

        def _wait_for_replica(replica):
            cluster_name = replica["cluster_name"]
            driver = get_driver(cluster=cluster_name)
            self._wait_for_card_era(replica, card_id, era=replication_card["era"], driver=driver)

        map_in_parallel(_wait_for_replica, replicas)

    def _create_chaos_tables(
            self,
            cell_id,
            replicas,
            sync_replication_era=True,
            create_replica_tables=True,
            create_tablet_cells=True,
            mount_tables=True,
            ordered=False,
            schema=None,
            external_cell_tag=None):
        card_id = create_replication_card(chaos_cell_id=cell_id)
        replica_ids = self._create_chaos_table_replicas(replicas, replication_card_id=card_id)
        if create_replica_tables:
            self._create_replica_tables(
                replicas,
                replica_ids,
                create_tablet_cells,
                mount_tables,
                ordered,
                schema=schema,
                external_cell_tag=external_cell_tag
            )
        if sync_replication_era:
            self._sync_replication_era(card_id, replicas)
        return card_id, replica_ids

    def _sync_migrate_replication_cards(self, cell_id, card_ids, destination_cell_id, origin_driver=None, destination_driver=None):
        if destination_driver is None:
            destination_driver = origin_driver

        migrate_replication_cards(cell_id, card_ids, destination_cell_id=destination_cell_id)

        def _get_orchid_path(cell_id, driver=None):
            address = get(f"#{cell_id}/@peers/0/address", driver=driver)
            return "//sys/cluster_nodes/{0}/orchid/chaos_cells/{1}".format(address, cell_id)

        for card_id in card_ids:
            migration_path = "{0}/chaos_manager/replication_cards/{1}/state".format(
                _get_orchid_path(cell_id, driver=origin_driver),
                card_id
            )
            wait(lambda: get(migration_path, driver=origin_driver, default="migrated") == "migrated")

        for card_id in card_ids:
            migrated_card_path = "{0}/chaos_manager/replication_cards/{1}".format(
                _get_orchid_path(destination_cell_id, driver=destination_driver),
                card_id
            )
            wait(lambda: exists(migrated_card_path, driver=destination_driver))

    def _sync_alter_replica(self, card_id, replicas, replica_ids, replica_index, **kwargs):
        replica_id = replica_ids[replica_index]
        replica = replicas[replica_index]
        replica_driver = get_driver(cluster=replica["cluster_name"])
        alter_table_replica(replica_id, **kwargs)

        enabled = kwargs.get("enabled", None)
        mode = kwargs.get("mode", None)

        if enabled is not None:
            state = "enabled" if enabled else "disabled"
            wait(lambda: get(f"#{card_id}/@replicas/{replica_id}/state") == state)
        if mode is not None:
            wait(lambda: get(f"#{card_id}/@replicas/{replica_id}/mode") == mode)

        def _replica_checker(replica_info):
            if enabled is not None and replica_info["state"] != ("enabled" if enabled else "disabled"):
                return False
            if mode is not None and replica_info["mode"] != mode:
                return False
            return True

        def _check():
            orchids = self._get_table_orchids(replica["replica_path"], driver=replica_driver)
            if not any(orchid["replication_card"] for orchid in orchids):
                return False
            if not all(_replica_checker(orchid["replication_card"]["replicas"][replica_id]) for orchid in orchids):
                return False
            if len(builtins.set(orchid["replication_card"]["era"] for orchid in orchids)) > 1:
                return False
            replica_info = orchids[0]["replication_card"]["replicas"][replica_id]
            if replica_info["mode"] == "sync" and replica_info["state"] == "enabled":
                if not all(orchid["write_mode"] == "direct" for orchid in orchids):
                    return False
            return True

        wait(_check)

        replication_card = get("#{0}/@".format(card_id))
        era = replication_card["era"]

        def _era_in_sync():
            orchids = self._get_table_orchids(replica["replica_path"], driver=replica_driver)
            return all(orchid["replication_card"]["era"] == era for orchid in orchids)

        wait(_era_in_sync)

        def _check_sync():
            for replica_id, replica in replication_card["replicas"].items():
                if replica_id not in replica_ids:
                    continue
                if replica["mode"] != "sync" or replica["state"] != "enabled":
                    continue
                orchids = self._get_table_orchids(replica["replica_path"], driver=get_driver(cluster=replica["cluster_name"]))
                if not all(orchid["replication_card"]["era"] == era for orchid in orchids):
                    return False
            return True

        wait(_check_sync)

    def _update_mount_config(self, attributes):
        if "mount_config" not in attributes:
            attributes["mount_config"] = {}

        defaults = {
            "replication_progress_update_tick_period": 100,
            "validate_row_index_in_chaos_replication": True,
        }

        attributes["mount_config"] = defaults | attributes["mount_config"]

    def _create_sorted_table(self, path, **attributes):
        self._update_mount_config(attributes)
        super(ChaosTestBase, self)._create_sorted_table(path, **attributes)

    def _create_ordered_table(self, path, **attributes):
        self._update_mount_config(attributes)
        if "schema" not in attributes:
            attributes.update(
                {
                    "schema": [
                        {"name": "$timestamp", "type": "uint64"},
                        {"name": "key", "type": "int64"},
                        {"name": "value", "type": "string"},
                    ]
                }
            )
        if "commit_ordering" not in attributes:
            attributes.update({"commit_ordering": "strong"})
        super(ChaosTestBase, self)._create_ordered_table(path, **attributes)

    def _create_queue_table(self, path, **attributes):
        self._update_mount_config(attributes)
        attributes.update({"dynamic": True})
        if "schema" not in attributes:
            attributes.update({
                "schema": [
                    {"name": "key", "type": "int64", "sort_order": "ascending"},
                    {"name": "value", "type": "string"}]
                })
        driver = attributes.pop("driver", None)
        create("replication_log_table", path, attributes=attributes, driver=driver)

    def _insistent_insert_rows(self, table, rows, driver=None):
        def _do():
            try:
                insert_rows(table, rows, driver=driver)
                return True
            except YtError as err:
                print_debug("Insert into {0} failed: ".format(table), err)
                return False
        wait(_do)

    def _insistent_create(self, type, path, **kwargs):
        def _do():
            try:
                create(type, path, **kwargs)
                return True
            except YtError as err:
                if not (err.contains_code(yt_error_codes.Unavailable) or
                        err.contains_code(yt_error_codes.SomeParticipantsAreDown)):
                    raise
                print_debug("Create of {0} failed: ".format(path), err)
                return False
        wait(_do)

    def _init_replicated_table_tracker(self):
        def init_tracker(driver):
            set("//sys/@config/tablet_manager/replicated_table_tracker/use_new_replicated_table_tracker", True, driver=driver)
            set("//sys/@config/tablet_manager/replicated_table_tracker/bundle_health_cache", {
                "expire_after_successful_update_time": 100,
                "expire_after_failed_update_time": 100,
                "expire_after_access_time": 100,
                "refresh_time": 50,
                "expiration_period": 50,
            }, driver=driver)

        map_in_parallel(init_tracker, self._get_drivers())

    def _setup_bundle_clock(self, bundle_name: str):
        primary_cell_tag = get("//sys/@primary_cell_tag")
        clock_tag_path = f"//sys/tablet_cell_bundles/{bundle_name}/@options/clock_cluster_tag"
        for driver in self._get_drivers():
            set(clock_tag_path, primary_cell_tag, driver=driver)

    def setup_method(self, method):
        super(ChaosTestBase, self).setup_method(method)

        # TODO(babenko): consider moving to yt_env_setup.py
        def setup_for_driver(driver):
            synchronizer_config = {
                "enable": True,
                "sync_period": 100,
                "full_sync_period": 200,
            }
            set("//sys/@config/chaos_manager/alien_cell_synchronizer", synchronizer_config, driver=driver)

            discovery_config = {
                "peer_count": 1,
                "update_period": 100,
                "node_tag_filter": "master_cache"
            }
            set("//sys/@config/node_tracker/master_cache_manager", discovery_config, driver=driver)

            chaos_nodes = self._list_chaos_nodes(driver)
            for chaos_node in chaos_nodes:
                set("//sys/cluster_nodes/{0}/@user_tags/end".format(chaos_node), "chaos_cache", driver=driver)

        map_in_parallel(setup_for_driver, self._get_drivers())

        if self.SETUP_DEFAULT_BUNDLE_CLOCK_CLUSTER_TAG:
            self._setup_bundle_clock("default")

    def _get_schemas_by_name(self, schema_names):
        schemas = {
            "sorted_simple": [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            "sorted_value1": [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value1", "type": "string"},
            ],
            "sorted_value2": [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
                {"name": "value2", "type": "string"},
            ],
            "sorted_key2": [
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "key2", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            "sorted_key2_inverted": [
                {"name": "key2", "type": "int64", "sort_order": "ascending"},
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            "sorted_hash": [
                {"name": "hash", "type": "uint64", "sort_order": "ascending", "expression": "farm_hash(key)"},
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value", "type": "string"},
            ],
            "sorted_hash_value1": [
                {"name": "hash", "type": "uint64", "sort_order": "ascending", "expression": "farm_hash(key)"},
                {"name": "key", "type": "int64", "sort_order": "ascending"},
                {"name": "value1", "type": "string"},
            ],
            "ordered_simple": [
                {"name": "$timestamp", "type": "uint64"},
                {"name": "key", "type": "int64"},
                {"name": "value", "type": "string"},
            ],
            "ordered_value2": [
                {"name": "$timestamp", "type": "uint64"},
                {"name": "key", "type": "int64"},
                {"name": "value", "type": "string"},
                {"name": "value2", "type": "string"},
            ],
            "ordered_simple_int": [
                {"name": "$timestamp", "type": "uint64"},
                {"name": "key", "type": "int64"},
                {"name": "value", "type": "int64"},
            ],
        }
        return [schemas[name] for name in schema_names]

    def _create_chaos_supertable(self, prefix, clusters, sync_cluster, chaos_cell_bundle=None, replicated_table_options=None):
        crt = "{0}-crt".format(prefix)
        attributes = {}
        if chaos_cell_bundle:
            attributes["chaos_cell_bundle"] = chaos_cell_bundle
        if replicated_table_options:
            attributes["replicated_table_options"] = replicated_table_options
        create("chaos_replicated_table", crt, attributes=attributes)
        card_id = get("{0}/@replication_card_id".format(crt))

        replicas = [
            {
                "cluster_name": cluster,
                "content_type": content_type,
                "mode": "sync" if cluster == sync_cluster else "async",
                "enabled": True,
                "replica_path": "{0}-{1}-{2}".format(prefix, cluster, content_type),
            }
            for content_type in ["data", "queue"]
            for cluster in clusters
        ]
        replica_ids = self._create_chaos_table_replicas(replicas, table_path=crt)
        self._create_replica_tables(replicas, replica_ids)
        self._sync_replication_era(card_id, replicas)
        return crt, card_id, replicas, replica_ids

    def _get_rows_from_queue(self, path, replica_id):
        rows = pull_rows(
            path,
            replication_progress={
                "segments": [{"lower_key": [], "timestamp": 0}],
                "upper_key": MAX_KEY,
            },
            upstream_replica_id=replica_id,
        )

        encountered_keys = builtins.set()
        result_rows = []
        for row in rows:
            key = row["key"]
            assert key not in encountered_keys
            encountered_keys.add(key)

            assert len(row["value"]) == 1
            result_rows.append({"key": row["key"], "value": str(row["value"][0])})

        return sorted(result_rows, key=lambda row: row["key"])

    def _lookup_over_pull_rows(self, path, replica_id, key):
        for row in self._get_rows_from_queue(path, replica_id):
            if row["key"] == key:
                return row

        return None

    def _check_pull_fail_reason(self, errors, check_func):
        pull_failed_reason = errors[0]["inner_errors"][0]
        if (pull_failed_reason["message"] == "Unable to pick a queue replica to replicate from"):
            return any(
                check_func(error)
                for error in pull_failed_reason["inner_errors"][1]["inner_errors"]
            )
        else:
            return any(
                check_func(error)
                for error in errors[0]["inner_errors"]
            )

    def _chaos_lease_exists(self, lease_id):
        try:
            return exists(f"#{lease_id}")
        except YtError as err:
            if err.contains_code(yt_error_codes.ResolveErrorCode):
                return False
            raise err
