from yt_commands import (authors, make_ace, wait, get, set, create, sync_mount_table, sync_unmount_table,
                         sync_freeze_table, get_driver, select_rows, print_debug, link,
                         check_permission, register_queue_consumer, unregister_queue_consumer, commit_transaction,
                         list_queue_consumer_registrations, raises_yt_error, retry_yt_error, create_user,
                         sync_create_cells, remove, pull_queue, pull_consumer, advance_consumer, insert_rows,
                         start_transaction, ls, wait_for_tablet_state, delete_rows)

from yt_queue_agent_test_base import (QueueConsumerRegistration, TestQueueAgentBase, ReplicatedObjectBase,
                                      CypressSynchronizerOrchid, QueueConsumerRegistrationManagerBase, GenericObjectPath)

from yt_env_setup import (
    Restarter,
    RPC_PROXIES_SERVICE)

import yt.environment.init_queue_agent_state as init_queue_agent_state

import yt_error_codes

from yt.common import update, YtError
from yt.yson import YsonEntity
from yt.ypath import parse_ypath

import builtins
import pytest
from typing import Literal


class TestQueueConsumerApiBase(QueueConsumerRegistrationManagerBase, ReplicatedObjectBase):
    def _get_drivers(self, clusters=None):
        if clusters is None:
            clusters = self.get_cluster_names()
        return [get_driver(cluster=cluster) for cluster in clusters]

    def setup_method(self, method):
        # NB: Make sure this is evaluated before creating cells.

        super(TestQueueConsumerApiBase, self).setup_method(method)

        primary_cell_tag = get("//sys/@primary_cell_tag")
        for driver in self._get_drivers():
            set("//sys/tablet_cell_bundles/default/@options/clock_cluster_tag", primary_cell_tag, driver=driver)

    def _create_cells(self):
        for driver in self._get_drivers():
            sync_create_cells(1, driver=driver)

    def _create_chaos_registration_table(self, root="//tmp",
                                         schema=init_queue_agent_state.REGISTRATION_TABLE_SCHEMA):
        self._init_replicated_table_tracker()
        cell_id = self._sync_create_chaos_bundle_and_cell()
        set("//sys/chaos_cell_bundles/c/@metadata_cell_id", cell_id)

        replicated_table_options = {
            "enable_replicated_table_tracker": True,
            "min_sync_replica_count": 1,
            "tablet_cell_bundle_name_ttl": 1000,
            "tablet_cell_bundle_name_failure_interval": 100,
        }

        data_replica_path = f"{root}/chaos_consumer_registrations"
        queue_replica_path = f"{root}/chaos_consumer_registrations_queue"

        # Configuration:
        #    - 2 sync queues (do we need more?)
        #    - async data replicas on every cluster
        #    - async queues on every cluster w/o a sync queue?

        replicas = [
            {"cluster_name": "primary", "content_type": "data", "mode": "async", "enabled": True,
             "replica_path": data_replica_path},
            {"cluster_name": "primary", "content_type": "queue", "mode": "async", "enabled": True,
             "replica_path": queue_replica_path},
            {"cluster_name": "remote_0", "content_type": "data", "mode": "async", "enabled": True,
             "replica_path": data_replica_path},
            {"cluster_name": "remote_0", "content_type": "queue", "mode": "sync", "enabled": True,
             "replica_path": queue_replica_path},
            {"cluster_name": "remote_1", "content_type": "data", "mode": "async", "enabled": True,
             "replica_path": data_replica_path},
            {"cluster_name": "remote_1", "content_type": "queue", "mode": "sync", "enabled": True,
             "replica_path": queue_replica_path},
        ]

        replica_ids, card_id = self._create_chaos_replicated_table_base(
            "//tmp/crt", replicas, schema, replicated_table_options, sync_replication_era=False)
        wait(lambda: all([get("#{0}/@mode".format(replica)) == "sync" for replica in replica_ids]))
        self._sync_replication_era(card_id)

        clusters = builtins.set(self.get_cluster_names())

        return {
            "local_replica_path": data_replica_path,
            "replica_clusters": clusters,
            "state_write_path": data_replica_path,
            "state_read_path": parse_ypath(f'<clusters=[{";".join(clusters)}]>{data_replica_path}'),
            "read_availability_clusters": builtins.set(),
            "write_availability_clusters": builtins.set(),
        }

    def _create_replicated_registration_table(self, root="//tmp",
                                              schema=init_queue_agent_state.REGISTRATION_TABLE_SCHEMA, replicas_mode="async"):
        self._create_cells()

        table_path = f"{root}/replicated_consumer_registrations"

        clusters = self.get_cluster_names()
        write_cluster = clusters[0]
        read_clusters = builtins.set(clusters[1:])

        replicas = [{"replica_path": table_path, "cluster_name": remote_cluster, "enabled": True, "mode": replicas_mode}
                    for remote_cluster in read_clusters]

        self._create_replicated_table_base(table_path, replicas, schema)

        return {
            "local_replica_path": table_path,
            "replica_clusters": read_clusters,
            "state_write_path": parse_ypath(f"{write_cluster}:{table_path}"),
            "state_read_path": parse_ypath(f'<clusters=[{";".join(read_clusters)}]>{table_path}'),
            "read_availability_clusters": builtins.set(),
            "write_availability_clusters": {write_cluster},
        }

    def _create_simple_registration_table(self, root="//tmp",
                                          schema=init_queue_agent_state.REGISTRATION_TABLE_SCHEMA):
        self._create_cells()
        table_path = f"{root}/simple_consumer_registrations"

        create("table", table_path, attributes={"dynamic": True, "schema": schema})
        sync_mount_table(table_path)

        cluster = self.get_cluster_names()[0]

        return {
            "local_replica_path": table_path,
            "replica_clusters": {cluster},
            "state_write_path": parse_ypath(f"{cluster}:{table_path}"),
            "state_read_path": parse_ypath(f"<clusters=[{cluster}]>{table_path}"),
            "read_availability_clusters": {cluster},
            "write_availability_clusters": {cluster},
        }

    def _create_replicated_registration_table_with_replicas(
            self, replica_clusters, async_cluster, root="//tmp",
            schema=init_queue_agent_state.REGISTRATION_TABLE_SCHEMA):
        self._create_cells()

        replicated_table_path = f"{root}/replicated_consumer_registrations"
        replica_path = f"{root}/consumer_registrations_replica"

        write_cluster = self.get_cluster_names()[0]

        async_clusters = {async_cluster} if isinstance(async_cluster, str) else builtins.set(async_cluster)
        replicas = [{"replica_path": replica_path, "cluster_name": cluster, "enabled": True,
                     "mode": "async" if cluster in async_clusters else "sync"}
                    for cluster in replica_clusters]

        self._create_replicated_table_base(replicated_table_path, replicas, schema)

        return {
            "local_replica_path": replica_path,
            "state_write_path": parse_ypath(f"{write_cluster}:{replicated_table_path}"),
            "state_read_path": parse_ypath(f'<clusters=[{";".join(replica_clusters)}]>{replica_path}'),
        }


class TestConsumerRegistrations(TestQueueConsumerApiBase):
    NUM_TEST_PARTITIONS = 4

    NUM_REMOTE_CLUSTERS = 2
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True

    ENABLE_MULTIDAEMON = False  # There are component restarts.

    @staticmethod
    def _replica_registrations_are(local_replica_path, expected_registrations, driver):
        registrations = {QueueConsumerRegistration.from_select(r)
                         for r in select_rows(f"* from [{local_replica_path}]", driver=driver)}
        if registrations != expected_registrations:
            print_debug(f"Registrations differ: {registrations} and {expected_registrations}")
        return registrations == expected_registrations

    @staticmethod
    def listed_registrations_are_equal(listed_registrations, expected_registrations):
        expected_registrations = {r if isinstance(r, QueueConsumerRegistration) else QueueConsumerRegistration(*r)
                                  for r in expected_registrations}
        actual_registrations = {r if isinstance(r, QueueConsumerRegistration) else QueueConsumerRegistration.from_list_registrations(r) for r in listed_registrations}

        if actual_registrations != expected_registrations:
            print_debug(f"Listed registrations differ: {actual_registrations} and {expected_registrations}")
            return False

        return True

    # COMPAT(apachee): Only relevant for legacy implementation, since async expiring cache implementation
    # only fetches requested registrations.
    @classmethod
    def _cached_registrations_are(cls, driver, expected_registrations):
        implementation = cls._get_registration_manager_applied_implementation()

        if implementation == "legacy":
            return cls._legacy_cached_registrations_are(expected_registrations, driver)
        else:
            # Only check implementation attribute.
            return cls._async_expiring_cache_cached_registrations_are(driver)

    @staticmethod
    def _legacy_cached_registrations_are(expected_registrations, driver):
        for proxy in get("//sys/rpc_proxies", driver=driver).keys():
            orchid_path = f"//sys/rpc_proxies/{proxy}/orchid/cluster_connection/queue_consumer_registration_manager"
            orchid_value = get(orchid_path, driver=driver)
            assert orchid_value.attributes["queue_consumer_registration_manager_implementation"] == "legacy"

            orchid_registrations = {
                QueueConsumerRegistration.from_orchid(r)
                for r in orchid_value["registrations"]
            }

            if orchid_registrations != expected_registrations:
                print_debug(f"Registrations differ: {orchid_registrations} and {expected_registrations}")
                return False
        return True

    @staticmethod
    def _async_expiring_cache_cached_registrations_are(driver):
        for proxy in ls("//sys/rpc_proxies", driver=driver):
            orchid_path = f"//sys/rpc_proxies/{proxy}/orchid/cluster_connection/queue_consumer_registration_manager"
            orchid_value = get(orchid_path, driver=driver)
            assert orchid_value.attributes["queue_consumer_registration_manager_implementation"] == "async_expiring_cache"

        return True

    def _registrations_are(self, local_replica_path, replica_clusters, expected_registrations):
        expected_registrations = {QueueConsumerRegistration(*r) for r in expected_registrations}
        replica_registrations = all(self._replica_registrations_are(local_replica_path, expected_registrations, driver)
                                    for driver in self._get_drivers(replica_clusters))
        cached_registrations = all(self._cached_registrations_are(expected_registrations=expected_registrations, driver=driver)
                                   for driver in self._get_drivers())
        return replica_registrations and cached_registrations

    def form_queue_name(self, queue, cluster='', root='//tmp'):
        queue_obj = f"{root}/{queue}-{cluster}"
        return self.form_path(queue_obj, cluster)

    def form_path(self, object, cluster=''):
        if len(cluster) > 0:
            return f'{cluster}:{object}'
        return object
    # The tests below are parametrized with a function that creates a registration table.
    # It returns a dict with the resulting configuration options:
    #     local_replica_path: path to local registration table on clusters where it exists
    #     replica_clusters: set of clusters with a local replica of the registration table
    #     state_write_path: rich path for registration manager config
    #     state_read_path: rich path for registration manager config
    #     read_availability_clusters: set of clusters required to be up for reads to be available
    #     write_availability_clusters: set of clusters required to be up for writes to be available

    @authors("achulkov2", "nadya73")
    @pytest.mark.parametrize("create_registration_table", [
        TestQueueConsumerApiBase._create_simple_registration_table,
        TestQueueConsumerApiBase._create_replicated_registration_table,
        TestQueueConsumerApiBase._create_chaos_registration_table,
    ])
    @pytest.mark.timeout(150)
    def test_api_and_permissions(self, create_registration_table):
        config = create_registration_table(self)
        self._apply_registration_manager_config_patch_all(config)

        local_replica_path = config["local_replica_path"]
        replica_clusters = config["replica_clusters"]
        clusters = self.get_cluster_names()
        consumer_cluster = "primary"

        attrs = {"dynamic": True, "schema": [{"name": "a", "type": "string"}]}
        consumer_ref_1 = self.form_path("//tmp/c1", consumer_cluster)
        create("table", "//tmp/c1", attributes=attrs)
        # Multi-consumer supported in 26+ versions.
        if self.ARTIFACT_COMPONENTS.get("25_4", None) or self.ARTIFACT_COMPONENTS.get("25_3", None):
            consumer_ref_2 = GenericObjectPath("//tmp/c2", consumer_cluster)
            create("table", consumer_ref_2.get_path(), attributes=attrs)
        else:
            consumer_ref_2 = GenericObjectPath("//tmp/c2", consumer_cluster, queue_consumer_name="name_0")
            create("table", consumer_ref_2.get_path(), attributes={"dynamic": True, "schema": init_queue_agent_state.MULTI_CONSUMER_OBJECT_TABLE_SCHEMA})

        for cluster in clusters:
            create("table", self.form_queue_name("q", cluster), attributes=attrs, driver=get_driver(cluster=cluster))

        set("//tmp/c1/@inherit_acl", False)
        set("//tmp/c2/@inherit_acl", False)
        for cluster in clusters:
            queue_name = self.form_queue_name("q", cluster)
            set(f"{queue_name}/@inherit_acl", False, driver=get_driver(cluster=cluster))

        for cluster in clusters:
            create_user("egor", driver=get_driver(cluster=cluster))
            create_user("bulat", driver=get_driver(cluster=cluster))
            create_user("yura", driver=get_driver(cluster=cluster))

        # Nobody is allowed to register consumers yet.
        for consumer, user in zip((consumer_ref_1, consumer_ref_2), ("egor", "bulat", "yura")):
            for cluster in clusters:
                with raises_yt_error(code=yt_error_codes.AuthorizationErrorCode):
                    register_queue_consumer(self.form_queue_name("q", cluster), consumer,
                                            vital=False, authenticated_user=user, driver=get_driver(cluster=cluster))
        for cluster in clusters:
            queue = self.form_queue_name("q", cluster)
            set(f"{queue}/@acl/end", {"action": "allow", "permissions": ["register_queue_consumer"], "vital": True,
                                      "subjects": ["egor"]}, driver=get_driver(cluster=cluster))
            assert check_permission("egor", "register_queue_consumer", queue, vital=True, driver=get_driver(cluster=cluster))["action"] == "allow"

            set(f"{queue}/@acl/end", {"action": "allow", "permissions": ["register_queue_consumer"], "vital": True,
                                      "subjects": ["bulat"]}, driver=get_driver(cluster=cluster))
            assert check_permission("bulat", "register_queue_consumer", queue, vital=True, driver=get_driver(cluster=cluster))["action"] == "allow"

            set(f"{queue}/@acl/end", {"action": "allow", "permissions": ["register_queue_consumer"], "vital": False,
                                      "subjects": ["yura"]}, driver=get_driver(cluster=cluster))
            assert check_permission("yura", "register_queue_consumer", queue, vital=False, driver=get_driver(cluster=cluster))["action"] == "allow"
            assert check_permission("yura", "register_queue_consumer", queue, vital=True, driver=get_driver(cluster=cluster))["action"] == "deny"

        # Yura is not allowed to register vital consumers.
        for cluster in clusters:
            with raises_yt_error(code=yt_error_codes.AuthorizationErrorCode):
                register_queue_consumer(self.form_queue_name("q", cluster), consumer_ref_2,
                                        vital=True, authenticated_user="yura", driver=get_driver(cluster=cluster))

        registrations = builtins.set()
        for cluster in clusters:
            queue_name = f"//tmp/q-{cluster}"
            register_queue_consumer(self.form_queue_name("q", cluster), consumer_ref_1,
                                    vital=True, authenticated_user="bulat", driver=get_driver(cluster=consumer_cluster))
            register_queue_consumer(self.form_queue_name("q", cluster), consumer_ref_2,
                                    vital=False, authenticated_user="yura", driver=get_driver(cluster=consumer_cluster))
            registrations.add((cluster, queue_name, "primary", "//tmp/c1", True))
            registrations.add((cluster, queue_name, "primary", consumer_ref_2.get_path(), False, None, consumer_ref_2.get_queue_consumer_name()))
        wait(lambda: self._registrations_are(local_replica_path, replica_clusters, registrations))

        # Remove permissions on either the queue or the consumer are needed.
        for cluster in clusters:
            with raises_yt_error(code=yt_error_codes.AuthorizationErrorCode):
                unregister_queue_consumer(self.form_queue_name("q", cluster), consumer_ref_1,
                                          authenticated_user="bulat", driver=get_driver(cluster=cluster))

        set("//tmp/c1/@acl/end", {"action": "allow", "permissions": ["remove"], "subjects": ["bulat"]})
        # Bulat can unregister his own consumer.
        for cluster in clusters:
            queue_name = f"//tmp/q-{cluster}"
            unregister_queue_consumer(self.form_queue_name("q", cluster), consumer_ref_1,
                                      authenticated_user="bulat", driver=get_driver(cluster=consumer_cluster))
            registrations.remove((cluster, queue_name, "primary", "//tmp/c1", True))
        wait(lambda: self._registrations_are(local_replica_path, replica_clusters, registrations))

        # Bulat cannot unregister Yura's consumer.
        for cluster in clusters:
            with raises_yt_error(code=yt_error_codes.AuthorizationErrorCode):
                unregister_queue_consumer(self.form_queue_name("q", cluster), consumer_ref_2,
                                          authenticated_user="bulat", driver=get_driver(cluster=cluster))

        # Remove permissions on either the queue or the consumer are needed.
        for cluster in clusters:
            with raises_yt_error(code=yt_error_codes.AuthorizationErrorCode):
                unregister_queue_consumer(self.form_queue_name("q", cluster), consumer_ref_2,
                                          authenticated_user="egor", driver=get_driver(cluster=cluster))

        for cluster in clusters:
            set(f"{self.form_queue_name('q', cluster)}/@acl/end", {"action": "allow", "permissions": ["remove"], "subjects": ["egor"]}, driver=get_driver(cluster=cluster))

        # Now Egor can unregister any consumer to his queue.
        for cluster in clusters:
            unregister_queue_consumer(self.form_queue_name("q", cluster), consumer_ref_2,
                                      authenticated_user="egor", driver=get_driver(cluster=consumer_cluster))
        wait(lambda: self._registrations_are(local_replica_path, replica_clusters, builtins.set()))

        # Users can register and unregister queue consumer from any cluster.
        queue_cluster = clusters[1]
        registrations = builtins.set()
        for cluster in clusters:
            queue_name = f"//tmp/q-{queue_cluster}"
            register_queue_consumer(self.form_queue_name("q", queue_cluster), consumer_ref_1,
                                    vital=True, authenticated_user="bulat", driver=get_driver(cluster=cluster))
            register_queue_consumer(self.form_queue_name("q", queue_cluster), consumer_ref_2,
                                    vital=False, authenticated_user="egor", driver=get_driver(cluster=cluster))
            wait(lambda: self._registrations_are(local_replica_path, replica_clusters, {
                (queue_cluster, queue_name, consumer_cluster, "//tmp/c1", True),
                (queue_cluster, queue_name, consumer_cluster, consumer_ref_2.get_path(), False, None, consumer_ref_2.get_queue_consumer_name())
            }))
            unregister_queue_consumer(self.form_queue_name("q", queue_cluster), consumer_ref_1,
                                      authenticated_user="bulat", driver=get_driver(cluster=cluster))
            unregister_queue_consumer(self.form_queue_name("q", queue_cluster), consumer_ref_2,
                                      authenticated_user="egor", driver=get_driver(cluster=cluster))
            wait(lambda: self._registrations_are(local_replica_path, replica_clusters, builtins.set()))

        for cluster in clusters:
            register_queue_consumer(self.form_queue_name('q', cluster), consumer_ref_2, vital=True, driver=get_driver(cluster=consumer_cluster))
            remove(self.form_queue_name('q', cluster), driver=get_driver(cluster=cluster))
        # Bulat can unregister any consumer to a deleted queue.
        # No neat solution here, we cannot check permissions on deleted objects :(
        for cluster in clusters:
            self._insistent_call(lambda: unregister_queue_consumer(self.form_queue_name('q', cluster), consumer_ref_2,
                                                                   authenticated_user="bulat", driver=get_driver(cluster=consumer_cluster)))
        wait(lambda: self._registrations_are(local_replica_path, replica_clusters, builtins.set()))

    @authors("achulkov2", "nadya73")
    @pytest.mark.parametrize("create_registration_table", [
        TestQueueConsumerApiBase._create_simple_registration_table,
    ])
    def test_list_registrations(self, create_registration_table):
        config = create_registration_table(self)
        self._apply_registration_manager_config_patch_all(config)

        attrs = {"dynamic": True, "schema": [{"name": "a", "type": "string"}]}
        create("table", "//tmp/q1", attributes=attrs)
        create("table", "//tmp/q2", attributes=attrs)
        create("table", "//tmp/c1", attributes=attrs)
        create("table", "//tmp/c2", attributes=attrs)

        register_queue_consumer("//tmp/q1", "//tmp/c1", vital=True)
        register_queue_consumer("//tmp/q1", "//tmp/c2", vital=False)
        register_queue_consumer("//tmp/q2", "//tmp/c1", vital=True, partitions=[1, 5, 4, 3])

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(queue_path="//tmp/q1", consumer_path="//tmp/c1"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(queue_path="//tmp/q1"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
                ("primary", "//tmp/q1", "primary", "//tmp/c2", False),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(consumer_path="//tmp/c1"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
                ("primary", "//tmp/q2", "primary", "//tmp/c1", True, (1, 5, 4, 3)),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(consumer_path="primary://tmp/c2"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c2", False),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            self._list_all_registrations(),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
                ("primary", "//tmp/q1", "primary", "//tmp/c2", False),
                ("primary", "//tmp/q2", "primary", "//tmp/c1", True, (1, 5, 4, 3)),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(queue_path="remote_0://tmp/q1"),
            []
        ))

        # tests for paths with attributes
        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(queue_path="<append=true>//tmp/q1[#10:#100]", consumer_path="<append=true>//tmp/c1[#20:#200]"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(queue_path="<append=true>//tmp/q1[#10:#100]"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
                ("primary", "//tmp/q1", "primary", "//tmp/c2", False),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(consumer_path="<append=true>//tmp/c1[#20:#200]"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
                ("primary", "//tmp/q2", "primary", "//tmp/c1", True, (1, 5, 4, 3)),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(consumer_path="<append=true>primary://tmp/c2[#20:#200]"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c2", False),
            ]
        ))

        unregister_queue_consumer("//tmp/q1", "//tmp/c1")
        unregister_queue_consumer("//tmp/q1", "//tmp/c2")
        unregister_queue_consumer("//tmp/q2", "//tmp/c1")

        wait(lambda: self.listed_registrations_are_equal(self._list_all_registrations(), []))

    @authors("cherepashka", "nadya73")
    @pytest.mark.parametrize("create_registration_table", [
        TestQueueConsumerApiBase._create_simple_registration_table,
    ])
    @pytest.mark.skip(reason="Flaky queue consumer registration test (YT-30629)")
    def test_list_registrations_for_symlinks(self, create_registration_table):
        config = create_registration_table(self)
        self._apply_registration_manager_config_patch_all(config)

        attrs = {"dynamic": True, "schema": [{"name": "a", "type": "string"}]}
        create("table", "//tmp/q1", attributes=attrs)
        create("table", "//tmp/q2", attributes=attrs)
        create("table", "//tmp/c1", attributes=attrs)
        create("table", "//tmp/c2", attributes=attrs)

        link("//tmp/q1", "//tmp/q1-link")
        link("//tmp/q2", "//tmp/q2-link")
        link("//tmp/c1", "//tmp/c1-link")
        link("//tmp/c2", "//tmp/c2-link")

        register_queue_consumer("//tmp/q1-link", "//tmp/c1-link", vital=True)
        register_queue_consumer("//tmp/q1-link", "//tmp/c2-link", vital=False)
        register_queue_consumer("//tmp/q2-link", "//tmp/c1-link", vital=True, partitions=[1, 5, 4, 3])

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(queue_path="//tmp/q1-link", consumer_path="//tmp/c1-link"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(queue_path="//tmp/q1-link"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
                ("primary", "//tmp/q1", "primary", "//tmp/c2", False),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(consumer_path="//tmp/c1-link"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
                ("primary", "//tmp/q2", "primary", "//tmp/c1", True, (1, 5, 4, 3)),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(consumer_path="primary://tmp/c2-link"),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c2", False),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            self._list_all_registrations(),
            [
                ("primary", "//tmp/q1", "primary", "//tmp/c1", True),
                ("primary", "//tmp/q1", "primary", "//tmp/c2", False),
                ("primary", "//tmp/q2", "primary", "//tmp/c1", True, (1, 5, 4, 3)),
            ]
        ))

        wait(lambda: self.listed_registrations_are_equal(
            list_queue_consumer_registrations(queue_path="remote_0://tmp/q1-link"),
            []
        ))

        unregister_queue_consumer("//tmp/q1-link", "//tmp/c1-link")
        unregister_queue_consumer("//tmp/q1-link", "//tmp/c2-link")
        unregister_queue_consumer("//tmp/q2-link", "//tmp/c1-link")

        wait(lambda: self.listed_registrations_are_equal(self._list_all_registrations(), []))

    def _restart_service(self, service):
        for env in [self.Env] + self.remote_envs:
            with Restarter(env, service):
                pass

    @staticmethod
    def _insistent_call(functor):
        def do():
            try:
                functor()
                return True
            except YtError as err:
                print_debug("Call failed", err)
                return False

        wait(do)

    @authors("achulkov2", "nadya73")
    @pytest.mark.parametrize("create_registration_table", [
        TestQueueConsumerApiBase._create_simple_registration_table,
        TestQueueConsumerApiBase._create_replicated_registration_table,
        TestQueueConsumerApiBase._create_chaos_registration_table,
    ])
    def test_write_availability(self, create_registration_table):
        config = create_registration_table(self)
        self._apply_registration_manager_config_patch_all(config)

        local_replica_path = config["local_replica_path"]
        replica_clusters = config["replica_clusters"]

        attrs = {"dynamic": True, "schema": [{"name": "a", "type": "string"}]}

        clusters = builtins.set(self.get_cluster_names())

        table_paths = {cluster: {} for cluster in clusters}

        for write_cluster in clusters:
            for dead_cluster in clusters:
                driver = get_driver(cluster=write_cluster)
                queue_path = f"//tmp/q_{write_cluster}_{dead_cluster}"
                consumer_path = f"//tmp/c_{write_cluster}_{dead_cluster}"
                create("table", queue_path, attributes=attrs, driver=driver)
                create("table", consumer_path, attributes=attrs, driver=driver)
                table_paths[write_cluster][dead_cluster] = queue_path, consumer_path

        expected_registrations = builtins.set()

        for cluster in clusters - config["write_availability_clusters"]:
            with self.CellsDisabled(clusters=[cluster], tablet_bundles=["default"]):
                print_debug(f"Disabled cells on {cluster}")

                for write_cluster in clusters:
                    queue_path, consumer_path = table_paths[write_cluster][cluster]
                    self._insistent_call(lambda: register_queue_consumer(
                        queue_path, consumer_path, vital=True, driver=get_driver(cluster=write_cluster)))
                    expected_registrations.add((write_cluster, queue_path, write_cluster, consumer_path, True))

                wait(lambda: self._registrations_are(local_replica_path,
                                                     replica_clusters - {cluster},
                                                     expected_registrations),
                     ignore_exceptions=True)

    @authors("achulkov2", "nadya73")
    @pytest.mark.parametrize("create_registration_table", [
        TestQueueConsumerApiBase._create_simple_registration_table,
        TestQueueConsumerApiBase._create_replicated_registration_table,
        TestQueueConsumerApiBase._create_chaos_registration_table,
    ])
    def test_read_availability(self, create_registration_table):
        config = create_registration_table(self)
        self._apply_registration_manager_config_patch_all(config)

        local_replica_path = config["local_replica_path"]
        replica_clusters = config["replica_clusters"]

        # Currently, register_queue_consumer must be called via the queue's cluster.
        queue_cluster = "primary"
        consumer_cluster = self.get_cluster_names()[1]

        attrs = {"dynamic": True, "schema": [{"name": "a", "type": "string"}]}
        create("table", "//tmp/q", attributes=attrs, driver=get_driver(cluster=queue_cluster))
        create("table", "//tmp/c", attributes=attrs, driver=get_driver(cluster=consumer_cluster))

        # Retry on errors caused by replicated table tracker switches that might be in progress
        with retry_yt_error(codes=[yt_error_codes.SyncReplicaNotInSync]):
            register_queue_consumer(f"{queue_cluster}://tmp/q", f"{consumer_cluster}://tmp/c", vital=True,
                                    driver=get_driver(cluster=queue_cluster))

        wait(lambda: self._registrations_are(local_replica_path, replica_clusters, {
            (queue_cluster, "//tmp/q", consumer_cluster, "//tmp/c", True),
        }))

        for cluster in builtins.set(self.get_cluster_names()) - config["read_availability_clusters"]:
            with self.CellsDisabled(clusters=[cluster], tablet_bundles=["default"]):
                print_debug(f"Disabled cells on {cluster}")

                # This will clear caches.
                self._restart_service(RPC_PROXIES_SERVICE)

                wait(lambda: self._registrations_are(local_replica_path, replica_clusters - {cluster}, {
                    (queue_cluster, "//tmp/q", consumer_cluster, "//tmp/c", True),
                }), ignore_exceptions=True)

    @authors("cherepashka", "nadya73")
    @pytest.mark.parametrize("create_registration_table", [
        TestQueueConsumerApiBase._create_simple_registration_table,
    ])
    def test_symlink_registrations(self, create_registration_table):
        config = create_registration_table(self)
        self._apply_registration_manager_config_patch_all(config)

        local_replica_path = config["local_replica_path"]
        replica_clusters = config["replica_clusters"]

        cell_id = self._sync_create_chaos_bundle_and_cell(name="cb")
        set("//sys/chaos_cell_bundles/cb/@metadata_cell_id", cell_id)

        create("table", "//tmp/q", attributes={"dynamic": True, "schema": TestDataApiBase.DEFAULT_QUEUE_SCHEMA})
        create("replicated_table", "//tmp/rep_q", attributes={"dynamic": True, "schema": TestDataApiBase.DEFAULT_QUEUE_SCHEMA})
        create("chaos_replicated_table",
               "//tmp/chaos_rep_q",
               attributes={"chaos_cell_bundle": "cb",
                           "schema": TestDataApiBase.DEFAULT_QUEUE_SCHEMA})

        create("table",
               "//tmp/c",
               attributes={"dynamic": True,
                           "schema": init_queue_agent_state.CONSUMER_OBJECT_TABLE_SCHEMA,
                           "treat_as_queue_consumer": True})
        create("replicated_table",
               "//tmp/rep_c",
               attributes={"dynamic": True,
                           "schema": init_queue_agent_state.CONSUMER_OBJECT_TABLE_SCHEMA,
                           "treat_as_queue_consumer": True})
        create("chaos_replicated_table",
               "//tmp/chaos_rep_c",
               attributes={"chaos_cell_bundle": "cb",
                           "schema": init_queue_agent_state.CONSUMER_OBJECT_TABLE_SCHEMA,
                           "treat_as_queue_consumer": True})

        for (queue, consumer) in (("//tmp/q", "//tmp/c"), ("//tmp/rep_q", "//tmp/rep_c"), ("//tmp/chaos_rep_q", "//tmp/chaos_rep_c")):
            link(queue, f"{queue}-link")
            register_queue_consumer(f"{queue}-link", consumer, vital=True)
            wait(lambda: self._registrations_are(local_replica_path, replica_clusters, {
                ("primary", queue, "primary", consumer, True),
            }))
            unregister_queue_consumer(f"{queue}-link", consumer)
            wait(lambda: self._registrations_are(local_replica_path, replica_clusters, builtins.set()))

            link(consumer, f"{consumer}-link")
            register_queue_consumer(queue, f"{consumer}-link", vital=True)
            wait(lambda: self._registrations_are(local_replica_path, replica_clusters, {
                ("primary", queue, "primary", consumer, True),
            }))
            unregister_queue_consumer(queue, f"{consumer}-link")
            wait(lambda: self._registrations_are(local_replica_path, replica_clusters, builtins.set()))

            register_queue_consumer(f"{queue}-link", f"{consumer}-link", vital=True)
            wait(lambda: self._registrations_are(local_replica_path, replica_clusters, {
                ("primary", queue, "primary", consumer, True),
            }))
            unregister_queue_consumer(f"{queue}-link", f"{consumer}-link")
            wait(lambda: self._registrations_are(local_replica_path, replica_clusters, builtins.set()))

            remove(f"{queue}-link")
            remove(f"{consumer}-link")

    @authors("nadya02")
    @pytest.mark.parametrize("create_registration_table", [
        TestQueueConsumerApiBase._create_simple_registration_table,
    ])
    def test_normalize_cluster(self, create_registration_table):
        config = create_registration_table(self)
        self._apply_registration_manager_config_patch_all(config)

        attrs = {"dynamic": True, "schema": [{"name": "a", "type": "string"}]}
        create("table", "//tmp/q1", attributes=attrs)
        create("table", "//tmp/c1", attributes=attrs)

        register_queue_consumer("<cluster=cluster.yt.yandex.net>//tmp/q1",  "<cluster=cluster.yt.yandex.net>//tmp/c1", vital=True)

        wait(lambda: self.listed_registrations_are_equal(
            self._list_all_registrations(),
            [
                ("cluster", "//tmp/q1", "cluster", "//tmp/c1", True),
            ]
        ))

    @authors("cherepashka", "nadya73")
    @pytest.mark.parametrize("create_registration_table", [
        TestQueueConsumerApiBase._create_simple_registration_table,
    ])
    def test_multicluster_symlink_registrations(self, create_registration_table):
        config = create_registration_table(self)
        self._apply_registration_manager_config_patch_all(config)

        local_replica_path = config["local_replica_path"]
        replica_clusters = config["replica_clusters"]

        _, queue_cluster, consumer_cluster = self.get_cluster_names()

        create("table",
               f"{queue_cluster}://tmp/q",
               attributes={"dynamic": True, "schema": [{"name": "a", "type": "string"}]},
               driver=get_driver(cluster=queue_cluster))
        create("table",
               f"{consumer_cluster}://tmp/c",
               attributes={"dynamic": True,
                           "schema": init_queue_agent_state.CONSUMER_OBJECT_TABLE_SCHEMA,
                           "treat_as_queue_consumer": True},
               driver=get_driver(cluster=consumer_cluster))

        link(f"{queue_cluster}://tmp/q", f"{queue_cluster}://tmp/q-link", driver=get_driver(cluster=queue_cluster))
        link(f"{consumer_cluster}://tmp/c", f"{consumer_cluster}://tmp/c-link", driver=get_driver(cluster=consumer_cluster))

        register_queue_consumer(f"{queue_cluster}://tmp/q-link", f"{consumer_cluster}://tmp/c-link", vital=True)
        wait(lambda: self._registrations_are(local_replica_path, replica_clusters, {
            (queue_cluster, "//tmp/q", consumer_cluster, "//tmp/c", True),
        }))
        unregister_queue_consumer(f"{queue_cluster}://tmp/q-link", f"{consumer_cluster}://tmp/c-link")
        wait(lambda: self._registrations_are(local_replica_path, replica_clusters, builtins.set()))

    @authors("apachee")
    def test_list_all_registrations_disabled(self):
        with raises_yt_error("Listing all registrations is disabled by current cluster configuration"):
            list_queue_consumer_registrations()

    @authors("apachee")
    def test_lookup_batcher_enabled(self):
        impl = self._get_registration_manager_applied_implementation()
        if impl == "legacy":
            pytest.skip()

        for cluster in self.get_cluster_names():
            driver = get_driver(cluster=cluster)
            proxies = ls("//sys/rpc_proxies", driver=driver)
            assert len(proxies) > 0
            for proxy in proxies:
                for cache_kind in ["registration_lookup", "list_registrations", "replica_mapping_lookup"]:
                    lookup_request_batcher_enabled = get(
                        f"//sys/rpc_proxies/{proxy}/orchid/cluster_connection/queue_consumer_registration_manager/cache/{cache_kind}/lookup_request_batcher/enabled",
                        driver=driver
                    )
                    assert lookup_request_batcher_enabled


class TestCustomRegistrationManagerConfig(TestQueueConsumerApiBase, TestQueueAgentBase):
    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True

    def setup_method(self, method):
        super().setup_method(method)

        self._create_cells()

        self._APPLIED_QUEUE_CONSUMER_REGISTRATION_MANAGER_CONFIG = {}

        registration_manager_config = self._get_registration_manager_config()
        self._apply_registration_manager_config_patch_all(registration_manager_config)
        self._check_registration_manager_implementation(self._get_registration_manager_applied_implementation())

    @authors("apachee")
    def test_cache_delta_configuration_yt_27720(self):
        self._apply_registration_manager_config_patch_all({
            "cache": {
                "delta": {
                    "registration_lookup": {
                        "refresh_time": 314,
                    },
                },
            },
        })

        queue_path = self.create_queue_path()
        consumer_path = self.create_consumer_path()
        self._create_queue(queue_path)
        self._create_consumer(consumer_path)
        register_queue_consumer(queue_path, consumer_path, vital=True)

        # Check registration_lookup and list_registrations caches.

        assert len(list_queue_consumer_registrations(queue_path=queue_path)) == 1
        assert len(list_queue_consumer_registrations(consumer_path=consumer_path)) == 1

        assert len(pull_consumer(consumer_path, queue_path, offset=0, partition_index=0)) == 0


class TestRegistrationManagerSuccessfulLookupsRequired(TestQueueConsumerApiBase, TestQueueAgentBase):
    NUM_REMOTE_CLUSTERS = 2

    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True

    ENABLE_MULTIDAEMON = True

    @staticmethod
    def _registration_visible(consumer_path, queue_path):
        try:
            pull_consumer(consumer_path, queue_path, offset=0, partition_index=0)
            return True
        except YtError as error:
            print_debug(f"Registration {consumer_path} -> {queue_path} is not visible: {error}")
            return False

    @staticmethod
    def _listed_registration_queues(consumer_path):
        return {str(registration["queue_path"])
                for registration in list_queue_consumer_registrations(consumer_path=consumer_path)}

    def _setup_registration_table(self, replica_clusters, async_cluster, successful_lookups_required):
        config = self._create_replicated_registration_table_with_replicas(replica_clusters, async_cluster)
        config["cache"] = {
            "cache_kind_to_successful_lookups_required": {
                "registration_lookup": successful_lookups_required,
                "list_registrations": successful_lookups_required,
            },
        }
        self._apply_registration_manager_config_patch_all(config)
        return config

    def _register_new_consumer(self, consumer, ctx):
        queue = self.create_queue_path(ctx)
        self._create_queue(queue)
        insert_rows(queue, [{"data": ctx}])
        register_queue_consumer(queue, consumer, vital=True)
        return queue

    @authors("apachee")
    @pytest.mark.parametrize("break_method", ["freeze", "unmount"])
    def test_successful_lookups_required(self, break_method):
        broken_cluster = "remote_1"
        broken_driver = get_driver(cluster=broken_cluster)

        config = self._setup_registration_table(
            replica_clusters=["primary", "remote_0", broken_cluster],
            async_cluster=broken_cluster,
            successful_lookups_required=2)
        replica_path = config["local_replica_path"]

        consumer = self.create_consumer_path()
        self._create_consumer(consumer)

        old_queue = self._register_new_consumer(consumer, "old")
        wait(lambda: self._registration_visible(consumer, old_queue))

        if break_method == "freeze":
            sync_freeze_table(replica_path, driver=broken_driver)
        else:
            sync_unmount_table(replica_path, driver=broken_driver)

        assert self._registration_visible(consumer, old_queue)

        new_queue = self._register_new_consumer(consumer, "new")
        wait(lambda: self._registration_visible(consumer, new_queue))
        assert self._registration_visible(consumer, old_queue)

        if break_method == "unmount":
            wait(lambda: self._listed_registration_queues(consumer) == {old_queue, new_queue})

    @authors("apachee")
    def test_successful_lookups_required_custom_value(self):
        broken_clusters = ["remote_0", "remote_1"]
        broken_drivers = [get_driver(cluster=cluster) for cluster in broken_clusters]

        config = self._setup_registration_table(
            replica_clusters=["primary"] + broken_clusters,
            async_cluster=broken_clusters,
            successful_lookups_required=1)
        replica_path = config["local_replica_path"]

        consumer = self.create_consumer_path()
        self._create_consumer(consumer)

        old_queue = self._register_new_consumer(consumer, "old")
        wait(lambda: self._registration_visible(consumer, old_queue))

        for broken_driver in broken_drivers:
            sync_unmount_table(replica_path, driver=broken_driver)

        assert self._registration_visible(consumer, old_queue)

        new_queue = self._register_new_consumer(consumer, "new")
        wait(lambda: self._registration_visible(consumer, new_queue))
        assert self._registration_visible(consumer, old_queue)

        wait(lambda: self._listed_registration_queues(consumer) == {old_queue, new_queue})

    @authors("apachee")
    def test_successful_lookups_required_best_effort(self):
        broken_clusters = ["remote_0", "remote_1"]
        broken_drivers = [get_driver(cluster=cluster) for cluster in broken_clusters]

        config = self._setup_registration_table(
            replica_clusters=["primary"] + broken_clusters,
            async_cluster=broken_clusters,
            successful_lookups_required=None)
        replica_path = config["local_replica_path"]

        consumer = self.create_consumer_path()
        self._create_consumer(consumer)

        old_queue = self._register_new_consumer(consumer, "old")
        wait(lambda: self._registration_visible(consumer, old_queue))

        for broken_driver in broken_drivers:
            sync_unmount_table(replica_path, driver=broken_driver)

        assert self._registration_visible(consumer, old_queue)

        new_queue = self._register_new_consumer(consumer, "new")
        wait(lambda: self._registration_visible(consumer, new_queue))
        assert self._registration_visible(consumer, old_queue)

        wait(lambda: self._listed_registration_queues(consumer) == {old_queue, new_queue})


class TestDataApiBase(TestQueueConsumerApiBase, TestQueueAgentBase):
    DO_PREPARE_TABLES_ON_SETUP = False

    def setup_method(self, method):
        super(TestDataApiBase, self).setup_method(method)

        cell_id = self._sync_create_chaos_bundle_and_cell()
        set("//sys/chaos_cell_bundles/c/@metadata_cell_id", cell_id)

        self._prepare_tables()

    # No tear down, since //tmp is cleared automatically.

    DEFAULT_QUEUE_SCHEMA = [
        {"name": "$timestamp", "type": "uint64"},
        {"name": "$cumulative_data_weight", "type": "int64"},
        {"name": "data", "type": "string"},
    ]

    def _create_tablet_cells(self):
        for driver in self._get_drivers():
            sync_create_cells(1, driver=driver)

    def _create_user(self, username):
        for driver in self._get_drivers():
            create_user(username, driver=driver)

    @staticmethod
    def _create_queue(path, schema=None, mount=True, **kwargs):
        attributes = {
            "dynamic": True,
            "schema": schema if schema is not None else TestDataApiBase.DEFAULT_QUEUE_SCHEMA,
        }
        attributes.update(kwargs)
        create("table", path, attributes=attributes)
        if mount:
            sync_mount_table(path)

    @staticmethod
    def _create_consumer(path, mount=True, without_meta=False, driver=None, **kwargs):
        TestQueueAgentBase._create_consumer(path, mount, without_meta, driver, **kwargs)

    @staticmethod
    def _create_symlink_queue(path, **kwargs):
        TestDataApiBase._create_queue(f"{path}-original", **kwargs)
        link(f"{path}-original", path)

    @staticmethod
    def _create_symlink_consumer(path, without_meta=False):
        path_original = f"{path}-original"
        TestDataApiBase._create_consumer(path_original, without_meta=without_meta)
        link(path_original, path)

    @staticmethod
    def _create_replicated_table(path, schema, replica_modes, **kwargs):
        replicated_table_path = f"{path}_replicated_table"
        replicas = [
            {
                "cluster_name": "remote_0",
                "replica_path": f"{path}_replica_{i}",
                "mode": replica_modes[i],
                "enabled": True
            } for i in range(len(replica_modes))
        ]
        replica_ids = TestDataApiBase._create_replicated_table_base(replicated_table_path, replicas, schema, **kwargs)

        return replicated_table_path, replicas, replica_ids

    def _create_chaos_replicated_table(self, path, schema, replica_modes, disabled_replicas=None, **kwargs):
        replicated_table_path = f"{path}_chaos_replicated_table"
        disabled_replicas = disabled_replicas or {}
        replicas = [
            {
                "cluster_name": "remote_0",
                "replica_path": f"{path}_chaos_queue_content_type_replica_{i}",
                "mode": replica_modes[i],
                "enabled": i not in disabled_replicas,
                "content_type": "queue",
            } for i in range(len(replica_modes))
        ] + ([
            {
                "cluster_name": "remote_0",
                "replica_path": f"{path}_chaos_data_content_type_replica_{i}",
                "mode": replica_modes[i],
                "enabled": True,
                "content_type": "data",
            } for i in range(len(replica_modes))
        ] if not self._is_ordered_schema(schema) else [])

        replica_ids, _ = self._create_chaos_replicated_table_base(replicated_table_path, replicas, schema, **kwargs)
        return replicated_table_path, replicas, replica_ids

    @staticmethod
    def _create_replicated_queue(path, replica_modes, **kwargs):
        return TestDataApiBase._create_replicated_table(path, TestDataApiBase.DEFAULT_QUEUE_SCHEMA, replica_modes, **kwargs)

    @staticmethod
    def _create_replicated_consumer(path, replica_modes, **kwargs):
        return TestDataApiBase._create_replicated_table(
            path, init_queue_agent_state.CONSUMER_OBJECT_TABLE_SCHEMA, replica_modes,
            replicated_table_attributes_patch={"treat_as_queue_consumer": True}, **kwargs)

    def _create_chaos_replicated_queue(self, path, replica_modes, **kwargs):
        return self._create_chaos_replicated_table(path, TestDataApiBase.DEFAULT_QUEUE_SCHEMA, replica_modes, **kwargs)

    def _create_chaos_replicated_consumer(self, path, replica_modes, **kwargs):
        return self._create_chaos_replicated_table(
            path, init_queue_agent_state.CONSUMER_OBJECT_TABLE_SCHEMA, replica_modes, replicated_table_attributes={"treat_as_queue_consumer": True}, **kwargs)

    @staticmethod
    def _assert_rows_contain(actual_rows, expected_rows):
        assert len(actual_rows) == len(expected_rows)

        for actual_row, expected_row in zip(actual_rows, expected_rows):
            assert update(actual_row, expected_row) == actual_row

    @staticmethod
    def _wait_assert_rows_contain(callback, expected_rows, ignore_exceptions=True):
        def check():
            return len(callback()) == len(expected_rows)

        wait(check, ignore_exceptions=ignore_exceptions)

        actual_rows = callback()

        TestDataApiBase._assert_rows_contain(actual_rows, expected_rows)


class TestDataApiSingleCluster(TestDataApiBase):
    NUM_TEST_PARTITIONS = 2

    DELTA_QUEUE_AGENT_DYNAMIC_CONFIG = {
        "cypress_synchronizer": {
            "policy": "watching",
            "write_replicated_table_mapping": True,
        },
        "queue_agent": {
            "handle_replicated_objects": True,
        }
    }

    ENABLE_MULTIDAEMON = True

    def setup_method(self, method):
        super(TestDataApiSingleCluster, self).setup_method(method)

        config = self._create_simple_registration_table()
        self._apply_registration_manager_config_patch_all(config)

    @authors("achulkov2", "nadya73")
    @pytest.mark.parametrize("create_queue", [
        TestDataApiBase._create_queue,
        TestDataApiBase._create_symlink_queue,
    ])
    def test_pull_queue(self, create_queue):
        # NB: Disable auto-flush so both rows stay in one store; a single pull reads only one store.
        create_queue("//tmp/q", dynamic_store_auto_flush_period=YsonEntity())

        insert_rows("//tmp/q", [{"data": "foo"}])
        insert_rows("//tmp/q", [{"data": "bar"}])

        self._assert_rows_contain(pull_queue("//tmp/q", offset=1, partition_index=0), [
            {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
        ])

        self._assert_rows_contain(pull_queue("//tmp/q", offset=0, partition_index=0, max_row_count=1), [
            {"$tablet_index": 0, "$row_index": 0, "data": "foo"},
        ])

        self._assert_rows_contain(pull_queue("//tmp/q", offset=0, partition_index=0), [
            {"$tablet_index": 0, "$row_index": 0, "data": "foo"},
            {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
        ])

        self._assert_rows_contain(pull_queue("//tmp/q", offset=0, partition_index=0, max_data_weight=5), [
            {"$tablet_index": 0, "$row_index": 0, "data": "foo"},
        ])

    @authors("achulkov2", "nadya73")
    @pytest.mark.parametrize("create_consumer", [
        TestDataApiBase._create_consumer,
        TestDataApiBase._create_symlink_consumer,
    ])
    def test_pull_consumer(self, create_consumer):
        # NB: Disable auto-flush so both rows stay in one store; a single pull reads only one store.
        self._create_queue("//tmp/q", dynamic_store_auto_flush_period=YsonEntity())
        create_consumer("//tmp/c")

        insert_rows("//tmp/q", [{"data": "foo"}])
        insert_rows("//tmp/q", [{"data": "bar"}])

        with raises_yt_error(code=yt_error_codes.AuthorizationErrorCode):
            pull_consumer("//tmp/c", "//tmp/q", offset=1, partition_index=0)

        register_queue_consumer("//tmp/q", "//tmp/c", vital=False)

        self._assert_rows_contain(pull_consumer("//tmp/c", "//tmp/q", offset=1, partition_index=0), [
            {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
        ])

        self._assert_rows_contain(pull_consumer("//tmp/c", "//tmp/q", offset=0, partition_index=0, max_row_count=1), [
            {"$tablet_index": 0, "$row_index": 0, "data": "foo"},
        ])

        self._assert_rows_contain(pull_consumer("//tmp/c", "//tmp/q", offset=0, partition_index=0), [
            {"$tablet_index": 0, "$row_index": 0, "data": "foo"},
            {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
        ])

        self._assert_rows_contain(pull_consumer("//tmp/c", "//tmp/q", offset=0, partition_index=0, max_data_weight=5), [
            {"$tablet_index": 0, "$row_index": 0, "data": "foo"},
        ])

        self._assert_rows_contain(pull_consumer("//tmp/c", "//tmp/q", partition_index=0, offset=None), [
            {"$tablet_index": 0, "$row_index": 0, "data": "foo"},
            {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
        ])

        advance_consumer("//tmp/c", "//tmp/q", partition_index=0, old_offset=None, new_offset=1)

        self._assert_rows_contain(pull_consumer("//tmp/c", "//tmp/q", partition_index=0, offset=None), [
            {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
        ])

        with raises_yt_error("Invalid tablet index for table"):
            pull_consumer("//tmp/c", "//tmp/q", partition_index=1, offset=None)

        register_queue_consumer("abc://tmp/q", "//tmp/c", vital=False)
        with raises_yt_error("Queue cluster .* was not found for path .*"):
            pull_consumer("//tmp/c", "abc://tmp/q", partition_index=0, offset=None)

        with raises_yt_error("Queue cluster .* was not found for path .*"):
            pull_consumer("//tmp/c", "abc://tmp/q", partition_index=0, offset=0)

    @authors("achulkov2", "nadya73")
    @pytest.mark.parametrize("create_consumer", [
        TestDataApiBase._create_consumer,
        TestDataApiBase._create_symlink_consumer,
    ])
    @pytest.mark.parametrize("without_meta", [
        False,
        True,
    ])
    def test_advance_consumer(self, create_consumer, without_meta):
        create_consumer("//tmp/c", without_meta=without_meta)

        def select_queue_partition_from_consumer(queue, partition_index=0):
            rows = select_rows(
                f"* from [//tmp/c] where [queue_path] = \"{queue}\" and [partition_index] = {partition_index}")
            assert len(rows) <= 1
            return rows

        def get_offset(queue, partition_index=0):
            rows = select_queue_partition_from_consumer(queue, partition_index)
            if rows:
                return rows[0]["offset"]
            return None

        def get_meta(queue, partition_index=0):
            rows = select_queue_partition_from_consumer(queue, partition_index)
            if rows and len(rows) > 0 and "meta" in rows[0]:
                return rows[0]["meta"]
            return None

        assert get_offset("//tmp/q1") is None

        with raises_yt_error("Error resolving path"):
            advance_consumer("//tmp/c", "//tmp/q1", partition_index=0, old_offset=None, new_offset=3, client_side=False)

        self._create_queue("//tmp/q1")
        self._create_queue("//tmp/q2")
        self._create_queue("//tmp/q3")
        self._create_queue("//tmp/q4")

        insert_rows("//tmp/q1", [{"data": "foo"}] * 6)

        with raises_yt_error("Consumer .* is not registered for queue .*"):
            advance_consumer("//tmp/c", "//tmp/q1", partition_index=0, old_offset=None, new_offset=3, client_side=False)

        register_queue_consumer("//tmp/q1", "//tmp/c", vital=False)
        register_queue_consumer("//tmp/q2", "//tmp/c", vital=False)
        register_queue_consumer("//tmp/q3", "//tmp/c", vital=False)
        register_queue_consumer("//tmp/q4", "//tmp/c", vital=False)

        advance_consumer("//tmp/c", "//tmp/q1", partition_index=0, old_offset=None, new_offset=3, client_side=False)
        assert get_offset("//tmp/q1") == 3

        if without_meta:
            assert get_meta("//tmp/q1") is None
        else:
            meta = get_meta("//tmp/q1")
            # Each row weight is equal to 20.
            assert meta['cumulative_data_weight'] == 60
            assert 'offset_timestamp' in meta

        with raises_yt_error(code=yt_error_codes.ConsumerOffsetConflict):
            advance_consumer("//tmp/c", "//tmp/q1", partition_index=0, old_offset=4, new_offset=5, client_side=False)

        advance_consumer("//tmp/c", "//tmp/q1", partition_index=0, old_offset=3, new_offset=5, client_side=False)
        assert get_offset("//tmp/q1") == 5

        if without_meta:
            assert get_meta("//tmp/q1") is None
        else:
            meta = get_meta("//tmp/q1")
            assert meta['cumulative_data_weight'] == 100
            assert 'offset_timestamp' in meta

        advance_consumer("//tmp/c", "//tmp/q1", partition_index=0, old_offset=None, new_offset=7, client_side=False)
        assert get_offset("//tmp/q1") == 7

        if without_meta:
            assert get_meta("//tmp/q1") is None
        else:
            assert get_meta("//tmp/q1") == YsonEntity()

        # A deleted offset row counts as a missing one.
        row = select_queue_partition_from_consumer("//tmp/q1")[0]
        delete_rows("//tmp/c", [{key: row[key] for key in ("queue_cluster", "queue_path", "partition_index")}])
        assert get_offset("//tmp/q1") is None
        with raises_yt_error(code=yt_error_codes.ConsumerOffsetConflict):
            advance_consumer("//tmp/c", "//tmp/q1", partition_index=0, old_offset=7, new_offset=8, client_side=False)
        advance_consumer("//tmp/c", "//tmp/q1", partition_index=0, old_offset=0, new_offset=7, client_side=False)
        assert get_offset("//tmp/q1") == 7

        advance_consumer("//tmp/c", "//tmp/q2", partition_index=0, old_offset=0, new_offset=42, client_side=False)
        assert get_offset("//tmp/q2") == 42

        tx = start_transaction(type="tablet")
        advance_consumer("//tmp/c", "//tmp/q3", partition_index=0, old_offset=None, new_offset=1543, transaction_id=tx, client_side=False)
        advance_consumer("//tmp/c", "//tmp/q4", partition_index=0, old_offset=None, new_offset=1543, transaction_id=tx, client_side=False)

        assert get_offset("//tmp/q3") is None
        assert get_offset("//tmp/q4") is None

        commit_transaction(tx)
        assert get_offset("//tmp/q3") == 1543
        assert get_offset("//tmp/q4") == 1543

    @authors("pechatnov")
    @pytest.mark.parametrize("use_consumer", [False, True])
    def test_response_size_limit_reached(self, use_consumer):
        self._create_queue("//tmp/q", dynamic_store_auto_flush_period=YsonEntity())
        insert_rows("//tmp/q", [{"data": "foo"}, {"data": "bar"}])

        if use_consumer:
            self._create_consumer("//tmp/c")
            register_queue_consumer("//tmp/q", "//tmp/c", vital=False)

        for offset, limits, expected_data, response_size_limit_reached in [
            (0, {"max_row_count": 1}, ["foo"], True),
            (0, {"max_data_weight": 1}, ["foo"], True),
            (0, {}, ["foo", "bar"], False),
            (2, {}, [], False),
        ]:
            response_parameters = {}
            kwargs = {
                "offset": offset,
                "partition_index": 0,
                "response_parameters": response_parameters,
                **limits,
            }
            if use_consumer:
                rows = pull_consumer("//tmp/c", "//tmp/q", **kwargs)
            else:
                rows = pull_queue("//tmp/q", **kwargs)

            assert [row["data"] for row in rows] == expected_data
            assert response_parameters["start_offset"] == offset
            assert response_parameters["response_size_limit_reached"] == response_size_limit_reached


class TestDataApiMultiCluster(TestDataApiBase):
    NUM_TEST_PARTITIONS = 2

    NUM_REMOTE_CLUSTERS = 2

    DELTA_QUEUE_AGENT_DYNAMIC_CONFIG = {
        "cypress_synchronizer": {
            "policy": "watching",
            # List of clusters for the watching policy.
            "clusters": ["primary", "remote_0"],
            "pass_period": 100,
            "write_replicated_table_mapping": True,
        },
        "queue_agent": {
            "handle_replicated_objects": True,
        }
    }

    ENABLE_MULTIDAEMON = True

    def setup_method(self, method):
        super(TestDataApiMultiCluster, self).setup_method(method)
        self._create_tablet_cells()
        self._create_user("test")

        config = self._create_replicated_registration_table(replicas_mode="sync")
        config["replicated_table_mapping_read_path"] = parse_ypath("<clusters=[primary]>//sys/queue_agents/replicated_table_mapping")
        config["replica_mapping_read_path"] = parse_ypath("<clusters=[primary]>//sys/queue_agents/replica_mapping")
        self._apply_registration_manager_config_patch_all(config)

    def teardown_method(self, method):
        for cluster in self.get_cluster_names():
            driver = get_driver(cluster=cluster)
            set("//sys/tablet_cell_bundles/default/@node_tag_filter", "", driver=driver)

        for cluster in self.get_cluster_names():
            wait(lambda: get("//sys/tablet_cell_bundles/default/@health", driver=driver) == "good")

        super(TestDataApiMultiCluster, self).teardown_method(method)

    @authors("achulkov2", "nadya73")
    def test_pull_replicated_queue(self):
        queue_replicated_table, queue_replicas, queue_replica_ids = self._create_replicated_queue(
            "//tmp/q", replica_modes=["sync", "async", "async"])

        set(f"{queue_replicated_table}/@inherit_acl", False)

        with raises_yt_error(code=yt_error_codes.AuthorizationErrorCode):
            pull_queue(queue_replicated_table, offset=1, partition_index=0, authenticated_user="test")

        insert_rows(queue_replicated_table, [{"data": "foo"}])
        insert_rows(queue_replicated_table, [{"data": "bar"}])

        self._wait_assert_rows_contain(lambda: pull_queue(queue_replicated_table, offset=1, partition_index=0), [
            {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
        ])

    @authors("achulkov2", "nadya73")
    def test_pull_chaos_replicated_queue(self):
        queue_replicated_table, queue_replicas, queue_replica_ids = self._create_chaos_replicated_queue(
            "//tmp/q", replica_modes=["sync", "async", "async"], disabled_replicas={1})

        insert_rows(queue_replicated_table, [{"data": "foo", "$tablet_index": 0}])
        insert_rows(queue_replicated_table, [{"data": "bar", "$tablet_index": 0}])

        # This request should be redirected to a sync replica.
        self._wait_assert_rows_contain(lambda: pull_queue(queue_replicated_table, offset=1, partition_index=0), [
            {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
        ])

        # This replica is async and disabled, so it should not contain any rows.
        self._assert_rows_contain(
            pull_queue(queue_replicas[1]["replica_path"], offset=1, partition_index=0, replica_consistency="none", driver=get_driver(cluster="remote_0")), [])

        # This request should be redirected to a sync replica.
        self._assert_rows_contain(
            pull_queue(queue_replicas[1]["replica_path"], offset=1, partition_index=0, replica_consistency="sync", driver=get_driver(cluster="remote_0")), [
                {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
            ])

    @authors("achulkov2", "nadya73")
    def test_pull_replicated_consumer(self):
        queue_replicated_table, queue_replicas, queue_replica_ids = self._create_replicated_queue(
            "//tmp/q", replica_modes=["sync", "async", "async"])
        consumer_replicated_table, consumer_replicas, consumer_replica_ids = self._create_replicated_consumer(
            "//tmp/c", replica_modes=["sync", "async", "async"])

        set(f"{consumer_replicated_table}/@abc", 123)
        set(f"{queue_replicated_table}/@inherit_acl", False)
        for queue_replica in queue_replicas:
            set(f"{queue_replica['replica_path']}/@inherit_acl", False, driver=get_driver(cluster="remote_0"))

        insert_rows(queue_replicated_table, [{"data": "foo"}])
        insert_rows(queue_replicated_table, [{"data": "bar"}])

        register_queue_consumer(queue_replicated_table, consumer_replicated_table, vital=False)
        # Wait for replicated table mapping to be filled.
        CypressSynchronizerOrchid().wait_fresh_pass()

        # This works, since we perform fallback requests to replicas under root.
        self._wait_assert_rows_contain(
            lambda: pull_consumer(consumer_replicas[0]["replica_path"], f"primary:{queue_replicated_table}", offset=1,
                                  partition_index=0, authenticated_user="test", driver=get_driver(cluster="remote_0")), [
                {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
            ], ignore_exceptions=False)

        # Thus, it is important that we check permissions before performing redirection.
        set(f"{consumer_replicated_table}/@inherit_acl", False)
        with raises_yt_error(code=yt_error_codes.AuthorizationErrorCode):
            pull_consumer(consumer_replicated_table, queue_replicated_table, offset=1, partition_index=0,
                          authenticated_user="test")

    @authors("achulkov2", "nadya73")
    def test_pull_chaos_replicated_consumer(self):
        queue_replicated_table, queue_replicas, queue_replica_ids = self._create_chaos_replicated_queue(
            "//tmp/q", replica_modes=["sync", "async", "async"], disabled_replicas={1})
        consumer_replicated_table, consumer_replicas, consumer_replica_ids = self._create_chaos_replicated_consumer(
            "//tmp/c", replica_modes=["sync", "async", "async"], disabled_replicas={1})

        insert_rows(queue_replicated_table, [{"data": "foo", "$tablet_index": 0}])
        insert_rows(queue_replicated_table, [{"data": "bar", "$tablet_index": 0}])

        register_queue_consumer(queue_replicated_table, consumer_replicated_table, vital=False)

        set(f"{consumer_replicated_table}/@abc", True)
        set(f"{queue_replicated_table}/@abc", True)
        # Wait for replicated table mapping to be filled.
        CypressSynchronizerOrchid().wait_fresh_pass()

        self._wait_assert_rows_contain(
            lambda: pull_consumer(consumer_replicated_table, queue_replicated_table, offset=1, partition_index=0), [
                {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
            ])

        self._wait_assert_rows_contain(
            lambda: pull_consumer(consumer_replicas[0]["replica_path"], queue_replicas[1]["replica_path"], offset=1,
                                  partition_index=0, replica_consistency="none", driver=get_driver(cluster="remote_0")), [])

        self._wait_assert_rows_contain(
            lambda: pull_consumer(consumer_replicas[1]["replica_path"], queue_replicas[1]["replica_path"], offset=1,
                                  partition_index=0, replica_consistency="sync", driver=get_driver(cluster="remote_0")), [
                {"$tablet_index": 0, "$row_index": 1, "data": "bar"},
            ])

    @authors("nadya73")
    def test_advance_consumer_different_clusters(self):
        driver_remote_0 = get_driver(cluster="remote_0")
        self._create_consumer("//tmp/c", driver=driver_remote_0)

        def select_queue_partition_from_consumer(queue, partition_index=0):
            rows = select_rows(
                f"* from [//tmp/c] where [queue_path] = \"{queue}\" and [partition_index] = {partition_index}", driver=driver_remote_0)
            assert len(rows) <= 1
            return rows

        def get_offset(queue, partition_index=0):
            rows = select_queue_partition_from_consumer(queue, partition_index)
            if rows:
                return rows[0]["offset"]
            return None

        def get_meta(queue, partition_index=0):
            rows = select_queue_partition_from_consumer(queue, partition_index)
            if rows and len(rows) > 0 and "meta" in rows[0]:
                return rows[0]["meta"]
            return None

        assert get_offset("//tmp/q") is None

        with raises_yt_error("Failed to get table mount info to perform registration manager resolutions for object"):
            advance_consumer("//tmp/c", "primary://tmp/q", partition_index=0, old_offset=None, new_offset=3, client_side=False, driver=driver_remote_0)

        queue_replicated_table, queue_replicas, queue_replica_ids = self._create_replicated_queue(
            "//tmp/q", replica_modes=["sync", "async", "async"])
        queue_replicated_table_with_cluster = "primary:" + queue_replicated_table

        insert_rows(queue_replicated_table, [{"data": "foo"}] * 6)

        with raises_yt_error("Consumer .* is not registered for queue .*"):
            advance_consumer("//tmp/c", queue_replicated_table_with_cluster, partition_index=0, old_offset=None, new_offset=3, client_side=False, driver=driver_remote_0)

        register_queue_consumer(queue_replicated_table_with_cluster, "remote_0://tmp/c", vital=True)

        def does_not_raise():
            advance_consumer("//tmp/c", queue_replicated_table_with_cluster, partition_index=0, old_offset=None, new_offset=3, client_side=False, driver=driver_remote_0)
            return True

        wait(does_not_raise, ignore_exceptions=True)

        assert get_offset(queue_replicated_table) == 3


class TestLegacyRegistrationManagerMixin(QueueConsumerRegistrationManagerBase):
    DELTA_QUEUE_CONSUMER_REGISTRATION_MANAGER_CONFIG = {
        "implementation": "legacy",
        "bypass_caching": True,
    }

    @authors("apachee")
    def test_legacy_impl_used(self):
        if type(self) is TestLegacyRegistrationManagerMixin:
            pytest.skip("Mixin class, not a test suite")

        assert self._get_registration_manager_applied_implementation() == "legacy"


assert TestLegacyRegistrationManagerMixin._get_registration_manager_config()["implementation"] == "legacy"


class TestConsumerRegistrationsOldImpl(TestLegacyRegistrationManagerMixin, TestConsumerRegistrations):
    # There are component restarts.
    ENABLE_MULTIDAEMON = False


class TestDataApiSingleClusterOldImpl(TestLegacyRegistrationManagerMixin, TestDataApiSingleCluster):
    ENABLE_MULTIDAEMON = True


class TestDataApiMultiClusterOldImpl(TestLegacyRegistrationManagerMixin, TestDataApiMultiCluster):
    ENABLE_MULTIDAEMON = True


class TestConsumerRegistrationsImplementationSwitch(ReplicatedObjectBase, TestQueueAgentBase):
    NUM_TEST_PARTITIONS = 2

    DELTA_QUEUE_CONSUMER_REGISTRATION_MANAGER_CONFIG = {
        "state_read_path": parse_ypath("<clusters=[primary]>//sys/queue_agents/consumer_registrations"),
        "state_write_path": parse_ypath("<clusters=[primary]>//sys/queue_agents/consumer_registrations"),
        "replicated_table_mapping_read_path": parse_ypath("<clusters=[primary]>//sys/queue_agents/replicated_table_mapping"),
        "replica_mapping_read_path": parse_ypath("<clusters=[primary]>//sys/queue_agents/replica_mapping"),
        "bypass_caching": True,
    }

    DELTA_QUEUE_AGENT_DYNAMIC_CONFIG = {
        "cypress_synchronizer": {
            "policy": "watching",
            "write_replicated_table_mapping": True,
        },
        "queue_agent": {
            "handle_replicated_objects": True,
        },
    }

    NUM_REMOTE_CLUSTERS = 2

    DRIVER_BACKEND = "rpc"
    ENABLE_RPC_PROXY = True

    QUEUE_CLUSTER = "remote_0"
    CONSUMER_CLUSTER = "remote_1"
    AUTHENTICATED_USER = "apachee"
    RT_METACLUSTER = "primary"

    QUEUE_SCHEMA = [{"name": "data", "type": "string"},  {"name": "$timestamp", "type": "uint64"}]

    def setup_method(self, method):
        super().setup_method(method)

        primary_cell_tag = get("//sys/@primary_cell_tag")
        for driver in self._get_drivers():
            set("//sys/tablet_cell_bundles/default/@options/clock_cluster_tag", primary_cell_tag, driver=driver)
            sync_create_cells(1, driver=driver)

    def _setup_consumer_registration(self, table_type: Literal["table", "replicated_table", "chaos_replicated_table"]):
        self.QUEUE_PATH = self.create_queue_path("registered")
        self.UNREGISTERED_QUEUE_PATH = self.create_queue_path("unregistered")
        self.CONSUMER_PATH = self.create_consumer_path()

        if table_type == "chaos_replicated_table":
            cell_id = self._sync_create_chaos_bundle_and_cell()
            set("//sys/chaos_cell_bundles/c/@metadata_cell_id", cell_id)

        for cluster in self.get_cluster_names():
            driver = get_driver(cluster=cluster)
            create_user(self.AUTHENTICATED_USER, driver=driver)
            set("//tmp/@acl/end", make_ace("allow", self.AUTHENTICATED_USER, "mount"), driver=driver)

        if table_type == "table":
            self._setup_consumer_registration_simple()
        elif table_type == "replicated_table":
            self._setup_consumer_registration_replicated()
        elif table_type == "chaos_replicated_table":
            self._setup_consumer_registration_chaos_replicated()
        else:
            raise ValueError(f"Invalid table type: {table_type}")

        if table_type == "table":
            register_queue_consumer(f"{self.QUEUE_CLUSTER}:{self.QUEUE_PATH}", f"{self.CONSUMER_CLUSTER}:{self.CONSUMER_PATH}", vital=True)
        else:
            register_queue_consumer(f"{self.RT_METACLUSTER}:{self.QUEUE_PATH}-rt", f"{self.RT_METACLUSTER}:{self.CONSUMER_PATH}-rt", vital=True)

    def _setup_consumer_registration_simple(self):
        for queue_path in [self.QUEUE_PATH, self.UNREGISTERED_QUEUE_PATH]:
            driver = get_driver(cluster=self.QUEUE_CLUSTER)
            create("table", queue_path, attributes={
                "dynamic": True,
                "schema": self.QUEUE_SCHEMA,
            }, driver=driver)
            sync_mount_table(queue_path, driver=driver)

        create("queue_consumer", self.CONSUMER_PATH, driver=get_driver(cluster=self.CONSUMER_CLUSTER), authenticated_user=self.AUTHENTICATED_USER)
        wait_for_tablet_state(self.CONSUMER_PATH, "mounted", driver=get_driver(cluster=self.CONSUMER_CLUSTER))

    def _setup_consumer_registration_replicated(self):
        for queue_path in [self.QUEUE_PATH, self.UNREGISTERED_QUEUE_PATH]:
            self._create_replicated_table_base(
                f"{queue_path}-rt",
                [{"cluster_name": self.QUEUE_CLUSTER, "replica_path": queue_path, "enabled": True, "mode": "sync"}],
                self.QUEUE_SCHEMA
            )

        self._create_replicated_table_base(
            f"{self.CONSUMER_PATH}-rt",
            [{"cluster_name": self.CONSUMER_CLUSTER, "replica_path": self.CONSUMER_PATH, "enabled": True, "mode": "sync"}],
            init_queue_agent_state.CONSUMER_OBJECT_TABLE_SCHEMA,
            replicated_table_attributes_patch={
                "treat_as_queue_consumer": True,
            }
        )

    def _setup_consumer_registration_chaos_replicated(self):
        chaos_table_metas = []

        for queue_path in [self.QUEUE_PATH, self.UNREGISTERED_QUEUE_PATH]:
            chaos_table_metas.append(self._create_chaos_replicated_table_base(
                f"{queue_path}-rt",
                [{"cluster_name": self.QUEUE_CLUSTER, "replica_path": queue_path, "enabled": True, "mode": "sync", "content_type": "queue"}],
                self.QUEUE_SCHEMA
            ))

        chaos_table_metas.append(self._create_chaos_replicated_table_base(
            f"{self.CONSUMER_PATH}-rt",
            [
                {"cluster_name": self.CONSUMER_CLUSTER, "replica_path": f"{self.CONSUMER_PATH}-queue", "enabled": True, "mode": "sync", "content_type": "queue"},
                {"cluster_name": self.CONSUMER_CLUSTER, "replica_path": f"{self.CONSUMER_PATH}", "enabled": True, "mode": "sync", "content_type": "data"},
            ],
            init_queue_agent_state.CONSUMER_OBJECT_TABLE_SCHEMA,
            replicated_table_attributes={
                "treat_as_queue_consumer": True,
            }
        ))

        for replica_ids, card_id in chaos_table_metas:
            wait(lambda: all([get("#{0}/@mode".format(replica)) == "sync" for replica in replica_ids]))
            self._sync_replication_era(card_id)

    def teardown_method(self, method):
        try:
            unregister_queue_consumer(self.QUEUE_PATH, self.CONSUMER_PATH)
        except Exception as e:
            print_debug("Failed to unregister queue consumer: ", e)

        super().teardown_method(method)

    def _check_registration(
        self,
        proxy_cluster,
        queue_cluster,
        queue_path,
        consumer_cluster,
        consumer_path,
        is_replicated=False,
        vital=True,
        partitions=None,
        should_raise=False,
    ):
        def check_wrapper(callback, code=yt_error_codes.AuthorizationErrorCode, default_result=None):
            """
            Runs callback() and returns its result. If should_raise is True assert callback raises exception with given code
            and returns default_result.
            """
            if should_raise:
                with raises_yt_error(code=code):
                    callback()
                return default_result
            else:
                return callback()

        driver = get_driver(cluster=proxy_cluster)
        queue_rich_path = f"{queue_cluster}:{queue_path}"
        consumer_rich_path = f"{consumer_cluster}:{consumer_path}"

        expected_registration = QueueConsumerRegistration(
            queue_cluster=self.RT_METACLUSTER,
            queue_path=f"{queue_path}-rt",
            consumer_cluster=consumer_cluster,
            consumer_path=consumer_path,
            vital=vital,
            partitions=partitions,
        ) if is_replicated else QueueConsumerRegistration(
            queue_cluster=queue_cluster,
            queue_path=queue_path,
            consumer_cluster=consumer_cluster,
            consumer_path=consumer_path,
            vital=vital,
            partitions=partitions,
        )

        selected_registrations: list[QueueConsumerRegistration] = [QueueConsumerRegistration.from_select(i) for i in select_rows(
            "* FROM [//sys/queue_agents/consumer_registrations] WHERE "
            "[queue_cluster] = {queue_cluster} AND [queue_path] = {queue_path} AND "
            "[consumer_cluster] = {consumer_cluster} AND [consumer_path] = {consumer_path}",
            placeholder_values={
                "queue_cluster": self.RT_METACLUSTER,
                "queue_path": f"{queue_path}-rt",
                "consumer_cluster": consumer_cluster,
                "consumer_path": consumer_path,
            } if is_replicated else
            {
                "queue_cluster": queue_cluster,
                "queue_path": queue_path,
                "consumer_cluster": consumer_cluster,
                "consumer_path": consumer_path,
            }
        )]

        # Verify registration exists.
        if should_raise:
            assert len(selected_registrations) == 0
        else:
            assert len(selected_registrations) == 1
            assert selected_registrations[0] == expected_registration

        # Verify permission checks.

        check_wrapper(lambda: pull_consumer(consumer_rich_path, queue_rich_path, partition_index=0, offset=0, client_side=False, driver=driver, authenticated_user=self.AUTHENTICATED_USER))

        list_result = [QueueConsumerRegistration.from_list_registrations(i) for i in list_queue_consumer_registrations(
            queue_rich_path,
            consumer_rich_path,
            driver=driver,
            authenticated_user=self.AUTHENTICATED_USER
        )]
        if should_raise:
            assert len(list_result) == 0
        else:
            assert len(list_result) == 1
            assert list_result[0] == expected_registration

        check_wrapper(lambda: advance_consumer(
            consumer_rich_path,
            queue_rich_path,
            partition_index=0,
            old_offset=0,
            new_offset=0,
            client_side=False,
            driver=driver,
            authenticated_user=self.AUTHENTICATED_USER
        ))

    def _switch_implementation(self, implementation: str):
        print_debug(f"Switching registration manager implementation to {implementation}")
        self._apply_registration_manager_config_patch_all({
            "implementation": implementation,
        })
        self._check_registration_manager_implementation(implementation)
        print_debug(f"Registration manager implementation switched to {implementation}")

    @authors("apachee")
    @pytest.mark.parametrize("initial_implementation,final_implementation", [
        ("legacy", "async_expiring_cache"),
        ("async_expiring_cache", "legacy"),
    ])
    @pytest.mark.parametrize("table_type,proxy_cluster", [
        ("table", "remote_1"),
        ("replicated_table", "primary"),
        ("chaos_replicated_table", "primary"),
    ])
    def test_switch_implementation(self, initial_implementation, final_implementation, table_type, proxy_cluster):
        self._setup_consumer_registration(table_type=table_type)

        is_replicated = table_type in ["replicated_table", "chaos_replicated_table"]
        consumer_path = f"{self.CONSUMER_PATH}-rt" if is_replicated else self.CONSUMER_PATH
        consumer_cluster = proxy_cluster

        wait(
            lambda: select_rows(f"* FROM [{consumer_path}]", driver=get_driver(cluster=consumer_cluster)) is not None,
            ignore_exceptions=True
        )

        def check(impl):
            self._check_registration(
                proxy_cluster=proxy_cluster,
                queue_cluster=self.QUEUE_CLUSTER,
                queue_path=self.QUEUE_PATH,
                consumer_cluster=consumer_cluster,
                consumer_path=consumer_path,
                is_replicated=is_replicated,
                vital=True,
                partitions=None,
            )
            self._check_registration(
                proxy_cluster=proxy_cluster,
                queue_cluster=self.QUEUE_CLUSTER,
                queue_path=self.UNREGISTERED_QUEUE_PATH,
                consumer_cluster=consumer_cluster,
                consumer_path=consumer_path,
                is_replicated=is_replicated,
                vital=True,
                partitions=None,
                should_raise=True,
            )

        # time.sleep(10)
        # NB(apachee): Unrolled loop for better traces.
        self._switch_implementation(initial_implementation)
        check(initial_implementation)
        self._switch_implementation(final_implementation)
        check(final_implementation)

    @authors("panesher")
    @pytest.mark.parametrize("vital", [True, False])
    def test_register_multi_consumer(self, vital):
        if self.ARTIFACT_COMPONENTS.get("25_4", None) or self.ARTIFACT_COMPONENTS.get("25_3", None):
            pytest.skip("Supported only in versions 26+")

        consumer_path = "//tmp/consumer"
        self._create_consumer(consumer_path, multi_consumer=True)
        sync_mount_table(consumer_path)
        queue_path = "//tmp/queue"
        self._create_queue(queue_path)

        consumer = GenericObjectPath(consumer_path, "primary", "my_id")
        other_consumer = GenericObjectPath(consumer_path, "primary", "other_id")
        queue = GenericObjectPath(queue_path, "primary")

        def check_row_registration(registration):
            assert registration["queue_cluster"] == "primary"
            assert registration["queue_path"] == queue_path
            assert registration["consumer_cluster"] == "primary"
            assert registration["consumer_path"] == consumer_path
            assert registration["vital"] == vital
            return registration["consumer_name"]

        def check_registraions(registrations, expected_consumers: list, is_row=False):
            assert len(registrations) == len(expected_consumers)
            expected_consumer_names = {consumer.get_queue_consumer_name() for consumer in expected_consumers}
            real_consumer_names = builtins.set()
            for registration in registrations:
                if is_row:
                    real_consumer_names.add(check_row_registration(registration))
                else:
                    assert GenericObjectPath(registration["queue_path"]) == queue
                    assert registration["vital"] == vital
                    consumer = GenericObjectPath(registration["consumer_path"])
                    assert consumer in expected_consumers
                    real_consumer_names.add(consumer.get_queue_consumer_name())

            assert expected_consumer_names == real_consumer_names

        check_registraions(list(select_rows("* from [//sys/queue_agents/consumer_registrations]")), expected_consumers=[], is_row=True)
        check_registraions(list_queue_consumer_registrations(str(queue)), expected_consumers=[])
        check_registraions(list_queue_consumer_registrations(consumer_path=consumer_path), expected_consumers=[])
        check_registraions(list_queue_consumer_registrations(consumer_path=str(consumer)), expected_consumers=[])
        check_registraions(list_queue_consumer_registrations(consumer_path=str(other_consumer)), expected_consumers={})

        register_queue_consumer(str(queue), str(consumer), vital=vital)

        check_registraions(list(select_rows("* from [//sys/queue_agents/consumer_registrations]")), expected_consumers=[consumer], is_row=True)
        check_registraions(list_queue_consumer_registrations(str(queue)), expected_consumers=[consumer])
        check_registraions(list_queue_consumer_registrations(consumer_path=str(consumer)), expected_consumers=[consumer])
        check_registraions(list_queue_consumer_registrations(consumer_path=str(other_consumer)), expected_consumers={})

        insert_rows(queue_path, [{"data": "foo"}])
        TestDataApiBase._assert_rows_contain(pull_consumer(str(consumer), str(queue), offset=0, partition_index=0), [
            {"$tablet_index": 0, "$row_index": 0, "data": "foo"},
        ])

        with raises_yt_error(code=yt_error_codes.AuthorizationErrorCode):
            pull_consumer(str(other_consumer), str(queue), offset=0, partition_index=0)

        register_queue_consumer(str(queue), str(other_consumer), vital=vital)
        check_registraions(list(select_rows("* from [//sys/queue_agents/consumer_registrations]")), expected_consumers=[consumer, other_consumer], is_row=True)
        check_registraions(list_queue_consumer_registrations(str(queue)), expected_consumers=[consumer, other_consumer])
        check_registraions(list_queue_consumer_registrations(consumer_path=consumer_path), expected_consumers=[consumer, other_consumer])
        check_registraions(list_queue_consumer_registrations(consumer_path=str(consumer)), expected_consumers=[consumer])
        check_registraions(list_queue_consumer_registrations(consumer_path=str(other_consumer)), expected_consumers=[other_consumer])

        TestDataApiBase._assert_rows_contain(pull_consumer(str(other_consumer), str(queue), offset=0, partition_index=0), [
            {"$tablet_index": 0, "$row_index": 0, "data": "foo"},
        ])

        unregister_queue_consumer(str(queue), str(consumer))

        check_registraions(list(select_rows("* from [//sys/queue_agents/consumer_registrations]")), expected_consumers=[other_consumer], is_row=True)
        check_registraions(list_queue_consumer_registrations(str(queue)), expected_consumers=[other_consumer])
        check_registraions(list_queue_consumer_registrations(consumer_path=consumer_path), expected_consumers=[other_consumer])
        check_registraions(list_queue_consumer_registrations(consumer_path=str(consumer)), expected_consumers={})
        check_registraions(list_queue_consumer_registrations(consumer_path=str(other_consumer)), expected_consumers=[other_consumer])

        unregister_queue_consumer(str(queue), str(other_consumer))

        check_registraions(list(select_rows("* from [//sys/queue_agents/consumer_registrations]")), expected_consumers={}, is_row=True)
        check_registraions(list_queue_consumer_registrations(str(queue)), expected_consumers={})
        check_registraions(list_queue_consumer_registrations(consumer_path=consumer_path), expected_consumers={})
        check_registraions(list_queue_consumer_registrations(consumer_path=str(consumer)), expected_consumers={})
        check_registraions(list_queue_consumer_registrations(consumer_path=str(other_consumer)), expected_consumers={})
