import logging
import struct
import sys

from types import SimpleNamespace

import pytest
import yt.wrapper as yt

from yt.wrapper import yson

from yt.yt.flow.tools.reshard_flow_tables.lib import (
    TMP_SUFFIX,
    ReshardRequest,
    build_compact_input_message_pivot_key,
    computation_tablet_counts,
    configured_min_tablet_count,
    planned_tablet_count,
    uniform_pivot_keys,
    apply_reshard_plans,
    current_tablet_count,
    get_args,
    plan_computation_key_table,
    plan_pipeline_tables,
    plan_partition_table,
    prepare_table_reshard,
    reshard_timer_table,
    get_reshard_targets,
    recreate_replication_log,
    reshard_mounted_table,
    reshard_tables,
)

HASH_SCHEMA = [{"name": "hash", "type": "uint64", "sort_order": "ascending"}]


def read_back(pivot_keys):
    """Pivot keys the way @pivot_keys hands them back: the client parses YSON with an encoding, and
    a key column that does not decode as UTF-8 becomes a YsonStringProxy rather than str or bytes."""
    return yson.loads(yson.dumps(pivot_keys, yson_format="binary"), encoding="utf-8")


class FakeClient:
    def __init__(self, attributes=None, proxy=None):
        self.config = {"proxy": {"url": proxy}}
        self.attributes = attributes or {}
        for path, value in self.attributes.items():
            if path.endswith("/@replicas"):
                for replica in value.values():
                    replica.setdefault("state", "enabled")
                    replica.setdefault("mode", "sync")
                    replica.setdefault("replica_reached_last_own_era", True)
                    replica.setdefault("replicated_table_tracker_enabled", False)
        self.calls = []
        self.created_replicas = 0

    # Attributes every dynamic table carries. Spelling them out at each call site would only add
    # noise to tests that are not about the tablet layout.
    DEFAULT_ATTRIBUTES = {"@sorted": True, "@schema": HASH_SCHEMA, "@tablet_count": 1}

    def get(self, path, attributes=None):
        if attributes is not None:
            assert path.endswith("/@")
            defaults = {
                "id": path,
                "tablet_cell_bundle": "default",
                "resource_limits": {"tablet_count": 100000},
                "resource_usage": {"tablet_count": 0},
            }
            return {
                attribute: self.attributes.get(f"{path}{attribute}", defaults.get(attribute))
                for attribute in attributes
                if f"{path}{attribute}" in self.attributes or attribute in defaults
            }
        if path not in self.attributes:
            if path.endswith("/@pivot_keys"):
                count = self.attributes.get(
                    path.removesuffix("pivot_keys") + "tablet_count", 2 if "_log" in path else 1
                )
                return uniform_pivot_keys(count, HASH_SCHEMA)
            default = self.DEFAULT_ATTRIBUTES.get(path.rpartition("/")[2])
            if default is not None:
                return default
        return self.attributes[path]

    def exists(self, path):
        return path in self.attributes

    def unmount_table(self, table, sync):
        self.calls.append(("unmount", table))
        self.attributes[f"{table}/@tablet_state"] = "unmounted"

    def reshard_table(self, table, sync, **kwargs):
        self.calls.append(("reshard", table, kwargs))

    def mount_table(self, table, sync):
        self.calls.append(("mount", table))
        self.attributes[f"{table}/@tablet_state"] = "mounted"

    def freeze_table(self, table, sync=False):
        self.calls.append(("freeze", table))
        self.attributes[f"{table}/@tablet_state"] = "frozen"

    def set(self, path, value):
        self.calls.append(("set", path, value))
        self.attributes[path] = value

    def remove(self, path, force=False):
        self.calls.append(("remove", path))
        if path.startswith("#"):
            replica_id = path[1:]
            for key, value in self.attributes.items():
                if key.endswith("/@replicas") and replica_id in value:
                    del value[replica_id]
            return
        # A removed table takes its attributes with it: telling "no table here" from "a table that
        # is merely unmounted" is exactly what the resume logic keys on.
        for key in [key for key in self.attributes if key == path or key.startswith(f"{path}/@")]:
            del self.attributes[key]

    def create(self, object_type, path=None, attributes=None):
        self.calls.append(("create", object_type, path, attributes))
        if object_type != "chaos_table_replica":
            self.attributes[f"{path}/@tablet_state"] = "unmounted"
            return
        replicas = self.attributes.get(f"{attributes['table_path']}/@replicas")
        if replicas is not None:
            # Ids are never reused, as in YT: a fake that hands the same id to a later replica
            # would hide exactly the kind of mix-up these tests are here to catch.
            replica_id = f"created-{self.created_replicas}"
            self.created_replicas += 1
            replicas[replica_id] = {
                "cluster_name": attributes["cluster_name"],
                "replica_path": attributes["replica_path"],
                "content_type": attributes["content_type"],
                "mode": attributes["mode"],
                "state": "enabled" if attributes.get("enabled") else "disabled",
                "replicated_table_tracker_enabled": attributes.get("enable_replicated_table_tracker", False),
                "replica_reached_last_own_era": self.newborn_confirms_era(),
            }
            return replica_id

    def newborn_confirms_era(self):
        return True

    def generate_timestamp(self):
        return 0

    def alter_table(self, table, upstream_replica_id=None):
        self.calls.append(("alter_table", table, upstream_replica_id))

    def alter_table_replica(self, replica_id, enabled=None, mode=None, enable_replicated_table_tracker=None):
        # One journal entry per call, so that a test can tell two alters from one carrying both
        # properties. The wrapper takes sync and async only (dynamic_table_commands.py).
        assert mode is None or mode in ("sync", "async"), f"Invalid mode {mode}"
        properties = {
            name: value
            for name, value in (
                ("enabled", enabled),
                ("mode", mode),
                ("enable_replicated_table_tracker", enable_replicated_table_tracker),
            )
            if value is not None
        }
        self.calls.append(("alter_table_replica", replica_id, properties))
        for key, value in self.attributes.items():
            if key.endswith("/@replicas") and replica_id in value:
                if enabled is not None:
                    value[replica_id]["state"] = "enabled" if enabled else "disabled"
                if mode is not None:
                    value[replica_id]["mode"] = mode
                if enable_replicated_table_tracker is not None:
                    value[replica_id]["replicated_table_tracker_enabled"] = enable_replicated_table_tracker


def test_plain_table_is_resharded_in_place():
    client = FakeClient({"//pipeline/states/@type": "table"})

    assert get_reshard_targets(client, "//pipeline/states") == [(client, "//pipeline/states")]


def test_chaos_table_expands_to_data_replicas_on_their_clusters():
    client = FakeClient(
        {
            "//pipeline/states/@type": "chaos_replicated_table",
            "//pipeline/states/@replicas": {
                "id-1": {"cluster_name": "pythia", "replica_path": "//pipeline/states", "content_type": "data"},
                "id-2": {"cluster_name": "zeno", "replica_path": "//replica/states", "content_type": "data"},
            },
        }
    )
    clients = {}

    def make_client(proxy):
        return clients.setdefault(proxy, FakeClient())

    targets = get_reshard_targets(client, "//pipeline/states", make_client)

    assert sorted(clients) == ["pythia", "zeno"]
    assert (clients["pythia"], "//pipeline/states") in targets
    assert (clients["zeno"], "//replica/states") in targets
    assert len(targets) == 2


def test_chaos_replication_log_replicas_are_skipped():
    # A written-to replication log cannot be resharded in place, so the tool must not touch it.
    client = FakeClient(
        {
            "//pipeline/states/@type": "chaos_replicated_table",
            "//pipeline/states/@replicas": {
                "id-1": {"cluster_name": "zeno", "replica_path": "//pipeline/states_log", "content_type": "queue"},
                "id-2": {"cluster_name": "zeno", "replica_path": "//pipeline/states", "content_type": "data"},
            },
        }
    )
    clients = {}

    def make_client(proxy):
        return clients.setdefault(proxy, FakeClient())

    targets = get_reshard_targets(client, "//pipeline/states", make_client)

    assert targets == [(clients["zeno"], "//pipeline/states")]


def test_reshard_mounted_table_unmounts_reshards_and_mounts():
    client = FakeClient({"//pipeline/states/@type": "table"})

    reshard_mounted_table(client, "//pipeline/states", tablet_count=5, uniform=True)

    assert client.calls == [
        ("unmount", "//pipeline/states"),
        ("reshard", "//pipeline/states", {"pivot_keys": uniform_pivot_keys(5, HASH_SCHEMA)}),
        ("mount", "//pipeline/states"),
    ]


class FailingReshardClient(FakeClient):
    """Fails the reshard of the table it is asked to fail, as the bundle running out of tablets
    does."""

    def __init__(self, attributes=None, failing_table=None):
        super().__init__(attributes)
        self.failing_table = failing_table

    def reshard_table(self, table, sync, **kwargs):
        super().reshard_table(table, sync, **kwargs)
        if self.failing_table in (None, table) and planned_tablet_count(kwargs) == 5:
            raise RuntimeError('Tablet cell bundle "yacs-prestable" is over tablet count limit')


def test_failed_reshard_restores_the_previous_layout():
    # An unmounted internal table is not a failed release but a dead pipeline: workers get "has no
    # mounted tablets" (code 1702) on every commit, and a stop issued afterwards drains forever.
    client = FailingReshardClient(
        {
            "//pipeline/states/@type": "table",
            "//pipeline/states/@sorted": True,
            "//pipeline/states/@pivot_keys": [[], ["b"]],
        }
    )

    with pytest.raises(RuntimeError):
        reshard_mounted_table(client, "//pipeline/states", tablet_count=5, uniform=True)

    assert client.calls == [
        ("unmount", "//pipeline/states"),
        ("reshard", "//pipeline/states", {"pivot_keys": uniform_pivot_keys(5, HASH_SCHEMA)}),
        # A failed reshard_table(sync=True) does not mean the mutation was rejected -- it also
        # raises when the wait that follows it times out -- so the rollback reshards regardless.
        ("unmount", "//pipeline/states"),
        ("reshard", "//pipeline/states", {"pivot_keys": [[], ["b"]]}),
        ("mount", "//pipeline/states"),
    ]
    assert client.attributes["//pipeline/states/@tablet_state"] == "mounted"


def test_an_ordered_table_is_restored_by_its_tablet_count():
    # An ordered table has no pivot keys; its layout is the plain tablet count.
    client = FailingReshardClient(
        {
            "//pipeline/queue/@type": "table",
            "//pipeline/queue/@sorted": False,
            "//pipeline/queue/@tablet_count": 3,
        }
    )

    with pytest.raises(RuntimeError):
        reshard_mounted_table(client, "//pipeline/queue", tablet_count=5, uniform=True)

    assert ("reshard", "//pipeline/queue", {"tablet_count": 3}) in client.calls
    assert client.attributes["//pipeline/queue/@tablet_state"] == "mounted"


def test_an_interrupted_reshard_restores_the_table():
    # Every call here blocks for up to tablets_ready_timeout (30 minutes), so an operator giving up
    # and hitting Ctrl+C is a real way into the window where the table sits unmounted.
    # KeyboardInterrupt is a BaseException and slips past a bare `except Exception`.
    class InterruptedClient(FakeClient):
        def reshard_table(self, table, sync, **kwargs):
            super().reshard_table(table, sync, **kwargs)
            if planned_tablet_count(kwargs) == 5:
                raise KeyboardInterrupt

    client = InterruptedClient(
        {
            "//pipeline/states/@type": "table",
            "//pipeline/states/@sorted": True,
            "//pipeline/states/@pivot_keys": [[], ["b"]],
        }
    )

    with pytest.raises(KeyboardInterrupt):
        reshard_mounted_table(client, "//pipeline/states", tablet_count=5, uniform=True)

    assert ("reshard", "//pipeline/states", {"pivot_keys": [[], ["b"]]}) in client.calls
    assert client.attributes["//pipeline/states/@tablet_state"] == "mounted"


def test_a_failed_unmount_mounts_the_table_back():
    # The unmount is a mutation like any other: unmount_table(sync=True) is make_request plus a
    # separate wait for the tablets, so a timeout raises over a table that is already unmounted.
    # Nothing has been resharded at that point, but the table is down, which is what kills the
    # pipeline -- so the rollback has to cover this window too. The second unmount succeeds: by
    # then the tablets the first call gave up waiting for have settled.
    class FailingUnmountClient(FakeClient):
        def __init__(self, attributes=None):
            super().__init__(attributes)
            self.unmounts_left_to_fail = 1

        def unmount_table(self, table, sync):
            super().unmount_table(table, sync)
            if self.unmounts_left_to_fail:
                self.unmounts_left_to_fail -= 1
                raise RuntimeError(f"Timed out while waiting for tablets of {table} to unmount")

    client = FailingUnmountClient(
        {
            "//pipeline/states/@type": "table",
            "//pipeline/states/@sorted": True,
            "//pipeline/states/@pivot_keys": [[], ["b"]],
        }
    )

    with pytest.raises(RuntimeError, match="Timed out"):
        reshard_mounted_table(client, "//pipeline/states", tablet_count=5, uniform=True)

    assert client.calls == [
        ("unmount", "//pipeline/states"),
        ("unmount", "//pipeline/states"),
        ("reshard", "//pipeline/states", {"pivot_keys": [[], ["b"]]}),
        ("mount", "//pipeline/states"),
    ]
    assert client.attributes["//pipeline/states/@tablet_state"] == "mounted"


def test_a_failing_chaos_replica_is_restored_on_its_own_cluster():
    # A CRT owns no tablets: the reshard runs against every data replica, each on its own cluster
    # and its own bundle. A replica that fails must be put back where it stands, and the failure
    # must still reach the caller rather than being swallowed on the way out.
    crt = "//pipeline/states"
    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "id-1": {"cluster_name": "pythia", "replica_path": crt, "content_type": "data"},
                "id-2": {"cluster_name": "zeno", "replica_path": "//replica/states", "content_type": "data"},
            },
        }
    )
    clients = {
        "pythia": FakeClient({f"{crt}/@type": "table", f"{crt}/@sorted": True, f"{crt}/@pivot_keys": [[], ["p"]]}),
        "zeno": FailingReshardClient(
            {
                "//replica/states/@type": "table",
                "//replica/states/@sorted": True,
                "//replica/states/@pivot_keys": [[], ["z"]],
            },
            failing_table="//replica/states",
        ),
    }

    with pytest.raises(RuntimeError):
        reshard_mounted_table(client, crt, make_client=clients.get, tablet_count=5, uniform=True)

    # The healthy replica took the new layout and stayed mounted...
    assert clients["pythia"].calls == [
        ("unmount", crt),
        ("reshard", crt, {"pivot_keys": uniform_pivot_keys(5, HASH_SCHEMA)}),
        ("mount", crt),
    ]
    assert clients["pythia"].attributes[f"{crt}/@tablet_state"] == "mounted"
    # ...and the failing one went back to the pivot keys it had, on its own cluster.
    assert ("reshard", "//replica/states", {"pivot_keys": [[], ["z"]]}) in clients["zeno"].calls
    assert clients["zeno"].attributes["//replica/states/@tablet_state"] == "mounted"


def test_chaos_table_width_is_read_from_its_replicas():
    # A CRT node has no @tablet_count of its own, so ordering by delta has to look at the replicas.
    crt = "//pipeline/states"
    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "id-1": {"cluster_name": "pythia", "replica_path": crt, "content_type": "data"},
                "id-2": {"cluster_name": "zeno", "replica_path": "//replica/states", "content_type": "data"},
            },
        }
    )
    clients = {
        "pythia": FakeClient({f"{crt}/@type": "table", f"{crt}/@tablet_count": 8}),
        "zeno": FakeClient({"//replica/states/@type": "table", "//replica/states/@tablet_count": 40}),
    }

    assert current_tablet_count(client, crt, make_client=clients.get) == 40


def test_plain_table_minimum_is_read_from_its_tablet_balancer_config():
    table = "//pipeline/states"
    client = FakeClient(
        {
            f"{table}/@type": "table",
            f"{table}/@tablet_balancer_config": {"min_tablet_count": 30},
        }
    )

    assert configured_min_tablet_count(client, table) == 30


def test_chaos_table_minimum_does_not_change_the_plan():
    crt = "//pipeline/states"
    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "id-1": {"cluster_name": "pythia", "replica_path": crt, "content_type": "data"},
                "id-2": {"cluster_name": "zeno", "replica_path": "//replica/states", "content_type": "data"},
            },
        }
    )

    assert configured_min_tablet_count(client, crt) == 0


def test_failed_mount_restores_the_previous_layout():
    # The new layout is in place but will not come up; the previous one did, so go back to it.
    class FailingMountClient(FakeClient):
        def __init__(self, attributes=None):
            super().__init__(attributes)
            self.mounts_left_to_fail = 1

        def mount_table(self, table, sync):
            if self.mounts_left_to_fail:
                self.mounts_left_to_fail -= 1
                self.calls.append(("failed mount", table))
                raise RuntimeError("Not enough tablet static memory")
            super().mount_table(table, sync)

    client = FailingMountClient(
        {
            "//pipeline/states/@type": "table",
            "//pipeline/states/@sorted": True,
            "//pipeline/states/@pivot_keys": [[], ["b"]],
        }
    )

    with pytest.raises(RuntimeError):
        reshard_mounted_table(client, "//pipeline/states", tablet_count=5, uniform=True)

    assert client.calls == [
        ("unmount", "//pipeline/states"),
        ("reshard", "//pipeline/states", {"pivot_keys": uniform_pivot_keys(5, HASH_SCHEMA)}),
        ("failed mount", "//pipeline/states"),
        ("unmount", "//pipeline/states"),
        ("reshard", "//pipeline/states", {"pivot_keys": [[], ["b"]]}),
        ("mount", "//pipeline/states"),
    ]
    assert client.attributes["//pipeline/states/@tablet_state"] == "mounted"


def test_a_failed_rollback_still_reports_the_original_error():
    # Restoring runs while another error propagates, and that first error is the one worth
    # reporting -- the rollback failure must not shadow it.
    class DoomedClient(FakeClient):
        def reshard_table(self, table, sync, **kwargs):
            raise RuntimeError("over tablet count limit" if planned_tablet_count(kwargs) == 5 else "rollback is broken")

        def mount_table(self, table, sync):
            raise RuntimeError("mount is broken too")

    client = DoomedClient({"//pipeline/states/@type": "table"})

    with pytest.raises(RuntimeError, match="over tablet count limit"):
        reshard_mounted_table(client, "//pipeline/states", tablet_count=5, uniform=True)


def test_plans_run_smallest_growth_first():
    # Every table of a pipeline shares one bundle, and its tablet count is a hard limit. Running a
    # fixed order lets a growing table eat the budget a later one needs, while the tables that
    # would have released tablets never get their turn.
    client = FakeClient(
        {
            "//pipeline/grows_a_lot/@type": "table",
            "//pipeline/grows_a_lot/@tablet_count": 10,
            "//pipeline/grows_a_bit/@type": "table",
            "//pipeline/grows_a_bit/@tablet_count": 10,
            "//pipeline/shrinks/@type": "table",
            "//pipeline/shrinks/@tablet_count": 100,
        }
    )
    plans = [
        ("//pipeline/grows_a_lot", {"pivot_keys": uniform_pivot_keys(50, HASH_SCHEMA)}),
        ("//pipeline/grows_a_bit", {"pivot_keys": uniform_pivot_keys(20, HASH_SCHEMA)}),
        ("//pipeline/shrinks", {"pivot_keys": uniform_pivot_keys(10, HASH_SCHEMA)}),
    ]

    apply_reshard_plans(client, plans)

    assert [table for kind, table, *_ in client.calls if kind == "reshard"] == [
        "//pipeline/shrinks",
        "//pipeline/grows_a_bit",
        "//pipeline/grows_a_lot",
    ]


def bundle_quota(limit, usage, bundle="default"):
    path = f"//sys/tablet_cell_bundles/{bundle}"
    return {
        f"{path}/@resource_limits": {"tablet_count": limit},
        f"{path}/@resource_usage": {"tablet_count": usage},
    }


@pytest.fixture
def many_computations():
    return [f"comp_{i:04d}" for i in range(1329)]


def test_partition_table_caps_uniform_pivots(many_computations):
    table = "//pipeline/partition_states"
    request = plan_partition_table(many_computations, table, 10)
    client = FakeClient({f"{table}/@type": "table", **bundle_quota(20000, 1)})

    apply_reshard_plans(client, [request])

    assert ("reshard", table, {"pivot_keys": uniform_pivot_keys(10000, HASH_SCHEMA)}) in client.calls


def test_compact_input_table_caps_and_redistributes_hash_ranges(many_computations):
    table = "//pipeline/compact_input_messages"
    request = plan_computation_key_table(many_computations, {}, table, 10, compact_key=True)
    client = FakeClient({f"{table}/@type": "table", f"{table}/@tablet_count": 9030, **bundle_quota(32886, 30226)})

    apply_reshard_plans(client, [request])

    pivots = client.calls[1][2]["pivot_keys"]
    assert len(pivots) == 10000
    assert pivots[0] == []
    assert set(computation_tablet_counts(pivots, many_computations, compact=True).values()) == {7, 8}
    assert pivots[-1] == build_compact_input_message_pivot_key(many_computations[-1], 2**64 * 7 // 8)


@pytest.mark.parametrize("dry_run", [True, False])
def test_bundle_quota_counts_shrinkage_and_existing_overuse(caplog, dry_run):
    client = FakeClient(
        {
            **bundle_quota(100, 103),
            "//shrink/@type": "table",
            "//shrink/@tablet_count": 12,
            "//small/@type": "table",
            "//large/@type": "table",
            "//other/@type": "table",
            "//other/@tablet_cell_bundle": "independent",
        }
    )
    requests = [
        (table, {"tablet_count": count, "uniform": True})
        for table, count in (("//large", 20), ("//small", 4), ("//shrink", 4), ("//other", 10))
    ]
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(client, requests, dry_run=dry_run)

    assert "//large: 1 => 3 tablets" in caplog.text
    if dry_run:
        assert client.calls == []
    else:
        assert [call for call in client.calls if call[0] == "reshard"] == [
            ("reshard", table, {"pivot_keys": uniform_pivot_keys(count, HASH_SCHEMA)})
            for table, count in (("//shrink", 4), ("//small", 4), ("//other", 10), ("//large", 3))
        ]


def test_bundle_quota_cannot_fit_minimum(caplog):
    table = "//pipeline/states"
    client = FakeClient(
        {
            **bundle_quota(100, 98),
            f"{table}/@type": "table",
            f"{table}/@tablet_balancer_config": {"min_tablet_count": 4},
        }
    )
    apply_reshard_plans(client, [(table, {"tablet_count": 10, "uniform": True})])
    assert client.calls == []
    assert "cannot satisfy min_tablet_count=4" in caplog.text


def test_tight_bundle_quota_shares_tablets_across_all_computations():
    table = "//pipeline/states"
    client = FakeClient({f"{table}/@type": "table", **bundle_quota(100, 99)})
    request = plan_computation_key_table(["a", "b", "c", "d"], {}, table, 10)
    apply_reshard_plans(client, [request])
    assert client.calls[1] == ("reshard", table, {"pivot_keys": [[], ["c"]]})


def reshard_chaos_data_replicas(table, clients, tablet_count):
    replicas = {
        cluster: {"cluster_name": cluster, "replica_path": table, "content_type": "data"} for cluster in clients
    }
    client = FakeClient({f"{table}/@type": "chaos_replicated_table", f"{table}/@replicas": replicas})
    reshard_mounted_table(client, table, make_client=clients.get, tablet_count=tablet_count, uniform=True)


@pytest.mark.parametrize("available, expected", [(100, 10), (2, 7)])
def test_chaos_data_replicas_ignore_balancer_minimum_but_respect_quota(available, expected):
    table = "//pipeline/states"
    clients = {
        "pythia": FakeClient(
            {
                f"{table}/@tablet_count": 5,
                f"{table}/@tablet_balancer_config": {"min_tablet_count": 20},
                **bundle_quota(5 + available, 5),
            },
            proxy="pythia",
        ),
        "zeno": FakeClient({f"{table}/@tablet_count": 5, **bundle_quota(105, 5)}, proxy="zeno"),
    }

    reshard_chaos_data_replicas(table, clients, tablet_count=10)

    for cluster, count in (("pythia", expected), ("zeno", 10)):
        assert ("reshard", table, {"pivot_keys": uniform_pivot_keys(count, HASH_SCHEMA)}) in clients[cluster].calls


def test_same_bundle_name_on_two_clusters_has_independent_quotas():
    table = "//pipeline/states"
    clients = {
        "pythia": FakeClient(bundle_quota(100, 101), proxy="pythia"),
        "zeno": FakeClient(bundle_quota(100, 98), proxy="zeno"),
    }
    reshard_chaos_data_replicas(table, clients, tablet_count=10)
    assert clients["pythia"].calls == []
    assert clients["zeno"].calls[1] == ("reshard", table, {"pivot_keys": uniform_pivot_keys(3, HASH_SCHEMA)})


@pytest.mark.parametrize("dry_run", [True, False])
@pytest.mark.parametrize("old_log_count, usage, peak", [(2, 84, 8), (9, 87, 5)])
def test_log_swap_checks_peak_after_data_reshard_before_any_changes(dry_run, old_log_count, usage, peak):
    table, log = "//pipeline/states", "//pipeline/states_log"
    client = FakeClient(
        {
            f"{table}/@type": "chaos_replicated_table",
            f"{table}/@replicas": {
                "data": {"cluster_name": "zeno", "replica_path": table, "content_type": "data"},
                "log": {"cluster_name": "zeno", "replica_path": log, "content_type": "queue"},
            },
        }
    )
    # After data grows by 9, the peak occurs when the temporary log coexists with
    # the larger of the old log and its 5-tablet replacement.
    replica = FakeClient(
        {**bundle_quota(100, usage), f"{log}/@tablet_state": "mounted", f"{log}/@tablet_count": old_log_count},
        proxy="zeno",
    )
    with pytest.raises(RuntimeError, match=f"log swap needs {peak} additional tablets"):
        reshard_mounted_table(
            client,
            table,
            make_client=lambda _: replica,
            tablet_count=10,
            uniform=True,
            also_chaos_replication_logs=True,
            dry_run=dry_run,
        )
    assert client.calls == replica.calls == []


def test_dry_run_logs_before_after_without_mutating_tables(caplog, monkeypatch):
    client = FakeClient(
        {
            "//pipeline/states/@type": "table",
            "//pipeline/states/@tablet_count": 3,
        }
    )
    monkeypatch.setattr(yt, "YtClient", lambda **kwargs: client)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "reshard_flow_tables",
            "--external-table",
            "//pipeline/states",
            "--tablet-count",
            "5",
            "--dry-run",
        ],
    )

    with caplog.at_level(logging.INFO):
        reshard_tables(get_args())

    assert client.calls == []
    assert [
        record.getMessage() for record in caplog.records if record.funcName in ("apply_reshard_plans", "log_table_plan")
    ] == [
        "//pipeline/states: 3 => 5 tablets (+2, reshard, boundaries changed)",
        "Dry run: no tables will be modified",
    ]


def test_plan_width_comes_from_the_pivot_keys_when_they_are_given():
    client = FakeClient({"//pipeline/states/@type": "table", "//pipeline/states/@tablet_count": 3})

    apply_reshard_plans(client, [("//pipeline/states", {"pivot_keys": [[], ["a"]]})])

    assert ("reshard", "//pipeline/states", {"pivot_keys": [[], ["a"]]}) in client.calls


@pytest.mark.parametrize("requested, expected", [(4, 4), (10001, 10000)])
def test_prepare_table_reshard_reads_current_layout_without_modifying_table(requested, expected):
    table = "//pipeline/partition_states"
    previous = uniform_pivot_keys(2, HASH_SCHEMA)
    client = FakeClient({f"{table}/@pivot_keys": previous})
    request = ReshardRequest(table, {"tablet_count": requested, "uniform": True})

    plan = prepare_table_reshard(client, request)

    assert plan.previous_layout == {"pivot_keys": previous}
    assert plan.layout == {"pivot_keys": uniform_pivot_keys(expected, HASH_SCHEMA)}
    assert client.calls == []


def test_reshard_timer_table_plans_and_applies_in_one_call():
    # Kept for alice/wonderlogs/flow/rt_dwh/tools/ensure_flow_sharding, which reshards the timers
    # table on its own and imports this entry point rather than running the tool.
    client = FakeClient({"//pipeline/timers/@type": "table", "//pipeline/timers/@tablet_count": 1})

    reshard_timer_table(client, ["computation"], "//pipeline", 2)

    assert [kind for kind, *_ in client.calls] == ["unmount", "reshard", "mount"]
    assert client.calls[1][1] == "//pipeline/timers"
    assert len(client.calls[1][2]["pivot_keys"]) == 2


def test_recreate_replication_log_swaps_it():
    crt = "//pipeline/states"
    log = "//pipeline/states_log"
    tmp = f"{log}.reshard_tmp"
    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "data-id": {
                    "cluster_name": "zeno",
                    "replica_path": "//replica/states",
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "queue-id": {
                    "cluster_name": "zeno",
                    "replica_path": log,
                    "content_type": "queue",
                    "state": "enabled",
                },
            },
        }
    )
    log_client = FakeClient(
        {
            f"{log}/@schema": [{"name": "key", "type": "string"}],
            f"{log}/@tablet_cell_bundle": "bigb",
            f"{log}/@primary_medium": "ssd_blobs",
            f"{log}/@tablet_state": "mounted",
        }
    )

    recreate_replication_log(
        client,
        crt,
        "zeno",
        log,
        log_pivot_keys=[[], [123]],
        make_client=lambda proxy: log_client,
        sleep=lambda seconds: None,
    )

    expected_attributes = {
        "dynamic": True,
        "schema": [{"name": "key", "type": "string"}],
        "tablet_cell_bundle": "bigb",
        "primary_medium": "ssd_blobs",
    }
    # Swap through a temporary log: attach tmp, retire the old log, attach the final log,
    # retire tmp. Writes always have a sync log to land in.
    assert log_client.calls == [
        ("create", "replication_log_table", tmp, expected_attributes),
        ("reshard", tmp, {"pivot_keys": [[], [123]]}),
        ("alter_table", tmp, "created-0"),
        ("mount", tmp),
        ("freeze", log),
        ("unmount", log),
        ("remove", log),
        ("create", "replication_log_table", log, expected_attributes),
        ("reshard", log, {"pivot_keys": [[], [123]]}),
        ("alter_table", log, "created-1"),
        ("mount", log),
        ("freeze", tmp),
        ("unmount", tmp),
        ("remove", tmp),
    ]

    def replica_attributes(path):
        return {
            "table_path": crt,
            "cluster_name": "zeno",
            "replica_path": path,
            "content_type": "queue",
            "mode": "sync",
            "enabled": True,
            "catchup": False,
            "enable_replicated_table_tracker": False,
        }

    marker = "//pipeline/states/@flow_reshard_swapped_replicas"
    assert client.calls == [
        ("set", marker, {f"zeno:{log}": {"mode": "sync", "replicated_table_tracker_enabled": False}}),
        ("create", "chaos_table_replica", None, replica_attributes(tmp)),
        ("alter_table_replica", "queue-id", {"enabled": False}),
        ("remove", "#queue-id"),
        ("create", "chaos_table_replica", None, replica_attributes(log)),
        ("alter_table_replica", "created-0", {"enabled": False}),
        ("remove", "#created-0"),
        ("remove", marker),
    ]


def _recreate_log_with(replica_attributes, log_attributes, client_attributes=None):
    """Runs one log swap and returns the replicated table client and the log client, for the
    state-preserving tests below."""
    crt = "//pipeline/states"
    log = "//pipeline/states_log"
    client = FakeClient(
        {
            **(client_attributes or {}),
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "data-id": {
                    "cluster_name": "zeno",
                    "replica_path": "//replica/states",
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "queue-id": {
                    "cluster_name": "zeno",
                    "replica_path": log,
                    "content_type": "queue",
                    "state": "enabled",
                    **replica_attributes,
                },
            },
        }
    )
    log_client = FakeClient(
        {
            f"{log}/@schema": [{"name": "key", "type": "string"}],
            f"{log}/@tablet_state": "mounted",
            **log_attributes,
        }
    )

    recreate_replication_log(
        client,
        crt,
        "zeno",
        log,
        log_pivot_keys=[[], [123]],
        make_client=lambda proxy: log_client,
        sleep=lambda seconds: None,
    )
    return client, log_client


def alters_of(client, replica_id):
    return [call for call in client.calls if call[0] == "alter_table_replica" and call[1] == replica_id]


# A recreated log is born sync with the tracker off so that it survives its first seconds; the
# reshard is not a licence to change what the owner set, so both go back once the swap is over.
def test_recreated_log_returns_to_its_previous_async_mode():
    client, _ = _recreate_log_with({"mode": "async"}, {})

    assert alters_of(client, "created-1") == [("alter_table_replica", "created-1", {"mode": "async"})]


def test_recreated_log_stays_sync_when_it_was_sync():
    client, _ = _recreate_log_with({"mode": "sync"}, {})

    assert alters_of(client, "created-1") == []


def test_recreated_log_settles_a_mode_caught_mid_transition():
    # @replicas reports a switch in progress as sync_to_async; the wrapper takes the target only.
    client, _ = _recreate_log_with({"mode": "sync_to_async"}, {})

    assert alters_of(client, "created-1") == [("alter_table_replica", "created-1", {"mode": "async"})]


def test_recreated_log_returns_the_replicated_table_tracker():
    client, _ = _recreate_log_with({"mode": "sync", "replicated_table_tracker_enabled": True}, {})

    assert alters_of(client, "created-1") == [
        ("alter_table_replica", "created-1", {"enable_replicated_table_tracker": True})
    ]


def test_recreated_log_leaves_the_tracker_off_when_it_was_off():
    client, _ = _recreate_log_with({"mode": "sync", "replicated_table_tracker_enabled": False}, {})

    assert alters_of(client, "created-1") == []


def test_recreated_async_tracked_log_gets_its_mode_before_its_tracker():
    # Enabling the tracker first would race the mode change, so the order is part of the contract.
    client, _ = _recreate_log_with({"mode": "async", "replicated_table_tracker_enabled": True}, {})

    assert alters_of(client, "created-1") == [
        ("alter_table_replica", "created-1", {"mode": "async"}),
        ("alter_table_replica", "created-1", {"enable_replicated_table_tracker": True}),
    ]
    assert client.attributes["//pipeline/states/@replicas"]["created-1"]["mode"] == "async"


def test_recreated_log_keeps_the_user_attributes():
    _, log_client = _recreate_log_with(
        {"mode": "sync"},
        {"//pipeline/states_log/@user_attributes": {"owner_ticket": "YTFLOW-1"}},
    )

    created = [call for call in log_client.calls if call[0] == "create"]
    assert all(call[3]["owner_ticket"] == "YTFLOW-1" for call in created)


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_matching_layout_is_a_noop_whatever_the_mode(mode):
    # The run right after a swap: the layout is already right, so there is nothing to do. An async
    # log counted as unhealthy here would swap the log over again on every single run.
    client, log_client = _recreate_log_with(
        {"mode": mode},
        {"//pipeline/states_log/@pivot_keys": [[], [123]]},
    )

    assert client.calls == []
    assert log_client.calls == []


def test_swap_remembers_the_previous_replica_on_the_table():
    # The marker is written before anything is destroyed and removed once the replica is back.
    client, _ = _recreate_log_with({"mode": "async", "replicated_table_tracker_enabled": True}, {})

    marker = "//pipeline/states/@flow_reshard_swapped_replicas"
    assert (
        "set",
        marker,
        {"zeno://pipeline/states_log": {"mode": "async", "replicated_table_tracker_enabled": True}},
    ) in client.calls
    assert [call[0] for call in client.calls if call[0] in ("set", "remove") and call[1] == marker] == ["set", "remove"]


def test_interrupted_restore_is_finished_by_the_next_run():
    # A run died between recreating the log and putting its replica back, so the replica is the
    # newborn sync and untracked one and the layout already matches. Without the marker the rerun
    # would call that the owner's choice and leave the log sync forever.
    client, log_client = _recreate_log_with(
        {"mode": "sync"},
        {"//pipeline/states_log/@pivot_keys": [[], [123]]},
        client_attributes={
            "//pipeline/states/@flow_reshard_swapped_replicas": {
                "zeno://pipeline/states_log": {"mode": "async", "replicated_table_tracker_enabled": True},
            },
        },
    )

    assert log_client.calls == []
    assert alters_of(client, "queue-id") == [
        ("alter_table_replica", "queue-id", {"mode": "async"}),
        ("alter_table_replica", "queue-id", {"enable_replicated_table_tracker": True}),
    ]
    assert ("remove", "//pipeline/states/@flow_reshard_swapped_replicas") in client.calls


def test_swap_resumed_from_the_temporary_log_restores_the_remembered_mode():
    # The canonical replica is already gone, so its mode lives nowhere but the marker.
    crt, log = "//pipeline/states", "//pipeline/states_log"
    tmp = f"{log}{TMP_SUFFIX}"
    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@flow_reshard_swapped_replicas": {
                f"zeno:{log}": {"mode": "async", "replicated_table_tracker_enabled": True}
            },
            f"{crt}/@replicas": {
                "data-id": {
                    "cluster_name": "zeno",
                    "replica_path": "//replica/states",
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "tmp-id": {"cluster_name": "zeno", "replica_path": tmp, "content_type": "queue", "state": "enabled"},
            },
        }
    )
    log_client = FakeClient({f"{tmp}/@schema": [], f"{tmp}/@tablet_state": "mounted"})

    recreate_replication_log(
        client, crt, "zeno", log, log_pivot_keys=[[]], make_client=lambda proxy: log_client, sleep=lambda seconds: None
    )

    assert alters_of(client, "created-0") == [
        ("alter_table_replica", "created-0", {"mode": "async"}),
        ("alter_table_replica", "created-0", {"enable_replicated_table_tracker": True}),
    ]
    assert ("remove", f"{crt}/@flow_reshard_swapped_replicas") in client.calls


def test_a_path_keyed_marker_of_an_older_version_is_ignored():
    # The marker used to be keyed by the log path alone. Such a record names no cluster, so it says
    # nothing about any log: the live replica speaks for this one, and the record is left where it is.
    legacy = {"//pipeline/states_log": {"mode": "sync", "replicated_table_tracker_enabled": True}}
    marker = "//pipeline/states/@flow_reshard_swapped_replicas"
    client, _ = _recreate_log_with({"mode": "async"}, {}, client_attributes={marker: legacy})

    assert alters_of(client, "created-1") == [("alter_table_replica", "created-1", {"mode": "async"})]
    assert [call for call in client.calls if call[1] == marker] == [
        (
            "set",
            marker,
            legacy | {"zeno://pipeline/states_log": {"mode": "async", "replicated_table_tracker_enabled": False}},
        ),
        ("set", marker, legacy),
    ]
    assert client.attributes[marker] == legacy


def test_a_marker_written_by_one_swap_does_not_resurrect_a_finished_one():
    # Every log of a run is planned before the first swap executes, so the map a plan carries can
    # already name a log whose swap has finished and dropped its record. Writing that map back would
    # put the record on the table again, and the next run would undo by it whatever the owner chose.
    from yt.yt.flow.tools.reshard_flow_tables.lib import prepare_replication_log, execute_replication_log

    crt, log = "//pipeline/states", "//pipeline/states_log"
    marker = f"{crt}/@flow_reshard_swapped_replicas"
    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            marker: {f"pythia:{log}": {"mode": "async", "replicated_table_tracker_enabled": False}},
            f"{crt}/@replicas": {
                "data-id": {
                    "cluster_name": "zeno",
                    "replica_path": "//replica/states",
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "queue-pythia": {"cluster_name": "pythia", "replica_path": log, "content_type": "queue"},
                "queue-zeno": {
                    "cluster_name": "zeno",
                    "replica_path": log,
                    "content_type": "queue",
                    "replicated_table_tracker_enabled": True,
                },
            },
        }
    )
    # The pythia log already has the planned layout, so its swap has nothing left but to put its
    # replica back and drop its record; the zeno log is still to be recreated.
    log_clients = {
        "pythia": FakeClient(
            {f"{log}/@schema": [], f"{log}/@tablet_state": "mounted", f"{log}/@pivot_keys": [[], [123]]}
        ),
        "zeno": FakeClient({f"{log}/@schema": [], f"{log}/@tablet_state": "mounted"}),
    }
    plans = [
        prepare_replication_log(client, crt, cluster, log, [[], [123]], make_client=lambda proxy: log_clients[proxy])
        for cluster in ("pythia", "zeno")
    ]

    for plan in plans:
        execute_replication_log(plan, sleep=lambda seconds: None)

    assert [call for call in client.calls if call[1] == marker] == [
        ("remove", marker),
        ("set", marker, {f"zeno:{log}": {"mode": "sync", "replicated_table_tracker_enabled": True}}),
        ("remove", marker),
    ]
    assert marker not in client.attributes


def test_also_chaos_replication_logs_recreates_the_log_after_data_reshard():
    crt = "//pipeline/states"
    log = "//pipeline/states_log"
    data = "//replica/states"
    clients = {}

    def make_client(proxy):
        return clients.setdefault(
            proxy,
            FakeClient(
                {
                    f"{log}/@schema": [],
                    f"{log}/@tablet_state": "mounted",
                }
            ),
        )

    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "data-id": {
                    "cluster_name": "zeno",
                    "replica_path": data,
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "queue-id": {
                    "cluster_name": "zeno",
                    "replica_path": log,
                    "content_type": "queue",
                    "state": "enabled",
                },
            },
        }
    )

    reshard_mounted_table(
        client, crt, also_chaos_replication_logs=True, make_client=make_client, tablet_count=50, uniform=True
    )

    log_ops = [call[0] for call in clients["zeno"].calls]
    # data replica resharded first, then the log swapped through the temporary log:
    # 50 data tablets -> 25 log tablets
    assert log_ops == [
        "unmount",
        "reshard",
        "mount",
        "create",
        "reshard",
        "alter_table",
        "mount",
        "freeze",
        "unmount",
        "remove",
        "create",
        "reshard",
        "alter_table",
        "mount",
        "freeze",
        "unmount",
        "remove",
    ]
    log_reshards = [call for call in clients["zeno"].calls if call[0] == "reshard"][1:]
    assert all(len(call[2]["pivot_keys"]) == 25 for call in log_reshards)


def test_stale_tmp_table_without_replica_is_removed():
    crt = "//pipeline/states"
    log = "//pipeline/states_log"
    tmp = f"{log}.reshard_tmp"
    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "data-id": {
                    "cluster_name": "zeno",
                    "replica_path": "//replica/states",
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "queue-id": {
                    "cluster_name": "zeno",
                    "replica_path": log,
                    "content_type": "queue",
                    "state": "enabled",
                },
            },
        }
    )
    # the tmp table exists (a previous run died between create and attach), no replica for it
    log_client = FakeClient(
        {
            f"{log}/@schema": [],
            f"{log}/@tablet_state": "mounted",
            f"{tmp}/@tablet_state": "frozen",
        }
    )

    recreate_replication_log(
        client,
        crt,
        "zeno",
        log,
        log_pivot_keys=[[]],
        make_client=lambda proxy: log_client,
        sleep=lambda seconds: None,
    )

    # It is dropped before the swap starts; a leftover left frozen by an interrupted retire has to
    # be unmounted first, so that a table can be created at the path again.
    assert log_client.calls[0] == ("unmount", tmp)
    assert log_client.calls[1] == ("remove", tmp)
    assert log_client.calls[2][0] == "create"


def test_swap_resumes_when_only_the_tmp_log_is_attached():
    # A previous run died after retiring the canonical log, so the card carries nothing but
    # *.reshard_tmp. Moving the log back to its canonical path is the whole remaining job -- a rerun
    # that dismissed the temporary log as a leftover used to strand the card on it forever.
    crt = "//pipeline/states"
    log = "//pipeline/states_log"
    tmp = f"{log}.reshard_tmp"
    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "data-id": {
                    "cluster_name": "zeno",
                    "replica_path": "//replica/states",
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "tmp-id": {
                    "cluster_name": "zeno",
                    "replica_path": tmp,
                    "content_type": "queue",
                    "state": "enabled",
                },
            },
        }
    )
    # Only the temporary log exists, so its attributes are the ones to carry over.
    log_client = FakeClient(
        {
            f"{tmp}/@schema": [{"name": "key", "type": "string"}],
            f"{tmp}/@tablet_cell_bundle": "bigb",
            f"{tmp}/@tablet_state": "frozen",
        }
    )

    recreate_replication_log(
        client,
        crt,
        "zeno",
        log,
        log_pivot_keys=[[]],
        make_client=lambda proxy: log_client,
        sleep=lambda seconds: None,
    )

    # The canonical log is attached first (writes keep landing in tmp meanwhile), and only then is
    # tmp retired -- the card is never left without a sync log.
    assert [call[0] for call in log_client.calls] == [
        "create",
        "reshard",
        "alter_table",
        "mount",
        "freeze",
        "unmount",
        "remove",
    ]
    assert log_client.calls[0][2] == log
    assert log_client.calls[0][3] == {
        "dynamic": True,
        "schema": [{"name": "key", "type": "string"}],
        "tablet_cell_bundle": "bigb",
    }
    assert log_client.calls[-1] == ("remove", tmp)
    assert ("alter_table_replica", "tmp-id", {"enabled": False}) in client.calls


def test_birth_race_retries_the_newborn_log():
    crt = "//pipeline/states"
    log = "//pipeline/states_log"

    class RacyClient(FakeClient):
        # The first newborn loses the promotion race, every following one wins.
        def __init__(self, attributes=None):
            super().__init__(attributes)
            self.births = 0

        def newborn_confirms_era(self):
            self.births += 1
            return self.births > 1

    client = RacyClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "data-id": {
                    "cluster_name": "zeno",
                    "replica_path": "//replica/states",
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "queue-id": {
                    "cluster_name": "zeno",
                    "replica_path": log,
                    "content_type": "queue",
                    "state": "enabled",
                },
            },
        }
    )
    log_client = FakeClient(
        {
            f"{log}/@schema": [],
            f"{log}/@tablet_state": "mounted",
        }
    )

    recreate_replication_log(
        client,
        crt,
        "zeno",
        log,
        log_pivot_keys=[[]],
        make_client=lambda proxy: log_client,
        sleep=lambda seconds: None,
        confirm_timeout=0,
    )

    # the wedged first tmp is retired (freeze/unmount/remove) and a second one attached
    creates = [call for call in log_client.calls if call[0] == "create"]
    assert len(creates) == 3  # wedged tmp, healthy tmp, healthy final
    assert client.births == 3


def test_plain_external_table_is_resharded_without_a_log():
    # A non-chaos external table with --also-chaos-replication-logs: reshard the table in place,
    # and quietly do nothing about logs (it has none). This is the "user has no chaos" case.
    table = "//home/user/counters"
    client = FakeClient({f"{table}/@type": "table"})

    reshard_mounted_table(client, table, also_chaos_replication_logs=True, tablet_count=7, uniform=True)

    assert client.calls == [
        ("unmount", table),
        ("reshard", table, {"pivot_keys": uniform_pivot_keys(7, HASH_SCHEMA)}),
        ("mount", table),
    ]


def test_every_replica_cluster_gets_its_log_recreated():
    # yt_sync gives a chaos table one replication log per replica cluster, and they all live at the
    # same path -- so a log is identified by (cluster, path). Keying by the path alone recreates an
    # arbitrary one of them and leaves the rest un-resharded without a word; in the marker it would
    # also hand the settings of one cluster's log to another's.
    crt = "//pipeline/states"
    log = "//pipeline/states_log"
    data = "//replica/states"
    marker = f"{crt}/@flow_reshard_swapped_replicas"
    clients = {}

    def make_client(proxy):
        return clients.setdefault(
            proxy,
            FakeClient(
                {
                    f"{log}/@schema": [],
                    f"{log}/@tablet_count": 3,
                    f"{log}/@tablet_state": "mounted",
                },
                proxy=proxy,
            ),
        )

    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            # An earlier run swapped the pythia log and died before putting its replica back, so the
            # owner's settings for that log live in the marker and its live replica is the newborn
            # sync and untracked one. The zeno log is healthy and keeps its settings on its replica.
            marker: {f"pythia:{log}": {"mode": "async", "replicated_table_tracker_enabled": False}},
            f"{crt}/@replicas": {
                f"data-{cluster}": {
                    "cluster_name": cluster,
                    "replica_path": data,
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                }
                for cluster in ("pythia", "zeno")
            }
            | {
                "queue-pythia": {
                    "cluster_name": "pythia",
                    "replica_path": log,
                    "content_type": "queue",
                    "state": "enabled",
                    "mode": "sync",
                    "replicated_table_tracker_enabled": False,
                },
                "queue-zeno": {
                    "cluster_name": "zeno",
                    "replica_path": log,
                    "content_type": "queue",
                    "state": "enabled",
                    "mode": "sync",
                    "replicated_table_tracker_enabled": True,
                },
            },
        }
    )

    reshard_mounted_table(
        client, crt, also_chaos_replication_logs=True, make_client=make_client, tablet_count=4, uniform=True
    )

    assert sorted(clients) == ["pythia", "zeno"]
    for cluster in ("pythia", "zeno"):
        calls = clients[cluster].calls
        # Both clusters get the full swap: tmp created, the old log removed, the log recreated, tmp
        # removed. Neither is left carrying its original log.
        assert [call[2] for call in calls if call[0] == "create"] == [f"{log}{TMP_SUFFIX}", log], cluster
        assert [call[1] for call in calls if call[0] == "remove"] == [log, f"{log}{TMP_SUFFIX}"], cluster
    # Both of the original log replicas were retired -- neither cluster was skipped.
    retired = [call[1] for call in client.calls if call[0] == "alter_table_replica"]
    assert [replica_id for replica_id in retired if replica_id.startswith("queue-")] == [
        "queue-pythia",
        "queue-zeno",
    ], retired

    replicas = client.attributes[f"{crt}/@replicas"]
    recreated = {
        replica["cluster_name"]: replica_id
        for replica_id, replica in replicas.items()
        if replica["content_type"] == "queue" and replica["replica_path"] == log
    }

    def settings_of(cluster):
        replica = replicas[recreated[cluster]]
        return replica["mode"], replica["replicated_table_tracker_enabled"]

    # The pythia log goes back to what the marker of the interrupted run kept for it, the zeno log to
    # what its own replica had. A marker read by the path alone would give zeno pythia's mode and
    # take its tracker away.
    assert alters_of(client, recreated["pythia"]) == [("alter_table_replica", recreated["pythia"], {"mode": "async"})]
    assert alters_of(client, recreated["zeno"]) == [
        ("alter_table_replica", recreated["zeno"], {"enable_replicated_table_tracker": True})
    ]
    assert settings_of("pythia") == ("async", False)
    assert settings_of("zeno") == ("sync", True)
    # Neither swap outlives its own record, and neither takes the other's with it.
    assert marker not in client.attributes


@pytest.mark.parametrize("changed", ["canonical", "temporary"])
def test_swap_rechecks_quota_when_it_can_no_longer_reuse_the_temporary_log(changed):
    table, log = "//pipeline/states", "//pipeline/states_log"
    tmp = f"{log}{TMP_SUFFIX}"
    replicas = {
        name: {
            "cluster_name": "zeno",
            "replica_path": path,
            "content_type": "queue",
            "replica_reached_last_own_era": name == "temporary",
        }
        for name, path in (("canonical", log), ("temporary", tmp))
    }

    class ChangingClient(FakeClient):
        reads = 0

        def get(self, path, attributes=None):
            if path == f"{table}/@replicas":
                self.reads += 1
                if self.reads == 2:
                    replicas[changed]["replica_reached_last_own_era"] = changed == "canonical"
            return super().get(path, attributes=attributes)

    client = ChangingClient({f"{table}/@type": "chaos_replicated_table", f"{table}/@replicas": replicas})
    replica = FakeClient(
        {
            f"{log}/@tablet_state": "mounted",
            f"{tmp}/@tablet_state": "mounted",
            **bundle_quota(100, 99),
        }
    )
    # The first read observes a usable temporary log. Only the execution-time check observes the change.
    with pytest.raises(RuntimeError, match="log swap needs 2 additional tablets"):
        recreate_replication_log(client, table, "zeno", log, [[], [10], [20]], make_client=lambda _: replica)
    assert client.reads >= 2
    assert client.calls == replica.calls == []


def test_unmounted_canonical_log_is_discarded_before_the_serving_tmp():
    # A previous run died inside the attach of the canonical log, between creating its chaos replica
    # and mounting the table: the card carries a replica whose table never attached to it. Such a
    # log serves nothing and can never freeze, so retiring it the normal way blocks on the freeze --
    # and does so after retiring the temporary log, which is the one still taking writes.
    crt = "//pipeline/states"
    log = "//pipeline/states_log"
    tmp = f"{log}{TMP_SUFFIX}"
    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "data-id": {
                    "cluster_name": "zeno",
                    "replica_path": "//replica/states",
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "canonical-id": {
                    "cluster_name": "zeno",
                    "replica_path": log,
                    "content_type": "queue",
                    "state": "enabled",
                },
                "tmp-id": {
                    "cluster_name": "zeno",
                    "replica_path": tmp,
                    "content_type": "queue",
                    "state": "enabled",
                },
            },
        }
    )
    log_client = FakeClient(
        {
            f"{log}/@schema": [{"name": "key", "type": "string"}],
            f"{log}/@tablet_state": "unmounted",
            f"{tmp}/@tablet_state": "mounted",
            # Enough quota to replace the two canonical tablets with three, reusing the serving tmp.
            **bundle_quota(100, 99),
        }
    )

    recreate_replication_log(
        client,
        crt,
        "zeno",
        log,
        log_pivot_keys=[[], ["a"], ["b"]],
        make_client=lambda proxy: log_client,
        sleep=lambda seconds: None,
    )

    # The broken log is dropped outright -- no freeze, and no unmount either, it is unmounted
    # already -- and the tmp is retired only once a healthy log stands at the canonical path.
    assert [call[0] for call in log_client.calls] == [
        "remove",
        "create",
        "reshard",
        "alter_table",
        "mount",
        "freeze",
        "unmount",
        "remove",
    ]
    assert log_client.calls[0] == ("remove", log)
    assert ("freeze", log) not in log_client.calls
    assert [call for call in client.calls if call[0] == "alter_table_replica"] == [
        ("alter_table_replica", "canonical-id", {"enabled": False}),
        ("alter_table_replica", "tmp-id", {"enabled": False}),
    ]


def test_unmounted_canonical_log_without_a_tmp_brings_one_up_first():
    # The same broken canonical, but nothing else is attached. The card may not be left without a
    # sync log, and a log that never attached is not one, so the temporary log has to come up before
    # the broken one can go away.
    crt = "//pipeline/states"
    log = "//pipeline/states_log"
    tmp = f"{log}{TMP_SUFFIX}"
    client = FakeClient(
        {
            f"{crt}/@type": "chaos_replicated_table",
            f"{crt}/@replicas": {
                "data-id": {
                    "cluster_name": "zeno",
                    "replica_path": "//replica/states",
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "canonical-id": {
                    "cluster_name": "zeno",
                    "replica_path": log,
                    "content_type": "queue",
                    "state": "enabled",
                },
            },
        }
    )
    log_client = FakeClient(
        {
            f"{log}/@schema": [],
            f"{log}/@tablet_state": "unmounted",
        }
    )

    recreate_replication_log(
        client,
        crt,
        "zeno",
        log,
        log_pivot_keys=[[]],
        make_client=lambda proxy: log_client,
        sleep=lambda seconds: None,
    )

    assert [(call[0], call[1] if call[0] != "create" else call[2]) for call in log_client.calls] == [
        ("create", tmp),
        ("reshard", tmp),
        ("alter_table", tmp),
        ("mount", tmp),
        ("remove", log),
        ("create", log),
        ("reshard", log),
        ("alter_table", log),
        ("mount", log),
        ("freeze", tmp),
        ("unmount", tmp),
        ("remove", tmp),
    ]


@pytest.mark.parametrize("dry_run", [False, True])
def test_plain_table_plan_logs_growth_shrink_and_unchanged(caplog, dry_run):
    client = FakeClient(
        {
            f"//pipeline/{name}/@{attribute}": value
            for name, count in (("grow", 1), ("shrink", 5), ("same", 3))
            for attribute, value in (("type", "table"), ("tablet_count", count))
        },
        proxy="zeno",
    )
    plans = [(f"//pipeline/{name}", {"pivot_keys": [[], ["a"], ["b"]]}) for name in ("grow", "shrink", "same")]

    with caplog.at_level(logging.INFO):
        apply_reshard_plans(client, plans, dry_run=dry_run)

    assert [
        record.getMessage()
        for record in caplog.records
        if record.funcName in ("log_table_plan", "log_replication_plan")
    ] == [
        "zeno://pipeline/shrink: 5 => 3 tablets (-2, reshard, boundaries changed)",
        "zeno://pipeline/same: 3 => 3 tablets (+0, reshard, boundaries changed)",
        "zeno://pipeline/grow: 1 => 3 tablets (+2, reshard, boundaries changed)",
    ]
    if dry_run:
        assert client.calls == []
    else:
        assert [(kind, path) for kind, path, *_ in client.calls] == [
            (kind, f"//pipeline/{name}")
            for name in ("shrink", "same", "grow")
            for kind in ("unmount", "reshard", "mount")
        ]


@pytest.mark.parametrize("also_logs", [False, True])
@pytest.mark.parametrize("log_state", ["canonical", "temporary", "both"])
def test_chaos_dry_run_logs_each_cluster_without_mutations(caplog, monkeypatch, also_logs, log_state):
    table = "//pipeline/states"
    log = f"{table}_log"
    replicas = {}
    clients = {}
    for cluster, data_count, log_count in (("pythia", 2, 7), ("zeno", 8, 3)):
        attributes = {f"{table}/@tablet_count": data_count}
        replicas[f"data-{cluster}"] = {
            "cluster_name": cluster,
            "replica_path": table,
            "content_type": "data",
        }
        for suffix in ("", TMP_SUFFIX):
            if (suffix == "" and log_state == "temporary") or (suffix and log_state == "canonical"):
                continue
            path = f"{log}{suffix}"
            attributes[f"{path}/@tablet_count"] = log_count
            attributes[f"{path}/@tablet_state"] = "mounted"
            replicas[f"queue-{cluster}{suffix}"] = {
                "cluster_name": cluster,
                "replica_path": path,
                "content_type": "queue",
            }
        clients[cluster] = FakeClient(attributes, proxy=cluster)
    client = FakeClient({f"{table}/@type": "chaos_replicated_table", f"{table}/@replicas": replicas})

    def fail_timestamp():
        pytest.fail("Dry-run must not generate a replication barrier timestamp")

    monkeypatch.setattr(client, "generate_timestamp", fail_timestamp)
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(
            client,
            [(table, {"pivot_keys": [[], [1], [2], [3], [4]]})],
            also_chaos_replication_logs=also_logs,
            make_client=clients.__getitem__,
            dry_run=True,
        )

    messages = [
        record.getMessage()
        for record in caplog.records
        if record.funcName in ("log_table_plan", "log_replication_plan")
    ]
    expected = [
        "zeno://pipeline/states: 8 => 5 tablets (-3, reshard, boundaries changed)",
        "pythia://pipeline/states: 2 => 5 tablets (+3, reshard, boundaries changed)",
    ]
    if also_logs:
        for cluster, count in (("pythia", 7), ("zeno", 3)):
            if log_state == "temporary":
                expected.append(f"{cluster}:{log}: absent => 3 tablets (recreate)")
            else:
                expected.append(f"{cluster}:{log}: {count} => 3 tablets ({3 - count:+d}, recreate, boundaries changed)")
            if log_state != "canonical":
                expected.append(f"{cluster}:{log}{TMP_SUFFIX}: {count} => 0 tablets (remove temporary log)")
    assert messages == expected
    assert client.calls == []
    assert all(replica_client.calls == [] for replica_client in clients.values())


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("same_boundaries", [False, True])
def test_analyze_layout_once_and_skip_exact_matches(caplog, dry_run, same_boundaries):
    from collections import Counter

    table = "//pipeline/states"
    old = [[], [10]]
    target = old if same_boundaries else [[], [20]]

    class ReadOnceClient(FakeClient):
        def __init__(self):
            super().__init__({f"{table}/@type": "table", f"{table}/@pivot_keys": old})
            self.reads = Counter()

        def get(self, path, attributes=None):
            self.reads[path] += 1
            assert self.reads[path] == 1, f"Repeated analysis: {path}"
            assert not self.calls, f"Analysis after mutation: {path}"
            return super().get(path, attributes=attributes)

    client = ReadOnceClient()
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(client, [(table, {"pivot_keys": target})], dry_run=dry_run)

    if dry_run or same_boundaries:
        assert client.calls == []
    else:
        assert client.calls == [("unmount", table), ("reshard", table, {"pivot_keys": target}), ("mount", table)]
    assert ("already OK, boundaries unchanged" in caplog.text) == same_boundaries
    assert ("boundaries changed" in caplog.text) == (not same_boundaries)
    assert "2 => 2 tablets" in caplog.text


@pytest.mark.parametrize(
    "column_type, expected",
    [
        ("uint64", [[], [2**64 // 3], [2**65 // 3]]),
        ("int8", [[], [-43], [42]]),
    ],
)
def test_uniform_boundaries_match_native_rounding(column_type, expected):
    schema = [{"name": "hash", "type": column_type, "sort_order": "ascending"}]
    assert uniform_pivot_keys(3, schema) == expected


@pytest.mark.parametrize("dry_run", [False, True])
def test_uniform_reshard_skips_matching_boundaries(caplog, dry_run):
    table = "//pipeline/partition_states"
    client = FakeClient({f"{table}/@type": "table", f"{table}/@pivot_keys": uniform_pivot_keys(3, HASH_SCHEMA)})
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(client, [(table, {"tablet_count": 3, "uniform": True})], dry_run=dry_run)
    assert client.calls == []
    assert "already OK" in caplog.text


@pytest.mark.parametrize("compact", [False, True])
def test_computation_counts_include_shared_tablets_and_first_computation(caplog, compact):
    table = "//pipeline/states"
    schema = [
        {
            "name": "deduplication_message_key" if compact else "computation_id",
            "type": "string",
            "sort_order": "ascending",
        }
    ]
    client = FakeClient({f"{table}/@type": "table", f"{table}/@schema": schema, f"{table}/@pivot_keys": [[]]})
    request = plan_computation_key_table(["a", "b"], {}, table, 2, compact_key=compact)
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(client, [request], dry_run=True)
    assert "1 => 4 tablets" in caplog.text
    assert "computation_id='a': 1 => 2 tablets" in caplog.text
    assert "computation_id='b': 1 => 2 tablets" in caplog.text
    assert client.calls == []


@pytest.mark.parametrize(
    "computations, min_tablet_count, expected_per_computation",
    [
        (["a"], 30, 30),
        (["a", "b"], 30, 15),
        (["a", "b"], 15, 10),
        (["a", "b"], 31, 16),
    ],
)
def test_minimum_is_distributed_equally_between_computations(
    computations,
    min_tablet_count,
    expected_per_computation,
):
    request = plan_computation_key_table(
        computations,
        {},
        "//pipeline/states",
        tablet_count=10,
        min_tablet_count=min_tablet_count,
    )
    pivots = request.parameters["pivot_keys"]

    assert len(pivots) == expected_per_computation * len(computations)
    assert computation_tablet_counts(pivots, computations) == {
        computation: expected_per_computation for computation in computations
    }


@pytest.mark.parametrize("tablet_count", [0, -1])
@pytest.mark.parametrize("source_keys", [{}, {"a": [[0], [1]]}])
def test_computation_key_table_rejects_non_positive_tablet_count(tablet_count, source_keys):
    with pytest.raises(ValueError, match="Tablet count must be positive"):
        plan_computation_key_table(["a"], source_keys, "//pipeline/states", tablet_count)


def test_compact_hash_pivots_exactly_match_the_effective_tablet_count():
    from yt.yt.flow.tools.reshard_flow_tables.lib import plan_compact_input_table

    request = plan_compact_input_table(["Reducer"], "//pipeline", tablet_count=10, min_tablet_count=30)
    pivots = request.parameters["pivot_keys"]

    assert len(pivots) == 30
    assert pivots[0] == []
    assert pivots[1] == build_compact_input_message_pivot_key("Reducer", 2**64 // 30)
    assert pivots[-1] == build_compact_input_message_pivot_key("Reducer", 2**64 * 29 // 30)


def test_pipeline_plan_reads_the_table_minimum():
    table = "//pipeline/compact_input_messages"
    client = FakeClient(
        {
            f"{table}/@type": "table",
            f"{table}/@tablet_balancer_config": {"min_tablet_count": 30},
        }
    )
    client.get_pipeline_spec = lambda path: {
        "spec": {
            "computations": {
                "Reducer": {
                    "input_stream_ids": ["input"],
                    "output_stream_ids": [],
                    "timer_streams": [],
                    "source_streams": [],
                    "group_by_schema": [{"type": "uint64"}],
                }
            }
        }
    }
    client.get_flow_view = lambda path, view, cache: {}
    args = SimpleNamespace(
        pipeline_path="//pipeline",
        tablet_count=10,
        table="compact_input_messages",
    )

    [request] = plan_pipeline_tables(client, args)

    assert len(request.parameters["pivot_keys"]) == 30


@pytest.mark.parametrize(
    "min_tablet_count, expected_tablet_count",
    [(30, 30), (15, 20), (31, 32)],
)
def test_partition_table_rounds_the_minimum_up_to_equal_computation_widths(
    min_tablet_count,
    expected_tablet_count,
):
    _, parameters = plan_partition_table(
        ["a", "b"],
        "//pipeline/partition_states",
        tablet_count=10,
        min_tablet_count=min_tablet_count,
    )

    assert parameters["tablet_count"] == expected_tablet_count


@pytest.mark.parametrize("tablet_count", [0, -1])
def test_partition_table_rejects_non_positive_tablet_count(tablet_count):
    with pytest.raises(ValueError, match="Tablet count must be positive"):
        plan_partition_table(["a"], "//pipeline/partition_states", tablet_count)


def test_source_key_pivots_do_not_create_an_extra_tablet():
    source_keys = {"source": [[index] for index in range(35)]}
    request = plan_computation_key_table(
        ["source"],
        source_keys,
        "//pipeline/states",
        tablet_count=10,
    )

    assert len(request.parameters["pivot_keys"]) == 10


def test_source_key_table_rejects_an_unreachable_minimum():
    with pytest.raises(ValueError, match="without splitting rows of a source key"):
        plan_computation_key_table(
            ["source"],
            {"source": [[0], [1], [2]]},
            "//pipeline/states",
            tablet_count=10,
            min_tablet_count=30,
        )


def test_hash_computation_absorbs_source_key_minimum_shortfall():
    computations = ["source", "worker"]
    request = plan_computation_key_table(
        computations,
        {"source": [[0], [1], [2]]},
        "//pipeline/states",
        tablet_count=10,
        min_tablet_count=30,
    )
    pivots = request.parameters["pivot_keys"]

    assert len(pivots) == 30
    assert computation_tablet_counts(pivots, computations) == {"source": 3, "worker": 27}


def test_binary_compact_pivot_keys_are_counted(caplog):
    from yt.yt.flow.tools.reshard_flow_tables.lib import plan_compact_input_table

    table = "//pipeline/compact_input_messages"
    schema = [{"name": "deduplication_message_key", "type": "string", "sort_order": "ascending"}]
    previous = [[], build_compact_input_message_pivot_key("a", 2**63), build_compact_input_message_pivot_key("b")]
    client = FakeClient(
        {f"{table}/@type": "table", f"{table}/@schema": schema, f"{table}/@pivot_keys": read_back(previous)}
    )
    request = plan_compact_input_table(["a", "b"], "//pipeline", 2)
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(client, [request], dry_run=True)
    assert "3 => 4 tablets" in caplog.text
    assert "computation_id='a': 2 => 2 tablets" in caplog.text
    assert "computation_id='b': 1 => 2 tablets" in caplog.text
    assert client.calls == []


def test_removed_computation_reports_remaining_shared_shard(caplog):
    table = "//pipeline/states"
    schema = [{"name": "computation_id", "type": "string", "sort_order": "ascending"}]
    client = FakeClient(
        {
            f"{table}/@type": "table",
            f"{table}/@schema": schema,
            f"{table}/@pivot_keys": [[], ["a", [1]], ["old"], ["old", [1]]],
        }
    )
    request = ReshardRequest(table, {"pivot_keys": [[]]}, ("a",))
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(client, [request], dry_run=True)
    assert "computation_id='a': 2 => 1 tablets" in caplog.text
    assert "computation_id='old': 2 => 1 tablets" in caplog.text


@pytest.mark.parametrize("name", ["compact_input_messages", "partition_states"])
@pytest.mark.parametrize("width, log_count", [(60, 7500), (80, 10000), (100, 10000)])
def test_chaos_log_width_is_based_on_the_uncapped_request(caplog, name, width, log_count):
    from yt.yt.flow.tools.reshard_flow_tables.lib import uniform_uint64_pivot_keys

    computations = [f"comp_{i:03d}" for i in range(250)]
    table = f"//pipeline/{name}"
    log = f"{table}_log"
    if name == "compact_input_messages":
        request = plan_computation_key_table(computations, {}, table, width, compact_key=True)
        existing_log = plan_computation_key_table(
            computations, {}, log, log_count // len(computations), compact_key=True
        )
        log_pivots = existing_log.parameters["pivot_keys"]
    else:
        request = plan_partition_table(computations, table, width)
        log_pivots = uniform_uint64_pivot_keys(log_count)

    client = FakeClient(
        {
            f"{table}/@type": "chaos_replicated_table",
            f"{table}/@replicas": {
                "data": {"cluster_name": "zeno", "replica_path": table, "content_type": "data"},
                "queue": {"cluster_name": "zeno", "replica_path": log, "content_type": "queue"},
            },
        }
    )
    replica = FakeClient({f"{log}/@pivot_keys": log_pivots, f"{log}/@tablet_state": "mounted"}, proxy="zeno")
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(client, [request], also_chaos_replication_logs=True, make_client=lambda _: replica)

    assert f"{table}: 1 => 10000 tablets" in caplog.text
    assert f"{log}: {log_count} => {log_count} tablets (+0, already OK" in caplog.text
    assert client.calls == []
    assert [call[:2] for call in replica.calls] == [("unmount", table), ("reshard", table), ("mount", table)]


@pytest.mark.parametrize("dry_run", [False, True])
def test_matching_chaos_logs_are_not_recreated(caplog, dry_run):
    from collections import Counter

    table, log = "//pipeline/states", "//pipeline/states_log"
    client = FakeClient(
        {
            f"{table}/@type": "chaos_replicated_table",
            f"{table}/@replicas": {
                "data": {"cluster_name": "zeno", "replica_path": table, "content_type": "data"},
                "queue": {"cluster_name": "zeno", "replica_path": log, "content_type": "queue"},
            },
        }
    )

    class ReadOnceClient(FakeClient):
        def __init__(self):
            super().__init__(
                {
                    f"{table}/@pivot_keys": [[], [10]],
                    f"{log}/@pivot_keys": [[]],
                    f"{log}/@tablet_state": "mounted",
                    f"{log}/@schema": HASH_SCHEMA,
                },
                proxy="zeno",
            )
            self.reads = Counter()

        def get(self, path, attributes=None):
            self.reads[path] += 1
            if not path.endswith(("/@replicas", "/@tablet_state")):
                assert self.reads[path] == 1, path
            return super().get(path, attributes=attributes)

    replica = ReadOnceClient()
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(
            client,
            [(table, {"pivot_keys": [[], [10]]})],
            also_chaos_replication_logs=True,
            make_client=lambda cluster: replica,
            dry_run=dry_run,
        )
    assert client.calls == replica.calls == []
    assert caplog.text.count("already OK") == 2


@pytest.mark.parametrize("target_key, unchanged", [(b"a", True), ("b", False)])
def test_boundary_comparison_normalizes_string_encoding(caplog, target_key, unchanged):
    table = "//pipeline/states"
    client = FakeClient({f"{table}/@type": "table", f"{table}/@pivot_keys": [[], ["a"]]})
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(client, [(table, {"pivot_keys": [[], [target_key]]})])
    assert (client.calls == []) == unchanged


def test_boundary_comparison_preserves_signedness():
    from yt.wrapper import yson

    table = "//pipeline/states"
    client = FakeClient({f"{table}/@type": "table", f"{table}/@pivot_keys": [[], [1]]})
    apply_reshard_plans(client, [(table, {"pivot_keys": [[], [yson.YsonUint64(1)]]})])
    assert len(client.calls) == 3


@pytest.mark.parametrize("nan_boundary", [False, True], ids=["zero", "nan"])
def test_equivalent_double_boundaries_do_not_trigger_reshard(nan_boundary):
    table = "//pipeline/states"
    (nan,) = struct.unpack(">d", bytes.fromhex("7ff8000000000042"))
    if nan_boundary:
        values = [1.0, nan, float("nan"), float("nan")]
        installed_value = float("nan")
    else:
        values = [-1.0, 0.0, nan, -2.0, -0.0, float("nan"), float("nan"), float("nan")]
        installed_value = -0.0
    keys = [["queue", value] for value in values]
    keys = read_back(keys)
    request = plan_computation_key_table(["a"], {"a": keys}, table, tablet_count=2)
    pivots = request.parameters["pivot_keys"]
    original = yson.dumps(pivots, yson_format="binary")
    installed = yson.loads(yson.dumps([[], ["a", ["queue", installed_value]]], yson_format="text"))
    assert original != yson.dumps(installed, yson_format="binary")
    client = FakeClient({f"{table}/@type": "table", f"{table}/@pivot_keys": installed})

    apply_reshard_plans(client, [request])

    assert client.calls == []
    assert yson.dumps(pivots, yson_format="binary") == original


@pytest.mark.parametrize("dry_run", [False, True])
def test_matching_canonical_log_only_retires_temporary_log(caplog, dry_run):
    table, log = "//pipeline/states", "//pipeline/states_log"
    tmp = f"{log}{TMP_SUFFIX}"
    client = FakeClient(
        {
            f"{table}/@type": "chaos_replicated_table",
            f"{table}/@replicas": {
                "data": {
                    "cluster_name": "zeno",
                    "replica_path": table,
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "queue": {"cluster_name": "zeno", "replica_path": log, "content_type": "queue", "state": "enabled"},
                "tmp": {"cluster_name": "zeno", "replica_path": tmp, "content_type": "queue", "state": "enabled"},
            },
        }
    )
    replica = FakeClient(
        {
            f"{table}/@pivot_keys": [[], [10]],
            f"{log}/@pivot_keys": [[]],
            f"{log}/@tablet_state": "mounted",
            f"{log}/@schema": HASH_SCHEMA,
            f"{tmp}/@tablet_state": "frozen",
        },
        proxy="zeno",
    )
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(
            client,
            [(table, {"pivot_keys": [[], [10]]})],
            also_chaos_replication_logs=True,
            make_client=lambda cluster: replica,
            dry_run=dry_run,
        )
    if dry_run:
        assert client.calls == replica.calls == []
    else:
        assert replica.calls == [("freeze", tmp), ("unmount", tmp), ("remove", tmp)]
        assert client.calls == [("alter_table_replica", "tmp", {"enabled": False}), ("remove", "#tmp")]
    assert caplog.text.count("already OK") == 2


def test_chaos_execution_does_not_repeat_layout_analysis():
    from collections import Counter

    table, log = "//pipeline/states", "//pipeline/states_log"
    clients = []

    class StrictClient(FakeClient):
        def __init__(self, attributes):
            super().__init__(attributes)
            self.reads = Counter()
            clients.append(self)

        def get(self, path, attributes=None):
            executing = any(client.calls for client in clients)
            if executing:
                # The marker is not layout analysis: it is read back right before it is written, so
                # that the record of a swap that has finished meanwhile is not raised from the dead.
                allowed = ("/@replicas", "/@tablet_state", "/@flow_reshard_swapped_replicas")
                assert path.endswith(allowed), f"Repeated layout analysis: {path}"
            else:
                self.reads[path] += 1
                if not path.endswith(("/@replicas", "/@tablet_state")):
                    assert self.reads[path] == 1, f"Repeated planning read: {path}"
            return super().get(path, attributes=attributes)

    client = StrictClient(
        {
            f"{table}/@type": "chaos_replicated_table",
            f"{table}/@replicas": {
                "data": {
                    "cluster_name": "zeno",
                    "replica_path": table,
                    "content_type": "data",
                    "replication_lag_timestamp": 10**18,
                },
                "queue": {"cluster_name": "zeno", "replica_path": log, "content_type": "queue", "state": "enabled"},
            },
        }
    )
    replica = StrictClient(
        {
            f"{table}/@pivot_keys": [[]],
            f"{log}/@pivot_keys": [[], [15]],
            f"{log}/@tablet_state": "mounted",
            f"{log}/@schema": HASH_SCHEMA,
        }
    )
    target = [[], [10], [20], [30]]
    apply_reshard_plans(
        client, [(table, {"pivot_keys": target})], also_chaos_replication_logs=True, make_client=lambda cluster: replica
    )
    assert replica.calls[:3] == [("unmount", table), ("reshard", table, {"pivot_keys": target}), ("mount", table)]
    assert [call[2] for call in replica.calls if call[0] == "create"] == [f"{log}{TMP_SUFFIX}", log]


@pytest.mark.parametrize("with_temporary", [False, True])
@pytest.mark.parametrize("failure", ["frozen", "disabled", "unconfirmed", "changed_after_plan"])
def test_exact_log_boundaries_do_not_hide_unhealthy_canonical(caplog, with_temporary, failure):
    from yt.yt.flow.tools.reshard_flow_tables.lib import prepare_replication_log, execute_replication_log

    table, log = "//pipeline/states", "//pipeline/states_log"
    tmp = f"{log}{TMP_SUFFIX}"
    replicas = {
        "data": {
            "cluster_name": "zeno",
            "replica_path": table,
            "content_type": "data",
            "replication_lag_timestamp": 10**18,
        },
        "queue": {
            "cluster_name": "zeno",
            "replica_path": log,
            "content_type": "queue",
            "state": "disabled" if failure == "disabled" else "enabled",
            "replica_reached_last_own_era": failure != "unconfirmed",
        },
    }
    attributes = {
        f"{log}/@schema": HASH_SCHEMA,
        f"{log}/@pivot_keys": [[]],
        f"{log}/@tablet_state": "frozen" if failure == "frozen" else "mounted",
    }
    if with_temporary:
        replicas["tmp"] = {"cluster_name": "zeno", "replica_path": tmp, "content_type": "queue"}
        attributes[f"{tmp}/@tablet_state"] = "mounted"
    client, replica = FakeClient(
        {f"{table}/@type": "chaos_replicated_table", f"{table}/@replicas": replicas}
    ), FakeClient(attributes)
    plan = prepare_replication_log(client, table, "zeno", log, [[]], make_client=lambda cluster: replica)
    if failure == "changed_after_plan":
        replica.attributes[f"{log}/@tablet_state"] = "frozen"
    with caplog.at_level(logging.INFO):
        execute_replication_log(plan, sleep=lambda seconds: None)
    canonical_mount = replica.calls.index(("mount", log))
    temporary_freeze = replica.calls.index(("freeze", tmp))
    assert canonical_mount < temporary_freeze
    assert ("create", "replication_log_table", log, {"dynamic": True, "schema": HASH_SCHEMA}) in replica.calls
    assert replica.attributes[f"{log}/@tablet_state"] == "mounted"
    assert "not ready; recovering" in caplog.text


def test_temporary_only_log_reports_per_computation_creation_and_removal(caplog):
    table, log = "//pipeline/states", "//pipeline/states_log"
    tmp = f"{log}{TMP_SUFFIX}"
    client = FakeClient(
        {
            f"{table}/@type": "chaos_replicated_table",
            f"{table}/@replicas": {
                "tmp": {"cluster_name": "zeno", "replica_path": tmp, "content_type": "queue"},
            },
        }
    )
    schema = [{"name": "computation_id", "type": "string", "sort_order": "ascending"}]
    replica = FakeClient(
        {f"{tmp}/@tablet_state": "mounted", f"{tmp}/@schema": schema, f"{tmp}/@pivot_keys": [[], ["a", [1]], ["b"]]},
        proxy="zeno",
    )
    request = ReshardRequest(table, {"pivot_keys": [[], ["a", [1]], ["b"], ["b", [1]]]}, ("a", "b"))
    with caplog.at_level(logging.INFO):
        apply_reshard_plans(
            client, [request], also_chaos_replication_logs=True, make_client=lambda cluster: replica, dry_run=True
        )
    assert "zeno://pipeline/states_log: computation_id='a': 0 => 1 tablets" in caplog.text
    assert "zeno://pipeline/states_log: computation_id='b': 0 => 1 tablets" in caplog.text
    assert "zeno://pipeline/states_log.reshard_tmp: computation_id='a': 2 => 0 tablets" in caplog.text
    assert "zeno://pipeline/states_log.reshard_tmp: computation_id='b': 1 => 0 tablets" in caplog.text
    assert client.calls == replica.calls == []


@pytest.mark.parametrize("flags, applies", [([], False), (["--commit"], True), (["--dry-run"], False)])
def test_cli_defaults_to_dry_run(caplog, monkeypatch, flags, applies):
    client = FakeClient({"//pipeline/states/@type": "table", "//pipeline/states/@tablet_count": 3})
    monkeypatch.setattr(yt, "YtClient", lambda **kwargs: client)
    monkeypatch.setattr(
        sys, "argv", ["reshard_flow_tables", "--external-table", "//pipeline/states", "--tablet-count", "5"] + flags
    )
    with caplog.at_level(logging.INFO):
        reshard_tables(get_args())
    assert bool(client.calls) == applies
    assert "//pipeline/states: 3 => 5 tablets" in caplog.text
    assert ("Dry run: no tables will be modified" in caplog.text) == (not applies)
    assert "Running without --commit" not in caplog.text


@pytest.mark.parametrize("target", [["--pipeline-path", "//pipeline"], ["--external-table", "//table"]])
@pytest.mark.parametrize("tablet_count", ["0", "-1"])
def test_cli_rejects_non_positive_tablet_count(monkeypatch, capsys, target, tablet_count):
    monkeypatch.setattr(sys, "argv", ["reshard_flow_tables", *target, "--tablet-count", tablet_count, "--commit"])

    with pytest.raises(SystemExit) as error:
        get_args()

    assert error.value.code == 2
    assert "--tablet-count must be positive" in capsys.readouterr().err


def test_cli_commit_and_dry_run_are_mutually_exclusive(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["reshard_flow_tables", "--external-table", "//table", "--commit", "--dry-run"])
    with pytest.raises(SystemExit) as error:
        get_args()
    assert error.value.code == 2


@pytest.mark.parametrize(
    "flags", [["--reshard-leases", "--no-reshard-leases"], ["--no-reshard-leases", "--reshard-leases"]]
)
def test_cli_leases_overrides_are_mutually_exclusive(monkeypatch, capsys, flags):
    monkeypatch.setattr(sys, "argv", ["reshard_flow_tables", "--pipeline-path", "//pipeline", *flags])
    with pytest.raises(SystemExit) as error:
        get_args()
    assert error.value.code == 2
    assert "not allowed with argument" in capsys.readouterr().err


@pytest.mark.parametrize("option", ["--spec-file", "--flow-view-file"])
@pytest.mark.parametrize("target", [["--pipeline-path", "//pipeline"], ["--external-table", "//table"]])
def test_cli_rejects_single_file(monkeypatch, capsys, option, target):
    monkeypatch.setattr(sys, "argv", ["reshard_flow_tables", *target, option, "input.yson", "--commit"])
    with pytest.raises(SystemExit) as error:
        get_args()
    assert error.value.code == 2
    assert "--spec-file and --flow-view-file must be provided together" in capsys.readouterr().err


def test_cli_files_require_pipeline_path(monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "reshard_flow_tables",
            "--external-table",
            "//table",
            "--spec-file",
            "spec.yson",
            "--flow-view-file",
            "view.yson",
        ],
    )
    with pytest.raises(SystemExit) as error:
        get_args()
    assert error.value.code == 2
    assert "--spec-file and --flow-view-file require --pipeline-path" in capsys.readouterr().err


def test_empty_spec_still_plans_external_table(tmp_path, monkeypatch, caplog):
    path = tmp_path / "spec.yson"
    path.write_bytes(b"{spec={};dynamic_spec={}}")
    view_path = tmp_path / "view.yson"
    view_path.write_bytes(b"{state={execution_spec={layout={partitions={}}}}}")
    client = FakeClient({"//external/@type": "table", "//external/@tablet_count": 3})
    monkeypatch.setattr(yt, "YtClient", lambda **kwargs: client)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "reshard_flow_tables",
            "--pipeline-path",
            "//pipeline",
            "--spec-file",
            str(path),
            "--flow-view-file",
            str(view_path),
            "--external-table",
            "//external",
            "--tablet-count",
            "5",
        ],
    )
    with caplog.at_level(logging.INFO):
        reshard_tables(get_args())
    assert "//external: 3 => 5 tablets" in caplog.text
    assert client.calls == []
