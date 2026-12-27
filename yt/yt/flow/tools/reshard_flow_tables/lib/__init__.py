import argparse
import functools
import json
import logging
import math
import sys
import time

from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field, replace
from itertools import groupby
from typing import Callable

import yt.wrapper as yt
from yt.wrapper import yson
from yt.wrapper.default_config import get_default_config, update_config_from_env

from yt.ypath.rich import RichYPath

MAX_TABLET_COUNT = 10_000

EPILOG = """The plan reports old and new tablet counts for each physical table. Tables with
identical pivot keys are left untouched, even without --dry-run. Tables keyed by
computation_id also report how many tablets intersect each computation's key range;
a shared tablet counts toward every computation it covers. Compact input keys are
handled in the same way.

Each physical table is limited to 10,000 tablets. Growth is also limited by the
remaining tablet quota of its bundle, accounting for earlier changes in this plan.
The tool skips a plain table if the limits prevent it from reaching its configured
minimum. When resharding a Chaos table, it ignores the minimum on individual data
replicas. Planning fails if a replication log swap lacks space for both logs.

By default, only show the plan without modifying tables. Pass --commit to apply
changes, or --dry-run to explicitly request a preview.

Examples:

{0} --proxy zeno \\
    --pipeline-path //path/on/zeno --commit

# Preview the same changes without modifying tables:
{0} --proxy zeno \\
    --pipeline-path //path/on/zeno \\
    --dry-run

# Everything at once: the pipeline tables (data replicas + replication logs) plus the
# replication logs of external state tables:
{0} --proxy pythia \\
    --pipeline-path //home/project/pipeline \\
    --also-chaos-replication-logs \\
    --external-table //home/project/profiles \\
    --external-table //home/project/counters --commit
""".format(sys.argv[0])


def get_args():
    parser = argparse.ArgumentParser(formatter_class=argparse.RawDescriptionHelpFormatter, epilog=EPILOG)

    parser.add_argument("--proxy", type=str, required=False, default=None, help="YT proxy")
    parser.add_argument("--pipeline-path", type=str, required=False, default=None, help="path to the flow pipeline")
    parser.add_argument(
        "--spec-file",
        metavar="FILE",
        help="read a local static pipeline spec (YSON, or JSON with a .json suffix)."
        " Accepts the spec itself or a document with a spec field."
        " Requires --flow-view-file and --pipeline-path; no controller calls are made",
    )
    parser.add_argument(
        "--flow-view-file",
        metavar="FILE",
        help="read source keys from a saved full Flow View in YSON,"
        " at /state/execution_spec/layout/partitions. Requires --spec-file and --pipeline-path;"
        " no controller calls are made."
        " JSON is not supported because it can lose source key types. Table attributes are still read from YT",
    )
    parser.add_argument(
        "--tablet-count",
        type=int,
        required=False,
        default=10,
        help="base tablets per computation for pipeline tables (per key visitor stream for key_visitor_states;"
        " frontier_deduplication_ranges requests one per computation before limits apply);"
        " the total tablet count for an --external-table (which has no computations). Raised when needed"
        " to honor a plain table's tablet_balancer_config.min_tablet_count",
    )
    parser.add_argument(
        "--table",
        choices=[
            "input_messages",
            "compact_input_messages",
            "compact_output_messages",
            "compact_partition_output_messages",
            "timers",
            "timer_pages",
            "timer_page_meta",
            "states",
            "partition_states",
            "partition_transactions",
            "leases",
            "key_visitor_states",
            "frontier_deduplication",
            "frontier_deduplication_ranges",
        ],
        default=None,
        help="table to reshard",
    )
    parser.add_argument(
        "--also-chaos-replication-logs",
        action="store_true",
        help="also recreate the chaos replication log replicas at about half the requested width of the data"
        " replica: freeze the log (further writes are rejected, but data replicas keep pulling),"
        " wait until every data replica has applied it, then drop and recreate it with the same"
        " attributes and re-attach it to the replication card. Writers see retryable commit errors"
        " for the duration of the swap; the pipeline does not have to be paused",
    )
    leases = parser.add_mutually_exclusive_group()
    leases.add_argument(
        "--reshard-leases",
        action="store_true",
        default=None,
        help="plan pipeline leases at full width without checking for rows. By default, empty leases use"
        " one tablet (or the configured minimum); --table leases also forces full width",
    )
    leases.add_argument(
        "--no-reshard-leases",
        dest="reshard_leases",
        action="store_false",
        help="skip pipeline leases entirely, even with --table leases",
    )
    parser.add_argument(
        "--external-table",
        action="append",
        default=[],
        metavar="PATH",
        help="also reshard this table outside the pipeline directory (e.g. a user state table),"
        " to --tablet-count tablets, uniformly over its leading hash key column; repeatable."
        " Handled exactly like a pipeline data table: a plain dynamic table is resharded in"
        " place, a chaos table's data replicas are resharded, and with"
        " --also-chaos-replication-logs its replication log is recreated too",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--commit",
        action="store_true",
        help="apply the planned changes",
    )
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="show tablet count changes for each physical table and selected replication log without modifying tables (default)",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="enable debug output")

    args = parser.parse_args()

    if args.tablet_count <= 0:
        parser.error("--tablet-count must be positive")

    if (args.spec_file is None) != (args.flow_view_file is None):
        parser.error("--spec-file and --flow-view-file must be provided together")
    if args.spec_file is not None and args.pipeline_path is None:
        parser.error("--spec-file and --flow-view-file require --pipeline-path")

    if args.pipeline_path is None and not args.external_table:
        parser.error("at least one of --pipeline-path and --external-table is required")

    def parse_rich_path(raw):
        path, path_attributes = RichYPath().parse(raw)
        if cluster := path_attributes.get("cluster"):
            assert args.proxy is None or args.proxy == cluster, "conflicting clusters in path attributes"
            args.proxy = cluster
        return path

    if args.pipeline_path is not None:
        args.pipeline_path = parse_rich_path(args.pipeline_path)
    args.external_table = [parse_rich_path(raw) for raw in args.external_table]

    return args


def build_compact_input_message_pivot_key(computation_id, key_hash=None):
    result = computation_id.encode("utf-8") + b"\0"
    if key_hash is not None:
        result += key_hash.to_bytes(8, "big")
    return [yson.YsonString(result)]


def key_sort_value(key):
    """Sort value ordering key tuples the way YT orders composite key values (see
    composite_compare.cpp): lexicographically, where a shorter prefix sorts first and columns of
    different types compare by the EValueType order - Int64 < Uint64 < Double < Boolean < String.
    Plain sorted() fails on this: a pipeline mid-release holds keys of both the old and the new
    layout at once, and int meets str at the same position."""

    def column_sort_value(column):
        if isinstance(column, (bool, yson.YsonBoolean)):
            return (3, column)
        if isinstance(column, yson.YsonUint64):
            return (1, column)
        if isinstance(column, int):
            return (0, column)
        if isinstance(column, float):
            return (2, 1, 0) if math.isnan(column) else (2, 0, column)
        # A non-UTF-8 string column arrives as a YsonStringProxy, so unwrap every string kind
        # through get_bytes.
        if isinstance(column, (str, bytes, yson.YsonStringProxy)):
            return (4, yson.get_bytes(column))
        raise TypeError(f"Unsupported key column type: {type(column)}")

    return [column_sort_value(column) for column in key]


def uniform_uint64_pivot_keys(tablet_count):
    """Explicit uniform pivots over a leading uint64 (hash) key column: reshard-by-count is
    rejected for replication logs, they demand pivot keys."""
    step = 2**64 // tablet_count
    return [[]] + [[yson.YsonUint64(i)] for i in range(step, 2**64 - step + 1, step)][: tablet_count - 1]


def _make_client_config():
    # Sync tablet operations (unmount/reshard/mount/freeze) poll for tablet readiness with a 60 s
    # default; under live pipeline load freezing or unmounting a hot table takes longer. Raise the
    # default before applying the environment, so an operator can still override it (along with
    # any other client setting) via YT_CONFIG_PATCHES.
    config = get_default_config()
    config["tablets_ready_timeout"] = 30 * 60 * 1000
    update_config_from_env(config)
    return config


@functools.lru_cache
def _replica_cluster_client(proxy):
    return yt.YtClient(proxy=proxy, config=_make_client_config())


def get_reshard_targets(client, table, make_client=None, warn_logs=True):
    """A chaos pipeline stores its internal tables as chaos_replicated_table nodes, which own no
    tablets — the physical tables are the replicas. Returns the (client, path) pairs to reshard:
    the table itself for a plain dynamic table, or every data replica on its own cluster for a CRT.
    Replication log replicas are skipped: a written-to replication log cannot be
    resharded in place — it has to be recreated and re-attached to the CRT (see
    recreate_replication_log / --also-chaos-replication-logs)."""
    make_client = make_client or _replica_cluster_client
    if client.get(f"{table}/@type") != "chaos_replicated_table":
        return [(client, table)]
    targets = []
    for replica in client.get(f"{table}/@replicas").values():
        if replica["content_type"] != "data":
            if warn_logs:
                logging.warning(
                    f"Skipping {replica['content_type']} replica"
                    f" {replica['cluster_name']}:{replica['replica_path']} of {table}: a written-to"
                    f" replication log cannot be resharded in place; rerun with"
                    f" --also-chaos-replication-logs to recreate it"
                )
            continue
        targets.append((make_client(str(replica["cluster_name"])), str(replica["replica_path"])))
    return targets


def get_replication_log_replicas(client, table):
    """(replica_id, replica_attributes) pairs of the replication log replicas of a CRT (their
    chaos replica has content_type=queue); empty for a plain dynamic table."""
    if client.get(f"{table}/@type") != "chaos_replicated_table":
        return []
    return [
        (replica_id, replica)
        for replica_id, replica in client.get(f"{table}/@replicas").items()
        if replica["content_type"] == "queue"
    ]


def wait_until(predicate, description, timeout=600.0, period=2.0, sleep=time.sleep):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for {description}")
        sleep(period)


def data_replicas_past_barrier(client, table, barrier_timestamp):
    replicas = client.get(f"{table}/@replicas").values()
    # The upper 34 bits of a YT timestamp are unix seconds — report the lag humanly.
    lagging = {
        str(r["cluster_name"]): (barrier_timestamp >> 30) - (r.get("replication_lag_timestamp", 0) >> 30)
        for r in replicas
        if r["content_type"] == "data" and r.get("replication_lag_timestamp", 0) < barrier_timestamp
    }
    if not lagging:
        return True
    behind = ", ".join(f"{cluster} {seconds}s behind" for cluster, seconds in lagging.items())
    logging.info(f"Waiting for data replicas of {table} to reach the barrier: {behind}")
    return False


# Attributes carried over to the recreated replication log verbatim (when present).
COPIED_LOG_ATTRIBUTES = [
    "account",
    "tablet_cell_bundle",
    "primary_medium",
    "media",
    "compression_codec",
    "erasure_codec",
    "hunk_erasure_codec",
    "optimize_for",
    "in_memory_mode",
    "mount_config",
    "tablet_balancer_config",
]


# The temporary log a swap goes through lives beside the canonical one, at its path plus this
# suffix. Telling a leftover of a crashed run from a real log is the whole basis of resuming, so
# the suffix is one constant rather than a literal repeated at each site.
TMP_SUFFIX = ".reshard_tmp"


# Mode and tracker flag of the replica a swap is replacing, kept on the replicated table for the
# duration of the swap, keyed by cluster and log path. The newborn log is deliberately sync and
# untracked, so once the canonical replica is gone there is nowhere else to read the owner's
# settings from.
SWAPPED_REPLICAS_ATTRIBUTE = "flow_reshard_swapped_replicas"


def swapped_replica_key(cluster, path):
    """Key of one replication log in the marker map on the replicated table."""
    # yt_sync gives a chaos table a log per replica cluster, all at the same path, so the path alone
    # would let the record of one log speak for another. A record of an older version, keyed by the
    # path alone, names no cluster and so matches nothing here: it is ignored and left where it is.
    return f"{cluster}:{path}"


@dataclass
class LogSwapQuota:
    bundle: str
    remaining: int
    canonical: int
    temporary: int

    def check(self, plan, reuse_temporary):
        target = len(plan.pivots)
        if reuse_temporary:
            # Recovery keeps the serving temporary log until the canonical one is back.
            peak = target - self.canonical
        else:
            # A fresh temporary log coexists first with the old canonical log, then with the new one.
            peak = max(target - self.temporary, 2 * target - self.canonical - self.temporary)
        if peak > self.remaining:
            raise RuntimeError(
                f"Cannot recreate {plan.cluster}:{plan.path}: log swap needs {peak} additional tablets,"
                f" bundle {self.bundle} has {self.remaining} available. Rerun to refresh the plan."
            )


@dataclass
class ReplicationLogPlan:
    client: object
    table: str
    cluster: str
    path: str
    log_client: object
    pivots: list
    attached: dict
    canonical_ready: bool
    temporary_ready: bool
    previous_replica: dict
    previous_replica_stored: bool
    states: dict
    attributes: dict
    canonical: "TableReshardPlan | None"
    temporary: "TableReshardPlan | None"
    quota: LogSwapQuota | None = None

    @functools.cached_property
    def canonical_unchanged(self):
        return self.canonical_ready and self.canonical.unchanged

    @functools.cached_property
    def unchanged(self):
        return self.canonical_unchanged and self.temporary is None and f"{self.path}{TMP_SUFFIX}" not in self.attached


def prepare_replication_log(
    client, table, log_cluster, log_path, log_pivot_keys, make_client=None, replicas=None, computation_ids=()
):
    log_client = (make_client or _replica_cluster_client)(log_cluster)
    if len(log_pivot_keys) > MAX_TABLET_COUNT:
        log_pivot_keys = sample_pivots(log_pivot_keys, MAX_TABLET_COUNT)
    tmp_path = f"{log_path}{TMP_SUFFIX}"
    if replicas is None:
        replicas = dict(get_replication_log_replicas(client, table))
    attached = {
        str(replica["replica_path"]): replica_id
        for replica_id, replica in replicas.items()
        if replica["content_type"] == "queue"
        and str(replica["cluster_name"]) == log_cluster
        and str(replica["replica_path"]) in (log_path, tmp_path)
    }
    if not attached:
        raise RuntimeError(f"replication log {log_cluster}:{log_path} of {table} has no attached replica to recreate")
    states = {}
    layouts = {}
    for path in (log_path, tmp_path):
        states[path] = log_client.get(f"{path}/@tablet_state") if log_client.exists(f"{path}/@tablet_state") else None
        if states[path] is not None:
            layouts[path] = read_layout(log_client, path)
    canonical_replica_id = attached.get(log_path)
    canonical_replica = dict(replicas.get(canonical_replica_id, {}))
    # The reshard changes the tablet layout and nothing else, so whatever the owner set on the
    # replica is read here and put back once the swap is over (see #execute_replication_log). A
    # marker left by an interrupted run outranks the live replica: what it carries then is the
    # newborn's sync and untracked, not the owner's choice.
    swapped_path = f"{table}/@{SWAPPED_REPLICAS_ATTRIBUTE}"
    swapped = client.get(swapped_path) if client.exists(swapped_path) else {}
    stored_replica = swapped.get(swapped_replica_key(log_cluster, log_path))
    previous_replica = (
        dict(stored_replica)
        if stored_replica is not None
        else {
            "mode": settled_mode(canonical_replica.get("mode")) or "sync",
            "replicated_table_tracker_enabled": bool(canonical_replica.get("replicated_table_tracker_enabled")),
        }
    )
    source_path = log_path if states[log_path] is not None else tmp_path
    schema = log_client.get(f"{source_path}/@schema")
    attributes = {"dynamic": True, "schema": schema}
    for name in COPIED_LOG_ATTRIBUTES:
        if log_client.exists(f"{source_path}/@{name}"):
            attributes[name] = log_client.get(f"{source_path}/@{name}")
    # System attributes are listed above because a table needs them at creation; the user ones are
    # whatever the owner put there, and they travel along as they are. One get of the whole map
    # rather than a get per key: the keys are the owner's and need no escaping this way.
    if log_client.exists(f"{source_path}/@user_attributes"):
        attributes.update(log_client.get(f"{source_path}/@user_attributes"))
    table_plans = {
        path: TableReshardPlan(log_client, path, layout, {"pivot_keys": log_pivot_keys}, schema, computation_ids)
        for path, layout in layouts.items()
    }
    return ReplicationLogPlan(
        client,
        table,
        log_cluster,
        log_path,
        log_client,
        log_pivot_keys,
        attached,
        states[log_path] == "mounted" and replica_ready(canonical_replica),
        states[tmp_path] == "mounted" and replica_ready(replicas.get(attached.get(tmp_path), {})),
        previous_replica,
        stored_replica is not None,
        states,
        attributes,
        table_plans.get(log_path),
        table_plans.get(tmp_path),
    )


def settled_mode(mode):
    """The mode a replica is heading for: @replicas reports a transition as a mode of its own."""
    if mode is None:
        return None
    return {"sync_to_async": "async", "async_to_sync": "sync"}.get(str(mode), str(mode))


def replica_ready(replica):
    # The mode is the owner's business rather than a health property: a stable async log serves
    # writes as well as a sync one, and counting it unhealthy would swap the log on every run.
    return replica.get("state") == "enabled" and bool(replica.get("replica_reached_last_own_era"))


def log_replication_plan(plan):
    if plan.canonical is not None:
        log_table_plan(
            plan.canonical,
            "recreate" if not plan.canonical.unchanged else "finish interrupted log swap",
            unchanged=plan.canonical_unchanged,
        )
    else:
        logging.info(f"{plan.cluster}:{plan.path}: absent => {len(plan.pivots)} tablets (recreate)")
        creation = TableReshardPlan(
            plan.log_client,
            plan.path,
            {"pivot_keys": []},
            {"pivot_keys": plan.pivots},
            plan.attributes["schema"],
            plan.temporary.computation_ids,
        )
        log_computation_diffs(creation, f"{plan.cluster}:{plan.path}")
    if plan.temporary is not None:
        current = planned_tablet_count(plan.temporary.previous_layout)
        name = f"{plan.cluster}:{plan.temporary.table}"
        logging.info(f"{name}: {current} => 0 tablets (remove temporary log)")
        removal = TableReshardPlan(
            plan.log_client,
            plan.temporary.table,
            plan.temporary.previous_layout,
            {"pivot_keys": []},
            plan.temporary.schema,
            plan.temporary.computation_ids,
        )
        log_computation_diffs(removal, name)


def recreate_replication_log(
    client,
    table,
    log_cluster,
    log_path,
    log_pivot_keys,
    make_client=None,
    sleep=time.sleep,
    confirm_timeout=240.0,
    attach_attempts=5,
    dry_run=False,
):
    """Analyze a log swap once and optionally execute it, retaining interrupted-swap recovery."""
    plan = prepare_replication_log(client, table, log_cluster, log_path, log_pivot_keys, make_client)
    TabletQuota().reserve_log(plan)
    log_replication_plan(plan)
    if not dry_run:
        execute_replication_log(plan, sleep, confirm_timeout, attach_attempts)


def execute_replication_log(plan, sleep=time.sleep, confirm_timeout=240.0, attach_attempts=5):
    client, table = plan.client, plan.table
    log_cluster, log_path, log_client = plan.cluster, plan.path, plan.log_client
    log_pivot_keys, attributes = plan.pivots, plan.attributes
    tmp_path = f"{log_path}{TMP_SUFFIX}"
    swapped_path = f"{table}/@{SWAPPED_REPLICAS_ATTRIBUTE}"
    swapped_key = swapped_replica_key(log_cluster, log_path)
    canonical_replica_id = plan.attached.get(log_path)
    tmp_replica_id = plan.attached.get(tmp_path)
    states = dict(plan.states)

    def tablet_state(path):
        return states.get(path)

    def replica_state(some_replica_id):
        return client.get(f"{table}/@replicas").get(some_replica_id, {}).get("state")

    def attach_log(path):
        logging.info(f"Creating log {log_cluster}:{path} with {len(log_pivot_keys)} tablets...")
        log_client.create("replication_log_table", path, attributes=attributes)
        states[path] = "unmounted"
        # A replication log can only be resharded while it is still empty, and — being a sorted
        # table — only by explicit pivot keys; reshard between create and mount.
        log_client.reshard_table(path, pivot_keys=log_pivot_keys, sync=True)
        # catchup=False: the log starts at the current timestamp — history lives in the data
        # replicas already. The log's chaos replica must be sync (content_type queue). The replica
        # must exist BEFORE the table is mounted, else the tablets come up unbound to the
        # replication card and get stuck "identifying replication era", rejecting writes.
        new_replica_id = str(
            client.create(
                "chaos_table_replica",
                attributes={
                    "table_path": table,
                    "cluster_name": log_cluster,
                    "replica_path": path,
                    "content_type": "queue",
                    "mode": "sync",
                    "enabled": True,
                    "catchup": False,
                    # Keep RTT away from the newborn: an empty log looks "lagging" to it,
                    # and the sync->async->sync flip in the first seconds of life races the
                    # tablet attach and freezes the replica progress for good.
                    "enable_replicated_table_tracker": False,
                },
            )
        )
        # Bind the table to its replica: without upstream_replica_id the tablets never
        # attach to the replication card (yt_sync flags such tables as having an invalid
        # upstream_replica_id and repairs them the same way).
        log_client.alter_table(path, upstream_replica_id=new_replica_id)
        log_client.mount_table(path, sync=True)
        states[path] = "mounted"
        wait_until(
            lambda: replica_state(new_replica_id) == "enabled",
            f"log replica {log_cluster}:{path} of {table} to enable",
            sleep=sleep,
        )
        return new_replica_id

    def drop_table(path):
        # A retire that died between removing the chaos replica and removing the table leaves an
        # unattached table behind. Nothing writes to it (writes go through the card), and attach_log
        # cannot create over it, so drop it; one left frozen has to be unmounted first.
        state = tablet_state(path)
        if state is None:
            return
        logging.info(f"Removing {log_cluster}:{path}...")
        if state != "unmounted":
            log_client.unmount_table(path, sync=True)
        log_client.remove(path)
        states[path] = None

    def detach_log(some_replica_id, path):
        client.alter_table_replica(some_replica_id, enabled=False)
        wait_until(
            lambda: replica_state(some_replica_id) == "disabled",
            f"log replica {log_cluster}:{path} of {table} to disable",
            sleep=sleep,
        )
        client.remove(f"#{some_replica_id}")
        drop_table(path)

    def retire_log(some_replica_id, path):
        logging.info(f"Retiring log {log_cluster}:{path}...")
        # Under live write load freezing takes longer than the wrapper's built-in sync wait
        # allows, so wait ourselves with a generous timeout.
        log_client.freeze_table(path)
        wait_until(
            lambda: log_client.get(f"{path}/@tablet_state") == "frozen",
            f"log {log_cluster}:{path} to freeze",
            timeout=1800.0,
            sleep=sleep,
        )
        states[path] = "frozen"
        barrier_timestamp = client.generate_timestamp()
        wait_until(
            lambda: data_replicas_past_barrier(client, table, barrier_timestamp),
            f"data replicas of {table} to apply log {path}",
            sleep=sleep,
        )
        detach_log(some_replica_id, path)

    def attach_healthy_log(path):
        # A newborn sync log non-deterministically (~50%) loses the race between its internal
        # async->sync promotion and the tablet attach: the replica progress freezes at creation
        # and replica_reached_last_own_era never confirms, so clients reject writes with
        # SyncReplicaNotInSync. The newborn is empty — just retire it and roll the dice again.
        for attempt in range(attach_attempts):
            new_replica_id = attach_log(path)
            try:
                wait_until(
                    lambda: bool(
                        client.get(f"{table}/@replicas").get(new_replica_id, {}).get("replica_reached_last_own_era")
                    ),
                    f"log replica {log_cluster}:{path} of {table} to confirm its era",
                    timeout=confirm_timeout,
                    sleep=sleep,
                )
                return new_replica_id
            except TimeoutError:
                logging.warning(
                    f"Newborn log {log_cluster}:{path} did not confirm its era"
                    f" (attempt {attempt + 1}/{attach_attempts}), retiring and retrying"
                )
                retire_log(new_replica_id, path)
        raise RuntimeError(f"log {log_cluster}:{path} failed to confirm its era after {attach_attempts} attempts")

    def stored_replicas():
        # Read, modify, write: every log of a run is planned before the first of them executes, so the
        # map a plan carries can already hold the record of a swap that has finished and dropped it,
        # and writing that map back would put the record of that other log back on the table.
        return dict(client.get(swapped_path)) if client.exists(swapped_path) else {}

    def remember_replica_properties():
        if plan.previous_replica_stored:
            return
        client.set(swapped_path, stored_replicas() | {swapped_key: plan.previous_replica})

    def forget_replica_properties():
        remaining = {key: properties for key, properties in stored_replicas().items() if key != swapped_key}
        if remaining:
            client.set(swapped_path, remaining)
        else:
            client.remove(swapped_path, force=True)

    def restore_replica_properties(some_replica_id):
        # attach_log creates the newborn sync and untracked so that it survives its first seconds;
        # the reshard must change the tablet layout and nothing else, so the replica goes back to
        # what the owner had. The tracker comes last: enabled earlier, it would race the mode, and
        # it is restored even when the mode fails to change — otherwise one error drops it silently.
        previous_mode = settled_mode(plan.previous_replica.get("mode"))
        try:
            if previous_mode is not None and previous_mode != "sync":
                logging.info(f"Restoring the {previous_mode} mode of {log_cluster}:{log_path}")
                client.alter_table_replica(some_replica_id, mode=previous_mode)
        finally:
            if plan.previous_replica.get("replicated_table_tracker_enabled"):
                logging.info(f"Restoring the replicated table tracker of {log_cluster}:{log_path}")
                client.alter_table_replica(some_replica_id, enable_replicated_table_tracker=True)
        # The marker has done its job only now: left behind, it would outrank the owner's own later
        # change of the mode; dropped before the alters, a failure here would lose the mode for good.
        forget_replica_properties()

    def ready(replica_id, path):
        if replica_id is None:
            return False
        replica = client.get(f"{table}/@replicas").get(replica_id, {})
        states[path] = log_client.get(f"{path}/@tablet_state") if log_client.exists(f"{path}/@tablet_state") else None
        return states[path] == "mounted" and replica_ready(replica)

    canonical_ready = ready(canonical_replica_id, log_path)
    if plan.canonical is not None and plan.canonical.unchanged and canonical_ready:
        if tmp_replica_id is not None:
            retire_log(tmp_replica_id, tmp_path)
        else:
            drop_table(tmp_path)
        # The layout is already right, so an earlier run got that far and died before putting the
        # replica back; its marker is the only thing left to act on.
        if plan.previous_replica_stored:
            restore_replica_properties(canonical_replica_id)
        return

    # A replica may have confirmed its era since planning, changing which logs must be created.
    reuse_temporary = canonical_replica_id is None or (not canonical_ready and ready(tmp_replica_id, tmp_path))
    if plan.quota is None:
        TabletQuota().reserve_log(plan)
    plan.quota.check(plan, reuse_temporary)
    remember_replica_properties()
    if canonical_replica_id is not None and not canonical_ready:
        logging.warning(f"Log {log_cluster}:{log_path} is not ready; recovering it before retiring the temporary log")
        if not reuse_temporary:
            if tmp_replica_id is not None:
                if tablet_state(tmp_path) in (None, "unmounted"):
                    detach_log(tmp_replica_id, tmp_path)
                else:
                    retire_log(tmp_replica_id, tmp_path)
            else:
                drop_table(tmp_path)
            tmp_replica_id = attach_healthy_log(tmp_path)
        if tablet_state(log_path) in (None, "unmounted"):
            detach_log(canonical_replica_id, log_path)
        else:
            retire_log(canonical_replica_id, log_path)
        canonical_replica_id = None

    if canonical_replica_id is None:
        # Resuming a run that died after retiring the canonical log: writers are on the temporary
        # log, and moving them back is all that is left. This must happen unconditionally — treating
        # the temporary log as a mere leftover to skip is what used to strand the card on it.
        logging.info(f"Resuming the swap of {log_cluster}:{log_path} from {tmp_path}...")
        drop_table(log_path)
        new_replica_id = attach_healthy_log(log_path)
        retire_log(tmp_replica_id, tmp_path)
        restore_replica_properties(new_replica_id)
        logging.info(f"Recreated {log_cluster}:{log_path}")
        return

    # Creating the temporary log is the one step that has to account for a leftover of a crashed
    # run: retire it if the card still carries it, drop it if only the table survived.
    if tmp_replica_id is not None:
        retire_log(tmp_replica_id, tmp_path)
    else:
        drop_table(tmp_path)

    tmp_replica_id = attach_healthy_log(tmp_path)
    retire_log(canonical_replica_id, log_path)
    new_replica_id = attach_healthy_log(log_path)
    retire_log(tmp_replica_id, tmp_path)
    restore_replica_properties(new_replica_id)
    logging.info(f"Recreated {log_cluster}:{log_path}")


def restore(client, table, previous_layout):
    """Best-effort return of |table| to |previous_layout|, mounted.

    Reshards unconditionally rather than only when the layout is known to have changed: a failed
    `reshard_table(sync=True)` says nothing about whether the mutation went through. It is
    make_request plus a separate _waiting_for_tablet_transition (dynamic_table_commands.py), so a
    timeout waiting for the tablets raises over an applied reshard. Resharding an unmounted table
    to the layout it already has is cheap and idempotent, so paying for it always beats guessing.

    Never raises: it runs while another error is propagating, and that error is the one worth
    reporting."""
    try:
        client.unmount_table(table, sync=True)
        client.reshard_table(table, sync=True, **previous_layout)
        client.mount_table(table, sync=True)
    except BaseException:
        logging.exception(
            f"Failed to restore {table}: it is left unmounted, and the pipeline will reject every"
            " commit against it until it is mounted by hand"
        )


def read_layout(client, table):
    """The reshard arguments that reproduce the current tablet layout of |table|: explicit pivot
    keys for a sorted table, a plain tablet count for an ordered one."""
    if client.get(f"{table}/@sorted"):
        return {"pivot_keys": client.get(f"{table}/@pivot_keys")}
    return {"tablet_count": client.get(f"{table}/@tablet_count")}


@dataclass
class ReshardRequest:
    table: str
    parameters: dict
    computation_ids: tuple = ()
    make_pivots: Callable[[int], list] | None = field(default=None, compare=False, repr=False)
    is_chaos_replica: bool = False


@dataclass
class TableReshardPlan:
    client: object
    table: str
    previous_layout: dict
    layout: dict
    schema: list
    computation_ids: tuple = ()

    @functools.cached_property
    def unchanged(self):
        return layout_identity(self.previous_layout) == layout_identity(self.layout)


def layout_identity(layout):
    def normalize(value):
        if isinstance(value, dict):
            return {key: normalize(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [normalize(item) for item in value]
        if isinstance(value, float):
            if math.isnan(value):
                return math.nan
            if float(value) == 0:
                return 0.0
        return value

    # Preserve signed/unsigned key types, but ignore YSON attributes on values.
    return yson.dumps(normalize(layout), yson_format="binary", ignore_inner_attributes=True)


def uniform_pivot_keys(tablet_count, schema):
    column = schema[0]
    column_type = column.get("type", column.get("type_v3"))
    if column.get("sort_order") != "ascending" or column_type not in (
        "int8",
        "int16",
        "int32",
        "int64",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
    ):
        raise ValueError("Uniform reshard requires an ascending integral first key column")
    unsigned = column_type.startswith("u")
    bits = int(column_type.removeprefix("u").removeprefix("int"))
    lower = 0 if unsigned else -(2 ** (bits - 1))
    value_type = yson.YsonUint64 if unsigned else int
    # Match TClient::PickUniformPivotKeys: divide after multiplying, without rounding the step.
    return [[]] + [[value_type(lower + (2**bits * i) // tablet_count)] for i in range(1, tablet_count)]


def prepare_table_reshard(client, request):
    previous_layout = read_layout(client, request.table)
    count = min(planned_tablet_count(request.parameters), MAX_TABLET_COUNT)
    return _prepare_table_reshard(client, request, previous_layout, count)


def _prepare_table_reshard(client, request, previous_layout, count):
    schema = client.get(f"{request.table}/@schema")
    layout = dict(request.parameters)
    if "pivot_keys" in layout:
        if count < len(layout["pivot_keys"]):
            layout["pivot_keys"] = (
                request.make_pivots(count) if request.make_pivots else sample_pivots(layout["pivot_keys"], count)
            )
    else:
        if count <= 0:
            raise ValueError("Tablet count must be positive")
        if "pivot_keys" in previous_layout:
            if not layout.get("uniform"):
                raise ValueError("Sorted tables require explicit pivot keys or uniform resharding")
            layout = {"pivot_keys": uniform_pivot_keys(count, schema)}
        else:
            layout = {"tablet_count": count}
    return TableReshardPlan(client, request.table, previous_layout, layout, schema, request.computation_ids)


def computation_tablet_counts(pivots, computations, compact=False):
    # A pivot with trailing columns lies after the computation's prefix boundary.
    boundaries = [(bool(key), yson.get_bytes(key[0]) if key else b"", len(key) > 1) for key in pivots]
    counts = {}
    for computation in computations:
        encoded = yson.get_bytes(computation)
        lower = encoded + b"\0" if compact else encoded
        upper = encoded + (b"\1" if compact else b"\0")
        first = max(0, bisect_right(boundaries, (True, lower, False)) - 1)
        last = bisect_left(boundaries, (True, upper, False))
        counts[computation] = last - first
    return counts


def log_table_plan(plan, action="reshard", unchanged=None):
    proxy = plan.client.config["proxy"]["url"]
    name = f"{proxy}:{plan.table}" if proxy else plan.table
    current = planned_tablet_count(plan.previous_layout)
    target = planned_tablet_count(plan.layout)
    if unchanged is None:
        unchanged = plan.unchanged
    status = "already OK, boundaries unchanged" if unchanged else action
    if not plan.unchanged and "pivot_keys" in plan.layout:
        status += ", boundaries changed"
    logging.info(f"{name}: {current} => {target} tablets ({target - current:+d}, {status})")
    log_computation_diffs(plan, name)


def log_computation_diffs(plan, name):
    if "pivot_keys" not in plan.layout or not plan.schema:
        return
    column = plan.schema[0]
    compact = column["name"] == "deduplication_message_key"
    if column["name"] != "computation_id" and not compact:
        return
    computations = set(plan.computation_ids)
    for layout in (plan.previous_layout, plan.layout):
        for key in layout["pivot_keys"]:
            if key:
                value = yson.get_bytes(key[0])
                computations.add(value.split(b"\0", 1)[0].decode("utf-8") if compact else value.decode("utf-8"))
    computations = sorted(computations)
    before = computation_tablet_counts(plan.previous_layout["pivot_keys"], computations, compact)
    after = computation_tablet_counts(plan.layout["pivot_keys"], computations, compact)
    for computation in computations:
        logging.info(f"{name}: computation_id={computation!r}: {before[computation]} => {after[computation]} tablets")


def execute_table_reshard(plan):
    if plan.unchanged:
        return
    client, table = plan.client, plan.table
    try:
        client.unmount_table(table, sync=True)
        client.reshard_table(table, sync=True, **plan.layout)
        client.mount_table(table, sync=True)
    except BaseException:
        # A failed synchronous operation may already have applied its mutation.
        logging.error(f"Resharding {table} failed, restoring its previous layout")
        restore(client, table, plan.previous_layout)
        raise


def reshard_one_table(client, table, dry_run=False, **reshard_kwargs):
    plan = TabletQuota().plan_table(client, ReshardRequest(table, reshard_kwargs), read_layout(client, table))
    if plan is None:
        return
    log_table_plan(plan)
    if not dry_run:
        execute_table_reshard(plan)


def reshard_mounted_table(
    client, table, also_chaos_replication_logs=False, make_client=None, dry_run=False, **reshard_kwargs
):
    apply_reshard_plans(client, [(table, reshard_kwargs)], also_chaos_replication_logs, make_client, dry_run)


def planned_tablet_count(reshard_kwargs):
    pivot_keys = reshard_kwargs.get("pivot_keys")
    return len(pivot_keys) if pivot_keys is not None else reshard_kwargs["tablet_count"]


def current_tablet_count(client, table, make_client=None):
    return max(
        (
            target_client.get(f"{target_table}/@tablet_count")
            for target_client, target_table in get_reshard_targets(
                client, table, make_client=make_client, warn_logs=False
            )
        ),
        default=0,
    )


def configured_min_tablet_count(client, table):
    """Return a plain table's min_tablet_count, or zero when it does not apply."""
    attributes = client.get(f"{table}/@", attributes=["type", "tablet_balancer_config"])
    if attributes["type"] == "chaos_replicated_table":
        # A chaos node has no tablets of its own. Applying one floor consistently to its physical
        # data and log replicas requires a separate policy.
        return 0
    return attributes.get("tablet_balancer_config", {}).get("min_tablet_count", 0)


def sample_pivots(pivots, count):
    return [pivots[len(pivots) * i // count] for i in range(count)]


class TabletQuota:
    def __init__(self):
        self.clusters = {}
        self.remaining = {}
        self.tables = set()

    def table_limits(self, client, table):
        if client not in self.clusters:
            self.clusters[client] = client.get("//sys/@", attributes=["cluster_name"]).get(
                "cluster_name", client.config["proxy"]["url"]
            )
        cluster = self.clusters[client]
        attrs = client.get(f"{table}/@", attributes=["id", "tablet_cell_bundle", "tablet_balancer_config"])
        # A repeated --external-table must not release the same tablets twice.
        key = cluster, attrs["id"]
        if key in self.tables:
            raise ValueError(f"Duplicate physical table {cluster}:{table}")
        self.tables.add(key)
        bundle = attrs["tablet_cell_bundle"]
        if (cluster, bundle) not in self.remaining:
            resources = client.get(
                f"//sys/tablet_cell_bundles/{yt.escape_ypath_literal(bundle)}/@",
                attributes=["resource_limits", "resource_usage"],
            )
            self.remaining[cluster, bundle] = (
                resources["resource_limits"]["tablet_count"] - resources["resource_usage"]["tablet_count"]
            )
        return (cluster, bundle), attrs.get("tablet_balancer_config", {}).get("min_tablet_count", 0)

    def plan_table(self, client, request, previous_layout):
        key, minimum = self.table_limits(client, request.table)
        cluster, bundle = key
        current = planned_tablet_count(previous_layout)
        requested = planned_tablet_count(request.parameters)
        count = min(requested, MAX_TABLET_COUNT, current + max(0, self.remaining[key]))
        if not request.is_chaos_replica and count < minimum:
            logging.warning(
                f"Skipping {cluster}:{request.table}: limit of {count} tablets in bundle {bundle}"
                f" cannot satisfy min_tablet_count={minimum}"
            )
            return None
        if count < requested:
            logging.warning(
                f"Limiting {cluster}:{request.table} from {requested} to {count} tablets"
                f" (table limit {MAX_TABLET_COUNT}, bundle {bundle} has {self.remaining[key]} tablets available)"
            )
        self.remaining[key] -= count - current
        return _prepare_table_reshard(client, request, previous_layout, count)

    def reserve_log(self, plan):
        client = plan.log_client
        canonical = planned_tablet_count(plan.canonical.previous_layout) if plan.canonical else 0
        temporary = planned_tablet_count(plan.temporary.previous_layout) if plan.temporary else 0
        key, _ = self.table_limits(client, (plan.canonical or plan.temporary).table)
        if plan.canonical and plan.temporary:
            tmp_key, _ = self.table_limits(client, plan.temporary.table)
            if tmp_key != key:
                self.remaining[tmp_key] += temporary
                temporary = 0
        plan.quota = LogSwapQuota(key[1], self.remaining[key], canonical, temporary)
        if not plan.canonical_unchanged:
            reuse_temporary = plan.path not in plan.attached or (not plan.canonical_ready and plan.temporary_ready)
            plan.quota.check(plan, reuse_temporary)
        self.remaining[key] -= len(plan.pivots) - canonical - temporary


def apply_reshard_plans(client, plans, also_chaos_replication_logs=False, make_client=None, dry_run=False):
    """Analyze once, log the resulting layouts, then optionally apply them, smallest growth first."""
    make_client = make_client or _replica_cluster_client
    targets = []
    log_plans = []

    def add_target(client, request):
        previous = read_layout(client, request.table)
        growth = min(MAX_TABLET_COUNT, planned_tablet_count(request.parameters)) - planned_tablet_count(previous)
        targets.append((growth, client, request, previous))

    for request in plans:
        if not isinstance(request, ReshardRequest):
            request = ReshardRequest(*request)
        table = request.table
        if client.get(f"{table}/@type") != "chaos_replicated_table":
            add_target(client, request)
            continue
        replicas = client.get(f"{table}/@replicas")
        logs = set()
        for replica in replicas.values():
            cluster, path = str(replica["cluster_name"]), str(replica["replica_path"])
            if replica["content_type"] == "data":
                add_target(make_client(cluster), replace(request, table=path, is_chaos_replica=True))
            elif also_chaos_replication_logs:
                logs.add((cluster, path.removesuffix(TMP_SUFFIX)))
            else:
                logging.warning(
                    f"Skipping replication log {cluster}:{path}; use --also-chaos-replication-logs to recreate it"
                )
        if not logs:
            continue
        pivots = request.parameters.get("pivot_keys")
        if request.make_pivots and len(pivots) == MAX_TABLET_COUNT:
            # The log takes every second requested pivot, independently of the data replica's cap.
            pivots = request.make_pivots(2 * MAX_TABLET_COUNT)
        log_pivots = (
            pivots[::2]
            if pivots
            else uniform_uint64_pivot_keys(
                min(MAX_TABLET_COUNT, max(1, request.parameters.get("tablet_count", 1) // 2))
            )
        )
        for cluster, path in sorted(logs):
            log_plans.append(
                prepare_replication_log(
                    client,
                    table,
                    cluster,
                    path,
                    log_pivots,
                    make_client=make_client,
                    replicas=replicas,
                    computation_ids=request.computation_ids,
                )
            )
    quota = TabletQuota()
    data_plans = []
    for _, target_client, request, previous in sorted(targets, key=lambda target: target[0]):
        plan = quota.plan_table(target_client, request, previous)
        if plan is not None:
            data_plans.append(plan)
    for plan in log_plans:
        quota.reserve_log(plan)
    for plan in data_plans:
        log_table_plan(plan)
    for plan in log_plans:
        log_replication_plan(plan)
    if dry_run:
        logging.info("Dry run: no tables will be modified")
        return
    for plan in data_plans:
        execute_table_reshard(plan)
    for plan in log_plans:
        execute_replication_log(plan)


def tablets_per_range(range_count, tablet_count, min_tablet_count=0):
    """Return an equal width per key range satisfying the requested width and table minimum."""
    if not range_count:
        return tablet_count
    minimum = (min_tablet_count + range_count - 1) // range_count
    return max(tablet_count, minimum)


def plan_key_ranges(table, computation_ids, widths, build_range):
    requested = sum(widths)

    def make_pivots(limit):
        count = min(requested, limit)
        # Keep a boundary per range whenever possible. Distribute the rest in proportion to
        # requested internal splits, so sources with only one known key stay unsplit.
        if count < len(widths):
            indices = [len(widths) * i // count for i in range(count)]
            return [[]] + [next(build_range(i, 1)) for i in indices[1:]]
        pivots = []
        extra = count - len(widths)
        total = requested - len(widths)
        prefix = 0
        for index, width in enumerate(widths):
            start = prefix
            prefix += width - 1
            if count != requested:
                width = 1 + prefix * extra // total - start * extra // total
            pivots.extend(build_range(index, width))
        pivots[0] = []
        return pivots

    pivots = make_pivots(MAX_TABLET_COUNT)
    if requested > MAX_TABLET_COUNT:
        logging.warning(f"Limiting {table} from {requested} to {MAX_TABLET_COUNT} tablets")
    return ReshardRequest(table, {"pivot_keys": pivots}, tuple(computation_ids), make_pivots)


def plan_computation_key_table(
    computations,
    source_keys,
    table,
    tablet_count,
    compact_key=False,
    min_tablet_count=0,
):
    if len(computations) == 0:
        logging.info(f"Skip {table} because there are no computations")
        return None

    if tablet_count <= 0:
        raise ValueError(f"Tablet count must be positive for {table}")
    tablet_count = tablets_per_range(len(computations), tablet_count, min_tablet_count)
    computations = sorted(computations)
    source_keys = {
        computation_id: [next(group) for _, group in groupby(sorted(keys, key=key_sort_value), key=key_sort_value)]
        for computation_id, keys in source_keys.items()
    }
    tablet_counts = {}
    hash_computations = []
    for computation_id in computations:
        if computation_id in source_keys:
            tablet_counts[computation_id] = max(1, min(tablet_count, len(source_keys[computation_id])))
        else:
            tablet_counts[computation_id] = tablet_count
            hash_computations.append(computation_id)

    shortfall = max(0, min_tablet_count - sum(tablet_counts.values()))
    if shortfall and not hash_computations:
        for computation_id in computations:
            extra = min(shortfall, max(1, len(source_keys[computation_id])) - tablet_counts[computation_id])
            tablet_counts[computation_id] += extra
            shortfall -= extra
            if not shortfall:
                break
    if shortfall and not hash_computations:
        if all(not source_keys[computation_id] for computation_id in computations):
            logging.warning(
                f"Skipping {table}: source keys are unknown and one tablet per source cannot satisfy"
                f" min_tablet_count={min_tablet_count}. Rerun with source keys from a live or saved Flow View"
            )
            return None
        raise ValueError(
            f"Cannot honor min_tablet_count={min_tablet_count} for {table} without splitting rows" " of a source key"
        )
    if shortfall:
        quotient, remainder = divmod(shortfall, len(hash_computations))
        for index, computation_id in enumerate(hash_computations):
            tablet_counts[computation_id] += quotient + (index < remainder)

    def build_range(index, count):
        computation_id = computations[index]
        yield build_compact_input_message_pivot_key(computation_id) if compact_key else [computation_id]
        if computation_id in source_keys:
            # Keep all rows for a source key within one tablet.
            keys = source_keys[computation_id]
            for i in range(1, count):
                yield [computation_id, keys[len(keys) * i // count]]
        else:
            for i in range(1, count):
                key_hash = 2**64 * i // count
                if compact_key:
                    yield build_compact_input_message_pivot_key(computation_id, key_hash)
                else:
                    yield [computation_id, yson.YsonList([yson.YsonUint64(key_hash)])]

    return plan_key_ranges(table, computations, list(tablet_counts.values()), build_range)


def plan_partition_table(computations, table, tablet_count, min_tablet_count=0):
    if len(computations) == 0:
        logging.info(f"Skip {table} because there are no computations")
        return None
    if tablet_count <= 0:
        raise ValueError(f"Tablet count must be positive for {table}")
    tablet_count = tablets_per_range(len(computations), tablet_count, min_tablet_count)
    return table, {"tablet_count": tablet_count * len(computations), "uniform": True}


def plan_input_table(computations, path, tablet_count, min_tablet_count=0):
    return plan_computation_key_table(
        computations,
        {},
        f"{path}/input_messages",
        tablet_count,
        min_tablet_count=min_tablet_count,
    )


def plan_compact_input_table(computations, path, tablet_count, min_tablet_count=0):
    return plan_computation_key_table(
        computations,
        {},
        f"{path}/compact_input_messages",
        tablet_count,
        compact_key=True,
        min_tablet_count=min_tablet_count,
    )


def plan_timer_table(computations, path, tablet_count, min_tablet_count=0):
    return plan_computation_key_table(
        computations,
        {},
        f"{path}/timers",
        tablet_count,
        min_tablet_count=min_tablet_count,
    )


def plan_computation_uint64_table(computations, table, tablet_count, min_tablet_count=0):
    """Pivots for a table keyed by (computation_id, uint64 hash, ...): every computation gets
    ``tablet_count`` tablets cut uniformly over the uint64 column."""
    if len(computations) == 0:
        logging.info(f"Skip {table} because there are no computations")
        return None

    if tablet_count <= 0:
        raise ValueError(f"Tablet count must be positive for {table}")
    tablet_count = tablets_per_range(len(computations), tablet_count, min_tablet_count)

    computations = sorted(computations)

    def build_range(index, count):
        computation_id = computations[index]
        yield [computation_id]
        for i in range(1, count):
            yield [computation_id, yson.YsonUint64(2**64 * i // count)]

    return plan_key_ranges(table, computations, [tablet_count] * len(computations), build_range)


def plan_timer_pages_table(computations, path, tablet_count, min_tablet_count=0):
    # The first key column is the mixed family id, uniform over the whole uint64 range.
    return plan_partition_table(computations, f"{path}/timer_pages", tablet_count, min_tablet_count)


def plan_timer_page_meta_table(computations, path, tablet_count, min_tablet_count=0):
    return plan_computation_uint64_table(computations, f"{path}/timer_page_meta", tablet_count, min_tablet_count)


def reshard_timer_table(client, computations, path, tablet_count, also_chaos_replication_logs=False):
    """Plan and apply the timers reshard in one call.

    The tool itself plans every table before applying anything, so that the plans can be ordered by
    how much each one grows. This entry point reshards the one table on its own and keeps its
    original signature for the caller outside the tool
    (alice/wonderlogs/flow/rt_dwh/tools/ensure_flow_sharding)."""
    if not computations:
        return
    table = f"{path}/timers"
    plan = plan_timer_table(
        computations,
        path,
        tablet_count,
        min_tablet_count=configured_min_tablet_count(client, table),
    )
    if plan is None:
        return
    apply_reshard_plans(client, [plan], also_chaos_replication_logs=also_chaos_replication_logs)


def plan_compact_partition_output_table(computations, path, tablet_count, min_tablet_count=0):
    return plan_partition_table(
        computations,
        f"{path}/compact_partition_output_messages",
        tablet_count,
        min_tablet_count,
    )


def plan_key_visitor_states_table(computation_streams, path, tablet_count, min_tablet_count=0):
    table = f"{path}/key_visitor_states"
    if len(computation_streams) == 0:
        logging.info(f"Skip {table} because there are no key visitor streams")
        return None

    if tablet_count <= 0:
        raise ValueError(f"Tablet count must be positive for {table}")
    tablet_count = tablets_per_range(len(computation_streams), tablet_count, min_tablet_count)

    # Keyed by (computation_id, stream_id, key, is_lower): every stream gets its own range, split uniformly over the
    # key hash.
    streams = sorted(computation_streams)

    def build_range(index, count):
        computation_id, stream_id = streams[index]
        if index == 0 or computation_id != streams[index - 1][0]:
            yield [computation_id]
        else:
            yield [computation_id, stream_id]
        for k in range(1, count):
            hash_value = (2**64 * k) // count
            yield [computation_id, stream_id, yson.YsonList([yson.YsonUint64(hash_value)])]

    computations = sorted({computation_id for computation_id, _ in streams})
    return plan_key_ranges(table, computations, [tablet_count] * len(streams), build_range)


def plan_compact_output_table(computations, source_keys, path, tablet_count, min_tablet_count=0):
    return plan_computation_key_table(
        computations,
        source_keys,
        f"{path}/compact_output_messages",
        tablet_count,
        min_tablet_count=min_tablet_count,
    )


def plan_state_table(computations, source_keys, path, tablet_count, min_tablet_count=0):
    return plan_computation_key_table(
        computations,
        source_keys,
        f"{path}/states",
        tablet_count,
        min_tablet_count=min_tablet_count,
    )


def plan_partition_state_table(computations, path, tablet_count, min_tablet_count=0):
    return plan_partition_table(computations, f"{path}/partition_states", tablet_count, min_tablet_count)


def plan_partition_transactions_table(computations, path, tablet_count, min_tablet_count=0):
    return plan_partition_table(computations, f"{path}/partition_transactions", tablet_count, min_tablet_count)


def plan_leases_table(client, computations, path, tablet_count, infer_unused=True, min_tablet_count=0):
    table = f"{path}/leases"
    # Same write profile as partition_transactions -- tiny rows rewritten at a high rate, keyed by
    # farm_hash(key) -- so spread it over the same width. A single tablet cannot compact the lease
    # churn of every partition and hits "too many overlapping stores, writes disabled" (code 1703).
    full_width = plan_partition_table(computations, table, tablet_count, min_tablet_count)
    if full_width is None:
        return None
    if not infer_unused:
        return full_width

    # The election backend belongs to the controller process config and is not part of the
    # pipeline spec available to this tool, so whether the table is in use is inferred from its
    # contents. A dyntable-backed controller rewrites the pipeline-wide deadline row
    # ("", "expiration") every cycle (TDyntableLeases::TouchLeaseDeadline) and nothing deletes it,
    # so once such a controller has led the pipeline the table never becomes empty again, not even
    # when the pipeline is stopped and every partition row has been revoked. Until then one tablet
    # is enough unless min_tablet_count requires more; in that case use the smallest multiple of the
    # computation count that satisfies the minimum, consistently with the other partition tables.
    # After switching the backend rerun the tool: the table stays empty until the first controller
    # with the dyntable backend leads the pipeline. `--table leases` bypasses this inference and
    # always plans the full width.
    try:
        empty = not list(client.select_rows(f"* FROM [{table}] LIMIT 1"))
    except Exception as ex:
        # Fail open: an unmounted table, or a chaos table with no in-sync data replica right now,
        # only means the table is not known to be empty, and shrinking is cheap only when we are
        # sure. Aborting here would leave every other table of the run un-resharded too.
        logging.warning(f"Cannot tell whether {table} is empty, planning the full width: {ex}")
        return full_width
    if empty:
        minimum = tablets_per_range(len(computations), 0, min_tablet_count) * len(computations)
        target = max(1, minimum)
        logging.info(f"Plan {target} tablet{'s' if target != 1 else ''} for {table} because it is empty")
        return table, {"tablet_count": target, "uniform": True}
    return full_width


def plan_frontier_deduplication_table(computations, path, tablet_count, min_tablet_count=0):
    # Keyed by farm_hash(partition_id), like partition_states.
    return plan_partition_table(computations, f"{path}/frontier_deduplication", tablet_count, min_tablet_count)


def plan_frontier_deduplication_ranges_table(computations, path, min_tablet_count=0):
    """One tablet per computation: the rows are tiny, and a new partition scans all rows of its computation."""
    table = f"{path}/frontier_deduplication_ranges"
    if len(computations) == 0:
        logging.info(f"Skip {table} because there are no computations")
        return None
    if min_tablet_count > len(computations):
        logging.warning(
            f"Skipping {table}: one tablet per computation cannot satisfy min_tablet_count={min_tablet_count}"
        )
        return None
    computations = sorted(computations)
    pivot_keys = [[]] + [[computation_id] for computation_id in computations[1:]]
    return ReshardRequest(table, {"pivot_keys": pivot_keys}, tuple(computations))


def reshard_tables(args):
    logging.basicConfig(
        format="%(asctime)s - %(levelname)s - %(message)s", level=logging.DEBUG if args.verbose else logging.INFO
    )

    client = yt.YtClient(proxy=args.proxy, config=_make_client_config())

    plans = []
    if args.pipeline_path is not None:
        plans.extend(plan_pipeline_tables(client, args))
    for external_table in args.external_table:
        # An external table has no computations, so it is resharded to --tablet-count tablets
        # uniformly (over its leading hash key column), just like a pipeline partition table.
        tablet_count = max(args.tablet_count, configured_min_tablet_count(client, external_table))
        plans.append((external_table, {"tablet_count": tablet_count, "uniform": True}))
    apply_reshard_plans(
        client,
        plans,
        also_chaos_replication_logs=args.also_chaos_replication_logs,
        dry_run=not args.commit,
    )


def read_static_spec_file(path):
    with open(path, "rb") as stream:
        document = yson.json_to_yson(json.load(stream)) if str(path).lower().endswith(".json") else yson.load(stream)
    if not isinstance(document, dict):
        raise ValueError(f"Expected a static pipeline spec in {path}")
    spec = document.get("spec", document)
    computations = spec.get("computations", {} if "spec" in document else None) if isinstance(spec, dict) else None
    if not isinstance(computations, dict):
        raise ValueError(f"Expected a computations map in the static pipeline spec in {path}")
    for computation_id, computation in computations.items():
        if not isinstance(computation, dict) or not computation.get("computation_class_name"):
            raise ValueError(f"Missing computation_class_name for {computation_id!r} in {path}")
    return spec


def read_flow_view_partitions_file(path):
    if str(path).lower().endswith(".json"):
        raise ValueError("Save the Flow View as YSON to preserve source key types; JSON is not supported")
    with open(path, "rb") as stream:
        node = yson.load(stream)
    for key in ("state", "execution_spec", "layout", "partitions"):
        if not isinstance(node, dict) or key not in node:
            raise ValueError(f"Expected /state/execution_spec/layout/partitions in the Flow View in {path}")
        node = node[key]
    if not isinstance(node, dict):
        raise ValueError(f"Expected a partitions map in the Flow View in {path}")
    return node


def require_hash_column(computation):
    schema = computation.get("group_by_schema")
    if not schema:
        raise ValueError("Expected non-empty group_by_schema")
    column = schema[0]
    column_type = column.get("type", column.get("type_v3"))
    nullable = False
    while isinstance(column_type, dict):
        type_name = column_type.get("type_name")
        if type_name == "optional" and not nullable:
            nullable = True
        elif type_name != "tagged":
            column_type = type_name
            break
        column_type = column_type.get("item")
    if column_type != "uint64":
        raise ValueError("First column in group_by_schema must be a uint64 hash")


def plan_pipeline_tables(client, args):
    source_keys = {}
    spec_file = getattr(args, "spec_file", None)
    if spec_file is not None:
        spec = read_static_spec_file(spec_file)
        partitions = read_flow_view_partitions_file(args.flow_view_file)
    else:
        spec = client.get_pipeline_spec(args.pipeline_path)["spec"]
        partitions = client.get_flow_view(args.pipeline_path, "/state/execution_spec/layout/partitions", cache=True)
    inputs = []
    outputs = []
    timers = []
    sources = []
    computations = []
    key_visitor_streams = []
    frontier_computations = []

    for computation_id, computation in spec.get("computations", {}).items():
        # Controllers built before key_visitor_streams was added to the spec omit the field.
        if computation.get("input_stream_ids"):
            inputs.append(computation_id)
        if computation.get("output_stream_ids"):
            outputs.append(computation_id)
        graph = computation.get("process_function_graph") or {}
        if computation.get("timer_streams") or any(
            node.get("timer_streams") for node in graph.get("nodes", {}).values()
        ):
            timers.append(computation_id)
        if computation.get("source_streams"):
            sources.append(computation_id)
            # An unknown source key need not start with a uint64 hash.
            source_keys[computation_id] = []
        if computation.get("input_deduplication", "input_messages") != "input_messages":
            frontier_computations.append(computation_id)
        for stream_id in computation.get("key_visitor_streams", {}):
            key_visitor_streams.append((computation_id, stream_id))
        computations.append(computation_id)

    for partition in partitions.values():
        if "source_key" in partition and partition["computation_id"] in source_keys:
            source_keys[partition["computation_id"]].append(partition["source_key"])

    path = args.pipeline_path
    tablet_count = args.tablet_count

    def minimum(table, ranges):
        return configured_min_tablet_count(client, f"{path}/{table}") if ranges else 0

    plans = []
    for computation_id in inputs:
        if (
            args.table in (None, "input_messages", "compact_input_messages")
            or args.table == "states"
            and computation_id not in source_keys
            or args.table == "timers"
            and computation_id in timers
        ):
            require_hash_column(spec["computations"][computation_id])
    if args.table is None or args.table == "input_messages":
        plans.append(plan_input_table(inputs, path, tablet_count, minimum("input_messages", inputs)))
    if args.table is None or args.table == "compact_input_messages":
        plans.append(plan_compact_input_table(inputs, path, tablet_count, minimum("compact_input_messages", inputs)))
    if args.table is None or args.table == "compact_output_messages":
        plans.append(
            plan_compact_output_table(
                sources,
                source_keys,
                path,
                tablet_count,
                minimum("compact_output_messages", sources),
            )
        )
    if args.table is None or args.table == "compact_partition_output_messages":
        plans.append(
            plan_compact_partition_output_table(
                outputs,
                path,
                tablet_count,
                minimum("compact_partition_output_messages", outputs),
            )
        )
    if args.table is None or args.table == "timers":
        plans.append(plan_timer_table(timers, path, tablet_count, minimum("timers", timers)))
    if args.table is None or args.table == "timer_pages":
        plans.append(plan_timer_pages_table(timers, path, tablet_count, minimum("timer_pages", timers)))
    if args.table is None or args.table == "timer_page_meta":
        plans.append(plan_timer_page_meta_table(timers, path, tablet_count, minimum("timer_page_meta", timers)))
    if args.table is None or args.table == "states":
        plans.append(plan_state_table(computations, source_keys, path, tablet_count, minimum("states", computations)))
    if args.table is None or args.table == "partition_states":
        plans.append(
            plan_partition_state_table(computations, path, tablet_count, minimum("partition_states", computations))
        )
    if args.table is None or args.table == "partition_transactions":
        plans.append(
            plan_partition_transactions_table(
                computations,
                path,
                tablet_count,
                minimum("partition_transactions", computations),
            )
        )
    reshard_leases = getattr(args, "reshard_leases", None)
    if reshard_leases is not False and (args.table is None or args.table == "leases"):
        plans.append(
            plan_leases_table(
                client,
                computations,
                path,
                tablet_count,
                infer_unused=reshard_leases is None and args.table is None,
                min_tablet_count=minimum("leases", computations),
            )
        )
    if args.table is None or args.table == "key_visitor_states":
        for computation_id in {computation_id for computation_id, _ in key_visitor_streams}:
            require_hash_column(spec["computations"][computation_id])
        plans.append(
            plan_key_visitor_states_table(
                key_visitor_streams, path, tablet_count, minimum("key_visitor_states", key_visitor_streams)
            )
        )

    def frontier_table_exists(table):
        # Pipelines created before frontier deduplication have no such tables.
        if frontier_computations and not client.exists(f"{path}/{table}"):
            logging.info(f"Skip {path}/{table} because it does not exist")
            return False
        return True

    if args.table in (None, "frontier_deduplication") and frontier_table_exists("frontier_deduplication"):
        plans.append(
            plan_frontier_deduplication_table(
                frontier_computations,
                path,
                tablet_count,
                minimum("frontier_deduplication", frontier_computations),
            )
        )
    if args.table in (None, "frontier_deduplication_ranges") and frontier_table_exists("frontier_deduplication_ranges"):
        plans.append(
            plan_frontier_deduplication_ranges_table(
                frontier_computations,
                path,
                minimum("frontier_deduplication_ranges", frontier_computations),
            )
        )
    return [plan for plan in plans if plan is not None]


if __name__ == "__main__":
    args = get_args()
    reshard_tables(args)
