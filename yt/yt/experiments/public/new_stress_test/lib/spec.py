from enum import Enum
import random
import copy
import itertools
import string

from pprint import pprint

import yt.yson as yson

##################################################################


class VariationPolicy(Enum):
    Variate = 0
    PickRandom = 1

    # Aliases.
    variate = 0
    pick_random = 1


class Variable():
    def __init__(self, modes, policy=VariationPolicy.Variate, weights=None):
        self.modes = list(modes)
        self.weights = [1] * len(self.modes) if weights is None else weights
        if isinstance(policy, str):
            policy = VariationPolicy[policy]
        assert isinstance(policy, VariationPolicy)
        self.policy = policy

    def variant_count(self):
        if self.policy == VariationPolicy.Variate:
            return len(self.modes)
        else:
            return 1

    def get_variant(self, index):
        if self.policy == VariationPolicy.Variate:
            return self.modes[index]
        else:
            return random.choices(self.modes, weights=self.weights)[0]

    def __repr__(self):
        modes = ", ".join(map(str, self.modes))
        if self.policy == VariationPolicy.Variate:
            return "Variate({})".format(modes)
        else:
            return "Any({})".format(modes)

    @classmethod
    def from_string(cls, value, type):
        if value.startswith("Variate(") and value.endswith(")"):
            return Variable(
                (type(x.strip()) for x in value[8:-1].split(",")),
                VariationPolicy.Variate)
        elif value.startswith("Any(") and value.endswith(")"):
            return Variable(
                (type(x.strip()) for x in value[4:-1].split(",")),
                VariationPolicy.PickRandom)
        else:
            # Sanity check: parameter starting with "Smth(" is likely a typo.
            paren_idx = value.find("(")
            if paren_idx != -1 and value[:paren_idx].isalpha():
                raise RuntimeError("Invalid variable {}".format(value))

            return type(value)


class BoolVariable(Variable):
    def __init__(self, policy=VariationPolicy.Variate):
        super(BoolVariable, self).__init__([False, True], policy)


class MapWithUnrecognizedChildren(dict):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

##################################################################

def validate_spec(spec):
    if spec["chunk_format"] == "table_versioned_indexed":
        if spec["compression_codec"] is not None and spec["compression_codec"] != "none":
            return False

        if spec["table_type"] != "sorted":
            return False

    if spec["sorted"]["enable_hash_chunk_index_for_lookup"]:
        if spec["erasure_codec"] is not None and spec["erasure_codec"] != "none":
            return False

    return True

##################################################################

def variate_modes(spec):
    variable_paths = []
    complexity = [1]

    def _dfs(vertex, path):
        if isinstance(vertex, Variable):
            variable_paths.append((tuple(path), vertex))
            complexity[0] *= vertex.variant_count()
            if complexity[0] > 1000:
                raise RuntimeError("Complexity is too large, cool your jets!")
        elif isinstance(vertex, dict):
            for key, value in vertex.items():
                path.append(key)
                _dfs(value, path)
                path.pop(-1)
        elif isinstance(vertex, list):
            for index, value in enumerate(vertex):
                path.append(index)
                _dfs(value, path)
                path.pop(-1)

    _dfs(spec, [])

    def _deep_set(vertex, path, value):
        assert path
        for key in path[:-1]:
            vertex = vertex[key]
        vertex[path[-1]] = value

    if not variable_paths:
        return [(spec, "")]

    paths, variables = zip(*variable_paths)
    assignments = itertools.product(*(range(v.variant_count()) for v in variables))
    resulting_specs = []
    for assignment in assignments:
        root = copy.deepcopy(spec)
        description = []
        for path, variable, index in zip(paths, variables, assignment):
            variant = variable.get_variant(index)
            _deep_set(root, path, variant)
            description.append(("/".join(map(str, path)), variant))
        if validate_spec(root):
            resulting_specs.append((root, description))

    return resulting_specs


def merge_specs(full, extra, allow_unrecognized=False, path="", root=True):
    if root:
        full = copy.deepcopy(full)

    assert isinstance(extra, dict)

    if isinstance(full, MapWithUnrecognizedChildren):
        allow_unrecognized = True

    for k, v in extra.items():
        if k not in full:
            if allow_unrecognized:
                full[k] = v
            else:
                raise RuntimeError('Unrecognized option "{}/{}"'.format(path, k))
        if isinstance(full[k], Opaque):
            full[k] = copy.deepcopy(full[k].underlying)
        if isinstance(v, dict) and isinstance(full[k], dict):
            merge_specs(full[k], v, allow_unrecognized, path + "/" + k, root=False)
        elif isinstance(v, Opaque):
            full[k] = Opaque(full[k])
        else:
            full[k] = v

    if root:
        return full


################################################################################


class Opaque():
    def __init__(self, underlying=None):
        self.underlying = underlying

    def __repr__(self):
        return None.__repr__()

    def __getitem__(self, attr):
        return None.__getitem__(attr)


# Presets
##################################################################

spec_template = {
    "seed": None,
    "mode": "iterative",
    "table_type": "sorted", #Variable(["sorted", "ordered", "queues"], VariationPolicy.PickRandom),
    "replicas": [],
    "chunk_format": Variable(["table_versioned_simple", "table_versioned_columnar", "table_versioned_slim", "table_versioned_indexed"], VariationPolicy.PickRandom),
    "in_memory_mode": Variable(["none", "compressed", "uncompressed"], VariationPolicy.PickRandom),
    "erasure_codec": Variable(["none", "isa_reed_solomon_6_3"], VariationPolicy.PickRandom),
    "hunk_erasure_codec": Variable(["none", "isa_reed_solomon_6_3"], VariationPolicy.PickRandom),
    "compression_codec": None,
    "enable_tablet_balancer": False,
    "network_project": None,

    "size": {
        "key_count": 1000,
        "data_weight": None,
        "job_count": 2,
        "data_job_count": None,
        "data_weight_per_data_job": None,
        "tablet_count": 5,
        "iterations": 2,
        "write_user_slot_count": None,
        "read_user_slot_count": None,
        "bundle_node_count": None,
    },

    "prepare_table_via_alter": BoolVariable(VariationPolicy.PickRandom),
    "skip_flush": False,
    "reshard": True,
    "alter": True,
    "remote_copy_to_itself": False,

    "mapreduce": True,
    "mr_options": {
        "operation_types": ["all"],
    },

    "sorted": {
        "enable_lookup_hash_table": BoolVariable(VariationPolicy.PickRandom),
        "lookup_cache_rows_per_tablet": None,
        "enable_data_node_lookup": BoolVariable(VariationPolicy.PickRandom),
        "enable_hash_chunk_index_for_lookup": BoolVariable(VariationPolicy.PickRandom),
        "write_policy": Variable(["insert_rows", "bulk_insert", "mixed"], VariationPolicy.PickRandom),
        "insertion_probability": 0.7,
        "deletion_probability": 0.1,
        "enable_value_dictionary_compression": False,
    },

    "ordered": {
        "rows_per_tablet": 10000,
        "insertion_batch_size": 100,
        "trim": True,
    },

    "queues": {
        "use_hunk_storage": False,
        "use_erasure_hunk_storage": BoolVariable(VariationPolicy.PickRandom),
        "max_failed_job_count": 1,
    },

    "queue_and_hunk_storage": {
        "unmount_queue_probability": 0.2,
        "unmount_queue_tablet_probability": 0.1,
        "mount_queue_tablet_probability": 0.2,
        "unmount_hunk_storage_probability": 0.1,
        "unmount_hunk_storage_tablet_probability": 0.1,
        "mount_hunk_storage_tablet_probability": 0.2,
        "change_hunk_storage_probability": 0.8,
        "unlink_hunk_storage_probability": 0.2,
        # Chance to create a replicated queue (replicated_table plus replica tables).
        # The source and each replica independently choose whether to use their own hunk
        # storage. Each replica also independently chooses sync/async mode.
        # Replicated queues support trims, replica addition/transitions, operations,
        # flushing and private storage relinking; queue-level copy/move/alter
        # and queue mount chaos skip them.
        "create_replicated_probability": 0.3,
        # Disjoint from create_replicated_probability; their sum must be <= 1.
        # Chaos uses ordered queue replicas and a permanent sync source, with
        # mandatory $timestamp and strong commit ordering. The options below
        # control its additional replicas and private hunk storages as well.
        "create_chaos_probability": 0.0,
        # Existing bundle with metadata chaos cells and a compatible clock.
        # Tablet cells must also be configured for chaos replication.
        "chaos_cell_bundle": None,
        "replicated_min_replicas": 1,
        # Also caps the replica count after additions during the run.
        # With chaos enabled, at most 127 additional replicas are supported.
        "replicated_max_replicas": 3,
        "replicated_table_hunks_probability": 0.5,
        "replica_sync_probability": 0.5,
        "replica_hunks_probability": 0.5,
        "add_replica_probability": 0.1,
        "change_replica_mode_probability": 0.1,
        "replica_timestamp_probability": 0.5,  # Regular replication only; chaos always has $timestamp.
        "create_probability": 0.2,
        # Bound live queues and static tables together; shadows and replicas belong
        # to their queue. Moves and conversions do not consume additional slots.
        "max_table_count": 100,
        "copy_probability": 0.3,
        "move_probability": 0.3,
        "remove_probability": 0.2,
        "flush_probability": 0.5,
        # Applied once at the end: choose one queue retaining its final row from the last
        # write phase, unmount it and its hunk storages, then check sealed-hunk statistics.
        "check_hunk_statistics_probability": 1.0,
        "trim_probability": 0.1,
        "run_map_probability": 0.2,
        "run_sort_probability": 0.2,
        "run_map_reduce_probability": 0.2,
        "run_merge_probability": 0.2,
        "merge_two_tables_probability": 0.3,
        "alter_to_queue_probability": 0.1,
        "alter_to_static_probability": 0.1,
        "copy_static_table_probability": 0.1,
        "move_static_table_probability": 0.1,
        "remove_static_table_probability": 0.1,
        "write_probability": 0.3,
        # Chance to combine two queues selected for writing into one transaction.
        "multi_queue_write_probability": 0.2,
        "read_probability": 0.3,
        "write_min_batch_size": 1,
        "write_max_batch_size": 100,
        # Hunk-enabled writes force the final value of each write above
        # the inline threshold, even if the configured size range is smaller.
        "write_min_row_size": 0,
        "write_max_row_size": 2048,
        # Retry only brief transient write failures. When mount-chaos deliberately leaves a
        # queue or its hunk storage unmounted, the test makes exactly one attempt and handles
        # the resulting error as expected instead of entering this retry loop.
        "write_retry_count": 30,
        # Cap peak memory for fat writes/reads. On write, the batch still goes in a
        # single tablet transaction, but it is generated and pushed as several
        # insert_rows calls each bounded by this many bytes (insert_rows buffers its
        # whole input), so only one chunk is materialized at a time. On read, the queue
        # is pulled back in pages bounded by this data weight instead of loading whole
        # tablets into Python.
        "write_insert_chunk_bytes": 16 * 1024 * 1024,
        "read_page_max_data_weight": 16 * 1024 * 1024,
    },

    "queue_static_export": {
        # Fixed Cypress path for the persistent objects (queues, producers, shadow
        # tables, export dirs). If None, derived as "<config path>/queue_static_export_state"
        # so restarts attach to the existing objects instead of recreating them.
        "state_path": None,
        # Producer session id. Stable across restarts so the producer resumes the same
        # session (epoch is bumped, sequence_number continues).
        "session_id": "stress",
        # Named queue combinations to cover at once: {queue_name: queue_cfg}. The name (key)
        # is used verbatim as the object name (stable across config edits — no index
        # remapping when you add/remove/reorder), and at startup the existing queue's
        # structural attributes are verified against the config. Each queue_cfg has a tablet
        # count, a dict of named exports, and an "enable" flag (set it to False — here or in
        # the yson config — to skip that combination without deleting it). Optional per-queue
        # knobs: "erasure" bool, "hunks" bool (default off — the queue's value column becomes
        # a hunk column with a linked hunk storage, and its exports set
        # enable_export_from_queue_with_hunks), "commit_ordering" ("weak"|"strong"),
        # "flush_period_ms" int (overrides the global default), "auto_trim" bool. Each export
        # ({export_name: ...})
        # is either {"period": <seconds>} or {"cron": "<cron expr>"} (+ optional
        # "name_pattern", "use_upper_bound" bool). The set below is curated so every value of
        # every dimension (tablet count, erasure, commit_ordering, schedule kind,
        # use_upper_bound, custom name_pattern, flush period) shows up across several
        # combinations.
        #
        # This is a MapWithUnrecognizedChildren, so the yson config CAN add brand-new
        # combinations (or override/add fields of existing ones) under queue_static_export/
        # queues without tripping the "unrecognized option" check; it merges with the
        # defaults below (it does not replace the whole set — disable the ones you don't want
        # via "enable": %false).
        "queues": MapWithUnrecognizedChildren({
            # 1 tablet, 5m, fast flush, auto-trim ON (actively trims every period).
            "t1_5m_fast_trim": {
                "enable": True, "tablet_count": 1, "auto_trim": True,
                "exports": {"main": {"period": 300}}},
            # 1 tablet, single long 4h export, weak ordering.
            "t1_4h": {
                "enable": True, "tablet_count": 1, "auto_trim": True,
                "exports": {"main": {"period": 14400}}},
            # 2 tablets, 30m, strong commit ordering.
            "t2_30m_strong": {
                "enable": True, "tablet_count": 2, "commit_ordering": "strong", "auto_trim": True,
                "exports": {"main": {"period": 1800}}},
            # 2 tablets, slow flush (fatter chunks), several exports at once (5m/30m/4h),
            # auto-trim ON: trim must wait for ALL exports (virtual vital consumers), so it
            # barely trims while the 4h export lags.
            "t2_multi_slow_trim": {
                "enable": True, "tablet_count": 2, "auto_trim": True,
                "exports": {"fast": {"period": 300}, "mid": {"period": 1800},
                            "slow": {"period": 14400}}},
            # 3 tablets, hourly, strong ordering, auto-trim ON.
            "t3_1h_strong_trim": {
                "enable": True, "tablet_count": 3, "commit_ordering": "strong", "auto_trim": True,
                "exports": {"main": {"period": 3600}}},
            # 3 tablets, cron-scheduled export (every 5 minutes).
            "t3_cron5m": {
                "enable": True, "tablet_count": 3, "auto_trim": True,
                "exports": {"main": {"cron": "0 0/5 * * * *"}}},
            # Erasure, 4 tablets, 5m named by the upper bound, auto-trim ON.
            "t4_erasure_upper_trim": {
                "enable": True, "tablet_count": 4, "erasure": True, "auto_trim": True,
                "exports": {"main": {"period": 300, "use_upper_bound": True}}},
            # Erasure, 4 tablets, several exports (5m + 1h), strong ordering.
            "t4_erasure_multi_strong": {
                "enable": True, "tablet_count": 4, "erasure": True, "commit_ordering": "strong",
                "auto_trim": True,
                "exports": {"fast": {"period": 300}, "hourly": {"period": 3600}}},
            # 5 tablets, 5m, fast flush, strong ordering, auto-trim ON.
            "t5_5m_fast_strong_trim": {
                "enable": True, "tablet_count": 5, "commit_ordering": "strong",
                "auto_trim": True, "exports": {"main": {"period": 300}}},
            # 5 tablets, erasure, cron every 10 minutes.
            "t5_erasure_cron10m": {
                "enable": True, "tablet_count": 5, "erasure": True, "auto_trim": True,
                "exports": {"main": {"cron": "0 0/10 * * * *"}}},
            # 1 tablet, 5m with a custom strftime name_pattern (unique per second).
            "t1_5m_named_pattern": {
                "enable": True, "tablet_count": 1, "auto_trim": True,
                "exports": {"main": {"period": 300, "name_pattern": "%Y%m%d-%H%M%S"}}},
            # 2 tablets, 5m with use_upper_bound explicitly off, strong ordering, auto-trim ON.
            "t2_5m_lowerbound_strong_trim": {
                "enable": True, "tablet_count": 2, "commit_ordering": "strong", "auto_trim": True,
                "exports": {"main": {"period": 300, "use_upper_bound": False}}},
            # --- Hunk-enabled combinations. DISABLED by default (flip "enable" to %true to
            # run them). The value column becomes a hunk column backed by a linked hunk
            # storage, and exports run with enable_export_from_queue_with_hunks.
            # 1 tablet, 5m, hunks, auto-trim ON.
            "t1_5m_hunks": {
                "enable": False, "tablet_count": 1, "hunks": True, "auto_trim": True,
                "exports": {"main": {"period": 300}}},
            # 2 tablets, slow flush, hunks, several exports (5m/30m/4h).
            "t2_multi_hunks": {
                "enable": False, "tablet_count": 2, "hunks": True,
                "auto_trim": True,
                "exports": {"fast": {"period": 300}, "mid": {"period": 1800},
                            "slow": {"period": 14400}}},
            # Erasure + hunks, 4 tablets, strong ordering, 5m named by the upper bound.
            "t4_erasure_hunks": {
                "enable": False, "tablet_count": 4, "hunks": True, "erasure": True,
                "commit_ordering": "strong", "auto_trim": True,
                "exports": {"main": {"period": 300, "use_upper_bound": True}}},
        }),
        # A single large TTL (seconds) applied to EVERY export table so they do not pile up
        # forever (~2 weeks by default). Global, not per-export, and must stay >> the verify
        # cadence: a table expiring before the verifier reads it would look like a row_index
        # gap (false data-loss failure). Set to None to disable TTL entirely.
        "export_ttl_seconds": 14 * 24 * 3600,
        # For auto-trim queues, never trim rows younger than this — the queue always keeps a
        # rolling window of the most recent data (2 days by default) regardless of what has
        # already been exported/consumed. Bounds queue growth while keeping recent data.
        # Set to None to trim purely by export/consumer progress with no time floor.
        "auto_trim_retained_lifetime_seconds": 2 * 24 * 3600,
        # If verification falls behind far enough for its watermark to disappear together
        # with expired export tables, resume from this much of the newest still-available
        # history. This rebase is used only after a TTL gap; ordinary row-index gaps remain
        # hard verification failures. Must be shorter than export_ttl_seconds.
        "verification_history_seconds": 24 * 3600,
        # Auto-flush period (ms) for the queue's dynamic stores. Five minutes keeps the
        # number of tiny chunks under control while remaining below the shortest export
        # period used by the test.
        "flush_period_ms": 300000,
        # Probability of additionally forcing an explicit flush (freeze/unfreeze) of a
        # queue after a write round.
        "flush_probability": 0.3,
        "write_min_batch_size": 1,
        "write_max_batch_size": 100,
        "write_min_row_size": 512,
        "write_max_row_size": 2048,
        # How many times a single write transaction is retried on transient tablet errors
        # before the failure propagates and fails the run. Deliberately modest: brief
        # blips (cell re-election, etc.) are ridden out, but a persistently unwritable
        # queue is a real problem we must surface — not retry on forever.
        "write_retry_count": 30,
        # Alert (fail the run) when the Queue Agent stops creating exports: a period-P
        # export must produce a new table at least every P * factor + slack. Set factor to 0
        # to disable. Cron exports are monitored only when their interval can be parsed.
        "export_staleness_factor": 3,
        "export_staleness_slack_seconds": 120,
        # Fallback expected interval (seconds) for a cron export whose period we cannot parse,
        # so staleness is still monitored (with a warning) instead of silently skipped.
        # Deliberately large (1 day) — we'd rather under-alert on exotic crons than falsely
        # fail a genuinely long one. Set "expected_interval_seconds" on the export to pin it
        # exactly (tight monitoring), or this to None to skip monitoring unparseable crons.
        "cron_default_interval_seconds": 86400,
        # Fail the run if verification gets stuck: there are export tables we have not yet
        # verified and the watermark has not advanced for this many seconds while exports keep
        # being created (e.g. an export table is persistently unreadable, which would otherwise
        # be retried silently forever). Set to 0 to disable.
        # Verifying a single fat 30m/4h export table (read + shadow comparison) can take
        # well over ten minutes on a loaded cluster. The watermark advances only after the
        # whole table succeeds, so a shorter watchdog produces false positives.
        "verify_stall_seconds": 2 * 3600,
        # How often (seconds) to sweep the export directories and verify new tables.
        "verify_period_seconds": 30,
        # Sleep between write rounds.
        "iteration_sleep_seconds": 5,
        # If set, the test loops until this many seconds elapse instead of using
        # size.iterations. Use this to drive long soak runs (e.g. > 4h for the 4h export).
        "max_run_duration_seconds": None,
    },

    "replicated": {
        "min_sync_replicas": 1,
        "max_sync_replicas": None,
        "switch_replica_modes": False,
        "enable_replicated_table_tracker": False,
        "mount_unmount_replicas": BoolVariable(VariationPolicy.PickRandom),
    },

    "schema": {
        "fixed": None,
        "key_column_count": None,
        "value_column_count": None,
        "key_column_types": None,
        "value_column_types": None,
        "allow_aggregates": True,
        "max_inline_hunk_size": None,
    },

    "extra_attributes": MapWithUnrecognizedChildren(),

    "retries": {
        "interval": 15,
        "count": 4,
    },

    "testing": {
        "skip_generation": False,
        "skip_write": False,
        "skip_verify": False,
        "skip_lookup": False,
        "skip_select": False,
        "skip_group_by": True,
        "ignore_failed_mr": False,
    },

    "ipv4": False
}

group_by_spec = merge_specs(spec_template, {
    "table_type": "sorted",
    "chunk_format": Variable(["table_versioned_simple", "table_versioned_columnar", "table_versioned_slim"], VariationPolicy.PickRandom),
    "in_memory_mode": "none",
    "erasure_codec": "none",
    "hunk_erasure_codec": "none",

    "size": {
        "tablet_count": 1,
    },

    "prepare_table_via_alter": False,

    "sorted": {
        "enable_lookup_hash_table": False,
        "enable_data_node_lookup": False,
        "write_policy": "insert_rows",
    },

    "testing": {
        "skip_lookup": True,
        "skip_select": False,
        "skip_group_by": False,
    },

    "ordered": None,
    "replicated": Opaque(),
})

simple_sorted_spec = merge_specs(spec_template, {
    "table_type": "sorted",
    "chunk_format": Variable(["table_versioned_simple", "table_versioned_columnar", "table_versioned_slim"], VariationPolicy.PickRandom),
    "in_memory_mode": "none",
    "erasure_codec": "none",
    "hunk_erasure_codec": "none",

    "size": {
        "tablet_count": 1,
    },

    "prepare_table_via_alter": False,

    "sorted": {
        "enable_lookup_hash_table": False,
        "enable_data_node_lookup": False,
        "write_policy": "insert_rows",
    },

    "ordered": None,
    "replicated": Opaque(),
})

simple_ordered_spec = merge_specs(spec_template, {
    "table_type": "ordered",
    "chunk_format": Variable(["table_versioned_simple", "table_versioned_columnar", "table_versioned_slim"], VariationPolicy.PickRandom),
    "in_memory_mode": "none",
    "erasure_codec": "none",
    "hunk_erasure_codec": "none",

    "size": {
        "tablet_count": 1,
    },

    "prepare_table_via_alter": False,

    "ordered": {
    },

    "sorted": None,
    "replicated": Opaque(),
})

indexed_sorted_spec = merge_specs(spec_template, {
    "table_type": "sorted",
    "chunk_format": "table_versioned_indexed",
    "in_memory_mode": "none",
    "erasure_codec": "none",
    "hunk_erasure_codec": "none",
    "compression_codec": "none",

    "size": {
        "tablet_count": 1,
    },

    "prepare_table_via_alter": False,

    "sorted": {
        "enable_lookup_hash_table": False,
        "enable_data_node_lookup": BoolVariable(VariationPolicy.PickRandom),
        "enable_hash_chunk_index_for_lookup": BoolVariable(VariationPolicy.PickRandom),
        "write_policy": "insert_rows",
    },

    "ordered": None,
    "replicated": Opaque(),
})

presets = {
    "full": spec_template,
    "simple_sorted": simple_sorted_spec,
    "simple_ordered": simple_ordered_spec,
    "indexed_sorted": indexed_sorted_spec,
    "group_by": group_by_spec,
}

##################################################################

simple_schema_mixin = lambda: {
    "schema": {
        "key_column_count": 2,
        "value_column_count": 1,
        "key_column_types": ["int64"],
        "value_column_types": ["string"],
    }
}

tiny_size_mixin = lambda: {
    "size": {
        "key_count": 1000,
        "data_weight": None,
        "job_count": 1,
        "tablet_count": 1,
    }
}

small_size_mixin = lambda: {
    "size": {
        "key_count": None,
        "data_weight": 50 * 2**20,
        "job_count": 5,
        "tablet_count": 1,
    }
}

medium_size_mixin = lambda: {
    "size": {
        "key_count": None,
        "data_weight": 2**30,
        "data_weight_per_data_job": 20 * 2**20,
        "job_count": 40,
        "tablet_count": 2,
    }
}

large_size_mixin = lambda: {
    "size": {
        "key_count": None,
        "data_weight": 20 * 2**30,
        "data_weight_per_data_job": 100 * 2**20,
        "job_count": 400,
        "tablet_count": 4,
    }
}

huge_size_mixin = lambda: {
    "size": {
        "key_count": None,
        "data_weight": 80 * 2**30,
        "data_weight_per_data_job": 100 * 2**20,
        "job_count": 1000,
        "tablet_count": 10,
    },
    "prepare_table_via_alter": True,
}

no_retries_mixin = lambda: {
    "retries": {
        "interval": 5,
        "count": 1,
    },
}

full_retries_mixin = lambda: {
    "retries": {
        "interval": 15,
        "count": 40,
    },
}

ipv4_mixin = lambda: {
    "ipv4": True,
}

mixins = {
    "simple_schema": simple_schema_mixin,
    "tiny": tiny_size_mixin,
    "small": small_size_mixin,
    "medium": medium_size_mixin,
    "large": large_size_mixin,
    "huge": huge_size_mixin,
    "no_retries": no_retries_mixin,
    "full_retries": full_retries_mixin,
    "ipv4": ipv4_mixin,
}

# Check all mixins could be successfully merged.
for mixin in mixins.values():
    merge_specs(spec_template, mixin())

##################################################################

class Spec():
    def __init__(self, dct):
        self.dct = dct

    def __getattr__(self, key):
        if key in self.dct:
            value = self.dct[key]
            return Spec(value) if isinstance(value, dict) else value
        raise AttributeError(key)

    def to_dict(self):
        return copy.deepcopy(self.dct)

    # Helpers for accessing attributes that may be calculated implicitly.
    def get_write_user_slot_count(self):
        if self.size.write_user_slot_count is not None:
            return self.size.write_user_slot_count
        if self.size.bundle_node_count is not None:
            return self.size.bundle_node_count * self.write_user_slots_per_node
        return None

    def get_read_user_slot_count(self):
        if self.size.read_user_slot_count is not None:
            return self.size.read_user_slot_count
        if self.size.bundle_node_count is not None:
            return self.size.bundle_node_count * self.read_user_slots_per_node
        return None

    def get(self, key, default_value=None):
        return self.dct.get(key, default_value)

##################################################################

def get_spec_preset_names():
    return presets.keys()

def get_spec_preset(name):
    return presets[name]

def get_mixin(name, *args, **kwargs):
    return mixins[name](*args, **kwargs)

##################################################################

def spec_from_yson(preset, mixins, yson_dict):
    spec = presets[preset]

    # TODO: Support custom args for mixins.
    for mixin_name in mixins:
        spec = merge_specs(spec, get_mixin(mixin_name))

    def _unroll_variables(obj):
        if isinstance(obj, yson.YsonList) and obj.attributes.get("any"):
            return Variable(obj, policy=VariationPolicy.PickRandom)
        elif isinstance(obj, yson.YsonList) and "weighted_any" in obj.attributes:
            weights = obj.attributes["weighted_any"]
            assert isinstance(weights, yson.YsonList)
            assert len(weights) == len(obj)
            return Variable(obj, policy=VariationPolicy.PickRandom, weights=weights)
        elif isinstance(obj, dict):
            return {k: _unroll_variables(v) for k, v in obj.items()}
        else:
            if hasattr(obj, "attributes"):
                obj.attributes = {}
            return obj

    custom_spec = _unroll_variables(yson_dict)

    return merge_specs(spec, custom_spec)

##################################################################

if __name__ == "__main__":
    pprint(simple_sorted_spec)
