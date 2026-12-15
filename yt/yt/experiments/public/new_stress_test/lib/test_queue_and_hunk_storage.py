from .logger import logger

import yt.wrapper as yt
import yt.yson as yson

from yt.wrapper.retries import run_with_retries
from yt.wrapper.config import get_config

from yt.common import YT_NULL_TRANSACTION_ID, YtError, wait
from lib.schema import RandomStringGenerator

from contextlib import contextmanager
import copy
import logging
import random
import time


RSG = RandomStringGenerator()

# Durations below are in milliseconds, as expected by the client configuration.
MASTER_RETRY_TIMEOUT = 5 * 60 * 1000
MASTER_TRANSACTION_TIMEOUT = 2 * MASTER_RETRY_TIMEOUT

TABLET_RETRY_TIMEOUT = 3 * 60 * 1000
TABLET_READY_TIMEOUT = 4 * 60 * 1000
TABLET_RETRY_BACKOFF = 100

HUNK_CHUNK_SEAL_TIMEOUT = 5 * 60 * 1000
HUNK_CHUNK_SEAL_CHECK_PERIOD = 1000

# Initialized for each run; tablet requests must not inherit the master outage budget.
master_client = None
tablet_client = None


def create_master_client(config):
    config = copy.deepcopy(config)
    config["driver_config"]["retrying_channel"] = {
        "retry_timeout": MASTER_RETRY_TIMEOUT,
        # Let the deadline, rather than the default ten attempts, bound retries.
        "retry_attempts": MASTER_RETRY_TIMEOUT // 1000 + 1,
    }
    config["proxy"]["retries"]["total_timeout"] = MASTER_RETRY_TIMEOUT
    # RPC retries already handle transport errors. These master-specific errors
    # can also arrive without a nested transport error during master recovery.
    config["proxy"]["retries"]["additional_retriable_error_codes"].extend([
        218,  # MasterDisconnected
        712,  # MasterCommunicationFailed
    ])
    # The default ping period is lifetime / 3. Leave room for that gap followed
    # by a full master outage, including in transactions opened by read/write_table.
    config["transaction_timeout"] = MASTER_TRANSACTION_TIMEOUT
    config["tablets_ready_timeout"] += MASTER_RETRY_TIMEOUT
    return yt.YtClient(config=config)


def create_tablet_client(config):
    config = copy.deepcopy(config)
    config["backend"] = "rpc"
    config["driver_config"] = {"enable_retries": True}
    config["dynamic_table_retries"]["backoff"] = {
        "policy": "constant_time", "constant_time": TABLET_RETRY_BACKOFF}
    config["dynamic_table_retries"]["total_timeout"] = TABLET_RETRY_TIMEOUT
    config["tablets_ready_timeout"] = TABLET_READY_TIMEOUT
    return yt.YtClient(config=config)


def _get_external_cell_tag(path):
    return master_client.get(f"{path}/@", attributes=["external_cell_tag"]).get("external_cell_tag")


def simple_mapper(input_row):
    yield {"key": input_row["key"], "value": input_row["value"]}


def simple_reducer(key, input_row_iterator):
    for input_row in input_row_iterator:
        yield {"key": key["key"], "value": input_row["value"]}


class MountState:
    def __init__(self, tablet_count):
        self.tablet_count = tablet_count
        self.is_mounted_tablet = [False] * tablet_count
        self.is_sync = [True] * tablet_count

    def _is_relevant_tablet(self, tablet_index, is_mount, sync):
        result = True
        if is_mount:
            result = result and self.is_mounted_tablet[tablet_index]
        else:
            result = result and not self.is_mounted_tablet[tablet_index]

        if sync:
            result = result and self.is_sync[tablet_index]
        else:
            result = result and not self.is_sync[tablet_index]
        return result

    def has_mounted_tablet(self, sync=None):
        if sync is None:
            return True in self.is_mounted_tablet
        else:
            return True in [self._is_relevant_tablet(tablet_index, True, sync) for tablet_index in range(self.tablet_count)]

    def has_unmounted_tablet(self, sync=None):
        if sync is None:
            return False in self.is_mounted_tablet
        else:
            return True in [self._is_relevant_tablet(tablet_index, False, sync) for tablet_index in range(self.tablet_count)]

    def get_mounted_tablet_indexes(self, tablet_index, sync):
        return self._get_mounted_tablet_indexes_impl(True, tablet_index, sync)

    def get_unmounted_tablet_indexes(self, tablet_index, sync):
        return self._get_mounted_tablet_indexes_impl(False, tablet_index, sync)

    def _get_mounted_tablet_indexes_impl(self, is_mount, tablet_index, sync):
        tablets = [tablet_index] if tablet_index is not None else list(range(self.tablet_count))
        return [tablet_index for tablet_index in tablets if self._is_relevant_tablet(tablet_index, is_mount, sync)]

    def mount(self, tablet_index, sync=True):
        self._mount_impl(True, tablet_index, sync)

    def unmount(self, tablet_index, sync=True):
        self._mount_impl(False, tablet_index, sync)

    def _mount_impl(self, is_mount, tablet_index, sync):
        if not tablet_index is not None:
            self.is_mounted_tablet = [is_mount] * self.tablet_count
            self.is_sync = [sync] * self.tablet_count
        else:
            self.is_mounted_tablet[tablet_index] = is_mount
            self.is_sync[tablet_index] = sync


def wait_for_pending_mounts(obj, tablet_index):
    pending_tablet_indexes = obj.mount_state.get_mounted_tablet_indexes(tablet_index, sync=False)
    if pending_tablet_indexes:
        logger.info(f"Waiting for tablets {pending_tablet_indexes} of {obj.path} to mount")
        wait_for_tablet_state(obj.path, pending_tablet_indexes, "mounted")
        for pending_tablet_index in pending_tablet_indexes:
            obj.mount_state.mount(pending_tablet_index)


def wait_for_pending_unmounts(obj, tablet_index):
    pending_tablet_indexes = obj.mount_state.get_unmounted_tablet_indexes(tablet_index, sync=False)
    if pending_tablet_indexes:
        logger.info(f"Waiting for tablets {pending_tablet_indexes} of {obj.path} to unmount")
        obj.wait_for_unmount(pending_tablet_indexes)


def wait_for_tablet_condition(predicate, error_message, client):
    config = client.config
    wait(
        predicate,
        error_message=error_message,
        timeout=config["tablets_ready_timeout"] / 1000,
        sleep_backoff=config["tablets_check_interval"] / 1000,
    )


def wait_for_tablet_state(path, tablet_indexes, state):
    def _tablets_ready():
        tablets = master_client.get(f"{path}/@tablets")
        return all(
            tablets[tablet_index]["state"] == state
            for tablet_index in tablet_indexes
        )

    wait_for_tablet_condition(
        _tablets_ready,
        error_message=f"Tablets of {path} did not become {state}",
        client=master_client,
    )


@contextmanager
def sync_unmount_queue_temporarily(queue):
    # These flags describe target states, including mounts/unmounts still in progress.
    mounted_tablet_indexes = [
        index for index, mounted in enumerate(queue.mount_state.is_mounted_tablet) if mounted
    ]
    if mounted_tablet_indexes or queue.mount_state.has_unmounted_tablet(sync=False):
        queue.unmount()
    try:
        yield
    finally:
        for tablet_index in mounted_tablet_indexes:
            queue.mount(tablet_index=tablet_index, sync=False)
        wait_for_pending_mounts(queue, tablet_index=None)


def wait_for_hunk_storage_unmounts(tablets_by_storage):
    pending = {storage: indexes for storage, indexes in tablets_by_storage.items() if indexes}
    if not pending:
        return

    def _unmounted():
        for storage, tablet_indexes in list(pending.items()):
            tablets = master_client.get(f"{storage.path}/@tablets")
            tablets = [tablets[index] for index in tablet_indexes]
            storage._async_unmount_locking_queue_tablets(tablets)
            if all(tablet["state"] == "unmounted" for tablet in tablets):
                for tablet_index in tablet_indexes:
                    storage.mount_state.unmount(tablet_index)
                del pending[storage]
        return not pending

    paths = ", ".join(storage.path for storage in pending)
    # Locks may appear after the first orchid snapshot, before unmount reaches the node.
    wait_for_tablet_condition(
        _unmounted,
        error_message=f"Tablets of hunk storages {paths} did not become unmounted",
        client=master_client,
    )


# Inline hunk threshold for the queue's value column. Values at least this large are
# stored in the linked hunk storage; smaller ones stay inline. Kept as a single
# constant so every schema that should produce hunks agrees on the value.
MAX_INLINE_HUNK_SIZE = 512
DATA_TABLE_READ_BATCH_SIZE = 100
DATA_TABLE_WRITE_BATCH_SIZE = 20_000

HUNK_STORAGE_ERASURE_ATTRIBUTES = {
    "erasure_codec": "reed_solomon_3_3",
    "replication_factor": 1,
    "read_quorum": 4,
    "write_quorum": 5,
}

QUEUE_SCHEMA = [
    {"name": "key", "type": "string"},
    {"name": "value", "type": "string", "max_inline_hunk_size": MAX_INLINE_HUNK_SIZE},
    {"name": "$cumulative_data_weight", "type": "int64"},
]

# Same columns as QUEUE_SCHEMA without max_inline_hunk_size. Used for regular
# replicated queues without hunks and the chaos table owner.
QUEUE_SCHEMA_NO_HUNKS = [
    {"name": "key", "type": "string"},
    {"name": "value", "type": "string"},
    {"name": "$cumulative_data_weight", "type": "int64"},
]

# Schema applied to the result of single-source operations that produce sorted output
# (sort, map_reduce-by-key). Pre-creating with a strict schema avoids YT's default
# strict=false for op outputs on dynamic inputs.
SORTED_KV_SCHEMA = [
    {"name": "key", "type": "string", "sort_order": "ascending"},
    {"name": "value", "type": "string", "sort_order": "ascending"},
]

KEY_SORTED_KV_SCHEMA = [
    {"name": "key", "type": "string", "sort_order": "ascending"},
    {"name": "value", "type": "string"},
]

UNSORTED_KV_SCHEMA = [
    {"name": "key", "type": "string"},
    {"name": "value", "type": "string"},
]

QUEUE_DATA_SCHEMA = [
    {"name": "tablet_index", "type": "int64", "sort_order": "ascending"},
    {"name": "row_index", "type": "int64", "sort_order": "ascending"},
    {"name": "key", "type": "string"},
    {"name": "value", "type": "string"},
    {"name": "cumulative_data_weight", "type": "int64"},
]

STATIC_DATA_SCHEMA = [
    {"name": "key", "type": "string", "sort_order": "ascending"},
    {"name": "value", "type": "string", "sort_order": "ascending"},
]


def _get_row_data_weight(row):
    # Ordered rows count a row marker and the stored int64, excluding routing indices.
    return 1 + 8 + sum(
        len(row[column].encode("utf-8")) if isinstance(row[column], str) else len(row[column])
        for column in ("key", "value")
    )


HISTORY_KINDS = (
    "copy", "move", "sort", "merge", "map", "map_reduce",
    "merge_with", "alter_to_static", "alter_to_queue",
)


def _new_history():
    return {k: 0 for k in HISTORY_KINDS}


def _format_history(history):
    nonzero = {k: v for k, v in history.items() if v > 0}
    if not nonzero:
        return "{}"
    return "{" + ", ".join(f"{k}={v}" for k, v in nonzero.items()) + "}"


def _derive_history(parent, op_kind):
    new = copy.deepcopy(parent)
    new[op_kind] = new.get(op_kind, 0) + 1
    return new


def _combine_histories(a, b):
    combined = _new_history()
    for h in (a, b):
        for k, v in h.items():
            combined[k] = combined.get(k, 0) + v
    return combined


class TableBase:
    def __init__(self, base_path, name, history=None):
        self.name = name
        self.base_path = base_path
        self.path = f"{base_path}/{name}"
        self.data_path = f"{base_path}/{name}.data"
        self.history = history if history is not None else _new_history()

    def get_expected_rows(self):
        raise NotImplementedError

    def _check_rows(self, expected_rows, actual_rows, table_path, rows_descr):
        if len(actual_rows) != len(expected_rows):
            raise YtError(f"Data table {self.data_path} contains {len(expected_rows)} rows but {rows_descr} {table_path} contains {len(actual_rows)} rows")

        for expected_row, actual_row in zip(expected_rows, actual_rows):
            if expected_row["value"] != actual_row["value"]:
                raise YtError(f"Row with value '{expected_row['value']}' was expected in the {rows_descr} {table_path} but value '{actual_row['value']}' was read")

            if expected_row["key"] != actual_row["key"]:
                raise YtError(f"Row with key '{expected_row['key']}' was expected in the {rows_descr} {table_path} but key '{actual_row['key']}' was read")

    def _create_static_data_table(self, data_path, rows):
        master_client.create("table", data_path, attributes={"schema": STATIC_DATA_SCHEMA})
        if rows:
            master_client.write_table(data_path, [
                {
                    "key": row["key"],
                    "value": row["value"],
                }
                for row in rows
            ])

    def _validate_static_result(self, result_path, result_data_path, descr, actual_rows=None):
        # Static operation results may have a different row order.
        if actual_rows is None:
            actual_rows = master_client.read_table(result_path)
        actual_rows = sorted(
            actual_rows,
            key=lambda r: (r["key"], r["value"]),
        )
        expected_rows = sorted(
            master_client.read_table(result_data_path),
            key=lambda r: (r["key"], r["value"]),
        )
        self._check_rows(expected_rows, actual_rows, result_path, descr)

    def _next_result_name(self, op_kind):
        return f"{self.name}.{op_kind}_result.{RSG.generate(8)}"

    def _input_path(self):
        # Project to (key, value) so queue inputs (which carry $cumulative_data_weight)
        # match strict (key, value) result schemas. No-op for static inputs.
        return master_client.TablePath(self.path, columns=["key", "value"])

    def _get_operation_expected_rows(self, input_path):
        return self.get_expected_rows()

    def _create_operation_output(self, path, schema):
        # Operation outputs may later become queues and link to the shared hunk storages.
        attributes = {"schema": schema}
        cell_tag = _get_external_cell_tag(self.path)
        if cell_tag is not None:
            attributes["external_cell_tag"] = cell_tag
        master_client.create("table", path, attributes=attributes)

    def _run_op_and_register(self, op_kind, output_schema, run_op_fn):
        result_name = self._next_result_name(op_kind)
        result_path = f"{self.base_path}/{result_name}"
        result_data_path = f"{self.base_path}/{result_name}.data"
        new_history = _derive_history(self.history, op_kind)

        logger.info(f"Running {op_kind} on {self.path} (result: {result_path}, new history: {_format_history(new_history)})")

        # _input_path() may choose a different replica each time; reuse one selection
        # for the snapshot lock, expected rows, and operation.
        input_path = self._input_path()
        with master_client.Transaction():
            # Keep the retained prefix stable while building expectations and fetching chunks.
            master_client.lock(str(input_path), mode="snapshot")
            # Queue expectations read metadata under this snapshot, then use a null
            # transaction context for shadow-table selects while keeping the lock held.
            expected_rows = sorted(
                self._get_operation_expected_rows(input_path),
                key=lambda r: (r["key"], r["value"]),
            )

            # Pre-create the result with an explicit strict schema. Operations on
            # dynamic inputs default to strict=false, which would later block
            # alter_to_queue (dynamic tables require strict=true and alter cannot
            # tighten strict).
            self._create_operation_output(result_path, output_schema)
            run_op_fn(input_path, result_path)
            self._create_static_data_table(result_data_path, expected_rows)

        self._validate_static_result(result_path, result_data_path, f"{op_kind} result")

        return StaticTable(self.base_path, result_name, history=new_history)

    def _run_sort(self):
        return self._run_op_and_register(
            "sort",
            SORTED_KV_SCHEMA,
            lambda src, dst: master_client.run_sort(src, dst, sort_by=["key", "value"]),
        )

    def _run_merge(self):
        mode = random.choice(["ordered", "unordered"])
        combine_chunks = random.choice([True, False])
        force_transform = random.choice([True, False])
        return self._run_op_and_register(
            "merge",
            UNSORTED_KV_SCHEMA,
            lambda src, dst: master_client.run_merge(
                src, dst,
                mode=mode,
                spec={"combine_chunks": combine_chunks, "force_transform": force_transform},
            ),
        )

    def _run_map_reduce(self):
        return self._run_op_and_register(
            "map_reduce",
            KEY_SORTED_KV_SCHEMA,
            lambda src, dst: master_client.run_map_reduce(
                mapper=None, reducer=simple_reducer,
                reduce_by=["key"], sort_by=["key"],
                source_table=src, destination_table=dst,
            ),
        )

    def _run_map(self):
        ordered = random.choice([False, True])
        return self._run_op_and_register(
            "map",
            UNSORTED_KV_SCHEMA,
            lambda src, dst: master_client.run_map(
                simple_mapper,
                source_table=src, destination_table=dst,
                ordered=ordered,
            ),
        )

    def run_operations(self, spec, max_results=None):
        cfg = spec.queue_and_hunk_storage
        # Register each successful output before another operation can fail.
        for probability, run_operation in (
            (cfg.run_sort_probability, self._run_sort),
            (cfg.run_merge_probability, self._run_merge),
            (cfg.run_map_reduce_probability, self._run_map_reduce),
            (cfg.run_map_probability, self._run_map),
        ):
            if max_results is not None and max_results <= 0:
                return
            if random.random() < probability:
                yield run_operation()
                if max_results is not None:
                    max_results -= 1

    def merge_with(self, other, result_name=None):
        if result_name is None:
            result_name = f"{self.name}.merge_with.{other.name}.{RSG.generate(8)}"
        result_path = f"{self.base_path}/{result_name}"
        result_data_path = f"{self.base_path}/{result_name}.data"

        mode = random.choice(["ordered", "unordered"])
        combine_chunks = random.choice([True, False])
        force_transform = random.choice([True, False])

        new_history = _combine_histories(self.history, other.history)
        new_history["merge_with"] = new_history.get("merge_with", 0) + 1

        logger.info(
            f"Merging {self.path} and {other.path} into {result_path} "
            f"(mode: {mode}, new history: {_format_history(new_history)})"
        )

        # Project both inputs to (key, value) — queue has $cumulative_data_weight, static does not.
        input_paths = [self._input_path(), other._input_path()]

        with master_client.Transaction():
            for input_path in input_paths:
                master_client.lock(str(input_path), mode="snapshot")
            # Queue expectations read metadata under these snapshots, then use a null
            # transaction context for shadow-table selects while keeping the locks held.
            expected_rows = sorted(
                self._get_operation_expected_rows(input_paths[0]) +
                other._get_operation_expected_rows(input_paths[1]),
                key=lambda r: (r["key"], r["value"]),
            )

            self._create_operation_output(result_path, UNSORTED_KV_SCHEMA)
            master_client.run_merge(
                input_paths, result_path,
                mode=mode,
                spec={"combine_chunks": combine_chunks, "force_transform": force_transform},
            )
            self._create_static_data_table(result_data_path, expected_rows)

        self._validate_static_result(result_path, result_data_path, "merge_with result")

        return StaticTable(self.base_path, result_name, history=new_history)


class Queue(TableBase):
    def __init__(
        self, base_path, name, tablet_count, history=None, replicas_plan=None,
        cluster_name=None, replicated_table_hunks=False, with_timestamp=False,
    ):
        super().__init__(base_path, name, history=history)
        self.hunk_storage_name = None
        self.mount_state = MountState(tablet_count)
        self.tablet_count = tablet_count
        self.written_row_count = [0] * tablet_count
        self.trimmed_row_counts = [0] * tablet_count
        self.pruned_data_row_counts = [0] * tablet_count
        self.cumulative_data_weights = [0] * tablet_count
        assert not with_timestamp or replicas_plan is not None
        self.with_timestamp = with_timestamp

        # replicas_plan is None for plain queues, or a list of {"mode", "hunks", "preserve_timestamps"} plans.
        # For replicated queues, self.path is the source receiving writes;
        # self.replicas describes the ordered tables serving reads. The source and hunk
        # replicas own their storages independently of the shared hunk_storages registry.
        self.replicas_plan = replicas_plan
        self.replicated = replicas_plan is not None
        self.replication_source = {
            "path": self.path,
            "hunks": replicated_table_hunks,
            "hunk_storage_name": None,
        } if self.replicated else None
        self.replicas = []
        self.cluster_name = cluster_name

    def create(self, attributes, erasure):
        if self.replicated:
            self._create_replicated(attributes, erasure)
        else:
            attributes = copy.deepcopy(attributes)
            attributes["dynamic"] = True
            attributes["enable_dynamic_store_read"] = True
            attributes["schema"] = QUEUE_SCHEMA
            attributes["tablet_count"] = self.tablet_count

            if erasure:
                attributes["erasure_codec"] = "isa_reed_solomon_6_3"

            logger.info(f"Creating queue {self.path}")
            master_client.create("table", self.path, attributes=attributes)

        self.create_data_table()

    def _replica_path(self, index):
        return f"{self.base_path}/{self.name}.replica_{index}"

    def _create_table_hunk_storage(self, table_path, hunk_storage_path, *, erasure):
        attributes = {"tablet_count": random.randint(1, 5)}
        if erasure:
            attributes.update(HUNK_STORAGE_ERASURE_ATTRIBUTES)
        cell_tag = _get_external_cell_tag(table_path)
        if cell_tag is not None:
            attributes["external_cell_tag"] = cell_tag

        logger.info(f"Creating hunk storage {hunk_storage_path} for table {table_path}")
        hunk_storage_id = master_client.create(
            "hunk_storage", hunk_storage_path, attributes=attributes)
        master_client.mount_table(hunk_storage_path, sync=True)
        return hunk_storage_id

    def _create_replicated(self, attributes, erasure):
        logger.info(
            f"Creating replicated queue {self.path} with replicas {self.replicas_plan}, erasure: {erasure}")

        source = self.replication_source
        source["erasure"] = erasure
        replicated_table_attributes = copy.deepcopy(attributes)
        # Replicas generate their own system column; async replication must not write it.
        source_schema = [
            column for column in (QUEUE_SCHEMA if source["hunks"] else QUEUE_SCHEMA_NO_HUNKS)
            if column["name"] != "$cumulative_data_weight"
        ]
        if self.with_timestamp:
            source_schema.append({"name": "$timestamp", "type": "uint64"})
        replicated_table_attributes.update({
            "dynamic": True,
            "schema": source_schema,
            "tablet_count": self.tablet_count,
            "in_memory_mode": "none",
        })
        # Replication logs cannot be mounted in memory, including via mount_config overrides.
        mount_config = replicated_table_attributes.setdefault("mount_config", {})
        mount_config.pop("in_memory_mode", None)
        # Async replicas must keep the shadow table's per-tablet row numbering.
        replicated_table_attributes.pop("preserve_tablet_index", None)
        mount_config["preserve_tablet_index"] = True
        if erasure:
            replicated_table_attributes["erasure_codec"] = "isa_reed_solomon_6_3"
        master_client.create("replicated_table", self.path, attributes=replicated_table_attributes)
        cell_tag = _get_external_cell_tag(self.path)
        if cell_tag is not None:
            attributes = dict(attributes, external_cell_tag=cell_tag)
        self.replica_attributes = copy.deepcopy(attributes)
        if source["hunks"]:
            source["hunk_storage_name"] = f"{self.name}.hunk_storage"
            hunk_storage_id = self._create_table_hunk_storage(
                self.path, f"{self.path}.hunk_storage", erasure=erasure)
            master_client.set(f"{self.path}/@hunk_storage_id", hunk_storage_id)
        master_client.mount_table(self.path, sync=True)

        for plan in self.replicas_plan:
            self._create_replica(plan, erasure, [0] * self.tablet_count, [0] * self.tablet_count)

        self.mount_state.mount(tablet_index=None)

    def _create_replica(self, plan, erasure, start_row_indexes, cumulative_data_weights):
        index = len(self.replicas)
        replica_path = self._replica_path(index)
        replica_id = self._create_replica_id(plan, replica_path, start_row_indexes)
        hunk_storage_name = self._create_replica_table(
            plan, replica_path, replica_id, erasure, start_row_indexes, cumulative_data_weights)
        master_client.alter_table_replica(replica_id, enabled=True)

        self.replicas.append({
            "index": index,
            "path": replica_path,
            "replica_id": replica_id,
            "mode": plan["mode"],
            "hunks": plan["hunks"],
            "erasure": erasure,
            "hunk_storage_name": hunk_storage_name,
            "trimmed_row_counts": list(start_row_indexes),
        })

    def _create_replica_id(self, plan, replica_path, start_row_indexes):
        assert self.cluster_name is not None
        return master_client.create("table_replica", attributes={
            "table_path": self.path,
            "cluster_name": self.cluster_name,
            "replica_path": replica_path,
            "mode": plan["mode"],
            "enable_replicated_table_tracker": False,
            "start_replication_row_indexes": start_row_indexes,
            "preserve_timestamps": plan.get("preserve_timestamps", True),
        })

    def _replica_schema(self, plan):
        return QUEUE_SCHEMA if plan["hunks"] else QUEUE_SCHEMA_NO_HUNKS

    def _create_replica_table(
        self, plan, replica_path, replica_id, erasure, start_row_indexes, cumulative_data_weights,
    ):
        replica_attributes = copy.deepcopy(self.replica_attributes)
        schema = copy.deepcopy(self._replica_schema(plan))
        if self.with_timestamp:
            schema.append({"name": "$timestamp", "type": "uint64"})
        replica_attributes.update({
            "dynamic": True,
            "enable_dynamic_store_read": True,
            "upstream_replica_id": replica_id,
            "schema": schema,
            "tablet_count": self.tablet_count,
            "trimmed_row_counts": start_row_indexes,
            "cumulative_data_weights": cumulative_data_weights,
        })
        if erasure:
            replica_attributes["erasure_codec"] = "isa_reed_solomon_6_3"

        master_client.create("table", replica_path, attributes=replica_attributes)
        hunk_storage_name = None
        if plan["hunks"]:
            hunk_storage_path = f"{replica_path}.hunk_storage"
            hunk_storage_name = hunk_storage_path.rsplit("/", 1)[-1]
            hunk_storage_id = self._create_table_hunk_storage(
                replica_path, hunk_storage_path, erasure=erasure)
            master_client.set(f"{replica_path}/@hunk_storage_id", hunk_storage_id)

        master_client.mount_table(replica_path, sync=True)
        return hunk_storage_name

    def add_replica(self, plan):
        assert self.replicated
        logger.info(
            f"Adding replica to {self.path} (plan: {plan}, "
            f"row indexes: {self.written_row_count}, weights: {self.cumulative_data_weights})")
        self._create_replica(
            plan, self.replication_source["erasure"],
            list(self.written_row_count), list(self.cumulative_data_weights),
        )

    def _input_path(self):
        path = self.path
        if self.replicated:
            # Give async replicas the same operation coverage even in mixed plans.
            replica = random.choice(self.replicas)
            path = replica["path"]
            if replica["mode"] == "async":
                self._wait_for_written_rows(path, list(range(self.tablet_count)))
        return master_client.TablePath(path, columns=["key", "value"])

    def set_replica_mode(self, replica, mode):
        # Promotion must start from a caught-up replica. Its master attribute alone
        # does not acknowledge that the source tablets have applied the new mode.
        self._wait_for_written_rows(replica["path"], list(range(self.tablet_count)))
        logger.info(f"Setting replica {replica['path']} mode={mode}")
        master_client.alter_table_replica(replica["replica_id"], mode=mode)
        self._wait_for_replica_mode(replica, mode)
        replica["mode"] = mode

    def _wait_for_replica_mode(self, replica, mode):
        def applied():
            tablets = master_client.get(f"{self.path}/@tablets")
            return all(
                master_client.get(
                    f"//sys/tablets/{tablet['tablet_id']}/orchid/replicas/{replica['replica_id']}/mode") == mode
                for tablet in tablets
            )

        wait_for_tablet_condition(
            applied,
            error_message=f"Replica {replica['path']} did not switch to {mode}",
            client=master_client,
        )

    def _sync_replica_paths(self):
        if not self.replicated:
            return [self.path]
        return [replica["path"] for replica in self.replicas if replica["mode"] == "sync"]

    def _read_paths(self):
        if not self.replicated:
            return [self.path]
        return [replica["path"] for replica in self.replicas]

    def _get_trimmed_row_counts(self, path):
        for replica in self.replicas:
            if replica["path"] == str(path):
                return replica["trimmed_row_counts"]
        return self.trimmed_row_counts

    def _get_retained_row_indexes(self, path):
        trimmed_row_counts = self._get_trimmed_row_counts(path)
        if not any(trimmed_row_counts):
            return [0] * self.tablet_count

        # The master trims whole chunks, so operations and static conversion can read
        # trimmed rows in a partially trimmed chunk. Use chunk statistics to find the
        # physically retained start instead of trimmed_row_counts.
        chunk_list_id = master_client.get(f"{path}/@chunk_list_id")
        tablet_chunk_list_ids = master_client.get(f"#{chunk_list_id}/@child_ids")
        assert len(tablet_chunk_list_ids) == self.tablet_count
        start_row_indexes = []
        for index, tablet_chunk_list_id in enumerate(tablet_chunk_list_ids):
            statistics = master_client.get(f"#{tablet_chunk_list_id}/@statistics")
            # Logical row count excludes unflushed rows, unlike written_row_count.
            start = statistics["logical_row_count"] - statistics["row_count"]
            assert 0 <= start <= trimmed_row_counts[index]
            start_row_indexes.append(start)
        return start_row_indexes

    def _get_operation_expected_rows(self, input_path):
        start_row_indexes = self._get_retained_row_indexes(input_path)
        # Shadow-table selects cannot run in the input's master transaction.
        with tablet_client.Transaction(transaction_id=YT_NULL_TRANSACTION_ID):
            return self.get_expected_rows(start_row_indexes=start_row_indexes)

    def create_data_table(self):
        master_client.create("table", self.data_path, attributes={
            "dynamic": True,
            "enable_dynamic_store_read": True,
            "schema": QUEUE_DATA_SCHEMA,
        })
        master_client.mount_table(self.data_path, sync=True)

    def initialize_cumulative_data_weights(self):
        assert not self.mount_state.has_mounted_tablet()
        chunk_list_id = master_client.get(f"{self.path}/@chunk_list_id")
        tablet_chunk_list_ids = master_client.get(f"#{chunk_list_id}/@child_ids")
        assert len(tablet_chunk_list_ids) == self.tablet_count
        cumulative_data_weights = []
        for tablet_chunk_list_id in tablet_chunk_list_ids:
            statistics = master_client.get(f"#{tablet_chunk_list_id}/@statistics")
            cumulative_data_weights.append(
                statistics["logical_data_weight"] + statistics["logical_hunk_data_weight"])
        self.cumulative_data_weights = cumulative_data_weights

    def remove(self):
        logger.info(f"Removing queue {self.path}")
        if self.replicated:
            self._remove_replicated()
        else:
            self.unmount()
            master_client.remove(self.path)
        master_client.unmount_table(self.data_path, sync=True)
        master_client.remove(self.data_path)

    def _remove_replicated(self):
        # Drop replicas before the source, which owns their table_replica objects.
        for table in [*self.replicas, self.replication_source]:
            master_client.unmount_table(table["path"], sync=True)
            if table["hunk_storage_name"]:
                master_client.remove(f"{table['path']}/@hunk_storage_id")
            master_client.remove(table["path"])
            if table["hunk_storage_name"]:
                master_client.remove(f"{self.base_path}/{table['hunk_storage_name']}")

    def relink_table_hunk_storage(self, table):
        old_path = f"{self.base_path}/{table['hunk_storage_name']}"
        table["hunk_storage_gen"] = table.get("hunk_storage_gen", 0) + 1
        new_path = f"{table['path']}.hunk_storage_{table['hunk_storage_gen']}"
        logger.info(f"Relinking table {table['path']} hunk storage -> {new_path}")
        new_hunk_storage_id = self._create_table_hunk_storage(
            table["path"], new_path, erasure=table["erasure"])
        master_client.unmount_table(table["path"], sync=True)
        master_client.set(f"{table['path']}/@hunk_storage_id", new_hunk_storage_id)
        table["hunk_storage_name"] = new_path.rsplit("/", 1)[-1]
        # The unmount flushed the table; its chunks keep references to the old hunk chunks.
        master_client.remove(old_path)
        master_client.mount_table(table["path"], sync=True)

    def copy(self, name):
        # Replicated queues are not copied: a master_client.copy of a replica keeps its immutable
        # @upstream_replica_id (so it stays a non-writable replica), and rebuilding a plain
        # queue by replaying the shadow would exercise no copy machinery at all. Instead we
        # run map/merge/sort operations over a replica into separate outputs (see run_operations
        # / _input_path). The _copy pass skips replicated queues, so this is never reached for
        # them; assert to be safe.
        assert not self.replicated, "replicated queues are not copied"

        copy_path = f"{self.base_path}/{name}"
        new_history = _derive_history(self.history, "copy")
        logger.info(f"Copying queue {self.path} to {copy_path} (new history: {_format_history(new_history)})")

        if self.mount_state.has_mounted_tablet():
            self.unmount()
        master_client.copy(self.path, copy_path)

        copied_data_path = f"{self.base_path}/{name}.data"
        master_client.unmount_table(self.data_path, sync=True)
        master_client.copy(self.data_path, copied_data_path)
        master_client.mount_table(self.data_path, sync=True)
        master_client.mount_table(copied_data_path, sync=True)

        copy_queue = Queue(self.base_path, name, self.tablet_count, history=new_history)
        copy_queue.hunk_storage_name = self.hunk_storage_name
        copy_queue.written_row_count = copy.deepcopy(self.written_row_count)
        copy_queue.trimmed_row_counts = list(self.trimmed_row_counts)
        copy_queue.pruned_data_row_counts = list(self.pruned_data_row_counts)
        copy_queue.cumulative_data_weights = list(self.cumulative_data_weights)

        return copy_queue

    def move(self, name):
        new_path = f"{self.base_path}/{name}"
        new_history = _derive_history(self.history, "move")
        logger.info(f"Moving queue {self.path} to {new_path} (new history: {_format_history(new_history)})")

        if self.mount_state.has_mounted_tablet():
            self.unmount()
        master_client.move(self.path, new_path)

        moved_data_path = f"{self.base_path}/{name}.data"
        master_client.unmount_table(self.data_path, sync=True)
        master_client.move(self.data_path, moved_data_path)
        master_client.mount_table(moved_data_path, sync=True)

        moved_queue = Queue(self.base_path, name, self.tablet_count, history=new_history)
        moved_queue.hunk_storage_name = self.hunk_storage_name
        moved_queue.written_row_count = copy.deepcopy(self.written_row_count)
        moved_queue.trimmed_row_counts = list(self.trimmed_row_counts)
        moved_queue.pruned_data_row_counts = list(self.pruned_data_row_counts)
        moved_queue.cumulative_data_weights = list(self.cumulative_data_weights)

        return moved_queue

    def mount(self, tablet_index=None, sync=True):
        logger.info(f"Mounting queue {self.path} (tablet_index: {tablet_index}, sync: {sync})")

        wait_for_pending_unmounts(self, tablet_index)

        if tablet_index is not None:
            master_client.mount_table(
                self.path, first_tablet_index=tablet_index,
                last_tablet_index=tablet_index, sync=sync)
        else:
            master_client.mount_table(self.path, sync=sync)

        self.mount_state.mount(tablet_index, sync=sync)

    def unmount(self, tablet_index=None, sync=True):
        logger.info(f"Unmounting queue {self.path} (tablet_index: {tablet_index}, sync: {sync})")

        wait_for_pending_mounts(self, tablet_index)

        if tablet_index is not None:
            master_client.unmount_table(
                self.path, first_tablet_index=tablet_index,
                last_tablet_index=tablet_index, sync=sync)
        else:
            master_client.unmount_table(self.path, sync=sync)

        self.mount_state.unmount(tablet_index, sync=sync)

    def wait_for_unmount(self, tablet_indexes):
        if not tablet_indexes:
            return

        wait_for_tablet_state(self.path, tablet_indexes, "unmounted")
        for tablet_index in tablet_indexes:
            self.mount_state.unmount(tablet_index)

    def write(self, only_in_sync_mounted, spec, retry_count, expected_unmounted=False):
        tablet_plan = self._prepare_write(only_in_sync_mounted, spec)
        if tablet_plan:
            write_queues_under_transaction([(self, tablet_plan)], spec, retry_count, expected_unmounted)

    def _prepare_write(self, only_in_sync_mounted, spec):
        cfg = spec.queue_and_hunk_storage
        batch_size = random.randint(cfg.write_min_batch_size, cfg.write_max_batch_size)
        logger.info(f"Writing to the queue {self.path}, only in sync mounted: {only_in_sync_mounted}, batch size: {batch_size}")

        if only_in_sync_mounted:
            tablets = [tablet_index for tablet_index in range(self.tablet_count) if self.mount_state.is_mounted_tablet[tablet_index] and self.mount_state.is_sync[tablet_index]]
        else:
            tablets = [tablet_index for tablet_index in range(self.tablet_count) if not (not self.mount_state.is_mounted_tablet[tablet_index] and self.mount_state.is_sync[tablet_index])]

        logger.info(f"Rows will be written in tablets {tablets} in the queue {self.path}")

        if not tablets:
            logger.info(f"No mounted tablet in the queue {self.path}, do nothing")
            return []

        # Precompute only the lightweight per-row tablet placement for the whole
        # batch; the heavy key/value payloads are generated lazily below. The plan
        # is fixed up front so row indexes stay stable across insert retries even though
        # the payloads are regenerated each attempt.
        return [random.choice(tablets) for _ in range(batch_size)]

    def _write_batches(self, tablet_plan, spec):
        cfg = spec.queue_and_hunk_storage
        # insert_rows serializes its entire input. Generate byte-bounded batches
        # inside the caller's transaction to limit Python-side payload buffering.
        chunk_bytes = cfg.write_insert_chunk_bytes
        # The default rejects replicated-table writes when no sync replica exists.
        require_sync_replica = bool(self._sync_replica_paths())

        written_row_count = list(self.written_row_count)
        cumulative_data_weights = list(self.cumulative_data_weights)
        has_hunk_storage = (
            self.replication_source["hunks"] or any(replica.get("hunks", False) for replica in self.replicas)
            if self.replicated else self.hunk_storage_name is not None)
        i = 0
        while i < len(tablet_plan):
            rows = []
            data_rows = []
            chunk_bytes_used = 0
            while i < len(tablet_plan) and (not rows or chunk_bytes_used < chunk_bytes):
                tablet_index = tablet_plan[i]
                key = RSG.generate(2)
                value_size = random.randint(cfg.write_min_row_size, cfg.write_max_row_size)
                # One large final row is enough for the table-wide hunk statistics.
                if has_hunk_storage and i == len(tablet_plan) - 1:
                    value_size = max(value_size, MAX_INLINE_HUNK_SIZE + 1)
                value = RSG.generate(value_size)
                rows.append({"key": key, "value": value, "$tablet_index": tablet_index})
                cumulative_data_weights[tablet_index] += _get_row_data_weight(rows[-1])
                if self.with_timestamp:
                    cumulative_data_weights[tablet_index] += 8
                data_rows.append({
                    "key": key,
                    "value": value,
                    "tablet_index": tablet_index,
                    "row_index": written_row_count[tablet_index],
                    "cumulative_data_weight": cumulative_data_weights[tablet_index],
                })
                written_row_count[tablet_index] += 1
                chunk_bytes_used += len(key) + len(value)
                i += 1
            tablet_client.insert_rows(self.path, rows, require_sync_replica=require_sync_replica)
            tablet_client.insert_rows(self.data_path, data_rows)
        return written_row_count, cumulative_data_weights

    def _wait_for_written_rows(self, path, tablet_indexes):
        def check_written():
            tablet_infos = tablet_client.get_tablet_infos(path, tablet_indexes)["tablets"]
            for offset, tablet_index in enumerate(tablet_indexes):
                if tablet_infos[offset]["total_row_count"] != self.written_row_count[tablet_index]:
                    return False
            return True

        logger.info(f"Checking written rows (written_row_count: {self.written_row_count}, path: {path})")
        wait_for_tablet_condition(
            check_written,
            error_message=(f"Table {path} has unexpected written row count "
                           f"(expected: {self.written_row_count})"),
            client=tablet_client,
        )

    def flush(self):
        logger.info(f"Flushing queue {self.path}")
        if self.replicated:
            tablet_indexes = list(range(self.tablet_count))
            # Catch up all replicas before freezing their source or destinations.
            for replica in self.replicas:
                self._wait_for_written_rows(replica["path"], tablet_indexes)

            paths = [self.path] + [replica["path"] for replica in self.replicas]
            for command, state in (
                (master_client.freeze_table, "frozen"),
                (master_client.unfreeze_table, "mounted"),
            ):
                for path in paths:
                    command(path, sync=False)
                for path in paths:
                    wait_for_tablet_state(path, tablet_indexes, state)
            return

        if self.mount_state.has_mounted_tablet():
            wait_for_pending_mounts(self, tablet_index=None)

            mounted_tablet_indexes = self.mount_state.get_mounted_tablet_indexes(
                tablet_index=None, sync=True)

            for command, state in (
                (master_client.freeze_table, "frozen"),
                (master_client.unfreeze_table, "mounted"),
            ):
                for tablet_index in mounted_tablet_indexes:
                    command(
                        self.path,
                        sync=False,
                        first_tablet_index=tablet_index,
                        last_tablet_index=tablet_index,
                    )
                wait_for_tablet_state(self.path, mounted_tablet_indexes, state)

    def trim(self, tablet_index, trimmed_row_count):
        assert (self.trimmed_row_counts[tablet_index] <= trimmed_row_count <=
                self.written_row_count[tablet_index])
        logger.info(
            f"Trimming queue {self.path} (tablet_index: {tablet_index}, "
            f"trimmed_row_count: {trimmed_row_count})")
        if self.replicated:
            for replica in self.replicas:
                self._wait_for_written_rows(replica["path"], [tablet_index])
                if trimmed_row_count > replica["trimmed_row_counts"][tablet_index]:
                    self._trim_rows(replica["path"], tablet_index, trimmed_row_count)
                    replica["trimmed_row_counts"][tablet_index] = trimmed_row_count
        else:
            self._trim_rows(self.path, tablet_index, trimmed_row_count)
        self.trimmed_row_counts[tablet_index] = trimmed_row_count

    # Queue trimming leaves the sorted .data table unchanged. Remove obsolete
    # expected rows so long runs do not retain every payload ever written.
    def prune_data_rows(self):
        if self.pruned_data_row_counts == self.trimmed_row_counts:
            return
        paths = [replica["path"] for replica in self.replicas] if self.replicated else [self.path]
        retained_row_indexes = [self._get_retained_row_indexes(path) for path in paths]
        for tablet_index in range(self.tablet_count):
            # Operations may still read the trimmed prefix of a partially retained chunk.
            # Keep the earliest prefix needed by any replica, including async replicas.
            end = min(indexes[tablet_index] for indexes in retained_row_indexes)
            start = self.pruned_data_row_counts[tablet_index]
            if start >= end:
                continue
            logger.info(f"Pruning {self.data_path}, tablet {tablet_index}, rows [{start}, {end})")
            # Shadow keys are consecutive; do not read the payloads just to delete them.
            for offset in range(start, end, DATA_TABLE_WRITE_BATCH_SIZE):
                batch_end = min(offset + DATA_TABLE_WRITE_BATCH_SIZE, end)
                tablet_client.delete_rows(self.data_path, [
                    {"tablet_index": tablet_index, "row_index": row_index}
                    for row_index in range(offset, batch_end)
                ])
                self.pruned_data_row_counts[tablet_index] = batch_end

    def _trim_rows(self, path, tablet_index, trimmed_row_count):
        # trim_rows has no dynamic-table retries. The proxy's mount cache can still
        # report an intermediate state after the master has acknowledged unfreezing.
        def try_trim():
            try:
                tablet_client.trim_rows(path, tablet_index, trimmed_row_count)
                return True
            except YtError as err:
                if not self._is_retriable_trim_error(err):
                    raise
                return False

        wait_for_tablet_condition(
            try_trim,
            error_message=f"Tablet {tablet_index} of {path} did not become ready for trimming",
            client=tablet_client,
        )

    def _is_retriable_trim_error(self, err):
        return err.is_tablet_not_mounted() or err.is_tablet_in_intermediate_state()

    def _select_data_rows(self, tablet_index, start_row_index, limit):
        return list(tablet_client.select_rows(
            f"select row_index, key, value, cumulative_data_weight from [{self.data_path}] "
            f"where tablet_index = {tablet_index} and row_index >= {start_row_index} "
            f"order by tablet_index, row_index limit {limit}"))

    def get_expected_rows(self, tablet_index=None, start_row_indexes=None):
        if start_row_indexes is None:
            start_row_indexes = self.trimmed_row_counts
        tablets = range(self.tablet_count) if tablet_index is None else [tablet_index]
        expected_rows = []
        for index in tablets:
            next_row_index = start_row_indexes[index]
            while True:
                rows = self._select_data_rows(index, next_row_index, DATA_TABLE_READ_BATCH_SIZE)
                if not rows:
                    break
                expected_rows.extend(rows)
                next_row_index = rows[-1]["row_index"] + 1

        return expected_rows

    def _wait_hunk_chunks_sealed(self):
        # alter_table(dynamic=False) requires every referenced hunk chunk to be sealed.
        # After unmount, sealing may still be in flight — poll until done.
        chunk_ids = master_client.get(f"{self.path}/@chunk_ids")
        hunk_chunk_ids = [
            cid for cid in chunk_ids
            if master_client.get(f"#{cid}/@chunk_type") != "table"
        ]
        if not hunk_chunk_ids:
            return
        wait(
            lambda: all(master_client.get(f"#{cid}/@sealed") for cid in hunk_chunk_ids),
            error_message=f"Hunk chunks of {self.path} did not become sealed",
            timeout=(HUNK_CHUNK_SEAL_TIMEOUT + MASTER_RETRY_TIMEOUT) / 1000,
            sleep_backoff=HUNK_CHUNK_SEAL_CHECK_PERIOD / 1000,
        )

    def alter_to_static(self, new_static_name):
        new_path = f"{self.base_path}/{new_static_name}"
        new_data_path = f"{self.base_path}/{new_static_name}.data"
        new_history = _derive_history(self.history, "alter_to_static")
        logger.info(f"Altering queue {self.path} into static table {new_path} (new history: {_format_history(new_history)})")

        self.unmount()
        # Static conversion retains whole chunks, including partially trimmed prefixes.
        start_row_indexes = self._get_retained_row_indexes(self.path)

        # Read expected rows from the .data table while it is still mounted.
        # The .data table is a *sorted* dynamic table (QUEUE_DATA_SCHEMA sorts by
        # tablet_index, row_index), and YT forbids altering a sorted table from
        # dynamic to static ("Cannot switch mode from dynamic to static: table is
        # sorted"). So instead of altering the .data in place, we rebuild it below
        # as a freshly-created static table from these rows.
        expected_rows = sorted(
            self.get_expected_rows(start_row_indexes=start_row_indexes),
            key=lambda r: (r["key"], r["value"]),
        )

        master_client.unmount_table(self.data_path, sync=True)

        # Hunk chunks may still be sealing after unmount; alter rejects unsealed.
        self._wait_hunk_chunks_sealed()

        # Direct alter dynamic→static on the queue itself. QUEUE_SCHEMA is unsorted
        # (ordered queue), so this is allowed. It preserves chunk_ids (including hunk
        # references), so subsequent ops exercise the real chunk lifecycle for hunked
        # tables.
        master_client.move(self.path, new_path)
        master_client.alter_table(new_path, dynamic=False)

        # The .data is sorted-dynamic and cannot be altered to static, so drop it and
        # recreate a static .data table (STATIC_DATA_SCHEMA) from the rows read above.
        # _validate_static_result sorts both sides in Python, so the differing column
        # order/sort is tolerated.
        master_client.remove(self.data_path)

        static_table = StaticTable(self.base_path, new_static_name, history=new_history)
        static_table._create_static_data_table(new_data_path, expected_rows)
        static_table._validate_static_result(
            new_path, new_data_path, "alter_to_static result")
        return static_table

    def _pull_queue(self, path, tablet_index, offset, max_data_weight):
        rows = None

        def read():
            nonlocal rows
            try:
                rows = list(tablet_client.pull_queue(
                    path,
                    offset=offset,
                    partition_index=tablet_index,
                    max_data_weight=max_data_weight))
                return True
            except YtError as err:
                if not (is_unmounted_error(err) or err.is_tablet_in_intermediate_state()):
                    raise
                return False

        # A mount acknowledged by the master may still be absent from the proxy's
        # cache. Retry this tablet; another tablet's state cannot excuse its failure.
        wait_for_tablet_condition(
            read,
            error_message=f"Could not read mounted tablet {tablet_index} of {path} at offset {offset}",
            client=tablet_client,
        )
        return rows

    def _read_table_and_check(self, path, spec):
        logger.info(f"Reading everything from {path}")

        cfg = spec.queue_and_hunk_storage
        trimmed_row_counts = self._get_trimmed_row_counts(path)

        for tablet_index in range(self.tablet_count):
            if tablet_index in self.mount_state.get_unmounted_tablet_indexes(tablet_index, sync=True):
                logger.info(f"Tablet {tablet_index} of queue {self.path} is unmounted with sync, skip reading it")
                continue

            written_row_count = self.written_row_count[tablet_index]

            # Stream the queue (pull_queue, ordered by row index) and the shadow .data
            # (select_rows, same row-index order) in lockstep pages instead of loading the
            # whole tablet into Python. pull_queue caps each page by data weight.
            next_row_index = trimmed_row_counts[tablet_index]
            # Reading from zero also checks that the server skips the trimmed prefix.
            offset = 0
            while True:
                actual_rows = self._pull_queue(
                    path,
                    tablet_index,
                    offset,
                    cfg.read_page_max_data_weight)

                if len(actual_rows) == 0:
                    break

                expected_rows = self._select_data_rows(
                    tablet_index, next_row_index, len(actual_rows))

                if len(expected_rows) != len(actual_rows):
                    raise YtError(
                        f"Data table {self.data_path} contains {len(expected_rows)} rows for tablet "
                        f"{tablet_index} at row index {next_row_index} "
                        f"but {path} returned {len(actual_rows)} rows")

                for expected_row, actual_row in zip(expected_rows, actual_rows):
                    expected_index = expected_row["row_index"]
                    if actual_row.get("$row_index") != expected_index:
                        raise YtError(
                            f"Unexpected row index in {path}, tablet {tablet_index}: "
                            f"expected {expected_index}, got {actual_row.get('$row_index')}")

                    expected_weight = expected_row["cumulative_data_weight"]
                    if isinstance(expected_weight, yson.YsonEntity):
                        expected_weight = None
                    if expected_weight is not None:
                        actual_weight = actual_row.get("$cumulative_data_weight")
                        if actual_weight != expected_weight:
                            raise YtError(
                                f"Unexpected cumulative data weight in {path}, tablet {tablet_index}, "
                                f"row {expected_index}: expected {expected_weight}, got {actual_weight}")

                    if expected_row["value"] != actual_row["value"]:
                        raise YtError(
                            f"Unexpected value in {path}, tablet {tablet_index}, "
                            f"row {expected_row['row_index']}: expected {expected_row['value']!r}, "
                            f"got {actual_row['value']!r}")

                    if expected_row["key"] != actual_row["key"]:
                        raise YtError(
                            f"Unexpected key in {path}, tablet {tablet_index}, "
                            f"row {expected_row['row_index']}: expected {expected_row['key']!r}, "
                            f"got {actual_row['key']!r}")

                next_row_index += len(actual_rows)
                offset = next_row_index

            if next_row_index != written_row_count:
                raise YtError(
                    f"Read up to row index {next_row_index} in {path}, tablet {tablet_index}, "
                    f"but expected {written_row_count}")


class ChaosQueue(Queue):
    def __init__(self, *args, chaos_cell_bundle, **kwargs):
        # Ordered chaos replicas require timestamps and strong commit ordering.
        kwargs["with_timestamp"] = True
        super().__init__(*args, **kwargs)
        assert self.replicated
        self.chaos_cell_bundle = chaos_cell_bundle
        self.chaos_table_path = f"{self.path}.chaos"
        self.path = super()._replica_path(0)
        self.replication_source["path"] = self.path

    def _replica_path(self, index):
        # self.replicas contains only the additional replicas; the sync source is replica_0.
        return super()._replica_path(index + 1)

    def _replica_schema(self, plan):
        # Chaos pull validation forbids dropping max_inline_hunk_size between replicas.
        # Keep their schemas identical; hunk_storage_id controls actual hunk usage.
        return QUEUE_SCHEMA

    def _create_replicated(self, attributes, erasure):
        logger.info(f"Creating chaos queue {self.path} with replicas {self.replicas_plan}, erasure: {erasure}")
        # Give the card a Cypress owner under the run directory, so expiration and
        # recursive cleanup also remove the card and its replica objects.
        deadline = time.monotonic() + MASTER_RETRY_TIMEOUT / 1000
        while True:
            try:
                master_client.create("chaos_replicated_table", self.chaos_table_path, attributes={
                    "chaos_cell_bundle": self.chaos_cell_bundle,
                    "schema": QUEUE_SCHEMA_NO_HUNKS + [{"name": "$timestamp", "type": "uint64"}],
                    "owns_replication_card": True,
                    "replicated_table_options": {"enable_replicated_table_tracker": False},
                })
                break
            except YtError as err:
                remaining = deadline - time.monotonic()
                if not err.contains_code(3202) or remaining <= 0:  # ChaosCellSuspended
                    raise
                # Suspension rejects transaction prepare. Start a fresh creation
                # attempt after the cell resumes, rather than replaying that RPC.
                logger.warning(f"Chaos cell is suspended; retrying creation of {self.chaos_table_path}")
                time.sleep(min(1.0, remaining))
                if time.monotonic() >= deadline:
                    raise
        self.replication_card_id = master_client.get(f"{self.chaos_table_path}/@replication_card_id")
        self.replica_attributes = copy.deepcopy(attributes)
        self.replica_attributes["commit_ordering"] = "strong"
        self.replica_attributes.setdefault("mount_config", {})["validate_row_index_in_chaos_replication"] = True

        # A permanent sync queue replica keeps writes possible even when all of
        # the randomly configured replicas are async. All tables are ordered.
        source = self.replication_source
        source.update(mode="sync", erasure=erasure, trimmed_row_counts=[0] * self.tablet_count)
        source["replica_id"] = self._create_replica_id(source, self.path, [0] * self.tablet_count)
        source["hunk_storage_name"] = self._create_replica_table(
            source, self.path, source["replica_id"], erasure,
            [0] * self.tablet_count, [0] * self.tablet_count)
        master_client.alter_table_replica(source["replica_id"], enabled=True)
        cell_tag = _get_external_cell_tag(self.path)
        if cell_tag is not None:
            self.replica_attributes["external_cell_tag"] = cell_tag
        for plan in self.replicas_plan:
            self._create_replica(plan, erasure, [0] * self.tablet_count, [0] * self.tablet_count)
        self._wait_for_replication_era()
        self.mount_state.mount(tablet_index=None)

    def _create_replica_id(self, plan, replica_path, start_row_indexes):
        assert self.cluster_name is not None
        return master_client.create("chaos_table_replica", attributes={
            "replication_card_id": self.replication_card_id,
            "cluster_name": self.cluster_name,
            "replica_path": replica_path,
            "content_type": "queue",
            "mode": plan["mode"],
            "enabled": False,
            "enable_replicated_table_tracker": False,
            # There are no concurrent writes during creation. Starting at the
            # next era avoids replaying the prefix omitted from a new replica.
            "catchup": False,
        })

    def _wait_for_replication_era(self, expected_modes=None):
        tables = [self.replication_source, *self.replicas]
        modes = {table["replica_id"]: table["mode"] for table in tables}
        modes.update(expected_modes or {})

        def applied():
            card = master_client.get(f"#{self.replication_card_id}/@")
            if not card["coordinator_cell_ids"]:
                return False
            for replica_id, mode in modes.items():
                replica = card["replicas"].get(replica_id, {})
                if replica.get("mode") != mode or replica.get("state") != "enabled":
                    return False
            for table in tables:
                tablets = master_client.get(f"{table['path']}/@tablets")
                if len(tablets) != self.tablet_count:
                    return False
                for tablet in tablets:
                    orchid = master_client.get(f"//sys/tablets/{tablet['tablet_id']}/orchid")
                    tablet_card = orchid.get("replication_card")
                    if not tablet_card or tablet_card["era"] != card["era"]:
                        return False
                    # The card is cached before the tablet applies its era.
                    if orchid.get("replication_era") != card["era"]:
                        return False
                    if modes[table["replica_id"]] == "sync" and orchid.get("write_mode") != "direct":
                        return False
            return True

        wait_for_tablet_condition(
            applied,
            error_message=f"Chaos replicas of {self.path} did not apply the replication era",
            client=master_client,
        )

    def _wait_for_replica_mode(self, replica, mode):
        self._wait_for_replication_era({replica["replica_id"]: mode})

    def _sync_replica_paths(self):
        return [self.path, *super()._sync_replica_paths()]

    def _read_paths(self):
        # The permanent sync source is also an ordered replica with readable data.
        return [self.path, *super()._read_paths()]

    def add_replica(self, plan):
        # Ordered writes serialize after commit; wait before seeding the new
        # replica's row indexes and cumulative weights at the current tail.
        self._wait_for_written_rows(self.path, list(range(self.tablet_count)))
        super().add_replica(plan)
        self._wait_for_replication_era()

    def trim(self, tablet_index, trimmed_row_count):
        # Row arrival precedes progress propagation to the card and other tablets.
        # The trim retry below waits for that propagation before removing logs.
        super().trim(tablet_index, trimmed_row_count)
        self._trim_rows(self.path, tablet_index, trimmed_row_count)
        self.replication_source["trimmed_row_counts"][tablet_index] = trimmed_row_count

    def _is_retriable_trim_error(self, err):
        return super()._is_retriable_trim_error(err) or err.contains_text(
            "Could not trim tablet since some replicas may not be replicated up to this point")

    def relink_table_hunk_storage(self, table):
        super().relink_table_hunk_storage(table)
        self._wait_for_replication_era()

    def _remove_replicated(self):
        super()._remove_replicated()
        master_client.remove(self.chaos_table_path)


class StaticTable(TableBase):
    def get_expected_rows(self):
        return list(master_client.read_table(self.data_path))

    def remove(self):
        logger.info(f"Removing static table {self.path}")
        master_client.remove(self.path, force=True)
        master_client.remove(self.data_path, force=True)

    def copy(self, new_name):
        new_path = f"{self.base_path}/{new_name}"
        new_data_path = f"{self.base_path}/{new_name}.data"
        new_history = _derive_history(self.history, "copy")
        logger.info(f"Copying static table {self.path} to {new_path} (new history: {_format_history(new_history)})")
        master_client.copy(self.path, new_path)
        master_client.copy(self.data_path, new_data_path)
        return StaticTable(self.base_path, new_name, history=new_history)

    def move(self, new_name):
        new_path = f"{self.base_path}/{new_name}"
        new_data_path = f"{self.base_path}/{new_name}.data"
        new_history = _derive_history(self.history, "move")
        logger.info(f"Moving static table {self.path} to {new_path} (new history: {_format_history(new_history)})")
        master_client.move(self.path, new_path)
        master_client.move(self.data_path, new_data_path)
        return StaticTable(self.base_path, new_name, history=new_history)

    def alter_to_queue(self, new_queue_name):
        new_path = f"{self.base_path}/{new_queue_name}"
        new_history = _derive_history(self.history, "alter_to_queue")
        logger.info(f"Altering static table {self.path} into queue {new_path} (new history: {_format_history(new_history)})")
        # Read rows from the static table itself (not its .data) so the row_index we
        # assign matches the order pull_queue will return after the alter — chunks are
        # immutable, so static read order == post-alter pull_queue order.
        rows = list(master_client.read_table(self.path))
        self._validate_static_result(self.path, self.data_path, "static table", actual_rows=rows)
        queue_data_rows = [
            {
                "tablet_index": 0,
                "row_index": i,
                "key": r["key"],
                "value": r["value"],
                # Static transformations do not preserve cumulative weight history.
                "cumulative_data_weight": None,
            }
            for i, r in enumerate(rows)
        ]

        # Drop sort order before making an ordered table. Existing rows without the
        # system column retain null; newly appended rows get cumulative weights.
        schema = master_client.get(f"{self.path}/@schema")
        has_sort_order = any(col.get("sort_order") for col in schema)

        master_client.move(self.path, new_path)
        master_client.remove(self.data_path)

        if has_sort_order:
            master_client.alter_table(new_path, schema=UNSORTED_KV_SCHEMA)
        master_client.alter_table(new_path, dynamic=True, schema=QUEUE_SCHEMA)
        master_client.set(f"{new_path}/@enable_dynamic_store_read", True)

        queue = Queue(self.base_path, new_queue_name, tablet_count=1, history=new_history)
        queue.create_data_table()
        for offset in range(0, len(queue_data_rows), DATA_TABLE_WRITE_BATCH_SIZE):
            tablet_client.insert_rows(
                queue.data_path, queue_data_rows[offset:offset + DATA_TABLE_WRITE_BATCH_SIZE])
        queue.written_row_count[0] = len(queue_data_rows)
        queue.initialize_cumulative_data_weights()

        queue.mount()

        return queue


class HunkStorage:
    def __init__(self, base_path, name, queues, cell_tag=None, tablet_count=1):
        self.name = name
        self.path = f"{base_path}/{name}"
        self.queues = queues
        self.mount_state = MountState(tablet_count)
        self.cell_tag = cell_tag
        self.hunk_storage_id = None
        self.linked_queue_names = set()
        self.tablet_count = tablet_count

    def create(self, erasure=False):
        hunk_storage_attributes = {
            "tablet_count": self.tablet_count,
        }
        if self.cell_tag:
            hunk_storage_attributes["external_cell_tag"] = self.cell_tag

        if erasure:
            hunk_storage_attributes.update(HUNK_STORAGE_ERASURE_ATTRIBUTES)

        logger.info(f"Creating hunk storage {self.path} on cell tag {self.cell_tag}, erasure: {erasure}")
        self.hunk_storage_id = master_client.create(
            "hunk_storage",
            self.path,
            attributes=hunk_storage_attributes)

    def mount(self, tablet_index=None, sync=True):
        logger.info(f"Mounting hunk storage {self.path} (tablet_index: {tablet_index}, sync: {sync})")

        wait_for_pending_unmounts(self, tablet_index)

        if tablet_index is not None:
            master_client.mount_table(
                self.path, first_tablet_index=tablet_index,
                last_tablet_index=tablet_index, sync=sync)
        else:
            master_client.mount_table(self.path, sync=sync)

        self.mount_state.mount(tablet_index, sync=sync)

    def unmount(self, tablet_index=None, sync=True):
        logger.info(f"Unmounting hunk storage {self.path} (tablet_index: {tablet_index}, sync: {sync})")

        wait_for_pending_mounts(self, tablet_index)

        tablet_indexes = range(self.tablet_count) if tablet_index is None else [tablet_index]
        tablets = master_client.get(f"{self.path}/@tablets")
        tablets = [tablets[index] for index in tablet_indexes]

        # Pending queue mounts finish first; regular and hunk unmounts then overlap.
        self._async_unmount_locking_queue_tablets(tablets)

        if tablet_index is not None:
            master_client.unmount_table(
                self.path,
                first_tablet_index=tablet_index,
                last_tablet_index=tablet_index,
                sync=False,
            )
        else:
            master_client.unmount_table(self.path, sync=False)

        self.mount_state.unmount(tablet_index, sync=False)

        if sync:
            self.wait_for_unmount(tablet_indexes)

    def wait_for_unmount(self, tablet_indexes):
        wait_for_hunk_storage_unmounts({self: tablet_indexes})

    def _async_unmount_locking_queue_tablets(self, tablets):
        # Owners are recorded per store and may include queues that are no longer linked here.
        lock_holders = set()
        for tablet in tablets:
            if tablet["state"] == "unmounted":
                continue

            tablet_path = f"//sys/tablets/{tablet['tablet_id']}"
            try:
                stores = master_client.get(f"{tablet_path}/orchid/stores")
            except YtError as err:
                state = master_client.get(f"{tablet_path}/@state")
                if state == "unmounted":
                    continue
                # The orchid disappears before the master processes the unmount acknowledgement.
                if state == "unmounting" and err.is_resolve_error():
                    continue
                raise

            for store in stores.values():
                lock_holders.update(store["tablet_locks"])

        if not lock_holders:
            return

        # Resolve each owner to one queue tablet; leave the rest of the queue mounted.
        queues_by_path = {queue.path: queue for queue in self.queues.values()}
        for tablet_id in sorted(lock_holders):
            try:
                attributes = master_client.get(
                    f"//sys/tablets/{tablet_id}/@",
                    attributes=["table_path", "index"],
                )
            except YtError as err:
                if not err.is_resolve_error():
                    raise
                # A normal synchronous unmount and queue removal can finish before the hunk
                # cell commits the unlock, so orchid may still list a deleted owner.
                logger.info(f"Skipping removed lock holder {tablet_id}")
                continue

            queue_path = attributes["table_path"]
            if queue_path not in queues_by_path:
                raise YtError(f"Locking tablet {tablet_id} belongs to unknown queue {queue_path}")
            queue = queues_by_path[queue_path]
            tablet_index = attributes["index"]
            if queue.mount_state.is_mounted_tablet[tablet_index]:
                queue.unmount(tablet_index=tablet_index, sync=False)

    def remove(self):
        logger.info(f"Removing hunk_storage {self.path}")
        # Removal tears down tablets on the server without waiting for hunk locks.
        master_client.remove(self.path)


def link(queue, hunk_storage):
    logger.info(f"Linking hunk storage {hunk_storage.path} and {queue.path}")

    with sync_unmount_queue_temporarily(queue):
        master_client.set(f"{queue.path}/@hunk_storage_id", hunk_storage.hunk_storage_id)
        queue.hunk_storage_name = hunk_storage.name
        hunk_storage.linked_queue_names.add(queue.name)


def unlink(queue, hunk_storage):
    logger.info(f"Unlinking hunk storage {hunk_storage.path} and {queue.path}")
    with sync_unmount_queue_temporarily(queue):
        master_client.remove(f"{queue.path}/@hunk_storage_id")
        queue.hunk_storage_name = None
        hunk_storage.linked_queue_names.remove(queue.name)


def is_unmounted_error(err):
    err_str = str(err)
    unmounted_substrings = ["No such tablet", "has no mounted tablets", "Unknown cell 0-0-0-0", "is not known", 'while it is in "unmounted" state']
    return err.is_no_such_tablet() or err.is_tablet_not_mounted() or any(s in err_str for s in unmounted_substrings)


class UnknownWriteCommitOutcome(YtError):
    pass


def write_queues_under_transaction(writes, spec, retry_count, expected_unmounted=False):
    if not writes:
        return

    logger.info(f"Writing queues {[queue.path for queue, _ in writes]} in one transaction")

    commit_started = False

    def insert_rows():
        nonlocal commit_started
        commit_started = False
        totals = []
        with tablet_client.Transaction(type="tablet"):
            for queue, tablet_plan in writes:
                totals.append(queue._write_batches(tablet_plan, spec))
            commit_started = True
        # Commit all queue/shadow pairs before advancing any client-side counters.
        for (queue, _), (row_counts, data_weights) in zip(writes, totals):
            queue.written_row_count = row_counts
            queue.cumulative_data_weights = data_weights

    def on_write_error(err):
        # Hunk writes and tablet/replica validation reject before committing rows.
        # A generic commit error may instead mean that its successful reply was lost;
        # replaying then appends duplicate queue rows and overwrites their shadow keys.
        rejected_before_commit = (
            err.find_matching_error(predicate=lambda error: (
                error.message == "Failed to write hunks" or
                (error.message.startswith(("Table ", "Hunk storage ")) and
                 error.message.endswith(" has no mounted tablets")))) is not None or
            err.is_no_such_tablet() or err.is_tablet_not_mounted() or err.is_tablet_in_intermediate_state() or
            any(err.contains_code(code) for code in (
                1714,  # NoSyncReplicas
                1722,  # SyncReplicaIsNotKnown
                1723,  # SyncReplicaIsNotInSyncMode
                1724,  # SyncReplicaIsNotWritten
                1728,  # UserWriteBlockedByReplicator
                1732,  # SyncReplicaNotInSync
                1742,  # TabletReplicationEraMismatch
                1750,  # TabletReplicationEraIsUnknown
                # Chaos coordinators reject these during transaction prepare.
                3206,  # ShortcutNotFound
                3207,  # ShortcutHasDifferentEra
                3208,  # ShortcutRevoked
                11016,  # ChaosCoordinatorsAreNotAvailable (before distributed commit)
            )))
        if commit_started and not rejected_before_commit:
            raise UnknownWriteCommitOutcome(
                "Write transaction commit outcome is unknown; refusing to replay writes", inner_errors=[err])
        if expected_unmounted and is_unmounted_error(err):
            raise err
        logger.error(f"Exception during insert, retrying the whole transaction: {err.simplify()}")

    # A failed WriteHunks can abort the proxy's transaction. Replay every queue and
    # its shadow in a new transaction, with the same per-row tablet placement.
    run_with_retries(
        insert_rows,
        retry_count=retry_count,
        backoff_config={"policy": "constant_time", "constant_time": TABLET_RETRY_BACKOFF},
        except_action=on_write_error)

    for queue, tablet_plan in writes:
        for path in queue._sync_replica_paths():
            queue._wait_for_written_rows(path, sorted(set(tablet_plan)))


def unmount_queue_and_check_hunks(queues, hunk_storages, written_tablets):
    def _check_hunk_statistics(path):
        logger.info(f"Waiting for hunk statistics of {path}")

        def has_hunks():
            statistics = master_client.get(f"{path}/@hunk_statistics")
            # Journal hunks enter hunk_chunk_count only after sealing. The table
            # flush alone does not guarantee that statistics are already updated.
            return statistics["hunk_chunk_count"] > 0 and statistics["referenced_hunk_count"] > 0

        wait(
            has_hunks,
            error_message=f"Table {path} has no sealed hunks despite large values written to hunk storage",
            timeout=(HUNK_CHUNK_SEAL_TIMEOUT + MASTER_RETRY_TIMEOUT) / 1000,
            sleep_backoff=HUNK_CHUNK_SEAL_CHECK_PERIOD / 1000,
        )

    candidates = []
    for queue, tablet_index in written_tablets.items():
        if queues.get(queue.name) is not queue:
            # This queue may have been converted to a static table after writing.
            continue
        tables = [queue.replication_source, *queue.replicas] if queue.replicated else [{
            "path": queue.path,
            "hunks": queue.hunk_storage_name is not None,
            "trimmed_row_counts": queue.trimmed_row_counts,
        }]
        tables = [
            table for table in tables
            if table["hunks"] and (table is queue.replication_source or
                                   table["trimmed_row_counts"][tablet_index] < queue.written_row_count[tablet_index])
        ]
        if tables:
            candidates.append((queue, tables, tablet_index))
    if not candidates:
        return

    queue, tables_to_check, tablet_index = random.choice(candidates)
    logger.info(f"Unmounting queue {queue.path} and its hunk storages for the final statistics check")
    # Let async replication finish before stopping either its source or destination.
    for replica in queue.replicas:
        queue._wait_for_written_rows(replica["path"], list(range(queue.tablet_count)))

    queue.unmount()
    if queue.replicated:
        for replica in queue.replicas:
            master_client.unmount_table(replica["path"], sync=True)
        for table in [queue.replication_source, *queue.replicas]:
            if table["hunk_storage_name"]:
                master_client.unmount_table(f"{queue.base_path}/{table['hunk_storage_name']}", sync=True)
    else:
        # Shared storage already knows how to unmount other tablets holding its locks.
        hunk_storages[queue.hunk_storage_name].unmount()

    for table in tables_to_check:
        if table is queue.replication_source:
            # Replication logs can trim independently, including during unmount.
            tablets = master_client.get(f"{queue.path}/@tablets")
            if tablets[tablet_index]["trimmed_row_count"] >= queue.written_row_count[tablet_index]:
                continue
        _check_hunk_statistics(table["path"])


def test_queue_and_hunk_storage(base_path, spec, attributes, args):
    global master_client, tablet_client

    cfg = spec.queue_and_hunk_storage
    if cfg.max_table_count < 1:
        raise YtError("queue_and_hunk_storage.max_table_count must be positive")
    if not (0 <= cfg.create_replicated_probability <= 1 and
            0 <= cfg.create_chaos_probability <= 1 and
            cfg.create_replicated_probability + cfg.create_chaos_probability <= 1):
        raise YtError("Queue replication creation probabilities must be in [0, 1] and sum to at most 1")
    if cfg.create_replicated_probability or cfg.create_chaos_probability:
        if not 1 <= cfg.replicated_min_replicas <= cfg.replicated_max_replicas:
            raise YtError("Expected 1 <= replicated_min_replicas <= replicated_max_replicas")
    # A chaos card allows 128 replicas, including the permanent sync source.
    if cfg.create_chaos_probability and cfg.replicated_max_replicas >= 128:
        raise YtError("Chaos queues support at most 127 additional replicas")
    if cfg.create_chaos_probability and not cfg.chaos_cell_bundle:
        raise YtError("queue_and_hunk_storage.chaos_cell_bundle is required for chaos replication")

    logging.getLogger('Yt').setLevel(logging.DEBUG)

    tablet_client = create_tablet_client(get_config(None))
    master_client = create_master_client(tablet_client.config)

    # All table replicas created by this stress-test point to the current cluster.
    # Resolve its name once per run instead of issuing a Cypress get for every new queue.
    cluster_name = master_client.get("//sys/@cluster_name")

    queues = {}
    hunk_storages = {}
    tables = {}

    def _remaining_table_capacity():
        return cfg.max_table_count - len(queues) - len(tables)

    removed_queue_count = 0
    removed_hunk_storage_count = 0
    removed_table_count = 0

    attributes.pop("chunk_format", None)

    def _generate_queue_name():
        return f"queue_{len(queues) + removed_queue_count}"

    def _generate_hunk_storage_name():
        return f"hunk_storage_{len(hunk_storages) + removed_hunk_storage_count}"

    def _generate_table_name():
        return f"table_{len(tables) + removed_table_count}"

    def _make_replicas_plan():
        cfg = spec.queue_and_hunk_storage
        count = random.randint(cfg.replicated_min_replicas, cfg.replicated_max_replicas)
        modes = ["sync" if random.random() < cfg.replica_sync_probability else "async" for _ in range(count)]
        return [
            {
                "mode": modes[i],
                "hunks": random.random() < cfg.replica_hunks_probability,
                "preserve_timestamps": random.choice([False, True]),
            }
            for i in range(count)
        ]

    def _create_queue():
        queue_name = _generate_queue_name()
        tablet_count = random.choice(range(1, 6))
        replicas_plan = None
        replicated_table_hunks = False
        kind = random.random()
        chaos = kind < cfg.create_chaos_probability
        if kind < cfg.create_chaos_probability + cfg.create_replicated_probability:
            replicas_plan = _make_replicas_plan()
            replicated_table_hunks = (
                random.random() < spec.queue_and_hunk_storage.replicated_table_hunks_probability)
        queue_class = ChaosQueue if chaos else Queue
        queue = queue_class(
            base_path,
            queue_name,
            tablet_count=tablet_count,
            replicas_plan=replicas_plan,
            cluster_name=cluster_name,
            replicated_table_hunks=replicated_table_hunks,
            with_timestamp=replicas_plan is not None and random.random() < cfg.replica_timestamp_probability,
            **({"chaos_cell_bundle": cfg.chaos_cell_bundle} if chaos else {}),
        )
        queue.create(attributes, erasure=random.choice([True, False]))
        queues[queue_name] = queue
        return queue

    def _create_hunk_storage():
        hunk_storage_name = _generate_hunk_storage_name()
        hunk_storage = HunkStorage(
            base_path,
            hunk_storage_name,
            queues,
            cell_tag=attributes.get("external_cell_tag"),
            tablet_count=random.choice(range(1, 6)),
        )
        hunk_storage.create(erasure=random.choice([True, False]))
        hunk_storages[hunk_storage_name] = hunk_storage

    # Link plain queues immediately so they exercise hunk storage from the first iteration.
    # Reuse the first queue's cell for all subsequent queues and shared hunk storages.
    for i in range(min(3, cfg.max_table_count)):
        queue = _create_queue()
        if i == 0:
            cell_tag = _get_external_cell_tag(queue.path)
            if cell_tag is not None:
                attributes["external_cell_tag"] = cell_tag
        _create_hunk_storage()

    for queue in queues.values():
        if not queue.replicated:
            link(queue, random.choice(list(hunk_storages.values())))

    def _relink():
        for queue in queues.values():
            # The replicated source and replicas use private storages, each relinked
            # independently of the queue-level shared registry.
            if queue.replicated:
                for table in [queue.replication_source, *queue.replicas]:
                    if table["hunks"] and \
                            random.random() < spec.queue_and_hunk_storage.change_hunk_storage_probability:
                        queue.relink_table_hunk_storage(table)
                continue
            if random.random() >= spec.queue_and_hunk_storage.change_hunk_storage_probability:
                continue

            hunk_storage_name = queue.hunk_storage_name
            # The decision to fully detach the queue from any hunk storage is independent
            # of the decision to change it: with unlink_hunk_storage_probability the queue
            # is left without a hunk storage, otherwise it is linked to a random one.
            new_hunk_storage = None
            if random.random() >= spec.queue_and_hunk_storage.unlink_hunk_storage_probability:
                if hunk_storages:
                    new_hunk_storage = random.choice(list(hunk_storages.values()))
            if hunk_storage_name is None and new_hunk_storage is None:
                continue

            # Keep the queue unmounted across both changes, then restore its tablet subset.
            with sync_unmount_queue_temporarily(queue):
                if hunk_storage_name:
                    unlink(queue, hunk_storages[hunk_storage_name])
                if new_hunk_storage is not None:
                    link(queue, new_hunk_storage)

    def _get_mounted_queue_tablets():
        return [
            (queue, tablet_index)
            for queue in queues.values()
            if not queue.replicated
            for tablet_index, mounted in enumerate(queue.mount_state.is_mounted_tablet)
            if mounted
        ]

    def _sync_restore_queue_tablets(mounted_tablets):
        # Restore only tablets temporarily unmounted for hunk locks.
        restored_tablets = {}
        for queue, tablet_index in mounted_tablets:
            if not queue.mount_state.is_mounted_tablet[tablet_index]:
                restored_tablets.setdefault(queue, []).append(tablet_index)

        for queue, tablet_indexes in restored_tablets.items():
            queue.wait_for_unmount(tablet_indexes)

        for queue, tablet_indexes in restored_tablets.items():
            for tablet_index in tablet_indexes:
                queue.mount(tablet_index=tablet_index, sync=False)

        for queue, tablet_indexes in restored_tablets.items():
            wait_for_tablet_state(queue.path, tablet_indexes, "mounted")
            for tablet_index in tablet_indexes:
                queue.mount_state.mount(tablet_index)

    def _remount():
        for queue in queues.values():
            if queue.replicated:
                continue
            if random.random() < spec.queue_and_hunk_storage.unmount_queue_probability:
                queue.unmount()
            else:
                queue.mount()

            for tablet_index in range(queue.tablet_count):
                if random.random() < spec.queue_and_hunk_storage.unmount_queue_tablet_probability:
                    queue.unmount(tablet_index=tablet_index, sync=False)
                elif random.random() < spec.queue_and_hunk_storage.mount_queue_tablet_probability:
                    queue.mount(tablet_index=tablet_index, sync=False)

            wait_for_pending_mounts(queue, tablet_index=None)
            wait_for_pending_unmounts(queue, tablet_index=None)

        # Remember the randomly chosen queue states before draining hunk lock holders.
        mounted_queue_tablets = _get_mounted_queue_tablets()

        hunk_tablets_to_mount = []
        for hunk_storage in hunk_storages.values():
            if random.random() < spec.queue_and_hunk_storage.unmount_hunk_storage_probability:
                hunk_storage.unmount(sync=False)
            else:
                hunk_storage.mount()

            for tablet_index in range(hunk_storage.tablet_count):
                if random.random() < spec.queue_and_hunk_storage.unmount_hunk_storage_tablet_probability:
                    hunk_storage.unmount(tablet_index=tablet_index, sync=False)
                elif random.random() < spec.queue_and_hunk_storage.mount_hunk_storage_tablet_probability:
                    hunk_tablets_to_mount.append((hunk_storage, tablet_index))

        # Finish hunk unmounts before restoring the queue tablets that released their locks.
        wait_for_hunk_storage_unmounts({
            hunk_storage: hunk_storage.mount_state.get_unmounted_tablet_indexes(None, sync=False)
            for hunk_storage in hunk_storages.values()
        })

        for hunk_storage, tablet_index in hunk_tablets_to_mount:
            hunk_storage.mount(tablet_index=tablet_index, sync=False)

        _sync_restore_queue_tablets(mounted_queue_tablets)

    def _expect_unmounted_write_error(queue, tablet_plan):
        hunk_storage = hunk_storages[queue.hunk_storage_name] if queue.hunk_storage_name else None
        return (
            any(not queue.mount_state.is_sync[index] for index in tablet_plan) or
            (hunk_storage is not None and
                not hunk_storage.mount_state.has_mounted_tablet(sync=True)))

    def _check_write_error(expected_unmounted, err):
        if isinstance(err, UnknownWriteCommitOutcome):
            raise err
        if expected_unmounted and is_unmounted_error(err):
            logger.info(f"Error was expected, queue or hunk_storage has unmounted tablet")
        else:
            raise err

    def _write():
        cfg = spec.queue_and_hunk_storage
        written_tablets = {}

        def write_group(writes, expected_unmounted=False):
            # Skip retries only for an actual expected unmounted error; mount chaos
            # must not disable whole-transaction retries for unrelated failures.
            try:
                write_queues_under_transaction(
                    writes,
                    spec=spec,
                    retry_count=cfg.write_retry_count,
                    expected_unmounted=expected_unmounted)
            except YtError as err:
                _check_write_error(expected_unmounted, err)
            else:
                for queue, tablet_plan in writes:
                    # Track the tablet whose final row is guaranteed to be large.
                    written_tablets[queue] = tablet_plan[-1]

        pending = [queue for queue in queues.values() if random.random() < cfg.write_probability]
        # Shuffle queue references once rather than rescanning eligible partners.
        # Keep at most one waiting plan so large batches do not accumulate per queue.
        random.shuffle(pending)
        waiting = []
        while pending:
            queue = pending.pop()
            tablet_plan = queue._prepare_write(random.choice([True, False]), spec)
            if not tablet_plan:
                continue
            # Use the actual targets: a synchronously unmounted tablet is excluded
            # by the planner and cannot explain a failure on another tablet.
            if _expect_unmounted_write_error(queue, tablet_plan):
                write_group([(queue, tablet_plan)], expected_unmounted=True)
            elif waiting:
                write_group(waiting + [(queue, tablet_plan)])
                waiting = []
            elif pending and random.random() < cfg.multi_queue_write_probability:
                waiting = [(queue, tablet_plan)]
            else:
                write_group([(queue, tablet_plan)])

        if waiting:
            write_group(waiting)
        return written_tablets

    def _read():
        for queue in queues.values():
            need_to_read = random.random() < spec.queue_and_hunk_storage.read_probability
            if not need_to_read:
                continue

            for path in queue._read_paths():
                if queue.replicated:
                    queue._wait_for_written_rows(path, list(range(queue.tablet_count)))
                queue._read_table_and_check(path, spec)

    def _trim():
        for queue in queues.values():
            if random.random() >= spec.queue_and_hunk_storage.trim_probability:
                continue
            for tablet_index in queue.mount_state.get_mounted_tablet_indexes(None, sync=True):
                start = queue.trimmed_row_counts[tablet_index]
                end = queue.written_row_count[tablet_index]
                if start < end:
                    queue.trim(tablet_index, random.randint(start + 1, end))

    def _add_replicas():
        cfg = spec.queue_and_hunk_storage
        for queue in queues.values():
            if not queue.replicated or not any(queue.written_row_count):
                continue
            if len(queue.replicas) >= cfg.replicated_max_replicas:
                continue
            if random.random() < cfg.add_replica_probability:
                queue.add_replica(
                    {
                        "mode": "sync" if random.random() < cfg.replica_sync_probability else "async",
                        "hunks": random.random() < cfg.replica_hunks_probability,
                        "preserve_timestamps": random.choice([False, True]),
                    },
                )

    def _transition_replicas():
        for queue in queues.values():
            for replica in queue.replicas:
                if random.random() < cfg.change_replica_mode_probability:
                    queue.set_replica_mode(replica, "async" if replica["mode"] == "sync" else "sync")

    def _operations():
        for queue in list(queues.values()):
            for new_table in queue.run_operations(spec, max_results=_remaining_table_capacity()):
                tables[new_table.name] = new_table

    def _static_operations():
        for static_table in list(tables.values()):
            for new_table in static_table.run_operations(spec, max_results=_remaining_table_capacity()):
                tables[new_table.name] = new_table

    def _merge_two_tables():
        if _remaining_table_capacity() <= 0:
            return
        all_tables = list(queues.values()) + list(tables.values())
        if len(all_tables) < 2:
            return

        if random.random() >= spec.queue_and_hunk_storage.merge_two_tables_probability:
            return

        t1, t2 = random.sample(all_tables, 2)
        new_table = t1.merge_with(t2)
        tables[new_table.name] = new_table

    def _alter_to_queue():
        nonlocal removed_table_count

        altered_names = []
        for static_table in list(tables.values()):
            if random.random() < spec.queue_and_hunk_storage.alter_to_queue_probability:
                new_queue_name = _generate_queue_name()
                queue = static_table.alter_to_queue(new_queue_name)
                queues[new_queue_name] = queue
                altered_names.append(static_table.name)

        for name in altered_names:
            del tables[name]
            removed_table_count += 1

    def _alter_to_static():
        nonlocal removed_queue_count

        altered_names = []
        for queue in list(queues.values()):
            if queue.replicated:
                continue
            if random.random() >= spec.queue_and_hunk_storage.alter_to_static_probability:
                continue

            # alter_to_static removes the queue path, which would fail while linked.
            if queue.hunk_storage_name:
                # This queue is staying unmounted for conversion, so unlink need not restore it.
                queue.unmount()
                unlink(queue, hunk_storages[queue.hunk_storage_name])

            new_static_name = _generate_table_name()
            static_table = queue.alter_to_static(new_static_name)
            tables[new_static_name] = static_table
            altered_names.append(queue.name)

        for name in altered_names:
            del queues[name]
            removed_queue_count += 1

    def _flush():
        for queue in queues.values():
            if random.random() < spec.queue_and_hunk_storage.flush_probability:
                queue.flush()

    def _create_and_remove():
        nonlocal removed_queue_count
        nonlocal removed_hunk_storage_count

        if _remaining_table_capacity() > 0 and random.random() < spec.queue_and_hunk_storage.create_probability:
            _create_queue()
        if random.random() < spec.queue_and_hunk_storage.create_probability:
            _create_hunk_storage()

        removed_queue_names = []
        for queue in queues.values():
            if queue.hunk_storage_name:
                continue
            if random.random() < spec.queue_and_hunk_storage.remove_probability:
                queue.remove()
                removed_queue_names += [queue.name]
                removed_queue_count += 1

        for queue_name in removed_queue_names:
            del queues[queue_name]

        removed_hunk_storage_names = []
        for hunk_storage in hunk_storages.values():
            if random.random() < spec.queue_and_hunk_storage.remove_probability:
                try:
                    hunk_storage.remove()
                    removed_hunk_storage_names += [hunk_storage.name]
                    removed_hunk_storage_count += 1
                except YtError as err:
                    if "Cannot remove a hunk storage that is being used by nodes" in str(err) and len(hunk_storage.linked_queue_names) > 0:
                        logger.info(f"Error was expected, hunk_storage has linked queues")
                    else:
                        raise err
        for hunk_storage_name in removed_hunk_storage_names:
            del hunk_storages[hunk_storage_name]

    def _copy():
        queues_to_copy = []
        for queue in queues.values():
            # Replicated queues are not copied (a copied replica stays a non-writable replica);
            # they are instead exercised by running operations over a replica (see _operations).
            if queue.replicated:
                continue
            if random.random() < spec.queue_and_hunk_storage.copy_probability:
                queues_to_copy += [queue]
        for queue in queues_to_copy:
            if _remaining_table_capacity() <= 0:
                break
            copy_name = _generate_queue_name()
            copy_queue = queue.copy(copy_name)
            queues[copy_name] = copy_queue

            if copy_queue.hunk_storage_name:
                hunk_storages[copy_queue.hunk_storage_name].linked_queue_names.add(copy_queue.name)

    def _move():
        nonlocal removed_queue_count

        queues_to_move = []
        for queue in queues.values():
            if queue.replicated:
                continue
            if random.random() < spec.queue_and_hunk_storage.move_probability:
                queues_to_move += [queue]
        for queue in queues_to_move:
            new_name = _generate_queue_name()
            moved_queue = queue.move(new_name)
            queues[new_name] = moved_queue

            if moved_queue.hunk_storage_name:
                hunk_storages[moved_queue.hunk_storage_name].linked_queue_names.add(moved_queue.name)
                hunk_storages[queue.hunk_storage_name].linked_queue_names.remove(queue.name)

            del queues[queue.name]
            removed_queue_count += 1

    def _copy_static_tables():
        # Snapshot before iterating so freshly-copied tables aren't copied again
        # this round; update tables in-loop so _generate_table_name stays unique.
        for table in list(tables.values()):
            if _remaining_table_capacity() <= 0:
                break
            if random.random() < spec.queue_and_hunk_storage.copy_static_table_probability:
                copy_name = _generate_table_name()
                new_table = table.copy(copy_name)
                tables[copy_name] = new_table

    def _move_static_tables():
        nonlocal removed_table_count
        for table in list(tables.values()):
            if random.random() < spec.queue_and_hunk_storage.move_static_table_probability:
                new_name = _generate_table_name()
                new_table = table.move(new_name)
                tables[new_name] = new_table
                del tables[table.name]
                removed_table_count += 1

    def _remove_static_tables():
        nonlocal removed_table_count
        names_to_remove = []
        for table in list(tables.values()):
            if random.random() < spec.queue_and_hunk_storage.remove_static_table_probability:
                table.remove()
                names_to_remove.append(table.name)
                removed_table_count += 1
        for name in names_to_remove:
            del tables[name]

    written_tablets = {}
    for iteration in range(spec.size.iterations):
        logger.iteration = iteration

        _create_and_remove()
        _relink()
        _copy()
        _move()
        _copy_static_tables()
        _move_static_tables()
        _remove_static_tables()
        _remount()

        for i in range(2):
            _add_replicas()
            _transition_replicas()
            written_tablets = _write()
            _flush()
            _operations()
            _static_operations()
            _merge_two_tables()
            _alter_to_queue()
            _alter_to_static()
            _trim()
            _read()

        for queue in queues.values():
            queue.prune_data_rows()

    # Once at most, after all workload iterations; no mounts need restoring.
    if random.random() < cfg.check_hunk_statistics_probability:
        unmount_queue_and_check_hunks(queues, hunk_storages, written_tablets)
