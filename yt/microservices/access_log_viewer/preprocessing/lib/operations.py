import dataclasses
import datetime
import dateutil
import itertools
import logging
import os
import random
import typing
import zlib

import yt.admin.core.operation_pipeline as aops
from yt.microservices.id_to_path_mapping.client import NodeIdResolver, NodeIdPatcher, get_node_id

import yt.wrapper as yt

logger = logging.getLogger("access-log-processor")

MASTER_DEDUPLICATION_WINDOW_SECONDS = 15
PROXY_DEDUPLICATION_WINDOW_SECONDS = 5 * 60
MAP_MEMORY_LIMIT = 160 * 2**20
REDUCE_CPU_LIMIT = 0.45
REDUCE_MEMORY_LIMIT = 2 * 2**30
NODE_ID_PATCHER_QUEUE_LIMIT = 10_000
MAPREDUCE_JOBS_LIMIT = 250
DATA_WEIGHT_PER_MAP_JOB = 256 * 2**20
DATA_WEIGHT_PER_SORT_JOB = 2 * 2**30
DATA_WEIGHT_PER_REDUCE_JOB = 256 * 2**20
N_GROUPS = 2**10
LOG_PERIOD_LENGTHS = {"30min": datetime.timedelta(minutes=30), "1d": datetime.timedelta(days=1)}


def row_group(row):
    return zlib.crc32((row.cluster + (get_node_id(row.path) or row.path)).encode()) % N_GROUPS


@yt.yt_dataclass
class RawAccessLogRecord:
    iso_eventtime: typing.Optional[str] = None

    cluster: typing.Optional[str] = None

    path: typing.Optional[str] = None
    original_path: typing.Optional[str] = None

    type: typing.Optional[str] = None
    method: typing.Optional[str] = None
    user: typing.Optional[str] = None

    destination_path: typing.Optional[str] = None
    original_destination_path: typing.Optional[str] = None

    transaction_id: typing.Optional[str] = None
    transaction_info: typing.Optional[yt.schema.YsonBytes] = None


@yt.yt_dataclass
class IntermediateRecord():
    cluster: str = None
    path: str = None
    instant: str = None
    timestamp: int = None

    original_path: typing.Optional[str] = None

    type: typing.Optional[str] = None
    method: typing.Optional[str] = None
    user: typing.Optional[str] = None

    destination_path: typing.Optional[str] = None
    original_destination_path: typing.Optional[str] = None

    transaction_id: typing.Optional[str] = None
    transaction_info: typing.Optional[yt.schema.YsonBytes] = None

    reduce_group: int = 0
    random: float = 0.0

    @classmethod
    def from_raw_record(cls, raw: RawAccessLogRecord):
        if raw.path == raw.original_path:
            raw.original_path = None
        if raw.destination_path == raw.original_destination_path:
            raw.original_destination_path = None
        fields = dataclasses.asdict(raw)
        fields["instant"] = fields["iso_eventtime"]
        fields["timestamp"] = int(dateutil.parser.parse(fields["iso_eventtime"]).timestamp())
        fields.pop("iso_eventtime")
        return cls(
            **fields
        )

    def is_similar(self, other):
        for key in IntermediateRecord.__slots__:
            if key in {"instant", "timestamp", "reduce_group", "random"}:
                continue
            if getattr(self, key) != getattr(other, key):
                return False
        return True

    def expand(self):
        self.reduce_group = row_group(self)
        self.random = random.random()


@yt.yt_dataclass
class OutputRecord:
    path: typing.Optional[str] = None
    instant: typing.Optional[str] = None
    timestamp: int = None

    target_path: typing.Optional[str] = None
    original_path: typing.Optional[str] = None

    destination_path: typing.Optional[str] = None
    original_destination_path: typing.Optional[str] = None

    source_path: typing.Optional[str] = None
    original_source_path: typing.Optional[str] = None

    type: typing.Optional[str] = None
    method: typing.Optional[str] = None
    user: typing.Optional[str] = None

    transaction_info: typing.Optional[yt.schema.YsonBytes] = None
    transaction_id: typing.Optional[str] = None

    @classmethod
    def from_patched(cls, patched: IntermediateRecord):
        patched_dict = dataclasses.asdict(patched)
        patched_dict.pop("reduce_group")
        patched_dict.pop("random")
        patched_dict.pop("cluster")

        return list(
            itertools.chain(
                *map(cls.duplicate_record_around_copy, cls.duplicate_record_around_symlink(cls(**patched_dict)))
            )
        )

    @classmethod
    def duplicate_record_around_symlink(cls, record):
        if record.original_path is not None:
            return (
                record,
                cls(
                    **{
                        **dataclasses.asdict(record),
                        **dict(
                            original_path=None,
                            path=record.original_path,
                            target_path=record.path,
                        ),
                    }
                ),
            )
        return (record,)

    @classmethod
    def duplicate_record_around_copy(cls, record):
        if record.destination_path is not None:
            return (
                record,
                cls(
                    **{
                        **dataclasses.asdict(record),
                        **dict(
                            target_path=None,
                            path=record.destination_path,
                            original_path=record.original_destination_path,
                            destination_path=None,
                            original_destination_path=None,
                            source_path=record.path,
                            original_source_path=record.original_path,
                        ),
                    }
                ),
            )
        return (record,)


@yt.with_context
class AccessLogDeduplicator(yt.TypedJob):
    MASTER_TABLE_INDEX = 0
    PROXY_TABLE_INDEX = 1

    def __init__(self, users_to_ignore):
        self.last_kept_row_by_table = {}
        self.users_to_ignore = set(users_to_ignore)

    def get_intermediate_stream_count(self):
        return 1

    def prepare_operation(self, context, preparer):
        preparer.inputs(
            range(context.get_input_count()),
            type=RawAccessLogRecord,
        )
        preparer.output(
            0,
            type=IntermediateRecord,
        )

    def __call__(self, row, context):
        if row.cluster is None or row.cluster == "":
            return
        if row.path is None or row.path == "":
            return
        if row.method is None or row.method == "Revise":
            return
        if row.user in self.users_to_ignore:
            return
        current = IntermediateRecord.from_raw_record(row)
        table_index = context.get_table_index()
        if table_index == self.PROXY_TABLE_INDEX and current.type is None:
            current.type = "table"
        last = self.last_kept_row_by_table.get(table_index)
        # TODO(ilyaibraev): Include object ID in deduplication key.
        if last is not None and last.is_similar(current):
            if current.timestamp < last.timestamp:
                raise Exception("Unordered input stream")
            window = (
                MASTER_DEDUPLICATION_WINDOW_SECONDS
                if table_index == self.MASTER_TABLE_INDEX
                else PROXY_DEDUPLICATION_WINDOW_SECONDS
            )
            if current.timestamp - last.timestamp < window:
                return
        current.expand()
        self.last_kept_row_by_table[table_index] = current
        yield current


@yt.reduce_aggregator
class AccessLogReducer(yt.TypedJob):
    def __init__(self, node_id_dict_cluster, id_path_resolve_table, cluster_to_idx, logger=logger.getChild("reducer")):
        self._logger = logger
        self.node_id_dict_cluster = node_id_dict_cluster
        self.id_path_resolve_table = id_path_resolve_table
        self.cluster_to_idx = cluster_to_idx
        self.fields = {field.name for field in dataclasses.fields(OutputRecord)}

    def start(self):
        self.row_count = 0
        self.resolved_from_cache = 0
        self.filtered_as_duplicates = 0

        config = yt.default_config.get_config_from_env()
        config["backend"] = "rpc"
        config["dynamic_table_retries"] = {"count": 3}

        self.client = yt.YtClient(proxy=self.node_id_dict_cluster,
                                  token=os.environ.get("YT_SECURE_VAULT_yt_token"),
                                  config=config)
        self.resolver = NodeIdResolver(self.client, self.id_path_resolve_table, logger=self._logger)
        self.patcher = NodeIdPatcher(self.resolver, (
            "path",
            "original_path",
            "destination_path",
            "original_destination_path",
        ), queue_limit=NODE_ID_PATCHER_QUEUE_LIMIT, preserve_order=False, logger=self._logger)

    def finish(self):
        yt.write_statistics({"self.row_count": self.row_count, "self.resolved_from_cache": self.resolved_from_cache, "self.filtered_as_duplicates": self.filtered_as_duplicates})

    def prepare_operation(self, context, preparer):
        assert context.get_input_count() == 1

        preparer.input(0, type=IntermediateRecord)
        for idx in range(context.get_output_count()):
            preparer.output(idx, type=OutputRecord)

    def duplicate_row(self, row):
        table_index = self.cluster_to_idx.get(row.cluster)
        if table_index is None:
            return
        yield from (yt.schema.OutputRow(output, table_index=table_index) for output in OutputRecord.from_patched(row))

    def __call__(self, rows_groups):
        try:
            self.start()
            for rows in rows_groups:
                for row in rows:
                    self.row_count += 1
                    yield from itertools.chain(*(self.duplicate_row(patched) for patched in self.patcher.batched_patch(row)))

            yield from itertools.chain(*(self.duplicate_row(patched) for patched in self.patcher.batched_flush()))
        except Exception as e:
            self._logger.exception("Exception goes brrr")
            raise e

        self.finish()


def remove_tables(cluster, token, result_root, excess):
    batch_client = yt.YtClient(cluster, token=token, config=yt.default_config.get_config_from_env()).create_batch_client()
    for table in excess:
        batch_client.remove(f"{result_root}/{'/'.join(table)}")
    batch_client.commit_batch()


def make_input_log_dirs(master_log_dir, proxy_log_dir):
    return (master_log_dir, proxy_log_dir) if proxy_log_dir is not None else (master_log_dir,)


def is_output_table_stale(stored_mtimes, source_mtimes, master_log_dir):
    # Master-only imports historically stored a single timestamp.
    if isinstance(stored_mtimes, str):
        stored_mtimes = {master_log_dir: stored_mtimes}
    return any(stored_mtimes.get(log_dir) != mtime for log_dir, mtime in source_mtimes.items())


def import_table(
    cluster, network_project, pool, token, master_log_dir, proxy_log_dir, tmp_root, out_root,
    log_duration, log_name, node_id_dict_cluster, node_id_dict_path, users_to_ignore, recompute_stale,
):
    if token is None:
        raise Exception("YT_TOKEN is empty")
    if node_id_dict_cluster is None:
        node_id_dict_cluster = cluster
    client = yt.YtClient(cluster, token=token, config=yt.default_config.get_config_from_env())
    tmp_dir = tmp_root
    out_dir = out_root

    log_name = f"{log_duration}/{log_name}"
    log_dirs = make_input_log_dirs(master_log_dir, proxy_log_dir)

    all_clusters = client.list("//sys/clusters")

    batch_client = client.create_batch_client()
    for root in [tmp_dir, out_dir]:
        for out_cluster in all_clusters:
            batch_client.create(
                "map_node", f"{root}/{out_cluster}/{log_duration}", recursive=True, ignore_existing=True
            )
    exists_requests = {
        out_cluster: batch_client.exists(f"{out_dir}/{out_cluster}/{log_name}")
        for out_cluster in all_clusters
    }
    stored_mtime_requests = {}
    if recompute_stale:
        stored_mtime_requests = {
            out_cluster: batch_client.get(f"{out_dir}/{out_cluster}/{log_name}/@source_modification_time")
            for out_cluster in all_clusters
        }
    batch_client.commit_batch()

    source_mtime = None

    def skip_import(reason):
        paths = ", ".join(f"{log_dir}/{log_name}" for log_dir in log_dirs)
        message = f"Skipping import of {paths}, {reason}"
        return aops.Function(lambda: logger.info(message), title=message)

    if recompute_stale:
        source_mtime = {
            log_dir: client.get(f"{log_dir}/{log_name}/@modification_time") for log_dir in log_dirs
        }
        all_up_to_date = True
        for out_cluster in all_clusters:
            if not exists_requests[out_cluster].get_result():
                all_up_to_date = False
                continue
            stored_mtime_request = stored_mtime_requests[out_cluster]
            # No stored @source_modification_time: treat as up to date, don't recompute.
            if not stored_mtime_request.is_ok():
                continue
            if is_output_table_stale(stored_mtime_request.get_result(), source_mtime, master_log_dir):
                all_up_to_date = False
        if all_up_to_date:
            return skip_import("it is up to date")
    else:
        if all(exists_requests[out_cluster].get_result() for out_cluster in all_clusters):
            return skip_import("it already exists")

    input_paths = []
    for log_dir in log_dirs:
        log_path = f"{log_dir}/{log_name}"
        table_schema = {field["name"] for field in client.get(f"{log_path}/@schema")}
        columns = list(set(RawAccessLogRecord.__dataclass_fields__).intersection(table_schema))
        input_paths.append(yt.TablePath(log_path, columns=columns))
    resulting_schema = yt.schema.TableSchema.from_row_type(OutputRecord)
    op_spec = {"environment": {}}
    pass_env_variables = ["YT_PROXY", "YT_PROXY_URL_ALIASING_CONFIG", "YT_CONFIG_PATCHES"]
    for pass_env_variable in pass_env_variables:
        if os.environ.get(pass_env_variable) is not None:
            op_spec["environment"][pass_env_variable] = os.environ.get(pass_env_variable)

    if network_project is not None:
        if client.exists(f"//sys/network_projects/{network_project}"):
            op_spec["network_project"] = network_project
        else:
            logger.warning("Network project %v does not exist. It will not be added to the spec.", network_project)
    deduplicated_table_path = f"{tmp_dir}/{log_name}.deduplicated"
    deduplicated_sorted_table_path = f"{deduplicated_table_path}.sorted"

    def get_deduplicate_op():
        return aops.AsyncOp(
            client,
            yt.MapSpecBuilder()
            .title(f"Preprocess access-log rows for {log_name}")  # noqa
            .pool(pool)  # noqa
            .ordered(True)
            .data_size_per_job(DATA_WEIGHT_PER_MAP_JOB)
            .use_columnar_statistics(True)
            .input_table_paths(input_paths)
            .begin_mapper()
                .spec(op_spec)  # noqa: E131
                .command(AccessLogDeduplicator(users_to_ignore=users_to_ignore))
                .memory_limit(MAP_MEMORY_LIMIT)
            .end_mapper()
            .max_failed_job_count(20)
            .output_table_paths(
                deduplicated_table_path
            )
            .secure_vault({"yt_token": token}),
        )

    def get_deduplicated_sort_op():
        return aops.AsyncOp(
            client,
            yt.SortSpecBuilder()
            .pool(pool)
            .title(f"Sort deduplicated access-log for {cluster}/{log_name}")
            .input_table_paths(deduplicated_table_path)
            .use_columnar_statistics(True)
            .sort_by(["reduce_group", "random"])
            .output_table_path(
                yt.TablePath(
                    deduplicated_sorted_table_path, optimize_for="scan"
                )
            )
        )

    def get_reduce_op():
        return aops.AsyncOp(
            client,
            yt.ReduceSpecBuilder()
            .pool(pool)  # noqa
            .title(f"Preprocess access-log rows for {log_name}")  # noqa
            .resource_limits({"user_slots": MAPREDUCE_JOBS_LIMIT})
            .data_size_per_job(DATA_WEIGHT_PER_REDUCE_JOB)
            .use_columnar_statistics(True)
            .input_table_paths(deduplicated_sorted_table_path)
            .reduce_by(["reduce_group", "random"])
            .begin_reducer()
                .spec(op_spec)  # noqa: E131
                .command(
                    AccessLogReducer(
                        node_id_dict_cluster,
                        node_id_dict_path,
                        {out_cluster: idx for idx, out_cluster in enumerate(all_clusters)}
                    )
                )
                .cpu_limit(REDUCE_CPU_LIMIT)  # noqa: E131
                .memory_limit(REDUCE_MEMORY_LIMIT)   # noqa: E131
            .end_reducer()
            .max_failed_job_count(20)
            .output_table_paths([
                f"{tmp_dir}/{cluster}/{log_name}" for cluster in all_clusters
            ])
            .secure_vault({"yt_token": token}),
        )

    def get_sortreduce_op():
        return aops.AsyncOp(
            client,
            yt.MapReduceSpecBuilder()
            .title(f"Preprocess access-log rows for {log_name}")
            .pool(pool)  # noqa
            .input_table_paths(deduplicated_table_path)
            .resource_limits({"user_slots": MAPREDUCE_JOBS_LIMIT})
            .data_size_per_sort_job(DATA_WEIGHT_PER_SORT_JOB)
            .data_size_per_reduce_job(DATA_WEIGHT_PER_REDUCE_JOB)
            .use_columnar_statistics(True)
            .spec({"compute_pivot_keys_from_samples": True})
            .reduce_by(["reduce_group", "cluster", "path", "random"])
            .begin_reducer()
                .spec(op_spec)  # noqa: E131
                .command(
                    AccessLogReducer(
                        node_id_dict_cluster,
                        node_id_dict_path,
                        {out_cluster: idx for idx, out_cluster in enumerate(all_clusters)}
                    )
                )
                .cpu_limit(REDUCE_CPU_LIMIT)  # noqa: E131
                .memory_limit(REDUCE_MEMORY_LIMIT)  # noqa: E131
            .end_reducer()
            .max_failed_job_count(20)
            .output_table_paths([
                f"{tmp_dir}/{cluster}/{log_name}" for cluster in all_clusters
            ])
            .secure_vault({"yt_token": token}),
        )

    def get_mapreduce_op():
        return aops.AsyncOp(
            client,
            yt.MapReduceSpecBuilder()
            .title(f"Preprocess access-log rows for {log_name}")  # noqa
            .pool(pool)  # noqa
            .input_table_paths(input_paths)
            .map_selectivity_factor(0.1)
            .ordered(True)
            .resource_limits({"user_slots": MAPREDUCE_JOBS_LIMIT})
            .use_columnar_statistics(True)
            .data_size_per_map_job(DATA_WEIGHT_PER_MAP_JOB)
            .data_size_per_sort_job(DATA_WEIGHT_PER_SORT_JOB)
            .partition_data_size(DATA_WEIGHT_PER_SORT_JOB)
            .data_size_per_reduce_job(DATA_WEIGHT_PER_REDUCE_JOB)
            .begin_mapper()
                .spec(op_spec)  # noqa: E131
                .command(AccessLogDeduplicator(users_to_ignore=users_to_ignore))
                .memory_limit(MAP_MEMORY_LIMIT)
            .end_mapper()
            .reduce_by(["reduce_group", "random"])
            .begin_reducer()
                .spec(op_spec)
                .command(
                    AccessLogReducer(
                        node_id_dict_cluster,
                        node_id_dict_path,
                        {out_cluster: idx for idx, out_cluster in enumerate(all_clusters)}
                    )
                )
                .cpu_limit(REDUCE_CPU_LIMIT)  # noqa: E131
                .memory_limit(REDUCE_MEMORY_LIMIT)  # noqa: E131
            .end_reducer()
            .max_failed_job_count(20)
            .output_table_paths([
                f"{tmp_dir}/{cluster}/{log_name}" for cluster in all_clusters
            ])
            .secure_vault({"yt_token": token}),
        )

    def get_sort_result_op():
        return aops.Parallel(
            *(
                aops.AsyncOp(
                    client,
                    yt.SortSpecBuilder()
                    .pool(pool)
                    .title(f"Sort access-log rows for {cluster}/{log_name}")
                    .input_table_paths(f"{tmp_dir}/{cluster}/{log_name}")
                    .sort_by(["path", "instant"])
                    .output_table_path(
                        yt.TablePath(
                            f"{out_dir}/{cluster}/{log_name}", schema=resulting_schema, optimize_for="scan"
                        )
                    )
                    .begin_merge_job_io()
                    .table_writer({"desired_chunk_weight": 1024 * 1024 * 1024})
                    .end_merge_job_io(),
                )
                for cluster in all_clusters
            ),
            title="Sorting access-logs for all clusters",
        )

    def get_set_source_mtime_op():
        def do_set():
            if not recompute_stale:
                return
            batch_client = client.create_batch_client()
            for out_cluster in all_clusters:
                batch_client.set(
                    f"{out_dir}/{out_cluster}/{log_name}/@source_modification_time",
                    source_mtime,
                )
            batch_client.commit_batch()
        return aops.Function(
            do_set,
            title=f"Set source_modification_time for {log_name}",
        )

    def get_v1_ops():
        return (get_deduplicate_op(), get_deduplicated_sort_op(), get_reduce_op(), get_sort_result_op(), get_set_source_mtime_op(),)

    def get_v2_ops():
        return (get_deduplicate_op(), get_sortreduce_op(), get_sort_result_op(), get_set_source_mtime_op(),)

    def get_v3_ops():
        return (get_mapreduce_op(), get_sort_result_op(), get_set_source_mtime_op(),)

    return aops.Workspace(
        yt_client=client,
        paths=[f"{out_dir}/{out_cluster}/{log_name}" for out_cluster in all_clusters],
        remove=False,
        gen=aops.Workspace(
            yt_client=client,
            paths=[f"{tmp_dir}/{out_cluster}/{log_name}" for out_cluster in all_clusters] + [deduplicated_table_path, deduplicated_sorted_table_path,],
            remove=True,
            gen=aops.Chain(
                *get_v2_ops(),
                title=f"Import chain for access-log: {log_name}",
            ),
            skip_on_lock_error=True,
            title=f"Lock on temporary table: {tmp_root}/{log_name}",
        ),
        skip_on_lock_error=True,
        title=f"Lock on output table: {out_root}/{log_name}",
    )


def get_store_from(store_for):
    """
    :param store_for: None, or retention period of 1d tables in months
    :return: None, or the name of the oldest 1d table within the retention period
    """
    if store_for is None:
        return None
    return (
        datetime.datetime.now() - dateutil.relativedelta.relativedelta(months=store_for)
    ).strftime("%Y-%m-%d")


def find_diff(
    cluster, token, master_log_dir, proxy_log_dir, res_root, period, store_from, check_stale,
    stale_delay=datetime.timedelta(0),
):
    """
    :param cluster: YT cluster
    :param token: YT token
    :param master_log_dir: directory with master access log tables
    :param proxy_log_dir: optional directory with proxy access log tables
    :param res_root: map_node in which results must be stored
    :param period: None, 1d or 30min to select which part of logs to process
    :param store_from: None, or string in same form as 1d log names
    :param check_stale: if True, also detect outputs whose @source_modification_time
        differs from the input's @modification_time
    :param stale_delay: a stale output is reported only after this time has passed
        since the end of the log table's time window
    :return: (missing tables, excess tables, stale tables)
    """

    def path_filter(path, period, store_from=None):
        if store_from is not None:
            table_date = path.rsplit("/", 1)[-1]
            if "T" not in table_date:
                if table_date < store_from:
                    return False
        if period is None:
            return True
        return path.rsplit("/", 2)[-2] == period

    def list_log_tables(root):
        return (
            set(
                tuple(path.rsplit("/", 2)[1:])
                for path in yt_client.search(
                    root, node_type=["table"], path_filter=lambda path: path_filter(path, period, store_from)
                )
            )
            if yt_client.exists(root)
            else set()
        )

    def list_res_tables(root, clusters):
        tables_per_cluster = {cluster: set() for cluster in clusters}
        logs = [
            tuple(path.rsplit("/", 3)[-3:])
            for path in yt_client.search(
                root, node_type=["table"], path_filter=lambda path: path_filter(path, period)
            )
        ] if yt_client.exists(root) else set()
        for cluster, log_len, log_time in logs:
            if cluster in tables_per_cluster:
                tables_per_cluster[cluster].add((log_len, log_time))
        return tables_per_cluster

    yt_client = yt.YtClient(cluster, token=token, config=yt.default_config.get_config_from_env())
    clusters = yt_client.list("//sys/clusters")

    log_dirs = make_input_log_dirs(master_log_dir, proxy_log_dir)
    tables_by_source = [list_log_tables(log_dir) for log_dir in log_dirs]
    log_tables = set.intersection(*tables_by_source)
    tables_excluded_from_cleanup = set.union(*tables_by_source)
    res_tables = list_res_tables(res_root, clusters)

    excess = []
    missing = set()
    for cluster_from_table, tables in res_tables.items():
        excess.extend((cluster_from_table, *table) for table in tables.difference(tables_excluded_from_cleanup))
    #     missing.update(log_tables.difference(tables))
    missing.update(log_tables.difference(res_tables[cluster]))

    stale = []
    if check_stale:
        existing = log_tables.difference(missing)
        if existing:
            batch_client = yt_client.create_batch_client()
            source_mtime_requests = {
                key: {
                    log_dir: batch_client.get(f"{log_dir}/{key[0]}/{key[1]}/@modification_time")
                    for log_dir in log_dirs
                }
                for key in existing
            }
            output_attr_requests = {
                (out_cluster, key): batch_client.get(
                    f"{res_root}/{out_cluster}/{key[0]}/{key[1]}/@source_modification_time"
                )
                for key in existing
                for out_cluster in clusters
            }
            batch_client.commit_batch()

            now = datetime.datetime.now()
            for key in existing:
                source_requests = source_mtime_requests[key]
                if not all(request.is_ok() for request in source_requests.values()):
                    continue
                source_mtime = {log_dir: request.get_result() for log_dir, request in source_requests.items()}
                is_stale = False
                for out_cluster in clusters:
                    output_request = output_attr_requests[(out_cluster, key)]
                    # No stored @source_modification_time (table predates the feature):
                    # treat as up to date, don't recompute.
                    if not output_request.is_ok():
                        continue
                    if is_output_table_stale(output_request.get_result(), source_mtime, master_log_dir):
                        is_stale = True
                        break
                if not is_stale:
                    continue
                window_end = datetime.datetime.fromisoformat(key[1]) + LOG_PERIOD_LENGTHS[key[0]]
                recompute_from = window_end + stale_delay
                if now >= recompute_from:
                    stale.append(key)
                else:
                    logger.info("Postponing recompute of %s until %s", key, recompute_from)

    return sorted(missing), sorted(excess), sorted(stale)


def bulk(
    cluster, master_log_dir, proxy_log_dir, tmp_root, result_root, n_threads, period, pool, max_tables, store_for,
    network_project, node_id_dict_cluster, node_id_dict_path, users_to_ignore, token_env_variable,
    recompute_stale, recompute_stale_delay, keep_1d,
):
    store_from = get_store_from(store_for)
    logger.addHandler(logging.StreamHandler())
    logger.level = logging.DEBUG
    token = os.environ.get(token_env_variable)

    new, excess, stale = find_diff(
        cluster, token, master_log_dir, proxy_log_dir, result_root, period, store_from,
        recompute_stale, recompute_stale_delay,
    )
    logger.info("New version")
    logger.info(
        "Processing access-logs src: %s -> tmp: %s -> dst: %s.",
        make_input_log_dirs(master_log_dir, proxy_log_dir), tmp_root, result_root,
    )
    logger.info("Missing in dst:\n%s", "\n".join(f"    {str(item)}" for item in new))
    logger.info("Excess in dst:\n%s", "\n".join(f"    {str(item)}" for item in excess))
    if recompute_stale:
        logger.info("Stale in dst:\n%s", "\n".join(f"    {str(item)}" for item in stale))
    to_process = (new + stale)[:max_tables]
    logger.info("Process:\n%s", "\n".join(f"    {str(item)}" for item in to_process))
    if keep_1d:
        excess = [
            table for table in excess
            if table[1] != "1d" or (store_from is not None and table[2] < store_from)
        ]
    remove_tables(cluster, token, result_root, excess)
    aops.PipelineWatcher(
        aops.Parallel(
            *(
                import_table(
                    cluster, network_project, pool, token, master_log_dir, proxy_log_dir, tmp_root, result_root, *path,
                    node_id_dict_cluster, node_id_dict_path, users_to_ignore, recompute_stale,
                )
                for path in to_process
            ),
            title="Import new access-logs.",
        ),
        logger,
        max_concurrent_operations=n_threads,
    ).wait(abort_concurrent_on_fail=False)


def import_single(
    cluster, pool, master_log_dir, proxy_log_dir, tmp_root, result_root, n_threads, path, network_project,
    node_id_dict_cluster, node_id_dict_path, users_to_ignore, token_env_variable, recompute_stale,
):
    logger.addHandler(logging.StreamHandler())
    logger.level = logging.DEBUG
    token = os.environ.get(token_env_variable)
    aops.PipelineWatcher(
        import_table(
            cluster, network_project, pool, token, master_log_dir, proxy_log_dir, tmp_root, result_root,
            *(path.rsplit("/", 2)[-2:]), node_id_dict_cluster, node_id_dict_path, users_to_ignore, recompute_stale,
        ),
        logger,
        max_concurrent_operations=n_threads,
    ).wait(abort_concurrent_on_fail=False)


def clear(cluster, master_log_dir, proxy_log_dir, result_root, store_for, token_env_variable):
    token = os.environ.get(token_env_variable)
    _, excess, _ = find_diff(
        cluster, token, master_log_dir, proxy_log_dir, result_root, None, get_store_from(store_for), False,
    )
    remove_tables(cluster, token, result_root, excess)
