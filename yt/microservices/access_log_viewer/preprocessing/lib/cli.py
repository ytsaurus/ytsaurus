import click
from yt.microservices.access_log_viewer.preprocessing.lib.operations import bulk, import_single, clear

import datetime

DEFAULT_OUTPUT = "//sys/admin/yt-microservices/access_log_viewer"
DEFAULT_TMP = "//sys/admin/yt-microservices/tmp/access-master-log/postprocessing"
DEFAULT_NODE_ID_DICT_PATH = "//sys/admin/yt-microservices/node_id_dict/data"
DEFAULT_TOKEN_ENV_VARIABLE = "YT_ACCESS_LOG_VIEWER_TOKEN"
DEFAULT_MAX_PARALLEL_OPS = 50
DEFAULT_MAX_TABLES_TO_PROCESS = 1
DEFAULT_STORE_FOR = None
DEFAULT_USERS_TO_IGNORE = ["table_mount_informer"]
DEFAULT_RECOMPUTE_STALE_DELAY_HOURS = 48


@click.group()
def main():
    pass


@main.command("bulk")
@click.option(
    "-c",
    "--cluster",
    required=True,
)
@click.option(
    "-i",
    "--master-input",
    required=True,
    help="Directory with master access log tables.",
)
@click.option(
    "--proxy-input",
    help="Directory with proxy access log tables.",
)
@click.option(
    "-o",
    "--output",
    default=DEFAULT_OUTPUT,
)
@click.option(
    "-t",
    "--tmp",
    default=DEFAULT_TMP,
)
@click.option(
    "-n",
    "--max-parallel-ops",
    default=DEFAULT_MAX_PARALLEL_OPS,
)
@click.option(
    "-p",
    "--period",
    type=click.Choice(["30min", "1d"]),
    default=None,
)
@click.option("--pool", default=None)
@click.option(
    "--max-tables",
    type=int,
    default=DEFAULT_MAX_TABLES_TO_PROCESS,
)
@click.option(
    "--store-for",
    type=int,
    default=DEFAULT_STORE_FOR,
    help=(
        "Retention period in months for 1d tables: older source tables are not processed, "
        "older output tables are removed."
    ),
)
@click.option(
    "--network-project",
)
@click.option(
    "--node-id-dict-path",
    default=DEFAULT_NODE_ID_DICT_PATH,
)
@click.option(
    "--node-id-dict-cluster",
    default=None,
    help="Cluster with the node ID dictionary. Defaults to --cluster.",
)
@click.option(
    "--users-to-ignore",
    type=str,
    multiple=True,
    default=DEFAULT_USERS_TO_IGNORE,
)
@click.option(
    "--token-env-variable",
    type=str,
    default=DEFAULT_TOKEN_ENV_VARIABLE,
)
@click.option(
    "--recompute-stale",
    is_flag=True,
    default=False,
    help="Recompute outputs when source table @modification_time changed since last run.",
)
@click.option(
    "--recompute-stale-delay-hours",
    type=float,
    default=DEFAULT_RECOMPUTE_STALE_DELAY_HOURS,
    help=(
        "With --recompute-stale, do not recompute an output until this many hours have passed since the end of the source table's time window."
    ),
)
@click.option(
    "--keep-1d",
    is_flag=True,
    default=False,
    help=(
        "Keep 1d output tables whose source table no longer exists, "
        "within the --store-for period if it is set."
    ),
)
def import_access_log_tables(
    cluster, master_input, proxy_input, tmp, output, max_parallel_ops, period, pool, max_tables, store_for,
    network_project, node_id_dict_path, node_id_dict_cluster, users_to_ignore, token_env_variable,
    recompute_stale, recompute_stale_delay_hours, keep_1d,
):
    bulk(
        cluster, master_input, proxy_input, tmp, output, max_parallel_ops, period, pool, max_tables, store_for,
        network_project, node_id_dict_cluster, node_id_dict_path, users_to_ignore,
        token_env_variable, recompute_stale, datetime.timedelta(hours=recompute_stale_delay_hours), keep_1d,
    )


@main.command("import")
@click.option(
    "--path",
)
@click.option(
    "-c",
    "--cluster",
    required=True,
)
@click.option(
    "-i",
    "--master-input",
    required=True,
    help="Directory with master access log tables.",
)
@click.option(
    "--proxy-input",
    help="Directory with proxy access log tables.",
)
@click.option(
    "-o",
    "--output",
    default=DEFAULT_OUTPUT,
)
@click.option(
    "-t",
    "--tmp",
    default=DEFAULT_TMP,
)
@click.option(
    "-n",
    "--max-parallel-ops",
    default=DEFAULT_MAX_PARALLEL_OPS,
)
@click.option(
    "--pool",
    default=None,
)
@click.option(
    "--network-project",
)
@click.option(
    "--node-id-dict-path",
    default=DEFAULT_NODE_ID_DICT_PATH,
)
@click.option(
    "--node-id-dict-cluster",
    default=None,
    help="Cluster with the node ID dictionary. Defaults to --cluster.",
)
@click.option(
    "--users-to-ignore",
    type=str,
    multiple=True,
    default=DEFAULT_USERS_TO_IGNORE,
)
@click.option(
    "--token-env-variable",
    type=str,
    default=DEFAULT_TOKEN_ENV_VARIABLE,
)
@click.option(
    "--recompute-stale",
    is_flag=True,
    default=False,
    help="Recompute outputs when source table @modification_time changed since last run.",
)
def import_single_table(
    cluster, pool, master_input, proxy_input, tmp, output, max_parallel_ops, path, network_project, node_id_dict_path,
    node_id_dict_cluster, users_to_ignore, token_env_variable, recompute_stale,
):
    import_single(
        cluster, pool, master_input, proxy_input, tmp, output, max_parallel_ops, path, network_project, node_id_dict_cluster,
        node_id_dict_path, users_to_ignore, token_env_variable, recompute_stale,
    )


@main.command("clear")
@click.option(
    "-c",
    "--cluster",
    required=True,
)
@click.option(
    "-i",
    "--master-input",
    required=True,
    help="Directory with master access log tables.",
)
@click.option(
    "--proxy-input",
    help="Directory with proxy access log tables.",
)
@click.option(
    "-o",
    "--output",
    default=DEFAULT_OUTPUT,
)
@click.option(
    "--store-for",
    default=DEFAULT_STORE_FOR,
    type=int,
)
@click.option(
    "--token-env-variable",
    type=str,
    default=DEFAULT_TOKEN_ENV_VARIABLE,
)
def clear_excess(cluster, master_input, proxy_input, output, store_for, token_env_variable):
    clear(cluster, master_input, proxy_input, output, store_for, token_env_variable)


if __name__ == '__main__':
    main()
