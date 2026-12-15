from . import dump_yt_clusters, dump_yt_instances, get_yt_instances, local_yt, run_concurrent

from library.python.testing import recipe

from yt.environment import arcadia_interop
from yt.wrapper import cli_helpers

import argparse
import shutil
import os


def _split(s):
    return [x.strip() for x in s.split(",")] if s else []


def start(yt_cluster_factory, args, work_dir=None):
    """recipe entry point (start services)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--cluster-names", type=_split, required=True, help="list of YT cluster names")

    parser.add_argument(
        "--cluster-config-patches",
        action=cli_helpers.ParseStructuredArgument,
        default=None,
        help="config patch for YT cluster in yson format {id={name=value;...};}",
    )
    parser.add_argument(
        "--config-patch",
        action=cli_helpers.ParseStructuredArguments,
        help="the patches in yson format {name=value;...} which will be applied to all of clusters",
        dest="config_patches",
        required=False,
    )

    parser.add_argument(
        "--cleanup-working-directory",
        action="store_true",
        default=False,
        help="clean working directory before recipe start",
    )
    parser.add_argument("--package-dir", help="where to take YT binaries from", default="yt/packages/latest")

    parsed_args, _ = parser.parse_known_args(args)

    if work_dir and parsed_args.cleanup_working_directory and os.path.isdir(work_dir):
        shutil.rmtree(work_dir)

    instances = local_yt.start(
        yt_cluster_factory,
        cluster_names=parsed_args.cluster_names,
        package_dir=parsed_args.package_dir,
        config_patches=parsed_args.config_patches,
        cluster_config_patches=parsed_args.cluster_config_patches,
        work_dir=work_dir,
    )
    dump_yt_instances(instances)

    cluster_list = [instances[x] for x in parsed_args.cluster_names]
    dump_yt_clusters(cluster_list)

    if start_group_components := getattr(cluster_list[0], "start_group_components", None):
        for key, value in start_group_components(cluster_list).items():
            recipe.set_env(key, value)

    # Set YT specific variables.
    for cluster in cluster_list:
        recipe.set_env("YT_PROXY_%s" % cluster.yt_id.upper(), cluster.get_proxy_address())
    recipe.set_env("YT_PROXY", cluster_list[0].get_proxy_address())
    for index, cluster in enumerate(cluster_list):
        # Clusters from other factories lack the attribute.
        job_log_viewer_url = getattr(cluster, "job_log_viewer_url", None)
        if job_log_viewer_url is not None:
            recipe.set_env("YT_JOB_LOG_VIEWER_URL_%s" % cluster.yt_id.upper(), job_log_viewer_url)
            if index == 0:
                recipe.set_env("YT_JOB_LOG_VIEWER_URL", job_log_viewer_url)
    recipe.set_env("YT_USER", "root")  # TODO(nadya73): check if it is needed, remove it?
    recipe.set_env("YT_TOKEN", "yt_token")  # TODO(nadya73): check if it is needed, remove it?
    if "YT_PROXY_URL_ALIASING_CONFIG" in os.environ:  # TODO(nadya73): to check what is it?
        recipe.set_env("YT_PROXY_URL_ALIASING_CONFIG", os.environ["YT_PROXY_URL_ALIASING_CONFIG"])

    return instances


def stop(args):
    """recipe entry point (stop services)."""
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--remove-runtime-data",
        action="store_true",
        default=False,
        help="remove chunk stores and changelogs of stopped clusters",
    )
    parsed_args, _ = parser.parse_known_args(args)

    instances = get_yt_instances()
    run_concurrent(lambda idx: instances[idx].stop(), list(range(len(instances))))

    if parsed_args.remove_runtime_data:
        for idx in range(len(instances)):
            arcadia_interop.remove_runtime_data(os.path.join(instances[idx].work_dir, instances[idx].yt_id))
