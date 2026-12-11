from conftest_lib.conftest_queries import *  # noqa
from conftest_lib.conftest_queries import (
    QueryTracker, build_query_tracker_config, update_query_tracker_environment)

from common import merge_old_dynconfig_into_new_static

from yt_commands import (get, set, create, write_file, exists)

from yt.environment.components.yql_agent import YqlAgent as YqlAgentComponent

from yt.environment.helpers import wait, wait_for_dynamic_config_update

from yt.common import YtError, YtResponseError

from google.protobuf.text_format import Parse, MessageToString

import yql.essentials.providers.common.proto.gateways_config_pb2 as gateways_config_pb2

import contextlib
import datetime
import os
import shutil

import pytest

import yatest.common


class YqlAgent():
    def __init__(self, env, remote_envs, count, libraries, config):
        self.yql_agent = YqlAgentComponent()

        config = {
            "count": count,
            "path": yatest.common.binary_path("yt/yql/agent/bin"),
            "mr_job_bin": yatest.common.binary_path("yt/yql/tools/mrjob/impl/mrjob"),
            "mr_job_udfs_dir": yatest.common.binary_path("yql/essentials/udfs/common"),
            "native_client_supported": True,
            "libraries": libraries,
        } | config

        self.yql_agent.prepare(env, config=config, remote_envs=remote_envs)

        initial_dynamic_config = config.get("initial_dynamic_config")
        if initial_dynamic_config is not None:
            self.apply_dynamic_config(initial_dynamic_config, flavor=config["initial_dynamic_config_flavor"])

    def render_gateways_conf(self, env):
        gateways_text = self.yql_agent.render_gateways_conf()
        return Parse(gateways_text, gateways_config_pb2.TGatewaysConfig())

    def apply_dynamic_config(self, dynconfig, flavor="default"):
        if self.yql_agent.config.get("enable_qtworker", False) and "gateways" in dynconfig:
            config = self.render_gateways_conf(self.yql_agent.env)

            merge_old_dynconfig_into_new_static(config, dynconfig["gateways"])
            filename = f"//sys/yql_agent/proto_gateways/{flavor}.conf"
            create("file", filename, recursive=True, force=True)
            write_file(filename, MessageToString(config).encode('utf-8'))

        config = get("//sys/yql_agent/config")
        config["yql_agent"] = dynconfig
        set("//sys/yql_agent/config", config)

        return config


def copy_yql_configs_to_test_folder(yql_agent):
    for config_path in yql_agent.config_paths:
        test_folder_configs_path = os.path.join(yatest.common.output_path(), "yql_agent_configs")
        os.makedirs(test_folder_configs_path, exist_ok=True)
        shutil.copy(config_path, test_folder_configs_path)


def update_yql_agent_environment(cls, yql_agent):
    if hasattr(cls, "YQL_AGENT_DYNAMIC_CONFIG") :
        config = yql_agent.apply_dynamic_config(getattr(cls, "YQL_AGENT_DYNAMIC_CONFIG"))
        wait_for_dynamic_config_update(yql_agent.yql_agent.client, config, "//sys/yql_agent/instances")


def wait_for_udf_meta_update(client, expected_meta):
    instances = client.list("//sys/yql_agent/instances")

    if not instances:
        return

    def check():
        batch_client = client.create_batch_client()

        responses = [
            batch_client.get("//sys/yql_agent/instances/{0}/orchid/yql_agent/udf_meta".format(instance))
            for instance in instances
        ]
        batch_client.commit_batch()

        for response in responses:
            if not response.is_ok():
                raise YtResponseError(response.get_error())

            if expected_meta != response.get_result():
                return False

        return True

    wait(check, error_message="UDF meta didn't become as expected in time", ignore_exceptions=True)


def setup_udf_registry(cls, yql_agent, udfs):
    client = yql_agent.yql_agent.client
    cluster = yql_agent.yql_agent.env.id

    udfs_root = "//sys/yql_agent/udfs"
    client.create("map_node", udfs_root)

    updated_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
    meta = {}
    for key, entry in udfs.items():
        local_path = yatest.common.binary_path(entry["path"])
        remote_path = f"{udfs_root}/{os.path.basename(local_path)}"

        client.create("file", remote_path)
        with open(local_path, "rb") as f:
            client.write_file(remote_path, f)

        meta[key] = {
            **entry,
            "alias": f"yt://{cluster}{remote_path}",
            "updated_at": updated_at,
        }

    meta = {
        "udfs": meta
    }

    meta_path = f"{udfs_root}/_meta"
    client.create("document", meta_path)
    client.set(meta_path, meta)

    wait_for_udf_meta_update(client, meta)


def build_yql_agent_config(cls):
    config = {}
    config["modify_yql_agent_config"] = getattr(cls, "modify_yql_agent_config", None)
    config["max_supported_yql_version"] = getattr(cls, "MAX_YQL_VERSION", None)
    config["default_yql_ui_version"] = getattr(cls, "DEFAULT_YQL_UI_VERSION", None)
    config["allow_not_released_yql_versions"] = getattr(cls, "ALLOW_NOT_RELEASED_YQL_VERSIONS", True)
    config["subprocess_count"] = getattr(cls, "YQL_SUBPROCESS_COUNT", None)
    config["dynamic_config_update_period"] = getattr(cls, "DYNAMIC_CONFIG_UPDATE_PERIOD", "1s")
    config["initial_dynamic_config"] = getattr(cls, "YQL_AGENT_INITIAL_DYNAMIC_CONFIG", None)
    config["initial_dynamic_config_flavor"] = getattr(cls, "INITIAL_DYNAMIC_CONFIG_FLAVOR", "default")
    config["use_token_resolver"] = getattr(cls, "YQL_USE_TOKEN_RESOLVER", False)

    if getattr(cls, "YQL_QTWORKER", False):
        if config.get("subprocess_count"):
            raise YtError("YQL_QTWORKER and YQL_SUBPROCESS_COUNT cannot be set together")
        config["enable_qtworker"] = True
        config["qtworker_path"] = yatest.common.binary_path("yt/yql/tools/qtworker/qtworker")
        config["qtworker_gateways_conf"] = yatest.common.source_path(
            "yt/yql/cfg/tests/gateways.conf")
        config["qtworker_udf_resolver_path"] = yatest.common.binary_path(
            "yql/essentials/tools/udf_resolver/impl/udf_resolver"
        )
        config["qtworker_udf_dep_stub_path"] = yatest.common.binary_path(
            "yql/essentials/tools/udf_dep_stub/libyql_udf_dep_stub.so")
        config["qtworker_skip_instances"] = getattr(cls, "YQL_QTWORKER_SKIP_INSTANCES", None)

    return config


QT_STATE_BUNDLE = "query_tracker"


def _query_tracker_state_object_ids():
    ids = []
    for path in ("//sys/users/query_tracker", "//sys/users/yql_agent",
                 "//sys/access_control_object_namespaces/queries"):
        if exists(path):
            ids.append(get(path + "/@id"))
    bundle = "//sys/tablet_cell_bundles/" + QT_STATE_BUNDLE
    if exists(bundle):
        attrs = get(bundle + "/@", attributes=["id", "tablet_cell_ids", "areas"])
        ids += [attrs["id"], *attrs["tablet_cell_ids"]]
        ids += [area["id"] for area in attrs["areas"].values()]
    return ids


# Class-scoped: start the yql-agent + qtworker and the query-tracker once and reuse across methods.
@pytest.fixture(scope="class")
def yql_env(request):
    cls = request.cls

    libraries = {}
    if hasattr(cls, "YQL_TEST_LIBRARY"):
        test_lib_path = os.path.join(cls.Env.configs_path, "test_lib.sql")
        libraries["test"] = test_lib_path
        with open(test_lib_path, "w") as fp:
            fp.write(getattr(cls, "YQL_TEST_LIBRARY"))

    config = build_yql_agent_config(cls)

    with contextlib.ExitStack() as stack:
        # Spawn the agent + qtworker first so the warmup overlaps query-tracker setup below.
        agent = YqlAgent(cls.Env, cls.remote_envs, getattr(cls, "NUM_YQL_AGENTS", 1), libraries, config)
        stack.callback(agent.yql_agent.stop)
        agent.yql_agent.run()

        qt = stack.enter_context(QueryTracker(cls.Env, getattr(cls, "NUM_QUERY_TRACKERS", 1),
                                              dedicated_tablet_cell_bundle=QT_STATE_BUNDLE,
                                              config=build_query_tracker_config(cls)))
        update_query_tracker_environment(cls, qt)

        # Block on the agent only now; its init() probe query needs the query-tracker up.
        agent.yql_agent.wait()
        agent.yql_agent.init()

        update_yql_agent_environment(cls, agent)
        copy_yql_configs_to_test_folder(agent.yql_agent)

        udfs = getattr(cls, "YQL_UDF_REGISTRY", {})
        if udfs:
            if not config.get("enable_qtworker"):
                raise YtError("YQL_UDF_REGISTRY requires YQL_QTWORKER to be set")
            setup_udf_registry(cls, agent, udfs)

        cls._cleanup_ignore_object_ids = \
            getattr(cls, "_cleanup_ignore_object_ids", []) + _query_tracker_state_object_ids()

        yield qt, agent


# Thin pass-throughs so the existing tests keep requesting `query_tracker` / `yql_agent` unchanged;
# both resolve to the single class-scoped `yql_env` above.
@pytest.fixture(scope="class")
def query_tracker(yql_env):
    return yql_env[0]


@pytest.fixture(scope="class")
def yql_agent(yql_env):
    return yql_env[1]
