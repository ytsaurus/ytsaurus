import functools
import itertools
import json
import os
import os.path
import resource
import shutil
import urllib.parse
import urllib.request

import pytest

import yatest.common

import yt.yson as yson

from library.python.port_manager import PortManager

from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone

from yt.environment import init_operations_archive
from yt.environment.helpers import (
    assert_items_equal,
    read_config,
    wait_for_dynamic_config_update,
)

from yt.wrapper.flow_commands import PipelineState, get_pipeline_state
from yt.wrapper.ypath import parse_ypath

from yt.yql.tests.common.test_framework.test_utils import (
    wait_pipeline_condition_or_failed_jobs,
    wait_pipeline_state_or_failed_jobs,
    create_flow_logs_replicators,
    dump_pipeline_jobs_stderr,
    convert_gateways_config_to_proto_text,
    wait_for_debug,
    FlowDebugHelper,
)

from yt_commands import (
    abort_op, authors, create, mount_table, insert_rows, select_rows,
    list_queue_consumer_registrations,
    raises_yt_error, get, get_driver, wait,
)

from yt_queries import get_query, start_query
from yt_queue_agent_test_base import TestQueueAgentBase


def get_test_id(request):
    prefix_parts = [
        request.cls.__name__.lower() if request.cls else "test",
        request.function.__name__.lower()
    ]

    if hasattr(request.node, "callspec"):
        indices = request.node.callspec.indices
        for param in request.node.callspec.params.keys():
            prefix_parts.append(str(indices[param]))

    return ".".join(prefix_parts)


def ts(seconds):
    return seconds * 1_000_000


def with_ytflow_default_settings(**new_values):
    def decorator(test):
        @functools.wraps(test)
        def wrapper(self, *args, **kwargs):
            client = self.Env.create_client()
            config_path = "//sys/yql_agent/config"
            old_config = client.get(config_path)

            try:
                for name, value in new_values.items():
                    self.set_default_setting(name, value, client)

                return test(self, *args, **kwargs)
            finally:
                client.set(config_path, old_config)
                wait_for_dynamic_config_update(
                    client,
                    old_config,
                    "//sys/yql_agent/instances"
                )

        return wrapper

    return decorator


class TestYtflowBase(TestQueueAgentBase):
    REMOVE_OPERATIONS_ARCHIVE_ON_TEARDOWN = False
    PREPARE_QUEUE_AGENT_STATE_ONCE = True
    CLASS_TEST_LIMIT = 1000
    ENABLE_MULTIDAEMON = True

    # Make newly materialized operations eligible for scheduling promptly.
    DELTA_SCHEDULER_CONFIG = {
        "scheduler": {
            "fair_share_update_period": 10,
        },
    }

    # Tolerate heartbeat delays without restarting runtime jobs.
    DELTA_CONTROLLER_AGENT_CONFIG = {
        "controller_agent": {
            "job_tracker": {
                "node_disconnection_timeout": 10000,
            },
        },
    }

    # Avoid tablet commit timestamp batching and reuse nearby resource-limit checks.
    DELTA_NODE_CONFIG = {
        # Persist tablet journal records without the data-node batching delay.
        "data_node": {
            "multiplexed_changelog": {
                "flush_period": 0,
            },
        },
        # Request transaction timestamps without waiting for a batch to accumulate.
        "cluster_connection": {
            "timestamp_provider": {
                "batch_period": 0,
            },
        },
        "tablet_node": {
            # Synchronize prerequisite leases without delaying the first write.
            "hive_manager": {
                "sync_delay": 0,
            },
            # Send journal batches promptly once data-node flush batching is disabled.
            "changelogs": {
                "writer": {
                    "max_batch_delay": 0,
                },
            },
            # Reuse account resource-limit checks across nearby tablet writes.
            "security_manager": {
                "resource_limits_cache": {
                    "expire_after_successful_update_time": 1000,
                    "refresh_time": 1000,
                    "expiration_period": 1000,
                },
            },
        },
    }

    # Flush master mutations and deliver leadership leases without batching delays.
    DELTA_MASTER_CONFIG = {
        "changelogs": {
            "flush_period": 0,
        },
        "hive_manager": {
            "post_batching_period": 0,
        },
    }

    # Avoid timestamp batching waits when starting and locking cache transactions.
    DELTA_RPC_PROXY_CONFIG = {
        "api_service": {
            "enable_large_columnar_statistics": True,
        },
        "cluster_connection": {
            "timestamp_provider": {
                "batch_period": 0,
            },
        },
    }

    # Avoid cross-proxy batching delays in the local single-proxy test environment.
    DELTA_QUEUE_CONSUMER_REGISTRATION_MANAGER_CONFIG = {
        "cache": {
            "batch_lookup": {
                "startup_batch_delay": 0,
            },
        },
    }

    # Pick up submitted queries and refresh active-query ownership more frequently.
    QUERY_TRACKER_DYNAMIC_CONFIG = {
        "active_query_acquisition_period": 100,
        "active_query_ping_period": 100,
    }

    NUM_MASTERS = 1
    NUM_DISCOVERY_SERVERS = 1
    NUM_NODES = 3
    NUM_HTTP_PROXIES = 1
    NUM_RPC_PROXIES = 1
    NUM_SCHEDULERS = 1
    NUM_YQL_AGENTS = 1
    NUM_QUEUE_AGENTS = 1
    NUM_QUERY_TRACKER = 1
    ENABLE_HTTP_PROXY = True
    ENABLE_RPC_PROXY = True
    USE_DYNAMIC_TABLES = True

    DELTA_DRIVER_CONFIG = {
        "cluster_connection_dynamic_config_policy": "from_cluster_directory",
    }

    MAX_YQL_VERSION = '2025.05'
    DEFAULT_YQL_UI_VERSION = '2025.01'

    PIPELINE_PATH = '//tmp/pipeline'

    YT_TABLE_PATH = '//tmp/Table'
    YT_CONSUMER_PATH = '//tmp/main_consumer'

    YTFLOW_WORKER_BIN = yatest.common.binary_path("yt/yql/tools/ytflow_worker/ytflow_worker")

    @classmethod
    def get_operations_archive_prepared(cls):
        return cls._operations_archive_prepared

    @classmethod
    def set_operations_archive_prepared(cls, value):
        cls._operations_archive_prepared = value

    @classmethod
    def setup_class(cls):
        # Effectively disable mlock calls for test runs.
        mlock_limits = resource.getrlimit(resource.RLIMIT_MEMLOCK)
        try:
            resource.setrlimit(resource.RLIMIT_MEMLOCK, (0, mlock_limits[1]))
            super(TestYtflowBase, cls).setup_class()
        finally:
            resource.setrlimit(resource.RLIMIT_MEMLOCK, mlock_limits)

        cls.set_operations_archive_prepared(False)

    def setup_method(self, method):
        super(TestYtflowBase, self).setup_method(method)

        if not self.get_operations_archive_prepared():
            client = self.Env.create_client()
            init_operations_archive.create_tables_latest_version(client)

            if not self.REMOVE_OPERATIONS_ARCHIVE_ON_TEARDOWN:
                self.add_cleanup_ignore_object_ids(
                    client.get("//sys/accounts/operations_archive/@id")
                )

            self.set_operations_archive_prepared(True)

    def teardown_method(self, method):
        # Stop the runtime operation before cleaning cross-cluster pipeline metadata.
        vanilla_info = get(
            f"{self.PIPELINE_PATH}/@_yql_ytflow_vanilla_info",
            default=None,
        )

        if vanilla_info is not None and "operation_id" in vanilla_info:
            driver = get_driver(cluster=vanilla_info["runtime_cluster"])
            abort_op(vanilla_info["operation_id"], driver=driver)
            self._wait_for_jobs_to_vanish(driver=driver)

        super(TestYtflowBase, self).teardown_method(method)

        if self.REMOVE_OPERATIONS_ARCHIVE_ON_TEARDOWN:
            self.set_operations_archive_prepared(False)

    @classmethod
    def modify_yql_agent_config(cls, config):
        run_vanilla_operation = cls.debug_flow_output_directory is None
        config.setdefault('dynamic_config_manager', {})['update_period'] = 100

        config['yql_agent']['ytflow_gateway_config'] = dict(
            ytflow_worker_bin=cls.YTFLOW_WORKER_BIN,
            gateway_threads=1,
            default_settings=[
                dict(name='_RpcTimeout', value='10s'),
                dict(name='ResultTimeout', value='2m'),
                dict(name='_ResultTransactionTimeout', value='1m'),
                dict(name='_ResultTransactionPingPeriod', value='10s'),
                dict(name='_ResultCleanupBackoffInvocationCount', value='10'),
                dict(name='_ResultCleanupBackoffMin', value='1s'),
                dict(name='_ResultCleanupBackoffMax', value='5s'),
                dict(name='_ResultCleanupBackoffMultiplier', value='1.5'),
                dict(name='_ResultCleanupBackoffJitter', value='0.1'),
                dict(name='_ResultRowsLimit', value='1000'),
                dict(name='_ResultReadMaxRowCount', value='1024'),
                dict(name='_ResultReadMaxDataWeight', value='4M'),
                dict(name='_ResultReadPollInterval', value='100ms'),
                dict(name='_MasterLockTimeout', value='2m'),
                dict(name='_MasterLockPingPeriod', value='30s'),
                # Controller timings (ms) patched into the controller job config.
                dict(name='_ControllerConfig',
                     value='{warm_up_time=0;scheduler_period=10;no_spec_iteration_backoff=100;'
                           'cache_period=100;feedback_period=10;'
                           'publish_retry_period=1000;'
                           'publish_request_timeout=10000;'
                           'election_manager={transaction_timeout=10000;transaction_ping_period=100;'
                           'lock_acquisition_period=100;leader_cache_update_period=100;};'
                           'controller_service={set_spec_retry_period=100};}'),
                dict(name='_ControllerConnectorConfig',
                     value='{controller_heartbeat_period=10;controller_discover_period=100;'
                           'controller_wait_timeout=1000;controller_heartbeat_rpc_timeout=1000;'
                           'controller_handshake_rpc_timeout=1000;'
                           'controller_heartbeat_failure_backoff=100;controller_handshake_failure_backoff=100;}'),
                # Balancer timings (ms) merged into the dynamic pipeline spec's job_manager.
                dict(name='_JobManagerConfig', value='{rebalance_sync_period=100;}'),
                dict(name='_ComputationConfig',
                     value='{batch_duration=100;empty_batch_backoff=25;}'),
                dict(name='_YtQueueSourceUpdateInfoPeriod', value='100ms'),
                dict(name='_EnablePortoResourceTracker', value='false'),
                dict(name='_SolomonExporterConfig', value='{enable_self_profiling=%false;}'),
                dict(name='_UseCpuAwareBalancer', value='false'),
                dict(name='_FiniteStreams', value=str(run_vanilla_operation)),
                dict(name='_YtUseSourceWatermark', value='false'),
                dict(name='EnableComputationPatternResources', value='false'),
                dict(name='DistinctAggregationMaxSetSize', value='10000'),
                dict(name='_ControllerWriteFullLogsToYT', value='true'),
                dict(name='_ControllerWriteLogsToFile', value='false'),
                dict(name='_ControllerLogLevel', value='debug'),
                dict(name='_ControllerEnableStderrLogging', value='false'),
                dict(name='_WorkerWriteLogsToYT', value='true'),
                dict(name='_WorkerWriteLogsToFile', value='false'),
                dict(name='_WorkerLogLevel', value='debug'),
                dict(name='_WorkerEnableStderrLogging', value='false'),
                dict(name='_LogsDirectory', value='logs'),
                dict(name='YtPartitionCount', value='1'),
                dict(name='_SwitchComputationNodeBufferSizeBytes', value='0'),
                dict(name='_RunVanillaOperation', value=str(run_vanilla_operation)),
            ],
            cluster_mapping=[dict(
                name=cls.Env.id,
                real_name=cls.Env.id,
                proxy_url=cls.Env.get_http_proxy_address(),
            )],
        )

        cls.extend_yql_agent_config(config)

        yt_gateway_config = config['yql_agent']['gateway_config']
        yt_gateway_config['mr_job_udfs_dir'] = ";".join([
            yt_gateway_config['mr_job_udfs_dir'],
            yatest.common.binary_path("yt/yql/tests/agent/throwing_udf"),
        ])

    @classmethod
    def extend_yql_agent_config(cls, config):
        pass

    @classmethod
    def set_default_setting(cls, name, value, client):
        config = client.get("//sys/yql_agent/config")

        current_map = config
        for key in ("yql_agent", "gateways", "ytflow"):
            current_map = current_map.setdefault(key, yson.YsonMap())

        settings = current_map.setdefault("default_settings", yson.YsonList())

        result_setting = yson.YsonMap({
            "name": name,
            "value": value
        })

        found = False
        for setting in settings:
            if setting["name"] == name:
                found = True
                setting.update(result_setting)

        if not found:
            settings.append(result_setting)

        client.set("//sys/yql_agent/config", config)

        wait_for_dynamic_config_update(client, config, "//sys/yql_agent/instances")

    @classmethod
    def dump_gateways_from_yql_agent_config_as_proto_text(
        cls, yql_agent_config_path, destination_gateways_conf_path
    ):
        yql_agent_config = read_config(yql_agent_config_path)

        gateways_config = {
            "yt": yql_agent_config['yql_agent']['gateway_config'],
            "ytflow": yql_agent_config['yql_agent']['ytflow_gateway_config'],
        }

        yt_cluster_mapping = gateways_config['yt']['cluster_mapping']
        for mapping in yt_cluster_mapping:
            mapping['YTToken'] = "dummy_token"

        ytflow_cluster_mapping = gateways_config['ytflow']['cluster_mapping']
        for mapping in ytflow_cluster_mapping:
            mapping['token'] = "dummy_token"

        cls.extend_debug_gateways_config(gateways_config, yql_agent_config)

        with open(destination_gateways_conf_path, "w") as f:
            f.write(convert_gateways_config_to_proto_text(gateways_config))

    @classmethod
    def extend_debug_gateways_config(cls, gateways_config, yql_agent_config):
        pass

    @classmethod
    def setup_yql_debug_environment(
        cls, yql_agent_config_path, destination_gateways_conf_path,
        query_text_source_path, query_text_destination_path
    ):
        cls.dump_gateways_from_yql_agent_config_as_proto_text(
            yql_agent_config_path, destination_gateways_conf_path)

        shutil.copy(query_text_source_path, query_text_destination_path)

        wait_for_debug()

    @pytest.fixture(scope="class", autouse=True)
    def setup_debug_yql_output_directory(self):
        cls = type(self)
        cls.debug_yql_output_directory = os.getenv("DEBUG_YQL_OUTPUT_DIRECTORY")
        if cls.debug_yql_output_directory is not None:
            os.makedirs(cls.debug_yql_output_directory, exist_ok=True)

    @pytest.fixture(scope="class", autouse=True)
    def setup_debug_flow_output_directory(self):
        cls = type(self)
        cls.debug_flow_output_directory = os.getenv("DEBUG_FLOW_OUTPUT_DIRECTORY")
        if cls.debug_flow_output_directory is not None:
            os.makedirs(cls.debug_flow_output_directory, exist_ok=True)

    @pytest.fixture(autouse=True)
    def setup_yt_utils(self):
        self.yt_table_index_generator = itertools.count()

    def _allocate_yt_table_path(self):
        table_index = next(self.yt_table_index_generator)
        table_path = self.YT_TABLE_PATH + str(table_index)
        return table_path

    def _wait_yt_table_mounted(self, table_path, cluster=None):
        driver = None
        if cluster is not None:
            driver = get_driver(cluster=cluster)

        wait(
            lambda: get(table_path + "/@tablet_state", driver=driver) == "mounted",
            sleep_backoff=0.05,
            timeout=30)

    def _create_yt_table(self, input_table_attrs, cluster=None, wait_for_mount=True):
        table_path = self._allocate_yt_table_path()
        input_table_attrs.update(dynamic=True)
        driver = get_driver(cluster=cluster) if cluster is not None else None
        create("table", table_path, attributes=input_table_attrs, driver=driver)
        mount_table(table_path, driver=driver)
        if wait_for_mount:
            self._wait_yt_table_mounted(table_path, cluster=cluster)

        return table_path

    def _write_yt_table(self, table_path, rows, cluster=None):
        driver = get_driver(cluster=cluster) if cluster is not None else None
        insert_rows(table_path, rows, driver=driver)

    def _read_yt_table(self, table_path, cluster=None):
        driver = get_driver(cluster=cluster) if cluster is not None else None
        result = list(select_rows(f"* from [{table_path}]", driver=driver))
        self._remove_system_columns(result)
        return result

    def _assert_yt_table_content(self, table_path, expected_rows, cluster=None):
        assert_items_equal(self._read_yt_table(table_path, cluster=cluster), expected_rows)

    def _get_yt_table_key_columns(self, table_path):
        schema = get(f"{table_path}/@schema")
        return [column["name"] for column in schema if "sort_order" in column]

    def _assert_yt_table_key_columns(self, table_path, expected_key_columns):
        assert self._get_yt_table_key_columns(table_path) == list(expected_key_columns)

    def _get_single_flow_worker(self, client):
        workers = client.get_flow_view(self.PIPELINE_PATH, cache=False)["state"]["workers"]
        assert len(workers) == 1
        return next(iter(workers.values()))

    @staticmethod
    def _read_flow_worker_monitoring(monitoring_address, path):
        # JSON requests are Solomon pulls by default, which converts counters to
        # per-grid rate gauges. Read cumulative counters for deterministic assertions.
        request = urllib.request.Request(
            f"http://{monitoring_address}{path}",
            headers={"X-YT-IsSolomonPull": "0"},
        )
        with urllib.request.urlopen(request, timeout=10) as response:
            return json.load(response)

    @staticmethod
    def _get_flow_worker_counter(sensors, sensor_name, required_labels):
        values = [
            sensor["value"]
            for sensor in sensors
            if sensor.get("labels", {}).get("sensor") == sensor_name
            and all(
                sensor.get("labels", {}).get(label) == value
                for label, value in required_labels.items()
            )
        ]
        assert values
        # Solomon exports the same tagged counter through several tag projections.
        return max(values)

    @pytest.fixture
    def run_query(self, request):
        test_output_directory = os.path.join(
            yatest.common.output_path(), get_test_id(request))

        os.makedirs(test_output_directory)

        def wait_if_yql_debug_requested(query_text_path, artifact_subdirectory):
            if self.debug_yql_output_directory is not None:
                debug_output_directory = self.debug_yql_output_directory
                if artifact_subdirectory is not None:
                    debug_output_directory = os.path.join(
                        debug_output_directory,
                        artifact_subdirectory,
                    )
                    os.makedirs(debug_output_directory, exist_ok=True)

                self.setup_yql_debug_environment(
                    os.path.join(yatest.common.output_path(), "yql_agent_configs", "yql_agent-0.yson"),
                    os.path.join(debug_output_directory, "gateways.conf"),
                    query_text_path,
                    os.path.join(debug_output_directory, "query.yql"))

        def wait_if_flow_debug_requested(
            client,
            port_manager,
            invocation_output_directory,
            artifact_subdirectory,
        ):
            if self.debug_flow_output_directory is not None:
                debug_output_directory = self.debug_flow_output_directory
                if artifact_subdirectory is not None:
                    debug_output_directory = os.path.join(
                        debug_output_directory,
                        artifact_subdirectory,
                    )
                    os.makedirs(debug_output_directory, exist_ok=True)

                flowDebugHelper = FlowDebugHelper(
                    "primary",
                    self.Env.get_http_proxy_address(),
                    client,
                    self.PIPELINE_PATH,
                    self.YTFLOW_WORKER_BIN,
                    port_manager)

                flowDebugHelper.setup_flow_debug_environment(
                    os.path.join(invocation_output_directory, "setup_pipeline_spec_config.yson"),
                    debug_output_directory,
                    controller_wait_retries=5,
                    controller_retry_delay=5,
                    flow_command_timeout=600)

        call_stacks = []

        def impl(
            query_text,
            yql_version=self.MAX_YQL_VERSION,
            target_state=PipelineState.Completed,
            artifact_subdirectory=None,
            on_target_state_reached=None,
            success_condition=None,
            success_condition_timeout=120,
            expect_pipeline_task=None,
        ):
            with ExitStack() as stack:
                port_manager = stack.enter_context(PortManager())
                pipeline_path = self.PIPELINE_PATH
                invocation_output_directory = test_output_directory
                if artifact_subdirectory is not None:
                    invocation_output_directory = os.path.join(
                        test_output_directory,
                        artifact_subdirectory,
                    )
                    os.makedirs(invocation_output_directory)

                query_text_path = os.path.join(
                    invocation_output_directory,
                    "query.yql",
                )

                query_text = self._make_query_text(query_text, port_manager)

                with open(query_text_path, "w") as f:
                    f.write(query_text)

                wait_if_yql_debug_requested(query_text_path, artifact_subdirectory)

                client = self.Env.create_client()

                self.set_default_setting(
                    "_DumpPipelineSpecToDirectory",
                    invocation_output_directory,
                    client,
                )

                controller_logs_replicator, worker_logs_replicator = create_flow_logs_replicators(
                    self.PIPELINE_PATH,
                    invocation_output_directory,
                    logs_batch_size=1000,
                    output_file_prefix="",
                    yt_client=client)

                stack.enter_context(controller_logs_replicator)
                stack.enter_context(worker_logs_replicator)
                query = start_query("yql", query_text, settings={"yql_version": yql_version})
                query.track()
                if expect_pipeline_task is not None:
                    progress = query.get()["progress"]
                    if expect_pipeline_task:
                        assert len(progress["yql_task_info"]["Write"][0]["Tasks"]) == 1
                    else:
                        assert "yql_task_info" not in progress
                if target_state is None:
                    return client

                wait_if_flow_debug_requested(
                    client,
                    port_manager,
                    invocation_output_directory,
                    artifact_subdirectory,
                )

                try:
                    wait_pipeline_state_or_failed_jobs(
                        target_state, pipeline_path,
                        client=client,
                        timeout=600,
                        poll_period=0.1)

                    if on_target_state_reached is not None:
                        on_target_state_reached(client)

                    if success_condition is not None:
                        wait_pipeline_condition_or_failed_jobs(
                            lambda current_state: success_condition(client, current_state),
                            pipeline_path,
                            client=client,
                            timeout=success_condition_timeout,
                            condition_description="query success condition",
                            ignore_exceptions=True,
                            poll_period=0.1,
                        )

                finally:
                    dump_pipeline_jobs_stderr(
                        self.PIPELINE_PATH,
                        os.path.join(
                            invocation_output_directory,
                            "pipeline_jobs.stderr",
                        ),
                        client=client,
                        operation_driver_factory=lambda cluster: get_driver(cluster=cluster))

                call_stacks.append(stack.pop_all())
                return client

        try:
            yield impl
        finally:
            for stack in reversed(call_stacks):
                stack.close()

    def _make_query_text(self, query_text, port_manager):
        query_text_header = f"""
use primary;

pragma Engine = "ytflow";

pragma Ytflow.Cluster = "primary";
pragma Ytflow.PipelinePath = "{self.PIPELINE_PATH}";

pragma Ytflow.YtConsumerPath = "{self.YT_CONSUMER_PATH}";
pragma Ytflow.ControllerRpcPort = "{port_manager.get_port()}";
pragma Ytflow.ControllerMonitoringPort = "{port_manager.get_port()}";
pragma Ytflow.WorkerRpcPort = "{port_manager.get_port()}";
pragma Ytflow.WorkerMonitoringPort = "{port_manager.get_port()}";

pragma Ytflow.ControllerCount = "1";
pragma Ytflow.ControllerCpuLimit = "1.0";
pragma Ytflow.ControllerMemoryLimit = "1G";

pragma Ytflow.WorkerCount = "1";
pragma Ytflow.WorkerCpuLimit = "1.0";
pragma Ytflow.WorkerMemoryLimit = "1G";

{self.get_additional_query_pragmas()}
"""

        return '\n'.join([query_text_header, query_text])

    @contextmanager
    def _result_query(self, query_text, yql_version=None, *, build_raw_result=False):
        settings = {"yql_version": yql_version or self.MAX_YQL_VERSION}
        if build_raw_result:
            settings["build_raw_result"] = True

        with PortManager() as ports:
            query = start_query(
                "yql",
                self._make_query_text(query_text, ports),
                settings=settings,
            )
            try:
                yield query
            finally:
                if query.get_state() not in ("completed", "failed", "aborted"):
                    query.abort()
                    query.track(raise_on_unsuccess=False)

    def _create_input_queue_with_value(self, count):
        path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "int64"},
            ]),
        ))
        self._write_yt_table(path, [{"value": i} for i in range(count)])
        return path

    def _assert_results_cleaned(self):
        client = self.Env.create_client()
        path = self.PIPELINE_PATH + "/yql_ytflow_tmp"
        wait(lambda: not client.exists(path) or not client.list(path))

    def get_additional_query_pragmas(self):
        return ""

    def _remove_system_columns(self, rows):
        system_columns = ["$tablet_index", "$row_index", "$timestamp", "$cumulative_data_weight"]

        for row in rows:
            for system_column in system_columns:
                row.pop(system_column, None)

    def _make_queue_schema(self, schema):
        return [
            {"name": "$timestamp", "type": "uint64"},
            {"name": "$cumulative_data_weight", "type": "int64"},
        ] + schema


class TestYtflowPipelineOwnership(TestYtflowBase):
    PIPELINE_PATH = "//tmp/ownership/pipelines/owned"

    @authors("spreis")
    @pytest.mark.timeout(300)
    @with_ytflow_default_settings(_RunVanillaOperation="false")
    def test_pipeline_ownership(self, query_tracker, yql_agent):
        schema = self._make_queue_schema(
            [
                {"name": "value", "type": "int64"},
            ]
        )
        input_path = self._create_yt_table(dict(schema=schema))
        output_path = self._create_yt_table(dict(schema=schema))
        self._write_yt_table(input_path, [{"value": 1}])
        client = self.Env.create_client()
        prefix = "//tmp/ownership/"

        with PortManager() as ports:
            pragmas = "\n".join(
                f'pragma Ytflow.{name} = "{ports.get_port()}";'
                for name in (
                    "ControllerRpcPort",
                    "ControllerMonitoringPort",
                    "WorkerRpcPort",
                    "WorkerMonitoringPort",
                )
            )

            def deploy(path, expected_error=None):
                query = start_query(
                    "yql",
                    f"""
use primary;
pragma Engine = "ytflow";
pragma Ytflow.Cluster = "primary";
pragma Ytflow.PipelinePath = "{path}";
pragma Ytflow.ControllerCount = "1";
pragma Ytflow.ControllerCpuLimit = "1.0";
pragma Ytflow.ControllerMemoryLimit = "1G";
pragma Ytflow.WorkerCount = "1";
pragma Ytflow.WorkerCpuLimit = "1.0";
pragma Ytflow.WorkerMemoryLimit = "1G";
{pragmas}
insert into `{output_path}` select * from `{input_path}`;
""",
                    settings={"yql_version": self.MAX_YQL_VERSION},
                )
                if expected_error is not None:
                    with raises_yt_error(expected_error):
                        query.track()
                else:
                    query.track()
                    assert "operation_id" not in client.get(path + "/@_yql_ytflow_vanilla_info")
                    assert "yql_task_info" not in query.get()["progress"]

            path = self.PIPELINE_PATH
            deploy(path)
            node_id = client.get(path + "/@id")
            assert client.get(path + "/yql_ytflow/@type") == "map_node"
            assert client.get(path + "/@pipeline_format_version") == 1
            deploy(path)
            assert client.get(path + "/@id") == node_id
            # Legacy roots have the same ownership marker without a format attribute.
            client.remove(path + "/@pipeline_format_version")
            deploy(path)
            assert client.get(path + "/@id") == node_id
            assert client.get(path + "/@pipeline_format_version") == 1

            for name, version, marker, error in [
                ("ordinary", None, False, "no YQL pipeline marker"),
                ("flow_without_yql", 1, False, "no YQL pipeline marker"),
                ("future_flow_without_yql", 2, False, "no YQL pipeline marker"),
                ("future_yql", 2, True, "unsupported YQL pipeline format version"),
                ("invalid_yql", 0, True, "unsupported YQL pipeline format version"),
            ]:
                path = prefix + "pipelines/" + name
                attributes = {"sentinel": "keep"}
                if version is not None:
                    attributes["pipeline_format_version"] = version
                client.create("map_node", path, recursive=True, attributes=attributes)
                client.create("document", path + "/payload")
                if marker:
                    client.create("map_node", path + "/yql_ytflow")
                node_id = client.get(path + "/@id")
                contents = client.get(path)
                deploy(path, error)
                assert client.get(path + "/@id") == node_id
                assert client.get(path) == contents
                assert client.get(path + "/@sentinel") == "keep"
                assert client.get_attribute(path, "pipeline_format_version", None) == version
                assert not client.exists(path + "/yql_ytflow/master_lock")

            owned_path = self.PIPELINE_PATH
            owned_contents = client.get(owned_path)
            client.link(owned_path, prefix + "root_alias")
            deploy(prefix + "root_alias", "must not contain Cypress links")
            client.link(prefix + "pipelines", prefix + "parent_alias")
            deploy(prefix + "parent_alias/owned", "must not contain Cypress links")
            assert client.get(owned_path) == owned_contents
            deploy(prefix + "parent_alias/new", "must not contain Cypress links")
            assert not client.exists(prefix + "pipelines/new")

            marker_target = prefix + "marker_target"
            client.create("map_node", marker_target)
            path = prefix + "pipelines/linked_marker"
            client.create("map_node", path, attributes={"pipeline_format_version": 1})
            client.link(marker_target, path + "/yql_ytflow")
            deploy(path, "YQL pipeline marker must be a map node")
            assert client.get(marker_target) == {}

            # Equivalent literal escaping is allowed, including non-ASCII names.
            path = prefix + "pipelines/пайплайн"
            deploy(path)
            assert client.get(path + "/yql_ytflow/@type") == "map_node"


class TestYtflowPipelineDeployment(TestYtflowBase):
    @pytest.fixture
    def deploy(self, run_query):
        def impl(mode, body, directory, target_state=PipelineState.Working, *, expect_pipeline_task=True):
            return run_query(
                f'pragma Ytflow.PipelineCreateMode = "{mode}";\n{body}',
                target_state=target_state,
                artifact_subdirectory=directory,
                expect_pipeline_task=expect_pipeline_task,
            )

        return impl

    @authors("spreis")
    @pytest.mark.timeout(300)
    @with_ytflow_default_settings(_FiniteStreams="false")
    def test_pipeline_create_mode(self, query_tracker, yql_agent, deploy):
        schema = self._make_queue_schema([{"name": "value", "type": "int64"}])
        source = self._create_yt_table(dict(schema=schema))
        first_output = self._allocate_yt_table_path()
        next_output = self._allocate_yt_table_path()

        def insert(output):
            return f'insert into `{output}` select * from `{source}`;'

        client = self.Env.create_client()
        other_output = self._allocate_yt_table_path()
        multiple_outputs = f"{insert(first_output)} {insert(other_output)}"
        for directory, first in [("single", insert(first_output)), ("multiple", multiple_outputs)]:
            with raises_yt_error("at most one deployment"):
                deploy("replace", f"{first} COMMIT; {insert(next_output)}", directory)
            assert not client.exists(self.PIPELINE_PATH)
            assert not client.exists(first_output)
            assert not client.exists(other_output)
            assert not client.exists(next_output)

        with raises_yt_error("YQL pipeline does not exist"):
            deploy("update_only", insert(next_output), "update_missing")
        assert not client.exists(self.PIPELINE_PATH)
        assert not client.exists(next_output)

        client = deploy("fail_if_exists", multiple_outputs, "create")
        assert client.exists(other_output)
        runtime_id = self.PIPELINE_PATH + "/@_yql_ytflow_vanilla_info/operation_id"
        original_id = client.get(runtime_id)
        original_spec = client.get_pipeline_spec(self.PIPELINE_PATH)
        assert client.exists(first_output)

        with raises_yt_error("already exists"):
            deploy("fail_if_exists", insert(next_output), "duplicate")
        skipped_output = self._allocate_yt_table_path()
        deploy(
            "skip_if_exists",
            f"{insert(next_output)} {insert(skipped_output)}",
            "skip",
            expect_pipeline_task=False,
        )
        assert client.get(runtime_id) == original_id
        assert client.get_pipeline_spec(self.PIPELINE_PATH) == original_spec
        assert not client.exists(next_output)
        assert not client.exists(skipped_output)

        deploy("replace", insert(next_output), "replace")
        assert client.get(runtime_id) != original_id
        assert client.exists(next_output)

        replaced_id = client.get(runtime_id)
        replaced_spec = client.get_pipeline_spec(self.PIPELINE_PATH)
        updated_output = self._allocate_yt_table_path()
        deploy("update_only", insert(updated_output), "update_existing")
        assert client.exists(updated_output)
        assert client.get_pipeline_spec(self.PIPELINE_PATH) != replaced_spec
        assert client.get(runtime_id) != replaced_id
        wait(lambda: client.get_operation_state(replaced_id).is_finished())

    @authors("spreis")
    @pytest.mark.timeout(300)
    @pytest.mark.parametrize(
        "runtime_info",
        [None, {}],
        ids=["no-runtime-info", "missing-runtime-cluster"],
    )
    def test_pipeline_create_mode_after_failed_prepare(
        self,
        query_tracker,
        yql_agent,
        deploy,
        runtime_info,
    ):
        schema = self._make_queue_schema([{"name": "value", "type": "int64"}])
        source = self._create_yt_table(dict(schema=schema))
        rows = [{"value": 37}]
        self._write_yt_table(source, rows)
        partial_output = self._allocate_yt_table_path()
        retry_output = self._allocate_yt_table_path()
        body = f'insert into `{partial_output}` select * from `{source}`;'
        retry_body = f'insert into `{retry_output}` select * from `{source}`;'

        client = self.Env.create_client()
        # Consumer preparation runs after the pipeline directory and output table have been created.
        client.create("map_node", self.YT_CONSUMER_PATH)
        with raises_yt_error():
            deploy("fail_if_exists", body, "first")
        assert client.exists(partial_output)
        assert not client.exists(self.PIPELINE_PATH + "/@_yql_ytflow_vanilla_info")

        with raises_yt_error("YQL pipeline already exists"):
            deploy("fail_if_exists", retry_body, "duplicate")
        deploy("skip_if_exists", retry_body, "skip", target_state=None, expect_pipeline_task=False)
        assert not client.exists(retry_output)

        client.remove(self.YT_CONSUMER_PATH)
        if runtime_info is not None:
            client.set(self.PIPELINE_PATH + "/@_yql_ytflow_vanilla_info", runtime_info)
        deploy("update_only", retry_body, "retry", target_state=PipelineState.Completed)
        self._assert_yt_table_content(retry_output, rows)

    @authors("spreis")
    @pytest.mark.timeout(300)
    def test_pipeline_create_mode_prepares_resources_before_previous_run_lookup(
        self,
        query_tracker,
        yql_agent,
        deploy,
    ):
        client = self.Env.create_client()
        client.create("map_node", self.PIPELINE_PATH + "/yql_ytflow", recursive=True)
        client.set(
            self.PIPELINE_PATH + "/@_yql_ytflow_vanilla_operation_id",
            "invalid-operation-id",
        )
        schema = self._make_queue_schema([{"name": "value", "type": "int64"}])
        source = self._create_yt_table(dict(schema=schema))

        for mode in ("replace", "update_only"):
            output = self._allocate_yt_table_path()
            body = f'insert into `{output}` select * from `{source}`;'
            with raises_yt_error("invalid-operation-id"):
                deploy(mode, body, mode, target_state=None)
            assert client.exists(output)


class TestYtflow(TestYtflowBase):
    NUM_TEST_PARTITIONS = 8

    @authors("artemmashin")
    @pytest.mark.timeout(240)
    @pytest.mark.parametrize("take", [0, 2, 1000, 1001])
    def test_result_limit(self, query_tracker, yql_agent, take):
        path = self._create_input_queue_with_value(1002)
        with self._result_query(f"select value from `{path}` limit {take};") as query:
            query.track()
            rows = query.read_result(0)
            assert len(rows) == min(take, 1000)
            assert bool(query.get_result(0)["is_truncated"]) == (take >= 1000)
            assert all(0 <= row["value"] < 1002 for row in rows)
        self._assert_results_cleaned()

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_result_rows_limit_pragma(self, query_tracker, yql_agent):
        input_paths = [self._create_input_queue_with_value(2) for _ in range(3)]

        with self._result_query(f"""
pragma ResultRowsLimit = "2";
select value from `{input_paths[0]}`;
select value from `{input_paths[1]}` limit 1;
select value from `{input_paths[2]}` limit 3;
""") as query:
            query.track()
            assert query.get()["result_count"] == 3

            assert_items_equal(query.read_result(0), [{"value": 0}, {"value": 1}])

            assert len(query.read_result(1)) == 1
            assert not query.get_result(1)["is_truncated"]

            assert_items_equal(query.read_result(2), [{"value": 0}, {"value": 1}])

        self._assert_results_cleaned()

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_independent_results(self, query_tracker, yql_agent):
        path = self._create_input_queue_with_value(2100)

        with self._result_query(f"""
$input = select value from `{path}`;
select value from $input where value < 1050;
select value from $input where value >= 1050 limit 2;
""") as query:
            query.track()

            assert len(query.read_result(0)) == 1000
            assert query.get_result(0)["is_truncated"]

            assert len(query.read_result(1)) == 2
            assert not query.get_result(1)["is_truncated"]

        self._assert_results_cleaned()

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_select_into_result(self, query_tracker, yql_agent):
        path = self._create_input_queue_with_value(2)

        with self._result_query(
            f"select value from `{path}` into result named_result limit 2;",
            build_raw_result=True,
        ) as query:
            query.track()
            assert query.get()["result_count"] == 1

            raw_rows = query.read_result(0, use_raw_result=True)
            raw_result = raw_rows[0]["raw_result"]
            assert raw_result["Label"] == "named_result"
            assert_items_equal(query.read_result(0), [{"value": 0}, {"value": 1}])

        self._assert_results_cleaned()

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_multiple_select_into_result(self, query_tracker, yql_agent):
        path = self._create_input_queue_with_value(3)

        with self._result_query(f"""
$input = select value from `{path}`;
select value from $input where value < 2 into result first limit 2;
select value from $input where value = 2 into result second limit 1;
""", build_raw_result=True) as query:
            query.track()
            assert query.get()["result_count"] == 2

            expected_results = [
                ("first", [{"value": 0}, {"value": 1}]),
                ("second", [{"value": 2}]),
            ]

            for index, (label, rows) in enumerate(expected_results):
                raw_rows = query.read_result(index, use_raw_result=True)
                raw_result = raw_rows[0]["raw_result"]
                assert raw_result["Label"] == label
                assert_items_equal(query.read_result(index), rows)

        self._assert_results_cleaned()

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("order", [
        pytest.param(("select_a", "insert_a"), id="select-before-insert"),
        pytest.param(("insert_a", "select_a"), id="insert-before-select"),
        pytest.param(("insert_a", "insert_b", "select_a", "select_b"), id="grouped"),
        pytest.param(("select_a", "insert_a", "select_b", "insert_b"), id="interleaved"),
    ])
    def test_result_query_skips_persistent_inserts(self, query_tracker, yql_agent, order):
        source = self._create_input_queue_with_value(3)

        output_schema = self._make_queue_schema([{"name": "value", "type": "int64"}])
        outputs = {
            name: self._create_yt_table(dict(schema=output_schema))
            for name in order if name.startswith("insert_")
        }

        statements = {
            "select_a": f"select value from `{source}` where value = 0 limit 1;",
            "select_b": f"select value from `{source}` where value > 0 limit 2;",
            **{name: f"insert into `{path}` select value from `{source}`;" for name, path in outputs.items()},
        }

        expected = {
            "select_a": [{"value": 0}],
            "select_b": [{"value": 1}, {"value": 2}],
        }
        expected_results = [expected[name] for name in order if name in expected]

        with self._result_query("\n".join(statements[name] for name in order)) as query:
            query.track()
            assert query.get()["result_count"] == len(expected_results)
            for index, rows in enumerate(expected_results):
                assert_items_equal(query.read_result(index), rows)

        for path in outputs.values():
            self._assert_yt_table_content(path, [])
        self._assert_results_cleaned()

    @authors("artemmashin")
    @pytest.mark.timeout(240)
    def test_results_from_multiple_lambda_outputs(self, query_tracker, yql_agent):
        path = self._create_input_queue_with_value(6)

        with self._result_query(f"""
$input = select value from `{path}`;
$lambda = ($row) -> {{
    $row_type = TypeOf($row);
    $variant_type = Variant<$row_type, $row_type>;
    return If(
        $row.value % 2 == 0,
        Variant($row, "0", $variant_type),
        Variant($row, "1", $variant_type)
    );
}};
$left_stream, $right_stream = process $input using $lambda(TableRow());
select value from $left_stream limit 3;
select value from $right_stream limit 3;
""") as query:
            query.track()
            assert sorted(query.read_result(0), key=lambda row: row["value"]) == [
                {"value": 0}, {"value": 2}, {"value": 4},
            ]

            assert sorted(query.read_result(1), key=lambda row: row["value"]) == [
                {"value": 1}, {"value": 3}, {"value": 5},
            ]

            assert not query.get_result(0)["is_truncated"]
            assert not query.get_result(1)["is_truncated"]
        self._assert_results_cleaned()

    @authors("artemmashin")
    @pytest.mark.timeout(240)
    def test_insufficient_finite_result_waits_for_abort(self, query_tracker, yql_agent):
        path = self._create_input_queue_with_value(1)
        client = self.Env.create_client()

        with self._result_query(f'pragma Ytflow.YtPartitionCount = "2"; select value from `{path}` limit 2;') as query:
            temporary = self.PIPELINE_PATH + "/yql_ytflow_tmp"
            wait(lambda: client.exists(temporary) and bool(client.list(temporary)))

            pipeline = temporary + "/pipeline_" + query.id
            wait(lambda: get_pipeline_state(pipeline, client=client) is not None, ignore_exceptions=True)

            wait_pipeline_state_or_failed_jobs(PipelineState.Completed, pipeline, client=client, timeout=120)

            output_tables = pipeline + "/yql_ytflow/output_tables"
            outputs = client.list(output_tables)
            assert len(outputs) == 1
            assert client.get(f"{output_tables}/{outputs[0]}/@tablet_count") == 1

            consumer = pipeline + "/yql_ytflow/consumers/default_consumer"
            wait(lambda: bool(list_queue_consumer_registrations(queue_path=path, consumer_path=consumer)))
            assert query.get_state() == "running"

            query.abort()
            query.track(raise_on_unsuccess=False)
            assert query.get_state() == "aborted"

        self._assert_results_cleaned()
        wait(lambda: not list_queue_consumer_registrations(queue_path=path, consumer_path=consumer))

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_result_timeout(self, query_tracker, yql_agent):
        path = self._create_input_queue_with_value(1)
        with self._result_query(f"""
pragma Ytflow.ResultTimeout = "20s";
select value from `{path}` limit 2;
""") as query:
            with raises_yt_error("Ytflow result execution timed out"):
                query.track()

            assert query.get_state() == "failed"
        self._assert_results_cleaned()

    @authors("ngc224")
    @pytest.mark.timeout(180)
    def test_select(self, query_tracker, yql_agent, run_query):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "string_field", "type": "string"},
                {"name": "int64_field", "type": "int64"},
            ]),
        ), wait_for_mount=False)

        out_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "string_field", "type": "string"},
                {"name": "int64_field", "type": "int64"},
                {"name": "bool_field", "type": "boolean"},
            ]),
        ), wait_for_mount=False)

        self._wait_yt_table_mounted(input_table_path)
        self._write_yt_table(input_table_path, [
            {"string_field": "foo", "int64_field": 1},
            {"string_field": "bar", "int64_field": 10},
            {"string_field": "foobar", "int64_field": 100},
        ])

        self._wait_yt_table_mounted(out_table_path)

        run_query(f"""
insert into `{out_table_path}`
select
    string_field || "_ytflow" as string_field,
    int64_field * 100 as int64_field,
    int64_field > 10 as bool_field
from `{input_table_path}`
where string_field = "foo" or int64_field >= 100;
""")

        self._assert_yt_table_content(out_table_path, [
            {"string_field": "foo_ytflow", "int64_field": 100, "bool_field": False},
            {"string_field": "foobar_ytflow", "int64_field": 10000, "bool_field": True},
        ])

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("output_table_exists", [True, False])
    def test_select_star(self, query_tracker, yql_agent, run_query, output_table_exists):
        schema = self._make_queue_schema([
            {"name": "value", "type": "int64"},
        ])
        input_table_path = self._create_yt_table(dict(schema=schema))
        input_data = [
            {"value": 1},
            {"value": 2}
        ]
        self._write_yt_table(input_table_path, input_data)

        if output_table_exists:
            out_table_path = self._create_yt_table(dict(schema=schema))
        else:
            out_table_path = self._allocate_yt_table_path()

        run_query(f"""
insert into `{out_table_path}`
select * from `{input_table_path}`;
""")

        self._assert_yt_table_content(out_table_path, input_data)

    @authors("spreis")
    @pytest.mark.timeout(300)
    def test_pattern_pipeline_spec_update(
        self,
        query_tracker,
        yql_agent,
        run_query,
    ):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "key", "type": "string"},
                {"name": "value", "type": "int64"},
            ]),
            tablet_count=2,
        ))
        first_input_rows = [
            {"$tablet_index": 0, "key": "first_0", "value": 1},
            {"$tablet_index": 1, "key": "first_1", "value": 2},
        ]
        second_input_rows = [
            {"$tablet_index": 0, "key": "second_0", "value": 3},
            {"$tablet_index": 1, "key": "second_1", "value": 4},
        ]
        self._write_yt_table(input_table_path, first_input_rows)

        output_schema = self._make_queue_schema([
            {"name": "key", "type": "string"},
            {"name": "value", "type": "int64"},
        ])
        first_output_path = self._create_yt_table(dict(schema=output_schema))
        second_output_path = self._create_yt_table(dict(schema=output_schema))
        first_expected_rows = [
            {"key": "first_0_processed", "value": 10},
            {"key": "first_1_processed", "value": 20},
        ]
        second_expected_rows = [
            {"key": "second_0_processed", "value": 30},
            {"key": "second_1_processed", "value": 40},
        ]

        def table_has_rows(table_path, expected_rows):
            return sorted(self._read_yt_table(table_path), key=lambda row: row["key"]) == sorted(
                expected_rows,
                key=lambda row: row["key"],
            )

        function_registry_load_sensor = (
            "yt.flow.worker.resource.custom.function_registry.load")
        computation_pattern_load_sensor = (
            "yt.flow.worker.resource.custom.computation_pattern.load")
        computation_graph_clone_sensor = (
            "yt.flow.worker.computation.custom.computation_graph.clone")

        def pattern_resource_metrics_are_ready(client):
            static_spec = client.get_pipeline_spec(self.PIPELINE_PATH)["spec"]

            def find_resource_id(resource_class_name):
                resource_ids = [
                    resource_id
                    for resource_id, resource_spec in static_spec["resources"].items()
                    if resource_spec["resource_class_name"] == resource_class_name
                ]
                assert len(resource_ids) == 1
                return resource_ids[0]

            function_registry_resource_id = find_resource_id(
                "NYql::NYtflow::TFunctionRegistryResource")
            computation_pattern_resource_id = find_resource_id(
                "NYql::NYtflow::TComputationPatternResource")
            pattern_computation_ids = [
                computation_id
                for computation_id, computation_spec in static_spec["computations"].items()
                if computation_pattern_resource_id
                in computation_spec.get("required_resource_ids", {})
            ]
            assert len(pattern_computation_ids) == 1
            pattern_computation_id = pattern_computation_ids[0]

            monitoring_address = self._get_single_flow_worker(client)["monitoring_address"]

            sensors = self._read_flow_worker_monitoring(
                monitoring_address,
                "/solomon/all",
            )["sensors"]
            return (
                self._get_flow_worker_counter(
                    sensors,
                    function_registry_load_sensor,
                    {"resource": function_registry_resource_id},
                ) == 1
                and self._get_flow_worker_counter(
                    sensors,
                    computation_pattern_load_sensor,
                    {"resource": computation_pattern_resource_id},
                ) == 1
                and self._get_flow_worker_counter(
                    sensors,
                    computation_graph_clone_sensor,
                    {"computation_id": pattern_computation_id},
                ) >= 2
            )

        def submit_query(
            output_path,
            expected_rows,
            artifact_subdirectory,
            on_target_state_reached=None,
        ):
            return run_query(f"""
pragma Ytflow.EnableComputationPatternResources = "true";

insert into `{output_path}`
select
    key || "_processed" as key,
    value * 10 as value
from `{input_table_path}`;
""",
                target_state=PipelineState.Working,
                artifact_subdirectory=artifact_subdirectory,
                on_target_state_reached=on_target_state_reached,
                success_condition=lambda client, _: (
                    table_has_rows(output_path, expected_rows)
                    and pattern_resource_metrics_are_ready(client)
                ),
            )

        config_client = self.Env.create_client()
        self.set_default_setting("_FiniteStreams", "false", config_client)
        try:
            first_client = submit_query(
                first_output_path,
                first_expected_rows,
                artifact_subdirectory="first_query",
            )
            assert first_client.get_pipeline_state(self.PIPELINE_PATH) == PipelineState.Working
            first_operation_id = first_client.get(
                f"{self.PIPELINE_PATH}/@_yql_ytflow_vanilla_info/operation_id")
            self._assert_yt_table_content(second_output_path, [])

            def write_second_input(client):
                assert client.get_pipeline_state(self.PIPELINE_PATH) == PipelineState.Working
                assert client.get(
                    f"{self.PIPELINE_PATH}/@_yql_ytflow_vanilla_info/operation_id"
                ) != first_operation_id
                self._write_yt_table(input_table_path, second_input_rows)

            second_client = submit_query(
                second_output_path,
                second_expected_rows,
                artifact_subdirectory="second_query",
                on_target_state_reached=write_second_input,
            )
            assert second_client.get_pipeline_state(self.PIPELINE_PATH) == PipelineState.Working
            second_operation_id = second_client.get(
                f"{self.PIPELINE_PATH}/@_yql_ytflow_vanilla_info/operation_id")
            assert second_operation_id != first_operation_id

            self._assert_yt_table_content(first_output_path, first_expected_rows)
            self._assert_yt_table_content(second_output_path, second_expected_rows)
        finally:
            self.set_default_setting("_FiniteStreams", "true", config_client)

    @authors("ngc224")
    @pytest.mark.timeout(180)
    def test_throwing_udf(self, query_tracker, yql_agent, run_query):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "string"},
                {"name": "need_throw", "type": "boolean"},
            ]),
        ))
        self._write_yt_table(input_table_path, [
            {"value": "foo", "need_throw": False},
            {"value": "bar", "need_throw": True},
            {"value": "foobar", "need_throw": False},
        ])

        out_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "parsed_value", "type": "string"},
            ]),
        ))

        run_query(f"""
insert into `{out_table_path}`
select
    ThrowingUdf::ParseWithThrow(value, need_throw) as parsed_value
from `{input_table_path}`
""")

        self._assert_yt_table_content(out_table_path, [
            {"parsed_value": "foo"},
            {'parsed_value': '(yexception) yt/yql/tests/agent/throwing_udf/throwing_udf.cpp:14: expected exception'},
            {"parsed_value": "foobar"},
        ])

    @authors("ngc224")
    @pytest.mark.timeout(180)
    def test_udf_terminate(self, query_tracker, yql_agent, run_query):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "string"},
            ]),
        ))

        self._write_yt_table(input_table_path, [
            {"value": "foo"},
        ])

        out_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "string"},
            ]),
        ))

        query = f"""
$lambda = ($row) -> {{
    $value = If($row.value is not null, Nothing(String?), $row.value);
    return AsStruct(
        Unwrap($value) as value,
    );
}};

$stream = process `{input_table_path}` using $lambda(TableRow());

insert into `{out_table_path}`
select * from $stream;
"""

        with raises_yt_error("Failed to unwrap empty optional"):
            run_query(query)

    @authors("ngc224")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("vital", [False, True])
    def test_consumer_vitality(self, query_tracker, yql_agent, run_query, vital):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "string"},
            ]),
        ))
        self._write_yt_table(input_table_path, [
            {"value": "foo"},
            {"value": "bar"},
        ])

        out_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "string"},
            ]),
        ))

        run_query(f"""
pragma Ytflow.YtConsumerVital = "{vital}";

insert into `{out_table_path}`
select value
from `{input_table_path}`
""")

        self._assert_yt_table_content(out_table_path, [
            {"value": "foo"},
            {"value": "bar"},
        ])

        registrations = list_queue_consumer_registrations(
            queue_path=input_table_path,
            consumer_path=self.YT_CONSUMER_PATH,
        )

        assert len(registrations) == 1
        assert registrations[0]["vital"] == vital

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_multiple_outputs_in_lambda(self, query_tracker, yql_agent, run_query):
        FIELD_GOOD = "int64_field"
        FIELD_BAD = "string_field"

        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": FIELD_GOOD, "type": "int64"},
            ]),
        ))
        self._write_yt_table(input_table_path, [
            {FIELD_GOOD: 1},
            {FIELD_GOOD: 10},
            {FIELD_GOOD: 100},
        ])

        out_table_good_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": FIELD_GOOD, "type": "int64"},
            ]),
        ))
        out_table_bad_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": FIELD_BAD, "type": "string"},
            ]),
        ))

        run_query(f"""
$lambda = ($row) -> {{
    $good_row_type = TypeOf($row);
    $bad_row_type = Struct<'{FIELD_BAD}':optional<string>>;
    $variant_type = Variant<$good_row_type, $bad_row_type>;

    $val = $row.{FIELD_GOOD};
    return If(
        $val == 10,
        Variant($row, "0", $variant_type),
        Variant(<|{FIELD_BAD}:cast($val as optional<string>)|>, "1", $variant_type)
    );
}};

$good_stream, $bad_stream = process `{input_table_path}` using $lambda(TableRow());

insert into `{out_table_good_path}`
select * from $good_stream;

insert into `{out_table_bad_path}`
select * from $bad_stream;
""")

        self._assert_yt_table_content(out_table_good_path, [
            {FIELD_GOOD: 10},
        ])
        self._assert_yt_table_content(out_table_bad_path, [
            {FIELD_BAD: "1"},
            {FIELD_BAD: "100"},
        ])

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_using_same_stream_in_multiple_sinks(self, query_tracker, yql_agent, run_query):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "int64"},
            ]),
        ))
        input_data = [{"value": value} for value in range(5)]
        self._write_yt_table(input_table_path, input_data)

        out_table_paths = [self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "int64"},
            ]),
        )) for _ in range(2)]

        run_query(f"""
$stream = select value + 1 as value from `{input_table_path}`;

insert into `{out_table_paths[0]}`
select * from $stream;

insert into `{out_table_paths[1]}`
select * from $stream;
""")

        expected_data = [{"value": row["value"] + 1} for row in input_data]
        for out_table in out_table_paths:
            self._assert_yt_table_content(out_table, expected_data)

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("column_name", ["Value", "UnexpectedColumnName"])
    def test_with_truncate(self, query_tracker, yql_agent, run_query, column_name):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "Value", "type": "int64"},
            ]),
        ))
        input_data = [{"Value": value} for value in range(5)]
        self._write_yt_table(input_table_path, input_data)

        out_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": column_name, "type": "int64"},
            ]),
        ))

        run_query(f"""
$stream = select Value + 1 as Value from `{input_table_path}`;

insert into `{out_table_path}` with truncate
select * from $stream;
""")

        expected_data = [{"Value": row["Value"] + 1} for row in input_data]
        self._assert_yt_table_content(out_table_path, expected_data)

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_create_sorted_table_by_primary_key_setting(
        self, query_tracker, yql_agent, run_query
    ):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "key", "type": "string"},
                {"name": "value", "type": "int64"},
            ]),
        ))
        input_data = [
            {"key": "foo", "value": 1},
            {"key": "bar", "value": 10},
            {"key": "baz", "value": 100},
        ]
        self._write_yt_table(input_table_path, input_data)

        out_table_path = self._allocate_yt_table_path()

        run_query(f"""
replace into `{out_table_path}` with primary_key = "[key]"
select key, value from `{input_table_path}`;
""")

        self._assert_yt_table_key_columns(out_table_path, ["key"])
        self._assert_yt_table_content(out_table_path, input_data)

    @authors("ngc224")
    @pytest.mark.timeout(180)
    def test_replace_into_sorted_table_with_ttl_column(self, query_tracker, yql_agent, run_query):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "key", "type": "string"},
                {"name": "ttl", "type": "uint64"},
            ]),
        ))

        ttl = yson.YsonUint64(3_600_000)
        self._write_yt_table(input_table_path, [
            {"key": "with_ttl", "ttl": ttl},
            {"key": "without_ttl"},
        ])

        out_table_path = self._create_yt_table(dict(schema=[
            {"name": "key", "type": "string", "sort_order": "ascending"},
            {"name": "$ttl", "type": "uint64"},
        ]))

        run_query(f"""
replace into `{out_table_path}` with primary_key = "[key]"
select key, ttl as `$ttl` from `{input_table_path}`;
""")

        self._assert_yt_table_content(out_table_path, [
            {"key": "with_ttl", "$ttl": ttl},
            {"key": "without_ttl", "$ttl": yson.YsonEntity()},
        ])

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("key_columns", [("key_a", "key_b"), ("key_b", "key_a")])
    def test_create_sorted_table_by_composite_primary_key_setting(
        self, query_tracker, yql_agent, run_query, key_columns
    ):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "key_a", "type": "int64"},
                {"name": "key_b", "type": "string"},
                {"name": "value", "type": "int64"},
            ]),
        ))
        input_data = [
            {"key_a": 1, "key_b": "foo", "value": 5},
            {"key_a": 2, "key_b": "foo", "value": 15},
            {"key_a": 1, "key_b": "bar", "value": 25},
        ]
        self._write_yt_table(input_table_path, input_data)

        out_table_path = self._allocate_yt_table_path()

        run_query(f"""
replace into `{out_table_path}` with primary_key = "[{";".join(key_columns)}]"
select key_a, key_b, value from `{input_table_path}`;
""")

        self._assert_yt_table_key_columns(out_table_path, key_columns)
        self._assert_yt_table_content(out_table_path, input_data)

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_complex_graph_with_several_maps(self, query_tracker, yql_agent, run_query):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "int64"},
            ]),
        ))
        input_data = [{"value": value} for value in range(5)]
        self._write_yt_table(input_table_path, input_data)

        out_table_paths = [self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "int64"},
            ]),
        )) for _ in range(3)]

        run_query(f"""
$lambda = ($row) -> {{
    $row_type = TypeOf($row);
    $variant_type = Variant<$row_type, $row_type>;

    return If(
        $row.value == 3,
        Variant($row, "0", $variant_type),
        Variant($row, "1", $variant_type)
    );
}};

$left_stream, $right_stream = process `{input_table_path}` using $lambda(TableRow());

insert into `{out_table_paths[0]}`
select value + 1 as value from $left_stream;

insert into `{out_table_paths[1]}`
select value + 2 as value from $left_stream;

insert into `{out_table_paths[2]}`
select * from $right_stream;
""")

        self._assert_yt_table_content(out_table_paths[0], [{"value": 4}])

        self._assert_yt_table_content(out_table_paths[1], [{"value": 5}])

        expected_data = [row for row in input_data if row["value"] != 3]
        self._assert_yt_table_content(out_table_paths[2], expected_data)

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_two_ytflow_maps_in_a_row(self, query_tracker, yql_agent, run_query):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "int64"},
            ]),
        ))
        input_data = [{"value": value} for value in range(5)]
        self._write_yt_table(input_table_path, input_data)

        out_table_paths = [self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "int64"},
            ]),
        )) for _ in range(3)]

        run_query(f"""
$lambda = ($row) -> {{
    $row_type = TypeOf($row);
    $variant_type = Variant<$row_type, $row_type>;

    return If(
        $row.value == 3,
        Variant($row, "0", $variant_type),
        Variant($row, "1", $variant_type)
    );
}};

$left_stream1, $right_stream1 = process `{input_table_path}` using $lambda(TableRow());

insert into `{out_table_paths[0]}`
select * from $left_stream1;

$add_one_stream = select value + 1 as value from $right_stream1;

$left_stream2, $right_stream2 = process $add_one_stream using $lambda(TableRow());

insert into `{out_table_paths[1]}`
select * from $left_stream2;

$add_two_stream = select value + 2 as value from $right_stream2;

insert into `{out_table_paths[2]}`
select * from $add_two_stream;
""")

        expected_data = [{"value": 3}]
        self._assert_yt_table_content(out_table_paths[0], expected_data)

        self._assert_yt_table_content(out_table_paths[1], expected_data)

        expected_data = [{"value": value} for value in [3, 4, 7]]
        self._assert_yt_table_content(out_table_paths[2], expected_data)

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("yql_version", ["2025.01", "2025.05"])
    def test_datetime_udf_with_different_langver(self, query_tracker, yql_agent, run_query, yql_version):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "value", "type": "uint32"},
            ]),
        ))

        datetime_format = "%Y-%m-%d %H:%M:%S"

        test_timestamp = int(datetime.strptime("2026-07-14 19:11:35", datetime_format).timestamp())
        input_timestamps = [test_timestamp + i for i in range(5)]
        input_data = [{"value": timestamp} for timestamp in input_timestamps]
        self._write_yt_table(input_table_path, input_data)

        out_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "time", "type": "string"},
            ]),
        ))

        run_query(f"""
insert into `{out_table_path}`
select DateTime::Format('{datetime_format}')(DateTime::FromSeconds(value)) as time from `{input_table_path}`;
""", yql_version)

        expected_data = [{"time": datetime.fromtimestamp(timestamp, timezone.utc).strftime(datetime_format)} for timestamp in input_timestamps]
        self._assert_yt_table_content(out_table_path, expected_data)


class TestYtflowAggregation(TestYtflowBase):
    NUM_TEST_PARTITIONS = 8

    def _create_aggregation_tables(self):
        input_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "key", "type": "string"},
                {"name": "ts", "type": "uint32"},
                {"name": "value", "type": "int64"},
                {"name": "flow_queue_meta", "type": "any"},
            ]),
        ))
        output_table_path = self._create_yt_table(dict(
            schema=self._make_queue_schema([
                {"name": "window_start", "type": "timestamp"},
                {"name": "key", "type": "string"},
                {"name": "sum_values", "type": "int64"},
            ]),
        ))
        return input_table_path, output_table_path

    @staticmethod
    def _data_row(timestamp, value, event_timestamp, key="foo"):
        return {
            "key": key,
            "ts": timestamp,
            "value": value,
            "flow_queue_meta": {"event_timestamp": event_timestamp},
        }

    @staticmethod
    def _heartbeat(timestamp):
        return {"flow_queue_meta": {
            "event_watermark": timestamp,
            "pure_heartbeat": True,
        }}

    def _write_after_first_window(self, input_table_path, output_table_path, late_rows, expected_rows):
        first_window_closed = False

        def output_ready(client, current_state):
            nonlocal first_window_closed

            rows = self._read_yt_table(output_table_path)
            seen_windows = {(row["window_start"], row["key"]) for row in rows}
            first_window = expected_rows[0]
            if not first_window_closed and (first_window["window_start"], first_window["key"]) in seen_windows:
                self._write_yt_table(input_table_path, late_rows)
                first_window_closed = True

            # Aggregate partitions flush independently; wait for every expected window.
            return all(
                (row["window_start"], row["key"]) in seen_windows
                for row in expected_rows
            )

        return output_ready

    @authors("ngc224")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("multiply_rows", [False, True])
    @with_ytflow_default_settings(
        _FiniteStreams="false",
        _YtUseSourceWatermark="true",
    )
    def test_hopping_aggregate_skips_late_data(
        self, query_tracker, yql_agent, run_query, multiply_rows
    ):
        input_table_path, output_table_path = self._create_aggregation_tables()

        self._write_yt_table(input_table_path, [
            self._data_row(timestamp=6, value=1, event_timestamp=6),
            self._data_row(timestamp=8, value=10, event_timestamp=8),
            self._heartbeat(timestamp=8),
        ])

        late_rows = [
            self._data_row(timestamp=7, value=100, event_timestamp=9),
            self._data_row(timestamp=4, value=1000, event_timestamp=9, key="expired"),
            self._data_row(timestamp=9, value=20, event_timestamp=9),
            self._data_row(timestamp=5, value=10000, event_timestamp=9),
            self._data_row(timestamp=13, value=100000, event_timestamp=13, key="non_expired"),
            self._data_row(timestamp=11, value=30, event_timestamp=11),
            self._heartbeat(timestamp=16),
        ]

        expected_rows = [
            {
                "window_start": ts(4),
                "key": "foo",
                "sum_values": 1,
            },
            {
                "window_start": ts(6),
                "key": "foo",
                "sum_values": 131,
            },
            {
                "window_start": ts(8),
                "key": "foo",
                "sum_values": 60,
            },
            {
                "window_start": ts(10),
                "key": "foo",
                "sum_values": 30,
            },
            {
                "window_start": ts(10),
                "key": "non_expired",
                "sum_values": 100000,
            },
            {
                "window_start": ts(12),
                "key": "non_expired",
                "sum_values": 100000,
            },
        ]

        source = f"`{input_table_path}`"
        stream = ""

        if multiply_rows:
            stream = f"""
$rows = SELECT
    key,
    ts,
    AsList(value, value) AS copies
FROM {source};

$stream = SELECT
    key,
    ts,
    value
FROM $rows
FLATTEN LIST BY copies AS value;
"""

            source = "$stream"
            for row in expected_rows:
                row["sum_values"] *= 2

        run_query(f"""
{stream}
insert into `{output_table_path}`
select
    HOP_START() as window_start,
    key,
    sum(value) as sum_values
from {source}
group by
    key,
    HOP(Datetime::FromSeconds(Unwrap(ts)), "PT2S", "PT4S", "PT0S");
""",
            target_state=PipelineState.Working,
            success_condition=self._write_after_first_window(
                input_table_path, output_table_path, late_rows, expected_rows
            ),
        )

        self._assert_yt_table_content(output_table_path, expected_rows)

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    @with_ytflow_default_settings(
        _FiniteStreams="false",
        _YtUseSourceWatermark="true",
    )
    def test_session_aggregate_skips_late_data(self, query_tracker, yql_agent, run_query):
        input_table_path, output_table_path = self._create_aggregation_tables()

        self._write_yt_table(input_table_path, [
            self._data_row(timestamp=2, value=1, event_timestamp=2, key="closed"),
            self._data_row(timestamp=6, value=1, event_timestamp=6),
            self._data_row(timestamp=8, value=10, event_timestamp=8),
            self._heartbeat(timestamp=8),
        ])

        late_rows = [
            # This event joins the active session despite preceding the watermark.
            self._data_row(timestamp=7, value=100, event_timestamp=9),
            # A fresh session ending exactly at the watermark must be rejected.
            self._data_row(timestamp=4, value=1000, event_timestamp=9, key="expired"),
            self._data_row(timestamp=9, value=20, event_timestamp=9),
            # These events cannot revive closed sessions or create expired ones.
            self._data_row(timestamp=2, value=1000, event_timestamp=9, key="closed"),
            self._data_row(timestamp=1, value=10000, event_timestamp=9),
            self._data_row(timestamp=13, value=100000, event_timestamp=13, key="non_expired"),
            self._data_row(timestamp=11, value=30, event_timestamp=11),
            self._heartbeat(timestamp=20),
        ]

        expected_rows = [
            {
                "window_start": ts(2),
                "key": "closed",
                "sum_values": 1,
            },
            {
                "window_start": ts(6),
                "key": "foo",
                "sum_values": 161,
            },
            {
                "window_start": ts(13),
                "key": "non_expired",
                "sum_values": 100000,
            },
        ]

        run_query(f"""
insert into `{output_table_path}`
select
    SessionStart() as window_start,
    key,
    sum(value) as sum_values
from `{input_table_path}`
group by
    key,
    SessionWindow(Datetime::FromSeconds(ts), Interval("PT4S"));
""",
            target_state=PipelineState.Working,
            success_condition=self._write_after_first_window(
                input_table_path, output_table_path, late_rows, expected_rows
            ),
        )

        self._assert_yt_table_content(output_table_path, expected_rows)

    @authors("artemmashin")
    @pytest.mark.timeout(180)
    def test_session_aggregate_rejects_null_timestamp(self, query_tracker, yql_agent, run_query):
        input_table_path, output_table_path = self._create_aggregation_tables()
        self._write_yt_table(input_table_path, [{"key": "foo", "ts": yson.YsonEntity(), "value": 1}])

        with raises_yt_error("Failed to unwrap empty optional"):
            run_query(f"""
insert into `{output_table_path}`
select
    SessionStart() as window_start,
    key,
    sum(value) as sum_values
from `{input_table_path}`
group by
    key,
    SessionWindow(Datetime::FromSeconds(ts), Interval("PT4S"));
""")


class _YtflowRemoteClusterBase(TestYtflowBase):
    NUM_REMOTE_CLUSTERS = 2
    NUM_TEST_PARTITIONS = 4

    DELTA_QUEUE_CONSUMER_REGISTRATION_MANAGER_CONFIG = {
        "state_read_path": parse_ypath("<clusters=[primary]>//sys/queue_agents/consumer_registrations"),
        "state_write_path": parse_ypath("primary://sys/queue_agents/consumer_registrations"),
    }

    @classmethod
    def _set_clock_cluster_tag(cls):
        # Keep each cluster's clock independent instead of using the queue-agent base's shared clock.
        pass

    @classmethod
    def extend_yql_agent_config(cls, config):
        for remote_env in cls.remote_envs:
            config['yql_agent']['ytflow_gateway_config']['cluster_mapping'].append(dict(
                name=remote_env.id,
                real_name=remote_env.id,
                proxy_url=remote_env.get_http_proxy_address(),
            ))


class TestYtflowUiLink(_YtflowRemoteClusterBase):
    NUM_REMOTE_CLUSTERS = 1

    @authors("ngc224")
    @pytest.mark.timeout(180)
    def test_remote_runtime_flow_ui_link(self, query_tracker, yql_agent, run_query):
        schema = self._make_queue_schema([{"name": "value", "type": "string"}])
        rows = [{"value": "foo"}]

        input_table_path = self._create_yt_table(dict(schema=schema))
        self._write_yt_table(input_table_path, rows)
        output_table_path = self._create_yt_table(dict(schema=schema))

        client = run_query(f"""
pragma Ytflow.RuntimeCluster = "remote_0";

insert into `{output_table_path}`
select * from `{input_table_path}`;
""")

        self._assert_yt_table_content(output_table_path, rows)

        vanilla_info = client.get(f"{self.PIPELINE_PATH}/@_yql_ytflow_vanilla_info")
        remote_env = self.remote_envs[0]
        assert vanilla_info["runtime_cluster"] == remote_env.id
        operation = remote_env.create_client().get_operation(
            vanilla_info["operation_id"],
            attributes=["runtime_parameters", "spec"],
            include_runtime=True,
        )
        runtime_description = operation.get("runtime_parameters", {}).get("annotations", {}).get("description")
        description = runtime_description if runtime_description is not None else operation["spec"]["description"]
        pipeline_cluster = self.Env.id
        assert pipeline_cluster != remote_env.id
        assert description["yql_pipeline_cluster"] == pipeline_cluster
        assert description["yql_pipeline_path"] == self.PIPELINE_PATH
        assert "yql_pipeline_url" not in description
        link = description["Flow UI"]
        assert dict(link.attributes) == {"_type_tag": "url"}
        encoded_path = urllib.parse.quote(self.PIPELINE_PATH, safe="")
        assert dict(link) == {
            "href": f"/{pipeline_cluster}/flows/graph?path={encoded_path}",
            "text": f"{pipeline_cluster}:{self.PIPELINE_PATH}",
            "title": "Open pipeline graph",
        }

        query = get_query(description["yql_op_id"])
        assert query["result_count"] == 0
        writes = query["progress"]["yql_task_info"]["Write"]
        assert len(writes) == 1
        assert writes[0]["Tasks"] == [{
            "Category": "ytflow",
            "Cluster": pipeline_cluster,
            "TaskId": self.PIPELINE_PATH,
            "Url": link["href"],
            "Flow": {"Cluster": pipeline_cluster, "PipelinePath": self.PIPELINE_PATH},
        }]


class TestYtflowRemoteCluster(_YtflowRemoteClusterBase):
    @authors("ngc224")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("consumer_cluster", ["primary", "remote_1"])
    @pytest.mark.parametrize("shared_consumer", [False, True])
    def test_source_consumer_hints(
        self, query_tracker, yql_agent, run_query, consumer_cluster, shared_consumer
    ):
        schema = self._make_queue_schema([
            {"name": "value", "type": "string"},
        ])

        rows = [
            {"value": "foo"},
            {"value": "bar"},
        ]

        statements = []
        outputs = []
        consumers = []

        for index, queue_cluster in enumerate(["primary", "remote_0", "remote_1"]):
            input_path = self._create_yt_table(dict(schema=schema), cluster=queue_cluster)
            self._write_yt_table(input_path, rows, cluster=queue_cluster)

            output_path = self._create_yt_table(dict(schema=schema))
            outputs.append(output_path)

            # The last source uses the pragma fallback alongside explicitly hinted sources.
            if queue_cluster == "remote_1":
                hint = ""
                consumer_path = self.YT_CONSUMER_PATH
                cluster = "primary"
            else:
                consumer_index = 0 if shared_consumer else index
                consumer_path = f"//tmp/hinted_consumer_{consumer_index}"

                cluster = consumer_cluster
                rich_path = f'<cluster="{cluster}";>{consumer_path}'

                hint = f" with consumer = '{rich_path}'"

            consumers.append(
                (queue_cluster, input_path, cluster, consumer_path)
            )

            statements.append(f"""
insert into `{output_path}`
select value from {queue_cluster}.`{input_path}`{hint};
""")

        run_query("\n".join(statements))

        for output_path in outputs:
            self._assert_yt_table_content(output_path, rows)

    @authors("ngc224")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("hint, error", [
        ("with consumer = ''", "Consumer path must not be empty"),
        ("", "Consumer cluster cannot be set via pragmas"),
    ])
    def test_invalid_source_consumer(self, query_tracker, yql_agent, run_query, hint, error):
        schema = self._make_queue_schema([
            {"name": "value", "type": "string"},
        ])

        input_path = self._create_yt_table(dict(schema=schema))
        output_path = self._create_yt_table(dict(schema=schema))

        with raises_yt_error(error):
            run_query(f"""
pragma Ytflow.YtConsumerPath = '<cluster="remote_1";>//tmp/invalid_pragma_consumer';

insert into `{output_path}`
select value from `{input_path}` {hint};
""")

    @authors("ngc224")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("kind", ["queue", "sorted_table"])
    def test_remote_read_and_write(self, query_tracker, yql_agent, run_query, kind):
        schema = self._make_queue_schema([
            {"name": "key", "type": "string"},
            {"name": "value", "type": "int64"},
        ])

        rows = [
            {"key": "foo", "value": 1},
            {"key": "bar", "value": 2},
        ]

        input_path = self._create_yt_table(dict(schema=schema), cluster="remote_0")
        self._write_yt_table(input_path, rows, cluster="remote_0")

        if kind == "sorted_table":
            output_path = self._allocate_yt_table_path()

            run_query(f"""
replace into remote_0.`{output_path}` with primary_key = "[key]"
select key, value from remote_0.`{input_path}`;
""")
        else:
            output_path = self._create_yt_table(dict(schema=schema), cluster="remote_0")

            run_query(f"""
insert into remote_0.`{output_path}` with producer = '//tmp/remote_read_write_producer'
select * from remote_0.`{input_path}`;
""")

        self._assert_yt_table_content(output_path, rows, cluster="remote_0")

    @authors("ngc224")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("kind", ["queue", "sorted_table"])
    def test_local_read_and_local_and_remote_writes(self, query_tracker, yql_agent, run_query, kind):
        schema = self._make_queue_schema([
            {"name": "key", "type": "string"},
            {"name": "value", "type": "int64"},
        ])

        rows = [
            {"key": "foo", "value": 1},
            {"key": "bar", "value": 2},
        ]

        input_path = self._create_yt_table(dict(schema=schema))
        self._write_yt_table(input_path, rows)

        if kind == "sorted_table":
            local_path = self._allocate_yt_table_path()
            remote_path = self._allocate_yt_table_path()

            run_query(f"""
replace into `{local_path}` with primary_key = "[key]"
select key, value from `{input_path}`;

replace into remote_0.`{remote_path}` with primary_key = "[key]"
select key, value from `{input_path}`;
""")
        else:
            local_path = self._create_yt_table(dict(schema=schema))
            remote_path = self._create_yt_table(dict(schema=schema), cluster="remote_0")

            run_query(f"""
insert into `{local_path}`
select * from `{input_path}`;

insert into remote_0.`{remote_path}` with producer = "//tmp/local_and_remote_write_producer"
select * from `{input_path}`;
""")

        self._assert_yt_table_content(local_path, rows)
        self._assert_yt_table_content(remote_path, rows, cluster="remote_0")

    @authors("ngc224")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("kind", ["queue", "sorted_table"])
    @pytest.mark.parametrize("write_local", [False, True])
    def test_write_to_two_remote_clusters(
        self, query_tracker, yql_agent, run_query, kind, write_local
    ):
        schema = self._make_queue_schema([
            {"name": "key", "type": "string"},
            {"name": "value", "type": "int64"},
        ])

        rows = [
            {"key": "foo", "value": 1},
            {"key": "bar", "value": 2},
        ]

        input_path = self._create_yt_table(dict(schema=schema))
        self._write_yt_table(input_path, rows)

        local_write = ""
        if write_local:
            if kind == "sorted_table":
                local_path = self._allocate_yt_table_path()
                local_write = f"""
replace into `{local_path}` with primary_key = "[key]"
select key, value from `{input_path}`;
"""
            else:
                local_path = self._create_yt_table(dict(schema=schema))
                local_write = f"""
insert into `{local_path}`
select * from `{input_path}`;
"""

        if kind == "queue":
            output_0 = self._create_yt_table(dict(schema=schema), cluster="remote_0")
            output_1 = self._create_yt_table(dict(schema=schema), cluster="remote_1")
            producer_0 = "//tmp/remote_0_producer"
            producer_1 = "//tmp/remote_1_producer"

            run_query(f"""
{local_write}
insert into remote_0.`{output_0}` with producer = "{producer_0}"
select * from `{input_path}`;

insert into remote_1.`{output_1}` with producer = "{producer_1}"
select * from `{input_path}`;
""")
        else:
            output_0 = self._allocate_yt_table_path()
            output_1 = self._allocate_yt_table_path()

            run_query(f"""
{local_write}
replace into remote_0.`{output_0}` with primary_key = "[key]"
select key, value from `{input_path}`;

replace into remote_1.`{output_1}` with primary_key = "[key]"
select key, value from `{input_path}`;
""")

        self._assert_yt_table_content(output_0, rows, cluster="remote_0")
        self._assert_yt_table_content(output_1, rows, cluster="remote_1")
        if write_local:
            self._assert_yt_table_content(local_path, rows)

    @authors("ngc224")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("shared_producer", [False, True])
    def test_prepare_multiple_remote_producers(
        self, query_tracker, yql_agent, run_query, shared_producer
    ):
        schema = self._make_queue_schema([
            {"name": "value", "type": "string"},
        ])

        rows = [
            {"value": "foo"},
            {"value": "bar"},
        ]

        input_path = self._create_yt_table(dict(schema=schema))
        self._write_yt_table(input_path, rows)

        outputs = [
            self._create_yt_table(dict(schema=schema), cluster="remote_0")
            for _ in range(2)
        ]

        producers = [
            "//tmp/first_producer",
            "//tmp/first_producer" if shared_producer else "//tmp/second_producer"
        ]

        statements = [
            f"""
insert into remote_0.`{output}` with producer = '{producer}'
select * from `{input_path}`;
"""
            for output, producer in zip(outputs, producers)
        ]

        run_query("\n".join(statements))

        for output in outputs:
            self._assert_yt_table_content(output, rows, cluster="remote_0")

    @authors("ngc224")
    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("producer, error", [
        (None, "requires an explicit 'producer' hint"),
        ("", "Producer path must not be empty"),
    ])
    def test_invalid_remote_queue_producer(self, query_tracker, yql_agent, run_query, producer, error):
        schema = self._make_queue_schema([
            {"name": "value", "type": "string"},
        ])

        input_path = self._create_yt_table(dict(schema=schema))
        output_path = self._create_yt_table(dict(schema=schema), cluster="remote_0")

        hint = f" with producer = '{producer}'" if producer is not None else ""

        with raises_yt_error(error):
            run_query(f"""
insert into remote_0.`{output_path}`{hint}
select * from `{input_path}`;
""")

    @authors("ngc224")
    @pytest.mark.timeout(180)
    def test_copy_remote_queue_to_primary(self, query_tracker, yql_agent, run_query):
        schema = self._make_queue_schema([
            {"name": "value", "type": "string"}
        ])

        rows = [
            {"value": "foo"},
            {"value": "bar"},
        ]

        input_table_path = self._create_yt_table(dict(schema=schema), cluster="remote_0")
        self._write_yt_table(input_table_path, rows, cluster="remote_0")

        output_table_path = self._create_yt_table(dict(schema=schema))

        run_query(f"""
insert into `{output_table_path}`
select * from remote_0.`{input_table_path}`;
""")

        self._assert_yt_table_content(output_table_path, rows)

    @authors("ngc224")
    @pytest.mark.timeout(180)
    def test_remote_runtime_cluster(self, query_tracker, yql_agent, run_query, request):
        schema = self._make_queue_schema([
            {"name": "value", "type": "string"}
        ])

        rows = [
            {"value": "foo"},
            {"value": "bar"},
        ]

        input_table_path = self._create_yt_table(dict(schema=schema))
        self._write_yt_table(input_table_path, rows)

        output_table_path = self._create_yt_table(dict(schema=schema))

        run_query(f"""
pragma Ytflow.RuntimeCluster = "remote_0";

insert into `{output_table_path}`
select * from `{input_table_path}`;
""")

        self._assert_yt_table_content(output_table_path, rows)
