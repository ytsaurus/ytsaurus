from unittest.mock import MagicMock, Mock

import pytest

from yt.yt.flow.library.python.integration_test_base import flow_process, yt_flow_base
from yt.yt.flow.library.python.integration_test_base.helpers import dump_yson_config, get_yson_config

from yt.yt.flow.library.python.integration_test_base.yt_flow_base import FlowTestBase


@pytest.mark.authors(["pechatnov"])
@pytest.mark.parametrize("override", [None, 3, 12])
def test_pool_defaults(override):
    base = FlowTestBase()
    base.primary_cluster_name = "primary"
    base.pipeline_path = "//pipeline"
    node_config = {}
    runner_config = {"spec": {"computations": {}}}
    if override is not None:
        node_config = {
            "rpc_dispatcher": {"heavy_pool_size": override},
        }
        runner_config["dynamic_spec"] = {"job_tracker": {"job_threads": override}}

    base.patch_config(node_config)
    base.patch_config(runner_config)

    expected = 6 if override is None else override
    assert node_config["rpc_dispatcher"] == {"heavy_pool_size": expected, "compression_pool_size": 6}
    assert node_config["tcp_dispatcher"]["thread_pool_size"] == 6
    assert node_config["chunk_client_dispatcher"]["chunk_reader_pool_size"] == 6
    assert runner_config["dynamic_spec"].get("job_tracker", {}).get("job_threads") == override


CPU_LIMIT = "YTFLOW_CPU_LIMIT"
CPU_FACTOR = "YTFLOW_CPU_TO_VCPU_FACTOR"


@pytest.mark.authors(["pechatnov"])
@pytest.mark.parametrize("use_inherited", [False, True])
@pytest.mark.parametrize(
    "env, test_params, expected",
    [
        ({}, {}, {CPU_LIMIT: "6000"}),
        ({CPU_LIMIT: "3000", CPU_FACTOR: "1.5"}, {}, {CPU_LIMIT: "3000", CPU_FACTOR: "1.5"}),
        (
            {CPU_LIMIT: "3000", CPU_FACTOR: "1.5"},
            {CPU_LIMIT: "64000", CPU_FACTOR: "1"},
            {CPU_LIMIT: "64000", CPU_FACTOR: "1"},
        ),
        (
            {CPU_LIMIT: "3000", CPU_FACTOR: "1.5"},
            {CPU_LIMIT: "", CPU_FACTOR: ""},
            {CPU_LIMIT: "", CPU_FACTOR: ""},
        ),
        ({CPU_LIMIT: "3000"}, {CPU_FACTOR: "1"}, {CPU_LIMIT: "3000", CPU_FACTOR: "1"}),
        ({CPU_FACTOR: "1.5"}, {CPU_LIMIT: "1500"}, {CPU_LIMIT: "1500", CPU_FACTOR: "1.5"}),
    ],
)
def test_cpu_environment(monkeypatch, tmp_path, env, test_params, expected, use_inherited):
    for name in (CPU_LIMIT, CPU_FACTOR):
        monkeypatch.delenv(name, raising=False)
    if use_inherited:
        for name, value in env.items():
            monkeypatch.setenv(name, value)
    original_env = dict(env)
    monkeypatch.setattr(
        flow_process.yatest.common, "get_param", lambda name, default=None: test_params.get(name, default)
    )
    monkeypatch.setattr(flow_process, "FlowSimpleProcess", Mock())
    monkeypatch.setattr(flow_process, "BulliedProcess", Mock())
    flow_process.FlowSimpleProcessFederation(
        binary_path="/tmp/flow_server",
        runner_binary_path="/tmp/flow_server",
        node_config={},
        pipeline_binary_args={},
        logs_dir=str(tmp_path),
        port_manager=Mock(),
        env=None if use_inherited else env,
    )
    calls = flow_process.FlowSimpleProcess.call_args_list + [flow_process.BulliedProcess.call_args]
    for call in calls:
        actual = {name: call.kwargs["env"][name] for name in (CPU_LIMIT, CPU_FACTOR) if name in call.kwargs["env"]}
        assert actual == expected
    assert env == original_env


@pytest.mark.authors(["pechatnov"])
@pytest.mark.parametrize("forwarded_env", [[], ["MY_SECRET"], [CPU_LIMIT], [CPU_FACTOR], [CPU_LIMIT, CPU_FACTOR]])
def test_vanilla_preserves_explicit_secret_environment(tmp_path, forwarded_env):
    base = FlowTestBase()
    base._ensure_vanilla_pool = Mock()
    base.patch_config = Mock()
    config_path = str(tmp_path / "pipeline.yson")
    dump_yson_config({}, config_path)
    base._inject_vanilla_block(
        {"--config": config_path},
        1,
        secret_env=forwarded_env,
    )
    result = get_yson_config(config_path)["vanilla"].get("secret_env", [])
    assert result == forwarded_env


@pytest.mark.authors(["pechatnov"])
@pytest.mark.parametrize(
    "inherited, additional_env, test_params, expected",
    [
        ({}, None, {}, {CPU_LIMIT: "6000"}),
        ({CPU_LIMIT: "3000", CPU_FACTOR: "2"}, None, {}, {CPU_LIMIT: "3000", CPU_FACTOR: "2"}),
        (
            {CPU_LIMIT: "3000", CPU_FACTOR: "2"},
            {CPU_LIMIT: "4500", CPU_FACTOR: "1.5"},
            {},
            {CPU_LIMIT: "4500", CPU_FACTOR: "1.5"},
        ),
        (
            {CPU_LIMIT: "3000", CPU_FACTOR: "2"},
            {CPU_LIMIT: "4500", CPU_FACTOR: "1.5"},
            {CPU_LIMIT: "64000", CPU_FACTOR: "1"},
            {CPU_LIMIT: "64000", CPU_FACTOR: "1"},
        ),
        (
            {CPU_LIMIT: "3000", CPU_FACTOR: "2"},
            {CPU_LIMIT: "4500", CPU_FACTOR: "1.5"},
            {CPU_LIMIT: "", CPU_FACTOR: ""},
            {CPU_LIMIT: "", CPU_FACTOR: ""},
        ),
        ({CPU_FACTOR: "2"}, {CPU_FACTOR: ""}, {}, {CPU_LIMIT: "6000", CPU_FACTOR: ""}),
        (
            {CPU_LIMIT: "3000", CPU_FACTOR: "2"},
            {CPU_LIMIT: ""},
            {CPU_FACTOR: "1.5"},
            {CPU_LIMIT: "", CPU_FACTOR: "1.5"},
        ),
    ],
)
def test_effective_vanilla_cpu_environment(monkeypatch, tmp_path, inherited, additional_env, test_params, expected):
    for name in (CPU_LIMIT, CPU_FACTOR):
        monkeypatch.delenv(name, raising=False)
    for name, value in inherited.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(
        flow_process.yatest.common, "get_param", lambda name, default=None: test_params.get(name, default)
    )
    constructor = MagicMock()
    monkeypatch.setattr(flow_process, "FlowSimpleProcessFederation", constructor)
    monkeypatch.setattr(yt_flow_base, "MONITORING_STACK_ENABLED", False)
    base = FlowTestBase()
    base.FLOW_BINARY_PATH = "/tmp/flow_server"
    base.path_to_flow_logs = str(tmp_path)
    base.port_manager = Mock()
    base.client = Mock()
    base._inject_vanilla_block = Mock()
    original_additional_env = None if additional_env is None else dict(additional_env)
    with base.start_flow_process_federation(
        patch_node_config=False,
        use_vanilla_jobs=True,
        controllers_count=0,
        wait_pipeline=False,
        additional_env=additional_env,
    ):
        pass
    actual = {
        name: constructor.call_args.kwargs["env"][name]
        for name in (CPU_LIMIT, CPU_FACTOR)
        if name in constructor.call_args.kwargs["env"]
    }
    assert actual == expected
    assert additional_env == original_additional_env
