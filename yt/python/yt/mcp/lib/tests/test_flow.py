import asyncio
from unittest.mock import Mock, patch

import pytest
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.fastmcp.exceptions import ToolError

import yt.yson as yson
from yt.mcp.lib.server import get_all_tool_names, get_tools_groups
from yt.mcp.lib.tool_runner_mcp import YTToolRunnerMCP
from yt.mcp.lib.tools.helpers import YTToolError
from yt.wrapper import flow_commands
from yt.wrapper.errors import YtTokenError

PIPELINE = "//home/team/pipeline"


@pytest.fixture
def runner():
    runner = YTToolRunnerMCP()
    runner.configure_server(rw_mode=True)
    runner.attach_tools(get_tools_groups()["flow"])
    return runner


@pytest.fixture
def client(runner):
    client = Mock()
    client.flow_execute.return_value = {}
    runner.helper_get_yt_client = Mock(return_value=client)
    runner.return_structured = Mock(side_effect=lambda data: data)
    return client


@pytest.fixture
def call(runner):
    mcp = FastMCP("flow")
    for tool in runner._tools:
        runner._add_tool_to_mcp(mcp, tool)
    context = Context(request_context=None, fastmcp=mcp)

    def invoke(tool_name, **kwargs):
        args = {"cluster": "hahn", "pipeline_path": PIPELINE, **kwargs}
        return asyncio.run(mcp._tool_manager.call_tool("flow_" + tool_name, args, context=context))

    return invoke


def test_permissions_and_annotations(runner):
    writes = {
        "set-target-pipeline-state",
        "set-pipeline-spec",
        "remove-pipeline-spec",
        "set-pipeline-dynamic-spec",
        "remove-pipeline-dynamic-spec",
        "set-pipeline-specs",
        "patch-pipeline-dynamic-spec",
        "cancel-pipeline-dynamic-spec-patch",
        "reset-pipeline-dynamic-spec",
        "kill-worker",
        "update-worker",
        "delete-states",
        "repair-failed-message",
        "discard-failed-message",
        "set-flow-core-target",
    }
    readonly = set(get_all_tool_names())
    rw = set(get_all_tool_names(rw_mode=True))
    mcp = FastMCP("flow")
    for tool in runner._tools:
        runner._add_tool_to_mcp(mcp, tool)
        name = "flow_" + tool.command.replace("-", "_")
        annotations = mcp._tool_manager.get_tool(name).annotations
        assert name in rw
        assert (name in readonly) == (tool.command not in writes)
        assert annotations.readOnlyHint == (name in readonly)
        assert annotations.destructiveHint == (tool.command in writes)
    assert writes == {tool.command for tool in runner._tools if tool._is_mutable()}


def test_read_is_bound_to_command_and_request_context(call, runner, client):
    client.flow_execute.return_value = yson.loads(b'{status="working";ok=%true;error=#;}')
    result = call("describe_pipeline", status_only=True, flow_command="kill-worker")
    client.flow_execute.assert_called_once_with(
        PIPELINE, flow_command="describe-pipeline", flow_argument={"status_only": True}
    )
    cluster, context = runner.helper_get_yt_client.call_args.args
    assert cluster == "hahn"
    assert isinstance(context, Context)
    assert result == {"status": "working", "ok": True, "error": None}


@pytest.mark.parametrize(
    "command, argument",
    [
        ("set-pipeline-dynamic-spec", {"path": "/value", "spec": None}),
        ("get-worker-backtraces", {"worker": "worker-1"}),
        ("describe-partition", {"partition_id": "id"}),
        ("get-flow-view", {"path": "/state", "cache": False}),
        ("get-pipeline-dynamic-spec", {"view": "base", "blame": True}),
        ("read-states", {"computation_id": "c", "key": {"x": 1}, "name": "count", "target": "key_state", "limit": 4}),
        ("set-target-pipeline-state", {"target_pipeline_state": "completed"}),
        (
            "patch-pipeline-dynamic-spec",
            {"expected_version": 0, "comment": "Tune", "set_changes": [{"path": "/x", "value": False}]},
        ),
        ("cancel-pipeline-dynamic-spec-patch", {"expected_version": 3, "patch": 2}),
        ("set-pipeline-spec", {"spec": {}, "expected_version": 0, "force": False}),
        ("delete-states", {"partition_id": "p", "target": "all", "commit": True, "force": True}),
    ],
)
def test_command_arguments(call, client, command, argument):
    call(command.replace("-", "_"), **argument)
    client.flow_execute.assert_called_once_with(PIPELINE, flow_command=command, flow_argument=argument)


def test_delete_defaults_to_preview(call, client):
    call("delete_states", computation_id="c")
    client.flow_execute.assert_called_once_with(
        PIPELINE,
        flow_command="delete-states",
        flow_argument={"computation_id": "c", "target": "all", "commit": False, "force": False},
    )


def test_binary_fields(call, client):
    client.flow_execute.return_value = yson.dumps({"codec": "lz4", "data": b"\xff\x00"})
    assert call("get_flow_view_v2") == {"codec": "lz4", "data_base64": "/wA="}
    client.flow_execute.return_value = {}
    call("repair_failed_message", computation_id="c", message_id=r'"\xFF"', payload={"v": 2}, event_timestamp=0)
    argument = client.flow_execute.call_args.kwargs["flow_argument"]
    assert argument["message_id"] == b"\xff"
    assert isinstance(argument["event_timestamp"], yson.YsonUint64)
    assert argument["event_timestamp"] == 0


def test_controller_log_page(call, client):
    rows = [{"host": "controller", "data": "message"}]
    with patch.object(flow_commands, "get_controller_logs", return_value=(rows, 1)) as logs:
        assert call("get_controller_logs", offset=0) == {"rows": rows, "next_offset": 1}
        logs.assert_called_once_with(PIPELINE, count=25, offset=0, client=client)


def test_wait_pipeline_state(call, client):
    with patch.object(flow_commands, "wait_pipeline_state") as wait:
        call("wait_pipeline_state", target_state="working", wait_timeout=12)
        wait.assert_called_once_with(
            pipeline_path=PIPELINE, target_state="working", wait_timeout=12, request_timeout=600, client=client
        )


@pytest.mark.parametrize(
    "name, args",
    [
        ("get_controller_logs", {"count": 0}),
        ("get_controller_logs", {"pipeline_path": "//home/team/invalid]"}),
        ("wait_pipeline_state", {"target_state": "unknown", "wait_timeout": 30}),
        ("reset_pipeline_dynamic_spec", {}),
        ("get_pipeline_dynamic_spec", {"view": "unknown"}),
    ],
)
def test_invalid_arguments(call, client, name, args):
    with pytest.raises(ToolError):
        call(name, **args)
    assert not client.mock_calls


def test_write_path_checked_before_client(runner, client, monkeypatch):
    monkeypatch.setenv("MCP_YT_WRITE_FORBIDDEN_PREFIXES", "//restricted")
    for tool in runner._tools:
        if tool._is_mutable():
            with pytest.raises(YTToolError, match="//restricted"):
                tool.on_handle_request(cluster="hahn", pipeline_path="//restricted/flow", request_context=None)
    runner.helper_get_yt_client.assert_not_called()


def test_cluster_policy(call, runner):
    runner.configure_disallowed_clusters_from_env(["forbidden"])
    with pytest.raises(ToolError, match="forbidden"):
        call("get_pipeline_state", cluster="forbidden")


def test_authentication_error(call, client):
    client.flow_execute.side_effect = YtTokenError("invalid")
    with pytest.raises(ToolError, match="Authentication error"):
        call("get_pipeline_state")


def test_binary_state(call, client):
    client.flow_execute.return_value = {"value": b"\xff"}
    result = call("read_states", computation_id="c")
    assert yson.loads(result.text.encode("ascii"), encoding=None)[b"value"] == b"\xff"


def test_client_request(call):
    with patch.object(flow_commands, "make_formatted_request", return_value={"pipeline_state": "working"}) as request:
        call("get_pipeline_state")
    assert request.call_args.args[0] == "flow_execute"
    params = request.call_args.args[1]
    assert str(params["pipeline_path"]) == PIPELINE
    assert params["flow_command"] == "get-pipeline-state"
    assert yson.loads(request.call_args.kwargs["data"]) == {}
