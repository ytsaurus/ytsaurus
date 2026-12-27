from base64 import b64encode
from typing import Annotated, Any, Literal, Optional, Union

from pydantic import Field, NonNegativeInt, PositiveInt
from pydantic_core import PydanticUndefined

import yt.yson as yson
from yt.wrapper import flow_commands

from .helpers import YTToolBase, YTToolError


def _field(name, field_type, description, default=PydanticUndefined):
    if default is None:
        field_type = Optional[field_type]
    return YTToolBase.ToolInputField(name=name, field_type=field_type, description=description, default=default)


class FlowCommand(YTToolBase):
    """Bind one MCP tool to one controller command and its required permission."""

    def __init__(self, command, description, *fields):
        super().__init__()
        self.command = command
        self.description = description
        self.fields = fields

    def get_tool_description(self):
        return (
            self.ToolName("flow_" + self.command.replace("-", "_"), self.description),
            [
                _field("cluster", str, "YT cluster name."),
                _field("pipeline_path", str, "Absolute Cypress path to the Flow pipeline, e.g. //home/team/pipeline."),
                *self.fields,
            ],
        )

    def on_handle_request(self, *, cluster, pipeline_path, request_context, **kwargs):
        if not pipeline_path.startswith("//"):
            raise YTToolError("Expected an absolute pipeline path starting with //.")
        if self._is_mutable():
            self.helper_check_write_path(pipeline_path)
        client = self.runner.helper_get_yt_client(cluster, request_context)
        # Skip omitted options, but preserve explicit nulls in required values such as a dynamic spec subtree.
        argument = {
            field.name: kwargs[field.name]
            for field in self.fields
            if field.default is PydanticUndefined or kwargs.get(field.name) is not None
        }
        try:
            result = self._execute(client, pipeline_path, argument)
        except Exception as ex:
            self.helper_process_common_exception(ex)

        try:
            data = yson.yson_to_json(result)
        except UnicodeDecodeError:
            # State values may contain arbitrary bytes. Preserve them as escaped YSON.
            return self.runner.return_text(yson.dumps(result, yson_format="text").decode("ascii"))
        return self.runner.return_structured(data)

    def _execute(self, client, pipeline_path, argument):
        return client.flow_execute(pipeline_path, flow_command=self.command, flow_argument=argument)


class FlowMutation(FlowCommand):
    _MUTABLE = True


class _CompressedView(FlowCommand):
    def _execute(self, client, pipeline_path, argument):
        raw = client.flow_execute(
            pipeline_path, flow_command=self.command, flow_argument=argument, output_format="yson"
        )
        view = yson.loads(raw, encoding=None)
        return {"codec": view[b"codec"].decode("ascii"), "data_base64": b64encode(view[b"data"]).decode("ascii")}


class _FailedMessage(FlowMutation):
    def _execute(self, client, pipeline_path, argument):
        # Match the CLI's quoted YSON strings, including binary message IDs.
        for name in ("message_id", "key", "payload"):
            if isinstance(argument.get(name), str):
                argument[name] = yson.loads(argument[name].encode("utf-8"), encoding=None)
        if "event_timestamp" in argument:
            argument["event_timestamp"] = yson.YsonUint64(argument["event_timestamp"])
        return super()._execute(client, pipeline_path, argument)


class _ControllerLogs(FlowCommand):
    def _execute(self, client, pipeline_path, argument):
        # The wrapper interpolates the table path into a bracketed query identifier.
        if "]" in pipeline_path:
            raise YTToolError("Invalid pipeline path for controller logs.")
        rows, next_offset = flow_commands.get_controller_logs(pipeline_path, client=client, **argument)
        return {"rows": rows, "next_offset": next_offset}


class _WaitPipelineState(FlowCommand):
    def _execute(self, client, pipeline_path, argument):
        flow_commands.wait_pipeline_state(pipeline_path=pipeline_path, client=client, **argument)
        return {"target_state": argument["target_state"], "finished": True}


def get_flow_tools():
    """Expose the commands registered by TFlowExecutor and the Python client's local helpers."""
    path = _field("path", str, "Subtree path starting with /, omitted for the root.", None)
    worker = _field("worker", str, "Worker identifier.")
    computation = _field("computation_id", str, "Computation ID.")
    version = _field("expected_version", int, "Expected current version.", None)
    required_version = _field("expected_version", int, "Current dynamic spec state version.")
    patch = _field("patch", int, "Active patch ID.", None)
    force = _field("force", bool, "Allow a static spec change without stopping, restarting jobs.", False)
    view_fields = [path, _field("cache", bool, "Use the controller cache.", False)]
    state_fields = [
        _field("computation_id", str, "Specify exactly one of computation_id and partition_id.", None),
        _field("partition_id", str, "Partition ID instead of computation_id.", None),
        _field("key", Union[list, dict], "Positional or named key, requires computation_id.", None),
        _field("name", str, "Filter by state name.", None),
        _field("target", Literal["all", "key_state", "partition_state", "external_key_state"], "State table.", "all"),
    ]
    failed_message_fields = [
        computation,
        _field("message_id", str, "Original ID as a quoted YSON string, with escapes for binary bytes."),
        _field("stream_id", str, "Restrict the match to this stream.", None),
        _field("key", Union[list, str], "Original positional grouping key as a list or serialized YSON list.", None),
    ]

    return [
        FlowCommand("list", "List commands supported by the Flow controller."),
        FlowCommand("get-supported-features", "List features supported by the Flow controller."),
        FlowCommand(
            "get-command-required-permission",
            "Get the permission required for a Flow command.",
            _field("command", str, "Controller command name, e.g. describe-pipeline."),
        ),
        FlowCommand("get-pipeline-state", "Get the current Flow pipeline state."),
        _WaitPipelineState(
            "wait-pipeline-state",
            "Wait for a pipeline state using the YT client's transition and completion rules.",
            _field(
                "target_state",
                Literal["working", "stopped", "paused", "completed", "pausing", "draining"],
                "State to wait for.",
            ),
            _field("wait_timeout", PositiveInt, "Wait timeout in seconds."),
            _field("request_timeout", PositiveInt, "Per-request timeout in seconds.", 600),
        ),
        FlowCommand(
            "describe-pipeline",
            "Describe a Flow pipeline. Start diagnostics with status_only=true.",
            _field("status_only", bool, "Return only the status and its messages.", False),
        ),
        FlowCommand("describe-computations", "Describe all computations in the Flow pipeline."),
        FlowCommand("describe-computation", "Describe a single Flow computation.", computation),
        FlowCommand(
            "describe-partition",
            "Describe a Flow partition and its job.",
            _field("partition_id", str, "Partition ID."),
            _field("orchid_timeout", str, "Timeout for reading the job Orchid, e.g. 5s.", None),
        ),
        FlowCommand("describe-workers", "Describe all Flow workers."),
        FlowCommand("describe-worker", "Describe a Flow worker.", _field("worker", str, "Worker identifier.", None)),
        FlowCommand("get-controller-orchid", "Read the Flow controller Orchid.", path),
        FlowCommand("get-worker-orchid", "Read a Flow worker Orchid.", worker, path),
        FlowCommand("get-worker-backtraces", "Get thread and fiber backtraces from a Flow worker.", worker),
        _ControllerLogs(
            "get-controller-logs",
            "Read a page of controller logs with host and data. Continue from next_offset.",
            _field("count", Annotated[int, Field(ge=1, le=1000)], "Maximum number of rows in this page.", 25),
            _field("offset", NonNegativeInt, "First row index. Omit for the latest rows.", None),
        ),
        FlowCommand(
            "get-flow-view", "Read the Flow view. Prefer a specific subtree for large pipelines.", *view_fields
        ),
        _CompressedView("get-flow-view-v2", "Get a compressed Flow view as codec and data_base64.", *view_fields),
        FlowCommand("get-flow-core-target", "Read the Flow core target and its version."),
        FlowCommand("get-pipeline-spec", "Read the static pipeline spec and its version.", path),
        FlowCommand(
            "get-pipeline-dynamic-spec",
            "Read the dynamic pipeline spec and its version.",
            path,
            _field("view", Literal["effective", "base"], "Effective spec or release base.", "effective"),
            _field("blame", bool, "Include patch provenance.", False),
        ),
        FlowCommand(
            "get-pipeline-dynamic-spec-patches", "List active dynamic spec patches and the current version.", patch
        ),
        FlowCommand(
            "read-states",
            "Read matching Flow state rows.",
            *state_fields,
            _field("limit", PositiveInt, "Maximum rows scanned per table.", 10),
        ),
        FlowMutation(
            "set-target-pipeline-state",
            "Start, pause or stop a Flow pipeline. Use flow_wait_pipeline_state to wait for the transition.",
            _field(
                "target_pipeline_state",
                Literal["completed", "paused", "stopped"],
                "Use completed to start, paused to pause or stopped to stop.",
            ),
        ),
        FlowMutation(
            "set-pipeline-spec",
            "Replace the static pipeline spec.",
            _field("spec", dict, "New static spec."),
            version,
            force,
        ),
        FlowMutation("remove-pipeline-spec", "Remove a static pipeline spec subtree.", path, version, force),
        FlowMutation(
            "set-pipeline-dynamic-spec",
            "Replace the dynamic pipeline spec or a subtree.",
            _field("spec", Any, "New spec or subtree value."),
            path,
            version,
        ),
        FlowMutation("remove-pipeline-dynamic-spec", "Remove a dynamic pipeline spec subtree.", path, version),
        FlowMutation(
            "set-pipeline-specs",
            "Update the static and dynamic pipeline specs together.",
            _field("spec", dict, "New static spec.", None),
            _field("dynamic_spec", dict, "New dynamic spec.", None),
            _field("expected_spec_version", int, "Expected static spec version.", None),
            _field("expected_dynamic_spec_version", int, "Expected dynamic spec version.", None),
            _field("allow_spec_update_on_pause", bool, "Legacy option for updates while paused.", None),
            _field("allow_spec_update_without_stop", bool, "Allow a static spec update without stopping.", None),
            _field("validate_strict", bool, "Enable strict spec validation.", False),
            _field("force", bool, "Allow updating without stopping and disable strict validation.", False),
        ),
        FlowMutation(
            "patch-pipeline-dynamic-spec",
            "Create or update a dynamic spec patch. Provide a reason when changing values.",
            required_version,
            patch,
            _field("set_changes", list[dict], "One or more changes, each with path and value.", None),
            _field("set_path", str, "Single path to change instead of set_changes.", None),
            _field("set_value", Any, "Value for set_path.", None),
            _field("comment", str, "Reason for the change.", None),
        ),
        FlowMutation(
            "cancel-pipeline-dynamic-spec-patch",
            "Cancel one dynamic spec patch.",
            _field("patch", int, "Active patch ID."),
            required_version,
        ),
        FlowMutation(
            "reset-pipeline-dynamic-spec", "Cancel all patches and inherit the release base.", required_version
        ),
        FlowMutation(
            "set-flow-core-target",
            "Change the Flow core target.",
            _field("flow_core_target", str, "New Flow core target."),
            _field("allow_update_on_pause", bool, "Allow the change while paused.", False),
            version,
        ),
        FlowMutation(
            "update-worker",
            "Change a Flow worker's ban status or coefficients.",
            worker,
            _field("banned", bool, "Whether the worker is banned.", None),
            _field("coefficients", dict, "Worker coefficients.", None),
        ),
        FlowMutation(
            "kill-worker",
            "Terminate a Flow worker.",
            worker,
            _field("exit_code", int, "Worker exit code.", 13),
            _field("timeout", str, "Timeout for termination, e.g. 1m.", None),
        ),
        FlowMutation(
            "delete-states",
            "Preview deletion of matching Flow states. Set commit=true only to delete the rows.",
            *state_fields,
            _field("force", bool, "Allow deletion while paused.", False),
            _field("commit", bool, "Delete matching rows instead of previewing.", False),
        ),
        _FailedMessage(
            "repair-failed-message",
            "Queue a repair for a failed message.",
            *failed_message_fields,
            _field(
                "payload", Union[dict, list, str], "Complete replacement as a map, positional list or serialized YSON."
            ),
            _field("event_timestamp", NonNegativeInt, "Replacement event timestamp in seconds.", None),
        ),
        _FailedMessage("discard-failed-message", "Discard a failed message.", *failed_message_fields),
    ]
