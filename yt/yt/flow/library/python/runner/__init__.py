"""Python-side runner for Flow: launches the pipeline in a YT vanilla operation.

Run as ``./my_pipeline --config pipeline.yson [--flow-bin <path/to/flow_server>]``. The runner
enriches the pipeline config to ship *this* Python binary to the Flow tasks that need it as a
companion (a resource may also declare an entrypoint from the job environment),
writes the extended config, then execs the given flow_server
(``flow_server --config <extended>``). flow_server then performs the whole launch: bootstrap the
files into YT, start the operation that runs flow_server (which in turn spawns the companions),
and set the pipeline spec. All launch logic thus lives once, in C++ (``library/cpp/runner``);
Python only adds the companion-specific enrichment.

The flow_server binary is not embedded, so the pipeline binary stays light and the flow_server
version is chosen by the caller: ``--flow-bin`` if given, else ``$YT_FLOW_BIN`` (the released
Flow images set it).

Companion-mode invocations (``YT_FLOW_COMPANION_CONFIG`` in env) skip the runner entirely.
"""

import argparse
import logging
import os
import sys
import tempfile

from yt.wrapper import yson

from .profile_state import patch_profile_states

log = logging.getLogger(__name__)

_PYTHON_COMPANION_NAME = "py_companion"
_SHIPPED_EXECUTABLE = f"./{_PYTHON_COMPANION_NAME}"
_PYTHON_COMPANION_PORT_COUNT = 3
_COMPANION_MANAGER_CLASS = "NYT::NFlow::NCompanion::TCompanionManager"
_FLOW_BIN_ENV_VAR = "YT_FLOW_BIN"


def parse_launch_args(argv):
    """Return ``(config_path, flow_bin)`` from ``--config`` / ``--flow-bin`` (either may be None)."""
    options = parse_launch_options(argv)
    return options.config, options.flow_bin


def parse_launch_options(argv):
    """Read the companion launcher options from argv."""
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--config", default=None)
    parser.add_argument("--flow-bin", dest="flow_bin", default=None)
    parser.add_argument("--dump-config", action="store_true")
    args, _ = parser.parse_known_args(argv[1:])
    return args


def launch(config_path, flow_bin, *, dump_config=False, proto_external_states=None, joined_proto_external_states=None):
    """Enrich the pipeline config to ship this binary as the companion, then exec flow_server.

    ``flow_bin`` may be None: then ``$YT_FLOW_BIN`` is used.
    Proto state declarations map computation ids to state names and protobuf message classes.
    """
    if not config_path:
        raise RuntimeError("--config <pipeline.yson> is required to launch the pipeline")
    flow_bin = _resolve_flow_bin(flow_bin)

    with open(config_path, "rb") as f:
        pipeline_config = yson.load(f)

    patch_profile_states(
        pipeline_config.get("spec", {}),
        proto_external_states=proto_external_states,
        joined_proto_external_states=joined_proto_external_states,
    )

    vanilla = pipeline_config.get("vanilla")
    if vanilla and _is_enabled(vanilla.get("enable")):
        spec = pipeline_config.setdefault("spec", {})
        companion_resources, shipped_resources = _patch_companion_resources(spec)
        controller_resources = companion_resources & _required_resource_ids(spec, "controller")
        controller_shipped_resources = controller_resources & shipped_resources
        # Keep shipping to workers for legacy specs that leave a companion manager unreferenced.
        worker_shipped_resources = shipped_resources - controller_resources
        if controller_shipped_resources:
            worker_shipped_resources |= controller_shipped_resources & _required_resource_ids(spec, "worker")
        worker = vanilla.setdefault("worker", {})
        _configure_companion_task(worker, bool(worker_shipped_resources))
        if controller_resources:
            controller = vanilla.setdefault("controller", {"count": 1})
            _configure_companion_task(controller, bool(controller_shipped_resources))

    extended_config = _write_temp_yson(pipeline_config, "extended-pipeline.yson")
    log.info("Launching %s with extended config %s", flow_bin, extended_config)
    argv = [flow_bin, "--config", extended_config]
    if dump_config:
        argv.append("--dump-config")
    os.execv(flow_bin, argv)


def _resolve_flow_bin(flow_bin):
    flow_bin = flow_bin or os.environ.get(_FLOW_BIN_ENV_VAR)
    if not flow_bin:
        raise RuntimeError(
            f"flow_server is not given: pass --flow-bin <path to flow_server> or set {_FLOW_BIN_ENV_VAR}"
        )
    return os.path.abspath(flow_bin)


def _patch_companion_resources(spec):
    """Point every TCompanionManager resource without a declared entrypoint at the shipped binary.

    Return companion manager IDs and the subset that use the shipped binary.
    """
    companion_resources = set()
    shipped_resources = set()
    for resource_id, resource_def in spec.get("resources", {}).items():
        if resource_def.get("resource_class_name") != _COMPANION_MANAGER_CLASS:
            continue
        companion_resources.add(resource_id)
        parameters = resource_def.setdefault("parameters", {})
        executable = _declared_executable(parameters)
        if executable:
            log.info(
                "Companion resource %s: entrypoint %s from the job environment, as declared", resource_id, executable
            )
            continue
        parameters["entrypoint"] = {"executable": _SHIPPED_EXECUTABLE}
        shipped_resources.add(resource_id)
        log.info("Companion resource %s: entrypoint %s of the shipped binary", resource_id, _SHIPPED_EXECUTABLE)
    return companion_resources, shipped_resources


def _required_resource_ids(spec, role):
    """Return resources required by computations on the given node role, including dependencies."""
    resources = spec.get("resources", {})
    pending = [
        resource_id
        for computation in spec.get("computations", {}).values()
        for resource_id, description in computation.get("required_resource_ids", {}).items()
        if _is_enabled(description.get(role, True))
    ]
    visited = set()
    while pending:
        resource_id = pending.pop()
        if resource_id not in visited:
            visited.add(resource_id)
            pending.extend(resources.get(resource_id, {}).get("dependencies", {}))
    return visited


def _is_enabled(value):
    # Flow's YSON boolean deserializer also accepts the string and integer forms.
    if isinstance(value, int):
        return int(value) == 1
    if isinstance(value, str):
        return str(value) in ("true", "1")
    if isinstance(value, bytes):
        return bytes(value) in (b"true", b"1")
    return False


def _configure_companion_task(task, ship_binary):
    if ship_binary:
        if _PYTHON_COMPANION_NAME in task.get("cypress_files", {}):
            raise ValueError(
                f"cypress_files[{_PYTHON_COMPANION_NAME!r}] conflicts with the Python companion executable"
            )
        executable = os.path.abspath(sys.argv[0])
        local_files = task.setdefault("local_files", {})
        if local_files.setdefault(_PYTHON_COMPANION_NAME, executable) != executable:
            raise ValueError(f"local_files[{_PYTHON_COMPANION_NAME!r}] conflicts with the Python companion executable")

    # Reserve ports for node RPC, node monitoring, and companion RPC. Zero keeps the fixed ports.
    port_count = task.get("port_count")
    if (
        port_count is None
        or isinstance(port_count, yson.YsonEntity)
        or (isinstance(port_count, int) and int(port_count) != 0 and port_count < _PYTHON_COMPANION_PORT_COUNT)
    ):
        task["port_count"] = _PYTHON_COMPANION_PORT_COUNT


def _declared_executable(parameters):
    """The declared entrypoint executable, or an empty string when the spec leaves it out or blank.

    The runner's own ``./py_companion`` names the shipped binary, so it counts as not declared.
    """
    entrypoint = parameters.get("entrypoint")
    executable = entrypoint.get("executable") if isinstance(entrypoint, dict) else None
    if not isinstance(executable, (str, bytes)):
        return ""
    if isinstance(executable, bytes):
        executable = executable.decode()
    executable = executable.strip()
    return "" if executable == _SHIPPED_EXECUTABLE else executable


def _write_temp_yson(content, name):
    tmp_dir = tempfile.mkdtemp(prefix="flow_runner_")
    path = os.path.join(tmp_dir, name)
    with open(path, "wb") as f:
        yson.dump(content, f, yson_format="pretty")
    return path
