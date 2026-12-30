"""Opt-in Python SDK execution on the C++ companion host.

Peer this library to enable ``transport="yt_rpc"`` in ``Pipeline``,
or construct ``CppServerExecution(pipeline_context, port)`` directly.
The baseline Python companion library does not link the native server. This
prototype hosts one interpreter in one process: Python I/O handlers may overlap,
while CPU-bound Python bytecode remains subject to the GIL. Companion resources,
protobuf external states and runtime HTTP clients are currently unsupported.
"""

import signal
import threading
from typing import Optional

from yt.yson import YsonBoolean

from ..context import PipelineContext
from ..native import Server
from ..proto_mapper import job_from_proto_job_info
from ..server import _get_proto_module, _load_companion_config_from_env


def _parse_initialized(message_type, data):
    message = message_type.FromString(data)
    if not message.IsInitialized():
        raise ValueError(f"Uninitialized {message_type.__name__}: {message.FindInitializationErrors()}")
    return message


def _make_job_factory(pipeline_context):
    from .batch import make_request, process_batch

    proto = _get_proto_module()
    streams = pipeline_context.get_stream_context()

    def create_job(computation_id, job_id, serialized_job_info):
        job_info = _parse_initialized(proto.TJobInfo, serialized_job_info)
        if job_info.companion_resources:
            raise ValueError("C++ Python companion prototype does not support companion resources")
        computation = pipeline_context.get_computation(computation_id)
        if computation is None:
            raise ValueError(f"Computation {computation_id!r} is not registered")
        job = job_from_proto_job_info(job_id, computation_id, job_info, streams)
        if job.static_parameters.get("function_ids") is not None:
            raise ValueError("C++ Python companion prototype does not support function_ids")

        def process(batch):
            return process_batch(computation, make_request(batch, job, streams))

        return process

    return create_job


class CppServerExecution:
    """Hosts registered Python computations in one C++ companion server process.

    Stop from outside a user callback. Shutdown waits for running callbacks;
    arbitrary Python user code cannot be forcibly interrupted.
    """

    def __init__(
        self,
        pipeline_context: PipelineContext,
        port: Optional[int] = None,
        *,
        processing_thread_count: Optional[int] = None,
    ):
        config = _load_companion_config_from_env()
        self._port = int(port if port is not None else config.get("port", 0))
        self._explicit_port = port
        if port is None and config.get("transport") != "yt_rpc":
            raise ValueError('The C++ server requires transport="yt_rpc" in the companion manager parameters')
        if (port is not None or not config.get("unix_domain_socket_path")) and not 0 < self._port < 65536:
            raise ValueError("C++ Python companion requires a Unix domain socket or a valid TCP port")
        if int(config.get("companion_process_count", 1)) > 1:
            raise ValueError("C++ Python companion prototype hosts exactly one process")
        if processing_thread_count is None:
            processing_thread_count = config.get("processing_thread_count")
        if processing_thread_count is not None:
            if isinstance(processing_thread_count, (bool, YsonBoolean)) or not isinstance(processing_thread_count, int):
                raise TypeError("processing_thread_count must be an integer")
            if not 0 < processing_thread_count <= 2**31 - 1:
                raise ValueError("processing_thread_count must be in [1, INT_MAX]")
            processing_thread_count = int(processing_thread_count)
        self._processing_thread_count = processing_thread_count
        self._pipeline_context = pipeline_context
        self._server = None
        self._running = False
        self._stopping = False
        self._lock = threading.Lock()

    def start_async(self):
        """Wait for startup to complete, then serve worker RPCs in the background."""
        with self._lock:
            if self._running:
                return
            if self._stopping or self._server is not None:
                raise RuntimeError("The previous C++ companion server has not finished stopping")
            context = self._pipeline_context
            if context.get_resource_factories():
                raise ValueError("C++ Python companion prototype does not support companion resource factories")
            if context.get_proto_external_states() or context.get_joined_proto_external_states():
                raise ValueError("C++ Python companion prototype does not support protobuf external states")
            computation_types = {
                computation_id: info["computation_type"].lower()
                for computation_id, info in context.to_dict()["computations"].items()
            }
            context._freeze()
            server = Server(
                self._explicit_port,
                computation_types,
                _make_job_factory(context),
                processing_thread_count=self._processing_thread_count,
                custom_streams=context.get_stream_context()._custom_stream_ids(),
            )
            server.start()
            self._server = server
            self._running = True

    def start(self):
        """Serve until SIGTERM or SIGINT, then wait for running callbacks."""
        stop_event = threading.Event()

        def on_signal(signum, frame):
            stop_event.set()

        previous_handlers = {}
        try:
            for sig in (signal.SIGTERM, signal.SIGINT):
                previous_handlers[sig] = signal.signal(sig, on_signal)
            self.start_async()
            stop_event.wait()
        finally:
            try:
                self.stop()
            finally:
                for sig, handler in previous_handlers.items():
                    signal.signal(sig, handler)

    def stop(self):
        """Stop accepting RPCs and wait for callbacks to release their jobs."""
        with self._lock:
            if self._stopping:
                raise RuntimeError("C++ companion stop is already in progress")
            if self._server is None:
                return
            # Reject reentrant calls before changing state. A native shutdown error
            # can occur after the server has already stopped.
            self._server._validate_lifecycle_thread()
            self._running = False
            self._stopping = True
            server = self._server
        try:
            server.stop()
        except BaseException:
            with self._lock:
                self._stopping = False
            raise
        with self._lock:
            self._server = None
            self._stopping = False

    @property
    def port(self) -> int:
        return self._port

    @property
    def processing_thread_count(self) -> int:
        """Applied native processing pool size while the server is running."""
        with self._lock:
            if not self._running:
                raise RuntimeError("C++ companion server is not running")
            return self._server.get_processing_thread_count()

    @property
    def running(self) -> bool:
        with self._lock:
            return self._running
