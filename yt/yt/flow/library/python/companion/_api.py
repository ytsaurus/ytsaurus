"""Pythonic facade for the Flow companion API."""

from contextlib import contextmanager
import os
import sys
import threading
from typing import Any, Callable, Dict, Optional

from .computation import (
    Computation,
    SourceComputation,
    _classify_callable,
)
from .context import PipelineContext
from .resource import FlowResource, resource_class_name
from .server import GrpcServerExecution, _load_companion_config_from_env

# ---------- Pipeline ----------


class Pipeline:
    """Unified entry point for building and running a Flow companion pipeline.

    Usage::

        pipeline = Pipeline()

        @pipeline.computation("mapper")
        def mapper(message, output, ctx):
            word = message.payload["word"]
            state = ctx.state("word-state", message)
            data = state.get_or_default({"word": word, "count": 0})
            data["count"] += 1

        pipeline.run()
    """

    def __init__(self):
        self._context = PipelineContext()
        self._execution = None
        self._lifecycle_lock = threading.Lock()

    @property
    def context(self) -> PipelineContext:
        """Access underlying PipelineContext for advanced use."""
        return self._context

    def computation(
        self,
        computation_id: str,
        *,
        source: bool = False,
        mode: Optional[str] = None,
        proto_external_states: Optional[Dict[str, type]] = None,
        joined_proto_external_states: Optional[Dict[str, type]] = None,
    ):
        """Decorator that registers a function or class as a computation.

        Args:
            computation_id: Unique identifier for the computation.
            source: If True, creates a SourceComputation.
            mode: ``"row"`` or ``"batch"``. See :meth:`add` for implicit mode selection.
            proto_external_states: Profile manager names mapped to protobuf message classes.
            joined_proto_external_states: Profile joiner names mapped to protobuf message classes.

        Returns:
            Decorator that registers and returns the original callable.
        """

        def decorator(fn):
            self.add(
                computation_id,
                fn,
                source=source,
                mode=mode,
                proto_external_states=proto_external_states,
                joined_proto_external_states=joined_proto_external_states,
            )
            return fn

        return decorator

    def add_resource(self, resource, factory: Optional[Callable] = None):
        """Register a companion resource class hosted by this companion.

        Args:
            resource: A ``FlowResource`` subclass, registered under its derived
                name (the class's own ``flow_resource_class`` attribute if set,
                else its fully-qualified ``module.qualname``); or an explicit
                name string the pipeline spec uses under the resource's
                ``companion_resource_class`` parameter.
            factory: A zero-argument callable returning a fresh ``FlowResource``
                instance per init. Required when ``resource`` is a name string;
                defaults to the class itself otherwise.
        """
        if isinstance(resource, str):
            if factory is None:
                raise TypeError("factory is required when registering a resource by name")
            self._context.register_resource_class(resource, factory)
            return
        if not (isinstance(resource, type) and issubclass(resource, FlowResource)):
            raise TypeError(f"Expected a FlowResource subclass or a name string, got {resource!r}")
        self._context.register_resource_class(resource_class_name(resource), factory or resource)

    def add(
        self,
        computation_id: str,
        fn: Any,
        *,
        source: bool = False,
        mode: Optional[str] = None,
        proto_external_states: Optional[Dict[str, type]] = None,
        joined_proto_external_states: Optional[Dict[str, type]] = None,
    ):
        """Imperative registration of a computation.

        Args:
            computation_id: Unique identifier for the computation.
            fn: A synchronous function or callable instance, or a class or instance with
                ``on_message`` or ``on_messages``. Classes are instantiated without arguments.
            source: If True, creates a SourceComputation.
            mode: ``"row"`` or ``"batch"``. Set this to choose a handler method on
                objects with multiple entry points. By default, classes and non-callable
                instances use their message callback, preferring ``on_message``.
                ``RowFunction`` and ``BatchFunction`` instances keep their protocol.
                Plain functions and other callable instances receive a batch if
                their first parameter is named ``messages``.
            proto_external_states: Profile manager names mapped to protobuf message classes.
            joined_proto_external_states: Profile joiner names mapped to protobuf message classes.
        """
        process_fn, function_type = _classify_callable(fn, mode=mode)

        if source:
            comp = SourceComputation(
                computation_id=computation_id,
                process_function=process_fn,
                function_type=function_type,
            )
        else:
            comp = Computation(
                computation_id=computation_id,
                process_function=process_fn,
                function_type=function_type,
            )
        self._context.register_computation(
            comp,
            proto_external_states=proto_external_states,
            joined_proto_external_states=joined_proto_external_states,
        )

    def _create_execution(self, port, transport=None):
        if transport is None:
            transport = _load_companion_config_from_env().get("transport", "grpc")
        if transport == "grpc":
            return GrpcServerExecution(self._context, port=port)
        if transport != "yt_rpc":
            raise ValueError(f"Unknown companion transport: {transport!r}")

        try:
            from .cpp import CppServerExecution
        except ImportError as error:
            raise ImportError(
                'Transport "yt_rpc" requires the native companion. '
                "Add PEERDIR(yt/yt/flow/library/python/companion/cpp) to the program."
            ) from error
        return CppServerExecution(self._context, port=port)

    @contextmanager
    def _lifecycle_transition(self):
        # A callback cannot wait for a stop that is draining that callback.
        if not self._lifecycle_lock.acquire(blocking=False):
            raise RuntimeError("Companion start or stop is already in progress")
        try:
            yield
        finally:
            self._lifecycle_lock.release()

    def run(self, *, port: Optional[int] = None):
        """Launch the pipeline or serve it as a companion.

        When neither ``YT_FLOW_MODE`` nor ``YT_FLOW_COMPANION_CONFIG`` is set, launch
        flow_server with the enriched pipeline spec. Use
        ``--config <pipeline.yson> [--flow-bin <flow_server>]``, or set ``YT_FLOW_BIN``
        in place of ``--flow-bin``. Pass ``--dump-config`` to print the prepared static spec and exit.

        A Flow worker or controller sets both variables. The companion config
        selects gRPC by default or the native server for ``transport="yt_rpc"``.
        """
        if "YT_FLOW_MODE" not in os.environ and "YT_FLOW_COMPANION_CONFIG" not in os.environ:
            from yt.yt.flow.library.python.runner import launch, parse_launch_options

            options = parse_launch_options(sys.argv)
            launch(
                options.config,
                options.flow_bin,
                dump_config=options.dump_config,
                proto_external_states=self._context.get_proto_external_states(),
                joined_proto_external_states=self._context.get_joined_proto_external_states(),
            )
            return
        self._execution = self._create_execution(port)
        self._execution.start()

    def start(self, *, port: Optional[int] = None, transport: Optional[str] = None):
        """Start serving in the background using ``grpc`` (default) or ``yt_rpc``."""
        with self._lifecycle_transition():
            if self._execution is not None and self._execution.running:
                return
            execution = self._create_execution(port, transport)
            execution.start_async()
            self._execution = execution

    def stop(self):
        """Stop the companion before allowing another start."""
        with self._lifecycle_transition():
            if self._execution is not None:
                self._execution.stop()
                self._execution = None

    @property
    def port(self) -> Optional[int]:
        """Return the port the server is listening on, or None if not started."""
        if self._execution is not None:
            return self._execution.port
        return None
