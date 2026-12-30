"""
Computation classes: Computation, SourceComputation, OutputCollector,
RootCollector, TransformResult, function protocols.
"""

import inspect
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Mapping
from copy import copy
from dataclasses import dataclass, field
from enum import Enum
from functools import cached_property
from itertools import chain
from typing import TYPE_CHECKING, Any, List, Optional, Union, final

from .row import ExtendedMessage, Message, MessageBuilder, NewTimer, Payload, Timer, Visit, _checked_integer
from .wire_protocol import ColumnValueType

if TYPE_CHECKING:
    from .context import RequestContext, ResponseContext

# ---------- Internal constants ----------

_ROW = "Row"
_BATCH = "Batch"
_SOURCE = "Source"
_TRANSFORM = "Transform"


# ---------- Function protocols ----------


class RowFunction(ABC):
    """Per-message processing function."""

    @abstractmethod
    def on_message(self, message: ExtendedMessage, output: "OutputCollector", ctx: Any): ...

    def on_timer(self, timer: Timer, output: "OutputCollector", ctx: Any):
        """Default no-op timer handler."""
        pass

    def on_visit(self, visit: Visit, output: "OutputCollector", ctx: Any):
        """Default no-op key-visitor handler."""
        pass


class BatchFunction(ABC):
    """Batch processing function.

    The batch is one worker request and may mix messages with different keys.
    By default the SDK passes all events in the batch as candidate parents.
    Use ``output.for_parents(group)`` to select the input events an output was
    derived from, or ``output.set_parent_ids(ids)`` to select them by ID.
    The worker uses the output stream's dependencies to determine the actual
    parents. They determine lineage even when an event timestamp is set
    explicitly. In Transform, the default event timestamp is the minimum
    among the actual parents.

    By default, Swift Map requires exactly one actual parent message per output
    that it distributes.
    Multiple parent messages require ``allow_batching_with_relaxed_guarantees``.
    Swift Map skips outputs with ``distribute=False``. SDK validation still
    applies. For per-key processing, group by ``message.key`` and select the
    parents for each group. In Swift Map, the grouping and its order must
    be deterministic.
    """

    @abstractmethod
    def on_messages(self, messages: List[ExtendedMessage], output: "OutputCollector", ctx: Any): ...

    def on_timers(self, timers: List[Timer], output: "OutputCollector", ctx: Any):
        """Default no-op timer handler."""
        pass

    def on_visits(self, visits: List[Visit], output: "OutputCollector", ctx: Any):
        """Default no-op key-visitor handler."""
        pass


# ---------- Output message options ----------


class MessageIdSuffixMode(Enum):
    SEQUENCE_NUMBER = "sequence_number"
    PAYLOAD_HASH = "payload_hash"
    USER_DEFINED = "user_defined"


@dataclass(frozen=True)
class MessageIdSuffix:
    """Selects how a Swift computation identifies sibling output messages."""

    mode: MessageIdSuffixMode = MessageIdSuffixMode.SEQUENCE_NUMBER
    value: str = ""

    def __post_init__(self):
        if not isinstance(self.mode, MessageIdSuffixMode):
            raise TypeError("mode must be a MessageIdSuffixMode")
        if not isinstance(self.value, str):
            raise TypeError("value must be a str")
        if self.mode == MessageIdSuffixMode.USER_DEFINED and not self.value:
            raise ValueError("User-defined output message ID suffix must not be empty")
        if self.mode != MessageIdSuffixMode.USER_DEFINED and self.value:
            raise ValueError("Only a user-defined message ID suffix may have a value")

    @classmethod
    def sequence_number(cls) -> "MessageIdSuffix":
        return cls()

    @classmethod
    def payload_hash(cls) -> "MessageIdSuffix":
        return cls(mode=MessageIdSuffixMode.PAYLOAD_HASH)

    @classmethod
    def user_defined(cls, value: str) -> "MessageIdSuffix":
        return cls(mode=MessageIdSuffixMode.USER_DEFINED, value=value)


@dataclass(frozen=True)
class AddMessageOptions:
    """Options for adding an output message."""

    distribute: bool = True
    message_id_suffix: MessageIdSuffix = field(default_factory=MessageIdSuffix.sequence_number)

    def __post_init__(self):
        if not isinstance(self.distribute, bool):
            raise TypeError("distribute must be a bool")
        if not isinstance(self.message_id_suffix, MessageIdSuffix):
            raise TypeError("message_id_suffix must be a MessageIdSuffix")


# ---------- TransformResult ----------


@dataclass
class TransformResult:
    """Result of a transformation: messages, timers, and parent IDs."""

    parent_ids: List[str] = field(default_factory=list)
    messages: List[Message] = field(default_factory=list)
    # Per-message distribute flag, kept in lockstep with messages.
    distribute: List[bool] = field(default_factory=list)
    # Per-message message ID suffix selector, kept in lockstep with messages.
    message_id_suffixes: List[MessageIdSuffix] = field(default_factory=list)
    timers: List[NewTimer] = field(default_factory=list)


# ---------- OutputCollector ----------


class OutputCollector(ABC):
    """Interface for collecting output messages."""

    def emit(
        self,
        stream_id: str,
        mapping: Mapping[str, Any],
        *,
        event_timestamp: int = 0,
        system_timestamp: int = 0,
        distribute: bool = True,
        message_id_suffix: MessageIdSuffix = MessageIdSuffix.sequence_number(),
    ):
        """Send the given fields using the output stream's schema."""
        options = AddMessageOptions(distribute=distribute, message_id_suffix=message_id_suffix)
        builder = self._message_builder(stream_id)
        for column, value in mapping.items():
            column_id = builder.schema.find_column(column) if value is not None else None
            if column_id is not None:
                kind = builder.schema.get_column_type(column_id)
                if kind in (ColumnValueType.INT64, ColumnValueType.UINT64):
                    try:
                        value = _checked_integer(value, kind, column)
                    except TypeError:
                        # Leave other inputs to the existing encoder.
                        pass
            builder.set(column, value)
        builder.set_event_timestamp(event_timestamp)
        builder.set_system_timestamp(system_timestamp)
        self.add_message(builder.finish(), options)

    def _message_builder(self, stream_id: str) -> MessageBuilder:
        raise NotImplementedError("emit requires an output collector with stream schemas")

    def for_parents(self, parents: Iterable[Union[Message, Timer, Visit]]) -> "OutputCollector":
        """Create a child collector scoped to the given input events in order."""
        return self.set_parent_ids([parent.message_id for parent in parents])

    @abstractmethod
    def add_message(
        self,
        message: Message,
        options: Union[AddMessageOptions, bool] = AddMessageOptions(),
        *,
        distribute: Optional[bool] = None,
    ): ...

    def add_timer(self, trigger_timestamp: int, event_timestamp: int = 0, stream_id: Optional[str] = None): ...

    def set_parent_ids(self, parent_ids: List[str]) -> "OutputCollector": ...


class DefaultOutputCollector(OutputCollector):
    """Default implementation collecting into a TransformResult."""

    def __init__(self, root_collector: "RootCollector", result: TransformResult):
        self._root_collector = root_collector
        self._result = result

    def add_message(
        self,
        message: Message,
        options: Union[AddMessageOptions, bool] = AddMessageOptions(),
        *,
        distribute: Optional[bool] = None,
    ):
        if isinstance(options, bool):
            options = AddMessageOptions(distribute=options)
        if not isinstance(options, AddMessageOptions):
            raise TypeError("options must be AddMessageOptions or bool")
        if distribute is not None:
            options = AddMessageOptions(
                distribute=distribute,
                message_id_suffix=options.message_id_suffix,
            )
        payload = message.payload
        if isinstance(payload, Payload):
            snapshot = payload._snapshot()
            if snapshot is not payload:
                # A queued message must keep the row selected before subsequent state writes.
                message = copy(message)
                message.payload = snapshot
        self._append_message(message, options)

    def _append_message(self, message: Message, options: AddMessageOptions):
        self._result.messages.append(message)
        self._result.distribute.append(options.distribute)
        self._result.message_id_suffixes.append(options.message_id_suffix)

    def add_timer(self, trigger_timestamp: int, event_timestamp: int = 0, stream_id: Optional[str] = None):
        self._result.timers.append(
            NewTimer(
                trigger_timestamp=trigger_timestamp,
                event_timestamp=event_timestamp,
                stream_id=stream_id,
            )
        )

    def set_parent_ids(self, parent_ids: List[str]) -> OutputCollector:
        if self._root_collector._request_events is not None:
            if isinstance(parent_ids, str):
                parent_ids = [parent_ids]
            else:
                parent_ids = list(parent_ids)
            for parent_id in parent_ids:
                if parent_id not in self._root_collector._request_parent_ids:
                    raise ValueError(f"Parent ID {parent_id!r} is not in the current request")
        return self._root_collector.set_parent_ids(parent_ids)

    def for_parents(self, parents: Iterable[Union[Message, Timer, Visit]]) -> OutputCollector:
        if self._root_collector._request_events is None:
            return super().for_parents(parents)
        input_ids = self._root_collector._request_event_ids
        parent_ids = []
        for parent in parents:
            parent_id = parent.message_id
            if id(parent) not in input_ids or input_ids[id(parent)] != parent_id:
                raise ValueError(f"Parent event {parent_id!r} is not in the current request")
            parent_ids.append(parent_id)
        return self._root_collector.set_parent_ids(parent_ids)

    def _message_builder(self, stream_id: str) -> MessageBuilder:
        if self._root_collector._message_builder is None:
            return super()._message_builder(stream_id)
        return self._root_collector._message_builder(stream_id)


class RootCollector:
    """Root collector managing child OutputCollectors and accumulating TransformResults."""

    def __init__(
        self,
        message_builder: Optional[Callable[[str], MessageBuilder]] = None,
        *,
        request_events: Optional[Iterable[Union[Message, Timer, Visit]]] = None,
    ):
        self._message_builder = message_builder
        # Handlers can mutate both the request lists and the event objects.
        self._request_events = tuple(request_events) if request_events is not None else None
        self._request_message_ids = tuple(event.message_id for event in self._request_events or ())
        self._results: List[TransformResult] = []

    @cached_property
    def _request_event_ids(self) -> dict[int, str]:
        return {
            id(event): message_id for event, message_id in zip(self._request_events or (), self._request_message_ids)
        }

    @cached_property
    def _request_parent_ids(self) -> set[str]:
        return set(self._request_message_ids)

    def set_parent_ids(self, parent_ids: Any) -> OutputCollector:
        """Create a new OutputCollector with given parent IDs.

        Args:
            parent_ids: Either a single string ID or a list of string IDs.
        """
        if isinstance(parent_ids, str):
            parent_ids = [parent_ids]
        result = TransformResult(parent_ids=list(parent_ids))
        self._results.append(result)
        return DefaultOutputCollector(self, result)

    def collect_results(self) -> List[TransformResult]:
        return self._results


# ---------- Callable classification ----------


class _FunctionRowAdapter(RowFunction):
    def __init__(self, fn: Callable):
        self._fn = fn

    def on_message(self, message: ExtendedMessage, output, ctx):
        return self._fn(message, output, ctx)


class _FunctionBatchAdapter(BatchFunction):
    def __init__(self, fn: Callable):
        self._fn = fn

    def on_messages(self, messages: List[ExtendedMessage], output, ctx):
        return self._fn(messages, output, ctx)


def _validate_handler(handler, name):
    if not callable(handler):
        raise ValueError(f"{name} must be callable")
    for candidate in (handler, getattr(handler, "__call__", None)):
        if (
            inspect.iscoroutinefunction(candidate)
            or inspect.isasyncgenfunction(candidate)
            or inspect.isgeneratorfunction(candidate)
        ):
            raise ValueError(f"{name} must be a synchronous handler")
    try:
        # A wrapper can adapt the runtime arguments to a different application signature.
        inspect.signature(handler, follow_wrapped=False).bind(None, None, None)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{name} must accept three positional arguments (input, output, ctx)") from error


def _call_handler(handler, event, output, ctx):
    result = handler(event, output, ctx)
    if result is None:
        return
    # A synchronous wrapper can hide a coroutine or generator function from registration checks.
    if inspect.iscoroutine(result):
        result.close()
    elif not (inspect.isawaitable(result) or inspect.isasyncgen(result) or inspect.isgenerator(result)):
        return
    raise TypeError("Flow handlers must complete synchronously and cannot return awaitables or generators")


def _classify_callable(fn, *, mode=None):
    """Return the normalized process function and its row or batch function type."""
    if mode not in (None, "row", "batch"):
        raise ValueError(f"mode must be 'row' or 'batch', got {mode!r}")
    function_type = {"row": _ROW, "batch": _BATCH}.get(mode)

    if isinstance(fn, type):
        if hasattr(fn, "on_message"):
            inferred_type = _ROW
        elif hasattr(fn, "on_messages"):
            inferred_type = _BATCH
        else:
            raise ValueError(f"Class {fn.__name__} must have on_message or on_messages method")
        return fn(), function_type or inferred_type

    inferred_type = None
    if isinstance(fn, (RowFunction, BatchFunction)):
        inferred_type = _ROW if isinstance(fn, RowFunction) else _BATCH
    elif mode is not None or not callable(fn):
        if hasattr(fn, "on_message"):
            inferred_type = _ROW
        elif hasattr(fn, "on_messages"):
            inferred_type = _BATCH

    if inferred_type is None:
        _validate_handler(fn, "Handler")
        if function_type is None:
            signature = inspect.signature(fn)
            first_parameter = next(iter(signature.parameters), None)
            function_type = _BATCH if first_parameter == "messages" else _ROW
        adapter = _FunctionBatchAdapter if function_type == _BATCH else _FunctionRowAdapter
        return adapter(fn), function_type

    return fn, function_type or inferred_type


# ---------- Computation ----------


class Computation:
    """Basic building block of Flow Pipeline - a vertex in the execution graph."""

    def __init__(
        self,
        computation_id: str,
        process_function: Any = None,
        function_type: Optional[str] = None,
    ):
        if process_function is None:
            raise ValueError(
                "Computation requires a process function; " "creating a computation without one is not supported"
            )

        self.computation_id = computation_id

        if function_type is None:
            self.process_function, self.function_type = _classify_callable(process_function)
        else:
            if function_type not in (_ROW, _BATCH):
                raise ValueError(f"function_type must be {_ROW!r} or {_BATCH!r}, got {function_type!r}")
            self.process_function = process_function
            self.function_type = function_type

        if self.function_type == _ROW:
            required, optional = "on_message", ("on_timer", "on_visit")
        else:
            required, optional = "on_messages", ("on_timers", "on_visits")
        _validate_handler(getattr(self.process_function, required, None), required)
        for name in optional:
            handler = getattr(self.process_function, name, None)
            if handler is not None:
                _validate_handler(handler, name)

    @property
    def computation_type(self) -> str:
        return _TRANSFORM

    @property
    def is_source(self) -> bool:
        return False

    @final
    def do_process(self, request_ctx: "RequestContext") -> "ResponseContext":
        """Run the registered process function and return its SDK response.

        Tests may call this method directly. Implement a row or batch process
        function to customize processing; hosts need not call this method.
        """
        from .context import DefaultRuntimeContext, ResponseContext

        root_collector = self._process(request_ctx, DefaultRuntimeContext)
        filtered = [r for r in root_collector.collect_results() if r.messages or r.timers]
        for result in filtered:
            if not result.parent_ids:
                raise ValueError("Parent ids are empty")

        return ResponseContext(
            job_id=request_ctx.job_id,
            request_id=request_ctx.request_id,
            transform_results=filtered,
            internal_states=request_ctx.internal_states,
            external_states=request_ctx.external_states,
        )

    def _process(self, request_ctx, runtime_type):
        job = request_ctx.job
        runtime_ctx = runtime_type(
            internal_state_names=job.internal_state_names,
            stream_specs=request_ctx.stream_specs,
            internal_states=request_ctx.internal_states,
            external_states=request_ctx.external_states,
            watermarks=request_ctx.watermarks,
            system_watermarks=getattr(request_ctx, "system_watermarks", {}),
            min_watermark=request_ctx.min_watermark,
            min_input_watermark=job.min_input_watermark(request_ctx.watermarks),
            computation_parameters=job.static_parameters,
            computation_dynamic_parameters=job.dynamic_parameters,
            key_schema=job.group_by_schema,
            joined_external_states=getattr(request_ctx, "joined_external_states", {}),
            joiner_state_names=job.joiner_state_names,
            resources=getattr(request_ctx, "resources", {}),
            http_client=getattr(request_ctx, "http_client", None),
            https_client=getattr(request_ctx, "https_client", None),
        )
        visits = getattr(request_ctx, "visits", [])
        root_collector = runtime_ctx._create_root_collector(chain(request_ctx.messages, request_ctx.timers, visits))

        self._do_process_messages(
            request_ctx.messages,
            request_ctx.timers,
            visits,
            root_collector,
            runtime_ctx,
        )

        return root_collector

    def _do_process_messages(
        self,
        messages: List[ExtendedMessage],
        timers: List[Timer],
        visits: List[Visit],
        root_collector: RootCollector,
        ctx: Any,
    ):
        if self.function_type == _ROW:
            for message in messages:
                _call_handler(
                    self.process_function.on_message,
                    message,
                    root_collector.set_parent_ids(message.message_id),
                    ctx,
                )
            if timers and (on_timer := getattr(self.process_function, "on_timer", None)) is not None:
                for timer in timers:
                    _call_handler(on_timer, timer, root_collector.set_parent_ids(timer.message_id), ctx)
            if visits and (on_visit := getattr(self.process_function, "on_visit", None)) is not None:
                for visit in visits:
                    _call_handler(on_visit, visit, root_collector.set_parent_ids(visit.message_id), ctx)
        elif self.function_type == _BATCH:
            if messages:
                parent_ids = [m.message_id for m in messages]
                _call_handler(
                    self.process_function.on_messages,
                    messages,
                    root_collector.set_parent_ids(parent_ids),
                    ctx,
                )
            if timers and (on_timers := getattr(self.process_function, "on_timers", None)) is not None:
                timer_parent_ids = [t.message_id for t in timers]
                _call_handler(
                    on_timers,
                    timers,
                    root_collector.set_parent_ids(timer_parent_ids),
                    ctx,
                )
            if visits and (on_visits := getattr(self.process_function, "on_visits", None)) is not None:
                visit_parent_ids = [v.message_id for v in visits]
                _call_handler(
                    on_visits,
                    visits,
                    root_collector.set_parent_ids(visit_parent_ids),
                    ctx,
                )

    def to_dict(self) -> dict:
        return {
            "computation_id": self.computation_id,
            "computation_type": self.computation_type,
            "supported_state_formats": ["simple_row", "proto"],
        }


class SourceComputation(Computation):
    """Source computation.

    A source computation consumes input messages and produces output messages.
    Like any :class:`Computation`, it requires a process function at
    construction time (enforced by the base class).
    """

    @property
    def computation_type(self) -> str:
        return _SOURCE

    @property
    def is_source(self) -> bool:
        return True
