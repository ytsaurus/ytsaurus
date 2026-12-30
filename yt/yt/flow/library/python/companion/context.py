"""
Context classes: PipelineContext, RuntimeContext, DefaultRuntimeContext,
StateAccessor, ResponseContext, RequestContext.
"""

import copy
import logging
import os
from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set, final

from google.protobuf.message import DecodeError, EncodeError, Message as ProtoMessage
from yt.yson import YsonBoolean, YsonEntity

from .computation import RootCollector, TransformResult
from .row import (
    ExtendedMessage,
    MessageBuilder,
    Payload,
    PayloadBuilder,
    TableSchema,
    Timer,
    Visit,
    EMPTY_SCHEMA,
    _checked_integer,
)
from .state import (
    ExternalState,
    EXTERNAL_STATE_RESET,
    ProtoExternalState,
    StateFormat,
    State,
    StatesHolder,
)
from .stream import FlowStream, FlowStreamsContext, StreamSpecs
from .wire_protocol import (
    MAX_ANY_VALUE_LENGTH,
    MAX_COMPOSITE_VALUE_LENGTH,
    MAX_STRING_VALUE_LENGTH,
    ColumnValueType,
    UnversionedRow,
    UnversionedValue,
    normalize_double,
)

if TYPE_CHECKING:
    from .http_client import HttpClient

log = logging.getLogger(__name__)

_STRING_LIKE_LIMITS = {
    ColumnValueType.STRING: MAX_STRING_VALUE_LENGTH,
    ColumnValueType.ANY: MAX_ANY_VALUE_LENGTH,
    ColumnValueType.COMPOSITE: MAX_COMPOSITE_VALUE_LENGTH,
}


def _validate_external_state_name(name: str) -> None:
    """Validate an external state name.

    External state names must mirror the keys used in ``external_state_managers``
    of the pipeline spec: absolute paths starting with ``/``, non-empty, not
    ending with ``/``, not equal to ``/`` and without two adjacent ``/``.
    """
    if not isinstance(name, str):
        raise TypeError(f"External state name must be a str, got {type(name).__name__}")
    if not name:
        raise ValueError("External state name is empty")
    if name == "/":
        raise ValueError(f"External state name is root: {name!r}")
    if not name.startswith("/"):
        raise ValueError(f"External state name does not start with '/': {name!r}")
    if name.endswith("/"):
        raise ValueError(f"External state name ends with '/': {name!r}")
    pos = name.find("//")
    if pos != -1:
        raise ValueError(f"External state name contains two adjacent '/' at position {pos}: {name!r}")


def _is_proto_message_class(value) -> bool:
    """Whether |value| is a concrete protobuf message class; the base Message has no descriptor."""
    return isinstance(value, type) and issubclass(value, ProtoMessage) and value.DESCRIPTOR is not None


def _validated_proto_declarations(states) -> Dict[str, type]:
    """Copy the state name to protobuf message class map, validating every entry."""
    states = dict(states or {})
    for name, proto_class in states.items():
        _validate_external_state_name(name)
        if not _is_proto_message_class(proto_class):
            raise TypeError(f"External state {name} requires a protobuf message class")
    return states


# ---------- State Accessors ----------


class ReadOnlyStateError(RuntimeError):
    """Raised when code tries to write through a read-only state accessor."""


class StateAccessor:
    """Generic internal state accessor.

    The value returned by ``get()`` is live: for a given key it is decoded once per request, every
    accessor for that key returns the same object, and the changes made to that object in place
    are written back at the end of the request without a ``set()`` call.  A value that re-encodes
    to the bytes it arrived with is not sent back, the default of ``get_or_default()`` included.
    ``read_only()`` returns the untracked view.
    """

    def __init__(self, key: Payload, states_holder: StatesHolder, read_only: bool = False):
        self._key = key
        self._states_holder = states_holder
        self._read_only = read_only

    def set(self, value: Any) -> None:
        """Store |value| under the accessor's key.

        The stored object stays live: the changes made to it in place afterwards are written back
        as well.  A value that encodes to no bytes is no value and removes the state.
        """
        self._store(self._entry(value))

    def clear(self) -> None:
        """Remove the state stored under the accessor's key."""
        # A fresh entry per key: a State memoizes the value handed out, and one shared across
        # keys would let them share that memo.
        self._store(State(reset=True))

    def get_or_default(self, default: Any) -> Any:
        """Value stored under the accessor's key, or |default|.

        The default is attached to the key, not written: it can be changed in place right away,
        and it becomes the state value only once it is changed.  A ``None`` default carries no
        value and is not attached, and neither is the default of an accessor that cannot write.
        """
        state = self._get_state()
        if state is not None:
            return self._read(state)
        default = self._default_value(default)
        if default is not None and self._is_writable():
            self._attach(default)
        return default

    def read_only(self) -> "StateAccessor":
        """Read-only view of this accessor.

        It returns the same object, but reading through it does not track the state for changes,
        ``get_or_default()`` does not create the state, and ``set()`` and ``clear()`` raise
        :class:`ReadOnlyStateError`.

        The value is shared, not a copy: a change made through this view still reaches the state
        when a writable accessor read the same key earlier in the request.
        """
        if self._read_only:
            return self
        view = copy.copy(self)
        view._read_only = True
        return view

    def _get_row_key(self):
        return self._key.row if self._key is not None else None

    def _get_state(self) -> Optional[State]:
        """State entry stored under the accessor's key, or None when there is no value."""
        key = self._get_row_key()
        if key is None:
            return None
        state = self._states_holder.get(key)
        if state is None or state.reset or state.state is None:
            return None
        return state

    def _is_writable(self) -> bool:
        """Whether a value can be stored: a read-only view and a keyless accessor never store."""
        return not self._read_only and self._get_row_key() is not None

    def _read(self, state: State) -> Any:
        """Value of |state|, tracked for changes unless this accessor is read-only."""
        if self._read_only:
            return state.get_value(self._codec(), self._decode)
        return state.get_mutable_value(self._codec(), self._decode, self._encode)

    def _read_state(self) -> Any:
        """Value stored under the accessor's key, or None when the state is absent."""
        state = self._get_state()
        return self._read(state) if state is not None else None

    def _store(self, state: State) -> None:
        if self._read_only:
            raise ReadOnlyStateError(f"Internal state is read-only (StateName: {self._states_holder.name})")
        self._states_holder.set(self._get_row_key(), state)

    def _attach(self, value: Any) -> None:
        """Put |value| under the accessor's key as an unmodified state.

        The bytes are encoded right away and serve as the baseline the end-of-batch sweep
        compares against: an untouched value produces no write, one changed in place does.
        """
        self._states_holder.load(self._get_row_key(), self._entry(value))

    def _entry(self, value: Any) -> State:
        """State entry holding |value| together with the encoder that turns it back into bytes."""
        return State(state=self._encode(value), value=value, codec=self._codec(), encode=self._encode)

    def _default_value(self, default: Any) -> Any:
        """Value to attach when the state is absent, resolved only then."""
        return default

    def _codec(self) -> Any:
        """Identity of this accessor's encoding, telling whose value a state memoized."""
        return type(self)

    def _decode(self, data: bytes) -> Any:
        raise NotImplementedError

    def _encode(self, value: Any) -> bytes:
        raise NotImplementedError


class RawStateAccessor(StateAccessor):
    """State accessor for raw bytes.

    ``bytes`` is immutable, so a raw state cannot be changed in place; it is written by ``set()``.
    """

    def get(self) -> Optional[bytes]:
        """Bytes stored under the accessor's key."""
        return self._read_state()

    def get_or_default(self, default: bytes) -> bytes:
        """Bytes stored under the accessor's key, or |default|; the default is attached as in
        :meth:`StateAccessor.get_or_default`.  It cannot be changed in place, so it becomes the
        state value only through a later ``set()``.
        """
        return super().get_or_default(default)

    def _read(self, state: State) -> Optional[bytes]:
        # Immutable bytes have nothing to track: a read never marks the state modified.
        return state.get_value(self._codec(), self._decode)

    @staticmethod
    def _decode(data: bytes) -> bytes:
        return data

    @staticmethod
    def _encode(value: bytes) -> bytes:
        return value


class YsonStateAccessor(StateAccessor):
    """State accessor for YSON-encoded dict values.

    A decoded value is mutable, so the changes made to it in place are written back; see
    :class:`StateAccessor`.  A ``bytes`` value handed to ``set()`` is taken as already
    YSON-encoded.
    """

    def get(self) -> Optional[Any]:
        """YSON-decoded value stored under the accessor's key."""
        return self._read_state()

    def _entry(self, value: Any) -> State:
        """Entry for |value|; a ``bytes`` value is taken as already YSON-encoded, and carries no
        encoder: there is nothing to change in place in it.
        """
        if isinstance(value, bytes):
            return State(state=value)
        return super()._entry(value)

    @staticmethod
    def _decode(data: bytes) -> Any:
        import yt.yson as yson

        return yson.loads(data)

    @staticmethod
    def _encode(value: Any) -> bytes:
        import yt.yson as yson

        return yson.dumps(value)


class ProtoStateAccessor(StateAccessor):
    """State accessor for protobuf message values.

    A message is mutable, so the changes made to it in place are written back; see
    :class:`StateAccessor`.
    """

    def __init__(self, key: Payload, states_holder: StatesHolder, proto_class, read_only: bool = False):
        super().__init__(key, states_holder, read_only)
        self._proto_class = proto_class

    def get(self):
        """Protobuf message stored under the accessor's key."""
        return self._read_state()

    def get_or_default(self, default=None):
        """Value stored under the accessor's key, |default|, or an empty message of the state's
        proto class; the default is attached as in :meth:`StateAccessor.get_or_default`.
        """
        return super().get_or_default(default)

    def _default_value(self, default):
        return default if default is not None else self._proto_class()

    def _codec(self):
        # Two accessors share a memoized message only when they decode the same proto class.
        return type(self), self._proto_class

    def _decode(self, data: bytes):
        message = self._proto_class()
        message.ParseFromString(data)
        return message

    @staticmethod
    def _encode(value) -> bytes:
        return value.SerializeToString()


class _TimestampedStateAccessor(ABC):
    @abstractmethod
    def get_timestamp(self) -> int: ...

    @abstractmethod
    def set_timestamp(self, seconds: int) -> None: ...

    @final
    def advance_timestamp(self, seconds: int) -> None:
        """Write Unix seconds only if they exceed the current timestamp."""
        if seconds > self.get_timestamp():
            self.set_timestamp(seconds)


class ExternalStateAccessor(Payload, _TimestampedStateAccessor):
    """Accessor for external state that behaves as a Payload.

    Returned by ``ctx.external_state(name, message)``.  You can read
    column values directly (``state.get("count")``, ``state["count"]``,
    ``state.to_builder()``) and persist changes with ``state.update(fields)``,
    ``state.set(payload)`` or ``state.clear()``.
    """

    def __init__(self, states_holder: StatesHolder, key: Payload):
        if states_holder.state_format != StateFormat.SIMPLE_ROW:
            raise ValueError(f"External state {states_holder.name} is not in the row format")
        self._states_holder = states_holder
        self._row_key = states_holder._row_key(key.row) if key is not None else None

    @property
    def row(self) -> UnversionedRow:
        return self._resolve().row

    @property
    def schema(self) -> TableSchema:
        return self._resolve().schema

    @cached_property
    def _empty_payload(self) -> Payload:
        return PayloadBuilder(self._states_holder.state_schema or EMPTY_SCHEMA).finish()

    def _resolve(self) -> Payload:
        if self._row_key is not None:
            state = self._states_holder._get_by_row_key(self._row_key)
            if state is not None and not state.reset and state.state is not None:
                return state.state
        return self._empty_payload

    def get(self, column_name: str, value_type: type = None) -> Any:
        return self._resolve().get(column_name, value_type)

    def get_by_id(self, column_id: int, value_type: type = None) -> Any:
        return self._resolve().get_by_id(column_id, value_type)

    def __getitem__(self, column_name: str) -> Any:
        return self._resolve()[column_name]

    def __contains__(self, column_name: str) -> bool:
        return column_name in self._resolve()

    def keys(self) -> list:
        return self._resolve().keys()

    def to_dict(self) -> dict:
        return self._resolve().to_dict()

    def to_builder(self) -> PayloadBuilder:
        return self._resolve().to_builder()

    def __repr__(self):
        return repr(self._resolve())

    def _snapshot(self) -> Payload:
        return self._resolve()

    def get_timestamp(self) -> int:
        """Read the configured column in Unix seconds, or zero for an absent value."""
        timestamp = self._states_holder.require_timestamp()
        return timestamp.decode(self._resolve().get(timestamp.column))

    def set_timestamp(self, seconds: int) -> None:
        """Write Unix seconds to the configured column. Zero clears only that column."""
        self._validate_writable()
        timestamp = self._states_holder.require_timestamp()
        value = timestamp.encode(seconds)
        row = self._resolve()
        index = row.schema.find_column(timestamp.column)
        if index is None:
            raise ValueError(f"State timestamp column not found: {timestamp.column}")
        kind = row.schema.get_column_type(index)
        if kind not in (ColumnValueType.INT64, ColumnValueType.UINT64):
            raise ValueError(f"Expected an integer state timestamp column: {timestamp.column}")
        if value >= 1 << (63 if kind == ColumnValueType.INT64 else 64):
            raise OverflowError(f"State timestamp out of range for {timestamp.column}")
        updated = row.to_builder().set(timestamp.column, None if seconds == 0 else value).finish()
        self.set(updated)

    def update(self, fields: Optional[Mapping[str, Any]] = None, /, **kwargs: Any) -> None:
        """Write the supplied columns together, preserving the other columns.

        Pass a mapping, keyword arguments, or both. Keyword arguments take precedence.
        """
        self._validate_writable()
        updates = dict(fields) if fields is not None else {}
        updates.update(kwargs)
        if not updates:
            return
        builder = self._resolve().to_builder()
        values = builder.values
        for column, value in updates.items():
            index = builder.schema.find_column(column)
            if index is None:
                raise ValueError(f"Column not found: {column}")
            kind = builder.schema.get_column_type(index)
            if value is not None and kind in (ColumnValueType.INT64, ColumnValueType.UINT64):
                if isinstance(value, (bool, YsonBoolean)) or not isinstance(value, int):
                    raise TypeError(f"External state column {column!r} requires an integer value")
                value = _checked_integer(value, kind, column)
            builder.set(column, value)
            entry = values[index]
            kind = entry.type
            if kind == ColumnValueType.DOUBLE:
                entry.value = normalize_double(entry.value)
            elif kind == ColumnValueType.BOOLEAN:
                if isinstance(value, YsonEntity):
                    builder.set(column, None)
                elif isinstance(value, (bool, YsonBoolean)):
                    entry.value = bool(value)
                else:
                    raise TypeError(f"External state column {column!r} requires a boolean value")
            elif kind.is_string_like_type():
                data = entry.value
                if not isinstance(data, bytes):
                    data = data.encode("utf-8")
                    if not isinstance(data, bytes):
                        data = bytes(memoryview(data).cast("B"))
                if len(data) > _STRING_LIKE_LIMITS[kind]:
                    raise ValueError(f"Unsupported {kind.name} data length {len(data)} for {column}")
                entry.value = data
        self.set(builder.finish())

    def set(self, value: Payload):
        self._validate_writable()
        if isinstance(value, Payload):
            value = value._snapshot()
        self._write_state(ExternalState(reset=False, state=value))

    def clear(self):
        self._validate_writable()
        self._write_state(EXTERNAL_STATE_RESET)

    def _write_state(self, value: ExternalState):
        if self._row_key is None:
            raise AttributeError("Cannot write external state without a key")
        # Send back the same key that selected the state, even if the input row changed.
        key = UnversionedRow([UnversionedValue(*part) for part in self._row_key])
        self._states_holder._set_by_row_key(self._row_key, key, value)

    def _validate_writable(self):
        pass


class ReadOnlyExternalStateError(RuntimeError):
    """Raised when code tries to mutate a joined external state."""


class ReadOnlyExternalStateAccessor(ExternalStateAccessor):
    """Read-only accessor for external state joined from another computation.

    Returned by ``ctx.joined_external_state(name, message)``.  Reads behave
    exactly like :class:`ExternalStateAccessor`. Write methods raise
    :class:`ReadOnlyExternalStateError`.
    """

    def _validate_writable(self):
        raise ReadOnlyExternalStateError("joined external state is read-only; joiners never write back")


class ProtoExternalStateAccessor(_TimestampedStateAccessor):
    """External protobuf state with explicit snapshot writes through set().

    get() returns an independent message or None. Editing it has no effect until set().
    Within the batch, get() sees the last snapshot passed to set(), even an empty one.
    """

    def __init__(self, states_holder: StatesHolder, key: Payload, proto_class, *, read_only: bool = False):
        if states_holder.state_format != StateFormat.PROTO:
            raise ValueError(f"External state {states_holder.name} is not in the proto format")
        if not _is_proto_message_class(proto_class):
            raise TypeError("proto_class must be a protobuf message class")
        registered_type = proto_class.DESCRIPTOR.full_name
        if states_holder.proto_type != registered_type:
            raise ValueError(
                f"Proto type mismatch for external state {states_holder.name}: "
                f"expected {states_holder.proto_type}, got {registered_type}"
            )
        if key is None:
            raise ValueError(f"External state {states_holder.name} requires a key")
        self._states_holder = states_holder
        self._row_key = key.row
        self._proto_class = proto_class
        self._read_only = read_only

    def get(self):
        """Return an independent message, or None for missing/reset state."""
        state = self._states_holder.get(self._row_key)
        if state is None or state.reset or state.state is None:
            return None
        message = self._proto_class()
        try:
            message.ParseFromString(state.state)
        except DecodeError as error:
            raise ValueError(f"Failed to parse external state {self._states_holder.name}") from error
        if not message.IsInitialized():
            raise ValueError(f"Uninitialized protobuf in external state {self._states_holder.name}")
        return message

    def get_or_default(self):
        """Return a message snapshot, or a fresh empty message without creating a state."""
        message = self.get()
        return message if message is not None else self._proto_class()

    def _timestamp_field(self):
        timestamp = self._states_holder.require_timestamp()
        field = self._proto_class.DESCRIPTOR.fields_by_number.get(timestamp.proto_field_number)
        if (
            field is None
            or (field.is_repeated if hasattr(field, "is_repeated") else field.label == field.LABEL_REPEATED)
            or field.cpp_type
            not in (field.CPPTYPE_INT32, field.CPPTYPE_UINT32, field.CPPTYPE_INT64, field.CPPTYPE_UINT64)
        ):
            raise ValueError(f"Expected an integer timestamp field for {timestamp.column}")
        return timestamp, field

    def get_timestamp(self) -> int:
        """Read the configured profile field in Unix seconds, or zero if absent."""
        timestamp, field = self._timestamp_field()
        message = self.get()
        if message is None or (field.has_default_value and not message.HasField(field.name)):
            return 0
        return timestamp.decode(getattr(message, field.name))

    def set_timestamp(self, seconds: int) -> None:
        """Write Unix seconds to the configured field. Zero clears only that field."""
        self._validate_writable()
        timestamp, field = self._timestamp_field()
        value = timestamp.encode(seconds)
        message = self.get_or_default()
        if seconds == 0:
            message.ClearField(field.name)
        else:
            setattr(message, field.name, value)
        self.set(message)

    def set(self, value):
        """Replace all mapped profile fields with a snapshot of value.

        The worker applies the last operation in the batch. An empty or key-only
        message never creates a row. It deletes an existing row if the profile
        covers the table, or clears just the mapped fields otherwise.
        """
        self._validate_writable()
        if not isinstance(value, self._proto_class):
            raise TypeError(
                f"External state {self._states_holder.name} expects {self._proto_class.DESCRIPTOR.full_name}"
            )
        # Serialize before touching the holder so failed writes preserve the previous value.
        try:
            payload = value.SerializeToString()
        except EncodeError as error:
            raise ValueError(f"Failed to serialize external state {self._states_holder.name}: {error}") from error
        self._states_holder.set(self._row_key, ProtoExternalState(state=payload))

    def clear(self):
        """Delete the entire profile row, including unmapped columns."""
        self._validate_writable()
        self._states_holder.set(self._row_key, ProtoExternalState(reset=True))

    def _validate_writable(self):
        if self._read_only:
            raise ReadOnlyExternalStateError("joined external state is read-only; joiners never write back")


# ---------- RuntimeContext ----------


class DefaultRuntimeContext:
    """Default implementation of RuntimeContext."""

    def __init__(
        self,
        internal_state_names: Set[str],
        stream_specs: StreamSpecs,
        internal_states: Dict[str, StatesHolder],
        external_states: Dict[str, StatesHolder],
        watermarks: Dict[str, int],
        min_watermark: int,
        computation_parameters: Dict[str, Any],
        computation_dynamic_parameters: Dict[str, Any],
        key_schema: Optional[TableSchema] = None,
        joined_external_states: Optional[Dict[str, StatesHolder]] = None,
        joiner_state_names: Optional[Set[str]] = None,
        resources: Optional[Dict[str, Any]] = None,
        http_client: Optional["HttpClient"] = None,
        https_client: Optional["HttpClient"] = None,
        system_watermarks: Optional[Dict[str, int]] = None,
        min_input_watermark: Optional[int] = None,
    ):
        self._internal_state_names = internal_state_names
        self._stream_specs = stream_specs
        self._internal_states = internal_states
        self._external_states = external_states
        self._watermarks = watermarks
        self._system_watermarks = system_watermarks or {}
        self._min_reported_watermark = min_watermark
        self._min_input_watermark = (
            min(watermarks.values(), default=0) if min_input_watermark is None else min_input_watermark
        )
        self._computation_parameters = computation_parameters
        self._computation_dynamic_parameters = computation_dynamic_parameters
        self._key_schema = key_schema or EMPTY_SCHEMA
        self._joined_external_states = joined_external_states or {}
        self._joiner_state_names = joiner_state_names or set()
        self._resources = resources or {}
        self._http_client = http_client
        self._https_client = https_client

    # --- Pythonic shorthand API ---

    def state(self, name: str, message_or_timer) -> YsonStateAccessor:
        """Shorthand for YSON state accessor: ctx.state("name", message)."""
        key = message_or_timer.key if hasattr(message_or_timer, "key") else None
        return YsonStateAccessor(key, self._get_or_create_state_holder(name))

    def raw_state(self, name: str, message_or_timer) -> RawStateAccessor:
        """Shorthand for raw bytes state accessor."""
        key = message_or_timer.key if hasattr(message_or_timer, "key") else None
        return RawStateAccessor(key, self._get_or_create_state_holder(name))

    def proto_state(self, name: str, message_or_timer, proto_class) -> ProtoStateAccessor:
        """Shorthand for protobuf state accessor."""
        key = message_or_timer.key if hasattr(message_or_timer, "key") else None
        return ProtoStateAccessor(key, self._get_or_create_state_holder(name), proto_class)

    def external_state(self, name: str, message_or_timer) -> ExternalStateAccessor:
        """Shorthand for external state accessor."""
        _validate_external_state_name(name)
        key = message_or_timer.key if hasattr(message_or_timer, "key") else None
        states_holder = self._external_states.get(name)
        if states_holder is None:
            raise ValueError(f"External state {name} not found")
        return ExternalStateAccessor(states_holder, key)

    def joined_external_state(self, name: str, message_or_timer) -> ReadOnlyExternalStateAccessor:
        """Shorthand for read-only joined external state accessor."""
        _validate_external_state_name(name)
        self._validate_joiner_state_name(name)
        key = message_or_timer.key if hasattr(message_or_timer, "key") else None
        states_holder = self._joined_external_states.get(name)
        if states_holder is None:
            raise ValueError(f"Joined external state {name} not found")
        return ReadOnlyExternalStateAccessor(states_holder, key)

    def proto_external_state(self, name: str, message_or_timer, proto_class) -> ProtoExternalStateAccessor:
        """Access a protobuf profile with explicit set()/clear() writes."""
        _validate_external_state_name(name)
        holder = self._external_states.get(name)
        if holder is None:
            raise ValueError(f"External state {name} not found")
        return ProtoExternalStateAccessor(holder, getattr(message_or_timer, "key", None), proto_class)

    def joined_proto_external_state(self, name: str, message_or_timer, proto_class) -> ProtoExternalStateAccessor:
        """Read a joined protobuf profile; returned messages are independent snapshots."""
        _validate_external_state_name(name)
        self._validate_joiner_state_name(name)
        holder = self._joined_external_states.get(name)
        if holder is None:
            raise ValueError(f"Joined external state {name} not found")
        return ProtoExternalStateAccessor(holder, getattr(message_or_timer, "key", None), proto_class, read_only=True)

    @property
    def parameters(self) -> Dict[str, Any]:
        """Computation parameters."""
        return self._computation_parameters

    @property
    def dynamic_parameters(self) -> Dict[str, Any]:
        """Computation dynamic parameters."""
        return self._computation_dynamic_parameters

    @property
    def min_watermark(self) -> int:
        """Alias for min_input_watermark."""
        return self.min_input_watermark

    @property
    def min_input_watermark(self) -> int:
        """Minimum event watermark across input_stream_ids in the job spec.

        A missing input watermark counts as 0, and an empty input stream list gives 2**64 - 1.
        If job info omits input_stream_ids, take the minimum of the last reported value for each
        stream, or 0 if none were reported.
        """
        return self._min_input_watermark

    @property
    def min_reported_watermark(self) -> int:
        """Legacy minimum across all event watermarks reported for the batch.

        The companion caps this value at 2**63 - 1 and uses that value when no watermarks
        are reported. The test harness uses the minimum supplied value, or 0 if there is none.
        """
        return self._min_reported_watermark

    def watermark(self, stream_id: str) -> Optional[int]:
        """Event watermark for a specific stream."""
        return self._watermarks.get(stream_id)

    def system_watermark(self, stream_id: str) -> Optional[int]:
        """System watermark for a specific stream."""
        return self._system_watermarks.get(stream_id)

    _message_builder_type = MessageBuilder

    def _create_root_collector(self, request_events):
        return RootCollector(self.message_builder, request_events=request_events)

    def message_builder(self, stream_id: str) -> MessageBuilder:
        """Create a MessageBuilder for the given stream."""
        stream = self._stream_specs.get_stream(stream_id)
        if stream is None:
            raise ValueError(f"Unknown streamId: {stream_id}")
        return self._message_builder_type(stream_id, stream.schema)

    @property
    def stream_specs(self) -> StreamSpecs:
        """Access stream specs."""
        return self._stream_specs

    def get_resource(self, alias: str):
        """Companion-hosted resource by the alias from the computation's
        ``required_resource_ids`` entry (the resource id when no alias is set).

        Read it here on every call: the instance is served per batch, and one
        cached across batches keeps being used after the worker retired it and
        its unload hook ran.
        """
        resource = self._resources.get(alias)
        if resource is None:
            raise ValueError(
                f"Companion resource is not available in this process; companion-hosted "
                f"resources must be listed in the computation's required_resource_ids "
                f"(Alias: {alias})"
            )
        return resource

    @property
    def http_client(self) -> "HttpClient":
        """Companion-hosted plain HTTP client, shared by every serving thread.

        Mirrors the C++ ``GetHttpClient()``: built once per process from the
        companion config's ``http_client_config`` block.
        """
        return self._require_http_client(self._http_client, "http_client")

    @property
    def https_client(self) -> "HttpClient":
        """Companion-hosted HTTPS client, shared by every serving thread.

        Mirrors the C++ ``GetHttpsClient()``: built once per process from the
        companion config's ``https_client_config`` block.
        """
        return self._require_http_client(self._https_client, "https_client")

    @staticmethod
    def _require_http_client(client: Optional["HttpClient"], name: str) -> "HttpClient":
        if client is None:
            raise ValueError(
                f"{name} is not available in this runtime context; " f"it is provided by the companion server"
            )
        return client

    def _get_or_create_state_holder(self, state_name: str) -> StatesHolder:
        self._validate_internal_state_name(state_name)
        states_holder = self._internal_states.get(state_name)
        if states_holder is None:
            log.debug("Creating new state for name: %s", state_name)
            states_holder = StatesHolder(state_name, self._key_schema, None)
            self._internal_states[state_name] = states_holder
        return states_holder

    def _validate_internal_state_name(self, state_name: str):
        if state_name not in self._internal_state_names:
            raise ValueError(
                f"State must be configured at computation static spec parameters (StateName: {state_name})"
            )

    def _validate_joiner_state_name(self, state_name: str):
        if state_name not in self._joiner_state_names:
            raise ValueError(
                f"Joined external state must be configured at computation static spec "
                f"external_state_joiners (StateName: {state_name})"
            )


# ---------- RequestContext ----------


@dataclass
class RequestContext:
    """Full context for processing a request."""

    job_id: str = ""
    request_id: str = ""
    computation_id: str = ""
    messages: List[ExtendedMessage] = field(default_factory=list)
    timers: List[Timer] = field(default_factory=list)
    visits: List[Visit] = field(default_factory=list)
    stream_specs: Optional[StreamSpecs] = None
    internal_states: Dict[str, StatesHolder] = field(default_factory=dict)
    external_states: Dict[str, StatesHolder] = field(default_factory=dict)
    joined_external_states: Dict[str, StatesHolder] = field(default_factory=dict)
    watermarks: Dict[str, int] = field(default_factory=dict)
    system_watermarks: Dict[str, int] = field(default_factory=dict)
    # Aggregate of all reported event watermarks, exposed as min_reported_watermark in callbacks.
    min_watermark: int = 0
    job: Any = None
    stream_specs_override: Optional[StreamSpecs] = None
    resources: Dict[str, Any] = field(default_factory=dict)
    http_client: Optional["HttpClient"] = None
    https_client: Optional["HttpClient"] = None


# ---------- ResponseContext ----------


@dataclass
class ResponseContext:
    """Response context with transform results and states."""

    job_id: str = ""
    request_id: str = ""
    transform_results: List[TransformResult] = field(default_factory=list)
    internal_states: Dict[str, StatesHolder] = field(default_factory=dict)
    external_states: Dict[str, StatesHolder] = field(default_factory=dict)


# ---------- PipelineContext ----------


class PipelineContext:
    """Central registry for all Computation and FlowStream instances within a pipeline."""

    _FROZEN_MSG = "PipelineContext is frozen; mutations after server start are not allowed"

    def __init__(self):
        self._computations: Dict[str, Any] = {}
        self._streams_context = FlowStreamsContext()
        self._resource_factories: Dict[str, Any] = {}
        self._proto_external_states: Dict[str, Dict[str, type]] = {}
        self._joined_proto_external_states: Dict[str, Dict[str, type]] = {}
        self._frozen = False

    def register_computation(self, computation, *, proto_external_states=None, joined_proto_external_states=None):
        if self._frozen:
            raise RuntimeError(self._FROZEN_MSG)
        if computation.computation_id in self._computations:
            raise ValueError(f"Computation {computation.computation_id} already exists")
        managers = _validated_proto_declarations(proto_external_states)
        joiners = _validated_proto_declarations(joined_proto_external_states)
        self._computations[computation.computation_id] = computation
        if managers:
            self._proto_external_states[computation.computation_id] = managers
        if joiners:
            self._joined_proto_external_states[computation.computation_id] = joiners

    def register_resource_class(self, resource_class_name: str, factory):
        """Register a companion resource class by the name the pipeline spec
        uses under the ``companion_resource_class`` parameter; ``factory`` is
        called without arguments to build a fresh instance per init.
        """
        if self._frozen:
            raise RuntimeError(self._FROZEN_MSG)
        if resource_class_name in self._resource_factories:
            raise ValueError(f"Resource class {resource_class_name} already exists")
        self._resource_factories[resource_class_name] = factory

    def register_stream(self, stream: FlowStream):
        if self._frozen:
            raise RuntimeError(self._FROZEN_MSG)
        if self._streams_context.get_stream(stream.stream_id) is not None:
            raise ValueError(f"Stream {stream.stream_id} already exists")
        self._streams_context.add_stream(stream.stream_id, stream)

    def _freeze(self) -> None:
        """Mark this context as read-only.

        Intended to be called by ``GrpcServerExecution.start()`` to prevent
        accidental mutation of the pipeline configuration after the server
        has begun serving requests.
        """
        self._frozen = True

    def get_computation(self, computation_id: str):
        return self._computations.get(computation_id)

    def get_proto_external_states(self) -> Dict[str, Dict[str, type]]:
        """Return profile manager declarations by computation id and state name."""
        return {cid: dict(states) for cid, states in self._proto_external_states.items()}

    def get_joined_proto_external_states(self) -> Dict[str, Dict[str, type]]:
        """Return profile joiner declarations by computation id and state name."""
        return {cid: dict(states) for cid, states in self._joined_proto_external_states.items()}

    def get_stream_context(self) -> FlowStreamsContext:
        return self._streams_context

    def get_resource_factories(self) -> Dict[str, Any]:
        return self._resource_factories

    def to_dict(self) -> dict:
        computations = {}
        for cid, comp in self._computations.items():
            computations[cid] = comp.to_dict()
        # PID of the worker interpreter serving this CompanionInfo call. With the
        # pre-fork supervisor each worker is a distinct process; surfacing the PID lets
        # callers observe which worker handled the request and verify fan-out.
        return {"computations": computations, "pid": os.getpid()}
