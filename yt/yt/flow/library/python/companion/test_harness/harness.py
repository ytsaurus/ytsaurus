"""ComputationHarness — the core test harness for Flow pipeline unit tests."""

import uuid
from contextlib import contextmanager
from typing import Any, Dict, List, Mapping, Optional, Set

from ..computation import Computation, SourceComputation, _classify_callable
from ..context import RequestContext, _is_proto_message_class
from ..http_client import get_http_clients
from ..job import Job
from ..row import (
    ExtendedMessage,
    Payload,
    PayloadBuilder,
    TableSchema,
    Timer,
    Visit,
    EMPTY_SCHEMA,
)
from ..state import ExternalState, ProtoExternalState, State, StateFormat, StateTimestamp, StatesHolder
from ..stream import RawStream, StreamIdsMapping, StreamSpecs
from .response import ProcessResponse

# Swift-map hosting parameter permitting multi-parent output groups.
ALLOW_BATCHING_PARAMETER = "allow_batching_with_relaxed_guarantees"


def _patch_binary_values(payload: Payload, fields: dict):
    """Preserve legacy binary indexing for keyword-based test messages.

    ``Payload.__getitem__`` auto-decodes ``bytes`` to ``str`` for STRING
    columns.  This crashes for raw protobuf data that isn't valid UTF-8.
    We store such values as ``bytearray`` instead of ``bytes`` so the
    ``isinstance(value, bytes)`` check in ``__getitem__`` is False and
    the raw binary data is returned as-is.
    """
    for name, value in fields.items():
        if not isinstance(value, bytes):
            continue
        col_id = payload.schema.find_column(name)
        if col_id is None:
            continue
        uv = payload.row.values[col_id]
        if not uv.type.is_string_like_type():
            continue
        try:
            value.decode("utf-8")
        except UnicodeDecodeError:
            uv.value = bytearray(value)


class ComputationHarness:
    """Test harness for Flow pipeline business logic.

    ``external_state_timestamps`` and ``joined_external_state_timestamps`` bind state names
    to timestamp columns. For protobuf states, supply the mapped field number as well.

    Example::

        harness = ComputationHarness(
            word_count,
            streams={"words": schema(word="string")},
            key_schema=schema(word="string"),
            internal_states={"word-state"},
        )
        key = harness.build_key(word="hello")
        msg = harness.build_message("words", key=key, word="hello")
        result = harness.process([msg])
        assert result.internal_state("word-state", key)["count"] == 1
    """

    def __init__(
        self,
        function=None,
        *,
        streams: Dict[str, TableSchema],
        input_streams: Optional[List[str]] = None,
        key_schema: Optional[TableSchema] = None,
        internal_states: Optional[Set[str]] = None,
        external_states: Optional[Dict[str, TableSchema]] = None,
        joined_external_states: Optional[Dict[str, TableSchema]] = None,
        proto_external_states: Optional[Dict[str, type]] = None,
        joined_proto_external_states: Optional[Dict[str, type]] = None,
        external_state_timestamps: Optional[Dict[str, StateTimestamp]] = None,
        joined_external_state_timestamps: Optional[Dict[str, StateTimestamp]] = None,
        parameters: Optional[Dict[str, Any]] = None,
        resources: Optional[Dict[str, Any]] = None,
        source: bool = False,
        mode: Optional[str] = None,
        swift_map: bool = False,
        computation_id: str = "test",
    ):
        """Use ``mode="row"`` or ``mode="batch"`` to select how the handler receives inputs.

        With ``swift_map=True``, inputs must be messages and timers cannot be set.
        Each output group needs a parent. Set ``allow_batching_with_relaxed_guarantees`` to allow multiple parents.
        """
        self._computation_id = computation_id
        self._key_schema = key_schema or EMPTY_SCHEMA
        self._internal_state_names = internal_states or set()
        self._external_state_schemas = external_states or {}
        self._joined_external_state_schemas = joined_external_states or {}
        self._proto_external_states = proto_external_states or {}
        self._joined_proto_external_states = joined_proto_external_states or {}
        self._external_state_timestamps = external_state_timestamps or {}
        self._joined_external_state_timestamps = joined_external_state_timestamps or {}
        for schemas, messages, timestamps in (
            (self._external_state_schemas, self._proto_external_states, self._external_state_timestamps),
            (
                self._joined_external_state_schemas,
                self._joined_proto_external_states,
                self._joined_external_state_timestamps,
            ),
        ):
            unknown = timestamps.keys() - schemas.keys() - messages.keys()
            if unknown:
                raise ValueError(f"Timestamp configured for unknown external states: {sorted(unknown)}")
            if schemas.keys() & messages.keys():
                raise ValueError("An external state cannot have both row and proto formats")
            for name, proto_class in messages.items():
                if not _is_proto_message_class(proto_class):
                    raise TypeError(f"External state {name} requires a protobuf message class")
        self._parameters = parameters or {}
        # Companion-hosted resources by the alias the computation looks them up
        # under; stubs are fine, nothing here drives the resource lifecycle.
        self._resources = resources or {}
        # None omits input_stream_ids, so min_input_watermark uses every watermark supplied.
        if input_streams is not None:
            unknown = [stream_id for stream_id in input_streams if stream_id not in streams]
            if unknown:
                raise ValueError(f"Input streams {unknown} are not in streams")
        self._input_streams = input_streams
        self._swift_map = swift_map
        self._allow_batching = self._parameters.get(ALLOW_BATCHING_PARAMETER) is True

        # Build stream infrastructure.
        self._stream_schemas = streams
        mapping = StreamIdsMapping()
        stream_list = []
        for i, (stream_id, table_schema) in enumerate(streams.items()):
            mapping.add_mapping(stream_id, i)
            stream_list.append(RawStream(stream_id, table_schema))
        self._stream_specs = StreamSpecs(mapping, stream_list)

        # Build the computation.
        proc_fn, fn_type = _classify_callable(function, mode=mode)
        if source:
            self._computation = SourceComputation(computation_id, proc_fn, fn_type)
        else:
            self._computation = Computation(computation_id, proc_fn, fn_type)

    # -- Message / timer / key builders --

    def build_key(self, **fields) -> Payload:
        """Build a key Payload from keyword arguments using key_schema."""
        builder = PayloadBuilder(self._key_schema)
        for name, value in fields.items():
            builder.set(name, value)
        return builder.finish()

    def build_message(
        self, stream_id: str, *payload_fields: Mapping[str, Any], key=None, event_timestamp=0, **fields
    ) -> ExtendedMessage:
        """Build an input message from one positional mapping or from keyword fields.

        A positional mapping uses the stream's wire types, including bytes for binary values.
        Read such values with ``message.payload.get_raw(name)``. Keyword fields preserve the
        historical harness behavior for non-UTF-8 strings.
        """
        if len(payload_fields) > 1 or (payload_fields and fields):
            raise TypeError("Pass either one positional payload mapping or keyword fields")
        stream_schema = self._stream_schemas.get(stream_id)
        if stream_schema is None:
            raise ValueError(f"Unknown stream: {stream_id}")
        builder = PayloadBuilder(stream_schema)
        values = payload_fields[0] if payload_fields else fields
        for name, value in values.items():
            builder.set(name, value)
        payload = builder.finish()
        if payload_fields:
            stream = self._stream_specs.get_stream(stream_id)
            payload = stream.from_proto(stream.to_proto(payload))
        else:
            _patch_binary_values(payload, fields)
        spec_id = self._stream_specs.get_stream_spec_id(stream_id)
        return ExtendedMessage(
            message_id=str(uuid.uuid4()),
            stream_id=stream_id,
            stream_spec_id=spec_id if spec_id is not None else 0,
            event_timestamp=event_timestamp,
            payload=payload,
            key=key,
        )

    def build_timer(self, *, key, trigger_timestamp, stream_id="timer", event_timestamp=0) -> Timer:
        """Build a Timer."""
        return Timer(
            message_id=str(uuid.uuid4()),
            stream_id=stream_id,
            trigger_timestamp=trigger_timestamp,
            event_timestamp=event_timestamp,
            key=key,
        )

    def build_visit(self, *, key, stream_id="visit", event_timestamp=0) -> Visit:
        """Build a Visit (key-visitor event)."""
        return Visit(
            message_id=str(uuid.uuid4()),
            stream_id=stream_id,
            event_timestamp=event_timestamp,
            key=key,
        )

    # -- Processing --

    def process(
        self,
        messages=None,
        timers=None,
        *,
        visits=None,
        watermarks=None,
        system_watermarks=None,
        internal_states=None,
        external_states=None,
        joined_external_states=None,
    ) -> ProcessResponse:
        """Execute a processing step and return the response for assertions.

        Args:
            messages: Input messages (list of ExtendedMessage).
            timers: Input timers (list of Timer).
            visits: Input key visits (list of Visit).
            watermarks: Per-stream event watermarks (dict of stream_id -> int).
            system_watermarks: Per-stream system watermarks (dict of stream_id -> int).
            internal_states: Pre-populated internal state.
                ``{state_name: {key_payload: value}}`` where value is
                State, bytes, dict (YSON-serialized), or protobuf message.
            external_states: Pre-populated external state.
                ``{state_name: {key_payload: value}}`` where value is
                ExternalState, Payload, ProtoExternalState or a declared protobuf message.
            joined_external_states: Pre-populated read-only joined external state.
                ``{state_name: {key_payload: value}}`` where value is
                ExternalState, Payload, ProtoExternalState or a declared protobuf message.

        Returns:
            ProcessResponse for assertions.
        """
        response_ctx, joined_holders = self._do_process(
            messages=messages or [],
            timers=timers or [],
            visits=visits or [],
            watermarks=watermarks or {},
            system_watermarks=system_watermarks or {},
            internal_states=internal_states or {},
            external_states=external_states or {},
            joined_external_states=joined_external_states or {},
        )
        return ProcessResponse(response_ctx, joined_holders)

    @contextmanager
    def processing(
        self,
        messages=None,
        timers=None,
        *,
        visits=None,
        watermarks=None,
        system_watermarks=None,
        internal_states=None,
        external_states=None,
        joined_external_states=None,
    ):
        """Yield the result of :meth:`process` for context manager callers."""
        yield self.process(
            messages,
            timers,
            visits=visits,
            watermarks=watermarks,
            system_watermarks=system_watermarks,
            internal_states=internal_states,
            external_states=external_states,
            joined_external_states=joined_external_states,
        )

    # -- Internal --

    def _do_process(
        self,
        messages: List[ExtendedMessage],
        timers: List[Timer],
        visits: List[Any],
        watermarks: Dict[str, int],
        system_watermarks: Dict[str, int],
        internal_states: Dict[str, Dict[Payload, Any]],
        external_states: Dict[str, Dict[Payload, Any]],
        joined_external_states: Dict[str, Dict[Payload, Any]],
    ):
        if self._swift_map and (timers or visits):
            raise ValueError(
                "swift map hosting delivers only messages to the computation, "
                f"got {len(timers)} timers and {len(visits)} visits"
            )

        # Build static_spec for Job.
        static_params = dict(self._parameters)
        if self._internal_state_names:
            static_params["internal_states"] = list(self._internal_state_names)

        static_spec = {"parameters": static_params}
        if self._input_streams is not None:
            static_spec["input_stream_ids"] = list(self._input_streams)
        manager_names = self._external_state_schemas.keys() | self._proto_external_states.keys()
        if manager_names:
            static_spec["external_state_managers"] = {name: {} for name in manager_names}
        joiner_names = self._joined_external_state_schemas.keys() | self._joined_proto_external_states.keys()
        if joiner_names:
            static_spec["external_state_joiners"] = {name: {} for name in joiner_names}

        job = Job(
            job_id="test-job",
            computation_id=self._computation_id,
            stream_specs=self._stream_specs,
            static_spec=static_spec,
            group_by_schema=self._key_schema,
        )

        # Build internal StatesHolders and pre-populate.
        int_holders: Dict[str, StatesHolder] = {}
        for state_name in self._internal_state_names:
            holder = StatesHolder(state_name, self._key_schema, None)
            pre = internal_states.get(state_name, {})
            for key_payload, value in pre.items():
                state_obj = self._coerce_internal_state(value)
                holder.load(key_payload.row, state_obj)
            int_holders[state_name] = holder

        ext_holders: Dict[str, StatesHolder] = {}
        joined_holders: Dict[str, StatesHolder] = {}
        for schemas, proto_messages, timestamps, preload, holders in (
            (
                self._external_state_schemas,
                self._proto_external_states,
                self._external_state_timestamps,
                external_states,
                ext_holders,
            ),
            (
                self._joined_external_state_schemas,
                self._joined_proto_external_states,
                self._joined_external_state_timestamps,
                joined_external_states,
                joined_holders,
            ),
        ):
            for name, state_schema in schemas.items():
                holder = StatesHolder(name, self._key_schema, state_schema, timestamp=timestamps.get(name))
                for key, value in preload.get(name, {}).items():
                    holder.load(key.row, self._coerce_external_state(value))
                holders[name] = holder

            for name, proto_class in proto_messages.items():
                holder = StatesHolder(
                    name,
                    self._key_schema,
                    state_format=StateFormat.PROTO,
                    proto_type=proto_class.DESCRIPTOR.full_name,
                    timestamp=timestamps.get(name),
                )
                for key, value in preload.get(name, {}).items():
                    holder.load(key.row, self._coerce_proto_external_state(value, proto_class))
                holders[name] = holder

        # The companion hands its clients to every batch; the harness serves
        # the process-wide defaults so computations using ctx.http_client and
        # ctx.https_client run here the same way they run in the companion.
        clients = get_http_clients()
        request_ctx = RequestContext(
            job_id="test-job",
            request_id="test-request",
            computation_id=self._computation_id,
            messages=messages,
            timers=timers,
            visits=visits,
            stream_specs=self._stream_specs,
            internal_states=int_holders,
            external_states=ext_holders,
            joined_external_states=joined_holders,
            watermarks=watermarks,
            system_watermarks=system_watermarks,
            min_watermark=min(watermarks.values(), default=0),
            job=job,
            resources=dict(self._resources),
            http_client=clients.http,
            https_client=clients.https,
        )

        response_ctx = self._computation.do_process(request_ctx)
        # Pick up the values changed in place, as the response path does before serializing.
        for holder in response_ctx.internal_states.values():
            holder.collect_modified()
        if self._swift_map:
            self._check_swift_map_results(response_ctx.transform_results)
        return response_ctx, joined_holders

    def _check_swift_map_results(self, transform_results):
        """Mirror the worker-side lineage rules of swift-map hosting."""
        for result in transform_results:
            if result.timers:
                raise ValueError("timers are not supported in a swift map computation")
            if not any(result.distribute):
                continue
            if len(result.parent_ids) > 1 and not self._allow_batching:
                raise ValueError(
                    f"output group merges {len(result.parent_ids)} parents; a swift map job rejects "
                    'such output with "Message should have exactly one parent message (not timer)" '
                    f'unless the computation parameter "{ALLOW_BATCHING_PARAMETER}" is set to true'
                )

    @staticmethod
    def _coerce_internal_state(value) -> State:
        if isinstance(value, State):
            # A request loads its own entry from the prior response's wire bytes.
            return State(reset=value.reset, state=value.state)
        if isinstance(value, bytes):
            return State(reset=False, state=value)
        if isinstance(value, dict):
            import yt.yson as yson

            return State(reset=False, state=yson.dumps(value))
        # Assume protobuf message.
        if hasattr(value, "SerializeToString"):
            return State(reset=False, state=value.SerializeToString())
        raise TypeError(f"Cannot coerce {type(value)} to internal State")

    @staticmethod
    def _coerce_external_state(value) -> ExternalState:
        if isinstance(value, ExternalState):
            return value
        if isinstance(value, Payload):
            return ExternalState(reset=False, state=value)
        raise TypeError(f"Cannot coerce {type(value)} to ExternalState")

    @staticmethod
    def _coerce_proto_external_state(value, proto_class) -> ProtoExternalState:
        if isinstance(value, ProtoExternalState):
            return ProtoExternalState(reset=value.reset, state=value.state)
        if isinstance(value, proto_class):
            return ProtoExternalState(state=value.SerializeToString())
        raise TypeError(f"Expected {proto_class.DESCRIPTOR.full_name} or ProtoExternalState, got {type(value)}")
