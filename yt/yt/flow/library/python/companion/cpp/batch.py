"""Adapter between the native batch codec and the Python SDK."""

from ..computation import DefaultOutputCollector, MessageIdSuffixMode, RootCollector
from ..context import DefaultRuntimeContext, RequestContext
from ..native import _native
from ..proto_mapper import _streams_from_fields, _table_schema_from_yson, _watermarks_from_fields
from ..row import EMPTY_SCHEMA, ExtendedMessage, Message, MessageBuilder, Payload, PayloadBuilder, Timer, Visit
from ..state import ExternalState, State, StatesHolder, StateTimestamp
from ..stream import RawStream
from ..wire_protocol import UnversionedRow, UnversionedValue, column_value_type_from_value


def _materialize(native):
    return UnversionedRow(
        [UnversionedValue(index, column_value_type_from_value(kind), value) for index, kind, value in native.values()]
    )


class _NativePayload(Payload):
    """Keep the owning native row until the SDK exposes its mutable Python representation."""

    def __init__(self, native, schema):
        self._native = native
        self.schema = schema or EMPTY_SCHEMA

    @property
    def row(self):
        if self._native is not None:
            self.row = _materialize(self._native)
        return self._row

    @row.setter
    def row(self, row):
        self._row = row
        self._native = None

    def get_by_id(self, column_id, value_type=None):
        if self._native is None:
            return super().get_by_id(column_id, value_type)
        value = self._native.get(column_id)
        return value.decode("utf-8") if value_type == str and isinstance(value, bytes) else value

    def __getitem__(self, column_name):
        if self._native is None:
            return super().__getitem__(column_name)
        column_id = self.schema.find_column(column_name)
        if column_id is None:
            raise KeyError(column_name)
        value = self._native.get(column_id)
        if value is None and not self._native.has(column_id):
            raise KeyError(column_name)
        return value.decode("utf-8") if isinstance(value, bytes) else value

    def __contains__(self, column_name):
        if self._native is None:
            return super().__contains__(column_name)
        column_id = self.schema.find_column(column_name)
        return column_id is not None and self._native.has(column_id)

    def keys(self):
        if self._native is None:
            return super().keys()
        return [self.schema.get_column_name(i) for i in range(len(self.schema)) if self._native.has(i)]

    def to_builder(self):
        if self._native is None:
            return super().to_builder()
        return _NativePayloadBuilder(self.schema, self._native)

    def __reduce__(self):
        return Payload, (self.row, self.schema)


class _NativePayloadBuilder(PayloadBuilder):
    def __init__(self, schema, source=None):
        self.schema = schema
        self._builder = _native._Builder(schema._get_builder_columns(), len(schema), source)

    @property
    def values(self):
        # Exposing the list hands ownership of further edits to the SDK builder.
        if self._builder is not None:
            self.values = _materialize(self._builder.finish()).values
        return self._values

    @values.setter
    def values(self, values):
        self._values = values
        self._builder = None

    def set(self, column_name, value):
        if self._builder is None:
            return super().set(column_name, value)
        self._builder.set(column_name, value)
        return self

    def finish(self):
        if self._builder is None:
            return super().finish()
        return _NativePayload(self._builder.finish(), self.schema)

    def reset(self):
        if self._builder is None:
            return super().reset()
        self._builder.reset()


class _NativeMessageBuilder(MessageBuilder):
    def __init__(self, stream_id, schema):
        self.stream_id = stream_id
        self.schema = schema
        self._payload_builder = _native._Builder(schema._get_builder_columns(), len(schema), None)

    def set_event_timestamp(self, ts):
        self._payload_builder.set_event_timestamp(ts)
        return self

    def set_system_timestamp(self, ts):
        self._payload_builder.set_system_timestamp(ts)
        return self

    def finish(self):
        return self._payload_builder.finish_message(_NativePayload, self.schema, Message, self.stream_id)


class _NativeCollector(DefaultOutputCollector):
    def __init__(self, root, index):
        self._root_collector = root
        self._index = index

    def _append_message(self, message, options):
        suffix = options.message_id_suffix
        self._root_collector.output.add_message(
            self._index,
            options.distribute,
            None if suffix.mode == MessageIdSuffixMode.SEQUENCE_NUMBER else suffix.value,
            self._root_collector.messages,
            message,
        )

    def add_timer(self, trigger_timestamp, event_timestamp=0, stream_id=None):
        self._root_collector.output.add_timer(self._index, trigger_timestamp, event_timestamp, stream_id)


class _NativeRootCollector(RootCollector):
    def __init__(self, ctx, request_events):
        super().__init__(ctx.message_builder, request_events=request_events)
        self._specs = ctx.stream_specs
        self.output = _native._Output()
        self.messages = []

    def set_parent_ids(self, parent_ids):
        if not isinstance(parent_ids, str):
            parent_ids = list(parent_ids)
        return _NativeCollector(self, self.output.add_group(parent_ids))

    def _row(self, message):
        stream = self._specs.get_stream(message.stream_id)
        if stream is None:
            raise ValueError(f"Unknown output stream: {message.stream_id}")
        return _output_row(message.payload) if type(stream) is RawStream else stream.to_proto(message.payload)

    def _finish(self):
        return self.output, self.messages, self._row


class _NativeRuntimeContext(DefaultRuntimeContext):
    _message_builder_type = _NativeMessageBuilder

    def _create_root_collector(self, request_events):
        return _NativeRootCollector(self, request_events)


def _external_states(states, key_schema):
    result = {}
    for name, schema, timestamp, items in states:
        if name in result:
            raise ValueError(f"Duplicate external state: {name}")
        if not schema:
            raise ValueError(f"External state must have a schema: {name}")
        schema = _table_schema_from_yson(schema)
        binding = StateTimestamp(*timestamp) if timestamp else None
        holder = StatesHolder(name, key_schema, schema, timestamp=binding)
        for key, reset, row in items:
            payload = None if reset else Payload(schema=schema) if row is None else _NativePayload(row, schema)
            holder.load(_materialize(key), ExternalState(reset, payload))
        result[name] = holder
    return result


def make_request(batch, job, streams):
    override = _streams_from_fields(batch["streams"], streams) if batch["streams"] else None
    specs = override or job.stream_specs
    key_schema = job.group_by_schema
    messages = []
    for message_id, event, system, spec_id, row, key in batch["messages"]:
        stream_id = specs.get_stream_id(spec_id)
        stream = specs.get_stream(stream_id)
        if row is None:
            payload = Payload.EMPTY
        elif isinstance(row, bytes):
            payload = stream.from_proto(row)
        else:
            payload = _NativePayload(row, stream.schema)
        messages.append(
            ExtendedMessage(message_id, event, system, stream_id, spec_id, payload, _NativePayload(key, key_schema))
        )

    internal = {}
    for name, _, _, items in batch["internal_states"]:
        if not items:
            continue
        holder = internal.setdefault(name, StatesHolder(name, key_schema))
        for key, reset, data in items:
            holder.load(_materialize(key), State(reset=reset, state=data or b""))

    watermarks, system_watermarks, min_watermark = _watermarks_from_fields(batch["watermarks"])
    return RequestContext(
        job_id=job.job_id,
        computation_id=job.computation_id,
        request_id=batch["request_id"],
        job=job,
        stream_specs=specs,
        stream_specs_override=override,
        messages=messages,
        timers=[
            Timer(mid, event, system, stream, -1, trigger, _NativePayload(key, key_schema))
            for mid, event, system, stream, trigger, key in batch["timers"]
        ],
        visits=[
            Visit(mid, event, system, stream, _NativePayload(key, key_schema), bound)
            for mid, event, system, stream, key, bound in batch["visits"]
        ],
        internal_states=internal,
        external_states=_external_states(batch["external_states"], key_schema),
        joined_external_states=_external_states(batch["joined_external_states"], key_schema),
        watermarks=watermarks,
        system_watermarks=system_watermarks,
        min_watermark=min_watermark,
    )


def _output_row(payload):
    if isinstance(payload, _NativePayload) and payload._native is not None:
        return payload._native
    if not isinstance(payload, Payload):
        raise TypeError(f"Expected Payload, got {type(payload)}")
    return payload.row.values


def _output_states(states, *, external):
    result = []
    for holder in states.values():
        if not holder.collect_modified():
            continue
        items = []
        for key, value in holder.modified_items():
            data = None
            if not value.reset:
                data = _output_row(value.state) if external else value.state or None
            items.append((key.values, data))
        result.append((holder.name, items))
    return result


def process_batch(computation, request):
    root = computation._process(request, _NativeRuntimeContext)
    return (
        root._finish(),
        _output_states(request.internal_states, external=False),
        _output_states(request.external_states, external=True),
    )
