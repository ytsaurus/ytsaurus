"""Typed Python SDK bridge over real ProcessBatch RPCs."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
import threading
import time

import grpc
import pytest
import yt.yson as yson

from library.python.port_manager import PortManager
from yt.yt.flow.library.python.companion.computation import (
    AddMessageOptions,
    BatchFunction,
    Computation,
    MessageIdSuffix,
    RowFunction,
)
from yt.yt.flow.library.python.companion.context import PipelineContext
from yt.yt.flow.library.python.companion.row import Message, Payload
from yt.yt.flow.library.python.companion.server import GrpcServerExecution, _get_grpc_module, _get_proto_module
from yt.yt.flow.library.python.companion.stream import FlowStream
from yt.yt.flow.library.python.companion.wire_protocol import (
    ColumnValueType as Type,
    UnversionedRow,
    UnversionedValue,
    WireProtocolReader,
    WireProtocolWriter,
)

if os.environ.get("YT_FLOW_OS_TEST_MODE") == "1":
    from flow_os_companion import require_bindings

    require_bindings("native", "test_client")

from yt.yt.flow.library.python.companion.cpp import CppServerExecution  # noqa: E402
from yt.yt.flow.library.python.companion.test_client import CompanionClient  # noqa: E402

pb = _get_proto_module()


@contextmanager
def serve(handler, *streams):
    context = PipelineContext()
    context.register_computation(Computation("test", handler))
    for stream in streams:
        context.register_stream(stream)
    with PortManager() as ports:
        port = ports.get_port()
        server = CppServerExecution(context, port, processing_thread_count=1)
        server.start_async()
        try:
            with CompanionClient(port) as client:
                yield client
        finally:
            server.stop()


def request(payload, schema, *, message_ids=("parent",)):
    req = pb.TReqProcessBatch(computation_id="test")
    req.request_id.first, req.request_id.second = 1, 2
    req.job_id.first, req.job_id.second = 3, 4
    req.job_info.spec = b'{computation_class_name="Shim";}'
    req.job_info.dynamic_spec = b"{}"
    req.job_info.streams.add(stream_id="s", stream_spec_id=11, schema=yson.dumps(schema))
    for message_id in message_ids:
        msg = req.messages.add(key=b"\x00\x00").message
        msg.message_id = message_id
        msg.system_timestamp = 42
        msg.stream_spec_id = 11
        msg.payload = payload
    return req


@pytest.mark.parametrize("nonempty", [False, True])
def test_process_function_matches_grpc_without_do_process(nonempty, monkeypatch):
    def handle(message, output, ctx):
        if nonempty:
            output.add_message(message)
            child = output.for_parents([message])
            child.add_message(message, AddMessageOptions(False, MessageIdSuffix.user_defined("id")))
            child.add_timer(15, 7, "s")

    def unexpected(request_ctx):
        raise AssertionError("The native host must not call do_process()")

    context = PipelineContext()
    computation = Computation("test", handle)
    context.register_computation(computation)
    req = request(b"\x00\x01\x00\x10\x01x", [{"name": "text", "type": "string"}])
    with PortManager() as ports:
        port = ports.get_port()
        server = GrpcServerExecution(context, port=port)
        server.start_async()
        try:
            with grpc.insecure_channel(f"localhost:{port}") as channel:
                expected = _get_grpc_module().CompanionServiceStub(channel).ProcessBatch(req, timeout=5)
        finally:
            server.stop()
        monkeypatch.setattr(computation, "do_process", unexpected)
        server = CppServerExecution(context, port=ports.get_port(), processing_thread_count=1)
        server.start_async()
        try:
            with CompanionClient(server.port) as client:
                actual = client.ProcessBatch(req, timeout=5)
        finally:
            server.stop()
    assert actual.status == expected.status == pb.RS_OK
    assert len(actual.data.output) == (2 if nonempty else 0)
    for group in actual.data.output:
        # The C++ serializer omits all-true flags and writes the default alignment timestamp.
        if not group.distribute:
            group.distribute.extend([True] * len(group.messages))
        for message in group.messages:
            assert message.alignment_timestamp == 0
            message.ClearField("alignment_timestamp")
    assert actual.data == expected.data


def test_concurrent_stop_rejected_while_draining():
    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    def handle(message, output, ctx):
        entered.set()
        assert release.wait(10)
        finished.set()

    context = PipelineContext()
    context.register_computation(Computation("test", handle))
    with PortManager() as ports, ThreadPoolExecutor(max_workers=1) as pool:
        execution = CppServerExecution(context, ports.get_port(), processing_thread_count=1)
        execution.start_async()
        try:
            with CompanionClient(execution.port) as client:
                client.process_batch_async(request(b"\x00\x00", []), timeout=15)
                try:
                    assert entered.wait(5)
                    stopping = pool.submit(execution.stop)
                    deadline = time.monotonic() + 3
                    while execution.running and time.monotonic() < deadline:
                        time.sleep(0.001)
                    assert not execution.running
                    with pytest.raises(RuntimeError, match="stop is already in progress"):
                        execution.stop()
                    assert not stopping.done()
                finally:
                    release.set()
                stopping.result(timeout=5)
                assert finished.is_set()
        finally:
            execution.stop()


def test_rejected_stop_keeps_execution_running():
    class Stop(RowFunction):
        def on_message(self, message, output, ctx):
            with pytest.raises(RuntimeError, match="from its Python callback"):
                execution.stop()

    context = PipelineContext()
    context.register_computation(Computation("test", Stop()))
    with PortManager() as ports:
        port = ports.get_port()
        execution = CppServerExecution(context, port, processing_thread_count=1)
        execution.start_async()
        try:
            with CompanionClient(port) as client:
                assert client.ProcessBatch(request(b"\x00\x00", []), timeout=5).status == pb.RS_OK
                assert execution.running
                assert execution.processing_thread_count == 1
        finally:
            execution.stop()


def test_native_payload_round_trip_and_lifetime(monkeypatch):
    columns = [
        ("text", "string", Type.STRING, "поток".encode()),
        ("missing", "string", Type.NULL, None),
        ("signed", "int64", Type.INT64, -(2**63)),
        ("unsigned", "uint64", Type.UINT64, 2**64 - 1),
        ("truth", "boolean", Type.BOOLEAN, True),
        ("float", "double", Type.DOUBLE, -0.25),
        ("yson", "any", Type.ANY, b"[1;]"),
        ("opaque", "string", Type.STRING, b"\xff\x00" * 2048),
    ]
    schema = [{"name": name, "type": kind} for name, kind, _, _ in columns]
    row = UnversionedRow([UnversionedValue(i, kind, value) for i, (_, _, kind, value) in enumerate(columns)])
    wire = WireProtocolWriter().write_unversioned_row(row)
    retained = []

    class Echo(RowFunction):
        def on_message(self, message, output, ctx):
            p = message.payload
            assert isinstance(p, Payload)
            assert message.event_timestamp == 0
            assert p["text"] == "поток"
            assert p.get("text") == "поток".encode()
            assert p.get("text", str) == "поток"
            assert p["truth"] is True
            assert p["float"] == -0.25
            assert p["signed"] == -(2**63)
            assert p["unsigned"] == 2**64 - 1
            assert p["yson"] == "[1;]"
            assert p.get_by_id(-1, bytes) == columns[-1][-1]
            assert p.get_by_id(100) is None
            assert p.get("missing") is None
            assert "missing" not in p and "text" in p
            assert p.keys() == [name for name, *_ in columns if name != "missing"]
            with pytest.raises(KeyError):
                _ = p["missing"]
            with pytest.raises(KeyError):
                _ = p["unknown"]
            retained.append(message)
            output.add_message(message)
            copy = p.to_builder().set("signed", 0).set("signed", -(2**63)).finish()
            output.add_message(
                Message("ignored", stream_id="s", payload=copy),
                AddMessageOptions(False, MessageIdSuffix.payload_hash()),
            )
            builder = ctx.message_builder("s")
            for name, _, _, value in columns:
                builder.set(name, value)
            output.add_message(builder.finish())

    def unexpected(*args):
        raise AssertionError("Raw streams must use the native codec")

    monkeypatch.setattr(WireProtocolReader, "read_unversioned_row", unexpected)
    monkeypatch.setattr(WireProtocolWriter, "write_unversioned_row", unexpected)
    with serve(Echo()) as client:
        response = client.ProcessBatch(request(wire, schema), timeout=5)
        group = response.data.output[0]
        assert list(group.distribute) == [True, False, True]
        assert [s.mode for s in group.message_id_suffixes] == [
            pb.TMessageIdSuffix.MIS_SEQUENCE_NUMBER,
            pb.TMessageIdSuffix.MIS_PAYLOAD_HASH,
            pb.TMessageIdSuffix.MIS_SEQUENCE_NUMBER,
        ]
        assert [message.payload for message in group.messages] == [wire, wire, wire]

    p = retained[0].payload
    assert p.get("opaque") == columns[-1][-1]
    with pytest.raises(UnicodeDecodeError):
        _ = p["opaque"]
    assert p.row == row
    p.row.values[0].value = b"new"
    assert p["text"] == "new"
    assert retained[0].key.row == UnversionedRow()


def test_native_payload_forwarded_without_materialization(monkeypatch):
    from yt.yt.flow.library.python.companion.cpp import batch

    def unexpected(*args):
        raise AssertionError("Forwarding a payload must not materialize its mutable row")

    monkeypatch.setattr(batch, "_materialize", unexpected)

    retained = []

    class Forward(RowFunction):
        def on_message(self, message, output, ctx):
            assert message.payload["s"] == "ok"
            assert message.payload.as_mapping()["s"] == "ok"
            assert message.payload.get_raw("unused") == b"\xff"
            retained.append(message.payload)
            output.add_message(message)

    data = b"\x00\x02\x00\x10\x02ok\x01\x10\x01\xff"
    with serve(Forward()) as client:
        req = request(data, [{"name": name, "type": "string"} for name in ("s", "unused")])
        assert client.ProcessBatch(req, timeout=5).data.output[0].messages[0].payload == data
    assert retained[0].get("unused") == b"\xff"


def test_native_payload_late_mutation_and_group_order():
    class Edit(BatchFunction):
        def on_messages(self, messages, output, ctx):
            message = messages[0]
            first = output.set_parent_ids("first")
            second = output.for_parents(messages[1:])
            second.add_message(message)
            first.add_message(message)
            message.payload.row.values[0].value = b"edited"
            assert message.payload.to_dict() == {"text": "edited"}

    with serve(Edit()) as client:
        req = request(b"\x00\x01\x00\x10\x01x", [{"name": "text", "type": "string"}], message_ids=("first", "second"))
        groups = client.ProcessBatch(req, timeout=5).data.output
        assert [group.parent_ids[0] for group in groups] == [b"first", b"second"]
        assert [group.messages[0].payload for group in groups] == [b"\x00\x01\x00\x10\x06edited"] * 2


def test_custom_stream_keeps_opaque_bytes():
    class Custom(FlowStream):
        def from_proto(self, data):
            return data + b"-in"

        def to_proto(self, payload):
            return payload + b"-out"

    class Echo(RowFunction):
        def on_message(self, message, output, ctx):
            output.add_message(message)

    with serve(Echo(), Custom("s")) as client:
        req = request(b"\xffraw", [{"name": "x", "type": "string"}])
        assert client.ProcessBatch(req, timeout=5).data.output[0].messages[0].payload == b"\xffraw-in-out"


def test_malformed_row_rejected_before_user_code():
    calls = []

    class Ignore(RowFunction):
        def on_message(self, message, output, ctx):
            calls.append(message.message_id)

    with serve(Ignore()) as client:
        schema = [{"name": "x", "type": "string"}]
        for data in (
            b"",
            b"\x00",
            b"\x00\x01\x00\x10\x7f",
            b"\x00\x01\x00\x05\x00",
            b"\x00\x01\x00\x20",
            b"\x00\x80\x80\x80\x7f",
        ):
            with pytest.raises(RuntimeError):
                client.ProcessBatch(request(data, schema), timeout=5)
        assert not calls
        client.ProcessBatch(request(b"\x00\x01\x00\x02", schema), timeout=5)
        assert calls == ["parent"]


@pytest.mark.parametrize(
    "reported, expected_min",
    [([], 2**63 - 1), ([2**64 - 1], 2**63 - 1), ([17, 29], 17)],
)
def test_typed_batch_reported_watermark(reported, expected_min):
    class Check(RowFunction):
        def on_message(self, message, output, ctx):
            assert ctx.min_reported_watermark == expected_min
            assert ctx.watermark("s") == (reported[-1] if reported else None)

    req = request(b"\x00\x00", [])
    for event in reported:
        req.watermarks.add(stream_id="s", watermark=event)
    with serve(Check()) as client:
        assert client.ProcessBatch(req, timeout=5).status == pb.RS_OK


def test_typed_batch_state_mutation_and_resets():
    class Edit(RowFunction):
        def on_message(self, message, output, ctx):
            state = ctx.state("counter", message)
            counter = state.get()
            assert ctx.state("counter", message).get() is counter
            if message.key["key"] == 2:
                assert counter["count"] == 13
                state.clear()
                return
            counter["count"] += 1
            ctx.raw_state("old", message).clear()
            profile = ctx.external_state("/profile", message)
            assert profile.get_timestamp() == 12
            profile.clear()

    req = request(b"\x00\x00", [])
    req.job_info.spec = yson.dumps(
        {
            "computation_class_name": "Shim",
            "group_by_schema": [{"name": "key", "type": "uint64", "required": True}],
            "parameters": {"internal_states": ["counter", "old"]},
        }
    )

    def encode(value):
        return WireProtocolWriter().write_unversioned_row(UnversionedRow([UnversionedValue(0, Type.UINT64, value)]))

    first, second = encode(1), encode(2)
    req.messages[0].key = first
    other = req.messages.add(key=second)
    other.message.CopyFrom(req.messages[0].message)
    other.message.message_id = "other"
    for name in ("counter", "old", "untouched"):
        holder = req.internal_states.add(name=name)
        holder.stateItems.add(key=first, state=yson.dumps({"count": 7}), reset=False)
        holder.stateItems.add(key=second, state=yson.dumps({"count": 13}), reset=False)
    profile = req.external_states.add(name="/profile", schema=yson.dumps([{"name": "ts", "type": "uint64"}]))
    profile.timestamp.column = "ts"
    profile.timestamp.units_per_second = 1000
    profile.stateItems.add(key=first, state=encode(12345), reset=False)
    profile.stateItems.add(key=second, state=encode(67890), reset=False)
    with serve(Edit()) as client:
        response = client.ProcessBatch(req, timeout=5).data
    states = {holder.name: {item.key: item for item in holder.stateItems} for holder in response.internal_states}
    assert set(states) == {"counter", "old"}
    assert set(states["counter"]) == {first, second}
    assert not states["counter"][first].reset
    assert yson.loads(states["counter"][first].state) == {"count": 8}
    assert set(states["old"]) == {first}
    (profile,) = response.external_states
    assert profile.name == "/profile"
    (reset,) = profile.stateItems
    assert reset.key == first
    for item in (states["counter"][second], states["old"][first], reset):
        assert item.reset and not item.HasField("state")


def test_native_external_state_snapshot_and_update():
    def edit(message, output, ctx):
        profile = ctx.external_state("/profile", message)
        outgoing = Message("ignored", stream_id="s", payload=profile)
        output.add_message(outgoing)
        with pytest.raises(OverflowError, match="count"):
            profile.update(name="ignored", count=1 << 64)
        assert profile["name"] == "old"
        profile.update(count=2)
        assert outgoing.payload is profile
        output.emit("s", profile.as_mapping())

    schema = [{"name": "name", "type": "string"}, {"name": "count", "type": "uint64"}]
    req = request(b"\x00\x00", schema)
    profile = req.external_states.add(name="/profile", schema=yson.dumps(schema))
    initial = UnversionedRow([UnversionedValue(0, Type.STRING, b"old"), UnversionedValue(1, Type.UINT64, 1)])
    wire = WireProtocolWriter().write_unversioned_row(initial)
    profile.stateItems.add(key=req.messages[0].key, state=wire, reset=False)
    with serve(edit) as client:
        response = client.ProcessBatch(req, timeout=5).data
    before, after = response.output[0].messages
    assert before.payload == wire
    assert after.payload == response.external_states[0].stateItems[0].state
    assert [v.value for v in WireProtocolReader(after.payload).read_unversioned_row().values] == [b"old", 2]


def test_typed_batch_null_row():
    class Check(RowFunction):
        def on_message(self, message, output, ctx):
            assert message.payload is Payload.EMPTY
            assert message.key.row == UnversionedRow()

    with serve(Check()) as client:
        req = request(b"\x00\xff\xff\xff\xff\x0f", [{"name": "x", "type": "string"}])
        assert client.ProcessBatch(req, timeout=5).status == pb.RS_OK


def test_native_builder_reuse_and_retained_copy(monkeypatch):
    from yt.yt.flow.library.python.companion.cpp import batch
    from yt.yt.flow.library.python.companion.row import MessageBuilder, PayloadBuilder

    def unexpected(*args):
        raise AssertionError("Building a row must not materialize Python values for every column")

    schema = [{"name": "s", "type": "string"}, {"name": "n", "type": "uint64"}]
    retained = []

    class Build(RowFunction):
        def on_message(self, message, output, ctx):
            builder = ctx.message_builder("s")
            assert isinstance(builder, MessageBuilder)
            with pytest.raises(ValueError, match="Column not found: unknown"):
                builder.set("unknown", 1)
            builder.set("s", b"before").set("s", "строка").set("n", 2**64 - 1)
            with pytest.raises(OverflowError):
                builder.set("n", 2**64)
            with pytest.raises(TypeError):
                builder.set("n", 1.5)
            first = builder.set_system_timestamp(19).set_event_timestamp(23).finish()
            output.add_message(first)
            assert first.payload["s"] == "строка"
            assert first.payload.get("n") == 2**64 - 1
            second = builder.set("n", 42).set("n", None).finish()
            assert second.payload.keys() == []
            output.add_message(second)
            copy = first.payload.to_builder()
            assert isinstance(copy, PayloadBuilder)
            retained.append(copy)
            output.add_message(builder.set("s", b"\xff\x00").finish())

    monkeypatch.setattr(batch, "_materialize", unexpected)
    monkeypatch.setattr(batch, "_output_row", unexpected)
    with serve(Build()) as client:
        group = client.ProcessBatch(request(b"\x00\x00", schema), timeout=5).data.output[0]
    assert [(m.system_timestamp, m.event_timestamp) for m in group.messages] == [(19, 23), (0, 0), (0, 0)]
    rows = [WireProtocolReader(m.payload).read_unversioned_row().values for m in group.messages]
    assert [[v.value for v in row] for row in rows] == [
        ["строка".encode(), 2**64 - 1],
        [None, None],
        [b"\xff\x00", None],
    ]
    copy = retained.pop()
    assert copy.set("n", 7).finish().to_builder().finish()["s"] == "строка"
    copy.set("s", "discarded")
    copy.reset()
    assert copy.finish().keys() == []


def test_native_builder_mutable_values_and_message():
    class Edit(RowFunction):
        def on_message(self, message, output, ctx):
            builder = message.payload.to_builder()
            builder.values[0].value = b"changed"
            message.payload = builder.finish()
            output.add_message(message)
            msg = ctx.message_builder("s").set("text", "initial").finish()
            output.add_message(msg)
            msg.event_timestamp = 78
            msg.system_timestamp = -1
            msg.payload.row.values[0].value = b"final"

    with serve(Edit()) as client:
        req = request(b"\x00\x01\x00\x10\x01x", [{"name": "text", "type": "string"}])
        messages = client.ProcessBatch(req, timeout=5).data.output[0].messages
    assert [WireProtocolReader(m.payload).read_unversioned_row().values[0].value for m in messages] == [
        b"changed",
        b"final",
    ]
    assert (messages[1].event_timestamp, messages[1].system_timestamp) == (78, 0)


def test_native_collector_interleaved_groups_timers_and_options():
    class Emit(BatchFunction):
        def on_messages(self, messages, output, ctx):
            message = messages[0]
            parents = ["a", "b"]
            first = output.set_parent_ids(parents)
            parents.clear()
            timers = first.set_parent_ids("timer")
            second = output.set_parent_ids("other")
            with pytest.raises(TypeError, match="options"):
                first.add_message(message, 1)
            with pytest.raises(TypeError, match="distribute"):
                first.add_message(message, distribute=1)
            second.add_message(message, False)
            first.add_message(message, AddMessageOptions(False, MessageIdSuffix.user_defined("id")), distribute=True)
            timers.add_timer(9, -1)
            first.add_message(message, distribute=False)
            timers.add_timer(11, 12, "s")

    with serve(Emit()) as client:
        req = request(b"\x00\x00", [], message_ids=("a", "b", "timer", "other"))
        groups = client.ProcessBatch(req, timeout=5).data.output
    assert [list(group.parent_ids) for group in groups] == [[b"a", b"b"], [b"timer"], [b"other"]]
    assert list(groups[0].distribute) == [True, False]
    assert list(groups[2].distribute) == [False]
    assert groups[0].message_id_suffixes[0].user_defined == b"id"
    assert groups[0].message_id_suffixes[1].mode == pb.TMessageIdSuffix.MIS_SEQUENCE_NUMBER
    t1, t2 = groups[1].timers
    assert t1.trigger_timestamp == 9 and not t1.HasField("event_timestamp") and not t1.HasField("stream_id")
    assert (t2.trigger_timestamp, t2.event_timestamp, t2.stream_id) == (11, 12, b"s")


def test_native_emit_checks_original_parents_and_integer_range():
    def emit(message, output, ctx):
        with pytest.raises(ValueError, match="Parent event"):
            output.for_parents([Message(message.message_id)])
        child = output.for_parents([message])
        message.message_id = "changed"
        with pytest.raises(ValueError, match="Parent event"):
            child.for_parents([message])
        with pytest.raises(ValueError, match="Parent ID"):
            child.set_parent_ids("changed")
        with pytest.raises(OverflowError, match="count"):
            child.emit("s", {"count": -1})
        child.for_parents([])
        child.emit("s", {"count": 42}, event_timestamp=7, system_timestamp=8, distribute=False)

    with serve(emit) as client:
        req = request(b"\x00\x00", [{"name": "count", "type": "uint64"}])
        (group,) = client.ProcessBatch(req, timeout=5).data.output
    assert list(group.parent_ids) == [b"parent"]
    assert list(group.distribute) == [False]
    (message,) = group.messages
    assert (message.event_timestamp, message.system_timestamp) == (7, 8)
    assert WireProtocolReader(message.payload).read_unversioned_row().values[0].value == 42


def test_native_collector_rejects_parentless_output():
    def emit(message, output, ctx):
        output.for_parents([]).add_timer(123)

    with serve(emit) as client, pytest.raises(RuntimeError, match="Parent ids are empty"):
        client.ProcessBatch(request(b"\x00\x00", []), timeout=5)


def test_native_collector_custom_codec_after_stream_change():
    calls = []

    class Custom(FlowStream):
        def to_proto(self, payload):
            calls.append(payload["n"])
            return str(payload["n"]).encode()

    class Emit(RowFunction):
        def on_message(self, message, output, ctx):
            later = output.for_parents([message])
            builder = ctx.message_builder("s")
            later.add_message(Message("ignored", stream_id="custom", payload=builder.set("n", 2).finish().payload))
            first = builder.set("n", 1).finish()
            output.add_message(first)
            first.stream_id = "custom"

    with serve(Emit(), Custom("custom")) as client:
        req = request(b"\x00\x00", [{"name": "n", "type": "int64"}])
        req.job_info.streams.add(stream_id="custom", stream_spec_id=12, schema=b"[]")
        groups = client.ProcessBatch(req, timeout=5).data.output
    assert calls == [1, 2]
    assert [group.messages[0].payload for group in groups] == [b"1", b"2"]
