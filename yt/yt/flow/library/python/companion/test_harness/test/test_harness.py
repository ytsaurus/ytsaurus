"""Tests for ComputationHarness."""

import pytest

from yt.yt.flow.library.python.companion.computation import (
    BatchFunction,
    RowFunction,
)
from yt.yt.flow.library.python.companion.http_client import HttpClient
from yt.yt.flow.library.python.companion.row import (
    ExtendedMessage,
    Message,
    Payload,
    Timer,
)
from yt.yt.flow.library.python.companion.state import State
from yt.yt.flow.library.python.companion.test_harness import (
    ComputationHarness,
    schema,
)
from yt.yt.flow.library.python.companion.test_harness.harness import (
    _patch_binary_values,
)

# -- Stub functions --


class PassthroughFunction(RowFunction):
    def on_message(self, message, output, ctx):
        output.add_message(
            Message(
                message_id="out",
                stream_id=message.stream_id,
                payload=message.payload,
            )
        )


class TimerFunction(RowFunction):
    def on_message(self, message, output, ctx):
        output.add_timer(trigger_timestamp=42, event_timestamp=10, stream_id="t")

    def on_timer(self, timer, output, ctx):
        output.add_message(Message(message_id="from-timer", stream_id="out"))


class StatefulFunction(RowFunction):
    """Reads/writes YSON internal state."""

    def on_message(self, message, output, ctx):
        state = ctx.state("my-state", message)
        data = state.get_or_default({"count": 0})
        data["count"] += 1
        state.set(data)


class ExternalStatefulFunction(RowFunction):
    """Reads/writes external state."""

    def on_message(self, message, output, ctx):
        state = ctx.external_state("/ext", message)
        builder = state.to_builder()
        builder.set("val", (state.get("val") or 0) + 1)
        state.set(builder.finish())


class ParameterFunction(RowFunction):
    """Emits parameter value as a message."""

    def on_message(self, message, output, ctx):
        v = ctx.parameters.get("key", "missing")
        builder = ctx.message_builder("out")
        builder.set("data", v)
        output.add_message(builder.finish())


class WatermarkFunction(RowFunction):
    """Emits the input and reported minimum watermarks."""

    def on_message(self, message, output, ctx):
        builder = ctx.message_builder("out")
        builder.set("wm", ctx.min_watermark)
        builder.set("input_wm", ctx.min_input_watermark)
        builder.set("reported_wm", ctx.min_reported_watermark)
        output.add_message(builder.finish())


class SystemWatermarkFunction(RowFunction):
    """Emits the system watermark of the input stream as a message field."""

    def on_message(self, message, output, ctx):
        builder = ctx.message_builder("out")
        builder.set("wm", ctx.system_watermark("input"))
        output.add_message(builder.finish())


# -- build_key tests --


def test_build_key():
    h = ComputationHarness(
        PassthroughFunction(),
        streams={"s": schema(x="string")},
        key_schema=schema(a="string", b="int64"),
    )
    key = h.build_key(a="foo", b=42)
    assert isinstance(key, Payload)
    assert key.get("a") == b"foo"
    assert key.get("b") == 42


# -- build_message tests --


def test_build_message_fields():
    h = ComputationHarness(
        PassthroughFunction(),
        streams={"input": schema(x="string", y="int64")},
    )
    msg = h.build_message("input", x="hello", y=7, event_timestamp=100)
    assert isinstance(msg, ExtendedMessage)
    assert msg.stream_id == "input"
    assert msg.event_timestamp == 100
    assert msg.payload["x"] == "hello"
    assert msg.payload["y"] == 7


def test_build_message_with_key():
    h = ComputationHarness(
        PassthroughFunction(),
        streams={"input": schema(x="string")},
        key_schema=schema(k="string"),
    )
    key = h.build_key(k="abc")
    msg = h.build_message("input", key=key, x="val")
    assert msg.key is key


def test_build_message_unknown_stream_raises():
    h = ComputationHarness(
        PassthroughFunction(),
        streams={"input": schema(x="string")},
    )
    with pytest.raises(ValueError, match="Unknown stream"):
        h.build_message("nonexistent", x="val")


def test_build_message_mapping_uses_raw_stream_values():
    stream_schema = schema(data="string", amount="double", event_timestamp="int64")
    observed = []

    def handler(message, output, ctx):
        observed.append((message.payload.get_raw("data"), message.payload.get_raw("amount")))
        assert message.payload["event_timestamp"] == 5
        assert message.event_timestamp == 100

    h = ComputationHarness(handler, streams={"input": stream_schema})
    raw_bytes = b"\x80\x81\x82"
    message = h.build_message(
        "input", {"data": raw_bytes, "amount": 2**53 + 1, "event_timestamp": 5}, event_timestamp=100
    )

    h.process([message])

    ((data, amount),) = observed
    assert type(data) is bytes
    assert data == raw_bytes
    assert type(amount) is float
    assert amount == 9007199254740992.0


def test_build_timer():
    h = ComputationHarness(
        PassthroughFunction(),
        streams={"s": schema(x="string")},
        key_schema=schema(k="string"),
    )
    key = h.build_key(k="abc")
    timer = h.build_timer(key=key, trigger_timestamp=999, stream_id="t", event_timestamp=10)
    assert isinstance(timer, Timer)
    assert timer.trigger_timestamp == 999
    assert timer.event_timestamp == 10
    assert timer.stream_id == "t"
    assert timer.key is key


# -- _patch_binary_values tests --


def test_patch_binary_values_non_utf8():
    from yt.yt.flow.library.python.companion.row import PayloadBuilder

    s = schema(data="string")
    builder = PayloadBuilder(s)
    raw = b"\x80\x81\x82"
    builder.set("data", raw)
    payload = builder.finish()
    _patch_binary_values(payload, {"data": raw})
    assert isinstance(payload.row.values[0].value, bytearray)


def test_patch_binary_values_valid_utf8_untouched():
    from yt.yt.flow.library.python.companion.row import PayloadBuilder

    s = schema(data="string")
    builder = PayloadBuilder(s)
    raw = "hello".encode()
    builder.set("data", raw)
    payload = builder.finish()
    _patch_binary_values(payload, {"data": raw})
    assert isinstance(payload.row.values[0].value, bytes)


# -- processing() tests --


def test_processing_passthrough():
    h = ComputationHarness(
        PassthroughFunction(),
        streams={"input": schema(x="string")},
    )
    msg = h.build_message("input", x="hello")

    with h.processing([msg]) as r:
        assert len(r.messages) == 1
        assert r.messages[0].stream_id == "input"
        assert r.transform_results == h.process([msg]).transform_results


@pytest.mark.parametrize("source", [False, True])
def test_process_explicit_batch_handler(source):
    def handler(events, output, ctx):
        output.emit("output", {"count": len(events)})

    h = ComputationHarness(
        handler, mode="batch", source=source, streams={"input": schema(), "output": schema(count="int64")}
    )
    messages = [h.build_message("input"), h.build_message("input")]
    result = h.process(messages)
    assert [message.payload["count"] for message in result.messages] == [2]
    assert result.transform_results[0].parent_ids == [message.message_id for message in messages]


def test_processing_provides_http_clients():
    class ClientCapturingFunction(RowFunction):
        def __init__(self):
            self.http_client = None
            self.https_client = None

        def on_message(self, message, output, ctx):
            self.http_client = ctx.http_client
            self.https_client = ctx.https_client

    function = ClientCapturingFunction()
    h = ComputationHarness(function, streams={"input": schema(x="string")})
    msg = h.build_message("input", x="hello")

    with h.processing([msg]):
        assert isinstance(function.http_client, HttpClient)
        assert isinstance(function.https_client, HttpClient)


def test_processing_timers():
    h = ComputationHarness(
        TimerFunction(),
        streams={"input": schema(x="string"), "out": schema(x="string")},
    )
    msg = h.build_message("input", x="hello")

    with h.processing([msg]) as r:
        assert len(r.timers) == 1
        assert r.timers[0].trigger_timestamp == 42


def test_processing_on_timer():
    h = ComputationHarness(
        TimerFunction(),
        streams={"input": schema(x="string"), "out": schema(x="string")},
        key_schema=schema(k="string"),
    )
    key = h.build_key(k="a")
    timer = h.build_timer(key=key, trigger_timestamp=42, stream_id="t")

    with h.processing(timers=[timer]) as r:
        assert len(r.messages) == 1
        assert r.messages[0].message_id == "from-timer"


def test_processing_watermarks():
    h = ComputationHarness(
        WatermarkFunction(),
        streams={"input": schema(x="string"), "out": schema(wm="uint64", input_wm="uint64", reported_wm="uint64")},
    )
    msg = h.build_message("input", x="hello")

    with h.processing([msg], watermarks={"input": 100, "out": 200}) as r:
        assert len(r.messages) == 1
        assert r.messages[0].payload["wm"] == 100
        assert r.messages[0].payload["input_wm"] == 100
        assert r.messages[0].payload["reported_wm"] == 100


@pytest.mark.parametrize(
    "input_streams, watermarks, min_watermark, min_reported_watermark",
    [
        (["input"], {"input": 901, "timer": 0}, 901, 0),
        # An input stream without a watermark counts as 0.
        (["input", "timer"], {"input": 200}, 0, 200),
        (["timer"], {"input": 200, "timer": 100}, 100, 100),
        # A computation without input streams gets 2**64 - 1, as in C++.
        ([], {"input": 200}, 2**64 - 1, 200),
        (["input"], {"input": 2**64 - 1}, 2**64 - 1, 2**64 - 1),
        (None, {}, 0, 0),
    ],
)
def test_processing_min_watermark_over_input_streams(input_streams, watermarks, min_watermark, min_reported_watermark):
    h = ComputationHarness(
        WatermarkFunction(),
        streams={
            "input": schema(x="string"),
            "timer": schema(x="string"),
            "out": schema(wm="uint64", input_wm="uint64", reported_wm="uint64"),
        },
        input_streams=input_streams,
    )
    msg = h.build_message("input", x="hello")

    with h.processing([msg], watermarks=watermarks) as r:
        assert r.messages[0].payload["wm"] == min_watermark
        assert r.messages[0].payload["input_wm"] == min_watermark
        assert r.messages[0].payload["reported_wm"] == min_reported_watermark


@pytest.mark.parametrize("input_streams, expected", [(None, 500), ([], 2**64 - 1)])
def test_source_min_watermark(input_streams, expected):
    h = ComputationHarness(
        WatermarkFunction(),
        source=True,
        streams={"source": schema(x="string"), "out": schema(wm="uint64", input_wm="uint64", reported_wm="uint64")},
        input_streams=input_streams,
    )
    msg = h.build_message("source", x="hello")

    with h.processing([msg], watermarks={"source": 500}) as result:
        (message,) = result.messages
        assert message.payload["wm"] == message.payload["input_wm"] == expected
        assert message.payload["reported_wm"] == 500


def test_rejects_unknown_input_stream():
    with pytest.raises(ValueError, match="clicks"):
        ComputationHarness(
            WatermarkFunction(),
            streams={"input": schema(x="string")},
            input_streams=["clicks"],
        )


def test_processing_system_watermarks():
    h = ComputationHarness(
        SystemWatermarkFunction(),
        streams={"input": schema(x="string"), "out": schema(wm="int64")},
    )
    msg = h.build_message("input", x="hello")

    with h.processing([msg], watermarks={"input": 100}, system_watermarks={"input": 110}) as r:
        assert len(r.messages) == 1
        assert r.messages[0].payload["wm"] == 110


def test_processing_parameters():
    h = ComputationHarness(
        ParameterFunction(),
        streams={"input": schema(x="string"), "out": schema(data="string")},
        parameters={"key": "myvalue"},
    )
    msg = h.build_message("input", x="hello")

    with h.processing([msg]) as r:
        assert r.messages[0].payload["data"] == "myvalue"


def test_processing_internal_state_yson():
    h = ComputationHarness(
        StatefulFunction(),
        streams={"input": schema(x="string")},
        key_schema=schema(k="string"),
        internal_states={"my-state"},
    )
    key = h.build_key(k="a")
    msg = h.build_message("input", key=key, x="hello")

    with h.processing([msg]) as r:
        assert r.internal_state("my-state", key)["count"] == 1


def test_processing_internal_state_prepopulated_dict():
    h = ComputationHarness(
        StatefulFunction(),
        streams={"input": schema(x="string")},
        key_schema=schema(k="string"),
        internal_states={"my-state"},
    )
    key = h.build_key(k="a")
    msg = h.build_message("input", key=key, x="hello")

    with h.processing([msg], internal_states={"my-state": {key: {"count": 10}}}) as r:
        assert r.internal_state("my-state", key)["count"] == 11


def test_processing_internal_state_prepopulated_bytes():
    import yt.yson as yson

    h = ComputationHarness(
        StatefulFunction(),
        streams={"input": schema(x="string")},
        key_schema=schema(k="string"),
        internal_states={"my-state"},
    )
    key = h.build_key(k="a")
    msg = h.build_message("input", key=key, x="hello")
    raw = yson.dumps({"count": 5})

    with h.processing([msg], internal_states={"my-state": {key: raw}}) as r:
        assert r.internal_state("my-state", key)["count"] == 6


def test_processing_internal_state_prepopulated_state_object():
    import yt.yson as yson

    h = ComputationHarness(
        StatefulFunction(),
        streams={"input": schema(x="string")},
        key_schema=schema(k="string"),
        internal_states={"my-state"},
    )
    key = h.build_key(k="a")
    msg = h.build_message("input", key=key, x="hello")
    state_obj = State(reset=False, state=yson.dumps({"count": 99}))

    with h.processing([msg], internal_states={"my-state": {key: state_obj}}) as r:
        assert r.internal_state("my-state", key)["count"] == 100


def test_processing_external_state():
    h = ComputationHarness(
        ExternalStatefulFunction(),
        streams={"input": schema(x="string")},
        key_schema=schema(k="string"),
        external_states={"/ext": schema(val="int64")},
    )
    key = h.build_key(k="a")
    msg = h.build_message("input", key=key, x="hello")

    with h.processing([msg]) as r:
        assert r.external_state("/ext", key)["val"] == 1


def test_processing_external_state_prepopulated():
    from yt.yt.flow.library.python.companion.row import PayloadBuilder

    h = ComputationHarness(
        ExternalStatefulFunction(),
        streams={"input": schema(x="string")},
        key_schema=schema(k="string"),
        external_states={"/ext": schema(val="int64")},
    )
    key = h.build_key(k="a")
    msg = h.build_message("input", key=key, x="hello")
    pre = PayloadBuilder(schema(val="int64")).set("val", 10).finish()

    with h.processing([msg], external_states={"/ext": {key: pre}}) as r:
        assert r.external_state("/ext", key)["val"] == 11


def test_multi_step_stateful():
    def handler(message, output, ctx):
        data = ctx.state("my-state", message).get_or_default({"count": 0})
        data["count"] += 1

    h = ComputationHarness(
        handler,
        streams={"input": schema(x="string")},
        key_schema=schema(k="string"),
        internal_states={"my-state"},
    )
    key = h.build_key(k="a")
    msg = h.build_message("input", key=key, x="hello")

    first = h.process([msg])
    second = h.process([msg], internal_states={"my-state": {key: first.internal_state_raw("my-state", key)}})

    assert first.internal_state("my-state", key)["count"] == 1
    assert second.internal_state("my-state", key)["count"] == 2


# -- State coercion tests --


def test_coerce_internal_state_unsupported():
    with pytest.raises(TypeError, match="Cannot coerce"):
        ComputationHarness._coerce_internal_state(12345)


def test_coerce_external_state_unsupported():
    with pytest.raises(TypeError, match="Cannot coerce"):
        ComputationHarness._coerce_external_state("bad")


def test_coerce_internal_state_protobuf_like():
    class FakeProto:
        def SerializeToString(self):
            return b"proto-bytes"

    state = ComputationHarness._coerce_internal_state(FakeProto())
    assert isinstance(state, State)
    assert state.state == b"proto-bytes"
    assert state.reset is False


# -- Swift-map hosting tests --


class MergingBatchFunction(BatchFunction):
    """Emits one message attributed to the whole batch."""

    def on_messages(self, messages, output, ctx):
        output.add_message(
            Message(
                message_id="merged",
                stream_id=messages[0].stream_id,
                payload=messages[0].payload,
            )
        )


def _swift_map_harness(parameters=None):
    return ComputationHarness(
        MergingBatchFunction(),
        streams={"input": schema(x="string")},
        parameters=parameters,
        swift_map=True,
    )


def test_swift_map_rejects_merged_group_without_the_flag():
    h = _swift_map_harness()
    msgs = [h.build_message("input", x="a"), h.build_message("input", x="b")]

    with pytest.raises(ValueError, match="allow_batching_with_relaxed_guarantees"):
        with h.processing(msgs):
            pass


def test_swift_map_allows_merged_group_when_batching_is_allowed():
    h = _swift_map_harness({"allow_batching_with_relaxed_guarantees": True})
    msgs = [h.build_message("input", x="a"), h.build_message("input", x="b")]

    with h.processing(msgs) as r:
        assert len(r.messages) == 1


def test_swift_map_allows_single_parent_group():
    h = _swift_map_harness()

    with h.processing([h.build_message("input", x="a")]) as r:
        assert len(r.messages) == 1


def test_swift_map_rejects_input_timers():
    h = _swift_map_harness()
    timer = h.build_timer(key=h.build_key(), trigger_timestamp=1)

    with pytest.raises(ValueError, match="only messages"):
        with h.processing(timers=[timer]):
            pass


def test_swift_map_rejects_set_timers():
    h = ComputationHarness(
        TimerFunction(),
        streams={"input": schema(x="string"), "out": schema(x="string")},
        swift_map=True,
    )

    with pytest.raises(ValueError, match="timers are not supported"):
        with h.processing([h.build_message("input", x="a")]):
            pass


@pytest.mark.parametrize("distribute", [False, True])
def test_swift_map_rejects_parentless_group(distribute):
    def handler(message, output, ctx):
        output.set_parent_ids([]).add_message(
            Message(message_id="orphan", stream_id=message.stream_id), distribute=distribute
        )

    h = ComputationHarness(
        handler,
        streams={"input": schema(x="string")},
        swift_map=True,
    )

    with pytest.raises(ValueError, match="^Parent ids are empty$"):
        with h.processing([h.build_message("input", x="a")]):
            pass


def test_default_mode_exempts_merged_groups():
    h = ComputationHarness(
        MergingBatchFunction(),
        streams={"input": schema(x="string")},
    )
    msgs = [h.build_message("input", x="a"), h.build_message("input", x="b")]

    with h.processing(msgs) as r:
        assert len(r.messages) == 1
