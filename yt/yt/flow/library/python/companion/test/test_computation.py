"""Tests for computation classes."""

from yt.yson import YsonBoolean, YsonEntity
from yt.yt.flow.library.python.companion._api import Pipeline
from yt.yt.flow.library.python.companion.computation import (
    AddMessageOptions,
    BatchFunction,
    Computation,
    MessageIdSuffix,
    MessageIdSuffixMode,
    RootCollector,
    RowFunction,
    SourceComputation,
    TransformResult,
)
from yt.yt.flow.library.python.companion.context import (
    ReadOnlyExternalStateError,
)
from yt.yt.flow.library.python.companion.row import (
    ExtendedMessage,
    Message,
    PayloadBuilder,
    Timer,
    Visit,
)
from yt.yt.flow.library.python.companion.test_harness import (
    ComputationHarness,
    schema,
)

import pytest

from functools import wraps


@pytest.fixture
def output_proto_module():
    from yt.yt.flow.library.python.companion._proto_compat import ensure_proto_imports

    ensure_proto_imports()
    from yt.flow.library.cpp.companion.proto import companion_service_pb2
    from yt.flow.library.cpp.common.proto import message_pb2

    class ProtoModule:
        TMessage = message_pb2.TMessage
        TMessageIdSuffix = companion_service_pb2.TMessageIdSuffix
        TNewTimer = companion_service_pb2.TNewTimer
        TResponseData = companion_service_pb2.TResponseData
        TState = companion_service_pb2.TState
        TStateItem = companion_service_pb2.TStateItem

    return ProtoModule


class PassthroughRowFunction(RowFunction):
    """Passes every message through to output."""

    def on_message(self, message, output, ctx):
        output.add_message(
            Message(
                message_id=message.message_id,
                stream_id=message.stream_id,
                payload=message.payload,
            )
        )


class FilteringRowFunction(RowFunction):
    """Only passes messages with stream_id == 'keep'."""

    def on_message(self, message, output, ctx):
        if message.stream_id == "keep":
            output.add_message(
                Message(
                    message_id=message.message_id,
                    stream_id=message.stream_id,
                    payload=message.payload,
                )
            )


class TimerRowFunction(RowFunction):
    """Adds a timer for each message."""

    def on_message(self, message, output, ctx):
        output.add_timer(trigger_timestamp=1000, event_timestamp=500, stream_id="timer-stream")

    def on_timer(self, timer, output, ctx):
        output.add_message(Message(message_id="from-timer", stream_id="output"))


class SimpleBatchFunction(BatchFunction):
    """Collects all messages into a single output."""

    def on_messages(self, messages, output, ctx):
        for m in messages:
            output.add_message(Message(message_id=m.message_id, stream_id="out"))


class DistributeRowFunction(RowFunction):
    """Emits every message twice: once distributed, once not."""

    def on_message(self, message, output, ctx):
        output.add_message(
            Message(message_id=message.message_id, stream_id="out"),
            distribute=True,
        )
        output.add_message(
            Message(message_id="dup_" + message.message_id, stream_id="out"),
            distribute=False,
        )


class TestRootCollector:
    def test_set_parent_ids_string(self):
        collector = RootCollector()
        output = collector.set_parent_ids("msg-1")
        output.add_message(Message(message_id="out-1"))

        results = collector.collect_results()
        assert len(results) == 1
        assert results[0].parent_ids == ["msg-1"]
        assert len(results[0].messages) == 1

    def test_set_parent_ids_list(self):
        collector = RootCollector()
        output = collector.set_parent_ids(["msg-1", "msg-2"])
        output.add_message(Message(message_id="out-1"))

        results = collector.collect_results()
        assert results[0].parent_ids == ["msg-1", "msg-2"]

    def test_multiple_collectors(self):
        collector = RootCollector()
        out1 = collector.set_parent_ids("msg-1")
        out1.add_message(Message(message_id="out-1"))
        out2 = collector.set_parent_ids("msg-2")
        out2.add_message(Message(message_id="out-2"))

        results = collector.collect_results()
        assert len(results) == 2

    def test_add_message_options_recorded(self):
        collector = RootCollector()
        output = collector.set_parent_ids("msg-1")
        output.add_message(
            Message(message_id="out-1"),
            AddMessageOptions(
                distribute=False,
                message_id_suffix=MessageIdSuffix.payload_hash(),
            ),
        )

        result = collector.collect_results()[0]
        assert result.distribute == [False]
        assert result.message_id_suffixes[0].mode == MessageIdSuffixMode.PAYLOAD_HASH

    def test_user_defined_message_id_suffix_must_not_be_empty(self):
        with pytest.raises(ValueError, match="must not be empty"):
            MessageIdSuffix.user_defined("")

    @pytest.mark.parametrize(
        "factory, message",
        [
            (lambda: MessageIdSuffix.user_defined(b"key"), "value must be a str"),
            (lambda: AddMessageOptions(distribute=1), "distribute must be a bool"),
            (lambda: AddMessageOptions(message_id_suffix=None), "message_id_suffix must be a MessageIdSuffix"),
        ],
    )
    def test_message_id_suffix_options_validate_types(self, factory, message):
        with pytest.raises(TypeError, match=message):
            factory()

    def test_add_message_validates_options_before_mutating_result(self):
        collector = RootCollector()
        output = collector.set_parent_ids("msg-1")

        with pytest.raises(TypeError, match="options must be AddMessageOptions or bool"):
            output.add_message(Message(message_id="out-1"), None)

        assert collector.collect_results()[0].messages == []

    def test_message_id_suffix_serialized(self, output_proto_module):
        from yt.yt.flow.library.python.companion.context import ResponseContext
        from yt.yt.flow.library.python.companion.proto_mapper import map_process_batch_response
        from yt.yt.flow.library.python.companion.stream import StreamIdsMapping, StreamSpecs

        result = TransformResult(
            parent_ids=["msg-1"],
            messages=[Message(message_id="out-1")],
            distribute=[True],
            message_id_suffixes=[MessageIdSuffix.user_defined("semantic-key")],
        )
        data = map_process_batch_response(
            StreamSpecs(StreamIdsMapping(), []),
            ResponseContext(transform_results=[result]),
            output_proto_module,
        )

        suffix = data.output[0].message_id_suffixes[0]
        assert suffix.mode == output_proto_module.TMessageIdSuffix.MIS_USER_DEFINED
        assert suffix.user_defined == b"semantic-key"

    def test_add_timer(self):
        collector = RootCollector()
        output = collector.set_parent_ids("msg-1")
        output.add_timer(trigger_timestamp=100, event_timestamp=50, stream_id="s1")

        results = collector.collect_results()
        assert len(results[0].timers) == 1
        assert results[0].timers[0].trigger_timestamp == 100


class TestComputation:
    def _make_request_ctx(self, messages=None, timers=None, visits=None, output_schema=None):
        """Helper to create a minimal RequestContext."""
        from yt.yt.flow.library.python.companion.context import RequestContext
        from yt.yt.flow.library.python.companion.job import Job
        from yt.yt.flow.library.python.companion.stream import (
            StreamIdsMapping,
            StreamSpecs,
            RawStream,
        )

        mapping = StreamIdsMapping({"input": 0, "output": 1})
        specs = StreamSpecs(mapping, [RawStream("input"), RawStream("output", output_schema)])

        job = Job(
            job_id="test-job",
            computation_id="test-comp",
            stream_specs=specs,
            static_spec={},
        )

        return RequestContext(
            job_id="test-job",
            request_id="test-req",
            computation_id="test-comp",
            messages=messages or [],
            timers=timers or [],
            visits=visits or [],
            stream_specs=specs,
            job=job,
        )

    def test_row_function_passthrough(self):
        comp = Computation(
            computation_id="test",
            process_function=PassthroughRowFunction(),
        )
        assert comp.function_type == "Row"
        assert comp.computation_type == "Transform"

        messages = [
            ExtendedMessage(message_id="m1", stream_id="input"),
            ExtendedMessage(message_id="m2", stream_id="input"),
        ]
        ctx = self._make_request_ctx(messages=messages)
        response = comp.do_process(ctx)

        assert len(response.transform_results) == 2
        assert response.transform_results[0].messages[0].message_id == "m1"
        assert response.transform_results[1].messages[0].message_id == "m2"

    def test_row_function_filtering(self):
        comp = Computation(
            computation_id="test",
            process_function=FilteringRowFunction(),
        )

        messages = [
            ExtendedMessage(message_id="m1", stream_id="keep"),
            ExtendedMessage(message_id="m2", stream_id="drop"),
            ExtendedMessage(message_id="m3", stream_id="keep"),
        ]
        ctx = self._make_request_ctx(messages=messages)
        response = comp.do_process(ctx)

        # Only messages with stream_id="keep" produce output.
        non_empty = [r for r in response.transform_results if r.messages]
        assert len(non_empty) == 2

    def test_row_function_with_timers(self):
        comp = Computation(
            computation_id="test",
            process_function=TimerRowFunction(),
        )

        messages = [ExtendedMessage(message_id="m1", stream_id="input")]
        timers = [Timer(message_id="t1")]
        ctx = self._make_request_ctx(messages=messages, timers=timers)
        response = comp.do_process(ctx)

        # Message produces a timer, timer produces a message.
        results = response.transform_results
        assert any(r.timers for r in results)
        assert any(r.messages for r in results)

    def test_batch_function(self):
        comp = Computation(
            computation_id="test",
            process_function=SimpleBatchFunction(),
        )
        assert comp.function_type == "Batch"

        messages = [
            ExtendedMessage(message_id="m1"),
            ExtendedMessage(message_id="m2"),
            ExtendedMessage(message_id="m3"),
        ]
        ctx = self._make_request_ctx(messages=messages)
        response = comp.do_process(ctx)

        # Batch produces one group with all parent IDs.
        assert len(response.transform_results) == 1
        assert len(response.transform_results[0].messages) == 3

    def test_empty_messages(self):
        comp = Computation(
            computation_id="test",
            process_function=PassthroughRowFunction(),
        )
        ctx = self._make_request_ctx(messages=[])
        response = comp.do_process(ctx)
        assert len(response.transform_results) == 0

    def test_plain_function_row(self):
        """Test that a plain function with 'message' param works as RowFunction."""

        def my_fn(message, output, ctx):
            output.add_message(Message(message_id=message.message_id, stream_id="out"))

        comp = Computation(computation_id="test", process_function=my_fn)
        assert comp.function_type == "Row"

        messages = [ExtendedMessage(message_id="m1", stream_id="input")]
        ctx = self._make_request_ctx(messages=messages)
        response = comp.do_process(ctx)
        assert len(response.transform_results) == 1
        assert response.transform_results[0].messages[0].message_id == "m1"

    def test_plain_function_batch(self):
        """Test that a plain function with 'messages' param works as BatchFunction."""

        def my_batch_fn(messages, output, ctx):
            for m in messages:
                output.add_message(Message(message_id=m.message_id, stream_id="out"))

        comp = Computation(computation_id="test", process_function=my_batch_fn)
        assert comp.function_type == "Batch"

        messages = [
            ExtendedMessage(message_id="m1"),
            ExtendedMessage(message_id="m2"),
        ]
        ctx = self._make_request_ctx(messages=messages)
        response = comp.do_process(ctx)
        assert len(response.transform_results) == 1
        assert len(response.transform_results[0].messages) == 2

    def test_explicit_mode_changes_dispatch(self):
        pipeline = Pipeline()

        @pipeline.computation("batch", mode="batch", source=True)
        def batch(events, output, ctx):
            for event in events:
                output.add_message(Message(message_id=event.message_id))

        def row(messages, output, ctx):
            output.add_message(Message(message_id=messages.message_id))

        pipeline.add("row", row, mode="row")
        request = self._make_request_ctx(messages=[ExtendedMessage(message_id="m1"), ExtendedMessage(message_id="m2")])
        batch_result = pipeline.context.get_computation("batch").do_process(request).transform_results
        row_result = pipeline.context.get_computation("row").do_process(request).transform_results
        assert [result.parent_ids for result in batch_result] == [["m1", "m2"]]
        assert [result.parent_ids for result in row_result] == [["m1"], ["m2"]]
        assert [message.message_id for message in batch_result[0].messages] == ["m1", "m2"]
        assert [result.messages[0].message_id for result in row_result] == ["m1", "m2"]

    @pytest.mark.parametrize("with_row_callback", [False, True])
    def test_class_mode_is_inferred_before_construction(self, with_row_callback):
        class Handler(BatchFunction):
            def __init__(self):
                self.on_message = (lambda message, output, ctx: None) if with_row_callback else None

            def on_messages(self, events, output, ctx):
                output.add_message(Message(message_id=str(len(events))))

        pipeline = Pipeline()
        pipeline.add("test", Handler)
        computation = pipeline.context.get_computation("test")
        request = self._make_request_ctx(messages=[ExtendedMessage(message_id="m1"), ExtendedMessage(message_id="m2")])
        [result] = computation.do_process(request).transform_results
        assert result.parent_ids == ["m1", "m2"]
        [message] = result.messages
        assert message.message_id == "2"

        if with_row_callback:
            pipeline.add("row", Handler, mode="row")
            assert pipeline.context.get_computation("row").do_process(request).transform_results == []
        else:
            with pytest.raises(ValueError, match="on_message must be callable"):
                pipeline.add("row", Handler, mode="row")

    @pytest.mark.parametrize("registration", ["class", "instance", "explicit-low-level"])
    def test_duck_typed_row_handler_with_visit_and_no_timer(self, registration):
        class Handler:
            def __init__(self, prefix="class"):
                self.prefix = prefix

            def on_message(self, message, output, ctx):
                output.add_message(Message(message_id=f"{self.prefix}-{message.message_id}"))

            def on_visit(self, visit, output, ctx):
                output.for_parents([visit]).add_message(Message(message_id=f"{self.prefix}-{visit.message_id}"))

        handler = Handler if registration == "class" else Handler(registration)
        explicit_type = "Row" if registration == "explicit-low-level" else None
        computation = Computation("test", handler, function_type=explicit_type)
        request = self._make_request_ctx(
            messages=[ExtendedMessage(message_id="m1")],
            timers=[Timer(message_id="t1")],
            visits=[Visit(message_id="v1")],
        )
        results = computation.do_process(request).transform_results
        assert [result.parent_ids for result in results] == [["m1"], ["v1"]]
        assert [result.messages[0].message_id for result in results] == [f"{registration}-m1", f"{registration}-v1"]

    def test_decorated_row_callback_accepts_runtime_signature(self):
        def emit_result(callback):
            @wraps(callback)
            def wrapper(self, message, output, ctx):
                output.add_message(callback(self, message))

            return wrapper

        class Handler(RowFunction):
            @emit_result
            def on_message(self, message):
                return Message(message_id=message.message_id)

        pipeline = Pipeline()
        pipeline.add("test", Handler())
        request = self._make_request_ctx(messages=[ExtendedMessage(message_id="input")])
        results = pipeline.context.get_computation("test").do_process(request).transform_results
        assert [message.message_id for message in results[0].messages] == ["input"]

    def test_explicit_low_level_mode_rejects_async_callback(self):
        class Handler:
            async def on_message(self, message, output, ctx):
                pass

        with pytest.raises(ValueError, match="on_message must be a synchronous handler"):
            Computation("test", Handler(), function_type="Row")

    @pytest.mark.parametrize("registration", ["pipeline-row", "low-level", "pipeline-batch", "harness"])
    def test_synchronous_wrapper_cannot_drop_async_handler(self, registration):
        def traced(callback):
            @wraps(callback)
            def wrapper(*args, **kwargs):
                return callback(*args, **kwargs)

            return wrapper

        class Handler(RowFunction):
            @traced
            async def on_message(self, message, output, ctx):
                output.add_message(Message(message_id=message.message_id))

        @traced
        async def batch(events, output, ctx):
            for event in events:
                output.add_message(Message(message_id=event.message_id))

        message = ExtendedMessage(message_id="input", stream_id="input")
        if registration == "harness":
            harness = ComputationHarness(batch, mode="batch", streams={"input": schema()})
            with pytest.raises(TypeError, match="Flow handlers must complete synchronously"):
                harness.process([message])
            return

        if registration == "low-level":
            computation = Computation("test", Handler(), function_type="Row")
        else:
            pipeline = Pipeline()
            if registration == "pipeline-row":
                pipeline.add("test", Handler(), mode="row")
            else:
                pipeline.add("test", batch, mode="batch")
            computation = pipeline.context.get_computation("test")

        with pytest.raises(TypeError, match="Flow handlers must complete synchronously"):
            computation.do_process(self._make_request_ctx(messages=[message]))

    @pytest.mark.parametrize("async_generator", [False, True])
    def test_generator_handlers_are_rejected(self, async_generator):
        def generator(message, output, ctx):
            yield message

        async def async_generator_handler(message, output, ctx):
            yield message

        handler = async_generator_handler if async_generator else generator
        with pytest.raises(ValueError, match="Handler must be a synchronous handler"):
            Pipeline().add("test", handler)

        @wraps(handler)
        def wrapped(message, output, ctx):
            return handler(message, output, ctx)

        harness = ComputationHarness(wrapped, streams={"input": schema()})
        with pytest.raises(TypeError, match="Flow handlers must complete synchronously"):
            harness.process([harness.build_message("input")])

    @pytest.mark.parametrize("as_class", [False, True])
    def test_duck_typed_batch_handler_with_timers_and_no_visit(self, as_class):
        class Handler:
            def on_messages(self, events, output, ctx):
                for event in events:
                    output.add_message(Message(message_id=event.message_id))

            def on_timers(self, timers, output, ctx):
                for timer in timers:
                    output.for_parents([timer]).add_message(Message(message_id=timer.message_id))

        computation = Computation("test", Handler if as_class else Handler())
        request = self._make_request_ctx(
            messages=[ExtendedMessage(message_id="m1"), ExtendedMessage(message_id="m2")],
            timers=[Timer(message_id="t1"), Timer(message_id="t2")],
            visits=[Visit(message_id="v1")],
        )
        results = computation.do_process(request).transform_results
        assert [result.parent_ids for result in results] == [["m1", "m2"], ["t1"], ["t2"]]
        assert [[message.message_id for message in result.messages] for result in results] == [
            ["m1", "m2"],
            ["t1"],
            ["t2"],
        ]

    def test_emit_matches_builder_with_parent_scope_and_metadata(self, output_proto_module):
        from yt.yt.flow.library.python.companion.proto_mapper import map_process_batch_response

        fields = {
            "event_timestamp": 41,
            "system_timestamp": 42,
            "distribute": True,
            "message_id_suffix": "payload suffix",
        }
        suffix = MessageIdSuffix.user_defined("stable-id")

        def emit(events, output, ctx):
            child = output.for_parents(event for event in events[1:])
            child.emit(
                "output", fields, event_timestamp=51, system_timestamp=52, distribute=False, message_id_suffix=suffix
            )
            child.emit("output", {"event_timestamp": 100})
            output.for_parents(events[:1]).emit("output", {})

        def build(events, output, ctx):
            child = output.set_parent_ids([event.message_id for event in events[1:]])
            builder = ctx.message_builder("output")
            for column, value in fields.items():
                builder.set(column, value)
            builder.set_event_timestamp(51).set_system_timestamp(52)
            child.add_message(builder.finish(), AddMessageOptions(distribute=False, message_id_suffix=suffix))
            child.add_message(builder.set("event_timestamp", 100).finish())
            output.set_parent_ids([events[0].message_id]).add_message(builder.finish())

        def run(handler):
            pipeline = Pipeline()
            pipeline.add("test", handler, mode="batch")
            response = pipeline.context.get_computation("test").do_process(request)
            return map_process_batch_response(request.stream_specs, response, output_proto_module)

        request = self._make_request_ctx(
            messages=[ExtendedMessage(message_id=f"m{index}") for index in range(3)],
            output_schema=schema(
                event_timestamp="int64", system_timestamp="int64", distribute="boolean", message_id_suffix="string"
            ),
        )
        actual = run(emit)
        expected = run(build)
        assert actual == expected
        assert [list(group.parent_ids) for group in actual.output] == [[b"m1", b"m2"], [b"m0"]]
        assert list(actual.output[0].distribute) == [False, True]
        assert actual.output[0].messages[0].event_timestamp == 51
        assert actual.output[0].messages[0].system_timestamp == 52
        assert actual.output[0].message_id_suffixes[0].user_defined == b"stable-id"

    def test_emit_rejects_unknown_streams_and_columns_without_appending(self):
        def handler(message, output, ctx):
            with pytest.raises(ValueError, match="Unknown streamId: unknown"):
                output.emit("unknown", {})
            with pytest.raises(ValueError, match="Column not found: unknown"):
                output.emit("output", {"value": 100, "unknown": 200})
            output.emit("output", {"value": 300})

        request = self._make_request_ctx(
            messages=[ExtendedMessage(message_id="m1")], output_schema=schema(value="int64")
        )
        [result] = Computation("test", handler).do_process(request).transform_results
        assert [message.payload["value"] for message in result.messages] == [300]

    @pytest.mark.parametrize(
        "column,invalid", [("signed", -(1 << 63) - 1), ("signed", 1 << 63), ("unsigned", -1), ("unsigned", 1 << 64)]
    )
    @pytest.mark.parametrize("use_scalar", [False, True])
    def test_emit_rejects_integer_overflow_before_queuing(self, column, invalid, use_scalar):
        from yt.yt.flow.library.python.companion.stream import RawStream

        class IntegerScalar:
            def __init__(self, value):
                self.value = value

            def __index__(self):
                return self.value

        integer = IntegerScalar if use_scalar else int

        def handler(message, output, ctx):
            with pytest.raises(OverflowError, match=column):
                output.emit("output", {"other": 10, column: integer(invalid)})
            output.emit("output", {"signed": integer(-(1 << 63)), "unsigned": integer(0)})
            output.emit("output", {"signed": integer((1 << 63) - 1), "unsigned": integer((1 << 64) - 1)})
            output.emit("output", {"signed": True, "unsigned": YsonBoolean(False)})
            output.emit("output", {"signed": None, "unsigned": None})

        row_schema = schema(signed="int64", unsigned="uint64", other="int64")
        request = self._make_request_ctx(messages=[ExtendedMessage(message_id="m1")], output_schema=row_schema)
        [result] = Computation("test", handler).do_process(request).transform_results
        wire = RawStream("output", row_schema)
        assert [wire.from_proto(wire.to_proto(message.payload)).to_dict() for message in result.messages] == [
            {"signed": -(1 << 63), "unsigned": 0},
            {"signed": (1 << 63) - 1, "unsigned": (1 << 64) - 1},
            {"signed": 1, "unsigned": 0},
            {},
        ]
        for message in result.messages[:2]:
            assert type(message.payload["signed"]) is int
            assert type(message.payload["unsigned"]) is int

    def test_explicit_parents_must_belong_to_current_request(self):
        first_event = ExtendedMessage(message_id="first")
        repeated_event = ExtendedMessage(message_id="first")

        def handler(messages, output, ctx):
            messages.append(first_event)
            with pytest.raises(ValueError, match="Parent event 'first' is not in the current request"):
                output.for_parents([first_event])
            with pytest.raises(ValueError, match="Parent ID 'old' is not in the current request"):
                output.set_parent_ids(["old"])
            output.for_parents([repeated_event]).emit("output", {"value": 1})
            output.set_parent_ids("first").emit("output", {"value": 2})

        request = self._make_request_ctx(messages=[repeated_event], output_schema=schema(value="int64"))
        results = Computation("test", handler).do_process(request).transform_results
        assert [result.parent_ids for result in results] == [["first"], ["first"]]
        assert [result.messages[0].payload["value"] for result in results] == [1, 2]

    @pytest.mark.parametrize("by_object", [False, True])
    def test_explicit_parent_validation_uses_original_input_id(self, by_object):
        def handler(message, output, ctx):
            message.message_id = "mutated"
            with pytest.raises(ValueError, match="'mutated' is not in the current request"):
                if by_object:
                    output.for_parents([message])
                else:
                    output.set_parent_ids(["mutated"])
            output.set_parent_ids(["original"]).emit("output", {"value": 1})

        request = self._make_request_ctx(
            messages=[ExtendedMessage(message_id="original")], output_schema=schema(value="int64")
        )
        [result] = Computation("test", handler).do_process(request).transform_results
        assert result.parent_ids == ["original"]

    def test_external_state_update_rejects_invalid_boolean_atomically(self):
        def handler(message, output, ctx):
            state = ctx.external_state("/state", message)
            with pytest.raises(TypeError, match="External state column 'enabled' requires a boolean value"):
                state.update(count=2, enabled="false")
            assert state["count"] == 1
            assert state["enabled"] is False

        row_schema = schema(count="int64", enabled="boolean")
        harness = ComputationHarness(
            handler,
            streams={"input": schema()},
            key_schema=schema(key="int64"),
            external_states={"/state": row_schema},
        )
        key = harness.build_key(key=1)
        message = harness.build_message("input", key=key)
        initial = PayloadBuilder(row_schema).set("count", 1).set("enabled", False).finish()
        response = harness.process([message], external_states={"/state": {key: initial}})

        assert not response.has_external_state("/state")
        assert response.external_state("/state", key)["count"] == 1
        assert response.external_state("/state", key)["enabled"] is False

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            (True, True),
            (False, False),
            (YsonBoolean(True), True),
            (YsonBoolean(False), False),
            (None, None),
            (YsonEntity(), None),
        ],
    )
    def test_external_state_update_accepts_booleans_and_null(self, value, expected):
        def handler(message, output, ctx):
            ctx.external_state("/state", message).update(enabled=value)

        harness = ComputationHarness(
            handler,
            streams={"input": schema()},
            key_schema=schema(key="int64"),
            external_states={"/state": schema(enabled="boolean")},
        )
        key = harness.build_key(key=1)
        response = harness.process([harness.build_message("input", key=key)])
        assert response.external_state("/state", key).get("enabled") is expected

    def test_external_state_set_snapshots_the_source_row(self):
        def handler(message, output, ctx):
            source = ctx.external_state("/state", message)
            destination = ctx.external_state("/state", destination_message)
            source.update(count=1)
            destination.set(source)
            source.update(count=2)

        harness = ComputationHarness(
            handler,
            streams={"input": schema()},
            key_schema=schema(key="int64"),
            external_states={"/state": schema(count="int64")},
        )
        source_key = harness.build_key(key=1)
        destination_key = harness.build_key(key=2)
        source_message = harness.build_message("input", key=source_key)
        destination_message = harness.build_message("input", key=destination_key)

        response = harness.process([source_message])

        assert response.external_state("/state", source_key)["count"] == 2
        assert response.external_state("/state", destination_key)["count"] == 1

    def test_queued_external_state_payload_keeps_the_emitted_row(self):
        from yt.yt.flow.library.python.companion.stream import RawStream

        def handler(message, output, ctx):
            state = ctx.external_state("/state", message)
            outgoing = Message(message_id="output", stream_id="output", payload=state)
            output.add_message(outgoing)
            state.set(state.to_builder().set("count", 2).finish())
            assert outgoing.payload is state
            assert state["count"] == 2

        row_schema = schema(count="int64")
        harness = ComputationHarness(
            handler,
            streams={"input": schema(), "output": row_schema},
            key_schema=schema(key="int64"),
            external_states={"/state": row_schema},
        )
        key = harness.build_key(key=1)
        message = harness.build_message("input", key=key)
        initial = PayloadBuilder(row_schema).set("count", 1).finish()
        response = harness.process([message], external_states={"/state": {key: initial}})
        stream = RawStream("output", row_schema)

        payload = stream.from_proto(stream.to_proto(response.messages[0].payload))
        assert payload["count"] == 1
        assert response.external_state("/state", key)["count"] == 2

    @pytest.mark.parametrize("allow_batching", [False, True])
    @pytest.mark.parametrize("flags", [(True,), (False,), (False, True)])
    def test_emit_with_parents_preserves_swift_validation(self, allow_batching, flags):
        def compact(events, output, ctx):
            group = output.for_parents(events)
            for distribute in flags:
                group.emit("output", {"count": len(events)}, distribute=distribute)

        harness = ComputationHarness(
            compact,
            mode="batch",
            streams={"input": schema(), "output": schema(count="int64")},
            swift_map=True,
            parameters={"allow_batching_with_relaxed_guarantees": allow_batching},
        )
        messages = [harness.build_message("input"), harness.build_message("input")]
        if not allow_batching and any(flags):
            with pytest.raises(ValueError, match="allow_batching_with_relaxed_guarantees"):
                harness.process(messages)
            return

        [result] = harness.process(messages).transform_results
        assert result.parent_ids == [message.message_id for message in messages]
        assert result.messages[0].payload["count"] == 2
        assert result.distribute == list(flags)

    def test_swift_map_validates_parents_of_discarded_outputs(self):
        previous = []

        def handler(message, output, ctx):
            if previous:
                output.for_parents(previous).emit("output", {}, distribute=False)
            previous.append(message)

        harness = ComputationHarness(handler, streams={"input": schema(), "output": schema()}, swift_map=True)
        old = harness.build_message("input")
        old.message_id = "old"
        current = harness.build_message("input")
        harness.process([old])
        with pytest.raises(ValueError, match="Parent event 'old' is not in the current request"):
            harness.process([current])

    @pytest.mark.parametrize("swift_map", [False, True])
    @pytest.mark.parametrize("distribute", [False, True])
    def test_emitted_group_requires_parents(self, swift_map, distribute):
        def handler(events, output, ctx):
            output.for_parents(events[1:]).emit("output", {}, distribute=distribute)

        harness = ComputationHarness(
            handler, mode="batch", streams={"input": schema(), "output": schema()}, swift_map=swift_map
        )
        with pytest.raises(ValueError, match="Parent ids are empty"):
            harness.process([harness.build_message("input")])

    @pytest.mark.parametrize("swift_map", [False, True])
    def test_timer_group_requires_parents(self, swift_map):
        def handler(events, output, ctx):
            output.for_parents([]).add_timer(trigger_timestamp=1000)

        harness = ComputationHarness(handler, mode="batch", streams={"input": schema()}, swift_map=swift_map)
        with pytest.raises(ValueError, match="Parent ids are empty"):
            harness.process([harness.build_message("input")])

    @pytest.mark.parametrize("swift_map", [False, True])
    def test_unused_parentless_group_is_ignored(self, swift_map):
        def handler(events, output, ctx):
            output.for_parents([])
            output.emit("output", {})

        harness = ComputationHarness(
            handler,
            mode="batch",
            streams={"input": schema(), "output": schema()},
            swift_map=swift_map,
            parameters={"allow_batching_with_relaxed_guarantees": True},
        )
        messages = [harness.build_message("input"), harness.build_message("input")]
        [result] = harness.process(messages).transform_results
        assert result.parent_ids == [message.message_id for message in messages]

    def test_distribute_flag_recorded(self):
        comp = Computation(
            computation_id="test",
            process_function=DistributeRowFunction(),
        )

        messages = [ExtendedMessage(message_id="m1", stream_id="input")]
        ctx = self._make_request_ctx(messages=messages)
        response = comp.do_process(ctx)

        # The distribute flag is recorded per message in lockstep with messages.
        result = response.transform_results[0]
        assert [m.message_id for m in result.messages] == ["m1", "dup_m1"]
        assert result.distribute == [True, False]


class TestProcessFunctionRequired:
    def test_none_process_function_still_invalid(self):
        with pytest.raises(ValueError):
            Computation(computation_id="c", process_function=None)
        with pytest.raises(ValueError):
            SourceComputation(computation_id="src", process_function=None)

    def test_unknown_low_level_type_cannot_drop_inputs(self):
        with pytest.raises(ValueError, match="function_type must be 'Row' or 'Batch'"):
            Computation("test", PassthroughRowFunction(), function_type="unknown")


# ---------- Joiner: read-only joined external state ----------

_WORD_JOINER = "/word-state-external"


class JoinerCounter(RowFunction):
    """Reads a joined external counter and emits {word, count}.

    Mirrors the Java JoinerCounterTest: the writer computation's per-key state is
    surfaced here through the join; this computation only reads it and never writes back.
    """

    def on_message(self, message, output, ctx):
        joined = ctx.joined_external_state(_WORD_JOINER, message)
        count = joined.get("count") or 0
        word = message.payload["word"]
        builder = ctx.message_builder("out")
        builder.set("word", word)
        builder.set("count", count)
        output.add_message(builder.finish())


class TestJoinerCounter:
    def test_writer_value_surfaced_and_no_write_back(self):
        h = ComputationHarness(
            JoinerCounter(),
            streams={"words": schema(word="string"), "out": schema(word="string", count="int64")},
            key_schema=schema(word="string"),
            joined_external_states={_WORD_JOINER: schema(count="int64")},
        )
        key = h.build_key(word="hello")
        msg = h.build_message("words", key=key, word="hello")
        joined_value = PayloadBuilder(schema(count="int64")).set("count", 7).finish()

        with h.processing([msg], joined_external_states={_WORD_JOINER: {key: joined_value}}) as r:
            assert len(r.messages) == 1
            assert r.messages[0].payload["count"] == 7

            # Joiner never writes back: no external_states entry in the response, and the
            # joined holder was only loaded, never set.
            assert not r.has_external_state(_WORD_JOINER)
            assert r.joined_external_state_holder(_WORD_JOINER).has_modified() is False


# ---------- Key-visitor onVisit eviction ----------

_USER_STATE = "/user-state-external"


class EvictTester(RowFunction):
    """Writes external state on message; on visit, conditionally evicts it.

    Mirrors the Java EvictTester: ``on_visit`` reads the writable external state, returns
    early if empty, emits a visits message, then clears the state when ``parameters['evict']``
    is truthy. Eviction is entirely user-side; the SDK adds nothing for it.
    """

    def on_message(self, message, output, ctx):
        state = ctx.external_state(_USER_STATE, message)
        builder = state.to_builder()
        builder.set("seen", (state.get("seen") or 0) + 1)
        state.set(builder.finish())

    def on_visit(self, visit, output, ctx):
        state = ctx.external_state(_USER_STATE, visit)
        if state.get("seen") is None:
            return
        output.add_message(Message(message_id="visited", stream_id="visits"))
        if ctx.parameters.get("evict"):
            state.clear()


class EvictViaJoinerTester(RowFunction):
    """on_visit that tries to evict a read-only joined state — must raise."""

    def on_message(self, message, output, ctx):
        pass

    def on_visit(self, visit, output, ctx):
        ctx.joined_external_state(_WORD_JOINER, visit).clear()


class TestEvictTester:
    def _seed_and_visit(self, evict):
        h = ComputationHarness(
            EvictTester(),
            streams={"input": schema(x="string"), "visits": schema(x="string")},
            key_schema=schema(k="string"),
            external_states={_USER_STATE: schema(seen="int64")},
            parameters={"evict": evict},
        )
        key = h.build_key(k="user-1")
        msg = h.build_message("input", key=key, x="hello")
        visit = h.build_visit(key=key)

        seed = PayloadBuilder(schema(seen="int64")).set("seen", 1).finish()
        with h.processing([msg], visits=[visit], external_states={_USER_STATE: {key: seed}}) as r:
            return h, key, r

    def test_evict_true_resets_state(self):
        _, key, r = self._seed_and_visit(evict=True)

        assert any(m.message_id == "visited" for m in r.messages)
        assert r.external_state_is_reset(_USER_STATE, key) is True

    def test_evict_false_leaves_state(self):
        _, key, r = self._seed_and_visit(evict=False)

        assert any(m.message_id == "visited" for m in r.messages)
        assert r.external_state_is_reset(_USER_STATE, key) is False

    def test_joiner_cannot_evict(self):
        h = ComputationHarness(
            EvictViaJoinerTester(),
            streams={"input": schema(x="string")},
            key_schema=schema(word="string"),
            joined_external_states={_WORD_JOINER: schema(count="int64")},
        )
        key = h.build_key(word="hello")
        visit = h.build_visit(key=key)

        with pytest.raises(ReadOnlyExternalStateError):
            with h.processing(visits=[visit], joined_external_states={_WORD_JOINER: {}}):
                pass


class ResourceReadingFunction(RowFunction):
    """Emits the value its companion-hosted resource supplies."""

    def on_message(self, message, output, ctx):
        greeting = ctx.get_resource("greeting")
        output.add_message(
            Message(
                message_id=message.message_id,
                stream_id="out",
                payload=PayloadBuilder(schema(text="string")).set("text", greeting.text()).finish(),
            )
        )


class TestHarnessResources:
    def test_registered_resource_is_served_to_the_computation(self):
        class GreetingStub:
            def text(self):
                return "hello"

        h = ComputationHarness(
            ResourceReadingFunction(),
            streams={"words": schema(word="string"), "out": schema(text="string")},
            resources={"greeting": GreetingStub()},
        )
        msg = h.build_message("words", word="ignored")

        with h.processing([msg]) as r:
            assert len(r.messages) == 1
            assert r.messages[0].payload["text"] == "hello"

    def test_unregistered_alias_is_reported_to_the_computation(self):
        h = ComputationHarness(
            ResourceReadingFunction(),
            streams={"words": schema(word="string"), "out": schema(text="string")},
        )
        msg = h.build_message("words", word="ignored")

        # Without the kwarg the alias is simply absent, so a computation under
        # test fails loudly instead of reading a silently empty resource.
        with pytest.raises(Exception):
            with h.processing([msg]):
                pass
