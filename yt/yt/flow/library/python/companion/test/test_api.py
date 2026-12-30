"""Tests for the Pythonic Pipeline API."""

import sys

import pytest
from google.protobuf.descriptor_pb2 import FileDescriptorProto, FileDescriptorSet
from google.protobuf.message import Message as ProtoMessage

from yt.yt.flow.library.python.companion._api import Pipeline
from yt.yt.flow.library.python.companion.computation import (
    BatchFunction,
    RowFunction,
    SourceComputation,
)
from yt.yt.flow.library.python.companion.resource import FlowResource
from yt.yt.flow.library.python.companion.row import (
    ColumnSchema,
    Message,
    Payload,
    TableSchema,
)
from yt.yt.flow.library.python.companion.stream import (
    StreamIdsMapping,
)
import yt.type_info as ti

from yt.yt.flow.library.python.companion.wire_protocol import (
    ColumnValueType,
    UnversionedRow,
    UnversionedValue,
)


class _PlainResource(FlowResource):
    pass


class _NamedResource(FlowResource):
    flow_resource_class = "named_resource"


class _NamedResourceChild(_NamedResource):
    pass


class TestPayloadDictAccess:
    def _make_payload(self):
        schema = TableSchema(
            [
                ColumnSchema("word", ti.String),
                ColumnSchema("count", ti.Int64),
            ]
        )
        row = UnversionedRow(
            values=[
                UnversionedValue(column_id=0, type=ColumnValueType.STRING, value=b"hello"),
                UnversionedValue(column_id=1, type=ColumnValueType.INT64, value=42),
            ]
        )
        return Payload(row, schema)

    def test_getitem(self):
        payload = self._make_payload()
        assert payload["word"] == "hello"
        assert payload["count"] == 42

    def test_getitem_missing_raises(self):
        payload = self._make_payload()
        with pytest.raises(KeyError):
            payload["nonexistent"]

    def test_contains(self):
        payload = self._make_payload()
        assert "word" in payload
        assert "count" in payload
        assert "nonexistent" not in payload

    def test_keys(self):
        payload = self._make_payload()
        assert set(payload.keys()) == {"word", "count"}

    def test_to_dict(self):
        payload = self._make_payload()
        d = payload.to_dict()
        assert d["word"] == "hello"
        assert d["count"] == 42

    def test_empty_payload(self):
        payload = Payload.EMPTY
        assert payload.keys() == []
        assert payload.to_dict() == {}
        assert "anything" not in payload


class TestStreamIdsMappingDict:
    def test_dict_constructor(self):
        mapping = StreamIdsMapping({"stream_a": 0, "stream_b": 1})
        assert mapping.get_stream_id(0) == "stream_a"
        assert mapping.get_stream_id(1) == "stream_b"
        assert mapping.get_stream_spec_id("stream_a") == 0
        assert mapping.get_stream_spec_id("stream_b") == 1

    def test_empty_constructor(self):
        mapping = StreamIdsMapping()
        assert mapping.get_stream_id(0) is None


class TestPipelineRegistration:
    def test_decorator_plain_function(self):
        pipeline = Pipeline()

        @pipeline.computation("my-comp")
        def my_fn(message, output, ctx):
            pass

        comp = pipeline.context.get_computation("my-comp")
        assert comp is not None
        assert comp.computation_id == "my-comp"
        assert comp.function_type == "Row"

    def test_decorator_batch_function(self):
        pipeline = Pipeline()

        @pipeline.computation("batch-comp")
        def my_fn(messages, output, ctx):
            pass

        comp = pipeline.context.get_computation("batch-comp")
        assert comp is not None
        assert comp.function_type == "Batch"

    def test_decorator_class_based(self):
        pipeline = Pipeline()

        class MyFunc(RowFunction):
            def on_message(self, message, output, ctx):
                pass

        pipeline.add("class-comp", MyFunc())
        comp = pipeline.context.get_computation("class-comp")
        assert comp is not None
        assert comp.function_type == "Row"

    def test_decorator_source_computation(self):
        pipeline = Pipeline()

        @pipeline.computation("src-comp", source=True)
        def my_fn(message, output, ctx):
            pass

        comp = pipeline.context.get_computation("src-comp")
        assert comp is not None
        assert isinstance(comp, SourceComputation)
        assert comp.is_source

    def test_imperative_add(self):
        pipeline = Pipeline()

        def my_fn(message, output, ctx):
            output.add_message(Message(message_id=message.message_id, stream_id="out"))

        pipeline.add("imp-comp", my_fn)
        comp = pipeline.context.get_computation("imp-comp")
        assert comp is not None
        assert comp.function_type == "Row"

    @pytest.mark.parametrize("registration", ["add", "decorator"])
    @pytest.mark.parametrize("source", [False, True])
    def test_explicit_mode_overrides_first_parameter_name(self, registration, source):
        pipeline = Pipeline()

        def batch(events, output, ctx):
            pass

        def row(messages, output, ctx):
            pass

        for mode, handler, function_type in (("batch", batch, "Batch"), ("row", row, "Row")):
            if registration == "add":
                pipeline.add(mode, handler, mode=mode, source=source)
            else:
                assert pipeline.computation(mode, mode=mode, source=source)(handler) is handler
            computation = pipeline.context.get_computation(mode)
            assert computation.function_type == function_type
            assert computation.is_source is source

    def test_class_with_both_message_callbacks_can_select_mode(self):
        class Handler:
            def on_message(self, message, output, ctx):
                pass

            def on_messages(self, events, output, ctx):
                pass

        pipeline = Pipeline()
        handler = Handler()
        assert pipeline.computation("legacy")(Handler) is Handler
        pipeline.add("batch", handler, mode="batch")
        assert pipeline.context.get_computation("legacy").function_type == "Row"
        assert pipeline.context.get_computation("batch").function_type == "Batch"
        assert pipeline.context.get_computation("batch").process_function is handler

    def test_legacy_defaults_for_dual_method_protocol_class_and_instance(self):
        class Handler(BatchFunction):
            def on_message(self, message, output, ctx):
                pass

            def on_messages(self, events, output, ctx):
                pass

        pipeline = Pipeline()
        pipeline.add("class", Handler)
        pipeline.add("instance", Handler())
        pipeline.add("explicit-class", Handler, mode="batch")
        pipeline.add("explicit-instance", Handler(), mode="row")
        assert pipeline.context.get_computation("class").function_type == "Row"
        assert pipeline.context.get_computation("instance").function_type == "Batch"
        assert pipeline.context.get_computation("explicit-class").function_type == "Batch"
        assert pipeline.context.get_computation("explicit-instance").function_type == "Row"

    def test_callable_instance_keeps_legacy_call_unless_mode_selects_method(self):
        calls = []

        class Handler:
            def __call__(self, messages, output, ctx):
                calls.append(("call", messages))

            def on_messages(self, events, output, ctx):
                calls.append(("method", events))

        pipeline = Pipeline()
        handler = Handler()
        pipeline.add("implicit", handler)
        pipeline.add("explicit", handler, mode="batch")
        events = [Message(message_id="event")]
        pipeline.context.get_computation("implicit").process_function.on_messages(events, None, None)
        pipeline.context.get_computation("explicit").process_function.on_messages(events, None, None)
        assert calls == [("call", events), ("method", events)]

    def test_registration_rejects_incompatible_mode(self):
        class Handler:
            def on_message(self, message, output, ctx):
                pass

        pipeline = Pipeline()
        with pytest.raises(ValueError, match="mode must be 'row' or 'batch'"):
            pipeline.add("bad-mode", Handler, mode="Batch")
        with pytest.raises(ValueError, match="on_messages must be callable"):
            pipeline.add("missing-method", Handler, mode="batch")
        assert pipeline.context.get_computation("bad-mode") is None
        assert pipeline.context.get_computation("missing-method") is None

    def test_registration_rejects_wrong_signature_and_async_handler(self):
        class BadCallback:
            def on_message(self, message, output, ctx):
                pass

            def on_visit(self, visit, output):
                pass

        def bad_function(message, *, output, ctx):
            pass

        async def async_handler(message, output, ctx):
            pass

        pipeline = Pipeline()
        with pytest.raises(ValueError, match="on_visit must accept three positional arguments"):
            pipeline.add("bad-callback", BadCallback())
        with pytest.raises(ValueError, match="must accept three positional arguments"):
            pipeline.computation("bad-function")(bad_function)
        with pytest.raises(ValueError, match="must be a synchronous handler"):
            pipeline.add("async-handler", async_handler)

    def test_add_resource_by_class_derives_qualified_name(self):
        pipeline = Pipeline()
        pipeline.add_resource(_PlainResource)

        factories = pipeline.context.get_resource_factories()
        assert factories[f"{__name__}.{_PlainResource.__qualname__}"] is _PlainResource

    def test_add_resource_by_class_honors_the_name_attribute(self):
        pipeline = Pipeline()
        pipeline.add_resource(_NamedResource)

        assert pipeline.context.get_resource_factories()["named_resource"] is _NamedResource

    def test_add_resource_name_attribute_is_not_inherited(self):
        pipeline = Pipeline()
        pipeline.add_resource(_NamedResourceChild)

        factories = pipeline.context.get_resource_factories()
        assert factories[f"{__name__}.{_NamedResourceChild.__qualname__}"] is _NamedResourceChild

    def test_add_resource_by_class_takes_an_explicit_factory(self):
        pipeline = Pipeline()
        factory = _PlainResource
        pipeline.add_resource(_NamedResource, factory)

        assert pipeline.context.get_resource_factories()["named_resource"] is factory

    def test_add_resource_by_name_requires_a_factory(self):
        pipeline = Pipeline()
        with pytest.raises(TypeError):
            pipeline.add_resource("resource_class")

    def test_add_resource_rejects_a_non_resource_class(self):
        pipeline = Pipeline()
        with pytest.raises(TypeError):
            pipeline.add_resource(object)

    def test_add_resource_rejects_a_duplicate_derived_name(self):
        pipeline = Pipeline()
        pipeline.add_resource(_PlainResource)
        with pytest.raises(ValueError):
            pipeline.add_resource(_PlainResource)


class TestProtoStateDeclarations:
    @staticmethod
    def noop(message, output, ctx):
        pass

    def test_add_and_decorator_scope_states_and_copy_declarations(self):
        pipeline = Pipeline()
        declarations = {"/state": FileDescriptorProto}
        pipeline.add("owner", self.noop, proto_external_states=declarations)
        declarations["/state"] = FileDescriptorSet

        @pipeline.computation("reader", joined_proto_external_states={"/state": FileDescriptorSet})
        def reader(message, output, ctx):
            pass

        assert pipeline.context.get_proto_external_states() == {"owner": {"/state": FileDescriptorProto}}
        assert pipeline.context.get_joined_proto_external_states() == {"reader": {"/state": FileDescriptorSet}}
        snapshot = pipeline.context.get_proto_external_states()
        snapshot["owner"]["/state"] = FileDescriptorSet
        assert pipeline.context.get_proto_external_states()["owner"]["/state"] is FileDescriptorProto

    @pytest.mark.parametrize(
        "invalid,valid",
        [
            ("proto_external_states", "joined_proto_external_states"),
            ("joined_proto_external_states", "proto_external_states"),
        ],
    )
    @pytest.mark.parametrize("proto_class", [object, FileDescriptorProto(), ProtoMessage])
    def test_invalid_class_leaves_registration_unchanged(self, invalid, valid, proto_class):
        pipeline = Pipeline()
        with pytest.raises(TypeError, match="requires a protobuf message class"):
            pipeline.add(
                "join", self.noop, **{valid: {"/valid": FileDescriptorProto}, invalid: {"/state": proto_class}}
            )
        assert pipeline.context.get_computation("join") is None
        assert pipeline.context.get_proto_external_states() == {}
        assert pipeline.context.get_joined_proto_external_states() == {}
        pipeline.add("join", self.noop, **{invalid: {"/state": FileDescriptorProto}})

    @pytest.mark.parametrize("name", ["", "state", "/", "/state/", "/a//b"])
    def test_invalid_state_name(self, name):
        pipeline = Pipeline()
        with pytest.raises(ValueError):
            pipeline.add("join", self.noop, proto_external_states={name: FileDescriptorProto})
        assert pipeline.context.get_computation("join") is None

    def test_frozen_context_rejects_declarations(self):
        pipeline = Pipeline()
        pipeline.context._freeze()
        with pytest.raises(RuntimeError, match="frozen"):
            pipeline.add("join", self.noop, proto_external_states={"/state": FileDescriptorProto})
        assert pipeline.context.get_proto_external_states() == {}

    def test_run_passes_declarations_to_runner(self, monkeypatch):
        from yt.yt.flow.library.python import runner

        monkeypatch.delenv("YT_FLOW_MODE", raising=False)
        monkeypatch.delenv("YT_FLOW_COMPANION_CONFIG", raising=False)
        monkeypatch.setattr(
            runner.sys, "argv", ["pipeline", "--config", "pipeline.yson", "--flow-bin", "/flow_server", "--dump-config"]
        )
        calls = []
        monkeypatch.setattr(runner, "launch", lambda *args, **kwargs: calls.append((args, kwargs)))
        pipeline = Pipeline()
        pipeline.add(
            "join",
            self.noop,
            proto_external_states={"/state": FileDescriptorProto},
            joined_proto_external_states={"/joined": FileDescriptorSet},
        )
        pipeline.run()
        assert calls == [
            (
                ("pipeline.yson", "/flow_server"),
                {
                    "dump_config": True,
                    "proto_external_states": {"join": {"/state": FileDescriptorProto}},
                    "joined_proto_external_states": {"join": {"/joined": FileDescriptorSet}},
                },
            )
        ]

    @pytest.mark.parametrize(
        "mode, config, missing_variable",
        [
            ("Worker", None, "YT_FLOW_COMPANION_CONFIG"),
            ("Controller", None, "YT_FLOW_COMPANION_CONFIG"),
            ("Controller", "", "YT_FLOW_COMPANION_CONFIG"),
            (None, "{}", "YT_FLOW_MODE"),
            (None, "", "YT_FLOW_MODE"),
        ],
    )
    def test_run_rejects_incomplete_companion_environment(self, monkeypatch, mode, config, missing_variable):
        from yt.yt.flow.library.python import runner

        for variable, value in (("YT_FLOW_MODE", mode), ("YT_FLOW_COMPANION_CONFIG", config)):
            if value is None:
                monkeypatch.delenv(variable, raising=False)
            else:
                monkeypatch.setenv(variable, value)

        def unexpected_launch(*args, **kwargs):
            pytest.fail("Incomplete companion environment was dispatched to the launcher")

        monkeypatch.setattr(runner, "launch", unexpected_launch)
        with pytest.raises(ValueError, match=f"{missing_variable} environment variable is not set"):
            Pipeline().run()

    def test_pipeline_requires_native_module_only_for_yt_rpc(self, monkeypatch):
        monkeypatch.setitem(sys.modules, "yt.yt.flow.library.python.companion.cpp", None)
        pipeline = Pipeline()
        with pytest.raises(ImportError, match=r"PEERDIR\(yt/yt/flow/library/python/companion/cpp\)"):
            pipeline.start(port=1234, transport="yt_rpc")
        pipeline.start(port=0, transport="grpc")
        try:
            assert pipeline.port > 0
        finally:
            pipeline.stop()

    def test_unknown_transport(self):
        with pytest.raises(ValueError, match="Unknown companion transport"):
            Pipeline().start(transport="unknown")

    @pytest.mark.parametrize("mode", ["Worker", "Controller"])
    @pytest.mark.parametrize("config", ["{}", "{transport=grpc}"])
    def test_companion_mode_does_not_launch_runner(self, monkeypatch, mode, config):
        from yt.yt.flow.library.python.companion import _api

        monkeypatch.setenv("YT_FLOW_MODE", mode)
        monkeypatch.setenv("YT_FLOW_COMPANION_CONFIG", config)
        executions = []

        class Execution:
            def __init__(self, context, port):
                self.context = context
                assert port == 1234

            def start(self):
                executions.append(self.context)

        monkeypatch.setattr(_api, "GrpcServerExecution", Execution)
        pipeline = Pipeline()
        pipeline.add("join", self.noop, proto_external_states={"/state": FileDescriptorProto})
        pipeline.run(port=1234)
        assert executions == [pipeline.context]
