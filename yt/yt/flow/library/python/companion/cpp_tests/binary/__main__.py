"""Controllable single-process companion for real-RPC protocol tests."""

import argparse
import json
import os
import sys
import threading
import time

from yt.yt.flow.library.python.companion.computation import (
    AddMessageOptions,
    BatchFunction,
    Computation,
    MessageIdSuffix,
    RowFunction,
    SourceComputation,
)
from yt.yt.flow.library.python.companion.context import PipelineContext
from yt.yt.flow.library.python.companion.cpp import CppServerExecution

_OUTPUT_LOCK = threading.Lock()


def emit(kind, **fields):
    with _OUTPUT_LOCK:
        print(json.dumps({"kind": kind, "pid": os.getpid(), "time": time.monotonic(), **fields}), flush=True)


class ProtocolFunction(RowFunction):
    def __init__(self):
        self.condition = threading.Condition()
        self.release = threading.Event()
        self.active = 0
        self.max_active = 0
        self.arrivals = 0

    def on_message(self, message, output, ctx):
        operation = message.payload["data"]
        with self.condition:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            emit("enter", message_id=message.message_id, key=message.key["key"], active=self.active)
        try:
            if operation == "barrier":
                with self.condition:
                    self.arrivals += 1
                    self.condition.notify_all()
                    if not self.condition.wait_for(lambda: self.arrivals >= 2, timeout=5):
                        raise RuntimeError("Processing overlap barrier timed out")
            elif operation == "hold":
                if not self.release.wait(10):
                    raise RuntimeError("Test handler release timed out")
            elif operation == "delay":
                time.sleep(0.3)
            elif operation == "raise":
                raise ValueError("Deliberate Python handler failure")

            result = {
                "operation": operation,
                "key": message.key["key"],
                "pid": os.getpid(),
                "max_active": self.max_active,
                "watermark": ctx.watermark("input"),
                "min_watermark": ctx.min_watermark,
                "parameter": ctx.parameters.get("marker"),
                "dynamic_parameter": ctx.dynamic_parameters.get("marker"),
            }
            if operation == "state":
                state = ctx.raw_state("counter", message)
                value = int(state.get() or b"0") + 1
                state.set(str(value).encode())
                result["counter"] = value
                external = ctx.external_state("/profile", message)
                result["external"] = external.get("data", str)
                external.set(message.payload.to_builder().set("data", "changed").finish())
                result["joined"] = ctx.joined_external_state("/joined", message).get("data", str)
                output.add_timer(1234, 99, "input")
            elif operation == "joined_write":
                ctx.joined_external_state("/joined", message).clear()
            elif operation == "http":
                ctx.http_client
            output.add_message(
                ctx.message_builder("output").set("data", json.dumps(result)).set_event_timestamp(17).finish(),
                AddMessageOptions(distribute=False, message_id_suffix=MessageIdSuffix.user_defined("stable")),
            )
        finally:
            with self.condition:
                self.active -= 1
                emit("exit", message_id=message.message_id, active=self.active, max_active=self.max_active)

    def on_timer(self, timer, output, ctx):
        output.add_message(
            ctx.message_builder("output")
            .set("data", json.dumps({"timer_key": timer.key["key"], "trigger": timer.trigger_timestamp}))
            .finish()
        )

    def on_visit(self, visit, output, ctx):
        output.add_message(
            ctx.message_builder("output").set("data", json.dumps({"visit_key": visit.key["key"]})).finish()
        )


class BatchEcho(BatchFunction):
    def on_messages(self, messages, output, ctx):
        output.add_message(ctx.message_builder("output").set("data", str(len(messages))).finish())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--unsupported", choices=["resources", "protobuf"])
    args = parser.parse_args()
    context = PipelineContext()
    function = ProtocolFunction()
    context.register_computation(Computation("mapper", function))
    context.register_computation(Computation("batch", BatchEcho()))
    context.register_computation(SourceComputation("source", BatchEcho()))
    if args.unsupported == "resources":
        context.register_resource_class("resource", object)
    elif args.unsupported == "protobuf":
        from yt.yt.flow.library.python.companion.server import _get_proto_module

        context.register_computation(
            Computation("proto", BatchEcho()), proto_external_states={"/profile": _get_proto_module().TState}
        )
    execution = CppServerExecution(context, args.port, processing_thread_count=2)
    execution.start_async()
    execution.start_async()
    emit("ready", running=execution.running, port=execution.port)
    try:
        for line in sys.stdin:
            command = json.loads(line)["command"]
            if command == "release":
                function.release.set()
            elif command == "stop":
                emit("stopping")
                execution.stop()
                execution.stop()
                emit("stopped", running=execution.running)
            elif command == "start":
                execution.start_async()
                emit("ready", running=execution.running, port=execution.port)
            elif command == "freeze":
                try:
                    context.register_computation(Computation("late", BatchEcho()))
                except RuntimeError as error:
                    emit("frozen", error=str(error))
            elif command == "quit":
                break
            else:
                raise ValueError(f"Unknown test command {command}")
    finally:
        function.release.set()
        execution.stop()
        emit("done", running=execution.running)


if __name__ == "__main__":
    main()
