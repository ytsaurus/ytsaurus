"""Real companion RPC tests; every native server runs in a bounded subprocess."""

from contextlib import closing
from http.client import HTTPConnection
import itertools
import json
import os
from pathlib import Path
import subprocess
import threading
import time

import pytest
import yatest.common
import yt.yson as yson

from library.python.port_manager import PortManager
from yt.yt.flow.library.python.companion._proto_compat import ensure_proto_imports
from yt.yt.flow.library.python.companion.wire_protocol import (
    ColumnValueType,
    UnversionedRow,
    UnversionedValue,
    WireProtocolReader,
    WireProtocolWriter,
)

if os.environ.get("YT_FLOW_OS_TEST_MODE") == "1":
    from flow_os_companion import require_bindings

    require_bindings("native", "test_client")

from yt.yt.flow.library.python.companion.test_client import CompanionClient  # noqa: E402

ensure_proto_imports()
from yt.flow.library.cpp.companion.proto import companion_service_pb2 as proto  # noqa: E402
from yt_proto.yt.core.misc.proto import guid_pb2  # noqa: E402

_REQUEST_IDS = itertools.count(1)
_BINARY_PATH = "yt/yt/flow/library/python/companion/cpp_tests/binary/cpp_companion_test_binary"
_SCHEMA = [{"name": "data", "type": "string"}]
_KEY_SCHEMA = [{"name": "key", "type": "uint64", "required": True}]


def guid(value):
    return guid_pb2.TGuid(first=value, second=value + 100)


def row(value, value_type=ColumnValueType.STRING):
    if isinstance(value, str):
        value = value.encode()
    return WireProtocolWriter().write_unversioned_row(UnversionedRow([UnversionedValue(0, value_type, value)]))


def key(value):
    return row(value, ColumnValueType.UINT64)


def job_info():
    spec = {
        "computation_class_name": "NYT::NFlow::NCompanion::TTransformCompanionComputation",
        "group_by_schema": _KEY_SCHEMA,
        "input_stream_ids": ["input"],
        "output_stream_ids": ["output"],
        "parameters": {"internal_states": ["counter"], "marker": "static"},
        "external_state_managers": {"/profile": {"external_state_manager_class_name": "TestManager"}},
        "external_state_joiners": {"/joined": {"external_state_joiner_class_name": "TestJoiner", "join_on": {}}},
    }
    info = proto.TJobInfo(spec=yson.dumps(spec), dynamic_spec=yson.dumps({"parameters": {"marker": "dynamic"}}))
    for stream_id, spec_id in [("input", 1), ("output", 2)]:
        info.streams.add(stream_id=stream_id, stream_spec_id=spec_id, schema=yson.dumps(_SCHEMA))
    return info


def batch(job_id=1, operation="echo", *, message_id=None, inline=True, computation_id="mapper"):
    request_id = next(_REQUEST_IDS)
    request = proto.TReqProcessBatch(request_id=guid(request_id), job_id=guid(job_id), computation_id=computation_id)
    if inline:
        request.job_info.CopyFrom(job_info())
    message = request.messages.add(key=key(job_id))
    message.message.message_id = message_id or f"message-{request_id}"
    message.message.system_timestamp = 42
    message.message.event_timestamp = 13
    message.message.stream_spec_id = 1
    message.message.payload = row(operation)
    return request


def decoded_message(response, group_index=0):
    assert response.status == proto.RS_OK
    message = response.data.output[group_index].messages[0]
    value = WireProtocolReader(message.payload).read_unversioned_row().values[0].value
    return json.loads(value.decode())


class Companion:
    def __init__(self, tmp_path, *, worker_config=None):
        self.port_manager = PortManager()
        self.port = self.port_manager.get_port()
        self.events = []
        self.condition = threading.Condition()
        self.stderr_path = tmp_path / "companion.stderr"
        self.events_path = tmp_path / "companion-events.jsonl"
        environment = os.environ.copy()
        if worker_config is None:
            environment.pop("YT_FLOW_MODE", None)
            environment.pop("YT_FLOW_COMPANION_CONFIG", None)
        else:
            environment["YT_FLOW_MODE"] = "Worker"
            environment["YT_FLOW_COMPANION_CONFIG"] = yson.dumps(worker_config, yson_format="text").decode()
        self.stderr = self.stderr_path.open("w")
        self.proc = subprocess.Popen(
            [yatest.common.binary_path(_BINARY_PATH), "--port", str(self.port)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.stderr,
            text=True,
            env=environment,
        )
        self.reader = threading.Thread(target=self._read_events, daemon=True)
        self.reader.start()
        self.stub = CompanionClient(self.port)

    def _read_events(self):
        with self.events_path.open("w") as evidence:
            for line in self.proc.stdout:
                evidence.write(line)
                evidence.flush()
                event = json.loads(line)
                with self.condition:
                    self.events.append(event)
                    self.condition.notify_all()

    def wait_event(self, kind, message_id=None, *, after=0, timeout=15):
        deadline = time.monotonic() + timeout
        with self.condition:
            while True:
                for event in self.events[after:]:
                    if event["kind"] == kind and (message_id is None or event.get("message_id") == message_id):
                        return event
                if self.proc.poll() is not None:
                    raise AssertionError(f"Companion exited {self.proc.returncode}: {self.stderr_path.read_text()}")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError(f"Missing event {kind}/{message_id}: {self.events}")
                self.condition.wait(min(remaining, 0.1))

    def command(self, command):
        self.proc.stdin.write(json.dumps({"command": command}) + "\n")
        self.proc.stdin.flush()

    def call(self, request, timeout=10):
        response = self.stub.ProcessBatch(request, timeout=timeout)
        assert response.request_id == request.request_id
        assert response.job_id == request.job_id
        return response

    def list_jobs(self):
        return self.stub.ListJobs(proto.TReqListJobs(request_id=guid(next(_REQUEST_IDS))), timeout=5)

    def remove(self, job_id):
        return self.stub.RemoveJob(
            proto.TReqRemoveJob(request_id=guid(next(_REQUEST_IDS)), job_id=guid(job_id)), timeout=5
        )

    def put(self, job_id, info=None):
        return self.stub.PutJob(
            proto.TReqPutJob(
                request_id=guid(next(_REQUEST_IDS)),
                job_id=guid(job_id),
                computation_id="mapper",
                job_info=job_info() if info is None else info,
            ),
            timeout=5,
        )

    def close(self):
        self.stub.close()
        if self.proc.poll() is None:
            self.command("quit")
        try:
            self.proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=5)
            raise AssertionError(f"Companion shutdown hung: {self.stderr_path.read_text()}")
        finally:
            self.reader.join(timeout=2)
            self.proc.stdin.close()
            self.proc.stdout.close()
            self.stderr.close()
            self.port_manager.release()
        assert self.proc.returncode == 0, self.stderr_path.read_text()


@pytest.fixture
def companion(request):
    evidence_path = Path(yatest.common.output_path(f"cpp-protocol/{request.node.name}"))
    evidence_path.mkdir(parents=True, exist_ok=True)
    instance = Companion(evidence_path)
    try:
        instance.wait_event("ready")
        yield instance
    finally:
        instance.close()


def test_explicit_port_replaces_socket_and_preserves_monitoring(tmp_path):
    with PortManager() as ports:
        monitoring_port = ports.get_port()
        config = dict(
            transport="yt_rpc",
            unix_domain_socket_path="/no/such/directory/companion.sock",
            monitoring_port=monitoring_port,
        )
        with closing(Companion(tmp_path, worker_config=config)) as companion:
            companion.wait_event("ready")
            assert companion.stub.CompanionInfo(proto.TReqCompanionInfo(), timeout=5).status == proto.RS_OK
            with closing(HTTPConnection("localhost", monitoring_port, timeout=5)) as connection:
                connection.request("GET", "/solomon/status")
                with connection.getresponse() as response:
                    assert response.status == 200


def test_processing_overlaps_in_single_pid(companion):
    requests = [batch(job_id, "barrier", message_id=f"overlap-{job_id}") for job_id in (1, 2)]
    futures = [companion.stub.process_batch_async(request, timeout=10) for request in requests]
    responses = [future.result(timeout=12) for future in futures]
    outputs = [decoded_message(response) for response in responses]
    assert {output["pid"] for output in outputs} == {companion.proc.pid}
    assert {output["key"] for output in outputs} == {1, 2}
    assert all(output["max_active"] >= 2 for output in outputs)
    for request, response in zip(requests, responses):
        assert response.request_id == request.request_id
        assert response.job_id == request.job_id
        assert list(response.data.output[0].parent_ids) == [request.messages[0].message.message_id.encode()]
    entries = [companion.wait_event("enter", f"overlap-{job_id}") for job_id in (1, 2)]
    exits = [companion.wait_event("exit", f"overlap-{job_id}") for job_id in (1, 2)]
    assert max(entry["time"] for entry in entries) < min(event["time"] for event in exits)
    assert max(entry["active"] for entry in entries) >= 2
    info = companion.stub.CompanionInfo(proto.TReqCompanionInfo(), timeout=5)
    info_payload = yson.loads(info.payload)
    assert info_payload["pid"] == companion.proc.pid
    assert not info_payload.get("supports_throttler_callbacks")
    assert companion.list_jobs().process_id == companion.proc.pid
    children_path = f"/proc/{companion.proc.pid}/task/{companion.proc.pid}/children"
    with open(children_path) as children:
        assert children.read().strip() == ""
    evidence = {
        "pid": companion.proc.pid,
        "max_inflight": max(entry["active"] for entry in entries),
        "entries": entries,
        "exits": exits,
        "outputs": outputs,
        "companion_child_pids": [],
    }
    (companion.events_path.parent / "concurrency-evidence.json").write_text(json.dumps(evidence, indent=2))
    print(json.dumps(evidence))


def test_job_serialization_survives_replacement_and_retry(companion):
    first = companion.stub.process_batch_async(batch(1, "hold", message_id="first"), timeout=10)
    companion.wait_event("enter", "first")
    assert companion.put(1).status == proto.RS_OK
    second = companion.stub.process_batch_async(batch(1, "echo", message_id="retry"), timeout=10)
    time.sleep(0.2)
    assert not any(event.get("message_id") == "retry" for event in companion.events)
    companion.command("release")
    assert decoded_message(first.result(timeout=12))["max_active"] == 1
    assert decoded_message(second.result(timeout=12))["max_active"] == 1
    first_exit = companion.wait_event("exit", "first")
    retry_entry = companion.wait_event("enter", "retry")
    assert first_exit["time"] <= retry_entry["time"]


def test_cancelled_request_then_retry_remains_serialized(companion):
    first = companion.stub.process_batch_async(batch(1, "hold", message_id="expired"), timeout=0.3)
    companion.wait_event("enter", "expired")
    with pytest.raises(RuntimeError):
        first.result(timeout=3)
    retry = companion.stub.process_batch_async(batch(1, "echo", message_id="retry"), timeout=10)
    time.sleep(0.2)
    assert not any(event.get("message_id") == "retry" for event in companion.events)
    companion.command("release")
    assert decoded_message(retry.result(timeout=12))["max_active"] == 1


def test_put_job_refreshes_dynamic_parameters(companion):
    assert companion.put(1).status == proto.RS_OK
    assert decoded_message(companion.call(batch(inline=False)))["dynamic_parameter"] == "dynamic"
    updated = job_info()
    updated.dynamic_spec = yson.dumps({"parameters": {"marker": "updated"}})
    assert companion.put(1, updated).status == proto.RS_OK
    assert decoded_message(companion.call(batch(inline=False)))["dynamic_parameter"] == "updated"


def test_jobs_errors_and_restart(companion):
    missing = companion.call(batch(inline=False))
    assert missing.status == proto.RS_JOB_NOT_FOUND
    assert companion.put(1).status == proto.RS_OK
    assert decoded_message(companion.call(batch(inline=False)))["operation"] == "echo"
    assert list(companion.list_jobs().job_ids) == [guid(1)]
    with pytest.raises(RuntimeError, match="Deliberate Python handler failure"):
        companion.call(batch(operation="raise"))
    assert decoded_message(companion.call(batch(inline=False)))["operation"] == "echo"
    with pytest.raises(RuntimeError):
        companion.call(batch(computation_id="absent"))
    assert companion.remove(1).status == proto.RS_OK
    assert companion.remove(1).status == proto.RS_OK
    assert not companion.list_jobs().job_ids
    assert companion.call(batch(inline=False)).status == proto.RS_JOB_NOT_FOUND
    assert companion.call(batch()).status == proto.RS_OK
    companion.command("freeze")
    assert "frozen" in companion.wait_event("frozen")["error"]
    for _ in range(2):
        position = len(companion.events)
        companion.command("stop")
        assert not companion.wait_event("stopped", after=position)["running"]
        companion.command("start")
        assert companion.wait_event("ready", after=position)["running"]
        assert not companion.list_jobs().job_ids
        assert companion.call(batch(inline=False)).status == proto.RS_JOB_NOT_FOUND
        assert companion.call(batch()).status == proto.RS_OK


def test_shutdown_while_handler_is_running(companion):
    response = companion.stub.process_batch_async(batch(operation="delay", message_id="draining"), timeout=10)
    companion.wait_event("enter", "draining")
    companion.command("stop")
    companion.wait_event("stopping")
    stopped = companion.wait_event("stopped")
    handler_exit = companion.wait_event("exit", "draining")
    assert handler_exit["time"] <= stopped["time"]
    try:
        assert decoded_message(response.result(timeout=5))["operation"] == "delay"
    except RuntimeError as error:
        assert any(word in str(error).lower() for word in ("cancel", "closed", "terminated", "unavailable"))


def test_mixed_attachment_sizes_keep_message_order(companion):
    # The middle payload travels in its own attachment; its neighbors share a block.
    operations = ["first", "x" * 4096, "last"]
    request = batch(operation=operations[0])
    for index, operation in enumerate(operations[1:], 2):
        message = request.messages.add()
        message.CopyFrom(request.messages[0])
        message.key = key(index)
        message.message.message_id = f"extra-{index}"
        message.message.payload = row(operation)
    response = companion.call(request)
    assert [decoded_message(response, i)["operation"] for i in range(len(operations))] == operations


def test_key_states_timers_visits_and_output(companion):
    request = batch(operation="state", message_id="state-parent")
    wire_key = request.messages[0].key
    internal = request.internal_states.add(name="counter")
    internal.stateItems.add(key=wire_key, reset=False, state=b"4")
    external = request.external_states.add(name="/profile", schema=yson.dumps(_SCHEMA))
    external.stateItems.add(key=wire_key, reset=False, state=row("old"))
    joined = request.joined_external_states.add(name="/joined", schema=yson.dumps(_SCHEMA))
    joined.stateItems.add(key=wire_key, reset=False, state=row("read-only"))
    request.watermarks.add(stream_id="input", watermark=123)
    request.timers.add(
        message_id="timer-parent", system_timestamp=41, stream_id=b"input", key=wire_key, trigger_timestamp=99
    )
    request.visits.add(message_id="visit-parent", system_timestamp=42, stream_id=b"input", key=wire_key)
    response = companion.call(request)
    result = decoded_message(response)
    assert result["key"] == 1
    assert result["counter"] == 5
    assert result["external"] == "old"
    assert result["joined"] == "read-only"
    assert result["watermark"] == result["min_watermark"] == 123
    assert result["parameter"] == "static"
    assert result["dynamic_parameter"] == "dynamic"
    group = response.data.output[0]
    assert list(group.parent_ids) == [b"state-parent"]
    assert list(group.distribute) == [False]
    assert group.message_id_suffixes[0].mode == proto.TMessageIdSuffix.MIS_USER_DEFINED
    assert group.message_id_suffixes[0].user_defined == b"stable"
    assert group.messages[0].event_timestamp == 17
    assert group.timers[0].trigger_timestamp == 1234
    assert group.timers[0].event_timestamp == 99
    assert group.timers[0].stream_id == b"input"
    assert response.data.internal_states[0].stateItems[0].key == wire_key
    assert response.data.internal_states[0].stateItems[0].state == b"5"
    assert response.data.external_states[0].stateItems[0].key == wire_key
    assert response.data.external_states[0].stateItems[0].state == row("changed")
    assert {state.name for state in response.data.external_states} == {"/profile"}
    assert decoded_message(response, 1) == {"timer_key": 1, "trigger": 99}
    assert list(response.data.output[1].parent_ids) == [b"timer-parent"]
    assert decoded_message(response, 2) == {"visit_key": 1}
    assert list(response.data.output[2].parent_ids) == [b"visit-parent"]
    mutation = batch(operation="joined_write")
    mutation.joined_external_states.add().CopyFrom(joined)
    with pytest.raises(RuntimeError, match="read-only"):
        companion.call(mutation)


@pytest.mark.parametrize("computation_id", ["batch", "source"])
def test_batch_and_source_stream_override(companion, computation_id):
    request = batch(computation_id=computation_id, message_id="batch-parent")
    second = request.messages.add()
    second.CopyFrom(request.messages[0])
    second.message.message_id = "second-batch-parent"
    second.key = key(2)
    if computation_id == "source":
        for stream in request.job_info.streams:
            override = request.streams.add()
            override.CopyFrom(stream)
            override.stream_spec_id += 10
        for message in request.messages:
            message.message.stream_spec_id = 11
    response = companion.call(request)
    assert decoded_message(response) == 2
    assert list(response.data.output[0].parent_ids) == [b"batch-parent", b"second-batch-parent"]
    assert response.data.output[0].messages[0].stream_spec_id == (12 if computation_id == "source" else 2)


def test_unsupported_wire_features_fail_explicitly(companion):
    request = batch()
    reference = request.job_info.companion_resources.add(
        resource_id="resource", incarnation_id=guid(20), configuration_generation=1
    )
    assert reference.IsInitialized()
    with pytest.raises(RuntimeError, match="does not support companion resources"):
        companion.call(request)
    request = batch()
    request.external_states.add(name="/profile", format=1, proto_type="Example")
    with pytest.raises(RuntimeError, match="simple-row"):
        companion.call(request)
    with pytest.raises(RuntimeError, match="http_client is not available"):
        companion.call(batch(operation="http"))
    assert companion.call(batch()).status == proto.RS_OK


@pytest.mark.parametrize("feature", ["resources", "protobuf"])
def test_unsupported_registration_fails_before_serving(feature, tmp_path):
    manager = PortManager()
    try:
        environment = os.environ.copy()
        environment.pop("YT_FLOW_MODE", None)
        environment.pop("YT_FLOW_COMPANION_CONFIG", None)
        result = subprocess.run(
            [
                yatest.common.binary_path(_BINARY_PATH),
                "--port",
                str(manager.get_port()),
                "--unsupported",
                feature,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=20,
            env=environment,
            text=True,
        )
        (tmp_path / f"{feature}-stderr.txt").write_text(result.stderr)
        assert result.returncode != 0
        assert "does not support" in result.stderr
        assert "ready" not in result.stdout
    finally:
        manager.release()
