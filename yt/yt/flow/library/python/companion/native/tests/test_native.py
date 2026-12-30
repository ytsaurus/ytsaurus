"""Native bridge ownership, errors and lifecycle over real worker RPCs."""

from concurrent.futures import ThreadPoolExecutor
import gc
import os
import subprocess
import sys
import textwrap
import threading
import weakref

import pytest
import yt.yson as yson
from yt.common import parts_to_uuid

from library.python.port_manager import PortManager
from yt.yt.flow.library.python.companion import Pipeline
from yt.yt.flow.library.python.companion.server import _get_proto_module
from yt.yt.flow.library.python.companion.context import PipelineContext

if os.environ.get("YT_FLOW_OS_TEST_MODE") == "1":
    from flow_os_companion import require_bindings

    require_bindings("native", "test_client")

from yt.yt.flow.library.python.companion.cpp import CppServerExecution  # noqa: E402
from yt.yt.flow.library.python.companion.native import Server  # noqa: E402
from yt.yt.flow.library.python.companion.test_client import CompanionClient  # noqa: E402

pb = _get_proto_module()


def test_compiled_interpreter():
    print("Native companion Python ABI:", sys.version, "abiflags:", sys.abiflags, file=sys.stderr)
    assert sys.implementation.name == "cpython"
    assert sys.version_info.major == 3


@pytest.fixture
def port():
    with PortManager() as ports:
        yield ports.get_port()


def request():
    req = pb.TReqProcessBatch(computation_id="mapper")
    req.request_id.first, req.request_id.second = 1, 2
    req.job_id.first, req.job_id.second = 3, 4
    req.job_info.spec = b'{computation_class_name="Shim";}'
    req.job_info.dynamic_spec = b"{}"
    return req


@pytest.fixture
def host(port):
    servers = []

    def start(factory):
        server = Server(port, {"mapper": "transform"}, factory)
        server.start()
        servers.append(server)
        return server

    with CompanionClient(port) as stub:
        yield start, stub
    for server in servers:
        server.stop()


@pytest.mark.parametrize("port", [0, -1, 65536])
def test_invalid_port(port):
    with pytest.raises(ValueError, match="Port"):
        Server(port, {}, lambda *args: None)


def test_invalid_factory_and_type(port):
    with pytest.raises(TypeError, match="callable"):
        Server(port, {}, None)
    with pytest.raises(ValueError, match="type"):
        Server(port, {"mapper": "invalid"}, lambda *args: None)


@pytest.mark.parametrize("count", [True, False, 1.5, "2"])
def test_processing_thread_count_type(port, count):
    with pytest.raises(TypeError, match="processing_thread_count"):
        Server(port, {}, lambda *args: None, processing_thread_count=count)


@pytest.mark.parametrize("count", [0, -1, 2**31, 2**63, 2**100])
def test_processing_thread_count_range(port, count):
    with pytest.raises(ValueError, match="processing_thread_count"):
        Server(port, {}, lambda *args: None, processing_thread_count=count)


@pytest.mark.parametrize("count", [65, 2**31 - 1])
def test_processing_thread_count_exceeds_pool_limit(port, count):
    server = Server(port, {}, lambda *args: None, processing_thread_count=count)
    with pytest.raises(RuntimeError, match="native processing pool limit"):
        server.start()
    server.stop()


@pytest.mark.parametrize("count", [1, 2, 4, 8, 16])
def test_processing_thread_count_actual_workers(port, count):
    barrier = threading.Barrier(count + 1)
    workers = set()
    pids = set()

    def process(data):
        workers.add(threading.get_native_id())
        pids.add(os.getpid())
        barrier.wait(timeout=10)
        return None, [], []

    server = Server(port, {"mapper": "transform"}, lambda *args: process, processing_thread_count=count)
    with pytest.raises(RuntimeError, match="not running"):
        server.get_processing_thread_count()
    server.start()
    try:
        assert server.get_processing_thread_count() == count
        with CompanionClient(port) as stub:
            responses = []
            for job in range(count):
                req = request()
                req.job_id.first = job + 1
                req.request_id.first = job + 100
                responses.append(stub.process_batch_async(req, timeout=15))
            barrier.wait(timeout=10)
            assert all(response.result(timeout=5).status == pb.RS_OK for response in responses)
        assert len(workers) == count
        assert pids == {os.getpid()}
    finally:
        barrier.abort()
        server.stop()
    with pytest.raises(RuntimeError, match="not running"):
        server.get_processing_thread_count()


@pytest.mark.parametrize("source", ["argument", "config"])
@pytest.mark.parametrize("count", [True, False, 1.5, "2", 0, -1, 2**31])
def test_adapter_rejects_invalid_processing_thread_count(monkeypatch, port, source, count):
    monkeypatch.delenv("YT_FLOW_MODE", raising=False)
    monkeypatch.delenv("YT_FLOW_COMPANION_CONFIG", raising=False)
    kwargs = {}
    if source == "config":
        monkeypatch.setenv("YT_FLOW_MODE", "Worker")
        monkeypatch.setenv("YT_FLOW_COMPANION_CONFIG", yson.dumps({"processing_thread_count": count}).decode())
    else:
        kwargs["processing_thread_count"] = count
    with pytest.raises((TypeError, ValueError), match="processing_thread_count"):
        CppServerExecution(PipelineContext(), port, **kwargs)


@pytest.mark.parametrize("explicit_port", [False, True])
def test_adapter_configures_processing_thread_count(monkeypatch, port, explicit_port):
    monkeypatch.setenv("YT_FLOW_MODE", "Worker")
    for config, explicit, expected in [
        ({"processing_thread_count": 2}, None, 2),
        ({"processing_thread_count": 2}, 4, 4),
        ({"node_info": {"vcpu_factor": 1.5, "vcpu_limit": 4500}}, None, 3),
    ]:
        config.update(transport="yt_rpc", port=port)
        monkeypatch.setenv("YT_FLOW_COMPANION_CONFIG", yson.dumps(config, yson_format="text").decode())
        server = CppServerExecution(
            PipelineContext(), port if explicit_port else None, processing_thread_count=explicit
        )
        with pytest.raises(RuntimeError, match="not running"):
            _ = server.processing_thread_count
        server.start_async()
        try:
            assert server.processing_thread_count == expected
        finally:
            server.stop()


def test_adapter_requires_yt_rpc(monkeypatch, port):
    monkeypatch.setenv("YT_FLOW_MODE", "Worker")
    monkeypatch.setenv("YT_FLOW_COMPANION_CONFIG", f"{{port={port};transport=grpc}}")
    with pytest.raises(ValueError, match="yt_rpc"):
        CppServerExecution(PipelineContext())


def test_pipeline_rejects_restart_during_stop(monkeypatch):
    stopped = threading.Event()
    release = threading.Event()
    stop = CppServerExecution.stop

    def delayed_stop(execution):
        stop(execution)
        stopped.set()
        assert release.wait(5)

    pipeline = Pipeline()
    with PortManager() as ports, ThreadPoolExecutor(max_workers=1) as pool:
        first, second = ports.get_port(), ports.get_port()
        pipeline.start(port=first, transport="yt_rpc")
        with monkeypatch.context() as patch:
            patch.setattr(CppServerExecution, "stop", delayed_stop)
            stopping = pool.submit(pipeline.stop)
            try:
                assert stopped.wait(5)
                with pytest.raises(RuntimeError, match="in progress"):
                    pipeline.start(port=second, transport="yt_rpc")
            finally:
                release.set()
                stopping.result(timeout=5)
        pipeline.start(port=second, transport="yt_rpc")
        try:
            assert pipeline.port == second
        finally:
            pipeline.stop()


def test_start_stop_restart_and_factory_ownership(port):
    class Factory:
        def __call__(self, *args):
            return lambda data: (None, [], [])

    factory = Factory()
    factory_ref = weakref.ref(factory)
    server = Server(port, {"mapper": "transform"}, factory)
    del factory
    server.start()
    server.start()
    server.stop()
    server.stop()
    server.start()
    server.stop()
    assert factory_ref() is not None
    del server
    gc.collect()
    assert factory_ref() is None


@pytest.mark.parametrize("start", [False, True])
def test_atexit_breaks_factory_server_cycle(port, start):
    code = textwrap.dedent(f"""
        from yt.yt.flow.library.python.companion.native import Server

        def cycle():
            servers = []
            def factory(*args):
                return lambda data: servers and (None, [], [])
            server = Server({port}, {{}}, factory)
            servers.append(server)
            if {start!r}:
                server.start()

        cycle()
        """)
    env = dict(os.environ, Y_PYTHON_ENTRY_POINT=":main")
    result = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, timeout=10)
    assert result.returncode == 0, result.stderr.decode()


def test_factory_and_typed_batch(host):
    start, stub = host
    calls = []

    def factory(computation_id, job_id, info):
        assert computation_id == "mapper"
        assert isinstance(job_id, str)
        assert pb.TJobInfo.FromString(info).spec == request().job_info.spec

        def process(data):
            calls.append(data["request_id"])
            return None, [], []

        return process

    start(factory)
    req = request()
    assert stub.ProcessBatch(req, timeout=5).status == pb.RS_OK
    req.ClearField("job_info")
    req.request_id.first = 7
    assert stub.ProcessBatch(req, timeout=5).status == pb.RS_OK
    assert calls == [parts_to_uuid(1, 2), parts_to_uuid(7, 2)]


@pytest.mark.parametrize(
    "callback, error",
    [
        (lambda data: None, "Malformed"),
        (lambda data: ([(["parent"], [()], [])], [], []), "Malformed"),
    ],
)
def test_rejects_invalid_callback_output(host, callback, error):
    start, stub = host
    start(lambda *args: callback)
    with pytest.raises(RuntimeError, match=error):
        stub.ProcessBatch(request(), timeout=5)


def test_factory_exception_is_rpc_error_and_cleared(host):
    start, stub = host
    calls = []

    def factory(*args):
        calls.append(1)
        if len(calls) == 1:
            raise ValueError("factory failure evidence")
        return lambda data: (None, [], [])

    start(factory)
    with pytest.raises(RuntimeError, match="factory failure evidence"):
        stub.ProcessBatch(request(), timeout=5)
    assert stub.ProcessBatch(request(), timeout=5).status == pb.RS_OK


def test_factory_must_return_callable(host):
    start, stub = host
    start(lambda *args: None)
    with pytest.raises(RuntimeError, match="callable"):
        stub.ProcessBatch(request(), timeout=5)


@pytest.mark.parametrize("release", ["remove_job", "stop"])
def test_releases_owned_callback(host, release):
    start, stub = host
    callbacks = []
    servers = []
    finalization_errors = []

    class Callback:
        def __call__(self, data):
            return None, [], []

        def __del__(self):
            try:
                servers[0].stop()
            except RuntimeError as error:
                finalization_errors.append(str(error))

    def factory(*args):
        callback = Callback()
        callbacks.append(weakref.ref(callback))
        return callback

    servers.append(start(factory))
    req = request()
    assert stub.ProcessBatch(req, timeout=5).status == pb.RS_OK
    assert callbacks[0]() is not None
    if release == "remove_job":
        remove = pb.TReqRemoveJob()
        remove.request_id.CopyFrom(req.request_id)
        remove.job_id.CopyFrom(req.job_id)
        assert stub.RemoveJob(remove, timeout=5).status == pb.RS_OK
    else:
        servers[0].stop()
    gc.collect()
    assert callbacks[0]() is None
    assert len(finalization_errors) == 1
    assert "from its Python callback or finalizer" in finalization_errors[0]


def test_processor_exception_is_rpc_error_and_cleared(host):
    start, stub = host
    calls = []

    def process(data):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("processor failure evidence")
        return None, [], []

    start(lambda *args: process)
    req = request()
    with pytest.raises(RuntimeError, match="processor failure evidence"):
        stub.ProcessBatch(req, timeout=5)
    req.ClearField("job_info")
    assert stub.ProcessBatch(req, timeout=5).status == pb.RS_OK


def test_heartbeat_while_only_processing_thread_is_busy(port):
    entered = threading.Event()
    release = threading.Event()

    def process(batch):
        entered.set()
        assert release.wait(10)
        return None, [], []

    server = Server(port, {"mapper": "transform"}, lambda *args: process, processing_thread_count=1)
    server.start()
    try:
        with CompanionClient(port) as client:
            response = client.process_batch_async(request(), timeout=15)
            try:
                assert entered.wait(5)
                assert client.CompanionInfo(pb.TReqCompanionInfo(), timeout=3).status == pb.RS_OK
                assert not response.done()
            finally:
                release.set()
            assert response.result(timeout=5).status == pb.RS_OK
    finally:
        server.stop()


def test_stop_releases_gil_while_handler_finishes(host):
    start, stub = host
    entered = threading.Event()
    stopping = threading.Event()
    handler_finished = threading.Event()
    stopped = threading.Event()
    errors = []

    def process(data):
        entered.set()
        assert stopping.wait(5), "stop held the GIL while joining the native pool"
        handler_finished.set()
        return None, [], []

    server = start(lambda *args: process)
    response = stub.process_batch_async(request(), timeout=10)
    assert entered.wait(5)

    def stop():
        try:
            stopping.set()
            server.stop()
            assert handler_finished.is_set(), "stop returned before the handler finished"
        except Exception as error:
            errors.append(error)
        finally:
            stopped.set()

    thread = threading.Thread(target=stop)
    thread.start()
    assert stopped.wait(10)
    thread.join(timeout=1)
    assert not errors
    # Graceful shutdown waits for the handler, but the socket may close before the reply arrives.
    try:
        assert response.result(timeout=5).status == pb.RS_OK
    except RuntimeError as error:
        if not str(error).startswith("Socket was closed"):
            raise


def test_lifecycle_from_callback_is_rejected(host):
    start, stub = host
    servers = []

    def process(data):
        with pytest.raises(RuntimeError, match="from its Python callback"):
            servers[0].stop()
        return None, [], []

    servers.append(start(lambda *args: process))
    assert stub.ProcessBatch(request(), timeout=5).status == pb.RS_OK
