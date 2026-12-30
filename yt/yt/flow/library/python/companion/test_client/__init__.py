"""Loopback YT RPC client for companion protocol tests and benchmarks."""

from concurrent.futures import ThreadPoolExecutor

from ..server import _get_proto_module

try:
    from _flow_companion_test_client import _Client
except ImportError:
    from ._flow_companion_test_client import _Client


class CompanionClient:
    def __init__(self, port):
        self._proxy = _Client(f"localhost:{port}")
        self._proto = _get_proto_module()
        self._pool = ThreadPoolExecutor(max_workers=32)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self._pool.shutdown()
        self._proxy = None

    def _invoke(self, method, request, timeout):
        data = self._proxy.invoke(method, request.SerializeToString(), int(timeout * 1000))
        return getattr(self._proto, "TRsp" + method).FromString(data)

    def ProcessBatch(self, request, timeout):
        return self._invoke("ProcessBatch", request, timeout)

    def process_batch_async(self, request, timeout):
        return self._pool.submit(self.ProcessBatch, request, timeout)

    def CompanionInfo(self, request, timeout):
        return self._invoke("CompanionInfo", request, timeout)

    def PutJob(self, request, timeout):
        return self._invoke("PutJob", request, timeout)

    def RemoveJob(self, request, timeout):
        return self._invoke("RemoveJob", request, timeout)

    def ListJobs(self, request, timeout):
        return self._invoke("ListJobs", request, timeout)
