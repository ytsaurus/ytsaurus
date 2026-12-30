PY3_LIBRARY()

PY_SRCS(
    __init__.py
    _api.py
    _proto_compat.py
    wire_protocol.py
    row.py
    computation.py
    context.py
    http_client.py
    state.py
    job.py
    stream.py
    proto_mapper.py
    resource.py
    service.py
    server.py
    sizing.py
    worker.py
    parent.py
)

PEERDIR(
    yt/yt/flow/library/cpp/companion/proto
    yt/yt/flow/library/cpp/common/proto
    yt/yt/flow/library/python/runner
    yt/yt_proto/yt/core
    yt/python/yt/yson
    yt/python/yt/wrapper
    contrib/python/grpcio
    yt/python/contrib/python-requests
    yt/python/contrib/python-urllib3
    yt/python/contrib/python-idna
)

IF (OPENSOURCE)
    PEERDIR(
        contrib/python/charset-normalizer
    )
ELSE()
    PEERDIR(
        yt/python/contrib/python-chardet
    )
ENDIF()

END()

IF (NOT OPENSOURCE)
    RECURSE(benchmarks)
ENDIF()

RECURSE(
    cpp
    native
    test_harness
)

RECURSE_FOR_TESTS(
    cpp_tests
    test
    test_client
)
