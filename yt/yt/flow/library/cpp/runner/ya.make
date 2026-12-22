LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

PEERDIR(
    yt/yt/flow/library/cpp/runner/no_engine
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/flow/library/cpp/worker
)

END()

RECURSE(
    no_engine
    portable_engine
)

RECURSE_FOR_TESTS(
    unittests
)
