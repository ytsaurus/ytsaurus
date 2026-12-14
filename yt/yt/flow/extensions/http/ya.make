LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    sink.cpp
    spec.cpp
    GLOBAL register.cpp
)

PEERDIR(
    yt/yt/core
    yt/yt/core/https
    yt/yt/flow/library/cpp/common
    yt/yt/flow/library/cpp/connectors/common
    yt/yt/flow/library/cpp/status_profiler
)

END()

RECURSE_FOR_TESTS(
    tests
    unittests
)
