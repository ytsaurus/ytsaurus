GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    companion_resource_ut.cpp
    registry_ut.cpp
)

PEERDIR(
    library/cpp/testing/common
    yt/yt/client/hedging/unittests/mock
    yt/yt/client/unittests/mock
    yt/yt/core/test_framework
    yt/yt/flow/library/cpp/companion
    yt/yt/flow/library/cpp/companion/resources
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/library/profiling/solomon
    yt/yt/library/query/engine
)

SIZE(SMALL)

END()
