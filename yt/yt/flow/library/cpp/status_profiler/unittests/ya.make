GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    status_profiler_ut.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/status_profiler
)

SIZE(SMALL)

END()
