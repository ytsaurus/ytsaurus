LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    status_profiler.cpp
)

PEERDIR(
    yt/yt/core
    yt/yt/library/profiling
)

END()

RECURSE_FOR_TESTS(
    unittests
)
