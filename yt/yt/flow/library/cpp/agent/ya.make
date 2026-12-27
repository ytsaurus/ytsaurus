LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    config.cpp
    poller.cpp
    snapshot_reconciler.cpp
    state.cpp
)

PEERDIR(
    yt/yt/client
    yt/yt/core
    yt/yt/flow/library/cpp/client
)

END()

RECURSE_FOR_TESTS(
    unittests
)
