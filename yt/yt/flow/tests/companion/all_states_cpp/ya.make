LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    state_migration_counter.cpp
)

PEERDIR(
    yt/yt/core
    yt/yt/flow/library/cpp/common
)

END()

RECURSE(
    companion
    runner
)

RECURSE_FOR_TESTS(
    test
)
