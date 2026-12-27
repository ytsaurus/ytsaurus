LIBRARY()

SRCS(
    partition_session.cpp
    partition_session_control.cpp
    partition_session_state.cpp
    events.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/nbs/cloud/blockstore/libs/service
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
    library/cpp/threading/hot_swap
)

END()

RECURSE_FOR_TESTS(ut)
