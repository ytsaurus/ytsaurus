LIBRARY()

SRCS(
    events.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
