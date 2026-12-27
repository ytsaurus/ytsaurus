LIBRARY()

SRCS(
    intervals.cpp
)

PEERDIR(
    contrib/ydb/core/base
)

END()

RECURSE_FOR_TESTS(
    ut
)
