LIBRARY()

SRCS(
    metrics.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/library/persqueue/topic_parser
)

END()

RECURSE_FOR_TESTS(
    ut
)
