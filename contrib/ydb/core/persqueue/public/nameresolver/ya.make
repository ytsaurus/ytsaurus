LIBRARY()

SRCS(
    nameresolver.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/library/persqueue/topic_parser
    contrib/ydb/public/sdk/cpp/src/library/persqueue/topic_parser_public
)

END()

RECURSE_FOR_TESTS(
    ut
)
