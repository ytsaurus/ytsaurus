YQL_LIBRARY()

SRCS(
    global.cpp
    internal.cpp
)

PEERDIR(
    contrib/ydb/library/actors/core
    contrib/ydb/core/base
    contrib/ydb/core/keyvalue
    contrib/ydb/core/protos
    contrib/ydb/core/persqueue/pqtablet/blob
    contrib/ydb/core/persqueue/public/counters
    contrib/ydb/core/tablet
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/public/api/protos
    contrib/ydb/library/persqueue/topic_parser
    contrib/ydb/core/persqueue/events/internal/protos
)

END()

RECURSE(
    internal/protos
)
