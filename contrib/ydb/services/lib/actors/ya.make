LIBRARY()

SRCS(
    pq_schema_actor.cpp
)

PEERDIR(
    library/cpp/json
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/persqueue/public
    contrib/ydb/core/persqueue/public/schema
    contrib/ydb/core/protos
    contrib/ydb/core/protos/schemeshard
    contrib/ydb/library/actors/core
    contrib/ydb/library/persqueue/topic_parser
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/public/api/protos
)

END()
