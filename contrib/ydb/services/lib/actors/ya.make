LIBRARY()

SRCS(
    consumers_advanced_monitoring_settings.cpp
    pq_schema_actor.cpp
)

PEERDIR(
    contrib/ydb/library/grpc/server
    library/cpp/json
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/metering
    contrib/ydb/core/mind
    contrib/ydb/core/protos
    contrib/ydb/core/persqueue/public/schema
    contrib/ydb/core/util
    contrib/ydb/library/persqueue/topic_parser
    contrib/ydb/public/api/grpc
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/public/sdk/cpp/src/library/operation_id
)

END()
