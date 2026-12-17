YQL_LIBRARY()

SRCS(
    streaming_queries.cpp
)

PEERDIR(
    library/cpp/protobuf/json
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/gateway/behaviour/streaming_query/common
    contrib/ydb/core/kqp/runtime/common
    contrib/ydb/core/sys_view/common
    contrib/ydb/core/sys_view/scan
    contrib/ydb/library/actors/core
    contrib/ydb/library/query_actor
    contrib/ydb/services/workload_manager/actors
)

END()
