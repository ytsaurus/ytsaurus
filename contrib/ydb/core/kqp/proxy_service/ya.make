LIBRARY()

SRCS(
    kqp_proxy_databases_cache.cpp
    kqp_proxy_peer_stats_calculator.cpp
    kqp_proxy_service.cpp
    kqp_query_text_cache_service.cpp
    kqp_session_info.cpp
)

PEERDIR(
    library/cpp/cache
    library/cpp/string_utils/quote
    contrib/ydb/core/actorlib_impl
    contrib/ydb/core/base
    contrib/ydb/core/cms/console/events
    contrib/ydb/core/fq/libs/row_dispatcher
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/common/warmup
    contrib/ydb/core/kqp/compile_service
    contrib/ydb/core/kqp/counters
    contrib/ydb/core/kqp/federated_query/actors/pq_checkpoint_provider_integration
    contrib/ydb/core/kqp/federated_query/streaming
    contrib/ydb/core/kqp/gateway/behaviour/streaming_query
    contrib/ydb/core/kqp/runtime/scheduler
    contrib/ydb/core/kqp/runtime/scheduler/service
    contrib/ydb/core/kqp/script_executions/finalization
    contrib/ydb/core/kqp/script_executions/table_queries
    contrib/ydb/core/kqp/tracing
    contrib/ydb/core/mon
    contrib/ydb/core/protos
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/core/tx/schemeshard
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/http
    contrib/ydb/library/security
    contrib/ydb/library/yql/dq/actors/common
    contrib/ydb/library/yql/dq/actors/spilling
    contrib/ydb/library/yql/providers/common/http_gateway
    contrib/ydb/library/yql/providers/s3/actors_factory
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/library/operation_id/protos
    contrib/ydb/services/workload_manager
    contrib/ydb/services/workload_manager/metadata_subscription/resource_pool_classifier
    yql/essentials/public/issue
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
