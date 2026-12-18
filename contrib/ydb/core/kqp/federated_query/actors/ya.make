LIBRARY()

SRCS(
    kqp_federated_query_actors.cpp
    streaming_query_nodes_manager.cpp
)

PEERDIR(
    library/cpp/threading/future
    contrib/ydb/core/base
    contrib/ydb/core/fq/libs/checkpointing/events
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/mind    
    contrib/ydb/core/protos
    contrib/ydb/core/util
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/library/ycloud/api
    contrib/ydb/library/ycloud/impl
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yql/dq/common
    contrib/ydb/library/yql/dq/proto
    contrib/ydb/library/yql/providers/pq/common
    contrib/ydb/library/yql/providers/pq/proto
    contrib/ydb/public/sdk/cpp/src/client/driver
    contrib/ydb/public/sdk/cpp/src/library/grpc/client
    contrib/ydb/services/scheme_secret
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    lookup_actor
    pq_checkpoint_provider_integration
)
