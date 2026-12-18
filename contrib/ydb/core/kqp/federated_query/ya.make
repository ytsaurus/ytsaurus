LIBRARY()

SRCS(
    kqp_federated_query_helpers.cpp
    physical_graph_rescaling.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/fq/libs/credentials
    contrib/ydb/core/fq/libs/db_id_async_resolver_impl
    contrib/ydb/core/fq/libs/state
    contrib/ydb/core/kqp/query_data
    contrib/ydb/core/local_proxy/local_pq_client
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
    contrib/ydb/library/logger
    contrib/ydb/library/yql/dq/tasks
    contrib/ydb/library/yql/providers/common/http_gateway
    contrib/ydb/library/yql/providers/generic/connector/libcpp
    contrib/ydb/library/yql/providers/pq/common
    contrib/ydb/library/yql/providers/pq/comp_nodes
    contrib/ydb/library/yql/providers/pq/gateway/abstract
    contrib/ydb/library/yql/providers/pq/gateway/native
    contrib/ydb/library/yql/providers/pq/proto
    contrib/ydb/library/yql/providers/pq/transform
    contrib/ydb/library/yql/providers/s3/actors_factory
    contrib/ydb/library/yql/providers/s3/proto
    contrib/ydb/library/yql/providers/solomon/gateway
    contrib/ydb/library/yql/providers/ydb_external/common
    contrib/ydb/library/yql/providers/ydb_external/provider
    contrib/ydb/library/yql/providers/yt/gateway/clients/message_stream
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/adapters/executor
    contrib/ydb/public/sdk/cpp/adapters/issue
    contrib/ydb/public/sdk/cpp/src/client/extensions/discovery_mutator
    yql/essentials/core/dq_integration/transform
    yql/essentials/public/issue
    yt/yql/providers/yt/gateway/native
    yt/yql/providers/yt/lib/yt_download
    yt/yql/providers/yt/mkql_dq
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    actors
)
