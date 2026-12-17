LIBRARY()

SRCS(
    physical_graph_rescaling.cpp
    pq_topic_resolver.cpp
    streaming_query_controller.cpp
)

PEERDIR(
    library/cpp/protobuf/interop
    contrib/ydb/core/base
    contrib/ydb/core/fq/libs/checkpointing
    contrib/ydb/core/fq/libs/state
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/executer_actor
    contrib/ydb/core/kqp/federated_query/actors
    contrib/ydb/core/kqp/predictor
    contrib/ydb/core/kqp/script_executions/common
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
    contrib/ydb/library/services
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yql/dq/proto
    contrib/ydb/library/yql/dq/tasks
    contrib/ydb/library/yql/providers/pq/common
    contrib/ydb/library/yql/providers/pq/gateway/abstract
    contrib/ydb/library/yql/providers/pq/proto
    contrib/ydb/library/yverify_stream
    yql/essentials/core/issue
    yql/essentials/providers/common/proto
    yql/essentials/providers/common/structured_token
    yql/essentials/public/issue
)

YQL_LAST_ABI_VERSION()

END()
