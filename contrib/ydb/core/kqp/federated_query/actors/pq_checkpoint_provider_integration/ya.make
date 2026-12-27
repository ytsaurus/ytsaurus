LIBRARY()

SRCS(
    pq_checkpoint_provider_integration.cpp
)

PEERDIR(
    library/cpp/json
    contrib/ydb/core/fq/libs/checkpointing
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/providers/common/token_accessor/client
    contrib/ydb/library/yql/providers/pq/gateway/abstract
    contrib/ydb/library/yql/providers/pq/gateway/clients/message_stream
    contrib/ydb/library/yql/providers/pq/proto
    contrib/ydb/library/yql/providers/pq/task_meta
    contrib/ydb/library/yverify_stream
    contrib/ydb/public/sdk/cpp/adapters/issue
    contrib/ydb/public/sdk/cpp/src/client/federated_topic
    contrib/ydb/services/scheme_secret
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
