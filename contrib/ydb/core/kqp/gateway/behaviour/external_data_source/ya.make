LIBRARY()

SRCS(
    manager.cpp
    GLOBAL behaviour.cpp
)

PEERDIR(
    contrib/ydb/core/grpc_services/local_rpc
    contrib/ydb/core/kqp/federated_query/actors
    contrib/ydb/core/kqp/gateway/actors
    contrib/ydb/core/kqp/gateway/utils

    contrib/ydb/library/conclusion
    contrib/ydb/library/yql/dq/actors

    contrib/ydb/services/metadata/abstract
    contrib/ydb/services/metadata/initializer
    contrib/ydb/services/metadata/secret
    contrib/ydb/services/scheme_secret
)

YQL_LAST_ABI_VERSION()

END()
