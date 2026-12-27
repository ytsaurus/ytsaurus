LIBRARY()

SRCS(
    manager.cpp
    GLOBAL behaviour.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/gateway/actors
    contrib/ydb/core/kqp/gateway/utils
    contrib/ydb/core/protos
    contrib/ydb/core/protos/schemeshard
    contrib/ydb/core/resource_pools
    contrib/ydb/services/metadata
    contrib/ydb/services/metadata/abstract
    contrib/ydb/services/metadata/manager
    contrib/ydb/services/workload_manager/metadata_subscription/resource_pool_classifier
)

YQL_LAST_ABI_VERSION()

END()
