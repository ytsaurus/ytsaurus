LIBRARY()

SRCS(
    service.cpp
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
    contrib/ydb/core/base
    contrib/ydb/core/cms/console/events
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/mind
    contrib/ydb/core/protos
    contrib/ydb/core/resource_pools
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/interconnect
    contrib/ydb/services/workload_manager
    contrib/ydb/services/workload_manager/actors
    contrib/ydb/services/workload_manager/common
    contrib/ydb/services/workload_manager/metadata_subscription/resource_pool_classifier
    contrib/ydb/services/workload_manager/tables
)

YQL_LAST_ABI_VERSION()

END()

