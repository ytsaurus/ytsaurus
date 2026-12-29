YQL_LIBRARY()

SRCS(
    databases_tracker.cpp
    pools_tracker.cpp
    resource_pool_registry.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/runtime/scheduler
    contrib/ydb/core/protos
    contrib/ydb/core/protos/schemeshard
    contrib/ydb/core/resource_pools
    contrib/ydb/core/scheme
    contrib/ydb/core/tx/scheme_board
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/core/tx/schemeshard
    contrib/ydb/library/actors/core
    contrib/ydb/services/workload_manager/common
)

END()

RECURSE_FOR_TESTS(
    ut
)
