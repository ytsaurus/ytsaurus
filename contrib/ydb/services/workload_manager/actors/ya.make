YQL_LIBRARY()

SRCS(
    cpu_load_actors.cpp
    pool_handlers_actors.cpp
    resource_pool_tracker.cpp
    scheme_actors.cpp
    workload_manager_state_actor.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/cms/console/events
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/runtime/scheduler
    contrib/ydb/core/protos
    contrib/ydb/core/protos/schemeshard
    contrib/ydb/core/resource_pools
    contrib/ydb/core/tx/schemeshard
    contrib/ydb/core/tx/tx_proxy
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/library/query_actor
    contrib/ydb/library/table_creator
    contrib/ydb/services/workload_manager/common
    contrib/ydb/services/workload_manager/tables
)

END()

RECURSE_FOR_TESTS(
    ut
)
