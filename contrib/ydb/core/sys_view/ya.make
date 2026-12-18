YQL_LIBRARY()

SRCS(
    factory.h
    scan.h
    scan.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/runtime/common
    contrib/ydb/core/sys_view/auth
    contrib/ydb/core/sys_view/common
    contrib/ydb/core/sys_view/compile_cache
    contrib/ydb/core/sys_view/nodes
    contrib/ydb/core/sys_view/partition_stats
    contrib/ydb/core/sys_view/query_stats
    contrib/ydb/core/sys_view/resource_pool_classifiers
    contrib/ydb/core/sys_view/resource_pools
    contrib/ydb/core/sys_view/scan_factory
    contrib/ydb/core/sys_view/service
    contrib/ydb/core/sys_view/sessions
    contrib/ydb/core/sys_view/show_create
    contrib/ydb/core/sys_view/storage
    contrib/ydb/core/sys_view/streaming_queries
    contrib/ydb/core/sys_view/tablets
    contrib/ydb/core/sys_view/udf_modules
    contrib/ydb/core/tx/schemeshard
    contrib/ydb/core/tx/tx_proxy
    contrib/ydb/core/wrappers
)

END()

RECURSE(
    auth
    common
    nodes
    partition_stats
    processor
    query_stats
    resource_pool_classifiers
    resource_pools
    scan
    scan_factory
    service
    show_create
    storage
    streaming_queries
    tablets
    udf_modules
)

RECURSE_FOR_TESTS(
    ut
    ut_large
)
