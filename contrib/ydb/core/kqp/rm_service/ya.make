LIBRARY()

SRCS(
    kqp_resource_estimation.cpp
    kqp_resource_info_exchanger.cpp
    kqp_rm_memory_quota.cpp
    kqp_rm_service.cpp
    kqp_snapshot_manager.cpp
)

PEERDIR(
    library/cpp/html/pcdata
    contrib/ydb/core/actorlib_impl
    contrib/ydb/core/base
    contrib/ydb/core/cms/console/events
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/common/warmup
    contrib/ydb/core/kqp/counters
    contrib/ydb/core/mind
    contrib/ydb/core/mon
    contrib/ydb/core/node_whiteboard
    contrib/ydb/core/protos
    contrib/ydb/core/resource_pools
    contrib/ydb/core/tablet
    contrib/ydb/core/util
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/interconnect
    contrib/ydb/library/yql/dq/actors/compute
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
