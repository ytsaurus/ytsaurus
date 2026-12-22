YQL_LIBRARY()

SRCS(
    processor_scan.h
    scan_actor_base_impl.h
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/runtime/common
    contrib/ydb/core/mind
    contrib/ydb/core/protos
    contrib/ydb/core/sys_view/common
    contrib/ydb/core/sys_view/service
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/core/tx/schemeshard
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yql/dq/actors/protos
    yql/essentials/public/issue
)

END()
