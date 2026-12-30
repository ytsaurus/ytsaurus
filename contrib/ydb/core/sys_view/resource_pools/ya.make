YQL_LIBRARY()

SRCS(
    resource_pools.h
    resource_pools.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/runtime/common
    contrib/ydb/core/sys_view/common
    contrib/ydb/core/sys_view/scan
    contrib/ydb/library/actors/core
    contrib/ydb/library/table_creator
)

END()
