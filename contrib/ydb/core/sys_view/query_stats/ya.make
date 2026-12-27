YQL_LIBRARY()

SRCS(
    query_metrics.h
    query_metrics.cpp
    query_stats.h
    query_stats.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/runtime/common
    contrib/ydb/core/sys_view/common
    contrib/ydb/core/sys_view/scan
    contrib/ydb/core/sys_view/service
    contrib/ydb/library/actors/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
