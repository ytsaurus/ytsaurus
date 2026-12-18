YQL_LIBRARY()

SRCS(
    partition_stats.h
    partition_stats.cpp
    top_partitions.h
    top_partitions.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/runtime/common
    contrib/ydb/core/sys_view/common
    contrib/ydb/core/sys_view/partition_stats/collector
    contrib/ydb/core/sys_view/scan
    contrib/ydb/library/actors/core
)

END()

RECURSE(
    collector
)

RECURSE_FOR_TESTS(
    ut
)
