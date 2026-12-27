LIBRARY()

SRCS(
    find_empty_history_intervals.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/tx/columnshard/counters
    contrib/ydb/core/tx/columnshard/data_accessor/cache_policy
    contrib/ydb/core/tx/columnshard/engines
    contrib/ydb/core/tx/columnshard/maintenance/cut_history/intervals
    contrib/ydb/core/tx/general_cache/usage
    contrib/ydb/library/actors/core
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    intervals
    ut
)
