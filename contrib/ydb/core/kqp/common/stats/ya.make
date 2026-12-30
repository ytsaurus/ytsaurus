YQL_LIBRARY()

SRCS(
    cs_scan_stats.cpp
    progress.cpp
    query_stats.cpp
    ru_calc.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/library/yql/dq/actors/protos
    contrib/ydb/public/api/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
