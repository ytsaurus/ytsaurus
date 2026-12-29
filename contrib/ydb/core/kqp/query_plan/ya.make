YQL_LIBRARY()

SRCS(
    cs_scan_stats.cpp
    query_plan.cpp
    rbo_plan.cpp
)

PEERDIR(
    library/cpp/json
    library/cpp/protobuf/json
    contrib/ydb/core/kqp/common/stats
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/dq/actors/protos
    yql/essentials/utils/log
)

END()

RECURSE_FOR_TESTS(
    ut
)
