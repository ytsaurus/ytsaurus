YQL_LIBRARY()

SRCS(
    kqp_predictor.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/expr_nodes
    contrib/ydb/library/accessor
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/dq/expr_nodes
    contrib/ydb/library/yql/dq/proto
    yql/essentials/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
