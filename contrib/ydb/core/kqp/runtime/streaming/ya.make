YQL_LIBRARY()

SRCS(
    kqp_streaming_aggregation.cpp
)

PEERDIR(
    contrib/libs/fmt
    library/cpp/threading/future
    contrib/ydb/core/kqp/runtime/common
    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/helpers
    contrib/ydb/library/mkql_proto
    contrib/ydb/library/query_actor
    contrib/ydb/library/sql_identifier
    contrib/ydb/library/yverify_stream
    contrib/ydb/public/sdk/cpp/src/client/params
    contrib/ydb/public/sdk/cpp/src/client/proto
    yql/essentials/minikql/comp_nodes
    yql/essentials/minikql/computation
)

END()

RECURSE_FOR_TESTS(
    ut
)
