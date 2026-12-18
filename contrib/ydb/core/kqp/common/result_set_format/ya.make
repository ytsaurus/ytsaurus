YQL_LIBRARY()

SRCS(
    kqp_result_set_builders.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    contrib/ydb/core/formats/arrow
    contrib/ydb/public/api/protos
    contrib/ydb/library/mkql_proto/protos
    contrib/ydb/library/yql/dq/proto
    contrib/ydb/library/yql/dq/runtime
    yql/essentials/minikql
    yql/essentials/public/udf
)

END()
