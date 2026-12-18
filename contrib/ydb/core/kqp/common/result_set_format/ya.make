YQL_LIBRARY()

SRCS(
    kqp_result_set_builders.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/kqp/common/result_set_format/settings
    contrib/ydb/library/mkql_proto/protos
    contrib/ydb/library/yql/dq/proto
    contrib/ydb/library/yql/dq/runtime
    contrib/ydb/public/api/protos
    yql/essentials/minikql
    yql/essentials/public/udf
)

END()

RECURSE(
    settings
)
