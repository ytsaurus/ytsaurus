YQL_LIBRARY()

SRCS(
    kqp_query_data.cpp
    kqp_prepared_query.cpp
    kqp_request_predictor.cpp
    kqp_type_mismatch.cpp
)

PEERDIR(
    library/cpp/protobuf/util
    contrib/ydb/core/actorlib_impl
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/result_set_format
    contrib/ydb/core/kqp/common/result_set_format/settings
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/expr_nodes
    contrib/ydb/core/kqp/predictor
    contrib/ydb/core/scheme/mkql
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/dq/expr_nodes
    contrib/ydb/library/yql/dq/proto
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/public/sdk/cpp/src/library/operation_id/protos
    yql/essentials/providers/result/expr_nodes
)

END()
