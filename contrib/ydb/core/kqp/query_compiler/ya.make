LIBRARY()

SRCS(
    kqp_mkql_compiler.cpp
    kqp_olap_compiler.cpp
    kqp_query_compiler.cpp
    vector_execution/kqp_vector_execution.cpp
)

PEERDIR(
    contrib/ydb/core/formats
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/predictor
    contrib/ydb/core/kqp/query_compiler/remote_embedder
    contrib/ydb/core/kqp/runtime/common
    contrib/ydb/core/kqp/tracing
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
    contrib/ydb/library/mkql_proto
    contrib/ydb/library/yql/dq/opt
    contrib/ydb/library/yql/dq/tasks
    contrib/ydb/library/yql/dq/type_ann
    contrib/ydb/library/yql/providers/dq/common
    contrib/ydb/library/yql/providers/dq/expr_nodes
    contrib/ydb/library/yql/providers/pq/proto
    contrib/ydb/library/yql/providers/s3/expr_nodes
    yql/essentials/core
    yql/essentials/core/arrow_kernels/request
    yql/essentials/core/dq_integration
    yql/essentials/minikql
    yql/essentials/providers/common/mkql
    yql/essentials/utils
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    remote_embedder
)
