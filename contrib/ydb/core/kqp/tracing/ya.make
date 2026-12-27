LIBRARY()

SRCS(
    kqp_compile_trace.cpp
    kqp_compile_trace_transformer.cpp
    kqp_execution_rendering.cpp
    kqp_scan_rendering.cpp
    kqp_shard_rendering.cpp
    kqp_query_rendering.cpp
    kqp_task_rendering.cpp
)

PEERDIR(
    library/cpp/threading/future
    library/cpp/time_provider
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/protos
    contrib/ydb/library/actors/wilson
    contrib/ydb/library/wilson_ids
    contrib/ydb/library/yql/dq/proto
    contrib/ydb/library/yql/dq/actors
    contrib/ydb/library/yql/dq/actors/protos
    contrib/ydb/library/security
    contrib/ydb/public/api/protos
    yql/essentials/ast
    yql/essentials/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
