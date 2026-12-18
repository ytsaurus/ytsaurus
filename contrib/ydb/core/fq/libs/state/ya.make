LIBRARY()

PEERDIR(
    library/cpp/threading/future
    contrib/ydb/core/base
    contrib/ydb/core/fq/libs/checkpointing/events
    contrib/ydb/core/fq/libs/graph_params/proto
    contrib/ydb/library/accessor
    contrib/ydb/library/actors/async
    contrib/ydb/library/actors/core
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yql/dq/proto
    contrib/ydb/library/yql/dq/runtime
    contrib/ydb/library/yql/providers/pq/common
    contrib/ydb/library/yql/providers/pq/proto
    contrib/ydb/library/yql/providers/pq/task_meta
    contrib/ydb/library/yverify_stream
    yql/essentials/core/sql_types
    yql/essentials/minikql
    yql/essentials/public/issue
    yql/essentials/public/issue/protos
)

SRCS(
    dq_stage_state_recovery_info.cpp
    dq_state_load_plan.cpp
    dq_state_load_plan_resolver.cpp
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
