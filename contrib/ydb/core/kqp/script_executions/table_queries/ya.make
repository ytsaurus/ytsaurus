LIBRARY()

SRCS(
    kqp_script_executions.cpp
)

PEERDIR(
    contrib/libs/fmt
    library/cpp/json
    library/cpp/protobuf/interop
    library/cpp/protobuf/json
    library/cpp/retry
    contrib/ydb/core/fq/libs/common
    contrib/ydb/core/kqp/common
    contrib/ydb/core/kqp/common/events
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/kqp/common/stats
    contrib/ydb/core/kqp/counters
    contrib/ydb/core/kqp/script_executions/common
    contrib/ydb/core/kqp/script_executions/proto
    contrib/ydb/core/kqp/script_executions/run_script_actor
    contrib/ydb/core/protos
    contrib/ydb/core/util
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/library/query_actor
    contrib/ydb/library/table_creator
    contrib/ydb/library/yql/providers/pq/proto
    contrib/ydb/public/api/protos
    contrib/ydb/public/lib/scheme_types
    contrib/ydb/public/sdk/cpp/src/client/params
    contrib/ydb/public/sdk/cpp/src/client/result
    contrib/ydb/public/sdk/cpp/src/library/operation_id
    yql/essentials/public/issue
)

GENERATE_ENUM_SERIALIZATION(kqp_script_executions_impl.h)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
