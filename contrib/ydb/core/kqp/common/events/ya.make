YQL_LIBRARY()

SRCS(
    events.cpp
    query.cpp
    query_impl.cpp
    scan_stats.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    contrib/ydb/core/base
    contrib/ydb/core/formats/arrow
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/grpc_services/cancelation
    contrib/ydb/core/kqp/common/compilation
    contrib/ydb/core/kqp/common/result_set_format/settings
    contrib/ydb/core/kqp/common/shutdown
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/core/protos
    contrib/ydb/core/resource_pools
    contrib/ydb/core/scheme
    contrib/ydb/core/util
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/library/formats/arrow/validation
    contrib/ydb/library/yql/dq/actors
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/library/operation_id
)

GENERATE_ENUM_SERIALIZATION(script_executions.h)

END()
