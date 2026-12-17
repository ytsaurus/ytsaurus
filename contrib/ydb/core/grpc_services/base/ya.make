LIBRARY()

SRCS(
    base.cpp
    path_aliasing.cpp
    base_service.h
    base.h
    request_paths.h
    http_database_access_verdict.h
)

PEERDIR(
    contrib/ydb/core/audit
    contrib/ydb/core/path_aliasing
    contrib/ydb/library/grpc/server
    library/cpp/string_utils/quote
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services/counters
    contrib/ydb/core/grpc_streaming
    contrib/ydb/core/jaeger_tracing
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/client/resources
    yql/essentials/public/issue
)

GENERATE_ENUM_SERIALIZATION(http_database_access_verdict.h)

END()

RECURSE_FOR_TESTS(
    ut
)
