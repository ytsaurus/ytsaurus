LIBRARY()

SRCS(
    grpc_service_v1.cpp
    grpc_service_v2.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/jaeger_tracing
    contrib/ydb/library/actors/core
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc
)

END()

RECURSE_FOR_TESTS(
    ut
)
