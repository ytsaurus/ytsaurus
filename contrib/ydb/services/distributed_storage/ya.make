LIBRARY()

SRCS(
    grpc_service.cpp
)

PEERDIR(
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/library/grpc/server
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
)

END()

RECURSE_FOR_TESTS(
    ut
)
