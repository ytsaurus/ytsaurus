LIBRARY()

SRCS(
    grpc_service.cpp
)

PEERDIR(
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/public/sdk/cpp/src/client/resources
)

END()
