LIBRARY()

SRCS(
    grpc_service.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/discovery
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/tx/tx_proxy
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc/draft
)

END()
