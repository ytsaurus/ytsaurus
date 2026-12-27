LIBRARY()

SRCS(
    grpc_service.cpp
)

PEERDIR(
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/protos
    contrib/ydb/core/tx/scheme_board
    contrib/ydb/library/actors/core
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc
)

END()
