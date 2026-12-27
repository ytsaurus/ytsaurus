LIBRARY()

SRCS(
    grpc_service.cpp
    private_grpc.cpp
    ydb_over_fq.cpp
)

PEERDIR(
    contrib/ydb/core/fq/libs/grpc
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/grpc_services/ydb_over_fq
    contrib/ydb/library/actors/core
    contrib/ydb/library/grpc/server
    contrib/ydb/library/protobuf_printer
    contrib/ydb/public/api/grpc
    contrib/ydb/public/api/grpc/draft
)

END()
