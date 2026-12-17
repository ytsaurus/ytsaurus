LIBRARY()

SRCS(
    ymq_proxy.cpp
    grpc_service.cpp
    utils.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/protos
    contrib/ydb/core/tx/scheme_board
    contrib/ydb/core/ymq/actor
    contrib/ydb/core/ymq/base
    contrib/ydb/library/actors/core
    contrib/ydb/library/grpc/server
    contrib/ydb/library/http_proxy/error
    contrib/ydb/library/services
    contrib/ydb/public/api/grpc/draft
    yql/essentials/public/issue
)

END()
