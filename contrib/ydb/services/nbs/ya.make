LIBRARY()

SRCS(
    classic_grpc_service.cpp
    classic_grpc_service_adapter.cpp
    grpc_service.cpp
)

PEERDIR(
    contrib/ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service
    contrib/ydb/core/nbs/cloud/storage/core/libs/common
    contrib/ydb/public/api/grpc
    contrib/ydb/library/grpc/server
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
)

END()

RECURSE_FOR_TESTS(
    ut
)
