LIBRARY()

SRCS(
    classic_grpc_service.cpp
    classic_grpc_service_adapter.cpp
    grpc_service.cpp
)

PEERDIR(
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/jaeger_tracing
    contrib/ydb/core/nbs/cloud/blockstore/libs/service
    contrib/ydb/core/nbs/cloud/storage/core/libs/common
    contrib/ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service
    contrib/ydb/core/nbs/nbs1_compat_api/cloud/storage/core/protos
    contrib/ydb/library/actors/core
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc/draft
)

END()

RECURSE_FOR_TESTS(
    ut
)
