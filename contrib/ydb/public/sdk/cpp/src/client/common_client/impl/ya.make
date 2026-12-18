LIBRARY()
INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/sdk/cpp/sdk_common_arcadia.inc)

SRCS(
    client.cpp
)

PEERDIR(
    contrib/ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections
    contrib/ydb/public/sdk/cpp/src/library/time
)

END()
