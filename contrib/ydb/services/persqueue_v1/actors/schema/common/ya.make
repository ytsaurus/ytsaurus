LIBRARY()

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/persqueue/public
)

SRCS(
    grpc_proxy_actor.cpp
)

END()
