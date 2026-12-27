YQL_LIBRARY()

SRCS(
    request_actor.cpp
    request_actor_cb.cpp
    config.cpp
    common.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/grpc_services/local_rpc
    contrib/ydb/core/protos
    contrib/ydb/library/accessor
    contrib/ydb/library/aclib
    contrib/ydb/library/actors/core
    contrib/ydb/library/conclusion
    contrib/ydb/public/api/protos
    yql/essentials/public/issue
)

END()
