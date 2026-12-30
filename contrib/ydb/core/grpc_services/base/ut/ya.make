UNITTEST_FOR(contrib/ydb/core/grpc_services/base)

SRCS(
    local_grpc_ut.cpp
    path_aliasing_ut.cpp
)

PEERDIR(
    contrib/ydb/core/grpc_services/local_rpc
    contrib/ydb/core/protos
    contrib/ydb/core/testlib
    yql/essentials/sql/pg_dummy
)

END()
