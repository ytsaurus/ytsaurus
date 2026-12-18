UNITTEST_FOR(contrib/ydb/core/grpc_services/base)

SRCS(
    path_aliasing_ut.cpp
)

PEERDIR(
    contrib/ydb/core/protos
    contrib/ydb/core/testlib
    yql/essentials/sql/pg_dummy
)

END()
