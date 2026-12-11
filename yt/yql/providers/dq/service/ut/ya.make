UNITTEST_FOR(yt/yql/providers/dq/service)

SRCS(
    grpc_session_ut.cpp
)

PEERDIR(
    contrib/ydb/library/actors/core
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
