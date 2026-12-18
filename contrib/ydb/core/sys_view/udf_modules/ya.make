YQL_LIBRARY()

SRCS(
    udf_modules.cpp
)

PEERDIR(
    contrib/ydb/core/kqp/runtime
    contrib/ydb/core/sys_view/common
    contrib/ydb/library/actors/core
    contrib/ydb/library/query_actor
)

END()
