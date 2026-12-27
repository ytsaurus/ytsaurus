YQL_LIBRARY()

SRCS(
    table_queries.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/kqp/common/simple
    contrib/ydb/library/actors/core
    contrib/ydb/library/query_actor
    contrib/ydb/library/table_creator
    contrib/ydb/services/workload_manager/common
)

END()
