YQL_LIBRARY()

SRCS(
    table_queries.cpp
)

PEERDIR(
    contrib/ydb/services/workload_manager/common

    contrib/ydb/library/query_actor

    contrib/ydb/library/table_creator
)

END()
