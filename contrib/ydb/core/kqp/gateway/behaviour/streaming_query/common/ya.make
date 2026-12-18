YQL_LIBRARY()

SRCS(
    utils.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/protos
    contrib/ydb/library/conclusion
    contrib/ydb/library/yql/providers/pq/proto
    contrib/ydb/library/yverify_stream
    yql/essentials/minikql
    yql/essentials/sql/v1/translation
)

END()
