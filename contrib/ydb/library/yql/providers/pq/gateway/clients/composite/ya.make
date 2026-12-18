YQL_LIBRARY()

SRCS(
    yql_pq_composite_read_session.cpp
)

PEERDIR(
    library/cpp/protobuf/interop
    library/cpp/threading/future
    contrib/ydb/library/accessor
    contrib/ydb/library/actors/core
    contrib/ydb/library/services
    contrib/ydb/library/signals
    contrib/ydb/library/yql/dq/common
    contrib/ydb/library/yql/providers/abstract
    contrib/ydb/library/yql/providers/pq/common
    contrib/ydb/library/yql/providers/pq/gateway/abstract
    contrib/ydb/library/yverify_stream
)

END()
