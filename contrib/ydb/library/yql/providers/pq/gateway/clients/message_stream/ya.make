LIBRARY()

SRCS(
    yql_pq_message_stream_client.cpp
)

PEERDIR(
    contrib/ydb/library/yql/providers/abstract
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/adapters/issue
    contrib/ydb/library/yverify_stream
    contrib/ydb/public/sdk/cpp/src/client/topic
)

END()
