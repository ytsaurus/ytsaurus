LIBRARY()

SRCS(
    yql_pq_file_federated_topic_client.cpp
    yql_pq_file_topic_client.cpp
    yql_pq_file_topic_defs.cpp
)

PEERDIR(
    contrib/ydb/library/yql/providers/abstract
    contrib/ydb/library/yql/providers/pq/gateway/abstract
    contrib/ydb/library/yql/providers/pq/gateway/clients/message_stream
)

END()
