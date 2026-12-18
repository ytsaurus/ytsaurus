LIBRARY()

SRCS(
    queue_url_holder.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/services/sqs_topic/queue_url
)

END()
