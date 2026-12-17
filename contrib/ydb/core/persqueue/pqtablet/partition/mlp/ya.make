LIBRARY()

SRCS(
    mlp_common.cpp
    mlp_consumer.cpp
    mlp_consumer_app.cpp
    mlp_consumer_metrics.cpp
    mlp_consumer_order.cpp
    mlp_dlq_mover.cpp
    mlp_message_enricher.cpp
    mlp_storage.cpp
    mlp_storage__serialization.cpp
)

PEERDIR(
    library/cpp/iterator
    contrib/ydb/core/base
    contrib/ydb/core/persqueue/common
    contrib/ydb/core/persqueue/common/proxy
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/persqueue/pqtablet/common
    contrib/ydb/core/persqueue/public
    contrib/ydb/core/persqueue/public/metrics
    contrib/ydb/core/persqueue/public/describer
    contrib/ydb/core/persqueue/public/write_meta
    contrib/ydb/core/util
    contrib/ydb/core/ymq/proto
    contrib/ydb/library/persqueue/topic_parser
)

GENERATE_ENUM_SERIALIZATION(mlp_consumer_order.h)
GENERATE_ENUM_SERIALIZATION(mlp_storage.h)

END()

RECURSE_FOR_TESTS(
    ut
)
