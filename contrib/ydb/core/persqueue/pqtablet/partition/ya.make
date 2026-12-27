LIBRARY()

SRCS(
    autopartitioning_manager.cpp
    consumer_offset_tracker.cpp
    deduplication_write_queue.cpp
    key_range_autopartitioning_manager.cpp
    key_range_partition_key.cpp
    message_id_deduplicator.cpp
    offload_actor.cpp
    ownerinfo.cpp
    partition.cpp
    partition_blob_encoder.cpp
    partition_compactification.cpp
    partition_compaction.cpp
    partition_init.cpp
    partition_mlp.cpp
    partition_monitoring.cpp
    partition_read.cpp
    partition_replication.cpp
    partition_reset_offset.cpp
    partition_sourcemanager.cpp
    partition_write.cpp
    sourceid.cpp
    subscriber.cpp
    user_info.cpp
    working_time_counter.cpp
)



PEERDIR(
    library/cpp/containers/absl
    library/cpp/sliding_window
    contrib/ydb/core/backup/impl
    contrib/ydb/core/base
    contrib/ydb/core/jaeger_tracing
    contrib/ydb/core/keyvalue
    contrib/ydb/core/persqueue/common
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/persqueue/pqtablet/blob
    contrib/ydb/core/persqueue/pqtablet/cache
    contrib/ydb/core/persqueue/pqtablet/common
    contrib/ydb/core/persqueue/pqtablet/partition/mirrorer
    contrib/ydb/core/persqueue/pqtablet/partition/mlp
    contrib/ydb/core/persqueue/pqtablet/quota
    contrib/ydb/core/persqueue/public
    contrib/ydb/core/persqueue/public/metrics
    contrib/ydb/core/persqueue/public/counters
    contrib/ydb/core/persqueue/public/write_meta
    contrib/ydb/core/persqueue/public/write_sessions_quoter
    contrib/ydb/core/protos
    contrib/ydb/library/actors/core
    contrib/ydb/library/kll_median
    contrib/ydb/library/persqueue/counter_time_keeper
    contrib/ydb/library/persqueue/topic_parser
    yql/essentials/parser/pg_wrapper/interface/type_desc
)

GENERATE_ENUM_SERIALIZATION(deduplication_write_queue.h)

END()

RECURSE(
    mirrorer
    mlp
)

RECURSE_FOR_TESTS(
    ut
)
