YQL_LIBRARY()

SRCS(
    config.cpp
    inflight_limiter.cpp
    pq_database.cpp
    pq_rl_helpers.cpp
    pqdata_transaction_compat.cpp
    utils.cpp
    write_id.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/metering
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/persqueue/public/cloud_events
    contrib/ydb/core/protos
    contrib/ydb/core/tx/scheme_board
    contrib/ydb/library/actors/core
)

END()

RECURSE(
    cluster_tracker
    codecs
    dataplane
    counters
    describer
    fetcher
    ru_quoter
    list_topics
    metrics
    mlp
    nameresolver
    partition_index_generator
    partition_key_range
    reset_offset
    schema
    write_meta
    write_sessions_quoter
    cloud_events
)
