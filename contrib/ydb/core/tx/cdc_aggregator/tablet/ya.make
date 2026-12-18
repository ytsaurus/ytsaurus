LIBRARY()

SRCS(
    cdc_aggregator_heartbeat_broadcaster.cpp
    cdc_aggregator_heartbeat_partition_channel.cpp
    cdc_aggregator_heartbeat_tablet_pipe.cpp
    cdc_aggregator_stream.cpp
    cdc_aggregator_stream_proto.cpp
    cdc_aggregator_stream_repository.cpp
    tablet.cpp
    tx_configure_tracking.cpp
    tx_init.cpp
    tx_init_schema.cpp
    tx_partitioning_changed.cpp
    tx_write_heartbeats.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/engine/minikql
    contrib/ydb/core/persqueue/common
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/protos
    contrib/ydb/core/scheme
    contrib/ydb/core/tablet
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/tx/cdc_aggregator/public
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/library/actors/core
    contrib/ydb/public/lib/base
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
