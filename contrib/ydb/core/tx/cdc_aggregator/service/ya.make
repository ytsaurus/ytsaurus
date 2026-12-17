LIBRARY()

SRCS(
    cdc_aggregator_heartbeat_delivery.cpp
    cdc_aggregator_heartbeat_delivery_proto.cpp
    service.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/persqueue/common
    contrib/ydb/core/protos
    contrib/ydb/core/tablet
    contrib/ydb/core/tx/cdc_aggregator/public
    contrib/ydb/library/actors/core
    contrib/ydb/library/services
)

END()

RECURSE_FOR_TESTS(
    ut
)
