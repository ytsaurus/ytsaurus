LIBRARY()

SRCS(
    cluster_discovery_service.cpp
    cluster_discovery_worker.cpp
    counters.cpp
    grpc_service.cpp
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/mind/address_classification
    contrib/ydb/core/mon
    contrib/ydb/core/persqueue/public/cluster_tracker
    contrib/ydb/core/protos
    contrib/ydb/core/util
    contrib/ydb/library/actors/core
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/services/persqueue_cluster_discovery/cluster_ordering
)

END()

RECURSE(
    cluster_ordering
)

RECURSE_FOR_TESTS(
    ut
)
