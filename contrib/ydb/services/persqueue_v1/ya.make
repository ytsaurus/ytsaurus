LIBRARY()

SRCS(
    grpc_pq_read.cpp
    grpc_pq_read.h
    grpc_pq_schema.cpp
    grpc_pq_schema.h
    grpc_pq_write.cpp
    grpc_pq_write.h
    persqueue.cpp
    persqueue.h
    services_initializer.cpp
    topic.cpp
    topic_deferred_publish.cpp
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/persqueue/common
    contrib/ydb/core/persqueue/public/cluster_tracker
    contrib/ydb/core/protos
    contrib/ydb/core/tx/scheme_board
    contrib/ydb/library/actors/core
    contrib/ydb/library/cloud_permissions
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/public/api/protos
    contrib/ydb/services/persqueue_v1/actors
    contrib/ydb/services/persqueue_v1/actors/schema/pqv1
    contrib/ydb/services/persqueue_v1/actors/schema/topic
)

END()

RECURSE(
    actors
)

RECURSE_FOR_TESTS(
    ut
    ut/new_schemecache_ut
    ut/describes_ut
    ut/direct_read_restore_ut
    ut/tablet_restart_session_ut
)
