LIBRARY()

SRCS(
    datastreams_proxy.cpp
    grpc_service.cpp
    next_token.cpp
    put_records_actor.cpp
    shard_iterator.cpp
)

PEERDIR(
    library/cpp/digest/md5
    library/cpp/string_utils/base64
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/persqueue/public
    contrib/ydb/core/persqueue/public/list_topics
    contrib/ydb/core/persqueue/public/partition_key_range
    contrib/ydb/core/persqueue/public/schema
    contrib/ydb/core/persqueue/public/write_meta
    contrib/ydb/core/persqueue/writer
    contrib/ydb/core/protos
    contrib/ydb/core/tablet
    contrib/ydb/core/tx/scheme_board
    contrib/ydb/library/actors/core
    contrib/ydb/library/cloud_permissions
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc/draft
    contrib/ydb/public/api/protos
    contrib/ydb/public/lib/base
    contrib/ydb/public/sdk/cpp/src/library/kafka
    contrib/ydb/services/datastreams/codes
    contrib/ydb/services/lib/actors
    contrib/ydb/services/lib/sharding
    contrib/ydb/services/persqueue_v1/actors
)

END()

RECURSE_FOR_TESTS(
    ut
)
