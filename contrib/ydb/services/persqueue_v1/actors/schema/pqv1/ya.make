LIBRARY()

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/persqueue/public
    contrib/ydb/core/persqueue/public/schema
    contrib/ydb/library/persqueue/topic_parser
    contrib/ydb/public/api/protos
    contrib/ydb/public/sdk/cpp/src/library/persqueue/obfuscate
    contrib/ydb/services/lib/actors
    contrib/ydb/services/persqueue_v1/actors/schema/common
)

SRCS(
    actors.cpp
    add_consumer.cpp
    alter_topic.cpp
    common.cpp
    create_topic.cpp
    drop_topic.cpp
    remove_consumer.cpp
)

END()

RECURSE_FOR_TESTS(
    ut
)
