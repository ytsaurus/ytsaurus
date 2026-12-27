LIBRARY()

PEERDIR(
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/persqueue/public/schema
    contrib/ydb/core/ydb_convert
    contrib/ydb/library/persqueue/topic_parser
    contrib/ydb/public/api/protos
    contrib/ydb/services/persqueue_v1/actors/schema/common
)

SRCS(
    actors.cpp
    alter_topic.cpp
    create_topic.cpp
    describe_consumer.cpp
    describe_partition.cpp
    describe_topic.cpp
    drop_topic.cpp
)

END()

RECURSE_FOR_TESTS(
    ut
)
