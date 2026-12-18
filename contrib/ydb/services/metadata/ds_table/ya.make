LIBRARY()

SRCS(
    accessor_refresh.cpp
    accessor_snapshot_base.cpp
    accessor_snapshot_simple.cpp
    accessor_subscribe.cpp
    behaviour_registrator_actor.cpp
    config.cpp
    registration.cpp
    scheme_describe.cpp
    service.cpp
    table_exists.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/base
    contrib/ydb/core/grpc_services/local_rpc
    contrib/ydb/core/tx/scheme_cache
    contrib/ydb/core/tx/schemeshard
    contrib/ydb/library/actors/core
    contrib/ydb/services/metadata/common
    contrib/ydb/services/metadata/initializer
    contrib/ydb/services/metadata/scheme_transaction
    contrib/ydb/services/metadata/secret
)

END()

RECURSE_FOR_TESTS(
    ut
)
