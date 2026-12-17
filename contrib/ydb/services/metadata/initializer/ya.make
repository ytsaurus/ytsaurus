YQL_LIBRARY()

SRCS(
    accessor_init.cpp
    behaviour.cpp
    common.cpp
    events.cpp
    manager.cpp
    object.cpp
    snapshot.cpp
    initializer.cpp
    fetcher.cpp
)

PEERDIR(
    library/cpp/threading/future
    library/cpp/time_provider
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/local_rpc
    contrib/ydb/library/accessor
    contrib/ydb/library/actors/core
    contrib/ydb/services/metadata/abstract
    contrib/ydb/services/metadata/request
)

END()

RECURSE_FOR_TESTS(
    ut
)