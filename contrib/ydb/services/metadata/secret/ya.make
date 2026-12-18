YQL_LIBRARY()

SRCS(
    secret.cpp
    GLOBAL secret_behaviour.cpp
    checker_secret.cpp
    access.cpp
    GLOBAL access_behaviour.cpp
    checker_access.cpp

    manager.cpp
    snapshot.cpp
    initializer.cpp
    fetcher.cpp
)

PEERDIR(
    library/cpp/digest/md5
    contrib/ydb/core/base
    contrib/ydb/core/grpc_services
    contrib/ydb/core/grpc_services/local_rpc
    contrib/ydb/library/accessor
    contrib/ydb/services/metadata/abstract
    contrib/ydb/services/metadata/request
    contrib/ydb/services/metadata/secret/accessor
)

END()

RECURSE_FOR_TESTS(
    ut
)