LIBRARY()

SRCS(
    grpc_factory.cpp
)

PEERDIR(
    contrib/ydb/core/driver_lib/federated_query
    contrib/ydb/services/fq
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
