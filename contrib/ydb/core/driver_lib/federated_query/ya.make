LIBRARY()

SRCS(
    federated_query.h
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
    contrib/ydb/library/actors/core
    contrib/ydb/library/grpc/server
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    grpc
    init
)
