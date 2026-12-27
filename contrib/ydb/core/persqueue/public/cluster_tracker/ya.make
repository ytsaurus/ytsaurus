YQL_LIBRARY()

SRCS(
    cluster_list.cpp
    cluster_select.cpp
    cluster_tracker.cpp
)

PEERDIR(
    library/cpp/containers/absl
    contrib/ydb/core/persqueue/events
    contrib/ydb/core/persqueue/public
    contrib/ydb/core/grpc_services/cancelation
)

END()

RECURSE_FOR_TESTS(
    ut
)
