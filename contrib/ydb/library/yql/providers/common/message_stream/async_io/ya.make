YQL_LIBRARY()
SRCS(read_actor.cpp)
PEERDIR(
    library/cpp/containers/disjoint_interval_tree
    contrib/ydb/library/actors/core
    contrib/ydb/library/services
    contrib/ydb/library/yql/dq/actors/common
    contrib/ydb/library/yql/dq/actors/compute
    contrib/ydb/library/yql/providers/abstract
    contrib/ydb/library/yql/providers/common/message_stream
    yql/essentials/minikql/computation
    yql/essentials/utils/log
)
END()

RECURSE_FOR_TESTS(ut)
