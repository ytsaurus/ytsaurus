UNITTEST_FOR(contrib/ydb/public/sdk/cpp/src/client/topic)
INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/sdk/cpp/sdk_common_arcadia.inc)

FORK_SUBTESTS()

SRCS(
    read_session_replication_ut.cpp
)

PEERDIR(
    library/cpp/containers/disjoint_interval_tree
    library/cpp/testing/common
    contrib/ydb/public/api/grpc
)

END()
