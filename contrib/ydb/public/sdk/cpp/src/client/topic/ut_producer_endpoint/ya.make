UNITTEST_FOR(contrib/ydb/public/sdk/cpp/src/client/topic)
INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/sdk/cpp/sdk_common_arcadia.inc)

FORK_SUBTESTS()

SRCS(
    endpoint_ut.cpp
    producer_teardown_ut.cpp
)

PEERDIR(
    contrib/ydb/public/api/grpc
)

END()
