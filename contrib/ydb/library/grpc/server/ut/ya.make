UNITTEST_FOR(contrib/ydb/library/grpc/server)

SIZE(MEDIUM)

PEERDIR(
    contrib/libs/googleapis-common-protos
    contrib/ydb/library/grpc/server
    contrib/ydb/public/api/grpc
)

SRCS(
    grpc_request_ut.cpp
    grpc_response_ut.cpp
    stream_adaptor_ut.cpp
)

END()

