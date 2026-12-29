GTEST(unittester-plugin)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    protocol_ut.cpp
)

PEERDIR(
    yt/yt/core
    yt/yt/core/rpc/grpc
    yt/yt/core/test_framework
    yt/yt/library/plugin
    library/cpp/testing/common
)

SIZE(MEDIUM)

END()
