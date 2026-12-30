GTEST(unittester-flow-client)

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    controller_channel_ut.cpp
    marker_validation_ut.cpp
)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    yt/yt/core/test_framework
    yt/yt/flow/library/cpp/client
)

SIZE(SMALL)

END()
