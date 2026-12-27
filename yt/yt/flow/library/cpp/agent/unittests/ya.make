GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    agent_ut.cpp
    config_ut.cpp
)

PEERDIR(
    yt/yt/client/unittests/mock
    yt/yt/core/test_framework
    yt/yt/flow/library/cpp/agent
    yt/yt/flow/library/cpp/agent_server
)

END()
