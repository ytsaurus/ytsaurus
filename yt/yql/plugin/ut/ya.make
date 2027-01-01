GTEST(unittester-yql-plugin)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    config_ut.cpp
    process_ut.cpp
)

PEERDIR(
    yt/yql/plugin
    yt/yql/plugin/process
    yt/yql/providers/dq/config
    yt/yt/core/test_framework
)

SIZE(SMALL)

END()
