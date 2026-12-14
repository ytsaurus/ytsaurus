GTEST(flow-cpp-integration-test-failed-message-actions)

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(test_failed_message_actions.cpp)

PEERDIR(
    yt/yt/core/test_framework
    yt/yt/client/cache
    yt/yt/flow/library/cpp/common
    yt/yt/flow/library/cpp/pipeline_tables
    yt/yt/flow/library/cpp/status_profiler
    yt/yt/flow/library/cpp/tables
    yt/yt/flow/library/cpp/tables/tests/lib
    yt/yt/library/query/base
    yt/yt/library/query/engine
)

TAG(ya:huge_logs)
SIZE(MEDIUM)
INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/tests/recipes/local_yt.inc)
REQUIREMENTS(ram:16)

END()
