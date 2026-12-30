GTEST()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    message_tracing_ut.cpp
)

PEERDIR(
    yt/yt/flow/examples/cpp/message_tracing/lib
    yt/yt/flow/library/cpp/common
    yt/yt/flow/library/cpp/process_function/testing
    yt/yt/library/tracing
)

END()
