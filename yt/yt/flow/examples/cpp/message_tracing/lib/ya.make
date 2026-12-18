LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    GLOBAL message_tracing_process_function.cpp
)

PEERDIR(
    yt/yt/flow/library/cpp/common
)

END()
