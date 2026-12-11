LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    authentication.cpp
    controller_channel.cpp
    marker_validation.cpp
)

PEERDIR(
    yt/yt/client
    yt/yt/core
    yt/yt_proto/yt/flow/controller/proto
)

END()

RECURSE_FOR_TESTS(
    unittests
)
