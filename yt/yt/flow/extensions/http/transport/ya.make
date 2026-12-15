LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    helpers.cpp
)

PEERDIR(
    yt/yt/core/http
)

END()
