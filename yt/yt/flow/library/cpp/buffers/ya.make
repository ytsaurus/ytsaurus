LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    max_rate_estimator.cpp
    offered_rate_estimator.cpp
)

PEERDIR(
    yt/yt/core
)

END()

RECURSE(
    unittests
)
