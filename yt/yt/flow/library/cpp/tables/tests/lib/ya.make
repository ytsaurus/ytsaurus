LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    helpers.cpp
)

PEERDIR(
    yt/yt/client
    yt/yt/core/test_framework
    yt/yt/flow/library/cpp/misc
    yt/yt/flow/library/cpp/pipeline_tables
    yt/yt/flow/library/cpp/tables
)

END()
