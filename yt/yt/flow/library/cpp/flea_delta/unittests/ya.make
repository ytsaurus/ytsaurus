GTEST(unittester-flow-flea-delta)

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    bytes_ut.cpp
    codec_ut.cpp
    columns_ut.cpp
    output_ut.cpp
    protobuf_ut.cpp
    range_ut.cpp
)

PEERDIR(
    contrib/libs/protobuf
    contrib/libs/xxhash
    library/cpp/testing/gtest
    library/cpp/testing/gtest_extensions
    library/cpp/yt/error
    yt/yt/flow/library/cpp/flea_delta
    yt/yt/flow/library/cpp/flea_delta/unittests/proto
)

SIZE(SMALL)

END()
