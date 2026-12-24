GTEST(unittester-flow-flea-delta)

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    codec_ut.cpp
)

PEERDIR(
    library/cpp/testing/gtest
    library/cpp/testing/gtest_extensions
    library/cpp/yt/error
    library/cpp/yt/farmhash
    yt/yt/flow/library/cpp/flea_delta
)

SIZE(SMALL)

END()
