GTEST(unittester-flow-flea)

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    codec_ut.cpp
)

PEERDIR(
    library/cpp/yt/error
    library/cpp/yt/farmhash
    yt/yt/flow/library/cpp/flea
)

SIZE(SMALL)

END()
