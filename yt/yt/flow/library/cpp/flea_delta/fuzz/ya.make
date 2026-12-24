FUZZ()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

TAG(
    ya:fat
)

SRCS(
    codec_fuzz.cpp
)

PEERDIR(
    library/cpp/yt/assert
    library/cpp/yt/error
    library/cpp/yt/farmhash
    yt/yt/flow/library/cpp/flea_delta
)

SIZE(LARGE)

END()
