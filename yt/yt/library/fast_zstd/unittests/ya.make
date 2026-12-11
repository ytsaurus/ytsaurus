GTEST(unittester-fast-zstd)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    decoder_test_base.cpp
    decoder_ut.cpp
    frame_builder.cpp
    sequences_ut.cpp
)

IF (ARCH_X86_64 AND OS_LINUX)
    SRCS(
        fse_counts_ut.cpp
        literals_ut.cpp
    )
ENDIF()

PEERDIR(
    yt/yt/library/fast_zstd
    yt/yt/core/test_framework
    contrib/libs/zstd
)

SIZE(SMALL)

END()
