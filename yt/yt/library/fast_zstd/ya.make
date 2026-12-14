LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    decoder.cpp
    fse_counts.cpp
    helpers.cpp
    literals.cpp
    sequences.cpp
)

IF (ARCH_X86_64 AND OS_LINUX)
    SRCS(
        literals_x86_64.S
        sequences_x86_64.S
    )
    IF (FUZZING OR SANITIZE_COVERAGE)
        CFLAGS(-DFAST_ZSTD_ASM_COVERAGE)
    ENDIF()
ENDIF()

PEERDIR(
    library/cpp/yt/assert
    library/cpp/yt/memory
    library/cpp/yt/misc
)

END()

RECURSE_FOR_TESTS(
    fuzz
    unittests
)
