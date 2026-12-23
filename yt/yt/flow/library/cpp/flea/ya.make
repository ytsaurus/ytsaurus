LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    codec.cpp
)

PEERDIR(
    library/cpp/yt/coding
    library/cpp/yt/error
    library/cpp/yt/farmhash
    library/cpp/yt/misc
)

END()

RECURSE_FOR_TESTS(
    unittests
)

IF (OPENSOURCE_PROJECT != "yt-cpp-sdk")
    RECURSE_FOR_TESTS(
        fuzz
    )
ENDIF()
