LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/yt/flow/flow.make.inc)

SRCS(
    arrays.cpp
    bytes.cpp
    checksum_avx2.cpp
    codec.cpp
    columns.cpp
    dense.cpp
    fields.cpp
    match.cpp
    output.cpp
    quick.cpp
    series.cpp
)

PEERDIR(
    contrib/libs/protobuf
    contrib/libs/xxhash
    library/cpp/containers/stack_vector
    library/cpp/yt/error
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
