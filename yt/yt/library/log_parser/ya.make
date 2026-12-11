LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    codec.cpp
    range_decoder.cpp
)

PEERDIR(
    contrib/libs/zstd
    library/cpp/yt/assert
    library/cpp/yt/error
    library/cpp/yt/misc
)

END()
