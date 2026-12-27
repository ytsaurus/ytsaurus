LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    time_parser.cpp
    log_slice_engine.cpp
)

PEERDIR(
    yt/yt/library/log_parser
    library/cpp/yt/assert
    library/cpp/yt/error
    library/cpp/yt/misc
)

END()
