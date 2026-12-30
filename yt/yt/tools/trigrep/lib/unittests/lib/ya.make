LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    counting_invoker.cpp
    deferring_invoker.cpp
    holding_invoker.cpp
    indexed_log.cpp
    line_sink.cpp
    random_text.cpp
    reference_line_filter.cpp
    trigram_query.cpp
    zstd_log.cpp
)

PEERDIR(
    yt/yt/core
    yt/yt/tools/trigrep/lib
)

END()
