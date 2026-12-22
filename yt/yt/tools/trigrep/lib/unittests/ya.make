GTEST(unittester-tools-trigrep)

SIZE(MEDIUM)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    block_matcher_ut.cpp
    frame_buffer_pool_ut.cpp
    frame_decoder_ut.cpp
    frame_read_ahead_ut.cpp
    frame_selector_ut.cpp
    index_builder_ut.cpp
    index_io_policy_ut.cpp
    line_filter_ut.cpp
    line_matcher_ut.cpp
    match_writer_ut.cpp
    search_ut.cpp
    trigram_query_ut.cpp
    trindex_reader_ut.cpp
    zstd_frame_walker_ut.cpp
    zstd_reader_ut.cpp
)

PEERDIR(
    contrib/libs/zstd
    library/cpp/streams/zstd

    yt/yt/core
    yt/yt/core/test_framework

    yt/yt/tools/trigrep/lib
    yt/yt/tools/trigrep/lib/unittests/lib
)

FORK_SUBTESTS(MODULO)

SPLIT_FACTOR(10)

END()

RECURSE(
    lib
)
