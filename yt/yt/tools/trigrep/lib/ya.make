LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    index/frame_selector.cpp
    index/helpers.cpp
    index/index_builder.cpp
    index/index_io_policy.cpp
    index/posting_codec.cpp
    index/trigram_query.cpp
    index/trindex_reader.cpp

    io/frame_buffer_pool.cpp
    io/frame_decoder.cpp
    io/frame_read_ahead.cpp
    io/line_reader.cpp
    io/read_throttler.cpp
    io/uncompressed_reader.cpp
    io/zstd_frame_walker.cpp
    io/zstd_reader.cpp

    matcher/block_matcher.cpp
    matcher/line_matcher.cpp
    matcher/match_writer.cpp
    matcher/regexp_depth.cpp

    search/frame_writer.cpp
    search/index_search.cpp
    search/session.cpp
    search/zstd_search.cpp

    query.cpp
    search.cpp
)

PEERDIR(
    yt/yt/core
    yt/yt/library/log_parser
    yt/yt/library/fast_zstd
    library/cpp/containers/absl
    library/cpp/yt/coding
    contrib/libs/re2
    contrib/libs/zstd
)

END()

RECURSE_FOR_TESTS(
    unittests
)
