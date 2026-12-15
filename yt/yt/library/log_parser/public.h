#pragma once

#include <library/cpp/yt/misc/enum.h>

#include <util/generic/strbuf.h>

namespace NYT::NLogParser {

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EInputCodec,
    (Uncompressed)
    (Zstd)
    (Gzip)
);

constexpr auto DefaultZstdExtension = ".zst"_sb;
constexpr auto AlternateZstdExtension = ".zstd"_sb;
constexpr auto DefaultGzipExtension = ".gz"_sb;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NLogParser
