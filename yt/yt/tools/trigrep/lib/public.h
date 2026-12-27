#pragma once

#include <yt/yt/library/log_parser/public.h>

#include <util/system/types.h>

#include <util/generic/size_literals.h>

#include <library/cpp/yt/error/error_code.h>

#include <library/cpp/yt/misc/enum.h>

#include <library/cpp/yt/memory/ref_counted.h>

namespace NYT::NTrigrep {

////////////////////////////////////////////////////////////////////////////////

using NLogParser::EInputCodec;

constexpr auto DefaultIndexExtension = ".trindex";

constexpr int DefaultMaxIndexTrigramCount = 8192;
constexpr int DefaultMaxIndexFrameCount = 250'000;
constexpr i64 DefaultMaxIndexChunkMemoryUsage = 32_MB;
constexpr i64 DefaultIndexSeekCost = 512_KB;
constexpr i64 MaxIndexSeekCost = 1_GB;
constexpr i64 DefaultMaxContextBytes = 16_MB;
constexpr i64 DefaultMaxFrameMatchCount = 256 * 1024;

struct TQuery;
struct TByteRange;
struct TLineRange;
struct TMatchRange;
struct TSearchOptions;
struct TInputOptions;
struct TSearchLine;
struct TSearchResult;

DECLARE_REFCOUNTED_STRUCT(ICompiledQuery)
DECLARE_REFCOUNTED_STRUCT(ISearchSession)

YT_DEFINE_ERROR_ENUM(
    ((SearchFailed)         (41100))
    ((ZstdDecoderFallback)  (41101))
    ((LineTruncated)        (41103))
);

DEFINE_ENUM(ESearchLineKind,
    (Context)
    (Match)
);

DEFINE_ENUM(EReadSource,
    (Input)
    (Index)
);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep
