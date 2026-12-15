#pragma once

#include "frame_buffer_pool.h"

#include <yt/yt/tools/trigrep/lib/matcher/block_matcher.h>

#include <yt/yt/tools/trigrep/lib/search.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/misc/error.h>

#include <util/system/file.h>

#include <limits>
#include <optional>
#include <vector>

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

// Matches the default worker thread count. One extra frame stays queued so a worker that finishes
// its frame before the frame ahead of it picks the queued one up instead of idling.
constexpr int MaxFramesDecoding = 2;
constexpr int MaxFramesInFlight = MaxFramesDecoding + 1;

struct TFrameDecodeRequest
{
    i64 FileOffset = 0;
    i64 CompressedSize = 0;
    i64 FirstSearchLine = 0;
    i64 EndSearchLine = std::numeric_limits<i64>::max();
};

struct TFrameDecodeResult
{
    TFrameBuffer Buffer;
    TStringBuf Text;
    i64 LinesEnd = 0;
    std::vector<NMatcher::TLineRange> Matches;
    i64 MatchesEnd = 0;
    i64 SearchEnd = 0;
    TError FallbackError;
};

struct TFrameDecodeContext
{
    TFile File;
    NMatcher::IBlockMatcherPtr Matcher;
    TFrameBufferPoolPtr BufferPool;
    TReadThrottler ReadThrottler;
    bool DisableFastDecoder = false;
    i64 MaxMatchCount = DefaultMaxFrameMatchCount;
};

std::optional<TFrameDecodeResult> DecodeAndSearchFrame(
    const TFrameDecodeContext& context,
    const TFrameDecodeRequest& request);

TFuture<std::optional<TFrameDecodeResult>> StartFrameDecode(
    const TFrameDecodeContext& context,
    const TFrameDecodeRequest& request,
    const IInvokerPtr& invoker);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
