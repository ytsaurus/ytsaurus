#pragma once

#include "public.h"

#include <yt/yt/tools/trigrep/lib/index/public.h>

#include <yt/yt/library/log_parser/range_decoder.h>

#include <yt/yt/core/actions/public.h>

#include <yt/yt/core/misc/error.h>

#include <library/cpp/yt/memory/intrusive_ptr.h>
#include <library/cpp/yt/memory/range.h>

#include <util/generic/strbuf.h>

#include <util/system/file.h>

#include <functional>
#include <optional>
#include <string>
#include <vector>

namespace NYT::NTrigrep {

////////////////////////////////////////////////////////////////////////////////

using NLogParser::TReadCallback;

////////////////////////////////////////////////////////////////////////////////

//! Half-open file offsets. Compressed input requires decoder-aligned boundaries.
struct TByteRange
{
    i64 Begin = 0;
    i64 End = 0;
};

//! Half-open, zero-based line range within the decoded byte range.
struct TLineRange
{
    i64 Begin = 0;
    i64 End = 0;
};

//! Half-open byte offsets within TSearchLine::Text.
struct TMatchRange
{
    i64 Begin = 0;
    i64 End = 0;
};

////////////////////////////////////////////////////////////////////////////////

//! False excludes the line from matches and context.
//! |lineText| is valid only during the call.
using TLineFilter = std::function<bool(TStringBuf lineText)>;

//! True stops the session.
using TStopChecker = std::function<bool()>;

//! Called in output order.
//! |line| and its text and match ranges are valid only during the call.
//! False stops the session.
using TLineConsumer = std::function<bool(const TSearchLine& line)>;

//! Call |readCallback| once, synchronously on the calling thread. Calls may run concurrently.
using TReadThrottler = std::function<void(EReadSource source, TReadCallback readCallback)>;

struct TIndexSearchOptions
{
    int MaxFrameCount = DefaultMaxIndexFrameCount;
    i64 MaxChunkMemoryUsage = DefaultMaxIndexChunkMemoryUsage;
    NIndex::EIndexIOPolicy IOPolicy = NIndex::EIndexIOPolicy::Auto;
    i64 SeekCost = DefaultIndexSeekCost;
};

struct TSearchOptions
{
    //! Up to this many eligible lines before each match.
    int BeforeContextLineCount = 0;
    int AfterContextLineCount = 0;

    //! Hard byte limit for buffered before-context lines.
    i64 MaxContextBytes = DefaultMaxContextBytes;

    bool ComputeLineNumbers = false;
    bool ComputeMatchRanges = false;

    bool UseIndex = true;
    bool UseFastZstdDecoder = true;

    //! When #DecodeInvoker is set, calls may outlive ISearchSession::Search.
    //! Keep any state borrowed by the throttler alive through those calls.
    TReadThrottler ReadThrottler;

    TLineFilter LineFilter;
    TLineConsumer LineConsumer;
    TStopChecker StopChecker;

    //! Runs index chunk selection and Zstd frame decoding. Null runs inline.
    IInvokerPtr DecodeInvoker;
    i64 MaxFrameMatchCount = DefaultMaxFrameMatchCount;
    TIndexSearchOptions Index;
};

void ValidateContextLineCounts(const TSearchOptions& options);

struct TInputOptions
{
    //! Omitted ranges impose no restriction.
    std::optional<TByteRange> ByteRange;
    std::optional<TLineRange> LineRange;

    //! Overrides automatic codec detection.
    std::optional<EInputCodec> Codec;

    //! Search decodable text in an incomplete final frame.
    bool RecoverTruncatedTail = false;
};

////////////////////////////////////////////////////////////////////////////////

struct TSearchLine
{
    //! Includes the terminating newline.
    TStringBuf Text;

    //! Opt-in because finding the absolute line index can require scanning before the byte range.
    std::optional<i64> LineIndex;

    ESearchLineKind Kind = ESearchLineKind::Context;

    //! Set on the first line of each group, including the first group.
    //! With context disabled, all matches form one group.
    bool StartsNewGroup = false;

    //! Half-open byte ranges in |Text|. Populated on request for matching lines.
    TRange<TMatchRange> MatchRanges;
};

////////////////////////////////////////////////////////////////////////////////

struct [[nodiscard]] TSearchResult
{
    //! Whether the search reached the end of the requested range.
    bool Complete = false;

    //! A failure leaves #Complete false and may follow partial output.
    //! A normal early stop leaves #Complete false with an OK error.
    TError Error;

    //! Recoverable index problems, fast Zstd decoder fallbacks, and line truncation.
    std::vector<TError> Warnings;
};

////////////////////////////////////////////////////////////////////////////////

//! Calls to #Search on the same session must not overlap.
//! The line filter, consumer, and stop checker run serially on the calling thread or fiber.
//! Context and stop state carry across files. A failed file clears context.
struct ISearchSession
    : public virtual TRefCounted
{
    //! Drops pending context and separates the next context group from prior output.
    virtual void ClearContext() = 0;

    //! Preserves the file position. Destroy the caller's TFile since background decodes may share its descriptor.
    virtual TSearchResult Search(
        TFile file,
        const std::string& path,
        const TInputOptions& options = {}) = 0;
};

DEFINE_REFCOUNTED_TYPE(ISearchSession)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep
