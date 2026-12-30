#include "frame_decoder.h"

#include "read_throttler.h"
#include "zstd_frame_walker.h"

#include <yt/yt/library/fast_zstd/decoder.h>

#include <yt/yt/core/actions/bind.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <library/cpp/yt/assert/assert.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <library/cpp/yt/misc/tls.h>

#include <exception>
#include <memory>

namespace NYT::NTrigrep::NIO {

using namespace NFastZstd;

////////////////////////////////////////////////////////////////////////////////

namespace {

i64 SkipLines(TStringBuf lines, i64 offset, i64 count)
{
    for (; count > 0 && offset < std::ssize(lines); --count) {
        offset = lines.find('\n', offset) + 1;
    }
    return offset;
}

void FindMatchesInLineSpan(
    TStringBuf lines,
    const NMatcher::IBlockMatcher& matcher,
    i64 firstLine,
    i64 endLine,
    i64 maxMatchCount,
    TNonNullPtr<TFrameDecodeResult> result)
{
    YT_VERIFY(firstLine >= 0 && firstLine <= endLine);
    auto searchBegin = SkipLines(lines, 0, firstLine);
    auto searchEnd = endLine == std::numeric_limits<i64>::max()
        ? std::ssize(lines)
        : SkipLines(lines, searchBegin, endLine - firstLine);
    result->SearchEnd = searchEnd;
    result->MatchesEnd = searchEnd;
    if (searchBegin >= searchEnd) {
        return;
    }
    auto searchedSize = matcher.FindMatchingLinesUntil(
        lines.substr(searchBegin, searchEnd - searchBegin),
        maxMatchCount,
        &result->Matches);
    result->MatchesEnd = searchBegin + searchedSize;
    for (auto& match : result->Matches) {
        match.Begin += searchBegin;
        match.End += searchBegin;
    }
}

YT_DEFINE_THREAD_LOCAL(std::unique_ptr<IFastZstdDecoder>, FastZstdDecoder);

TError TryDecodeFast(
    TStringBuf compressed,
    i64 contentSize,
    TMutableRef text)
{
    static const bool Supported = IsSupported();
    if (!Supported) {
        return TError("The CPU lacks the instruction set extensions of the fast zstd decoder");
    }
    try {
        auto& decoder = FastZstdDecoder();
        if (!decoder) {
            decoder = CreateFastZstdDecoder();
        }
        auto size = decoder->Decode(TRef::FromStringBuf(compressed), text);
        if (size != contentSize) {
            return TError("The fast zstd decoder produced %v bytes instead of %v", size, contentSize);
        }
        return {};
    } catch (const std::exception& ex) {
        return TError(ex);
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::optional<TFrameDecodeResult> DecodeAndSearchFrame(
    const TFrameDecodeContext& context,
    const TFrameDecodeRequest& request)
{
    if (request.CompressedSize > static_cast<i64>(ZSTD_compressBound(MaxZstdFrameContentSize))) {
        return std::nullopt;
    }
    auto compressed = TSharedMutableRef::Allocate(request.CompressedSize, {.InitializeStorage = false});
    auto bytesRead = PreadWithThrottler(
        context.File,
        compressed.Begin(),
        request.CompressedSize,
        request.FileOffset,
        EReadSource::Input,
        context.ReadThrottler);
    if (bytesRead != request.CompressedSize) {
        return std::nullopt;
    }
    TStringBuf compressedText(compressed.Begin(), compressed.Size());
    auto contentSize = FindZstdFrameContentSize(compressedText);
    if (!contentSize) {
        return std::nullopt;
    }
    auto buffer = context.BufferPool->Acquire(*contentSize + static_cast<i64>(OutputPadding));
    TMutableRef text = buffer.Data();
    auto fallbackError = context.DisableFastDecoder ? TError() : TryDecodeFast(compressedText, *contentSize, text);
    if (context.DisableFastDecoder || !fallbackError.IsOK()) {
        auto size = ZSTD_decompress(text.Begin(), *contentSize, compressed.Begin(), compressed.Size());
        if (ZSTD_isError(size) || static_cast<i64>(size) != *contentSize) {
            return std::nullopt;
        }
    }
    TStringBuf view(text.Begin(), *contentSize);
    auto lastNewline = view.rfind('\n');
    i64 linesEnd = lastNewline == TStringBuf::npos ? 0 : lastNewline + 1;
    TFrameDecodeResult result{
        .Buffer = std::move(buffer),
        .Text = view,
        .LinesEnd = linesEnd,
        .FallbackError = std::move(fallbackError),
    };
    FindMatchesInLineSpan(
        view.substr(0, linesEnd),
        *context.Matcher,
        request.FirstSearchLine,
        request.EndSearchLine,
        context.MaxMatchCount,
        &result);

    return result;
}

TFuture<std::optional<TFrameDecodeResult>> StartFrameDecode(
    const TFrameDecodeContext& context,
    const TFrameDecodeRequest& request,
    const IInvokerPtr& invoker)
{
    if (invoker) {
        return BIND(&DecodeAndSearchFrame, context, request)
            .AsyncVia(invoker)
            .Run();
    }

    try {
        return MakeFuture(DecodeAndSearchFrame(context, request));
    } catch (const std::exception& ex) {
        return MakeFuture<std::optional<TFrameDecodeResult>>(TError(ex));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
