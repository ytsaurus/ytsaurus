#include "zstd_frame_walker.h"

#include "read_throttler.h"

#include <contrib/libs/zstd/include/zstd.h>

#include <util/system/unaligned_mem.h>

#include <algorithm>

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

namespace {

bool IsSkippableZstdFrame(TStringBuf bytes)
{
    return bytes.size() >= sizeof(ui32) &&
        (ReadUnaligned<ui32>(bytes.data()) & ZSTD_MAGIC_SKIPPABLE_MASK) == ZSTD_MAGIC_SKIPPABLE_START;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::optional<i64> FindZstdFrameContentSize(TStringBuf bytes)
{
    if (IsSkippableZstdFrame(bytes)) {
        return std::nullopt;
    }
    auto contentSize = ZSTD_getFrameContentSize(bytes.data(), bytes.size());
    if (contentSize == ZSTD_CONTENTSIZE_UNKNOWN ||
        contentSize == ZSTD_CONTENTSIZE_ERROR ||
        contentSize > static_cast<ui64>(MaxZstdFrameContentSize))
    {
        return std::nullopt;
    }
    return static_cast<i64>(contentSize);
}

////////////////////////////////////////////////////////////////////////////////

TZstdFrameWalker::TZstdFrameWalker(
    TFile file,
    i64 start,
    i64 end,
    i64 windowSize,
    TReadThrottler readThrottler,
    TStopChecker stopChecker)
    : File_(std::move(file))
    , End_(end)
    , WindowSize_(windowSize)
    , ReadThrottler_(std::move(readThrottler))
    , StopChecker_(std::move(stopChecker))
    , Offset_(start)
    , WindowOffset_(start)
{ }

std::optional<TZstdFrame> TZstdFrameWalker::Next()
{
    while (Offset_ < End_ && (!StopChecker_ || !StopChecker_())) {
        auto bytes = GetAvailableBytes();
        auto frameSize = ZSTD_findFrameCompressedSize(bytes.data(), bytes.size());
        if (ZSTD_isError(frameSize)) {
            if (LastRefillOffset_ == Offset_) {
                return std::nullopt;
            }
            Refill();
            continue;
        }
        if (IsSkippableZstdFrame(bytes)) {
            Offset_ += frameSize;
            continue;
        }
        auto contentSize = FindZstdFrameContentSize(bytes);
        if (!contentSize) {
            return std::nullopt;
        }
        TZstdFrame frame{
            .Offset = Offset_,
            .Size = static_cast<i64>(frameSize),
            .ContentSize = *contentSize,
        };
        Offset_ += frame.Size;
        return frame;
    }
    return std::nullopt;
}

i64 TZstdFrameWalker::GetOffset() const
{
    return Offset_;
}

TStringBuf TZstdFrameWalker::GetAvailableBytes() const
{
    auto begin = Offset_ - WindowOffset_;
    if (begin >= std::ssize(Window_)) {
        return {};
    }
    auto size = std::min(std::ssize(Window_) - begin, End_ - Offset_);
    return TStringBuf(Window_.data() + begin, size);
}

void TZstdFrameWalker::Refill()
{
    ReadAhead();
    if (StopChecker_ && StopChecker_()) {
        return;
    }
    auto size = std::min(WindowSize_, End_ - Offset_);
    Window_.resize(size);
    Window_.resize(PreadWithThrottler(File_, Window_.data(), size, Offset_, EReadSource::Input, ReadThrottler_));
    WindowOffset_ = Offset_;
    LastRefillOffset_ = Offset_;
}

void TZstdFrameWalker::ReadAhead()
{
    auto adviseBegin = std::max(AdvisedEnd_, Offset_);
    auto adviseEnd = std::min(End_, Offset_ + ReadAheadSize);
    if (adviseBegin >= adviseEnd) {
        return;
    }

    AdvisedEnd_ = adviseEnd;
    PrefetchWithThrottler(File_, adviseBegin, adviseEnd - adviseBegin, EReadSource::Input, ReadThrottler_);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
