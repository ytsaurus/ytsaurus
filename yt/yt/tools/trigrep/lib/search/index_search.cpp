#include "index_search.h"

#include <yt/yt/tools/trigrep/lib/io/frame_read_ahead.h>
#include <yt/yt/tools/trigrep/lib/io/zstd_frame_walker.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/finally.h>

#include <library/cpp/yt/assert/assert.h>

#include <algorithm>
#include <deque>
#include <limits>
#include <optional>
#include <string>
#include <utility>

namespace NYT::NTrigrep::NSearch {

using namespace NConcurrency;
using namespace NTrigrep::NIndex;
using namespace NTrigrep::NIO;
using namespace NTrigrep::NMatcher;

////////////////////////////////////////////////////////////////////////////////

namespace {

TFrameDecodeRequest MakeSearchedRequest(const TIndexedFrame& frame)
{
    return {
        .FileOffset = frame.Offset,
        .CompressedSize = frame.Size,
        .FirstSearchLine = frame.FirstLine,
        .EndSearchLine = frame.EndLine == frame.LineCount ? std::numeric_limits<i64>::max() : frame.EndLine,
    };
}

TFrameDecodeRequest MakeUnsearchedRequest(const TIndexedFrame& frame)
{
    return {
        .FileOffset = frame.Offset,
        .CompressedSize = frame.Size,
        .EndSearchLine = 0,
    };
}

bool EndsWithNewline(const TFrameDecodeResult& result)
{
    return !result.Text.empty() && result.LinesEnd == std::ssize(result.Text);
}

class TGapEndLines
{
public:
    explicit TGapEndLines(TNonNullPtr<TMatchWriter> writer)
        : Writer_(writer)
        , LineCount_(writer->GetBeforeLineCount())
        , MaxSize_(writer->GetMaxContextSize())
    { }

    bool IsFull() const
    {
        return std::ssize(Lines_) >= LineCount_ || Size_ > MaxSize_ || SizeLimitReached_;
    }

    void AddFrame(TStringBuf text)
    {
        for (i64 end = std::ssize(text); !IsFull();) {
            auto newline = text.rfind('\n', end);
            if (newline == TStringBuf::npos) {
                PrependToLine(text.substr(0, end));
                return;
            }
            PrependToLine(text.substr(newline + 1, end - newline - 1));
            CompleteLine();
            end = newline;
        }
    }

    bool Finish()
    {
        CompleteLine();
        return SizeLimitReached_;
    }

    bool Write()
    {
        for (; !Lines_.empty(); Lines_.pop_back()) {
            if (!Writer_->WriteMatchedText(Lines_.back(), /*matches*/ {}, /*partialLine*/ {})) {
                return false;
            }
        }
        return !OpenLine_ || Writer_->WriteMatchedText(/*wholeLines*/ {}, /*matches*/ {}, *OpenLine_);
    }

private:
    const TNonNullPtr<TMatchWriter> Writer_;
    const int LineCount_;
    const i64 MaxSize_;

    std::vector<std::string> Lines_;
    i64 Size_ = 0;
    bool SizeLimitReached_ = false;

    std::string Line_;
    std::optional<std::string> OpenLine_;

    void PrependToLine(TStringBuf text)
    {
        std::string line;
        line.reserve(std::min<i64>(MaxLineLength, std::ssize(text) + std::ssize(Line_)) + 1);
        Writer_->AppendLineFragment(&line, text);
        Writer_->AppendLineFragment(&line, Line_);
        Line_ = std::move(line);
    }

    void CompleteLine()
    {
        auto line = std::exchange(Line_, {});
        if (!OpenLine_) {
            OpenLine_ = std::move(line);
            return;
        }

        line += '\n';
        if (!Writer_->IsEligible(line)) {
            return;
        }
        i64 lineSize = std::ssize(line);
        if (lineSize > MaxSize_ - Size_) {
            SizeLimitReached_ = true;
            return;
        }
        Size_ += lineSize;
        Lines_.push_back(std::move(line));
    }
};

class TIndexedZstdRangeSearch
{
public:
    TIndexedZstdRangeSearch(
        const std::vector<TIndexedFrame>& frames,
        TNonNullPtr<TMatchWriter> writer,
        const TZstdSearchOptions& options,
        TNonNullPtr<TError> firstFallbackError)
        : Frames_(frames)
        , Writer_(writer)
        , Options_(options)
        , FirstFallbackError_(firstFallbackError)
        , ReadAhead_(Frames_, ReadAheadSize, [this, readAdvisor = MakeFileReadAdvisor(
            options.DecodeContext.File,
            options.DecodeContext.ReadThrottler)] (i64 offset, i64 size) {
            if (!CheckStopped()) {
                readAdvisor(offset, size);
            }
        })
    { }

    std::optional<i64> Run()
    {
        auto failedFrame = DecodeFrames();
        if (!failedFrame || CheckStopped()) {
            return std::nullopt;
        }
        YT_VERIFY(*failedFrame == LastFedFrame_ + 1);
        return Frames_[*failedFrame].Offset;
    }

private:
    const std::vector<TIndexedFrame>& Frames_;
    const TNonNullPtr<TMatchWriter> Writer_;
    const TZstdSearchOptions& Options_;
    const TNonNullPtr<TError> FirstFallbackError_;

    TFrameReadAhead ReadAhead_;
    std::deque<std::pair<int, TFuture<std::optional<TFrameDecodeResult>>>> FramesInFlight_;
    int NextFrameToPush_ = 0;
    int LastFedFrame_ = -1;
    bool LineOpen_ = false;
    bool Accepted_ = true;

    bool CheckStopped() const
    {
        return !Accepted_ || (Options_.StopChecker && Options_.StopChecker());
    }

    std::optional<int> DecodeFrames()
    {
        auto cancelFrames = Finally([&] {
            for (const auto& [frame, future] : FramesInFlight_) {
                future.Cancel(TError("Frame is no longer needed"));
            }
        });
        PushSelectedFrames(std::ssize(Frames_));
        while (!FramesInFlight_.empty() && !CheckStopped()) {
            auto [frame, result] = PopFrame();
            if (auto failedFrame = BridgeGap(frame)) {
                return failedFrame;
            }
            if (CheckStopped()) {
                return std::nullopt;
            }
            if (!result) {
                return frame;
            }
            if (EndsWithNewline(*result)) {
                PushSelectedFrames(std::ssize(Frames_));
            }
            if (CheckStopped()) {
                return std::nullopt;
            }
            Feed(frame, std::move(*result));
            while (LineOpen_ && LastFedFrame_ + 1 < std::ssize(Frames_) && !CheckStopped()) {
                auto nextFrame = LastFedFrame_ + 1;
                auto continuation = DecodeContinuation(nextFrame);
                if (!continuation) {
                    return nextFrame;
                }
                Feed(nextFrame, std::move(*continuation));
            }
            PushSelectedFrames(std::ssize(Frames_));
        }
        return CheckStopped() ? std::nullopt : BridgeGap(std::ssize(Frames_));
    }

    void PushSelectedFrames(int endFrame)
    {
        while (NextFrameToPush_ < endFrame && std::ssize(FramesInFlight_) < MaxFramesInFlight && !CheckStopped()) {
            if (Frames_[NextFrameToPush_].Selected) {
                FramesInFlight_.emplace_back(
                    NextFrameToPush_,
                    StartFrameDecode(
                        Options_.DecodeContext,
                        MakeSearchedRequest(Frames_[NextFrameToPush_]),
                        Options_.DecodeInvoker));
            }
            ++NextFrameToPush_;
        }

        if (!CheckStopped()) {
            ReadAhead_.AdviseFrom(NextFrameToPush_);
        }
    }

    std::pair<int, std::optional<TFrameDecodeResult>> PopFrame()
    {
        auto [frame, future] = std::move(FramesInFlight_[0]);
        FramesInFlight_.pop_front();
        auto result = WaitForFast(std::move(future).AsUnique())
            .ValueOrThrow();
        return {frame, std::move(result)};
    }

    std::optional<TFrameDecodeResult> DecodeContinuation(int frame)
    {
        if (Frames_[frame].Selected) {
            PushSelectedFrames(frame + 1);
            if (CheckStopped()) {
                return std::nullopt;
            }
            auto [poppedFrame, result] = PopFrame();
            YT_VERIFY(poppedFrame == frame);
            return std::move(result);
        }

        return DecodeUnselectedFrame(frame);
    }

    std::optional<TFrameDecodeResult> DecodeUnselectedFrame(int frame)
    {
        YT_VERIFY(std::ssize(FramesInFlight_) < MaxFramesInFlight);
        auto future = StartFrameDecode(
            Options_.DecodeContext,
            MakeUnsearchedRequest(Frames_[frame]),
            Options_.DecodeInvoker);
        return WaitForFast(std::move(future).AsUnique())
            .ValueOrThrow();
    }

    std::optional<int> BridgeGap(int frame)
    {
        while (LastFedFrame_ + 1 < frame && !CheckStopped() && (LineOpen_ || Writer_->NeedsFollowingLines())) {
            if (auto failedFrame = FeedGapFrame()) {
                return failedFrame;
            }
        }
        if (LastFedFrame_ + 1 == frame || CheckStopped()) {
            return std::nullopt;
        }

        return SkipGap(frame);
    }

    std::optional<int> SkipGap(int frame)
    {
        TGapEndLines lines(Writer_);
        for (int gapFrame = frame - 1; gapFrame > LastFedFrame_ && !lines.IsFull() && !CheckStopped(); --gapFrame) {
            auto result = DecodeUnselectedFrame(gapFrame);
            if (CheckStopped()) {
                return std::nullopt;
            }
            if (!result) {
                return FeedGapFramesBefore(gapFrame);
            }
            RecordFallback(FirstFallbackError_, std::move(result->FallbackError));
            lines.AddFrame(result->Text);
        }
        if (CheckStopped()) {
            return std::nullopt;
        }
        if (lines.IsFull() || lines.Finish()) {
            Writer_->ClearContext();
        }
        Accepted_ = lines.Write();
        LastFedFrame_ = frame - 1;
        LineOpen_ = false;
        return std::nullopt;
    }

    int FeedGapFramesBefore(int failedFrame)
    {
        while (LastFedFrame_ + 1 < failedFrame && !CheckStopped()) {
            if (auto frame = FeedGapFrame()) {
                return *frame;
            }
        }

        return failedFrame;
    }

    std::optional<int> FeedGapFrame()
    {
        auto frame = LastFedFrame_ + 1;
        auto result = DecodeUnselectedFrame(frame);
        if (!result) {
            return frame;
        }
        Feed(frame, std::move(*result));
        return std::nullopt;
    }

    void Feed(int frame, TFrameDecodeResult result)
    {
        YT_VERIFY(frame == LastFedFrame_ + 1);
        RecordFallback(FirstFallbackError_, std::move(result.FallbackError));
        if (!CheckStopped()) {
            Accepted_ = WriteFrame(result, Writer_);
        }
        LastFedFrame_ = frame;
        LineOpen_ = !EndsWithNewline(result);
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::optional<i64> SearchIndexedZstdRange(
    const std::vector<TIndexedFrame>& frames,
    TNonNullPtr<TMatchWriter> writer,
    const TZstdSearchOptions& options,
    TNonNullPtr<TError> firstFallbackError)
{
    return TIndexedZstdRangeSearch(frames, writer, options, firstFallbackError)
        .Run();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NSearch
