#include "session.h"

#include "index_search.h"
#include "private.h"
#include "zstd_search.h"

#include <yt/yt/tools/trigrep/lib/index/index_io_policy.h>

#include <yt/yt/tools/trigrep/lib/io/frame_decoder.h>
#include <yt/yt/tools/trigrep/lib/io/read_throttler.h>

#include <yt/yt/library/log_parser/codec.h>
#include <yt/yt/library/log_parser/range_decoder.h>

#include <yt/yt/core/concurrency/bounded_concurrency_invoker.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <util/generic/yexception.h>

#include <util/system/fstat.h>

#include <algorithm>
#include <cerrno>
#include <limits>
#include <utility>

namespace NYT::NTrigrep::NSearch {

using namespace NConcurrency;
using namespace NLogParser;
using namespace NTrigrep::NIndex;
using namespace NTrigrep::NIO;
using namespace NTrigrep::NMatcher;

////////////////////////////////////////////////////////////////////////////////

namespace {

bool IsCurrentFile(const TFile& file, const std::string& path)
{
    TFileStat handleStat(file);
    TFileStat pathStat(path.c_str());
    return pathStat.IsFile() &&
        handleStat.INode == pathStat.INode &&
        handleStat.Size == pathStat.Size &&
        handleStat.MTime == pathStat.MTime &&
        handleStat.MTimeNSec == pathStat.MTimeNSec;
}

using TSelectedFrames = std::optional<std::vector<TIndexedFrame>>;

TErrorOr<TSelectedFrames> TrySelectFrames(
    const TFile& file,
    const std::string& path,
    i64 fileSize,
    TByteRange range,
    const TTrigramQuery& query,
    const TIndexSearchOptions& options,
    const IInvokerPtr& invoker,
    const TReadThrottler& readThrottler,
    const TStopChecker& stopChecker)
{
    try {
        TFile index((path + DefaultIndexExtension).c_str(), OpenExisting | RdOnly | CloseOnExec);
        if (!IsCurrentFile(file, path)) {
            return TSelectedFrames();
        }
        TFileStat indexStat(index);
        TFileStat inputStat(file);
        if (std::pair(indexStat.MTime, indexStat.MTimeNSec) < std::pair(inputStat.MTime, inputStat.MTimeNSec)) {
            return TSelectedFrames();
        }
        auto policy = NIndex::ResolveIndexIOPolicy(options.IOPolicy, index);
        NIndex::TTrindexReader reader(
            std::move(index),
            fileSize,
            options.MaxFrameCount,
            /*readAdvisor*/ {},
            readThrottler,
            invoker ? TStopChecker() : stopChecker);
        if (reader.IsStopped()) {
            return TSelectedFrames();
        }
        auto selection = WaitForFast(NIndex::SelectFrames(
            std::move(reader),
            query,
            range.Begin,
            range.End,
            invoker,
            options.MaxChunkMemoryUsage,
            policy,
            options.SeekCost));
        if (!selection.IsOK()) {
            return TError(std::move(selection));
        }
        auto frames = std::move(selection).Value();
        // A caller-supplied range must not read partial frames through the index.
        if (frames.empty() ||
            frames.front().Offset != range.Begin ||
            frames.back().Size > range.End - frames.back().Offset)
        {
            return TSelectedFrames();
        }
        return TSelectedFrames(std::move(frames));
    } catch (const TFileError& ex) {
        if (ex.Status() == ENOENT) {
            return TSelectedFrames();
        }
        return TError(ex);
    } catch (const std::exception& ex) {
        return TError(ex);
    }
}

////////////////////////////////////////////////////////////////////////////////

bool CoversPlainRange(const std::vector<TIndexedFrame>& frames, TByteRange range)
{
    i64 offset = range.Begin;
    for (const auto& frame : frames) {
        if (frame.Offset != offset) {
            return false;
        }
        offset += frame.Size;
    }
    return offset == range.End;
}

////////////////////////////////////////////////////////////////////////////////

template <class TThrottler>
TReadThrottler WrapReadThrottler(TThrottler readThrottler)
{
    return [readThrottler = std::move(readThrottler)] (
        EReadSource source,
        TReadCallback readCallback)
    {
        bool inRead = false;
        try {
            readThrottler(source, [&] {
                inRead = true;
                auto bytesRead = readCallback();
                inRead = false;
                return bytesRead;
            });
        } catch (const std::exception& ex) {
            if (inRead) {
                throw;
            }
            THROW_ERROR_EXCEPTION(EErrorCode::ReadCallbackFailed, "Read callback failed")
                .With(TError(ex));
        }
    };
}

////////////////////////////////////////////////////////////////////////////////

class TSearchSession
    : public ISearchSession
{
public:
    TSearchSession(TSearchQueryPtr query, const TSearchOptions& options)
        : Query_(std::move(query))
        , Options_(options)
        , Writer_(MakeWriterOptions(), Query_->Matcher)
    {
        if (Options_.MaxContextBytes < 0) {
            THROW_ERROR_EXCEPTION("Search limits must be non-negative");
        }
        THROW_ERROR_EXCEPTION_IF(
            Options_.Index.SeekCost < 0 || Options_.Index.SeekCost > MaxIndexSeekCost,
            "Index seek cost must be in range [0, %v]",
            MaxIndexSeekCost);
    }

    void ClearContext() final
    {
        Writer_.ClearContext();
    }

    TSearchResult Search(TFile file, const std::string& path, const TInputOptions& input) final
    {
        TSearchResult result;
        TError firstFallbackError;
        try {
            if (CheckStopped()) {
                return {};
            }
            i64 fileSize = file.GetLength();
            auto range = input.ByteRange.value_or(TByteRange{.Begin = 0, .End = fileSize});
            if (fileSize < 0 || range.Begin < 0 || range.End < range.Begin || range.End > fileSize) {
                THROW_ERROR_EXCEPTION("Invalid search byte range [%v, %v) for file of size %v",
                    range.Begin,
                    range.End,
                    fileSize);
            }
            if (input.LineRange && (input.LineRange->Begin < 0 || input.LineRange->End < input.LineRange->Begin)) {
                THROW_ERROR_EXCEPTION("Invalid search line range [%v, %v)", input.LineRange->Begin, input.LineRange->End);
            }

            if (range.Begin < range.End && (!input.LineRange || input.LineRange->Begin < input.LineRange->End)) {
                SearchRange(file, path, fileSize, range, input, &firstFallbackError, &result.Warnings);
            }
            result.Complete = !CheckStopped() && Writer_.FinishText();
        } catch (const std::exception& ex) {
            result.Error = TError(ex);
        } catch (...) {
            Writer_.ClearContext();
            Writer_.TakeLineTruncation();
            throw;
        }

        if (!result.Error.IsOK()) {
            Writer_.ClearContext();
            if (auto callbackError = result.Error.FindMatching(EErrorCode::ReadCallbackFailed);
                callbackError && !callbackError->InnerErrors().empty())
            {
                result.Error = callbackError->InnerErrors()[0];
            }
        }

        if (!firstFallbackError.IsOK()) {
            result.Warnings.push_back(
                TError(NTrigrep::EErrorCode::ZstdDecoderFallback, "Fast Zstd decoder fallback")
                    .With(TErrorAttribute("file_path", path))
                    .With(std::move(firstFallbackError)));
        }
        if (Writer_.TakeLineTruncation()) {
            result.Warnings.push_back(
                TError(
                    NTrigrep::EErrorCode::LineTruncated,
                    "Lines longer than %v bytes were truncated; matches may be missing",
                    MaxLineLength)
                    .With(TErrorAttribute("file_path", path)));
        }
        return result;
    }

private:
    const TSearchQueryPtr Query_;
    const TSearchOptions Options_;
    const TFrameBufferPoolPtr BufferPool_ = New<TFrameBufferPool>(/*maxBuffersPerThread*/ MaxFramesInFlight);

    TMatchWriter Writer_;
    bool Stopped_ = false;
    bool IndexWarningReported_ = false;

    TSearchOptions MakeWriterOptions()
    {
        auto options = Options_;
        if (options.LineConsumer) {
            options.LineConsumer = [this] (const TSearchLine& line) {
                Stopped_ = Stopped_ || !Options_.LineConsumer(line);
                return !Stopped_;
            };
        }
        return options;
    }

    bool CheckStopped()
    {
        Stopped_ = Stopped_ || (Options_.StopChecker && Options_.StopChecker());
        return Stopped_;
    }

    TReadThrottler MakeReadThrottler()
    {
        if (!Options_.ReadThrottler && !Options_.StopChecker) {
            return GetDefaultReadThrottler();
        }

        return WrapReadThrottler([
            this,
            readThrottler = GetReadThrottlerOrDefault(Options_.ReadThrottler)
        ] (EReadSource source, TReadCallback readCallback) {
            readThrottler(source, readCallback);
            CheckStopped();
        });
    }

    void SearchRange(
        const TFile& file,
        const std::string& path,
        i64 fileSize,
        TByteRange range,
        const TInputOptions& input,
        TNonNullPtr<TError> firstFallbackError,
        TNonNullPtr<std::vector<TError>> warnings)
    {
        const auto codec = input.Codec.value_or(DetectInputCodec(path));
        const auto inlineReadThrottler = MakeReadThrottler();
        auto indexStopChecker = [this] {
            return Stopped_;
        };
        auto stopChecker = [this] {
            return CheckStopped();
        };
        TDecodeOptions decodeOptions{
            .OnRead = [&] (TReadCallback readCallback) {
                inlineReadThrottler(EReadSource::Input, readCallback);
            },
            .StopChecker = stopChecker,
            .RecoverTruncatedTail = input.RecoverTruncatedTail,
        };

        bool isZstd = codec == EInputCodec::Zstd;
        bool needsContext = Options_.BeforeContextLineCount != 0 || Options_.AfterContextLineCount != 0;
        bool canUsePlainIndex = codec == EInputCodec::Uncompressed && !needsContext;
        bool canUseIndex = isZstd || canUsePlainIndex;
        bool canNumberFromIndex = canUseIndex && !needsContext && range.Begin == 0 && range.End == fileSize;
        if (input.LineRange || (Options_.ComputeLineNumbers && !canNumberFromIndex)) {
            SearchLines(file, codec, range, input.LineRange, decodeOptions);
            return;
        }

        auto decodeRange = [&] (i64 begin, i64 end) {
            DecodeRangeWhile(codec, file, begin, end, [&] (TStringBuf text) {
                return Writer_.WriteText(text);
            }, decodeOptions);
        };
        auto readThrottler = Options_.DecodeInvoker
            ? (Options_.ReadThrottler ? WrapReadThrottler(Options_.ReadThrottler) : TReadThrottler())
            : inlineReadThrottler;
        TSelectedFrames indexedFrames;
        if (Options_.UseIndex && canUseIndex) {
            if (!std::holds_alternative<NIndex::TAllQuery>(Query_->TrigramQuery.Node)) {
                if (stopChecker()) {
                    return;
                }
                auto frames = TrySelectFrames(
                    file,
                    path,
                    fileSize,
                    range,
                    Query_->TrigramQuery,
                    Options_.Index,
                    Options_.DecodeInvoker,
                    readThrottler,
                    indexStopChecker);
                if (auto callbackError = frames.FindMatching(EErrorCode::ReadCallbackFailed)) {
                    THROW_ERROR std::move(*callbackError);
                }
                if (stopChecker()) {
                    return;
                }
                if (frames.IsOK()) {
                    indexedFrames = std::move(frames).Value();
                } else {
                    warnings->push_back(
                        std::move(frames).With(TErrorAttribute("index_path", path + DefaultIndexExtension)));
                }
            } else if (!IndexWarningReported_ && !Query_->IndexWarning.IsOK()) {
                TFileHandle index((path + DefaultIndexExtension).c_str(), OpenExisting | RdOnly | CloseOnExec);
                if (index.IsOpen()) {
                    warnings->push_back(Query_->IndexWarning);
                    IndexWarningReported_ = true;
                }
            }
        }

        if (Options_.ComputeLineNumbers) {
            if (indexedFrames && (isZstd || CoversPlainRange(*indexedFrames, range))) {
                if (isZstd) {
                    // Validate the tail even when its index entries rule out matches.
                    auto& last = indexedFrames->back();
                    last.Selected = true;
                    last.Size = range.End - last.Offset;
                }
                SearchNumberedFrames(file, codec, *indexedFrames, decodeOptions);
            } else {
                SearchLines(file, codec, range, /*lineRange*/ {}, decodeOptions);
            }
            return;
        }

        if (!isZstd) {
            if (indexedFrames && CoversPlainRange(*indexedFrames, range)) {
                for (const auto& frame : *indexedFrames) {
                    if (stopChecker()) {
                        return;
                    }
                    if (frame.Selected) {
                        decodeRange(frame.Offset, frame.Offset + frame.Size);
                        if (stopChecker() || !Writer_.FinishText()) {
                            return;
                        }
                    }
                }
            } else {
                decodeRange(range.Begin, range.End);
            }
            return;
        }

        TZstdSearchOptions zstdOptions{
            .DecodeContext = {
                .File = file,
                .Matcher = Query_->Matcher,
                .BufferPool = BufferPool_,
                .ReadThrottler = std::move(readThrottler),
                .DisableFastDecoder = !Options_.UseFastZstdDecoder,
                .MaxMatchCount = Options_.MaxFrameMatchCount,
            },
            .DecodeInvoker = Options_.DecodeInvoker
                ? CreateBoundedConcurrencyInvoker(Options_.DecodeInvoker, MaxFramesDecoding)
                : nullptr,
            .StopChecker = stopChecker,
        };
        auto resumeOffset = indexedFrames
            ? SearchIndexedZstdRange(
                *indexedFrames,
                &Writer_,
                zstdOptions,
                firstFallbackError)
            : SearchZstdRange(
                range.Begin,
                range.End,
                &Writer_,
                zstdOptions,
                firstFallbackError);
        if (resumeOffset) {
            decodeRange(*resumeOffset, range.End);
        }
    }

    void SearchNumberedFrames(
        const TFile& file,
        EInputCodec codec,
        const std::vector<TIndexedFrame>& frames,
        const TDecodeOptions& decodeOptions)
    {
        // Indexed frame boundaries are line-aligned, so their line counts are additive.
        i64 nextLineIndex = 0;
        for (int index = 0; index < std::ssize(frames) && !decodeOptions.StopChecker();) {
            const auto& first = frames[index];
            auto firstLineIndex = nextLineIndex;
            do {
                nextLineIndex += frames[index].LineCount;
                ++index;
            } while (index < std::ssize(frames) && frames[index].Selected == first.Selected);

            if (first.Selected) {
                const auto& last = frames[index - 1];
                SearchLines(
                    file,
                    codec,
                    {.Begin = first.Offset, .End = last.Offset + last.Size},
                    /*lineRange*/ {},
                    decodeOptions,
                    firstLineIndex);
            }
        }
    }

    void SearchLines(
        const TFile& file,
        EInputCodec codec,
        TByteRange range,
        std::optional<NTrigrep::TLineRange> lineRange,
        const TDecodeOptions& decodeOptions,
        std::optional<i64> firstLineIndex = {})
    {
        if (Options_.ComputeLineNumbers && !firstLineIndex) {
            firstLineIndex = 0;
            DecodeRangeWhile(codec, file, /*start*/ 0, range.Begin, [&] (TStringBuf text) {
                *firstLineIndex += std::ranges::count(text, '\n');
                return true;
            }, decodeOptions);
            if (decodeOptions.StopChecker()) {
                return;
            }
        }
        auto lines = lineRange.value_or(NTrigrep::TLineRange{.Begin = 0, .End = std::numeric_limits<i64>::max()});
        i64 lineIndex = 0;
        std::string line;
        bool hasPartialLine = false;

        auto writeLine = [&] {
            if (lineIndex >= lines.Begin) {
                line += '\n';
                bool accepted = firstLineIndex
                    ? Writer_.WriteLine(line, *firstLineIndex + lineIndex)
                    : Writer_.WriteText(line);
                if (!accepted) {
                    return false;
                }
                line.clear();
            }
            return ++lineIndex < lines.End;
        };

        DecodeRangeWhile(codec, file, range.Begin, range.End, [&] (TStringBuf text) {
            while (!text.empty()) {
                auto newline = text.find('\n');
                auto piece = text.substr(0, newline);
                if (lineIndex >= lines.Begin) {
                    Writer_.AppendLineFragment(&line, piece);
                }
                hasPartialLine = newline == TStringBuf::npos;
                if (hasPartialLine) {
                    break;
                }
                if (!writeLine()) {
                    return false;
                }
                text.remove_prefix(newline + 1);
            }
            return true;
        }, decodeOptions);
        if (hasPartialLine && !decodeOptions.StopChecker()) {
            writeLine();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TSearchQuery::TSearchQuery(
    NMatcher::IBlockMatcherPtr matcher,
    TTrigramQuery trigramQuery,
    TError indexWarning)
    : Matcher(std::move(matcher))
    , TrigramQuery(std::move(trigramQuery))
    , IndexWarning(std::move(indexWarning))
{ }

////////////////////////////////////////////////////////////////////////////////

ISearchSessionPtr CreateSearchSession(
    TSearchQueryPtr query,
    const TSearchOptions& options)
{
    return New<TSearchSession>(std::move(query), options);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NSearch
