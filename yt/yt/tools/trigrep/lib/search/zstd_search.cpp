#include "zstd_search.h"

#include "private.h"

#include <yt/yt/tools/trigrep/lib/io/zstd_frame_walker.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/finally.h>

#include <deque>
#include <exception>
#include <optional>
#include <utility>

namespace NYT::NTrigrep::NSearch {

using namespace NConcurrency;
using namespace NTrigrep::NIO;

////////////////////////////////////////////////////////////////////////////////

std::optional<i64> SearchZstdRange(
    i64 start,
    i64 end,
    TNonNullPtr<NMatcher::TMatchWriter> writer,
    const TZstdSearchOptions& options,
    TNonNullPtr<TError> firstFallbackError)
{
    const auto& context = options.DecodeContext;
    TZstdFrameWalker walker(
        context.File,
        start,
        end,
        ZstdFrameWalkWindowSize,
        context.ReadThrottler,
        options.StopChecker);
    auto checkStopped = [&] {
        return options.StopChecker && options.StopChecker();
    };

    TError walkError;
    std::optional<i64> failedOffset;
    bool accepted = true;
    {
        std::deque<std::pair<i64, TFuture<std::optional<TFrameDecodeResult>>>> framesInFlight;
        auto cancelFrames = Finally([&] {
            for (const auto& [offset, future] : framesInFlight) {
                future.Cancel(TError("Frame is no longer needed"));
            }
        });
        auto submit = [&] {
            while (walkError.IsOK() && std::ssize(framesInFlight) < MaxFramesInFlight && !checkStopped()) {
                std::optional<TZstdFrame> frame;
                try {
                    frame = walker.Next();
                } catch (const std::exception& ex) {
                    walkError = TError(ex);
                    if (walkError.GetCode() == EErrorCode::ReadCallbackFailed) {
                        throw;
                    }
                    return;
                }
                if (!frame) {
                    return;
                }
                framesInFlight.emplace_back(
                    frame->Offset,
                    StartFrameDecode(
                        context,
                        {.FileOffset = frame->Offset, .CompressedSize = frame->Size},
                        options.DecodeInvoker));
            }
        };

        submit();
        while (!framesInFlight.empty() && accepted && !checkStopped()) {
            auto [offset, future] = std::move(framesInFlight[0]);
            framesInFlight.pop_front();
            auto result = WaitForFast(std::move(future).AsUnique())
                .ValueOrThrow();
            if (!result) {
                failedOffset = offset;
                break;
            }
            if (checkStopped()) {
                break;
            }
            submit();
            if (checkStopped()) {
                break;
            }
            RecordFallback(firstFallbackError, std::move(result->FallbackError));
            accepted = WriteFrame(*result, writer);
        }
    }

    if (!accepted || checkStopped()) {
        return std::nullopt;
    }
    if (!failedOffset) {
        THROW_ERROR_EXCEPTION_IF_FAILED(walkError);
    }

    return failedOffset.value_or(walker.GetOffset());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NSearch
