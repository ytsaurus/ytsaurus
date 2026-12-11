#include "frame_read_ahead.h"

#include "read_throttler.h"

#include <algorithm>

namespace NYT::NTrigrep::NIO {

using namespace NTrigrep::NIndex;

////////////////////////////////////////////////////////////////////////////////

TFrameReadAhead::TFrameReadAhead(
    const std::vector<TIndexedFrame>& frames,
    i64 aheadSize,
    TReadAdvisor readAdvisor)
    : Frames_(frames)
    , AheadSize_(aheadSize)
    , ReadAdvisor_(std::move(readAdvisor))
{ }

void TFrameReadAhead::AdviseFrom(int firstFrame)
{
    firstFrame = std::min<int>(firstFrame, std::ssize(Frames_));

    auto releasedEnd = std::min(firstFrame, Cursor_);
    while (FirstFrame_ < releasedEnd) {
        if (Frames_[FirstFrame_].Selected) {
            AheadBytes_ -= Frames_[FirstFrame_].Size;
        }
        ++FirstFrame_;
    }

    if (Cursor_ < firstFrame) {
        Cursor_ = firstFrame;
        FirstFrame_ = firstFrame;
    }

    while (Cursor_ < std::ssize(Frames_) && AheadBytes_ < AheadSize_) {
        const auto& frame = Frames_[Cursor_];
        if (frame.Selected) {
            ReadAdvisor_(frame.Offset, frame.Size);
            AheadBytes_ += frame.Size;
        }
        ++Cursor_;
    }
}

////////////////////////////////////////////////////////////////////////////////

TReadAdvisor MakeFileReadAdvisor(TFile file, TReadThrottler readThrottler)
{
    return [file = std::move(file), readThrottler = std::move(readThrottler)] (i64 offset, i64 size) {
        PrefetchWithThrottler(file, offset, size, EReadSource::Input, readThrottler);
    };
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
