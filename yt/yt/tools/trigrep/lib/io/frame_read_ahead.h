#pragma once

#include "public.h"

#include <yt/yt/tools/trigrep/lib/search.h>

#include <yt/yt/tools/trigrep/lib/index/frame_selector.h>

#include <util/system/file.h>

#include <vector>

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

class TFrameReadAhead
{
public:
    TFrameReadAhead(
        const std::vector<NIndex::TIndexedFrame>& frames,
        i64 aheadSize,
        TReadAdvisor readAdvisor);

    void AdviseFrom(int firstFrame);

private:
    const std::vector<NIndex::TIndexedFrame>& Frames_;
    const i64 AheadSize_;
    const TReadAdvisor ReadAdvisor_;

    int FirstFrame_ = 0;
    int Cursor_ = 0;
    i64 AheadBytes_ = 0;
};

TReadAdvisor MakeFileReadAdvisor(TFile file, TReadThrottler readThrottler);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
