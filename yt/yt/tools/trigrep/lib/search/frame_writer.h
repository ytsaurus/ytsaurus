#pragma once

#include <yt/yt/tools/trigrep/lib/matcher/match_writer.h>

#include <yt/yt/tools/trigrep/lib/io/frame_decoder.h>

namespace NYT::NTrigrep::NSearch {

////////////////////////////////////////////////////////////////////////////////

bool WriteFrame(const NIO::TFrameDecodeResult& result, TNonNullPtr<NMatcher::TMatchWriter> writer);
void RecordFallback(TNonNullPtr<TError> firstFallbackError, TError error);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NSearch
