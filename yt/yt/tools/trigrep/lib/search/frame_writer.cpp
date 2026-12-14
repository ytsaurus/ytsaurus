#include "frame_writer.h"

namespace NYT::NTrigrep::NSearch {

////////////////////////////////////////////////////////////////////////////////

bool WriteFrame(const NIO::TFrameDecodeResult& result, TNonNullPtr<NMatcher::TMatchWriter> writer)
{
    auto lines = result.Text.substr(0, result.LinesEnd);
    auto partialLine = result.Text.substr(result.LinesEnd);
    if (result.MatchesEnd == result.SearchEnd) {
        return writer->WriteMatchedText(lines, result.Matches, partialLine);
    }

    return writer->WriteMatchedText(lines.substr(0, result.MatchesEnd), result.Matches, /*partialLine*/ {}) &&
        writer->WriteText(lines.substr(result.MatchesEnd, result.SearchEnd - result.MatchesEnd)) &&
        writer->WriteMatchedText(lines.substr(result.SearchEnd), /*matches*/ {}, partialLine);
}

void RecordFallback(TNonNullPtr<TError> firstFallbackError, TError error)
{
    if (!error.IsOK() && firstFallbackError->IsOK()) {
        *firstFallbackError = std::move(error);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NSearch
