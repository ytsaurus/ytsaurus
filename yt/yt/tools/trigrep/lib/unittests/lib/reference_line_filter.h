#pragma once

#include "line_sink.h"

#include <yt/yt/tools/trigrep/lib/matcher/line_matcher.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <deque>
#include <string>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

class TReferenceLineFilter
{
public:
    TReferenceLineFilter(
        const TQuery& query,
        const TSearchOptions& options,
        bool countOnly = false);

    void ProcessLine(TStringBuf line, TNonNullPtr<ILineSink> sink);
    void ClearContext();
    i64 GetMatchCount() const;

private:
    struct TBufferedLine
    {
        i64 Index = 0;
        std::string Text;
    };

    const int Before_;
    const int After_;
    const bool CountOnly_;
    const NMatcher::TLineMatcher LineMatcher_;

    std::deque<TBufferedLine> BeforeBuffer_;
    int AfterRemaining_ = 0;
    i64 LineIndex_ = 0;
    i64 LastEmittedIndex_ = -1;
    i64 MatchCount_ = 0;

    void Emit(TStringBuf text, i64 index, TNonNullPtr<ILineSink> sink);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
