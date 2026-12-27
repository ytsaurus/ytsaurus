#pragma once

#include "block_matcher.h"

#include <yt/yt/tools/trigrep/lib/search.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <util/generic/size_literals.h>

#include <deque>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace NYT::NTrigrep::NMatcher {

////////////////////////////////////////////////////////////////////////////////

constexpr i64 MaxLineLength = 16_MB;

class TMatchWriter
{
public:
    TMatchWriter(
        const TSearchOptions& options,
        IBlockMatcherPtr matcher);

    bool WriteText(TStringBuf text);
    bool WriteLine(TStringBuf line, i64 lineIndex);
    bool WriteMatchedText(TStringBuf wholeLines, const std::vector<TLineRange>& matches, TStringBuf partialLine);
    bool FinishText();
    void ClearContext();
    void AppendLineFragment(TNonNullPtr<std::string> line, TStringBuf fragment);
    bool TakeLineTruncation();
    int GetBeforeLineCount() const;
    i64 GetMaxContextSize() const;
    bool IsEligible(TStringBuf line) const;
    bool NeedsFollowingLines() const;

private:
    const int Before_;
    const int After_;
    const bool ComputeMatchRanges_;
    const IBlockMatcherPtr Matcher_;
    const TLineFilter LineFilter_;
    const TLineConsumer LineConsumer_;
    const i64 MaxContextSize_;

    std::string Pending_;
    std::vector<TLineRange> MatchesBuffer_;
    bool LineTruncated_ = false;

    struct TContextLine
    {
        std::string Text;
        std::optional<i64> LineIndex;
    };

    std::optional<i64> CurrentLineIndex_;
    std::deque<TContextLine> Tail_;
    i64 TailSize_ = 0;
    bool SkippedSinceOutput_ = false;
    bool HasOutput_ = false;
    bool StartsNewGroup_ = true;
    int AfterRemaining_ = 0;

    bool CompleteLine(TStringBuf lineEnd);
    bool WriteMatches(TStringBuf block, i64 begin, std::span<const TLineRange> matches);
    bool HasEligibleLine(TStringBuf block, i64 begin, i64 end) const;
    i64 CollectBefore(TStringBuf block, i64 begin, i64 end, TNonNullPtr<std::vector<TStringBuf>> lines) const;
    std::optional<i64> EmitAfterContext(TStringBuf block, i64 begin, i64 end);
    bool EmitGroup(TStringBuf block, i64 begin, i64 matchBegin, TStringBuf match);
    void CarryTail(TStringBuf block, i64 begin);
    bool Emit(TStringBuf line, ESearchLineKind kind, std::optional<i64> lineIndex);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NMatcher
