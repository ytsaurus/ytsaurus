#include "match_writer.h"

#include <library/cpp/yt/assert/assert.h>

#include <util/generic/scope.h>

#include <util/system/compiler.h>

#include <algorithm>
#include <cstring>
#include <utility>

namespace NYT::NTrigrep::NMatcher {

////////////////////////////////////////////////////////////////////////////////

namespace {

i64 FindLineEnd(TStringBuf block, i64 begin)
{
    return block.find('\n', begin) + 1;
}

i64 FindLineBegin(TStringBuf block, i64 end)
{
    const void* newline = ::memrchr(block.data(), '\n', end - 1);
    return newline ? static_cast<const char*>(newline) - block.data() + 1 : 0;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TMatchWriter::TMatchWriter(
    const TSearchOptions& options,
    IBlockMatcherPtr matcher)
    : Before_(options.BeforeContextLineCount)
    , After_(options.AfterContextLineCount)
    , ComputeMatchRanges_(options.ComputeMatchRanges)
    , Matcher_(std::move(matcher))
    , LineFilter_(options.LineFilter)
    , LineConsumer_(options.LineConsumer)
    , MaxContextSize_(options.MaxContextBytes)
{
    ValidateContextLineCounts(options);
}

int TMatchWriter::GetBeforeLineCount() const
{
    return Before_;
}

i64 TMatchWriter::GetMaxContextSize() const
{
    return MaxContextSize_;
}

bool TMatchWriter::WriteText(TStringBuf text)
{
    auto lastNewline = text.rfind('\n');
    i64 linesEnd = lastNewline == TStringBuf::npos ? 0 : lastNewline + 1;
    auto lines = text.substr(0, linesEnd);
    i64 begin = 0;
    do {
        MatchesBuffer_.clear();
        auto end = begin + Matcher_->FindMatchingLinesUntil(
            lines.substr(begin),
            /*minMatchCount*/ 1,
            &MatchesBuffer_);
        auto partialLine = end == linesEnd ? text.substr(linesEnd) : TStringBuf();
        if (!WriteMatchedText(lines.substr(begin, end - begin), MatchesBuffer_, partialLine)) {
            return false;
        }
        begin = end;
    } while (begin < linesEnd);
    return true;
}

bool TMatchWriter::WriteLine(TStringBuf line, i64 lineIndex)
{
    YT_VERIFY(Pending_.empty() && !CurrentLineIndex_);
    CurrentLineIndex_ = lineIndex;
    Y_DEFER {
        CurrentLineIndex_.reset();
    };
    return WriteText(line);
}

bool TMatchWriter::WriteMatchedText(TStringBuf wholeLines, const std::vector<TLineRange>& matches, TStringBuf partialLine)
{
    YT_VERIFY(partialLine.find('\n') == TStringBuf::npos);
    if (wholeLines.empty()) {
        YT_VERIFY(matches.empty());
        AppendLineFragment(&Pending_, partialLine);
        return true;
    }

    i64 linesBegin = 0;
    if (!Pending_.empty()) {
        linesBegin = wholeLines.find('\n') + 1;
        if (!CompleteLine(wholeLines.substr(0, linesBegin - 1))) {
            return false;
        }
    }

    std::span<const TLineRange> lineMatches = matches;
    if (!lineMatches.empty() && lineMatches.front().Begin < linesBegin) {
        lineMatches = lineMatches.subspan(1);
    }
    YT_VERIFY(lineMatches.empty() || lineMatches.front().Begin >= linesBegin);
    if (!WriteMatches(wholeLines, linesBegin, lineMatches)) {
        return false;
    }
    AppendLineFragment(&Pending_, partialLine);
    return true;
}

bool TMatchWriter::FinishText()
{
    return Pending_.empty() || CompleteLine({});
}

bool TMatchWriter::CompleteLine(TStringBuf lineEnd)
{
    AppendLineFragment(&Pending_, lineEnd);
    Pending_ += '\n';
    std::vector<TLineRange> matches;
    Matcher_->FindMatchingLines(Pending_, &matches);
    bool accepted = WriteMatches(Pending_, /*begin*/ 0, matches);
    Pending_.clear();
    return accepted;
}

void TMatchWriter::AppendLineFragment(TNonNullPtr<std::string> line, TStringBuf fragment)
{
    auto room = MaxLineLength - std::ssize(*line);
    LineTruncated_ |= std::ssize(fragment) > room;
    *line += fragment.substr(0, room);
}

bool TMatchWriter::TakeLineTruncation()
{
    return std::exchange(LineTruncated_, false);
}

bool TMatchWriter::WriteMatches(TStringBuf block, i64 begin, std::span<const TLineRange> matches)
{
    YT_VERIFY(block.empty() || block.back() == '\n');
    if (Before_ == 0 && After_ == 0) {
        for (const auto& match : matches) {
            auto line = block.substr(match.Begin, match.End + 1 - match.Begin);
            if (IsEligible(line) && !Emit(line, ESearchLineKind::Match, CurrentLineIndex_)) {
                return false;
            }
        }
        return true;
    }

    i64 position = begin;
    for (const auto& match : matches) {
        auto line = block.substr(match.Begin, match.End + 1 - match.Begin);
        if (!IsEligible(line)) {
            continue;
        }
        auto contextEnd = EmitAfterContext(block, position, match.Begin);
        if (!contextEnd || !EmitGroup(block, *contextEnd, match.Begin, line)) {
            return false;
        }
        position = match.End + 1;
    }
    auto contextEnd = EmitAfterContext(block, position, std::ssize(block));
    if (!contextEnd) {
        return false;
    }
    CarryTail(block, *contextEnd);
    return true;
}

void TMatchWriter::ClearContext()
{
    Pending_.clear();
    Tail_.clear();
    TailSize_ = 0;
    AfterRemaining_ = 0;
    SkippedSinceOutput_ = true;
}

bool TMatchWriter::IsEligible(TStringBuf line) const
{
    auto text = line.substr(0, line.size() - 1);
    return (!LineFilter_ || LineFilter_(text)) && !Matcher_->GetLineMatcher().IsExcluded(text);
}

bool TMatchWriter::NeedsFollowingLines() const
{
    return AfterRemaining_ > 0 ||
        ((Before_ > 0 || After_ > 0) && HasOutput_ && !SkippedSinceOutput_ && Tail_.empty());
}

bool TMatchWriter::HasEligibleLine(TStringBuf block, i64 begin, i64 end) const
{
    while (begin < end) {
        auto lineEnd = FindLineEnd(block, begin);
        if (IsEligible(block.substr(begin, lineEnd - begin))) {
            return true;
        }
        begin = lineEnd;
    }
    return false;
}

i64 TMatchWriter::CollectBefore(TStringBuf block, i64 begin, i64 end, TNonNullPtr<std::vector<TStringBuf>> lines) const
{
    while (std::ssize(*lines) < Before_ && end > begin) {
        auto lineBegin = FindLineBegin(block, end);
        auto line = block.substr(lineBegin, end - lineBegin);
        end = lineBegin;
        if (IsEligible(line)) {
            lines->push_back(line);
        }
    }
    return end;
}

std::optional<i64> TMatchWriter::EmitAfterContext(TStringBuf block, i64 begin, i64 end)
{
    while (AfterRemaining_ > 0 && begin < end) {
        auto lineEnd = FindLineEnd(block, begin);
        auto line = block.substr(begin, lineEnd - begin);
        begin = lineEnd;
        if (IsEligible(line)) {
            if (!Emit(line, ESearchLineKind::Context, CurrentLineIndex_)) {
                return std::nullopt;
            }
            --AfterRemaining_;
        }
    }
    return begin;
}

bool TMatchWriter::EmitGroup(TStringBuf block, i64 begin, i64 matchBegin, TStringBuf match)
{
    std::vector<TStringBuf> before;
    i64 walkEnd = CollectBefore(block, begin, matchBegin, &before);
    std::deque<TContextLine> tail;
    if (!Tail_.empty()) {
        tail.swap(Tail_);
        TailSize_ = 0;
    }

    int tailCount = walkEnd == begin
        ? std::min<int>(Before_ - std::ssize(before), std::ssize(tail))
        : 0;
    StartsNewGroup_ = !HasOutput_ || SkippedSinceOutput_ ||
        std::ssize(tail) > tailCount || HasEligibleLine(block, begin, walkEnd);
    SkippedSinceOutput_ = false;

    for (auto it = tail.end() - tailCount; it != tail.end(); ++it) {
        if (!Emit(it->Text, ESearchLineKind::Context, it->LineIndex)) {
            return false;
        }
    }
    for (auto it = before.rbegin(); it != before.rend(); ++it) {
        if (!Emit(*it, ESearchLineKind::Context, /*lineIndex*/ {})) {
            return false;
        }
    }
    if (!Emit(match, ESearchLineKind::Match, CurrentLineIndex_)) {
        return false;
    }
    AfterRemaining_ = After_;
    return true;
}

void TMatchWriter::CarryTail(TStringBuf block, i64 begin)
{
    std::vector<TStringBuf> lines;
    i64 walkEnd = CollectBefore(block, begin, std::ssize(block), &lines);
    if (HasEligibleLine(block, begin, walkEnd)) {
        SkippedSinceOutput_ = true;
    }
    for (auto it = lines.rbegin(); it != lines.rend(); ++it) {
        i64 lineSize = std::ssize(*it);
        bool fits = lineSize <= MaxContextSize_;
        while (!Tail_.empty() &&
            (std::ssize(Tail_) >= Before_ || !fits || TailSize_ > MaxContextSize_ - lineSize))
        {
            TailSize_ -= std::ssize(Tail_.front().Text);
            Tail_.pop_front();
            SkippedSinceOutput_ = true;
        }
        if (fits) {
            Tail_.push_back({.Text = std::string(*it), .LineIndex = CurrentLineIndex_});
            TailSize_ += lineSize;
        } else {
            SkippedSinceOutput_ = true;
        }
    }
}

Y_FORCE_INLINE bool TMatchWriter::Emit(
    TStringBuf line,
    ESearchLineKind kind,
    std::optional<i64> lineIndex)
{
    auto ranges = kind == ESearchLineKind::Match && ComputeMatchRanges_ && LineConsumer_
        ? Matcher_->GetLineMatcher().GetMatchRanges(line.substr(0, line.size() - 1))
        : std::vector<TMatchRange>();
    TSearchLine searchLine{
        .Text = line,
        .LineIndex = lineIndex,
        .Kind = kind,
        .StartsNewGroup = std::exchange(StartsNewGroup_, false),
        .MatchRanges = TRange(ranges),
    };
    if (LineConsumer_ && !LineConsumer_(searchLine)) {
        return false;
    }
    HasOutput_ = true;
    return true;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NMatcher
