#include "reference_line_filter.h"

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

TReferenceLineFilter::TReferenceLineFilter(
    const TQuery& query,
    const TSearchOptions& options,
    bool countOnly)
    : Before_(countOnly ? 0 : options.BeforeContextLineCount)
    , After_(countOnly ? 0 : options.AfterContextLineCount)
    , CountOnly_(countOnly)
    , LineMatcher_(query)
{
    ValidateContextLineCounts(options);
}

i64 TReferenceLineFilter::GetMatchCount() const
{
    return MatchCount_;
}

void TReferenceLineFilter::ProcessLine(TStringBuf line, TNonNullPtr<ILineSink> sink)
{
    std::string terminated;
    if (!line.ends_with('\n')) {
        terminated = std::string(line) + '\n';
        line = terminated;
    }

    TStringBuf text(line.data(), line.size() - 1);
    if (LineMatcher_.IsExcluded(text)) {
        return;
    }

    auto index = LineIndex_++;
    if (LineMatcher_.Matches(text)) {
        for (const auto& buffered : BeforeBuffer_) {
            Emit(buffered.Text, buffered.Index, sink);
        }
        BeforeBuffer_.clear();
        Emit(line, index, sink);
        ++MatchCount_;
        AfterRemaining_ = After_;
        return;
    }

    if (AfterRemaining_ > 0) {
        Emit(line, index, sink);
        --AfterRemaining_;
        return;
    }

    if (Before_ > 0) {
        BeforeBuffer_.push_back(TBufferedLine{.Index = index, .Text = std::string(line)});
        if (std::ssize(BeforeBuffer_) > Before_) {
            BeforeBuffer_.pop_front();
        }
    }
}

void TReferenceLineFilter::ClearContext()
{
    BeforeBuffer_.clear();
    AfterRemaining_ = 0;
    ++LineIndex_;
}

void TReferenceLineFilter::Emit(TStringBuf text, i64 index, TNonNullPtr<ILineSink> sink)
{
    if (CountOnly_) {
        return;
    }
    bool hasContext = Before_ > 0 || After_ > 0;
    sink->WriteLine(text, /*separated*/ hasContext && LastEmittedIndex_ >= 0 && index > LastEmittedIndex_ + 1);
    LastEmittedIndex_ = index;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
