#include "line_matcher.h"

#include <yt/yt/tools/trigrep/lib/query.h>

#include <yt/yt/core/misc/error.h>

#include <contrib/libs/re2/re2/re2.h>

#include <util/generic/size_literals.h>

#include <algorithm>

namespace NYT::NTrigrep::NMatcher {

////////////////////////////////////////////////////////////////////////////////

namespace {

re2::RE2::Options MakeOptions(const TQuery& query)
{
    re2::RE2::Options options;
    options.set_log_errors(false);
    options.set_literal(query.Literal);
    options.set_case_sensitive(!query.IgnoreCase);
    if (query.Literal && !query.IgnoreCase) {
        options.set_encoding(re2::RE2::Options::EncodingLatin1);
    }
    options.set_max_mem(1_MB);
    return options;
}

std::vector<std::unique_ptr<re2::RE2>> Compile(
    TStringBuf name,
    const std::vector<std::string>& patterns,
    const re2::RE2::Options& options)
{
    if (std::ssize(patterns) > MaxPatternCount) {
        THROW_ERROR_EXCEPTION("Pattern count %v for %Qv exceeds the limit of %v",
            std::ssize(patterns),
            name,
            MaxPatternCount);
    }

    std::vector<std::unique_ptr<re2::RE2>> result;
    for (const auto& pattern : patterns) {
        auto compiled = std::make_unique<re2::RE2>(pattern, options);
        if (!compiled->ok()) {
            THROW_ERROR_EXCEPTION("Invalid pattern %Qv", pattern)
                .With("reason", compiled->error());
        }
        result.push_back(std::move(compiled));
    }
    return result;
}

bool MatchesAny(const std::vector<std::unique_ptr<re2::RE2>>& patterns, TStringBuf line)
{
    re2::StringPiece text(line.data(), line.size());
    return std::ranges::any_of(patterns, [&] (const auto& pattern) {
        return re2::RE2::PartialMatch(text, *pattern);
    });
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TLineMatcher::TLineMatcher(const TQuery& query)
    : IncludePatterns_(Compile("include", query.IncludePatterns, MakeOptions(query)))
    , ExcludePatterns_(Compile("exclude", query.ExcludePatterns, MakeOptions(query)))
{ }

TLineMatcher::~TLineMatcher() = default;

bool TLineMatcher::IsExcluded(TStringBuf line) const
{
    return MatchesAny(ExcludePatterns_, line);
}

bool TLineMatcher::Matches(TStringBuf line) const
{
    return IncludePatterns_.empty() || MatchesAny(IncludePatterns_, line);
}

std::vector<TMatchRange> TLineMatcher::GetMatchRanges(TStringBuf line) const
{
    re2::StringPiece text(line.data(), line.size());
    std::vector<TMatchRange> ranges;
    for (const auto& pattern : IncludePatterns_) {
        std::vector<TMatchRange> merged;
        auto next = ranges.begin();
        auto append = [&] (TMatchRange range) {
            if (merged.empty() || merged.back().End < range.Begin) {
                merged.push_back(range);
            } else {
                merged.back().End = std::max(merged.back().End, range.End);
            }
        };

        re2::StringPiece match;
        size_t offset = 0;
        while (offset <= text.size() && pattern->Match(text, offset, text.size(), re2::RE2::UNANCHORED, &match, 1)) {
            i64 begin = match.data() - text.data();
            offset = begin + (pattern->options().literal() ? 1 : std::max<size_t>(1, match.size()));
            if (match.empty()) {
                continue;
            }
            while (next != ranges.end() && next->Begin <= begin) {
                append(*next++);
            }
            append({.Begin = begin, .End = begin + std::ssize(match)});
        }
        if (!merged.empty()) {
            while (next != ranges.end()) {
                append(*next++);
            }
            ranges.swap(merged);
        }
    }
    return ranges;
}

const std::vector<std::unique_ptr<re2::RE2>>& TLineMatcher::GetIncludePatterns() const
{
    return IncludePatterns_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NMatcher
