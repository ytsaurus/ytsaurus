#pragma once

#include "private.h"

#include <yt/yt/tools/trigrep/lib/public.h>

#include <util/generic/strbuf.h>

#include <memory>
#include <vector>

namespace NYT::NTrigrep::NMatcher {

////////////////////////////////////////////////////////////////////////////////

constexpr int MaxPatternCount = 32;

class TLineMatcher
{
public:
    explicit TLineMatcher(const TQuery& query);
    ~TLineMatcher();

    bool IsExcluded(TStringBuf line) const;
    bool Matches(TStringBuf line) const;
    std::vector<TMatchRange> GetMatchRanges(TStringBuf line) const;

    const std::vector<std::unique_ptr<re2::RE2>>& GetIncludePatterns() const;

private:
    const std::vector<std::unique_ptr<re2::RE2>> IncludePatterns_;
    const std::vector<std::unique_ptr<re2::RE2>> ExcludePatterns_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NMatcher
