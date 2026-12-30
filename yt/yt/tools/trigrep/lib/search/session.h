#pragma once

#include "private.h"

#include <yt/yt/tools/trigrep/lib/index/trigram_query.h>

#include <yt/yt/tools/trigrep/lib/matcher/block_matcher.h>

#include <yt/yt/tools/trigrep/lib/search.h>

namespace NYT::NTrigrep::NSearch {

////////////////////////////////////////////////////////////////////////////////

struct TSearchQuery
    : public TRefCounted
{
    const NMatcher::IBlockMatcherPtr Matcher;
    const NIndex::TTrigramQuery TrigramQuery;
    const TError IndexWarning;

    TSearchQuery(
        NMatcher::IBlockMatcherPtr matcher,
        NIndex::TTrigramQuery trigramQuery,
        TError indexWarning);
};

DEFINE_REFCOUNTED_TYPE(TSearchQuery)

ISearchSessionPtr CreateSearchSession(TSearchQueryPtr query, const TSearchOptions& options);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NSearch
