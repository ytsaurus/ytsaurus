#include "query.h"

#include <yt/yt/tools/trigrep/lib/search/session.h>

namespace NYT::NTrigrep {
namespace {

////////////////////////////////////////////////////////////////////////////////

TError ExplainUnindexableQuery(const NMatcher::TLineMatcher& matcher, int maxTrigramCount)
{
    if (auto pattern = NIndex::FindUnindexablePattern(matcher, maxTrigramCount)) {
        return TError(
            "Pattern %Qv cannot use the log index: it has no 3-byte string that every match contains",
            *pattern);
    }
    if (!matcher.GetIncludePatterns().empty()) {
        return TError(
            "Patterns cannot use the log index: they expand to more than %v 3-byte strings",
            maxTrigramCount);
    }
    return {};
}

////////////////////////////////////////////////////////////////////////////////

class TCompiledQuery
    : public ICompiledQuery
{
public:
    explicit TCompiledQuery(NSearch::TSearchQueryPtr query)
        : Query_(std::move(query))
    { }

    ISearchSessionPtr CreateSession(const TSearchOptions& options) const override
    {
        return NSearch::CreateSearchSession(Query_, options);
    }

private:
    const NSearch::TSearchQueryPtr Query_;
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

ICompiledQueryPtr CompileQuery(const TQuery& query, const TCompileQueryOptions& options)
{
    auto matcher = NMatcher::CreateBlockMatcher(query);
    auto trigramQuery = NIndex::BuildTrigramQuery(matcher->GetLineMatcher(), options.MaxIndexTrigramCount);
    auto indexWarning = std::holds_alternative<NIndex::TAllQuery>(trigramQuery.Node)
        ? ExplainUnindexableQuery(matcher->GetLineMatcher(), options.MaxIndexTrigramCount)
        : TError();
    return New<TCompiledQuery>(New<NSearch::TSearchQuery>(
        std::move(matcher),
        std::move(trigramQuery),
        std::move(indexWarning)));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep
