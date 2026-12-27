#pragma once

#include <yt/yt/tools/trigrep/lib/index/trigram_query.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <optional>
#include <random>
#include <string>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

struct TSoundnessStats
{
    int MatchCount = 0;
    int RestrictedMatchCount = 0;
};

std::optional<std::string> FindUnadmittedMatch(
    const NMatcher::TLineMatcher& matcher,
    const NIndex::TTrigramQuery& query,
    const TQuery& spec,
    TNonNullPtr<std::mt19937> random,
    TNonNullPtr<TSoundnessStats> stats);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
