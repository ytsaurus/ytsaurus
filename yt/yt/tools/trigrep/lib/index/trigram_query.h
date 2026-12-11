#pragma once

#include "private.h"

#include <yt/yt/tools/trigrep/lib/matcher/line_matcher.h>

#include <library/cpp/yt/memory/range.h>

#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

struct TAllQuery
{
    bool operator==(const TAllQuery&) const = default;
};

struct TNoneQuery
{
    bool operator==(const TNoneQuery&) const = default;
};

struct TTrigramLeaf
{
    TTrigram Trigram = 0;

    bool operator==(const TTrigramLeaf&) const = default;
};

//! Index of the trigram in one chunk's trigram table, which trigrep sorts by
//! posting count, rarest first; only the first IndexedTrigramCount entries have
//! posting lists.
struct TPositionLeaf
{
    int Position = 0;

    bool operator==(const TPositionLeaf&) const = default;
};

template <class TLeaf>
struct TQueryTree;

template <class TLeaf>
struct TAndQuery
{
    std::vector<TQueryTree<TLeaf>> Children;

    bool operator==(const TAndQuery&) const = default;
};

template <class TLeaf>
struct TOrQuery
{
    std::vector<TQueryTree<TLeaf>> Children;

    bool operator==(const TOrQuery&) const = default;
};

template <class TLeaf>
struct TQueryTree
{
    std::variant<TAllQuery, TNoneQuery, TLeaf, TAndQuery<TLeaf>, TOrQuery<TLeaf>> Node;

    bool operator==(const TQueryTree&) const = default;
};

using TTrigramQuery = TQueryTree<TTrigramLeaf>;
using TBoundQuery = TQueryTree<TPositionLeaf>;

template <class TLeaf = TTrigramLeaf>
TQueryTree<TLeaf> MakeAndQuery(std::vector<TQueryTree<TLeaf>> children);
template <class TLeaf = TTrigramLeaf>
TQueryTree<TLeaf> MakeOrQuery(std::vector<TQueryTree<TLeaf>> children);

TTrigramQuery BuildTrigramQuery(
    const NMatcher::TLineMatcher& matcher,
    int maxTrigramCount);
std::optional<std::string> FindUnindexablePattern(
    const NMatcher::TLineMatcher& matcher,
    int maxTrigramCount);
TBoundQuery BindQuery(
    const TTrigramQuery& query,
    TRange<TTrigram> chunkTrigrams,
    int indexedTrigramCount);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
