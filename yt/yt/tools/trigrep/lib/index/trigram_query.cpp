#include "trigram_query.h"

#include "helpers.h"

#include <yt/yt/tools/trigrep/lib/matcher/regexp_depth.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <library/cpp/yt/misc/variant.h>

#include <contrib/libs/re2/re2/re2.h>
#include <contrib/libs/re2/re2/regexp.h>

#include <util/generic/hash.h>
#include <util/generic/strbuf.h>

#include <util/string/ascii.h>

#include <algorithm>
#include <bit>
#include <compare>
#include <optional>
#include <string>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

namespace {

template <class TLeaf>
std::strong_ordering Compare(const TQueryTree<TLeaf>& left, const TQueryTree<TLeaf>& right)
{
    if (auto order = left.Node.index() <=> right.Node.index(); order != 0) {
        return order;
    }
    auto compareChildren = [] (const auto& leftComposite, const auto& rightComposite) {
        return std::lexicographical_compare_three_way(
            leftComposite.Children.begin(),
            leftComposite.Children.end(),
            rightComposite.Children.begin(),
            rightComposite.Children.end(),
            Compare<TLeaf>);
    };
    return Visit(
        left.Node,
        [] (const TAllQuery&) {
            return std::strong_ordering::equal;
        },
        [] (const TNoneQuery&) {
            return std::strong_ordering::equal;
        },
        [&] (const TLeaf& leftLeaf) {
            const auto& [leftValue] = leftLeaf;
            const auto& [rightValue] = std::get<TLeaf>(right.Node);
            return leftValue <=> rightValue;
        },
        [&] (const TAndQuery<TLeaf>& leftAnd) {
            return compareChildren(leftAnd, std::get<TAndQuery<TLeaf>>(right.Node));
        },
        [&] (const TOrQuery<TLeaf>& leftOr) {
            return compareChildren(leftOr, std::get<TOrQuery<TLeaf>>(right.Node));
        });
}

template <class TLeaf>
void SortUnique(TNonNullPtr<std::vector<TQueryTree<TLeaf>>> children)
{
    std::ranges::sort(*children, [] (const TQueryTree<TLeaf>& left, const TQueryTree<TLeaf>& right) {
        return Compare(left, right) < 0;
    });
    auto duplicates = std::ranges::unique(*children);
    children->erase(duplicates.begin(), duplicates.end());
}

template <class TComposite, class TIdentity, class TAbsorbing, class TLeaf>
TQueryTree<TLeaf> MakeCompositeQuery(std::vector<TQueryTree<TLeaf>> children)
{
    std::vector<TQueryTree<TLeaf>> flat;
    for (auto& child : children) {
        if (std::holds_alternative<TIdentity>(child.Node)) {
            continue;
        }
        if (std::holds_alternative<TAbsorbing>(child.Node)) {
            return {.Node = TAbsorbing{}};
        }
        if (auto* composite = std::get_if<TComposite>(&child.Node)) {
            for (auto& grandchild : composite->Children) {
                flat.push_back(std::move(grandchild));
            }
        } else {
            flat.push_back(std::move(child));
        }
    }
    SortUnique<TLeaf>(&flat);
    if (flat.empty()) {
        return {.Node = TIdentity{}};
    }
    if (flat.size() == 1) {
        return std::move(flat[0]);
    }
    return {.Node = TComposite{.Children = std::move(flat)}};
}

} // namespace

template <class TLeaf>
TQueryTree<TLeaf> MakeAndQuery(std::vector<TQueryTree<TLeaf>> children)
{
    return MakeCompositeQuery<TAndQuery<TLeaf>, TAllQuery, TNoneQuery>(std::move(children));
}

template <class TLeaf>
TQueryTree<TLeaf> MakeOrQuery(std::vector<TQueryTree<TLeaf>> children)
{
    return MakeCompositeQuery<TOrQuery<TLeaf>, TNoneQuery, TAllQuery>(std::move(children));
}

template TTrigramQuery MakeAndQuery<TTrigramLeaf>(std::vector<TTrigramQuery> children);
template TTrigramQuery MakeOrQuery<TTrigramLeaf>(std::vector<TTrigramQuery> children);
template TBoundQuery MakeAndQuery<TPositionLeaf>(std::vector<TBoundQuery> children);
template TBoundQuery MakeOrQuery<TPositionLeaf>(std::vector<TBoundQuery> children);

////////////////////////////////////////////////////////////////////////////////

namespace {

TTrigramQuery MakeTrigramQuery(TTrigram trigram)
{
    return {.Node = TTrigramLeaf{.Trigram = trigram}};
}

class TTrigramCounter
{
public:
    explicit TTrigramCounter(i64 maxCount)
        : MaxCount_(maxCount)
    { }

    bool TryAdd(i64 count)
    {
        if (count > MaxCount_ - Count_) {
            Exceeded_ = true;
            return false;
        }
        Count_ += count;
        return true;
    }

    TTrigramCounter StartChild() const
    {
        return TTrigramCounter(MaxCount_ - Count_);
    }

    void Commit(const TTrigramCounter& child)
    {
        Count_ += child.Count_;
        Exceeded_ = Exceeded_ || child.Exceeded_;
    }

    void CommitExceeded(const TTrigramCounter& child)
    {
        Exceeded_ = Exceeded_ || child.Exceeded_;
    }

    bool IsExceeded() const
    {
        return Exceeded_;
    }

private:
    const i64 MaxCount_;

    i64 Count_ = 0;
    bool Exceeded_ = false;
};

TTrigramQuery MakeLiteralQuery(TStringBuf literal)
{
    std::vector<TTrigramQuery> trigrams;
    for (int index = 0; index + 2 < std::ssize(literal); ++index) {
        trigrams.push_back(MakeTrigramQuery(PackTrigram(literal.data() + index)));
    }
    return MakeAndQuery(std::move(trigrams));
}

constexpr int MaxExactSetSize = 128;
constexpr int MaxCharClassSize = 8;

using TExactSet = std::vector<std::string>;

struct TInfo
{
    std::optional<TExactSet> Exact;
    TTrigramQuery Match;
};

TInfo MakeExactInfo(TExactSet set)
{
    std::ranges::sort(set);
    auto duplicates = std::ranges::unique(set);
    set.erase(duplicates.begin(), duplicates.end());
    return {.Exact = std::move(set)};
}

TInfo MakeMatchInfo(TTrigramQuery match)
{
    return {.Match = std::move(match)};
}

TTrigramQuery BuildExactQuery(const TExactSet& set, TNonNullPtr<TTrigramCounter> counter)
{
    i64 trigramCount = 0;
    for (const auto& string : set) {
        if (string.size() < 3) {
            return TTrigramQuery{};
        }
        trigramCount += std::ssize(string) - 2;
    }
    if (!counter->TryAdd(trigramCount)) {
        return TTrigramQuery{};
    }
    std::vector<TTrigramQuery> alternatives;
    for (const auto& string : set) {
        alternatives.push_back(MakeLiteralQuery(string));
    }
    return MakeOrQuery(std::move(alternatives));
}

TTrigramQuery BuildQueryFromInfo(TInfo info, TNonNullPtr<TTrigramCounter> counter)
{
    return info.Exact ? BuildExactQuery(*info.Exact, counter) : std::move(info.Match);
}

std::string EncodeRune(int rune, bool latin1)
{
    std::string result;
    if (latin1 || rune < 0x80) {
        result.push_back(static_cast<char>(rune));
    } else if (rune < 0x800) {
        result.push_back(static_cast<char>(0xc0 | (rune >> 6)));
        result.push_back(static_cast<char>(0x80 | (rune & 0x3f)));
    } else if (rune < 0x10000) {
        result.push_back(static_cast<char>(0xe0 | (rune >> 12)));
        result.push_back(static_cast<char>(0x80 | ((rune >> 6) & 0x3f)));
        result.push_back(static_cast<char>(0x80 | (rune & 0x3f)));
    } else {
        result.push_back(static_cast<char>(0xf0 | (rune >> 18)));
        result.push_back(static_cast<char>(0x80 | ((rune >> 12) & 0x3f)));
        result.push_back(static_cast<char>(0x80 | ((rune >> 6) & 0x3f)));
        result.push_back(static_cast<char>(0x80 | (rune & 0x3f)));
    }
    return result;
}

TInfo AnalyzeLiteral(int rune, bool foldCase, bool latin1)
{
    if (foldCase && IsAsciiAlpha(rune)) {
        return MakeExactInfo({
            std::string(1, AsciiToLower(static_cast<char>(rune))),
            std::string(1, AsciiToUpper(static_cast<char>(rune))),
        });
    }
    return MakeExactInfo({EncodeRune(rune, latin1)});
}

class TConcatBuilder
{
public:
    explicit TConcatBuilder(TNonNullPtr<TTrigramCounter> counter)
        : Counter_(counter)
    { }

    void Add(TInfo info)
    {
        if (Exact_ && info.Exact && std::ssize(*Exact_) * std::ssize(*info.Exact) <= MaxExactSetSize) {
            TExactSet product;
            for (const auto& prefix : *Exact_) {
                for (const auto& suffix : *info.Exact) {
                    product.push_back(prefix + suffix);
                }
            }
            Exact_ = MakeExactInfo(std::move(product)).Exact;
            return;
        }
        Flush();
        if (info.Exact) {
            Exact_ = std::move(info.Exact);
        } else {
            Match_ = MakeAndQuery({std::move(Match_), std::move(info.Match)});
        }
    }

    TInfo Finish()
    {
        if (!Flushed_) {
            return {.Exact = std::move(Exact_)};
        }
        Flush();
        return MakeMatchInfo(std::move(Match_));
    }

private:
    const TNonNullPtr<TTrigramCounter> Counter_;

    std::optional<TExactSet> Exact_ = TExactSet{""};
    TTrigramQuery Match_;
    bool Flushed_ = false;

    void Flush()
    {
        if (Exact_) {
            Match_ = MakeAndQuery({std::move(Match_), BuildExactQuery(*Exact_, Counter_)});
            Exact_.reset();
        }
        Flushed_ = true;
    }
};

TInfo Analyze(TNonNullPtr<re2::Regexp> regexp, TNonNullPtr<TTrigramCounter> counter)
{
    bool foldCase = (regexp->parse_flags() & re2::Regexp::FoldCase) != 0;
    bool latin1 = (regexp->parse_flags() & re2::Regexp::Latin1) != 0;
    switch (regexp->op()) {
        case re2::kRegexpNoMatch:
            return MakeExactInfo({});

        case re2::kRegexpEmptyMatch:
        case re2::kRegexpBeginLine:
        case re2::kRegexpEndLine:
        case re2::kRegexpBeginText:
        case re2::kRegexpEndText:
        case re2::kRegexpWordBoundary:
        case re2::kRegexpNoWordBoundary:
            return MakeExactInfo({""});

        case re2::kRegexpLiteral:
            return AnalyzeLiteral(regexp->rune(), foldCase, latin1);

        case re2::kRegexpLiteralString: {
            TConcatBuilder builder(counter);
            for (int index = 0; index < regexp->nrunes(); ++index) {
                builder.Add(AnalyzeLiteral(regexp->runes()[index], foldCase, latin1));
            }
            return builder.Finish();
        }

        case re2::kRegexpConcat: {
            TConcatBuilder builder(counter);
            for (int index = 0; index < regexp->nsub(); ++index) {
                builder.Add(Analyze(regexp->sub()[index], counter));
            }
            return builder.Finish();
        }

        case re2::kRegexpAlternate: {
            auto childCounter = counter->StartChild();
            std::vector<TInfo> children;
            bool allExact = true;
            int exactSize = 0;
            for (int index = 0; index < regexp->nsub(); ++index) {
                children.push_back(Analyze(regexp->sub()[index], GetPtr(childCounter)));
                if (children.back().Exact) {
                    exactSize += std::ssize(*children.back().Exact);
                } else {
                    allExact = false;
                }
            }
            if (allExact && exactSize <= MaxExactSetSize) {
                TExactSet set;
                for (auto& child : children) {
                    set.insert(set.end(), child.Exact->begin(), child.Exact->end());
                }
                counter->Commit(childCounter);
                return MakeExactInfo(std::move(set));
            }
            std::vector<TTrigramQuery> alternatives;
            for (auto& child : children) {
                alternatives.push_back(BuildQueryFromInfo(std::move(child), GetPtr(childCounter)));
            }
            auto query = MakeOrQuery(std::move(alternatives));
            if (std::holds_alternative<TAllQuery>(query.Node)) {
                counter->CommitExceeded(childCounter);
            } else {
                counter->Commit(childCounter);
            }
            return MakeMatchInfo(std::move(query));
        }

        case re2::kRegexpQuest: {
            auto childCounter = counter->StartChild();
            auto child = Analyze(regexp->sub()[0], GetPtr(childCounter));
            if (child.Exact && std::ssize(*child.Exact) < MaxExactSetSize) {
                counter->Commit(childCounter);
                child.Exact->push_back("");
                return MakeExactInfo(std::move(*child.Exact));
            }
            return {};
        }

        case re2::kRegexpStar:
            return {};

        case re2::kRegexpPlus:
            return MakeMatchInfo(BuildQueryFromInfo(Analyze(regexp->sub()[0], counter), counter));

        case re2::kRegexpRepeat: {
            if (regexp->min() == 0) {
                return {};
            }
            auto child = Analyze(regexp->sub()[0], counter);
            if (regexp->min() == 1 && regexp->max() == 1) {
                return child;
            }
            return MakeMatchInfo(BuildQueryFromInfo(std::move(child), counter));
        }

        case re2::kRegexpCapture:
            return Analyze(regexp->sub()[0], counter);

        case re2::kRegexpCharClass: {
            auto* charClass = regexp->cc();
            if (charClass->size() > MaxCharClassSize) {
                return {};
            }
            TExactSet set;
            for (auto it = charClass->begin(); it != charClass->end(); ++it) {
                for (int rune = it->lo; rune <= it->hi; ++rune) {
                    set.push_back(EncodeRune(rune, latin1));
                }
            }
            return MakeExactInfo(std::move(set));
        }

        default:
            return {};
    }
}

TTrigramQuery AnalyzeRegex(const re2::RE2& regex, TNonNullPtr<TTrigramCounter> counter)
{
    if (NMatcher::ExceedsMaxExpansionDepth(regex.Regexp())) {
        return TTrigramQuery{};
    }
    return BuildQueryFromInfo(Analyze(regex.Regexp(), counter), counter);
}

} // namespace

TTrigramQuery BuildTrigramQuery(const NMatcher::TLineMatcher& matcher, int maxTrigramCount)
{
    const auto& patterns = matcher.GetIncludePatterns();
    if (patterns.empty()) {
        return TTrigramQuery{};
    }
    TTrigramCounter counter(maxTrigramCount);
    std::vector<TTrigramQuery> alternatives;
    for (const auto& pattern : patterns) {
        alternatives.push_back(AnalyzeRegex(*pattern, GetPtr(counter)));
    }
    return MakeOrQuery(std::move(alternatives));
}

std::optional<std::string> FindUnindexablePattern(const NMatcher::TLineMatcher& matcher, int maxTrigramCount)
{
    for (const auto& pattern : matcher.GetIncludePatterns()) {
        TTrigramCounter counter(maxTrigramCount);
        auto query = AnalyzeRegex(*pattern, GetPtr(counter));
        if (std::holds_alternative<TAllQuery>(query.Node) && !counter.IsExceeded()) {
            return pattern->pattern();
        }
    }
    return std::nullopt;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

void AddAbsentTrigrams(const TTrigramQuery& query, TNonNullPtr<THashMap<TTrigram, int>> positions)
{
    auto addChildren = [&] (const std::vector<TTrigramQuery>& children) {
        for (const auto& child : children) {
            AddAbsentTrigrams(child, positions);
        }
    };
    Visit(
        query.Node,
        [] (const TAllQuery&) { },
        [] (const TNoneQuery&) { },
        [&] (const TTrigramLeaf& leaf) {
            positions->emplace(leaf.Trigram, -1);
        },
        [&] (const TAndQuery<TTrigramLeaf>& andQuery) {
            addChildren(andQuery.Children);
        },
        [&] (const TOrQuery<TTrigramLeaf>& orQuery) {
            addChildren(orQuery.Children);
        });
}

TBoundQuery BindToPositions(
    const TTrigramQuery& query,
    const THashMap<TTrigram, int>& positions,
    int indexedTrigramCount)
{
    auto bindChildren = [&] (const std::vector<TTrigramQuery>& children) {
        std::vector<TBoundQuery> boundChildren;
        boundChildren.reserve(children.size());
        for (const auto& child : children) {
            boundChildren.push_back(BindToPositions(child, positions, indexedTrigramCount));
        }
        return boundChildren;
    };
    return Visit(
        query.Node,
        [] (const TAllQuery&) -> TBoundQuery {
            return {.Node = TAllQuery{}};
        },
        [] (const TNoneQuery&) -> TBoundQuery {
            return {.Node = TNoneQuery{}};
        },
        [&] (const TTrigramLeaf& leaf) -> TBoundQuery {
            auto position = GetOrCrash(positions, leaf.Trigram);
            if (position < 0) {
                return {.Node = TNoneQuery{}};
            }
            if (position >= indexedTrigramCount) {
                return {.Node = TAllQuery{}};
            }
            return {.Node = TPositionLeaf{.Position = position}};
        },
        [&] (const TAndQuery<TTrigramLeaf>& andQuery) {
            return MakeAndQuery(bindChildren(andQuery.Children));
        },
        [&] (const TOrQuery<TTrigramLeaf>& orQuery) {
            return MakeOrQuery(bindChildren(orQuery.Children));
        });
}

class TTrigramFilter
{
public:
    explicit TTrigramFilter(const THashMap<TTrigram, int>& positions)
        : SizeLog_(std::max<int>(MinSizeLog, std::bit_width(positions.size()) + BitsPerTrigramLog))
        , Words_(1ull << (SizeLog_ - WordSizeLog))
    {
        for (const auto& [trigram, position] : positions) {
            ui32 bitIndex = ComputeBitIndex(trigram);
            Words_[bitIndex >> WordSizeLog] |= 1ull << (bitIndex & WordMask);
        }
    }

    bool MayContain(TTrigram trigram) const
    {
        ui32 bitIndex = ComputeBitIndex(trigram);
        return Words_[bitIndex >> WordSizeLog] & (1ull << (bitIndex & WordMask));
    }

private:
    static constexpr int MinSizeLog = 12;
    static constexpr int BitsPerTrigramLog = 6;
    static constexpr int WordSizeLog = 6;
    static constexpr ui32 WordMask = (1u << WordSizeLog) - 1;
    static constexpr ui32 HashMultiplier = 0x9E3779B1;

    const int SizeLog_;
    std::vector<ui64> Words_;

    ui32 ComputeBitIndex(TTrigram trigram) const
    {
        return (trigram * HashMultiplier) >> (32 - SizeLog_);
    }
};

} // namespace

TBoundQuery BindQuery(
    const TTrigramQuery& query,
    TRange<TTrigram> chunkTrigrams,
    int indexedTrigramCount)
{
    THashMap<TTrigram, int> positions;
    AddAbsentTrigrams(query, GetPtr(positions));
    TTrigramFilter filter(positions);
    for (int position = 0; position < std::ssize(chunkTrigrams); ++position) {
        TTrigram trigram = chunkTrigrams[position];
        if (!filter.MayContain(trigram)) {
            continue;
        }
        if (auto it = positions.find(trigram); it != positions.end()) {
            it->second = position;
        }
    }
    return BindToPositions(query, positions, indexedTrigramCount);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
