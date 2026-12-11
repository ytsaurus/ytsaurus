#include "block_matcher.h"

#include "regexp_depth.h"

#include <contrib/libs/re2/re2/prefilter.h>
#include <contrib/libs/re2/re2/re2.h>
#include <contrib/libs/re2/re2/regexp.h>

#include <library/cpp/yt/memory/new.h>

#include <library/cpp/yt/assert/assert.h>

#include <util/generic/size_literals.h>

#include <util/string/ascii.h>

#include <util/system/cpu_id.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstring>
#include <iterator>
#include <limits>
#include <mutex>
#include <numeric>
#include <optional>
#include <string_view>

#if defined(__x86_64__)
#include <immintrin.h>
#endif

namespace NYT::NTrigrep::NMatcher {

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr int MinAtomLength = 3;
constexpr int MaxNeedleCount = 8;
constexpr int MaxExactAtomCount = 64;
constexpr int TeddyWindow = 3;
constexpr int TeddyBucketCount = 8;
constexpr i64 LearningPrefixSize = 1_MB;
constexpr i64 SearchPieceSize = LearningPrefixSize;
constexpr int MaxPrefilterClassSize = 10;
constexpr re2::Rune KelvinSignRune = 0x212A;
constexpr re2::Rune LongSRune = 0x17F;

size_t FindLineEnd(std::string_view text, size_t position)
{
    const void* newline = ::memchr(text.data() + position, '\n', text.size() - position);
    return newline ? static_cast<const char*>(newline) - text.data() : text.size();
}

size_t FindLineBegin(std::string_view text, size_t position)
{
    const void* newline = ::memrchr(text.data(), '\n', position);
    return newline ? static_cast<const char*>(newline) - text.data() + 1 : 0;
}

bool EqualsLiteral(const char* text, const std::string& literal, bool caseless)
{
    for (int index = 0; index < std::ssize(literal); ++index) {
        char byte = text[index];
        if ((caseless ? AsciiToLower(byte) : byte) != literal[index]) {
            return false;
        }
    }
    return true;
}

size_t FindLiteralWithScalar(std::string_view text, size_t from, const std::string& literal, bool caseless)
{
    if (from >= text.size()) {
        return std::string_view::npos;
    }

    if (!caseless) {
        const void* found = ::memmem(text.data() + from, text.size() - from, literal.data(), literal.size());
        return found ? static_cast<const char*>(found) - text.data() : std::string_view::npos;
    }

    for (size_t position = from; position + literal.size() <= text.size(); ++position) {
        if (EqualsLiteral(text.data() + position, literal, true)) {
            return position;
        }
    }

    return std::string_view::npos;
}

struct TAnchors
{
    i64 First = 0;
    i64 Second = 0;
    i64 Third = 0;
};

TAnchors ChooseAnchors(const std::string& literal, const std::array<i64, 256>& counts)
{
    if (std::ssize(literal) < 2) {
        return {};
    }

    std::vector<i64> offsets(literal.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    std::ranges::stable_sort(offsets, {}, [&] (i64 offset) {
        return counts[static_cast<unsigned char>(literal[offset])];
    });

    return {
        .First = offsets[0],
        .Second = offsets[1],
        .Third = offsets[std::min<i64>(2, std::ssize(offsets) - 1)],
    };
}

#if defined(__x86_64__)

char ComputeAnchorFold(char byte)
{
    return IsAsciiAlpha(byte) ? 0x20 : 0;
}

template <bool Caseless>
__attribute__((target("avx2")))
size_t FindLiteralWithAvx2(std::string_view text, TNonNullPtr<size_t> position, const std::string& literal, const TAnchors& anchors)
{
    i64 length = std::ssize(literal);
    __m256i first = _mm256_set1_epi8(literal[anchors.First]);
    __m256i second = _mm256_set1_epi8(literal[anchors.Second]);
    __m256i third = _mm256_set1_epi8(literal[anchors.Third]);
    __m256i firstFold = _mm256_set1_epi8(ComputeAnchorFold(literal[anchors.First]));
    __m256i secondFold = _mm256_set1_epi8(ComputeAnchorFold(literal[anchors.Second]));
    __m256i thirdFold = _mm256_set1_epi8(ComputeAnchorFold(literal[anchors.Third]));
    const char* data = text.data();
    size_t current = *position;
    auto matchAnchor = [&] (size_t at, __m256i anchor, __m256i fold) __attribute__((target("avx2"))) {
        __m256i block = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + at));
        if constexpr (Caseless) {
            block = _mm256_or_si256(block, fold);
        }
        return _mm256_cmpeq_epi8(block, anchor);
    };
    auto matchBlock = [&] (size_t at) __attribute__((target("avx2"))) {
        __m256i matched = _mm256_and_si256(
            matchAnchor(at + anchors.First, first, firstFold),
            matchAnchor(at + anchors.Second, second, secondFold));
        return static_cast<ui32>(_mm256_movemask_epi8(_mm256_and_si256(matched, matchAnchor(at + anchors.Third, third, thirdFold))));
    };
    bool hasBlocks = std::ssize(text) >= length - 1 + 32;
    size_t limit = hasBlocks ? std::ssize(text) - (length - 1) - 32 : 0;
    while (hasBlocks && current <= limit) {
        ui64 mask = matchBlock(current);
        i64 step = 32;
        if (current + 32 <= limit) {
            mask |= static_cast<ui64>(matchBlock(current + 32)) << 32;
            step = 64;
        }
        for (; mask; mask &= mask - 1) {
            int bit = std::countr_zero(mask);
            if (EqualsLiteral(data + current + bit, literal, Caseless)) {
                return current + bit;
            }
        }
        current += step;
    }

    *position = current;
    return std::string_view::npos;
}

template <bool Caseless>
size_t FindLiteralWithSse2(std::string_view text, TNonNullPtr<size_t> position, const std::string& literal, const TAnchors& anchors)
{
    i64 length = std::ssize(literal);
    __m128i first = _mm_set1_epi8(literal[anchors.First]);
    __m128i second = _mm_set1_epi8(literal[anchors.Second]);
    __m128i firstFold = _mm_set1_epi8(ComputeAnchorFold(literal[anchors.First]));
    __m128i secondFold = _mm_set1_epi8(ComputeAnchorFold(literal[anchors.Second]));
    const char* data = text.data();
    size_t current = *position;
    auto matchAnchor = [&] (size_t at, __m128i expected, __m128i fold) {
        __m128i block = _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + at));
        if constexpr (Caseless) {
            block = _mm_or_si128(block, fold);
        }
        return _mm_cmpeq_epi8(block, expected);
    };
    for (; current + length - 1 + 16 <= text.size(); current += 16) {
        auto mask = static_cast<ui32>(_mm_movemask_epi8(_mm_and_si128(
            matchAnchor(current + anchors.First, first, firstFold),
            matchAnchor(current + anchors.Second, second, secondFold))));
        for (; mask; mask &= mask - 1) {
            int bit = std::countr_zero(mask);
            if (EqualsLiteral(data + current + bit, literal, Caseless)) {
                return current + bit;
            }
        }
    }

    *position = current;
    return std::string_view::npos;
}

#endif

template <bool Caseless>
size_t FindLiteral(
    std::string_view text,
    size_t from,
    const std::string& literal,
    [[maybe_unused]] const TAnchors& anchors,
    [[maybe_unused]] bool useAvx2)
{
    if (std::ssize(literal) < 2) {
        return FindLiteralWithScalar(text, from, literal, Caseless);
    }
    size_t position = from;
#if defined(__x86_64__)
    if (useAvx2) {
        if (size_t found = FindLiteralWithAvx2<Caseless>(text, &position, literal, anchors); found != std::string_view::npos) {
            return found;
        }
    }
    if (size_t found = FindLiteralWithSse2<Caseless>(text, &position, literal, anchors); found != std::string_view::npos) {
        return found;
    }
#endif
    return FindLiteralWithScalar(text, position, literal, Caseless);
}

std::array<i64, 256> FoldAsciiCase(std::array<i64, 256> counts)
{
    for (int byte = 'A'; byte <= 'Z'; ++byte) {
        counts[AsciiToLower(byte)] += counts[byte];
    }
    return counts;
}

bool FitsTeddy(const std::vector<std::string>& needles)
{
    return std::ranges::all_of(needles, [] (const std::string& needle) {
        return std::ssize(needle) >= TeddyWindow;
    });
}

bool CanUseTeddy(const std::vector<std::string>& needles)
{
    return std::ssize(needles) > 1 && FitsTeddy(needles);
}

struct TTeddyPlan
{
    std::array<std::array<ui8, 16>, TeddyWindow> Low{};
    std::array<std::array<ui8, 16>, TeddyWindow> High{};
    std::vector<i64> WindowOffsets;
    std::vector<std::vector<int>> Buckets;
    bool Caseless = false;
};

TTeddyPlan MakeTeddyPlan(const std::vector<std::string>& needles, bool caseless, const std::array<i64, 256>& counts)
{
    TTeddyPlan plan;
    plan.Caseless = caseless;
    auto addByte = [&] (int index, unsigned char byte, int bucket) {
        plan.Low[index][byte & 0xf] |= 1 << bucket;
        plan.High[index][byte >> 4] |= 1 << bucket;
    };
    for (const auto& needle : needles) {
        i64 bestOffset = 0;
        i64 bestCost = std::numeric_limits<i64>::max();
        for (i64 offset = 0; offset + TeddyWindow <= std::ssize(needle); ++offset) {
            i64 cost = 0;
            for (int index = 0; index < TeddyWindow; ++index) {
                auto byte = static_cast<unsigned char>(needle[offset + index]);
                cost += counts[byte];
            }
            if (cost < bestCost) {
                bestCost = cost;
                bestOffset = offset;
            }
        }
        plan.WindowOffsets.push_back(bestOffset);
    }
    std::vector<int> order(needles.size());
    std::iota(order.begin(), order.end(), 0);
    auto window = [&] (int needle) {
        return std::string_view(needles[needle]).substr(plan.WindowOffsets[needle], TeddyWindow);
    };
    std::ranges::stable_sort(order, [&] (int lhs, int rhs) {
        return window(lhs) < window(rhs);
    });
    int bucketCount = std::min<int>(TeddyBucketCount, std::ssize(needles));
    plan.Buckets.resize(bucketCount);
    for (int rank = 0; rank < std::ssize(order); ++rank) {
        int bucket = rank * bucketCount / std::ssize(order);
        int needle = order[rank];
        plan.Buckets[bucket].push_back(needle);
        for (int index = 0; index < TeddyWindow; ++index) {
            auto byte = static_cast<unsigned char>(window(needle)[index]);
            addByte(index, byte, bucket);
            if (caseless) {
                addByte(index, AsciiToUpper(byte), bucket);
            }
        }
    }

    return plan;
}

struct TSearchPlan
{
    std::vector<TAnchors> Anchors;
    std::optional<TTeddyPlan> Teddy;
};

size_t AddLine(std::string_view text, size_t position, TNonNullPtr<std::vector<TLineRange>> lines)
{
    size_t lineEnd = FindLineEnd(text, position);
    lines->push_back({static_cast<i32>(FindLineBegin(text, position)), static_cast<i32>(lineEnd)});
    return lineEnd + 1;
}

#if defined(__x86_64__)

size_t VerifyTeddyCandidate(
    std::string_view text,
    const std::vector<std::string>& needles,
    const TTeddyPlan& plan,
    size_t window,
    ui32 buckets,
    TNonNullPtr<std::vector<TLineRange>> lines)
{
    while (buckets) {
        int bucket = std::countr_zero(buckets);
        buckets &= buckets - 1;
        for (int index : plan.Buckets[bucket]) {
            auto offset = static_cast<size_t>(plan.WindowOffsets[index]);
            const auto& needle = needles[index];
            if (window < offset || window - offset + needle.size() > text.size()) {
                continue;
            }
            size_t start = window - offset;
            if (EqualsLiteral(text.data() + start, needle, plan.Caseless)) {
                return AddLine(text, start, lines);
            }
        }
    }
    return std::string_view::npos;
}

__attribute__((target("avx2")))
void FindLinesWithTeddy(
    std::string_view text,
    const std::vector<std::string>& needles,
    const TTeddyPlan& plan,
    TNonNullPtr<std::vector<TLineRange>> lines)
{
    std::array<__m256i, TeddyWindow> low;
    std::array<__m256i, TeddyWindow> high;
    for (int index = 0; index < TeddyWindow; ++index) {
        low[index] = _mm256_broadcastsi128_si256(_mm_loadu_si128(reinterpret_cast<const __m128i*>(plan.Low[index].data())));
        high[index] = _mm256_broadcastsi128_si256(_mm_loadu_si128(reinterpret_cast<const __m128i*>(plan.High[index].data())));
    }
    __m256i nibble = _mm256_set1_epi8(0x0f);
    __m256i zero = _mm256_setzero_si256();
    size_t position = 0;
    while (position + TeddyWindow - 1 + 32 <= text.size()) {
        __m256i matched = _mm256_set1_epi8(static_cast<char>(0xff));
        for (int index = 0; index < TeddyWindow; ++index) {
            __m256i block = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(text.data() + position + index));
            __m256i lowBits = _mm256_shuffle_epi8(low[index], _mm256_and_si256(block, nibble));
            __m256i highBits = _mm256_shuffle_epi8(high[index], _mm256_and_si256(_mm256_srli_epi16(block, 4), nibble));
            matched = _mm256_and_si256(matched, _mm256_and_si256(lowBits, highBits));
        }
        auto mask = ~static_cast<ui32>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(matched, zero)));
        size_t next = position + 32;
        if (mask) {
            alignas(32) std::array<ui8, 32> buckets;
            _mm256_store_si256(reinterpret_cast<__m256i*>(buckets.data()), matched);
            for (ui32 pending = mask; pending; pending &= pending - 1) {
                int bit = std::countr_zero(pending);
                size_t resume = VerifyTeddyCandidate(text, needles, plan, position + bit, buckets[bit], lines);
                if (resume != std::string_view::npos) {
                    next = resume;
                    break;
                }
            }
        }
        position = next;
    }
    ui32 allBuckets = (1u << plan.Buckets.size()) - 1;
    for (; position + TeddyWindow <= text.size(); ++position) {
        size_t resume = VerifyTeddyCandidate(text, needles, plan, position, allBuckets, lines);
        if (resume != std::string_view::npos) {
            position = resume - 1;
        }
    }
}

#else

void FindLinesWithTeddy(
    std::string_view,
    const std::vector<std::string>&,
    const TTeddyPlan&,
    TNonNullPtr<std::vector<TLineRange>>)
{
    YT_ABORT();
}

#endif

bool HaveAvx2()
{
#if defined(__x86_64__)
    return NX86::HaveAVX2();
#else
    return false;
#endif
}

std::optional<std::vector<std::string>> FindNecessaryAtoms(re2::Prefilter* prefilter, int depth = 0)
{
    if (depth > MaxExpansionDepth) {
        return std::nullopt;
    }

    switch (prefilter->op()) {
        case re2::Prefilter::ALL:
            return std::nullopt;
        case re2::Prefilter::NONE:
            return std::vector<std::string>();
        case re2::Prefilter::ATOM:
            if (prefilter->atom().find('\n') != std::string::npos) {
                return std::vector<std::string>();
            }
            if (std::ssize(prefilter->atom()) < MinAtomLength) {
                return std::nullopt;
            }
            return std::vector<std::string>{prefilter->atom()};
        case re2::Prefilter::OR: {
            std::vector<std::string> atoms;
            for (auto* sub : *prefilter->subs()) {
                auto subAtoms = FindNecessaryAtoms(sub, depth + 1);
                if (!subAtoms) {
                    return std::nullopt;
                }
                atoms.insert(atoms.end(), std::make_move_iterator(subAtoms->begin()), std::make_move_iterator(subAtoms->end()));
            }
            return atoms;
        }
        case re2::Prefilter::AND: {
            std::optional<std::vector<std::string>> best;
            auto rank = [] (const std::vector<std::string>& atoms) {
                i64 shortest = std::numeric_limits<i64>::max();
                for (const auto& atom : atoms) {
                    shortest = std::min<i64>(shortest, std::ssize(atom));
                }
                return std::pair(shortest, -std::ssize(atoms));
            };
            for (auto* sub : *prefilter->subs()) {
                auto subAtoms = FindNecessaryAtoms(sub, depth + 1);
                if (subAtoms && std::ssize(*subAtoms) <= MaxNeedleCount && (!best || rank(*subAtoms) > rank(*best))) {
                    best = std::move(subAtoms);
                }
            }
            return best;
        }
    }
    YT_ABORT();
}

std::vector<std::string> ConcatAll(const std::vector<std::string>& prefixes, const std::vector<std::string>& suffixes)
{
    std::vector<std::string> result;
    for (const auto& prefix : prefixes) {
        for (const auto& suffix : suffixes) {
            result.push_back(prefix + suffix);
        }
    }
    return result;
}

std::optional<std::vector<std::string>> ExpandFoldedRunes(const re2::Rune* runes, int count)
{
    std::vector<std::string> result{""};
    for (int index = 0; index < count; ++index) {
        re2::Rune rune = runes[index];
        re2::Rune lower = rune | 0x20;
        if (rune == '\n') {
            return std::nullopt;
        }
        std::vector<std::string> variants{std::string(1, static_cast<char>(rune))};
        if (lower >= 'a' && lower <= 'z') {
            variants = {std::string(1, static_cast<char>(lower)), std::string(1, static_cast<char>(lower & ~0x20))};
        }
        if (std::ssize(result) * std::ssize(variants) > MaxExactAtomCount) {
            return std::nullopt;
        }
        result = ConcatAll(result, variants);
    }
    return result;
}

using TExpander = std::optional<std::vector<std::string>> (*)(re2::Regexp* regexp);

std::optional<std::vector<std::string>> ExpandAlternate(re2::Regexp* regexp, TExpander expand)
{
    std::vector<std::string> result;
    for (int index = 0; index < regexp->nsub(); ++index) {
        auto strings = expand(regexp->sub()[index]);
        if (!strings || std::ssize(result) + std::ssize(*strings) > MaxExactAtomCount) {
            return std::nullopt;
        }
        result.insert(result.end(), std::make_move_iterator(strings->begin()), std::make_move_iterator(strings->end()));
    }
    return result;
}

std::optional<std::vector<std::string>> ExpandConcat(re2::Regexp* regexp, TExpander expand)
{
    std::vector<std::string> result{""};
    for (int index = 0; index < regexp->nsub(); ++index) {
        auto strings = expand(regexp->sub()[index]);
        if (!strings || std::ssize(result) * std::ssize(*strings) > MaxExactAtomCount) {
            return std::nullopt;
        }
        result = ConcatAll(result, *strings);
    }
    return result;
}

std::optional<std::vector<std::string>> ExpandEach(const std::vector<std::unique_ptr<re2::RE2>>& regexes, TExpander expand)
{
    std::vector<std::string> strings;
    for (const auto& regex : regexes) {
        auto expanded = expand(regex->Regexp());
        if (!expanded) {
            return std::nullopt;
        }
        strings.insert(strings.end(), std::make_move_iterator(expanded->begin()), std::make_move_iterator(expanded->end()));
    }

    std::ranges::sort(strings);
    strings.erase(std::ranges::unique(strings).begin(), strings.end());

    return strings;
}

std::optional<std::vector<std::string>> ExpandExact(re2::Regexp* regexp)
{
    if (regexp->parse_flags() & re2::Regexp::FoldCase) {
        if (regexp->op() == re2::kRegexpLiteral) {
            re2::Rune rune = regexp->rune();
            return ExpandFoldedRunes(&rune, 1);
        }
        if (regexp->op() == re2::kRegexpLiteralString) {
            return ExpandFoldedRunes(regexp->runes(), regexp->nrunes());
        }
    }
    switch (regexp->op()) {
        case re2::kRegexpEmptyMatch:
            return std::vector<std::string>{""};
        case re2::kRegexpLiteral:
            if (regexp->rune() == '\n') {
                return std::nullopt;
            }
            return std::vector<std::string>{std::string(1, static_cast<char>(regexp->rune()))};
        case re2::kRegexpLiteralString: {
            std::string text;
            for (int index = 0; index < regexp->nrunes(); ++index) {
                auto rune = regexp->runes()[index];
                if (rune == '\n') {
                    return std::nullopt;
                }
                text += static_cast<char>(rune);
            }
            return std::vector<std::string>{std::move(text)};
        }
        case re2::kRegexpCharClass: {
            std::vector<std::string> result;
            for (auto* range = regexp->cc()->begin(); range != regexp->cc()->end(); ++range) {
                if (range->hi >= 0x80 || range->hi - range->lo >= MaxExactAtomCount) {
                    return std::nullopt;
                }
                for (int rune = range->lo; rune <= range->hi; ++rune) {
                    if (rune != '\n') {
                        result.push_back(std::string(1, static_cast<char>(rune)));
                    }
                }
                if (std::ssize(result) > MaxExactAtomCount) {
                    return std::nullopt;
                }
            }
            return result;
        }
        case re2::kRegexpCapture:
            return ExpandExact(regexp->sub()[0]);
        case re2::kRegexpQuest: {
            auto strings = ExpandExact(regexp->sub()[0]);
            if (!strings) {
                return std::nullopt;
            }
            strings->push_back("");
            return strings;
        }
        case re2::kRegexpAlternate:
            return ExpandAlternate(regexp, ExpandExact);
        case re2::kRegexpConcat:
            return ExpandConcat(regexp, ExpandExact);
        default:
            return std::nullopt;
    }
}

std::optional<std::vector<std::string>> ExpandExactSet(const std::vector<std::unique_ptr<re2::RE2>>& regexes)
{
    auto strings = ExpandEach(regexes, ExpandExact);
    if (!strings || strings->empty() || std::ssize(*strings) > MaxExactAtomCount) {
        return std::nullopt;
    }
    return strings;
}

std::optional<char> LowerCaselessRune(re2::Rune rune, bool foldsCase)
{
    if (rune == '\n') {
        return std::nullopt;
    }
    auto byte = static_cast<char>(rune);
    if (IsAsciiAlpha(byte) && !foldsCase) {
        return std::nullopt;
    }
    return AsciiToLower(byte);
}

std::optional<char> LowerCaselessClass(re2::CharClass* charClass)
{
    if (charClass->empty()) {
        return std::nullopt;
    }
    if (charClass->size() == 1) {
        re2::Rune rune = charClass->begin()->lo;
        if (rune >= 0x80 || rune == '\n' || IsAsciiAlpha(static_cast<char>(rune))) {
            return std::nullopt;
        }
        return static_cast<char>(rune);
    }
    re2::Rune lower = charClass->begin()->lo | 0x20;
    if (lower < 'a' || lower > 'z' || !charClass->Contains(lower) || !charClass->Contains(lower & ~0x20)) {
        return std::nullopt;
    }
    bool hasFoldingRune = (lower == 'k' && charClass->Contains(KelvinSignRune)) || (lower == 's' && charClass->Contains(LongSRune));
    if (charClass->size() != 2 + hasFoldingRune) {
        return std::nullopt;
    }
    return static_cast<char>(lower);
}

std::optional<std::vector<std::string>> ExpandCaseless(re2::Regexp* regexp)
{
    bool foldsCase = regexp->parse_flags() & re2::Regexp::FoldCase;
    switch (regexp->op()) {
        case re2::kRegexpLiteral: {
            auto byte = LowerCaselessRune(regexp->rune(), foldsCase);
            if (!byte) {
                return std::nullopt;
            }
            return std::vector<std::string>{std::string(1, *byte)};
        }
        case re2::kRegexpLiteralString: {
            std::string text;
            for (int index = 0; index < regexp->nrunes(); ++index) {
                auto byte = LowerCaselessRune(regexp->runes()[index], foldsCase);
                if (!byte) {
                    return std::nullopt;
                }
                text += *byte;
            }
            return std::vector<std::string>{std::move(text)};
        }
        case re2::kRegexpCharClass: {
            auto byte = LowerCaselessClass(regexp->cc());
            if (!byte) {
                return std::nullopt;
            }
            return std::vector<std::string>{std::string(1, *byte)};
        }
        case re2::kRegexpCapture:
            return ExpandCaseless(regexp->sub()[0]);
        case re2::kRegexpAlternate:
            return ExpandAlternate(regexp, ExpandCaseless);
        case re2::kRegexpConcat:
            return ExpandConcat(regexp, ExpandCaseless);
        default:
            return std::nullopt;
    }
}

std::optional<std::vector<std::string>> ExpandCaselessSet(const std::vector<std::unique_ptr<re2::RE2>>& regexes)
{
    auto strings = ExpandEach(regexes, ExpandCaseless);
    bool usable = strings &&
        std::ssize(*strings) <= MaxNeedleCount &&
        std::ranges::all_of(*strings, [] (const std::string& string) { return std::ssize(string) >= MinAtomLength; });
    if (!usable) {
        return std::nullopt;
    }
    return strings;
}

bool IsNonAsciiRune(re2::Rune rune)
{
    return rune >= 0x80;
}

bool SpellsNonAsciiRune(re2::Regexp* root)
{
    std::vector<re2::Regexp*> stack{root};
    while (!stack.empty()) {
        auto* regexp = stack.back();
        stack.pop_back();
        switch (regexp->op()) {
            case re2::kRegexpLiteral:
                if (IsNonAsciiRune(regexp->rune())) {
                    return true;
                }
                break;
            case re2::kRegexpLiteralString:
                if (std::ranges::any_of(regexp->runes(), regexp->runes() + regexp->nrunes(), IsNonAsciiRune)) {
                    return true;
                }
                break;
            case re2::kRegexpCharClass: {
                auto* charClass = regexp->cc();
                bool holdsNonAscii = std::ranges::any_of(*charClass, [] (const re2::RuneRange& range) {
                    return IsNonAsciiRune(range.hi);
                });
                if (holdsNonAscii && charClass->size() <= MaxPrefilterClassSize && !LowerCaselessClass(charClass)) {
                    return true;
                }
                break;
            }
            default:
                break;
        }
        for (int index = 0; index < regexp->nsub(); ++index) {
            stack.push_back(regexp->sub()[index]);
        }
    }
    return false;
}

bool IsFixed(const re2::RE2& regex)
{
    return regex.options().literal();
}

bool IgnoresCase(const re2::RE2& regex)
{
    return !regex.options().case_sensitive();
}

std::optional<std::vector<std::string>> FindFixedLiterals(const std::vector<std::unique_ptr<re2::RE2>>& regexes)
{
    if (std::ssize(regexes) > MaxNeedleCount) {
        return std::nullopt;
    }

    std::vector<std::string> literals;
    for (const auto& regex : regexes) {
        const auto& pattern = regex->pattern();
        if (!IsFixed(*regex) || IgnoresCase(*regex) || pattern.empty() || pattern.find('\n') != std::string::npos) {
            return std::nullopt;
        }
        literals.push_back(pattern);
    }

    return literals;
}

std::optional<std::vector<std::string>> FindAtoms(const std::vector<std::unique_ptr<re2::RE2>>& regexes)
{
    std::vector<std::string> atoms;
    for (const auto& regex : regexes) {
        std::unique_ptr<re2::Prefilter> prefilter(re2::Prefilter::FromRE2(regex.get()));
        auto regexAtoms = prefilter ? FindNecessaryAtoms(prefilter.get()) : std::nullopt;
        if (!regexAtoms) {
            return std::nullopt;
        }
        atoms.insert(atoms.end(), std::make_move_iterator(regexAtoms->begin()), std::make_move_iterator(regexAtoms->end()));
    }
    std::ranges::sort(atoms);
    atoms.erase(std::ranges::unique(atoms).begin(), atoms.end());
    if (atoms.empty() || std::ssize(atoms) > MaxNeedleCount) {
        return std::nullopt;
    }
    return atoms;
}

struct TAnalysis
{
    EBlockMatcherMode Mode = EBlockMatcherMode::Lines;
    std::vector<std::string> Needles;
    bool AtomHitsMatch = false;
};

TAnalysis Analyze(const std::vector<std::unique_ptr<re2::RE2>>& regexes)
{
    if (regexes.empty()) {
        return {.Mode = EBlockMatcherMode::All};
    }

    if (auto literals = FindFixedLiterals(regexes)) {
        return {.Mode = EBlockMatcherMode::Literals, .Needles = std::move(*literals)};
    }

    bool needsLines = std::ranges::any_of(regexes, [] (const auto& regex) {
        return ExceedsMaxExpansionDepth(regex->Regexp()) || SpellsNonAsciiRune(regex->Regexp());
    });
    if (needsLines) {
        return {};
    }

    bool expandable = std::ranges::none_of(regexes, [] (const auto& regex) {
        return IgnoresCase(*regex);
    });
    if (expandable) {
        auto exact = ExpandExactSet(regexes);
        bool usable = exact &&
            std::ranges::none_of(*exact, [] (const std::string& string) { return string.empty(); }) &&
            (std::ssize(*exact) == 1 || FitsTeddy(*exact));
        if (usable) {
            return {.Mode = EBlockMatcherMode::Literals, .Needles = std::move(*exact)};
        }
    }

    if (auto caseless = ExpandCaselessSet(regexes)) {
        return {.Mode = EBlockMatcherMode::Atoms, .Needles = std::move(*caseless), .AtomHitsMatch = true};
    }

    if (auto atoms = FindAtoms(regexes)) {
        return {.Mode = EBlockMatcherMode::Atoms, .Needles = std::move(*atoms)};
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

class TBlockMatcher
    : public IBlockMatcher
{
public:
    TBlockMatcher(
        const TQuery& query,
        const TBlockMatcherOptions& options)
        : LineMatcher_(query)
        , UseAvx2_(options.UseAvx2 && HaveAvx2())
        , Analysis_(Analyze(LineMatcher_.GetIncludePatterns()))
        , UseTeddy_(UseAvx2_ && CanUseTeddy(Analysis_.Needles))
        , MinLearningSampleSize_(options.MinLearningSampleSize)
        , MaxLearningSampleSize_(std::max(options.MinLearningSampleSize, LearningPrefixSize))
        , BlindPlan_(MakeSearchPlan(std::array<i64, 256>{}))
    { }

    const TLineMatcher& GetLineMatcher() const final
    {
        return LineMatcher_;
    }

    EBlockMatcherMode GetMode() const final
    {
        return Analysis_.Mode;
    }

    const std::vector<std::string>& GetNeedles() const final
    {
        return Analysis_.Needles;
    }

    bool UsesTeddy() const final
    {
        return UseTeddy_;
    }

    bool ConfirmsCandidates() const final
    {
        return Analysis_.Mode == EBlockMatcherMode::Atoms && !Analysis_.AtomHitsMatch;
    }

    bool HasLearnedPlan() const final
    {
        return HasLearnedPlan_.load(std::memory_order::acquire);
    }

    void FindMatchingLines(TStringBuf text, TNonNullPtr<std::vector<TLineRange>> lines) const final
    {
        YT_VERIFY(std::ssize(text) <= std::numeric_limits<i32>::max());

        if (text.empty()) {
            return;
        }

        switch (Analysis_.Mode) {
            case EBlockMatcherMode::All:
            case EBlockMatcherMode::Lines:
                SearchLines(text, lines);
                return;
            case EBlockMatcherMode::Literals:
            case EBlockMatcherMode::Atoms: {
                const auto& plan = ChoosePlan(text);
                if (ConfirmsCandidates()) {
                    FindConfirmedLines(text, plan, lines);
                } else {
                    FindNeedleLines(text, plan, lines);
                }
                return;
            }
        }
    }

private:
    const TLineMatcher LineMatcher_;
    const bool UseAvx2_;
    const TAnalysis Analysis_;
    const bool UseTeddy_;
    const i64 MinLearningSampleSize_;
    const i64 MaxLearningSampleSize_;
    const TSearchPlan BlindPlan_;

    mutable std::mutex SampleLock_;
    mutable std::array<i64, 256> SampleCounts_{};
    mutable i64 SampleSize_ = 0;
    mutable TSearchPlan LearnedPlan_;
    mutable std::atomic<bool> HasLearnedPlan_ = false;

    TSearchPlan MakeSearchPlan(const std::array<i64, 256>& counts) const
    {
        TSearchPlan plan;
        if (Analysis_.Needles.empty()) {
            return plan;
        }

        bool caseless = Analysis_.Mode == EBlockMatcherMode::Atoms;
        auto anchorCounts = caseless ? FoldAsciiCase(counts) : counts;

        if (UseTeddy_) {
            plan.Teddy = MakeTeddyPlan(Analysis_.Needles, caseless, anchorCounts);
            return plan;
        }

        for (const auto& needle : Analysis_.Needles) {
            plan.Anchors.push_back(ChooseAnchors(needle, anchorCounts));
        }

        return plan;
    }

    const TSearchPlan& ChoosePlan(std::string_view text) const
    {
        if (HasLearnedPlan_.load(std::memory_order::acquire)) {
            return LearnedPlan_;
        }

        std::unique_lock guard(SampleLock_, std::try_to_lock);
        if (!guard.owns_lock()) {
            return BlindPlan_;
        }
        if (HasLearnedPlan_.load(std::memory_order::acquire)) {
            return LearnedPlan_;
        }

        i64 sampledSize = std::min<i64>(std::ssize(text), MaxLearningSampleSize_ - SampleSize_);
        for (unsigned char byte : text.substr(0, sampledSize)) {
            ++SampleCounts_[byte];
        }
        SampleSize_ += sampledSize;
        if (SampleSize_ < MinLearningSampleSize_) {
            return BlindPlan_;
        }

        LearnedPlan_ = MakeSearchPlan(SampleCounts_);
        HasLearnedPlan_.store(true, std::memory_order::release);
        return LearnedPlan_;
    }

    void SearchLines(std::string_view text, TNonNullPtr<std::vector<TLineRange>> lines) const
    {
        size_t begin = 0;
        while (begin < text.size()) {
            size_t end = FindLineEnd(text, begin);
            if (Analysis_.Mode == EBlockMatcherMode::All || LineMatcher_.Matches(TStringBuf(text.data() + begin, end - begin))) {
                lines->push_back({static_cast<i32>(begin), static_cast<i32>(end)});
            }
            begin = end + 1;
        }
    }

    void FindNeedleLines(std::string_view text, const TSearchPlan& plan, TNonNullPtr<std::vector<TLineRange>> lines) const
    {
        if (plan.Teddy) {
            FindLinesWithTeddy(text, Analysis_.Needles, *plan.Teddy, lines);
        } else {
            FindLinesWithAnchors(text, plan, lines);
        }
    }

    void FindLinesWithAnchors(std::string_view text, const TSearchPlan& plan, TNonNullPtr<std::vector<TLineRange>> lines) const
    {
        const auto& needles = Analysis_.Needles;
        bool caseless = Analysis_.Mode == EBlockMatcherMode::Atoms;
        auto find = [&] (int index, size_t from) {
            return caseless
                ? FindLiteral<true>(text, from, needles[index], plan.Anchors[index], UseAvx2_)
                : FindLiteral<false>(text, from, needles[index], plan.Anchors[index], UseAvx2_);
        };
        std::vector<size_t> next(needles.size());
        for (int index = 0; index < std::ssize(needles); ++index) {
            next[index] = find(index, 0);
        }
        while (true) {
            size_t start = *std::ranges::min_element(next);
            if (start == std::string_view::npos) {
                break;
            }
            size_t resume = AddLine(text, start, lines);
            for (int index = 0; index < std::ssize(needles); ++index) {
                if (next[index] != std::string_view::npos && next[index] < resume) {
                    next[index] = find(index, resume);
                }
            }
        }
    }

    void FindConfirmedLines(std::string_view text, const TSearchPlan& plan, TNonNullPtr<std::vector<TLineRange>> lines) const
    {
        std::vector<TLineRange> candidates;
        FindNeedleLines(text, plan, &candidates);
        for (const auto& candidate : candidates) {
            if (LineMatcher_.Matches(TStringBuf(text.data() + candidate.Begin, candidate.End - candidate.Begin))) {
                lines->push_back(candidate);
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

IBlockMatcherPtr CreateBlockMatcher(
    const TQuery& query,
    const TBlockMatcherOptions& options)
{
    return New<TBlockMatcher>(query, options);
}

////////////////////////////////////////////////////////////////////////////////

i64 IBlockMatcher::FindMatchingLinesUntil(
    TStringBuf lines,
    i64 minMatchCount,
    TNonNullPtr<std::vector<TLineRange>> matches) const
{
    YT_VERIFY(lines.empty() || lines.back() == '\n');
    YT_VERIFY(std::ssize(lines) <= std::numeric_limits<i32>::max());
    i64 begin = 0;
    while (begin < std::ssize(lines) && std::ssize(*matches) < minMatchCount) {
        i64 end = std::ssize(lines) - begin <= SearchPieceSize
            ? std::ssize(lines)
            : static_cast<i64>(lines.find('\n', begin + SearchPieceSize - 1)) + 1;
        auto firstMatch = std::ssize(*matches);
        FindMatchingLines(lines.substr(begin, end - begin), matches);
        for (auto index = firstMatch; index < std::ssize(*matches); ++index) {
            (*matches)[index].Begin += begin;
            (*matches)[index].End += begin;
        }
        begin = end;
    }

    return begin;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NMatcher
