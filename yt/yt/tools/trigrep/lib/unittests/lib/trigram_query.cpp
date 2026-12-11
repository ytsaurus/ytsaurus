#include "trigram_query.h"

#include "random_text.h"

#include <yt/yt/tools/trigrep/lib/query.h>

#include <yt/yt/tools/trigrep/lib/index/helpers.h>

#include <library/cpp/yt/misc/variant.h>

#include <util/string/ascii.h>
#include <util/string/split.h>

#include <algorithm>
#include <unordered_set>
#include <utility>
#include <vector>

namespace NYT::NTrigrep::NTesting {

using namespace NTrigrep::NIndex;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr int RandomLineCount = 40;
constexpr int RandomTextSize = 200;

std::unordered_set<TTrigram> CollectTrigrams(TStringBuf line)
{
    std::unordered_set<TTrigram> trigrams;
    for (int index = 0; index + 3 <= std::ssize(line); ++index) {
        trigrams.insert(PackTrigram(line.data() + index));
    }
    return trigrams;
}

bool Evaluate(const TTrigramQuery& query, const std::unordered_set<TTrigram>& trigrams)
{
    auto evaluateChild = [&] (const TTrigramQuery& child) {
        return Evaluate(child, trigrams);
    };
    return Visit(
        query.Node,
        [] (const TAllQuery&) {
            return true;
        },
        [] (const TNoneQuery&) {
            return false;
        },
        [&] (const TTrigramLeaf& leaf) {
            return trigrams.contains(leaf.Trigram);
        },
        [&] (const TAndQuery<TTrigramLeaf>& andQuery) {
            return std::ranges::all_of(andQuery.Children, evaluateChild);
        },
        [&] (const TOrQuery<TTrigramLeaf>& orQuery) {
            return std::ranges::any_of(orQuery.Children, evaluateChild);
        });
}

std::vector<std::string> Split(TStringBuf text, char delimiter)
{
    std::vector<std::string> pieces;
    for (const auto& piece : StringSplitter(text).Split(delimiter)) {
        pieces.emplace_back(piece.Token());
    }
    return pieces;
}

std::vector<std::string> GetLiteralPieces(const TQuery& spec)
{
    if (spec.Literal) {
        return spec.IncludePatterns;
    }
    std::vector<std::string> pieces;
    for (const auto& pattern : spec.IncludePatterns) {
        for (const auto& piece : StringSplitter(pattern).SplitBySet("\\^$.|?*+()[]{}").SkipEmpty()) {
            pieces.emplace_back(piece.Token());
        }
    }
    return pieces;
}

std::string RespellCase(TStringBuf piece, TNonNullPtr<std::mt19937> random)
{
    std::string result;
    for (char symbol : piece) {
        auto lower = AsciiToLower(symbol);
        auto choice = (*random)() % 3;
        if (lower == 'k' && choice == 0) {
            result += "\xE2\x84\xAA";
        } else if (lower == 's' && choice == 0) {
            result += "\xC5\xBF";
        } else if (IsAsciiAlpha(symbol)) {
            result += choice == 1 ? AsciiToUpper(symbol) : lower;
        } else {
            result += symbol;
        }
    }
    return result;
}

std::string Plant(
    const std::string& line,
    const std::string& piece,
    TNonNullPtr<std::mt19937> random)
{
    auto position = (*random)() % (line.size() + 1);
    return line.substr(0, position) + piece + line.substr(position);
}

std::vector<std::string> MakeLines(const TQuery& spec, TNonNullPtr<std::mt19937> random)
{
    std::vector<std::string> randomLines;
    while (std::ssize(randomLines) < RandomLineCount) {
        auto split = Split(MakeRandomText(RandomTextSize, random), '\n');
        randomLines.insert(randomLines.end(), split.begin(), split.end());
    }
    randomLines.resize(RandomLineCount);

    auto pieces = GetLiteralPieces(spec);
    std::vector<std::string> lines;
    for (const auto& line : randomLines) {
        lines.push_back(line);
        if (pieces.empty()) {
            continue;
        }
        auto piece = PickPiece(pieces, random);
        if ((*random)() % 2) {
            piece = RespellCase(piece, random);
        }
        auto planted = Plant(line, piece, random);
        auto highByte = std::string(1, static_cast<char>(0x80 + (*random)() % 0x80));
        lines.push_back(Plant(planted, highByte, random));
        lines.push_back(std::move(planted));
    }
    return lines;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

std::optional<std::string> FindUnadmittedMatch(
    const NMatcher::TLineMatcher& matcher,
    const TTrigramQuery& query,
    const TQuery& spec,
    TNonNullPtr<std::mt19937> random,
    TNonNullPtr<TSoundnessStats> stats)
{
    for (const auto& line : MakeLines(spec, random)) {
        if (!matcher.Matches(line)) {
            continue;
        }
        ++stats->MatchCount;
        if (!std::holds_alternative<TAllQuery>(query.Node)) {
            ++stats->RestrictedMatchCount;
        }
        if (!Evaluate(query, CollectTrigrams(line))) {
            return line;
        }
    }
    return std::nullopt;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
