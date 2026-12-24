#include "attribute_path.h"

#include "helpers.h"

#include <yt/yt/core/ypath/tokenizer.h>

#include <yt/yt/core/yson/tokenizer.h>

#include <library/cpp/yt/error/error.h>

namespace NYT::NOrm::NAttributes {

using namespace NYPath;

////////////////////////////////////////////////////////////////////////////////

namespace {

void SkipCommonTokens(TTokenizer& lhs, TTokenizer& rhs)
{
    while (lhs.Advance() != ETokenType::EndOfStream && rhs.Advance() != ETokenType::EndOfStream) {
        lhs.Expect(ETokenType::Slash);
        rhs.Expect(ETokenType::Slash);

        lhs.Advance();
        rhs.Advance();

        lhs.Expect(ETokenType::Literal);
        rhs.Expect(ETokenType::Literal);

        if (lhs.GetLiteralValue() != rhs.GetLiteralValue()) {
            return;
        }
    }
}

void SkipCommonTokensWithPattern(TTokenizer& patternTokenizer, TTokenizer& pathTokenizer)
{
    while (true) {
        patternTokenizer.Advance();
        pathTokenizer.Advance();
        if (patternTokenizer.GetType() == ETokenType::EndOfStream ||
            pathTokenizer.GetType() == ETokenType::EndOfStream)
        {
            break;
        }

        patternTokenizer.Expect(ETokenType::Slash);
        pathTokenizer.Expect(ETokenType::Slash);

        auto patternToken = patternTokenizer.Advance();
        if (patternToken != ETokenType::Literal && patternToken != ETokenType::Asterisk) {
            THROW_ERROR_EXCEPTION("Expected %Qlv or %Qlv in pattern attribute path but found %Qlv",
                ETokenType::Literal,
                ETokenType::Asterisk,
                patternToken);
        }

        pathTokenizer.Advance();
        pathTokenizer.Expect(ETokenType::Literal);

        if (patternToken == ETokenType::Literal &&
            patternTokenizer.GetLiteralValue() != pathTokenizer.GetLiteralValue())
        {
            break;
        }
    }
}

bool TryParseListIndex(TStringBuf token)
{
    [[maybe_unused]] int result = 0;
    return TryFromString(token, result);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool IsAttributePath(TStringBuf path)
{
    NYson::TTokenizer ysonTokenizer(path);
    ysonTokenizer.ParseNext();
    int maxAttributeDepth = 0;
    int attributeDepth = 0;
    while (true) {
        switch (ysonTokenizer.CurrentToken().GetType()) {
            case NYson::ETokenType::LeftAngle:
                ++attributeDepth;
                maxAttributeDepth = std::max(maxAttributeDepth, attributeDepth);
                break;
            case NYson::ETokenType::RightAngle:
                --attributeDepth;
                break;
            default:
                break;
        }

        if (attributeDepth == 0) {
            break;
        }

        if (!ysonTokenizer.ParseNext()) {
            return false;
        }
    }

    TTokenizerWithoutLiteralValues tokenizer(
        maxAttributeDepth == 0
        ? path
        : ysonTokenizer.GetCurrentSuffix());
    tokenizer.Advance();
    while (tokenizer.GetType() != ETokenType::EndOfStream) {
        if (tokenizer.GetType() != ETokenType::Slash) {
            return false;
        }
        tokenizer.Advance();
        // The "*" asterisk is a valid projection token in attribute paths.
        if (tokenizer.GetType() != ETokenType::Literal &&
            tokenizer.GetType() != ETokenType::Asterisk)
        {
            return false;
        }
        tokenizer.Advance();
    }
    return true;
}

bool IsSingleSegmentAttributePath(TYPathBuf path)
{
    if (path.empty()) {
        return false;
    }
    TTokenizerWithoutLiteralValues tokenizer(path);
    tokenizer.Advance();
    tokenizer.Expect(ETokenType::Slash);
    tokenizer.Advance();
    if (tokenizer.GetType() != ETokenType::Literal &&
        tokenizer.GetType() != ETokenType::Asterisk)
    {
        return false;
    }
    return tokenizer.Advance() == ETokenType::EndOfStream;
}

void ValidateAttributePath(TYPathBuf path)
{
    TTokenizerWithoutLiteralValues tokenizer(path);
    while (tokenizer.Advance() != ETokenType::EndOfStream) {
        tokenizer.Expect(ETokenType::Slash);
        tokenizer.Advance();
        // The "*" asterisk is a valid projection token in attribute paths.
        if (tokenizer.GetType() != ETokenType::Asterisk) {
            tokenizer.Expect(ETokenType::Literal);
        }
    }
}

bool AreAttributesRelated(TYPathBuf lhs, TYPathBuf rhs)
{
    TTokenizer lhsTokenizer(lhs);
    TTokenizer rhsTokenizer(rhs);
    SkipCommonTokens(lhsTokenizer, rhsTokenizer);
    return lhsTokenizer.GetType() == ETokenType::EndOfStream ||
        rhsTokenizer.GetType() == ETokenType::EndOfStream;
}

EAttributePathMatchResult MatchAttributePathToPattern(TYPathBuf pattern, TYPathBuf path)
{
    TTokenizer patternTokenizer(pattern);
    TTokenizer pathTokenizer(path);
    SkipCommonTokensWithPattern(patternTokenizer, pathTokenizer);
    if (patternTokenizer.GetType() == ETokenType::EndOfStream) {
        return pathTokenizer.GetType() == ETokenType::EndOfStream
            ? EAttributePathMatchResult::Full
            : EAttributePathMatchResult::PatternIsPrefix;
    }
    return pathTokenizer.GetType() == ETokenType::EndOfStream
        ? EAttributePathMatchResult::PathIsPrefix
        : EAttributePathMatchResult::None;
}

TSplitResult TryConsumePrefix(TYPathBuf pattern, TYPathBuf path)
{
    auto notFound = TSplitResult(std::nullopt, "");
    TTokenizerWithoutLiteralValues patternTokenizer(pattern);
    TTokenizerWithoutLiteralValues pathTokenizer(path);

    auto patternToken = patternTokenizer.Advance();
    auto pathToken = pathTokenizer.Advance();
    while (true) {
        // End of path.
        if (pathToken == ETokenType::EndOfStream) {
            auto prefix = patternTokenizer.GetPrefix();
            auto suffix = patternTokenizer.GetToken() + TYPath(patternTokenizer.GetSuffix());
            return TSplitResult(prefix, suffix);
        }
        // End of pattern.
        if (patternToken == ETokenType::EndOfStream) {
            return notFound;
        }

        // Asterisk
        if (patternToken == ETokenType::Asterisk && pathToken == ETokenType::Literal) {
            if (IsSpecialListKey(pathTokenizer.GetToken()) || TryParseListIndex(pathTokenizer.GetToken())) {
                patternToken = patternTokenizer.Advance();
                pathToken = pathTokenizer.Advance();
                continue;
            } else {
                return notFound;
            }
        }
        // Check if literals match.
        if (patternToken != pathToken) {
            return notFound;
        }
        if (patternToken == ETokenType::Literal) {
            if (patternTokenizer.GetToken() != pathTokenizer.GetToken()) {
                return notFound;
            }
        }

        patternToken = patternTokenizer.Advance();
        pathToken = pathTokenizer.Advance();
    }

    return notFound;
}

TSplitResult GetAttributePathRoot(TYPathBuf path, int length)
{
    int partsFound = 0;
    TTokenizerWithoutLiteralValues tokenizer(path);
    while (tokenizer.GetType() != ETokenType::EndOfStream) {
        auto prev = tokenizer.GetType();
        auto next = tokenizer.Advance();
        if (prev == ETokenType::Slash && next == ETokenType::Literal) {
            auto back = tokenizer.GetSuffix();
            tokenizer.Advance();
            partsFound += 1;
            if (partsFound == length) {
                return TSplitResult{tokenizer.GetPrefix(), back};
            }
        } else if (prev != ETokenType::StartOfStream && next != ETokenType::Literal) {
            break;
        }
    }
    return TSplitResult{std::nullopt, ""};
}

TIndexParseResult ParseListIndexFromPath(TTokenizer* tokenizer, int count)
{
    tokenizer->Advance();
    tokenizer->Expect(ETokenType::Slash);
    tokenizer->Advance();
    tokenizer->ExpectListIndex();
    auto index = ParseListIndex(tokenizer->GetToken(), count);
    index.EnsureIndexIsWithinBounds(count, tokenizer->GetPath());
    return index;
}

bool PathContainsAsterisk(TYPathBuf path)
{
    TTokenizerWithoutLiteralValues tokenizer(path);
    while (tokenizer.Advance() != ETokenType::EndOfStream) {
        if (tokenizer.GetType() == ETokenType::Asterisk) {
            return true;
        }
    }
    return false;
}

std::optional<std::pair<TYPathBuf, TYPathBuf>> TrySplitPatternByAsterisk(TYPathBuf path Y_LIFETIME_BOUND)
{
    TTokenizerWithoutLiteralValues tokenizer(path);
    while (tokenizer.GetType() != ETokenType::EndOfStream) {
        auto prev = tokenizer.GetType();
        auto prefix = tokenizer.GetPrefix();
        auto next = tokenizer.Advance();
        if (prev == ETokenType::Slash && next == ETokenType::Asterisk) {
            return std::pair(prefix, tokenizer.GetSuffix());
        }
    }
    return std::nullopt;
}

std::pair<TYPath, std::optional<TYPath>> SplitPatternByAsterisk(TYPathBuf path)
{
    if (auto split = TrySplitPatternByAsterisk(path)) {
        return {TYPath(split->first), TYPath(split->second)};
    }
    return {TYPath(path), std::nullopt};
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NOrm::NAttributes
