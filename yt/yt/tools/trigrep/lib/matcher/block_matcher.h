#pragma once

#include "line_matcher.h"
#include "private.h"

#include <library/cpp/yt/memory/intrusive_ptr.h>
#include <library/cpp/yt/memory/non_null_ptr.h>

#include <library/cpp/yt/misc/enum.h>

#include <util/generic/size_literals.h>
#include <util/generic/strbuf.h>

#include <string>
#include <vector>

namespace NYT::NTrigrep::NMatcher {

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EBlockMatcherMode,
    (All)
    (Literals)
    (Atoms)
    (Lines)
);

struct TLineRange
{
    i32 Begin = 0;
    i32 End = 0;

    bool operator==(const TLineRange& other) const = default;
};

struct TBlockMatcherOptions
{
    bool UseAvx2 = true;
    i64 MinLearningSampleSize = 64_KB;
};

//! Finds the lines of a decoded log block that the request's patterns match.
//! Running RE2 on every line is slow, so this searches the whole block for strings
//! the patterns require and runs RE2 only on the rare candidate lines.
//! It accepts the lines TLineMatcher::Matches accepts, with one deviation from RE2:
//! a case-insensitive k or s, even one spelled as U+212A (Kelvin sign) or U+017F (long s),
//! does not match these two runes, which RE2 folds to them, so a line holding one may be missed.
struct IBlockMatcher
    : public virtual TRefCounted
{
    virtual const TLineMatcher& GetLineMatcher() const = 0;
    virtual EBlockMatcherMode GetMode() const = 0;
    virtual const std::vector<std::string>& GetNeedles() const = 0;
    virtual bool UsesTeddy() const = 0;
    virtual bool ConfirmsCandidates() const = 0;
    virtual bool HasLearnedPlan() const = 0;

    virtual void FindMatchingLines(TStringBuf text, TNonNullPtr<std::vector<TLineRange>> lines) const = 0;

    i64 FindMatchingLinesUntil(
        TStringBuf lines,
        i64 minMatchCount,
        TNonNullPtr<std::vector<TLineRange>> matches) const;
};

DEFINE_REFCOUNTED_TYPE(IBlockMatcher)

////////////////////////////////////////////////////////////////////////////////

IBlockMatcherPtr CreateBlockMatcher(
    const TQuery& query,
    const TBlockMatcherOptions& options = {});

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NMatcher
