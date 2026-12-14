#pragma once

#include "search.h"

#include <string>
#include <vector>

namespace NYT::NTrigrep {

////////////////////////////////////////////////////////////////////////////////

struct TQuery
{
    //! Any include pattern admits a line. Empty includes admit all. Any exclude pattern rejects it.
    std::vector<std::string> IncludePatterns;
    std::vector<std::string> ExcludePatterns;

    //! Both lists use RE2 unless Literal is set.
    bool Literal = false;

    bool IgnoreCase = false;
};

////////////////////////////////////////////////////////////////////////////////

//! Immutable. Can create independent sessions concurrently.
struct ICompiledQuery
    : public virtual TRefCounted
{
    virtual ISearchSessionPtr CreateSession(const TSearchOptions& options) const = 0;
};

DEFINE_REFCOUNTED_TYPE(ICompiledQuery)

struct TCompileQueryOptions
{
    int MaxIndexTrigramCount = DefaultMaxIndexTrigramCount;
};

ICompiledQueryPtr CompileQuery(const TQuery& query, const TCompileQueryOptions& options = {});

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep
