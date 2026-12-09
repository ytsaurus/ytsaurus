#pragma once

#include "public.h"

#include <yt/yt/client/api/public.h>

#include <yt/yt/core/ypath/public.h>

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

// Implements an adaptive row-count limit for paginated SelectRows calls.
// Starts at SelectMinLimit, multiplies by SelectLimitMultiplier on each call,
// and caps at SelectMaxLimit. Used to amortize per-request overhead when
// iterating over large ranges in a loop.
class TSelectLimiter
{
public:
    explicit TSelectLimiter(TDynamicTableRequestSpecPtr spec);

    i64 Get();

private:
    TDynamicTableRequestSpecPtr Spec_;
    i64 Current_;
};

////////////////////////////////////////////////////////////////////////////////

//! Bounds a page by total stored data size.
class TDataSizeLimiter
{
public:
    explicit TDataSizeLimiter(i64 budget);

    // Allows a single oversized row to make progress.
    bool TryAdd(i64 size);

    void Reset();

private:
    const i64 Budget_;

    i64 PageBytes_ = 0;
    bool PageEmpty_ = true;
};

////////////////////////////////////////////////////////////////////////////////

std::string MakeSelectQuery(
    const NYPath::TYPath& path,
    TStringBuf projection,
    const std::vector<std::string>& conditions,
    std::optional<i64> limit);

//! Checks whether the table at |path| has the optional data_size column.
bool IsDataSizeColumnPresent(const NApi::IClientPtr& client, const NYPath::TYPath& path);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
