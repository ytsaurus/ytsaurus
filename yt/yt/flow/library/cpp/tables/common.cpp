#include "common.h"

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <util/string/join.h>

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

TSelectLimiter::TSelectLimiter(TDynamicTableRequestSpecPtr spec)
    : Spec_(spec)
    , Current_(std::min<i64>(Spec_->SelectMinLimit, Spec_->SelectMaxLimit))
{ }

i64 TSelectLimiter::Get()
{
    auto value = Current_;
    const i64 maxLimit = Spec_->SelectMaxLimit;
    // Compare before multiplying: a large multiplier would overflow i64.
    Current_ = Current_ > maxLimit / Spec_->SelectLimitMultiplier
        ? maxLimit
        : std::min(Current_ * Spec_->SelectLimitMultiplier, maxLimit);
    return value;
}

////////////////////////////////////////////////////////////////////////////////

TDataSizeLimiter::TDataSizeLimiter(i64 budget)
    : Budget_(budget)
{ }

bool TDataSizeLimiter::TryAdd(i64 size)
{
    if (!PageEmpty_ && size > Budget_ - PageBytes_) {
        return false;
    }
    PageBytes_ += size;
    PageEmpty_ = false;
    return true;
}

void TDataSizeLimiter::Reset()
{
    PageBytes_ = 0;
    PageEmpty_ = true;
}

////////////////////////////////////////////////////////////////////////////////

std::string MakeSelectQuery(
    const NYPath::TYPath& path,
    TStringBuf projection,
    const std::vector<std::string>& conditions,
    std::optional<i64> limit)
{
    return Format("%v from [%v]%v%v",
        projection,
        path,
        conditions.empty() ? "" : std::string(" where ") + JoinSeq(" and ", conditions),
        limit ? std::string(Format(" limit %v", *limit)) : std::string());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
