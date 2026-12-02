#pragma once

#include "public.h"

#include <yt/yt/core/actions/future.h>

namespace NYT::NDiskManager   {

////////////////////////////////////////////////////////////////////////////////

struct IDiskInfoProvider
    : public TRefCounted
{
    virtual const THashSet<std::string>& GetConfigDiskIds() const = 0;

    virtual bool IsDiskInScope(const TDiskInfo& diskInfo) const = 0;

    virtual TFuture<std::vector<TDiskInfo>> GetYTDiskInfos() = 0;

    virtual TFuture<void> UpdateDiskCache() = 0;

    virtual TFuture<void> RecoverDisk(const std::string& diskId) = 0;

    virtual TFuture<void> FailDisk(
        const TDiskInfo& diskInfo,
        const std::string& reason) = 0;

    virtual TFuture<bool> GetHotSwapEnabled() = 0;
};

DEFINE_REFCOUNTED_TYPE(IDiskInfoProvider)

////////////////////////////////////////////////////////////////////////////////

IDiskInfoProviderPtr CreateDiskInfoProvider(
    IDiskManagerProxyPtr diskManagerProxy,
    TDiskInfoProviderConfigPtr config,
    TDiskScopeConfigPtr diskScope = nullptr);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDiskManager
