#pragma once

#include "public.h"

#include <yt/yt/core/bus/tcp/public.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/core/misc/memory_usage_tracker.h>

#include <memory>
#include <optional>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

NBus::NTcp::TBusClientConfigPtr CreateControllerChannelConfig(
    const std::string& address,
    const std::optional<std::string>& certificatePem,
    const NBus::NTcp::TBusConfigPtr& busClientConfig);

class TControllerChannelCache
    : public TRefCounted
{
public:
    TControllerChannelCache(
        TDuration idleChannelTtl,
        IInvokerPtr invoker,
        IMemoryUsageTrackerPtr memoryUsageTracker);
    ~TControllerChannelCache() override;

    NRpc::IChannelPtr GetChannel(
        const std::string& address,
        const std::optional<std::string>& certificatePem,
        const NBus::NTcp::TBusConfigPtr& busClientConfig,
        TDuration idleChannelTtl);

private:
    class TImpl;
    const std::unique_ptr<TImpl> Impl_;
};

DEFINE_REFCOUNTED_TYPE(TControllerChannelCache)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
