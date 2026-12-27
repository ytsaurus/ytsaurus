#include "throttler_host.h"

#include "private.h"

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/adaptive/controller.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/config.h>
#include <yt/yt/flow/library/cpp/distributed_throttler/server.h>

#include <mutex>

namespace NYT::NFlow::NController {

using namespace NDistributedThrottler;

////////////////////////////////////////////////////////////////////////////////

namespace {

TDistributedThrottlerServiceConfigPtr BuildServiceConfig(
    const TDynamicPipelineSpecPtr& dynamicSpec,
    THashMap<NDistributedThrottler::TThrottlerId, TDynamicThrottlerSpecPtr>* adaptiveSpecs)
{
    auto config = New<TDistributedThrottlerServiceConfig>();
    for (const auto& [name, throttlerSpec] : dynamicSpec->Throttlers) {
        if (throttlerSpec->Mode == EThrottlerMode::Adaptive) {
            adaptiveSpecs->emplace(name.Underlying(), throttlerSpec);
            continue;
        }
        auto bucketConfig = New<TDistributedThrottlerBucketConfig>();
        bucketConfig->Throttler = throttlerSpec->BuildThroughputConfig();
        bucketConfig->ClassWeights = throttlerSpec->BuildClassWeights();
        bucketConfig->MaxGrantAmount = throttlerSpec->MaxGrantAmount;
        // The config is assembled field by field, so its registered
        // postprocessor — which deserialization would have run — has to be
        // invoked explicitly for the class invariants to hold here too.
        bucketConfig->Postprocess();
        config->Throttlers.emplace(name.Underlying(), std::move(bucketConfig));
    }
    return config;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TThrottlerHost
    : public IThrottlerHost
{
public:
    TThrottlerHost(
        IInvokerPtr invoker,
        NLogging::TLogger logger,
        NProfiling::TProfiler profiler)
        : AdaptiveController_(New<TAdaptiveThrottlerController>(invoker, profiler.WithPrefix("/adaptive")))
        , Service_(CreateDistributedThrottlerServiceWithAdaptiveController(
            New<TDistributedThrottlerServiceConfig>(),
            std::move(invoker),
            std::move(logger),
            std::move(profiler),
            AdaptiveController_))
    { }

    void Reconfigure(const TDynamicPipelineSpecPtr& dynamicSpec) override
    {
        THashMap<NDistributedThrottler::TThrottlerId, TDynamicThrottlerSpecPtr> adaptiveSpecs;
        auto config = BuildServiceConfig(dynamicSpec, &adaptiveSpecs);
        std::lock_guard guard(Mutex_);
        AdaptiveController_->Reconfigure(adaptiveSpecs);
        Service_->Reconfigure(std::move(config));
    }

    NRpc::IServicePtr GetRpcService() override
    {
        return Service_->GetRpcService();
    }

private:
    const TAdaptiveThrottlerControllerPtr AdaptiveController_;
    const IDistributedThrottlerServicePtr Service_;

    std::mutex Mutex_;
};

////////////////////////////////////////////////////////////////////////////////

IThrottlerHostPtr CreateThrottlerHost(
    IInvokerPtr invoker,
    NYPath::TRichYPath pipelinePath)
{
    return New<TThrottlerHost>(
        std::move(invoker),
        ControllerLogger(),
        ControllerProfiler()
            .WithDefaultDisabled()
            .WithRequiredTag("pipeline_path", pipelinePath.GetPath())
            .WithRequiredTag("pipeline_cluster", *pipelinePath.GetCluster())
            .WithPrefix("/distributed_throttler"));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
