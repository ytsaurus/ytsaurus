#include <yt/yt/server/node/cluster_node/config.h>

#include <yt/yt/server/node/exec_node/bootstrap.h>
#include <yt/yt/server/node/exec_node/gpu_manager.h>

#include <yt/yt/library/gpu/gpu_info_provider.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/finally.h>

#include <gmock/gmock.h>

namespace NYT::NExecNode {

using namespace NConcurrency;
using namespace NGpu;

////////////////////////////////////////////////////////////////////////////////

class TGpuManagerTestPeer
{
public:
    static TFuture<void> StartRdmaDiscovery(
        const TGpuManagerPtr& manager,
        const IGpuInfoProviderPtr& provider)
    {
        manager->GpuInfoProvider_.Store(provider);
        manager->FirstRdmaPollFinished_ = manager->RdmaDeviceInfoUpdateExecutor_->StartAndGetFirstExecutedEvent();
        return manager->FirstRdmaPollFinished_;
    }
};

namespace {

using ::testing::ElementsAre;

class TMockGpuInfoProvider
    : public IGpuInfoProvider
{
public:
    MOCK_METHOD(std::vector<TGpuInfo>, GetGpuInfos, (TDuration), (const, override));
    MOCK_METHOD(std::vector<TRdmaDeviceInfo>, GetRdmaDeviceInfos, (TDuration), (const, override));
    MOCK_METHOD(void, ApplyNetworkServiceLevel, (const std::vector<std::string>&, TNetworkPriority, TDuration), (override));
    MOCK_METHOD(std::vector<std::string>, GetRequiredHostPaths, (), (const, override));
};

TEST(TGpuManagerTest, FirstRdmaPollContinuesAfterJobDeadline)
{
    const auto timeout = TDuration::Seconds(10);
    auto config = New<TGpuManagerDynamicConfig>();
    config->EnableNetworkServiceLevel = true;
    config->RdmaDeviceInfoUpdateTimeout = TDuration::Seconds(15);
    config->RdmaDeviceInfoUpdatePeriod = TDuration::Minutes(5);
    config->ApplyNetworkServiceLevelTimeout = TDuration::MilliSeconds(50);

    auto clusterBootstrap = NClusterNode::CreateNodeBootstrap(
        New<NClusterNode::TClusterNodeBootstrapConfig>(),
        /*configNode*/ nullptr,
        /*serviceLocator*/ nullptr);
    auto bootstrap = CreateBootstrap(clusterBootstrap.Get());
    auto manager = New<TGpuManager>(bootstrap.Get());
    manager->OnDynamicConfigChanged(/*oldConfig*/ nullptr, config);

    auto provider = New<TMockGpuInfoProvider>();
    auto discoveryStarted = NewPromise<void>();
    auto finishDiscovery = NewPromise<void>();
    auto cleanup = Finally([&] { finishDiscovery.TrySet(); });
    EXPECT_CALL(*provider, GetRdmaDeviceInfos(config->RdmaDeviceInfoUpdateTimeout))
        .WillOnce([discoveryStarted, finishDiscovery, timeout] (TDuration) {
            discoveryStarted.Set();
            WaitFor(finishDiscovery.ToFuture().WithTimeout(timeout))
                .ThrowOnError();
            return std::vector<TRdmaDeviceInfo>{{.DeviceId = "a"}};
        });
    EXPECT_CALL(*provider, ApplyNetworkServiceLevel(ElementsAre("a"), 0, config->ApplyNetworkServiceLevelTimeout));

    auto invoker = bootstrap->GetJobInvoker();
    auto discovery = BIND(&TGpuManagerTestPeer::StartRdmaDiscovery, manager, provider)
        .AsyncVia(invoker)
        .Run();
    auto applyNetworkPriority = BIND(&TGpuManager::ApplyNetworkPriority, manager)
        .AsyncVia(invoker);

    WaitFor(discoveryStarted.ToFuture().WithTimeout(timeout))
        .ThrowOnError();
    auto firstApply = BIND([manager, applyTimeout = config->ApplyNetworkServiceLevelTimeout] {
        auto start = TInstant::Now();
        manager->ApplyNetworkPriority(std::nullopt);
        EXPECT_GE(TInstant::Now() - start, applyTimeout);
    })
        .AsyncVia(invoker)
        .Run();
    WaitFor(firstApply.WithTimeout(timeout))
        .ThrowOnError();
    EXPECT_FALSE(discovery.IsSet());

    finishDiscovery.Set();
    WaitFor(discovery.WithTimeout(timeout))
        .ThrowOnError();
    WaitFor(applyNetworkPriority.Run(std::nullopt).WithTimeout(timeout))
        .ThrowOnError();
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
