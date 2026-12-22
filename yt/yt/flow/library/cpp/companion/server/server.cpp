#include "server.h"

#include "companion_service.h"
#include "config.h"
#include "monitoring.h"

#include "private.h"

#include <yt/yt/flow/library/cpp/misc/node_info.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/poller.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/rpc/server.h>

#include <util/system/info.h>

namespace NYT::NFlow::NCompanionServer {

using namespace NConcurrency;

constinit const auto Logger = CompanionServerLogger;

////////////////////////////////////////////////////////////////////////////////

TCompanionServer::TCompanionServer(
    NCompanion::TCompanionExecutionConfigPtr config,
    TPipeline pipeline,
    NProfiling::TSolomonRegistryPtr registry,
    size_t maxBatchRpcSize)
    : Config_(std::move(config))
    , Monitoring_(New<TCompanionMonitoring>(Config_, registry))
{
    ValidateCompanionRpcEndpoint(*Config_);
    ThreadPool_ = CreateThreadPool(
        (Config_->NodeInfo ? Config_->NodeInfo->GetCpuCount() : std::nullopt)
            .value_or(static_cast<int>(NSystemInfo::CachedNumberOfCpus())),
        "Companion");
    YT_VERIFY(maxBatchRpcSize > 0 && maxBatchRpcSize <= NCompanion::MaxCompanionBatchRpcSize);
    Context_ = CreateCompanionServerContext(Config_, ThreadPool_->GetInvoker());
    Context_->MaxBatchRpcSize = maxBatchRpcSize;
    auto busConfig = Config_->UnixDomainSocketPath
        ? NBus::NTcp::TBusServerConfig::CreateUds(*Config_->UnixDomainSocketPath)
        : NBus::NTcp::TBusServerConfig::CreateTcp(Config_->Port);
    RpcServer_ = NRpc::NBus::CreateBusServer(NBus::NTcp::CreateBusServer(std::move(busConfig)));
    RpcServer_->RegisterService(CreateCompanionService(
        std::move(pipeline),
        Context_,
        std::move(registry)));
}

void TCompanionServer::Start()
{
    YT_TLOG_INFO("Starting companion server")
        .With("Port", Config_->Port)
        .With("UnixDomainSocketPath", Config_->UnixDomainSocketPath);
    RpcServer_->Start();
    Monitoring_->Start();
}

void TCompanionServer::Stop()
{
    YT_TLOG_INFO("Stopping companion server");
    // NB: Stop is called from the plain main thread at shutdown, not from a fiber.
    RpcServer_->Stop().BlockingGet().ThrowOnError();
    ThreadPool_->Shutdown();
    // User code on the pool may hold the HTTP clients; the pool goes first.
    Context_->HttpPoller->Shutdown();
    Monitoring_->Stop();
}

const TCompanionMonitoringPtr& TCompanionServer::GetMonitoring() const
{
    return Monitoring_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
