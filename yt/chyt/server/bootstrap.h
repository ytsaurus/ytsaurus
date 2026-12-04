#pragma once

#include "private.h"

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/library/monitoring/public.h>

#include <yt/yt/library/coredumper/public.h>

#include <yt/yt/library/profiling/solomon/exporter.h>

#include <yt/yt/core/bus/public.h>
#include <yt/yt/core/rpc/public.h>
#include <yt/yt/core/http/public.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

class TBootstrap
{
public:
    TBootstrap(
        TClickHouseServerBootstrapConfigPtr config,
        NYTree::INodePtr configNode);

    void Run();

    const IInvokerPtr& GetControlInvoker() const;

private:
    TClickHouseServerBootstrapConfigPtr Config_;
    const NYTree::INodePtr ConfigNode_;
    NApi::NNative::IConnectionPtr Connection_;
    THostPtr Host_;
    TDynamicConfigManagerPtr DynamicConfigManager_;
    IClickHouseServerPtr ClickHouseServer_;

    NConcurrency::TActionQueuePtr ControlQueue_;
    NConcurrency::IThreadPoolPtr RpcQueryServiceThreadPool_;

    NBus::IBusServerPtr BusServer_;
    NRpc::IServerPtr RpcServer_;
    NHttp::IServerPtr HttpServer_;
    NProfiling::TSolomonExporterPtr SolomonExporter_;
    NMonitoring::IMonitoringManagerPtr MonitoringManager_;
    NCoreDump::ICoreDumperPtr CoreDumper_;

    std::atomic<int> SigintCounter_ = {0};

    void DoRun();
    void InitializeConnection();

    void OnDynamicConfigChanged(
        const TClickHouseServerDynamicConfigPtr& oldConfig,
        const TClickHouseServerDynamicConfigPtr& newConfig);

    void HandleSigint();
    void HandleCrashSignal();
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
