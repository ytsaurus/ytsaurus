#pragma once

#include "public.h"

#include "pipeline.h"
#include "server_context.h"

#include <yt/yt/flow/library/cpp/companion/client/config.h>
#include <yt/yt/flow/library/cpp/companion/client/public.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/library/profiling/solomon/public.h>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

//! Owns the companion YT RPC server, its worker thread pool and the process-wide
//! #TCompanionServerContext (HTTP poller and clients).
class TCompanionServer
    : public TRefCounted
{
public:
    //! |registry| defaults to the process-wide sensor registry.
    TCompanionServer(
        NCompanion::TCompanionExecutionConfigPtr config,
        TPipeline pipeline,
        NProfiling::TSolomonRegistryPtr registry = nullptr,
        size_t maxBatchRpcSize = NCompanion::MaxCompanionBatchRpcSize);

    void Start();
    void Stop();

    //! Returns the applied native processing pool size.
    int GetProcessingThreadCount() const;

    //! Monitoring server; inert when disabled.
    const TCompanionMonitoringPtr& GetMonitoring() const;

private:
    const NCompanion::TCompanionExecutionConfigPtr Config_;
    const TCompanionMonitoringPtr Monitoring_;
    NConcurrency::IThreadPoolPtr ThreadPool_;
    TCompanionServerContextPtr Context_;
    NRpc::IServerPtr RpcServer_;
    NRpc::IServicePtr Service_;
};

DEFINE_REFCOUNTED_TYPE(TCompanionServer);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
