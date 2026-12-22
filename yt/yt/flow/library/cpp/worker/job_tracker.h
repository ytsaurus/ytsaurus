#pragma once

#include "public.h"

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/flow/library/cpp/common/public.h>
#include <yt/yt/flow/library/cpp/common/traverse.h>

#include <yt/yt/client/api/public.h>
#include <yt/yt/client/cache/cache.h>
#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/actions/callback.h>
#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/http/public.h>

#include <yt/yt/flow/library/cpp/file_storage/public.h>
#include <yt/yt/flow/library/cpp/status_profiler/public.h>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

struct TJobTrackerContext
    : public TRefCounted
{
    TStateCacheConfigPtr StateCacheConfig;
    TNodeInfoPtr WorkerNodeInfo;
    NClient::NCache::IClientsCachePtr ClientsCache;
    NYPath::TRichYPath PipelinePath;
    IInvokerPtr ControlInvoker;
    IInvokerPtr InputBufferPoolInvoker;
    IMessageDistributorPtr MessageDistributor;
    IInputManagerPtr InputManager;
    IPipelineAuthenticatorPtr PipelineAuthenticator;
    TStreamSpecStoragePtr StreamSpecStorage;
    IJobDirectoryPtr JobDirectory;
    //! Groups this worker belongs to; select the per-group buffer pool overrides.
    std::vector<TWorkerGroupId> WorkerGroups;
    THashMap<std::string, ssize_t> Capabilities;
    NObjectClient::TCellTag ClockClusterTag;
    NYT::NHttp::IClientPtr HttpClient;
    NYT::NHttp::IClientPtr HttpsClient;
    NYT::NConcurrency::IPollerPtr Poller;
    IStatusProfilerPtr StatusProfiler;
    NFileStorage::IFileStoragePtr FileStorage;

    NRpc::IChannelPtr ControllerChannel;
    NDistributedThrottler::IWorkerThrottlerFactoryPtr ThrottlerFactory;

    NApi::IClientPtr GetClient() const;
};

DEFINE_REFCOUNTED_TYPE(TJobTrackerContext);

////////////////////////////////////////////////////////////////////////////////

struct IJobTracker
    : public TRefCounted
{
    //! Stops all jobs with |error| but keeps their runtime records, so their statuses keep
    //! reporting the failure to the controller until the jobs are removed from the layout.
    virtual void CancelAllJobs(TError error) = 0;

    virtual TFuture<std::vector<TWorkerJobStatusPtr>> GetStatuses(const TProtobufArenaPtr& arena = nullptr) = 0;

    virtual void FillRuntimeStatus(const TWorkerStatusPtr& status) = 0;

    virtual TLineageRatios GetLineageRatios(TInstant now) = 0;

    virtual void Reconfigure(
        TExecutionSpecPtr executionSpec,
        const THashMap<TJobId, TDynamicPartitionSpecPtr>& dynamicComputationPartitionSpecs,
        const THashMap<TResourceInstanceId, TResourceInstanceDynamicSpecPtr>& resourceDynamicSpecs) = 0;

    virtual void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo) = 0;

    /*!
     *  \note Thread affinity: any
     */
    virtual NYTree::IYPathServicePtr CreateOrchidService() = 0;
};

DEFINE_REFCOUNTED_TYPE(IJobTracker);

////////////////////////////////////////////////////////////////////////////////

IJobTrackerPtr CreateJobTracker(TJobTrackerContextPtr context);

////////////////////////////////////////////////////////////////////////////////

TInputProgress BuildWindowInputProgress(
    const THashSet<TStreamId>& inputIds,
    const TInputProgress& progress,
    EPartitionState state,
    i64 epoch);

//! Computes the size of the job thread pool from the dynamic spec and node info.
int GetJobThreadPoolSize(const TDynamicPipelineSpecPtr& dynamicSpec, const TNodeInfoPtr& nodeInfo);

//! How long a job may stay without any input before its rate counters count as steady anyway.
constexpr TDuration IdleMetricsSteadyDelay = TDuration::Minutes(1);

//! Whether the rate counters of a job of age |jobAge| describe steady-state work: once its first
//! iteration with input has completed, or once it has stayed without any input for
//! #IdleMetricsSteadyDelay.
bool ShouldMarkPerformanceCountersSteady(i64 nonEmptyIterations, i64 inputMessages, TDuration jobAge);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
