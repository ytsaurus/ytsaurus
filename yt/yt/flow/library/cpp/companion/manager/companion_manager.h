#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/resources/resource_base.h>
#include <yt/yt/flow/library/cpp/status_profiler/public.h>

#include <yt/yt/core/concurrency/public.h>
#include <yt/yt/core/misc/config.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <util/folder/fwd.h>

#include <memory>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

//! YSON-serializable parameters for the companion manager.
struct TCompanionManagerParameters
    : public NYTree::TYsonStruct
{
    //! Timeout for a single control request.
    TDuration Timeout;

    //! Timeout for a single ProcessBatch attempt.
    TDuration ProcessBatchTimeout;

    ECompanionTransport Transport = ECompanionTransport::Grpc;

    //! Selects a Unix domain socket instead of TCP when Transport is YT RPC.
    bool UseUnixDomainSocket = true;

    //! Exponential backoff options used when retrying failed companion requests.
    TExponentialBackoffOptions Backoff;

    //! Description of the companion executable and its arguments.
    TCompanionEntrypointPtr Entrypoint;

    //! Exponential backoff options used while waiting for the companion to become ready after startup.
    TExponentialBackoffOptions InitBackoff;

    //! Interval between periodic health-check pings to the companion process.
    TDuration HealthCheckInterval;

    //! Window after spawning a companion incarnation during which health check failures
    //! do not restart the process, as long as it is alive and has not passed its first health check.
    TDuration StartupGracePeriod;

    //! Interval between periodic metrics collection from the companion process.
    TDuration MetricsCollectionInterval;

    //! Interval between reconcile passes removing companion jobs whose
    //! computation no longer exists in this worker process.
    TDuration JobReconciliationPeriod;

    //! Delay before restarting the companion process after a failure.
    TDuration RestartDelay;

    REGISTER_YSON_STRUCT(TCompanionManagerParameters);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCompanionManagerParameters);

////////////////////////////////////////////////////////////////////////////////

//! Resource that launches and supervises a companion process described by a
//! language-agnostic entrypoint and exposes an RPC client to it.
class TCompanionManager
    : public TResourceBase
{
public:
    YT_FLOW_EXTEND_PARAMETERS(TCompanionManagerParameters);

    TCompanionManager(TResourceContextPtr context, TDynamicResourceContextPtr dynamicContext);

    ~TCompanionManager() override;

    //! Creates a new companion RPC client reporting to |statusProfiler| and |profiler|.
    ICompanionClientPtr CreateCompanionClient(
        IStatusProfilerPtr statusProfiler,
        NProfiling::TProfiler profiler);

    //! Starts the companion process. Later calls reuse a pending or successful startup and retry a failed one.
    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>& dependencies) override;

    //! Returns the session of the most recently spawned companion process.
    //! Available after #Load() is called.
    std::string GetSessionId() const;

    //! Fired on the manager's invoker with the session of a companion process once it exits.
    //! Subscribers must not throw. Available after #Load() is called.
    DECLARE_SIGNAL(void(const std::string& sessionId), SessionFinished);

    //! Records that |jobId|'s computation exists in this worker process.
    /*!
     *  Must be called strictly before the job's first registration is sent to
     *  the companion: the reconcile pass treats a companion job absent from
     *  the live set as garbage. |client| must be the job's own client, since
     *  a channel reaches exactly one companion process.
     */
    void RegisterLiveJob(const TJobId& jobId, ICompanionClientPtr client);

    //! Forgets a live job and sends one prompt best-effort removal; a lost
    //! one is repaired by the reconcile pass.
    /*!
     *  Never blocks and never throws: it is called from a destructor.
     *  |client| identifies the caller: a stale destructor whose job id was
     *  re-registered by a newer computation incarnation is a no-op.
     */
    void UnregisterLiveJob(const TJobId& jobId, const ICompanionClientPtr& client);

    //! Authorizes callbacks from one ProcessBatch attempt of a live job.
    TCompanionThrottlerAttempt OpenThrottlerAttempt(
        const TJobId& jobId,
        const ICompanionClientPtr& client,
        const NDistributedThrottler::IJobThrottlerFactoryPtr& factory,
        TInstant deadline);

    static TCompanionProxy CreateLoadedCompanionProxy(int port);

protected:
    //! Creates the process manager responsible for spawning and supervising the companion.
    virtual TProcessManagerBasePtr CreateProcessManager();

    //! Asks each companion process what jobs it holds and removes those whose
    //! computation no longer exists in this worker process.
    void ReconcileJobs();

    const std::shared_ptr<TTempDir> SocketDirectory_;

    //! Companion config with its RPC endpoint, monitoring port, cluster URL and pipeline path.
    const TCompanionExecutionConfigPtr CompanionConfig_;

    //! Full local address (host:port) used to connect to the companion process.
    const std::string CompanionAddress_;

    //! RPC client used to send requests to the companion process.
    ICompanionClientPtr CompanionClient_;

    //! Profiler scoped to this companion manager instance.
    NProfiling::TProfiler Profiler_;

    //! Process manager; constructed lazily in Load() once CreateProcessManager() is available.
    TProcessManagerBasePtr ProcessManager_;

private:
    struct TThrottlerAttempt
    {
        TFuture<void> SessionExit;
        TCancelableContextPtr Cancellation;

        void Cancel() const;
    };

    struct TLiveJob
    {
        ICompanionClientPtr Client;
        TThrottlerAttempt Attempt;
        //! Pid the client's channel last answered a ListJobs from; 0 until
        //! the first reply. Lets the reconcile pass query one client per
        //! companion process instead of one per job.
        i64 ProcessId = 0;
        //! The job's computation is destroyed and the entry survives only as
        //! a removal route; it is erased once the removal is acknowledged or
        //! its process no longer lists the job.
        bool Removing = false;
    };

    TFuture<void> LoadFuture_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, LiveJobsLock_);
    THashMap<TJobId, TLiveJob> LiveJobs_;
    //! Rotates the representative queried within each per-pid client group.
    i64 ReconcilePassIndex_ = 0;

    NConcurrency::TPeriodicExecutorPtr JobReconciliationExecutor_;
    NProfiling::TCounter OrphanJobRemovalCounter_;
    NProfiling::TCounter JobRemovalFailureCounter_;

    void ClaimPort();
    void ReleasePort();

    void OnSessionFinished(const std::string& sessionId);

    //! Lists the jobs one companion process holds and removes the orphans.
    void ReconcileClient(ICompanionClientPtr client);
    //! Removes listed jobs that are absent from the live set. The live
    //! snapshot is taken here, strictly after the reply arrived: a job that
    //! registered itself before the reply was built is either still live or
    //! already destroyed, so the difference contains no live job.
    void RemoveOrphanJobs(const ICompanionClientPtr& client, const TCompanionJobList& jobList);
};

DEFINE_REFCOUNTED_TYPE(TCompanionManager);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
