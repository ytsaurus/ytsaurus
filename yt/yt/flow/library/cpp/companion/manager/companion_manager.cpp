#include "companion_manager.h"

#include "companion_entrypoint.h"
#include "companion_process_manager.h"

#include <yt/yt/flow/library/cpp/companion/client/companion_client_detail.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_singleton_state.h>
#include <yt/yt/flow/library/cpp/companion/client/config.h>
#include <yt/yt/flow/library/cpp/companion/client/private.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/actions/cancelable_context.h>

#include <yt/yt/core/concurrency/context_switch.h>
#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/rpc/public.h>

#include <library/cpp/yt/memory/leaky_singleton.h>

#include <util/folder/dirut.h>
#include <util/folder/tempdir.h>

#include <util/system/fs.h>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

namespace {

struct TLoadedManager
{
    TCompanionExecutionConfigPtr Config;
    // Set when the owner has started shutting down.
    TPromise<void> Released;
};

struct TLoadedManagerPorts
{
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock);
    THashMap<int, TLoadedManager> Owners;
};

TLoadedManagerPorts& GetLoadedManagerPorts()
{
    // A child's exit callback may release a reservation during shutdown.
    return *LeakySingleton<TLoadedManagerPorts>();
}

TCompanionExecutionConfigPtr GetLoadedCompanionConfigOrThrow(int port)
{
    auto& ports = GetLoadedManagerPorts();
    auto guard = Guard(ports.Lock);
    auto it = ports.Owners.find(port);

    THROW_ERROR_EXCEPTION_UNLESS(it != ports.Owners.end(), "No loaded companion manager owns port %v", port);

    return it->second.Config;
}

void ReleaseCompanionPort(const TCompanionExecutionConfigPtr& config, bool afterProcessExit)
{
    TPromise<void> released;
    {
        auto& ports = GetLoadedManagerPorts();
        auto guard = Guard(ports.Lock);
        auto it = ports.Owners.find(config->Port);
        if (it != ports.Owners.end() && it->second.Config == config &&
            (afterProcessExit || !it->second.Released))
        {
            released = std::move(it->second.Released);
            ports.Owners.erase(it);
        }
    }
    if (released) {
        released.Set();
    }
}

std::shared_ptr<TTempDir> CreateCompanionSocketDirectory(const TCompanionManagerParameters& parameters)
{
    if (parameters.Transport != ECompanionTransport::YTRpc || !parameters.UseUnixDomainSocket) {
        return nullptr;
    }

    // In a vanilla job the working directory is its user sandbox. The existing
    // temp directory helper uses mkdtemp to create a private directory there.
    return std::make_shared<TTempDir>(TTempDir::NewTempDir(NFs::CurrentWorkingDirectory()));
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TCompanionManagerParameters::Register(TRegistrar registrar)
{
    registrar.Parameter("transport", &TThis::Transport)
        .Default(ECompanionTransport::Grpc)
        .DontSerializeDefault();
    registrar.Parameter("use_unix_domain_socket", &TThis::UseUnixDomainSocket)
        .Default(true)
        .DontSerializeDefault();
    registrar.Parameter("timeout", &TThis::Timeout)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("process_batch_timeout", &TThis::ProcessBatchTimeout)
        .Default(TDuration::Minutes(10))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("backoff", &TThis::Backoff)
        .Default(TExponentialBackoffOptions{
            .InvocationCount = 30,
            .MinBackoff = TDuration::MilliSeconds(500),
            .MaxBackoff = TDuration::Seconds(10),
        });
    registrar.Parameter("entrypoint", &TThis::Entrypoint)
        .DefaultCtor([] {
            return New<TCompanionEntrypoint>();
        });
    registrar.Parameter("init_backoff", &TThis::InitBackoff)
        .Default(TExponentialBackoffOptions{
            .InvocationCount = std::numeric_limits<decltype(TThis::InitBackoff.InvocationCount)>::max(),
            .MinBackoff = TDuration::Seconds(5),
            .MaxBackoff = TDuration::Seconds(30),
        });
    registrar.Parameter("health_check_interval", &TThis::HealthCheckInterval)
        .Default(TDuration::Seconds(20));
    registrar.Parameter("startup_grace_period", &TThis::StartupGracePeriod)
        .Default(TDuration::Seconds(60));
    registrar.Parameter("metrics_collection_interval", &TThis::MetricsCollectionInterval)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("job_reconciliation_period", &TThis::JobReconciliationPeriod)
        .Default(TDuration::Seconds(15))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("restart_delay", &TThis::RestartDelay)
        .Default(TDuration::MilliSeconds(100));
}

////////////////////////////////////////////////////////////////////////////////

TCompanionManager::TCompanionManager(TResourceContextPtr context, TDynamicResourceContextPtr dynamicContext)
    : TResourceBase(context, std::move(dynamicContext))
    , SocketDirectory_(CreateCompanionSocketDirectory(*GetParameters()))
    , CompanionConfig_([this] {
        auto config = NYTree::CloneYsonStruct(GetCompanionExecutionConfig());
        config->Transport = GetParameters()->Transport;
        config->UnixDomainSocketPath.reset();
        if (SocketDirectory_) {
            config->UnixDomainSocketPath = (SocketDirectory_->Path() / "rpc.sock").GetPath();
        }
        return config;
    }())
    , CompanionAddress_(Format("%v:%v", CompanionConfig_->Transport == ECompanionTransport::YTRpc ? "localhost" : "0.0.0.0", CompanionConfig_->Port))
    , CompanionClient_(CreateCompanionClient(
        GetContext()->StatusProfiler->WithPrefix("/common_companion_client"),
        context->Profiler))
    , Profiler_(context->Profiler.WithPrefix("/companion_manager"))
    , OrphanJobRemovalCounter_(Profiler_.Counter("/orphan_job_removals"))
    , JobRemovalFailureCounter_(Profiler_.Counter("/job_removal_failures"))
{ }

TCompanionManager::~TCompanionManager()
{
    if (JobReconciliationExecutor_) {
        YT_UNUSED_FUTURE(JobReconciliationExecutor_->Stop());
    }
    if (ProcessManager_) {
        ProcessManager_->Shutdown();
    }
    ReleasePort();
}

ICompanionClientPtr TCompanionManager::CreateCompanionClient(
    IStatusProfilerPtr statusProfiler,
    NProfiling::TProfiler profiler)
{
    const auto& parameters = GetParameters();
    return New<TCompanionClient>(
        *CompanionConfig_,
        CompanionAddress_,
        parameters->Timeout,
        parameters->ProcessBatchTimeout,
        parameters->Backoff,
        statusProfiler,
        std::move(profiler));
}

TProcessManagerBasePtr TCompanionManager::CreateProcessManager()
{
    return New<TCompanionProcessManager>(
        GetContext()->Invoker,
        CompanionClient_,
        GetParameters()->InitBackoff,
        GetParameters()->RestartDelay,
        GetParameters()->HealthCheckInterval,
        GetParameters()->StartupGracePeriod,
        GetParameters()->MetricsCollectionInterval,
        Logger,
        Profiler_,
        GetContext()->StatusProfiler->WithPrefix("/companion_process_manager"),
        GetParameters()->Entrypoint,
        CompanionConfig_,
        SocketDirectory_);
}

TFuture<void> TCompanionManager::Load(const THashMap<TResourceId, IResourcePtr>& /*dependencies*/)
{
    if (LoadFuture_) {
        auto result = LoadFuture_.TryGet();
        if (!result || result->IsOK()) {
            return LoadFuture_;
        }
    }
    ProcessManager_ = CreateProcessManager();
    SubscribeSessionFinished(BIND(&TCompanionManager::OnSessionFinished, MakeWeak(this)));
    LoadFuture_ = BIND([this, weakThis = MakeWeak(this)] () {
        if (auto strongThis = weakThis.Lock()) {
            JobReconciliationExecutor_ = New<NConcurrency::TPeriodicExecutor>(
                GetContext()->Invoker,
                BIND(&TCompanionManager::ReconcileJobs, MakeWeak(this)),
                GetParameters()->JobReconciliationPeriod);
            // A replacement may be constructed while the previous manager is still loaded.
            // Claim the port before Start(), whose zombie cleanup may kill its companion.
            ClaimPort();
            try {
                ProcessManager_->Start();
                JobReconciliationExecutor_->Start();
            } catch (...) {
                ProcessManager_->Shutdown();
                ReleasePort();
                throw;
            }
        }
    })
        .AsyncVia(GetContext()->Invoker)
        .Run();
    return LoadFuture_;
}

TCompanionProxy TCompanionManager::CreateLoadedCompanionProxy(int port)
{
    return CreateCompanionProxy(*GetLoadedCompanionConfigOrThrow(port), Format("localhost:%v", port));
}

void TCompanionManager::ClaimPort()
{
    auto& ports = GetLoadedManagerPorts();
    while (true) {
        TFuture<void> released;
        {
            auto guard = Guard(ports.Lock);
            // Zero denotes the portless companion slot.
            auto [it, inserted] = ports.Owners.try_emplace(
                CompanionConfig_->Port,
                TLoadedManager{CompanionConfig_, {}});
            if (inserted) {
                return;
            }

            THROW_ERROR_EXCEPTION_UNLESS(it->second.Released, "Another loaded companion manager owns this process-local port")
                .With("port", CompanionConfig_->Port);
            released = it->second.Released.ToFuture().ToImmediatelyCancelable(false);
        }
        // The child's exit future can carry a signal error and may become ready
        // before the registry entry is removed.
        NConcurrency::WaitFor(released)
            .ThrowOnError();
    }
}

void TCompanionManager::ReleasePort()
{
    if (CompanionConfig_->Transport == ECompanionTransport::YTRpc && ProcessManager_) {
        // A replacement may use a new RPC socket but still shares the
        // monitoring port. Release ownership only after the child exits.
        if (auto exited = ProcessManager_->GetProcessExitFuture()) {
            {
                auto& ports = GetLoadedManagerPorts();
                auto guard = Guard(ports.Lock);
                auto it = ports.Owners.find(CompanionConfig_->Port);
                if (it == ports.Owners.end() || it->second.Config != CompanionConfig_ || it->second.Released) {
                    return;
                }
                it->second.Released = NewPromise<void>();
            }

            exited.Subscribe(BIND([config = CompanionConfig_] (const TError&) {
                ReleaseCompanionPort(config, /*afterProcessExit*/ true);
            }));
            return;
        }
    }

    ReleaseCompanionPort(CompanionConfig_, /*afterProcessExit*/ false);
}

std::string TCompanionManager::GetSessionId() const
{
    YT_VERIFY(ProcessManager_);
    return ProcessManager_->GetSessionId();
}

void TCompanionManager::SubscribeSessionFinished(const TCallback<void(const std::string& sessionId)>& callback)
{
    YT_VERIFY(ProcessManager_);
    ProcessManager_->SubscribeSessionFinished(callback);
}

void TCompanionManager::UnsubscribeSessionFinished(const TCallback<void(const std::string& sessionId)>& callback)
{
    YT_VERIFY(ProcessManager_);
    ProcessManager_->UnsubscribeSessionFinished(callback);
}

void TCompanionManager::TThrottlerAttempt::Cancel() const
{
    if (Cancellation) {
        Cancellation->Cancel(TError(NYT::EErrorCode::Canceled, "Companion batch attempt ended"));
    }
}

TCompanionThrottlerAttempt TCompanionManager::OpenThrottlerAttempt(
    const TJobId& jobId,
    const ICompanionClientPtr& client,
    const NDistributedThrottler::IJobThrottlerFactoryPtr& factory,
    TInstant deadline)
{
    TThrottlerAttempt attempt{
        .SessionExit = ProcessManager_->GetProcessExitFuture(),
        .Cancellation = New<TCancelableContext>(),
    };
    TCompanionThrottlerAttempt result{
        .Factory = factory,
        .Deadline = deadline,
        .SessionExit = attempt.SessionExit,
        .Cancellation = attempt.Cancellation,
        .Close = BIND_NO_PROPAGATE([this, this_ = MakeStrong(this), jobId, cancellation = attempt.Cancellation] {
            TThrottlerAttempt ended;
            {
                auto guard = Guard(LiveJobsLock_);
                auto it = LiveJobs_.find(jobId);
                if (it != LiveJobs_.end() && it->second.Attempt.Cancellation == cancellation) {
                    ended = std::move(it->second.Attempt);
                }
            }
            ended.Cancel();
        }),
    };

    auto guard = Guard(LiveJobsLock_);
    auto it = LiveJobs_.find(jobId);
    const bool live = it != LiveJobs_.end() && !it->second.Removing && it->second.Client == client;
    THROW_ERROR_EXCEPTION_UNLESS(live, "Companion job is no longer live");
    THROW_ERROR_EXCEPTION_UNLESS(attempt.SessionExit && !attempt.SessionExit.IsSet(), NRpc::EErrorCode::Unavailable, "Companion session is not running");
    THROW_ERROR_EXCEPTION_IF(it->second.Attempt.Cancellation, "Companion job already has an active batch attempt");
    it->second.Attempt = std::move(attempt);
    return result;
}

void TCompanionManager::OnSessionFinished(const std::string& /*sessionId*/)
{
    // Exit futures identify incarnations even if a restart overtook the signal.
    std::vector<TThrottlerAttempt> ended;
    {
        auto guard = Guard(LiveJobsLock_);
        for (auto& [jobId, job] : LiveJobs_) {
            if (job.Attempt.Cancellation && job.Attempt.SessionExit.IsSet()) {
                ended.push_back(std::move(job.Attempt));
            }
        }
    }
    for (const auto& attempt : ended) {
        attempt.Cancel();
    }
}

void TCompanionManager::RegisterLiveJob(const TJobId& jobId, ICompanionClientPtr client)
{
    TLiveJob previous;
    {
        auto guard = Guard(LiveJobsLock_);
        previous = std::exchange(LiveJobs_[jobId], TLiveJob{.Client = std::move(client)});
    }
    previous.Attempt.Cancel();
}

void TCompanionManager::UnregisterLiveJob(const TJobId& jobId, const ICompanionClientPtr& client)
{
    TThrottlerAttempt attempt;
    {
        auto guard = Guard(LiveJobsLock_);
        auto it = LiveJobs_.find(jobId);
        if (it == LiveJobs_.end() || it->second.Client != client) {
            // A newer computation incarnation of this job id registered
            // itself before this destructor ran; the entry and the companion
            // registration now belong to it.
            return;
        }
        // Keep the entry as a removal route rather than erasing it: this
        // client may be the only channel reaching its fan-out child, so the
        // reconcile pass must be able to query it until the companion
        // provably no longer holds the job.
        it->second.Removing = true;
        attempt = std::move(it->second.Attempt);
    }
    attempt.Cancel();
    // One prompt attempt so state is released right away; a lost removal is
    // repaired by the reconcile pass. The client is captured weakly: a strong
    // capture would cycle through a never-resolving future's subscriber list
    // back to the client and leak both.
    client->RemoveJob(jobId).Subscribe(BIND(
        [weakThis = MakeWeak(this), weakClient = MakeWeak(client.Get()), jobId, Logger = Logger] (
            const TError& error) {
            auto this_ = weakThis.Lock();
            if (!this_) {
                return;
            }
            if (error.IsOK()) {
                auto client = weakClient.Lock();
                if (!client) {
                    // The route no longer holds this client, so the entry
                    // cannot be ours to erase.
                    return;
                }
                auto guard = Guard(this_->LiveJobsLock_);
                auto it = this_->LiveJobs_.find(jobId);
                if (it != this_->LiveJobs_.end() &&
                    it->second.Removing &&
                    it->second.Client == client)
                {
                    this_->LiveJobs_.erase(it);
                }
                return;
            }
            this_->JobRemovalFailureCounter_.Increment();
            YT_TLOG_DEBUG("Failed to remove job from companion, the reconcile pass repairs it")
                .With("JobId", jobId)
                .With(error);
        }));
}

void TCompanionManager::ReconcileJobs()
{
    // One client per distinct companion process. The manager's own client
    // always participates: a worker drained to zero jobs has no live-job
    // clients exactly when the most abandoned registrations are in flight.
    // Clients with an unknown pid are queried until identified; each per-pid
    // group rotates its representative every pass, so a client whose channel
    // silently migrated to another process is eventually queried again and
    // its recorded pid corrected.
    std::vector<ICompanionClientPtr> clients;
    {
        auto guard = Guard(LiveJobsLock_);
        clients.push_back(CompanionClient_);
        THashMap<i64, std::vector<ICompanionClientPtr>> clientsByProcessId;
        for (const auto& [jobId, liveJob] : LiveJobs_) {
            if (liveJob.ProcessId == 0) {
                clients.push_back(liveJob.Client);
            } else {
                clientsByProcessId[liveJob.ProcessId].push_back(liveJob.Client);
            }
        }
        ++ReconcilePassIndex_;
        for (const auto& [processId, group] : clientsByProcessId) {
            clients.push_back(group[ReconcilePassIndex_ % std::ssize(group)]);
        }
    }
    for (auto& client : clients) {
        ReconcileClient(std::move(client));
    }
}

void TCompanionManager::ReconcileClient(ICompanionClientPtr client)
{
    client->ListJobs().Subscribe(BIND(
        [weakThis = MakeWeak(this), client, Logger = Logger] (
            const TErrorOr<TCompanionJobList>& reply) {
            auto this_ = weakThis.Lock();
            if (!this_) {
                return;
            }
            if (!reply.IsOK()) {
                YT_TLOG_DEBUG("Failed to list companion jobs, the next reconcile pass retries")
                    .With(reply);
                return;
            }
            this_->RemoveOrphanJobs(client, reply.Value());
        }));
}

void TCompanionManager::RemoveOrphanJobs(const ICompanionClientPtr& client, const TCompanionJobList& jobList)
{
    std::vector<TJobId> orphans;
    {
        auto guard = Guard(LiveJobsLock_);
        for (auto& [jobId, liveJob] : LiveJobs_) {
            if (liveJob.Client == client) {
                liveJob.ProcessId = jobList.ProcessId;
            }
        }
        THashSet<TJobId> listedJobIds;
        for (const auto& jobId : jobList.JobIds) {
            listedJobIds.insert(jobId);
            auto it = LiveJobs_.find(jobId);
            if (it == LiveJobs_.end() || it->second.Removing) {
                orphans.push_back(jobId);
                continue;
            }
            const auto& liveJob = it->second;
            // A live job listed by a process its own channel does not reach
            // is a stale copy left behind by a channel migration; served
            // later, it would answer with an outdated spec. An unidentified
            // channel (pid 0) is left alone until the rotation identifies it.
            if (liveJob.Client != client &&
                liveJob.ProcessId != 0 &&
                liveJob.ProcessId != jobList.ProcessId)
            {
                orphans.push_back(jobId);
            }
        }
        // A removal route whose own process no longer lists the job has done
        // its work.
        for (auto it = LiveJobs_.begin(); it != LiveJobs_.end();) {
            if (it->second.Removing &&
                it->second.Client == client &&
                !listedJobIds.contains(it->first))
            {
                LiveJobs_.erase(it++);
            } else {
                ++it;
            }
        }
    }
    if (orphans.empty()) {
        return;
    }
    YT_TLOG_INFO("Removing orphan companion jobs")
        .With("Count", std::ssize(orphans))
        .With("ProcessId", jobList.ProcessId);
    for (const auto& jobId : orphans) {
        OrphanJobRemovalCounter_.Increment();
        client->RemoveJob(jobId).Subscribe(BIND(
            [jobId, Logger = Logger] (const TError& error) {
                YT_TLOG_DEBUG_UNLESS(error.IsOK(), "Failed to remove orphan companion job, the next reconcile pass retries")
                    .With("JobId", jobId)
                    .With(error);
            }));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
