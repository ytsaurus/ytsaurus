#include <yt/yt/flow/library/cpp/worker/controller_connector.h>
#include <yt/yt/flow/library/cpp/worker/input_manager.h>
#include <yt/yt/flow/library/cpp/worker/job_tracker.h>
#include <yt/yt/flow/library/cpp/worker/message_distributor.h>
#include <yt/yt/flow/library/cpp/worker/message_service.h>

#include <yt/yt/flow/library/cpp/common/controller/worker_tracker_service_proxy.h>

#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/flow/library/cpp/common/computation.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/persisted_state_control.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage_state.h>
#include <yt/yt/flow/library/cpp/common/yt_connector.h>

#include <yt/yt/flow/library/cpp/computation/universal_controller.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/factory.h>

#include <yt/yt/flow/library/cpp/misc/node_info.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

#include <library/cpp/yt/system/thread_name.h>

#include <util/system/event.h>

#include <array>
#include <atomic>

namespace NYT::NFlow::NWorker {
namespace {

using namespace NConcurrency;
using namespace NController;
using namespace NRpc;
using namespace NYTree;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

class TFakeWorkerTrackerService
    : public TServiceBase
{
public:
    using THeartbeatHandler = TCallback<void(
        const NController::NProto::TReqHeartbeat&,
        NController::NProto::TRspHeartbeat*)>;

    std::atomic<int> HandshakeCount = 0;
    std::atomic<int> HeartbeatCount = 0;

    TFakeWorkerTrackerService(
        IInvokerPtr invoker,
        bool sendValidSpecUpdates,
        THeartbeatHandler heartbeatHandler)
        : TServiceBase(
            std::move(invoker),
            TWorkerTrackerServiceProxy::GetDescriptor(),
            NLogging::TLogger("Test"))
        , SendValidSpecUpdates_(sendValidSpecUpdates)
        , HeartbeatHandler_(std::move(heartbeatHandler))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Handshake));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Heartbeat));
    }

private:
    const bool SendValidSpecUpdates_;
    const THeartbeatHandler HeartbeatHandler_;

    DECLARE_RPC_SERVICE_METHOD(NController::NProto, Handshake)
    {
        ++HandshakeCount;
        ToProto(response->mutable_connection_incarnation_id(), TGuid::Create());
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NController::NProto, Heartbeat)
    {
        auto heartbeatCount = ++HeartbeatCount;
        if (HeartbeatHandler_) {
            HeartbeatHandler_.Run(*request, response);
        } else if (SendValidSpecUpdates_) {
            // An empty update still makes the worker apply the spec.
            response->set_execution_spec(NYson::ConvertToYsonString(New<TExecutionSpec>()).ToString());
        } else if (heartbeatCount == 1) {
            response->set_execution_spec(NYson::ConvertToYsonString(42).ToString());
        }

        context->Reply();
    }
};

class TFakeChannelFactory
    : public IChannelFactory
{
public:
    explicit TFakeChannelFactory(IServerPtr server)
        : Server_(std::move(server))
    { }

    IChannelPtr CreateChannel(const std::string& /*address*/) override
    {
        return CreateLocalChannel(Server_);
    }

private:
    const IServerPtr Server_;
};

class TFakeYTConnector
    : public ICommonYTConnector
{
public:
    TFuture<TPipelineAttributes> GetPipelineAttributes() override
    {
        return MakeFuture(TPipelineAttributes{.LeaderControllerAddress = "controller"});
    }

    TFuture<TFlowTablesBundleInfo> GetFlowTablesBundle() override
    {
        YT_ABORT();
    }

    NYPath::TRichYPath GetPipelinePath() override
    {
        YT_ABORT();
    }

    NApi::IClientPtr GetClient() override
    {
        YT_ABORT();
    }

    NClient::NCache::IClientsCachePtr GetClientsCache() override
    {
        YT_ABORT();
    }
};

class TFakeMessageDistributor
    : public IMessageDistributor
{
public:
    std::atomic<int> ReconfigureCount = 0;
    int FailOnReconfigure = 0;
    std::atomic<int> OfferRecalculationPeriodMultiplier = 0;

    void DistributeOutputMessages(TJobId /*fromJobId*/, std::deque<TDistributorOutputMessage>&& /*messages*/) override
    {
        YT_ABORT();
    }

    void Reconfigure(TPipelineSpecPtr /*pipelineSpec*/, TDynamicPipelineSpecPtr dynamicPipelineSpec) override
    {
        if (++ReconfigureCount == FailOnReconfigure) {
            THROW_ERROR_EXCEPTION("Test reconfiguration failure");
        }

        OfferRecalculationPeriodMultiplier = dynamicPipelineSpec->MessageDistributor->OfferRecalculationPeriodMultiplier;
    }

    void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr /*messageTransferingInfo*/) override
    {
        YT_ABORT();
    }

    TMessageDistributorStatusPtr GetStatus() const override
    {
        return New<TMessageDistributorStatus>();
    }
};

class TFakeJobTracker
    : public IJobTracker
{
public:
    std::atomic<int> ReconfigureCount = 0;

    void CancelAllJobs(TError /*error*/) override
    { }

    TFuture<std::vector<TWorkerJobStatusPtr>> GetStatuses(const TProtobufArenaPtr& /*arena*/) override
    {
        return MakeFuture(std::vector<TWorkerJobStatusPtr>{});
    }

    void FillRuntimeStatus(const TWorkerStatusPtr& /*status*/) override
    { }

    TLineageRatios GetLineageRatios(TInstant /*now*/) override
    {
        return {};
    }

    void Reconfigure(
        TExecutionSpecPtr /*executionSpec*/,
        const THashMap<TJobId, TDynamicPartitionSpecPtr>& /*dynamicComputationPartitionSpecs*/,
        const THashMap<TResourceInstanceId, TResourceInstanceDynamicSpecPtr>& /*resourceDynamicSpecs*/) override
    {
        ++ReconfigureCount;
    }

    void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr /*messageTransferingInfo*/) override
    {
        YT_ABORT();
    }

    IYPathServicePtr CreateOrchidService() override
    {
        YT_ABORT();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TControllerConnectorTest
    : public ::testing::Test
{
protected:
    const TActionQueuePtr ControlQueue_ = New<TActionQueue>("Control");
    const TActionQueuePtr ServiceQueue_ = New<TActionQueue>("Service");
    const TIntrusivePtr<TFakeMessageDistributor> MessageDistributor_ = New<TFakeMessageDistributor>();
    const TIntrusivePtr<TFakeJobTracker> JobTracker_ = New<TFakeJobTracker>();
    const IServerPtr Server_ = CreateLocalServer();
    const TNodeInfoPtr NodeInfo_ = New<TNodeInfo>();
    const IJobDirectoryPtr JobDirectory_ = CreateJobDirectory(/*converterCache*/ nullptr, NLogging::TLogger("Test"));
    const TStreamSpecStoragePtr StreamSpecStorage_ = New<TStreamSpecStorage>(/*converterCache*/ nullptr);

    TIntrusivePtr<TFakeWorkerTrackerService> Service_;
    IControllerConnectorPtr Connector_;

    void Start(
        bool sendValidSpecUpdates,
        IJobTrackerPtr tracker = {},
        TFakeWorkerTrackerService::THeartbeatHandler heartbeatHandler = {})
    {
        Service_ = New<TFakeWorkerTrackerService>(
            ServiceQueue_->GetInvoker(),
            sendValidSpecUpdates,
            std::move(heartbeatHandler));
        Server_->RegisterService(Service_);
        Server_->Start();

        auto connectorSpec = New<TDynamicControllerConnectorSpec>();
        connectorSpec->ControllerHeartbeatPeriod = TDuration::MilliSeconds(10);
        connectorSpec->ControllerDiscoverPeriod = TDuration::Hours(1);

        Connector_ = CreateControllerConnector(
            NodeInfo_,
            /*groups*/ {},
            /*capabilities*/ {},
            New<TFakeYTConnector>(),
            ControlQueue_->GetInvoker(),
            New<TFakeChannelFactory>(Server_),
            MessageDistributor_,
            CreateMessageService(
                CreateInputManager(),
                JobDirectory_,
                /*authenticator*/ nullptr,
                StreamSpecStorage_,
                ServiceQueue_->GetInvoker()),
            JobDirectory_,
            StreamSpecStorage_,
            /*ignoreSingletonsDynamicConfig*/ true,
            CreateSyncStatusProfiler(),
            connectorSpec);
        Connector_->CreateOrchidService();

        WaitFor(BIND(&IControllerConnector::Initialize, Connector_, tracker ? std::move(tracker) : IJobTrackerPtr(JobTracker_))
                .AsyncVia(ControlQueue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    void TearDown() override
    {
        ControlQueue_->Shutdown();
        YT_UNUSED_FUTURE(Server_->Stop());
    }
};

TEST_F(TControllerConnectorTest, ReconnectsAfterHeartbeatResponseHandlingError)
{
    Start(/*sendValidSpecUpdates*/ false);

    WaitForPredicate([&] {
        return Service_->HandshakeCount.load() >= 2 && Service_->HeartbeatCount.load() >= 3;
    });
}

TEST_F(TControllerConnectorTest, RetriesFailedEpochReconfigurationAfterReconnect)
{
    MessageDistributor_->FailOnReconfigure = 1;
    Start(/*sendValidSpecUpdates*/ true);

    WaitForPredicate([&] {
        return Service_->HandshakeCount.load() >= 2 && JobTracker_->ReconfigureCount.load() >= 2;
    });
    EXPECT_EQ(MessageDistributor_->ReconfigureCount.load(), 2);
}

TEST_F(TControllerConnectorTest, RetriesFailedDynamicSpecUpdateOnEmptySpecDelta)
{
    MessageDistributor_->FailOnReconfigure = 2;
    Start(
        /*sendValidSpecUpdates*/ true,
        /*tracker*/ {},
        BIND([] (const NController::NProto::TReqHeartbeat& request, NController::NProto::TRspHeartbeat* response) {
            auto versions = ConvertTo<TExecutionSpecVersionsPtr>(NYson::TYsonStringBuf(request.execution_spec_versions()));
            if (versions->DynamicPipelineSpecVersion == TVersion(0)) {
                response->set_execution_spec(R"({
                    pipeline_state={version=102};
                    dynamic_pipeline_spec={version=100;value={
                        controller_connector={controller_heartbeat_period=10};
                        message_distributor={offer_recalculation_period_multiplier=3};
                    }};
                })");
            } else if (versions->DynamicPipelineSpecVersion == TVersion(100)) {
                response->set_execution_spec(R"({
                    execution_config_version=103;
                    dynamic_pipeline_spec={version=101;value={
                        controller_connector={controller_heartbeat_period=10};
                        message_distributor={offer_recalculation_period_multiplier=7};
                    }};
                })");
            } else {
                response->set_execution_spec("{}");
            }
        }));

    // Wait for the initial spec, the successful retry and one unchanged heartbeat.
    WaitForPredicate([&] {
        return JobTracker_->ReconfigureCount.load() >= 3;
    });
    EXPECT_EQ(Service_->HandshakeCount.load(), 2);
    EXPECT_EQ(MessageDistributor_->ReconfigureCount.load(), 3);
    EXPECT_EQ(MessageDistributor_->OfferRecalculationPeriodMultiplier.load(), 7);
}

////////////////////////////////////////////////////////////////////////////////

constexpr auto JobDestructionTestTimeout = TDuration::Seconds(10);

struct TJobDestructionProbe
    : public TRefCounted
{
    const TPromise<void> RunEntered = NewPromise<void>();
    const TPromise<TThreadName> DestructionEntered = NewPromise<TThreadName>();
    const TPromise<void> DestructionCompleted = NewPromise<void>();
    TManualEvent FinishRun;
    TManualEvent FinishDestruction;
    std::atomic<int> DestructionCount = 0;
    TDuration InitialRepairPollPeriod;
    i64 InitialRepairReadLimit = 0;
    const TPromise<i64> UpdatedRepairReadLimit = NewPromise<i64>();
    const TPromise<TDuration> UpdatedRepairPollPeriod = NewPromise<TDuration>();
};

struct TJobDestructionProbes
    : public TRefCounted
{
    THashMap<TJobId, TIntrusivePtr<TJobDestructionProbe>> ByJobId;
};

TAtomicIntrusivePtr<TJobDestructionProbes> JobDestructionProbes;

class TDestructionProbeComputation
    : public IComputation
{
public:
    using TComputationController = TUniversalComputationController;
    static constexpr auto InputAcknowledgementPolicy = EInputAcknowledgementPolicy::PersistAfterEpoch;

    TDestructionProbeComputation(TComputationContextPtr context, TDynamicComputationContextPtr dynamicContext)
        : Context_(std::move(context))
        , Probe_(FindProbe(Context_->Job->JobId))
    {
        Probe_->InitialRepairPollPeriod = dynamicContext->FailureHandler->RepairedMessagesPollPeriod;
        Probe_->InitialRepairReadLimit = dynamicContext->FailureHandler->RepairedMessagesMaxRowsPerRead;
    }

    ~TDestructionProbeComputation() override
    {
        Probe_->DestructionEntered.TrySet(GetCurrentThreadName());
        if (!Probe_->FinishDestruction.WaitT(JobDestructionTestTimeout)) {
            Probe_->DestructionCompleted.TrySet(TError("Timed out waiting to finish destruction"));
            return;
        }

        // The worker's execution pool must still service work submitted by the destructor.
        auto result = WaitFor(BIND([] {
        })
                .AsyncVia(Context_->PoolInvoker)
                .Run()
                .WithTimeout(JobDestructionTestTimeout));
        ++Probe_->DestructionCount;
        Probe_->DestructionCompleted.TrySet(result);
    }

    TParametersPtr GetParametersBase() const override
    {
        return nullptr;
    }

    TDynamicParametersPtr GetDynamicParametersBase() const override
    {
        return nullptr;
    }

    TDynamicPartitionSpecPtr GetDynamicPartitionSpecBase() const override
    {
        return nullptr;
    }

    void Run(const IComputationRunContextPtr& /*context*/) override
    {
        Probe_->RunEntered.TrySet();
        THROW_ERROR_EXCEPTION_UNLESS(Probe_->FinishRun.WaitT(JobDestructionTestTimeout),
            "Timed out waiting to finish computation");
    }

    void Reconfigure(TDynamicComputationContextPtr dynamicContext) override
    {
        auto limit = dynamicContext->FailureHandler->RepairedMessagesMaxRowsPerRead;
        if (limit != Probe_->InitialRepairReadLimit) {
            Probe_->UpdatedRepairReadLimit.TrySet(limit);
        }
        auto period = dynamicContext->FailureHandler->RepairedMessagesPollPeriod;
        if (period != Probe_->InitialRepairPollPeriod) {
            Probe_->UpdatedRepairPollPeriod.TrySet(period);
        }
    }

    void SubscribeOnReconfigure(
        TCallback<void()> /*callback*/,
        EWatchReconfigure /*watchReconfigureMask*/) override
    { }

    void UpdateWatermarkState(TWatermarkStatePtr /*watermarkState*/) override
    { }

    void SetInputTraverse(THashMap<TStreamId, TStreamTraverseDataPtr> /*inputStreams*/) override
    { }

    TComputationStatusPtr GetStatus() override
    {
        return New<TComputationStatus>();
    }

private:
    const TComputationContextPtr Context_;
    const TIntrusivePtr<TJobDestructionProbe> Probe_;

    static TIntrusivePtr<TJobDestructionProbe> FindProbe(TJobId jobId)
    {
        auto probes = JobDestructionProbes.Acquire();
        auto probe = probes ? GetOrDefault(probes->ByJobId, jobId) : nullptr;
        THROW_ERROR_EXCEPTION_UNLESS(probe, "No destruction probe for job %v", jobId);
        return probe;
    }
};

YT_FLOW_DEFINE_COMPUTATION(TDestructionProbeComputation);

class TUnusedClientsCache
    : public NClient::NCache::IClientsCache
{
public:
    NApi::IClientPtr GetClient(TStringBuf /*clusterUrl*/) override
    {
        return nullptr;
    }
};

class TJobDestructionTest
    : public TControllerConnectorTest
{
protected:
    const IInputManagerPtr InputManager_ = CreateInputManager();
    const TExecutionSpecPtr Spec_ = New<TExecutionSpec>();
    const TIntrusivePtr<TJobDestructionProbes> Probes_ = New<TJobDestructionProbes>();
    const TPromise<void> InitialJobsReported_ = NewPromise<void>();
    const TPromise<void> RemovalReported_ = NewPromise<void>();
    const TPromise<void> UpdatedDynamicSpecReported_ = NewPromise<void>();
    std::vector<TJobId> JobIds_;
    IJobTrackerPtr RealJobTracker_;

    void StartJobs(
        int jobCount,
        int blockedDestructionCount,
        std::optional<int> delayedRunJobIndex = std::nullopt)
    {
        NodeInfo_->RpcAddress = "worker";
        NodeInfo_->IncarnationId = TIncarnationId(TGuid::Create());
        constexpr int jobThreadCount = 2;
        NodeInfo_->VcpuFactor = 1;
        NodeInfo_->VcpuLimit = jobThreadCount * 1000;

        const TComputationId computationId("destruction-probe");
        auto computationSpec = New<TComputationSpec>();
        computationSpec->ComputationClassName = TypeName<TDestructionProbeComputation>();
        Spec_->PipelineSpec->GetValue()->Computations.emplace(computationId, std::move(computationSpec));
        Spec_->PipelineSpec->Bump(TestVersionProvider());
        UpdateStreamSpecStorageState(
            Spec_->StreamSpecStorageState,
            *Spec_->PipelineSpec->GetValue(),
            New<TFakeTimeProvider>(),
            TestVersionProvider());
        Spec_->ExtendedPipelineSpec->GetValue()->Computations.emplace(computationId, New<TExtendedComputationSpec>());
        Spec_->ExtendedPipelineSpec->Bump(TestVersionProvider());
        auto dynamicSpec = Spec_->DynamicPipelineSpec->GetValue();
        dynamicSpec->ControllerConnector->ControllerHeartbeatPeriod = TDuration::MilliSeconds(10);
        dynamicSpec->JobTracker->JobControlThreads = 1;
        dynamicSpec->JobTracker->JobThreads = jobThreadCount;
        Spec_->DynamicPipelineSpec->Bump(TestVersionProvider());

        auto persistedControl = New<TPersistedStateControl<std::string>>(New<TNullStorageHandler<std::string>>());
        Spec_->Layout->AttachToControl(persistedControl);
        persistedControl->Recover();
        Spec_->Layout->StartMutation();
        for (int index = 0; index < jobCount; ++index) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->PartitionId = TPartitionId(TGuid::Create());
            job->WorkerAddress = NodeInfo_->RpcAddress;
            job->WorkerIncarnationId = NodeInfo_->IncarnationId;
            auto partition = New<TPartition>();
            partition->PartitionId = job->PartitionId;
            partition->ComputationId = computationId;
            partition->State = EPartitionState::Executing;
            partition->StateTimestamp = TInstant::Now();
            Spec_->Layout->CreatePartition(partition);
            Spec_->Layout->CreateJob(job);

            JobIds_.push_back(job->JobId);
            auto probe = New<TJobDestructionProbe>();
            if (index != delayedRunJobIndex) {
                probe->FinishRun.Signal();
            }
            if (index >= blockedDestructionCount) {
                probe->FinishDestruction.Signal();
            }
            Probes_->ByJobId.emplace(job->JobId, std::move(probe));
        }
        Spec_->Layout->CommitMutation();
        JobDestructionProbes.Store(Probes_);

        auto trackerContext = New<TJobTrackerContext>();
        trackerContext->StateCacheConfig = New<TStateCacheConfig>();
        trackerContext->WorkerNodeInfo = NodeInfo_;
        trackerContext->ClientsCache = New<TUnusedClientsCache>();
        trackerContext->PipelinePath = NYPath::TRichYPath("//pipeline");
        trackerContext->PipelinePath.SetCluster("test");
        trackerContext->ControlInvoker = ControlQueue_->GetInvoker();
        trackerContext->InputBufferPoolInvoker = ServiceQueue_->GetInvoker();
        trackerContext->InputManager = InputManager_;
        trackerContext->MessageDistributor = MessageDistributor_;
        trackerContext->JobDirectory = JobDirectory_;
        trackerContext->StreamSpecStorage = StreamSpecStorage_;
        trackerContext->StatusProfiler = CreateSyncStatusProfiler();
        trackerContext->ThrottlerFactory = NDistributedThrottler::CreateWorkerThrottlerFactory(
            {},
            CreateLocalChannel(Server_));
        RealJobTracker_ = CreateJobTracker(std::move(trackerContext));
        Start(
            /*sendValidSpecUpdates*/ true,
            RealJobTracker_,
            BIND_NO_PROPAGATE(&TJobDestructionTest::OnHeartbeat, Unretained(this)));
        for (const auto& jobId : JobIds_) {
            WaitFor(GetProbe(jobId)->RunEntered.ToFuture().ToUncancelable().WithTimeout(JobDestructionTestTimeout))
                .ThrowOnError("Job %v did not enter the computation", jobId);
        }
        WaitFor(InitialJobsReported_.ToFuture().WithTimeout(JobDestructionTestTimeout))
            .ThrowOnError("The controller did not observe all jobs before the removal");
    }

    void RemoveJobs(int count)
    {
        WaitFor(BIND([this, count] {
            auto layout = Spec_->Layout;
            layout->StartMutation();
            for (int index = 0; index < count; ++index) {
                layout->RemovePartition(GetOrCrash(layout->Jobs, JobIds_[index])->PartitionId);
            }
            layout->CommitMutation();
        }).AsyncVia(ServiceQueue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    void ShrinkJobThreadPool()
    {
        WaitFor(BIND([this] {
            Spec_->DynamicPipelineSpec->GetValue()->JobTracker->JobThreads = 1;
            Spec_->DynamicPipelineSpec->Bump(TestVersionProvider());
            UpdatedDynamicSpecVersion_ = Spec_->DynamicPipelineSpec->GetVersion();
        }).AsyncVia(ServiceQueue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    const TIntrusivePtr<TJobDestructionProbe>& GetProbe(TJobId jobId)
    {
        return GetOrCrash(Probes_->ByJobId, jobId);
    }

    void TearDown() override
    {
        auto cleanup = Finally([this] {
            // Stop the fake service before destroying its unretained fixture callback.
            YT_UNUSED_FUTURE(Server_->Stop());
            ServiceQueue_->Shutdown();
            ControlQueue_->Shutdown(/*graceful*/ true);
            JobDestructionProbes.Reset();
        });

        for (const auto& [jobId, probe] : Probes_->ByJobId) {
            probe->FinishRun.Signal();
            probe->FinishDestruction.Signal();
        }
        // The tracker must be destroyed on the control thread; the remaining jobs are destroyed
        // asynchronously while their contexts keep the thread pools alive.
        WaitFor(BIND([this] {
            Connector_.Reset();
            RealJobTracker_.Reset();
        }).AsyncVia(ControlQueue_->GetInvoker())
                .Run()
                .ToUncancelable()
                .WithTimeout(JobDestructionTestTimeout))
            .ThrowOnError();
        for (const auto& [jobId, probe] : Probes_->ByJobId) {
            if (probe->RunEntered.IsSet()) {
                auto result = WaitFor(probe->DestructionCompleted.ToFuture().WithTimeout(JobDestructionTestTimeout));
                EXPECT_TRUE(result.IsOK()) << "Job " << ToString(jobId) << ": " << ToString(result);
            }
        }
    }

private:
    std::optional<TVersion> UpdatedDynamicSpecVersion_;

    void OnHeartbeat(
        const NController::NProto::TReqHeartbeat& request,
        NController::NProto::TRspHeartbeat* response)
    {
        const auto versions = ConvertTo<TExecutionSpecVersionsPtr>(NYson::TYsonStringBuf(request.execution_spec_versions()));
        auto [update, rows] = PrepareExecutionSpecUpdate(Spec_, versions);
        response->set_execution_spec(ToProto(NYson::ConvertToYsonString(update)));
        for (const auto& row : rows) {
            auto* protoRow = response->add_state_update();
            protoRow->set_sequence_id(row.SequenceId.Underlying());
            protoRow->set_name(row.Name);
            protoRow->set_key_left(row.KeyLeft);
            protoRow->set_key_right(row.KeyRight);
            protoRow->set_value(row.Value);
        }
        const auto partitionSpec = ToProto(NYson::ConvertToYsonString(New<TDynamicPartitionSpec>()));
        for (const auto& [jobId, job] : Spec_->Layout->Jobs) {
            auto* protoSpec = response->add_jobs_dynamic_computation_partition_specs();
            ToProto(protoSpec->mutable_job_id(), jobId);
            protoSpec->set_spec(partitionSpec);
        }

        if (static_cast<size_t>(request.running_jobs_size()) != Spec_->Layout->Jobs.size()) {
            return;
        }
        for (const auto& runningJob : request.running_jobs()) {
            EXPECT_TRUE(runningJob.has_input_metrics());
            EXPECT_TRUE(runningJob.has_performance_metrics());
            if (!Spec_->Layout->Jobs.contains(FromProto<TJobId>(runningJob.job_id()))) {
                return;
            }
        }
        if (Spec_->Layout->Jobs.contains(JobIds_.front())) {
            InitialJobsReported_.TrySet();
        } else if (GetProbe(JobIds_.front())->DestructionEntered.IsSet()) {
            RemovalReported_.TrySet();
        }
        if (UpdatedDynamicSpecVersion_ && versions->DynamicPipelineSpecVersion == *UpdatedDynamicSpecVersion_) {
            UpdatedDynamicSpecReported_.TrySet();
        }
    }
};

TEST_F(TJobDestructionTest, UpdatesGlobalFailureHandlerWithoutRestartingJob)
{
    StartJobs(1, /*blockedDestructionCount*/ 0, /*delayedRunJobIndex*/ 0);
    const auto& probe = GetProbe(JobIds_.front());
    EXPECT_EQ(probe->InitialRepairPollPeriod, TDuration::Minutes(1));
    EXPECT_EQ(probe->InitialRepairReadLimit, 1);

    WaitFor(BIND([this] {
        auto spec = CloneYsonStruct(Spec_->DynamicPipelineSpec->GetValue());
        spec->FailureHandler->RepairedMessagesPollPeriod = TDuration::Seconds(5);
        spec->FailureHandler->RepairedMessagesMaxRowsPerRead = 10;
        Spec_->DynamicPipelineSpec->TrySetValue(spec, TestVersionProvider());
    }).AsyncVia(ServiceQueue_->GetInvoker())
            .Run())
        .ThrowOnError();

    auto updatedPollPeriod = WaitFor(probe->UpdatedRepairPollPeriod.ToFuture().WithTimeout(JobDestructionTestTimeout))
        .ValueOrThrow();
    auto updatedReadLimit = WaitFor(probe->UpdatedRepairReadLimit.ToFuture().WithTimeout(JobDestructionTestTimeout))
        .ValueOrThrow();
    EXPECT_EQ(updatedPollPeriod, TDuration::Seconds(5));
    EXPECT_EQ(updatedReadLimit, 10);
    EXPECT_EQ(probe->DestructionCount.load(), 0);
}

TEST_F(TJobDestructionTest, SendsNextHeartbeatWhileJobDestructionIsBlocked)
{
    // The first job has finished, so the tracker holds its last reference. The second one is still
    // running, so its last reference is released later, by the executor or its completion handler.
    StartJobs(3, /*blockedDestructionCount*/ 2, /*delayedRunJobIndex*/ 1);
    const std::array removedProbes{GetProbe(JobIds_[0]), GetProbe(JobIds_[1])};
    RemoveJobs(2);

    const auto finishedThread = WaitFor(removedProbes[0]->DestructionEntered.ToFuture().WithTimeout(JobDestructionTestTimeout))
        .ValueOrThrow("The removed finished job did not enter its destructor");
    EXPECT_TRUE(finishedThread.ToStringBuf().StartsWith("Jobs:"));
    WaitFor(RemovalReported_.ToFuture().WithTimeout(JobDestructionTestTimeout))
        .ThrowOnError("The controller received no heartbeat reporting the removal while destruction was blocked");

    removedProbes[1]->FinishRun.Signal();
    const auto runningThread = WaitFor(removedProbes[1]->DestructionEntered.ToFuture().WithTimeout(JobDestructionTestTimeout))
        .ValueOrThrow("The removed running job did not enter its destructor");
    EXPECT_TRUE(runningThread.ToStringBuf().StartsWith("Jobs:"));

    // Both Jobs threads are occupied, including the thread removed by the shrink.
    ShrinkJobThreadPool();
    WaitFor(UpdatedDynamicSpecReported_.ToFuture().WithTimeout(JobDestructionTestTimeout))
        .ThrowOnError("The controller received no heartbeat reporting the resize while destruction was blocked");

    EXPECT_FALSE(InputManager_->GetInputBuffer(JobIds_[0]));
    EXPECT_FALSE(InputManager_->GetInputBuffer(JobIds_[1]));
    EXPECT_TRUE(InputManager_->GetInputBuffer(JobIds_[2]));

    for (const auto& removed : removedProbes) {
        EXPECT_FALSE(removed->DestructionCompleted.IsSet());
        removed->FinishDestruction.Signal();
    }
    for (const auto& removed : removedProbes) {
        WaitFor(removed->DestructionCompleted.ToFuture().WithTimeout(JobDestructionTestTimeout))
            .ThrowOnError();
        EXPECT_EQ(removed->DestructionCount.load(), 1);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NWorker
