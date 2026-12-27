#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/unittests/mock/job_status.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/controller/job_manager.h>
#include <yt/yt/flow/library/cpp/controller/state_manager.h>

#include <yt/yt/flow/library/cpp/computation/passthrough_computation.h>
#include <yt/yt/flow/library/cpp/computation/universal_controller.h>

#include <yt/yt/flow/library/cpp/connectors/common/ordered_batching_async_sink_base.h>
#include <yt/yt/flow/library/cpp/connectors/common/sink_controller_base.h>
#include <yt/yt/flow/library/cpp/connectors/random/source.h>

#include <yt/yt/flow/library/cpp/partitioning/partitioning_coordinator.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <util/system/type_name.h>

#include <array>
#include <atomic>
#include <functional>

namespace NYT::NFlow {

using NYT::ToProto;

// using namespace NLogging;
using namespace NController;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

//! Target-queue partition count reported by the test sink controller below. A negative value means
//! that the count is not available yet.
std::atomic<i64> SinkChannelCountForTest{5};
TSinkPartitionStatuses ReceivedSinkStatuses;

template <class TBase>
class TRecordingConnectorController
    : public TBase
{
public:
    using TBase::TBase;

    inline static std::function<void(TBase*)> OnInit;
    std::vector<std::string> Calls;

    void Init(IInitContextPtr context) override
    {
        Calls.emplace_back(context->GetPrefix().Underlying());
        TBase::Init(std::move(context));
        if (OnInit) {
            OnInit(this);
        }
    }

    void Sync() override
    {
        Calls.push_back("sync");
        TBase::Sync();
    }

    void Commit() override
    {
        Calls.push_back("commit");
        TBase::Commit();
    }
};

class TChannelCountSinkController
    : public TRecordingConnectorController<TSinkControllerBase>
{
public:
    using TRecordingConnectorController::TRecordingConnectorController;

    void UpdatePartitionStatuses(const TSinkPartitionStatuses& statuses) override
    {
        ReceivedSinkStatuses = statuses;
    }

    std::optional<i64> GetReceiverChannelCount() override
    {
        auto count = SinkChannelCountForTest.load();
        return count >= 0 ? std::optional(count) : std::nullopt;
    }
};

class TChannelCountSink
    : public TOrderedBatchingAsyncSinkBase
{
public:
    using TSinkController = TChannelCountSinkController;

    using TOrderedBatchingAsyncSinkBase::TOrderedBatchingAsyncSinkBase;

    void DoInit(const std::string& /*producerId*/) override
    { }

    TFuture<void> DoDistribute(const std::vector<TOutputMessageConstPtr>& /*messages*/, i64 /*seqNo*/) override
    {
        return OKFuture;
    }
};

YT_FLOW_DEFINE_SINK(TChannelCountSink);

////////////////////////////////////////////////////////////////////////////////

//! A second, independently controllable sink, used to verify that a reshard of a non-widest sink is
//! still detected (the widest-sink count would not change in that case).
std::atomic<i64> SecondSinkChannelCountForTest{3};

class TSecondChannelCountSinkController
    : public TSinkControllerBase
{
public:
    using TSinkControllerBase::TSinkControllerBase;

    std::optional<i64> GetReceiverChannelCount() override
    {
        auto count = SecondSinkChannelCountForTest.load();
        return count >= 0 ? std::optional(count) : std::nullopt;
    }
};

class TSecondChannelCountSink
    : public TOrderedBatchingAsyncSinkBase
{
public:
    using TSinkController = TSecondChannelCountSinkController;

    using TOrderedBatchingAsyncSinkBase::TOrderedBatchingAsyncSinkBase;

    void DoInit(const std::string& /*producerId*/) override
    { }

    TFuture<void> DoDistribute(const std::vector<TOutputMessageConstPtr>& /*messages*/, i64 /*seqNo*/) override
    {
        return OKFuture;
    }
};

YT_FLOW_DEFINE_SINK(TSecondChannelCountSink);

////////////////////////////////////////////////////////////////////////////////

class TNullChannelCountSinkController
    : public TSinkControllerBase
{
public:
    using TSinkControllerBase::TSinkControllerBase;

    std::optional<i64> GetReceiverChannelCount() override
    {
        return std::nullopt;
    }
};

class TNullChannelCountSink
    : public TOrderedBatchingAsyncSinkBase
{
public:
    using TSinkController = TNullChannelCountSinkController;

    using TOrderedBatchingAsyncSinkBase::TOrderedBatchingAsyncSinkBase;

    void DoInit(const std::string& /*producerId*/) override
    { }

    TFuture<void> DoDistribute(const std::vector<TOutputMessageConstPtr>& /*messages*/, i64 /*seqNo*/) override
    {
        return OKFuture;
    }
};

YT_FLOW_DEFINE_SINK(TNullChannelCountSink);

////////////////////////////////////////////////////////////////////////////////

struct TStatefulSourceTestState
{
    std::vector<std::string> Events;
    int ListKeysCallCount = 0;
    int GetGroupCallCount = 0;
    THashMap<TStreamId, THashMap<TKey, TExtendedSourcePartitionStatusPtr>> ReceivedPartitionStatuses;
    std::optional<TKey> KeyWithOmittedGroup;
    THashSet<TStreamId> OmittedSourceStreams;
    THashMap<TStreamId, TFutureStreamInflight> FutureInflights;
    bool ListingUnavailable = false;
    int ListedKeyCount = 1;
    //! Overrides #ListedKeyCount with exactly these key indices.
    std::optional<std::vector<int>> ListedKeyIndices;
    THashMap<TStreamId, THashSet<TKey>> ReadAlignmentExcludedKeys;

    void ResetObservation()
    {
        Events.clear();
        ListKeysCallCount = 0;
        GetGroupCallCount = 0;
        ReceivedPartitionStatuses.clear();
    }
};

TStatefulSourceTestState StatefulSourceTestState;

class TStatefulPartitioningSourceController
    : public TRecordingConnectorController<TRandomSourceController>
{
public:
    using TRecordingConnectorController::TRecordingConnectorController;

    std::string GetSourceIdentity() const override
    {
        return "test-identity";
    }

    void UpdatePartitionStatuses(const THashMap<TKey, TExtendedSourcePartitionStatusPtr>& statuses) override
    {
        StatefulSourceTestState.Events.push_back("statuses");
        StatefulSourceTestState.ReceivedPartitionStatuses[GetGlobalStreamId()] = statuses;
    }

    std::optional<TSourceObservation> ObservePartitions(const THashSet<TKey>& ownedKeys) override
    {
        auto observation = TRandomSourceController::ObservePartitions(ownedKeys);
        if (observation) {
            if (StatefulSourceTestState.KeyWithOmittedGroup) {
                observation->Groups.erase(*StatefulSourceTestState.KeyWithOmittedGroup);
            }
            if (const auto* waiting = StatefulSourceTestState.ReadAlignmentExcludedKeys.FindPtr(GetGlobalStreamId())) {
                observation->WaitingForOtherPartitions = *waiting;
            }
        }
        return observation;
    }

    std::optional<THashMap<TKey, IMapNodePtr>> ListKeys() override
    {
        StatefulSourceTestState.Events.push_back("list_keys");
        ++StatefulSourceTestState.ListKeysCallCount;
        if (StatefulSourceTestState.ListingUnavailable) {
            return std::nullopt;
        }

        const auto globalStreamId = GetGlobalStreamId();
        if (StatefulSourceTestState.OmittedSourceStreams.contains(globalStreamId)) {
            return THashMap<TKey, IMapNodePtr>{};
        }

        const auto* receivedStatuses =
            StatefulSourceTestState.ReceivedPartitionStatuses.FindPtr(globalStreamId);
        auto listedKeyIndices = StatefulSourceTestState.ListedKeyIndices.value_or(std::vector<int>{});
        if (!StatefulSourceTestState.ListedKeyIndices) {
            for (int index = 0; index < StatefulSourceTestState.ListedKeyCount; ++index) {
                listedKeyIndices.push_back(index);
            }
        }
        THashMap<TKey, IMapNodePtr> keys;
        for (int index : listedKeyIndices) {
            auto activeSourceSpec = GetEphemeralNodeFactory()->CreateMap();
            activeSourceSpec->AddChild(
                "marker",
                ConvertToNode(receivedStatuses && !receivedStatuses->empty() ? "after_status" : "initial"));
            keys.emplace(MakeKey(index), std::move(activeSourceSpec));
        }
        return keys;
    }

    std::optional<TFutureStreamInflight> GetFutureInflight() override
    {
        StatefulSourceTestState.Events.push_back("future_inflight");
        if (const auto* future = StatefulSourceTestState.FutureInflights.FindPtr(GetContext()->SourceStreamId)) {
            return *future;
        }
        return TRandomSourceController::GetFutureInflight();
    }

    std::string GetGroup(const TKey& /*key*/) override
    {
        StatefulSourceTestState.Events.push_back("get_group");
        ++StatefulSourceTestState.GetGroupCallCount;
        return "group";
    }

private:
    TStreamId GetGlobalStreamId() const
    {
        const auto& context = GetContext();
        return MakeGlobalStreamId(
            context->ComputationId,
            context->SourceStreamId,
            context->ComputationSpec);
    }
};

class TStatefulPartitioningSource
    : public TRandomSource
{
public:
    using TSourceController = TStatefulPartitioningSourceController;
    using TRandomSource::TRandomSource;
};

YT_FLOW_DEFINE_SOURCE(TStatefulPartitioningSource);

////////////////////////////////////////////////////////////////////////////////

//! Fake storage handler. Enough for this test since there's no recovery after restart.
class TStorageHandler : public TPersistedStateStorageHandlerBase<std::string>
{
public:
    using TStorageRow = typename TPersistedStateStorageHandlerBase<std::string>::TStorageRow;

    void Select(TSequenceId, std::vector<TStorageRow>&) override
    { }

    void Execute(std::vector<TStorageRow>&&, const std::vector<TSequenceId>&, bool, const std::vector<TPersistedStateCommitContext*>&) override
    { }
};

constexpr auto InitialTimestamp = TSystemTimestamp(1'784'633'264);

class TPartitioning
    : public ::testing::Test
{
public:
    TIntrusivePtr<TStorageHandler> StorageHandler = New<TStorageHandler>();
    TPersistedStateControlPtr<std::string> PersistedControl;
    TFlowViewPtr FlowView;
    IJobManagerPtr JobManager;
    IStatusProfilerPtr StatusProfiler;
    TPipelineSpecPtr Spec;
    TDynamicPipelineSpecPtr DynamicSpec;
    TComputationId ComputationId = "computation";
    TComputationId SecondComputationId = "second_computation";
    TIntrusivePtr<TFakeVersionProvider> VersionProvider = New<TFakeVersionProvider>(InitialTimestamp.Underlying());

    THashMap<TComputationId, THashMap<TStreamId, TIntrusivePtr<TStatefulPartitioningSourceController>>> Sources;
    THashMap<TComputationId, TIntrusivePtr<TChannelCountSinkController>> Sinks;

    NPartitioning::TComputationPartitioningStatePtr GetPartitioningState(const TJobManagerStatePtr& state) const
    {
        const auto& domain = GetOrCrash(state->Computations, TComputationId(TStateManager::PartitioningStateComputationId));
        auto coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(GetOrCrash(domain, "/v1"));
        return GetOrCrash(coordinator->Computations, ComputationId);
    }

    void Prepare(
        ssize_t numWorkers,
        bool withSink = false,
        bool withSecondSink = false,
        bool withSecondComputation = false,
        bool withStatefulSource = false,
        bool withNonUintKey = false,
        bool withSecondStatefulSource = false,
        bool withNullChannelCountSink = false)
    {
        Spec = New<TPipelineSpec>();
        DynamicSpec = New<TDynamicPipelineSpec>();

        Spec->Computations[ComputationId] = New<TComputationSpec>();
        Spec->Computations[ComputationId]->ComputationClassName = "NYT::NFlow::TPassthroughComputation";
        Spec->Computations[ComputationId]->GroupBySchema = New<NTableClient::TTableSchema>(
            std::vector<NTableClient::TColumnSchema>{withNonUintKey
                    ? NTableClient::TColumnSchema("key", NTableClient::EValueType::String).SetRequired(true)
                    : NTableClient::TColumnSchema("hash", NTableClient::EValueType::Uint64).SetRequired(true)});
        if (withNonUintKey) {
            Spec->Computations[ComputationId]->ExperimentalEnableNonUintKey = true;
        }
        if (withStatefulSource) {
            auto addSource = [&] (const TStreamId& streamId) {
                auto sourceSpec = New<TSourceSpec>();
                sourceSpec->SourceClassName = TypeName<TStatefulPartitioningSource>();
                Spec->Computations[ComputationId]->SourceStreams[streamId] = std::move(sourceSpec);
            };
            addSource("source_stream");
            if (withSecondStatefulSource) {
                addSource("second_source_stream");
            }
        } else {
            Spec->Computations[ComputationId]->InputStreamIds.insert("input_stream");
        }
        Spec->Computations[ComputationId]->OutputStreamIds.insert("output_stream");
        Spec->Computations[ComputationId]->TimerStreams["timer_stream"] = New<TTimerSpec>();
        // The spec postprocessor fills this in production; the controller resolves timer conditions from it.
        auto& timerDependency = Spec->Computations[ComputationId]->StreamsDependency["timer_stream"];
        timerDependency = Spec->Computations[ComputationId]->InputStreamIds;
        for (const auto& streamId : GetKeys(Spec->Computations[ComputationId]->SourceStreams)) {
            timerDependency.insert(streamId);
        }

        if (withSink) {
            Spec->Computations[ComputationId]->Sinks["sink"] = New<TSinkSpec>();
            Spec->Computations[ComputationId]->Sinks["sink"]->SinkClassName = TypeName<TChannelCountSink>();
        }
        if (withSecondSink) {
            Spec->Computations[ComputationId]->Sinks["sink_b"] = New<TSinkSpec>();
            Spec->Computations[ComputationId]->Sinks["sink_b"]->SinkClassName = TypeName<TSecondChannelCountSink>();
        }
        if (withNullChannelCountSink) {
            Spec->Computations[ComputationId]->Sinks["sink_without_topology"] = New<TSinkSpec>();
            Spec->Computations[ComputationId]->Sinks["sink_without_topology"]->SinkClassName =
                TypeName<TNullChannelCountSink>();
        }

        DynamicSpec->JobManager->AsyncBalancing = false;
        DynamicSpec->Computations[ComputationId] = New<TDynamicComputationSpec>();
        DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
            TYsonString(TStringBuf(R""""(
                {
                    "partition_count_double_delay" = 0;
                    "partition_count_half_delay" = 0;
                }
            )"""")));
        if (withStatefulSource) {
            DynamicSpec->Computations[ComputationId]->SourceStreams["source_stream"] = New<TDynamicSourceSpec>();
            if (withSecondStatefulSource) {
                DynamicSpec->Computations[ComputationId]->SourceStreams["second_source_stream"] =
                    New<TDynamicSourceSpec>();
            }
        }
        if (withSink) {
            // Pin the partition count so the sink's channel count is the only thing that can drive
            // a recreation.
            DynamicSpec->Computations[ComputationId]->Parameters->AddChild("desired_partition_count", ConvertToNode(10));
        }

        auto streamSpec = New<TStreamSpec>();
        streamSpec->ClassName = "FakeClassName";
        streamSpec->Schema = ConvertTo<NTableClient::TTableSchemaPtr>(NYson::TYsonString(TStringBuf(R""""(
            [{name="value"; type="string";};]
        )"""")));
        Spec->Streams["output_stream"] = streamSpec;
        if (withSecondComputation) {
            auto secondComputationSpec = CloneYsonStruct(Spec->Computations[ComputationId]);
            secondComputationSpec->OutputStreamIds = {"second_output_stream"};
            Spec->Computations[SecondComputationId] = std::move(secondComputationSpec);
            DynamicSpec->Computations[SecondComputationId] = CloneYsonStruct(
                DynamicSpec->Computations[ComputationId]);
            Spec->Streams["second_output_stream"] = CloneYsonStruct(streamSpec);
        }

        FlowView->State->ExecutionSpec->PipelineSpec->TrySetValue(Spec, VersionProvider);
        FlowView->State->ExecutionSpec->DynamicPipelineSpec->TrySetValue(DynamicSpec, VersionProvider);
        FlowView->State->ExecutionSpec->ExtendedPipelineSpec->TrySetValue(BuildExtendedPipelineSpec(Spec), VersionProvider);
        FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, VersionProvider);
        ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 0u);
        auto context = New<TJobManagerContext>();
        context->Invoker = GetCurrentInvoker();
        context->MainCycleInvoker = GetCurrentInvoker();
        context->PipelinePath = NYPath::TRichYPath::Parse("<cluster=pipeline_cluster>//pipeline/path");
        context->VersionProvider = VersionProvider;
        StatusProfiler = CreateSyncStatusProfiler();
        context->StatusProfiler = StatusProfiler;
        context->VersionProvider = VersionProvider;
        JobManager = CreateJobManager(context, Spec, DynamicSpec, FlowView->State->JobManagerState, /*authenticator*/ nullptr);
        FlowView->CurrentSpec->TrySetValue(Spec, VersionProvider);

        FlowView->State->StartMutation();
        for (ssize_t i = 0; i < numWorkers; i++) {
            auto worker = New<NFlow::TWorker>();
            worker->RpcAddress = Format("worker-%v.net:81", i);
            worker->MonitoringAddress = Format("worker-%v.net:80", i);
            worker->IncarnationId = TIncarnationId(TGuid::Create());
            FlowView->State->Workers[worker->RpcAddress] = worker;
        }
        FlowView->State->CommitMutation();
    }

    //! Persist controller state (as the real controller does via SyncJobManagerState) and rebuild
    //! the job manager from it, emulating leader failover / static-spec change.
    void RecreateJobManager(bool syncState = true, ITimeProviderPtr clock = nullptr)
    {
        if (syncState) {
            FlowView->State->JobManagerState = JobManager->GetState();
        }
        auto context = New<TJobManagerContext>();
        context->Invoker = GetCurrentInvoker();
        context->MainCycleInvoker = GetCurrentInvoker();
        context->PipelinePath = NYPath::TRichYPath::Parse("<cluster=pipeline_cluster>//pipeline/path");
        context->VersionProvider = VersionProvider;
        StatusProfiler = CreateSyncStatusProfiler();
        context->StatusProfiler = StatusProfiler;
        context->VersionProvider = VersionProvider;
        context->TimeProvider = std::move(clock);
        JobManager = CreateJobManager(context, Spec, DynamicSpec, FlowView->State->JobManagerState, /*authenticator*/ nullptr);
    }

    void SetFeedback(double cpuUsage, double memUsage, double messagesPerSecond, double bytesPerSecond)
    {
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            SetPartitionFeedback(partitionId, cpuUsage, memUsage, messagesPerSecond, bytesPerSecond);
        }
    }

    void SetComputationFeedback(
        const TComputationId& computationId,
        double cpuUsage,
        double memUsage,
        double messagesPerSecond,
        double bytesPerSecond)
    {
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            if (partition->ComputationId == computationId) {
                SetPartitionFeedback(partitionId, cpuUsage, memUsage, messagesPerSecond, bytesPerSecond);
            }
        }
    }

    void SetPartitionFeedback(
        const TPartitionId& partitionId,
        double cpuUsage,
        double memUsage,
        double messagesPerSecond,
        double bytesPerSecond)
    {
        auto& partitionJobStatus = FlowView->Feedback->PartitionJobStatuses[partitionId];
        partitionJobStatus = New<TPartitionJobStatus>();
        auto& jobStatus = partitionJobStatus->CurrentJobStatus;
        jobStatus = New<TJobStatus>();

        jobStatus->mutable_performance_metrics()->set_cpu_usage_10m(cpuUsage);
        jobStatus->mutable_performance_metrics()->set_memory_usage_10m(memUsage);

        auto metrics = New<TNodeInputMetrics>();
        metrics->Global.MessagesPerSecond = messagesPerSecond;
        metrics->Global.BytesPerSecond = bytesPerSecond;
        ToProto(jobStatus->mutable_input_metrics(), *metrics);
    }

    void CreatePartitionJobs()
    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        std::vector<TPartitionId> partitionIds;
        for (const auto& [partitionId, partition] : layout->Partitions) {
            partitionIds.push_back(partitionId);
        }
        for (const auto& partitionId : partitionIds) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->PartitionId = partitionId;
            job->WorkerAddress = "worker-0.net:81";
            job->WorkerIncarnationId = GetOrCrash(FlowView->State->Workers, job->WorkerAddress)->IncarnationId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    void SetThroughputFeedback(
        double cpuUsage,
        i64 offered,
        i64 processed,
        i64 capacity,
        i64 sequence,
        i64 readyCount = 0,
        double memoryUsage = 0)
    {
        SetFeedback(cpuUsage, memoryUsage, 0, 0);
        auto now = TInstant::Seconds(FlowView->State->CurrentTimestamp.Underlying());
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            if (!partition->CurrentJobId) {
                continue;
            }
            const auto& status = GetOrCrash(FlowView->Feedback->PartitionJobStatuses, partitionId);
            status->CurrentJobId = partition->CurrentJobId;
            status->CurrentJobStatusUpdateTime = now;
            const auto& job = status->CurrentJobStatus;
            ToProto(job->mutable_job_id(), *partition->CurrentJobId);
            job->set_epoch(FlowView->State->ExecutionSpec->GetEpoch());
            job->set_update_time(now.MicroSeconds());
            job->set_inited_time((now - TDuration::Hours(1)).MicroSeconds());

            auto observation = New<TProcessingObservation>();
            observation->Sequence = sequence;
            observation->SpecGeneration = job->epoch();
            observation->CapturedAt = now;
            observation->ObservationDuration = TDuration::Seconds(1);
            auto elapsed = TDuration::Minutes(sequence);
            observation->ProcessedCount = elapsed.Seconds() * processed;
            observation->ProcessedByteSize = observation->ProcessedCount * 10;
            observation->ProcessingTime = TDuration::MicroSeconds(elapsed.MicroSeconds() * processed / capacity);
            observation->InputWaitingTime = elapsed - observation->ProcessingTime;
            ToProto(job->mutable_processing_observation(), *observation);

            auto node = New<TNodeTraverseData>();
            for (const auto& streamId : {TStreamId("input_stream"), TStreamId("timer_stream")}) {
                auto stream = New<TStreamTraverseData>();
                auto& metrics = stream->InflightMetrics;
                metrics = New<TInflightMetrics>();
                metrics->ReadyCount = streamId == "input_stream" ? readyCount : 0;
                metrics->ReadyByteSize = *metrics->ReadyCount * 10;
                metrics->OfferedCountPerSec = streamId == "input_stream" ? offered : 0;
                metrics->OfferedBytesPerSec = *metrics->OfferedCountPerSec * 10;
                metrics->ProcessedCountPerSec = streamId == "input_stream" ? processed : 0;
                metrics->ProcessedBytesPerSec = *metrics->ProcessedCountPerSec * 10;
                node->Streams[streamId] = stream;
            }
            ToProto(job->mutable_traverse(), *node);
        }
    }

    ssize_t GetExecutingPartitionCount(const TComputationId& computationId) const
    {
        ssize_t result = 0;
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            if (partition->ComputationId == computationId && partition->State == EPartitionState::Executing) {
                ++result;
            }
        }
        return result;
    }

    void SetUp() override
    {
        Reset();
        TStatefulPartitioningSourceController::OnInit = [this] (TRandomSourceController* source) {
            const auto& context = source->GetContext();
            Sources[context->ComputationId][context->SourceStreamId] =
                DynamicPointerCast<TStatefulPartitioningSourceController>(MakeStrong(source));
        };
        TChannelCountSinkController::OnInit = [this] (TSinkControllerBase* sink) {
            Sinks[sink->GetContext()->ComputationId] = DynamicPointerCast<TChannelCountSinkController>(MakeStrong(sink));
        };
    }

    void TearDown() override
    {
        TStatefulPartitioningSourceController::OnInit = {};
        TChannelCountSinkController::OnInit = {};
    }

    void Reset()
    {
        FlowView = New<TFlowView>();
        PersistedControl = New<TPersistedStateControl<std::string>>(StorageHandler);
        FlowView->State->AttachToControl(PersistedControl);
        PersistedControl->Recover();
        FlowView->State->CurrentTimestamp = InitialTimestamp;
        JobManager = nullptr;
    }

    void AdvanceClock()
    {
        ++FlowView->State->CurrentTimestamp.Underlying();
    }

    void RunPartitioning()
    {
        FlowView->Feedback->UpdateTime = TInstant::Seconds(FlowView->State->CurrentTimestamp.Underlying());
        JobManager->BeginIteration(FlowView);
        FlowView->State->StartMutation();
        JobManager->DoPartitioning(FlowView);
        FlowView->State->CommitMutation();
        JobManager->Commit(FlowView);
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TPartitioning, JobManagerDrivesSourceAndSinkLifecycle)
{
    Prepare(1, /*withSink*/ true, /*withSecondSink*/ false, /*withSecondComputation*/ true, /*withStatefulSource*/ true);
    const auto& controllers = JobManager->GetComputationControllers();
    const auto& controller = GetOrCrash(controllers, ComputationId);
    auto source = GetOrCrash(GetOrCrash(Sources, ComputationId), "source_stream");
    auto sink = GetOrCrash(Sinks, ComputationId);
    ASSERT_TRUE(source);
    ASSERT_TRUE(sink);
    source->SubscribeReconfigured(BIND([source = source.Get()] (const TDynamicSourceControllerContextPtr&) {
        source->Calls.push_back("reconfigure");
    }));
    sink->SubscribeReconfigured(BIND([sink = sink.Get()] (const TDynamicSinkControllerContextPtr&) {
        sink->Calls.push_back("reconfigure");
    }));

    JobManager->Reconfigure(DynamicSpec);
    JobManager->GetState();
    JobManager->Commit(FlowView);
    EXPECT_EQ(source->Calls, (std::vector<std::string>{"/sources/source_stream/test-identity", "reconfigure", "sync", "commit"}));
    EXPECT_EQ(sink->Calls, (std::vector<std::string>{"/sinks/sink", "reconfigure", "sync", "commit"}));
    EXPECT_EQ(sink->GetWatermarkState(), FlowView->State->ExecutionSpec->WatermarkState->GetValue());

    sink->SubscribeReconfigured(BIND([] (const TDynamicSinkControllerContextPtr&) {
        THROW_ERROR_EXCEPTION("Injected sink configuration failure");
    }));
    EXPECT_NO_THROW(JobManager->Reconfigure(DynamicSpec));
    EXPECT_TRUE(sink->GetStatus());
    EXPECT_TRUE(JobManager->GetStatus());
    EXPECT_FALSE(controller->GetStatus());
    EXPECT_FALSE(GetOrCrash(controllers, SecondComputationId)->GetStatus());
}

TEST_F(TPartitioning, SinkInitFailureCancelsRetainedConnectors)
{
    ISourceControllerPtr source;
    ISinkControllerPtr sink;
    TStatefulPartitioningSourceController::OnInit = [&] (TRandomSourceController* controller) {
        source = MakeStrong(controller);
    };
    TChannelCountSinkController::OnInit = [&] (TSinkControllerBase* controller) {
        ASSERT_TRUE(source);
        EXPECT_FALSE(source->GetCancelableContext()->IsCanceled());
        sink = MakeStrong(controller);
        EXPECT_FALSE(sink->GetCancelableContext()->IsCanceled());
        THROW_ERROR_EXCEPTION("Injected sink initialization failure");
    };

    EXPECT_THROW_WITH_SUBSTRING(
        Prepare(1, /*withSink*/ true, /*withSecondSink*/ false, /*withSecondComputation*/ false, /*withStatefulSource*/ true),
        "Injected sink initialization failure");

    ASSERT_TRUE(source);
    ASSERT_TRUE(sink);
    EXPECT_TRUE(source->GetCancelableContext()->IsCanceled());
    EXPECT_TRUE(sink->GetCancelableContext()->IsCanceled());
}

TEST_F(TPartitioning, FirstPartitioning)
{
    Prepare(1);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 3u);

    Reset();
    Prepare(10);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);
}

TEST_F(TPartitioning, MalformedPartitionIsInterruptedWithoutBlockingRangeLookup)
{
    Prepare(1);

    auto makeMalformedPartition = [&] (EPartitionState state) {
        auto partition = New<TPartition>();
        partition->PartitionId = TPartitionId(TPartitionId::TUnderlying::Create());
        partition->ComputationId = ComputationId;
        partition->State = state;
        partition->StateEpoch = FlowView->State->ExecutionSpec->GetEpoch();
        partition->StateTimestamp = TInstant::Now();
        return partition;
    };
    auto malformedPartition = makeMalformedPartition(EPartitionState::Executing);
    auto restoredMalformedPartition = makeMalformedPartition(EPartitionState::Interrupting);

    JobManager->BeginIteration(FlowView);
    FlowView->State->StartMutation();
    FlowView->State->ExecutionSpec->Layout->CreatePartition(malformedPartition);
    FlowView->State->ExecutionSpec->Layout->CreatePartition(restoredMalformedPartition);
    JobManager->DoPartitioning(FlowView);
    FlowView->State->CommitMutation();
    JobManager->Commit(FlowView);

    EXPECT_EQ(
        GetOrCrash(FlowView->State->ExecutionSpec->Layout->Partitions, malformedPartition->PartitionId)->State,
        EPartitionState::Interrupting);
    EXPECT_EQ(
        GetOrCrash(FlowView->State->ExecutionSpec->Layout->Partitions, restoredMalformedPartition->PartitionId)->State,
        EPartitionState::Interrupting);

    RunPartitioning();

    EXPECT_EQ(
        GetOrCrash(FlowView->State->ExecutionSpec->Layout->Partitions, malformedPartition->PartitionId)->State,
        EPartitionState::Interrupting);
    EXPECT_EQ(
        GetOrCrash(FlowView->State->ExecutionSpec->Layout->Partitions, restoredMalformedPartition->PartitionId)->State,
        EPartitionState::Interrupting);
}

TEST_F(TPartitioning, RangePartitioningErasesRetiringSourceMarker)
{
    const auto partitionId = TPartitionId(TPartitionId::TUnderlying::Create());
    auto coordinatorState = New<NPartitioning::TPartitioningCoordinatorState>();
    auto computationState = New<NPartitioning::TComputationPartitioningState>();
    computationState->RetiringSourcePartitions.insert(partitionId);
    coordinatorState->Computations[ComputationId] = std::move(computationState);
    FlowView->State->JobManagerState->Computations[TComputationId(TStateManager::PartitioningStateComputationId)]["/v1"] =
        ConvertToYsonString(coordinatorState);

    Prepare(1);

    const auto preparedState = JobManager->GetState();
    const auto preparedCoordinatorState = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
        preparedState->Computations.at(TComputationId(TStateManager::PartitioningStateComputationId)).at("/v1"));
    ASSERT_TRUE(
        GetOrCrash(preparedCoordinatorState->Computations, ComputationId)->RetiringSourcePartitions.contains(partitionId));

    auto sourcePartition = New<TPartition>();
    sourcePartition->PartitionId = partitionId;
    sourcePartition->ComputationId = ComputationId;
    sourcePartition->SourceKey = MakeKey(0);
    sourcePartition->State = EPartitionState::Executing;
    sourcePartition->StateEpoch = FlowView->State->ExecutionSpec->GetEpoch();
    sourcePartition->StateTimestamp = TInstant::Now();
    FlowView->State->StartMutation();
    FlowView->State->ExecutionSpec->Layout->CreatePartition(sourcePartition);
    FlowView->State->CommitMutation();

    RunPartitioning();

    EXPECT_EQ(
        GetOrCrash(FlowView->State->ExecutionSpec->Layout->Partitions, partitionId)->State,
        EPartitionState::Interrupting);
    const auto persistedState = JobManager->GetState();
    const auto restoredCoordinatorState = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
        persistedState->Computations.at(TComputationId(TStateManager::PartitioningStateComputationId)).at("/v1"));
    EXPECT_TRUE(
        GetOrCrash(restoredCoordinatorState->Computations, ComputationId)->RetiringSourcePartitions.empty());
    const auto originalSnapshot = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
        preparedState->Computations.at(TComputationId(TStateManager::PartitioningStateComputationId)).at("/v1"));
    EXPECT_TRUE(GetOrCrash(originalSnapshot->Computations, ComputationId)->RetiringSourcePartitions.contains(partitionId));
}

TEST_F(TPartitioning, LegacyGrowthKeepsItsDelayDuringThroughputWarmup)
{
    Prepare(10, /*withSink*/ false, /*withSecondSink*/ false, /*withSecondComputation*/ true);
    DynamicSpec->JobManager->Partitioning = ConvertTo<TDynamicPartitioningCoordinatorSpecPtr>(
        TYsonString(TStringBuf("{enable_throughput_autoscaler=%true;}")));
    JobManager->Reconfigure(DynamicSpec);
    DynamicSpec->Computations[ComputationId]->Parameters->AddChild(
        "desired_partition_count",
        ConvertToNode(10));
    DynamicSpec->Computations[SecondComputationId]->Parameters->RemoveChild("partition_count_double_delay");
    DynamicSpec->Computations[SecondComputationId]->Parameters->AddChild(
        "partition_count_double_delay",
        ConvertToNode(TDuration::Minutes(20)));
    JobManager->Reconfigure(DynamicSpec);
    RunPartitioning();
    ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 10);
    ASSERT_EQ(GetExecutingPartitionCount(SecondComputationId), 10);

    CreatePartitionJobs();
    auto publish = [&] (i64 sequence) {
        SetThroughputFeedback(/*cpuUsage*/ 0, /*offered*/ 10, /*processed*/ 10, /*capacity*/ 100, sequence);
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            if (partition->ComputationId == SecondComputationId) {
                GetOrCrash(FlowView->Feedback->PartitionJobStatuses, partitionId)->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(NPartitioning::TPartitioningCoordinator::DefaultDesiredAveragePartitionCpuLoad * 2);
            }
        }
    };
    publish(1);
    RunPartitioning();
    FlowView->State->CurrentTimestamp.Underlying() += TDuration::Minutes(1).Seconds();
    publish(2);
    RunPartitioning();
    ASSERT_EQ(GetExecutingPartitionCount(SecondComputationId), 10);

    // Elapsed controller time alone cannot replace committed job observations.
    FlowView->State->CurrentTimestamp.Underlying() += DynamicSpec->JobManager->Partitioning->Throughput->WarmupPeriod.Seconds();
    RunPartitioning();
    EXPECT_EQ(GetExecutingPartitionCount(SecondComputationId), 10);

    publish(5);
    RunPartitioning();
    EXPECT_EQ(GetExecutingPartitionCount(SecondComputationId), 10);
    FlowView->State->CurrentTimestamp.Underlying() += DynamicSpec->JobManager->Partitioning->Throughput->WarmupPeriod.Seconds();
    publish(8);
    RunPartitioning();
    EXPECT_EQ(GetExecutingPartitionCount(SecondComputationId), 10);

    FlowView->State->CurrentTimestamp.Underlying() += TDuration::Minutes(21).Seconds();
    publish(9);
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId == ComputationId) {
            GetOrCrash(FlowView->Feedback->PartitionJobStatuses, partitionId)->CurrentJobStatus->clear_processing_observation();
        }
    }
    RunPartitioning();
    EXPECT_EQ(GetExecutingPartitionCount(SecondComputationId), 20);
}

TEST_F(TPartitioning, ThroughputDownscaleWaitsForHourlyBatchBeforeChangingLayout)
{
    struct TCase
    {
        double PeakCpu;
        double SteadyCpu;
        i64 MemoryUsage;
        i64 ExpectedCount;
    };

    for (const auto& [peakCpu, steadyCpu, memoryUsage, expectedCount] : std::vector<TCase>{
            {0.0, 0.0, 0, 10},
            {0.045, 0.02, 0, 10},
            {0.07, 0.02, 0, 12},
            {0.08, 0.08, 0, 16},
            {0.1, 0.1, 0, 20},
            {0.02, 0.02, 30'000'000, 10},
            {0.02, 0.02, 80'000'000, 16},
         }) {
        SCOPED_TRACE(peakCpu);
        SCOPED_TRACE(memoryUsage);
        Reset();
        Prepare(20);
        DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = true;
        JobManager->Reconfigure(DynamicSpec);
        auto parameters = DynamicSpec->Computations[ComputationId]->Parameters;
        parameters->AddChild("max_partition_count", ConvertToNode(20));
        parameters->AddChild("desired_average_partition_memory_used", ConvertToNode(100'000'000));
        parameters->RemoveChild("partition_count_half_delay");
        parameters->AddChild("partition_count_half_delay", ConvertToNode(TDuration::Minutes(200)));
        JobManager->Reconfigure(DynamicSpec);
        RunPartitioning();
        ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 20);

        CreatePartitionJobs();
        SetThroughputFeedback(peakCpu, /*offered*/ 10, /*processed*/ 10, /*capacity*/ 100, /*sequence*/ 1, /*readyCount*/ 0, memoryUsage);
        RunPartitioning();
        ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 20);

        for (i64 sequence = 2; sequence <= 67 && GetExecutingPartitionCount(ComputationId) == 20; ++sequence) {
            FlowView->State->CurrentTimestamp.Underlying() += TDuration::Minutes(1).Seconds();
            SetThroughputFeedback(steadyCpu, /*offered*/ 10, /*processed*/ 10, /*capacity*/ 100, sequence, /*readyCount*/ 0, memoryUsage);
            RunPartitioning();
            if (sequence <= 60) {
                EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 20);
            }
        }
        EXPECT_EQ(GetExecutingPartitionCount(ComputationId), expectedCount);
    }
}

TEST_F(TPartitioning, CpuDownscaleKeepsReserveWithoutThroughputAutoscaler)
{
    Prepare(20);
    DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = false;
    JobManager->Reconfigure(DynamicSpec);
    RunPartitioning();
    ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 20);

    AdvanceClock();
    SetFeedback(/*cpuUsage*/ 0.02, 0, 0, 0);
    RunPartitioning();
    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 12);
}

TEST_F(TPartitioning, ThroughputMultiplierKeepsIndependentCpuDelay)
{
    for (double cpuUsage : {0.0, 1.0}) {
        Reset();
        Prepare(100);
        DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = true;
        DynamicSpec->JobManager->Partitioning->Throughput->CatchUpPeriod = TDuration::Minutes(30);
        DynamicSpec->Computations[ComputationId]->Parameters->RemoveChild("partition_count_double_delay");
        DynamicSpec->Computations[ComputationId]->Parameters->AddChild(
            "partition_count_double_delay",
            ConvertToNode(TDuration::Minutes(20)));
        JobManager->Reconfigure(DynamicSpec);
        RunPartitioning();
        ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 100);

        FlowView->State->StartMutation();
        for (const auto& [address, worker] : FlowView->State->Workers) {
            worker->VcpuLimit = address == "worker-0.net:81" ? 1000 : 0;
        }
        FlowView->State->CommitMutation();
        CreatePartitionJobs();

        SetThroughputFeedback(cpuUsage, /*offered*/ 100, /*processed*/ 100, /*capacity*/ 100, /*sequence*/ 1, /*readyCount*/ 60'000);
        RunPartitioning();
        ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 100);
        for (i64 sequence = 2; sequence <= 7 && GetExecutingPartitionCount(ComputationId) == 100; ++sequence) {
            FlowView->State->CurrentTimestamp.Underlying() += TDuration::Minutes(1).Seconds();
            SetThroughputFeedback(cpuUsage, /*offered*/ 100, /*processed*/ 100, /*capacity*/ 100, sequence, /*readyCount*/ 60'000);
            RunPartitioning();
        }
        EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 150);
        RunPartitioning();
        EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 150);
    }
}

TEST_F(TPartitioning, RefusedRecalibrationCannotPromoteTheLargerLayout)
{
    Prepare(32);
    DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = true;
    JobManager->Reconfigure(DynamicSpec);
    RunPartitioning();
    ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 32);

    auto persisted = JobManager->GetState();
    auto& domain = persisted->Computations[TComputationId(TStateManager::PartitioningStateComputationId)]["/v1"];
    auto coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(domain);
    auto& feedback = GetOrCrash(coordinator->Computations, ComputationId)->ThroughputAutoscaler;
    feedback.Anchor.emplace();
    feedback.Anchor->PartitionCount = 4;
    feedback.Anchor->Capacity = 3200;
    feedback.Phase = EThroughputSearchPhase::Plateau;
    feedback.ObservedPartitionCount = 32;
    domain = ConvertToYsonString(coordinator);
    FlowView->State->JobManagerState = std::move(persisted);
    DynamicSpec->JobManager->Partitioning->Throughput->ResetGeneration = 1;
    RecreateJobManager(/*syncState*/ false);
    CreatePartitionJobs();

    for (i64 sequence = 1; sequence <= 15; ++sequence) {
        FlowView->State->CurrentTimestamp.Underlying() += TDuration::Minutes(1).Seconds();
        // CPU requires 30 partitions, so the 10% deadband rejects 32 -> 30.
        SetThroughputFeedback(/*cpuUsage*/ 0.09375, /*offered*/ 100, /*processed*/ 100, /*capacity*/ 100, sequence, /*readyCount*/ 60'000);
        RunPartitioning();
        ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 32);
    }
    persisted = JobManager->GetState();
    coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
        GetOrCrash(GetOrCrash(persisted->Computations, TComputationId(TStateManager::PartitioningStateComputationId)), "/v1"));
    const auto& retained = GetOrCrash(coordinator->Computations, ComputationId)->ThroughputAutoscaler;
    ASSERT_TRUE(retained.Anchor);
    EXPECT_EQ(retained.Anchor->PartitionCount, 4);
    EXPECT_EQ(retained.Phase, EThroughputSearchPhase::Recalibrating);
    EXPECT_EQ(retained.PendingPartitionCount, 4);
}

TEST_F(TPartitioning, RestoredProbeRollsBackAndPublishesComputationWarning)
{
    Prepare(16);
    DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = true;
    JobManager->Reconfigure(DynamicSpec);
    RunPartitioning();
    ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 16);

    auto persisted = JobManager->GetState();
    auto& domain = persisted->Computations[TComputationId(TStateManager::PartitioningStateComputationId)]["/v1"];
    auto coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(domain);
    auto& feedback = GetOrCrash(coordinator->Computations, ComputationId)->ThroughputAutoscaler;
    feedback.Anchor.emplace();
    feedback.Anchor->PartitionCount = 4;
    feedback.Anchor->Capacity = 1600;
    feedback.Anchor->BusyPartitionShare = 1;
    feedback.Phase = EThroughputSearchPhase::FirstProbe;
    feedback.PendingPartitionCount = 16;
    feedback.ObservedPartitionCount = 4;
    domain = ConvertToYsonString(coordinator);
    FlowView->State->JobManagerState = std::move(persisted);
    RecreateJobManager(/*syncState*/ false);
    CreatePartitionJobs();

    SetThroughputFeedback(/*cpuUsage*/ 0.025, /*offered*/ 100, /*processed*/ 50, /*capacity*/ 50, /*sequence*/ 1, /*readyCount*/ 60'000);
    RunPartitioning();
    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.empty());
    for (i64 sequence = 2; sequence <= 7 && GetExecutingPartitionCount(ComputationId) == 16; ++sequence) {
        FlowView->State->CurrentTimestamp.Underlying() += TDuration::Minutes(1).Seconds();
        SetThroughputFeedback(/*cpuUsage*/ 0.025, /*offered*/ 100, /*processed*/ 50, /*capacity*/ 50, sequence, /*readyCount*/ 60'000);
        RunPartitioning();
    }
    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 4);
    const auto errorPath = "/partitioning/computation/throughput";
    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.contains(errorPath));

    JobManager->BeginIteration(FlowView);
    JobManager->Commit(FlowView);
    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.contains(errorPath));

    RecreateJobManager();
    RunPartitioning();
    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.contains(errorPath));
    DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = false;
    JobManager->Reconfigure(DynamicSpec);
    RunPartitioning();
    EXPECT_FALSE(StatusProfiler->GetStatus().Errors.contains(errorPath));
    DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = true;
    JobManager->Reconfigure(DynamicSpec);
    RunPartitioning();
    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.contains(errorPath));

    auto parameters = DynamicSpec->Computations[ComputationId]->Parameters;
    parameters->AddChild("desired_partition_count", ConvertToNode(4));
    JobManager->Reconfigure(DynamicSpec);
    RunPartitioning();
    EXPECT_FALSE(StatusProfiler->GetStatus().Errors.contains(errorPath));
    parameters->RemoveChild("desired_partition_count");
    JobManager->Reconfigure(DynamicSpec);
    RunPartitioning();
    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.contains(errorPath));
}

TEST_F(TPartitioning, FailedThroughputPassRestoresStateBeforeSerializationAndUsesCurrentConfig)
{
    for (bool disableBeforeRollback : {false, true}) {
        SCOPED_TRACE(disableBeforeRollback);
        Reset();
        Prepare(16);
        RunPartitioning();
        auto saved = JobManager->GetState();
        const TComputationId domainId(TStateManager::PartitioningStateComputationId);
        auto& domain = saved->Computations[domainId]["/v1"];
        auto coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(domain);
        auto& initial = GetOrCrash(coordinator->Computations, ComputationId)->ThroughputAutoscaler;
        initial.Anchor.emplace();
        initial.Anchor->PartitionCount = 4;
        initial.Anchor->Capacity = 1600;
        initial.Anchor->BusyPartitionShare = 1;
        initial.Phase = EThroughputSearchPhase::FirstProbe;
        initial.PendingPartitionCount = 16;
        initial.ObservedPartitionCount = 4;
        domain = ConvertToYsonString(coordinator);
        FlowView->State->JobManagerState = std::move(saved);
        RecreateJobManager(/*syncState*/ false);
        auto feedback = [&] {
            const auto state = JobManager->GetState();
            const auto coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
                GetOrCrash(GetOrCrash(state->Computations, domainId), "/v1"));
            return GetOrCrash(coordinator->Computations, ComputationId)->ThroughputAutoscaler;
        };
        EXPECT_EQ(feedback().PendingPartitionCount, 16);
        DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = true;
        JobManager->Reconfigure(DynamicSpec);
        CreatePartitionJobs();
        SetThroughputFeedback(/*cpuUsage*/ 0, /*offered*/ 100, /*processed*/ 50, /*capacity*/ 50, /*sequence*/ 1, /*readyCount*/ 60'000);
        FlowView->Feedback->UpdateTime = TInstant::Seconds(FlowView->State->CurrentTimestamp.Underlying());
        auto failedView = FlowView->CopyPtr();
        failedView->State = failedView->State->Clone();
        failedView->EphemeralState = CloneYsonStruct(failedView->EphemeralState);
        JobManager->BeginIteration(FlowView);
        failedView->State->StartMutation();
        JobManager->DoPartitioning(failedView);
        JobManager->DoPartitioning(failedView);
        EXPECT_EQ(feedback().ObservedPartitionCount, 16);
        EXPECT_FALSE(feedback().PendingPartitionCount);

        DynamicSpec = CloneYsonStruct(DynamicSpec);
        DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = !disableBeforeRollback;
        DynamicSpec->JobManager->Partitioning->Throughput->ResetGeneration = 7;
        AdvanceClock();
        FlowView->State->StartMutation();
        FlowView->State->ExecutionSpec->DynamicPipelineSpec->TrySetValue(DynamicSpec, VersionProvider);
        FlowView->State->CommitMutation();
        JobManager->Reconfigure(DynamicSpec);
        JobManager->BeginIteration(FlowView);
        const auto restored = feedback();
        EXPECT_EQ(restored.ObservedPartitionCount, 4);
        EXPECT_EQ(restored.PendingPartitionCount, 16);
        EXPECT_EQ(restored.PipelineResetGeneration, 0);
        ASSERT_TRUE(restored.Anchor);
        EXPECT_EQ(restored.Anchor->PartitionCount, 4);
        if (disableBeforeRollback) {
            RunPartitioning();
            EXPECT_EQ(feedback().PendingPartitionCount, 16);
            DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = true;
            JobManager->Reconfigure(DynamicSpec);
        }
        RunPartitioning();
        EXPECT_EQ(feedback().PipelineResetGeneration, 7);
        JobManager->BeginIteration(FlowView);
        EXPECT_EQ(feedback().PipelineResetGeneration, 7);
    }
}

TEST_F(TPartitioning, ExhaustedExplorationPublishesWarningUntilDemandIsCovered)
{
    for (const auto [processed, withSecondComputation] : {
            std::pair(50, false),
            std::pair(100, false),
            std::pair(50, true),
            std::pair(100, true),
         })
    {
        Reset();
        Prepare(16, /*withSink*/ false, /*withSecondSink*/ false, withSecondComputation);
        DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = true;
        auto parameters = DynamicSpec->Computations[ComputationId]->Parameters;
        parameters->RemoveChild("partition_count_half_delay");
        parameters->AddChild("partition_count_half_delay", ConvertToNode(TDuration::Hours(2)));
        JobManager->Reconfigure(DynamicSpec);
        RunPartitioning();
        ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 16);

        auto persisted = JobManager->GetState();
        auto& domain = persisted->Computations[TComputationId(TStateManager::PartitioningStateComputationId)]["/v1"];
        auto coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(domain);
        auto& feedback = GetOrCrash(coordinator->Computations, ComputationId)->ThroughputAutoscaler;
        feedback.Anchor.emplace();
        feedback.Anchor->PartitionCount = 2;
        feedback.Anchor->Capacity = 1600;
        feedback.Exploration.emplace();
        feedback.Exploration->OriginPartitionCount = 2;
        feedback.Exploration->OriginProcessed = 1600;
        feedback.Exploration->BestProcessed = 1600;
        feedback.Phase = EThroughputSearchPhase::FirstProbe;
        feedback.ObservedPartitionCount = 16;
        domain = ConvertToYsonString(coordinator);
        FlowView->State->JobManagerState = std::move(persisted);
        RecreateJobManager(/*syncState*/ false);
        CreatePartitionJobs();

        for (i64 sequence = 1; sequence <= 12; ++sequence) {
            FlowView->State->CurrentTimestamp.Underlying() += TDuration::Minutes(1).Seconds();
            SetThroughputFeedback(/*cpuUsage*/ 0, sequence <= 8 ? 200 : 100, processed, /*capacity*/ 100, sequence);
            RunPartitioning();
            ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 16);
            if (sequence < 7) {
                continue;
            }
            const auto errors = StatusProfiler->GetStatus().Errors;
            const auto errorPath = "/partitioning/computation/throughput";
            if (sequence <= 8) {
                ASSERT_TRUE(errors.contains(errorPath));
                const auto& error = GetOrCrash(errors, errorPath);
                EXPECT_EQ(error.Attributes().Get<EThroughputSearchPhase>("phase"), processed == 100 ? EThroughputSearchPhase::RatePlateau : EThroughputSearchPhase::ExplorationLimited);
                EXPECT_EQ(error.Attributes().Get<i64>("origin_partition_count"), 2);
                EXPECT_EQ(error.Attributes().Get<double>("best_processed"), 1600);
                if (sequence == 7) {
                    RecreateJobManager();
                }
                if (sequence == 8) {
                    parameters->AddChild("desired_partition_count", ConvertToNode(16));
                    JobManager->Reconfigure(DynamicSpec);
                    RunPartitioning();
                    EXPECT_FALSE(StatusProfiler->GetStatus().Errors.contains(errorPath));
                    parameters->RemoveChild("desired_partition_count");
                    JobManager->Reconfigure(DynamicSpec);
                    RunPartitioning();
                    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.contains(errorPath));
                }
            } else if (sequence == 12) {
                EXPECT_FALSE(errors.contains(errorPath));
            }
        }
        persisted = JobManager->GetState();
        coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
            GetOrCrash(GetOrCrash(persisted->Computations, TComputationId(TStateManager::PartitioningStateComputationId)), "/v1"));
        const auto& exploration = GetOrCrash(coordinator->Computations, ComputationId)->ThroughputAutoscaler.Exploration;
        ASSERT_TRUE(exploration);
        EXPECT_EQ(exploration->OriginPartitionCount, 2);
        EXPECT_EQ(exploration->BestProcessed, 1600);
    }
}

TEST_F(TPartitioning, HardPartitionLimitPublishesWarningWithoutAnExplorationBaseline)
{
    Prepare(16);
    DynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = true;
    auto parameters = DynamicSpec->Computations[ComputationId]->Parameters;
    parameters->AddChild("max_partition_count", ConvertToNode(16));
    JobManager->Reconfigure(DynamicSpec);
    RunPartitioning();
    ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 16);
    CreatePartitionJobs();

    const auto errorPath = "/partitioning/computation/throughput";
    EXPECT_FALSE(StatusProfiler->GetStatus().Errors.contains(errorPath));
    for (i64 sequence = 1; sequence <= 12; ++sequence) {
        FlowView->State->CurrentTimestamp.Underlying() += TDuration::Minutes(1).Seconds();
        SetThroughputFeedback(/*cpuUsage*/ 0, sequence <= 8 ? 200 : 100, /*processed*/ 100, /*capacity*/ 100, sequence);
        RunPartitioning();
        ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 16);
        const auto errors = StatusProfiler->GetStatus().Errors;
        if (sequence >= 7 && sequence <= 8) {
            ASSERT_TRUE(errors.contains(errorPath));
            const auto& error = GetOrCrash(errors, errorPath);
            EXPECT_EQ(error.Attributes().Get<i64>("partition_count"), 16);
            EXPECT_EQ(error.Attributes().Get<i64>("max_partition_count"), 16);
            EXPECT_GT(error.Attributes().Get<double>("demand"), error.Attributes().Get<double>("capacity"));
        } else if (sequence == 12) {
            EXPECT_FALSE(errors.contains(errorPath));
        }
    }
    const auto persisted = JobManager->GetState();
    const auto coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
        GetOrCrash(GetOrCrash(persisted->Computations, TComputationId(TStateManager::PartitioningStateComputationId)), "/v1"));
    EXPECT_FALSE(GetOrCrash(coordinator->Computations, ComputationId)->ThroughputAutoscaler.Exploration);
}

class TRecordingPartitionStatusController
    : public TUniversalComputationController
{
public:
    using TUniversalComputationController::TUniversalComputationController;

    TPartitionStatuses Received;
    IMapNodePtr CustomSpec;
    mutable std::vector<TPartitionPtr> SeenPartitions;

    THashMap<TPartitionId, IMapNodePtr> BuildDynamicPartitionSpec(const std::vector<TPartitionPtr>& partitions) const override
    {
        SeenPartitions = partitions;
        THashMap<TPartitionId, IMapNodePtr> result;
        if (CustomSpec) {
            for (const auto& partition : partitions) {
                result.emplace(partition->PartitionId, CustomSpec);
            }
        }
        return result;
    }

    void UpdatePartitionStatuses(const TPartitionStatuses& statuses) override
    {
        Received = statuses;
    }
};

class TRecordingPartitionStatusComputation
    : public TPassthroughComputation
{
public:
    using TPassthroughComputation::TPassthroughComputation;
    using TComputationController = TRecordingPartitionStatusController;
};

YT_FLOW_DEFINE_COMPUTATION(TRecordingPartitionStatusComputation);

TEST_F(TPartitioning, ForwardsCurrentPartitionStatusWithoutProgress)
{
    Prepare(1);
    GetOrCrash(Spec->Computations, ComputationId)->ComputationClassName = TypeName<TRecordingPartitionStatusComputation>();
    RecreateJobManager(/*syncState*/ false);
    RunPartitioning();
    CreatePartitionJobs();

    const auto& execution = FlowView->State->ExecutionSpec;
    ASSERT_GT(execution->Layout->Partitions.size(), 1u);
    const auto& [id, partition] = *execution->Layout->Partitions.begin();
    ASSERT_FALSE(partition->SourceKey);
    auto& feedback = FlowView->Feedback->PartitionJobStatuses[id];
    feedback = New<TPartitionJobStatus>();
    auto& report = feedback->CurrentJobStatus;
    report = New<TJobStatus>();
    feedback->CurrentJobStatusUpdateTime = TInstant::Now();
    ToProto(report->mutable_job_id(), *partition->CurrentJobId);
    report->set_epoch(execution->GetEpoch());
    report->mutable_partition_status()->set_computation_status("{custom_field=42;}");

    auto* controller = dynamic_cast<TRecordingPartitionStatusController*>(GetOrCrash(JobManager->GetComputationControllers(), ComputationId).Get());
    ASSERT_TRUE(controller);
    JobManager->UpdatePartitionStatuses(FlowView);
    ASSERT_EQ(controller->Received.size(), 1u);
    EXPECT_EQ(controller->Received.front().first, partition);
    EXPECT_EQ(controller->Received.front().second->ComputationStatus->GetChildValueOrThrow<int>("custom_field"), 42);

    report->mutable_partition_status()->set_computation_status("{broken=");
    report->mutable_partition_status()->set_active_source_status("{marker=1;}");
    JobManager->UpdatePartitionStatuses(FlowView);
    ASSERT_EQ(controller->Received.size(), 1u);
    EXPECT_FALSE(controller->Received.front().second->ComputationStatus);
    ASSERT_TRUE(controller->Received.front().second->ActiveSourceStatus);
    EXPECT_EQ((*controller->Received.front().second->ActiveSourceStatus)->GetChildValueOrThrow<int>("marker"), 1);

    report->clear_partition_status();
    JobManager->UpdatePartitionStatuses(FlowView);
    EXPECT_TRUE(controller->Received.empty());
    report->mutable_partition_status()->set_computation_status("{custom_field=42;}");

    feedback->CurrentJobStatusUpdateTime = TInstant::Zero();
    JobManager->UpdatePartitionStatuses(FlowView);
    EXPECT_TRUE(controller->Received.empty());

    feedback->CurrentJobStatusUpdateTime = TInstant::Now();
    ToProto(report->mutable_job_id(), TJobId(TGuid::Create()));
    JobManager->UpdatePartitionStatuses(FlowView);
    EXPECT_TRUE(controller->Received.empty());
}

TEST_F(TPartitioning, BuildsCustomSpecsForNewSourcePartitionsAndClearsOmittedOverrides)
{
    StatefulSourceTestState = {};
    Prepare(1, /*withSink*/ false, /*withSecondSink*/ false, /*withSecondComputation*/ false, /*withStatefulSource*/ true);
    GetOrCrash(Spec->Computations, ComputationId)->ComputationClassName = TypeName<TRecordingPartitionStatusComputation>();
    RecreateJobManager(/*syncState*/ false);
    auto controller = DynamicPointerCast<TRecordingPartitionStatusController>(GetOrCrash(JobManager->GetComputationControllers(), ComputationId));
    ASSERT_TRUE(controller);
    controller->CustomSpec = ConvertTo<IMapNodePtr>(TYsonStringBuf("{custom=42;}"));
    RunPartitioning();

    ASSERT_EQ(controller->SeenPartitions.size(), 1u);
    const auto partition = controller->SeenPartitions.front();
    EXPECT_FALSE(partition->CurrentJobId);
    const auto& envelope = FlowView->EphemeralState->GetPartitionState(partition->PartitionId)->DynamicPartitionSpec;
    ASSERT_TRUE(envelope->ActiveSource);
    EXPECT_EQ(envelope->ComputationPartitionSpec->GetChildValueOrThrow<int>("custom"), 42);
    EXPECT_FALSE(controller->CustomSpec->FindChild("active_source"));

    controller->CustomSpec.Reset();
    RunPartitioning();
    EXPECT_FALSE(envelope->ComputationPartitionSpec->FindChild("custom"));
    EXPECT_TRUE(envelope->ActiveSource);
}

class TPartitionFeedbackTest
    : public TPartitioning
    , public ::testing::WithParamInterface<EProgressMode>
{ };

TEST_P(TPartitionFeedbackTest, WaitsForSourceAfterControllerRestart)
{
    StatefulSourceTestState = {};
    Prepare(1, /*withSink*/ false, /*withSecondSink*/ false, /*withSecondComputation*/ false, /*withStatefulSource*/ true);
    Spec->ExperimentalProgressMode = GetParam();
    DynamicSpec->JobManager->RebalanceSyncPeriod = TDuration::MilliSeconds(10);
    RecreateJobManager(/*syncState*/ false);
    RunPartitioning();
    auto& partitions = FlowView->State->ExecutionSpec->Layout->Partitions;
    ASSERT_EQ(partitions.size(), 1u);
    const auto id = partitions.begin()->first;
    ASSERT_TRUE(GetOrCrash(partitions, id)->SourceKey);

    FlowView->EphemeralState->Partitions.clear();
    RecreateJobManager();
    StatefulSourceTestState.ListingUnavailable = true;
    RunPartitioning();
    ASSERT_EQ(partitions.size(), 1u);
    EXPECT_EQ(GetOrCrash(partitions, id)->State, EPartitionState::Executing);
    const auto& spec = FlowView->EphemeralState->GetPartitionState(id)->DynamicPartitionSpec;
    EXPECT_FALSE(spec->ComputationPartitionSpec);
    EXPECT_FALSE(spec->ActiveSource);

    auto distribute = [&] {
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
    };
    distribute();
    EXPECT_FALSE(GetOrCrash(partitions, id)->CurrentJobId);

    StatefulSourceTestState.ListingUnavailable = false;
    RunPartitioning();
    ASSERT_EQ(partitions.size(), 1u);
    ASSERT_TRUE(partitions.contains(id));
    ASSERT_TRUE(spec->ComputationPartitionSpec);
    ASSERT_TRUE(spec->ActiveSource);
    EXPECT_EQ(spec->ActiveSource->GetChildValueOrThrow<std::string>("marker"), "initial");
    distribute();
    ASSERT_TRUE(GetOrCrash(partitions, id)->CurrentJobId);
    const auto& job = GetOrCrash(FlowView->State->ExecutionSpec->Layout->Jobs, *GetOrCrash(partitions, id)->CurrentJobId);
    EXPECT_EQ(job->WorkerAddress, "worker-0.net:81");

    const auto accepted = spec->ActiveSource;
    StatefulSourceTestState.ListingUnavailable = true;
    RunPartitioning();
    EXPECT_EQ(GetOrCrash(partitions, id)->State, EPartitionState::Executing);
    EXPECT_TRUE(spec->ComputationPartitionSpec);
    EXPECT_EQ(spec->ActiveSource, accepted);
}

TEST_P(TPartitionFeedbackTest, SinkKeepsCurrentJobFeedbackAcrossLayoutChanges)
{
    StatefulSourceTestState = {};
    StatefulSourceTestState.ListedKeyCount = 2;
    Prepare(1, /*withSink*/ true, /*withSecondSink*/ false, /*withSecondComputation*/ false, /*withStatefulSource*/ true);
    Spec->ExperimentalProgressMode = GetParam();
    GetOrCrash(Spec->Computations, ComputationId)->ComputationClassName = TypeName<TRecordingPartitionStatusComputation>();
    RecreateJobManager(/*syncState*/ false);
    RunPartitioning();
    CreatePartitionJobs();

    const auto& execution = FlowView->State->ExecutionSpec;
    auto& partitions = execution->Layout->Partitions;
    ASSERT_EQ(partitions.size(), 2u);
    auto it = partitions.begin();
    const auto partition = it->second;
    const auto otherJobId = *(++it)->second->CurrentJobId;

    auto report = New<TJobStatus>();
    ToProto(report->mutable_job_id(), *partition->CurrentJobId);
    report->set_epoch(execution->GetEpoch());
    (*report->mutable_partition_status()->mutable_sink_statuses())["sink"] = "{first_write_time=42;}";
    auto feedback = New<TPartitionJobStatus>();
    feedback->CurrentJobStatus = report;
    feedback->CurrentJobStatusUpdateTime = TInstant::Now();
    FlowView->Feedback->PartitionJobStatuses[partition->PartitionId] = feedback;

    auto controller = DynamicPointerCast<TRecordingPartitionStatusController>(GetOrCrash(JobManager->GetComputationControllers(), ComputationId));
    ASSERT_TRUE(controller);
    JobManager->UpdatePartitionStatuses(FlowView);
    ASSERT_EQ(controller->Received.size(), 1u);

    FlowView->State->StartMutation();
    execution->Layout->RemoveJob(otherJobId, EJobFinishReason::Rebalanced);
    FlowView->State->CommitMutation();
    ASSERT_GT(execution->GetEpoch(), report->epoch());
    JobManager->UpdatePartitionStatuses(FlowView);
    EXPECT_TRUE(controller->Received.empty());
    ASSERT_EQ(ReceivedSinkStatuses.size(), 1u);
    EXPECT_EQ(GetOrCrash(ReceivedSinkStatuses, *partition->SourceKey).Status->GetChildValueOrThrow<int>("first_write_time"), 42);

    feedback->CurrentJobStatusUpdateTime = TInstant::Zero();
    JobManager->UpdatePartitionStatuses(FlowView);
    EXPECT_TRUE(ReceivedSinkStatuses.empty());
}

TEST_P(TPartitionFeedbackTest, AppliesSinkReportsAndSourceGroupsInTheSameIteration)
{
    StatefulSourceTestState = {};
    ReceivedSinkStatuses.clear();
    Prepare(1, /*withSink*/ true, /*withSecondSink*/ false, /*withSecondComputation*/ false, /*withStatefulSource*/ true);
    Spec->ExperimentalProgressMode = GetParam();
    auto generator = New<TWatermarkGeneratorSpec>();
    generator->UnavailablePartitionGroups->MinAvailableGroups = 0;
    generator->UnavailablePartitionGroups->MaxUnavailableGroups = 1;
    GetOrCrash(Spec->Computations, ComputationId)->WatermarkStrategy->WatermarkGenerator = std::move(generator);
    RecreateJobManager(/*syncState*/ false, New<TFakeTimeProvider>());
    RunPartitioning();
    CreatePartitionJobs();

    const auto& execution = FlowView->State->ExecutionSpec;
    ASSERT_EQ(execution->Layout->Partitions.size(), 1u);
    const auto& [id, partition] = *execution->Layout->Partitions.begin();
    const auto& spec = GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, ComputationId);
    const auto epoch = execution->GetEpoch();
    auto status = New<TJobStatus>();
    ToProto(status->mutable_job_id(), *partition->CurrentJobId);
    status->set_epoch(epoch);
    (*status->mutable_partition_status()->mutable_sink_statuses())["sink"] = "{first_write_time=42;}";
    auto feedback = New<TPartitionJobStatus>();
    feedback->CurrentJobStatusUpdateTime = TInstant::Now();
    feedback->CurrentJobId = partition->CurrentJobId;
    feedback->CurrentJobStatus = status;
    TJobInflightPoints points;
    if (GetParam() == EProgressMode::Traverse) {
        auto completed = MakeCompletedPartitionTraverseData(epoch, FlowView->State->CurrentTimestamp, spec);
        GetOrCrash(completed->Node->Streams, TStreamId("source_stream"))->InflightMetrics->UnavailableTimestamp =
            FlowView->State->CurrentTimestamp;
        ToProto(status->mutable_traverse(), *completed->Node);
        feedback->LastTraverseData = TTraverseSnapshot(status);
    } else {
        auto point = New<TInflightPoint>();
        point->Epoch = epoch;
        point->CommitTimestamp = NTransactionClient::TTimestamp(1);
        for (const auto& streamId : spec->AllStreamIds) {
            point->Bounds.emplace(streamId, TStreamInflightBounds{});
            GetOrCreateJobStream(status->mutable_stream_reports(), streamId.Underlying()).mutable_inflight_metrics();
        }
        GetOrCreateJobStream(status->mutable_stream_reports(), "source_stream").mutable_inflight_metrics()->set_unavailable_timestamp(FlowView->State->CurrentTimestamp.Underlying());
        SetInflightHistory(status.Get(), std::array{point});
        points[*partition->CurrentJobId].push_back({std::move(point)});
    }
    FlowView->Feedback->PartitionJobStatuses[id] = std::move(feedback);

    JobManager->BeginIteration(FlowView);
    FlowView->State->StartMutation();
    JobManager->UpdatePartitionStatuses(FlowView);
    ASSERT_EQ(ReceivedSinkStatuses.size(), 1u);
    const auto& sink = GetOrCrash(ReceivedSinkStatuses, *partition->SourceKey);
    EXPECT_EQ(sink.Status->GetChildValueOrThrow<int>("first_write_time"), 42);
    StatefulSourceTestState.ResetObservation();
    JobManager->AggregateTraverseData(FlowView, points);
    EXPECT_EQ(StatefulSourceTestState.Events, (std::vector<std::string>{"statuses", "list_keys", "get_group", "future_inflight"}));
    JobManager->DoPartitioning(FlowView);
    EXPECT_EQ(StatefulSourceTestState.ListKeysCallCount, 1);
    EXPECT_TRUE(GetOrCrash(GetOrCrash(Sources, ComputationId), "source_stream")->GetContext()->GetGroupProfiler.Run("group")->IsMuted());
    FlowView->State->CommitMutation();
    JobManager->Commit(FlowView);
}

TEST_P(TPartitionFeedbackTest, TimerCountCriterionIgnoresPagedStorage)
{
    for (auto backend : {ETimerStoreBackend::InMemory, ETimerStoreBackend::Paged}) {
        for (bool explicitLimit : {false, true}) {
            SCOPED_TRACE(Format("Backend: %v, explicit limit: %v", backend, explicitLimit));
            Reset();
            Prepare(/*numWorkers*/ 1);
            Spec->ExperimentalProgressMode = GetParam();
            Spec->Computations[ComputationId]->TimerStoreBackend = backend;
            auto parameters = DynamicSpec->Computations[ComputationId]->Parameters;
            parameters->AddChild("min_partition_count", ConvertToNode(2));
            parameters->AddChild("desired_partition_count", ConvertToNode(3));

            if (explicitLimit) {
                parameters->AddChild("desired_average_partition_timer_count", ConvertToNode(4));
            }

            RecreateJobManager();
            RunPartitioning();
            ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 3);
            parameters->RemoveChild("desired_partition_count");
            JobManager->Reconfigure(DynamicSpec);
            AdvanceClock();

            const double cpuLimit = NPartitioning::TPartitioningCoordinator::DefaultDesiredAveragePartitionCpuLoad;
            SetFeedback(cpuLimit, /*memUsage*/ 0, /*messagesPerSecond*/ 0, /*bytesPerSecond*/ 0);

            for (const auto& [_, partitionStatus] : FlowView->Feedback->PartitionJobStatuses) {
                const auto& status = partitionStatus->CurrentJobStatus;
                auto& timer = GetOrCreateJobStream(status->mutable_stream_reports(), "timer_stream");
                timer.mutable_inflight_metrics()->set_count(explicitLimit ? 20 : 100'000);
                GetOrCreateJobStream(status->mutable_traverse()->mutable_streams(), "timer_stream") = timer;
            }

            RunPartitioning();

            if (backend == ETimerStoreBackend::Paged) {
                EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 3);
                AdvanceClock();
                SetFeedback(2 * cpuLimit, /*memUsage*/ 0, /*messagesPerSecond*/ 0, /*bytesPerSecond*/ 0);
                RunPartitioning();
                EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 6);
            } else {
                EXPECT_GT(GetExecutingPartitionCount(ComputationId), 3);
            }
        }
    }
}

INSTANTIATE_TEST_SUITE_P(BothModes, TPartitionFeedbackTest, ::testing::Values(EProgressMode::Traverse, EProgressMode::InflightWindows));

TEST_F(TPartitioning, LiveSourceSuppressionPrecedesSingleSnapshotAndUpdatesActiveSpec)
{
    StatefulSourceTestState = {};
    Prepare(
        1,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true);

    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);

    const auto& [partitionId, partition] = *FlowView->State->ExecutionSpec->Layout->Partitions.begin();
    ASSERT_TRUE(partition->SourceKey);
    auto watermarkGenerator = New<TWatermarkGeneratorSpec>();
    watermarkGenerator->UnavailablePartitionGroups = New<TUnavailablePartitionGroupsSpec>();
    watermarkGenerator->UnavailablePartitionGroups->MaxUnavailableGroups = 1;
    watermarkGenerator->UnavailablePartitionGroups->MinAvailableGroups = 0;
    Spec->Computations[ComputationId]->WatermarkStrategy->WatermarkGenerator =
        std::move(watermarkGenerator);

    auto jobStatus = New<TPartitionJobStatus>();
    jobStatus->LastPartitionStatus = New<TSavedPartitionStatus>();
    jobStatus->LastPartitionStatus->set_active_source_status("{}");
    auto completed = MakeCompletedPartitionTraverseData(
        FlowView->State->ExecutionSpec->GetEpoch(),
        FlowView->State->CurrentTimestamp,
        FlowView->State->ExecutionSpec->ExtendedPipelineSpec->GetValue()->Computations.at(ComputationId));
    auto& sourceMetrics = GetOrCrash(completed->Node->Streams, TStreamId("source_stream"))->InflightMetrics;
    sourceMetrics->UnavailableTimestamp = FlowView->State->CurrentTimestamp;
    jobStatus->LastTraverseData = TTraverseSnapshot::FromNode(*completed->Node);
    FlowView->Feedback->PartitionJobStatuses[partitionId] = std::move(jobStatus);

    JobManager->BeginIteration(FlowView);
    FlowView->State->StartMutation();
    JobManager->AggregateTraverseData(FlowView);
    FlowView->State->CommitMutation();

    completed->Node->ReportTime = ZeroSystemTimestamp;
    sourceMetrics->UnavailableTimestamp.reset();
    GetOrCrash(FlowView->Feedback->PartitionJobStatuses, partitionId)->LastTraverseData = TTraverseSnapshot::FromNode(*completed->Node);
    JobManager->BeginIteration(FlowView);
    FlowView->State->StartMutation();
    JobManager->AggregateTraverseData(FlowView);
    FlowView->State->CommitMutation();

    StatefulSourceTestState.ResetObservation();
    RunPartitioning();

    EXPECT_EQ(
        StatefulSourceTestState.Events,
        (std::vector<std::string>{"statuses", "list_keys", "get_group", "future_inflight"}));
    EXPECT_TRUE(GetOrCrash(GetOrCrash(Sources, ComputationId), "source_stream")->GetContext()->GetGroupProfiler.Run("group")->IsMuted());
    EXPECT_EQ(StatefulSourceTestState.ListKeysCallCount, 1);
    EXPECT_EQ(StatefulSourceTestState.GetGroupCallCount, 1);
    const auto& dynamicPartitionSpec = FlowView->EphemeralState->GetPartitionState(partitionId)->DynamicPartitionSpec;
    ASSERT_TRUE(dynamicPartitionSpec);
    const auto activeSourceSpec = dynamicPartitionSpec->ActiveSource;
    EXPECT_EQ(activeSourceSpec->GetChildValueOrThrow<std::string>("marker"), "after_status");
    EXPECT_TRUE(dynamicPartitionSpec->AvailabilityGroupUnavailable);
    EXPECT_FALSE(dynamicPartitionSpec->ComputationPartitionSpec->FindChild("availability_group_unavailable"));

    RecreateJobManager();
    FlowView->EphemeralState->Partitions.clear();
    RunPartitioning();
    const auto& restartedSpec = FlowView->EphemeralState->GetPartitionState(partitionId)->DynamicPartitionSpec;
    ASSERT_TRUE(restartedSpec->AvailabilityGroupUnavailable);
    const auto computationSpec = restartedSpec->ComputationPartitionSpec;
    completed->Node->ReportTime = FlowView->State->CurrentTimestamp;
    GetOrCrash(FlowView->Feedback->PartitionJobStatuses, partitionId)->LastTraverseData = TTraverseSnapshot::FromNode(*completed->Node);
    JobManager->BeginIteration(FlowView);
    FlowView->State->StartMutation();
    JobManager->AggregateTraverseData(FlowView);
    FlowView->State->CommitMutation();
    RunPartitioning();
    EXPECT_FALSE(restartedSpec->AvailabilityGroupUnavailable);
    EXPECT_EQ(restartedSpec->ComputationPartitionSpec, computationSpec);
    EXPECT_FALSE(GetOrCrash(GetOrCrash(Sources, ComputationId), "source_stream")->GetContext()->GetGroupProfiler.Run("group")->IsMuted());

    auto saved = JobManager->GetState();
    saved->Computations[ComputationId]["/partitioning/v0"] =
        TYsonString(TStringBuf(R"({suppressed_availability_groups_by_source={source_stream=["group"]}})"));
    FlowView->State->JobManagerState = std::move(saved);
    RecreateJobManager(/*syncState*/ false);
    FlowView->EphemeralState->Partitions.clear();
    RunPartitioning();
    EXPECT_FALSE(FlowView->EphemeralState->GetPartitionState(partitionId)->DynamicPartitionSpec->AvailabilityGroupUnavailable);
    EXPECT_FALSE(GetOrCrash(GetOrCrash(Sources, ComputationId), "source_stream")->GetContext()->GetGroupProfiler.Run("group")->IsMuted());
}

TEST_F(TPartitioning, OutputCombinesFutureBoundsFromBothSources)
{
    StatefulSourceTestState = {};
    StatefulSourceTestState.ListedKeyCount = 0;
    auto& empty = StatefulSourceTestState.FutureInflights["source_stream"].Bounds;
    empty.Empty = true;
    empty.MinEventTimestamp = TSystemTimestamp(80);
    auto& suspended = StatefulSourceTestState.FutureInflights["second_source_stream"].Bounds;
    suspended.Suspended = true;
    suspended.MinEventTimestamp = TSystemTimestamp(90);
    Prepare(
        1,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true,
        /*withNonUintKey*/ false,
        /*withSecondStatefulSource*/ true);
    const auto& spec = GetOrCrash(Spec->Computations, ComputationId);
    spec->TimerStreams.clear();
    spec->StreamsDependency.clear();
    spec->StreamsDependency["output_stream"] = {"source_stream", "second_source_stream"};
    FlowView->State->ExecutionSpec->ExtendedPipelineSpec->TrySetValue(BuildExtendedPipelineSpec(Spec), VersionProvider);
    RecreateJobManager(/*syncState*/ false);
    JobManager->BeginIteration(FlowView);
    JobManager->AggregateTraverseData(FlowView);

    const auto& node = GetOrCrash(FlowView->State->TraverseData->Computations, ComputationId);
    const auto& output = GetOrCrash(node->Streams, TStreamId("output_stream"));
    EXPECT_EQ(output->State, EStreamState::Drained);
    EXPECT_EQ(output->EventWatermark, TSystemTimestamp(80));
}

TEST_F(TPartitioning, SourcePartitionStatusesAreDemultiplexedExactly)
{
    StatefulSourceTestState = {};
    Prepare(
        1,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true,
        /*withNonUintKey*/ false,
        /*withSecondStatefulSource*/ true);

    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 2u);

    struct TExpectedStatus
    {
        TKey LocalKey;
        EPartitionState PartitionState;
        std::string Marker;
    };

    THashMap<TStreamId, TExpectedStatus> expectedStatuses;
    std::vector<std::pair<TPartitionId, TKey>> sourcePartitions;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        ASSERT_TRUE(partition->SourceKey);
        sourcePartitions.emplace_back(partitionId, *partition->SourceKey);
    }

    const auto& computationSpec = Spec->Computations.at(ComputationId);
    FlowView->State->StartMutation();
    for (const auto& [partitionId, sourceKey] : sourcePartitions) {
        auto [localStreamId, localKey] = SplitUniversalPartitionKey(sourceKey);
        const auto globalStreamId = MakeGlobalStreamId(ComputationId, localStreamId, computationSpec);
        const auto partitionState = localStreamId == TStreamId("source_stream")
            ? EPartitionState::Completing
            : EPartitionState::Completed;
        const auto marker = Format("status-for-%v", globalStreamId);

        FlowView->State->ExecutionSpec->Layout->UpdatePartition(
            partitionId,
            partitionState,
            FlowView->State->ExecutionSpec->GetEpoch(),
            TInstant::Now());

        auto activeSourceStatus = GetEphemeralNodeFactory()->CreateMap();
        activeSourceStatus->AddChild("marker", ConvertToNode(marker));
        auto partitioningStatus = New<TComputationPartitionStatus>();
        partitioningStatus->ActiveSourceStatus = std::move(activeSourceStatus);
        auto jobStatus = New<TPartitionJobStatus>();
        jobStatus->LastPartitionStatus = New<TSavedPartitionStatus>();
        ToProto(jobStatus->LastPartitionStatus.Get(), *partitioningStatus);
        FlowView->Feedback->PartitionJobStatuses[partitionId] = std::move(jobStatus);

        EmplaceOrCrash(
            expectedStatuses,
            globalStreamId,
            TExpectedStatus{
                .LocalKey = std::move(localKey),
                .PartitionState = partitionState,
                .Marker = marker,
            });
    }
    FlowView->State->CommitMutation();

    StatefulSourceTestState.ResetObservation();
    RunPartitioning();

    ASSERT_EQ(StatefulSourceTestState.ReceivedPartitionStatuses.size(), 2u);
    for (const auto& [globalStreamId, expected] : expectedStatuses) {
        const auto& statuses = StatefulSourceTestState.ReceivedPartitionStatuses.at(globalStreamId);
        ASSERT_EQ(statuses.size(), 1u);
        const auto& status = statuses.at(expected.LocalKey);
        ASSERT_TRUE(status);
        EXPECT_EQ(status->PartitionState, expected.PartitionState);
        ASSERT_TRUE(status->PartitionStatus);
        EXPECT_EQ(
            status->PartitionStatus->GetChildValueOrThrow<std::string>("marker"),
            expected.Marker);
    }
}

TEST_F(TPartitioning, SourceDynamicSpecContainsBlockedOutputStreams)
{
    StatefulSourceTestState = {};
    Prepare(
        1,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true);

    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    const auto [partitionId, partition] = *FlowView->State->ExecutionSpec->Layout->Partitions.begin();

    auto interruptingPartition = CloneYsonStruct(partition);
    interruptingPartition->PartitionId = TPartitionId(TPartitionId::TUnderlying::Create());
    interruptingPartition->CurrentJobId.reset();
    interruptingPartition->State = EPartitionState::Interrupting;
    interruptingPartition->StateEpoch = FlowView->State->ExecutionSpec->GetEpoch();
    interruptingPartition->StateTimestamp = TInstant::Now();
    const auto interruptingId = interruptingPartition->PartitionId;
    FlowView->State->StartMutation();
    FlowView->State->ExecutionSpec->Layout->CreatePartition(std::move(interruptingPartition));
    FlowView->State->CommitMutation();

    RunPartitioning();

    const auto& dynamicPartitionSpec =
        FlowView->EphemeralState->GetPartitionState(partitionId)->DynamicPartitionSpec;
    ASSERT_TRUE(dynamicPartitionSpec->ComputationPartitionSpec);
    EXPECT_EQ(dynamicPartitionSpec->BlockedOutputStreams, THashSet<TStreamId>{TStreamId("output_stream")});
    const auto computationSpec = dynamicPartitionSpec->ComputationPartitionSpec;
    EXPECT_TRUE(dynamicPartitionSpec->ActiveSource);
    EXPECT_FALSE(computationSpec->FindChild("blocked_output_streams"));

    FlowView->State->StartMutation();
    FlowView->State->ExecutionSpec->Layout->UpdatePartition(
        interruptingId,
        EPartitionState::Interrupted,
        FlowView->State->ExecutionSpec->GetEpoch(),
        TInstant::Now());
    FlowView->State->CommitMutation();
    RunPartitioning();

    const auto& unblockedSpec = FlowView->EphemeralState->GetPartitionState(partitionId)->DynamicPartitionSpec;
    EXPECT_TRUE(unblockedSpec->BlockedOutputStreams.empty());
    EXPECT_EQ(unblockedSpec->ComputationPartitionSpec, computationSpec);
}

TEST_F(TPartitioning, DisappearedSourcePartitionCompletesThenIsRemoved)
{
    StatefulSourceTestState = {};
    Prepare(
        1,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true);

    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    const auto partitionId = FlowView->State->ExecutionSpec->Layout->Partitions.begin()->first;
    const auto& partition = FlowView->State->ExecutionSpec->Layout->Partitions.at(partitionId);
    ASSERT_EQ(partition->State, EPartitionState::Executing);

    const auto sourceStreamId = MakeGlobalStreamId(
        ComputationId,
        TStreamId("source_stream"),
        Spec->Computations.at(ComputationId));
    StatefulSourceTestState.OmittedSourceStreams.insert(sourceStreamId);
    RunPartitioning();

    const auto& completingPartition =
        FlowView->State->ExecutionSpec->Layout->Partitions.at(partitionId);
    EXPECT_EQ(completingPartition->State, EPartitionState::Completing);
    const auto& dynamicPartitionSpec =
        FlowView->EphemeralState->GetPartitionState(partitionId)->DynamicPartitionSpec;
    ASSERT_TRUE(dynamicPartitionSpec->ComputationPartitionSpec);
    ASSERT_TRUE(dynamicPartitionSpec->ActiveSource);
    EXPECT_TRUE(dynamicPartitionSpec->ActiveSource->GetChildren().empty());

    RecreateJobManager();
    StatefulSourceTestState.OmittedSourceStreams.erase(sourceStreamId);
    RunPartitioning();

    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_EQ(
        FlowView->State->ExecutionSpec->Layout->Partitions.at(partitionId)->State,
        EPartitionState::Completing);
    const auto& reappearedDynamicPartitionSpec =
        FlowView->EphemeralState->GetPartitionState(partitionId)->DynamicPartitionSpec;
    ASSERT_TRUE(reappearedDynamicPartitionSpec->ActiveSource);
    EXPECT_TRUE(reappearedDynamicPartitionSpec->ActiveSource->GetChildren().empty());

    FlowView->State->StartMutation();
    FlowView->State->ExecutionSpec->Layout->UpdatePartition(
        partitionId,
        EPartitionState::Completed,
        FlowView->State->ExecutionSpec->GetEpoch(),
        TInstant::Now());
    FlowView->State->CommitMutation();

    auto failedFlowView = FlowView->CopyPtr();
    failedFlowView->State = failedFlowView->State->Clone();
    failedFlowView->EphemeralState = CloneYsonStruct(failedFlowView->EphemeralState);
    JobManager->BeginIteration(FlowView);
    failedFlowView->State->StartMutation();
    JobManager->DoPartitioning(failedFlowView);

    ASSERT_EQ(failedFlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_FALSE(failedFlowView->State->ExecutionSpec->Layout->Partitions.contains(partitionId));

    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_FALSE(FlowView->State->ExecutionSpec->Layout->Partitions.contains(partitionId));
    const auto successorPartitionId =
        FlowView->State->ExecutionSpec->Layout->Partitions.begin()->first;
    EXPECT_EQ(
        FlowView->State->ExecutionSpec->Layout->Partitions.at(successorPartitionId)->State,
        EPartitionState::Executing);

    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_TRUE(FlowView->State->ExecutionSpec->Layout->Partitions.contains(successorPartitionId));
}

TEST_F(TPartitioning, CompletedSourcePartitionIsNotRecreatedWhileExpected)
{
    StatefulSourceTestState = {};
    Prepare(
        1,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true);

    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    const auto partitionId = FlowView->State->ExecutionSpec->Layout->Partitions.begin()->first;

    FlowView->State->StartMutation();
    FlowView->State->ExecutionSpec->Layout->UpdatePartition(
        partitionId,
        EPartitionState::Completing,
        FlowView->State->ExecutionSpec->GetEpoch(),
        TInstant::Now());
    FlowView->State->CommitMutation();
    RunPartitioning();

    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_EQ(
        FlowView->State->ExecutionSpec->Layout->Partitions.at(partitionId)->State,
        EPartitionState::Completing);

    FlowView->State->StartMutation();
    FlowView->State->ExecutionSpec->Layout->UpdatePartition(
        partitionId,
        EPartitionState::Completed,
        FlowView->State->ExecutionSpec->GetEpoch(),
        TInstant::Now());
    FlowView->State->CommitMutation();
    RunPartitioning();

    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_EQ(
        FlowView->State->ExecutionSpec->Layout->Partitions.at(partitionId)->State,
        EPartitionState::Completed);

    RecreateJobManager();
    RunPartitioning();

    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_EQ(
        FlowView->State->ExecutionSpec->Layout->Partitions.at(partitionId)->State,
        EPartitionState::Completed);
}

TEST_F(TPartitioning, SourcePartitioningIgnoresDesiredPartitionCount)
{
    StatefulSourceTestState = {};
    Prepare(
        20,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true);

    DynamicSpec->Computations[ComputationId]->Parameters->AddChild(
        "desired_partition_count",
        ConvertToNode(20));
    JobManager->Reconfigure(DynamicSpec);

    RunPartitioning();

    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    const auto partitionId = FlowView->State->ExecutionSpec->Layout->Partitions.begin()->first;

    RunPartitioning();

    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_TRUE(FlowView->State->ExecutionSpec->Layout->Partitions.contains(partitionId));
}

TEST_F(TPartitioning, SourceTraverseIgnoresStaleRangePartition)
{
    StatefulSourceTestState = {};
    Prepare(
        1,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true);

    RunPartitioning();

    auto& partitions = FlowView->State->ExecutionSpec->Layout->Partitions;
    ASSERT_EQ(partitions.size(), 1u);
    const auto sourcePartitionId = partitions.begin()->first;
    ASSERT_TRUE(partitions.begin()->second->SourceKey);

    auto stalePartition = New<TPartition>();
    stalePartition->PartitionId = TPartitionId(TPartitionId::TUnderlying::Create());
    stalePartition->ComputationId = ComputationId;
    stalePartition->State = EPartitionState::Interrupting;
    stalePartition->StateEpoch = FlowView->State->ExecutionSpec->GetEpoch();
    stalePartition->StateTimestamp = TInstant::Seconds(FlowView->State->CurrentTimestamp.Underlying());
    const auto [lowerKey, upperKey] = UniversalKeyRange();
    stalePartition->LowerKey = lowerKey;
    stalePartition->UpperKey = upperKey;

    FlowView->State->StartMutation();
    FlowView->State->ExecutionSpec->Layout->CreatePartition(stalePartition);
    FlowView->State->CommitMutation();

    auto setTraverseData = [&] (const TPartitionId& partitionId, TSystemTimestamp watermark) {
        auto node = New<TNodeTraverseData>();
        node->ReportTime = watermark;
        for (const auto& streamId : {
                TStreamId("source_stream"),
                TStreamId("output_stream"),
                TStreamId("timer_stream")})
        {
            auto stream = New<TStreamTraverseData>();
            stream->Epoch = FlowView->State->ExecutionSpec->GetEpoch();
            stream->State = EStreamState::Active;
            stream->SystemWatermark = watermark;
            stream->EventWatermark = watermark;
            stream->InflightMetrics = New<TInflightMetrics>();
            node->Streams[streamId] = std::move(stream);
        }
        auto partitionStatus = New<TPartitionJobStatus>();
        partitionStatus->LastTraverseData = TTraverseSnapshot::FromNode(*node);
        FlowView->Feedback->PartitionJobStatuses[partitionId] = std::move(partitionStatus);
    };
    const auto sourceWatermark = TSystemTimestamp(100);
    setTraverseData(sourcePartitionId, sourceWatermark);
    setTraverseData(stalePartition->PartitionId, TSystemTimestamp(10));

    JobManager->AggregateTraverseData(FlowView);

    const auto& computationTraverse = FlowView->State->TraverseData->Computations.at(ComputationId);
    EXPECT_EQ(computationTraverse->Streams.at("source_stream")->EventWatermark, sourceWatermark);
    EXPECT_EQ(computationTraverse->Streams.at("output_stream")->EventWatermark, sourceWatermark);
}

////////////////////////////////////////////////////////////////////////////////

class TReadAlignment
    : public TPartitioning
{
public:
    const TWatermarkAlignmentGroup Group = TWatermarkAlignmentGroup("group");
    const TKey ParentKey = MakeKey(0);
    const TKey BlockedChildKey = MakeKey(1);

    void PrepareAlignedSources(bool withSecondComputation = false)
    {
        StatefulSourceTestState = {};
        StatefulSourceTestState.ListedKeyCount = 2;
        Prepare(
            1,
            /*withSink*/ false,
            /*withSecondSink*/ false,
            withSecondComputation,
            /*withStatefulSource*/ true);
        for (const auto& computationSpec : GetValues(Spec->Computations)) {
            computationSpec->WatermarkStrategy->WatermarkAlignment = New<TWatermarkAlignmentSpec>();
            computationSpec->WatermarkStrategy->WatermarkAlignment->GroupName = Group;
        }
        RecreateJobManager();
        RunPartitioning();
        ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), withSecondComputation ? 4u : 2u);
    }

    TStreamId GetSourceStreamId(const TComputationId& computationId) const
    {
        return MakeGlobalStreamId(computationId, TStreamId("source_stream"), GetOrCrash(Spec->Computations, computationId));
    }

    void SetExcluded(const TComputationId& computationId, const TKey& key, bool excluded)
    {
        auto& excludedKeys = StatefulSourceTestState.ReadAlignmentExcludedKeys[GetSourceStreamId(computationId)];
        if (excluded) {
            excludedKeys.insert(key);
        } else {
            excludedKeys.erase(key);
        }
    }

    TPartitionId GetPartitionId(const TComputationId& computationId, const TKey& key) const
    {
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            if (partition->ComputationId == computationId && SplitUniversalPartitionKey(*partition->SourceKey).second == key) {
                return partitionId;
            }
        }
        YT_ABORT();
    }

    void SetPartitionWatermark(
        const TComputationId& computationId,
        const TKey& key,
        ui64 watermark,
        std::optional<TSystemTimestamp> reportTime = std::nullopt)
    {
        auto node = New<TNodeTraverseData>();
        node->ReportTime = reportTime.value_or(TSystemTimestamp(watermark));
        const auto& extendedSpec = GetOrCrash(
            FlowView->State->ExecutionSpec->ExtendedPipelineSpec->GetValue()->Computations,
            computationId);
        for (const auto& streamId : extendedSpec->AllStreamIds) {
            auto stream = New<TStreamTraverseData>();
            stream->Epoch = FlowView->State->ExecutionSpec->GetEpoch();
            stream->State = EStreamState::Active;
            stream->SystemWatermark = TSystemTimestamp(watermark);
            stream->EventWatermark = TSystemTimestamp(watermark);
            stream->InflightMetrics = New<TInflightMetrics>();
            node->Streams[streamId] = std::move(stream);
        }
        auto partitionStatus = New<TPartitionJobStatus>();
        partitionStatus->LastTraverseData = TTraverseSnapshot::FromNode(*node);
        FlowView->Feedback->PartitionJobStatuses[GetPartitionId(computationId, key)] = std::move(partitionStatus);
    }

    void Iterate()
    {
        JobManager->BeginIteration(FlowView);
        JobManager->AggregateTraverseData(FlowView);
        JobManager->UpdateWatermarkState(FlowView);
    }

    TWatermarkStatePtr GetWatermarkState() const
    {
        return FlowView->State->ExecutionSpec->WatermarkState->GetValue();
    }

    TSystemTimestamp GetPublishedEventWatermark() const
    {
        return GetWatermarkState()->GetEventWatermark(TStreamId("output_stream"));
    }

    TSystemTimestamp GetGroupEventWatermark() const
    {
        return GetOrCrash(GetWatermarkState()->AlignmentGroups, Group)->EventWatermark;
    }

    TSystemTimestamp GetGroupSystemWatermark() const
    {
        return GetOrCrash(GetWatermarkState()->AlignmentGroups, Group)->SystemWatermark;
    }
};

TEST_F(TReadAlignment, DefaultSourceKeepsBlockedPartitionInGroup)
{
    PrepareAlignedSources();
    SetPartitionWatermark(ComputationId, ParentKey, 500);
    SetPartitionWatermark(ComputationId, BlockedChildKey, 100);

    Iterate();

    EXPECT_EQ(GetPublishedEventWatermark(), TSystemTimestamp(100));
    EXPECT_EQ(GetGroupEventWatermark(), TSystemTimestamp(100));
    EXPECT_EQ(GetGroupSystemWatermark(), TSystemTimestamp(100));
}

TEST_F(TReadAlignment, MissingGroupKeepsLivePartitionInWatermark)
{
    PrepareAlignedSources();
    auto generator = New<TWatermarkGeneratorSpec>();
    generator->UnavailablePartitionGroups.Reset();
    GetOrCrash(Spec->Computations, ComputationId)->WatermarkStrategy->WatermarkGenerator = std::move(generator);
    StatefulSourceTestState.KeyWithOmittedGroup = BlockedChildKey;
    SetPartitionWatermark(ComputationId, ParentKey, 500);
    SetPartitionWatermark(ComputationId, BlockedChildKey, 100);

    Iterate();

    EXPECT_EQ(GetPublishedEventWatermark(), TSystemTimestamp(100));
}

TEST_F(TReadAlignment, ExcludedPartitionDoesNotHoldBackItsOwnComputationReads)
{
    PrepareAlignedSources();
    SetExcluded(ComputationId, BlockedChildKey, true);
    SetPartitionWatermark(ComputationId, ParentKey, 500);
    SetPartitionWatermark(ComputationId, BlockedChildKey, 100);

    Iterate();

    EXPECT_EQ(GetPublishedEventWatermark(), TSystemTimestamp(100));
    EXPECT_EQ(
        GetOrCrash(FlowView->State->TraverseData->Streams, TStreamId("output_stream"))->EventWatermark,
        TSystemTimestamp(100));
    EXPECT_EQ(GetGroupEventWatermark(), TSystemTimestamp(500));
    EXPECT_EQ(GetGroupSystemWatermark(), TSystemTimestamp(100));

    SetExcluded(ComputationId, BlockedChildKey, false);
    Iterate();

    EXPECT_EQ(GetGroupEventWatermark(), TSystemTimestamp(100));
}

TEST_F(TReadAlignment, CommitPointsKeepBlockedChildInPublishedProgress)
{
    PrepareAlignedSources();
    Spec->ExperimentalProgressMode = EProgressMode::InflightWindows;

    class TClock
        : public TFakeTimeProvider
    {
    public:
        TFuture<TGlobalUniqueSeqNo> GenerateGlobalUniqueSeqNo() const override
        {
            return MakeFuture<TGlobalUniqueSeqNo>({
                .Timestamp = TSystemTimestamp(1000),
                .UniqueSeqNo = TUniqueSeqNo(NextTimestamp_++),
            });
        }

    private:
        mutable ui64 NextTimestamp_ = NTransactionClient::TimestampFromUnixTime(1000).Underlying();
    };

    RecreateJobManager(/*syncState*/ true, New<TClock>());
    CreatePartitionJobs();
    FlowView->State->StartMutation();
    const auto& execution = FlowView->State->ExecutionSpec;
    const auto epoch = execution->GetEpoch();
    const auto child = GetPartitionId(ComputationId, BlockedChildKey);
    const auto& streamIds = GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, ComputationId)->AllStreamIds;
    const auto time = NTransactionClient::TimestampFromUnixTime(1000);
    TJobInflightPoints points;
    for (const auto& [partitionId, partition] : execution->Layout->Partitions) {
        const auto watermark = TSystemTimestamp(partitionId == child ? 100 : 500);
        const auto jobId = *partition->CurrentJobId;
        auto point = New<TInflightPoint>();
        point->Epoch = epoch;
        point->CommitTimestamp = time;
        auto status = New<TJobStatus>();
        for (const auto& streamId : streamIds) {
            auto& bounds = point->Bounds[streamId];
            bounds.MinSystemTimestamp = watermark;
            bounds.MinEventTimestamp = watermark;
            auto& stream = GetOrCreateJobStream(status->mutable_stream_reports(), streamId.Underlying());
            stream.set_system_watermark(watermark.Underlying());
            stream.set_event_watermark(watermark.Underlying());
            stream.mutable_inflight_metrics();
        }
        auto feedback = New<TPartitionJobStatus>();
        feedback->CurrentJobId = jobId;
        feedback->CurrentJobStatusUpdateTime = TInstant::Now();
        feedback->CurrentJobStatus = status;
        ToProto(status->mutable_job_id(), jobId);
        status->set_epoch(epoch);
        SetInflightHistory(status.Get(), std::array{point});
        FlowView->Feedback->PartitionJobStatuses[partitionId] = std::move(feedback);
        points[jobId].push_back({std::move(point)});
    }

    SetExcluded(ComputationId, BlockedChildKey, true);
    JobManager->AggregateTraverseData(FlowView, points);
    JobManager->UpdateWatermarkState(FlowView);
    EXPECT_EQ(GetPublishedEventWatermark(), TSystemTimestamp(100));
    EXPECT_EQ(GetGroupSystemWatermark(), TSystemTimestamp(100));
    EXPECT_EQ(GetGroupEventWatermark(), TSystemTimestamp(500));
    JobManager->Commit(FlowView);

    SetExcluded(ComputationId, BlockedChildKey, false);
    Iterate();
    EXPECT_EQ(GetGroupEventWatermark(), TSystemTimestamp(100));
}

TEST_F(TReadAlignment, AllPartitionsExcludedKeepPublishedFloor)
{
    PrepareAlignedSources();
    SetExcluded(ComputationId, ParentKey, true);
    SetExcluded(ComputationId, BlockedChildKey, true);
    SetPartitionWatermark(ComputationId, ParentKey, 500);
    SetPartitionWatermark(ComputationId, BlockedChildKey, 100);

    Iterate();

    EXPECT_EQ(GetGroupEventWatermark(), TSystemTimestamp(100));
}

TEST_F(TReadAlignment, OverrideIsNotReusedWithoutFreshTraverse)
{
    PrepareAlignedSources();
    SetExcluded(ComputationId, BlockedChildKey, true);
    SetPartitionWatermark(ComputationId, ParentKey, 500);
    SetPartitionWatermark(ComputationId, BlockedChildKey, 100);
    Iterate();
    ASSERT_EQ(GetGroupEventWatermark(), TSystemTimestamp(500));

    FlowView->Feedback->PartitionJobStatuses.at(GetPartitionId(ComputationId, ParentKey))->LastTraverseData = {};
    Iterate();
    EXPECT_EQ(GetGroupEventWatermark(), TSystemTimestamp(100));

    SetPartitionWatermark(ComputationId, ParentKey, 500);
    Iterate();
    ASSERT_EQ(GetGroupEventWatermark(), TSystemTimestamp(500));

    auto& parent = GetOrCrash(FlowView->Feedback->PartitionJobStatuses, GetPartitionId(ComputationId, ParentKey));
    auto incomplete = New<TJobStatus>();
    incomplete->mutable_traverse()->set_report_time(parent->LastTraverseData->report_time());
    parent->LastTraverseData = TTraverseSnapshot(std::move(incomplete));
    EXPECT_THROW(JobManager->AggregateTraverseData(FlowView), std::exception);
    JobManager->UpdateWatermarkState(FlowView);
    EXPECT_EQ(GetGroupEventWatermark(), TSystemTimestamp(100));

    SetPartitionWatermark(ComputationId, ParentKey, 500);
    Iterate();
    ASSERT_EQ(GetGroupEventWatermark(), TSystemTimestamp(500));

    RecreateJobManager();
    JobManager->UpdateWatermarkState(FlowView);
    EXPECT_EQ(GetGroupEventWatermark(), TSystemTimestamp(100));
}

TEST_F(TReadAlignment, AnotherComputationStillConstrainsGroup)
{
    PrepareAlignedSources(/*withSecondComputation*/ true);
    SetExcluded(ComputationId, BlockedChildKey, true);
    SetPartitionWatermark(ComputationId, ParentKey, 500);
    SetPartitionWatermark(ComputationId, BlockedChildKey, 100);
    SetPartitionWatermark(SecondComputationId, ParentKey, 300);
    SetPartitionWatermark(SecondComputationId, BlockedChildKey, 200);

    Iterate();

    EXPECT_EQ(GetPublishedEventWatermark(), TSystemTimestamp(100));
    EXPECT_EQ(GetWatermarkState()->GetEventWatermark(TStreamId("second_output_stream")), TSystemTimestamp(200));
    EXPECT_EQ(GetGroupEventWatermark(), TSystemTimestamp(200));
}

class TSourceHandoff
    : public TReadAlignment
{
public:
    const TKey ChildKey = MakeKey(1);
    const TKey FastKey = MakeKey(2);
    const TSystemTimestamp ParentWatermark = TSystemTimestamp(InitialTimestamp.Underlying() - 1000);
    const TSystemTimestamp ChildWatermark = TSystemTimestamp(InitialTimestamp.Underlying() - 999);

    void PrepareParent(std::vector<int> otherKeyIndices = {})
    {
        StatefulSourceTestState = {};
        otherKeyIndices.insert(otherKeyIndices.begin(), 0);
        StatefulSourceTestState.ListedKeyIndices = otherKeyIndices;
        Prepare(1, /*withSink*/ false, /*withSecondSink*/ false, /*withSecondComputation*/ false, /*withStatefulSource*/ true);
        RecreateJobManager();
        RunPartitioning();
        CreatePartitionJobs();
    }

    void ListKeys(std::vector<int> keyIndices)
    {
        StatefulSourceTestState.ListedKeyIndices = std::move(keyIndices);
    }

    bool HasPartition(const TKey& key) const
    {
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            if (SplitUniversalPartitionKey(*partition->SourceKey).second == key) {
                return true;
            }
        }
        return false;
    }

    EPartitionState GetPartitionState(const TKey& key) const
    {
        return GetOrCrash(FlowView->State->ExecutionSpec->Layout->Partitions, GetPartitionId(ComputationId, key))->State;
    }

    void ReportWatermark(const TKey& key, TSystemTimestamp watermark)
    {
        auto status = FindPartitionStatus(key);
        SetPartitionWatermark(ComputationId, key, watermark.Underlying(), FlowView->State->CurrentTimestamp);
        auto& reported = GetOrCrash(FlowView->Feedback->PartitionJobStatuses, GetPartitionId(ComputationId, key));
        if (status) {
            reported->CurrentJobId = status->CurrentJobId;
            reported->CurrentJobStatus = status->CurrentJobStatus;
        }
    }

    void FinishCurrentJob(const TKey& key)
    {
        const auto partitionId = GetPartitionId(ComputationId, key);
        auto partition = GetOrCrash(FlowView->State->ExecutionSpec->Layout->Partitions, partitionId);
        if (!partition->CurrentJobId) {
            FlowView->State->StartMutation();
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->PartitionId = partitionId;
            job->WorkerAddress = "worker-0.net:81";
            job->WorkerIncarnationId = GetOrCrash(FlowView->State->Workers, job->WorkerAddress)->IncarnationId;
            FlowView->State->ExecutionSpec->Layout->CreateJob(job);
            FlowView->State->CommitMutation();
            partition = GetOrCrash(FlowView->State->ExecutionSpec->Layout->Partitions, partitionId);
        }
        auto& status = FlowView->Feedback->PartitionJobStatuses[partitionId];
        if (!status) {
            status = New<TPartitionJobStatus>();
        }
        status->CurrentJobId = partition->CurrentJobId;
        status->CurrentJobStatus = New<TJobStatus>();
        ToProto(status->CurrentJobStatus->mutable_job_id(), *partition->CurrentJobId);
        status->CurrentJobStatus->set_is_finished(true);
        status->CurrentJobStatus->set_epoch(FlowView->State->ExecutionSpec->GetEpoch());
        status->CurrentJobStatus->set_update_time((TInstant::Seconds(FlowView->State->CurrentTimestamp.Underlying())).MicroSeconds());
    }

    void RunControllerIteration()
    {
        AdvanceClock();
        FlowView->State->Epoch = FlowView->State->ExecutionSpec->GetEpoch();
        FlowView->Feedback->UpdateTime = TInstant::Seconds(FlowView->State->CurrentTimestamp.Underlying());
        JobManager->BeginIteration(FlowView);
        FlowView->State->StartMutation();
        JobManager->CheckCompletedPartitions(FlowView);
        FlowView->State->CommitMutation();
        // Production drops a finished job once its partition state has moved on.
        for (const auto& [_, status] : FlowView->Feedback->PartitionJobStatuses) {
            if (status->CurrentJobStatus && status->CurrentJobStatus->is_finished()) {
                status->CurrentJobId.reset();
                status->CurrentJobStatus = nullptr;
            }
        }
        JobManager->AggregateTraverseData(FlowView);
        JobManager->UpdateWatermarkState(FlowView);
        FlowView->State->StartMutation();
        JobManager->DoPartitioning(FlowView);
        FlowView->State->CommitMutation();
        JobManager->Commit(FlowView);
    }

private:
    TPartitionJobStatusPtr FindPartitionStatus(const TKey& key) const
    {
        const auto* status = FlowView->Feedback->PartitionJobStatuses.FindPtr(GetPartitionId(ComputationId, key));
        return status ? *status : nullptr;
    }
};

TEST_F(TSourceHandoff, ListedChildKeepsTheParentWatermarkThroughTheParentCompletion)
{
    PrepareParent({2});
    ReportWatermark(ParentKey, ParentWatermark);
    ReportWatermark(FastKey, InitialTimestamp);
    RunControllerIteration();
    ASSERT_EQ(GetPublishedEventWatermark(), ParentWatermark);

    ListKeys({0, 1, 2});
    RunControllerIteration();
    ASSERT_TRUE(HasPartition(ChildKey));
    EXPECT_EQ(GetPublishedEventWatermark(), ParentWatermark);

    FinishCurrentJob(ParentKey);
    RunControllerIteration();
    ASSERT_EQ(GetPartitionState(ParentKey), EPartitionState::Completing);
    RecreateJobManager();
    FinishCurrentJob(ParentKey);
    ReportWatermark(FastKey, FlowView->State->CurrentTimestamp);
    RunControllerIteration();
    ASSERT_EQ(GetPartitionState(ParentKey), EPartitionState::Completed);
    EXPECT_EQ(GetPublishedEventWatermark(), ParentWatermark);

    ReportWatermark(ChildKey, ZeroSystemTimestamp);
    ReportWatermark(FastKey, FlowView->State->CurrentTimestamp);
    RunControllerIteration();
    EXPECT_EQ(GetPublishedEventWatermark(), ParentWatermark);

    ListKeys({1, 2});
    RunControllerIteration();
    ASSERT_FALSE(HasPartition(ParentKey));
    ReportWatermark(ChildKey, ChildWatermark);
    ReportWatermark(FastKey, FlowView->State->CurrentTimestamp);
    RunControllerIteration();
    EXPECT_EQ(GetPublishedEventWatermark(), ChildWatermark);
}

TEST_F(TSourceHandoff, ParentCompletedBeforeItsChildIsListedPublishesTheCompletionTime)
{
    PrepareParent();
    ReportWatermark(ParentKey, ParentWatermark);
    RunControllerIteration();
    ASSERT_EQ(GetPublishedEventWatermark(), ParentWatermark);

    FinishCurrentJob(ParentKey);
    RunControllerIteration();
    FinishCurrentJob(ParentKey);
    RunControllerIteration();
    ASSERT_EQ(GetPartitionState(ParentKey), EPartitionState::Completed);
    const auto completionTime = GetPublishedEventWatermark();
    EXPECT_GT(completionTime, ChildWatermark);

    ListKeys({1});
    RunControllerIteration();
    ReportWatermark(ChildKey, ChildWatermark);
    RunControllerIteration();
    EXPECT_EQ(GetPublishedEventWatermark(), completionTime);
}

TEST_F(TPartitioning, MaxPartitionCountLimit)
{
    Prepare(30);
    DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
        TYsonString(TStringBuf(R""""(
            {
                "partition_count_double_delay" = 0;
                "partition_count_half_delay" = 0;
                "max_partition_count" = 25;
            }
        )"""")));
    JobManager->Reconfigure(DynamicSpec);

    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 25u);

    // Verify that a subsequent DoPartitioning does not cause any mutations.
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 25u);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);
}

TEST_F(TPartitioning, VeryLowMax)
{
    Prepare(30);
    DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
        TYsonString(TStringBuf(R""""(
            {
                "partition_count_double_delay" = 0;
                "partition_count_half_delay" = 0;
                "max_partition_count" = 1;
            }
        )"""")));
    JobManager->Reconfigure(DynamicSpec);

    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);

    // Verify that a subsequent DoPartitioning does not cause any mutations.
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);
}

TEST_F(TPartitioning, VeryHighMin)
{
    Prepare(30);
    DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
        TYsonString(TStringBuf(R""""(
            {
                "partition_count_double_delay" = 0;
                "partition_count_half_delay" = 0;
                "min_partition_count" = 30000;
            }
        )"""")));
    JobManager->Reconfigure(DynamicSpec);

    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 30000u);

    // Verify that a subsequent DoPartitioning does not cause any mutations.
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 30000u);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);
}

TEST_F(TPartitioning, WrongMinMax)
{
    Prepare(10);
    DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
        TYsonString(TStringBuf(R""""(
            {
                "partition_count_double_delay" = 0;
                "partition_count_half_delay" = 0;
                "min_partition_count" = 100;
                "max_partition_count" = 10;
            }
        )"""")));
    EXPECT_NO_THROW(JobManager->Reconfigure(DynamicSpec));
    ASSERT_TRUE(JobManager->GetStatus());
    EXPECT_THROW(JobManager->GetStatus()->ThrowOnError(), TErrorException);
}

TEST_F(TPartitioning, Repartitioning)
{
    Prepare(10);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    AdvanceClock();

    double maxCpuUsage = NPartitioning::TPartitioningCoordinator::DefaultDesiredAveragePartitionCpuLoad;
    SetFeedback(maxCpuUsage * 2, 0, 0, 0);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 30u); // 10 old and 20 new.
    for (const auto& [id, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->State == EPartitionState::Executing) {
            const auto& spec = FlowView->EphemeralState->GetPartitionState(id)->DynamicPartitionSpec;
            EXPECT_EQ(spec->BlockedOutputStreams, THashSet<TStreamId>{TStreamId("output_stream")});
            ASSERT_TRUE(spec->ComputationPartitionSpec);
            EXPECT_EQ(spec->ComputationPartitionSpec->GetChildCount(), 0);
        }
    }

    AdvanceClock();

    constexpr i64 maxMemUsage = 300_MB;
    constexpr int maxMessages = 10'000;
    constexpr i64 maxBytes = 2_MB;
    SetFeedback(maxCpuUsage, maxMemUsage * 2, maxMessages * 2, maxBytes * 2);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 30u);

    const auto& parameters = DynamicSpec->Computations[ComputationId]->Parameters;
    parameters->AddChild("desired_average_partition_memory_used", ConvertToNode(maxMemUsage));
    parameters->AddChild("desired_average_partition_messages_per_second", ConvertToNode(maxMessages));
    parameters->AddChild("desired_average_partition_bytes_per_second", ConvertToNode(maxBytes));
    JobManager->Reconfigure(DynamicSpec);
    AdvanceClock();

    SetFeedback(maxCpuUsage, maxMemUsage * 2, 0, 0);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 70u); // 30 old and 40 new.

    AdvanceClock();

    SetFeedback(maxCpuUsage, maxMemUsage, maxMessages * 2, 0);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 150u); // 70 old and 80 new.

    AdvanceClock();

    SetFeedback(maxCpuUsage, maxMemUsage, maxMessages, maxBytes * 2);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 310u); // 150 old and 160 new.

    AdvanceClock();

    SetFeedback(maxCpuUsage, maxMemUsage, maxMessages, maxBytes);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 310u);
}

TEST_F(TPartitioning, FirstPassAfterFailoverKeepsTheCooldown)
{
    Prepare(10);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    RecreateJobManager();

    double maxCpuUsage = NPartitioning::TPartitioningCoordinator::DefaultDesiredAveragePartitionCpuLoad;
    SetFeedback(maxCpuUsage * 2, 0, 0, 0);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    AdvanceClock();
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 30u);
}

TEST_F(TPartitioning, ResumeRearmsTheCooldown)
{
    Prepare(10);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    double maxCpuUsage = NPartitioning::TPartitioningCoordinator::DefaultDesiredAveragePartitionCpuLoad;
    SetFeedback(maxCpuUsage * 2, 0, 0, 0);

    AdvanceClock();
    VersionProvider->SetUnixTime(FlowView->State->CurrentTimestamp.Underlying());
    JobManager->BeginIteration(FlowView);
    FlowView->State->StartMutation();
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Paused, VersionProvider);
    JobManager->DoPartitioning(FlowView);
    FlowView->State->CommitMutation();
    JobManager->Commit(FlowView);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    AdvanceClock();
    VersionProvider->SetUnixTime(FlowView->State->CurrentTimestamp.Underlying());
    JobManager->BeginIteration(FlowView);
    FlowView->State->StartMutation();
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, VersionProvider);
    JobManager->DoPartitioning(FlowView);
    FlowView->State->CommitMutation();
    JobManager->Commit(FlowView);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    AdvanceClock();
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 30u);
}

TEST_F(TPartitioning, RecreateOnSinkChannelCountChange)
{
    SinkChannelCountForTest = 5;
    Prepare(10, /*withSink*/ true);

    // desired_partition_count is pinned, so the proposed count never changes: the only trigger for a
    // recreation here is a change in the sink's target-queue partition count (YTFLOW-572).
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    // No channel-count change: a subsequent partitioning must not recreate anything.
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);

    // The target queue was resharded: partitions must be recreated so fresh producer ids are
    // generated (10 old partitions interrupted + 10 new).
    SinkChannelCountForTest = 7;
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 20u);
}

TEST_F(TPartitioning, SinkTopologyChangeUsesFreshProposedPartitionCount)
{
    SinkChannelCountForTest = 5;
    Prepare(10, /*withSink*/ true);

    RunPartitioning();
    ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 10);

    // Unpin the count and keep the ordinary growth cooldown closed. The reshard still forces one
    // recreation, which must use the fresh sink-based proposal (7 channels * multiplier 3).
    DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
        TYsonString(TStringBuf(R""""(
            {
                "partition_count_double_delay" = 1200000;
                "partition_count_half_delay" = 0;
            }
        )"""")));
    JobManager->Reconfigure(DynamicSpec);
    AdvanceClock();
    SinkChannelCountForTest = 7;

    RunPartitioning();

    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 21);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 31u);
}

TEST_F(TPartitioning, DelayedFirstSinkChannelCountDoesNotRecreate)
{
    SinkChannelCountForTest = -1;
    Prepare(10, /*withSink*/ true);

    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    SinkChannelCountForTest = 5;
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);

    const auto stateAfterFirstSinkChannelCount = JobManager->GetState();
    auto computationState = GetPartitioningState(stateAfterFirstSinkChannelCount);
    EXPECT_NE(computationState->SinkChannelCounts->GetVersion(), TVersion(0));
    EXPECT_EQ(
        computationState->LastAppliedSinkTopologyVersion,
        computationState->SinkChannelCounts->GetVersion());

    SinkChannelCountForTest = 7;
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 20u);
}

TEST_F(TPartitioning, UsesLastKnownWidestSinkCountWhenAnotherSinkChanges)
{
    SinkChannelCountForTest = 7;
    SecondSinkChannelCountForTest = 3;
    Prepare(10, /*withSink*/ true, /*withSecondSink*/ true);
    DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
        TYsonString(TStringBuf(R""""(
            {
                "partition_count_double_delay" = 0;
                "partition_count_half_delay" = 0;
            }
        )"""")));
    JobManager->Reconfigure(DynamicSpec);

    RunPartitioning();
    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 21);

    SinkChannelCountForTest = -1;
    SecondSinkChannelCountForTest = 4;
    RunPartitioning();
    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 21);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 42u);

    const auto state = JobManager->GetState();
    auto computationState = GetPartitioningState(state);
    EXPECT_EQ(
        computationState->SinkChannelCounts->GetValue(),
        (THashMap<TSinkId, i64>{{TSinkId("sink"), 7}, {TSinkId("sink_b"), 4}}));
}

TEST_F(TPartitioning, LateFirstSinkChannelCountTriggersRecreation)
{
    SinkChannelCountForTest = 5;
    SecondSinkChannelCountForTest = -1;
    Prepare(10, /*withSink*/ true, /*withSecondSink*/ true);

    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    const auto initialState = JobManager->GetState();
    const auto initialComputationState = GetPartitioningState(initialState);
    const auto initialSinkTopologyVersion = initialComputationState->SinkChannelCounts->GetVersion();

    SecondSinkChannelCountForTest = 3;
    RunPartitioning();

    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 10);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 20u);
    const auto state = JobManager->GetState();
    auto computationState = GetPartitioningState(state);
    EXPECT_NE(computationState->SinkChannelCounts->GetVersion(), initialSinkTopologyVersion);
    EXPECT_EQ(
        computationState->LastAppliedSinkTopologyVersion,
        computationState->SinkChannelCounts->GetVersion());
    EXPECT_EQ(
        computationState->SinkChannelCounts->GetValue(),
        (THashMap<TSinkId, i64>{{TSinkId("sink"), 5}, {TSinkId("sink_b"), 3}}));
}

TEST_F(TPartitioning, NullSinkChannelCountDoesNotBlockSinkTopologyVersioning)
{
    SinkChannelCountForTest = 5;
    Prepare(
        10,
        /*withSink*/ true,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ false,
        /*withNonUintKey*/ false,
        /*withSecondStatefulSource*/ false,
        /*withNullChannelCountSink*/ true);

    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    const auto initialState = JobManager->GetState();
    auto computationState = GetPartitioningState(initialState);
    EXPECT_NE(computationState->SinkChannelCounts->GetVersion(), TVersion(0));
    EXPECT_EQ(
        computationState->SinkChannelCounts->GetValue(),
        (THashMap<TSinkId, i64>{{TSinkId("sink"), 5}}));

    SinkChannelCountForTest = 7;
    RunPartitioning();

    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 20u);
}

TEST_F(TPartitioning, UsesAvailableSinkCountForSizing)
{
    SinkChannelCountForTest = 7;
    SecondSinkChannelCountForTest = -1;
    Prepare(10, /*withSink*/ true, /*withSecondSink*/ true);
    DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
        TYsonString(TStringBuf(R""""(
            {
                "partition_count_double_delay" = 0;
                "partition_count_half_delay" = 0;
            }
        )"""")));
    JobManager->Reconfigure(DynamicSpec);

    RunPartitioning();

    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 21);
    const auto state = JobManager->GetState();
    auto computationState = GetPartitioningState(state);
    EXPECT_NE(computationState->SinkChannelCounts->GetVersion(), TVersion(0));
    EXPECT_EQ(
        computationState->SinkChannelCounts->GetValue(),
        (THashMap<TSinkId, i64>{{TSinkId("sink"), 7}}));
}

TEST_F(TPartitioning, PersistSinkTopologyAcrossRecreation)
{
    SinkChannelCountForTest = 5;
    Prepare(10, /*withSink*/ true);

    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    // The first observation after failover must detect a reshard that happened while the controller was down.
    SinkChannelCountForTest = 7;
    RecreateJobManager();

    RunPartitioning();
    // In-memory-only tracking would miss this; persisted versions recreate 10 interrupted + 10 new.
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 20u);
}

TEST_F(TPartitioning, RestoresVersionedSinkCountsFromComputationState)
{
    SinkChannelCountForTest = 5;
    Prepare(10, /*withSink*/ true);
    RunPartitioning();

    auto state = JobManager->GetState();
    auto& domain = GetOrCrash(GetOrCrash(state->Computations, TComputationId(TStateManager::PartitioningStateComputationId)), "/v1");
    auto coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(domain);
    auto& counts = GetOrCrash(coordinator->Computations, ComputationId)->SinkChannelCounts;
    ASSERT_TRUE(counts);
    const auto version = counts->GetVersion();
    auto legacy = GetEphemeralNodeFactory()->CreateMap();
    legacy->AddChild("sink_channel_counts", ConvertToNode(counts));
    state->Computations[ComputationId]["/partitioning/v0"] = ConvertToYsonString(legacy);
    counts.Reset();
    domain = ConvertToYsonString(coordinator);
    FlowView->State->JobManagerState = std::move(state);

    SinkChannelCountForTest = -1;
    RecreateJobManager(/*syncState*/ false);
    RunPartitioning();
    auto restored = GetPartitioningState(JobManager->GetState());
    ASSERT_TRUE(restored->SinkChannelCounts);
    EXPECT_EQ(restored->SinkChannelCounts->GetVersion(), version);
    EXPECT_EQ(GetOrCrash(restored->SinkChannelCounts->GetValue(), TSinkId("sink")), 5);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    SinkChannelCountForTest = 7;
    RunPartitioning();
    RunPartitioning();
    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 10);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 20u);
    auto resharded = JobManager->GetState();
    const auto updated = ConvertTo<IMapNodePtr>(GetOrCrash(GetOrCrash(resharded->Computations, ComputationId), "/partitioning/v0"))
        ->GetChildValueOrThrow<TIntrusivePtr<TVersionedValue<THashMap<TSinkId, i64>>>>("sink_channel_counts");
    EXPECT_EQ(GetOrCrash(updated->GetValue(), TSinkId("sink")), 7);
    EXPECT_NE(updated->GetVersion(), version);
    EXPECT_EQ(GetPartitioningState(resharded)->LastAppliedSinkTopologyVersion, updated->GetVersion());
}

class TCustomPartitioningStateController
    : public TUniversalComputationController
{
public:
    using TUniversalComputationController::TUniversalComputationController;

    TMutableStateClient<std::string> CustomState;

    void Init(IInitContextPtr context) override
    {
        context->InitClient(CustomState, "partitioning/v0");
    }
};

class TCustomPartitioningStateComputation
    : public TPassthroughComputation
{
public:
    using TPassthroughComputation::TPassthroughComputation;
    using TComputationController = TCustomPartitioningStateController;
};

YT_FLOW_DEFINE_COMPUTATION(TCustomPartitioningStateComputation);

TEST_F(TPartitioning, PreservesCustomControllerStateAtLegacySinkTopologyPath)
{
    SinkChannelCountForTest = 5;
    Prepare(10, /*withSink*/ true);
    RunPartitioning();
    const auto projected = JobManager->GetState();
    const auto legacy = GetOrCrash(GetOrCrash(projected->Computations, ComputationId), "/partitioning/v0");
    ASSERT_TRUE(ConvertTo<IMapNodePtr>(legacy)->FindChild("sink_channel_counts"));

    FlowView->State->JobManagerState = projected;
    GetOrCrash(Spec->Computations, ComputationId)->ComputationClassName = TypeName<TCustomPartitioningStateComputation>();
    RecreateJobManager(/*syncState*/ false);
    RunPartitioning();
    auto state = JobManager->GetState();
    const auto* blobs = state->Computations.FindPtr(ComputationId);
    EXPECT_FALSE(blobs && blobs->contains("/partitioning/v0"));

    auto custom = DynamicPointerCast<TCustomPartitioningStateController>(GetOrCrash(JobManager->GetComputationControllers(), ComputationId));
    ASSERT_TRUE(custom);
    EXPECT_TRUE(custom->CustomState->empty());
    EXPECT_EQ(GetOrCrash(GetOrCrash(projected->Computations, ComputationId), "/partitioning/v0"), legacy);
    *custom->CustomState = "custom";
    state = JobManager->GetState();
    state->Computations.erase(TComputationId(TStateManager::PartitioningStateComputationId));
    FlowView->State->JobManagerState = std::move(state);
    RecreateJobManager(/*syncState*/ false);
    RunPartitioning();
    EXPECT_EQ(ConvertTo<std::string>(GetOrCrash(GetOrCrash(JobManager->GetState()->Computations, ComputationId), "/partitioning/v0")), "custom");
}

TEST_F(TPartitioning, RestoresCustomScalarStateWithSource)
{
    StatefulSourceTestState = {};
    Prepare(
        1,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true);
    GetOrCrash(Spec->Computations, ComputationId)->ComputationClassName = TypeName<TCustomPartitioningStateComputation>();
    FlowView->State->JobManagerState->Computations[ComputationId]["/partitioning/v0"] = ConvertToYsonString(std::string("custom"));
    RecreateJobManager(/*syncState*/ false);
    RunPartitioning();

    const auto state = JobManager->GetState();
    EXPECT_EQ(ConvertTo<std::string>(GetOrCrash(GetOrCrash(state->Computations, ComputationId), "/partitioning/v0")), "custom");
    const auto suppression = GetPartitioningState(state)->SuppressedGroups;
    ASSERT_TRUE(suppression);
    EXPECT_TRUE(suppression->empty());
    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 1);
}

TEST_F(TPartitioning, PreservesVersionedSinkCountsAcrossUpgradeDrainAndRollback)
{
    SinkChannelCountForTest = 5;
    Prepare(10, /*withSink*/ true);
    RunPartitioning();
    const auto& execution = FlowView->State->ExecutionSpec;
    const auto& layout = execution->Layout;
    THashSet<TPartitionId> partitionIds;
    for (const auto& [id, _] : layout->Partitions) {
        partitionIds.insert(id);
    }
    ASSERT_EQ(partitionIds.size(), 10u);

    auto state = JobManager->GetState();
    auto& v1 = GetOrCrash(GetOrCrash(state->Computations, TComputationId(TStateManager::PartitioningStateComputationId)), "/v1");
    auto coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(v1);
    auto& counts = GetOrCrash(coordinator->Computations, ComputationId)->SinkChannelCounts;
    const auto version = counts->GetVersion();
    auto legacy = GetEphemeralNodeFactory()->CreateMap();
    legacy->AddChild("sink_channel_counts", ConvertToNode(counts));
    state->Computations[ComputationId]["/partitioning/v0"] = ConvertToYsonString(legacy);
    counts.Reset();
    v1 = ConvertToYsonString(coordinator);
    FlowView->State->JobManagerState = std::move(state);

    RecreateJobManager(/*syncState*/ false);
    RunPartitioning();
    CreatePartitionJobs();
    ASSERT_EQ(layout->Jobs.size(), partitionIds.size());
    FlowView->State->StartMutation();
    execution->PipelineState->TrySetValue(EPipelineState::Draining, VersionProvider);
    FlowView->State->TraverseData->UnitedStream->Epoch = execution->GetEpoch();
    FlowView->State->TraverseData->UnitedStream->State = EStreamState::Drained;
    ASSERT_TRUE(JobManager->CheckPipelineStopped(FlowView));
    JobManager->StopAllJobs(FlowView);
    execution->PipelineState->TrySetValue(EPipelineState::Stopped, VersionProvider);
    FlowView->State->CommitMutation();
    EXPECT_EQ(layout->Jobs.size(), 0u);
    ASSERT_EQ(layout->Partitions.size(), partitionIds.size());
    for (const auto& id : partitionIds) {
        EXPECT_TRUE(layout->Partitions.contains(id));
    }

    const auto stopped = JobManager->GetState();
    const auto& blobs = GetOrCrash(stopped->Computations, ComputationId);
    ASSERT_TRUE(blobs.contains("/partitioning/v0"));
    auto rollbackCounts = ConvertTo<IMapNodePtr>(GetOrCrash(blobs, "/partitioning/v0"))
        ->GetChildValueOrThrow<TIntrusivePtr<TVersionedValue<THashMap<TSinkId, i64>>>>("sink_channel_counts");
    auto known = rollbackCounts->GetValue();
    known[TSinkId("sink")] = SinkChannelCountForTest.load();
    EXPECT_FALSE(rollbackCounts->TrySetValue(std::move(known), VersionProvider));
    EXPECT_EQ(rollbackCounts->GetVersion(), version);
    EXPECT_EQ(GetPartitioningState(stopped)->LastAppliedSinkTopologyVersion, version);
}

TEST_F(TPartitioning, PersistsSinkTopologyAcknowledgementWithRecreation)
{
    SinkChannelCountForTest = 5;
    Prepare(10, /*withSink*/ true);

    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    SinkChannelCountForTest = 7;
    JobManager->BeginIteration(FlowView);
    FlowView->State->StartMutation();
    JobManager->DoPartitioning(FlowView);
    FlowView->State->JobManagerState = JobManager->GetState();
    FlowView->State->CommitMutation();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 20u);

    RecreateJobManager(/*syncState*/ false);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 20u);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);
}

TEST_F(TPartitioning, InitializesMissingAppliedSinkTopologyVersionWithoutRecreation)
{
    SinkChannelCountForTest = 5;
    Prepare(10, /*withSink*/ true);

    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    auto persistedState = JobManager->GetState();
    persistedState->Computations.erase(TComputationId(TStateManager::PartitioningStateComputationId));
    FlowView->State->JobManagerState = std::move(persistedState);

    RecreateJobManager(/*syncState*/ false);

    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);

    const auto restoredState = JobManager->GetState();
    auto computationState = GetPartitioningState(restoredState);
    EXPECT_NE(computationState->SinkChannelCounts->GetVersion(), TVersion(0));
    EXPECT_EQ(
        computationState->LastAppliedSinkTopologyVersion,
        computationState->SinkChannelCounts->GetVersion());
}

TEST_F(TPartitioning, LoadsLegacySinkTopologyStateWithoutAutomaticMigration)
{
    SinkChannelCountForTest = 5;
    Prepare(10, /*withSink*/ true);
    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    auto persistedState = JobManager->GetState();
    persistedState->Computations[ComputationId]["/partitioning/v0"] = TYsonString(TStringBuf(R""""(
        {
            "last_sink_channel_counts" = {
                "sink" = 5;
            };
        }
    )""""));
    persistedState->Computations.erase(TComputationId(TStateManager::PartitioningStateComputationId));
    FlowView->State->JobManagerState = std::move(persistedState);

    SinkChannelCountForTest = 7;
    RecreateJobManager(/*syncState*/ false);
    RunPartitioning();

    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);
    const auto upgradedState = JobManager->GetState();
    auto computationState = GetPartitioningState(upgradedState);
    EXPECT_EQ(
        computationState->SinkChannelCounts->GetValue(),
        (THashMap<TSinkId, i64>{{TSinkId("sink"), 7}}));
}

TEST_F(TPartitioning, CleansRemovedComputationState)
{
    SinkChannelCountForTest = 5;
    Prepare(
        10,
        /*withSink*/ true,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ true);

    RunPartitioning();

    auto persistedState = JobManager->GetState();
    ASSERT_TRUE(GetOrCrash(persistedState->Computations, SecondComputationId).contains("/partitioning/v0"));
    Spec->Computations.erase(SecondComputationId);
    DynamicSpec->Computations.erase(SecondComputationId);
    FlowView->State->JobManagerState = std::move(persistedState);
    RecreateJobManager(/*syncState*/ false);

    const auto cleanedState = JobManager->GetState();
    EXPECT_FALSE(cleanedState->Computations.contains(SecondComputationId));
    const auto& coordinatorDomain = cleanedState->Computations.at(
        TComputationId(TStateManager::PartitioningStateComputationId));
    auto coordinatorState = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
        coordinatorDomain.at("/v1"));
    EXPECT_TRUE(coordinatorState->Computations.contains(ComputationId));
    EXPECT_FALSE(coordinatorState->Computations.contains(SecondComputationId));
}

TEST_F(TPartitioning, MigratesLegacySuppressedAvailabilityGroupsInComputationState)
{
    StatefulSourceTestState = {};
    FlowView->State->JobManagerState->Computations[ComputationId]["/partitioning/v0"] =
        TYsonString(TStringBuf(R"({suppressed_availability_groups=["source_stream-group"]})"));

    Prepare(
        1,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true);

    StatefulSourceTestState.ListingUnavailable = true;
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 0u);
    RecreateJobManager();
    StatefulSourceTestState.ListingUnavailable = false;
    RunPartitioning();

    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    const auto& partitionId = FlowView->State->ExecutionSpec->Layout->Partitions.begin()->first;
    const auto& dynamicPartitionSpec =
        FlowView->EphemeralState->GetPartitionState(partitionId)->DynamicPartitionSpec;
    ASSERT_TRUE(dynamicPartitionSpec);
    EXPECT_TRUE(dynamicPartitionSpec->AvailabilityGroupUnavailable);
    EXPECT_FALSE(dynamicPartitionSpec->ComputationPartitionSpec->FindChild("availability_group_unavailable"));

    RecreateJobManager();
    FlowView->EphemeralState->Partitions.clear();
    RunPartitioning();
    EXPECT_TRUE(FlowView->EphemeralState->GetPartitionState(partitionId)->DynamicPartitionSpec->AvailabilityGroupUnavailable);

    const auto persistedState = JobManager->GetState();
    const auto coordinator = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
        GetOrCrash(GetOrCrash(persistedState->Computations, TComputationId(TStateManager::PartitioningStateComputationId)), "/v1"));
    const auto& restored = GetOrCrash(coordinator->Computations, ComputationId);
    EXPECT_TRUE(restored->PendingLegacySuppressedGroups.empty());
    ASSERT_TRUE(restored->SuppressedGroups);
    EXPECT_EQ(restored->SuppressedGroups->at("source_stream"), THashSet<std::string>{"group"});
}

TEST_F(TPartitioning, RestoresStructuredSuppressionForSourcePartition)
{
    StatefulSourceTestState = {};
    FlowView->State->JobManagerState->Computations[ComputationId]["/partitioning/v0"] =
        TYsonString(TStringBuf(R"({suppressed_availability_groups_by_source={source_stream=["group"]}})"));

    Prepare(
        1,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ true,
        /*withNonUintKey*/ false,
        /*withSecondStatefulSource*/ true);

    auto checkSources = [&] (size_t expectedPartitions) {
        EXPECT_TRUE(GetOrCrash(GetOrCrash(Sources, ComputationId), "source_stream")->GetContext()->GetGroupProfiler.Run("group")->IsMuted());
        EXPECT_FALSE(GetOrCrash(GetOrCrash(Sources, ComputationId), "second_source_stream")->GetContext()->GetGroupProfiler.Run("group")->IsMuted());
        auto& partitions = FlowView->State->ExecutionSpec->Layout->Partitions;
        ASSERT_EQ(partitions.size(), expectedPartitions);
        for (const auto& [id, partition] : partitions) {
            const auto& spec = FlowView->EphemeralState->GetPartitionState(id)->DynamicPartitionSpec;
            const auto stream = SplitUniversalPartitionKey(*partition->SourceKey).first;
            EXPECT_EQ(spec->AvailabilityGroupUnavailable, stream == "source_stream");
            EXPECT_FALSE(spec->ComputationPartitionSpec->FindChild("availability_group_unavailable"));
        }
    };

    RunPartitioning();
    checkSources(2);

    RecreateJobManager();
    FlowView->EphemeralState->Partitions.clear();
    StatefulSourceTestState.ListedKeyCount = 2;
    RunPartitioning();
    checkSources(4);
}

TEST_F(TPartitioning, RecreateOnNonWidestSinkChannelCountChange)
{
    // Sink "sink" is the widest (5), "sink_b" is narrower (3). The producer-id decision must track
    // every sink, not just the widest — otherwise a reshard of "sink_b" (with the max unchanged)
    // would be missed.
    SinkChannelCountForTest = 5;
    SecondSinkChannelCountForTest = 3;
    Prepare(10, /*withSink*/ true, /*withSecondSink*/ true);

    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    // Reshard only the narrower sink, keeping it below the widest so the max is unchanged (5).
    SecondSinkChannelCountForTest = 4;
    RunPartitioning();
    // Tracking only the widest sink would miss this; per-sink tracking detects it and recreates.
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 20u);
}

TEST_F(TPartitioning, FailedPersistenceDoesNotAcknowledgeSinkTopologyVersion)
{
    SinkChannelCountForTest = 5;
    Prepare(10, /*withSink*/ true);
    RunPartitioning();
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    const auto initialState = JobManager->GetState();
    const auto initialCoordinatorState = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
        initialState->Computations.at(TComputationId(TStateManager::PartitioningStateComputationId)).at("/v1"));
    const auto initialVersion =
        initialCoordinatorState->Computations.at(ComputationId)->LastAppliedSinkTopologyVersion;
    ASSERT_TRUE(initialVersion);

    SinkChannelCountForTest = 7;
    auto failedFlowView = FlowView->CopyPtr();
    failedFlowView->State = failedFlowView->State->Clone();
    failedFlowView->EphemeralState = CloneYsonStruct(failedFlowView->EphemeralState);
    JobManager->BeginIteration(FlowView);
    failedFlowView->State->StartMutation();
    JobManager->DoPartitioning(failedFlowView);

    JobManager->BeginIteration(FlowView);
    const auto stateAfterSkippedIteration = JobManager->GetState();
    const auto coordinatorStateAfterSkippedIteration =
        ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
        stateAfterSkippedIteration->Computations.at(
            TComputationId(TStateManager::PartitioningStateComputationId))
            .at("/v1"));
    EXPECT_EQ(
        coordinatorStateAfterSkippedIteration->Computations.at(ComputationId)->LastAppliedSinkTopologyVersion,
        initialVersion);
    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 20u);
    const auto committedState = JobManager->GetState();
    const auto committedCoordinatorState = ConvertTo<NPartitioning::TPartitioningCoordinatorStatePtr>(
        committedState->Computations.at(TComputationId(TStateManager::PartitioningStateComputationId)).at("/v1"));
    EXPECT_NE(
        committedCoordinatorState->Computations.at(ComputationId)->LastAppliedSinkTopologyVersion,
        initialVersion);
}

TEST_F(TPartitioning, SinkTopologyChangeWaitsForNonUintRangePivots)
{
    SinkChannelCountForTest = 5;
    Prepare(
        10,
        /*withSink*/ true,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ false,
        /*withNonUintKey*/ true);
    RunPartitioning();
    ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 1);
    const auto initialPartitionId = FlowView->State->ExecutionSpec->Layout->Partitions.begin()->first;

    SinkChannelCountForTest = 7;
    RunPartitioning();

    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 1);
    EXPECT_EQ(
        FlowView->State->ExecutionSpec->Layout->Partitions.at(initialPartitionId)->State,
        EPartitionState::Executing);

    SetFeedback(0, 0, 0, 0);
    SetPivots(
        GetOrCrash(FlowView->Feedback->PartitionJobStatuses, initialPartitionId)->CurrentJobStatus,
        {
            MakeKey(TStringBuf("a")),
            MakeKey(TStringBuf("b")),
            MakeKey(TStringBuf("c")),
            MakeKey(TStringBuf("d")),
            MakeKey(TStringBuf("e")),
            MakeKey(TStringBuf("f")),
            MakeKey(TStringBuf("g")),
            MakeKey(TStringBuf("h")),
            MakeKey(TStringBuf("i")),
        });
    RunPartitioning();

    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 11u);
    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 10);
    EXPECT_EQ(
        FlowView->State->ExecutionSpec->Layout->Partitions.at(initialPartitionId)->State,
        EPartitionState::Interrupting);
}

// A partition that goes fully idle after being split never produces pivots again; it must not
// veto resharding of a sibling partition that is still loaded.
TEST_F(TPartitioning, IdlePartitionDoesNotBlockReshardOfLoadedPartition)
{
    Prepare(
        2,
        /*withSink*/ false,
        /*withSecondSink*/ false,
        /*withSecondComputation*/ false,
        /*withStatefulSource*/ false,
        /*withNonUintKey*/ true);
    DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
        TYsonString(TStringBuf(R""""(
            {
                "partition_count_double_delay" = 0;
                "partition_count_half_delay" = 0;
                "desired_partition_count" = 2;
            }
        )"""")));
    JobManager->Reconfigure(DynamicSpec);

    RunPartitioning();
    ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 1);
    const auto initialPartitionId = FlowView->State->ExecutionSpec->Layout->Partitions.begin()->first;

    SetFeedback(0, 0, 0, 0);
    SetPivots(GetOrCrash(FlowView->Feedback->PartitionJobStatuses, initialPartitionId)->CurrentJobStatus, {MakeKey(TStringBuf("m"))});
    RunPartitioning();
    ASSERT_EQ(GetExecutingPartitionCount(ComputationId), 2);

    // The partition whose lower bound is the universal minimum covers "< m" (the busy one); the
    // other, starting at "m", covers ">= m".
    std::optional<TPartitionId> lowPartitionId;
    std::optional<TPartitionId> highPartitionId;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId != ComputationId || partition->State != EPartitionState::Executing) {
            continue;
        }
        ASSERT_TRUE(partition->LowerKey);
        if (*partition->LowerKey == MinKey()) {
            lowPartitionId = partitionId;
        } else {
            highPartitionId = partitionId;
        }
    }
    ASSERT_TRUE(lowPartitionId.has_value());
    ASSERT_TRUE(highPartitionId.has_value());

    // The low partition is still loaded and ready to split further (fresh pivot at "g"). The high
    // partition is the formerly hot client that has now finished: no messages, no pivots, forever.
    SetPartitionFeedback(*lowPartitionId, /*cpuUsage*/ 0, /*memUsage*/ 0, /*messagesPerSecond*/ 0, /*bytesPerSecond*/ 0);
    SetPivots(GetOrCrash(FlowView->Feedback->PartitionJobStatuses, *lowPartitionId)->CurrentJobStatus, {MakeKey(TStringBuf("g"))});
    SetPartitionFeedback(*highPartitionId, /*cpuUsage*/ 0, /*memUsage*/ 0, /*messagesPerSecond*/ 0, /*bytesPerSecond*/ 0);

    DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
        TYsonString(TStringBuf(R""""(
            {
                "partition_count_double_delay" = 0;
                "partition_count_half_delay" = 0;
                "desired_partition_count" = 3;
            }
        )"""")));
    JobManager->Reconfigure(DynamicSpec);
    RunPartitioning();

    // Before the fix, the idle high partition's missing pivots forever blocked this reshard.
    EXPECT_EQ(GetExecutingPartitionCount(ComputationId), 3);
}

////////////////////////////////////////////////////////////////////////////////

// Directly exercises the peak-hold envelope used to damp partition-count reductions (YTFLOWSUPPORT-113):
// the value grows instantly (attack) but shrinks only with the release time constant.
TEST(TPartitionCountPeakHold, ReleaseEnvelope)
{
    using TController = NPartitioning::TPartitioningCoordinator;

    // Instant attack: any growth returns the target regardless of elapsed time / release half-delay.
    EXPECT_EQ(TController::ApplyPeakHoldRelease(100.0, 200.0, TDuration::Zero(), TDuration::Minutes(200)), 200.0);
    EXPECT_EQ(TController::ApplyPeakHoldRelease(100.0, 200.0, TDuration::Hours(10), TDuration::Minutes(200)), 200.0);

    // Zero release half-delay disables smoothing: reduction is applied immediately (backward compatible).
    EXPECT_EQ(TController::ApplyPeakHoldRelease(200.0, 100.0, TDuration::Hours(1), TDuration::Zero()), 100.0);

    // No time elapsed: reduction is fully damped, the value holds.
    EXPECT_EQ(TController::ApplyPeakHoldRelease(200.0, 100.0, TDuration::Zero(), TDuration::Minutes(200)), 200.0);

    // Release over exactly one half-delay halves the remaining gap: 200 -> 150.
    EXPECT_NEAR(
        TController::ApplyPeakHoldRelease(200.0, 100.0, TDuration::Minutes(200), TDuration::Minutes(200)),
        150.0,
        1e-3);

    // Release over two half-delays quarters the remaining gap: 200 -> 125.
    EXPECT_NEAR(
        TController::ApplyPeakHoldRelease(200.0, 100.0, TDuration::Minutes(400), TDuration::Minutes(200)),
        125.0,
        1e-3);

    // Release over many half-delays approaches the target.
    EXPECT_NEAR(
        TController::ApplyPeakHoldRelease(200.0, 100.0, TDuration::Hours(100), TDuration::Minutes(200)),
        100.0,
        1e-3);

    // Repeated sampling with a lower target decays slowly and never overshoots below the target.
    double value = 500.0;
    for (int i = 0; i < 5; ++i) {
        value = TController::ApplyPeakHoldRelease(value, 250.0, TDuration::Minutes(20), TDuration::Minutes(200));
        EXPECT_GE(value, 250.0);
        EXPECT_LE(value, 500.0);
    }
    EXPECT_GT(value, 250.0); // 5 * 20min is far below the settling time, so still well above the target.
}

////////////////////////////////////////////////////////////////////////////////

// A large partition_count_half_delay must not slow partition growth: the peak-hold attack is instant.
TEST_F(TPartitioning, PartitionCountHalfDelayDoesNotBlockGrowth)
{
    Prepare(10);
    // Growth gate open (double_delay = 0); large half_delay (1h in ms) that must not impede growth.
    DynamicSpec->Computations[ComputationId]->Parameters = ConvertTo<IMapNodePtr>(
        TYsonString(TStringBuf(R""""(
            {
                "partition_count_double_delay" = 0;
                "partition_count_half_delay" = 3600000;
            }
        )"""")));
    JobManager->Reconfigure(DynamicSpec);

    RunPartitioning();
    EXPECT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);

    AdvanceClock();

    double maxCpuUsage = NPartitioning::TPartitioningCoordinator::DefaultDesiredAveragePartitionCpuLoad;
    SetFeedback(maxCpuUsage * 4, 0, 0, 0);
    RunPartitioning();
    // Attack is instant even with a 1h half_delay: the count grows right away.
    EXPECT_GT(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 10u);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
