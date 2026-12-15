#include <yt/yt/flow/library/cpp/common/checksum.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_resolver.h>

#include <thread>

namespace NYT::NFlow {
namespace {

using namespace NYTree;
using namespace NYson;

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

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowLayoutMutationTest, CreatePartition)
{
    auto keeper = New<TFlowViewKeeper>();
    keeper->Init(New<TFlowState>(), New<TFlowEphemeralState>(), New<TVersionedPipelineSpec>(), New<TVersionedDynamicPipelineSpec>());
    EXPECT_EQ(keeper->GetFlowView()->State->ExecutionSpec->Layout->Partitions.size(), 0ull);

    auto partition = New<TPartition>();
    partition->PartitionId = TPartitionId(TPartitionId::TUnderlying::Create());
    partition->ComputationId = "abc";
    partition->State = EPartitionState::Executing;
    partition->StateEpoch = 1;
    partition->StateTimestamp = TInstant::Now();
    partition->LowerKey = MakeUintKey(1);
    partition->UpperKey = MakeUintKey(10);
    auto flowState = New<TFlowState>();
    auto storageHandler = New<TStorageHandler>();
    auto persistedControl = New<TPersistedStateControl<std::string>>(storageHandler);
    flowState->AttachToControl(persistedControl);
    persistedControl->Recover();
    flowState->StartMutation();
    flowState->ExecutionSpec->Layout->CreatePartition(partition);
    EXPECT_EQ(flowState->ExecutionSpec->Layout->GetUpdated(), 1);
    flowState->CommitMutation();

    keeper->SetStates(flowState, {});

    EXPECT_EQ(keeper->GetFlowView()->State->ExecutionSpec->Layout->Partitions.size(), 1ull);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowLayoutMutationTest, ResourceInstanceSnapshotsAndDeltas)
{
    auto state = New<TFlowState>();
    auto control = New<TPersistedStateControl<std::string>>(New<TStorageHandler>());
    state->AttachToControl(control);
    control->Recover();
    auto layout = state->ExecutionSpec->Layout;
    auto follower = New<TFlowLayout>();
    state->StartMutation();
    auto instance = New<TResourceInstance>();
    instance->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
    instance->ResourceId = TResourceId("resource");
    instance->WorkerAddress = "worker";
    instance->WorkerIncarnationId = TIncarnationId(TGuid::Create());
    layout->ResourceInstances.emplace(instance->ResourceInstanceId, instance);
    auto snapshot = layout->Clone();
    snapshot->CreateSnapshot(false);
    EXPECT_EQ(snapshot->ResourceInstances.size(), 1u);
    state->CommitMutation();
    follower->Apply(layout->Follow(TSequenceId(0)));
    ASSERT_EQ(follower->ResourceInstances.size(), 1u);
    EXPECT_EQ(follower->ResourceInstances.at(instance->ResourceInstanceId)->ResourceId, instance->ResourceId);
    const auto additionVersion = layout->GetVersion();
    state->StartMutation();
    layout->ResourceInstances.erase(instance->ResourceInstanceId);
    state->CommitMutation();
    EXPECT_GT(layout->GetVersion(), additionVersion);
    follower->Apply(layout->Follow(TSequenceId(additionVersion.Underlying())));
    EXPECT_EQ(follower->ResourceInstances.size(), 0u);
    EXPECT_EQ(snapshot->ResourceInstances.size(), 1u);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowLayoutMutationTest, ExecutionSpecUpdateRejectsSupersededSnapshot)
{
    auto state = New<TFlowState>();
    auto control = New<TPersistedStateControl<std::string>>(New<TStorageHandler>());
    state->AttachToControl(control);
    control->Recover();
    auto layout = state->ExecutionSpec->Layout;
    auto workerSpec = New<TExecutionSpec>();
    auto instance = New<TResourceInstance>();
    instance->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
    instance->ResourceId = TResourceId("resource");
    instance->WorkerAddress = "worker";
    instance->WorkerIncarnationId = TIncarnationId(TGuid::Create());
    state->StartMutation();
    layout->ResourceInstances.emplace(instance->ResourceInstanceId, instance);
    state->CommitMutation();
    auto snapshot = state->ExecutionSpec->Clone();
    snapshot->CreateSnapshot();
    const auto snapshotVersion = snapshot->Layout->GetVersion();

    state->StartMutation();
    layout->ResourceInstances.erase(instance->ResourceInstanceId);
    auto replacement = CloneYsonStruct(instance);
    replacement->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
    layout->ResourceInstances.emplace(replacement->ResourceInstanceId, replacement);
    state->CommitMutation();

    EXPECT_EQ(snapshot->Layout->GetVersion(), snapshotVersion);
    EXPECT_TRUE(snapshot->Layout->ResourceInstances.contains(instance->ResourceInstanceId));
    auto workerVersions = BuildExecutionSpecVersions(workerSpec);
    EXPECT_THROW(PrepareExecutionSpecUpdate(snapshot, workerVersions), std::exception);

    auto freshSnapshot = state->ExecutionSpec->Clone();
    freshSnapshot->CreateSnapshot();
    auto [update, rows] = PrepareExecutionSpecUpdate(freshSnapshot, workerVersions);
    workerSpec = ApplyExecutionSpecUpdate(workerSpec, update, rows);
    EXPECT_EQ(workerSpec->Layout->GetVersion(), freshSnapshot->Layout->GetVersion());
    EXPECT_FALSE(workerSpec->Layout->ResourceInstances.contains(instance->ResourceInstanceId));
    EXPECT_TRUE(workerSpec->Layout->ResourceInstances.contains(replacement->ResourceInstanceId));
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowViewSerializeTest, RendersLayoutButKeepsDefaultEmpty)
{
    auto flowState = New<TFlowState>();
    auto storageHandler = New<TStorageHandler>();
    auto persistedControl = New<TPersistedStateControl<std::string>>(storageHandler);
    flowState->AttachToControl(persistedControl);
    persistedControl->Recover();
    flowState->StartMutation();

    auto partition = New<TPartition>();
    partition->PartitionId = TPartitionId(TGuid::Create());
    partition->ComputationId = "comp";
    partition->State = EPartitionState::Executing;
    partition->StateEpoch = 1;
    partition->StateTimestamp = TInstant::Seconds(100);
    flowState->ExecutionSpec->Layout->CreatePartition(partition);

    auto job = New<TJob>();
    job->JobId = TJobId(TGuid::Create());
    job->WorkerAddress = "worker";
    job->PartitionId = partition->PartitionId;
    flowState->ExecutionSpec->Layout->CreateJob(job);
    flowState->CommitMutation();

    auto keeper = New<TFlowViewKeeper>();
    keeper->Init(New<TFlowState>(), New<TFlowEphemeralState>(), New<TVersionedPipelineSpec>(), New<TVersionedDynamicPipelineSpec>());
    keeper->SetStates(flowState, New<TFlowEphemeralState>());
    auto flowView = keeper->GetFlowView();

    // The rendered (UI) form streams the layout as partitions/jobs.
    auto rendered = flowView->SerializeAsYsonString();
    EXPECT_TRUE(TryGetAny(rendered.AsStringBuf(), "/state/execution_spec/layout/partitions/" + ToString(partition->PartitionId)));
    EXPECT_TRUE(TryGetAny(rendered.AsStringBuf(), "/state/execution_spec/layout/jobs/" + ToString(job->JobId)));

    // Invariant: the layout's default (persisted) serialization stays empty — the render above must
    // not leak into how the state struct serializes by default.
    EXPECT_FALSE(TryGetAny(ConvertToYsonString(flowView->State->ExecutionSpec->Layout).AsStringBuf(), "/partitions"));
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowLayoutMutationTest, Multithread)
{
    constexpr ssize_t numPartitions = 8;
    constexpr ssize_t numReaders = 10;
    constexpr ssize_t waitTime = 10;

    std::string someWorker = "worker";
    TComputationId someComputation = "computation";
    TIncarnationId someIncarnationId = TIncarnationId(TGuid::Create());
    TPartitionId partitionIds[numPartitions];
    for (auto& partitionId : partitionIds) {
        partitionId = TPartitionId(TGuid::Create());
    }
    TJobId jobIds[numPartitions];
    for (auto& jobId : jobIds) {
        jobId = TJobId(TGuid::Create());
    }

    auto flowState = New<TFlowState>();
    auto storageHandler = New<TStorageHandler>();
    auto persistedControl = New<TPersistedStateControl<std::string>>(storageHandler);
    flowState->AttachToControl(persistedControl);
    persistedControl->Recover();
    auto ephemeralState = New<TFlowEphemeralState>();
    ephemeralState->WorkerIncarnationsJobs[someIncarnationId];
    auto keeper = New<TFlowViewKeeper>();
    keeper->Init(flowState, ephemeralState, New<TVersionedPipelineSpec>(), New<TVersionedDynamicPipelineSpec>());

    std::atomic<bool> done = false;

    auto writerFunc = [&] {
        while (!done) {
            auto currentFlowView = keeper->GetFlowView();

            auto newFlowView = currentFlowView->CopyPtr();
            newFlowView->State = newFlowView->State->Clone();
            newFlowView->EphemeralState = CloneYsonStruct(newFlowView->EphemeralState);
            newFlowView->State->StartMutation();

            const auto& layout = newFlowView->State->ExecutionSpec->Layout;
            int i = RandomNumber<ui64>(numPartitions);
            if (layout->Partitions.contains(partitionIds[i])) {
                layout->RemoveJob(jobIds[i], EJobFinishReason::Unknown);
                layout->RemovePartition(partitionIds[i]);
                EraseOrCrash(newFlowView->EphemeralState->WorkerIncarnationsJobs[someIncarnationId], jobIds[i]);
            } else {
                auto partition = New<TPartition>();
                partition->PartitionId = partitionIds[i];
                partition->ComputationId = someComputation;
                partition->State = EPartitionState::Executing;
                partition->StateEpoch = 1;
                partition->StateTimestamp = TInstant::Now();
                layout->CreatePartition(partition);
                auto job = New<TJob>();
                job->JobId = jobIds[i];
                job->WorkerAddress = someWorker;
                job->WorkerIncarnationId = someIncarnationId;
                job->PartitionId = partitionIds[i];
                layout->CreateJob(job);
                EmplaceOrCrash(newFlowView->EphemeralState->WorkerIncarnationsJobs[someIncarnationId], jobIds[i]);
            }
            newFlowView->State->CommitMutation();
            keeper->SetStates(newFlowView->State, newFlowView->EphemeralState);
        }
    };

    auto readerFunc = [&] {
        while (!done) {
            auto currentFlowView = keeper->GetFlowView();
            for (const auto& id : currentFlowView->EphemeralState->WorkerIncarnationsJobs[someIncarnationId]) {
                GetOrCrash(currentFlowView->State->ExecutionSpec->Layout->Jobs, id);
            }
        }
    };

    std::vector<std::thread> threads;
    threads.push_back(std::thread(writerFunc));
    for (size_t i = 0; i < numReaders; i++) {
        threads.push_back(std::thread(readerFunc));
    }

    sleep(waitTime);
    done = true;
    for (auto& thread : threads) {
        thread.join();
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowViewKeeperTest, SetFeedbackFencesOnStaleSpecVersion)
{
    auto keeper = New<TFlowViewKeeper>();
    auto specV0 = New<TVersionedPipelineSpec>();
    keeper->Init(New<TFlowState>(), New<TFlowEphemeralState>(), specV0, New<TVersionedDynamicPipelineSpec>());

    // Reader captures spec version under which CollectFeedback is computed.
    auto snapshot = keeper->GetFlowView();
    auto expectedSpecVersion = snapshot->CurrentSpec->GetVersion();

    // Barrier crossed: a new static spec is installed, dropping the previous feedback.
    auto specV1 = New<TVersionedPipelineSpec>();
    specV1->Bump(TestVersionProvider());
    keeper->SetSpecs(specV1, std::nullopt);
    EXPECT_NE(expectedSpecVersion, keeper->GetFlowView()->CurrentSpec->GetVersion());
    EXPECT_TRUE(keeper->GetFlowView()->Feedback->PartitionJobStatuses.empty());

    // Stale feedback computed before the barrier must not clobber the post-barrier empty feedback.
    auto staleFeedback = New<TFlowFeedback>();
    staleFeedback->PartitionJobStatuses.emplace(TPartitionId(TGuid::Create()), New<TPartitionJobStatus>());
    EXPECT_FALSE(keeper->SetFeedback(staleFeedback, expectedSpecVersion));
    EXPECT_TRUE(keeper->GetFlowView()->Feedback->PartitionJobStatuses.empty());

    // Feedback computed against the current spec version installs cleanly.
    auto freshFeedback = New<TFlowFeedback>();
    freshFeedback->PartitionJobStatuses.emplace(TPartitionId(TGuid::Create()), New<TPartitionJobStatus>());
    EXPECT_TRUE(keeper->SetFeedback(freshFeedback, keeper->GetFlowView()->CurrentSpec->GetVersion()));
    EXPECT_EQ(keeper->GetFlowView()->Feedback->PartitionJobStatuses.size(), 1ull);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TInputMetricsAggregationTest, IgnoresStaleJobStatuses)
{
    const TComputationId computationId("computation");
    const TInstant staleUpdateTime = TInstant::Seconds(50);
    const TInstant minUpdateTime = TInstant::Seconds(100);
    const TInstant freshUpdateTime = TInstant::Seconds(200);

    auto flowState = New<TFlowState>();
    auto storageHandler = New<TStorageHandler>();
    auto persistedControl = New<TPersistedStateControl<std::string>>(storageHandler);
    flowState->AttachToControl(persistedControl);
    persistedControl->Recover();
    flowState->StartMutation();

    auto addPartition = [&] {
        auto partition = New<TPartition>();
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->ComputationId = computationId;
        partition->State = EPartitionState::Executing;
        partition->StateEpoch = 1;
        partition->StateTimestamp = TInstant::Seconds(1);
        flowState->ExecutionSpec->Layout->CreatePartition(partition);
        return partition->PartitionId;
    };

    auto stalePartitionId = addPartition();
    auto freshPartitionId = addPartition();
    flowState->CommitMutation();

    auto flowView = New<TFlowView>();
    flowView->State = flowState;
    flowView->Feedback = New<TFlowFeedback>();

    auto addStatus = [&] (TPartitionId partitionId, TInstant updateTime, double messagesPerSecond) {
        auto inputMetrics = New<TNodeInputMetrics>();
        inputMetrics->Global.MessagesPerSecond = messagesPerSecond;

        auto jobStatus = New<TJobStatus>();
        jobStatus->InputMetrics = std::move(inputMetrics);

        auto partitionJobStatus = New<TPartitionJobStatus>();
        partitionJobStatus->CurrentJobStatusUpdateTime = updateTime;
        partitionJobStatus->CurrentJobStatus = std::move(jobStatus);
        flowView->Feedback->PartitionJobStatuses.emplace(partitionId, std::move(partitionJobStatus));
    };

    addStatus(stalePartitionId, staleUpdateTime, 100.0);
    addStatus(freshPartitionId, freshUpdateTime, 5.0);

    auto metrics = AggregateInputMetricsByComputation(flowView, minUpdateTime);
    ASSERT_EQ(metrics.size(), 1u);
    const auto& computationMetrics = GetOrCrash(metrics, computationId);
    ASSERT_TRUE(computationMetrics->Global);
    EXPECT_DOUBLE_EQ(computationMetrics->Global->Total.MessagesPerSecond, 5.0);
    EXPECT_DOUBLE_EQ(computationMetrics->Global->Avg.MessagesPerSecond, 5.0);
    EXPECT_DOUBLE_EQ(computationMetrics->Global->Max.MessagesPerSecond, 5.0);

    EXPECT_TRUE(AggregateInputMetricsByComputation(flowView, freshUpdateTime + TDuration::Seconds(1)).empty());
}

////////////////////////////////////////////////////////////////////////////////

TEST(TPerformanceMetricsAggregationTest, RatesAggregateButJobIdentityDoesNot)
{
    auto makeMetrics = [] (double cpu, double messages, TInstant startTime) {
        auto metrics = New<TNodePerformanceMetrics>();
        metrics->CpuUsage10m = cpu;
        metrics->MessagesPerSecond10m = messages;
        metrics->MetricsStartTime = startTime;
        metrics->FlowCoreVersion = "v1";
        metrics->PipelineSpecVersion = TVersion(7);
        return metrics;
    };

    auto aggregated = AggregateNodePerformanceMetrics({
        makeMetrics(1.0, 100.0, TInstant::Seconds(10)),
        makeMetrics(3.0, 300.0, TInstant::Seconds(20)),
    });

    EXPECT_DOUBLE_EQ(*aggregated->Total->MessagesPerSecond10m, 400.0);
    EXPECT_DOUBLE_EQ(*aggregated->Avg->MessagesPerSecond10m, 200.0);
    EXPECT_DOUBLE_EQ(*aggregated->Max->MessagesPerSecond10m, 300.0);
    EXPECT_DOUBLE_EQ(*aggregated->Total->CpuUsage10m, 4.0);

    for (const auto& metrics : {aggregated->Total, aggregated->Avg, aggregated->Max}) {
        EXPECT_FALSE(metrics->MetricsStartTime.has_value());
        EXPECT_FALSE(metrics->FlowCoreVersion.has_value());
        EXPECT_FALSE(metrics->PipelineSpecVersion.has_value());
    }
}

////////////////////////////////////////////////////////////////////////////////

//! A binary rollback loads persisted state written by a newer binary: fields it does not know
//! must be dropped, not rejected.
TEST(TPersistedStateCompatibilityTest, UnknownFieldsAreDropped)
{
    auto partition = ConvertTo<TPartitionPtr>(TYsonString(TString(
        "{partition_id=\"1-2-3-4\"; computation_id=c; state_epoch=1; state_timestamp=1; future_field=#}")));
    EXPECT_EQ(partition->ComputationId, TComputationId("c"));

    auto flowState = ConvertTo<TFlowStatePtr>(TYsonString(TString(
        "{balancer_state={groups={g={worker_coef_edges={a={b={from=a; to=b; obs=0.1; weight=1.0; updated_at=1; future_field=1}}}}}; "
        "partition_histories={\"1-2-3-4\"={worker_address=w; cpu_usage=1.0; future_field=1}}; future_field=1}; future_field=1}")));
    ASSERT_EQ(flowState->BalancerState->Groups.size(), 1u);
    EXPECT_EQ(flowState->BalancerState->Groups.at(TWorkerGroupId("g"))->WorkerCoefEdges.at("a").size(), 1u);
    ASSERT_EQ(flowState->BalancerState->PartitionHistories.size(), 1u);
    EXPECT_EQ(flowState->BalancerState->PartitionHistories.begin()->second->WorkerAddress, "w");
}

////////////////////////////////////////////////////////////////////////////////

TEST(TExecutionSpecEpochTest, AdvancesForEveryVersionComponent)
{
    auto versions = New<TExecutionSpecVersions>();
    i64 nextClockVersion = static_cast<i64>(
        NTransactionClient::TimestampFromUnixTime(1'784'633'264).Underlying());

    auto updateClockVersion = [&] (TVersion& version) {
        const auto previousEpoch = versions->GetEpoch();
        version = TVersion(++nextClockVersion);
        EXPECT_GT(versions->GetEpoch(), previousEpoch);
    };

    updateClockVersion(versions->PipelineStateVersion);
    updateClockVersion(versions->PipelineSpecVersion);
    updateClockVersion(versions->ExtendedPipelineSpecVersion);
    updateClockVersion(versions->DynamicPipelineSpecVersion);

    const auto previousEpoch = versions->GetEpoch();
    versions->LayoutVersion = TVersion(1);
    EXPECT_GT(versions->GetEpoch(), previousEpoch);
}

TEST(TExecutionSpecEpochTest, RemainsPositivePastTheOld2038OverflowBoundary)
{
    const i64 clockVersion = static_cast<i64>(
        NTransactionClient::TimestampFromUnixTime(1ULL << 31).Underlying());
    auto versions = New<TExecutionSpecVersions>();
    versions->PipelineStateVersion = TVersion(clockVersion + 1);
    versions->PipelineSpecVersion = TVersion(clockVersion + 2);
    versions->ExtendedPipelineSpecVersion = TVersion(clockVersion + 3);
    versions->DynamicPipelineSpecVersion = TVersion(clockVersion + 4);
    versions->LayoutVersion = TVersion(5);

    EXPECT_EQ(versions->GetEpoch(), clockVersion + 9);
    EXPECT_GT(versions->GetEpoch(), 0);
}

////////////////////////////////////////////////////////////////////////////////

//! Must return synced FlowView for testing.
TFlowViewPtr CreateSyncedFlowView()
{
    return New<TFlowView>();
}

TEST(TFlowCoreTargetTest, FollowsExecutionSpecUpdates)
{
    auto controllerSpec = New<TExecutionSpec>();
    auto workerSpec = New<TExecutionSpec>();
    auto synchronize = [&] {
        auto versions = ConvertTo<TExecutionSpecVersionsPtr>(ConvertToYsonString(BuildExecutionSpecVersions(workerSpec)));
        auto [update, rows] = PrepareExecutionSpecUpdate(controllerSpec, versions);
        update = ConvertTo<TExecutionSpecPtr>(ConvertToYsonString(update));
        workerSpec = ApplyExecutionSpecUpdate(workerSpec, update, rows);
    };

    for (const auto& target : {"first-core-target", "second-core-target", ""}) {
        controllerSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget(target), TestVersionProvider());
        synchronize();
        EXPECT_EQ(workerSpec->FlowCoreTarget->GetValue(), controllerSpec->FlowCoreTarget->GetValue());
        EXPECT_EQ(workerSpec->FlowCoreTarget->GetVersion(), controllerSpec->FlowCoreTarget->GetVersion());

        synchronize();
        EXPECT_EQ(workerSpec->FlowCoreTarget->GetValue(), controllerSpec->FlowCoreTarget->GetValue());
        EXPECT_EQ(workerSpec->FlowCoreTarget->GetVersion(), controllerSpec->FlowCoreTarget->GetVersion());
    }
}

TEST(TExecutionSpecEpochTest, InputProgressFollowsHeartbeatsWithoutChangingEpoch)
{
    const TStreamId streamId("input");
    auto controller = New<TExecutionSpec>();
    auto worker = New<TExecutionSpec>();
    const auto epoch = controller->GetEpoch();
    auto heartbeat = [&] {
        auto versions = ConvertTo<TExecutionSpecVersionsPtr>(ConvertToYsonString(BuildExecutionSpecVersions(worker)));
        auto [update, rows] = PrepareExecutionSpecUpdate(controller, versions);
        update = ConvertTo<TExecutionSpecPtr>(ConvertToYsonString(update));
        worker = ApplyExecutionSpecUpdate(worker, update, rows);
        EXPECT_EQ(controller->GetEpoch(), epoch);
        EXPECT_EQ(worker->GetEpoch(), epoch);
        EXPECT_EQ(BuildExecutionSpecVersions(worker)->GetEpoch(), epoch);
        return update->InputStreamsProgress->GetVersion();
    };

    auto progress = New<TStreamProgress>();
    progress->Epoch = epoch;
    progress->State = EStreamState::Drained;
    progress->SystemWatermark = TSystemTimestamp(10);
    progress->EventWatermark = TSystemTimestamp(7);
    ASSERT_TRUE(controller->InputStreamsProgress->TrySetValue({{streamId, progress}}, TestVersionProvider()));
    EXPECT_EQ(heartbeat(), controller->InputStreamsProgress->GetVersion());
    const auto& received = GetOrCrash(worker->InputStreamsProgress->GetValue(), streamId);
    EXPECT_EQ(received->Epoch, epoch);
    EXPECT_EQ(received->State, EStreamState::Drained);
    EXPECT_EQ(received->SystemWatermark, TSystemTimestamp(10));
    EXPECT_EQ(received->EventWatermark, TSystemTimestamp(7));

    EXPECT_EQ(heartbeat(), TVersion(0));
    EXPECT_TRUE(worker->InputStreamsProgress->GetValue().contains(streamId));

    ASSERT_TRUE(controller->InputStreamsProgress->TrySetValue({}, TestVersionProvider()));
    EXPECT_EQ(heartbeat(), controller->InputStreamsProgress->GetVersion());
    EXPECT_TRUE(worker->InputStreamsProgress->GetValue().empty());
}

TEST(TFlowCoreTargetTest, EmptyTargetPasses)
{
    auto flowView = CreateSyncedFlowView();
    EXPECT_TRUE(flowView->State->ExecutionSpec->FlowCoreTarget->GetValue().Underlying().empty());
    EXPECT_TRUE(CheckFlowCoreTarget(flowView, GetBinaryChecksum()));
}

TEST(TFlowCoreTargetTest, MatchingTargetPasses)
{
    auto flowView = CreateSyncedFlowView();
    flowView->State->ExecutionSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget(GetBinaryChecksum()), TestVersionProvider());
    EXPECT_TRUE(CheckFlowCoreTarget(flowView, GetBinaryChecksum()));
}

TEST(TFlowCoreTargetTest, MismatchingTargetFails)
{
    auto flowView = CreateSyncedFlowView();
    flowView->State->ExecutionSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget("mismatch_version"), TestVersionProvider());
    EXPECT_FALSE(CheckFlowCoreTarget(flowView, GetBinaryChecksum()));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
