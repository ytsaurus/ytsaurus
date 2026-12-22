#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/partitioning/partitioning_helpers.h>

namespace NYT::NFlow {

using NYT::ToProto;

using namespace NLogging;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

namespace {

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

} // namespace

////////////////////////////////////////////////////////////////////////////////

// Declared as friend class in TBlockedStreamComputer.
class TBlockedStreamComputerTest
    : public ::testing::Test
{
public:
    using TBlockingRange = std::tuple<TKey, TKey, std::vector<TStreamId>>;

    static inline const TComputationId ComputationId = "ComputationA";
    static inline const TStreamId StreamA = "StreamA";
    static inline const TStreamId StreamB = "StreamB";

    TPipelineSpecPtr Spec;
    TComputationSpecPtr ComputationSpec;
    TFlowViewPtr FlowView;
    TFlowLayoutPtr Layout;

    void SetUp() override
    {
        Spec = New<TPipelineSpec>();

        ComputationSpec = New<TComputationSpec>();
        ComputationSpec->OutputStreamIds = {StreamA, StreamB};
        ComputationSpec->DistributionOrdering = EDistributionOrdering::Strict;
        Spec->Computations[ComputationId] = ComputationSpec;

        FlowView = New<TFlowView>();
        FlowView->State->ExecutionSpec->PipelineSpec->TrySetValue(Spec, TestVersionProvider());

        Layout = FlowView->State->ExecutionSpec->Layout;

        auto persistedControl = New<TPersistedStateControl<std::string>>(New<TStorageHandler>());
        FlowView->State->AttachToControl(persistedControl);
        persistedControl->Recover();
        FlowView->State->StartMutation();
    }

    TPartitionPtr CreateInterruptingPartition(const TKey& lower, const TKey& upper)
    {
        auto partition = New<TPartition>();
        partition->ComputationId = ComputationId;
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->LowerKey = lower;
        partition->UpperKey = upper;
        Layout->Partitions.insert_or_assign(partition->PartitionId, partition);
        return partition;
    }

    TPartitionPtr CreateInterruptingPartition(const TKey& sourceKey)
    {
        auto partition = New<TPartition>();
        partition->ComputationId = ComputationId;
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->SourceKey = sourceKey;
        Layout->Partitions.insert_or_assign(partition->PartitionId, partition);
        return partition;
    }

    void FillCompletedStreams(const TPartitionPtr& partition, const THashSet<TStreamId>& completedStreams)
    {
        auto status = New<TPartitionJobStatus>();
        auto job = New<TJobStatus>();
        auto* streams = job->mutable_traverse()->mutable_streams();
        for (const auto& streamId : completedStreams) {
            GetOrCreateJobStream(streams, streamId.Underlying()).set_state(TJobStatus::TStream::COMPLETED);
        }
        status->LastTraverseData = TTraverseSnapshot(std::move(job));
        FlowView->Feedback->PartitionJobStatuses[partition->PartitionId] = std::move(status);
    }

    template <class... TArgs>
    std::vector<TStreamId> GetBlockedStreams(TBlockedStreamComputer& computer, TArgs&&... args)
    {
        auto result = computer.GetBlockedStreams(std::forward<TArgs>(args)...);
        std::vector<TStreamId> resultVector(result.begin(), result.end());
        Sort(resultVector);
        return resultVector;
    }

    std::vector<TBlockingRange> GetBlockingRanges(TBlockedStreamComputer& computer)
    {
        std::vector<TBlockingRange> result;
        for (const auto& [lower, value] : computer.BlockingRanges_) {
            auto blockingStreams = std::vector<TStreamId>(value.BlockingStreams.begin(), value.BlockingStreams.end());
            Sort(blockingStreams);
            result.emplace_back(lower, value.Upper, blockingStreams);
        }
        return result;
    }
};

////////////////////////////////////////////////////////////////////////////////

namespace {

TEST_F(TBlockedStreamComputerTest, NoPartitions)
{
    TBlockedStreamComputer computer(FlowView, {}, TLogger("test"));

    EXPECT_THAT(GetBlockingRanges(computer), ::testing::ElementsAre(TBlockingRange(MinKey(), MaxKey(), {})));

    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(42)), ::testing::ElementsAre());                  // Source key.
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(42), MakeUintKey(43)), ::testing::ElementsAre()); // Range.
}

TEST_F(TBlockedStreamComputerTest, OneInterruptingRangePartition)
{

    auto partition = CreateInterruptingPartition(MakeUintKey(10), MakeUintKey(20));

    {
        TBlockedStreamComputer computer(FlowView, {partition->PartitionId}, TLogger("test"));
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(1), MakeUintKey(10)), ::testing::ElementsAre());
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(20), MakeUintKey(30)), ::testing::ElementsAre());
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(11), MakeUintKey(15)), ::testing::ElementsAre(StreamA, StreamB));
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(9), MakeUintKey(11)), ::testing::ElementsAre(StreamA, StreamB));
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(9), MakeUintKey(21)), ::testing::ElementsAre(StreamA, StreamB));
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(19), MakeUintKey(21)), ::testing::ElementsAre(StreamA, StreamB));
        EXPECT_THAT(GetBlockedStreams(computer, MinKey(), MaxKey()), ::testing::ElementsAre(StreamA, StreamB));
    }

    FillCompletedStreams(partition, {StreamA});
    {
        TBlockedStreamComputer computer(FlowView, {partition->PartitionId}, TLogger("test"));
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(9), MakeUintKey(11)), ::testing::ElementsAre(StreamB));
    }

    FillCompletedStreams(partition, {StreamA, StreamB});
    {
        TBlockedStreamComputer computer(FlowView, {partition->PartitionId}, TLogger("test"));
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(9), MakeUintKey(11)), ::testing::ElementsAre());
    }
}

TEST_F(TBlockedStreamComputerTest, WindowCompletionOnlyUnblocksTheCurrentJobAndEpoch)
{
    Spec->ExperimentalProgressMode = EProgressMode::InflightWindows;
    auto partition = CreateInterruptingPartition(MakeUintKey(10));
    partition->CurrentJobId = TJobId(TGuid::Create());
    auto status = New<TPartitionJobStatus>();
    status->CurrentJobId = partition->CurrentJobId;
    status->CurrentJobStatus = New<TJobStatus>();
    ToProto(status->CurrentJobStatus->mutable_job_id(), *partition->CurrentJobId);
    status->CurrentJobStatus->set_epoch(FlowView->State->ExecutionSpec->GetEpoch());
    status->LastCompletedOutputStreamIds.insert(StreamA);
    FlowView->Feedback->PartitionJobStatuses[partition->PartitionId] = status;

    auto blocked = [&] {
        TBlockedStreamComputer computer(FlowView, {partition->PartitionId}, TLogger("test"));
        return GetBlockedStreams(computer, MakeUintKey(10));
    };
    EXPECT_THAT(blocked(), ::testing::ElementsAre(StreamB));
    status->CurrentJobStatus->set_epoch(status->CurrentJobStatus->epoch() - 1);
    EXPECT_THAT(blocked(), ::testing::ElementsAre(StreamA, StreamB));
    status->CurrentJobStatus->set_epoch(status->CurrentJobStatus->epoch() + 1);
    partition->CurrentJobId = TJobId(TGuid::Create());
    EXPECT_THAT(blocked(), ::testing::ElementsAre(StreamA, StreamB));
}

TEST_F(TBlockedStreamComputerTest, OneInterruptingSourceKeyPartition)
{

    auto partition = CreateInterruptingPartition(MakeUintKey(10));

    {
        TBlockedStreamComputer computer(FlowView, {partition->PartitionId}, TLogger("test"));
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(20)), ::testing::ElementsAre());
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(10)), ::testing::ElementsAre(StreamA, StreamB));
    }

    FillCompletedStreams(partition, {StreamA});
    {
        TBlockedStreamComputer computer(FlowView, {partition->PartitionId}, TLogger("test"));
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(10)), ::testing::ElementsAre(StreamB));
    }

    FillCompletedStreams(partition, {StreamA, StreamB});
    {
        TBlockedStreamComputer computer(FlowView, {partition->PartitionId}, TLogger("test"));
        EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(10)), ::testing::ElementsAre());
    }
}

TEST_F(TBlockedStreamComputerTest, TwoOverlappingInterruptingRangePartition)
{
    auto partitionA = CreateInterruptingPartition(MakeUintKey(10), MakeUintKey(30));
    FillCompletedStreams(partitionA, {StreamB}); // StreamA is blocked.
    auto partitionB = CreateInterruptingPartition(MakeUintKey(20), MakeUintKey(40));
    FillCompletedStreams(partitionB, {StreamA}); // StreamB is blocked.

    TBlockedStreamComputer computer(FlowView, {partitionA->PartitionId, partitionB->PartitionId}, TLogger("test"));

    EXPECT_THAT(GetBlockingRanges(computer),
        ::testing::ElementsAre(
            TBlockingRange(MinKey(), MakeUintKey(10), {}),
            TBlockingRange(MakeUintKey(10), MakeUintKey(20), {StreamA}),
            TBlockingRange(MakeUintKey(20), MakeUintKey(30), {StreamA, StreamB}),
            TBlockingRange(MakeUintKey(30), MakeUintKey(40), {StreamB}),
            TBlockingRange(MakeUintKey(40), MaxKey(), {})));

    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(1), MakeUintKey(10)), ::testing::ElementsAre());
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(11), MakeUintKey(15)), ::testing::ElementsAre(StreamA));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(11), MakeUintKey(25)), ::testing::ElementsAre(StreamA, StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(23), MakeUintKey(25)), ::testing::ElementsAre(StreamA, StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(1), MakeUintKey(55)), ::testing::ElementsAre(StreamA, StreamB));

    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(25), MakeUintKey(55)), ::testing::ElementsAre(StreamA, StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(35), MakeUintKey(36)), ::testing::ElementsAre(StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(35), MaxKey()), ::testing::ElementsAre(StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(50), MaxKey()), ::testing::ElementsAre());
}

TEST_F(TBlockedStreamComputerTest, TwoIndependentInterruptingRangePartition)
{
    auto partitionA = CreateInterruptingPartition(MakeUintKey(10), MakeUintKey(20));
    FillCompletedStreams(partitionA, {StreamB}); // StreamA is blocked.
    auto partitionB = CreateInterruptingPartition(MakeUintKey(30), MakeUintKey(40));
    FillCompletedStreams(partitionB, {StreamA}); // StreamB is blocked.

    TBlockedStreamComputer computer(FlowView, {partitionA->PartitionId, partitionB->PartitionId}, TLogger("test"));

    EXPECT_THAT(GetBlockingRanges(computer),
        ::testing::ElementsAre(
            TBlockingRange(MinKey(), MakeUintKey(10), {}),
            TBlockingRange(MakeUintKey(10), MakeUintKey(20), {StreamA}),
            TBlockingRange(MakeUintKey(20), MakeUintKey(30), {}),
            TBlockingRange(MakeUintKey(30), MakeUintKey(40), {StreamB}),
            TBlockingRange(MakeUintKey(40), MaxKey(), {})));

    EXPECT_THAT(GetBlockedStreams(computer, MinKey(), MakeUintKey(10)), ::testing::ElementsAre());
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(10), MakeUintKey(20)), ::testing::ElementsAre(StreamA));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(20), MakeUintKey(30)), ::testing::ElementsAre());
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(30), MakeUintKey(40)), ::testing::ElementsAre(StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(39), MakeUintKey(40)), ::testing::ElementsAre(StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(40), MaxKey()), ::testing::ElementsAre());
}

TEST_F(TBlockedStreamComputerTest, MinMaxInterruptingRangePartition)
{
    auto partitionA = CreateInterruptingPartition(MinKey(), MakeUintKey(10));
    FillCompletedStreams(partitionA, {StreamB}); // StreamA is blocked.
    auto partitionB = CreateInterruptingPartition(MakeUintKey(20), MaxKey());
    FillCompletedStreams(partitionB, {StreamA}); // StreamB is blocked.

    TBlockedStreamComputer computer(FlowView, {partitionA->PartitionId, partitionB->PartitionId}, TLogger("test"));

    EXPECT_THAT(GetBlockingRanges(computer),
        ::testing::ElementsAre(
            TBlockingRange(MinKey(), MakeUintKey(10), {StreamA}),
            TBlockingRange(MakeUintKey(10), MakeUintKey(20), {}),
            TBlockingRange(MakeUintKey(20), MaxKey(), {StreamB})));

    EXPECT_THAT(GetBlockedStreams(computer, MinKey(), MakeUintKey(5)), ::testing::ElementsAre(StreamA));
    EXPECT_THAT(GetBlockedStreams(computer, MinKey(), MakeUintKey(15)), ::testing::ElementsAre(StreamA));
    EXPECT_THAT(GetBlockedStreams(computer, MinKey(), MakeUintKey(25)), ::testing::ElementsAre(StreamA, StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MinKey(), MaxKey()), ::testing::ElementsAre(StreamA, StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(5), MaxKey()), ::testing::ElementsAre(StreamA, StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(15), MaxKey()), ::testing::ElementsAre(StreamB));
    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(25), MaxKey()), ::testing::ElementsAre(StreamB));

    EXPECT_THAT(GetBlockedStreams(computer, MakeUintKey(10), MakeUintKey(20)), ::testing::ElementsAre());
}

////////////////////////////////////////////////////////////////////////////////

class TResourceBalancingWorkerCountTest
    : public ::testing::Test
{
protected:
    const TFlowViewPtr FlowView_ = New<TFlowView>();
    const TPipelineSpecPtr Spec_ = New<TPipelineSpec>();

    void SetUp() override
    {
        auto control = New<TPersistedStateControl<std::string>>(New<TStorageHandler>());
        FlowView_->State->AttachToControl(control);
        control->Recover();
        FlowView_->State->ExecutionSpec->PipelineSpec->TrySetValue(Spec_, TestVersionProvider());
        auto dynamic = New<TDynamicPipelineSpec>();
        dynamic->JobManager->BalancerType = EJobBalancerType::ResourceQueue;
        FlowView_->State->ExecutionSpec->DynamicPipelineSpec->TrySetValue(dynamic, TestVersionProvider());
        FlowView_->State->StartMutation();
    }

    TJobPtr AddJob(const TComputationId& computationId, const std::string& address)
    {
        auto partition = New<TPartition>();
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->ComputationId = computationId;
        partition->State = EPartitionState::Executing;
        auto job = New<TJob>();
        job->JobId = TJobId(TGuid::Create());
        job->PartitionId = partition->PartitionId;
        job->WorkerAddress = address;
        partition->CurrentJobId = job->JobId;
        const auto& layout = FlowView_->State->ExecutionSpec->Layout;
        layout->Partitions.emplace(partition->PartitionId, partition);
        layout->Jobs.emplace(job->JobId, job);
        return job;
    }
};

TEST_F(TResourceBalancingWorkerCountTest, CountsDistinctLiveCurrentOwnersAndRefreshes)
{
    const TComputationId first("first");
    const TComputationId second("second");
    Spec_->Computations[first] = New<TComputationSpec>();
    Spec_->Computations[second] = New<TComputationSpec>();
    for (const auto& address : {"one", "two", "idle", "restarted"}) {
        FlowView_->State->Workers.emplace(address, New<TWorker>());
    }

    AddJob(first, "one");
    AddJob(first, "one");
    AddJob(first, "two");
    AddJob(second, "two");
    AddJob(first, "missing");
    auto restarted = AddJob(first, "restarted");
    restarted->WorkerIncarnationId = TIncarnationId(TGuid::Create());
    auto obsolete = AddJob(first, "idle");
    const auto& layout = FlowView_->State->ExecutionSpec->Layout;
    GetOrCrash(layout->Partitions, obsolete->PartitionId)->CurrentJobId.reset();
    auto completed = AddJob(first, "idle");
    GetOrCrash(layout->Partitions, completed->PartitionId)->State = EPartitionState::Completed;
    auto orphan = AddJob(first, "idle");
    layout->Partitions.erase(orphan->PartitionId);

    FlowView_->State->ExecutionSpec->PipelineSpec->TrySetValue(Spec_, TestVersionProvider());
    auto counts = ComputeResourceBalancingWorkerCounts(FlowView_);
    EXPECT_EQ(GetOrCrash(counts, first), 2);
    EXPECT_EQ(GetOrCrash(counts, second), 1);
    FlowView_->State->Workers.erase("two");
    counts = ComputeResourceBalancingWorkerCounts(FlowView_);
    EXPECT_EQ(GetOrCrash(counts, first), 1);
    EXPECT_EQ(GetOrCrash(counts, second), 0);
}

TEST_F(TResourceBalancingWorkerCountTest, CountsLargeLayout)
{
    constexpr int ComputationCount = 200;
    constexpr int WorkerCount = 300;
    constexpr int JobsPerWorker = 5;
    std::vector<std::string> addresses;
    for (int index = 0; index < WorkerCount; ++index) {
        addresses.push_back(Format("flow-worker-%v.cluster.yandex.net:9012", index));
        FlowView_->State->Workers.emplace(addresses.back(), New<TWorker>());
    }

    for (int index = 0; index < ComputationCount; ++index) {
        const TComputationId computationId(Format("computation-%v", index));
        Spec_->Computations[computationId] = New<TComputationSpec>();
        for (const auto& address : addresses) {
            for (int job = 0; job < JobsPerWorker; ++job) {
                AddJob(computationId, address);
            }
        }
    }

    FlowView_->State->ExecutionSpec->PipelineSpec->TrySetValue(Spec_, TestVersionProvider());
    const auto start = TInstant::Now();
    const auto counts = ComputeResourceBalancingWorkerCounts(FlowView_);
    RecordProperty("worker_count_duration_ms", (TInstant::Now() - start).MilliSeconds());
    ASSERT_EQ(std::ssize(counts), ComputationCount);
    for (const auto& [_, count] : counts) {
        EXPECT_EQ(count, WorkerCount);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
