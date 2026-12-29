#include <yt/yt/flow/library/cpp/worker/buffer_state_manager.h>
#include <yt/yt/flow/library/cpp/worker/input_buffer.h>
#include <yt/yt/flow/library/cpp/worker/job_spec.h>
#include <yt/yt/flow/library/cpp/worker/lineage_tracker.h>

#include <yt/yt/flow/library/cpp/common/buffer_warmup.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/actions/invoker_util.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <array>
#include <deque>

namespace NYT::NFlow::NWorker {
namespace {

using namespace NConcurrency;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

class TMockTimeProvider
    : public TRefCounted
{
public:
    TMockTimeProvider()
        : CurrentTime_(TInstant::Zero().MicroSeconds())
    { }

    TInstant Now() const
    {
        return TInstant::MicroSeconds(CurrentTime_.load(std::memory_order::relaxed));
    }

    void Set(TInstant time)
    {
        CurrentTime_.store(time.MicroSeconds(), std::memory_order::relaxed);
    }

    std::function<TInstant()> GetProvider() const
    {
        return [thisStrong = MakeStrong(this)] {
            return thisStrong->Now();
        };
    }

private:
    std::atomic<i64> CurrentTime_;
};

DEFINE_REFCOUNTED_TYPE(TMockTimeProvider);

////////////////////////////////////////////////////////////////////////////////

class TMockJobDirectory
    : public IJobDirectory
{
public:
    std::function<void()> OnPartitionCount;

    explicit TMockJobDirectory(i64 partitionCount)
        : PartitionCount_(partitionCount)
    { }

    void Reconfigure(const TFlowLayoutPtr& /*flowLayout*/, const TPipelineSpecPtr& /*pipelineSpec*/) override
    { }

    TJobDirectorySnapshotPtr GetSnapshot() const override
    {
        return New<TJobDirectorySnapshot>(
            THashMap<TComputationId, NTableClient::TTableSchemaPtr>{},
            /*converterCache*/ nullptr,
            THashMap<TComputationId, TJobDirectorySnapshot::TComputationRouting>{},
            THashSet<TJobId>{},
            THashSet<TJobId>{},
            THashSet<std::string>{},
            NLogging::TLogger());
    }

    i64 GetPartitionCount(const TComputationId& /*computationId*/) const override
    {
        if (OnPartitionCount) {
            OnPartitionCount();
        }
        return PartitionCount_;
    }

    std::optional<TMessageRoute> FindRouteByKey(const TComputationId& /*computationId*/, const TKey& /*key*/) const override
    {
        return std::nullopt;
    }

    DEFINE_SIGNAL_OVERRIDE(TSnapshotPublishedSignature, SnapshotPublished);

private:
    const i64 PartitionCount_;
};

DEFINE_REFCOUNTED_TYPE(TMockJobDirectory);

////////////////////////////////////////////////////////////////////////////////

TDynamicBufferStateManagerSpecPtr CreateDefaultDynamicSpec()
{
    return New<TDynamicBufferStateManagerSpec>();
}

TDynamicBufferStateManagerSpecPtr CreateDynamicSpec(
    i64 inputGuarantee,
    i64 inputLimit,
    i64 outputGuarantee,
    i64 outputLimit)
{
    auto makeOneSide = [&] (i64 guarantee, i64 limit) {
        auto spec = New<TDynamicBufferStateManagerSpec::TOneSideBufferSpec>();
        spec->FairSharePool = NYTree::TSize(limit * 10);
        spec->JobGuarantee = NYTree::TSize(guarantee);
        spec->JobLimit = NYTree::TSize(limit);
        spec->MaxDuration = TDuration::Minutes(1);
        return spec;
    };

    auto spec = New<TDynamicBufferStateManagerSpec>();
    spec->EnableV2 = false;
    spec->DemandWindow = TDuration::Minutes(1);
    spec->InputBuffer = makeOneSide(inputGuarantee, inputLimit);
    spec->OutputBuffer = makeOneSide(outputGuarantee, outputLimit);
    return spec;
}

TJobSpecPtr CreateJobSpec(
    const TStreamId& inputStreamId,
    const std::vector<TStreamId>& outputStreamIds)
{
    auto computationSpec = New<TComputationSpec>();
    computationSpec->InputStreamIds.insert(inputStreamId);
    for (const auto& outputStreamId : outputStreamIds) {
        computationSpec->OutputStreamIds.insert(outputStreamId);
    }

    auto partition = New<TPartition>();
    partition->ComputationId = TComputationId("computation");

    auto jobSpec = New<TJobSpec>();
    jobSpec->ComputationSpec = computationSpec;
    jobSpec->Partition = partition;
    return jobSpec;
}

TJobSpecPtr CreateJobSpec(const TStreamId& inputStreamId, const TStreamId& outputStreamId)
{
    return CreateJobSpec(inputStreamId, std::vector<TStreamId>{outputStreamId});
}

struct TManagedState
{
    IBufferStateManagerPtr Manager;
    TJobStreamLimitUsageStates States;
};

struct TBufferStateTestParam
{
    bool IsInputBuffer;
    TString Name;
};

class TBufferStateTest
    : public ::testing::TestWithParam<TBufferStateTestParam>
{ };

TManagedState CreateManagedState(
    const TStreamId& inputStreamId,
    const TStreamId& outputStreamId,
    i64 inputGuarantee,
    i64 inputLimit,
    i64 outputGuarantee,
    i64 outputLimit,
    std::function<TInstant()> timeProvider = [] {
        return TInstant::Now();
    })
{
    auto manager = CreateBufferStateManager(
        GetSyncInvoker(),
        New<TMockJobDirectory>(1),
        CreateDynamicSpec(inputGuarantee, inputLimit, outputGuarantee, outputLimit),
        std::move(timeProvider),
        /*workerGroups*/ {},
        /*enablePeriodicManagement*/ false);

    auto jobSpec = CreateJobSpec(inputStreamId, outputStreamId);
    auto states = manager->RegisterJob(TJobId(TGuid::Create()), jobSpec);
    return {.Manager = std::move(manager), .States = std::move(states)};
}

TStreamLimitUsageStatePtr GetSideState(
    const TJobStreamLimitUsageStates& states,
    bool isInputBuffer,
    const TStreamId& streamId)
{
    const auto& side = isInputBuffer ? states.Input : states.Output;
    return side.at(streamId);
}

////////////////////////////////////////////////////////////////////////////////

// Fixture for the direct-drive v2 behaviour tests: mutate Spec_ (v2 on by
// default), call CreateManager(), then drive per-tick with Manage()/FillAndDrain().
class TBufferManagerTest
    : public ::testing::Test
{
protected:
    TIntrusivePtr<TMockTimeProvider> TimeProvider_ = New<TMockTimeProvider>();
    TDynamicBufferStateManagerSpecPtr Spec_ = [] {
        auto spec = CreateDefaultDynamicSpec();
        spec->EnableV2 = true;
        // The hard guarantee would mask the sizing under test.
        spec->InputBuffer->JobGuarantee = NYTree::TSize(0);
        spec->OutputBuffer->JobGuarantee = NYTree::TSize(0);
        return spec;
    }();
    TInstant Now_ = TInstant::Zero();

    IBufferStateManagerPtr CreateManager(std::vector<TWorkerGroupId> workerGroups = {})
    {
        return CreateBufferStateManager(
            GetSyncInvoker(),
            New<TMockJobDirectory>(1),
            Spec_,
            TimeProvider_->GetProvider(),
            std::move(workerGroups),
            /*enablePeriodicManagement*/ false);
    }

    void Manage(const IBufferStateManagerPtr& manager)
    {
        Now_ += TDuration::Seconds(1);
        TimeProvider_->Set(Now_);
        manager->ManageBuffers();
    }

    TBufferStreamDiagnostics ManageAndGetOutput(const IBufferStateManagerPtr& manager, TJobId jobId)
    {
        Manage(manager);
        return GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("output"));
    }

    static TStreamBufferDurationSnapshotPtr MakeDurations(double batch, double chain)
    {
        auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
        snapshot->InputDurations[TComputationId("computation")].ChainSeconds = batch;
        snapshot->Streams[TStreamId("output")].ChainSeconds = chain;
        return snapshot;
    }

    static void CommitPair(const TJobStreamLimitUsageStates& states, double inputBytes, double outputBytes, double count = 0)
    {
        TLineageDelta delta;
        delta[TStreamId("output")][TStreamId("input")] = {
            .Count = count,
            .ByteSize = outputBytes,
            .InputCount = count,
            .InputByteSize = inputBytes,
        };
        states.IOTracker->SetPendingDelta(std::move(delta));
        states.IOTracker->Commit();
    }

    static TStreamLimitUsageStatePtr RegisterOutput(
        const IBufferStateManagerPtr& manager,
        const char* name,
        TJobId jobId = TJobId(TGuid::Create()))
    {
        auto streamId = TStreamId(name);
        return GetOrCrash(manager->RegisterJob(jobId, CreateJobSpec(TStreamId("input"), streamId)).Output, streamId);
    }

    // Fill the stream to its current limit, then drain everything.
    static void FillAndDrain(const TStreamLimitUsageStatePtr& state, TStreamUsage& usage)
    {
        usage.PendingInflatedBytes = 1_GB;
        while (state->IsUsageWithinLimits(usage)) {
            usage.CumulativeByteIn += 100'000;
            ++usage.CumulativeCountIn;
            state->Update(usage);
        }
        usage.CumulativeByteOut = usage.CumulativeByteIn;
        usage.CumulativeCountOut = usage.CumulativeCountIn;
        state->Update(usage);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TManagedInput
{
    TJobId JobId{TGuid::Create()};
    TGuid ConnectionId = TGuid::Create();
    TStreamId StreamId{"input"};
    TStreamLimitUsageStatePtr Input;
    TStreamLimitUsageStatePtr Output;
    IInputBufferPtr Buffer;

    TManagedInput(const IBufferStateManagerPtr& manager, const TIntrusivePtr<TMockTimeProvider>& time)
    {
        auto spec = CreateJobSpec(StreamId, TStreamId("output"));
        auto states = manager->RegisterJob(JobId, spec);
        Input = GetOrCrash(states.Input, StreamId);
        Output = GetOrCrash(states.Output, TStreamId("output"));
        auto dynamic = New<TDynamicComputationSpec>();
        dynamic->BatchDuration = TDuration::Zero();
        Buffer = CreateInputBuffer(
            JobId,
            std::move(states.Input),
            std::move(states.InputOfferedRateEstimators),
            spec->ComputationSpec,
            spec->Partition->ComputationId,
            dynamic,
            GetSyncInvoker(),
            NProfiling::TProfiler{},
            time->GetProvider());
    }

    IInputBuffer::TReservationPtr Reserve(i64 bytes = 24_MB)
    {
        IInputBuffer::TTransferRequests requests{{StreamId, {
                .RequestedBytes = bytes,
                .HeadBytes = bytes,
                .HeadId = 42,
                .HeadInflatedBytes = bytes / 2,
                                                            }}};
        return Buffer->PushMessages(
            ConnectionId,
            {{StreamId, {{TSystemTimestamp(100), bytes / 2}}}},
            {},
            {},
            GetDefaultOfferTiming(),
            std::move(requests))
            .GetOrCrash()
            .ValueOrThrow()
            .Reservation;
    }

    void Admit(IInputBuffer::TReservationPtr grant) const
    {
        TMessageBuilder builder(StreamId, New<NTableClient::TTableSchema>());
        builder.SetMessageId(TMessageId("message"));
        builder.SetSystemTimestamp(TSystemTimestamp(100));
        builder.SetAlignmentTimestamp(TSystemTimestamp(100));
        builder.SetEventTimestamp(TSystemTimestamp(100));
        auto message = New<TInputMessage>(builder.Finish(), MakeKey(std::string("key")));
        message->ByteSize = 12_MB;
        auto result = WaitFor(Buffer->PushMessages(
            ConnectionId,
            {},
            {{message}},
            {},
            GetDefaultOfferTiming(),
            {{StreamId, {.MessageBytes = {24_MB}}}},
            std::move(grant)))
            .ValueOrThrow();
        EXPECT_THAT(result.DeliveryStates, ::testing::ElementsAre(EMessageDeliveryState::Accepted));
        EXPECT_EQ(0, Input->Read().ReservedBytes);
    }
};

TEST_F(TBufferManagerTest, TransferDuringLimitDecreaseCannotSpendReassignedSpace)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->V2Floor = NYTree::TSize(32_MB);
    for (i64 pool : {32_MB, 64_MB}) {
        Spec_->InputBuffer->FairSharePool = NYTree::TSize(pool);
        auto directory = New<TMockJobDirectory>(1);
        auto manager = CreateBufferStateManager(
            GetSyncInvoker(),
            directory,
            Spec_,
            TimeProvider_->GetProvider(),
            {},
            /*enablePeriodicManagement*/ false);
        auto first = std::make_shared<TManagedInput>(manager, TimeProvider_);
        TManagedInput second(manager, TimeProvider_);
        first->Input->Update({.PendingInflatedBytes = 32_MB});
        Manage(manager);
        ASSERT_EQ(32_MB, first->Input->GetLimitBytes());
        ASSERT_EQ(0, second.Input->GetLimitBytes());

        first->Input->Update({});
        second.Input->Update({.PendingInflatedBytes = 32_MB});
        auto info = New<TMessageTransferingInfo>();
        info->SpeedStatistics.StreamSpeed1d[first->StreamId] = {};
        manager->UpdateMessageTransferingInfo(info);
        // The second baseline lookup follows both input observations in either job order.
        directory->OnPartitionCount = [first, observations = 0, held = IInputBuffer::TReservationPtr()] () mutable {
            if (++observations == 2) {
                held = first->Reserve();
                ASSERT_TRUE(held);
            }
        };
        Manage(manager);
        EXPECT_EQ(24_MB, first->Input->Read().ReservedBytes);
        EXPECT_EQ(0, first->Input->GetLimitBytes());
        const i64 expected = pool == 32_MB ? 8_MB : 32_MB;
        EXPECT_EQ(expected, second.Input->GetLimitBytes());
        const auto& stream = GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, second.JobId).InputStreams, second.StreamId);
        EXPECT_EQ(expected, stream.IssuedLimit);
        EXPECT_EQ(pool == 32_MB, stream.PoolCut);
        EXPECT_EQ(pool == 64_MB, static_cast<bool>(second.Reserve()));
        directory->OnPartitionCount = {};
        EXPECT_EQ(0, first->Input->Read().ReservedBytes);
    }
}

TEST_F(TBufferManagerTest, ConcurrentTransferHeadsShareOnlyUncommittedPoolSpace)
{
    Spec_->EnableOrchidDiagnostics = true;
    // A one-bucket offer alone would size each input to 24 MiB and fully commit the pool.
    Spec_->V2UseOfferedRate = false;
    Spec_->InputBuffer->JobGuarantee = NYTree::TSize(5_MB);
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(3_GB);
    Spec_->V2Floor = NYTree::TSize(5_MB);
    auto manager = CreateManager();
    std::vector<TManagedInput> inputs;
    for (int index = 0; index < 200; ++index) {
        auto& input = inputs.emplace_back(manager, TimeProvider_);
        EXPECT_FALSE(input.Reserve());
    }
    Manage(manager);
    i64 committed = 0;
    int exceptions = 0;
    std::vector<IInputBuffer::TReservationPtr> held;
    for (auto& input : inputs) {
        committed += input.Input->GetLimitBytes();
        if (auto reservation = input.Reserve()) {
            exceptions += reservation->Oversized;
            EXPECT_EQ(24_MB, input.Input->Read().ReservedBytes);
            held.push_back(std::move(reservation));
        }
    }
    EXPECT_LE(committed, 3_GB);
    EXPECT_GT(committed, 3_GB - 24_MB);
    EXPECT_EQ(1, exceptions);
    EXPECT_GT(held.size(), 1u);
    Manage(manager);
    EXPECT_EQ(held.size() * 24_MB, manager->GetDiagnostics()->InputPool.UsedTotal);
    for (auto& input : inputs) {
        EXPECT_FALSE(input.Reserve());
    }
    held.clear();
    for (auto& input : inputs) {
        EXPECT_EQ(0, input.Input->Read().ReservedBytes);
    }
}

TEST_F(TBufferManagerTest, FullInputPoolPassesOversizedTransferToAnotherJob)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->V2UseOfferedRate = true;
    Spec_->InputBuffer->JobGuarantee = NYTree::TSize(5_MB);
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(3_GB);
    auto manager = CreateManager();
    std::vector<TManagedInput> inputs;
    for (int index = 0; index < 200; ++index) {
        EXPECT_FALSE(inputs.emplace_back(manager, TimeProvider_).Reserve());
    }

    Manage(manager);
    TManagedInput* owner = nullptr;
    IInputBuffer::TReservationPtr held;
    for (auto& input : inputs) {
        if (auto reservation = input.Reserve()) {
            ASSERT_FALSE(held);
            owner = &input;
            held = std::move(reservation);
        }
    }
    ASSERT_TRUE(held);
    EXPECT_TRUE(held->Oversized);
    Manage(manager);
    EXPECT_EQ(24_MB, manager->GetDiagnostics()->InputPool.UsedTotal);
    for (auto& input : inputs) {
        EXPECT_FALSE(input.Reserve());
    }

    owner->Admit(std::move(held));
    Manage(manager);
    EXPECT_EQ(InflatedByteSize(12_MB), manager->GetDiagnostics()->InputPool.UsedTotal);
    int granted = 0;
    for (auto& input : inputs) {
        if (auto reservation = input.Reserve()) {
            EXPECT_NE(owner, &input);
            EXPECT_TRUE(reservation->Oversized);
            ++granted;
        }
    }
    EXPECT_EQ(1, granted);
}

TEST_F(TBufferManagerTest, ReclaimedTransferHeadReturnsToOrdinaryLimit)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->V2UseOfferedRate = false;
    Spec_->InputBuffer->JobGuarantee = NYTree::TSize(5_MB);
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(32_MB);
    Spec_->V2Floor = NYTree::TSize(5_MB);
    auto manager = CreateManager();
    TManagedInput input(manager, TimeProvider_);
    EXPECT_FALSE(input.Reserve());
    Manage(manager);
    auto grant = input.Reserve();
    ASSERT_TRUE(grant);
    EXPECT_FALSE(grant->Oversized);
    EXPECT_EQ(24_MB + (24_MB + 8) / 9, input.Input->GetLimitBytes());
    grant.reset();
    Manage(manager);
    EXPECT_EQ(5_MB, input.Input->GetLimitBytes());
    const auto& diagnostics = GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, input.JobId).InputStreams, input.StreamId);
    EXPECT_EQ(5_MB, diagnostics.IssuedLimit);
    EXPECT_EQ(0, diagnostics.ReservedBytes);
    EXPECT_EQ(0, diagnostics.MeasuredDemand);
}

TEST_F(TBufferManagerTest, UnusedOversizedTransferRotatesAndDoesNotBlockSmallInputs)
{
    Spec_->ManagePeriod = TDuration::MilliSeconds(100);
    Spec_->InputBuffer->JobGuarantee = NYTree::TSize(5_MB);
    Spec_->InputBuffer->JobLimit = NYTree::TSize(5_MB);
    auto manager = CreateManager();
    TManagedInput first(manager, TimeProvider_);
    TManagedInput second(manager, TimeProvider_);
    TManagedInput small(manager, TimeProvider_);
    EXPECT_FALSE(first.Reserve());
    TimeProvider_->Set(TInstant::MilliSeconds(1));
    EXPECT_FALSE(second.Reserve());
    Manage(manager);
    EXPECT_FALSE(second.Reserve());
    EXPECT_TRUE(small.Reserve(1_MB));
    Manage(manager);
    auto next = second.Reserve();
    ASSERT_TRUE(next);
    EXPECT_TRUE(next->Oversized);
    EXPECT_FALSE(first.Reserve());
    Manage(manager);
    EXPECT_FALSE(first.Reserve());
    next.reset();
    Manage(manager);
    EXPECT_TRUE(first.Reserve());
}

TEST_F(TBufferManagerTest, RetiredTransferDebtSurvivesStrategyChanges)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->InputBuffer->JobGuarantee = NYTree::TSize(5_MB);
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(10_MB);
    auto manager = CreateManager();
    TManagedInput old(manager, TimeProvider_);
    TManagedInput active(manager, TimeProvider_);
    auto held = old.Reserve(4_MB);
    ASSERT_TRUE(held);
    auto legacy = NYTree::CloneYsonStruct(Spec_);
    legacy->EnableV2 = false;
    manager->Reconfigure(legacy, {});
    Manage(manager);
    manager->RemoveJob(old.JobId);
    EXPECT_FALSE(old.Reserve(1_KB));
    old.Buffer.Reset();
    manager->Reconfigure(Spec_, {});
    Manage(manager);
    EXPECT_EQ(4_MB, manager->GetDiagnostics()->InputPool.UsedTotal);
    EXPECT_EQ(6_MB, manager->GetDiagnostics()->InputPool.GrowthRoom);
    held.reset();
    Manage(manager);
    EXPECT_EQ(0, manager->GetDiagnostics()->InputPool.UsedTotal);
    EXPECT_EQ(10_MB, manager->GetDiagnostics()->InputPool.GrowthRoom);
}

TEST_F(TBufferManagerTest, OversizedTransferPassesToNextInputBeforeExtraction)
{
    auto computation = TComputationId("computation");
    Spec_->InputBuffer->JobOverrides[computation][TStreamId("input")] = NYTree::TSize(5_MB);
    Spec_->OutputBuffer->JobOverrides[computation][TStreamId("output")] = NYTree::TSize(5_MB);
    auto manager = CreateManager();
    TManagedInput upstream(manager, TimeProvider_);
    TManagedInput downstream(manager, TimeProvider_);
    Manage(manager);
    upstream.Output->Update({.CumulativeByteIn = 12_MB});
    EXPECT_FALSE(upstream.Reserve());
    TimeProvider_->Set(Now_ + TDuration::MilliSeconds(1));
    EXPECT_FALSE(downstream.Reserve());
    Manage(manager);
    auto first = upstream.Reserve();
    ASSERT_TRUE(first);
    ASSERT_TRUE(first->Oversized);
    EXPECT_FALSE(downstream.Reserve());

    upstream.Admit(std::move(first));
    EXPECT_FALSE(upstream.Input->IsUsageWithinLimits(upstream.Input->Read()));
    Manage(manager);
    auto second = downstream.Reserve();
    ASSERT_TRUE(second);
    EXPECT_TRUE(second->Oversized);
    EXPECT_FALSE(upstream.Output->IsUsageWithinLimits(upstream.Output->Read()));
    downstream.Admit(std::move(second));
    EXPECT_FALSE(downstream.Input->IsUsageWithinLimits(downstream.Input->Read()));
    auto downstreamBatch = WaitFor(downstream.Buffer->GetInputBatch({downstream.StreamId}))
        .ValueOrThrow();
    EXPECT_EQ(1u, downstreamBatch.size());
    upstream.Output->Update({.CumulativeByteIn = 12_MB, .CumulativeByteOut = 12_MB});
    EXPECT_TRUE(upstream.Output->IsUsageWithinLimits(upstream.Output->Read()));
    auto upstreamBatch = WaitFor(upstream.Buffer->GetInputBatch({upstream.StreamId}))
        .ValueOrThrow();
    EXPECT_EQ(1u, upstreamBatch.size());
}

TEST_F(TBufferManagerTest, InputHeadroomUsesPaidAdmissionsButNotEmptyReservations)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->V2UseOfferedRate = false;
    Spec_->InputBuffer->JobGuarantee = NYTree::TSize(5_MB);
    auto manager = CreateManager();
    TManagedInput input(manager, TimeProvider_);
    TStreamUsage usage{.PendingInflatedBytes = 100_MB, .ReservedBytes = 4_MB};
    input.Input->Update(usage);
    Manage(manager);
    auto headroom = [&] {
        return GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, input.JobId).InputStreams, input.StreamId).Headroom;
    };
    auto initial = headroom();
    Manage(manager);
    EXPECT_EQ(initial, headroom());
    usage.ReservedBytes = 0;
    usage.CumulativeByteIn = 2_MB;
    input.Input->Update(usage, /*acceptedTransferBytes*/ 4_MB);
    Manage(manager);
    EXPECT_GT(headroom(), initial);
    EXPECT_EQ(0, input.Input->GetEstimatedInflatedSpeed());
}

////////////////////////////////////////////////////////////////////////////////

void RunSimpleUsedBytesWithThreeMessages(bool isInputBuffer)
{
    auto inputStreamId = TStreamId("input");
    auto outputStreamId = TStreamId("output");
    auto managedState = CreateManagedState(inputStreamId, outputStreamId, 8000, 10000, 8000, 10000);
    const auto& streamId = isInputBuffer ? inputStreamId : outputStreamId;
    auto state = GetSideState(managedState.States, isInputBuffer, streamId);

    TStreamUsage usage;
    auto addAndCheck = [&] (i64 byteSize, i64 expectedUsed) {
        usage.CumulativeByteIn += byteSize;
        ++usage.CumulativeCountIn;
        state->Update(usage);
        auto read = state->Read();
        EXPECT_EQ(read.CumulativeByteIn - read.CumulativeByteOut, expectedUsed);
    };

    addAndCheck(1000, 1000);
    addAndCheck(2000, 3000);
    addAndCheck(3000, 6000);

    usage.CumulativeByteOut = usage.CumulativeByteIn;
    usage.CumulativeCountOut = usage.CumulativeCountIn;
    state->Update(usage);
    EXPECT_EQ(state->Read().CumulativeByteIn - state->Read().CumulativeByteOut, 0);
}

TEST_P(TBufferStateTest, SimpleUsedBytesWithThreeMessages)
{
    RunSimpleUsedBytesWithThreeMessages(GetParam().IsInputBuffer);
}

////////////////////////////////////////////////////////////////////////////////

void RunWarmUpWithTimeSimulation(bool isInputBuffer)
{
    auto inputStreamId = TStreamId("input");
    auto outputStreamId = TStreamId("output");

    auto timeProvider = New<TMockTimeProvider>();
    auto managedState = CreateManagedState(
        inputStreamId,
        outputStreamId,
        /*inputGuarantee*/ 2000,
        /*inputLimit*/ 1'000'000,
        /*outputGuarantee*/ 2000,
        /*outputLimit*/ 1'000'000,
        timeProvider->GetProvider());
    const auto& streamId = isInputBuffer ? inputStreamId : outputStreamId;
    auto state = GetSideState(managedState.States, isInputBuffer, streamId);

    TInstant currentTime = TInstant::Zero();
    TInstant endTime = TInstant::Zero() + TDuration::Minutes(5);
    const i64 messageSize = 200;
    const auto processingLatency = TDuration::Seconds(30);

    std::deque<std::pair<TInstant, i64>> processingMessages;
    std::vector<i64> limitBy30Seconds;
    TStreamUsage usage;
    timeProvider->Set(currentTime);

    while (currentTime < endTime) {
        usage = state->Read();
        if (usage.CumulativeByteIn - usage.CumulativeByteOut + messageSize <= state->GetLimitBytes()) {
            usage.CumulativeByteIn += messageSize;
            ++usage.CumulativeCountIn;
            state->Update(usage);
            processingMessages.push_back({currentTime, messageSize});
            continue;
        }

        currentTime += TDuration::Seconds(1);
        timeProvider->Set(currentTime);

        while (!processingMessages.empty() &&
            processingMessages.front().first + processingLatency <= currentTime)
        {
            usage.CumulativeByteOut += processingMessages.front().second;
            ++usage.CumulativeCountOut;
            state->Update(usage);
            processingMessages.pop_front();
        }

        managedState.Manager->ManageBuffers();

        if (currentTime != TInstant::Zero() && currentTime.Seconds() % 30 == 0) {
            limitBy30Seconds.push_back(state->GetLimitBytes());
        }
    }

    EXPECT_GT(state->GetLimitBytes(), 50000);
    EXPECT_GT(limitBy30Seconds.back(), limitBy30Seconds.front());
}

TEST_P(TBufferStateTest, WarmUpWithTimeSimulation)
{
    RunWarmUpWithTimeSimulation(GetParam().IsInputBuffer);
}

////////////////////////////////////////////////////////////////////////////////
// A/B simulation: v1 (trunk formula) vs v2 (BDP target + gradual issuance).
// Virtual time, 1-second steps; the producer offers a fixed byte rate, the
// consumer is either continuous (fixed processing latency) or epoch-structured
// (drains everything once per epoch cycle, like binary-base updaters).

struct TScenarioOptions
{
    bool EnableV2 = false;
    TDuration Total = TDuration::Minutes(10);
    double OfferedBytesPerSec = 0;
    i64 MessageSize = 10'000;
    // The consumer extracts everything once per cycle (input-buffer drain model:
    // usage is released at batch extraction); a fast consumer is a 1s cycle, a
    // latency-bound one is minutes.
    TDuration EpochCycle = TDuration::Seconds(1);
    // Rate step: at |StepTime| the offered rate becomes |SteppedBytesPerSec|.
    TDuration StepTime = TDuration::Zero();
    double SteppedBytesPerSec = 0;
    // Warm restart: feed the manager persisted warmup statistics before RegisterJob.
    bool SeedWarmup = false;
    // Buffered-time cap (max_duration spec knob); latency-bound pipelines with
    // epochs above the default are expected to raise it.
    TDuration MaxDuration = TDuration::Minutes(1);
};

struct TScenarioResult
{
    // First instant when the trailing-30s accepted throughput reaches 90% of
    // the currently offered rate (measured from the rate step if there is one).
    std::optional<TDuration> TimeToSustained;
    i64 DrainedInLastEpoch = 0;
    i64 FinalLimit = 0;
    i64 LimitAfterFirstTick = 0;
    i64 PeakInflightBytes = 0;
    i64 TotalAccepted = 0;
};

TScenarioResult RunScenario(const TScenarioOptions& options)
{
    auto inputStreamId = TStreamId("input");
    auto outputStreamId = TStreamId("output");
    auto timeProvider = New<TMockTimeProvider>();

    auto spec = CreateDefaultDynamicSpec();
    spec->EnableV2 = options.EnableV2;
    spec->InputBuffer->MaxDuration = options.MaxDuration;
    spec->OutputBuffer->MaxDuration = options.MaxDuration;

    auto manager = CreateBufferStateManager(
        GetSyncInvoker(),
        New<TMockJobDirectory>(1),
        spec,
        timeProvider->GetProvider(),
        /*workerGroups*/ {},
        /*enablePeriodicManagement*/ false);
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->InputDurations[TComputationId("computation")].ChainSeconds = options.EpochCycle.SecondsFloat();
    manager->Reconfigure(spec, snapshot);
    TPartitionBufferWarmup warmup;
    if (options.SeedWarmup) {
        // The previous incarnation converged on the offered rate and this epoch cycle.
        warmup.InputSpeeds[inputStreamId] = options.OfferedBytesPerSec * 1.05;
        warmup.EpochCycleSeconds = options.EpochCycle.SecondsFloat();
    }
    auto jobId = TJobId(TGuid::Create());
    auto states = manager->RegisterJob(jobId, CreateJobSpec(inputStreamId, outputStreamId));
    if (options.SeedWarmup) {
        manager->SeedJob(jobId, warmup);
    }
    auto state = states.Input.at(inputStreamId);
    const i64 inflation = state->GetInflationPerMessage();

    TScenarioResult result;
    TStreamUsage usage;
    double backlogBytes = 0;
    std::deque<i64> inflightMessages;
    std::deque<i64> acceptedPerSecond;
    TInstant lastEpochBoundary = TInstant::Zero();

    const TInstant start = TInstant::Zero();
    const TInstant end = start + options.Total;
    const TInstant measureFrom = options.StepTime != TDuration::Zero() ? start + options.StepTime : start;

    for (TInstant now = start; now < end; now += TDuration::Seconds(1)) {
        timeProvider->Set(now);
        const double offered = (options.StepTime != TDuration::Zero() && now >= start + options.StepTime)
            ? options.SteppedBytesPerSec
            : options.OfferedBytesPerSec;
        backlogBytes += offered;

        // Consumer: extract everything once per cycle.
        if (now - lastEpochBoundary >= options.EpochCycle) {
            lastEpochBoundary = now;
            i64 drained = 0;
            while (!inflightMessages.empty()) {
                drained += inflightMessages.front();
                usage.CumulativeByteOut += inflightMessages.front();
                ++usage.CumulativeCountOut;
                inflightMessages.pop_front();
            }
            if (drained > 0) {
                result.DrainedInLastEpoch = drained;
            }
        }

        // Transfer: admit messages while usage is within the limit (the input
        // buffer admits one message past the limit, same as the pre-accept check).
        i64 acceptedThisSecond = 0;
        while (backlogBytes >= options.MessageSize) {
            usage.PendingInflatedBytes = static_cast<i64>(backlogBytes) +
                static_cast<i64>(backlogBytes / options.MessageSize) * inflation;
            state->Update(usage);
            if (!state->IsUsageWithinLimits(usage)) {
                break;
            }
            backlogBytes -= options.MessageSize;
            usage.CumulativeByteIn += options.MessageSize;
            ++usage.CumulativeCountIn;
            acceptedThisSecond += options.MessageSize;
            inflightMessages.push_back(options.MessageSize);
        }
        usage.PendingInflatedBytes = static_cast<i64>(backlogBytes) +
            static_cast<i64>(backlogBytes / options.MessageSize) * inflation;
        state->Update(usage);

        result.PeakInflightBytes = std::max(result.PeakInflightBytes, usage.CumulativeByteIn - usage.CumulativeByteOut);
        result.TotalAccepted += acceptedThisSecond;

        acceptedPerSecond.push_back(acceptedThisSecond);
        if (std::ssize(acceptedPerSecond) > 30) {
            acceptedPerSecond.pop_front();
        }
        if (!result.TimeToSustained && now >= measureFrom && offered > 0 && std::ssize(acceptedPerSecond) == 30) {
            i64 trailing = 0;
            for (auto value : acceptedPerSecond) {
                trailing += value;
            }
            if (static_cast<double>(trailing) >= 0.9 * offered * 30) {
                result.TimeToSustained = now - measureFrom;
            }
        }

        manager->ManageBuffers();
        if (now == start) {
            result.LimitAfterFirstTick = state->GetLimitBytes();
        }
    }

    result.FinalLimit = state->GetLimitBytes();
    return result;
}

void PrintComparison(TStringBuf name, const TScenarioResult& v1, const TScenarioResult& v2)
{
    auto formatTime = [] (const std::optional<TDuration>& d) {
        return d ? ToString(*d) : TString("never");
    };
    Cout << "=== " << name << " ===" << Endl;
    Cout << "  time_to_sustained: v1=" << formatTime(v1.TimeToSustained) << " v2=" << formatTime(v2.TimeToSustained) << Endl;
    Cout << "  drained_in_last_epoch: v1=" << v1.DrainedInLastEpoch << " v2=" << v2.DrainedInLastEpoch << Endl;
    Cout << "  final_limit: v1=" << v1.FinalLimit << " v2=" << v2.FinalLimit << Endl;
    Cout << "  peak_inflight: v1=" << v1.PeakInflightBytes << " v2=" << v2.PeakInflightBytes << Endl;
    Cout << "  total_accepted: v1=" << v1.TotalAccepted << " v2=" << v2.TotalAccepted << Endl;
}

TEST(TBufferStrategyComparison, ColdStartFastConsumer)
{
    TScenarioOptions options{
        .Total = TDuration::Minutes(10),
        .OfferedBytesPerSec = 50e6,
        .MessageSize = 100'000,
        .EpochCycle = TDuration::Seconds(2),
    };
    options.EnableV2 = false;
    auto v1 = RunScenario(options);
    options.EnableV2 = true;
    auto v2 = RunScenario(options);
    PrintComparison("ColdStartFastConsumer", v1, v2);

    // The offered rate sizes the cold buffer at once: v2 reaches sustained
    // throughput within a few epochs. (v1's EMA has to grow into it; both accept
    // ~everything here, so the total is not a discriminator.)
    ASSERT_TRUE(v2.TimeToSustained.has_value());
    EXPECT_LE(*v2.TimeToSustained, TDuration::Seconds(30));
}

TEST(TBufferStrategyComparison, LatencyBoundEpochs)
{
    // The epoch is far longer than the v1 demand EMA window (60s), so the v1
    // limit decays between drains and cannot hold a full epoch of input.
    // A latency-bound pipeline raises max_duration to its epoch scale so the
    // buffered-time cap (demand × max_duration) admits a whole epoch of input.
    TScenarioOptions options{
        .Total = TDuration::Minutes(60),
        .OfferedBytesPerSec = 1e6,
        .MessageSize = 100'000,
        .EpochCycle = TDuration::Minutes(5),
        .MaxDuration = TDuration::Minutes(5),
    };
    options.EnableV2 = false;
    auto v1 = RunScenario(options);
    options.EnableV2 = true;
    auto v2 = RunScenario(options);
    PrintComparison("LatencyBoundEpochs", v1, v2);

    // The cold ramp leaves a backlog, so an epoch may drain a catch-up batch.
    const double idealEpochBatch = options.OfferedBytesPerSec * options.EpochCycle.SecondsFloat();
    EXPECT_GE(v2.DrainedInLastEpoch, static_cast<i64>(0.9 * idealEpochBatch));
    EXPECT_LE(v2.DrainedInLastEpoch, static_cast<i64>(1.2 * idealEpochBatch));
    ASSERT_TRUE(v2.TimeToSustained.has_value());
    ASSERT_TRUE(v1.TimeToSustained.has_value());
    EXPECT_LE(*v2.TimeToSustained, options.EpochCycle);
    EXPECT_LT(*v2.TimeToSustained, *v1.TimeToSustained);
    EXPECT_GE(v2.TotalAccepted, static_cast<i64>(0.95 * v1.TotalAccepted));
}

TEST(TBufferWarmupBehaviour, SeededRestartLatencyBound)
{
    // Combine the persisted speed with the configured batch duration on the first tick.
    // A latency-bound pipeline is expected to raise max_duration above its epoch;
    // otherwise the seeded headroom is capped by the default 1 minute.
    TScenarioOptions options{
        .EnableV2 = true,
        .Total = TDuration::Minutes(30),
        .OfferedBytesPerSec = 1e6,
        .MessageSize = 100'000,
        .EpochCycle = TDuration::Minutes(5),
        .MaxDuration = TDuration::Minutes(10),
    };
    auto coldV2 = RunScenario(options);
    options.SeedWarmup = true;
    auto seededV2 = RunScenario(options);
    PrintComparison("SeededRestartLatencyBound (cold-v2 vs seeded-v2)", coldV2, seededV2);

    ASSERT_TRUE(seededV2.TimeToSustained.has_value());
    EXPECT_LE(*seededV2.TimeToSustained, options.EpochCycle);
    EXPECT_LE(*seededV2.TimeToSustained, *coldV2.TimeToSustained);
    EXPECT_GE(seededV2.TotalAccepted, coldV2.TotalAccepted);
    // The very first issued limit already matches the previous steady state
    // instead of the bootstrap floor.
    EXPECT_GE(seededV2.LimitAfterFirstTick, static_cast<i64>(100_MB));
    EXPECT_LE(coldV2.LimitAfterFirstTick, static_cast<i64>(10_MB));
}

TEST(TBufferStrategyComparison, RateStep)
{
    TScenarioOptions options{
        .Total = TDuration::Minutes(15),
        .OfferedBytesPerSec = 100e3,
        .MessageSize = 20'000,
        .EpochCycle = TDuration::Seconds(5),
        .StepTime = TDuration::Minutes(5),
        .SteppedBytesPerSec = 10e6,
    };
    options.EnableV2 = false;
    auto v1 = RunScenario(options);
    options.EnableV2 = true;
    auto v2 = RunScenario(options);
    PrintComparison("RateStep", v1, v2);

    ASSERT_TRUE(v2.TimeToSustained.has_value());
    if (v1.TimeToSustained) {
        EXPECT_LE(*v2.TimeToSustained, *v1.TimeToSustained + TDuration::Seconds(10));
    }
    EXPECT_GE(v2.TotalAccepted, static_cast<i64>(0.99 * v1.TotalAccepted));
    // Same throughput with a materially smaller reserved limit.
    EXPECT_LE(v2.FinalLimit, v1.FinalLimit);
}

TEST(TBufferStrategyComparison, IdleStreamHoldsOnlyJobGuarantee)
{
    TScenarioOptions options{
        .Total = TDuration::Minutes(5),
        .OfferedBytesPerSec = 0,
    };
    options.EnableV2 = false;
    auto v1 = RunScenario(options);
    options.EnableV2 = true;
    auto v2 = RunScenario(options);
    PrintComparison("IdleStreamHoldsOnlyJobGuarantee", v1, v2);

    const i64 guarantee = CreateDefaultDynamicSpec()->InputBuffer->JobGuarantee;
    EXPECT_EQ(v2.FinalLimit, guarantee);
    EXPECT_EQ(v1.FinalLimit, guarantee);
}

TEST_F(TBufferManagerTest, FairTargetsCanFallBelowOccupancyUntilDrain)
{
    for (bool input : {false, true}) {
        for (i64 guarantee : {0, 2}) {
            for (const auto& side : {Spec_->InputBuffer, Spec_->OutputBuffer}) {
                side->FairSharePool = NYTree::TSize(100);
                side->JobLimit = NYTree::TSize(100);
                side->JobGuarantee = NYTree::TSize(guarantee);
                side->MaxDuration = TDuration::Seconds(1);
            }
            Spec_->V2Floor = NYTree::TSize(1);
            auto manager = CreateManager();
            std::vector<TStreamLimitUsageStatePtr> states;
            for (int index = 0; index < 2; ++index) {
                auto job = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
                auto state = GetSideState(job, input, TStreamId(input ? "input" : "output"));
                state->SetOfferedRawRate(index == 0 ? 40 : 60, 0);
                state->Update(TStreamUsage{.CumulativeByteIn = index == 0 ? 80 : 20});
                states.push_back(state);
            }
            Manage(manager);
            EXPECT_EQ(states[0]->GetLimitBytes(), 40);
            EXPECT_LE(states[1]->GetLimitBytes(), 20);
            for (int tick = 0; tick < 3; ++tick) {
                Manage(manager);
                EXPECT_EQ(states[0]->GetLimitBytes(), 40);
                EXPECT_LE(states[1]->GetLimitBytes(), 20);
            }
            states[0]->Update(TStreamUsage{.CumulativeByteIn = 80, .CumulativeByteOut = 40});
            Manage(manager);
            EXPECT_EQ(states[0]->GetLimitBytes(), 40);
            EXPECT_EQ(states[1]->GetLimitBytes(), 60);
        }
    }
}

TEST_F(TBufferManagerTest, MultipleRecipientsShareActualGrowthRoom)
{
    for (bool input : {false, true}) {
        for (const auto& side : {Spec_->InputBuffer, Spec_->OutputBuffer}) {
            side->FairSharePool = NYTree::TSize(100);
            side->JobLimit = NYTree::TSize(100);
            side->MaxDuration = TDuration::Seconds(1);
        }
        Spec_->V2Floor = NYTree::TSize(1);
        auto manager = CreateManager();
        std::vector<TStreamLimitUsageStatePtr> states;
        for (int index = 0; index < 3; ++index) {
            auto job = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
            auto state = GetSideState(job, input, TStreamId(input ? "input" : "output"));
            state->SetOfferedRawRate(index == 0 ? 20 : 40, 0);
            state->Update(TStreamUsage{.CumulativeByteIn = index == 0 ? 80 : 5});
            states.push_back(state);
        }
        Manage(manager);
        EXPECT_EQ(states[0]->GetLimitBytes(), 20);
        EXPECT_EQ(states[1]->GetLimitBytes(), 10);
        EXPECT_EQ(states[2]->GetLimitBytes(), 10);
        EXPECT_EQ(std::max<i64>(80, states[0]->GetLimitBytes()) +
                std::max<i64>(5, states[1]->GetLimitBytes()) +
                std::max<i64>(5, states[2]->GetLimitBytes()),
            100);
        for (i64 acknowledged = 15; acknowledged <= 60; acknowledged += 15) {
            states[0]->Update(TStreamUsage{.CumulativeByteIn = 80, .CumulativeByteOut = acknowledged});
            Manage(manager);
            for (int recipient = 1; recipient < 3; ++recipient) {
                states[recipient]->Update(TStreamUsage{.CumulativeByteIn = states[recipient]->GetLimitBytes()});
            }
        }
        EXPECT_EQ(states[0]->GetLimitBytes(), 20);
        EXPECT_EQ(states[1]->GetLimitBytes(), 40);
        EXPECT_EQ(states[2]->GetLimitBytes(), 40);
    }
}

TEST_F(TBufferManagerTest, FullPoolEqualityClosesAdmissionBeforeGuarantees)
{
    Spec_->V2Floor = NYTree::TSize(1);
    for (bool input : {false, true}) {
        auto side = input ? Spec_->InputBuffer : Spec_->OutputBuffer;
        side->FairSharePool = NYTree::TSize(100);
        side->JobLimit = NYTree::TSize(100);
        side->MaxDuration = TDuration::Seconds(1);
        for (i64 guarantee : {0, 51}) {
            side->JobGuarantee = NYTree::TSize(guarantee);
            auto manager = CreateManager();
            std::vector<TStreamLimitUsageStatePtr> states;
            TStreamUsage usage{.CumulativeByteIn = 50};
            for (int index = 0; index < 2; ++index) {
                auto job = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
                auto state = GetSideState(job, input, TStreamId(input ? "input" : "output"));
                state->Update(usage);
                states.push_back(state);
            }

            for (i64 offered : {100, 50}) {
                for (const auto& state : states) {
                    state->SetOfferedRawRate(offered, /*messagesPerSecond*/ 0);
                }

                Manage(manager);

                for (const auto& state : states) {
                    EXPECT_EQ(state->GetLimitBytes(), guarantee > 0 ? guarantee : 49);
                    EXPECT_EQ(state->IsUsageWithinLimits(usage), guarantee > 0);
                }
            }

            states[0]->Update(TStreamUsage{.CumulativeByteIn = 50, .CumulativeByteOut = 1});
            Manage(manager);
            EXPECT_EQ(states[1]->GetLimitBytes(), guarantee > 0 ? guarantee : 50);
            EXPECT_TRUE(states[1]->IsUsageWithinLimits(usage));
        }
        side->JobGuarantee = NYTree::TSize(0);
    }
}

TEST_F(TBufferManagerTest, FullPoolEqualityDoesNotTurnAcksIntoOwnLimitDemand)
{
    Spec_->V2Floor = NYTree::TSize(1);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(100);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(100);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(1);
    auto manager = CreateManager();
    const std::array outputs{RegisterOutput(manager, "first"), RegisterOutput(manager, "second")};
    for (const auto& output : outputs) {
        output->Update({.CumulativeByteIn = 50});
        output->SetOfferedRawRate(100, /*messagesPerSecond*/ 0);
    }

    Manage(manager);

    for (const auto& output : outputs) {
        output->SetOfferedRawRate(50, /*messagesPerSecond*/ 0);
    }

    Manage(manager);

    for (const auto& output : outputs) {
        ASSERT_EQ(output->GetLimitBytes(), 49);
        output->Update({.CumulativeByteIn = 50, .CumulativeByteOut = 50});
        output->SetOfferedRawRate(/*bytesPerSecond*/ 0, /*messagesPerSecond*/ 0);
    }

    auto peer = RegisterOutput(manager, "peer");
    peer->SetOfferedRawRate(100, /*messagesPerSecond*/ 0);
    Manage(manager);
    EXPECT_EQ(peer->GetLimitBytes(), 100);
}

TEST_F(TBufferManagerTest, DrainOnlyAfterAcceptedResidentDoesNotBecomeCleanPoolCutDemand)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->V2UseOfferedRate = false;
    Spec_->V2Floor = NYTree::TSize(64_KB);
    Spec_->MaxRateEstimatorBuckets = 1;
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(32_KB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(1);
    auto manager = CreateManager();
    auto jobId = TJobId(TGuid::Create());
    auto output = RegisterOutput(manager, "output", jobId);
    auto read = [&] {
        return GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("output"));
    };
    Manage(manager);
    TStreamUsage usage{.CumulativeByteIn = 1_MB};
    output->Update(usage);
    Manage(manager);
    ASSERT_TRUE(read().PoolCut);
    ASSERT_LT(output->GetLimitBytes(), usage.CumulativeByteIn);
    usage.CumulativeByteOut = usage.CumulativeByteIn;
    output->Update(usage);
    Manage(manager);
    EXPECT_FALSE(read().MeanDrainRate);
    EXPECT_FALSE(read().Constrained);
    EXPECT_DOUBLE_EQ(read().Demand, 0);
    // No delayed peak or resident marker may contaminate the next empty interval.
    Manage(manager);
    ASSERT_TRUE(read().MeanDrainRate);
    EXPECT_DOUBLE_EQ(*read().MeanDrainRate, 0);
    EXPECT_DOUBLE_EQ(read().PeakInflightBytes, 0);
    usage.CumulativeByteIn += 1_KBs;
    output->Update(usage);
    usage.CumulativeByteOut = usage.CumulativeByteIn;
    output->Update(usage);
    Manage(manager);
    ASSERT_TRUE(read().MeanDrainRate);
    EXPECT_DOUBLE_EQ(*read().MeanDrainRate, 1_KBs);
    EXPECT_GT(read().Demand, 0);
}

TEST_F(TBufferManagerTest, UpdatesBetweenObservationAndPublicationUseBothGrants)
{
    constexpr i64 OldGrant = 128_KB;
    constexpr i64 Floor = 64_KB;
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->V2Floor = NYTree::TSize(Floor);
    Spec_->MaxRateEstimatorBuckets = 1;
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(1);

    struct TCase
    {
        bool Cut = false;
        i64 NewGrant = 0;
        i64 Peak = 0;
        i64 Resident = 0;
        bool Clean = false;
        bool Constrained = false;
    };

    for (const auto& test : std::array{
            TCase{.Cut = true, .NewGrant = Floor, .Peak = OldGrant, .Clean = false, .Constrained = false},
            TCase{.Cut = true, .NewGrant = OldGrant, .Peak = OldGrant, .Clean = false, .Constrained = false},
            TCase{.Cut = true, .NewGrant = 2 * OldGrant, .Peak = OldGrant, .Clean = false, .Constrained = false},
            TCase{.Cut = true, .NewGrant = Floor, .Peak = Floor / 2, .Clean = true, .Constrained = false},
            TCase{.Cut = false, .NewGrant = Floor, .Peak = 96_KB, .Clean = false, .Constrained = false},
            TCase{.Cut = false, .NewGrant = Floor, .Peak = 96_KB, .Resident = 96_KB, .Clean = false, .Constrained = true},
            TCase{.Cut = false, .NewGrant = Floor, .Peak = OldGrant, .Clean = false, .Constrained = true},
         }) {
        Spec_->OutputBuffer->FairSharePool = NYTree::TSize(OldGrant);
        auto directory = New<TMockJobDirectory>(1);
        auto manager = CreateBufferStateManager(
            GetSyncInvoker(),
            directory,
            Spec_,
            TimeProvider_->GetProvider(),
            {},
            /*enablePeriodicManagement*/ false);
        auto jobId = TJobId(TGuid::Create());
        auto output = RegisterOutput(manager, "output", jobId);
        auto read = [&] {
            return GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("output"));
        };
        output->SetOfferedRawRate(test.Cut ? 2 * OldGrant : OldGrant, 0);
        Manage(manager);
        ASSERT_EQ(output->GetLimitBytes(), OldGrant);
        ASSERT_EQ(read().PoolCut, test.Cut);

        if (test.NewGrant > OldGrant) {
            Spec_->OutputBuffer->FairSharePool = NYTree::TSize(test.NewGrant);
            manager->Reconfigure(Spec_, {});
        }
        TStreamLimitUsageStatePtr competitor;
        if (test.Cut && test.NewGrant == Floor && test.Peak == OldGrant) {
            competitor = GetOrCrash(
                manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("other"))).Output,
                TStreamId("other"));
        }
        // Only this output has a baseline lookup, after its usage observation.
        auto info = New<TMessageTransferingInfo>();
        info->SpeedStatistics.StreamSpeed1d[TStreamId("output")] = {};
        manager->UpdateMessageTransferingInfo(info);
        output->SetOfferedRawRate(test.NewGrant == Floor ? 0 : test.NewGrant, 0);
        directory->OnPartitionCount = [output, peak = test.Peak] {
            EXPECT_EQ(output->GetLimitBytes(), 128_KB);
            output->Update({.CumulativeByteIn = peak});
        };
        Manage(manager);
        directory->OnPartitionCount = {};
        ASSERT_EQ(output->Read().CumulativeByteIn, test.Peak);
        ASSERT_EQ(output->GetLimitBytes(), test.NewGrant);
        ASSERT_FALSE(read().PoolCut);

        output->SetOfferedRawRate(0, 0);
        output->Update({.CumulativeByteIn = test.Peak, .CumulativeByteOut = test.Peak - test.Resident});
        if (competitor) {
            ASSERT_EQ(competitor->GetLimitBytes(), Floor);
            competitor->SetOfferedRawRate(OldGrant, 0);
        }
        Manage(manager);
        EXPECT_EQ(read().MeanDrainRate.has_value(), test.Clean);
        EXPECT_EQ(read().Constrained, test.Constrained);
        EXPECT_DOUBLE_EQ(read().Demand, test.Clean || test.Constrained ? test.Peak - test.Resident : 0);
        if (competitor) {
            EXPECT_EQ(output->GetDemandBytes(), Floor);
            EXPECT_EQ(competitor->GetDemandBytes(), OldGrant);
            EXPECT_EQ(competitor->GetLimitBytes(), 87'381);
        }
        if (test.Cut && test.NewGrant == OldGrant) {
            ASSERT_FALSE(read().PoolCut);
            auto grant = output->GetLimitBytes();
            output->Update({.CumulativeByteIn = test.Peak + grant, .CumulativeByteOut = test.Peak});
            output->Update({.CumulativeByteIn = test.Peak + grant, .CumulativeByteOut = test.Peak + grant});
            Manage(manager);
            EXPECT_TRUE(read().Constrained);
            EXPECT_DOUBLE_EQ(read().Demand, grant);
        }
    }
}

TEST_F(TBufferManagerTest, PreviousResidentIsComparedWithTheGrantGoverningTheDrainInterval)
{
    for (bool raiseGrant : {false, true}) {
        Spec_->EnableOrchidDiagnostics = true;
        Spec_->V2Floor = NYTree::TSize(64_KB);
        Spec_->MaxRateEstimatorBuckets = 1;
        Spec_->OutputBuffer->FairSharePool = NYTree::TSize(16_MB);
        Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(1);
        Spec_->OutputBuffer->MinDuration = TDuration::MilliSeconds(500);
        auto manager = CreateManager();
        auto jobId = TJobId(TGuid::Create());
        auto output = RegisterOutput(manager, "output", jobId);
        auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
        snapshot->Streams[TStreamId("output")].ChainSeconds = 1;
        manager->Reconfigure(Spec_, snapshot);
        constexpr i64 Resident = 1_MB;
        output->SetOfferedRawRate(raiseGrant ? 0 : 2 * Resident, 0);
        Manage(manager);
        const i64 previousGrant = output->GetLimitBytes();
        output->SetOfferedRawRate(0, 0);
        TStreamUsage usage{.CumulativeByteIn = Resident};
        output->Update(usage);
        if (raiseGrant) {
            output->SetOfferedRawRate(2 * Resident, 0);
        }
        Manage(manager);
        if (raiseGrant) {
            ASSERT_GT(output->GetLimitBytes(), Resident);
            EXPECT_GT(output->GetLimitBytes(), previousGrant);
        } else {
            ASSERT_LT(output->GetLimitBytes(), Resident);
            EXPECT_LT(output->GetLimitBytes(), previousGrant);
        }
        output->SetOfferedRawRate(0, 0);
        usage.CumulativeByteOut = Resident;
        output->Update(usage);
        Manage(manager);
        const auto& stream = GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("output"));
        ASSERT_EQ(stream.MeanDrainRate.has_value(), raiseGrant);
        EXPECT_EQ(stream.Constrained, !raiseGrant);
        if (raiseGrant) {
            EXPECT_DOUBLE_EQ(*stream.MeanDrainRate, Resident);
        }
        Manage(manager);
        const auto& idle = GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("output"));
        EXPECT_FALSE(idle.Constrained);
        ASSERT_TRUE(idle.MeanDrainRate);
        EXPECT_DOUBLE_EQ(*idle.MeanDrainRate, 0);
    }
}

TEST_F(TBufferManagerTest, PreviousResidentDoesNotSurviveStrategyLifetimeReset)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->MaxRateEstimatorBuckets = 1;
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(1);
    auto manager = CreateManager();
    auto jobId = TJobId(TGuid::Create());
    auto output = RegisterOutput(manager, "output", jobId);
    output->Update({.CumulativeByteIn = 1_MB});
    Manage(manager);
    auto disabled = NYTree::CloneYsonStruct(Spec_);
    disabled->EnableV2 = false;
    manager->Reconfigure(disabled, {});
    output->Update({.CumulativeByteIn = 1_MB, .CumulativeByteOut = 1_MB});
    Manage(manager);
    EXPECT_FALSE(output->GetDemandBytes());
    manager->Reconfigure(NYTree::CloneYsonStruct(Spec_), {});
    Manage(manager);
    Manage(manager);
    const auto& stream = GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("output"));
    EXPECT_FALSE(stream.Constrained);
    ASSERT_TRUE(stream.MeanDrainRate);
    EXPECT_DOUBLE_EQ(*stream.MeanDrainRate, 0);
}

TEST_F(TBufferManagerTest, PhysicalGrowthRoomGoesToDemandBeforeDiscovery)
{
    constexpr i64 Pool = 2_MB;
    constexpr i64 Room = 32_KB;
    Spec_->V2Floor = NYTree::TSize(64_KB);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(Pool);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(1);
    auto manager = CreateManager();
    auto donor = RegisterOutput(manager, "donor");
    donor->Update({.CumulativeByteIn = Pool - Room});
    Manage(manager);
    auto demand = RegisterOutput(manager, "demand");
    auto discovery = RegisterOutput(manager, "discovery");
    demand->SetOfferedRawRate(1_MB, 0);
    Manage(manager);
    EXPECT_EQ(demand->GetLimitBytes(), Room);
    EXPECT_EQ(discovery->GetLimitBytes(), 0);
    EXPECT_EQ(donor->Read().GetInflatedInflightBytes(donor->GetInflationPerMessage()), Pool - Room);
}

TEST_F(TBufferManagerTest, LocalLimitDecisionReportsBindingDemandFloorAndDrainCap)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(1_GB);
    Spec_->V2Floor = NYTree::TSize(64_KB);
    for (bool drainCap : {false, true}) {
        Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(10);
        Spec_->OutputBuffer->MinDuration = TDuration::Seconds(1);
        Spec_->OutputBuffer->DurationMultiplier = 1;
        auto manager = CreateManager();
        auto jobId = TJobId(TGuid::Create());
        auto output = RegisterOutput(manager, "output", jobId);
        output->SetOfferedRawRate(1_MB, 0);
        if (drainCap) {
            auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
            snapshot->Streams[TStreamId("output")].ChainSeconds = 1;
            manager->Reconfigure(Spec_, snapshot);
            output->Update({.CumulativeByteIn = 2_MB});
        }
        Manage(manager);
        const auto& stream = GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("output"));
        EXPECT_EQ(stream.LimitDecision, drainCap ? EBufferLimitDecision::DrainCap : EBufferLimitDecision::DemandFloor);
        EXPECT_EQ(output->GetLimitBytes(), drainCap ? 1_MB : 2_MB);
    }

    Spec_->V2Floor = NYTree::TSize(2_MB);
    Spec_->OutputBuffer->MinDuration = TDuration::Seconds(1);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(10);
    auto manager = CreateManager();
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->Streams[TStreamId("output")].ChainSeconds = 10;
    manager->Reconfigure(Spec_, snapshot);
    auto jobId = TJobId(TGuid::Create());
    auto output = RegisterOutput(manager, "output", jobId);
    output->Update(TStreamUsage{.CumulativeByteIn = 3_MB});
    Manage(manager);
    const auto& stream = GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("output"));
    EXPECT_EQ(stream.DrainCap, 0);
    EXPECT_EQ(stream.LimitDecision, EBufferLimitDecision::StreamFloor);
    EXPECT_EQ(output->GetLimitBytes(), 2_MB);
}

TEST_F(TBufferManagerTest, ReachedPoolCutGrantAtFloorDoesNotLearnOwnConstraint)
{
    constexpr i64 Floor = 1_MB;
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->V2Floor = NYTree::TSize(Floor);
    Spec_->OutputBuffer->JobGuarantee = NYTree::TSize(Floor);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(2 * Floor);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(2);
    auto manager = CreateManager();
    auto jobId = TJobId(TGuid::Create());
    auto outputs = manager->RegisterJob(
        jobId,
        CreateJobSpec(TStreamId("input"), {TStreamId("a"), TStreamId("b")}))
        .Output;
    for (int tick = 0; tick < 4; ++tick) {
        for (const auto& [streamId, state] : outputs) {
            state->SetOfferedRawRate(Floor, 0);
            state->Update(TStreamUsage{.CumulativeByteIn = (tick + 1) * Floor, .CumulativeByteOut = tick * Floor});
        }
        Manage(manager);
    }
    const auto& job = GetOrCrash(manager->GetDiagnostics()->Jobs, jobId);
    for (const auto& [streamId, state] : outputs) {
        EXPECT_EQ(state->GetLimitBytes(), Floor);
        const auto& stream = GetOrCrash(job.OutputStreams, streamId);
        EXPECT_TRUE(stream.PoolCut);
        EXPECT_FALSE(stream.Constrained);
        EXPECT_FALSE(stream.MeanDrainRate);
    }
}

TEST_F(TBufferManagerTest, CutDrainSupportsDiscoveryWithoutDisplacingDemand)
{
    constexpr i64 Pool = 2_MB;
    constexpr i64 Guarantee = 64_KB;
    Spec_->V2Floor = NYTree::TSize(Pool);
    Spec_->OutputBuffer->JobGuarantee = NYTree::TSize(Guarantee);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(Pool);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(1);
    for (auto [offered, priorDrain] : std::array{std::pair{0, false}, std::pair{1, false}, std::pair{0, true}}) {
        auto manager = CreateManager();
        auto donor = RegisterOutput(manager, "donor");
        donor->SetOfferedRawRate(Pool, 0);
        Manage(manager);
        ASSERT_EQ(donor->GetLimitBytes(), Pool);
        donor->SetOfferedRawRate(offered, 0);
        TStreamUsage usage;
        if (priorDrain) {
            usage.CumulativeByteIn = Pool;
            donor->Update(usage);
            usage.CumulativeByteOut = Pool;
            donor->Update(usage);
            Manage(manager);
            ASSERT_EQ(donor->GetLimitBytes(), Pool);
        }

        usage.CumulativeByteIn += Pool;
        donor->Update(usage);
        auto receiver = RegisterOutput(manager, "receiver");
        receiver->SetOfferedRawRate(Pool, 0);
        Manage(manager);
        ASSERT_LT(donor->GetLimitBytes(), Pool);

        usage.CumulativeByteOut += Pool;
        donor->Update(usage);
        Manage(manager);
        EXPECT_EQ(donor->GetDemandBytes(), priorDrain ? Pool : offered);
        EXPECT_EQ(donor->GetLimitBytes(), priorDrain ? Pool / 2 : Guarantee);
        EXPECT_EQ(receiver->GetLimitBytes(), priorDrain ? Pool / 2 : Pool - offered);

        receiver->SetOfferedRawRate(0, 0);
        Manage(manager);
        EXPECT_GT(donor->GetLimitBytes(), Pool / 2);
    }
}

TEST_F(TBufferManagerTest, LimitDecisionReportsOnlyTheTierCutForThisStream)
{
    constexpr i64 Pool = 2_MB;
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->V2Floor = NYTree::TSize(Pool);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(Pool);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(1);
    auto manager = CreateManager();
    auto jobId = TJobId(TGuid::Create());
    auto donor = RegisterOutput(manager, "donor", jobId);
    donor->SetOfferedRawRate(Pool, 0);
    Manage(manager);
    ASSERT_EQ(donor->GetLimitBytes(), Pool);

    donor->SetOfferedRawRate(0, 0);
    donor->Update({.CumulativeByteIn = Pool});
    RegisterOutput(manager, "first")->SetOfferedRawRate(Pool, 0);
    RegisterOutput(manager, "second")->SetOfferedRawRate(Pool, 0);
    Manage(manager);
    ASSERT_LT(donor->GetLimitBytes(), Pool);

    donor->Update({.CumulativeByteIn = Pool, .CumulativeByteOut = Pool});
    Manage(manager);
    const auto& stream = GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("donor"));
    EXPECT_EQ(stream.DemandBackedWantedLimit, 0);
    EXPECT_EQ(stream.FloorWantedLimit, Pool);
    EXPECT_EQ(stream.LimitDecision, EBufferLimitDecision::FloorScale);
    EXPECT_EQ(donor->GetLimitBytes(), 0);
}

TEST_F(TBufferManagerTest, ConfirmedOwnDemandSurvivesRepeatedPoolCutsAndExpires)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->V2UseOfferedRate = false;
    Spec_->V2Floor = NYTree::TSize(64_KB);
    Spec_->MaxRateEstimatorBuckets = 4;
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(16_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(10);
    auto manager = CreateManager();
    auto jobId = TJobId(TGuid::Create());
    auto output = RegisterOutput(manager, "output", jobId);
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->Streams[TStreamId("output")].ChainSeconds = 1;
    manager->Reconfigure(Spec_, snapshot);
    Manage(manager);
    TStreamUsage usage;
    for (int tick = 0; tick < 2; ++tick) {
        FillAndDrain(output, usage);
        Manage(manager);
    }
    auto read = [&] {
        return GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("output"));
    };
    ASSERT_TRUE(read().Constrained);
    const double demand = read().Demand;
    ASSERT_GT(demand, 0);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(32_KB);
    manager->Reconfigure(Spec_, snapshot);
    Manage(manager);
    ASSERT_TRUE(read().PoolCut);
    const i64 cutLimit = output->GetLimitBytes();
    for (int tick = 0; tick < 2; ++tick) {
        // Repeated drains under the cut produce a higher observed rate.
        for (int batch = 0; batch < 8; ++batch) {
            FillAndDrain(output, usage);
        }

        Manage(manager);
        const auto stream = read();
        EXPECT_TRUE(stream.PoolCut);
        EXPECT_TRUE(stream.Constrained);
        ASSERT_TRUE(stream.ObservedPeakDrainRate);
        ASSERT_TRUE(stream.OwnGrantPeakDrainRate);
        EXPECT_GT(*stream.ObservedPeakDrainRate, demand);
        EXPECT_DOUBLE_EQ(*stream.OwnGrantPeakDrainRate, demand);
        EXPECT_DOUBLE_EQ(stream.Demand, demand);
        EXPECT_EQ(output->GetLimitBytes(), cutLimit);
    }
    for (int tick = 0; tick < 5; ++tick) {
        FillAndDrain(output, usage);
        Manage(manager);
    }
    EXPECT_FALSE(read().Constrained);
    EXPECT_FALSE(read().OwnGrantPeakDrainRate);
    EXPECT_DOUBLE_EQ(read().Demand, 0);
}

TEST_F(TBufferManagerTest, ColdAutomaticOwnGrantGrowsThroughFloorAndAcknowledgesMore)
{
    constexpr i64 Floor = 2_MB;
    constexpr i64 Batch = 64_KB;
    for (double multiplier : {1.0, 3.0}) {
        Spec_->EnableOrchidDiagnostics = true;
        Spec_->V2Floor = NYTree::TSize(Floor);
        Spec_->V2UseOfferedRate = false;
        Spec_->OutputBuffer->JobGuarantee = NYTree::TSize(1);
        Spec_->OutputBuffer->JobLimit = NYTree::TSize(128_MB);
        Spec_->OutputBuffer->FairSharePool = NYTree::TSize(1_GB);
        Spec_->OutputBuffer->MinDuration = TDuration::Seconds(1);
        Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(30);
        Spec_->OutputBuffer->DurationMultiplier = multiplier;
        auto manager = CreateManager();
        auto jobId = TJobId(TGuid::Create());
        auto output = RegisterOutput(manager, "output", jobId);
        auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
        snapshot->Streams[TStreamId("output")].ChainSeconds = 10;
        manager->Reconfigure(Spec_, snapshot);
        Manage(manager);
        EXPECT_LE(output->GetLimitBytes(), static_cast<i64>(64_KB));
        TStreamUsage usage;
        i64 maximumLimit = 0;
        i64 acknowledgedAtHalf = 0;
        for (int second = 1; second <= 120; ++second) {
            for (int batch = 0; batch < 16 && output->IsUsageWithinLimits(usage); ++batch) {
                usage.CumulativeByteIn += Batch;
                output->Update(usage);
            }
            if (second % 10 == 0) {
                usage.CumulativeByteOut += std::min<i64>(
                    usage.CumulativeByteIn - usage.CumulativeByteOut,
                    16_MB);
                output->Update(usage);
            }
            Manage(manager);
            maximumLimit = std::max(maximumLimit, output->GetLimitBytes());
            if (second == 60) {
                acknowledgedAtHalf = usage.CumulativeByteOut;
            }
        }
        EXPECT_GT(maximumLimit, Floor);
        EXPECT_GT(usage.CumulativeByteOut - acknowledgedAtHalf, 6 * (Floor + Batch));
        const auto& stream = GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("output"));
        EXPECT_DOUBLE_EQ(stream.DrainBucketSeconds, 10);
    }
}

TEST_F(TBufferManagerTest, StableInputProjectionDoesNotReplicateSynchronousPeaks)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->V2UseOfferedRate = false;
    Spec_->DemandWindow = TDuration::Seconds(1);
    Spec_->InputBuffer->MaxDuration = TDuration::Seconds(1);
    Spec_->InputBuffer->JobLimit = NYTree::TSize(1_GB);
    Spec_->InputBuffer->JobGuarantee = NYTree::TSize(1_GB);
    auto manager = CreateManager();
    auto jobId = TJobId(TGuid::Create());
    auto states = manager->RegisterJob(jobId, CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto input = GetOrCrash(states.Input, TStreamId("input"));
    auto output = GetOrCrash(states.Output, TStreamId("output"));
    TStreamUsage inputUsage;
    TStreamUsage outputUsage;
    input->Update(inputUsage);
    Manage(manager);
    for (int tick = 0; tick < 33; ++tick) {
        if (tick % 4 == 0) {
            inputUsage.CumulativeByteIn += 1_MB;
            input->Update(inputUsage);
            inputUsage.CumulativeByteOut = inputUsage.CumulativeByteIn;
            outputUsage.CumulativeByteIn += 1_MB;
            output->Update(outputUsage);
            CommitPair(states, /*inputBytes*/ 1_MB, /*outputBytes*/ 1_MB);
            outputUsage.CumulativeByteOut = outputUsage.CumulativeByteIn;
        }
        input->Update(inputUsage);
        output->Update(outputUsage);
        Manage(manager);
    }
    const auto& job = GetOrCrash(manager->GetDiagnostics()->Jobs, jobId);
    const auto& inputDiagnostics = GetOrCrash(job.InputStreams, TStreamId("input"));
    const auto& outputDiagnostics = GetOrCrash(job.OutputStreams, TStreamId("output"));
    EXPECT_DOUBLE_EQ(inputDiagnostics.Demand, 1_MB);
    EXPECT_DOUBLE_EQ(inputDiagnostics.StableDemand, 1_MB / 4);
    EXPECT_NEAR(outputDiagnostics.FastPathDemand, 1_MB / 4, 1);
    EXPECT_LT(output->GetLimitBytes(), static_cast<i64>(2_MB));
    EXPECT_GE(output->GetLimitBytes(), static_cast<i64>(1_MB));
    for (int tick = 0; tick < 9; ++tick) {
        Manage(manager);
    }
    EXPECT_LE(output->GetLimitBytes(), static_cast<i64>(64_KB));
}

TEST_F(TBufferManagerTest, MixedEpochNeighborsStaySane)
{
    // A 0.5-second-epoch job next to a 180-second-epoch job in one manager:
    // neither estimate may poison the other, the slow job's burst drain must
    // not starve or explode, and the pool invariant must hold throughout.
    // The cap is above the slow job's true epoch (180 s), so its estimate is honest.
    Spec_->InputBuffer->MaxDuration = TDuration::Minutes(6);
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(3_GB);
    Spec_->InputBuffer->JobLimit = NYTree::TSize(500_MB);
    auto manager = CreateManager();

    auto fastStates = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto slowSpec = CreateJobSpec(TStreamId("input"), TStreamId("output"));
    slowSpec->Partition->ComputationId = TComputationId("slow");
    auto slowStates = manager->RegisterJob(TJobId(TGuid::Create()), slowSpec);
    auto fast = fastStates.Input.at(TStreamId("input"));
    auto slow = slowStates.Input.at(TStreamId("input"));

    constexpr i64 FastRate = 10_MB; // Per second, drained continuously; epoch 0.5 s.
    constexpr i64 SlowRate = 1_MB;  // Per second, drained in one burst per 180 s.
    constexpr int SlowEpoch = 180;
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->InputDurations[TComputationId("computation")].ChainSeconds = 0.5;
    snapshot->InputDurations[TComputationId("slow")].ChainSeconds = SlowEpoch;
    manager->Reconfigure(Spec_, snapshot);

    TStreamUsage fastUsage;
    TStreamUsage slowUsage;
    i64 slowProduced = 0;
    i64 slowDrained = 0;
    i64 slowLimitBeforeDrain = 0;

    for (int second = 1; second <= 900; ++second) {
        Now_ += TDuration::Seconds(1);
        TimeProvider_->Set(Now_);

        // Fast job: full epoch twice a second, drains everything it admits.
        fastUsage.PendingInflatedBytes = 50_MB;
        while (fast->IsUsageWithinLimits(fastUsage) &&
            fastUsage.CumulativeByteIn - fastUsage.CumulativeByteOut < FastRate)
        {
            fastUsage.CumulativeByteIn += 1_MB;
            fast->Update(fastUsage);
        }
        fastUsage.CumulativeByteOut = fastUsage.CumulativeByteIn;
        fast->Update(fastUsage);

        // Slow job: producer trickles at SlowRate into the buffer while the
        // limit admits it; the whole accumulation drains in one burst per epoch.
        slowProduced += SlowRate;
        while (slow->IsUsageWithinLimits(slowUsage) && slowUsage.CumulativeByteIn < slowProduced) {
            slowUsage.CumulativeByteIn += 1_MB;
            slow->Update(slowUsage);
        }
        slowUsage.PendingInflatedBytes = slowProduced - slowUsage.CumulativeByteIn;
        slow->Update(slowUsage);
        if (second % SlowEpoch == SlowEpoch - 1) {
            // The moment the buffer matters: a full accumulation right before the drain.
            slowLimitBeforeDrain = slow->GetLimitBytes();
        }
        if (second % SlowEpoch == 0) {
            slowDrained += slowUsage.CumulativeByteIn - slowUsage.CumulativeByteOut;
            slowUsage.CumulativeByteOut = slowUsage.CumulativeByteIn;
            slow->Update(slowUsage);
        }

        manager->ManageBuffers();


        // The post-drain zero reservation must not throttle the next epoch: after a
        // few full cycles the max-filtered demand survives the drain, so the limit
        // is back at the full target right after fresh pending appears.
        if (second > 3 * SlowEpoch && second % SlowEpoch == 1) {
            ASSERT_GE(slow->GetLimitBytes(), static_cast<i64>(180_MB));
        }
    }

    const i64 fastLimit = fast->GetLimitBytes();
    const i64 slowLimit = slowLimitBeforeDrain;
    Cout << "MixedEpochNeighbors: fastLimit=" << fastLimit << " slowLimitBeforeDrain=" << slowLimit
         << " slowDrainedShare=" << static_cast<double>(slowDrained) / slowProduced << Endl;

    // The short horizon covers one second even though the fast batch lasts 0.5 s.
    EXPECT_GE(fastLimit, static_cast<i64>(10_MB));
    EXPECT_LE(fastLimit, static_cast<i64>(200_MB));

    // Slow job: needs ~rate*epoch = 180 MB to feed a whole epoch; with an honest
    // 180-second bucket the demand is the true mean and target = gain * need.
    EXPECT_GE(slowLimit, static_cast<i64>(60_MB));
    EXPECT_LE(slowLimit, static_cast<i64>(500_MB));

    // The slow job's throughput must not collapse: it drains at least ~3/4 of
    // what it produced over five epochs (the first epoch ramps).
    EXPECT_GE(static_cast<double>(slowDrained) / slowProduced, 0.75);
}

TEST_F(TBufferManagerTest, SlowProducerFeedsFastConsumer)
{
    // The reverse order: a 180-second-epoch producer dumps its whole epoch as
    // one burst into a 0.5-second-epoch consumer. Between bursts the consumer's
    // demand window (8 buckets of ~1 s) forgets the burst, so the instant
    // offered-rate credit must open the buffer when the burst arrives, and the
    // limit must shrink back between bursts instead of hoarding the pool.
    Spec_->InputBuffer->MaxDuration = TDuration::Minutes(6);
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(3_GB);
    Spec_->InputBuffer->JobLimit = NYTree::TSize(500_MB);
    auto manager = CreateManager();
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->InputDurations[TComputationId("computation")].ChainSeconds = 0.5;
    manager->Reconfigure(Spec_, snapshot);

    auto states = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto fast = states.Input.at(TStreamId("input"));

    constexpr int SlowEpoch = 180;
    constexpr i64 Burst = 180_MB;

    TStreamUsage usage;
    i64 pendingBytes = 0;
    int burstArrival = 0;
    std::vector<int> admissionTicks; // Per burst: ticks from arrival to full admission.

    for (int second = 1; second <= 900; ++second) {
        Now_ += TDuration::Seconds(1);
        TimeProvider_->Set(Now_);

        if (second % SlowEpoch == 1) {
            pendingBytes += Burst;
            burstArrival = second;
        }

        // An approximation of the offered rate RecalculateStreamLimits would
        // derive: the pending volume over the burst's age.
        fast->SetOfferedInflatedBytesPerSecond(pendingBytes > 0
                ? static_cast<double>(pendingBytes) / std::max(1, second - burstArrival + 1)
                : 0.0);

        // Admit up to the limit, drain everything admitted (fast consumer).
        while (pendingBytes > 0 && fast->IsUsageWithinLimits(usage)) {
            i64 portion = std::min<i64>(pendingBytes, 1_MB);
            usage.CumulativeByteIn += portion;
            pendingBytes -= portion;
            fast->Update(usage);
        }
        if (pendingBytes == 0 && burstArrival > 0 && admissionTicks.size() < static_cast<size_t>((second - 1) / SlowEpoch + 1)) {
            admissionTicks.push_back(second - burstArrival);
        }
        usage.PendingInflatedBytes = pendingBytes;
        usage.CumulativeByteOut = usage.CumulativeByteIn;
        fast->Update(usage);

        manager->ManageBuffers();
    }

    ASSERT_EQ(admissionTicks.size(), 5u);
    Cout << "SlowProducerFeedsFastConsumer: admissionTicks=";
    for (auto t : admissionTicks) {
        Cout << t << " ";
    }
    Cout << "limitBetweenBursts=" << fast->GetLimitBytes() << Endl;

    // Every burst (including the first: the offered-rate credit needs no history)
    // is admitted within a few manage ticks of a 180-second pause.
    for (auto t : admissionTicks) {
        EXPECT_LE(t, 10);
    }
    // Between bursts the reservation is released, not hoarded.
    EXPECT_LE(fast->GetLimitBytes(), static_cast<i64>(2_MB));
}

// The announced-backlog offered rate is a limit-independent demand signal: with
// the flag on, the first tick sizes the buffer for it; with it off (escape hatch
// for over-reporting producers) the cold input stays at the floor instead.
TEST_F(TBufferManagerTest, OfferedRateHonorsTheFlag)
{
    for (bool useOfferedRate : {true, false}) {
        Spec_->V2UseOfferedRate = useOfferedRate;
        auto manager = CreateManager();
        auto state = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")))
            .Input.at(TStreamId("input"));

        state->SetOfferedInflatedBytesPerSecond(50e6);
        state->Update(TStreamUsage{.PendingInflatedBytes = 500'000'000});
        Manage(manager);

        if (useOfferedRate) {
            EXPECT_GE(state->GetLimitBytes(), static_cast<i64>(50e6));
        } else {
            EXPECT_LT(state->GetLimitBytes(), static_cast<i64>(50e6));
        }
    }
}

// A source reports its backlog rate in raw bytes+messages; the slot inflates it
// by the per-message cost and fans the whole rate out to every output stream (the
// per-stream split is unknown), sizing each output on the first tick.
TEST_F(TBufferManagerTest, SourceRawRateInflatesAndFansOut)
{
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(2_GB);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(4_GB);
    auto manager = CreateManager();
    auto states = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("input"), std::vector<TStreamId>{TStreamId("out_a"), TStreamId("out_b")}));

    constexpr double RawBytesPerSecond = 10e6;
    constexpr double MessagesPerSecond = 1e4;
    // Mirrors the computation fan-out: the source rate is split evenly across
    // the output streams so the side total equals the real rate.
    const double streamCount = std::ssize(states.Output);
    for (const auto& [streamId, state] : states.Output) {
        state->SetOfferedRawRate(RawBytesPerSecond / streamCount, MessagesPerSecond / streamCount);
    }

    auto out = states.Output.at(TStreamId("out_a"));
    const double inflatedRate = out->GetOfferedInflatedBytesPerSecond();
    EXPECT_NEAR(
        inflatedRate,
        (RawBytesPerSecond + MessagesPerSecond * out->GetInflationPerMessage()) / streamCount,
        1e-6);
    EXPECT_GT(inflatedRate, RawBytesPerSecond / streamCount);

    Manage(manager);
    for (const auto& [streamId, state] : states.Output) {
        EXPECT_GE(state->GetLimitBytes(), static_cast<i64>(inflatedRate)) << streamId.Underlying();
    }
}

// A job blocked on a stalled downstream produces no usage updates, so the
// read-and-reset peak reads 0 while its bytes stay resident; the limit must not
// collapse below them, or recovery pays a multi-tick re-ramp.
TEST_F(TBufferManagerTest, StalledStreamKeepsItsResidentBytesLimit)
{
    auto manager = CreateManager();
    auto states = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto output = states.Output.at(TStreamId("output"));

    TStreamUsage usage;
    for (int i = 0; i < 20; ++i) {
        FillAndDrain(output, usage);
        Manage(manager);
    }
    usage.CumulativeByteIn += 50_MB;
    output->Update(usage);
    Manage(manager);
    const i64 resident = usage.CumulativeByteIn - usage.CumulativeByteOut;

    // The stall: no updates at all for many manage ticks.
    for (int i = 0; i < 30; ++i) {
        Manage(manager);
    }
    EXPECT_GE(output->GetLimitBytes(), resident);
}

// The input/output ratio fast path estimates steady output demand without a
// downstream acknowledgement. Filling that estimate's grants must still keep
// probing: the ratio cannot reveal catch-up capacity while the output is capped.
TEST_F(TBufferManagerTest, SaturatedOutputKeepsProbingWithStableInputRatio)
{
    constexpr i64 Rate = 1_MB;
    constexpr i64 OfferedRate = 8_MB;
    constexpr i64 JobLimit = 128_MB;
    Spec_->V2Floor = NYTree::TSize(1_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Minutes(15);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(JobLimit);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(256_MB);

    auto manager = CreateManager();
    auto states = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto input = states.Input.at(TStreamId("input"));
    auto output = states.Output.at(TStreamId("output"));

    TStreamUsage inputUsage;
    TStreamUsage usage;
    input->SetOfferedInflatedBytesPerSecond(Rate);
    for (int second = 0; second < 60; ++second) {
        inputUsage.CumulativeByteIn += Rate;
        inputUsage.CumulativeByteOut = inputUsage.CumulativeByteIn;
        input->Update(inputUsage);
        CommitPair(states, Rate, Rate);
        usage.CumulativeByteIn += Rate;
        usage.CumulativeByteOut = usage.CumulativeByteIn;
        output->Update(usage);
        Manage(manager);
    }

    input->SetOfferedInflatedBytesPerSecond(OfferedRate);
    Manage(manager);
    EXPECT_GE(output->GetLimitBytes(), 2 * OfferedRate);

    for (int second = 0; second < 120; ++second) {
        if (output->IsUsageWithinLimits(usage) && usage.CumulativeByteIn - usage.CumulativeByteOut < JobLimit) {
            inputUsage.CumulativeByteIn += Rate;
            inputUsage.CumulativeByteOut = inputUsage.CumulativeByteIn;
            input->Update(inputUsage);
            CommitPair(states, Rate, Rate);
            usage.CumulativeByteIn += Rate;
            output->Update(usage);
        }
        Manage(manager);
    }

    EXPECT_GT(output->GetLimitBytes(), 64_MB);
    EXPECT_LE(output->GetLimitBytes(), JobLimit);

    usage.CumulativeByteOut = usage.CumulativeByteIn;
    input->SetOfferedInflatedBytesPerSecond(0);
    output->Update(usage);
    for (int second = 0; second < 180; ++second) {
        Manage(manager);
    }
    EXPECT_LE(output->GetLimitBytes(), static_cast<i64>(Spec_->V2Floor));
}

// A sparse output may keep probing past demand * max_duration across
// acknowledgement cycles, but only within its share of half the worker pool.
// Inactive siblings do not dilute that share; normal decay releases the probe.
TEST_F(TBufferManagerTest, SparseOutputProbeUsesHalfPoolShareAndShrinks)
{
    constexpr i64 Rate = 1_MB;
    constexpr i64 JobLimit = 64_MB;
    Spec_->V2Floor = NYTree::TSize(1_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(2);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(JobLimit);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(128_MB);

    for (int variant = 0; variant < 6; ++variant) {
        Spec_->OutputBuffer->MinDuration.reset();
        Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(2);
        if (variant == 1) {
            Spec_->OutputBuffer->MinDuration = Spec_->OutputBuffer->MaxDuration;
        } else if (variant == 2) {
            Spec_->OutputBuffer->MinDuration = TDuration::Seconds(3);
        }

        if (variant >= 4) {
            Spec_->OutputBuffer->MinDuration = TDuration::Seconds(1);
        }

        auto manager = CreateManager();
        auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
        snapshot->Streams[TStreamId("output")].ChainSeconds = 0;
        manager->Reconfigure(Spec_, snapshot);

        if (variant == 3) {
            auto changed = NYTree::CloneYsonStruct(Spec_);
            changed->OutputBuffer->MaxDuration = TDuration::Seconds(3);
            manager->Reconfigure(changed, snapshot);
            Spec_ = changed;
            EXPECT_FALSE(Spec_->OutputBuffer->MinDuration);
        }

        if (variant >= 4) {
            auto changed = NYTree::CloneYsonStruct(Spec_);
            if (variant == 4) {
                changed->OutputBuffer->MinDuration.reset();
            } else {
                changed->OutputBuffer->MinDuration = changed->OutputBuffer->MaxDuration;
            }

            manager->Reconfigure(changed, snapshot);
            Spec_ = changed;
        }

        std::vector<TStreamId> outputStreamIds = {TStreamId("output")};
        for (int index = 0; index < 15; ++index) {
            outputStreamIds.push_back(TStreamId(Format("inactive_%v", index)));
        }

        auto output = GetOrCrash(
            manager->RegisterJob(
                TJobId(TGuid::Create()),
                CreateJobSpec(TStreamId("input"), outputStreamIds))
                .Output,
            TStreamId("output"));
        output->SetOfferedRawRate(Rate, 0);

        TStreamUsage usage;
        for (int second = 0; second < 30; ++second) {
            while (output->IsUsageWithinLimits(usage) && usage.CumulativeByteIn < JobLimit) {
                usage.CumulativeByteIn += 1_MB;
                output->Update(usage);
            }

            Manage(manager);
        }

        EXPECT_GT(output->GetLimitBytes(), 4 * Rate * Spec_->OutputBuffer->MaxDuration.Seconds());
        EXPECT_LE(output->GetLimitBytes(), JobLimit);
        EXPECT_EQ(output->GetDemandBytes(), Rate * Spec_->OutputBuffer->MaxDuration.Seconds());

        usage.CumulativeByteOut = usage.CumulativeByteIn;
        output->SetOfferedRawRate(0, 0);
        output->Update(usage);
        for (int second = 0; second < 180; ++second) {
            Manage(manager);
        }

        EXPECT_LE(output->GetLimitBytes(), static_cast<i64>(Spec_->V2Floor));
    }
}

TEST_F(TBufferManagerTest, AutomaticDurationCapsSparseProbeAndUpdatesEqualSpec)
{
    constexpr i64 Rate = 1_MB;
    Spec_->V2Floor = NYTree::TSize(1_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(100);
    Spec_->OutputBuffer->MinDuration = TDuration::Seconds(1);
    Spec_->OutputBuffer->DurationMultiplier = 1;
    auto manager = CreateManager();
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->Streams[TStreamId("fast")].ChainSeconds = 2;
    snapshot->Streams[TStreamId("slow")].ChainSeconds = 200;
    manager->Reconfigure(Spec_, snapshot);
    auto jobId = TJobId(TGuid::Create());
    auto states = manager->RegisterJob(
        jobId,
        CreateJobSpec(TStreamId("input"), {TStreamId("fast"), TStreamId("slow")}));
    TPartitionBufferWarmup warmup;
    warmup.EpochCycleSeconds = 1000;
    warmup.OutputSpeeds = {{TStreamId("fast"), Rate}, {TStreamId("slow"), Rate}};
    manager->SeedJob(jobId, warmup);
    THashMap<TStreamId, TStreamUsage> usages;
    for (int second = 0; second < 30; ++second) {
        for (const auto& [streamId, output] : states.Output) {
            auto& usage = usages[streamId];
            usage.CumulativeByteIn = std::max(usage.CumulativeByteIn, output->GetLimitBytes());
            output->SetOfferedRawRate(Rate, 0);
            output->Update(usage);
        }

        Manage(manager);
        EXPECT_LE(GetOrCrash(states.Output, TStreamId("fast"))->GetLimitBytes(), 2 * Rate);
        EXPECT_LE(GetOrCrash(states.Output, TStreamId("slow"))->GetLimitBytes(), 100 * Rate);
    }

    EXPECT_EQ(GetOrCrash(states.Output, TStreamId("fast"))->GetDemandBytes(), 2 * Rate);
    EXPECT_EQ(GetOrCrash(states.Output, TStreamId("slow"))->GetDemandBytes(), 100 * Rate);
    auto shorter = std::make_shared<TStreamBufferDurationSnapshot>(*snapshot);
    shorter->Streams[TStreamId("slow")].ChainSeconds = 3;
    manager->Reconfigure(Spec_, shorter);
    Manage(manager);
    EXPECT_LE(GetOrCrash(states.Output, TStreamId("slow"))->GetLimitBytes(), 3 * Rate);
    EXPECT_EQ(GetOrCrash(states.Output, TStreamId("fast"))->GetDemandBytes(), 2 * Rate);
    auto newStates = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("input"), TStreamId("slow")));
    GetOrCrash(newStates.Output, TStreamId("slow"))->SetOfferedRawRate(Rate, 0);
    Manage(manager);
    EXPECT_LE(GetOrCrash(newStates.Output, TStreamId("slow"))->GetDemandBytes().value(), 3 * Rate);
}

TEST_F(TBufferManagerTest, AutomaticWarmupKeepsDistinctInputAndOutputDurations)
{
    constexpr i64 Rate = 1_MB;
    Spec_->V2Floor = NYTree::TSize(1_MB);

    for (const auto& side : {Spec_->InputBuffer, Spec_->OutputBuffer}) {
        side->MaxDuration = TDuration::Seconds(100);
        side->MinDuration = TDuration::Seconds(1);
        side->DurationMultiplier = 1;
    }

    Spec_->InputBuffer->MaxDuration = TDuration::Seconds(10);
    auto manager = CreateManager();
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->Streams[TStreamId("input")].ChainSeconds = 1000;
    snapshot->InputDurations[TComputationId("computation")].ChainSeconds = 2;
    snapshot->InputDurations[TComputationId("second_consumer")].ChainSeconds = 7;
    snapshot->Streams[TStreamId("output")].ChainSeconds = 20;
    manager->Reconfigure(Spec_, snapshot);
    auto jobId = TJobId(TGuid::Create());
    auto states = manager->RegisterJob(jobId, CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto secondJobId = TJobId(TGuid::Create());
    auto secondJobSpec = CreateJobSpec(TStreamId("input"), std::vector<TStreamId>{});
    secondJobSpec->Partition->ComputationId = TComputationId("second_consumer");
    auto secondStates = manager->RegisterJob(secondJobId, secondJobSpec);
    TPartitionBufferWarmup warmup;
    warmup.EpochCycleSeconds = 1000;
    warmup.InputSpeeds[TStreamId("input")] = Rate;
    warmup.OutputSpeeds[TStreamId("output")] = Rate;
    manager->SeedJob(jobId, warmup);
    manager->SeedJob(secondJobId, warmup);
    EXPECT_EQ(manager->GetJobWarmup(jobId).EpochCycleSeconds, 0);
    GetOrCrash(states.Input, TStreamId("input"))->Update(TStreamUsage{.CumulativeByteIn = 1_MB});
    GetOrCrash(secondStates.Input, TStreamId("input"))->Update(TStreamUsage{.CumulativeByteIn = 1_MB});
    Manage(manager);
    EXPECT_EQ(GetOrCrash(states.Input, TStreamId("input"))->GetLimitBytes(), 2 * Rate);
    EXPECT_EQ(GetOrCrash(states.Output, TStreamId("output"))->GetLimitBytes(), 4 * Rate);
    EXPECT_EQ(GetOrCrash(secondStates.Input, TStreamId("input"))->GetLimitBytes(), 7 * Rate);

    auto updatedSnapshot = std::make_shared<TStreamBufferDurationSnapshot>(*snapshot);
    GetOrCrash(updatedSnapshot->InputDurations, TComputationId("computation")).ChainSeconds = 1;
    manager->Reconfigure(Spec_, updatedSnapshot);
    Manage(manager);
    EXPECT_EQ(GetOrCrash(states.Input, TStreamId("input"))->GetLimitBytes(), Rate);
    EXPECT_EQ(GetOrCrash(secondStates.Input, TStreamId("input"))->GetLimitBytes(), 7 * Rate);
}

TEST_F(TBufferManagerTest, AutomaticSideSettingsReconfigureWithoutResettingWarmup)
{
    constexpr i64 Rate = 1_MB;
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(100);
    Spec_->OutputBuffer->MinDuration = TDuration::Seconds(1);
    Spec_->OutputBuffer->DurationMultiplier = 0.2;
    auto manager = CreateManager();
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->InputDurations[TComputationId("computation")].ChainSeconds = 10;
    snapshot->Streams[TStreamId("output")].ChainSeconds = 10;
    manager->Reconfigure(Spec_, snapshot);
    auto jobId = TJobId(TGuid::Create());
    auto output = GetOrCrash(
        manager->RegisterJob(jobId, CreateJobSpec(TStreamId("input"), TStreamId("output"))).Output,
        TStreamId("output"));
    TPartitionBufferWarmup warmup;
    warmup.OutputSpeeds[TStreamId("output")] = Rate;
    warmup.EpochCycleSeconds = 100;
    manager->SeedJob(jobId, warmup);
    Manage(manager);
    EXPECT_EQ(output->GetLimitBytes(), 2 * Rate);

    auto changed = NYTree::CloneYsonStruct(Spec_);
    changed->OutputBuffer->DurationMultiplier = 0.6;
    manager->Reconfigure(changed, snapshot);
    Manage(manager);
    EXPECT_EQ(output->GetLimitBytes(), 6 * Rate);
    changed = NYTree::CloneYsonStruct(changed);
    changed->OutputBuffer->MinDuration = TDuration::Seconds(10);
    manager->Reconfigure(changed, snapshot);
    Manage(manager);
    EXPECT_EQ(output->GetLimitBytes(), 10 * Rate);
    changed = NYTree::CloneYsonStruct(changed);
    changed->OutputBuffer->MaxDuration = TDuration::Seconds(4);
    manager->Reconfigure(changed, snapshot);
    Manage(manager);
    EXPECT_EQ(output->GetLimitBytes(), 4 * Rate);
    EXPECT_GT(GetOrCrash(manager->GetJobWarmup(jobId).OutputSpeeds, TStreamId("output")), 0);
}

TEST_F(TBufferManagerTest, AutomaticDefaultAndEqualMinimumPreserveLegacyWarmup)
{
    constexpr i64 Rate = 1_MB;
    Spec_->InputBuffer->MaxDuration = TDuration::Seconds(2);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(20);
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->Streams[TStreamId("output")].ChainSeconds = 0;
    std::optional<i64> baselineLimit;
    std::optional<double> baselineCycle;
    for (int variant = 0; variant < 3; ++variant) {
        if (variant > 0) {
            Spec_->OutputBuffer->MinDuration = TDuration::Seconds(variant == 1 ? 20 : 30);
        }

        auto manager = CreateManager();
        manager->Reconfigure(Spec_, snapshot);
        auto jobId = TJobId(TGuid::Create());
        auto output = GetOrCrash(
            manager->RegisterJob(jobId, CreateJobSpec(TStreamId("input"), TStreamId("output"))).Output,
            TStreamId("output"));
        TPartitionBufferWarmup warmup;
        warmup.EpochCycleSeconds = 100;
        warmup.OutputSpeeds[TStreamId("output")] = Rate;
        manager->SeedJob(jobId, warmup);
        Manage(manager);
        auto cycle = manager->GetJobWarmup(jobId).EpochCycleSeconds;
        if (variant == 0) {
            baselineLimit = output->GetLimitBytes();
            baselineCycle = cycle;
        } else {
            EXPECT_EQ(output->GetLimitBytes(), baselineLimit);
            EXPECT_EQ(cycle, baselineCycle);
        }
    }
}

TEST_F(TBufferManagerTest, AutomaticPolicyIsIgnoredByV1)
{
    Spec_->EnableV2 = false;
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(100);
    auto legacy = CreateManager();
    auto automaticSpec = NYTree::CloneYsonStruct(Spec_);
    automaticSpec->OutputBuffer->MinDuration = TDuration::Seconds(1);
    auto automatic = CreateManager();
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->Streams[TStreamId("output")].ChainSeconds = 0;
    automatic->Reconfigure(automaticSpec, snapshot);
    auto jobSpec = CreateJobSpec(TStreamId("input"), TStreamId("output"));
    auto legacyOutput = GetOrCrash(legacy->RegisterJob(TJobId(TGuid::Create()), jobSpec).Output, TStreamId("output"));
    auto automaticOutput = GetOrCrash(automatic->RegisterJob(TJobId(TGuid::Create()), jobSpec).Output, TStreamId("output"));
    TStreamUsage usage;
    for (int second = 0; second < 10; ++second) {
        usage.CumulativeByteIn += 1_MB;
        usage.CumulativeByteOut = usage.CumulativeByteIn;
        legacyOutput->Update(usage);
        automaticOutput->Update(usage);
        Manage(legacy);
        Manage(automatic);
        EXPECT_EQ(legacyOutput->GetLimitBytes(), automaticOutput->GetLimitBytes());
    }
}

TEST_F(TBufferManagerTest, AutomaticColdOutputRemainsLive)
{
    Spec_->V2Floor = NYTree::TSize(1_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(2);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(64_MB);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(128_MB);
    Spec_->OutputBuffer->MinDuration = TDuration::Seconds(1);
    auto manager = CreateManager();
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->Streams[TStreamId("automatic")].ChainSeconds = 0;
    manager->Reconfigure(Spec_, snapshot);
    auto states = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("input"), TStreamId("automatic")));
    auto automatic = GetOrCrash(states.Output, TStreamId("automatic"));
    Manage(manager);
    EXPECT_GT(automatic->GetLimitBytes(), 0);
    TStreamUsage automaticUsage;
    for (int second = 0; second < 200; ++second) {
        if (automatic->IsUsageWithinLimits(automaticUsage)) {
            automaticUsage.CumulativeByteIn += 1_MB;
            automatic->Update(automaticUsage);
        }

        if (second % 10 == 9) {
            automaticUsage.CumulativeByteOut = automaticUsage.CumulativeByteIn;
            automatic->Update(automaticUsage);
        }

        Manage(manager);
    }

    EXPECT_GT(automatic->GetLimitBytes(), 0);
    EXPECT_LE(automatic->GetLimitBytes(), static_cast<i64>(Spec_->OutputBuffer->JobLimit));
    EXPECT_GE(automaticUsage.CumulativeByteOut, 20_MB);
    EXPECT_GT(automatic->GetEstimatedInflatedSpeed(), 0);
}

TEST_F(TBufferManagerTest, HighDemandOutputIsNotCappedAtEqualProbeShare)
{
    constexpr i64 Pool = 64_MB;
    Spec_->V2Floor = NYTree::TSize(1_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(2);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(Pool);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);

    auto manager = CreateManager();
    auto states = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("input"), {TStreamId("thin"), TStreamId("fat")}));
    auto thin = states.Output.at(TStreamId("thin"));
    auto fat = states.Output.at(TStreamId("fat"));
    thin->SetOfferedRawRate(1_MB, 0);
    fat->SetOfferedRawRate(30_MB, 0);
    TStreamUsage usage{
        .CumulativeByteIn = 1_MB,
    };
    thin->Update(usage);
    fat->Update(usage);

    Manage(manager);

    EXPECT_GT(fat->GetLimitBytes(), Pool / 2);
    EXPECT_LE(thin->GetLimitBytes() + fat->GetLimitBytes(), Pool);
}

TEST_F(TBufferManagerTest, DemandBackedOutputIsAllocatedBeforeSpeculativeProbes)
{
    constexpr i64 Pool = 64_MB;
    constexpr i64 ProbeResident = 4_MB;
    Spec_->V2Floor = NYTree::TSize(1_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(2);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(Pool);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);

    auto manager = CreateManager();
    auto probeStates = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("probe_input"), {TStreamId("probe_a"), TStreamId("probe_b")}));
    TStreamUsage probeUsage{
        .CumulativeByteIn = ProbeResident,
    };
    for (const auto& [streamId, output] : probeStates.Output) {
        output->Update(probeUsage);
    }
    Manage(manager);

    auto healthy = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("healthy_input"), TStreamId("healthy_output")))
        .Output.at(TStreamId("healthy_output"));
    healthy->SetOfferedRawRate(40_MB, 0);
    Manage(manager);

    EXPECT_EQ(healthy->GetLimitBytes(), Pool - 2 * ProbeResident);
}

TEST_F(TBufferManagerTest, DemandBackedOversubscriptionMayScaleBelowV2Floor)
{
    constexpr i64 Pool = 4_MB;
    Spec_->V2Floor = NYTree::TSize(3_MB);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(Pool);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);

    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(1);
    Spec_->V2GainEpochs = 1;
    auto manager = CreateManager();
    auto outputs = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("input"), {TStreamId("output_a"), TStreamId("output_b")}))
        .Output;

    for (const auto& [streamId, output] : outputs) {
        output->SetOfferedRawRate(3_MB, 0);
    }
    Manage(manager);

    EXPECT_EQ(outputs.at(TStreamId("output_a"))->GetLimitBytes(), Pool / 2);
    EXPECT_EQ(outputs.at(TStreamId("output_b"))->GetLimitBytes(), Pool / 2);
    EXPECT_EQ(outputs.at(TStreamId("output_a"))->GetDemandBytes(), 3_MB);
    EXPECT_EQ(outputs.at(TStreamId("output_b"))->GetDemandBytes(), 3_MB);
}

TEST_F(TBufferManagerTest, JobGuaranteeIsHardMinimumOfOversubscribedPool)
{
    constexpr i64 Pool = 4_MB;
    constexpr i64 Guarantee = 5_MB / 2;
    Spec_->V2Floor = NYTree::TSize(3_MB);
    Spec_->OutputBuffer->JobGuarantee = NYTree::TSize(Guarantee);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(Pool);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);

    auto manager = CreateManager();
    auto outputs = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("input"), {TStreamId("resident"), TStreamId("starved")}))
        .Output;
    auto resident = outputs.at(TStreamId("resident"));
    auto starved = outputs.at(TStreamId("starved"));

    // The demand-backed scale (Pool / 2 per stream) is below the guarantee.
    Manage(manager);
    EXPECT_EQ(resident->GetLimitBytes(), Guarantee);
    EXPECT_EQ(starved->GetLimitBytes(), Guarantee);

    // The neighbour's resident bytes exceed the pool: no pool room is left.
    resident->Update(TStreamUsage{.CumulativeByteIn = Pool + 1_MB});
    Manage(manager);
    EXPECT_EQ(starved->GetLimitBytes(), Guarantee);

    // A raise below the publication threshold is not held back by hysteresis; the
    // floor is lowered to the old grant so that only the guarantee rule applies.
    auto raised = CloneYsonStruct(Spec_);
    raised->V2Floor = NYTree::TSize(Guarantee);
    raised->OutputBuffer->JobGuarantee = NYTree::TSize(Guarantee + Guarantee / 10);
    manager->Reconfigure(raised, /*durationSnapshot*/ nullptr);
    Manage(manager);
    EXPECT_EQ(starved->GetLimitBytes(), Guarantee + Guarantee / 10);
}

TEST_F(TBufferManagerTest, BackloggedStreamBelowV2FloorPublishesGrowth)
{
    // The guarantee is within the publication threshold below the floor.
    constexpr i64 Guarantee = 1_MB + 800_KB;
    Spec_->InputBuffer->JobGuarantee = NYTree::TSize(Guarantee);
    auto manager = CreateManager();
    auto input = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")))
        .Input.at(TStreamId("input"));

    Manage(manager);
    EXPECT_EQ(input->GetLimitBytes(), Guarantee);

    input->Update(TStreamUsage{.PendingInflatedBytes = 2_MB});
    Manage(manager);
    EXPECT_EQ(input->GetLimitBytes(), static_cast<i64>(Spec_->V2Floor));
}

TEST_F(TBufferManagerTest, StreamDemandExcludesOverridesAndPrecedesPoolScaling)
{
    constexpr i64 Pool = 4_MB;
    constexpr i64 Floor = 3_MB;
    Spec_->V2Floor = NYTree::TSize(Floor);
    for (const auto& side : {Spec_->InputBuffer, Spec_->OutputBuffer}) {
        side->FairSharePool = NYTree::TSize(1_MB);
        side->JobLimit = NYTree::TSize(16_MB);
        side->WorkerGroupFairSharePoolOverrides[TWorkerGroupId("small")] = NYTree::TSize(2_MB);
        side->WorkerGroupFairSharePoolOverrides[TWorkerGroupId("large")] = NYTree::TSize(Pool);
        side->JobOverrides[TComputationId("computation")][TStreamId("override")] = NYTree::TSize(100_MB);
    }
    Spec_->InputBuffer->MaxDuration = TDuration::Seconds(1);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(1);
    Spec_->V2GainEpochs = 1;
    auto manager = CreateManager({TWorkerGroupId("small"), TWorkerGroupId("large")});
    std::vector<TStreamLimitUsageStatePtr> inputs;
    std::vector<TStreamLimitUsageStatePtr> outputs;
    for (const auto& stream : {"a", "b", "override"}) {
        auto jobId = TJobId(TGuid::Create());
        auto states = manager->RegisterJob(jobId, CreateJobSpec(TStreamId(stream), TStreamId(stream)));
        auto input = states.Input.at(TStreamId(stream));
        input->SetOfferedRawRate(Floor, 0);
        auto output = states.Output.at(TStreamId(stream));
        output->SetOfferedRawRate(Floor, 0);
        EXPECT_FALSE(input->GetDemandBytes());
        EXPECT_FALSE(output->GetDemandBytes());
        input->Update(TStreamUsage{.PendingInflatedBytes = 1_MB});
        Manage(manager);
        if (TStringBuf(stream) == "override") {
            EXPECT_FALSE(input->GetDemandBytes());
            EXPECT_FALSE(output->GetDemandBytes());
            EXPECT_EQ(input->GetLimitBytes(), 100_MB);
            EXPECT_EQ(output->GetLimitBytes(), 100_MB);
        } else {
            EXPECT_EQ(input->GetDemandBytes(), Floor);
            EXPECT_EQ(output->GetDemandBytes(), Floor);
            inputs.push_back(input);
            outputs.push_back(output);
        }
    }
    EXPECT_LE(inputs[0]->GetLimitBytes() + inputs[1]->GetLimitBytes(), Pool);
    EXPECT_LE(outputs[0]->GetLimitBytes() + outputs[1]->GetLimitBytes(), Pool);
    EXPECT_GT(*inputs[0]->GetDemandBytes() + *inputs[1]->GetDemandBytes(), Pool);
    EXPECT_GT(*outputs[0]->GetDemandBytes() + *outputs[1]->GetDemandBytes(), Pool);
}

TEST_F(TBufferManagerTest, DemandClearsOnReconfiguration)
{
    auto manager = CreateManager();
    auto states = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto input = states.Input.at(TStreamId("input"));
    auto output = states.Output.at(TStreamId("output"));
    output->SetOfferedRawRate(1_MB, 0);
    Manage(manager);
    EXPECT_EQ(input->GetDemandBytes(), 0);
    EXPECT_EQ(output->GetDemandBytes(), static_cast<i64>(Spec_->V2Floor));

    auto overridden = CloneYsonStruct(Spec_);
    overridden->OutputBuffer->JobOverrides[TComputationId("computation")][TStreamId("output")] = NYTree::TSize(100_MB);
    manager->Reconfigure(overridden, nullptr);
    EXPECT_FALSE(output->GetDemandBytes());
    Manage(manager);
    EXPECT_FALSE(output->GetDemandBytes());

    auto disabled = CloneYsonStruct(Spec_);
    disabled->EnableV2 = false;
    manager->Reconfigure(disabled, nullptr);
    EXPECT_FALSE(input->GetDemandBytes());
    EXPECT_FALSE(output->GetDemandBytes());
    Manage(manager);
    EXPECT_FALSE(input->GetDemandBytes());
    EXPECT_FALSE(output->GetDemandBytes());

    manager->Reconfigure(CloneYsonStruct(Spec_), nullptr);
    EXPECT_FALSE(output->GetDemandBytes());
    Manage(manager);
    EXPECT_EQ(input->GetDemandBytes(), 0);
    EXPECT_EQ(output->GetDemandBytes(), static_cast<i64>(Spec_->V2Floor));
}

TEST_F(TBufferManagerTest, OrchidDiagnosticsAreCollectedOnlyWhenEnabled)
{
    auto manager = CreateManager();
    const auto jobId = TJobId(TGuid::Create());
    auto states = manager->RegisterJob(jobId, CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto input = GetOrCrash(states.Input, TStreamId("input"));

    Manage(manager);
    EXPECT_FALSE(manager->GetDiagnostics());
    EXPECT_FALSE(input->AreDiagnosticsEnabled());

    auto enabled = CloneYsonStruct(Spec_);
    enabled->EnableOrchidDiagnostics = true;
    manager->Reconfigure(enabled, nullptr);
    EXPECT_TRUE(input->AreDiagnosticsEnabled());
    input->PublishInputBufferDiagnostics(NFlow::TInputBufferDiagnostics());
    Manage(manager);

    auto diagnostics = manager->GetDiagnostics();
    ASSERT_TRUE(diagnostics);
    const auto& job = GetOrCrash(diagnostics->Jobs, jobId);
    EXPECT_TRUE(GetOrCrash(job.InputStreams, TStreamId("input")).InputBuffer);
    EXPECT_TRUE(job.OutputStreams.contains(TStreamId("output")));

    manager->Reconfigure(CloneYsonStruct(Spec_), nullptr);
    EXPECT_FALSE(manager->GetDiagnostics());
    EXPECT_FALSE(input->AreDiagnosticsEnabled());
    Manage(manager);
    EXPECT_FALSE(manager->GetDiagnostics());
}

// Speculative output probes share at most half the output pool.
TEST_F(TBufferManagerTest, OutputProbesStayWithinHalfWorkerPool)
{
    constexpr int OutputCount = 16;
    constexpr i64 Pool = 64_MB;
    Spec_->V2Floor = NYTree::TSize(1_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(2);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(64_MB);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);

    std::vector<TStreamId> outputStreamIds;
    for (int index = 0; index < OutputCount; ++index) {
        outputStreamIds.push_back(TStreamId(Format("output_%v", index)));
    }
    auto manager = CreateManager();
    auto states = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("input"), outputStreamIds));
    THashMap<TStreamId, TStreamUsage> usages;
    for (int second = 0; second < 30; ++second) {
        for (const auto& [streamId, output] : states.Output) {
            auto& usage = usages[streamId];
            while (output->IsUsageWithinLimits(usage)) {
                usage.CumulativeByteIn += 1_MB;
                output->Update(usage);
            }
        }
        Manage(manager);

        i64 issued = 0;
        i64 resident = 0;
        for (const auto& [streamId, output] : states.Output) {
            EXPECT_LE(output->GetLimitBytes(), static_cast<i64>(Spec_->OutputBuffer->JobLimit));
            issued += output->GetLimitBytes();
            const auto& usage = usages.at(streamId);
            resident += usage.CumulativeByteIn - usage.CumulativeByteOut;
        }
        EXPECT_LE(issued, Pool / 2);
        // Admission checks happen before adding a message, so each output may
        // overshoot its grant by at most the one-MiB test message.
        EXPECT_LE(resident, Pool / 2 + OutputCount * 1_MB);
    }
}

TEST_F(TBufferManagerTest, SubByteSpeculativeGrowthDoesNotAdmitAtEquality)
{
    constexpr i64 Pool = 13;
    Spec_->V2Floor = NYTree::TSize(1);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(Pool);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);

    auto manager = CreateManager();
    auto outputs = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(
            TStreamId("input"),
            {TStreamId("resident"), TStreamId("probe_a"), TStreamId("probe_b")}))
        .Output;

    TStreamUsage residentUsage{
        .CumulativeByteIn = 10,
    };
    outputs.at(TStreamId("resident"))->Update(residentUsage);
    TStreamUsage probeUsage{
        .CumulativeByteIn = 1,
    };
    outputs.at(TStreamId("probe_a"))->Update(probeUsage);
    outputs.at(TStreamId("probe_b"))->Update(probeUsage);

    Manage(manager);

    EXPECT_FALSE(outputs.at(TStreamId("probe_a"))->IsUsageWithinLimits(probeUsage));
    EXPECT_FALSE(outputs.at(TStreamId("probe_b"))->IsUsageWithinLimits(probeUsage));
}

// A paper target reduction cannot fund a late producer until residents drain.
TEST_F(TBufferManagerTest, StalledOutputsReleasePoolOnlyAfterRealAcknowledgements)
{
    constexpr int StalledCount = 6;
    constexpr i64 Pool = 64_MB;
    Spec_->V2Floor = NYTree::TSize(1_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Minutes(15);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(Pool);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);

    auto manager = CreateManager();
    std::vector<TStreamLimitUsageStatePtr> stalledOutputs;
    std::vector<TStreamUsage> stalledUsages(StalledCount);
    for (int index = 0; index < StalledCount; ++index) {
        auto outputStreamId = TStreamId(Format("stalled_output_%v", index));
        stalledOutputs.push_back(manager->RegisterJob(
            TJobId(TGuid::Create()),
            CreateJobSpec(TStreamId(Format("stalled_input_%v", index)), outputStreamId))
                .Output.at(outputStreamId));

        auto& output = stalledOutputs.back();
        auto& usage = stalledUsages[index];
        for (int second = 0; second < 30; ++second) {
            while (output->IsUsageWithinLimits(usage)) {
                usage.CumulativeByteIn += 1_MB;
                output->Update(usage);
            }
            Manage(manager);
        }
    }

    i64 stalledResident = 0;
    for (const auto& usage : stalledUsages) {
        stalledResident += usage.CumulativeByteIn - usage.CumulativeByteOut;
    }
    EXPECT_LE(
        stalledResident,
        Pool + StalledCount * 1_MB);

    auto healthy = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("healthy_input"), TStreamId("healthy_output")))
        .Output.at(TStreamId("healthy_output"));
    healthy->SetOfferedRawRate(40_MB, 0);
    Manage(manager);

    EXPECT_LE(healthy->GetLimitBytes(), std::max<i64>(Pool - stalledResident, 0));
    for (int index = 0; index < StalledCount; ++index) {
        auto& usage = stalledUsages[index];
        usage.CumulativeByteOut = usage.CumulativeByteIn;
        stalledOutputs[index]->Update(usage);
    }
    Manage(manager);
    EXPECT_GE(healthy->GetLimitBytes(), Pool / 4);
}

TEST_F(TBufferManagerTest, InputProbeStillRespectsMaxDuration)
{
    constexpr i64 Rate = 1_MB;
    Spec_->V2Floor = NYTree::TSize(1_MB);
    Spec_->InputBuffer->MaxDuration = TDuration::Seconds(2);
    Spec_->InputBuffer->JobLimit = NYTree::TSize(64_MB);
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(128_MB);

    auto manager = CreateManager();
    auto input = manager->RegisterJob(
        TJobId(TGuid::Create()),
        CreateJobSpec(TStreamId("input"), TStreamId("output")))
        .Input.at(TStreamId("input"));
    input->SetOfferedInflatedBytesPerSecond(Rate);

    TStreamUsage usage;
    for (int second = 0; second < 30; ++second) {
        while (input->IsUsageWithinLimits(usage)) {
            usage.CumulativeByteIn += 1_MB;
            input->Update(usage);
        }
        Manage(manager);
    }

    EXPECT_LE(input->GetLimitBytes(), Rate * Spec_->InputBuffer->MaxDuration.Seconds());
}

TEST_F(TBufferManagerTest, ConfiguredBatchControlsShortHorizonAndResetsPeak)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(3_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(20);
    auto manager = CreateManager();
    auto jobId = TJobId(TGuid::Create());
    auto output = RegisterOutput(manager, "output", jobId);
    auto reconfigure = [&] (double batch, double chain) {
        manager->Reconfigure(Spec_, MakeDurations(batch, chain));
        return ManageAndGetOutput(manager, jobId);
    };

    output->SetOfferedRawRate(1_MB, /*messagesPerSecond*/ 0);
    auto first = reconfigure(/*batch*/ 0, /*chain*/ 301);
    EXPECT_EQ(first.DemandFloor, 2_MB);
    EXPECT_EQ(first.DrainBucketSeconds, 20);
    output->Update({.CumulativeByteIn = 2_MB});
    output->Update({.CumulativeByteIn = 2_MB, .CumulativeByteOut = 2_MB});
    EXPECT_EQ(reconfigure(/*batch*/ 0, /*chain*/ 301).ObservedPeakDrainRate, 2_MB);
    auto shorter = reconfigure(/*batch*/ 0.25, /*chain*/ 301);
    EXPECT_FALSE(shorter.ObservedPeakDrainRate);
    EXPECT_EQ(shorter.DemandFloor, 512_KB);
    EXPECT_EQ(reconfigure(/*batch*/ 0.25, /*chain*/ 301).ObservedPeakDrainRate, 0);
    EXPECT_FALSE(reconfigure(/*batch*/ 0.25, /*chain*/ 2).ObservedPeakDrainRate);

    auto info = New<TMessageTransferingInfo>();
    info->SpeedStatistics.StreamSpeed1d[TStreamId("output")].ProcessedBytesPerSecond = 1_MB + 1;
    manager->UpdateMessageTransferingInfo(info);
    auto capped = reconfigure(/*batch*/ 0.25, /*chain*/ 4);
    EXPECT_EQ(capped.ShortTermBytes, 512_KB + 0.5);
    EXPECT_EQ(capped.StructuralBytes, 4_MB + 4);
    EXPECT_EQ(capped.ProjectedBytes, 0);
    EXPECT_EQ(capped.DemandFloor, 3_MB);
}

TEST_F(TBufferManagerTest, ProjectionBeyondSupportedBytesRequiresConsecutiveProduction)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(900);
    Spec_->DemandWindow = TDuration::Seconds(900);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(32_MB);
    auto manager = CreateManager();
    manager->Reconfigure(Spec_, MakeDurations(/*batch*/ 1, /*chain*/ 301));
    auto jobId = TJobId(TGuid::Create());
    auto states = manager->RegisterJob(jobId, CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto input = GetOrCrash(states.Input, TStreamId("input"));
    auto output = GetOrCrash(states.Output, TStreamId("output"));
    auto peer = RegisterOutput(manager, "peer");
    peer->SetOfferedRawRate(8_MB, /*messagesPerSecond*/ 0);
    input->SetOfferedInflatedBytesPerSecond(1_MB);

    CommitPair(states, /*inputBytes*/ 1_MB, /*outputBytes*/ 1_MB);
    output->Update({.CumulativeByteIn = 1_MB});
    auto first = ManageAndGetOutput(manager, jobId);
    EXPECT_EQ(first.ProjectedBytes, 1_MB);
    EXPECT_EQ(first.DemandFloor, 2_MB);
    EXPECT_EQ(first.DemandDrainCap, 2_MB);
    EXPECT_EQ(peer->GetLimitBytes(), 16_MB);

    // Bytes committed before the first tick must not fill the following idle interval.
    EXPECT_EQ(ManageAndGetOutput(manager, jobId).ProductionRate, 0);
    CommitPair(states, /*inputBytes*/ 1_MB, /*outputBytes*/ 1_MB);
    output->Update({.CumulativeByteIn = 2_MB});
    auto isolated = ManageAndGetOutput(manager, jobId);
    EXPECT_EQ(isolated.ProductionRate, 0);
    EXPECT_EQ(isolated.ProjectedBytes, 2_MB);
    EXPECT_EQ(peer->GetLimitBytes(), 16_MB);
    CommitPair(states, /*inputBytes*/ 1_MB, /*outputBytes*/ 10'000);
    output->Update({.CumulativeByteIn = 2_MB + 10'000});
    auto second = ManageAndGetOutput(manager, jobId);
    EXPECT_EQ(second.ProductionRate, 10'000);
    EXPECT_EQ(second.ProjectedBytes, 3'010'000);
    EXPECT_EQ(second.DemandFloor, 3'010'000);
    EXPECT_EQ(ManageAndGetOutput(manager, jobId).ProductionRate, 0);
    EXPECT_EQ(ManageAndGetOutput(manager, jobId).ProjectedBytes, 2_MB + 10'000);

    CommitPair(states, /*inputBytes*/ 1_MB, /*outputBytes*/ 1_MB);
    output->Update({.CumulativeByteIn = 3_MB + 10'000});
    Manage(manager);
    CommitPair(states, /*inputBytes*/ 1_MB, /*outputBytes*/ 1_MB);
    output->Update({.CumulativeByteIn = 4_MB + 10'000});
    auto active = ManageAndGetOutput(manager, jobId);
    ASSERT_EQ(active.ProductionRate, 1_MB);

    manager->Reconfigure(Spec_, MakeDurations(/*batch*/ 2, /*chain*/ 301));
    auto reset = ManageAndGetOutput(manager, jobId);
    EXPECT_EQ(reset.ProductionRate, 0);
    EXPECT_EQ(reset.IORatio, active.IORatio);
    EXPECT_EQ(reset.ProjectedBytes, 4_MB + 10'000);
}

TEST_F(TBufferManagerTest, SparseFanoutLeavesPeerRoomUntilProductionContinues)
{
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(16_MB);
    Spec_->OutputBuffer->MaxDuration = TDuration::Seconds(900);
    auto manager = CreateManager();
    manager->Reconfigure(Spec_, MakeDurations(/*batch*/ 1, /*chain*/ 301));
    std::vector<TJobStreamLimitUsageStates> jobs;
    for (int index = 0; index < 8; ++index) {
        auto& job = jobs.emplace_back(manager->RegisterJob(
            TJobId(TGuid::Create()),
            CreateJobSpec(TStreamId("input"), TStreamId("output"))));
        GetOrCrash(job.Input, TStreamId("input"))->SetOfferedInflatedBytesPerSecond(10'000'000);
    }

    Manage(manager);
    auto peer = RegisterOutput(manager, "peer");
    peer->SetOfferedRawRate(8_MB, /*messagesPerSecond*/ 0);
    for (const auto& job : jobs) {
        CommitPair(job, /*inputBytes*/ 19'200'000, /*outputBytes*/ 19'200);
        GetOrCrash(job.Output, TStreamId("output"))->Update({.CumulativeByteIn = 19'200});
    }

    for (int second = 0; second < 10; ++second) {
        Manage(manager);
        EXPECT_GE(peer->GetLimitBytes(), 15_MB);
        for (const auto& job : jobs) {
            auto output = GetOrCrash(job.Output, TStreamId("output"));
            EXPECT_EQ(output->GetDemandBytes(), 20'000);
            EXPECT_GT(output->GetLimitBytes(), 19'200);
        }
    }

    TStreamUsage usage{.CumulativeByteIn = 19'200, .CumulativeByteOut = 19'200};
    for (int batch = 1; batch <= 2; ++batch) {
        usage.CumulativeByteIn += 9600;
        for (const auto& job : jobs) {
            CommitPair(job, /*inputBytes*/ 9'600'000, /*outputBytes*/ 9600);
            GetOrCrash(job.Output, TStreamId("output"))->Update(usage);
        }

        Manage(manager);
    }

    EXPECT_GT(peer->GetLimitBytes(), 6_MB);
    for (const auto& job : jobs) {
        auto output = GetOrCrash(job.Output, TStreamId("output"));
        EXPECT_EQ(output->GetDemandBytes(), 9600 * 301);
        EXPECT_GT(output->GetLimitBytes(), 1_MB);
    }
}

TEST_F(TBufferManagerTest, FirstCommitProjectsOnlyRelatedInputsAndExpires)
{
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->DemandWindow = TDuration::Seconds(900);
    auto manager = CreateManager();
    auto jobId = TJobId(TGuid::Create());
    auto jobSpec = CreateJobSpec(TStreamId("input"), TStreamId("output"));
    jobSpec->ComputationSpec->InputStreamIds.insert(TStreamId("other"));
    auto states = manager->RegisterJob(jobId, jobSpec);
    GetOrCrash(states.Input, TStreamId("other"))->SetOfferedInflatedBytesPerSecond(1_GB);
    auto input = GetOrCrash(states.Input, TStreamId("input"));
    input->SetOfferedInflatedBytesPerSecond(10'000'000);
    input->Update({.PendingInflatedBytes = 20'000'000});

    TLineageDelta delta;
    auto& parents = delta[TStreamId("output")];
    parents[TStreamId("input")] = {.Count = 4, .ByteSize = 2400, .InputCount = 10'000, .InputByteSize = 3'600'000};
    parents[TStreamId("timer")] = {.Count = 5000, .InputCount = 1};
    states.IOTracker->SetPendingDelta(std::move(delta));
    EXPECT_EQ(ManageAndGetOutput(manager, jobId).FastPathDemand, 0);
    states.IOTracker->Commit();
    auto first = ManageAndGetOutput(manager, jobId);
    EXPECT_DOUBLE_EQ(first.IORatio, 0.001);
    EXPECT_DOUBLE_EQ(first.FastPathDemand, 10'000);
    EXPECT_DOUBLE_EQ(first.SupportedBytes, 20'000);
    CommitPair(states, /*inputBytes*/ 9'600'000, /*outputBytes*/ 0);
    CommitPair(states, /*inputBytes*/ 0, /*outputBytes*/ 1_GB);
    EXPECT_NEAR(ManageAndGetOutput(manager, jobId).FastPathDemand, 4'997, 1);
    Now_ += TDuration::Seconds(900);
    CommitPair(states, /*inputBytes*/ 1_MB, /*outputBytes*/ 1_MB);
    EXPECT_EQ(ManageAndGetOutput(manager, jobId).IORatio, 1);
    CommitPair(states, /*inputBytes*/ 1_MB, /*outputBytes*/ 1_MB);
    auto changed = NYTree::CloneYsonStruct(Spec_);
    changed->DemandWindow = TDuration::Seconds(10);
    manager->Reconfigure(changed, {});
    EXPECT_EQ(ManageAndGetOutput(manager, jobId).FastPathDemand, 0);

    auto other = GetOrCrash(states.Input, TStreamId("other"));
    input->SetOfferedInflatedBytesPerSecond(8_MB);
    other->SetOfferedInflatedBytesPerSecond(2_MB);
    input->Update({.PendingInflatedBytes = 4_MB});
    other->Update({.PendingInflatedBytes = 3_MB});

    TLineageDelta shared;
    auto& inputs = shared[TStreamId("output")];
    inputs[TStreamId("input")] = {.ByteSize = 250, .InputByteSize = 1000};
    inputs[TStreamId("other")] = {.ByteSize = 2000, .InputByteSize = 1000};
    states.IOTracker->SetPendingDelta(std::move(shared));
    states.IOTracker->Commit();

    auto combined = ManageAndGetOutput(manager, jobId);
    EXPECT_DOUBLE_EQ(combined.FastPathDemand, 6_MB);
    EXPECT_DOUBLE_EQ(combined.ProjectedRate, 6_MB);
    EXPECT_DOUBLE_EQ(combined.SupportedBytes, 7_MB);
}

TEST_F(TBufferManagerTest, PartialAckAbovePoolKeepsAdmissionClosedBetweenTicks)
{
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(1_MB);
    auto manager = CreateManager();
    auto output = RegisterOutput(manager, "output");
    TStreamUsage usage{.CumulativeByteIn = 8_MB, .CumulativeCountIn = 2};
    output->Update(usage);
    Manage(manager);
    EXPECT_LE(output->GetLimitBytes(), 1_MB);
    EXPECT_FALSE(output->IsUsageWithinLimits(usage));

    usage.CumulativeByteOut = 1_MB;
    usage.CumulativeCountOut = 1;
    output->Update(usage);
    EXPECT_FALSE(output->IsUsageWithinLimits(output->Read()));

    usage.CumulativeByteOut = 8_MB;
    usage.CumulativeCountOut = 2;
    output->Update(usage);
    EXPECT_TRUE(output->IsUsageWithinLimits(output->Read()));
}

// The output demand follows the job's current input demand through the measured
// production ratio: an input speedup opens the output budget the same tick, an
// epoch before the output drain would show it.
TEST_F(TBufferManagerTest, RatioFastPathFollowsInputStep)
{
    auto manager = CreateManager();
    auto states = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto input = states.Input.at(TStreamId("input"));
    auto output = states.Output.at(TStreamId("output"));

    TStreamUsage inputUsage;
    TStreamUsage outputUsage;
    auto tick = [&] (i64 inputBytes, i64 outputBytes) {
        inputUsage.CumulativeByteIn += inputBytes;
        inputUsage.CumulativeByteOut = inputUsage.CumulativeByteIn;
        input->Update(inputUsage);
        outputUsage.CumulativeByteIn += outputBytes;
        outputUsage.CumulativeByteOut = outputUsage.CumulativeByteIn;
        output->Update(outputUsage);
        CommitPair(states, inputBytes, outputBytes);
        Manage(manager);
    };
    // Warm a stable production ratio of 0.5 (input 20 MB/s, output 10 MB/s).
    for (int second = 0; second < 60; ++second) {
        tick(20'000'000, 10'000'000);
    }
    const i64 warmOutputLimit = output->GetLimitBytes();

    // Input steps ×10; the output limit follows within a few ticks, before the
    // output drain reflects it.
    for (int second = 0; second < 3; ++second) {
        tick(200'000'000, 10'000'000);
    }
    EXPECT_GE(output->GetLimitBytes(), static_cast<i64>(2.0 * warmOutputLimit));
}

TEST_F(TBufferManagerTest, PendingInputRaisesEmptyOutputLimitUpToFloor)
{
    Spec_->V2UseOfferedRate = false;
    Spec_->DemandWindow = TDuration::Seconds(1);
    auto manager = CreateManager();
    auto states = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
    const auto& input = GetOrCrash(states.Input, TStreamId("input"));
    const auto& output = GetOrCrash(states.Output, TStreamId("output"));
    TStreamUsage inputUsage;
    TStreamUsage outputUsage;
    auto tick = [&] (i64 pendingBytes) {
        inputUsage.CumulativeByteIn += 16_KB;
        inputUsage.CumulativeByteOut = inputUsage.CumulativeByteIn;
        inputUsage.PendingInflatedBytes = pendingBytes;
        input->Update(inputUsage);
        outputUsage.CumulativeByteIn += 8_KB;
        outputUsage.CumulativeByteOut = outputUsage.CumulativeByteIn;
        output->Update(outputUsage);
        CommitPair(states, /*inputBytes*/ 16_KB, /*outputBytes*/ 8_KB);
        Manage(manager);
    };

    Manage(manager);
    tick(0);
    EXPECT_EQ(output->GetLimitBytes(), 64_KB);
    tick(2_MB);
    EXPECT_EQ(output->GetLimitBytes(), 1_MB);
    tick(8_MB);
    EXPECT_EQ(output->GetLimitBytes(), 2_MB);
}

TEST_F(TBufferManagerTest, RatioFastPathIncludesPerMessageMemory)
{
    constexpr i64 MessagesPerSecond = 1000;
    constexpr i64 InputRawBytesPerSecond = 1000;
    constexpr i64 OutputRawBytesPerSecond = 1000;
    constexpr i64 InputInflatedBytesPerSecond =
        InputRawBytesPerSecond + MessagesPerSecond * InputMessageExtraTechnicalMemoryCost;
    constexpr i64 OutputInflatedBytesPerSecond =
        OutputRawBytesPerSecond + MessagesPerSecond * OutputMessageExtraTechnicalMemoryCost;

    Spec_->OutputBuffer->JobLimit = NYTree::TSize(128_MB);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(256_MB);
    auto manager = CreateManager();
    auto states = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto input = states.Input.at(TStreamId("input"));
    auto output = states.Output.at(TStreamId("output"));

    TStreamUsage inputUsage;
    TStreamUsage outputUsage;
    for (int second = 0; second < 60; ++second) {
        inputUsage.CumulativeByteIn += InputRawBytesPerSecond;
        inputUsage.CumulativeByteOut = inputUsage.CumulativeByteIn;
        inputUsage.CumulativeCountIn += MessagesPerSecond;
        inputUsage.CumulativeCountOut = inputUsage.CumulativeCountIn;
        input->Update(inputUsage);

        outputUsage.CumulativeByteIn += OutputRawBytesPerSecond;
        outputUsage.CumulativeByteOut = outputUsage.CumulativeByteIn;
        outputUsage.CumulativeCountIn += MessagesPerSecond;
        outputUsage.CumulativeCountOut = outputUsage.CumulativeCountIn;
        output->Update(outputUsage);
        CommitPair(states, InputRawBytesPerSecond, OutputRawBytesPerSecond, MessagesPerSecond);
        Manage(manager);
    }

    input->SetOfferedInflatedBytesPerSecond(10 * InputInflatedBytesPerSecond);
    Manage(manager);

    EXPECT_GE(output->GetLimitBytes(), 20 * OutputInflatedBytesPerSecond - 1);
}

// A steady pipeline with jittery instantaneous signals must persist a STABLE
// warmup: every wobble past the drift gate turns an otherwise-empty epoch
// transaction into a state write, which on a large installation floods the
// states table with row writes and retryable commit conflicts.
TEST_F(TBufferManagerTest, WarmupStaysStableUnderSteadyJitter)
{
    auto manager = CreateManager();
    auto jobId = TJobId(TGuid::Create());
    auto states = manager->RegisterJob(jobId, CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto input = states.Input.at(TStreamId("input"));

    TStreamUsage usage;
    auto tick = [&] (int second) {
        // Mean 10 MB/s with 3x tick-to-tick jitter; the offered rate flips even harder.
        i64 bytes = (second % 2 == 0) ? 15'000'000 : 5'000'000;
        usage.CumulativeByteIn += bytes;
        usage.CumulativeByteOut = usage.CumulativeByteIn;
        input->Update(usage);
        input->SetOfferedInflatedBytesPerSecond(second % 2 == 0 ? 30e6 : 1e6);
        Manage(manager);
    };

    for (int second = 0; second < 300; ++second) {
        tick(second);
    }
    auto first = manager->GetJobWarmup(jobId);
    ASSERT_TRUE(first.InputSpeeds.contains(TStreamId("input")));

    // An odd tick count lands the second snapshot on the opposite jitter phase.
    for (int second = 300; second < 401; ++second) {
        tick(second);
    }
    auto second = manager->GetJobWarmup(jobId);

    EXPECT_FALSE(WarmupDiffers(first, second));
}

// The production slowdown pattern: a bursty giant fills and fully drains within
// each tick (its PEAK is huge while its instantaneous in-flight is ~0) next to a
// tiny stream with pending data. Peaks of different streams are not simultaneous,
// so pool accounting by peaks would charge the drained burst as if it were still
// resident and cap the tiny neighbour to zero.
TEST_F(TBufferManagerTest, DrainedBurstDoesNotStarveTheTinyNeighbour)
{
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(20_GB);
    Spec_->InputBuffer->JobLimit = NYTree::TSize(20_GB);

    auto manager = CreateManager();
    std::vector<TStreamLimitUsageStatePtr> bursts;
    std::vector<TStreamUsage> burstUsages(2);
    for (int i = 0; i < 2; ++i) {
        auto streamId = TStreamId(Format("burst_%v", i));
        bursts.push_back(
            manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(streamId, TStreamId("output"))).Input.at(streamId));
    }
    auto tiny = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("tiny"), TStreamId("output")))
        .Input.at(TStreamId("tiny"));

    TStreamUsage tinyUsage{.PendingInflatedBytes = 1_MB};
    tiny->Update(tinyUsage);
    for (int i = 0; i < 30; ++i) {
        // Each giant admits ~15 GB and drains it all before the manager looks: the
        // peaks sum to 30 GB against the 20 GB pool, the snapshots to 0.
        for (auto b = 0; b < 2; ++b) {
            auto& usage = burstUsages[b];
            usage.PendingInflatedBytes = 100_GB;
            usage.CumulativeByteIn += 15_GB;
            usage.CumulativeCountIn += 1000;
            bursts[b]->Update(usage);
            usage.CumulativeByteOut = usage.CumulativeByteIn;
            usage.CumulativeCountOut = usage.CumulativeCountIn;
            bursts[b]->Update(usage);
        }
        Manage(manager);
    }

    // Proportional demand sharing can trim the floor, but drained peaks must not
    // consume physical room or prevent the neighbour from admitting real work.
    EXPECT_GE(tiny->GetLimitBytes(), static_cast<i64>(400_KB));
    tinyUsage.CumulativeByteIn += 400_KB;
    tiny->Update(tinyUsage);
    EXPECT_TRUE(tiny->IsUsageWithinLimits(tinyUsage));
    tinyUsage.CumulativeByteOut = tinyUsage.CumulativeByteIn;
    tiny->Update(tinyUsage);
}

// The production profile that stalled a pipeline: hundreds of paper-sized
// overrides whose configured sum dwarfs the pool (a valid config since v1, where
// overrides live outside the fair share). Neither their paper limits nor their
// in-flight touch the pool; every backlogged fair-share stream must keep a live
// (>= floor) limit.
TEST_F(TBufferManagerTest, PaperOverridesDoNotStarveTheFairShare)
{
    constexpr int OverrideCount = 200;
    constexpr i64 Pool = 250_MB;
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(Pool);
    Spec_->InputBuffer->JobLimit = NYTree::TSize(200_MB);
    auto& overrides = Spec_->InputBuffer->JobOverrides[TComputationId("computation")];
    for (int i = 0; i < OverrideCount; ++i) {
        overrides[TStreamId(Format("ovr_%v", i))] = NYTree::TSize(200_MB); // Σ = 40 GB vs the 250 MB pool.
    }

    auto manager = CreateManager();
    std::vector<TStreamLimitUsageStatePtr> overridden;
    for (int i = 0; i < OverrideCount; ++i) {
        auto streamId = TStreamId(Format("ovr_%v", i));
        overridden.push_back(
            manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(streamId, TStreamId("output"))).Input.at(streamId));
    }
    std::vector<TStreamLimitUsageStatePtr> plain;
    for (int i = 0; i < 4; ++i) {
        auto streamId = TStreamId(Format("plain_%v", i));
        plain.push_back(
            manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(streamId, TStreamId("output"))).Input.at(streamId));
    }

    // One override holds real in-flight; the fair-share streams are backlogged.
    overridden[0]->Update(TStreamUsage{.CumulativeByteIn = 10_MB, .CumulativeCountIn = 10});
    for (const auto& state : plain) {
        state->Update(TStreamUsage{.PendingInflatedBytes = 1_GB});
    }
    for (int i = 0; i < 10; ++i) {
        Manage(manager);
    }

    i64 plainTotal = 0;
    for (const auto& state : plain) {
        // Liveness: a backlogged stream must never sit at a zero limit.
        EXPECT_GE(state->GetLimitBytes(), static_cast<i64>(2_MB));
        plainTotal += state->GetLimitBytes();
    }
    EXPECT_LE(plainTotal, Pool);
    EXPECT_EQ(overridden[0]->GetLimitBytes(), static_cast<i64>(200_MB));
    EXPECT_EQ(overridden[OverrideCount - 1]->GetLimitBytes(), static_cast<i64>(200_MB));
}

// A per-stream override is an absolute value that bypasses everything: pool
// pressure, the job limit, the v2 floor, and headroom probing may not move it in
// either direction (v1 semantics — overridden streams are outside fair share).
TEST_F(TBufferManagerTest, OverrideIsExactAndBypassesEverything)
{
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(1_MB); // far below the overrides
    Spec_->InputBuffer->JobLimit = NYTree::TSize(10_MB);
    Spec_->InputBuffer->JobGuarantee = NYTree::TSize(5_MB);
    const i64 smallOverride = 1_MB;  // Below the guarantee, the v2 floor and headroom.
    const i64 hugeOverride = 100_MB; // above the job limit
    auto& overrides = Spec_->InputBuffer->JobOverrides[TComputationId("computation")];
    overrides[TStreamId("input")] = NYTree::TSize(smallOverride);
    overrides[TStreamId("other")] = NYTree::TSize(hugeOverride);

    auto manager = CreateManager();
    auto computationSpec = New<TComputationSpec>();
    computationSpec->InputStreamIds.insert(TStreamId("input"));
    computationSpec->InputStreamIds.insert(TStreamId("other"));
    computationSpec->InputStreamIds.insert(TStreamId("idle"));
    auto partition = New<TPartition>();
    partition->ComputationId = TComputationId("computation");
    auto jobSpec = New<TJobSpec>();
    jobSpec->ComputationSpec = computationSpec;
    jobSpec->Partition = partition;
    auto states = manager->RegisterJob(TJobId(TGuid::Create()), jobSpec);
    auto small = states.Input.at(TStreamId("input"));
    auto huge = states.Input.at(TStreamId("other"));
    auto idle = states.Input.at(TStreamId("idle"));

    // Keep the small override fully utilized (would otherwise grow headroom).
    TStreamUsage usage;
    for (int second = 0; second < 20; ++second) {
        FillAndDrain(small, usage);
        Manage(manager);
    }
    EXPECT_EQ(small->GetLimitBytes(), smallOverride);
    EXPECT_EQ(huge->GetLimitBytes(), hugeOverride);
    EXPECT_EQ(idle->GetLimitBytes(), 5_MB);

    // A live override raise within the publication threshold takes effect at once.
    auto overridden = CloneYsonStruct(Spec_);
    overridden->InputBuffer->JobOverrides[TComputationId("computation")][TStreamId("idle")] = NYTree::TSize(6_MB);
    manager->Reconfigure(overridden, /*durationSnapshot*/ nullptr);
    Manage(manager);
    EXPECT_EQ(idle->GetLimitBytes(), 6_MB);
}

// Toggling enable_v2 off and on again must not strand a stale issuance state that
// defeats the publication hysteresis and keeps an oversized limit.
TEST_F(TBufferManagerTest, StrategyToggleDoesNotStrandLimits)
{
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(1_GB);
    Spec_->InputBuffer->JobLimit = NYTree::TSize(500_MB);
    auto manager = CreateManager();
    auto state = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")))
        .Input.at(TStreamId("input"));

    TStreamUsage usage;
    auto runSeconds = [&] (int count) {
        for (int second = 0; second < count; ++second) {
            FillAndDrain(state, usage);
            Manage(manager);
        }
    };

    runSeconds(30);
    EXPECT_GT(state->GetLimitBytes(), static_cast<i64>(10_MB));

    auto v1Spec = CloneYsonStruct(Spec_);
    v1Spec->EnableV2 = false;
    manager->Reconfigure(v1Spec, nullptr);
    runSeconds(5);

    // On again with nothing pending: the fresh issuance must release the
    // reservation, not inherit whatever the v1 path left behind.
    manager->Reconfigure(CloneYsonStruct(Spec_), nullptr);
    usage.PendingInflatedBytes = 0;
    usage.CumulativeByteOut = usage.CumulativeByteIn;
    state->Update(usage);
    Manage(manager);

    EXPECT_EQ(state->GetLimitBytes(), 0);
}

// The warmup a manager produces must be the sizing v2 itself uses: feeding
// GetJobWarmup's output back through SeedJob on a fresh manager restores the
// steady-state limit on the first tick instead of ramping from the floor.
TEST_F(TBufferManagerTest, WarmupRoundTripSurvivesRestart)
{
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(2_GB);
    Spec_->InputBuffer->JobLimit = NYTree::TSize(500_MB);

    constexpr i64 EpochSeconds = 60;
    constexpr i64 RatePerSecond = 2_MB;

    auto manager = CreateManager();
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->InputDurations[TComputationId("computation")].ChainSeconds = EpochSeconds;
    manager->Reconfigure(Spec_, snapshot);
    auto jobId = TJobId(TGuid::Create());
    auto states = manager->RegisterJob(jobId, CreateJobSpec(TStreamId("input"), TStreamId("output")));
    auto state = states.Input.at(TStreamId("input"));

    // A latency-bound job: producer trickles in, consumer drains the whole buffer
    // once per epoch — the case a decaying EMA understates.
    TStreamUsage usage;
    i64 produced = 0;
    for (int second = 1; second <= 10 * EpochSeconds; ++second) {
        Now_ += TDuration::Seconds(1);
        TimeProvider_->Set(Now_);
        produced += RatePerSecond;
        usage.PendingInflatedBytes = 1_GB;
        while (state->IsUsageWithinLimits(usage) && usage.CumulativeByteIn < produced) {
            usage.CumulativeByteIn += 100'000;
            state->Update(usage);
        }
        if (second % EpochSeconds == 0) {
            usage.CumulativeByteOut = usage.CumulativeByteIn;
            state->Update(usage);
        }
        manager->ManageBuffers();
    }

    const i64 steadyLimit = state->GetLimitBytes();
    auto warmup = manager->GetJobWarmup(jobId);
    ASSERT_TRUE(warmup.InputSpeeds.contains(TStreamId("input")));
    EXPECT_EQ(warmup.EpochCycleSeconds, 0);
    // The persisted speed reflects the burst drain rate, not a decayed mean.
    EXPECT_GE(warmup.InputSpeeds.at(TStreamId("input")), 0.5 * RatePerSecond);

    auto restarted = CreateManager();
    restarted->Reconfigure(Spec_, snapshot);
    auto restartedJobId = TJobId(TGuid::Create());
    auto restartedState = restarted->RegisterJob(restartedJobId, CreateJobSpec(TStreamId("input"), TStreamId("output")))
        .Input.at(TStreamId("input"));
    restarted->SeedJob(restartedJobId, warmup);
    // The seeded speeds are visible to GetJobWarmup at once: a commit landing
    // before the first manage tick must not persist an empty warmup over the
    // converged one.
    EXPECT_TRUE(restarted->GetJobWarmup(restartedJobId).InputSpeeds.contains(TStreamId("input")));

    restartedState->Update(TStreamUsage{.PendingInflatedBytes = 1_GB});
    Manage(restarted);
    EXPECT_GE(restartedState->GetLimitBytes(), steadyLimit / 2);
}

TEST_F(TBufferManagerTest, SeededOutputKeepsLimitUntilFirstCleanWindow)
{
    Spec_->OutputBuffer->MinDuration = TDuration::Seconds(1);
    Spec_->OutputBuffer->JobGuarantee = NYTree::TSize(64_KB);
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->Streams[TStreamId("output")].ChainSeconds = 10;
    auto check = [&] (int idleTicks, i64 bytes) {
        auto manager = CreateManager();
        manager->Reconfigure(Spec_, snapshot);
        auto jobId = TJobId(TGuid::Create());
        auto output = RegisterOutput(manager, "output", jobId);

        for (int tick = 0; tick < idleTicks; ++tick) {
            Manage(manager);
        }

        TPartitionBufferWarmup warmup;
        warmup.OutputSpeeds[TStreamId("output")] = 4_MB;
        warmup.EpochCycleSeconds = 1;
        manager->SeedJob(jobId, warmup);
        Manage(manager);
        ASSERT_EQ(output->GetLimitBytes(), 8_MB);

        TStreamUsage usage{.CumulativeByteIn = bytes};
        output->Update(usage);
        usage.CumulativeByteOut = bytes;
        output->Update(usage);

        for (int second = 1; second < 10; ++second) {
            Manage(manager);
            EXPECT_EQ(output->GetLimitBytes(), 8_MB);
        }
        Manage(manager);
        EXPECT_LT(output->GetLimitBytes(), 8_MB);
    };

    check(/*idleTicks*/ 0, 0);
    check(/*idleTicks*/ 0, 4_MB);
    check(/*idleTicks*/ 11, 0);

    Spec_->OutputBuffer->MinDuration.reset();
    check(/*idleTicks*/ 0, 0);
    check(/*idleTicks*/ 11, 0);
}

TEST_F(TBufferManagerTest, DrainUnderPoolCutDoesNotRetireSeededOutputDemand)
{
    constexpr i64 Pool = 8_MB;
    Spec_->EnableOrchidDiagnostics = true;
    Spec_->OutputBuffer->MinDuration = TDuration::Seconds(1);
    Spec_->OutputBuffer->JobGuarantee = NYTree::TSize(64_KB);
    Spec_->OutputBuffer->FairSharePool = NYTree::TSize(Pool);
    Spec_->OutputBuffer->JobLimit = NYTree::TSize(Pool);
    auto manager = CreateManager();
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->Streams[TStreamId("donor")].ChainSeconds = 10;
    manager->Reconfigure(Spec_, snapshot);
    auto jobId = TJobId(TGuid::Create());
    auto donor = RegisterOutput(manager, "donor", jobId);
    TPartitionBufferWarmup warmup;
    warmup.OutputSpeeds[TStreamId("donor")] = 4_MB;
    warmup.EpochCycleSeconds = 1;
    manager->SeedJob(jobId, warmup);
    Manage(manager);
    ASSERT_EQ(donor->GetLimitBytes(), Pool);

    donor->Update({.CumulativeByteIn = Pool});
    RegisterOutput(manager, "receiver")->SetOfferedRawRate(Pool, 0);
    Manage(manager);
    ASSERT_EQ(donor->GetLimitBytes(), Pool / 2);

    donor->Update({.CumulativeByteIn = Pool, .CumulativeByteOut = Pool});
    Manage(manager);
    const auto& stream = GetOrCrash(GetOrCrash(manager->GetDiagnostics()->Jobs, jobId).OutputStreams, TStreamId("donor"));
    EXPECT_EQ(stream.ObservedPeakDrainRate, Pool);
    EXPECT_EQ(stream.OwnGrantPeakDrainRate, 0);
    EXPECT_EQ(donor->GetDemandBytes(), Pool);
    EXPECT_EQ(donor->GetLimitBytes(), Pool / 2);
}

// After a restart the announced backlog is old, so its offered rate is tiny; the
// seeded demand must keep the sizing until the max-rate estimator measures again,
// not collapse through the drain cap.
TEST_F(TBufferManagerTest, SeededLimitSurvivesStaleOfferedRate)
{
    Spec_->InputBuffer->FairSharePool = NYTree::TSize(2_GB);
    Spec_->InputBuffer->JobLimit = NYTree::TSize(500_MB);
    auto manager = CreateManager();
    auto snapshot = std::make_shared<TStreamBufferDurationSnapshot>();
    snapshot->InputDurations[TComputationId("computation")].ChainSeconds = 5;
    manager->Reconfigure(Spec_, snapshot);
    auto jobId = TJobId(TGuid::Create());
    auto state = manager->RegisterJob(jobId, CreateJobSpec(TStreamId("input"), TStreamId("output")))
        .Input.at(TStreamId("input"));

    TPartitionBufferWarmup warmup;
    warmup.InputSpeeds[TStreamId("input")] = 20e6;
    warmup.EpochCycleSeconds = 5;
    manager->SeedJob(jobId, warmup);

    state->Update(TStreamUsage{.PendingInflatedBytes = 1_GB});
    state->SetOfferedInflatedBytesPerSecond(1000); // an hour-old backlog
    Manage(manager);

    EXPECT_GE(state->GetLimitBytes(), static_cast<i64>(50_MB));
}

////////////////////////////////////////////////////////////////////////////////

INSTANTIATE_TEST_SUITE_P(
    ,
    TBufferStateTest,
    ::testing::Values(
        TBufferStateTestParam{.IsInputBuffer = true, .Name = "InputBuffer"},
        TBufferStateTestParam{.IsInputBuffer = false, .Name = "OutputBuffer"}),
    [] (const auto& info) {
        return info.param.Name;
    });

////////////////////////////////////////////////////////////////////////////////

////////////////////////////////////////////////////////////////////////////////

// Per side independently, the max among the worker's matched groups wins; a side
// no matched group overrides falls back to the base pool, and a worker outside
// the overridden groups is unaffected.
TEST(TWorkerGroupPoolOverridesTest, PerSideMaxAndFallback)
{
    auto makeSpec = [] {
        auto makeOneSide = [] (i64 pool) {
            auto side = New<TDynamicBufferStateManagerSpec::TOneSideBufferSpec>();
            side->FairSharePool = NYTree::TSize(pool);
            side->JobGuarantee = NYTree::TSize(0);
            side->JobLimit = NYTree::TSize(1_GB);
            side->MaxDuration = TDuration::Minutes(1);
            return side;
        };
        auto spec = New<TDynamicBufferStateManagerSpec>();
        spec->EnableV2 = false;
        spec->DemandWindow = TDuration::Minutes(1);
        spec->InputBuffer = makeOneSide(10_MB);
        spec->OutputBuffer = makeOneSide(10_MB);
        spec->InputBuffer->WorkerGroupFairSharePoolOverrides[TWorkerGroupId("fat")] = NYTree::TSize(100_MB);
        spec->InputBuffer->WorkerGroupFairSharePoolOverrides[TWorkerGroupId("misc")] = NYTree::TSize(50_MB);
        spec->OutputBuffer->WorkerGroupFairSharePoolOverrides[TWorkerGroupId("misc")] = NYTree::TSize(1_MB);
        return spec;
    };

    auto run = [&] (std::vector<TWorkerGroupId> groups) {
        auto timeProvider = New<TMockTimeProvider>();
        auto manager = CreateBufferStateManager(
            GetSyncInvoker(),
            New<TMockJobDirectory>(1),
            makeSpec(),
            timeProvider->GetProvider(),
            std::move(groups),
            /*enablePeriodicManagement*/ false);
        auto states = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
        auto input = states.Input.at(TStreamId("input"));
        auto output = states.Output.at(TStreamId("output"));

        TStreamUsage inputUsage;
        TStreamUsage outputUsage;
        TInstant now = TInstant::Zero();
        for (int second = 0; second < 120; ++second) {
            now += TDuration::Seconds(1);
            timeProvider->Set(now);
            inputUsage.CumulativeByteOut += 10'000'000;
            inputUsage.CumulativeCountOut += 10;
            input->Update(inputUsage);
            outputUsage.CumulativeByteOut += 10'000'000;
            outputUsage.CumulativeCountOut += 10;
            output->Update(outputUsage);
            manager->ManageBuffers();
        }
        return std::pair(input->GetLimitBytes(), output->GetLimitBytes());
    };

    auto [fatInput, fatOutput] = run({TWorkerGroupId("fat"), TWorkerGroupId("misc")});
    EXPECT_GT(fatInput, static_cast<i64>(60_MB));
    EXPECT_LE(fatInput, static_cast<i64>(100_MB));
    EXPECT_LE(fatOutput, static_cast<i64>(2_MB));

    auto [plainInput, plainOutput] = run({TWorkerGroupId("other")});
    EXPECT_LE(plainInput, static_cast<i64>(12_MB));
    EXPECT_GT(plainOutput, static_cast<i64>(5_MB));
}

// Blackbox memory-safety attacks on a realistic installation: a 5 GB pool, 3 jobs
// that may each claim the whole pool, and producers rate-limited to one 500 MB
// admission round per tick (50 connections × 10 MB batches). We assert the hard
// Σissued ≤ pool AND that Σused stays within 1.1 × pool: in-flight is not
// evictable, but the used-aware cap re-trims every round, so a stuck stream lets
// its neighbours admit at most one round (0.1 × pool here) on top of it. Messages
// are 10 MB, so the per-message inflation is negligible and Σused ≈ Σ(in - out).
TEST(TBufferMemoryAttack, RealisticInstallationStaysWithin110Percent)
{
    constexpr i64 Message = 10_MB;
    constexpr i64 Pool = 5_GB;
    constexpr i64 JobLimit = 5_GB;     // a single job may claim the whole pool
    constexpr i64 AdmitRound = 500_MB; // 50 connections × 10 MB per tick

    struct TAttackResult
    {
        i64 PeakLimit = 0;
        i64 PeakUsed = 0;
        std::vector<i64> FinalLimits;
    };

    // One manager, |jobCount| single-input jobs; |drive| fills/drains each job's
    // usage per tick, then we record Σlimit and Σused.
    auto runAttack = [&] (int jobCount, int ticks, auto&& drive) {
        auto timeProvider = New<TMockTimeProvider>();
        auto spec = CreateDefaultDynamicSpec();
        spec->EnableV2 = true;
        spec->InputBuffer->FairSharePool = NYTree::TSize(Pool);
        spec->InputBuffer->JobGuarantee = NYTree::TSize(0);
        spec->InputBuffer->JobLimit = NYTree::TSize(JobLimit);
        auto manager = CreateBufferStateManager(
            GetSyncInvoker(),
            New<TMockJobDirectory>(1),
            spec,
            timeProvider->GetProvider(),
            /*workerGroups*/ {},
            /*enablePeriodicManagement*/ false);

        std::vector<TStreamLimitUsageStatePtr> states;
        std::vector<TStreamUsage> usages(jobCount);
        for (int i = 0; i < jobCount; ++i) {
            auto s = manager->RegisterJob(TJobId(TGuid::Create()), CreateJobSpec(TStreamId("input"), TStreamId("output")));
            states.push_back(s.Input.at(TStreamId("input")));
        }

        TAttackResult result;
        TInstant now = TInstant::Zero();
        for (int tick = 0; tick < ticks; ++tick) {
            now += TDuration::Seconds(1);
            timeProvider->Set(now);
            drive(tick, states, usages);
            manager->ManageBuffers();

            i64 totalLimit = 0;
            i64 totalUsed = 0;
            for (int i = 0; i < jobCount; ++i) {
                totalLimit += states[i]->GetLimitBytes();
                totalUsed += usages[i].CumulativeByteIn - usages[i].CumulativeByteOut;
            }
            result.PeakLimit = std::max(result.PeakLimit, totalLimit);
            result.PeakUsed = std::max(result.PeakUsed, totalUsed);
        }
        for (const auto& state : states) {
            result.FinalLimits.push_back(state->GetLimitBytes());
        }
        return result;
    };

    // Admit at most one round (|AdmitRound|) of 10 MB batches this tick, bounded by
    // the current limit; optionally drain afterwards.
    auto fill = [&] (TStreamUsage& usage, const TStreamLimitUsageStatePtr& state, i64 pending, bool drain) {
        usage.PendingInflatedBytes = pending;
        i64 admitted = 0;
        while (state->IsUsageWithinLimits(usage) && admitted < AdmitRound) {
            usage.CumulativeByteIn += Message;
            ++usage.CumulativeCountIn;
            admitted += Message;
            state->Update(usage);
        }
        if (drain) {
            usage.CumulativeByteOut = usage.CumulativeByteIn;
            usage.CumulativeCountOut = usage.CumulativeCountIn;
        }
        state->Update(usage);
    };

    // Attack 1: 3 greedy jobs fill (rate-limited) and hold, racing for the pool.
    auto greedy = runAttack(3, 200, [&] (int, auto& states, auto& usages) {
        for (int i = 0; i < std::ssize(states); ++i) {
            fill(usages[i], states[i], 100_GB, /*drain*/ false);
        }
    });

    // Attack 2: job 0 fills HALF the pool and goes fully quiescent — never drains
    // AND never updates its usage slot again (a wedged job gets no pushes, offers,
    // or extractions), so only the in-flight snapshot can keep its bytes visible
    // to the pool accounting; jobs 1 and 2 then ramp against the stuck memory and
    // must both live within the remaining half.
    auto handover = runAttack(3, 400, [&] (int tick, auto& states, auto& usages) {
        if (tick < 40) {
            if (usages[0].CumulativeByteIn < Pool / 2) {
                fill(usages[0], states[0], 100_GB, /*drain*/ false);
            }
        } else {
            fill(usages[1], states[1], 100_GB, /*drain*/ false);
            fill(usages[2], states[2], 100_GB, /*drain*/ false);
        }
    });

    Cout << "=== TBufferMemoryAttack (5 GB pool) ===" << Endl;
    Cout << "  greedy:   peakLimit=" << greedy.PeakLimit << " peakUsed=" << greedy.PeakUsed << " pool=" << Pool << Endl;
    Cout << "  handover: peakLimit=" << handover.PeakLimit << " peakUsed=" << handover.PeakUsed << " pool=" << Pool << Endl;

    const i64 UsedBound = 11 * Pool / 10;
    EXPECT_LE(greedy.PeakLimit, Pool);
    EXPECT_LE(greedy.PeakUsed, UsedBound);
    EXPECT_LE(handover.PeakLimit, Pool);
    EXPECT_LE(handover.PeakUsed, UsedBound);

    // Liveness: the upper bounds alone can hold with everyone starved to zero
    // (a stalled pipeline satisfies every cap). Racing greedy jobs must all keep
    // live limits, and jobs ramping against stuck memory must make progress.
    for (auto limit : greedy.FinalLimits) {
        EXPECT_GT(limit, 0);
    }
    EXPECT_GT(handover.FinalLimits[1], 0);
    EXPECT_GT(handover.FinalLimits[2], 0);
}

} // namespace
} // namespace NYT::NFlow::NWorker
