#include <yt/yt/flow/library/cpp/partitioning/partitioning_coordinator.h>

#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/flow/library/cpp/common/persisted_state_control.h>

#include <yt/yt/flow/library/cpp/common/unittests/mock/controller.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/job_status.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/state.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/flow/library/cpp/misc/remedian_splitter.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <yt/yt/core/logging/config.h>
#include <yt/yt/core/logging/log_manager.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <util/stream/file.h>

#include <util/system/tempfile.h>

namespace NYT::NFlow::NPartitioning {
namespace {

using NYT::ToProto;

using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

class TRangeController
    : public TControllerMockBase<IComputationController>
{
public:
    struct TRangeParameters
        : public TParameters
        , public TPartitioningSpec
    {
        REGISTER_YSON_STRUCT(TRangeParameters);

        static void Register(TRegistrar)
        { }
    };

    struct TDynamicRangeParameters
        : public TDynamicParameters
        , public TDynamicPartitioningSpec
    {
        REGISTER_YSON_STRUCT(TDynamicRangeParameters);

        static void Register(TRegistrar)
        { }
    };

    TIntrusivePtr<TRangeParameters> StaticPartitioningSpec = New<TRangeParameters>();
    TIntrusivePtr<TDynamicRangeParameters> PartitioningSpec = New<TDynamicRangeParameters>();

    THashMap<TPartitionId, NYTree::IMapNodePtr> BuildDynamicPartitionSpec(const std::vector<TPartitionPtr>&) const override
    {
        return {};
    }

    TParametersPtr GetParametersBase() const override
    {
        return StaticPartitioningSpec;
    }

    TDynamicParametersPtr GetDynamicParametersBase() const override
    {
        return PartitioningSpec;
    }

    void UpdateWatermarkState(TWatermarkStatePtr) override
    { }
};

DEFINE_REFCOUNTED_TYPE(TRangeController);

class TChannelCountSinkController
    : public TControllerMockBase<ISinkController>
{
public:
    std::optional<i64> Count;

    std::optional<i64> GetReceiverChannelCount() override
    {
        return Count;
    }

    TParametersPtr GetParametersBase() const override
    {
        return nullptr;
    }

    TDynamicParametersPtr GetDynamicParametersBase() const override
    {
        return nullptr;
    }

    void UpdateWatermarkState(TWatermarkStatePtr) override
    { }
};

class TPartitioningTransactionTest
    : public ::testing::Test
{
protected:
    const TComputationId ComputationId_{"consumer"};
    const TStreamId Input_{"input"};
    TInstant Now_ = TInstant::Seconds(1'789'400'000);
    TStateManagerMockPtr Storage_ = New<TStateManagerMock>();
    TIntrusivePtr<TRangeController> Controller_ = New<TRangeController>();
    TIntrusivePtr<TChannelCountSinkController> Sink_ = New<TChannelCountSinkController>();
    TPipelineSpecPtr Spec_ = New<TPipelineSpec>();
    TFlowViewPtr FlowView_ = New<TFlowView>();
    NProfiling::TSolomonRegistryPtr Registry_ = New<NProfiling::TSolomonRegistry>();
    TPartitioningCoordinatorPtr Coordinator_;
    TJobStatusPtr Job_ = New<TJobStatus>();

    void SetUp() override
    {
        Registry_->SetWindowSize(12);
        auto spec = New<TComputationSpec>();
        spec->InputStreamIds.insert(Input_);
        spec->GroupBySchema = New<NTableClient::TTableSchema>(
            std::vector{
                NTableClient::TColumnSchema("hash", NTableClient::EValueType::Uint64)
                    .SetRequired(true)
                    .SetSortOrder(NTableClient::ESortOrder::Ascending),
            });
        Spec_->Computations[ComputationId_] = spec;
        Controller_->PartitioningSpec->MinPartitionCount = 1;
        Controller_->PartitioningSpec->MaxPartitionCount = 1;
        Controller_->PartitioningSpec->PartitionCountDoubleDelay = TDuration::Seconds(1);

        auto saved = New<TPartitioningCoordinatorState>();
        auto state = New<TComputationPartitioningState>();
        saved->Computations[ComputationId_] = state;
        Storage_->Set("/v1", ConvertToYsonString(saved));
        CreateCoordinator();

        auto control = New<TPersistedStateControl<std::string>>(New<TNullStorageHandler<std::string>>());
        FlowView_->State->AttachToControl(control);
        control->Recover();
        FlowView_->State->ExecutionSpec->PipelineSpec->TrySetValue(Spec_, TestVersionProvider());
        auto dynamicSpec = New<TDynamicPipelineSpec>();
        dynamicSpec->JobManager->Partitioning->EnableThroughputAutoscaler = true;
        FlowView_->State->ExecutionSpec->DynamicPipelineSpec->TrySetValue(dynamicSpec, TestVersionProvider());
        FlowView_->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
        auto partition = New<TPartition>();
        partition->ComputationId = ComputationId_;
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->CurrentJobId = TJobId(TGuid::Create());
        partition->LowerKey = MinKey();
        partition->UpperKey = MaxKey();
        partition->State = EPartitionState::Executing;
        FlowView_->State->StartMutation();
        FlowView_->State->ExecutionSpec->Layout->Partitions.emplace(partition->PartitionId, partition);
        auto job = New<TJob>();
        job->JobId = *partition->CurrentJobId;
        job->PartitionId = partition->PartitionId;
        FlowView_->State->ExecutionSpec->Layout->Jobs.emplace(job->JobId, job);
        FlowView_->State->CommitMutation();
        ToProto(Job_->mutable_job_id(), *partition->CurrentJobId);
        Job_->set_inited_time(Now_.MicroSeconds());
        auto node = New<TNodeTraverseData>();
        auto stream = New<TStreamTraverseData>();
        stream->InflightMetrics = New<TInflightMetrics>();
        stream->InflightMetrics->ReadyCount = 0;
        stream->InflightMetrics->OfferedCountPerSec = 10;
        stream->InflightMetrics->ProcessedCountPerSec = 10;
        node->Streams[Input_] = stream;
        ToProto(Job_->mutable_traverse(), *node);
        auto status = New<TPartitionJobStatus>();
        status->CurrentJobId = partition->CurrentJobId;
        status->CurrentJobStatus = Job_;
        FlowView_->Feedback->PartitionJobStatuses[partition->PartitionId] = status;

        for (int minute = 0; minute <= 6; ++minute) {
            Publish(200);
            Coordinator_->BeginIteration(FlowView_);
            RunPass();
            Coordinator_->Commit();
            Now_ += TDuration::Minutes(1);
        }
        ASSERT_EQ(ReadState()->ThroughputAutoscaler.ObservedPartitionCount, 1);
    }

    void CreateCoordinator()
    {
        Coordinator_.Reset();
        Coordinator_ = New<TPartitioningCoordinator>(
            THashMap<TComputationId, IComputationControllerPtr>{{ComputationId_, Controller_}},
            THashMap<TComputationId, TComputationConnectorControllers>{{ComputationId_, {.Sinks = {{"sink", Sink_}}}}},
            Spec_,
            Storage_->CreateContext(),
            THashMap<TComputationId, TYsonString>{},
            TestVersionProvider(),
            NLogging::TLogger("test"),
            NLogging::TLogger("test"),
            NProfiling::TProfiler(Registry_, "/partitioning"));
    }

    double ReadSensor(TStringBuf name, NProfiling::TTagList tags = {})
    {
        tags.emplace_back("computation_id", ComputationId_.Underlying());
        return ConvertTo<double>(BuildYsonStringFluently().Do([&] (TFluentAny fluent) {
            Registry_->ReadRecentSensorValues(Format("yt%v", name), tags, {}, fluent);
        }));
    }

    TComputationPartitioningStatePtr ReadState()
    {
        Coordinator_->Sync();
        Storage_->Sync();
        return GetOrCrash(ConvertTo<TPartitioningCoordinatorStatePtr>(Storage_->Get("/v1"))->Computations, ComputationId_);
    }

    void Publish(double capacity)
    {
        auto observation = New<TProcessingObservation>();
        observation->Sequence = Job_->processing_observation().sequence() + 1;
        observation->CapturedAt = Now_;
        observation->SpecGeneration = FlowView_->State->ExecutionSpec->GetEpoch();
        TProcessingObservationPtr previous;
        if (Job_->has_processing_observation()) {
            previous = New<TProcessingObservation>();
            FromProto(previous.Get(), Job_->processing_observation());
        }
        auto elapsed = previous ? Now_ - previous->CapturedAt : TDuration::Seconds(1);
        i64 count = static_cast<i64>(capacity * elapsed.SecondsFloat());
        observation->ProcessedCount = (previous ? previous->ProcessedCount : 0) + count;
        observation->ProcessedByteSize = observation->ProcessedCount * 10;
        observation->ProcessingTime = (previous ? previous->ProcessingTime : TDuration::Zero()) + elapsed;
        ToProto(Job_->mutable_processing_observation(), *observation);
    }

    TDynamicKeyCountPartitioningSpecPtr EnableKeyCount(i64 maxKeys = 1, i64 maxPartitions = 8)
    {
        auto dynamic = CloneYsonStruct(FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue());
        auto computation = New<TDynamicComputationSpec>();
        const auto& config = Controller_->StaticPartitioningSpec->KeyCountPartitioning;
        config->Enable = true;
        config->MaxKeysPerPartition = maxKeys;
        dynamic->Computations[ComputationId_] = computation;
        FlowView_->State->ExecutionSpec->DynamicPipelineSpec->TrySetValue(dynamic, TestVersionProvider());
        Controller_->PartitioningSpec->MaxPartitionCount = maxPartitions;
        return Controller_->PartitioningSpec->KeyCountPartitioning;
    }

    void UpdateKey(const TKey& key, TInstant time)
    {
        THashMap<TKey, TInstant> keys;
        FromProto(&keys, Job_->observed_keys());
        keys[key] = time;
        Job_->clear_observed_keys();
        ToProto(Job_->mutable_observed_keys(), keys);
    }

    void PublishKeys(int count, bool terminal = false, int first = 1)
    {
        THashMap<TKey, TInstant> keys;
        for (int key = first; key <= count; ++key) {
            keys.emplace(MakeKey(static_cast<ui64>(key)), Now_);
        }
        Job_->clear_observed_keys();
        ToProto(Job_->mutable_observed_keys(), keys);
        Job_->set_is_finished(terminal);
        ToProto(Job_->mutable_error(), terminal ? TError(EErrorCode::PartitionKeyLimitExceeded, "Key limit") : TError());
    }

    void RunPass()
    {
        FlowView_->State->CurrentTimestamp = TSystemTimestamp(Now_.Seconds());
        FlowView_->Feedback->UpdateTime = Now_;
        Job_->set_epoch(FlowView_->State->ExecutionSpec->GetEpoch());
        Job_->set_update_time(Now_.MicroSeconds());
        for (auto& [_, status] : FlowView_->Feedback->PartitionJobStatuses) {
            status->CurrentJobStatusUpdateTime = Now_;
        }
        FlowView_->State->StartMutation();
        Coordinator_->DoPartitioning(FlowView_);
        FlowView_->State->CommitMutation();
    }
};

TEST_F(TPartitioningTransactionTest, KeyCountHealthyReportsDoNotReshape)
{
    EnableKeyCount(6);
    Controller_->PartitioningSpec->DesiredPartitionCount = 8;
    PublishKeys(7);
    const auto original = FlowView_->State->ExecutionSpec->Layout->Partitions.begin()->second;
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(FlowView_->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_EQ(FlowView_->State->ExecutionSpec->Layout->Partitions.begin()->second->CurrentJobId, original->CurrentJobId);
    EXPECT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys.size(), 7u);
}

TEST_F(TPartitioningTransactionTest, KeyCountFailureUsesHistoryAndBalancedRanges)
{
    EnableKeyCount(6);
    PublishKeys(6);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    PublishKeys(7, true);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    std::vector<TKeyRange> ranges;
    for (const auto& [_, partition] : FlowView_->State->ExecutionSpec->Layout->Partitions) {
        if (partition->State == EPartitionState::Executing) {
            ranges.push_back({*partition->LowerKey, *partition->UpperKey});
        }
    }
    std::sort(ranges.begin(), ranges.end());
    EXPECT_EQ(ranges, (std::vector<TKeyRange>{{MinKey(), MakeKey(5u)}, {MakeKey(5u), MaxKey()}}));
    const auto state = ReadState()->KeyCountPartitioning;
    EXPECT_EQ(state->ObservedKeys.size(), 7u);
}

TEST_F(TPartitioningTransactionTest, KeyCountCapacityHaltsJobsAndDynamicIncreaseRecovers)
{
    EnableKeyCount(1, 1);
    PublishKeys(7, true);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    const auto& layout = FlowView_->State->ExecutionSpec->Layout;
    ASSERT_EQ(layout->Jobs.size(), 1u);
    EXPECT_TRUE(layout->Jobs.contains(NYT::FromProto<TJobId>(Job_->job_id())));
    EXPECT_TRUE(FlowView_->EphemeralState->KeyCountPartitioningBlockedComputations.contains(ComputationId_));
    EnableKeyCount(1, 8);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_FALSE(FlowView_->EphemeralState->KeyCountPartitioningBlockedComputations.contains(ComputationId_));
    int executing = 0;
    for (const auto& [_, partition] : FlowView_->State->ExecutionSpec->Layout->Partitions) {
        executing += partition->State == EPartitionState::Executing;
    }
    EXPECT_EQ(executing, 7);
}

TEST_F(TPartitioningTransactionTest, KeyCountEmptyLayoutRecoversAfterCapacityIncrease)
{
    EnableKeyCount(1, 1);
    PublishKeys(7, true);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    ASSERT_TRUE(FlowView_->EphemeralState->KeyCountPartitioningBlockedComputations.contains(ComputationId_));
    ASSERT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys.size(), 7u);

    const auto& layout = FlowView_->State->ExecutionSpec->Layout;
    std::vector<TPartitionId> ids;
    for (const auto& [id, _] : layout->Partitions) {
        ids.push_back(id);
    }
    FlowView_->State->StartMutation();
    for (const auto& id : ids) {
        layout->RemovePartition(id);
    }
    FlowView_->State->CommitMutation();
    CreateCoordinator();
    EnableKeyCount(1, 8);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();

    EXPECT_FALSE(FlowView_->EphemeralState->KeyCountPartitioningBlockedComputations.contains(ComputationId_));
    EXPECT_EQ(layout->Partitions.size(), 7u);
}

TEST_F(TPartitioningTransactionTest, KeyCountIgnoresDrainingPartitionWhenCheckingCapacity)
{
    EnableKeyCount(6, 1);
    PublishKeys(1);
    const auto& layout = FlowView_->State->ExecutionSpec->Layout;
    FlowView_->State->StartMutation();
    auto retiring = New<TPartition>();
    retiring->PartitionId = TPartitionId(TGuid::Create());
    retiring->ComputationId = ComputationId_;
    retiring->State = EPartitionState::Interrupting;
    retiring->StateTimestamp = Now_;
    retiring->LowerKey = MinKey();
    retiring->UpperKey = MaxKey();
    layout->CreatePartition(retiring);
    auto job = New<TJob>();
    job->JobId = TJobId(TGuid::Create());
    job->PartitionId = retiring->PartitionId;
    layout->CreateJob(job);
    FlowView_->State->CommitMutation();
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_FALSE(FlowView_->EphemeralState->KeyCountPartitioningBlockedComputations.contains(ComputationId_));
    EXPECT_TRUE(layout->Jobs.contains(NYT::FromProto<TJobId>(Job_->job_id())));
    EXPECT_TRUE(layout->Jobs.contains(job->JobId));
}

TEST_F(TPartitioningTransactionTest, KeyCountCapacityRecoversWhenKeysExpire)
{
    EnableKeyCount(1, 1)->KeyRetentionPeriod = TDuration::Seconds(10);
    PublishKeys(2, true);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    ASSERT_TRUE(FlowView_->EphemeralState->KeyCountPartitioningBlockedComputations.contains(ComputationId_));

    Now_ += TDuration::Seconds(11);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_FALSE(FlowView_->EphemeralState->KeyCountPartitioningBlockedComputations.contains(ComputationId_));
    EXPECT_TRUE(ReadState()->KeyCountPartitioning->ObservedKeys.empty());
}

TEST_F(TPartitioningTransactionTest, KeyCountCatalogueSurvivesRetryAndRestartDoesNotAgeDowntime)
{
    auto config = EnableKeyCount(6);
    config->KeyRetentionPeriod = TDuration::Seconds(10);
    PublishKeys(6);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    EXPECT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys.size(), 6u);
    Job_->clear_observed_keys();
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    EXPECT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys.size(), 6u);
    Coordinator_->Commit();
    PublishKeys(6);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    const auto before = ReadState()->KeyCountPartitioning->ObservedKeys;
    Now_ += TDuration::Days(2);
    CreateCoordinator();
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys, before);
}

TEST_F(TPartitioningTransactionTest, KeyCountLocalSplitRetainsHealthyNeighborIdentity)
{
    EnableKeyCount(1);
    const auto layout = FlowView_->State->ExecutionSpec->Layout;
    const auto original = layout->Partitions.begin()->second;
    FlowView_->State->StartMutation();
    auto narrowed = CloneYsonStruct(original);
    narrowed->UpperKey = MakeKey(10u);
    layout->Partitions.insert_or_assign(original->PartitionId, narrowed);
    auto neighbor = CloneYsonStruct(original);
    neighbor->PartitionId = TPartitionId(TGuid::Create());
    neighbor->CurrentJobId = TJobId(TGuid::Create());
    neighbor->LowerKey = MakeKey(10u);
    layout->Partitions.emplace(neighbor->PartitionId, neighbor);
    auto job = New<TJob>();
    job->JobId = *neighbor->CurrentJobId;
    job->PartitionId = neighbor->PartitionId;
    layout->Jobs.emplace(job->JobId, job);
    FlowView_->State->CommitMutation();
    PublishKeys(3, true);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(GetOrCrash(layout->Partitions, neighbor->PartitionId)->State, EPartitionState::Executing);
    EXPECT_EQ(GetOrCrash(layout->Partitions, neighbor->PartitionId)->CurrentJobId, neighbor->CurrentJobId);
    EXPECT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys.size(), 3u);
}

TEST_F(TPartitioningTransactionTest, KeyCountHistoryUnionUsesFiveFourFour)
{
    EnableKeyCount(6);
    PublishKeys(6);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    PublishKeys(13, true, /*first*/ 7);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    std::vector<TKeyRange> ranges;
    for (const auto& [_, partition] : FlowView_->State->ExecutionSpec->Layout->Partitions) {
        if (partition->State == EPartitionState::Executing) {
            ranges.push_back({*partition->LowerKey, *partition->UpperKey});
        }
    }
    std::sort(ranges.begin(), ranges.end());
    EXPECT_EQ(ranges, (std::vector<TKeyRange>{{MinKey(), MakeKey(6u)}, {MakeKey(6u), MakeKey(10u)}, {MakeKey(10u), MaxKey()}}));
}

TEST_F(TPartitioningTransactionTest, KeyCountPeriodicRebalanceKeepsBalancedNonemptyRanges)
{
    EnableKeyCount(6)->RebalancePeriod = TDuration::Seconds(10);
    const auto& layout = FlowView_->State->ExecutionSpec->Layout;
    const auto original = layout->Partitions.begin()->second;
    FlowView_->State->StartMutation();
    auto first = CloneYsonStruct(original);
    first->UpperKey = MakeKey(5u);
    layout->Partitions.insert_or_assign(first->PartitionId, first);
    auto second = CloneYsonStruct(original);
    second->PartitionId = TPartitionId(TGuid::Create());
    second->CurrentJobId.reset();
    second->StateTimestamp = Now_;
    second->LowerKey = MakeKey(5u);
    layout->CreatePartition(second);
    FlowView_->State->CommitMutation();
    PublishKeys(7);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    Now_ += TDuration::Seconds(11);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(layout->Partitions.size(), 2u);
    EXPECT_EQ(GetOrCrash(layout->Partitions, first->PartitionId)->CurrentJobId, original->CurrentJobId);

    PublishKeys(10);
    Now_ += TDuration::Seconds(11);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    std::vector<TKeyRange> ranges;
    for (const auto& [_, partition] : layout->Partitions) {
        if (partition->State == EPartitionState::Executing) {
            ranges.push_back({*partition->LowerKey, *partition->UpperKey});
        }
    }
    std::sort(ranges.begin(), ranges.end());
    EXPECT_EQ(ranges, (std::vector<TKeyRange>{{MinKey(), MakeKey(6u)}, {MakeKey(6u), MaxKey()}}));
    EXPECT_EQ(GetOrCrash(layout->Partitions, first->PartitionId)->State, EPartitionState::Interrupting);
    EXPECT_EQ(GetOrCrash(layout->Partitions, second->PartitionId)->State, EPartitionState::Interrupting);
}

TEST_F(TPartitioningTransactionTest, KeyCountPeriodicRebalanceCompactsEmptyRangesWithObservedKeys)
{
    EnableKeyCount()->RebalancePeriod = TDuration::Seconds(10);
    const auto& layout = FlowView_->State->ExecutionSpec->Layout;
    const auto original = layout->Partitions.begin()->second;
    FlowView_->State->StartMutation();
    auto first = CloneYsonStruct(original);
    first->UpperKey = MakeKey(1u);
    layout->Partitions.insert_or_assign(first->PartitionId, first);
    auto second = CloneYsonStruct(original);
    second->PartitionId = TPartitionId(TGuid::Create());
    second->CurrentJobId.reset();
    second->LowerKey = MakeKey(1u);
    second->StateTimestamp = Now_;
    layout->CreatePartition(second);
    FlowView_->State->CommitMutation();

    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    Now_ += TDuration::Seconds(11);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    ASSERT_EQ(layout->Partitions.size(), 2u);

    UpdateKey(MakeKey(0u), Now_);
    Now_ += TDuration::Seconds(11);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();

    std::vector<TKeyRange> ranges;
    for (const auto& [_, partition] : layout->Partitions) {
        if (partition->State == EPartitionState::Executing) {
            ranges.push_back({*partition->LowerKey, *partition->UpperKey});
        }
    }
    EXPECT_EQ(ranges, std::vector{UniversalKeyRange()});
    EXPECT_TRUE(ReadState()->KeyCountPartitioning->ObservedKeys.contains(MakeKey(0u)));
    EXPECT_EQ(GetOrCrash(layout->Partitions, first->PartitionId)->State, EPartitionState::Interrupting);
    EXPECT_EQ(GetOrCrash(layout->Partitions, second->PartitionId)->State, EPartitionState::Interrupting);
}

TEST_F(TPartitioningTransactionTest, KeyCountDisabledIgnoresObservations)
{
    PublishKeys(7);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_TRUE(ReadState()->KeyCountPartitioning->ObservedKeys.empty());
}

TEST_F(TPartitioningTransactionTest, KeyCountPeriodicRebalanceRetriesAfterAbortedIteration)
{
    EnableKeyCount(6)->RebalancePeriod = TDuration::Seconds(10);
    const auto& layout = FlowView_->State->ExecutionSpec->Layout;
    FlowView_->State->StartMutation();
    auto first = CloneYsonStruct(layout->Partitions.begin()->second);
    first->UpperKey = MakeKey(7u);
    layout->Partitions.insert_or_assign(first->PartitionId, first);
    auto second = CloneYsonStruct(first);
    second->PartitionId = TPartitionId(TGuid::Create());
    second->CurrentJobId.reset();
    second->StateTimestamp = Now_;
    second->LowerKey = MakeKey(7u);
    second->UpperKey = MaxKey();
    layout->CreatePartition(second);
    FlowView_->State->CommitMutation();
    PublishKeys(6);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();

    Now_ += TDuration::Seconds(11);
    const auto committed = FlowView_;
    FlowView_ = committed->CopyPtr();
    FlowView_->State = committed->State->Clone();
    FlowView_->Feedback->UpdateTime = Now_;
    Coordinator_->BeginIteration(committed);
    FlowView_->State->StartMutation();
    Coordinator_->DoPartitioning(FlowView_);
    EXPECT_EQ(GetOrCrash(FlowView_->State->ExecutionSpec->Layout->Partitions, first->PartitionId)->State,
        EPartitionState::Interrupting);
    FlowView_ = committed;
    ASSERT_EQ(GetOrCrash(layout->Partitions, first->PartitionId)->State, EPartitionState::Executing);

    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(GetOrCrash(layout->Partitions, first->PartitionId)->State, EPartitionState::Interrupting);
    EXPECT_EQ(GetOrCrash(layout->Partitions, second->PartitionId)->State, EPartitionState::Interrupting);
}

TEST_F(TPartitioningTransactionTest, KeyCountPeriodicRebalanceRecoversAfterLoweringPartitionLimit)
{
    EnableKeyCount(6, 3)->RebalancePeriod = TDuration::Seconds(10);
    const auto& layout = FlowView_->State->ExecutionSpec->Layout;
    FlowView_->State->StartMutation();
    auto first = CloneYsonStruct(layout->Partitions.begin()->second);
    first->UpperKey = MakeKey(2u);
    layout->Partitions.insert_or_assign(first->PartitionId, first);
    for (ui64 key = 2; key <= 3; ++key) {
        auto partition = CloneYsonStruct(first);
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->CurrentJobId.reset();
        partition->StateTimestamp = Now_;
        partition->LowerKey = MakeKey(key);
        partition->UpperKey = key == 3 ? MaxKey() : MakeKey(key + 1);
        layout->CreatePartition(partition);
    }
    FlowView_->State->CommitMutation();
    PublishKeys(3);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    Controller_->PartitioningSpec->MaxPartitionCount = 1;
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    ASSERT_TRUE(FlowView_->EphemeralState->KeyCountPartitioningBlockedComputations.contains(ComputationId_));

    Now_ += TDuration::Seconds(11);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_FALSE(FlowView_->EphemeralState->KeyCountPartitioningBlockedComputations.contains(ComputationId_));
    std::vector<TKeyRange> ranges;
    for (const auto& [_, partition] : layout->Partitions) {
        if (partition->State == EPartitionState::Executing) {
            ranges.push_back({*partition->LowerKey, *partition->UpperKey});
        }
    }
    EXPECT_EQ(ranges, std::vector{UniversalKeyRange()});
}

TEST_F(TPartitioningTransactionTest, KeyCountPauseResumeGivesExpiryGraceAndThenExpiresOldKeys)
{
    EnableKeyCount(6)->KeyRetentionPeriod = TDuration::Seconds(10);
    PublishKeys(6);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    FlowView_->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Paused, TestVersionProvider());
    PublishKeys(7);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    Now_ += TDuration::Days(1);
    FlowView_->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys.size(), 7u);
    Now_ += TDuration::Seconds(11);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_TRUE(ReadState()->KeyCountPartitioning->ObservedKeys.empty());
}

TEST_F(TPartitioningTransactionTest, KeyCountPauseAndRestartDoNotResurrectExpiredObservations)
{
    EnableKeyCount(6)->KeyRetentionPeriod = TDuration::Seconds(10);
    PublishKeys(2);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();

    Now_ += TDuration::Seconds(11);
    UpdateKey(MakeKey(2u), Now_);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    const THashMap<TKey, TInstant> expected{{MakeKey(2u), Now_}};
    ASSERT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys, expected);

    FlowView_->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Paused, TestVersionProvider());
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys, expected);

    Now_ += TDuration::Days(1);
    CreateCoordinator();
    FlowView_->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys, expected);

    UpdateKey(MakeKey(1u), Now_);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys.size(), 2u);
}

TEST_F(TPartitioningTransactionTest, KeyCountLifetimeOverflowRecreatesJobWhenOldKeysHaveExpired)
{
    EnableKeyCount(1)->KeyRetentionPeriod = TDuration::Seconds(10);
    PublishKeys(1);
    const auto original = FlowView_->State->ExecutionSpec->Layout->Partitions.begin()->second;
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    Now_ += TDuration::Seconds(11);
    PublishKeys(2, true);
    UpdateKey(MakeKey(1u), Now_ - TDuration::Seconds(11));
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    const auto& layout = FlowView_->State->ExecutionSpec->Layout;
    EXPECT_EQ(GetOrCrash(layout->Partitions, original->PartitionId)->State, EPartitionState::Interrupting);
    EXPECT_FALSE(GetOrCrash(layout->Partitions, original->PartitionId)->CurrentJobId);
    EXPECT_EQ(ReadState()->KeyCountPartitioning->ObservedKeys.size(), 1u);
}

TEST_F(TPartitioningTransactionTest, KeyCountOrdinaryFailureDoesNotRepartition)
{
    EnableKeyCount(1);
    PublishKeys(3);
    Job_->set_is_finished(true);
    ToProto(Job_->mutable_error(), TError("Ordinary failure"));
    const auto original = FlowView_->State->ExecutionSpec->Layout->Partitions.begin()->second;
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(FlowView_->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    EXPECT_EQ(GetOrCrash(FlowView_->State->ExecutionSpec->Layout->Partitions, original->PartitionId)->CurrentJobId, original->CurrentJobId);

    FlowView_->State->StartMutation();
    FlowView_->State->ExecutionSpec->Layout->RemoveJob(NYT::FromProto<TJobId>(Job_->job_id()), EJobFinishReason::Failed);
    FlowView_->State->CommitMutation();
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    EXPECT_EQ(FlowView_->State->ExecutionSpec->Layout->Partitions.size(), 1u);
    const auto& partition = GetOrCrash(FlowView_->State->ExecutionSpec->Layout->Partitions, original->PartitionId);
    EXPECT_EQ(partition->State, EPartitionState::Executing);
    EXPECT_EQ(partition->LowerKey, MinKey());
    EXPECT_EQ(partition->UpperKey, MaxKey());
}

class TResourceBalancingPartitioningTest
    : public TPartitioningTransactionTest
    , public ::testing::WithParamInterface<bool>
{
protected:
    void SetUp() override
    {
        TPartitioningTransactionTest::SetUp();
        auto jobManager = FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()->JobManager;
        jobManager->BalancerType = EJobBalancerType::ResourceQueue;
        jobManager->Partitioning->EnableThroughputAutoscaler = GetParam();
        auto& spec = Controller_->PartitioningSpec;
        spec->MaxPartitionCount = 256;
        spec->PartitionCountDoubleDelay = TDuration::Zero();
        spec->PartitionCountHalfDelay = TDuration::Zero();
        spec->DesiredAveragePartitionCpuLoad = 0;
        spec->DesiredAveragePartitionMemoryUsed = 0;
        spec->DesiredAveragePartitionMessagesPerSecond = 0;
        spec->DesiredAveragePartitionBytesPerSecond = 0;
        spec->DesiredAveragePartitionTimerCount = 0;
        auto worker = New<TWorker>();
        FlowView_->State->Workers.emplace("worker", worker);
        FlowView_->State->StartMutation();
        auto job = CloneYsonStruct(FlowView_->State->ExecutionSpec->Layout->Jobs.begin()->second);
        job->WorkerAddress = "worker";
        job->WorkerIncarnationId = worker->IncarnationId;
        FlowView_->State->ExecutionSpec->Layout->UpdateJob(job);
        FlowView_->State->CommitMutation();
    }

    int RunAndCountPartitions()
    {
        Now_ += TDuration::Hours(1);
        Coordinator_->BeginIteration(FlowView_);
        RunPass();
        Coordinator_->Commit();
        int count = 0;
        for (const auto& [_, partition] : FlowView_->State->ExecutionSpec->Layout->Partitions) {
            count += partition->State == EPartitionState::Executing;
        }

        return count;
    }
};

TEST_P(TResourceBalancingPartitioningTest, DefaultProposal)
{
    EXPECT_EQ(RunAndCountPartitions(), 20);
}

TEST_P(TResourceBalancingPartitioningTest, MultipleOccupiedWorkers)
{
    const auto& layout = FlowView_->State->ExecutionSpec->Layout;
    auto first = CloneYsonStruct(layout->Partitions.begin()->second);
    auto second = CloneYsonStruct(first);
    first->UpperKey = MakeKey(ui64(1) << 63);
    second->LowerKey = first->UpperKey;
    second->PartitionId = TPartitionId(TGuid::Create());
    second->CurrentJobId.reset();
    second->StateTimestamp = Now_;
    auto worker = New<TWorker>();
    FlowView_->State->Workers.emplace("second-worker", worker);
    auto job = New<TJob>();
    job->JobId = TJobId(TGuid::Create());
    job->PartitionId = second->PartitionId;
    job->WorkerAddress = "second-worker";
    job->WorkerIncarnationId = worker->IncarnationId;
    FlowView_->State->StartMutation();
    layout->Partitions.insert_or_assign(first->PartitionId, first);
    layout->CreatePartition(second);
    layout->CreateJob(job);
    FlowView_->State->CommitMutation();
    auto status = New<TPartitionJobStatus>();
    status->CurrentJobId = job->JobId;
    status->CurrentJobStatus = CloneYsonStruct(Job_);
    ToProto(status->CurrentJobStatus->mutable_job_id(), job->JobId);
    FlowView_->Feedback->PartitionJobStatuses[second->PartitionId] = status;

    EXPECT_EQ(RunAndCountPartitions(), 40);
}

TEST_P(TResourceBalancingPartitioningTest, ConfiguredProposal)
{
    Controller_->PartitioningSpec->ResourceBalancingPartitionsPerWorker = 32;
    EXPECT_EQ(RunAndCountPartitions(), 32);
}

TEST_P(TResourceBalancingPartitioningTest, DisabledCriterion)
{
    Controller_->PartitioningSpec->ResourceBalancingPartitionsPerWorker = 0;
    EXPECT_EQ(RunAndCountPartitions(), 1);
}

TEST_P(TResourceBalancingPartitioningTest, LargerResourceProposalWins)
{
    Controller_->PartitioningSpec->DesiredAveragePartitionCpuLoad = 0.01;
    Job_->mutable_performance_metrics()->set_cpu_usage_10m(1);
    EXPECT_EQ(RunAndCountPartitions(), 100);
}

TEST_P(TResourceBalancingPartitioningTest, MaximumCount)
{
    Controller_->PartitioningSpec->MaxPartitionCount = 4;
    EXPECT_EQ(RunAndCountPartitions(), 4);
}

TEST_P(TResourceBalancingPartitioningTest, ExplicitCount)
{
    Controller_->PartitioningSpec->DesiredPartitionCount = 3;
    EXPECT_EQ(RunAndCountPartitions(), 3);
}

TEST_P(TResourceBalancingPartitioningTest, MissingWorker)
{
    FlowView_->State->Workers.clear();
    EXPECT_EQ(RunAndCountPartitions(), 1);
}

TEST_P(TResourceBalancingPartitioningTest, GroupOverrideEnablesCriterion)
{
    auto jobManager = FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()->JobManager;
    jobManager->BalancerType = EJobBalancerType::Greedy;
    auto group = New<TDynamicJobManagerGroupSpec>();
    group->BalancerType = EJobBalancerType::ResourceQueue;
    jobManager->WorkerGroupOverride[GetOrCrash(Spec_->Computations, ComputationId_)->WorkerGroup] = group;
    EXPECT_EQ(RunAndCountPartitions(), 20);
}

TEST_P(TResourceBalancingPartitioningTest, GroupOverrideDisablesCriterion)
{
    auto jobManager = FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()->JobManager;
    auto group = New<TDynamicJobManagerGroupSpec>();
    group->BalancerType = EJobBalancerType::CpuAware;
    jobManager->WorkerGroupOverride[GetOrCrash(Spec_->Computations, ComputationId_)->WorkerGroup] = group;
    EXPECT_EQ(RunAndCountPartitions(), 1);
}

TEST_P(TResourceBalancingPartitioningTest, PreservesGrowthDelay)
{
    Controller_->PartitioningSpec->PartitionCountDoubleDelay = TDuration::Days(1);
    EXPECT_EQ(RunAndCountPartitions(), 1);
}

INSTANTIATE_TEST_SUITE_P(BothAutoscalers, TResourceBalancingPartitioningTest, ::testing::Bool());

TEST(TResourceBalancingSpecTest, RejectsNegativeMultiplier)
{
    EXPECT_THROW(
        ConvertTo<TDynamicPartitioningSpecPtr>(TYsonStringBuf("{resource_balancing_partitions_per_worker=-1;}")),
        std::exception);
    EXPECT_EQ(
        ConvertTo<TDynamicPartitioningSpecPtr>(TYsonStringBuf("{resource_balancing_partitions_per_worker=0;}"))
            ->ResourceBalancingPartitionsPerWorker,
        0);
}

class TPivotRebalanceTest
    : public TPartitioningTransactionTest
{
protected:
    void SetUp() override
    {
        TPartitioningTransactionTest::SetUp();
        const auto& computationSpec = GetOrCrash(Spec_->Computations, ComputationId_);
        computationSpec->ExperimentalEnableNonUintKey = true;
        computationSpec->PivotFinder.emplace().PartCount = 2;
        FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()
            ->JobManager->Partitioning->EnableThroughputAutoscaler = false;
        auto& spec = Controller_->PartitioningSpec;
        spec->DesiredPartitionCount = 2;
        spec->MaxPartitionCount = 16;
        spec->PartitionCountDoubleDelay = TDuration::Zero();
        spec->PartitionCountHalfDelay = TDuration::Zero();
        SetPivots(Job_, {MakeKey(ui64(50))});
        RunIteration();
        ASSERT_EQ(GetPartitions().size(), 2u);
        ASSERT_EQ(GetBoundary(), MakeKey(ui64(50)));
    }

    void EnableResourceBalancing(int partitionsPerWorker)
    {
        FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()->JobManager->BalancerType = EJobBalancerType::ResourceQueue;
        auto& spec = Controller_->PartitioningSpec;
        spec->DesiredPartitionCount.reset();
        spec->ResourceBalancingPartitionsPerWorker = partitionsPerWorker;
        auto worker = New<TWorker>();
        FlowView_->State->Workers.emplace("worker", worker);
        FlowView_->State->StartMutation();
        for (const auto& partition : GetPartitions()) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->PartitionId = partition->PartitionId;
            job->WorkerAddress = "worker";
            job->WorkerIncarnationId = worker->IncarnationId;
            FlowView_->State->ExecutionSpec->Layout->CreateJob(job);
        }
        FlowView_->State->CommitMutation();
    }

    std::vector<TPartitionPtr> GetPartitions() const
    {
        std::vector<TPartitionPtr> result;
        for (const auto& [_, partition] : FlowView_->State->ExecutionSpec->Layout->Partitions) {
            if (partition->State == EPartitionState::Executing) {
                result.push_back(partition);
            }
        }
        std::ranges::sort(result, /*comp*/ {}, [] (const auto& partition) {
            return *partition->LowerKey;
        });
        return result;
    }

    TKey GetBoundary() const
    {
        return *GetPartitions().front()->UpperKey;
    }

    void SetFeedback(double lowCpu, double highCpu, ui64 lowPivot, ui64 highPivot)
    {
        const auto partitions = GetPartitions();
        ASSERT_EQ(partitions.size(), 2u);
        for (int index = 0; index < 2; ++index) {
            auto status = New<TPartitionJobStatus>();
            auto job = New<TJobStatus>();
            job->mutable_performance_metrics()->set_cpu_usage_10m(index == 0 ? lowCpu : highCpu);
            job->mutable_performance_metrics()->set_memory_usage_10m(0);
            job->mutable_input_metrics()->mutable_global()->set_messages_per_second(index == 0 ? 100 : 0.01);
            SetPivots(job, {MakeKey(index == 0 ? lowPivot : highPivot)});
            status->CurrentJobStatus = job;
            FlowView_->Feedback->PartitionJobStatuses[partitions[index]->PartitionId] = status;
        }
    }

    TJobStatusPtr GetFeedback(int index)
    {
        return GetOrCrash(FlowView_->Feedback->PartitionJobStatuses, GetPartitions()[index]->PartitionId)->CurrentJobStatus;
    }

    void RunIteration(TDuration elapsed = TDuration::Hours(1))
    {
        Now_ += elapsed;
        Coordinator_->BeginIteration(FlowView_);
        RunPass();
        Coordinator_->Commit();
    }
};

TEST_F(TPivotRebalanceTest, ResourceBalancingGrowthUsesRates)
{
    EnableResourceBalancing(/*partitionsPerWorker*/ 3);
    SetFeedback(/*lowCpu*/ 0.01, /*highCpu*/ 0.09, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration();
    const auto partitions = GetPartitions();
    ASSERT_EQ(partitions.size(), 3u);
    EXPECT_EQ(*partitions[0]->UpperKey, MakeKey(ui64(25)));
    EXPECT_EQ(*partitions[1]->UpperKey, MakeKey(ui64(50)));
}

TEST_F(TPivotRebalanceTest, ResourceBalancingKeepsDownscaleReserve)
{
    EnableResourceBalancing(/*partitionsPerWorker*/ 1);
    SetFeedback(/*lowCpu*/ 0, /*highCpu*/ 0, /*lowPivot*/ 25, /*highPivot*/ 75);
    GetFeedback(0)->mutable_input_metrics()->mutable_global()->set_messages_per_second(1);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->set_messages_per_second(1);
    RunIteration();
    EXPECT_EQ(GetPartitions().size(), 2u);
}

TEST_F(TPivotRebalanceTest, MovesBoundaryRepeatedlyWithFixedCount)
{
    SetFeedback(/*lowCpu*/ 0.09, /*highCpu*/ 0.01, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration();
    EXPECT_EQ(GetPartitions().size(), 2u);
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));
    SetFeedback(/*lowCpu*/ 0.01, /*highCpu*/ 0.09, /*lowPivot*/ 12, /*highPivot*/ 60);
    RunIteration();
    EXPECT_EQ(GetPartitions().size(), 2u);
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(60)));
}

TEST_F(TPivotRebalanceTest, MovesBoundaryWithThroughputAutoscalerAndFixedCount)
{
    FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()
        ->JobManager->Partitioning->EnableThroughputAutoscaler = true;
    SetFeedback(/*lowCpu*/ 0.01, /*highCpu*/ 0.09, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration();
    EXPECT_EQ(GetPartitions().size(), 2u);
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));
    SetFeedback(/*lowCpu*/ 0.09, /*highCpu*/ 0.01, /*lowPivot*/ 12, /*highPivot*/ 60);
    GetFeedback(0)->mutable_input_metrics()->mutable_global()->set_messages_per_second(0.01);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->set_messages_per_second(100);
    RunIteration();
    EXPECT_EQ(GetPartitions().size(), 2u);
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(60)));
}

TEST_F(TPivotRebalanceTest, ThroughputUniformRatesDoNotFollowCpuSkew)
{
    FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()
        ->JobManager->Partitioning->EnableThroughputAutoscaler = true;
    for (double rate : {100.0, 0.0}) {
        SetFeedback(/*lowCpu*/ 0.09, /*highCpu*/ 0.01, /*lowPivot*/ 25, /*highPivot*/ 75);
        GetFeedback(0)->mutable_input_metrics()->mutable_global()->set_messages_per_second(rate);
        GetFeedback(1)->mutable_input_metrics()->mutable_global()->set_messages_per_second(rate);
        const auto before = GetPartitions();
        RunIteration();
        EXPECT_EQ(GetPartitions(), before);
    }
}

TEST_F(TPivotRebalanceTest, ThroughputUsesRatesWithoutResourceCriteria)
{
    FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()
        ->JobManager->Partitioning->EnableThroughputAutoscaler = true;
    auto& spec = Controller_->PartitioningSpec;
    spec->DesiredAveragePartitionCpuLoad = 0;
    spec->DesiredAveragePartitionMemoryUsed = 0;
    spec->DesiredAveragePartitionTimerCount = 0;
    spec->DesiredAveragePartitionMessagesPerSecond = 1;
    spec->DesiredAveragePartitionBytesPerSecond = 1;
    SetFeedback(/*lowCpu*/ 0.01, /*highCpu*/ 0.09, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration();
    ASSERT_EQ(GetPartitions().size(), 2u);
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));

    spec->DesiredPartitionCount.reset();
    SetFeedback(/*lowCpu*/ 0.09, /*highCpu*/ 0.01, /*lowPivot*/ 12, /*highPivot*/ 60);
    GetFeedback(0)->mutable_input_metrics()->mutable_global()->set_messages_per_second(0.01);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->set_messages_per_second(100);
    RunIteration();
    EXPECT_EQ(GetPartitions().size(), 2u);
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(60)));
}

TEST_F(TPivotRebalanceTest, ThroughputGrowthUsesRates)
{
    FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()
        ->JobManager->Partitioning->EnableThroughputAutoscaler = true;
    Controller_->PartitioningSpec->DesiredPartitionCount = 3;
    SetFeedback(/*lowCpu*/ 0.01, /*highCpu*/ 0.09, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration();
    const auto partitions = GetPartitions();
    ASSERT_EQ(partitions.size(), 3u);
    EXPECT_EQ(*partitions[0]->UpperKey, MakeKey(ui64(25)));
    EXPECT_EQ(*partitions[1]->UpperKey, MakeKey(ui64(50)));
}

TEST_F(TPivotRebalanceTest, ReservesSubrangesForRemainingPartitions)
{
    Controller_->PartitioningSpec->DesiredPartitionCount = 3;
    SetFeedback(/*lowCpu*/ 0.09, /*highCpu*/ 0.01, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration();
    auto partitions = GetPartitions();
    ASSERT_EQ(partitions.size(), 3u);
    ASSERT_EQ(*partitions[0]->UpperKey, MakeKey(ui64(25)));
    ASSERT_EQ(*partitions[1]->UpperKey, MakeKey(ui64(50)));

    const std::vector<ui64> pivots = {12, 37, 75};
    for (int index = 0; index < 3; ++index) {
        auto status = New<TPartitionJobStatus>();
        auto job = New<TJobStatus>();
        job->mutable_performance_metrics()->set_cpu_usage_10m(index == 2 ? 1.0 : 1.0 / 64);
        job->mutable_performance_metrics()->set_memory_usage_10m(0);
        job->mutable_input_metrics()->mutable_global()->set_messages_per_second(100);
        SetPivots(job, {MakeKey(pivots[index])});
        status->CurrentJobStatus = job;
        FlowView_->Feedback->PartitionJobStatuses[partitions[index]->PartitionId] = status;
    }

    RunIteration();
    partitions = GetPartitions();
    ASSERT_EQ(partitions.size(), 3u);
    EXPECT_EQ(*partitions[0]->UpperKey, MakeKey(ui64(50)));
    EXPECT_EQ(*partitions[1]->UpperKey, MakeKey(ui64(75)));
}

TEST_F(TPivotRebalanceTest, ColdPartitionDoesNotRequirePivots)
{
    SetFeedback(/*lowCpu*/ 0.875, /*highCpu*/ 0.125, /*lowPivot*/ 25, /*highPivot*/ 75);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->clear_pivots();
    RunIteration();
    EXPECT_EQ(GetPartitions().size(), 2u);
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));
}

TEST_F(TPivotRebalanceTest, ColdPartitionDoesNotRequirePivotsWithThroughputAutoscaler)
{
    FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()
        ->JobManager->Partitioning->EnableThroughputAutoscaler = true;
    SetFeedback(/*lowCpu*/ 0.875, /*highCpu*/ 0.125, /*lowPivot*/ 25, /*highPivot*/ 75);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->clear_pivots();
    RunIteration();
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));
}

TEST_F(TPivotRebalanceTest, HotPartitionStillRequiresPivots)
{
    SetFeedback(/*lowCpu*/ 0.125, /*highCpu*/ 0.875, /*lowPivot*/ 25, /*highPivot*/ 75);
    GetFeedback(0)->mutable_input_metrics()->mutable_global()->clear_pivots();
    auto before = GetPartitions();
    RunIteration();
    EXPECT_EQ(GetPartitions(), before);
}

TEST_F(TPivotRebalanceTest, RequiresPivotsAtHalfTheCurrentAverage)
{
    SetFeedback(/*lowCpu*/ 0.875, /*highCpu*/ 0.125, /*lowPivot*/ 25, /*highPivot*/ 75);
    GetFeedback(0)->mutable_input_metrics()->mutable_global()->set_messages_per_second(75);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->set_messages_per_second(25);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->clear_pivots();
    auto before = GetPartitions();
    RunIteration();
    EXPECT_EQ(GetPartitions(), before);
}

TEST_F(TPivotRebalanceTest, MissingStatusDoesNotCountAsCold)
{
    Controller_->PartitioningSpec->DesiredPartitionCount = 3;
    SetFeedback(/*lowCpu*/ 0.875, /*highCpu*/ 0.125, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration();
    const auto before = GetPartitions();
    ASSERT_EQ(before.size(), 3u);
    FlowView_->Feedback->PartitionJobStatuses.clear();
    for (int index = 0; index < 2; ++index) {
        auto status = New<TPartitionJobStatus>();
        auto job = New<TJobStatus>();
        job->mutable_performance_metrics()->set_cpu_usage_10m(index == 0 ? 0.875 : 0.125);
        job->mutable_performance_metrics()->set_memory_usage_10m(0);
        job->mutable_input_metrics()->mutable_global()->set_messages_per_second(100);
        SetPivots(job, {MakeKey(ui64(index == 0 ? 12 : 40))});
        status->CurrentJobStatus = job;
        FlowView_->Feedback->PartitionJobStatuses[before[index]->PartitionId] = status;
    }
    RunIteration();
    EXPECT_EQ(GetPartitions(), before);
}

TEST_F(TPivotRebalanceTest, MissingInputMetricsDoesNotCountAsCold)
{
    SetFeedback(/*lowCpu*/ 0.875, /*highCpu*/ 0.125, /*lowPivot*/ 25, /*highPivot*/ 75);
    auto before = GetPartitions();
    GetFeedback(1)->clear_input_metrics();
    RunIteration();
    EXPECT_EQ(GetPartitions(), before);
}

TEST_F(TPivotRebalanceTest, ZeroFlowDoesNotRequirePivotsDespiteResidualCpu)
{
    SetFeedback(/*lowCpu*/ 0.7, /*highCpu*/ 0.3, /*lowPivot*/ 25, /*highPivot*/ 75);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->set_messages_per_second(0);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->clear_pivots();
    RunIteration();
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));
}

TEST_F(TPivotRebalanceTest, PivotThresholdUsesCurrentCountDuringGrowth)
{
    Controller_->PartitioningSpec->DesiredPartitionCount = 4;
    SetFeedback(/*lowCpu*/ 0.875, /*highCpu*/ 0.125, /*lowPivot*/ 25, /*highPivot*/ 75);
    SetPivots(GetFeedback(0), {MakeKey(ui64(10)), MakeKey(ui64(20)), MakeKey(ui64(30))});
    GetFeedback(0)->mutable_input_metrics()->mutable_global()->set_messages_per_second(87.5);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->set_messages_per_second(12.5);
    GetFeedback(1)->mutable_input_metrics()->mutable_global()->clear_pivots();
    RunIteration();
    auto partitions = GetPartitions();
    ASSERT_EQ(partitions.size(), 4u);
    EXPECT_EQ(*partitions[0]->UpperKey, MakeKey(ui64(10)));
    EXPECT_EQ(*partitions[1]->UpperKey, MakeKey(ui64(20)));
    EXPECT_EQ(*partitions[2]->UpperKey, MakeKey(ui64(30)));
}

TEST_F(TPivotRebalanceTest, RemedianPivotsProduceContiguousPartitions)
{
    TRemedianSplitter<ui64> splitter(/*partCount*/ 8, /*desiredWindowSize*/ 408);
    for (int batch = 0; batch < 17; ++batch) {
        for (int index = 0; index < 24; ++index) {
            splitter.Push(ui64(10 + (index < 4 ? batch - 2 * (batch % 2) : batch)));
        }
    }

    ASSERT_TRUE(splitter.IsResultReady());

    Controller_->PartitioningSpec->DesiredPartitionCount = 8;
    SetFeedback(/*lowCpu*/ 0.9, /*highCpu*/ 0.1, /*lowPivot*/ 25, /*highPivot*/ 75);
    auto* metrics = GetFeedback(0)->mutable_input_metrics()->mutable_global();
    metrics->clear_pivots();

    for (ui64 pivot : splitter.Result()) {
        ToProto(metrics->add_pivots(), MakeKey(pivot).Underlying());
    }

    RunIteration();
    auto partitions = GetPartitions();
    ASSERT_EQ(partitions.size(), 8u);

    for (int index = 1; index < std::ssize(partitions); ++index) {
        EXPECT_EQ(*partitions[index - 1]->UpperKey, *partitions[index]->LowerKey);
    }
}

TEST_F(TPivotRebalanceTest, RepeatedPivotsDoNotCreateEmptyPartitions)
{
    Controller_->PartitioningSpec->DesiredPartitionCount = 4;
    SetFeedback(/*lowCpu*/ 0.9, /*highCpu*/ 0.1, /*lowPivot*/ 25, /*highPivot*/ 75);
    SetPivots(GetFeedback(0), {MakeKey(ui64(25)), MakeKey(ui64(25)), MakeKey(ui64(25))});
    RunIteration();
    auto partitions = GetPartitions();
    ASSERT_EQ(partitions.size(), 4u);
    EXPECT_EQ(*partitions[0]->UpperKey, MakeKey(ui64(25)));
    EXPECT_EQ(*partitions[1]->UpperKey, MakeKey(ui64(50)));
    EXPECT_EQ(*partitions[2]->UpperKey, MakeKey(ui64(75)));
    for (const auto& partition : partitions) {
        EXPECT_LT(*partition->LowerKey, *partition->UpperKey);
    }
}

TEST_F(TPivotRebalanceTest, ChoosesCurrentBottleneckDespiteOldMemoryPeak)
{
    Controller_->PartitioningSpec->DesiredAveragePartitionMemoryUsed = 1;
    Controller_->PartitioningSpec->PartitionCountHalfDelay = TDuration::Hours(100);
    SetFeedback(/*lowCpu*/ 0.01, /*highCpu*/ 0.01, /*lowPivot*/ 25, /*highPivot*/ 75);
    GetFeedback(0)->mutable_performance_metrics()->set_memory_usage_10m(10);
    GetFeedback(1)->mutable_performance_metrics()->set_memory_usage_10m(10);
    RunIteration();
    ASSERT_EQ(GetBoundary(), MakeKey(ui64(50)));
    SetFeedback(/*lowCpu*/ 0.09, /*highCpu*/ 0.01, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration();
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));
}

TEST_F(TPivotRebalanceTest, SevereSkewRebalancesSooner)
{
    Controller_->PartitioningSpec->PartitionCountDoubleDelay = TDuration::Minutes(20);
    SetFeedback(/*lowCpu*/ 0.09, /*highCpu*/ 0.01, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration(TDuration::Minutes(5));
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(50)));
    RunIteration(TDuration::Minutes(8));
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));
}

TEST_F(TPivotRebalanceTest, MildSkewWaitsLonger)
{
    Controller_->PartitioningSpec->PartitionCountDoubleDelay = TDuration::Minutes(20);
    SetFeedback(/*lowCpu*/ 0.07, /*highCpu*/ 0.03, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration(TDuration::Minutes(13));
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(50)));
    RunIteration(TDuration::Minutes(2));
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));
}

TEST_F(TPivotRebalanceTest, RebalancesWhileCountChangeIsCoolingDown)
{
    auto& spec = Controller_->PartitioningSpec;
    spec->DesiredPartitionCount.reset();
    spec->PartitionCountDoubleDelay = TDuration::Hours(2);
    spec->DesiredAveragePartitionCpuLoad = 0.1 / 3;
    SetFeedback(/*lowCpu*/ 0.09, /*highCpu*/ 0.01, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration(TDuration::Minutes(90));
    EXPECT_EQ(GetPartitions().size(), 2u);
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));
}

TEST_F(TPivotRebalanceTest, RepeatedRebalancesDoNotPostponeCountGrowth)
{
    auto& spec = Controller_->PartitioningSpec;
    spec->DesiredPartitionCount.reset();
    spec->PartitionCountDoubleDelay = TDuration::Hours(2);
    spec->DesiredAveragePartitionCpuLoad = 0.1 / 3;
    SetFeedback(/*lowCpu*/ 0.09, /*highCpu*/ 0.01, /*lowPivot*/ 25, /*highPivot*/ 75);
    RunIteration(TDuration::Minutes(90));
    ASSERT_EQ(GetPartitions().size(), 2u);
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(25)));
    SetFeedback(/*lowCpu*/ 0.01, /*highCpu*/ 0.09, /*lowPivot*/ 12, /*highPivot*/ 60);
    RunIteration(TDuration::Minutes(90));
    ASSERT_EQ(GetPartitions().size(), 2u);
    EXPECT_EQ(GetBoundary(), MakeKey(ui64(60)));
    SetFeedback(/*lowCpu*/ 0.09, /*highCpu*/ 0.01, /*lowPivot*/ 30, /*highPivot*/ 80);
    RunIteration(TDuration::Minutes(90));
    EXPECT_EQ(GetPartitions().size(), 3u);
}

TEST_F(TPartitioningTransactionTest, RebalancesNonUintRangesWhenGrowthLacksPivots)
{
    const auto& computationSpec = GetOrCrash(Spec_->Computations, ComputationId_);
    computationSpec->ExperimentalEnableNonUintKey = true;
    computationSpec->GroupBySchema = New<NTableClient::TTableSchema>(
        std::vector{
            NTableClient::TColumnSchema("key", NTableClient::EValueType::String)
                .SetRequired(true)
                .SetSortOrder(NTableClient::ESortOrder::Ascending),
        });
    FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()
        ->JobManager->Partitioning->EnableThroughputAutoscaler = false;
    Controller_->PartitioningSpec->DesiredPartitionCount = 2;
    Controller_->PartitioningSpec->MaxPartitionCount = 16;
    Controller_->PartitioningSpec->PartitionCountDoubleDelay = TDuration::Zero();
    SetPivots(Job_, {MakeKey(TStringBuf("m"))});
    auto runIteration = [&] {
        Now_ += TDuration::Hours(1);
        Coordinator_->BeginIteration(FlowView_);
        RunPass();
        Coordinator_->Commit();
    };
    auto getPartitions = [&] {
        std::vector<TPartitionPtr> partitions;
        for (const auto& [_, partition] : FlowView_->State->ExecutionSpec->Layout->Partitions) {
            if (partition->State == EPartitionState::Executing) {
                partitions.push_back(partition);
            }
        }
        std::ranges::sort(partitions, /*comp*/ {}, [] (const auto& partition) {
            return *partition->LowerKey;
        });
        return partitions;
    };
    runIteration();
    auto before = getPartitions();
    ASSERT_EQ(before.size(), 2u);
    ASSERT_EQ(*before[0]->UpperKey, MakeKey(TStringBuf("m")));
    Controller_->PartitioningSpec->DesiredPartitionCount = 5;
    for (int index = 0; index < 2; ++index) {
        auto status = New<TPartitionJobStatus>();
        auto job = New<TJobStatus>();
        job->mutable_performance_metrics()->set_cpu_usage_10m(index == 0 ? 0.9 : 0.1);
        job->mutable_performance_metrics()->set_memory_usage_10m(0);
        job->mutable_input_metrics()->mutable_global()->set_messages_per_second(100);
        SetPivots(job, {MakeKey(TStringBuf(index == 0 ? "g" : "t"))});
        status->CurrentJobStatus = job;
        FlowView_->Feedback->PartitionJobStatuses[before[index]->PartitionId] = status;
    }
    runIteration();
    auto after = getPartitions();
    ASSERT_EQ(after.size(), 2u);
    EXPECT_EQ(*after[0]->UpperKey, MakeKey(TStringBuf("g")));
}

TEST_F(TPartitioningTransactionTest, CommittedDemandPeakSurvivesCoordinatorRestart)
{
    const auto saved = ReadState();
    ASSERT_TRUE(saved->ThroughputDemandHistory);
    Coordinator_.Reset();
    CreateCoordinator();
    GetOrCreateJobStream(Job_->mutable_traverse()->mutable_streams(), Input_.Underlying()).mutable_inflight_metrics()->set_offered_count_per_sec(1);
    Now_ += TDuration::Days(1);
    for (int minute = 0; minute <= 6; ++minute) {
        Publish(200);
        Coordinator_->BeginIteration(FlowView_);
        RunPass();
        Coordinator_->Commit();
        Now_ += TDuration::Minutes(1);
    }
    Registry_->Collect();
    EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/throughput/peak_steady_demand"), 10);
}

TEST_F(TPartitioningTransactionTest, MetricsSurvivePassesAndRetainDecisionCounts)
{
    Job_->mutable_performance_metrics();
    Job_->mutable_performance_metrics()->set_cpu_usage_10m(0.2);
    Controller_->PartitioningSpec->DesiredAveragePartitionCpuLoad = 0.1;
    for (int pass = 1; pass <= 2; ++pass) {
        Publish(200);
        Coordinator_->BeginIteration(FlowView_);
        RunPass();
        Coordinator_->Commit();
        Registry_->Collect();
        EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/throughput/capacity"), 200);
        EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/throughput/capacity_known"), 1);
        EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/criterion_average", {{"criterion", "cpu"}}), 0.2);
        EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/criterion_proposed_partition_count", {{"criterion", "cpu"}}), 2);
        EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/proposed_partition_count"), 1);
        EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/decision_count", {{"criterion", "cpu"}}), pass);
        Now_ += TDuration::Minutes(1);
    }
    auto config = FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()->JobManager->Partitioning;
    config->EnableThroughputAutoscaler = false;
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    Registry_->Collect();
    EXPECT_THROW(ReadSensor("/partitioning/throughput/capacity"), std::exception);
    EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/decision_count", {{"criterion", "cpu"}}), 3);
}

TEST_F(TPartitioningTransactionTest, ManualPartitionCountRemovesThroughputTelemetry)
{
    Publish(200);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    Registry_->Collect();
    EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/throughput/capacity_known"), 1);

    Controller_->PartitioningSpec->DesiredPartitionCount = 1;
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    Registry_->Collect();
    EXPECT_THROW(ReadSensor("/partitioning/throughput/capacity"), std::exception);
    EXPECT_THROW(ReadSensor("/partitioning/throughput/capacity_known"), std::exception);
}

TEST_F(TPartitioningTransactionTest, RepartitionCounterSurvivesCollectionAndCountsOnlyCommits)
{
    Sink_->Count = 1;
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Coordinator_->Commit();
    Sink_->Count = 2;
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    Registry_->Collect();
    EXPECT_THROW(ReadSensor("/partitioning/repartition_count", {{"initiator", "sink_topology"}}), std::exception);
    Coordinator_->Commit();
    Registry_->Collect();
    EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/repartition_count", {{"initiator", "sink_topology"}}), 1);
    Coordinator_->Commit();
    Registry_->Collect();
    EXPECT_DOUBLE_EQ(ReadSensor("/partitioning/repartition_count", {{"initiator", "sink_topology"}}), 1);
}

TEST_F(TPartitioningTransactionTest, ThroughputIgnoresLegacyThroughputCriteria)
{
    Controller_->PartitioningSpec->MaxPartitionCount = 64;
    Controller_->PartitioningSpec->DesiredAveragePartitionMessagesPerSecond = 1;
    Controller_->PartitioningSpec->DesiredAveragePartitionBytesPerSecond = 1;
    Job_->mutable_input_metrics();
    Job_->mutable_input_metrics()->mutable_global()->set_messages_per_second(1'000'000);
    Job_->mutable_input_metrics()->mutable_global()->set_bytes_per_second(1'000'000'000);
    for (int minute = 0; minute < 10; ++minute) {
        Publish(200);
        Coordinator_->BeginIteration(FlowView_);
        RunPass();
        Coordinator_->Commit();
        Now_ += TDuration::Minutes(1);
    }
    EXPECT_EQ(FlowView_->State->ExecutionSpec->Layout->Partitions.size(), 1u);
}

TEST_F(TPartitioningTransactionTest, CandidateJobRemovalDoesNotChangeCommittedMeasurement)
{
    Controller_->PartitioningSpec->MaxPartitionCount = 64;
    GetOrCreateJobStream(Job_->mutable_traverse()->mutable_streams(), Input_.Underlying()).mutable_inflight_metrics()->set_offered_count_per_sec(500);
    for (int minute = 0; minute < 3; ++minute) {
        Publish(200);
        Coordinator_->BeginIteration(FlowView_);
        RunPass();
        Coordinator_->Commit();
        Now_ += TDuration::Minutes(1);
    }
    Publish(200);
    Job_->set_update_time(Now_.MicroSeconds());
    FlowView_->Feedback->UpdateTime = Now_;
    auto candidate = FlowView_->CopyPtr();
    candidate->State = candidate->State->Clone();
    Coordinator_->BeginIteration(FlowView_);
    candidate->State->StartMutation();
    auto partition = CloneYsonStruct(candidate->State->ExecutionSpec->Layout->Partitions.begin()->second);
    partition->CurrentJobId.reset();
    partition->StateEpoch = candidate->State->ExecutionSpec->GetEpoch();
    partition->StateTimestamp = Now_;
    candidate->State->ExecutionSpec->Layout->UpdatePartition(partition);
    Coordinator_->DoPartitioning(candidate);
    const auto proposed = ReadState()->ThroughputAutoscaler;
    ASSERT_TRUE(proposed.Anchor);
    EXPECT_EQ(proposed.Anchor->Capacity, 200);

    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    const auto retried = ReadState()->ThroughputAutoscaler;
    ASSERT_TRUE(retried.Anchor);
    EXPECT_EQ(retried.Anchor->Capacity, proposed.Anchor->Capacity);
    EXPECT_TRUE(retried.PendingPartitionCount);
}

TEST_F(TPartitioningTransactionTest, RepeatedPassCannotReplaceRollbackBoundary)
{
    const i64 committed = ReadState()->ThroughputAutoscaler.PipelineResetGeneration;
    auto config = FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()->JobManager->Partitioning->Throughput;
    config->ResetGeneration = 1;
    Publish(200);
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    config->ResetGeneration = 2;
    Now_ += TDuration::Seconds(1);
    Publish(200);
    RunPass();
    EXPECT_EQ(ReadState()->ThroughputAutoscaler.PipelineResetGeneration, 2);

    Coordinator_->BeginIteration(FlowView_);
    EXPECT_EQ(ReadState()->ThroughputAutoscaler.PipelineResetGeneration, committed);
    RunPass();
    EXPECT_EQ(ReadState()->ThroughputAutoscaler.PipelineResetGeneration, 2);
    RunPass();
    EXPECT_EQ(ReadState()->ThroughputAutoscaler.PipelineResetGeneration, 2);
    Coordinator_->Commit();
    Coordinator_->BeginIteration(FlowView_);
    EXPECT_EQ(ReadState()->ThroughputAutoscaler.PipelineResetGeneration, 2);
    EXPECT_TRUE(ReadState()->ThroughputAutoscaler.ResetRequested);
}

TEST_F(TPartitioningTransactionTest, RollbackPreservesExistingSinkTopologyBoundary)
{
    Sink_->Count = 1;
    Coordinator_->BeginIteration(FlowView_);
    RunPass();
    const auto applied = ReadState()->LastAppliedSinkTopologyVersion;
    ASSERT_TRUE(applied);

    Coordinator_->BeginIteration(FlowView_);
    EXPECT_FALSE(ReadState()->LastAppliedSinkTopologyVersion);
    RunPass();
    Coordinator_->Commit();
    Coordinator_->BeginIteration(FlowView_);
    EXPECT_EQ(ReadState()->LastAppliedSinkTopologyVersion, applied);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NPartitioning
