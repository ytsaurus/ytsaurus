#include <yt/yt/flow/library/cpp/computation/stores/frontier_deduplication_store.h>
#include <yt/yt/flow/library/cpp/computation/stores/input_store.h>

#include <yt/yt/flow/library/cpp/tables/unittests/mock/frontier_deduplication.h>
#include <yt/yt/flow/library/cpp/tables/unittests/mock/input_messages.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/misc/guid.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/library/profiling/solomon/registry.h>

namespace NYT::NFlow {
namespace {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TFrontierDeduplicationStoreTest
    : public ::testing::Test
{
protected:
    const TComputationId ComputationId_ = TComputationId("consumer");
    const TStreamId FrontierStream_ = TStreamId("frontier-stream");
    const TStreamId OtherFrontierStream_ = TStreamId("other-frontier-stream");
    const TStreamId FallbackStream_ = TStreamId("fallback-stream");
    const TSourceId SourceA_ = TSourceId(TGuid(1, 1));
    const TSourceId SourceB_ = TSourceId(TGuid(2, 2));

    const NTables::TInMemoryFrontierDeduplicationTablePtr Table_ = New<NTables::TInMemoryFrontierDeduplicationTable>();
    const NProfiling::TSolomonRegistryPtr Registry_ = New<NProfiling::TSolomonRegistry>();

    NTables::TInMemoryInputMessagesPtr InputMessages_ = New<NTables::TInMemoryInputMessages>();

    TFrontierDeduplicationStoreTest()
    {
        Registry_->SetWindowSize(12);
    }

    TPartitionPtr MakePartition(std::optional<ui64> lower = std::nullopt, std::optional<ui64> upper = std::nullopt)
    {
        auto partition = New<TPartition>();
        partition->ComputationId = ComputationId_;
        partition->PartitionId = TPartitionId(TGuid::Create());
        if (lower) {
            partition->LowerKey = MakeKey(*lower);
        }
        if (upper) {
            partition->UpperKey = MakeKey(*upper);
        }
        return partition;
    }

    IInputStorePtr MakeStore(
        const TPartitionPtr& partition,
        EInputDeduplication mode = EInputDeduplication::FrontierShadow,
        TDynamicInputStoreSpecPtr dynamicSpec = New<TDynamicInputStoreSpec>())
    {
        auto context = New<TInputStoreContext>();
        context->Logger = NLogging::TLogger("Test");
        context->Profiler = NProfiling::TProfiler(Registry_, "/test");
        context->Partition = partition;
        context->InputStreamIds = {FrontierStream_, OtherFrontierStream_, FallbackStream_};
        context->InputMessagesTable = InputMessages_;
        context->InputDeduplication = mode;
        context->FrontierDeduplicationInputStreamIds = {FrontierStream_, OtherFrontierStream_};
        context->FrontierDeduplicationTable = Table_;
        auto store = CreateInputStore(context, std::move(dynamicSpec));
        WaitFor(store->Init())
            .ThrowOnError();
        return store;
    }

    TInputMessageConstPtr MakeMessage(
        const std::string& messageId,
        std::optional<TSourceId> sourceId,
        ui64 systemTimestamp = 100,
        ui64 key = 1,
        std::optional<TStreamId> streamId = std::nullopt)
    {
        TMessageBuilder builder(streamId.value_or(FrontierStream_), New<NTableClient::TTableSchema>());
        builder.SetMessageId(TMessageId(messageId));
        builder.SetSystemTimestamp(TSystemTimestamp(systemTimestamp));
        builder.SetAlignmentTimestamp(TSystemTimestamp(systemTimestamp));
        builder.SetEventTimestamp(TSystemTimestamp(systemTimestamp));
        if (sourceId) {
            return New<TSourcedInputMessage>(builder.Finish(), MakeKey(key), *sourceId);
        }
        return New<TInputMessage>(builder.Finish(), MakeKey(key));
    }

    //! Runs one epoch: filters, registers the unprocessed messages and commits.
    IInputStore::TFilterResult RunEpoch(const IInputStorePtr& store, const std::vector<TInputMessageConstPtr>& messages)
    {
        auto result = store->Filter(messages, /*checkState*/ true);
        store->Register(result.Unprocessed);
        store->Sync(/*tx*/ nullptr);
        Table_->CommitStaged();
        store->Commit();
        return result;
    }

    i64 ReadCounter(TStringBuf name)
    {
        Registry_->ProcessRegistrations();
        Registry_->Collect();
        const auto dump = Registry_->DumpSensors();
        i64 result = 0;
        for (const auto& cube : dump.cubes()) {
            if (cube.name() != Format("yt/test/input_store/frontier_deduplication/%v", name)) {
                continue;
            }
            for (const auto& projection : cube.projections()) {
                if (projection.has_counter()) {
                    result = std::max(result, projection.counter());
                }
            }
        }
        return result;
    }

    //! Number of |messages| the frontiers consider duplicates.
    i64 CountFrontierDuplicates(const IInputStorePtr& store, const std::vector<TInputMessageConstPtr>& messages)
    {
        auto before = ReadCounter("filtered");
        store->Filter(messages, /*checkState*/ true);
        return ReadCounter("filtered") - before;
    }

    static std::vector<TMessageId> GetIds(const std::vector<TInputMessageConstPtr>& messages)
    {
        std::vector<TMessageId> ids;
        for (const auto& message : messages) {
            ids.push_back(message->MessageId);
        }
        return ids;
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TFrontierDeduplicationStoreTest, ShadowAgreesWithInputMessagesAfterRestart)
{
    auto partition = MakePartition();
    auto first = MakeStore(partition);
    auto firstResult = RunEpoch(first, {MakeMessage("a1", SourceA_), MakeMessage("a2", SourceA_), MakeMessage("b1", SourceB_)});
    EXPECT_EQ(std::ssize(firstResult.Unprocessed), 3);

    auto restarted = MakeStore(partition);
    auto result = restarted->Filter(
        {MakeMessage("a1", SourceA_), MakeMessage("a2", SourceA_), MakeMessage("a3", SourceA_), MakeMessage("b1", SourceB_), MakeMessage("b2", SourceB_)},
        /*checkState*/ true);
    EXPECT_EQ(GetIds(result.Unprocessed), (std::vector<TMessageId>{TMessageId("a3"), TMessageId("b2")}));
    EXPECT_EQ(ReadCounter("filtered"), 3);
    EXPECT_EQ(ReadCounter("shadow_would_lose"), 0);
    EXPECT_EQ(ReadCounter("shadow_would_duplicate"), 0);
}

TEST_F(TFrontierDeduplicationStoreTest, ShadowCountsDisagreements)
{
    auto partition = MakePartition();
    RunEpoch(MakeStore(partition), {MakeMessage("a1", SourceA_), MakeMessage("a2", SourceA_)});

    // Without its rows input_messages processes the messages again, which frontiers would drop.
    InputMessages_ = New<NTables::TInMemoryInputMessages>();
    auto store = MakeStore(partition);
    auto result = store->Filter({MakeMessage("a1", SourceA_), MakeMessage("a2", SourceA_)}, /*checkState*/ true);
    EXPECT_EQ(std::ssize(result.Unprocessed), 2);
    EXPECT_EQ(ReadCounter("shadow_would_lose"), 2);

    // A message newer than the newest committed one passes even though input_messages has it.
    auto message = MakeMessage("a3", SourceA_, /*systemTimestamp*/ 200);
    InputMessages_->Write(/*transaction*/ nullptr, ComputationId_, {{.Key = message->Key, .MessageId = message->MessageId}});
    result = store->Filter({message}, /*checkState*/ true);
    EXPECT_TRUE(result.Unprocessed.empty());
    EXPECT_EQ(ReadCounter("shadow_would_duplicate"), 1);
}

TEST_F(TFrontierDeduplicationStoreTest, IdleRowIsWrittenOnceAndFoundOnRestart)
{
    auto partition = MakePartition();
    RunEpoch(MakeStore(partition), {});
    const auto scans = Table_->GetReadRangesCount();
    RunEpoch(MakeStore(partition), {});
    EXPECT_EQ(Table_->GetReadRangesCount(), scans);
    EXPECT_EQ(Table_->GetStateWriteCount(), 1);
    EXPECT_TRUE(Table_->FindState(partition->PartitionId));
    EXPECT_TRUE(Table_->HasRange(ComputationId_, partition->PartitionId));
}

TEST_F(TFrontierDeduplicationStoreTest, UncommittedSyncDoesNotAdvanceFrontiers)
{
    auto partition = MakePartition();
    auto store = MakeStore(partition);
    auto message = MakeMessage("a1", SourceA_);
    store->Register(store->Filter({message}, /*checkState*/ true).Unprocessed);
    store->Sync(/*tx*/ nullptr);
    Table_->AbortStaged();

    store->Filter({message}, /*checkState*/ true);
    EXPECT_EQ(ReadCounter("filtered"), 0);
}

TEST_F(TFrontierDeduplicationStoreTest, MissingSourceAndFallbackStreamsBypassFrontiers)
{
    auto partition = MakePartition();
    auto store = MakeStore(partition);
    RunEpoch(store, {
            MakeMessage("a1", /*sourceId*/ std::nullopt),
            MakeMessage("f1", SourceA_, /*systemTimestamp*/ 100, /*key*/ 1, FallbackStream_),
                    });
    EXPECT_EQ(ReadCounter("missing_source"), 1);

    InputMessages_ = New<NTables::TInMemoryInputMessages>();
    store = MakeStore(partition);
    store->Filter({MakeMessage("f1", SourceA_, /*systemTimestamp*/ 100, /*key*/ 1, FallbackStream_)}, /*checkState*/ true);
    EXPECT_EQ(ReadCounter("filtered"), 0);
    EXPECT_EQ(ReadCounter("shadow_would_lose"), 0);
}

TEST_F(TFrontierDeduplicationStoreTest, SplitInheritsOnlyOnSuccessorRanges)
{
    auto parent = MakePartition();
    RunEpoch(MakeStore(parent), {MakeMessage("a1", SourceA_, /*systemTimestamp*/ 100, /*key*/ 10), MakeMessage("a2", SourceA_, /*systemTimestamp*/ 100, /*key*/ 70)});

    auto left = MakeStore(MakePartition(/*lower*/ std::nullopt, /*upper*/ 50));
    EXPECT_EQ(CountFrontierDuplicates(left, {MakeMessage("a2", SourceA_, /*systemTimestamp*/ 100, /*key*/ 10)}), 1);
    EXPECT_EQ(CountFrontierDuplicates(left, {MakeMessage("a2", SourceA_, /*systemTimestamp*/ 100, /*key*/ 70)}), 0);
    EXPECT_EQ(CountFrontierDuplicates(left, {MakeMessage("a3", SourceA_, /*systemTimestamp*/ 100, /*key*/ 10)}), 0);

    auto right = MakeStore(MakePartition(/*lower*/ 50, /*upper*/ std::nullopt));
    EXPECT_EQ(CountFrontierDuplicates(right, {MakeMessage("a2", SourceA_, /*systemTimestamp*/ 100, /*key*/ 70)}), 1);
}

TEST_F(TFrontierDeduplicationStoreTest, ThreeWaySplitMiddleInherits)
{
    RunEpoch(MakeStore(MakePartition()), {MakeMessage("a1", SourceA_, /*systemTimestamp*/ 100, /*key*/ 40)});
    auto middle = MakeStore(MakePartition(/*lower*/ 30, /*upper*/ 60));
    EXPECT_EQ(CountFrontierDuplicates(middle, {MakeMessage("a1", SourceA_, /*systemTimestamp*/ 100, /*key*/ 40)}), 1);
}

TEST_F(TFrontierDeduplicationStoreTest, MergeAppliesEachFrontierOnItsRange)
{
    RunEpoch(MakeStore(MakePartition(/*lower*/ std::nullopt, /*upper*/ 50)), {MakeMessage("a5", SourceA_, /*systemTimestamp*/ 100, /*key*/ 10)});
    RunEpoch(MakeStore(MakePartition(/*lower*/ 50, /*upper*/ std::nullopt)), {MakeMessage("a3", SourceA_, /*systemTimestamp*/ 100, /*key*/ 70)});

    auto partition = MakePartition();
    RunEpoch(MakeStore(partition), {});
    auto merged = MakeStore(partition);
    EXPECT_EQ(CountFrontierDuplicates(merged, {MakeMessage("a4", SourceA_, /*systemTimestamp*/ 100, /*key*/ 10)}), 1);
    EXPECT_EQ(CountFrontierDuplicates(merged, {MakeMessage("a4", SourceA_, /*systemTimestamp*/ 100, /*key*/ 70)}), 0);
}

TEST_F(TFrontierDeduplicationStoreTest, RestartLoadsParentsWithoutScanning)
{
    RunEpoch(MakeStore(MakePartition()), {MakeMessage("a1", SourceA_, /*systemTimestamp*/ 100, /*key*/ 10)});
    auto child = MakePartition(/*lower*/ std::nullopt, /*upper*/ 50);
    RunEpoch(MakeStore(child), {});
    const auto scans = Table_->GetReadRangesCount();

    auto restarted = MakeStore(child);
    EXPECT_EQ(Table_->GetReadRangesCount(), scans);
    EXPECT_EQ(CountFrontierDuplicates(restarted, {MakeMessage("a1", SourceA_, /*systemTimestamp*/ 100, /*key*/ 10)}), 1);
}

TEST_F(TFrontierDeduplicationStoreTest, RepeatedSplitAndMergeInheritEachFrontierOnce)
{
    auto spec = New<TDynamicInputStoreSpec>();
    spec->StateCodec = NCompression::ECodec::None;
    auto makeStore = [&] (const TPartitionPtr& partition) {
        return MakeStore(partition, EInputDeduplication::Frontier, spec);
    };

    // An uncompressed parent payload would dominate the successor row.
    const std::string messageId(4096, 'a');
    auto message = MakeMessage(messageId, SourceA_);
    RunEpoch(makeStore(MakePartition()), {message});
    for (int iteration = 0; iteration < 4; ++iteration) {
        RunEpoch(makeStore(MakePartition(/*lower*/ std::nullopt, /*upper*/ 50)), {});
        RunEpoch(makeStore(MakePartition(/*lower*/ 50)), {});
        auto merged = MakePartition();
        RunEpoch(makeStore(merged), {});

        auto row = Table_->FindState(merged->PartitionId);
        ASSERT_TRUE(row);
        ASSERT_TRUE(row->References);
        EXPECT_LT(row->State.size() + row->References->size(), messageId.size());
        const auto scans = Table_->GetReadRangesCount();
        const auto lookups = Table_->GetParentLookupCount();
        const auto keys = Table_->GetParentKeyCount();
        auto restarted = makeStore(merged);
        EXPECT_EQ(Table_->GetReadRangesCount(), scans);
        EXPECT_EQ(Table_->GetParentLookupCount(), lookups + 1);
        // Only the original parent has own entries. Empty generations wait for deletion.
        EXPECT_EQ(Table_->GetParentKeyCount(), keys + 1);
        auto result = restarted->Filter({message, MakeMessage("b", SourceA_)}, /*checkState*/ true);
        EXPECT_EQ(GetIds(result.Processed), (std::vector{TMessageId(messageId)}));
        EXPECT_EQ(GetIds(result.Unprocessed), (std::vector{TMessageId("b")}));
    }
}

TEST_F(TFrontierDeduplicationStoreTest, OwnerDeletesRetiredRowAfterDelay)
{
    auto parent = MakePartition();
    RunEpoch(MakeStore(parent), {MakeMessage("a1", SourceA_, /*systemTimestamp*/ 100, /*key*/ 40)});

    auto dynamicSpec = New<TDynamicInputStoreSpec>();
    dynamicSpec->RetiredFrontierDeduplicationDelay = TDuration::Seconds(10);
    // Only the successor containing the parent's lower bound owns the row.
    auto right = MakeStore(MakePartition(/*lower*/ 30, /*upper*/ std::nullopt), EInputDeduplication::FrontierShadow, dynamicSpec);
    auto left = MakePartition(/*lower*/ std::nullopt, /*upper*/ 30);
    auto leftStore = MakeStore(left, EInputDeduplication::FrontierShadow, dynamicSpec);

    for (const auto& store : {right, leftStore}) {
        store->AdvanceSystemWatermark(TSystemTimestamp(110));
        RunEpoch(store, {});
    }
    EXPECT_TRUE(Table_->FindState(parent->PartitionId));
    EXPECT_EQ(ListFrontierDeduplicationRowsToErase(Table_, *left), (std::vector{left->PartitionId, parent->PartitionId}));

    right->AdvanceSystemWatermark(TSystemTimestamp(111));
    RunEpoch(right, {});
    EXPECT_TRUE(Table_->FindState(parent->PartitionId));

    // The pending deletion survives restart without another lookup of the expired parent.
    auto lookups = Table_->GetParentLookupCount();
    leftStore = MakeStore(left, EInputDeduplication::FrontierShadow, dynamicSpec);
    EXPECT_EQ(Table_->GetParentLookupCount(), lookups);

    // An uncommitted deletion is retried.
    leftStore->AdvanceSystemWatermark(TSystemTimestamp(111));
    leftStore->Sync(/*tx*/ nullptr);
    Table_->AbortStaged();
    RunEpoch(leftStore, {});
    EXPECT_FALSE(Table_->FindState(parent->PartitionId));
    EXPECT_FALSE(Table_->HasRange(ComputationId_, parent->PartitionId));
    EXPECT_EQ(ListFrontierDeduplicationRowsToErase(Table_, *left), (std::vector{left->PartitionId}));
    EXPECT_EQ(ReadCounter("rows_deleted"), 1);
}

TEST_F(TFrontierDeduplicationStoreTest, MissingSharedParentIsPrunedOnlyOnCommit)
{
    auto parent = MakePartition();
    RunEpoch(MakeStore(parent), {MakeMessage("a1", SourceA_)});
    auto left = MakePartition(/*lower*/ std::nullopt, /*upper*/ 50);
    auto right = MakePartition(/*lower*/ 50);
    RunEpoch(MakeStore(left), {});
    RunEpoch(MakeStore(right), {});

    Table_->Delete(/*transaction*/ nullptr, ComputationId_, {parent->PartitionId});
    Table_->CommitStaged();
    EXPECT_THROW_THAT(MakeStore(left), ::testing::HasSubstr("Missing owned frontier"));

    auto store = MakeStore(right);
    store->Sync(/*tx*/ nullptr);
    Table_->AbortStaged();
    RunEpoch(store, {});
    auto row = Table_->FindState(right->PartitionId);
    ASSERT_TRUE(row);
    EXPECT_EQ(row->References, std::string());
    auto lookups = Table_->GetParentLookupCount();
    MakeStore(right);
    EXPECT_EQ(Table_->GetParentLookupCount(), lookups);
}

TEST_F(TFrontierDeduplicationStoreTest, RestartRestoresOnlyLiveParentEntries)
{
    auto stale = MakeMessage("a1", SourceA_, /*systemTimestamp*/ 100);
    auto live = MakeMessage("b1", SourceB_, /*systemTimestamp*/ 200);
    RunEpoch(MakeStore(MakePartition(), EInputDeduplication::Frontier), {stale, live});
    auto child = MakePartition();
    auto store = MakeStore(child, EInputDeduplication::Frontier);
    RunEpoch(store, {});
    auto before = Table_->FindState(child->PartitionId);
    ASSERT_TRUE(before);
    store->AdvanceSystemWatermark(TSystemTimestamp(150));
    RunEpoch(store, {});

    auto restarted = MakeStore(child, EInputDeduplication::FrontierFallback);
    EXPECT_THAT(restarted->Filter({stale, live}, /*checkState*/ true).Processed, ::testing::ElementsAre(live));
    auto after = Table_->FindState(child->PartitionId);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->References, before->References);
    EXPECT_EQ(ListFrontierDeduplicationRowsToErase(Table_, *child).size(), 2u);
}

TEST_F(TFrontierDeduplicationStoreTest, RangeRowWithoutStateIsEmptyAndDeleted)
{
    auto retired = MakePartition();
    Table_->WriteRange(/*transaction*/ nullptr, ComputationId_, {.PartitionId = retired->PartitionId});
    Table_->CommitStaged();

    auto dynamicSpec = New<TDynamicInputStoreSpec>();
    dynamicSpec->RetiredFrontierDeduplicationDelay = TDuration::Zero();
    auto store = MakeStore(MakePartition(), EInputDeduplication::FrontierShadow, dynamicSpec);
    EXPECT_EQ(CountFrontierDuplicates(store, {MakeMessage("a1", SourceA_)}), 0);
    store->AdvanceSystemWatermark(TSystemTimestamp(1));
    RunEpoch(store, {});
    EXPECT_FALSE(Table_->HasRange(ComputationId_, retired->PartitionId));
}

TEST_F(TFrontierDeduplicationStoreTest, StaleEntriesAreDroppedButTheRowIsKept)
{
    auto partition = MakePartition();
    auto store = MakeStore(partition);
    RunEpoch(store, {MakeMessage("a1", SourceA_, /*systemTimestamp*/ 100)});
    store->AdvanceSystemWatermark(TSystemTimestamp(101));
    RunEpoch(store, {});

    // The persisted watermark keeps driving GC after a restart, while the filter follows the live one.
    auto restarted = MakeStore(partition);
    EXPECT_EQ(CountFrontierDuplicates(restarted, {MakeMessage("a1", SourceA_, /*systemTimestamp*/ 100)}), 0);
    EXPECT_TRUE(Table_->FindState(partition->PartitionId));
}

TEST_F(TFrontierDeduplicationStoreTest, EnforcingFiltersUpToFrontierPerStreamAndSource)
{
    auto partition = MakePartition();
    RunEpoch(MakeStore(partition, EInputDeduplication::Frontier), {MakeMessage("a1", SourceA_), MakeMessage("a2", SourceA_), MakeMessage("b1", SourceB_)});

    // The frontiers decide alone: input_messages has no rows of eligible messages.
    EXPECT_FALSE(InputMessages_->ContainsDirect(ComputationId_, MakeKey(ui64(1)), TMessageId("a1")));
    auto store = MakeStore(partition, EInputDeduplication::Frontier);
    auto result = store->Filter(
        {
            MakeMessage("a1", SourceA_),
            MakeMessage("b2", SourceB_),
            MakeMessage("a2", SourceA_),
            MakeMessage("a3", SourceA_),
            MakeMessage("b1", SourceB_),
            MakeMessage("a2", SourceA_, /*systemTimestamp*/ 101),
        },
        /*checkState*/ true);
    EXPECT_EQ(GetIds(result.Unprocessed), (std::vector<TMessageId>{TMessageId("b2"), TMessageId("a3"), TMessageId("a2")}));
    EXPECT_EQ(GetIds(result.Processed), (std::vector<TMessageId>{TMessageId("a1"), TMessageId("a2"), TMessageId("b1")}));
}

TEST_F(TFrontierDeduplicationStoreTest, RestartPreservesSeparateFrontiersForTwoStreamsOfOneSource)
{
    auto partition = MakePartition();
    auto z2 = MakeMessage("z2", SourceA_, /*systemTimestamp*/ 100, /*key*/ 1, OtherFrontierStream_);
    auto a1 = MakeMessage("a1", SourceA_);
    auto a2 = MakeMessage("a2", SourceA_);
    RunEpoch(MakeStore(partition, EInputDeduplication::Frontier), {z2, a1});

    auto restarted = MakeStore(partition, EInputDeduplication::Frontier);
    auto result = restarted->Filter({z2, a1, a2}, /*checkState*/ true);
    EXPECT_THAT(result.Unprocessed, ::testing::ElementsAre(a2));
}

TEST_F(TFrontierDeduplicationStoreTest, EnforcingKeepsInputMessagesForOtherMessages)
{
    auto partition = MakePartition();
    auto fallback = MakeMessage("f1", SourceA_, /*systemTimestamp*/ 100, /*key*/ 1, FallbackStream_);
    auto sourceless = MakeMessage("n1", /*sourceId*/ std::nullopt);
    RunEpoch(MakeStore(partition, EInputDeduplication::Frontier), {fallback, sourceless});
    EXPECT_TRUE(InputMessages_->ContainsDirect(ComputationId_, MakeKey(ui64(1)), TMessageId("f1")));
    EXPECT_TRUE(InputMessages_->ContainsDirect(ComputationId_, MakeKey(ui64(1)), TMessageId("n1")));

    auto store = MakeStore(partition, EInputDeduplication::Frontier);
    auto result = store->Filter({fallback, MakeMessage("f2", SourceA_, /*systemTimestamp*/ 100, /*key*/ 1, FallbackStream_), sourceless}, /*checkState*/ true);
    EXPECT_EQ(GetIds(result.Unprocessed), (std::vector<TMessageId>{TMessageId("f2")}));
}

TEST_F(TFrontierDeduplicationStoreTest, EnforcingUncommittedEpochIsNotFiltered)
{
    auto store = MakeStore(MakePartition(), EInputDeduplication::Frontier);
    auto message = MakeMessage("a1", SourceA_);
    store->Register(store->Filter({message}, /*checkState*/ true).Unprocessed);
    store->Sync(/*tx*/ nullptr);
    Table_->AbortStaged();
    EXPECT_EQ(std::ssize(store->Filter({message}, /*checkState*/ true).Unprocessed), 1);
}

TEST_F(TFrontierDeduplicationStoreTest, FallbackReadsFrozenFrontiersAndNewIndividualMarkers)
{
    auto partition = MakePartition();
    auto old = MakeMessage("a1", SourceA_);
    auto fresh = MakeMessage("a2", SourceA_);
    auto ordinary = MakeMessage("b1", SourceB_, /*systemTimestamp*/ 100, /*key*/ 1, FallbackStream_);
    RunEpoch(MakeStore(partition, EInputDeduplication::Frontier), {old});
    ASSERT_EQ(InputMessages_->GetWriteCount(), 0);

    auto store = MakeStore(partition, EInputDeduplication::FrontierFallback);
    auto result = RunEpoch(store, {ordinary, old, fresh});
    EXPECT_THAT(result.Unprocessed, ::testing::ElementsAre(ordinary, fresh));
    EXPECT_EQ(InputMessages_->GetWriteCount(), 2);

    auto restarted = MakeStore(partition, EInputDeduplication::FrontierFallback);
    auto next = MakeMessage("a3", SourceA_);
    auto replay = restarted->Filter({old, fresh, next, ordinary}, /*checkState*/ true);
    EXPECT_THAT(replay.Processed, ::testing::ElementsAre(old, fresh, ordinary));
    EXPECT_THAT(replay.Unprocessed, ::testing::ElementsAre(next));

    restarted->AdvanceSystemWatermark(TSystemTimestamp(101));
    RunEpoch(restarted, {});
    EXPECT_EQ(Table_->GetStateWriteCount(), 1);
}

TEST_F(TFrontierDeduplicationStoreTest, FallbackAfterMergeNeedsNoSuccessorRow)
{
    auto left = MakePartition(/*lower*/ std::nullopt, /*upper*/ 50);
    auto right = MakePartition(/*lower*/ 50, /*upper*/ std::nullopt);
    auto leftMessage = MakeMessage("a5", SourceA_, /*systemTimestamp*/ 100, /*key*/ 10);
    auto rightMessage = MakeMessage("a3", SourceA_, /*systemTimestamp*/ 100, /*key*/ 70);
    RunEpoch(MakeStore(left, EInputDeduplication::Frontier), {leftMessage});
    RunEpoch(MakeStore(right, EInputDeduplication::Frontier), {rightMessage});

    // The merged partition could not commit its first frontier row.
    auto merged = MakePartition();
    auto fresh = MakeMessage("a4", SourceA_, /*systemTimestamp*/ 100, /*key*/ 70);
    auto result = RunEpoch(MakeStore(merged, EInputDeduplication::FrontierFallback), {rightMessage, fresh, leftMessage});
    EXPECT_THAT(result.Unprocessed, ::testing::ElementsAre(fresh));
    EXPECT_FALSE(Table_->FindState(merged->PartitionId));
    EXPECT_FALSE(Table_->HasRange(ComputationId_, merged->PartitionId));

    auto restarted = MakeStore(merged, EInputDeduplication::FrontierFallback);
    EXPECT_TRUE(restarted->Filter({rightMessage, fresh, leftMessage}, /*checkState*/ true).Unprocessed.empty());
}

TEST_F(TFrontierDeduplicationStoreTest, EnforcingFollowsLiveWatermarkAndAtLeastOnce)
{
    auto partition = MakePartition();
    RunEpoch(MakeStore(partition, EInputDeduplication::Frontier), {MakeMessage("a1", SourceA_, /*systemTimestamp*/ 100)});
    auto store = MakeStore(partition, EInputDeduplication::Frontier);
    store->AdvanceSystemWatermark(TSystemTimestamp(50));
    auto result = store->Filter({MakeMessage("a0", SourceA_, /*systemTimestamp*/ 10), MakeMessage("a1", SourceA_)}, /*checkState*/ false);
    EXPECT_EQ(GetIds(result.Unprocessed), (std::vector<TMessageId>{TMessageId("a1")}));
    result = store->Filter({MakeMessage("a0", SourceA_, /*systemTimestamp*/ 10), MakeMessage("a1", SourceA_)}, /*checkState*/ true);
    EXPECT_TRUE(result.Unprocessed.empty());
}

TEST_F(TFrontierDeduplicationStoreTest, CountsOrderViolationsWithinBatch)
{
    auto store = MakeStore(MakePartition(), EInputDeduplication::Frontier);
    store->Register({MakeMessage("a2", SourceA_), MakeMessage("b1", SourceB_), MakeMessage("a1", SourceA_), MakeMessage("a3", SourceA_)});
    EXPECT_EQ(ReadCounter("order_violations"), 1);
}

TEST_F(TFrontierDeduplicationStoreTest, UncommittedSuccessorErasesOwnedRetiredRows)
{
    auto parent = MakePartition();
    RunEpoch(MakeStore(parent), {MakeMessage("a1", SourceA_)});
    auto sibling = MakePartition(/*lower*/ 50, /*upper*/ std::nullopt);
    RunEpoch(MakeStore(sibling), {});

    // The successor completes before its first commit, so it has no row listing the parent.
    auto child = MakePartition(/*lower*/ std::nullopt, /*upper*/ 50);
    MakeStore(child);
    EXPECT_FALSE(Table_->FindState(child->PartitionId));
    EXPECT_EQ(ListFrontierDeduplicationRowsToErase(Table_, *child), (std::vector{child->PartitionId, parent->PartitionId}));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
