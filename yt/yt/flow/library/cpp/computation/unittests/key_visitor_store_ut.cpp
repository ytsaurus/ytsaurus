#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/key.h>

#include <yt/yt/flow/library/cpp/computation/key_visitor_store.h>

#include <yt/yt/flow/library/cpp/tables/unittests/mock/key_visitor_states.h>

#include <algorithm>

namespace NYT::NFlow {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TKeyVisitorStoreTest
    : public ::testing::Test
{
protected:
    const TComputationId ComputationId = TComputationId("c");
    const TStreamId StreamId = TStreamId("s");

    NTables::TInMemoryKeyVisitorStatesPtr MakeBackend()
    {
        return New<NTables::TInMemoryKeyVisitorStates>();
    }

    TKeyVisitorStorePtr MakeStore(
        TKeyRange partitionRange,
        int bucketCount,
        NTables::IKeyVisitorStatesPtr backend)
    {
        return New<TKeyVisitorStore>(
            ComputationId,
            StreamId,
            std::move(partitionRange),
            bucketCount,
            std::move(backend),
            NLogging::TLogger("Test"));
    }

    int CountIntervals(const TKeyVisitorStorePtr& store, TKeyVisitorStore::EIntervalState state)
    {
        int n = 0;
        for (const auto& bucket : store->GetBuckets()) {
            for (const auto& slot : bucket.Intervals) {
                if (slot.State == state) {
                    ++n;
                }
            }
        }
        return n;
    }

    std::vector<TKeyRange> GetCommittedRanges(const TKeyVisitorStorePtr& store)
    {
        std::vector<TKeyRange> ranges;
        for (const auto& bucket : store->GetBuckets()) {
            for (const auto& slot : bucket.Intervals) {
                if (slot.State == TKeyVisitorStore::EIntervalState::Committed) {
                    ranges.push_back({slot.Interval->Lower, slot.Interval->Upper});
                }
            }
        }

        return UniteRanges(std::move(ranges));
    }

    std::vector<TKeyRange> GetPersistedRanges(const NTables::TInMemoryKeyVisitorStatesPtr& backend)
    {
        std::vector<TKeyRange> ranges;
        auto rows = WaitFor(backend->ReadAll({.ComputationId = ComputationId}))
            .ValueOrThrow();
        for (const auto& [key, value] : rows) {
            auto interval = NYTree::ConvertTo<TKeyVisitorIntervalPtr>(value);
            ranges.push_back({interval->Lower, interval->Upper});
        }

        return UniteRanges(std::move(ranges));
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TKeyVisitorStoreTest, InitOnEmptyStorage)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 2, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();

    EXPECT_EQ(store->GetBuckets().size(), 2u);
    EXPECT_EQ(CountIntervals(store, TKeyVisitorStore::EIntervalState::Pending), 2);
    EXPECT_EQ(CountIntervals(store, TKeyVisitorStore::EIntervalState::Committed), 0);
    EXPECT_FALSE(store->IsAllCommitted());
}

TEST_F(TKeyVisitorStoreTest, MarkBufferedStaysInMemory)
{
    auto backend = MakeBackend();
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(store->Init()).ThrowOnError();

    store->MarkBuffered(MakeUintKeyRange(1, 100), TSystemTimestamp(100));
    EXPECT_FALSE(store->IsAllCommitted());
    EXPECT_EQ(CountIntervals(store, TKeyVisitorStore::EIntervalState::Buffered), 1);

    store->Sync(/*transaction*/ nullptr);
    EXPECT_EQ(backend->GetRowCount(), 0);
    EXPECT_EQ(CountIntervals(store, TKeyVisitorStore::EIntervalState::Buffered), 1);
}

TEST_F(TKeyVisitorStoreTest, MarkCommittedAndSyncWritesRows)
{
    auto backend = MakeBackend();
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(store->Init()).ThrowOnError();

    store->MarkCommitted(MakeUintKeyRange(1, 100));
    EXPECT_TRUE(store->IsAllCommitted());

    store->Sync(/*transaction*/ nullptr);
    EXPECT_EQ(backend->GetRowCount(), 2);
}

TEST_F(TKeyVisitorStoreTest, GetNextRangeProgressesAndExhausts)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 2, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();

    auto a = store->GetNextRange();
    auto b = store->GetNextRange();
    ASSERT_TRUE(a.has_value());
    ASSERT_TRUE(b.has_value());
    EXPECT_NE(a->Lower, b->Lower);

    store->MarkBuffered(*a, TSystemTimestamp(100));
    store->MarkBuffered(*b, TSystemTimestamp(200));
    EXPECT_FALSE(store->GetNextRange().has_value());

    store->StartNewPass(/*finalPass*/ false);
    EXPECT_TRUE(store->GetNextRange().has_value());
}

// A pass that has swept nothing can be declared final where it stands, without a rotation:
// that is how a visitor whose upstreams are already complete finishes in one sweep.
TEST_F(TKeyVisitorStoreTest, PassThatSweptNothingIsFinalizedInPlace)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 2, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();

    EXPECT_TRUE(store->HasCurrentPassSweptNothing());
    EXPECT_FALSE(store->IsCurrentPassFinal());

    store->MarkCurrentPassFinal();
    EXPECT_TRUE(store->IsCurrentPassFinal());
    EXPECT_TRUE(store->HasCurrentPassSweptNothing()) << "finalizing must not consume coverage";
    EXPECT_TRUE(store->GetNextRange().has_value()) << "the final pass still has to be swept";
}

TEST_F(TKeyVisitorStoreTest, SweptPassHasSweptSomething)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 2, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();

    store->MarkBuffered(MakeUintKeyRange(10, 20), TSystemTimestamp(1));
    EXPECT_FALSE(store->HasCurrentPassSweptNothing()) << "buffered coverage counts as swept";

    store->MarkCommitted(MakeUintKeyRange(10, 20));
    EXPECT_FALSE(store->HasCurrentPassSweptNothing());

    store->StartNewPass(/*finalPass*/ false);
    EXPECT_TRUE(store->HasCurrentPassSweptNothing()) << "a rotation starts the pass over";
}

// Finalizing a pass whose coverage is already persisted has to reach the state table:
// otherwise a restart resumes an ordinary pass despite the finalization.
TEST_F(TKeyVisitorStoreTest, FinalizedSweptPassSurvivesRestart)
{
    auto backend = MakeBackend();
    {
        auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
        WaitFor(store->Init()).ThrowOnError();
        store->MarkCommitted(MakeUintKeyRange(10, 50));
        store->Sync(/*transaction*/ nullptr);
        ASSERT_FALSE(store->IsCurrentPassFinal());

        store->MarkCurrentPassFinal();
        store->Sync(/*transaction*/ nullptr);
    }

    auto resumed = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(resumed->Init()).ThrowOnError();
    EXPECT_TRUE(resumed->IsCurrentPassFinal()) << "the final marker must be persisted";
}

TEST_F(TKeyVisitorStoreTest, ResumedPassCountsAsSwept)
{
    auto backend = MakeBackend();
    {
        auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
        WaitFor(store->Init()).ThrowOnError();
        store->MarkCommitted(MakeUintKeyRange(10, 50));
        store->Sync(/*transaction*/ nullptr);
    }

    auto resumed = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(resumed->Init()).ThrowOnError();
    EXPECT_FALSE(resumed->HasCurrentPassSweptNothing()) << "persisted coverage is already swept";
}

TEST_F(TKeyVisitorStoreTest, SyncIsIdempotent)
{
    auto backend = MakeBackend();
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(store->Init()).ThrowOnError();

    store->MarkCommitted(MakeUintKeyRange(10, 50));
    store->Sync(/*transaction*/ nullptr);
    auto writes = backend->GetWriteCount();

    store->Sync(/*transaction*/ nullptr);
    EXPECT_EQ(backend->GetWriteCount(), writes);
}

TEST_F(TKeyVisitorStoreTest, StartNewPassMakesAllFreeAndSyncDeletesRows)
{
    auto backend = MakeBackend();
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(store->Init()).ThrowOnError();

    store->MarkCommitted(MakeUintKeyRange(1, 100));
    store->Sync(/*transaction*/ nullptr);
    EXPECT_TRUE(store->IsAllCommitted());
    EXPECT_EQ(backend->GetRowCount(), 2);

    store->StartNewPass(/*finalPass*/ false);
    EXPECT_FALSE(store->IsAllCommitted());
    EXPECT_EQ(CountIntervals(store, TKeyVisitorStore::EIntervalState::Pending), 1);

    store->Sync(/*transaction*/ nullptr);
    EXPECT_EQ(backend->GetRowCount(), 0);
}

TEST_F(TKeyVisitorStoreTest, StartNewPassFinalMarksIntervals)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();

    EXPECT_FALSE(store->IsCurrentPassFinal());
    store->StartNewPass(/*finalPass*/ true);
    EXPECT_TRUE(store->IsCurrentPassFinal());

    const auto& intervals = store->GetBuckets().at(0).Intervals;
    ASSERT_EQ(intervals.size(), 1u);
    EXPECT_EQ(intervals[0].State, TKeyVisitorStore::EIntervalState::Pending);
    EXPECT_TRUE(intervals[0].Interval->FinalPass);

    store->MarkBuffered(MakeUintKeyRange(1, 100), TSystemTimestamp(100));
    store->MarkCommitted(MakeUintKeyRange(1, 100));
    EXPECT_TRUE(store->IsCurrentPassFinal());
    EXPECT_TRUE(store->IsAllCommitted());
    const auto& committed = store->GetBuckets().at(0).Intervals;
    ASSERT_EQ(committed.size(), 1u);
    EXPECT_EQ(committed[0].State, TKeyVisitorStore::EIntervalState::Committed);
    EXPECT_TRUE(committed[0].Interval->FinalPass);
}

TEST_F(TKeyVisitorStoreTest, StartNewPassNonFinalKeepsFlagDown)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();

    store->StartNewPass(/*finalPass*/ false);
    EXPECT_FALSE(store->IsCurrentPassFinal());

    store->MarkBuffered(MakeUintKeyRange(1, 100), TSystemTimestamp(100));
    store->MarkCommitted(MakeUintKeyRange(1, 100));
    EXPECT_FALSE(store->IsCurrentPassFinal());
}

TEST_F(TKeyVisitorStoreTest, FinalPassSurvivesRestart)
{
    auto backend = MakeBackend();
    {
        auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
        WaitFor(store->Init()).ThrowOnError();
        store->StartNewPass(/*finalPass*/ true);
        store->MarkBuffered(MakeUintKeyRange(1, 100), TSystemTimestamp(42));
        store->MarkCommitted(MakeUintKeyRange(1, 100));
        store->Sync(/*transaction*/ nullptr);
    }

    auto restored = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(restored->Init()).ThrowOnError();
    EXPECT_TRUE(restored->IsCurrentPassFinal());
    EXPECT_TRUE(restored->IsAllCommitted());
}

TEST_F(TKeyVisitorStoreTest, MixedPassMergeRestoresOrdinaryCoverageAndNormalizesOnSync)
{
    for (bool leftFinal : {false, true}) {
        SCOPED_TRACE(leftFinal);
        auto backend = MakeBackend();
        const std::vector<TKeyRange> committed{MakeUintKeyRange(10, 30), MakeUintKeyRange(70, 90)};
        for (int index = 0; index < 2; ++index) {
            auto store = MakeStore(MakeUintKeyRange(1 + 50 * index, 51 + 50 * index), /*bucketCount*/ 1, backend);
            WaitFor(store->Init())
                .ThrowOnError();
            store->StartNewPass(/*finalPass*/ index == 0 ? leftFinal : !leftFinal);
            store->MarkBuffered(committed[index], TSystemTimestamp(100 + index));
            store->MarkCommitted(committed[index]);
            store->Sync(/*transaction*/ nullptr);
        }

        const auto writesBefore = backend->GetWriteCount();
        const auto deletesBefore = backend->GetDeleteCount();
        auto merged = MakeStore(MakeUintKeyRange(1, 101), /*bucketCount*/ 2, backend);
        WaitFor(merged->Init())
            .ThrowOnError();
        EXPECT_FALSE(merged->IsCurrentPassFinal());
        EXPECT_FALSE(merged->IsAllCommitted());
        EXPECT_FALSE(merged->HasCurrentPassSweptNothing());
        EXPECT_EQ(GetCommittedRanges(merged), committed);
        for (const auto& bucket : merged->GetBuckets()) {
            for (const auto& slot : bucket.Intervals) {
                EXPECT_FALSE(slot.Interval->FinalPass);
                if (slot.State == TKeyVisitorStore::EIntervalState::Committed) {
                    EXPECT_EQ(slot.Interval->PassStartedAt,
                        TSystemTimestamp(slot.Interval->Lower == MakeUintKey(10) ? 100 : 101));
                }
            }
        }
        EXPECT_EQ(backend->GetWriteCount(), writesBefore);
        EXPECT_EQ(backend->GetDeleteCount(), deletesBefore);

        merged->Sync(/*transaction*/ nullptr);
        EXPECT_EQ(backend->GetWriteCount(), writesBefore + 2);
        EXPECT_EQ(backend->GetDeleteCount(), deletesBefore + 2);
        EXPECT_EQ(GetPersistedRanges(backend), committed);
        auto rows = WaitFor(backend->ReadAll({.ComputationId = ComputationId}))
            .ValueOrThrow();
        for (const auto& [_, value] : rows) {
            auto interval = NYTree::ConvertTo<TKeyVisitorIntervalPtr>(value);
            EXPECT_FALSE(interval->FinalPass);
            EXPECT_EQ(interval->PassStartedAt,
                TSystemTimestamp(interval->Lower == MakeUintKey(10) ? 100 : 101));
        }

        merged->Sync(/*transaction*/ nullptr);
        EXPECT_EQ(backend->GetWriteCount(), writesBefore + 2);
        EXPECT_EQ(backend->GetDeleteCount(), deletesBefore + 2);
        auto restored = MakeStore(MakeUintKeyRange(1, 101), /*bucketCount*/ 2, backend);
        WaitFor(restored->Init())
            .ThrowOnError();
        EXPECT_FALSE(restored->IsCurrentPassFinal());
        EXPECT_EQ(GetCommittedRanges(restored), committed);
        EXPECT_EQ(restored->GetMinPassStartedAt(), TSystemTimestamp(100));
    }
}

TEST_F(TKeyVisitorStoreTest, IntervalSplitCarriesFinalFlag)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();
    store->StartNewPass(/*finalPass*/ true);

    // Commit a middle slice → Pending / Committed / Pending; all three must
    // inherit FinalPass=true from the parent.
    store->MarkBuffered(MakeUintKeyRange(40, 60), TSystemTimestamp(100));
    store->MarkCommitted(MakeUintKeyRange(40, 60));

    const auto& intervals = store->GetBuckets().at(0).Intervals;
    ASSERT_EQ(intervals.size(), 3u);
    for (const auto& slot : intervals) {
        EXPECT_TRUE(slot.Interval->FinalPass)
            << "interval [" << NYson::ConvertToYsonString(slot.Interval->Lower).ToString()
            << ";" << NYson::ConvertToYsonString(slot.Interval->Upper).ToString()
            << ") lost FinalPass after split";
    }
}

TEST_F(TKeyVisitorStoreTest, OpenLeftPersistsOnlyUpperRow)
{
    auto backend = MakeBackend();
    auto store = MakeStore(TKeyRange{MinKey(), MakeUintKey(100)}, /*bucketCount*/ 1, backend);
    WaitFor(store->Init()).ThrowOnError();

    store->MarkCommitted(TKeyRange{MinKey(), MakeUintKey(50)});
    store->Sync(/*transaction*/ nullptr);

    auto rows = WaitFor(backend->ReadAll({.ComputationId = ComputationId})).ValueOrThrow();
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_EQ(rows[0].first.Key, MakeUintKey(50));
    EXPECT_FALSE(rows[0].first.IsLower);
}

TEST_F(TKeyVisitorStoreTest, OpenRightPersistsOnlyLowerRow)
{
    auto backend = MakeBackend();
    auto store = MakeStore(TKeyRange{MakeUintKey(0), MaxKey()}, /*bucketCount*/ 1, backend);
    WaitFor(store->Init()).ThrowOnError();

    store->MarkCommitted(TKeyRange{MakeUintKey(50), MaxKey()});
    store->Sync(/*transaction*/ nullptr);

    auto rows = WaitFor(backend->ReadAll({.ComputationId = ComputationId})).ValueOrThrow();
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_EQ(rows[0].first.Key, MakeUintKey(50));
    EXPECT_TRUE(rows[0].first.IsLower);
}

TEST_F(TKeyVisitorStoreTest, InitRestoresFromPersistedRows)
{
    auto backend = MakeBackend();
    {
        auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
        WaitFor(store->Init()).ThrowOnError();
        store->MarkCommitted(MakeUintKeyRange(20, 80));
        store->Sync(/*transaction*/ nullptr);
    }

    auto restored = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(restored->Init()).ThrowOnError();

    EXPECT_EQ(GetCommittedRanges(restored), std::vector<TKeyRange>({MakeUintKeyRange(20, 80)}));
    auto continuation = restored->GetNextRange();
    ASSERT_TRUE(continuation);
    EXPECT_EQ(*continuation, MakeUintKeyRange(80, 100));
    restored->MarkBuffered(*continuation, TSystemTimestamp(100));
    EXPECT_FALSE(restored->GetNextRange());
    restored->MarkCommitted(*continuation);
    EXPECT_EQ(restored->GetNextRange(), std::optional(MakeUintKeyRange(1, 20)));
}

TEST_F(TKeyVisitorStoreTest, MarkCommittedAcrossMultipleBuckets)
{
    auto backend = MakeBackend();
    // 4 buckets over [10; 110) split evenly: [10;35), [35;60), [60;85), [85;110).
    auto store = MakeStore(MakeUintKeyRange(10, 110), /*bucketCount*/ 4, backend);
    WaitFor(store->Init()).ThrowOnError();

    // Range straddles buckets 1, 2, and partially bucket 3.
    store->MarkCommitted(MakeUintKeyRange(40, 90));

    const auto& buckets = store->GetBuckets();
    ASSERT_EQ(buckets.size(), 4u);
    // Bucket 0 untouched.
    ASSERT_EQ(buckets[0].Intervals.size(), 1u);
    EXPECT_EQ(buckets[0].Intervals.front().State, TKeyVisitorStore::EIntervalState::Pending);
    // Bucket 1: Free [35;40), Processed [40;60).
    ASSERT_EQ(buckets[1].Intervals.size(), 2u);
    EXPECT_EQ(buckets[1].Intervals[0].State, TKeyVisitorStore::EIntervalState::Pending);
    EXPECT_EQ(buckets[1].Intervals[1].State, TKeyVisitorStore::EIntervalState::Committed);
    EXPECT_EQ(buckets[1].Intervals[1].Interval->Lower, MakeUintKey(40));
    EXPECT_EQ(buckets[1].Intervals[1].Interval->Upper, MakeUintKey(60));
    // Bucket 2: Processed [60;85).
    ASSERT_EQ(buckets[2].Intervals.size(), 1u);
    EXPECT_EQ(buckets[2].Intervals.front().State, TKeyVisitorStore::EIntervalState::Committed);
    // Bucket 3: Processed [85;90), Free [90;110).
    ASSERT_EQ(buckets[3].Intervals.size(), 2u);
    EXPECT_EQ(buckets[3].Intervals[0].State, TKeyVisitorStore::EIntervalState::Committed);
    EXPECT_EQ(buckets[3].Intervals[0].Interval->Upper, MakeUintKey(90));
    EXPECT_EQ(buckets[3].Intervals[1].State, TKeyVisitorStore::EIntervalState::Pending);

    store->Sync(/*transaction*/ nullptr);
    // No cross-bucket merging: each bucket's Processed interval contributes
    // two rows on its own. Buckets 1, 2, 3 → 6 rows total.
    EXPECT_EQ(backend->GetRowCount(), 6);
}

TEST_F(TKeyVisitorStoreTest, InitAddsOnlyMissingFrontsInPendingCoverage)
{
    auto backend = MakeBackend();
    auto original = MakeStore(MakeUintKeyRange(10, 110), /*bucketCount*/ 1, backend);
    WaitFor(original->Init())
        .ThrowOnError();
    original->MarkCommitted(MakeUintKeyRange(20, 50));
    original->MarkCommitted(MakeUintKeyRange(70, 100));
    original->Sync(/*transaction*/ nullptr);

    auto store = MakeStore(MakeUintKeyRange(10, 110), /*bucketCount*/ 5, backend);
    WaitFor(store->Init())
        .ThrowOnError();
    ASSERT_EQ(store->GetBuckets().size(), 5u);
    EXPECT_EQ(CountIntervals(store, TKeyVisitorStore::EIntervalState::Committed), 2);
    EXPECT_EQ(GetCommittedRanges(store), GetCommittedRanges(original));

    std::vector<TKeyRange> scanned;
    while (auto range = store->GetNextRange()) {
        scanned.push_back(*range);
        store->MarkBuffered(*range, TSystemTimestamp(100));
    }

    EXPECT_EQ(scanned.size(), 5u);
    EXPECT_EQ(UniteRanges(scanned), SubtractRanges({MakeUintKeyRange(10, 110)}, GetCommittedRanges(original)));
    EXPECT_FALSE(TestRangeOverlaps(scanned));
}

TEST_F(TKeyVisitorStoreTest, ScannedFractionTracksProgress)
{
    auto store = MakeStore(MakeUintKeyRange(0, 100), /*bucketCount*/ 1, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();
    EXPECT_DOUBLE_EQ(store->GetScannedFraction(), 0.0);

    store->MarkBuffered(MakeUintKeyRange(0, 25), TSystemTimestamp(100));
    EXPECT_DOUBLE_EQ(store->GetScannedFraction(), 0.25);

    store->MarkCommitted(MakeUintKeyRange(0, 25));
    store->MarkBuffered(MakeUintKeyRange(25, 75), TSystemTimestamp(200));
    EXPECT_DOUBLE_EQ(store->GetScannedFraction(), 0.75);
}

TEST_F(TKeyVisitorStoreTest, IsRemoteStateEmptyMirrorsBackend)
{
    auto backend = MakeBackend();
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(store->Init()).ThrowOnError();
    EXPECT_TRUE(store->IsRemoteStateEmpty());

    store->MarkCommitted(MakeUintKeyRange(1, 100));
    store->Sync(/*transaction*/ nullptr);
    EXPECT_FALSE(store->IsRemoteStateEmpty());

    store->Reset();
    store->Sync(/*transaction*/ nullptr);
    EXPECT_TRUE(store->IsRemoteStateEmpty());
}

TEST_F(TKeyVisitorStoreTest, GetMinPassStartedAtNulloptWhenAllPending)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 2, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();
    EXPECT_EQ(store->GetMinPassStartedAt(), std::nullopt);
}

TEST_F(TKeyVisitorStoreTest, GetMinPassStartedAtTakesEarliestStamp)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();

    store->MarkBuffered(MakeUintKeyRange(1, 30), TSystemTimestamp(500));
    store->MarkBuffered(MakeUintKeyRange(30, 60), TSystemTimestamp(300));
    store->MarkBuffered(MakeUintKeyRange(60, 100), TSystemTimestamp(700));

    // CoalesceInplace merges the three same-state intervals into one with
    // PassStartedAt = min(500, 300, 700) = 300.
    auto stamp = store->GetMinPassStartedAt();
    ASSERT_TRUE(stamp);
    EXPECT_EQ(stamp->Underlying(), 300u);
}

TEST_F(TKeyVisitorStoreTest, MarkCommittedPreservesPassStartedAt)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, MakeBackend());
    WaitFor(store->Init()).ThrowOnError();

    store->MarkBuffered(MakeUintKeyRange(1, 50), TSystemTimestamp(400));
    store->MarkCommitted(MakeUintKeyRange(1, 50));
    auto stamp = store->GetMinPassStartedAt();
    ASSERT_TRUE(stamp);
    EXPECT_EQ(stamp->Underlying(), 400u);
}

TEST_F(TKeyVisitorStoreTest, PassStartedAtSurvivesRestart)
{
    auto backend = MakeBackend();
    {
        auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
        WaitFor(store->Init()).ThrowOnError();
        store->MarkBuffered(MakeUintKeyRange(1, 50), TSystemTimestamp(1234));
        store->MarkCommitted(MakeUintKeyRange(1, 50));
        store->Sync(/*transaction*/ nullptr);
    }

    auto restored = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(restored->Init()).ThrowOnError();
    auto stamp = restored->GetMinPassStartedAt();
    ASSERT_TRUE(stamp);
    EXPECT_EQ(stamp->Underlying(), 1234u);
}

TEST_F(TKeyVisitorStoreTest, ResetClearsPersistedAfterSync)
{
    auto backend = MakeBackend();
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(store->Init()).ThrowOnError();
    store->MarkCommitted(MakeUintKeyRange(10, 50));
    store->Sync(/*transaction*/ nullptr);
    EXPECT_EQ(backend->GetRowCount(), 2);

    store->Reset();
    EXPECT_EQ(CountIntervals(store, TKeyVisitorStore::EIntervalState::Pending), 1);

    store->Sync(/*transaction*/ nullptr);
    EXPECT_EQ(backend->GetRowCount(), 0);
}

// Regression: filter on Init must NOT load the neighbour partition's edge rows.
// Adjacent partitions share the boundary key B: the lower partition writes
// (Key=B, IsLower=false), the upper one writes (Key=B, IsLower=true). If both
// load each other's edge rows the Sync diff turns them into DELETE+WRITE on
// the same primary key and the two transactions race-conflict.
TEST_F(TKeyVisitorStoreTest, InitDoesNotLoadNeighbourPartitionEdgeRows)
{
    auto backend = MakeBackend();
    // Lower neighbour: partition [10; 100). It commits all of it so the
    // upper-bound row (Key=100, IsLower=false) is persisted.
    {
        auto lower = MakeStore(MakeUintKeyRange(10, 100), /*bucketCount*/ 1, backend);
        WaitFor(lower->Init()).ThrowOnError();
        lower->MarkCommitted(MakeUintKeyRange(10, 100));
        lower->Sync(/*transaction*/ nullptr);
    }
    // Upper neighbour: partition [100; 200). Commits all of it: writes
    // (Key=100, IsLower=true) and (Key=200, IsLower=false).
    {
        auto upper = MakeStore(MakeUintKeyRange(100, 200), /*bucketCount*/ 1, backend);
        WaitFor(upper->Init()).ThrowOnError();
        upper->MarkCommitted(MakeUintKeyRange(100, 200));
        upper->Sync(/*transaction*/ nullptr);
    }
    // 4 rows: (10, true)+(100, false) from lower, (100, true)+(200, false)
    // from upper. The two (Key=100, *) rows have distinct IsLower so they
    // are distinct primary keys — that is exactly what the half-open filter
    // must preserve.
    ASSERT_EQ(backend->GetRowCount(), 4);

    // Re-init the lower partition: it must see ONLY its own (Key=100, IsLower=false)
    // — not the upper's (Key=100, IsLower=true). Re-syncing without any new
    // coverage must be a no-op (no DELETE/WRITE mutations).
    auto reopened = MakeStore(MakeUintKeyRange(10, 100), /*bucketCount*/ 1, backend);
    WaitFor(reopened->Init()).ThrowOnError();
    const auto& intervals = reopened->GetBuckets()[0].Intervals;
    ASSERT_EQ(intervals.size(), 1u);
    EXPECT_EQ(intervals[0].State, TKeyVisitorStore::EIntervalState::Committed);
    EXPECT_EQ(intervals[0].Interval->Lower, MakeUintKey(10));
    EXPECT_EQ(intervals[0].Interval->Upper, MakeUintKey(100));

    const auto writesBefore = backend->GetWriteCount();
    const auto deletesBefore = backend->GetDeleteCount();
    reopened->Sync(/*transaction*/ nullptr);
    EXPECT_EQ(backend->GetWriteCount(), writesBefore) << "must not re-write the boundary row";
    EXPECT_EQ(backend->GetDeleteCount(), deletesBefore) << "must not delete the neighbour's lower-row";
    EXPECT_EQ(backend->GetRowCount(), 4) << "all four persisted rows survive untouched";
}

TEST_F(TKeyVisitorStoreTest, PersistedIntervalBoundsFollowCoalescing)
{
    auto backend = MakeBackend();
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(store->Init())
        .ThrowOnError();
    store->MarkBuffered(MakeUintKeyRange(10, 20), TSystemTimestamp(100));
    store->MarkCommitted(MakeUintKeyRange(10, 20));
    store->Sync(/*transaction*/ nullptr);

    store->MarkBuffered(MakeUintKeyRange(20, 30), TSystemTimestamp(200));
    store->MarkCommitted(MakeUintKeyRange(20, 30));
    store->Sync(/*transaction*/ nullptr);

    auto rows = WaitFor(backend->ReadAll({.ComputationId = ComputationId}))
        .ValueOrThrow();
    ASSERT_EQ(rows.size(), 2u);
    for (const auto& [key, value] : rows) {
        auto interval = NYTree::ConvertTo<TKeyVisitorIntervalPtr>(value);
        EXPECT_EQ(interval->Lower, MakeUintKey(10));
        EXPECT_EQ(interval->Upper, MakeUintKey(30));
    }
}

TEST_F(TKeyVisitorStoreTest, CoalescedOpenEndedCoverageSurvivesRestart)
{
    auto backend = MakeBackend();
    TKeyRange range{MakeUintKey(10), MaxKey()};
    auto store = MakeStore(range, /*bucketCount*/ 1, backend);
    WaitFor(store->Init())
        .ThrowOnError();
    store->MarkBuffered(MakeUintKeyRange(10, 20), TSystemTimestamp(100));
    store->MarkCommitted(MakeUintKeyRange(10, 20));
    store->Sync(/*transaction*/ nullptr);

    TKeyRange tail{MakeUintKey(20), MaxKey()};
    store->MarkBuffered(tail, TSystemTimestamp(200));
    store->MarkCommitted(tail);
    ASSERT_TRUE(store->IsAllCommitted());
    store->Sync(/*transaction*/ nullptr);

    auto resumed = MakeStore(range, /*bucketCount*/ 1, backend);
    WaitFor(resumed->Init())
        .ThrowOnError();
    EXPECT_TRUE(resumed->IsAllCommitted());
}

TEST_F(TKeyVisitorStoreTest, InheritedInteriorEndpointSurvivesNarrowRepartition)
{
    auto backend = MakeBackend();
    const auto partition = MakeUintKeyRange(1, 101);
    auto original = MakeStore(partition, /*bucketCount*/ 2, backend);
    WaitFor(original->Init())
        .ThrowOnError();
    original->MarkCurrentPassFinal();
    original->MarkBuffered(MakeUintKeyRange(20, 80), TSystemTimestamp(42));
    original->MarkCommitted(MakeUintKeyRange(20, 80));
    original->Sync(/*transaction*/ nullptr);
    ASSERT_EQ(backend->GetRowCount(), 4);

    auto resumed = MakeStore(partition, /*bucketCount*/ 2, backend);
    WaitFor(resumed->Init())
        .ThrowOnError();
    resumed->Sync(/*transaction*/ nullptr);

    // Only the inherited endpoint at 51 lies inside this new partition.
    auto narrowed = MakeStore(MakeUintKeyRange(40, 60), /*bucketCount*/ 2, backend);
    WaitFor(narrowed->Init())
        .ThrowOnError();
    EXPECT_TRUE(narrowed->IsAllCommitted());
    EXPECT_FALSE(narrowed->GetNextRange());
    EXPECT_TRUE(narrowed->IsCurrentPassFinal());
    EXPECT_EQ(narrowed->GetMinPassStartedAt(), TSystemTimestamp(42));
}

TEST_F(TKeyVisitorStoreTest, BufferedContinuationsDelayFreshStartsUntilDrained)
{
    auto backend = MakeBackend();
    auto original = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(original->Init())
        .ThrowOnError();
    original->StartNewPass(/*finalPass*/ true);
    for (const auto& range : {MakeUintKeyRange(20, 30), MakeUintKeyRange(60, 70)}) {
        original->MarkBuffered(range, TSystemTimestamp(42));
        original->MarkCommitted(range);
    }

    original->Sync(/*transaction*/ nullptr);

    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 2, backend);
    WaitFor(store->Init())
        .ThrowOnError();
    ASSERT_TRUE(store->IsCurrentPassFinal());
    std::vector<TKeyRange> buffered;
    for (const auto& expected : {MakeUintKeyRange(30, 60), MakeUintKeyRange(70, 100)}) {
        auto range = store->GetNextRange();
        ASSERT_TRUE(range);
        EXPECT_EQ(*range, expected);
        store->MarkBuffered(*range, TSystemTimestamp(100));
        buffered.push_back(*range);
    }

    EXPECT_FALSE(store->GetNextRange());
    EXPECT_FALSE(store->IsAllCommitted());
    store->Sync(/*transaction*/ nullptr);
    EXPECT_EQ(GetPersistedRanges(backend), GetCommittedRanges(original));

    store->MarkCommitted(buffered.front());
    EXPECT_EQ(store->GetNextRange(), std::optional(MakeUintKeyRange(1, 20)));
    auto resumed = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 2, backend);
    WaitFor(resumed->Init())
        .ThrowOnError();
    EXPECT_TRUE(resumed->IsCurrentPassFinal());
    EXPECT_FALSE(resumed->IsAllCommitted());
    EXPECT_EQ(resumed->GetMinPassStartedAt(), TSystemTimestamp(42));
    EXPECT_EQ(resumed->GetNextRange(), std::optional(MakeUintKeyRange(30, 60)));

    store->MarkBuffered(MakeUintKeyRange(1, 20), TSystemTimestamp(101));
    store->MarkCommitted(buffered.back());
    EXPECT_FALSE(store->IsAllCommitted());
    store->MarkCommitted(MakeUintKeyRange(1, 20));
    EXPECT_TRUE(store->IsAllCommitted());
}

TEST_F(TKeyVisitorStoreTest, CompletedTailDoesNotCountAsContinuation)
{
    auto backend = MakeBackend();
    auto original = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(original->Init())
        .ThrowOnError();
    original->MarkCommitted(MakeUintKeyRange(20, 30));
    original->MarkCommitted(MakeUintKeyRange(70, 100));
    original->Sync(/*transaction*/ nullptr);

    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 3, backend);
    WaitFor(store->Init())
        .ThrowOnError();
    int fronts = 0;
    while (auto range = store->GetNextRange()) {
        ++fronts;
        store->MarkBuffered(*range, TSystemTimestamp(100));
    }

    EXPECT_EQ(fronts, 3);
    EXPECT_FALSE(store->IsAllCommitted());
}

TEST_F(TKeyVisitorStoreTest, ContinuationPrecedesLeadingPendingFragment)
{
    auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, MakeBackend());
    WaitFor(store->Init())
        .ThrowOnError();
    store->MarkCommitted(MakeUintKeyRange(20, 30));
    EXPECT_EQ(store->GetNextRange(), std::optional(MakeUintKeyRange(30, 100)));
    store->MarkBuffered(MakeUintKeyRange(30, 100), TSystemTimestamp(100));
    EXPECT_EQ(store->GetNextRange(), std::optional(MakeUintKeyRange(1, 20)));
}

TEST_F(TKeyVisitorStoreTest, FullSentinelFinalCoverageSurvivesRepeatedRestart)
{
    auto backend = MakeBackend();
    auto store = MakeStore(UniversalKeyRange(), /*bucketCount*/ 8, backend);
    WaitFor(store->Init())
        .ThrowOnError();
    store->StartNewPass(/*finalPass*/ true);
    store->MarkBuffered(UniversalKeyRange(), TSystemTimestamp(42));
    store->MarkCommitted(UniversalKeyRange());
    store->Sync(/*transaction*/ nullptr);
    ASSERT_GT(backend->GetRowCount(), 0);

    for (int restart = 0; restart < 2; ++restart) {
        auto resumed = MakeStore(UniversalKeyRange(), /*bucketCount*/ 8, backend);
        WaitFor(resumed->Init())
            .ThrowOnError();
        EXPECT_TRUE(resumed->IsAllCommitted());
        EXPECT_TRUE(resumed->IsCurrentPassFinal());
        EXPECT_EQ(resumed->GetMinPassStartedAt(), TSystemTimestamp(42));
        EXPECT_FALSE(resumed->GetNextRange());
        resumed->Sync(/*transaction*/ nullptr);
        EXPECT_GT(backend->GetRowCount(), 0);
    }
}

TEST_F(TKeyVisitorStoreTest, NewPassRestoresUniformGeometry)
{
    auto backend = MakeBackend();
    auto original = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
    WaitFor(original->Init())
        .ThrowOnError();
    for (ui64 lower : {10, 30, 50, 70}) {
        original->MarkCommitted(MakeUintKeyRange(lower, lower + 1));
    }

    original->Sync(/*transaction*/ nullptr);
    auto resumed = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 2, backend);
    WaitFor(resumed->Init())
        .ThrowOnError();
    EXPECT_GT(resumed->GetBuckets().size(), 2u);
    resumed->StartNewPass(/*finalPass*/ false);
    EXPECT_EQ(resumed->GetBuckets().size(), 2u);
    EXPECT_TRUE(resumed->HasCurrentPassSweptNothing());
    EXPECT_FALSE(resumed->IsCurrentPassFinal());
    EXPECT_EQ(resumed->GetNextRange(), std::optional(MakeUintKeyRange(1, 51)));
    resumed->Reset();
    EXPECT_EQ(resumed->GetNextRange(), std::optional(MakeUintKeyRange(1, 51)));
}

TEST_F(TKeyVisitorStoreTest, UnsplittablePendingGapPreservesMultiColumnBounds)
{
    auto backend = MakeBackend();
    TKeyRange partition{MakeKey(ui64(10), 1u), MakeKey(ui64(10), 9u)};
    auto original = MakeStore(partition, /*bucketCount*/ 1, backend);
    WaitFor(original->Init())
        .ThrowOnError();
    TKeyRange committed{MakeKey(ui64(10), 3u), MakeKey(ui64(10), 5u)};
    original->MarkCommitted(committed);
    original->Sync(/*transaction*/ nullptr);
    auto resumed = MakeStore(partition, /*bucketCount*/ 8, backend);
    WaitFor(resumed->Init())
        .ThrowOnError();
    EXPECT_EQ(resumed->GetBuckets().size(), 2u);
    std::vector<TKeyRange> scanned;
    while (auto range = resumed->GetNextRange()) {
        EXPECT_LT(range->Lower, range->Upper);
        scanned.push_back(*range);
        resumed->MarkBuffered(*range, TSystemTimestamp(100));
        resumed->MarkCommitted(*range);
    }

    EXPECT_EQ(UniteRanges(scanned), SubtractRanges({partition}, {committed}));
    EXPECT_TRUE(resumed->IsAllCommitted());
}

TEST_F(TKeyVisitorStoreTest, InternalContinuationsPrecedeEdgesUntilConsumed)
{
    for (ui64 firstLower : {1, 5}) {
        SCOPED_TRACE(firstLower);
        auto backend = MakeBackend();
        auto original = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 1, backend);
        WaitFor(original->Init())
            .ThrowOnError();
        original->StartNewPass(/*finalPass*/ true);
        for (const auto& range : {MakeUintKeyRange(firstLower, 10), MakeUintKeyRange(20, 30), MakeUintKeyRange(40, 50)}) {
            original->MarkBuffered(range, TSystemTimestamp(42));
            original->MarkCommitted(range);
        }

        original->Sync(/*transaction*/ nullptr);
        auto store = MakeStore(MakeUintKeyRange(1, 100), /*bucketCount*/ 2, backend);
        WaitFor(store->Init())
            .ThrowOnError();
        for (const auto& expected : {MakeUintKeyRange(10, 20), MakeUintKeyRange(30, 40)}) {
            auto range = store->GetNextRange();
            ASSERT_EQ(range, std::optional(expected));
            store->MarkBuffered(*range, TSystemTimestamp(100));
        }

        EXPECT_FALSE(store->GetNextRange());
        store->Sync(/*transaction*/ nullptr);
        EXPECT_EQ(GetPersistedRanges(backend), GetCommittedRanges(original));
        store->MarkCommitted(MakeUintKeyRange(10, 20));
        auto edge = store->GetNextRange();
        ASSERT_EQ(edge, std::optional(MakeUintKeyRange(50, 100)));
        store->MarkBuffered(*edge, TSystemTimestamp(101));
        store->MarkCommitted(*edge);
        store->MarkCommitted(MakeUintKeyRange(30, 40));
        while (auto range = store->GetNextRange()) {
            EXPECT_EQ(*range, MakeUintKeyRange(1, firstLower));
            store->MarkBuffered(*range, TSystemTimestamp(102));
            store->MarkCommitted(*range);
        }

        EXPECT_TRUE(store->IsAllCommitted());
        EXPECT_TRUE(store->IsCurrentPassFinal());
        EXPECT_EQ(store->GetMinPassStartedAt(), TSystemTimestamp(42));
    }
}

TEST_F(TKeyVisitorStoreTest, SplitMergeCompactsCompletedInteriorCuts)
{
    auto backend = MakeBackend();
    const auto partition = MakeUintKeyRange(1, 1'025);
    for (int index = 0; index < 64; ++index) {
        auto range = MakeUintKeyRange(1 + index * 16, 1 + (index + 1) * 16);
        auto store = MakeStore(range, /*bucketCount*/ 4, backend);
        WaitFor(store->Init())
            .ThrowOnError();
        store->StartNewPass(/*finalPass*/ true);
        range.Lower = std::max(range.Lower, MakeUintKey(9));
        range.Upper = std::min(range.Upper, MakeUintKey(1'017));
        store->MarkBuffered(range, TSystemTimestamp(42 + index));
        store->MarkCommitted(range);
        store->Sync(/*transaction*/ nullptr);
    }

    ASSERT_GT(backend->GetRowCount(), 400);
    for (int restart = 0; restart < 3; ++restart) {
        auto merged = MakeStore(partition, /*bucketCount*/ 4, backend);
        WaitFor(merged->Init())
            .ThrowOnError();
        EXPECT_EQ(GetCommittedRanges(merged), std::vector<TKeyRange>{MakeUintKeyRange(9, 1'017)});
        EXPECT_EQ(merged->GetMinPassStartedAt(), TSystemTimestamp(42));
        EXPECT_TRUE(merged->IsCurrentPassFinal());
        merged->Sync(/*transaction*/ nullptr);
        EXPECT_EQ(backend->GetRowCount(), 8);
        EXPECT_EQ(GetPersistedRanges(backend), std::vector<TKeyRange>{MakeUintKeyRange(9, 1'017)});
    }
}

TEST_F(TKeyVisitorStoreTest, UniformRepartitionChurnPreservesCoverageAcrossPasses)
{
    const auto fullRange = MakeUintKeyRange(1, 1'048'577);
    for (bool churn : {false, true}) {
        SCOPED_TRACE(churn);
        auto backend = MakeBackend();
        std::vector<TKeyRange> expected;
        for (int pass = 0; pass < 3; ++pass) {
            SCOPED_TRACE(pass);
            for (int count : {4, 8, 16, 8, 4, 2, 4, 8, 4, 2, 1}) {
                auto partitions = SplitPartitionRangeIntoBuckets(fullRange, churn ? count : 4);
                for (const auto& partition : partitions) {
                    auto store = MakeStore(partition, /*bucketCount*/ 4, backend);
                    WaitFor(store->Init())
                        .ThrowOnError();
                    for (int iteration = 0; iteration < 2; ++iteration) {
                        auto range = store->GetNextRange();
                        if (!range) {
                            break;
                        }

                        EXPECT_EQ(SubtractRanges({*range}, expected), std::vector<TKeyRange>{*range});
                        auto lower = *ExtractFirstUintFromKey(range->Lower);
                        range->Upper = std::min(range->Upper, MakeUintKey(lower + 1'024));
                        store->MarkBuffered(*range, TSystemTimestamp(100 + pass));
                        store->MarkCommitted(*range);
                        expected.push_back(*range);
                        expected = UniteRanges(std::move(expected));
                    }

                    store->Sync(/*transaction*/ nullptr);
                    EXPECT_EQ(GetPersistedRanges(backend), expected);
                    EXPECT_LE(backend->GetRowCount(), 512);
                }
            }

            auto merged = MakeStore(fullRange, /*bucketCount*/ 4, backend);
            WaitFor(merged->Init())
                .ThrowOnError();
            while (auto range = merged->GetNextRange()) {
                EXPECT_EQ(SubtractRanges({*range}, expected), std::vector<TKeyRange>{*range});
                merged->MarkBuffered(*range, TSystemTimestamp(100 + pass));
                merged->MarkCommitted(*range);
                expected.push_back(*range);
                expected = UniteRanges(std::move(expected));
            }

            EXPECT_TRUE(merged->IsAllCommitted());
            merged->Sync(/*transaction*/ nullptr);
            EXPECT_EQ(GetPersistedRanges(backend), std::vector<TKeyRange>{fullRange});
            EXPECT_EQ(backend->GetRowCount(), 8);
            merged->StartNewPass(/*finalPass*/ false);
            merged->Sync(/*transaction*/ nullptr);
            EXPECT_EQ(backend->GetRowCount(), 0);
            expected.clear();
        }
    }
}

TEST_F(TKeyVisitorStoreTest, PersistedRowsAcrossPaginationRetainEveryEndpoint)
{
    auto backend = MakeBackend();
    auto store = MakeStore(MakeUintKeyRange(1, 2'001), /*bucketCount*/ 1'000, backend);
    WaitFor(store->Init())
        .ThrowOnError();
    store->MarkBuffered(MakeUintKeyRange(1, 2'001), TSystemTimestamp(42));
    store->MarkCommitted(MakeUintKeyRange(1, 2'001));
    store->Sync(/*transaction*/ nullptr);
    ASSERT_EQ(backend->GetRowCount(), 2'000);
    auto rows = WaitFor(backend->ReadAll({.ComputationId = ComputationId}))
        .ValueOrThrow();
    EXPECT_EQ(rows.size(), 2'000u);
    auto restored = MakeStore(MakeUintKeyRange(1, 2'001), /*bucketCount*/ 1'000, backend);
    WaitFor(restored->Init())
        .ThrowOnError();
    EXPECT_TRUE(restored->IsAllCommitted());
    EXPECT_EQ(restored->GetMinPassStartedAt(), TSystemTimestamp(42));
}

TEST_F(TKeyVisitorStoreTest, MovingPartitionBoundsReuseInheritedFronts)
{
    auto backend = MakeBackend();
    auto original = MakeStore(MakeUintKeyRange(1, 1'000'000), /*bucketCount*/ 1, backend);
    WaitFor(original->Init())
        .ThrowOnError();
    std::vector<TKeyRange> expected;
    for (ui64 lower : {10'000, 60'000, 110'000, 160'000, 210'000, 260'000, 310'000, 360'000, 600'000, 640'000, 680'000, 720'000, 760'000, 800'000, 840'000, 880'000}) {
        auto range = MakeUintKeyRange(lower, lower + 1);
        original->MarkBuffered(range, TSystemTimestamp(42));
        original->MarkCommitted(range);
        expected.push_back(range);
    }

    original->Sync(/*transaction*/ nullptr);
    for (int round = 0; round < 100; ++round) {
        SCOPED_TRACE(round);
        const ui64 split = 500'000 + round * 100;
        for (const auto& partition : {MakeUintKeyRange(1, split), MakeUintKeyRange(split, 1'000'000)}) {
            auto store = MakeStore(partition, /*bucketCount*/ 8, backend);
            WaitFor(store->Init())
                .ThrowOnError();
            const auto inherited = expected;
            std::vector<int> advances(inherited.size(), 0);
            for (int front = 0; front < 8; ++front) {
                auto range = store->GetNextRange();
                ASSERT_TRUE(range);
                auto inheritedIt = std::find_if(inherited.begin(), inherited.end(), [&] (const auto& committed) {
                    return committed.Upper == range->Lower;
                });
                ASSERT_NE(inheritedIt, inherited.end()) << "opened a fresh island despite eight inherited fronts";
                auto index = std::distance(inherited.begin(), inheritedIt);
                ++advances[index];
                range->Upper = MakeUintKey(*ExtractFirstUintFromKey(range->Lower) + 1);
                expected[index].Upper = range->Upper;
                store->MarkBuffered(*range, TSystemTimestamp(100 + round));
                store->MarkCommitted(*range);
            }

            int inheritedCount = 0;
            for (int index = 0; index < std::ssize(inherited); ++index) {
                if (partition.Lower <= inherited[index].Lower && inherited[index].Upper < partition.Upper) {
                    ++inheritedCount;
                    EXPECT_EQ(advances[index], 1);
                }
            }
            EXPECT_EQ(inheritedCount, 8);

            store->Sync(/*transaction*/ nullptr);
        }

        EXPECT_LE(backend->GetRowCount(), 60);
        EXPECT_EQ(GetPersistedRanges(backend), expected);
    }

    for (const auto& partition : {MakeUintKeyRange(1, 509'900), MakeUintKeyRange(509'900, 1'000'000)}) {
        auto store = MakeStore(partition, /*bucketCount*/ 8, backend);
        WaitFor(store->Init())
            .ThrowOnError();
        while (auto range = store->GetNextRange()) {
            EXPECT_TRUE(SubtractRanges({*range}, expected) == std::vector<TKeyRange>{*range});
            expected.push_back(*range);
            expected = UniteRanges(std::move(expected));
            store->MarkBuffered(*range, TSystemTimestamp(1000));
            store->MarkCommitted(*range);
        }

        EXPECT_TRUE(store->IsAllCommitted());
        store->Sync(/*transaction*/ nullptr);
    }

    EXPECT_EQ(GetPersistedRanges(backend), std::vector<TKeyRange>{MakeUintKeyRange(1, 1'000'000)});
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
