#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/computation/key_visitor_store.h>

#include <yt/yt/flow/library/cpp/tables/unittests/mock/key_visitor_states.h>

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NFlow {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TKeyVisitorStoreTest
    : public ::testing::Test
{
protected:
    const NTables::TInMemoryKeyVisitorStatesPtr Backend_ = New<NTables::TInMemoryKeyVisitorStates>();
    const TDuration Period_ = TDuration::Seconds(100);

    TKeyVisitorStorePtr Open(TKeyRange range, int bucketCount, int now)
    {
        auto store = New<TKeyVisitorStore>(TComputationId("c"), TStreamId("s"), std::move(range), bucketCount, Backend_, NLogging::TLogger("Test"));
        WaitFor(store->Init(TInstant::Seconds(now), Period_))
            .ThrowOnError();
        return store;
    }

    i64 Ready(const TKeyVisitorStorePtr& store, int now) const
    {
        return store->EstimateDueVisitCount(TSystemTimestamp(now), Period_, TKeyVisitorStore::EProgress::Committed);
    }

    std::optional<TKeyRange> Next(const TKeyVisitorStorePtr& store, int now) const
    {
        return store->GetNextRange(TInstant::Seconds(now), Period_, [] (const TKeyRange&) {
            return true;
        });
    }

    void Process(const TKeyVisitorStorePtr& store, int lower, int upper, int now = 100) const
    {
        auto range = MakeUintKeyRange(lower, upper);
        store->MarkBuffered(range, TInstant::Seconds(now), Period_);
        store->MarkProcessed(range, upper - lower);
    }

    static void Persist(const TKeyVisitorStorePtr& store)
    {
        store->Sync(/*transaction*/ nullptr);
        store->Commit();
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TKeyVisitorStoreTest, ScanPlanCountsBufferedAndUnsyncedWorkAcrossBuckets)
{
    auto store = Open(MakeUintKeyRange(0, 100), /*bucketCount*/ 2, /*now*/ 100);
    auto due = [&] (int now) {
        return store->GetDueHashCount(TInstant::Seconds(now), Period_);
    };

    EXPECT_EQ(due(125), 25u);
    Process(store, /*lower*/ 0, /*upper*/ 40);
    EXPECT_EQ(due(125), 0u);
    EXPECT_EQ(due(150), 10u);
    auto page = MakeUintKeyRange(50, 60);
    store->MarkBuffered(page, TInstant::Seconds(150), Period_);
    EXPECT_EQ(due(150), 0u);
    store->MarkProcessed(page, /*keyCount*/ 10);
    EXPECT_EQ(due(151), 1u);

    EXPECT_EQ(due(200), 50u);
    EXPECT_EQ(due(210), 50u);
    Process(store, /*lower*/ 60, /*upper*/ 100, /*now*/ 210);
    EXPECT_EQ(due(210), 10u);
    EXPECT_EQ(due(260), 20u);
}

TEST_F(TKeyVisitorStoreTest, CommittedIslandsCountTowardsBucketVolume)
{
    const auto range = MakeUintKeyRange(0, 100);
    auto store = Open(range, /*bucketCount*/ 1, /*now*/ 100);
    Process(store, /*lower*/ 0, /*upper*/ 20);
    Process(store, /*lower*/ 70, /*upper*/ 90);
    Persist(store);
    EXPECT_EQ(Backend_->GetRowCount(), 2);

    store = Open(range, /*bucketCount*/ 1, /*now*/ 150);
    EXPECT_EQ(Ready(store, 150), 10);
    EXPECT_EQ(Next(store, 150), MakeUintKeyRange(20, 70));
    auto generatedDebt = [&] {
        return store->EstimateDueVisitCount(TSystemTimestamp(150), Period_, TKeyVisitorStore::EProgress::Generated);
    };
    EXPECT_EQ(generatedDebt(), 10);
    auto page = MakeUintKeyRange(20, 28);
    store->MarkBuffered(page, TInstant::Seconds(150), Period_);
    EXPECT_EQ(generatedDebt(), 2);
    EXPECT_EQ(Ready(store, 150), 10);
    EXPECT_EQ(Next(store, 150), MakeUintKeyRange(28, 70));
    store->MarkProcessed(page, /*keyCount*/ 8);
    EXPECT_EQ(generatedDebt(), 2);
    store->Sync(/*transaction*/ nullptr);
    EXPECT_EQ(generatedDebt(), 2);
    EXPECT_EQ(Ready(store, 150), 10);
    store->Commit();
    EXPECT_EQ(Ready(store, 150), 2);
}

TEST_F(TKeyVisitorStoreTest, SplitRetainsCommittedRoundAndRecomputesLocalLag)
{
    auto parent = Open(MakeUintKeyRange(0, 100), /*bucketCount*/ 1, /*now*/ 100);
    Process(parent, /*lower*/ 0, /*upper*/ 20);
    Persist(parent);
    parent.Reset();
    auto left = Open(MakeUintKeyRange(0, 50), /*bucketCount*/ 1, /*now*/ 160);
    Persist(left);
    auto right = Open(MakeUintKeyRange(50, 100), /*bucketCount*/ 1, /*now*/ 160);

    EXPECT_EQ(Ready(left, 160), 10);
    EXPECT_EQ(Ready(right, 160), 30);
    EXPECT_EQ(Next(left, 160), MakeUintKeyRange(20, 50));
    EXPECT_EQ(Next(right, 160), MakeUintKeyRange(50, 100));
    EXPECT_EQ(Next(left, 170), MakeUintKeyRange(20, 50));
    EXPECT_EQ(Next(right, 170), MakeUintKeyRange(50, 100));
    Persist(right);
    EXPECT_EQ(Backend_->GetRowCount(), 4);
}

TEST_F(TKeyVisitorStoreTest, SplitSpendsFinishedBucketsShareOnRemainingWork)
{
    auto parent = Open(MakeUintKeyRange(0, 400), /*bucketCount*/ 1, /*now*/ 100);
    Process(parent, /*lower*/ 0, /*upper*/ 100);
    Process(parent, /*lower*/ 200, /*upper*/ 300);
    Persist(parent);
    parent.Reset();

    const auto range = MakeUintKeyRange(0, 200);
    auto child = Open(range, /*bucketCount*/ 2, /*now*/ 160);
    EXPECT_EQ(Ready(child, 160), 20);
    EXPECT_EQ(Next(child, 160), MakeUintKeyRange(100, 200));
    Persist(child);
    child.Reset();

    auto writes = Backend_->GetWriteCount();
    child = Open(range, /*bucketCount*/ 2, /*now*/ 170);
    Persist(child);
    EXPECT_EQ(Backend_->GetWriteCount(), writes);
    EXPECT_EQ(Ready(child, 170), 40);
    EXPECT_EQ(Next(child, 170), MakeUintKeyRange(100, 200));
    Process(child, /*lower*/ 100, /*upper*/ 200);
    EXPECT_FALSE(Next(child, 199));
    EXPECT_EQ(Next(child, 200), MakeUintKeyRange(0, 100));
    Process(child, /*lower*/ 0, /*upper*/ 1, /*now*/ 200);
    EXPECT_EQ(Next(child, 200), MakeUintKeyRange(100, 200));
}

TEST_F(TKeyVisitorStoreTest, OldestRoundWinsBeforeProgressAndLeftmostRange)
{
    const auto whole = MakeUintKeyRange(0, 300);
    auto store = Open(whole, /*bucketCount*/ 3, /*now*/ 100);
    Process(store, /*lower*/ 0, /*upper*/ 100);
    Process(store, /*lower*/ 160, /*upper*/ 190);
    Process(store, /*lower*/ 200, /*upper*/ 300);
    Persist(store);

    store = Open(whole, /*bucketCount*/ 3, /*now*/ 200);
    EXPECT_EQ(Next(store, 200), MakeUintKeyRange(100, 160));
    Process(store, /*lower*/ 100, /*upper*/ 160, /*now*/ 200);
    EXPECT_FALSE(store->GetNextRange(TInstant::Seconds(200), Period_, [] (const TKeyRange& range) {
        return range.Lower != MakeUintKey(190);
    }));
    EXPECT_EQ(Next(store, 200), MakeUintKeyRange(190, 200));
    Process(store, /*lower*/ 190, /*upper*/ 200, /*now*/ 200);
    EXPECT_EQ(Next(store, 200), MakeUintKeyRange(0, 100));
}

TEST_F(TKeyVisitorStoreTest, ContinuesAReadablePageOfTheSameAgeWithoutNewQuota)
{
    auto store = Open(MakeUintKeyRange(0, 100), /*bucketCount*/ 1, /*now*/ 100);
    Process(store, /*lower*/ 50, /*upper*/ 60);
    EXPECT_EQ(store->GetNextRange(TInstant::Seconds(150), Period_, [] (const TKeyRange& range) {
        return range.Lower == MakeUintKey(60);
    }),
        MakeUintKeyRange(60, 100));
}

TEST_F(TKeyVisitorStoreTest, DistinguishesOneHashOfProgressAcrossWideBuckets)
{
    constexpr ui64 Width = ui64(1) << 62;
    auto store = Open(MakeUintKeyRange(0, 2 * Width), /*bucketCount*/ 2, /*now*/ 100);
    store->MarkBuffered(MakeUintKeyRange(0, Width / 2 + 1), TInstant::Seconds(150), Period_);
    store->MarkBuffered(MakeUintKeyRange(Width, Width + Width / 2), TInstant::Seconds(150), Period_);
    EXPECT_EQ(Next(store, 150), MakeUintKeyRange(Width + Width / 2, 2 * Width));
}

TEST_F(TKeyVisitorStoreTest, ComparesWholeHalvesIncludingBufferedPages)
{
    auto store = Open(MakeUintKeyRange(0, 400), /*bucketCount*/ 4, /*now*/ 100);
    Process(store, /*lower*/ 100, /*upper*/ 190);
    Process(store, /*lower*/ 200, /*upper*/ 225);
    Process(store, /*lower*/ 300, /*upper*/ 330);

    // The emptiest bucket is on the left, but the right half is behind (27.5% vs 45%).
    EXPECT_EQ(Next(store, 150), MakeUintKeyRange(225, 300));
    store->MarkBuffered(MakeUintKeyRange(225, 240), TInstant::Seconds(150), Period_);
    EXPECT_EQ(Next(store, 150), MakeUintKeyRange(330, 400));
    store->MarkBuffered(MakeUintKeyRange(330, 360), TInstant::Seconds(150), Period_);
    EXPECT_EQ(Next(store, 150), MakeUintKeyRange(0, 100));
}

TEST_F(TKeyVisitorStoreTest, ComparesFractionsForUnevenHalves)
{
    auto store = Open(MakeUintKeyRange(0, 300), /*bucketCount*/ 3, /*now*/ 100);
    Process(store, /*lower*/ 0, /*upper*/ 40);
    Process(store, /*lower*/ 100, /*upper*/ 135);
    Process(store, /*lower*/ 200, /*upper*/ 230);
    EXPECT_EQ(Next(store, 150), MakeUintKeyRange(230, 300));
}

TEST_F(TKeyVisitorStoreTest, HalfSpeedKeepsHalfAPeriodOfDebtAcrossRounds)
{
    const auto whole = MakeUintKeyRange(0, 100);
    auto store = Open(whole, /*bucketCount*/ 1, /*now*/ 100);
    Process(store, /*lower*/ 0, /*upper*/ 50);
    Persist(store);
    EXPECT_EQ(Ready(store, 199), 49);
    EXPECT_EQ(Ready(store, 200), 50);
    for (int start : {200, 300, 400}) {
        auto lower = start == 300 ? 0 : 50;
        EXPECT_EQ(Next(store, start), MakeUintKeyRange(lower, lower + 50));
        for (int step = 0; step < 5; ++step) {
            Process(store, lower, lower + 10, start + 20 * step);
            lower += 10;
            Persist(store);
            EXPECT_EQ(Ready(store, start + 20 * (step + 1)), 50);
        }
    }
}

TEST_F(TKeyVisitorStoreTest, OneVisitRetiresAllMissedRounds)
{
    const auto whole = MakeUintKeyRange(0, 100);
    auto store = Open(whole, /*bucketCount*/ 1, /*now*/ 100);
    Process(store, /*lower*/ 0, /*upper*/ 80);
    Persist(store);
    EXPECT_EQ(Ready(store, 399), 219);
    EXPECT_EQ(Ready(store, 400), 220);
    EXPECT_EQ(Next(store, 400), MakeUintKeyRange(80, 100));
    Process(store, /*lower*/ 80, /*upper*/ 100, /*now*/ 400);
    Persist(store);
    EXPECT_EQ(Ready(store, 400), 160);
    EXPECT_EQ(Next(store, 400), MakeUintKeyRange(0, 80));
    Process(store, /*lower*/ 0, /*upper*/ 80, /*now*/ 400);
    Persist(store);
    EXPECT_FALSE(Next(store, 499));
    EXPECT_EQ(Ready(store, 499), 0);
    EXPECT_EQ(Next(store, 500), whole);
}

TEST_F(TKeyVisitorStoreTest, BufferedPageRetainsGenerationRoundAcrossCommit)
{
    const auto whole = MakeUintKeyRange(0, 100);
    auto store = Open(whole, /*bucketCount*/ 1, /*now*/ 100);
    Process(store, /*lower*/ 0, /*upper*/ 50);
    Persist(store);
    auto page = MakeUintKeyRange(50, 100);
    store->MarkBuffered(page, TInstant::Seconds(199), Period_);
    Persist(store);
    EXPECT_EQ(Next(Open(whole, /*bucketCount*/ 1, /*now*/ 201), 201), page);
    EXPECT_EQ(Next(store, 201), MakeUintKeyRange(0, 50));
    store->MarkProcessed(page, /*keyCount*/ 50);
    Persist(store);
    EXPECT_EQ(Next(store, 201), whole);
    EXPECT_EQ(Ready(store, 201), 1);
}

TEST_F(TKeyVisitorStoreTest, PeriodChangeUsesAbsoluteRoundStarts)
{
    const auto whole = MakeUintKeyRange(0, 100);
    auto store = Open(whole, /*bucketCount*/ 1, /*now*/ 100);
    Process(store, /*lower*/ 0, /*upper*/ 80);
    Process(store, /*lower*/ 80, /*upper*/ 100, /*now*/ 200);
    Persist(store);
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto now = TInstant::Seconds(250);
        auto period = TDuration::Seconds(60);
        // Current starts at 240, previous at 180. The first 80 hashes missed two rounds.
        EXPECT_EQ(store->EstimateDueVisitCount(TSystemTimestamp(250), period, TKeyVisitorStore::EProgress::Committed), 176);
        EXPECT_EQ(store->GetNextRange(now, period, [] (const TKeyRange&) {
            return true;
        }),
            MakeUintKeyRange(0, 80));
        EXPECT_FALSE(store->GetNextRange(now, TDuration::Seconds(300), [] (const TKeyRange&) {
            return true;
        }));
        store = New<TKeyVisitorStore>(TComputationId("c"), TStreamId("s"), whole, /*bucketCount*/ 1, Backend_, NLogging::TLogger("Test"));
        WaitFor(store->Init(now, period))
            .ThrowOnError();
    }
}

TEST_F(TKeyVisitorStoreTest, MissingHistoryResumesFromCurrentPhase)
{
    auto store = Open(MakeUintKeyRange(0, 100), /*bucketCount*/ 1, /*now*/ 170);
    EXPECT_EQ(Next(store, 170), MakeUintKeyRange(70, 100));
    Persist(store);
    EXPECT_EQ(Next(store, 200), MakeUintKeyRange(70, 100));
}

TEST_F(TKeyVisitorStoreTest, DiscardsProgressWithoutCalendarRounds)
{
    auto lower = MakeUintKey(10);
    auto upper = MakeUintKey(45);
    // clang-format off
    auto value = NYTree::BuildYsonStringFluently()
        .BeginMap()
            .Item("lower").Value(lower)
            .Item("upper").Value(upper)
            .Item("pass_started_at").Value(120u)
        .EndMap();
    // clang-format on
    Backend_->Write(
        /*transaction*/ nullptr,
        {
            {{TComputationId("c"), TStreamId("s"), lower, true}, value},
            {{TComputationId("c"), TStreamId("s"), upper, false}, value},
        });
    auto store = Open(MakeUintKeyRange(10, 110), /*bucketCount*/ 1, /*now*/ 150);
    EXPECT_EQ(Next(store, 150), MakeUintKeyRange(60, 110));
    Process(store, /*lower*/ 60, /*upper*/ 70, /*now*/ 150);
    Persist(store);
    EXPECT_EQ(Backend_->GetRowCount(), 2);
    EXPECT_EQ(Next(Open(MakeUintKeyRange(10, 110), /*bucketCount*/ 1, /*now*/ 160), 160), MakeUintKeyRange(70, 110));
}

TEST_F(TKeyVisitorStoreTest, MixedMergeReopensFinishedRangesInOrdinaryRounds)
{
    auto left = Open(MakeUintKeyRange(0, 50), /*bucketCount*/ 1, /*now*/ 100);
    left->OnUpstreamCompleted(TInstant::Seconds(100), Period_, /*fullFinalPass*/ true, /*hasActiveScans*/ false);
    Process(left, /*lower*/ 0, /*upper*/ 50);
    Persist(left);
    auto right = Open(MakeUintKeyRange(50, 100), /*bucketCount*/ 1, /*now*/ 100);
    Process(right, /*lower*/ 50, /*upper*/ 100);
    Persist(right);

    for (int count : {1, 2}) {
        auto merged = Open(MakeUintKeyRange(0, 100), count, /*now*/ 150);
        EXPECT_FALSE(merged->IsFinalPassComplete());
        EXPECT_FALSE(Next(merged, 150));
        EXPECT_EQ(Next(merged, 200), MakeUintKeyRange(0, 100 / count));
    }
}

TEST_F(TKeyVisitorStoreTest, FinalSweepFollowsItsOwnPlanAcrossCalendarBoundary)
{
    auto store = Open(MakeUintKeyRange(0, 10'000), /*bucketCount*/ 2, /*now*/ 175);
    store->OnUpstreamCompleted(TInstant::Seconds(175), Period_, /*fullFinalPass*/ true, /*hasActiveScans*/ false);
    auto due = [&] (int now) {
        return store->GetDueHashCount(TInstant::Seconds(now), Period_);
    };
    EXPECT_EQ(due(175), 0u);
    EXPECT_EQ(due(176), 100u);
    Process(store, /*lower*/ 0, /*upper*/ 100, /*now*/ 176);
    EXPECT_EQ(due(176), 0u);
    store->MarkBuffered(MakeUintKeyRange(5000, 5100), TInstant::Seconds(177), Period_);
    EXPECT_EQ(due(177), 0u);
    EXPECT_EQ(due(200), 2300u);
    EXPECT_EQ(due(400), 9800u);
}

TEST_F(TKeyVisitorStoreTest, InPlaceCompletionWaitsForOutstandingPage)
{
    auto store = Open(MakeUintKeyRange(0, 100), /*bucketCount*/ 1, /*now*/ 100);
    Process(store, /*lower*/ 0, /*upper*/ 50);
    auto tail = MakeUintKeyRange(50, 100);
    store->MarkBuffered(tail, TInstant::Seconds(199), Period_);
    store->OnUpstreamCompleted(TInstant::Seconds(201), Period_, /*fullFinalPass*/ false, /*hasActiveScans*/ true);
    auto prefix = MakeUintKeyRange(0, 50);
    store->MarkBuffered(prefix, TInstant::Seconds(201), Period_);
    store->MarkProcessed(tail, /*keyCount*/ 50);
    EXPECT_FALSE(store->IsFinalPassComplete());
    Persist(store);
    auto restarted = Open(MakeUintKeyRange(0, 100), /*bucketCount*/ 1, /*now*/ 203);
    EXPECT_EQ(Next(restarted, 203), prefix);
    store->MarkProcessed(prefix, /*keyCount*/ 50);
    EXPECT_TRUE(store->IsFinalPassComplete());
}

TEST_F(TKeyVisitorStoreTest, LargeSnapshotSplitsAtRangeBoundariesAndRestoresFinalProgress)
{
    const std::string suffix(8_KB, 'a');
    const auto whole = MakeUintKeyRange(0, 1100);
    auto store = Open(whole, /*bucketCount*/ 1, /*now*/ 100);
    store->OnUpstreamCompleted(TInstant::Seconds(100), Period_, /*fullFinalPass*/ true, /*hasActiveScans*/ false);
    auto lower = whole.Lower;
    for (ui64 index = 1; index <= 1050; ++index) {
        auto upper = MakeKey(index, suffix);
        TKeyRange page{lower, upper};
        store->MarkBuffered(page, TInstant::Seconds(100 * index), Period_);
        store->MarkProcessed(page, /*keyCount*/ 1);
        lower = upper;
    }
    Persist(store);
    auto rows = WaitFor(Backend_->ReadAll({}))
        .ValueOrThrow();
    EXPECT_GT(rows.size(), 2u);
    for (const auto& [_, value] : rows) {
        EXPECT_LE(std::ssize(value.AsStringBuf()), NTableClient::MaxAnyValueLength);
    }
    store = Open(whole, /*bucketCount*/ 1, /*now*/ 110'000);
    const TKeyRange tail{lower, whole.Upper};
    EXPECT_EQ(Next(store, 110'000), tail);
    store->MarkBuffered(tail, TInstant::Seconds(110'000), Period_);
    store->MarkProcessed(tail, /*keyCount*/ 1);
    EXPECT_TRUE(store->IsFinalPassComplete());
}

TEST_F(TKeyVisitorStoreTest, RebuildAcrossPagesPreservesNeighborBoundaries)
{
    auto left = Open(MakeUintKeyRange(0, 1), /*bucketCount*/ 1, /*now*/ 100);
    auto right = Open(MakeUintKeyRange(601, 602), /*bucketCount*/ 1, /*now*/ 100);
    Persist(left);
    Persist(right);
    auto whole = MakeUintKeyRange(1, 601);
    auto parent = Open(whole, /*bucketCount*/ 600, /*now*/ 100);
    Process(parent, /*lower*/ 600, /*upper*/ 601);
    Persist(parent);
    EXPECT_EQ(Backend_->GetRowCount(), 1204);
    auto merged = Open(whole, /*bucketCount*/ 1, /*now*/ 150);
    EXPECT_EQ(Next(merged, 150), MakeUintKeyRange(1, 600));
    Persist(merged);
    EXPECT_EQ(Backend_->GetRowCount(), 6);
    EXPECT_EQ(Backend_->GetDeleteCount(), 1198);
}

TEST_F(TKeyVisitorStoreTest, RebuildsLocalBucketsAndMergesAllContributionsOnce)
{
    const auto whole = MakeUintKeyRange(0, 100);
    auto parent = Open(whole, /*bucketCount*/ 1, /*now*/ 100);
    Process(parent, /*lower*/ 0, /*upper*/ 20);
    Persist(parent);
    parent.Reset();
    auto split = Open(whole, /*bucketCount*/ 2, /*now*/ 160);
    EXPECT_EQ(Ready(split, 160), 40);
    EXPECT_FALSE(split->GetNextRange(TInstant::Seconds(160), Period_, [] (const TKeyRange&) {
        return false;
    }));
    EXPECT_EQ(Next(split, 160), MakeUintKeyRange(50, 100));
    EXPECT_EQ(split->GetNextRange(TInstant::Seconds(160), Period_, [] (const TKeyRange& range) {
        return range.Lower < MakeUintKey(50);
    }),
        MakeUintKeyRange(20, 50));
    Persist(split);
    const auto writesBeforeRestart = Backend_->GetWriteCount();
    split = Open(whole, /*bucketCount*/ 2, /*now*/ 161);
    Persist(split);
    EXPECT_EQ(Backend_->GetWriteCount(), writesBeforeRestart);
    Process(split, /*lower*/ 50, /*upper*/ 60);
    Persist(split);

    auto merged = Open(whole, /*bucketCount*/ 1, /*now*/ 168);
    EXPECT_EQ(Ready(merged, 168), 38);
    EXPECT_EQ(Next(merged, 168), MakeUintKeyRange(20, 50));
    Persist(merged);
    EXPECT_EQ(Backend_->GetRowCount(), 2);
    auto writes = Backend_->GetWriteCount();
    Persist(Open(whole, /*bucketCount*/ 1, /*now*/ 180));
    EXPECT_EQ(Backend_->GetWriteCount(), writes);
}

TEST_F(TKeyVisitorStoreTest, MatchingBucketAddsOnlyRealIntersectingVisits)
{
    const auto whole = MakeUintKeyRange(0, 100);
    auto outer = Open(whole, /*bucketCount*/ 1, /*now*/ 100);
    Process(outer, /*lower*/ 0, /*upper*/ 20);
    Persist(outer);
    outer.Reset();
    auto inner = Open(MakeUintKeyRange(25, 75), /*bucketCount*/ 1, /*now*/ 150);
    EXPECT_EQ(Ready(inner, 150), 0);
    Process(inner, /*lower*/ 30, /*upper*/ 40, /*now*/ 150);
    Persist(inner);
    inner.Reset();

    auto restored = Open(whole, /*bucketCount*/ 1, /*now*/ 160);
    EXPECT_EQ(Ready(restored, 160), 30);
    EXPECT_EQ(Next(restored, 160), MakeUintKeyRange(20, 30));
    Process(restored, /*lower*/ 20, /*upper*/ 30);
    EXPECT_EQ(Next(restored, 160), MakeUintKeyRange(40, 100));
    Persist(restored);
    EXPECT_EQ(Backend_->GetRowCount(), 2);

    Process(restored, /*lower*/ 40, /*upper*/ 100);
    EXPECT_FALSE(Next(restored, 199));
    EXPECT_EQ(Next(restored, 300), whole);
    Persist(restored);
    EXPECT_EQ(Ready(restored, 250), 50);
}

TEST_F(TKeyVisitorStoreTest, RepartitioningPreservesVisitsAcrossBucketBoundaries)
{
    const auto range = MakeUintKeyRange(1, 2'081);
    std::vector<int> visits(2'080);
    auto scan = [&] (int partitions, int now, int limitPerBucket) {
        for (auto part : SplitPartitionRangeIntoBuckets(range, partitions)) {
            auto owner = Open(std::move(part), /*bucketCount*/ 8, now);
            for (int page = 0; page < 8 && limitPerBucket > 0; ++page) {
                auto next = Next(owner, now);
                if (!next) {
                    break;
                }

                const int lower = *ExtractFirstUintFromKey(next->Lower);
                const int upper = std::min<int>(*ExtractFirstUintFromKey(next->Upper), lower + limitPerBucket);
                for (int hash = lower; hash < upper; ++hash) {
                    ++visits[hash - 1];
                }
                Process(owner, lower, upper, now);
            }
            Persist(owner);
        }
    };
    scan(/*partitions*/ 2, /*now*/ 100, /*limitPerBucket*/ 0);
    scan(/*partitions*/ 2, /*now*/ 125, /*limitPerBucket*/ 20);
    scan(/*partitions*/ 7, /*now*/ 150, /*limitPerBucket*/ 10);
    scan(/*partitions*/ 3, /*now*/ 175, /*limitPerBucket*/ 16);
    scan(/*partitions*/ 13, /*now*/ 190, /*limitPerBucket*/ 5);
    for (auto part : SplitPartitionRangeIntoBuckets(range, 13)) {
        auto owner = Open(std::move(part), /*bucketCount*/ 8, /*now*/ 199);
        while (auto next = Next(owner, 199)) {
            const int lower = *ExtractFirstUintFromKey(next->Lower);
            const int upper = *ExtractFirstUintFromKey(next->Upper);
            for (int hash = lower; hash < upper; ++hash) {
                ++visits[hash - 1];
            }
            Process(owner, lower, upper);
        }
        EXPECT_FALSE(Next(owner, 199));
        Persist(owner);
    }
    EXPECT_EQ(visits, std::vector<int>(visits.size(), 1));
    EXPECT_EQ(Backend_->GetRowCount(), 13 * 8 * 2);
}

TEST_F(TKeyVisitorStoreTest, RepeatedRepartitionKeepsOldTailAheadOfNewWork)
{
    const auto whole = MakeUintKeyRange(1, 8'001);
    auto owner = Open(whole, /*bucketCount*/ 8, /*now*/ 100);
    for (int lower = 1; lower < 8'001; lower += 1'000) {
        Process(owner, lower, lower == 3'001 ? 4'000 : lower + 1'000);
    }
    Persist(owner);
    owner.Reset();

    // Leave one hash behind at the end of the round. Move it across splits and merges.
    const auto tail = MakeUintKeyRange(4'000, 4'001);
    for (auto count : {3, 7, 2, 5, 1}) {
        for (const auto& part : SplitPartitionRangeIntoBuckets(whole, count)) {
            auto child = Open(part, /*bucketCount*/ 8, /*now*/ 200);
            if (part.Contains(tail.Lower)) {
                EXPECT_EQ(Next(child, 200), tail);
                EXPECT_EQ(Ready(child, 200), 1);
            }
            Persist(child);
        }
    }

    owner = Open(whole, /*bucketCount*/ 8, /*now*/ 200);
    EXPECT_EQ(Next(owner, 200), tail);
    Process(owner, /*lower*/ 4'000, /*upper*/ 4'001, /*now*/ 200);
    Persist(owner);
    EXPECT_EQ(Ready(owner, 200), 0);
    EXPECT_TRUE(Next(owner, 200));
}

TEST_F(TKeyVisitorStoreTest, SingleHashBucketWaitsUntilNextRound)
{
    const TKeyRange range{MakeKey(ui64(5), "a"), MakeKey(ui64(5), "z")};
    auto store = Open(range, /*bucketCount*/ 1, /*now*/ 100);
    EXPECT_EQ(Next(store, 150), range);
    store->MarkBuffered(range, TInstant::Seconds(150), Period_);
    store->MarkProcessed(range, /*keyCount*/ 3);
    EXPECT_FALSE(Next(store, 199));
    EXPECT_EQ(Next(store, 200), range);
}

TEST_F(TKeyVisitorStoreTest, CompletionClosesPartiallyConsumedPageInItsOriginalRound)
{
    const auto whole = MakeUintKeyRange(0, 100);
    auto store = Open(whole, /*bucketCount*/ 1, /*now*/ 100);
    store->MarkBuffered(whole, TInstant::Seconds(199), Period_);
    store->MarkProcessed(MakeUintKeyRange(0, 10), /*keyCount*/ 10);
    store->OnUpstreamCompleted(TInstant::Seconds(201), Period_, /*fullFinalPass*/ true, /*hasActiveScans*/ false);
    EXPECT_FALSE(Next(store, 201));
    EXPECT_FALSE(store->TryStartFinalPass(TInstant::Seconds(201)));
    store->MarkProcessed(MakeUintKeyRange(10, 100), /*keyCount*/ 90);
    EXPECT_TRUE(store->TryStartFinalPass(TInstant::Seconds(201)));
    EXPECT_EQ(Next(store, 201), whole);
}

TEST_F(TKeyVisitorStoreTest, FinalSweepSurvivesRoundChangeAndRestart)
{
    auto store = Open(UniversalKeyRange(), /*bucketCount*/ 1, /*now*/ 170);
    store->OnUpstreamCompleted(TInstant::Seconds(170), Period_, /*fullFinalPass*/ true, /*hasActiveScans*/ false);
    while (auto page = Next(store, 170)) {
        store->MarkBuffered(*page, TInstant::Seconds(170), Period_);
        store->MarkProcessed(*page, /*keyCount*/ 1);
    }
    EXPECT_TRUE(store->IsFinalPassComplete());
    Persist(store);
    auto restored = Open(UniversalKeyRange(), /*bucketCount*/ 1, /*now*/ 300);
    EXPECT_TRUE(restored->IsFinalPassComplete());
    EXPECT_FALSE(Next(restored, 300));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
