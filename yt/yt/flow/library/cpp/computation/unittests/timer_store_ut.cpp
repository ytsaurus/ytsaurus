#include <yt/yt/flow/library/cpp/computation/stores/timer_store.h>

#include <yt/yt/flow/library/cpp/tables/unittests/mock/timers.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/public.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/timer.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/guid.h>
#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <util/generic/size_literals.h>

namespace NYT::NFlow {

using namespace NConcurrency;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

class TTimerStoreTest
    : public ::testing::Test
{
protected:
    const TComputationId ComputationId = TComputationId("test-computation");
    const TStreamId TimerStreamId = TStreamId("test-timer");
    const TStreamId InputStreamId = TStreamId("test-input");

    TTimerStoreContextPtr MakeContext(
        NTables::TInMemoryTimersPtr table = nullptr,
        ETimeType timeType = ETimeType::SystemTime,
        bool deduplicateEqualTimestamps = false)
    {
        auto partition = New<TPartition>();
        partition->ComputationId = ComputationId;
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->LowerKey = MakeKey<ui64>(0);
        partition->UpperKey = MakeKey<ui64>(100);

        auto timerSpec = New<TTimerSpec>();
        timerSpec->TimeType = timeType;
        timerSpec->DeduplicateEqualTimestamps = deduplicateEqualTimestamps;

        auto context = New<TTimerStoreContext>();
        context->Partition = std::move(partition);
        context->KeySchema = New<TTableSchema>();
        context->StreamsDependency[TimerStreamId].insert(InputStreamId);
        context->TimerSpecs[TimerStreamId] = std::move(timerSpec);
        context->WatermarkPercentileSpec = New<TWatermarkPercentileSpec>();
        context->Logger = NLogging::TLogger("Test");
        context->Profiler = NProfiling::TProfiler();
        context->TimersTable = table ? table : New<NTables::TInMemoryTimers>();
        return context;
    }

    TDynamicTimerStoreContextPtr MakeDynamicContext(bool draining = false)
    {
        auto dynamicContext = New<TDynamicTimerStoreContext>();
        dynamicContext->DynamicTimerStoreSpec = New<TDynamicTimerStoreSpec>();
        dynamicContext->Draining = draining;
        return dynamicContext;
    }

    // Builds a minimal TTimer with the given messageId and triggerTimestamp.
    // KeySchema is empty (0 columns), so Key must also be empty (0 values).
    // MakeKey() with no args creates a valid empty row (not null).
    TTimer MakeTimer(
        const std::string& messageId,
        ui64 triggerTimestamp = 100,
        ui64 systemTimestamp = 100,
        ui64 eventTimestamp = 100)
    {
        TTimer timer;
        timer.MessageId = TMessageId(messageId);
        timer.StreamId = TimerStreamId;
        timer.SystemTimestamp = TSystemTimestamp(systemTimestamp);
        timer.EventTimestamp = TSystemTimestamp(eventTimestamp);
        timer.TriggerTimestamp = TSystemTimestamp(triggerTimestamp);
        timer.KeySchema = New<TTableSchema>();
        // MakeKey() with no args creates a valid empty row matching the empty KeySchema.
        timer.Key = MakeKey();
        return timer;
    }

    // Advances both system and event watermarks for InputStreamId to the given timestamp.
    void SetWatermark(const ITimerStorePtr& store, ui64 timestamp)
    {
        SetWatermarks(store, /*systemTimestamp*/ timestamp, /*eventTimestamp*/ timestamp);
    }

    // Advances system and event watermarks independently for InputStreamId.
    void SetWatermarks(const ITimerStorePtr& store, ui64 systemTimestamp, ui64 eventTimestamp)
    {
        auto watermarks = New<TWatermarks>();
        watermarks->SystemWatermark = TSystemTimestamp(systemTimestamp);
        watermarks->EventWatermark = TSystemTimestamp(eventTimestamp);
        auto watermarkState = New<TWatermarkState>();
        watermarkState->Streams[InputStreamId] = watermarks;
        store->UpdateWatermarkState(watermarkState);
    }

    // Advances only the current timestamp; stream watermarks stay at zero.
    void SetCurrentTimestamp(const ITimerStorePtr& store, ui64 timestamp)
    {
        auto watermarkState = New<TWatermarkState>();
        watermarkState->CurrentTimestamp = TSystemTimestamp(timestamp);
        store->UpdateWatermarkState(watermarkState);
    }

    TInflightStreamTraverseDataPtr GetInflight(const ITimerStorePtr& store)
    {
        return GetOrCrash(store->BuildInflight(), TimerStreamId);
    }

    std::vector<std::pair<NTables::ITimers::TTableKey, TTimer>> LoadAll(
        const NTables::TInMemoryTimersPtr& table,
        const TTimerStoreContextPtr& context)
    {
        return WaitFor(table->LoadAll({
                .ComputationId = ComputationId,
                .LowerKey = context->Partition->LowerKey,
                .ExactKey = context->Partition->SourceKey,
                .UpperKey = context->Partition->UpperKey,
                       }))
            .ValueOrThrow();
    }

    i64 ReadCounter(const NProfiling::TSolomonRegistryPtr& registry, TStringBuf name)
    {
        registry->ProcessRegistrations();
        registry->Collect();
        const auto dump = registry->DumpSensors();
        i64 result = 0;
        for (const auto& cube : dump.cubes()) {
            if (cube.name() != name) {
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
};

////////////////////////////////////////////////////////////////////////////////

class TTimerStreamGroupsTest
    : public ::testing::Test
{
protected:
    TTimerTriggerConditions Conditions_;

    void AddTimer(
        const TStreamId& timerId,
        THashMap<TStreamId, TDuration> streams,
        ETimeType timeType = ETimeType::SystemTime)
    {
        TTimerTriggerCondition condition{
            .TimeType = timeType,
            .StreamsWithDelays = std::move(streams),
        };
        Conditions_.emplace(timerId, std::move(condition));
    }

    void ExpectGroups(std::vector<std::vector<TStreamId>> expected)
    {
        auto actual = BuildTimerStreamGroups(Conditions_);
        auto normalize = [] (auto* groups) {
            for (auto& group : *groups) {
                std::sort(group.begin(), group.end());
            }
            std::sort(groups->begin(), groups->end());
        };
        normalize(&actual);
        normalize(&expected);
        EXPECT_EQ(actual, expected);
    }
};

TEST_F(TTimerStreamGroupsTest, Empty)
{
    ExpectGroups({});
}

TEST_F(TTimerStreamGroupsTest, TransitiveIntersection)
{
    AddTimer("first", {{"a", {}}, {"b", {}}});
    AddTimer("bridge", {{"b", TDuration::Seconds(1)}, {"c", {}}});
    AddTimer("last", {{"c", TDuration::Seconds(2)}, {"d", {}}});
    AddTimer("independent", {{"e", {}}});
    ExpectGroups({{"first", "bridge", "last"}, {"independent"}});
}

TEST_F(TTimerStreamGroupsTest, EqualAndNestedConditions)
{
    AddTimer("wide", {{"a", {}}, {"b", {}}});
    AddTimer("equal", {{"a", {}}, {"b", {}}});
    AddTimer("narrow", {{"a", {}}});
    AddTimer("other", {{"c", {}}});
    AddTimer("other_equal", {{"c", TDuration::Seconds(10)}});
    ExpectGroups({{"wide", "equal", "narrow"}, {"other", "other_equal"}});
}

TEST_F(TTimerStreamGroupsTest, TimeTypes)
{
    AddTimer("system", {{"a", {}}});
    AddTimer("event", {{"a", {}}}, ETimeType::EventTime);
    AddTimer("current", {{"a", {}}}, ETimeType::CurrentTime);
    AddTimer("other_current", {{"b", TDuration::Seconds(10)}}, ETimeType::CurrentTime);
    AddTimer("empty_current", {}, ETimeType::CurrentTime);
    ExpectGroups({{"system"}, {"event"}, {"current", "other_current", "empty_current"}});
}

TEST_F(TTimerStreamGroupsTest, EmptyConditions)
{
    AddTimer("first", {{"a", {}}});
    AddTimer("empty", {});
    AddTimer("other_empty", {});
    ExpectGroups({{"first"}, {"empty"}, {"other_empty"}});
}

TEST(TTimerTriggerConditionsTest, ResolveConditions)
{
    for (auto timeType : {ETimeType::SystemTime, ETimeType::EventTime, ETimeType::CurrentTime}) {
        auto context = New<TTimerStoreContext>();
        for (const auto& name : {"default", "default_delay", "streams", "delays", "empty_streams", "empty_delays"}) {
            auto timerId = TStreamId(name);
            auto spec = New<TTimerSpec>();
            spec->TimeType = timeType;
            context->TimerSpecs[timerId] = spec;
            context->StreamsDependency[timerId] = {"default_input"};
        }
        context->TimerSpecs["default_delay"]->Delay = TDuration::Seconds(3);
        context->TimerSpecs["streams"]->Delay = TDuration::Seconds(3);
        context->TimerSpecs["streams"]->Streams = THashSet<TStreamId>{"a", "b"};
        auto delayedSpec = context->TimerSpecs["delays"];
        delayedSpec->Delay = TDuration::Seconds(10);
        delayedSpec->Streams = THashSet<TStreamId>{"ignored"};
        delayedSpec->StreamsWithDelays = {{"c", TDuration::Seconds(2)}, {"d", TDuration::Seconds(5)}};
        context->TimerSpecs["empty_streams"]->Streams.emplace();
        auto emptyDelaysSpec = context->TimerSpecs["empty_delays"];
        emptyDelaysSpec->Delay = TDuration::Seconds(10);
        emptyDelaysSpec->Streams = THashSet<TStreamId>{"ignored"};
        emptyDelaysSpec->StreamsWithDelays.emplace();

        auto conditions = BuildTimerTriggerConditions(context->TimerSpecs, context->StreamsDependency);
        ASSERT_EQ(conditions.size(), 6u);
        for (const auto& [timerId, condition] : conditions) {
            EXPECT_EQ(condition.TimeType, timeType);
        }
        const THashMap<TStreamId, TDuration> defaultInputs = {{"default_input", {}}};
        const THashMap<TStreamId, TDuration> defaultDelayedInputs = {{"default_input", TDuration::Seconds(3)}};
        const THashMap<TStreamId, TDuration> explicitInputs = {{"a", TDuration::Seconds(3)}, {"b", TDuration::Seconds(3)}};
        EXPECT_EQ(GetOrCrash(conditions, "default").StreamsWithDelays, defaultInputs);
        EXPECT_EQ(GetOrCrash(conditions, "default_delay").StreamsWithDelays, defaultDelayedInputs);
        EXPECT_EQ(GetOrCrash(conditions, "streams").StreamsWithDelays, explicitInputs);
        EXPECT_EQ(GetOrCrash(conditions, "delays").StreamsWithDelays, *delayedSpec->StreamsWithDelays);
        EXPECT_TRUE(GetOrCrash(conditions, "empty_streams").StreamsWithDelays.empty());
        EXPECT_TRUE(GetOrCrash(conditions, "empty_delays").StreamsWithDelays.empty());
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TTimerStoreTest, AllowedStreamsApplyTimerGroups)
{
    auto context = MakeContext();
    const TStreamId blockedId("blocked");
    context->TimerSpecs[blockedId] = context->TimerSpecs[TimerStreamId];
    context->StreamsDependency[blockedId].insert(InputStreamId);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();
    store->Register({MakeTimer("timer")});
    SetWatermark(store, /*timestamp*/ 1000);

    EXPECT_TRUE(store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB).empty());
    auto batch = store->GetNextBatch({TimerStreamId, blockedId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
    ASSERT_EQ(batch.size(), 1u);
    EXPECT_EQ(batch[0]->MessageId, TMessageId("timer"));
}

TEST_F(TTimerStoreTest, TakenTimerCountsInMinTriggerTimestampUntilUnregistered)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();
    store->Register({MakeTimer("taken", /*triggerTimestamp*/ 50), MakeTimer("pending", /*triggerTimestamp*/ 500)});
    SetWatermark(store, /*timestamp*/ 100);

    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
    ASSERT_EQ(std::ssize(batch), 1);
    EXPECT_EQ(batch[0]->MessageId, TMessageId("taken"));
    // A taken timer is still being processed.
    EXPECT_EQ(GetInflight(store)->MinTriggerTimestamp, TSystemTimestamp(50));

    store->Unregister({New<TInputTimer>(TTimer(*batch[0]))});
    EXPECT_EQ(GetInflight(store)->MinTriggerTimestamp, TSystemTimestamp(500));
}

TEST_F(TTimerStoreTest, InitReturnsOK)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());

    auto result = WaitFor(store->Init());
    EXPECT_TRUE(result.IsOK());
}

TEST_F(TTimerStoreTest, InitialCountIsZero)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    EXPECT_EQ(store->GetInMemoryCount(), 0);
    EXPECT_TRUE(store->IsEmpty());
}

TEST_F(TTimerStoreTest, EmptyBatchDoesNotReserveRowLimit)
{
    auto store = CreateTimerStore(MakeContext(), MakeDynamicContext());
    WaitFor(store->Init())
        .ThrowOnError();

    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 80'000'000, /*maxByteSize*/ 1_MB);
    EXPECT_TRUE(batch.empty());
    EXPECT_EQ(batch.capacity(), 0u);
}

TEST_F(TTimerStoreTest, BatchReservesOnlyAllowedTriggeredTimersWithinRowLimit)
{
    for (i64 maxRows : {2, 80'000'000}) {
        auto context = MakeContext();
        const TStreamId otherStreamId("other-timer");
        context->TimerSpecs[otherStreamId] = context->TimerSpecs[TimerStreamId];
        context->StreamsDependency[otherStreamId].insert(InputStreamId);
        auto store = CreateTimerStore(context, MakeDynamicContext());
        WaitFor(store->Init())
            .ThrowOnError();
        auto otherTimer = MakeTimer("third");
        otherTimer.StreamId = otherStreamId;
        store->Register({MakeTimer("first"), MakeTimer("second"), otherTimer, MakeTimer("future", /*triggerTimestamp*/ 2000)});
        SetWatermark(store, /*timestamp*/ 1000);

        auto blockedBatch = store->GetNextBatch(/*allowedStreams*/ {}, maxRows, /*maxByteSize*/ 1_MB);
        EXPECT_TRUE(blockedBatch.empty());
        EXPECT_EQ(blockedBatch.capacity(), 0u);

        auto batch = store->GetNextBatch({TimerStreamId, otherStreamId}, maxRows, /*maxByteSize*/ 1_MB);
        auto expectedCount = std::min<i64>(maxRows, 3);
        EXPECT_EQ(std::ssize(batch), expectedCount);
        EXPECT_EQ(batch.capacity(), expectedCount);
    }
}

TEST_F(TTimerStoreTest, RegisterIncreasesCount)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    // Use different trigger timestamps to avoid deduplication by (Key, TriggerTimestamp).
    auto timer1 = MakeTimer("timer-1", /*triggerTimestamp*/ 100);
    auto timer2 = MakeTimer("timer-2", /*triggerTimestamp*/ 200);

    store->Register({timer1});
    EXPECT_EQ(store->GetInMemoryCount(), 1);
    EXPECT_FALSE(store->IsEmpty());

    store->Register({timer2});
    EXPECT_EQ(store->GetInMemoryCount(), 2);
}

TEST_F(TTimerStoreTest, RegisterSkipsRegisteredTimer)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    auto timer = MakeTimer("timer", /*triggerTimestamp*/ 100);
    store->Register({timer});
    // A replay of the input message of a Swift computation adds the timer with the same id once more.
    store->Register({timer});
    EXPECT_EQ(store->GetInMemoryCount(), 1);

    store->Unregister({New<TInputTimer>(TTimer(timer))});
    EXPECT_TRUE(store->IsEmpty());
}

TEST_F(TTimerStoreTest, UnregisterDecreasesCount)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    // Use different trigger timestamps to avoid deduplication by (Key, TriggerTimestamp).
    auto timer1 = MakeTimer("timer-1", /*triggerTimestamp*/ 100);
    auto timer2 = MakeTimer("timer-2", /*triggerTimestamp*/ 200);

    store->Register({timer1, timer2});
    EXPECT_EQ(store->GetInMemoryCount(), 2);

    store->Unregister({New<TInputTimer>(TTimer(timer1))});
    EXPECT_EQ(store->GetInMemoryCount(), 1);

    store->Unregister({New<TInputTimer>(TTimer(timer2))});
    EXPECT_EQ(store->GetInMemoryCount(), 0);
    EXPECT_TRUE(store->IsEmpty());
}

TEST_F(TTimerStoreTest, RegisterAndSyncWritesToTable)
{
    auto table = New<NTables::TInMemoryTimers>();
    auto context = MakeContext(table);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    auto timer = MakeTimer("timer-1", /*triggerTimestamp*/ 200);
    store->Register({timer});

    // Before Sync — nothing in the table yet.
    auto loadBefore = WaitFor(table->LoadAll({.ComputationId = ComputationId})).ValueOrThrow();
    EXPECT_TRUE(loadBefore.empty());

    // After Sync — timer is written to the table.
    store->Sync(/*tx*/ nullptr);

    auto loadAfter = WaitFor(table->LoadAll({.ComputationId = ComputationId})).ValueOrThrow();
    ASSERT_EQ(std::ssize(loadAfter), 1);
    EXPECT_EQ(loadAfter[0].second.MessageId, TMessageId("timer-1"));
    EXPECT_EQ(loadAfter[0].second.TriggerTimestamp, TSystemTimestamp(200));
}

TEST_F(TTimerStoreTest, UnregisterAndSyncErasesFromTable)
{
    auto table = New<NTables::TInMemoryTimers>();
    auto context = MakeContext(table);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    auto timer = MakeTimer("timer-1");
    store->Register({timer});
    store->Sync(/*tx*/ nullptr);

    // Verify it's in the table.
    auto loadAfterWrite = WaitFor(table->LoadAll({.ComputationId = ComputationId})).ValueOrThrow();
    ASSERT_EQ(std::ssize(loadAfterWrite), 1);

    // Unregister and sync — should erase from table.
    store->Unregister({New<TInputTimer>(TTimer(timer))});
    store->Sync(/*tx*/ nullptr);

    auto loadAfterErase = WaitFor(table->LoadAll({.ComputationId = ComputationId})).ValueOrThrow();
    EXPECT_TRUE(loadAfterErase.empty());
}

// Verifies that Sync() clears the internal buffer: a second Sync() without
// a preceding Register() must not write any additional timers.
TEST_F(TTimerStoreTest, SyncClearsBuffer)
{
    auto table = New<NTables::TInMemoryTimers>();
    auto context = MakeContext(table);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    auto timer = MakeTimer("timer-1");
    store->Register({timer});
    store->Sync(/*tx*/ nullptr);

    auto writeCountAfterFirstSync = table->GetWriteCount();

    // Second Sync without Register — buffer must be empty, nothing written.
    store->Sync(/*tx*/ nullptr);

    EXPECT_EQ(table->GetWriteCount(), writeCountAfterFirstSync);
}

TEST_F(TTimerStoreTest, RegisterUnknownStreamThrows)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    TTimer timer;
    timer.MessageId = TMessageId("timer-unknown");
    timer.StreamId = TStreamId("unknown-stream");
    timer.SystemTimestamp = TSystemTimestamp(100);
    timer.EventTimestamp = TSystemTimestamp(100);
    timer.TriggerTimestamp = TSystemTimestamp(100);
    timer.KeySchema = New<TTableSchema>();
    timer.Key = MakeKey();

    EXPECT_THROW(store->Register({timer}), TErrorException);
}

TEST_F(TTimerStoreTest, GetNextBatchReturnsTriggeredTimers)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    // Timer with triggerTimestamp=50 should be triggered when watermark >= 50.
    auto timer = MakeTimer("timer-1", /*triggerTimestamp*/ 50);
    store->Register({timer});

    // No watermark yet — no triggered timers.
    auto batchBefore = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    EXPECT_TRUE(batchBefore.empty());

    // Advance watermark past trigger timestamp.
    SetWatermark(store, /*timestamp*/ 100);

    auto batchAfter = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    ASSERT_EQ(std::ssize(batchAfter), 1);
    EXPECT_EQ(batchAfter[0]->MessageId, TMessageId("timer-1"));
}

TEST_F(TTimerStoreTest, TracksReadyLifecycle)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    store->Register({MakeTimer("timer-1", /*triggerTimestamp*/ 50)});
    auto inflight = store->BuildInflight().at(TimerStreamId);
    EXPECT_EQ(inflight->InflightMetrics->Count, 1);
    EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 0);

    SetWatermark(store, /*timestamp*/ 100);
    inflight = store->BuildInflight().at(TimerStreamId);
    EXPECT_EQ(inflight->InflightMetrics->Count, 1);
    EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 1);

    auto firstBatch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    inflight = store->BuildInflight().at(TimerStreamId);
    EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 0);

    store->Unregister(firstBatch);
    store->Commit();
    inflight = store->BuildInflight().at(TimerStreamId);
    EXPECT_EQ(inflight->InflightMetrics->Count, 0);
    EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 0);
}

TEST_F(TTimerStoreTest, ReportsMinTriggerTimestampAndReadyVolume)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init())
        .ThrowOnError();

    store->Register({MakeTimer("timer-1", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 10)});
    auto inflight = GetInflight(store);
    EXPECT_EQ(inflight->MinTriggerTimestamp, TSystemTimestamp(50));
    EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 0);
    EXPECT_GT(inflight->InflightMetrics->ByteSize.value_or(0), 0);
    EXPECT_EQ(inflight->InflightMetrics->ReadyByteSize, 0);

    SetWatermark(store, /*timestamp*/ 100);
    inflight = GetInflight(store);
    EXPECT_EQ(inflight->MinTriggerTimestamp, TSystemTimestamp(50));
    EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 1);
    EXPECT_EQ(inflight->InflightMetrics->ReadyByteSize, inflight->InflightMetrics->ByteSize);

    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
    ASSERT_EQ(std::ssize(batch), 1);

    store->Unregister(batch);
    inflight = GetInflight(store);
    EXPECT_FALSE(inflight->MinTriggerTimestamp);
    EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 0);
    EXPECT_EQ(inflight->InflightMetrics->ReadyByteSize, 0);
}

TEST_F(TTimerStoreTest, RestoresScalarAnyKey)
{
    auto table = New<NTables::TInMemoryTimers>();
    auto context = MakeContext(table);
    context->KeySchema = New<TTableSchema>(std::vector<TColumnSchema>{
        {"hash", EValueType::Uint64},
        {"id", EValueType::Any},
    });

    // Reproduce the YSON round trip performed by TTimers::Write and TTimers::Load.
    auto timer = MakeTimer("timer-1", /*triggerTimestamp*/ 50);
    auto key = MakeKey(ui64(17), NYson::ConvertToYsonString(ui64(42)));
    timer.Key = NYTree::ConvertTo<TKey>(NYson::ConvertToYsonString(key.Underlying()));
    ASSERT_EQ(timer.Key.Underlying()[1].Type, EValueType::Uint64);
    table->Write(nullptr, ComputationId, {timer});

    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();
    SetWatermark(store, /*timestamp*/ 100);
    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 1, /*maxByteSize*/ 1_MB);
    ASSERT_EQ(std::ssize(batch), 1);
    EXPECT_EQ(batch.front()->Key, key);
}

TEST_F(TTimerStoreTest, RestoredTimerBecomesReadyOnlyAfterTrigger)
{
    auto table = New<NTables::TInMemoryTimers>();
    auto context = MakeContext(table);
    context->Partition->LowerKey = MakeKey();
    context->Partition->UpperKey = MaxKey();
    context->Partition->SourceKey = MakeKey();
    {
        auto store = CreateTimerStore(context, MakeDynamicContext());
        WaitFor(store->Init()).ThrowOnError();
        store->Register({MakeTimer("timer-1", /*triggerTimestamp*/ 50)});
        store->Sync(/*tx*/ nullptr);
    }
    ASSERT_EQ(std::ssize(WaitFor(table->LoadAll({
            .ComputationId = ComputationId,
            .LowerKey = context->Partition->LowerKey,
            .ExactKey = context->Partition->SourceKey,
            .UpperKey = context->Partition->UpperKey,
                                 }))
            .ValueOrThrow()),
        1);

    auto restoredStore = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(restoredStore->Init()).ThrowOnError();
    ASSERT_EQ(restoredStore->GetInMemoryCount(), 1);
    auto inflight = restoredStore->BuildInflight().at(TimerStreamId);
    EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 0);
    EXPECT_EQ(inflight->MinTriggerTimestamp, TSystemTimestamp(50));

    SetWatermark(restoredStore, /*timestamp*/ 100);
    inflight = restoredStore->BuildInflight().at(TimerStreamId);
    EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 1);
}

TEST_F(TTimerStoreTest, DrainingBlocksGetNextBatch)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    auto timer = MakeTimer("timer-1", /*triggerTimestamp*/ 50);
    store->Register({timer});
    SetWatermark(store, /*timestamp*/ 100);

    // With draining=true, GetNextBatch returns empty.
    store->Reconfigure(MakeDynamicContext(/*draining*/ true));
    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    EXPECT_TRUE(batch.empty());

    // With draining=false, GetNextBatch returns the triggered timer.
    store->Reconfigure(MakeDynamicContext(/*draining*/ false));
    auto batchAfter = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    ASSERT_EQ(std::ssize(batchAfter), 1);
}

// Timer with TimeType=SystemTime triggers when SystemWatermark >= TriggerTimestamp,
// regardless of EventWatermark.
TEST_F(TTimerStoreTest, SystemTimeTypeTriggersOnSystemWatermark)
{
    auto context = MakeContext(/*table*/ nullptr, ETimeType::SystemTime);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    auto timer = MakeTimer("timer-1", /*triggerTimestamp*/ 50);
    store->Register({timer});

    // Advance only EventWatermark past trigger — must NOT trigger (TimeType=SystemTime).
    SetWatermarks(store, /*systemTimestamp*/ 10, /*eventTimestamp*/ 100);
    auto batchNoTrigger = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    EXPECT_TRUE(batchNoTrigger.empty());

    // Advance SystemWatermark past trigger — must trigger.
    SetWatermarks(store, /*systemTimestamp*/ 100, /*eventTimestamp*/ 10);
    auto batchTriggered = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    ASSERT_EQ(std::ssize(batchTriggered), 1);
    EXPECT_EQ(batchTriggered[0]->MessageId, TMessageId("timer-1"));
}

// Timer with TimeType=EventTime triggers when EventWatermark >= TriggerTimestamp,
// regardless of SystemWatermark.
TEST_F(TTimerStoreTest, EventTimeTypeTriggersOnEventWatermark)
{
    auto context = MakeContext(/*table*/ nullptr, ETimeType::EventTime);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    auto timer = MakeTimer("timer-1", /*triggerTimestamp*/ 50);
    store->Register({timer});

    // Advance only SystemWatermark past trigger — must NOT trigger (TimeType=EventTime).
    SetWatermarks(store, /*systemTimestamp*/ 100, /*eventTimestamp*/ 10);
    auto batchNoTrigger = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    EXPECT_TRUE(batchNoTrigger.empty());

    // Advance EventWatermark past trigger — must trigger.
    SetWatermarks(store, /*systemTimestamp*/ 10, /*eventTimestamp*/ 100);
    auto batchTriggered = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    ASSERT_EQ(std::ssize(batchTriggered), 1);
    EXPECT_EQ(batchTriggered[0]->MessageId, TMessageId("timer-1"));
}

TEST_F(TTimerStoreTest, CommonDelayPostponesTimers)
{
    for (auto timeType : {ETimeType::EventTime, ETimeType::SystemTime}) {
        for (bool explicitStreams : {false, true}) {
            auto context = MakeContext();
            auto spec = NYTree::ConvertTo<TTimerSpecPtr>(NYson::TYsonStringBuf("{delay = 30000;}"));
            spec->TimeType = timeType;
            if (explicitStreams) {
                spec->Streams = THashSet<TStreamId>{InputStreamId};
            }

            context->TimerSpecs[TimerStreamId] = spec;
            auto store = CreateTimerStore(context, MakeDynamicContext());
            WaitFor(store->Init())
                .ThrowOnError();
            store->Register({MakeTimer("timer-1", /*triggerTimestamp*/ 50)});

            SetWatermark(store, /*timestamp*/ 29);
            EXPECT_TRUE(store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB).empty());
            SetWatermark(store, /*timestamp*/ 79);
            EXPECT_TRUE(store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB).empty());
            SetWatermark(store, /*timestamp*/ 80);
            auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
            ASSERT_EQ(std::ssize(batch), 1);
            EXPECT_EQ(batch[0]->MessageId, TMessageId("timer-1"));
        }
    }
}

TEST_F(TTimerStoreTest, CurrentTimeIgnoresStreamDelays)
{
    auto context = MakeContext(/*table*/ nullptr, ETimeType::CurrentTime);
    context->TimerSpecs[TimerStreamId]->StreamsWithDelays = {{InputStreamId, TDuration::Seconds(30)}};
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();
    store->Register({MakeTimer("timer-1", /*triggerTimestamp*/ 50)});

    SetCurrentTimestamp(store, /*timestamp*/ 49);
    EXPECT_TRUE(store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB).empty());

    SetCurrentTimestamp(store, /*timestamp*/ 50);
    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
    ASSERT_EQ(std::ssize(batch), 1);
    EXPECT_EQ(batch[0]->MessageId, TMessageId("timer-1"));
}

TEST_F(TTimerStoreTest, CurrentTimeAppliesDelayWithoutStreams)
{
    auto context = MakeContext(/*table*/ nullptr, ETimeType::CurrentTime);
    context->TimerSpecs[TimerStreamId]->Streams.emplace();
    context->TimerSpecs[TimerStreamId]->Delay = TDuration::Seconds(30);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();
    store->Register({MakeTimer("timer-1", /*triggerTimestamp*/ 50)});

    SetCurrentTimestamp(store, /*timestamp*/ 29);
    EXPECT_TRUE(store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB).empty());
    SetCurrentTimestamp(store, /*timestamp*/ 79);
    EXPECT_TRUE(store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB).empty());

    SetCurrentTimestamp(store, /*timestamp*/ 80);
    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
    ASSERT_EQ(std::ssize(batch), 1);
    EXPECT_EQ(batch[0]->MessageId, TMessageId("timer-1"));
}

// When multiple timers have the same TriggerTimestamp, GetNextBatch returns them
// in ascending MessageId order (lexicographic).
// DeduplicateEqualTimestamps=false so all three timers with the same (Key, TriggerTimestamp)
// are kept and not collapsed to one.
TEST_F(TTimerStoreTest, SameTriggerTimestampOrderedByMessageId)
{
    auto context = MakeContext(
        /*table*/ nullptr,
        ETimeType::SystemTime,
        /*deduplicateEqualTimestamps*/ false);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    // Register three timers with the same TriggerTimestamp but different MessageIds.
    // MessageIds are chosen so that lexicographic order differs from registration order.
    auto timerC = MakeTimer("timer-c", /*triggerTimestamp*/ 50);
    auto timerA = MakeTimer("timer-a", /*triggerTimestamp*/ 50);
    auto timerB = MakeTimer("timer-b", /*triggerTimestamp*/ 50);
    store->Register({timerC, timerA, timerB});

    // Advance watermark past trigger timestamp.
    SetWatermark(store, /*timestamp*/ 100);

    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    ASSERT_EQ(std::ssize(batch), 3);

    // Must be in ascending MessageId order regardless of registration order.
    EXPECT_EQ(batch[0]->MessageId, TMessageId("timer-a"));
    EXPECT_EQ(batch[1]->MessageId, TMessageId("timer-b"));
    EXPECT_EQ(batch[2]->MessageId, TMessageId("timer-c"));
}

// When DeduplicateEqualTimestamps=true and two timers share the same (Key, TriggerTimestamp),
// only the one with the lowest EventTimestamp is kept; the other is silently unregistered.
TEST_F(TTimerStoreTest, DeduplicateEqualTimestampsKeepsLowestEventTimestamp)
{
    auto registry = New<NProfiling::TSolomonRegistry>();
    registry->SetWindowSize(12);
    auto context = MakeContext(
        /*table*/ nullptr,
        ETimeType::SystemTime,
        /*deduplicateEqualTimestamps*/ true);
    context->Profiler = NProfiling::TProfiler(registry, "/test");
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    // Two timers with the same (Key, TriggerTimestamp) but different EventTimestamps.
    // timer-early has EventTimestamp=10 (lower), timer-late has EventTimestamp=20 (higher).
    // After deduplication, only timer-early must survive.
    auto timerLate = MakeTimer(
        "timer-late",
        /*triggerTimestamp*/ 50,
        /*systemTimestamp*/ 100,
        /*eventTimestamp*/ 20);
    auto timerEarly = MakeTimer(
        "timer-early",
        /*triggerTimestamp*/ 50,
        /*systemTimestamp*/ 100,
        /*eventTimestamp*/ 10);

    // Register late first, then early — deduplication must still keep early.
    store->Register({timerLate, timerEarly});

    // Only one timer must remain after deduplication.
    EXPECT_EQ(store->GetInMemoryCount(), 1);
    EXPECT_EQ(ReadCounter(registry, "yt/test/timer_streams/registered_count"), 2);
    EXPECT_EQ(ReadCounter(registry, "yt/test/timer_streams/offered_count"), 0);
    EXPECT_EQ(ReadCounter(registry, "yt/test/timer_streams/unregistered_count"), 0);

    store->Commit();
    EXPECT_EQ(ReadCounter(registry, "yt/test/timer_streams/unregistered_count"), 1);

    // Advance watermark to trigger.
    SetWatermark(store, /*timestamp*/ 100);

    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    ASSERT_EQ(std::ssize(batch), 1);
    EXPECT_EQ(batch[0]->MessageId, TMessageId("timer-early"));
}

// Regression: Unregister a triggered timer, then call GetNextBatch.
// The timer is moved from SortedTimers_ to TriggeredTimers_ when the watermark advances.
// Unregister must also remove it from TriggeredTimers_ to avoid a stale entry.
TEST_F(TTimerStoreTest, UnregisterTriggeredTimerThenGetNextBatch)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    auto timer = MakeTimer("timer-1", /*triggerTimestamp*/ 50);
    store->Register({timer});

    // Advance watermark past trigger — timer moves to TriggeredTimers_.
    SetWatermark(store, /*timestamp*/ 100);

    // Unregister the already-triggered timer.
    store->Unregister({New<TInputTimer>(TTimer(timer))});
    EXPECT_EQ(store->GetInMemoryCount(), 0);

    // GetNextBatch must not crash and must return empty.
    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    EXPECT_TRUE(batch.empty());
}

// Deduplication of a triggered timer must also clean TriggeredTimers_.
// Scenario:
//   1. Register timer T1 with (Key=K, TriggerTimestamp=50).
//   2. Advance watermark — T1 moves to TriggeredTimers_.
//   3. Register timer T2 with the same (Key=K, TriggerTimestamp=50) but lower EventTimestamp.
//      Deduplication calls Unregister(T1), which must remove T1 from TriggeredTimers_ too.
//   4. GetNextBatch must return only T2 without crashing.
TEST_F(TTimerStoreTest, DeduplicateTriggeredTimerThenGetNextBatch)
{
    auto context = MakeContext(
        /*table*/ nullptr,
        ETimeType::SystemTime,
        /*deduplicateEqualTimestamps*/ true);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    // Step 1: Register T1 with TriggerTimestamp=50.
    auto timerOld = MakeTimer(
        "timer-old",
        /*triggerTimestamp*/ 50,
        /*systemTimestamp*/ 100,
        /*eventTimestamp*/ 20);
    store->Register({timerOld});
    EXPECT_EQ(store->GetInMemoryCount(), 1);

    // Step 2: Advance watermark — T1 moves to TriggeredTimers_.
    SetWatermark(store, /*timestamp*/ 100);

    // Step 3: Register T2 with the same (Key, TriggerTimestamp) but lower EventTimestamp.
    // Deduplication should keep T2 (lower EventTimestamp) and unregister T1.
    auto timerNew = MakeTimer(
        "timer-new",
        /*triggerTimestamp*/ 50,
        /*systemTimestamp*/ 100,
        /*eventTimestamp*/ 10);
    store->Register({timerNew});

    // After deduplication, only one timer must remain.
    EXPECT_EQ(store->GetInMemoryCount(), 1);
    // The evicted timer was triggered, so nothing is ready until the survivor triggers.
    auto inflight = GetInflight(store);
    EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 0);
    EXPECT_EQ(inflight->InflightMetrics->ReadyByteSize, 0);

    // Step 4: Re-trigger watermark so timerNew moves from SortedTimers_ to TriggeredTimers_.
    // (TriggerTimers() is only called inside UpdateWatermarkState.)
    SetWatermark(store, /*timestamp*/ 100);

    // GetNextBatch must not crash and must return only the surviving timer.
    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    ASSERT_EQ(std::ssize(batch), 1);
    EXPECT_EQ(batch[0]->MessageId, TMessageId("timer-new"));
}

// Scenario: GetNextBatch returns timer1, then Register timer2 (duplicate key/timestamp)
// and Unregister timer1. Timer2 must survive and be returned by the next GetNextBatch.
TEST_F(TTimerStoreTest, GetNextBatchThenRegisterDuplicateAndUnregisterOriginal)
{
    auto context = MakeContext();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    // Step 1: Register timer1 and trigger it.
    auto timer1 = MakeTimer(
        "timer-1",
        /*triggerTimestamp*/ 50,
        /*systemTimestamp*/ 100,
        /*eventTimestamp*/ 100);
    store->Register({timer1});
    SetWatermark(store, /*timestamp*/ 100);

    // Step 2: GetNextBatch returns timer1.
    auto batch1 = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    ASSERT_EQ(std::ssize(batch1), 1);
    EXPECT_EQ(batch1[0]->MessageId, TMessageId("timer-1"));

    // Step 3: Register timer2 with the same (Key, TriggerTimestamp) as timer1.
    auto timer2 = MakeTimer(
        "timer-2",
        /*triggerTimestamp*/ 50,
        /*systemTimestamp*/ 200,
        /*eventTimestamp*/ 200);
    store->Register({timer2});

    // Step 4: Unregister timer1.
    store->Unregister({New<TInputTimer>(TTimer(timer1))});

    // Timer2 must survive.
    EXPECT_EQ(store->GetInMemoryCount(), 1);

    // Step 5: Timer2 is already triggered (watermark=100 >= triggerTimestamp=50),
    // so it should appear in the next GetNextBatch.
    // Note: TriggerTimers() is called inside UpdateWatermarkState, so we need to
    // re-trigger to move timer2 from SortedTimers_ to TriggeredTimers_.
    SetWatermark(store, /*timestamp*/ 100);

    auto batch2 = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    ASSERT_EQ(std::ssize(batch2), 1);
    EXPECT_EQ(batch2[0]->MessageId, TMessageId("timer-2"));
}

////////////////////////////////////////////////////////////////////////////////

// Extracted timers (returned by GetNextBatch) must not participate in deduplication.
// Scenario:
//   1. Register timer1 with (Key=K, TriggerTimestamp=50, EventTimestamp=20), deduplication=true.
//   2. Trigger + GetNextBatch → timer1 is extracted (removed from TimerKeyIndex_).
//   3. Register timer2 with the same (Key=K, TriggerTimestamp=50, EventTimestamp=10).
//      Because timer1 is no longer in the deduplication index, timer2 must NOT evict timer1.
//   4. Both timers must survive (Count == 2).
TEST_F(TTimerStoreTest, ExtractedTimerIsNotDeduplicated)
{
    auto context = MakeContext(
        /*table*/ nullptr,
        ETimeType::SystemTime,
        /*deduplicateEqualTimestamps*/ true);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    // Step 1: Register timer1.
    auto timer1 = MakeTimer(
        "timer-1",
        /*triggerTimestamp*/ 50,
        /*systemTimestamp*/ 100,
        /*eventTimestamp*/ 20);
    store->Register({timer1});
    EXPECT_EQ(store->GetInMemoryCount(), 1);

    // Step 2: Trigger and extract timer1 via GetNextBatch.
    SetWatermark(store, /*timestamp*/ 100);
    auto batch1 = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1 << 20);
    ASSERT_EQ(std::ssize(batch1), 1);
    EXPECT_EQ(batch1[0]->MessageId, TMessageId("timer-1"));

    // Step 3: Register timer2 with the same (Key, TriggerTimestamp) but lower EventTimestamp.
    // Without the fix, deduplication would evict timer1 (already extracted!).
    // With the fix, timer1 is no longer in TimerKeyIndex_, so no deduplication occurs.
    auto timer2 = MakeTimer(
        "timer-2",
        /*triggerTimestamp*/ 50,
        /*systemTimestamp*/ 200,
        /*eventTimestamp*/ 10);
    store->Register({timer2});

    // Step 4: Both timers must survive — timer1 was already extracted, timer2 is new.
    EXPECT_EQ(store->GetInMemoryCount(), 2);
}

TEST_F(TTimerStoreTest, TimerHasSystemTimestampAsAlignmentBeforeAndAfterRestore)
{
    auto table = New<NTables::TInMemoryTimers>();
    auto context = MakeContext(table);
    context->Partition->LowerKey = MakeKey();
    context->Partition->UpperKey = MaxKey();
    context->Partition->SourceKey = MakeKey();
    auto timer = MakeTimer("timer", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 100);
    timer.AlignmentTimestamp = TSystemTimestamp(95);

    auto takeAlignmentTimestamp = [&] (const ITimerStorePtr& store) {
        SetWatermark(store, /*timestamp*/ 100);
        auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
        YT_VERIFY(batch.size() == 1);
        return batch[0]->AlignmentTimestamp;
    };
    {
        auto store = CreateTimerStore(context, MakeDynamicContext());
        WaitFor(store->Init()).ThrowOnError();
        store->Register({timer});
        store->Sync(/*tx*/ nullptr);
        // The timers table does not keep the alignment timestamp.
        EXPECT_EQ(takeAlignmentTimestamp(store), TSystemTimestamp(100));
    }

    auto restoredStore = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(restoredStore->Init()).ThrowOnError();
    EXPECT_EQ(takeAlignmentTimestamp(restoredStore), TSystemTimestamp(100));
}

TEST_F(TTimerStoreTest, PersistedTimerUnregisteredAndRegisteredAgainInOneEpochIsKept)
{
    auto table = New<NTables::TInMemoryTimers>();
    auto context = MakeContext(table);
    context->Partition->LowerKey = MakeKey();
    context->Partition->UpperKey = MaxKey();
    context->Partition->SourceKey = MakeKey();
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();

    store->Register({MakeTimer("timer", /*triggerTimestamp*/ 50)});
    store->Sync(/*tx*/ nullptr);
    ASSERT_EQ(std::ssize(LoadAll(table, context)), 1);

    SetWatermark(store, /*timestamp*/ 100);
    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
    ASSERT_EQ(std::ssize(batch), 1);
    store->Unregister(batch);
    // A replay of the input message of a Swift computation adds the timer again in the same epoch.
    store->Register({MakeTimer("timer", /*triggerTimestamp*/ 50)});
    store->Sync(/*tx*/ nullptr);

    EXPECT_EQ(store->GetInMemoryCount(), 1);
    EXPECT_EQ(std::ssize(LoadAll(table, context)), 1);
}

TEST_F(TTimerStoreTest, RestoreKeepsEqualTimersOneOfWhichWasTaken)
{
    for (bool bothTaken : {false, true}) {
        SCOPED_TRACE(bothTaken ? "BothTaken" : "OneTaken");
        auto table = New<NTables::TInMemoryTimers>();
        auto context = MakeContext(table, ETimeType::SystemTime, /*deduplicateEqualTimestamps*/ true);
        context->Partition->LowerKey = MakeKey();
        context->Partition->UpperKey = MaxKey();
        context->Partition->SourceKey = MakeKey();
        {
            auto store = CreateTimerStore(context, MakeDynamicContext());
            WaitFor(store->Init()).ThrowOnError();
            store->Register({MakeTimer("timer-1", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 100, /*eventTimestamp*/ 20)});
            SetWatermark(store, /*timestamp*/ 100);
            // The taken timer stays registered: its caller acknowledges it later.
            ASSERT_EQ(std::ssize(store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB)), 1);
            store->Register({MakeTimer("timer-2", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 200, /*eventTimestamp*/ 10)});
            if (bothTaken) {
                SetWatermark(store, /*timestamp*/ 100);
                ASSERT_EQ(std::ssize(store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB)), 1);
            }
            store->Sync(/*tx*/ nullptr);
        }
        ASSERT_EQ(std::ssize(LoadAll(table, context)), 2);

        // A restart forgets what the callers did with the taken timers, so both fire again.
        auto restoredStore = CreateTimerStore(context, MakeDynamicContext());
        WaitFor(restoredStore->Init()).ThrowOnError();
        EXPECT_EQ(restoredStore->GetInMemoryCount(), 2);
        SetWatermark(restoredStore, /*timestamp*/ 100);
        auto batch = restoredStore->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
        ASSERT_EQ(std::ssize(batch), 2);
        restoredStore->Unregister(batch);
        restoredStore->Sync(/*tx*/ nullptr);
        EXPECT_TRUE(LoadAll(table, context).empty());
    }
}

TEST_F(TTimerStoreTest, RestoredEqualTimerDeduplicatesNewTimerOnceTheOtherIsTaken)
{
    auto table = New<NTables::TInMemoryTimers>();
    auto context = MakeContext(table, ETimeType::SystemTime, /*deduplicateEqualTimestamps*/ true);
    context->Partition->LowerKey = MakeKey();
    context->Partition->UpperKey = MaxKey();
    context->Partition->SourceKey = MakeKey();
    {
        auto store = CreateTimerStore(context, MakeDynamicContext());
        WaitFor(store->Init()).ThrowOnError();
        store->Register({MakeTimer("timer-1", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 100, /*eventTimestamp*/ 20)});
        SetWatermark(store, /*timestamp*/ 100);
        ASSERT_EQ(std::ssize(store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB)), 1);
        store->Register({MakeTimer("timer-2", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 200, /*eventTimestamp*/ 10)});
        store->Sync(/*tx*/ nullptr);
    }

    auto restoredStore = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(restoredStore->Init()).ThrowOnError();
    SetWatermark(restoredStore, /*timestamp*/ 100);
    auto takenBatch = restoredStore->GetNextBatch({TimerStreamId}, /*maxRows*/ 1, /*maxByteSize*/ 1_MB);
    ASSERT_EQ(std::ssize(takenBatch), 1);

    // The restored timer that is still pending gives way to a new equal timer with an earlier event
    // timestamp, as a registered timer does.
    restoredStore->Register({MakeTimer("timer-3", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 300, /*eventTimestamp*/ 5)});
    EXPECT_EQ(restoredStore->GetInMemoryCount(), 2);
    SetWatermark(restoredStore, /*timestamp*/ 100);
    auto batch = restoredStore->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
    ASSERT_EQ(std::ssize(batch), 1);
    EXPECT_EQ(batch[0]->MessageId, TMessageId("timer-3"));

    restoredStore->Unregister(takenBatch);
    restoredStore->Unregister(batch);
    restoredStore->Sync(/*tx*/ nullptr);
    EXPECT_TRUE(LoadAll(table, context).empty());
}

TEST_F(TTimerStoreTest, DeduplicatedTimerUnregisteredThroughAnotherObjectStaysUnregistered)
{
    auto context = MakeContext(/*table*/ nullptr, ETimeType::SystemTime, /*deduplicateEqualTimestamps*/ true);
    auto store = CreateTimerStore(context, MakeDynamicContext());
    WaitFor(store->Init()).ThrowOnError();
    auto lateTimer = MakeTimer("timer-late", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 100, /*eventTimestamp*/ 20);
    auto earlyTimer = MakeTimer("timer-early", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 100, /*eventTimestamp*/ 10);
    store->Register({lateTimer, earlyTimer});

    store->Unregister({New<TInputTimer>(TTimer(lateTimer))});

    EXPECT_EQ(store->GetInMemoryCount(), 1);
    SetWatermark(store, /*timestamp*/ 100);
    auto batch = store->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
    ASSERT_EQ(std::ssize(batch), 1);
    EXPECT_EQ(batch[0]->MessageId, TMessageId("timer-early"));
}

TEST_F(TTimerStoreTest, RestoredTimerEvictedAndRegisteredAgainInOneEpochIsDeduplicated)
{
    for (bool registerAgainFirst : {false, true}) {
        SCOPED_TRACE(registerAgainFirst ? "RegisterAgainFirst" : "EvictFirst");
        auto table = New<NTables::TInMemoryTimers>();
        auto context = MakeContext(table, ETimeType::SystemTime, /*deduplicateEqualTimestamps*/ true);
        context->Partition->LowerKey = MakeKey();
        context->Partition->UpperKey = MaxKey();
        context->Partition->SourceKey = MakeKey();
        auto makeLateTimer = [&] {
            return MakeTimer("timer-late", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 100, /*eventTimestamp*/ 20);
        };
        {
            auto store = CreateTimerStore(context, MakeDynamicContext());
            WaitFor(store->Init()).ThrowOnError();
            store->Register({makeLateTimer()});
            store->Sync(/*tx*/ nullptr);
        }

        auto restoredStore = CreateTimerStore(context, MakeDynamicContext());
        WaitFor(restoredStore->Init()).ThrowOnError();
        auto earlyTimer = MakeTimer("timer-early", /*triggerTimestamp*/ 50, /*systemTimestamp*/ 200, /*eventTimestamp*/ 10);
        // A replayed input registers the restored timer again, before or after the equal timer that evicts it.
        if (registerAgainFirst) {
            restoredStore->Register({makeLateTimer()});
            restoredStore->Register({earlyTimer});
        } else {
            restoredStore->Register({earlyTimer});
            restoredStore->Register({makeLateTimer()});
        }
        restoredStore->Sync(/*tx*/ nullptr);

        EXPECT_EQ(restoredStore->GetInMemoryCount(), 1);
        auto persisted = LoadAll(table, context);
        ASSERT_EQ(std::ssize(persisted), 1);
        EXPECT_EQ(persisted[0].second.MessageId, TMessageId("timer-early"));
        SetWatermark(restoredStore, /*timestamp*/ 100);
        auto batch = restoredStore->GetNextBatch({TimerStreamId}, /*maxRows*/ 100, /*maxByteSize*/ 1_MB);
        ASSERT_EQ(std::ssize(batch), 1);
        EXPECT_EQ(batch[0]->MessageId, TMessageId("timer-early"));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
