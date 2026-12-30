#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/external_state_manager.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/traverse.h>
#include <yt/yt/flow/library/cpp/common/trigger_condition.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/flow/library/cpp/computation/computation_base.h>
#include <yt/yt/flow/library/cpp/computation/key_visitor.h>
#include <yt/yt/flow/library/cpp/computation/key_visitor_store.h>

#include <yt/yt/flow/library/cpp/computation/job_state/state_manager.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/flow/library/cpp/tables/unittests/mock/key_states.h>
#include <yt/yt/flow/library/cpp/tables/unittests/mock/key_visitor_states.h>
#include <yt/yt/flow/library/cpp/tables/unittests/mock/partition_states.h>

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/library/profiling/sensor.h>

#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <util/system/type_name.h>

#include <algorithm>
#include <cmath>
#include <set>
#include <utility>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TScriptedJoinerParameters
    : public IExternalStateJoiner::TParameters
{
    REGISTER_YSON_STRUCT(TScriptedJoinerParameters);

    static void Register(TRegistrar /*registrar*/)
    { }
};

struct TScriptedJoinerDynamicParameters
    : public IExternalStateJoiner::TDynamicParameters
{
    REGISTER_YSON_STRUCT(TScriptedJoinerDynamicParameters);

    static void Register(TRegistrar /*registrar*/)
    { }
};

//! A visitor-driven joiner whose List serves the keys scripted for the test and records every
//! range it is asked for. The registry builds it inside TJobStateManager, so the script and the
//! record are process-wide.
class TScriptedVisitorDrivenJoiner
    : public IExternalStateJoiner
{
public:
    YT_FLOW_EXTEND_PARAMETERS(TScriptedJoinerParameters);
    YT_FLOW_EXTEND_DYNAMIC_PARAMETERS(TScriptedJoinerDynamicParameters);

    static constexpr bool VisitorDriven = true;

    TScriptedVisitorDrivenJoiner(
        TExternalStateJoinerContextPtr /*context*/,
        TDynamicExternalStateJoinerContextPtr /*dynamicContext*/)
    { }

    bool IsVisitorDriven() const override
    {
        return true;
    }

    TFuture<TListResult> List(TFilter filter, i64 limit, std::optional<TKey> offsetExclusive) override
    {
        auto lower = filter.LowerKey.value_or(MinKey());
        auto upper = filter.UpperKey.value_or(MaxKey());
        auto guard = Guard(Lock());
        ListedRanges().push_back(TKeyRange{.Lower = lower, .Upper = upper});
        TListResult result;
        for (const auto& key : Keys()) {
            if (key < lower || key >= upper || (offsetExclusive && key <= *offsetExclusive)) {
                continue;
            }
            if (std::ssize(result.Keys) == limit) {
                result.OffsetExclusive = result.Keys.back();
                break;
            }
            result.Keys.push_back(key);
        }
        // A capped read covers only the keys before its last one, as the visitor assumes.
        ListedUpTo() = std::ssize(result.Keys) == limit ? result.Keys.back() : upper;
        return MakeFuture(std::move(result));
    }

    void RetainListed(const TKeyRange& range, const std::set<TKey>& visitKeys) override
    {
        auto guard = Guard(Lock());
        ++RetainCalls();
        for (const auto& key : visitKeys) {
            YT_VERIFY(range.Contains(key));
            RetainedKeys().insert(key);
            if (key >= ListedUpTo()) {
                ++VisitsAheadOfListedRows();
            }
        }
    }

    IStateHolderPtr GetState(const TKey& /*key*/) override
    {
        return nullptr;
    }

    TFuture<void> PreloadKeyStates(const THashSet<TKey>& /*keys*/) override
    {
        return OKFuture;
    }

    NTableClient::TTableSchemaPtr GetKeySchema() const override
    {
        return nullptr;
    }

    const IPayloadConverterCachePtr& GetConverterCache() const override
    {
        static const IPayloadConverterCachePtr Null;
        return Null;
    }

    const std::optional<THashSet<TStreamId>>& GetKeyProviderStreams() const override
    {
        static const std::optional<THashSet<TStreamId>> Null;
        return Null;
    }

    bool HasKeySchemaOverride() const override
    {
        return false;
    }

    void Reset() override
    { }

    void ValidateStateClass(const std::type_info& /*expectedStateType*/) const override
    { }

    IExternalStateJoiner::TParametersPtr GetParametersBase() const override
    {
        return nullptr;
    }

    IExternalStateJoiner::TDynamicParametersPtr GetDynamicParametersBase() const override
    {
        return nullptr;
    }

    static void Script(std::vector<TKey> keys)
    {
        auto guard = Guard(Lock());
        std::sort(keys.begin(), keys.end());
        Keys() = std::move(keys);
        ListedRanges().clear();
        RetainedKeys().clear();
        RetainCalls() = 0;
        ListedUpTo() = MaxKey();
        VisitsAheadOfListedRows() = 0;
    }

    static std::vector<TKeyRange> TakeListedRanges()
    {
        auto guard = Guard(Lock());
        return std::exchange(ListedRanges(), {});
    }

    static std::set<TKey> TakeRetainedKeys()
    {
        auto guard = Guard(Lock());
        return std::exchange(RetainedKeys(), {});
    }

    static int TakeRetainCalls()
    {
        auto guard = Guard(Lock());
        return std::exchange(RetainCalls(), 0);
    }

    //! Visits of keys the preceding List has not read up to: they would miss their joined row.
    static int TakeVisitsAheadOfListedRows()
    {
        auto guard = Guard(Lock());
        return std::exchange(VisitsAheadOfListedRows(), 0);
    }

private:
    static TSpinLock& Lock()
    {
        static TSpinLock Lock;
        return Lock;
    }

    static std::vector<TKey>& Keys()
    {
        static std::vector<TKey> Keys;
        return Keys;
    }

    static std::vector<TKeyRange>& ListedRanges()
    {
        static std::vector<TKeyRange> Ranges;
        return Ranges;
    }

    static std::set<TKey>& RetainedKeys()
    {
        static std::set<TKey> Keys;
        return Keys;
    }

    static int& RetainCalls()
    {
        static int Calls = 0;
        return Calls;
    }

    static TKey& ListedUpTo()
    {
        static TKey UpTo = MaxKey();
        return UpTo;
    }

    static int& VisitsAheadOfListedRows()
    {
        static int Visits = 0;
        return Visits;
    }
};

YT_FLOW_DEFINE_EXTERNAL_STATE_JOINER(TScriptedVisitorDrivenJoiner);

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TBlockingListKeyStates
    : public NTables::TInMemoryKeyStates
{
public:
    explicit TBlockingListKeyStates(int blockOnCall = 1)
        : RemainingCalls_(blockOnCall)
    { }

    TFuture<TListResult> List(
        TTableKeyFilter filter,
        i64 limit,
        std::optional<TTableKey> offsetExclusive = std::nullopt) override
    {
        auto result = WaitFor(NTables::TInMemoryKeyStates::List(
            std::move(filter),
            limit,
            std::move(offsetExclusive)))
            .ValueOrThrow();
        if (--RemainingCalls_ != 0) {
            return MakeFuture(std::move(result));
        }

        BlockedListStartedPromise_.Set();
        return ReleaseListPromise_.ToFuture().Apply(BIND([
            result = std::move(result)
        ] () mutable {
            return std::move(result);
        }));
    }

    TFuture<void> GetBlockedListStartedFuture() const
    {
        return BlockedListStartedPromise_.ToFuture();
    }

    void ReleaseList()
    {
        ReleaseListPromise_.Set();
    }

private:
    int RemainingCalls_;
    const TPromise<void> BlockedListStartedPromise_ = NewPromise<void>();
    const TPromise<void> ReleaseListPromise_ = NewPromise<void>();
};

////////////////////////////////////////////////////////////////////////////////

bool RangesCoverUintSpan(std::vector<TKeyRange> ranges, ui64 lower, ui64 upper)
{
    std::sort(ranges.begin(), ranges.end(), [] (const TKeyRange& lhs, const TKeyRange& rhs) {
        return lhs.Lower < rhs.Lower;
    });
    auto reached = MakeUintKey(lower);
    const auto end = MakeUintKey(upper);
    for (const auto& range : ranges) {
        if (reached >= end) {
            break;
        }
        if (reached < range.Lower) {
            return false;
        }
        if (reached < range.Upper) {
            reached = range.Upper;
        }
    }
    return reached >= end;
}

class TKeyVisitorTest
    : public ::testing::Test
{
protected:
    const TComputationId ComputationId = TComputationId("c");
    const TStreamId StreamId = TStreamId("s");
    const TStreamId SecondStreamId = TStreamId("s2");

    NTables::TInMemoryKeyStatesPtr KeyStates_ = New<NTables::TInMemoryKeyStates>();
    NTables::TInMemoryKeyVisitorStatesPtr KeyVisitorStates_ = New<NTables::TInMemoryKeyVisitorStates>();
    ITimeProviderPtr TimeProvider_ = New<TFakeTimeProvider>();
    TActionQueuePtr Queue_ = New<TActionQueue>("KeyVisitorTest");

    void SeedKeys(const std::vector<TKey>& keys, const TStateName& name)
    {
        for (const auto& key : keys) {
            KeyStates_->Set({ComputationId, key, name});
        }
    }

    TJobStateManagerPtr MakeStateManagerWithScriptedJoiner(
        const TStateName& joinerName = {},
        NTables::IKeyStatesPtr keyStates = nullptr)
    {
        auto context = New<TJobStateManagerContext>();
        context->ComputationId = ComputationId;
        context->PartitionId = TPartitionId(TGuid::Create());
        context->Logger = NLogging::TLogger("KeyVisitorTest");
        context->Profiler = NProfiling::TProfiler();
        context->StatusProfiler = CreateSyncStatusProfiler();
        context->SerializedInvoker = Queue_->GetInvoker();
        context->KeyStates = keyStates ? std::move(keyStates) : KeyStates_;
        context->PartitionStates = New<NTables::TInMemoryPartitionStates>();
        context->PipelinePath = NYPath::TRichYPath("//pipeline");
        context->PipelinePath.SetCluster("test");

        auto joinerSpec = New<TExternalStateJoinerSpec>();
        joinerSpec->ExternalStateJoinerClassName = TypeName<TScriptedVisitorDrivenJoiner>();
        // clang-format off
        joinerSpec->Parameters = NYTree::BuildYsonNodeFluently()
            .BeginMap()
            .EndMap()
            ->AsMap();
        // clang-format on
        if (joinerName != "") {
            context->ExternalStateJoiners[joinerName] = std::move(joinerSpec);
        }

        auto dynamicContext = New<TDynamicJobStateManagerContext>();
        dynamicContext->StateManager = New<TDynamicStateManagerSpec>();
        return New<TJobStateManager>(std::move(context), std::move(dynamicContext));
    }

    TKeyVisitorContextPtr MakeContext(
        TKeyRange partitionRange,
        std::optional<THashSet<TStateName>> names,
        int bucketCount,
        TJobStateManagerPtr stateManager = nullptr,
        std::optional<THashSet<TStateName>> externalNames = std::nullopt,
        std::optional<THashSet<TStateName>> weakExternalNames = std::nullopt)
    {
        auto spec = New<TKeyVisitorStreamSpec>();
        spec->Names = std::move(names);
        spec->ExternalNames = std::move(externalNames);
        spec->WeakExternalNames = std::move(weakExternalNames);
        spec->BucketCount = bucketCount;

        auto ctx = New<TKeyVisitorContext>();
        ctx->ComputationId = ComputationId;
        ctx->StreamId = StreamId;
        ctx->Spec = std::move(spec);
        ctx->PartitionRange = std::move(partitionRange);
        ctx->StateManager = stateManager ? std::move(stateManager) : MakeStateManagerWithScriptedJoiner();
        ctx->KeyVisitorStates = KeyVisitorStates_;
        ctx->TimeProvider = TimeProvider_;
        ctx->SerializedInvoker = Queue_->GetInvoker();
        ctx->Logger = NLogging::TLogger("KeyVisitorTest");
        ctx->StatusProfiler = CreateSyncStatusProfiler();
        return ctx;
    }

    TDynamicKeyVisitorContextPtr MakeDynamicContext(
        TDuration period,
        i64 bufferRowLimit,
        i64 maxScanRowsPerIteration = 10'000,
        TDuration backgroundFillPeriod = TDuration::MilliSeconds(50),
        bool finite = true,
        bool fullFinalPass = true)
    {
        auto dynSpec = New<TDynamicKeyVisitorStreamSpec>();
        dynSpec->Period = period;
        dynSpec->BufferRowLimit = NYTree::TSize(bufferRowLimit);
        dynSpec->MaxScanRowsPerIteration = NYTree::TSize(maxScanRowsPerIteration);
        dynSpec->BackgroundFillPeriod = backgroundFillPeriod;
        dynSpec->Finite = finite;
        dynSpec->FullFinalPass = fullFinalPass;

        auto ctx = New<TDynamicKeyVisitorContext>();
        ctx->DynamicSpec = std::move(dynSpec);
        ctx->Draining = false;
        return ctx;
    }

    //! Pulls visits until |stopCount| keys are collected (or the timeout fires),
    //! appending them — without deduplication — to |out|. Returns the number of
    //! keys appended by this call.
    i64 DrainKeys(
        const TKeyVisitorPtr& visitor,
        std::vector<TKey>* out,
        i64 stopCount,
        i64 batchSize = 100,
        TDuration timeout = TDuration::Seconds(5))
    {
        i64 added = 0;
        const auto deadline = TInstant::Now() + timeout;
        while (added < stopCount && TInstant::Now() < deadline) {
            // GetNextBatch must run on the visitor's serialized invoker — that
            // is the same thread the background fill writes Buffer_ from.
            auto visits = WaitFor(BIND([visitor, batchSize] {
                return visitor->GetNextBatch(batchSize);
            })
                    .AsyncVia(Queue_->GetInvoker())
                    .Run())
                .ValueOrThrow();
            for (auto& visit : visits) {
                out->push_back(visit.Key);
                ++added;
            }
            if (visits.empty()) {
                TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(20));
            }
        }
        return added;
    }

    void SyncOnQueue(const TKeyVisitorPtr& visitor)
    {
        WaitFor(BIND([visitor] {
            // The in-memory backend ignores the transaction.
            visitor->Sync(/*transaction*/ nullptr);
            visitor->Commit();
        })
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    void StopOnQueue(const TKeyVisitorPtr& visitor)
    {
        WaitFor(BIND([visitor] {
            visitor->Stop();
        })
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    void SetUpstreamCompletedOnQueue(const TKeyVisitorPtr& visitor)
    {
        WaitFor(BIND([visitor] {
            visitor->SetUpstreamCompleted();
        })
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    //! A computation reading two input streams, with the visit stream following
    //! |upstreamStreams|.
    TComputationSpecPtr MakeComputationSpec(std::optional<THashSet<TStreamId>> upstreamStreams)
    {
        auto streamSpec = New<TKeyVisitorStreamSpec>();
        streamSpec->UpstreamStreams = std::move(upstreamStreams);

        auto spec = New<TComputationSpec>();
        spec->InputStreamIds = {StreamId, SecondStreamId};
        spec->KeyVisitorStreams = {{StreamId, std::move(streamSpec)}};
        return spec;
    }

    //! Delivers one epoch's worth of the decision BuildInflights makes: the visitor hears
    //! about the completion only when every stream it follows is in
    //! |completedUpstreamStreams|.
    void ApplyUpstreamCompletionOnQueue(
        const TKeyVisitorPtr& visitor,
        const TComputationSpecPtr& spec,
        const THashSet<TStreamId>& completedUpstreamStreams)
    {
        if (IsKeyVisitorUpstreamCompleted(*spec, StreamId, completedUpstreamStreams)) {
            SetUpstreamCompletedOnQueue(visitor);
        }
    }

    void ReconfigureOnQueue(
        const TKeyVisitorPtr& visitor,
        const TDynamicKeyVisitorContextPtr& dynamicContext)
    {
        // Reconfigure asserts the visitor's serialized-invoker affinity.
        WaitFor(BIND([visitor, dynamicContext] {
            visitor->Reconfigure(dynamicContext);
        })
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    bool IsEmptyOnQueue(const TKeyVisitorPtr& visitor)
    {
        return WaitFor(BIND([visitor, this] {
            auto inflight = visitor->BuildInflight(TSystemTimestamp());
            const auto it = inflight.find(StreamId);
            return it != inflight.end() && it->second->Empty;
        })
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ValueOrThrow();
    }

    TInflightMetricsPtr ReadMetricsOnQueue(
        const TKeyVisitorPtr& visitor,
        TSystemTimestamp now = TSystemTimestamp())
    {
        return WaitFor(BIND([visitor, now, this] {
            return visitor->BuildInflight(now).at(StreamId)->InflightMetrics;
        })
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ValueOrThrow();
    }

    void WaitForOffered(const TKeyVisitorPtr& visitor, i64 readyCount, double rate)
    {
        const auto deadline = TInstant::Now() + TDuration::Seconds(5);
        while (TInstant::Now() < deadline) {
            auto metrics = ReadMetricsOnQueue(visitor);
            if (metrics->ReadyCount == readyCount && metrics->OfferedCountPerSec &&
                std::abs(*metrics->OfferedCountPerSec - rate) < 1e-6)
            {
                EXPECT_EQ(metrics->NewCountPerSec, metrics->OfferedCountPerSec);
                return;
            }
            TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(5));
        }
        auto metrics = ReadMetricsOnQueue(visitor);
        EXPECT_EQ(metrics->ReadyCount, readyCount);
        EXPECT_NEAR(metrics->OfferedCountPerSec.value_or(-1), rate, 1e-6);
        EXPECT_EQ(metrics->NewCountPerSec, metrics->OfferedCountPerSec);
    }

    static THashSet<TKey> ToSet(const std::vector<TKey>& keys)
    {
        return THashSet<TKey>(keys.begin(), keys.end());
    }

    //! The ranges the scripted joiner has been listed over, collected until they cover the uint
    //! keys in [lower, upper) or the timeout fires: the sweep runs on in the background after the
    //! visits of a pass have been drained.
    std::vector<TKeyRange> WaitForListedCoverage(ui64 lower, ui64 upper)
    {
        std::vector<TKeyRange> listed;
        const auto deadline = TInstant::Now() + TDuration::Seconds(5);
        while (TInstant::Now() < deadline) {
            auto more = TScriptedVisitorDrivenJoiner::TakeListedRanges();
            listed.insert(listed.end(), more.begin(), more.end());
            if (RangesCoverUintSpan(listed, lower, upper)) {
                break;
            }
            TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(20));
        }
        return listed;
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TKeyVisitorTest, ReadyCountSurvivesPartialReplayOfASparseBuffer)
{
    const auto partition = MakeUintKeyRange(0, 100);
    const auto prefix = MakeUintKeyRange(0, 10);
    const auto now = TSystemTimestamp(200);
    std::set<TKey> dense;
    for (int index = 0; index < 1000; ++index) {
        dense.insert(MakeKey(ui64(index % 10), ui64(index)));
    }
    const auto loneKey = MakeUintKey(10);
    auto seed = [&] (const NTables::TInMemoryKeyStatesPtr& table) {
        for (const auto& key : dense) {
            table->Set({ComputationId, key, "/state"});
        }
        table->Set({ComputationId, loneKey, "/state"});
    };
    seed(KeyStates_);
    auto store = New<TKeyVisitorStore>(ComputationId, StreamId, partition, /*bucketCount*/ 1, KeyVisitorStates_, NLogging::TLogger("Test"));
    WaitFor(store->Init(TInstant::MilliSeconds(199'990), TDuration::MilliSeconds(10)))
        .ThrowOnError();
    store->MarkBuffered(prefix, TInstant::MilliSeconds(199'990), TDuration::MilliSeconds(10));
    store->MarkProcessed(prefix, std::ssize(dense));
    store->Sync(/*transaction*/ nullptr);

    TScriptedVisitorDrivenJoiner::Script({MakeUintKey(10), MakeUintKey(11), MakeUintKey(99)});
    auto makeVisitor = [&] (const NTables::IKeyStatesPtr& table, int cap) {
        return New<TKeyVisitor>(
            MakeContext(
                partition,
                /*names*/ std::nullopt,
                /*bucketCount*/ 1,
                MakeStateManagerWithScriptedJoiner("/weak", table),
                /*externalNames*/ std::nullopt,
                THashSet<TStateName>{"/weak"}),
            MakeDynamicContext(TDuration::MilliSeconds(10), /*bufferRowLimit*/ 1, cap));
    };
    auto waitForFirstRead = [&] (const TKeyVisitorPtr& visitor) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(5);
        while (TInstant::Now() < deadline && ReadMetricsOnQueue(visitor)->OfferedCountPerSec.value_or(0) == 0) {
            TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(5));
        }
        EXPECT_GT(ReadMetricsOnQueue(visitor)->OfferedCountPerSec.value_or(0), 0);
    };
    while (TimeProvider_->GenerateSeqNo() < static_cast<i64>(now.Underlying()) - 1) {
    }
    auto visitor = makeVisitor(KeyStates_, /*cap*/ 3);
    WaitFor(visitor->Init())
        .ThrowOnError();
    waitForFirstRead(visitor);
    StopOnQueue(visitor);
    const auto before = ReadMetricsOnQueue(visitor, now)->ReadyCount.value();
    SyncOnQueue(visitor);
    visitor.Reset();

    auto gated = New<TBlockingListKeyStates>();
    seed(gated);
    auto restarted = makeVisitor(gated, /*cap*/ 2);
    WaitFor(restarted->Init())
        .ThrowOnError();
    WaitFor(gated->GetBlockedListStartedFuture().WithTimeout(TDuration::Seconds(10)))
        .ThrowOnError();
    const auto cold = ReadMetricsOnQueue(restarted, now)->ReadyCount.value();
    gated->ReleaseList();
    waitForFirstRead(restarted);
    StopOnQueue(restarted);
    auto metrics = ReadMetricsOnQueue(restarted, now);
    const auto reread = metrics->ReadyCount.value();
    EXPECT_EQ(before, 9'000);
    EXPECT_EQ(cold, before);
    EXPECT_EQ(reread, before);
    EXPECT_GT(metrics->OfferedCountPerSec.value_or(0), 0);
}

TEST_F(TKeyVisitorTest, DrainSuspendsDeliveryWithBufferedVisits)
{
    const auto first = MakeKey(10u, 1u);
    const auto second = MakeKey(10u, 2u);
    SeedKeys({first, second}, "/state");
    auto active = MakeDynamicContext(TDuration::MilliSeconds(10), /*bufferRowLimit*/ 2);
    auto visitor = New<TKeyVisitor>(MakeContext(MakeUintKeyRange(10, 11), /*names*/ std::nullopt, /*bucketCount*/ 1), active);
    WaitFor(visitor->Init())
        .ThrowOnError();

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 1, /*batchSize*/ 1);
    ASSERT_EQ(drained, std::vector<TKey>{first});
    StopOnQueue(visitor);

    auto draining = MakeDynamicContext(TDuration::MilliSeconds(10), /*bufferRowLimit*/ 2);
    draining->Draining = true;
    WaitFor(BIND([&] {
        visitor->Reconfigure(draining);
        EXPECT_TRUE(GetOrCrash(visitor->BuildInflight(TSystemTimestamp(101)), StreamId)->Suspended);
        EXPECT_TRUE(visitor->GetNextBatch(1).empty());

        visitor->Reconfigure(active);
        EXPECT_FALSE(GetOrCrash(visitor->BuildInflight(TSystemTimestamp(101)), StreamId)->Suspended);
        auto visits = visitor->GetNextBatch(1);
        ASSERT_EQ(visits.size(), 1u);
        EXPECT_EQ(visits.front().Key, second);
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
}

TEST_F(TKeyVisitorTest, ReadyAfterParentSyncWithoutProgress)
{
    constexpr int Unit = 256;
    constexpr int Now = 140;
    constexpr int Period = 100;
    auto persist = [&] (int start, int end, int scannedEnd, int stamp) {
        auto store = New<TKeyVisitorStore>(
            ComputationId,
            StreamId,
            MakeUintKeyRange(start * Unit, end * Unit),
            /*bucketCount*/ 1,
            KeyVisitorStates_,
            NLogging::TLogger("Test"));
        WaitFor(store->Init(TInstant::Seconds(stamp), TDuration::Seconds(Period)))
            .ThrowOnError();
        auto range = MakeUintKeyRange(start * Unit, scannedEnd * Unit);
        store->MarkBuffered(range, TInstant::Seconds(stamp), TDuration::Seconds(Period));
        store->MarkProcessed(range, (scannedEnd - start) * Unit);
        store->Sync(/*transaction*/ nullptr);
    };
    persist(/*start*/ 1, /*end*/ 51, /*scannedEnd*/ 51, /*stamp*/ 10);
    persist(/*start*/ 51, /*end*/ 101, /*scannedEnd*/ 71, /*stamp*/ 100);
    std::vector<TKey> keys;
    for (int hash = 51 * Unit; hash < 101 * Unit; ++hash) {
        keys.push_back(MakeKey(static_cast<ui64>(hash)));
    }
    for (bool syncParent : {false, true}) {
        if (syncParent) {
            auto parent = New<TKeyVisitorStore>(
                ComputationId,
                StreamId,
                MakeUintKeyRange(Unit, 101 * Unit),
                /*bucketCount*/ 2,
                KeyVisitorStates_,
                NLogging::TLogger("Test"));
            WaitFor(parent->Init(TInstant::Seconds(Now), TDuration::Seconds(Period)))
                .ThrowOnError();
            parent->Sync(/*transaction*/ nullptr);
        }
        auto range = MakeUintKeyRange(51 * Unit, 101 * Unit);
        TimeProvider_ = New<TFakeTimeProvider>();
        while (TimeProvider_->GenerateSeqNo() < Now - 1) {
        }
        auto gated = New<TBlockingListKeyStates>();
        for (const auto& key : keys) {
            gated->Set({ComputationId, key, "/state"});
        }
        auto visitor = New<TKeyVisitor>(
            MakeContext(range, /*names*/ std::nullopt, /*bucketCount*/ 1, MakeStateManagerWithScriptedJoiner({}, gated)),
            MakeDynamicContext(TDuration::Seconds(Period), /*bufferRowLimit*/ 1, /*maxScanRowsPerIteration*/ 2));
        WaitFor(visitor->Init())
            .ThrowOnError();
        WaitFor(gated->GetBlockedListStartedFuture().WithTimeout(TDuration::Seconds(5)))
            .ThrowOnError();
        EXPECT_EQ(ReadMetricsOnQueue(visitor, TSystemTimestamp(150))->ReadyCount, 5 * Unit);
        WaitFor(BIND([visitor, this] {
            auto inflight = GetOrCrash(visitor->BuildInflight(TSystemTimestamp(150)), StreamId);
            EXPECT_EQ(inflight->MinSystemTimestamp, ZeroSystemTimestamp);
            EXPECT_FALSE(inflight->InflightMetrics->NewCountPerSec);
            EXPECT_EQ(inflight->MinEventTimestamp, ZeroSystemTimestamp);
        }).AsyncVia(Queue_->GetInvoker())
                .Run())
            .ThrowOnError();
        gated->ReleaseList();
        WaitForOffered(visitor, /*readyCount*/ 0, 50.0 * Unit / Period);
        StopOnQueue(visitor);
        auto batch = WaitFor(BIND([visitor] {
            return visitor->GetNextBatch(1);
        }).AsyncVia(Queue_->GetInvoker())
                .Run())
            .ValueOrThrow();
        ASSERT_EQ(batch.size(), 1u);
        EXPECT_EQ(batch.front().SystemTimestamp, batch.front().AlignmentTimestamp);
        EXPECT_EQ(batch.front().EventTimestamp, TSystemTimestamp(Now));
        auto ready = ReadMetricsOnQueue(visitor, TSystemTimestamp(Now))->ReadyCount;
        ASSERT_TRUE(ready);
        EXPECT_EQ(*ready, 0);
    }
}

TEST_F(TKeyVisitorTest, ReadyUsesCombinedCoverageAfterMerge)
{
    // One key per hash unit, period 64 s. The two equal ranges are 3/4 and
    // 1/4 scanned. At t=160 they are on schedule only when taken together.
    constexpr int Half = 8192;
    constexpr int Period = 64;
    constexpr int Now = 160;
    std::vector<TKey> keys;
    for (int hash = 0; hash < 2 * Half; ++hash) {
        keys.push_back(MakeKey(static_cast<ui64>(hash)));
    }
    SeedKeys(keys, "/state");

    auto persist = [&] (int lower, int covered) {
        auto store = New<TKeyVisitorStore>(
            ComputationId,
            StreamId,
            MakeUintKeyRange(lower, lower + Half),
            /*bucketCount*/ 1,
            KeyVisitorStates_,
            NLogging::TLogger("Test"));
        WaitFor(store->Init(TInstant::Seconds(128), TDuration::Seconds(Period)))
            .ThrowOnError();
        auto prefix = MakeUintKeyRange(lower, lower + covered);
        store->MarkBuffered(prefix, TInstant::Seconds(128), TDuration::Seconds(Period));
        store->MarkProcessed(prefix, covered);
        store->Sync(/*transaction*/ nullptr);
    };
    persist(/*lower*/ 0, /*covered*/ 3 * Half / 4);
    persist(/*lower*/ Half, /*covered*/ Half / 4);

    for (int delay : {0, 8}) {
        for (auto [lower, upper] : {std::pair{0, Half}, {Half, 2 * Half}, {0, 2 * Half}}) {
            SCOPED_TRACE(::testing::Message() << "delay=" << delay << " range=[" << lower << "," << upper << ")");
            TimeProvider_ = New<TFakeTimeProvider>();
            while (TimeProvider_->GenerateSeqNo() < Now + delay - 1) {
            }
            auto visitor = New<TKeyVisitor>(
                MakeContext(MakeUintKeyRange(lower, upper), /*names*/ std::nullopt, /*bucketCount*/ 1),
                MakeDynamicContext(TDuration::Seconds(Period), /*bufferRowLimit*/ 1, /*maxScanRowsPerIteration*/ 2));
            WaitFor(visitor->Init())
                .ThrowOnError();
            if (upper == Half) {
                // The left partition alone is ahead of plan even after the delay.
                std::vector<TKey> visited;
                EXPECT_EQ(DrainKeys(visitor, &visited, /*stopCount*/ 1, /*batchSize*/ 1, /*timeout*/ TDuration::MilliSeconds(200)), 0);
                StopOnQueue(visitor);
                EXPECT_EQ(ReadMetricsOnQueue(visitor, TSystemTimestamp(Now + delay))->ReadyCount, 0);
                continue;
            }
            // The first scan establishes the offered rate.
            WaitForOffered(visitor, /*readyCount*/ 0, static_cast<double>(upper - lower) / Period);
            StopOnQueue(visitor);
            auto now = TSystemTimestamp(Now + delay);
            auto inflight = WaitFor(BIND([visitor, now, this] {
                return GetOrCrash(visitor->BuildInflight(now), StreamId);
            }).AsyncVia(Queue_->GetInvoker())
                    .Run())
                .ValueOrThrow();
            EXPECT_EQ(inflight->MinSystemTimestamp, inflight->MinEventTimestamp);
            const int offset = lower == Half ? 16 : 0;
            const int lag = std::max(0, delay + offset);
            EXPECT_EQ(inflight->MinEventTimestamp, TSystemTimestamp(Now + delay - lag));
            auto ready = inflight->InflightMetrics->ReadyCount;
            auto batch = WaitFor(BIND([visitor] {
                return visitor->GetNextBatch(1);
            }).AsyncVia(Queue_->GetInvoker())
                    .Run())
                .ValueOrThrow();
            ASSERT_EQ(batch.size(), 1u);
            EXPECT_EQ(batch.front().SystemTimestamp, batch.front().AlignmentTimestamp);
            EXPECT_EQ(batch.front().EventTimestamp, TSystemTimestamp(std::min<int>(batch.front().SystemTimestamp.Underlying(), Now - offset)));
            EXPECT_GE(batch.front().AlignmentTimestamp, now);
            auto remaining = ReadMetricsOnQueue(visitor, now)->ReadyCount;
            ASSERT_TRUE(ready && remaining);
            EXPECT_EQ(*ready, *remaining);
            // Do not sync these probes: each layout loads the same durable snapshot.
            const int due = (upper - lower) / Period * lag;
            EXPECT_EQ(*remaining, due);
        }
    }
}

TEST_F(TKeyVisitorTest, VisitTimestampsAdvanceBeforeCommittedWatermarks)
{
    const auto range = MakeUintKeyRange(0, 10'000);
    auto store = New<TKeyVisitorStore>(ComputationId, StreamId, range, /*bucketCount*/ 1, KeyVisitorStates_, NLogging::TLogger("Test"));
    WaitFor(store->Init(TInstant::Seconds(100), TDuration::Seconds(100)))
        .ThrowOnError();
    for (const auto& covered : {MakeUintKeyRange(0, 1'000), MakeUintKeyRange(2'000, 7'000)}) {
        store->MarkBuffered(covered, TInstant::Seconds(100), TDuration::Seconds(100));
        store->MarkProcessed(covered, *ExtractFirstUintFromKey(covered.Upper) - *ExtractFirstUintFromKey(covered.Lower));
    }
    store->Sync(/*transaction*/ nullptr);

    std::vector<TKey> keys;
    for (int hash = 1'000; hash < 2'000; ++hash) {
        keys.push_back(MakeUintKey(hash));
    }
    SeedKeys(keys, "/state");
    while (TimeProvider_->GenerateSeqNo() < 169) {
    }
    auto visitor = New<TKeyVisitor>(
        MakeContext(range, /*names*/ std::nullopt, /*bucketCount*/ 1),
        MakeDynamicContext(TDuration::Seconds(100), /*bufferRowLimit*/ 1, /*maxScanRowsPerIteration*/ 2));
    WaitFor(visitor->Init())
        .ThrowOnError();
    WaitForOffered(visitor, /*readyCount*/ 0, /*rate*/ 100);
    for (int page = 0; page < 2; ++page) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(5);
        std::vector<TVisit> batch;
        do {
            batch = WaitFor(BIND(&TKeyVisitor::GetNextBatch, visitor, 1)
                    .AsyncVia(Queue_->GetInvoker())
                    .Run())
                .ValueOrThrow();
            if (batch.empty()) {
                TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(5));
            }
        } while (batch.empty() && TInstant::Now() < deadline);
        ASSERT_EQ(std::ssize(batch), 1);
        EXPECT_EQ(batch.front().SystemTimestamp, TSystemTimestamp(171 + page));
        EXPECT_EQ(batch.front().AlignmentTimestamp, batch.front().SystemTimestamp);
        EXPECT_EQ(batch.front().EventTimestamp, TSystemTimestamp(160 + page));
    }
    StopOnQueue(visitor);
    WaitFor(BIND([visitor, this] {
        visitor->Sync(/*transaction*/ nullptr);
        auto now = TSystemTimestamp(180);
        auto inflight = GetOrCrash(visitor->BuildInflight(now), StreamId);
        EXPECT_EQ(inflight->MinSystemTimestamp, TSystemTimestamp(160));
        EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 2'000);
        EXPECT_EQ(inflight->MinEventTimestamp, TSystemTimestamp(160));
        // A longer period clears the plan debt but cannot advance past the issued visits.
        visitor->Reconfigure(MakeDynamicContext(TDuration::Seconds(500), /*bufferRowLimit*/ 1));
        inflight = GetOrCrash(visitor->BuildInflight(now), StreamId);
        EXPECT_EQ(inflight->InflightMetrics->Count, 0);
        EXPECT_EQ(inflight->MinSystemTimestamp, TSystemTimestamp(171));
        EXPECT_EQ(inflight->MinEventTimestamp, TSystemTimestamp(160));
        visitor->Reconfigure(MakeDynamicContext(TDuration::Seconds(100), /*bufferRowLimit*/ 1));
        visitor->Commit();
        inflight = GetOrCrash(visitor->BuildInflight(now), StreamId);
        EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 1'998);
        EXPECT_EQ(inflight->MinSystemTimestamp, TSystemTimestamp(161));
        EXPECT_EQ(inflight->MinEventTimestamp, TSystemTimestamp(161));

        visitor->Reconfigure(MakeDynamicContext(TDuration::Seconds(50), /*bufferRowLimit*/ 1));
        inflight = GetOrCrash(visitor->BuildInflight(now), StreamId);
        // At t=180 the 3,998 oldest hashes missed two 50-second rounds, and 60% of the current round is due.
        EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 13'996);
        EXPECT_EQ(inflight->MinSystemTimestamp, TSystemTimestamp(111));
        EXPECT_EQ(inflight->InflightMetrics->NewCountPerSec, 200);
        EXPECT_EQ(inflight->MinEventTimestamp, TSystemTimestamp(111));
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
}

TEST_F(TKeyVisitorTest, WatermarksWaitForBufferedAndIssuedVisitsWithoutDensityEstimate)
{
    SeedKeys({MakeUintKey(10), MakeUintKey(20)}, "/state");
    auto visitor = New<TKeyVisitor>(
        MakeContext(MakeUintKeyRange(0, 100), /*names*/ std::nullopt, /*bucketCount*/ 1),
        MakeDynamicContext(TDuration::MilliSeconds(10), /*bufferRowLimit*/ 2));
    WaitFor(visitor->Init(/*upstreamCompleted*/ true))
        .ThrowOnError();
    WaitForOffered(visitor, /*readyCount*/ 0, /*rate*/ 200);
    StopOnQueue(visitor);
    WaitFor(BIND([visitor, this] {
        auto inflight = [&] {
            return GetOrCrash(visitor->BuildInflight(TSystemTimestamp(120)), StreamId);
        };
        auto buffered = inflight();
        auto first = visitor->GetNextBatch(1);
        ASSERT_EQ(first.size(), 1u);
        EXPECT_EQ(buffered->MinSystemTimestamp, first.front().SystemTimestamp);
        EXPECT_EQ(buffered->MinEventTimestamp, first.front().EventTimestamp);
        EXPECT_EQ(inflight()->MinSystemTimestamp, first.front().SystemTimestamp);
        EXPECT_EQ(visitor->GetNextBatch(1).size(), 1u);
        visitor->Sync(/*transaction*/ nullptr);
        EXPECT_EQ(inflight()->MinSystemTimestamp, first.front().SystemTimestamp);
        EXPECT_EQ(inflight()->MinEventTimestamp, first.front().EventTimestamp);
        visitor->Commit();
        EXPECT_TRUE(inflight()->Empty);
        EXPECT_FALSE(inflight()->MinSystemTimestamp);
        EXPECT_FALSE(inflight()->MinEventTimestamp);
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
}

TEST_F(TKeyVisitorTest, InflightReadRespectsSlowerPeriod)
{
    auto gated = New<TBlockingListKeyStates>();
    const auto key = MakeUintKey(80);
    gated->Set({ComputationId, key, "/state"});
    auto visitor = New<TKeyVisitor>(
        MakeContext(MakeUintKeyRange(0, 100), /*names*/ std::nullopt, /*bucketCount*/ 1, MakeStateManagerWithScriptedJoiner({}, gated)),
        MakeDynamicContext(TDuration::MilliSeconds(10), /*bufferRowLimit*/ 1));
    WaitFor(visitor->Init(/*upstreamCompleted*/ true))
        .ThrowOnError();
    WaitFor(gated->GetBlockedListStartedFuture().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();

    ReconfigureOnQueue(visitor, MakeDynamicContext(TDuration::Hours(1), /*bufferRowLimit*/ 1));
    gated->ReleaseList();
    std::vector<TKey> keys;
    EXPECT_EQ(DrainKeys(visitor, &keys, /*stopCount*/ 1, /*batchSize*/ 1, /*timeout*/ TDuration::MilliSeconds(200)), 0);
    ReconfigureOnQueue(visitor, MakeDynamicContext(TDuration::MilliSeconds(10), /*bufferRowLimit*/ 1));
    EXPECT_EQ(DrainKeys(visitor, &keys, /*stopCount*/ 1), 1);
    EXPECT_EQ(keys, std::vector<TKey>{key});
    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, SplitInsideHashReadsAllDueGaps)
{
    const auto key = [] (TStringBuf suffix) {
        return MakeKey(ui64(5), suffix);
    };
    const TKeyRange parent{key("a"), MakeUintKey(10)};
    auto store = New<TKeyVisitorStore>(ComputationId, StreamId, parent, /*bucketCount*/ 1, KeyVisitorStates_, NLogging::TLogger("Test"));
    WaitFor(store->Init(TInstant::Seconds(100), TDuration::Seconds(100)))
        .ThrowOnError();
    for (const TKeyRange& island : {TKeyRange{key("a"), key("b")}, TKeyRange{key("m"), key("n")}}) {
        store->MarkBuffered(island, TInstant::Seconds(100), TDuration::Seconds(100));
        store->MarkProcessed(island, /*keyCount*/ 0);
    }
    store->Sync(/*transaction*/ nullptr);
    while (TimeProvider_->GenerateSeqNo() < 130) {
    }
    const std::vector<TKey> expected{key("c"), key("o")};
    SeedKeys(expected, "/state");
    auto visitor = New<TKeyVisitor>(MakeContext({key("a"), key("z")}, /*names*/ std::nullopt, /*bucketCount*/ 1),
        MakeDynamicContext(TDuration::Seconds(100), /*bufferRowLimit*/ 10));
    WaitFor(visitor->Init(/*upstreamCompleted*/ true))
        .ThrowOnError();
    std::vector<TKey> visited;
    EXPECT_EQ(DrainKeys(visitor, &visited, /*stopCount*/ 2), 2);
    EXPECT_EQ(ToSet(visited), ToSet(expected));
    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, OneHashPassKeepsCreditUntilDueAndRotates)
{
    const auto key = MakeUintKey(5);
    SeedKeys({key}, "/state");
    auto visitor = New<TKeyVisitor>(
        MakeContext(MakeUintKeyRange(5, 6), /*names*/ std::nullopt, /*bucketCount*/ 1),
        MakeDynamicContext(TDuration::MilliSeconds(500), /*bufferRowLimit*/ 1, /*maxScanRowsPerIteration*/ 10,
            /*backgroundFillPeriod*/ TDuration::MilliSeconds(10)));
    WaitFor(visitor->Init())
        .ThrowOnError();

    std::vector<TKey> keys;
    EXPECT_EQ(DrainKeys(visitor, &keys, /*stopCount*/ 2, /*batchSize*/ 1, /*timeout*/ TDuration::MilliSeconds(1'350)), 2);
    EXPECT_EQ(keys, (std::vector<TKey>{key, key}));
    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, ThirteenSecondsOfDebtUsesConfiguredCatchupRate)
{
    const auto range = MakeUintKeyRange(0, 10'000);
    auto store = New<TKeyVisitorStore>(ComputationId, StreamId, range, /*bucketCount*/ 1, KeyVisitorStates_, NLogging::TLogger("Test"));
    WaitFor(store->Init(TInstant::Seconds(100), TDuration::Seconds(100)))
        .ThrowOnError();
    const auto prefix = MakeUintKeyRange(0, 1'000);
    store->MarkBuffered(prefix, TInstant::Seconds(100), TDuration::Seconds(100));
    store->MarkProcessed(prefix, /*keyCount*/ 0);
    store->Sync(/*transaction*/ nullptr);
    while (TimeProvider_->GenerateSeqNo() < 122) {
    }

    TScriptedVisitorDrivenJoiner::Script({MakeUintKey(1'000), MakeUintKey(1'100)});
    auto context = MakeContext(range, /*names*/ THashSet<TStateName>{}, /*bucketCount*/ 1, MakeStateManagerWithScriptedJoiner("/strong"), THashSet<TStateName>{"/strong"});
    auto dynamic = MakeDynamicContext(TDuration::Seconds(100), /*bufferRowLimit*/ 1, /*maxScanRowsPerIteration*/ 10,
        /*backgroundFillPeriod*/ TDuration::Seconds(1));
    dynamic->DynamicSpec->CatchupSpeedupMultiplier = 2;
    auto visitor = New<TKeyVisitor>(context, dynamic);
    WaitFor(visitor->Init())
        .ThrowOnError();

    std::vector<TKeyRange> listed;
    const auto deadline = TInstant::Now() + TDuration::Seconds(5);
    while (listed.empty() && TInstant::Now() < deadline) {
        listed = TScriptedVisitorDrivenJoiner::TakeListedRanges();
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(20));
    }
    StopOnQueue(visitor);
    ASSERT_EQ(listed.size(), 1u);
    EXPECT_EQ(listed.front().Lower, prefix.Upper);
    // One tick earns 100 hashes at the normal rate and 200 at twice that rate.
    EXPECT_EQ(*ExtractFirstUintFromKey(listed.front().Upper), 1'200u);

    WaitFor(BIND([visitor, this] {
        auto first = visitor->GetNextBatch(1);
        ASSERT_EQ(first.size(), 1u);
        EXPECT_EQ(first.front().SystemTimestamp, first.front().AlignmentTimestamp);
        EXPECT_EQ(first.front().EventTimestamp, first.front().SystemTimestamp);
        visitor->Sync(/*transaction*/ nullptr);
        auto inflight = GetOrCrash(visitor->BuildInflight(TSystemTimestamp(124)), StreamId);
        EXPECT_EQ(inflight->MinSystemTimestamp, TSystemTimestamp(124));
        visitor->Commit();
        inflight = GetOrCrash(visitor->BuildInflight(TSystemTimestamp(124)), StreamId);
        // Two keys in 200 hashes imply one visit per second. One visit is still due.
        EXPECT_EQ(inflight->InflightMetrics->ReadyCount, 1);
        EXPECT_DOUBLE_EQ(inflight->InflightMetrics->OfferedCountPerSec.value_or(-1), 1.0);
        EXPECT_EQ(inflight->MinSystemTimestamp, TSystemTimestamp(123));
        auto second = visitor->GetNextBatch(1);
        ASSERT_EQ(second.size(), 1u);
        EXPECT_EQ(second.front().SystemTimestamp, first.front().SystemTimestamp);
        EXPECT_EQ(second.front().EventTimestamp, second.front().SystemTimestamp);
        EXPECT_EQ(second.front().AlignmentTimestamp, first.front().AlignmentTimestamp);
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
}

TEST_F(TKeyVisitorTest, ShortDebtUsesCatchupRateAcrossSmallRanges)
{
    // At t=113 only the first 13,000 hashes are due. Each committed island leaves a ten-hash gap.
    const auto range = MakeUintKeyRange(0, 100'000);
    auto store = New<TKeyVisitorStore>(ComputationId, StreamId, range, /*bucketCount*/ 1, KeyVisitorStates_, NLogging::TLogger("Test"));
    WaitFor(store->Init(TInstant::Seconds(100), TDuration::Seconds(100)))
        .ThrowOnError();
    for (int lower = 0; lower < 4'000; lower += 20) {
        auto island = MakeUintKeyRange(lower, lower + 10);
        store->MarkBuffered(island, TInstant::Seconds(100), TDuration::Seconds(100));
        store->MarkProcessed(island, /*keyCount*/ 0);
    }
    store->Sync(/*transaction*/ nullptr);
    while (TimeProvider_->GenerateSeqNo() < 112) {
    }
    TScriptedVisitorDrivenJoiner::Script({});
    auto context = MakeContext(range, /*names*/ THashSet<TStateName>{}, /*bucketCount*/ 1, MakeStateManagerWithScriptedJoiner("/strong"), THashSet<TStateName>{"/strong"});
    auto dynamic = MakeDynamicContext(TDuration::Seconds(100), /*bufferRowLimit*/ 500, /*maxScanRowsPerIteration*/ 10,
        /*backgroundFillPeriod*/ TDuration::MilliSeconds(100));
    auto visitor = New<TKeyVisitor>(context, dynamic);
    const auto start = TInstant::Now();
    WaitFor(visitor->Init())
        .ThrowOnError();

    // A 100 ms fill can spend its hash budget on fifteen gaps. One gap per tick would only cover 500 hashes in five seconds.
    ui64 scanned = 0;
    while (scanned < 1'500 && TInstant::Now() - start < TDuration::Seconds(5)) {
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(10));
        for (const auto& listed : TScriptedVisitorDrivenJoiner::TakeListedRanges()) {
            scanned += *ExtractFirstUintFromKey(listed.Upper) - *ExtractFirstUintFromKey(listed.Lower);
        }
    }
    const auto elapsed = TInstant::Now() - start;
    StopOnQueue(visitor);
    EXPECT_GE(scanned, 1'500u);
    EXPECT_LE(scanned, std::ceil(1'500 * elapsed.SecondsFloat()));
}

TEST_F(TKeyVisitorTest, InternalStateManagerRejectsTimestampFiltering)
{
    auto manager = MakeStateManagerWithScriptedJoiner();
    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(manager->ListKeyStates({}, 10, TSystemTimestamp(0))).ValueOrThrow(),
        "Timestamp filtering of internal states is not supported");
}

TEST_F(TKeyVisitorTest, VisitKeepsTimestampUpperBoundAcrossPages)
{
    auto key = MakeUintKey(5);
    TScriptedVisitorDrivenJoiner::Script({key});
    auto context = MakeContext(
        MakeUintKeyRange(1, 10),
        /*names*/ std::nullopt,
        /*bucketCount*/ 1,
        MakeStateManagerWithScriptedJoiner("/strong"),
        /*externalNames*/ THashSet<TStateName>{"/strong"});
    context->Spec->TimeFilter = New<TTimerCondition>();
    context->Spec->TimeFilter->TimeType = ETimeType::CurrentTime;
    context->Spec->TimeFilter->Delay = TDuration::Seconds(3);
    context->TimeFilterCondition = BuildTimerTriggerCondition(*context->Spec->TimeFilter, {});
    auto visitor = New<TKeyVisitor>(context, MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(1),
        /*bufferRowLimit*/ 1,
        /*maxScanRowsPerIteration*/ 1));
    auto setWatermark = [&] (TSystemTimestamp timestamp) {
        auto state = New<TWatermarkState>();
        state->CurrentTimestamp = timestamp;
        WaitFor(BIND(&TKeyVisitor::UpdateWatermarkState, visitor, state)
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ThrowOnError();
    };
    // List records its request before the visitor has finished reading the page.
    auto waitForPage = [] {
        const auto deadline = TInstant::Now() + TDuration::Seconds(5);
        while (TInstant::Now() < deadline) {
            if (TScriptedVisitorDrivenJoiner::TakeRetainCalls() > 0) {
                return true;
            }
            TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(5));
        }
        return false;
    };
    auto nextBatch = [&] {
        return WaitFor(BIND(&TKeyVisitor::GetNextBatch, visitor, 1)
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ValueOrThrow();
    };

    setWatermark(TSystemTimestamp(10));
    WaitFor(visitor->Init(/*upstreamCompleted*/ true))
        .ThrowOnError();
    ASSERT_TRUE(waitForPage());
    setWatermark(TSystemTimestamp(20));
    // The full first page leaves the last key pending until the next page.
    EXPECT_TRUE(nextBatch().empty());
    ASSERT_TRUE(waitForPage());
    auto visits = nextBatch();
    StopOnQueue(visitor);
    ASSERT_EQ(std::ssize(visits), 1);
    EXPECT_EQ(visits.front().Key, key);
    EXPECT_EQ(visits.front().TimestampUpperBound, TSystemTimestamp(7));
}

TEST_F(TKeyVisitorTest, EachPassEmitsEverySeededKeyWithoutDuplicates)
{
    std::vector<TKey> seeded;
    for (ui64 hash = 1; hash <= 16; ++hash) {
        seeded.push_back(MakeUintKey(hash * 5));
    }
    SeedKeys(seeded, "/state");
    const auto expected = ToSet(seeded);

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 4);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    // Two consecutive passes: each must emit every key exactly once.
    std::vector<TKey> pass1;
    DrainKeys(visitor, &pass1, std::ssize(seeded));
    EXPECT_EQ(std::ssize(pass1), std::ssize(seeded)) << "pass 1 must emit each key once, no duplicates";
    EXPECT_EQ(ToSet(pass1), expected) << "pass 1 must emit every seeded key";

    std::vector<TKey> pass2;
    DrainKeys(visitor, &pass2, std::ssize(seeded));
    EXPECT_EQ(std::ssize(pass2), std::ssize(seeded)) << "pass 2 must emit each key once, no duplicates";
    EXPECT_EQ(ToSet(pass2), expected) << "pass 2 must restart and emit every seeded key";

    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, ResumesAfterRecreationWithoutDuplicates)
{
    std::vector<TKey> seeded;
    for (ui64 hash = 1; hash <= 16; ++hash) {
        seeded.push_back(MakeUintKey(hash * 5));
    }
    SeedKeys(seeded, "/state");
    const auto expected = ToSet(seeded);

    std::vector<TKey> collected;

    // First visitor: drain part of the pass, then persist the processed coverage.
    {
        auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 4);
        auto dynamicContext = MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100);
        auto visitor = New<TKeyVisitor>(context, dynamicContext);
        WaitFor(visitor->Init()).ThrowOnError();

        DrainKeys(visitor, &collected, /*stopCount*/ 5, /*batchSize*/ 1);
        SyncOnQueue(visitor);
        StopOnQueue(visitor);
    }

    ASSERT_EQ(std::ssize(collected), 5);

    // The fake clock advances a second per call, well past the 10 ms round.
    // Read exactly the remaining prefix of the output. The older keys must come
    // first, then the five visited before restart are eligible in this round.
    {
        auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 4);
        auto dynamicContext = MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100);
        auto visitor = New<TKeyVisitor>(context, dynamicContext);
        WaitFor(visitor->Init()).ThrowOnError();

        const std::vector<TKey> beforeRestart = collected;
        DrainKeys(visitor, &collected, std::ssize(seeded) - std::ssize(collected), /*batchSize*/ 1);
        std::vector<TKey> revisited;
        DrainKeys(visitor, &revisited, std::ssize(beforeRestart), /*batchSize*/ 1);
        EXPECT_EQ(ToSet(revisited), ToSet(beforeRestart));
        StopOnQueue(visitor);
    }

    EXPECT_EQ(ToSet(collected), expected) << "the two visitors together must cover every key";
    EXPECT_EQ(std::ssize(collected), std::ssize(seeded)) << "no key may be emitted twice across the recreation";
}

TEST_F(TKeyVisitorTest, NamesFilterIsApplied)
{
    SeedKeys({MakeUintKey(10), MakeUintKey(20)}, "/included");
    SeedKeys({MakeUintKey(30), MakeUintKey(40)}, "/excluded");

    auto context = MakeContext(
        MakeUintKeyRange(1, 100),
        /*names*/ THashSet<TStateName>{"/included"},
        /*bucketCount*/ 2);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    const THashSet<TKey> expected{MakeUintKey(10), MakeUintKey(20)};
    std::vector<TKey> collected;
    DrainKeys(visitor, &collected, std::ssize(expected));
    EXPECT_EQ(ToSet(collected), expected);

    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, StopThenDestroyDoesNotCrash)
{
    SeedKeys({MakeUintKey(5)}, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();
    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(50));
    StopOnQueue(visitor);
    visitor.Reset();
}

// Regression: with several state-name rows per key, the per-iteration List
// used to leak duplicates. Each pass must emit every key exactly once even
// when KeyStates returns one row per (key, name) pair.
TEST_F(TKeyVisitorTest, MultiNameRowsEmitEveryKeyOncePerPass)
{
    std::vector<TKey> seeded;
    for (ui64 hash = 1; hash <= 8; ++hash) {
        seeded.push_back(MakeUintKey(hash * 5));
    }
    // 3 names per key — 24 rows total; dedup must collapse them to 8 keys.
    SeedKeys(seeded, "/name_a");
    SeedKeys(seeded, "/name_b");
    SeedKeys(seeded, "/name_c");
    const auto expected = ToSet(seeded);

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100,
        /*maxScanRowsPerIteration*/ 1);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    std::vector<TKey> pass1;
    DrainKeys(visitor, &pass1, std::ssize(seeded));
    EXPECT_EQ(std::ssize(pass1), std::ssize(seeded)) << "pass 1: each key once, no duplicates";
    EXPECT_EQ(ToSet(pass1), expected);

    std::vector<TKey> pass2;
    DrainKeys(visitor, &pass2, std::ssize(seeded));
    EXPECT_EQ(std::ssize(pass2), std::ssize(seeded)) << "pass 2: each key once, no duplicates";
    EXPECT_EQ(ToSet(pass2), expected);

    StopOnQueue(visitor);
}

// Reconfigure must retarget the background fill period. It has to be safe both
// before Init (executor not created yet — the SetPeriod branch is skipped) and
// on a running executor (SetPeriod applied live). After a live speed-up the
// visitor must still emit every seeded key.
TEST_F(TKeyVisitorTest, ReconfigureUpdatesBackgroundFillPeriod)
{
    std::vector<TKey> seeded;
    for (ui64 hash = 1; hash <= 16; ++hash) {
        seeded.push_back(MakeUintKey(hash * 5));
    }
    SeedKeys(seeded, "/state");
    const auto expected = ToSet(seeded);

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 4);
    // Start with a large fill period so the idle cadence is effectively stalled.
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100,
        /*maxScanRowsPerIteration*/ 10'000,
        /*backgroundFillPeriod*/ TDuration::Seconds(1000));
    auto visitor = New<TKeyVisitor>(context, dynamicContext);

    // Reconfigure before Init: BackgroundFillExecutor_ is still null, so the
    // SetPeriod call must be skipped without a null deref.
    ReconfigureOnQueue(visitor, MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100,
        /*maxScanRowsPerIteration*/ 10'000,
        /*backgroundFillPeriod*/ TDuration::Seconds(1000)));

    WaitFor(visitor->Init()).ThrowOnError();

    // Live reconfigure on the running executor: speed the fill period back up.
    ReconfigureOnQueue(visitor, MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100,
        /*maxScanRowsPerIteration*/ 10'000,
        /*backgroundFillPeriod*/ TDuration::MilliSeconds(5)));

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, std::ssize(seeded));
    EXPECT_EQ(ToSet(drained), expected)
        << "visitor must emit every key after background_fill_period is reconfigured";

    StopOnQueue(visitor);
}

// Regression: a partition range whose first column has the same uint hash on
// both bounds (only the trailing columns differ — e.g. [(50,"a"); (50,"z")))
// previously dropped its rows because GetRangeHashLength returned 0 and the
// throttler never acquired anything. GetRangeHashLength now clamps to >=1
// so the read goes through and every seeded key is visited.
TEST_F(TKeyVisitorTest, SingleHashMultiColumnRangeVisitsAllKeys)
{
    std::vector<TKey> seeded = {
        MakeKey(ui64(50), TStringBuf("alpha")),
        MakeKey(ui64(50), TStringBuf("beta")),
        MakeKey(ui64(50), TStringBuf("gamma")),
    };
    SeedKeys(seeded, "/state");
    const auto expected = ToSet(seeded);

    TKeyRange range{
        .Lower = MakeKey(ui64(50), TStringBuf("a")),
        .Upper = MakeKey(ui64(50), TStringBuf("z")),
    };
    auto context = MakeContext(range, /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init(/*upstreamCompleted*/ true))
        .ThrowOnError();

    std::vector<TKey> drained;
    ASSERT_EQ(DrainKeys(visitor, &drained, /*stopCount*/ 1, /*batchSize*/ 1), 1);
    const auto now = TSystemTimestamp(1000);
    EXPECT_EQ(ReadMetricsOnQueue(visitor, now)->ReadyCount, 0);
    SyncOnQueue(visitor);
    const auto ready = ReadMetricsOnQueue(visitor, now)->ReadyCount.value();
    EXPECT_GT(ready, 0);
    StopOnQueue(visitor);

    visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init(/*upstreamCompleted*/ true))
        .ThrowOnError();
    EXPECT_EQ(ReadMetricsOnQueue(visitor, now)->ReadyCount, ready);
    ASSERT_EQ(DrainKeys(visitor, &drained, std::ssize(seeded) - 1), std::ssize(seeded) - 1);
    SyncOnQueue(visitor);
    EXPECT_EQ(ReadMetricsOnQueue(visitor, now)->ReadyCount, 0);
    EXPECT_EQ(ToSet(drained), expected);

    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, NonFinalPassNeverReportsEmpty)
{
    SeedKeys({MakeUintKey(10), MakeUintKey(20)}, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 4); // Two passes' worth.

    EXPECT_FALSE(IsEmptyOnQueue(visitor)) << "non-final visitor must never declare itself empty";

    StopOnQueue(visitor);
}

// A non-finite visitor is a periodic scanner: the completion signal means nothing to it.
TEST_F(TKeyVisitorTest, NonFiniteVisitorIgnoresUpstreamCompletion)
{
    const std::vector<TKey> seeded{MakeUintKey(10), MakeUintKey(20)};
    SeedKeys(seeded, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100,
        /*maxScanRowsPerIteration*/ 10'000,
        /*backgroundFillPeriod*/ TDuration::MilliSeconds(50),
        /*finite*/ false);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    SetUpstreamCompletedOnQueue(visitor);

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 3 * std::ssize(seeded));
    EXPECT_EQ(std::ssize(drained), 3 * std::ssize(seeded)) << "a non-finite visitor keeps sweeping";
    EXPECT_FALSE(IsEmptyOnQueue(visitor)) << "a non-finite visitor must never declare itself empty";

    StopOnQueue(visitor);
}

// A no-upstream computation marks its initial pass Final before starting the fill, so the
// first scan is also the last one.
TEST_F(TKeyVisitorTest, CompletionAtInitSeedsFinalFirstPass)
{
    const std::vector<TKey> seeded{MakeUintKey(10), MakeUintKey(20)};
    auto keyStates = New<TBlockingListKeyStates>();
    for (const auto& key : seeded) {
        keyStates->Set({ComputationId, key, "/state"});
    }

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    context->StateManager = MakeStateManagerWithScriptedJoiner({}, keyStates);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init(/*upstreamCompleted*/ true)).ThrowOnError();
    WaitFor(keyStates->GetBlockedListStartedFuture().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    keyStates->ReleaseList();

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, std::ssize(seeded));
    EXPECT_EQ(ToSet(drained), ToSet(seeded)) << "the seeded final pass must emit every key";
    WaitFor(BIND([visitor, this] {
        visitor->Sync(/*transaction*/ nullptr);
        auto inflight = GetOrCrash(visitor->BuildInflight(TSystemTimestamp(10)), StreamId);
        EXPECT_FALSE(inflight->Empty);
        // The first page was generated at t=2 and has not committed yet.
        EXPECT_EQ(inflight->MinSystemTimestamp, TSystemTimestamp(2));
        EXPECT_EQ(inflight->MinEventTimestamp, inflight->MinSystemTimestamp);
        visitor->Commit();
        inflight = GetOrCrash(visitor->BuildInflight(TSystemTimestamp(10)), StreamId);
        EXPECT_FALSE(inflight->MinSystemTimestamp);
        EXPECT_FALSE(inflight->MinEventTimestamp);
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
    EXPECT_TRUE(IsEmptyOnQueue(visitor)) << "the visitor must be empty after its single pass";

    std::vector<TKey> extra;
    DrainKeys(visitor, &extra, /*stopCount*/ 1, /*batchSize*/ 100, /*timeout*/ TDuration::MilliSeconds(500));
    EXPECT_TRUE(extra.empty()) << "no pass may follow the seeded final one";

    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, MixedPassMergeRequiresFreshFullFinalPassByDefault)
{
    class TSlowVisitorStates
        : public NTables::TInMemoryKeyVisitorStates
    {
    public:
        TFuture<std::vector<std::pair<TTableKey, TValue>>> ReadAll(TTableKeyFilter filter) override
        {
            // Cross a round boundary while restoring the two partitions.
            return TDelayedExecutor::MakeDelayed(TDuration::MilliSeconds(30), GetCurrentInvoker())
                .Apply(BIND([this, strongThis = MakeStrong(this), filter = std::move(filter)] () mutable {
                    return TInMemoryKeyVisitorStates::ReadAll(std::move(filter));
                }));
        }
    };

    const std::vector<TKey> seeded{MakeUintKey(10), MakeUintKey(40), MakeUintKey(60), MakeUintKey(90)};
    SeedKeys(seeded, "/state");
    for (bool fullFinalPass : {true, false}) {
        SCOPED_TRACE(fullFinalPass);
        KeyVisitorStates_ = New<TSlowVisitorStates>();
        TimeProvider_ = New<TFakeTimeProvider>();
        for (int index = 0; index < 2; ++index) {
            auto store = New<TKeyVisitorStore>(
                ComputationId,
                StreamId,
                MakeUintKeyRange(1 + 50 * index, 51 + 50 * index),
                /*bucketCount*/ 1,
                KeyVisitorStates_,
                NLogging::TLogger("Test"));
            const auto startedAt = WaitFor(TimeProvider_->GetTimestamp(/*barrier*/ true))
                .ValueOrThrow();
            WaitFor(store->Init(TInstant::Seconds(startedAt.Underlying()), TDuration::MilliSeconds(10)))
                .ThrowOnError();
            if (index == 0) {
                store->OnUpstreamCompleted(TInstant::Seconds(startedAt.Underlying()), TDuration::MilliSeconds(10), /*fullFinalPass*/ true, /*hasActiveScans*/ false);
            }
            const auto committed = MakeUintKeyRange(1 + 50 * index, 31 + 50 * index);
            store->MarkBuffered(committed, TInstant::Seconds(3), TDuration::MilliSeconds(10));
            store->MarkProcessed(committed, /*keyCount*/ 1);
            store->Sync(/*transaction*/ nullptr);
        }

        auto dynamicContext = MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100);
        if (!fullFinalPass) {
            dynamicContext->DynamicSpec->FullFinalPass = false;
        }
        auto visitor = New<TKeyVisitor>(
            MakeContext(MakeUintKeyRange(1, 101), /*names*/ std::nullopt, /*bucketCount*/ 2),
            dynamicContext);
        WaitFor(visitor->Init(/*upstreamCompleted*/ true))
            .ThrowOnError();

        std::vector<TKey> remainder;
        EXPECT_EQ(DrainKeys(visitor, &remainder, /*stopCount*/ 2, /*batchSize*/ 1), 2);
        EXPECT_EQ(ToSet(remainder), ToSet({MakeUintKey(40), MakeUintKey(90)}));
        if (fullFinalPass) {
            EXPECT_FALSE(IsEmptyOnQueue(visitor));
            std::vector<TKey> finalPass;
            EXPECT_EQ(DrainKeys(visitor, &finalPass, std::ssize(seeded), /*batchSize*/ 1), std::ssize(seeded));
            EXPECT_EQ(ToSet(finalPass), ToSet(seeded));
        }

        std::vector<TKey> extra;
        DrainKeys(visitor, &extra, /*stopCount*/ 1, /*batchSize*/ 100, /*timeout*/ TDuration::MilliSeconds(500));
        EXPECT_TRUE(extra.empty());
        SyncOnQueue(visitor);
        EXPECT_TRUE(IsEmptyOnQueue(visitor));
        StopOnQueue(visitor);
    }
}

// A background read can suspend after taking its snapshot while the last upstream epoch
// commits. The completion signal must not finalize that still-unrecorded scan in place: the
// following Final pass is what observes the newly committed key.
TEST_F(TKeyVisitorTest, CompletionDuringBackgroundReadStartsFreshFinalPass)
{
    auto keyStates = New<TBlockingListKeyStates>();
    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    context->StateManager = MakeStateManagerWithScriptedJoiner({}, keyStates);
    auto visitor = New<TKeyVisitor>(
        context,
        MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100));
    WaitFor(visitor->Init()).ThrowOnError();
    WaitFor(keyStates->GetBlockedListStartedFuture().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();

    const auto committedAfterSnapshot = MakeUintKey(20);
    keyStates->Set({ComputationId, committedAfterSnapshot, "/state"});
    SetUpstreamCompletedOnQueue(visitor);
    keyStates->ReleaseList();

    std::vector<TKey> drained;
    EXPECT_EQ(DrainKeys(visitor, &drained, /*stopCount*/ 1), 1)
        << "the Final pass must observe state committed after the stale read began";
    EXPECT_EQ(drained, std::vector<TKey>{committedAfterSnapshot});
    SyncOnQueue(visitor);
    EXPECT_TRUE(IsEmptyOnQueue(visitor)) << "the visitor must retire after the fresh Final pass";

    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, FullFinalPassReopensAllSourcesAfterClosingBufferedTail)
{
    const auto period = TDuration::Seconds(1);
    const auto whole = MakeUintKeyRange(0, 2);
    const auto prefix = MakeUintKeyRange(0, 1);
    auto store = New<TKeyVisitorStore>(ComputationId, StreamId, whole, /*bucketCount*/ 1, KeyVisitorStates_, NLogging::TLogger("Test"));
    WaitFor(store->Init(TInstant::Seconds(1), period))
        .ThrowOnError();
    // The fake clock assigns t=2 to the first buffered page, the unvisited tail.
    store->MarkBuffered(prefix, TInstant::Seconds(2), period);
    store->MarkProcessed(prefix, /*keyCount*/ 0);
    store->Sync(/*transaction*/ nullptr);

    auto keyStates = New<TBlockingListKeyStates>(/*blockOnCall*/ 2);
    TScriptedVisitorDrivenJoiner::Script({});
    auto context = MakeContext(
        whole,
        /*names*/ std::nullopt,
        /*bucketCount*/ 1,
        MakeStateManagerWithScriptedJoiner("/weak", keyStates),
        /*externalNames*/ std::nullopt,
        /*weakExternalNames*/ THashSet<TStateName>{"/weak"});
    auto visitor = New<TKeyVisitor>(context, MakeDynamicContext(period, /*bufferRowLimit*/ 100, /*maxScanRowsPerIteration*/ 1, /*backgroundFillPeriod*/ TDuration::MilliSeconds(100)));
    WaitFor(visitor->Init())
        .ThrowOnError();
    WaitFor(keyStates->GetBlockedListStartedFuture().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    EXPECT_EQ(TScriptedVisitorDrivenJoiner::TakeListedRanges(), std::vector{MakeUintKeyRange(1, 2)});
    const auto key = prefix.Lower;
    keyStates->Set({ComputationId, key, "/state"});
    SetUpstreamCompletedOnQueue(visitor);
    // Consume the tail while only the internal source has taken its next snapshot.
    WaitFor(BIND([visitor] {
        EXPECT_TRUE(visitor->GetNextBatch(1).empty());
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
    keyStates->ReleaseList();

    std::vector<TKey> drained;
    EXPECT_EQ(DrainKeys(visitor, &drained, /*stopCount*/ 1), 1);
    EXPECT_EQ(drained, std::vector{key});
    StopOnQueue(visitor);
}

// A completion signal received before anything is swept finalizes the pass in hand.
TEST_F(TKeyVisitorTest, FiniteVisitorFinalizesUnsweptPassInPlace)
{
    const std::vector<TKey> seeded{MakeUintKey(10), MakeUintKey(20)};
    SeedKeys(seeded, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    // Hold the scanner until the signal lands: the kickstarted background fill
    // may otherwise sweep a range first, and a swept pass is finalized at rotation, not
    // in place.
    dynamicContext->Draining = true;
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    SetUpstreamCompletedOnQueue(visitor);
    ReconfigureOnQueue(
        visitor,
        MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100));

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, std::ssize(seeded));
    EXPECT_EQ(ToSet(drained), ToSet(seeded)) << "the final pass must still emit every key";
    SyncOnQueue(visitor);
    EXPECT_TRUE(IsEmptyOnQueue(visitor)) << "the visitor must be empty after its single pass";

    std::vector<TKey> extra;
    DrainKeys(visitor, &extra, /*stopCount*/ 1, /*batchSize*/ 100, /*timeout*/ TDuration::MilliSeconds(500));
    EXPECT_TRUE(extra.empty()) << "no pass may follow the final one";

    StopOnQueue(visitor);
}

// The signal arrives mid-sweep, so the pass in flight is not the one that gets finalized:
// the guarantee of a complete sweep after completion is preserved.
TEST_F(TKeyVisitorTest, FiniteVisitorFinishesSweptPassBeforeFinalizing)
{
    std::vector<TKey> seeded;
    for (ui64 hash = 1; hash <= 8; ++hash) {
        seeded.push_back(MakeUintKey(hash * 5));
    }
    SeedKeys(seeded, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    // Consume part of the first pass, then signal: the rest of it plus one more full pass
    // must still be emitted. One key at a time, so the pass stays genuinely mid-sweep —
    // a batch large enough to drain the buffer would commit the pass and rotate it.
    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 1, /*batchSize*/ 1);
    ASSERT_FALSE(drained.empty());
    SetUpstreamCompletedOnQueue(visitor);
    EXPECT_FALSE(IsEmptyOnQueue(visitor)) << "a swept pass may not be finalized where it stands";

    // Count what actually comes out: a pass marked Final in place would not report Empty
    // until it commits either, so only the emitted total tells the two cases apart.
    const auto wanted = 2 * std::ssize(seeded) - std::ssize(drained);
    EXPECT_EQ(DrainKeys(visitor, &drained, wanted), wanted) << "a full further pass must be emitted";
    SyncOnQueue(visitor);
    EXPECT_TRUE(IsEmptyOnQueue(visitor)) << "the visitor must be empty after the following pass";

    StopOnQueue(visitor);
}

// Waiving the full-sweep guarantee finalizes the pass in flight instead of the next one.
TEST_F(TKeyVisitorTest, FullFinalPassDisabledFinalizesSweptPass)
{
    std::vector<TKey> seeded;
    for (ui64 hash = 1; hash <= 8; ++hash) {
        seeded.push_back(MakeUintKey(hash * 5));
    }
    SeedKeys(seeded, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100,
        /*maxScanRowsPerIteration*/ 10'000,
        /*backgroundFillPeriod*/ TDuration::MilliSeconds(50),
        /*finite*/ true,
        /*fullFinalPass*/ false);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 1, /*batchSize*/ 1);
    ASSERT_FALSE(drained.empty());
    SetUpstreamCompletedOnQueue(visitor);

    // The remainder of the pass in flight is still emitted, but nothing beyond it.
    DrainKeys(visitor, &drained, std::ssize(seeded) - std::ssize(drained));
    SyncOnQueue(visitor);
    EXPECT_TRUE(IsEmptyOnQueue(visitor)) << "the pass in flight must be the final one";

    std::vector<TKey> extra;
    DrainKeys(visitor, &extra, /*stopCount*/ 1, /*batchSize*/ 100, /*timeout*/ TDuration::MilliSeconds(500));
    EXPECT_TRUE(extra.empty()) << "no further pass may run";

    StopOnQueue(visitor);
}

// Switching back to non-finite must keep the scanner running: the completion signal is not
// a latch that outlives the switch.
TEST_F(TKeyVisitorTest, ReconfigureBackToNonFiniteKeepsSweeping)
{
    std::vector<TKey> seeded;
    for (ui64 hash = 1; hash <= 8; ++hash) {
        seeded.push_back(MakeUintKey(hash * 5));
    }
    SeedKeys(seeded, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto visitor = New<TKeyVisitor>(
        context,
        MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100));
    WaitFor(visitor->Init()).ThrowOnError();

    // Signal mid-sweep, so the pass in flight is not finalized and the decision is deferred
    // to the rotation. One key at a time: a batch that drains the buffer would commit the
    // whole pass and rotate it into a final one before the switch lands.
    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 1, /*batchSize*/ 1);
    ASSERT_FALSE(drained.empty());
    SetUpstreamCompletedOnQueue(visitor);

    ReconfigureOnQueue(
        visitor,
        MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100,
            /*maxScanRowsPerIteration*/ 10'000,
            /*backgroundFillPeriod*/ TDuration::MilliSeconds(50),
            /*finite*/ false));
    SetUpstreamCompletedOnQueue(visitor);

    // The rotation must not inherit the withdrawn signal.
    DrainKeys(visitor, &drained, 3 * std::ssize(seeded));
    EXPECT_FALSE(IsEmptyOnQueue(visitor)) << "a withdrawn completion must not finalize a pass";

    StopOnQueue(visitor);
}

// Switching a running scanner into finite mode is what asks it to finish; the flip arrives
// through Reconfigure, exactly as a dynamic-spec update delivers it in production.
TEST_F(TKeyVisitorTest, ReconfigureToFiniteTerminatesRunningVisitor)
{
    const std::vector<TKey> seeded{MakeUintKey(10), MakeUintKey(20)};
    SeedKeys(seeded, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto visitor = New<TKeyVisitor>(
        context,
        MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100,
            /*maxScanRowsPerIteration*/ 10'000,
            /*backgroundFillPeriod*/ TDuration::MilliSeconds(50),
            /*finite*/ false));
    WaitFor(visitor->Init()).ThrowOnError();

    SetUpstreamCompletedOnQueue(visitor);
    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 2 * std::ssize(seeded));
    ASSERT_FALSE(IsEmptyOnQueue(visitor));

    ReconfigureOnQueue(
        visitor,
        MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100,
            /*maxScanRowsPerIteration*/ 10'000,
            /*backgroundFillPeriod*/ TDuration::MilliSeconds(50),
            /*finite*/ true));
    SetUpstreamCompletedOnQueue(visitor);

    std::vector<TKey> tail;
    DrainKeys(visitor, &tail, /*stopCount*/ 2 * std::ssize(seeded));
    SyncOnQueue(visitor);
    EXPECT_TRUE(IsEmptyOnQueue(visitor)) << "the flip must let the visitor finish";

    StopOnQueue(visitor);
}

// `upstream_streams` narrows the wait to one input stream, so the other one still owing
// data must not keep the visitor going: it runs its final pass and stops.
TEST_F(TKeyVisitorTest, NarrowedUpstreamStreamsIgnoreTheStreamsTheyLeaveOut)
{
    std::vector<TKey> seeded;
    for (ui64 hash = 1; hash <= 8; ++hash) {
        seeded.push_back(MakeUintKey(hash * 5));
    }
    SeedKeys(seeded, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto visitor = New<TKeyVisitor>(
        context,
        MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100));
    WaitFor(visitor->Init()).ThrowOnError();

    // One key at a time, so the pass stays genuinely mid-sweep when the signal lands and
    // the pass after it is the final one — which makes the emitted total exact.
    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 1, /*batchSize*/ 1);
    ASSERT_FALSE(drained.empty());

    auto spec = MakeComputationSpec(THashSet<TStreamId>{StreamId});
    ApplyUpstreamCompletionOnQueue(visitor, spec, /*completedUpstreamStreams*/ {StreamId});

    const auto wanted = 2 * std::ssize(seeded) - std::ssize(drained);
    EXPECT_EQ(DrainKeys(visitor, &drained, wanted), wanted) << "the final pass must still run in full";
    SyncOnQueue(visitor);
    EXPECT_TRUE(IsEmptyOnQueue(visitor)) << "an unlisted stream must not hold the visitor open";

    std::vector<TKey> extra;
    DrainKeys(visitor, &extra, /*stopCount*/ 1, /*batchSize*/ 100, /*timeout*/ TDuration::MilliSeconds(500));
    EXPECT_TRUE(extra.empty()) << "no pass may follow the final one";

    StopOnQueue(visitor);
}

// The same incomplete stream, but now it is the one the visitor was told to follow.
TEST_F(TKeyVisitorTest, NarrowedUpstreamStreamsWaitForTheStreamTheyName)
{
    const std::vector<TKey> seeded{MakeUintKey(10), MakeUintKey(20)};
    SeedKeys(seeded, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto visitor = New<TKeyVisitor>(
        context,
        MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100));
    WaitFor(visitor->Init()).ThrowOnError();

    auto spec = MakeComputationSpec(THashSet<TStreamId>{StreamId});
    ApplyUpstreamCompletionOnQueue(visitor, spec, /*completedUpstreamStreams*/ {SecondStreamId});

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 3 * std::ssize(seeded));
    EXPECT_EQ(std::ssize(drained), 3 * std::ssize(seeded)) << "the visitor keeps sweeping";
    EXPECT_FALSE(IsEmptyOnQueue(visitor)) << "the stream the visitor waits for is still running";

    StopOnQueue(visitor);
}

// Without the narrowing the very same state reads as "not completed yet": an unset
// `upstream_streams` waits for every input stream of the computation.
TEST_F(TKeyVisitorTest, UnsetUpstreamStreamsWaitForEveryInput)
{
    const std::vector<TKey> seeded{MakeUintKey(10), MakeUintKey(20)};
    SeedKeys(seeded, "/state");

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto visitor = New<TKeyVisitor>(
        context,
        MakeDynamicContext(
            /*period*/ TDuration::MilliSeconds(10),
            /*bufferRowLimit*/ 100));
    WaitFor(visitor->Init()).ThrowOnError();

    auto spec = MakeComputationSpec(/*upstreamStreams*/ std::nullopt);
    ApplyUpstreamCompletionOnQueue(visitor, spec, /*completedUpstreamStreams*/ {StreamId});

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 3 * std::ssize(seeded));
    EXPECT_EQ(std::ssize(drained), 3 * std::ssize(seeded)) << "the visitor keeps sweeping";
    EXPECT_FALSE(IsEmptyOnQueue(visitor)) << "every input stream must complete first";

    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, EveryKeyVisitedAtLeastOnceBeforeEmpty)
{
    std::vector<TKey> seeded;
    for (ui64 hash = 1; hash <= 8; ++hash) {
        seeded.push_back(MakeUintKey(hash * 5));
    }
    SeedKeys(seeded, "/state");
    const auto expected = ToSet(seeded);

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 2);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    SetUpstreamCompletedOnQueue(visitor);

    std::vector<TKey> drained;
    const auto deadline = TInstant::Now() + TDuration::Seconds(5);
    while (TInstant::Now() < deadline) {
        DrainKeys(visitor, &drained, /*stopCount*/ 100, /*batchSize*/ 100, /*timeout*/ TDuration::MilliSeconds(100));
        SyncOnQueue(visitor);
        if (IsEmptyOnQueue(visitor)) {
            break;
        }
    }
    ASSERT_TRUE(IsEmptyOnQueue(visitor))
        << "visitor must declare itself empty after the final pass commits";

    const auto seen = ToSet(drained);
    EXPECT_TRUE(std::all_of(expected.begin(), expected.end(), [&] (const auto& key) {
        return seen.contains(key);
    })) << "every seeded key must appear at least once before the visitor reports Empty";

    StopOnQueue(visitor);
}

// A failing background-fill List must not crash the worker: the iteration sets
// the /background_fill status error and stays Idle instead of letting the
// exception escape the periodic callback. (If it threw, the test binary would
// terminate before any assertion below ran.)
TEST_F(TKeyVisitorTest, BackgroundFillListFailureSurfacesAsStatusErrorWithoutCrash)
{
    SeedKeys({MakeUintKey(10), MakeUintKey(20)}, "/state");
    KeyStates_->SetListFailure(TError("injected list failure"));

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    const auto deadline = TInstant::Now() + TDuration::Seconds(5);
    while (TInstant::Now() < deadline &&
        !context->StatusProfiler->GetStatus().Errors.contains("/background_fill"))
    {
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(20));
    }
    EXPECT_TRUE(context->StatusProfiler->GetStatus().Errors.contains("/background_fill"))
        << "a failing List must surface as a /background_fill status error";

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, /*stopCount*/ 1, /*batchSize*/ 100, /*timeout*/ TDuration::MilliSeconds(200));
    EXPECT_TRUE(drained.empty()) << "no visit may be emitted while List keeps failing";

    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, FailedBucketDoesNotBlockOtherBuckets)
{
    class TFailingBucketKeyStates
        : public NTables::TInMemoryKeyStates
    {
    public:
        TFuture<TListResult> List(TTableKeyFilter filter, i64 limit, std::optional<TTableKey> offset) override
        {
            if (filter.LowerKey && *filter.LowerKey < MakeUintKey(50)) {
                return MakeFuture<TListResult>(TError("First bucket is unavailable"));
            }
            return TInMemoryKeyStates::List(std::move(filter), limit, std::move(offset));
        }
    };

    auto keyStates = New<TFailingBucketKeyStates>();
    const auto key = MakeUintKey(75);
    keyStates->Set({ComputationId, key, "/state"});
    auto context = MakeContext(MakeUintKeyRange(1, 101), /*names*/ std::nullopt, /*bucketCount*/ 2, MakeStateManagerWithScriptedJoiner({}, keyStates));
    auto visitor = New<TKeyVisitor>(context, MakeDynamicContext(TDuration::MilliSeconds(10), 100, 1));
    WaitFor(visitor->Init(/*upstreamCompleted*/ true))
        .ThrowOnError();

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, 1);
    EXPECT_EQ(drained, (std::vector{key}));
    EXPECT_FALSE(IsEmptyOnQueue(visitor));
    StopOnQueue(visitor);
}

// Once the List backend recovers, the next iteration clears /background_fill and
// the visitor resumes emitting every seeded key.
TEST_F(TKeyVisitorTest, BackgroundFillErrorClearsAfterListRecovers)
{
    const std::vector<TKey> seeded{MakeUintKey(10), MakeUintKey(20)};
    SeedKeys(seeded, "/state");
    KeyStates_->SetListFailure(TError("injected list failure"));

    auto context = MakeContext(MakeUintKeyRange(1, 100), /*names*/ std::nullopt, /*bucketCount*/ 1);
    auto dynamicContext = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100);
    auto visitor = New<TKeyVisitor>(context, dynamicContext);
    WaitFor(visitor->Init()).ThrowOnError();

    const auto failDeadline = TInstant::Now() + TDuration::Seconds(5);
    while (TInstant::Now() < failDeadline &&
        !context->StatusProfiler->GetStatus().Errors.contains("/background_fill"))
    {
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(20));
    }
    ASSERT_TRUE(context->StatusProfiler->GetStatus().Errors.contains("/background_fill"))
        << "the error must be set before we clear the injected failure";

    // Clear the injected failure on the visitor's invoker — the fill loop reads
    // the flag on that same thread.
    WaitFor(BIND([this] {
        KeyStates_->SetListFailure(std::nullopt);
    })
            .AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();

    const auto clearDeadline = TInstant::Now() + TDuration::Seconds(5);
    while (TInstant::Now() < clearDeadline &&
        context->StatusProfiler->GetStatus().Errors.contains("/background_fill"))
    {
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(20));
    }
    EXPECT_FALSE(context->StatusProfiler->GetStatus().Errors.contains("/background_fill"))
        << "a succeeding List must clear the /background_fill status error";

    std::vector<TKey> drained;
    DrainKeys(visitor, &drained, std::ssize(seeded));
    EXPECT_EQ(ToSet(drained), ToSet(seeded)) << "the visitor must resume emitting every key";

    StopOnQueue(visitor);
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TKeyVisitorTest, ReadyIncludesUnscannedWorkOnlyFromTheCurrentPass)
{
    std::vector<TKey> keys;
    for (int keyIndex = 0; keyIndex < 10; ++keyIndex) {
        keys.push_back(MakeKey(static_cast<ui64>(10 * keyIndex)));
    }
    SeedKeys(keys, "/state");
    auto context = MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 1,
        /*maxScanRowsPerIteration*/ 3);
    context->DynamicSpec->CatchupSpeedupMultiplier = 1.1;
    auto visitor = New<TKeyVisitor>(
        MakeContext(MakeUintKeyRange(0, 100), /*names*/ std::nullopt, /*bucketCount*/ 1),
        context);
    WaitFor(visitor->Init(/*upstreamCompleted*/ true))
        .ThrowOnError();
    WaitForOffered(visitor, /*readyCount*/ 0, /*rate*/ 1000);
    std::vector<TKey> drained;
    EXPECT_EQ(DrainKeys(visitor, &drained, /*stopCount*/ 1, /*batchSize*/ 1), 1);
    EXPECT_EQ(ReadMetricsOnQueue(visitor, TSystemTimestamp(1000))->ReadyCount, 0);
    SyncOnQueue(visitor);

    const auto metrics = ReadMetricsOnQueue(visitor, TSystemTimestamp(10));
    EXPECT_EQ(metrics->ReadyCount, 9);
    EXPECT_EQ(metrics->Count, 9);
    EXPECT_DOUBLE_EQ(metrics->ReadRateLimit.value_or(-1), 1'100);

    auto slowContext = MakeDynamicContext(
        /*period*/ TDuration::Seconds(100),
        /*bufferRowLimit*/ 1,
        /*maxScanRowsPerIteration*/ 3);
    slowContext->DynamicSpec->CatchupSpeedupMultiplier = 1.5;
    ReconfigureOnQueue(visitor, slowContext);
    EXPECT_EQ(ReadMetricsOnQueue(visitor, TSystemTimestamp(1))->ReadyCount, 0);
    EXPECT_EQ(ReadMetricsOnQueue(visitor, TSystemTimestamp(11))->ReadyCount, 0);
    EXPECT_EQ(ReadMetricsOnQueue(visitor, TSystemTimestamp(56))->ReadyCount, 4);
    EXPECT_EQ(ReadMetricsOnQueue(visitor, TSystemTimestamp(110))->ReadyCount, 9);
    EXPECT_EQ(ReadMetricsOnQueue(visitor, TSystemTimestamp(1000))->ReadyCount, 9);
    const auto slowMetrics = ReadMetricsOnQueue(visitor, TSystemTimestamp(1000));
    EXPECT_DOUBLE_EQ(slowMetrics->OfferedCountPerSec.value_or(-1), 0.1);
    EXPECT_DOUBLE_EQ(slowMetrics->ReadRateLimit.value_or(-1), 0.15);
    ReconfigureOnQueue(visitor, MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 1,
        /*maxScanRowsPerIteration*/ 3));

    EXPECT_EQ(DrainKeys(visitor, &drained, /*stopCount*/ 9, /*batchSize*/ 1), 9);
    SyncOnQueue(visitor);
    EXPECT_EQ(ToSet(drained), ToSet(keys));
    EXPECT_TRUE(IsEmptyOnQueue(visitor));
    const auto finalMetrics = ReadMetricsOnQueue(visitor, TSystemTimestamp(1000));
    EXPECT_EQ(finalMetrics->ReadyCount, 0);
    EXPECT_DOUBLE_EQ(finalMetrics->ReadRateLimit.value_or(-1), 0.0);
    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, WeakJoinerIsSweptWithoutContributingKeys)
{
    std::vector<TKey> seeded;
    for (int value = 1; value <= 10; ++value) {
        seeded.push_back(MakeUintKey(value));
    }
    SeedKeys(seeded, "/state");

    // The joiner shares half of the state's keys and has keys of its own past them.
    std::vector<TKey> joinerKeys;
    for (int value = 5; value <= 30; ++value) {
        joinerKeys.push_back(MakeUintKey(value));
    }
    TScriptedVisitorDrivenJoiner::Script(joinerKeys);

    auto context = MakeContext(
        MakeUintKeyRange(1, 100),
        /*names*/ std::nullopt,
        /*bucketCount*/ 4,
        MakeStateManagerWithScriptedJoiner("/weak"),
        /*externalNames*/ std::nullopt,
        /*weakExternalNames*/ THashSet<TStateName>{"/weak"});
    auto visitor = New<TKeyVisitor>(context, MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100));
    WaitFor(visitor->Init())
        .ThrowOnError();

    std::vector<TKey> pass;
    DrainKeys(visitor, &pass, std::ssize(seeded));
    EXPECT_EQ(ToSet(pass), ToSet(seeded)) << "only the state's own keys are visited";
    EXPECT_EQ(std::ssize(pass), std::ssize(seeded)) << "each own key once per pass";

    auto listed = WaitForListedCoverage(1, 100);
    EXPECT_TRUE(RangesCoverUintSpan(listed, 1, 100)) << "weak joiner must be listed over the whole partition";

    StopOnQueue(visitor);

    EXPECT_GT(TScriptedVisitorDrivenJoiner::TakeRetainCalls(), 0);
    EXPECT_EQ(TScriptedVisitorDrivenJoiner::TakeRetainedKeys(), std::set<TKey>(seeded.begin(), seeded.end()));
}

TEST_F(TKeyVisitorTest, NextRoundWaitsForIssuedJoinerKey)
{
    const auto key = MakeUintKey(10);
    SeedKeys({key}, "/state");
    TScriptedVisitorDrivenJoiner::Script({key});
    auto context = MakeContext(
        MakeUintKeyRange(0, 100),
        /*names*/ std::nullopt,
        /*bucketCount*/ 1,
        MakeStateManagerWithScriptedJoiner("/weak"),
        /*externalNames*/ std::nullopt,
        /*weakExternalNames*/ THashSet<TStateName>{"/weak"});
    auto visitor = New<TKeyVisitor>(context, MakeDynamicContext(TDuration::MilliSeconds(10), /*bufferRowLimit*/ 1));
    WaitFor(visitor->Init())
        .ThrowOnError();
    std::vector<TKey> keys;
    ASSERT_EQ(DrainKeys(visitor, &keys, /*stopCount*/ 1), 1);
    EXPECT_EQ(DrainKeys(visitor, &keys, /*stopCount*/ 1, /*batchSize*/ 1, /*timeout*/ TDuration::MilliSeconds(200)), 0);
    EXPECT_EQ(TScriptedVisitorDrivenJoiner::TakeListedRanges().size(), 1u);
    SyncOnQueue(visitor);
    EXPECT_EQ(DrainKeys(visitor, &keys, /*stopCount*/ 1), 1);
    EXPECT_EQ(keys, (std::vector{key, key}));
    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, EmptyPagesRespectBufferLimitUntilConsumed)
{
    const auto visitKey = MakeUintKey(90);
    SeedKeys({visitKey}, "/state");
    TScriptedVisitorDrivenJoiner::Script({MakeUintKey(10), MakeUintKey(20), MakeUintKey(30)});
    auto context = MakeContext(
        MakeUintKeyRange(1, 100),
        /*names*/ std::nullopt,
        /*bucketCount*/ 1,
        MakeStateManagerWithScriptedJoiner("/weak"),
        /*externalNames*/ std::nullopt,
        /*weakExternalNames*/ THashSet<TStateName>{"/weak"});
    auto visitor = New<TKeyVisitor>(context, MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 1,
        /*maxScanRowsPerIteration*/ 1));
    WaitFor(visitor->Init(/*upstreamCompleted*/ true))
        .ThrowOnError();

    int pages = 0;
    const auto deadline = TInstant::Now() + TDuration::Seconds(5);
    while (pages == 0 && TInstant::Now() < deadline) {
        pages += TScriptedVisitorDrivenJoiner::TakeRetainCalls();
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(20));
    }
    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(100));
    EXPECT_EQ(pages + TScriptedVisitorDrivenJoiner::TakeRetainCalls(), 1);
    std::vector<TKey> keys;
    DrainKeys(visitor, &keys, /*stopCount*/ 1);
    EXPECT_EQ(keys, std::vector{visitKey});
    StopOnQueue(visitor);
}

TEST_F(TKeyVisitorTest, CapHitOnWeakJoinerKeepsEveryOwnKeyOncePerPass)
{
    auto keyStates = New<TBlockingListKeyStates>();
    KeyStates_ = keyStates;
    std::vector<TKey> seeded;
    for (int value : {1, 3, 5, 9}) {
        seeded.push_back(MakeUintKey(value));
    }
    SeedKeys(seeded, "/state");

    // The weak source is denser than the key source.
    std::vector<TKey> joinerKeys;
    for (int value = 1; value <= 60; ++value) {
        joinerKeys.push_back(MakeUintKey(value));
    }
    TScriptedVisitorDrivenJoiner::Script(joinerKeys);

    auto context = MakeContext(
        MakeUintKeyRange(1, 100),
        /*names*/ std::nullopt,
        /*bucketCount*/ 1,
        MakeStateManagerWithScriptedJoiner("/weak"),
        /*externalNames*/ std::nullopt,
        /*weakExternalNames*/ THashSet<TStateName>{"/weak"});
    auto visitor = New<TKeyVisitor>(context, MakeDynamicContext(
        /*period*/ TDuration::MilliSeconds(10),
        /*bufferRowLimit*/ 100,
        /*maxScanRowsPerIteration*/ 1));
    WaitFor(visitor->Init())
        .ThrowOnError();

    WaitFor(keyStates->GetBlockedListStartedFuture().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    // The internal read holds the only row of this iteration's budget.
    auto firstReads = WaitFor(BIND(&TScriptedVisitorDrivenJoiner::TakeListedRanges)
            .AsyncVia(Queue_->GetInvoker())
            .Run())
        .ValueOrThrow();
    keyStates->ReleaseList();
    EXPECT_TRUE(firstReads.empty());

    for (int pass = 1; pass <= 2; ++pass) {
        std::vector<TKey> keys;
        DrainKeys(visitor, &keys, std::ssize(seeded));
        SyncOnQueue(visitor);
        EXPECT_EQ(ToSet(keys), ToSet(seeded)) << "pass " << pass;
        EXPECT_EQ(std::ssize(keys), std::ssize(seeded)) << "pass " << pass << ": truncation must not duplicate";
    }

    auto listed = WaitForListedCoverage(1, 100);
    EXPECT_GT(std::ssize(listed), 1) << "the cap must split the sweep into several reads";
    EXPECT_TRUE(RangesCoverUintSpan(listed, 1, 100));

    StopOnQueue(visitor);

    EXPECT_EQ(TScriptedVisitorDrivenJoiner::TakeVisitsAheadOfListedRows(), 0)
        << "a visit must not run ahead of the rows the weak joiner has read";
}

TEST(TKeyVisitorRangeCoverageTest, CoverageNeedsAContiguousUnion)
{
    EXPECT_TRUE(RangesCoverUintSpan(
        {MakeUintKeyRange(40, 100), MakeUintKeyRange(1, 30), MakeUintKeyRange(20, 50)},
        1,
        100));
    EXPECT_FALSE(RangesCoverUintSpan({MakeUintKeyRange(1, 30), MakeUintKeyRange(40, 100)}, 1, 100));
    EXPECT_FALSE(RangesCoverUintSpan({MakeUintKeyRange(1, 99)}, 1, 100));
    EXPECT_FALSE(RangesCoverUintSpan({}, 1, 100));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
