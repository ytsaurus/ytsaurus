#include "key_visitor.h"

#include "job_state/state_manager.h"

#include <yt/yt/flow/library/cpp/common/external_state_manager.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/traverse.h>

#include <yt/yt/flow/library/cpp/misc/lexicographically_serialize.h>

#include <yt/yt/flow/library/cpp/tables/key_states.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/config.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <set>

namespace NYT::NFlow {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

namespace {

ui64 GetRangeHashSpan(const TKeyRange& range)
{
    if (range.Lower == range.Upper) {
        return 0;
    }
    const auto lower = ExtractFirstUintFromKey(range.Lower)
        .value_or(std::numeric_limits<ui64>::min());
    const auto upper = ExtractFirstUintFromKey(range.Upper)
        .value_or(std::numeric_limits<ui64>::max());
    YT_VERIFY(upper >= lower);
    return upper - lower;
}

ui64 GetRangeHashLength(const TKeyRange& range)
{
    if (range.Lower == range.Upper) {
        return 0;
    }
    // A non-empty range always spans at least one unit: keys that differ only
    // beyond the hash column (e.g. [[5u, "a"]; [5u, "z"])) have an equal hash
    // bound but still contain keys, so they must be read, not skipped.
    return std::max<ui64>(1, GetRangeHashSpan(range));
}

TKeyRange TruncateRangeHashLength(const TKeyRange& range, ui64 length)
{
    if (length == 0) {
        return TKeyRange{.Lower = range.Lower, .Upper = range.Lower};
    }
    if (length >= GetRangeHashLength(range)) {
        return range;
    }
    const auto lower = ExtractFirstUintFromKey(range.Lower)
        .value_or(std::numeric_limits<ui64>::min());
    return TKeyRange{
        .Lower = range.Lower,
        .Upper = MakeUintKey(lower + length),
    };
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

double ComputeKeyVisitorSweepRate(double span, double periodSeconds)
{
    YT_VERIFY(periodSeconds > 0);
    // Floor at 1/period: a sub-1 limit never lets anything through.
    const auto rate = std::max(1.0 / periodSeconds, span / periodSeconds);
    // The throttler holds up to (1s * limit) tokens as a double and casts them to
    // i64 on acquire; cap the rate at half of i64::max so that product never
    // overflows the cast (which would wrap negative and trip YT_VERIFY).
    const auto maxRate = std::numeric_limits<i64>::max() / 2.0;
    return std::min(rate, maxRate);
}

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

bool NamesContain(const std::optional<THashSet<std::string>>& names, const std::string& name)
{
    return names && names->contains(name);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TKeyVisitor::TKeyVisitor(
    TKeyVisitorContextPtr context,
    TDynamicKeyVisitorContextPtr dynamicContext)
    : Context_(std::move(context))
    , DynamicContext_(std::move(dynamicContext))
    , Throttler_(CreateReconfigurableThroughputThrottler(
        BuildThrottlerConfig(),
        Context_->Logger,
        Context_->Profiler.WithPrefix("/throttler").WithMemOnly()))
    , Logger(Context_->Logger)
    , Store_(New<TKeyVisitorStore>(
        Context_->ComputationId,
        Context_->StreamId,
        Context_->PartitionRange,
        Context_->Spec->BucketCount,
        Context_->KeyVisitorStates,
        Logger))
    , ScanCapStallError_(Context_->StatusProfiler->ErrorState("/scan_cap_stall"))
    , BackgroundFillError_(Context_->StatusProfiler->ErrorState("/background_fill"))
    , RegisteredCounter_(Context_->Profiler.WithMemOnly().Counter("/registered_count"))
    , PersistedCounter_(Context_->Profiler.WithMemOnly().Counter("/persisted_count"))
{
    YT_VERIFY(Context_->Spec);

    // A state manager that cannot serve List() would fail every sweep
    // iteration behind the retryable background fill and the cursor would
    // never advance; refuse the combination when the visitor is built.
    const auto& names = Context_->Spec->Names;
    const auto& externalNames = Context_->Spec->ExternalNames;
    const auto& weakExternalNames = Context_->Spec->WeakExternalNames;
    const bool scanAll = !names && !externalNames;
    if (Context_->StateManager && (scanAll || (externalNames && !externalNames->empty()))) {
        for (const auto& [name, manager] : Context_->StateManager->GetExternalStateManagers()) {
            if (externalNames && !externalNames->contains(name)) {
                continue;
            }
            try {
                if (Context_->Spec->TimeFilter) {
                    manager->ValidateTimestampFilter();
                }
                manager->ValidateListable();
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION(
                    "External state manager %Qv cannot serve key visitor stream %Qv",
                    name,
                    Context_->StreamId)
                    .With(ex);
            }
        }
    }
    if (Context_->StateManager) {
        for (const auto& [name, joiner] : Context_->StateManager->GetExternalStateJoiners()) {
            if ((!NamesContain(externalNames, name) && !NamesContain(weakExternalNames, name)) ||
                !joiner->IsVisitorDriven())
            {
                continue;
            }
            try {
                if (Context_->Spec->TimeFilter) {
                    joiner->ValidateTimestampFilter();
                }
                joiner->ValidateListable();
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION(
                    "External state joiner %Qv cannot serve key visitor stream %Qv",
                    name,
                    Context_->StreamId)
                    .With(ex);
            }
        }
    }

    const auto now = TInstant::Now();
    ScannedKeyRate_.Update(0, now);
    ScannedHashRate_.Update(0, now);
    ProcessedRate_.Update(0, now);
}

TFuture<void> TKeyVisitor::Init(bool upstreamCompleted)
{
    return BIND([this, strongThis = MakeStrong(this), upstreamCompleted] {
        WaitFor(Store_->Init()).ThrowOnError();
        if (upstreamCompleted) {
            SetUpstreamCompleted();
        }
        BackgroundFillExecutor_ = New<TPeriodicExecutor>(
            Context_->SerializedInvoker,
            BIND(&TKeyVisitor::RunBackgroundFillIteration, MakeWeak(this)),
            DynamicContext_->DynamicSpec->BackgroundFillPeriod);
        BackgroundFillExecutor_->Start();
    })
        .AsyncVia(Context_->SerializedInvoker)
        .Run();
}

void TKeyVisitor::Stop()
{
    if (BackgroundFillExecutor_) {
        YT_UNUSED_FUTURE(BackgroundFillExecutor_->Stop());
        BackgroundFillExecutor_.Reset();
    }
}

void TKeyVisitor::Reconfigure(TDynamicKeyVisitorContextPtr dynamicContext)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    YT_VERIFY(dynamicContext);
    DynamicContext_ = std::move(dynamicContext);
    Throttler_->Reconfigure(BuildThrottlerConfig());
    if (BackgroundFillExecutor_) {
        BackgroundFillExecutor_->SetPeriod(DynamicContext_->DynamicSpec->BackgroundFillPeriod);
    }
}

void TKeyVisitor::UpdateWatermarkState(TWatermarkStatePtr watermarkState)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    WatermarkState_ = std::move(watermarkState);
}

void TKeyVisitor::SetUpstreamCompleted()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    if (!DynamicContext_->DynamicSpec->Finite) {
        // Dropped, not just ignored: a rotation must not inherit a signal taken back.
        UpstreamCompleted_ = false;
        return;
    }
    if (UpstreamCompleted_) {
        return;
    }
    UpstreamCompleted_ = true;
    // A pass that has swept nothing yet began at or after the completion moment, so it can
    // be the final one; a pass already in flight is left to finish and the rotation marks
    // the next one instead. A scan that is still awaiting its snapshot also counts as
    // already in flight: it may have started before the last upstream write became visible.
    const bool canFinalizeCurrentPass =
        Store_->HasCurrentPassSweptNothing() &&
        !BackgroundFillInProgress_;
    if (canFinalizeCurrentPass || !DynamicContext_->DynamicSpec->FullFinalPass) {
        Store_->MarkCurrentPassFinal();
    }
    if (BackgroundFillExecutor_) {
        BackgroundFillExecutor_->ScheduleOutOfBand();
    }
}

std::vector<TVisit> TKeyVisitor::GetNextBatch(i64 batchSize)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    if (batchSize <= 0 || DynamicContext_->Draining) {
        return {};
    }
    std::vector<TVisit> result;
    result.reserve(std::min<i64>(batchSize, BufferRowCount_));
    while (std::ssize(result) < batchSize && !Buffer_.empty()) {
        auto& front = Buffer_.front();
        const i64 want = batchSize - std::ssize(result);
        if (std::ssize(front.Visits) <= want) {
            // Consume the whole chunk and promote its full range.
            for (auto& visit : front.Visits) {
                result.push_back(std::move(visit));
            }
            BufferRowCount_ -= std::ssize(front.Visits);
            Store_->MarkCommitted(front.Range);
            Buffer_.pop_front();
        } else {
            // Take a prefix; split the chunk's range at the first remaining
            // visit's key. Visits arrive sorted by key from KeyStates->List,
            // so visits[want].Key > visits[want-1].Key and remains > Range.Lower.
            TKey splitKey = front.Visits[want].Key;
            TKeyRange takenRange{front.Range.Lower, splitKey};
            for (i64 i = 0; i < want; ++i) {
                result.push_back(std::move(front.Visits[i]));
            }
            front.Visits.erase(front.Visits.begin(), front.Visits.begin() + want);
            front.Range.Lower = std::move(splitKey);
            BufferRowCount_ -= want;
            Store_->MarkCommitted(takenRange);
            break;
        }
    }
    if (!result.empty()) {
        PendingProcessedCount_ += std::ssize(result);
    }
    return result;
}

THashMap<TStreamId, TInflightStreamTraverseDataPtr> TKeyVisitor::BuildInflight(TSystemTimestamp now) const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    auto inflight = New<TInflightStreamTraverseData>();
    inflight->Suspended = DynamicContext_->Draining;
    inflight->Empty =
        Store_->IsCurrentPassFinal() && Store_->IsAllCommitted() && Buffer_.empty();
    inflight->InflightMetrics->ReadyCount = BufferRowCount_;
    if (inflight->Empty) {
        inflight->InflightMetrics->NewCountPerSec = 0;
    } else {
        // Bootstrap from paired totals until the EMA window matures, even if the buffer fills first.
        const auto keyRate = ScannedKeyRate_.GetLastRate().value_or(ScannedKeyRate_.GetTotal());
        const auto hashRate = ScannedHashRate_.GetLastRate().value_or(ScannedHashRate_.GetTotal());
        if (hashRate > 0) {
            double estimatedKeyCount = keyRate / hashRate * GetRangeHashSpan(Context_->PartitionRange);
            double periodSeconds = DynamicContext_->DynamicSpec->Period.SecondsFloat();
            inflight->InflightMetrics->NewCountPerSec = estimatedKeyCount / periodSeconds;
            if (auto passStartedAt = Store_->GetMinPassStartedAt(); passStartedAt && now > *passStartedAt) {
                double elapsedSeconds = now.Underlying() - passStartedAt->Underlying();
                // Missed periods do not enqueue extra passes; scanned work already includes the buffer.
                double overdueFraction = std::max(
                    0.0,
                    std::min(1.0, elapsedSeconds / periodSeconds) - Store_->GetScannedFraction());
                double readyCount = BufferRowCount_ + std::ceil(estimatedKeyCount * overdueFraction);
                inflight->InflightMetrics->ReadyCount = readyCount >= static_cast<double>(std::numeric_limits<i64>::max())
                    ? std::numeric_limits<i64>::max()
                    : static_cast<i64>(readyCount);
            }
        }
    }
    inflight->InflightMetrics->Count = *inflight->InflightMetrics->ReadyCount;
    inflight->InflightMetrics->OfferedCountPerSec = inflight->InflightMetrics->NewCountPerSec;
    inflight->InflightMetrics->ProcessedCountPerSec = ProcessedRate_.GetDecayedRate();
    if (!inflight->Empty && !Buffer_.empty() && !Buffer_.front().Visits.empty()) {
        const auto& head = Buffer_.front().Visits.front();
        inflight->MinSystemTimestamp = head.SystemTimestamp;
        inflight->MinEventTimestamp = head.EventTimestamp;
    }
    THashMap<TStreamId, TInflightStreamTraverseDataPtr> result;
    result[Context_->StreamId] = std::move(inflight);
    return result;
}

void TKeyVisitor::Sync(NApi::IDynamicTableTransactionPtr transaction)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    Store_->Sync(std::move(transaction));
}

void TKeyVisitor::Commit()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    ProcessedRate_.Inc(PendingProcessedCount_);
    PersistedCounter_.Increment(PendingProcessedCount_);
    PendingProcessedCount_ = 0;
}

NConcurrency::TThroughputThrottlerConfigPtr TKeyVisitor::BuildThrottlerConfig() const
{
    auto config = New<NConcurrency::TThroughputThrottlerConfig>();
    if (DynamicContext_ && DynamicContext_->DynamicSpec) {
        const auto period = DynamicContext_->DynamicSpec->Period.SecondsFloat();
        if (period > 0) {
            // Cover the partition's hash range in one period.
            const auto lower = ExtractFirstUintFromKey(Context_->PartitionRange.Lower)
                .value_or(std::numeric_limits<ui64>::min());
            const auto upper = ExtractFirstUintFromKey(Context_->PartitionRange.Upper)
                .value_or(std::numeric_limits<ui64>::max());
            YT_VERIFY(upper >= lower);
            const auto span = static_cast<double>(upper - lower);
            config->Limit = ComputeKeyVisitorSweepRate(span, period);
        }
    }
    return config;
}

bool TKeyVisitor::IsInCatchup() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    return InCatchup_;
}

void TKeyVisitor::RunBackgroundFillIteration()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    if (DoRunBackgroundFillIteration() == EIterationOutcome::ContinueImmediately) {
        BackgroundFillExecutor_->ScheduleOutOfBand();
    }
}

TKeyVisitor::EIterationOutcome TKeyVisitor::DoRunBackgroundFillIteration()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    // This runs in a periodic-executor callback with no surrounding handler, so
    // an escaping exception terminates the worker. Catch std::exception (not
    // ...) to keep surfacing the error while letting fiber cancellation
    // propagate; YT_VERIFY in the body is a trap, not an exception, so config
    // invariants still abort.
    try {
        auto outcome = DoRunBackgroundFillIterationGuarded();
        BackgroundFillError_->ClearError();
        return outcome;
    } catch (const std::exception& ex) {
        // Retry next tick: a transient backend error clears, a stable one stays
        // visible in the status profiler.
        BackgroundFillError_->SetError(TError(ex)
                .With("computation_id", Context_->ComputationId.Underlying())
                .With("stream_id", Context_->StreamId.Underlying()));
        return EIterationOutcome::Idle;
    }
}

TKeyVisitor::EIterationOutcome TKeyVisitor::DoRunBackgroundFillIterationGuarded()
{
    if (DynamicContext_->Draining) {
        return EIterationOutcome::Idle;
    }
    if (BufferRowCount_ >= DynamicContext_->DynamicSpec->BufferRowLimit) {
        return EIterationOutcome::Idle;
    }

    auto range = Store_->GetNextRange();
    if (!range) {
        if (!Store_->IsAllCommitted()) {
            return EIterationOutcome::Idle;
        }
        if (Store_->IsCurrentPassFinal()) {
            return EIterationOutcome::Idle;
        }
        Store_->StartNewPass(/*finalPass*/ UpstreamCompleted_);
        return EIterationOutcome::ContinueImmediately;
    }

    // Catch-up scales the scanned slice (not the throttler config) — Reconfigure
    // would drop accumulated delays and briefly free-run.
    ui64 acquired = Throttler_->TryAcquireAvailable(static_cast<i64>(
        std::min<ui64>(GetRangeHashLength(*range), std::numeric_limits<i64>::max())));
    if (acquired == 0) {
        return EIterationOutcome::Idle;
    }
    if (InCatchup_) {
        acquired = static_cast<ui64>(acquired * DynamicContext_->DynamicSpec->CatchupSpeedupMultiplier);
    }
    auto throttledRange = TruncateRangeHashLength(*range, acquired);

    const auto& names = Context_->Spec->Names;
    const auto& externalNames = Context_->Spec->ExternalNames;
    const auto& weakExternalNames = Context_->Spec->WeakExternalNames;
    const bool scanAll = !names && !externalNames;
    const bool scanInternal = scanAll || (names && !names->empty());
    const bool scanExternal = scanAll || (externalNames && !externalNames->empty());
    const bool scanJoiners = (externalNames && !externalNames->empty()) ||
        (weakExternalNames && !weakExternalNames->empty());

    YT_VERIFY(!BackgroundFillInProgress_);
    BackgroundFillInProgress_ = true;
    auto fillGuard = Finally([this] {
        BackgroundFillInProgress_ = false;
    });

    const i64 maxRows = DynamicContext_->DynamicSpec->MaxScanRowsPerIteration;
    YT_VERIFY(maxRows > 0);

    //! One swept source: its keys in the range, and whether they become visits. A weak joiner is
    //! read so that its rows are served to the visits of the range, but contributes no keys.
    struct TSweptSource
    {
        TFuture<std::vector<TKey>> Keys;
        bool ContributesKeys = true;
        //! Set for a weak joiner, which is told which of its listed keys got visits.
        IExternalStateJoinerPtr WeakJoiner;
    };

    std::optional<TSystemTimestamp> timestampUpperBound;
    if (Context_->Spec->TimeFilter) {
        YT_VERIFY(WatermarkState_);
        timestampUpperBound = ComputeTriggerWatermark(*WatermarkState_, Context_->TimeFilterCondition);
    }

    std::vector<TSweptSource> sources;
    if (scanInternal) {
        NTables::IKeyStates::TTableKeyFilter filter;
        filter.ComputationId = Context_->ComputationId;
        if (names && !names->empty()) {
            filter.Names = std::vector<std::string>(names->begin(), names->end());
        }
        filter.LowerKey = throttledRange.Lower;
        filter.UpperKey = throttledRange.Upper;
        sources.push_back({
            .Keys = Context_->StateManager->ListKeyStates(filter, maxRows, timestampUpperBound)
                .AsUnique()
                .Apply(BIND([] (NTables::IKeyStates::TListResult&& result) {
                    std::vector<TKey> keys;
                    keys.reserve(result.Keys.size());
                    for (auto& tableKey : result.Keys) {
                        keys.push_back(std::move(tableKey.Key));
                    }
                    return keys;
                })),
        });
    }
    if (scanExternal && Context_->StateManager) {
        IExternalStateManager::TFilter managerFilter;
        managerFilter.LowerKey = throttledRange.Lower;
        managerFilter.UpperKey = throttledRange.Upper;
        managerFilter.TimestampUpperBound = timestampUpperBound;
        for (const auto& [name, manager] : Context_->StateManager->GetExternalStateManagers()) {
            if (externalNames && !externalNames->contains(name)) {
                continue;
            }
            sources.push_back({
                .Keys = manager->List(managerFilter, maxRows, std::nullopt)
                    .AsUnique()
                    .Apply(BIND([] (IExternalStateManager::TListResult&& result) {
                        return std::move(result.Keys);
                    })),
            });
        }
    }
    if (scanJoiners && Context_->StateManager) {
        IExternalStateJoiner::TFilter joinerFilter;
        joinerFilter.LowerKey = throttledRange.Lower;
        joinerFilter.UpperKey = throttledRange.Upper;
        joinerFilter.TimestampUpperBound = timestampUpperBound;
        for (const auto& [name, joiner] : Context_->StateManager->GetExternalStateJoiners()) {
            // Unlike a state manager, a joiner is swept only when explicitly named in
            // external_names or weak_external_names — scan-all never sweeps joiners. A
            // visitor-driven joiner holds a single sweep cursor and is bound to at most one
            // stream (validated at construction).
            const bool contributesKeys = NamesContain(externalNames, name);
            if (!contributesKeys && !NamesContain(weakExternalNames, name)) {
                continue;
            }
            if (!joiner->IsVisitorDriven()) {
                if (NonVisitorJoinerWarned_.insert(name).second) {
                    YT_TLOG_WARNING(
                        "Joiner referenced by key_visitor_stream external_names is "
                        "not visitor-driven and will not be swept")
                        .With("Joiner", name);
                }
                continue;
            }
            sources.push_back({
                .Keys = joiner->List(joinerFilter, maxRows, std::nullopt)
                    .AsUnique()
                    .Apply(BIND([] (IExternalStateJoiner::TListResult&& result) {
                        return std::move(result.Keys);
                    })),
                .ContributesKeys = contributesKeys,
                .WeakJoiner = contributesKeys ? nullptr : joiner,
            });
        }
    }

    std::vector<TFuture<void>> waits;
    waits.reserve(sources.size());
    for (const auto& source : sources) {
        waits.push_back(source.Keys.AsVoid());
    }
    WaitFor(AllSucceeded(std::move(waits))).ThrowOnError();

    // Cap-hit invariant: a source that returned exactly `maxRows` may have
    // unread rows past its last returned key. Truncating the read-range at
    // the smallest such last-key across all hit-cap sources keeps the tail
    // Pending in the store so the next iteration re-reads it from scratch —
    // no keys are lost. A weak source takes part in the truncation too: a
    // visit must not run ahead of the rows the weak joiner has read for it.
    std::set<TKey> sortedKeys;
    std::optional<TKey> truncationUpper;
    for (auto& source : sources) {
        auto keys = WaitFor(source.Keys)
            .ValueOrThrow();
        if (std::ssize(keys) >= maxRows) {
            auto& candidate = keys.back();
            if (!truncationUpper || candidate < *truncationUpper) {
                truncationUpper = candidate;
            }
        }
        if (!source.ContributesKeys) {
            continue;
        }
        for (auto& key : keys) {
            sortedKeys.insert(std::move(key));
        }
    }

    TKeyRange readRange = throttledRange;
    if (truncationUpper) {
        sortedKeys.erase(sortedKeys.lower_bound(*truncationUpper), sortedKeys.end());
        readRange.Upper = *truncationUpper;
    }

    // Over the whole throttled range: what lies past a truncation is listed again with the
    // Pending tail, and a key with no visit here would otherwise stay cached in the joiner.
    for (const auto& source : sources) {
        if (source.WeakJoiner) {
            source.WeakJoiner->RetainListed(throttledRange, sortedKeys);
        }
    }

    if (truncationUpper && readRange.Upper == readRange.Lower) {
        ScanCapStallError_->SetError(TError(
            "Key visitor stalled: a single key has more than max_scan_rows_per_iteration = %v rows",
            maxRows));
        return EIterationOutcome::Idle;
    }
    ScanCapStallError_->ClearError();

    const auto [now, uniqueSeqNo] = WaitFor(Context_->TimeProvider->GenerateGlobalUniqueSeqNo())
        .ValueOrThrow();
    Store_->MarkBuffered(readRange, now);

    const auto observationTime = TInstant::Now();
    ScannedKeyRate_.Inc(std::ssize(sortedKeys), observationTime);
    ScannedHashRate_.Inc(GetRangeHashSpan(readRange), observationTime);

    // Snapshot schedule lag once: anchors both the per-visit EventTimestamp
    // stamp and the catch-up toggle. Sweep anchor = oldest non-Pending
    // interval's PassStartedAt (persisted in key_visitor_states, so it
    // survives restart/rebalance); on a fresh pass we fall back to "now".
    const auto period = DynamicContext_->DynamicSpec->Period;
    const ui64 nowSeconds = now.Underlying();
    const auto minPassStartedAt = Store_->GetMinPassStartedAt();
    const ui64 startSeconds = minPassStartedAt
        ? minPassStartedAt->Underlying()
        : nowSeconds;
    const double elapsedSeconds = nowSeconds > startSeconds
        ? static_cast<double>(nowSeconds - startSeconds)
        : 0.0;
    const double scheduledSeconds = Store_->GetScannedFraction() * period.SecondsFloat();
    const double rawLagSeconds = elapsedSeconds - scheduledSeconds;
    const auto scheduleLagSeconds = static_cast<ui64>(std::max(0.0, rawLagSeconds));

    InCatchup_ = rawLagSeconds >
        DynamicContext_->DynamicSpec->CatchupLagThreshold.SecondsFloat();

    TBufferEntry entry;
    entry.Range = readRange;
    if (!sortedKeys.empty()) {
        // EventTimestamp = scheduled visit time = now − scheduleLag (clamped
        // to "now" so it never exceeds current YT time).
        const auto expectedEventTimestamp = TSystemTimestamp(nowSeconds - scheduleLagSeconds);

        i64 index = 0;
        for (const auto& key : sortedKeys) {
            TVisit visit;
            visit.MessageId = GenerateOrderedMessageId(
                uniqueSeqNo,
                Context_->StreamId,
                LexicographicallySerialize(index));
            visit.SystemTimestamp = now;
            visit.EventTimestamp = expectedEventTimestamp;
            visit.AlignmentTimestamp = now;
            visit.StreamId = Context_->StreamId;
            visit.Key = key;
            entry.Visits.push_back(std::move(visit));
            ++index;
        }
    }
    if (!entry.Visits.empty()) {
        RegisteredCounter_.Increment(std::ssize(entry.Visits));
    }
    BufferRowCount_ += std::ssize(entry.Visits);
    Buffer_.push_back(std::move(entry));
    return truncationUpper ? EIterationOutcome::ContinueImmediately : EIterationOutcome::Idle;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
