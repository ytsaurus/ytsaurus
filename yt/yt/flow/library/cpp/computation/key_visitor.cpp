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

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <set>

namespace NYT::NFlow {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

namespace {

// Throughput sensors use the same hash blocks as THashRangeThrottler.
constexpr ui64 HashBlockSize = 1ULL << 20;
constexpr double MaxCatchupSpeedup = 1.2;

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

TKeyRange TruncateRangeHashLength(const TKeyRange& range, ui64 length)
{
    if (length >= GetRangeHashSpan(range)) {
        return range;
    }
    const auto lower = ExtractFirstUintFromKey(range.Lower)
        .value_or(std::numeric_limits<ui64>::min());
    return TKeyRange{
        .Lower = range.Lower,
        .Upper = MakeUintKey(lower + length),
    };
}

std::optional<TSystemTimestamp> EstimateEventTimestamp(
    TSystemTimestamp now,
    i64 readyCount,
    std::optional<double> desiredRate)
{
    if (readyCount == 0 || now == ZeroSystemTimestamp) {
        return now;
    }
    if (!desiredRate || *desiredRate <= 0) {
        return std::nullopt;
    }

    const long double lagSeconds = static_cast<long double>(readyCount) / *desiredRate;
    // Zero is reserved for an unknown timestamp.
    if (lagSeconds >= now.Underlying()) {
        return TSystemTimestamp(1);
    }
    return TSystemTimestamp(now.Underlying() - static_cast<ui64>(lagSeconds));
}

////////////////////////////////////////////////////////////////////////////////

bool NamesContain(const std::optional<THashSet<TStateName>>& names, const TStateName& name)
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
    , Logger(Context_->Logger)
    , Store_(New<TKeyVisitorStore>(
        Context_->ComputationId,
        Context_->StreamId,
        Context_->PartitionRange,
        Context_->Spec->BucketCount,
        Context_->KeyVisitorStates,
        Logger))
    , BackgroundFillError_(Context_->StatusProfiler->ErrorState("/background_fill"))
    , ScannedBlocksCounter_(Context_->Profiler.WithMemOnly().Counter("/throttler/value"))
    , ScanRateLimitGauge_(Context_->Profiler.WithMemOnly().Gauge("/throttler/limit"))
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
                if (Context_->Spec->TimeFilter && NamesContain(externalNames, name)) {
                    joiner->ValidateTimestampFilter();
                }
                joiner->ValidateListable();
                HasVisitorDrivenJoiner_ = true;
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION(
                    "External state joiner %Qv cannot serve key visitor stream %Qv",
                    name,
                    Context_->StreamId)
                    .With(ex);
            }
        }
    }

    ScanRateLimitGauge_.Update(ComputeMaxScanRate() / HashBlockSize);
    const auto now = TInstant::Now();
    ScannedKeyRate_.Update(0, now);
    ScannedHashRate_.Update(0, now);
    ProcessedRate_.Update(0, now);
}

TFuture<void> TKeyVisitor::Init(bool upstreamCompleted)
{
    return BIND([this, strongThis = MakeStrong(this), upstreamCompleted] {
        auto timestamp = WaitFor(Context_->TimeProvider->GetTimestamp(/*barrier*/ true))
            .ValueOrThrow();
        ScanClockOrigin_ = LastBudgetUpdate_ = TInstant::Seconds(timestamp.Underlying());
        ScanClock_.Restart();
        WaitFor(Store_->Init(ScanClockOrigin_, DynamicContext_->DynamicSpec->Period))
            .ThrowOnError();
        // Keep sub-hash credit on the same clock phase across ownership changes.
        AvailableHashes_ = std::fmod(TInstant::Now().MicroSeconds() * (ComputeMaxScanRate() / 1'000'000), 1.0L);
        FinalPassCommitted_ = Store_->IsFinalPassComplete();
        if (upstreamCompleted) {
            // The signal predates restoration. A slow read may span several rounds.
            OnUpstreamCompleted(ScanClockOrigin_);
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
    if (dynamicContext->DynamicSpec->Period != DynamicContext_->DynamicSpec->Period ||
        dynamicContext->DynamicSpec->CatchupSpeedupMultiplier != DynamicContext_->DynamicSpec->CatchupSpeedupMultiplier)
    {
        ScansInvalidated_ |= dynamicContext->DynamicSpec->Period != DynamicContext_->DynamicSpec->Period;
        AvailableHashes_ = 0;
        DueHashes_ = 0;
        LastBudgetUpdate_ = ScanClockOrigin_ + ScanClock_.GetElapsedTime();
    }
    DynamicContext_ = std::move(dynamicContext);
    ScanRateLimitGauge_.Update(ComputeMaxScanRate() / HashBlockSize);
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
    OnUpstreamCompleted(ScanClockOrigin_ + ScanClock_.GetElapsedTime());
}

void TKeyVisitor::OnUpstreamCompleted(TInstant now)
{
    if (!DynamicContext_->DynamicSpec->Finite) {
        // Dropped, not just ignored: a rotation must not inherit a signal taken back.
        UpstreamCompleted_ = false;
        Store_->CancelCompletion();
        return;
    }
    if (UpstreamCompleted_) {
        return;
    }
    UpstreamCompleted_ = true;
    DueHashes_ = 0;
    if (!DynamicContext_->DynamicSpec->FullFinalPass) {
        // A suspended read may now belong to a range finalized in place.
        ScansInvalidated_ = true;
    }
    Store_->OnUpstreamCompleted(
        now,
        DynamicContext_->DynamicSpec->Period,
        DynamicContext_->DynamicSpec->FullFinalPass,
        !Scans_.empty());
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
        if (!front.Visits.empty()) {
            const auto& visit = front.Visits.front();
            PendingMinSystemTimestamp_ = std::min(PendingMinSystemTimestamp_, visit.SystemTimestamp);
            PendingMinEventTimestamp_ = std::min(PendingMinEventTimestamp_, visit.EventTimestamp);
        }
        if (std::ssize(front.Visits) <= want) {
            // Consume the whole chunk and promote its full range.
            for (auto& visit : front.Visits) {
                result.push_back(std::move(visit));
            }
            BufferRowCount_ -= std::ssize(front.Visits);
            Store_->MarkProcessed(front.Range, std::ssize(front.Visits));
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
            Store_->MarkProcessed(takenRange, want);
            break;
        }
    }
    PendingProcessedCount_ += std::ssize(result);
    if (HasVisitorDrivenJoiner_) {
        for (const auto& visit : result) {
            PendingJoinerKeys_.insert(visit.Key);
        }
    }
    return result;
}

THashMap<TStreamId, TInflightStreamTraverseDataPtr> TKeyVisitor::BuildInflight(TSystemTimestamp now)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    auto inflight = New<TInflightStreamTraverseData>();
    inflight->Suspended = DynamicContext_->Draining;
    inflight->Empty = FinalPassCommitted_;
    auto& metrics = inflight->InflightMetrics;
    metrics->Count = Store_->EstimateDueVisitCount(
        now,
        DynamicContext_->DynamicSpec->Period,
        TKeyVisitorStore::EProgress::Committed);
    metrics->ReadyCount = metrics->Count;
    metrics->NewCountPerSec = FinalPassCommitted_ ? std::optional(0.0) : GetDesiredVisitRate();
    metrics->OfferedCountPerSec = metrics->NewCountPerSec;
    if (auto offered = metrics->OfferedCountPerSec) {
        metrics->ReadRateLimit = *offered * GetCatchupSpeedup();
    }
    metrics->ProcessedCountPerSec = ProcessedRate_.GetDecayedRate();
    if (!inflight->Empty) {
        auto timestamp = EstimateEventTimestamp(now, metrics->Count, metrics->NewCountPerSec)
            .value_or(ZeroSystemTimestamp);
        auto system = std::min(timestamp, PendingMinSystemTimestamp_);
        auto event = std::min(timestamp, PendingMinEventTimestamp_);
        // Each page shares one pair of timestamps. Event time can decrease between pages.
        for (const auto& entry : Buffer_) {
            if (!entry.Visits.empty()) {
                system = std::min(system, entry.Visits.front().SystemTimestamp);
                event = std::min(event, entry.Visits.front().EventTimestamp);
            }
        }
        inflight->MinSystemTimestamp = system;
        inflight->MinEventTimestamp = event;
    }
    THashMap<TStreamId, TInflightStreamTraverseDataPtr> result;
    result[Context_->StreamId] = std::move(inflight);
    return result;
}

std::optional<double> TKeyVisitor::GetDesiredVisitRate() const
{
    // Use paired totals until the first rate sample is available.
    const auto keyRate = ScannedKeyRate_.GetLastRate().value_or(ScannedKeyRate_.GetTotal());
    const auto hashRate = ScannedHashRate_.GetLastRate().value_or(ScannedHashRate_.GetTotal());
    if (hashRate <= 0) {
        return std::nullopt;
    }

    const auto estimatedKeyCount = keyRate / hashRate * GetRangeHashSpan(Context_->PartitionRange);
    return estimatedKeyCount / DynamicContext_->DynamicSpec->Period.SecondsFloat();
}

void TKeyVisitor::Sync(NApi::IDynamicTableTransactionPtr transaction)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    FinalPassSynced_ = Store_->IsFinalPassComplete();
    Store_->Sync(std::move(transaction));
}

void TKeyVisitor::Commit()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    Store_->Commit();
    FinalPassCommitted_ = FinalPassSynced_;
    ProcessedRate_.Inc(PendingProcessedCount_);
    PersistedCounter_.Increment(PendingProcessedCount_);
    PendingProcessedCount_ = 0;
    PendingMinSystemTimestamp_ = InfinitySystemTimestamp;
    PendingMinEventTimestamp_ = InfinitySystemTimestamp;
    PendingJoinerKeys_.clear();
}

double TKeyVisitor::GetCatchupSpeedup() const
{
    return std::min(MaxCatchupSpeedup, DynamicContext_->DynamicSpec->CatchupSpeedupMultiplier);
}

long double TKeyVisitor::ComputeMaxScanRate() const
{
    return static_cast<long double>(GetRangeHashSpan(Context_->PartitionRange)) *
        GetCatchupSpeedup() / DynamicContext_->DynamicSpec->Period.SecondsFloat();
}

void TKeyVisitor::RefillScanBudget(TInstant now)
{
    const auto& spec = DynamicContext_->DynamicSpec;
    const auto elapsed = now - LastBudgetUpdate_;
    if (elapsed < spec->BackgroundFillPeriod) {
        return;
    }

    const auto width = GetRangeHashSpan(Context_->PartitionRange);
    const auto rate = ComputeMaxScanRate();
    // Keep whole hashes until they are due, including the last indivisible hash of a narrow partition.
    const auto burst = std::max(TDuration::Seconds(1), spec->BackgroundFillPeriod);
    const auto earned = AvailableHashes_ + rate * std::min(elapsed, burst).SecondsFloat();
    const auto whole = std::floor(earned);
    const auto capacity = std::ceil(rate * burst.SecondsFloat());
    AvailableHashes_ = std::min<long double>(width, std::min(whole, capacity) + (earned - whole));
    LastBudgetUpdate_ = now;

    DueHashes_ = Store_->GetDueHashCount(now, spec->Period);
    for (const auto& [_, scan] : Scans_) {
        // The unread suffix has already been reserved but is not buffered yet.
        DueHashes_ -= std::min(DueHashes_, GetRangeHashSpan(scan.Range));
    }
}

void TKeyVisitor::TScan::DiscardListed() const
{
    for (const auto& source : Sources) {
        if (source.Joiner) {
            source.Joiner->RetainListed(Range, {});
        }
    }
}

void TKeyVisitor::DiscardScans()
{
    for (const auto& [_, scan] : Scans_) {
        scan.DiscardListed();
    }
    Scans_.clear();
    ScansInvalidated_ = false;
    DueHashes_ = 0;
}

TKeyVisitor::TScan TKeyVisitor::StartScan(TKeyRange range)
{
    const auto& names = Context_->Spec->Names;
    const auto& externalNames = Context_->Spec->ExternalNames;
    const auto& weakExternalNames = Context_->Spec->WeakExternalNames;
    const bool scanAll = !names && !externalNames;
    const bool scanInternal = scanAll || (names && !names->empty());
    const bool scanExternal = scanAll || (externalNames && !externalNames->empty());
    const bool scanJoiners = (externalNames && !externalNames->empty()) ||
        (weakExternalNames && !weakExternalNames->empty());

    std::optional<TSystemTimestamp> timestampUpperBound;
    if (Context_->Spec->TimeFilter) {
        YT_VERIFY(WatermarkState_);
        timestampUpperBound = ComputeTriggerWatermark(*WatermarkState_, Context_->TimeFilterCondition);
    }

    TScan scan{.Range = range, .TimestampUpperBound = timestampUpperBound};
    if (scanInternal) {
        NTables::IKeyStates::TTableKeyFilter filter;
        filter.ComputationId = Context_->ComputationId;
        if (names && !names->empty()) {
            filter.Names = std::vector<TStateName>(names->begin(), names->end());
        }
        filter.LowerKey = range.Lower;
        filter.UpperKey = range.Upper;
        scan.Sources.push_back({
            .List = [manager = Context_->StateManager, filter, timestampUpperBound] (i64 limit, const std::optional<TKey>& offset) {
                std::optional<NTables::IKeyStates::TTableKey> tableOffset;
                if (offset) {
                    const auto& row = offset->Underlying();
                    const auto nameIndex = row.GetCount() - 1;
                    tableOffset = NTables::IKeyStates::TTableKey{
                        .ComputationId = *filter.ComputationId,
                        .Key = TKey(TKey::TUnderlying(row.FirstNElements(nameIndex))),
                        .Name = NTableClient::FromUnversionedValue<TStateName>(row[nameIndex]),
                    };
                }
                return manager->ListKeyStates(filter, limit, timestampUpperBound, std::move(tableOffset))
                    .AsUnique()
                    .Apply(BIND([] (NTables::IKeyStates::TListResult&& result) {
                        TListStateKeysResult listed;
                        if (const auto& next = result.ContinuationOffsetExclusive) {
                            listed.OffsetExclusive = ConcatenateKeys(next->Key, MakeKey(next->Name));
                        }
                        listed.Keys.reserve(result.Keys.size());
                        for (auto& tableKey : result.Keys) {
                            listed.Keys.push_back(std::move(tableKey.Key));
                        }
                        return listed;
                    }));
            },
        });
    }
    if (scanExternal && Context_->StateManager) {
        IExternalStateManager::TFilter managerFilter;
        managerFilter.LowerKey = range.Lower;
        managerFilter.UpperKey = range.Upper;
        managerFilter.TimestampUpperBound = timestampUpperBound;
        for (const auto& [name, manager] : Context_->StateManager->GetExternalStateManagers()) {
            if (externalNames && !externalNames->contains(name)) {
                continue;
            }
            scan.Sources.push_back({
                .List = [manager, managerFilter] (i64 limit, const std::optional<TKey>& offset) {
                    return manager->List(managerFilter, limit, offset);
                },
            });
        }
    }
    if (scanJoiners && Context_->StateManager) {
        IExternalStateJoiner::TFilter joinerFilter;
        joinerFilter.LowerKey = range.Lower;
        joinerFilter.UpperKey = range.Upper;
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
            joinerFilter.TimestampUpperBound = contributesKeys ? timestampUpperBound : std::nullopt;
            scan.Sources.push_back({
                .List = [joiner, joinerFilter] (i64 limit, const std::optional<TKey>& offset) {
                    return joiner->List(joinerFilter, limit, offset);
                },
                .ContributesKeys = contributesKeys,
                .Joiner = joiner,
            });
        }
    }

    return scan;
}

TKey TKeyVisitor::ReadScanPages(TScan* scan, i64 rowBudget)
{
    YT_VERIFY(rowBudget > 0);
    std::vector<TScanSource*> pending;
    for (auto& source : scan->Sources) {
        if (!source.ReadThrough || *source.ReadThrough == scan->Range.Lower) {
            pending.push_back(&source);
        }
    }

    // Split a single iteration's budget among the sources at the common cursor.
    // Other sources keep their page until the cursor catches up with them.
    std::vector<TFuture<TListStateKeysResult>> reads;
    const auto sourceCount = std::ssize(pending);
    auto pageSize = [&] (int index) {
        return rowBudget / sourceCount + (index < rowBudget % sourceCount);
    };
    for (int sourceIndex = 0; sourceIndex < std::min<i64>(sourceCount, rowBudget); ++sourceIndex) {
        try {
            reads.push_back(pending[sourceIndex]->List(pageSize(sourceIndex), pending[sourceIndex]->OffsetExclusive));
        } catch (const std::exception& ex) {
            reads.push_back(MakeFuture<TListStateKeysResult>(TError(ex)));
        }
    }

    auto pages = WaitFor(AllSet(std::move(reads)))
        .ValueOrThrow();
    TError error;
    for (int pageIndex = 0; pageIndex < std::ssize(pages); ++pageIndex) {
        if (!pages[pageIndex].IsOK()) {
            error = pages[pageIndex];
            continue;
        }
        auto& source = *pending[pageIndex];
        const auto& listed = pages[pageIndex].Value();
        auto lastKey = listed.LastScannedKey;
        if (!lastKey && !listed.Keys.empty()) {
            lastKey = listed.Keys.back();
        }
        auto offset = listed.OffsetExclusive;
        if (!offset && std::ssize(listed.Keys) == pageSize(pageIndex)) {
            offset = lastKey;
        }
        if (offset && (!lastKey || !scan->Range.Contains(*lastKey) || (source.OffsetExclusive && *offset <= *source.OffsetExclusive))) {
            THROW_ERROR_EXCEPTION("Key visitor source returned an invalid continuation offset %v",
                *offset);
        }
        if (source.ContributesKeys) {
            scan->Matches.insert(listed.Keys.begin(), listed.Keys.end());
        }
        source.ReadThrough = offset ? *lastKey : scan->Range.Upper;
        source.OffsetExclusive = std::move(offset);
    }
    error.ThrowOnError();

    auto upper = scan->Range.Upper;
    for (const auto& source : scan->Sources) {
        upper = std::min(upper, source.ReadThrough.value_or(scan->Range.Lower));
    }
    return upper;
}

void TKeyVisitor::RunBackgroundFillIteration()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    if (DoRunBackgroundFillIteration() == EIterationOutcome::ContinueImmediately && BackgroundFillExecutor_) {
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
    // Empty pages retain coverage until the consumer drains them.
    const auto bufferLimit = DynamicContext_->DynamicSpec->BufferRowLimit;
    if (BufferRowCount_ >= bufferLimit || std::ssize(Buffer_) >= bufferLimit) {
        return EIterationOutcome::Idle;
    }

    const auto nowOnPlan = ScanClockOrigin_ + ScanClock_.GetElapsedTime();
    const auto period = DynamicContext_->DynamicSpec->Period;
    // Only the fill loop can release scans. A signal may arrive while List is suspended.
    if (Store_->TryStartFinalPass(nowOnPlan) || ScansInvalidated_) {
        DiscardScans();
    }
    RefillScanBudget(nowOnPlan);
    auto findScan = [&] (const TKeyRange& range) {
        // Consumption may have coalesced the reserved suffix with an adjacent range.
        auto it = Scans_.lower_bound(range.Lower);
        return it != Scans_.end() && it->first < range.Upper ? it : Scans_.end();
    };
    auto range = Store_->GetNextRange(nowOnPlan, period, [&] (const TKeyRange& candidate) {
        if (findScan(candidate) != Scans_.end()) {
            return true;
        }
        auto key = PendingJoinerKeys_.lower_bound(candidate.Lower);
        if (key != PendingJoinerKeys_.end() && *key < candidate.Upper) {
            return false;
        }
        return (DueHashes_ > 0 && AvailableHashes_ >= 1) || GetRangeHashSpan(candidate) == 0;
    });
    if (!range) {
        return EIterationOutcome::Idle;
    }

    auto scanIt = findScan(*range);
    if (scanIt == Scans_.end()) {
        const auto length = GetRangeHashSpan(*range);
        const auto requested = std::min(length, DueHashes_);
        const auto acquired = AvailableHashes_ >= requested ? requested : static_cast<ui64>(AvailableHashes_);
        if (length > 0 && acquired == 0) {
            return EIterationOutcome::Idle;
        }

        scanIt = Scans_.emplace(range->Lower, StartScan(TruncateRangeHashLength(*range, acquired))).first;
        AvailableHashes_ -= acquired;
        DueHashes_ -= acquired;
        const auto remainder = UnreportedHashes_ + acquired % HashBlockSize;
        ScannedBlocksCounter_.Increment(acquired / HashBlockSize + remainder / HashBlockSize);
        UnreportedHashes_ = remainder % HashBlockSize;
    }

    auto& scan = scanIt->second;
    const TKeyRange readRange{
        .Lower = scan.Range.Lower,
        .Upper = ReadScanPages(&scan, DynamicContext_->DynamicSpec->MaxScanRowsPerIteration),
    };
    if (ScansInvalidated_ || readRange.Lower == readRange.Upper) {
        return EIterationOutcome::ContinueImmediately;
    }

    const auto [now, uniqueSeqNo] = WaitFor(Context_->TimeProvider->GenerateGlobalUniqueSeqNo())
        .ValueOrThrow();

    if (ScansInvalidated_) {
        return EIterationOutcome::ContinueImmediately;
    }

    auto end = scan.Matches.lower_bound(readRange.Upper);
    std::set<TKey> sortedKeys(scan.Matches.begin(), end);
    for (const auto& source : scan.Sources) {
        if (source.Joiner && (!source.ContributesKeys || scan.TimestampUpperBound)) {
            source.Joiner->RetainListed(readRange, sortedKeys);
        }
    }
    scan.Matches.erase(scan.Matches.begin(), end);
    const auto observationTime = TInstant::Now();
    ScannedKeyRate_.Inc(std::ssize(sortedKeys), observationTime);
    const auto span = GetRangeHashSpan(readRange);
    ScannedHashRate_.Inc(span, observationTime);

    TBufferEntry entry;
    entry.Range = readRange;
    if (!sortedKeys.empty()) {
        // Timestamp the start of this page, including previously generated pages in the progress.
        const auto readyCount = Store_->EstimateDueVisitCount(now, period, TKeyVisitorStore::EProgress::Generated);
        const auto eventTimestamp = EstimateEventTimestamp(now, readyCount, GetDesiredVisitRate()).value_or(now);
        i64 index = 0;
        for (const auto& key : sortedKeys) {
            TVisit visit;
            visit.MessageId = GenerateOrderedMessageId(
                uniqueSeqNo,
                Context_->StreamId,
                LexicographicallySerialize(index));
            visit.SystemTimestamp = now;
            visit.EventTimestamp = eventTimestamp;
            visit.AlignmentTimestamp = now;
            visit.StreamId = Context_->StreamId;
            visit.Key = key;
            visit.TimestampUpperBound = scan.TimestampUpperBound;
            entry.Visits.push_back(std::move(visit));
            ++index;
        }
    }

    // Interpolate sub-second boundaries between whole-second YT timestamps.
    auto visitTime = period.MicroSeconds() % TDuration::Seconds(1).MicroSeconds() == 0
        ? TInstant::Seconds(now.Underlying())
        : ScanClockOrigin_ + ScanClock_.GetElapsedTime();
    Store_->MarkBuffered(readRange, visitTime, period);

    if (!entry.Visits.empty()) {
        RegisteredCounter_.Increment(std::ssize(entry.Visits));
    }
    BufferRowCount_ += std::ssize(entry.Visits);
    Buffer_.push_back(std::move(entry));
    if (readRange.Upper < scan.Range.Upper) {
        scan.Range.Lower = readRange.Upper;
        auto node = Scans_.extract(scanIt);
        node.key() = readRange.Upper;
        Scans_.insert(std::move(node));
        return EIterationOutcome::ContinueImmediately;
    }
    Scans_.erase(scanIt);
    return EIterationOutcome::ContinueImmediately;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
