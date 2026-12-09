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
    , Throttler_(
        BuildThrottlerConfig(),
        Context_->Logger,
        Context_->Profiler.WithPrefix("/throttler").WithMemOnly())
    , Logger(Context_->Logger)
    , Store_(New<TKeyVisitorStore>(
        Context_->ComputationId,
        Context_->StreamId,
        Context_->PartitionRange,
        Context_->Spec->BucketCount,
        Context_->KeyVisitorStates,
        Logger))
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
                if (Context_->Spec->TimeFilter && NamesContain(externalNames, name)) {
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
    Throttler_.Reconfigure(BuildThrottlerConfig());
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
        Scans_.empty();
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

THashRangeThrottler::TConfig TKeyVisitor::BuildThrottlerConfig() const
{
    return {
        .HashCount = GetRangeHashLength(Context_->PartitionRange),
        .SweepPeriod = DynamicContext_ && DynamicContext_->DynamicSpec
            ? DynamicContext_->DynamicSpec->Period
            : TDuration::Zero(),
    };
}

bool TKeyVisitor::IsInCatchup() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(Context_->SerializedInvoker);
    return InCatchup_;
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
            filter.Names = std::vector<std::string>(names->begin(), names->end());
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
                        .Name = NTableClient::FromUnversionedValue<std::string>(row[nameIndex]),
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
                .Joiner = (!contributesKeys || timestampUpperBound) ? joiner : nullptr,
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

    const bool matchAll = Context_->Spec->TimeFilter && Context_->Spec->TimeFilter->MatchMode == EKeyVisitorMatchMode::All;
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
        std::optional<TKey> lastKey;
        if (!listed.Keys.empty()) {
            lastKey = listed.Keys.back();
        }
        if (!listed.NonMatchingKeys.empty() && (!lastKey || *lastKey < listed.NonMatchingKeys.back())) {
            lastKey = listed.NonMatchingKeys.back();
        }
        auto offset = listed.OffsetExclusive;
        if (!offset && std::ssize(listed.Keys) + std::ssize(listed.NonMatchingKeys) == pageSize(pageIndex)) {
            offset = lastKey;
        }
        if (offset && (!lastKey || !scan->Range.Contains(*lastKey) || (source.OffsetExclusive && *offset <= *source.OffsetExclusive))) {
            THROW_ERROR_EXCEPTION("Key visitor source returned an invalid continuation offset %v",
                *offset);
        }
        if (source.ContributesKeys) {
            for (const auto& key : listed.Keys) {
                scan->Matches.emplace(key, true);
            }
            if (matchAll) {
                for (const auto& key : listed.NonMatchingKeys) {
                    scan->Matches[key] = false;
                }
                scan->Unreadable |= listed.Unreadable;
            }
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
    // Empty pages retain coverage until the consumer drains them.
    const auto bufferLimit = DynamicContext_->DynamicSpec->BufferRowLimit;
    if (BufferRowCount_ >= bufferLimit || std::ssize(Buffer_) >= bufferLimit) {
        return EIterationOutcome::Idle;
    }

    auto range = Store_->GetNextRange();
    if (!range) {
        if (!Store_->IsAllCommitted() || Store_->IsCurrentPassFinal()) {
            return EIterationOutcome::Idle;
        }
        Store_->StartNewPass(/*finalPass*/ UpstreamCompleted_);
        return EIterationOutcome::ContinueImmediately;
    }

    auto scanIt = Scans_.find(range->Lower);
    if (scanIt == Scans_.end()) {
        // Catch-up scales the scanned slice (not the throttler config) — Reconfigure
        // would drop accumulated delays and briefly free-run.
        const auto length = GetRangeHashLength(*range);
        auto acquired = Throttler_.TryAcquireAvailable(length);
        if (acquired == 0) {
            return EIterationOutcome::Idle;
        }
        if (InCatchup_) {
            const auto scaled = acquired * DynamicContext_->DynamicSpec->CatchupSpeedupMultiplier;
            acquired = scaled >= length ? length : static_cast<ui64>(scaled);
        }
        scanIt = Scans_.emplace(range->Lower, StartScan(TruncateRangeHashLength(*range, acquired))).first;
    }

    auto& scan = scanIt->second;
    const TKeyRange readRange{
        .Lower = scan.Range.Lower,
        .Upper = ReadScanPages(&scan, DynamicContext_->DynamicSpec->MaxScanRowsPerIteration),
    };
    if (readRange.Lower == readRange.Upper) {
        return EIterationOutcome::ContinueImmediately;
    }

    const auto [now, uniqueSeqNo] = WaitFor(Context_->TimeProvider->GenerateGlobalUniqueSeqNo())
        .ValueOrThrow();

    std::set<TKey> sortedKeys;
    auto end = scan.Matches.lower_bound(readRange.Upper);
    for (auto it = scan.Matches.begin(); it != end; ++it) {
        if (it->second && !scan.Unreadable) {
            sortedKeys.insert(it->first);
        }
    }
    for (const auto& source : scan.Sources) {
        if (source.Joiner) {
            source.Joiner->RetainListed(readRange, sortedKeys);
        }
    }
    scan.Matches.erase(scan.Matches.begin(), end);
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
            visit.TimestampUpperBound = scan.TimestampUpperBound;
            entry.Visits.push_back(std::move(visit));
            ++index;
        }
    }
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
    return EIterationOutcome::Idle;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
