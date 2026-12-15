#include "key_visitor_store.h"

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/int128/int128.h>

#include <algorithm>
#include <limits>
#include <map>

namespace NYT::NFlow {

using namespace NConcurrency;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

void TKeyVisitorRange::Register(TRegistrar registrar)
{
    registrar.Parameter("bounds", &TThis::Bounds);
    registrar.Parameter("last_visited_round", &TThis::LastVisitedRound);
    registrar.Parameter("assumed", &TThis::Assumed)
        .Default(false)
        .DontSerializeDefault();
    registrar.Parameter("finished", &TThis::Finished)
        .Default(false)
        .DontSerializeDefault();
}

////////////////////////////////////////////////////////////////////////////////

void TKeyVisitorBucketState::Register(TRegistrar registrar)
{
    registrar.Parameter("bounds", &TThis::Bounds);
    registrar.Parameter("ranges", &TThis::Ranges);
    registrar.Parameter("sampled_keys", &TThis::SampledKeys)
        .Default(0.);
    registrar.Parameter("sampled_hashes", &TThis::SampledHashes)
        .Default(0.);
    registrar.Parameter("final_pass_started_at", &TThis::FinalPassStartedAt)
        .Default()
        .DontSerializeDefault();
}

////////////////////////////////////////////////////////////////////////////////

namespace {

using TBounds = TKeyVisitorBounds;
using TRanges = std::vector<TKeyVisitorRange>;

i64 GetRoundStart(TInstant now, TDuration period)
{
    return now.MicroSeconds() - now.MicroSeconds() % period.MicroSeconds();
}

ui64 GetHash(const TKey& key)
{
    return ExtractFirstUintFromKey(key).value_or(std::numeric_limits<ui64>::max());
}

ui64 GetWidth(const TBounds& range)
{
    return GetHash(range.second) - GetHash(range.first);
}

TBounds Intersect(const TBounds& lhs, const TBounds& rhs)
{
    return {std::max(lhs.first, rhs.first), std::min(lhs.second, rhs.second)};
}

TKeyVisitorRange MakeRange(TBounds bounds, i64 round)
{
    TKeyVisitorRange range;
    range.Bounds = std::move(bounds);
    range.LastVisitedRound = round;
    return range;
}

void Coalesce(TRanges* ranges)
{
    int size = 0;
    for (auto& range : *ranges) {
        if (size > 0) {
            auto& prev = (*ranges)[size - 1];
            if (prev.LastVisitedRound == range.LastVisitedRound &&
                prev.Assumed == range.Assumed &&
                prev.Finished == range.Finished &&
                prev.BufferedRound == range.BufferedRound)
            {
                prev.Bounds.second = range.Bounds.second;
                continue;
            }
        }
        if (&(*ranges)[size] != &range) {
            (*ranges)[size] = std::move(range);
        }
        ++size;
    }
    ranges->resize(size);
}

void SplitAt(TRanges* ranges, const TKey& key)
{
    auto it = std::ranges::upper_bound(*ranges, key, {}, [] (const TKeyVisitorRange& range) -> const TKey& {
        return range.Bounds.second;
    });
    if (it != ranges->end() && it->Bounds.first < key) {
        auto right = *it;
        right.Bounds.first = key;
        it->Bounds.second = key;
        ranges->insert(std::next(it), std::move(right));
    }
}

void UpdateRanges(TRanges* ranges, const TBounds& bounds, TFunctionRef<void(TKeyVisitorRange&)> update)
{
    SplitAt(ranges, bounds.first);
    SplitAt(ranges, bounds.second);
    for (auto& range : *ranges) {
        if (range.Bounds.first >= bounds.second) {
            break;
        }
        if (range.Bounds.second > bounds.first) {
            update(range);
        }
    }
    Coalesce(ranges);
}

TKeyVisitorBucketState RestoreBucket(
    const TBounds& bounds,
    const std::vector<const TKeyVisitorBucketState*>& sources,
    TInstant now,
    TDuration period)
{
    TKeyVisitorBucketState result;
    result.Bounds = bounds;
    const auto round = GetRoundStart(now, period);
    const auto previous = round - static_cast<i64>(period.MicroSeconds());
    if (sources.empty()) {
        // With no visible boundary, resume at the current phase of the schedule.
        const auto elapsed = now.MicroSeconds() % period.MicroSeconds();
        auto width = static_cast<ui64>(ui128(GetWidth(bounds)) * elapsed / period.MicroSeconds());
        auto split = width == 0 ? bounds.first : MakeUintKey(GetHash(bounds.first) + width);
        if (bounds.first < split) {
            result.Ranges.push_back(MakeRange({bounds.first, split}, round));
            result.Ranges.back().Assumed = true;
        }
        result.Ranges.push_back(MakeRange({split, bounds.second}, previous));
        result.Ranges.back().Assumed = true;
        return result;
    }

    auto exact = std::ranges::find(sources, bounds, &TKeyVisitorBucketState::Bounds);
    if (exact != sources.end()) {
        result = **exact;
    } else {
        result.Ranges.push_back(MakeRange(bounds, std::numeric_limits<i64>::min()));
    }

    auto finalThrough = bounds.first;
    auto finalStart = TInstant::Zero();
    for (const auto* source : sources) {
        auto overlap = Intersect(bounds, source->Bounds);
        if (source->FinalPassStartedAt && overlap.first <= finalThrough) {
            finalThrough = std::max(finalThrough, overlap.second);
            finalStart = std::max(finalStart, *source->FinalPassStartedAt);
        }
        if (source->Bounds == bounds) {
            continue;
        }
        if (exact == sources.end()) {
            auto width = GetWidth(source->Bounds);
            auto fraction = width == 0 ? 1.0 : static_cast<double>(GetWidth(overlap)) / width;
            result.SampledKeys += source->SampledKeys * fraction;
            result.SampledHashes += source->SampledHashes * fraction;
        }
        for (const auto& incoming : source->Ranges) {
            auto slice = Intersect(overlap, incoming.Bounds);
            if (slice.first >= slice.second) {
                continue;
            }
            UpdateRanges(&result.Ranges, slice, [&] (TKeyVisitorRange& range) {
                // Inferred progress never overwrites a real visit.
                if (range.LastVisitedRound == std::numeric_limits<i64>::min() || (range.Assumed && !incoming.Assumed)) {
                    range.LastVisitedRound = incoming.LastVisitedRound;
                    range.Assumed = incoming.Assumed;
                } else if (!incoming.Assumed) {
                    range.LastVisitedRound = std::max(range.LastVisitedRound, incoming.LastVisitedRound);
                }
                range.Finished |= incoming.Finished;
            });
        }
    }
    if (finalThrough == bounds.second) {
        result.FinalPassStartedAt = finalStart;
    }
    for (auto& range : result.Ranges) {
        if (range.LastVisitedRound == std::numeric_limits<i64>::min()) {
            range.LastVisitedRound = previous;
            range.Assumed = true;
        }
    }
    Coalesce(&result.Ranges);
    return result;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TKeyVisitorStore::TKeyVisitorStore(
    TComputationId computationId,
    TStreamId streamId,
    TKeyRange partitionRange,
    int bucketCount,
    NTables::IKeyVisitorStatesPtr backend,
    NLogging::TLogger logger)
    : ComputationId_(std::move(computationId))
    , StreamId_(std::move(streamId))
    , PartitionRange_(std::move(partitionRange))
    , BucketCount_(bucketCount)
    , Backend_(std::move(backend))
    , Logger(std::move(logger))
{ }

TFuture<void> TKeyVisitorStore::Init(TInstant now, TDuration period)
{
    return BIND([this, strongThis = MakeStrong(this), now, period] {
        NTables::IKeyVisitorStates::TTableKeyFilter filter{
            .ComputationId = ComputationId_,
            .StreamId = StreamId_,
            .LowerKey = PartitionRange_.Lower,
            .UpperKey = PartitionRange_.Upper,
        };
        auto rows = WaitFor(Backend_->ReadAll(filter))
            .ValueOrThrow();
        std::map<TBounds, TKeyVisitorBucketState> previous;
        int discardedRows = 0;
        for (const auto& [key, value] : rows) {
            RemoteRows_.emplace(std::pair(key.Key, key.IsLower), value);
            auto node = ConvertTo<IMapNodePtr>(value);
            if (!node->FindChild("ranges")) {
                // Earlier formats carry no calendar rounds. Start on schedule.
                ++discardedRows;
                continue;
            }
            auto state = ConvertTo<TKeyVisitorBucketState>(node);
            auto lower = state.Bounds.first;
            for (const auto& range : state.Ranges) {
                THROW_ERROR_EXCEPTION_UNLESS(range.Bounds.first == lower && lower < range.Bounds.second, "Invalid key visitor range at %v", lower);
                lower = range.Bounds.second;
            }
            THROW_ERROR_EXCEPTION_UNLESS(!state.Ranges.empty() && lower == state.Bounds.second, "Incomplete key visitor bucket at %v", key.Key);
            previous.try_emplace(state.Bounds, std::move(state));
        }

        if (discardedRows > 0) {
            YT_TLOG_INFO("Discarded key visitor progress without calendar rounds")
                .With("RowCount", discardedRows);
        }

        const auto ranges = SplitPartitionRangeIntoBuckets(PartitionRange_, BucketCount_);
        std::vector<std::vector<const TKeyVisitorBucketState*>> sources(ranges.size());
        for (const auto& [bounds, state] : previous) {
            auto rangeIt = std::ranges::upper_bound(ranges, bounds.first, {}, &TKeyRange::Upper);
            for (; rangeIt != ranges.end() && rangeIt->Lower < bounds.second; ++rangeIt) {
                sources[rangeIt - ranges.begin()].push_back(&state);
            }
        }

        for (int index = 0; index < std::ssize(ranges); ++index) {
            const TBounds bounds{ranges[index].Lower, ranges[index].Upper};
            Committed_.push_back(RestoreBucket(bounds, sources[index], now, period));
        }
        // Finality belongs to the whole partition. A mixed merge resumes ordinary rounds.
        if (std::ranges::any_of(Committed_, [] (const TKeyVisitorBucketState& bucket) {
                return !bucket.FinalPassStartedAt;
            })) {
            for (auto& bucket : Committed_) {
                bucket.FinalPassStartedAt.reset();
                for (auto& range : bucket.Ranges) {
                    range.Finished = false;
                }
                Coalesce(&bucket.Ranges);
            }
        }
        Buckets_ = Committed_;
    })
        .AsyncVia(GetCurrentInvoker())
        .Run();
}

TKeyVisitorBucketState& TKeyVisitorStore::GetBucketForPage(const TKeyRange& range)
{
    auto it = std::ranges::upper_bound(Buckets_, range.Lower, {}, [] (const TKeyVisitorBucketState& bucket) -> const TKey& {
        return bucket.Bounds.second;
    });
    YT_VERIFY(it != Buckets_.end() && it->Bounds.first <= range.Lower && range.Upper <= it->Bounds.second);
    return *it;
}

void TKeyVisitorStore::MarkBuffered(const TKeyRange& range, TInstant now, TDuration period)
{
    auto& bucket = GetBucketForPage(range);
    auto round = GetRoundStart(now, period);
    UpdateRanges(&bucket.Ranges, {range.Lower, range.Upper}, [&] (TKeyVisitorRange& part) {
        YT_VERIFY(!part.BufferedRound);
        part.BufferedRound = round;
        part.Finished = false;
    });
    WaitingForPage_ = false;
}

void TKeyVisitorStore::MarkProcessed(const TKeyRange& range, i64 keyCount)
{
    auto& bucket = GetBucketForPage(range);
    TBounds bounds{range.Lower, range.Upper};
    UpdateRanges(&bucket.Ranges, bounds, [&] (TKeyVisitorRange& part) {
        YT_VERIFY(part.BufferedRound);
        part.LastVisitedRound = *part.BufferedRound;
        part.BufferedRound.reset();
        part.Assumed = false;
        part.Finished = bucket.FinalPassStartedAt.has_value();
    });
    bucket.SampledKeys += keyCount;
    bucket.SampledHashes += GetWidth(bounds);
    auto width = GetWidth(bucket.Bounds);
    if (width > 0 && bucket.SampledHashes > 2.0 * width) {
        bucket.SampledKeys *= width / bucket.SampledHashes;
        bucket.SampledHashes = width;
    }
}

std::optional<TKeyRange> TKeyVisitorStore::GetNextRange(
    TInstant now,
    TDuration period,
    TFunctionRef<bool(const TKeyRange&)> canRead)
{
    auto round = GetRoundStart(now, period);
    if (ClosingRound_) {
        // A longer period can move the start of the active round backwards.
        round = std::min(round, *ClosingRound_);
        ClosingRound_ = round;
    }

    struct TSelection
    {
        ui64 Width = 0;
        ui64 Processed = 0;
        i64 Oldest = std::numeric_limits<i64>::max();
        const TBounds* Candidate = nullptr;
        int BucketIndex = 0;
    };

    auto preferRight = [&] (const TSelection& left, const TSelection& right) {
        // Never bypass an older round, even when it has to wait for quota.
        if (left.Oldest != right.Oldest) {
            return right.Oldest < left.Oldest;
        }
        if (!left.Candidate || !right.Candidate) {
            return right.Candidate != nullptr;
        }
        if (WaitingForPage_) {
            // No page since the last attempt. Rotate retries so a failing bucket cannot block its peers.
            return left.BucketIndex < NextRetryBucketIndex_ && right.BucketIndex >= NextRetryBucketIndex_;
        }
        return ui128(right.Processed) * left.Width < ui128(left.Processed) * right.Width;
    };

    auto select = [&] (auto& self, int begin, int end) -> TSelection {
        if (end - begin == 1) {
            const auto& bucket = Buckets_[begin];
            TSelection result{.Width = GetWidth(bucket.Bounds), .BucketIndex = begin};
            for (const auto& range : bucket.Ranges) {
                const bool processed = bucket.FinalPassStartedAt
                    ? range.Finished || range.BufferedRound
                    : range.BufferedRound.value_or(range.LastVisitedRound) >= round;
                if (processed) {
                    result.Processed += GetWidth(range.Bounds);
                    continue;
                }
                if (range.BufferedRound || range.Finished || range.LastVisitedRound > result.Oldest) {
                    continue;
                }
                if (range.LastVisitedRound < result.Oldest) {
                    result.Oldest = range.LastVisitedRound;
                    result.Candidate = nullptr;
                }
                // Ranges are sorted. Keep the leftmost readable range of the oldest round.
                if (!result.Candidate && canRead({range.Bounds.first, range.Bounds.second})) {
                    result.Candidate = &range.Bounds;
                }
            }
            return result;
        }

        const int middle = begin + (end - begin) / 2;
        auto left = self(self, begin, middle);
        auto right = self(self, middle, end);
        // Compare whole halves at the next level, including buckets with no readable work.
        auto result = preferRight(left, right) ? right : left;
        result.Width = left.Width + right.Width;
        result.Processed = left.Processed + right.Processed;
        return result;
    };

    if (Buckets_.empty()) {
        return std::nullopt;
    }
    auto selected = select(select, 0, std::ssize(Buckets_));
    if (!selected.Candidate) {
        return std::nullopt;
    }
    if (WaitingForPage_) {
        NextRetryBucketIndex_ = (selected.BucketIndex + 1) % Buckets_.size();
    }
    WaitingForPage_ = true;
    return TKeyRange{selected.Candidate->first, selected.Candidate->second};
}

ui64 TKeyVisitorStore::GetDueHashCount(TInstant now, TDuration period) const
{
    const auto round = GetRoundStart(now, period);
    const auto previous = round - static_cast<i64>(period.MicroSeconds());
    if (!Buckets_.empty() && Buckets_.front().FinalPassStartedAt) {
        // A final sweep has its own start and stops accruing work after one period.
        ui128 planned = 0;
        ui64 generated = 0;
        for (const auto& bucket : Buckets_) {
            auto elapsed = std::min(period, now - *bucket.FinalPassStartedAt);
            planned += ui128(GetWidth(bucket.Bounds)) * elapsed.MicroSeconds();
            for (const auto& range : bucket.Ranges) {
                if (range.Finished || range.BufferedRound) {
                    generated += GetWidth(range.Bounds);
                }
            }
        }
        auto due = static_cast<ui64>((planned + period.MicroSeconds() - 1) / period.MicroSeconds());
        return due - std::min(due, generated);
    }

    ui64 current = 0;
    ui64 overdue = 0;
    for (const auto& bucket : Buckets_) {
        for (const auto& range : bucket.Ranges) {
            const auto visited = range.BufferedRound.value_or(range.LastVisitedRound);
            if (visited >= round) {
                current += GetWidth(range.Bounds);
            } else if (visited < previous) {
                overdue += GetWidth(range.Bounds);
            }
        }
    }

    // Round up so even a one-hash partition can finish within the round.
    const auto width = GetWidth({PartitionRange_.Lower, PartitionRange_.Upper});
    const auto elapsed = now.MicroSeconds() % period.MicroSeconds();
    const auto planned = static_cast<ui64>((ui128(width) * elapsed + period.MicroSeconds() - 1) / period.MicroSeconds());
    // Visiting an overdue hash also advances the current round.
    return std::max(overdue, planned - std::min(current, planned));
}

i64 TKeyVisitorStore::EstimateDueVisitCount(TSystemTimestamp timestamp, TDuration period, EProgress progress) const
{
    const auto now = TInstant::Seconds(timestamp.Underlying());
    const auto round = GetRoundStart(now, period);
    const auto periodUs = static_cast<i64>(period.MicroSeconds());
    long double pastDebt = 0;
    long double current = 0;
    long double total = 0;
    long double finalDebt = 0;
    const auto& buckets = progress == EProgress::Committed ? Committed_ : Buckets_;
    for (const auto& bucket : buckets) {
        if (bucket.SampledHashes == 0) {
            if (bucket.SampledKeys > 0 && std::ranges::any_of(bucket.Ranges, [&] (const TKeyVisitorRange& range) {
                    return bucket.FinalPassStartedAt
                        ? !range.Finished && !range.BufferedRound
                        : range.BufferedRound.value_or(range.LastVisitedRound) < round;
                })) {
                ++pastDebt;
            }
            continue;
        }
        const auto density = static_cast<long double>(bucket.SampledKeys) / bucket.SampledHashes;
        if (bucket.FinalPassStartedAt) {
            // A finite sweep never accrues another round of work.
            const auto elapsed = std::min(period, now - *bucket.FinalPassStartedAt);
            long double due = static_cast<long double>(GetWidth(bucket.Bounds)) * elapsed.MicroSeconds() / periodUs;
            for (const auto& range : bucket.Ranges) {
                if (range.Finished || range.BufferedRound) {
                    due -= GetWidth(range.Bounds);
                }
            }
            finalDebt += density * std::max(0.0L, due);
            continue;
        }
        total += density * GetWidth(bucket.Bounds);
        for (const auto& range : bucket.Ranges) {
            const auto size = density * GetWidth(range.Bounds);
            const auto visited = range.BufferedRound.value_or(range.LastVisitedRound);
            if (visited >= round) {
                current += size;
            } else {
                // A visit in [round - period, round) owes no completed round.
                pastDebt += size * ((round - visited - 1) / periodUs);
            }
        }
    }
    const auto planned = total * (now.MicroSeconds() % period.MicroSeconds()) / periodUs;
    const auto count = pastDebt + std::max(0.0L, planned - current) + finalDebt;
    return count >= std::numeric_limits<i64>::max() ? std::numeric_limits<i64>::max() : static_cast<i64>(count);
}

bool TKeyVisitorStore::IsFinalPassComplete() const
{
    return !Buckets_.empty() && std::ranges::all_of(Buckets_, [] (const TKeyVisitorBucketState& bucket) {
        return bucket.FinalPassStartedAt && std::ranges::all_of(bucket.Ranges, &TKeyVisitorRange::Finished);
    });
}

void TKeyVisitorStore::OnUpstreamCompleted(TInstant now, TDuration period, bool fullFinalPass, bool hasActiveScans)
{
    if (std::ranges::all_of(Buckets_, [] (const TKeyVisitorBucketState& bucket) {
            return bucket.FinalPassStartedAt.has_value();
        })) {
        return;
    }

    // A partially consumed page can straddle the round boundary. Close the
    // sweep it belongs to before allowing the final sweep to run.
    auto round = GetRoundStart(now, period);
    for (const auto& bucket : Buckets_) {
        for (const auto& range : bucket.Ranges) {
            if (range.BufferedRound) {
                round = std::min(round, *range.BufferedRound);
            }
        }
    }
    if (!fullFinalPass) {
        StartFinalPass(TInstant::MicroSeconds(std::max<i64>(0, round)), round);
        return;
    }

    for (const auto& bucket : Buckets_) {
        for (const auto& range : bucket.Ranges) {
            if (hasActiveScans || range.BufferedRound || range.Finished || (!range.Assumed && range.LastVisitedRound >= round)) {
                // Finish any sweep already in flight before taking a fresh snapshot.
                ClosingRound_ = round;
                return;
            }
        }
    }
    StartFinalPass(now, std::nullopt);
}

void TKeyVisitorStore::CancelCompletion()
{
    ClosingRound_.reset();
}

bool TKeyVisitorStore::TryStartFinalPass(TInstant now)
{
    if (!ClosingRound_) {
        return false;
    }
    for (const auto& bucket : Buckets_) {
        for (const auto& range : bucket.Ranges) {
            if (range.BufferedRound || (!range.Finished && range.LastVisitedRound < *ClosingRound_)) {
                return false;
            }
        }
    }
    StartFinalPass(now, std::nullopt);
    return true;
}

void TKeyVisitorStore::StartFinalPass(TInstant now, std::optional<i64> keepFromRound)
{
    ClosingRound_.reset();
    for (auto& bucket : Buckets_) {
        bucket.FinalPassStartedAt = now;
        for (auto& range : bucket.Ranges) {
            range.Finished = keepFromRound && !range.BufferedRound &&
                (range.Finished || (!range.Assumed && range.LastVisitedRound >= *keepFromRound));
        }
        Coalesce(&bucket.Ranges);
    }
    WaitingForPage_ = false;
    NextRetryBucketIndex_ = 0;
}

void TKeyVisitorStore::SaveBucket(const TKeyVisitorBucketState& bucket)
{
    auto value = NYson::ConvertToYsonString(bucket);
    if (std::ssize(value.AsStringBuf()) > NTableClient::MaxAnyValueLength) {
        // Split only the persisted snapshot. Scheduling still uses the original bucket.
        const auto& ranges = bucket.Ranges;
        THROW_ERROR_EXCEPTION_UNLESS(ranges.size() > 1, "A single key visitor range exceeds the YT value limit");
        auto savePart = [&] (auto begin, auto end) {
            TKeyVisitorBucketState part;
            part.Bounds = {begin->Bounds.first, std::prev(end)->Bounds.second};
            part.Ranges.assign(begin, end);
            part.FinalPassStartedAt = bucket.FinalPassStartedAt;
            auto width = GetWidth(bucket.Bounds);
            auto fraction = width == 0
                ? static_cast<double>(part.Ranges.size()) / ranges.size()
                : static_cast<double>(GetWidth(part.Bounds)) / width;
            part.SampledKeys = bucket.SampledKeys * fraction;
            part.SampledHashes = bucket.SampledHashes * fraction;
            SaveBucket(part);
        };
        auto middle = ranges.begin() + ranges.size() / 2;
        savePart(ranges.begin(), middle);
        savePart(middle, ranges.end());
        return;
    }

    const auto& [lower, upper] = bucket.Bounds;
    // Sentinels cannot be used as table keys. Keep the logical bounds in the value.
    auto start = lower == MinKey() ? MakeKey(ui64(0)) : lower;
    auto end = upper == MaxKey() ? MakeKey(std::numeric_limits<ui64>::max()) : upper;
    if (start < upper) {
        SyncedRows_.emplace(std::pair(start, true), value);
    }
    if (lower < end) {
        SyncedRows_.emplace(std::pair(end, false), std::move(value));
    }
}

void TKeyVisitorStore::Sync(NApi::IDynamicTableTransactionPtr transaction)
{
    Synced_ = Buckets_;
    SyncedRows_.clear();
    for (auto& bucket : Synced_) {
        for (auto& range : bucket.Ranges) {
            range.BufferedRound.reset();
        }
        Coalesce(&bucket.Ranges);
        SaveBucket(bucket);
    }

    using TTable = NTables::IKeyVisitorStates;
    auto tableKey = [&] (const std::pair<TKey, bool>& boundary) -> TTable::TTableKey {
        return {
            .ComputationId = ComputationId_,
            .StreamId = StreamId_,
            .Key = boundary.first,
            .IsLower = boundary.second,
        };
    };
    std::vector<std::pair<TTable::TTableKey, std::optional<TTable::TValue>>> mutations;
    for (const auto& [key, _] : RemoteRows_) {
        if (!SyncedRows_.contains(key)) {
            mutations.emplace_back(tableKey(key), std::nullopt);
        }
    }
    for (const auto& [key, value] : SyncedRows_) {
        auto oldIt = RemoteRows_.find(key);
        if (oldIt == RemoteRows_.end() || oldIt->second != value) {
            mutations.emplace_back(tableKey(key), value);
        }
    }
    if (!mutations.empty()) {
        Backend_->Write(std::move(transaction), mutations);
    }
}

void TKeyVisitorStore::Commit()
{
    Committed_ = std::move(Synced_);
    RemoteRows_ = std::move(SyncedRows_);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
