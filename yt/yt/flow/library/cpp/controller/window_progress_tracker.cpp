#include "window_progress_tracker.h"
#include "window_status.h"

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <util/generic/mapfindptr.h>

#include <algorithm>
#include <deque>
#include <functional>
#include <ranges>
#include <set>
#include <utility>

namespace NYT::NFlow::NController {
namespace {

using namespace NTransactionClient;

////////////////////////////////////////////////////////////////////////////////

using TLocalStream = std::pair<TComputationId, TStreamId>;

TSystemTimestamp PhysicalTime(TTimestamp time)
{
    return TSystemTimestamp(UnixTimeFromTimestamp(time));
}

struct TOwner
{
    TPartitionId Id;
    TJobId Job;
    std::optional<TAvailabilityGroupOrigin> Origin;

    bool operator==(const TOwner&) const = default;
};

struct TMembership
{
    TTimestamp Time;
    i64 Epoch = -1;
    bool HasCompletedPartition = false;
    std::vector<TOwner> Owners;

    bool UsesSourceRules(const TComputationSpecPtr& spec) const
    {
        const auto& generator = spec->WatermarkStrategy->WatermarkGenerator;
        return generator && HasSourceWatermarkRules(generator) &&
            std::ranges::all_of(Owners, [] (const TOwner& owner) {
                return owner.Origin.has_value();
            });
    }

    bool SameAs(const TMembership& other) const
    {
        return Epoch == other.Epoch && Owners == other.Owners &&
            HasCompletedPartition == other.HasCompletedPartition;
    }
};

template <class T>
struct TTimedValue
{
    TTimestamp Time = NullTimestamp;
    T Value{};
};

using TFutureBounds = TTimedValue<TStreamBoundsMap>;

struct TEventObservation
{
    TTimestamp Time;
    TTimestamp CommitTimestamp = NullTimestamp;
    TSystemTimestamp PartitionWitness = PhysicalTime(Time);
    std::optional<TSystemTimestamp> PartitionUnavailable;
    std::optional<TSystemTimestamp> Unavailable;

    bool HasSamePartitionReport(const TEventObservation& other) const
    {
        return CommitTimestamp == other.CommitTimestamp && PartitionUnavailable == other.PartitionUnavailable;
    }
};

TEventObservation GetSourceObservation(const TInflightPoint& point, const TEventObservation* event)
{
    if (event && event->CommitTimestamp == point.CommitTimestamp && event->Time >= point.CommitTimestamp) {
        return *event;
    }
    return {
        .Time = point.CommitTimestamp,
        .CommitTimestamp = point.CommitTimestamp,
        .PartitionUnavailable = point.UnavailableTimestamp,
        .Unavailable = point.UnavailableTimestamp,
    };
}

TSystemTimestamp CappedTimestamp(std::optional<TSystemTimestamp> value, TSystemTimestamp cap)
{
    return std::min(value.value_or(cap), cap);
}

void UpdateTimestamp(std::multiset<TSystemTimestamp>* times, TSystemTimestamp value, bool add)
{
    if (add) {
        times->insert(value);
    } else {
        times->erase(times->find(value));
    }
}

// Every accepted point contains bounds for every stream of the computation.
struct TStreamBoundsIndex
{
    std::multiset<TSystemTimestamp> SystemTimes;
    std::multiset<TSystemTimestamp> EventTimes;
    int NonemptyPartitionCount = 0;
    int RunningPartitionCount = 0;

    void Update(const TStreamInflightBounds& bounds, bool add, bool trackEvent)
    {
        if (bounds.MinSystemTimestamp) {
            UpdateTimestamp(&SystemTimes, *bounds.MinSystemTimestamp, add);
        }
        // With source rules the source index already tracks the adjusted event times.
        if (trackEvent && bounds.MinEventTimestamp) {
            UpdateTimestamp(&EventTimes, *bounds.MinEventTimestamp, add);
        }
        const auto delta = add ? 1 : -1;
        NonemptyPartitionCount += delta * !bounds.Empty;
        RunningPartitionCount += delta * !bounds.Suspended;
    }

    TStreamInflightBounds Get() const
    {
        TStreamInflightBounds result;
        result.Empty = NonemptyPartitionCount == 0;
        result.Suspended = RunningPartitionCount == 0;
        if (!SystemTimes.empty()) {
            result.MinSystemTimestamp = *SystemTimes.begin();
        }
        if (!EventTimes.empty()) {
            result.MinEventTimestamp = *EventTimes.begin();
        }
        return result;
    }
};

void MergeBounds(auto* target, const TStreamId& streamId, const TStreamInflightBounds& bounds)
{
    if (auto* existing = MapFindPtr(*target, streamId)) {
        MergeInflightBounds(existing, bounds);
    } else {
        target->emplace(streamId, bounds);
    }
}

void MergeBounds(auto* target, const auto& streams)
{
    auto it = target->begin();
    for (const auto& [streamId, bounds] : streams) {
        // Consecutive points often enumerate streams in the same order.
        if (it != target->end() && it->first == streamId) {
            MergeInflightBounds(&it->second, bounds);
            ++it;
        } else {
            MergeBounds(target, streamId, bounds);
            it = target->end();
        }
    }
}

struct TAggregateMetadata
{
    i64 Epoch = -1;
    TTimestamp LatestCommit = NullTimestamp;
    TTimestamp ParentLimit = MaxTimestamp;
    TTimestamp ParentUpper = NullTimestamp;
    TTimestamp MembershipTime = NullTimestamp;
    TTimestamp CoverageSince = NullTimestamp;
    // Store the common commit limit once so advancing it needs no per-stream archive entries.
    TSystemTimestamp PhysicalCap = InfinitySystemTimestamp;

    bool HasSameCoverage(const TAggregateMetadata& other) const
    {
        return MembershipTime == other.MembershipTime && CoverageSince == other.CoverageSince;
    }
};

struct TSnapshot
    : public TAggregateMetadata
{
    bool MatchesCurrentReports = false;
    TStreamBoundsMap Streams = {};
};

std::vector<TSnapshot> CollectDenseSnapshots(
    const auto& owners,
    const std::vector<TTimestamp>& cuts,
    TTimestamp end,
    i64 epoch)
{
    THashMap<std::pair<i64, i64>, decltype(TInflightPoint::Bounds)> intervals;
    std::vector<TSnapshot> snapshots(cuts.size());
    for (auto& snapshot : snapshots) {
        snapshot.Epoch = epoch;
        snapshot.ParentUpper = MaxTimestamp;
    }
    auto flushIntervals = [&] {
        for (const auto& [range, bounds] : intervals) {
            for (i64 cutIndex = range.first; cutIndex <= range.second; ++cutIndex) {
                MergeBounds(&snapshots[cutIndex].Streams, bounds);
            }
        }
        intervals.clear();
    };
    // Flush partial minima to keep temporary stream state proportional to the number of cuts.
    const i64 maxIntervals = 2 * std::ssize(cuts);
    for (const auto& owner : owners) {
        auto point = owner.begin();
        while (point + 1 != owner.end() && (*(point + 1))->CommitTimestamp <= cuts.front()) {
            ++point;
        }
        i64 first = 0;
        while (true) {
            const auto& sample = **point;
            ++point;
            const auto until = point == owner.end() ? end : std::min(end, (*point)->CommitTimestamp);
            auto last = first;
            while (last + 1 < std::ssize(cuts) && cuts[last + 1] < until) {
                ++last;
            }
            // Group equal cut ranges before touching stream aggregates for each cut.
            const std::pair range(first, last);
            if (std::ssize(intervals) >= maxIntervals && !intervals.contains(range)) {
                flushIntervals();
            }
            auto [it, inserted] = intervals.try_emplace(range, sample.Bounds);
            if (!inserted) {
                MergeBounds(&it->second, sample.Bounds);
            }
            // Within an owner's span the selected commit is constant.
            for (auto cutIndex = first; cutIndex <= last; ++cutIndex) {
                auto& snapshot = snapshots[cutIndex];
                snapshot.Epoch = std::min(snapshot.Epoch, sample.Epoch);
                if (sample.CommitTimestamp <= cuts[cutIndex]) {
                    snapshot.ParentLimit = std::min(snapshot.ParentLimit, sample.CommitTimestamp);
                    snapshot.LatestCommit = std::max(snapshot.LatestCommit, sample.CommitTimestamp);
                }
                if ((cutIndex + 1 < std::ssize(cuts) ? cuts[cutIndex + 1] : end) <= until) {
                    snapshot.ParentUpper = std::min(snapshot.ParentUpper, sample.CommitTimestamp);
                }
            }
            if (until == end) {
                break;
            }
            first = last + (last + 1 < std::ssize(cuts) && cuts[last + 1] == until);
        }
    }
    flushIntervals();
    return snapshots;
}

class TSourceWatermarkIndex;

struct TIndexedJob
{
    TInflightPointPtr Point;
    TSourceWatermarkIndex* Source = nullptr;
    int SourceIndex = 0;
    TSystemTimestamp Witness{};
    TSystemTimestamp Floor{};
};

// A stable source layout fixes both percentile membership and the partition-id order for idle ties.
class TSourceWatermarkIndex
{
public:
    TSourceWatermarkIndex(TComputationSpecPtr spec, TStreamId source)
        : Spec_(std::move(spec))
        , Source_(std::move(source))
    { }

    void AddOwner(const TOwner& owner, TIndexedJob* job)
    {
        job->Source = this;
        job->SourceIndex = std::ssize(Jobs_);
        Jobs_.push_back(job);
        // Starting at zero isolates the floor contributed by idle and unavailable rules.
        Health_.push_back({.PartitionId = owner.Id, .Origin = *owner.Origin, .EventWatermark = {}});
    }

    void Select(TIndexedJob* job, TInflightPointPtr point, const TEventObservation* event)
    {
        const auto observation = GetSourceObservation(*point, event);
        const auto witness = PhysicalTime(observation.Time);
        const auto& generator = Spec_->WatermarkStrategy->WatermarkGenerator;
        const auto idle = generator->IdlePartitions ? point->IdleTimestamp : std::nullopt;
        const auto unavailable = generator->UnavailablePartitionGroups ? observation.Unavailable : std::nullopt;
        auto& health = Health_[job->SourceIndex];
        if (health.IdleTimestamp != idle || health.UnavailableTimestamp != unavailable) {
            health.IdleTimestamp = idle;
            health.UnavailableTimestamp = unavailable;
            HealthChanged_ = true;
        }
        if (job->Point == point && job->Witness == witness && health.LateDataLimit == observation.PartitionWitness) {
            return;
        }
        if (job->Point) {
            Update(*job, /*add*/ false);
        }
        job->Point = std::move(point);
        job->Witness = witness;
        health.LateDataLimit = observation.PartitionWitness;
        Update(*job, /*add*/ true);
    }

    void MergeEventsInto(TSnapshot* snapshot)
    {
        const auto& generator = Spec_->WatermarkStrategy->WatermarkGenerator;
        if (HealthChanged_) {
            TSourceWatermarkPolicyResult healthStatistics;
            const auto floors = ComputePartitionHealthWatermarks(Source_, Health_, generator, &healthStatistics);
            for (int index = 0; index < std::ssize(Jobs_); ++index) {
                auto& current = *Jobs_[index];
                if (current.Floor != floors[index]) {
                    Update(current, /*add*/ false);
                    current.Floor = floors[index];
                    Update(current, /*add*/ true);
                }
            }
            HealthChanged_ = false;
        }
        const auto rank = generator->LateDataPartitions
            ? GetLateDataPartitionRank(*generator->LateDataPartitions, std::ssize(Jobs_))
            : std::ssize(Jobs_);
        TSystemTimestamp floor{};
        if (rank < std::ssize(Jobs_)) {
            while (std::ssize(Lower_) > rank) {
                Upper_.insert(Lower_.extract(std::prev(Lower_.end())));
            }
            while (std::ssize(Lower_) < rank) {
                Lower_.insert(Upper_.extract(Upper_.begin()));
            }
            // Each base event watermark is at most its owner's witness, so the common
            // late-data floor can be capped once at the minimum witness of the source.
            floor = std::min(GetLateDataCutoff(*Upper_.begin(), *generator).LowerBound, *Witnesses_.begin());
        }
        for (const auto& [streamId, values] : Events_) {
            auto event = *values.begin();
            if (IsAffectedBySourceWatermarkRules(Spec_, Source_, streamId)) {
                event = std::max(event, floor);
            }
            auto& target = GetOrCrash(snapshot->Streams, streamId).MinEventTimestamp;
            target = CappedTimestamp(target, event);
        }
    }

private:
    const TComputationSpecPtr Spec_;
    const TStreamId Source_;
    // The archive index owns these jobs for the lifetime of the layout.
    std::vector<TIndexedJob*> Jobs_;
    std::vector<TSourceWatermarkPartition> Health_;
    bool HealthChanged_ = false;
    std::multiset<TSystemTimestamp> Lower_;
    std::multiset<TSystemTimestamp> Upper_;
    std::multiset<TSystemTimestamp> Witnesses_;
    THashMap<TStreamId, std::multiset<TSystemTimestamp>> Events_;

    void Update(const TIndexedJob& current, bool add)
    {
        const auto physical = PhysicalTime(current.Point->CommitTimestamp);
        const auto healthFloor = std::min(current.Floor, current.Witness);
        auto watermark = InfinitySystemTimestamp;
        for (const auto& [streamId, bounds] : current.Point->Bounds) {
            auto event = CappedTimestamp(bounds.MinEventTimestamp, physical);
            if (IsAffectedBySourceWatermarkRules(Spec_, Source_, streamId)) {
                watermark = std::min(watermark, event);
                event = std::max(event, healthFloor);
            }
            UpdateTimestamp(&Events_[streamId], event, add);
        }
        if (!Spec_->WatermarkStrategy->WatermarkGenerator->LateDataPartitions) {
            return;
        }
        watermark = std::max(watermark, current.Floor);
        auto& ranks = !Lower_.empty() && watermark <= *Lower_.rbegin() ? Lower_ : Upper_;
        UpdateTimestamp(&ranks, watermark, add);
        UpdateTimestamp(&Witnesses_, std::max(Health_[current.SourceIndex].LateDataLimit, healthFloor), add);
    }
};

template <class C, class TProjection>
auto After(C& items, TTimestamp limit, TProjection projection)
{
    return std::ranges::upper_bound(items, limit, {}, projection);
}

template <class C>
const typename C::value_type* At(const C& entries, TTimestamp time)
{
    auto it = After(entries, time, &C::value_type::Time);
    return it == entries.begin() ? nullptr : &*std::prev(it);
}

template <class C, class TProjection>
void TrimBefore(C* entries, TTimestamp time, TProjection projection)
{
    auto it = After(*entries, time, projection);
    if (it != entries->begin()) {
        entries->erase(entries->begin(), std::prev(it));
    }
}

class TAggregateArchive
{
public:
    void Rollback()
    {
        if (PreparedPoints_.empty()) {
            return;
        }
        const auto first = PreparedPoints_.front().Time;
        EraseNodesIf(Streams_, [&] (auto& entry) {
            auto& changes = entry.second;
            while (!changes.empty() && changes.back().Time >= first) {
                changes.pop_back();
            }
            return changes.empty();
        });
        PreparedPoints_.clear();
    }

    void StartPoint(TTimestamp time, TAggregateMetadata metadata)
    {
        FinishPoint();
        auto& current = PreparedPoints_.emplace_back();
        current.Time = time;
        current.Metadata = metadata;
        HasStreamChanges_ = false;
        const auto* previous = PreviousPoint();

        YT_VERIFY(!previous || time > previous->Time);

        current.BreaksWitness = previous &&
            (metadata.Epoch < 0 || !metadata.HasSameCoverage(previous->Metadata) ||
                metadata.PhysicalCap < previous->Metadata.PhysicalCap);
    }

    void SetStream(const TStreamId& streamId, std::optional<TStreamInflightBounds> bounds)
    {
        YT_VERIFY(!PreparedPoints_.empty());

        auto& current = PreparedPoints_.back();
        auto& changes = Streams_[streamId];
        if (changes.empty() ? !bounds : changes.back().Value == bounds) {
            return;
        }
        if (!changes.empty() && changes.back().Value) {
            const auto& previous = *changes.back().Value;
            const auto* previousPoint = PreviousPoint();
            const auto previousEvent = previousPoint
                ? CappedTimestamp(previous.MinEventTimestamp, previousPoint->Metadata.PhysicalCap)
                : ZeroSystemTimestamp;
            if (!bounds || (previous.Empty && !bounds->Empty) || (previous.Suspended && !bounds->Suspended) ||
                CappedTimestamp(bounds->MinEventTimestamp, current.Metadata.PhysicalCap) < previousEvent)
            {
                current.BreaksWitness = true;
            }
        }
        HasStreamChanges_ = true;

        YT_VERIFY(changes.empty() || changes.back().Time < current.Time);

        changes.push_back({current.Time, std::move(bounds)});
    }

    void AddSnapshot(TTimestamp time, const TSnapshot& snapshot)
    {
        StartPoint(time, snapshot);
        // Missing streams must not inherit bounds from the preceding complete snapshot.
        for (const auto& [streamId, _] : Streams_) {
            if (!snapshot.Streams.contains(streamId)) {
                SetStream(streamId, std::nullopt);
            }
        }
        for (const auto& [streamId, aggregate] : snapshot.Streams) {
            SetStream(streamId, aggregate);
        }
    }

    void AddCuts(std::vector<TTimestamp>* times, TTimestamp lo, TTimestamp hi) const
    {
        auto it = After(Points_, lo, &TPoint::Time);
        if (it != Points_.begin()) {
            --it;
        }
        for (; it != Points_.end() && it->Time <= hi; ++it) {
            if (it->Time > lo) {
                times->push_back(it->Time);
            }
            if (it->ValidBefore > lo && it->ValidBefore <= hi) {
                times->push_back(it->ValidBefore);
            }
        }
    }

    TSnapshot Collect(TTimestamp time) const
    {
        const auto* point = At(Points_, time);
        if (!point || point->Metadata.Epoch < 0 || time >= point->ValidBefore) {
            return {};
        }
        TSnapshot result{point->Metadata};
        for (const auto& [streamId, changes] : Streams_) {
            const auto* change = At(changes, point->Time);
            if (change && change->Value) {
                result.Streams.emplace(streamId, *change->Value);
            }
        }
        return result;
    }

    void Commit(TTimestamp retainedFrom)
    {
        FinishPoint();
        for (const auto& point : PreparedPoints_) {
            if (!Points_.empty() && point.BreaksWitness) {
                Points_.back().ValidBefore = std::min(Points_.back().ValidBefore, point.Time);
            }
            Points_.push_back(point);
            constexpr int PointsPerLevel = 100;
            for (auto newest = std::ssize(Points_) - 1; newest >= PointsPerLevel; newest -= PointsPerLevel) {
                const auto oldest = newest - PointsPerLevel;
                if (Points_[oldest].Level != Points_[newest].Level) {
                    break;
                }
                auto& first = Points_[oldest];
                const auto& second = Points_[oldest + 1];
                if (first.Metadata.ParentUpper != NullTimestamp || second.Metadata.ParentUpper != NullTimestamp) {
                    first.Metadata.ParentUpper = std::max({first.Metadata.ParentLimit, first.Metadata.ParentUpper, second.Metadata.ParentLimit, second.Metadata.ParentUpper});
                    first.Metadata.ParentLimit = std::min(first.Metadata.ParentLimit, second.Metadata.ParentLimit);
                }
                if (second.Metadata.Epoch < 0 || !first.Metadata.HasSameCoverage(second.Metadata)) {
                    first.ValidBefore = std::min(first.ValidBefore, second.Time);
                } else {
                    first.Metadata.Epoch = std::min(first.Metadata.Epoch, second.Metadata.Epoch);
                }
                first.ValidBefore = std::min(first.ValidBefore, second.ValidBefore);
                ++first.Level;
                Points_.erase(Points_.begin() + oldest + 1);
                ++DiscardedPoints_;
            }
        }
        PreparedPoints_.clear();
        const auto oldSize = std::ssize(Points_);
        TrimBefore(&Points_, retainedFrom, &TPoint::Time);
        DiscardedPoints_ += oldSize - std::ssize(Points_);
        // Between sweeps each stream retains at most twice the witness count plus one.
        if (DiscardedPoints_ > 0 && DiscardedPoints_ >= std::ssize(Points_)) {
            PruneStreams();
            DiscardedPoints_ = 0;
        }
    }

    i64 GetPointCount() const
    {
        return std::ssize(Points_);
    }

private:
    struct TPoint
    {
        TTimestamp Time = NullTimestamp;
        TAggregateMetadata Metadata;
        int Level = 0;
        TTimestamp ValidBefore = MaxTimestamp;
        bool BreaksWitness = false;
    };

    using TStreamHistory = std::deque<TTimedValue<std::optional<TStreamInflightBounds>>>;

    std::deque<TPoint> Points_;
    // Collect reads stream changes only up to the selected committed point.
    THashMap<TStreamId, TStreamHistory> Streams_;
    i64 DiscardedPoints_ = 0;

    std::vector<TPoint> PreparedPoints_;
    bool HasStreamChanges_ = false;

    const TPoint* PreviousPoint() const
    {
        if (PreparedPoints_.size() > 1) {
            return &PreparedPoints_[PreparedPoints_.size() - 2];
        }
        return Points_.empty() ? nullptr : &Points_.back();
    }

    void FinishPoint()
    {
        if (PreparedPoints_.empty()) {
            return;
        }
        const auto& current = PreparedPoints_.back();
        const auto* previous = PreviousPoint();
        // A missing prefix must not displace the first usable witness during compaction.
        if (!previous && current.Metadata.Epoch < 0) {
            PreparedPoints_.pop_back();
            return;
        }
        if (previous && !HasStreamChanges_ && previous->ValidBefore == MaxTimestamp &&
            previous->Metadata.Epoch == current.Metadata.Epoch &&
            previous->Metadata.HasSameCoverage(current.Metadata) &&
            previous->Metadata.ParentLimit == current.Metadata.ParentLimit &&
            std::max(previous->Metadata.ParentLimit, previous->Metadata.ParentUpper) ==
                std::max(current.Metadata.ParentLimit, current.Metadata.ParentUpper) &&
            previous->Metadata.PhysicalCap == current.Metadata.PhysicalCap)
        {
            PreparedPoints_.pop_back();
        }
    }

    void PruneStreams()
    {
        for (auto& [_, changes] : Streams_) {
            auto out = changes.begin();
            for (auto it = changes.begin(); it != changes.end(); ++it) {
                const auto next = std::next(it);
                const auto witness = std::ranges::lower_bound(Points_, it->Time, {}, &TPoint::Time);
                // Keep the latest value for the next incremental update even without a witness.
                if (next == changes.end() || (witness != Points_.end() && witness->Time < next->Time)) {
                    if (out != it) {
                        *out = std::move(*it);
                    }
                    ++out;
                }
            }
            changes.erase(out, changes.end());
        }
    }
};

// Index at the last archived cut of an unchanged layout.
class TArchiveIndex
{
public:
    TArchiveIndex(const TMembership& members, const TComputationSpecPtr& spec)
        : MembershipTime_(members.Time)
        , Epoch_(members.Epoch)
    {
        Jobs_.reserve(members.Owners.size());
        const bool usePolicy = members.UsesSourceRules(spec);
        for (const auto& owner : members.Owners) {
            auto& job = Jobs_[owner.Job];
            if (usePolicy) {
                const auto& source = owner.Origin->StreamId;
                auto& index = Sources_.try_emplace(source, spec, source).first->second;
                index.AddOwner(owner, &job);
            }
            Pending_.insert(owner.Job);
        }
    }

    TArchiveIndex(const TArchiveIndex&) = delete;
    TArchiveIndex& operator=(const TArchiveIndex&) = delete;

    TTimestamp GetMembershipTime() const
    {
        return MembershipTime_;
    }

    void MarkPending(TJobId job)
    {
        if (Jobs_.contains(job)) {
            Pending_.insert(job);
        }
    }

    template <class TJobs>
    void Update(
        TTimestamp begin,
        TTimestamp end,
        const TJobs& jobs,
        const std::deque<TFutureBounds>& futureBounds,
        TAggregateArchive* archive)
    {
        struct TChange
        {
            TTimestamp Time;
            TIndexedJob* Job = nullptr;
            TInflightPointPtr Point;
            const TEventObservation* Event = nullptr;
        };

        std::vector<TChange> changes;
        EraseNodesIf(Pending_, [&] (TJobId jobId) {
            const auto* history = jobs.FindPtr(jobId);
            if (!history) {
                return true;
            }
            auto& job = GetOrCrash(Jobs_, jobId);
            auto point = After(history->Points, begin, &TInflightPoint::CommitTimestamp);
            auto event = After(history->Events, begin, &TEventObservation::Time);
            auto select = [&] (TTimestamp time) {
                if (point != history->Points.begin()) {
                    const auto& selected = *std::prev(point);
                    if (job.Source || selected != job.Point) {
                        changes.push_back({time, &job, selected, event == history->Events.begin() ? nullptr : &*std::prev(event)});
                    }
                }
            };
            // Include late arrivals below the archive barrier in the next open cut.
            select(begin);
            while (true) {
                const auto commitTime = point == history->Points.end() ? MaxTimestamp : (*point)->CommitTimestamp;
                const auto eventTime = event == history->Events.end() || !job.Source ? MaxTimestamp : event->Time;
                const auto time = std::min(commitTime, eventTime);
                if (time >= end) {
                    return time == MaxTimestamp;
                }
                if (commitTime == time) {
                    ++point;
                }
                if (eventTime == time) {
                    ++event;
                }
                select(time);
            }
        });
        std::ranges::sort(changes, {}, &TChange::Time);
        auto next = changes.begin();
        auto future = After(futureBounds, begin, &TFutureBounds::Time);
        THashSet<TStreamId> dirty;
        for (auto time = begin; time < end;) {
            if (future != futureBounds.end() && future->Time == time) {
                ++future;
            }
            for (; next != changes.end() && next->Time == time; ++next) {
                auto* job = next->Job;
                if (job->Point != next->Point) {
                    UpdateBounds(*job, *next->Point, &dirty);
                }
                if (job->Source) {
                    job->Source->Select(job, std::move(next->Point), next->Event);
                } else {
                    job->Point = std::move(next->Point);
                }
            }
            Write(time, *std::prev(future), dirty, archive);
            dirty.clear();
            time = std::min(
                next == changes.end() ? end : next->Time,
                future == futureBounds.end() ? end : future->Time);
        }
    }

private:
    const TTimestamp MembershipTime_;
    const i64 Epoch_;
    THashMap<TJobId, TIndexedJob> Jobs_;
    THashSet<TJobId> Pending_;
    THashMap<TStreamId, TSourceWatermarkIndex> Sources_;
    THashMap<TStreamId, TStreamBoundsIndex> Streams_;
    std::multiset<TTimestamp> CommitTimes_;
    std::multiset<i64> OlderEpochs_;
    std::optional<TTimestamp> LastFutureTime_;

    void UpdateBounds(const TIndexedJob& job, const TInflightPoint& point, THashSet<TStreamId>* dirty)
    {
        if (job.Point) {
            CommitTimes_.erase(CommitTimes_.find(job.Point->CommitTimestamp));
            if (job.Point->Epoch < Epoch_) {
                OlderEpochs_.erase(OlderEpochs_.find(job.Point->Epoch));
            }
        }
        CommitTimes_.insert(point.CommitTimestamp);
        if (point.Epoch < Epoch_) {
            OlderEpochs_.insert(point.Epoch);
        }
        for (const auto& [streamId, bounds] : point.Bounds) {
            const auto* old = job.Point ? MapFindPtr(job.Point->Bounds, streamId) : nullptr;
            if (old && *old == bounds) {
                continue;
            }
            auto& stream = Streams_[streamId];
            if (old) {
                stream.Update(*old, /*add*/ false, /*trackEvent*/ !job.Source);
            }
            stream.Update(bounds, /*add*/ true, /*trackEvent*/ !job.Source);
            dirty->insert(streamId);
        }
    }

    void Write(TTimestamp time, const TFutureBounds& future, const THashSet<TStreamId>& dirty, TAggregateArchive* archive)
    {
        if (CommitTimes_.size() != Jobs_.size()) {
            archive->StartPoint(time, {});
            return;
        }
        const auto parent = *CommitTimes_.begin();
        const auto physical = PhysicalTime(parent);
        const TAggregateMetadata metadata{
            .Epoch = OlderEpochs_.empty() ? Epoch_ : *OlderEpochs_.begin(),
            .LatestCommit = *CommitTimes_.rbegin(),
            .ParentLimit = parent,
            .MembershipTime = MembershipTime_,
            .CoverageSince = std::max(MembershipTime_, future.Time),
            .PhysicalCap = Sources_.empty() ? physical : InfinitySystemTimestamp,
        };
        if (!Sources_.empty() || LastFutureTime_ != future.Time) {
            // A change in source health can affect every output of its source.
            TSnapshot snapshot{metadata};
            for (const auto& [streamId, index] : Streams_) {
                auto aggregate = index.Get();
                if (!Sources_.empty()) {
                    auto& system = aggregate.MinSystemTimestamp;
                    system = CappedTimestamp(system, physical);
                }
                snapshot.Streams.emplace(streamId, std::move(aggregate));
            }
            for (auto& [_, source] : Sources_) {
                source.MergeEventsInto(&snapshot);
            }
            MergeBounds(&snapshot.Streams, future.Value);
            archive->AddSnapshot(time, snapshot);
            LastFutureTime_ = future.Time;
            return;
        }
        archive->StartPoint(time, metadata);
        for (const auto& streamId : dirty) {
            auto aggregate = GetOrCrash(Streams_, streamId).Get();
            if (const auto* bounds = future.Value.FindPtr(streamId)) {
                MergeInflightBounds(&aggregate, *bounds);
            }
            archive->SetStream(streamId, std::move(aggregate));
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

TStreamInflightBounds MakeCompletedInflightBounds()
{
    TStreamInflightBounds bounds;
    bounds.Empty = true;
    bounds.Suspended = true;
    return bounds;
}

EStreamState TWindowProgressTracker::TStream::ResolveState(EStreamState parentState, const TStreamInflightBounds& bounds) const
{
    // An empty source must still acknowledge suspension.
    if (IsSource && !bounds.Suspended) {
        return EStreamState::Active;
    }
    if (bounds.Empty && parentState == EStreamState::Completed) {
        return EStreamState::Completed;
    }
    if (bounds.Suspended || (bounds.Empty && parentState >= EStreamState::Drained)) {
        return EStreamState::Drained;
    }
    return EStreamState::Active;
}

void AppendPendingInflightPoints(
    TPendingInflightPoints* pending,
    const std::vector<TInflightPointPtr>& history)
{
    for (const auto& point : history) {
        if (!point || point->CommitTimestamp == NullTimestamp ||
            (!pending->empty() && point->CommitTimestamp <= pending->back().Point->CommitTimestamp))
        {
            continue;
        }
        AppendInflightSample(pending, point, /*thin*/ true);
    }
}

////////////////////////////////////////////////////////////////////////////////

struct TWindowProgressTracker::TComputationHistory
{
    struct TJobHistory
    {
        std::deque<TInflightPointPtr> Points;
        std::vector<TEventObservation> Events;
        // The last committed layout snapshot that names this job.
        std::optional<TTimestamp> LastMembershipTime;
    };

    std::deque<TMembership> Membership;
    std::deque<TFutureBounds> Future;
    THashMap<TJobId, TJobHistory> Jobs;
    TTimestamp RetainedFrom = NullTimestamp;
    THashSet<TStreamId> StreamIds;
    TTimestamp AggregateBarrierTimestamp = NullTimestamp;
    TTimestamp PreparedBarrier = NullTimestamp;
    std::vector<TTimestamp> AcceptedTimes;
    i64 PartitionCount = 0;
    TAggregateArchive Archive;
    std::optional<TArchiveIndex> Index;

    // Process may be retried before persistence. Keep the points and replace the staged observations.
    bool AddedMembership = false;
    bool AddedFuture = false;
    std::vector<TJobId> AddedEvents;
    TTimestamp KeepFrom = MaxTimestamp;

    void Begin(TTimestamp observedAt)
    {
        if (AddedMembership) {
            Membership.pop_back();
            AddedMembership = false;
        }
        if (AddedFuture) {
            Future.pop_back();
            AddedFuture = false;
        }
        for (const auto& job : AddedEvents) {
            GetOrCrash(Jobs, job).Events.pop_back();
        }
        AddedEvents.clear();
        Archive.Rollback();
        if (PreparedBarrier != AggregateBarrierTimestamp) {
            // A retry replaces staged observations. Replay the index from the last committed cut.
            Index.reset();
        }
        PreparedBarrier = AggregateBarrierTimestamp;
        KeepFrom = observedAt;
    }

    void Observe(
        const TComputationSpecPtr& spec,
        const TComputationProgressObservation* observation,
        const std::vector<TPartitionPtr>& partitions,
        TTimestamp observedAt,
        i64 epoch)
    {
        if (!observation && Membership.empty()) {
            // Before the first layout confirmation, keep collecting points. A range owner can
            // subsequently identify its earlier commits in this same immutable layout epoch.
            return;
        }
        const auto& generator = spec->WatermarkStrategy->WatermarkGenerator;
        TMembership members;
        members.Time = observedAt;
        members.Epoch = observation ? epoch : -1;
        for (const auto& partition : partitions) {
            if (partition->State == EPartitionState::Completed) {
                members.HasCompletedPartition = true;
                continue;
            }
            auto& owner = members.Owners.emplace_back();
            owner.Id = partition->PartitionId;
            owner.Job = partition->CurrentJobId.value_or(TJobId());
            if (observation && partition->SourceKey) {
                if (const auto* origin = observation->Groups.FindPtr(*partition->SourceKey)) {
                    owner.Origin = *origin;
                }
            }
            if (!owner.Job || !owner.Origin) {
                continue;
            }
            const auto* report = observation->JobReports.FindPtr(owner.Job);
            if (!report || !*report || (*report)->epoch() != epoch) {
                continue;
            }
            const auto point = GetLatestInflightPoint(**report);
            TEventObservation event{
                .Time = observedAt,
                .CommitTimestamp = point ? TTimestamp(point->commit_timestamp()) : NullTimestamp,
                .Unavailable = generator && generator->UnavailablePartitionGroups
                    ? FindGroupUnavailableTimestamp(observation->UnavailableGroups, owner.Origin->StreamId, owner.Origin->Group)
                    : std::nullopt,
            };
            const auto& streams = (*report)->stream_reports();
            if (const auto* stream = FindJobStream(streams, owner.Origin->StreamId.Underlying())) {
                event.PartitionUnavailable = YT_APPLY_PROTO_OPTIONAL(stream->inflight_metrics(), unavailable_timestamp, TSystemTimestamp);
                event.Unavailable = std::max(event.Unavailable, event.PartitionUnavailable);
            }
            auto& history = Jobs[owner.Job].Events;
            if (!history.empty() && history.back().HasSamePartitionReport(event)) {
                if (history.back().Unavailable == event.Unavailable) {
                    continue;
                }

                // Discovery can advance the group floor without refreshing the late-data witness.
                event.PartitionWitness = history.back().PartitionWitness;
            }

            history.push_back(event);
            AddedEvents.push_back(owner.Job);
            if (Index) {
                Index->MarkPending(owner.Job);
            }
        }

        std::ranges::sort(members.Owners, {}, &TOwner::Id);
        // Range jobs identify their partition throughout the first immutable layout epoch.
        // Dynamic source keys and partition completion only become known at their observation.
        if (Membership.empty() && spec->SourceStreams.empty() && !members.HasCompletedPartition) {
            members.Time = NullTimestamp;
        }
        const auto time = members.Time;
        if (Membership.empty() || !Membership.back().SameAs(members)) {
            Membership.push_back(std::move(members));
            AddedMembership = true;
        }
        if (observation && (Future.empty() || Future.back().Value != observation->FutureBounds)) {
            Future.push_back({time, observation->FutureBounds});
            AddedFuture = true;
        }
    }

    TSnapshot Collect(
        TTimestamp time,
        const TComputationSpecPtr& spec,
        const TComputationProgressObservation* observation = nullptr,
        TSourceWatermarkPolicyResult* currentPolicy = nullptr) const
    {
        if (time < RetainedFrom) {
            return {};
        }
        if (!observation && time < AggregateBarrierTimestamp) {
            return Archive.Collect(time);
        }
        const auto* members = At(Membership, time);
        const auto* future = At(Future, time);
        if (!members || members->Epoch < 0 || !future ||
            (members->Owners.empty() && !members->HasCompletedPartition && future->Value.empty()))
        {
            return {};
        }

        std::vector<TTimedValue<const TInflightPoint*>> selected;
        std::vector<TSourceWatermarkPartition> policyPartitions;
        const bool useSourceRules = members->UsesSourceRules(spec);
        if (useSourceRules) {
            selected.reserve(members->Owners.size());
            policyPartitions.reserve(members->Owners.size());
        }
        TSnapshot result;
        result.Epoch = members->Epoch;
        result.MembershipTime = members->Time;
        result.CoverageSince = std::max(members->Time, future->Time);
        result.MatchesCurrentReports = observation != nullptr;
        for (const auto& owner : members->Owners) {
            const auto* job = owner.Job ? Jobs.FindPtr(owner.Job) : nullptr;
            if (!job) {
                return {};
            }
            auto next = After(job->Points, time, &TInflightPoint::CommitTimestamp);
            if (next == job->Points.begin()) {
                return {};
            }
            const auto& point = *std::prev(next);
            if (result.MatchesCurrentReports) {
                const auto* report = observation->JobReports.FindPtr(owner.Job);
                const auto latest = report && *report ? GetLatestInflightPoint(**report) : nullptr;
                result.MatchesCurrentReports = latest && (*report)->epoch() == point->Epoch &&
                    latest->commit_timestamp() == point->CommitTimestamp.Underlying();
            }
            result.Epoch = std::min(result.Epoch, point->Epoch);
            result.LatestCommit = std::max(result.LatestCommit, point->CommitTimestamp);
            result.ParentLimit = std::min(result.ParentLimit, point->CommitTimestamp);
            if (useSourceRules) {
                const auto event = GetSourceObservation(*point, At(job->Events, time));
                selected.push_back({event.Time, point.Get()});
                const auto physical = PhysicalTime(point->CommitTimestamp);
                auto eventBound = InfinitySystemTimestamp;
                for (const auto& [streamId, bounds] : point->Bounds) {
                    if (IsAffectedBySourceWatermarkRules(spec, owner.Origin->StreamId, streamId)) {
                        eventBound = std::min(eventBound, CappedTimestamp(bounds.MinEventTimestamp, physical));
                    }
                }
                policyPartitions.push_back({
                    .PartitionId = owner.Id,
                    .Origin = *owner.Origin,
                    .EventWatermark = eventBound,
                    .IdleTimestamp = point->IdleTimestamp,
                    .UnavailableTimestamp = event.Unavailable,
                    .LateDataLimit = event.PartitionWitness,
                });
            } else {
                MergeBounds(&result.Streams, point->Bounds);
            }
        }

        TSourceWatermarkPolicyResult policy;
        if (!policyPartitions.empty()) {
            policy = ComputeSourceWatermarkPolicy(std::move(policyPartitions), spec->WatermarkStrategy->WatermarkGenerator);
        }
        if (!useSourceRules && !members->Owners.empty()) {
            result.PhysicalCap = PhysicalTime(result.ParentLimit);
        }
        for (int index = 0; index < std::ssize(selected); ++index) {
            const auto& [witnessTime, point] = selected[index];
            const auto& owner = members->Owners[index];
            const auto floor = GetOrDefault(policy.AdvancedEventWatermarks, owner.Id, ZeroSystemTimestamp);
            const auto witness = PhysicalTime(witnessTime);
            const auto physical = PhysicalTime(point->CommitTimestamp);
            for (const auto& [streamId, bounds] : point->Bounds) {
                auto adjusted = bounds;
                adjusted.MinSystemTimestamp = CappedTimestamp(bounds.MinSystemTimestamp, physical);
                auto event = CappedTimestamp(bounds.MinEventTimestamp, physical);
                if (floor != ZeroSystemTimestamp && IsAffectedBySourceWatermarkRules(spec, owner.Origin->StreamId, streamId)) {
                    event = std::max(event, std::min(floor, witness));
                }
                adjusted.MinEventTimestamp = event;
                MergeBounds(&result.Streams, streamId, adjusted);
            }
        }
        // Future partitions have no commit of their own.
        MergeBounds(&result.Streams, future->Value);
        if (members->Owners.empty() && members->HasCompletedPartition) {
            const auto completed = MakeCompletedInflightBounds();
            for (const auto& stream : StreamIds) {
                result.Streams.try_emplace(stream, completed);
            }
        }
        if (currentPolicy) {
            *currentPolicy = std::move(policy);
        }
        return result;
    }

    std::vector<TTimestamp> QueryCuts(TTimestamp lo, TTimestamp hi) const
    {
        std::vector<TTimestamp> times{lo};
        if (lo == hi) {
            return times;
        }
        if (lo < AggregateBarrierTimestamp) {
            Archive.AddCuts(&times, lo, std::min(hi, AggregateBarrierTimestamp));
        }
        auto boundary = [&] (TTimestamp time) {
            if (lo < time && time <= hi) {
                times.push_back(time);
            }
        };
        boundary(RetainedFrom);
        boundary(AggregateBarrierTimestamp);
        if (hi >= AggregateBarrierTimestamp) {
            auto append = [&] (const auto& entries, auto projection) {
                for (auto it = After(entries, std::max(lo, AggregateBarrierTimestamp), projection); it != entries.end(); ++it) {
                    const auto time = std::invoke(projection, *it);
                    if (time > hi) {
                        break;
                    }
                    times.push_back(time);
                }
            };
            append(Membership, &TMembership::Time);
            append(Future, &TFutureBounds::Time);
            for (const auto& [_, job] : Jobs) {
                append(job.Points, &TInflightPoint::CommitTimestamp);
                append(job.Events, &TEventObservation::Time);
            }
        }
        std::ranges::sort(times);
        times.erase(std::unique(times.begin(), times.end()), times.end());
        return times;
    }

    bool TryPrepareStableAggregates(TTimestamp begin, TTimestamp end, const TComputationSpecPtr& spec)
    {
        const auto nextLayout = After(Membership, begin, &TMembership::Time);
        const auto nextFuture = After(Future, begin, &TFutureBounds::Time);
        if (nextLayout == Membership.begin() || nextFuture == Future.begin() ||
            (nextLayout != Membership.end() && nextLayout->Time < end))
        {
            Index.reset();
            return false;
        }
        const auto& members = *std::prev(nextLayout);
        if (members.Epoch < 0 || members.Owners.empty()) {
            Index.reset();
            return false;
        }

        const auto& generator = spec->WatermarkStrategy->WatermarkGenerator;
        const bool sourceRules = !spec->SourceStreams.empty() && generator && HasSourceWatermarkRules(generator);
        if (sourceRules || (nextFuture != Future.end() && nextFuture->Time < end)) {
            if (!Index || Index->GetMembershipTime() != members.Time) {
                Index.emplace(members, spec);
            }
            Index->Update(begin, end, Jobs, Future, &Archive);
        } else {
            Index.reset();
            PrepareDenseBuckets(begin, end, members, *std::prev(nextFuture));
        }
        return true;
    }

    void PrepareDenseBuckets(
        TTimestamp begin,
        TTimestamp end,
        const TMembership& members,
        const TFutureBounds& futureBounds)
    {
        using TOwnerPoints = std::ranges::subrange<std::deque<TInflightPointPtr>::const_iterator>;
        std::vector<TOwnerPoints> owners;
        owners.reserve(members.Owners.size());
        auto complete = begin;
        for (const auto& owner : members.Owners) {
            const auto* job = Jobs.FindPtr(owner.Job);
            if (!job || job->Points.empty() || job->Points.front()->CommitTimestamp >= end) {
                Archive.StartPoint(begin, {});
                return;
            }
            complete = std::max(complete, job->Points.front()->CommitTimestamp);
            auto first = After(job->Points, begin, &TInflightPoint::CommitTimestamp);
            if (first != job->Points.begin()) {
                --first;
            }
            owners.push_back({first, job->Points.end()});
        }

        // Only the last timestamp of each stride and the overall maximum are needed.
        const i64 stride = std::max<i64>(1, (PartitionCount + 1) / 2);
        std::vector<TTimestamp> merges;
        auto addRank = [&] (TTimestamp time) {
            time = std::max(time, AggregateBarrierTimestamp);
            if (complete <= time && time < end && (merges.empty() || time != merges.back())) {
                merges.push_back(time);
            }
        };
        auto selectRanks = [&] (auto& self, i64 first, i64 last, i64 rankLo, i64 rankHi) -> void {
            if (rankLo == rankHi) {
                return;
            }
            const auto mid = rankLo + (rankHi - rankLo) / 2;
            const i64 pivot = (mid + 1) * stride - 1;
            auto at = AcceptedTimes.begin() + pivot;
            std::nth_element(AcceptedTimes.begin() + first, at, AcceptedTimes.begin() + last);
            self(self, first, pivot, rankLo, mid);
            addRank(*at);
            self(self, pivot + 1, last, mid + 1, rankHi);
        };
        selectRanks(selectRanks, 0, std::ssize(AcceptedTimes), 0, std::ssize(AcceptedTimes) / stride);
        if (std::ssize(AcceptedTimes) % stride != 0) {
            addRank(*std::max_element(AcceptedTimes.end() - std::ssize(AcceptedTimes) % stride, AcceptedTimes.end()));
        }

        // Keep the first real transition after each selected rank as a separate cut.
        std::vector<TTimestamp> successors(merges.size(), end);
        for (const auto& owner : owners) {
            auto it = owner.begin();
            for (i64 mergeIndex = 0; mergeIndex < std::ssize(merges); ++mergeIndex) {
                while (it != owner.end() && (*it)->CommitTimestamp <= merges[mergeIndex]) {
                    ++it;
                }
                if (it == owner.end()) {
                    break;
                }
                successors[mergeIndex] = std::min(successors[mergeIndex], (*it)->CommitTimestamp);
            }
        }
        std::vector<TTimestamp> cuts{complete};
        std::merge(merges.begin(), merges.end(), successors.begin(), successors.end(), std::back_inserter(cuts));
        cuts.erase(std::unique(cuts.begin(), cuts.end()), cuts.end());
        if (cuts.back() == end) {
            cuts.pop_back();
        }

        auto snapshots = CollectDenseSnapshots(owners, cuts, end, members.Epoch);
        if (begin < complete) {
            Archive.StartPoint(begin, {});
        }
        for (i64 cutIndex = 0; cutIndex < std::ssize(snapshots); ++cutIndex) {
            auto& snapshot = snapshots[cutIndex];
            snapshot.MembershipTime = members.Time;
            snapshot.CoverageSince = std::max(members.Time, futureBounds.Time);
            snapshot.PhysicalCap = PhysicalTime(snapshot.ParentLimit);
            MergeBounds(&snapshot.Streams, futureBounds.Value);
            Archive.AddSnapshot(cuts[cutIndex], snapshot);
        }
    }

    void PrepareAggregates(const TComputationSpecPtr& spec, TTimestamp now, const TSnapshot& current)
    {
        constexpr ui64 RawHistorySeconds = 30;
        const auto seconds = UnixTimeFromTimestamp(now);
        const auto ageLimit = TimestampFromUnixTime(seconds - std::min(seconds, RawHistorySeconds));
        const auto last = current.Epoch >= 0 && current.ParentLimit != MaxTimestamp ? current.ParentLimit : NullTimestamp;
        PreparedBarrier = std::max({AggregateBarrierTimestamp, ageLimit, last});
        if (!AcceptedTimes.empty()) {
            const auto newest = std::min(now, *std::max_element(AcceptedTimes.begin(), AcceptedTimes.end()));
            const auto openCut = std::max(AggregateBarrierTimestamp, newest);
            if (openCut <= now && openCut < MaxTimestamp) {
                PreparedBarrier = std::max(PreparedBarrier, TTimestamp(openCut.Underlying() + 1));
            }
        }
        const auto begin = std::max(AggregateBarrierTimestamp, std::min(KeepFrom, PreparedBarrier));
        if (begin >= PreparedBarrier) {
            return;
        }

        // The current selection also covers the entire retained interval.
        if (spec->SourceStreams.empty() && current.Epoch >= 0 && current.LatestCommit != NullTimestamp &&
            current.LatestCommit <= begin && current.CoverageSince <= begin)
        {
            Archive.AddSnapshot(begin, current);
            Index.reset();
            return;
        }

        if (TryPrepareStableAggregates(begin, PreparedBarrier, spec)) {
            return;
        }

        for (auto time : QueryCuts(begin, TTimestamp(PreparedBarrier.Underlying() - 1))) {
            Archive.AddSnapshot(time, Collect(time, spec));
        }
    }

    i64 Commit()
    {
        if (AddedMembership) {
            for (const auto& owner : Membership.back().Owners) {
                if (owner.Job) {
                    Jobs[owner.Job].LastMembershipTime = Membership.back().Time;
                }
            }
        }
        AggregateBarrierTimestamp = PreparedBarrier;
        AcceptedTimes.clear();
        if (!Membership.empty()) {
            const auto keepFrom = std::min(KeepFrom, AggregateBarrierTimestamp);
            RetainedFrom = std::max(RetainedFrom, keepFrom);
            TrimBefore(&Membership, AggregateBarrierTimestamp, &TMembership::Time);
            TrimBefore(&Future, AggregateBarrierTimestamp, &TFutureBounds::Time);
            if (Index && Index->GetMembershipTime() != Membership.front().Time) {
                Index.reset();
            }
            EraseNodesIf(Jobs, [&] (const auto& entry) {
                const auto& lastMembership = entry.second.LastMembershipTime;
                return !lastMembership || *lastMembership < Membership.front().Time;
            });
        }
        Archive.Commit(RetainedFrom);
        i64 count = 0;
        // A query at the boundary still needs the last observation at or before it.
        for (auto& [_, job] : Jobs) {
            TrimBefore(&job.Points, AggregateBarrierTimestamp, &TInflightPoint::CommitTimestamp);
            TrimBefore(&job.Events, AggregateBarrierTimestamp, &TEventObservation::Time);
            count += std::ssize(job.Points);
        }
        AddedEvents.clear();
        AddedMembership = false;
        AddedFuture = false;
        return count;
    }
};

TWindowProgressTracker::TWindowProgressTracker(const TPipelineSpec& spec, const TExtendedPipelineSpec& extendedSpec)
    : Specs_(spec.Computations)
{
    THashMap<TStreamId, TComputationId> producers;
    for (const auto& [computationId, computation] : spec.Computations) {
        for (const auto& output : computation->OutputStreamIds) {
            producers.emplace(output, computationId);
        }
    }
    THashMap<TLocalStream, int> indices;
    auto addStream = [&] (auto& self, const TComputationId& computationId, const TStreamId& local) -> int {
        TLocalStream key{computationId, local};
        if (const auto* index = indices.FindPtr(key)) {
            return *index;
        }
        const auto& computation = GetOrCrash(spec.Computations, computationId);
        std::vector<int> parents;
        if (computation->InputStreamIds.contains(local)) {
            parents.push_back(self(self, GetOrCrash(producers, local), local));
        }
        for (const auto& parent : GetOrDefault(computation->StreamsDependency, local, {})) {
            if (parent == local && computation->AllowTimerSelfDependency && computation->TimerStreams.contains(local)) {
                continue;
            }
            parents.push_back(self(self, computationId, parent));
        }
        const int index = std::ssize(Streams_);
        Streams_.push_back({computationId, local, std::move(parents), computation->SourceStreams.contains(local)});
        indices.emplace(std::move(key), index);
        return index;
    };
    for (const auto& [computationId, computation] : extendedSpec.Computations) {
        for (const auto& local : computation->AllStreamIds) {
            addStream(addStream, computationId, local);
        }
    }
}

TWindowProgressTracker::~TWindowProgressTracker() = default;

TWindowProgressResult TWindowProgressTracker::Process(
    const TFlowState& state,
    const TJobInflightPoints& incoming,
    const THashMap<TComputationId, TComputationProgressObservation>& observations,
    TTimestamp observedAt)
{
    TWindowProgressResult result;
    result.InputSystemWatermark = state.CurrentTimestamp;
    const auto& execution = state.ExecutionSpec;
    const auto epoch = execution->GetEpoch();
    if (PreparedEpoch_ != epoch) {
        NewEpochHistories_.clear();
    }
    PreparedEpoch_ = epoch;
    auto& histories = epoch == Epoch_ ? Histories_ : NewEpochHistories_;

    THashMap<TComputationId, std::vector<TPartitionPtr>> partitions;
    for (const auto& [_, partition] : execution->Layout->Partitions) {
        if (partition->State != EPartitionState::Interrupted) {
            partitions[partition->ComputationId].push_back(partition);
        }
    }
    THashMap<TComputationId, TSnapshot> current;
    for (const auto& [computationId, spec] : Specs_) {
        auto& history = histories[computationId];
        if (!history) {
            history = std::make_unique<TComputationHistory>();
            history->StreamIds = GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, computationId)->AllStreamIds;
        }
        history->Begin(observedAt);
        history->PartitionCount = std::ssize(partitions[computationId]);
        for (const auto& partition : partitions[computationId]) {
            const auto* batch = partition->CurrentJobId ? incoming.FindPtr(*partition->CurrentJobId) : nullptr;
            if (!batch) {
                continue;
            }
            auto& points = history->Jobs[*partition->CurrentJobId].Points;
            for (const auto& [point, _] : *batch) {
                if (!point || point->CommitTimestamp == NullTimestamp ||
                    (!points.empty() && point->CommitTimestamp <= points.back()->CommitTimestamp))
                {
                    continue;
                }
                if (point->Epoch < 0 || point->Epoch > epoch) {
                    continue;
                }
                points.push_back(point);
                history->AcceptedTimes.push_back(point->CommitTimestamp);
                if (history->Index) {
                    history->Index->MarkPending(*partition->CurrentJobId);
                }
            }
        }
        const auto* observation = observations.FindPtr(computationId);
        history->Observe(spec, observation, partitions[computationId], observedAt, epoch);
        TSourceWatermarkPolicyResult policy;
        auto snapshot = history->Collect(observedAt, spec, observation, &policy);
        if (snapshot.Epoch == epoch && snapshot.MatchesCurrentReports && !spec->SourceStreams.empty() && spec->WatermarkStrategy->WatermarkGenerator) {
            result.SourcePolicies.emplace(computationId, std::move(policy));
        }
        current.emplace(computationId, std::move(snapshot));
    }

    struct TResolution
    {
        TSystemTimestamp Event;
        EStreamState State = EStreamState::Active;
        i64 Epoch = -1;
    };

    using TRange = std::pair<TTimestamp, TTimestamp>;
    THashMap<TComputationId, THashMap<TRange, std::vector<TTimestamp>>> cutCache;
    std::vector<THashMap<TRange, std::optional<TResolution>>> resolved(Streams_.size());
    THashMap<TComputationId, THashMap<TTimestamp, TSnapshot>> snapshots;
    auto snapshotAt = [&] (const TComputationId& computationId, TTimestamp limit) -> const TSnapshot& {
        if (limit == observedAt) {
            return GetOrCrash(current, computationId);
        }
        const auto& latest = GetOrCrash(current, computationId);
        const auto& history = *GetOrCrash(histories, computationId);
        if (GetOrCrash(Specs_, computationId)->SourceStreams.empty() &&
            latest.Epoch >= 0 && latest.LatestCommit != NullTimestamp &&
            limit >= latest.LatestCommit && limit >= latest.CoverageSince &&
            limit >= history.AggregateBarrierTimestamp && limit <= observedAt)
        {
            return latest;
        }
        auto& cache = snapshots[computationId];
        auto [it, inserted] = cache.try_emplace(limit);
        if (inserted) {
            it->second = GetOrCrash(histories, computationId)->Collect(limit, GetOrCrash(Specs_, computationId));
        }
        return it->second;
    };

    auto resolve = [&] (auto& self, int index, TTimestamp lo, TTimestamp hi) -> std::optional<TResolution> {
        const TRange key{lo, hi};
        auto& cache = resolved[index];
        if (const auto* result = cache.FindPtr(key)) {
            return *result;
        }
        const auto& stream = Streams_[index];
        const auto& computationId = stream.ComputationId;
        auto& history = *GetOrCrash(histories, computationId);
        auto evaluate = [&] (TTimestamp start, TTimestamp last) -> std::optional<TResolution> {
            const auto& snapshot = snapshotAt(computationId, start);
            const auto* bounds = snapshot.Streams.FindPtr(stream.StreamId);
            if (snapshot.Epoch < 0 || !bounds) {
                return std::nullopt;
            }
            history.KeepFrom = std::min(history.KeepFrom, start);
            const auto& latest = GetOrCrash(current, computationId);
            const auto event = CappedTimestamp(bounds->MinEventTimestamp, snapshot.PhysicalCap);
            TResolution result{
                .Event = snapshot.Epoch == epoch ? std::min(PhysicalTime(start), event) : ZeroSystemTimestamp,
                .Epoch = latest.Epoch >= 0 && snapshot.MembershipTime == latest.MembershipTime ? snapshot.Epoch : -1,
            };
            const auto lower = std::min(start, snapshot.ParentLimit);
            const auto upper = std::min(last, std::max(snapshot.ParentLimit, snapshot.ParentUpper));
            auto parentState = EStreamState::Completed;
            for (int parent : stream.Parents) {
                const bool local = Streams_[parent].ComputationId == computationId;
                const auto prior = self(self, parent, local ? start : lower, local ? last : upper);
                if (!prior) {
                    return std::nullopt;
                }
                result.Event = std::min(result.Event, prior->Event);
                parentState = std::min(parentState, prior->State);
                result.Epoch = std::min(result.Epoch, prior->Epoch);
            }
            result.State = stream.ResolveState(parentState, *bounds);
            return result;
        };
        if (lo == hi) {
            auto result = evaluate(lo, hi);
            cache.emplace(key, result);
            return result;
        }
        auto [it, inserted] = cutCache[computationId].try_emplace(key);
        if (inserted) {
            it->second = history.QueryCuts(lo, hi);
        }
        const auto& cuts = it->second;
        TResolution result{InfinitySystemTimestamp, EStreamState::Completed, std::numeric_limits<i64>::max()};
        for (int cutIndex = 0; cutIndex < std::ssize(cuts); ++cutIndex) {
            const auto last = cutIndex + 1 == std::ssize(cuts) ? hi : TTimestamp(cuts[cutIndex + 1].Underlying() - 1);
            const auto part = evaluate(cuts[cutIndex], last);
            if (!part) {
                cache.emplace(key, std::nullopt);
                return std::nullopt;
            }
            result.Event = std::min(result.Event, part->Event);
            result.Epoch = std::min(result.Epoch, part->Epoch);
            result.State = std::min(result.State, part->State);
        }
        cache.emplace(key, result);
        return result;
    };

    std::vector<i64> streamEpochs(Streams_.size());
    for (int index = 0; index < std::ssize(Streams_); ++index) {
        const auto progress = resolve(resolve, index, observedAt, observedAt);
        auto& streamEpoch = streamEpochs[index];
        streamEpoch = progress ? progress->Epoch : -1;
        for (int parent : Streams_[index].Parents) {
            streamEpoch = std::min(streamEpoch, streamEpochs[parent]);
        }
        const auto& computationId = Streams_[index].ComputationId;
        const auto& localId = Streams_[index].StreamId;
        const auto& spec = GetOrCrash(Specs_, computationId);
        const bool input = spec->InputStreamIds.contains(localId);
        const auto stream = MakeGlobalStreamId(computationId, localId, spec);
        auto status = New<TStreamStatus>();
        const TStreamStatusPtr* previous = nullptr;
        if (state.Progress) {
            if (input) {
                if (const auto* inputs = state.Progress->ConsumerInputs.FindPtr(computationId)) {
                    previous = inputs->FindPtr(localId);
                }
            } else {
                previous = state.Progress->Streams.FindPtr(stream);
            }
        }
        if (previous && *previous) {
            status->Progress->SystemWatermark = (*previous)->Progress->SystemWatermark;
            status->Progress->EventWatermark = (*previous)->Progress->EventWatermark;
        } else if (!input && execution->WatermarkState->GetValue()) {
            const auto& published = execution->WatermarkState->GetValue();
            status->Progress->SystemWatermark = published->GetSystemWatermark(stream);
            status->Progress->EventWatermark = published->GetEventWatermark(stream);
        }
        const auto& snapshot = GetOrCrash(current, computationId);
        const auto* local = snapshot.Streams.FindPtr(localId);
        if (local) {
            status->Time = snapshot.LatestCommit == NullTimestamp ? observedAt : snapshot.LatestCommit;
            auto& bounds = status->Bounds;
            bounds = *local;
            if (snapshot.PhysicalCap != InfinitySystemTimestamp) {
                bounds.MinSystemTimestamp = CappedTimestamp(bounds.MinSystemTimestamp, snapshot.PhysicalCap);
                bounds.MinEventTimestamp = CappedTimestamp(bounds.MinEventTimestamp, snapshot.PhysicalCap);
            }
            if (snapshot.Epoch == epoch && snapshot.MatchesCurrentReports) {
                status->Progress->SystemWatermark = std::max(
                    status->Progress->SystemWatermark,
                    CappedTimestamp(bounds.MinSystemTimestamp, PhysicalTime(observedAt)));
            }
            if (progress) {
                status->Progress->Epoch = streamEpoch;
                if (streamEpoch == epoch) {
                    status->Progress->State = progress->State;
                }
                status->Progress->EventWatermark = std::max(status->Progress->EventWatermark, progress->Event);
            }
        }
        if (input || spec->OutputStreamIds.contains(localId)) {
            const auto watermark = streamEpoch == epoch && snapshot.MatchesCurrentReports
                ? status->Progress->SystemWatermark
                : ZeroSystemTimestamp;
            result.InputSystemWatermark = std::min(result.InputSystemWatermark, watermark);
        }
        result.Streams[computationId].emplace(localId, std::move(status));
    }

    // An incomplete child can still need a parent that its traversal has not reached.
    for (int index = std::ssize(Streams_) - 1; index >= 0; --index) {
        if (streamEpochs[index] != epoch) {
            const auto& stream = Streams_[index];
            GetOrCrash(histories, stream.ComputationId)->KeepFrom = NullTimestamp;
            for (int parent : stream.Parents) {
                streamEpochs[parent] = -1;
            }
        }
    }
    for (const auto& [computationId, history] : histories) {
        history->PrepareAggregates(GetOrCrash(Specs_, computationId), observedAt, GetOrCrash(current, computationId));
    }
    return result;
}

void TWindowProgressTracker::ConfirmStreamStates(const TWindowObservations& observations, TWindowProgressResult* result) const
{
    const auto completed = MakeCompletedInflightBounds();
    std::vector<EStreamState> states;
    states.reserve(Streams_.size());
    for (const auto& stream : Streams_) {
        auto& state = GetOrCrash(GetOrCrash(result->Streams, stream.ComputationId), stream.StreamId)->Progress->State;
        const auto* local = observations.LocalBounds.FindPtr(stream.ComputationId);
        if (!local && !observations.PartitionReports.contains(stream.ComputationId)) {
            state = EStreamState::Active;
        } else {
            auto upstream = EStreamState::Completed;
            for (int parent : stream.Parents) {
                upstream = std::min(upstream, states[parent]);
            }
            const auto* bounds = local ? local->FindPtr(stream.StreamId) : nullptr;
            state = std::min(state, stream.ResolveState(upstream, bounds ? *bounds : completed));
        }
        states.push_back(state);
    }
}

void TWindowProgressTracker::Commit()
{
    if (!PreparedEpoch_) {
        return;
    }
    if (*PreparedEpoch_ != Epoch_) {
        Histories_ = std::move(NewEpochHistories_);
        Epoch_ = *PreparedEpoch_;
    }
    RawPointCount_ = 0;
    AggregatePointCount_ = 0;
    for (const auto& [_, history] : Histories_) {
        RawPointCount_ += history->Commit();
        AggregatePointCount_ += history->Archive.GetPointCount();
    }
    PreparedEpoch_.reset();
}

i64 TWindowProgressTracker::GetRawPointCount() const
{
    return RawPointCount_;
}

i64 TWindowProgressTracker::GetAggregatePointCount() const
{
    return AggregatePointCount_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
