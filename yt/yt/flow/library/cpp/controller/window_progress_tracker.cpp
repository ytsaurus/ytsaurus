#include "window_progress_tracker.h"

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <deque>
#include <functional>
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

struct TFutureBounds
{
    TTimestamp Time;
    THashMap<TStreamId, TStreamInflightBounds> Bounds;
};

struct TEventObservation
{
    TTimestamp Time;
    TTimestamp CommitTimestamp = NullTimestamp;
    std::optional<TSystemTimestamp> Unavailable;

    bool SameAs(const TEventObservation& other) const
    {
        return CommitTimestamp == other.CommitTimestamp && Unavailable == other.Unavailable;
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
        .Unavailable = point.UnavailableTimestamp,
    };
}

TSystemTimestamp CappedTimestamp(std::optional<TSystemTimestamp> value, TSystemTimestamp cap)
{
    return std::min(value.value_or(cap), cap);
}

struct TLocalAggregate
{
    TStreamInflightBounds Bounds;
    // Some owners may be empty and others suspended, with neither flag true for all.
    bool EmptyOrSuspended = true;

    TLocalAggregate()
    {
        Bounds.Empty = true;
        Bounds.Suspended = true;
    }

    void Merge(const TStreamInflightBounds& bounds)
    {
        MergeInflightBounds(&Bounds, bounds);
        EmptyOrSuspended &= bounds.Empty || bounds.Suspended;
    }

    bool operator==(const TLocalAggregate&) const = default;
};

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
    int Nonempty = 0;
    int Running = 0;
    int NonemptyAndRunning = 0;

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
        Nonempty += delta * !bounds.Empty;
        Running += delta * !bounds.Suspended;
        NonemptyAndRunning += delta * (!bounds.Empty && !bounds.Suspended);
    }

    TLocalAggregate Get() const
    {
        TLocalAggregate result;
        result.Bounds.Empty = Nonempty == 0;
        result.Bounds.Suspended = Running == 0;
        result.EmptyOrSuspended = NonemptyAndRunning == 0;
        if (!SystemTimes.empty()) {
            result.Bounds.MinSystemTimestamp = *SystemTimes.begin();
        }
        if (!EventTimes.empty()) {
            result.Bounds.MinEventTimestamp = *EventTimes.begin();
        }
        return result;
    }
};

struct TAggregateMetadata
{
    i64 Epoch = -1;
    TTimestamp LatestCommit = NullTimestamp;
    TTimestamp ParentLimit = MaxTimestamp;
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
    THashMap<TStreamId, TLocalAggregate> Streams = {};

    void MergeBounds(const auto& streams)
    {
        for (const auto& [streamId, bounds] : streams) {
            Streams[streamId].Merge(bounds);
        }
    }
};

// A stable source layout fixes both percentile membership and the partition-id order for idle ties.
class TSourceWatermarkIndex
{
public:
    TSourceWatermarkIndex(TComputationSpecPtr spec, TStreamId source)
        : Spec_(std::move(spec))
        , Source_(std::move(source))
    { }

    int AddOwner(const TOwner& owner)
    {
        const int index = std::ssize(Points_);
        Points_.emplace_back();
        // Starting at zero isolates the floor contributed by idle and unavailable rules.
        Health_.push_back({.PartitionId = owner.Id, .Origin = *owner.Origin, .EventWatermark = {}});
        return index;
    }

    void Select(int index, const TInflightPoint& point, const TEventObservation* event)
    {
        auto& current = Points_[index];
        const auto observation = GetSourceObservation(point, event);
        const auto witness = PhysicalTime(observation.Time);
        const auto& generator = Spec_->WatermarkStrategy->WatermarkGenerator;
        const auto idle = generator->IdlePartitions ? point.IdleTimestamp : std::nullopt;
        const auto unavailable = generator->UnavailablePartitionGroups ? observation.Unavailable : std::nullopt;
        auto& health = Health_[index];
        if (health.IdleTimestamp != idle || health.UnavailableTimestamp != unavailable) {
            health.IdleTimestamp = idle;
            health.UnavailableTimestamp = unavailable;
            HealthChanged_ = true;
        }
        if (current.Point == &point && current.Witness == witness) {
            return;
        }
        if (current.Point) {
            Update(current, /*add*/ false);
        }
        current.Point = &point;
        current.Witness = witness;
        Update(current, /*add*/ true);
    }

    void MergeEventsInto(TSnapshot* snapshot)
    {
        const auto& generator = Spec_->WatermarkStrategy->WatermarkGenerator;
        if (HealthChanged_) {
            TSourceWatermarkPolicyResult healthStatistics;
            const auto floors = ComputePartitionHealthWatermarks(Source_, Health_, generator, &healthStatistics);
            for (int index = 0; index < std::ssize(Points_); ++index) {
                auto& current = Points_[index];
                if (current.HealthFloor != floors[index]) {
                    Update(current, /*add*/ false);
                    current.HealthFloor = floors[index];
                    Update(current, /*add*/ true);
                }
            }
            HealthChanged_ = false;
        }
        const auto rank = generator->LateDataPartitions
            ? GetLateDataPartitionRank(*generator->LateDataPartitions, std::ssize(Points_))
            : std::ssize(Points_);
        TSystemTimestamp floor{};
        if (rank < std::ssize(Points_)) {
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
            auto& target = GetOrCrash(snapshot->Streams, streamId).Bounds.MinEventTimestamp;
            target = CappedTimestamp(target, event);
        }
    }

private:
    struct TPoint
    {
        const TInflightPoint* Point = nullptr;
        TSystemTimestamp Witness{};
        TSystemTimestamp HealthFloor{};
    };

    const TComputationSpecPtr Spec_;
    const TStreamId Source_;
    std::vector<TPoint> Points_;
    std::vector<TSourceWatermarkPartition> Health_;
    bool HealthChanged_ = false;
    std::multiset<TSystemTimestamp> Lower_;
    std::multiset<TSystemTimestamp> Upper_;
    std::multiset<TSystemTimestamp> Witnesses_;
    THashMap<TStreamId, std::multiset<TSystemTimestamp>> Events_;

    void Update(const TPoint& current, bool add)
    {
        const auto physical = PhysicalTime(current.Point->CommitTimestamp);
        auto watermark = InfinitySystemTimestamp;
        for (const auto& [streamId, bounds] : current.Point->Bounds) {
            auto event = CappedTimestamp(bounds.MinEventTimestamp, physical);
            if (IsAffectedBySourceWatermarkRules(Spec_, Source_, streamId)) {
                watermark = std::min(watermark, event);
                event = std::max(event, std::min(current.HealthFloor, current.Witness));
            }
            UpdateTimestamp(&Events_[streamId], event, add);
        }
        if (!Spec_->WatermarkStrategy->WatermarkGenerator->LateDataPartitions) {
            return;
        }
        watermark = std::max(watermark, current.HealthFloor);
        auto& ranks = !Lower_.empty() && watermark <= *Lower_.rbegin() ? Lower_ : Upper_;
        UpdateTimestamp(&ranks, watermark, add);
        UpdateTimestamp(&Witnesses_, current.Witness, add);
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
    void Begin()
    {
        PreparedPoints_.clear();
        PreparedStreams_.clear();
    }

    void StartPoint(TTimestamp time, TAggregateMetadata metadata)
    {
        FinishPoint();
        auto& current = PreparedPoints_.emplace_back();
        current.Time = time;
        current.Metadata = metadata;
        const auto* previous = PreviousPoint();

        YT_VERIFY(!previous || time > previous->Time);

        current.BreaksWitness = previous &&
            (metadata.Epoch < 0 || !metadata.HasSameCoverage(previous->Metadata) ||
                metadata.PhysicalCap < previous->Metadata.PhysicalCap);
    }

    void SetStream(const TStreamId& streamId, std::optional<TLocalAggregate> aggregate)
    {
        YT_VERIFY(!PreparedPoints_.empty());

        auto& current = PreparedPoints_.back();
        const auto* previous = FindLatestStream(streamId);
        if ((!previous && !aggregate) || (previous && previous->Aggregate == aggregate)) {
            return;
        }
        if (previous && previous->Aggregate) {
            const auto* previousPoint = PreviousPoint();
            const auto previousEvent = previousPoint
                ? CappedTimestamp(previous->Aggregate->Bounds.MinEventTimestamp, previousPoint->Metadata.PhysicalCap)
                : ZeroSystemTimestamp;
            if (!aggregate || CappedTimestamp(aggregate->Bounds.MinEventTimestamp, current.Metadata.PhysicalCap) < previousEvent) {
                current.BreaksWitness = true;
            }
        }
        current.HasStreamChanges = true;
        auto& changes = PreparedStreams_[streamId];

        YT_VERIFY(changes.empty() || changes.back().Time < current.Time);

        changes.push_back({current.Time, std::move(aggregate)});
    }

    void AddSnapshot(TTimestamp time, const TSnapshot& snapshot)
    {
        StartPoint(time, snapshot);
        // Missing streams must not inherit bounds from the preceding complete snapshot.
        auto removeMissing = [&] (const auto& streams) {
            for (const auto& [streamId, _] : streams) {
                if (!snapshot.Streams.contains(streamId)) {
                    SetStream(streamId, std::nullopt);
                }
            }
        };
        removeMissing(Streams_);
        removeMissing(PreparedStreams_);
        for (const auto& [streamId, aggregate] : snapshot.Streams) {
            SetStream(streamId, aggregate);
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
            if (change && change->Aggregate) {
                result.Streams.emplace(streamId, *change->Aggregate);
            }
        }
        return result;
    }

    void Commit(TTimestamp retainedFrom)
    {
        FinishPoint();
        for (auto& [streamId, prepared] : PreparedStreams_) {
            auto& changes = Streams_[streamId];
            for (auto& change : prepared) {
                changes.push_back(std::move(change));
            }
        }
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
        Begin();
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
        bool HasStreamChanges = false;
    };

    struct TStreamChange
    {
        TTimestamp Time = NullTimestamp;
        std::optional<TLocalAggregate> Aggregate;
    };

    std::deque<TPoint> Points_;
    THashMap<TStreamId, std::deque<TStreamChange>> Streams_;
    i64 DiscardedPoints_ = 0;

    std::vector<TPoint> PreparedPoints_;
    THashMap<TStreamId, std::vector<TStreamChange>> PreparedStreams_;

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
        if (previous && !current.HasStreamChanges && previous->ValidBefore == MaxTimestamp &&
            previous->Metadata.Epoch == current.Metadata.Epoch &&
            previous->Metadata.HasSameCoverage(current.Metadata) &&
            previous->Metadata.ParentLimit == current.Metadata.ParentLimit &&
            previous->Metadata.PhysicalCap == current.Metadata.PhysicalCap)
        {
            PreparedPoints_.pop_back();
        }
    }

    const TStreamChange* FindLatestStream(const TStreamId& streamId) const
    {
        if (const auto* changes = PreparedStreams_.FindPtr(streamId); changes && !changes->empty()) {
            return &changes->back();
        }
        if (const auto* changes = Streams_.FindPtr(streamId); changes && !changes->empty()) {
            return &changes->back();
        }
        return nullptr;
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
        const bool usePolicy = members.UsesSourceRules(spec);
        for (const auto& owner : members.Owners) {
            auto& job = Jobs_[owner.Job];
            if (usePolicy) {
                const auto& source = owner.Origin->StreamId;
                auto& index = Sources_.try_emplace(source, spec, source).first->second;
                job.Source = &index;
                job.SourceIndex = index.AddOwner(owner);
            }
            Pending_.insert(owner.Job);
        }
    }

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
            TJob* Job = nullptr;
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
                Select(next->Job, next->Point, next->Event, &dirty);
            }
            Write(time, *std::prev(future), dirty, archive);
            dirty.clear();
            time = std::min(
                next == changes.end() ? end : next->Time,
                future == futureBounds.end() ? end : future->Time);
        }
    }

private:
    struct TJob
    {
        TInflightPointPtr Point;
        TSourceWatermarkIndex* Source = nullptr;
        int SourceIndex = 0;
    };

    const TTimestamp MembershipTime_;
    const i64 Epoch_;
    THashMap<TJobId, TJob> Jobs_;
    THashSet<TJobId> Pending_;
    THashMap<TStreamId, TSourceWatermarkIndex> Sources_;
    THashMap<TStreamId, TStreamBoundsIndex> Streams_;
    std::multiset<TTimestamp> CommitTimes_;
    std::multiset<i64> OlderEpochs_;
    std::optional<TTimestamp> LastFutureTime_;

    void Select(
        TJob* job,
        const TInflightPointPtr& point,
        const TEventObservation* event,
        THashSet<TStreamId>* dirty)
    {
        if (job->Source) {
            job->Source->Select(job->SourceIndex, *point, event);
        }
        if (job->Point == point) {
            return;
        }
        if (job->Point) {
            CommitTimes_.erase(CommitTimes_.find(job->Point->CommitTimestamp));
            if (job->Point->Epoch < Epoch_) {
                OlderEpochs_.erase(OlderEpochs_.find(job->Point->Epoch));
            }
        }
        CommitTimes_.insert(point->CommitTimestamp);
        if (point->Epoch < Epoch_) {
            OlderEpochs_.insert(point->Epoch);
        }
        for (const auto& [streamId, bounds] : point->Bounds) {
            const TStreamInflightBounds* old = nullptr;
            if (job->Point) {
                if (auto it = job->Point->Bounds.find(streamId); it != job->Point->Bounds.end()) {
                    old = &it->second;
                }
            }
            if (old && *old == bounds) {
                continue;
            }
            auto& stream = Streams_[streamId];
            if (old) {
                stream.Update(*old, /*add*/ false, /*trackEvent*/ !job->Source);
            }
            stream.Update(bounds, /*add*/ true, /*trackEvent*/ !job->Source);
            dirty->insert(streamId);
        }
        job->Point = point;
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
                    auto& system = aggregate.Bounds.MinSystemTimestamp;
                    system = CappedTimestamp(system, physical);
                }
                snapshot.Streams.emplace(streamId, std::move(aggregate));
            }
            for (auto& [_, source] : Sources_) {
                source.MergeEventsInto(&snapshot);
            }
            snapshot.MergeBounds(future.Bounds);
            archive->AddSnapshot(time, snapshot);
            LastFutureTime_ = future.Time;
            return;
        }
        archive->StartPoint(time, metadata);
        for (const auto& streamId : dirty) {
            auto aggregate = GetOrCrash(Streams_, streamId).Get();
            if (const auto* bounds = future.Bounds.FindPtr(streamId)) {
                aggregate.Merge(*bounds);
            }
            archive->SetStream(streamId, std::move(aggregate));
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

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
        Archive.Begin();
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
            if (!observation || !owner.Job || !owner.Origin) {
                continue;
            }
            const auto* report = observation->JobReports.FindPtr(owner.Job);
            if (!report || !*report || (*report)->Epoch != epoch) {
                continue;
            }
            const auto point = (*report)->GetLatestInflightPoint();
            TEventObservation event{
                .Time = observedAt,
                .CommitTimestamp = point ? point->CommitTimestamp : NullTimestamp,
                .Unavailable = {},
            };
            if (const auto* stream = (*report)->StreamReports.FindPtr(owner.Origin->StreamId)) {
                event.Unavailable = (*stream)->InflightMetrics->UnavailableTimestamp;
            }
            auto& history = Jobs[owner.Job].Events;
            if (history.empty() || !history.back().SameAs(event)) {
                history.push_back(event);
                AddedEvents.push_back(owner.Job);
                if (Index) {
                    Index->MarkPending(owner.Job);
                }
            }
        }

        std::ranges::sort(members.Owners, {}, &TOwner::Id);
        // Range jobs identify their partition throughout the first immutable layout epoch.
        // Dynamic source keys and partition completion only become known at their observation.
        if (Membership.empty() && spec->SourceStreams.empty() && !members.HasCompletedPartition && members.Epoch >= 0) {
            members.Time = NullTimestamp;
        }
        const auto time = members.Time;
        if (Membership.empty() || !Membership.back().SameAs(members)) {
            Membership.push_back(std::move(members));
            AddedMembership = true;
        }
        if (observation && (Future.empty() || Future.back().Bounds != observation->FutureBounds)) {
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
        if (time < AggregateBarrierTimestamp) {
            return Archive.Collect(time);
        }
        const auto* members = At(Membership, time);
        const auto* future = At(Future, time);
        if (!members || members->Epoch < 0 || !future ||
            (members->Owners.empty() && !members->HasCompletedPartition && future->Bounds.empty()))
        {
            return {};
        }

        struct TSelected
        {
            const TOwner* Owner = nullptr;
            const TInflightPoint* Point = nullptr;
            TSystemTimestamp Witness{};
        };

        std::vector<TSelected> selected;
        std::vector<TSourceWatermarkPartition> policyPartitions;
        const bool useSourceRules = members->UsesSourceRules(spec);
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
                const auto latest = report && *report ? (*report)->GetLatestInflightPoint() : nullptr;
                result.MatchesCurrentReports = latest && (*report)->Epoch == point->Epoch &&
                    latest->CommitTimestamp == point->CommitTimestamp;
            }
            result.Epoch = std::min(result.Epoch, point->Epoch);
            result.LatestCommit = std::max(result.LatestCommit, point->CommitTimestamp);
            result.ParentLimit = std::min(result.ParentLimit, point->CommitTimestamp);
            if (useSourceRules) {
                const auto event = GetSourceObservation(*point, At(job->Events, time));
                selected.push_back({&owner, point.Get(), PhysicalTime(event.Time)});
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
                });
            } else {
                result.MergeBounds(point->Bounds);
            }
        }

        TSourceWatermarkPolicyResult policy;
        if (!policyPartitions.empty()) {
            policy = ComputeSourceWatermarkPolicy(std::move(policyPartitions), spec->WatermarkStrategy->WatermarkGenerator);
        }
        if (!useSourceRules && !members->Owners.empty()) {
            result.PhysicalCap = PhysicalTime(result.ParentLimit);
        }
        for (const auto& row : selected) {
            // Source rules can advance an event past the commit of its owner.
            const auto physical = PhysicalTime(row.Point->CommitTimestamp);
            const auto* lowerBound = policy.AdvancedEventWatermarks.FindPtr(row.Owner->Id);
            for (const auto& [streamId, bounds] : row.Point->Bounds) {
                auto adjusted = bounds;
                adjusted.MinSystemTimestamp = CappedTimestamp(bounds.MinSystemTimestamp, physical);
                auto event = CappedTimestamp(bounds.MinEventTimestamp, physical);
                if (lowerBound && IsAffectedBySourceWatermarkRules(spec, row.Owner->Origin->StreamId, streamId)) {
                    event = std::max(event, std::min(*lowerBound, row.Witness));
                }
                adjusted.MinEventTimestamp = event;
                result.Streams[streamId].Merge(adjusted);
            }
        }
        // Future partitions have no commit of their own.
        result.MergeBounds(future->Bounds);
        if (members->Owners.empty() && members->HasCompletedPartition) {
            for (const auto& stream : StreamIds) {
                result.Streams.try_emplace(stream);
            }
        }
        if (currentPolicy) {
            *currentPolicy = std::move(policy);
        }
        return result;
    }

    bool TryPrepareIndexedAggregates(TTimestamp begin, TTimestamp end, const TComputationSpecPtr& spec)
    {
        const auto* members = At(Membership, begin);
        const auto nextLayout = After(Membership, begin, &TMembership::Time);
        if (!members || members->Epoch < 0 || members->Owners.empty() || !At(Future, begin) ||
            (nextLayout != Membership.end() && nextLayout->Time < end))
        {
            Index.reset();
            return false;
        }
        if (!Index || Index->GetMembershipTime() != members->Time) {
            Index.emplace(*members, spec);
        }
        Index->Update(begin, end, Jobs, Future, &Archive);
        return true;
    }

    void PrepareAggregates(const TComputationSpecPtr& spec, TTimestamp now, const TSnapshot& current)
    {
        constexpr ui64 RawHistorySeconds = 30;
        const auto seconds = UnixTimeFromTimestamp(now);
        const auto ageLimit = TimestampFromUnixTime(seconds - std::min(seconds, RawHistorySeconds));
        const auto last = current.Epoch >= 0 && current.ParentLimit != MaxTimestamp ? current.ParentLimit : NullTimestamp;
        PreparedBarrier = std::max({AggregateBarrierTimestamp, ageLimit, last});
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

        if (TryPrepareIndexedAggregates(begin, PreparedBarrier, spec)) {
            return;
        }

        std::vector<TTimestamp> times{begin};
        auto addChanges = [&] (const auto& entries, auto projection) {
            for (auto it = After(entries, begin, projection); it != entries.end(); ++it) {
                const auto time = std::invoke(projection, *it);
                if (time >= PreparedBarrier) {
                    break;
                }
                times.push_back(time);
            }
        };
        addChanges(Membership, &TMembership::Time);
        addChanges(Future, &TFutureBounds::Time);
        for (const auto& [_, job] : Jobs) {
            addChanges(job.Points, &TInflightPoint::CommitTimestamp);
            addChanges(job.Events, &TEventObservation::Time);
        }
        std::ranges::sort(times);
        times.erase(std::unique(times.begin(), times.end()), times.end());
        for (const auto time : times) {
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
        Streams_.push_back({computationId, local, std::move(parents)});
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
        const auto& streamIds = history->StreamIds;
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
                if (point->Epoch < 0 || point->Epoch > epoch || point->Bounds.size() != streamIds.size() ||
                    std::ranges::any_of(streamIds, [&] (const auto& streamId) {
                        return !point->Bounds.contains(streamId);
                    }))
                {
                    continue;
                }
                points.push_back(point);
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

    std::vector<THashMap<TTimestamp, std::optional<TResolution>>> resolved(Streams_.size());
    THashMap<TComputationId, THashMap<TTimestamp, TSnapshot>> snapshots;
    auto snapshotAt = [&] (const TComputationId& computationId, TTimestamp limit) -> const TSnapshot& {
        if (limit == observedAt) {
            return GetOrCrash(current, computationId);
        }
        auto& cache = snapshots[computationId];
        auto [it, inserted] = cache.try_emplace(limit);
        if (inserted) {
            it->second = GetOrCrash(histories, computationId)->Collect(limit, GetOrCrash(Specs_, computationId));
        }
        return it->second;
    };

    auto resolve = [&] (auto& self, int index, TTimestamp limit) -> std::optional<TResolution> {
        auto& cache = resolved[index];
        if (const auto* result = cache.FindPtr(limit)) {
            return *result;
        }
        const auto& [computationId, localId, parents] = Streams_[index];
        const auto& snapshot = snapshotAt(computationId, limit);
        const auto* stream = snapshot.Streams.FindPtr(localId);
        if (snapshot.Epoch < 0 || !stream) {
            cache.emplace(limit, std::nullopt);
            return std::nullopt;
        }
        auto& history = *GetOrCrash(histories, computationId);
        history.KeepFrom = std::min(history.KeepFrom, limit);
        const auto& latest = GetOrCrash(current, computationId);
        const auto event = CappedTimestamp(stream->Bounds.MinEventTimestamp, snapshot.PhysicalCap);
        TResolution result{
            .Event = snapshot.Epoch == epoch ? std::min(PhysicalTime(limit), event) : ZeroSystemTimestamp,
            .Epoch = latest.Epoch >= 0 && snapshot.MembershipTime == latest.MembershipTime ? snapshot.Epoch : -1,
        };
        const auto parentLimit = snapshot.ParentLimit;
        const auto& bounds = stream->Bounds;
        const bool emptyOrSuspended = stream->EmptyOrSuspended;
        auto parentState = EStreamState::Completed;
        for (int parent : parents) {
            const bool local = Streams_[parent].ComputationId == computationId;
            const auto prior = self(self, parent, local ? limit : std::min(limit, parentLimit));
            if (!prior) {
                cache.emplace(limit, std::nullopt);
                return std::nullopt;
            }
            result.Event = std::min(result.Event, prior->Event);
            parentState = std::min(parentState, prior->State);
            result.Epoch = std::min(result.Epoch, prior->Epoch);
        }
        if (bounds.Empty && parentState == EStreamState::Completed) {
            result.State = EStreamState::Completed;
        } else if (bounds.Suspended || (emptyOrSuspended && parentState >= EStreamState::Drained)) {
            result.State = EStreamState::Drained;
        }
        cache.emplace(limit, result);
        return result;
    };

    std::vector<i64> streamEpochs(Streams_.size());
    for (int index = 0; index < std::ssize(Streams_); ++index) {
        const auto progress = resolve(resolve, index, observedAt);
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
            bounds = local->Bounds;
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
