#include "window_progress_tracker.h"

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <deque>
#include <functional>
#include <map>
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

struct TSourceEvidence
{
    TSystemTimestamp Witness{};
    std::optional<TSystemTimestamp> Idle;
    std::optional<TSystemTimestamp> Unavailable;
};

TSourceEvidence GetSourceEvidence(const TInflightPoint& point, const TEventObservation* event)
{
    const bool sameCommit = event && event->CommitTimestamp == point.CommitTimestamp && event->Time >= point.CommitTimestamp;
    return {
        .Witness = PhysicalTime(sameCommit ? event->Time : point.CommitTimestamp),
        .Idle = point.IdleTimestamp,
        .Unavailable = sameCommit ? event->Unavailable : point.UnavailableTimestamp,
    };
}

struct TLocalAggregate
{
    TStreamInflightBounds Bounds;
    TSystemTimestamp System = InfinitySystemTimestamp;
    TSystemTimestamp Event = InfinitySystemTimestamp;
    bool EmptyOrSuspended = true;
    bool operator==(const TLocalAggregate&) const = default;
};

// Every accepted point contains bounds for every stream of the computation.
struct TStreamBoundsIndex
{
    std::multiset<TSystemTimestamp> SystemTimes;
    std::multiset<TSystemTimestamp> EventTimes;
    int Nonempty = 0;
    int Running = 0;
    int NonemptyAndRunning = 0;

    void Update(const TStreamInflightBounds& bounds, bool add)
    {
        auto update = [add] (auto& times, const auto& value) {
            if (value) {
                if (add) {
                    times.insert(*value);
                } else {
                    times.erase(times.find(*value));
                }
            }
        };
        update(SystemTimes, bounds.MinSystemTimestamp);
        update(EventTimes, bounds.MinEventTimestamp);
        const auto delta = add ? 1 : -1;
        Nonempty += delta * !bounds.Empty;
        Running += delta * !bounds.Suspended;
        NonemptyAndRunning += delta * (!bounds.Empty && !bounds.Suspended);
    }

    TLocalAggregate Get(TSystemTimestamp earliestCommit) const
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
        result.System = std::min(earliestCommit, result.Bounds.MinSystemTimestamp.value_or(earliestCommit));
        result.Event = std::min(earliestCommit, result.Bounds.MinEventTimestamp.value_or(earliestCommit));
        return result;
    }
};

struct TSnapshot
{
    i64 Epoch = -1;
    bool MatchesCurrentReports = false;
    TTimestamp LatestCommit = NullTimestamp;
    TTimestamp ParentLimit = MaxTimestamp;
    TTimestamp MembershipTime = NullTimestamp;
    TTimestamp CoverageSince = NullTimestamp;
    THashMap<TStreamId, TLocalAggregate> Streams;

    void MergeBounds(
        const TStreamId& streamId,
        const TStreamInflightBounds& bounds,
        TSystemTimestamp system,
        TSystemTimestamp event,
        bool emptyOrSuspended)
    {
        auto [it, inserted] = Streams.try_emplace(streamId);
        auto& local = it->second;
        if (inserted) {
            local.Bounds = bounds;
        } else {
            MergeInflightBounds(&local.Bounds, bounds);
        }
        local.EmptyOrSuspended &= emptyOrSuspended;
        local.System = std::min(local.System, system);
        local.Event = std::min(local.Event, event);
    }

    void MergeFuture(const TFutureBounds& future)
    {
        for (const auto& [streamId, bounds] : future.Bounds) {
            MergeBounds(
                streamId,
                bounds,
                bounds.MinSystemTimestamp.value_or(InfinitySystemTimestamp),
                bounds.MinEventTimestamp.value_or(InfinitySystemTimestamp),
                bounds.Empty || bounds.Suspended);
        }
    }

    bool HasSameCoverage(const TSnapshot& other) const
    {
        return MembershipTime == other.MembershipTime && CoverageSince == other.CoverageSince;
    }
};

// A stable source layout fixes both percentile membership and the partition-id order for idle ties.
class TLateDataSourceIndex
{
public:
    TLateDataSourceIndex(TComputationSpecPtr spec, TStreamId source)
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

    void Select(int index, const TInflightPoint* point, const TEventObservation* event)
    {
        auto& current = Points_[index];
        const auto evidence = point ? GetSourceEvidence(*point, event) : TSourceEvidence{};
        const auto& generator = Spec_->WatermarkStrategy->WatermarkGenerator;
        const auto idle = generator->IdlePartitions ? evidence.Idle : std::nullopt;
        const auto unavailable = generator->UnavailablePartitionGroups ? evidence.Unavailable : std::nullopt;
        auto& health = Health_[index];
        if (health.IdleTimestamp != idle || health.UnavailableTimestamp != unavailable) {
            health.IdleTimestamp = idle;
            health.UnavailableTimestamp = unavailable;
            HealthChanged_ = true;
        }
        if (current.Point == point && (!point || current.Witness == evidence.Witness)) {
            return;
        }
        if (current.Point) {
            Update(current, /*add*/ false);
        }
        current.Point = point;
        if (point) {
            current.Witness = evidence.Witness;
            Update(current, /*add*/ true);
        }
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
        const auto rank = GetLateDataPartitionRank(*generator->LateDataPartitions, std::ssize(Points_));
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
            auto& target = GetOrCrash(snapshot->Streams, streamId).Event;
            target = std::min(target, event);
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
        auto update = [add] (auto& values, auto value) {
            if (add) {
                values.insert(value);
            } else {
                values.erase(values.find(value));
            }
        };
        const auto physical = PhysicalTime(current.Point->CommitTimestamp);
        auto watermark = InfinitySystemTimestamp;
        for (const auto& [streamId, bounds] : current.Point->Bounds) {
            auto event = std::min(physical, bounds.MinEventTimestamp.value_or(physical));
            if (IsAffectedBySourceWatermarkRules(Spec_, Source_, streamId)) {
                watermark = std::min(watermark, event);
                event = std::max(event, std::min(current.HealthFloor, current.Witness));
            }
            update(Events_[streamId], event);
        }
        watermark = std::max(watermark, current.HealthFloor);
        update(!Lower_.empty() && watermark <= *Lower_.rbegin() ? Lower_ : Upper_, watermark);
        update(Witnesses_, current.Witness);
    }
};

struct TAggregatePoint
{
    TTimestamp Time;
    TSnapshot Snapshot;
    int Level = 0;
    TTimestamp ValidBefore = MaxTimestamp;

    bool CanExtendTo(const TSnapshot& next) const
    {
        return ValidBefore == MaxTimestamp && Snapshot.Epoch == next.Epoch && Snapshot.HasSameCoverage(next) &&
            Snapshot.ParentLimit == next.ParentLimit && Snapshot.Streams == next.Streams;
    }

    void Absorb(const TAggregatePoint& next)
    {
        const auto eventBoundDecreases = [&] (const auto& item) {
            const auto& [streamId, stream] = item;
            const auto* nextStream = next.Snapshot.Streams.FindPtr(streamId);
            return !nextStream || nextStream->Event < stream.Event;
        };
        if (next.Snapshot.Epoch < 0 || !Snapshot.HasSameCoverage(next.Snapshot) || std::ranges::any_of(Snapshot.Streams, eventBoundDecreases)) {
            ValidBefore = std::min(ValidBefore, next.Time);
        } else {
            Snapshot.Epoch = std::min(Snapshot.Epoch, next.Snapshot.Epoch);
        }
        ValidBefore = std::min(ValidBefore, next.ValidBefore);
        ++Level;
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

////////////////////////////////////////////////////////////////////////////////

} // namespace

void AppendPendingInflightPoints(
    TPendingInflightPoints* pending,
    const std::vector<TInflightPointPtr>& history)
{
    for (const auto& point : history) {
        if (!point || point->CommitTimestamp == NullTimestamp ||
            (!pending->empty() && point->CommitTimestamp <= pending->back()->CommitTimestamp))
        {
            continue;
        }
        if (std::ssize(*pending) < MaxPendingInflightPointsPerJob) {
            pending->push_back(point);
        } else {
            pending->back() = point;
        }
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
    std::vector<TAggregatePoint> Aggregates;
    std::vector<TAggregatePoint> PreparedAggregates;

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
        PreparedAggregates.clear();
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
        TSourceWatermarkPolicyResult* currentPolicy = nullptr,
        const THashSet<TPartitionId>* aggregateOwners = nullptr) const
    {
        if (time < RetainedFrom) {
            return {};
        }
        if (time < AggregateBarrierTimestamp) {
            const auto* point = At(Aggregates, time);
            return point && time < point->ValidBefore ? point->Snapshot : TSnapshot{};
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
        const auto& generator = spec->WatermarkStrategy->WatermarkGenerator;
        const bool useSourceRules = generator && HasSourceWatermarkRules(generator);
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
            auto& row = selected.emplace_back(TSelected{&owner, point.Get()});
            if (owner.Origin && useSourceRules) {
                const auto evidence = GetSourceEvidence(*point, At(job->Events, time));
                row.Witness = evidence.Witness;
                auto eventBound = InfinitySystemTimestamp;
                for (const auto& [streamId, bounds] : point->Bounds) {
                    if (IsAffectedBySourceWatermarkRules(spec, owner.Origin->StreamId, streamId)) {
                        const auto value = bounds.MinEventTimestamp.value_or(PhysicalTime(point->CommitTimestamp));
                        eventBound = std::min({eventBound, value, PhysicalTime(point->CommitTimestamp)});
                    }
                }
                policyPartitions.push_back({
                    .PartitionId = owner.Id,
                    .Origin = *owner.Origin,
                    .EventWatermark = eventBound,
                    .IdleTimestamp = evidence.Idle,
                    .UnavailableTimestamp = evidence.Unavailable,
                });
            }
        }

        TSourceWatermarkPolicyResult policy;
        if (!policyPartitions.empty() && policyPartitions.size() == selected.size()) {
            policy = ComputeSourceWatermarkPolicy(std::move(policyPartitions), generator);
        }
        for (const auto& row : selected) {
            if (aggregateOwners && !aggregateOwners->contains(row.Owner->Id)) {
                continue;
            }
            const auto physical = PhysicalTime(row.Point->CommitTimestamp);
            const auto* lowerBound = policy.AdvancedEventWatermarks.FindPtr(row.Owner->Id);
            for (const auto& [streamId, bounds] : row.Point->Bounds) {
                const auto system = std::min(physical, bounds.MinSystemTimestamp.value_or(physical));
                auto event = std::min(physical, bounds.MinEventTimestamp.value_or(physical));
                const bool policyApplied = lowerBound && row.Owner->Origin && IsAffectedBySourceWatermarkRules(spec, row.Owner->Origin->StreamId, streamId);
                if (policyApplied) {
                    event = std::max(event, std::min(*lowerBound, row.Witness));
                }
                result.MergeBounds(streamId, bounds, system, event, bounds.Empty || bounds.Suspended);
            }
        }
        if (!aggregateOwners) {
            result.MergeFuture(*future);
        }
        if (selected.empty() && members->HasCompletedPartition) {
            for (const auto& stream : StreamIds) {
                auto [it, inserted] = result.Streams.try_emplace(stream);
                if (inserted) {
                    it->second.Bounds.Empty = true;
                    it->second.Bounds.Suspended = true;
                }
            }
        }
        if (currentPolicy) {
            *currentPolicy = std::move(policy);
        }
        return result;
    }

    bool TryPrepareIndexedAggregates(TTimestamp begin, TTimestamp end, const TComputationSpecPtr& spec)
    {
        const auto generator = spec->SourceStreams.empty() ? nullptr : spec->WatermarkStrategy->WatermarkGenerator;
        const auto* members = At(Membership, begin);
        const auto nextLayout = After(Membership, begin, &TMembership::Time);
        auto nextFuture = After(Future, begin, &TFutureBounds::Time);
        if (!members || members->Epoch < 0 || members->Owners.empty() || nextFuture == Future.begin() ||
            (nextLayout != Membership.end() && nextLayout->Time < end))
        {
            return false;
        }

        using TCommits = std::multimap<TTimestamp, TPartitionId>;

        struct TSelected
        {
            const TInflightPoint* Point = nullptr;
            TCommits::iterator Commit;
        };

        struct TChange
        {
            TTimestamp Time;
            i64 OwnerIndex = 0;
            const TInflightPoint* Point = nullptr;
        };

        const auto& owners = members->Owners;
        const bool indexLateData = generator && generator->LateDataPartitions &&
            std::ranges::all_of(owners, [] (const TOwner& owner) {
                return owner.Origin.has_value();
            });
        THashMap<TStreamId, TLateDataSourceIndex> lateDataSources;
        std::vector<int> sourceIndices;
        std::vector<TChange> changes;
        THashSet<TPartitionId> policyOwners;
        std::vector<TTimestamp> policyChanges;
        for (i64 index = 0; index < std::ssize(owners); ++index) {
            const auto& owner = owners[index];
            const auto* job = owner.Job ? Jobs.FindPtr(owner.Job) : nullptr;
            if (!job) {
                // This layout cannot acquire full coverage in the interval.
                PreparedAggregates.push_back({begin, {}});
                return true;
            }
            if (!indexLateData && generator && owner.Origin && generator->UnavailablePartitionGroups) {
                auto event = After(job->Events, begin, &TEventObservation::Time);
                if (event != job->Events.begin()) {
                    --event;
                }
                for (; event != job->Events.end() && event->Time < end; ++event) {
                    if (event->Unavailable) {
                        policyOwners.insert(owner.Id);
                        break;
                    }
                }
            }
            auto it = After(job->Points, begin, &TInflightPoint::CommitTimestamp);
            if (it != job->Points.begin()) {
                --it;
            }
            for (; it != job->Points.end() && (*it)->CommitTimestamp < end; ++it) {
                const auto& point = *it;
                if (!indexLateData && generator && owner.Origin && ((generator->IdlePartitions && point->IdleTimestamp) || (generator->UnavailablePartitionGroups && point->UnavailableTimestamp)))
                {
                    policyOwners.insert(owner.Id);
                }
                changes.push_back({std::max(begin, point->CommitTimestamp), index, point.Get()});
            }
            if (indexLateData) {
                const auto& source = owner.Origin->StreamId;
                auto it = lateDataSources.try_emplace(source, spec, source).first;
                sourceIndices.push_back(it->second.AddOwner(owner));
                // A later observation of the same commit can raise the cap on its event watermark.
                for (auto event = After(job->Events, begin, &TEventObservation::Time); event != job->Events.end() && event->Time < end; ++event) {
                    const auto nextPoint = After(job->Points, event->Time, &TInflightPoint::CommitTimestamp);
                    if (nextPoint != job->Points.begin()) {
                        const auto& point = *std::prev(nextPoint);
                        if (point->CommitTimestamp != event->Time) {
                            changes.push_back({event->Time, index, point.Get()});
                        }
                    }
                }
            } else if (policyOwners.contains(owner.Id)) {
                for (auto event = After(job->Events, begin, &TEventObservation::Time); event != job->Events.end() && event->Time < end; ++event) {
                    policyChanges.push_back(event->Time);
                }
            }
        }
        if (policyOwners.size() == owners.size()) {
            return false;
        }
        std::ranges::sort(policyChanges);
        auto nextPolicy = policyChanges.begin();
        std::ranges::sort(changes, {}, &TChange::Time);
        std::vector<TSelected> selected(owners.size());
        TCommits regularCommits;
        TCommits policyCommits;
        std::multiset<i64> olderEpochs;
        THashMap<TStreamId, TStreamBoundsIndex> streams;
        std::optional<THashMap<TStreamId, TLocalAggregate>> policyStreams;
        auto next = changes.begin();
        for (auto time = begin; time < end;) {
            while (nextFuture != Future.end() && nextFuture->Time == time) {
                ++nextFuture;
            }
            const auto& future = *std::prev(nextFuture);
            while (nextPolicy != policyChanges.end() && *nextPolicy == time) {
                policyStreams.reset();
                ++nextPolicy;
            }
            for (; next != changes.end() && next->Time == time; ++next) {
                const auto& owner = owners[next->OwnerIndex];
                const bool usesPolicy = policyOwners.contains(owner.Id);
                auto& commits = usesPolicy ? policyCommits : regularCommits;
                auto& previous = selected[next->OwnerIndex];
                const auto* point = next->Point;
                if (indexLateData) {
                    const auto* event = At(GetOrCrash(Jobs, owner.Job).Events, time);
                    GetOrCrash(lateDataSources, owner.Origin->StreamId).Select(sourceIndices[next->OwnerIndex], point, event);
                    if (point == previous.Point) {
                        continue;
                    }
                }
                if (previous.Point) {
                    commits.erase(previous.Commit);
                    if (previous.Point->Epoch < members->Epoch) {
                        olderEpochs.erase(olderEpochs.find(previous.Point->Epoch));
                    }
                    if (!usesPolicy) {
                        for (const auto& [streamId, bounds] : previous.Point->Bounds) {
                            GetOrCrash(streams, streamId).Update(bounds, /*add*/ false);
                        }
                    }
                }
                previous.Point = point;
                if (point->Epoch < members->Epoch) {
                    olderEpochs.insert(point->Epoch);
                }
                if (usesPolicy) {
                    policyStreams.reset();
                }
                previous.Commit = commits.emplace(point->CommitTimestamp, owner.Id);
                if (!usesPolicy) {
                    for (const auto& [streamId, bounds] : point->Bounds) {
                        streams[streamId].Update(bounds, /*add*/ true);
                    }
                }
            }

            TSnapshot snapshot;
            if (regularCommits.size() + policyCommits.size() == owners.size()) {
                snapshot.Epoch = olderEpochs.empty() ? members->Epoch : *olderEpochs.begin();
                snapshot.MembershipTime = members->Time;
                snapshot.CoverageSince = std::max(members->Time, future.Time);
                snapshot.ParentLimit = regularCommits.begin()->first;
                snapshot.LatestCommit = regularCommits.rbegin()->first;
                for (const auto& [streamId, index] : streams) {
                    auto aggregate = index.Get(PhysicalTime(snapshot.ParentLimit));
                    if (indexLateData) {
                        aggregate.Event = InfinitySystemTimestamp;
                    }
                    snapshot.Streams.emplace(streamId, std::move(aggregate));
                }
                for (auto& [_, index] : lateDataSources) {
                    index.MergeEventsInto(&snapshot);
                }
                if (!policyCommits.empty()) {
                    snapshot.ParentLimit = std::min(snapshot.ParentLimit, policyCommits.begin()->first);
                    snapshot.LatestCommit = std::max(snapshot.LatestCommit, policyCommits.rbegin()->first);
                    // Without the percentile rule, healthy owners affect the policy only through their membership.
                    if (!policyStreams) {
                        policyStreams = Collect(time, spec, nullptr, nullptr, &policyOwners).Streams;
                    }
                    for (const auto& [streamId, stream] : *policyStreams) {
                        snapshot.MergeBounds(streamId, stream.Bounds, stream.System, stream.Event, stream.EmptyOrSuspended);
                    }
                }
                snapshot.MergeFuture(future);
            } else {
                policyStreams.reset();
            }
            PreparedAggregates.push_back({time, std::move(snapshot)});
            time = std::min({next == changes.end() ? end : next->Time,
                nextFuture == Future.end() ? end : nextFuture->Time,
                nextPolicy == policyChanges.end() ? end : *nextPolicy});
        }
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
        auto observed = [] (const auto& entry) {
            return entry.Time;
        };
        addChanges(Membership, observed);
        addChanges(Future, observed);
        for (const auto& [_, job] : Jobs) {
            addChanges(job.Points, &TInflightPoint::CommitTimestamp);
            addChanges(job.Events, observed);
        }
        std::ranges::sort(times);
        times.erase(std::unique(times.begin(), times.end()), times.end());
        for (const auto time : times) {
            PreparedAggregates.push_back({time, Collect(time, spec)});
        }
    }

    void AppendAggregate(TAggregatePoint point)
    {
        if (Aggregates.empty() && point.Snapshot.Epoch < 0) {
            return;
        }
        if (!Aggregates.empty() && Aggregates.back().CanExtendTo(point.Snapshot)) {
            return;
        }

        Aggregates.push_back(std::move(point));
        constexpr int PointsPerLevel = 100;
        for (auto newest = std::ssize(Aggregates) - 1; newest >= PointsPerLevel; newest -= PointsPerLevel) {
            const auto oldest = newest - PointsPerLevel;
            if (Aggregates[oldest].Level != Aggregates[newest].Level) {
                break;
            }
            // Promote the oldest pair, keeping the original witness and its parent time limit.
            Aggregates[oldest].Absorb(Aggregates[oldest + 1]);
            Aggregates.erase(Aggregates.begin() + oldest + 1);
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
        for (auto& point : PreparedAggregates) {
            AppendAggregate(std::move(point));
        }
        PreparedAggregates.clear();
        AggregateBarrierTimestamp = PreparedBarrier;
        if (!Membership.empty()) {
            const auto keepFrom = std::min(KeepFrom, AggregateBarrierTimestamp);
            RetainedFrom = std::max(RetainedFrom, keepFrom);
            TrimBefore(&Aggregates, RetainedFrom, &TAggregatePoint::Time);
            const auto rawFloor = std::max(RetainedFrom, AggregateBarrierTimestamp);
            TrimBefore(&Membership, rawFloor, &TMembership::Time);
            TrimBefore(&Future, rawFloor, &TFutureBounds::Time);
            EraseNodesIf(Jobs, [&] (const auto& entry) {
                const auto& lastMembership = entry.second.LastMembershipTime;
                return !lastMembership || *lastMembership < Membership.front().Time;
            });
        }
        i64 count = 0;
        // A query at the boundary still needs the last observation at or before it.
        for (auto& [_, job] : Jobs) {
            const auto rawFloor = std::max(RetainedFrom, AggregateBarrierTimestamp);
            TrimBefore(&job.Points, rawFloor, &TInflightPoint::CommitTimestamp);
            TrimBefore(&job.Events, rawFloor, &TEventObservation::Time);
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
            for (const auto& point : *batch) {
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
        TResolution result{
            .Event = snapshot.Epoch == epoch ? std::min(PhysicalTime(limit), stream->Event) : ZeroSystemTimestamp,
            .Epoch = latest.Epoch >= 0 && snapshot.MembershipTime == latest.MembershipTime ? snapshot.Epoch : -1,
        };
        const auto parentLimit = snapshot.ParentLimit;
        const auto bounds = stream->Bounds;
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
            status->Bounds = local->Bounds;
            if (snapshot.Epoch == epoch && snapshot.MatchesCurrentReports) {
                status->Progress->SystemWatermark = std::max(
                    status->Progress->SystemWatermark,
                    std::min(PhysicalTime(observedAt), local->System));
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
        AggregatePointCount_ += std::ssize(history->Aggregates);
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
