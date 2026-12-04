#include "window_progress_tracker.h"

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <deque>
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

// Consecutive worker heartbeats overlap at the last sampled commit.
std::optional<TTimestamp> FindHeartbeatGap(TTimestamp previous, TTimestamp first)
{
    if (first > previous && first.Underlying() - previous.Underlying() > 1) {
        return TTimestamp(previous.Underlying() + 1);
    }
    return std::nullopt;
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
    bool Known = false;
    bool HasCompletedPartition = false;
    std::vector<TOwner> Owners;

    bool SameAs(const TMembership& other) const
    {
        return Known == other.Known && Owners == other.Owners &&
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
    bool Full = false;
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
        return Full == other.Full && MembershipTime == other.MembershipTime && CoverageSince == other.CoverageSince;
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
        return ValidBefore == MaxTimestamp && Snapshot.HasSameCoverage(next) &&
            Snapshot.ParentLimit == next.ParentLimit && Snapshot.Streams == next.Streams;
    }

    void Absorb(const TAggregatePoint& next)
    {
        const auto eventBoundDecreases = [&] (const auto& item) {
            const auto& [streamId, stream] = item;
            const auto* nextStream = next.Snapshot.Streams.FindPtr(streamId);
            return !nextStream || nextStream->Event < stream.Event;
        };
        if (!Snapshot.HasSameCoverage(next.Snapshot) || std::ranges::any_of(Snapshot.Streams, eventBoundDecreases)) {
            ValidBefore = std::min(ValidBefore, next.Time);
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

struct TRawPoint
{
    TTimestamp Time;
    // A null point marks the first skipped commit.
    TInflightPointPtr Point;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

void AppendPendingInflightPoints(
    TPendingInflightPoints* pending,
    const std::vector<TInflightPointPtr>& history)
{
    auto& points = pending->Points;
    bool first = true;
    for (const auto& point : history) {
        if (!point || point->CommitTimestamp == NullTimestamp) {
            continue;
        }
        const auto timestamp = point->CommitTimestamp;
        const bool firstInHeartbeat = std::exchange(first, false);
        if (!points.empty() && timestamp <= points.back()->CommitTimestamp) {
            continue;
        }
        if (pending->FirstSkippedTimestamp == MaxTimestamp && std::ssize(points) < MaxPendingInflightPointsPerJob) {
            if (points.empty()) {
                pending->FirstReportedCommitTimestamp = timestamp;
            } else if (firstInHeartbeat) {
                pending->FirstSkippedTimestamp = FindHeartbeatGap(points.back()->CommitTimestamp, timestamp).value_or(MaxTimestamp);
            }
            points.push_back(point);
        } else {
            pending->FirstSkippedTimestamp = std::min(pending->FirstSkippedTimestamp, points.back()->CommitTimestamp);
            points.back() = point;
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

struct TWindowProgressTracker::TComputationHistory
{
    struct TJobHistory
    {
        std::deque<TRawPoint> Points;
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

    void AddGap(std::deque<TRawPoint>* points, TTimestamp time)
    {
        // An overlapping heartbeat may already have supplied a point in the missing interval.
        points->erase(std::ranges::lower_bound(*points, time, {}, &TRawPoint::Time), points->end());
        points->push_back({time, nullptr});
        if (time < AggregateBarrierTimestamp) {
            // A delayed heartbeat can invalidate an interval already compacted past this commit.
            auto next = After(Aggregates, time, &TAggregatePoint::Time);
            if (next != Aggregates.begin()) {
                auto& prior = *std::prev(next);
                prior.ValidBefore = std::min(prior.ValidBefore, time);
            }
            Aggregates.erase(next, Aggregates.end());
        }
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
        members.Known = observation != nullptr;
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
        if (Membership.empty() && spec->SourceStreams.empty() && !members.HasCompletedPartition && members.Known) {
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
        if (!members || !members->Known || !future ||
            (members->Owners.empty() && !members->HasCompletedPartition && future->Bounds.empty()))
        {
            return {};
        }

        struct TSelected
        {
            const TOwner* Owner = nullptr;
            const TInflightPoint* Point = nullptr;
            const TEventObservation* Event = nullptr;
        };

        std::vector<TSelected> selected;
        std::vector<TSourceWatermarkPartition> policyPartitions;
        const auto& generator = spec->WatermarkStrategy->WatermarkGenerator;
        const bool useSourceRules = generator && HasSourceWatermarkRules(generator);
        TSnapshot result;
        result.MembershipTime = members->Time;
        result.CoverageSince = std::max(members->Time, future->Time);
        result.MatchesCurrentReports = observation != nullptr;
        for (const auto& owner : members->Owners) {
            const auto* job = owner.Job ? Jobs.FindPtr(owner.Job) : nullptr;
            if (!job) {
                return {};
            }
            auto next = After(job->Points, time, &TRawPoint::Time);
            if (next == job->Points.begin()) {
                return {};
            }
            const auto& point = std::prev(next)->Point;
            if (!point) {
                return {};
            }
            if (result.MatchesCurrentReports) {
                const auto* report = observation->JobReports.FindPtr(owner.Job);
                const auto latest = report && *report ? (*report)->GetLatestInflightPoint() : nullptr;
                result.MatchesCurrentReports = latest && (*report)->Epoch == point->Epoch &&
                    latest->CommitTimestamp == point->CommitTimestamp;
            }
            result.LatestCommit = std::max(result.LatestCommit, point->CommitTimestamp);
            result.ParentLimit = std::min(result.ParentLimit, point->CommitTimestamp);
            auto* event = At(job->Events, time);
            if (event && (event->Time < point->CommitTimestamp || (event->CommitTimestamp != NullTimestamp && event->CommitTimestamp < point->CommitTimestamp)))
            {
                event = nullptr;
            }
            // A missing commit may already appear in the current status. Its health evidence
            // cannot amend the older point. A recovery also cancels stale suppression.
            const bool sameCommit = event && event->CommitTimestamp == point->CommitTimestamp;
            selected.push_back({&owner, point.Get(), sameCommit ? event : nullptr});
            if (owner.Origin && useSourceRules) {
                auto eventBound = InfinitySystemTimestamp;
                for (const auto& [streamId, bounds] : point->Bounds) {
                    if (IsAffectedBySourceWatermarkRules(spec, owner.Origin->StreamId, streamId)) {
                        const auto value = bounds.MinEventTimestamp.value_or(PhysicalTime(point->CommitTimestamp));
                        eventBound = std::min({eventBound, value, PhysicalTime(point->CommitTimestamp)});
                    }
                }
                auto idle = point->IdleTimestamp;
                auto unavailable = point->UnavailableTimestamp;
                if (event) {
                    idle = sameCommit ? point->IdleTimestamp : std::nullopt;
                    unavailable = sameCommit ? event->Unavailable : std::nullopt;
                }
                policyPartitions.push_back({
                    .PartitionId = owner.Id,
                    .Origin = *owner.Origin,
                    .EventWatermark = eventBound,
                    .IdleTimestamp = idle,
                    .UnavailableTimestamp = unavailable,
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
                    const auto observed = row.Event ? PhysicalTime(row.Event->Time) : physical;
                    event = std::max(event, std::min(*lowerBound, observed));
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
        result.Full = true;
        return result;
    }

    bool TryPrepareIndexedAggregates(TTimestamp begin, TTimestamp end, const TComputationSpecPtr& spec)
    {
        const auto generator = spec->SourceStreams.empty() ? nullptr : spec->WatermarkStrategy->WatermarkGenerator;
        const auto* members = At(Membership, begin);
        const auto nextLayout = After(Membership, begin, &TMembership::Time);
        auto nextFuture = After(Future, begin, &TFutureBounds::Time);
        if (!members || !members->Known || members->Owners.empty() || nextFuture == Future.begin() ||
            (nextLayout != Membership.end() && nextLayout->Time < end) || (generator && generator->LateDataPartitions))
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
            if (generator && owner.Origin && generator->UnavailablePartitionGroups) {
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
            auto it = After(job->Points, begin, &TRawPoint::Time);
            if (it != job->Points.begin()) {
                --it;
            }
            for (; it != job->Points.end() && it->Time < end; ++it) {
                const auto& point = it->Point;
                if (point && generator && owner.Origin && ((generator->IdlePartitions && point->IdleTimestamp) || (generator->UnavailablePartitionGroups && point->UnavailableTimestamp)))
                {
                    policyOwners.insert(owner.Id);
                }
                changes.push_back({std::max(begin, it->Time), index, point.Get()});
            }
            if (policyOwners.contains(owner.Id)) {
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
                if (previous.Point) {
                    commits.erase(previous.Commit);
                    if (!usesPolicy) {
                        for (const auto& [streamId, bounds] : previous.Point->Bounds) {
                            GetOrCrash(streams, streamId).Update(bounds, /*add*/ false);
                        }
                    }
                }
                const auto* point = next->Point;
                previous.Point = point;
                if (usesPolicy) {
                    policyStreams.reset();
                }
                if (!point) {
                    continue;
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
                snapshot.Full = true;
                snapshot.MembershipTime = members->Time;
                snapshot.CoverageSince = std::max(members->Time, future.Time);
                snapshot.ParentLimit = regularCommits.begin()->first;
                snapshot.LatestCommit = regularCommits.rbegin()->first;
                for (const auto& [streamId, index] : streams) {
                    snapshot.Streams.emplace(streamId, index.Get(PhysicalTime(snapshot.ParentLimit)));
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
        const auto last = current.Full && current.ParentLimit != MaxTimestamp ? current.ParentLimit : NullTimestamp;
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
                const auto time = projection(*it);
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
            addChanges(job.Points, observed);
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
        if (Aggregates.empty() && !point.Snapshot.Full) {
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
            TrimBefore(&job.Points, rawFloor, &TRawPoint::Time);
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
            if (!points.empty()) {
                if (auto gap = FindHeartbeatGap(points.back().Time, batch->FirstReportedCommitTimestamp)) {
                    history->AddGap(&points, *gap);
                }
            }
            for (const auto& point : batch->Points) {
                if (!point || point->CommitTimestamp == NullTimestamp ||
                    (!points.empty() && point->CommitTimestamp <= points.back().Time))
                {
                    continue;
                }
                if (batch->FirstSkippedTimestamp != MaxTimestamp && point == batch->Points.back()) {
                    history->AddGap(&points, batch->FirstSkippedTimestamp);
                }
                if (point->Epoch != epoch || point->Bounds.size() != streamIds.size() ||
                    std::ranges::any_of(streamIds, [&] (const auto& streamId) {
                        return !point->Bounds.contains(streamId);
                    }))
                {
                    continue;
                }
                points.push_back({point->CommitTimestamp, point});
            }
        }
        const auto* observation = observations.FindPtr(computationId);
        history->Observe(spec, observation, partitions[computationId], observedAt, epoch);
        TSourceWatermarkPolicyResult policy;
        auto snapshot = history->Collect(observedAt, spec, observation, &policy);
        if (snapshot.Full && snapshot.MatchesCurrentReports && !spec->SourceStreams.empty() && spec->WatermarkStrategy->WatermarkGenerator) {
            result.SourcePolicies.emplace(computationId, std::move(policy));
        }
        current.emplace(computationId, std::move(snapshot));
    }

    struct TResolution
    {
        TSystemTimestamp Event;
        EStreamState State = EStreamState::Active;
        bool Covered = true;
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
        if (!snapshot.Full || !stream) {
            cache.emplace(limit, std::nullopt);
            return std::nullopt;
        }
        auto& history = *GetOrCrash(histories, computationId);
        history.KeepFrom = std::min(history.KeepFrom, limit);
        const auto& latest = GetOrCrash(current, computationId);
        TResolution result{
            .Event = std::min(PhysicalTime(limit), stream->Event),
            .Covered = latest.MatchesCurrentReports && snapshot.MembershipTime == latest.MembershipTime,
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
            result.Covered &= prior->Covered;
        }
        if (bounds.Empty && parentState == EStreamState::Completed) {
            result.State = EStreamState::Completed;
        } else if (bounds.Suspended || (emptyOrSuspended && parentState >= EStreamState::Drained)) {
            result.State = EStreamState::Drained;
        }
        cache.emplace(limit, result);
        return result;
    };

    std::vector<bool> incomplete(Streams_.size());
    for (int index = 0; index < std::ssize(Streams_); ++index) {
        const auto progress = resolve(resolve, index, observedAt);
        incomplete[index] = !progress || !progress->Covered;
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
        if (snapshot.Full && local) {
            status->Time = snapshot.LatestCommit == NullTimestamp ? observedAt : snapshot.LatestCommit;
            status->Bounds = local->Bounds;
            if (snapshot.MatchesCurrentReports) {
                status->Progress->SystemWatermark = std::max(
                    status->Progress->SystemWatermark,
                    std::min(PhysicalTime(observedAt), local->System));
            }
            if (progress) {
                if (progress->Covered) {
                    status->Progress->Epoch = epoch;
                    status->Progress->State = progress->State;
                }
                status->Progress->EventWatermark = std::max(status->Progress->EventWatermark, progress->Event);
            }
        }
        result.Streams[computationId].emplace(localId, std::move(status));
    }

    // An incomplete child can still need a parent that its traversal has not reached.
    for (int index = std::ssize(Streams_) - 1; index >= 0; --index) {
        if (incomplete[index]) {
            const auto& stream = Streams_[index];
            GetOrCrash(histories, stream.ComputationId)->KeepFrom = NullTimestamp;
            for (int parent : stream.Parents) {
                incomplete[parent] = true;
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
