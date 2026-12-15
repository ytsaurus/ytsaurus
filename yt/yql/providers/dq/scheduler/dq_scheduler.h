#pragma once

#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/monotonic.h>

#include <contrib/ydb/library/yql/providers/dq/counters/counters.h>
#include <contrib/ydb/library/yql/providers/dq/api/protos/dqs.pb.h>
#include <contrib/ydb/library/yql/dq/proto/dq_tasks.pb.h>
#include <yt/yql/providers/dq/config/config.pb.h>
#include <yql/essentials/providers/common/metrics/metrics_registry.h>

#include <util/generic/maybe.h>

namespace NYql::NDq {

enum class EAllocationStatus {
    NotAllocatedNoFreeCapacity,
    NotAllocatedUnclassified,
};

const char* GetAllocationStatusName(EAllocationStatus status);

class IScheduler {
public:
    using TPtr = std::unique_ptr<IScheduler>;

    static TPtr Make(
        const NProto::TDqConfig::TScheduler& schedulerConfig = {},
        IMetricsRegistryPtr metricsRegistry = {},
        size_t targetCapacity = 0,
        size_t targetReservedSlots = 0);

    virtual ~IScheduler() = default;

    class TWaitInfo {
    public:
        const NYql::NDqProto::TAllocateWorkersRequest Request;
        const NActors::TActorId Sender;
        const TInstant StartTime; // Wall-clock enqueue time for monitoring.
        const THashMap<TString, size_t> RequiredSlotsPerCluster;

        TCounters Stat;
        mutable THashMap<TString, int> ResLeft;

        TWaitInfo(const NYql::NDqProto::TAllocateWorkersRequest& record, const NActors::TActorId& sender);

        // Countdown timestamps must use the same monotonic clock (actor runtime in GWM).
        void ApplyAllocationStatus(EAllocationStatus status, const NActors::TMonotonic& now) const;
        EAllocationStatus GetAllocationStatus() const;
        bool IsAllocationTimeoutCountdownStarted() const;
        TDuration GetAllocationTimeoutElapsed(const NActors::TMonotonic& now) const;
        bool IsAllocationTimeoutExpired(const NActors::TMonotonic& now) const;

    private:
        mutable EAllocationStatus AllocationStatus = EAllocationStatus::NotAllocatedUnclassified;
        mutable TMaybe<NActors::TMonotonic> AllocationTimeoutCountdownStartedAt;
    };

    enum class ESuspendStatus {
        Accepted,
        PerUserLimit,
        GlobalLimit,
    };

    struct TSuspendResult {
        ESuspendStatus Status = ESuspendStatus::Accepted;
        ui64 WaitingOperations = 0;
        ui64 Limit = 0;
    };

    virtual TSuspendResult Suspend(TWaitInfo&& info) = 0;

    struct TGraphTaskLimit
    {
        size_t Value = 0;
        const char* Source = nullptr;
    };

    virtual TGraphTaskLimit GetGraphTaskLimit() const = 0;

    virtual size_t GetRunningTasksPerUserLimit() const = 0;

    virtual void ReleaseRunningTasks(const TString& user, size_t count) = 0;

    virtual std::vector<NActors::TActorId> Cleanup() = 0;

    virtual size_t UpdateMetrics(bool updateRunningLimitedQueueSize = true) = 0;

    using TProcessor = std::function<bool(const TWaitInfo& info)>;

    struct TProcessLimits {
        size_t TotalSlots = 0;
        size_t FreeSlots = 0;
        size_t LargeSlotsBudget = std::numeric_limits<size_t>::max();
    };

    virtual void Process(
        const TProcessLimits& limits,
        const TProcessor& processor,
        const TInstant& timestamp = TInstant::Now()) = 0;

    void Process(
        size_t totalWorkersCount,
        size_t freeWorkersCount,
        const TProcessor& processor,
        const TInstant& timestamp = TInstant::Now())
    {
        Process(
            TProcessLimits{
                .TotalSlots = totalWorkersCount,
                .FreeSlots = freeWorkersCount,
            },
            processor,
            timestamp);
    }

    virtual bool HasAllocationTimeoutRequests() const = 0;
    virtual void ProcessAllocationTimeoutRequests(size_t limit, const TProcessor& processor) = 0;

    virtual void ProcessAll(const TProcessor& processor) = 0;

    virtual void ForEach(const std::function<void(const TWaitInfo& info)>& processor) = 0;
};

}
