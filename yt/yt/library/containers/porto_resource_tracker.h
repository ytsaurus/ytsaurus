#pragma once

#include <yt/yt/library/containers/instance.h>
#include <yt/yt/library/containers/public.h>

#include <yt/yt/library/cgroup/process.h>

#include <yt/yt/core/net/address.h>
#include <yt/yt/core/ytree/public.h>

#include <yt/yt/library/process/process.h>
#include <yt/yt/library/profiling/producer.h>

namespace NYT::NContainers {

////////////////////////////////////////////////////////////////////////////////

static constexpr auto ResourceUsageUpdatePeriod = TDuration::MilliSeconds(1000);

////////////////////////////////////////////////////////////////////////////////

using TCpuStatistics = NCGroups::TCpuAccounting::TStatistics;
using TBlockIOStatistics = NCGroups::TBlockIO::TStatistics;
using TMemoryStatistics = NCGroups::TMemory::TStatistics;
using TNetworkStatistics = NCGroups::TNetwork::TStatistics;

////////////////////////////////////////////////////////////////////////////////

struct TVolumeStatistics
{
    std::vector<std::pair<std::string, i64>> VolumeCounts;
};

////////////////////////////////////////////////////////////////////////////////

struct TLayerStatistics
{
    TErrorOr<i64> LayerCounts;
};

////////////////////////////////////////////////////////////////////////////////

struct TTotalStatistics
{
    TCpuStatistics CpuStatistics;
    TMemoryStatistics MemoryStatistics;
    TBlockIOStatistics BlockIOStatistics;
    TNetworkStatistics NetworkStatistics;
    TVolumeStatistics VolumeStatistics;
    TLayerStatistics LayerStatistics;
};

#ifdef _linux_

////////////////////////////////////////////////////////////////////////////////

class TPortoResourceTracker
    : public TRefCounted
{
public:
    TPortoResourceTracker(
        IInstancePtr instance,
        TDuration updatePeriod,
        bool isDeltaTracker = false,
        bool isForceUpdate = false,
        TRange<EStatField> statFields = InstanceStatFields);

    //! Performs a final resource usage update and freezes cached statistics
    //! so subsequent reads do not query a stopped container.
    void Finalize();

    TCpuStatistics GetCpuStatistics() const;

    TBlockIOStatistics GetBlockIOStatistics() const;

    TMemoryStatistics GetMemoryStatistics() const;

    TNetworkStatistics GetNetworkStatistics() const;

    TTotalStatistics GetTotalStatistics() const;

    bool AreResourceUsageStatisticsExpired() const;

    TInstant GetLastUpdateTime() const;

private:
    const IInstancePtr Instance_;
    const TDuration UpdatePeriod_;
    const bool IsDeltaTracker_;
    const bool IsForceUpdate_;
    const std::vector<EStatField> StatFields_;

    mutable std::atomic<TInstant> LastUpdateTime_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, SpinLock_);
    mutable TPromise<void> UpdatePromise_;
    mutable bool Finalized_ = false;
    mutable TResourceUsage ResourceUsage_;
    mutable TResourceUsage ResourceUsageDelta_;

    mutable std::optional<TCpuStatistics> CachedCpuStatistics_;
    mutable std::optional<TMemoryStatistics> CachedMemoryStatistics_;
    mutable std::optional<TBlockIOStatistics> CachedBlockIOStatistics_;
    mutable std::optional<TNetworkStatistics> CachedNetworkStatistics_;
    mutable std::optional<TTotalStatistics> CachedTotalStatistics_;
    mutable TErrorOr<i64> PeakThreadCount_ = 0;

    template <class T, class F>
    T GetStatistics(
        std::optional<T>& cachedStatistics,
        const std::string& statisticsKind,
        F extractor) const;

    TCpuStatistics ExtractCpuStatistics(const TResourceUsage& resourceUsage) const;
    TMemoryStatistics ExtractMemoryStatistics(const TResourceUsage& resourceUsage) const;
    TBlockIOStatistics ExtractBlockIOStatistics(const TResourceUsage& resourceUsage) const;
    TBlockIOStatistics::TIOStatistics ExtractTotalBlockIOStatistics(const TResourceUsage& resourceUsage) const;
    TBlockIOStatistics::TDeviceIOStatistics ExtractBlockIOPerDeviceStatistics(const TResourceUsage& resourceUsage) const;
    TNetworkStatistics ExtractNetworkStatistics(const TResourceUsage& resourceUsage) const;
    TVolumeStatistics ExtractVolumeStatistics(const TResourceUsage& resourceUsage) const;
    TLayerStatistics ExtractLayerStatistics(const TResourceUsage& resourceUsage) const;
    TTotalStatistics ExtractTotalStatistics(const TResourceUsage& resourceUsage) const;

    static TErrorOr<i64> CalculateCounterDelta(
        const TErrorOr<i64>& oldValue,
        const TErrorOr<i64>& newValue);

    static TErrorOr<std::vector<TResourceUsage::TTaggedStat>> CalculateTaggedStatsDelta(
        const TErrorOr<std::vector<TResourceUsage::TTaggedStat>>& oldValue,
        const TErrorOr<std::vector<TResourceUsage::TTaggedStat>>& newValue);

    void ReCalculateResourceUsage(const TResourceUsage& newResourceUsage) const;

    void UpdateResourceUsageStatistics(bool finalize) const;

    void UpdateResourceUsageStatisticsIfExpired() const;

    void DoUpdateResourceUsage() const;
};

DEFINE_REFCOUNTED_TYPE(TPortoResourceTracker)

////////////////////////////////////////////////////////////////////////////////

class TPortoResourceProfiler
    : public NProfiling::TBufferedProducer
{
public:
    TPortoResourceProfiler(
        TPortoResourceTrackerPtr tracker,
        TPodSpecConfigPtr podSpec,
        const NProfiling::TProfiler& profiler = NProfiling::TProfiler{"/porto"});

    void InitializeRefCounted();

    ~TPortoResourceProfiler();

    void CollectSensors(NProfiling::ISensorWriter* writer) override;

private:
    const TPortoResourceTrackerPtr ResourceTracker_;
    const TPodSpecConfigPtr PodSpec_;
    const NConcurrency::TActionQueuePtr UpdateBufferActionQueue_;
    const NConcurrency::TPeriodicExecutorPtr UpdateBufferPeriodicExecutor_;

    void WriteCpuMetrics(
        NProfiling::ISensorWriter* writer,
        TTotalStatistics& totalStatistics,
        i64 timeDeltaUsec);

    void WriteMemoryMetrics(
        NProfiling::ISensorWriter* writer,
        TTotalStatistics& totalStatistics,
        i64 timeDeltaUsec);

    void WriteBlockingIOMetrics(
        NProfiling::ISensorWriter* writer,
        TTotalStatistics& totalStatistics,
        i64 timeDeltaUsec);

    void WriteBlockingIOPerDeviceMetrics(
        NProfiling::ISensorWriter* writer,
        TTotalStatistics& totalStatistics,
        i64 timeDeltaUsec);

    void WriteNetworkMetrics(
        NProfiling::ISensorWriter* writer,
        TTotalStatistics& totalStatistics,
        i64 timeDeltaUsec);

    void WriteVolumeMetrics(
        NProfiling::ISensorWriter* writer,
        TTotalStatistics& totalStatistics,
        i64 timeDeltaUsec);

    void WriteLayerMetrics(
        NProfiling::ISensorWriter* writer,
        TTotalStatistics& totalStatistics,
        i64 timeDeltaUsec);

    void WriteBlockingIOMetrics(
        NProfiling::ISensorWriter* writer,
        const TBlockIOStatistics::TIOStatistics& blockIOStatistics,
        i64 timeDeltaUsec);

    void DoUpdateBuffer();
};

DECLARE_REFCOUNTED_TYPE(TPortoResourceProfiler)
DEFINE_REFCOUNTED_TYPE(TPortoResourceProfiler)

////////////////////////////////////////////////////////////////////////////////

#endif

void EnablePortoResourceTracker(const TPodSpecConfigPtr& podSpec);

} // namespace NYT::NContainers
