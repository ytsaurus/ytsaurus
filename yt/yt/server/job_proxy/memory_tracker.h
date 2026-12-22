#pragma once

#include "environment.h"
#include "public.h"

#include <yt/yt/core/misc/proc.h>

#include <yt/yt/core/ytree/yson_struct.h>

#include <library/cpp/yt/system/spin_lock.h>

namespace NYT::NJobProxy {

////////////////////////////////////////////////////////////////////////////////

struct TProcessMemoryStatistics
    : public NYTree::TYsonStruct
{
    int Pid;
    std::vector<std::string> Cmdline;
    i64 Rss;
    i64 Shared;

    REGISTER_YSON_STRUCT(TProcessMemoryStatistics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TProcessMemoryStatistics)

////////////////////////////////////////////////////////////////////////////////

struct TJobMemoryStatistics
    : public TRefCounted
{
    TJobEnvironmentMemoryStatistics Total;
    std::vector<TProcessMemoryStatisticsPtr> ProcessesStatistics;
};

DEFINE_REFCOUNTED_TYPE(TJobMemoryStatistics)

////////////////////////////////////////////////////////////////////////////////

class TMemoryTracker
    : public TRefCounted
{
public:
    TMemoryTracker(
        TMemoryTrackerConfigPtr config,
        IUserJobEnvironmentPtr environment,
        TTmpfsManagerPtr tmpfsManager,
        bool trackTmpfsVolumeUsage);

    void DumpMemoryUsageStatistics(
        TStatistics* statistics,
        const NStatisticPath::TStatisticPath& prefixPath);

    i64 GetMemoryUsage();

    TJobMemoryStatisticsPtr GetMemoryStatistics();

private:
    const TMemoryTrackerConfigPtr Config_;
    const IUserJobEnvironmentPtr Environment_;
    const TTmpfsManagerPtr TmpfsManager_;
    const bool TrackTmpfsVolumeUsage_;

    std::atomic<i64> CumulativeMemoryUsageMBSec_ = 0;
    std::atomic<i64> MaxMemoryUsage_ = 0;
    std::atomic<i64> MaxMemoryUsageIncludingTmpfs_ = 0;
    std::atomic<i64> PeakResidentAnon_ = 0;

    YT_DECLARE_SPIN_LOCK(TSpinLock, MemoryStatisticsLock_);

    TInstant LastMemoryMeasureTime_ = TInstant::Now();

    TJobMemoryStatisticsPtr CachedMemoryStatistics_;

    i64 GetMemoryUsage(const TJobEnvironmentMemoryStatistics& statistics) const;
};

DEFINE_REFCOUNTED_TYPE(TMemoryTracker)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
