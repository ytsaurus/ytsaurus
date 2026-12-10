#include "memory_tracker.h"
#include "tmpfs_manager.h"

#ifdef _linux_
#include <yt/yt/library/containers/instance.h>
#endif

#include <yt/yt/server/tools/proc.h>
#include <yt/yt/server/tools/tools.h>

#include <yt/yt/core/misc/proc.h>
#include <yt/yt/core/misc/statistics.h>

#include <library/cpp/yt/string/string.h>

#include <library/cpp/yt/system/traceless_guard.h>

#include <util/stream/file.h>

namespace NYT::NJobProxy {

const static NLogging::TLogger Logger("MemoryTracker");

#ifdef _linux_
const int CommandLineMaxLength = 1_KB;
#endif

using namespace NTools;
using namespace NStatisticPath;

////////////////////////////////////////////////////////////////////////////////

void TProcessMemoryStatistics::Register(TRegistrar registrar)
{
    registrar.Parameter("pid", &TThis::Pid)
        .Default(-1);
    registrar.Parameter("cmdline", &TThis::Cmdline)
        .Default({});
    registrar.Parameter("rss", &TThis::Rss)
        .Default(0);
    registrar.Parameter("shared", &TThis::Shared)
        .Default(0);
}

////////////////////////////////////////////////////////////////////////////////

TMemoryTracker::TMemoryTracker(
    TMemoryTrackerConfigPtr config,
    IUserJobEnvironmentPtr environment,
    TTmpfsManagerPtr tmpfsManager,
    bool trackTmpfsVolumeUsage)
    : Config_(std::move(config))
    , Environment_(std::move(environment))
    , TmpfsManager_(std::move(tmpfsManager))
    , TrackTmpfsVolumeUsage_(trackTmpfsVolumeUsage)
{
    YT_VERIFY(Environment_);
}

void TMemoryTracker::DumpMemoryUsageStatistics(TStatistics* statistics, const TStatisticPath& prefixPath)
{
    statistics->AddSample(prefixPath / "current_memory"_L, GetMemoryStatistics()->Total);
    statistics->AddSample(prefixPath / "max_memory"_L, MaxMemoryUsage_);

    if (TrackTmpfsVolumeUsage_) {
        statistics->AddSample(prefixPath / "max_memory_including_tmpfs"_L, MaxMemoryUsageIncludingTmpfs_);
    }

    statistics->AddSample(prefixPath / "cumulative_memory_mb_sec"_L, CumulativeMemoryUsageMBSec_);
    statistics->AddSample(prefixPath / "peak_resident_anon"_L, PeakResidentAnon_);
}

i64 TMemoryTracker::GetMemoryUsage()
{
    return GetMemoryUsage(GetMemoryStatistics()->Total);
}

i64 TMemoryTracker::GetMemoryUsage(const TJobEnvironmentMemoryStatistics& statistics) const
{
    auto memoryUsage = statistics.ResidentAnon + statistics.TmpfsUsage;
    if (Config_->IncludeMemoryMappedFiles) {
        memoryUsage += statistics.MappedFile;
    }

    return memoryUsage;
}

TJobMemoryStatisticsPtr TMemoryTracker::GetMemoryStatistics()
{
    auto guard = TracelessGuard(MemoryStatisticsLock_);

    auto now = TInstant::Now();

    if (Config_->MemoryStatisticsCachePeriod > TDuration::Zero() &&
        LastMemoryMeasureTime_ + Config_->MemoryStatisticsCachePeriod >= now &&
        CachedMemoryStatistics_)
    {
        return CachedMemoryStatistics_;
    }

#ifdef _linux_
    bool trackTmpfsVolumeUsage = TrackTmpfsVolumeUsage_ && TmpfsManager_->HasTmpfsVolumes();

    auto jobMemoryStatistics = New<TJobMemoryStatistics>();
    bool hasProcessMemorySample = true;
    if (auto environmentMemoryStatistics = Environment_->GetMemoryStatistics();
        environmentMemoryStatistics.IsOK() && environmentMemoryStatistics.Value())
    {
        jobMemoryStatistics->Total = *environmentMemoryStatistics.Value();
        if (trackTmpfsVolumeUsage) {
            // Porto container counters omit files copied into tmpfs by the job proxy.
            // Measure tmpfs volumes directly; mapped tmpfs pages may be overcounted
            // when include_memory_mapped_files is enabled.
            jobMemoryStatistics->Total.TmpfsUsage = std::max(
                jobMemoryStatistics->Total.TmpfsUsage,
                TmpfsManager_->GetAggregatedTmpfsUsage());
        }
    } else {
        std::vector<int> pids;

        try {
            pids = Environment_->GetJobPids();
            if (auto pid = Environment_->GetJobRootPid();
                pid && std::find(pids.begin(), pids.end(), *pid) == pids.end())
            {
                pids.push_back(*pid);
            }

            YT_TLOG_DEBUG("Job process pids collected")
                .With("Pids", pids);
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to get list of user job processes")
                .With(ex);

            if (trackTmpfsVolumeUsage) {
                // The user process may not exist yet while artifacts are copied into tmpfs.
                jobMemoryStatistics->Total.TmpfsUsage = TmpfsManager_->GetAggregatedTmpfsUsage();
                MaxMemoryUsageIncludingTmpfs_ = std::max<i64>(
                    MaxMemoryUsageIncludingTmpfs_,
                    GetMemoryUsage(jobMemoryStatistics->Total));
            }

            return jobMemoryStatistics;
        }

        hasProcessMemorySample = !pids.empty();

        if (Config_->UseSMapsMemoryTracker && TmpfsManager_->HasTmpfsVolumes()) {
            TMemoryMappingStatistics memoryMappingStatistics;
            i64 skippedBecauseOfTmpfs = 0;
            for (auto pid : pids) {
                TString smaps;
                try {
                    smaps = RunTool<TReadProcessSmapsTool>(pid);
                } catch (const std::exception& ex) {
                    YT_TLOG_WARNING("Failed to read process smaps")
                        .With("Pid", pid)
                        .With(ex);
                    continue;
                }

                for (const auto& segment : ParseMemoryMappings(smaps)) {
                    YT_TLOG_DEBUG("Memory segment parsed")
                        .With("Pid", pid)
                        .With("DeviceId", segment.DeviceId)
                        .With("PrivateClean", segment.Statistics.PrivateClean)
                        .With("PrivateDirty", segment.Statistics.PrivateDirty)
                        .With("SharedClean", segment.Statistics.SharedClean)
                        .With("SharedDirty", segment.Statistics.SharedDirty);

                    if (segment.DeviceId && TmpfsManager_->IsTmpfsDevice(*segment.DeviceId)) {
                        skippedBecauseOfTmpfs += segment.Statistics.SharedClean + segment.Statistics.SharedDirty;
                        continue;
                    }
                    memoryMappingStatistics += segment.Statistics;
                }
            }

            jobMemoryStatistics->Total.ResidentAnon = memoryMappingStatistics.PrivateClean + memoryMappingStatistics.PrivateDirty;
            jobMemoryStatistics->Total.MappedFile = memoryMappingStatistics.SharedClean + memoryMappingStatistics.SharedDirty;

            YT_TLOG_DEBUG("Job memory statistics updated")
                .With("ResidentAnon", jobMemoryStatistics->Total.ResidentAnon)
                .With("MappedFile", jobMemoryStatistics->Total.MappedFile)
                .With("SkippedBecauseOfTmpfs", skippedBecauseOfTmpfs);
        } else {
            for (auto pid : pids) {
                try {
                    auto memoryUsage = GetProcessMemoryUsage(pid);
                    auto processName = GetProcessName(pid);
                    auto commandLine = GetProcessCommandLine(pid);

                    if (!commandLine.empty() && commandLine[0].ends_with("/portod")) {
                        YT_TLOG_DEBUG("Memory tracker found portod, ignoring")
                            .With("Pid", pid)
                            .With("CommandLine", commandLine)
                            .With("Rss", memoryUsage.Rss)
                            .With("Shared", memoryUsage.Shared);
                        continue;
                    }

                    i64 majorPageFaults = 0;
                    try {
                        majorPageFaults = GetProcessCumulativeMajorPageFaults(pid);
                    } catch (const std::exception& ex) {
                        YT_TLOG_WARNING("Failed to get process major page fault count")
                            .With("Pid", pid)
                            .With(ex);
                    }

                    auto processMemoryStatistics = New<TProcessMemoryStatistics>();
                    processMemoryStatistics->Pid = pid;
                    processMemoryStatistics->Cmdline = commandLine;
                    processMemoryStatistics->Rss = memoryUsage.Rss;
                    processMemoryStatistics->Shared = memoryUsage.Shared;
                    jobMemoryStatistics->ProcessesStatistics.push_back(processMemoryStatistics);

                    YT_TLOG_DEBUG("Process memory statistics collected")
                        .With("Pid", pid)
                        .With("ProcessName", processName)
                        .With("CommandLine", TruncateString(Format("%v", commandLine), CommandLineMaxLength))
                        .With("Rss", memoryUsage.Rss)
                        .With("Shared", memoryUsage.Shared)
                        .With("MajorPageFaults", majorPageFaults);

                    // RSS from /proc/pid/statm includes all pages resident to current process,
                    // including memory-mapped files and shared memory.
                    // Since we want to account shared memory separately, let's subtract it here.
                    jobMemoryStatistics->Total.ResidentAnon += (memoryUsage.Rss - memoryUsage.Shared);
                    jobMemoryStatistics->Total.MappedFile += memoryUsage.Shared;

                    jobMemoryStatistics->Total.MajorPageFaults += majorPageFaults;
                } catch (const std::exception& ex) {
                    YT_TLOG_WARNING("Failed to collect process memory statistics")
                        .With("Pid", pid)
                        .With(ex);
                }
            }
        }

        jobMemoryStatistics->Total.TmpfsUsage = TmpfsManager_->GetAggregatedTmpfsUsage();
    }

    PeakResidentAnon_ = std::max<i64>(PeakResidentAnon_, jobMemoryStatistics->Total.ResidentAnon);

    // NB: TmpfsUsage is not accounted into "max_memory" for historical reasons.
    auto memoryUsage = jobMemoryStatistics->Total.ResidentAnon + jobMemoryStatistics->Total.MappedFile;
    MaxMemoryUsage_ = std::max<i64>(MaxMemoryUsage_, memoryUsage);
    MaxMemoryUsageIncludingTmpfs_ = std::max<i64>(
        MaxMemoryUsageIncludingTmpfs_,
        GetMemoryUsage(jobMemoryStatistics->Total));

    if (now > LastMemoryMeasureTime_) {
        CumulativeMemoryUsageMBSec_ += memoryUsage * (now - LastMemoryMeasureTime_).SecondsFloat() / 1_MB;
    }

    YT_TLOG_DEBUG("Job memory statistics updated")
        .With("ResidentAnon", jobMemoryStatistics->Total.ResidentAnon)
        .With("MappedFile", jobMemoryStatistics->Total.MappedFile)
        .With("TmpfsUsage", jobMemoryStatistics->Total.TmpfsUsage);

    LastMemoryMeasureTime_ = now;
    // Do not cache preparation-era samples taken before any user process exists,
    // so tmpfs growth during preparation and process startup are observed immediately.
    if (!TrackTmpfsVolumeUsage_ || hasProcessMemorySample) {
        CachedMemoryStatistics_ = jobMemoryStatistics;
    } else {
        CachedMemoryStatistics_.Reset();
    }

    return jobMemoryStatistics;

#else
    return New<TJobMemoryStatistics>();
#endif
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
