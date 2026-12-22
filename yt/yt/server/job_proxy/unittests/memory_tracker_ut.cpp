#include <yt/yt/server/job_proxy/memory_tracker.h>
#include <yt/yt/server/job_proxy/tmpfs_manager.h>

#ifdef _linux_
#include <yt/yt/library/containers/instance.h>
#endif

#include <yt/yt/core/misc/statistics.h>

#include <yt/yt/core/test_framework/framework.h>

#ifdef _linux_

namespace NYT::NJobProxy {

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NStatisticPath;
using namespace testing;

////////////////////////////////////////////////////////////////////////////////

class TUserJobEnvironmentMock
    : public IUserJobEnvironment
{
public:
    MOCK_METHOD(TErrorOr<std::optional<TJobEnvironmentCpuStatistics>>, GetCpuStatistics, (), (const, override));
    MOCK_METHOD(TErrorOr<std::optional<TJobEnvironmentBlockIOStatistics>>, GetBlockIOStatistics, (), (const, override));
    MOCK_METHOD(std::optional<TDuration>, GetBlockIOWatchdogPeriod, (), (const, override));
    MOCK_METHOD(TErrorOr<std::optional<TJobEnvironmentMemoryStatistics>>, GetMemoryStatistics, (), (const, override));
    MOCK_METHOD(TErrorOr<std::optional<TJobEnvironmentNetworkStatistics>>, GetNetworkStatistics, (), (const, override));
    MOCK_METHOD(void, FinalizeStatistics, (), (override));
    MOCK_METHOD(void, CleanProcesses, (), (override));
    MOCK_METHOD(void, SetIOThrottle, (i64), (override));
    MOCK_METHOD(
        TFuture<void>,
        SpawnUserProcess,
        (const std::string&, const std::vector<std::string>&, const std::string&),
        (override));
    MOCK_METHOD(NContainers::IInstancePtr, GetUserJobInstance, (), (const, override));
    MOCK_METHOD(std::optional<pid_t>, GetJobRootPid, (), (const, override));
    MOCK_METHOD(std::vector<pid_t>, GetJobPids, (), (const, override));
    MOCK_METHOD(bool, IsPidNamespaceIsolationEnabled, (), (const, override));
    MOCK_METHOD(void, ApplyEnvironmentVariables, (TEnvironmentVariableSetter), (const, override));
    MOCK_METHOD(i64, GetMajorPageFaultCount, (), (const, override));
    MOCK_METHOD(std::optional<i64>, GetJobOomKillCount, (), (const, noexcept, override));
    MOCK_METHOD(bool, HasRootFS, (), (const, override));
};

////////////////////////////////////////////////////////////////////////////////

class TFakeTmpfsManager
    : public TTmpfsManager
{
public:
    explicit TFakeTmpfsManager(bool hasTmpfsVolumes = true)
        : TTmpfsManager(New<TTmpfsManagerConfig>())
        , HasTmpfsVolumes_(hasTmpfsVolumes)
    { }

    void SetUsage(i64 usage)
    {
        Usage_ = usage;
    }

    i64 GetAggregatedTmpfsUsage() const override
    {
        return Usage_;
    }

    bool HasTmpfsVolumes() const override
    {
        return HasTmpfsVolumes_;
    }

private:
    const bool HasTmpfsVolumes_;

    i64 Usage_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

TEST(TMemoryTrackerTest, CombinedPeakUsesSimultaneousSamples)
{
    auto environment = New<StrictMock<TUserJobEnvironmentMock>>();
    auto config = New<TMemoryTrackerConfig>();
    auto tmpfsManager = New<TFakeTmpfsManager>(/*hasTmpfsVolumes*/ false);
    auto tracker = New<TMemoryTracker>(config, environment, tmpfsManager, /*trackTmpfsVolumeUsage*/ true);

    TJobEnvironmentMemoryStatistics sample{
        .ResidentAnon = 100,
        .TmpfsUsage = 20,
        .MappedFile = 30,
    };

    EXPECT_CALL(*environment, GetMemoryStatistics())
        .WillRepeatedly([&] {
            return std::make_optional(sample);
        });

    EXPECT_EQ(tracker->GetMemoryUsage(), 150);

    sample = {.ResidentAnon = 20, .TmpfsUsage = 150, .MappedFile = 5};
    EXPECT_EQ(tracker->GetMemoryUsage(), 175);

    TStatistics statistics;
    tracker->DumpMemoryUsageStatistics(&statistics, "/user_job"_SP);
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/max_memory_including_tmpfs"_SP), 175);
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/max_memory"_SP), 130);
}

TEST(TMemoryTrackerTest, CombinedPeakRespectsMappedFilesSetting)
{
    auto environment = New<StrictMock<TUserJobEnvironmentMock>>();
    auto config = New<TMemoryTrackerConfig>();
    config->IncludeMemoryMappedFiles = false;
    auto tmpfsManager = New<TFakeTmpfsManager>(/*hasTmpfsVolumes*/ false);
    auto tracker = New<TMemoryTracker>(config, environment, tmpfsManager, /*trackTmpfsVolumeUsage*/ true);

    TJobEnvironmentMemoryStatistics sample{
        .ResidentAnon = 100,
        .TmpfsUsage = 20,
        .MappedFile = 300,
    };

    EXPECT_CALL(*environment, GetMemoryStatistics())
        .WillRepeatedly(Return(std::make_optional(sample)));

    EXPECT_EQ(tracker->GetMemoryUsage(), 120);

    TStatistics statistics;
    tracker->DumpMemoryUsageStatistics(&statistics, "/user_job"_SP);
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/max_memory_including_tmpfs"_SP), 120);
    // Preserve the historical statistic independently of the enforcement setting.
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/max_memory"_SP), 400);
}

TEST(TMemoryTrackerTest, PortoCountersIncludeTmpfsVolumeUsage)
{
    auto environment = New<StrictMock<TUserJobEnvironmentMock>>();
    auto config = New<TMemoryTrackerConfig>();
    auto tmpfsManager = New<TFakeTmpfsManager>();
    tmpfsManager->SetUsage(250);
    auto tracker = New<TMemoryTracker>(config, environment, tmpfsManager, /*trackTmpfsVolumeUsage*/ true);

    TJobEnvironmentMemoryStatistics sample{
        .ResidentAnon = 100,
        .MappedFile = 300,
        .MajorPageFaults = 123,
    };

    EXPECT_CALL(*environment, GetMemoryStatistics())
        .WillRepeatedly(Return(std::make_optional(sample)));

    auto memoryStatistics = tracker->GetMemoryStatistics();
    EXPECT_EQ(memoryStatistics->Total.ResidentAnon, 100);
    EXPECT_EQ(memoryStatistics->Total.MappedFile, 300);
    EXPECT_EQ(memoryStatistics->Total.TmpfsUsage, 250);
    EXPECT_EQ(memoryStatistics->Total.MajorPageFaults, 123);
    EXPECT_EQ(tracker->GetMemoryUsage(), 650);

    TStatistics statistics;
    tracker->DumpMemoryUsageStatistics(&statistics, "/user_job"_SP);
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/current_memory/rss"_SP), 100);
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/current_memory/major_page_faults"_SP), 123);
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/max_memory_including_tmpfs"_SP), 650);
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/max_memory"_SP), 400);
}

TEST(TMemoryTrackerTest, PreparationSamplesAreNotCachedAcrossStartup)
{
    auto environment = New<StrictMock<TUserJobEnvironmentMock>>();
    auto config = New<TMemoryTrackerConfig>();
    config->MemoryStatisticsCachePeriod = TDuration::Hours(1);
    auto tmpfsManager = New<TFakeTmpfsManager>();
    auto tracker = New<TMemoryTracker>(config, environment, tmpfsManager, /*trackTmpfsVolumeUsage*/ true);

    TJobEnvironmentMemoryStatistics runningSample{
        .ResidentAnon = 100,
        .MappedFile = 50,
    };

    EXPECT_CALL(*environment, GetMemoryStatistics())
        .WillOnce(Return(std::optional<TJobEnvironmentMemoryStatistics>{}))
        .WillOnce(Return(std::optional<TJobEnvironmentMemoryStatistics>{}))
        .WillOnce(Return(std::make_optional(runningSample)));
    EXPECT_CALL(*environment, GetJobPids())
        .Times(2)
        .WillRepeatedly(Return(std::vector<pid_t>{}));
    EXPECT_CALL(*environment, GetJobRootPid())
        .Times(2)
        .WillRepeatedly(Return(std::nullopt));

    // Before the user process starts, each sample reflects fresh tmpfs growth.
    EXPECT_EQ(tracker->GetMemoryUsage(), 0);

    tmpfsManager->SetUsage(250);
    EXPECT_EQ(tracker->GetMemoryUsage(), 250);

    // Once the user process starts, its counters are observed immediately instead of
    // hitting a cached preparation-era zero-process sample.
    EXPECT_EQ(tracker->GetMemoryUsage(), 400);

    // Subsequent calls within the cache period reuse the live process sample.
    EXPECT_EQ(tracker->GetMemoryUsage(), 400);

    TStatistics statistics;
    tracker->DumpMemoryUsageStatistics(&statistics, "/user_job"_SP);
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/max_memory_including_tmpfs"_SP), 400);
}

TEST(TMemoryTrackerTest, BufferToTmpfsHandoffDoesNotOvercountWhileCached)
{
    auto environment = New<StrictMock<TUserJobEnvironmentMock>>();
    auto config = New<TMemoryTrackerConfig>();
    config->MemoryStatisticsCachePeriod = TDuration::Hours(1);
    auto tmpfsManager = New<TFakeTmpfsManager>();
    auto tracker = New<TMemoryTracker>(config, environment, tmpfsManager, /*trackTmpfsVolumeUsage*/ true);

    TJobEnvironmentMemoryStatistics sample{
        .ResidentAnon = 300,
    };

    EXPECT_CALL(*environment, GetMemoryStatistics())
        .Times(1)
        .WillOnce(Return(std::make_optional(sample)));

    EXPECT_EQ(tracker->GetMemoryUsage(), 300);

    // Simulate freeing the anonymous buffer and writing the same amount to tmpfs within one cache window.
    tmpfsManager->SetUsage(300);
    EXPECT_EQ(tracker->GetMemoryUsage(), 300);

    TStatistics statistics;
    tracker->DumpMemoryUsageStatistics(&statistics, "/user_job"_SP);
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/max_memory_including_tmpfs"_SP), 300);
}

TEST(TMemoryTrackerTest, UnavailablePidsStillCollectTmpfsVolumeUsage)
{
    auto environment = New<StrictMock<TUserJobEnvironmentMock>>();
    auto config = New<TMemoryTrackerConfig>();
    auto tmpfsManager = New<TFakeTmpfsManager>();
    tmpfsManager->SetUsage(250);
    auto tracker = New<TMemoryTracker>(config, environment, tmpfsManager, /*trackTmpfsVolumeUsage*/ true);

    EXPECT_CALL(*environment, GetMemoryStatistics())
        .WillRepeatedly(Return(std::optional<TJobEnvironmentMemoryStatistics>{}));
    EXPECT_CALL(*environment, GetJobPids())
        .WillRepeatedly(Throw(std::runtime_error("Process enumeration failed")));

    auto memoryStatistics = tracker->GetMemoryStatistics();
    EXPECT_EQ(memoryStatistics->Total.ResidentAnon, 0);
    EXPECT_EQ(memoryStatistics->Total.MappedFile, 0);
    EXPECT_EQ(memoryStatistics->Total.TmpfsUsage, 250);
    EXPECT_EQ(tracker->GetMemoryUsage(), 250);

    TStatistics statistics;
    tracker->DumpMemoryUsageStatistics(&statistics, "/user_job"_SP);
    EXPECT_EQ(FindNumericValue(statistics, "/user_job/max_memory_including_tmpfs"_SP), 250);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy

#endif
