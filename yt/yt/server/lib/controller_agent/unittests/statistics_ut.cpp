#include <yt/yt/server/lib/controller_agent/statistics.h>

#include <yt/yt/core/misc/statistics.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NControllerAgent {
namespace {

using namespace NStatisticPath;

////////////////////////////////////////////////////////////////////////////////

TEST(TTmpfsStatisticsTest, VolumeIdTakesPrecedenceOverIndex)
{
    TStatistics statistics;
    statistics.AddSample("/user_job/tmpfs_volumes/0/max_size"_SP, 10);
    statistics.AddSample("/user_job/tmpfs_volumes/1/max_size"_SP, 20);
    EXPECT_EQ(10, FindMaxUsedTmpfsSize(statistics, "1", 0));
    EXPECT_EQ(10, FindMaxUsedTmpfsSize(statistics, std::string("cache") + Delimiter + "data", 0));

    statistics.AddSample("/user_job/tmpfs_volumes_by_id/1/max_size"_SP, 0);
    EXPECT_EQ(0, FindMaxUsedTmpfsSize(statistics, "1", 0));
    EXPECT_EQ(20, FindMaxUsedTmpfsSize(statistics, "2", 1));
}

TEST(TTmpfsStatisticsTest, SizeReportedOnlyByVolumeId)
{
    TStatistics statistics;
    statistics.AddSample("/user_job/tmpfs_volumes_by_id"_SP / "cache/data"_L / "max_size"_L, 15);
    EXPECT_EQ(15, FindMaxUsedTmpfsSize(statistics, "cache/data", 0));
    EXPECT_EQ(std::nullopt, FindMaxUsedTmpfsSize(statistics, "missing", 0));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NControllerAgent
