#include <yt/yt/server/controller_agent/controllers/job_memory.h>

#include <yt/yt/ytlib/scheduler/config.h>

#include <yt/yt/core/misc/config.h>
#include <yt/yt/core/misc/digest.h>
#include <yt/yt/core/misc/statistics.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/test_framework/framework.h>

#include <limits>

namespace NYT::NControllerAgent::NControllers {

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NScheduler;
using namespace NStatisticPath;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TUserJobSpecPtr MakeUserJobSpec()
{
    return ConvertTo<TUserJobSpecPtr>(TYsonStringBuf(R"({
        command = "true";
        memory_limit = 1000;
        user_job_memory_digest_default_value = 0.5;
        user_job_memory_digest_lower_bound = 0.05;
        volumes = {
            a = {disk_request = {type = tmpfs; disk_space = 300}};
            b = {disk_request = {type = tmpfs; disk_space = 500}};
            disk = {disk_request = {type = local_disk; disk_space = 2000}};
        };
        job_volume_mounts = [
            {volume_id = a; mount_path = "tmpfs_a"};
            {volume_id = b; mount_path = "tmpfs_b"};
            {volume_id = disk; mount_path = "tmpfs_b/disk"};
        ];
    })"));
}

TEST(TAdaptiveTmpfsMemoryReserveTest, LegacyCapacityFloor)
{
    auto spec = MakeUserJobSpec();
    spec->MemoryReserveFactor = 0.25;
    spec->IgnoreMemoryReserveFactorLessThanOne = false;

    auto config = CreateUserJobMemoryDigestConfig(
        *spec,
        /*enableAdaptiveTmpfsMemoryReserve*/ false,
        /*relativePrecision*/ 0.01);

    EXPECT_EQ(GetTotalTmpfsSize(*spec), 800);
    ASSERT_TRUE(config->DefaultValue);
    EXPECT_DOUBLE_EQ(*config->DefaultValue, 0.8);
    EXPECT_DOUBLE_EQ(config->LowerBound, 0.8);
    EXPECT_DOUBLE_EQ(config->UpperBound, 1.0);
    EXPECT_DOUBLE_EQ(config->RelativePrecision, 0.01);
}

TEST(TAdaptiveTmpfsMemoryReserveTest, AdaptiveDigestBounds)
{
    auto spec = MakeUserJobSpec();

    auto defaultConfig = CreateUserJobMemoryDigestConfig(
        *spec,
        /*enableAdaptiveTmpfsMemoryReserve*/ true,
        /*relativePrecision*/ 0.01);

    ASSERT_TRUE(defaultConfig->DefaultValue);
    EXPECT_DOUBLE_EQ(*defaultConfig->DefaultValue, 0.5);
    EXPECT_DOUBLE_EQ(defaultConfig->LowerBound, 0.05);

    for (double factor : {0.25, 1.0}) {
        spec->MemoryReserveFactor = factor;
        spec->IgnoreMemoryReserveFactorLessThanOne = false;

        auto config = CreateUserJobMemoryDigestConfig(
            *spec,
            /*enableAdaptiveTmpfsMemoryReserve*/ true,
            /*relativePrecision*/ 0.01);

        ASSERT_TRUE(config->DefaultValue);
        EXPECT_DOUBLE_EQ(*config->DefaultValue, factor);
        EXPECT_DOUBLE_EQ(config->LowerBound, factor);
    }

    for (double factor : {0.0, std::numeric_limits<double>::denorm_min()}) {
        spec->MemoryReserveFactor = factor;
        spec->IgnoreMemoryReserveFactorLessThanOne = false;
        auto minFactorConfig = CreateUserJobMemoryDigestConfig(
            *spec,
            /*enableAdaptiveTmpfsMemoryReserve*/ true,
            /*relativePrecision*/ 0.01);

        double expectedMinFactor = 1.0 / spec->MemoryLimit;
        ASSERT_TRUE(minFactorConfig->DefaultValue);
        EXPECT_DOUBLE_EQ(*minFactorConfig->DefaultValue, expectedMinFactor);
        EXPECT_DOUBLE_EQ(minFactorConfig->LowerBound, expectedMinFactor);

        auto digest = CreateLogDigest(minFactorConfig);
        digest->AddSample(0.4);
        EXPECT_NEAR(digest->GetQuantile(0.5), 0.4, 0.01);
    }
}

TEST(TAdaptiveTmpfsMemoryReserveTest, FindUserJobMaxMemoryUsage)
{
    auto spec = MakeUserJobSpec();
    TStatistics statistics;
    EXPECT_EQ(FindUserJobMaxMemoryUsage(statistics, *spec, /*includeTmpfs*/ true), std::nullopt);

    // COMPAT(pavook): Old job proxy without tmpfs_max_usage falls back to tmpfs capacity for digest safety.
    statistics.AddSample("/user_job/max_memory"_SP, 200);
    EXPECT_EQ(FindUserJobMaxMemoryUsage(statistics, *spec, /*includeTmpfs*/ true), 1000);
    EXPECT_EQ(FindUserJobMaxMemoryUsage(statistics, *spec, /*includeTmpfs*/ false), 200);

    statistics.AddSample("/user_job/tmpfs_max_usage"_SP, 300);
    EXPECT_EQ(FindUserJobMaxMemoryUsage(statistics, *spec, /*includeTmpfs*/ true), 500);

    statistics.AddSample("/user_job/max_memory_including_tmpfs"_SP, 400);
    EXPECT_EQ(FindUserJobMaxMemoryUsage(statistics, *spec, /*includeTmpfs*/ true), 400);
    EXPECT_EQ(FindUserJobMaxMemoryUsage(statistics, *spec, /*includeTmpfs*/ false), 200);
}

TEST(TAdaptiveTmpfsMemoryReserveTest, GetUserJobMaxMemoryUsageForOverdraft)
{
    TStatistics statistics;
    EXPECT_EQ(GetUserJobMaxMemoryUsageForOverdraft(statistics), 0);

    statistics.AddSample("/user_job/max_memory"_SP, 200);
    EXPECT_EQ(GetUserJobMaxMemoryUsageForOverdraft(statistics), 200);

    TStatistics tmpfsOnlyStatistics;
    tmpfsOnlyStatistics.AddSample("/user_job/tmpfs_max_usage"_SP, 300);
    EXPECT_EQ(GetUserJobMaxMemoryUsageForOverdraft(tmpfsOnlyStatistics), 300);

    statistics.AddSample("/user_job/tmpfs_max_usage"_SP, 300);
    EXPECT_EQ(GetUserJobMaxMemoryUsageForOverdraft(statistics), 500);

    statistics.AddSample("/user_job/max_memory_including_tmpfs"_SP, 400);
    EXPECT_EQ(GetUserJobMaxMemoryUsageForOverdraft(statistics), 400);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NControllerAgent::NControllers
