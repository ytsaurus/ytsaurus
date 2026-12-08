#include <yt/yt/server/lib/tablet_node/config.h>
#include <yt/yt/server/lib/tablet_node/table_settings.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NTabletNode {
namespace {

using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TEST(TTableConfigPatchTest, InvalidExperimentDuration)
{
    // 6M is invalid format for TDuration
    const TYsonString experiments(TStringBuf(R"({
        bad = {
            fraction = 1.;
            patch = {mount_config_patch = {max_old_eden_chunk_partitioning_lag = "6M"}};
        };
        good = {
            fraction = 1.;
            patch = {mount_config_patch = {max_dynamic_store_row_count = 12345}};
        };
    })"));
    using TExperiments = std::map<std::string, TTableConfigExperimentPtr>;
    EXPECT_THROW_WITH_SUBSTRING(ConvertTo<TExperiments>(experiments), "6M");

    TRawTableSettings rawSettings;
    rawSettings.CreateNewProvidedConfigs();
    rawSettings.Provided.MountConfigNode = GetEphemeralNodeFactory()->CreateMap();
    ASSERT_NO_THROW(rawSettings.DeserializePatches(TYsonString(), experiments));
    ASSERT_EQ(1u, rawSettings.Experiments.size());
    EXPECT_TRUE(rawSettings.Experiments.contains("good"));

    std::vector<TError> errors;
    auto settings = rawSettings.BuildEffectiveSettings(&errors, nullptr);
    ASSERT_EQ(1u, errors.size());
    EXPECT_THAT(ToString(errors.front()), ::testing::HasSubstr("6M"));
    EXPECT_EQ(12345, settings.MountConfig->MaxDynamicStoreRowCount);
    EXPECT_FALSE(settings.MountConfig->MaxOldEdenChunkPartitioningLag.has_value());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTabletNode
