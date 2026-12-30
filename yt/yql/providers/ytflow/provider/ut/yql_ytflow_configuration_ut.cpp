#include <yt/yql/providers/ytflow/provider/yql_ytflow_configuration.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <utility>

namespace NYql::NYtflow {

TEST(TYtflowConfigurationTest, PipelineCreateMode)
{
    struct TTestConfiguration : TYtflowConfiguration {
        TString SerializePipelineCreateMode() const {
            // SerializeStaticSettings rejects configurations with dynamic settings.
            const auto& handler = Handlers_.at(PrepareSettingName("PipelineCreateMode"));
            TString serialized;
            handler->Serialize([&](const TString& name, const TString& value) {
                EXPECT_EQ(name, "PipelineCreateMode");
                serialized = value;
            }, *this);
            return serialized;
        }
    };

    TTestConfiguration config;
    EXPECT_EQ(config.GetPipelineCreateMode(), EPipelineCreateMode::Replace);
    EXPECT_FALSE(config.PipelineCreateMode.Get());

    auto setMode = [&](const TString& value) {
        return config.Dispatch(
            NCommon::ALL_CLUSTERS,
            "PipelineCreateMode",
            value,
            NCommon::ISettingDispatcher::EStage::STATIC,
            NCommon::GetDefaultErrorCallback());
    };

    const std::pair<const char*, EPipelineCreateMode> modes[] = {
        {"replace", EPipelineCreateMode::Replace},
        {"fail_if_exists", EPipelineCreateMode::FailIfExists},
        {"skip_if_exists", EPipelineCreateMode::SkipIfExists},
        {"update_only", EPipelineCreateMode::UpdateOnly},
    };
    for (const auto& [value, expected] : modes) {
        ASSERT_TRUE(setMode(value));
        EXPECT_EQ(config.GetPipelineCreateMode(), expected);
        EXPECT_EQ(config.SerializePipelineCreateMode(), value);
    }

    const auto previous = config.GetPipelineCreateMode();
    EXPECT_THROW(setMode("skip"), yexception);
    EXPECT_EQ(config.GetPipelineCreateMode(), previous);
}

} // namespace NYql::NYtflow
