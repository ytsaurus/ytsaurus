#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow::NCompanion {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TCompanionResourceRegistryTest, ProductionTypesAreRegistered)
{
    const auto resourceTypeNames = TRegistry::Get()->GetResourceTypeNames();
    EXPECT_THAT(resourceTypeNames, testing::Contains("NYT::NFlow::NCompanion::TCompanionResource"));
}

TEST(TCompanionResourceRegistryTest, SkipStaticCompanionParameters)
{
    using namespace NYTree;

    auto spec = ConvertTo<IMapNodePtr>(NYson::TYsonStringBuf(R"({
        resources = {
            greeting = {
                resource_class_name = "NYT::NFlow::NCompanion::TCompanionResource";
                parameters = {companion_resource_class = GreetingResource; greeting = hello; keep_alive_interval = "0s";};
            };
        };
    })"));

    EXPECT_TRUE(TRegistry::Get()->ValidatePipelineSpecParseability(spec).empty());
    EXPECT_NO_THROW(ValidatePipelineSpec(ConvertTo<TPipelineSpecPtr>(spec), {}));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanion
