#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/connectors/servicelog/servicelog.h>

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/common/unittests/mock/state.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <util/system/type_name.h>

namespace NYT::NFlow {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TServiceLogSourceControllerTest, FiniteRangesKeepTheirKeysAcrossObservations)
{
    auto context = New<TSourceControllerContext>();
    context->SourceSpec = New<TSourceSpec>();
    context->SourceSpec->SourceClassName = TypeName<TServiceLogSource>();
    context->SourceSpec->Parameters->AddChild("finite", NYTree::ConvertToNode(true));
    context->TimeProvider = New<TFakeTimeProvider>();
    auto dynamicContext = New<TDynamicSourceControllerContext>();
    dynamicContext->DynamicSourceSpec = New<TDynamicSourceSpec>();
    dynamicContext->DynamicSourceSpec->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(2));
    auto controller = New<TServiceLogSourceController>(context, dynamicContext);
    auto state = New<TStateManagerMock>();
    controller->Init(state->CreateContext());

    auto first = controller->ObservePartitions({});
    ASSERT_TRUE(first);
    ASSERT_EQ(first->PartitionSpecs.size(), 2u);
    auto second = controller->ObservePartitions({});
    ASSERT_TRUE(second);
    EXPECT_THAT(GetKeys(second->PartitionSpecs), testing::UnorderedElementsAreArray(GetKeys(first->PartitionSpecs)));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
