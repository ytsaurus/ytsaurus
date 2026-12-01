#include <yt/yt/flow/library/cpp/client/marker_validation.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/helpers.h>

namespace NYT::NFlow {
namespace {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TEST(TPipelineFormatMarkerTest, AcceptsCurrentVersion)
{
    auto attributes = CreateEphemeralAttributes();
    attributes->Set(PipelineFormatVersionAttribute, CurrentPipelineFormatVersion);
    EXPECT_EQ(CurrentPipelineFormatVersion, ValidatePipelineFormatVersion(*attributes));
    attributes->Set(PipelineFormatVersionAttribute, static_cast<ui64>(CurrentPipelineFormatVersion));
    EXPECT_EQ(CurrentPipelineFormatVersion, ValidatePipelineFormatVersion(*attributes));
}

TEST(TPipelineFormatMarkerTest, MissingAndMalformedAreNotPipeline)
{
    auto attributes = CreateEphemeralAttributes();
    EXPECT_THROW_WITH_ERROR_CODE(ValidatePipelineFormatVersion(*attributes), NFlow::EErrorCode::NotAFlowPipeline);
    attributes->Set(PipelineFormatVersionAttribute, std::string("1"));
    EXPECT_THROW_WITH_ERROR_CODE(ValidatePipelineFormatVersion(*attributes), NFlow::EErrorCode::NotAFlowPipeline);
    attributes->Set(PipelineFormatVersionAttribute, false);
    EXPECT_THROW_WITH_ERROR_CODE(ValidatePipelineFormatVersion(*attributes), NFlow::EErrorCode::NotAFlowPipeline);
}

TEST(TPipelineFormatMarkerTest, DifferentIntegerValuesAreUnsupported)
{
    auto attributes = CreateEphemeralAttributes();
    attributes->Set(PipelineFormatVersionAttribute, static_cast<i64>(2));
    EXPECT_THROW_WITH_ERROR_CODE(ValidatePipelineFormatVersion(*attributes), NFlow::EErrorCode::UnsupportedFlowPipelineFormat);
    attributes->Set(PipelineFormatVersionAttribute, std::numeric_limits<ui64>::max());
    EXPECT_THROW_WITH_ERROR_CODE(ValidatePipelineFormatVersion(*attributes), NFlow::EErrorCode::UnsupportedFlowPipelineFormat);
    attributes->Set(PipelineFormatVersionAttribute, static_cast<i64>(-1));
    EXPECT_THROW_WITH_ERROR_CODE(ValidatePipelineFormatVersion(*attributes), NFlow::EErrorCode::UnsupportedFlowPipelineFormat);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
