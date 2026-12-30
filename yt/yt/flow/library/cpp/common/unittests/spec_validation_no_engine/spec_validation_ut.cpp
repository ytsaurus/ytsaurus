#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/schema.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/spec_validation.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>

#include <vector>

namespace NYT::NFlow {
namespace {

////////////////////////////////////////////////////////////////////////////////

struct TDefaultValidationBase
{
    using TValidator = TNoopSpecValidator;
};

struct TDefaultValidation
    : public TDefaultValidationBase
{
    static void ValidateSpec(const TPipelineSpecPtr& /*spec*/, const TSpecValidationContext& /*context*/)
    { }

    YT_FLOW_EXTEND_SPEC_VALIDATION(ValidateSpec);
};

TEST(TSpecValidationNoEngineTest, NoExpressions)
{
    const TSpecValidationContext standaloneContext;
    EXPECT_FALSE(standaloneContext.PipelineCluster);
    const TSpecValidationContext context("cluster");
    EXPECT_EQ(context.PipelineCluster, "cluster");
    EXPECT_TRUE(context.ColumnEvaluatorCache);

    auto spec = New<TPipelineSpec>();
    TNoopSpecValidator::Validate(spec, context);
    TDefaultValidation::TValidator::Validate(spec, context);
    ValidatePipelineSpec(spec, {});
    ValidatePipelineSpec(spec, context);
    auto schema = New<NTableClient::TTableSchema>(
        std::vector{NTableClient::TColumnSchema("key", NTableClient::EValueType::Uint64)});
    ValidateGroupBySchema(schema, context.ColumnEvaluatorCache);
    EXPECT_TRUE(TRegistry::Get()->ValidatePipelineSpecParseability(
        NYTree::ConvertTo<NYTree::IMapNodePtr>(spec),
        /*parsedParameters*/ nullptr,
        context)
            .empty());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
