#include <yt/yt/flow/library/cpp/common/spec_validation.h>

#include <yt/yt/core/test_framework/framework.h>

#include <vector>

namespace NYT::NFlow {
namespace {

////////////////////////////////////////////////////////////////////////////////

struct TValidationSpec
{
    mutable std::vector<int> Calls;
    mutable std::vector<const TSpecValidationContext*> Contexts;
    bool Fail = false;
};

struct TBaseValidator
{
    static void Validate(const TValidationSpec& spec, const TSpecValidationContext& context)
    {
        spec.Calls.push_back(1);
        spec.Contexts.push_back(&context);
    }
};

struct TValidationBase
{
    using TValidator = TBaseValidator;
};

struct TFirstValidation
    : public TValidationBase
{
    static void ValidateSpec(const TValidationSpec& spec, const TSpecValidationContext& context)
    {
        spec.Calls.push_back(2);
        spec.Contexts.push_back(&context);
        THROW_ERROR_EXCEPTION_IF(spec.Fail, "User validation failed");
    }

    YT_FLOW_EXTEND_SPEC_VALIDATION(ValidateSpec);
};

struct TSecondValidation
    : public TFirstValidation
{
    static void ValidateSpec(const TValidationSpec& spec, const TSpecValidationContext& context)
    {
        spec.Calls.push_back(3);
        spec.Contexts.push_back(&context);
    }

    YT_FLOW_EXTEND_SPEC_VALIDATION(ValidateSpec);
};

TEST(TSpecValidationTest, ValidationChain)
{
    const TSpecValidationContext context;
    TValidationSpec spec;
    TSecondValidation::TValidator::Validate(spec, context);
    EXPECT_EQ(spec.Calls, (std::vector<int>{1, 2, 3}));
    EXPECT_EQ(spec.Contexts, (std::vector<const TSpecValidationContext*>{&context, &context, &context}));

    TValidationSpec invalidSpec;
    invalidSpec.Fail = true;
    EXPECT_THROW_WITH_SUBSTRING(TSecondValidation::TValidator::Validate(invalidSpec, context), "User validation failed");
    EXPECT_EQ(invalidSpec.Calls, (std::vector<int>{1, 2}));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
