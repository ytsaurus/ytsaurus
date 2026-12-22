#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/companion/companion_computation_base.h>
#include <yt/yt/flow/library/cpp/companion/transform_companion_computation.h>

#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow::NCompanion {
namespace {

////////////////////////////////////////////////////////////////////////////////

TComputationSpecPtr MakeSpecWithExternalManager(bool autoPreload)
{
    auto managerSpec = New<TExternalStateManagerSpec>();
    managerSpec->ExternalStateManagerClassName = "NYT::NFlow::TSimpleExternalStateManager";
    managerSpec->AutoPreload = autoPreload;

    auto spec = New<TComputationSpec>();
    spec->ComputationClassName = "NYT::NFlow::NCompanion::TTransformCompanionComputation";
    // The base TTransformComputation validator wants an input stream.
    spec->InputStreamIds = {TStreamId("in")};
    spec->ExternalStateManagers["/ext"] = std::move(managerSpec);
    return spec;
}

////////////////////////////////////////////////////////////////////////////////

// Companion states travel with the batch, so a manager the framework does not preload cannot work.
TEST(TCompanionSpecValidationTest, RejectsManualPreloadExternalManager)
{
    auto spec = MakeSpecWithExternalManager(/*autoPreload*/ false);
    const TSpecValidationContext context;

    EXPECT_THROW_WITH_SUBSTRING(
        TTransformCompanionComputation::TValidator::Validate(*spec, context),
        "\"/ext\" has auto_preload disabled");
}

TEST(TCompanionSpecValidationTest, AcceptsAutoPreloadExternalManager)
{
    auto spec = MakeSpecWithExternalManager(/*autoPreload*/ true);
    const TSpecValidationContext context;

    EXPECT_NO_THROW(TTransformCompanionComputation::TValidator::Validate(*spec, context));
}

////////////////////////////////////////////////////////////////////////////////

TComputationSpecPtr MakeSwiftMapCompanionSpec()
{
    return NYTree::ConvertTo<TComputationSpecPtr>(NYson::TYsonStringBuf(R"(
        {
            computation_class_name = "NYT::NFlow::NCompanion::TSwiftMapCompanionComputation";
            group_by_schema = [{name = hash; type = uint64; required = %true;}];
            input_stream_ids = [in];
            output_stream_ids = [out];
            streams_dependency = {out = [in];};
        }
    )"));
}

TEST(TCompanionSpecValidationTest, SwiftMapAcceptsMessageInputs)
{
    EXPECT_NO_THROW(TRegistry::Get()->ValidateComputationSpec(MakeSwiftMapCompanionSpec()));
}

TComputationSpecPtr MakeSwiftMapCompanionJoinSpec()
{
    auto spec = MakeSwiftMapCompanionSpec();
    spec->ExternalStateJoiners["/lookup"] = NYTree::ConvertTo<TExternalStateJoinerSpecPtr>(NYson::TYsonStringBuf(R"(
        {
            external_state_joiner_class_name = "NYT::NFlow::TSimpleExternalStateJoiner";
            parameters = {path = "//lookup";};
        }
    )"));
    return spec;
}

TEST(TCompanionSpecValidationTest, SwiftMapAcceptsJoinWithEitherGuarantee)
{
    auto spec = MakeSwiftMapCompanionJoinSpec();
    EXPECT_NO_THROW(TRegistry::Get()->ValidateComputationSpec(spec));

    spec->Parameters->AddChild("allow_batching_with_relaxed_guarantees", NYTree::ConvertToNode(false));
    EXPECT_NO_THROW(TRegistry::Get()->ValidateComputationSpec(spec));

    spec->Parameters->RemoveChild("allow_batching_with_relaxed_guarantees");
    spec->Parameters->AddChild("allow_batching_with_relaxed_guarantees", NYTree::ConvertToNode(true));
    EXPECT_NO_THROW(TRegistry::Get()->ValidateComputationSpec(spec));
}

TEST(TCompanionSpecValidationTest, SwiftMapRejectsManualPreloadJoin)
{
    auto spec = MakeSwiftMapCompanionJoinSpec();
    GetOrCrash(spec->ExternalStateJoiners, "/lookup")->AutoPreload = false;

    EXPECT_THROW_WITH_SUBSTRING(
        TRegistry::Get()->ValidateComputationSpec(spec),
        "External state joiner \"/lookup\" must enable \"auto_preload\"");
}

TEST(TCompanionSpecValidationTest, SwiftMapRejectsVisitorDrivenJoin)
{
    auto spec = MakeSwiftMapCompanionJoinSpec();
    GetOrCrash(spec->ExternalStateJoiners, "/lookup")->ExternalStateJoinerClassName = "NYT::NFlow::TStaticTableKeyVisitorJoiner";

    EXPECT_THROW_WITH_SUBSTRING(
        TRegistry::Get()->ValidateComputationSpec(spec),
        "External state joiner \"/lookup\" uses visitor-driven class \"NYT::NFlow::TStaticTableKeyVisitorJoiner\"");
}

TEST(TCompanionSpecValidationTest, SwiftMapRequiresInputStreams)
{
    auto spec = MakeSwiftMapCompanionSpec();
    spec->InputStreamIds.clear();

    EXPECT_THROW_WITH_SUBSTRING(
        TRegistry::Get()->ValidateComputationSpec(spec),
        "TSwiftMapComputation requires input streams");
}

TEST(TCompanionSpecValidationTest, SwiftMapRejectsTimerStreams)
{
    auto spec = MakeSwiftMapCompanionSpec();
    auto timerId = TStreamId("timer");
    spec->TimerStreams.emplace(timerId, New<TTimerSpec>());
    spec->StreamsDependency[timerId] = {TStreamId("in")};

    EXPECT_THROW_WITH_SUBSTRING(TRegistry::Get()->ValidateComputationSpec(spec), "timer_streams");

    spec->ComputationClassName = "NYT::NFlow::TSwiftPassthroughComputation";
    EXPECT_NO_THROW(TRegistry::Get()->ValidateComputationSpec(spec));
}

TEST(TCompanionSpecValidationTest, SwiftMapRejectsKeyVisitorStreams)
{
    auto spec = MakeSwiftMapCompanionSpec();
    spec->KeyVisitorStreams.emplace(TStreamId("visit"), New<TKeyVisitorStreamSpec>());

    EXPECT_THROW_WITH_SUBSTRING(TRegistry::Get()->ValidateComputationSpec(spec), "key_visitor_streams");

    spec->ComputationClassName = "NYT::NFlow::TSwiftPassthroughComputation";
    EXPECT_NO_THROW(TRegistry::Get()->ValidateComputationSpec(spec));
}

////////////////////////////////////////////////////////////////////////////////

TCompanionComputationInfoPtr ParseComputationInfo(TStringBuf info)
{
    return NYTree::ConvertTo<TCompanionComputationInfoPtr>(NYson::TYsonStringBuf(info));
}

// An SDK that does not advertise the capability would silently ignore the parameter.
TEST(TCompanionSpecValidationTest, RejectsFunctionIdsUnlessCompanionResolvesThem)
{
    auto parameters = New<TCompanionFunctionParameters>();
    parameters->FunctionIds = std::vector<std::string>{"Count", "Format"};

    EXPECT_THROW_WITH_SUBSTRING(
        ValidateCompanionFunctionIds(*parameters, *ParseComputationInfo("{computation_id=Count;}")),
        "Companion does not support \"function_ids\"");
    EXPECT_NO_THROW(ValidateCompanionFunctionIds(
        *parameters,
        *ParseComputationInfo("{computation_id=Count; supports_function_ids=%true;}")));
}

TEST(TCompanionSpecValidationTest, AcceptsAbsentFunctionIdsWithAnyCompanion)
{
    auto parameters = New<TCompanionFunctionParameters>();

    EXPECT_NO_THROW(ValidateCompanionFunctionIds(*parameters, *ParseComputationInfo("{computation_id=Count;}")));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanion
