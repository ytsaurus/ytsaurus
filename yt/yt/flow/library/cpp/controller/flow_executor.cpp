#include "flow_executor.h"
#include "flow_executor_runtime.h"

#include "private.h"

#include "controller.h"
#include "persisted_state_manager.h"
#include "state_access.h"
#include "yt_connector.h"

#include <yt/yt/flow/library/cpp/common/authenticator.h>
#include <yt/yt/flow/library/cpp/common/checksum.h>
#include <yt/yt/flow/library/cpp/common/flow_core_build_info.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/payload_converter.h>
#include <yt/yt/flow/library/cpp/common/process_function_graph.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/state.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/supported_features.h>

#include <yt/yt/flow/library/cpp/controller/describe/describe_computation.h>
#include <yt/yt/flow/library/cpp/controller/describe/describe_computations.h>
#include <yt/yt/flow/library/cpp/controller/describe/describe_partition.h>
#include <yt/yt/flow/library/cpp/controller/describe/describe_worker.h>
#include <yt/yt/flow/library/cpp/controller/describe/describe_workers.h>

#include <yt/yt/flow/library/cpp/misc/deploy_url_provider.h>

#include <util/random/random.h>
#include <util/system/type_name.h>
#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/flow/library/cpp/tables/context.h>
#include <yt/yt/flow/library/cpp/tables/failed_message_actions.h>
#include <yt/yt/flow/library/cpp/tables/key_states.h>
#include <yt/yt/flow/library/cpp/tables/partition_states.h>
#include <yt/yt/flow/library/cpp/tables/state.h>

#include <yt/yt/library/orchid/orchid_ypath_service.h>
#include <yt/yt/library/query/engine_api/column_evaluator.h>
#include <yt/yt/library/query/engine_api/config.h>

#include <yt/yt/client/api/transaction.h>

#include <yt/yt/core/concurrency/async_rw_lock.h>

#include <yt/yt/core/http/client.h>
#include <yt/yt/core/http/helpers.h>
#include <yt/yt/core/misc/codicil.h>
#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_client.h>
#include <yt/yt/core/ytree/ypath_proxy.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/flow/library/cpp/common/admin_service_proxy.h>

#include <yt/yt/client/tablet_client/public.h>

#include <algorithm>
#include <vector>

namespace NYT::NFlow::NController {

using namespace NConcurrency;
using namespace NLogging;
using namespace NOrchid;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

DEFINE_REFCOUNTED_TYPE(IFlowExecutor);
DEFINE_REFCOUNTED_TYPE(IFlowExecutorRuntime);

////////////////////////////////////////////////////////////////////////////////

// The state rule allows Stopped, Unknown (controller has not yet observed the pipeline, e.g.
// first-time spec set), and any other state but Completed with force=true, which outside Paused
// also requires FlowCoreTarget to be set. A dynamic-only change is allowed in any state.
// TODO(pechatnov): Tighten Unknown handling once the pipeline-creation flow is clarified.
void ValidatePipelineSafeForSpecUpdate(
    const TObservedPipelineState& observed,
    bool staticSpecChanged,
    bool force,
    const TFlowCoreTarget& flowCoreTarget)
{
    THROW_ERROR_EXCEPTION_UNLESS(observed.Synced, "FlowView is not synced");

    if (!staticSpecChanged) {
        return;
    }

    const auto state = observed.State;
    if (state == EPipelineState::Stopped || state == EPipelineState::Unknown) {
        return;
    }

    if (state == EPipelineState::Completed) {
        THROW_ERROR_EXCEPTION("Cannot modify pipeline spec in %Qlv state; recreate the pipeline to recover",
            state);
    }

    if (!force) {
        THROW_ERROR_EXCEPTION("Cannot modify pipeline spec while pipeline is %Qlv; stop the pipeline first%v",
            state,
            state == EPipelineState::Paused
                ? " (or pass force=true to apply on a paused pipeline)"
                : " (or pass force=true to restart its jobs with the new spec if FlowCoreTarget is set)");
    }

    // Jobs may be running, and only a controller that stops them before applying the new spec may
    // schedule it. The target pins scheduling to this controller version; an older leader never
    // schedules the new spec, although its iterations may fail until a matching one takes over.
    THROW_ERROR_EXCEPTION_IF(state != EPipelineState::Paused && flowCoreTarget.Underlying().empty(),
        "Cannot force a pipeline spec update while pipeline is %Qlv and FlowCoreTarget is not set; pause the pipeline first",
        state);
}

void ValidatePipelineSafeForFlowCoreTargetUpdate(const TObservedPipelineState& observed, bool allowOnPause)
{
    THROW_ERROR_EXCEPTION_UNLESS(observed.Synced, "FlowView is not synced");

    const auto state = observed.State;
    switch (state) {
        case EPipelineState::Stopped:
        case EPipelineState::Unknown:
            break;

        case EPipelineState::Paused:
            if (!allowOnPause) {
                THROW_ERROR_EXCEPTION("Cannot update FlowCoreTarget in state %Qlv: stop the pipeline first, or pass 'allow_update_on_pause=true' if you intend to update the pipeline in Paused state (allowed states: Stopped, Paused with 'allow_update_on_pause=true')",
                    state);
            }

            break;

        default:
            THROW_ERROR_EXCEPTION("Cannot update FlowCoreTarget in state %Qlv: stop the pipeline first (allowed states: Stopped, Paused with 'allow_update_on_pause=true')",
                state);
    }
}

////////////////////////////////////////////////////////////////////////////////


namespace {

TVersionedDynamicPipelineSpecPtr ReadDynamicSpecMetadata(const INodePtr& versionedSpecNode)
{
    if (!versionedSpecNode) {
        return New<TVersionedDynamicPipelineSpec>();
    }
    auto row = NYTree::CloneNode(versionedSpecNode)->AsMap();
    row->RemoveChild("value");
    return ConvertTo<TVersionedDynamicPipelineSpecPtr>(row);
}

////////////////////////////////////////////////////////////////////////////////

struct TGetCommandRequiredPermissionArg
    : public TYsonStructLite
{
    std::string Command;

    REGISTER_YSON_STRUCT_LITE(TGetCommandRequiredPermissionArg);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("command", &TThis::Command);
        registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
    }
};

struct TEmptyArg
    : public TYsonStructLite
{
    REGISTER_YSON_STRUCT_LITE(TEmptyArg);

    static void Register(TRegistrar registrar)
    {
        registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
    }
};

struct TDescribePipelineArg
    : public TYsonStructLite
{
    bool StatusOnly = false;

    REGISTER_YSON_STRUCT_LITE(TDescribePipelineArg);

    static void Register(TRegistrar registrar)
    {
        registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
        // Do not construct #NDescribe::TDescribePipelineArguments here: its members create cached
        // YSON structs, and a YSON struct created during registration is left without its meta.
        registrar.Parameter("status_only", &TThis::StatusOnly)
            .Default(false);
    }
};

struct TDescribeComputationArg
    : public TYsonStructLite
{
    TComputationId ComputationId;

    REGISTER_YSON_STRUCT_LITE(TDescribeComputationArg);

    static void Register(TRegistrar registrar)
    {
        registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
        registrar.Parameter("computation_id", &TThis::ComputationId);
    }
};

struct TDescribePartitionArg
    : public TYsonStructLite
{
    TPartitionId PartitionId;
    TDuration OrchidTimeout;

    REGISTER_YSON_STRUCT_LITE(TDescribePartitionArg);

    static void Register(TRegistrar registrar)
    {
        registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
        registrar.Parameter("partition_id", &TThis::PartitionId);
        registrar.Parameter("orchid_timeout", &TThis::OrchidTimeout)
            .Default(TDuration::Seconds(5));
    }
};

struct TDescribeWorkerArg
    : public TYsonStructLite
{
    std::string Worker;

    REGISTER_YSON_STRUCT_LITE(TDescribeWorkerArg);

    static void Register(TRegistrar registrar)
    {
        registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
        registrar.Parameter("worker", &TThis::Worker)
            .Default();
    }
};

class TFlowExecutor
    : public IFlowExecutor
{
public:
    explicit TFlowExecutor(IFlowExecutorRuntimePtr runtime);

    TYsonString Execute(
        const std::string& command,
        const TYsonString& argument,
        const std::string& user) override;

    void AuthorizeCommand(
        const std::string& command,
        const std::string& user) override;

    TGetFlowViewResult GetFlowView(const TGetFlowViewArg& argument) override;
    TGetPipelineDynamicSpecResult GetPipelineDynamicSpec(const TGetPipelineDynamicSpecArg& argument) override;
    TSetPipelineDynamicSpecResult SetPipelineDynamicSpec(const TSetPipelineDynamicSpecArg& argument) override;
    TGetPipelineSpecResult GetPipelineSpec(const TGetPipelineSpecArg& argument) override;
    TSetPipelineSpecResult SetPipelineSpec(const TSetPipelineSpecArg& argument) override;
    TSetPipelineSpecsResult SetPipelineSpecs(const TSetPipelineSpecsArg& argument) override;
    TGetPipelineStateResult GetPipelineState(const TGetPipelineStateArg& argument) override;
    TSetTargetPipelineStateResult SetTargetPipelineState(const TSetTargetPipelineStateArg& argument) override;
    TGetFlowCoreTargetResult GetFlowCoreTarget(const TGetFlowCoreTargetArg& argument) override;
    TSetFlowCoreTargetResult SetFlowCoreTarget(const TSetFlowCoreTargetArg& argument) override;

private:
    using TExecuteHandler = std::function<TYsonString(const TYsonString& argument)>;
    using TUserExecuteHandler = std::function<TYsonString(const TYsonString& argument, const std::string& user)>;

    struct TCommandDescriptor
    {
        TUserExecuteHandler Handler;
        EPermission RequiredPermission = EPermission::Write;
    };

    const IFlowExecutorRuntimePtr Runtime_;
    THashMap<std::string, TCommandDescriptor> CommandDescriptors_;
    std::vector<std::string> Commands_;

    void RegisterCommand(
        std::string command,
        EPermission requiredPermission,
        TExecuteHandler handler);
    void RegisterCommand(
        std::string command,
        EPermission requiredPermission,
        TUserExecuteHandler handler);

    EPermission GetCommandRequiredPermission(const std::string& command) const;
    [[noreturn]] void ThrowCommandNotFound(const std::string& command) const;
};

TFlowExecutor::TFlowExecutor(IFlowExecutorRuntimePtr runtime)
    : Runtime_(std::move(runtime))
{
    YT_VERIFY(Runtime_);

    RegisterCommand("list", EPermission::Read, [this] (const auto&) {
        return ConvertToYsonString(Commands_);
    });
    RegisterCommand("get-supported-features", EPermission::Read, [] (const auto&) {
        return ConvertToYsonString(TEnumTraits<EControllerFeature>::GetDomainValues());
    });
    RegisterCommand("get-command-required-permission", EPermission::Read, [this] (const auto& argument) {
        auto parsedArgument = ConvertTo<TGetCommandRequiredPermissionArg>(argument);
        return BuildYsonStringFluently()
            .BeginMap()
            .Item("permission")
            .Value(GetCommandRequiredPermission(parsedArgument.Command))
            .EndMap();
    });
    RegisterCommand("get-flow-view", EPermission::Read, [this] (const auto& argument) {
        return GetFlowView(ConvertTo<TGetFlowViewArg>(argument));
    });
    RegisterCommand("get-flow-view-v2", EPermission::Read, [this] (const auto& argument) {
        return ConvertToYsonString(Runtime_->GetFlowViewV2(ConvertTo<TGetFlowViewV2Arg>(argument)));
    });
    RegisterCommand("get-pipeline-spec", EPermission::Read, [this] (const auto& argument) {
        return ConvertToYsonString(GetPipelineSpec(ConvertTo<TGetPipelineSpecArg>(argument)));
    });
    RegisterCommand("set-pipeline-spec", EPermission::Write, [this] (const auto& argument) {
        return ConvertToYsonString(SetPipelineSpec(ConvertTo<TSetPipelineSpecArg>(argument)));
    });
    RegisterCommand("remove-pipeline-spec", EPermission::Write, [this] (const auto& argument) {
        auto arg = ConvertTo<TRemovePipelineSpecArg>(argument);
        auto spec = GetPipelineSpec(TGetPipelineSpecArg());
        THROW_ERROR_EXCEPTION_IF(
            arg.ExpectedVersion && spec.Version != *arg.ExpectedVersion,
            NFlow::EErrorCode::SpecVersionMismatch,
            "Spec version mismatch: expected %v, got %v",
            *arg.ExpectedVersion,
            spec.Version);

        TSetPipelineSpecArg setArg;
        setArg.Spec = CloneNode(spec.Spec);
        SyncYPathRemove(setArg.Spec, TYPath(arg.Path));
        setArg.ExpectedVersion = spec.Version;
        setArg.Force = arg.Force;
        return ConvertToYsonString(SetPipelineSpec(setArg));
    });
    RegisterCommand("get-pipeline-dynamic-spec", EPermission::Read, [this] (const auto& argument) {
        return ConvertToYsonString(GetPipelineDynamicSpec(ConvertTo<TGetPipelineDynamicSpecArg>(argument)));
    });
    RegisterCommand("set-pipeline-dynamic-spec", EPermission::Write, [this] (const auto& argument) {
        return ConvertToYsonString(SetPipelineDynamicSpec(ConvertTo<TSetPipelineDynamicSpecArg>(argument)));
    });
    RegisterCommand("get-pipeline-dynamic-spec-patches", EPermission::Read, [this] (const auto& argument) {
        auto arg = ConvertTo<TGetPipelineDynamicSpecPatchesArg>(argument);
        return ConvertToYsonString(BuildDynamicSpecPatchesResponse(
            ReadDynamicSpecMetadata(Runtime_->GetPipelineDynamicSpecNode()),
            arg.Patch));
    });
    RegisterCommand("patch-pipeline-dynamic-spec", EPermission::Write, [this] (const auto& argument, const auto& user) {
        auto arg = ConvertTo<TPatchPipelineDynamicSpecArg>(argument);
        auto result = Runtime_->PatchPipelineDynamicSpec({
            .Operation = arg.SetPath || arg.SetChanges ? EDynamicSpecPatchAction::Set : EDynamicSpecPatchAction::UpdateComment,
            .Path = arg.SetPath.value_or(""),
            .Value = arg.SetValue,
            .Changes = arg.SetChanges.value_or(std::vector<TDynamicSpecPatchChange>{}),
            .PatchVersion = arg.Patch,
            .Comment = arg.Comment,
            .Author = user,
            .ExpectedVersion = arg.ExpectedVersion,
        });
        // clang-format off
        return BuildYsonStringFluently()
            .BeginMap()
                .Item("version").Value(result.Version)
                .Item("patch_id").Value(arg.Patch.value_or(result.Version))
            .EndMap();
        // clang-format on
    });
    RegisterCommand("remove-pipeline-dynamic-spec", EPermission::Write, [this] (const auto& argument) {
        auto arg = ConvertTo<TRemovePipelineDynamicSpecArg>(argument);
        TSetPipelineDynamicSpecArg setArg;
        setArg.Path = arg.Path;
        setArg.ExpectedVersion = arg.ExpectedVersion;
        setArg.Remove = true;
        return ConvertToYsonString(Runtime_->SetPipelineDynamicSpec(setArg));
    });
    RegisterCommand("cancel-pipeline-dynamic-spec-patch", EPermission::Write, [this] (const auto& argument) {
        auto arg = ConvertTo<TCancelPipelineDynamicSpecPatchArg>(argument);
        return ConvertToYsonString(Runtime_->PatchPipelineDynamicSpec({
            .Operation = EDynamicSpecPatchAction::CancelPatch,
            .PatchVersion = arg.Patch,
            .ExpectedVersion = arg.ExpectedVersion,
        }));
    });
    RegisterCommand("reset-pipeline-dynamic-spec", EPermission::Write, [this] (const auto& argument) {
        auto arg = ConvertTo<TResetPipelineDynamicSpecArg>(argument);
        return ConvertToYsonString(Runtime_->PatchPipelineDynamicSpec({
            .Operation = EDynamicSpecPatchAction::Reset,
            .ExpectedVersion = arg.ExpectedVersion,
        }));
    });
    RegisterCommand("set-pipeline-specs", EPermission::Write, [this] (const auto& argument) {
        return ConvertToYsonString(SetPipelineSpecs(ConvertTo<TSetPipelineSpecsArg>(argument)));
    });
    RegisterCommand("get-pipeline-state", EPermission::Read, [this] (const auto& argument) {
        return ConvertToYsonString(GetPipelineState(ConvertTo<TGetPipelineStateArg>(argument)));
    });
    RegisterCommand("set-target-pipeline-state", EPermission::Write, [this] (const auto& argument) {
        return ConvertToYsonString(SetTargetPipelineState(ConvertTo<TSetTargetPipelineStateArg>(argument)));
    });
    RegisterCommand("describe-pipeline", EPermission::Read, [this] (const auto& argument) {
        auto parsedArgument = ConvertTo<TDescribePipelineArg>(argument);
        return ConvertToYsonString(NDescribe::DescribePipeline(
            Runtime_->MakeDescribePipelineArguments(parsedArgument.StatusOnly)));
    });
    RegisterCommand("describe-computation", EPermission::Read, [this] (const auto& argument) {
        auto parsedArgument = ConvertTo<TDescribeComputationArg>(argument);
        return ConvertToYsonString(NDescribe::DescribeComputation(
            Runtime_->GetDescribeFlowView(),
            parsedArgument.ComputationId,
            Runtime_->GetDescribeControllerErrors()));
    });
    RegisterCommand("describe-computations", EPermission::Read, [this] (const auto& argument) {
        ConvertTo<TEmptyArg>(argument);
        return ConvertToYsonString(NDescribe::DescribeComputations(
            Runtime_->GetDescribeFlowView(),
            Runtime_->GetDescribeControllerErrors()));
    });
    RegisterCommand("describe-partition", EPermission::Read, [this] (const auto& argument) {
        auto parsedArgument = ConvertTo<TDescribePartitionArg>(argument);
        auto jobOrchid = Runtime_->GetDescribeJobOrchid(
            parsedArgument.PartitionId,
            parsedArgument.OrchidTimeout);
        return ConvertToYsonString(NDescribe::DescribePartition(
            Runtime_->GetDescribeFlowView(),
            parsedArgument.PartitionId,
            jobOrchid));
    });
    RegisterCommand("describe-worker", EPermission::Read, [this] (const auto& argument) {
        auto parsedArgument = ConvertTo<TDescribeWorkerArg>(argument);
        return ConvertToYsonString(NDescribe::DescribeWorker(
            Runtime_->GetDescribeFlowView(),
            parsedArgument.Worker,
            Runtime_->GetDescribeDeployStageUrl()));
    });
    RegisterCommand("describe-workers", EPermission::Read, [this] (const auto& argument) {
        ConvertTo<TEmptyArg>(argument);
        return ConvertToYsonString(NDescribe::DescribeWorkers(Runtime_->GetDescribeFlowView()));
    });
    RegisterCommand("get-worker-orchid", EPermission::Read, [this] (const auto& argument) {
        return Runtime_->GetWorkerOrchid(argument);
    });
    RegisterCommand("get-controller-orchid", EPermission::Read, [this] (const auto& argument) {
        return Runtime_->GetControllerOrchid(argument);
    });
    RegisterCommand("kill-worker", EPermission::Write, [this] (const auto& argument) {
        return Runtime_->KillWorker(argument);
    });
    RegisterCommand("update-worker", EPermission::Write, [this] (const auto& argument) {
        return Runtime_->UpdateWorker(argument);
    });
    RegisterCommand("get-worker-backtraces", EPermission::Read, [this] (const auto& argument) {
        return Runtime_->GetWorkerBacktraces(argument);
    });
    RegisterCommand("read-states", EPermission::Read, [this] (const auto& argument) {
        return Runtime_->ReadStates(argument);
    });
    RegisterCommand("repair-failed-message", EPermission::Write, [this] (const auto& argument) {
        return Runtime_->ActOnFailedMessage(argument, /*repair*/ true);
    });
    RegisterCommand("discard-failed-message", EPermission::Write, [this] (const auto& argument) {
        return Runtime_->ActOnFailedMessage(argument, /*repair*/ false);
    });
    RegisterCommand("delete-states", EPermission::Write, [this] (const auto& argument) {
        return Runtime_->DeleteStates(argument);
    });
    RegisterCommand("get-flow-core-target", EPermission::Read, [this] (const auto& argument) {
        return ConvertToYsonString(GetFlowCoreTarget(ConvertTo<TGetFlowCoreTargetArg>(argument)));
    });
    RegisterCommand("set-flow-core-target", EPermission::Write, [this] (const auto& argument) {
        return ConvertToYsonString(SetFlowCoreTarget(ConvertTo<TSetFlowCoreTargetArg>(argument)));
    });
}

TYsonString TFlowExecutor::Execute(
    const std::string& command,
    const TYsonString& argument,
    const std::string& user)
{
    return Runtime_->RunCommand(command, argument, user, [&] {
        if (auto it = CommandDescriptors_.find(command); it != CommandDescriptors_.end()) {
            return it->second.Handler(argument, user);
        }
        ThrowCommandNotFound(command);
    });
}

void TFlowExecutor::AuthorizeCommand(
    const std::string& command,
    const std::string& user)
{
    auto descriptor = GetOrDefault(CommandDescriptors_, command);
    if (!descriptor.Handler) {
        ThrowCommandNotFound(command);
    }
    Runtime_->AuthorizeCommand(descriptor.RequiredPermission, user);
}

//! Returns the value and the version of the persisted versioned spec |versionedSpecNode|; for a spec
//! that cannot be parsed, returns the raw stored value, so that it can still be viewed.
template <class TVersionedSpec>
std::pair<INodePtr, TVersion> ReadVersionedSpec(const INodePtr& versionedSpecNode)
{
    const auto& Logger = ControllerLogger();

    if (!versionedSpecNode) {
        auto spec = New<TVersionedSpec>();
        return {ConvertToNode(spec->GetValue()), spec->GetVersion()};
    }

    try {
        auto spec = ConvertTo<TIntrusivePtr<TVersionedSpec>>(versionedSpecNode);
        return {ConvertToNode(spec->GetValue()), spec->GetVersion()};
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Persisted spec cannot be parsed, returning its raw value")
            .With("Type", TypeName<TVersionedSpec>())
            .With(ex);

        return {versionedSpecNode->AsMap()->GetChildOrThrow("value"), ReadRawVersion(versionedSpecNode)};
    }
}

TGetFlowViewResult TFlowExecutor::GetFlowView(const TGetFlowViewArg& argument)
{
    return Runtime_->GetFlowView(argument);
}

TGetPipelineDynamicSpecResult TFlowExecutor::GetPipelineDynamicSpec(
    const TGetPipelineDynamicSpecArg& argument)
{
    THROW_ERROR_EXCEPTION_UNLESS(argument.View == "effective" || argument.View == "base",
        "Unknown DynamicSpec view %Qv",
        argument.View);
    TVersionedDynamicPipelineSpecPtr versionedSpec;
    INodePtr specNode;
    auto versionedSpecNode = Runtime_->GetPipelineDynamicSpecNode();
    try {
        versionedSpec = versionedSpecNode
            ? ConvertTo<TVersionedDynamicPipelineSpecPtr>(versionedSpecNode)
            : New<TVersionedDynamicPipelineSpec>();
        specNode = ConvertToNode(argument.View == "effective"
                ? versionedSpec->GetValue()
                : versionedSpec->GetBaseSpec());
    } catch (const std::exception& ex) {
        const auto& Logger = ControllerLogger();
        YT_TLOG_WARNING("Persisted DynamicSpec cannot be parsed, returning its raw view")
            .With(ex);
        auto base = versionedSpecNode->AsMap()->GetChildOrThrow("value");
        versionedSpec = ReadDynamicSpecMetadata(versionedSpecNode);
        specNode = argument.View == "effective"
            ? ApplyDynamicSpecPatches(base, versionedSpec->Patches)
            : base;
    }
    TGetPipelineDynamicSpecResult result;
    result.Spec = GetNodeByYPath(specNode, TYPath(argument.Path));
    result.Version = versionedSpec->GetVersion();
    if (argument.Blame) {
        result.Blame = BuildDynamicSpecBlameSnapshot(versionedSpec);
    }
    return result;
}

TSetPipelineDynamicSpecResult TFlowExecutor::SetPipelineDynamicSpec(const TSetPipelineDynamicSpecArg& argument)
{
    return Runtime_->SetPipelineDynamicSpec(argument);
}

TGetPipelineSpecResult TFlowExecutor::GetPipelineSpec(const TGetPipelineSpecArg& argument)
{
    auto [specNode, version] = ReadVersionedSpec<TVersionedPipelineSpec>(Runtime_->GetPipelineSpecNode());
    TGetPipelineSpecResult result;
    result.Spec = GetNodeByYPath(specNode, TYPath(argument.Path));
    result.Version = version;
    return result;
}

TSetPipelineSpecResult TFlowExecutor::SetPipelineSpec(const TSetPipelineSpecArg& argument)
{
    return Runtime_->SetPipelineSpec(argument);
}

TSetPipelineSpecsResult TFlowExecutor::SetPipelineSpecs(const TSetPipelineSpecsArg& argument)
{
    return Runtime_->SetPipelineSpecs(argument);
}

TGetPipelineStateResult TFlowExecutor::GetPipelineState(const TGetPipelineStateArg& /*argument*/)
{
    TGetPipelineStateResult result;
    result.PipelineState = Runtime_->GetPipelineState();
    return result;
}

TSetTargetPipelineStateResult TFlowExecutor::SetTargetPipelineState(const TSetTargetPipelineStateArg& argument)
{
    return Runtime_->SetTargetPipelineState(argument);
}

TGetFlowCoreTargetResult TFlowExecutor::GetFlowCoreTarget(const TGetFlowCoreTargetArg& /*argument*/)
{
    auto versionedTarget = Runtime_->GetFlowCoreTarget();
    TGetFlowCoreTargetResult result;
    result.FlowCoreTarget = versionedTarget->GetValue();
    result.Version = versionedTarget->GetVersion();
    return result;
}

TSetFlowCoreTargetResult TFlowExecutor::SetFlowCoreTarget(const TSetFlowCoreTargetArg& argument)
{
    return Runtime_->SetFlowCoreTarget(argument);
}

void TFlowExecutor::RegisterCommand(
    std::string command,
    EPermission requiredPermission,
    TExecuteHandler handler)
{
    RegisterCommand(
        std::move(command),
        requiredPermission,
        [handler = std::move(handler)] (const TYsonString& argument, const std::string&) {
            return handler(argument);
        });
}

void TFlowExecutor::RegisterCommand(
    std::string command,
    EPermission requiredPermission,
    TUserExecuteHandler handler)
{
    auto inserted = CommandDescriptors_.emplace(
        command,
        TCommandDescriptor{
            .Handler = std::move(handler),
            .RequiredPermission = requiredPermission,
        })
        .second;
    YT_VERIFY(inserted);
    Commands_.push_back(std::move(command));
}

EPermission TFlowExecutor::GetCommandRequiredPermission(const std::string& command) const
{
    if (auto it = CommandDescriptors_.find(command); it != CommandDescriptors_.end()) {
        return it->second.RequiredPermission;
    }
    THROW_ERROR_EXCEPTION(
        "No such command: %v. Cannot get required permission for unknown command. Possible commands: %v",
        command,
        ConvertToYsonString(Commands_, EYsonFormat::Text));
}

void TFlowExecutor::ThrowCommandNotFound(const std::string& command) const
{
    THROW_ERROR_EXCEPTION(
        "No such command: %v, possible commands: %v",
        command,
        ConvertToYsonString(Commands_, EYsonFormat::Text));
}

////////////////////////////////////////////////////////////////////////////////

struct TLiveFlowExecutorRuntime
    : public IFlowExecutorRuntime
{
public:
    TLiveFlowExecutorRuntime(
        IControllerPtr controller,
        IPersistedStateManagerPtr persistedStateManager,
        IYTConnectorPtr ytConnector,
        TControllerServiceConfigPtr config,
        NYTree::IMapNodePtr orchidRoot,
        IStatusProfilerPtr rootStatusProfiler,
        IInvokerPtr poolInvoker,
        NHttp::IClientPtr httpClient,
        NRpc::IChannelFactoryPtr channelFactory,
        IPipelineAuthenticatorPtr authenticator);

    TYsonString RunCommand(
        const std::string& command,
        const TYsonString& argument,
        const std::string& user,
        const TCommandHandler& handler) override;

protected:
    TLogger Logger;

private:
    const IControllerPtr Controller_;
    const IPersistedStateManagerPtr PersistedStateManager_;
    const IYTConnectorPtr YTConnector_;
    const TControllerServiceConfigPtr Config_;
    const NYTree::IMapNodePtr OrchidRoot_;
    const IStatusProfilerPtr RootStatusProfiler_;
    const NHttp::IClientPtr HttpClient_;
    const NRpc::IChannelFactoryPtr ChannelFactory_;
    const NRpc::IChannelFactoryPtr WorkerChannelFactory_;
    const IPipelineAuthenticatorPtr Authenticator_;
    const TLoadThroughputThrottlerPtr TablesThrottler_;
    const NTables::IKeyStatesPtr KeyStates_;
    const NTables::IPartitionStatesPtr PartitionStates_;
    const NQueryClient::IColumnEvaluatorCachePtr ColumnEvaluatorCache_;
    const IInvokerPtr PoolInvoker_;
    //! Serializes spec updates that validate the static and dynamic specs as a pair. Only the leader
    //! persists specs (commits are fenced by its lease), so a lock in this process is enough.
    TAsyncReaderWriterLock SpecUpdateLock_;

private:
    TGetFlowViewResult GetFlowView(const TGetFlowViewArg& argument) override;

    //! Like get-flow-view but returns a compressed payload (TCompressedFlowViewResult); the codec comes
    //! from the dynamic spec. The full cached view is served from the keeper's pre-compressed blob.
    TGetFlowViewV2Result GetFlowViewV2(const TGetFlowViewV2Arg& argument) override;

    INodePtr GetPipelineSpecNode() override;
    INodePtr GetPipelineDynamicSpecNode() override;
    TVersionedFlowCoreTargetPtr GetFlowCoreTarget() override;
    EPipelineState GetPipelineState() override;

    //! Reads the in-memory FlowView when the keeper is initialized, the persisted state otherwise.
    TObservedPipelineState ObservePipelineState();

    TSetPipelineDynamicSpecResult SetPipelineDynamicSpec(const TSetPipelineDynamicSpecArg& argument) override;
    TSetPipelineDynamicSpecResult DoSetPipelineDynamicSpec(const TSetPipelineDynamicSpecArg& argument);
    TSetPipelineDynamicSpecResult PatchPipelineDynamicSpec(const TDynamicSpecPatchRequest& argument) override;
    TSetPipelineDynamicSpecResult DoPatchPipelineDynamicSpec(const TDynamicSpecPatchRequest& argument);

    TSetPipelineSpecResult SetPipelineSpec(const TSetPipelineSpecArg& argument) override;

    TSetPipelineSpecsResult SetPipelineSpecs(const TSetPipelineSpecsArg& argument) override;

    TSetTargetPipelineStateResult SetTargetPipelineState(const TSetTargetPipelineStateArg& argument) override;

    TSetFlowCoreTargetResult SetFlowCoreTarget(const TSetFlowCoreTargetArg& argument) override;
    TFlowViewPtr GetDescribeFlowView() override;
    THashMap<std::string, TError> GetDescribeControllerErrors() override;
    NDescribe::TDescribePipelineArguments MakeDescribePipelineArguments(bool statusOnly) override;
    TErrorOr<TYsonString> GetDescribeJobOrchid(
        const TPartitionId& partitionId,
        TDuration timeout) override;
    std::string GetDescribeDeployStageUrl() override;
    TFuture<TYsonString> RequestWorkerOrchid(const std::string& worker, const std::string& path);
    TYsonString GetWorkerOrchid(const TYsonString& argument) override;
    TYsonString GetControllerOrchid(const TYsonString& argument) override;
    TYsonString KillWorker(const TYsonString& argument) override;
    TYsonString UpdateWorker(const TYsonString& argument) override;
    TYsonString GetWorkerBacktraces(const TYsonString& argument) override;

    TYsonString ReadStates(const TYsonString& argument) override;

    TYsonString DeleteStates(const TYsonString& argument) override;
    TYsonString ActOnFailedMessage(const TYsonString& argument, bool repair) override;


    void AuthorizeCommand(EPermission permission, const std::string& user) override;
};

////////////////////////////////////////////////////////////////////////////////

TGetFlowViewResult TLiveFlowExecutorRuntime::GetFlowView(const TGetFlowViewArg& argument)
{
    if (argument.Path.empty()) {
        return Controller_->GetFlowViewKeeper()->GetYsonString(argument.Cache);
    }
    return Controller_->GetFlowViewKeeper()->GetYsonStringByPath(TYPath(argument.Path), argument.Cache);
}

TGetFlowViewV2Result TLiveFlowExecutorRuntime::GetFlowViewV2(const TGetFlowViewV2Arg& argument)
{
    auto keeper = Controller_->GetFlowViewKeeper();
    // The common full-view case is served straight from the keeper's pre-compressed cache; a sub-path or a
    // fresh (cache=false) view is serialized via GetFlowView and compressed with the current codec.
    auto compressed = (argument.Path.empty() && argument.Cache)
        ? keeper->GetCompressedYsonString()
        : keeper->CompressYson(GetFlowView(argument));
    TGetFlowViewV2Result result;
    result.Codec = compressed.Codec;
    result.Data = std::string(compressed.Data.Begin(), compressed.Data.Size());
    return result;
}

////////////////////////////////////////////////////////////////////////////////

////////////////////////////////////////////////////////////////////////////////

//! Spec updates race the controller's own committing cycle: both write the pipeline's important
//! versions, and with the dyntable backend both also touch the leader lease row, so a row lock
//! conflict is an expected outcome rather than a failure. The pause is randomized because a fixed
//! one lets an update collide with the same periodic writer over and over.
bool IsRetriableSpecUpdateError(const TError& error)
{
    return static_cast<bool>(error.FindMatching(NTabletClient::EErrorCode::TransactionLockConflict));
}

TDuration GetSpecUpdateRetryDelay(TDuration period, int attempt)
{
    auto backoff = period * (1 << std::min(attempt, 3));
    return backoff / 2 + TDuration::MicroSeconds(RandomNumber<ui64>(backoff.MicroSeconds() + 1));
}

INodePtr TLiveFlowExecutorRuntime::GetPipelineDynamicSpecNode()
{
    return PersistedStateManager_->RecoverDynamicSpecNode();
}

////////////////////////////////////////////////////////////////////////////////

TSetPipelineDynamicSpecResult TLiveFlowExecutorRuntime::SetPipelineDynamicSpec(const TSetPipelineDynamicSpecArg& argument)
{
    for (int attempt = 0;; ++attempt) {
        try {
            return DoSetPipelineDynamicSpec(argument);
        } catch (const TErrorException& exception) {
            if (argument.ExpectedVersion || attempt + 1 >= Config_->SetSpecRetryCount ||
                !IsRetriableSpecUpdateError(exception.Error()))
            {
                throw;
            }
            auto delay = GetSpecUpdateRetryDelay(Config_->SetSpecRetryPeriod, attempt);
            TDelayedExecutor::WaitForDuration(delay);
        }
    }
}

TSetPipelineDynamicSpecResult TLiveFlowExecutorRuntime::DoSetPipelineDynamicSpec(const TSetPipelineDynamicSpecArg& argument)
{
    auto specUpdateGuard = WaitFor(TAsyncLockWriterGuard::Acquire(&SpecUpdateLock_))
        .ValueOrThrow();
    auto current = PersistedStateManager_->RecoverDynamicSpec();
    THROW_ERROR_EXCEPTION_IF(argument.ExpectedVersion && *argument.ExpectedVersion != current->GetVersion(),
        EErrorCode::SpecVersionMismatch,
        "Spec version mismatch: expected %v, actual %v",
        argument.ExpectedVersion.value_or(TVersion(0)),
        current->GetVersion());

    auto normalized = NormalizeDynamicSpecState(current);
    auto base = ConvertToNode(normalized->GetBaseSpec());
    if (argument.Remove) {
        THROW_ERROR_EXCEPTION_IF(argument.Path.empty(), "Cannot remove the root DynamicSpec");
        RemoveNodeByYPath(base, TYPath(argument.Path));
    } else {
        THROW_ERROR_EXCEPTION_UNLESS(argument.Spec, "Spec must be specified");
        if (argument.Path.empty()) {
            base = argument.Spec;
        } else {
            SetNodeByYPath(base, TYPath(argument.Path), argument.Spec);
        }
    }
    auto candidate = UpdateDynamicSpecBase(current, base, Controller_->GetVersionProvider());
    ValidateProcessFunctionGraphDynamicSpec(PersistedStateManager_->RecoverSpec()->GetValue(), candidate->GetValue());
    if (candidate->GetVersion() != current->GetVersion()) {
        PersistedStateManager_->PersistSpecs(std::nullopt, std::nullopt, candidate, current->GetVersion());
        Controller_->GetFlowViewKeeper()->SetSpecs(std::nullopt, candidate);
    }
    TSetPipelineDynamicSpecResult result;
    result.Version = candidate->GetVersion();
    return result;
}

TSetPipelineDynamicSpecResult TLiveFlowExecutorRuntime::PatchPipelineDynamicSpec(const TDynamicSpecPatchRequest& argument)
{
    for (int attempt = 0;; ++attempt) {
        try {
            return DoPatchPipelineDynamicSpec(argument);
        } catch (const TErrorException& exception) {
            if (argument.ExpectedVersion || attempt + 1 >= Config_->SetSpecRetryCount ||
                !IsRetriableSpecUpdateError(exception.Error()))
            {
                throw;
            }
            auto delay = GetSpecUpdateRetryDelay(Config_->SetSpecRetryPeriod, attempt);
            YT_TLOG_INFO("Dynamic spec update conflicted, retrying")
                .With("Attempt", attempt + 1)
                .With("Delay", delay)
                .With(exception.Error());
            TDelayedExecutor::WaitForDuration(delay);
        }
    }
}

TSetPipelineDynamicSpecResult TLiveFlowExecutorRuntime::DoPatchPipelineDynamicSpec(const TDynamicSpecPatchRequest& argument)
{
    auto specUpdateGuard = WaitFor(TAsyncLockWriterGuard::Acquire(&SpecUpdateLock_))
        .ValueOrThrow();
    auto current = PersistedStateManager_->RecoverDynamicSpec();
    auto candidate = ApplyDynamicSpecPatch(
        current,
        argument,
        Controller_->GetVersionProvider());
    ValidateProcessFunctionGraphDynamicSpec(PersistedStateManager_->RecoverSpec()->GetValue(), candidate->GetValue());
    if (candidate->GetVersion() != current->GetVersion()) {
        PersistedStateManager_->PersistSpecs(std::nullopt, std::nullopt, candidate, current->GetVersion());
        Controller_->GetFlowViewKeeper()->SetSpecs(std::nullopt, candidate);
    }
    TSetPipelineDynamicSpecResult result;
    result.Version = candidate->GetVersion();
    return result;
}

INodePtr TLiveFlowExecutorRuntime::GetPipelineSpecNode()
{
    return PersistedStateManager_->RecoverSpecNode();
}

////////////////////////////////////////////////////////////////////////////////

// Gate for state-accessor mutations: allows Stopped/Completed, or Paused with force=true.
// Unknown is rejected: we must observe the pipeline before touching its state.
void CheckPipelineSafeForStateMutation(
    const TFlowViewKeeperPtr& keeper,
    bool force,
    TStringBuf actionName)
{
    auto flowView = keeper->GetFlowView();
    THROW_ERROR_EXCEPTION_UNLESS(flowView->IsSynced(),
        "Cannot %v: controller has not observed the pipeline yet, retry later",
        actionName);

    const auto state = flowView->State->ExecutionSpec->PipelineState->GetValue();
    if (state == EPipelineState::Stopped || state == EPipelineState::Completed) {
        return;
    }
    if (state == EPipelineState::Paused && force) {
        return;
    }
    THROW_ERROR_EXCEPTION(
        "Cannot %v while pipeline is %Qlv; stop the pipeline first%v",
        actionName,
        state,
        state == EPipelineState::Paused
            ? " (or pass force=true to apply on a paused pipeline)"
            : "");
}

TSetPipelineSpecResult TLiveFlowExecutorRuntime::SetPipelineSpec(const TSetPipelineSpecArg& argument)
{
    // Delegate to SetPipelineSpecs.
    TSetPipelineSpecsArg specsArg;
    specsArg.Spec = argument.Spec;
    specsArg.DynamicSpec = std::nullopt;
    specsArg.ExpectedSpecVersion = argument.ExpectedVersion;
    specsArg.ExpectedDynamicSpecVersion = std::nullopt;
    specsArg.AllowSpecUpdateWithoutStop = argument.Force;
    specsArg.ValidateStrict = false;

    auto specsResult = SetPipelineSpecs(specsArg);

    TSetPipelineSpecResult result;
    result.Version = specsResult.SpecVersion;
    return result;
}

namespace {

//! Returns the spec from |persistedVersionedSpecNode| updated with |newSpecValueNode|. An unparsable
//! |persistedVersionedSpecNode| is accepted only when |newSpecValueNode| replaces it.
template <class TSpecValue, class TVersionedSpec = TVersionedValue<TSpecValue>>
TIntrusivePtr<TVersionedSpec> PrepareSpecUpdate(
    const INodePtr& persistedVersionedSpecNode,
    const std::optional<INodePtr>& newSpecValueNode,
    const IVersionProviderPtr& versionProvider,
    const NLogging::TLogger& logger)
{
    const auto& Logger = logger;

    TIntrusivePtr<TVersionedSpec> spec;
    bool replacesUnparsable = false;
    if (!persistedVersionedSpecNode) {
        spec = New<TVersionedSpec>();
    } else {
        try {
            spec = ConvertTo<TIntrusivePtr<TVersionedSpec>>(persistedVersionedSpecNode);
        } catch (const std::exception& ex) {
            if (!newSpecValueNode) {
                throw;
            }

            YT_TLOG_WARNING("Persisted spec cannot be parsed, replacing it with the requested one")
                .With("Type", TypeName<TVersionedSpec>())
                .With(ex);

            auto row = NYTree::CloneNode(persistedVersionedSpecNode)->AsMap();
            row->RemoveChild("value");
            spec = ConvertTo<TIntrusivePtr<TVersionedSpec>>(row);
            replacesUnparsable = true;
        }
    }

    if (newSpecValueNode) {
        auto changed = spec->TrySetValue(ConvertTo<TSpecValue>(*newSpecValueNode), versionProvider);
        // The unparsable persisted row must be replaced even by a default value.
        if (!changed && replacesUnparsable) {
            spec->Bump(versionProvider);
        }
    }

    return spec;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TSetPipelineSpecsResult TLiveFlowExecutorRuntime::SetPipelineSpecs(const TSetPipelineSpecsArg& argument)
{
    // At least one spec must be specified.
    THROW_ERROR_EXCEPTION_UNLESS(argument.Spec || argument.DynamicSpec,
        "At least one of Spec or DynamicSpec must be specified");

    auto keeper = Controller_->GetFlowViewKeeper();
    TSetPipelineSpecsResult result;

    for (int attempt = 0; attempt < Config_->SetSpecRetryCount; ++attempt) {
        try {
            auto specUpdateGuard = WaitFor(TAsyncLockWriterGuard::Acquire(&SpecUpdateLock_))
                .ValueOrThrow();
            auto observed = ObservePipelineState();
            auto persistedSpecNode = PersistedStateManager_->RecoverSpecNode();
            auto spec = PrepareSpecUpdate<TPipelineSpecPtr>(
                persistedSpecNode,
                argument.Spec,
                Controller_->GetVersionProvider(),
                Logger);
            const auto originalSpecVersion = persistedSpecNode ? ReadRawVersion(persistedSpecNode) : TVersion(0);
            auto persistedDynamicSpecNode = PersistedStateManager_->RecoverDynamicSpecNode();
            auto dynamicSpec = PrepareSpecUpdate<TDynamicPipelineSpecPtr, TVersionedDynamicPipelineSpec>(
                persistedDynamicSpecNode,
                argument.DynamicSpec,
                Controller_->GetVersionProvider(),
                Logger);
            const auto originalDynamicSpecVersion = persistedDynamicSpecNode ? ReadRawVersion(persistedDynamicSpecNode) : TVersion(0);
            auto flowCoreTarget = PersistedStateManager_->RecoverFlowCoreTarget();

            const auto& targetValue = flowCoreTarget->GetValue();
            const auto& actualFlowCoreVersion = Controller_->GetNodeInfo()->FlowCoreVersion;
            if (!CheckFlowCoreTarget(targetValue, actualFlowCoreVersion)) {
                THROW_ERROR_EXCEPTION(NFlow::EErrorCode::FlowCoreTargetMismatch,
                    "Flow core target mismatches with actual running Controller version, cannot modify Spec")
                    .With("flow_core_target", targetValue)
                    .With("actual_flow_core_version", actualFlowCoreVersion);
            }

            auto expectedVersions = CloneYsonStruct(observed.ExpectedVersions);
            expectedVersions->PipelineSpecVersion = originalSpecVersion;
            if (argument.ExpectedSpecVersion) {
                expectedVersions->PipelineSpecVersion = *argument.ExpectedSpecVersion;
            }
            const auto expectedDynamicSpecVersion = argument.ExpectedDynamicSpecVersion.value_or(originalDynamicSpecVersion);

            THROW_ERROR_EXCEPTION_IF(argument.ExpectedDynamicSpecVersion &&
                    *argument.ExpectedDynamicSpecVersion != originalDynamicSpecVersion,
                NFlow::EErrorCode::SpecVersionMismatch,
                "Dynamic spec version mismatch: expected %v, actual %v",
                expectedDynamicSpecVersion,
                originalDynamicSpecVersion);

            const TSpecValidationContext validationContext(YTConnector_->GetPipelinePath().GetCluster());
            if (argument.Spec) {
                ValidatePipelineSpec(spec->GetValue(), validationContext);
            }
            if (argument.DynamicSpec) {
                dynamicSpec = UpdateDynamicSpecBase(dynamicSpec, *argument.DynamicSpec, Controller_->GetVersionProvider());
                ValidateDynamicPipelineSpec(dynamicSpec->GetValue());
            }

            result.SpecVersion = spec->GetVersion();
            result.DynamicSpecVersion = dynamicSpec->GetVersion();

            bool specChanged = (spec->GetVersion() != originalSpecVersion);
            bool dynamicSpecChanged = (dynamicSpec->GetVersion() != originalDynamicSpecVersion);

            if (!specChanged && !dynamicSpecChanged) {
                // No version increment - no change.
                break;
            }

            // Node parameters of graphs are validated for the resulting pair of specs, regardless of strict validation.
            ValidateProcessFunctionGraphDynamicSpec(spec->GetValue(), dynamicSpec->GetValue());

            ValidatePipelineSafeForSpecUpdate(observed, specChanged, argument.AllowSpecUpdateWithoutStop, targetValue);

            if (argument.ValidateStrict) {
                std::vector<TError> errors;
                if (argument.Spec) {
                    auto specNode = argument.Spec.value()->AsMap();
                    auto specErrors = NFlow::TRegistry::Get()->ValidatePipelineSpecParseability(specNode, /*parsedParameters*/ nullptr, validationContext);
                    if (!specErrors.empty()) {
                        errors.push_back(TError("Strict validation failed for Spec").With(specErrors));
                    }
                }

                if (argument.DynamicSpec) {
                    auto baseErrors = NFlow::TRegistry::Get()->ValidateDynamicPipelineSpecParseability(
                        spec->GetValue(),
                        argument.DynamicSpec.value()->AsMap());
                    if (!baseErrors.empty()) {
                        errors.push_back(TError("Strict validation failed for DynamicSpec base").With(baseErrors));
                    }
                }

                // If dynamic spec is not changed we still validate it with new static spec.
                auto dynamicSpecNode = ConvertTo<IMapNodePtr>(dynamicSpec->GetValue());
                auto dynamicSpecErrors = NFlow::TRegistry::Get()->ValidateDynamicPipelineSpecParseability(spec->GetValue(), dynamicSpecNode);
                if (!dynamicSpecErrors.empty()) {
                    errors.push_back(TError("Strict validation failed for DynamicSpec").With(dynamicSpecErrors));
                }

                if (!errors.empty()) {
                    THROW_ERROR_EXCEPTION("Strict validation failed for specs").With(errors);
                }
            }

            // Persist specs atomically.
            PersistedStateManager_->PersistSpecs(
                specChanged ? std::make_optional(spec) : std::nullopt,
                specChanged ? std::make_optional(expectedVersions) : std::nullopt,
                dynamicSpecChanged ? std::make_optional(dynamicSpec) : std::nullopt,
                dynamicSpecChanged ? std::make_optional(expectedDynamicSpecVersion) : std::nullopt);

            // Update keeper atomically after successful persist; without a FlowView the scheduler loop
            // reloads the specs.
            if (keeper->TryGetFlowView()) {
                keeper->SetSpecs(
                    specChanged ? std::make_optional(spec) : std::nullopt,
                    dynamicSpecChanged ? std::make_optional(dynamicSpec) : std::nullopt);
            }

            break;
        } catch (const TErrorException& exception) {
            if (attempt + 1 == Config_->SetSpecRetryCount) {
                throw;
            }
            if (exception.Error().FindMatching(NFlow::EErrorCode::PipelineStateVersionMismatch)) {
                continue;
            }
            if (exception.Error().FindMatching(NFlow::EErrorCode::FlowCoreTargetVersionMismatch)) {
                // The persisted FlowCoreTarget version can be ahead of the
                // controller's in-memory flow view.
                TDelayedExecutor::WaitForDuration(Config_->SetSpecRetryPeriod);
                continue;
            }
            // Conflict occurs when PersistSpecs transaction overlaps with a concurrent PersistFlowState transaction.
            // Both transactions are updating ImportantVersionsKey.
            if (exception.Error().FindMatching(NTabletClient::EErrorCode::TransactionLockConflict)) {
                TDelayedExecutor::WaitForDuration(Config_->SetSpecRetryPeriod);
                continue;
            }
            throw;
        }
    }

    return result;
}

TSetTargetPipelineStateResult TLiveFlowExecutorRuntime::SetTargetPipelineState(const TSetTargetPipelineStateArg& argument)
{
    // TODO(pechatnov): Move it closer to EPipelineState definition.
    constexpr auto isTargetPipelineState = [] (EPipelineState state) {
        return state == EPipelineState::Completed || state == EPipelineState::Stopped || state == EPipelineState::Paused;
    };

    THROW_ERROR_EXCEPTION_UNLESS(isTargetPipelineState(argument.TargetPipelineState), "State %Qv cannot be target pipeline state", argument.TargetPipelineState);

    auto keeper = Controller_->GetFlowViewKeeper();

    auto observed = ObservePipelineState();
    if (observed.Synced) {
        const auto currentPipelineState = observed.State;
        if (currentPipelineState == EPipelineState::Completed) {
            THROW_ERROR_EXCEPTION(
                "Pipeline is in %Qlv state, cannot change target state to %Qlv: "
                "Completed is a final state with no expected transitions. "
                "Recreate the pipeline to recover.",
                currentPipelineState,
                argument.TargetPipelineState);
        }
    }

    auto dynamicSpec = PersistedStateManager_->RecoverDynamicSpec();
    if (dynamicSpec->GetBaseSpec()->TargetState == argument.TargetPipelineState) {
        return {};
    }

    // Refuse start-pipeline when the controller does not match the FlowCoreTarget. In that case new TargetState
    // would be silently ignored and the pipeline would stay in its current state with no visible progress.
    if (argument.TargetPipelineState == EPipelineState::Completed) {
        auto target = PersistedStateManager_->RecoverFlowCoreTarget();
        const auto& targetValue = target->GetValue();
        const auto& controllerFlowCoreVersion = Controller_->GetNodeInfo()->FlowCoreVersion;
        if (!CheckFlowCoreTarget(targetValue, controllerFlowCoreVersion)) {
            THROW_ERROR_EXCEPTION(
                NFlow::EErrorCode::FlowCoreTargetMismatch,
                "Cannot start pipeline: controller FlowCoreVersion does not match FlowCoreTarget. "
                "Update the controller binary or reset the target.")
                .With("flow_core_target", targetValue)
                .With("controller_flow_core_version", controllerFlowCoreVersion);
        }
    }

    const auto expectedVersion = dynamicSpec->GetVersion();

    dynamicSpec = UpdateDynamicSpecTargetState(
        dynamicSpec,
        argument.TargetPipelineState,
        Controller_->GetVersionProvider());
    if (dynamicSpec->GetVersion() != expectedVersion) {
        PersistedStateManager_->PersistSpecs(std::nullopt, std::nullopt, dynamicSpec, expectedVersion);
        if (keeper->TryGetFlowView()) {
            keeper->SetSpecs(std::nullopt, dynamicSpec);
        }
    }

    return {};
}

EPipelineState TLiveFlowExecutorRuntime::GetPipelineState()
{
    auto observed = ObservePipelineState();
    return observed.Synced ? observed.State : EPipelineState::Unknown;
}

TObservedPipelineState TLiveFlowExecutorRuntime::ObservePipelineState()
{
    Controller_->EnsureIsLeader();
    if (auto flowView = Controller_->GetFlowViewKeeper()->TryGetFlowView()) {
        return {
            .ExpectedVersions = MakePipelineImportantVersions(flowView->State, flowView->CurrentSpec),
            .State = flowView->State->ExecutionSpec->PipelineState->GetValue(),
            .Synced = flowView->IsSynced(),
        };
    }

    return PersistedStateManager_->RecoverPersistedPipelineState();
}

TVersionedFlowCoreTargetPtr TLiveFlowExecutorRuntime::GetFlowCoreTarget()
{
    return PersistedStateManager_->RecoverFlowCoreTarget();
}

////////////////////////////////////////////////////////////////////////////////

TSetFlowCoreTargetResult TLiveFlowExecutorRuntime::SetFlowCoreTarget(const TSetFlowCoreTargetArg& argument)
{
    auto observed = ObservePipelineState();
    ValidatePipelineSafeForFlowCoreTargetUpdate(observed, argument.AllowUpdateOnPause);

    // Read the current persisted target to get the up-to-date version.
    // The keeper's FlowView may be stale (e.g. when the pipeline is stopped and not reloading target).
    auto currentTarget = PersistedStateManager_->RecoverFlowCoreTarget();

    TSetFlowCoreTargetResult result;

    // Target value already matches. Additionally, if the caller specified an expected version,
    // verify it matches the current version — otherwise we must proceed and persist a new version
    // so the caller can detect the update.
    bool targetMatches = currentTarget->GetValue() == argument.FlowCoreTarget;
    bool targetVersionMatches = !argument.ExpectedVersion || *argument.ExpectedVersion == currentTarget->GetVersion();
    if (targetMatches && targetVersionMatches) {
        result.Version = currentTarget->GetVersion();
        return result;
    }

    auto expectedVersions = CloneYsonStruct(observed.ExpectedVersions);
    expectedVersions->FlowCoreTargetVersion = argument.ExpectedVersion.value_or(currentTarget->GetVersion());

    auto newTarget = CloneYsonStruct(currentTarget);
    newTarget->TrySetValue(argument.FlowCoreTarget, Controller_->GetVersionProvider());

    PersistedStateManager_->PersistFlowCoreTarget(newTarget, expectedVersions);

    result.Version = newTarget->GetVersion();
    return result;
}

NDescribe::TDescribePipelineArguments TLiveFlowExecutorRuntime::MakeDescribePipelineArguments(bool statusOnly)
{
    auto controllerErrors = RootStatusProfiler_->GetStatus().Errors;

    TFlowViewPtr flowView;
    try {
        flowView = Controller_->GetFlowViewKeeper()->GetFlowView();
    } catch (const TErrorException& ex) {
        if (!statusOnly) {
            throw;
        }
        controllerErrors["flow_view_keeper"] = TError(ex);
    }

    // The internal flow tables bundle is resolved via the connector, which caches the result
    // and is warmed at controller startup; it is ready by the time describe runs.
    auto flowTablesBundle = WaitFor(YTConnector_->GetFlowTablesBundle()).ValueOrThrow();

    return {
        .FlowView = flowView,
        .ControllerErrors = controllerErrors,
        .Logger = ControllerLogger(),
        .Authenticator = Authenticator_,
        .StatusOnly = statusOnly,
        .ControllerFlowCoreVersion = Controller_->GetNodeInfo()->FlowCoreVersion,
        .ControllerBuildInfo = GetFlowCoreBuildInfo(),
        .ControllerBuildType = Controller_->GetNodeInfo()->BuildType,
        .FlowTablesBundle = std::move(flowTablesBundle),
        .DeployStageUrl = GetDeployStageUrl(),
        .ControllerNodeInfo = Controller_->GetNodeInfo(),
        .DeployInfo = GetDeployInfo(),
    };
}

////////////////////////////////////////////////////////////////////////////////

TErrorOr<TYsonString> TLiveFlowExecutorRuntime::GetDescribeJobOrchid(
    const TPartitionId& partitionId,
    TDuration timeout)
{
    TErrorOr<TYsonString> jobOrchid;
    try {
        auto partitionCodicilGuard = TErrorCodicils::MakeGuard("partition_id", [&] {
            return ToString(partitionId);
        });

        auto flowView = Controller_->GetFlowViewKeeper()->GetFlowView();
        const auto& layout = flowView->State->ExecutionSpec->Layout;
        auto partitionIt = layout->Partitions.find(partitionId);
        THROW_ERROR_EXCEPTION_IF(partitionIt == layout->Partitions.end(), "Partition %Qv not found", partitionId);
        auto jobId = partitionIt->second->CurrentJobId;
        THROW_ERROR_EXCEPTION_UNLESS(jobId.has_value(), "Partition %Qv has no job", partitionId);
        auto jobIt = layout->Jobs.find(*jobId);
        THROW_ERROR_EXCEPTION_IF(jobIt == layout->Jobs.end(), "Job %Qv not found", *jobId);
        auto workerAddress = jobIt->second->WorkerAddress;

        auto req = RequestWorkerOrchid(workerAddress, Format("/job_tracker/jobs/%v", *jobId));
        jobOrchid = WaitFor(req.WithTimeout(timeout)).ValueOrThrow();
    } catch (const std::exception& e) {
        jobOrchid = TError(e);
    }

    return jobOrchid;
}

TFlowViewPtr TLiveFlowExecutorRuntime::GetDescribeFlowView()
{
    return Controller_->GetFlowViewKeeper()->GetFlowView();
}

THashMap<std::string, TError> TLiveFlowExecutorRuntime::GetDescribeControllerErrors()
{
    return RootStatusProfiler_->GetStatus().Errors;
}

std::string TLiveFlowExecutorRuntime::GetDescribeDeployStageUrl()
{
    return GetDeployStageUrl();
}

////////////////////////////////////////////////////////////////////////////////

struct TGetWorkerOrchidArg
    : public TYsonStructLite
{
    std::string Worker;
    std::string Path;

    REGISTER_YSON_STRUCT_LITE(TGetWorkerOrchidArg);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("worker", &TThis::Worker);
        registrar.Parameter("path", &TThis::Path)
            .Default("");
        registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
    }
};

TFuture<TYsonString> TLiveFlowExecutorRuntime::RequestWorkerOrchid(const std::string& worker, const std::string& path)
{
    auto workerCodicilGuard = TErrorCodicils::MakeGuard("worker", [&] {
        return worker;
    });
    auto pathCodicilGuard = TErrorCodicils::MakeGuard("request_path", [&] {
        return path;
    });
    auto state = Controller_->GetFlowViewKeeper()->GetFlowView()->State;
    auto it = state->Workers.find(worker);
    THROW_ERROR_EXCEPTION_IF(it == state->Workers.end(), "Worker is not known");
    THROW_ERROR_EXCEPTION_IF(!path.empty() && !path.starts_with("/"), "Path must be empty or starting with '/'");

    auto ypathService = CreateOrchidYPathService(TOrchidOptions{.Channel = WorkerChannelFactory_->CreateChannel(worker)});
    auto ypathReq = TYPathProxy::Get(TYPath(path));
    return ExecuteVerb(ypathService, ypathReq)
        .Apply(BIND([] (const TYPathProxy::TRspGetPtr& ypathRsp) {
            return TYsonString(ypathRsp->value());
        }));
}

TYsonString TLiveFlowExecutorRuntime::GetWorkerOrchid(const TYsonString& serializedArgument)
{
    auto argument = ConvertTo<TGetWorkerOrchidArg>(serializedArgument);
    // clang-format off
    return BuildYsonStringFluently()
        .BeginMap()
            .Item("value").Value(WaitFor(RequestWorkerOrchid(argument.Worker, argument.Path)).ValueOrThrow())
        .EndMap();
    // clang-format on
}

////////////////////////////////////////////////////////////////////////////////

TYsonString TLiveFlowExecutorRuntime::GetControllerOrchid(const TYsonString& serializedArgument)
{
    auto argument = ConvertTo<TGetControllerOrchidArg>(serializedArgument);
    // Virtual node can not be reached with trivial call of GetNodeByYPath. So use node as IYPathService.
    auto ypathReq = TYPathProxy::Get(TYPath(argument.Path));
    auto ypathRsp = WaitFor(ExecuteVerb(OrchidRoot_, ypathReq)).ValueOrThrow("Orchid local request failed");

    TGetControllerOrchidResult result;
    result.Value = TYsonString(ypathRsp->value());
    return ConvertToYsonString(result);
}

////////////////////////////////////////////////////////////////////////////////

struct TKillWorkerArg
    : public TYsonStructLite
{
    std::string Worker;
    int ExitCode{};
    TDuration Timeout;

    REGISTER_YSON_STRUCT_LITE(TKillWorkerArg);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("worker", &TThis::Worker);
        registrar.Parameter("exit_code", &TThis::ExitCode)
            .Default(13);
        registrar.Parameter("timeout", &TThis::Timeout)
            .Default(TDuration::Minutes(1));

        registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
    }
};

TYsonString TLiveFlowExecutorRuntime::KillWorker(const TYsonString& serializedArgument)
{
    auto argument = ConvertTo<TKillWorkerArg>(serializedArgument);

    auto workerCodicilGuard = TErrorCodicils::MakeGuard("worker", [&] {
        return argument.Worker;
    });

    auto state = Controller_->GetFlowViewKeeper()->GetFlowView()->State;
    auto it = state->Workers.find(argument.Worker);
    THROW_ERROR_EXCEPTION_IF(it == state->Workers.end(), "Worker is not known");

    TAdminServiceProxy proxy(WorkerChannelFactory_->CreateChannel(argument.Worker));
    auto req = proxy.Die();
    req->SetTimeout(argument.Timeout);
    req->set_exit_code(argument.ExitCode);

    auto error = WaitFor(req->Invoke());
    THROW_ERROR_EXCEPTION_IF(error.IsOK(), "Killing worker request should not complete successfully");

    // clang-format off
    return BuildYsonStringFluently()
        .BeginMap()
            .Item("kill_request_response_error").Value(error)
        .EndMap();
    // clang-format on
}

////////////////////////////////////////////////////////////////////////////////


struct TUpdateWorkerArg
    : public TYsonStructLite
{
    std::string Worker;
    std::optional<bool> Banned;
    std::optional<IMapNodePtr> Coefficients;

    REGISTER_YSON_STRUCT_LITE(TUpdateWorkerArg);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("worker", &TThis::Worker);
        registrar.Parameter("banned", &TThis::Banned)
            .Default();
        registrar.Parameter("coefficients", &TThis::Coefficients)
            .Default();

        registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
    }
};

TYsonString TLiveFlowExecutorRuntime::UpdateWorker(const TYsonString& serializedArgument)
{
    auto argument = ConvertTo<TUpdateWorkerArg>(serializedArgument);

    THROW_ERROR_EXCEPTION_IF(argument.Banned.has_value(), "Unimplemented");
    THROW_ERROR_EXCEPTION_IF(argument.Coefficients.has_value(), "Unimplemented");

    // clang-format off
    return BuildYsonStringFluently()
        .BeginMap()
        .EndMap();
    // clang-format on
}

////////////////////////////////////////////////////////////////////////////////

struct TGetWorkerBacktracesArg
    : public TYsonStructLite
{
    std::string Worker;

    REGISTER_YSON_STRUCT_LITE(TGetWorkerBacktracesArg);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("worker", &TThis::Worker);

        registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
    }
};

TYsonString TLiveFlowExecutorRuntime::GetWorkerBacktraces(const TYsonString& serializedArgument)
{
    auto argument = ConvertTo<TGetWorkerBacktracesArg>(serializedArgument);

    auto workerCodicilGuard = TErrorCodicils::MakeGuard("worker", [&] {
        return argument.Worker;
    });

    auto threads = ConvertTo<std::string>(WaitFor(RequestWorkerOrchid(argument.Worker, "/backtraces/threads")).ValueOrThrow());
    auto fibers = ConvertTo<std::string>(WaitFor(RequestWorkerOrchid(argument.Worker, "/backtraces/fibers")).ValueOrThrow());

    // clang-format off
    return BuildYsonStringFluently()
        .BeginMap()
            .Item("text").Value(Format("Threads:\n%v\n\nFibers:\n%v\n", threads, fibers))
        .EndMap();
    // clang-format on
}

////////////////////////////////////////////////////////////////////////////////

// Pick whichever YSON representation of the state is non-empty (raw or delta-coded).
TYsonString FlattenState(const NYsonSerializer::TStatePtr& state)
{
    if (!state) {
        return {};
    }
    const auto internalState = state->GetValueAs<NTables::TInternalState>();
    if (internalState->State && *internalState->State) {
        return *internalState->State;
    }
    if (internalState->Compressed && *internalState->Compressed) {
        return *internalState->Compressed;
    }
    return {};
}

const TPartitionPtr& GetPartitionOrThrow(const TFlowViewPtr& flowView, TPartitionId partitionId)
{
    const auto& layout = flowView->State->ExecutionSpec->Layout;
    const auto it = layout->Partitions.find(partitionId);
    THROW_ERROR_EXCEPTION_IF(it == layout->Partitions.end(),
        "Unknown partition %Qv",
        partitionId);
    return it->second;
}

struct TStateAccessPlan
{
    std::vector<NTables::IKeyStates::TTableKeyFilter> KeyFilters;
    std::vector<NTables::IPartitionStates::TTableKeyFilter> PartitionFilters;
};

// Paginates each filter and feeds chunks to |onChunk|. Stops once |limit| rows total have been
// yielded (if set). Returns the number of rows yielded.
template <class TTable, class TFilter, class TOnChunk>
i64 ForEachMatchingKey(
    const TTable& table,
    const std::vector<TFilter>& filters,
    i64 batchSize,
    std::optional<i64> limit,
    TOnChunk onChunk)
{
    using TTableKey = typename std::remove_reference_t<decltype(*table)>::TTableKey;
    i64 total = 0;
    for (const auto& filter : filters) {
        std::optional<TTableKey> continuation;
        while (true) {
            const i64 pageSize = limit ? std::min<i64>(batchSize, *limit - total) : batchSize;
            if (pageSize <= 0) {
                return total;
            }
            auto listResult = WaitFor(table->List(filter, pageSize, continuation))
                .ValueOrThrow();
            if (listResult.Keys.empty()) {
                break;
            }
            total += std::ssize(listResult.Keys);
            onChunk(std::move(listResult.Keys));
            if (!listResult.ContinuationOffsetExclusive) {
                break;
            }
            continuation = std::move(listResult.ContinuationOffsetExclusive);
        }
    }
    return total;
}

TStateAccessPlan BuildStateAccessPlan(
    const TStateAccessArgs& argument,
    const TFlowViewPtr& flowView,
    const NQueryClient::IColumnEvaluatorCachePtr& evaluatorCache,
    const NLogging::TLogger& logger)
{
    const auto& spec = flowView->CurrentSpec->GetValue();
    if (argument.ComputationId) {
        THROW_ERROR_EXCEPTION_IF(!spec->Computations.contains(*argument.ComputationId),
            "Unknown computation %Qv",
            *argument.ComputationId);
    }

    const bool wantKey = argument.Target == EFlowStateTarget::All || argument.Target == EFlowStateTarget::KeyState;
    const bool wantPartition = argument.Target == EFlowStateTarget::All || argument.Target == EFlowStateTarget::PartitionState;

    TStateAccessPlan plan;

    if (argument.ComputationId) {
        if (wantKey) {
            NTables::IKeyStates::TTableKeyFilter filter;
            filter.ComputationId = argument.ComputationId;
            if (argument.KeyAsYson) {
                const auto& computationSpec = GetOrCrash(spec->Computations, *argument.ComputationId);
                filter.ExactKey = BuildKeyFromYson(*argument.KeyAsYson, computationSpec->GroupBySchema, evaluatorCache, logger);
            }
            filter.Name = argument.Name;
            plan.KeyFilters.push_back(std::move(filter));
        }
        // partition_states has no computation_id column; emit one filter per partition.
        if (wantPartition && !argument.KeyAsYson) {
            const auto& layout = flowView->State->ExecutionSpec->Layout;
            for (const auto& [partitionId, partition] : layout->Partitions) {
                if (partition->ComputationId != *argument.ComputationId) {
                    continue;
                }
                NTables::IPartitionStates::TTableKeyFilter filter;
                filter.PartitionId = partitionId;
                filter.Name = argument.Name;
                plan.PartitionFilters.push_back(std::move(filter));
            }
        }
    } else {
        YT_VERIFY(argument.PartitionId);
        const auto& partition = GetPartitionOrThrow(flowView, *argument.PartitionId);
        if (wantKey && partition->SourceKey) {
            NTables::IKeyStates::TTableKeyFilter filter;
            filter.ComputationId = partition->ComputationId;
            filter.ExactKey = *partition->SourceKey;
            filter.Name = argument.Name;
            plan.KeyFilters.push_back(std::move(filter));
        }
        if (wantPartition) {
            NTables::IPartitionStates::TTableKeyFilter filter;
            filter.PartitionId = *argument.PartitionId;
            filter.Name = argument.Name;
            plan.PartitionFilters.push_back(std::move(filter));
        }
    }

    return plan;
}

TYsonString TLiveFlowExecutorRuntime::ReadStates(const TYsonString& serializedArgument)
{
    auto argument = ConvertTo<TReadStatesArg>(serializedArgument);

    const auto flowView = Controller_->GetFlowViewKeeper()->GetFlowView();
    auto plan = BuildStateAccessPlan(argument, flowView, ColumnEvaluatorCache_, Logger);

    // Each section honours ``limit`` independently; see read-states design.
    std::vector<NTables::IKeyStates::TTableKey> keyStateKeys;
    std::vector<NTables::IPartitionStates::TTableKey> partitionStateKeys;
    auto collect = [] (auto& dst) {
        return [&dst] (auto chunk) {
            for (auto& key : chunk) {
                dst.push_back(std::move(key));
            }
        };
    };

    ForEachMatchingKey(KeyStates_, plan.KeyFilters, argument.Limit, argument.Limit, collect(keyStateKeys));
    ForEachMatchingKey(PartitionStates_, plan.PartitionFilters, argument.Limit, argument.Limit, collect(partitionStateKeys));

    auto keyValues = WaitFor(KeyStates_->Lookup(
        THashSet<NTables::IKeyStates::TTableKey>(keyStateKeys.begin(), keyStateKeys.end())))
        .ValueOrThrow();
    auto partitionValues = WaitFor(PartitionStates_->Lookup(
        THashSet<NTables::IPartitionStates::TTableKey>(partitionStateKeys.begin(), partitionStateKeys.end())))
        .ValueOrThrow();

    std::map<std::pair<TComputationId, TKey>, THashMap<TStateName, TYsonString>> keyGrouped;
    for (const auto& tableKey : keyStateKeys) {
        if (auto value = FlattenState(GetOrDefault(keyValues, tableKey, {}))) {
            keyGrouped[{tableKey.ComputationId, tableKey.Key}].emplace(tableKey.Name, std::move(value));
        }
    }
    // partition_states has no computation_id column; recover it from the layout so the
    // output is uniformly typed with key_states / external_key_states.
    std::map<TPartitionId, std::pair<std::optional<TComputationId>, THashMap<TStateName, TYsonString>>> partitionGrouped;
    const auto& layout = flowView->State->ExecutionSpec->Layout;
    for (const auto& tableKey : partitionStateKeys) {
        if (auto value = FlattenState(GetOrDefault(partitionValues, tableKey, {}))) {
            auto& entry = partitionGrouped[tableKey.PartitionId];
            if (!entry.first) {
                if (auto it = layout->Partitions.find(tableKey.PartitionId); it != layout->Partitions.end()) {
                    entry.first = it->second->ComputationId;
                }
            }
            entry.second.emplace(tableKey.Name, std::move(value));
        }
    }

    TReadStatesResponse response;
    response.KeyStates.reserve(keyGrouped.size());
    for (auto& [identity, states] : keyGrouped) {
        TKeyStateRow row;
        row.ComputationId = identity.first;
        row.Key = identity.second;
        row.States = std::move(states);
        response.KeyStates.push_back(std::move(row));
    }
    response.PartitionStates.reserve(partitionGrouped.size());
    for (auto& [partitionId, entry] : partitionGrouped) {
        TPartitionStateRow row;
        row.ComputationId = entry.first;
        row.PartitionId = partitionId;
        row.States = std::move(entry.second);
        response.PartitionStates.push_back(std::move(row));
    }

    const bool wantExternal = argument.Target == EFlowStateTarget::All || argument.Target == EFlowStateTarget::ExternalKeyState;
    if (wantExternal) {
        TComputationId resolvedComputationId = argument.ComputationId
            ? *argument.ComputationId
            : GetPartitionOrThrow(flowView, *argument.PartitionId)->ComputationId;
        const auto& computationSpec = GetOrCrash(
            flowView->CurrentSpec->GetValue()->Computations,
            resolvedComputationId);
        // Skip the (heavy) bundle setup when the computation has no externals at all.
        if (!computationSpec->ExternalStateManagers.empty() || !computationSpec->ExternalStateJoiners.empty()) {
            try {
                auto converterCache = CreatePayloadConverterCache(ColumnEvaluatorCache_);
                auto bundle = BuildControllerExternalStateBundle(
                    flowView,
                    resolvedComputationId,
                    YTConnector_->GetClientsCache(),
                    YTConnector_->GetPipelinePath(),
                    Authenticator_,
                    RootStatusProfiler_,
                    ControllerProfiler().WithPrefix("/flow_executor"),
                    converterCache,
                    Logger,
                    Controller_);
                auto externalFilters = BuildExternalStateFilters(
                    argument,
                    bundle,
                    flowView,
                    ColumnEvaluatorCache_,
                    converterCache,
                    Logger);
                auto externalResult = ReadExternalStates(
                    resolvedComputationId,
                    bundle,
                    externalFilters,
                    argument.Limit,
                    Logger);
                response.ExternalKeyStates = std::move(externalResult.ManagerRows);
                response.JoinedExternalKeyStates = std::move(externalResult.JoinerRows);
                for (auto& err : externalResult.Errors) {
                    response.Errors.push_back(std::move(err));
                }
            } catch (const std::exception& ex) {
                response.Errors.push_back(Format("External state read failed: %v", TError(ex)));
            }
        }
    }
    return ConvertToYsonString(response, EYsonFormat::Pretty);
}

TYsonString TLiveFlowExecutorRuntime::ActOnFailedMessage(const TYsonString& serializedArgument, bool repair)
{
    auto argument = ConvertTo<NTables::TFailedMessageActionArg>(serializedArgument);
    TComputationStreamSpecStoragePtr streamSpecs;
    TComputationSpecPtr computationSpec;
    if (repair) {
        auto flowView = Controller_->GetFlowViewKeeper()->GetFlowView();

        THROW_ERROR_EXCEPTION_UNLESS(flowView->IsSynced(), "FlowView is not synced");

        auto computationIt = flowView->CurrentSpec->GetValue()->Computations.find(argument.ComputationId);

        // clang-format off
        THROW_ERROR_EXCEPTION_UNLESS(computationIt != flowView->CurrentSpec->GetValue()->Computations.end(), "Unknown computation %Qv",
            argument.ComputationId);
        // clang-format on

        computationSpec = computationIt->second;
        auto storage = New<TStreamSpecStorage>(
            flowView->State->ExecutionSpec->StreamSpecStorageState,
            CreatePayloadConverterCache(ColumnEvaluatorCache_));
        streamSpecs = storage->GetComputationStreamSpecStorage(argument.ComputationId);
    }

    const auto retryCount = Config_->SetSpecRetryCount;
    const auto retryPeriod = Config_->SetSpecRetryPeriod;
    for (int attempt = 0;; ++attempt) {
        try {
            auto transaction = WaitFor(YTConnector_->StartTransaction(NTransactionClient::ETransactionType::Tablet))
                .ValueOrThrow();
            auto resolvedArgument = NTables::ResolveFailedMessageActionArg(
                transaction,
                YTConnector_->GetPipelinePath().GetPath(),
                argument);
            if (repair) {
                const auto isSource = computationSpec->SourceStreams.contains(*resolvedArgument.StreamId);

                THROW_ERROR_EXCEPTION_IF(isSource, "Repair of source messages is not supported yet");

                // clang-format off
                THROW_ERROR_EXCEPTION_UNLESS(computationSpec->InputStreamIds.contains(*resolvedArgument.StreamId), "Stream %Qv is not an input of computation %Qv",
                    *resolvedArgument.StreamId,
                    argument.ComputationId);
                // clang-format on
            }
            auto status = NTables::ApplyFailedMessageAction(
                transaction,
                YTConnector_->GetPipelinePath().GetPath(),
                resolvedArgument,
                repair,
                streamSpecs);
            WaitFor(transaction->Commit())
                .ThrowOnError();

            YT_TLOG_INFO("Failed message action committed")
                .With("Action", repair ? "Repair" : "Discard")
                .With("ComputationId", resolvedArgument.ComputationId)
                .With("StreamId", *resolvedArgument.StreamId)
                .With("Key", *resolvedArgument.Key)
                .WithFormat("MessageId", "%Qv", resolvedArgument.MessageId)
                .With("Status", status);

            // clang-format off
            return BuildYsonStringFluently()
                .BeginMap()
                    .Item("replay_status").Value(status)
                .EndMap();
            // clang-format on
        } catch (const TErrorException& exception) {
            if (attempt + 1 >= retryCount ||
                !exception.Error().FindMatching(NTabletClient::EErrorCode::TransactionLockConflict))
            {
                throw;
            }
            TDelayedExecutor::WaitForDuration(GetSpecUpdateRetryDelay(retryPeriod, attempt));
        }
    }
}

TYsonString TLiveFlowExecutorRuntime::DeleteStates(const TYsonString& serializedArgument)
{
    auto argument = ConvertTo<TDeleteStatesArg>(serializedArgument);

    auto keeper = Controller_->GetFlowViewKeeper();
    CheckPipelineSafeForStateMutation(keeper, argument.Force, "delete states");

    const auto flowView = keeper->GetFlowView();
    auto plan = BuildStateAccessPlan(argument, flowView, ColumnEvaluatorCache_, Logger);

    auto client = YTConnector_->GetClient();
    auto erase = [&] (const auto& table, auto& chunk) {
        if (argument.Commit) {
            auto transaction = WaitFor(client->StartTransaction(NTransactionClient::ETransactionType::Tablet))
                .ValueOrThrow();
            table->Erase(transaction, chunk);
            WaitFor(transaction->Commit()).ThrowOnError();
        }
    };

    TDeleteStatesResponse response;
    response.Committed = argument.Commit;

    ForEachMatchingKey(KeyStates_, plan.KeyFilters, StateAccessBatchSize, std::nullopt, [&] (auto chunk) {
        for (const auto& tableKey : chunk) {
            response.MatchedStates.KeyStates.Total += 1;
            response.MatchedStates.KeyStates.Details[tableKey.ComputationId][tableKey.Name] += 1;
        }
        erase(KeyStates_, chunk);
    });

    // partition_states has no computation_id column; resolve via layout.
    const auto& layout = flowView->State->ExecutionSpec->Layout;
    ForEachMatchingKey(PartitionStates_, plan.PartitionFilters, StateAccessBatchSize, std::nullopt, [&] (auto chunk) {
        for (const auto& tableKey : chunk) {
            TComputationId computationId;
            if (auto it = layout->Partitions.find(tableKey.PartitionId); it != layout->Partitions.end()) {
                computationId = it->second->ComputationId;
            }
            response.MatchedStates.PartitionStates.Total += 1;
            response.MatchedStates.PartitionStates.Details[computationId][tableKey.Name] += 1;
        }
        erase(PartitionStates_, chunk);
    });

    const bool wantExternal = argument.Target == EFlowStateTarget::All || argument.Target == EFlowStateTarget::ExternalKeyState;
    if (wantExternal) {
        TComputationId resolvedComputationId = argument.ComputationId
            ? *argument.ComputationId
            : GetPartitionOrThrow(flowView, *argument.PartitionId)->ComputationId;
        const auto& computationSpec = GetOrCrash(
            flowView->CurrentSpec->GetValue()->Computations,
            resolvedComputationId);
        // Delete touches only managers; if there are none, skip bundle setup.
        if (!computationSpec->ExternalStateManagers.empty()) {
            try {
                auto converterCache = CreatePayloadConverterCache(ColumnEvaluatorCache_);
                auto bundle = BuildControllerExternalStateBundle(
                    flowView,
                    resolvedComputationId,
                    YTConnector_->GetClientsCache(),
                    YTConnector_->GetPipelinePath(),
                    Authenticator_,
                    RootStatusProfiler_,
                    ControllerProfiler().WithPrefix("/flow_executor"),
                    converterCache,
                    Logger,
                    Controller_);
                auto externalFilters = BuildExternalStateFilters(
                    argument,
                    bundle,
                    flowView,
                    ColumnEvaluatorCache_,
                    converterCache,
                    Logger);
                auto externalResult = DeleteExternalStates(
                    resolvedComputationId,
                    bundle,
                    externalFilters,
                    client,
                    argument.Commit,
                    Logger);
                response.MatchedStates.ExternalKeyStates = std::move(externalResult.Matched);
                for (auto& err : externalResult.Errors) {
                    response.Errors.push_back(std::move(err));
                }
            } catch (const std::exception& ex) {
                response.Errors.push_back(Format("External state delete failed: %v", TError(ex)));
            }
        }
    }

    return ConvertToYsonString(response, EYsonFormat::Pretty);
}

////////////////////////////////////////////////////////////////////////////////

namespace {

TLoadThroughputThrottlerPtr CreateTablesThrottler(
    const TLoadThroughputThrottlerSpecPtr& spec,
    const TLogger& logger)
{
    auto throttler = New<TLoadThroughputThrottler>(
        "flow_executor/tables",
        logger,
        ControllerProfiler().WithPrefix("/flow_executor/tables_throttler"));
    throttler->Reconfigure(spec);
    return throttler;
}

NTables::TContextPtr CreateTablesContext(
    const IYTConnectorPtr& ytConnector,
    const TLoadThroughputThrottlerPtr& throttler,
    const TLogger& logger)
{
    auto context = New<NTables::TContext>();
    context->Client = ytConnector->GetClient();
    context->PipelinePath = ytConnector->GetPipelinePath();
    context->LoadThroughputThrottler = throttler;
    context->Logger = logger;
    context->Profiler = ControllerProfiler().WithPrefix("/flow_executor/tables");
    return context;
}

} // namespace

TLiveFlowExecutorRuntime::TLiveFlowExecutorRuntime(
    IControllerPtr controller,
    IPersistedStateManagerPtr persistedStateManager,
    IYTConnectorPtr ytConnector,
    TControllerServiceConfigPtr config,
    NYTree::IMapNodePtr orchidRoot,
    IStatusProfilerPtr rootStatusProfiler,
    IInvokerPtr poolInvoker,
    NHttp::IClientPtr httpClient,
    NRpc::IChannelFactoryPtr channelFactory,
    IPipelineAuthenticatorPtr authenticator)
    : Logger(ControllerLogger())
    , Controller_(std::move(controller))
    , PersistedStateManager_(std::move(persistedStateManager))
    , YTConnector_(std::move(ytConnector))
    , Config_(std::move(config))
    , OrchidRoot_(std::move(orchidRoot))
    , RootStatusProfiler_(std::move(rootStatusProfiler))
    , HttpClient_(std::move(httpClient))
    , ChannelFactory_(std::move(channelFactory))
    , WorkerChannelFactory_(authenticator ? authenticator->CreateSelfCredentialsInjectingChannelFactory(ChannelFactory_) : ChannelFactory_)
    , Authenticator_(authenticator)
    , TablesThrottler_(CreateTablesThrottler(Config_->TablesThrottler, Logger))
    , KeyStates_(New<NTables::TKeyStates>(
        CreateTablesContext(YTConnector_, TablesThrottler_, Logger),
        New<TDynamicTableRequestSpec>()))
    , PartitionStates_(New<NTables::TPartitionStates>(
        CreateTablesContext(YTConnector_, TablesThrottler_, Logger),
        New<TDynamicTableRequestSpec>()))
    , ColumnEvaluatorCache_(NQueryClient::CreateColumnEvaluatorCache(
        New<NQueryClient::TColumnEvaluatorCacheConfig>()))
    , PoolInvoker_(std::move(poolInvoker))
{ }

TYsonString TLiveFlowExecutorRuntime::RunCommand(
    const std::string& command,
    const TYsonString& argument,
    const std::string& user,
    const TCommandHandler& handler)
{
    TCodicilGuard codicilGuard([&] (TCodicilFormatter* formatter) {
        formatter->AppendString("User: ");
        formatter->AppendString(user);
        formatter->AppendString(", FlowExecuteCommand: ");
        formatter->AppendString(command);
        // May be truncated because codicil length limitation.
        formatter->AppendString(", FlowExecuteArgument: ");
        formatter->AppendString(ConvertToYsonString(ConvertTo<INodePtr>(argument), EYsonFormat::Text).ToString());
    });

    auto commandErrorCodicilGuard = TErrorCodicils::MakeGuard("command", [&] {
        return command;
    });

    YT_TLOG_DEBUG("Got flow-execute request")
        .With("Command", command)
        .With("User", user);

    Controller_->EnsureIsLeader();

    // These commands let an operator view and repair the pipeline specs while the FlowView cannot be
    // recovered; get-command-required-permission precedes every flow-execute request of the native client.
    static const THashSet<std::string> CommandsAllowedWithoutFlowView = {
        "list",
        "get-supported-features",
        "get-command-required-permission",
        "get-pipeline-spec",
        "get-pipeline-dynamic-spec",
        "get-pipeline-dynamic-spec-patches",
        "get-pipeline-state",
        "set-pipeline-specs",
        "set-flow-core-target",
        "set-target-pipeline-state",
    };

    // Hold an extra ref so ~TFlowView never runs on the RPC reply fiber.
    auto keeper = Controller_->GetFlowViewKeeper();
    auto isAllowedWithoutFlowView = [&] {
        // A status-only description reports the controller errors, including why the FlowView is missing.
        return CommandsAllowedWithoutFlowView.contains(command) ||
            (command == "describe-pipeline" && ConvertTo<TDescribePipelineArg>(argument).StatusOnly);
    };
    auto flowView = keeper->TryGetFlowView();
    if (!flowView && !isAllowedWithoutFlowView()) {
        flowView = keeper->GetFlowView();
    }

    auto destroyGuard = Finally([this, &flowView] {
        if (flowView) {
            PoolInvoker_->Invoke(BIND([fv = std::move(flowView)] () mutable {
                fv.Reset();
            }));
        }
    });

    return handler();
}

void TLiveFlowExecutorRuntime::AuthorizeCommand(EPermission permission, const std::string& user)
{
    auto pipelinePath = YTConnector_->GetPipelinePath().GetPath();

    auto response = WaitFor(YTConnector_->GetClient()->CheckPermission(user, pipelinePath, permission))
        .ValueOrThrow();
    response.ToError(user, permission)
        .ThrowOnError("No %Qlv permission for pipeline %v", permission, pipelinePath);
}

////////////////////////////////////////////////////////////////////////////////

} // anonymous namespace

////////////////////////////////////////////////////////////////////////////////

IFlowExecutorPtr CreateFlowExecutor(IFlowExecutorRuntimePtr runtime)
{
    return New<TFlowExecutor>(std::move(runtime));
}

////////////////////////////////////////////////////////////////////////////////

IFlowExecutorPtr CreateFlowExecutor(
    IControllerPtr controller,
    IPersistedStateManagerPtr persistedStateManager,
    IYTConnectorPtr ytConnector,
    TControllerServiceConfigPtr config,
    NYTree::IMapNodePtr orchidRoot,
    IStatusProfilerPtr rootStatusProfiler,
    IInvokerPtr poolInvoker,
    NHttp::IClientPtr httpClient,
    NRpc::IChannelFactoryPtr channelFactory,
    IPipelineAuthenticatorPtr authenticator)
{
    return CreateFlowExecutor(New<TLiveFlowExecutorRuntime>(
        std::move(controller),
        std::move(persistedStateManager),
        std::move(ytConnector),
        std::move(config),
        std::move(orchidRoot),
        std::move(rootStatusProfiler),
        std::move(poolInvoker),
        std::move(httpClient),
        std::move(channelFactory),
        std::move(authenticator)));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
