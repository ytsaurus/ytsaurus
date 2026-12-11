#include "client_impl.h"

#include "config.h"

#include <yt/yt/ytlib/node_tracker_client/channel.h>
#include <yt/yt/ytlib/security_client/permission_cache.h>

#include <yt/yt/flow/library/cpp/client/authentication.h>
#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/flow/library/cpp/native_client/public.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/signature/generator.h>
#include <yt/yt/client/signature/signature.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>

#include <yt/yt_proto/yt/client/misc/proto/signature.pb.h>

#include <yt/yt/core/rpc/channel_detail.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/ypath_resolver.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt_proto/yt/core/rpc/proto/rpc.pb.h>

namespace NYT::NApi::NNative {

using namespace NConcurrency;
using namespace NObjectClient;
using namespace NRpc;
using namespace NSignature;
using namespace NTableClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;
using namespace NFlow;
using namespace NFlow::NController;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

//! Signs each request with the cluster key so the Flow Controller can verify it was
//! forwarded by an authorized RPC proxy and is addressed to this exact pipeline and
//! controller. Guards against source spoofing / direct endpoint access (SSRF).
//! See yt/yt/flow/library/cpp/client/authentication.md for the signing scheme and threat model.
class TFlowSignatureInjectingChannel
    : public TChannelWrapper
{
public:
    TFlowSignatureInjectingChannel(
        IChannelPtr underlying,
        ISignatureGeneratorPtr generator,
        TObjectId pipelineObjectId,
        std::string controllerAddress)
        : TChannelWrapper(std::move(underlying))
        , Generator_(std::move(generator))
        , SerializedControllerRequestMetadata_(BuildSerializedControllerRequestMetadata(pipelineObjectId, controllerAddress))
    { }

    IClientRequestControlPtr Send(
        IClientRequestPtr request,
        IClientResponseHandlerPtr responseHandler,
        const TSendOptions& options) override
    {
        auto signature = Generator_->Sign(SerializedControllerRequestMetadata_);

        NSignature::NProto::TSignature protoSignature;
        ToProto(&protoSignature, *signature);

        auto* ext = request->Header().MutableExtension(
            NRpc::NProto::TCustomMetadataExt::custom_metadata_ext);
        auto& entries = *ext->mutable_entries();
        entries[ControllerRequestMetadataSignatureKey] = protoSignature.SerializeAsString();

        return TChannelWrapper::Send(
            std::move(request),
            std::move(responseHandler),
            options);
    }

private:
    const ISignatureGeneratorPtr Generator_;
    const std::string SerializedControllerRequestMetadata_;

    static std::string BuildSerializedControllerRequestMetadata(
        TObjectId pipelineObjectId,
        std::string controllerAddress)
    {
        auto metadata = New<TControllerRequestMetadata>();
        metadata->Method = std::string(ControllerRequestMetadataMethod);
        metadata->PipelineObjectId = pipelineObjectId;
        metadata->ControllerAddress = std::move(controllerAddress);
        return ToString(ConvertToYsonString(metadata, EYsonFormat::Binary));
    }
};

////////////////////////////////////////////////////////////////////////////////

template <class TOptions>
TFlowExecuteOptions MakeFlowExecuteOptions(const TOptions& options)
{
    TFlowExecuteOptions executeOptions;
    static_cast<TTimeoutOptions&>(executeOptions) = static_cast<const TTimeoutOptions&>(options);
    return executeOptions;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TClient::TPipelineLeaderDescriptor TClient::DiscoverPipelineControllerLeader(const TYPath& pipelinePath)
{
    YT_TLOG_DEBUG("Started discovering pipeline controller leader")
        .With("PipelinePath", pipelinePath);

    TGetNodeOptions options{
        .Attributes = TAttributeFilter(
            {
                PipelineFormatVersionAttribute,
                LeaderControllerAddressAttribute,
                IdAttribute,
            }),
    };
    auto nodeFuture = GetNode(pipelinePath, options);

    auto key = MakeUnversionedOwningRow(LeaderControllerKey);
    auto nameTable = TNameTable::FromKeyColumns({"key", "value"});
    TLookupRowsOptions lookupOptions;
    lookupOptions.ColumnFilter = TColumnFilter({nameTable->GetIdOrThrow("value")});
    auto flowControlPath = YPathJoin(pipelinePath, FlowControlTableName);
    auto lookupFuture = LookupRows(
        flowControlPath,
        std::move(nameTable),
        MakeSharedRange(std::vector<TLegacyKey>{key}, key),
        lookupOptions);

    auto str = WaitFor(nodeFuture)
        .ValueOrThrow();

    auto node = ConvertToNode(str);
    const auto& attributes = node->Attributes();

    if (!attributes.Contains(PipelineFormatVersionAttribute)) {
        THROW_ERROR_EXCEPTION(
            "%v is not a valid pipeline; missing attribute %Qv",
            pipelinePath,
            PipelineFormatVersionAttribute);
    }

    if (auto version = attributes.Get<int>(PipelineFormatVersionAttribute);
        version != CurrentPipelineFormatVersion)
    {
        THROW_ERROR_EXCEPTION(
            "Invalid pipeline format version: expected %v, got %v",
            CurrentPipelineFormatVersion,
            version);
    }

    auto pipelineObjectId = attributes.Get<TObjectId>(IdAttribute);
    std::optional<std::string> certificatePem;

    std::string address;
    auto lookupResultOrError = WaitFor(lookupFuture);
    if (lookupResultOrError.IsOK() && !lookupResultOrError.Value().Rowset->GetRows().Empty()) {
        auto [leaderInfo] = FromUnversionedRow<TYsonString>(lookupResultOrError.Value().Rowset->GetRows()[0]);
        if (leaderInfo) {
            address = TryGetString(leaderInfo.AsStringBuf(), Format("/%v", LeaderControllerRpcAddressField)).value_or("");
            if (!address.empty()) {
                certificatePem = TryGetString(leaderInfo.AsStringBuf(), Format("/%v", LeaderControllerCertificatePemField));
            }
        }
    }

    if (address.empty()) {
        if (lookupResultOrError.IsOK()) {
            YT_TLOG_DEBUG("Leader controller is not found in flow control table; falling back to pipeline attribute")
                .With("PipelinePath", pipelinePath);
        } else {
            YT_TLOG_DEBUG("Error looking up leader controller in flow control table; falling back to pipeline attribute")
                .With("PipelinePath", pipelinePath)
                .With(lookupResultOrError);
        }
        address = attributes.Get<std::string>(LeaderControllerAddressAttribute, "");
    }

    if (address.empty()) {
        THROW_ERROR_EXCEPTION(
            "Cannot discover pipeline controller because neither table %v nor attribute %Qv contains the leader address. "
            "Probably pipeline controller has never been successfully started or has been unable to publish itself",
            flowControlPath,
            LeaderControllerAddressAttribute)
            .WithIf(!lookupResultOrError.IsOK(), lookupResultOrError);
    }

    YT_TLOG_DEBUG("Finished discovering pipeline controller leader")
        .With("PipelinePath", pipelinePath)
        .With("Address", address)
        .With("PipelineObjectId", pipelineObjectId);

    return TPipelineLeaderDescriptor{
        .Address = std::move(address),
        .PipelineObjectId = pipelineObjectId,
        .CertificatePem = std::move(certificatePem),
    };
}

TControllerServiceProxy TClient::CreatePipelineControllerLeaderProxy(const TPipelineLeaderDescriptor& descriptor)
{
    const auto& config = Connection_->GetConfig();

    // Cannot use ChannelFactory_ here because it injects internal TVM ticket.
    auto rawChannel = Connection_->GetFlowControllerChannel(
        descriptor.Address,
        descriptor.CertificatePem);

    auto channel = config->FlowProxySignatureEnabled
        ? New<TFlowSignatureInjectingChannel>(
            std::move(rawChannel),
            Connection_->GetSignatureGenerator(),
            descriptor.PipelineObjectId,
            descriptor.Address)
        : std::move(rawChannel);
    TControllerServiceProxy proxy(std::move(channel));
    proxy.SetDefaultTimeout(Connection_->GetConfig()->FlowPipelineControllerRpcTimeout);
    return proxy;
}

void TClient::ValidatePipelinePermission(const NYPath::TYPath& pipelinePath, NYTree::EPermission permission)
{
    NSecurityClient::TPermissionKey permissionKey{
        .Path = pipelinePath,
        .User = Options_.GetAuthenticatedUser(),
        .Permission = permission,
    };
    WaitFor(Connection_->GetPermissionCache()->Get(permissionKey))
        .ThrowOnError("No %v permission for pipeline %Qv", permission, pipelinePath);
}

////////////////////////////////////////////////////////////////////////////////

TGetPipelineSpecResult TClient::DoGetPipelineSpec(
    const NYPath::TYPath& pipelinePath,
    const TGetPipelineSpecOptions& options)
{
    auto executeArgument = BuildYsonStringFluently()
        .BeginMap()
        .EndMap();
    auto executeResult = DoFlowExecute(pipelinePath, "get-pipeline-spec", executeArgument, MakeFlowExecuteOptions(options));
    auto executeResultNode = ConvertTo<IMapNodePtr>(executeResult.Result);
    return {
        .Version = executeResultNode->GetChildValueOrThrow<TVersion>("version"),
        .Spec = ConvertToYsonString(executeResultNode->GetChildOrThrow("spec")),
    };
}

TSetPipelineSpecResult TClient::DoSetPipelineSpec(
    const NYPath::TYPath& pipelinePath,
    const NYson::TYsonString& spec,
    const TSetPipelineSpecOptions& options)
{
    auto executeArgument = BuildYsonStringFluently()
        .BeginMap()
            .Item("spec").Value(spec)
            .Item("expected_version").Value(options.ExpectedVersion)
            .Item("force").Value(options.Force)
        .EndMap();
    auto executeResult = DoFlowExecute(pipelinePath, "set-pipeline-spec", executeArgument, MakeFlowExecuteOptions(options));
    return {
        .Version = ConvertTo<IMapNodePtr>(executeResult.Result)->GetChildValueOrThrow<TVersion>("version"),
    };
}

TGetPipelineDynamicSpecResult TClient::DoGetPipelineDynamicSpec(
    const NYPath::TYPath& pipelinePath,
    const TGetPipelineDynamicSpecOptions& options)
{
    auto executeArgument = BuildYsonStringFluently()
        .BeginMap()
        .EndMap();
    auto executeResult = DoFlowExecute(pipelinePath, "get-pipeline-dynamic-spec", executeArgument, MakeFlowExecuteOptions(options));
    auto executeResultNode = ConvertTo<IMapNodePtr>(executeResult.Result);
    return {
        .Version = executeResultNode->GetChildValueOrThrow<TVersion>("version"),
        .Spec = ConvertToYsonString(executeResultNode->GetChildOrThrow("spec")),
    };
}

TSetPipelineDynamicSpecResult TClient::DoSetPipelineDynamicSpec(
    const NYPath::TYPath& pipelinePath,
    const NYson::TYsonString& spec,
    const TSetPipelineDynamicSpecOptions& options)
{
    auto executeArgument = BuildYsonStringFluently()
        .BeginMap()
            .Item("spec").Value(spec)
            .Item("expected_version").Value(options.ExpectedVersion)
        .EndMap();
    auto executeResult = DoFlowExecute(pipelinePath, "set-pipeline-dynamic-spec", executeArgument, MakeFlowExecuteOptions(options));
    return {
        .Version = ConvertTo<IMapNodePtr>(executeResult.Result)->GetChildValueOrThrow<TVersion>("version"),
    };
}

void TClient::DoStartPipeline(
    const TYPath& pipelinePath,
    const TStartPipelineOptions& options)
{
    auto executeArgument = BuildYsonStringFluently()
        .BeginMap()
            .Item("target_pipeline_state").Value(EPipelineState::Completed)
        .EndMap();
    DoFlowExecute(pipelinePath, "set-target-pipeline-state", executeArgument, MakeFlowExecuteOptions(options));
}

void TClient::DoStopPipeline(
    const TYPath& pipelinePath,
    const TStopPipelineOptions& options)
{
    auto executeArgument = BuildYsonStringFluently()
        .BeginMap()
            .Item("target_pipeline_state").Value(EPipelineState::Stopped)
        .EndMap();
    DoFlowExecute(pipelinePath, "set-target-pipeline-state", executeArgument, MakeFlowExecuteOptions(options));
}

void TClient::DoPausePipeline(
    const TYPath& pipelinePath,
    const TPausePipelineOptions& options)
{
    auto executeArgument = BuildYsonStringFluently()
        .BeginMap()
            .Item("target_pipeline_state").Value(EPipelineState::Paused)
        .EndMap();
    DoFlowExecute(pipelinePath, "set-target-pipeline-state", executeArgument, MakeFlowExecuteOptions(options));
}

TPipelineState TClient::DoGetPipelineState(
    const TYPath& pipelinePath,
    const TGetPipelineStateOptions& options)
{
    auto executeArgument = BuildYsonStringFluently()
        .BeginMap()
        .EndMap();
    auto executeResult = DoFlowExecute(pipelinePath, "get-pipeline-state", executeArgument, MakeFlowExecuteOptions(options));
    return {
        .State = ConvertTo<IMapNodePtr>(executeResult.Result)->GetChildValueOrThrow<EPipelineState>("pipeline_state"),
    };
}

TGetFlowViewResult TClient::DoGetFlowView(
    const TYPath& pipelinePath,
    const TYPath& viewPath,
    const TGetFlowViewOptions& options)
{
    auto executeArgument = BuildYsonStringFluently()
        .BeginMap()
            .Item("path").Value(viewPath)
            .Item("cache").Value(options.Cache)
        .EndMap();
    auto executeResult = DoFlowExecute(pipelinePath, "get-flow-view", executeArgument, MakeFlowExecuteOptions(options));
    return {
        .FlowViewPart = executeResult.Result,
    };
}

TFlowExecuteResult TClient::DoFlowExecute(
    const NYPath::TYPath& pipelinePath,
    const std::string& command,
    const NYson::TYsonString& argument,
    const TFlowExecuteOptions& options)
{
    ValidatePipelinePermission(pipelinePath, EPermission::Read);
    auto descriptor = DiscoverPipelineControllerLeader(pipelinePath);
    auto proxy = CreatePipelineControllerLeaderProxy(descriptor);

    auto executeRequest = [&](auto& req) {
        auto rspOrError = WaitFor(req->Invoke());
        if (rspOrError.GetCode() == NRpc::EErrorCode::TransportError) {
            THROW_ERROR_EXCEPTION("Cannot connect to pipeline controller leader. "
                "Probably controller is stopped or it is failing")
                .With("flow_execute_command", req->command())
                .With("pipeline_path", pipelinePath)
                .With("pipeline_controller_leader_address", descriptor.Address)
                .With(rspOrError);
        }
        return rspOrError.ValueOrThrow();
    };

    // Get and check command-specific permission.
    {
        // Required permission can be cached per pipeline.
        // But this request type is rare and lighweight, so there is no need to cache it so far.
        auto req = proxy.FlowExecute();
        if (options.Timeout) {
            req->SetTimeout(options.Timeout);
        }
        req->set_command("get-command-required-permission");
        TYsonString argument = BuildYsonStringFluently()
            .BeginMap()
                .Item("command").Value(command)
            .EndMap();
        req->set_argument(ToProto(argument));
        auto rsp = executeRequest(req);
        auto requiredPermission = ConvertTo<IMapNodePtr>(TYsonString(rsp->result()))
            ->GetChildValueOrThrow<EPermission>("permission");
        if (requiredPermission != EPermission::Read) {
            ValidatePipelinePermission(pipelinePath, requiredPermission);
        }
    }

    auto req = proxy.FlowExecute();
    if (options.Timeout) {
        req->SetTimeout(options.Timeout);
    }
    req->set_command(command);
    if (argument) {
        req->set_argument(ToProto(argument));
    }
    req->set_user(Options_.GetAuthenticatedUser());
    auto rsp = executeRequest(req);
    return {
        .Result = rsp->has_result() ? TYsonString(rsp->result()) : TYsonString{},
    };
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NNative
