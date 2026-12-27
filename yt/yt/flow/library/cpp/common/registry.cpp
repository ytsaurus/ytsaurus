#include "registry.h"

#include "computation.h"
#include "computation_controller.h"
#include "file_provider.h"
#include "process_function.h"
#include "process_function_graph.h"
#include "resource.h"
#include "resource_controller.h"
#include "sink.h"
#include "sink_controller.h"
#include "source.h"
#include "source_controller.h"
#include "spec.h"
#include "yson_message.h"

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/misc/error.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/traverse.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <library/cpp/string_utils/levenshtein_diff/levenshtein_diff.h>

#include <util/charset/wide.h>

#include <set>

namespace NYT::NFlow {

using namespace NLogging;
using namespace NYPath;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

// The companion receives the original resource parameters and interprets them at initialization.
constexpr TStringBuf CompanionResourceClassName = "NYT::NFlow::NCompanion::TCompanionResource";

} // namespace

////////////////////////////////////////////////////////////////////////////////

TRegistry::TRegistry()
    : Logger(TLogger("FlowRegistry"))
{ }

TRegistry* TRegistry::Get()
{
    return Singleton<TRegistry>();
}

IComputationPtr TRegistry::CreateComputation(
    const TComputationContextPtr& context,
    const TDynamicComputationContextPtr& dynamicContext)
{
    return GetComputationDescriptor(context->ComputationSpec->ComputationClassName).Factory(context, dynamicContext);
}

IComputationControllerPtr TRegistry::CreateComputationController(
    const TComputationControllerContextPtr& context,
    const TDynamicComputationControllerContextPtr& dynamicContext)
{
    return GetComputationDescriptor(context->ComputationSpec->ComputationClassName).ControllerFactory(context, dynamicContext);
}

NYTree::TYsonStructPtr TRegistry::ParseComputationParameters(const TComputationSpecPtr& spec)
{
    auto parameters = GetComputationDescriptor(spec->ComputationClassName).ParametersFactory();
    parameters->Load(spec->Parameters);
    return parameters;
}

NYTree::TYsonStructPtr TRegistry::ParseDynamicComputationParameters(
    const TComputationSpecPtr& spec,
    const TDynamicComputationSpecPtr& dynamicSpec)
{
    auto dynamicParameters = GetComputationDescriptor(spec->ComputationClassName).DynamicParametersFactory();
    dynamicParameters->Load(dynamicSpec->Parameters);
    return dynamicParameters;
}

NYTree::TYsonStructPtr TRegistry::ParseDynamicComputationPartitionSpec(
    const TComputationSpecPtr& spec,
    const NYTree::IMapNodePtr& dynamicPartitionSpec)
{
    auto parsedDynamicPartitionSpec = GetComputationDescriptor(spec->ComputationClassName).DynamicPartitionSpecFactory();
    parsedDynamicPartitionSpec->Load(dynamicPartitionSpec);
    return parsedDynamicPartitionSpec;
}

ISourcePtr TRegistry::CreateSource(
    const TSourceContextPtr& context,
    const TDynamicSourceContextPtr& dynamicContext)
{
    return GetSourceDescriptor(context->SourceSpec->SourceClassName).Factory(context, dynamicContext);
}

ISourceControllerPtr TRegistry::CreateSourceController(
    const TSourceControllerContextPtr& context,
    const TDynamicSourceControllerContextPtr& dynamicContext)
{
    return GetSourceDescriptor(context->SourceSpec->SourceClassName).ControllerFactory(context, dynamicContext);
}

NYTree::TYsonStructPtr TRegistry::ParseSourceParameters(const TSourceSpecPtr& spec)
{
    auto parameters = GetSourceDescriptor(spec->SourceClassName).ParametersFactory();
    parameters->Load(spec->Parameters);
    return parameters;
}

NYTree::TYsonStructPtr TRegistry::ParseDynamicSourceParameters(
    const TSourceSpecPtr& spec,
    const TDynamicSourceSpecPtr& dynamicSpec)
{
    auto dynamicParameters = GetSourceDescriptor(spec->SourceClassName).DynamicParametersFactory();
    dynamicParameters->Load(dynamicSpec->Parameters);
    return dynamicParameters;
}

NYTree::TYsonStructPtr TRegistry::ParseDynamicSourcePartitionSpec(
    const TSourceSpecPtr& spec,
    const NYTree::IMapNodePtr& dynamicPartitionSpec)
{
    auto parsedDynamicPartitionSpec = GetSourceDescriptor(spec->SourceClassName).DynamicPartitionSpecFactory();
    parsedDynamicPartitionSpec->Load(dynamicPartitionSpec);
    return parsedDynamicPartitionSpec;
}

ISinkPtr TRegistry::CreateSink(
    const TSinkContextPtr& context,
    const TDynamicSinkContextPtr& dynamicContext)
{
    return GetSinkDescriptor(context->SinkSpec->SinkClassName).Factory(context, dynamicContext);
}

ISinkControllerPtr TRegistry::CreateSinkController(
    const TSinkControllerContextPtr& context,
    const TDynamicSinkControllerContextPtr& dynamicContext)
{
    return GetSinkDescriptor(context->SinkSpec->SinkClassName).ControllerFactory(context, dynamicContext);
}

NYTree::TYsonStructPtr TRegistry::ParseSinkParameters(const TSinkSpecPtr& spec)
{
    auto parameters = GetSinkDescriptor(spec->SinkClassName).ParametersFactory();
    parameters->Load(spec->Parameters);
    return parameters;
}

NYTree::TYsonStructPtr TRegistry::ParseDynamicSinkParameters(
    const TSinkSpecPtr& spec,
    const TDynamicSinkSpecPtr& dynamicSpec)
{
    auto dynamicParameters = GetSinkDescriptor(spec->SinkClassName).DynamicParametersFactory();
    dynamicParameters->Load(dynamicSpec->Parameters);
    return dynamicParameters;
}

IResourcePtr TRegistry::CreateResource(
    const TResourceContextPtr& context,
    const TDynamicResourceContextPtr& dynamicContext)
{
    return GetResourceDescriptor(context->ResourceSpec->ResourceClassName).Factory(context, dynamicContext);
}

IResourceControllerPtr TRegistry::CreateResourceController(
    const TResourceControllerContextPtr& context,
    const TDynamicResourceControllerContextPtr& dynamicContext)
{
    return GetResourceDescriptor(context->ResourceSpec->ResourceClassName).ControllerFactory(context, dynamicContext);
}

TYsonMessagePtr TRegistry::CreateYsonMessage(TStringBuf name)
{
    return GetYsonMessageDescriptor(name).Factory();
}

NYTree::TYsonStructPtr TRegistry::ParseResourceParameters(const TResourceSpecPtr& spec)
{
    auto parameters = GetResourceDescriptor(spec->ResourceClassName).ParametersFactory();
    parameters->Load(spec->Parameters);
    return parameters;
}

NYTree::TYsonStructPtr TRegistry::ParseResourceDynamicParameters(
    const TResourceSpecPtr& spec,
    const TDynamicResourceSpecPtr& dynamicSpec)
{
    auto dynamicParameters = GetResourceDescriptor(spec->ResourceClassName).DynamicParametersFactory();
    if (dynamicParameters && dynamicSpec->Parameters) {
        dynamicParameters->Load(dynamicSpec->Parameters);
    }
    return dynamicParameters;
}

IFileProviderPtr TRegistry::CreateFileProvider(
    const TFileProviderContextPtr& context,
    const TDynamicFileProviderContextPtr& dynamicContext)
{
    return GetFileProviderDescriptor(context->ProviderSpec->FileProviderClassName).Factory(context, dynamicContext);
}

NYTree::TYsonStructPtr TRegistry::ParseFileProviderParameters(const TFileProviderSpecPtr& spec)
{
    auto parameters = GetFileProviderDescriptor(spec->FileProviderClassName).ParametersFactory();
    parameters->Load(spec->Parameters);
    return parameters;
}

NYTree::TYsonStructPtr TRegistry::ParseDynamicFileProviderParameters(
    const TFileProviderSpecPtr& spec,
    const TDynamicFileProviderSpecPtr& dynamicSpec)
{
    auto dynamicParameters = GetFileProviderDescriptor(spec->FileProviderClassName).DynamicParametersFactory();
    if (dynamicParameters && dynamicSpec->Parameters) {
        dynamicParameters->Load(dynamicSpec->Parameters);
    }
    return dynamicParameters;
}

IExternalStateManagerPtr TRegistry::CreateExternalStateManager(
    const TExternalStateManagerContextPtr& context,
    const TDynamicExternalStateManagerContextPtr& dynamicContext)
{
    return GetExternalStateManagerDescriptor(context->ExternalStateManagerSpec->ExternalStateManagerClassName)
        .Factory(context, dynamicContext);
}

NYTree::TYsonStructPtr TRegistry::ParseExternalStateManagerParameters(
    const TExternalStateManagerSpecPtr& spec)
{
    auto parameters = GetExternalStateManagerDescriptor(spec->ExternalStateManagerClassName).ParametersFactory();
    if (spec->Parameters) {
        parameters->Load(spec->Parameters);
    }
    return parameters;
}

NYTree::TYsonStructPtr TRegistry::ParseDynamicExternalStateManagerParameters(
    const TExternalStateManagerSpecPtr& spec,
    const TDynamicExternalStateManagerSpecPtr& dynamicSpec)
{
    auto dynamicParameters = GetExternalStateManagerDescriptor(spec->ExternalStateManagerClassName).DynamicParametersFactory();
    if (dynamicSpec && dynamicSpec->Parameters) {
        dynamicParameters->Load(dynamicSpec->Parameters);
    }
    return dynamicParameters;
}

IExternalStateJoinerPtr TRegistry::CreateExternalStateJoiner(
    const TExternalStateJoinerContextPtr& context,
    const TDynamicExternalStateJoinerContextPtr& dynamicContext)
{
    return GetExternalStateJoinerDescriptor(context->ExternalStateJoinerSpec->ExternalStateJoinerClassName)
        .Factory(context, dynamicContext);
}

NYTree::TYsonStructPtr TRegistry::ParseExternalStateJoinerParameters(
    const TExternalStateJoinerSpecPtr& spec)
{
    auto parameters = GetExternalStateJoinerDescriptor(spec->ExternalStateJoinerClassName).ParametersFactory();
    if (spec->Parameters) {
        parameters->Load(spec->Parameters);
    }
    return parameters;
}

NYTree::TYsonStructPtr TRegistry::ParseDynamicExternalStateJoinerParameters(
    const TExternalStateJoinerSpecPtr& spec,
    const TDynamicExternalStateJoinerSpecPtr& dynamicSpec)
{
    auto dynamicParameters = GetExternalStateJoinerDescriptor(spec->ExternalStateJoinerClassName).DynamicParametersFactory();
    if (dynamicSpec && dynamicSpec->Parameters) {
        dynamicParameters->Load(dynamicSpec->Parameters);
    }
    return dynamicParameters;
}

namespace {

std::vector<TRichYPath> ReadRichYPaths(const INodePtr& node)
{
    if (node->GetType() == ENodeType::List) {
        return ConvertTo<std::vector<TRichYPath>>(node);
    }
    return {ConvertTo<TRichYPath>(node)};
}

} // namespace

std::vector<TYTPathClaim> TRegistry::CollectYTPathClaims(
    const NYTree::TYsonStructPtr& parameters,
    const std::optional<std::string>& pipelineCluster) const
{
    auto parametersNode = ConvertToNode(parameters);

    std::vector<TYTPathClaim> claims;
    parameters->GetMeta()->Traverse([&] (const TYsonStructTraverseContext& context) {
        auto ownership = context.Parameter->FindOption<EYTPathOwnership>();
        if (!ownership) {
            if (auto resolver = context.Parameter->FindOption<TYTPathOwnershipResolver>()) {
                ownership = resolver->Resolve(*parameters);
            }
        }
        if (!ownership) {
            return;
        }
        auto fieldNode = FindNodeByYPath(parametersNode, context.Path);
        if (!fieldNode) {
            return;
        }
        for (const auto& richPath : ReadRichYPaths(fieldNode)) {
            auto normalized = richPath.Normalize();
            // An unset path-typed field (e.g. an embedded spec the entity never
            // configures) owns no YT node and must not be claimed.
            if (normalized.GetPath().empty()) {
                continue;
            }
            // A path is claimed on the union of its `cluster` and `clusters` attributes, else on the pipeline cluster;
            // a cluster listed in both is claimed once so that the owner does not conflict with itself.
            std::set<std::string> clusters;
            if (auto cluster = normalized.GetCluster()) {
                clusters.insert(std::move(*cluster));
            }
            if (auto pathClusters = normalized.GetClusters()) {
                clusters.insert(pathClusters->begin(), pathClusters->end());
            }
            if (clusters.empty()) {
                clusters.insert(pipelineCluster.value_or(""));
            }
            for (const auto& cluster : clusters) {
                claims.push_back(TYTPathClaim{
                    .Cluster = cluster,
                    .Path = normalized.GetPath(),
                    .Ownership = *ownership,
                    .ParameterKey = TString(context.Key),
                });
            }
        }
    });
    return claims;
}

void TRegistry::RegisterPayloadMigrationFunction(TStringBuf name, TPayloadMigrationFunction func)
{
    EmplaceOrCrash(
        TypeNameToPayloadMigrationFunction_,
        name,
        std::move(func));
}

TPayloadMigrationFunction TRegistry::GetPayloadMigrationFunction(TStringBuf name) const
{
    auto it = TypeNameToPayloadMigrationFunction_.find(name);
    THROW_ERROR_EXCEPTION_IF(it.IsEnd(),
        "No payload migration function %Qv is registered",
        name);
    return it->second;
}

void TRegistry::ValidateComputationSpec(
    const TComputationSpecPtr& spec,
    const TSpecValidationContext& context) const
{
    THROW_ERROR_EXCEPTION_IF(spec->ProcessFunctionGraph,
        "Computation with \"process_function_graph\" must be resolved first; the pipeline runner resolves it, "
        "so start the pipeline binary instead of setting this spec directly");
    {
        const auto& typeName = spec->ComputationClassName;
        if (!TypeNameToComputationDescriptor_.contains(typeName)) {
            THROW_ERROR_EXCEPTION("No computation class %Qv is registered", typeName);
        }
    }
    GetComputationDescriptor(spec->ComputationClassName).ValidateSpec(*spec, context);
    for (const auto& [sourceId, sourceSpec] : spec->SourceStreams) {
        ValidateSourceSpec(sourceSpec, context);
    }
    for (const auto& [sinkId, sinkSpec] : spec->Sinks) {
        ValidateSinkSpec(sinkSpec, context);
    }
    for (const auto& [name, externalStateSpec] : spec->ExternalStateManagers) {
        ValidateExternalStateManagerSpec(externalStateSpec, context);
        THROW_ERROR_EXCEPTION_IF(spec->ExternalStateJoiners.contains(name),
            "External state name %Qv is bound to both a manager and a joiner; names must be unique across these namespaces",
            name);
    }
    for (const auto& [_, externalStateSpec] : spec->ExternalStateJoiners) {
        ValidateExternalStateJoinerSpec(externalStateSpec, context);
    }
}

void TRegistry::ValidateSourceSpec(
    const TSourceSpecPtr& spec,
    const TSpecValidationContext& context) const
{
    const auto& typeName = spec->SourceClassName;
    if (!TypeNameToSourceDescriptor_.contains(typeName)) {
        THROW_ERROR_EXCEPTION("No source class %Qv is registered", typeName);
    }
    GetSourceDescriptor(typeName).ValidateSpec(*spec, context);
}

bool TRegistry::IsSourceReplayStable(TStringBuf typeName) const
{
    auto it = TypeNameToSourceDescriptor_.find(typeName);
    return it != TypeNameToSourceDescriptor_.end() && it->second.ReplayStable;
}

void TRegistry::ValidateSinkSpec(
    const TSinkSpecPtr& spec,
    const TSpecValidationContext& context) const
{
    const auto& typeName = spec->SinkClassName;
    if (!TypeNameToSinkDescriptor_.contains(typeName)) {
        THROW_ERROR_EXCEPTION("No sink class %Qv is registered", typeName);
    }
    GetSinkDescriptor(typeName).ValidateSpec(*spec, context);
}

void TRegistry::ValidateResourceSpec(
    const TResourceSpecPtr& spec,
    const TSpecValidationContext& context) const
{
    const auto& typeName = spec->ResourceClassName;
    if (!TypeNameToResourceDescriptor_.contains(typeName)) {
        THROW_ERROR_EXCEPTION("No resource %Qv is registered", typeName);
    }
    const auto& descriptor = GetResourceDescriptor(typeName);
    THROW_ERROR_EXCEPTION_UNLESS(
        spec->FileProviders.empty() || descriptor.SupportsFileProviderDiscovery,
        "Resource %Qv declares file providers, but its controller does not support file provider discovery; derive the controller from TResourceControllerBase",
        typeName);
    descriptor.ValidateSpec(*spec, context);
    if (typeName != CompanionResourceClassName) {
        auto parameters = descriptor.ParametersFactory();
        parameters->Load(spec->Parameters);
    }
    for (const auto& [_, fileProviderSpec] : spec->FileProviders) {
        ValidateFileProviderSpec(fileProviderSpec, context);
    }
}

void TRegistry::ValidateFileProviderSpec(
    const TFileProviderSpecPtr& spec,
    const TSpecValidationContext& context) const
{
    const auto& descriptor = GetFileProviderDescriptor(spec->FileProviderClassName);
    descriptor.ValidateSpec(*spec, context);

    auto parameters = descriptor.ParametersFactory();
    parameters->Load(spec->Parameters);
}

void TRegistry::ValidateStreamSpec(const TStreamSpecPtr& spec) const
{
    const auto& typeName = spec->ClassName;
    if (typeName && !TypeNameToYsonMessageDescriptor_.contains(*typeName)) {
        THROW_ERROR_EXCEPTION("No yson message class %Qv is registered", typeName);
    }
}

void TRegistry::ValidateExternalStateManagerSpec(
    const TExternalStateManagerSpecPtr& spec,
    const TSpecValidationContext& context) const
{
    if (!TypeNameToExternalStateManagerDescriptor_.contains(spec->ExternalStateManagerClassName)) {
        THROW_ERROR_EXCEPTION("No external state manager class %Qv is registered",
            spec->ExternalStateManagerClassName);
    }
    GetExternalStateManagerDescriptor(spec->ExternalStateManagerClassName).ValidateSpec(*spec, context);
}

bool TRegistry::IsExternalStateJoinerVisitorDriven(const std::string& typeName) const
{
    auto it = TypeNameToExternalStateJoinerDescriptor_.find(typeName);
    return it != TypeNameToExternalStateJoinerDescriptor_.end() && it->second.VisitorDriven;
}

void TRegistry::ValidateExternalStateJoinerSpec(
    const TExternalStateJoinerSpecPtr& spec,
    const TSpecValidationContext& context) const
{
    if (!TypeNameToExternalStateJoinerDescriptor_.contains(spec->ExternalStateJoinerClassName)) {
        THROW_ERROR_EXCEPTION("No external state joiner class %Qv is registered",
            spec->ExternalStateJoinerClassName);
    }
    GetExternalStateJoinerDescriptor(spec->ExternalStateJoinerClassName).ValidateSpec(*spec, context);
}

void TRegistry::ValidateYsonMessageType(TStringBuf name, const TYsonMessagePtr& ysonMessage) const
{
    const auto& descriptor = GetYsonMessageDescriptor(name);
    if (ysonMessage->GetMeta() != descriptor.Meta) {
        THROW_ERROR_EXCEPTION("Unexpected class of yson message")
            .With("expected_class_name", name);
    }
}

std::vector<std::string> TRegistry::GetComputationTypeNames() const
{
    return GetKeys(TypeNameToComputationDescriptor_);
}

std::vector<std::string> TRegistry::GetSourceTypeNames() const
{
    return GetKeys(TypeNameToSourceDescriptor_);
}

std::vector<std::string> TRegistry::GetSinkTypeNames() const
{
    return GetKeys(TypeNameToSinkDescriptor_);
}

std::vector<std::string> TRegistry::GetResourceTypeNames() const
{
    return GetKeys(TypeNameToResourceDescriptor_);
}

TRegistry::TParameterFactories TRegistry::GetComputationParameterFactories(TStringBuf typeName) const
{
    auto descriptor = GetComputationDescriptor(typeName);
    return {descriptor.ParametersFactory,
        descriptor.DynamicParametersFactory};
}

TRegistry::TParameterFactories TRegistry::GetSourceParameterFactories(TStringBuf typeName) const
{
    auto descriptor = GetSourceDescriptor(typeName);
    return {descriptor.ParametersFactory,
        descriptor.DynamicParametersFactory};
}

TRegistry::TParameterFactories TRegistry::GetSinkParameterFactories(TStringBuf typeName) const
{
    auto descriptor = GetSinkDescriptor(typeName);
    return {descriptor.ParametersFactory,
        descriptor.DynamicParametersFactory};
}

std::vector<std::string> TRegistry::GetPayloadMigrationFunctionNames() const
{
    return GetKeys(TypeNameToPayloadMigrationFunction_);
}

std::vector<std::string> TRegistry::GetYsonMessageTypeNames() const
{
    return GetKeys(TypeNameToYsonMessageDescriptor_);
}

////////////////////////////////////////////////////////////////////////////////

namespace {

//! Returns the parsed parameters, null on error.
NYTree::TYsonStructPtr ValidateParameters(
    TStringBuf specType,
    TYPath path,
    auto factory,
    NYTree::INodePtr parametersNode,
    std::vector<TError>* errors,
    NYTree::IMapNodePtr unrecognizedOutput)
{
    try {
        auto parameters = factory();
        parameters->SetUnrecognizedStrategy(EUnrecognizedStrategy::KeepRecursive);
        parameters->Load(parametersNode, true, true, [&] {
            return YPathJoin(specType, path);
        });
        auto parametersUnrecognized = parameters->GetRecursiveUnrecognized();
        if (!parametersUnrecognized->GetKeys().empty()) {
            SetNodeByYPath(unrecognizedOutput, path, parametersUnrecognized, /*force*/ true);
        }

        return parameters;
    } catch (const std::exception& exception) {
        errors->push_back(TError(exception));
        return nullptr;
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

namespace {

NYTree::INodePtr ProcessingFunctionParametersNodeOrEmpty(const NYTree::IMapNodePtr& node)
{
    return node ? NYTree::INodePtr(node) : NYTree::GetEphemeralNodeFactory()->CreateMap();
}

} // namespace

const TRegistry::TProcessFunctionDescriptor* TRegistry::FindProcessFunctionDescriptor(TStringBuf typeName) const
{
    auto it = TypeNameToProcessFunctionDescriptor_.find(typeName);
    return it == TypeNameToProcessFunctionDescriptor_.end() ? nullptr : &it->second;
}

IProcessFunctionBasePtr TRegistry::CreateProcessFunction(
    const std::string& name,
    const TProcessFunctionContextPtr& context) const
{
    const auto* descriptor = FindProcessFunctionDescriptor(name);
    THROW_ERROR_EXCEPTION_UNLESS(descriptor, "Unknown processing function %Qv", name);
    return descriptor->Factory(context);
}

ISyncProcessFunction* TRegistry::ViewProcessFunctionAsSync(const std::string& name, const IProcessFunctionBasePtr& function) const
{
    const auto* descriptor = FindProcessFunctionDescriptor(name);
    THROW_ERROR_EXCEPTION_UNLESS(descriptor, "Unknown processing function %Qv", name);
    return descriptor->SyncView(function.Get());
}

bool TRegistry::IsSyncProcessFunction(const std::string& name) const
{
    const auto* descriptor = FindProcessFunctionDescriptor(name);
    THROW_ERROR_EXCEPTION_UNLESS(descriptor, "Unknown processing function %Qv", name);
    return descriptor->OverridesSync;
}

NYTree::TYsonStructPtr TRegistry::ParseProcessFunctionParameters(const TComputationSpecPtr& spec) const
{
    YT_VERIFY(spec->ProcessingFunction);
    const auto* descriptor = FindProcessFunctionDescriptor(*spec->ProcessingFunction);
    THROW_ERROR_EXCEPTION_UNLESS(descriptor, "Unknown processing function %Qv", *spec->ProcessingFunction);
    auto parameters = descriptor->StaticParametersFactory();
    parameters->Load(ProcessingFunctionParametersNodeOrEmpty(spec->ProcessingFunctionParameters));
    return parameters;
}

void TRegistry::ValidateStaticProcessFunctionParameters(
    const std::string& name,
    const NYTree::IMapNodePtr& node) const
{
    const auto* descriptor = FindProcessFunctionDescriptor(name);
    THROW_ERROR_EXCEPTION_UNLESS(descriptor, "Unknown processing function %Qv", name);
    auto parameters = descriptor->StaticParametersFactory();
    parameters->SetUnrecognizedStrategy(EUnrecognizedStrategy::ThrowRecursive);
    parameters->Load(ProcessingFunctionParametersNodeOrEmpty(node));
}

void TRegistry::ValidateProcessFunctionGraphDynamicParameters(
    const TComputationSpecPtr& spec,
    const NYTree::IMapNodePtr& parameters) const
{
    auto graphParameters = ConvertTo<TProcessFunctionGraphParametersPtr>(spec->ProcessingFunctionParameters);
    auto dynamicParameters = New<TProcessFunctionGraphDynamicParameters>();
    dynamicParameters->SetUnrecognizedStrategy(EUnrecognizedStrategy::ThrowRecursive);
    dynamicParameters->Load(ProcessingFunctionParametersNodeOrEmpty(parameters));
    for (const auto& [nodeId, _] : dynamicParameters->Nodes) {
        THROW_ERROR_EXCEPTION_UNLESS(graphParameters->Graph->Nodes.contains(nodeId),
            "Unknown process function graph node %Qv in dynamic parameters",
            nodeId);
    }
    for (const auto& [nodeId, node] : graphParameters->Graph->Nodes) {
        try {
            const auto* descriptor = FindProcessFunctionDescriptor(node->ProcessingFunction);
            THROW_ERROR_EXCEPTION_UNLESS(descriptor, "Unknown processing function %Qv", node->ProcessingFunction);
            auto typed = descriptor->DynamicParametersFactory();
            typed->SetUnrecognizedStrategy(EUnrecognizedStrategy::ThrowRecursive);
            auto it = dynamicParameters->Nodes.find(nodeId);
            typed->Load(ProcessingFunctionParametersNodeOrEmpty(
                it == dynamicParameters->Nodes.end() ? nullptr : it->second));
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Invalid dynamic parameters of process function graph node %Qv", nodeId).With(ex);
        }
    }
}

NYTree::TYsonStructPtr TRegistry::ParseDynamicProcessFunctionParameters(
    const TComputationSpecPtr& spec,
    const NYTree::IMapNodePtr& parameters) const
{
    YT_VERIFY(spec->ProcessingFunction);
    const auto* descriptor = FindProcessFunctionDescriptor(*spec->ProcessingFunction);
    THROW_ERROR_EXCEPTION_UNLESS(descriptor, "Unknown processing function %Qv", *spec->ProcessingFunction);
    auto dynamicParameters = descriptor->DynamicParametersFactory();
    dynamicParameters->Load(ProcessingFunctionParametersNodeOrEmpty(parameters));
    return dynamicParameters;
}

////////////////////////////////////////////////////////////////////////////////

std::vector<TError> TRegistry::ValidatePipelineSpecParseability(
    const NYTree::IMapNodePtr& specNode,
    TParsedPipelineParameters* parsedParameters,
    const TSpecValidationContext& context) const
{
    std::vector<TError> errors;

    auto pipelineSpec = New<TPipelineSpec>();
    pipelineSpec->SetUnrecognizedStrategy(EUnrecognizedStrategy::KeepRecursive);
    try {
        pipelineSpec->Load(specNode, true, true, [] {
            return "static_pipeline_spec";
        });
    } catch (const std::exception& exception) {
        errors.push_back(TError(exception));
        return errors;
    }
    auto unrecognized = ConvertTo<IMapNodePtr>(pipelineSpec->GetRecursiveUnrecognized());
    // Older controllers persisted these top-level fields even when validation was disabled.
    // TODO(timoninmaxim): Remove this filter in February 2027.
    for (const auto* key : {"binary_version", "validate_binary_version", "binary_checksum", "validate_binary_checksum"}) {
        unrecognized->RemoveChild(key);
    }

    for (const auto& [computationName, computationSpec] : pipelineSpec->Computations) {
        try {
            ValidateComputationSpec(computationSpec, context);
            ValidateParameters(
                "static_pipeline_spec",
                Format("/computations/%v/parameters", computationName),
                GetComputationDescriptor(computationSpec->ComputationClassName).ParametersFactory,
                computationSpec->Parameters,
                &errors,
                unrecognized);
            for (const auto& [streamId, sourceSpec] : computationSpec->SourceStreams) {
                auto parameters = ValidateParameters(
                    "static_pipeline_spec",
                    Format("/computations/%v/source_streams/%v/parameters", computationName, streamId),
                    GetSourceDescriptor(sourceSpec->SourceClassName).ParametersFactory,
                    sourceSpec->Parameters,
                    &errors,
                    unrecognized);
                if (parsedParameters && parameters) {
                    parsedParameters->Sources.emplace(std::pair(computationName, streamId), std::move(parameters));
                }
            }
            for (const auto& [sinkId, sinkSpec] : computationSpec->Sinks) {
                auto parameters = ValidateParameters(
                    "static_pipeline_spec",
                    Format("/computations/%v/sinks/%v/parameters", computationName, sinkId),
                    GetSinkDescriptor(sinkSpec->SinkClassName).ParametersFactory,
                    sinkSpec->Parameters,
                    &errors,
                    unrecognized);
                if (parsedParameters && parameters) {
                    parsedParameters->Sinks.emplace(std::pair(computationName, sinkId), std::move(parameters));
                }
            }
            if (GetComputationDescriptor(computationSpec->ComputationClassName).RequiresProcessingFunction &&
                !computationSpec->ProcessingFunction)
            {
                errors.push_back(TError("Computation %Qv must specify a \"processing_function\"", computationName));
            }
            if (computationSpec->ProcessingFunction) {
                const auto* functionDescriptor = FindProcessFunctionDescriptor(*computationSpec->ProcessingFunction);
                if (!functionDescriptor) {
                    errors.push_back(TError("Unknown processing function %Qv in computation %Qv",
                        *computationSpec->ProcessingFunction,
                        computationName));
                } else {
                    ValidateParameters(
                        "static_pipeline_spec",
                        Format("/computations/%v/processing_function_parameters", computationName),
                        functionDescriptor->StaticParametersFactory,
                        ProcessingFunctionParametersNodeOrEmpty(computationSpec->ProcessingFunctionParameters),
                        &errors,
                        unrecognized);
                    if (*computationSpec->ProcessingFunction == ProcessFunctionGraphFunctionName) {
                        // The graph structure is validated by ValidatePipelineSpec(); node parameters are
                        // checked here like parameters of any other processing function.
                        auto parameters = DynamicPointerCast<TProcessFunctionGraphParameters>(
                            ParseProcessFunctionParameters(computationSpec));
                        YT_VERIFY(parameters);
                        for (const auto& [nodeId, node] : parameters->Graph->Nodes) {
                            const auto* nodeDescriptor = FindProcessFunctionDescriptor(node->ProcessingFunction);
                            if (!nodeDescriptor) {
                                errors.push_back(TError("Unknown processing function %Qv in process function graph node %Qv of computation %Qv",
                                    node->ProcessingFunction,
                                    nodeId,
                                    computationName));
                                continue;
                            }
                            // clang-format off
                            ValidateParameters(
                                "static_pipeline_spec",
                                Format("/computations/%v/processing_function_parameters/graph/nodes/%v/processing_function_parameters",
                                    computationName,
                                    nodeId),
                                nodeDescriptor->StaticParametersFactory,
                                ProcessingFunctionParametersNodeOrEmpty(node->ProcessingFunctionParameters),
                                &errors,
                                unrecognized);
                            // clang-format on
                        }
                    }
                    if (functionDescriptor->OverridesSync &&
                        !GetComputationDescriptor(computationSpec->ComputationClassName).InvokesProcessFunctionSync)
                    {
                        errors.push_back(TError(
                            "Processing function %Qv requires a sync phase, but computation %Qv hosts it on %Qv, "
                            "which runs none",
                            *computationSpec->ProcessingFunction,
                            computationName,
                            computationSpec->ComputationClassName));
                    }
                }
            }
        } catch (const std::exception& exception) {
            errors.push_back(TError(exception));
        }
    }

    for (const auto& [resourceId, resourceSpec] : pipelineSpec->Resources) {
        try {
            const auto& descriptor = GetResourceDescriptor(resourceSpec->ResourceClassName);
            if (resourceSpec->ResourceClassName != CompanionResourceClassName) {
                ValidateParameters(
                    "static_pipeline_spec",
                    Format("/resources/%v/parameters", resourceId),
                    descriptor.ParametersFactory,
                    resourceSpec->Parameters,
                    &errors,
                    unrecognized);
            }
        } catch (const std::exception& exception) {
            errors.push_back(TError(exception));
        }

        for (const auto& [name, fileProviderSpec] : resourceSpec->FileProviders) {
            try {
                ValidateFileProviderSpec(fileProviderSpec, context);
                ValidateParameters(
                    "static_pipeline_spec",
                    Format("/resources/%v/file_providers/%v/parameters", resourceId, name),
                    GetFileProviderDescriptor(fileProviderSpec->FileProviderClassName).ParametersFactory,
                    fileProviderSpec->Parameters,
                    &errors,
                    unrecognized);
            } catch (const std::exception& exception) {
                errors.push_back(TError(exception));
            }
        }
    }

    if (!unrecognized->GetKeys().empty()) {
        errors.push_back(TError("Static spec has unrecognized fields").With("unrecognized_fields", unrecognized));
    }

    return errors;
}

namespace {

template <typename TEntityId, typename TContainer>
std::vector<TEntityId> GetClosestNames(TEntityId name, const TContainer& existingNames)
{
    std::vector<std::pair<size_t, TEntityId>> candidates;
    auto wideName = ::UTF8ToWide(name.Underlying());
    for (const auto& candidateName : existingNames) {
        size_t distance = NLevenshtein::Distance(wideName, ::UTF8ToWide(candidateName.Underlying()));
        candidates.emplace_back(distance, candidateName);
    }
    Sort(candidates);

    constexpr size_t MaxCandidatesSize = 5;
    return GetIths<1>(candidates, MaxCandidatesSize);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::vector<TError> TRegistry::ValidateDynamicPipelineSpecParseability(const TPipelineSpecPtr& pipelineSpec, const NYTree::IMapNodePtr& dynamicSpecNode) const
{
    std::vector<TError> errors;

    auto dynamicPipelineSpec = New<TDynamicPipelineSpec>();
    dynamicPipelineSpec->SetUnrecognizedStrategy(EUnrecognizedStrategy::KeepRecursive);
    try {
        dynamicPipelineSpec->Load(dynamicSpecNode, true, true, [] {
            return "dynamic_pipeline_spec";
        });
    } catch (const std::exception& exception) {
        errors.push_back(TError(exception));
        return errors;
    }
    auto unrecognized = ConvertTo<IMapNodePtr>(dynamicPipelineSpec->GetRecursiveUnrecognized());

    // Validate that all computations in dynamic spec exist in static spec.
    for (const auto& [computationName, dynamicComputationSpec] : dynamicPipelineSpec->Computations) {
        if (!pipelineSpec->Computations.contains(computationName)) {
            errors.push_back(
                TError(
                    "Dynamic spec contains computation %Qv that does not exist in static spec. Closest existing names: %v",
                    computationName,
                    GetClosestNames(computationName, GetKeys(pipelineSpec->Computations))));
        }
    }

    for (const auto& [computationName, computationSpec] : pipelineSpec->Computations) {
        try {
            auto dynamicComputationSpecIt = dynamicPipelineSpec->Computations.find(computationName);
            if (dynamicComputationSpecIt == dynamicPipelineSpec->Computations.end()) {
                continue;
            }
            auto& dynamicComputationSpec = dynamicComputationSpecIt->second;

            ValidateParameters(
                "dynamic_pipeline_spec",
                Format("/computations/%v/parameters", computationName),
                GetComputationDescriptor(computationSpec->ComputationClassName).DynamicParametersFactory,
                dynamicComputationSpec->Parameters,
                &errors,
                unrecognized);

            if (computationSpec->ProcessingFunction) {
                if (const auto* functionDescriptor = FindProcessFunctionDescriptor(*computationSpec->ProcessingFunction)) {
                    ValidateParameters(
                        "dynamic_pipeline_spec",
                        Format("/computations/%v/processing_function_parameters", computationName),
                        functionDescriptor->DynamicParametersFactory,
                        ProcessingFunctionParametersNodeOrEmpty(dynamicComputationSpec->ProcessingFunctionParameters),
                        &errors,
                        unrecognized);
                    if (*computationSpec->ProcessingFunction == ProcessFunctionGraphFunctionName) {
                        ValidateProcessFunctionGraphDynamicParameters(
                            computationSpec,
                            dynamicComputationSpec->ProcessingFunctionParameters);
                    }
                }
            }

            // Validate that all source_streams in dynamic spec exist in static spec.
            for (const auto& [streamId, dynamicSourceSpec] : dynamicComputationSpec->SourceStreams) {
                if (!computationSpec->SourceStreams.contains(streamId)) {
                    errors.push_back(TError(
                        "Dynamic spec contains source_stream %Qv in computation %Qv "
                        "that does not exist in static spec. Closest existing names: %v",
                        streamId,
                        computationName,
                        GetClosestNames(streamId, GetKeys(computationSpec->SourceStreams))));
                }
            }

            // Validate that all sinks in dynamic spec exist in static spec.
            for (const auto& [sinkId, dynamicSinkSpec] : dynamicComputationSpec->Sinks) {
                if (!computationSpec->Sinks.contains(sinkId)) {
                    errors.push_back(TError(
                        "Dynamic spec contains sink %Qv in computation %Qv "
                        "that does not exist in static spec. Closest existing names: %v",
                        sinkId,
                        computationName,
                        GetClosestNames(sinkId, GetKeys(computationSpec->Sinks))));
                }
            }

            for (const auto& [streamId, sourceSpec] : computationSpec->SourceStreams) {
                auto dynamicSourceSpecIt = dynamicComputationSpec->SourceStreams.find(streamId);
                if (dynamicSourceSpecIt == dynamicComputationSpec->SourceStreams.end()) {
                    continue;
                }
                auto& dynamicSourceSpec = dynamicSourceSpecIt->second;
                ValidateParameters(
                    "dynamic_pipeline_spec",
                    Format("/computations/%v/source_streams/%v/parameters", computationName, streamId),
                    GetSourceDescriptor(sourceSpec->SourceClassName).DynamicParametersFactory,
                    dynamicSourceSpec->Parameters,
                    &errors,
                    unrecognized);
            }
            for (const auto& [sinkId, sinkSpec] : computationSpec->Sinks) {
                auto dynamicSinkSpecIt = dynamicComputationSpec->Sinks.find(sinkId);
                if (dynamicSinkSpecIt == dynamicComputationSpec->Sinks.end()) {
                    continue;
                }
                auto& dynamicSinkSpec = dynamicSinkSpecIt->second;
                ValidateParameters(
                    "dynamic_pipeline_spec",
                    Format("/computations/%v/sinks/%v/parameters", computationName, sinkId),
                    GetSinkDescriptor(sinkSpec->SinkClassName).DynamicParametersFactory,
                    dynamicSinkSpec->Parameters,
                    &errors,
                    unrecognized);
            }
        } catch (const std::exception& exception) {
            errors.push_back(TError(exception));
        }
    }

    // Validate that all resources in dynamic spec exist in static spec.
    for (const auto& [resourceId, dynamicResourceSpec] : dynamicPipelineSpec->Resources) {
        auto resourceSpecIt = pipelineSpec->Resources.find(resourceId);
        if (resourceSpecIt == pipelineSpec->Resources.end()) {
            errors.push_back(
                TError(
                    "Dynamic spec contains resource %Qv that does not exist in static spec. Closest existing names: %v",
                    resourceId,
                    GetClosestNames(resourceId, GetKeys(pipelineSpec->Resources))));
            continue;
        }
        for (const auto& [fileProviderId, _] : dynamicResourceSpec->FileProviders) {
            if (!resourceSpecIt->second->FileProviders.contains(fileProviderId)) {
                errors.push_back(TError(
                    "Dynamic spec contains file provider %Qv in resource %Qv "
                    "that does not exist in static spec. Closest existing names: %v",
                    fileProviderId,
                    resourceId,
                    GetClosestNames(fileProviderId, GetKeys(resourceSpecIt->second->FileProviders))));
            }
        }
    }

    // Validate resource dynamic parameters.
    for (const auto& [resourceId, resourceSpec] : pipelineSpec->Resources) {
        try {
            auto dynamicResourceSpecIt = dynamicPipelineSpec->Resources.find(resourceId);
            if (dynamicResourceSpecIt == dynamicPipelineSpec->Resources.end()) {
                continue;
            }
            auto& dynamicResourceSpec = dynamicResourceSpecIt->second;
            ValidateParameters(
                "dynamic_pipeline_spec",
                Format("/resources/%v/parameters", resourceId),
                GetResourceDescriptor(resourceSpec->ResourceClassName).DynamicParametersFactory,
                dynamicResourceSpec->Parameters,
                &errors,
                unrecognized);

            for (const auto& [fileProviderId, fileProviderSpec] : resourceSpec->FileProviders) {
                auto dynamicFileProviderSpecIt = dynamicResourceSpec->FileProviders.find(fileProviderId);
                if (dynamicFileProviderSpecIt == dynamicResourceSpec->FileProviders.end()) {
                    continue;
                }
                ValidateParameters(
                    "dynamic_pipeline_spec",
                    Format("/resources/%v/file_providers/%v/parameters", resourceId, fileProviderId),
                    GetFileProviderDescriptor(fileProviderSpec->FileProviderClassName).DynamicParametersFactory,
                    dynamicFileProviderSpecIt->second->Parameters,
                    &errors,
                    unrecognized);
            }
        } catch (const std::exception& exception) {
            errors.push_back(TError(exception));
        }
    }

    if (!unrecognized->GetKeys().empty()) {
        errors.push_back(TError("Dynamic spec has unrecognized fields").With("unrecognized_fields", unrecognized));
    }

    return errors;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

const auto& GetDescriptor(TStringBuf mapType, auto& descriptorMap, TStringBuf typeName)
{
    auto it = descriptorMap.find(typeName);
    if (it == descriptorMap.end()) {
        constexpr int MaxCandidatesSize = 5;

        // [{notEndsWithTypeName, distance, candidateTypeName} ...].
        // notEndsWithTypeName is for prioritizing of types with forgotten namespace.
        std::vector<std::tuple<bool, size_t, std::string>> candidates;
        auto wideTypeName = ::UTF8ToWide(typeName);
        for (const auto& candidateTypeName : GetKeys(descriptorMap)) {
            size_t distance = NLevenshtein::Distance(wideTypeName, ::UTF8ToWide(candidateTypeName));
            candidates.emplace_back(!candidateTypeName.ends_with(typeName), distance, candidateTypeName);
        }
        Sort(candidates);

        THROW_ERROR_EXCEPTION(
            "No %Qv class %Qv is registered. "
            "Check if you write YT_FLOW_DEFINE_* in source file and mark this file GLOBAL in ya.make (so file cannot be excluded by linker). "
            "Closest registered names: %v",
            mapType,
            typeName,
            ConvertToYsonString(GetIths<2>(candidates, MaxCandidatesSize), NYson::EYsonFormat::Text));
    }

    return it->second;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

EInputAcknowledgementPolicy TRegistry::GetInputAcknowledgementPolicy(TStringBuf typeName) const
{
    return GetComputationDescriptor(typeName).InputAcknowledgementPolicy;
}

bool TRegistry::EmitsOriginOrderedOutput(TStringBuf typeName) const
{
    auto it = TypeNameToComputationDescriptor_.find(typeName);
    return it != TypeNameToComputationDescriptor_.end() && it->second.EmitsOriginOrderedOutput;
}

bool TRegistry::SupportsFrontierDeduplication(TStringBuf typeName) const
{
    auto it = TypeNameToComputationDescriptor_.find(typeName);
    return it != TypeNameToComputationDescriptor_.end() && it->second.SupportsFrontierDeduplication;
}

const TRegistry::TComputationDescriptor& TRegistry::GetComputationDescriptor(TStringBuf typeName) const
{
    return GetDescriptor("computation", TypeNameToComputationDescriptor_, typeName);
}

const TRegistry::TSourceDescriptor& TRegistry::GetSourceDescriptor(TStringBuf typeName) const
{
    return GetDescriptor("source", TypeNameToSourceDescriptor_, typeName);
}

const TRegistry::TSinkDescriptor& TRegistry::GetSinkDescriptor(TStringBuf typeName) const
{
    return GetDescriptor("sink", TypeNameToSinkDescriptor_, typeName);
}

const TRegistry::TResourceDescriptor& TRegistry::GetResourceDescriptor(TStringBuf typeName) const
{
    return GetDescriptor("resource", TypeNameToResourceDescriptor_, typeName);
}

const TRegistry::TFileProviderDescriptor& TRegistry::GetFileProviderDescriptor(TStringBuf typeName) const
{
    return GetDescriptor("file provider", TypeNameToFileProviderDescriptor_, typeName);
}

const TRegistry::TExternalStateManagerDescriptor& TRegistry::GetExternalStateManagerDescriptor(TStringBuf typeName) const
{
    return GetDescriptor("external_state_manager", TypeNameToExternalStateManagerDescriptor_, typeName);
}

const TRegistry::TExternalStateJoinerDescriptor& TRegistry::GetExternalStateJoinerDescriptor(TStringBuf typeName) const
{
    return GetDescriptor("external_state_joiner", TypeNameToExternalStateJoinerDescriptor_, typeName);
}

const TRegistry::TYsonMessageDescriptor& TRegistry::GetYsonMessageDescriptor(TStringBuf typeName) const
{
    return GetDescriptor("yson_message", TypeNameToYsonMessageDescriptor_, typeName);
}

////////////////////////////////////////////////////////////////////////////////

IDescribeTraitsPtr TRegistry::CreateComputationDescribeTraits(TStringBuf typeName, const TDescribeTraitsContext& context) const
{
    auto it = TypeNameToComputationDescriptor_.find(typeName);
    return it != TypeNameToComputationDescriptor_.end() ? it->second.DescribeTraitsFactory(context) : nullptr;
}

IDescribeTraitsPtr TRegistry::CreateSourceDescribeTraits(TStringBuf typeName, const TDescribeTraitsContext& context) const
{
    auto it = TypeNameToSourceDescriptor_.find(typeName);
    return it != TypeNameToSourceDescriptor_.end() ? it->second.DescribeTraitsFactory(context) : nullptr;
}

IDescribeTraitsPtr TRegistry::CreateSinkDescribeTraits(TStringBuf typeName, const TDescribeTraitsContext& context) const
{
    auto it = TypeNameToSinkDescriptor_.find(typeName);
    return it != TypeNameToSinkDescriptor_.end() ? it->second.DescribeTraitsFactory(context) : nullptr;
}

IDescribeTraitsPtr TRegistry::CreateExternalStateManagerDescribeTraits(TStringBuf typeName, const TDescribeTraitsContext& context) const
{
    auto it = TypeNameToExternalStateManagerDescriptor_.find(typeName);
    return it != TypeNameToExternalStateManagerDescriptor_.end() ? it->second.DescribeTraitsFactory(context) : nullptr;
}

IDescribeTraitsPtr TRegistry::CreateExternalStateJoinerDescribeTraits(TStringBuf typeName, const TDescribeTraitsContext& context) const
{
    auto it = TypeNameToExternalStateJoinerDescriptor_.find(typeName);
    return it != TypeNameToExternalStateJoinerDescriptor_.end() ? it->second.DescribeTraitsFactory(context) : nullptr;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
