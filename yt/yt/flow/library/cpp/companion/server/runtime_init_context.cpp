#include "runtime_init_context.h"

#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/node.h>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

TCompanionRuntimeInitContext::TCompanionRuntimeInitContext(
    TCompanionStateStorePtr stateStore,
    NYTree::IMapNodePtr parametersNode,
    NYTree::TYsonStructPtr parametersObject,
    THashMap<TResourceId, IResourcePtr> resources,
    std::string prefix,
    NProfiling::TProfiler profiler,
    TCompanionServerContextPtr serverContext,
    TComputationId computationId,
    std::optional<TPartitionId> partitionId)
    : StateStore_(std::move(stateStore))
    , ParametersNode_(parametersNode
            ? std::move(parametersNode)
            : NYTree::GetEphemeralNodeFactory()->CreateMap())
    , ParametersObject_(std::move(parametersObject))
    , Resources_(std::move(resources))
    , Prefix_(std::move(prefix))
    , Profiler_(std::move(profiler))
    , ServerContext_(std::move(serverContext))
    , ComputationId_(std::move(computationId))
    , PartitionId_(partitionId)
{ }

TFuture<IMutableStateKeyProviderPtr> TCompanionRuntimeInitContext::CreateMutableStateKeyProvider(
    std::function<IStateHolderPtr()> ctor) const
{
    return MakeFuture(StateStore_->RegisterInternalState(Prefix_, std::move(ctor)));
}

TFuture<IJoinedStateKeyProviderPtr> TCompanionRuntimeInitContext::CreateJoinedStateKeyProvider(
    std::function<IStateHolderPtr()> /*ctor*/) const
{
    THROW_ERROR_EXCEPTION("Internal state joiners are not available in a companion process");
}

IInitContextPtr TCompanionRuntimeInitContext::AsPartition() const
{
    THROW_ERROR_EXCEPTION("Partition init context is not available in a companion process");
}

IInitContextPtr TCompanionRuntimeInitContext::AsKey(TKey /*key*/) const
{
    THROW_ERROR_EXCEPTION("Key init context is not available in a companion process");
}

IRuntimeInitContextPtr TCompanionRuntimeInitContext::WithPrefix(TStringBuf prefix) const
{
    return New<TCompanionRuntimeInitContext>(
        StateStore_,
        ParametersNode_,
        ParametersObject_,
        Resources_,
        ExtendStateNamePrefix(Prefix_, prefix),
        Profiler_,
        ServerContext_,
        ComputationId_,
        PartitionId_);
}

const std::string& TCompanionRuntimeInitContext::GetPrefix() const
{
    return Prefix_;
}

NYTree::IMapNodePtr TCompanionRuntimeInitContext::GetParametersNode() const
{
    return ParametersNode_;
}

NYTree::TYsonStructPtr TCompanionRuntimeInitContext::GetParametersObject() const
{
    return ParametersObject_;
}

IResourcePtr TCompanionRuntimeInitContext::GetStaticResource(const TResourceId& resourceId) const
{
    auto it = Resources_.find(resourceId);
    THROW_ERROR_EXCEPTION_IF(it == Resources_.end(),
        "Static resource %Qv is not available in this companion process; "
        "companion-hosted resources must be listed in the computation's required_resource_ids",
        resourceId);
    return it->second;
}

NProfiling::TProfiler TCompanionRuntimeInitContext::GetProfiler() const
{
    return Profiler_;
}

IComputationTracerPtr TCompanionRuntimeInitContext::GetComputationTracer() const
{
    return nullptr;
}

NHttp::IClientPtr TCompanionRuntimeInitContext::GetHttpClient() const
{
    THROW_ERROR_EXCEPTION_UNLESS(ServerContext_ && ServerContext_->HttpClient,
        "HTTP client is not available in this companion init context");
    return ServerContext_->HttpClient;
}

NHttp::IClientPtr TCompanionRuntimeInitContext::GetHttpsClient() const
{
    THROW_ERROR_EXCEPTION_UNLESS(ServerContext_ && ServerContext_->HttpsClient,
        "HTTPS client is not available in this companion init context");
    return ServerContext_->HttpsClient;
}

TComputationId TCompanionRuntimeInitContext::GetComputationId() const
{
    return ComputationId_;
}

TPartitionId TCompanionRuntimeInitContext::GetPartitionId() const
{
    THROW_ERROR_EXCEPTION_UNLESS(PartitionId_,
        "The partition id was not sent to the companion process");
    return *PartitionId_;
}

IExternalStateManagerPtr TCompanionRuntimeInitContext::GetExternalStateManagerOrThrow(
    const std::string& name) const
{
    return StateStore_->GetExternalStateManager(name);
}

IExternalStateJoinerPtr TCompanionRuntimeInitContext::GetExternalStateJoinerOrThrow(
    const std::string& name) const
{
    return StateStore_->GetExternalStateJoiner(name);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
