#pragma once

#include <yt/yt/flow/library/cpp/computation/job_state/state_manager.h>

#include <yt/yt/flow/library/cpp/common/runtime_init_context.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Production IRuntimeInitContext: a thin facade over the worker's IJobInitContext.
//! State-provider creation and prefixing are forwarded to the underlying init context;
//! external state managers/joiners are resolved through the TJobStateManager directly
//! (the underlying init context hides those behind protected members).
class TRuntimeInitContext
    : public IRuntimeInitContext
{
public:
    TRuntimeInitContext(
        IJobInitContextPtr underlying,
        TJobStateManagerPtr stateManager,
        TComputationId computationId,
        TPartitionId partitionId,
        NYTree::IMapNodePtr parametersNode = {},
        NYTree::TYsonStructPtr parametersObject = {},
        THashMap<TResourceId, IResourcePtr> staticResources = {},
        NProfiling::TProfiler profiler = {},
        NHttp::IClientPtr httpClient = {},
        NHttp::IClientPtr httpsClient = {},
        TCallback<IRuntimeContextPtr()> resultHandlerContextProvider = {},
        IComputationTracerPtr tracer = nullptr);

    TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProvider(std::function<IStateHolderPtr()> ctor) const override;
    TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProviderWithOptions(
        std::function<IStateHolderPtr()> ctor,
        TMutableStateKeyClientOptions options) const override;
    TFuture<IJoinedStateKeyProviderPtr> CreateJoinedStateKeyProvider(std::function<IStateHolderPtr()> ctor) const override;

    IInitContextPtr AsPartition() const override;
    IInitContextPtr AsKey(TKey key) const override;

    IRuntimeInitContextPtr WithPrefix(TStringBuf prefix) const override;
    const TStateName& GetPrefix() const override;

    NYTree::IMapNodePtr GetParametersNode() const override;
    NYTree::TYsonStructPtr GetParametersObject() const override;

    IResourcePtr GetStaticResource(const TResourceId& resourceId) const override;

    NProfiling::TProfiler GetProfiler() const override;
    IComputationTracerPtr GetComputationTracer() const override;

    //! Throw when the hosting computation context carried no such client.
    NHttp::IClientPtr GetHttpClient() const override;
    NHttp::IClientPtr GetHttpsClient() const override;

    TComputationId GetComputationId() const override;
    TPartitionId GetPartitionId() const override;

protected:
    //! Throws when the hosting computation gave no |resultHandlerContextProvider|.
    void RegisterAsyncProcessor(TAsyncProcessorDescriptorPtr descriptor) const override;
    IRuntimeContextPtr GetResultHandlerContext() const override;

    IExternalStateManagerPtr GetExternalStateManagerOrThrow(const TStateName& name) const override;
    IExternalStateJoinerPtr GetExternalStateJoinerOrThrow(const TStateName& name) const override;

private:
    const IJobInitContextPtr Underlying_;
    const TJobStateManagerPtr StateManager_;
    const TComputationId ComputationId_;
    const TPartitionId PartitionId_;
    const NYTree::IMapNodePtr ParametersNode_;
    //! The parameters node parsed into the registered static-parameters type (see
    //! TRegistry::ParseProcessFunctionParameters); null when no processing function is named.
    const NYTree::TYsonStructPtr ParametersObject_;
    const THashMap<TResourceId, IResourcePtr> StaticResources_;
    const NProfiling::TProfiler Profiler_;
    const NHttp::IClientPtr HttpClient_;
    const NHttp::IClientPtr HttpsClient_;
    const IComputationTracerPtr Tracer_;
    //! Returns the runtime context of the function brought up to the current epoch.
    const TCallback<IRuntimeContextPtr()> ResultHandlerContextProvider_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
