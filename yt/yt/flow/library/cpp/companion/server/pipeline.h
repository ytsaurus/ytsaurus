#pragma once

#include "public.h"

#include "batch_processor.h"
#include "ordered_source.h"

#include <yt/yt/flow/library/cpp/common/registry.h>

#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>

#include <yt/yt/core/yson/string.h>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

//! Build-phase registry of the computations hosted by a companion binary.
//! Populate before starting the server; the server only reads it afterwards.
class TPipeline
{
public:
    //! Declares a hosted transform computation and registers |TFunction| (with
    //! its parameter schemas) in the process-function registry, replacing
    //! YT_FLOW_DEFINE_PROCESS_FUNCTION in companion binaries. The spec still
    //! selects the function per job via |processing_function|; extra functions
    //! can be registered with the macro. Throws on duplicate computation id.
    template <
        class TFunction,
        class TStaticParameters = TEmptyProcessFunctionParameters,
        class TDynamicParameters = TEmptyProcessFunctionParameters>
    void AddTransform(TComputationId computationId);

    //! Declares a hosted source computation; see #AddTransform.
    template <
        class TFunction,
        class TStaticParameters = TEmptyProcessFunctionParameters,
        class TDynamicParameters = TEmptyProcessFunctionParameters>
    void AddSource(TComputationId computationId);

    //! Registers a factory whose connector class is named by ordered source RPCs.
    //! The factory may be invoked concurrently.
    void AddOrderedSource(std::string connectorClass, TOrderedSourceFactory factory);

    const TOrderedSourceFactory* FindOrderedSourceFactory(const std::string& connectorClass) const;

    //! Declares a hosted companion resource class and registers it in the
    //! resource registry, replacing YT_FLOW_DEFINE_RESOURCE in companion
    //! binaries. Resource ids are not declared here: the "init" command names
    //! the class per resource id via |companion_resource_class| in the spec's
    //! parameters, and the resource store creates the instances.
    template <class TResource>
    void AddResource();

    //! SDK batch processors cannot share a pipeline with #AddTransform or #AddSource.
    void AddBatchProcessor(
        TComputationId computationId,
        ECompanionComputationType type,
        TJobBatchProcessorFactory factory);

    TJobBatchProcessor CreateBatchProcessor(
        const TJobId& jobId,
        const TComputationId& computationId,
        const NProto::NCompanion::TJobInfo& jobInfo) const;

    const THashMap<TComputationId, ECompanionComputationType>& GetComputations() const;
    bool HasComputation(const TComputationId& computationId) const;

    //! Class names declared via #AddResource; only they may be instantiated
    //! by the "init" resource command.
    const THashSet<std::string>& GetResourceClassNames() const;

    NCompanion::TCompanionInfoPtr BuildCompanionInfo() const;
    //! Static CompanionInfo RPC payload for this process.
    NYson::TYsonString BuildCompanionInfoPayload() const;

private:
    template <class TFunction, class TStaticParameters, class TDynamicParameters>
    void RegisterFunction();

    void ValidateRegistration(bool batchProcessor) const;
    void Add(TComputationId computationId, ECompanionComputationType type);

    THashMap<TComputationId, ECompanionComputationType> Computations_;
    THashMap<TComputationId, TJobBatchProcessorFactory> BatchProcessorFactories_;
    THashSet<std::string> ResourceClassNames_;
    THashMap<std::string, TOrderedSourceFactory> OrderedSourceFactories_;
};

} // namespace NYT::NFlow::NCompanionServer

#define PIPELINE_INL_H_
#include "pipeline-inl.h"
#undef PIPELINE_INL_H_
