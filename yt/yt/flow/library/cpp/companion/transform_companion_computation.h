#pragma once

#include "companion_computation_base.h"
#include "public.h"

#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>

#include <yt/yt/flow/library/cpp/common/companion_state_adapter.h>

#include <yt/yt/flow/library/cpp/computation/computation_base.h>
#include <yt/yt/flow/library/cpp/computation/job_state/job_init_context.h>
#include <yt/yt/flow/library/cpp/computation/public.h>
#include <yt/yt/flow/library/cpp/computation/transform_computation.h>

#include <yt/yt/flow/library/cpp/computation/job_state/state_manager.h>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

struct TCompanionParameters
    : public TCompanionComputationBaseAdapter<TTransformComputation>::TParameters
{
    std::optional<THashSet<TStateName>> InternalStates;

    REGISTER_YSON_STRUCT(TCompanionParameters);

    static void Register(TRegistrar registrar);
};

struct TCompanionDynamicParameters
    : public TTransformComputation::TDynamicParameters
{
    REGISTER_YSON_STRUCT(TCompanionDynamicParameters);

    static void Register(TRegistrar registrar);
};

class TTransformCompanionComputation
    : public TCompanionComputationBaseAdapter<TTransformComputation>
{
public:
    TTransformCompanionComputation(
        TComputationContextPtr context,
        TDynamicComputationContextPtr dynamicContext);

    YT_FLOW_EXTEND_PARAMETERS(TCompanionParameters);
    YT_FLOW_EXTEND_DYNAMIC_PARAMETERS(TCompanionDynamicParameters);

    YT_FLOW_EXTEND_SPEC_VALIDATION(ValidateSpec);

    static void ValidateSpec(const TComputationSpec& spec, const TSpecValidationContext& context);

    //! Adds the epoch watermarks of the input and timer streams to |request|.
    static void AddWatermarks(
        const TCompanionProcessRequestPtr& request,
        const TComputationSpec& spec,
        const TWatermarkStatePtr& watermarkState);

    void DoInit(IJobInitContextPtr initContext) final;

    void DoProcess(IInputContextPtr input, IOutputCollectorPtr output) final;

private:
    THashMap<TStateName, TMutableStateKeyClient<TCompanionState>> InternalStateClients_;
    THashMap<TStateName, ICompanionStateAdapterPtr> ExternalStateAdapters_;
    THashMap<TStateName, ICompanionStateAdapterPtr> JoinedStateAdapters_;
};

DEFINE_REFCOUNTED_TYPE(TTransformCompanionComputation);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
