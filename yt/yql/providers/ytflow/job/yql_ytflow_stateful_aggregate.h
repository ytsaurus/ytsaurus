#pragma once

#include "yql_ytflow_update_state_computation_graph_with_codecs.h"
#include "yql_ytflow_postprocess_computation_graph_with_codecs.h"
#include "yql_ytflow_common_parameters.h"
#include "yql_ytflow_timing_guard.h"

#include <yt/yt/flow/library/cpp/computation/transform_computation.h>

#include <util/generic/string.h>

#include <optional>


namespace NYql::NYtflow {

template <class TState>
class TStatefulAggregateBase
    : public NYT::NFlow::TTransformComputation
{
public:
    YT_FLOW_EXTEND_PARAMETERS(TCommonAggregateParameters);

    TStatefulAggregateBase(
        NYT::NFlow::TComputationContextPtr context,
        NYT::NFlow::TDynamicComputationContextPtr dynamicContext);

public:
    void DoInit(NYT::NFlow::IJobInitContextPtr initContext) final;

    void DoProcessKey(
        NYT::NFlow::IInputContextPtr input,
        NYT::NFlow::IOutputCollectorPtr output) final;

    void DoProcessTimer(
        const NYT::NFlow::TTimer& timer,
        NYT::NFlow::IOutputCollectorPtr output) final;

protected:
    virtual TPostprocessGraphFactory GetPostprocessGraphFactory() const = 0;
    virtual NYT::NFlow::TStateName GetAggregationStateName() const = 0;

    // Returns the serialized aggregation payload in the persisted state.
    virtual std::optional<TString>& GetStateData(TState& state) = 0;

    // Returns the time passed to the postprocess lambda, in microseconds.
    virtual ui64 GetPostprocessInputTime(const NYT::NFlow::TTimer& timer) const = 0;

    // Returns false for timers that should be ignored in the current state.
    virtual bool CanProcessTimer(const TState& state) const = 0;

private:
    THolder<IUpdateStateComputationGraphWithCodecs> UpdateStateComputationGraphWithCodecs;
    THolder<IPostprocessComputationGraphWithCodecs> PostprocessComputationGraphWithCodecs;

    NYT::NFlow::TMutableStateKeyClient<TState> AggregationStateClient;

    std::optional<double> CpuToVCpuFactor;

    NYT::NProfiling::TTimeCounter ProcessCpuTimeCounter;
    NYT::NProfiling::TTimeCounter ProcessVCpuTimeCounter;
    TCpuVCpuTimeCounter ProcessCpuVCpuTimeCounter;

    NYT::NProfiling::TCounter InputMessagesCounter;
    NYT::NProfiling::TCounter OutputMessagesCounter;
};

} // namespace NYql::NYtflow

#define YQL_YTFLOW_STATEFUL_AGGREGATE_INL_H_
#include "yql_ytflow_stateful_aggregate-inl.h"
#undef YQL_YTFLOW_STATEFUL_AGGREGATE_INL_H_
