#include "yql_ytflow_stateful_aggregate.h"

#include <yt/yt/flow/library/cpp/common/registry.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>

#include <optional>


namespace NYql::NYtflow {

namespace {

struct TSessionAggregationState
    : public NYT::NYTree::TYsonStruct
{
    std::optional<TString> Sessions;
    ui64 FormatVersion;

    REGISTER_YSON_STRUCT(TSessionAggregationState);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("sessions", &TThis::Sessions)
            .Default();

        registrar.Parameter("format_version", &TThis::FormatVersion)
            .Default(0);
    }
};

} // anonymous namespace

class TSessionAggregate
    : public TStatefulAggregateBase<TSessionAggregationState>
{
    using TBase = TStatefulAggregateBase<TSessionAggregationState>;

public:
    using TBase::TBase;

protected:
    TPostprocessGraphFactory GetPostprocessGraphFactory() const override
    {
        return &CreateSessionPostprocessComputationGraphWithCodecs;
    }

    NYT::NFlow::TStateName GetAggregationStateName() const override
    {
        return "session_aggregation_state";
    }

    std::optional<TString>& GetStateData(TSessionAggregationState& state) override
    {
        return state.Sessions;
    }

    ui64 GetPostprocessInputTime(const NYT::NFlow::TTimer& timer) const override
    {
        return TDuration::Seconds(timer.TriggerTimestamp.Underlying()).MicroSeconds();
    }

    bool CanProcessTimer(const TSessionAggregationState& state) const override
    {
        return state.Sessions.has_value();
    }
};

YT_FLOW_DEFINE_COMPUTATION(TSessionAggregate);

} // namespace NYql::NYtflow
