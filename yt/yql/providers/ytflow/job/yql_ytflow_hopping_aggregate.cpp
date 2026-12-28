#include "yql_ytflow_stateful_aggregate.h"

#include <yt/yt/flow/library/cpp/common/registry.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>

#include <optional>


namespace NYql::NYtflow {

namespace {

struct THoppingAggregateParameters
    : public TCommonAggregateParameters
{
    ui64 Interval;
    ui64 Delay;

    REGISTER_YSON_STRUCT(THoppingAggregateParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("interval", &TThis::Interval);
        registrar.Parameter("delay", &TThis::Delay);
    }
};

struct TAggregationState
    : public NYT::NYTree::TYsonStruct
{
    std::optional<TString> Frames;
    std::optional<ui64> Version;
    std::optional<ui64> FormatVersion;

    REGISTER_YSON_STRUCT(TAggregationState);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("frames", &TThis::Frames)
            .Default();

        registrar.Parameter("version", &TThis::Version)
            .Default(0);

        registrar.Parameter("format_version", &TThis::FormatVersion)
            .Default(0);
    }
};

} // anonymous namespace

class THoppingAggregate
    : public TStatefulAggregateBase<TAggregationState>
{
    using TBase = TStatefulAggregateBase<TAggregationState>;

public:
    YT_FLOW_EXTEND_PARAMETERS(THoppingAggregateParameters, TBase);

    THoppingAggregate(
        NYT::NFlow::TComputationContextPtr context,
        NYT::NFlow::TDynamicComputationContextPtr dynamicContext)

        : TBase(std::move(context), std::move(dynamicContext))
    {
        const auto& parameters = GetParameters();

        TriggerTimestampToFrameStartDelta = TDuration::MicroSeconds(
            parameters->Interval + parameters->Delay)
            .Seconds();
    }

protected:
    TPostprocessGraphFactory GetPostprocessGraphFactory() const override
    {
        return &CreateHoppingPostprocessComputationGraphWithCodecs;
    }

    NYT::NFlow::TStateName GetAggregationStateName() const override
    {
        return "aggregation_state";
    }

    std::optional<TString>& GetStateData(TAggregationState& state) override
    {
        return state.Frames;
    }

    ui64 GetPostprocessInputTime(const NYT::NFlow::TTimer& timer) const override
    {
        return TDuration::Seconds(
            timer.TriggerTimestamp.Underlying() - TriggerTimestampToFrameStartDelta)
            .MicroSeconds();
    }

    bool CanProcessTimer(const TAggregationState& state) const override
    {
        YT_VERIFY(
            state.Frames,
            "Unexpected empty per-key aggregation state on timer trigger");
        return true;
    }

private:
    ui64 TriggerTimestampToFrameStartDelta = 0;
};

YT_FLOW_DEFINE_COMPUTATION(THoppingAggregate);

} // namespace NYql::NYtflow
