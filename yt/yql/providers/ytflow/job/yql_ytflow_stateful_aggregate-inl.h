#ifndef YQL_YTFLOW_STATEFUL_AGGREGATE_INL_H_
#error "Direct inclusion of this file is not allowed, include yql_ytflow_stateful_aggregate.h"
// For the sake of sane code completion.
#include "yql_ytflow_stateful_aggregate.h"
#endif

#include "yql_ytflow_message_holder.h"
#include "yql_ytflow_utils.h"

#include <yt/yql/providers/ytflow/common/yql_ytflow_constants.h>

#include <yql/essentials/minikql/mkql_terminator.h>

#include <yql/essentials/minikql/runtime_settings/runtime_settings.h>
#include <yql/essentials/minikql/runtime_settings/runtime_settings_serialization.h>

#include <yql/essentials/utils/yql_panic.h>

#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <util/datetime/base.h>

#include <util/generic/vector.h>

#include <utility>
#include <vector>


namespace NYql::NYtflow {

template <class TState>
TStatefulAggregateBase<TState>::TStatefulAggregateBase(
    NYT::NFlow::TComputationContextPtr context,
    NYT::NFlow::TDynamicComputationContextPtr dynamicContext)
    : NYT::NFlow::TTransformComputation(std::move(context), std::move(dynamicContext))
    , CpuToVCpuFactor(TryGetCpuToVCpuFactor())
    , ProcessCpuTimeCounter(GetContext()->Profiler.TimeCounter("/custom/process/cpu_time"))
    , ProcessVCpuTimeCounter(GetContext()->Profiler.TimeCounter("/custom/process/vcpu_time"))
    , ProcessCpuVCpuTimeCounter(
        ProcessCpuTimeCounter, ProcessVCpuTimeCounter, CpuToVCpuFactor)
    , InputMessagesCounter(GetContext()->Profiler.Counter("/custom/process/input_messages"))
    , OutputMessagesCounter(GetContext()->Profiler.Counter("/custom/process/output_messages"))
{ }

template <class TState>
void TStatefulAggregateBase<TState>::DoInit(NYT::NFlow::IJobInitContextPtr initContext)
{
    NKikimr::NMiniKQL::TThrowingBindTerminator bindTerminator;

    const auto& inputStreamIds = GetSpec()->InputStreamIds;
    YQL_ENSURE(inputStreamIds.size() == 1);

    const auto& streamSpecStorage = GetContext()->StreamSpecStorage;

    auto sourceSchema = streamSpecStorage->GetSchema(*inputStreamIds.begin());

    const auto& parameters = GetParameters();

    auto outputInfosByOutputIndex = BuildOutputInfosByOutputIndex(
        parameters->OutputIndicesByOutputStreamId,
        *streamSpecStorage);

    auto runtimeSettings = parameters->RuntimeSettings.empty()
        ? MakeRuntimeSettings()
        : CreateRuntimeSettingsFromString(parameters->RuntimeSettings);

    auto updateStateResources = ResolveComputationGraphResources(
        GetContext()->StaticResources,
        UpdateStateComputationPatternResourceAlias);
    auto postprocessResources = ResolveComputationGraphResources(
        GetContext()->StaticResources,
        PostprocessComputationPatternResourceAlias);

    UpdateStateComputationGraphWithCodecs = CreateUpdateStateComputationGraphWithCodecs(
        parameters->UpdateStateLambdaFile,
        parameters->UdfPaths,
        parameters->LangVersion,
        parameters->OptLLVM,
        runtimeSettings,
        std::move(sourceSchema),
        GetContext()->Profiler,
        GetContext()->ConverterCache,
        std::move(updateStateResources));

    const auto createPostprocessGraph = GetPostprocessGraphFactory();
    PostprocessComputationGraphWithCodecs = createPostprocessGraph(
        parameters->PostprocessLambdaFile,
        std::move(outputInfosByOutputIndex),
        parameters->UdfPaths,
        parameters->LangVersion,
        parameters->OptLLVM,
        std::move(runtimeSettings),
        GetContext()->Profiler,
        GetContext()->ConverterCache,
        std::move(postprocessResources));

    initContext->InitClient(AggregationStateClient, GetAggregationStateName());
}

template <class TState>
void TStatefulAggregateBase<TState>::DoProcessKey(
    NYT::NFlow::IInputContextPtr input,
    NYT::NFlow::IOutputCollectorPtr output)
{
    auto processGuard = TSimpleTimingGuard(ProcessCpuVCpuTimeCounter);

    NKikimr::NMiniKQL::TThrowingBindTerminator bindTerminator;

    std::vector<TMessageHolder> messageHolders;
    messageHolders.reserve(input->GetMessages().size());

    const auto& messages = input->GetMessages();

    for (const auto& message : messages) {
        messageHolders.emplace_back(message);
    }

    InputMessagesCounter.Increment(messages.size());

    if (!messageHolders.empty()) {
        const auto& key = messages.front()->Key;

        auto aggregationState = AggregationStateClient.GetState(key);
        auto& stateData = GetStateData(*aggregationState);
        const bool hasPreviousAggregationState = stateData.has_value();

        auto inputWatermark = GetEpochInputEventWatermark().Underlying();
        auto inputWatermarkMicroseconds = TDuration::Seconds(inputWatermark).MicroSeconds();

        UpdateStateComputationGraphWithCodecs->SetInput(
            messageHolders,
            stateData,
            inputWatermarkMicroseconds);

        auto updateStateOutput = UpdateStateComputationGraphWithCodecs->GetOutput();

        UpdateStateComputationGraphWithCodecs->ResetInput();

        if (!hasPreviousAggregationState && updateStateOutput.TimerInfos.empty()) {
            aggregationState.Clear();
        } else {
            stateData = std::move(updateStateOutput.State);
        }

        for (const auto& timerInfo : updateStateOutput.TimerInfos) {
            output->AddTimer(
                NYT::NFlow::TSystemTimestamp(timerInfo.TriggerTimestamp),
                NYT::NFlow::TSystemTimestamp(timerInfo.EventTimestamp));
        }
    }

    for (const auto& timer : input->GetTimers()) {
        DoProcessTimer(*timer, output->SetParents({}, {timer}, {}));
    }
}

template <class TState>
void TStatefulAggregateBase<TState>::DoProcessTimer(
    const NYT::NFlow::TTimer& timer,
    NYT::NFlow::IOutputCollectorPtr output)
{
    auto processGuard = TSimpleTimingGuard(ProcessCpuVCpuTimeCounter);

    NKikimr::NMiniKQL::TThrowingBindTerminator bindTerminator;

    auto aggregationState = AggregationStateClient.GetState(timer.Key);

    if (!CanProcessTimer(*aggregationState)) {
        return;
    }

    auto& stateData = GetStateData(*aggregationState);
    PostprocessComputationGraphWithCodecs->SetInput(
        timer.Key,
        *stateData,
        GetPostprocessInputTime(timer));

    auto postprocessOutput = PostprocessComputationGraphWithCodecs->GetOutput();

    PostprocessComputationGraphWithCodecs->ResetInput();

    OutputMessagesCounter.Increment(postprocessOutput.Messages.size());

    for (auto& message : postprocessOutput.Messages) {
        output->AddMessage(std::move(message));
    }

    for (const auto& timerInfo : postprocessOutput.TimerInfos) {
        output->AddTimer(
            NYT::NFlow::TSystemTimestamp(timerInfo.TriggerTimestamp),
            NYT::NFlow::TSystemTimestamp(timerInfo.EventTimestamp));
    }

    if (postprocessOutput.CleanupState) {
        aggregationState.Clear();
    } else {
        stateData = std::move(postprocessOutput.State);
    }
}

} // namespace NYql::NYtflow
