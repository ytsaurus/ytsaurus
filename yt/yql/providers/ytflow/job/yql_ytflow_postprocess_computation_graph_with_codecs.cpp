#include "yql_ytflow_postprocess_computation_graph_with_codecs.h"
#include "yql_ytflow_computation_graph_with_codecs_base.h"
#include "yql_ytflow_output_message_writer.h"
#include "yql_ytflow_timing_guard.h"
#include "yql_ytflow_utils.h"

#include <yt/yql/providers/yt/mkql_ytflow/yql_yt_ytflow_schema.h>
#include <yt/yql/providers/ytflow/codec/yql_ytflow_input_codec.h>
#include <yt/yql/providers/ytflow/codec/yql_ytflow_output_codec.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/core/profiling/timing.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>

#include <util/datetime/base.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/system/guard.h>

#include <memory>
#include <optional>
#include <utility>


namespace NYql::NYtflow::NPrivate {

constexpr TStringBuf YtflowInputKeyCallableName = "YtflowInputKey";
constexpr TStringBuf YtflowInputStateCallableName = "YtflowInputState";
constexpr TStringBuf YtflowInputTimeCallableName = "YtflowInputTime";

class TPostprocessComputationGraphWithCodecsBase
    : public TComputationGraphWithCodecsBase
    , public IPostprocessComputationGraphWithCodecs
{
public:
    TPostprocessComputationGraphWithCodecsBase(
        TString lambdaFile,
        TVector<TString> udfPaths,
        TLangVersion langVersion,
        TString optLLVM,
        NYql::TRuntimeSettings::TConstPtr runtimeSettings,
        NYT::NProfiling::TProfiler profiler,
        NYT::NFlow::IPayloadConverterCachePtr converterCache,
        TComputationGraphResources resources)
        : TComputationGraphWithCodecsBase(
            std::move(lambdaFile),
            std::move(udfPaths),
            langVersion,
            std::move(optLLVM),
            std::move(runtimeSettings),
            std::move(resources),
            profiler)
        , ConverterCache(std::move(converterCache))
        , Profiler(std::move(profiler))
        , CpuToVcpuFactor(TryGetCpuToVCpuFactor())
        // TODO(ngc224): check whether so-named metrics do clash
        , OutputCodecCpuTimeCounter(Profiler.TimeCounter("/custom/output_codec/cpu_time"))
        , OutputCodecVCpuTimeCounter(Profiler.TimeCounter("/custom/output_codec/vcpu_time"))
        , OutputCodecCpuVCpuTimeCounter(
            OutputCodecCpuTimeCounter, OutputCodecVCpuTimeCounter, CpuToVcpuFactor)
    { }

    void Init(THashMap<ui32, TOutputInfo> outputInfosByOutputIndex)
    {
        auto guard = Guard(Alloc);

        InitCodecs(std::move(outputInfosByOutputIndex));

        SetupProcessing();
    }

public:
    void SetInput(
        const NYT::NFlow::TKey& key,
        TString state,
        ui64 inputTime) final
    {
        auto guard = Guard(Alloc);

        if (KeyNode) {
            const auto& compositeKey = key.Underlying().Elements();

            KeyNode->SetValue(
                ComputationGraph->GetContext(),
                // First key item is hash, hence slicing is needed.
                ConvertKey(compositeKey.Slice(1, compositeKey.Size())));
        }

        auto stateValue = NYT::NTableClient::MakeUnversionedCompositeValue(state);

        StateNode->SetValue(
            ComputationGraph->GetContext(),
            StateInputCodec->Convert(stateValue));

        TimeNode->SetValue(
            ComputationGraph->GetContext(),
            NYql::NUdf::TUnboxedValuePod(inputTime));
    }

    TPostprocessOutput GetOutput() final
    {
        auto guard = Guard(Alloc);

        auto outputValue = ComputationGraph->GetValue();

        // TODO(ngc224): add validation for element count
        auto streamValue = outputValue.GetElement(0);
        auto stateValue = outputValue.GetElement(1);
        auto cleanupStateValue = outputValue.GetElement(2);
        auto timersValue = outputValue.GetElement(3);

        TPostprocessOutput output;
        output.CleanupState = cleanupStateValue.Get<bool>();

        auto timers = timersValue.GetListIterator();
        NKikimr::NUdf::TUnboxedValue timer;
        while (timers.Next(timer)) {
            output.TimerInfos.push_back({
                .TriggerTimestamp = TDuration::MicroSeconds(timer.GetElement(0).Get<ui64>()).Seconds(),
                .EventTimestamp = TDuration::MicroSeconds(timer.GetElement(1).Get<ui64>()).Seconds(),
            });
        }

        FetchMessages(std::move(streamValue), output.Messages);

        {
            auto outputCodecGuard = TSimpleTimingGuard(OutputCodecCpuVCpuTimeCounter);

            auto unversionedValue = StateOutputCodec->Convert(stateValue);

            YQL_ENSURE(unversionedValue.Type == NYT::NTableClient::EValueType::Composite);

            output.State = TString(unversionedValue.AsStringBuf());
        }

        StateRowBuffer->Clear();

        return output;
    }

    void ResetInput() final {
        CheckConsumedLinear();
    }

protected:
    virtual const NKikimr::NMiniKQL::TType* GetOutputItemType(
        const NKikimr::NMiniKQL::TType* streamItemType) const = 0;

    virtual void WriteMessages(
        NUdf::TUnboxedValue item,
        TOutputMessageWriter* writer,
        TVector<NYT::NFlow::TMessage>& messages) const = 0;

private:
    NYql::NUdf::TUnboxedValue ConvertKey(
        NYT::NTableClient::TUnversionedValueRange compositeKey)
    {
        if (compositeKey.Size() == 1) {
            return KeyInputCodec->Convert(compositeKey.Front());
        }

        return KeyInputCodec->Convert(compositeKey);
    }

    void FetchMessages(
        NYql::NUdf::TUnboxedValue streamValue,
        TVector<NYT::NFlow::TMessage>& messages)
    {
        NYql::NUdf::TUnboxedValue item;

        while (true) {
            auto status = streamValue.Fetch(item);
            MKQL_ENSURE(status != NKikimr::NUdf::EFetchStatus::Yield,
                "Unexpected fetch status: " << status);

            if (status == NKikimr::NUdf::EFetchStatus::Finish) {
                break;
            }

            WriteMessages(std::move(item), OutputMessageWriter.Get(), messages);
        }
    }

    void InitCodecs(THashMap<ui32, TOutputInfo> outputInfosByOutputIndex) {
        MKQL_ENSURE(
            OutputType->IsTuple(),
            "Unexpected output type: " << OutputType->GetKindAsStr());

        auto outputElements = static_cast<
            const NKikimr::NMiniKQL::TTupleType*>(OutputType)->GetElements();
        MKQL_ENSURE(
            outputElements.size() == 4,
            "Unexpected output type element count: " << outputElements.size());

        const auto* streamType = outputElements.at(0);
        MKQL_ENSURE(
            streamType->IsStream(),
            "Unexpected output messages type: " << streamType->GetKindAsStr());

        const auto* streamItemType = static_cast<
            const NKikimr::NMiniKQL::TStreamType*>(streamType)->GetItemType();

        if (auto it = InputTypes.find(TString(YtflowInputKeyCallableName)); it != InputTypes.end()) {
            const auto* keyType = it->second;
            KeyInputCodec = CreateValueInputCodec(
                keyType,
                ConvertType(keyType),
                NYql::NYtflow::NCodec::TConvertOptions().WithAllowExtraYtFields(true));
        }

        const auto* stateType = InputTypes.at(TString(YtflowInputStateCallableName));

        StateInputCodec = CreateValueInputCodec(
            stateType,
            ConvertType(stateType),
            NYql::NYtflow::NCodec::TConvertOptions().WithAllowExtraYtFields(true));

        OutputMessageWriter = MakeHolder<TOutputMessageWriter>(
            GetOutputItemType(streamItemType),
            std::move(outputInfosByOutputIndex),
            Profiler);

        StateRowBuffer = NYT::New<NYT::NTableClient::TRowBuffer>();
        StateOutputCodec = CreateValueOutputCodec(
            stateType,
            ConvertType(stateType),
            StateRowBuffer,
            NYql::NYtflow::NCodec::TConvertOptions().WithAllowExtraYtFields(true));
    }

    void SetupProcessing() {
        if (auto it = YtflowInputNodes.find(TString(YtflowInputKeyCallableName)); it != YtflowInputNodes.end()) {
            KeyNode = it->second;
        }
        StateNode = YtflowInputNodes.at(TString(YtflowInputStateCallableName));
        TimeNode = YtflowInputNodes.at(TString(YtflowInputTimeCallableName));
    }

private:
    NYT::NFlow::IPayloadConverterCachePtr ConverterCache;
    NYT::NProfiling::TProfiler Profiler;

    std::optional<double> CpuToVcpuFactor;

    NYT::NProfiling::TTimeCounter OutputCodecCpuTimeCounter;
    NYT::NProfiling::TTimeCounter OutputCodecVCpuTimeCounter;
    TCpuVCpuTimeCounter OutputCodecCpuVCpuTimeCounter;

    THolder<NYql::NYtflow::NCodec::IValueInputCodec> KeyInputCodec;
    THolder<NYql::NYtflow::NCodec::IValueInputCodec> StateInputCodec;
    THolder<TOutputMessageWriter> OutputMessageWriter;
    THolder<NYql::NYtflow::NCodec::IValueOutputCodec> StateOutputCodec;
    NYT::NTableClient::TRowBufferPtr StateRowBuffer;

    NKikimr::NMiniKQL::IComputationExternalNode* KeyNode = nullptr;
    NKikimr::NMiniKQL::IComputationExternalNode* StateNode = nullptr;
    NKikimr::NMiniKQL::IComputationExternalNode* TimeNode = nullptr;
};

class THoppingPostprocessComputationGraphWithCodecs final
    : public TPostprocessComputationGraphWithCodecsBase
{
public:
    using TPostprocessComputationGraphWithCodecsBase::TPostprocessComputationGraphWithCodecsBase;

private:
    const NKikimr::NMiniKQL::TType* GetOutputItemType(
        const NKikimr::NMiniKQL::TType* streamItemType) const override
    {
        return streamItemType;
    }

    void WriteMessages(
        NUdf::TUnboxedValue item,
        TOutputMessageWriter* writer,
        TVector<NYT::NFlow::TMessage>& messages) const override
    {
        writer->Write(std::move(item), messages);
    }
};

class TSessionPostprocessComputationGraphWithCodecs final
    : public TPostprocessComputationGraphWithCodecsBase
{
public:
    using TPostprocessComputationGraphWithCodecsBase::TPostprocessComputationGraphWithCodecsBase;

private:
    const NKikimr::NMiniKQL::TType* GetOutputItemType(
        const NKikimr::NMiniKQL::TType* streamItemType) const override
    {
        using namespace NKikimr::NMiniKQL;

        MKQL_ENSURE(streamItemType->IsTuple(), "Expected output row and event timestamp");

        const auto elements = static_cast<const TTupleType*>(streamItemType)->GetElements();
        MKQL_ENSURE(elements.size() == 2, "Expected output row and event timestamp");

        const auto* timestampType = elements[1];
        MKQL_ENSURE(
            timestampType->IsData() &&
                static_cast<const TDataType*>(timestampType)->GetSchemeType() == NUdf::TDataType<NUdf::TTimestamp>::Id,
            "Unexpected output event timestamp type");

        return elements[0];
    }

    void WriteMessages(
        NUdf::TUnboxedValue item,
        TOutputMessageWriter* writer,
        TVector<NYT::NFlow::TMessage>& messages) const override
    {
        const auto eventTimestampMicroseconds = item.GetElement(1).Get<ui64>();
        const auto eventTimestamp = TDuration::MicroSeconds(eventTimestampMicroseconds).Seconds();
        writer->Write(item.GetElement(0), NYT::NFlow::TSystemTimestamp(eventTimestamp), messages);
    }
};

} // namespace NYql::NYtflow::NPrivate

namespace NYql::NYtflow {

THolder<IPostprocessComputationGraphWithCodecs> CreateHoppingPostprocessComputationGraphWithCodecs(
    TString lambdaFile,
    THashMap<ui32, TOutputInfo> outputInfosByOutputIndex,
    TVector<TString> udfPaths,
    TLangVersion langVersion,
    TString optLLVM,
    NYql::TRuntimeSettings::TConstPtr runtimeSettings,
    NYT::NProfiling::TProfiler profiler,
    NYT::NFlow::IPayloadConverterCachePtr converterCache,
    TComputationGraphResources resources)
{
    auto graph = MakeHolder<NPrivate::THoppingPostprocessComputationGraphWithCodecs>(
        std::move(lambdaFile),
        std::move(udfPaths),
        langVersion,
        std::move(optLLVM),
        std::move(runtimeSettings),
        std::move(profiler),
        std::move(converterCache),
        std::move(resources));
    graph->Init(std::move(outputInfosByOutputIndex));
    return graph;
}

THolder<IPostprocessComputationGraphWithCodecs> CreateSessionPostprocessComputationGraphWithCodecs(
    TString lambdaFile,
    THashMap<ui32, TOutputInfo> outputInfosByOutputIndex,
    TVector<TString> udfPaths,
    TLangVersion langVersion,
    TString optLLVM,
    NYql::TRuntimeSettings::TConstPtr runtimeSettings,
    NYT::NProfiling::TProfiler profiler,
    NYT::NFlow::IPayloadConverterCachePtr converterCache,
    TComputationGraphResources resources)
{
    auto graph = MakeHolder<NPrivate::TSessionPostprocessComputationGraphWithCodecs>(
        std::move(lambdaFile),
        std::move(udfPaths),
        langVersion,
        std::move(optLLVM),
        std::move(runtimeSettings),
        std::move(profiler),
        std::move(converterCache),
        std::move(resources));
    graph->Init(std::move(outputInfosByOutputIndex));
    return graph;
}

} // namespace NYql::NYtflow
