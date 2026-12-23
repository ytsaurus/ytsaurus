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

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/system/guard.h>

#include <memory>
#include <optional>
#include <utility>


namespace NYql::NYtflow::NPrivate {

constexpr TStringBuf YtflowInputKeyCallableName = "YtflowInputKey";
constexpr TStringBuf YtflowInputStateCallableName = "YtflowInputState";
constexpr TStringBuf YtflowInputMaxHopStartTimeCallableName = "YtflowInputMaxHopStartTime";

class TPostprocessComputationGraphWithCodecs
    : public TComputationGraphWithCodecsBase
    , public IPostprocessComputationGraphWithCodecs
{
public:
    TPostprocessComputationGraphWithCodecs(
        TString lambdaFile,
        THashMap<ui32, TOutputInfo> outputInfosByOutputIndex,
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
    {
        auto guard = Guard(Alloc);

        InitCodecs(std::move(outputInfosByOutputIndex));

        SetupProcessing();
    }

public:
    void SetInput(
        const NYT::NFlow::TKey& key,
        TString state,
        ui64 maxHopStartTime) override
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

        MaxHopStartTimeNode->SetValue(
            ComputationGraph->GetContext(),
            NYql::NUdf::TUnboxedValuePod(maxHopStartTime));
    }

    TPostprocessOutput GetOutput() override
    {
        auto guard = Guard(Alloc);

        auto outputValue = ComputationGraph->GetValue();

        // TODO(ngc224): add validation for element count
        auto streamValue = outputValue.GetElement(0);
        auto stateValue = outputValue.GetElement(1);
        auto cleanupStateValue = outputValue.GetElement(2);

        TPostprocessOutput output;
        output.CleanupState = cleanupStateValue.Get<bool>();

        FetchMessages(streamValue, output.Messages);

        {
            auto outputCodecGuard = TSimpleTimingGuard(OutputCodecCpuVCpuTimeCounter);

            auto unversionedValue = StateOutputCodec->Convert(stateValue);

            YQL_ENSURE(unversionedValue.Type == NYT::NTableClient::EValueType::Composite);

            output.State = TString(unversionedValue.AsStringBuf());
        }

        StateRowBuffer->Clear();

        return output;
    }

    void ResetInput() override {
        CheckConsumedLinear();
    }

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

            OutputMessageWriter->Write(std::move(item), messages);
        }
    }

    void InitCodecs(THashMap<ui32, TOutputInfo> outputInfosByOutputIndex) {
        MKQL_ENSURE(
            OutputType->IsTuple(),
            "Unexpected output type: " << OutputType->GetKindAsStr());

        auto outputElements = static_cast<
            const NKikimr::NMiniKQL::TTupleType*>(OutputType)->GetElements();
        MKQL_ENSURE(
            outputElements.size() == 3,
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
            streamItemType,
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
        MaxHopStartTimeNode = YtflowInputNodes.at(
            TString(YtflowInputMaxHopStartTimeCallableName));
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
    NKikimr::NMiniKQL::IComputationExternalNode* MaxHopStartTimeNode = nullptr;
};

} // namespace NYql::NYtflow::NPrivate

namespace NYql::NYtflow {

THolder<IPostprocessComputationGraphWithCodecs> CreatePostprocessComputationGraphWithCodecs(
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
    return MakeHolder<NPrivate::TPostprocessComputationGraphWithCodecs>(
        std::move(lambdaFile),
        std::move(outputInfosByOutputIndex),
        std::move(udfPaths),
        langVersion,
        std::move(optLLVM),
        std::move(runtimeSettings),
        std::move(profiler),
        std::move(converterCache),
        std::move(resources));
}

} // namespace NYql::NYtflow
