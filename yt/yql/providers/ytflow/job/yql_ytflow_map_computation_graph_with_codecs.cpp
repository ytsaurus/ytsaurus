#include "yql_ytflow_map_computation_graph_with_codecs.h"
#include "yql_ytflow_computation_pattern_resource.h"
#include "yql_ytflow_output_message_writer.h"
#include "yql_ytflow_stream_value.h"
#include "yql_ytflow_timing_guard.h"
#include "yql_ytflow_utils.h"

#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/defs.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/public/udf/udf_value.h>

#include <yt/yql/providers/ytflow/codec/yql_ytflow_input_codec.h>
#include <yt/yt/core/profiling/timing.h>
#include <yt/yt/flow/library/cpp/common/schema.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

#include <util/system/guard.h>

#include <optional>
#include <utility>
#include <vector>


namespace NYql::NYtflow::NPrivate {

namespace {

constexpr TStringBuf YtflowInputStreamCallableName = "YtflowInputStream";

} // namespace

class TMapComputationGraphWithCodecs
    : public TComputationGraphWithCodecsBase
    , public IMapComputationGraphWithCodecs
{
public:
    TMapComputationGraphWithCodecs(
        TString lambdaFile,
        NYT::NTableClient::TTableSchemaPtr inputSchema,
        THashMap<ui32, TOutputInfo> outputInfosByOutputIndex,
        TVector<TString> udfPaths,
        EInputMode inputMode,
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
        , InputSchema(std::move(inputSchema))
        , InputMode(inputMode)
        , ConverterCache(std::move(converterCache))
        , Profiler(std::move(profiler))
        , CpuToVcpuFactor(TryGetCpuToVCpuFactor())
        , FetchOutputCpuTimeCounter(Profiler.TimeCounter("/custom/fetch_output/cpu_time"))
        , FetchOutputVCpuTimeCounter(Profiler.TimeCounter("/custom/fetch_output/vcpu_time"))
        , FetchOutputCpuVCpuTimeCounter(
            FetchOutputCpuTimeCounter, FetchOutputVCpuTimeCounter, CpuToVcpuFactor)
    {
        auto guard = Guard(Alloc);

        InitCodecs(std::move(outputInfosByOutputIndex));

        SetupProcessing();
    }

    ~TMapComputationGraphWithCodecs()
    {
        auto guard = Guard(Alloc);

        OutputUnboxedValue.Clear();
        ValueFetcher.Reset();
    }

public:
    void SetInput(const TMessageHolder& messageHolder) override {
        MKQL_ENSURE(
            InputMode == EInputMode::SingleMessage,
            "Method is not supported for provided input mode");

        static_cast<TSingleMessageValueFetcher*>(ValueFetcher.Get())
            ->SetInput(messageHolder);
    }

    void SetInput(const std::vector<TMessageHolder>& messageHolders) override {
        MKQL_ENSURE(
            InputMode == EInputMode::MessageSequence || InputMode == EInputMode::MessageSequenceWithFinish,
            "Method is not supported for provided input mode");

        static_cast<TMessageSequenceValueFetcher*>(ValueFetcher.Get())
            ->SetInput(messageHolders);
    }

    bool FetchOutput(TVector<NYT::NFlow::TMessage>& messages) override {
        auto fetchOutputGuard = TSimpleTimingGuard(FetchOutputCpuVCpuTimeCounter);
        auto guard = Guard(Alloc);

        NYql::NUdf::TUnboxedValue unboxedValue;

        while (true) {
            auto status = OutputUnboxedValue.Fetch(unboxedValue);
            MKQL_ENSURE(status != NKikimr::NUdf::EFetchStatus::Finish,
                "Unexpected 'Finish' fetch status");

            if (status == NKikimr::NUdf::EFetchStatus::Ok) {
                break;
            }

            if (status == NKikimr::NUdf::EFetchStatus::Yield) {
                if (InputMode == EInputMode::MessageSequence &&
                    !ComputationGraph->GetFlushingMode()
                ) {
                    continue;
                }

                return false;
            }
        }

        OutputMessageWriter->Write(std::move(unboxedValue), messages);

        return true;
    }

    void ResetInput() override {
        MKQL_ENSURE(
            !ValueFetcher->HasMore(),
            "Input values are not fully consumed");

        if (InputMode == EInputMode::MessageSequence) {
            MKQL_ENSURE(ComputationGraph->GetFlushingMode(),
                "Flushing mode is set to false, some values may not be consumed");

            ComputationGraph->SetFlushingMode(false);
        }

        CheckConsumedLinear();

        StreamValue->Reset();
    }

private:
    void InitCodecs(THashMap<ui32, TOutputInfo> outputInfosByOutputIndex) {
        auto inputTypeIterator = InputTypes.find(TString(YtflowInputStreamCallableName));
        MKQL_ENSURE(inputTypeIterator != InputTypes.end(),
            "Missing input type for callable: " << YtflowInputStreamCallableName);

        const auto* inputType = inputTypeIterator->second;

        MKQL_ENSURE(
            inputType->IsStream(),
            "Unexpected input type: " << inputType->GetKindAsStr());

        auto inputItemType = static_cast<
            const NKikimr::NMiniKQL::TStreamType*>(inputType)->GetItemType();

        StreamInputCodec = CreateRowInputCodec(
            inputItemType,
            InputSchema,
            NYql::NYtflow::NCodec::TConvertOptions().WithAllowExtraYtFields(true));

        MKQL_ENSURE(
            OutputType->IsStream(),
            "Unexpected output type: " << OutputType->GetKindAsStr());

        auto outputItemType = static_cast<
            const NKikimr::NMiniKQL::TStreamType*>(OutputType)->GetItemType();

        OutputMessageWriter = MakeHolder<TOutputMessageWriter>(
            outputItemType,
            std::move(outputInfosByOutputIndex),
            Profiler);
    }

    void SetupProcessing() {
        auto inputNodeIterator =
            YtflowInputNodes.find(TString(YtflowInputStreamCallableName));

        MKQL_ENSURE(inputNodeIterator != YtflowInputNodes.end(),
            "Missing input node for callable: " << YtflowInputStreamCallableName);

        auto* ytflowInputNode = inputNodeIterator->second;

        switch (InputMode) {
        case EInputMode::SingleMessage:
            ValueFetcher = MakeHolder<TSingleMessageValueFetcher>(
                InputSchema, StreamInputCodec.Get(), Profiler, ConverterCache);

            break;

        case EInputMode::MessageSequence:
        case EInputMode::MessageSequenceWithFinish:
            ValueFetcher = MakeHolder<TMessageSequenceValueFetcher>(
                InputSchema, StreamInputCodec.Get(), Profiler, ConverterCache);

            break;
        }

        ytflowInputNode->SetValue(
            ComputationGraph->GetContext(),
            ComputationGraph->GetHolderFactory().Create<TStreamValue>(
                ValueFetcher.Get(), InputMode, ComputationGraph.Get()));

        StreamValue = static_cast<TStreamValue*>(
            ytflowInputNode->GetValue(ComputationGraph->GetContext())
                .AsBoxed().Get());

        OutputUnboxedValue = ComputationGraph->GetValue();
    }

private:
    NYT::NTableClient::TTableSchemaPtr InputSchema;
    EInputMode InputMode;

    NYT::NFlow::IPayloadConverterCachePtr ConverterCache;

    THolder<IValueFetcher> ValueFetcher;
    TStreamValue* StreamValue = nullptr;

    THolder<NYql::NYtflow::NCodec::IRowInputCodec> StreamInputCodec;
    THolder<TOutputMessageWriter> OutputMessageWriter;

    NYql::NUdf::TUnboxedValue OutputUnboxedValue;

    NYT::NProfiling::TProfiler Profiler;

    std::optional<double> CpuToVcpuFactor;

    NYT::NProfiling::TTimeCounter FetchOutputCpuTimeCounter;
    NYT::NProfiling::TTimeCounter FetchOutputVCpuTimeCounter;
    TCpuVCpuTimeCounter FetchOutputCpuVCpuTimeCounter;
};

} // namespace NYql::NYtflow::NPrivate

namespace NYql::NYtflow {

TComputationGraphResources ResolveMapComputationGraphResources(
    const THashMap<NYT::NFlow::TResourceId, NYT::NFlow::IResourcePtr>& staticResources)
{
    return ResolveComputationGraphResources(
        staticResources,
        ComputationPatternResourceAlias);
}

THolder<IMapComputationGraphWithCodecs> CreateMapComputationGraphWithCodecs(
    TString lambdaFile,
    NYT::NTableClient::TTableSchemaPtr inputSchema,
    THashMap<ui32, TOutputInfo> outputInfosByOutputIndex,
    TVector<TString> udfPaths,
    EInputMode inputMode,
    TLangVersion langVersion,
    TString optLLVM,
    NYql::TRuntimeSettings::TConstPtr runtimeSettings,
    NYT::NProfiling::TProfiler profiler,
    NYT::NFlow::IPayloadConverterCachePtr converterCache,
    TComputationGraphResources resources)
{
    return MakeHolder<NPrivate::TMapComputationGraphWithCodecs>(
        std::move(lambdaFile),
        std::move(inputSchema),
        std::move(outputInfosByOutputIndex),
        std::move(udfPaths),
        inputMode,
        langVersion,
        std::move(optLLVM),
        std::move(runtimeSettings),
        std::move(profiler),
        std::move(converterCache),
        std::move(resources));
}

} // namespace NYql::NYtflow
