#include "yql_ytflow_output_message_writer.h"

#include <library/cpp/iterator/enumerate.h>

#include <yql/essentials/minikql/mkql_node.h>

#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <utility>


namespace NYql::NYtflow {

TOutputMessageWriter::TOutputMessageWriter(
    const NKikimr::NMiniKQL::TType* outputItemType,
    THashMap<ui32, TOutputInfo> outputInfosByOutputIndex,
    const NYT::NProfiling::TProfiler& profiler)
    : IsVariantOutput(outputItemType->IsVariant())
    , OutputCodecCpuTimeCounter(profiler.TimeCounter("/custom/output_codec/cpu_time"))
    , OutputCodecVCpuTimeCounter(profiler.TimeCounter("/custom/output_codec/vcpu_time"))
    , OutputCodecCpuVCpuTimeCounter(
        OutputCodecCpuTimeCounter, OutputCodecVCpuTimeCounter, TryGetCpuToVCpuFactor())
{
    TArrayRef<const NKikimr::NMiniKQL::TType* const> outputTypes;
    if (IsVariantOutput) {
        auto* outputVariantType = static_cast<
            const NKikimr::NMiniKQL::TVariantType*>(outputItemType);
        auto* underlyingType = outputVariantType->GetUnderlyingType();

        MKQL_ENSURE(
            underlyingType->IsTuple(),
            "Expected tuple variant output type");

        outputTypes = static_cast<
            const NKikimr::NMiniKQL::TTupleType*>(underlyingType)->GetElements();
    } else {
        MKQL_ENSURE(outputInfosByOutputIndex.size() == 1,
            "Expected one output index, but got: " << outputInfosByOutputIndex.size());

        const auto outputIndex = outputInfosByOutputIndex.begin()->first;
        MKQL_ENSURE(outputIndex == 0, "Expected '0' output index, but got: " << outputIndex);

        outputTypes = TArrayRef(&outputItemType, 1);
    }

    MKQL_ENSURE(outputInfosByOutputIndex.size() == outputTypes.size(),
        "Expected " << outputTypes.size() << " output indices, but got: " << outputInfosByOutputIndex.size());

    Outputs.reserve(outputTypes.size());

    for (auto [outputIndex, outputType] : Enumerate(outputTypes)) {
        auto outputInfoIterator = outputInfosByOutputIndex.find(outputIndex);
        MKQL_ENSURE(outputInfoIterator != outputInfosByOutputIndex.end(),
            "Unknown streams for output index: " << outputIndex);

        auto outputInfo = std::move(outputInfoIterator->second);
        MKQL_ENSURE(!outputInfo.empty(), "No streams for output index: " << outputIndex);
        const auto& outputSchema = outputInfo.front().Schema;

        auto rowBuffer = NYT::New<NYT::NTableClient::TRowBuffer>();
        auto outputCodec = NCodec::CreateRowOutputCodec(
            outputType,
            outputSchema,
            rowBuffer,
            NCodec::TConvertOptions().WithAllowExtraYtFields(true));

        Outputs.push_back(TOutput{
            .Info = std::move(outputInfo),
            .RowBuffer = std::move(rowBuffer),
            .Codec = std::move(outputCodec),
        });
    }
}

void TOutputMessageWriter::Write(
    NUdf::TUnboxedValue unboxedValue,
    TVector<NYT::NFlow::TMessage>& messages)
{
    Write(std::move(unboxedValue), NYT::NFlow::ZeroSystemTimestamp, messages);
}

void TOutputMessageWriter::Write(
    NUdf::TUnboxedValue unboxedValue,
    NYT::NFlow::TSystemTimestamp eventTimestamp,
    TVector<NYT::NFlow::TMessage>& messages)
{
    ui32 outputIndex = 0;
    NUdf::TUnboxedValue resultValue;
    if (IsVariantOutput) {
        outputIndex = unboxedValue.GetVariantIndex();
        resultValue = unboxedValue.GetVariantItem();
    } else {
        resultValue = unboxedValue;
    }

    MKQL_ENSURE(outputIndex < Outputs.size(), "Unexpected output index: " << outputIndex);

    auto& output = Outputs[outputIndex];

    NYT::NTableClient::TUnversionedRow unversionedRow;

    {
        auto outputCodecGuard = TSimpleTimingGuard(OutputCodecCpuVCpuTimeCounter);
        unversionedRow = output.Codec->Convert(std::move(resultValue));
    }

    const auto payload = NYT::NFlow::TPayload(
        NYT::NFlow::TCompactUnversionedOwningRow(unversionedRow));

    // Flow identifies the stream by its schema pointer during serialization.
    for (const auto& [streamId, schema] : output.Info) {
        auto& message = messages.emplace_back(NYT::NFlow::TMessageMeta{.StreamId = streamId}, payload, schema);
        message.EventTimestamp = eventTimestamp;
    }

    output.RowBuffer->Clear();
}

} // namespace NYql::NYtflow
