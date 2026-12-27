#pragma once

#include <yt/yt/flow/library/cpp/common/runtime_context.h>

#include <yt/yt/flow/library/cpp/common/payload_converter.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/public.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TComputationRuntimeContext)

//! Production IRuntimeContext, owning its dependencies (spec, stream specs, key schema,
//! converter cache, throttler factory).
class TComputationRuntimeContext
    : public IRuntimeContext
{
public:
    TComputationRuntimeContext(
        TComputationSpecPtr spec,
        TComputationStreamSpecStoragePtr streamSpecs,
        NTableClient::TTableSchemaPtr keySchema,
        IPayloadConverterCachePtr converterCache,
        NDistributedThrottler::IJobThrottlerFactoryPtr throttlerFactory,
        NYTree::TYsonStructPtr parameters = nullptr,
        IComputationTracerPtr tracer = nullptr);

    //! Installs the per-batch state: the watermark snapshot, the latest dynamic
    //! `function_parameters` node (empty if absent) and the epoch's sequence number
    //! (defaulted to null for hosts that publish none).
    void RefreshEpochState(
        TWatermarkStatePtr watermarkState,
        NYTree::IMapNodePtr dynamicParametersNode,
        std::optional<TUniqueSeqNo> epochUniqueSeqNo = std::nullopt);

    void SetOutputSystemTimestampProvider(TOutputSystemTimestampProvider provider);

    IComputationTracerPtr GetComputationTracer() const override;

    TSystemTimestamp GetWatermark(const TStreamId& streamId) const override;
    TSystemTimestamp GetInputEventWatermark() const override;
    TWatermarkStatePtr GetEpochWatermarkState() const override;
    TSystemTimestamp GetCurrentTimestamp() const override;
    TSystemTimestamp GetOutputSystemTimestamp() const override;
    TUniqueSeqNo GetEpochUniqueSeqNo() const override;

    const TComputationSpecPtr& GetSpec() const override;
    const TComputationStreamSpecStoragePtr& GetStreamSpecs() const override;
    const NTableClient::TTableSchemaPtr& GetKeySchema() const override;

    TMessageBuilder MakeOutputMessageBuilder(std::optional<TStreamId> streamId) const override;
    TMessage ConvertToOutputMessage(const TMessage& message, std::optional<TStreamId> streamId) const override;
    TMessage ConvertToMessage(const TYsonMessagePtr& ysonMessage) const override;
    TTimer MakeTimer(
        const TKey& key,
        const TStreamId& streamId,
        TSystemTimestamp triggerTimestamp,
        TSystemTimestamp eventTimestamp) const override;

    NConcurrency::IThroughputThrottlerPtr GetThrottlerOrThrow(const TThrottlerId& throttlerId) override;
    NConcurrency::IThroughputThrottlerPtr TryGetThrottler(const TThrottlerId& throttlerId) override;

    NYTree::IMapNodePtr GetParametersNode() const override;
    NYTree::TYsonStructPtr GetParametersObject() const override;

    NYTree::IMapNodePtr GetDynamicParametersNode() const override;
    NYTree::TYsonStructPtr GetDynamicParametersObject() const override;

private:
    const TComputationSpecPtr Spec_;
    const TComputationStreamSpecStoragePtr StreamSpecs_;
    const NTableClient::TTableSchemaPtr KeySchema_;
    const IPayloadConverterCachePtr ConverterCache_;
    const NDistributedThrottler::IJobThrottlerFactoryPtr ThrottlerFactory_;
    const IComputationTracerPtr Tracer_;
    const NYTree::IMapNodePtr ParametersNode_;
    //! Stable empty map returned when a dispatch carries no dynamic parameters; the fixed pointer
    //! keeps the parameters node memoizable.
    const NYTree::IMapNodePtr EmptyDynamicParametersNode_;
    mutable NYTree::TYsonStructPtr Parameters_;
    TWatermarkStatePtr WatermarkState_;
    NYTree::IMapNodePtr DynamicParametersNode_;
    //! The parsed dynamic parameters, reparsed only when DynamicParametersNode_ changes.
    NYTree::TYsonStructPtr DynamicParameters_;
    std::optional<TUniqueSeqNo> EpochUniqueSeqNo_;
    TOutputSystemTimestampProvider OutputSystemTimestampProvider_;

    TStreamId GuessStreamId(std::optional<TStreamId> streamId) const;
};

DEFINE_REFCOUNTED_TYPE(TComputationRuntimeContext)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
