#include "computation_runtime_context.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/schema.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/factory.h>

#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/node.h>

namespace NYT::NFlow {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TComputationRuntimeContext::TComputationRuntimeContext(
    TComputationSpecPtr spec,
    TComputationStreamSpecStoragePtr streamSpecs,
    TTableSchemaPtr keySchema,
    IPayloadConverterCachePtr converterCache,
    NDistributedThrottler::IJobThrottlerFactoryPtr throttlerFactory,
    TYsonStructPtr parameters,
    IComputationTracerPtr tracer)
    : Spec_(std::move(spec))
    , StreamSpecs_(std::move(streamSpecs))
    , KeySchema_(std::move(keySchema))
    , ConverterCache_(std::move(converterCache))
    , ThrottlerFactory_(std::move(throttlerFactory))
    , Tracer_(std::move(tracer))
    , ParametersNode_(Spec_->ProcessingFunctionParameters
            ? Spec_->ProcessingFunctionParameters
            : GetEphemeralNodeFactory()->CreateMap())
    , EmptyDynamicParametersNode_(GetEphemeralNodeFactory()->CreateMap())
    , Parameters_(std::move(parameters))
{ }

void TComputationRuntimeContext::RefreshEpochState(
    TWatermarkStatePtr watermarkState,
    NYTree::IMapNodePtr dynamicParametersNode,
    std::optional<TUniqueSeqNo> epochUniqueSeqNo)
{
    OutputSystemTimestampProvider_ = {};
    WatermarkState_ = std::move(watermarkState);
    const auto& node = dynamicParametersNode ? dynamicParametersNode : EmptyDynamicParametersNode_;
    if (DynamicParametersNode_ != node) {
        DynamicParametersNode_ = node;
        // A spec without a processing function occurs only under the test builder; there is no
        // registered type to parse into, so the typed accessor falls back to defaults.
        DynamicParameters_ = Spec_->ProcessingFunction
            ? TRegistry::Get()->ParseDynamicProcessFunctionParameters(Spec_, DynamicParametersNode_)
            : nullptr;
    }
    EpochUniqueSeqNo_ = epochUniqueSeqNo;
}

IComputationTracerPtr TComputationRuntimeContext::GetComputationTracer() const
{
    return Tracer_;
}

TSystemTimestamp TComputationRuntimeContext::GetWatermark(const TStreamId& streamId) const
{
    return WatermarkState_->GetEventWatermark(streamId);
}

TSystemTimestamp TComputationRuntimeContext::GetInputEventWatermark() const
{
    auto watermark = InfinitySystemTimestamp;
    for (const auto& streamId : Spec_->InputStreamIds) {
        watermark = std::min(watermark, WatermarkState_->GetEventWatermark(streamId));
    }
    return watermark;
}

TWatermarkStatePtr TComputationRuntimeContext::GetEpochWatermarkState() const
{
    return WatermarkState_;
}

TSystemTimestamp TComputationRuntimeContext::GetCurrentTimestamp() const
{
    return GetEpochWatermarkState()->GetCurrentTimestamp();
}

void TComputationRuntimeContext::SetOutputSystemTimestampProvider(TOutputSystemTimestampProvider provider)
{
    OutputSystemTimestampProvider_ = std::move(provider);
}

TSystemTimestamp TComputationRuntimeContext::GetOutputSystemTimestamp() const
{
    if (const auto* timestamp = std::get_if<TSystemTimestamp>(&OutputSystemTimestampProvider_)) {
        return *timestamp;
    }

    if (const auto* provider = std::get_if<TCallback<TSystemTimestamp()>>(&OutputSystemTimestampProvider_); provider && *provider) {
        return (*provider)();
    }

    THROW_ERROR_EXCEPTION("The output system timestamp is unavailable outside Process or for this computation mode")
        .With("computation_class_name", Spec_->ComputationClassName);
}

TUniqueSeqNo TComputationRuntimeContext::GetEpochUniqueSeqNo() const
{
    if (!EpochUniqueSeqNo_) {
        THROW_ERROR_EXCEPTION("The epoch sequence number was not published for this epoch")
            .With("computation_class_name", Spec_->ComputationClassName);
    }

    return *EpochUniqueSeqNo_;
}

const TComputationSpecPtr& TComputationRuntimeContext::GetSpec() const
{
    return Spec_;
}

const TComputationStreamSpecStoragePtr& TComputationRuntimeContext::GetStreamSpecs() const
{
    return StreamSpecs_;
}

const TTableSchemaPtr& TComputationRuntimeContext::GetKeySchema() const
{
    return KeySchema_;
}

TMessageBuilder TComputationRuntimeContext::MakeOutputMessageBuilder(std::optional<TStreamId> streamId) const
{
    auto resolved = GuessStreamId(std::move(streamId));
    return TMessageBuilder(resolved, StreamSpecs_->GetSchema(resolved));
}

TMessage TComputationRuntimeContext::ConvertToOutputMessage(const TMessage& message, std::optional<TStreamId> streamId) const
{
    auto resolved = GuessStreamId(std::move(streamId));
    auto outputMessage = ConvertMessageToNewSchema(message, StreamSpecs_->GetSpec(resolved)->Schema, ConverterCache_);
    outputMessage.StreamId = resolved;
    return outputMessage;
}

TMessage TComputationRuntimeContext::ConvertToMessage(const TYsonMessagePtr& ysonMessage) const
{
    auto streamId = ysonMessage->Meta->StreamId;
    if (streamId.Underlying().empty()) {
        streamId = GuessStreamId(std::nullopt);
    }
    auto spec = StreamSpecs_->GetSpec(streamId);
    if (!spec->ClassName) {
        THROW_ERROR_EXCEPTION("Impossible to convert yson message to message due to undefined \"class_name\"")
            .With("stream_id", streamId);
    }
    TRegistry::Get()->ValidateYsonMessageType(*spec->ClassName, ysonMessage);
    auto message = ::NYT::NFlow::ConvertToMessage(ysonMessage, spec->Schema);
    message.StreamId = streamId;
    return message;
}

TTimer TComputationRuntimeContext::MakeTimer(
    const TKey& key,
    const TStreamId& streamId,
    TSystemTimestamp triggerTimestamp,
    TSystemTimestamp eventTimestamp) const
{
    TTimer timer;
    timer.Key = key;
    timer.KeySchema = KeySchema_;
    timer.StreamId = streamId;
    timer.TriggerTimestamp = triggerTimestamp;
    timer.EventTimestamp = eventTimestamp;
    return timer;
}

IThroughputThrottlerPtr TComputationRuntimeContext::GetThrottlerOrThrow(const TThrottlerId& throttlerId)
{
    YT_VERIFY(ThrottlerFactory_);
    return ThrottlerFactory_->GetClientOrThrow(throttlerId.Underlying());
}

IThroughputThrottlerPtr TComputationRuntimeContext::TryGetThrottler(const TThrottlerId& throttlerId)
{
    YT_VERIFY(ThrottlerFactory_);
    return ThrottlerFactory_->TryGetClient(throttlerId.Underlying());
}

IMapNodePtr TComputationRuntimeContext::GetParametersNode() const
{
    return ParametersNode_;
}

TYsonStructPtr TComputationRuntimeContext::GetParametersObject() const
{
    if (!Parameters_ && Spec_->ProcessingFunction) {
        Parameters_ = TRegistry::Get()->ParseProcessFunctionParameters(Spec_);
    }
    return Parameters_;
}

IMapNodePtr TComputationRuntimeContext::GetDynamicParametersNode() const
{
    return DynamicParametersNode_ ? DynamicParametersNode_ : EmptyDynamicParametersNode_;
}

TYsonStructPtr TComputationRuntimeContext::GetDynamicParametersObject() const
{
    return DynamicParameters_;
}

TStreamId TComputationRuntimeContext::GuessStreamId(std::optional<TStreamId> streamId) const
{
    if (streamId) {
        return *streamId;
    }
    if (Spec_->OutputStreamIds.size() == 1) {
        return *Spec_->OutputStreamIds.begin();
    }
    THROW_ERROR_EXCEPTION("Impossible to guess output stream");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
