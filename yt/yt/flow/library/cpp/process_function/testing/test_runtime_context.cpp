#include "test_runtime_context.h"

#include "entity_builders.h"

#include <yt/yt/flow/library/cpp/process_function/host/computation_runtime_context.h>

#include <yt/yt/flow/library/cpp/common/column_evaluator_cache.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/payload_converter.h>
#include <yt/yt/flow/library/cpp/common/schema.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/factory.h>

#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <util/generic/map.h>

namespace NYT::NFlow::NTesting {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

class TTestRuntimeContext
    : public TComputationRuntimeContext
{
public:
    TTestRuntimeContext(
        TComputationSpecPtr spec,
        TComputationStreamSpecStoragePtr streamSpecs,
        TTableSchemaPtr keySchema,
        IPayloadConverterCachePtr converterCache,
        NDistributedThrottler::IJobThrottlerFactoryPtr throttlerFactory,
        std::optional<TSystemTimestamp> outputSystemTimestamp)
        : TComputationRuntimeContext(
            std::move(spec),
            std::move(streamSpecs),
            std::move(keySchema),
            std::move(converterCache),
            std::move(throttlerFactory))
        , OutputSystemTimestamp_(outputSystemTimestamp)
    { }

    std::optional<TSystemTimestamp> GetConfiguredOutputSystemTimestamp() const
    {
        return OutputSystemTimestamp_;
    }

private:
    const std::optional<TSystemTimestamp> OutputSystemTimestamp_;
};

//! Hands out unlimited throttlers so tests never block on quota.
class TUnlimitedThrottlerFactory
    : public NDistributedThrottler::IJobThrottlerFactory
{
public:
    IThroughputThrottlerPtr GetClientOrThrow(std::string_view /*throttlerName*/) override
    {
        return GetUnlimitedThrottler();
    }

    IThroughputThrottlerPtr TryGetClient(std::string_view /*throttlerName*/) override
    {
        return GetUnlimitedThrottler();
    }

    void SetPriority(NDistributedThrottler::TPriority /*priority*/) override
    { }

    void SetQuotaClasses(THashMap<NDistributedThrottler::TThrottlerId, NDistributedThrottler::TQuotaClassId> /*quotaClassIds*/) override
    { }
};

TWatermarkStatePtr MakeWatermarkState(
    const THashMap<TStreamId, TSystemTimestamp>& watermarks,
    TSystemTimestamp currentTimestamp)
{
    auto watermarkState = New<TWatermarkState>();
    watermarkState->CurrentTimestamp = currentTimestamp;
    for (const auto& [streamId, eventWatermark] : watermarks) {
        auto streamWatermarks = New<TWatermarks>();
        streamWatermarks->EventWatermark = eventWatermark;
        watermarkState->Streams[streamId] = std::move(streamWatermarks);
    }
    return watermarkState;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::optional<TSystemTimestamp> GetConfiguredTestOutputSystemTimestamp(const IRuntimeContextPtr& context)
{
    const auto* testContext = dynamic_cast<TTestRuntimeContext*>(context.Get());
    return testContext ? testContext->GetConfiguredOutputSystemTimestamp() : std::nullopt;
}

TTestRuntimeContextBuilder& TTestRuntimeContextBuilder::RegisterStream(
    const TStreamId& streamId,
    TTableSchemaPtr schema)
{
    auto spec = New<TStreamSpec>();
    spec->Schema = std::move(schema);
    EmplaceOrCrash(Streams_, streamId, std::move(spec));
    return *this;
}

TTestRuntimeContextBuilder& TTestRuntimeContextBuilder::SetWatermark(const TStreamId& streamId, TSystemTimestamp value)
{
    Watermarks_[streamId] = value;
    return *this;
}

TTestRuntimeContextBuilder& TTestRuntimeContextBuilder::SetCurrentTimestamp(TSystemTimestamp value)
{
    CurrentTimestamp_ = value;
    return *this;
}

TTestRuntimeContextBuilder& TTestRuntimeContextBuilder::SetOutputSystemTimestamp(TSystemTimestamp value)
{
    OutputSystemTimestamp_ = value;
    return *this;
}

TTestRuntimeContextBuilder& TTestRuntimeContextBuilder::SetEpochUniqueSeqNo(TUniqueSeqNo value)
{
    EpochUniqueSeqNo_ = value;
    return *this;
}

TTestRuntimeContextBuilder& TTestRuntimeContextBuilder::SetKeySchema(TTableSchemaPtr schema)
{
    KeySchema_ = std::move(schema);
    return *this;
}

TTestRuntimeContextBuilder& TTestRuntimeContextBuilder::SetSpec(TComputationSpecPtr spec)
{
    Spec_ = std::move(spec);
    return *this;
}

TTestRuntimeContextBuilder& TTestRuntimeContextBuilder::SetProcessingFunction(std::string name)
{
    ProcessingFunction_ = std::move(name);
    return *this;
}

TTestRuntimeContextBuilder& TTestRuntimeContextBuilder::SetDynamicParameters(const TYsonStructPtr& parameters)
{
    DynamicParametersNode_ = ConvertTo<IMapNodePtr>(parameters);
    return *this;
}

IRuntimeContextPtr TTestRuntimeContextBuilder::Build() const
{
    auto keySchema = KeySchema_ ? KeySchema_ : DefaultTestKeySchema();

    THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> streamSpecsMap;
    i64 nextSpecId = 0;
    for (const auto& [streamId, spec] : Streams_) {
        streamSpecsMap[streamId].emplace(TStreamSpecId(nextSpecId++), spec);
    }

    auto converterCache = CreatePayloadConverterCache(CreateFastColumnEvaluatorCache());
    auto streamSpecs = New<TComputationStreamSpecStorage>(
        New<TStreamSpecs>(streamSpecsMap),
        keySchema,
        converterCache);

    auto spec = Spec_ ? Spec_ : New<TComputationSpec>();
    if (!spec->GroupBySchema) {
        spec->GroupBySchema = keySchema;
    }
    if (spec->OutputStreamIds.empty()) {
        for (const auto& [streamId, streamSpec] : Streams_) {
            spec->OutputStreamIds.insert(streamId);
        }
    }
    if (ProcessingFunction_) {
        spec->ProcessingFunction = ProcessingFunction_;
    }
    THROW_ERROR_EXCEPTION_UNLESS(!DynamicParametersNode_ || spec->ProcessingFunction,
        "Dynamic parameters parse into the type registered for the processing function; "
        "name one via SetProcessingFunction");

    // Reuse the production runtime context so tests track production behavior exactly.
    auto context = New<TTestRuntimeContext>(
        std::move(spec),
        std::move(streamSpecs),
        std::move(keySchema),
        std::move(converterCache),
        New<TUnlimitedThrottlerFactory>(),
        OutputSystemTimestamp_);
    context->RefreshEpochState(MakeWatermarkState(Watermarks_, CurrentTimestamp_), DynamicParametersNode_, EpochUniqueSeqNo_);
    if (OutputSystemTimestamp_) {
        context->SetOutputSystemTimestampProvider(*OutputSystemTimestamp_);
    }

    return context;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTesting
