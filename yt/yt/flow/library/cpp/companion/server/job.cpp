#include "job.h"

#include "codec.h"
#include "output_collector.h"
#include "private.h"
#include "profiling.h"
#include "resource_store.h"
#include "runtime_context.h"
#include "runtime_init_context.h"

#include <yt/yt/flow/library/cpp/common/input_context.h>
#include <yt/yt/flow/library/cpp/common/process_function_graph.h>
#include <yt/yt/flow/library/cpp/common/registry.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/flow/library/cpp/process_function/host/computation.h>

#include <yt/yt/core/actions/current_invoker.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/ytree/convert.h>

#include <util/generic/map.h>

#include <ranges>

namespace NYT::NFlow::NCompanionServer {

using namespace NCompanion;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TStreamSpecsPtr BuildStreamSpecs(
    const google::protobuf::RepeatedPtrField<NProto::NCompanion::TStream>& protoStreams)
{
    THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> streamSpecs;
    for (const auto& protoStream : protoStreams) {
        auto streamSpec = New<TStreamSpec>();
        streamSpec->Schema = ConvertTo<NTableClient::TTableSchemaPtr>(
            NYson::TYsonStringBuf(protoStream.schema()));
        streamSpecs[TStreamId(protoStream.stream_id())]
                   [TStreamSpecId(protoStream.stream_spec_id())] = std::move(streamSpec);
    }
    return New<TStreamSpecs>(streamSpecs);
}

TStreamSpecsPtr TStreamSpecCache::Resolve(
    const google::protobuf::RepeatedPtrField<NProto::NCompanion::TStream>& protoStreams)
{
    THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> streamSpecs;
    for (const auto& protoStream : protoStreams) {
        auto key = std::pair(
            TStreamId(protoStream.stream_id()),
            TStreamSpecId(protoStream.stream_spec_id()));
        auto& cached = Specs_[key];
        if (!cached.Spec || cached.SchemaBytes != protoStream.schema()) {
            auto streamSpec = New<TStreamSpec>();
            streamSpec->Schema = ConvertTo<NTableClient::TTableSchemaPtr>(
                NYson::TYsonStringBuf(protoStream.schema()));
            cached = {TString(protoStream.schema()), std::move(streamSpec)};
        }
        streamSpecs[key.first][key.second] = cached.Spec;
    }
    return New<TStreamSpecs>(streamSpecs);
}

////////////////////////////////////////////////////////////////////////////////

namespace {

THashSet<TStateName> ExtractInternalStateNames(const TComputationSpecPtr& spec)
{
    THashSet<TStateName> result;
    if (!spec->Parameters) {
        return result;
    }
    if (auto child = spec->Parameters->FindChild("internal_states")) {
        for (const auto& name : ConvertTo<std::vector<TStateName>>(child)) {
            result.insert(name);
        }
    }
    return result;
}

template <typename TSpecMap>
THashSet<TStateName> ExtractKeys(const TSpecMap& specMap)
{
    THashSet<TStateName> result;
    for (const auto& [name, spec] : specMap) {
        result.insert(name);
    }
    return result;
}

} // namespace

TJob::TJob(
    TJobId jobId,
    TComputationId computationId,
    const NProto::NCompanion::TJobInfo& jobInfo,
    TResourceStorePtr resourceStore,
    NProfiling::TProfiler profiler,
    TComputationCountersPtr counters,
    TCompanionServerContextPtr serverContext,
    TJobBatchProcessor batchProcessor)
    : JobId_(jobId)
    , ComputationId_(std::move(computationId))
    , ResourceStore_(std::move(resourceStore))
    , Profiler_(std::move(profiler))
    , Counters_(std::move(counters))
    , ServerContext_(std::move(serverContext))
    , BatchProcessor_(std::move(batchProcessor))
    , SpecYson_(jobInfo.spec())
    // A companion never evaluates expression columns: stream schemas cannot have them, keys arrive
    // on the wire, and joined-state keys are stripped by TCompanionExternalStateJoiner. This keeps
    // the query engine out of every binary users ship, at the price of ComputeKey() on a computed
    // group-by schema — see TCompanionRuntimeContext.
    , ConverterCache_(CreatePayloadConverterCache(/*evaluatorCache*/ nullptr))
{
    try {
        Spec_ = ConvertTo<TComputationSpecPtr>(NYson::TYsonStringBuf(SpecYson_));
        DynamicSpec_ = ConvertTo<TDynamicComputationSpecPtr>(
            NYson::TYsonStringBuf(jobInfo.dynamic_spec()));
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Failed to parse job specs")
            .With("job_id", JobId_)
            .With("computation_id", ComputationId_)
            .With(ex);
    }
    StreamSpecs_ = BuildStreamSpecs(jobInfo.streams());
    CompanionResources_.reserve(jobInfo.companion_resources_size());
    for (const auto& protoReference : jobInfo.companion_resources()) {
        TCompanionResourceInstanceReference reference;
        FromProto(&reference, protoReference);
        CompanionResources_.push_back(std::move(reference));
    }
    // The last reference for an alias supplies the binding. Earlier references
    // still participate in readiness checks.
    THashSet<TResourceId> boundAliases;
    for (auto& reference : CompanionResources_ | std::views::reverse) {
        if (reference.Alias && !boundAliases.insert(*reference.Alias).second) {
            reference.Alias.reset();
        }
    }

    if (jobInfo.has_partition_id()) {
        PartitionId_ = NYT::FromProto<TPartitionId>(jobInfo.partition_id());
    }

    InternalStateNames_ = ExtractInternalStateNames(Spec_);
    ExternalStateNames_ = ExtractKeys(Spec_->ExternalStateManagers);
    JoinedStateNames_ = ExtractKeys(Spec_->ExternalStateJoiners);

    if (Counters_) {
        auto addSummaries = [&] (
            const THashSet<TStateName>& names,
            TStringBuf direction,
            TStringBuf stateType,
            TStateMetricsMap* summaries) {
            for (const auto& name : names) {
                summaries->emplace(name.Underlying(), Counters_->GetStateMetrics(direction, stateType, name));
            }
        };
        addSummaries(InternalStateNames_, "request", "internal", &RequestInternalStateMetrics_);
        addSummaries(ExternalStateNames_, "request", "external", &RequestExternalStateMetrics_);
        addSummaries(JoinedStateNames_, "request", "joined_external", &RequestJoinedStateMetrics_);
        addSummaries(InternalStateNames_, "response", "internal", &ResponseInternalStateMetrics_);
        addSummaries(ExternalStateNames_, "response", "external", &ResponseExternalStateMetrics_);
    }
}

const TJobId& TJob::GetJobId() const
{
    return JobId_;
}

const TComputationId& TJob::GetComputationId() const
{
    return ComputationId_;
}

const std::optional<TPartitionId>& TJob::GetPartitionId() const
{
    return PartitionId_;
}

const TComputationSpecPtr& TJob::GetSpec() const
{
    return Spec_;
}

const TStreamSpecsPtr& TJob::GetStreamSpecs() const
{
    return StreamSpecs_;
}

const TComputationCountersPtr& TJob::GetCounters() const
{
    return Counters_;
}

const THashSet<TStateName>& TJob::GetInternalStateNames() const
{
    return InternalStateNames_;
}

const THashSet<TStateName>& TJob::GetExternalStateNames() const
{
    return ExternalStateNames_;
}

const THashSet<TStateName>& TJob::GetJoinedStateNames() const
{
    return JoinedStateNames_;
}

void TJob::ProfileRequestStates(const NProto::NCompanion::TReqProcessBatch& request) const
{
    ProfileStates(RequestInternalStateMetrics_, request.internal_states());
    ProfileStates(RequestExternalStateMetrics_, request.external_states());
    ProfileStates(RequestJoinedStateMetrics_, request.joined_external_states());
}

void TJob::ProfileResponseStates(const NProto::NCompanion::TResponseData& response) const
{
    ProfileStates(ResponseInternalStateMetrics_, response.internal_states());
    ProfileStates(ResponseExternalStateMetrics_, response.external_states());
}

void TJob::ProfileStates(
    const TStateMetricsMap& summaries,
    const google::protobuf::RepeatedPtrField<NProto::NCompanion::TState>& states)
{
    for (const auto& state : states) {
        if (auto it = summaries.find(state.name()); it != summaries.end()) {
            auto size = state.ByteSizeLong();
            for (const auto& item : state.stateitems()) {
                if (item.has_state_attachment()) {
                    size += item.state_attachment().length();
                }
            }
            it->second.Size.Record(size);
            it->second.ItemCount.Record(state.stateitems_size());
        }
    }
}

const std::vector<TCompanionResourceInstanceReference>& TJob::GetCompanionResources() const
{
    return CompanionResources_;
}

////////////////////////////////////////////////////////////////////////////////

std::vector<TResourceId> TJob::FindUnavailableResources() const
{
    std::vector<TResourceId> unavailableResources;
    for (const auto& reference : CompanionResources_) {
        auto resource = ResourceStore_->FindInitializedResource(reference);
        // Recovery can install a new object under the same wire reference.
        // The worker must resend job info so Init binds the replacement.
        if (!resource ||
            (InitContext_ && reference.Alias && InitContext_->GetStaticResource(*reference.Alias) != resource))
        {
            unavailableResources.push_back(reference.ResourceId);
        }
    }
    return unavailableResources;
}

bool TJob::CanReconfigure(const TJob& other) const
{
    // Wire processors capture the entire job info, including its dynamic spec.
    return !BatchProcessor_ && !other.BatchProcessor_ &&
        ComputationId_ == other.ComputationId_ &&
        PartitionId_ == other.PartitionId_ &&
        CompanionResources_ == other.CompanionResources_ &&
        SpecYson_ == other.SpecYson_ &&
        *StreamSpecs_ == *other.StreamSpecs_;
}

bool TJob::EnsureInitialized()
{
    if (InitContext_) {
        return true;
    }

    // A reference can stop matching between the caller's store check and this
    // acquisition when a lifecycle command advances the resource concurrently;
    // report it in-band so the worker heals with a re-init instead of seeing
    // an RPC error.
    auto resources = AcquireRequiredResources();
    if (!resources) {
        return false;
    }

    // Validated with a throw before the host helpers, whose YT_VERIFY is meant
    // for worker-side specs pre-validated at pipeline submission; here the
    // spec is wire input and must fail the request instead.
    THROW_ERROR_EXCEPTION_UNLESS(Spec_->ProcessingFunction,
        "Computation %Qv spec does not name a processing function; "
        "the C++ companion hosts process functions only",
        ComputationId_);
    // Graph host selection never places a graph in a companion; a graph spec here is
    // malformed wire input, and the graph would dereference the absent retryable client.
    THROW_ERROR_EXCEPTION_IF(*Spec_->ProcessingFunction == ProcessFunctionGraphFunctionName,
        "Computation %Qv spec names a process function graph; "
        "process function graphs are not supported in companions",
        ComputationId_);

    THashMap<TStateName, TCompanionExternalStateJoinerConfig> joinedStateConfigs;
    for (const auto& [name, joinerSpec] : Spec_->ExternalStateJoiners) {
        const auto& joinOn = joinerSpec->JoinOn;
        joinedStateConfigs.emplace(name, TCompanionExternalStateJoinerConfig{
                .KeySchema = joinOn->KeySchemaOverride ? joinOn->KeySchemaOverride : Spec_->GroupBySchema,
                .ConverterCache = ConverterCache_,
                .KeyProviderStreams = joinOn->KeyProviderStreams,
                .HasKeySchemaOverride = joinOn->KeySchemaOverride != nullptr,
                                         });
    }

    StateStore_ = New<TCompanionStateStore>(
        InternalStateNames_,
        ExternalStateNames_,
        JoinedStateNames_,
        Spec_->GroupBySchema,
        std::move(joinedStateConfigs));

    RuntimeContext_ = CreateRuntimeContext(StreamSpecs_);

    auto initContext = New<TCompanionRuntimeInitContext>(
        StateStore_,
        RuntimeContext_->GetParametersNode(),
        RuntimeContext_->GetParametersObject(),
        std::move(*resources),
        /*prefix*/ TStateName(),
        Profiler_,
        ServerContext_,
        ComputationId_,
        PartitionId_);
    auto context = New<TProcessFunctionContext>();
    context->InitContext = initContext;
    context->ComputationSpec = Spec_;
    context->Invoker = GetCurrentInvoker();
    context->Logger = CompanionServerLogger()
        .WithTag("JobId", JobId_)
        .WithTag("ComputationId", ComputationId_)
        .WithTag("ProcessingFunction", *Spec_->ProcessingFunction);
    context->StatusProfiler = CreateSyncStatusProfiler(context->Logger);

    auto function = CreateProcessFunction(Spec_, context);
    THROW_ERROR_EXCEPTION_IF(
        ViewProcessFunctionAsSync(Spec_, function),
        "Process function %Qv overrides Sync; "
        "sync process functions are not supported in companions",
        *Spec_->ProcessingFunction);
    function->Init(context->InitContext);

    BatchFunction_ = WrapAsBatch(function);
    InitContext_ = std::move(initContext);
    return true;
}

TCompanionRuntimeContextPtr TJob::CreateRuntimeContext(
    const TStreamSpecsPtr& streamSpecs,
    TYsonStructPtr parameters) const
{
    auto runtimeContext = New<TCompanionRuntimeContext>(
        Spec_,
        New<TComputationStreamSpecStorage>(
            streamSpecs,
            Spec_->GroupBySchema,
            ConverterCache_),
        Spec_->GroupBySchema,
        ConverterCache_,
        /*throttlerFactory*/ nullptr,
        std::move(parameters));
    runtimeContext->SetThrottlerBinding(ThrottlerBinding_);
    return runtimeContext;
}

std::optional<THashMap<TResourceId, IResourcePtr>> TJob::AcquireRequiredResources() const
{
    THashMap<TResourceId, IResourcePtr> resources;
    if (!ResourceStore_) {
        return resources;
    }

    for (const auto& reference : CompanionResources_) {
        if (!reference.Alias) {
            continue;
        }
        auto resource = ResourceStore_->FindInitializedResource(reference);
        if (!resource) {
            return std::nullopt;
        }
        resources[*reference.Alias] = std::move(resource);
    }
    return resources;
}

bool TJob::ProcessBatch(
    const NProto::NCompanion::TReqProcessBatch& request,
    const TDynamicComputationSpecPtr& dynamicSpec,
    NProto::NCompanion::TResponseData* data,
    const std::vector<TSharedRef>& requestAttachments,
    std::vector<TSharedRef>* responseAttachments,
    TBatchCallbacksPtr callbacks)
{
    if (!BatchProcessor_ && !EnsureInitialized()) {
        return false;
    }

    // Source batches override the stream specs; message payloads are encoded
    // against the override when present.
    bool hasStreamOverride = request.streams_size() > 0;
    auto messageStreamSpecs = hasStreamOverride
        ? OverrideSpecCache_.Resolve(request.streams())
        : StreamSpecs_;

    if (BatchProcessor_) {
        THROW_ERROR_EXCEPTION_UNLESS(
            TComputationId(request.computation_id()) == ComputationId_ && NYT::FromProto<TJobId>(request.job_id()) == JobId_,
            "ProcessBatch does not belong to the registered job");
        TJobBatchOutput output;
        BatchProcessor_({request, messageStreamSpecs, requestAttachments}, &output);
        SerializeProcessBatchResponse(
            data,
            output.Groups,
            output.InternalStates,
            output.ExternalStates,
            messageStreamSpecs,
            responseAttachments);
        return true;
    }

    auto input = ParseProcessBatchRequest(request, messageStreamSpecs, Spec_->GroupBySchema, requestAttachments);
    StateStore_->LoadBatch(input);

    auto runtimeContext = hasStreamOverride
        ? CreateRuntimeContext(messageStreamSpecs, RuntimeContext_->GetParametersObject())
        : RuntimeContext_;
    runtimeContext->RefreshBatchState(input, dynamicSpec->ProcessingFunctionParameters);

    auto outputCollector = TGroupingOutputCollector::CreateRoot(
        input.Messages,
        input.Timers,
        input.Visits);

    auto inputContext = New<TInputContext>(input.Messages, input.Timers, input.Visits);
    {
        ThrottlerBinding_->Store(TThrottlerAttempt{
            .Callbacks = std::move(callbacks),
            .NoThrottlers = request.no_throttlers(),
        });
        auto guard = Finally([&] {
            ThrottlerBinding_->Store(TThrottlerAttempt{});
        });
        BatchFunction_->Process(inputContext, outputCollector, runtimeContext);
    }

    std::vector<NCompanion::TStateHolder<std::string>> internalStates;
    std::vector<NCompanion::TStateHolder<TPayload>> externalStates;
    StateStore_->CollectModified(&internalStates, &externalStates);

    SerializeProcessBatchResponse(
        data,
        outputCollector->TakeGroups(),
        internalStates,
        externalStates,
        messageStreamSpecs,
        responseAttachments);
    return true;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
