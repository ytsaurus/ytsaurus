#include "computation_base.h"

#include "computation_tracer.h"
#include "event_timestamp_assigner.h"
#include "message_filter.h"
#include "meta_setter.h"
#include "stores/compact_output_store.h"
#include "stores/frontier_deduplication_store.h"
#include "stores/input_store.h"
#include "stores/output_store.h"
#include "stores/repair_reader.h"
#include "stores/timer_page_catalogue.h"
#include "stores/timer_store.h"

#include "job_state/state_manager.h"

#include <yt/yt/flow/library/cpp/common/lag.h>

#include <yt/yt/flow/library/cpp/common/controller/channel_provider.h>

#include <yt/yt/flow/library/cpp/connectors/common/ordered_source.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/factory.h>

#include <yt/yt/flow/library/cpp/misc/prefetch.h>
#include <yt/yt/flow/library/cpp/misc/retryable_client.h>
#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/flow/library/cpp/tables/compact_output_messages.h>
#include <yt/yt/flow/library/cpp/tables/compact_partition_output_messages.h>
#include <yt/yt/flow/library/cpp/tables/context.h>
#include <yt/yt/flow/library/cpp/tables/failed_messages.h>
#include <yt/yt/flow/library/cpp/tables/frontier_deduplication.h>
#include <yt/yt/flow/library/cpp/tables/input_messages.h>
#include <yt/yt/flow/library/cpp/tables/repaired_messages.h>
#include <yt/yt/flow/library/cpp/tables/timer_pages.h>
#include <yt/yt/flow/library/cpp/tables/timers.h>
#include <yt/yt/flow/library/cpp/tables/transaction_manager.h>

#include <yt/yt/flow/library/cpp/common/external_state_manager.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/inflight_tracker.h>
#include <yt/yt/flow/library/cpp/common/input_context.h>
#include <yt/yt/flow/library/cpp/common/job_lineage_tracker.h>
#include <yt/yt/flow/library/cpp/common/message_batcher.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/sink.h>
#include <yt/yt/flow/library/cpp/common/source.h>
#include <yt/yt/flow/library/cpp/common/state_cache.h>
#include <yt/yt/flow/library/cpp/common/time_provider.h>
#include <yt/yt/flow/library/cpp/common/timestamp_statistics.h>
#include <yt/yt/flow/library/cpp/common/traverse.h>

#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>


#include <yt/yt/flow/library/cpp/tables/context.h>
#include <yt/yt/flow/library/cpp/tables/key_states.h>
#include <yt/yt/flow/library/cpp/tables/key_visitor_states.h>
#include <yt/yt/flow/library/cpp/tables/partition_states.h>

#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/core/concurrency/context_switch.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <library/cpp/yt/compact_containers/compact_vector.h>

#include <util/generic/scope.h>
#include <util/string/join.h>

#include <algorithm>

namespace NYT::NFlow {

using namespace NConcurrency;
using namespace NYTree;
using namespace NYson;
using namespace NTracing;

////////////////////////////////////////////////////////////////////////////////

TDynamicSourceSpecPtr GetPatchedDynamicSourceSpec(const TDynamicComputationSpecPtr& dynamicSpec, const TStreamId& streamId)
{
    auto patchedDynamicSourceSpec = CloneYsonStruct(GetOrDefault(dynamicSpec->SourceStreams, streamId, New<TDynamicSourceSpec>()));
    patchedDynamicSourceSpec->Draining = dynamicSpec->Draining;
    return patchedDynamicSourceSpec;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

std::pair<EStreamState, i64> GetInputState(const auto& inputs, const TStreamId& streamId)
{
    const auto* input = inputs.FindPtr(streamId);
    if (!input || (*input)->State == EStreamState::Active) {
        return {EStreamState::Active, 0};
    }
    return {(*input)->State, (*input)->Epoch};
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TComputationBase::TComputationBase(
    TComputationContextPtr context,
    TDynamicComputationContextPtr dynamicContext)
    : Logger(context->Logger)
    , Context_(std::move(context))
    , JobThrottlerFactory_(Context_->ThrottlerFactory)
    , Parameters_(DynamicPointerCast<IComputation::TParameters>(
        TRegistry::Get()->ParseComputationParameters(Context_->ComputationSpec)))
    , TopologicalStreamOrder_(BuildTopologicalStreamOrder(*Context_->ComputationSpec))
    , RetryableClient_(CreateRetryableClient(Context_->GetClient(), Context_->SerializedInvoker, Context_->StatusProfiler->WithPrefix("/retryable_client"), Logger))
    , TimeProvider_(CreateTimeProvider(RetryableClient_->GetTimestampProvider(), Context_->ClockClusterTag))
    , TransactionManager_(CreateTransactionManager())
    , DynamicContext_(std::move(dynamicContext))
    , DynamicParameters_(DynamicPointerCast<IComputation::TDynamicParameters>(
        TRegistry::Get()->ParseDynamicComputationParameters(Context_->ComputationSpec, DynamicContext_->DynamicComputationSpec)))
    , DynamicPartitionSpec_(DynamicPointerCast<IComputation::TDynamicPartitionSpec>(
        TRegistry::Get()->ParseDynamicComputationPartitionSpec(Context_->ComputationSpec, DynamicContext_->DynamicPartitionSpec->ComputationPartitionSpec)))
{
    YT_VERIFY(Parameters_);
    YT_VERIFY(DynamicParameters_);
    YT_VERIFY(DynamicPartitionSpec_);
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    if (!JobThrottlerFactory_) {
        StandaloneThrottlerFactory_ = NDistributedThrottler::CreateWorkerThrottlerFactory(
            DynamicContext_->Throttlers,
            NRpc::CreateRoamingChannel(New<TControllerChannelProvider>(Context_->DistributedThrottlerControllerChannelProvider)));
        JobThrottlerFactory_ = StandaloneThrottlerFactory_->CreateFactoryForComputation(
            ToString(Context_->Job->JobId),
            Context_->StatusProfiler->WithPrefix("/throttlers"),
            Logger.WithTag("Factory", "Throttler"),
            Context_->Profiler.WithPrefix("/throttlers"),
            std::string(Context_->Partition->ComputationId.Underlying()));
        JobThrottlerFactory_->SetQuotaClasses(GetDynamicSpec()->GetThrottlerQuotaClasses());
    }

    // TODO(mikari): move dynamic spec to ctor.
    RetryableClient_->Reconfigure(GetDynamicSpec()->RetryableRequest);
    TransactionManager_->Reconfigure(GetDynamicSpec()->RetryableRequest);

    // Subscribe to reconfigure to update CurrentDynamic* fields and call ReconfigureCallbacks_.
    SubscribeOnReconfigure(BIND(
        [this] () {
            // RetryableClient and TransactionManager reconfiguration.
            RetryableClient_->Reconfigure(GetDynamicSpec()->RetryableRequest);
            TransactionManager_->Reconfigure(GetDynamicSpec()->RetryableRequest);
        }),
        EWatchReconfigure::DynamicComputationSpec);
}

TComputationBase::~TComputationBase() = default;

void TComputationBase::Reconfigure(TDynamicComputationContextPtr dynamicContext)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    PendingDynamicContext_ = std::move(dynamicContext);
    StateChanged_.Load().TrySet();
}

void TComputationBase::UpdateWatermarkState(TWatermarkStatePtr watermarkState)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    PendingWatermarkState_ = std::move(watermarkState);
}

template <class TInputs>
void TComputationBase::SetPendingInputs(const TInputs& current, std::optional<TInputs>* pending, TInputs inputs)
{
    std::optional<TInputs> previous;
    auto guard = Guard(InputsLock_);
    previous.swap(*pending);
    const auto& next = pending->emplace(std::move(inputs));
    for (const auto& streamId : GetSpec()->InputStreamIds) {
        if (GetInputState(current, streamId) != GetInputState(next, streamId)) {
            guard.Release();
            StateChanged_.Load().TrySet();
            return;
        }
    }
}

void TComputationBase::SetInputTraverse(THashMap<TStreamId, TStreamTraverseDataPtr> inputStreams)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    SetPendingInputs(InputTraverse_, &PendingInputTraverse_, std::move(inputStreams));
}

void TComputationBase::SetInputProgress(THashMap<TStreamId, TStreamProgressPtr> inputStreams)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    SetPendingInputs(InputProgress_, &PendingInputProgress_, std::move(inputStreams));
}

const TComputationContextPtr& TComputationBase::GetContext() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();
    YT_VERIFY(Context_);
    return Context_;
}

const ITimeProviderPtr& TComputationBase::GetTimeProvider() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();
    return TimeProvider_;
}

const TComputationSpecPtr& TComputationBase::GetSpec() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();
    return GetContext()->ComputationSpec;
}

TDynamicComputationContextPtr TComputationBase::GetDynamicContext() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    YT_VERIFY(DynamicContext_);
    return DynamicContext_;
}

TDynamicComputationSpecPtr TComputationBase::GetDynamicSpec() const
{
    return GetDynamicContext()->DynamicComputationSpec;
}

IComputation::TParametersPtr TComputationBase::GetParametersBase() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();
    YT_VERIFY(Parameters_);
    return Parameters_;
}

IComputation::TDynamicParametersPtr TComputationBase::GetDynamicParametersBase() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    YT_VERIFY(DynamicParameters_);
    return DynamicParameters_;
}

IComputation::TDynamicPartitionSpecPtr TComputationBase::GetDynamicPartitionSpecBase() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    YT_VERIFY(DynamicPartitionSpec_);
    return DynamicPartitionSpec_;
}

i64 TComputationBase::GetSpecGeneration() const
{
    return GetDynamicContext()->SpecGeneration;
}

const NTableClient::TTableSchemaPtr& TComputationBase::GetKeySchema() const
{
    return GetContext()->ComputationSpec->GroupBySchema;
}

TWatermarkStatePtr TComputationBase::GetWatermarkState() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    YT_VERIFY(WatermarkState_);
    return WatermarkState_;
}

NConcurrency::IThroughputThrottlerPtr TComputationBase::GetThrottlerOrThrow(const TThrottlerId& throttlerId)
{
    return JobThrottlerFactory_->GetClientOrThrow(throttlerId.Underlying());
}

NConcurrency::IThroughputThrottlerPtr TComputationBase::TryGetThrottler(const TThrottlerId& throttlerId)
{
    return JobThrottlerFactory_->TryGetClient(throttlerId.Underlying());
}

EStreamState TComputationBase::GetInputStreamState(const TStreamId& streamId) const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    if (GetContext()->ProgressMode == EProgressMode::InflightWindows) {
        const auto* input = InputProgress_.FindPtr(streamId);
        return input && (*input)->Epoch == GetSpecGeneration() ? (*input)->State : EStreamState::Active;
    }
    const auto* input = InputTraverse_.FindPtr(streamId);
    return input ? (*input)->State : EStreamState::Active;
}

TSystemTimestamp TComputationBase::GetInputStreamSystemWatermark(const TStreamId& streamId) const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    if (GetContext()->ProgressMode == EProgressMode::InflightWindows) {
        const auto* input = InputProgress_.FindPtr(streamId);
        return input ? (*input)->SystemWatermark : ZeroSystemTimestamp;
    }
    const auto* input = InputTraverse_.FindPtr(streamId);
    return input ? (*input)->SystemWatermark : ZeroSystemTimestamp;
}

TSystemTimestamp TComputationBase::GetInputSystemWatermark() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    auto watermark = InfinitySystemTimestamp;
    const auto& inputs = GetSpec()->InputStreamIds;
    for (const auto& streamId : inputs) {
        watermark = std::min(watermark, GetInputStreamSystemWatermark(streamId));
    }
    return inputs.empty() ? ZeroSystemTimestamp : watermark;
}

bool TComputationBase::IsFinished(const THashMap<TStreamId, TInflightStreamTraverseDataPtr>& inflights) const
{
    for (const auto& streamId : GetSpec()->InputStreamIds) {
        if (GetInputStreamState(streamId) != EStreamState::Completed) {
            return false;
        }
    }
    for (const auto& [_, inflight] : inflights) {
        if (!inflight->Empty) {
            return false;
        }
    }
    return true;
}

EPartitionState TComputationBase::GetPartitionState() const
{
    return GetContext()->Partition->State;
}

TJobId TComputationBase::GetJobId() const
{
    return GetContext()->Job->JobId;
}

const TComputationId& TComputationBase::GetComputationId() const
{
    return GetContext()->Partition->ComputationId;
}

TPartitionId TComputationBase::GetPartitionId() const
{
    return GetContext()->Partition->PartitionId;
}

IRetryableClientPtr TComputationBase::GetRetryableClient() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    YT_VERIFY(RetryableClient_);
    return RetryableClient_;
}

NTables::TTransactionManagerPtr TComputationBase::GetTransactionManager() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    YT_VERIFY(TransactionManager_);
    return TransactionManager_;
}

TMessageBuilder TComputationBase::MakeOutputMessageBuilder(std::optional<TStreamId> streamId, TMessageBuilder::TInitFunction init) const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    if (!streamId) {
        if (GetSpec()->OutputStreamIds.size() == 1) {
            streamId = *GetSpec()->OutputStreamIds.begin();
        } else {
            THROW_ERROR_EXCEPTION("Impossible to guess output stream");
        }
    }

    return TMessageBuilder(
        *streamId,
        GetContext()->StreamSpecStorage->GetSchema(*streamId),
        std::move(init));
}

TMessage TComputationBase::ConvertToOutputMessage(const TMessage& message, std::optional<TStreamId> streamId) const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    if (!streamId) {
        if (GetSpec()->OutputStreamIds.size() == 1) {
            streamId = *GetSpec()->OutputStreamIds.begin();
        } else {
            THROW_ERROR_EXCEPTION("Impossible to guess output stream");
        }
    }

    auto spec = GetContext()->StreamSpecStorage->GetSpec(*streamId);
    auto outputMessage = ConvertMessageToNewSchema(message, spec->Schema, GetContext()->ConverterCache);
    outputMessage.StreamId = *streamId;
    return outputMessage;
}

TTimer TComputationBase::MakeTimer(
    const TKey& key,
    const TStreamId& streamId,
    const TSystemTimestamp& triggerTimestamp,
    const TSystemTimestamp& eventTimestamp) const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    TTimer timer;
    timer.Key = key;
    timer.KeySchema = GetKeySchema();
    timer.StreamId = streamId;
    timer.TriggerTimestamp = triggerTimestamp;
    timer.EventTimestamp = eventTimestamp;
    return timer;
}

TNodeTraverseDataPtr TComputationBase::GetNodeTraverse()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return NodeTraverse_.Acquire();
}

void TComputationBase::ApplyPendingStates()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    // Arm the next wakeup before consuming pending updates.
    if (StateChanged_.Load().IsSet()) {
        StateChanged_.Store(NewPromise<void>());
    }

    if (auto pending = PendingWatermarkState_.Exchange(nullptr)) {
        WatermarkState_ = std::move(pending);
    }
    {
        std::optional<TStreamsTraverse> traverse;
        std::optional<TInputProgress> progress;
        auto guard = Guard(InputsLock_);
        traverse.swap(PendingInputTraverse_);
        progress.swap(PendingInputProgress_);
        if (traverse) {
            InputTraverse_.swap(*traverse);
        }
        if (progress) {
            InputProgress_.swap(*progress);
        }
    }
    if (auto pending = PendingDynamicContext_.Exchange(nullptr)) {
        EWatchReconfigure mask = EWatchReconfigure::Never;
        if (pending->SpecGeneration != DynamicContext_->SpecGeneration) {
            mask |= EWatchReconfigure::SpecGeneration;
        }
        if (pending->DynamicComputationSpec != DynamicContext_->DynamicComputationSpec) {
            mask |= EWatchReconfigure::DynamicComputationSpec;
            DynamicParameters_ = DynamicPointerCast<IComputation::TDynamicParameters>(
                TRegistry::Get()->ParseDynamicComputationParameters(GetSpec(), pending->DynamicComputationSpec));
            YT_VERIFY(DynamicParameters_);
        }
        if (pending->DynamicPartitionSpec != DynamicContext_->DynamicPartitionSpec) {
            mask |= EWatchReconfigure::DynamicPartitionSpec;
            DynamicPartitionSpec_ = DynamicPointerCast<IComputation::TDynamicPartitionSpec>(
                TRegistry::Get()->ParseDynamicComputationPartitionSpec(GetSpec(), pending->DynamicPartitionSpec->ComputationPartitionSpec));
            YT_VERIFY(DynamicPartitionSpec_);
        }

        if (StandaloneThrottlerFactory_) {
            StandaloneThrottlerFactory_->Reconfigure(pending->Throttlers);
            JobThrottlerFactory_->SetQuotaClasses(pending->DynamicComputationSpec->GetThrottlerQuotaClasses());
        }
        DynamicContext_ = std::move(pending);

        if (mask != EWatchReconfigure::Never) {
            for (const auto& [callback, callbackMask] : ReconfigureCallbacks_) {
                if ((mask & callbackMask) != EWatchReconfigure::Never) {
                    callback();
                }
            }
        }
    }
}

TFuture<void> TComputationBase::GetStateChangedFuture() const
{
    return StateChanged_.Load().ToFuture();
}

void TComputationBase::SubscribeOnReconfigure(NYT::TCallback<void()> callback, IComputation::EWatchReconfigure watchReconfigureMask)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    ReconfigureCallbacks_.push_back(std::pair(std::move(callback), watchReconfigureMask));
}

bool TComputationBase::UpdateTraverse(
    TSystemTimestamp reportTime,
    TSystemTimestamp systemWatermark,
    const THashMap<TStreamId, TInflightStreamTraverseDataPtr>& inflights,
    i64 iterationCycle,
    THashMap<TStreamId, TStreamProgressReportPtr>* streamReports)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    YT_TLOG_INFO("Building traverse")
        .With("Inflights", ConvertToYsonString(inflights, NYson::EYsonFormat::Text));

    ValidateComputationInflights(inflights, GetSpec());

    auto traverseData = New<TNodeTraverseData>();
    traverseData->ReportTime = reportTime;
    traverseData->IterationCycle = iterationCycle;

    if (GetContext()->ProgressMode == EProgressMode::InflightWindows) {
        for (const auto& streamId : GetSpec()->InputStreamIds) {
            auto stream = New<TStreamTraverseData>();
            if (auto it = InputProgress_.find(streamId); it != InputProgress_.end()) {
                const auto& progress = it->second;
                stream->Epoch = progress->Epoch;
                stream->State = progress->State;
                stream->SystemWatermark = progress->SystemWatermark;
                stream->EventWatermark = progress->EventWatermark;
            }
            traverseData->Streams.emplace(streamId, std::move(stream));
        }
    } else {
        for (const auto& streamId : GetSpec()->InputStreamIds) {
            const auto* input = InputTraverse_.FindPtr(streamId);
            traverseData->Streams.emplace(streamId, input ? CloneYsonStruct(*input) : New<TStreamTraverseData>());
        }
    }

    for (const auto& streamId : TopologicalStreamOrder_) {
        if (!inflights.contains(streamId)) {
            continue;
        }

        std::vector<TStreamTraverseDataPtr> input;
        input.push_back(
            GetOrDefault(
                traverseData->Streams,
                streamId,
                MakeCompletedStreamTraverseData(
                    GetSpecGeneration(),
                    /*systemWatermark*/ systemWatermark,
                    /*eventWatermark*/ reportTime)));

        // Completing and Interrupting partitions do not consume input messages anymore.
        if (GetPartitionState() == EPartitionState::Executing) {
            auto parents = GetOrDefault(GetSpec()->StreamsDependency, streamId, {});
            for (const auto& parentStreamId : parents) {
                if (streamId == parentStreamId && GetSpec()->TimerStreams.contains(streamId) && GetSpec()->AllowTimerSelfDependency) {
                    continue;
                }
                input.push_back(GetOrCrash(traverseData->Streams, parentStreamId));
            }
        }

        auto parentStream = MergeStreamTraverseData(input, EInflightMerge::None);
        if (!GetSpec()->InputStreamIds.contains(streamId)) {
            // Computation-created messages have system timestamps independent from their parents.
            parentStream->SystemWatermark = systemWatermark;
        }

        traverseData->Streams[streamId] = ApplyInflightTraverseData(
            parentStream,
            GetOrCrash(inflights, streamId));
    }

    bool isFinished = true;
    for (const auto& [streamId, stream] : traverseData->Streams) {
        isFinished &= stream->State == EStreamState::Completed;
        if (streamReports) {
            auto report = New<TStreamProgressReport>();
            report->State = stream->State;
            report->SystemWatermark = stream->SystemWatermark;
            report->EventWatermark = stream->EventWatermark;
            report->InflightMetrics = stream->InflightMetrics;
            report->MinTriggerTimestamp = stream->MinTriggerTimestamp;
            streamReports->emplace(streamId, std::move(report));
        }
    }

    YT_TLOG_INFO("Built traverse")
        .With("TraverseData", ConvertToYsonString(traverseData, NYson::EYsonFormat::Text));
    NodeTraverse_.Store(std::move(traverseData));
    YT_TLOG_INFO("Traverse updated")
        .With("IsFinished", isFinished);

    return isFinished;
}

NTables::TTransactionManagerPtr TComputationBase::CreateTransactionManager() const
{
    auto transactionContext = New<NTables::TTransactionManagerContext>();
    transactionContext->Client = Context_->GetClient();
    transactionContext->PipelinePath = Context_->PipelinePath;
    transactionContext->LoadThroughputThrottler = Context_->LoadThroughputThrottler;
    transactionContext->Logger = Logger;
    transactionContext->Profiler = GetContext()->Profiler;
    transactionContext->LeaseId = Context_->Job->LeaseId;
    transactionContext->PartitionId = Context_->Partition->PartitionId;
    transactionContext->ClockClusterTag = Context_->ClockClusterTag;
    transactionContext->DyntableLease = Context_->Job->DyntableLease;
    transactionContext->JobId = Context_->Job->JobId;
    transactionContext->StatusProfiler = Context_->StatusProfiler;
    return New<NTables::TTransactionManager>(transactionContext, New<TDynamicRetryableRequestSpec>());
}

////////////////////////////////////////////////////////////////////////////////

TRootOutputCollector::TRootOutputCollector(
    TComputationSpecPtr spec,
    IMetaSetterPtr metaSetter,
    bool supportsDistribute,
    EFailureHandlerMode failureHandlerMode)
    : Spec_(std::move(spec))
    , MetaSetter_(std::move(metaSetter))
    , SupportsDistribute_(supportsDistribute)
    , FailureHandlerMode_(failureHandlerMode)
    , FrontierDeduplicationAllowed_(Spec_ && Spec_->AllowsFrontierDeduplicationOfOutputs())
{ }

IOutputCollectorPtr TRootOutputCollector::SetParents(
    const std::vector<TInputMessageConstPtr>& messages,
    const std::vector<TInputTimerConstPtr>& timers,
    const std::vector<TInputVisitConstPtr>& visits)
{
    return New<TOutputCollector>(MakeStrong(this), New<TMessageParents>(messages, timers, visits));
}

void TRootOutputCollector::AddMessage(
    TMessage&& message,
    const TMessageParentsConstPtr& parents,
    const TOutputMessageIdSuffix& messageIdSuffix,
    bool distribute)
{
    if (!distribute && !SupportsDistribute_) {
        // Non-source computations cannot advance the watermark from a dropped message, so a
        // |distribute| = false message is simply not emitted. (Source computations keep it
        // out of the output but still let it advance the watermark — handled below.)
        return;
    }

    // The meta setter rejects suffixes the computation cannot use at all, as in transforms.
    auto setterResult = MetaSetter_->Fill(message, parents, messageIdSuffix);

    // Frontiers require stable keys, count and order on replay. Other suffix modes permit these to vary.
    const auto suffixMode = messageIdSuffix.GetMode();
    const auto* suffixName = suffixMode == TOutputMessageIdSuffix::EMode::PayloadHash ? "payload_hash" : "user_defined";
    THROW_ERROR_EXCEPTION_IF(
        FrontierDeduplicationAllowed_ && suffixMode != TOutputMessageIdSuffix::EMode::SequenceNumber,
        "Output message ID suffix %Qv requires \"disable_frontier_deduplication\" in the computation spec",
        suffixName)
        .With("computation_class_name", Spec_->ComputationClassName)
        .With("stream_id", message.StreamId);

    if (distribute) {
        LineageAccumulator_.Add(message, setterResult.ActualParentMessageIds);
    }
    Result_.OutputMessages.push_back(std::move(message));
    if (SupportsDistribute_) {
        Result_.OutputMessagesDistribute.push_back(distribute);
    }
    Result_.OutputMessagesParentMessageIds.push_back(std::move(setterResult.ActualParentMessageIds));
}

void TRootOutputCollector::AddTimer(TTimer&& timer, const TMessageParentsConstPtr& parents)
{
    auto setterResult = MetaSetter_->Fill(timer, parents);
    LineageAccumulator_.Add(timer, setterResult.ActualParentMessageIds);
    Result_.OutputTimers.push_back(std::move(timer));
    Result_.OutputTimersParentMessageIds.push_back(std::move(setterResult.ActualParentMessageIds));
}

void TRootOutputCollector::AddFailedMessage(const TInputMessageConstPtr& message, const TError& reason)
{
    THROW_ERROR_EXCEPTION_UNLESS(FailureHandlerMode_ != EFailureHandlerMode::Unsupported, "Failed message capture is supported only by transform and materialized source computations");
    THROW_ERROR_EXCEPTION_UNLESS(FailureHandlerMode_ == EFailureHandlerMode::Enabled, "Failure handler is disabled in the pipeline spec");

    Result_.FailedMessages.push_back({message, reason});
}

void TRootOutputCollector::AddTask(TAsyncProcessorDescriptorPtr processor, TYsonMessagePtr task, const TMessageParentsConstPtr& parents)
{
    THROW_ERROR_EXCEPTION_UNLESS(task, "Task of async processor %Qv is null", processor->Name);
    THROW_ERROR_EXCEPTION_UNLESS(
        parents->ParentTimers.size() == 1 && parents->ParentMessages.empty() && parents->ParentVisits.empty(),
        "A task of async processor %Qv must have a single parent, a swift timer; "
        "got %v parent messages, %v parent timers and %v parent visits",
        processor->Name,
        parents->ParentMessages.size(),
        parents->ParentTimers.size(),
        parents->ParentVisits.size());
    const auto& rootTimer = parents->ParentTimers[0];
    THROW_ERROR_EXCEPTION_UNLESS(GetOrCrash(Spec_->TimerStreams, rootTimer->StreamId)->Swift,
        "Timer %v of stream %Qv is not swift, so it cannot start a task of async processor %Qv",
        rootTimer->MessageId,
        rootTimer->StreamId,
        processor->Name);
    THROW_ERROR_EXCEPTION_UNLESS(Result_.TaskRootTimerIds.insert(rootTimer->MessageId).second,
        "Timer %v gets two tasks in one epoch, but a chain of tasks is linear",
        rootTimer->MessageId);
    Result_.Tasks.push_back({
        .Processor = std::move(processor),
        .Task = std::move(task),
        .RootTimer = rootTimer,
    });
}

TRootOutputCollector::TTransformResult TRootOutputCollector::CollectResult()
{
    YT_VERIFY(Result_.OutputMessages.size() == Result_.OutputMessagesParentMessageIds.size());
    YT_VERIFY(!SupportsDistribute_ || Result_.OutputMessages.size() == Result_.OutputMessagesDistribute.size());
    YT_VERIFY(Result_.OutputTimers.size() == Result_.OutputTimersParentMessageIds.size());
    Result_.LineageDelta = LineageAccumulator_.Finish();
    return std::exchange(Result_, TTransformResult{});
}

////////////////////////////////////////////////////////////////////////////////

TOutputCollector::TOutputCollector(TRootOutputCollectorPtr rootCollector, const TMessageParentsConstPtr& parents)
    : RootCollector_(std::move(rootCollector))
    , Parents_(parents)
{ }

IOutputCollectorPtr TOutputCollector::SetParents(
    const std::vector<TInputMessageConstPtr>& messages,
    const std::vector<TInputTimerConstPtr>& timers,
    const std::vector<TInputVisitConstPtr>& visits)
{
    return RootCollector_->SetParents(messages, timers, visits);
}

void TOutputCollector::DoAddMessage(TMessage&& message, TAddMessageOptions options)
{
    RootCollector_->AddMessage(std::move(message), Parents_, options.MessageIdSuffix, options.Distribute);
}

void TOutputCollector::DoAddFailedMessage(const TInputMessageConstPtr& message, const TError& reason)
{
    RootCollector_->AddFailedMessage(message, reason);
}

void TOutputCollector::AddTimer(TSystemTimestamp triggerTimestamp, std::optional<TSystemTimestamp> eventTimestamp)
{
    TTimer timer;
    timer.TriggerTimestamp = triggerTimestamp;
    if (eventTimestamp) {
        timer.EventTimestamp = *eventTimestamp;
    }
    AddTimer(std::move(timer));
}

void TOutputCollector::AddTimer(const TStreamId& streamId, TSystemTimestamp triggerTimestamp, std::optional<TSystemTimestamp> eventTimestamp)
{
    TTimer timer;
    timer.StreamId = streamId;
    timer.TriggerTimestamp = triggerTimestamp;
    if (eventTimestamp) {
        timer.EventTimestamp = *eventTimestamp;
    }
    AddTimer(std::move(timer));
}

void TOutputCollector::AddTimer(TTimer&& timer)
{
    RootCollector_->AddTimer(std::move(timer), Parents_);
}

void TOutputCollector::DoAddTask(const TAsyncProcessorDescriptorPtr& processor, TYsonMessagePtr task)
{
    RootCollector_->AddTask(processor, std::move(task), Parents_);
}

////////////////////////////////////////////////////////////////////////////////

void TUniversalComputationBase::TExtendedParameters::Register(TRegistrar /*registrar*/)
{ }

void TUniversalComputationBase::TExtendedDynamicParameters::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TPendingDistributedOutputs::PushNormal(TOutputMessageConstPtr&& message)
{
    auto guard = Guard(Lock_);
    if (Finished_) {
        return;
    }
    Normal_.emplace_back(std::move(message));
}

void TPendingDistributedOutputs::PushInit(TOutputMessageConstPtr&& message)
{
    auto guard = Guard(Lock_);
    if (Finished_) {
        return;
    }
    Init_.emplace_back(std::move(message));
}

std::pair<TPendingDistributedOutputs::TDeque, TPendingDistributedOutputs::TDeque>
TPendingDistributedOutputs::Extract(bool finish)
{
    auto guard = Guard(Lock_);
    Finished_ |= finish;
    return {std::exchange(Normal_, {}), std::exchange(Init_, {})};
}

////////////////////////////////////////////////////////////////////////////////

TUniversalComputationBase::TUniversalComputationBase(
    TComputationContextPtr context,
    TDynamicComputationContextPtr dynamicContext)
    : TComputationBase(std::move(context), std::move(dynamicContext))
    , StateManager_(CreateStateManager())
    , HasVisitorDrivenJoiners_(ComputeHasVisitorDrivenJoiners())
    , ActiveSourceStreamId_(CreateActiveSourceStreamId())
    , ActiveSource_(CreateActiveSource())
    , Sinks_()
    , InputStore_(CreateInputStore())
    , TimerStore_(CreateTimerStore())
    , OutputStore_(CreateOutputStore())
    , KeyVisitors_(CreateKeyVisitors())
    , AsyncProcessorManager_(New<TAsyncProcessorManager>(
        GetContext()->SerializedInvoker,
        GetContext()->Profiler.WithPrefix("/async_processors"),
        Logger))
    , Tracer_(CreateComputationTracer(GetContext(), GetSpec(), GetDynamicSpec()->Tracer))
    , EventTimestampAssigner_(CreateEventTimestampAssigner(GetSpec()->WatermarkStrategy->EventTimestampAssigner))
    , Filter_(CreateMessageFilter(GetDynamicSpec()->SkipIfExpression))
    , StartTime_(TInstant::Now())
    , InputSkippedByExpressionCounter_(GetContext()->Profiler.WithPrefix("/input_streams").Counter("/skipped_by_expression_count"))
    , RunIterationStartPromise_(NewPromise<void>())
    , BeforeCommitInIterationPromise_(NewPromise<void>())
    , RunIterationFinishPromise_(NewPromise<void>())
    , EpochTimer_(GetContext()->Profiler.Timer("/epoch_time"))
    , EpochCounter_(GetContext()->Profiler.Counter("/epoch"))
    , StreamMessageCounters_(CreateStreamMessageCounters(GetContext()->Profiler.WithPrefix("/watermark_info"), GetSpec()))
    , InputEventLagObserver_(GetContext()->Profiler.WithPrefix("/event_lag/input"), GetInputEventLagStreamIds(GetSpec()))
    , OutputEventLagObserver_(GetContext()->Profiler.WithPrefix("/event_lag/output"), GetOutputEventLagStreamIds(GetSpec()))
    , PendingProcessedOutputs_(New<TPendingDistributedOutputs>())
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    SubscribeOnReconfigure(BIND(
        [this] () {
            for (const auto& [sinkId, sink] : Sinks_) {
                auto dynamicSinkContext = New<TDynamicSinkContext>();
                dynamicSinkContext->DynamicSinkSpec = GetOrDefault(GetDynamicSpec()->Sinks, sinkId, New<TDynamicSinkSpec>());
                dynamicSinkContext->DynamicComputationSpec = GetDynamicSpec();
                sink->Reconfigure(dynamicSinkContext);
            }
            if (TimerStore_) {
                auto dynamicTimerStoreContext = New<TDynamicTimerStoreContext>();
                dynamicTimerStoreContext->DynamicTimerStoreSpec = GetDynamicSpec()->TimerStore;
                dynamicTimerStoreContext->Draining = GetDynamicSpec()->Draining;
                dynamicTimerStoreContext->MaxRowsPerBatch = GetDynamicSpec()->MaxRowsPerBatch;
                TimerStore_->Reconfigure(std::move(dynamicTimerStoreContext));
            }
            if (InputStore_) {
                InputStore_->Reconfigure(GetDynamicSpec()->InputStore);
            }
            for (const auto& [streamId, visitor] : KeyVisitors_) {
                auto dynamicContext = New<TDynamicKeyVisitorContext>();
                dynamicContext->DynamicSpec = GetOrDefault(
                    GetDynamicSpec()->KeyVisitorStreams,
                    streamId,
                    New<TDynamicKeyVisitorStreamSpec>());
                dynamicContext->Draining = GetDynamicSpec()->Draining;
                visitor->Reconfigure(std::move(dynamicContext));
            }
            Filter_->Reconfigure(GetDynamicSpec()->SkipIfExpression);
            OutputStore_->Reconfigure(GetDynamicSpec()->OutputStore);
            Tracer_->Reconfigure(GetDynamicSpec()->Tracer);
            auto dynamicManagerContext = New<TDynamicJobStateManagerContext>();
            dynamicManagerContext->StateManager = GetDynamicSpec()->StateManager;
            dynamicManagerContext->ExternalStateManagers = GetDynamicSpec()->ExternalStateManagers;
            dynamicManagerContext->ExternalStateJoiners = GetDynamicSpec()->ExternalStateJoiners;
            dynamicManagerContext->StateJoiners = GetDynamicSpec()->StateJoiners;
            StateManager_->Reconfigure(std::move(dynamicManagerContext));
        }),
        EWatchReconfigure::DynamicComputationSpec);

    SubscribeOnReconfigure(BIND(
        [this] () {
            if (ActiveSource_) {
                YT_VERIFY(ActiveSourceStreamId_);
                auto dynamicSourceContext = New<TDynamicSourceContext>();
                dynamicSourceContext->DynamicSourceSpec = GetPatchedDynamicSourceSpec(GetDynamicSpec(), *ActiveSourceStreamId_);
                dynamicSourceContext->DynamicPartitionSpec = GetDynamicContext()->DynamicPartitionSpec->ActiveSource;
                dynamicSourceContext->AvailabilityGroupUnavailable = GetDynamicContext()->DynamicPartitionSpec->AvailabilityGroupUnavailable;
                ActiveSource_->Reconfigure(dynamicSourceContext);
            }
        }),
        EWatchReconfigure::AnySpec);
}

TUniversalComputationBase::~TUniversalComputationBase()
{
    PendingProcessedOutputs_->Extract(/*finish*/ true);
    if (ActiveSource_) {
        ActiveSource_->Terminate();
    }
    for (const auto& [_, visitor] : KeyVisitors_) {
        visitor->Stop();
    }
}

TComputationStatusPtr TUniversalComputationBase::GetStatus()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto status = New<TComputationStatus>();
    if (GetParameters()->KeyCountPartitioning->Enable) {
        status->ObservedKeys = KeyCountObserver_.GetKeys();
    }
    bool refreshSourceHealth = false;
    {
        auto guard = Guard(InflightHistoryLock_);
        status->InflightHistory.reserve(InflightHistory_.size());
        for (const auto& sample : InflightHistory_) {
            status->InflightHistory.push_back(sample.Point);
        }
        if (InflightHistory_.empty() && LatestInflightPoint_) {
            status->InflightHistory.push_back(LatestInflightPoint_);
        }
        status->NodeTraverse = PublishedNodeTraverse_;
        status->StreamReports = PublishedStreamReports_;
        refreshSourceHealth = SourceHealthRefreshEnabled_ && !std::exchange(SourceHealthRefreshPending_, true);
    }
    if (refreshSourceHealth) {
        GetContext()->SerializedInvoker->Invoke(BIND(&TUniversalComputationBase::RefreshSourceHealth, MakeWeak(this)));
    }
    status->ProcessingObservation = ProcessingObservation_.Acquire();
    status->NonEmptyIterationCount = NonEmptyRunIterations_.load();

    {
        auto guard = Guard(LimitsLock_);
        status->InputLimits = InputLimits_;
        status->OutputLimits = OutputLimits_;
    }

    {
        auto partitionStatus = New<TComputationPartitionStatus>();
        if (ActiveSource_) {
            if (auto sourceStatus = ActiveSource_->GetPartitionStatus()) {
                partitionStatus->ActiveSourceStatus = std::move(sourceStatus);
            }
        }
        if (const auto sinks = SinkSnapshot_.Acquire()) {
            for (const auto& [sinkId, sink] : sinks->Sinks) {
                if (auto sinkStatus = sink->GetPartitionStatus()) {
                    partitionStatus->SinkStatuses.emplace(sinkId, std::move(sinkStatus));
                }
            }
        }
        status->PartitionStatus = std::move(partitionStatus);
    }

    for (const auto& [partName, partState] : Tracer_->GetPartStates()) {
        status->EpochPartTimes[partName] = partState.WallTimeEma.SecondsFloat();
    }

    return status;
}

THashMap<std::string, THashMap<TStreamId, TJobEntityLimitStatus>> TUniversalComputationBase::GetExtraInputLimits()
{
    return {};
}

void TBlockedTimeAccountant::Account(TInstant now, TDuration window, const std::vector<TBlockedLimit>& blocked)
{
    const auto elapsed = Window_.Advance(now, window);

    THashSet<std::pair<TStringBuf, TStreamId>> blockedPairs;
    for (const auto& [limitType, streamId] : blocked) {
        blockedPairs.emplace(limitType, streamId);
        Counters_[std::string(limitType)].try_emplace(streamId);
    }
    if (!elapsed) {
        return;
    }

    for (auto& [limitType, streamCounters] : Counters_) {
        for (auto& [streamId, counter] : streamCounters) {
            const bool isBlocked = blockedPairs.contains(std::pair<TStringBuf, TStreamId>{limitType, streamId});
            counter.Inc(isBlocked ? elapsed.SecondsFloat() : 0.0, Window_);
        }
    }
}

void TBlockedTimeAccountant::FillShares(
    THashMap<std::string, THashMap<TStreamId, TJobEntityLimitStatus>>* limits) const
{
    for (const auto& [limitType, streamCounters] : Counters_) {
        for (const auto& [streamId, counter] : streamCounters) {
            const auto share = counter.GetRate(Window_);
            if (share > 0) {
                (*limits)[limitType][streamId].BlockedTimeShare = std::min(share, 1.0);
            }
        }
    }
}

void TUniversalComputationBase::TrimInflightHistory(NTransactionClient::TTimestamp timestamp)
{
    auto guard = Guard(InflightHistoryLock_);
    auto end = std::ranges::partition_point(InflightHistory_, [&] (const TInflightSample& sample) {
        return sample.Point->CommitTimestamp <= timestamp;
    });
    InflightHistory_.erase(InflightHistory_.begin(), end);
}

void TUniversalComputationBase::RefreshSourceHealth()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    NConcurrency::TForbidContextSwitchGuard noSwitch;
    TStreamProgressReportPtr report;
    TNodeTraverseDataPtr node;
    {
        auto guard = Guard(InflightHistoryLock_);
        SourceHealthRefreshPending_ = false;
        if (!SourceHealthRefreshEnabled_) {
            return;
        }
        report = GetOrCrash(PublishedStreamReports_, *ActiveSourceStreamId_);
        node = PublishedNodeTraverse_;
    }

    auto unavailableTimestamp = report->InflightMetrics->UnavailableTimestamp;
    try {
        ActiveSource_->RefreshUnavailableTimestamp(&unavailableTimestamp);
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to refresh source availability")
            .With(TError(ex));

        return;
    }
    if (report->InflightMetrics->UnavailableTimestamp == unavailableTimestamp) {
        return;
    }
    auto updatedReport = CloneYsonStruct(report);
    updatedReport->InflightMetrics->UnavailableTimestamp = unavailableTimestamp;

    if (node) {
        auto updatedNode = New<TNodeTraverseData>();
        updatedNode->ReportTime = node->ReportTime;
        updatedNode->IterationCycle = node->IterationCycle;
        updatedNode->Streams = node->Streams;
        auto& source = GetOrCrash(updatedNode->Streams, *ActiveSourceStreamId_);
        source = CloneYsonStruct(source);
        source->InflightMetrics = updatedReport->InflightMetrics;
        node = std::move(updatedNode);
    }

    auto guard = Guard(InflightHistoryLock_);
    GetOrCrash(PublishedStreamReports_, *ActiveSourceStreamId_) = std::move(updatedReport);
    PublishedNodeTraverse_ = std::move(node);
}

void TUniversalComputationBase::CommitInitialSourceProgress()
{
    const auto& generator = GetSpec()->WatermarkStrategy->WatermarkGenerator;
    if (GetContext()->ProgressMode == EProgressMode::InflightWindows && generator && generator->UnavailablePartitionGroups) {
        // Fence the restored position before the first read can block.
        const auto& manager = GetTransactionManager();
        CommitTimestamp_ = WaitFor(manager->CommitTransactionWithTimestamp(manager->CreateTransaction(), NTables::EEmptyTransactionPolicy::ForceCommit))
            .ValueOrThrow();
    }
}

void TUniversalComputationBase::FillInflightBounds(
    TInflightPoint::TBoundsMap* result,
    TSystemTimestamp reportTime,
    TSystemTimestamp outputSystemWatermark,
    const THashMap<TStreamId, TInflightStreamTraverseDataPtr>& inflights) const
{
    // Insert in order to avoid shifting the tail for every stream in a wide computation.
    using TEntry = THashMap<TStreamId, TInflightStreamTraverseDataPtr>::value_type;
    TCompactVector<const TEntry*, 2> ordered;
    ordered.reserve(inflights.size());

    for (const auto& entry : inflights) {
        ordered.push_back(&entry);
    }

    std::ranges::sort(ordered, {}, &TEntry::first);
    result->reserve(ordered.size());

    for (const auto* entry : ordered) {
        const auto& [streamId, inflight] = *entry;
        auto& bounds = (*result)[streamId];
        bounds.Empty = inflight->Empty;
        bounds.Suspended = inflight->Suspended;
        bounds.MinEventTimestamp = inflight->MinEventTimestamp;
        auto systemLimit = reportTime;

        if (GetSpec()->InputStreamIds.contains(streamId)) {
            systemLimit = GetInputStreamSystemWatermark(streamId);

            if (InputStore_) {
                systemLimit = std::min(systemLimit, InputStore_->GetSystemWatermark());
            }
        } else if (GetSpec()->OutputStreamIds.contains(streamId)) {
            systemLimit = outputSystemWatermark;
        }

        bounds.MinSystemTimestamp = std::min(inflight->MinSystemTimestamp.value_or(systemLimit), systemLimit);
    }
}

void TUniversalComputationBase::RecordInflightPoint(
    THashMap<TStreamId, TStreamProgressReportPtr> streamReports,
    TSystemTimestamp reportTime,
    TSystemTimestamp outputSystemWatermark,
    const THashMap<TStreamId, TInflightStreamTraverseDataPtr>& inflights)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    auto node = GetNodeTraverse();
    const auto commitTimestamp = std::exchange(CommitTimestamp_, std::nullopt);
    TInflightPointPtr point;
    if (commitTimestamp && *commitTimestamp != NTransactionClient::NullTimestamp) {
        point = New<TInflightPoint>();
        point->Epoch = GetSpecGeneration();
        point->CommitTimestamp = *commitTimestamp;
        FillInflightBounds(&point->Bounds, reportTime, outputSystemWatermark, inflights);

        const auto& generator = GetSpec()->WatermarkStrategy->WatermarkGenerator;
        if (ActiveSourceStreamId_ && generator) {
            if (generator->IdlePartitions) {
                point->IdleTimestamp = GetPartitionLastIdleTimestamp(node, GetSpec(), *ActiveSourceStreamId_);
            }
            point->UnavailableTimestamp = GetOrCrash(inflights, *ActiveSourceStreamId_)->InflightMetrics->UnavailableTimestamp;
        }
    }

    auto guard = Guard(InflightHistoryLock_);
    PublishedNodeTraverse_ = std::move(node);
    PublishedStreamReports_ = std::move(streamReports);
    const auto& generator = GetSpec()->WatermarkStrategy->WatermarkGenerator;
    SourceHealthRefreshEnabled_ = point && ActiveSource_ && generator && generator->UnavailablePartitionGroups &&
        GetContext()->ProgressMode == EProgressMode::InflightWindows;
    const bool windowMode = GetContext()->ProgressMode == EProgressMode::InflightWindows;
    if (commitTimestamp) {
        if (!point || (windowMode && LatestInflightPoint_ && LatestInflightPoint_->Epoch != point->Epoch)) {
            InflightHistory_.clear();
        }
        LatestInflightPoint_ = point;
    }
    if (point) {
        AppendInflightSample(&InflightHistory_, std::move(point), /*thin*/ windowMode);
    }
}

bool TUniversalComputationBase::UpdateStatus(
    TSystemTimestamp reportTime,
    TSystemTimestamp systemWatermark,
    const THashMap<TStreamId, TInflightStreamTraverseDataPtr>& inflights)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    NTracing::TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Accounting"));

    const bool windowMode = GetContext()->ProgressMode == EProgressMode::InflightWindows;
    THashMap<TStreamId, TStreamProgressReportPtr> streamReports;
    const bool traverseFinished = UpdateTraverse(
        reportTime,
        systemWatermark,
        inflights,
        RunIteration_,
        windowMode ? &streamReports : nullptr);
    RecordInflightPoint(std::move(streamReports), reportTime, systemWatermark, inflights);

    auto inputLimits = GetExtraInputLimits();
    InputBlockedTimeAccountant_.FillShares(&inputLimits);

    THashMap<std::string, THashMap<TStreamId, TJobEntityLimitStatus>> outputLimits;
    BlockedTimeAccountant_.FillShares(&outputLimits);
    {
        auto guard = Guard(LimitsLock_);
        InputLimits_ = std::move(inputLimits);
        OutputLimits_ = std::move(outputLimits);
    }

    return windowMode ? IsFinished(inflights) : traverseFinished;
}

void TUniversalComputationBase::ObserveKeyCountInput(
    const std::vector<TInputMessageConstPtr>& messages,
    const std::vector<TInputTimerConstPtr>& timers,
    const std::vector<TInputVisitConstPtr>& visits)
{
    const auto& config = GetParameters()->KeyCountPartitioning;
    if (!config->Enable) {
        return;
    }
    const auto now = TInstant::Now();
    for (const auto& message : messages) {
        KeyCountObserver_.ObserveKey(message->Key, now);
    }
    for (const auto& timer : timers) {
        KeyCountObserver_.ObserveKey(timer->Key, now);
    }
    for (const auto& visit : visits) {
        KeyCountObserver_.ObserveKey(visit->Key, now);
    }
    if (KeyCountObserver_.GetKeyCount() > config->MaxKeysPerPartition) {
        THROW_ERROR_EXCEPTION(EErrorCode::PartitionKeyLimitExceeded,
            "Partition encountered more keys than its configured limit")
            .With("key_count", KeyCountObserver_.GetKeyCount())
            .With("max_keys_per_partition", config->MaxKeysPerPartition);
    }
}

THashMap<TStreamId, TKeyVisitorPtr> TUniversalComputationBase::CreateKeyVisitors() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    if (GetPartitionState() != EPartitionState::Executing) {
        return {};
    }
    if (GetSpec()->KeyVisitorStreams.empty()) {
        return {};
    }

    auto tableContext = New<NTables::TContext>();
    tableContext->Client = GetRetryableClient();
    tableContext->PipelinePath = GetContext()->PipelinePath;
    tableContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
    tableContext->Logger = Logger;
    tableContext->Profiler = GetContext()->Profiler.WithPrefix("/tables");

    auto keyStatesDynamicSpec = New<TDynamicTableRequestSpec>();
    auto stateTable = New<NTables::TKeyVisitorStates>(tableContext, keyStatesDynamicSpec);

    const auto partitionRange = TKeyRange{
        GetContext()->Partition->LowerKey.value_or(MinKey()),
        GetContext()->Partition->UpperKey.value_or(MaxKey()),
    };

    THashMap<TStreamId, TKeyVisitorPtr> result;
    for (const auto& [streamId, streamSpec] : GetSpec()->KeyVisitorStreams) {
        auto context = New<TKeyVisitorContext>();
        context->ComputationId = GetContext()->Partition->ComputationId;
        context->StreamId = streamId;
        context->Spec = streamSpec;
        context->PartitionRange = partitionRange;
        context->StateManager = StateManager_;
        if (streamSpec->TimeFilter) {
            auto watchedStreams = GetSpec()->InputStreamIds;
            for (const auto& [sourceStreamId, sourceSpec] : GetSpec()->SourceStreams) {
                watchedStreams.insert(sourceStreamId);
            }
            context->TimeFilterCondition = BuildTimerTriggerCondition(*streamSpec->TimeFilter, watchedStreams);
        }
        context->KeyVisitorStates = stateTable;
        context->TimeProvider = GetTimeProvider();
        context->SerializedInvoker = GetContext()->SerializedInvoker;
        context->Logger = Logger.WithTag("KeyVisitorStreamId", streamId);
        context->Profiler = GetContext()->Profiler.WithPrefix("/key_visitor_streams").WithTag("stream_id", streamId.Underlying());
        context->StatusProfiler = GetContext()->StatusProfiler->WithPrefix(Format("/key_visitor/%v", streamId));

        auto dynamicContext = New<TDynamicKeyVisitorContext>();
        dynamicContext->DynamicSpec = GetOrDefault(
            GetDynamicSpec()->KeyVisitorStreams,
            streamId,
            New<TDynamicKeyVisitorStreamSpec>());
        dynamicContext->Draining = GetDynamicSpec()->Draining;

        result[streamId] = New<TKeyVisitor>(std::move(context), std::move(dynamicContext));
    }
    return result;
}

TJobStateManagerPtr TUniversalComputationBase::CreateStateManager() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    auto tableContext = New<NTables::TContext>();
    tableContext->Client = GetRetryableClient();
    tableContext->PipelinePath = GetContext()->PipelinePath;
    tableContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
    tableContext->Logger = Logger;
    tableContext->Profiler = GetContext()->Profiler.WithPrefix("/tables");

    auto managerContext = New<TJobStateManagerContext>();
    managerContext->ComputationId = GetContext()->Partition->ComputationId;
    managerContext->PartitionId = GetContext()->Partition->PartitionId;
    managerContext->StateCache = GetContext()->JobStateCache;
    managerContext->EpochUniqueSeqNoProvider = [weakThis = MakeWeak(this)] {
        auto computation = weakThis.Lock();

        THROW_ERROR_EXCEPTION_UNLESS(computation, "Cannot sync state after computation destruction");

        return computation->GetEpochUniqueSeqNo();
    };
    managerContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
    managerContext->Logger = Logger;
    managerContext->Profiler = GetContext()->Profiler;
    managerContext->StatusProfiler = GetContext()->StatusProfiler;
    managerContext->SerializedInvoker = GetContext()->SerializedInvoker;
    managerContext->KeyStates = New<NTables::TKeyStates>(tableContext, New<TDynamicTableRequestSpec>());
    managerContext->PartitionStates = New<NTables::TPartitionStates>(tableContext, New<TDynamicTableRequestSpec>());
    managerContext->ClientsCache = GetContext()->ClientsCache;
    managerContext->PipelinePath = GetContext()->PipelinePath;
    managerContext->KeySchema = GetKeySchema();
    managerContext->ConverterCache = GetContext()->ConverterCache;
    managerContext->StaticResources = GetContext()->StaticResources;
    managerContext->ExternalStateManagers = GetSpec()->ExternalStateManagers;
    managerContext->ExternalStateJoiners = GetSpec()->ExternalStateJoiners;
    managerContext->StateJoiners = GetSpec()->StateJoiners;

    auto dynamicManagerContext = New<TDynamicJobStateManagerContext>();
    dynamicManagerContext->StateManager = GetDynamicSpec()->StateManager;
    dynamicManagerContext->ExternalStateManagers = GetDynamicSpec()->ExternalStateManagers;
    dynamicManagerContext->ExternalStateJoiners = GetDynamicSpec()->ExternalStateJoiners;
    dynamicManagerContext->StateJoiners = GetDynamicSpec()->StateJoiners;

    return New<TJobStateManager>(std::move(managerContext), std::move(dynamicManagerContext));
}

std::optional<TStreamId> TUniversalComputationBase::CreateActiveSourceStreamId()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    if (GetSpec()->SourceStreams.size() > 0 && GetPartitionState() == EPartitionState::Executing) {
        THROW_ERROR_EXCEPTION_UNLESS(GetContext()->Partition->SourceKey, "Expected SourceKey with source stream id");
        auto [streamId, sourceKey] = SplitUniversalPartitionKey(*GetContext()->Partition->SourceKey);
        return streamId;
    }
    return std::nullopt;
}

ISourcePtr TUniversalComputationBase::CreateActiveSource()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    if (GetSpec()->SourceStreams.size() > 0 && GetPartitionState() == EPartitionState::Executing) {
        THROW_ERROR_EXCEPTION_UNLESS(GetContext()->Partition->SourceKey, "Expected SourceKey with source stream id");
        auto [streamId, sourceKey] = SplitUniversalPartitionKey(*GetContext()->Partition->SourceKey);
        auto context = New<TSourceContext>();
        static_cast<TComputationContextBase&>(*context) = *GetContext();
        context->Logger = context->Logger.WithTag("SourceStreamId", streamId);
        context->Profiler = context->Profiler.WithPrefix("/source_streams").WithTag("stream_id", streamId.Underlying());
        context->StatusProfiler = context->StatusProfiler->WithPrefix(Format("/sources/%v", streamId));
        context->SourceStreamId = streamId;
        context->SourceKey = sourceKey;
        context->SourceSpec = GetSpec()->SourceStreams.at(streamId);
        context->TimeProvider = GetTimeProvider();
        auto dynamicSourceContext = New<TDynamicSourceContext>();
        dynamicSourceContext->DynamicSourceSpec = GetPatchedDynamicSourceSpec(GetDynamicSpec(), *ActiveSourceStreamId_);
        dynamicSourceContext->DynamicPartitionSpec = GetDynamicContext()->DynamicPartitionSpec->ActiveSource;
        dynamicSourceContext->AvailabilityGroupUnavailable = GetDynamicContext()->DynamicPartitionSpec->AvailabilityGroupUnavailable;
        return TRegistry::Get()->CreateSource(context, dynamicSourceContext);
    }
    return nullptr;
}

NTables::TFailedMessagesStorePtr TUniversalComputationBase::CreateFailedMessagesStore()
{
    if (GetPartitionState() != EPartitionState::Executing || !GetContext()->FailureHandlerEnabled) {
        return nullptr;
    }

    auto tableContext = New<NTables::TContext>();
    tableContext->Client = GetRetryableClient()->WithErrorComponent(Format("/%v", FailedMessagesTableName));
    tableContext->PipelinePath = GetContext()->PipelinePath;
    tableContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
    tableContext->Logger = Logger;
    tableContext->Profiler = GetContext()->Profiler.WithPrefix("/tables");
    tableContext->Tag = Format("%s:%s", GetContext()->Partition->ComputationId, FailedMessagesTableName);
    return New<NTables::TFailedMessagesStore>(
        std::move(tableContext),
        ActiveSourceStreamId_ ? nullptr : GetContext()->StreamSpecStorage->GetStreamSpecs(),
        GetContext()->Job->WorkerAddress,
        GetContext()->FlowCoreTarget,
        GetThrottlerOrThrow(FailedMessagesThrottlerId),
        GetContext()->StatusProfiler->ErrorState("/failed_messages/write_quota"));
}

NTables::TRepairedMessagesStorePtr TUniversalComputationBase::CreateRepairedMessagesStore()
{
    // A transform with only key visitors has no input messages to repair.
    if (!GetContext()->FailureHandlerEnabled || GetSpec()->InputStreamIds.empty()) {
        return nullptr;
    }
    auto tableContext = New<NTables::TContext>();
    tableContext->Client = GetRetryableClient()->WithErrorComponent("/repaired_messages");
    tableContext->PipelinePath = GetContext()->PipelinePath;
    tableContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
    tableContext->Logger = Logger;
    tableContext->Profiler = GetContext()->Profiler.WithPrefix("/tables");
    tableContext->Tag = Format("%s:%s", GetContext()->Partition->ComputationId, RepairedMessagesTableName);
    return New<NTables::TRepairedMessagesStore>(tableContext, GetContext()->Partition, GetContext()->StreamSpecStorage, GetSpec()->InputStreamIds);
}

TRepairReaderPtr TUniversalComputationBase::CreateRepairReader(const NTables::TRepairedMessagesStorePtr& repairStore)
{
    if (!repairStore) {
        return nullptr;
    }
    return New<TRepairReader>(repairStore, GetSpec()->InputStreamIds);
}

IInputStorePtr TUniversalComputationBase::CreateInputStore()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    if (GetPartitionState() != EPartitionState::Executing) {
        return nullptr;
    }
    auto context = New<TInputStoreContext>();
    context->Logger = Logger;
    context->Profiler = GetContext()->Profiler;

    context->Partition = GetContext()->Partition;
    context->InputStreamIds = GetSpec()->InputStreamIds;
    {
        auto tableContext = New<NTables::TContext>();
        tableContext->Client = GetRetryableClient()->WithErrorComponent("/input_messages");
        tableContext->PipelinePath = GetContext()->PipelinePath;
        tableContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
        tableContext->Logger = Logger;
        tableContext->Profiler = GetContext()->Profiler.WithPrefix("/tables");
        if (ResolveUseCompactInputMessages(GetSpec())) {
            tableContext->Tag = Format("%s:compact_input_messages", GetContext()->Partition->ComputationId);
            context->InputMessagesTable = New<NTables::TCompactInputMessages>(tableContext);
        } else {
            tableContext->Tag = Format("%s:input_messages", GetContext()->Partition->ComputationId);
            context->InputMessagesTable = New<NTables::TInputMessages>(tableContext);
        }
    }
    context->InputDeduplication = GetSpec()->InputDeduplication;
    if (context->InputDeduplication != EInputDeduplication::InputMessages) {
        context->FrontierDeduplicationInputStreamIds = GetContext()->FrontierDeduplicationInputStreamIds;
        context->FrontierDeduplicationTable = CreateFrontierDeduplicationTable(GetDynamicSpec()->InputStore->TableRequest);
    }
    return NFlow::CreateInputStore(context, GetDynamicSpec()->InputStore);
}

NTables::IFrontierDeduplicationTablePtr TUniversalComputationBase::CreateFrontierDeduplicationTable(
    TDynamicTableRequestSpecPtr tableRequest) const
{
    auto tableContext = New<NTables::TContext>();
    tableContext->Client = GetRetryableClient()->WithErrorComponent("/frontier_deduplication");
    tableContext->PipelinePath = GetContext()->PipelinePath;
    tableContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
    tableContext->Logger = Logger;
    tableContext->Profiler = GetContext()->Profiler.WithPrefix("/tables");
    tableContext->Tag = Format("%v:frontier_deduplication", GetContext()->Partition->ComputationId);
    return NTables::CreateFrontierDeduplicationTable(std::move(tableContext), std::move(tableRequest));
}

ITimerStorePtr TUniversalComputationBase::CreateTimerStore()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    if (GetPartitionState() != EPartitionState::Executing) {
        return nullptr;
    }
    auto context = New<TTimerStoreContext>();
    context->Logger = Logger;
    context->Profiler = GetContext()->Profiler;

    context->Partition = GetContext()->Partition;
    context->KeySchema = GetSpec()->GroupBySchema;
    context->StreamsDependency = GetSpec()->StreamsDependency;
    context->TimerSpecs = GetSpec()->TimerStreams;
    context->WatermarkPercentileSpec = GetSpec()->WatermarkStrategy->WatermarkPercentile;
    {
        auto tableContext = New<NTables::TContext>();
        tableContext->Client = GetRetryableClient()->WithErrorComponent("/timers");
        tableContext->PipelinePath = GetContext()->PipelinePath;
        tableContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
        tableContext->Logger = Logger;
        tableContext->Profiler = GetContext()->Profiler.WithPrefix("/tables");
        tableContext->Tag = Format("%s:timers", GetContext()->Partition->ComputationId);
        context->TimersTable = New<NTables::TTimers>(tableContext, New<TDynamicTableRequestSpec>());
    }
    context->Backend = GetSpec()->TimerStoreBackend;
    context->TransactionManager = GetTransactionManager();
    // The in-memory backend needs the page tables only to take back the pages of a former
    // paged backend, and only a worker knows whether the pipeline has them.
    if (context->Backend == ETimerStoreBackend::Paged || (GetContext()->TimerPageCatalogue && !context->TimerSpecs.empty())) {
        auto tableContext = New<NTables::TContext>();
        tableContext->Client = GetRetryableClient()->WithErrorComponent("/timer_pages");
        tableContext->PipelinePath = GetContext()->PipelinePath;
        tableContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
        tableContext->Logger = Logger;
        tableContext->Profiler = GetContext()->Profiler.WithPrefix("/tables");
        tableContext->Tag = Format("%s:timer_pages", GetContext()->Partition->ComputationId);
        context->TimerPageSize = static_cast<i64>(GetSpec()->TimerPageSize);
        context->TimerPagesTable = New<NTables::TTimerPages>(tableContext, New<TDynamicTableRequestSpec>());
        context->PageCatalogue = StaticPointerCast<TTimerPageCatalogue>(GetContext()->TimerPageCatalogue);
        context->TimeProvider = GetTimeProvider();
        if (!context->PageCatalogue) {
            // Outside a worker job there is no shared catalogue; a private one serves this store.
            auto client = tableContext->Client;
            context->PageCatalogue = New<TTimerPageCatalogue>(
                context->TimerPagesTable,
                [client] {
                    return client->StartTransaction(NTransactionClient::ETransactionType::Tablet);
                },
                GetContext()->PoolInvoker,
                Logger,
                GetContext()->Profiler);
        }
    }
    auto dynamicTimerStoreContext = New<TDynamicTimerStoreContext>();
    dynamicTimerStoreContext->DynamicTimerStoreSpec = GetDynamicSpec()->TimerStore;
    dynamicTimerStoreContext->Draining = GetDynamicSpec()->Draining;
    dynamicTimerStoreContext->MaxRowsPerBatch = GetDynamicSpec()->MaxRowsPerBatch;
    return NFlow::CreateTimerStore(context, std::move(dynamicTimerStoreContext));
}

IOutputStorePtr TUniversalComputationBase::CreateOutputStore()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    YT_VERIFY(GetContext()->PartitionBufferState);

    auto createTableContext = [&] (TStringBuf tableName) {
        auto tableContext = New<NTables::TContext>();
        tableContext->Client = GetRetryableClient()->WithErrorComponent("/output_messages");
        tableContext->PipelinePath = GetContext()->PipelinePath;
        tableContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
        tableContext->Logger = Logger;
        tableContext->Profiler = GetContext()->Profiler.WithPrefix("/tables");
        tableContext->Tag = Format("%s:%s", GetContext()->Partition->ComputationId, tableName);
        return tableContext;
    };

    auto fillBase = [&] (TOutputStoreContext& context) {
        context.Logger = Logger;
        context.Profiler = GetContext()->Profiler;
        context.Partition = GetContext()->Partition;
        context.OutputStreamIds = GetSpec()->OutputStreamIds;
        context.WatermarkPercentileSpec = GetSpec()->WatermarkStrategy->WatermarkPercentile;
        context.StreamSpecStorage = GetContext()->StreamSpecStorage;
        context.StreamLimitUsageStates = GetContext()->PartitionBufferState->GetOutputStreamLimitUsageStates();
    };

    auto context = New<TCompactOutputStoreContext>();
    fillBase(*context);
    context->CompactPartitionOutputMessagesTable = NTables::CreateCompactPartitionOutputMessages(
        createTableContext("compact_partition_output_messages"),
        New<TDynamicTableRequestSpec>());
    context->CompactOutputMessagesTable = NTables::CreateCompactOutputMessages(
        createTableContext("compact_output_messages"),
        New<TDynamicTableRequestSpec>());
    context->TimeProvider = GetTimeProvider();
    return NFlow::CreateCompactOutputStore(context, GetDynamicSpec()->OutputStore);
}

TWatermarkStatePtr TUniversalComputationBase::GetEpochWatermarkState() const
{
    return GetWatermarkState();
}

TSystemTimestamp TUniversalComputationBase::GetCurrentTimestamp() const
{
    return GetEpochWatermarkState()->GetCurrentTimestamp();
}

TSystemTimestamp TUniversalComputationBase::GetInputEventWatermark() const
{
    auto watermark = InfinitySystemTimestamp;
    for (const auto& streamId : GetSpec()->InputStreamIds) {
        watermark = std::min(watermark, GetEventWatermark(streamId));
    }
    return watermark;
}

TSystemTimestamp TUniversalComputationBase::GetEpochInputEventWatermark() const
{
    return GetInputEventWatermark();
}

TSystemTimestamp TUniversalComputationBase::GetEventWatermark(const TStreamId& streamId) const
{
    return GetWatermarkState()->GetEventWatermark(streamId);
}

TSystemTimestamp TUniversalComputationBase::GetEpochEventWatermark(const TStreamId& streamId) const
{
    return GetEventWatermark(streamId);
}

TSystemTimestamp TUniversalComputationBase::GetSystemWatermark(const TStreamId& streamId) const
{
    return GetWatermarkState()->GetSystemWatermark(streamId);
}

TSystemTimestamp TUniversalComputationBase::GetEpochSystemWatermark(const TStreamId& streamId) const
{
    return GetSystemWatermark(streamId);
}

TSystemTimestamp TUniversalComputationBase::GetWatermark(const TStreamId& streamId, ETimeType timeType) const
{
    return GetWatermarkState()->GetWatermark(streamId, timeType);
}

TSystemTimestamp TUniversalComputationBase::GetEpochWatermark(const TStreamId& streamId, ETimeType timeType) const
{
    return GetWatermark(streamId, timeType);
}

THashMap<TStreamId, TInflightStreamTraverseDataPtr> TUniversalComputationBase::BuildInflights(
    const IComputationRunContextPtr& context,
    TSystemTimestamp now) const
{
    const auto emptyStream = New<TInflightStreamTraverseData>();
    emptyStream->Empty = true;
    emptyStream->Suspended = true;
    emptyStream->InflightMetrics->Count = 0;
    emptyStream->InflightMetrics->ByteSize = 0;
    emptyStream->InflightMetrics->ReadyCount = 0;
    emptyStream->InflightMetrics->ReadyByteSize = 0;
    emptyStream->InflightMetrics->OfferedCountPerSec = 0;
    emptyStream->InflightMetrics->OfferedBytesPerSec = 0;

    THashMap<TStreamId, TInflightStreamTraverseDataPtr> inflights;
    if (TimerStore_) {
        for (const auto& [streamId, inflight] : TimerStore_->BuildInflight()) {
            inflights[streamId] = inflight;
        }
    } else {
        for (const auto& streamId : GetKeys(GetSpec()->TimerStreams)) {
            inflights[streamId] = CloneYsonStruct(emptyStream);
        }
    }
    // A result of an async processor is ready work of the stream of its root timer; the held root timer
    // is already counted.
    for (const auto& [streamId, ready] : AsyncProcessorManager_->GetReadyByRootStream()) {
        auto& metrics = *GetOrCrash(inflights, streamId)->InflightMetrics;
        metrics.ReadyCount = metrics.ReadyCount.value_or(0) + ready.Count;
        metrics.ReadyByteSize = metrics.ReadyByteSize.value_or(0) + ready.ByteSize;
        metrics.ByteSize = metrics.ByteSize.value_or(0) + ready.ByteSize;
    }

    // Materialize source / source-substitute inflights first so we can hand the
    // KeyVisitors their "upstream streams are completed" signal — visit-streams use
    // it to terminate finite-input pipelines.
    for (const auto& sourceStreamId : GetKeys(GetSpec()->SourceStreams)) {
        inflights[sourceStreamId] = CloneYsonStruct(emptyStream);
    }
    if (ActiveSource_) {
        YT_VERIFY(ActiveSourceStreamId_);
        inflights[*ActiveSourceStreamId_] = ActiveSource_->BuildInflight();
    }

    THashSet<TStreamId> completedUpstreamStreams;
    if (ActiveSource_ && inflights[*ActiveSourceStreamId_]->Empty) {
        completedUpstreamStreams.insert(*ActiveSourceStreamId_);
    }
    for (const auto& streamId : GetSpec()->InputStreamIds) {
        if (GetInputStreamState(streamId) == EStreamState::Completed) {
            completedUpstreamStreams.insert(streamId);
        }
    }
    for (const auto& [streamId, visitor] : KeyVisitors_) {
        if (IsKeyVisitorUpstreamCompleted(*GetSpec(), streamId, completedUpstreamStreams)) {
            visitor->SetUpstreamCompleted();
        }
    }
    for (const auto& [streamId, visitor] : KeyVisitors_) {
        for (const auto& [innerStreamId, inflight] : visitor->BuildInflight(now)) {
            inflights[innerStreamId] = inflight;
        }
    }
    // Computations that aren't actively running visit-streams (e.g. partition not Executing)
    // still report empty inflight so the watermark tracker can see them.
    for (const auto& streamId : GetKeys(GetSpec()->KeyVisitorStreams)) {
        if (!inflights.contains(streamId)) {
            inflights[streamId] = CloneYsonStruct(emptyStream);
        }
    }

    if (OutputStore_) {
        for (const auto& [streamId, inflight] : OutputStore_->BuildInflight()) {
            inflights[streamId] = inflight;
        }
    } else {
        for (const auto& streamId : GetSpec()->OutputStreamIds) {
            inflights[streamId] = CloneYsonStruct(emptyStream);
        }
    }

    for (const auto& [_, sink] : Sinks_) {
        for (const auto& [streamId, sinkInflight] : sink->BuildInflight()) {
            auto it = inflights.find(streamId);
            if (it == inflights.end()) {
                inflights[streamId] = sinkInflight;
            } else {
                // Sink snapshots may omit historical rates reported by the output store.
                it->second = MergeInflightTraverseData({it->second, sinkInflight}, /*allowPartial*/ true);
            }
        }
    }

    if (!GetSpec()->InputStreamIds.empty()) {
        const auto inputInflightMetrics = WaitFor(context->GetInputInflightMetrics())
            .ValueOrThrow();
        for (const auto& streamId : GetSpec()->InputStreamIds) {
            auto inflight = New<TInflightStreamTraverseData>();
            inflight->InflightMetrics = GetOrCrash(inputInflightMetrics, streamId);
            inflight->Empty = inflight->InflightMetrics->Count == 0;
            inflights[streamId] = std::move(inflight);
        }
    }

    return inflights;
}

TUniversalComputationBase::TFilteredInputBatch TUniversalComputationBase::FilterInputBatch(
    const IComputationRunContextPtr& context,
    std::vector<TInputMessageConstPtr> messages)
{
    THashMap<TStreamId, TBatchStatistics> skippedStatistics;
    if (Filter_->IsEnabled()) {
        auto [kept, skipped, statistics] = Filter_->Partition(std::move(messages));
        skippedStatistics = std::move(statistics);
        if (!skipped.empty()) {
            std::vector<TMessageId> skippedMessageIds;
            skippedMessageIds.reserve(skipped.size());
            for (const auto& message : skipped) {
                skippedMessageIds.push_back(message->MessageId);
            }
            InputSkippedByExpressionCounter_.Increment(skippedMessageIds.size());
            YT_TLOG_INFO("Skipped input messages by expression")
                .With("Skipped", skipped.size())
                .With("Kept", kept.size());
            context->MarkPersisted(skippedMessageIds);
            ClearAsynchronously(std::move(skipped));
        }
        messages = std::move(kept);
    }
    return {std::move(messages), std::move(skippedStatistics)};
}

void TUniversalComputationBase::RegisterInputBeforeProcessing(
    const std::vector<TInputMessageConstPtr>& inputMessages,
    const std::vector<TInputTimerConstPtr>& inputTimers,
    const std::vector<TInputVisitConstPtr>& inputVisits,
    const THashMap<TStreamId, TSystemTimestamp>& watermarkOverrides)
{
    struct TStreamState
    {
        TSystemTimestamp Watermark = ZeroSystemTimestamp;
        TStreamMessageCounters* Counters = nullptr;
    };

    THashMap<TStreamId, TStreamState> streamStates;
    streamStates.reserve(GetSpec()->InputStreamIds.size() + GetSpec()->SourceStreams.size());

    auto checkWatermark = [&] (const TMessageMeta& messageMeta) {
        auto [iter, emplaced] = streamStates.try_emplace(messageMeta.StreamId, TStreamState());
        auto& state = iter->second;
        if (emplaced) {
            state.Watermark = GetEpochEventWatermark(messageMeta.StreamId);
            if (auto overrideIter = watermarkOverrides.find(messageMeta.StreamId); overrideIter != watermarkOverrides.end()) {
                state.Watermark = overrideIter->second;
            }
            state.Counters = &GetOrCrash(StreamMessageCounters_, messageMeta.StreamId);
        }
        state.Counters->TotalMessages.Increment();
        InputEventLagObserver_.Observe(messageMeta.StreamId, messageMeta.EventTimestamp);
        if (messageMeta.EventTimestamp < state.Watermark) {
            YT_TLOG_WARNING("Input is late")
                .With("MessageId", messageMeta.MessageId)
                .With("StreamId", messageMeta.StreamId)
                .With("EventTimestamp", messageMeta.EventTimestamp)
                .With("EventWatermark", state.Watermark);

            state.Counters->LateMessages.Increment();
        }
    };

    MakePrefetcher()
        .Add([] (const TInputMessageConstPtr& message) {
            Y_PREFETCH_READ(message.Get(), 3);
        })
        .ForEach(inputMessages, [&] (const TInputMessageConstPtr& message) {
            YT_TLOG_DEBUG("MessageLifeCycle.Computation: message was taken to be processed in epoch")
                .With("MessageId", message->MessageId)
                .With("Key", message->Key)
                .With("StreamId", message->StreamId)
                .With("SystemTimestamp", message->SystemTimestamp)
                .With("EventTimestamp", message->EventTimestamp);
            checkWatermark(*message);
        });
    for (auto& timer : inputTimers) {
        YT_TLOG_DEBUG("MessageLifeCycle.Computation: timer was taken to be processed in epoch")
            .With("MessageId", timer->MessageId)
            .With("Key", timer->Key)
            .With("StreamId", timer->StreamId)
            .With("SystemTimestamp", timer->SystemTimestamp)
            .With("EventTimestamp", timer->EventTimestamp)
            .With("TriggerTimestamp", timer->TriggerTimestamp);
        checkWatermark(*timer);
    }
    for (auto& visit : inputVisits) {
        YT_TLOG_DEBUG("MessageLifeCycle.Computation: visit was taken to be processed in epoch")
            .With("MessageId", visit->MessageId)
            .With("Key", visit->Key)
            .With("StreamId", visit->StreamId)
            .With("SystemTimestamp", visit->SystemTimestamp)
            .With("EventTimestamp", visit->EventTimestamp);
        checkWatermark(*visit);
    }
}

template <class TMakeTrackerCallback>
void TUniversalComputationBase::DistributeOutputMessagesImpl(
    const IComputationRunContextPtr& context,
    std::span<const TOutputMessageConstPtr> messages,
    TMakeTrackerCallback&& makeTrackerCallback)
{
    OutputEventLagObserver_.ObserveBatch(messages);

    std::vector<TDistributingTracker> trackers;
    trackers.reserve(messages.size());
    for (size_t i = 0; i < messages.size(); ++i) {
        const auto& outputMessage = messages[i];
        trackers.emplace_back(makeTrackerCallback(i));
        for (const auto& [sinkId, sinkSpec] : GetSpec()->Sinks) {
            if (!sinkSpec->InputStreamIds.contains(outputMessage->StreamId)) {
                continue;
            }
            auto sink = GetSink(sinkId);
            sink->Distribute(outputMessage, trackers.back().AddDestination());
        }
    }

    // Register all messages with the run context in one lock acquisition.
    context->RegisterOutputMessages(messages, std::span<TDistributingTracker>(trackers));

    // Activate all trackers.
    for (auto& tracker : trackers) {
        tracker.Activate();
    }
}

NTables::TFailedMessagesStore* TUniversalComputationBase::GetFailedMessagesStore() const
{
    return nullptr;
}

void TUniversalComputationBase::RegisterFailedMessages(
    TSystemTimestamp systemTimestamp,
    std::vector<TFailedMessage>&& messages)
{
    if (messages.empty()) {
        return;
    }

    auto* failedMessagesStore = GetFailedMessagesStore();

    YT_VERIFY(failedMessagesStore);

    const auto& partition = *GetContext()->Partition;
    failedMessagesStore->Register(
        partition.ComputationId,
        partition.PartitionId,
        systemTimestamp,
        std::move(messages));
}

void TUniversalComputationBase::RegisterOutputMessages(
    const IComputationRunContextPtr& context,
    std::span<const TOutputMessageConstPtr> messages,
    const std::optional<TKey>& parentKey)
{
    if (messages.empty()) {
        return;
    }

    ValidateOutputParentKey(parentKey);
    DistributeOutputMessagesImpl(
        context,
        messages,
        /*makeTrackerCallback*/ [&] (size_t i) {
            return [pendingOutputs = PendingProcessedOutputs_, msg = TOutputMessageConstPtr(messages[i])] () mutable {
                pendingOutputs->PushNormal(std::move(msg));
            };
        });
}

TUniversalComputationBase::TRunIterationGuard TUniversalComputationBase::StartRunIteration(const IComputationRunContextPtr& context)
{
    // Refresh the throttler priority: smaller timestamp == higher priority on the server queue.
    auto sourceTimestamp = InfinitySystemTimestamp;
    if (auto orderedSource = DynamicPointerCast<IOrderedSource>(ActiveSource_)) {
        sourceTimestamp = orderedSource->GetReadAlignmentTimestamp();
    }
    auto priority = ComputeThrottlerPriority(context->GetInputOrderingKey(), sourceTimestamp);
    GetThrottlerFactory()->SetPriority(priority.Underlying());

    auto epochTraceContext = Tracer_->StartEpochTraceContext(++RunIteration_);
    ProcessingObservationAccumulator_.StartEpoch(Tracer_->GetPartStatesByKind());
    TTraceContextGuard epochTraceGuard(epochTraceContext);
    TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Start"));
    TPromise<void> promise;
    {
        auto guard = Guard(Lock_);
        promise = std::exchange(RunIterationStartPromise_, NewPromise<void>());
        CurrentRunIterationPromise_ = std::exchange(RunIterationFinishPromise_, NewPromise<void>());
    }
    EpochCounter_.Increment();

    CurrentRunIterationPromise_.ToFuture().Subscribe(BIND([weakThis = MakeWeak(this), start = TInstant::Now()] (const TError& error) {
        if (auto strongThis = weakThis.Lock(); strongThis && error.IsOK()) {
            auto elapsed = TInstant::Now() - start;
            strongThis->EpochTimer_.Record(elapsed);
        }
    }));
    // Apply pending state before any computation in this iteration.
    ApplyPendingStates();
    for (const auto& [_, visitor] : KeyVisitors_) {
        visitor->UpdateWatermarkState(GetWatermarkState());
    }
    // Drop the previous epoch's number: a loop that mints none must not leak a stale one
    // into user code through IRuntimeContext.
    EpochUniqueSeqNo_.reset();

    if (TimerStore_) {
        // The pages due next are read before the watermark fires them.
        WaitFor(TimerStore_->Preload()).ThrowOnError();
        TimerStore_->UpdateWatermarkState(GetWatermarkState());
    }
    for (const auto& [_, sink] : Sinks_) {
        sink->UpdateWatermarkState(GetWatermarkState());
    }
    if (InputStore_) {
        InputStore_->AdvanceSystemWatermark(GetInputSystemWatermark());
    }
    promise.Set();
    YT_TLOG_INFO("Run iteration started");
    return {
        .TraceContext = std::move(epochTraceContext),
        .TraceContextGuard = std::move(epochTraceGuard),
    };
}

void TUniversalComputationBase::ThrottleInputBatch(
    const std::vector<TInputMessageConstPtr>& messages,
    const std::vector<TInputTimerConstPtr>& timers,
    const std::vector<TInputVisitConstPtr>& visits,
    const TBatchStatistics& otherInputs)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    if (messages.empty() && timers.empty() && visits.empty() && otherInputs.Count == 0) {
        return;
    }

    const auto& dynamicSpec = GetDynamicSpec();
    const auto& rowsThrottlerId = dynamicSpec->InputRowsThrottlerId;
    const auto& bytesThrottlerId = dynamicSpec->InputBytesThrottlerId;
    if (!rowsThrottlerId && !bytesThrottlerId) {
        return;
    }

    TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Input.Throttle"));

    std::vector<TFuture<void>> futures;
    if (rowsThrottlerId) {
        i64 size = std::ssize(messages) + std::ssize(timers) + std::ssize(visits) + otherInputs.Count;
        futures.push_back(GetThrottlerOrThrow(*rowsThrottlerId)->Throttle(size));
    }
    if (bytesThrottlerId) {
        i64 totalBytes = otherInputs.ByteSize;
        for (const auto& input : messages) {
            totalBytes += input->ByteSize;
        }
        for (const auto& timer : timers) {
            totalBytes += timer->ByteSize;
        }
        for (const auto& visit : visits) {
            totalBytes += visit->ByteSize;
        }
        futures.push_back(GetThrottlerOrThrow(*bytesThrottlerId)->Throttle(totalBytes));
    }

    WaitFor(AllSucceeded(std::move(futures)))
        .ThrowOnError();
}

IRetryableTransactionPtr TUniversalComputationBase::PrepareTransaction(const IComputationRunContextPtr& context)
{
    TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("StartTransaction"));
    TPromise<void> beforeCommit;
    {
        auto guard = Guard(Lock_);
        beforeCommit = std::exchange(BeforeCommitInIterationPromise_, NewPromise<void>());
    }
    beforeCommit.Set();

    DrainDistributedOutputs(context);

    return GetTransactionManager()->CreateTransaction();
}

void TUniversalComputationBase::Commit(
    IComputationRunContextPtr context,
    IRetryableTransactionPtr transaction)
{
    YT_VERIFY(transaction);
    bool committed = false;
    auto publishObservation = Finally([&] {
        if (committed) {
            auto observation = ProcessingObservationAccumulator_.Commit(Tracer_->GetPartStatesByKind());
            observation->SpecGeneration = GetSpecGeneration();
            ProcessingObservation_.Store(std::move(observation));
        }
    });
    std::vector<IRetryableTransactionPtr> asyncEraseTransactions;
    {
        TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("PreSyncFlush"));
        for (const auto& [_, sink] : Sinks_) {
            sink->PreSyncFlush();
        }
        DrainDistributedOutputs(context);
    }
    {
        TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("FinalizeTransaction"));
        if (auto* failedMessagesStore = GetFailedMessagesStore()) {
            failedMessagesStore->Sync(transaction);
        }
        if (ActiveSource_) {
            ActiveSource_->Sync();
        }
        if (InputStore_) {
            InputStore_->Sync(transaction);
        }
        asyncEraseTransactions = OutputStore_->Sync(transaction);
        if (TimerStore_) {
            TimerStore_->Sync(transaction);
        }
        for (const auto& [_, visitor] : KeyVisitors_) {
            visitor->Sync(transaction);
        }
        for (const auto& [_, sink] : Sinks_) {
            sink->Sync(transaction);
        }
        RefreshBufferWarmupState();
        StateManager_->Sync(transaction);
        // Drop this compatibility erase only after old workers and rollback releases
        // can no longer recreate the legacy key and all persisted legacy rows are gone.
        // Discarding the old sizing estimates intentionally allows a cold start.
        if (LegacyBufferWarmupCleanupPending_) {
            StateManager_->ErasePartitionState(transaction, LegacyBufferWarmupStateName);
        }
    }
    {
        TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Commit"));
        const auto emptyTransactionPolicy = GetContext()->ProgressMode == EProgressMode::InflightWindows
            ? NTables::EEmptyTransactionPolicy::GenerateTimestamp
            : NTables::EEmptyTransactionPolicy::Skip;
        CommitTimestamp_ = WaitFor(GetTransactionManager()->CommitTransactionWithTimestamp(transaction, emptyTransactionPolicy))
            .ValueOrThrow();
        LegacyBufferWarmupCleanupPending_ = false;
        committed = true;
    }
    {
        TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("PostCommit"));
        ObserveEpochEventLags(TInstant::Now());
        OutputStore_->Commit();
        if (InputStore_) {
            InputStore_->Commit();
        }
        context->Commit();
        if (ActiveSource_) {
            ActiveSource_->Commit();
        }
        if (TimerStore_) {
            TimerStore_->Commit();
        }
        for (const auto& [_, visitor] : KeyVisitors_) {
            visitor->Commit();
        }
        for (const auto& [_, sink] : Sinks_) {
            sink->Commit();
        }
        YT_TLOG_INFO("Transaction committed");

        // Eager drain-all-or-fail of the output store's overflow GC erases: the epoch is already
        // durable, so this runs off the sink-flush / exactly-once critical path. Commit EVERY
        // returned async erase transaction; on the first failure throw loudly (epoch stays durable,
        // only GC is stuck) so the job restarts and Init re-attempts. No carry, no time-box.
        for (const auto& asyncEraseTransaction : asyncEraseTransactions) {
            WaitFor(GetTransactionManager()->CommitTransaction(asyncEraseTransaction))
                .ThrowOnError(
                    "Post-commit async output GC erase transaction failed; "
                    "epoch is already committed and durable, only garbage collection is stuck");
        }
    }
}

void TUniversalComputationBase::NoteNonEmptyRunIteration()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    NonEmptyRunIterations_.fetch_add(1);
}

void TUniversalComputationBase::FinishRunIteration()
{
    TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Finish"));
    const bool gracefulShutdown = GetDynamicContext()->DynamicPartitionSpec->FinishAfterCurrentEpoch;
    if (gracefulShutdown) {
        // Cleanup clears the sinks first, so a late shutdown signal reaches none.
        for (const auto& [_, sink] : Sinks_) {
            sink->BeforeGracefulShutdown();
        }
    }
    CurrentRunIterationPromise_.Set();
    CurrentRunIterationPromise_ = {};
    YT_TLOG_INFO("Run iteration finished");

    // Graceful shutdown signal from controller (e.g. graceful rebalance):
    // the current iteration's commit is already done, exit the run loop via
    // a typed exception so the controller can distinguish this from a real
    // partition completion in job feedback.
    if (gracefulShutdown) {
        THROW_ERROR_EXCEPTION(
            EErrorCode::GracefulShutdown,
            "Job finished by graceful shutdown signal");
    }
}

TUniversalComputationBase::TCheckOutputLimitsResult TUniversalComputationBase::CheckOutputLimits(const TDynamicComputationSpecPtr& dynamicSpec)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    NTracing::TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Accounting"));
    YT_VERIFY(GetContext()->PartitionBufferState);

    const auto partitionSpec = GetDynamicContext()->DynamicPartitionSpec;
    std::vector<TBlockedTimeAccountant::TBlockedLimit> blockedLimits;

    if (ActiveSource_) {
        // The per-stream split of the backlog is unknown, so split the rate
        // evenly: a stream may get less than its real share, but the side total
        // the fair-share pool trims against stays equal to the source's rate
        // instead of N copies of it. Reset to zero when the source cannot
        // report, otherwise a stale high rate would keep feeding demand.
        auto backlogRate = ActiveSource_->EstimateBacklogRate();
        const auto& outputStates = GetContext()->PartitionBufferState->GetOutputStreamLimitUsageStates();
        const double streamCount = std::max<double>(std::ssize(outputStates), 1.0);
        for (const auto& [streamId, state] : outputStates) {
            if (backlogRate) {
                state->SetOfferedRawRate(
                    backlogRate->BytesPerSecond / streamCount,
                    backlogRate->MessagesPerSecond / streamCount);
            } else {
                state->SetOfferedRawRate(0, 0);
            }
        }
    }

    TCheckOutputLimitsResult result;
    THashSet<TStreamId> allowedOutputStreams(GetSpec()->OutputStreamIds.size());
    const auto streamsAllowedByLimits = GetStreamsWithinLimits(GetContext()->PartitionBufferState->GetOutputStreamLimitUsageStates());
    for (const auto& streamId : GetSpec()->OutputStreamIds) {
        if (partitionSpec->BlockedOutputStreams.contains(streamId)) {
            result.BlockedByController = true;
            blockedLimits.push_back({ControllerLimitType, streamId});
            YT_TLOG_INFO(
                "Output stream is blocked by controller, "
                "probably waiting for finishing previous overlapping partition")
                .With("StreamId", streamId);
            continue;
        }
        if (!streamsAllowedByLimits.contains(streamId)) {
            result.OutputBufferOverflow = true;
            blockedLimits.push_back({OutputBufferBytesLimitType, streamId});
            YT_TLOG_INFO("Output buffer is full for stream")
                .With("StreamId", streamId);
            continue;
        }
        allowedOutputStreams.insert(streamId);
    }

    result.AllowedInputStreams = ComputeAllowedInputStreams(allowedOutputStreams, GetSpec());

    AsyncProcessorManager_->Reconfigure(dynamicSpec->AsyncProcessors);
    const auto saturatedProcessors = AsyncProcessorManager_->GetSaturatedProcessors();
    std::vector<std::string> saturatedLimitTypes;
    saturatedLimitTypes.reserve(saturatedProcessors.size());
    for (const auto& processor : saturatedProcessors) {
        saturatedLimitTypes.push_back(MakeAsyncProcessorLimitType(processor));
    }
    // A swift stream that an output holds back is not charged to the async processors.
    std::vector<TBlockedTimeAccountant::TBlockedLimit> blockedInputLimits;
    for (const auto& [streamId, timerSpec] : GetSpec()->TimerStreams) {
        if (!timerSpec->Swift || !result.AllowedInputStreams.contains(streamId)) {
            continue;
        }
        result.AllowedRootTimerStreams.insert(streamId);
        if (saturatedProcessors.empty()) {
            continue;
        }
        // New swift timers wait while the async processors are saturated; the spec validation keeps a swift
        // stream alone in its timer group.
        result.AllowedInputStreams.erase(streamId);
        for (const auto& limitType : saturatedLimitTypes) {
            blockedInputLimits.push_back({limitType, streamId});
        }
        YT_TLOG_INFO("Swift timer stream waits for saturated async processors")
            .With("StreamId", streamId)
            .With("Processors", saturatedProcessors);
    }

    const auto now = TInstant::Now();
    BlockedTimeAccountant_.Account(now, dynamicSpec->BlockedTimeWindow, blockedLimits);
    InputBlockedTimeAccountant_.Account(now, dynamicSpec->BlockedTimeWindow, blockedInputLimits);
    return result;
}

void TUniversalComputationBase::RegisterResults(
    const IInputContextPtr& inputs,
    TLineageDelta lineageDelta,
    THashMap<TStreamId, TBatchStatistics> skipped,
    const TBatchStatistics& otherInputs)
{
    auto statistics = AddLineageInputs(&lineageDelta, GetSpec(), *inputs, std::move(skipped));
    statistics += otherInputs;
    ProcessingObservationAccumulator_.AddInputs(statistics.Count, statistics.ByteSize);
    if (const auto& tracker = GetContext()->JobLineageTracker) {
        tracker->Add(std::move(lineageDelta));
    }
}

void TUniversalComputationBase::WaitForEpochBackoff(TDuration delay) const
{
    if (!delay) {
        return;
    }

    auto futureStateChanged = GetStateChangedFuture();
    WaitUntilSet(futureStateChanged, TWaitOptions{.AlwaysYieldFiber = false}.WithTimeout(delay));
    if (auto error = futureStateChanged.TryGet(); error && !error->IsOK()) {
        throw TFiberCanceledException();
    }
}

void TUniversalComputationBase::WaitForBackoff(
    const TDynamicComputationSpecPtr& dynamicSpec,
    const TCheckOutputLimitsResult& outputLimitsCheckResult,
    bool emptyInput) const
{
    if (outputLimitsCheckResult.OutputBufferOverflow) {
        TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Distribute.OutputBufferOverflow", EEpochPartKind::WaitingForOutput));
        YT_TLOG_INFO("Output buffer overflow epoch");

        WaitForEpochBackoff(dynamicSpec->EmptyBatchBackoff);
    } else if (outputLimitsCheckResult.BlockedByController) {
        TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Distribute.BlockedByController", EEpochPartKind::WaitingForOutput));
        YT_TLOG_INFO("Blocked by controller epoch");

        WaitForEpochBackoff(dynamicSpec->EmptyBatchBackoff);
    } else if (emptyInput) {
        TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Input.Empty", EEpochPartKind::WaitingForInput));
        YT_TLOG_INFO("Empty epoch");

        WaitForEpochBackoff(dynamicSpec->EmptyBatchBackoff);
    }
}

void TUniversalComputationBase::ValidateTimerStoreLimits(const TDynamicComputationSpecPtr& dynamicSpec) const
{
    NTracing::TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Accounting"));

    if (TimerStore_->GetInMemoryCount() > dynamicSpec->TimerStoreCountLimit) {
        THROW_ERROR_EXCEPTION(EErrorCode::TimerStoreLimitExceeded, "Too much timers in memory: count %v, limit %v", TimerStore_->GetInMemoryCount(), dynamicSpec->TimerStoreCountLimit);
    }
    if (TimerStore_->GetInMemoryByteSize() > dynamicSpec->TimerStoreByteSizeLimit) {
        THROW_ERROR_EXCEPTION(EErrorCode::TimerStoreLimitExceeded, "Too much timers in memory: byte size %v, limit %v", TimerStore_->GetInMemoryByteSize(), dynamicSpec->TimerStoreByteSizeLimit);
    }
}

ITimeProvider::TGlobalUniqueSeqNo TUniversalComputationBase::GenerateGlobalUniqueSeqNo()
{
    NTracing::TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("GenerateGlobalUniqueSeqNo"));
    auto result = WaitFor(GetTimeProvider()->GenerateGlobalUniqueSeqNo()).ValueOrThrow();

    // Publish right where the number is minted, so no epoch loop can forget to.
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    EpochUniqueSeqNo_ = result.UniqueSeqNo;

    return result;
}

std::optional<TUniqueSeqNo> TUniversalComputationBase::GetEpochUniqueSeqNo() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    return EpochUniqueSeqNo_;
}

void TUniversalComputationBase::InitOutputStoreDistribution(const IComputationRunContextPtr& context)
{
    const bool loadKeyState = GetPartitionState() == EPartitionState::Executing || GetPartitionState() == EPartitionState::Completing;

    auto outputs = WaitFor(OutputStore_->Init(loadKeyState)).ValueOrThrow();
    if (outputs.empty()) {
        return;
    }

    auto iterGuard = StartRunIteration(context);

    std::vector<TOutputMessageConstPtr> outputMessages;
    outputMessages.reserve(outputs.size());
    for (auto& [msg, key] : outputs) {
        ValidateOutputParentKey(key);
        outputMessages.push_back(std::move(msg));
    }

    // Each tracker enqueues to the init queue so DrainDistributedOutputs can unregister them.
    DistributeOutputMessagesImpl(
        context,
        std::span<const TOutputMessageConstPtr>(outputMessages),
        /*makeTrackerCallback*/ [&] (size_t i) {
            return [pendingOutputs = PendingProcessedOutputs_, msg = outputMessages[i]] () mutable {
                pendingOutputs->PushInit(std::move(msg));
            };
        });

    FinishRunIteration();
}

void TUniversalComputationBase::InitSinks()
{
    const auto& dynamicSpec = GetDynamicSpec();
    for (const auto& [sinkId, sinkSpec] : GetSpec()->Sinks) {
        auto context = New<TSinkContext>();
        static_cast<TComputationContextBase&>(*context) = *GetContext();
        context->SinkId = sinkId;
        context->Profiler = context->Profiler.WithPrefix("/sink").WithTag("sink_id", sinkId.Underlying());
        context->StatusProfiler = context->StatusProfiler->WithPrefix(Format("/sinks/%v", sinkId));
        context->Logger = context->Logger.WithTag("SinkId", sinkId);
        context->SinkSpec = sinkSpec;
        context->JobGeneration = GetContext()->Job->Generation;

        auto dynamicSinkContext = New<TDynamicSinkContext>();
        dynamicSinkContext->DynamicSinkSpec = GetOrDefault(dynamicSpec->Sinks, sinkId, New<TDynamicSinkSpec>());
        dynamicSinkContext->DynamicComputationSpec = dynamicSpec;
        auto sink = TRegistry::Get()->CreateSink(context, dynamicSinkContext);
        EmplaceOrCrash(Sinks_, sinkId, sink);
        sink->UpdateWatermarkState(GetWatermarkState());

        const auto stateName = Format("sinks/%v", sinkId);
        const auto initContext = StateManager_->CreateContext();
        if (const auto& sourceKey = GetContext()->Partition->SourceKey) {
            sink->Init(initContext->AsKey(*sourceKey)->WithPrefix(stateName));
        } else {
            sink->Init(initContext->AsPartition()->WithPrefix(stateName));
        }
    }
    SinkSnapshot_.Store(New<TSinkSnapshot>(Sinks_));
}

TUniversalComputationBase::TSinkSnapshot::TSinkSnapshot(THashMap<TSinkId, ISinkPtr> sinks)
    : Sinks(std::move(sinks))
{ }

bool TUniversalComputationBase::HasSinkInflight() const
{
    for (const auto& [_, sink] : Sinks_) {
        for (const auto& [_, inflight] : sink->BuildInflight()) {
            if (!inflight->Empty) {
                return true;
            }
        }
    }
    return false;
}

void TUniversalComputationBase::InitBufferWarmupState()
{
    // Skip the whole warmup path (state-provider creation + its blocking read)
    // unless the v2 strategy is on, so v1 partitions behave exactly as before.
    // A job started under v1 therefore has no warmup plumbing until it restarts,
    // even if v2 is enabled at runtime — it just cold-starts then.
    if (!GetContext()->PartitionBufferState || !GetContext()->PartitionBufferState->IsWarmupEnabled()) {
        return;
    }
    // A default-constructed instant would open the refresh gate for the very
    // first commit; the first refresh must wait a full period so the manager
    // has ticked at least once.
    LastWarmupRefreshInstant_ = TInstant::Now();
    // The warmup is a heuristic cache: a corrupt or unreadable state must not
    // block the partition, it just means a cold start.
    try {
        BufferWarmupState_ = WaitFor(StateManager_->CreatePartitionMutableStateProvider(
            BufferWarmupStateName,
            [] () -> IStateHolderPtr {
                return New<TYsonSerializableStateHolder<TPartitionBufferWarmup>>();
            }))
            .ValueOrThrow();
        auto holder = BufferWarmupState_->GetState();
        if (!holder->IsEmpty()) {
            const auto& warmup = dynamic_cast<TYsonSerializableStateHolder<TPartitionBufferWarmup>&>(*holder).Get();
            LastWrittenWarmup_ = warmup;
            GetContext()->PartitionBufferState->SeedWarmup(warmup);
        }
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to recover the buffer warmup state; starting cold")
            .With(ex);
        BufferWarmupState_ = nullptr;
    }
}

void TUniversalComputationBase::RefreshBufferWarmupState()
{
    // The v2 check also protects a temporarily disabled strategy: with v2 off the
    // manager reports an empty warmup, and persisting that would erase the
    // converged state the next enable wants to seed from.
    if (!BufferWarmupState_ || !GetContext()->PartitionBufferState->IsWarmupEnabled()) {
        return;
    }
    // The warmup drifts slowly; polling it (under the buffer manager's global
    // lock) on every commit of a fast job is waste.
    auto now = TInstant::Now();
    if (now - LastWarmupRefreshInstant_ < GetContext()->PartitionBufferState->GetWarmupRefreshPeriod()) {
        return;
    }
    LastWarmupRefreshInstant_ = now;
    // Persist even a collapsed (all-zero) warmup: WarmupDiffers gates cold start
    // (empty vs empty is no diff), but a stream whose traffic fell to zero must
    // overwrite its stale-high snapshot so a restart does not seed over-allocation.
    auto warmup = GetContext()->PartitionBufferState->GetWarmup();
    if (!WarmupDiffers(LastWrittenWarmup_, warmup)) {
        return;
    }
    auto holder = BufferWarmupState_->GetState();
    dynamic_cast<TYsonSerializableStateHolder<TPartitionBufferWarmup>&>(*holder).Get() = warmup;
    LastWrittenWarmup_ = std::move(warmup);
}

void TUniversalComputationBase::Run(const IComputationRunContextPtr& context)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);

    auto clearStateOwnersGuard = Finally([this] {
        ClearStateOwners();
    });
    // The tasks end with the job: a replacement job fires their root timers again.
    auto stopAsyncProcessorsGuard = Finally([this] {
        AsyncProcessorManager_->Stop();
    });

    YT_TLOG_INFO("Starting execution");
    auto initTraceContextGuard = TTraceContextGuard(Tracer_->CreateInitTraceContext());

    ApplyPendingStates();
    for (const auto& [_, visitor] : KeyVisitors_) {
        visitor->UpdateWatermarkState(GetWatermarkState());
    }
    InitSinks();
    DoPrepare(context);
    InitBufferWarmupState();

    if (GetPartitionState() == EPartitionState::Executing) {
        DoExecute(context, std::move(initTraceContextGuard));
    } else if (GetPartitionState() == EPartitionState::Interrupting) {
        DoInterrupt(context, std::move(initTraceContextGuard));
    } else if (GetPartitionState() == EPartitionState::Completing) {
        DoComplete(context, std::move(initTraceContextGuard));
    } else {
        YT_TLOG_FATAL("Unexpected partition state")
            .With("PartitionState", GetPartitionState());
    }
    YT_TLOG_INFO("Finished")
        .With("FinishedPartitionState", ConvertToYsonString(GetPartitionState(), NYson::EYsonFormat::Text));
}

void TUniversalComputationBase::DrainOutputMessages(const IComputationRunContextPtr& context, NTracing::TTraceContextGuard&& initTraceContextGuard)
{
    bool isFinished = true;
    {
        auto iterGuard = StartRunIteration(context);
        const auto [now, uniqueSeqNo] = GenerateGlobalUniqueSeqNo();
        isFinished = UpdateStatus(/*reportTime*/ now, /*systemWatermark*/ now, BuildInflights(context, now));
        FinishRunIteration();
    }

    initTraceContextGuard.Release();
    YT_TLOG_INFO("Init completed");

    while (!isFinished) {
        auto iterGuard = StartRunIteration(context);
        auto dynamicSpec = GetDynamicSpec();

        const auto [now, uniqueSeqNo] = GenerateGlobalUniqueSeqNo();

        auto tx = PrepareTransaction(context);
        Commit(context, tx);

        isFinished = UpdateStatus(/*reportTime*/ now, /*systemWatermark*/ now, BuildInflights(context, now));
        FinishRunIteration();
        TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Distribute.DrainingPartitionOutputMessages", EEpochPartKind::Waiting));
        WaitForEpochBackoff(dynamicSpec->EmptyBatchBackoff);
    }
}

void TUniversalComputationBase::DoInterrupt(const IComputationRunContextPtr& context, NTracing::TTraceContextGuard&& initTraceContextGuard)
{
    YT_TLOG_INFO("Started DoInterrupt");
    DrainOutputMessages(context, std::move(initTraceContextGuard));
    DoCleanup(context, /*eraseOwnedState*/ false);
    YT_TLOG_INFO("Completed DoInterrupt");
}

bool TUniversalComputationBase::HasPersistedKeyedOutput() const
{
    return false;
}

void TUniversalComputationBase::DoComplete(const IComputationRunContextPtr& context, NTracing::TTraceContextGuard&& initTraceContextGuard)
{
    YT_TLOG_INFO("Started DoComplete");
    if (HasPersistedKeyedOutput() || HasSinkInflight()) {
        DrainOutputMessages(context, std::move(initTraceContextGuard));
    } else {
        initTraceContextGuard.Release();
    }
    DoCleanup(context, /*eraseOwnedState*/ true);
    YT_TLOG_INFO("Completed DoComplete");
}

void TUniversalComputationBase::DoCleanup(const IComputationRunContextPtr& context, bool eraseOwnedState)
{
    YT_TLOG_INFO("Started DoCleanup")
        .With("EraseOwnedState", eraseOwnedState);

    auto iterGuard = StartRunIteration(context);
    TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Cleanup"));
    auto tableContext = New<NTables::TContext>();
    tableContext->Client = GetRetryableClient()->WithErrorComponent("/cleanup");
    tableContext->PipelinePath = GetContext()->PipelinePath;
    tableContext->LoadThroughputThrottler = GetContext()->LoadThroughputThrottler;
    tableContext->Logger = GetContext()->Logger;
    tableContext->Profiler = GetContext()->Profiler.WithPrefix("/tables");
    tableContext->Tag = Format("%v/cleanup", GetComputationId());

    const auto keyStates = New<NTables::TKeyStates>(
        tableContext,
        GetDynamicSpec()->StateManager->TableRequest);
    const auto partitionStates = New<NTables::TPartitionStates>(
        tableContext,
        GetDynamicSpec()->StateManager->TableRequest,
        Format("%v/cleanup", GetComputationId()));
    const auto keyVisitorStates = New<NTables::TKeyVisitorStates>(
        tableContext,
        GetDynamicSpec()->StateManager->TableRequest);
    const auto keysToErase = [&] () -> std::vector<NTables::TKeyStates::TTableKey> {
        if (eraseOwnedState && GetContext()->Partition->SourceKey.has_value()) {
            const auto& key = *GetContext()->Partition->SourceKey;
            return WaitFor(keyStates->ListAll({.ComputationId = GetComputationId(), .ExactKey = key}))
                .ValueOrThrow();
        }
        return {};
    }();
    auto partitionsToErase = WaitFor(partitionStates->ListAll({.PartitionId = GetContext()->Partition->PartitionId})).ValueOrThrow();
    // Wipe key_visitor_states only on completion (eraseOwnedState), when the
    // partition exclusively owns its range; on interrupt the range is handed to
    // overlapping successors that are still writing this coverage.
    std::vector<std::pair<NTables::IKeyVisitorStates::TTableKey, std::optional<NTables::IKeyVisitorStates::TValue>>> keyVisitorMutations;
    if (eraseOwnedState && !GetContext()->Partition->SourceKey.has_value()) {
        const auto keyVisitorRowsToErase = WaitFor(keyVisitorStates->ReadAll({
                .ComputationId = GetComputationId(),
                .LowerKey = GetContext()->Partition->LowerKey.value_or(MinKey()),
                .UpperKey = GetContext()->Partition->UpperKey.value_or(MaxKey()),
                                                   }))
            .ValueOrThrow();
        keyVisitorMutations.reserve(keyVisitorRowsToErase.size());
        for (auto& [tableKey, _] : keyVisitorRowsToErase) {
            keyVisitorMutations.emplace_back(tableKey, std::nullopt);
        }
    }

    // A completed partition owns its range and nothing is redelivered to it, so its frontiers and the
    // retired rows it owns are no longer needed.
    NTables::IFrontierDeduplicationTablePtr frontierDeduplicationTable;
    std::vector<TPartitionId> frontierDeduplicationRowsToErase;
    if (eraseOwnedState && GetSpec()->InputDeduplication != EInputDeduplication::InputMessages) {
        frontierDeduplicationTable = CreateFrontierDeduplicationTable(GetDynamicSpec()->InputStore->TableRequest);
        frontierDeduplicationRowsToErase = ListFrontierDeduplicationRowsToErase(
            frontierDeduplicationTable,
            *GetContext()->Partition);
    }

    {
        auto transaction = PrepareTransaction(context);
        // Release local state owners after draining callbacks; flushing them here would undo the erases.
        ClearStateOwners();
        keyStates->Erase(transaction, keysToErase);
        partitionStates->Erase(transaction, partitionsToErase);
        if (!keyVisitorMutations.empty()) {
            keyVisitorStates->Write(transaction, keyVisitorMutations);
        }
        if (frontierDeduplicationTable) {
            frontierDeduplicationTable->Delete(transaction, GetComputationId(), frontierDeduplicationRowsToErase);
        }
        WaitFor(GetTransactionManager()->CommitTransaction(transaction)).ThrowOnError();
    }

    WaitFor(GetTransactionManager()->Cleanup()).ThrowOnError();

    FinishRunIteration();
    YT_TLOG_INFO("Completed DoCleanup");
}

void TUniversalComputationBase::ClearStateOwners()
{
    {
        auto guard = Guard(InflightHistoryLock_);
        SourceHealthRefreshEnabled_ = false;
    }
    SinkSnapshot_.Store(nullptr);
    for (const auto& [_, sink] : Sinks_) {
        sink->Terminate();
    }
    Sinks_.clear();
    BufferWarmupState_.Reset();
    StateManager_->Clear();
}

void TUniversalComputationBase::ValidateOutputParentKey(const std::optional<TKey>& parentKey) const
{
    if (Sinks_.empty()) {
        return;
    }
    THROW_ERROR_EXCEPTION_UNLESS(
        parentKey == GetContext()->Partition->SourceKey,
        "Sink parent key does not match partition source key")
        .With("parent_key", parentKey)
        .With("source_key", GetContext()->Partition->SourceKey);
}

ISinkPtr TUniversalComputationBase::GetSink(const TSinkId& sinkId) const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(GetContext()->SerializedInvoker);
    return GetOrCrash(Sinks_, sinkId);
}

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

std::vector<TStateName> GetSweptJoinerNames(const TKeyVisitorStreamSpec& streamSpec)
{
    std::vector<TStateName> names;
    for (const auto* list : {&streamSpec.ExternalNames, &streamSpec.WeakExternalNames}) {
        if (*list) {
            names.insert(names.end(), (*list)->begin(), (*list)->end());
        }
    }
    return names;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

THashMap<TStateName, THashSet<TKey>> TUniversalComputationBase::CollectVisitorDrivenJoinerKeys(
    const IInputContextPtr& inputContext) const
{
    if (inputContext->GetVisits().empty()) {
        return {};
    }
    const auto& joiners = StateManager_->GetExternalStateJoiners();
    THashMap<TStreamId, std::vector<TStateName>> boundJoinersByStream;
    for (const auto& [streamId, streamSpec] : GetSpec()->KeyVisitorStreams) {
        for (const auto& name : GetSweptJoinerNames(*streamSpec)) {
            auto it = joiners.find(name);
            if (it != joiners.end() && it->second->IsVisitorDriven()) {
                boundJoinersByStream[streamId].push_back(name);
            }
        }
    }
    if (boundJoinersByStream.empty()) {
        return {};
    }
    THashMap<TStateName, THashSet<TKey>> result;
    for (const auto& visit : inputContext->GetVisits()) {
        auto it = boundJoinersByStream.find(visit->StreamId);
        if (it == boundJoinersByStream.end()) {
            continue;
        }
        for (const auto& name : it->second) {
            result[name].insert(visit->Key);
        }
    }
    return result;
}

bool TUniversalComputationBase::ComputeHasVisitorDrivenJoiners() const
{
    const auto& joiners = StateManager_->GetExternalStateJoiners();
    for (const auto& [streamId, streamSpec] : GetSpec()->KeyVisitorStreams) {
        for (const auto& name : GetSweptJoinerNames(*streamSpec)) {
            auto it = joiners.find(name);
            if (it != joiners.end() && it->second->IsVisitorDriven()) {
                return true;
            }
        }
    }
    return false;
}

void ValidateKeyVisitorJoinerBindings(const TComputationSpec& spec)
{
    THashMap<TStateName, TStreamId> bindingStream;
    for (const auto& [streamId, streamSpec] : spec.KeyVisitorStreams) {
        for (const auto& name : GetSweptJoinerNames(*streamSpec)) {
            auto it = spec.ExternalStateJoiners.find(name);
            if (it == spec.ExternalStateJoiners.end()) {
                continue;
            }
            if (!TRegistry::Get()->IsExternalStateJoinerVisitorDriven(it->second->ExternalStateJoinerClassName)) {
                continue;
            }
            auto [existing, inserted] = bindingStream.emplace(name, streamId);
            THROW_ERROR_EXCEPTION_UNLESS(inserted,
                "Visitor-driven joiner %Qv is referenced by more than one key_visitor stream "
                "(%v and %v); a visitor-driven joiner may be bound to at most one stream",
                name,
                existing->second,
                streamId);
        }
    }
}

bool IsKeyVisitorUpstreamCompleted(
    const TComputationSpec& spec,
    const TStreamId& visitStreamId,
    const THashSet<TStreamId>& completedUpstreamStreams)
{
    auto upstreamStreams = ComputeKeyVisitorUpstreamStreams(spec, visitStreamId);
    for (const auto& streamId : upstreamStreams) {
        if (!completedUpstreamStreams.contains(streamId)) {
            return false;
        }
    }
    return true;
}

void TUniversalComputationBase::ValidateSpec(const TComputationSpec& spec, const TSpecValidationContext& /*context*/)
{
    ValidateKeyVisitorJoinerBindings(spec);
}

void TUniversalComputationBase::PreloadKeyStates(const IInputContextPtr& inputContext)
{
    const bool hasPreloadCallbacks = StateManager_->HasPreloadCallbacks();
    if (!hasPreloadCallbacks && !HasVisitorDrivenJoiners_) {
        return;
    }

    auto visitorDrivenJoinerKeys = CollectVisitorDrivenJoinerKeys(inputContext);

    if (!hasPreloadCallbacks && visitorDrivenJoinerKeys.empty()) {
        return;
    }

    YT_TLOG_DEBUG("Preload key states")
        .With("MessageCount", inputContext->GetMessages().size())
        .With("TimerCount", inputContext->GetTimers().size())
        .With("VisitCount", inputContext->GetVisits().size());
    WaitFor(AllSucceeded(std::vector<TFuture<void>>{
            StateManager_->PreloadKeyStates(inputContext),
            StateManager_->PreloadVisitorDrivenJoiners(visitorDrivenJoinerKeys),
            }))
        .ThrowOnError();
}

auto TUniversalComputationBase::CreateStreamMessageCounters(const NProfiling::TProfiler& profiler, const TComputationSpecPtr& spec)
    -> THashMap<TStreamId, TStreamMessageCounters>
{
    THashMap<TStreamId, TStreamMessageCounters> counters;
    for (const auto& streamId : Concatenate(
        spec->InputStreamIds,
        GetKeys(spec->SourceStreams),
        GetKeys(spec->TimerStreams),
        GetKeys(spec->KeyVisitorStreams)))
    {
        auto streamProfiler = profiler.WithTag("stream_id", streamId.Underlying());
        counters[streamId] = TStreamMessageCounters{
            .TotalMessages = streamProfiler.WithMemOnly().Counter("/total"),
            .LateMessages = streamProfiler.WithMemOnly().Counter("/late"),
        };
    }
    return counters;
}

////////////////////////////////////////////////////////////////////////////////

std::vector<TStreamId> TUniversalComputationBase::GetInputEventLagStreamIds(const TComputationSpecPtr& spec)
{
    std::vector<TStreamId> result;
    for (const auto& streamId : Concatenate(
        spec->InputStreamIds,
        GetKeys(spec->SourceStreams),
        GetKeys(spec->TimerStreams),
        GetKeys(spec->KeyVisitorStreams)))
    {
        result.push_back(streamId);
    }
    return result;
}

std::vector<TStreamId> TUniversalComputationBase::GetOutputEventLagStreamIds(const TComputationSpecPtr& spec)
{
    return {spec->OutputStreamIds.begin(), spec->OutputStreamIds.end()};
}

void TUniversalComputationBase::ObserveEpochEventLags(TInstant commitNow)
{
    InputEventLagObserver_.Flush(commitNow);
    OutputEventLagObserver_.Flush(commitNow);
}

////////////////////////////////////////////////////////////////////////////////

void TUniversalComputationBase::DrainDistributedOutputs(const IComputationRunContextPtr& context)
{
    // Atomically extract both pending deques under a single lock acquisition.
    auto [pending, initPending] = PendingProcessedOutputs_->Extract();

    // OutputStore in-flight set drains via TryUnregister below.
    ProcessDistributedMessages(context, std::move(pending));

    // NOLINTNEXTLINE(bugprone-use-after-move): ProcessDistributedMessages takes an rvalue reference and does not move the deque.
    ClearAsynchronously(std::move(pending));

    if (!initPending.empty()) {
        std::vector<TOutputMessageConstPtr> initMessages(
            std::make_move_iterator(initPending.begin()),
            std::make_move_iterator(initPending.end()));
        OutputStore_->TryUnregisterBatch(initMessages);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
