#include "swift_ordered_source_computation.h"

#include "computation_tracer.h"
#include "message_filter.h"
#include "meta_setter.h"
#include "stores/input_store.h"
#include "stores/output_store.h"
#include "stores/timer_store.h"
#include "watermark_aligner.h"

#include "job_state/state_manager.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/sink.h>
#include <yt/yt/flow/library/cpp/common/source.h>
#include <yt/yt/flow/library/cpp/common/time_provider.h>

#include <yt/yt/flow/library/cpp/connectors/common/ordered_source.h>
#include <yt/yt/flow/library/cpp/misc/ordered_memory.h>
#include <yt/yt/flow/library/cpp/misc/prefetch.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/ytree/ephemeral_node_factory.h>

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/iterator/zip.h>

#include <contrib/libs/pdqsort/pdqsort.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

using namespace NTracing;
using namespace NYson;
using namespace NYTree;
using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

struct TSwiftOrderedSourceComputationOutputMessage
    : public TOutputMessage
{
    using TOutputMessage::TOutputMessage;

    TOnDistributedCallback OnDistributedCallback;
};

using TSwiftOrderedSourceComputationOutputMessagePtr = TIntrusivePtr<TSwiftOrderedSourceComputationOutputMessage>;

////////////////////////////////////////////////////////////////////////////////

void TSwiftOrderedSourceTimestampMemory::Register(TRegistrar registrar)
{
    registrar.Parameter("read_delay_estimator", &TThis::ReadDelayEstimator)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TSwiftOrderedSourceComputation::TExtendedParameters::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TSwiftOrderedSourceComputation::TExtendedDynamicParameters::Register(TRegistrar registrar)
{
    registrar.Parameter("max_read_window", &TThis::MaxReadWindow)
        .Default(TDuration::Minutes(10));
}

////////////////////////////////////////////////////////////////////////////////

void TSwiftOrderedSourceComputation::ValidateSpec(const TComputationSpec& spec, const TSpecValidationContext& /*context*/)
{
    ValidateOrderedSourceSpec(spec, "TSwiftOrderedSourceComputation");
}

void TSwiftOrderedSourceComputation::DoExecute(const IComputationRunContextPtr& context, TTraceContextGuard&& initTraceContextGuard)
{
    YT_TLOG_INFO("Started DoExecute");
    YT_VERIFY(TimerStore_);
    YT_VERIFY(InputStore_);
    YT_VERIFY(OrderedSource_);
    WaitFor(InputStore_->Init()).ThrowOnError();
    WaitFor(TimerStore_->Init()).ThrowOnError();
    if (!TimerStore_->IsEmpty()) {
        THROW_ERROR_EXCEPTION("Persisted timer store expected to be empty");
    }

    const auto initContext = StateManager_->CreateContext()->AsKey(*GetContext()->Partition->SourceKey);
    TimestampMemory_ = WaitFor(initContext->CreateMutableStateClient<TSwiftOrderedSourceTimestampMemory>(TimestampMemoryStateName)).ValueOrThrow();
    auto& timestampMemory = TimestampMemory_;
    ReadDelayEstimateError_ = GetContext()->StatusProfiler->ErrorState("read_delay_estimate");

    WatermarkGenerator_ = CreateWatermarkGenerator(
        GetSpec()->WatermarkStrategy->WatermarkGenerator,
        GetContext()->Profiler.WithPrefix("/watermark_generator"),
        Logger);
    WatermarkGenerator_->Init(initContext->WithPrefix(WatermarkStateName));

    OrderedSource_->Init(initContext->WithPrefix(ActiveSourceStateName));

    const auto watermarkAligner = CreateWatermarkAligner(
        GetSpec()->WatermarkStrategy->WatermarkAlignment,
        Logger);

    auto prepareInflights = [&] (auto&& inflights, TSystemTimestamp now) {
        auto& sourceInflight = GetOrCrash(inflights, *ActiveSourceStreamId_);
        sourceInflight = BuildReadDelayInflight(sourceInflight, TInstant::Seconds(now.Underlying()));
        if (HasReadDelays()) {
            ReadDelayStatus_.Store(ReadDelayQueue_.BuildStatus(GetReadDelayThreshold(), GetDynamicSpec()->Draining));
        }
        if (!timestampMemory->empty()) {
            auto minTimestamp = timestampMemory->front().second;
            for (const auto& streamId : GetSpec()->OutputStreamIds) {
                auto& currentTimestamp = GetOrCrash(inflights, streamId)->MinSystemTimestamp;
                if (currentTimestamp) {
                    currentTimestamp = std::min(*currentTimestamp, minTimestamp);
                } else {
                    currentTimestamp = minTimestamp;
                }
            }
        }
        return std::forward<decltype(inflights)>(inflights);
    };

    bool isFinished = true;
    {
        auto iterGuard = StartRunIteration(context);
        const auto [now, uniqueSeqNo] = GenerateGlobalUniqueSeqNo();
        DoInit(StateManager_->CreateContext());
        CommitInitialSourceProgress();
        isFinished = UpdateStatus(/*reportTime*/ now, /*systemWatermark*/ now, prepareInflights(WatermarkGenerator_->Apply(BuildInflights(context, now), {*ActiveSourceStreamId_}), now));
        FinishRunIteration();
    }
    initTraceContextGuard.Release();
    YT_TLOG_INFO("Init completed");

    while (!isFinished) {
        auto iterGuard = StartRunIteration(context);
        auto dynamicSpec = GetDynamicSpec();

        const auto outputLimitsCheckResult = CheckOutputLimits(dynamicSpec);
        const auto partitionReadWatermark = WatermarkGenerator_->GetPartitionReadWatermark(OrderedSource_->GetReadEventWatermark());
        const bool alignmentCheck = !dynamicSpec->Draining
            ? watermarkAligner->IsAllowToRead(partitionReadWatermark, GetEpochWatermarkState())
            : true;
        const bool windowCheck = OrderedSource_->GetAlignmentTimestampWindow() < GetDynamicParameters()->MaxReadWindow;
        const bool allowRead = outputLimitsCheckResult.AllowedInputStreams.contains(*ActiveSourceStreamId_) && alignmentCheck && windowCheck;

        std::vector<ISource::TMessageBatch> sourceMessageBatches;
        if (ReadDelayQueue_.Empty() && allowRead) {
            TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Input.Fetch"));
            sourceMessageBatches = WaitFor(OrderedSource_->GetNextBatch(TMessageBatcherSettingsPtr(dynamicSpec))).ValueOrThrow();
            i64 sourceMessageCount = 0;
            for (const auto& sourceBatch : sourceMessageBatches) {
                sourceMessageCount += std::ssize(sourceBatch.Messages);
            }
            context->RegisterSourceMessages(sourceMessageCount);
            YT_TLOG_INFO("Got batch")
                .With("SourceBatches", sourceMessageBatches.size())
                .With("SourceMessages", sourceMessageCount);
        }

        auto generateSeqNoFuture = GetTimeProvider()->GenerateGlobalUniqueSeqNo();

        auto inputWatermarks = THashMap<TStreamId, TSystemTimestamp>{{*ActiveSourceStreamId_, partitionReadWatermark}};
        for (const auto& messageBatch : sourceMessageBatches) {
            RegisterInputBeforeProcessing(messageBatch.Messages, {}, {}, inputWatermarks);
        }
        const auto readSamples = ProcessSourceBatches(std::move(sourceMessageBatches));

        const auto [now, uniqueSeqNo] = [&] {
            TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("GenerateGlobalUniqueSeqNo"));
            return WaitFor(generateSeqNoFuture).ValueOrThrow();
        }();

        const auto config = GetDynamicSpec()->SourceReadDelayEstimator;
        for (const auto& sample : readSamples) {
            TimestampMemory_->ReadDelayEstimator.RegisterInput(
                sample.LastMessageId.Underlying(),
                sample.SystemTime,
                sample.EventTime,
                {static_cast<double>(sample.Statistics.Count), static_cast<double>(sample.Statistics.ByteSize)},
                TInstant::Seconds(now.Underlying()),
                config);
        }

        auto publishResult = CheckDelayedMessages(context, iterGuard.TraceContext, now, MakeStrong(&*timestampMemory), dynamicSpec);

        auto tx = PrepareTransaction(context);

        {
            TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Sync"));
            DoSync(tx);
            timestampMemory->AdvanceExclusive(OrderedSource_->GetMaxPersistedMessageIdExclusive());
        }
        Commit(context, tx);

        isFinished = UpdateStatus(/*reportTime*/ now, /*systemWatermark*/ now, prepareInflights(WatermarkGenerator_->Apply(BuildInflights(context, now), {*ActiveSourceStreamId_}), now));
        if (!publishResult.EmptyEpoch) {
            NoteNonEmptyRunIteration();
        }
        FinishRunIteration();

        if (publishResult.EmptyEpoch) {
            if (!ReadDelayQueue_.Empty()) {
                TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Input.InjectionDelay", EEpochPartKind::Waiting));
                YT_TLOG_INFO("Injection delayed epoch")
                    .With("ReadDelay", ConvertToYsonString(ReadDelayStatus_.Acquire(), EYsonFormat::Text));
                TDelayedExecutor::WaitForDuration(dynamicSpec->EmptyBatchBackoff);
            } else if (!alignmentCheck) {
                TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Input.WatermarkAlignment", EEpochPartKind::Waiting));
                YT_TLOG_INFO("Watermark unaligned epoch")
                    .With("PartitionReadWatermark", partitionReadWatermark);
                TDelayedExecutor::WaitForDuration(dynamicSpec->EmptyBatchBackoff);
            } else if (!windowCheck) {
                TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Input.ReadWindow", EEpochPartKind::Waiting));
                YT_TLOG_INFO("Read window by alignment timestamp is too long")
                    .With("Window", OrderedSource_->GetAlignmentTimestampWindow())
                    .With("MaxWindow", GetDynamicParameters()->MaxReadWindow);
                TDelayedExecutor::WaitForDuration(dynamicSpec->EmptyBatchBackoff);
            } else {
                WaitForBackoff(dynamicSpec, outputLimitsCheckResult, /*emptyInput*/ true);
            }
        }

        // NOLINTNEXTLINE(bugprone-use-after-move): ProcessSourceBatches takes an rvalue reference and leaves the input messages in place.
        ClearAsynchronously(std::move(sourceMessageBatches));
    }
}

std::vector<TReadDelayInput> TSwiftOrderedSourceComputation::ProcessSourceBatches(
    std::vector<ISource::TMessageBatch>&& sourceMessageBatches)
{
    if (sourceMessageBatches.empty()) {
        return {};
    }

    auto readSamples = HasReadDelays() ? PrepareReadDelayInputs(sourceMessageBatches) : std::vector<TReadDelayInput>{};
    std::vector<int> keptSampleIndices;
    keptSampleIndices.reserve(readSamples.size());

    THashMap<TStreamId, TBatchStatistics> skippedStatistics;
    std::vector<ISource::TMessageBatch> keptBatches;
    keptBatches.reserve(sourceMessageBatches.size());
    // The timestamp memory is keyed by these ids, so they are taken before filtering: a dynamic
    // filter change must not move a re-read batch past the registered boundary.
    std::vector<TMessageId> keptFirstMessageIds;
    keptFirstMessageIds.reserve(sourceMessageBatches.size());
    i64 skippedCount = 0;
    for (int batchIndex = 0; batchIndex < std::ssize(sourceMessageBatches); ++batchIndex) {
        auto& batch = sourceMessageBatches[batchIndex];
        auto firstMessageId = batch.Messages.empty() ? TMessageId{} : batch.Messages.front()->MessageId;
        if (Filter_->IsEnabled()) {
            auto [kept, skipped, statistics] = Filter_->Partition(std::move(batch.Messages));
            skippedCount += std::ssize(skipped);
            for (const auto& [streamId, totals] : statistics) {
                skippedStatistics[streamId] += totals;
            }
            if (kept.empty()) {
                OrderedSource_->MarkPublished(batch.Cookie);
                OrderedSource_->MarkPersisted(batch.Cookie);
                continue;
            }
            batch.Messages = std::move(kept);
        }
        if (!readSamples.empty()) {
            keptSampleIndices.push_back(batchIndex);
        }
        keptBatches.push_back(std::move(batch));
        keptFirstMessageIds.push_back(std::move(firstMessageId));
    }
    if (skippedCount > 0) {
        SkippedByExpressionCounter_.Increment(skippedCount);
        YT_TLOG_INFO("Skipped source messages by expression")
            .With("Skipped", skippedCount)
            .With("KeptBatches", keptBatches.size());
    }
    sourceMessageBatches = std::move(keptBatches);

    // Each source message batch corresponds to one offset and may contain multiple messages.
    // We treat each source batch as its own unit for watermark purposes.
    // The indices map is keyed by raw pointer because the source batches outlive this function.
    absl::flat_hash_map<const TInputMessage*, int> sourceMessageBatchIndices;
    std::vector<TInputMessageConstPtr> allSourceMessages;
    size_t totalMessages = 0;
    for (const auto& batch : sourceMessageBatches) {
        totalMessages += batch.Messages.size();
    }
    allSourceMessages.reserve(totalMessages);
    sourceMessageBatchIndices.reserve(totalMessages);
    for (int i = 0; i < std::ssize(sourceMessageBatches); ++i) {
        for (const auto& message : sourceMessageBatches[i].Messages) {
            allSourceMessages.push_back(message);
            sourceMessageBatchIndices[message.Get()] = i;
        }
    }

    ThrottleInputBatch(allSourceMessages, {}, {});

    TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Process"));
    auto inputContext = New<TInputContext>(allSourceMessages, std::vector<TInputTimerConstPtr>{});

    TRootOutputCollector::TTransformResult result;
    if (!allSourceMessages.empty()) {
        auto metaSetter = CreateDeterministicMetaSetter(GetSpec(), EventTimestampAssigner_);
        auto outputCollector = New<TRootOutputCollector>(GetSpec(), metaSetter, /*supportsDistribute*/ true);
        DoProcess(inputContext, outputCollector->SetParents(inputContext->GetMessages(), inputContext->GetTimers(), {}));
        result = outputCollector->CollectResult();
    }
    THROW_ERROR_EXCEPTION_UNLESS(result.OutputTimers.empty(), "SwiftSourceComputation does not support timers");
    RegisterResults(inputContext, std::move(result.LineageDelta), std::move(skippedStatistics));

    const auto& flatDistribute = result.OutputMessagesDistribute;
    YT_VERIFY(flatDistribute.size() == result.OutputMessages.size());

    // Group messages and output flags by source batch index.
    std::vector<std::vector<TMessage>> candidateOutputMessages(sourceMessageBatches.size());
    std::vector<std::vector<bool>> isOutputByBatch(sourceMessageBatches.size());
    for (auto&& [output, outputParents, isOutput] : Zip(result.OutputMessages, result.OutputMessagesParentMessageIds, flatDistribute)) {
        if (outputParents->ParentMessages.size() != 1 || outputParents->ParentTimers.size() != 0) {
            THROW_ERROR_EXCEPTION("Expected exactly one parent message, got %v",
                outputParents->ParentMessages.size());
        }
        int index = GetOrCrash(sourceMessageBatchIndices, outputParents->ParentMessages[0].Get());
        // SystemTimestamp will be set later in CheckDelayedMessages.
        candidateOutputMessages[index].push_back(std::move(output));
        isOutputByBatch[index].push_back(isOutput);
    }

    std::vector<TWatermarkGeneratorCookie> watermarkGeneratorCookies;
    watermarkGeneratorCookies.reserve(candidateOutputMessages.size());
    for (const auto& batch : candidateOutputMessages) {
        watermarkGeneratorCookies.push_back(WatermarkGenerator_->RegisterRead(batch));
    }

    {
        i64 outputCount = 0;
        for (const auto& isOutput : isOutputByBatch) {
            for (const bool flag : isOutput) {
                if (flag) {
                    outputCount += 1;
                }
            }
        }

        YT_TLOG_INFO("Process completed")
            .With("SourceBatches", std::ssize(sourceMessageBatches))
            .With("SourceMessages", std::ssize(allSourceMessages))
            .With("CandidateOutputMessages", std::ssize(result.OutputMessages))
            .With("OutputMessages", outputCount);
    }

    for (i64 i = 0; i < std::ssize(sourceMessageBatches); ++i) {
        YT_VERIFY(!sourceMessageBatches[i].Messages.empty());
        auto timestamp = GetReadDelayBatchTimestamp(candidateOutputMessages[i]);
        if (!readSamples.empty() && !candidateOutputMessages[i].empty()) {
            readSamples[keptSampleIndices[i]].EventTime = TInstant::Seconds(timestamp.Underlying());
        }
        ReadDelayQueue_.Push(
            {
                .FirstMessageId = std::move(keptFirstMessageIds[i]),
                .BatchCookie = std::move(sourceMessageBatches[i].Cookie),
                .InputStatistics = readSamples.empty() ? TBatchStatistics{} : readSamples[keptSampleIndices[i]].Statistics,
                .CandidateOutputMessages = std::move(candidateOutputMessages[i]),
                .IsOutput = std::move(isOutputByBatch[i]),
                .Timestamp = timestamp,
                .WatermarkGeneratorCookie = watermarkGeneratorCookies[i],
            });
    }
    return readSamples;
}

TSwiftOrderedSourceComputation::TPublishResult TSwiftOrderedSourceComputation::CheckDelayedMessages(
    IComputationRunContextPtr context,
    NTracing::TTraceContextPtr epochTraceContext,
    TSystemTimestamp now,
    TIntrusivePtr<TOrderedMemory<TMessageId, TSystemTimestamp>> timestampMemory,
    TDynamicComputationSpecPtr dynamicSpec)
{
    // This function starts distributing some of delayed messages. Use common for all computations part name here.
    TTraceContextGuard traceGuard(Tracer_->CreateEpochPartTraceContext("Distribute.Start"));

    const auto thresholdTimestamp = GetReadDelayThreshold();

    i64 publishedInputBatches = 0;
    i64 publishedParsed = 0;
    i64 publishedOutputs = 0;

    // Accumulate all output messages across all processed batches for a single RegisterOutputMessages call.
    std::vector<TOutputMessageConstPtr> allOutputMessages;
    bool outputMessagesSorted = true;
    const auto publication = ReadDelayQueue_.GetPublishablePrefix(thresholdTimestamp, dynamicSpec->Draining, timestampMemory);
    allOutputMessages.reserve(publication.CandidateOutputCount);

    for (size_t i = 0; i < publication.BatchCount; ++i) {
        auto processed = ReadDelayQueue_.Pop();
        publishedParsed += std::ssize(processed.CandidateOutputMessages);

        timestampMemory->Register(processed.FirstMessageId, now);
        auto extractedTimestamp = timestampMemory->Extract(processed.FirstMessageId);
        for (auto& message : processed.CandidateOutputMessages) {
            message.SystemTimestamp = extractedTimestamp;
        }

        YT_VERIFY(processed.CandidateOutputMessages.size() == processed.IsOutput.size());

        publishedInputBatches += 1;
        OrderedSource_->MarkPublished(processed.BatchCookie);

        auto batchTracker = TDistributingTracker([
            weakThis = MakeWeak(this),
            batchCookie = std::move(processed.BatchCookie),
            watermarkGeneratorCookie = std::move(processed.WatermarkGeneratorCookie)
        ] {
            if (auto strongThis = weakThis.Lock()) {
                YT_VERIFY(GetCurrentInvoker() == strongThis->GetContext()->SerializedInvoker,
                    "Callback must be called only from DrainDistributedOutputs() or in Activate() synchronously");
                strongThis->WatermarkGenerator_->MarkPersisted(watermarkGeneratorCookie);
                strongThis->OrderedSource_->MarkPersisted(batchCookie);
            }
        });
        for (int i = 0; i < std::ssize(processed.CandidateOutputMessages); ++i) {
            auto& message = processed.CandidateOutputMessages[i];
            if (!processed.IsOutput[i]) {
                continue;
            }
            if (OutputStore_->Contains(message)) {
                continue;
            }
            publishedOutputs += 1;

            auto outputMessage = New<TSwiftOrderedSourceComputationOutputMessage>(
                std::move(message),
                GetContext()->StreamSpecStorage,
                GetSpec()->MaxLocalMessageByteSize);
            outputMessage->OnDistributedCallback = batchTracker.AddDestination();
            if (outputMessagesSorted && !allOutputMessages.empty()) {
                outputMessagesSorted = allOutputMessages.back()->MessageId <= outputMessage->MessageId;
            }
            allOutputMessages.push_back(std::move(outputMessage));
        }

        batchTracker.Activate();
    }
    // Custom suffixes need not follow emission order.
    if (!outputMessagesSorted) {
        pdqsort(allOutputMessages.begin(), allOutputMessages.end(), [] (const auto& lhs, const auto& rhs) {
            return lhs->MessageId < rhs->MessageId;
        });
    }

    OutputStore_->TryRegisterKeyedBatch(allOutputMessages, *GetContext()->Partition->SourceKey, /*persist*/ false);
    RegisterOutputMessages(context, allOutputMessages, *GetContext()->Partition->SourceKey);

    YT_TLOG_INFO("Publishing batch")
        .With("SourceBatches", publishedInputBatches)
        .With("Parsed", publishedParsed)
        .With("Outputs", publishedOutputs);

    epochTraceContext->AddTag("ytflow.epoch.published_input_batches", publishedInputBatches);
    epochTraceContext->AddTag("ytflow.epoch.published_parsed", publishedParsed);
    epochTraceContext->AddTag("ytflow.epoch.published_outputs", publishedOutputs);

    return {
        .EmptyEpoch = publishedInputBatches == 0,
    };
}

void TSwiftOrderedSourceComputation::ProcessDistributedMessages(const IComputationRunContextPtr& /*context*/, std::deque<TOutputMessageConstPtr>&& messages)
{
    OutputStore_->TryUnregisterBatch(messages);
    MakePrefetcher()
        .Add([] (const TOutputMessageConstPtr& message) {
            Y_PREFETCH_READ(message.Get(), 3);
        })
        .ForEach(messages, [] (const TOutputMessageConstPtr& message) {
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
            static_cast<TSwiftOrderedSourceComputationOutputMessage*>(const_cast<TOutputMessage*>(message.Get()))->OnDistributedCallback();
        });
}

TComputationStatusPtr TSwiftOrderedSourceComputation::GetStatus()
{
    auto status = TOrderedSourceComputationBase::GetStatus();
    if (auto readDelay = ReadDelayStatus_.Acquire()) {
        auto& payload = status->PartitionStatus->ComputationStatus;
        payload = GetEphemeralNodeFactory()->CreateMap();
        payload->AddChild("read_delay", ConvertTo<IMapNodePtr>(readDelay));
    }
    return status;
}

TInflightStreamTraverseDataPtr TSwiftOrderedSourceComputation::BuildReadDelayInflight(
    const TInflightStreamTraverseDataPtr& inflight,
    TInstant now)
{
    if (!HasReadDelays()) {
        return inflight;
    }
    auto observation = MakeReadDelayObservation(inflight->InflightMetrics, now, GetReadDelayThreshold());
    TSourceReadDelayEstimate estimate;
    if (observation.ReadDelayEventThreshold != TInstant::Zero()) {
        estimate = TimestampMemory_->ReadDelayEstimator.Estimate(observation, GetDynamicSpec()->SourceReadDelayEstimator);
    }
    ReadDelayEstimateError_->SetError(GetReadDelayEstimateWarning(estimate));
    return NFlow::BuildReadDelayInflight(inflight, estimate);
}

THashMap<std::string, THashMap<TStreamId, TJobEntityLimitStatus>> TSwiftOrderedSourceComputation::GetExtraInputLimits()
{
    if (!OrderedSource_ || !ActiveSourceStreamId_) {
        return {};
    }
    THashMap<std::string, THashMap<TStreamId, TJobEntityLimitStatus>> result;
    auto& entityLimitStatus = result["max_read_window_seconds"][*ActiveSourceStreamId_];
    entityLimitStatus.Limit = GetDynamicParameters()->MaxReadWindow.Seconds();
    entityLimitStatus.Used = OrderedSource_->GetAlignmentTimestampWindow().Seconds();
    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
