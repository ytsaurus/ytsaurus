#include "companion_client_detail.h"

#include "batch_callbacks.h"
#include "batch_codec.h"
#include "companion_model.h"
#include "config.h"
#include "state_codec.h"

#include "private.h"

#include <library/cpp/iterator/concatenate.h>
#include <yt/yt/flow/library/cpp/common/external_metrics_reporter.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/timer.h>
#include <yt/yt/flow/library/cpp/common/visit.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/rpc/message.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <library/cpp/yt/misc/variant.h>

#include <library/cpp/yt/yson_string/convert.h>

#include <algorithm>

namespace NYT::NFlow::NCompanion {

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

void TCompanionComputationInfo::Register(TRegistrar registrar)
{
    registrar.Parameter("computation_id", &TThis::ComputationId);
    registrar.Parameter("computation_type", &TThis::CompanionComputationType)
        .Default();
    registrar.Parameter("supported_state_formats", &TThis::SupportedStateFormats)
        .Default({FormatEnum(EStateFormat::SimpleRow)});
    registrar.Parameter("supports_function_ids", &TThis::SupportsFunctionIds)
        .Default(false);
}

void TCompanionInfo::Register(TRegistrar registrar)
{
    registrar.Parameter("pid", &TThis::ProcessId)
        .Default();
    registrar.Parameter("supports_throttler_callbacks", &TThis::SupportsThrottlerCallbacks)
        .Default(false);
    registrar.Parameter("max_batch_request_size", &TThis::MaxBatchRequestSize)
        .Default(MaxCompanionBatchRpcSize)
        .DontSerializeDefault()
        .GreaterThan(0);
    registrar.Parameter("computations", &TThis::Computations)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

namespace {

// The client converts proto statuses via static_cast; keep the enums aligned.
static_assert(ECompanionResponseStatus::Ok == static_cast<ECompanionResponseStatus>(NProto::NCompanion::RS_OK));
static_assert(ECompanionResponseStatus::Error == static_cast<ECompanionResponseStatus>(NProto::NCompanion::RS_ERROR));
static_assert(ECompanionResponseStatus::JobNotFound == static_cast<ECompanionResponseStatus>(NProto::NCompanion::RS_JOB_NOT_FOUND));
static_assert(ECompanionResponseStatus::ResourceNotInitialized == static_cast<ECompanionResponseStatus>(NProto::NCompanion::RS_RESOURCE_NOT_INITIALIZED));

static_assert(ECompanionResourceExecuteStatus::Ok == static_cast<ECompanionResourceExecuteStatus>(NProto::NCompanion::RES_OK));
static_assert(ECompanionResourceExecuteStatus::Error == static_cast<ECompanionResourceExecuteStatus>(NProto::NCompanion::RES_ERROR));
static_assert(ECompanionResourceExecuteStatus::ResourceNotFound == static_cast<ECompanionResourceExecuteStatus>(NProto::NCompanion::RES_RESOURCE_NOT_FOUND));
static_assert(ECompanionResourceExecuteStatus::ResourceNotInitialized == static_cast<ECompanionResourceExecuteStatus>(NProto::NCompanion::RES_RESOURCE_NOT_INITIALIZED));
static_assert(ECompanionResourceExecuteStatus::Unsupported == static_cast<ECompanionResourceExecuteStatus>(NProto::NCompanion::RES_UNSUPPORTED));
static_assert(ECompanionResourceExecuteStatus::StaleResourceIncarnation == static_cast<ECompanionResourceExecuteStatus>(NProto::NCompanion::RES_STALE_RESOURCE_INCARNATION));

static_assert(ECompanionResourceCommand::Init == static_cast<ECompanionResourceCommand>(NProto::NCompanion::RC_INIT));
static_assert(ECompanionResourceCommand::Unload == static_cast<ECompanionResourceCommand>(NProto::NCompanion::RC_UNLOAD));

template <typename TRequestPtr>
void SetupBasicRequestFields(
    TRequestPtr request,
    const TComputationId& computationId,
    const TJobId& jobId)
{
    request->set_computation_id(ToProto<TProtobufString>(computationId));
    ToProto(request->mutable_job_id(), jobId);
    ToProto(request->mutable_request_id(), TGuid::Create());
}

template <typename TRequestPtr>
void AddStreamsToRequest(
    TRequestPtr request,
    const TStreamSpecsPtr& streamSpecs,
    const auto& streamIds)
{
    for (const auto& streamId : streamIds) {
        auto* addStreamPtr = request->add_streams();
        addStreamPtr->set_stream_id(ToProto<TProtobufString>(streamId));
        addStreamPtr->set_stream_spec_id(ToProto(streamSpecs->GetLastSpecId(streamId)));
        addStreamPtr->set_schema(ToProto(NYson::ConvertToYsonString(streamSpecs->GetSchema(streamId))));
    }
}

template <typename TRequestPtr>
void AddSpecsToRequest(
    TRequestPtr request,
    const TComputationSpecPtr& computationSpec,
    const TDynamicComputationSpecPtr& dynamicComputationSpec)
{
    request->set_spec(ToProto(NYson::ConvertToYsonString(computationSpec)));
    request->set_dynamic_spec(ToProto(NYson::ConvertToYsonString(dynamicComputationSpec)));
}

template <typename TJobInfoPtr>
void AddCompanionResourcesToJobInfo(
    TJobInfoPtr jobInfo,
    const std::vector<TCompanionResourceInstanceReference>& companionResources)
{
    jobInfo->mutable_companion_resources()->Reserve(companionResources.size());
    for (const auto& reference : companionResources) {
        ToProto(jobInfo->add_companion_resources(), reference);
    }
}

template <typename TJobInfoPtr>
void AddPartitionIdToJobInfo(TJobInfoPtr jobInfo, const std::optional<TPartitionId>& partitionId)
{
    if (partitionId) {
        ToProto(jobInfo->mutable_partition_id(), *partitionId);
    }
}

template <typename TMutableStatesPtr, typename TStatePayload>
void AddStatesToRequest(
    TMutableStatesPtr mutableStates,
    const THashMap<TStateName, TStateHolder<TStatePayload>>& states,
    TBatchAttachmentBuilder* attachments)
{
    for (const auto& [stateName, state] : states) {
        SerializeStateHolder(mutableStates->Add(), attachments, state, EStateDirection::Request);
    }
}

template <typename TStatePayload, typename TStatesPtr>
void ExtractStatesFromRequest(
    std::vector<TStateHolder<TStatePayload>>& states,
    const TStatesPtr& protoStates,
    const std::vector<TSharedRef>* attachments)
{
    for (const auto& protoState : protoStates) {
        states.push_back(ParseStateHolder<TStatePayload>(
            protoState,
            EStateDirection::Response,
            attachments));
    }
}

template <typename TResponse>
void ReportMetrics(
    const TResponse& response,
    const IExternalPerformanceMetricsReporterPtr& reporter)
{
    reporter->AddCpuTime(TDuration::MicroSeconds(response->metrics().cpu_time_ns() / 1000));
    reporter->SetMemoryUsage(static_cast<size_t>(response->metrics().allocated_bytes()));
}

void ValidateRequestResponseIds(const NYT::NProto::TGuid& requestId, const NYT::NProto::TGuid& responseId)
{
    auto expected = FromProto<TGuid>(requestId);
    auto actual = FromProto<TGuid>(responseId);

    if (expected != actual) {
        THROW_ERROR_EXCEPTION("Companion reply has a mismatched request ID: expected %v, actual %v",
            expected,
            actual)
            .With("expected_request_id", expected)
            .With("actual_request_id", actual);
    }
}

TCompanionResourceExecuteResponsePtr ParseResourceExecuteResponse(
    const NProto::NCompanion::TRspResourceExecute& protoResponse)
{
    auto response = New<TCompanionResourceExecuteResponse>();
    response->Status = static_cast<ECompanionResourceExecuteStatus>(protoResponse.status());
    if (protoResponse.has_error()) {
        response->Error = FromProto<TError>(protoResponse.error());
    }
    if (protoResponse.has_result()) {
        FromProto(&response->Result, protoResponse.result());
    }
    return response;
}

TCompanionOrderedSourceExecuteResponsePtr ParseOrderedSourceExecuteResponse(
    NProto::NCompanion::TRspOrderedSourceExecute* protoResponse,
    int maxRows)
{
    using NProto::NCompanion::TRspOrderedSourceExecute;
    using TResponse = TCompanionOrderedSourceExecuteResponse;

    auto response = New<TResponse>();
    response->ReplayStable = protoResponse->replay_stable();
    switch (protoResponse->result_case()) {
        case TRspOrderedSourceExecute::kError:
            response->Result = FromProto<TError>(protoResponse->error());
            break;

        case TRspOrderedSourceExecute::kListPartitions:
            response->Result = TResponse::TListPartitions{
                .PartitionIndexes = FromProto<std::vector<int>>(protoResponse->list_partitions().partition_indexes()),
            };
            break;

        case TRspOrderedSourceExecute::kDescribePartition: {
            const auto& description = protoResponse->describe_partition();
            response->Result = TOrderedSourcePartitionInfo{
                .ConsumerOffset = description.consumer_offset(),
                .AvailableFrom = description.available_from(),
                .EndOffset = YT_OPTIONAL_FROM_PROTO(description, end_offset),
                .ReadStartToken = YT_OPTIONAL_FROM_PROTO(description, read_start_token, std::string),
            };
            break;
        }

        case TRspOrderedSourceExecute::kRead: {
            auto* read = protoResponse->mutable_read();

            THROW_ERROR_EXCEPTION_IF(read->records_size() > maxRows, "Companion source read returned too many records: limit %v, actual %v", maxRows, read->records_size());

            auto& batch = response->Result.emplace<TResponse::TRead>();
            if (read->has_schema()) {
                FromProto(&batch.Schema, std::move(*read->mutable_schema()));
            }
            batch.Records.reserve(read->records_size());
            for (auto& record : *read->mutable_records()) {
                THROW_ERROR_EXCEPTION_UNLESS(record.heartbeat() != record.has_payload(), "Companion source record must carry either a payload or a pure heartbeat")
                    .With("offset", record.offset());
                auto& row = batch.Records.emplace_back();
                row.Offset = record.offset();
                row.WriteTimestamp = TSystemTimestamp(record.write_timestamp());
                row.EventTimestamp = TSystemTimestamp(record.event_timestamp());
                row.WriteTimeMilliseconds = YT_OPTIONAL_FROM_PROTO(record, write_time_milliseconds);
                row.EventWatermark = YT_OPTIONAL_FROM_PROTO(record, event_watermark, TSystemTimestamp);
                if (record.has_payload()) {
                    row.Payload = FromProto<std::string>(std::move(*record.mutable_payload()));
                }
            }
            break;
        }

        case TRspOrderedSourceExecute::kAdvanceConsumer:
            response->Result = TResponse::TAdvanceConsumer{
                .ConfirmedOffset = protoResponse->advance_consumer().confirmed_offset(),
            };
            break;

        default:
            THROW_ERROR_EXCEPTION("Missing companion source result");
    }
    return response;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TCompanionClient::TCompanionClient(
    const TCompanionExecutionConfig& config,
    const std::string& address,
    const TDuration& timeout,
    const TDuration& processBatchTimeout,
    const TExponentialBackoffOptions& backoffOptions,
    const IStatusProfilerPtr& statusProfiler,
    NProfiling::TProfiler profiler,
    size_t maxBatchRpcSize)
    : Transport_(config.Transport)
    , MaxBatchRpcSize_(maxBatchRpcSize)
    , MaxBatchRequestSize_(maxBatchRpcSize)
    , Timeout_(timeout)
    , ProcessBatchTimeout_(processBatchTimeout)
    , BackoffOptions_(backoffOptions)
    , Logger(CompanionLogger().WithTag("Client", "Companion"))
    , CompanionProxy_(CreateCompanionProxy(config, address))
    , StatusProfiler_(statusProfiler)
    , Profiler_(profiler.WithPrefix("/companion_client"))
{
    YT_VERIFY(maxBatchRpcSize > 0 && maxBatchRpcSize <= MaxCompanionBatchRpcSize);
}

TCompanionResponsePtr TCompanionClient::DoProcessWithCompanionSync(
    const TCompanionProcessRequestPtr& companionRequest,
    const IExternalPerformanceMetricsReporterPtr& reporter)
{
    const bool useAttachments = Transport_ == ECompanionTransport::YTRpc;
    const bool withCallbacks = useAttachments && companionRequest->OpenThrottlerAttempt;
    auto request = withCallbacks ? CompanionProxy_.ProcessBatchWithCallbacks() : CompanionProxy_.ProcessBatch();
    const auto batchTimeout = ProcessBatchTimeout_;
    if (useAttachments && companionRequest->NoThrottlers) {
        request->set_no_throttlers(true);
    }
    TBatchAttachmentBuilder requestAttachments(useAttachments ? &request->Attachments() : nullptr);

    SetupBasicRequestFields(
        request,
        companionRequest->ComputationId,
        companionRequest->JobId);

    // Stream specs for messages serialization.
    auto messageStreamSpecs = companionRequest->GetMessageStreamSpecs();

    // Streams & JobInfo.
    auto inputOutputStreams = Concatenate(
        companionRequest->ComputationSpec->InputStreamIds,
        companionRequest->ComputationSpec->OutputStreamIds);

    if (companionRequest->OverrideStreamSpecs) {
        AddStreamsToRequest(
            request,
            companionRequest->OverrideStreamSpecs,
            inputOutputStreams);
        std::vector<TStreamId> batchPresentSourceStreams;
        for (const auto& streamId : GetKeys(companionRequest->ComputationSpec->SourceStreams)) {
            if (companionRequest->OverrideStreamSpecs->HasStream(streamId)) {
                batchPresentSourceStreams.push_back(streamId);
            }
        }
        AddStreamsToRequest(
            request,
            companionRequest->OverrideStreamSpecs,
            batchPresentSourceStreams);
        YT_TLOG_DEBUG("Streams added to process batch request")
            .With("Size", request->streams_size());
    }

    if (companionRequest->SendJobInfo) {
        auto jobInfo = request->mutable_job_info();
        AddSpecsToRequest(
            jobInfo,
            companionRequest->ComputationSpec,
            companionRequest->DynamicComputationSpec);

        AddStreamsToRequest(jobInfo, companionRequest->JobStreamSpecs, inputOutputStreams);
        AddCompanionResourcesToJobInfo(
            jobInfo,
            companionRequest->CompanionResources);
        AddPartitionIdToJobInfo(jobInfo, companionRequest->PartitionId);
        YT_TLOG_DEBUG("JobInfo added to process batch request");
    }

    // Messages.
    request->mutable_messages()->Reserve(companionRequest->Messages.size());
    for (auto& msg : companionRequest->Messages) {
        auto addMessagePtr = request->add_messages();
        requestAttachments.EncodeMessage(
            addMessagePtr->mutable_message(),
            *msg,
            messageStreamSpecs,
            useAttachments ? addMessagePtr->mutable_payload_attachment() : nullptr);
        ToProto(addMessagePtr->mutable_key(), msg->Key);
    }
    YT_TLOG_DEBUG("Messages added to process batch request")
        .With("Size", companionRequest->Messages.size());

    // Internal states.
    AddStatesToRequest(request->mutable_internal_states(), companionRequest->InternalStates, &requestAttachments);
    // External states.
    AddStatesToRequest(request->mutable_external_states(), companionRequest->ExternalStates, &requestAttachments);
    // Read-only joined external states.
    AddStatesToRequest(request->mutable_joined_external_states(), companionRequest->JoinedExternalStates, &requestAttachments);
    requestAttachments.Finish();
    // Timers.
    request->mutable_timers()->Reserve(companionRequest->Timers.size());
    for (const auto& timer : companionRequest->Timers) {
        ToProto(request->add_timers(), *timer);
    }
    YT_TLOG_DEBUG("Timers added to process batch request")
        .With("Size", request->timers_size());

    // Visits.
    request->mutable_visits()->Reserve(companionRequest->Visits.size());
    for (const auto& visit : companionRequest->Visits) {
        ToProto(request->add_visits(), static_cast<const TVisit&>(*visit));
    }
    YT_TLOG_DEBUG("Visits added to process batch request")
        .With("Size", request->visits_size());

    // Watermarks.
    request->mutable_watermarks()->Reserve(companionRequest->Watermarks.size());
    for (const auto& watermark : companionRequest->Watermarks) {
        auto addWatermarkPtr = request->add_watermarks();
        addWatermarkPtr->set_stream_id(ToProto<TProtobufString>(watermark.StreamId));
        addWatermarkPtr->set_watermark(watermark.EventWatermark.Underlying());
        addWatermarkPtr->set_system_watermark(watermark.SystemWatermark.Underlying());
    }

    if (companionRequest->WatermarkState) {
        const auto& groups = companionRequest->WatermarkState->AlignmentGroups;
        request->mutable_alignment_group_watermarks()->Reserve(groups.size());
        for (const auto& [group, watermarks] : groups) {
            auto* protoWatermark = request->add_alignment_group_watermarks();
            protoWatermark->set_group_name(ToProto<TProtobufString>(group));
            protoWatermark->set_event_watermark(watermarks->EventWatermark.Underlying());
            protoWatermark->set_system_watermark(watermarks->SystemWatermark.Underlying());
        }
    }
    YT_TLOG_DEBUG("Watermarks added to process batch request")
        .With("Size", request->watermarks_size());

    // Epoch state.
    if (companionRequest->CurrentTimestamp) {
        request->set_current_timestamp(companionRequest->CurrentTimestamp->Underlying());
    }
    if (companionRequest->EpochUniqueSeqNo) {
        request->set_epoch_unique_seq_no(companionRequest->EpochUniqueSeqNo->Underlying());
    }

    if (useAttachments) {
        ValidateCompanionBatchRpcSize(
            request->ByteSizeLong(),
            request->Attachments(),
            MaxBatchRequestSize_.load());
    }

    bool invoked = false;
    auto processBatch = BIND([&, this_ = MakeStrong(this)] () -> TCompanionProxy::TErrorOrRspProcessBatchPtr {
        if (withCallbacks) {
            auto deadline = TInstant::Now() + batchTimeout;
            TCompanionThrottlerAttempt attempt;
            try {
                attempt = companionRequest->OpenThrottlerAttempt(deadline);
            } catch (const TErrorException& ex) {
                // A restarting companion has no active session until the next spawn.
                if (ex.Error().FindMatching(NRpc::EErrorCode::Unavailable)) {
                    return ex.Error();
                }
                throw;
            }
            auto closeAttempt = Finally([&] {
                attempt.Close();
            });
            if (invoked) {
                request = CreateCallbackBatchRetry(CompanionProxy_, *request);
            }
            invoked = true;
            request->SetTimeout(deadline - TInstant::Now());
            return InvokeBatchWithCallbacks(request, attempt);
        }
        request->SetTimeout(batchTimeout);
        return NConcurrency::WaitFor(request->Invoke());
    });
    auto response = ExecuteWithRetry(processBatch, "DoProcess");

    ValidateRequestResponseIds(request->request_id(), response->request_id());
    // Metrics.
    ReportMetrics(response, reporter);

    auto responseStatus = static_cast<ECompanionResponseStatus>(response->status());
    YT_TLOG_DEBUG("Received process batch response from companion")
        .With("Status", responseStatus);

    auto companionResponse = New<TCompanionResponse>();
    // Status.
    companionResponse->Status = responseStatus;

    // Early return.
    if (responseStatus != ECompanionResponseStatus::Ok) {
        return companionResponse;
    }

    const auto* responseAttachments = useAttachments ? &response->Attachments() : nullptr;
    if (responseAttachments) {
        ValidateCompanionBatchRpcSize(
            NRpc::GetMessageBodySize(response->GetResponseMessage()),
            *responseAttachments,
            MaxBatchRpcSize_);
    }

    // Message Groups.
    companionResponse->Groups.reserve(response->data().output_size());
    for (const auto& protoGroup : response->data().output()) {
        TCompanionResponseGroup group;
        group.Messages.reserve(protoGroup.messages().size());
        group.MessageIdSuffixes.reserve(protoGroup.messages().size());
        group.ParentIds.reserve(protoGroup.parent_ids().size());
        group.Timers.reserve(protoGroup.timers().size());
        // Messages.
        const int attachmentCount = protoGroup.message_payload_attachments_size();
        const bool referencesMatch = responseAttachments
            ? attachmentCount == protoGroup.messages_size()
            : attachmentCount == 0;

        THROW_ERROR_EXCEPTION_UNLESS(referencesMatch, NRpc::EErrorCode::ProtocolError, "Companion ProcessBatch output payload references do not match the messages")
            .With("message_count", protoGroup.messages_size())
            .With("reference_count", attachmentCount);

        for (int index = 0; index < protoGroup.messages_size(); ++index) {
            if (responseAttachments) {
                group.Messages.push_back(DecodeBatchMessage(
                    protoGroup.messages(index),
                    messageStreamSpecs,
                    *responseAttachments,
                    &protoGroup.message_payload_attachments(index)));
            } else {
                group.Messages.push_back(FromProto<TMessage>(protoGroup.messages(index), messageStreamSpecs));
            }
        }
        // Distribute flags. Empty means "distribute all".
        if (protoGroup.distribute_size() > 0) {
            group.Distribute.reserve(protoGroup.distribute_size());
            for (auto distribute : protoGroup.distribute()) {
                group.Distribute.push_back(distribute);
            }
        } else {
            group.Distribute.assign(group.Messages.size(), true);
        }
        if (protoGroup.message_id_suffixes_size() == std::ssize(group.Messages)) {
            for (const auto& suffix : protoGroup.message_id_suffixes()) {
                group.MessageIdSuffixes.push_back(NCompanion::FromProto(suffix));
            }
        } else if (protoGroup.message_id_suffixes_size() == 0) {
            for (size_t index = 0; index < group.Messages.size(); ++index) {
                group.MessageIdSuffixes.push_back(TOutputMessageIdSuffix::FromSequenceNumber());
            }
        } else {
            THROW_ERROR_EXCEPTION("Message ID suffixes count must match output messages count");
        }
        // ParentIds.
        for (auto& parentId : protoGroup.parent_ids()) {
            group.ParentIds.push_back(FromProto<TMessageId>(parentId));
        }
        // New Timers.
        for (const auto& protoTimer : protoGroup.timers()) {
            group.Timers.push_back({
                .TriggerTimestamp = FromProto<TSystemTimestamp>(protoTimer.trigger_timestamp()),
                .EventTimestamp = FromProto<TSystemTimestamp>(protoTimer.event_timestamp()),
                .StreamId = FromProto<TStreamId>(protoTimer.stream_id()),
            });
        }
        YT_TLOG_DEBUG("Received group")
            .With("MessageSize", group.Messages.size())
            .With("ParentIdsSize", group.ParentIds.size())
            .With("TimersSize", group.Timers.size());
        companionResponse->Groups.push_back(std::move(group));
    }

    // Internal states.
    ExtractStatesFromRequest(companionResponse->InternalStates, response->data().internal_states(), responseAttachments);
    YT_TLOG_DEBUG("Received internal states")
        .With("Size", companionResponse->InternalStates.size());
    // External states.
    ExtractStatesFromRequest(companionResponse->ExternalStates, response->data().external_states(), responseAttachments);
    YT_TLOG_DEBUG("Received external states")
        .With("Size", companionResponse->ExternalStates.size());

    return companionResponse;
}

////////////////////////////////////////////////////////////////////////////////

TCompanionInfoPtr TCompanionClient::GetCompanionInfo()
{
    auto request = CompanionProxy_.CompanionInfo();
    request->SetTimeout(Timeout_);
    auto response = ExecuteWithRetry(BIND([request, this_ = MakeStrong(this)] {
        return NConcurrency::WaitFor(request->Invoke());
    }),
        "GetCompanionInfo");
    auto responseStatus = static_cast<ECompanionResponseStatus>(response->status());

    auto ysonPayload = NYson::TYsonString(FromProto<TProtobufString>(response->payload()));
    YT_TLOG_DEBUG("Received companion info response from companion")
        .With("Status", responseStatus)
        .With("YsonPayload", ysonPayload);
    auto result = NYT::NYTree::ConvertTo<TCompanionInfoPtr>(ysonPayload);
    MaxBatchRequestSize_.store(std::min(MaxBatchRpcSize_, result->MaxBatchRequestSize));
    return result;
}

////////////////////////////////////////////////////////////////////////////////

TCompanionPutJobResponsePtr TCompanionClient::PutJob(
    const TCompanionPutJobRequestPtr& companionRequest,
    const IExternalPerformanceMetricsReporterPtr& reporter)
{
    auto request = CompanionProxy_.PutJob();
    request->SetTimeout(Timeout_);
    SetupBasicRequestFields(
        request,
        companionRequest->ComputationId,
        companionRequest->JobId);
    auto jobInfo = request->mutable_job_info();
    AddSpecsToRequest(jobInfo,
        companionRequest->ComputationSpec,
        companionRequest->DynamicComputationSpec);
    // Important: source streams are not serialized here.
    AddStreamsToRequest(
        jobInfo,
        companionRequest->JobStreamSpecs,
        Concatenate(
            companionRequest->ComputationSpec->InputStreamIds,
            companionRequest->ComputationSpec->OutputStreamIds));
    AddCompanionResourcesToJobInfo(
        jobInfo,
        companionRequest->CompanionResources);
    AddPartitionIdToJobInfo(jobInfo, companionRequest->PartitionId);
    auto response = ExecuteWithRetry(BIND([request, this_ = MakeStrong(this)] {
        return NConcurrency::WaitFor(request->Invoke());
    }),
        "PutJob");
    auto responseStatus = static_cast<ECompanionResponseStatus>(response->status());
    YT_TLOG_DEBUG("Received put job response from companion")
        .With("Status", responseStatus);
    auto putJobResponse = New<TCompanionPutJobResponse>();
    putJobResponse->Status = responseStatus;
    // Metrics.
    ReportMetrics(response, reporter);
    return putJobResponse;
}

////////////////////////////////////////////////////////////////////////////////

TFuture<void> TCompanionClient::RemoveJob(const TJobId& jobId)
{
    auto request = CompanionProxy_.RemoveJob();
    request->SetTimeout(Timeout_);
    ToProto(request->mutable_request_id(), TGuid::Create());
    ToProto(request->mutable_job_id(), jobId);
    YT_TLOG_DEBUG("Sending remove job request to companion")
        .With("JobId", jobId);
    auto reqReqId = request->request_id();
    // A rejection must not read as an acknowledgement: the caller stops
    // retrying once this future is set.
    return request->Invoke().Apply(BIND([reqReqId, jobId] (const TCompanionProxy::TRspRemoveJobPtr& response) {
        ValidateRequestResponseIds(reqReqId, response->request_id());
        auto responseStatus = static_cast<ECompanionResponseStatus>(response->status());
        if (responseStatus != ECompanionResponseStatus::Ok) {
            THROW_ERROR_EXCEPTION("Companion failed to remove job")
                .With("job_id", jobId)
                .With("status", responseStatus);
        }
    }));
}

////////////////////////////////////////////////////////////////////////////////

TFuture<TCompanionJobList> TCompanionClient::ListJobs()
{
    auto request = CompanionProxy_.ListJobs();
    request->SetTimeout(Timeout_);
    ToProto(request->mutable_request_id(), TGuid::Create());
    auto reqReqId = request->request_id();
    return request->Invoke().Apply(BIND([reqReqId] (const TCompanionProxy::TRspListJobsPtr& response) {
        ValidateRequestResponseIds(reqReqId, response->request_id());
        auto responseStatus = static_cast<ECompanionResponseStatus>(response->status());
        if (responseStatus != ECompanionResponseStatus::Ok) {
            THROW_ERROR_EXCEPTION("Companion failed to list jobs")
                .With("status", responseStatus);
        }
        return TCompanionJobList{
            .JobIds = FromProto<std::vector<TJobId>>(response->job_ids()),
            .ProcessId = response->process_id(),
        };
    }));
}

////////////////////////////////////////////////////////////////////////////////

TFuture<TCompanionResourceExecuteResponsePtr> TCompanionClient::ResourceExecute(
    const TResourceId& resourceId,
    ECompanionResourceCommand command,
    const NYson::TYsonString& argument)
{
    auto request = CompanionProxy_.ResourceExecute();
    request->SetTimeout(Timeout_);
    ToProto(request->mutable_request_id(), TGuid::Create());
    request->set_resource_id(ToProto<TProtobufString>(resourceId));
    request->set_command(static_cast<NProto::NCompanion::EResourceCommand>(command));
    if (argument) {
        request->set_argument(ToProto(argument));
    }
    auto requestId = request->request_id();
    auto response = ExecuteWithRetry(BIND([request, this_ = MakeStrong(this)] {
        return NConcurrency::WaitFor(request->Invoke());
    }),
        "ResourceExecute");

    try {
        ValidateRequestResponseIds(requestId, response->request_id());
    } catch (const TErrorException& ex) {
        return MakeFuture<TCompanionResourceExecuteResponsePtr>(ex.Error());
    }

    auto executeResponse = ParseResourceExecuteResponse(*response);
    YT_TLOG_DEBUG("Received resource execute response from companion")
        .With("ResourceId", resourceId)
        .With("Command", command)
        .With("Status", executeResponse->Status);

    return MakeFuture(std::move(executeResponse));
}

////////////////////////////////////////////////////////////////////////////////

TFuture<TCompanionOrderedSourceExecuteResponsePtr> TCompanionClient::OrderedSourceExecute(
    const TCompanionOrderedSourceExecuteRequestPtr& sourceRequest)
{
    using NProto::NCompanion::TRspOrderedSourceExecute;
    using TRequest = TCompanionOrderedSourceExecuteRequest;

    auto request = CompanionProxy_.OrderedSourceExecute();
    request->SetTimeout(Timeout_);
    ToProto(request->mutable_request_id(), TGuid::Create());
    request->set_connector_class(sourceRequest->ConnectorClass);
    request->set_parameters(sourceRequest->Parameters ? ToProto(sourceRequest->Parameters) : "{}");
    ToProto(request->mutable_source_identity(), sourceRequest->SourceIdentity);
    auto expectedResult = Visit(
        sourceRequest->Operation,
        [&] (TRequest::TListPartitions) {
            request->mutable_list_partitions();
            return TRspOrderedSourceExecute::kListPartitions;
        },
        [&] (const TOrderedSourcePartitionQuery& query) {
            auto* describe = request->mutable_describe_partition();
            describe->set_partition_index(query.PartitionIndex);
            describe->set_finite(query.Finite);
            if (query.ReadStartToken) {
                describe->set_read_start_token(*query.ReadStartToken);
            }
            return TRspOrderedSourceExecute::kDescribePartition;
        },
        [&] (const TOrderedSourceReadRequest& input) {
            request->SetResponseHeavy(true);
            auto* read = request->mutable_read();
            read->set_partition_index(input.PartitionIndex);
            read->set_from_offset(input.FromOffset);
            if (input.UntilOffsetExclusive) {
                read->set_until_offset_exclusive(*input.UntilOffsetExclusive);
            }
            read->set_max_rows(input.MaxRows);
            read->set_max_bytes(input.MaxBytes);
            return TRspOrderedSourceExecute::kRead;
        },
        [&] (const TRequest::TAdvanceConsumer& input) {
            auto* advance = request->mutable_advance_consumer();
            advance->set_partition_index(input.PartitionIndex);
            advance->set_target_offset(input.TargetOffset);
            return TRspOrderedSourceExecute::kAdvanceConsumer;
        });

    auto requestId = request->request_id();
    auto maxRows = request->read().max_rows();
    return request->Invoke()
        .AsUnique()
        .Apply(BIND([requestId, expectedResult, maxRows] (TCompanionProxy::TRspOrderedSourceExecutePtr&& response) {
            THROW_ERROR_EXCEPTION_IF(response->ByteSizeLong() > NProto::NCompanion::TReqOrderedSourceExecute::MAX_BYTES, "Companion source reply exceeds the wire size limit");
            THROW_ERROR_EXCEPTION_UNLESS(response->IsInitialized(), "Companion source reply is missing required fields");
            ValidateRequestResponseIds(requestId, response->request_id());
            THROW_ERROR_EXCEPTION_UNLESS(response->has_error() || response->result_case() == expectedResult, "Companion source reply does not match the requested operation");
            return ParseOrderedSourceExecuteResponse(response.Get(), maxRows);
        }));
}

////////////////////////////////////////////////////////////////////////////////

template <typename TResponse>
TResponse TCompanionClient::ExecuteWithRetry(
    const TCallback<TErrorOr<TResponse>()>& callback,
    const std::string& operationName)
{
    auto backoffStrategy = TBackoffStrategy(BackoffOptions_);
    auto errorState = StatusProfiler_->ErrorState(Format("/operations/%v", operationName));
    while (true) {
        auto resultOrError = callback();
        if (resultOrError.IsOK()) {
            return std::move(resultOrError).Value();
        }
        errorState->SetError(resultOrError);
        if (resultOrError.FindMatching(EErrorCode::CompanionBatchTooLarge) || !backoffStrategy.Next()) {
            resultOrError.ThrowOnError();
        }
        ProfileRetry(operationName);
        auto backoff = backoffStrategy.GetBackoff();
        YT_TLOG_WARNING("Operation failed, retrying")
            .With("Operation", operationName)
            .With("Attempt", backoffStrategy.GetInvocationIndex())
            .With("SleepDuration", backoff)
            .With(resultOrError);
        NConcurrency::TDelayedExecutor::WaitForDuration(backoff);
    }
}

void TCompanionClient::ProfileRetry(const std::string& operationName)
{
    auto guard = Guard(RetryCountersLock_);
    auto it = RetryCounters_.find(operationName);
    if (it == RetryCounters_.end()) {
        it = RetryCounters_.emplace(
            operationName,
            Profiler_
                .WithTag("operation", operationName)
                .Counter("/retry_count"))
            .first;
    }
    it->second.Increment();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
