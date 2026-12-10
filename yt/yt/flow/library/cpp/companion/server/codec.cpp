#include "codec.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>

#include <yt/yt/flow/library/cpp/companion/client/state_codec.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <algorithm>

namespace NYT::NFlow::NCompanionServer {

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

template <typename TStatePayload, typename TProtoStates>
THashMap<TStateName, NCompanion::TStateHolder<TStatePayload>> ParseStates(
    const TProtoStates& protoStates,
    const std::vector<TSharedRef>& attachments)
{
    THashMap<TStateName, NCompanion::TStateHolder<TStatePayload>> states;
    for (const auto& protoState : protoStates) {
        auto holder = NCompanion::ParseStateHolder<TStatePayload>(
            protoState,
            NCompanion::EStateDirection::Request,
            &attachments);
        auto stateName = holder.StateName;
        auto [it, inserted] = states.emplace(std::move(stateName), std::move(holder));
        // Malformed wire input must fail the request, not abort the process.
        THROW_ERROR_EXCEPTION_UNLESS(inserted,
            "Duplicate state %Qv in the request",
            it->first);
    }
    return states;
}

template <typename TStatePayload, typename TMutableProtoStates>
void SerializeStates(
    TMutableProtoStates* mutableStates,
    const std::vector<NCompanion::TStateHolder<TStatePayload>>& states,
    std::vector<TSharedRef>* attachments)
{
    for (const auto& state : states) {
        NCompanion::SerializeStateHolder(
            mutableStates->Add(),
            state,
            NCompanion::EStateDirection::Response,
            attachments);
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TBatchInput ParseProcessBatchRequest(
    const NProto::NCompanion::TReqProcessBatch& request,
    const TStreamSpecsPtr& messageStreamSpecs,
    const NTableClient::TTableSchemaPtr& keySchema)
{
    return ParseProcessBatchRequest(request, messageStreamSpecs, keySchema, {});
}

TBatchInput ParseProcessBatchRequest(
    const NProto::NCompanion::TReqProcessBatch& request,
    const TStreamSpecsPtr& messageStreamSpecs,
    const NTableClient::TTableSchemaPtr& keySchema,
    const std::vector<TSharedRef>& attachments)
{
    TBatchInput input;

    input.Messages.reserve(request.messages_size());
    for (const auto& protoExtendedMessage : request.messages()) {
        auto message = NCompanion::DecodeBatchMessage(
            protoExtendedMessage.message(),
            messageStreamSpecs,
            attachments,
            protoExtendedMessage.has_payload_attachment() ? &protoExtendedMessage.payload_attachment() : nullptr);
        input.Messages.push_back(New<TInputMessage>(
            std::move(message),
            FromProto<TKey>(protoExtendedMessage.key())));
    }

    input.Timers.reserve(request.timers_size());
    for (const auto& protoTimer : request.timers()) {
        TTimer timer;
        FromProto(&timer, protoTimer);
        if (!timer.KeySchema) {
            timer.KeySchema = keySchema;
        }
        input.Timers.push_back(New<TInputTimer>(std::move(timer)));
    }

    input.Visits.reserve(request.visits_size());
    for (const auto& protoVisit : request.visits()) {
        TVisit visit;
        FromProto(&visit, protoVisit);
        // The wire TVisit carries no alignment timestamp, so FromProto always
        // leaves it zero; the system timestamp is a stand-in, not a fallback —
        // in-process code sees the worker's real alignment timestamp instead.
        if (visit.AlignmentTimestamp == TSystemTimestamp(0)) {
            visit.AlignmentTimestamp = visit.SystemTimestamp;
        }
        input.Visits.push_back(New<TInputVisit>(std::move(visit)));
    }

    input.InternalStates = ParseStates<std::string>(request.internal_states(), attachments);
    input.ExternalStates = ParseStates<TPayload>(request.external_states(), attachments);
    input.JoinedExternalStates = ParseStates<TPayload>(request.joined_external_states(), attachments);

    for (const auto& protoWatermark : request.watermarks()) {
        input.Watermarks[TStreamId(protoWatermark.stream_id())] = TStreamWatermarks{
            .EventWatermark = TSystemTimestamp(protoWatermark.watermark()),
            .SystemWatermark = TSystemTimestamp(protoWatermark.system_watermark()),
        };
    }

    for (const auto& protoWatermark : request.alignment_group_watermarks()) {
        auto watermarks = New<TWatermarks>();
        watermarks->EventWatermark = TSystemTimestamp(protoWatermark.event_watermark());
        watermarks->SystemWatermark = TSystemTimestamp(protoWatermark.system_watermark());
        input.AlignmentGroupWatermarks[TWatermarkAlignmentGroup(protoWatermark.group_name())] = std::move(watermarks);
    }

    if (request.has_current_timestamp()) {
        input.CurrentTimestamp = TSystemTimestamp(request.current_timestamp());
    }
    if (request.has_epoch_unique_seq_no()) {
        input.EpochUniqueSeqNo = TUniqueSeqNo(request.epoch_unique_seq_no());
    }

    return input;
}

////////////////////////////////////////////////////////////////////////////////

void SerializeProcessBatchResponse(
    NProto::NCompanion::TResponseData* data,
    const std::vector<TOutputGroup>& groups,
    const std::vector<NCompanion::TStateHolder<std::string>>& internalStates,
    const std::vector<NCompanion::TStateHolder<TPayload>>& externalStates,
    const TStreamSpecsPtr& messageStreamSpecs)
{
    SerializeProcessBatchResponse(data, groups, internalStates, externalStates, messageStreamSpecs, nullptr);
}

void SerializeProcessBatchResponse(
    NProto::NCompanion::TResponseData* data,
    const std::vector<TOutputGroup>& groups,
    const std::vector<NCompanion::TStateHolder<std::string>>& internalStates,
    const std::vector<NCompanion::TStateHolder<TPayload>>& externalStates,
    const TStreamSpecsPtr& messageStreamSpecs,
    std::vector<TSharedRef>* attachments)
{
    for (const auto& group : groups) {
        THROW_ERROR_EXCEPTION_IF(group.ParentIds.empty(),
            "Output group without parent ids");
        YT_VERIFY(group.Distribute.size() == group.Messages.size());
        YT_VERIFY(group.MessageIdSuffixes.empty() || group.MessageIdSuffixes.size() == group.Messages.size());

        auto* protoGroup = data->add_output();
        for (const auto& message : group.Messages) {
            auto* protoMessage = protoGroup->add_messages();
            ToProto(protoMessage, message, messageStreamSpecs);
            if (attachments) {
                NCompanion::MoveMessagePayloadToAttachment(
                    protoMessage,
                    attachments,
                    protoGroup->add_message_payload_attachments());
            }
        }
        // Empty distribute list means "distribute all".
        if (std::find(group.Distribute.begin(), group.Distribute.end(), false) !=
            group.Distribute.end())
        {
            for (auto distribute : group.Distribute) {
                protoGroup->add_distribute(distribute);
            }
        }
        if (std::any_of(
            group.MessageIdSuffixes.begin(),
            group.MessageIdSuffixes.end(),
            [] (const auto& suffix) {
                return suffix.GetMode() != TOutputMessageIdSuffix::EMode::SequenceNumber;
            }))
        {
            for (const auto& suffix : group.MessageIdSuffixes) {
                NCompanion::ToProto(protoGroup->add_message_id_suffixes(), suffix);
            }
        }
        for (const auto& timer : group.Timers) {
            auto* protoTimer = protoGroup->add_timers();
            protoTimer->set_trigger_timestamp(timer.TriggerTimestamp.Underlying());
            if (timer.EventTimestamp) {
                protoTimer->set_event_timestamp(timer.EventTimestamp->Underlying());
            }
            if (timer.StreamId) {
                protoTimer->set_stream_id(ToProto<TProtobufString>(*timer.StreamId));
            }
        }
        for (const auto& parentId : group.ParentIds) {
            protoGroup->add_parent_ids(ToProto<TProtobufString>(parentId));
        }
    }

    SerializeStates(data->mutable_internal_states(), internalStates, attachments);
    SerializeStates(data->mutable_external_states(), externalStates, attachments);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
