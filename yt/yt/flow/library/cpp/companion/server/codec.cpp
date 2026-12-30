#include "codec.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>

#include <yt/yt/flow/library/cpp/companion/client/state_codec.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <google/protobuf/wire_format_lite.h>

#include <algorithm>
#include <memory>

namespace NYT::NFlow::NCompanionServer {

using NProto::NCompanion::TConnectorSourceRecord;
using NProto::NCompanion::TRspOrderedSourceExecute;

using google::protobuf::internal::WireFormatLite;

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
    NCompanion::TBatchAttachmentBuilder* attachments)
{
    for (const auto& state : states) {
        NCompanion::SerializeStateHolder(
            mutableStates->Add(),
            attachments,
            state,
            NCompanion::EStateDirection::Response);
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
    NCompanion::TBatchAttachmentBuilder builder(attachments);
    for (const auto& group : groups) {
        THROW_ERROR_EXCEPTION_IF(group.ParentIds.empty(),
            "Output group without parent ids");
        YT_VERIFY(group.Distribute.size() == group.Messages.size());
        YT_VERIFY(group.MessageIdSuffixes.empty() || group.MessageIdSuffixes.size() == group.Messages.size());

        auto* protoGroup = data->add_output();
        for (int index = 0; index < std::ssize(group.Messages); ++index) {
            const auto& message = group.Messages[index];
            auto* protoMessage = protoGroup->add_messages();
            auto* slice = attachments ? protoGroup->add_message_payload_attachments() : nullptr;
            if (index < std::ssize(group.EncodedPayloads) && group.EncodedPayloads[index]) {
                ToProto(protoMessage, message, messageStreamSpecs);
                if (slice) {
                    builder.Add(slice, *group.EncodedPayloads[index]);
                } else {
                    protoMessage->set_payload(*group.EncodedPayloads[index]);
                }
            } else {
                builder.EncodeMessage(protoMessage, message, messageStreamSpecs, slice);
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

    SerializeStates(data->mutable_internal_states(), internalStates, &builder);
    SerializeStates(data->mutable_external_states(), externalStates, &builder);
    builder.Finish();
}

////////////////////////////////////////////////////////////////////////////////

void SerializeOrderedSourceRead(
    TRspOrderedSourceExecute* response,
    const TOrderedSourceReadRequest& request,
    const TOrderedSourceReadBatch& batch,
    size_t wireLimit)
{
    THROW_ERROR_EXCEPTION_IF(std::ssize(batch.Records) > request.MaxRows, "Ordered source returned too many records");

    // Select the read result even when the partition has no new records.
    auto* result = response->mutable_read();
    if (batch.Records.empty()) {
        return;
    }

    if (batch.Schema) {
        result->set_schema(ToProto<TProtobufString>(NYson::ConvertToYsonString(batch.Schema)));
    }

    // The size of the enclosing read's length prefix can change as we add records.
    auto readSize = result->ByteSizeLong();
    const auto overhead = response->ByteSizeLong() - WireFormatLite::LengthDelimitedSize(readSize);
    const auto recordTagSize = WireFormatLite::TagSize(TRspOrderedSourceExecute::TRead::kRecordsFieldNumber, WireFormatLite::TYPE_MESSAGE);
    auto readSizeWithRecord = [&] (size_t recordSize) {
        return readSize + recordTagSize + WireFormatLite::LengthDelimitedSize(recordSize);
    };

    TProtobufString buffer;
    auto trySerializePayload = [&] (const TCompactUnversionedOwningRow& row, TConnectorSourceRecord* encoded) {
        auto* payload = encoded->mutable_payload();
        if (!row) {
            return true;
        }

        const auto upperBound = GetWireByteSize(row);
        if (readSize + upperBound > wireLimit) {
            // Each value takes at least one byte in addition to its raw string data.
            // Reject obvious overflows before allocating a buffer for the row.
            size_t minSize = row.GetCount();
            for (const auto& value : row) {
                if (NTableClient::IsStringLikeType(value.Type)) {
                    minSize += value.Length;
                }
            }
            auto size = readSizeWithRecord(encoded->ByteSizeLong() + minSize);
            if (overhead + WireFormatLite::LengthDelimitedSize(size) > wireLimit) {
                return false;
            }
        }

        buffer.resize(upperBound);
        auto* begin = std::to_address(buffer.begin());
        auto size = static_cast<size_t>(SerializeToBuffer(begin, row) - begin);
        // Reuse the scratch space for compact rows and transfer large payloads without copying.
        if (buffer.capacity() > 2 * size) {
            payload->assign(begin, size);
        } else {
            buffer.resize(size);
            payload->swap(buffer);
        }
        return true;
    };

    i64 payloadBytes = 0;
    for (const auto& record : batch.Records) {
        TConnectorSourceRecord encoded;
        encoded.set_offset(record.Offset);
        encoded.set_write_timestamp(record.WriteTimestamp.Underlying());
        encoded.set_event_timestamp(record.EventTimestamp.Underlying());
        if (record.WriteTimeMilliseconds) {
            encoded.set_write_time_milliseconds(*record.WriteTimeMilliseconds);
        }
        if (record.EventWatermark) {
            encoded.set_event_watermark(record.EventWatermark->Underlying());
        }
        if (!record.Payload) {
            encoded.set_heartbeat(true);
        }

        bool serialized = !record.Payload || trySerializePayload(record.Payload->Underlying(), &encoded);
        auto nextReadSize = readSizeWithRecord(encoded.ByteSizeLong());
        if (!serialized || overhead + WireFormatLite::LengthDelimitedSize(nextReadSize) > wireLimit) {
            THROW_ERROR_EXCEPTION_IF(result->records().empty(), "First ordered source record exceeds the wire size limit");

            break;
        }
        readSize = nextReadSize;

        bool outsideRange = record.Offset < request.FromOffset ||
            (request.UntilOffsetExclusive && record.Offset >= *request.UntilOffsetExclusive);

        THROW_ERROR_EXCEPTION_IF(outsideRange, "Ordered source returned a record outside the requested range")
            .With("offset", record.Offset);

        if (!result->records().empty()) {
            auto previousOffset = result->records(result->records_size() - 1).offset();

            THROW_ERROR_EXCEPTION_IF(record.Offset - previousOffset != 1, "Ordered source returned noncontiguous records")
                .With("offset", record.Offset)
                .With("previous_offset", previousOffset);
        }

        payloadBytes += encoded.payload().size();
        *result->add_records() = std::move(encoded);
        // Include the row that crosses the soft payload budget.
        if (payloadBytes > request.MaxBytes) {
            break;
        }
    }
}

void LimitConnectorResponseSize(TRspOrderedSourceExecute* response, size_t limit)
{
    if (response->ByteSizeLong() <= limit) {
        return;
    }

    // Keep the request ID, but never echo an unbounded diagnostic back to the caller.
    response->clear_result();
    auto* error = response->mutable_error();
    error->set_code(ToProto(NYT::EErrorCode::Generic));
    error->set_message("Ordered source reply exceeds the wire size limit");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
