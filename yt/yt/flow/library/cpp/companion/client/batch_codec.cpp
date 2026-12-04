#include "batch_codec.h"

#include <yt/yt/core/bus/public.h>

#include <yt/yt/core/rpc/public.h>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

static_assert(MaxCompanionBatchRpcSize <= NBus::MaxMessagePartSize);

void ValidateCompanionBatchRpcSize(size_t bodySize, TRange<TSharedRef> attachments, size_t limit)
{
    size_t totalSize = bodySize;
    for (const auto& attachment : attachments) {
        totalSize += attachment.Size();
    }

    THROW_ERROR_EXCEPTION_IF(totalSize > limit, EErrorCode::CompanionBatchTooLarge, "Companion ProcessBatch RPC exceeds its size limit (%v > %v bytes)", totalSize, limit)
        .With("size", totalSize)
        .With("limit", limit);
}

void AddBatchAttachment(
    std::vector<TSharedRef>* attachments,
    NProto::NCompanion::TAttachmentSlice* slice,
    TSharedRef payload)
{
    THROW_ERROR_EXCEPTION_IF(payload.Size() > MaxCompanionBatchRpcSize, EErrorCode::CompanionBatchTooLarge, "Companion ProcessBatch attachment exceeds the RPC size limit (%v > %v bytes)", payload.Size(), MaxCompanionBatchRpcSize)
        .With("size", payload.Size())
        .With("limit", MaxCompanionBatchRpcSize);

    THROW_ERROR_EXCEPTION_UNLESS(attachments->size() < NBus::MaxMessagePartCount - 2, EErrorCode::CompanionBatchTooLarge, "Companion ProcessBatch has too many attachments");

    slice->set_attachment_index(static_cast<ui32>(attachments->size()));
    slice->set_offset(0);
    slice->set_length(static_cast<ui32>(payload.Size()));
    attachments->push_back(payload ? std::move(payload) : TSharedRef::MakeEmpty());
}

TSharedRef GetBatchAttachment(
    TRange<TSharedRef> attachments,
    const NProto::NCompanion::TAttachmentSlice& slice)
{
    THROW_ERROR_EXCEPTION_UNLESS(slice.IsInitialized(), NRpc::EErrorCode::ProtocolError, "Companion ProcessBatch attachment slice is missing required fields");

    const auto index = slice.attachment_index();
    THROW_ERROR_EXCEPTION_UNLESS(index < attachments.Size(), NRpc::EErrorCode::ProtocolError, "Companion ProcessBatch attachment index %v is out of range", index)
        .With("attachment_count", attachments.Size());

    const auto& attachment = attachments[index];
    const size_t offset = slice.offset();
    const size_t length = slice.length();
    const bool validSlice = attachment && offset <= attachment.Size() && length <= attachment.Size() - offset;

    THROW_ERROR_EXCEPTION_UNLESS(validSlice, NRpc::EErrorCode::ProtocolError, "Companion ProcessBatch attachment slice is out of range")
        .With("attachment_index", index)
        .With("attachment_size", attachment.Size())
        .With("offset", offset)
        .With("length", length);

    return length == 0 ? TSharedRef::MakeEmpty() : attachment.Slice(offset, offset + length);
}

void MoveMessagePayloadToAttachment(
    NProto::TMessage* message,
    std::vector<TSharedRef>* attachments,
    NProto::NCompanion::TAttachmentSlice* slice)
{
    AddBatchAttachment(attachments, slice, TSharedRef::FromString(std::move(*message->mutable_payload())));
    message->mutable_payload()->clear();
}

TMessage DecodeBatchMessage(
    const NProto::TMessage& message,
    const TStreamSpecsPtr& streamSpecs,
    TRange<TSharedRef> attachments,
    const NProto::NCompanion::TAttachmentSlice* slice)
{
    if (!slice) {
        return NYT::FromProto<TMessage>(message, streamSpecs);
    }

    THROW_ERROR_EXCEPTION_UNLESS(message.payload().empty(), NRpc::EErrorCode::ProtocolError, "Companion ProcessBatch message contains both inline and attached payloads");

    auto payload = GetBatchAttachment(attachments, *slice);
    TMessage result;
    FromProto(&result, message, streamSpecs, TProtobufString(payload.Begin(), payload.Size()));
    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
