#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/message.h>

#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

#include <library/cpp/yt/memory/blob.h>
#include <library/cpp/yt/memory/ref.h>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

void ValidateCompanionBatchRpcSize(
    size_t bodySize,
    TRange<TSharedRef> attachments,
    size_t limit = MaxCompanionBatchRpcSize);

void AddBatchAttachment(
    std::vector<TSharedRef>* attachments,
    NProto::NCompanion::TAttachmentSlice* slice,
    TSharedRef payload);

//! Shares bounded attachments across the messages and state holders of one RPC.
//! A null attachment vector disables packing. Only call #Add and #AddEncoded
//! when #IsEnabled is true. Call #Finish before validating the RPC size or sending.
class TBatchAttachmentBuilder
{
public:
    explicit TBatchAttachmentBuilder(std::vector<TSharedRef>* attachments);

    bool IsEnabled() const;

    void Add(NProto::NCompanion::TAttachmentSlice* slice, const TSharedRef& payload);
    void Add(NProto::NCompanion::TAttachmentSlice* slice, const std::string& payload);
    void AddEncoded(NProto::NCompanion::TAttachmentSlice* slice, TProtobufString payload);

    //! Pass a null |slice| for inline serialization. A non-null |slice| requires an enabled builder.
    void EncodeMessage(
        NProto::TMessage* protoMessage,
        const TMessage& message,
        const TStreamSpecsPtr& streamSpecs,
        NProto::NCompanion::TAttachmentSlice* slice);

    void Finish();

private:
    std::vector<TSharedRef>* const Attachments_;

    TBlob Block_;
    std::optional<ui32> BlockIndex_;

    bool TryAddSmall(NProto::NCompanion::TAttachmentSlice* slice, TRef payload);
};

TSharedRef GetBatchAttachment(
    TRange<TSharedRef> attachments,
    const NProto::NCompanion::TAttachmentSlice& slice);

void MoveMessagePayloadToAttachment(
    NProto::TMessage* message,
    std::vector<TSharedRef>* attachments,
    NProto::NCompanion::TAttachmentSlice* slice);

TMessage DecodeBatchMessage(
    const NProto::TMessage& message,
    const TStreamSpecsPtr& streamSpecs,
    TRange<TSharedRef> attachments,
    const NProto::NCompanion::TAttachmentSlice* slice);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
