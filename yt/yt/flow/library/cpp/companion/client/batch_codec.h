#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/message.h>

#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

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
