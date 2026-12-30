#pragma once

#include "public.h"

#include "ordered_source.h"

#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/timer.h>
#include <yt/yt/flow/library/cpp/common/visit.h>

#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>

#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

//! Epoch watermarks of one stream.
struct TStreamWatermarks
{
    TSystemTimestamp EventWatermark;
    TSystemTimestamp SystemWatermark;
};

//! Decoded ProcessBatch request: the whole epoch input of one job.
struct TBatchInput
{
    std::vector<TInputMessageConstPtr> Messages;
    std::vector<TInputTimerConstPtr> Timers;
    std::vector<TInputVisitConstPtr> Visits;
    THashMap<TStateName, NCompanion::TStateHolder<std::string>> InternalStates;
    THashMap<TStateName, NCompanion::TStateHolder<TPayload>> ExternalStates;
    THashMap<TStateName, NCompanion::TStateHolder<TPayload>> JoinedExternalStates;
    THashMap<TStreamId, TStreamWatermarks> Watermarks;
    THashMap<TWatermarkAlignmentGroup, TWatermarksPtr> AlignmentGroupWatermarks;
    //! Epoch state; null when the worker sent none.
    std::optional<TSystemTimestamp> CurrentTimestamp;
    std::optional<TUniqueSeqNo> EpochUniqueSeqNo;
};

//! |messageStreamSpecs| must be the specs message payloads were serialized against:
//! the request-level stream override when present, the job streams otherwise.
//! |keySchema| is the job's group-by schema; keys do not carry a schema on the wire.
TBatchInput ParseProcessBatchRequest(
    const NProto::NCompanion::TReqProcessBatch& request,
    const TStreamSpecsPtr& messageStreamSpecs,
    const NTableClient::TTableSchemaPtr& keySchema);

TBatchInput ParseProcessBatchRequest(
    const NProto::NCompanion::TReqProcessBatch& request,
    const TStreamSpecsPtr& messageStreamSpecs,
    const NTableClient::TTableSchemaPtr& keySchema,
    const std::vector<TSharedRef>& attachments);

////////////////////////////////////////////////////////////////////////////////

//! One output group: messages/timers attributed to the given parent entities.
struct TOutputGroup
{
    std::vector<TMessage> Messages;
    //! Aligned with |Messages|.
    std::vector<bool> Distribute;
    //! Aligned with |Messages|. Empty means sequence numbers.
    std::vector<TOutputMessageIdSuffix> MessageIdSuffixes;
    std::vector<NCompanion::TNewTimer> Timers;
    std::vector<TMessageId> ParentIds;
    //! Present only at positions where a custom SDK stream supplied the wire payload.
    std::vector<std::optional<std::string>> EncodedPayloads;
};

void SerializeProcessBatchResponse(
    NProto::NCompanion::TResponseData* data,
    const std::vector<TOutputGroup>& groups,
    const std::vector<NCompanion::TStateHolder<std::string>>& internalStates,
    const std::vector<NCompanion::TStateHolder<TPayload>>& externalStates,
    const TStreamSpecsPtr& messageStreamSpecs);

void SerializeProcessBatchResponse(
    NProto::NCompanion::TResponseData* data,
    const std::vector<TOutputGroup>& groups,
    const std::vector<NCompanion::TStateHolder<std::string>>& internalStates,
    const std::vector<NCompanion::TStateHolder<TPayload>>& externalStates,
    const TStreamSpecsPtr& messageStreamSpecs,
    std::vector<TSharedRef>* attachments);

////////////////////////////////////////////////////////////////////////////////

//! Includes the record that crosses the soft payload limit if the reply still fits |wireLimit|.
void SerializeOrderedSourceRead(
    NProto::NCompanion::TRspOrderedSourceExecute* response,
    const TOrderedSourceReadRequest& request,
    const TOrderedSourceReadBatch& batch,
    size_t wireLimit = NProto::NCompanion::TReqOrderedSourceExecute::MAX_BYTES);

//! Replaces an oversized reply, including a connector error, with a bounded error.
void LimitConnectorResponseSize(NProto::NCompanion::TRspOrderedSourceExecute* response, size_t limit);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
