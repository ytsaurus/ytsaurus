#include "message_service.h"

#include "connection_grants.h"
#include "input_buffer.h"
#include "input_manager.h"
#include "parallel_push.h"

#include "private.h"

#include <yt/yt/flow/library/cpp/common/message_batch.h>

#include <yt/yt/flow/library/cpp/common/worker/message_id_batch.h>
#include <yt/yt/flow/library/cpp/common/worker/message_service_proxy.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/build/build.h>

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/iterator/zip.h>

#include <util/generic/adaptor.h>

#include <limits>
#include <ranges>

namespace NYT::NFlow::NWorker {

using namespace NRpc;
using namespace NConcurrency;
using namespace NThreading;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

int GetSourceJobCount(const NProto::TReqPushMessages::TJobData& jobData)
{
    return jobData.source_job_ids_size() / 2;
}

TJobId GetSourceJobId(const NProto::TReqPushMessages::TJobData& jobData, int sourceIndex)
{
    return TJobId(TGuid(jobData.source_job_ids(2 * sourceIndex), jobData.source_job_ids(2 * sourceIndex + 1)));
}

void ValidateSourceMetadata(const NProto::TReqPushMessages::TJobData& jobData, bool hasSourceLayoutVersion)
{
    const int messageCount = jobData.message_count();
    const int sourceCount = GetSourceJobCount(jobData);
    const int runCount = jobData.source_run_indexes_size();
    auto throwInvalid = [&] (TStringBuf reason) {
        THROW_ERROR_EXCEPTION("Invalid source metadata in PushMessages: %v",
            reason)
            .With("job_id", FromProto<TJobId>(jobData.job_id()))
            .With("message_count", messageCount)
            .With("source_job_id_part_count", jobData.source_job_ids_size())
            .With("source_run_count", runCount)
            .With("source_run_length_count", jobData.source_run_lengths_size())
            .With("has_source_layout_version", hasSourceLayoutVersion);
    };

    if (messageCount > 0 && !hasSourceLayoutVersion) {
        throwInvalid("source layout version is missing");
    }

    if (jobData.source_job_ids_size() % 2 != 0 || (sourceCount > 0) != (messageCount > 0) || sourceCount > messageCount) {
        throwInvalid("source job count does not match message count");
    }

    if (jobData.source_run_lengths_size() != runCount || runCount > messageCount) {
        throwInvalid("source run count does not match message count");
    }

    i64 recordCount = 0;
    for (int runIndex = 0; runIndex < runCount; ++runIndex) {
        const int sourceIndex = jobData.source_run_indexes(runIndex);
        const int runLength = jobData.source_run_lengths(runIndex);
        if (sourceIndex < 0 || sourceIndex >= sourceCount || runLength <= 0) {
            throwInvalid("source run is out of range");
        }
        recordCount += runLength;
    }

    if (recordCount != messageCount) {
        throwInvalid("source run lengths do not match message count");
    }
}

//! Returns the total message count and whether the receiver must catch up to the sender's layout
//! before it can tell new source jobs from dead ones.
std::pair<int, bool> ValidateRequest(const NProto::TReqPushMessages& request, const TJobDirectorySnapshot& snapshot)
{
    const bool hasSourceLayoutVersion = request.has_source_layout_version();
    const auto receiverLayoutVersion = snapshot.GetLayoutVersion();
    const bool receiverMayBeBehind = hasSourceLayoutVersion &&
        (!receiverLayoutVersion || receiverLayoutVersion->Underlying() < request.source_layout_version());

    int totalMessageCount = 0;
    bool layoutMismatch = false;
    for (const auto& jobData : request.jobs()) {
        const int messageCount = jobData.message_count();
        const auto maxMessageCount = std::numeric_limits<int>::max() - totalMessageCount;
        const bool validMessageCount = messageCount >= 0 && messageCount <= maxMessageCount;

        THROW_ERROR_EXCEPTION_UNLESS(validMessageCount, "Invalid message count in PushMessages: expected [0, %v], actual %v",
            /*maximum*/ maxMessageCount,
            /*actual*/ messageCount)
            .With("job_id", FromProto<TJobId>(jobData.job_id()))
            .With("message_count", messageCount)
            .With("previous_message_count", totalMessageCount);

        totalMessageCount += messageCount;

        ValidateSourceMetadata(jobData, hasSourceLayoutVersion);

        if (receiverMayBeBehind && !layoutMismatch) {
            for (int sourceIndex = 0; sourceIndex < GetSourceJobCount(jobData); ++sourceIndex) {
                if (!snapshot.IsJobAlive(GetSourceJobId(jobData, sourceIndex))) {
                    layoutMismatch = true;
                    break;
                }
            }
        }
    }

    return {totalMessageCount, layoutMismatch};
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TMessageService
    : public TServiceBase
    , public IMessageService
{
public:
    TMessageService(
        IInputManagerPtr inputManager,
        IJobDirectoryPtr jobDirectory,
        IAuthenticatorPtr authenticator,
        TStreamSpecStoragePtr streamSpecStorage,
        IInvokerPtr invoker)
        : NRpc::TServiceBase(
            invoker,
            TMessageServiceProxy::GetDescriptor(),
            WorkerLogger(),
            TServiceOptions{
                .Authenticator = std::move(authenticator),
            })
        , InputManager_(std::move(inputManager))
        , JobDirectory_(std::move(jobDirectory))
        , StreamSpecStorage_(std::move(streamSpecStorage))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(StagePart));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PushMessages));
    }

    void Init()
    {
        Cleaner_ = New<TPeriodicExecutor>(
            GetDefaultInvoker(),
            BIND(&TMessageService::CleanConnections, MakeWeak(this)),
            TPeriodicExecutorOptions::WithJitter(TDuration::Seconds(30)));
        Cleaner_->Start();
    }

    void Reconfigure(const TDynamicMessageDistributorSpec& spec) override
    {
        const auto timing = MakeOfferTiming(spec);
        auto guard = Guard(ConnectionStateLock_);
        OfferTiming_ = timing;

        PushLimit_ = std::clamp<i64>(spec.SendQueueMaxBytesPerBatch, 1, MaxPushBytes);
        RecordLimit_ = std::clamp<i64>(spec.SendQueueMaxRowsPerBatch, 1, MaxPushRecords);
        Lifetime_ = PushGrantLifetime + spec.PushMessagesTimeout;
    }

private:
    struct TProcessedMessage
    {
        TMessageId MessageId;
        TJobId JobId;
    };

    struct TPreparedRecord
    {
        TInputMessagePtr Message;
        i64 RequiredMemory = 0;
    };

    struct TParsedPart
    {
        std::deque<TMessage> Records;
        TComputationStreamSpecStoragePtr KeySpecs;
        std::vector<TPreparedRecord> Prepared;

        int GetRecordCount() const
        {
            return std::ssize(Records) + std::ssize(Prepared);
        }
    };

    struct TStagedPart
    {
        int FirstRecord = 0;
        int RecordCount = 0;
        i64 MemorySize = 0;
        TSharedRef Data;
        TFuture<std::shared_ptr<TParsedPart>> FutureParsedPart;
    };

    struct TMemory
    {
        THashMap<TJobId, IInputBuffer::TReservationPtr> Jobs;
        i64 Total = 0;
        i64 Used = 0;
    };

    struct TGrant
    {
        std::shared_ptr<TMemory> Memory;
        i64 Bytes = 0;
        int Records = 0;
        i64 MemoryLimit = 0;
        i64 UsedMemory = 0;
        TInstant Deadline;
        i64 Attempt = 0;
        bool DiscardOnly = false;
        bool Secondary = false;
        i64 UsedBytes = 0;
        int RecordCount = 0;
        std::vector<TStagedPart> Parts;
    };

    struct TConnectionState
    {
        TInstant UpdateTimestamp;
        i64 LastAckedOffset;
        std::deque<TProcessedMessage> ProcessedTasks;
        IInputBuffer::TOnProcessedCallback OnProcessed;
        i64 Attempt = 0;
        bool Admitting = false;
        std::shared_ptr<TGrant> Grant;
        std::shared_ptr<TGrant> Lookahead;
    };

    //! Message records of one job passed to its input buffer.
    struct TAddedMessages
    {
        int RequestIndex = 0;
        int GlobalIndex = 0;
        int FirstPart = 0;
        int Count = 0;
        //! Indexes of the passed records among the job's records; empty if all records are passed.
        std::vector<int> RecordIndexes;
    };

private:
    const IInputManagerPtr InputManager_;
    const IJobDirectoryPtr JobDirectory_;
    const TStreamSpecStoragePtr StreamSpecStorage_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, ConnectionStateLock_);
    TOfferTiming OfferTiming_ = GetDefaultOfferTiming();
    THashMap<TGuid, TConnectionState> ConnectionIdToConnectionState_;
    TPeriodicExecutorPtr Cleaner_;
    i64 PushLimit_ = MaxPushBytes;
    int RecordLimit_ = MaxPushRecords;
    TDuration Lifetime_ = PushGrantLifetime;
    const NProfiling::TCounter GrantedBytes_ = WorkerProfiler().Counter("/message_service/granted_bytes");
    const NProfiling::TCounter ExpiredBytes_ = WorkerProfiler().Counter("/message_service/expired_grant_bytes");
    const NProfiling::TCounter RetiredEarlyBytes_ = WorkerProfiler().Counter("/message_service/grant_bytes_retired_early");
    const NProfiling::TCounter UnusedBytes_ = WorkerProfiler().Counter("/message_service/unused_grant_bytes");

private:
    void RetireGrant(std::shared_ptr<TGrant> grant)
    {
        if (!grant) {
            return;
        }

        // A lost response or failed attempt can still have bodies in transit.
        if (!grant->Secondary) {
            const auto& counter = grant->Deadline > TInstant::Now() ? RetiredEarlyBytes_ : ExpiredBytes_;
            counter.Increment(grant->Memory->Total);
        }
        auto deadline = grant->Deadline + PushGrantLifetime;
        TDelayedExecutor::Submit(BIND([grant = std::move(grant)] {
            Y_UNUSED(grant);
        }),
            deadline);
    }

    void CleanConnections()
    {
        std::vector<std::shared_ptr<TGrant>> expired;
        auto guard = Guard(ConnectionStateLock_);
        auto now = TInstant::Now();
        for (auto iter = ConnectionIdToConnectionState_.begin(); iter != ConnectionIdToConnectionState_.end();) {
            auto& state = iter->second;
            for (auto* slot : {&state.Grant, &state.Lookahead}) {
                if (!state.Admitting && *slot && (*slot)->Deadline + PushGrantLifetime <= now) {
                    if (!(*slot)->Secondary) {
                        ExpiredBytes_.Increment((*slot)->Memory->Total);
                    }
                    expired.push_back(std::move(*slot));
                }
            }
            if (!state.Admitting && !state.Grant && !state.Lookahead && state.UpdateTimestamp + TDuration::Minutes(5) < now) {
                YT_TLOG_DEBUG("Dropping old connection")
                    .With("ConnectionId", iter->first)
                    .With("UpdateTimestamp", iter->second.UpdateTimestamp);
                ConnectionIdToConnectionState_.erase(iter++);
            } else {
                ++iter;
            }
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, StagePart)
    {
        auto connectionId = FromProto<TGuid>(request->connection_id());
        context->AnnotateRequest()
            .With("ConnectionId", connectionId)
            .With("Attempt", request->attempt());

        auto partCount = request->part_count();
        auto index = request->part_index();
        int recordCount = request->record_count();
        int firstRecord = request->first_record();
        auto byteSize = request->byte_size();
        const auto memorySize = request->memory_size();

        if (request->Attachments().size() != 1) {
            THROW_ERROR_EXCEPTION("Staged part attachment count mismatch (expected 1, actual %v)",
                request->Attachments().size());
        }

        const auto attachmentSize = std::ssize(request->Attachments().front());
        if (attachmentSize != byteSize) {
            THROW_ERROR_EXCEPTION("Staged part attachment size mismatch (declared %v bytes, actual %v bytes)",
                byteSize,
                attachmentSize);
        }

        THROW_ERROR_EXCEPTION_UNLESS(
            partCount > 1 && partCount <= MaxPushParts && index >= 0 && index < partCount &&
                firstRecord >= 0 && recordCount > 0 && firstRecord <= MaxPushRecords - recordCount &&
                memorySize >= byteSize && byteSize > 0,
            "Invalid staged part dimensions");

        auto data = request->Attachments()[0];
        auto promise = NewPromise<std::shared_ptr<TParsedPart>>();
        std::shared_ptr<TGrant> grant;
        TSharedRef duplicate;
        {
            auto guard = Guard(ConnectionStateLock_);
            auto it = ConnectionIdToConnectionState_.find(connectionId);
            THROW_ERROR_EXCEPTION_UNLESS(it != ConnectionIdToConnectionState_.end(), "Unknown staging connection");
            auto& state = it->second;
            grant = state.Lookahead && state.Lookahead->Attempt == request->attempt() ? state.Lookahead : state.Grant;
            THROW_ERROR_EXCEPTION_UNLESS(grant && grant->Attempt == request->attempt() && grant->Deadline > TInstant::Now(),
                "Stale staged push");
            THROW_ERROR_EXCEPTION_UNLESS(!grant->DiscardOnly, "Canceled staged push")
                .With(DiscardedLookaheadAttribute, true);

            if (grant->Parts.empty()) {
                grant->Parts.resize(partCount);
            }
            THROW_ERROR_EXCEPTION_UNLESS(std::ssize(grant->Parts) == partCount, "Inconsistent staged part count");
            auto& part = grant->Parts[index];
            if (part.Data) {
                THROW_ERROR_EXCEPTION_UNLESS(part.FirstRecord == firstRecord && part.RecordCount == recordCount && part.MemorySize == memorySize,
                    "Conflicting staged part range");
                duplicate = part.Data;
            } else {
                auto checkLimit = [] (TStringBuf resource, i64 requested, i64 remaining) {
                    if (requested > remaining) {
                        THROW_ERROR_EXCEPTION("Staged push exceeds grant for %v (requested %v, remaining %v)",
                            resource,
                            requested,
                            remaining);
                    }
                };
                checkLimit("attempt memory in bytes", memorySize, grant->MemoryLimit - grant->UsedMemory);
                checkLimit("shared memory in bytes", memorySize, grant->Memory->Total - grant->Memory->Used);
                checkLimit("wire bytes", byteSize, grant->Bytes - grant->UsedBytes);
                checkLimit("record count", recordCount, grant->Records - grant->RecordCount);

                grant->Memory->Used += memorySize;
                grant->UsedMemory += memorySize;
                grant->UsedBytes += byteSize;
                grant->RecordCount += recordCount;
                part = {
                    .FirstRecord = firstRecord,
                    .RecordCount = recordCount,
                    .MemorySize = memorySize,
                    .Data = data,
                    .FutureParsedPart = promise.ToFuture(),
                };
            }
        }

        if (duplicate) {
            THROW_ERROR_EXCEPTION_UNLESS(duplicate.ToStringBuf() == data.ToStringBuf(), "Conflicting staged part data");
            context->Reply();
            return;
        }

        request->Attachments().clear();
        HoldGrantUntilRequestRelease(&context->RequestAttachments().front(), grant);
        const auto jobId = request->has_job_id() ? FromProto<TJobId>(request->job_id()) : TJobId();
        // Reopen the sending channel as soon as the attachment is accounted for.
        context->Reply();
        try {
            auto specs = StreamSpecStorage_->GetStreamSpecs();
            THROW_ERROR_EXCEPTION_UNLESS(specs, "Missing stream specifications");
            auto parsed = std::make_shared<TParsedPart>();
            parsed->Records = ParseMessageBatch(data, specs, recordCount);
            THROW_ERROR_EXCEPTION_UNLESS(std::ssize(parsed->Records) == recordCount, "Incorrect staged record count (expected %v, actual %v)",
                /*expected*/ recordCount,
                /*actual*/ std::ssize(parsed->Records));
            if (!jobId.Underlying().IsEmpty()) {
                auto buffer = InputManager_->GetInputBuffer(jobId);
                if (buffer && !buffer->NeedsMessageSources()) {
                    auto keySpecs = StreamSpecStorage_->GetComputationStreamSpecStorage(buffer->GetComputationId());
                    // Computed columns can exceed the extra payload reserved for a projected key.
                    if (!keySpecs->GetGroupBySchema()->HasComputedColumns()) {
                        parsed->KeySpecs = std::move(keySpecs);
                        parsed->Prepared.reserve(recordCount);
                        for (auto& message : parsed->Records) {
                            auto key = parsed->KeySpecs->ComputeKey(message);
                            auto input = New<TInputMessage>(std::move(message), std::move(key));
                            // Measure the row while the decoder still has its values in cache.
                            const auto required = GetRequiredMemory(*input);
                            parsed->Prepared.push_back({std::move(input), required});
                        }
                        parsed->Records.clear();
                    }
                }
            }
            data.Reset();
            promise.Set(std::move(parsed));
        } catch (const std::exception& ex) {
            promise.Set(TError(ex));
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, PushMessages)
    {
        TGuid connectionId = request->has_connection_id() ? FromProto<TGuid>(request->connection_id()) : TGuid::Create();
        std::shared_ptr<TGrant> grant;
        THROW_ERROR_EXCEPTION_UNLESS(request->attempt() >= 0 && request->attempt() <= std::numeric_limits<i64>::max() - 2,
            "Invalid push attempt");
        std::shared_ptr<TGrant> carried;
        const bool parallel = request->has_requested_bytes();
        auto memory = parallel ? std::make_shared<TMemory>() : nullptr;
        bool admitting = false;
        auto release = Finally([&] {
            if (admitting) {
                std::shared_ptr<TGrant> abandoned;
                {
                    auto guard = Guard(ConnectionStateLock_);
                    auto& state = GetOrCrash(ConnectionIdToConnectionState_, connectionId);
                    abandoned = std::move(state.Grant);
                    state.Admitting = false;
                }
                if (abandoned && memory && !memory->Jobs.empty()) {
                    // Some inputs may already have handed off the staging prefix.
                    TDelayedExecutor::Submit(BIND([memory] {
                        Y_UNUSED(memory);
                    }),
                        abandoned->Deadline + PushGrantLifetime);
                }
                RetireGrant(std::move(abandoned));
                RetireGrant(std::move(grant));
            }
        });

        std::shared_ptr<TGrant> skipped;
        std::shared_ptr<TGrant> unused;
        if (request->has_connection_id()) {
            auto guard = Guard(ConnectionStateLock_);
            auto it = ConnectionIdToConnectionState_.find(connectionId);
            if (it != ConnectionIdToConnectionState_.end()) {
                auto& state = it->second;
                THROW_ERROR_EXCEPTION_UNLESS(!state.Admitting && request->attempt() > state.Attempt,
                    "PushMessages attempt is busy or obsolete");
                const bool next = request->attempt() == state.Attempt + 1;
                THROW_ERROR_EXCEPTION_UNLESS(!request->has_part_count() || next,
                    "Out-of-order staged admission");
                THROW_ERROR_EXCEPTION_UNLESS(!request->use_lookahead() || (request->has_part_count() && state.Lookahead),
                    "Missing lookahead reservation");

                if (next) {
                    grant = std::move(state.Grant);
                } else {
                    skipped = std::move(state.Grant);
                }
                if (request->use_lookahead()) {
                    // Only StagePart can access the next grant until this admission finishes.
                    state.Grant = std::move(state.Lookahead);
                    carried = state.Grant;
                } else {
                    unused = std::move(state.Lookahead);
                }
                state.Attempt = request->attempt();
                state.Admitting = admitting = true;
            }
        }
        if (unused && (skipped || !unused->Parts.empty())) {
            RetireGrant(std::move(unused));
        }
        unused.reset();
        RetireGrant(std::move(skipped));

        context->AnnotateRequest(/*flush*/ false)
            .With("ConnectionId", connectionId)
            .With("Attempt", request->attempt());

        std::vector<std::shared_ptr<TParsedPart>> stagedMessages;
        if (admitting && request->has_part_count()) {
            THROW_ERROR_EXCEPTION_UNLESS(grant && !grant->DiscardOnly && std::ssize(grant->Parts) == request->part_count() &&
                    request->part_count() > 1,
                "Missing staged push");
            if (!request->Attachments().empty()) {
                THROW_ERROR_EXCEPTION("Staged push attachment count mismatch (expected 0, actual %v)",
                    request->Attachments().size());
            }
            int firstRecord = 0;
            for (const auto& part : grant->Parts) {
                THROW_ERROR_EXCEPTION_UNLESS(part.FutureParsedPart && part.FirstRecord == firstRecord, "Missing or overlapping staged parts");
                stagedMessages.push_back(WaitFor(part.FutureParsedPart)
                        .ValueOrThrow());
                firstRecord += part.RecordCount;
            }
        }

        const auto snapshot = JobDirectory_->GetSnapshot();
        const auto [totalMessageCount, layoutMismatch] = ValidateRequest(*request, *snapshot);

        context->AnnotateRequest()
            .With("Count", totalMessageCount);

        auto streamSpecs = StreamSpecStorage_->GetStreamSpecs();
        THROW_ERROR_EXCEPTION_UNLESS(streamSpecs, "Message service is not ready for processing messages. StreamSpecStorage is not configured");

        const bool reset = request->has_connection_id() && !admitting;
        if (!reset && (request->has_part_count() || (request->has_requested_bytes() && totalMessageCount > 0))) {
            THROW_ERROR_EXCEPTION_UNLESS(grant && !grant->DiscardOnly && grant->Deadline > TInstant::Now() && totalMessageCount <= grant->Records,
                "Invalid or expired push grant");
            if (request->has_part_count()) {
                THROW_ERROR_EXCEPTION_UNLESS(grant->RecordCount == totalMessageCount, "Staged push record count mismatch (expected %v, actual %v)",
                    /*expected*/ totalMessageCount,
                    /*actual*/ grant->RecordCount);
            } else {
                THROW_ERROR_EXCEPTION_UNLESS(grant->Parts.empty(), "Single-part push conflicts with staged parts");
                if (request->Attachments().size() != 1) {
                    THROW_ERROR_EXCEPTION("Single-part push attachment count mismatch (expected 1, actual %v)",
                        request->Attachments().size());
                }

                const auto attachmentSize = std::ssize(request->Attachments().front());
                if (attachmentSize > grant->Bytes) {
                    THROW_ERROR_EXCEPTION("Single-part push size of %v bytes exceeds grant of %v bytes",
                        attachmentSize,
                        grant->Bytes);
                }

                HoldGrantUntilRequestRelease(&context->RequestAttachments().front(), grant);
            }
        }

        THROW_ERROR_EXCEPTION_UNLESS(parallel || !request->has_part_count(), "Missing parallel transfer request");
        if (grant && !request->has_part_count() && !grant->Parts.empty()) {
            // A confirmed discard can race the asynchronous decode of a staged part.
            for (const auto& part : grant->Parts) {
                if (part.FutureParsedPart) {
                    WaitFor(part.FutureParsedPart)
                        .ThrowOnError();
                }
            }
        }

        response->mutable_message_states()->Resize(totalMessageCount, ToProto(EMessageDeliveryState::Declined));

        if (layoutMismatch) {
            response->set_layout_mismatch(true);
        }
        if (const auto receiverLayoutVersion = snapshot->GetLayoutVersion()) {
            response->set_receiver_layout_version(receiverLayoutVersion->Underlying());
        }

        auto committedOffset = request->committed_offset();

        const auto now = TInstant::Now();
        const i64 maxProcessedBatchSize = request->max_processed_batch_size();
        YT_VERIFY(maxProcessedBatchSize > 0);

        IInputBuffer::TOnProcessedCallback onProcessed;
        TOfferTiming offerTiming;

        {
            auto guard = Guard(ConnectionStateLock_);
            offerTiming = OfferTiming_;
            auto connectionStateIt = ConnectionIdToConnectionState_.find(connectionId);
            if (connectionStateIt == ConnectionIdToConnectionState_.end()) {
                if (request->has_connection_id()) {
                    YT_TLOG_DEBUG("Resetting old connection")
                        .With("ConnectionId", connectionId);
                    response->set_reset(true);
                    // NB: Recreate connectionId to avoid race during processing of two simultaneous requests
                    // with same connection ids after message service restart.
                    connectionId = TGuid::Create();
                }

                YT_TLOG_DEBUG("Received new connection id in PushMessages")
                    .With("ConnectionId", connectionId);

                connectionStateIt = EmplaceOrCrash(
                    ConnectionIdToConnectionState_,
                    connectionId,
                    TConnectionState{
                        .UpdateTimestamp = now,
                        .LastAckedOffset = 0,
                        .ProcessedTasks = {},
                        .OnProcessed = BIND(&TMessageService::OnMessageProcessed, MakeWeak(this), connectionId),
                        .Attempt = request->attempt(),
                        .Admitting = true,
                    });
                admitting = true;
            } else {
                auto& connectionState = connectionStateIt->second;

                const auto maxCommittedOffset = connectionState.LastAckedOffset + std::ssize(connectionState.ProcessedTasks);
                if (committedOffset > maxCommittedOffset) {
                    THROW_ERROR_EXCEPTION("Committed offset %v exceeds the maximum processed offset %v",
                        committedOffset,
                        maxCommittedOffset);
                }

                THROW_ERROR_EXCEPTION_UNLESS(
                    connectionState.LastAckedOffset <= committedOffset,
                    "Committed offset %v is less than last acked offset %v with %v processed tasks; "
                    "probably the order in which requests were processed is broken",
                    committedOffset,
                    connectionState.LastAckedOffset,
                    std::ssize(connectionState.ProcessedTasks));

                for (; connectionState.LastAckedOffset < committedOffset; ++connectionState.LastAckedOffset) {
                    connectionState.ProcessedTasks.pop_front();
                }
                connectionState.UpdateTimestamp = now;
            }

            ToProto(response->mutable_connection_id(), connectionId);

            auto& connectionState = connectionStateIt->second;
            onProcessed = connectionState.OnProcessed;

            // Processed messages are grouped by job; their ids ride in the response attachment.
            // Cap the batch so a growing ProcessedTasks cannot inflate the response past the RPC timeout.
            absl::flat_hash_map<TJobId, std::vector<const TMessageId*>, ::THash<TJobId>> processedMessageIdsByJob;
            i64 reported = 0;
            for (const auto& processedMessage : connectionState.ProcessedTasks) {
                if (reported >= maxProcessedBatchSize) {
                    break;
                }
                ++reported;
                YT_TLOG_DEBUG("MessageLifeCycle.InputMessageService: notifying distributor that message is processed")
                    .With("MessageId", processedMessage.MessageId)
                    .With("DestinationJobId", processedMessage.JobId)
                    .With("ConnectionId", connectionId);

                processedMessageIdsByJob[processedMessage.JobId].push_back(&processedMessage.MessageId);
            }

            std::deque<const TMessageId*> processedMessageIds;
            for (const auto& [jobId, ids] : processedMessageIdsByJob) {
                auto* jobProcessed = response->add_processed_jobs();
                ToProto(jobProcessed->mutable_job_id(), jobId);
                jobProcessed->set_message_count(ids.size());
                for (const auto* messageId : ids) {
                    processedMessageIds.push_back(messageId);
                }
            }
            response->Attachments().push_back(SerializeMessageIdBatch(processedMessageIds));

            response->set_offset(connectionState.LastAckedOffset + reported);
        }

        struct TJobPush
        {
            IInputBuffer::TConnectionOffer Offer;
            IInputBufferPtr Buffer;
            IInputBuffer::TMessageBatches Batches;
            IInputBuffer::TTransferRequests Transfers;
            IInputBuffer::TReservationPtr Reservation;
            THashMap<TStreamId, i64> Remaining;
            THashMap<TStreamId, const NProto::TReqPushMessages::TStreamOffer*> TransferOffers;
            TCompactVector<TAddedMessages, 1> MessageRanges;
            int ResultIndex = -1;
            int RequestIndex = -1;
        };

        // Repeated job records share one offer and grant, but keep their original response slots.
        THashMap<TJobId, TJobPush> jobPushes;
        i64 carriedBytes = 0;
        i64 admittedBytes = 0;
        bool carryValid = true;
        const bool canRequest = request->requested_bytes() > 0 && request->requested_bytes() <= MaxPushBytes &&
            request->requested_records() > 0 && request->requested_records() <= MaxPushRecords;
        int globalIndex = 0;
        int firstPart = 0;
        for (int requestIndex = 0; requestIndex < request->jobs_size(); ++requestIndex) {
            const auto& jobData = request->jobs(requestIndex);
            const auto jobId = FromProto<TJobId>(jobData.job_id());
            auto& push = jobPushes[jobId];
            if (push.RequestIndex < 0) {
                push.RequestIndex = requestIndex;
                if (grant && parallel) {
                    push.Reservation = GetOrDefault(grant->Memory->Jobs, jobId);
                    if (push.Reservation) {
                        push.Remaining = push.Reservation->Bytes;
                    }
                }
            }

            if (parallel && jobData.memory_sizes_size() != jobData.message_count()) {
                THROW_ERROR_EXCEPTION("Parallel record charge count mismatch (expected %v, actual %v)",
                    jobData.message_count(),
                    jobData.memory_sizes_size());
            }

            if (!layoutMismatch && !reset && jobData.message_count() > 0) {
                // Jobs can be processed in any order. Keep the start of each range in the original sequence.
                while (firstPart + 1 < std::ssize(stagedMessages) && grant->Parts[firstPart + 1].FirstRecord <= globalIndex) {
                    ++firstPart;
                }
                push.MessageRanges.push_back(TAddedMessages{
                    .RequestIndex = requestIndex,
                    .GlobalIndex = globalIndex,
                    .FirstPart = firstPart,
                });
            }

            globalIndex += jobData.message_count();
            for (const auto& streamOffer : jobData.offers()) {
                const auto streamId = streamSpecs->GetStreamId(FromProto<TStreamSpecId>(streamOffer.stream_spec_id()));
                THROW_ERROR_EXCEPTION_UNLESS(IsSorted(streamOffer.min_order_timestamps().begin(), streamOffer.min_order_timestamps().end()), "Buckets of stream offer must be sorted")
                    .With("job_id", jobId)
                    .With("stream_id", streamId)
                    .With("offer", NYson::ConvertToYsonString(streamOffer, NYson::EYsonFormat::Text));
                if (streamOffer.min_order_timestamps_size() != streamOffer.inflated_byte_sizes_size()) {
                    THROW_ERROR_EXCEPTION("Invalid request: sizes of \"min_order_timestamps\" and \"inflated_byte_sizes\" mismatch")
                        .With("job_id", jobId)
                        .With("stream_id", streamId)
                        .With("offer", NYson::ConvertToYsonString(streamOffer, NYson::EYsonFormat::Text));
                }

                if (parallel) {
                    push.TransferOffers[streamId] = &streamOffer;
                    auto& transfer = push.Transfers[streamId];
                    const i64 carry = streamOffer.carried_memory();
                    THROW_ERROR_EXCEPTION_UNLESS(carry >= 0 && (!carry || carried || reset) &&
                            streamOffer.requested_memory() >= carry && streamOffer.head_memory() >= 0 &&
                            (streamOffer.requested_memory() == carry || streamOffer.head_memory() <= streamOffer.requested_memory() - carry) &&
                            (streamOffer.head_memory() == 0 || streamOffer.head_inflated_bytes() > 0) &&
                            streamOffer.head_batch_bytes() >= 0 && streamOffer.head_batch_bytes() <= streamOffer.head_memory() &&
                            streamOffer.head_inflated_bytes() >= 0 && streamOffer.head_inflated_bytes() <= streamOffer.head_memory() &&
                            streamOffer.carried_inflated_bytes() >= 0 && streamOffer.carried_inflated_bytes() <= streamOffer.carried_memory(),
                        "Invalid transfer offer");
                    if (carry && !reset) {
                        auto* remaining = push.Remaining.FindPtr(streamId);
                        THROW_ERROR_EXCEPTION_UNLESS(remaining && carry <= *remaining && !transfer.CarriedBytes,
                            "Lookahead exceeds input reservation");
                        *remaining -= carry;
                        carriedBytes += carry;
                        transfer.CarriedBytes = carry;
                        transfer.CarriedInflatedBytes = streamOffer.carried_inflated_bytes();
                    }
                    if (canRequest && !layoutMismatch && !reset) {
                        transfer.RequestedBytes = streamOffer.requested_memory();
                        transfer.HeadBytes = streamOffer.head_memory();
                        transfer.HeadId = streamOffer.head_id();
                        transfer.HeadInflatedBytes = streamOffer.head_inflated_bytes();
                    }
                    if (push.Reservation && push.Reservation->Oversized && push.Reservation->Bytes.contains(streamId) && jobData.message_count()) {
                        THROW_ERROR_EXCEPTION_UNLESS(totalMessageCount == 1 && streamOffer.has_exclusive_task_id() &&
                                streamOffer.exclusive_task_id() == push.Reservation->HeadId,
                            "Unexpected task for an exclusive reservation");
                    }
                }
                auto& offer = push.Offer[streamId];
                offer.reserve(streamOffer.min_order_timestamps_size());
                for (const auto& [minOrderTimestamp, inflatedByteSize] : Zip(Reversed(streamOffer.min_order_timestamps()), Reversed(streamOffer.inflated_byte_sizes()))) {
                    offer.emplace_back(FromProto<TSystemTimestamp>(minOrderTimestamp), inflatedByteSize);
                }
            }
        }

        if (carried) {
            auto guard = Guard(ConnectionStateLock_);
            THROW_ERROR_EXCEPTION_UNLESS(carriedBytes > 0 && carried->UsedMemory <= carriedBytes,
                "Invalid lookahead charge");
            // New parts can still arrive while the inputs are processing this group.
            carried->MemoryLimit = carriedBytes;
        }

        std::vector<TFuture<IInputBuffer::TPushResult>> futures;
        futures.reserve(jobPushes.size());
        {
            TParsedPart singlePart;
            if (!layoutMismatch && !reset && stagedMessages.empty()) {
                const auto& requestAttachments = request->Attachments();
                singlePart.Records = ParseMessageBatch(
                    requestAttachments.empty() ? TRef() : TRef(requestAttachments[0]),
                    streamSpecs,
                    totalMessageCount);
                THROW_ERROR_EXCEPTION_UNLESS(singlePart.GetRecordCount() == totalMessageCount, "PushMessages record count mismatch (expected %v, actual %v)",
                    /*expected*/ totalMessageCount,
                    /*actual*/ singlePart.GetRecordCount());
            }

            std::vector<char> sourceAlive;
            std::vector<TSourceId> sourceIds;
            for (auto& [jobId, push] : jobPushes) {
                push.Buffer = InputManager_->GetInputBuffer(jobId);
                if (push.Reservation && push.Reservation->Buffer.Lock() != push.Buffer) {
                    push.Buffer.Reset();
                }
                auto& inputBuffer = push.Buffer;
                if (!inputBuffer && push.Reservation) {
                    carryValid = false;
                }
                auto computationStreamSpecStorage = inputBuffer && !push.MessageRanges.empty()
                    ? StreamSpecStorage_->GetComputationStreamSpecStorage(inputBuffer->GetComputationId())
                    : nullptr;
                const bool needsSources = inputBuffer && inputBuffer->NeedsMessageSources();

                auto& batches = push.Batches;
                for (auto& added : push.MessageRanges) {
                    const auto& jobData = request->jobs(added.RequestIndex);
                    const int messageCount = jobData.message_count();

                    // A receiver behind the sender declines the whole request when a source job is not alive in its
                    // layout (layout mismatch). So a source job that is not alive here is dead.
                    sourceAlive.clear();
                    sourceIds.clear();
                    bool hasDeadSource = false;
                    for (int sourceIndex = 0; sourceIndex < GetSourceJobCount(jobData); ++sourceIndex) {
                        const auto sourceJobId = GetSourceJobId(jobData, sourceIndex);
                        const bool alive = snapshot->IsJobAlive(sourceJobId);
                        sourceAlive.push_back(alive);
                        hasDeadSource |= !alive;
                        if (needsSources) {
                            sourceIds.push_back(snapshot->FindJobSourceId(sourceJobId));
                        }
                    }

                    std::vector<TInputMessageConstPtr> inputMessages;
                    inputMessages.reserve(messageCount);
                    int partIndex = added.FirstPart;
                    auto* part = stagedMessages.empty() ? &singlePart : stagedMessages[partIndex].get();
                    int offset = added.GlobalIndex - (stagedMessages.empty() ? 0 : grant->Parts[partIndex].FirstRecord);
                    int recordIndex = 0;
                    auto addRecords = [&] (int recordCount, std::optional<int> deadSourceIndex, const TSourceId* sourceId) {
                        for (int index = 0; index < recordCount; ++index, ++recordIndex) {
                            if (offset == part->GetRecordCount()) {
                                part = stagedMessages[++partIndex].get();
                                offset = 0;
                            }
                            auto* prepared = part->Prepared.empty() ? nullptr : &part->Prepared[offset];
                            TMessage& message = prepared ? static_cast<TMessage&>(*prepared->Message) : part->Records[offset];
                            i64 cost = 0;
                            IInputBuffer::TTransferRequest* transfer = nullptr;
                            if (parallel) {
                                cost = jobData.memory_sizes(recordIndex);
                                auto* remaining = push.Remaining.FindPtr(message.StreamId);
                                transfer = push.Transfers.FindPtr(message.StreamId);

                                if (!transfer) {
                                    THROW_ERROR_EXCEPTION("Missing transfer offer for stream %Qv",
                                        message.StreamId);
                                }
                                if (!remaining) {
                                    THROW_ERROR_EXCEPTION("Missing input reservation for stream %Qv",
                                        message.StreamId);
                                }
                                if (cost <= 0 || cost > *remaining) {
                                    THROW_ERROR_EXCEPTION("Record charge must be positive and at most %v bytes (actual %v)",
                                        *remaining,
                                        cost);
                                }

                                *remaining -= cost;
                                admittedBytes += cost;
                                if (!stagedMessages.empty()) {
                                    auto& partCost = grant->Parts[partIndex].MemorySize;
                                    if (cost > partCost) {
                                        THROW_ERROR_EXCEPTION("Record charge exceeds remaining memory for staged part %v (remaining %v bytes, actual %v bytes)",
                                            partIndex,
                                            partCost,
                                            cost);
                                    }
                                    partCost -= cost;
                                }
                            }
                            ++offset;

                            if (!inputBuffer) {
                                YT_TLOG_DEBUG("MessageLifeCycle.InputMessageService: message was declined because job is unknown")
                                    .With("JobId", jobId)
                                    .With("MessageId", message.MessageId)
                                    .With("ConnectionId", connectionId);

                                continue;
                            }

                            if (deadSourceIndex) {
                                YT_TLOG_DEBUG("MessageLifeCycle.InputMessageService: message was declined because source job has been removed")
                                    .With("JobId", jobId)
                                    .With("MessageId", message.MessageId)
                                    .With("SourceJobId", GetSourceJobId(jobData, *deadSourceIndex))
                                    .With("ConnectionId", connectionId);

                                continue;
                            }

                            YT_TLOG_DEBUG("MessageLifeCycle.InputMessageService: message was received")
                                .With("JobId", jobId)
                                .With("MessageId", message.MessageId)
                                .With("ConnectionId", connectionId);

                            const bool usePrepared = prepared && !needsSources && computationStreamSpecStorage == part->KeySpecs;
                            if (usePrepared) {
                                inputMessages.push_back(std::move(prepared->Message));
                            } else {
                                auto key = computationStreamSpecStorage->ComputeKey(message);
                                if (sourceId) {
                                    inputMessages.emplace_back(New<TSourcedInputMessage>(std::move(message), std::move(key), *sourceId));
                                } else {
                                    inputMessages.emplace_back(New<TInputMessage>(std::move(message), std::move(key)));
                                }
                            }

                            if (parallel) {
                                const auto required = usePrepared ? prepared->RequiredMemory : GetRequiredMemory(*inputMessages.back());
                                if (cost < required) {
                                    THROW_ERROR_EXCEPTION("Insufficient transfer memory (required at least %v bytes, actual %v bytes)",
                                        required,
                                        cost);
                                }

                                transfer->MessageBytes.push_back(cost);
                            }
                            if (hasDeadSource) {
                                added.RecordIndexes.push_back(recordIndex);
                            }
                        }
                    };

                    if (hasDeadSource || needsSources) {
                        for (int runIndex = 0; runIndex < jobData.source_run_indexes_size(); ++runIndex) {
                            const int sourceIndex = jobData.source_run_indexes(runIndex);
                            const bool alive = sourceAlive[sourceIndex];
                            const TSourceId* sourceId = needsSources && alive && !sourceIds[sourceIndex].Underlying().IsEmpty()
                                ? &sourceIds[sourceIndex]
                                : nullptr;
                            addRecords(
                                jobData.source_run_lengths(runIndex),
                                alive ? std::nullopt : std::optional(sourceIndex),
                                sourceId);
                        }
                    } else {
                        // All sources are alive and none is attached: the runs do not matter.
                        addRecords(messageCount, std::nullopt, /*sourceId*/ nullptr);
                    }

                    if (!inputMessages.empty()) {
                        added.Count = std::ssize(inputMessages);
                        batches.push_back(std::move(inputMessages));
                    }
                }
            }
        }

        // Every stream and part must agree before the first input may advance.
        if (grant && !layoutMismatch && request->has_part_count()) {
            for (int partIndex = 0; partIndex < std::ssize(grant->Parts); ++partIndex) {
                const auto remaining = grant->Parts[partIndex].MemorySize;
                if (remaining != 0) {
                    THROW_ERROR_EXCEPTION("Remaining charge for staged part %v must be 0 bytes (actual %v bytes)",
                        partIndex,
                        remaining);
                }
            }
        }
        if (grant) {
            UnusedBytes_.Increment(grant->Memory->Total - admittedBytes - carriedBytes);
        }
        stagedMessages.clear();
        if (grant) {
            grant->Parts.clear();
        }
        if (parallel) {
            request->Attachments().clear();
        }
        // The attempt has been detached under ConnectionStateLock_. Only already received
        // parts or the direct RPC can hold another reference, and no new ones can arrive.
        const bool retainTemporaryBytes = grant.use_count() > 1;
        for (auto& [jobId, push] : jobPushes) {
            if (push.Reservation && retainTemporaryBytes) {
                push.Reservation->RetainTemporaryBytes = true;
            }
            if (push.Buffer) {
                push.ResultIndex = std::ssize(futures);
                futures.push_back(push.Buffer->PushMessages(
                    connectionId,
                    std::move(push.Offer),
                    std::move(push.Batches),
                    onProcessed,
                    offerTiming,
                    std::move(push.Transfers),
                    std::move(push.Reservation)));
            }
        }

        TCompactVector<TRange<TStreamGrant>, 24> grants(request->jobs_size());
        std::vector<IInputBuffer::TPushResult> results;
        if (!futures.empty()) {
            auto settled = WaitFor(AllSet(std::move(futures)).AsUnique())
                .ValueOrThrow();
            for (const auto& [jobId, push] : jobPushes) {
                if (parallel && push.ResultIndex >= 0) {
                    const auto& resultOrError = settled[push.ResultIndex];
                    if (resultOrError.IsOK() && resultOrError.Value().Reservation) {
                        memory->Jobs.emplace(jobId, resultOrError.Value().Reservation);
                    }
                }
            }
            for (auto& resultOrError : settled) {
                results.push_back(std::move(resultOrError)
                        .ValueOrThrow());
            }

            for (const auto& [_, push] : jobPushes) {
                if (push.ResultIndex < 0) {
                    continue;
                }

                const auto& result = results[push.ResultIndex];
                int localIndex = 0;
                for (const auto& added : push.MessageRanges) {
                    YT_VERIFY(localIndex + added.Count <= std::ssize(result.DeliveryStates));

                    for (int index = 0; index < added.Count; ++index) {
                        const int recordIndex = added.RecordIndexes.empty() ? index : added.RecordIndexes[index];
                        response->set_message_states(added.GlobalIndex + recordIndex, ToProto(result.DeliveryStates[localIndex++]));
                    }
                }

                YT_VERIFY(localIndex == std::ssize(result.DeliveryStates));

                grants[push.RequestIndex] = result.ConnectionLimits;
            }
        }

        response->Attachments().push_back(SerializeConnectionGrants(grants));
        bool exclusive = false;
        i64 largestHead = 0;
        if (memory) {
            for (const auto& [jobId, reservation] : memory->Jobs) {
                if (reservation->Oversized && !carried) {
                    exclusive = true;
                    break;
                }
            }
            for (auto it = memory->Jobs.begin(); it != memory->Jobs.end();) {
                const auto& [jobId, reservation] = *it;
                if (reservation->Oversized != exclusive || (exclusive && memory->Total)) {
                    // A single-record exception must not pin unrelated inputs.
                    memory->Jobs.erase(it++);
                    continue;
                }
                const auto& push = GetOrCrash(jobPushes, jobId);
                for (const auto& [streamId, bytes] : reservation->Bytes) {
                    // A receiver may already know a newer spec than the sender.
                    const auto* offer = GetOrCrash(push.TransferOffers, streamId);
                    auto* transfer = response->add_transfers();
                    transfer->set_job_index(push.RequestIndex);
                    transfer->set_stream_spec_id(offer->stream_spec_id());
                    transfer->set_memory_size(bytes);
                    if (exclusive) {
                        transfer->set_exclusive_task_id(reservation->HeadId);
                    }
                    largestHead = std::max(largestHead, offer->head_batch_bytes());
                    memory->Total += bytes;
                }
                ++it;
            }
        }

        if (carried && !carryValid) {
            // Keep the removed input's share alive until the sender discards the staged attempt.
            for (const auto& [jobId, reservation] : grant->Memory->Jobs) {
                if (!memory->Jobs.contains(jobId)) {
                    memory->Jobs.emplace(jobId, reservation);
                    for (const auto& [streamId, bytes] : reservation->Bytes) {
                        memory->Total += bytes;
                    }
                }
            }
        }

        TEnumIndexedArray<EMessageDeliveryState, int> countPerState;
        for (auto protoState : response->message_states()) {
            ++countPerState[FromProto<EMessageDeliveryState>(protoState)];
        }

        {
            auto guard = Guard(ConnectionStateLock_);
            auto& state = GetOrCrash(ConnectionIdToConnectionState_, connectionId);
            const auto requestedBytes = request->requested_bytes();
            const bool single = exclusive || largestHead > PushLimit_;
            const auto records = single ? 1 : std::min(request->requested_records(), RecordLimit_);
            const bool split = !single && request->request_lookahead() && requestedBytes >= 2 &&
                requestedBytes <= PushLimit_ && records >= 2 && records == request->requested_records();
            const auto bytes = std::min(requestedBytes, std::max(PushLimit_, largestHead));
            const auto issued = TInstant::Now();
            auto makeGrant = [&] (i64 attempt) {
                return std::make_shared<TGrant>(TGrant{
                    .Memory = memory,
                    .Bytes = bytes / (split ? 2 : 1),
                    .Records = records / (split ? 2 : 1),
                    .MemoryLimit = memory->Total,
                    .Deadline = issued + Lifetime_,
                    .Attempt = attempt,
                    .Secondary = attempt == state.Attempt + 2,
                });
            };
            if (carried) {
                carried->DiscardOnly = layoutMismatch || !carryValid || countPerState[EMessageDeliveryState::Accepted] != totalMessageCount;
                memory->Used = carried->UsedMemory;
                carried->Memory = memory;
                carried->Secondary = false;
                if (!carried->DiscardOnly && state.Grant && carried->Deadline > issued && split &&
                    bytes / 2 == carried->Bytes && records / 2 == carried->Records && memory->Total > carriedBytes)
                {
                    state.Lookahead = makeGrant(state.Attempt + 2);
                }
            } else if (canRequest && memory->Total) {
                state.Grant = makeGrant(state.Attempt + 1);
                if (split) {
                    state.Lookahead = makeGrant(state.Attempt + 2);
                }
            }
            if (state.Grant && !state.Grant->DiscardOnly && state.Grant->Deadline > issued) {
                response->set_granted_bytes(state.Grant->Bytes);
                response->set_granted_records(state.Grant->Records);
                response->set_grant_lifetime_us(Lifetime_.MicroSeconds());
                response->set_granted_lookahead(state.Lookahead != nullptr);
                GrantedBytes_.Increment(memory->Total - carriedBytes);
            }
            state.Admitting = admitting = false;
        }

        context->AnnotateResponse()
            .With("CountPerState", countPerState)
            .With("LayoutMismatch", layoutMismatch);

        context->Reply();
    }

    void OnMessageProcessed(TGuid connectionId, TJobId jobId, std::vector<TMessageId> messageIds)
    {
        auto guard = Guard(ConnectionStateLock_);

        auto iter = ConnectionIdToConnectionState_.find(connectionId);
        if (iter == ConnectionIdToConnectionState_.end()) {
            return;
        }
        auto& connectionState = iter->second;
        for (auto& messageId : messageIds) {
            YT_VERIFY(!messageId.Underlying().empty());
            connectionState.ProcessedTasks.push_back(TProcessedMessage{
                .MessageId = std::move(messageId),
                .JobId = jobId,
            });

            YT_TLOG_DEBUG("MessageLifeCycle.InputMessageService: message was processed, scheduled notification")
                .With("MessageId", connectionState.ProcessedTasks.back().MessageId)
                .With("DestinationJobId", jobId)
                .With("ConnectionId", connectionId)
                .With("CurrentOffset", connectionState.LastAckedOffset + connectionState.ProcessedTasks.size());
        }
    }

    static i64 GetRequiredMemory(const TInputMessage& input)
    {
        return GetTransferMemory(input, input.ByteSize, GetTransferKeyBytes(input.Key), TPushBudget::GetRecordSize(input));
    }

    static void HoldGrantUntilRequestRelease(TSharedRef* attachment, const std::shared_ptr<TGrant>& grant)
    {
        // The RPC context owns an immutable copy of the message in addition to this attachment.
        *attachment = TSharedRef(TRef(*attachment), MakeSharedRangeHolder(*attachment, grant));
    }
};

////////////////////////////////////////////////////////////////////////////////

IMessageServicePtr CreateMessageService(
    IInputManagerPtr inputManager,
    IJobDirectoryPtr jobDirectory,
    IAuthenticatorPtr authenticator,
    TStreamSpecStoragePtr streamSpecStorage,
    IInvokerPtr invoker)
{
    auto service = New<TMessageService>(
        std::move(inputManager),
        std::move(jobDirectory),
        std::move(authenticator),
        std::move(streamSpecStorage),
        std::move(invoker));
    service->Init();
    return service;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
