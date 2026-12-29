#include "message_distributor_detail.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/message_batch.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/common/worker/message_id_batch.h>

#include <yt/yt/flow/library/cpp/misc/prefetch.h>

#include <library/cpp/iterator/zip.h>

#include <algorithm>

namespace NYT::NFlow::NWorker {

using namespace NThreading;
using namespace NConcurrency;
using namespace NRpc;
using namespace NProfiling;

using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

// Small, because the pool wakes another thread only when a busy one comes back for a task.
constexpr i64 TaskRouteBatchSize = 128;

////////////////////////////////////////////////////////////////////////////////

TTimestampStatisticsGuard::TTimestampStatisticsGuard(
    TTimestampStatisticsWithLockPtr&& statistics,
    const TTimestampStatisticsRegistrationInfo& registrationInfo)
    : Statistics_(std::move(statistics))
    , Info_(registrationInfo)
{
    auto guard = Guard(Statistics_->Lock);
    Statistics_->Statistics.RegisterMessage(Info_);
}

TTimestampStatisticsGuard::~TTimestampStatisticsGuard()
{
    if (Statistics_) {
        auto guard = Guard(Statistics_->Lock);
        Statistics_->Statistics.UnregisterMessage(Info_);
    }
}

////////////////////////////////////////////////////////////////////////////////

struct TDistributorPerStreamSensors
{
    using TKey = TStreamId;

    TProfiler Profiler;
    TStreamId StreamId;

    TProfiler LocalProfiler = Profiler.WithTag("stream_id", StreamId.Underlying());
    TCounter MultipartPushCounter = Profiler
        .WithRequiredTag("stream_id", StreamId.Underlying())
        .Counter("/multipart_push_count");
    TCounter RetransmitCounter = LocalProfiler.Counter("/retransmit_count");
    TEventTimer AcceptedTimer = LocalProfiler.Timer("/message_accepted_time");
    TEventTimer ProcessingFinishedTimer = LocalProfiler.Timer("/message_processing_finished_time");
};

////////////////////////////////////////////////////////////////////////////////

const TRoutedTask::TTransferSize& TRoutedTask::GetTransferSize() const
{
    if (!Size.Wire) {
        const auto wireSize = TPushBudget::GetRecordSize(*Task.Message);
        Size = {
            .Wire = wireSize,
            .Memory = GetTransferMemory(*Task.Message, Task.Message->ByteSize, Size.Memory, wireSize),
        };
    }
    return Size;
}

i64 TRoutedTask::GetMinBatchBytes() const
{
    return std::max(GetTransferSize().Wire, Task.Message->ByteSize);
}

TTaskKey TRoutedTask::GetPriority(const TStreamOrderingParams& params, TSystemTimestamp staleBound) const
{
    return {
        MakeOrderingKey(Task.Message->AlignmentTimestamp, Task.Message->SystemTimestamp, params, staleBound),
        Task.Id,
    };
}

////////////////////////////////////////////////////////////////////////////////

TMessageDistributor::TDestinationWorkerState::TDestinationWorkerState(TWorkerConnectionPtr connection)
    : Connection(std::move(connection))
{ }

////////////////////////////////////////////////////////////////////////////////

TMessageDistributor::TDestinationJobState::TDestinationJobState(i64 routingGateGeneration)
    : RoutingGateGeneration(routingGateGeneration)
{ }

////////////////////////////////////////////////////////////////////////////////

TWorkerConnection::TSentBatch::TSentBatch(
    std::deque<TRoutedTask>&& tasks,
    const TJobDirectorySnapshotPtr& routingSnapshot)
    : Tasks(std::move(tasks))
    , RoutingSnapshot(routingSnapshot)
{ }

////////////////////////////////////////////////////////////////////////////////

TWorkerConnection::TJobState::TStreamQueuedState::TStreamQueuedState()
    : Thinner(New<TExponentialThinner>())
{ }

void TWorkerConnection::TJobState::ResetAccepted() noexcept
{
    if (AcceptedCounts.empty()) {
        return;
    }

    for (auto& [_, info] : MessageIdToTaskInfo) {
        if (!info.Accepted) {
            continue;
        }

        const auto& task = info.Accepted.value().Task;
        auto& state = QueuedTasks[task.Message->StreamId];
        state.Thinner->Insert(task.GetKey(), InflatedByteSize(task.Message->ByteSize));
        auto result = state.Tasks.insert(std::move(info.Accepted));

        YT_VERIFY(result.inserted);

        info.Position = result.position;
    }
    AcceptedCounts.clear();
}

////////////////////////////////////////////////////////////////////////////////

TWorkerConnection::TWorkerConnection(
    TMessageDistributorStatePtr state,
    IChannelPtr channel,
    const std::string& workerAddress,
    TStreamSpecStoragePtr streamSpecStorage,
    IInvokerPtr serializedInvoker,
    IInvokerPtr poolInvoker,
    const TSensorsOwner& sensorsOwner,
    IChannelFactoryPtr channelFactory)
    : Logger(WorkerLogger()
            .WithTag("Component", "DistributorWorkerConnection")
            .WithTag("DestinationWorker", workerAddress))
    , State_(std::move(state))
    , DistributorSensorsOwner_(sensorsOwner)
    , StreamSpecStorage_(std::move(streamSpecStorage))
    , SerializedInvoker_(std::move(serializedInvoker))
    , PoolInvoker_(std::move(poolInvoker))
    , ParallelSender_(std::move(channel), std::move(channelFactory), State_->PushBytes, State_->PushSlots, sensorsOwner, workerAddress)
    , WorkerAddress_(workerAddress)
    , BatchDuration_(TDuration::Seconds(1))
    , BatchLimiter_(0, 0)
    , PushMessagesTimeoutCounter_(DistributorSensorsOwner_.GetCounter("/push_messages_timeout_count"))
{ }

TWorkerConnection::~TWorkerConnection()
{
    SetGrantError(false);
    CancelableContext_->Cancel(TError(NYT::EErrorCode::Canceled, "WorkerConnection is destroying"));
}

void TWorkerConnection::Stop(bool checkJobsStopped) noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();
    CancelableContext_->Cancel(TError(NYT::EErrorCode::Canceled, "WorkerConnection is stopped"));
    UpdateTransferError({});
    if (checkJobsStopped) {
        SerializedInvoker_->Invoke(BIND(&TWorkerConnection::CheckJobsStopped, MakeStrong(this)));
    }
}

TFuture<std::vector<TTask>> TWorkerConnection::StopJob(const TJobId& jobId) noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();
    return BIND(&TWorkerConnection::DoStopJob, MakeStrong(this), jobId).AsyncVia(SerializedInvoker_).Run();
}

void TWorkerConnection::Start() noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    SerializedInvoker_->Invoke(BIND(&TWorkerConnection::PushMessagesUntilCanceled, MakeStrong(this)));
}

void TWorkerConnection::Send(std::deque<TRoutedTask> tasks, const TJobDirectorySnapshotPtr& routingSnapshot) noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    bool sentTasksWasEmpty = false;

    {
        auto guard = Guard(SentTasksLock_);
        sentTasksWasEmpty = SentTasks_.empty();
        SentTasks_.emplace_back(std::move(tasks), routingSnapshot);
    }

    // SerializedInvoker adds new scheduled task to underlying thread pool only when previous task is completed.
    // That's why, if the underlying thread pool is overloaded, it works extremely poorly when one serialized invoker
    // contains a lot of light DoSend tasks and other serialized invokers contain heavy DoRequest tasks.
    if (sentTasksWasEmpty) {
        // This simple task will be finished before any task that is scheduled later.
        SerializedInvoker_->Invoke(BIND(&TWorkerConnection::DoSend, MakeStrong(this)));
    }
}

void TWorkerConnection::Reconfigure(const TDynamicMessageDistributorSpecPtr& dynamicSpec) noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    SerializedInvoker_->Invoke(BIND(&TWorkerConnection::DoReconfigure, MakeWeak(this), dynamicSpec));
}

std::vector<TTask> TWorkerConnection::DoStopJob(const TJobId& jobId) noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    TForbidContextSwitchGuard contextSwitchGuard;

    YT_TLOG_DEBUG("Stopping job in worker connection")
        .With("JobId", jobId);

    std::vector<TTask> tasks;

    Grants_.RemoveJob(jobId);
    const auto it = JobStates_.find(jobId);
    if (it == JobStates_.end()) {
        return tasks;
    }
    it->second.ResetAccepted();
    for (auto& [streamId, streamTasks] : it->second.QueuedTasks) {
        while (!streamTasks.Tasks.empty()) {
            auto node = streamTasks.Tasks.extract(streamTasks.Tasks.begin());
            tasks.emplace_back(std::move(node.value().Task));
        }
    }
    // Thinner is destroyed here with all elements.
    JobStates_.erase(it);
    ForgetFailedTransferJob(jobId);

    return tasks;
}

void TWorkerConnection::CheckJobsStopped() noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    if (!JobStates_.empty()) {
        YT_TLOG_FATAL("Some job states of connection are not stopped before stopping connection")
            .With("ExampleJobId", JobStates_.begin()->first);
    }
}

void TWorkerConnection::Reset() noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    TForbidContextSwitchGuard contextSwitchGuard;

    YT_VERIFY(ConnectionId_.has_value());

    YT_TLOG_DEBUG("Resetting connection")
        .With("ConnectionId", ConnectionId_);

    for (auto& [jobId, jobState] : JobStates_) {
        jobState.ResetAccepted();
    }

    ConnectionId_.reset();
    Offset_ = 0;
}

void TWorkerConnection::PushMessagesUntilCanceled()
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);

    while (!CancelableContext_->IsCanceled()) {
        try {
            const auto startTime = TInstant::Now();
            const bool fullAndSuccessful = DoRequest();
            if (!fullAndSuccessful) {
                const auto deadline = std::max(startTime + BatchDuration_, NextDataRetry_);
                auto delayedFuture = TDelayedExecutor::MakeDelayed(deadline - TInstant::Now());
                CancelableContext_->PropagateTo(delayedFuture);
                WaitUntilSet(delayedFuture);
            }
        } catch (const std::exception& ex) {
            YT_TLOG_FATAL("Unexpected exception in worker connection")
                .With(ex);
        }
    }
}

void TWorkerConnection::DoSend() noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    TForbidContextSwitchGuard contextSwitchGuard;

    std::vector<TSentBatch> batches;

    {
        auto guard = Guard(SentTasksLock_);
        std::swap(batches, SentTasks_);
    }

    for (auto& batch : batches) {
        for (auto& task : batch.Tasks) {
            const auto taskKey = task.Task.GetKey();
            auto [jobIt, jobInserted] = JobStates_.try_emplace(task.DestinationJobId);
            auto& jobState = jobIt->second;
            if (jobInserted) {
                jobState.InputStreamOrder = batch.RoutingSnapshot->GetInputStreamOrder(task.Task.ComputationId);
            }

            auto [it, wasEmplaced] = jobState.MessageIdToTaskInfo.try_emplace(task.Task.Message->MessageId);
            auto& info = it->second;
            const auto& streamId = task.Task.Message->StreamId;
            if (!wasEmplaced) {
                // A duplicate can only come from a dead source job's successor replaying its output (from
                // the OutputStore, or recomputed for swift computations). The successor's copy replaces the
                // predecessor's, together with its source job and callback, and takes the successor's
                // position: the predecessor's tasks are no longer sent, and the replay order must hold.
                const auto& predecessor = info.Accepted ? info.Accepted.value() : *info.Position;

                YT_VERIFY(predecessor.Task.Message->StreamId == streamId);
                YT_TLOG_FATAL_IF(
                    State_->JobDirectory->GetSnapshot()->IsJobAlive(predecessor.Task.SourceJobId),
                    "Duplicate message has a surviving copy from a live source job")
                    .With("MessageId", task.Task.Message->MessageId)
                    .With("DestinationJobId", task.DestinationJobId)
                    .With("ArrivingSourceJobId", task.Task.SourceJobId)
                    .With("SurvivingSourceJobId", predecessor.Task.SourceJobId)
                    .With("SourceJobIdsEqual", task.Task.SourceJobId == predecessor.Task.SourceJobId);

                if (info.Accepted) {
                    // Reset and StopJob will reinsert the successor at its new position.
                    std::swap(info.Accepted.value(), task);
                    continue;
                }

                auto& queued = GetOrCrash(jobState.QueuedTasks, streamId);
                queued.Thinner->Erase(predecessor.Task.GetKey());
                queued.Tasks.erase(info.Position);
            }

            auto& state = jobState.QueuedTasks[streamId];
            // Thin in inflated bytes so the offered per-stream limit matches the input buffer accounting.
            state.Thinner->Insert(taskKey, InflatedByteSize(task.Task.Message->ByteSize));
            auto previousSize = state.Tasks.size();
            info.Position = state.Tasks.insert(state.Tasks.end(), std::move(task));

            YT_VERIFY(state.Tasks.size() == previousSize + 1);
        }
    }
}

void TWorkerConnection::DoReconfigure(const TDynamicMessageDistributorSpecPtr& dynamicSpec) noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    BatchLimiter_ = TBatchLimiter(dynamicSpec->SendQueueMaxRowsPerBatch, dynamicSpec->SendQueueMaxBytesPerBatch);
    BatchDuration_ = dynamicSpec->SendQueueBatchDuration;
}

bool TWorkerConnection::TryDecodeGrants(TRange<TSharedRef> attachments)
{
    try {
        Grants_.Decode(attachments);
    } catch (const std::exception& ex) {
        YT_TLOG_ERROR("Invalid PushMessages connection grants")
            .With(ex);

        SetGrantError(true);
        return false;
    }

    SetGrantError(false);
    return true;
}

void TWorkerConnection::SetGrantError(bool failed)
{
    if (HasGrantError_ != failed) {
        HasGrantError_ = failed;
        State_->OnGrantErrorChanged(failed);
    }
}

struct TWorkerConnection::TStreamPlan
{
    TJobId JobId;
    TJobState::TStreamQueuedState* State = nullptr;
    i64* Limit = nullptr;
    TTransferCursor Cursor;
    TTaskKey First;
    TTaskKey Last;
    i64 TailMemory = 0;
};

void TWorkerConnection::RequestTransferMemory(
    std::vector<TStreamPlan>* plans,
    const TOrderingTimestampBiases& ordering,
    TInstant now,
    i64 window,
    int recordLimit,
    bool carry)
{
    std::vector<TStreamPlan*> ready;
    std::vector<TStreamPlan*> waiting;
    i64 largestReady = 0;
    i64 largestWaiting = 0;
    for (auto& plan : *plans) {
        auto& cursor = plan.Cursor;
        auto* offer = cursor.Offer;
        if (!carry) {
            cursor.Next = cursor.AfterFirst;
            offer->clear_carried_memory();
            offer->clear_carried_inflated_bytes();
        }
        offer->set_requested_memory(offer->carried_memory());
        auto& state = *plan.State;
        const auto granted = std::exchange(state.MemoryLimit, 0);
        state.ExclusiveId.reset();
        if (cursor.Next == state.Tasks.end()) {
            state.RequestedHeadId.reset();
            continue;
        }

        const auto& head = *cursor.Next;
        const auto memory = head.GetTransferSize().Memory;
        const auto inflated = InflatedByteSize(head.Task.Message->ByteSize);
        offer->set_head_id(head.Task.Id);
        offer->set_head_memory(memory);
        offer->set_head_batch_bytes(head.GetMinBatchBytes());
        offer->set_head_inflated_bytes(inflated);
        if (state.RequestedHeadId == head.Task.Id && cursor.Next == state.Tasks.begin() && granted < memory) {
            largestWaiting = std::max(largestWaiting, memory);
            waiting.push_back(&plan);
            continue;
        }

        state.RequestedHeadId.reset();
        const auto& params = GetOrDefault(ordering.Params, std::pair(head.Task.Message->StreamId, head.Task.ComputationId));
        const auto staleBound = GetStaleInputBoostBound(now, params.StaleInputBoostAge);
        plan.First = head.GetPriority(params, staleBound);
        plan.Last = state.Tasks.rbegin()->GetPriority(params, staleBound);
        const auto tail = cursor.OfferedInflatedBytes - offer->carried_inflated_bytes() - inflated;
        plan.TailMemory = std::min<__int128>(window, static_cast<__int128>(tail) * memory / inflated);
        largestReady = std::max(largestReady, memory);
        ready.push_back(&plan);
    }

    // A denied head must not consume the window of unrelated inputs.
    std::ranges::sort(ready, {}, &TStreamPlan::First);
    if (!waiting.empty()) {
        std::rotate(waiting.begin(), waiting.begin() + Attempt_ % waiting.size(), waiting.end());
    }
    auto requestHeads = [window, recordLimit] (const auto& group, i64 largest) {
        i64 remaining = std::min<__int128>(window, static_cast<__int128>(recordLimit) * largest);
        for (auto* plan : group) {
            if (remaining <= 0) {
                break;
            }
            auto* offer = plan->Cursor.Offer;
            offer->set_requested_memory(offer->requested_memory() + offer->head_memory());
            plan->State->RequestedHeadId = offer->head_id();
            remaining -= offer->head_memory();
        }
        return remaining;
    };
    requestHeads(waiting, largestWaiting);
    auto remaining = requestHeads(ready, largestReady);
    if (remaining <= 0) {
        return;
    }

    // Allow one extra record to discover the group boundary in #SelectTasksToSend().
    i64 boundary = 0;
    i64 total = 0;
    for (const auto* plan : ready) {
        total += plan->TailMemory;
        if (plan->TailMemory > 0) {
            boundary = std::max(boundary, plan->Cursor.Offer->head_memory());
        }
    }
    remaining += boundary;
    for (ssize_t index = 0; index < std::ssize(ready) && total > 0 && remaining > 0; ++index) {
        auto* plan = ready[index];
        auto* offer = plan->Cursor.Offer;
        auto bytes = plan->TailMemory;
        if (total > remaining) {
            if (index + 1 == std::ssize(ready) || plan->Last < ready[index + 1]->First) {
                bytes = std::min(bytes, remaining);
            } else {
                bytes = static_cast<__int128>(bytes) * remaining / total;
            }
        }
        offer->set_requested_memory(offer->requested_memory() + bytes);
        total -= plan->TailMemory;
        remaining -= bytes;
    }
}

bool TWorkerConnection::DoRequest()
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);

    auto dynamicSpec = State_->DynamicPipelineSpec.Acquire()->MessageDistributor;
    auto orderingTimestampBiases = State_->GetOrderingTimestampBiases();

    const int maxParallelPushes = dynamicSpec->MaxParallelPushes;
    const bool parallel = maxParallelPushes > 1 && dynamicSpec->CompressionCodec == NCompression::ECodec::None;
    if (!parallel) {
        RetryRecordLimit_ = MaxPushRecords;
        if (ParallelSender_.GetGrantedRecords()) {
            // Return the previous transfer reservation before using ordinary priority credit.
            Grants_.Clear();
        }
    }
    TPushBudget budget{
        .Limit = ParallelSender_.GetGrantedBytes(),
        .RecordLimit = std::min(ParallelSender_.GetGrantedRecords(), RetryRecordLimit_),
        // Every part must still fit if a concurrent reconfiguration lowers the worker budget to its minimum.
        .MaxPartSize = std::min<i64>(dynamicSpec->MaxInFlightBytesPerConnection, MaxPushPartSize),
    };
    // After a miss, require 32 times the wasted wire budget in successful pushes
    // before speculating again. Polls and declined batches cannot shorten the backoff.
    constexpr int LookaheadRetryFactor = 32;
    auto prepared = std::move(Lookahead_);
    bool matches = false;
    std::unique_ptr<TLookahead> next;
    std::deque<TPushPart> parts;
    std::deque<TPushPart> nextParts;
    auto req = ParallelSender_.PushMessages(parallel ? maxParallelPushes : 0);
    req->set_attempt(++Attempt_);
    if (parallel) {
        req->set_requested_bytes(0);
        req->set_requested_records(std::clamp<i64>(dynamicSpec->SendQueueMaxRowsPerBatch, 1, MaxPushRecords));
    }
    req->SetRequestHeavy(true);
    req->SetRequestCodec(dynamicSpec->CompressionCodec);
    req->SetTimeout(dynamicSpec->PushMessagesTimeout);
    if (ConnectionId_) {
        ToProto(req->mutable_connection_id(), ConnectionId_.value());
    }
    req->set_committed_offset(Offset_);
    req->set_max_processed_batch_size(dynamicSpec->MaxProcessedBatchSize);

    bool batchIsFull = false;
    // Identify tasks by message ID across yields, including replacement by a successor job.
    std::deque<std::pair<TJobId, TMessageId>> sentTaskInfos;
    std::optional<i64> sourceLayoutVersion;
    TInstant sourceLayoutObservedAt;
    // Receivers validate source jobs against the layout, so nothing is sent before the first one.
    if (const auto snapshot = State_->JobDirectory->GetSnapshot(); snapshot->GetLayoutVersion()) {
        sourceLayoutVersion = snapshot->GetLayoutVersion()->Underlying();
        sourceLayoutObservedAt = snapshot->GetLayoutObservedAt();

        struct TSourceInfo
        {
            bool Alive = false;
            const NProto::TReqPushMessages::TJobData* LastDestination = nullptr;
            int Index = -1;
        };

        absl::flat_hash_map<TJobId, TSourceInfo, ::THash<TJobId>> sourceInfos;
        auto getSourceInfo = [&] (TJobId sourceJobId) -> TSourceInfo& {
            auto [it, inserted] = sourceInfos.try_emplace(sourceJobId);
            if (inserted) {
                it->second.Alive = snapshot->IsJobAlive(sourceJobId);
            }

            return it->second;
        };

        TBatchLimiter batchTotalLimiter = BatchLimiter_;

        const auto streamSpecs = StreamSpecStorage_->GetStreamSpecs();

        std::vector<TStreamPlan> transfers;
        i64 offeredBytes = 0;
        i64 offeredRecords = 0;
        i64 largestHead = 0;
        i64 smallestHead = MaxPushBytes;
        i64 requestedBytes = std::clamp<i64>(dynamicSpec->SendQueueMaxBytesPerBatch, 1, MaxPushBytes);
        for (auto& [jobId, jobState] : JobStates_) {
            NProto::TReqPushMessages::TJobData* jobData = nullptr;
            for (auto& [streamId, state] : jobState.QueuedTasks) {
                if (state.Tasks.empty()) {
                    continue; // Do not send empty offers.
                }
                if (!jobData) {
                    jobData = req->add_jobs();
                    ToProto(jobData->mutable_job_id(), jobId);
                }
                if (parallel) {
                    const auto headBytes = state.Tasks.begin()->GetMinBatchBytes();
                    largestHead = std::max(largestHead, headBytes);
                    smallestHead = std::min(smallestHead, headBytes);
                    offeredRecords += std::ssize(state.Tasks);
                    requestedBytes = std::max(requestedBytes, largestHead);
                    req->set_requested_bytes(requestedBytes);
                }
                auto* offer = jobData->add_offers();
                offer->set_stream_spec_id(ToProto(streamSpecs->GetLastSpecId(streamId)));
                if (parallel) {
                    auto* job = Grants_.FindJob(jobId);
                    auto* limit = job ? job->Find(streamId) : nullptr;
                    const bool fresh = state.MemoryAttempt == Attempt_;
                    transfers.push_back(TStreamPlan{
                        .JobId = jobId,
                        .State = &state,
                        .Limit = limit,
                        .Cursor = {
                            .Offer = offer,
                            .AfterFirst = state.Tasks.begin(),
                            .Next = state.Tasks.begin(),
                            .Remaining = fresh ? state.MemoryLimit : 0,
                            .ExclusiveId = fresh ? state.ExclusiveId : std::nullopt,
                            .Revalidate = prepared != nullptr,
                        },
                    });
                }
                const auto before = offeredBytes;
                for (const auto& [minOrderTimestamp, inflatedByteSize] : state.Thinner->GetThinnedBuckets()) {
                    offer->add_min_order_timestamps(ToProto(minOrderTimestamp));
                    offer->add_inflated_byte_sizes(inflatedByteSize);
                    offeredBytes += inflatedByteSize;
                }
                if (parallel) {
                    transfers.back().Cursor.OfferedInflatedBytes = offeredBytes - before;
                }
            }
        }

        const bool allowLookahead = parallel && LookaheadRetryBytes_ == 0 && RetryRecordLimit_ == MaxPushRecords;
        if (allowLookahead && largestHead <= requestedBytes / 2 &&
            requestedBytes / 2 / maxParallelPushes >= dynamicSpec->PushPartSize &&
            req->requested_records() / 2 >= maxParallelPushes &&
            (offeredBytes >= requestedBytes || offeredRecords >= req->requested_records()))
        {
            req->set_request_lookahead(true);
        }

        matches = prepared && allowLookahead && budget.Limit > 0 &&
            prepared->Spec == dynamicSpec && prepared->StreamSpecs == streamSpecs &&
            prepared->Request->attempt() == Attempt_ &&
            prepared->Request->source_layout_version() == *sourceLayoutVersion &&
            FromProto<TGuid>(prepared->Request->connection_id()) == ConnectionId_;
        const bool selectNext = req->request_lookahead() && ParallelSender_.HasLookahead() &&
            budget.Limit == requestedBytes / 2 && budget.RecordLimit == req->requested_records() / 2;
        TPushBudget nextBudget = budget;
        auto queuedTaskIterateFunction = [&] (TConnectionGrants* grants, auto&& callback) {
            if (parallel) {
                for (auto& plan : transfers) {
                    callback(plan.JobId, plan.State->Tasks, plan.Limit, &plan.Cursor);
                }
                return;
            }
            for (auto& [jobId, jobState] : JobStates_) {
                if (auto* job = grants->FindJob(jobId)) {
                    for (auto& [streamId, state] : jobState.QueuedTasks) {
                        callback(jobId, state.Tasks, job->Find(streamId));
                    }
                }
            }
        };

        // These pointers are used only for synchronous request assembly.
        struct TSelection
        {
            std::vector<const TRoutedTask*> Tasks;
            i64 Bytes = 0;
        };

        absl::flat_hash_map<TJobId, TSelection, ::THash<TJobId>> jobIdToTasks;
        absl::flat_hash_map<TJobId, TSelection, ::THash<TJobId>> nextTasks;
        auto selectedCallback = [&] (const TJobId& jobId, const TRoutedTask& task) {
            bool second = nextBudget.RecordCount > 0;
            auto& selection = (second ? nextTasks : jobIdToTasks)[jobId];
            selection.Tasks.push_back(&task);

            if (parallel) {
                selection.Bytes += task.GetTransferSize().Wire;
            }
        };

        const auto selectionTime = TInstant::Now();
        if (!prepared || matches) {
            batchIsFull = SelectTasksToSend(
                queuedTaskIterateFunction,
                orderingTimestampBiases->Params,
                selectionTime,
                &Grants_,
                batchTotalLimiter,
                selectedCallback,
                parallel ? &budget : nullptr,
                selectNext ? &nextBudget : nullptr);
        }

        // In addition to ordinary packing gaps allow an extra partial part at each large job boundary.
        auto getPartSize = [&] (const TPushBudget& group) {
            const auto minPartSize = (group.Used + MaxPushParts / 4 - 1) / (MaxPushParts / 4);
            return std::clamp<i64>(dynamicSpec->PushPartSize, minPartSize, std::max(minPartSize, group.MaxPartSize));
        };
        bool mixedPart = false;
        auto appendPart = [&] (
            std::deque<TPushPart>* group,
            i64 partSize,
            const TRoutedTask* task,
            int index,
            i64 firstRecordBytes) {
            const auto& transferSize = task->GetTransferSize();
            const i64 size = transferSize.Wire - TMessageBatchSerializer::GetHeaderSize();
            if (group->empty() || group->back().Serializer.GetByteSize() + (firstRecordBytes ? firstRecordBytes : size) > partSize) {
                group->push_back({index, TMessageBatchSerializer(streamSpecs)});
            } else if (firstRecordBytes) {
                mixedPart = true;
            }
            group->back().MemorySize += transferSize.Memory;
            group->back().Serializer.AddMessage(task->Task.Message, size);
        };

        const auto partSize = getPartSize(budget);
        int matchedJobs = 0;
        // Emit messages in the request's job order; the serializer owns the wire layout.
        Grants_.Clear();
        TMessageBatchSerializer batchSerializer(streamSpecs);
        std::vector<const TRoutedTask*> staleTasks;
        for (auto& jobData : *req->mutable_jobs()) {
            auto jobId = FromProto<TJobId>(jobData.job_id());
            Grants_.AddJob(jobId, GetOrCrash(JobStates_, jobId).InputStreamOrder);
            auto tasksIt = jobIdToTasks.find(jobId);
            if (tasksIt == jobIdToTasks.end()) {
                continue;
            }
            const auto firstTaskIndex = std::ssize(sentTaskInfos);
            TJobId previousSourceJobId;
            bool sourceAlive = false;
            int sourceIndex = -1;
            MakePrefetcher()
                .Add([] (const TRoutedTask* task) {
                    Y_PREFETCH_READ(task, 3);
                })
                .Add([] (const TRoutedTask* task) {
                    Y_PREFETCH_READ(task->Task.Message.Get(), 3);
                })
                .ForEach(tasksIt->second.Tasks, [&] (const TRoutedTask* task) {
                    const auto sourceJobId = task->Task.SourceJobId;
                    if (sourceJobId != previousSourceJobId) {
                        auto& sourceInfo = getSourceInfo(sourceJobId);
                        if (sourceInfo.Alive && sourceInfo.LastDestination != &jobData) {
                            sourceInfo.Index = jobData.source_job_ids_size() / 2;
                            jobData.add_source_job_ids(sourceJobId.Underlying().Parts64[0]);
                            jobData.add_source_job_ids(sourceJobId.Underlying().Parts64[1]);
                            sourceInfo.LastDestination = &jobData;
                        }

                        sourceAlive = sourceInfo.Alive;
                        sourceIndex = sourceInfo.Index;
                        previousSourceJobId = sourceJobId;
                    }

                    // The successor of a dead source job replays its unacknowledged output.
                    if (!sourceAlive) {
                        staleTasks.push_back(task);
                        return;
                    }

                    auto& runIndexes = *jobData.mutable_source_run_indexes();
                    auto& runLengths = *jobData.mutable_source_run_lengths();
                    if (!runIndexes.empty() && runIndexes[runIndexes.size() - 1] == sourceIndex) {
                        ++runLengths[runLengths.size() - 1];
                    } else {
                        runIndexes.Add(sourceIndex);
                        runLengths.Add(1);
                    }

                    if (parallel) {
                        jobData.add_memory_sizes(task->GetTransferSize().Memory);
                    }
                    if (prepared) {
                        // A replay can retain its message ID while replacing the task and its source.
                        matches = matches && sentTaskInfos.size() < prepared->TaskIds.size() &&
                            prepared->TaskIds[sentTaskInfos.size()] == task->Task.Id;
                    } else if (parallel) {
                        auto firstRecordBytes = std::ssize(sentTaskInfos) == firstTaskIndex ? tasksIt->second.Bytes : 0;
                        appendPart(&parts, partSize, task, sentTaskInfos.size(), firstRecordBytes);
                    } else {
                        batchSerializer.AddMessage(task->Task.Message);
                    }
                    sentTaskInfos.emplace_back(jobId, task->Task.Message->MessageId);
                });
            jobData.set_message_count(std::ssize(sentTaskInfos) - firstTaskIndex);
            if (matches && jobData.message_count()) {
                const auto& expected = *prepared->Request;
                matches = matchedJobs < expected.jobs_size() &&
                    FromProto<TJobId>(expected.jobs(matchedJobs).job_id()) == jobId &&
                    expected.jobs(matchedJobs).message_count() == jobData.message_count();
                ++matchedJobs;
            }
        }

        if (prepared) {
            matches = matches && std::ranges::none_of(transfers, [] (const auto& entry) {
                return entry.Cursor.Missing;
            }) &&
                matchedJobs == prepared->Request->jobs_size() && sentTaskInfos.size() == prepared->TaskIds.size() && staleTasks.empty();
            staleTasks.clear();
        }

        // Staging borrows only the residual stream limits for planning. It never advances the live queue.
        if (nextBudget.Full && !mixedPart && staleTasks.empty() && (matches || parts.size() > 1)) {
            next = std::make_unique<TLookahead>();
            next->Request = ParallelSender_.PushMessages(maxParallelPushes);
            next->Spec = dynamicSpec;
            next->StreamSpecs = streamSpecs;
            next->TaskIds.reserve(nextBudget.RecordCount);
            next->Bytes = nextBudget.Used;
            auto& plan = *next->Request;
            *plan.mutable_connection_id() = req->connection_id();
            plan.set_attempt(Attempt_ + 1);
            plan.set_source_layout_version(*sourceLayoutVersion);

            const auto nextPartSize = getPartSize(nextBudget);
            for (const auto& jobData : req->jobs()) {
                auto it = nextTasks.find(FromProto<TJobId>(jobData.job_id()));
                if (it == nextTasks.end()) {
                    continue;
                }

                const auto& selection = it->second;
                auto* job = plan.add_jobs();
                *job->mutable_job_id() = jobData.job_id();
                job->set_message_count(selection.Tasks.size());
                auto firstRecordBytes = selection.Bytes;
                for (const auto* task : selection.Tasks) {
                    if (!getSourceInfo(task->Task.SourceJobId).Alive) {
                        break;
                    }
                    appendPart(&nextParts, nextPartSize, task, next->TaskIds.size(), firstRecordBytes);
                    firstRecordBytes = 0;
                    next->TaskIds.push_back(task->Task.Id);
                }
            }

            // Parts crossing job boundaries cannot be assigned a single per-job channel limit.
            if (mixedPart || nextParts.size() < 2 || std::ssize(nextParts) > MaxPushParts ||
                std::ssize(next->TaskIds) != nextBudget.RecordCount)
            {
                next.reset();
                nextParts.clear();
            }
        }

        if (parallel) {
            const auto records = std::min<i64>(req->requested_records(), requestedBytes / smallestHead + 1);
            const auto window = requestedBytes + InputMessageExtraTechnicalMemoryCost * records;
            RequestTransferMemory(
                &transfers,
                *orderingTimestampBiases,
                selectionTime,
                next ? window : 2 * window,
                next ? req->requested_records() / 2 : req->requested_records(),
                next != nullptr);
        }

        if (!sentTaskInfos.empty()) {
            req->set_source_layout_version(*sourceLayoutVersion);
        }

        if (!parallel && !prepared) {
            req->Attachments().push_back(batchSerializer.Finish());
        }

        for (const auto* task : staleTasks) {
            YT_TLOG_DEBUG("MessageLifeCycle.Distributor: message was dropped because source job has been removed")
                .With("MessageId", task->Task.Message->MessageId)
                .With("JobId", task->Task.SourceJobId)
                .With("DestinationJobId", task->DestinationJobId);

            const auto jobIt = GetIteratorOrCrash(JobStates_, task->DestinationJobId);
            auto& jobState = jobIt->second;
            const auto streamIt = GetIteratorOrCrash(jobState.QueuedTasks, task->Task.Message->StreamId);
            auto& streamState = streamIt->second;
            const auto taskKey = task->Task.GetKey();

            streamState.Thinner->Erase(taskKey);
            auto info = GetIteratorOrCrash(jobState.MessageIdToTaskInfo, task->Task.Message->MessageId);
            streamState.Tasks.erase(info->second.Position);
            jobState.MessageIdToTaskInfo.erase(info);

            if (streamState.Tasks.empty()) {
                jobState.QueuedTasks.erase(streamIt);

                if (jobState.QueuedTasks.empty()) {
                    ForgetFailedTransferJob(jobIt->first);
                }
            }

            if (jobState.MessageIdToTaskInfo.empty()) {
                YT_VERIFY(jobState.AcceptedCounts.empty());

                Grants_.RemoveJob(jobIt->first);
                JobStates_.erase(jobIt);
            }
        }
    } else {
        Grants_.Clear();
    }

    if (prepared) {
        if (matches && ParallelSender_.GetGrantedBytes() > 0) {
            req->set_part_count(prepared->Request->part_count());
            DistributorSensorsOwner_.GetCounter("/lookahead_used_count").Increment();
        } else {
            // Consume the staged attempt without admitting any records. Preserve the offer rows
            // so that the response can still be decoded against the current stream order.
            DistributorSensorsOwner_.GetCounter("/lookahead_discarded_count").Increment();
            LookaheadRetryBytes_ = LookaheadRetryFactor * prepared->Bytes;
            next.reset();
            nextParts.clear();
            sentTaskInfos.clear();
            req->clear_request_lookahead();
            req->clear_source_layout_version();
            for (auto& job : *req->mutable_jobs()) {
                job.clear_message_count();
                job.clear_memory_sizes();
                for (auto& offer : *job.mutable_offers()) {
                    offer.clear_carried_memory();
                    offer.clear_carried_inflated_bytes();
                    offer.clear_exclusive_task_id();
                    offer.clear_requested_memory();
                    offer.clear_head_id();
                    offer.clear_head_memory();
                    offer.clear_head_batch_bytes();
                    offer.clear_head_inflated_bytes();
                }
                job.clear_source_job_ids();
                job.clear_source_run_indexes();
                job.clear_source_run_lengths();
            }
        }
        prepared.reset();
    }

    auto startParts = [&] (
        const TMessageServiceProxy::TReqPushMessagesPtr& request,
        std::deque<TPushPart>&& group,
        bool lookahead) {
        return ParallelSender_.Start(
            request,
            std::move(group),
            dynamicSpec,
            WorkerAddress_,
            PoolInvoker_,
            CancelableContext_,
            lookahead);
    };

    decltype(req->Invoke()) futureResponse;
    TInstant requestStarted;
    std::vector<TFuture<void>> nextFutures;
    // Some jobs may be stopped and tasks may be replaced during this yield.
    auto rspOrError = [&] () -> TErrorOr<TMessageServiceProxy::TRspPushMessagesPtr> {
        if (!parts.empty()) {
            auto futures = startParts(req, std::move(parts), /*lookahead*/ false);
            auto error = ParallelSender_.Finish(std::move(futures));
            if (!error.IsOK()) {
                return error;
            }
            if (!ParallelSender_.GetGrantedBytes()) {
                return TError("Staged push expired before admission");
            }
        }
        if (next) {
            req->set_use_lookahead(true);
        }
        requestStarted = TInstant::Now();
        futureResponse = req->Invoke();
        CancelableContext_->PropagateTo(futureResponse);
        if (next) {
            nextFutures = startParts(next->Request, std::move(nextParts), /*lookahead*/ true);
        }
        return WaitFor(futureResponse);
    }();

    auto finishRequest = [&] (bool success) {
        if (next) {
            auto error = ParallelSender_.Finish(std::move(nextFutures));
            if (!error.IsOK()) {
                if (!IsDiscardedLookahead(error)) {
                    YT_TLOG_ERROR("Failed to stage next push")
                        .With(error);

                    // On simultaneous failures, defer publication until the foreground jobs are checked.
                    if (success || !rspOrError.IsOK()) {
                        RecordTransferError(*next->Request, error, /*publish*/ success);
                    }
                }

                success = false;
            }
            if (success) {
                Lookahead_ = std::move(next);
            } else {
                // Skip a possibly partially staged attempt and poll for fresh limits.
                ++Attempt_;
                LookaheadRetryBytes_ = LookaheadRetryFactor * next->Bytes;
                DistributorSensorsOwner_.GetCounter("/lookahead_discarded_count").Increment();
            }
        }
        if (!success) {
            Grants_.Clear();
            ParallelSender_.ClearGrants();
        }
    };

    auto failRequest = [&] {
        if (parallel && !sentTaskInfos.empty() && !CancelableContext_->IsCanceled()) {
            DataRetryBackoff_.Next();
            NextDataRetry_ = TInstant::Now() + DataRetryBackoff_.GetBackoff();
        }
        finishRequest(/*success*/ false);
    };

    if (!rspOrError.IsOK()) {
        failRequest();

        YT_TLOG_ERROR("PushMessages request failed")
            .With(rspOrError);
        if (parallel && !sentTaskInfos.empty() && !CancelableContext_->IsCanceled()) {
            RecordTransferError(*req, rspOrError, /*publish*/ true);
            // A whole group can repeatedly outlive its grant even when every individual
            // RPC succeeds. A single record always uses the direct PushMessages path.
            RetryRecordLimit_ = std::max(1, static_cast<int>(sentTaskInfos.size()) / 2);
            if (!req->Attachments().empty()) {
                ParallelSender_.ResetChannel(WorkerAddress_, rspOrError);
            }
        }
        PushMessagesTimeoutCounter_.Increment();
        return false;
    }

    const auto requestFinishedInstant = TInstant::Now();

    const auto& rsp = rspOrError.Value();
    const auto& attachments = rsp->Attachments();
    if (!TryDecodeGrants(attachments)) {
        failRequest();
        return false;
    }
    if (parallel) {
        auto specs = StreamSpecStorage_->GetStreamSpecs();
        for (const auto& transfer : rsp->transfers()) {
            if (transfer.job_index() < 0 || transfer.job_index() >= req->jobs_size() || transfer.memory_size() <= 0) {
                failRequest();
                return false;
            }
            auto job = JobStates_.find(FromProto<TJobId>(req->jobs(transfer.job_index()).job_id()));
            if (job == JobStates_.end()) {
                continue;
            }
            auto streamId = specs->GetStreamId(FromProto<TStreamSpecId>(transfer.stream_spec_id()));
            auto it = job->second.QueuedTasks.find(streamId);
            if (it != job->second.QueuedTasks.end()) {
                auto& state = it->second;
                state.MemoryAttempt = Attempt_ + 1;
                state.MemoryLimit = transfer.memory_size();
                if (transfer.has_exclusive_task_id()) {
                    state.ExclusiveId = transfer.exclusive_task_id();
                }
            }
        }
    }
    ParallelSender_.OnResponse(*rsp, requestStarted, req->use_lookahead());

    // Polls carry no source layout on the wire, but their replies also report the receiver's progress.
    if (sourceLayoutVersion) {
        UpdateLayoutMismatch(
            *sourceLayoutVersion,
            sourceLayoutObservedAt,
            rsp->has_receiver_layout_version() ? std::optional(rsp->receiver_layout_version()) : std::nullopt,
            requestFinishedInstant);
    }

    const bool layoutMismatch = rsp->layout_mismatch();
    YT_TLOG_DEBUG_IF(layoutMismatch, "Receiver has not yet seen the source layout, messages will be resent")
        .With("SentMessagesCount", sentTaskInfos.size());

    bool connectionReset = rsp->reset();
    auto responseConnectionId = FromProto<TGuid>(rsp->connection_id());

    if (connectionReset) {
        YT_VERIFY(rsp->processed_jobs().empty());
        Reset();
        ConnectionId_ = responseConnectionId;
    }

    YT_VERIFY(Offset_ <= rsp->offset());
    Offset_ = rsp->offset();

    if (ConnectionId_) {
        YT_VERIFY(responseConnectionId == ConnectionId_);
    } else {
        ConnectionId_ = responseConnectionId;

        YT_TLOG_DEBUG("Initialized connection")
            .With("ConnectionId", ConnectionId_);
    }

    const TDistributorPerStreamSensors* lastSensors = nullptr;
    auto getSensors = [&] (const TStreamId& streamId) -> const TDistributorPerStreamSensors& {
        if (!lastSensors || lastSensors->StreamId != streamId) {
            lastSensors = &DistributorSensorsOwner_.Get<TDistributorPerStreamSensors>(streamId);
        }
        return *lastSensors;
    };

    const TDistributorPerStreamSensors* lastAccepted = nullptr;
    const TJobState* lastAcceptedJob = nullptr;
    THashSet<TStreamId> acceptedStreams;
    THashSet<std::pair<TJobId, TStreamId>> declinedStreams;
    std::vector<std::pair<TJobId, TStreamId>> acceptedPrefixes;
    std::vector<TExponentialThinnerPtr> retiredPrefixes;
    ssize_t nextIndex = DefaultPrefetchStride;
    for (const auto& [protoState, sentTaskInfo] : Zip(rsp->message_states(), sentTaskInfos)) {
        const auto& [jobId, messageId] = sentTaskInfo;

        const auto jobStateIt = JobStates_.find(jobId);
        if (nextIndex < std::ssize(sentTaskInfos) && jobStateIt != JobStates_.end()) {
            const auto& [nextJob, nextId] = sentTaskInfos[nextIndex];
            if (nextJob == jobId) {
                jobStateIt->second.MessageIdToTaskInfo.prefetch(nextId);
            }
        }
        ++nextIndex;

        if (jobStateIt == JobStates_.end()) {
            // Job probably was stopped.
            continue;
        }
        auto& jobState = jobStateIt->second;

        auto deliveryState = FromProto<EMessageDeliveryState>(protoState);

        auto& info = GetOrCrash(jobState.MessageIdToTaskInfo, messageId);
        YT_VERIFY(!info.Accepted);
        auto taskIt = info.Position;
        const auto& streamId = taskIt->Task.Message->StreamId;

        YT_TLOG_DEBUG("MessageLifeCycle.Distributor: message was pushed to destination worker")
            .With("MessageId", taskIt->Task.Message->MessageId)
            .With("DestinationJobId", jobId)
            .With("DeliveryState", deliveryState)
            .With("ConnectionId", ConnectionId_);

        switch (deliveryState) {
            case EMessageDeliveryState::Accepted: {
                const auto& sensors = getSensors(streamId);
                if (req->part_count() > 1 && lastAccepted != &sensors) {
                    lastAccepted = &sensors;
                    if (acceptedStreams.insert(streamId).second) {
                        sensors.MultipartPushCounter.Increment();
                    }
                }
                sensors.AcceptedTimer.Record(requestFinishedInstant - taskIt->Task.CreateTime);
                auto streamQueuedTasksIt = GetIteratorOrCrash(jobState.QueuedTasks, streamId);
                auto& queued = streamQueuedTasksIt->second;
                // A replay or a newly queued task can interrupt the accepted prefix during the RPC.
                if (taskIt == queued.Tasks.begin()) {
                    if (!queued.NeedsPrefixTrim) {
                        queued.NeedsPrefixTrim = true;
                        acceptedPrefixes.emplace_back(jobId, streamId);
                    }
                } else {
                    queued.Thinner->Erase(taskIt->Task.GetKey());
                }
                ++jobState.AcceptedCounts[streamId];
                info.Accepted = queued.Tasks.extract(taskIt);
                info.Position = {};
                if (queued.Tasks.empty()) {
                    retiredPrefixes.push_back(std::move(queued.Thinner));
                    jobState.QueuedTasks.erase(streamQueuedTasksIt);
                }

                if (FailedTransfers_ && lastAcceptedJob != &jobState) {
                    ForgetFailedTransferJob(jobId);
                    lastAcceptedJob = &jobState;
                }

                break;
            }
            case EMessageDeliveryState::Declined:
                // StopJob handles a removed destination. The next send revalidates the source.
                [[fallthrough]];
            case EMessageDeliveryState::CongestionDeclined: {
                if (parallel) {
                    declinedStreams.emplace(jobId, streamId);
                }
                getSensors(streamId).RetransmitCounter.Increment();
                break;
            }
            default:
                YT_ABORT();
        }
    }

    for (const auto& [jobId, streamId] : acceptedPrefixes) {
        auto& job = GetOrCrash(JobStates_, jobId);
        auto it = job.QueuedTasks.find(streamId);
        if (it != job.QueuedTasks.end()) {
            auto& queued = it->second;
            retiredPrefixes.push_back(queued.Thinner->ExtractBefore(queued.Tasks.begin()->Task.GetKey()));
            queued.NeedsPrefixTrim = false;
        }
    }

    if (!acceptedStreams.empty()) {
        DistributorSensorsOwner_.GetCounter("/multipart_push_count").Increment();
    }

    // Collect callbacks to fire after releasing the serialized invoker context.
    // Processed messages are grouped by job; all entries are implicitly ProcessingFinished.
    std::vector<TOnDistributedCallback> processedCallbacks;
    auto processedMessageIds = ParseMessageIdBatch(attachments[0]);
    processedCallbacks.reserve(processedMessageIds.size());

    for (const auto& jobProcessed : rsp->processed_jobs()) {
        const auto jobId = FromProto<TJobId>(jobProcessed.job_id());
        auto jobStateIt = JobStates_.find(jobId);

        for (int index = 0; index < jobProcessed.message_count(); ++index) {
            YT_VERIFY(!processedMessageIds.empty());
            const auto messageId = processedMessageIds.front();
            processedMessageIds.pop_front();

            if (jobStateIt == JobStates_.end()) {
                // Job probably was stopped.
                continue;
            }
            auto& jobState = jobStateIt->second;
            if (processedMessageIds.size() >= DefaultPrefetchStride) {
                jobState.MessageIdToTaskInfo.prefetch(processedMessageIds[DefaultPrefetchStride - 1]);
            }

            YT_TLOG_DEBUG("MessageLifeCycle.Distributor: message processing finished")
                .With("MessageId", messageId)
                .With("DestinationJobId", jobId)
                .With("ConnectionId", ConnectionId_);

            const auto taskIdIt = jobState.MessageIdToTaskInfo.find(messageId);
            if (taskIdIt == jobState.MessageIdToTaskInfo.end()) {
                // It is possible for message to be processed and to be absent from MessageIdToInFlightTasks map,
                // if PushMessages request timed-out and we rescheduled the message, but it was actually received
                // (for example during SIGSTOP in unstable test).
                // Message will be sent one more time, so just do nothing here.
                continue;
            }
            auto& info = taskIdIt->second;
            if (!info.Accepted) {
                // After a timeout, ProcessingFinished may precede Accepted. Retry the queued copy.
                continue;
            }

            auto& task = info.Accepted.value().Task;
            const auto& streamId = task.Message->StreamId;
            getSensors(streamId).ProcessingFinishedTimer.Record(requestFinishedInstant - task.CreateTime);

            auto countIt = GetIteratorOrCrash(jobState.AcceptedCounts, streamId);
            if (--countIt->second == 0) {
                jobState.AcceptedCounts.erase(countIt);
            }

            processedCallbacks.emplace_back(std::move(task.OnDistributed));
            jobState.MessageIdToTaskInfo.erase(taskIdIt);

            if (jobState.MessageIdToTaskInfo.empty()) {
                YT_VERIFY(jobState.QueuedTasks.empty());
                YT_VERIFY(jobState.AcceptedCounts.empty());
                JobStates_.erase(jobStateIt);
                jobStateIt = JobStates_.end();
            }
        }
    }

    // The processed-message-id records must match the per-job counts exactly.
    YT_VERIFY(processedMessageIds.empty());

    if (requestFinishedInstant > UpdateGaugesInstant_ + TDuration::Seconds(5)) {
        UpdateGaugesInstant_ = requestFinishedInstant;
        THashMap<TStreamId, std::pair<i64, i64>> queuedAndInflightMessages;
        for (const auto& [jobId, jobState] : JobStates_) {
            for (const auto& [streamId, count] : jobState.AcceptedCounts) {
                queuedAndInflightMessages[streamId].second += count;
            }
            for (const auto& [streamId, state] : jobState.QueuedTasks) {
                queuedAndInflightMessages[streamId].first += state.Tasks.size();
            }
        }
        for (const auto& [streamId, sensors] : PerStreamSensors_) {
            queuedAndInflightMessages[streamId]; // Just touch to provide zeros.
        }

        for (const auto& [streamId, queuedAndInflightCount] : queuedAndInflightMessages) {
            auto& sensors = PerStreamSensors_.try_emplace(streamId, DistributorSensorsOwner_.GetProfiler(), streamId).first->second;
            sensors.QueuedMessagesGauge.Update(queuedAndInflightCount.first);
            sensors.InflightMessagesGauge.Update(queuedAndInflightCount.second);
        }

        YT_TLOG_DEBUG("Worker connection gauges were updated")
            .With("QueuedAndInflightMessagesCount", NYson::ConvertToYsonString(queuedAndInflightMessages, NYson::EYsonFormat::Text));

        if (Logger.IsLevelEnabled(NLogging::ELogLevel::Debug)) {
            const TInstant threshold = TInstant::Now() - dynamicSpec->HungTaskThreshold;
            for (const auto& [jobId, jobState] : JobStates_) {
                auto logHungTask = [&] (const TRoutedTask& task, const std::string& type) {
                    if (task.Task.CreateTime > threshold) {
                        return;
                    }

                    const auto& streamId = task.Task.Message->StreamId;
                    auto* job = Grants_.FindJob(jobId);
                    auto* limit = job ? job->Find(streamId) : nullptr;

                    YT_TLOG_DEBUG("Hung task")
                        .With("Type", type)
                        .With("SrcJobId", task.Task.SourceJobId)
                        .With("DstJobId", jobId)
                        .With("DstComputationId", task.Task.ComputationId)
                        .With("StreamId", streamId)
                        .With("JobStreamNextBatchByteLimit", limit ? *limit : 0)
                        .With("ByteSize", task.Task.Message->ByteSize)
                        .With("TaskId", task.Task.Id)
                        .With("MessageId", task.Task.Message->MessageId)
                        .With("AlignmentInstant", TInstant::Seconds(task.Task.Message->AlignmentTimestamp.Underlying()))
                        .With("CreateInstant", task.Task.CreateTime);
                };

                for (const auto& [streamId, state] : jobState.QueuedTasks) {
                    if (!state.Tasks.empty()) {
                        logHungTask(*state.Tasks.begin(), "QueuedTasks");
                    }
                }

                if (!jobState.AcceptedCounts.empty()) {
                    THashMap<TStreamId, const TRoutedTask*> firstAccepted;
                    for (const auto& [_, info] : jobState.MessageIdToTaskInfo) {
                        if (info.Accepted) {
                            const auto& task = info.Accepted.value();
                            auto& first = firstAccepted[task.Task.Message->StreamId];
                            if (!first || TRoutedTaskKeyComparator{}(task, *first)) {
                                first = &task;
                            }
                        }
                    }
                    for (const auto& [streamId, task] : firstAccepted) {
                        logHungTask(*task, "AcceptedTasks");
                    }
                }
            }
        }
    }

    if (next || LookaheadRetryBytes_ > 0 || RetryRecordLimit_ < MaxPushRecords || NextDataRetry_) {
        const bool accepted = !connectionReset && !layoutMismatch && !sentTaskInfos.empty() &&
            rsp->message_states_size() == std::ssize(sentTaskInfos) &&
            std::ranges::all_of(rsp->message_states(), [] (auto state) {
                return FromProto<EMessageDeliveryState>(state) == EMessageDeliveryState::Accepted;
            });
        if (accepted) {
            if (NextDataRetry_) {
                DataRetryBackoff_.Restart();
                NextDataRetry_ = TInstant::Zero();
            }
            RetryRecordLimit_ = std::min(MaxPushRecords, 2 * RetryRecordLimit_);
            LookaheadRetryBytes_ = std::max<i64>(0, LookaheadRetryBytes_ - budget.Used);
        } else if (next) {
            LookaheadRetryBytes_ = LookaheadRetryFactor * next->Bytes;
        }
    }

    // Reclaim detached trees outside the serialized connection invoker.
    PoolInvoker_->Invoke(BIND([
        retiredPrefixes = std::move(retiredPrefixes),
        processedCallbacks = std::move(processedCallbacks),
        req = std::move(req),
        futureResponse = std::move(futureResponse)
    ] () mutable {
        retiredPrefixes.clear();
        for (auto& callback : processedCallbacks) {
            callback();
        }
        processedCallbacks.clear();
        req = {};
        futureResponse = {};
    }));

    if (next) {
        finishRequest(!connectionReset);
    }

    YT_TLOG_DEBUG("PushMessages iteration is complete")
        .With("SentMessagesCount", sentTaskInfos.size());
    if (parallel) {
        if (layoutMismatch || !ParallelSender_.GetGrantedBytes()) {
            return false;
        }
        for (const auto& [jobId, jobState] : JobStates_) {
            auto* grants = Grants_.FindJob(jobId);
            if (!grants) {
                continue;
            }
            for (const auto& [streamId, state] : jobState.QueuedTasks) {
                if (state.Tasks.empty() || declinedStreams.contains(std::pair{jobId, streamId})) {
                    continue;
                }
                auto* limit = grants->Find(streamId);
                const auto& head = *state.Tasks.begin();
                if (limit && InflatedByteSize(head.Task.Message->ByteSize) <= *limit &&
                    state.MemoryAttempt == Attempt_ + 1 &&
                    (!state.ExclusiveId || state.ExclusiveId == head.Task.Id) &&
                    state.MemoryLimit >= head.GetTransferSize().Memory &&
                    head.GetMinBatchBytes() <= ParallelSender_.GetGrantedBytes())
                {
                    return true;
                }
            }
        }
        return false;
    }
    return batchIsFull && !layoutMismatch;
}

void TWorkerConnection::RecordTransferError(const NProto::TReqPushMessages& request, const TError& error, bool publish)
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);

    // Jobs can move to another worker while we wait for the last part.
    std::shared_ptr<const TError> cause;
    for (const auto& job : request.jobs()) {
        if (job.message_count() == 0) {
            continue;
        }

        const auto jobId = FromProto<TJobId>(job.job_id());
        if (auto it = JobStates_.find(jobId); it != JobStates_.end() && !it->second.QueuedTasks.empty()) {
            if (!cause) {
                cause = std::make_shared<const TError>(error);

                if (!FailedTransfers_) {
                    FailedTransfers_ = std::make_unique<TFailedTransfers>();
                }

                FailedTransfers_->Current = cause;
            }

            FailedTransfers_->ByJob[jobId] = cause;
        }
    }

    if (publish && FailedTransfers_) {
        const auto current = FailedTransfers_->Current.lock();

        YT_VERIFY(current);

        UpdateTransferError(*current);
    }
}

void TWorkerConnection::ForgetFailedTransferJob(const TJobId& jobId)
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);

    if (!FailedTransfers_ || !FailedTransfers_->ByJob.erase(jobId) || !FailedTransfers_->Current.expired()) {
        return;
    }

    if (FailedTransfers_->ByJob.empty()) {
        FailedTransfers_.reset();
        UpdateTransferError({});
    } else {
        const auto& cause = FailedTransfers_->ByJob.begin()->second;
        FailedTransfers_->Current = cause;
        UpdateTransferError(*cause);
    }
}

void TWorkerConnection::UpdateTransferError(const TError& error)
{
    // Stop can retire the connection while the sender is handling an RPC failure.
    std::lock_guard guard(TransferErrorMutex_);
    if (!error.IsOK() && !CancelableContext_->IsCanceled()) {
        if (!TransferError_) {
            TransferError_ = State_->StatusProfiler->ErrorState(Format("/data_transfer/%v", WorkerAddress_));
        }
        TransferError_->SetError(TError("Failed to transfer messages to destination worker")
                .With("destination_worker", WorkerAddress_)
                .With(error));
    } else if (TransferError_ && TransferError_->GetStatus().IsOK == false) {
        TransferError_->ClearError();
    }
}

void TWorkerConnection::UpdateLayoutMismatch(
    i64 sourceVersion,
    TInstant sourceObservedAt,
    std::optional<i64> receiverVersion,
    TInstant now)
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);

    // Newer layouts must not restart the grace period for the oldest unconfirmed version.
    if (LayoutMismatch_ && receiverVersion >= LayoutMismatch_->Version) {
        ClearLayoutMismatch();
    }
    if (receiverVersion >= sourceVersion) {
        return;
    }
    if (!LayoutMismatch_) {
        LayoutMismatch_.emplace(TLayoutMismatch{
            .Version = sourceVersion,
            .ObservedAt = sourceObservedAt,
        });
    }

    constexpr auto PropagationDelay = TDuration::Seconds(10);
    if (now < LayoutMismatch_->ObservedAt + PropagationDelay) {
        return;
    }

    if (!LayoutMismatch_->Error) {
        LayoutMismatch_->Error = State_->StatusProfiler->ErrorState(Format("/layout_mismatch/%v", WorkerAddress_));
    } else if (LayoutMismatch_->ReportedReceiverVersion == receiverVersion) {
        return;
    }

    auto error = TError("Destination worker is behind on layout updates")
        .With("destination_worker", WorkerAddress_)
        .With("source_layout_version", LayoutMismatch_->Version);
    if (receiverVersion) {
        error = error.With("receiver_layout_version", *receiverVersion);
    }
    LayoutMismatch_->ReportedReceiverVersion = receiverVersion;
    LayoutMismatch_->Error->SetError(std::move(error));
}

void TWorkerConnection::ClearLayoutMismatch()
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    if (LayoutMismatch_->Error) {
        LayoutMismatch_->Error->ClearError();
    }
    LayoutMismatch_.reset();
}

////////////////////////////////////////////////////////////////////////////////

TMessageDistributorState::TMessageDistributorState(
    IJobDirectoryPtr jobDirectory,
    IStatusProfilerPtr statusProfiler,
    const TProfiler& profiler)
    : JobDirectory(std::move(jobDirectory))
    , StatusProfiler(std::move(statusProfiler))
    , PipelineSpec(New<TPipelineSpec>())
    , DynamicPipelineSpec(New<TDynamicPipelineSpec>())
    , MessageTransferingInfo(New<TMessageTransferingInfo>())
    , GrantError_(StatusProfiler->ErrorState("/invalid_grants"))
    , CachedBiases_(New<TOrderingTimestampBiases>())
{
    PushBytes.Profile(profiler, "/push_bytes_in_flight");
}

void TMessageDistributorState::SetDynamicPipelineSpec(TDynamicPipelineSpecPtr spec)
{
    PushBytes.Capacity->SetTotal(spec->MessageDistributor->MaxInFlightBytes);
    DynamicPipelineSpec.Store(std::move(spec));
}

void TMessageDistributorState::OnGrantErrorChanged(bool failed)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    std::lock_guard guard(GrantErrorMutex_);
    if (failed) {
        if (++FailedConnectionCount_ == 1) {
            GrantError_->SetError(TError("Retrying PushMessages after receiving invalid connection grants"));
        }
    } else if (--FailedConnectionCount_ == 0) {
        GrantError_->ClearError();
    }
}

std::pair<TTimestampStatisticsWithLockPtr, bool> TMessageDistributorState::GetOrCreateStreamStatistics(TStreamId streamId)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();
    auto guard = Guard(StreamTimestampStatisticsLock_);
    auto& statistics = StreamTimestampStatistics_[streamId];
    bool created = false;
    if (!statistics) {
        statistics = New<TTimestampStatisticsWithLock>();
        created = true;
    }
    return {statistics, created};
}

TOrderingTimestampBiasesPtr TMessageDistributorState::GetOrderingTimestampBiases() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return CachedBiases_.Acquire();
}

void TMessageDistributorState::RecomputeOrderingTimestampBiases()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(BiasesLock_);

    auto statistics = MessageTransferingInfo.Acquire()->StreamTimestampStatistics;

    THashMap<TStreamId, TTimestampStatisticsWithLockPtr> localStatistics;
    {
        auto guard = Guard(StreamTimestampStatisticsLock_);
        localStatistics = StreamTimestampStatistics_;
    }

    // If local statistics is richer than global (global may not be computed and distributed yet), use local statistics.
    for (const auto& [streamId, localTimestampStatistics] : localStatistics) {
        auto& streamStatistics = statistics[streamId];
        auto guard = Guard(localTimestampStatistics->Lock);
        if (localTimestampStatistics->Statistics.MessageCount > streamStatistics.MessageCount) {
            streamStatistics = localTimestampStatistics->Statistics;
        }
    }

    // Remember the last non-empty statistics per stream and restore it for an idle stream, so a
    // stream that went empty (and may reactivate before the next recompute) never yields a zero bias.
    for (auto& [streamId, streamStatistics] : statistics) {
        if (streamStatistics.MessageCount > 0) {
            LastNonEmptyStreamStatistics_[streamId] = streamStatistics;
        } else if (auto it = LastNonEmptyStreamStatistics_.find(streamId); it != LastNonEmptyStreamStatistics_.end()) {
            streamStatistics = it->second;
        }
    }

    auto biases = New<TOrderingTimestampBiases>();
    biases->Params = ComputeStreamOrderingParams(statistics, PipelineSpec.Acquire(), DynamicPipelineSpec.Acquire());
    CachedBiases_.Store(std::move(biases));
}

TMessageDistributorStatusPtr TMessageDistributorState::GetStatus() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    THashMap<TStreamId, TTimestampStatisticsWithLockPtr> localStatistics;
    {
        auto guard = Guard(StreamTimestampStatisticsLock_);
        localStatistics = StreamTimestampStatistics_;
    }

    auto status = New<TMessageDistributorStatus>();
    for (const auto& [streamId, localTimestampStatistics] : localStatistics) {
        auto& streamStatistics = status->StreamTimestampStatistics[streamId];
        auto guard = Guard(localTimestampStatistics->Lock);
        streamStatistics = localTimestampStatistics->Statistics;
    }

    return status;
}

////////////////////////////////////////////////////////////////////////////////

TMessageDistributor::TMessageDistributor(
    IJobDirectoryPtr jobDirectory,
    IChannelFactoryPtr channelFactory,
    TStreamSpecStoragePtr streamSpecStorage,
    IStatusProfilerPtr statusProfiler)
    : Logger(WorkerLogger().WithTag("Component", "Distributor"))
    , Profiler_(WorkerProfiler().WithPrefix("/message_distributor"))
    , State_(New<TMessageDistributorState>(jobDirectory, std::move(statusProfiler), Profiler_))
    , JobDirectory_(std::move(jobDirectory))
    , ChannelFactory_(std::move(channelFactory))
    , StreamSpecStorage_(std::move(streamSpecStorage))
    , UnknownTasksThread_(New<TActionQueue>("MsgDistUnknown"))
    , ThreadPool_(NConcurrency::CreateThreadPool(State_->DynamicPipelineSpec.Acquire()->MessageDistributor->ThreadCount, "MsgDist"))
    , SerializedInvoker_(UnknownTasksThread_->GetInvoker())
    , SensorsOwner_(Profiler_)
    , UnknownTaskQueueSizeGauge_(Profiler_.Gauge("/unknown_task_queue_size"))
    , AddedUnknownTasks_(Profiler_.Counter("/added_unknown_tasks"))
    , RoutingSnapshot_(JobDirectory_->GetSnapshot())
{ }

void TMessageDistributor::Initialize()
{
    // Topology changes arrive through the snapshot signal.
    JobDirectory_->SubscribeSnapshotPublished(
        BIND(&TMessageDistributor::DoOnSnapshotPublished, MakeWeak(this)).Via(SerializedInvoker_));

    SerializedInvoker_->Invoke(BIND(&TMessageDistributor::ProcessUnknownTasks, MakeWeak(this)));
}

TMessageDistributor::~TMessageDistributor()
{
    for (const auto& [_, worker] : DestinationWorkerStates_) {
        worker->Connection->Stop(false);
    }
    DestinationWorkerStates_.clear();
}

void TMessageDistributor::DistributeOutputMessages(
    TJobId fromJobId,
    std::deque<TDistributorOutputMessage>&& messages)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    if (messages.empty()) {
        return;
    }

    if (!State_->JobDirectory->GetSnapshot()->IsJobAlive(fromJobId)) {
        // Absence means the source job is dead/being removed (the snapshot is published before a job
        // starts, so it can never mean "not yet created"). Drop the callbacks without calling them.
        return;
    }

    const auto now = TInstant::Now();

    std::vector<TTask> tasks;
    tasks.reserve(messages.size());
    bool newStreamAppeared = false;
    for (auto& item : messages) {
        auto registrationInfo = TTimestampStatistics::ComputeRegistrationInfo(*item.Message);
        auto [streamStatistics, created] = State_->GetOrCreateStreamStatistics(item.Message->StreamId);
        newStreamAppeared |= created;
        const auto alignmentTimestamp = item.Message->AlignmentTimestamp;
        tasks.push_back(TTask{
            .Id = TaskIdCounter_.fetch_add(1),
            .AlignmentTimestamp = alignmentTimestamp,
            .SourceJobId = fromJobId,
            .ComputationId = item.ComputationId,
            .Message = std::move(item.Message),
            .OnDistributed = std::move(item.OnDistributed),
            .TimestampStatisticsGuard = TTimestampStatisticsGuard(std::move(streamStatistics), registrationInfo),
            .CreateTime = now,
        });
    }

    // A first-seen stream has no cached bias yet; recompute before the tasks become queued so they
    // are never ordered with a zero bias. New streams appear rarely, so the synchronous cost is fine.
    if (newStreamAppeared) {
        State_->RecomputeOrderingTimestampBiases();
    }

    SerializedInvoker_->Invoke(BIND(&TMessageDistributor::EnqueueProducedTasks, MakeWeak(this), Passed(std::move(tasks))));
}

void TMessageDistributor::Reconfigure(TPipelineSpecPtr pipelineSpec, TDynamicPipelineSpecPtr dynamicPipelineSpec)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    State_->PipelineSpec.Store(std::move(pipelineSpec));
    State_->SetDynamicPipelineSpec(std::move(dynamicPipelineSpec));

    SerializedInvoker_->Invoke(BIND(&TMessageDistributor::DoReconfigure, MakeWeak(this)));
}

TMessageDistributorStatusPtr TMessageDistributor::GetStatus() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();
    return State_->GetStatus();
}

void TMessageDistributor::UpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    YT_VERIFY(messageTransferingInfo);
    State_->MessageTransferingInfo.Store(std::move(messageTransferingInfo));
    State_->RecomputeOrderingTimestampBiases();
}

void TMessageDistributor::ProcessUnknownTasks(TWeakPtr<TMessageDistributor> weakThis)
{
    while (auto this_ = weakThis.Lock()) {
        if (!this_->DoProcessUnknownTasks()) {
            this_.Reset();
            TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(50));
        }
    }
}

bool TMessageDistributor::DoProcessUnknownTasks() noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    // There is no fiber yield below, so UnknownTasks_ is not touched mid-routing and its front-to-back
    // order is the only thing that preserves per-(sourceJob, computation, key) ordering.
    TForbidContextSwitchGuard contextSwitchGuard;

    const auto completedRoutingGateGeneration = CompletedRoutingGateGeneration_;
    UnknownTaskQueueSizeGauge_.Update(UnknownTaskCount_);

    if (UnknownTasks_.empty()) {
        return false;
    }

    auto latestSnapshot = JobDirectory_->GetSnapshot();
    auto routingSnapshot = RoutingSnapshot_;

    std::vector<TTask> rejected;
    std::vector<TDestinationWorkerState*> workersWithPendingTasks;
    bool routedAny = false;

    // Keeps the tasks alive for |tasks| to point into.
    auto chains = std::exchange(UnknownTasks_, {});
    std::vector<TTask*> tasks;
    tasks.reserve(UnknownTaskCount_);
    for (auto& chain : chains) {
        for (auto& task : chain) {
            tasks.push_back(&task);
        }
    }

    auto taskRoutes = ComputeTaskRoutes(latestSnapshot, routingSnapshot, tasks);

    for (const auto& [taskPtr, taskRoute] : Zip(tasks, taskRoutes)) {
        auto& task = *taskPtr;
        if (!taskRoute.SourceJobAlive) {
            YT_TLOG_DEBUG("MessageLifeCycle.Distributor: message was dropped because source job has been removed")
                .With("MessageId", task.Message->MessageId)
                .With("JobId", task.SourceJobId);

            --UnknownTaskCount_; // Callback dropped without calling.
            continue;
        }

        if (TryRouteTask(task, taskRoute, completedRoutingGateGeneration, &workersWithPendingTasks)) {
            routedAny = true;
            --UnknownTaskCount_;
        } else {
            rejected.push_back(std::move(task));
        }
    }

    // Owned by DestinationWorkerStates_, which a routing pass never shrinks.
    for (auto* worker : workersWithPendingTasks) {
        worker->Connection->Send(std::exchange(worker->PendingTasks, {}), routingSnapshot);
    }

    // Freeing the keys and the drained chains is a sizable share of the pass.
    ThreadPool_->GetInvoker()->Invoke(BIND([taskRoutes = std::move(taskRoutes), chains = std::move(chains)] () mutable {
        taskRoutes.clear();
        chains.clear();
    }));

    // Retry rejected tasks first next time, but behind anything returned from a connection meanwhile.
    if (!rejected.empty()) {
        YT_TLOG_DEBUG("MessageLifeCycle.Distributor: could not route messages; will retry")
            .With("RejectedTaskCount", std::ssize(rejected))
            .With("FirstMessageId", rejected.front().Message->MessageId)
            .With("FirstSourceJobId", rejected.front().SourceJobId);

        UnknownTasks_.push_front(std::move(rejected));
    }

    return routedAny;
}

std::vector<TMessageDistributor::TTaskRoute> TMessageDistributor::ComputeTaskRoutes(
    const TJobDirectorySnapshotPtr& latestSnapshot,
    const TJobDirectorySnapshotPtr& routingSnapshot,
    const std::vector<TTask*>& tasks) noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);

    std::vector<TTaskRoute> taskRoutes(tasks.size());
    auto computeTaskRoute = [&] (i64 index) noexcept {
        const auto& task = *tasks[index];
        auto& taskRoute = taskRoutes[index];
        taskRoute.SourceJobAlive = latestSnapshot->IsJobAlive(task.SourceJobId);
        if (!taskRoute.SourceJobAlive) {
            return;
        }

        taskRoute.Key = routingSnapshot->ComputeMessageKey(task.ComputationId, *task.Message);
        if (taskRoute.Key) {
            taskRoute.Route = routingSnapshot->FindRouteByKey(task.ComputationId, *taskRoute.Key);
        }
    };

    // A single pool thread is better spent on sending.
    if (ThreadPool_->GetThreadCount() <= 1) {
        for (i64 index = 0; index < std::ssize(tasks); ++index) {
            computeTaskRoute(index);
        }

        return taskRoutes;
    }

    std::vector<TFuture<void>> batchFutures;
    for (i64 begin = 0; begin < std::ssize(tasks); begin += TaskRouteBatchSize) {
        auto end = std::min<i64>(begin + TaskRouteBatchSize, std::ssize(tasks));
        batchFutures.push_back(
            BIND([&computeTaskRoute, begin, end] {
                for (i64 index = begin; index < end; ++index) {
                    computeTaskRoute(index);
                }
            })
                .AsyncVia(ThreadPool_->GetInvoker())
                .Run());
    }

    // Batches reference locals, so every batch must finish before failing. Routing must not switch
    // context, so block the thread.
    auto futureBatchResults = AllSet(std::move(batchFutures));
    WaitUntilSet(futureBatchResults.AsVoid(), {.Strategy = EWaitForStrategy::BlockThread});
    for (const auto& batchResult : futureBatchResults.GetOrCrash().Value()) {
        if (!batchResult.IsOK()) {
            YT_TLOG_FATAL("Failed to compute message routes")
                .With(batchResult);
        }
    }

    return taskRoutes;
}

bool TMessageDistributor::TryRouteTask(
    TTask& task,
    const TTaskRoute& taskRoute,
    i64 completedRoutingGateGeneration,
    std::vector<TDestinationWorkerState*>* workersWithPendingTasks) noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);

    const auto* messageRoute = taskRoute.Route;
    if (!messageRoute) {
        return false;
    }

    auto& destinationJobState = DestinationJobStates_.try_emplace(
        messageRoute->JobId,
        RoutingGateGeneration_)
        .first->second;
    if (destinationJobState.RoutingGateGeneration > completedRoutingGateGeneration) {
        return false;
    }

    YT_TLOG_DEBUG("MessageLifeCycle.Distributor: found message route for message")
        .With("MessageId", task.Message->MessageId)
        .With("SourceJobId", task.SourceJobId)
        .With("DestinationJobId", messageRoute->JobId)
        .With("DestinationAddress", messageRoute->WorkerAddress);

    if (!destinationJobState.Worker) {
        auto workerIt = DestinationWorkerStates_.find(messageRoute->WorkerAddress);
        if (workerIt == DestinationWorkerStates_.end()) {
            const auto currentSpec = State_->DynamicPipelineSpec.Acquire()->MessageDistributor;
            TWorkerConnectionPtr connection = New<TWorkerConnection>(
                State_,
                ChannelFactory_->CreateChannel(messageRoute->WorkerAddress),
                messageRoute->WorkerAddress,
                StreamSpecStorage_,
                CreateSerializedInvoker(ThreadPool_->GetInvoker()),
                ThreadPool_->GetInvoker(),
                SensorsOwner_,
                ChannelFactory_);
            connection->Reconfigure(currentSpec);
            connection->Start();
            workerIt = EmplaceOrCrash(
                DestinationWorkerStates_,
                messageRoute->WorkerAddress,
                New<TDestinationWorkerState>(std::move(connection)));

            YT_TLOG_DEBUG("Created new worker connection")
                .With("Address", messageRoute->WorkerAddress);
        }
        destinationJobState.Worker = workerIt->second;
    }

    auto& worker = *destinationJobState.Worker;
    if (worker.PendingTasks.empty()) {
        workersWithPendingTasks->push_back(&worker);
    }

    worker.PendingTasks.push_back(TRoutedTask{
        .DestinationJobId = messageRoute->JobId,
        .Task = std::move(task),
        .Size = {.Memory = GetTransferKeyBytes(*taskRoute.Key)},
    });
    return true;
}

void TMessageDistributor::EnqueueProducedTasks(std::vector<TTask>&& tasks) noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    if (!tasks.empty()) {
        AddedUnknownTasks_.Increment(std::ssize(tasks));
        UnknownTaskCount_ += std::ssize(tasks);
        UnknownTasks_.push_back(std::move(tasks));
    }
}

void TMessageDistributor::ReturnTasksFromStoppedConnection(std::vector<TTask>&& tasks) noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    if (!tasks.empty()) {
        UnknownTaskCount_ += std::ssize(tasks);
        UnknownTasks_.push_front(std::move(tasks));
    }
}

void TMessageDistributor::DoOnWorkerRemoved(const std::string& workerAddress) noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    TForbidContextSwitchGuard contextSwitchGuard;

    if (const auto it = DestinationWorkerStates_.find(workerAddress); it != DestinationWorkerStates_.end()) {
        YT_TLOG_DEBUG("Remove destination worker from Distributor")
            .With("Address", workerAddress);
        it->second->Connection->Stop();
        DestinationWorkerStates_.erase(it);
    }
}

void TMessageDistributor::DoOnSnapshotPublished(const TJobDirectorySnapshotPtr& newSnapshot) noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);
    // Establishing the gate and publishing the snapshot must be atomic w.r.t. routing.
    TForbidContextSwitchGuard contextSwitchGuard;

    auto diff = ComputeJobDirectoryDiff(RoutingSnapshot_, newSnapshot);

    // Stop removed jobs and re-enqueue their tasks. The gate future resolves only once that is done,
    // so added jobs are not routed to until the returned tasks are back ahead of any later message.
    std::vector<TFuture<void>> gateFutures;
    for (auto jobId : diff.RemovedJobs) {
        auto it = DestinationJobStates_.find(jobId);
        if (it == DestinationJobStates_.end()) {
            continue;
        }
        YT_TLOG_DEBUG("Remove destination job from Distributor")
            .With("JobId", jobId);
        if (it->second.Worker) {
            auto gateFuture = it->second.Worker->Connection->StopJob(jobId)
                .AsUnique()
                .Apply(BIND([weakThis = MakeWeak(this)] (std::vector<TTask>&& tasks) {
                    if (auto this_ = weakThis.Lock()) {
                        this_->ReturnTasksFromStoppedConnection(std::move(tasks));
                    }
                }).AsyncVia(SerializedInvoker_));
            gateFutures.push_back(gateFuture);
        }
        DestinationJobStates_.erase(it);
    }

    if (!gateFutures.empty()) {
        UpdateRoutingGate(std::move(gateFutures));
    }

    // Removed workers: tear down their (now job-less) connections.
    for (const auto& workerAddress : diff.RemovedWorkers) {
        DoOnWorkerRemoved(workerAddress);
    }

    // Publish only after the gate is established, so new jobs are never routed to before it.
    RoutingSnapshot_ = newSnapshot;
}

void TMessageDistributor::UpdateRoutingGate(std::vector<TFuture<void>> gateFutures) noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);

    const auto generation = ++RoutingGateGeneration_;
    // Include publication in the dependency: a future becomes set before its observers run.
    gateFutures.push_back(CanRouteToNewJobsFuture_);
    CanRouteToNewJobsFuture_ = AllSet<void>(
        std::move(gateFutures),
        TFutureCombinerOptions{
            .PropagateCancelationToInput = false,
            .CancelInputOnShortcut = false,
        })
        .AsVoid()
        .Apply(BIND([weakThis = MakeWeak(this), generation] (const TError& /*error*/) {
            if (auto this_ = weakThis.Lock()) {
                YT_VERIFY(this_->CompletedRoutingGateGeneration_ + 1 == generation);

                this_->CompletedRoutingGateGeneration_ = generation;
            }
        }).AsyncVia(SerializedInvoker_));
}

void TMessageDistributor::DoReconfigure() noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);

    const auto currentSpec = State_->DynamicPipelineSpec.Acquire()->MessageDistributor;

    ThreadPool_->SetThreadCount(currentSpec->ThreadCount);

    // Pipeline spec (computations/streams) may have changed; refresh the cached biases.
    State_->RecomputeOrderingTimestampBiases();

    for (const auto& [_, worker] : DestinationWorkerStates_) {
        worker->Connection->Reconfigure(currentSpec);
    }
}

////////////////////////////////////////////////////////////////////////////////

TExponentialThinner::~TExponentialThinner()
{
    EraseTree(Root_);
}

void TExponentialThinner::Insert(TKey key, i64 size)
{
    YT_VERIFY(size >= 0 && size <= std::numeric_limits<ui32>::max());
    auto* node = new TNode{
        .Key = key,
        .Priority = RandomNumber<ui32>(),
        .Size = static_cast<ui32>(size),
    };
    node->SubtreeSize = node->Size;
    Insert(Root_, node);
}

TExponentialThinnerPtr TExponentialThinner::ExtractBefore(TKey key)
{
    auto prefix = New<TExponentialThinner>();
    Split(Root_, key, prefix->Root_, Root_);
    return prefix;
}

void TExponentialThinner::Erase(TKey key)
{
    Erase(Root_, key);
}

std::vector<std::pair<TSystemTimestamp, i64>> TExponentialThinner::GetThinnedBuckets()
{
    std::vector<std::pair<TSystemTimestamp, i64>> result;

    if (!Root_) {
        return result;
    }

    auto nextNode = Root_;
    while (nextNode->Left) {
        nextNode = nextNode->Left;
    }

    // nextNode is the minimum node now.

    auto doubleSafe = [] (i64 value) {
        return std::min(value, std::numeric_limits<i64>::max() / 2) * 2;
    };

    i64 prefixSize = 0;
    i64 maxBucketSize = 1;
    i64 maxBucketTimestampDelta = 0;
    while (true) {
        auto currentTimestamp = nextNode->Key.AlignmentTimestamp;
        TKey keyLimit = {
            .AlignmentTimestamp = TSystemTimestamp(currentTimestamp.Underlying() + maxBucketTimestampDelta),
            .TaskId = std::numeric_limits<TTaskId>::max(),
        };
        auto [newPrefixSize, newNextNode] = FindLargestPrefix(Root_, keyLimit, prefixSize + maxBucketSize);
        i64 takenInBucket = newPrefixSize - prefixSize;

        result.emplace_back(currentTimestamp, takenInBucket);

        if (!newNextNode) {
            break;
        }

        maxBucketSize = doubleSafe(std::max(maxBucketSize, takenInBucket));
        maxBucketTimestampDelta = doubleSafe(std::max<i64>(maxBucketTimestampDelta,
            newNextNode->Key.AlignmentTimestamp.Underlying() - currentTimestamp.Underlying()));

        nextNode = newNextNode;
        prefixSize = newPrefixSize;
    }

    return result;
}

void TExponentialThinner::FixSubtree(TNodePtr root)
{
    root->SubtreeSize = root->Size;
    if (root->Left) {
        root->SubtreeSize += root->Left->SubtreeSize;
    }
    if (root->Right) {
        root->SubtreeSize += root->Right->SubtreeSize;
    }
}

void TExponentialThinner::Split(TNodePtr root, TKey key, TNodePtr& left, TNodePtr& right)
{
    if (!root) {
        left = nullptr;
        right = nullptr;
    } else if (key <= root->Key) {
        Split(root->Left, key, left, root->Left);
        right = root;
        FixSubtree(right);
    } else {
        Split(root->Right, key, root->Right, right);
        left = root;
        FixSubtree(left);
    }
}

void TExponentialThinner::Insert(TNodePtr& root, TNodePtr node)
{
    if (!root) {
        root = node;
    } else if (node->Priority > root->Priority) {
        Split(root, node->Key, node->Left, node->Right);
        root = node;
        FixSubtree(root);
    } else {
        // Check does not guarantee that two nodes with the same key can not be inserted.
        YT_ASSERT(node->Key != root->Key);
        Insert(node->Key < root->Key ? root->Left : root->Right, node);
        FixSubtree(root);
    }
}

void TExponentialThinner::Merge(TNodePtr& root, TNodePtr left, TNodePtr right)
{
    if (!left) {
        root = right;
    } else if (!right) {
        root = left;
    } else if (left->Priority > right->Priority) {
        Merge(left->Right, left->Right, right);
        root = left;
        FixSubtree(root);
    } else {
        Merge(right->Left, left, right->Left);
        root = right;
        FixSubtree(root);
    }
}

void TExponentialThinner::Erase(TNodePtr& root, TKey key)
{
    YT_VERIFY(root);

    if (root->Key == key) {
        auto oldRoot = root;
        Merge(root, oldRoot->Left, oldRoot->Right);
        delete oldRoot;
    } else {
        Erase(key < root->Key ? root->Left : root->Right, key);
        FixSubtree(root);
    }
}

void TExponentialThinner::EraseTree(TNodePtr& root)
{
    if (root) {
        EraseTree(root->Left);
        EraseTree(root->Right);
        delete root;
        root = nullptr;
    }
}

std::pair<i64, TExponentialThinner::TNodePtr> TExponentialThinner::FindLargestPrefix(TNodePtr root, TKey keyLimit, i64 sizeLimit)
{
    if (!root) {
        return {0, nullptr};
    }

    i64 takenSize = 0;

    // Left subtree.
    if (root->Key <= keyLimit && root->Left && root->Left->SubtreeSize <= sizeLimit) {
        takenSize += root->Left->SubtreeSize;
        sizeLimit -= root->Left->SubtreeSize;
    } else {
        auto [leftTakenSize, leftNextNode] = FindLargestPrefix(root->Left, keyLimit, sizeLimit);
        if (leftNextNode) {
            return {leftTakenSize, leftNextNode};
        }
        takenSize += leftTakenSize;
        sizeLimit -= leftTakenSize;
    }

    // Root.
    if (root->Key <= keyLimit && sizeLimit > 0) {
        takenSize += root->Size;
        sizeLimit -= root->Size;
    } else {
        return {takenSize, root};
    }

    // Right subtree.
    auto [rightTakenSize, rightNextNode] = FindLargestPrefix(root->Right, keyLimit, sizeLimit);
    return {takenSize + rightTakenSize, rightNextNode};
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
