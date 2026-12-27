#include "message_distributor_detail.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/message_batch.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/common/worker/message_id_batch.h>

#include <yt/yt/flow/library/cpp/misc/prefetch.h>

#include <yt/yt/core/misc/finally.h>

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
    TCounter RetransmitCounter = LocalProfiler.Counter("/retransmit_count");
    TEventTimer AcceptedTimer = LocalProfiler.Timer("/message_accepted_time");
    TEventTimer ProcessingFinishedTimer = LocalProfiler.Timer("/message_processing_finished_time");
};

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
    for (auto& [streamId, tasks] : AcceptedTasks) {
        auto& state = QueuedTasks[streamId];
        while (!tasks.empty()) {
            auto node = tasks.extract(tasks.begin());
            // Thin in inflated bytes so the offered per-stream limit matches the input buffer accounting.
            state.Thinner->Insert(node.value().Task.GetKey(), InflatedByteSize(node.value().Task.Message->ByteSize));
            state.Tasks.insert(std::move(node));
        }
    }
    AcceptedTasks.clear();
}

////////////////////////////////////////////////////////////////////////////////

TWorkerConnection::TWorkerConnection(
    TMessageDistributorStatePtr state,
    IChannelPtr channel,
    const std::string& workerAddress,
    TStreamSpecStoragePtr streamSpecStorage,
    IInvokerPtr serializedInvoker,
    IInvokerPtr poolInvoker,
    const TSensorsOwner& sensorsOwner)
    : Logger(WorkerLogger()
            .WithTag("Component", "DistributorWorkerConnection")
            .WithTag("DestinationWorker", workerAddress))
    , State_(std::move(state))
    , DistributorSensorsOwner_(sensorsOwner)
    , StreamSpecStorage_(std::move(streamSpecStorage))
    , SerializedInvoker_(std::move(serializedInvoker))
    , PoolInvoker_(std::move(poolInvoker))
    , MessageServiceProxy_(std::move(channel))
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
                auto delayedFuture = TDelayedExecutor::MakeDelayed(startTime + BatchDuration_ - TInstant::Now());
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

            auto [it, wasEmplaced] = jobState.MessageIdToTaskInfo.emplace(task.Task.Message->MessageId, std::pair{task.Task.Message->StreamId, taskKey});
            const auto& streamId = task.Task.Message->StreamId;
            if (!wasEmplaced) {
                // A duplicate can only come from a dead source job's successor replaying its output (from
                // the OutputStore, or recomputed for swift computations). The successor's copy replaces the
                // predecessor's, together with its source job and callback, and takes the successor's
                // position: the predecessor's tasks are no longer sent, and the replay order must hold.
                const auto& [duplicateStreamId, duplicateTaskKey] = it->second;
                YT_VERIFY(duplicateStreamId == streamId);

                auto validatePredecessor = [&] (const TRoutedTask& predecessor) {
                    YT_TLOG_FATAL_IF(
                        State_->JobDirectory->GetSnapshot()->IsJobAlive(predecessor.Task.SourceJobId),
                        "Duplicate message has a surviving copy from a live source job")
                        .With("MessageId", task.Task.Message->MessageId)
                        .With("DestinationJobId", task.DestinationJobId)
                        .With("ArrivingSourceJobId", task.Task.SourceJobId)
                        .With("SurvivingSourceJobId", predecessor.Task.SourceJobId)
                        .With("SourceJobIdsEqual", task.Task.SourceJobId == predecessor.Task.SourceJobId);
                };

                bool replacedQueuedTask = false;
                if (auto streamIt = jobState.QueuedTasks.find(streamId); streamIt != jobState.QueuedTasks.end()) {
                    auto& queuedState = streamIt->second;
                    if (auto taskIt = queuedState.Tasks.find(duplicateTaskKey); taskIt != queuedState.Tasks.end()) {
                        validatePredecessor(*taskIt);
                        if (InFlightTaskRekeys_) {
                            EmplaceOrCrash(*InFlightTaskRekeys_, duplicateTaskKey.TaskId, taskKey);
                        }

                        queuedState.Thinner->Erase(duplicateTaskKey);
                        queuedState.Tasks.erase(taskIt);
                        it->second.second = taskKey;
                        replacedQueuedTask = true;
                    }
                }

                if (!replacedQueuedTask) {
                    // Accepted tasks go back to the queue on a reset, so they take the successor's key too.
                    auto& acceptedTasks = GetOrCrash(jobState.AcceptedTasks, streamId);
                    auto acceptedIt = GetIteratorOrCrash(acceptedTasks, duplicateTaskKey);
                    validatePredecessor(*acceptedIt);
                    auto node = acceptedTasks.extract(acceptedIt);
                    std::swap(node.value(), task);
                    auto [insertedIt, inserted, unusedNode] = acceptedTasks.insert(std::move(node));
                    YT_VERIFY(inserted);

                    it->second.second = taskKey;
                    continue;
                }
            }

            auto& state = jobState.QueuedTasks[streamId];
            // Thin in inflated bytes so the offered per-stream limit matches the input buffer accounting.
            state.Thinner->Insert(taskKey, InflatedByteSize(task.Task.Message->ByteSize));
            InsertOrCrash(state.Tasks, std::move(task));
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

bool TWorkerConnection::DoRequest()
{
    YT_ASSERT_INVOKER_AFFINITY(SerializedInvoker_);

    auto dynamicSpec = State_->DynamicPipelineSpec.Acquire()->MessageDistributor;
    auto orderingTimestampBiases = State_->GetOrderingTimestampBiases();

    auto req = MessageServiceProxy_.PushMessages();
    req->SetRequestHeavy(true);
    req->SetRequestCodec(dynamicSpec->CompressionCodec);
    req->SetTimeout(dynamicSpec->PushMessagesTimeout);
    if (ConnectionId_) {
        ToProto(req->mutable_connection_id(), ConnectionId_.value());
    }
    req->set_committed_offset(Offset_);
    req->set_max_processed_batch_size(dynamicSpec->MaxProcessedBatchSize);

    bool batchIsFull = false;
    std::deque<std::tuple<TJobId, TStreamId, TTaskKey>> sentTaskInfos;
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

        absl::flat_hash_map<TJobId, NProto::TReqPushMessages::TJobData*, ::THash<TJobId>> jobIdToData;
        auto getOrAddJobData = [&] (const TJobId& jobId) {
            auto& jobDataPtr = jobIdToData[jobId];
            if (!jobDataPtr) {
                jobDataPtr = req->add_jobs();
                ToProto(jobDataPtr->mutable_job_id(), jobId);
            }
            return jobDataPtr;
        };

        for (const auto& [jobId, jobState] : JobStates_) {
            for (const auto& [streamId, state] : jobState.QueuedTasks) {
                if (state.Tasks.empty()) {
                    continue; // Do not send empty offers.
                }
                auto* offer = getOrAddJobData(jobId)->add_offers();
                offer->set_stream_spec_id(ToProto(streamSpecs->GetLastSpecId(streamId)));
                for (const auto& [minOrderTimestamp, inflatedByteSize] : state.Thinner->GetThinnedBuckets()) {
                    offer->add_min_order_timestamps(ToProto(minOrderTimestamp));
                    offer->add_inflated_byte_sizes(inflatedByteSize);
                }
            }
        }

        auto queuedTaskIterateFunction = [&] (TConnectionGrants* grants, auto&& callback) {
            for (auto& [jobId, jobState] : JobStates_) {
                if (auto* job = grants->FindJob(jobId)) {
                    for (auto& [streamId, state] : jobState.QueuedTasks) {
                        callback(jobId, state.Tasks, job->Find(streamId));
                    }
                }
            }
        };

        // These pointers are used only for synchronous request assembly.
        absl::flat_hash_map<TJobId, std::vector<const TRoutedTask*>, ::THash<TJobId>> jobIdToTasks;
        auto selectedCallback = [&] (const TJobId& jobId, const TRoutedTask& task) {
            getOrAddJobData(jobId);
            jobIdToTasks[jobId].push_back(&task);
        };

        batchIsFull = SelectTasksToSend(queuedTaskIterateFunction, orderingTimestampBiases->Params, TInstant::Now(), &Grants_, batchTotalLimiter, selectedCallback);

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
                .Add([] (const auto* task) {
                    Y_PREFETCH_READ(task, 3);
                })
                .Add([] (const auto* task) {
                    Y_PREFETCH_READ(task->Task.Message.Get(), 3);
                })
                .ForEach(tasksIt->second, [&] (const auto* task) {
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

                    batchSerializer.AddMessage(task->Task.Message);
                    sentTaskInfos.emplace_back(jobId, task->Task.Message->StreamId, task->Task.GetKey());
                });
            jobData.set_message_count(std::ssize(sentTaskInfos) - firstTaskIndex);
        }

        if (!sentTaskInfos.empty()) {
            req->set_source_layout_version(*sourceLayoutVersion);
        }

        req->Attachments().push_back(batchSerializer.Finish());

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
            EraseOrCrash(jobState.MessageIdToTaskInfo, task->Task.Message->MessageId);
            streamState.Tasks.erase(GetIteratorOrCrash(streamState.Tasks, taskKey));

            if (streamState.Tasks.empty()) {
                jobState.QueuedTasks.erase(streamIt);
            }

            if (jobState.MessageIdToTaskInfo.empty()) {
                YT_VERIFY(jobState.AcceptedTasks.empty());

                Grants_.RemoveJob(jobIt->first);
                JobStates_.erase(jobIt);
            }
        }
    } else {
        Grants_.Clear();
    }

    auto reqFuture = req->Invoke();
    CancelableContext_->PropagateTo(reqFuture);
    TTaskRekeys taskRekeys;
    // Some jobs may be stopped and tasks may be replaced during this yield.
    auto rspOrError = [&] {
        YT_VERIFY(!InFlightTaskRekeys_);

        InFlightTaskRekeys_ = sentTaskInfos.empty() ? nullptr : &taskRekeys;
        auto clearRekeys = Finally([&] {
            InFlightTaskRekeys_ = nullptr;
        });
        return WaitFor(reqFuture);
    }();

    if (!rspOrError.IsOK()) {
        Grants_.Clear();

        YT_TLOG_ERROR("PushMessages request failed")
            .With(rspOrError);

        PushMessagesTimeoutCounter_.Increment();
        return false;
    }

    const auto requestFinishedInstant = TInstant::Now();

    const auto& rsp = rspOrError.Value();
    const auto& attachments = rsp->Attachments();
    if (!TryDecodeGrants(attachments)) {
        return false;
    }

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

    for (const auto& [protoState, sentTaskInfo] : Zip(rsp->message_states(), sentTaskInfos)) {
        const auto& [jobId, streamId, sentTaskKey] = sentTaskInfo;

        const auto jobStateIt = JobStates_.find(jobId);
        if (jobStateIt == JobStates_.end()) {
            // Job probably was stopped.
            continue;
        }
        auto& jobState = jobStateIt->second;

        auto deliveryState = FromProto<EMessageDeliveryState>(protoState);

        auto taskKey = sentTaskKey;
        while (!taskRekeys.empty()) {
            auto rekeyIt = taskRekeys.find(taskKey.TaskId);
            if (rekeyIt == taskRekeys.end()) {
                break;
            }

            taskKey = rekeyIt->second;
        }

        auto streamQueuedTasksIt = GetIteratorOrCrash(jobState.QueuedTasks, streamId);
        auto taskIt = GetIteratorOrCrash(streamQueuedTasksIt->second.Tasks, taskKey);

        YT_TLOG_DEBUG("MessageLifeCycle.Distributor: message was pushed to destination worker")
            .With("MessageId", taskIt->Task.Message->MessageId)
            .With("DestinationJobId", jobId)
            .With("DeliveryState", deliveryState)
            .With("ConnectionId", ConnectionId_);

        switch (deliveryState) {
            case EMessageDeliveryState::Accepted: {
                DistributorSensorsOwner_.Get<TDistributorPerStreamSensors>(streamId).AcceptedTimer.Record(requestFinishedInstant - taskIt->Task.CreateTime);
                // Move task from QueuedTasks to AcceptedTasks without reallocation.
                auto node = streamQueuedTasksIt->second.Tasks.extract(taskIt);
                streamQueuedTasksIt->second.Thinner->Erase(taskKey);
                auto [insertedIt, inserted, _] = jobState.AcceptedTasks[streamId].insert(std::move(node));
                YT_VERIFY(inserted);
                if (streamQueuedTasksIt->second.Tasks.empty()) {
                    jobState.QueuedTasks.erase(streamQueuedTasksIt);
                }
                break;
            }
            case EMessageDeliveryState::Declined:
                // StopJob handles a removed destination. The next send revalidates the source.
                [[fallthrough]];
            case EMessageDeliveryState::CongestionDeclined: {
                DistributorSensorsOwner_.Get<TDistributorPerStreamSensors>(streamId).RetransmitCounter.Increment();
                break;
            }
            default:
                YT_ABORT();
        }
    }

    // Collect callbacks to fire after releasing the serialized invoker context.
    // Processed messages are grouped by job; all entries are implicitly ProcessingFinished.
    std::vector<TOnDistributedCallback> processedCallbacks;
    auto processedMessageIds = ParseMessageIdBatch(attachments[0]);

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
            const auto& [streamId, taskId] = taskIdIt->second;

            const auto acceptedTasksIt = jobState.AcceptedTasks.find(streamId);
            if (acceptedTasksIt == jobState.AcceptedTasks.end()) {
                // Timeout can occur in getting answer from destination worker,
                // so "ProcessingFinished" can be received before "Accepted".
                // No special logic here, just ignore this notification and
                // send message one more time.
                continue;
            }
            const auto taskIt = acceptedTasksIt->second.find(taskId);
            if (taskIt == acceptedTasksIt->second.end()) {
                continue;
            }

            auto node = acceptedTasksIt->second.extract(taskIt);
            auto& task = node.value();

            DistributorSensorsOwner_.Get<TDistributorPerStreamSensors>(streamId).ProcessingFinishedTimer.Record(requestFinishedInstant - task.Task.CreateTime);

            processedCallbacks.emplace_back(std::move(task.Task.OnDistributed));
            jobState.MessageIdToTaskInfo.erase(taskIdIt);

            if (acceptedTasksIt->second.empty()) {
                jobState.AcceptedTasks.erase(acceptedTasksIt);
            }

            if (jobState.MessageIdToTaskInfo.empty()) {
                YT_VERIFY(jobState.QueuedTasks.empty());
                YT_VERIFY(jobState.AcceptedTasks.empty());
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
            for (const auto& [streamId, tasks] : jobState.AcceptedTasks) {
                queuedAndInflightMessages[streamId].second += tasks.size();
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

        // Debug code.
        const TInstant threshold = TInstant::Now() - dynamicSpec->HungTaskThreshold;
        for (const auto& [jobId, jobState] : JobStates_) {
            auto process = [&] (auto& streamsTasks, const std::string& type) {
                for (const auto& [streamId, state] : streamsTasks) {
                    const auto& tasks = [&] () -> const TRoutedTaskSet& {
                        if constexpr (std::is_same_v<std::remove_cvref_t<decltype(state)>, TJobState::TStreamQueuedState>) {
                            return state.Tasks;
                        } else {
                            return state;
                        }
                    }();
                    if (tasks.empty()) {
                        continue;
                    }
                    const auto& task = *tasks.begin();
                    if (task.Task.CreateTime > threshold) {
                        continue;
                    }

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
                }
            };
            process(jobState.AcceptedTasks, "AcceptedTasks");
            process(jobState.QueuedTasks, "QueuedTasks");
        }
    }

    PoolInvoker_->Invoke(BIND([processedCallbacks = std::move(processedCallbacks), req = std::move(req), reqFuture = std::move(reqFuture)] () mutable {
        for (auto& callback : processedCallbacks) {
            callback();
        }
        processedCallbacks.clear();
        req = {};
        reqFuture = {};
    }));

    YT_TLOG_DEBUG("PushMessages iteration is complete")
        .With("SentMessagesCount", sentTaskInfos.size());
    return batchIsFull && !layoutMismatch;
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

TMessageDistributorState::TMessageDistributorState(IJobDirectoryPtr jobDirectory, IStatusProfilerPtr statusProfiler)
    : JobDirectory(std::move(jobDirectory))
    , StatusProfiler(std::move(statusProfiler))
    , PipelineSpec(New<TPipelineSpec>())
    , DynamicPipelineSpec(New<TDynamicPipelineSpec>())
    , MessageTransferingInfo(New<TMessageTransferingInfo>())
    , GrantError_(StatusProfiler->ErrorState("/invalid_grants"))
    , CachedBiases_(New<TOrderingTimestampBiases>())
{ }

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
    , State_(New<TMessageDistributorState>(jobDirectory, std::move(statusProfiler)))
    , JobDirectory_(std::move(jobDirectory))
    , ChannelFactory_(std::move(channelFactory))
    , StreamSpecStorage_(std::move(streamSpecStorage))
    , UnknownTasksThread_(New<TActionQueue>("MsgDistUnknown"))
    , ThreadPool_(NConcurrency::CreateThreadPool(State_->DynamicPipelineSpec.Acquire()->MessageDistributor->ThreadCount, "MsgDist"))
    , SerializedInvoker_(UnknownTasksThread_->GetInvoker())
    , Profiler_(WorkerProfiler().WithPrefix("/message_distributor"))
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
    State_->DynamicPipelineSpec.Store(std::move(dynamicPipelineSpec));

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
                SensorsOwner_);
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

    worker.PendingTasks.push_back(TRoutedTask{.DestinationJobId = messageRoute->JobId, .Task = std::move(task)});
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
