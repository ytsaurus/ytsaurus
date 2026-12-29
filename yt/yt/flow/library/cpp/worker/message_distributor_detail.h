#pragma once

#include "message_distributor.h"

#include "buffer_state_manager.h"
#include "connection_grants.h"
#include "parallel_push.h"
#include "private.h"

#include <yt/yt/flow/library/cpp/common/worker/message_service_proxy.h>

#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/message_batcher.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/timestamp_statistics.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/actions/cancelable_context.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/misc/backoff_strategy.h>
#include <yt/yt/core/misc/heap.h>

#include <yt/yt/core/rpc/channel.h>

#include <yt/yt/library/profiling/sensors_owner/sensors_owner.h>

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/containers/absl/flat_hash_set.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

#include <deque>
#include <limits>
#include <list>
#include <memory>
#include <mutex>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

struct TTimestampStatisticsWithLock final
{
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock);
    TTimestampStatistics Statistics;
};

using TTimestampStatisticsWithLockPtr = TIntrusivePtr<TTimestampStatisticsWithLock>;

class TTimestampStatisticsGuard
{
public:
    TTimestampStatisticsGuard() = default;
    TTimestampStatisticsGuard(TTimestampStatisticsWithLockPtr&& statistics, const TTimestampStatisticsRegistrationInfo& registrationInfo);
    ~TTimestampStatisticsGuard();

    TTimestampStatisticsGuard(TTimestampStatisticsGuard&&) noexcept = default;
    TTimestampStatisticsGuard& operator=(TTimestampStatisticsGuard&&) noexcept = default;

    TTimestampStatisticsGuard(const TTimestampStatisticsGuard&) = delete;
    TTimestampStatisticsGuard& operator=(const TTimestampStatisticsGuard&) = delete;

private:
    TTimestampStatisticsWithLockPtr Statistics_;
    TTimestampStatisticsRegistrationInfo Info_;
};

////////////////////////////////////////////////////////////////////////////////

using TTaskId = i64; // Number of task in distributor.

struct TTaskKey
{
    TSystemTimestamp AlignmentTimestamp = ZeroSystemTimestamp;
    TTaskId TaskId = 0;

    auto operator<=>(const TTaskKey&) const = default;
};

struct TTask
{
    TTaskId Id = 0;
    // Collocated with Id so std::set comparisons read both fields from one cache line
    // instead of chasing through Message->AlignmentTimestamp.
    TSystemTimestamp AlignmentTimestamp = ZeroSystemTimestamp;
    TJobId SourceJobId;
    TComputationId ComputationId;
    TOutputMessageConstPtr Message;
    TOnDistributedCallback OnDistributed;
    TTimestampStatisticsGuard TimestampStatisticsGuard;
    TInstant CreateTime;

    TTaskKey GetKey() const
    {
        return {.AlignmentTimestamp = AlignmentTimestamp, .TaskId = Id};
    }
};

struct TRoutedTask
{
    struct TTransferSize
    {
        i64 Wire = 0;
        i64 Memory = 0;
    };

    TJobId DestinationJobId;
    TTask Task;

    // Only the serialized connection accesses this cache. A replay replaces the whole routed task.
    // Until Wire is computed, Memory holds just the grouping key size captured during routing.
    mutable TTransferSize Size;

    const TTransferSize& GetTransferSize() const;
    i64 GetMinBatchBytes() const;
    TTaskKey GetPriority(const TStreamOrderingParams& params, TSystemTimestamp staleBound) const;
};

// Comparator for std::set<TRoutedTask> that orders by TTaskKey extracted from the task.
// Using a set instead of map<TTaskKey, TRoutedTask> avoids storing the key twice.
struct TRoutedTaskKeyComparator
{
    using is_transparent = void;

    bool operator()(const TRoutedTask& lhs, const TRoutedTask& rhs) const
    {
        return lhs.Task.GetKey() < rhs.Task.GetKey();
    }

    bool operator()(const TRoutedTask& lhs, const TTaskKey& rhs) const
    {
        return lhs.Task.GetKey() < rhs;
    }

    bool operator()(const TTaskKey& lhs, const TRoutedTask& rhs) const
    {
        return lhs < rhs.Task.GetKey();
    }
};

using TRoutedTaskSet = std::set<TRoutedTask, TRoutedTaskKeyComparator>;

struct TTransferCursor
{
    NProto::TReqPushMessages::TStreamOffer* Offer = nullptr;
    TRoutedTaskSet::const_iterator AfterFirst;
    TRoutedTaskSet::const_iterator Next;
    i64 OfferedInflatedBytes = 0;
    i64 Remaining = 0;
    std::optional<TTaskId> ExclusiveId;
    bool Revalidate = false;
    bool Missing = false;
};

////////////////////////////////////////////////////////////////////////////////

struct TOrderingTimestampBiases final
{
    THashMap<std::pair<TStreamId, TComputationId>, TStreamOrderingParams> Params;
};

using TOrderingTimestampBiasesPtr = TIntrusivePtr<TOrderingTimestampBiases>;

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TMessageDistributor)
DECLARE_REFCOUNTED_CLASS(TMessageDistributorState)
DECLARE_REFCOUNTED_CLASS(TWorkerConnection)
DECLARE_REFCOUNTED_CLASS(TExponentialThinner)

////////////////////////////////////////////////////////////////////////////////

class TMessageDistributorState
    : public TRefCounted
{
public:
    explicit TMessageDistributorState(
        IJobDirectoryPtr jobDirectory,
        IStatusProfilerPtr statusProfiler = GetNullStatusProfiler(),
        const NProfiling::TProfiler& profiler = {});

    const IJobDirectoryPtr JobDirectory;
    const IStatusProfilerPtr StatusProfiler;
    const TPushByteWindow PushBytes{New<NConcurrency::TAsyncSemaphore>(128_MB)};
    const NConcurrency::TAsyncSemaphorePtr PushSlots = New<NConcurrency::TAsyncSemaphore>(128);
    TAtomicIntrusivePtr<TPipelineSpec> PipelineSpec;
    TAtomicIntrusivePtr<TDynamicPipelineSpec> DynamicPipelineSpec;
    TAtomicIntrusivePtr<TMessageTransferingInfo> MessageTransferingInfo;

    //! Returns the per-stream statistics holder (creating it on first use) together with whether the
    //! stream was seen for the first time.
    std::pair<TTimestampStatisticsWithLockPtr, bool> GetOrCreateStreamStatistics(TStreamId streamId);

    TOrderingTimestampBiasesPtr GetOrderingTimestampBiases() const;

    void RecomputeOrderingTimestampBiases();

    TMessageDistributorStatusPtr GetStatus() const;

    void SetDynamicPipelineSpec(TDynamicPipelineSpecPtr spec);
    void OnGrantErrorChanged(bool failed);

private:
    const IStatusErrorStatePtr GrantError_;

    std::mutex GrantErrorMutex_;
    int FailedConnectionCount_ = 0;

    YT_DECLARE_SPIN_LOCK(TSpinLock, StreamTimestampStatisticsLock_);
    THashMap<TStreamId, TTimestampStatisticsWithLockPtr> StreamTimestampStatistics_;

    TAtomicIntrusivePtr<TOrderingTimestampBiases> CachedBiases_;
    YT_DECLARE_SPIN_LOCK(TSpinLock, BiasesLock_);
    // Last seen non-empty statistics per stream; restores a stream's bias when it goes
    // momentarily idle (MessageCount drops to 0) so the cache never serves a zero bias.
    THashMap<TStreamId, TTimestampStatistics> LastNonEmptyStreamStatistics_;
};

DEFINE_REFCOUNTED_TYPE(TMessageDistributorState);

////////////////////////////////////////////////////////////////////////////////

class TWorkerConnection
    : public TRefCounted
{
public:
    class TBatchLimiter
        : public TMessageBatchLimiter
    {
    public:
        using TMessageBatchLimiter::TMessageBatchLimiter;

        void Add(const TRoutedTask& task)
        {
            TMessageBatchLimiter::Add(task.Task.Message->ByteSize);
        }
    };

private:
    struct TWorkerConnectionPerStreamSensors
    {
        NProfiling::TProfiler Profiler;
        TStreamId StreamId;

        NProfiling::TProfiler LocalProfiler = Profiler.WithTag("stream_id", StreamId.Underlying());
        NProfiling::TGauge InflightMessagesGauge = LocalProfiler.Gauge("/inflight_messages_count");
        NProfiling::TGauge QueuedMessagesGauge = LocalProfiler.Gauge("/queued_messages_count");
    };

public:
    TWorkerConnection(
        TMessageDistributorStatePtr state,
        NRpc::IChannelPtr channel,
        const std::string& workerAddress,
        TStreamSpecStoragePtr streamSpecStorage,
        IInvokerPtr serializedInvoker,
        IInvokerPtr poolInvoker,
        const NProfiling::TSensorsOwner& sensorsOwner,
        NRpc::IChannelFactoryPtr channelFactory = nullptr);

    ~TWorkerConnection() override;

    void Stop(bool checkJobsStopped = true) noexcept;

    //! Drops the job and returns its still-queued tasks so the distributor can re-route them.
    TFuture<std::vector<TTask>> StopJob(const TJobId& jobId) noexcept;

    void Start() noexcept;

    void Send(std::deque<TRoutedTask> tasks, const TJobDirectorySnapshotPtr& routingSnapshot) noexcept;

    void Reconfigure(const TDynamicMessageDistributorSpecPtr& dynamicSpec) noexcept;

protected:
    const NLogging::TLogger Logger;

private:
    struct TSentBatch
    {
        std::deque<TRoutedTask> Tasks;
        TJobDirectorySnapshotPtr RoutingSnapshot;

        TSentBatch(std::deque<TRoutedTask>&& tasks, const TJobDirectorySnapshotPtr& routingSnapshot);

        TSentBatch(TSentBatch&&) = default;
        TSentBatch& operator=(TSentBatch&&) = default;

        TSentBatch(const TSentBatch&) = delete;
        TSentBatch& operator=(const TSentBatch&) = delete;
    };

    struct TJobState
    {
        struct TStreamQueuedState
        {
            TRoutedTaskSet Tasks;
            TExponentialThinnerPtr Thinner;
            bool NeedsPrefixTrim = false;
            i64 MemoryAttempt = 0;
            i64 MemoryLimit = 0;
            std::optional<TTaskId> ExclusiveId;
            std::optional<TTaskId> RequestedHeadId;

            TStreamQueuedState();
        };

        struct TTaskInfo
        {
            // Only queued tasks need ordering. Once accepted, keep the node for a possible reset.
            TRoutedTaskSet::const_iterator Position;
            TRoutedTaskSet::node_type Accepted;
        };

        TSharedRange<TStreamId> InputStreamOrder;
        THashMap<TStreamId, TStreamQueuedState> QueuedTasks;
        THashMap<TStreamId, i64> AcceptedCounts;
        absl::flat_hash_map<TMessageId, TTaskInfo, ::THash<TMessageId>> MessageIdToTaskInfo;

        void ResetAccepted() noexcept;
    };

    struct TStreamPlan;

    struct TLookahead
    {
        // This request is only a staging plan. Admission uses a freshly selected batch.
        TMessageServiceProxy::TReqPushMessagesPtr Request;
        TDynamicMessageDistributorSpecPtr Spec;
        TStreamSpecsPtr StreamSpecs;
        std::vector<TTaskId> TaskIds;
        i64 Bytes = 0;
    };

    struct TFailedTransfers
    {
        THashMap<TJobId, std::shared_ptr<const TError>> ByJob;
        std::weak_ptr<const TError> Current;
    };

    struct TLayoutMismatch
    {
        i64 Version = 0;
        TInstant ObservedAt;
        std::optional<i64> ReportedReceiverVersion;
        IStatusErrorStatePtr Error;
    };

private:
    const TMessageDistributorStatePtr State_;
    const NProfiling::TSensorsOwner DistributorSensorsOwner_;
    const TStreamSpecStoragePtr StreamSpecStorage_;
    const IInvokerPtr SerializedInvoker_;
    const IInvokerPtr PoolInvoker_;
    THashMap<TJobId, TJobState> JobStates_;
    TConnectionGrants Grants_;
    bool HasGrantError_ = false;

    std::unique_ptr<TFailedTransfers> FailedTransfers_;
    std::mutex TransferErrorMutex_;
    IStatusErrorStatePtr TransferError_;

    TParallelPushSender ParallelSender_;
    std::unique_ptr<TLookahead> Lookahead_;
    i64 LookaheadRetryBytes_ = 0;
    int RetryRecordLimit_ = MaxPushRecords;
    TBackoffStrategy DataRetryBackoff_{TExponentialBackoffOptions{
        .InvocationCount = std::numeric_limits<int>::max(),
        .MinBackoff = TDuration::MilliSeconds(100),
        .MaxBackoff = TDuration::Seconds(1),
        .BackoffMultiplier = 2.0,
    }};
    TInstant NextDataRetry_;
    i64 Attempt_ = 0;
    const std::string WorkerAddress_;

    TDuration BatchDuration_;
    TBatchLimiter BatchLimiter_;

    i64 Offset_ = 0;

    const TCancelableContextPtr CancelableContext_ = New<TCancelableContext>();

    std::optional<TGuid> ConnectionId_;

    NProfiling::TCounter PushMessagesTimeoutCounter_;
    THashMap<TStreamId, TWorkerConnectionPerStreamSensors> PerStreamSensors_;

    TInstant UpdateGaugesInstant_ = TInstant::Zero();

    std::optional<TLayoutMismatch> LayoutMismatch_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, SentTasksLock_);
    std::vector<TSentBatch> SentTasks_;

    friend class TMessageDistributorTestPeer;

    // Counts handed-off tasks in benchmarks.
    friend class TMessageDistributorBenchmarkPeer;

private:
    std::vector<TTask> DoStopJob(const TJobId& jobId) noexcept;

    void CheckJobsStopped() noexcept;

    void Reset() noexcept;

    void PushMessagesUntilCanceled();

    void DoSend() noexcept;

    void DoReconfigure(const TDynamicMessageDistributorSpecPtr& dynamicSpec) noexcept;

    // Return value: batch was full and successfully sent or not.
    bool DoRequest();

    void RequestTransferMemory(std::vector<TStreamPlan>* plans, const TOrderingTimestampBiases& ordering, TInstant now, i64 window, int recordLimit, bool carry);

    void UpdateLayoutMismatch(
        i64 sourceVersion,
        TInstant sourceObservedAt,
        std::optional<i64> receiverVersion,
        TInstant now);
    void ClearLayoutMismatch();
    bool TryDecodeGrants(TRange<TSharedRef> attachments);
    void SetGrantError(bool failed);
    void RecordTransferError(const NProto::TReqPushMessages& request, const TError& error, bool publish);
    void ForgetFailedTransferJob(const TJobId& jobId);
    void UpdateTransferError(const TError& error);
};

DEFINE_REFCOUNTED_TYPE(TWorkerConnection);

////////////////////////////////////////////////////////////////////////////////

class TMessageDistributor
    : public IMessageDistributor
{
public:
    TMessageDistributor(
        IJobDirectoryPtr jobDirectory,
        NRpc::IChannelFactoryPtr channelFactory,
        TStreamSpecStoragePtr streamSpecStorage,
        IStatusProfilerPtr statusProfiler = GetNullStatusProfiler());

    void Initialize();

    ~TMessageDistributor() override;

    void DistributeOutputMessages(
        TJobId fromJobId,
        std::deque<TDistributorOutputMessage>&& messages) override;

    void Reconfigure(TPipelineSpecPtr pipelineSpec, TDynamicPipelineSpecPtr dynamicPipelineSpec) override;

    void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo) override;

    TMessageDistributorStatusPtr GetStatus() const override;

protected:
    const NLogging::TLogger Logger;

private:
    //! Routing-thread state of a destination worker.
    struct TDestinationWorkerState
        : public TRefCounted
    {
        const TWorkerConnectionPtr Connection;

        //! Tasks routed in the current pass; batching amortizes the lock and invoker enqueue
        //! that a per-message send would pay.
        std::deque<TRoutedTask> PendingTasks;

        explicit TDestinationWorkerState(TWorkerConnectionPtr connection);
    };

    using TDestinationWorkerStatePtr = TIntrusivePtr<TDestinationWorkerState>;

    struct TDestinationJobState
    {
        const i64 RoutingGateGeneration;

        //! Null if no messages were routed to the job yet.
        TDestinationWorkerStatePtr Worker;

        explicit TDestinationJobState(i64 routingGateGeneration);
    };

    //! Destination of a task in a particular job directory snapshot.
    struct TTaskRoute
    {
        bool SourceJobAlive = false;
        //! Null for an unknown computation.
        std::optional<TKey> Key;
        //! Points into the snapshot; null when no executing partition owns the key.
        const TMessageRoute* Route = nullptr;
    };

    // Drives routing passes directly in benchmarks.
    friend class TMessageDistributorBenchmarkPeer;
    friend class TMessageDistributorTestPeer;

    const NProfiling::TProfiler Profiler_;
    const TMessageDistributorStatePtr State_;
    const IJobDirectoryPtr JobDirectory_;
    const NRpc::IChannelFactoryPtr ChannelFactory_;
    const TStreamSpecStoragePtr StreamSpecStorage_;
    const NConcurrency::TActionQueuePtr UnknownTasksThread_;
    const NConcurrency::IThreadPoolPtr ThreadPool_;
    const IInvokerPtr SerializedInvoker_;
    const NProfiling::TSensorsOwner SensorsOwner_;
    NProfiling::TGauge UnknownTaskQueueSizeGauge_;
    NProfiling::TCounter AddedUnknownTasks_;

    std::atomic<TTaskId> TaskIdCounter_ = 0;
    // Chains of tasks awaiting routing: fresh chains go to the back, chains returned from stopped
    // connections (older tasks) to the front, rejected chains back to the front. Routing never
    // context-switches, so this front/back order is the whole ordering guarantee.
    std::list<std::vector<TTask>> UnknownTasks_;
    // Total number of tasks across all chains in UnknownTasks_.
    i64 UnknownTaskCount_ = 0;

    //! Snapshot used for destination route lookup, advanced after the gate is set. Serialized-thread
    //! only. Source liveness uses the latest snapshot from JobDirectory_, not this one.
    TJobDirectorySnapshotPtr RoutingSnapshot_;

    THashMap<std::string, TDestinationWorkerStatePtr> DestinationWorkerStates_;
    THashMap<TJobId, TDestinationJobState> DestinationJobStates_;

    //! Gate: a newly added destination job becomes routable only after every job removed in the
    //! same reconfiguration has returned its tasks. Serialized-thread only.
    TFuture<void> CanRouteToNewJobsFuture_ = OKFuture;
    i64 RoutingGateGeneration_ = 0;
    i64 CompletedRoutingGateGeneration_ = 0;

private:
    static void ProcessUnknownTasks(TWeakPtr<TMessageDistributor> weakThis);

    //! Routes everything currently in UnknownTasks_; returns whether any task was routed.
    bool DoProcessUnknownTasks() noexcept;

    //! Computes the source liveness against |latestSnapshot| and the destination of each task against
    //! |routingSnapshot|.
    std::vector<TTaskRoute> ComputeTaskRoutes(
        const TJobDirectorySnapshotPtr& latestSnapshot,
        const TJobDirectorySnapshotPtr& routingSnapshot,
        const std::vector<TTask*>& tasks) noexcept;

    //! On success moves |task| to its worker's pending tasks; a worker that had none
    //! is added to |workersWithPendingTasks|.
    bool TryRouteTask(
        TTask& task,
        const TTaskRoute& taskRoute,
        i64 completedRoutingGateGeneration,
        std::vector<TDestinationWorkerState*>* workersWithPendingTasks) noexcept;

    void EnqueueProducedTasks(std::vector<TTask>&& tasks) noexcept;

    void ReturnTasksFromStoppedConnection(std::vector<TTask>&& tasks) noexcept;

    void DoOnWorkerRemoved(const std::string& workerAddress) noexcept;

    //! Stops removed jobs/workers, refreshes the routing gate and advances RoutingSnapshot_.
    void DoOnSnapshotPublished(const TJobDirectorySnapshotPtr& snapshot) noexcept;

    void UpdateRoutingGate(std::vector<TFuture<void>> gateFutures) noexcept;

    void DoReconfigure() noexcept;
};

DEFINE_REFCOUNTED_TYPE(TMessageDistributor);

////////////////////////////////////////////////////////////////////////////////

class TExponentialThinner
    : public TRefCounted
{
public:
    using TKey = TTaskKey;

public:
    TExponentialThinner() = default;
    ~TExponentialThinner() override;

    // O(log(N)).
    void Insert(TKey key, i64 size);

    // O(log(N)).
    void Erase(TKey key);

    //! Extracts all entries strictly preceding |key|.
    TExponentialThinnerPtr ExtractBefore(TKey key);

    // O(log(N) ^ 2).
    std::vector<std::pair<TSystemTimestamp, i64>> GetThinnedBuckets();

private:
    // Use treap data structure.

    struct TNode
    {
        TKey Key;
        ui32 Priority{};
        ui32 Size{};
        i64 SubtreeSize{};

        TNode* Left = nullptr;
        TNode* Right = nullptr;
    };

    using TNodePtr = TNode*;

private:
    void FixSubtree(TNodePtr root);
    void Split(TNodePtr root, TKey key, TNodePtr& left, TNodePtr& right);
    void Insert(TNodePtr& root, TNodePtr node);
    void Merge(TNodePtr& root, TNodePtr left, TNodePtr right);
    void Erase(TNodePtr& root, TKey key);
    void EraseTree(TNodePtr& root);

    // Search largest prefix with limitations.
    // |keyLimit| is strict, |sizeLimit| can be exceeded by one node.
    // Return value: (taken size, next node). Next node is null if limits are not reached.
    std::pair<i64, TNodePtr> FindLargestPrefix(TNodePtr root, TKey keyLimit, i64 sizeLimit);

private:
    TNodePtr Root_ = nullptr;
};

DEFINE_REFCOUNTED_TYPE(TExponentialThinner);

////////////////////////////////////////////////////////////////////////////////

template <typename TTaskIterateFunction, typename TSelectedCallback>
bool SelectTasksToSend(
    TTaskIterateFunction queuedTaskIterateFunction,
    const THashMap<std::pair<TStreamId, TComputationId>, TStreamOrderingParams>& streamOrderingParams,
    TInstant now,
    TConnectionGrants* grants,
    TWorkerConnection::TBatchLimiter& batchTotalLimiter,
    TSelectedCallback selectedCallback,
    TPushBudget* budget = nullptr,
    TPushBudget* nextBudget = nullptr)
{
    using TSet = TRoutedTaskSet;
    using TSetIterator = TSet::iterator;

    struct TState
    {
        TJobId JobId;
        TSetIterator It;
        TSet* Set = nullptr;
        TStreamOrderingParams OrderingParams;
        TSystemTimestamp StaleBound;
        i64* InflatedLimit = nullptr;
        TTransferCursor* Transfer = nullptr;
    };

    struct THeapElement
    {
        TTaskKey TaskKey;
        TState* State = nullptr;

        bool operator<(const THeapElement& other) const
        {
            return TaskKey < other.TaskKey;
        }
    };

#ifndef NDEBUG
    const auto& Logger = WorkerLogger();
#endif

    if (grants->IsDefinitelyEmpty()) {
        return false;
    }

    std::deque<TState> states;
    std::vector<THeapElement> heap;
    queuedTaskIterateFunction(grants, [&] (const auto& jobId, auto& tasks, i64* inflatedLimit, TTransferCursor* transfer = nullptr) {
        const auto it = transfer ? transfer->Next : tasks.begin();
        if (it != tasks.end()) {
            // The limit can only decrease during selection. A blocked front blocks the whole queue.
            if (!inflatedLimit || *inflatedLimit < InflatedByteSize(it->Task.Message->ByteSize)) {
                return;
            }

            const auto orderingParams = GetOrDefault(streamOrderingParams, std::pair<TStreamId, TComputationId>(it->Task.Message->StreamId, it->Task.ComputationId));
            auto& state = states.emplace_back(TState{
                .JobId = jobId,
                .It = it,
                .Set = &tasks,
                .OrderingParams = orderingParams,
                .StaleBound = GetStaleInputBoostBound(now, orderingParams.StaleInputBoostAge),
                .InflatedLimit = inflatedLimit,
                .Transfer = transfer,
            });
            heap.push_back(THeapElement{.TaskKey = it->GetPriority(state.OrderingParams, state.StaleBound), .State = &state});
        }
    });

    MakeHeap(heap.begin(), heap.end());
    auto dropFront = [&] {
        ExtractHeap(heap.begin(), heap.end());
        heap.pop_back();
    };
    auto advanceFront = [&] {
        auto* state = heap.front().State;
        if (++state->It != state->Set->end()) {
            heap.front().TaskKey = state->It->GetPriority(state->OrderingParams, state->StaleBound);
            AdjustHeapFront(heap.begin(), heap.end());
        } else {
            dropFront();
        }
    };

#ifndef NDEBUG
    absl::flat_hash_set<std::pair<TMessageId, TJobId>, ::THash<std::pair<TMessageId, TJobId>>> messageIds;
#endif

    while (!heap.empty()) {
        auto* state = heap.front().State;
        const auto it = state->It;

        // Charge the destination buffer's per-message inflation against the limit:
        // the input buffer accounts every accepted message as #InflatedByteSize() inflated bytes,
        // and |grants| are computed from that same inflated-byte budget
        // (TInputBuffer::RecalculateStreamLimits). Mirroring the inflation here keeps the source
        // and destination accounting in the same units.
        const i64 inflatedChargedSize = InflatedByteSize(it->Task.Message->ByteSize);
        if (*state->InflatedLimit < inflatedChargedSize) {
            dropFront();
            continue;
        }
        auto* transfer = state->Transfer;
        const auto wireSize = budget ? it->GetTransferSize().Wire : 0;
        const auto memory = transfer ? it->GetTransferSize().Memory : 0;
        const bool funded = !transfer || (transfer->Remaining >= memory && (!transfer->ExclusiveId || *transfer->ExclusiveId == it->Task.Id));
        if (!funded && !transfer->Revalidate && budget != nextBudget) {
            // Skipping a higher-priority head would invalidate the next group on replay.
            nextBudget = nullptr;
            dropFront();
            continue;
        }
        if (budget && !budget->TryCharge(*it->Task.Message, wireSize)) {
            budget->Full = true;
            if (!nextBudget || budget == nextBudget || !budget->RecordCount) {
                return budget->RecordCount > 0;
            }

            // Continue with the same heap front and only the credit left after the first group.
            budget = nextBudget;
            if (!budget->TryCharge(*it->Task.Message, wireSize)) {
                return true;
            }
        }
        *state->InflatedLimit -= inflatedChargedSize;
        if (transfer) {
            // Replay must compare the complete priority order before applying the memory limit.
            if (!funded) {
                if (budget == nextBudget) {
                    return true;
                }
                transfer->Missing = true;
            }
            transfer->Remaining -= memory;
            transfer->Next = std::next(it);
            auto* offer = transfer->Offer;
            if (budget == nextBudget) {
                offer->set_carried_memory(offer->carried_memory() + memory);
                offer->set_carried_inflated_bytes(offer->carried_inflated_bytes() + inflatedChargedSize);
            } else {
                transfer->AfterFirst = transfer->Next;
                transfer->OfferedInflatedBytes -= inflatedChargedSize;
                if (transfer->ExclusiveId) {
                    offer->set_exclusive_task_id(it->Task.Id);
                }
            }
        }

#ifndef NDEBUG
        const auto messageKey = std::pair(it->Task.Message->MessageId, state->JobId);
        auto [messageIdsIt, ok] = messageIds.emplace(messageKey);
        YT_TLOG_FATAL_UNLESS(ok, "There is duplicate of message in batch")
            .With("MessageId", it->Task.Message->MessageId)
            .With("JobId", state->JobId);
#endif

        selectedCallback(state->JobId, *it);

        batchTotalLimiter.Add(*it);
        if (batchTotalLimiter.IsFull()) {
            if (budget) {
                budget->Full = true;
            }
            return true;
        }

        advanceFront();
    }

    if (nextBudget && budget == nextBudget) {
        nextBudget->Full = nextBudget->RecordCount == nextBudget->RecordLimit ||
            nextBudget->Used == nextBudget->Limit ||
            nextBudget->DecodedBytes == nextBudget->Limit;
        return true;
    }

    return false;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
