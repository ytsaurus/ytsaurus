#include <yt/yt/flow/library/cpp/worker/message_distributor_detail.h>

#include <yt/yt/flow/library/cpp/common/distributing_tracker.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/payload_converter.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage_state.h>

#include <util/string/join.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/suspendable_invoker.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/rpc/null_channel.h>

#include <yt/yt/core/test_framework/framework.h>

#include <array>
#include <atomic>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

class TMessageDistributorTestPeer
{
public:
    static IInvokerPtr GetInvoker(const TMessageDistributorPtr& distributor)
    {
        return distributor->SerializedInvoker_;
    }

    static void AddWorkerConnection(
        const TMessageDistributorPtr& distributor,
        const std::string& address,
        const TWorkerConnectionPtr& connection)
    {
        EmplaceOrCrash(
            distributor->DestinationWorkerStates_,
            address,
            New<TMessageDistributor::TDestinationWorkerState>(connection));
    }

    static void PublishSnapshot(const TMessageDistributorPtr& distributor, const TJobDirectorySnapshotPtr& snapshot)
    {
        distributor->DoOnSnapshotPublished(snapshot);
    }

    static bool ProcessUnknownTasks(const TMessageDistributorPtr& distributor)
    {
        return distributor->DoProcessUnknownTasks();
    }

    static void UpdateRoutingGate(const TMessageDistributorPtr& distributor, std::vector<TFuture<void>> futures)
    {
        distributor->UpdateRoutingGate(std::move(futures));
    }

    static TFuture<void> GetRoutingGate(const TMessageDistributorPtr& distributor)
    {
        return distributor->CanRouteToNewJobsFuture_;
    }

    static i64 GetCompletedGeneration(const TMessageDistributorPtr& distributor)
    {
        return distributor->CompletedRoutingGateGeneration_;
    }

    static bool TryRouteTask(
        const TMessageDistributorPtr& distributor,
        TTask* task,
        const TMessageRoute& route,
        i64 completedGeneration)
    {
        TMessageDistributor::TTaskRoute taskRoute{
            .SourceJobAlive = true,
            .Route = &route,
        };
        std::vector<TMessageDistributor::TDestinationWorkerState*> workers;
        return distributor->TryRouteTask(*task, taskRoute, completedGeneration, &workers);
    }

    static std::vector<TTaskId> GetPendingTaskIds(const TMessageDistributorPtr& distributor)
    {
        std::vector<TTaskId> taskIds;
        for (const auto& [address, worker] : distributor->DestinationWorkerStates_) {
            for (const auto& task : worker->PendingTasks) {
                taskIds.push_back(task.Task.Id);
            }
        }

        return taskIds;
    }
};

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NConcurrency;
using namespace NYTree;
using namespace NYson;

using TSourceJobTaskQueues = std::vector<std::pair<TJobId, std::vector<std::pair<TStreamId, TRoutedTaskSet*>>>>;
using TSelectedBatch = THashMap<TJobId, THashMap<TStreamId, std::vector<TTaskKey>>>;

////////////////////////////////////////////////////////////////////////////////

const TWorkerConnection::TBatchLimiter UnlimitedBatcher(1e9, 1e9);

const TStreamId DefaultStreamId = "stream";
const TSystemTimestamp DefaultSystemTimestamp{1000500};

TComputationStreamSpecStoragePtr MakeStreamSpecStorage(const TStreamId& streamId, const NTableClient::TTableSchemaPtr& schema)
{
    auto streamSpec = New<TStreamSpec>();
    streamSpec->Schema = schema;
    THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> specs;
    specs[streamId][TStreamSpecId(1)] = streamSpec;
    return New<TComputationStreamSpecStorage>(
        New<TStreamSpecs>(specs),
        /*groupBySchema*/ New<NTableClient::TTableSchema>(),
        /*evaluatorCache*/ nullptr);
}

struct TTaskParameters
{
    TStreamId Stream = DefaultStreamId;
    TMessageId MessageId = TMessageId("<id>");
    TSystemTimestamp SystemTimestamp = DefaultSystemTimestamp;
    i64 ColumnSize = 1;
};

TRoutedTask MakeRoutedTask(TTaskParameters parameters, TTaskKey key = {})
{
    auto schema = ConvertTo<NTableClient::TTableSchemaPtr>(TYsonString(TStringBuf(R"""([{name="data"; type="string";};])""")));
    TMessageBuilder builder(parameters.Stream, schema);
    builder.Payload().SetValue(NTableClient::MakeUnversionedStringValue(std::string(parameters.ColumnSize, 'X'), 0));
    builder.SetMessageId(parameters.MessageId);
    builder.SetSystemTimestamp(parameters.SystemTimestamp);
    builder.SetAlignmentTimestamp(key.AlignmentTimestamp);
    builder.SetEventTimestamp(parameters.SystemTimestamp);
    auto message = builder.Finish();
    return TRoutedTask{.Task = {.Id = key.TaskId, .AlignmentTimestamp = key.AlignmentTimestamp, .Message = New<TOutputMessage>(std::move(message), MakeStreamSpecStorage(parameters.Stream, schema))}};
}

void SendTask(const TWorkerConnectionPtr& connection, TRoutedTask task)
{
    std::deque<TRoutedTask> tasks;
    tasks.push_back(std::move(task));
    connection->Send(std::move(tasks));
}

auto MakeQueuedTaskIterateFunction(const TSourceJobTaskQueues& queues)
{
    return [&] (auto&& callback) {
        for (auto& [jobId, jobQueues] : queues) {
            for (auto& [streamId, tasks] : jobQueues) {
                callback(jobId, streamId, *tasks);
            }
        }
    };
}

auto MakeSelectedCallback(TSelectedBatch& selectedBatch)
{
    return [&] (const TJobId& jobId, const TRoutedTask& task) {
        selectedBatch[jobId][task.Task.Message->StreamId].push_back(task.Task.GetKey());
    };
}

// Fix StreamId in all tasks to match the stream they are placed in.
TSourceJobTaskQueues FixStream(TSourceJobTaskQueues&& queues)
{
    for (auto& [jobId, jobQueues] : queues) {
        for (auto& [streamId, tasks] : jobQueues) {
            TRoutedTaskSet fixed;
            while (!tasks->empty()) {
                auto node = tasks->extract(tasks->begin());
                TMessage modifiedMessage = *node.value().Task.Message;
                modifiedMessage.StreamId = streamId;
                auto streamSpecStorage = MakeStreamSpecStorage(streamId, modifiedMessage.PayloadSchema);
                node.value().Task.Message = New<TOutputMessage>(std::move(modifiedMessage), std::move(streamSpecStorage));
                fixed.insert(std::move(node));
            }
            *tasks = std::move(fixed);
        }
    }
    return queues;
}

////////////////////////////////////////////////////////////////////////////////

//! Test job directory with explicitly supplied snapshots.
class TFixedJobDirectory
    : public IJobDirectory
{
public:
    explicit TFixedJobDirectory(THashSet<TJobId> aliveJobs)
        : Snapshot_(New<TJobDirectorySnapshot>(
            /*groupBySchemas*/ THashMap<TComputationId, NTableClient::TTableSchemaPtr>{},
            /*converterCache*/ nullptr,
            /*computations*/ THashMap<TComputationId, TJobDirectorySnapshot::TComputationRouting>{},
            /*routableJobs*/ aliveJobs,
            /*aliveJobs*/ aliveJobs,
            /*workers*/ THashSet<std::string>{},
            NLogging::TLogger()))
    { }

    explicit TFixedJobDirectory(TJobDirectorySnapshotPtr snapshot)
        : Snapshot_(std::move(snapshot))
    { }

    void SetSnapshot(TJobDirectorySnapshotPtr snapshot)
    {
        Snapshot_.Store(std::move(snapshot));
    }

    void Reconfigure(const TFlowLayoutPtr& /*flowLayout*/, const TPipelineSpecPtr& /*pipelineSpec*/) override
    { }

    TJobDirectorySnapshotPtr GetSnapshot() const override
    {
        return Snapshot_.Acquire();
    }

    i64 GetPartitionCount(const TComputationId& /*computationId*/) const override
    {
        return 0;
    }

    std::optional<TMessageRoute> FindRouteByKey(const TComputationId& /*computationId*/, const TKey& /*key*/) const override
    {
        return std::nullopt;
    }

    DEFINE_SIGNAL_OVERRIDE(TSnapshotPublishedSignature, SnapshotPublished);

private:
    TAtomicIntrusivePtr<TJobDirectorySnapshot> Snapshot_;
};

////////////////////////////////////////////////////////////////////////////////

TMessageDistributorPtr MakeDistributor()
{
    return New<TMessageDistributor>(
        New<TFixedJobDirectory>(THashSet<TJobId>{}),
        NRpc::GetNullChannelFactory(),
        New<TStreamSpecStorage>(New<TVersionedStreamSpecStorageState>(), /*converterCache*/ nullptr));
}

void RunOnRoutingInvoker(const TMessageDistributorPtr& distributor, const TClosure& callback)
{
    WaitFor(BIND(callback).AsyncVia(TMessageDistributorTestPeer::GetInvoker(distributor)).Run())
        .ThrowOnError();
}

TEST(TMessageDistributorTest, SnapshotTransitionWaitsForOldJobReturn)
{
    const auto sourceJobId = TJobId(TGuid(0, 1));
    const auto oldJobId = TJobId(TGuid(0, 2));
    const auto replacementJobId = TJobId(TGuid(0, 3));
    const TComputationId computationId("computation");
    const std::string oldAddress("old-worker");
    const std::string replacementAddress("replacement-worker");
    auto converterCache = CreatePayloadConverterCache(/*evaluatorCache*/ nullptr);
    auto groupBySchema = ConvertTo<NTableClient::TTableSchemaPtr>(TYsonString(TStringBuf(
        R"([{name=data;type=string;sort_order=ascending}])")));
    auto makeSnapshot = [&] (TJobId destinationJobId, const std::string& address) {
        auto range = UniversalKeyRange();
        THashMap<TComputationId, TJobDirectorySnapshot::TComputationRouting> computations;
        computations[computationId].UpperKeyToRoute.emplace_back(
            range.Upper,
            TMessageRoute(TPartitionId(TGuid(0, 4)), destinationJobId, address, range));
        return New<TJobDirectorySnapshot>(
            THashMap<TComputationId, NTableClient::TTableSchemaPtr>{{computationId, groupBySchema}},
            converterCache,
            std::move(computations),
            THashSet<TJobId>{destinationJobId},
            THashSet<TJobId>{sourceJobId, destinationJobId},
            THashSet<std::string>{oldAddress, replacementAddress},
            NLogging::TLogger());
    };
    auto jobDirectory = New<TFixedJobDirectory>(makeSnapshot(oldJobId, oldAddress));
    auto streamSpecStorage = New<TStreamSpecStorage>(New<TVersionedStreamSpecStorageState>(), converterCache);
    auto distributor = New<TMessageDistributor>(jobDirectory, NRpc::GetNullChannelFactory(), streamSpecStorage);
    auto connectionState = New<TMessageDistributorState>(jobDirectory);
    auto actionQueue = New<TActionQueue>("SnapshotReturnTest");
    auto oldInvoker = CreateSuspendableInvoker(CreateSerializedInvoker(actionQueue->GetInvoker()));
    auto replacementInvoker = CreateSerializedInvoker(actionQueue->GetInvoker());
    auto makeConnection = [&] (const std::string& address, const IInvokerPtr& invoker) {
        return New<TWorkerConnection>(
            connectionState,
            NRpc::CreateNullChannel(address),
            address,
            streamSpecStorage,
            invoker,
            actionQueue->GetInvoker(),
            NProfiling::TSensorsOwner());
    };
    // Leave the connections unstarted so handoffs remain observable without RPC traffic.
    auto oldConnection = makeConnection(oldAddress, oldInvoker);
    auto replacementConnection = makeConnection(replacementAddress, replacementInvoker);
    RunOnRoutingInvoker(distributor, BIND([distributor, oldAddress, replacementAddress, oldConnection, replacementConnection] {
        TMessageDistributorTestPeer::AddWorkerConnection(distributor, oldAddress, oldConnection);
        TMessageDistributorTestPeer::AddWorkerConnection(distributor, replacementAddress, replacementConnection);
    }));

    auto enqueueMessage = [&] (const TMessageId& messageId) {
        std::deque<TDistributorOutputMessage> messages;
        messages.push_back({
            .ComputationId = computationId,
            .Message = MakeRoutedTask({.MessageId = messageId}, {DefaultSystemTimestamp, 0}).Task.Message,
        });
        distributor->DistributeOutputMessages(sourceJobId, std::move(messages));
    };
    enqueueMessage(TMessageId("older"));
    RunOnRoutingInvoker(distributor, BIND([distributor] {
        EXPECT_TRUE(TMessageDistributorTestPeer::ProcessUnknownTasks(distributor));
    }));
    WaitFor(BIND([] {
    }).AsyncVia(oldInvoker)
            .Run())
        .ThrowOnError();
    WaitFor(oldInvoker->Suspend())
        .ThrowOnError();
    auto resumeGuard = Finally([oldInvoker] {
        if (oldInvoker->IsSuspended()) {
            oldInvoker->Resume();
        }
    });

    auto replacementSnapshot = makeSnapshot(replacementJobId, replacementAddress);
    RunOnRoutingInvoker(distributor, BIND([distributor, jobDirectory, replacementSnapshot] {
        jobDirectory->SetSnapshot(replacementSnapshot);
        TMessageDistributorTestPeer::PublishSnapshot(distributor, replacementSnapshot);
    }));
    enqueueMessage(TMessageId("newer"));
    RunOnRoutingInvoker(distributor, BIND([distributor] {
        EXPECT_FALSE(TMessageDistributorTestPeer::GetRoutingGate(distributor).IsSet());
        EXPECT_FALSE(TMessageDistributorTestPeer::ProcessUnknownTasks(distributor));
    }));
    auto futureBeforeReturn = replacementConnection->StopJob(replacementJobId);
    WaitFor(futureBeforeReturn.AsVoid())
        .ThrowOnError();
    EXPECT_TRUE(futureBeforeReturn.AsUnique().GetOrCrash().ValueOrThrow().empty());

    oldInvoker->Resume();
    WaitFor(BIND([distributor] {
        return TMessageDistributorTestPeer::GetRoutingGate(distributor);
    }).AsyncVia(TMessageDistributorTestPeer::GetInvoker(distributor))
            .Run())
        .ThrowOnError();
    RunOnRoutingInvoker(distributor, BIND([distributor] {
        EXPECT_TRUE(TMessageDistributorTestPeer::ProcessUnknownTasks(distributor));
    }));
    auto futureAfterReturn = replacementConnection->StopJob(replacementJobId);
    WaitFor(futureAfterReturn.AsVoid())
        .ThrowOnError();
    auto returnedTasks = futureAfterReturn.AsUnique().GetOrCrash().ValueOrThrow();
    ASSERT_EQ(returnedTasks.size(), 2u);
    EXPECT_EQ(returnedTasks[0].Message->MessageId, TMessageId("older"));
    EXPECT_EQ(returnedTasks[1].Message->MessageId, TMessageId("newer"));
}

TEST(TMessageDistributorTest, RoutingGenerationCutoffPreservesSameKeyOrder)
{
    auto distributor = MakeDistributor();
    auto gatePromise = NewPromise<void>();
    auto tasks = std::make_shared<std::array<TTask, 2>>();
    (*tasks)[0] = std::move(MakeRoutedTask({}, {DefaultSystemTimestamp, 0}).Task);
    (*tasks)[1] = std::move(MakeRoutedTask({}, {DefaultSystemTimestamp, 1}).Task);
    TMessageRoute route(TPartitionId(TGuid(0, 1)), TJobId(TGuid(0, 2)), "worker", UniversalKeyRange());

    auto cutoff = std::make_shared<i64>();
    WaitFor(BIND([distributor, tasks, gatePromise, route, cutoff] {
        TMessageDistributorTestPeer::UpdateRoutingGate(distributor, {gatePromise.ToFuture()});
        *cutoff = TMessageDistributorTestPeer::GetCompletedGeneration(distributor);
        EXPECT_FALSE(TMessageDistributorTestPeer::TryRouteTask(distributor, &(*tasks)[0], route, *cutoff));

        gatePromise.Set();

        return TMessageDistributorTestPeer::GetRoutingGate(distributor);
    }).AsyncVia(TMessageDistributorTestPeer::GetInvoker(distributor))
            .Run())
        .ThrowOnError();

    RunOnRoutingInvoker(distributor, BIND([distributor, tasks, route, cutoff] {
        const auto nextCutoff = TMessageDistributorTestPeer::GetCompletedGeneration(distributor);
        EXPECT_EQ(nextCutoff, 1);
        EXPECT_FALSE(TMessageDistributorTestPeer::TryRouteTask(distributor, &(*tasks)[1], route, *cutoff));
        EXPECT_TRUE(TMessageDistributorTestPeer::GetPendingTaskIds(distributor).empty());

        EXPECT_TRUE(TMessageDistributorTestPeer::TryRouteTask(distributor, &(*tasks)[0], route, nextCutoff));
        EXPECT_TRUE(TMessageDistributorTestPeer::TryRouteTask(distributor, &(*tasks)[1], route, nextCutoff));
        EXPECT_THAT(TMessageDistributorTestPeer::GetPendingTaskIds(distributor), ::testing::ElementsAre(0, 1));
    }));
}

TEST(TMessageDistributorTest, OlderDestinationRetainsCompletedGeneration)
{
    auto distributor = MakeDistributor();
    auto newerGatePromise = NewPromise<void>();
    auto tasks = std::make_shared<std::array<TTask, 2>>();
    (*tasks)[0] = std::move(MakeRoutedTask({}, {DefaultSystemTimestamp, 0}).Task);
    (*tasks)[1] = std::move(MakeRoutedTask({}, {DefaultSystemTimestamp, 1}).Task);
    TMessageRoute olderRoute(TPartitionId(TGuid(0, 1)), TJobId(TGuid(0, 2)), "worker", UniversalKeyRange());
    TMessageRoute newerRoute(TPartitionId(TGuid(0, 3)), TJobId(TGuid(0, 4)), "worker", UniversalKeyRange());

    RunOnRoutingInvoker(distributor, BIND([distributor, tasks, olderRoute] {
        TMessageDistributorTestPeer::UpdateRoutingGate(distributor, {OKFuture});
        EXPECT_FALSE(TMessageDistributorTestPeer::TryRouteTask(distributor, &(*tasks)[0], olderRoute, /*completedGeneration*/ 0));
    }));

    RunOnRoutingInvoker(distributor, BIND([distributor, tasks, olderRoute, newerRoute, newerGatePromise] {
        TMessageDistributorTestPeer::UpdateRoutingGate(distributor, {newerGatePromise.ToFuture()});
        const auto cutoff = TMessageDistributorTestPeer::GetCompletedGeneration(distributor);
        EXPECT_EQ(cutoff, 1);
        EXPECT_TRUE(TMessageDistributorTestPeer::TryRouteTask(distributor, &(*tasks)[0], olderRoute, cutoff));
        EXPECT_FALSE(TMessageDistributorTestPeer::TryRouteTask(distributor, &(*tasks)[1], newerRoute, cutoff));
        EXPECT_THAT(TMessageDistributorTestPeer::GetPendingTaskIds(distributor), ::testing::ElementsAre(0));
        newerGatePromise.Set();
    }));
}

TEST(TMessageDistributorTest, RoutingGatePublicationPrecedesSuccessorCompletion)
{
    auto distributor = MakeDistributor();
    auto intermediateChecked = NewPromise<void>();
    auto futureFailedGate = MakeFuture<void>(TError("Stopped job failed"));

    RunOnRoutingInvoker(distributor, BIND([distributor, intermediateChecked, futureFailedGate] {
        TMessageDistributorTestPeer::UpdateRoutingGate(distributor, {OKFuture});
        EXPECT_FALSE(TMessageDistributorTestPeer::GetRoutingGate(distributor).IsSet());
        TMessageDistributorTestPeer::UpdateRoutingGate(distributor, {futureFailedGate});
        EXPECT_EQ(TMessageDistributorTestPeer::GetCompletedGeneration(distributor), 0);

        // The first input is ready, but its queued publication is still a dependency of the second gate.
        TMessageDistributorTestPeer::GetInvoker(distributor)->Invoke(BIND([distributor, intermediateChecked] {
            EXPECT_EQ(TMessageDistributorTestPeer::GetCompletedGeneration(distributor), 1);
            EXPECT_FALSE(TMessageDistributorTestPeer::GetRoutingGate(distributor).IsSet());
            intermediateChecked.Set();
        }));
    }));

    WaitFor(intermediateChecked.ToFuture())
        .ThrowOnError();
    RunOnRoutingInvoker(distributor, BIND([distributor] {
        EXPECT_EQ(TMessageDistributorTestPeer::GetCompletedGeneration(distributor), 2);
        EXPECT_TRUE(TMessageDistributorTestPeer::GetRoutingGate(distributor).IsSet());
    }));
}

////////////////////////////////////////////////////////////////////////////////

TEST(TMessageDistributorTest, ExponentiallyThinnerSimple)
{
    auto thinner = New<TExponentialThinner>();

    auto key = TTaskKey{DefaultSystemTimestamp, 0};
    thinner->Insert(key, 100);
    auto buckets = thinner->GetThinnedBuckets();
    ASSERT_EQ(buckets.size(), 1u);
    EXPECT_EQ(buckets[0].first, DefaultSystemTimestamp);
    EXPECT_EQ(buckets[0].second, 100);
    thinner->Erase(key);

    ASSERT_DEATH(thinner->Erase(key), "YT_VERIFY");
}

TEST(TMessageDistributorTest, ExponentiallyThinnerBig)
{
    constexpr i64 elementsCount = 100'000;
    constexpr i64 getBucketsOperations = 100'000;
    constexpr i64 elementSize = 100;

    auto thinner = New<TExponentialThinner>();

    std::vector<TTaskKey> keys;
    for (i64 i = 0; i < elementsCount; ++i) {
        keys.push_back(TTaskKey{TSystemTimestamp(i), i});
    }

    for (auto key : keys) {
        thinner->Insert(key, elementSize);
    }

    for (i64 i = 0; i < getBucketsOperations; ++i) {
        auto buckets = thinner->GetThinnedBuckets();

        ASSERT_EQ(buckets.size(), 17u);

        auto totalSize = 0;
        for (const auto& [systemTimestamp, size] : buckets) {
            totalSize += size;
        }
        ASSERT_EQ(totalSize, elementsCount * elementSize) << ConvertToYsonString(buckets, NYson::EYsonFormat::Text).ToString();

        auto key = keys[RandomNumber<ui64>() % keys.size()];
        thinner->Erase(key);
        thinner->Insert(key, elementSize);
    }

    for (auto key : keys) {
        thinner->Erase(key);
    }
}

////////////////////////////////////////////////////////////////////////////////

THashMap<std::pair<TJobId, TStreamId>, i64> MakeUnlimitedNextBatchByteLimit(const TSourceJobTaskQueues& queues)
{
    THashMap<std::pair<TJobId, TStreamId>, i64> inflatedNextBatchByteLimit;
    for (const auto& [jobId, jobQueues] : queues) {
        for (const auto& [streamId, tasks] : jobQueues) {
            inflatedNextBatchByteLimit[std::pair{jobId, streamId}] = 1e9;
        }
    }
    return inflatedNextBatchByteLimit;
}

std::vector<std::string> SelectMessageIds(
    const TSourceJobTaskQueues& queues,
    const THashMap<std::pair<TStreamId, TComputationId>, TStreamOrderingParams>& orderingParams,
    TInstant now)
{
    std::vector<std::string> messageIds;
    auto batcher = UnlimitedBatcher;
    SelectTasksToSend(
        MakeQueuedTaskIterateFunction(queues),
        orderingParams,
        now,
        MakeUnlimitedNextBatchByteLimit(queues),
        batcher,
        [&] (const TJobId& /*jobId*/, const TRoutedTask& task) {
            messageIds.emplace_back(task.Task.Message->MessageId.Underlying());
        });
    return messageIds;
}

TEST(TMessageDistributorTest, SelectTasksToSendTrivialCases)
{
    {
        auto batcher = UnlimitedBatcher;

        TSelectedBatch result;
        auto batchIsFull = SelectTasksToSend(MakeQueuedTaskIterateFunction({}), {}, TInstant::Zero(), {}, batcher, MakeSelectedCallback(result));
        ASSERT_TRUE(result.empty());
        ASSERT_FALSE(batchIsFull);
    }
    {
        TRoutedTaskSet tasks;
        tasks.insert(MakeRoutedTask({}, {DefaultSystemTimestamp, 0}));
        const TSourceJobTaskQueues queues = FixStream({
            {TJobId(), {{DefaultStreamId, &tasks}}},
        });
        auto batcher = UnlimitedBatcher;
        TSelectedBatch result;
        auto batchIsFull = SelectTasksToSend(
            MakeQueuedTaskIterateFunction(queues),
            {},
            TInstant::Zero(),
            MakeUnlimitedNextBatchByteLimit(queues),
            batcher,
            MakeSelectedCallback(result));
        ASSERT_EQ(result.size(), 1u);
        ASSERT_EQ(tasks.size(), 1u); // Not modified.
        ASSERT_FALSE(batchIsFull);
        const auto& selectedTasks = result.at(TJobId{}).at(DefaultStreamId);
        ASSERT_EQ(selectedTasks.size(), 1u);
        ASSERT_EQ(selectedTasks[0].AlignmentTimestamp, DefaultSystemTimestamp);
    }
}

TEST(TMessageDistributorTest, SelectTasksToSendDuplicate)
{
#ifdef NDEBUG
    GTEST_SKIP() << "Duplicate detection is compiled in only under NDEBUG-less builds.";
#else
    // Tasks with the same MessageId but different keys — duplicate detection is by MessageId.
    TRoutedTaskSet tasks;
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("1")}, {DefaultSystemTimestamp, 0}));
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("2")}, {DefaultSystemTimestamp, 1}));
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("1")}, {DefaultSystemTimestamp, 2}));
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("3")}, {DefaultSystemTimestamp, 3}));
    const TSourceJobTaskQueues queues = FixStream({
        {TJobId(), {{DefaultStreamId, &tasks}}},
    });
    auto batcher = UnlimitedBatcher;
    TSelectedBatch result;
    ASSERT_DEATH(
        SelectTasksToSend(MakeQueuedTaskIterateFunction(queues), {}, TInstant::Zero(), MakeUnlimitedNextBatchByteLimit(queues), batcher, MakeSelectedCallback(result)),
        "duplicate");
#endif
}

TEST(TMessageDistributorTest, SelectTasksToSendNextBatchLimit)
{
    TRoutedTaskSet tasks;
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("0"), .ColumnSize = 10000}, {DefaultSystemTimestamp, 0}));
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("1"), .ColumnSize = 10000}, {DefaultSystemTimestamp, 1}));
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("2"), .ColumnSize = 10000}, {DefaultSystemTimestamp, 2}));
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("3"), .ColumnSize = 10000}, {DefaultSystemTimestamp, 3}));
    const TSourceJobTaskQueues queues = FixStream({
        {TJobId(), {{DefaultStreamId, &tasks}}},
    });
    const THashMap<std::pair<TJobId, TStreamId>, i64> inflatedNextBatchByteLimit = {
        {std::pair{TJobId(), DefaultStreamId}, 37000},
    };
    auto batcher = UnlimitedBatcher;
    TSelectedBatch result;
    SelectTasksToSend(
        MakeQueuedTaskIterateFunction(queues),
        {},
        TInstant::Zero(),
        inflatedNextBatchByteLimit,
        batcher,
        MakeSelectedCallback(result));
    ASSERT_EQ(tasks.size(), 4u); // Not modified.
    const auto& selectedTasks = result.at(TJobId{}).at(DefaultStreamId);
    ASSERT_EQ(selectedTasks.size(), 3u); // Limited.
}

TEST(TMessageDistributorTest, SelectTasksToSendTotalLimit)
{
    TRoutedTaskSet tasks;
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("0"), .ColumnSize = 10000}, {DefaultSystemTimestamp, 0}));
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("1"), .ColumnSize = 10000}, {DefaultSystemTimestamp, 1}));
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("2"), .ColumnSize = 10000}, {DefaultSystemTimestamp, 2}));
    tasks.insert(MakeRoutedTask({.MessageId = TMessageId("3"), .ColumnSize = 10000}, {DefaultSystemTimestamp, 3}));
    const TSourceJobTaskQueues& queues = FixStream({
        {TJobId(), {{DefaultStreamId, &tasks}}},
    });

    TWorkerConnection::TBatchLimiter batcher(3, 35000);
    TSelectedBatch result;
    auto batchIsFull = SelectTasksToSend(
        MakeQueuedTaskIterateFunction(queues),
        {},
        TInstant::Zero(),
        MakeUnlimitedNextBatchByteLimit(queues),
        batcher,
        MakeSelectedCallback(result));
    ASSERT_TRUE(batchIsFull);

    ASSERT_EQ(tasks.size(), 4u); // Not modified.
    const auto& selectedTasks = result.at(TJobId{}).at(DefaultStreamId);
    ASSERT_EQ(selectedTasks.size(), 3u); // Limited.
}

TEST(TMessageDistributorTest, SelectTasksToSendPriority)
{
    // Keys encode ordering: AlignmentTimestamp is the primary sort key, TaskId is secondary.
    // B0 has a smaller AlignmentTimestamp so it comes first.
    // Within the same AlignmentTimestamp, tasks are ordered by TaskId: A0(0), A1(1), C2(2), A3(3), C4(4), A5(5).
    TRoutedTaskSet tasksA;
    tasksA.insert(MakeRoutedTask({.MessageId = TMessageId("A0")}, {DefaultSystemTimestamp, 0}));
    tasksA.insert(MakeRoutedTask({.MessageId = TMessageId("A1")}, {DefaultSystemTimestamp, 1}));
    tasksA.insert(MakeRoutedTask({.MessageId = TMessageId("A3")}, {DefaultSystemTimestamp, 3}));
    tasksA.insert(MakeRoutedTask({.MessageId = TMessageId("A5")}, {DefaultSystemTimestamp, 5}));
    TRoutedTaskSet tasksB;
    tasksB.insert(MakeRoutedTask({.MessageId = TMessageId("B0")}, {TSystemTimestamp{DefaultSystemTimestamp.Underlying() - 1}, 0}));
    TRoutedTaskSet tasksC;
    tasksC.insert(MakeRoutedTask({.MessageId = TMessageId("C2")}, {DefaultSystemTimestamp, 2}));
    tasksC.insert(MakeRoutedTask({.MessageId = TMessageId("C4")}, {DefaultSystemTimestamp, 4}));
    const TSourceJobTaskQueues& queues = FixStream({
        {TJobId(TGuid(0, 1)), {{DefaultStreamId, &tasksA}, {TStreamId(Concat<std::string>(DefaultStreamId.Underlying(), "-C")), &tasksC}}},
        {TJobId(TGuid(0, 2)), {{DefaultStreamId, &tasksB}}},
    });

    std::vector<std::string> messageIds;
    while (true) {
        TWorkerConnection::TBatchLimiter batcher(1, 35000);

        TSelectedBatch result;
        SelectTasksToSend(
            MakeQueuedTaskIterateFunction(queues),
            {},
            TInstant::Zero(),
            MakeUnlimitedNextBatchByteLimit(queues),
            batcher,
            MakeSelectedCallback(result));
        if (result.empty()) {
            break;
        }
        ASSERT_EQ(result.size(), 1u);
        const auto jobId = result.begin()->first;
        ASSERT_EQ(result.begin()->second.size(), 1u);
        const auto streamId = result.begin()->second.begin()->first;
        ASSERT_EQ(result[jobId][streamId].size(), 1u);
        const auto taskKey = result[jobId][streamId].front();
        auto& tasks = *FindIf(
            FindIf(
                queues,
                [&] (const auto& x) {
                    return x.first == jobId;
                })
                ->second,
            [&] (const auto& x) {
                return x.first == streamId;
            })
            ->second;
        const auto taskIt = tasks.find(taskKey);
        ASSERT_NE(taskIt, tasks.end());
        messageIds.emplace_back(taskIt->Task.Message->MessageId.Underlying());
        tasks.erase(taskIt);
    }

    ASSERT_THAT(messageIds, ::testing::ElementsAre("B0", "A0", "A1", "C2", "A3", "C4", "A5"));
}

TEST(TMessageDistributorTest, SelectTasksToSendStreamPriority)
{
    const TStreamId backfillStreamId("backfill");
    TRoutedTaskSet urgentTasks;
    urgentTasks.insert(MakeRoutedTask({.MessageId = TMessageId("U0")}, {DefaultSystemTimestamp, 0}));
    urgentTasks.insert(MakeRoutedTask({.MessageId = TMessageId("U1")}, {DefaultSystemTimestamp, 1}));
    TRoutedTaskSet backfillTasks;
    backfillTasks.insert(MakeRoutedTask({.MessageId = TMessageId("B2")}, {TSystemTimestamp(1), 2}));
    const TSourceJobTaskQueues queues = FixStream({
        {TJobId(), {{DefaultStreamId, &urgentTasks}, {backfillStreamId, &backfillTasks}}},
    });

    // Without priorities the backfill goes first because of its smaller timestamp.
    EXPECT_THAT(SelectMessageIds(queues, {}, TInstant::Zero()), ::testing::ElementsAre("B2", "U0", "U1"));
    // A demoted backfill is sent after the default-priority stream.
    EXPECT_THAT(
        SelectMessageIds(
            queues,
            {{std::pair(backfillStreamId, TComputationId()), TStreamOrderingParams{.Priority = -1}}},
            TInstant::Zero()),
        ::testing::ElementsAre("U0", "U1", "B2"));
}

TEST(TMessageDistributorTest, SelectTasksToSendStaleInputBoost)
{
    const auto now = TInstant::Seconds(100'000);
    const auto boostAge = TDuration::Seconds(1'000);
    const TStreamId backfillStreamId("backfill");
    TRoutedTaskSet urgentTasks;
    urgentTasks.insert(MakeRoutedTask(
        {.MessageId = TMessageId("U0"), .SystemTimestamp = TSystemTimestamp(now.Seconds() - 10)},
        {TSystemTimestamp(now.Seconds() - 10), 0}));
    TRoutedTaskSet backfillTasks;
    backfillTasks.insert(MakeRoutedTask(
        {.MessageId = TMessageId("B1"), .SystemTimestamp = TSystemTimestamp(now.Seconds() - 2 * boostAge.Seconds())},
        {TSystemTimestamp(now.Seconds() - 2 * boostAge.Seconds()), 1}));
    const TSourceJobTaskQueues queues = FixStream({
        {TJobId(), {{DefaultStreamId, &urgentTasks}, {backfillStreamId, &backfillTasks}}},
    });

    auto selectMessageIds = [&] (TDuration staleInputBoostAge) {
        return SelectMessageIds(
            queues,
            {
                {std::pair(DefaultStreamId, TComputationId()), {.Priority = MaxStreamPriority, .StaleInputBoostAge = staleInputBoostAge}},
                {std::pair(backfillStreamId, TComputationId()), {.Priority = -1, .StaleInputBoostAge = staleInputBoostAge}},
            },
            now);
    };

    // A stale demoted task goes before a fresh task of the highest priority.
    EXPECT_THAT(selectMessageIds(boostAge), ::testing::ElementsAre("B1", "U0"));
    // A zero age disables the boost.
    EXPECT_THAT(selectMessageIds(TDuration::Zero()), ::testing::ElementsAre("U0", "B1"));
}

////////////////////////////////////////////////////////////////////////////////

TEST(TMessageDistributorTest, WorkerConnectionLiveDuplicateDies)
{
    auto triggerLiveDuplicate = [] {
        const auto sourceJob = TJobId(TGuid(0, 1));
        const auto destinationJob = TJobId(TGuid(0, 2));
        auto actionQueue = New<TActionQueue>("DistDeathTest");
        auto connection = New<TWorkerConnection>(
            New<TMessageDistributorState>(New<TFixedJobDirectory>(THashSet<TJobId>{sourceJob, destinationJob})),
            NRpc::CreateNullChannel("destination-worker"),
            /*workerAddress*/ "destination-worker",
            New<TStreamSpecStorage>(/*converterCache*/ nullptr),
            CreateSerializedInvoker(actionQueue->GetInvoker()),
            /*poolInvoker*/ actionQueue->GetInvoker(),
            NProfiling::TSensorsOwner());

        auto firstTask = MakeRoutedTask({.MessageId = TMessageId("dup")}, {DefaultSystemTimestamp, 0});
        firstTask.DestinationJobId = destinationJob;
        firstTask.Task.SourceJobId = sourceJob;

        auto duplicateTask = MakeRoutedTask({.MessageId = TMessageId("dup")}, {DefaultSystemTimestamp, 1});
        duplicateTask.DestinationJobId = destinationJob;
        duplicateTask.Task.SourceJobId = sourceJob;

        SendTask(connection, std::move(firstTask));
        SendTask(connection, std::move(duplicateTask));
        WaitFor(connection->StopJob(destinationJob).AsVoid()).ThrowOnError();
    };

    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(triggerLiveDuplicate(), "Duplicate message has a surviving copy from a live source job");
}

////////////////////////////////////////////////////////////////////////////////

// Regression for the distributor dedup losing a live successor's callback.
//
// When a source job dies and its successor replays the same output, the duplicate reaches the
// destination connection while the earlier (predecessor) copy is still queued/accepted. The dedup must
// adopt the live successor's SourceJobId (and OnDistributed) onto the surviving task. Otherwise the
// surviving task keeps the dead predecessor's SourceJobId, and once a destination StopJob re-routes it,
// the distributor drops it (DoProcessUnknownTasks' IsJobAlive check), losing the successor's callback —
// the destination never reports processing-finished and the source's output stays stuck.
TEST(TMessageDistributorTest, WorkerConnectionDedupAdoptsLiveSuccessor)
{
    const auto deadSourceJob = TJobId(TGuid(0, 1));
    const auto liveSourceJob = TJobId(TGuid(0, 2));
    const auto destinationJob = TJobId(TGuid(0, 3));

    // The predecessor is gone from the layout; only its successor (and the destination) is alive.
    auto jobDirectory = New<TFixedJobDirectory>(THashSet<TJobId>{liveSourceJob, destinationJob});
    auto state = New<TMessageDistributorState>(jobDirectory);

    auto actionQueue = New<TActionQueue>("DistTest");
    auto serializedInvoker = CreateSerializedInvoker(actionQueue->GetInvoker());

    auto connection = New<TWorkerConnection>(
        state,
        // Never invoked: we drive DoSend/DoStopJob directly, without Start().
        NRpc::CreateNullChannel("destination-worker"),
        /*workerAddress*/ "destination-worker",
        New<TStreamSpecStorage>(/*converterCache*/ nullptr),
        serializedInvoker,
        /*poolInvoker*/ actionQueue->GetInvoker(),
        NProfiling::TSensorsOwner());

    // Owned by the callbacks (captured by value), so a flag outlives the test stack no matter when or
    // on which thread the callback fires or is dropped — no dangling reference.
    auto predecessorCallbackFired = std::make_shared<std::atomic<bool>>(false);
    auto successorCallbackFired = std::make_shared<std::atomic<bool>>(false);

    // Earlier copy: produced by the now-dead predecessor; its callback is moot.
    auto predecessorTask = MakeRoutedTask({.MessageId = TMessageId("dup")}, {DefaultSystemTimestamp, 0});
    predecessorTask.DestinationJobId = destinationJob;
    predecessorTask.Task.SourceJobId = deadSourceJob;
    predecessorTask.Task.OnDistributed = TOnDistributedCallback::FromCallback([flag = predecessorCallbackFired] {
        flag->store(true);
    });

    // Duplicate: the live successor replaying the same message; its callback must survive.
    auto successorTask = MakeRoutedTask({.MessageId = TMessageId("dup")}, {DefaultSystemTimestamp, 1});
    successorTask.DestinationJobId = destinationJob;
    successorTask.Task.SourceJobId = liveSourceJob;
    successorTask.Task.OnDistributed = TOnDistributedCallback::FromCallback([flag = successorCallbackFired] {
        flag->store(true);
    });

    SendTask(connection, std::move(predecessorTask));
    SendTask(connection, std::move(successorTask));

    // StopJob runs on the serialized invoker after both DoSend calls and returns the surviving task.
    // AsVoid()/WaitFor blocks for it without copying the move-only result; GetOrCrash then moves it out.
    auto stopJobFuture = connection->StopJob(destinationJob);
    WaitFor(stopJobFuture.AsVoid()).ThrowOnError();
    auto reroutedTasks = stopJobFuture.AsUnique().GetOrCrash().ValueOrThrow();

    ASSERT_EQ(reroutedTasks.size(), 1u);
    auto& reroutedTask = reroutedTasks[0];

    // The dedup adopted the live successor onto the surviving task: both its SourceJobId and its
    // OnDistributed callback, not the dead predecessor's.
    EXPECT_EQ(reroutedTask.SourceJobId, liveSourceJob);
    ASSERT_TRUE(static_cast<bool>(reroutedTask.OnDistributed));
    reroutedTask.OnDistributed();
    EXPECT_TRUE(successorCallbackFired->load());
    EXPECT_FALSE(predecessorCallbackFired->load());

    connection->Stop(/*checkJobsStopped*/ false);
}

////////////////////////////////////////////////////////////////////////////////

// A stream that goes idle (its statistics drop to empty) must keep its previously computed bias:
// it may reactivate before the next recompute, and ordering must never fall back to a zero bias.
TEST(TMessageDistributorTest, OrderingTimestampBiasesKeepLastNonEmpty)
{
    auto state = New<TMessageDistributorState>(New<TFixedJobDirectory>(THashSet<TJobId>{}));

    const TComputationId computationId("comp");
    const TStreamId streamId("s");

    auto computationSpec = New<TComputationSpec>();
    computationSpec->InputStreamIds = {streamId};
    computationSpec->InputOrdering = New<TInputOrderingSpec>();
    computationSpec->InputOrdering->StreamPriorities = {{streamId, -3}};
    auto pipelineSpec = New<TPipelineSpec>();
    pipelineSpec->Computations[computationId] = computationSpec;
    state->PipelineSpec.Store(pipelineSpec);

    const std::pair key(streamId, computationId);

    // No statistics yet: the stream has no bias.
    state->RecomputeOrderingTimestampBiases();
    EXPECT_FALSE(state->GetOrderingTimestampBiases()->Params.contains(key));

    TMessageMeta meta;
    meta.EventTimestamp = TSystemTimestamp(110);
    meta.AlignmentTimestamp = TSystemTimestamp(100);
    const auto registrationInfo = TTimestampStatistics::ComputeRegistrationInfo(meta);

    auto [statistics, created] = state->GetOrCreateStreamStatistics(streamId);
    EXPECT_TRUE(created);

    {
        // A live task keeps the stream's statistics non-empty (alignment->event bias of 10).
        TTimestampStatisticsGuard guard(std::move(statistics), registrationInfo);

        state->RecomputeOrderingTimestampBiases();
        auto biases = state->GetOrderingTimestampBiases();
        ASSERT_TRUE(biases->Params.contains(key));
        EXPECT_DOUBLE_EQ(GetOrCrash(biases->Params, key).Bias, 10.0);
        EXPECT_EQ(GetOrCrash(biases->Params, key).Priority, -3);
    }

    // The task is gone, the stream's statistics are empty, but the bias must be preserved.
    state->RecomputeOrderingTimestampBiases();
    auto biases = state->GetOrderingTimestampBiases();
    ASSERT_TRUE(biases->Params.contains(key));
    EXPECT_DOUBLE_EQ(GetOrCrash(biases->Params, key).Bias, 10.0);
    EXPECT_EQ(GetOrCrash(biases->Params, key).Priority, -3);
}

TEST(TMessageDistributorTest, OrderingTimestampBiasesFollowStaleInputBoostAge)
{
    auto state = New<TMessageDistributorState>(New<TFixedJobDirectory>(THashSet<TJobId>{}));

    const TComputationId configuredId("configured");
    const TComputationId defaultId("default");
    const TStreamId streamId("s");

    auto pipelineSpec = New<TPipelineSpec>();
    for (const auto& computationId : {configuredId, defaultId}) {
        auto computationSpec = New<TComputationSpec>();
        computationSpec->InputStreamIds = {streamId};
        pipelineSpec->Computations[computationId] = computationSpec;
    }
    state->PipelineSpec.Store(pipelineSpec);

    auto setConfiguredAge = [&] (TDuration staleInputBoostAge) {
        auto dynamicComputationSpec = New<TDynamicComputationSpec>();
        dynamicComputationSpec->StaleInputBoostAge = staleInputBoostAge;
        auto dynamicPipelineSpec = New<TDynamicPipelineSpec>();
        dynamicPipelineSpec->Computations[configuredId] = dynamicComputationSpec;
        state->DynamicPipelineSpec.Store(dynamicPipelineSpec);
        state->RecomputeOrderingTimestampBiases();
    };

    TMessageMeta meta;
    meta.EventTimestamp = TSystemTimestamp(100);
    meta.AlignmentTimestamp = TSystemTimestamp(100);
    auto [statistics, created] = state->GetOrCreateStreamStatistics(streamId);
    TTimestampStatisticsGuard guard(std::move(statistics), TTimestampStatistics::ComputeRegistrationInfo(meta));

    setConfiguredAge(TDuration::Minutes(10));
    auto biases = state->GetOrderingTimestampBiases();
    EXPECT_EQ(GetOrCrash(biases->Params, std::pair(streamId, configuredId)).StaleInputBoostAge, TDuration::Minutes(10));
    // A computation without a dynamic spec entry gets the default of a job's dynamic spec.
    EXPECT_EQ(GetOrCrash(biases->Params, std::pair(streamId, defaultId)).StaleInputBoostAge, TDuration::Hours(2));

    setConfiguredAge(TDuration::Zero());
    biases = state->GetOrderingTimestampBiases();
    EXPECT_EQ(GetOrCrash(biases->Params, std::pair(streamId, configuredId)).StaleInputBoostAge, TDuration::Zero());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NWorker
