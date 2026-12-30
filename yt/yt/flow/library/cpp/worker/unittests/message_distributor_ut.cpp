#include <yt/yt/flow/library/cpp/worker/input_buffer.h>
#include <yt/yt/flow/library/cpp/worker/input_manager.h>
#include <yt/yt/flow/library/cpp/worker/message_distributor_detail.h>
#include <yt/yt/flow/library/cpp/worker/message_service.h>

#include <yt/yt/flow/library/cpp/common/distributing_tracker.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message_batch.h>
#include <yt/yt/flow/library/cpp/common/payload_converter.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_inflight_limits.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage_state.h>

#include <yt/yt/flow/library/cpp/common/worker/message_id_batch.h>
#include <yt/yt/flow/library/cpp/common/worker/message_service_proxy.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <util/string/join.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/suspendable_invoker.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/null_channel.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

#include <array>
#include <atomic>
#include <limits>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

class TMessageDistributorTestPeer
{
public:
    static IInvokerPtr GetInvoker(const TMessageDistributorPtr& distributor)
    {
        return distributor->SerializedInvoker_;
    }

    static TSharedRange<TStreamId> GetInputStreamOrder(const TWorkerConnectionPtr& connection, TJobId jobId)
    {
        return NConcurrency::WaitFor(BIND([connection, jobId] {
            return GetOrCrash(connection->JobStates_, jobId).InputStreamOrder;
        }).AsyncVia(connection->SerializedInvoker_)
                .Run())
            .ValueOrThrow();
    }

    static bool TryDecodeGrants(const TWorkerConnectionPtr& connection, TRange<TSharedRef> attachments)
    {
        return connection->TryDecodeGrants(attachments);
    }

    static void SetAcceptedTask(const TWorkerConnectionPtr& connection, TGuid connectionId, TRoutedTask task)
    {
        connection->ConnectionId_ = connectionId;
        auto& job = connection->JobStates_[task.DestinationJobId];
        const auto& message = task.Task.Message;
        auto& info = job.MessageIdToTaskInfo[message->MessageId];
        ++job.AcceptedCounts[message->StreamId];
        TRoutedTaskSet tasks;
        InsertOrCrash(tasks, std::move(task));
        info.Accepted = tasks.extract(tasks.begin());
    }

    static void DoRequest(const TWorkerConnectionPtr& connection)
    {
        NConcurrency::WaitFor(BIND(&TWorkerConnection::DoRequest, connection)
                .AsyncVia(connection->SerializedInvoker_)
                .Run())
            .ThrowOnError();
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
            .Key = TKey{},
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

using NYT::ToProto;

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
    NTableClient::TTableSchemaPtr Schema;
};

TRoutedTask MakeRoutedTask(TTaskParameters parameters, TTaskKey key = {})
{
    auto schema = parameters.Schema
        ? std::move(parameters.Schema)
        : ConvertTo<NTableClient::TTableSchemaPtr>(TYsonString(TStringBuf(R"""([{name="data"; type="string";};])""")));
    TMessageBuilder builder(parameters.Stream, schema);
    builder.Payload().SetValue(NTableClient::MakeUnversionedStringValue(std::string(parameters.ColumnSize, 'X'), 0));
    builder.SetMessageId(parameters.MessageId);
    builder.SetSystemTimestamp(parameters.SystemTimestamp);
    builder.SetAlignmentTimestamp(key.AlignmentTimestamp);
    builder.SetEventTimestamp(parameters.SystemTimestamp);
    auto message = builder.Finish();
    return TRoutedTask{.Task = {.Id = key.TaskId, .AlignmentTimestamp = key.AlignmentTimestamp, .Message = New<TOutputMessage>(std::move(message), MakeStreamSpecStorage(parameters.Stream, schema))}};
}

void SendTask(const TWorkerConnectionPtr& connection, const TJobDirectorySnapshotPtr& snapshot, TRoutedTask task)
{
    std::deque<TRoutedTask> tasks;
    tasks.push_back(std::move(task));
    connection->Send(std::move(tasks), snapshot);
}

NTableClient::TTableSchemaPtr GetTestSchema()
{
    static const auto Schema = MakeRoutedTask({}, {DefaultSystemTimestamp, 0}).Task.Message->PayloadSchema;
    return Schema;
}

//! A stream spec storage for #DefaultStreamId with #GetTestSchema().
TStreamSpecStoragePtr MakeTestStreamSpecStorage(std::optional<TComputationId> groupByComputationId = {})
{
    auto streamSpec = New<TStreamSpec>();
    streamSpec->Schema = GetTestSchema();
    auto storageState = New<TVersionedStreamSpecStorageState>();
    storageState->GetValue()->StreamSpecs[DefaultStreamId][TStreamSpecId(1)] = streamSpec;
    if (groupByComputationId) {
        storageState->GetValue()->GroupBySchemas[*groupByComputationId] = New<NTableClient::TTableSchema>();
    }
    return New<TStreamSpecStorage>(storageState, CreatePayloadConverterCache(/*evaluatorCache*/ nullptr));
}

TRoutedTask MakeTestTask(TStringBuf messageId, TTaskId taskId, TJobId destinationJobId, TJobId sourceJobId)
{
    auto task = MakeRoutedTask({.MessageId = TMessageId(std::string(messageId)), .Schema = GetTestSchema()}, {DefaultSystemTimestamp, taskId});
    task.DestinationJobId = destinationJobId;
    task.Task.SourceJobId = sourceJobId;
    return task;
}

auto MakeQueuedTaskIterateFunction(const TSourceJobTaskQueues& queues)
{
    return [&] (TConnectionGrants* grants, auto&& callback) {
        for (auto& [jobId, jobQueues] : queues) {
            if (auto* job = grants->FindJob(jobId)) {
                for (auto& [streamId, tasks] : jobQueues) {
                    callback(jobId, *tasks, job->Find(streamId));
                }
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

//! Test job directory with a published set of alive jobs or an explicitly supplied snapshot.
class TFixedJobDirectory
    : public IJobDirectory
{
public:
    //! Every alive job except |sourcelessJobs| gets a source id equal to its job id.
    explicit TFixedJobDirectory(THashSet<TJobId> aliveJobs, TVersion layoutVersion = TVersion(1), THashSet<TJobId> sourcelessJobs = {})
        : SourcelessJobs_(std::move(sourcelessJobs))
    {
        PublishSnapshot(std::move(aliveJobs), layoutVersion);
    }

    void PublishSnapshot(THashSet<TJobId> aliveJobs, TVersion layoutVersion, TInstant observedAt = TInstant::Now())
    {
        THashMap<TJobId, TSourceId> jobSourceIds;
        for (auto jobId : aliveJobs) {
            if (!SourcelessJobs_.contains(jobId)) {
                jobSourceIds.emplace(jobId, TSourceId(jobId.Underlying()));
            }
        }
        Snapshot_.Store(New<TJobDirectorySnapshot>(
            /*groupBySchemas*/ THashMap<TComputationId, NTableClient::TTableSchemaPtr>{},
            /*converterCache*/ nullptr,
            /*computations*/ THashMap<TComputationId, TJobDirectorySnapshot::TComputationRouting>{
                {TComputationId(), {.InputStreamOrder = BuildInputStreamOrder({DefaultStreamId})}},
            },
            /*routableJobs*/ aliveJobs,
            /*aliveJobs*/ aliveJobs,
            /*workers*/ THashSet<std::string>{},
            NLogging::TLogger(),
            std::move(jobSourceIds),
            layoutVersion,
            observedAt));
    }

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
    const THashSet<TJobId> SourcelessJobs_;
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
        computations[computationId].InputStreamOrder = BuildInputStreamOrder({
            DefaultStreamId,
            destinationJobId == oldJobId ? TStreamId("z") : TStreamId("a"),
        });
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
    auto replacementSnapshot = makeSnapshot(replacementJobId, replacementAddress);
    RunOnRoutingInvoker(distributor, BIND([distributor, jobDirectory, replacementSnapshot] {
        // The directory can advance before the distributor switches routing snapshots.
        jobDirectory->SetSnapshot(replacementSnapshot);
        EXPECT_TRUE(TMessageDistributorTestPeer::ProcessUnknownTasks(distributor));
    }));
    EXPECT_THAT(
        TMessageDistributorTestPeer::GetInputStreamOrder(oldConnection, oldJobId).ToVector(),
        ::testing::ElementsAre(DefaultStreamId, TStreamId("z")));
    WaitFor(oldInvoker->Suspend())
        .ThrowOnError();
    auto resumeGuard = Finally([oldInvoker] {
        if (oldInvoker->IsSuspended()) {
            oldInvoker->Resume();
        }
    });

    RunOnRoutingInvoker(distributor, BIND([distributor, replacementSnapshot] {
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
    EXPECT_THAT(
        TMessageDistributorTestPeer::GetInputStreamOrder(replacementConnection, replacementJobId).ToVector(),
        ::testing::ElementsAre(TStreamId("a"), DefaultStreamId));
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

TEST(TMessageDistributorTest, TrimAcceptedPrefixAfterOutOfOrderRemoval)
{
    auto thinner = New<TExponentialThinner>();
    for (int index = 0; index < 6; ++index) {
        thinner->Insert({DefaultSystemTimestamp, index}, index + 1);
    }
    thinner->Erase({DefaultSystemTimestamp, 4});
    auto prefix = thinner->ExtractBefore({DefaultSystemTimestamp, 3});
    EXPECT_FALSE(prefix->GetThinnedBuckets().empty());
    auto buckets = thinner->GetThinnedBuckets();
    ASSERT_EQ(2u, buckets.size());
    EXPECT_EQ(4, buckets[0].second);
    EXPECT_EQ(6, buckets[1].second);
    thinner->ExtractBefore({DefaultSystemTimestamp, 6});
    EXPECT_TRUE(thinner->GetThinnedBuckets().empty());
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

class TCompletionService
    : public NRpc::TServiceBase
{
public:
    const TGuid ConnectionId = TGuid::Create();
    const TJobId JobId{TGuid::Create()};
    const TMessageId MessageId{"M"};

    std::vector<i64> CommittedOffsets;

    explicit TCompletionService(IInvokerPtr invoker)
        : TServiceBase(std::move(invoker), TMessageServiceProxy::GetDescriptor(), NLogging::TLogger("Test"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PushMessages));
    }

private:
    DECLARE_RPC_SERVICE_METHOD(NProto, PushMessages)
    {
        using NYT::ToProto;

        EXPECT_TRUE(request->jobs().empty());
        EXPECT_TRUE(request->has_committed_offset());
        EXPECT_EQ(ConnectionId, NYT::FromProto<TGuid>(request->connection_id()));
        CommittedOffsets.push_back(request->committed_offset());

        ToProto(response->mutable_connection_id(), ConnectionId);
        response->set_reset(false);
        response->set_offset(1);
        if (request->committed_offset() == 0) {
            auto* processed = response->add_processed_jobs();
            ToProto(processed->mutable_job_id(), JobId);
            processed->set_message_count(1);
            response->Attachments().push_back(SerializeMessageIdBatch({&MessageId}));
        } else {
            response->Attachments().push_back({});
        }

        response->Attachments().push_back(CommittedOffsets.size() == 1
                ? TSharedRef::FromString(std::string(1, '\0'))
                : TSharedRef{});
        context->Reply();
    }
};

TEST(TMessageDistributorTest, InvalidGrantsRetryCompletionBeforeCommittingOffset)
{
    auto queue = New<TActionQueue>("GrantRetry");
    auto service = New<TCompletionService>(queue->GetInvoker());
    auto server = NRpc::CreateLocalServer();
    server->RegisterService(service);
    server->Start();

    auto jobDirectory = New<TFixedJobDirectory>(THashSet<TJobId>{service->JobId});
    auto connection = New<TWorkerConnection>(
        New<TMessageDistributorState>(jobDirectory),
        NRpc::CreateLocalChannel(server),
        /*workerAddress*/ "destination",
        New<TStreamSpecStorage>(New<TVersionedStreamSpecStorageState>(), /*converterCache*/ nullptr),
        CreateSerializedInvoker(queue->GetInvoker()),
        /*poolInvoker*/ queue->GetInvoker(),
        NProfiling::TSensorsOwner());
    auto callbackCount = std::make_shared<int>(0);
    auto task = MakeRoutedTask({.MessageId = service->MessageId}, {DefaultSystemTimestamp, 0});
    task.DestinationJobId = service->JobId;
    task.Task.OnDistributed = TOnDistributedCallback::FromCallback([callbackCount] {
        ++*callbackCount;
    });
    TMessageDistributorTestPeer::SetAcceptedTask(connection, service->ConnectionId, std::move(task));

    auto pushAndDrainCallbacks = [&] {
        TMessageDistributorTestPeer::DoRequest(connection);
        return WaitFor(BIND([callbackCount] {
            return *callbackCount;
        }).AsyncVia(queue->GetInvoker())
                .Run())
            .ValueOrThrow();
    };
    EXPECT_EQ(0, pushAndDrainCallbacks());
    EXPECT_EQ(1, pushAndDrainCallbacks());
    EXPECT_EQ(1, pushAndDrainCallbacks());

    WaitFor(server->Stop())
        .ThrowOnError();
    EXPECT_THAT(service->CommittedOffsets, ::testing::ElementsAre(0, 0, 1));
}

TEST(TMessageDistributorTest, GrantErrorPersistsUntilAllFailedConnectionsRecoverOrClose)
{
    auto profiler = CreateSyncStatusProfiler();
    auto state = New<TMessageDistributorState>(New<TFixedJobDirectory>(THashSet<TJobId>{}), profiler->WithPrefix("/message_distributor"));
    auto makeConnection = [&] (const std::string& address) {
        return New<TWorkerConnection>(
            state,
            NRpc::CreateNullChannel(address),
            address,
            New<TStreamSpecStorage>(/*converterCache*/ nullptr),
            GetSyncInvoker(),
            GetSyncInvoker(),
            NProfiling::TSensorsOwner());
    };
    auto first = makeConnection("first");
    auto second = makeConnection("second");

    EXPECT_TRUE(profiler->GetStatus().Errors.empty());
    EXPECT_FALSE(TMessageDistributorTestPeer::TryDecodeGrants(first, {}));
    EXPECT_FALSE(TMessageDistributorTestPeer::TryDecodeGrants(first, {}));
    EXPECT_TRUE(TMessageDistributorTestPeer::TryDecodeGrants(second, {{}, {}}));
    EXPECT_TRUE(profiler->GetStatus().Errors.contains("/message_distributor/invalid_grants"));

    EXPECT_FALSE(TMessageDistributorTestPeer::TryDecodeGrants(second, {}));
    EXPECT_EQ(1u, profiler->GetStatus().Errors.size());
    EXPECT_TRUE(TMessageDistributorTestPeer::TryDecodeGrants(first, {{}, {}}));
    EXPECT_FALSE(profiler->GetStatus().Errors.empty());
    EXPECT_TRUE(TMessageDistributorTestPeer::TryDecodeGrants(second, {{}, {}}));
    EXPECT_TRUE(profiler->GetStatus().Errors.empty());

    EXPECT_FALSE(TMessageDistributorTestPeer::TryDecodeGrants(first, {}));
    EXPECT_FALSE(profiler->GetStatus().Errors.empty());
    first.Reset();
    EXPECT_TRUE(profiler->GetStatus().Errors.empty());
}

////////////////////////////////////////////////////////////////////////////////

TEST(TConnectionGrantsTest, StopDuringRequestPreservesFollowingRows)
{
    const TJobId stopped(TGuid(0, 1));
    const TJobId active(TGuid(0, 2));
    THashSet<TStreamId> streamIds;
    for (int streamIndex = 0; streamIndex < 131; ++streamIndex) {
        streamIds.emplace(Format("input-%v", streamIndex));
    }

    auto order = BuildInputStreamOrder(streamIds);
    TConnectionGrants grants;
    grants.AddJob(stopped, BuildInputStreamOrder({DefaultStreamId}));
    grants.AddJob(active, order);
    grants.RemoveJob(stopped);

    const std::vector<TStreamGrant> first{{0, 123}};
    const std::vector<TStreamGrant> second{{130, std::numeric_limits<i64>::max()}};
    grants.Decode({{}, SerializeConnectionGrants({first, second})});

    EXPECT_EQ(nullptr, grants.FindJob(stopped));
    auto* job = grants.FindJob(active);
    ASSERT_NE(nullptr, job);
    EXPECT_EQ(nullptr, job->Find(TStreamId("input")));
    auto* limit = job->Find(order[130]);
    ASSERT_NE(nullptr, limit);
    EXPECT_EQ(std::numeric_limits<i64>::max(), *limit);

    grants.Clear();
    grants.AddJob(active, order);
    grants.Decode({{}, SerializeConnectionGrants({first})});
    job = grants.FindJob(active);
    ASSERT_NE(nullptr, job);
    EXPECT_EQ(0, job->Limits[130]);
    EXPECT_EQ(123, job->Limits[0]);

    grants.Clear();
    grants.Decode({{}, {}});
    EXPECT_TRUE(grants.IsDefinitelyEmpty());
    EXPECT_EQ(nullptr, grants.FindJob(active));
}

TEST(TConnectionGrantsTest, MalformedResponseDiscardsAllGrants)
{
    using namespace std::string_literals;

    const TJobId first(TGuid(0, 1));
    const TJobId second(TGuid(0, 2));
    const auto order = BuildInputStreamOrder({DefaultStreamId, TStreamId("other")});
    TConnectionGrants grants;
    auto checkInvalid = [&] (TRange<TSharedRef> attachments) {
        grants.AddJob(first, order);
        grants.AddJob(second, order);
        EXPECT_THROW(grants.Decode(attachments), std::exception);
        EXPECT_TRUE(grants.IsDefinitelyEmpty());
        EXPECT_EQ(nullptr, grants.FindJob(first));
        EXPECT_EQ(nullptr, grants.FindJob(second));
    };
    checkInvalid({});
    checkInvalid({TSharedRef{}});
    checkInvalid({TSharedRef{}, TSharedRef{}, TSharedRef{}});
    for (const auto& invalid : {
            ""s,                                                 // Missing row.
            "\x03"s,                                             // Too many grants.
            "\x01\x02\x01"s,                                     // Out-of-range stream.
            "\x02\x00\x01\x00\x02"s,                             // Duplicate stream.
            "\x01\x00\x00"s,                                     // Zero limit.
            "\x00\x00"s,                                         // Trailing byte.
            "\x80"s,                                             // Truncated count.
            "\x01\x80"s,                                         // Truncated index.
            "\x01\x00\x80"s,                                     // Truncated limit.
            "\x80\x80\x80\x80\x80\x00"s,                         // Six-byte zero.
            "\x01\x80\x80\x80\x80\x80\x00\x01"s,                 // Six-byte index.
            "\x01\x80\x80\x80\x80\x10\x01"s,                     // Index exceeds ui32.
            "\x01\x00\x81\x80\x80\x80\x80\x80\x80\x80\x80\x00"s, // Ten-byte one.
            "\x01\x00\x80\x80\x80\x80\x80\x80\x80\x80\x80\x01"s, // Limit exceeds i64.
            "\x01\x00\x80\x80\x80\x80\x80\x80\x80\x80\x80\x02"s, // Limit exceeds ui64.
         }) {
        checkInvalid({{}, TSharedRef::FromString("\x01\x00\x01"s + invalid)});
    }
}

////////////////////////////////////////////////////////////////////////////////

TConnectionGrants MakeGrants(const TSourceJobTaskQueues& queues, i64 bytes = 1'000'000'000)
{
    TConnectionGrants grants;
    std::vector<std::vector<TStreamGrant>> limits;
    std::vector<TRange<TStreamGrant>> rows;
    for (const auto& [jobId, jobQueues] : queues) {
        THashSet<TStreamId> streamIds;
        auto& row = limits.emplace_back();
        for (const auto& [streamId, _] : jobQueues) {
            streamIds.insert(streamId);
            row.emplace_back(row.size(), bytes);
        }

        grants.AddJob(jobId, BuildInputStreamOrder(streamIds));
        rows.emplace_back(row);
    }

    grants.Decode({{}, SerializeConnectionGrants(rows)});
    return grants;
}

std::vector<std::string> SelectMessageIds(
    const TSourceJobTaskQueues& queues,
    const THashMap<std::pair<TStreamId, TComputationId>, TStreamOrderingParams>& orderingParams,
    TInstant now)
{
    std::vector<std::string> messageIds;
    auto grants = MakeGrants(queues);
    auto batcher = UnlimitedBatcher;
    SelectTasksToSend(
        MakeQueuedTaskIterateFunction(queues),
        orderingParams,
        now,
        &grants,
        batcher,
        [&] (const TJobId& /*jobId*/, const TRoutedTask& task) {
            messageIds.emplace_back(task.Task.Message->MessageId.Underlying());
        });
    return messageIds;
}

TEST(TMessageDistributorTest, SelectTasksToSendTrivialCases)
{
    {
        TConnectionGrants grants;
        auto batcher = UnlimitedBatcher;

        TSelectedBatch result;
        auto batchIsFull = SelectTasksToSend(MakeQueuedTaskIterateFunction({}), {}, TInstant::Zero(), &grants, batcher, MakeSelectedCallback(result));
        ASSERT_TRUE(result.empty());
        ASSERT_FALSE(batchIsFull);
    }
    {
        TRoutedTaskSet tasks;
        tasks.insert(MakeRoutedTask({}, {DefaultSystemTimestamp, 0}));
        const TSourceJobTaskQueues queues = FixStream({
            {TJobId(), {{DefaultStreamId, &tasks}}},
        });
        auto grants = MakeGrants(queues);
        auto batcher = UnlimitedBatcher;
        TSelectedBatch result;
        auto batchIsFull = SelectTasksToSend(
            MakeQueuedTaskIterateFunction(queues),
            {},
            TInstant::Zero(),
            &grants,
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
    auto grants = MakeGrants(queues);
    auto batcher = UnlimitedBatcher;
    TSelectedBatch result;
    ASSERT_DEATH(
        SelectTasksToSend(MakeQueuedTaskIterateFunction(queues), {}, TInstant::Zero(), &grants, batcher, MakeSelectedCallback(result)),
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
    auto grants = MakeGrants(queues, /*bytes*/ 37'000);
    auto batcher = UnlimitedBatcher;
    TSelectedBatch result;
    SelectTasksToSend(
        MakeQueuedTaskIterateFunction(queues),
        {},
        TInstant::Zero(),
        &grants,
        batcher,
        MakeSelectedCallback(result));
    ASSERT_EQ(tasks.size(), 4u); // Not modified.
    const auto& selectedTasks = result.at(TJobId{}).at(DefaultStreamId);
    ASSERT_EQ(selectedTasks.size(), 3u); // Limited.
}

TEST(TMessageDistributorTest, SelectTasksToSendSparseLimits)
{
    const TJobId missing(TGuid(0, 1));
    const TJobId blocked(TGuid(0, 2));
    const TJobId ready(TGuid(0, 3));
    TRoutedTaskSet noLimit;
    noLimit.insert(MakeRoutedTask({}, {DefaultSystemTimestamp, 0}));
    TRoutedTaskSet insufficientLimit;
    insufficientLimit.insert(MakeRoutedTask({.ColumnSize = 10'000}, {DefaultSystemTimestamp, 1}));
    insufficientLimit.insert(MakeRoutedTask({}, {DefaultSystemTimestamp, 2}));
    TRoutedTaskSet exactLimit;
    exactLimit.insert(MakeRoutedTask({}, {DefaultSystemTimestamp, 3}));

    const TSourceJobTaskQueues queues = {
        {missing, {{DefaultStreamId, &noLimit}}},
        {blocked, {{DefaultStreamId, &insufficientLimit}}},
        {ready, {{DefaultStreamId, &exactLimit}}},
    };
    const auto charge = InflatedByteSize(exactLimit.begin()->Task.Message->ByteSize);
    auto batcher = UnlimitedBatcher;
    TSelectedBatch result;
    TConnectionGrants grants;
    int iterationCount = 0;
    EXPECT_FALSE(SelectTasksToSend(
        [&] (TConnectionGrants* table, auto&& callback) {
            ++iterationCount;
            MakeQueuedTaskIterateFunction(queues)(table, callback);
        },
        /*streamOrderingParams*/ {},
        TInstant::Zero(),
        &grants,
        batcher,
        MakeSelectedCallback(result)));
    EXPECT_EQ(0, iterationCount);
    EXPECT_TRUE(result.empty());

    const TStreamId extra("a");
    grants.AddJob(ready, BuildInputStreamOrder({DefaultStreamId, extra}));
    grants.AddJob(blocked, BuildInputStreamOrder({DefaultStreamId}));
    const std::vector<TStreamGrant> readyLimits{{1, charge}};
    const std::vector<TStreamGrant> blockedLimits{{0, charge}};
    grants.Decode({{}, SerializeConnectionGrants({readyLimits, blockedLimits})});

    bool full = SelectTasksToSend(
        MakeQueuedTaskIterateFunction(queues),
        /*streamOrderingParams*/ {},
        TInstant::Zero(),
        &grants,
        batcher,
        MakeSelectedCallback(result));

    EXPECT_FALSE(full);
    EXPECT_THAT(grants.FindJob(ready)->Limits.ToVector(), ::testing::ElementsAre(0, 0));
    EXPECT_THAT(grants.FindJob(blocked)->Limits.ToVector(), ::testing::ElementsAre(charge));
    EXPECT_THAT(result, ::testing::ElementsAre(::testing::Pair(ready, ::testing::ElementsAre(::testing::Pair(DefaultStreamId, ::testing::SizeIs(1))))));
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

    auto grants = MakeGrants(queues);
    TWorkerConnection::TBatchLimiter batcher(3, 35000);
    TSelectedBatch result;
    auto batchIsFull = SelectTasksToSend(
        MakeQueuedTaskIterateFunction(queues),
        {},
        TInstant::Zero(),
        &grants,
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

    // Splitting the selection must preserve priority across job and stream boundaries.
    {
        auto grants = MakeGrants(queues);
        auto batcher = UnlimitedBatcher;
        TPushBudget current{.Limit = 1_MB, .RecordLimit = 3, .MaxPartSize = 1_MB};
        auto next = current;
        std::vector<std::string> firstIds;
        std::vector<std::string> nextIds;
        SelectTasksToSend(
            MakeQueuedTaskIterateFunction(queues),
            {},
            TInstant::Zero(),
            &grants,
            batcher,
            [&] (const TJobId& /*jobId*/, const TRoutedTask& task) {
                auto& ids = next.RecordCount ? nextIds : firstIds;
                ids.emplace_back(task.Task.Message->MessageId.Underlying());
            },
            &current,
            &next);
        EXPECT_THAT(firstIds, ::testing::ElementsAre("B0", "A0", "A1"));
        EXPECT_THAT(nextIds, ::testing::ElementsAre("C2", "A3", "C4"));
    }

    std::vector<std::string> messageIds;
    while (true) {
        auto grants = MakeGrants(queues);
        TWorkerConnection::TBatchLimiter batcher(1, 35000);

        TSelectedBatch result;
        SelectTasksToSend(
            MakeQueuedTaskIterateFunction(queues),
            {},
            TInstant::Zero(),
            &grants,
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
        auto jobDirectory = New<TFixedJobDirectory>(THashSet<TJobId>{sourceJob, destinationJob});
        auto connection = New<TWorkerConnection>(
            New<TMessageDistributorState>(jobDirectory),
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

        SendTask(connection, jobDirectory->GetSnapshot(), std::move(firstTask));
        SendTask(connection, jobDirectory->GetSnapshot(), std::move(duplicateTask));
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
// replace it with the live successor's copy, source job and callback included. Otherwise the task
// keeps the dead predecessor as its source, and once a destination StopJob re-routes it,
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

    SendTask(connection, jobDirectory->GetSnapshot(), std::move(predecessorTask));
    SendTask(connection, jobDirectory->GetSnapshot(), std::move(successorTask));

    // StopJob runs on the serialized invoker after both DoSend calls and returns the surviving task.
    // AsVoid()/WaitFor blocks for it without copying the move-only result; GetOrCrash then moves it out.
    auto stopJobFuture = connection->StopJob(destinationJob);
    WaitFor(stopJobFuture.AsVoid()).ThrowOnError();
    auto reroutedTasks = stopJobFuture.AsUnique().GetOrCrash().ValueOrThrow();

    ASSERT_EQ(reroutedTasks.size(), 1u);
    auto& reroutedTask = reroutedTasks[0];

    EXPECT_EQ(reroutedTask.SourceJobId, liveSourceJob);
    EXPECT_EQ(reroutedTask.Id, 1);
    ASSERT_TRUE(static_cast<bool>(reroutedTask.OnDistributed));
    reroutedTask.OnDistributed();
    EXPECT_TRUE(successorCallbackFired->load());
    EXPECT_FALSE(predecessorCallbackFired->load());

    connection->Stop(/*checkJobsStopped*/ false);
}

////////////////////////////////////////////////////////////////////////////////

//! A message service with one input buffer behind a local RPC server.
class TPushMessagesTest
    : public ::testing::Test
{
protected:
    struct TRecord
    {
        std::string MessageId;
        int SourceIndex = 0;
    };

    const TJobId DestinationJobId_ = TJobId(TGuid(0, 10));
    const TJobId SourceJobId_ = TJobId(TGuid(0, 11));
    const TJobId OtherSourceJobId_ = TJobId(TGuid(0, 12));
    const TJobId DeadSourceJobId_ = TJobId(TGuid(0, 13));
    //! Alive, but its partition is not in the layout, so it has no source id.
    const TJobId SourcelessJobId_ = TJobId(TGuid(0, 14));
    const TComputationId ComputationId_ = TComputationId("destination");
    const TActionQueuePtr ActionQueue_ = New<TActionQueue>("PushMessagesTest");
    const NRpc::IServerPtr Server_ = NRpc::CreateLocalServer();
    const TStreamSpecStoragePtr StreamSpecStorage_ = MakeTestStreamSpecStorage(ComputationId_);

    IMessageServicePtr Service_;
    IInputBufferPtr InputBuffer_;
    const TJobId SecondDestination_ = TJobId(TGuid(0, 15));
    const ISuspendableInvokerPtr SecondInputInvoker_ = CreateSuspendableInvoker(ActionQueue_->GetInvoker());
    const TStreamLimitUsageStatePtr InputLimit_ = New<TStreamLimitUsageState>(0);
    const TStreamLimitUsageStatePtr SecondInputLimit_ = New<TStreamLimitUsageState>(0);
    EInputDeduplication InputDeduplication_ = EInputDeduplication::InputMessages;

    void SetUp() override
    {
        auto computationSpec = New<TComputationSpec>();
        computationSpec->InputStreamIds = {DefaultStreamId};
        computationSpec->InputDeduplication = InputDeduplication_;
        auto dynamicSpec = New<TDynamicComputationSpec>();
        dynamicSpec->BatchDuration = TDuration::Zero();
        auto makeBuffer = [&] (TJobId jobId, const TStreamLimitUsageStatePtr& limitState) {
            limitState->SetLimitBytes(1_MB);
            return CreateInputBuffer(
                jobId,
                {{DefaultStreamId, limitState}},
                /*offeredRateEstimators*/ {},
                computationSpec,
                ComputationId_,
                dynamicSpec,
                jobId == SecondDestination_ ? IInvokerPtr(SecondInputInvoker_) : ActionQueue_->GetInvoker(),
                NProfiling::TProfiler{});
        };
        InputBuffer_ = makeBuffer(DestinationJobId_, InputLimit_);
        auto inputManager = CreateInputManager();
        inputManager->AddJob(DestinationJobId_, InputBuffer_);
        inputManager->AddJob(SecondDestination_, makeBuffer(SecondDestination_, SecondInputLimit_));

        Service_ = CreateMessageService(
            inputManager,
            New<TFixedJobDirectory>(
                THashSet<TJobId>{DestinationJobId_, SecondDestination_, SourceJobId_, OtherSourceJobId_, SourcelessJobId_},
                TVersion(1),
                THashSet<TJobId>{SourcelessJobId_}),
            /*authenticator*/ nullptr,
            StreamSpecStorage_,
            ActionQueue_->GetInvoker());
        Server_->RegisterService(Service_);
        Server_->Start();
    }

    void TearDown() override
    {
        WaitFor(Server_->Stop())
            .ThrowOnError();
        ActionQueue_->Shutdown();
    }

    TMessageServiceProxy::TReqPushMessagesPtr MakeRequest(
        const std::vector<TJobId>& sourceJobIds,
        const std::vector<TRecord>& records,
        i64 sourceLayoutVersion = 1)
    {
        TMessageServiceProxy proxy(NRpc::CreateLocalChannel(Server_));
        auto request = proxy.PushMessages();
        request->set_source_layout_version(sourceLayoutVersion);
        auto* job = request->add_jobs();
        ToProto(job->mutable_job_id(), DestinationJobId_);
        job->set_message_count(std::ssize(records));
        for (auto sourceJobId : sourceJobIds) {
            job->add_source_job_ids(sourceJobId.Underlying().Parts64[0]);
            job->add_source_job_ids(sourceJobId.Underlying().Parts64[1]);
        }

        TMessageBatchSerializer serializer(StreamSpecStorage_->GetStreamSpecs());
        for (int index = 0; index < std::ssize(records); ++index) {
            serializer.AddMessage(MakeTestTask(records[index].MessageId, index, DestinationJobId_, SourceJobId_).Task.Message);
            if (index > 0 && records[index - 1].SourceIndex == records[index].SourceIndex) {
                ++(*job->mutable_source_run_lengths())[job->source_run_lengths_size() - 1];
            } else {
                job->add_source_run_indexes(records[index].SourceIndex);
                job->add_source_run_lengths(1);
            }
        }
        request->Attachments().push_back(serializer.Finish());
        return request;
    }

    std::vector<TInputMessageConstPtr> ExtractMessages()
    {
        return WaitFor(InputBuffer_->GetInputBatch({DefaultStreamId}))
            .ValueOrThrow();
    }

    std::vector<std::string> ExtractMessageIds()
    {
        std::vector<std::string> result;
        for (const auto& message : ExtractMessages()) {
            result.emplace_back(message->MessageId.Underlying());
        }
        return result;
    }
};

TEST(TMessageDistributorTest, PushByteWindowDoesNotBypassAnOlderLargeWaiter)
{
    auto queue = New<TActionQueue>("PushWindowTest");
    TPushByteWindow window{New<TAsyncSemaphore>(2)};
    auto context = New<TCancelableContext>();
    auto deadline = TInstant::Now() + TDuration::Seconds(5);
    auto held = window.Acquire(1, context, deadline);
    auto acquire = BIND([window, context, deadline] (i64 bytes) {
        return window.Acquire(bytes, context, deadline);
    }).AsyncVia(queue->GetInvoker());

    auto futureLarge = acquire.Run(2);
    auto futureSmall = acquire.Run(1);
    // Let both requests reach their first wait on the single-threaded queue.
    WaitFor(BIND([] {
    }).AsyncVia(queue->GetInvoker())
            .Run())
        .ThrowOnError();
    EXPECT_FALSE(futureSmall.IsSet());

    held.Release();
    auto reserved = WaitFor(futureLarge.AsUnique())
        .ValueOrThrow();
    EXPECT_FALSE(futureSmall.IsSet());
    reserved.Release();
    WaitFor(futureSmall.AsVoid())
        .ThrowOnError();
}

TEST(TMessageDistributorTest, PushByteWindowReleasesExpiredAndCanceledWaiters)
{
    TPushByteWindow window{New<TAsyncSemaphore>(2)};
    auto context = New<TCancelableContext>();
    auto deadline = TInstant::Now() + TDuration::Seconds(5);
    auto held = window.Acquire(2, context, deadline);
    EXPECT_THROW(window.Acquire(2, context, TInstant::Now() + TDuration::MilliSeconds(10)), TErrorException);

    context->Cancel(TError(NYT::EErrorCode::Canceled, "Test cancellation"));
    EXPECT_THROW(window.Acquire(2, context, deadline), TErrorException);
    held.Release();
    EXPECT_TRUE(window.Queue->IsFree());
    EXPECT_TRUE(window.Capacity->IsFree());
}

class TStagedPushTest
    : public TPushMessagesTest
{
protected:
    TMessageServiceProxy Proxy_{NRpc::CreateLocalChannel(Server_)};
    TGuid ConnectionId_;

    void ConfigureReceiver(int channels, i64 batchBytes)
    {
        auto spec = New<TDynamicMessageDistributorSpec>();
        spec->MaxParallelPushes = channels;
        spec->CompressionCodec = NCompression::ECodec::None;
        spec->SendQueueMaxBytesPerBatch = TSize(batchBytes);
        Service_->Reconfigure(*spec);
    }

    void AddSingleRecordOffer(NProto::TReqPushMessages* request, i64 headBytes)
    {
        auto* job = request->add_jobs();
        ToProto(job->mutable_job_id(), DestinationJobId_);
        auto* offer = job->add_offers();
        offer->set_stream_spec_id(1);
        offer->add_min_order_timestamps(DefaultSystemTimestamp.Underlying());
        offer->add_inflated_byte_sizes(headBytes);
        offer->set_head_batch_bytes(headBytes);
        offer->set_head_inflated_bytes(headBytes);
        offer->set_head_memory(2 * headBytes);
        offer->set_requested_memory(2 * headBytes);
    }

    void GetGrant(
        i64 attempt = 1,
        i64 bytes = 1_MB,
        bool deferred = false,
        int records = 2,
        bool split = false,
        std::optional<i64> expectedUnsplitBytes = std::nullopt,
        bool second = false,
        i64 memory = 16_KB)
    {
        auto request = Proxy_.PushMessages();
        request->set_attempt(attempt);
        if (ConnectionId_) {
            ToProto(request->mutable_connection_id(), ConnectionId_);
        }
        request->set_request_lookahead(split);
        request->set_requested_bytes(bytes);
        request->set_requested_records(records);
        auto* job = request->add_jobs();
        ToProto(job->mutable_job_id(), second ? SecondDestination_ : DestinationJobId_);
        auto* offer = job->add_offers();
        offer->set_stream_spec_id(1);
        offer->add_min_order_timestamps(DefaultSystemTimestamp.Underlying());
        offer->add_inflated_byte_sizes(memory);
        offer->set_requested_memory(memory);
        offer->set_head_memory(memory);
        offer->set_head_inflated_bytes(memory / 2);
        offer->set_head_id(1);
        auto response = WaitFor(request->Invoke())
            .ValueOrThrow();
        if (!deferred) {
            ASSERT_EQ(response->transfers_size(), 1);
            ASSERT_EQ(response->transfers(0).memory_size(), memory);
            EXPECT_EQ(1, response->transfers(0).stream_spec_id());
        }
        const bool expectSplit = split && !deferred && !expectedUnsplitBytes;
        ASSERT_EQ(deferred ? 0 : expectedUnsplitBytes.value_or(bytes / (expectSplit ? 2 : 1)), response->granted_bytes());
        ASSERT_EQ(deferred ? 0 : records / (expectSplit ? 2 : 1), response->granted_records());
        ASSERT_EQ(expectSplit, response->granted_lookahead());
        ConnectionId_ = NYT::FromProto<TGuid>(response->connection_id());
    }

    TMessageServiceProxy::TReqStagePartPtr MakePart(int index, std::string messageId, i64 attempt = 2)
    {
        return MakePart(index, std::vector<TRecord>{{std::move(messageId)}}, attempt);
    }

    TMessageServiceProxy::TReqStagePartPtr MakePart(int index, const std::vector<TRecord>& records, i64 attempt = 2)
    {
        auto request = Proxy_.StagePart();
        ToProto(request->mutable_connection_id(), ConnectionId_);
        request->set_attempt(attempt);
        request->set_part_count(2);
        request->set_part_index(index);
        ToProto(request->mutable_job_id(), DestinationJobId_);
        request->set_first_record(index);
        request->set_memory_size(4_KB * std::ssize(records));
        request->set_record_count(std::ssize(records));
        request->Attachments() = MakeRequest({SourceJobId_}, records)->Attachments();
        request->set_byte_size(request->Attachments()[0].Size());
        return request;
    }

    TMessageServiceProxy::TReqPushMessagesPtr MakeAdmission(i64 attempt = 2)
    {
        return MakeAdmission({SourceJobId_}, {{"first"}, {"second"}}, attempt);
    }

    TMessageServiceProxy::TReqPushMessagesPtr MakeAdmission(
        const std::vector<TJobId>& sourceJobIds,
        const std::vector<TRecord>& records,
        i64 attempt = 2)
    {
        auto request = MakeRequest(sourceJobIds, records);
        ToProto(request->mutable_connection_id(), ConnectionId_);
        request->set_attempt(attempt);
        request->set_part_count(2);
        request->set_requested_bytes(0);
        auto* job = request->mutable_jobs(0);
        job->mutable_memory_sizes()->Resize(std::ssize(records), 4_KB);
        auto* offer = job->add_offers();
        offer->set_stream_spec_id(1);
        offer->add_min_order_timestamps(DefaultSystemTimestamp.Underlying());
        offer->add_inflated_byte_sizes(16_KB);
        request->Attachments().clear();
        return request;
    }

    TMessageServiceProxy::TReqPushMessagesPtr StageFirstGroupAndMakeCarryRequest(i64 requestedBytes)
    {
        WaitFor(MakePart(0, "a")->Invoke())
            .ThrowOnError();
        WaitFor(MakePart(1, "b")->Invoke())
            .ThrowOnError();
        auto first = MakeAdmission();
        first->set_use_lookahead(true);
        first->set_request_lookahead(true);
        first->set_requested_bytes(requestedBytes);
        first->set_requested_records(4);
        auto* offer = first->mutable_jobs(0)->mutable_offers(0);
        offer->set_carried_memory(8_KB);
        offer->set_carried_inflated_bytes(2_KB);
        offer->set_requested_memory(16_KB);
        offer->set_head_memory(4_KB);
        offer->set_head_inflated_bytes(1_KB);
        offer->set_head_id(5);
        return first;
    }

    void AdmitAndCarry(i64 requestedBytes, i64 expectedBytes, bool expectLookahead = false)
    {
        auto response = WaitFor(StageFirstGroupAndMakeCarryRequest(requestedBytes)->Invoke())
            .ValueOrThrow();
        EXPECT_EQ(expectedBytes, response->granted_bytes());
        EXPECT_EQ(expectLookahead, response->granted_lookahead());
        EXPECT_EQ(2, response->granted_records());
        EXPECT_THAT(ExtractMessageIds(), ::testing::ElementsAre("a", "b"));
    }
};

TEST_F(TStagedPushTest, TransferUsesOfferedStreamVersionAfterReceiverUpdate)
{
    auto state = New<TVersionedStreamSpecStorageState>();
    auto& versions = state->GetValue()->StreamSpecs[DefaultStreamId];
    versions[TStreamSpecId(1)] = StreamSpecStorage_->GetStreamSpecs()->GetSpec(TStreamSpecId(1));
    auto newer = New<TStreamSpec>();
    newer->Schema = New<NTableClient::TTableSchema>();
    versions[TStreamSpecId(2)] = newer;
    state->GetValue()->GroupBySchemas[ComputationId_] = New<NTableClient::TTableSchema>();
    StreamSpecStorage_->Reconfigure(state);
    ASSERT_EQ(TStreamSpecId(2), StreamSpecStorage_->GetStreamSpecs()->GetLastSpecId(DefaultStreamId));

    GetGrant();
}

TEST_F(TStagedPushTest, ReceiverLimitsGroupSizeIndependentlyOfChannelCount)
{
    ConfigureReceiver(8, 320_MB);
    GetGrant(1, 320_MB, /*deferred*/ false, 4, /*split*/ true);
    ConfigureReceiver(64, 128_MB);
    GetGrant(2, 320_MB, /*deferred*/ false, 4, /*split*/ true, 128_MB);
    GetGrant(3, MaxPushBytes + 1, true);
}

TEST_F(TStagedPushTest, SmallerReceiverCapsBothDimensionsExceptForOneIndivisibleRecord)
{
    auto spec = New<TDynamicMessageDistributorSpec>();
    spec->SendQueueMaxRowsPerBatch = TSize(3);
    spec->SendQueueMaxBytesPerBatch = TSize(1_MB);
    Service_->Reconfigure(*spec);
    InputLimit_->SetLimitBytes(128_MB);
    for (auto head : {1_KB, 12_MB}) {
        auto request = Proxy_.PushMessages();
        request->set_attempt(1);
        request->set_requested_bytes(352_MB);
        request->set_requested_records(1000);
        request->set_request_lookahead(true);
        AddSingleRecordOffer(request.Get(), head);
        auto response = WaitFor(request->Invoke())
            .ValueOrThrow();
        EXPECT_EQ(head == 1_KB ? 1_MB : head, response->granted_bytes());
        EXPECT_EQ(head == 1_KB ? 3 : 1, response->granted_records());
        EXPECT_FALSE(response->granted_lookahead());
    }
}

TEST_F(TStagedPushTest, DirectPushKeepsWireBytesWhileAnotherInputIsSuspended)
{
    GetGrant();
    WaitFor(SecondInputInvoker_->Suspend())
        .ThrowOnError();
    auto resume = Finally([&] {
        if (SecondInputInvoker_->IsSuspended()) {
            SecondInputInvoker_->Resume();
        }
    });
    auto request = MakeRequest({SourceJobId_}, {{"direct"}});
    ToProto(request->mutable_connection_id(), ConnectionId_);
    request->set_attempt(2);
    request->set_requested_bytes(0);
    auto* job = request->mutable_jobs(0);
    job->add_memory_sizes(4_KB);
    job->add_offers()->set_stream_spec_id(1);
    ToProto(request->add_jobs()->mutable_job_id(), SecondDestination_);
    auto futureResponse = request->Invoke();
    const auto deadline = TInstant::Now() + TDuration::Seconds(5);
    while (!InputLimit_->Read().CumulativeCountIn && TInstant::Now() < deadline) {
        WaitFor(InputBuffer_->GetInflightMetrics())
            .ThrowOnError();
    }
    ASSERT_EQ(1, InputLimit_->Read().CumulativeCountIn);
    ASSERT_FALSE(futureResponse.IsSet());
    EXPECT_GT(InputLimit_->Read().ReservedBytes, 0);

    auto poll = Proxy_.PushMessages();
    ToProto(poll->mutable_connection_id(), ConnectionId_);
    poll->set_attempt(3);
    poll->set_requested_bytes(1_MB);
    poll->set_requested_records(1);
    AddSingleRecordOffer(poll.Get(), 1_KB);
    auto pollResponseOrError = WaitFor(poll->Invoke().WithTimeout(TDuration::Seconds(5)));
    EXPECT_THAT(pollResponseOrError.GetMessage(), ::testing::HasSubstr("PushMessages attempt is busy or obsolete"));

    SecondInputInvoker_->Resume();
    WaitFor(futureResponse)
        .ThrowOnError();
    while (InputLimit_->Read().ReservedBytes && TInstant::Now() < deadline) {
        WaitFor(InputBuffer_->GetInflightMetrics())
            .ThrowOnError();
    }
    EXPECT_EQ(0, InputLimit_->Read().ReservedBytes);
    EXPECT_THAT(ExtractMessageIds(), ::testing::ElementsAre("direct"));
    GetGrant(/*attempt*/ 4);
}

TEST_F(TStagedPushTest, InputFailurePreservesLookaheadReservationOnAcceptedInput)
{
    auto poll = Proxy_.PushMessages();
    poll->set_attempt(1);
    poll->set_request_lookahead(true);
    poll->set_requested_bytes(1_MB);
    poll->set_requested_records(4);
    AddSingleRecordOffer(poll.Get(), 8_KB);
    AddSingleRecordOffer(poll.Get(), 8_KB);
    ToProto(poll->mutable_jobs(1)->mutable_job_id(), SecondDestination_);
    auto grant = WaitFor(poll->Invoke())
        .ValueOrThrow();
    ASSERT_EQ(2, grant->transfers_size());
    ASSERT_TRUE(grant->granted_lookahead());
    ConnectionId_ = NYT::FromProto<TGuid>(grant->connection_id());

    WaitFor(MakePart(0, "c", 3)->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(1, "d", 3)->Invoke())
        .ThrowOnError();
    auto request = StageFirstGroupAndMakeCarryRequest(1_MB);
    auto* offer = request->mutable_jobs(0)->mutable_offers(0);
    offer->set_requested_memory(offer->carried_memory());
    ToProto(request->add_jobs()->mutable_job_id(), SecondDestination_);

    WaitFor(SecondInputInvoker_->Suspend())
        .ThrowOnError();
    auto resume = Finally([&] {
        if (SecondInputInvoker_->IsSuspended()) {
            SecondInputInvoker_->Resume();
        }
    });
    auto futureResponse = request->Invoke();
    const auto deadline = TInstant::Now() + TDuration::Seconds(5);
    while (InputLimit_->Read().CumulativeCountIn < 2 && !futureResponse.IsSet() && TInstant::Now() < deadline) {
        WaitFor(InputBuffer_->GetInflightMetrics())
            .ThrowOnError();
    }
    ASSERT_EQ(2, InputLimit_->Read().CumulativeCountIn);
    ASSERT_FALSE(futureResponse.IsSet());

    {
        auto guard = Guard(SecondInputLimit_->Transfer.Lock);
        SecondInputLimit_->Transfer.Closed = true;
    }
    SecondInputInvoker_->Resume();
    auto responseOrError = WaitFor(futureResponse);
    ASSERT_FALSE(responseOrError.IsOK());
    EXPECT_THAT(responseOrError.GetMessage(), ::testing::HasSubstr("removed job"));

    // Drain any reservation releases queued by the failed admission.
    WaitFor(InputBuffer_->GetInflightMetrics())
        .ThrowOnError();
    EXPECT_EQ(8_KB, InputLimit_->Read().ReservedBytes);
}

TEST_F(TStagedPushTest, FullInputDoesNotBlockAnotherJob)
{
    GetGrant(1, 352_MB, /*deferred*/ false, 4, /*split*/ true, std::nullopt, false, 900_KB);
    auto owner = std::exchange(ConnectionId_, {});
    GetGrant(1, 352_MB, /*deferred*/ true, 4, /*split*/ false, std::nullopt, false, 128_KB);
    auto waiter = std::exchange(ConnectionId_, {});
    GetGrant(1, 352_MB, /*deferred*/ false, 4, /*split*/ false, std::nullopt, true);
    ConnectionId_ = owner;
    GetGrant(2, 0, true);
    ConnectionId_ = waiter;
    GetGrant(2, 352_MB, /*deferred*/ false, 4, /*split*/ false, std::nullopt, false, 128_KB);
}

TEST_F(TStagedPushTest, RejectsOverdrawBeforeAdmission)
{
    GetGrant();
    auto part = MakePart(0, "a");
    part->set_memory_size(16_KB + 1);
    EXPECT_FALSE(WaitFor(part->Invoke()).IsOK());
    WaitFor(MakePart(0, "a")->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(1, "b")->Invoke())
        .ThrowOnError();
    auto admission = MakeAdmission();
    admission->mutable_jobs(0)->set_memory_sizes(1, 4_KB + 1);
    EXPECT_FALSE(WaitFor(admission->Invoke()).IsOK());
    EXPECT_TRUE(ExtractMessages().empty());
}

TEST_F(TStagedPushTest, OversizedDemandCannotRefillCarriedLookahead)
{
    ConfigureReceiver(8, 128_MB);
    GetGrant(1, 128_MB, /*deferred*/ false, 4, /*split*/ true);
    // Rounding down to half the new demand would still match the old half.
    AdmitAndCarry(128_MB + 1, 64_MB);
}

NProfiling::NProto::TProjection ReadPushSensor(
    const NProfiling::NProto::TSensorDump& dump,
    TStringBuf name,
    TStringBuf tagKey = {},
    TStringBuf tagValue = {})
{
    for (const auto& cube : dump.cubes()) {
        if (cube.name() != name) {
            continue;
        }
        for (const auto& projection : cube.projections()) {
            if (tagKey.empty() && projection.tag_ids().empty()) {
                return projection;
            }
            if (projection.tag_ids_size() == 1) {
                const auto& tag = dump.tags(projection.tag_ids(0));
                if (tag.key() == tagKey && tag.value() == tagValue) {
                    return projection;
                }
            }
        }
    }
    ADD_FAILURE() << "Missing push sensor " << name;
    return {};
}

TEST_F(TStagedPushTest, MultipartChannelsCountOccupiedQueuesAndSharedParts)
{
    GetGrant(/*attempt*/ 1, /*bytes*/ 1_MB, /*deferred*/ false, /*records*/ 5);
    auto registry = New<NProfiling::TSolomonRegistry>();
    registry->SetWindowSize(2);
    TParallelPushSender sender(
        NRpc::CreateLocalChannel(Server_),
        nullptr,
        TPushByteWindow{New<TAsyncSemaphore>(1_MB)},
        New<TAsyncSemaphore>(4),
        NProfiling::TSensorsOwner(NProfiling::TProfiler(registry, "/test")),
        "worker");
    sender.OnResponse(NProto::TRspPushMessages{}, TInstant::Now());
    auto spec = New<TDynamicMessageDistributorSpec>();
    spec->MaxParallelPushes = 4;
    spec->MaxParallelPushesPerJob = 2;
    auto request = sender.PushMessages(spec->MaxParallelPushes);
    ToProto(request->mutable_connection_id(), ConnectionId_);
    request->set_attempt(2);
    for (int count : {3, 1, 0, 1}) {
        auto* job = request->add_jobs();
        ToProto(job->mutable_job_id(), TGuid::Create());
        job->set_message_count(count);
    }

    // The first job uses two queues. The other nonempty jobs share the last part.
    std::deque<TPushPart> parts;
    for (int index = 0; index < 5; ++index) {
        if (index < 4) {
            parts.push_back({index, TMessageBatchSerializer(StreamSpecStorage_->GetStreamSpecs()), 4_KB});
        }
        parts.back().Serializer.AddMessage(MakeTestTask(ToString(index), index, DestinationJobId_, SourceJobId_).Task.Message);
    }
    auto futures = sender.Start(
        request,
        std::move(parts),
        spec,
        "worker",
        ActionQueue_->GetInvoker(),
        New<TCancelableContext>(),
        /*lookahead*/ false);
    sender.Finish(std::move(futures))
        .ThrowOnError();

    registry->Collect();
    const auto dump = registry->DumpSensors();
    const auto push = ReadPushSensor(dump, "yt/test/multipart_push_channels").summary();
    EXPECT_EQ(1, push.count());
    EXPECT_EQ(3, push.sum());
    const auto jobs = ReadPushSensor(dump, "yt/test/multipart_push_channels_per_job").summary();
    EXPECT_EQ(3, jobs.count());
    EXPECT_EQ(4, jobs.sum());
    EXPECT_EQ(2, jobs.max());
}

TEST_F(TStagedPushTest, PartChannelsFollowBatchSizeAndExpireAfterIdlePolls)
{
    struct TCountingChannelFactory
        : public NRpc::IChannelFactory
    {
        NRpc::IServerPtr Server;
        int Count = 0;

        NRpc::IChannelPtr CreateChannel(const std::string& /*address*/) override
        {
            ++Count;
            return NRpc::CreateLocalChannel(Server);
        }
    };

    GetGrant(/*attempt*/ 1, /*bytes*/ 1_MB, /*deferred*/ false, /*records*/ 4);
    auto state = New<TMessageDistributorState>(New<TFixedJobDirectory>(THashSet<TJobId>{DestinationJobId_, SourceJobId_}));
    auto factory = New<TCountingChannelFactory>();
    factory->Server = Server_;
    TParallelPushSender sender(NRpc::CreateLocalChannel(Server_), factory, state->PushBytes, state->PushSlots);
    auto spec = New<TDynamicMessageDistributorSpec>();
    spec->MaxParallelPushes = 4;
    spec->MaxParallelPushesPerJob = 2;
    sender.OnResponse(NProto::TRspPushMessages{}, TInstant::Now());

    auto request = sender.PushMessages(spec->MaxParallelPushes);
    ToProto(request->mutable_connection_id(), ConnectionId_);
    request->set_attempt(2);
    auto* job = request->add_jobs();
    ToProto(job->mutable_job_id(), DestinationJobId_);
    job->set_message_count(4);
    std::deque<TPushPart> parts;
    for (int index = 0; index < job->message_count(); ++index) {
        parts.push_back({index, TMessageBatchSerializer(StreamSpecStorage_->GetStreamSpecs())});
        parts.back().MemorySize = 4_KB;
        parts.back().Serializer.AddMessage(MakeTestTask(ToString(index), index, DestinationJobId_, SourceJobId_).Task.Message);
    }

    // Each record needs a separate part, even though their total size is below three targets.
    const auto target = parts.front().Serializer.GetByteSize() * 3 / 2;
    spec->PushPartSize = TSize(target);

    // StagePart accepts identical retries.
    auto stage = [&] (int expectedChannels) {
        auto futures = sender.Start(
            request,
            parts,
            spec,
            "worker",
            ActionQueue_->GetInvoker(),
            New<TCancelableContext>(),
            /*lookahead*/ false);
        EXPECT_EQ(std::ssize(futures), expectedChannels);
        sender.Finish(std::move(futures))
            .ThrowOnError();
    };

    stage(2);
    EXPECT_EQ(factory->Count, 2);

    spec->MaxParallelPushesPerJob = 4;
    stage(4);
    const auto lastWidePush = TInstant::Now();
    EXPECT_EQ(factory->Count, 4);

    sender.PushMessages(spec->MaxParallelPushes, lastWidePush + TDuration::Seconds(15));
    stage(4);
    EXPECT_EQ(factory->Count, 4);

    const auto expiry = TInstant::Now() + TDuration::Seconds(30);
    spec->MaxInFlightBytesPerConnection = TSize(3 * target);
    stage(3);
    sender.PushMessages(spec->MaxParallelPushes, expiry);
    spec->MaxInFlightBytesPerConnection = TSize(3 * target + 1);
    stage(4);
    EXPECT_EQ(factory->Count, 5);
}

TEST_F(TStagedPushTest, LargeRecordGrantIncludesRpcTimeout)
{
    auto spec = New<TDynamicMessageDistributorSpec>();
    spec->PushMessagesTimeout = TDuration::Seconds(30);
    Service_->Reconfigure(*spec);

    auto request = Proxy_.PushMessages();
    request->set_attempt(1);
    request->set_requested_bytes(12_MB);
    request->set_requested_records(1);
    AddSingleRecordOffer(request.Get(), 12_MB);
    auto response = WaitFor(request->Invoke())
        .ValueOrThrow();
    EXPECT_EQ((spec->PushMessagesTimeout + PushGrantLifetime).MicroSeconds(), response->grant_lifetime_us());

    auto state = New<TMessageDistributorState>(New<TFixedJobDirectory>(THashSet<TJobId>{DestinationJobId_, SourceJobId_}));
    TParallelPushSender sender(NRpc::CreateLocalChannel(Server_), nullptr, state->PushBytes, state->PushSlots);
    sender.OnResponse(*response, TInstant::Now() - TDuration::Seconds(12));
    EXPECT_EQ(12_MB, sender.GetGrantedBytes());
}

TEST_F(TStagedPushTest, CarryingLookaheadDoesNotExtendItsDeadline)
{
    auto state = New<TMessageDistributorState>(New<TFixedJobDirectory>(THashSet<TJobId>{DestinationJobId_, SourceJobId_}));
    TParallelPushSender sender(NRpc::CreateLocalChannel(Server_), nullptr, state->PushBytes, state->PushSlots);
    NProto::TRspPushMessages response;
    response.set_granted_bytes(512_KB);
    response.set_granted_records(2);
    response.set_granted_lookahead(true);
    sender.OnResponse(response, TInstant::Now() - PushGrantLifetime - TDuration::Seconds(1));
    sender.OnResponse(response, TInstant::Now(), /*usedLookahead*/ true);

    EXPECT_EQ(sender.GetGrantedBytes(), 0);
    EXPECT_TRUE(sender.HasLookahead());
}

TEST_F(TStagedPushTest, LookaheadCanArriveFirstButCannotEnterTheBufferFirst)
{
    GetGrant(1, 1_MB, /*deferred*/ false, 4, /*split*/ true);
    WaitFor(MakePart(1, "d", 3)->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(0, "c", 3)->Invoke())
        .ThrowOnError();
    EXPECT_FALSE(WaitFor(MakeAdmission(3)->Invoke()).IsOK());
    EXPECT_TRUE(ExtractMessages().empty());

    AdmitAndCarry(1_MB, 512_KB, /*expectLookahead*/ true);

    WaitFor(MakePart(0, "e", 4)->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(1, "f", 4)->Invoke())
        .ThrowOnError();
    auto second = MakeAdmission(3);
    second->set_use_lookahead(true);
    auto* offer = second->mutable_jobs(0)->mutable_offers(0);
    offer->set_carried_memory(8_KB);
    offer->set_carried_inflated_bytes(2_KB);
    offer->set_requested_memory(8_KB);
    WaitFor(second->Invoke())
        .ThrowOnError();
    EXPECT_FALSE(WaitFor(MakeAdmission(3)->Invoke()).IsOK());
    WaitFor(MakeAdmission(4)->Invoke())
        .ThrowOnError();
    EXPECT_THAT(ExtractMessageIds(), ::testing::ElementsAre("c", "d", "e", "f"));
}

TEST_F(TStagedPushTest, ResetDropsCarriedGroupWithSkippedLargerHead)
{
    ConnectionId_ = TGuid::Create();
    auto request = MakeAdmission();
    request->set_use_lookahead(true);
    request->set_requested_bytes(1_MB);
    request->set_requested_records(4);
    auto* offer = request->mutable_jobs(0)->mutable_offers(0);
    offer->set_carried_memory(8_KB);
    offer->set_carried_inflated_bytes(2_KB);
    offer->set_requested_memory(8_KB);
    offer->set_head_memory(16_KB);
    offer->set_head_inflated_bytes(8_KB);
    offer->set_head_batch_bytes(8_KB);
    offer->set_head_id(5);
    auto response = WaitFor(request->Invoke())
        .ValueOrThrow();
    EXPECT_TRUE(response->reset());
    EXPECT_EQ(0, response->transfers_size());
    EXPECT_TRUE(ExtractMessages().empty());
}

TEST_F(TStagedPushTest, LookaheadCannotSpendTheFirstGroupTwice)
{
    GetGrant(1, 1_MB, /*deferred*/ false, 4, /*split*/ true);
    WaitFor(MakePart(0, "a")->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(1, "b")->Invoke())
        .ThrowOnError();
    auto excess = MakePart(0, "c", 3);
    excess->set_memory_size(8_KB + 1);
    EXPECT_FALSE(WaitFor(excess->Invoke()).IsOK());
    WaitFor(MakePart(0, "c", 3)->Invoke())
        .ThrowOnError();
    auto first = MakeAdmission();
    first->set_use_lookahead(true);
    auto* offer = first->mutable_jobs(0)->mutable_offers(0);
    offer->set_requested_memory(4_KB);
    offer->set_carried_memory(4_KB);
    offer->set_carried_inflated_bytes(1_KB);
    WaitFor(first->Invoke())
        .ThrowOnError();
    EXPECT_FALSE(WaitFor(MakePart(1, "d", 3)->Invoke()).IsOK());
    GetGrant(3, 0, true);
    EXPECT_FALSE(WaitFor(MakePart(1, "late", 3)->Invoke()).IsOK());
    EXPECT_THAT(ExtractMessageIds(), ::testing::ElementsAre("a", "b"));
}

TEST_F(TStagedPushTest, FailedAdmissionInvalidatesLookahead)
{
    GetGrant(1, 1_MB, /*deferred*/ false, 4, /*split*/ true);
    WaitFor(MakePart(0, "c", 3)->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(1, "d", 3)->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(0, "a")->Invoke())
        .ThrowOnError();
    auto request = MakeAdmission();
    request->set_use_lookahead(true);
    EXPECT_FALSE(WaitFor(request->Invoke()).IsOK());
    EXPECT_FALSE(WaitFor(MakeAdmission(3)->Invoke()).IsOK());
    EXPECT_TRUE(ExtractMessages().empty());
}

TEST_F(TStagedPushTest, PartialAdmissionInvalidatesLookahead)
{
    GetGrant(1, 1_MB, /*deferred*/ false, 4, /*split*/ true);
    WaitFor(MakePart(0, "c", 3)->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(1, "d", 3)->Invoke())
        .ThrowOnError();
    auto request = StageFirstGroupAndMakeCarryRequest(1_MB);
    InputLimit_->SetLimitBytes(1);

    auto response = WaitFor(request->Invoke())
        .ValueOrThrow();
    EXPECT_THAT(response->message_states(), ::testing::ElementsAre(ToProto(EMessageDeliveryState::Accepted), ToProto(EMessageDeliveryState::CongestionDeclined)));
    EXPECT_EQ(0, response->granted_bytes());
    auto latePartOrError = WaitFor(MakePart(0, "c", 3)->Invoke());
    EXPECT_TRUE(latePartOrError.FindMatching([] (const TError& error) {
        return error.Attributes().Find<bool>("discarded_lookahead").value_or(false);
    }));
    EXPECT_FALSE(WaitFor(MakeAdmission(3)->Invoke()).IsOK());
    EXPECT_THAT(ExtractMessageIds(), ::testing::ElementsAre("a"));
}

TEST_F(TStagedPushTest, RechecksSourcesAtAdmission)
{
    GetGrant();
    WaitFor(MakePart(0, "first")->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(1, "second")->Invoke())
        .ThrowOnError();

    auto request = MakeAdmission();
    auto* job = request->mutable_jobs(0);
    for (int index = 0; index < 2; ++index) {
        job->set_source_job_ids(index, DeadSourceJobId_.Underlying().Parts64[index]);
    }
    auto response = WaitFor(request->Invoke())
        .ValueOrThrow();
    EXPECT_THAT(response->message_states(), ::testing::Each(ToProto(EMessageDeliveryState::Declined)));
    EXPECT_TRUE(ExtractMessages().empty());
}

TEST_F(TStagedPushTest, AdmitsReorderedPartsOnlyOnceAndInRecordOrder)
{
    GetGrant();
    WaitFor(MakePart(1, "second")->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(1, "second")->Invoke())
        .ThrowOnError();
    EXPECT_FALSE(WaitFor(MakePart(1, "different")->Invoke()).IsOK());
    EXPECT_TRUE(ExtractMessages().empty());
    WaitFor(MakePart(0, "first")->Invoke())
        .ThrowOnError();
    EXPECT_TRUE(ExtractMessages().empty());

    auto response = WaitFor(MakeAdmission()->Invoke())
        .ValueOrThrow();
    EXPECT_THAT(response->message_states(), ::testing::Each(ToProto(EMessageDeliveryState::Accepted)));
    EXPECT_THAT(ExtractMessageIds(), ::testing::ElementsAre("first", "second"));
    EXPECT_FALSE(WaitFor(MakeAdmission()->Invoke()).IsOK());
    EXPECT_FALSE(WaitFor(MakePart(0, "first")->Invoke()).IsOK());
}

TEST_F(TStagedPushTest, PreservesStagedRecordPositionsAcrossRepeatedJobs)
{
    GetGrant(1, 1_MB, /*deferred*/ false, /*records*/ 3);
    auto first = MakePart(0, std::vector<TRecord>{{"first"}, {"unknown"}});
    first->clear_job_id();
    auto second = MakePart(1, "second");
    second->set_first_record(2);
    WaitFor(second->Invoke())
        .ThrowOnError();
    WaitFor(first->Invoke())
        .ThrowOnError();

    auto request = MakeAdmission();
    auto job = request->jobs(0);
    job.set_message_count(1);
    job.mutable_memory_sizes()->RemoveLast();
    job.set_source_run_lengths(0, 1);
    *request->mutable_jobs(0) = job;
    *request->add_jobs() = job;
    *request->add_jobs() = job;
    WaitFor(request->Invoke())
        .ThrowOnError();
    EXPECT_THAT(ExtractMessageIds(), ::testing::ElementsAre("first", "unknown", "second"));
}

TEST_F(TStagedPushTest, RejectsInvalidSizesAndHolesBeforeAdmission)
{
    GetGrant();
    for (auto delta : {-1, 1}) {
        auto part = MakePart(0, "first");
        part->set_byte_size(part->byte_size() + delta);
        EXPECT_FALSE(WaitFor(part->Invoke()).IsOK());
    }
    WaitFor(MakePart(1, "second")->Invoke())
        .ThrowOnError();
    EXPECT_FALSE(WaitFor(MakeAdmission()->Invoke()).IsOK());
    EXPECT_FALSE(WaitFor(MakePart(0, "first")->Invoke()).IsOK());
    EXPECT_TRUE(ExtractMessages().empty());

    GetGrant(3, 1);
    EXPECT_FALSE(WaitFor(MakePart(0, "too big", 4)->Invoke()).IsOK());
    GetGrant(5);
    EXPECT_FALSE(WaitFor(MakePart(0, "obsolete", 4)->Invoke()).IsOK());
    WaitFor(MakePart(0, "first", 6)->Invoke())
        .ThrowOnError();
    auto overlap = MakePart(1, "second", 6);
    overlap->set_first_record(0);
    WaitFor(overlap->Invoke())
        .ThrowOnError();
    EXPECT_FALSE(WaitFor(MakeAdmission(6)->Invoke()).IsOK());
    EXPECT_TRUE(ExtractMessages().empty());
}

TEST_F(TStagedPushTest, ReceiptDoesNotConfirmParsing)
{
    GetGrant();
    auto part = MakePart(0, "first");
    part->Attachments()[0] = TSharedRef::FromString(std::string("malformed"));
    part->set_byte_size(part->Attachments()[0].Size());
    WaitFor(part->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(1, "second")->Invoke())
        .ThrowOnError();
    EXPECT_FALSE(WaitFor(MakeAdmission()->Invoke()).IsOK());
    EXPECT_TRUE(ExtractMessages().empty());
}

TEST_F(TPushMessagesTest, ParallelConnectionPreservesOrderAndReleasesTransportBudget)
{
    auto state = New<TMessageDistributorState>(New<TFixedJobDirectory>(THashSet<TJobId>{DestinationJobId_, SourceJobId_}));
    auto spec = state->DynamicPipelineSpec.Acquire()->MessageDistributor;
    spec->CompressionCodec = NCompression::ECodec::None;
    spec->SendQueueBatchDuration = TDuration::MilliSeconds(5);
    spec->PushPartSize = TSize(1);
    // The local channel shares the outgoing attachments with the receiver.
    // The whole batch must not fit in the transport window.
    spec->MaxInFlightBytesPerConnection = TSize(128);
    spec->MaxParallelPushes = 4;
    spec->MaxParallelPushesPerJob = 2;
    auto connection = New<TWorkerConnection>(
        state,
        NRpc::CreateLocalChannel(Server_),
        "destination-worker",
        StreamSpecStorage_,
        CreateSerializedInvoker(ActionQueue_->GetInvoker()),
        ActionQueue_->GetInvoker(),
        NProfiling::TSensorsOwner());
    connection->Reconfigure(spec);
    auto stop = Finally([&] {
        connection->Stop(/*checkJobsStopped*/ false);
    });

    auto completed = NewPromise<void>();
    auto count = std::make_shared<std::atomic<int>>(0);
    constexpr int MessageCount = 10;
    std::deque<TMessageId> ids;
    for (int index = 0; index < MessageCount; ++index) {
        auto task = MakeTestTask(ToString(index), index, DestinationJobId_, SourceJobId_);
        ids.push_back(task.Task.Message->MessageId);
        task.Task.OnDistributed = TOnDistributedCallback::FromCallback([completed, count] {
            if (++*count == MessageCount) {
                completed.Set();
            }
        });
        SendTask(connection, state->JobDirectory->GetSnapshot(), std::move(task));
    }
    connection->Start();
    std::vector<std::string> received;
    for (int attempt = 0; attempt < 1000 && received.empty(); ++attempt) {
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(5));
        received = ExtractMessageIds();
    }
    ASSERT_EQ(std::ssize(received), MessageCount);
    for (int index = 0; index < MessageCount; ++index) {
        EXPECT_EQ(received[index], ToString(index));
    }
    InputBuffer_->MarkPersisted(std::move(ids));
    WaitFor(completed.ToFuture().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    EXPECT_EQ(count->load(), MessageCount);
    EXPECT_TRUE(state->PushBytes.Capacity->IsFree());
    EXPECT_TRUE(state->PushSlots->IsFree());
}

TEST_F(TPushMessagesTest, DeclinesOnlyDeadSourceMessages)
{
    auto request = MakeRequest(
        {SourceJobId_, DeadSourceJobId_, OtherSourceJobId_},
        {{"a", 0}, {"b", 1}, {"c", 1}, {"d", 0}, {"e", 0}, {"f", 2}});
    auto response = WaitFor(request->Invoke())
        .ValueOrThrow();

    const auto accepted = ToProto(EMessageDeliveryState::Accepted);
    const auto declined = ToProto(EMessageDeliveryState::Declined);
    EXPECT_FALSE(response->layout_mismatch());
    EXPECT_THAT(response->message_states(), ::testing::ElementsAre(accepted, declined, declined, accepted, accepted, accepted));
    EXPECT_THAT(ExtractMessageIds(), ::testing::UnorderedElementsAre("a", "d", "e", "f"));
}

TEST_F(TPushMessagesTest, AttachesNoSourcesForInputMessagesDeduplication)
{
    WaitFor(MakeRequest({SourceJobId_}, {{"a", 0}})->Invoke())
        .ThrowOnError();
    auto messages = ExtractMessages();
    ASSERT_EQ(std::ssize(messages), 1);
    EXPECT_EQ(messages[0]->GetSourceId(), std::nullopt);
}

class TSourcedPushMessagesTest
    : public TStagedPushTest
{
protected:
    void SetUp() override
    {
        InputDeduplication_ = EInputDeduplication::Frontier;
        TStagedPushTest::SetUp();
    }
};

TEST_F(TSourcedPushMessagesTest, PreservesSourcesAcrossReorderedParts)
{
    GetGrant(1, 1_MB, /*deferred*/ false, /*records*/ 3);
    WaitFor(MakePart(1, std::vector<TRecord>{{"second"}, {"third"}})->Invoke())
        .ThrowOnError();
    WaitFor(MakePart(0, "first")->Invoke())
        .ThrowOnError();

    auto request = MakeAdmission({SourceJobId_, OtherSourceJobId_}, {{"first", 0}, {"second", 0}, {"third", 1}});
    WaitFor(request->Invoke())
        .ThrowOnError();
    const auto messages = ExtractMessages();
    ASSERT_EQ(3u, messages.size());
    EXPECT_EQ(TMessageId("first"), messages[0]->MessageId);
    EXPECT_EQ(TSourceId(SourceJobId_.Underlying()), messages[0]->GetSourceId());
    EXPECT_EQ(TMessageId("second"), messages[1]->MessageId);
    EXPECT_EQ(TSourceId(SourceJobId_.Underlying()), messages[1]->GetSourceId());
    EXPECT_EQ(TMessageId("third"), messages[2]->MessageId);
    EXPECT_EQ(TSourceId(OtherSourceJobId_.Underlying()), messages[2]->GetSourceId());
}

TEST_F(TSourcedPushMessagesTest, AttachesSourcesOfLiveSourceJobs)
{
    WaitFor(MakeRequest({SourceJobId_, DeadSourceJobId_, OtherSourceJobId_, SourcelessJobId_}, {{"a", 0}, {"b", 1}, {"c", 2}, {"d", 0}, {"e", 3}})->Invoke())
        .ThrowOnError();
    THashMap<std::string, std::optional<TSourceId>> sources;
    for (const auto& message : ExtractMessages()) {
        sources.emplace(message->MessageId.Underlying(), message->GetSourceId());
    }
    const decltype(sources) expected{
        {"a", TSourceId(SourceJobId_.Underlying())},
        {"c", TSourceId(OtherSourceJobId_.Underlying())},
        {"d", TSourceId(SourceJobId_.Underlying())},
        {"e", std::nullopt},
    };
    EXPECT_EQ(sources, expected);
}

TEST_F(TPushMessagesTest, ReceiverBehindSenderDefersUnknownSource)
{
    auto request = MakeRequest({SourceJobId_, DeadSourceJobId_}, {{"a", 0}, {"b", 1}}, /*sourceLayoutVersion*/ 2);
    auto* offer = request->mutable_jobs(0)->add_offers();
    offer->set_stream_spec_id(ToProto(TStreamSpecId(1)));
    offer->add_min_order_timestamps(ToProto(DefaultSystemTimestamp));
    offer->add_inflated_byte_sizes(1024);
    auto deferred = WaitFor(request->Invoke())
        .ValueOrThrow();
    EXPECT_TRUE(deferred->layout_mismatch());
    EXPECT_THAT(deferred->message_states(), ::testing::Each(ToProto(EMessageDeliveryState::Declined)));
    EXPECT_TRUE(ExtractMessageIds().empty());

    TConnectionGrants grants;
    grants.AddJob(DestinationJobId_, BuildInputStreamOrder({DefaultStreamId}));
    EXPECT_EQ(1, grants.Decode(deferred->Attachments()));

    // Known sources do not wait for the receiver to catch up.
    auto accepted = WaitFor(MakeRequest({SourceJobId_}, {{"a", 0}}, /*sourceLayoutVersion*/ 2)->Invoke())
        .ValueOrThrow();
    EXPECT_FALSE(accepted->layout_mismatch());
    EXPECT_EQ(accepted->receiver_layout_version(), 1);
    EXPECT_THAT(accepted->message_states(), ::testing::ElementsAre(ToProto(EMessageDeliveryState::Accepted)));
}

TEST_F(TPushMessagesTest, RejectsMalformedSourceMetadata)
{
    std::vector<std::function<void(NProto::TReqPushMessages::TJobData*)>> corruptions{
        [] (auto* job) {
            job->clear_source_job_ids();
        },
        [] (auto* job) {
            job->mutable_source_job_ids()->RemoveLast();
        },
        [] (auto* job) {
            job->set_source_run_indexes(1, 2);
        },
        [] (auto* job) {
            job->set_source_run_lengths(1, 0);
        },
        [] (auto* job) {
            job->set_source_run_lengths(1, 2);
        },
        [] (auto* job) {
            job->mutable_source_run_lengths()->RemoveLast();
        },
    };
    for (const auto& corrupt : corruptions) {
        auto request = MakeRequest({SourceJobId_, OtherSourceJobId_}, {{"a", 0}, {"b", 1}});
        corrupt(request->mutable_jobs(0));
        auto responseOrError = WaitFor(request->Invoke());
        EXPECT_THAT(responseOrError.GetMessage(), ::testing::HasSubstr("Invalid source metadata"));
    }

    auto request = MakeRequest({SourceJobId_}, {{"a", 0}});
    request->clear_source_layout_version();
    EXPECT_THAT(WaitFor(request->Invoke()).GetMessage(), ::testing::HasSubstr("Invalid source metadata"));
}

TEST_F(TPushMessagesTest, ConnectionSendsLiveTasksOnly)
{
    auto jobDirectory = New<TFixedJobDirectory>(THashSet<TJobId>{DestinationJobId_, SourceJobId_});
    auto connection = New<TWorkerConnection>(
        New<TMessageDistributorState>(jobDirectory),
        NRpc::CreateLocalChannel(Server_),
        /*workerAddress*/ "destination-worker",
        StreamSpecStorage_,
        CreateSerializedInvoker(ActionQueue_->GetInvoker()),
        /*poolInvoker*/ ActionQueue_->GetInvoker(),
        NProfiling::TSensorsOwner());
    auto dynamicSpec = New<TDynamicMessageDistributorSpec>();
    dynamicSpec->SendQueueBatchDuration = TDuration::MilliSeconds(10);
    connection->Reconfigure(dynamicSpec);

    SendTask(connection, jobDirectory->GetSnapshot(), MakeTestTask("a", 0, DestinationJobId_, SourceJobId_));
    SendTask(connection, jobDirectory->GetSnapshot(), MakeTestTask("b", 1, DestinationJobId_, DeadSourceJobId_));
    SendTask(connection, jobDirectory->GetSnapshot(), MakeTestTask("c", 2, DestinationJobId_, SourceJobId_));
    connection->Start();

    std::vector<std::string> received;
    for (int attempt = 0; attempt < 1000 && received.size() < 2; ++attempt) {
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(10));
        auto messageIds = ExtractMessageIds();
        received.insert(received.end(), messageIds.begin(), messageIds.end());
    }
    EXPECT_THAT(received, ::testing::UnorderedElementsAre("a", "c"));

    // The task of the dead source was dropped, not kept for a retry.
    auto returned = WaitFor(connection->StopJob(DestinationJobId_).AsUnique())
        .ValueOrThrow();
    std::vector<std::string> returnedIds;
    for (const auto& task : returned) {
        returnedIds.emplace_back(task.Message->MessageId.Underlying());
    }
    EXPECT_THAT(returnedIds, ::testing::UnorderedElementsAre("a", "c"));
    connection->Stop(/*checkJobsStopped*/ false);
}

////////////////////////////////////////////////////////////////////////////////

//! Hands out the first PushMessages requests to the test, which replies to them by hand.
class TControlledMessageService
    : public NRpc::TServiceBase
{
public:
    using TContextPtr = TIntrusivePtr<TTypedServiceContextImpl<NProto::TReqPushMessages, NProto::TRspPushMessages>>;
    using TPartContextPtr = TIntrusivePtr<TTypedServiceContextImpl<NProto::TReqStagePart, NProto::TRspStagePart>>;

    struct TRequests
    {
        std::array<TPromise<TContextPtr>, 7> Admissions;
        TPromise<TPartContextPtr> HeldPart;
        TError SecondLookaheadPartError;
    };

    TControlledMessageService(IInvokerPtr invoker, std::weak_ptr<TRequests> requests)
        : TServiceBase(std::move(invoker), TMessageServiceProxy::GetDescriptor(), NLogging::TLogger("TestMessageService"))
        , Requests_(std::move(requests))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(StagePart));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PushMessages));
    }

private:
    const std::weak_ptr<TRequests> Requests_;
    int RequestIndex_ = 0;

    DECLARE_RPC_SERVICE_METHOD(NProto, StagePart)
    {
        if (auto requests = Requests_.lock(); requests && requests->HeldPart && request->attempt() == 3) {
            if (request->part_index() == 0) {
                requests->HeldPart.Set(context);
            } else {
                context->Reply(requests->SecondLookaheadPartError);
            }
            return;
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto, PushMessages)
    {
        if (auto requests = Requests_.lock(); requests && RequestIndex_ < std::ssize(requests->Admissions)) {
            requests->Admissions[RequestIndex_++].Set(context);
        } else {
            context->Reply(TError("Unexpected request in test"));
        }
    }
};

//! A worker connection from a source job, replaced by its successor, to one destination job.
class TSourceJobReplacementTest
    : public ::testing::Test
{
protected:
    const TJobId PredecessorJobId_ = TJobId(TGuid(0, 1));
    const TJobId SuccessorJobId_ = TJobId(TGuid(0, 2));
    const TJobId DestinationJobId_ = TJobId(TGuid(0, 3));
    const TJobId LookaheadJobId_ = TJobId(TGuid(0, 4));
    const TActionQueuePtr ActionQueue_ = New<TActionQueue>("SourceJobReplacementTest");
    const IInvokerPtr SerializedInvoker_ = CreateSerializedInvoker(ActionQueue_->GetInvoker());
    const NRpc::IServerPtr Server_ = NRpc::CreateLocalServer();
    const TStreamSpecStoragePtr StreamSpecStorage_ = MakeTestStreamSpecStorage();
    const TIntrusivePtr<TFixedJobDirectory> JobDirectory_ = New<TFixedJobDirectory>(THashSet<TJobId>{PredecessorJobId_, DestinationJobId_});

    const IStatusProfilerPtr WorkerStatusProfiler_ = CreateSyncStatusProfiler();
    const NProfiling::TSolomonRegistryPtr Registry_ = New<NProfiling::TSolomonRegistry>();
    std::shared_ptr<TControlledMessageService::TRequests> Requests_ = std::make_shared<TControlledMessageService::TRequests>();
    TMessageDistributorStatePtr State_;
    TWorkerConnectionPtr Connection_;

    void SetUp() override
    {
        for (auto& request : Requests_->Admissions) {
            request = NewPromise<TControlledMessageService::TContextPtr>();
        }
        Server_->RegisterService(New<TControlledMessageService>(ActionQueue_->GetInvoker(), Requests_));
        Server_->Start();

        Registry_->SetWindowSize(2);
        NProfiling::TProfiler profiler(Registry_, "/test");
        State_ = New<TMessageDistributorState>(JobDirectory_, WorkerStatusProfiler_->WithPrefix("/message_distributor"), profiler);
        Connection_ = New<TWorkerConnection>(
            State_,
            NRpc::CreateLocalChannel(Server_),
            /*workerAddress*/ "destination-worker",
            StreamSpecStorage_,
            SerializedInvoker_,
            ActionQueue_->GetInvoker(),
            NProfiling::TSensorsOwner(profiler));
        Connection_->Reconfigure(State_->DynamicPipelineSpec.Acquire()->MessageDistributor);
    }

    void TearDown() override
    {
        Connection_->Stop(/*checkJobsStopped*/ false);
        Requests_.reset();
        WaitFor(Server_->Stop())
            .ThrowOnError();
        ActionQueue_->Shutdown();
    }

    void ExpectTransferError(TStringBuf cause)
    {
        const auto errors = WorkerStatusProfiler_->GetStatus().Errors;
        ASSERT_EQ(1u, errors.size());
        EXPECT_EQ("/message_distributor/data_transfer/destination-worker", errors.begin()->first);
        EXPECT_THAT(Format("%v", errors.begin()->second), ::testing::HasSubstr(std::string(cause)));
    }

    TControlledMessageService::TContextPtr GetRequest(int index)
    {
        auto future = Requests_->Admissions[index].ToFuture();
        WaitFor(future.AsVoid().WithTimeout(TDuration::Seconds(10)))
            .ThrowOnError();
        return std::move(future).AsUnique().GetOrCrash().ValueOrThrow();
    }

    //! Returns the inflated size of the message.
    i64 Send(TStringBuf messageId, TTaskId taskId, TJobId sourceJobId, TOnDistributedCallback onDistributed = {})
    {
        auto task = MakeTestTask(messageId, taskId, DestinationJobId_, sourceJobId);
        task.Task.OnDistributed = std::move(onDistributed);
        auto inflatedBytes = InflatedByteSize(task.Task.Message->ByteSize);
        SendTask(Connection_, JobDirectory_->GetSnapshot(), std::move(task));
        return inflatedBytes;
    }

    void AddTransfer(
        const TControlledMessageService::TContextPtr& context,
        int jobIndex,
        const NProto::TReqPushMessages::TStreamOffer& offer,
        i64 memorySize)
    {
        auto* transfer = context->Response().add_transfers();
        transfer->set_job_index(jobIndex);
        transfer->set_stream_spec_id(offer.stream_spec_id());
        transfer->set_memory_size(memorySize);
        EXPECT_GT(transfer->memory_size(), 0);
    }

    void Reply(
        const TControlledMessageService::TContextPtr& context,
        i64 byteLimit = 0,
        std::optional<TJobId> fundedJob = std::nullopt,
        bool grantRequestedMemory = false,
        i64 memoryLimit = 1_MB)
    {
        auto& response = context->Response();
        ToProto(response.mutable_connection_id(), TGuid(1, 1));
        if (!response.has_reset()) {
            response.set_reset(false);
        }
        if (!response.has_offset()) {
            response.set_offset(0);
        }

        if (response.Attachments().empty()) {
            response.Attachments().push_back({});
        }

        const auto& request = context->Request();
        std::vector<TRange<TStreamGrant>> rows(request.jobs_size());
        const TStreamGrant grant{0, byteLimit};
        if (byteLimit > 0) {
            for (int index = 0; index < request.jobs_size(); ++index) {
                const auto jobId = NYT::FromProto<TJobId>(request.jobs(index).job_id());
                if (jobId == DestinationJobId_ || fundedJob) {
                    rows[index] = TRange<TStreamGrant>(&grant, 1);
                    if (response.granted_bytes() && jobId == fundedJob.value_or(DestinationJobId_)) {
                        for (const auto& offer : request.jobs(index).offers()) {
                            AddTransfer(context, index, offer, grantRequestedMemory ? offer.requested_memory() : memoryLimit);
                        }
                    }
                }
            }
        }

        response.Attachments().push_back(SerializeConnectionGrants(rows));
        context->Reply();
    }

    std::vector<std::string> GetMessageIds(const TControlledMessageService::TContextPtr& context)
    {
        const auto& attachments = context->Request().Attachments();
        std::vector<std::string> messageIds;
        for (const auto& message : ParseMessageBatch(attachments.empty() ? TRef() : TRef(attachments[0]), StreamSpecStorage_->GetStreamSpecs())) {
            messageIds.emplace_back(message.MessageId.Underlying());
        }
        return messageIds;
    }

    void FundBothJobs(const TControlledMessageService::TContextPtr& poll)
    {
        ASSERT_EQ(2, poll->Request().jobs_size());

        for (int index = 0; index < poll->Request().jobs_size(); ++index) {
            const auto& job = poll->Request().jobs(index);
            if (NYT::FromProto<TJobId>(job.job_id()) == LookaheadJobId_) {
                AddTransfer(poll, index, job.offers(0), 1_MB);
            }
        }

        Reply(poll, 1_MB, DestinationJobId_);
    }

    void StartOverlappingPushes(int fundedRecords = 0, bool separateJobs = false)
    {
        auto pipeline = New<TDynamicPipelineSpec>();
        auto& spec = pipeline->MessageDistributor;
        spec->CompressionCodec = NCompression::ECodec::None;
        spec->MaxParallelPushes = 2;
        spec->MaxParallelPushesPerJob = 2;
        spec->PushPartSize = TSize(1);
        spec->SendQueueMaxRowsPerBatch = TSize(fundedRecords ? 5 : 4);
        spec->SendQueueMaxBytesPerBatch = TSize(1_MB);
        State_->SetDynamicPipelineSpec(pipeline);
        Connection_->Reconfigure(spec);
        Requests_->HeldPart = NewPromise<TControlledMessageService::TPartContextPtr>();

        if (separateJobs) {
            JobDirectory_->PublishSnapshot({PredecessorJobId_, DestinationJobId_, LookaheadJobId_}, TVersion(2));
        }

        for (int index = 1; index <= 6; ++index) {
            auto jobId = separateJobs && index > 2 ? LookaheadJobId_ : DestinationJobId_;
            SendTask(Connection_, JobDirectory_->GetSnapshot(), MakeTestTask(ToString(index), index, jobId, PredecessorJobId_));
        }

        Connection_->Start();
        auto poll = GetRequest(0);
        ASSERT_TRUE(poll->Request().request_lookahead());
        poll->Response().set_granted_lookahead(true);
        poll->Response().set_granted_bytes(512_KB);
        poll->Response().set_granted_records(2);

        if (separateJobs) {
            FundBothJobs(poll);
            return;
        }

        const auto memory = fundedRecords ? fundedRecords * poll->Request().jobs(0).offers(0).head_memory() : 1_MB;
        Reply(poll, 1_MB, std::nullopt, /*grantRequestedMemory*/ false, memory);
    }

    TControlledMessageService::TPartContextPtr WaitForLookahead()
    {
        auto future = Requests_->HeldPart.ToFuture();
        WaitFor(future.AsVoid().WithTimeout(TDuration::Seconds(5)))
            .ThrowOnError();
        return std::move(future).AsUnique().GetOrCrash().ValueOrThrow();
    }

    void AcceptFirst(
        const TControlledMessageService::TContextPtr& context,
        i64 byteLimit,
        std::optional<TJobId> fundedJob = std::nullopt)
    {
        context->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
        context->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
        context->Response().set_granted_bytes(512_KB);
        context->Response().set_granted_records(2);
        Reply(context, byteLimit, fundedJob);
    }

    void RetryOne(
        const TControlledMessageService::TContextPtr& poll,
        const std::string& expectedId,
        std::optional<TJobId> fundedJob = std::nullopt)
    {
        poll->Response().set_granted_bytes(1_MB);
        poll->Response().set_granted_records(1);
        Reply(poll, 1_MB, fundedJob);
        auto retry = GetRequest(3);
        EXPECT_THAT(GetMessageIds(retry), ::testing::ElementsAre(expectedId));
        EXPECT_FALSE(retry->Request().request_lookahead());
        retry->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
        Reply(retry);
    }

    void DeclineWithDiscardedLookahead()
    {
        StartOverlappingPushes();
        auto first = GetRequest(1);
        auto part = WaitForLookahead();
        first->Response().set_layout_mismatch(true);
        first->Response().add_message_states(ToProto(EMessageDeliveryState::Declined));
        first->Response().add_message_states(ToProto(EMessageDeliveryState::Declined));
        Reply(first);
        part->Reply(TError("StagePart failed").With(TError("Discarded").With("discarded_lookahead", true)));
    }

    void CheckDisablingParallelPushes(bool enableCompression);

    void ReportProcessed(const TControlledMessageService::TContextPtr& context, const TMessageId& messageId, i64 offset)
    {
        auto& response = context->Response();
        auto* job = response.add_processed_jobs();
        ToProto(job->mutable_job_id(), DestinationJobId_);
        job->set_message_count(1);
        response.Attachments().push_back(SerializeMessageIdBatch({&messageId}));
        response.set_offset(offset);
    }
};

TEST_F(TSourceJobReplacementTest, WaitingTransferHeadDoesNotBlockAnotherJob)
{
    const auto otherJob = TJobId(TGuid(0, 4));
    JobDirectory_->PublishSnapshot({PredecessorJobId_, DestinationJobId_, otherJob}, TVersion(2));
    auto pipeline = New<TDynamicPipelineSpec>();
    auto& spec = pipeline->MessageDistributor;
    spec->CompressionCodec = NCompression::ECodec::None;
    spec->MaxParallelPushes = 2;
    spec->SendQueueMaxBytesPerBatch = TSize(10_MB);
    State_->SetDynamicPipelineSpec(pipeline);
    Connection_->Reconfigure(spec);
    auto large = MakeRoutedTask({.MessageId = TMessageId("large"), .ColumnSize = 12_MB, .Schema = GetTestSchema()}, {DefaultSystemTimestamp, 1});
    large.DestinationJobId = DestinationJobId_;
    large.Task.SourceJobId = PredecessorJobId_;
    SendTask(Connection_, JobDirectory_->GetSnapshot(), std::move(large));
    SendTask(Connection_, JobDirectory_->GetSnapshot(), MakeTestTask("small", 2, otherJob, PredecessorJobId_));
    Connection_->Start();

    auto reply = [&] (const TControlledMessageService::TContextPtr& context, TJobId allowed) {
        auto& response = context->Response();
        response.set_granted_bytes(context->Request().requested_bytes());
        response.set_granted_records(1);
        Reply(context, 32_MB, allowed, /*grantRequestedMemory*/ true);
    };

    auto first = GetRequest(0);
    reply(first, {});
    auto second = GetRequest(1);
    for (const auto& job : second->Request().jobs()) {
        EXPECT_GT(job.offers(0).requested_memory(), 0);
        EXPECT_EQ(job.offers(0).head_memory(), job.offers(0).requested_memory());
    }
    reply(second, otherJob);
    auto small = GetRequest(2);
    EXPECT_THAT(GetMessageIds(small), ::testing::ElementsAre("small"));
    small->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    reply(small, DestinationJobId_);
    auto last = GetRequest(3);
    EXPECT_THAT(GetMessageIds(last), ::testing::ElementsAre("large"));
    last->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    Reply(last);
}

TEST_F(TSourceJobReplacementTest, OneRowBatchDoesNotReserveTheWholeQueue)
{
    auto pipeline = New<TDynamicPipelineSpec>();
    auto& spec = pipeline->MessageDistributor;
    spec->CompressionCodec = NCompression::ECodec::None;
    spec->MaxParallelPushes = 2;
    spec->SendQueueMaxRowsPerBatch = TSize(1);
    spec->SendQueueMaxBytesPerBatch = TSize(10_MB);
    State_->SetDynamicPipelineSpec(pipeline);
    Connection_->Reconfigure(spec);
    for (int index = 1; index <= 100; ++index) {
        Send(ToString(index), index, PredecessorJobId_);
    }
    Connection_->Start();
    auto poll = GetRequest(0);
    const auto& offer = poll->Request().jobs(0).offers(0);
    EXPECT_GT(offer.head_memory(), 0);
    EXPECT_EQ(offer.head_memory(), offer.requested_memory());
    Reply(poll);
}

TEST_F(TSourceJobReplacementTest, DeniedHeadsShareABoundedRetryWindow)
{
    THashSet<TJobId> jobs{PredecessorJobId_, DestinationJobId_};
    for (int index = 1; index <= 5; ++index) {
        jobs.insert(TJobId(TGuid(1, index)));
    }
    JobDirectory_->PublishSnapshot(std::move(jobs), TVersion(2));
    auto pipeline = New<TDynamicPipelineSpec>();
    auto& spec = pipeline->MessageDistributor;
    spec->CompressionCodec = NCompression::ECodec::None;
    spec->MaxParallelPushes = 2;
    spec->SendQueueMaxBytesPerBatch = TSize(64_KB);
    spec->SendQueueMaxRowsPerBatch = TSize(1);
    spec->SendQueueBatchDuration = TDuration::Zero();
    State_->SetDynamicPipelineSpec(pipeline);
    Connection_->Reconfigure(spec);
    for (int index = 1; index <= 5; ++index) {
        auto task = MakeRoutedTask({.ColumnSize = 64_KB, .Schema = GetTestSchema()}, {DefaultSystemTimestamp, index});
        task.DestinationJobId = TJobId(TGuid(1, index));
        task.Task.SourceJobId = PredecessorJobId_;
        SendTask(Connection_, JobDirectory_->GetSnapshot(), std::move(task));
    }
    Send("small", 6, PredecessorJobId_);
    Connection_->Start();

    for (int index = 0;; ++index) {
        ASSERT_LE(index, 5) << "The small job was never offered transfer memory";
        auto poll = GetRequest(index);
        const auto& request = poll->Request();
        ASSERT_EQ(6, request.jobs_size());
        i64 total = 0;
        i64 largest = 0;
        bool small = false;
        for (const auto& job : request.jobs()) {
            const auto& offer = job.offers(0);
            EXPECT_GT(offer.head_memory(), 0);
            EXPECT_GT(offer.inflated_byte_sizes_size(), 0);
            largest = std::max(largest, offer.head_memory());
            total += offer.requested_memory();
            if (offer.head_id() == 6) {
                small = offer.requested_memory() > 0;
            }
        }
        const auto window = 2 * InflatedByteSize(request.requested_bytes());
        EXPECT_LE(total, (index ? 2 : 1) * (window + largest));
        if (small) {
            EXPECT_GT(index, 0);
            poll->Response().set_granted_bytes(request.requested_bytes());
            poll->Response().set_granted_records(1);
            Reply(poll, 1_MB, DestinationJobId_, /*grantRequestedMemory*/ true);
            auto data = GetRequest(index + 1);
            EXPECT_THAT(GetMessageIds(data), ::testing::ElementsAre("small"));
            data->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
            Reply(data);
            return;
        }
        Reply(poll, 1_MB, TJobId{});
    }
}

TEST_F(TSourceJobReplacementTest, EarlierQueueCanFillBothGroupsBeforeALaterQueue)
{
    const auto otherJob = TJobId(TGuid(0, 4));
    JobDirectory_->PublishSnapshot({PredecessorJobId_, DestinationJobId_, otherJob}, TVersion(2));
    auto pipeline = New<TDynamicPipelineSpec>();
    auto& spec = pipeline->MessageDistributor;
    spec->CompressionCodec = NCompression::ECodec::None;
    spec->MaxParallelPushes = 2;
    spec->MaxParallelPushesPerJob = 2;
    spec->PushPartSize = TSize(1);
    spec->SendQueueMaxRowsPerBatch = TSize(4);
    spec->SendQueueMaxBytesPerBatch = TSize(260_KB);
    State_->SetDynamicPipelineSpec(pipeline);
    Connection_->Reconfigure(spec);
    for (int index = 1; index <= 16; ++index) {
        auto task = MakeRoutedTask(
            {.MessageId = TMessageId(ToString(index)), .ColumnSize = 64_KB, .Schema = GetTestSchema()},
            {DefaultSystemTimestamp, index});
        task.DestinationJobId = index <= 8 ? DestinationJobId_ : otherJob;
        task.Task.SourceJobId = PredecessorJobId_;
        SendTask(Connection_, JobDirectory_->GetSnapshot(), std::move(task));
    }
    Connection_->Start();
    auto poll = GetRequest(0);
    ASSERT_TRUE(poll->Request().request_lookahead());
    for (int index = 0; index < poll->Request().jobs_size(); ++index) {
        const auto& offer = poll->Request().jobs(index).offers(0);
        if (offer.head_id() == 1) {
            EXPECT_GE(offer.requested_memory(), 4 * offer.head_memory());
        } else {
            AddTransfer(poll, index, offer, offer.requested_memory());
        }
    }
    poll->Response().set_granted_lookahead(true);
    poll->Response().set_granted_bytes(130_KB);
    poll->Response().set_granted_records(2);
    Reply(poll, 1_MB, DestinationJobId_, /*grantRequestedMemory*/ true);

    auto first = GetRequest(1);
    ASSERT_TRUE(first->Request().use_lookahead());
    AcceptFirst(first, 1_MB, DestinationJobId_);
    auto second = GetRequest(2);
    EXPECT_EQ(2, second->Request().part_count());
    second->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    second->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    Reply(second);
}

TEST_F(TSourceJobReplacementTest, CountsAcceptedMultipartPushOncePerRequestAndStream)
{
    StartOverlappingPushes();
    auto first = GetRequest(1);
    ASSERT_EQ(2, first->Request().part_count());
    WaitForLookahead()->Reply();
    AcceptFirst(first, 0);
    auto poll = GetRequest(2);

    Registry_->Collect();
    const auto dump = Registry_->DumpSensors();
    EXPECT_EQ(1, ReadPushSensor(dump, "yt/test/multipart_push_count").counter());
    EXPECT_EQ(1, ReadPushSensor(dump, "yt/test/multipart_push_count", "stream_id", DefaultStreamId.Underlying()).counter());
    Reply(poll);
}

TEST_F(TSourceJobReplacementTest, DoesNotStageAPartiallyFundedNextGroup)
{
    StartOverlappingPushes(/*fundedRecords*/ 3);
    auto first = GetRequest(1);
    EXPECT_FALSE(first->Request().use_lookahead());
    EXPECT_EQ(3, first->Request().jobs(0).offers(0).head_id());
    EXPECT_EQ(0, first->Request().jobs(0).offers(0).carried_memory());
    AcceptFirst(first, 0);
}

TEST_F(TSourceJobReplacementTest, StagesNextGroupWhileWaitingForAdmission)
{
    StartOverlappingPushes(/*fundedRecords*/ 4);
    auto first = GetRequest(1);
    ASSERT_TRUE(first->Request().use_lookahead());
    const auto& offer = first->Request().jobs(0).offers(0);
    EXPECT_EQ(5, offer.head_id());
    EXPECT_EQ(2 * offer.head_memory(), offer.carried_memory());
    EXPECT_EQ(4 * offer.head_memory(), offer.requested_memory());
    auto part = WaitForLookahead();
    EXPECT_FALSE(Requests_->Admissions[2].IsSet());
    part->Reply();
    AcceptFirst(first, 512_KB);
    auto second = GetRequest(2);
    EXPECT_EQ(second->Request().attempt(), 3);
    EXPECT_EQ(second->Request().part_count(), 2);
    second->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    second->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    Reply(second);
}

TEST_F(TSourceJobReplacementTest, RevokedInputCreditDropsPreStagedRecords)
{
    StartOverlappingPushes();
    auto first = GetRequest(1);
    WaitForLookahead()->Reply();
    AcceptFirst(first, 0);
    auto poll = GetRequest(2);
    EXPECT_EQ(poll->Request().attempt(), 3);
    EXPECT_FALSE(poll->Request().has_part_count());
    EXPECT_EQ(poll->Request().jobs(0).message_count(), 0);
    EXPECT_TRUE(poll->Request().Attachments().empty());
    Reply(poll);
}

void TSourceJobReplacementTest::CheckDisablingParallelPushes(bool enableCompression)
{
    StartOverlappingPushes();
    auto first = GetRequest(1);
    auto part = WaitForLookahead();
    auto pipeline = NYTree::CloneYsonStruct(State_->DynamicPipelineSpec.Acquire());
    if (enableCompression) {
        pipeline->MessageDistributor->CompressionCodec = NCompression::ECodec::Lz4;
    } else {
        pipeline->MessageDistributor->MaxParallelPushes = 1;
    }

    State_->SetDynamicPipelineSpec(pipeline);
    Connection_->Reconfigure(pipeline->MessageDistributor);
    part->Reply();
    AcceptFirst(first, 1_MB);

    auto poll = GetRequest(2);
    EXPECT_EQ(3, poll->Request().attempt());
    EXPECT_FALSE(poll->Request().has_part_count());
    EXPECT_FALSE(poll->Request().has_requested_bytes());
    EXPECT_EQ(0, poll->Request().jobs(0).message_count());
    EXPECT_TRUE(poll->Request().Attachments().empty());
    Reply(poll, 1_MB);

    auto retry = GetRequest(3);
    EXPECT_FALSE(retry->Request().has_part_count());
    EXPECT_FALSE(retry->Request().has_requested_bytes());
    EXPECT_THAT(GetMessageIds(retry), ::testing::ElementsAre("3", "4", "5", "6"));
    for (int index = 0; index < 4; ++index) {
        retry->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    }
    Reply(retry);
}

TEST_F(TSourceJobReplacementTest, DisablingParallelPushesDiscardsLookaheadAndRetriesInOrder)
{
    CheckDisablingParallelPushes(/*enableCompression*/ false);
}

TEST_F(TSourceJobReplacementTest, EnablingLz4DiscardsLookaheadAndRetriesInOrder)
{
    CheckDisablingParallelPushes(/*enableCompression*/ true);
}

TEST_F(TSourceJobReplacementTest, StoppingDestinationWhileStagingReturnsAllTasksInOrder)
{
    StartOverlappingPushes();
    auto first = GetRequest(1);
    auto part = WaitForLookahead();
    auto returned = WaitFor(Connection_->StopJob(DestinationJobId_).AsUnique())
        .ValueOrThrow();
    ASSERT_EQ(6u, returned.size());
    for (int index = 0; index < std::ssize(returned); ++index) {
        EXPECT_EQ(index + 1, returned[index].Id);
        EXPECT_EQ(TMessageId(ToString(index + 1)), returned[index].Message->MessageId);
    }

    part->Reply();
    AcceptFirst(first, 1_MB);
    auto poll = GetRequest(2);
    EXPECT_EQ(3, poll->Request().attempt());
    EXPECT_FALSE(poll->Request().has_part_count());
    EXPECT_EQ(0, poll->Request().jobs_size());
    EXPECT_TRUE(poll->Request().Attachments().empty());
    Reply(poll);
}

TEST_F(TSourceJobReplacementTest, AdmissionFailureAfterDestinationStoppedDoesNotReportError)
{
    StartOverlappingPushes();
    auto first = GetRequest(1);
    auto part = WaitForLookahead();
    WaitFor(Connection_->StopJob(DestinationJobId_).AsUnique())
        .ThrowOnError();
    first->Reply(TError("Admission failed"));
    part->Reply();

    auto poll = GetRequest(2);
    EXPECT_EQ(0, poll->Request().jobs_size());
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    Reply(poll);
}

TEST_F(TSourceJobReplacementTest, StoppingFailedDestinationClearsErrorWithAnotherJobQueued)
{
    StartOverlappingPushes();
    auto first = GetRequest(1);
    const auto otherJob = TJobId(TGuid(0, 4));
    JobDirectory_->PublishSnapshot({PredecessorJobId_, DestinationJobId_, otherJob}, TVersion(2));
    SendTask(Connection_, JobDirectory_->GetSnapshot(), MakeTestTask("other", 7, otherJob, PredecessorJobId_));
    WaitForLookahead()->Reply(TError("Lost receipt"));
    AcceptFirst(first, 1_MB);

    auto poll = GetRequest(2);
    ASSERT_EQ(2, poll->Request().jobs_size());
    ExpectTransferError("Lost receipt");
    WaitFor(Connection_->StopJob(DestinationJobId_).AsUnique())
        .ThrowOnError();
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    Reply(poll);
}

TEST_F(TSourceJobReplacementTest, DroppingLastStaleTaskClearsTransferError)
{
    StartOverlappingPushes();
    auto first = GetRequest(1);
    WaitForLookahead()->Reply(TError("Lost receipt"));
    AcceptFirst(first, 1_MB);

    auto poll = GetRequest(2);
    ExpectTransferError("Lost receipt");
    JobDirectory_->PublishSnapshot({DestinationJobId_}, TVersion(2));
    poll->Response().set_granted_bytes(1_MB);
    poll->Response().set_granted_records(4);
    Reply(poll, 1_MB);

    auto retry = GetRequest(3);
    EXPECT_EQ(0, retry->Request().jobs(0).message_count());
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    Reply(retry);
}

TEST_F(TSourceJobReplacementTest, ReplacementWhileStagingDiscardsSupersededTasks)
{
    StartOverlappingPushes();
    auto first = GetRequest(1);
    auto part = WaitForLookahead();
    JobDirectory_->PublishSnapshot({SuccessorJobId_, DestinationJobId_}, TVersion(2));
    Send("4", 7, SuccessorJobId_);
    Send("3", 8, SuccessorJobId_);
    Send("5", 9, SuccessorJobId_);
    Send("6", 10, SuccessorJobId_);
    part->Reply();
    AcceptFirst(first, 1_MB);

    auto poll = GetRequest(2);
    EXPECT_FALSE(poll->Request().has_part_count());
    EXPECT_EQ(poll->Request().jobs(0).message_count(), 0);
    RetryOne(poll, "4");
}

TEST_F(TSourceJobReplacementTest, EarlierAlignmentTimestampPreemptsStagedTasksWithinOneLayout)
{
    JobDirectory_->PublishSnapshot({PredecessorJobId_, SuccessorJobId_, DestinationJobId_}, TVersion(2));
    StartOverlappingPushes();
    auto first = GetRequest(1);
    auto part = WaitForLookahead();
    // The other source arrives later and has a larger task ID. Only alignment gives it priority.
    auto earlier = MakeRoutedTask(
        {.MessageId = TMessageId("earlier"), .Schema = GetTestSchema()},
        {TSystemTimestamp(DefaultSystemTimestamp.Underlying() - 1), 7});
    earlier.DestinationJobId = DestinationJobId_;
    earlier.Task.SourceJobId = SuccessorJobId_;
    SendTask(Connection_, JobDirectory_->GetSnapshot(), std::move(earlier));
    part->Reply();
    AcceptFirst(first, 1_MB);

    auto poll = GetRequest(2);
    EXPECT_FALSE(poll->Request().has_part_count());
    EXPECT_EQ(poll->Request().jobs(0).message_count(), 0);
    RetryOne(poll, "earlier");
}

TEST_F(TSourceJobReplacementTest, EarlierUnfundedJobPreemptsStagedTasks)
{
    const auto otherJob = TJobId(TGuid(0, 4));
    JobDirectory_->PublishSnapshot({PredecessorJobId_, DestinationJobId_, otherJob}, TVersion(2));
    auto earlier = MakeRoutedTask(
        {.MessageId = TMessageId("earlier"), .Schema = GetTestSchema()},
        {TSystemTimestamp(DefaultSystemTimestamp.Underlying() - 1), 7});
    earlier.DestinationJobId = otherJob;
    earlier.Task.SourceJobId = PredecessorJobId_;
    SendTask(Connection_, JobDirectory_->GetSnapshot(), std::move(earlier));
    StartOverlappingPushes();
    auto first = GetRequest(1);
    ASSERT_EQ(2, first->Request().jobs_size());
    WaitForLookahead()->Reply();

    // Both jobs gain priority credit, only the staged job gets transfer space.
    AcceptFirst(first, 1_MB, DestinationJobId_);
    auto poll = GetRequest(2);
    EXPECT_FALSE(poll->Request().has_part_count());
    for (const auto& job : poll->Request().jobs()) {
        EXPECT_EQ(0, job.message_count());
    }
    RetryOne(poll, "earlier", otherJob);
}

TEST_F(TSourceJobReplacementTest, LostLookaheadReceiptDoesNotUndoAcceptedGroup)
{
    StartOverlappingPushes();
    auto first = GetRequest(1);
    auto part = WaitForLookahead();
    auto attachment = part->Request().Attachments().at(0);
    part->Reply(TError("Lost receipt"));
    part.Reset();
    AcceptFirst(first, 1_MB);
    auto poll = GetRequest(2);
    EXPECT_GT(poll->Request().attempt(), 3);
    EXPECT_EQ(poll->Request().jobs(0).message_count(), 0);
    ExpectTransferError("Lost receipt");
    auto checkWindows = [&] (i64 bytes) {
        Registry_->Collect();
        const auto dump = Registry_->DumpSensors();
        EXPECT_EQ(bytes, ReadPushSensor(dump, "yt/test/push_bytes_in_flight").gauge());
        EXPECT_EQ(bytes, ReadPushSensor(dump, "yt/test/connection_push_bytes_in_flight", "destination_worker", "destination-worker").gauge());
    };
    checkWindows(State_->PushBytes.Capacity->GetUsed());
    EXPECT_GE(State_->PushBytes.Capacity->GetUsed(), std::ssize(attachment));
    EXPECT_EQ(1, State_->PushSlots->GetUsed());

    attachment = {};
    const auto deadline = TInstant::Now() + TDuration::Seconds(5);
    while ((!State_->PushBytes.Capacity->IsFree() || !State_->PushSlots->IsFree()) && TInstant::Now() < deadline) {
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(5));
    }
    EXPECT_TRUE(State_->PushBytes.Capacity->IsFree());
    EXPECT_TRUE(State_->PushSlots->IsFree());
    checkWindows(0);
    RetryOne(poll, "3");
    auto recovered = GetRequest(4);
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    Reply(recovered);
}

TEST_F(TSourceJobReplacementTest, AdmissionFailureTakesPrecedenceOverFailedLookaheadUntilStop)
{
    StartOverlappingPushes();
    auto first = GetRequest(1);
    WaitForLookahead()->Reply(TError("Lost receipt"));
    first->Reply(TError("Admission failed"));

    auto poll = GetRequest(2);
    ExpectTransferError("Admission failed");
    Connection_->Stop(/*checkJobsStopped*/ false);
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    Reply(poll);
}

TEST_F(TSourceJobReplacementTest, LookaheadFailureSurvivesDestinationStopBeforeAdmissionFailure)
{
    StartOverlappingPushes(/*fundedRecords*/ 0, /*separateJobs*/ true);
    auto first = GetRequest(1);
    auto part = WaitForLookahead();
    WaitFor(Connection_->StopJob(DestinationJobId_).AsUnique())
        .ThrowOnError();
    first->Reply(TError("Admission failed"));
    part->Reply(TError("Lost receipt"));

    auto poll = GetRequest(2);
    ASSERT_EQ(1, poll->Request().jobs_size());
    EXPECT_EQ(LookaheadJobId_, NYT::FromProto<TJobId>(poll->Request().jobs(0).job_id()));
    ExpectTransferError("Lost receipt");
    Reply(poll);
    auto next = GetRequest(3);
    ExpectTransferError("Lost receipt");
    Reply(next);
}

TEST_F(TSourceJobReplacementTest, StoppingFailedDestinationRevealsLookaheadFailure)
{
    StartOverlappingPushes(/*fundedRecords*/ 0, /*separateJobs*/ true);
    auto first = GetRequest(1);
    WaitForLookahead()->Reply(TError("Lost receipt"));
    first->Reply(TError("Admission failed"));

    auto poll = GetRequest(2);
    ExpectTransferError("Admission failed");
    WaitFor(Connection_->StopJob(DestinationJobId_).AsUnique())
        .ThrowOnError();
    ExpectTransferError("Lost receipt");
    Reply(poll);
    auto next = GetRequest(3);
    ExpectTransferError("Lost receipt");
    WaitFor(Connection_->StopJob(LookaheadJobId_).AsUnique())
        .ThrowOnError();
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    Reply(next);
}

TEST_F(TSourceJobReplacementTest, StoppingFailedDestinationDoesNotReportDiscardedLookahead)
{
    StartOverlappingPushes(/*fundedRecords*/ 0, /*separateJobs*/ true);
    auto first = GetRequest(1);
    WaitForLookahead()->Reply(TError("Discarded").With("discarded_lookahead", true));
    first->Reply(TError("Admission failed"));

    auto poll = GetRequest(2);
    ExpectTransferError("Admission failed");
    WaitFor(Connection_->StopJob(DestinationJobId_).AsUnique())
        .ThrowOnError();
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    Reply(poll);
}

TEST_F(TSourceJobReplacementTest, SuccessfulRetryClearsOnlyItsOwnDestinationFailure)
{
    StartOverlappingPushes(/*fundedRecords*/ 0, /*separateJobs*/ true);
    auto first = GetRequest(1);
    WaitForLookahead()->Reply(TError("Lost receipt"));
    first->Reply(TError("Admission failed"));

    auto poll = GetRequest(2);
    ExpectTransferError("Admission failed");
    RetryOne(poll, "1", DestinationJobId_);
    auto next = GetRequest(4);
    ExpectTransferError("Lost receipt");
    next->Response().set_granted_bytes(1_MB);
    next->Response().set_granted_records(2);
    FundBothJobs(next);

    auto mixed = GetRequest(5);
    ASSERT_EQ(2, mixed->Request().jobs_size());

    for (const auto& job : mixed->Request().jobs()) {
        ASSERT_EQ(1, job.message_count());
        const auto state = NYT::FromProto<TJobId>(job.job_id()) == LookaheadJobId_
            ? EMessageDeliveryState::Accepted
            : EMessageDeliveryState::CongestionDeclined;
        mixed->Response().add_message_states(ToProto(state));
    }

    Reply(mixed);
    auto recovered = GetRequest(6);
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    Reply(recovered);
}

TEST_F(TSourceJobReplacementTest, ExpiredMultipartAdmissionShrinksRetryUntilDataSucceeds)
{
    auto pipeline = New<TDynamicPipelineSpec>();
    auto& spec = pipeline->MessageDistributor;
    spec->CompressionCodec = NCompression::ECodec::None;
    spec->MaxParallelPushes = 2;
    spec->MaxParallelPushesPerJob = 1;
    spec->PushPartSize = TSize(1);
    spec->SendQueueBatchDuration = TDuration::Zero();
    State_->SetDynamicPipelineSpec(pipeline);
    Connection_->Reconfigure(spec);

    auto grant = [&] (const TControlledMessageService::TContextPtr& context) {
        context->Response().set_granted_bytes(1_MB);
        context->Response().set_granted_records(3);
        Reply(context, 1_MB);
    };
    Send("first", 1, PredecessorJobId_);
    Send("second", 2, PredecessorJobId_);
    Send("third", 3, PredecessorJobId_);
    Connection_->Start();
    grant(GetRequest(0));

    auto expired = GetRequest(1);
    ASSERT_EQ(expired->Request().part_count(), 3);
    // Allow for jitter and timer granularity.
    constexpr auto MinRetryDelay = TDuration::MilliSeconds(80);
    const auto firstFailure = TInstant::Now();
    expired->Reply(TError("Grant expired before admission"));

    auto poll = GetRequest(2);
    EXPECT_GE(TInstant::Now() - firstFailure, MinRetryDelay);
    EXPECT_EQ(poll->Request().jobs(0).message_count(), 0);
    grant(poll);
    auto single = GetRequest(3);
    ExpectTransferError("Grant expired before admission");
    EXPECT_THAT(GetMessageIds(single), ::testing::ElementsAre("first"));
    const auto secondFailure = TInstant::Now();
    single->Reply(TError("Single record push failed"));

    auto secondPoll = GetRequest(4);
    EXPECT_GE(TInstant::Now() - secondFailure, MinRetryDelay * 2);
    EXPECT_EQ(secondPoll->Request().jobs(0).message_count(), 0);
    grant(secondPoll);
    auto retry = GetRequest(5);
    ExpectTransferError("Single record push failed");
    EXPECT_THAT(GetMessageIds(retry), ::testing::ElementsAre("first"));
    retry->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    grant(retry);

    auto next = GetRequest(6);
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    EXPECT_EQ(next->Request().part_count(), 2);
    next->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    next->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    Reply(next);
}

// The successor's copy of an accepted predecessor task takes the successor's key, so a reset
// returns the tasks in replay order.
TEST_F(TSourceJobReplacementTest, PreservesReplayOrderWhenReturningMixedDeliveryStates)
{
    auto size = Send("first", 1, PredecessorJobId_) + Send("second", 2, PredecessorJobId_);
    Connection_->Start();
    Reply(GetRequest(0), size);

    // After a lost reply, a processed message can be congestion-declined while a buffered one is
    // accepted as a duplicate.
    auto retry = GetRequest(1);
    ASSERT_THAT(GetMessageIds(retry), ::testing::ElementsAre("first", "second"));
    retry->Response().add_message_states(ToProto(EMessageDeliveryState::CongestionDeclined));
    retry->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    ReportProcessed(retry, TMessageId("first"), /*offset*/ 1);
    Reply(retry);

    auto poll = GetRequest(2);
    JobDirectory_->PublishSnapshot({SuccessorJobId_, DestinationJobId_}, TVersion(2));
    Send("first", 3, SuccessorJobId_);
    Send("second", 4, SuccessorJobId_);

    auto returned = WaitFor(Connection_->StopJob(DestinationJobId_).AsUnique())
        .ValueOrThrow();
    ASSERT_EQ(returned.size(), 2u);
    EXPECT_EQ(returned[0].Message->MessageId, TMessageId("first"));
    EXPECT_EQ(returned[1].Message->MessageId, TMessageId("second"));
    EXPECT_EQ(returned[1].SourceJobId, SuccessorJobId_);
    poll->Response().set_offset(1);
    Reply(poll);
}

TEST_F(TSourceJobReplacementTest, ResetRetriesAcceptedAndDeclinedAtReplacementPositions)
{
    auto size = Send("first", 1, PredecessorJobId_) + Send("second", 2, PredecessorJobId_);
    Connection_->Start();
    Reply(GetRequest(0), size);
    auto push = GetRequest(1);
    push->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    push->Response().add_message_states(ToProto(EMessageDeliveryState::CongestionDeclined));
    Reply(push);

    auto reset = GetRequest(2);
    JobDirectory_->PublishSnapshot({SuccessorJobId_, DestinationJobId_}, TVersion(2));
    Send("second", 3, SuccessorJobId_);
    Send("first", 4, SuccessorJobId_);
    WaitFor(BIND([] {
    }).AsyncVia(SerializedInvoker_)
            .Run())
        .ThrowOnError();
    reset->Response().set_reset(true);
    Reply(reset, size);

    auto retry = GetRequest(3);
    EXPECT_THAT(GetMessageIds(retry), ::testing::ElementsAre("second", "first"));
    retry->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    retry->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    Reply(retry);
}

// A reply to a predecessor task that the successor replaced during the request completes the successor's copy.
TEST_F(TSourceJobReplacementTest, InFlightReplyCompletesRekeyedTask)
{
    auto predecessorCompleted = NewPromise<void>();
    auto successorCompleted = NewPromise<void>();
    auto size = Send("message", 1, PredecessorJobId_, TOnDistributedCallback::FromCallback([predecessorCompleted] {
        predecessorCompleted.Set();
    }));
    Connection_->Start();
    Reply(GetRequest(0), size);

    auto inFlight = GetRequest(1);
    EXPECT_THAT(GetMessageIds(inFlight), ::testing::ElementsAre("message"));
    JobDirectory_->PublishSnapshot({SuccessorJobId_, DestinationJobId_}, TVersion(2));
    Send("message", 2, SuccessorJobId_, TOnDistributedCallback::FromCallback([successorCompleted] {
        successorCompleted.Set();
    }));
    WaitFor(BIND([] {
    }).AsyncVia(SerializedInvoker_)
            .Run())
        .ThrowOnError();

    inFlight->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    ReportProcessed(inFlight, TMessageId("message"), /*offset*/ 1);
    Reply(inFlight);
    WaitFor(successorCompleted.ToFuture().WithTimeout(TDuration::Seconds(10)))
        .ThrowOnError();
    EXPECT_FALSE(predecessorCompleted.IsSet());
}

TEST_F(TSourceJobReplacementTest, DiscardedLookaheadDuringFreshLayoutMismatchDoesNotReportError)
{
    DeclineWithDiscardedLookahead();
    auto poll = GetRequest(2);
    EXPECT_FALSE(poll->Request().has_part_count());
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    RetryOne(poll, "1");
}

TEST_F(TSourceJobReplacementTest, DiscardedLookaheadDoesNotHideAnotherPartFailure)
{
    Requests_->SecondLookaheadPartError = TError(NYT::EErrorCode::Canceled, "Channel canceled");
    DeclineWithDiscardedLookahead();
    auto poll = GetRequest(2);
    ExpectTransferError("Channel canceled");
    Reply(poll);
}

TEST_F(TSourceJobReplacementTest, FreshLayoutMismatchDoesNotReportError)
{
    auto size = Send("message", 1, PredecessorJobId_);
    Connection_->Start();
    Reply(GetRequest(0), size);

    auto declined = GetRequest(1);
    declined->Response().add_message_states(ToProto(EMessageDeliveryState::Declined));
    declined->Response().set_layout_mismatch(true);
    Reply(declined, size);

    auto retry = GetRequest(2);
    EXPECT_THAT(GetMessageIds(retry), ::testing::ElementsAre("message"));
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    retry->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    Reply(retry);
}

TEST_F(TSourceJobReplacementTest, WorkerReportsOldestOutstandingLayoutUntilReceiverCatchesUp)
{
    JobDirectory_->PublishSnapshot({PredecessorJobId_, SuccessorJobId_, DestinationJobId_}, TVersion(2), TInstant::Zero());
    auto size = Send("a", 2, PredecessorJobId_);
    Connection_->Start();
    Reply(GetRequest(0), size);

    auto declined = GetRequest(1);
    ASSERT_THAT(GetMessageIds(declined), ::testing::ElementsAre("a"));
    // The next byte grant covers only the earlier task from a source already known to the receiver.
    JobDirectory_->PublishSnapshot({PredecessorJobId_, SuccessorJobId_, DestinationJobId_}, TVersion(3));
    auto otherSize = Send("b", 1, SuccessorJobId_);
    declined->Response().add_message_states(ToProto(EMessageDeliveryState::Declined));
    declined->Response().set_layout_mismatch(true);
    declined->Response().set_receiver_layout_version(1);
    Reply(declined, otherSize);

    auto compatible = GetRequest(2);
    ASSERT_THAT(GetMessageIds(compatible), ::testing::ElementsAre("b"));
    auto errors = WorkerStatusProfiler_->GetStatus().Errors;
    ASSERT_EQ(errors.size(), 1u);
    EXPECT_EQ(errors.begin()->first, "/message_distributor/layout_mismatch/destination-worker");
    EXPECT_EQ(errors.begin()->second.Attributes().Get<i64>("source_layout_version"), 2);
    EXPECT_EQ(errors.begin()->second.Attributes().Get<i64>("receiver_layout_version"), 1);
    compatible->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    compatible->Response().set_receiver_layout_version(1);
    Reply(compatible, size);

    auto retry = GetRequest(3);
    EXPECT_THAT(GetMessageIds(retry), ::testing::ElementsAre("a"));
    EXPECT_EQ(WorkerStatusProfiler_->GetStatus().Errors.size(), 1u);
    retry->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    retry->Response().set_receiver_layout_version(2);
    Reply(retry);

    auto poll = GetRequest(4);
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    Reply(poll);
}

TEST_F(TSourceJobReplacementTest, LayoutLagSurvivesDestinationMoveAndSuccessfulRetry)
{
    const auto otherJobId = TJobId(TGuid(0, 4));
    JobDirectory_->PublishSnapshot({PredecessorJobId_, DestinationJobId_, otherJobId}, TVersion(3), TInstant::Zero());
    auto size = Send("a", 1, PredecessorJobId_);
    SendTask(Connection_, JobDirectory_->GetSnapshot(), MakeTestTask("b", 2, otherJobId, PredecessorJobId_));
    Connection_->Start();
    auto offer = GetRequest(0);
    EXPECT_FALSE(offer->Request().has_source_layout_version());
    Reply(offer, size);

    auto declined = GetRequest(1);
    ASSERT_THAT(GetMessageIds(declined), ::testing::ElementsAre("a"));
    EXPECT_EQ(WorkerStatusProfiler_->GetStatus().Errors.size(), 1u);
    declined->Response().add_message_states(ToProto(EMessageDeliveryState::Declined));
    declined->Response().set_layout_mismatch(true);
    declined->Response().set_receiver_layout_version(1);
    Reply(declined, size);

    auto retry = GetRequest(2);
    ASSERT_THAT(GetMessageIds(retry), ::testing::ElementsAre("a"));
    auto returned = WaitFor(Connection_->StopJob(otherJobId).AsUnique())
        .ValueOrThrow();
    ASSERT_EQ(returned.size(), 1u);
    EXPECT_EQ(WorkerStatusProfiler_->GetStatus().Errors.size(), 1u);

    // Version 2 already knows the source, but the receiver is still behind version 3.
    retry->Response().add_message_states(ToProto(EMessageDeliveryState::Accepted));
    retry->Response().set_receiver_layout_version(2);
    Reply(retry);

    auto poll = GetRequest(3);
    EXPECT_FALSE(poll->Request().has_source_layout_version());
    auto errors = WorkerStatusProfiler_->GetStatus().Errors;
    ASSERT_EQ(errors.size(), 1u);
    EXPECT_EQ(errors.begin()->second.Attributes().Get<i64>("source_layout_version"), 3);
    EXPECT_EQ(errors.begin()->second.Attributes().Get<i64>("receiver_layout_version"), 2);
    poll->Response().set_receiver_layout_version(3);
    Reply(poll);

    auto recovered = GetRequest(4);
    EXPECT_TRUE(WorkerStatusProfiler_->GetStatus().Errors.empty());
    Reply(recovered);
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
        state->SetDynamicPipelineSpec(dynamicPipelineSpec);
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
