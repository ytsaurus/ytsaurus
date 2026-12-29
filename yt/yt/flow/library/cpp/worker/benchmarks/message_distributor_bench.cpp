#include <benchmark/benchmark.h>

#include <yt/yt/flow/library/cpp/worker/input_buffer.h>
#include <yt/yt/flow/library/cpp/worker/input_manager.h>
#include <yt/yt/flow/library/cpp/worker/message_distributor_detail.h>
#include <yt/yt/flow/library/cpp/worker/message_service.h>

#include <yt/yt/flow/library/cpp/common/column_evaluator_cache.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/payload_converter.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage_state.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/rpc/bus/channel.h>
#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/rpc/channel_detail.h>
#include <yt/yt/core/rpc/null_channel.h>
#include <yt/yt/core/rpc/server.h>

#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/testing/common/network.h>

#include <util/system/datetime.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <numeric>

namespace NYT::NFlow::NWorker {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

class TMessageDistributorBenchmarkPeer
{
public:
    struct TPassTime
    {
        TDuration Wall;
        //! CPU time of the routing thread, which is what limits the distributor throughput.
        TDuration RoutingThreadCpu;
    };

    //! Runs one routing pass over everything enqueued so far.
    static TPassTime RunRoutingPass(const TMessageDistributorPtr& distributor)
    {
        return WaitFor(BIND([distributor] {
            auto getThreadCpuTime = [] {
                return TDuration::MicroSeconds(ThreadCPUTime());
            };
            NProfiling::TWallTimer timer;
            auto startCpuTime = getThreadCpuTime();
            distributor->DoProcessUnknownTasks();
            auto result = TPassTime{
                .Wall = timer.GetElapsedTime(),
                .RoutingThreadCpu = getThreadCpuTime() - startCpuTime,
            };

            YT_VERIFY(distributor->UnknownTaskCount_ == 0);

            return result;
        })
                .AsyncVia(distributor->SerializedInvoker_)
                .Run())
            .ValueOrThrow();
    }

    //! Waits until the reconfiguration is applied and the pool threads are started, as in a long-running worker.
    static void WarmUp(const TMessageDistributorPtr& distributor, int threadCount)
    {
        for (const auto& invoker : {distributor->SerializedInvoker_, distributor->ThreadPool_->GetInvoker()}) {
            WaitFor(BIND(&NoOp).AsyncVia(invoker).Run())
                .ThrowOnError();
        }

        YT_VERIFY(distributor->ThreadPool_->GetThreadCount() == threadCount);
    }

    //! Returns the number of tasks the connections of |distributor| have received.
    static i64 CountHandedOffTasks(const TMessageDistributorPtr& distributor)
    {
        i64 count = 0;
        for (const auto& [address, worker] : distributor->DestinationWorkerStates_) {
            const auto& connection = worker->Connection;
            count += WaitFor(BIND([connection] {
                i64 connectionCount = 0;
                {
                    auto guard = Guard(connection->SentTasksLock_);
                    for (const auto& batch : connection->SentTasks_) {
                        connectionCount += std::ssize(batch.Tasks);
                    }
                }

                for (const auto& [jobId, jobState] : connection->JobStates_) {
                    connectionCount += std::ssize(jobState.MessageIdToTaskInfo);
                }

                return connectionCount;
            })
                    .AsyncVia(connection->SerializedInvoker_)
                    .Run())
                .ValueOrThrow();
        }

        return count;
    }

    //! Destroys |distributor| and waits until its connections are gone, so that teardown does not overlap the next pass.
    static void Destroy(TMessageDistributorPtr distributor)
    {
        std::vector<TWeakPtr<TWorkerConnection>> connections;
        for (const auto& [address, worker] : distributor->DestinationWorkerStates_) {
            connections.push_back(MakeWeak(worker->Connection));
        }

        distributor.Reset();

        for (const auto& connection : connections) {
            while (!connection.IsExpired()) {
                Sleep(TDuration::MilliSeconds(1));
            }
        }
    }

private:
    static void NoOp()
    { }
};

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

// Shaped after a production pipeline: most computations group by a farm_hash computed column.
constexpr int ComputationCount = 16;
constexpr int PartitionCount = 32;
constexpr int WorkerCount = 16;
constexpr int MaxMessageCount = 64 * 1024;
// Messages per DistributeOutputMessages call, as a source job commits them.
constexpr int ChainSize = 1000;

const TStreamId StreamId("stream");
const TJobId SourceJobId(TGuid(1, 1));

TTableSchemaPtr MakeSchema(TStringBuf yson)
{
    return ConvertTo<TTableSchemaPtr>(TYsonString(yson));
}

class TStaticJobDirectory
    : public IJobDirectory
{
public:
    explicit TStaticJobDirectory(TJobDirectorySnapshotPtr snapshot)
        : Snapshot_(std::move(snapshot))
    { }

    void Reconfigure(const TFlowLayoutPtr& /*flowLayout*/, const TPipelineSpecPtr& /*pipelineSpec*/) override
    { }

    TJobDirectorySnapshotPtr GetSnapshot() const override
    {
        return Snapshot_;
    }

    i64 GetPartitionCount(const TComputationId& /*computationId*/) const override
    {
        YT_UNIMPLEMENTED();
    }

    std::optional<TMessageRoute> FindRouteByKey(const TComputationId& /*computationId*/, const TKey& /*key*/) const override
    {
        YT_UNIMPLEMENTED();
    }

    DEFINE_SIGNAL_OVERRIDE(TSnapshotPublishedSignature, SnapshotPublished);

private:
    const TJobDirectorySnapshotPtr Snapshot_;
};

struct TFixture
{
    IJobDirectoryPtr JobDirectory;
    TStreamSpecStoragePtr StreamSpecStorage;
    TPipelineSpecPtr PipelineSpec = New<TPipelineSpec>();
    std::vector<std::pair<TComputationId, TOutputMessageConstPtr>> Messages;

    TFixture()
    {
        auto payloadSchema = MakeSchema(R"([{name=user_id; type=string}; {name=value; type=int64}])");
        auto groupBySchema = MakeSchema(R"yson([
            {name=hash; type=uint64; expression="farm_hash(user_id)"; sort_order=ascending};
            {name=user_id; type=string; sort_order=ascending};
        ])yson");

        THashMap<TComputationId, TTableSchemaPtr> groupBySchemas;
        THashMap<TComputationId, TJobDirectorySnapshot::TComputationRouting> computations;
        THashSet<TJobId> routableJobs;
        THashSet<TJobId> aliveJobs{SourceJobId};
        THashSet<std::string> workers;
        std::vector<TComputationId> computationIds;
        int jobIndex = 0;
        for (int computationIndex = 0; computationIndex < ComputationCount; ++computationIndex) {
            auto computationId = TComputationId(Format("computation_%v", computationIndex));
            computationIds.push_back(computationId);
            groupBySchemas[computationId] = groupBySchema;
            auto& routing = computations[computationId];
            routing.ExecutingPartitionCount = PartitionCount;
            for (const auto& range : SplitUintKeyRange(UniversalKeyRange(), PartitionCount)) {
                auto jobId = TJobId(TGuid(2, ++jobIndex));
                auto workerAddress = Format("worker_%v", jobIndex % WorkerCount);
                routing.UpperKeyToRoute.emplace_back(
                    range.Upper,
                    TMessageRoute(TPartitionId(TGuid(3, jobIndex)), jobId, workerAddress, range));
                routableJobs.insert(jobId);
                aliveJobs.insert(jobId);
                workers.insert(workerAddress);
            }

            auto computationSpec = New<TComputationSpec>();
            computationSpec->GroupBySchema = groupBySchema;
            computationSpec->InputStreamIds.insert(StreamId);
            routing.InputStreamOrder = BuildInputStreamOrder(computationSpec->InputStreamIds);
            PipelineSpec->Computations[computationId] = std::move(computationSpec);
        }

        auto converterCache = CreatePayloadConverterCache(CreateFastColumnEvaluatorCache());
        JobDirectory = New<TStaticJobDirectory>(New<TJobDirectorySnapshot>(
            std::move(groupBySchemas),
            converterCache,
            std::move(computations),
            std::move(routableJobs),
            std::move(aliveJobs),
            std::move(workers),
            NLogging::TLogger()));

        auto streamSpec = New<TStreamSpec>();
        streamSpec->Schema = payloadSchema;
        THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> streamSpecs;
        streamSpecs[StreamId][TStreamSpecId(1)] = streamSpec;
        auto streamSpecStorageState = New<TVersionedStreamSpecStorageState>();
        streamSpecStorageState->GetValue()->StreamSpecs = streamSpecs;
        StreamSpecStorage = New<TStreamSpecStorage>(streamSpecStorageState, converterCache);
        auto computationStreamSpecStorage = New<TComputationStreamSpecStorage>(
            New<TStreamSpecs>(streamSpecs),
            /*groupBySchema*/ New<TTableSchema>(),
            /*evaluatorCache*/ nullptr);

        for (int index = 0; index < MaxMessageCount; ++index) {
            TMessageBuilder builder(StreamId, payloadSchema);
            builder.Payload().SetValue(MakeUnversionedStringValue(Format("user_%v", index), 0));
            builder.Payload().SetValue(MakeUnversionedInt64Value(index, 1));
            builder.SetMessageId(TMessageId(Format("message_%v", index)));
            builder.SetSystemTimestamp(TSystemTimestamp(1000));
            builder.SetAlignmentTimestamp(TSystemTimestamp(1000 + index));
            builder.SetEventTimestamp(TSystemTimestamp(1000));
            Messages.emplace_back(
                computationIds[index % ComputationCount],
                New<TOutputMessage>(builder.Finish(), computationStreamSpecStorage));
        }
    }
};

const TFixture& GetFixture()
{
    // Leaked: destroying it at exit races with the shutdown of YT singletons.
    static const auto* Fixture = new TFixture();
    return *Fixture;
}

////////////////////////////////////////////////////////////////////////////////

// Wall time of the single routing thread draining a backlog of messages from one source job.
void BM_RoutingPass(benchmark::State& state)
{
    const auto& fixture = GetFixture();
    auto dynamicSpec = New<TDynamicMessageDistributorSpec>();
    dynamicSpec->ThreadCount = state.range(0);
    const int messageCount = state.range(1);
    // Keeps connections from pushing during the measured pass; the null channel would fail anyway.
    dynamicSpec->SendQueueBatchDuration = TDuration::Hours(1);
    auto dynamicPipelineSpec = New<TDynamicPipelineSpec>();
    dynamicPipelineSpec->MessageDistributor = dynamicSpec;

    TDuration routingThreadCpu;
    for (auto _ : state) {
        // A fresh distributor per pass: a destination connection rejects a second copy of a message.
        auto distributor = New<TMessageDistributor>(
            fixture.JobDirectory,
            NRpc::GetNullChannelFactory(),
            fixture.StreamSpecStorage);
        distributor->Reconfigure(fixture.PipelineSpec, dynamicPipelineSpec);
        TMessageDistributorBenchmarkPeer::WarmUp(distributor, dynamicSpec->ThreadCount);

        for (int begin = 0; begin < messageCount; begin += ChainSize) {
            std::deque<TDistributorOutputMessage> chain;
            for (int index = begin; index < std::min(begin + ChainSize, messageCount); ++index) {
                const auto& [computationId, message] = fixture.Messages[index];
                chain.push_back({.ComputationId = computationId, .Message = message});
            }

            distributor->DistributeOutputMessages(SourceJobId, std::move(chain));
        }

        auto passTime = TMessageDistributorBenchmarkPeer::RunRoutingPass(distributor);
        state.SetIterationTime(passTime.Wall.SecondsFloat());
        routingThreadCpu += passTime.RoutingThreadCpu;

        // A pass that loses messages must not pass for a fast one.
        YT_VERIFY(TMessageDistributorBenchmarkPeer::CountHandedOffTasks(distributor) == messageCount);

        TMessageDistributorBenchmarkPeer::Destroy(std::move(distributor));
    }

    state.SetItemsProcessed(state.iterations() * messageCount);
    state.counters["routing_cpu_ns_per_item"] = routingThreadCpu.NanoSeconds() / static_cast<double>(state.iterations() * messageCount);
}

// Args: pool thread count, backlog size. A short backlog is the steady state of an unsaturated thread.
BENCHMARK(BM_RoutingPass)
    ->ArgsProduct({{1, 4, 8}, {512, MaxMessageCount}})
    ->UseManualTime()
    ->Unit(benchmark::kMillisecond);

////////////////////////////////////////////////////////////////////////////////

struct TTransferStats
{
    std::atomic<int> PartRequests = 0;
    std::atomic<int> LookaheadRequests = 0;
    std::atomic<int> LookaheadAdmissionRequests = 0;
    std::atomic<i64> PendingAttempt = 0;
    std::atomic<i64> StagedRecords = 0;
};

// Delay dispatch without occupying a worker thread. Every request on this factory
// goes to the message service, including empty credit and acknowledgement polls.
class TDelayedChannel
    : public NRpc::TChannelWrapper
{
public:
    TDelayedChannel(NRpc::IChannelPtr channel, TDuration delay, std::shared_ptr<TTransferStats> stats)
        : TChannelWrapper(std::move(channel))
        , Delay_(delay)
        , Stats_(std::move(stats))
    { }

    NRpc::IClientRequestControlPtr Send(
        NRpc::IClientRequestPtr request,
        NRpc::IClientResponseHandlerPtr handler,
        const NRpc::TSendOptions& options) override
    {
        if (request->GetMethod() == "StagePart") {
            ++Stats_->PartRequests;
            Stats_->StagedRecords += dynamic_cast<const NProto::TReqStagePart&>(*request).record_count();
        } else if (request->GetMethod() == "PushMessages") {
            const auto& push = dynamic_cast<const NProto::TReqPushMessages&>(*request);
            if (Stats_->PendingAttempt == push.attempt() && push.has_part_count()) {
                ++Stats_->LookaheadAdmissionRequests;
            }
            if (push.use_lookahead()) {
                ++Stats_->LookaheadRequests;
                Stats_->PendingAttempt = push.attempt() + 1;
            }
        }
        if (!Delay_) {
            return UnderlyingChannel_->Send(std::move(request), std::move(handler), options);
        }
        auto control = New<NRpc::TClientRequestControlThunk>();
        TDelayedExecutor::Submit(BIND([
            channel = UnderlyingChannel_,
            request = std::move(request),
            handler = std::move(handler),
            options,
            control
        ] {
            control->SetUnderlying(channel->Send(request, handler, options));
        }),
            Delay_);
        return control;
    }

private:
    const TDuration Delay_;
    const std::shared_ptr<TTransferStats> Stats_;
};

class TBenchmarkChannelFactory
    : public NRpc::IChannelFactory
{
public:
    explicit TBenchmarkChannelFactory(TDuration delay)
        : Delay_(delay)
    {
        auto config = New<NBus::NTcp::TBusConfig>();
        config->EnableLocalBypass = false;
        Factory_ = NRpc::NBus::CreateTcpBusChannelFactory(config);
    }

    NRpc::IChannelPtr CreateChannel(const std::string& address) override
    {
        return New<TDelayedChannel>(Factory_->CreateChannel(address), Delay_, Stats_);
    }

    const TTransferStats& GetStats() const
    {
        return *Stats_;
    }

private:
    const TDuration Delay_;
    NRpc::IChannelFactoryPtr Factory_;
    const std::shared_ptr<TTransferStats> Stats_ = std::make_shared<TTransferStats>();
};

////////////////////////////////////////////////////////////////////////////////

// One source, one destination worker. Measure from handoff to the last processing
// acknowledgement, excluding message generation and server startup.
void RunWorkerConnection(benchmark::State& state, bool competingSender)
{
    const int payloadSize = state.range(0);
    const int jobCount = state.range(1);
    const auto delay = TDuration::MilliSeconds(state.range(2));
    const int handoffRows = state.range(7);
    const auto consumerDelay = TDuration::MilliSeconds(state.range(8));
    const int messageCount = ((competingSender ? 4_GB : handoffRows ? 1_GB
                                                                    : 256_MB) /
            payloadSize / jobCount) *
        jobCount;
    const int chunkSize = handoffRows ? handoffRows : messageCount;
    const auto computationId = TComputationId("target");
    const auto schema = MakeSchema(R"([{name=data;type=string}])");
    auto streamSpec = New<TStreamSpec>();
    streamSpec->Schema = schema;
    auto storageState = New<TVersionedStreamSpecStorageState>();
    storageState->GetValue()->StreamSpecs[StreamId][TStreamSpecId(1)] = streamSpec;
    storageState->GetValue()->GroupBySchemas[computationId] = New<TTableSchema>();
    auto converter = CreatePayloadConverterCache(/*evaluatorCache*/ nullptr);
    auto storage = New<TStreamSpecStorage>(storageState, converter);
    auto sourceStorage = New<TComputationStreamSpecStorage>(
        storage->GetStreamSpecs(),
        New<TTableSchema>(),
        /*evaluatorCache*/ nullptr);

    std::vector<TOutputMessageConstPtr> messages;
    std::string data(payloadSize, 'x');
    for (int index = 0; index < messageCount; ++index) {
        TMessageBuilder builder(StreamId, schema);
        builder.Payload().SetValue(MakeUnversionedStringValue(data, 0));
        builder.SetMessageId(TMessageId(Format("message_%v", index)));
        builder.SetSystemTimestamp(TSystemTimestamp(1000));
        builder.SetAlignmentTimestamp(TSystemTimestamp(1000));
        builder.SetEventTimestamp(TSystemTimestamp(1000));
        messages.push_back(New<TOutputMessage>(builder.Finish(), sourceStorage));
    }

    auto receiverPool = CreateThreadPool(8, "Receiver");
    auto senderPool = CreateThreadPool(8, "Sender");
    const auto port = NTesting::GetFreePort();
    auto address = Format("localhost:%v", static_cast<ui16>(port));
    auto serverConfig = NBus::NTcp::TBusServerConfig::CreateTcp(port);
    serverConfig->EnableLocalBypass = false;
    auto server = NRpc::NBus::CreateBusServer(NBus::NTcp::CreateBusServer(serverConfig));
    auto factory = New<TBenchmarkChannelFactory>(delay);
    auto inputManager = CreateInputManager();
    auto computation = New<TComputationSpec>();
    computation->InputStreamIds = {StreamId};
    auto dynamicComputation = New<TDynamicComputationSpec>();
    dynamicComputation->BatchDuration = TDuration::MilliSeconds(1);
    std::vector<TJobId> destinations;
    std::vector<IInputBufferPtr> buffers;
    std::vector<TStreamLimitUsageStatePtr> limits;
    i64 peakCharged = 0;
    i64 peakReserved = 0;
    THashSet<TJobId> aliveJobs{SourceJobId};
    for (int index = 0; index < jobCount + competingSender; ++index) {
        auto jobId = TJobId(TGuid(2, index + 1));
        aliveJobs.insert(jobId);
        destinations.push_back(jobId);
        auto limit = New<TStreamLimitUsageState>(InputMessageExtraTechnicalMemoryCost);
        limit->SetLimitBytes(consumerDelay ? 24_MB : 512_MB);
        limits.push_back(limit);
        auto buffer = CreateInputBuffer(
            jobId,
            {{StreamId, limit}},
            /*offeredRateEstimators*/ {},
            computation,
            computationId,
            dynamicComputation,
            receiverPool->GetInvoker(),
            NProfiling::TProfiler{});
        inputManager->AddJob(jobId, buffer);
        buffers.push_back(std::move(buffer));
    }
    THashMap<TComputationId, TJobDirectorySnapshot::TComputationRouting> computations;
    computations[computationId].InputStreamOrder = BuildInputStreamOrder(computation->InputStreamIds);
    auto directory = New<TStaticJobDirectory>(New<TJobDirectorySnapshot>(
        storageState->GetValue()->GroupBySchemas,
        converter,
        std::move(computations),
        THashSet<TJobId>{},
        std::move(aliveJobs),
        THashSet<std::string>{address},
        NLogging::TLogger(),
        THashMap<TJobId, TSourceId>{},
        TVersion(1)));

    auto spec = New<TDynamicPipelineSpec>();
    spec->MessageDistributor->CompressionCodec = NCompression::ECodec::None;
    spec->MessageDistributor->SendQueueBatchDuration = TDuration::MilliSeconds(1);
    spec->MessageDistributor->MaxParallelPushes = state.range(3);
    spec->MessageDistributor->MaxParallelPushesPerJob = state.range(4);
    spec->MessageDistributor->SendQueueMaxBytesPerBatch = TSize(state.range(5) * 1_MB);
    spec->MessageDistributor->PushPartSize = TSize(state.range(6) * 1_KB);

    if (spec->MessageDistributor->MaxParallelPushes > 16) {
        const i64 window = spec->MessageDistributor->SendQueueMaxBytesPerBatch / 2;
        spec->MessageDistributor->MaxInFlightBytesPerConnection = TSize(window);
        spec->MessageDistributor->MaxInFlightBytes = TSize(std::max<i64>(spec->MessageDistributor->MaxInFlightBytes, window));
    }

    if (spec->MessageDistributor->MaxParallelPushes == 64) {
        spec->MessageDistributor->SendQueueMaxRowsPerBatch = TSize(2 * handoffRows);
    }

    auto service = CreateMessageService(inputManager, directory, /*authenticator*/ nullptr, storage, receiverPool->GetInvoker());
    service->Reconfigure(*spec->MessageDistributor);
    server->RegisterService(service);
    server->Start();

    auto startConnection = [&] (const TIntrusivePtr<TBenchmarkChannelFactory>& channelFactory) {
        auto connectionState = New<TMessageDistributorState>(directory);
        connectionState->SetDynamicPipelineSpec(spec);
        auto connection = New<TWorkerConnection>(
            connectionState,
            channelFactory->CreateChannel(address),
            address,
            storage,
            CreateSerializedInvoker(senderPool->GetInvoker()),
            senderPool->GetInvoker(),
            NProfiling::TSensorsOwner(),
            channelFactory);
        connection->Reconfigure(spec->MessageDistributor);
        connection->Start();
        return connection;
    };
    auto connection = startConnection(factory);
    auto probe = competingSender ? startConnection(New<TBenchmarkChannelFactory>(delay)) : nullptr;
    std::vector<double> latencies;

    for (auto _ : state) {
        auto done = NewPromise<void>();
        TDistributingTracker tracker([done] {
            done.Set();
        });
        std::deque<std::deque<TRoutedTask>> chunks;
        for (int index = 0; index < messageCount; ++index) {
            if (index % chunkSize == 0) {
                chunks.emplace_back();
            }
            chunks.back().push_back({
                .DestinationJobId = destinations[index % jobCount],
                .Task = {
                    .Id = index + 1,
                    .AlignmentTimestamp = messages[index]->AlignmentTimestamp,
                    .SourceJobId = SourceJobId,
                    .ComputationId = computationId,
                    .Message = messages[index],
                    .OnDistributed = tracker.AddDestination(),
                    .CreateTime = TInstant::Now(),
                },
            });
        }
        tracker.Activate();
        std::vector<int> nextIndex(jobCount);
        std::iota(nextIndex.begin(), nextIndex.end(), 0);
        const auto deadline = TInstant::Now() + TDuration::Seconds(60);
        NProfiling::TWallTimer timer;
        int sent = 0;
        int received = 0;
        // A nonzero handoff size keeps feeding the connection as the consumer drains it.
        // Completion still requires every processing acknowledgement.
        auto sendReadyChunks = [&] {
            while (!chunks.empty() && sent - received < 2 * chunkSize) {
                sent += std::ssize(chunks.front());
                connection->Send(std::move(chunks.front()), directory->GetSnapshot());
                chunks.pop_front();
            }
        };
        sendReadyChunks();
        TFuture<std::vector<double>> futureProbeSamples;
        if (probe) {
            futureProbeSamples = BIND([probe, directory, buffer = buffers.back(), jobId = destinations.back(), message = messages.front(), computationId, deadline, finished = done.ToFuture()] {
                std::vector<double> samples;
                do {
                    auto acknowledged = NewPromise<void>();
                    TDistributingTracker probeTracker([acknowledged] {
                        acknowledged.Set();
                    });
                    auto started = TInstant::Now();
                    std::deque<TRoutedTask> tasks;
                    tasks.push_back({
                        .DestinationJobId = jobId,
                        .Task = {
                            .Id = std::ssize(samples) + 1,
                            .AlignmentTimestamp = message->AlignmentTimestamp,
                            .SourceJobId = SourceJobId,
                            .ComputationId = computationId,
                            .Message = message,
                            .OnDistributed = probeTracker.AddDestination(),
                            .CreateTime = started,
                        },
                    });
                    probeTracker.Activate();
                    probe->Send(std::move(tasks), directory->GetSnapshot());
                    while (true) {
                        auto batch = WaitFor(buffer->GetInputBatch({StreamId}).WithDeadline(deadline))
                            .ValueOrThrow();
                        if (!batch.empty()) {
                            YT_VERIFY(batch.size() == 1 && batch.front()->MessageId == message->MessageId);
                            buffer->MarkPersisted({message->MessageId});
                            break;
                        }
                    }
                    WaitFor(acknowledged.ToFuture().WithDeadline(deadline))
                        .ThrowOnError();
                    samples.push_back((TInstant::Now() - started).MillisecondsFloat());
                } while (!finished.IsSet());
                return samples;
            }).AsyncVia(senderPool->GetInvoker())
                .Run();
        }
        while (received < messageCount) {
            YT_VERIFY(TInstant::Now() < deadline);
            for (int job = 0; job < jobCount; ++job) {
                if (nextIndex[job] >= messageCount) {
                    continue;
                }
                auto batch = WaitFor(buffers[job]->GetInputBatch({StreamId}))
                    .ValueOrThrow();
                const auto usage = limits[job]->Read();
                peakCharged = std::max(peakCharged,
                    usage.GetInflatedInflightBytes(InputMessageExtraTechnicalMemoryCost) + usage.ReservedBytes);
                peakReserved = std::max(peakReserved, usage.ReservedBytes);
                std::deque<TMessageId> ids;
                for (const auto& message : batch) {
                    YT_VERIFY(nextIndex[job] < messageCount);
                    YT_VERIFY(message->MessageId == messages[nextIndex[job]]->MessageId);
                    nextIndex[job] += jobCount;
                    ++received;
                    ids.push_back(message->MessageId);
                }
                if (!ids.empty()) {
                    if (consumerDelay) {
                        Sleep(consumerDelay);
                    }
                    buffers[job]->MarkPersisted(std::move(ids));
                    sendReadyChunks();
                }
            }
        }
        WaitFor(done.ToFuture().WithDeadline(deadline))
            .ThrowOnError();
        state.SetIterationTime(timer.GetElapsedTime().SecondsFloat());
        if (probe) {
            auto samples = WaitFor(futureProbeSamples)
                .ValueOrThrow();
            latencies.insert(latencies.end(), samples.begin(), samples.end());
        }
    }
    if (probe) {
        probe->Stop(/*checkJobsStopped*/ false);
        std::sort(latencies.begin(), latencies.end());
        state.counters["probe_p95_ms"] = latencies[(latencies.size() * 95 - 1) / 100];
        state.counters["probe_count"] = latencies.size();
    }
    connection->Stop(/*checkJobsStopped*/ false);
    WaitFor(server->Stop())
        .ThrowOnError();
    senderPool->Shutdown();
    receiverPool->Shutdown();
    state.SetItemsProcessed(state.iterations() * messageCount);
    state.SetBytesProcessed(state.iterations() * messageCount * payloadSize);
    const auto& stats = factory->GetStats();
    state.counters["lookahead_requests"] = static_cast<double>(stats.LookaheadRequests.load()) / state.iterations();
    state.counters["lookahead_admission_requests"] = static_cast<double>(stats.LookaheadAdmissionRequests.load()) / state.iterations();
    state.counters["sampled_peak_charged"] = peakCharged;
    state.counters["sampled_peak_reserved"] = peakReserved;
    state.counters["staged_records"] = static_cast<double>(stats.StagedRecords.load()) / state.iterations();
    state.counters["part_rpcs"] = static_cast<double>(stats.PartRequests.load()) / state.iterations();
    YT_VERIFY((stats.PartRequests.load() > 0) == (state.range(3) > 1));
}

void BM_WorkerConnection(benchmark::State& state)
{
    RunWorkerConnection(state, /*competingSender*/ false);
}

void BM_CompetingSenders(benchmark::State& state)
{
    RunWorkerConnection(state, /*competingSender*/ true);
}

BENCHMARK(BM_CompetingSenders)
    ->Args({20'000, 4, 0, 64, 16, 352, 2816, 32'000, 0})
    ->UseManualTime()
    ->Unit(benchmark::kMillisecond);

BENCHMARK(BM_WorkerConnection)
    ->Apply([] (benchmark::Benchmark* benchmark) {
        for (int delay : {0, 2}) {
            for (int jobs : {1, 4}) {
                int bytes = jobs == 1 ? 6667 : 20'000;
                benchmark->Args({bytes, jobs, delay, 1, 1, 10, 2048, 0, 0});
                benchmark->Args({bytes, jobs, delay, 8, 8, 32, 2048, 0, 0});
                if (jobs == 1) {
                    benchmark->Args({bytes, jobs, delay, 8, 8, 64, 2048, 0, 0});
                    benchmark->Args({bytes, jobs, delay, 8, 8, 64, 2048, 10'000, 0});
                } else {
                    benchmark->Args({bytes, jobs, delay, 8, 2, 64, 2048, 0, 0});
                    benchmark->Args({bytes, jobs, delay, 8, 2, 64, 2048, 10'000, 0});
                    benchmark->Args({bytes, jobs, delay, 8, 2, 64, 2048, 10'000, 2});
                    benchmark->Args({6667, jobs, delay, 8, 2, 64, 2048, 10'000, 0});
                    benchmark->Args({bytes, 16, delay, 8, 2, 64, 2048, 10'000, 0});
                }
            }
        }
        benchmark->Args({6667, 1, 0, 16, 16, 64, 2048, 10'000, 0});
        benchmark->Args({20'000, 4, 0, 16, 4, 64, 2048, 10'000, 0});
        benchmark->Args({20'000, 4, 0, 32, 8, 128, 2048, 10'000, 0});
        benchmark->Args({20'000, 4, 0, 64, 16, 352, 2816, 32'000, 0});
    })
    ->ArgNames({"bytes", "jobs", "delay_ms", "parallel", "per_job", "batch_mib", "part_kib", "handoff_rows", "consumer_delay_ms"})
    ->UseManualTime()
    ->Unit(benchmark::kMillisecond);

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
