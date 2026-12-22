#include <benchmark/benchmark.h>

#include <yt/yt/flow/library/cpp/worker/message_distributor_detail.h>

#include <yt/yt/flow/library/cpp/common/column_evaluator_cache.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/payload_converter.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage_state.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/rpc/null_channel.h>

#include <yt/yt/core/ytree/convert.h>

#include <util/system/datetime.h>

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

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
