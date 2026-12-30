#include <benchmark/benchmark.h>

#include <yt/yt/flow/library/cpp/worker/input_buffer_detail.h>
#include <yt/yt/flow/library/cpp/worker/message_distributor_detail.h>

#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/ytree/convert.h>

#include <util/generic/size_literals.h>

namespace NYT::NFlow::NWorker {
namespace {

using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

constexpr int MessagesPerStream = 10'000;
constexpr i64 MaxRowsPerBatch = 1'000;
const auto Now = TInstant::Seconds(1'800'000'000);
const auto BoostAge = TDuration::Hours(2);

// The first half of every stream is older than the boost age, the second half is fresh.
TSystemTimestamp GetTimestamp(int index)
{
    auto base = index < MessagesPerStream / 2
        ? Now - BoostAge - TDuration::Seconds(MessagesPerStream / 2)
        : Now - TDuration::Seconds(MessagesPerStream);
    return TSystemTimestamp(base.Seconds() + index);
}

TStreamId GetStreamId(int stream)
{
    return TStreamId(Format("stream-%v", stream));
}

std::vector<TInputMessageConstPtr> MakeInputMessages(int streamCount)
{
    auto schema = New<NTableClient::TTableSchema>();
    std::vector<TInputMessageConstPtr> messages;
    for (int stream = 0; stream < streamCount; ++stream) {
        for (int index = 0; index < MessagesPerStream; ++index) {
            TMessageBuilder builder(GetStreamId(stream), schema);
            builder.SetMessageId(TMessageId(Format("%v-%v", stream, index)));
            builder.SetSystemTimestamp(GetTimestamp(index));
            builder.SetAlignmentTimestamp(GetTimestamp(index));
            builder.SetEventTimestamp(GetTimestamp(index));
            messages.push_back(New<TInputMessage>(builder.Finish(), MakeKey(stream, index)));
        }
    }
    return messages;
}

// One round updates every connection offering to the same destination stream.
void BM_InputBufferOffer(benchmark::State& state)
{
    const int count = state.range(0);
    const bool parallel = state.range(1);
    const bool full = state.range(2);
    auto stream = GetStreamId(0);
    auto spec = New<TComputationSpec>();
    spec->InputStreamIds.insert(stream);
    auto limit = New<TStreamLimitUsageState>(InputMessageExtraTechnicalMemoryCost);
    limit->SetLimitBytes(full ? 1 : 512_MB);
    auto buffer = New<TInputBuffer>(
        TJobId(TGuid::Create()),
        TStreamLimitUsageStateMap{{stream, limit}},
        THashMap<TStreamId, NFlow::TOfferedRateEstimatorPtr>{},
        spec,
        TComputationId("target"),
        New<TDynamicComputationSpec>(),
        GetSyncInvoker(),
        NProfiling::TProfiler{},
        [] {
            return Now;
        });
    if (full) {
        auto first = MakeInputMessages(1).front();
        NConcurrency::WaitFor(buffer->PushMessages(TGuid::Create(), {}, {{first}}, {}))
            .ThrowOnError();

        YT_VERIFY(limit->Read().CumulativeCountIn == 1);
    }
    std::vector<TGuid> connections(count);
    std::vector<IInputBuffer::TReservationPtr> reservations(count);
    for (auto& connection : connections) {
        connection = TGuid::Create();
    }
    IInputBuffer::TConnectionOffer offer;
    for (int bucket = 7; bucket >= 0; --bucket) {
        offer[stream].emplace_back(TSystemTimestamp(100 + bucket), 32_KB);
    }
    IInputBuffer::TTransferRequests requests;
    if (parallel) {
        requests[stream] = {
            .RequestedBytes = 512_KB,
            .HeadBytes = 2_KB,
            .HeadInflatedBytes = 1_KB,
        };
    }

    auto updateAll = [&] {
        for (int index = 0; index < count; ++index) {
            auto result = NConcurrency::WaitFor(buffer->PushMessages(
                connections[index],
                offer,
                {},
                {},
                GetDefaultOfferTiming(),
                requests,
                std::move(reservations[index])))
                .ValueOrThrow();
            reservations[index] = std::move(result.Reservation);
        }
    };
    updateAll();
    for (auto _ : state) {
        updateAll();
    }
    state.SetItemsProcessed(count * state.iterations());
    if (parallel && limit->Read().ReservedBytes != (full ? 0 : count * 512_KB)) {
        state.SkipWithError("Incorrect reserved bytes after a round");
    }
}

BENCHMARK(BM_InputBufferOffer)
    ->ArgsProduct({{1, 16, 64, 256}, {0, 1}, {0, 1}})
    ->ArgNames({"senders", "parallel", "full"})
    ->UseRealTime();

// Arguments: stream count, boost (0 or 1). Reports the time per extracted message.
void BM_InputBufferExtractBatch(benchmark::State& state)
{
    const int streamCount = state.range(0);
    const auto messages = MakeInputMessages(streamCount);

    auto computationSpec = New<TComputationSpec>();
    THashSet<TStreamId> allowedStreams;
    for (int stream = 0; stream < streamCount; ++stream) {
        computationSpec->InputStreamIds.insert(GetStreamId(stream));
        allowedStreams.insert(GetStreamId(stream));
    }
    auto dynamicSpec = New<TDynamicComputationSpec>();
    dynamicSpec->BatchDuration = TDuration::Zero();
    dynamicSpec->MaxRowsPerBatch = TSize(MaxRowsPerBatch);
    dynamicSpec->MaxBytesPerBatch = TSize(1LL << 40);
    dynamicSpec->StaleInputBoostAge = state.range(1) ? BoostAge : TDuration::Zero();

    i64 extracted = 0;
    for (auto _ : state) {
        state.PauseTiming();
        NFlow::TStreamLimitUsageStateMap limits;
        for (int stream = 0; stream < streamCount; ++stream) {
            auto limit = New<NFlow::TStreamLimitUsageState>();
            limit->SetLimitBytes(1LL << 40);
            limits.emplace(GetStreamId(stream), std::move(limit));
        }
        auto buffer = New<TInputBuffer>(
            TJobId(TGuid::Create()),
            std::move(limits),
            THashMap<TStreamId, NFlow::TOfferedRateEstimatorPtr>{},
            computationSpec,
            TComputationId("computation"),
            dynamicSpec,
            GetSyncInvoker(),
            NProfiling::TProfiler{},
            [] {
                return Now;
            });
        IInputBuffer::TMessageBatches batches;
        batches.push_back(messages);
        NConcurrency::WaitFor(buffer->PushMessages(TGuid::Create(), /*offer*/ {}, std::move(batches), /*onProcessed*/ {}))
            .ThrowOnError();
        state.ResumeTiming();

        while (true) {
            auto batch = NConcurrency::WaitFor(buffer->GetInputBatch(allowedStreams)).ValueOrThrow();
            if (batch.empty()) {
                break;
            }
            extracted += std::ssize(batch);
        }

        state.PauseTiming();
        buffer.Reset();
        state.ResumeTiming();
    }
    if (extracted != std::ssize(messages) * state.iterations()) {
        state.SkipWithError("Not every message was extracted");
    }
    state.SetItemsProcessed(extracted);
}

BENCHMARK(BM_InputBufferExtractBatch)
    ->ArgsProduct({{1, 4, 16}, {0, 1}})
    ->ArgNames({"streams", "boost"})
    ->Unit(benchmark::kMillisecond);

////////////////////////////////////////////////////////////////////////////////

// Arguments: stream count, boost (0 or 1). One call selects every queued task; reports the time per task.
void BM_SelectTasksToSend(benchmark::State& state)
{
    const int streamCount = state.range(0);
    auto schema = ConvertTo<NTableClient::TTableSchemaPtr>(TYsonString(TStringBuf(R"""([{name="data"; type="string";};])""")));

    std::vector<TRoutedTaskSet> taskSets(streamCount);
    THashMap<std::pair<TStreamId, TComputationId>, TStreamOrderingParams> orderingParams;
    for (int stream = 0; stream < streamCount; ++stream) {
        auto streamId = GetStreamId(stream);
        auto streamSpec = New<TStreamSpec>();
        streamSpec->Schema = schema;
        THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> specs;
        specs[streamId][TStreamSpecId(1)] = streamSpec;
        auto storage = New<TComputationStreamSpecStorage>(
            New<TStreamSpecs>(specs),
            /*groupBySchema*/ New<NTableClient::TTableSchema>(),
            /*evaluatorCache*/ nullptr);
        for (int index = 0; index < MessagesPerStream; ++index) {
            TMessageBuilder builder(streamId, schema);
            builder.Payload().SetValue(NTableClient::MakeUnversionedStringValue("X", 0));
            builder.SetMessageId(TMessageId(Format("%v-%v", stream, index)));
            builder.SetSystemTimestamp(GetTimestamp(index));
            builder.SetAlignmentTimestamp(GetTimestamp(index));
            builder.SetEventTimestamp(GetTimestamp(index));
            TTaskId taskId = static_cast<TTaskId>(index) * streamCount + stream;
            taskSets[stream].insert(TRoutedTask{.Task = {
                    .Id = taskId,
                    .AlignmentTimestamp = GetTimestamp(index),
                    .Message = New<TOutputMessage>(builder.Finish(), storage),
                                                }});
        }
        orderingParams[std::pair(streamId, TComputationId())] = TStreamOrderingParams{
            .StaleInputBoostAge = state.range(1) ? BoostAge : TDuration::Zero(),
        };
    }

    constexpr i64 Unlimited = 1_TBs;
    THashSet<TStreamId> streamIds;
    std::vector<TStreamGrant> limits;
    for (int stream = 0; stream < streamCount; ++stream) {
        streamIds.insert(GetStreamId(stream));
        limits.emplace_back(stream, Unlimited);
    }

    TConnectionGrants grants;
    grants.AddJob(TJobId(), BuildInputStreamOrder(streamIds));
    grants.Decode({{}, SerializeConnectionGrants({limits})});
    auto iterate = [&] (TConnectionGrants* table, auto&& callback) {
        auto* job = table->FindJob(TJobId());
        std::fill(job->Limits.begin(), job->Limits.end(), Unlimited);
        for (int stream = 0; stream < streamCount; ++stream) {
            const auto& streamId = taskSets[stream].begin()->Task.Message->StreamId;
            callback(TJobId(), taskSets[stream], job->Find(streamId));
        }
    };

    i64 selected = 0;
    for (auto _ : state) {
        TWorkerConnection::TBatchLimiter batcher(1e9, 1LL << 40);
        SelectTasksToSend(iterate, orderingParams, Now, &grants, batcher, [&] (const TJobId&, const TRoutedTask&) {
            ++selected;
        });
    }
    if (selected != static_cast<i64>(streamCount) * MessagesPerStream * state.iterations()) {
        state.SkipWithError("Not every task was selected");
    }
    state.SetItemsProcessed(selected);
}

BENCHMARK(BM_SelectTasksToSend)
    ->ArgsProduct({{1, 4, 16}, {0, 1}})
    ->ArgNames({"streams", "boost"})
    ->Unit(benchmark::kMillisecond);

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NWorker
