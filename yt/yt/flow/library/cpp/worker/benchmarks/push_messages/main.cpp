#include <yt/yt/flow/library/cpp/worker/connection_grants.h>
#include <yt/yt/flow/library/cpp/worker/input_buffer.h>
#include <yt/yt/flow/library/cpp/worker/input_manager.h>
#include <yt/yt/flow/library/cpp/worker/message_service.h>
#include <yt/yt/flow/library/cpp/worker/traced_invoker.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/message_batch.h>
#include <yt/yt/flow/library/cpp/common/persisted_state_control.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage_state.h>

#include <yt/yt/flow/library/cpp/common/worker/message_id_batch.h>
#include <yt/yt/flow/library/cpp/common/worker/message_service_proxy.h>

#include <yt/yt/core/actions/codicil_guarded_invoker.h>

#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/logging/config.h>
#include <yt/yt/core/logging/log_manager.h>

#include <yt/yt/core/rpc/local_channel.h>
#include <yt/yt/core/rpc/local_server.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service.h>

#include <yt/yt/core/tracing/trace_context.h>

#include <yt/yt/core/ytree/convert.h>

#include <util/generic/size_literals.h>

#include <util/system/rusage.h>

#include <cmath>
#include <random>

namespace NYT::NFlow::NWorker {
namespace {

using namespace NConcurrency;
using namespace NTableClient;
using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

constexpr int PeerCount = 515;
constexpr int JobCount = 58;
constexpr int JobsPerRequest = 18;
constexpr int MessagesPerRequest = 32;
constexpr int WarmupRounds = 2;
constexpr int MeasuredRounds = 5;
constexpr ui64 Timestamp = 1'700'000'000;

const TComputationId ComputationId("benchmark");

TDuration GetProcessCpuTime()
{
    auto usage = TRusage::Get();
    return usage.Utime + usage.Stime;
}

TTableSchemaPtr MakeSchema(TStringBuf schema)
{
    return NYTree::ConvertTo<TTableSchemaPtr>(NYson::TYsonString(schema));
}

////////////////////////////////////////////////////////////////////////////////

class TPushMessagesBenchmark
{
public:
    TPushMessagesBenchmark(int streamCount, int window, int seed)
        : Window_(window)
        , Random_(seed)
        , Grants_(PeerCount)
        , ExpectedIds_(PeerCount)
    {
        auto state = New<TVersionedStreamSpecStorageState>();
        state->GetValue()->GroupBySchemas[ComputationId] = MakeSchema("[{name=key;type=string}]");
        auto computation = New<TComputationSpec>();
        std::vector<double> weights;
        for (int index = 0; index < streamCount; ++index) {
            auto streamId = TStreamId(Format("synthetic-input-stream-%v", index));
            auto spec = New<TStreamSpec>();
            spec->Schema = MakeSchema("[{name=key;type=string};{name=payload;type=string}]");
            state->GetValue()->StreamSpecs[streamId][TStreamSpecId((1LL << 58) + index)] = spec;
            computation->InputStreamIds.insert(streamId);
            StreamIds_.push_back(streamId);
            weights.push_back(std::exp(-0.18 * index));
        }

        InputStreamOrder_ = BuildInputStreamOrder(computation->InputStreamIds);
        SampleStream_ = std::discrete_distribution<int>(weights.begin(), weights.end());
        auto storage = New<TStreamSpecStorage>(state, CreatePayloadConverterCache(/*evaluatorCache*/ nullptr));
        Specs_ = storage->GetStreamSpecs();
        JobStorage_ = storage->GetComputationStreamSpecStorage(ComputationId);

        auto manager = CreateInputManager();
        auto dynamicSpec = New<TDynamicComputationSpec>();
        dynamicSpec->BatchDuration = TDuration::Zero();
        dynamicSpec->MaxRowsPerBatch = NYTree::TSize(100'000);
        dynamicSpec->MaxBytesPerBatch = NYTree::TSize(100'000'000);
        for (int index = 0; index < JobCount; ++index) {
            auto jobId = TJobId(TGuid(1, index + 1));
            JobIds_.push_back(jobId);
            TStreamLimitUsageStateMap usage;
            for (const auto& streamId : StreamIds_) {
                auto limit = New<TStreamLimitUsageState>(/*inflationPerMessage*/ 128);
                limit->SetLimitBytes(32_MBs);
                usage.emplace(streamId, std::move(limit));
            }

            auto invoker = CreateTracedInvoker(Pool_->GetInvoker(), NTracing::TTraceContext::NewRoot("job"), New<TJobCpuTimeAccountant>());
            auto buffer = CreateInputBuffer(
                jobId,
                std::move(usage),
                /*offeredRateEstimators*/ {},
                computation,
                ComputationId,
                dynamicSpec,
                CreateCodicilGuardedInvoker(invoker, "Job"),
                NProfiling::TProfiler{});
            manager->AddJob(jobId, buffer);
            Buffers_.push_back(std::move(buffer));
        }

        auto layout = New<TFlowLayout>();
        auto control = New<TPersistedStateControl<std::string>>(New<TNullStorageHandler<std::string>>());
        layout->AttachToControl(control);
        control->Recover();
        layout->StartMutation();
        auto sourceJob = New<TJob>();
        sourceJob->JobId = SourceJobId_;
        layout->Jobs.emplace(SourceJobId_, sourceJob);
        layout->CommitMutation();
        auto jobDirectory = CreateJobDirectory(/*converterCache*/ nullptr, NLogging::TLogger());
        jobDirectory->Reconfigure(layout, New<TPipelineSpec>());
        SourceLayoutVersion_ = layout->GetVersion().Underlying();

        Server_->RegisterService(CreateMessageService(manager, jobDirectory, /*authenticator*/ nullptr, storage, Pool_->GetInvoker()));
        Server_->Start();
    }

    void Run()
    {
        CheckMixedPush();
        for (int peer = 0; peer < PeerCount; ++peer) {
            auto request = Proxy_.PushMessages();
            for (auto jobId : JobIds_) {
                auto* job = request->add_jobs();
                ToProto(job->mutable_job_id(), jobId);
                THashSet<int> seen;
                while (std::ssize(seen) < std::min<i64>(10, std::ssize(StreamIds_))) {
                    int stream = SampleStream_(Random_);
                    if (seen.insert(stream).second) {
                        AddOffer(job, stream, /*count*/ 1);
                    }
                }
            }

            request->Attachments().push_back(TMessageBatchSerializer(Specs_).Finish());
            auto response = WaitFor(request->Invoke())
                .ValueOrThrow();
            Connections_.push_back(FromProto<TGuid>(response->connection_id()));
        }

        for (int round = 0; round < WarmupRounds + MeasuredRounds; ++round) {
            RunRound(round);
        }

        WaitFor(Server_->Stop())
            .ThrowOnError();
    }

private:
    using TRequestPtr = TMessageServiceProxy::TReqPushMessagesPtr;
    using TResponsePtr = TMessageServiceProxy::TRspPushMessagesPtr;

    const TJobId SourceJobId_{TGuid(3, 1)};
    const int Window_;
    const IThreadPoolPtr Pool_ = CreateThreadPool(3, "MsgService");
    const NRpc::IServerPtr Server_ = NRpc::CreateLocalServer();

    i64 SourceLayoutVersion_ = 0;
    i64 Attempt_ = 0;
    std::mt19937 Random_;
    std::discrete_distribution<int> SampleStream_;
    TMessageServiceProxy Proxy_{NRpc::CreateLocalChannel(Server_)};
    TStreamSpecsPtr Specs_;
    TComputationStreamSpecStoragePtr JobStorage_;
    std::vector<TStreamId> StreamIds_;
    std::vector<TJobId> JobIds_;
    std::vector<IInputBufferPtr> Buffers_;
    std::vector<TGuid> Connections_;
    TSharedRange<TStreamId> InputStreamOrder_;
    std::vector<TConnectionGrants> Grants_;
    std::vector<THashMap<TMessageId, TJobId>> ExpectedIds_;

    void SetMessageCount(NProto::TReqPushMessages::TJobData* job, int count) const
    {
        job->set_message_count(count);
        job->add_source_job_ids(SourceJobId_.Underlying().Parts64[0]);
        job->add_source_job_ids(SourceJobId_.Underlying().Parts64[1]);
        job->add_source_run_indexes(0);
        job->add_source_run_lengths(count);
    }

    void AddOffer(NProto::TReqPushMessages::TJobData* job, int stream, int count) const
    {
        auto* offer = job->add_offers();
        offer->set_stream_spec_id(ToProto(Specs_->GetLastSpecId(StreamIds_[stream])));
        offer->add_min_order_timestamps(Timestamp);
        offer->add_inflated_byte_sizes(512 * count);
    }

    TMessageId AddMessage(TMessageBatchSerializer* serializer, int stream, const std::string& key)
    {
        const auto& streamId = StreamIds_[stream];
        std::string body(178, 'x');
        for (auto& byte : body) {
            byte = static_cast<char>(Random_());
        }

        TMessageBuilder builder(streamId, Specs_->GetSchema(streamId));
        auto messageId = TMessageId(key + std::string(92 - key.size(), 'm'));
        builder.SetMessageId(messageId);
        builder.SetSystemTimestamp(TSystemTimestamp(Timestamp));
        builder.SetAlignmentTimestamp(TSystemTimestamp(Timestamp));
        builder.SetEventTimestamp(TSystemTimestamp(Timestamp));
        builder.Payload().SetValue(MakeUnversionedStringValue(key, 0));
        builder.Payload().SetValue(MakeUnversionedStringValue(body, 1));
        serializer->AddMessage(New<TOutputMessage>(builder.Finish(), JobStorage_));
        return messageId;
    }

    void PrepareGrants(TConnectionGrants* grants, const TRequestPtr& request) const
    {
        grants->Clear();
        for (const auto& job : request->jobs()) {
            grants->AddJob(FromProto<TJobId>(job.job_id()), InputStreamOrder_);
        }
    }

    void CheckMixedPush()
    {
        auto request = Proxy_.PushMessages();
        request->set_source_layout_version(SourceLayoutVersion_);
        TMessageBatchSerializer serializer(Specs_);
        auto addJob = [&] (TJobId jobId) {
            auto* job = request->add_jobs();
            ToProto(job->mutable_job_id(), jobId);
            AddOffer(job, /*stream*/ 0, /*count*/ 1);
            return job;
        };
        auto addJobWithMessage = [&] (TJobId jobId) {
            SetMessageCount(addJob(jobId), /*count*/ 1);
            return AddMessage(&serializer, /*stream*/ 0, Format("check-%v", request->jobs_size()));
        };
        auto firstMessageId = addJobWithMessage(JobIds_[0]);
        addJobWithMessage(TJobId(TGuid(2, 1)));
        addJob(JobIds_[1]);
        auto secondMessageId = addJobWithMessage(JobIds_[0]);
        request->Attachments().push_back(serializer.Finish());
        auto response = WaitFor(request->Invoke())
            .ValueOrThrow();

        YT_VERIFY(response->message_states_size() == 3);
        YT_VERIFY(response->message_states(0) == ToProto(EMessageDeliveryState::Accepted));
        YT_VERIFY(response->message_states(1) == ToProto(EMessageDeliveryState::Declined));
        YT_VERIFY(response->message_states(2) == ToProto(EMessageDeliveryState::Accepted));

        TConnectionGrants grants;
        PrepareGrants(&grants, request);

        YT_VERIFY(grants.Decode(response->Attachments()) == 2);

        for (auto jobId : {JobIds_[0], JobIds_[1]}) {
            auto* job = grants.FindJob(jobId);

            YT_VERIFY(job);

            auto* bytes = job->Find(StreamIds_[0]);

            YT_VERIFY(bytes && *bytes > 0);
        }

        auto batch = WaitFor(Buffers_[0]->GetInputBatch({StreamIds_[0]}))
            .ValueOrThrow();

        YT_VERIFY(batch.size() == 2);
        YT_VERIFY(batch[0]->MessageId == firstMessageId);
        YT_VERIFY(batch[1]->MessageId == secondMessageId);

        Buffers_[0]->MarkPersisted({firstMessageId, secondMessageId});
    }

    TRequestPtr MakeRequest(int peer, int round)
    {
        auto request = Proxy_.PushMessages();
        request->set_source_layout_version(SourceLayoutVersion_);
        request->SetRequestHeavy(true);
        request->SetRequestCodec(NCompression::ECodec::Lz4);
        ToProto(request->mutable_connection_id(), Connections_[peer]);
        request->set_attempt(++Attempt_);
        request->set_committed_offset(std::max(0, round - 1) * MessagesPerRequest);
        TMessageBatchSerializer serializer(Specs_);
        std::shuffle(JobIds_.begin(), JobIds_.end(), Random_);
        int serial = (round * PeerCount + peer) * MessagesPerRequest;
        for (int index = 0; index < JobsPerRequest; ++index) {
            auto* job = request->add_jobs();
            ToProto(job->mutable_job_id(), JobIds_[index]);
            int count = MessagesPerRequest / JobsPerRequest + (index < MessagesPerRequest % JobsPerRequest);
            SetMessageCount(job, count);
            THashMap<int, int> counts;
            for (int message = 0; message < count; ++message) {
                int stream = SampleStream_(Random_);
                ++counts[stream];
                auto messageId = AddMessage(&serializer, stream, std::to_string(++serial));
                ExpectedIds_[peer].emplace(std::move(messageId), JobIds_[index]);
            }

            for (auto [stream, messageCount] : counts) {
                AddOffer(job, stream, messageCount);
            }
        }

        request->Attachments().push_back(serializer.Finish());
        return request;
    }

    void RunRound(int round)
    {
        std::vector<TRequestPtr> requests;
        for (int peer = 0; peer < PeerCount; ++peer) {
            requests.push_back(MakeRequest(peer, round));
        }

        std::vector<TFuture<TResponsePtr>> responses(PeerCount);
        i64 grants = 0;
        auto start = GetProcessCpuTime();
        for (int index = 0; index < PeerCount + Window_ - 1; ++index) {
            if (index < PeerCount) {
                PrepareGrants(&Grants_[index], requests[index]);
                responses[index] = requests[index]->Invoke();
            }

            int peer = index - Window_ + 1;
            if (peer < 0) {
                continue;
            }

            auto response = WaitFor(responses[peer])
                .ValueOrThrow();

            YT_VERIFY(!response->reset() && response->offset() == round * MessagesPerRequest);
            YT_VERIFY(response->message_states_size() == MessagesPerRequest);

            for (auto status : response->message_states()) {
                YT_VERIFY(status == ToProto(EMessageDeliveryState::Accepted));
            }

            grants += Grants_[peer].Decode(response->Attachments());
            responses[peer] = {};
        }

        auto elapsed = GetProcessCpuTime() - start;
        if (round >= WarmupRounds) {
            Cout << Format("round=%v cpu_us_per_rpc=%v grants_per_rpc=%v",
                round - WarmupRounds,
                static_cast<double>(elapsed.MicroSeconds()) / PeerCount,
                static_cast<double>(grants) / PeerCount)
                 << Endl;
        }

        Drain(round);
    }

    void Drain(int round)
    {
        THashSet<TStreamId> allowed(StreamIds_.begin(), StreamIds_.end());
        int extracted = 0;
        for (const auto& buffer : Buffers_) {
            auto batch = WaitFor(buffer->GetInputBatch(allowed))
                .ValueOrThrow();
            extracted += std::ssize(batch);
            std::deque<TMessageId> messageIds;
            for (const auto& message : batch) {
                messageIds.push_back(message->MessageId);
            }

            buffer->MarkPersisted(std::move(messageIds));
        }

        YT_VERIFY(extracted == PeerCount * MessagesPerRequest);

        // #MarkPersisted() dispatches callbacks asynchronously. Probe without committing the
        // new offset so that the timed request still receives the previous round's ids.
        auto deadline = TInstant::Now() + TDuration::Seconds(30);
        for (int peer = 0; peer < PeerCount; ++peer) {
            while (true) {
                auto request = Proxy_.PushMessages();
                ToProto(request->mutable_connection_id(), Connections_[peer]);
                request->set_attempt(++Attempt_);
                request->set_committed_offset(round * MessagesPerRequest);
                request->Attachments().push_back(TMessageBatchSerializer(Specs_).Finish());
                auto response = WaitFor(request->Invoke())
                    .ValueOrThrow();

                YT_VERIFY(!response->reset());

                if (response->offset() == (round + 1) * MessagesPerRequest) {
                    auto messageIds = ParseMessageIdBatch(response->Attachments().at(0));
                    auto& expected = ExpectedIds_[peer];
                    for (const auto& job : response->processed_jobs()) {
                        for (int index = 0; index < job.message_count(); ++index) {
                            YT_VERIFY(!messageIds.empty());

                            auto it = expected.find(messageIds.front());

                            YT_VERIFY(it != expected.end() && it->second == FromProto<TJobId>(job.job_id()));

                            expected.erase(it);
                            messageIds.pop_front();
                        }
                    }

                    YT_VERIFY(messageIds.empty() && expected.empty());

                    break;
                }

                YT_VERIFY(TInstant::Now() < deadline);
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NWorker

int main(int argc, char** argv)
{
    using namespace NYT;
    using namespace NYT::NFlow::NWorker;

    if (argc != 4) {
        Cerr << "Usage: push-messages-bench STREAMS WINDOW SEED" << Endl;
        return 1;
    }

    int streams = FromString<int>(argv[1]);
    int window = FromString<int>(argv[2]);

    YT_VERIFY(streams > 0 && window > 0 && window <= PeerCount);

    NLogging::TLogManager::Get()->Configure(NLogging::TLogManagerConfig::CreateSilent());
    TPushMessagesBenchmark(streams, window, FromString<int>(argv[3])).Run();
}
