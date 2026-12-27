#include <benchmark/benchmark.h>

#include <yt/yt/flow/library/cpp/companion/server/server.h>

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/runtime_context.h>
#include <yt/yt/flow/library/cpp/common/runtime_init_context.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/state_client.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/companion/client/batch_codec.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_proxy.h>
#include <yt/yt/flow/library/cpp/companion/client/state_codec.h>

#include <yt/yt/flow/library/cpp/computation/simple_external_state_manager.h>

#include <yt/yt/flow/library/cpp/process_function/testing/entity_builders.h>

#include <yt/yt/core/bus/tcp/client.h>
#include <yt/yt/core/bus/tcp/config.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/rpc/bus/channel.h>

#include <yt/yt/core/rpc/message.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/testing/common/network.h>

#include <util/folder/tempdir.h>

#include <util/generic/map.h>

#include <util/system/env.h>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

struct TBenchmarkParameters
    : public NYTree::TYsonStruct
{
    int StateCount = 0;
    int PayloadSize = 0;
    bool EmitMessages = false;

    REGISTER_YSON_STRUCT(TBenchmarkParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("state_count", &TThis::StateCount).Default(0);
        registrar.Parameter("payload_size", &TThis::PayloadSize).Default(0);
        registrar.Parameter("emit_messages", &TThis::EmitMessages).Default(false);
    }
};

//! Updates internal and external state and optionally echoes messages.
class TBenchmarkFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& context) override
    {
        auto parameters = context->GetParameters<TBenchmarkParameters>();
        Payload_.assign(parameters->PayloadSize, 'y');
        EmitMessages_ = parameters->EmitMessages;
        Internal_.resize(parameters->StateCount);
        External_.resize(parameters->StateCount);
        Joined_.resize(parameters->StateCount);
        for (int index = 0; index < parameters->StateCount; ++index) {
            const TStateName name(Format("state_%v", index));
            context->InitClient(Internal_[index], name);
            context->InitExternalStateClient(External_[index], name);
            context->InitExternalStateClient(Joined_[index], TStateName(Format("joined_%v", index)));
        }
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        if (EmitMessages_) {
            output->AddMessage(context->ConvertToOutputMessage(*message));
        }

        for (int index = 0; index < std::ssize(Internal_); ++index) {
            ++*Internal_[index].GetState(message);
            auto external = External_[index].GetState(message->Key);
            external->SetColumnValue("key", GetColumnValue<ui64>(*message, "key"));
            external->SetColumnValue("payload", Payload_);
            auto joined = Joined_[index].GetState(message->Key);
            benchmark::DoNotOptimize(joined);
        }
    }

private:
    std::string Payload_;
    bool EmitMessages_ = false;
    std::vector<TMutableStateKeyClient<i64>> Internal_;
    std::vector<TMutableStateKeyClient<TSimpleExternalState>> External_;
    std::vector<TJoinedStateKeyClient<TSimpleExternalState>> Joined_;
};

namespace {

using namespace NYTree;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

//! Keeps one exporter alive across benchmark calibration and repetitions.
class TBenchmarkServer
{
public:
    TBenchmarkServer()
    {
        auto config = New<NCompanion::TCompanionExecutionConfig>();
        if (UseTcp_) {
            config->Port = Port_;
        } else {
            config->UnixDomainSocketPath = SocketPath_;
        }
        config->ClusterUrl = "benchmark";
        config->PipelinePath = "//benchmark";
        config->MonitoringPort = MonitoringPort_;
        TPipeline pipeline;
        pipeline.AddTransform<TBenchmarkFunction, TBenchmarkParameters>("benchmark");
        Server_ = New<TCompanionServer>(config, pipeline);
        Server_->Start();
    }

    ~TBenchmarkServer()
    {
        Server_->Stop();
    }

    NCompanion::TCompanionProxy CreateProxy() const
    {
        if (!UseTcp_) {
            return NCompanion::CreateUnixSocketCompanionProxy(SocketPath_);
        }
        // The client and server share a process. Force the loopback socket path.
        auto config = NBus::NTcp::TBusClientConfig::CreateTcp(Format("localhost:%v", static_cast<int>(Port_)));
        config->EnableLocalBypass = false;
        return NCompanion::TCompanionProxy(NRpc::NBus::CreateBusChannel(NBus::NTcp::CreateBusClient(std::move(config))));
    }

private:
    const bool UseTcp_ = GetEnv("YT_FLOW_BENCHMARK_TCP") == "1";
    const ::NTesting::TPortHolder Port_ = ::NTesting::GetFreePort();
    TTempDir SocketDirectory_;
    const std::string SocketPath_ = (SocketDirectory_.Path() / "rpc.sock").GetPath();
    const ::NTesting::TPortHolder MonitoringPort_ = ::NTesting::GetFreePort();
    TCompanionServerPtr Server_;
};

//! Includes request serialization from messages and pre-encoded external state values.
//! Each benchmark thread uses its own client channel.
void BM_ProcessBatch(benchmark::State& state)
{
    int messageCount = static_cast<int>(state.range(0));
    int stateCount = static_cast<int>(state.range(1));
    int payloadSize = static_cast<int>(state.range(2));
    bool emitMessages = state.range(3) != 0;
    static TBenchmarkServer server;
    auto proxy = server.CreateProxy();

    auto schema = ConvertTo<NTableClient::TTableSchemaPtr>(NYson::TYsonStringBuf(
        "[{name=key;type=uint64};{name=payload;type=string}]"));
    auto streamSpec = New<TStreamSpec>();
    streamSpec->Schema = schema;
    THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> streamMap;
    streamMap[TStreamId("input")][TStreamSpecId(1)] = streamSpec;
    auto streamSpecs = New<TStreamSpecs>(streamMap);

    const auto jobId = TJobId(TGuid::Create());
    auto put = proxy.PutJob();
    ToProto(put->mutable_request_id(), TGuid::Create());
    ToProto(put->mutable_job_id(), jobId);
    put->set_computation_id("benchmark");
    auto spec = New<TComputationSpec>();
    spec->ComputationClassName = "NYT::NFlow::NCompanion::TTransformCompanionComputation";
    spec->ProcessingFunction = TypeName<TBenchmarkFunction>();
    spec->GroupBySchema = NTesting::DefaultTestKeySchema();
    spec->InputStreamIds = {TStreamId("input")};
    auto parameters = New<TBenchmarkParameters>();
    parameters->StateCount = stateCount;
    parameters->PayloadSize = payloadSize;
    parameters->EmitMessages = emitMessages;
    spec->ProcessingFunctionParameters = ConvertTo<IMapNodePtr>(parameters);
    std::vector<TStateName> internalNames;
    for (int index = 0; index < stateCount; ++index) {
        TStateName name(Format("state_%v", index));
        internalNames.push_back(name);
        spec->ExternalStateManagers[name] = New<TExternalStateManagerSpec>();
        spec->ExternalStateJoiners[TStateName(Format("joined_%v", index))] = New<TExternalStateJoinerSpec>();
    }
    spec->Parameters = BuildYsonNodeFluently()
        .BeginMap()
        .Item("internal_states")
        .Value(internalNames)
        .EndMap()
        ->AsMap();
    put->mutable_job_info()->set_spec(ToProto(NYson::ConvertToYsonString(spec)));
    put->mutable_job_info()->set_dynamic_spec("{}");
    auto* stream = put->mutable_job_info()->add_streams();
    stream->set_stream_id("input");
    stream->set_stream_spec_id(1);
    stream->set_schema(ToProto(NYson::ConvertToYsonString(schema)));
    if (emitMessages) {
        spec->OutputStreamIds = {TStreamId("output")};
        auto* outputStream = put->mutable_job_info()->add_streams();
        outputStream->set_stream_id("output");
        outputStream->set_stream_spec_id(2);
        outputStream->set_schema(ToProto(NYson::ConvertToYsonString(schema)));
        put->mutable_job_info()->set_spec(ToProto(NYson::ConvertToYsonString(spec)));
    }
    YT_VERIFY(put->Invoke().BlockingGet().ValueOrThrow()->status() == NProto::NCompanion::RS_OK);
    auto removeJob = Finally([&] {
        auto request = proxy.RemoveJob();
        ToProto(request->mutable_request_id(), TGuid::Create());
        ToProto(request->mutable_job_id(), jobId);
        NConcurrency::WaitFor(request->Invoke()).ThrowOnError();
    });

    std::vector<TInputMessageConstPtr> messages;
    std::vector<NCompanion::TStateHolder<TSharedRef>> states;
    std::string payload(payloadSize, 'x');
    for (int index = 0; index < messageCount; ++index) {
        auto message = NTesting::MakeTestMessage(TStreamId("input"), MakeKey(ui64(index)), schema, [&] (TMessageBuilder& builder) {
            builder.SetMessageId(TMessageId(Format("message_%v", index)));
            builder.Payload().Set(ui64(index), "key");
            builder.Payload().Set(payload, "payload");
        });
        messages.push_back(std::move(message));
    }
    for (int index = 0; index < stateCount; ++index) {
        for (auto prefix : {"state", "joined"}) {
            auto& holder = states.emplace_back();
            holder.StateName = TStateName(Format("%v_%v", prefix, index));
            holder.Schema = schema;
            for (const auto& message : messages) {
                holder.StateItems.push_back({
                    .Key = message->Key,
                    .State = TSharedRef::FromString(ToProto<TProtobufString>(message->Payload)),
                });
            }
        }
    }

    auto makeRequest = [&] {
        auto request = proxy.ProcessBatch();
        ToProto(request->mutable_request_id(), TGuid::Create());
        ToProto(request->mutable_job_id(), jobId);
        request->set_computation_id("benchmark");
        NCompanion::TBatchAttachmentBuilder attachments(&request->Attachments());
        request->mutable_messages()->Reserve(messageCount);
        for (const auto& message : messages) {
            auto* target = request->add_messages();
            attachments.EncodeMessage(target->mutable_message(), *message, streamSpecs, target->mutable_payload_attachment());
            ToProto(target->mutable_key(), message->Key);
        }

        for (int index = 0; index < stateCount; ++index) {
            request->add_internal_states()->set_name(ToProto<TProtobufString>(internalNames[index]));
            NCompanion::SerializeStateHolder(request->add_external_states(), &attachments, states[2 * index], NCompanion::EStateDirection::Request);
            NCompanion::SerializeStateHolder(request->add_joined_external_states(), &attachments, states[2 * index + 1], NCompanion::EStateDirection::Request);
        }

        attachments.Finish();
        return request;
    };

    auto invoke = [&] {
        auto request = makeRequest();
        auto response = request->Invoke().BlockingGet().ValueOrThrow();
        YT_VERIFY(response->status() == NProto::NCompanion::RS_OK);
        return response;
    };
    for (int index = 0; index < 3; ++index) {
        invoke();
    }

    const auto responseSize = [&] {
        auto warmResponse = invoke();
        YT_VERIFY(warmResponse->data().internal_states_size() == stateCount);
        YT_VERIFY(warmResponse->data().external_states_size() == stateCount);

        state.counters["response_parts"] = benchmark::Counter(warmResponse->Attachments().size(), benchmark::Counter::kAvgThreads);
        auto responseMessage = warmResponse->GetResponseMessage();
        return NRpc::GetMessageBodySize(responseMessage) + NRpc::GetTotalMessageAttachmentSize(responseMessage);
    }();
    for (auto _ : state) {
        auto response = invoke();
        benchmark::DoNotOptimize(response);
    }

    auto request = makeRequest();
    state.counters["request_parts"] = benchmark::Counter(request->Attachments().size(), benchmark::Counter::kAvgThreads);
    auto requestSize = request->ByteSizeLong();
    for (const auto& attachment : request->Attachments()) {
        requestSize += attachment.Size();
    }

    state.SetItemsProcessed(state.iterations() * messageCount);
    state.SetBytesProcessed(state.iterations() * requestSize);
    state.counters["request_bytes"] = benchmark::Counter(requestSize, benchmark::Counter::kAvgThreads);
    state.counters["response_bytes"] = benchmark::Counter(responseSize, benchmark::Counter::kAvgThreads);
}

BENCHMARK(BM_ProcessBatch)
    ->Args({0, 0, 0, 0})
    ->Args({100, 0, 128, 0})
    ->Args({128, 16, 16, 0})
    ->Args({128, 16, 64, 0})
    ->Args({128, 16, 512, 0})
    ->Args({128, 16, 4_KB, 0})
    ->Args({110, 0, 1_MB, 1})
    ->Threads(1)
    ->Threads(2)
    ->MeasureProcessCPUTime()
    ->UseRealTime();

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanionServer
