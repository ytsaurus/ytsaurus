#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/companion/server/server.h>

#include <yt/yt/flow/library/cpp/common/external_metrics_reporter.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_throttler_factory.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/process_function_graph.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/runtime_context.h>
#include <yt/yt/flow/library/cpp/common/runtime_init_context.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/state_client.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/companion/client/batch_callbacks.h>
#include <yt/yt/flow/library/cpp/companion/client/batch_codec.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_client_detail.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_proxy.h>

#include <yt/yt/flow/library/cpp/process_function/testing/entity_builders.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/current_invoker.h>
#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/core/bus/tcp/client.h>
#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/thread_pool_poller.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/http/client.h>
#include <yt/yt/core/http/config.h>
#include <yt/yt/core/http/http.h>
#include <yt/yt/core/http/server.h>

#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/channel.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/rpc/bus/channel.h>
#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/testing/common/network.h>

#include <atomic>
#include <limits>

#include <util/folder/tempdir.h>

#include <util/generic/map.h>
#include <util/string/subst.h>
#include <util/system/datetime.h>
#include <util/system/getpid.h>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

//! Emits every input message converted to the output stream.
class TUnittestPassthroughFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        output->AddMessage(context->ConvertToOutputMessage(*message));
    }
};

//! Counts messages per key in the internal state |counter| and emits the count.
class TUnittestCountingFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitClient(Counter_, "counter");
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto state = Counter_.GetState(message);
        *state += 1;

        auto builder = context->MakeOutputMessageBuilder(std::nullopt);
        builder.SetMessageId(TMessageId(Format("out-%v", message->MessageId)));
        builder.SetSystemTimestamp(message->SystemTimestamp);
        builder.SetAlignmentTimestamp(message->AlignmentTimestamp);
        builder.Payload().Set(static_cast<ui64>(*state), "key");
        output->AddMessage(builder.Finish());
    }

private:
    TMutableStateKeyClient<i64> Counter_;
};

class TUnittestLargeStateFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitClient(State_, "counter");
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        *State_.GetState(message) = std::string(2048, 'x');
    }

private:
    TMutableStateKeyClient<std::string> State_;
};

//! Burns a few milliseconds of CPU; used to test the cpu_time_ns metric.
class TUnittestBusyFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        auto start = ThreadCPUTime();
        volatile ui64 sink = 0;
        // ~2ms of thread CPU (ThreadCPUTime is in microseconds).
        while (ThreadCPUTime() - start < 2000) {
            for (int i = 0; i < 1000; ++i) {
                sink += i;
            }
        }
    }
};

//! Sync functions cannot run out of process; used to test the rejection path.
class TUnittestSyncFunction
    : public IProcessFunction
    , public ISyncProcessFunction
{
public:
    void Sync(
        const IRetryableTransactionPtr& /*transaction*/,
        const IRuntimeContextPtr& /*context*/) override
    { }
};

//! Static parameters of TUnittestOffsetFunction: the offset added to every key.
struct TUnittestOffsetParameters
    : public NYTree::TYsonStruct
{
    ui64 Offset = 0;

    REGISTER_YSON_STRUCT(TUnittestOffsetParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("offset", &TThis::Offset)
            .Default(0);
    }
};

//! Reads its static parameters in Init and emits every key shifted by the offset.
class TUnittestOffsetFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        Parameters_ = initContext->GetParameters<TUnittestOffsetParameters>();
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto builder = context->MakeOutputMessageBuilder(std::nullopt);
        builder.SetMessageId(TMessageId(Format("out-%v", message->MessageId)));
        builder.SetSystemTimestamp(message->SystemTimestamp);
        builder.SetAlignmentTimestamp(message->AlignmentTimestamp);
        EXPECT_EQ(context->GetParameters<TUnittestOffsetParameters>(), Parameters_);
        builder.Payload().Set(GetColumnValue<ui64>(*message, 0) + context->GetParameters<TUnittestOffsetParameters>()->Offset, "key");
        output->AddMessage(builder.Finish());
    }

private:
    TIntrusivePtr<TUnittestOffsetParameters> Parameters_;
};

class TUnittestReconfigureFunction
    : public IProcessFunction
{
public:
    static inline std::atomic<int> InitCount = 0;

    void Init(const IRuntimeInitContextPtr& /*initContext*/) override
    {
        ++InitCount;
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto builder = context->MakeOutputMessageBuilder(std::nullopt);
        builder.SetMessageId(TMessageId(Format("out-%v", message->MessageId)));
        builder.SetSystemTimestamp(message->SystemTimestamp);
        builder.SetAlignmentTimestamp(message->AlignmentTimestamp);
        builder.Payload().Set(context->GetDynamicParameters<TUnittestOffsetParameters>()->Offset + ++MessageCount_, "key");
        output->AddMessage(builder.Finish());
    }

private:
    ui64 MessageCount_ = 0;
};

//! Registered without a parameters type but asks for a typed one; used to test the mismatch path.
class TUnittestMismatchedParametersFunction
    : public TUnittestOffsetFunction
{ };

class TUnittestContextConstructorFunction
    : public IProcessFunction
{
public:
    explicit TUnittestContextConstructorFunction(const TProcessFunctionContextPtr& context)
    {
        Y_UNUSED(context->Logger);
        SawStatusProfiler = context->StatusProfiler != nullptr;
        SawEnabledProfiler = context->InitContext->GetProfiler().IsEnabled();
        try {
            Y_UNUSED(context->InitContext->GetPartitionId());
        } catch (const std::exception&) {
            SawNoPartition = true;
        }
        SawNullClientsCache = !context->ClientsCache;
        SawSerializedInvoker = context->Invoker && context->Invoker->IsSerialized();
        SawNullPrimaryClient = !context->RetryableClient;
        SawComputationSpec = context->ComputationSpec &&
            context->ComputationSpec->ProcessingFunction ==
                "NYT::NFlow::NCompanionServer::TUnittestContextConstructorFunction";
        ConstructorContext = context;
        ++ConstructionCount;
    }

    void Init(const IRuntimeInitContextPtr& context) override
    {
        SawSameInitContext = context == ConstructorContext->InitContext;

        auto invoker = ConstructorContext->Invoker;
        THROW_ERROR_EXCEPTION_UNLESS(invoker, "Missing companion process function invoker");
        auto callback = BIND([invoker] {
            return GetCurrentInvoker() == invoker;
        })
            .AsyncVia(invoker)
            .Run();
        RanOnContextInvoker = NConcurrency::WaitFor(callback.WithTimeout(TDuration::Seconds(5))).ValueOrThrow();
        ++InitCount;
    }

    static int ConstructionCount;
    static int InitCount;
    static bool SawStatusProfiler;
    static bool SawEnabledProfiler;
    static bool SawNoPartition;
    static bool SawNullClientsCache;
    static bool SawSerializedInvoker;
    static bool RanOnContextInvoker;
    static bool SawNullPrimaryClient;
    static bool SawComputationSpec;
    static bool SawSameInitContext;

private:
    TProcessFunctionContextPtr ConstructorContext;
};

int TUnittestContextConstructorFunction::ConstructionCount = 0;
int TUnittestContextConstructorFunction::InitCount = 0;
bool TUnittestContextConstructorFunction::SawStatusProfiler = false;
bool TUnittestContextConstructorFunction::SawEnabledProfiler = false;
bool TUnittestContextConstructorFunction::SawNoPartition = false;
bool TUnittestContextConstructorFunction::SawNullClientsCache = false;
bool TUnittestContextConstructorFunction::SawSerializedInvoker = false;
bool TUnittestContextConstructorFunction::RanOnContextInvoker = false;
bool TUnittestContextConstructorFunction::SawNullPrimaryClient = false;
bool TUnittestContextConstructorFunction::SawComputationSpec = false;
bool TUnittestContextConstructorFunction::SawSameInitContext = false;

//! Records the partition and the epoch state the worker sent.
class TUnittestEpochProbeFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        PartitionId = initContext->GetPartitionId();
    }

    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& context) override
    {
        CurrentTimestamp = context->GetCurrentTimestamp();
        EpochUniqueSeqNo = context->GetEpochUniqueSeqNo();
        WatermarkState = context->GetEpochWatermarkState();
    }

    static std::optional<TPartitionId> PartitionId;
    static std::optional<TSystemTimestamp> CurrentTimestamp;
    static std::optional<TUniqueSeqNo> EpochUniqueSeqNo;
    static TWatermarkStatePtr WatermarkState;
};

std::optional<TPartitionId> TUnittestEpochProbeFunction::PartitionId;
std::optional<TSystemTimestamp> TUnittestEpochProbeFunction::CurrentTimestamp;
std::optional<TUniqueSeqNo> TUnittestEpochProbeFunction::EpochUniqueSeqNo;
TWatermarkStatePtr TUnittestEpochProbeFunction::WatermarkState;

class TUnittestClientConstructorFunction
    : public IProcessFunction
{
public:
    explicit TUnittestClientConstructorFunction(const TProcessFunctionContextPtr& context)
    {
        THROW_ERROR_EXCEPTION_UNLESS(
            context->ClientsCache && context->Invoker && context->RetryableClient,
            "YT client infrastructure is not available in this companion process");
    }
};

struct TUnittestHttpParameters
    : public NYTree::TYsonStruct
{
    std::string Url;

    REGISTER_YSON_STRUCT(TUnittestHttpParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("url", &TThis::Url);
    }
};

class TUnittestHttpFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        Client_ = initContext->GetHttpClient();
        Url_ = initContext->GetParameters<TUnittestHttpParameters>()->Url;
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto rsp = NConcurrency::WaitFor(Client_->Get(Url_)).ValueOrThrow();

        auto builder = context->MakeOutputMessageBuilder(std::nullopt);
        builder.SetMessageId(TMessageId(Format("out-%v", message->MessageId)));
        builder.SetSystemTimestamp(message->SystemTimestamp);
        builder.SetAlignmentTimestamp(message->AlignmentTimestamp);
        builder.Payload().Set(static_cast<ui64>(rsp->GetStatusCode()), "key");
        output->AddMessage(builder.Finish());
    }

private:
    NHttp::IClientPtr Client_;
    std::string Url_;
};

class TUnittestThrottlerFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        const auto throttlerId = TThrottlerId("api");
        const auto key = GetColumnValue<ui64>(*message, 0);
        if (key == 1) {
            Handle_ = context->GetThrottlerOrThrow(throttlerId);
            EXPECT_FALSE(Handle_->TryAcquire(8));
            EXPECT_EQ(Handle_->TryAcquireAvailable(8), 3);
            Handle_->Acquire(5);
            Handle_->Release(1);
            EXPECT_TRUE(Handle_->IsOverdraft());
            EXPECT_EQ(Handle_->GetAvailable(), -4);
            EXPECT_EQ(Handle_->GetEstimatedOverdraftDuration(), TDuration::Max());

            constexpr i64 MaxAmount = std::numeric_limits<ui32>::max();
            for (auto amount : {i64{-1}, MaxAmount + 1, std::numeric_limits<i64>::max()}) {
                EXPECT_THROW_WITH_SUBSTRING(Handle_->TryAcquire(amount), "Quota amount");
                EXPECT_THROW_WITH_SUBSTRING(Handle_->TryAcquireAvailable(amount), "Quota amount");
                EXPECT_THROW_WITH_SUBSTRING(Handle_->Acquire(amount), "Quota amount");
                EXPECT_THROW_WITH_SUBSTRING(Handle_->Release(amount), "Quota amount");
                auto rejected = Handle_->Throttle(amount);
                EXPECT_TRUE(rejected.IsSet());
                EXPECT_THAT(ToString(NConcurrency::WaitFor(rejected)), testing::HasSubstr("Quota amount"));
            }
            for (auto amount : {i64{0}, MaxAmount}) {
                EXPECT_TRUE(Handle_->TryAcquire(amount));
                EXPECT_EQ(Handle_->TryAcquireAvailable(amount), amount);
                Handle_->Acquire(amount);
                Handle_->Release(amount);
                NConcurrency::WaitFor(Handle_->Throttle(amount))
                    .ThrowOnError();
            }
            EXPECT_THROW_WITH_SUBSTRING(Handle_->Release(99), "lost response");
            EXPECT_THROW_WITH_SUBSTRING(context->TryGetThrottler("error"), "lookup failed");
            EXPECT_THROW_WITH_SUBSTRING(context->TryGetThrottler(TThrottlerId(std::string(4097, 'x'))), "too long");

            auto futureAdmitted = Handle_->Throttle(7);
            auto futurePending = Handle_->Throttle(9);
            EXPECT_FALSE(futureAdmitted.IsSet());
            // The worker handles this query before admitting either request.
            EXPECT_EQ(Handle_->GetQueueTotalAmount(), 16);
            EXPECT_TRUE(futurePending.Cancel(TError("Caller canceled")));
            auto canceled = NConcurrency::WaitFor(futurePending);
            EXPECT_TRUE(canceled.FindMatching(NYT::EErrorCode::Canceled)) << ToString(canceled);
            NConcurrency::WaitFor(futureAdmitted)
                .ThrowOnError();
        } else if (key == 6) {
            Handle_ = context->GetThrottlerOrThrow(throttlerId);
            std::vector<TFuture<void>> calls;
            constexpr int CallCount = NCompanion::MaxCallbackCount;
            for (int index = 0; index < CallCount; ++index) {
                calls.push_back(Handle_->Throttle(7));
                EXPECT_FALSE(calls.back().IsSet());
            }
            auto futureExtra = Handle_->Throttle(7);
            ASSERT_TRUE(futureExtra.IsSet());
            EXPECT_THROW_WITH_SUBSTRING(
                NConcurrency::WaitFor(futureExtra)
                    .ThrowOnError(),
                "Too many active callbacks");
        } else if (key == 4 || key == 5 || key == 7 || key == 8) {
            Handle_ = context->GetThrottlerOrThrow(throttlerId);
            auto future = Handle_->Throttle(7);
            if (key == 4) {
                NConcurrency::WaitFor(future)
                    .ThrowOnError();
            } else if (key == 7) {
                // Only this case waits for the worker to see the throttle before throwing.
                EXPECT_EQ(Handle_->GetQueueTotalAmount(), 16);
            }
            if (key == 7 || key == 8) {
                THROW_ERROR_EXCEPTION("User failure with pending throttle");
            }
        } else if (key == 2) {
            ASSERT_TRUE(Handle_);
            EXPECT_FALSE(context->TryGetThrottler(throttlerId));
            EXPECT_THROW_WITH_SUBSTRING(context->GetThrottlerOrThrow(throttlerId), "not configured");
            EXPECT_THROW(Handle_->GetAvailable(), TErrorException);
            EXPECT_FALSE(NConcurrency::WaitFor(Handle_->Throttle(1)).IsOK());
        } else {
            ASSERT_TRUE(Handle_);
            EXPECT_TRUE(context->TryGetThrottler(throttlerId));
            EXPECT_EQ(Handle_->GetAvailable(), 42);
        }
        output->AddMessage(context->ConvertToOutputMessage(*message));
    }

private:
    NConcurrency::IThroughputThrottlerPtr Handle_;
};

YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestThrottlerFunction);

// The passthrough function is registered through the typed pipeline API in the
// fixture; the extra spec-selectable functions keep using the macro.
YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestCountingFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestLargeStateFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestOffsetFunction, TUnittestOffsetParameters);
YT_FLOW_DEFINE_PROCESS_FUNCTION(
    TUnittestReconfigureFunction,
    TUnittestOffsetParameters,
    TUnittestOffsetParameters);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestMismatchedParametersFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestHttpFunction, TUnittestHttpParameters);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestBusyFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestSyncFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestContextConstructorFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestClientConstructorFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TUnittestEpochProbeFunction);

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NYTree;

using NYT::FromProto;
using NYT::ToProto;

constexpr TStringBuf KeySchemaYson = R"([{name = "key"; type = "uint64"}])";

class TProcessBatchTest
    : public ::testing::Test
{
protected:
    const size_t MaxBatchRpcSize_;
    TTempDir SocketDirectory_;
    const std::string SocketPath_ = (SocketDirectory_.Path() / "rpc.sock").GetPath();
    TCompanionServerPtr Server_;
    std::optional<NCompanion::TCompanionProxy> Proxy_;

    NTableClient::TTableSchemaPtr Schema_ = NTesting::DefaultTestKeySchema();
    //! A distinct schema object: TStreamSpecs requires unique schema pointers per stream.
    NTableClient::TTableSchemaPtr OutputSchema_ = New<NTableClient::TTableSchema>(Schema_->Columns());
    TStreamSpecsPtr StreamSpecs_;
    TJobId JobId_ = TJobId(TGuid::Create());

    explicit TProcessBatchTest(size_t maxBatchRpcSize = NCompanion::MaxCompanionBatchRpcSize)
        : MaxBatchRpcSize_(maxBatchRpcSize)
    { }

    void SetUp() override
    {
        StartServer();

        THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> streamSpecMap;
        for (const auto& [streamId, specId, schema] : {
                std::tuple{TStreamId("input"), TStreamSpecId(1), Schema_},
                std::tuple{TStreamId("output"), TStreamSpecId(2), OutputSchema_}})
        {
            auto streamSpec = New<TStreamSpec>();
            streamSpec->Schema = schema;
            streamSpecMap[streamId][specId] = std::move(streamSpec);
        }
        StreamSpecs_ = New<TStreamSpecs>(streamSpecMap);
    }

    void StartServer()
    {
        auto config = New<NCompanion::TCompanionExecutionConfig>();
        config->UnixDomainSocketPath = SocketPath_;

        TPipeline pipeline;
        pipeline.AddTransform<TUnittestPassthroughFunction>("my_computation");

        Server_ = New<TCompanionServer>(config, pipeline, nullptr, MaxBatchRpcSize_);
        Server_->Start();
        Proxy_.emplace(NCompanion::CreateUnixSocketCompanionProxy(SocketPath_));
    }

    void TearDown() override
    {
        Server_->Stop();
    }

    std::string BuildSpecYson(
        const std::string& functionName,
        const std::string& processingFunctionParametersYson)
    {
        return Format(R"({
                computation_class_name = "NYT::NFlow::NCompanion::TTransformCompanionComputation";
                processing_function = %Qv;
                processing_function_parameters = %v;
                group_by_schema = %v;
                input_stream_ids = ["input"];
                output_stream_ids = ["output"];
                parameters = {internal_states = ["counter"]};
            })",
            functionName,
            processingFunctionParametersYson,
            KeySchemaYson);
    }

    void FillJobInfo(
        NProto::NCompanion::TJobInfo* jobInfo,
        const std::string& functionName,
        const std::string& processingFunctionParametersYson)
    {
        jobInfo->set_spec(BuildSpecYson(functionName, processingFunctionParametersYson));
        jobInfo->set_dynamic_spec("{}");
        for (const auto& [streamId, specId, schema] : {
                std::tuple{TStreamId("input"), TStreamSpecId(1), Schema_},
                std::tuple{TStreamId("output"), TStreamSpecId(2), OutputSchema_}})
        {
            auto* stream = jobInfo->add_streams();
            stream->set_stream_id(ToProto<TProtobufString>(streamId));
            stream->set_stream_spec_id(specId.Underlying());
            stream->set_schema(ToProto(NYson::ConvertToYsonString(schema)));
        }
    }

    auto BuildRequest(
        const std::optional<std::string>& functionName,
        const std::string& processingFunctionParametersYson = "{}")
    {
        auto req = Proxy_->ProcessBatch();
        ToProto(req->mutable_request_id(), TGuid::Create());
        ToProto(req->mutable_job_id(), JobId_);
        req->set_computation_id("my_computation");
        if (functionName) {
            FillJobInfo(req->mutable_job_info(), *functionName, processingFunctionParametersYson);
        }
        return req;
    }

    void AddMessage(auto& req, ui64 keyValue, const std::string& messageId)
    {
        auto message = NTesting::MakeTestMessage(
            TStreamId("input"),
            MakeKey(keyValue),
            Schema_,
            [&] (TMessageBuilder& builder) {
                builder.SetMessageId(TMessageId(messageId));
                builder.Payload().Set(keyValue, "key");
            });
        auto* protoMessage = req->add_messages();
        auto* wireMessage = protoMessage->mutable_message();
        ToProto(wireMessage, *message, StreamSpecs_);
        NCompanion::MoveMessagePayloadToAttachment(
            wireMessage,
            &req->Attachments(),
            protoMessage->mutable_payload_attachment());
        ToProto(protoMessage->mutable_key(), message->Key);
    }
};

TMessage DecodeOutputMessage(const NCompanion::TCompanionProxy::TRspProcessBatchPtr& response, const TStreamSpecsPtr& specs)
{
    const auto& group = response->data().output(0);
    return NCompanion::DecodeBatchMessage(
        group.messages(0),
        specs,
        response->Attachments(),
        &group.message_payload_attachments(0));
}

class TProcessBatchSizeLimitTest
    : public TProcessBatchTest
{
public:
    TProcessBatchSizeLimitTest()
        : TProcessBatchTest(/*maxBatchRpcSize*/ 4096)
    { }
};

TEST_F(TProcessBatchSizeLimitTest, ServiceRejectsOversizedResponse)
{
    auto request = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestLargeStateFunction");
    AddMessage(request, 1, "m1");
    AddMessage(request, 2, "m2");
    ASSERT_NO_THROW(NCompanion::ValidateCompanionBatchRpcSize(
        request->ByteSizeLong(),
        request->Attachments(),
        MaxBatchRpcSize_));

    auto result = NConcurrency::WaitFor(request->Invoke());
    EXPECT_TRUE(result.FindMatching(EErrorCode::CompanionBatchTooLarge)) << Format("%v", result);
}

TEST_F(TProcessBatchTest, UnusedCallbackStream)
{
    for (bool restore : {false, true}) {
        auto request = Proxy_->ProcessBatchWithCallbacks();
        ASSERT_TRUE(request->IsStreamingEnabled());
        ASSERT_FALSE(Proxy_->ProcessBatch()->IsStreamingEnabled());
        request->SetTimeout(TDuration::Seconds(5));
        ToProto(request->mutable_request_id(), TGuid::Create());
        ToProto(request->mutable_job_id(), JobId_);
        request->set_computation_id("my_computation");
        if (restore) {
            FillJobInfo(request->mutable_job_info(), TypeName<TUnittestPassthroughFunction>(), "{}");
        }
        AddMessage(request, 42, "msg");
        auto futureReply = request->Invoke();
        auto futureCommand = request->GetResponseAttachmentsStream()->Read();
        NConcurrency::WaitFor(AnySet(std::vector{futureCommand.AsVoid(), futureReply.AsVoid()}, {.CancelInputOnShortcut = false}))
            .ThrowOnError();
        auto response = NConcurrency::WaitFor(futureReply)
            .ValueOrThrow();
        EXPECT_FALSE(futureCommand.IsSet());
        EXPECT_EQ(response->status(), restore ? NProto::NCompanion::RS_OK : NProto::NCompanion::RS_JOB_NOT_FOUND);
        if (restore) {
            EXPECT_EQ(GetColumnValue<ui64>(DecodeOutputMessage(response, StreamSpecs_), 0), 42u);
        }
    }
}

TEST_F(TProcessBatchTest, JobNotFoundThenHealed)
{
    {
        auto rsp = BuildRequest(std::nullopt)->Invoke().BlockingGet().ValueOrThrow();
        EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_JOB_NOT_FOUND);
    }

    {
        auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestPassthroughFunction");
        AddMessage(req, 7, "m1");
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        ASSERT_EQ(rsp->status(), NProto::NCompanion::RS_OK);

        ASSERT_EQ(rsp->data().output_size(), 1);
        const auto& group = rsp->data().output(0);
        ASSERT_EQ(group.parent_ids_size(), 1);
        EXPECT_EQ(group.parent_ids(0), "m1");
        ASSERT_EQ(group.messages_size(), 1);
        ASSERT_EQ(group.message_payload_attachments_size(), 1);
        EXPECT_TRUE(group.messages(0).payload().empty());
        auto message = DecodeOutputMessage(rsp, StreamSpecs_);
        EXPECT_EQ(message.StreamId, TStreamId("output"));
        EXPECT_EQ(GetColumnValue<ui64>(message, 0), ui64{7});
    }

    {
        // The job is now cached; no job info needed.
        auto req = BuildRequest(std::nullopt);
        AddMessage(req, 8, "m2");
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
        EXPECT_EQ(rsp->data().output_size(), 1);
    }
}

class TTestThrottler
    : public NConcurrency::IThroughputThrottler
{
public:
    const TPromise<void> Requested = NewPromise<void>();
    std::vector<TPromise<void>> Admissions;
    const TPromise<void> CancelableAdmission = NewPromise<void>();
    std::atomic<int> Releases = 0;
    std::atomic<int> AmbiguousReleases = 0;
    std::atomic<int> BoundaryCalls = 0;
    i64 Available = -4;

    TFuture<void> Throttle(i64 amount) override
    {
        if (IsBoundary(amount)) {
            return MakeFuture(TError());
        }
        if (amount == 9) {
            return CancelableAdmission.ToFuture();
        }
        EXPECT_EQ(amount, 7);
        Admissions.push_back(NewPromise<void>());
        Requested.TrySet();
        return Admissions.back().ToFuture();
    }

    bool TryAcquire(i64 amount) override
    {
        return IsBoundary(amount);
    }

    i64 TryAcquireAvailable(i64 amount) override
    {
        return IsBoundary(amount) ? amount : 3;
    }

    void Acquire(i64 amount) override
    {
        if (!IsBoundary(amount)) {
            EXPECT_EQ(amount, 5);
        }
    }

    void Release(i64 amount) override
    {
        ++Releases;
        if (amount == 99) {
            ++AmbiguousReleases;
            THROW_ERROR_EXCEPTION(NRpc::EErrorCode::Unavailable, "lost response");
        }
        if (!IsBoundary(amount)) {
            EXPECT_EQ(amount, 1);
        }
    }

    bool IsOverdraft() override
    {
        return true;
    }

    i64 GetQueueTotalAmount() const override
    {
        EXPECT_TRUE(Requested.IsSet());
        return 16;
    }

    TDuration GetEstimatedOverdraftDuration() const override
    {
        return TDuration::Max();
    }

    i64 GetAvailable() const override
    {
        return Available;
    }

private:
    bool IsBoundary(i64 amount)
    {
        if (amount == 0 || amount == std::numeric_limits<ui32>::max()) {
            ++BoundaryCalls;
            return true;
        }
        return false;
    }
};

class TTestJobFactory
    : public NDistributedThrottler::IJobThrottlerFactory
{
public:
    const TIntrusivePtr<TTestThrottler> Handle = New<TTestThrottler>();
    bool Removed = false;

    NConcurrency::IThroughputThrottlerPtr TryGetClient(std::string_view name) override
    {
        THROW_ERROR_EXCEPTION_IF(name == "error", "lookup failed");
        EXPECT_EQ(name, "api");
        return Removed ? nullptr : Handle;
    }

    NConcurrency::IThroughputThrottlerPtr GetClientOrThrow(std::string_view name) override
    {
        THROW_ERROR_EXCEPTION_IF(Removed, "Throttler removed");
        return TryGetClient(name);
    }

    void SetPriority(NDistributedThrottler::TPriority /*priority*/) override
    { }

    void SetQuotaClasses(THashMap<NDistributedThrottler::TThrottlerId, NDistributedThrottler::TQuotaClassId> /*classes*/) override
    { }
};

class TBatchCallbacksTest
    : public TProcessBatchTest
{
protected:
    const TIntrusivePtr<TTestJobFactory> Factory_ = New<TTestJobFactory>();
    const NConcurrency::TActionQueuePtr Queue_ = New<NConcurrency::TActionQueue>("Worker");
    const TPromise<void> Exit_ = NewPromise<void>();

    auto Execute(ui64 key, bool restore = false, TDuration timeout = TDuration::Seconds(10))
    {
        auto request = Proxy_->ProcessBatchWithCallbacks();
        request->SetTimeout(timeout);
        auto batch = BuildRequest(restore ? std::optional(TypeName<TUnittestThrottlerFunction>()) : std::nullopt);
        request->Swap(batch.Get());
        if (!restore) {
            NProto::NCompanion::TJobInfo info;
            FillJobInfo(&info, TypeName<TUnittestThrottlerFunction>(), "{}");
            *request->mutable_streams() = info.streams();
        }
        AddMessage(request, key, "m");
        NCompanion::TCompanionThrottlerAttempt attempt{
            .Factory = Factory_,
            .Deadline = TInstant::Now() + timeout,
            .SessionExit = Exit_.ToFuture(),
            .Cancellation = New<TCancelableContext>(),
        };
        return BIND([request, attempt] {
            auto guard = Finally([&] {
                attempt.Cancellation->Cancel(TError("Attempt ended"));
            });
            return NCompanion::InvokeBatchWithCallbacks(request, attempt)
                .ValueOrThrow();
        }).AsyncVia(Queue_->GetInvoker())
            .Run();
    }
};

TEST_F(TBatchCallbacksTest, ThrottlerHandleFollowsBatchAndSourceStreamOverride)
{
    auto service = Factory_->Handle;
    auto first = Execute(1, true);
    // Observe cancellation on the worker while the other request still holds the batch open.
    auto canceled = NConcurrency::WaitFor(service->CancelableAdmission.ToFuture()
            .ToUncancelable()
            .WithTimeout(TDuration::Seconds(5)));
    ASSERT_TRUE(canceled.FindMatching(NYT::EErrorCode::Canceled)) << ToString(canceled);
    ASSERT_FALSE(canceled.FindMatching(NYT::EErrorCode::Timeout)) << ToString(canceled);
    ASSERT_EQ(service->Admissions.size(), 1u);
    EXPECT_FALSE(service->Admissions.front().IsSet());
    EXPECT_FALSE(first.IsSet());
    auto info = Proxy_->CompanionInfo();
    info->SetTimeout(TDuration::Seconds(3));
    auto infoResponse = NConcurrency::WaitFor(info->Invoke())
        .ValueOrThrow();
    EXPECT_EQ(infoResponse->status(), NProto::NCompanion::RS_OK);
    ASSERT_TRUE(service->Admissions.front().TrySet());
    auto firstResponse = NConcurrency::WaitFor(first)
        .ValueOrThrow();
    EXPECT_EQ(firstResponse->data().output_size(), 1);
    EXPECT_EQ(service->AmbiguousReleases.load(), 1);
    EXPECT_EQ(service->BoundaryCalls.load(), 10);

    Factory_->Removed = true;
    auto removed = NConcurrency::WaitFor(Execute(2))
        .ValueOrThrow();
    EXPECT_EQ(removed->status(), NProto::NCompanion::RS_OK);

    auto empty = BuildRequest(std::nullopt);
    empty->SetTimeout(TDuration::Seconds(5));
    empty->set_no_throttlers(true);
    AddMessage(empty, 2, "empty");
    EXPECT_EQ(
        NConcurrency::WaitFor(empty->Invoke())
            .ValueOrThrow()
            ->status(),
        NProto::NCompanion::RS_OK);

    Factory_->Removed = false;
    service->Available = 42;
    auto restored = NConcurrency::WaitFor(Execute(3))
        .ValueOrThrow();
    EXPECT_EQ(restored->status(), NProto::NCompanion::RS_OK);

    auto legacy = BuildRequest(std::nullopt);
    legacy->SetTimeout(TDuration::Seconds(5));
    AddMessage(legacy, 3, "legacy");
    EXPECT_THROW_WITH_SUBSTRING(
        NConcurrency::WaitFor(legacy->Invoke())
            .ThrowOnError(),
        "does not support throttlers");
}

TSharedRef MakeTruncatedCallbackFrame()
{
    return TSharedRef::FromString(std::string("\x80"));
}

class TInvalidCommandService
    : public NRpc::TServiceBase
{
public:
    explicit TInvalidCommandService(IInvokerPtr invoker)
        : TServiceBase(std::move(invoker), NCompanion::TCompanionProxy::GetDescriptor(), NLogging::TLogger("RepeatedCall"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ProcessBatchWithCallbacks)
                .SetStreamingEnabled(true)
                .SetCancelable(true));
    }

private:
    DECLARE_RPC_SERVICE_METHOD_VIA_MESSAGES(
        NProto::NCompanion::TReqProcessBatch,
        NProto::NCompanion::TRspProcessBatch,
        ProcessBatchWithCallbacks)
    {
        using namespace NProto::NCompanion;
        TCallbackCommand command;
        command.set_call_id(1);
        auto* call = command.mutable_call()->mutable_throttler();
        call->set_throttler_id("api");
        call->set_operation(TO_RELEASE);
        call->set_amount(1);
        auto output = context->GetResponseAttachmentsStream();
        auto input = context->GetRequestAttachmentsStream();
        if (request->has_job_info()) {
            NConcurrency::WaitFor(output->Write(MakeTruncatedCallbackFrame()))
                .ThrowOnError();
            NConcurrency::WaitFor(input->Read())
                .ThrowOnError();
            context->Reply(TError("Worker accepted a truncated command"));
            return;
        }
        auto data = SerializeProtoToRef(command);
        NConcurrency::WaitFor(output->Write(data))
            .ThrowOnError();
        NConcurrency::WaitFor(input->Read())
            .ThrowOnError();
        // Replaying a completed id must not release another unit.
        NConcurrency::WaitFor(output->Write(data))
            .ThrowOnError();
        NConcurrency::WaitFor(input->Read())
            .ThrowOnError();
        context->Reply(TError("Worker accepted a duplicate"));
    }
};

TEST_F(TBatchCallbacksTest, RejectsRepeatedCallBeforeMutation)
{
    auto path = (SocketDirectory_.Path() / "repeat.sock").GetPath();
    auto server = NRpc::NBus::CreateBusServer(
        NBus::NTcp::CreateBusServer(NBus::NTcp::TBusServerConfig::CreateUds(path)));
    server->RegisterService(New<TInvalidCommandService>(Queue_->GetInvoker()));
    server->Start();
    Proxy_.emplace(NCompanion::CreateUnixSocketCompanionProxy(path));
    EXPECT_THROW_WITH_SUBSTRING(
        NConcurrency::WaitFor(Execute(1, true))
            .ThrowOnError(),
        "Invalid callback command");
    EXPECT_EQ(Factory_->Handle->Releases.load(), 0);
    EXPECT_THROW_WITH_SUBSTRING(
        NConcurrency::WaitFor(Execute(1))
            .ThrowOnError(),
        "repeated callback");
    EXPECT_EQ(Factory_->Handle->Releases.load(), 1);
    NConcurrency::WaitFor(server->Stop())
        .ThrowOnError();
    Proxy_.emplace(NCompanion::CreateUnixSocketCompanionProxy(SocketPath_));
    EXPECT_EQ(
        NConcurrency::WaitFor(Execute(5, true))
            .ValueOrThrow()
            ->status(),
        NProto::NCompanion::RS_OK);
}

TEST_F(TBatchCallbacksTest, InvalidResultFailsPendingLookup)
{
    using namespace NProto::NCompanion;
    for (int index = 0; index < 4; ++index) {
        auto request = Proxy_->ProcessBatchWithCallbacks();
        request->SetTimeout(TDuration::Seconds(5));
        auto batch = BuildRequest(TypeName<TUnittestThrottlerFunction>());
        request->Swap(batch.Get());
        AddMessage(request, 4, "lookup");
        auto futureReply = request->Invoke();
        auto frame = NConcurrency::WaitFor(request->GetResponseAttachmentsStream()->Read())
            .ValueOrThrow();
        TCallbackCommand command;
        ASSERT_TRUE(command.ParseFromArray(frame.Begin(), frame.Size()));
        ASSERT_EQ(command.call().throttler().operation(), TO_LOOKUP);
        TCallbackResult result;
        result.set_call_id(command.call_id());
        if (index == 0) {
            result.mutable_throttler();
        } else if (index == 1) {
            result.set_call_id(command.call_id() + 1);
            result.mutable_throttler()->set_bool_result(true);
        } else {
            NYT::ToProto(result.mutable_error(), TError());
        }
        auto payload = index == 3 ? MakeTruncatedCallbackFrame() : SerializeProtoToRef(result);
        NConcurrency::WaitFor(request->GetRequestAttachmentsStream()->Write(payload))
            .ThrowOnError();
        auto error = NConcurrency::WaitFor(futureReply);
        EXPECT_FALSE(error.IsOK());
        EXPECT_FALSE(error.FindMatching(NYT::EErrorCode::Timeout));
        if (index == 3) {
            EXPECT_THROW_WITH_SUBSTRING(error.ThrowOnError(), "Invalid callback result");
        }
    }
    EXPECT_EQ(
        NConcurrency::WaitFor(Execute(5))
            .ValueOrThrow()
            ->status(),
        RS_OK);
}

TEST_F(TBatchCallbacksTest, BatchEndCancelsAbandonedThrottle)
{
    EXPECT_EQ(
        NConcurrency::WaitFor(Execute(5, true))
            .ValueOrThrow()
            ->status(),
        NProto::NCompanion::RS_OK);
    ASSERT_EQ(Factory_->Handle->Admissions.size(), 1u);
    auto admission = Factory_->Handle->Admissions.front().ToFuture();
    auto error = NConcurrency::WaitFor(admission.ToUncancelable().WithTimeout(TDuration::Seconds(2)));
    EXPECT_TRUE(error.FindMatching(NYT::EErrorCode::Canceled));
    EXPECT_FALSE(error.FindMatching(NYT::EErrorCode::Timeout));
}

TEST_F(TBatchCallbacksTest, BoundsActiveCallsAndDrainsAtBatchEnd)
{
    EXPECT_EQ(
        NConcurrency::WaitFor(Execute(6, true))
            .ValueOrThrow()
            ->status(),
        NProto::NCompanion::RS_OK);
    const auto& admissions = Factory_->Handle->Admissions;
    ASSERT_EQ(admissions.size(), NCompanion::MaxCallbackCount);
    for (const auto& admission : admissions) {
        ASSERT_TRUE(admission.IsSet());
        const auto& error = admission.GetOrCrash();
        EXPECT_TRUE(error.FindMatching(NYT::EErrorCode::Canceled)) << ToString(error);
        EXPECT_FALSE(error.FindMatching(NYT::EErrorCode::Timeout)) << ToString(error);
    }
}

TEST_F(TBatchCallbacksTest, UserExceptionWithCallbackInFlight)
{
    auto error = NConcurrency::WaitFor(Execute(8, true));
    EXPECT_THROW_WITH_SUBSTRING(error.ThrowOnError(), "User failure with pending throttle");
}

TEST_F(TBatchCallbacksTest, UserExceptionCancelsPendingThrottle)
{
    EXPECT_THROW_WITH_SUBSTRING(
        NConcurrency::WaitFor(Execute(7, true))
            .ThrowOnError(),
        "User failure with pending throttle");
    ASSERT_EQ(Factory_->Handle->Admissions.size(), 1u);
    auto admission = Factory_->Handle->Admissions.front().ToFuture();
    auto error = NConcurrency::WaitFor(admission.ToUncancelable().WithTimeout(TDuration::Seconds(2)));
    EXPECT_FALSE(error.IsOK());
    EXPECT_FALSE(error.FindMatching(NYT::EErrorCode::Timeout));
    Factory_->Handle->Available = 42;
    EXPECT_EQ(
        NConcurrency::WaitFor(Execute(3))
            .ValueOrThrow()
            ->status(),
        NProto::NCompanion::RS_OK);
}

TEST_F(TBatchCallbacksTest, DeadlineThenNextBatch)
{
    auto result = NConcurrency::WaitFor(Execute(4, true, TDuration::Seconds(1)));
    EXPECT_TRUE(result.FindMatching(NYT::EErrorCode::Timeout)) << ToString(static_cast<const TError&>(result));
    ASSERT_TRUE(Factory_->Handle->Requested.IsSet());
    Factory_->Handle->Available = 42;
    EXPECT_EQ(
        NConcurrency::WaitFor(Execute(3))
            .ValueOrThrow()
            ->status(),
        NProto::NCompanion::RS_OK);
}

TEST_F(TBatchCallbacksTest, TcpDisconnectThenNextBatch)
{
    Server_->Stop();
    auto port = ::NTesting::GetFreePort();
    auto config = New<NCompanion::TCompanionExecutionConfig>();
    config->Port = port;
    TPipeline pipeline;
    pipeline.AddTransform<TUnittestPassthroughFunction>("my_computation");
    Server_ = New<TCompanionServer>(config, pipeline, nullptr, MaxBatchRpcSize_);
    Server_->Start();
    auto connect = [&] {
        auto client = NBus::NTcp::TBusClientConfig::CreateTcp(Format("[::1]:%v", static_cast<int>(port)));
        client->EnableLocalBypass = false;
        auto channel = NRpc::NBus::CreateBusChannel(NBus::NTcp::CreateBusClient(client));
        Proxy_.emplace(channel);
        return channel;
    };
    auto channel = connect();
    auto first = Execute(4, true);
    NConcurrency::WaitFor(Factory_->Handle->Requested.ToFuture().WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
    channel->Terminate(TError("Disconnect with pending callback"));
    auto error = NConcurrency::WaitFor(first.WithTimeout(TDuration::Seconds(2)));
    EXPECT_FALSE(error.IsOK());
    EXPECT_FALSE(error.FindMatching(NYT::EErrorCode::Timeout));
    connect();
    Factory_->Handle->Available = 42;
    EXPECT_EQ(
        NConcurrency::WaitFor(Execute(3, false, TDuration::Seconds(3)))
            .ValueOrThrow()
            ->status(),
        NProto::NCompanion::RS_OK);
}

TEST_F(TProcessBatchTest, RemoveJob)
{
    {
        auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestPassthroughFunction");
        AddMessage(req, 1, "m1");
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        ASSERT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
    }

    auto removeJob = [&] {
        auto req = Proxy_->RemoveJob();
        ToProto(req->mutable_request_id(), TGuid::Create());
        ToProto(req->mutable_job_id(), JobId_);
        return req->Invoke().BlockingGet().ValueOrThrow();
    };

    EXPECT_EQ(removeJob()->status(), NProto::NCompanion::RS_OK);

    {
        // The removed job is unknown until the worker heals it.
        auto req = BuildRequest(std::nullopt);
        AddMessage(req, 2, "m2");
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_JOB_NOT_FOUND);
    }

    // Removal is idempotent.
    EXPECT_EQ(removeJob()->status(), NProto::NCompanion::RS_OK);

    {
        // Job info heals the removed job: a registration processed after a
        // removal recreates the entry, and the worker's reconcile pass
        // reclaims it if its job is gone.
        auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestPassthroughFunction");
        AddMessage(req, 3, "m3");
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
    }
}

TEST_F(TProcessBatchTest, DynamicReconfigurationPreservesProcessFunction)
{
    constexpr auto FunctionName = "NYT::NFlow::NCompanionServer::TUnittestReconfigureFunction";
    TUnittestReconfigureFunction::InitCount = 0;

    auto publishJob = [&] (const std::string& dynamicSpec) {
        auto request = Proxy_->PutJob();
        ToProto(request->mutable_request_id(), TGuid::Create());
        ToProto(request->mutable_job_id(), JobId_);
        request->set_computation_id("my_computation");
        FillJobInfo(request->mutable_job_info(), FunctionName, "{}");
        request->mutable_job_info()->set_dynamic_spec(dynamicSpec);
        auto responseOrError = request->Invoke().BlockingGet();
        const auto& response = responseOrError.ValueOrThrow();
        ASSERT_EQ(response->status(), NProto::NCompanion::RS_OK);
    };

    auto checkBatch = [&] (ui64 expectedKey, int expectedInitCount, std::optional<std::string> recoverySpec = std::nullopt) {
        auto request = BuildRequest(recoverySpec ? std::optional<std::string>(FunctionName) : std::nullopt);
        if (recoverySpec) {
            request->mutable_job_info()->set_dynamic_spec(*recoverySpec);
        }
        AddMessage(request, 1, "m");
        auto responseOrError = request->Invoke().BlockingGet();
        const auto& response = responseOrError.ValueOrThrow();
        ASSERT_EQ(response->status(), NProto::NCompanion::RS_OK);
        ASSERT_EQ(response->data().output_size(), 1);
        ASSERT_EQ(response->data().output(0).messages_size(), 1);
        EXPECT_EQ(GetColumnValue<ui64>(DecodeOutputMessage(response, StreamSpecs_), 0), expectedKey);
        EXPECT_EQ(TUnittestReconfigureFunction::InitCount.load(), expectedInitCount);
    };

    publishJob("{processing_function_parameters={offset=10u}}");
    checkBatch(11, 1);

    publishJob("{processing_function_parameters={offset=20u}}");
    checkBatch(22, 1);

    const std::string latestDynamicSpec = "{processing_function_parameters={offset=20u}; empty_batch_backoff=500}";
    publishJob(latestDynamicSpec);
    checkBatch(23, 1);

    publishJob(R"({processing_function_parameters={offset="invalid"}})");
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto request = BuildRequest(std::nullopt);
        AddMessage(request, 1, "m");
        EXPECT_FALSE(request->Invoke().BlockingGet().IsOK());
    }
    publishJob(latestDynamicSpec);
    checkBatch(24, 1);

    // Embedded job info forces recreation even when the cached job is compatible.
    checkBatch(21, 2, latestDynamicSpec);

    Server_->Stop();
    Proxy_.reset();
    Server_.Reset();
    StartServer();

    auto responseOrError = BuildRequest(std::nullopt)->Invoke().BlockingGet();
    const auto& response = responseOrError.ValueOrThrow();
    EXPECT_EQ(response->status(), NProto::NCompanion::RS_JOB_NOT_FOUND);
    checkBatch(21, 3, latestDynamicSpec);
}

TEST_F(TProcessBatchTest, ListJobs)
{
    auto listJobs = [&] {
        auto req = Proxy_->ListJobs();
        ToProto(req->mutable_request_id(), TGuid::Create());
        return req->Invoke().BlockingGet().ValueOrThrow();
    };

    {
        auto rsp = listJobs();
        EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
        EXPECT_EQ(rsp->job_ids_size(), 0);
        EXPECT_EQ(rsp->process_id(), static_cast<i64>(GetPID()));
    }

    {
        auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestPassthroughFunction");
        AddMessage(req, 1, "m1");
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        ASSERT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
    }

    {
        auto rsp = listJobs();
        ASSERT_EQ(rsp->job_ids_size(), 1);
        EXPECT_EQ(FromProto<TJobId>(rsp->job_ids(0)), JobId_);
    }

    {
        auto req = Proxy_->RemoveJob();
        ToProto(req->mutable_request_id(), TGuid::Create());
        ToProto(req->mutable_job_id(), JobId_);
        req->Invoke().BlockingGet().ValueOrThrow();
    }

    EXPECT_EQ(listJobs()->job_ids_size(), 0);
}

TEST_F(TProcessBatchTest, ClientRemoveJob)
{
    {
        auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestPassthroughFunction");
        AddMessage(req, 1, "m1");
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        ASSERT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
    }

    auto config = New<NCompanion::TCompanionExecutionConfig>();
    config->Transport = NCompanion::ECompanionTransport::YTRpc;
    config->UnixDomainSocketPath = SocketPath_;
    auto client = New<NCompanion::TCompanionClient>(
        *config,
        /*address*/ "",
        /*timeout*/ TDuration::Seconds(5),
        /*processBatchTimeout*/ TDuration::Seconds(5),
        TExponentialBackoffOptions{},
        /*statusProfiler*/ nullptr);
    client->RemoveJob(JobId_).BlockingGet().ThrowOnError();

    {
        auto req = BuildRequest(std::nullopt);
        AddMessage(req, 2, "m2");
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_JOB_NOT_FOUND);
    }
}

TEST_F(TProcessBatchTest, StatefulCounterRoundTrip)
{
    std::string stateBytes;
    {
        auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestCountingFunction");
        AddMessage(req, 1, "m1");
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        ASSERT_EQ(rsp->status(), NProto::NCompanion::RS_OK);

        // First message: count becomes 1 and the state is echoed as modified.
        ASSERT_EQ(rsp->data().internal_states_size(), 1);
        const auto& state = rsp->data().internal_states(0);
        EXPECT_EQ(state.name(), "counter");
        ASSERT_EQ(state.stateitems_size(), 1);
        EXPECT_FALSE(state.stateitems(0).reset());
        ASSERT_TRUE(state.stateitems(0).has_state_attachment());
        EXPECT_FALSE(state.stateitems(0).has_state());
        const auto attachedState = NCompanion::GetBatchAttachment(
            rsp->Attachments(),
            state.stateitems(0).state_attachment());
        stateBytes.assign(attachedState.Begin(), attachedState.Size());

        ASSERT_EQ(rsp->data().output_size(), 1);
        auto message = DecodeOutputMessage(rsp, StreamSpecs_);
        EXPECT_EQ(GetColumnValue<ui64>(message, 0), ui64{1});
    }

    {
        // Echo the state back like the worker does; the count continues from it.
        auto req = BuildRequest(std::nullopt);
        AddMessage(req, 1, "m2");
        auto* protoState = req->add_internal_states();
        protoState->set_name("counter");
        auto* item = protoState->add_stateitems();
        ToProto(item->mutable_key(), MakeKey(ui64{1}));
        item->set_reset(false);
        NCompanion::AddBatchAttachment(
            &req->Attachments(),
            item->mutable_state_attachment(),
            TSharedRef::FromString(stateBytes));

        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        ASSERT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
        auto message = DecodeOutputMessage(rsp, StreamSpecs_);
        EXPECT_EQ(GetColumnValue<ui64>(message, 0), ui64{2});
    }
}

TEST_F(TProcessBatchTest, CpuTimeReported)
{
    auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestBusyFunction");
    AddMessage(req, 1, "m1");
    auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
    ASSERT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
    // The busy function burns ~2ms of CPU; the accountant must observe it.
    EXPECT_GT(rsp->metrics().cpu_time_ns(), ui64{0});
}

TEST_F(TProcessBatchTest, UnknownComputationFails)
{
    auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestPassthroughFunction");
    req->set_computation_id("unknown");
    // Errors fail the RPC itself (parity with Java/Python), so the worker
    // retries them and sees the error text.
    auto rspOrError = req->Invoke().BlockingGet();
    ASSERT_FALSE(rspOrError.IsOK());
    EXPECT_THAT(
        ToString(static_cast<const TError&>(rspOrError)),
        testing::HasSubstr("is not registered in this companion"));
}

TEST_F(TProcessBatchTest, StaticParametersParsedIntoRegisteredType)
{
    auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestOffsetFunction", "{offset = 40}");
    AddMessage(req, 2, "m1");
    auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
    ASSERT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
    ASSERT_EQ(rsp->data().output_size(), 1);
    auto message = DecodeOutputMessage(rsp, StreamSpecs_);
    EXPECT_EQ(GetColumnValue<ui64>(message, 0), ui64{42});
}

class TUnittestOkHttpHandler
    : public NHttp::IHttpHandler
{
public:
    void HandleRequest(const NHttp::IRequestPtr& /*req*/, const NHttp::IResponseWriterPtr& rsp) override
    {
        rsp->SetStatus(NHttp::EStatusCode::OK);
        NConcurrency::WaitFor(rsp->Close()).ThrowOnError();
    }
};

TEST_F(TProcessBatchTest, HttpClientReachesProcessFunction)
{
    auto httpPort = ::NTesting::GetFreePort();
    auto poller = NConcurrency::CreateThreadPoolPoller(1, "UnittestHttpSrv");
    auto serverConfig = New<NHttp::TServerConfig>();
    serverConfig->Port = httpPort;
    auto httpServer = NHttp::CreateServer(serverConfig, poller);
    httpServer->AddHandler("/ok", New<TUnittestOkHttpHandler>());
    httpServer->Start();
    auto cleanup = Finally([&] {
        httpServer->Stop();
        poller->Shutdown();
    });

    auto req = BuildRequest(
        "NYT::NFlow::NCompanionServer::TUnittestHttpFunction",
        Format("{url = %Qv}", Format("http://localhost:%v/ok", static_cast<int>(httpPort))));
    AddMessage(req, 1, "m1");
    auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
    ASSERT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
    ASSERT_EQ(rsp->data().output_size(), 1);
    ASSERT_EQ(rsp->data().output(0).messages_size(), 1);
    auto message = DecodeOutputMessage(rsp, StreamSpecs_);
    EXPECT_EQ(GetColumnValue<ui64>(message, 0), ui64{200});
}

TEST_F(TProcessBatchTest, StaticParametersTypeMismatchFails)
{
    auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestMismatchedParametersFunction", "{offset = 40}");
    AddMessage(req, 2, "m1");
    auto rspOrError = req->Invoke().BlockingGet();
    ASSERT_FALSE(rspOrError.IsOK());
    EXPECT_THAT(
        ToString(static_cast<const TError&>(rspOrError)),
        testing::HasSubstr("Static function parameters type mismatch"));
}

TEST_F(TProcessBatchTest, SyncFunctionRejected)
{
    auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestSyncFunction");
    AddMessage(req, 1, "m1");
    auto rspOrError = req->Invoke().BlockingGet();
    ASSERT_FALSE(rspOrError.IsOK());
    EXPECT_THAT(
        ToString(static_cast<const TError&>(rspOrError)),
        testing::HasSubstr("sync process functions are not supported"));
}

TEST_F(TProcessBatchTest, GraphFunctionRejected)
{
    // A class the graph accepts as its host, so only the companion check rejects the spec.
    auto req = BuildRequest(std::string(ProcessFunctionGraphFunctionName));
    auto spec = req->job_info().spec();
    SubstGlobal(spec, "NYT::NFlow::NCompanion::TTransformCompanionComputation", "NYT::NFlow::TProcessFunctionComputation");
    req->mutable_job_info()->set_spec(spec);
    AddMessage(req, 1, "m1");
    auto rspOrError = req->Invoke().BlockingGet();
    ASSERT_FALSE(rspOrError.IsOK());
    EXPECT_THAT(
        ToString(static_cast<const TError&>(rspOrError)),
        testing::HasSubstr("process function graphs are not supported in companions"));

    // The companion survives the rejected request.
    auto healthyReq = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestPassthroughFunction");
    AddMessage(healthyReq, 1, "m1");
    auto rsp = healthyReq->Invoke().BlockingGet().ValueOrThrow();
    EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
}

TEST_F(TProcessBatchTest, ContextConstructorRunsBeforeInit)
{
    TUnittestContextConstructorFunction::ConstructionCount = 0;
    TUnittestContextConstructorFunction::InitCount = 0;
    TUnittestContextConstructorFunction::SawStatusProfiler = false;
    TUnittestContextConstructorFunction::SawEnabledProfiler = false;
    TUnittestContextConstructorFunction::SawNoPartition = false;
    TUnittestContextConstructorFunction::SawNullClientsCache = false;
    TUnittestContextConstructorFunction::SawSerializedInvoker = false;
    TUnittestContextConstructorFunction::RanOnContextInvoker = false;
    TUnittestContextConstructorFunction::SawNullPrimaryClient = false;
    TUnittestContextConstructorFunction::SawComputationSpec = false;
    TUnittestContextConstructorFunction::SawSameInitContext = false;

    auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestContextConstructorFunction");
    AddMessage(req, 1, "m1");
    auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
    EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
    EXPECT_EQ(TUnittestContextConstructorFunction::ConstructionCount, 1);
    EXPECT_EQ(TUnittestContextConstructorFunction::InitCount, 1);
    EXPECT_TRUE(TUnittestContextConstructorFunction::SawStatusProfiler);
    EXPECT_TRUE(TUnittestContextConstructorFunction::SawEnabledProfiler);
    EXPECT_TRUE(TUnittestContextConstructorFunction::SawNoPartition);
    EXPECT_TRUE(TUnittestContextConstructorFunction::SawNullClientsCache);
    EXPECT_TRUE(TUnittestContextConstructorFunction::SawSerializedInvoker);
    EXPECT_TRUE(TUnittestContextConstructorFunction::RanOnContextInvoker);
    EXPECT_TRUE(TUnittestContextConstructorFunction::SawNullPrimaryClient);
    EXPECT_TRUE(TUnittestContextConstructorFunction::SawComputationSpec);
    EXPECT_TRUE(TUnittestContextConstructorFunction::SawSameInitContext);
}

TEST_F(TProcessBatchTest, PartitionAndEpochStateReachProcessFunction)
{
    class TMetricsReporter
        : public IExternalPerformanceMetricsReporter
    {
    public:
        void SetMemoryUsage(size_t /*memoryUsage*/) override
        { }

        void AddCpuTime(TDuration /*cpuTime*/) override
        { }
    };

    TUnittestEpochProbeFunction::PartitionId.reset();
    TUnittestEpochProbeFunction::CurrentTimestamp.reset();
    TUnittestEpochProbeFunction::EpochUniqueSeqNo.reset();
    TUnittestEpochProbeFunction::WatermarkState.Reset();

    auto config = New<NCompanion::TCompanionExecutionConfig>();
    config->Transport = NCompanion::ECompanionTransport::YTRpc;
    config->UnixDomainSocketPath = SocketPath_;
    auto client = New<NCompanion::TCompanionClient>(
        *config,
        /*address*/ "",
        /*timeout*/ TDuration::Seconds(5),
        /*processBatchTimeout*/ TDuration::Seconds(5),
        TExponentialBackoffOptions{},
        CreateSyncStatusProfiler());
    auto reporter = New<TMetricsReporter>();

    auto request = New<NCompanion::TCompanionProcessRequest>();
    request->ComputationId = TComputationId("my_computation");
    request->JobId = JobId_;
    request->SendJobInfo = true;
    request->ComputationSpec = NYTree::ConvertTo<TComputationSpecPtr>(NYson::TYsonString(BuildSpecYson(
        "NYT::NFlow::NCompanionServer::TUnittestEpochProbeFunction",
        "{}")));
    request->DynamicComputationSpec = New<TDynamicComputationSpec>();
    request->JobStreamSpecs = StreamSpecs_;
    request->PartitionId = TPartitionId(TGuid::Create());
    request->CurrentTimestamp = TSystemTimestamp(1'000);
    request->EpochUniqueSeqNo = TUniqueSeqNo(2'000);

    const TStreamId streamId("input");
    // Groups and streams with the same name carry independent watermarks.
    const TWatermarkAlignmentGroup group("input");
    const TWatermarkAlignmentGroup unknownGroup("unknown");
    request->Watermarks.push_back({
        .StreamId = streamId,
        .EventWatermark = TSystemTimestamp(100),
        .SystemWatermark = TSystemTimestamp(200),
    });
    auto groupWatermarks = New<TWatermarks>();
    groupWatermarks->EventWatermark = TSystemTimestamp(300);
    groupWatermarks->SystemWatermark = TSystemTimestamp(400);
    request->WatermarkState = New<TWatermarkState>();
    request->WatermarkState->AlignmentGroups.emplace(group, std::move(groupWatermarks));

    auto makeMessage = [&] (ui64 value, const std::string& messageId) {
        return NTesting::MakeTestMessage(streamId, MakeKey(value), Schema_, [&] (TMessageBuilder& builder) {
            builder.SetMessageId(TMessageId(messageId));
            builder.Payload().Set(value, "key");
        });
    };
    request->Messages = {makeMessage(1, "m1")};

    ASSERT_EQ(client->DoProcessWithCompanionSync(request, reporter)->Status, ECompanionResponseStatus::Ok);
    EXPECT_EQ(TUnittestEpochProbeFunction::PartitionId, request->PartitionId);
    EXPECT_EQ(TUnittestEpochProbeFunction::CurrentTimestamp, TSystemTimestamp(1'000));
    EXPECT_EQ(TUnittestEpochProbeFunction::EpochUniqueSeqNo, TUniqueSeqNo(2'000));
    const auto& watermarkState = TUnittestEpochProbeFunction::WatermarkState;
    ASSERT_TRUE(watermarkState);
    EXPECT_EQ(watermarkState->GetEventWatermark(streamId), TSystemTimestamp(100));
    EXPECT_EQ(watermarkState->GetSystemWatermark(streamId), TSystemTimestamp(200));
    EXPECT_EQ(watermarkState->GetAlignmentEventWatermark(group), TSystemTimestamp(300));
    EXPECT_EQ(watermarkState->GetAlignmentSystemWatermark(group), TSystemTimestamp(400));
    EXPECT_EQ(watermarkState->GetAlignmentEventWatermark(unknownGroup), ZeroSystemTimestamp);
    EXPECT_EQ(watermarkState->GetAlignmentSystemWatermark(unknownGroup), ZeroSystemTimestamp);

    // The cached job uses the new batch's snapshot even when it carries no groups.
    request->SendJobInfo = false;
    request->CurrentTimestamp = TSystemTimestamp(3'000);
    request->EpochUniqueSeqNo = TUniqueSeqNo(4'000);
    request->WatermarkState = New<TWatermarkState>();
    request->Messages = {makeMessage(2, "m2")};

    ASSERT_EQ(client->DoProcessWithCompanionSync(request, reporter)->Status, ECompanionResponseStatus::Ok);
    EXPECT_EQ(TUnittestEpochProbeFunction::CurrentTimestamp, TSystemTimestamp(3'000));
    EXPECT_EQ(TUnittestEpochProbeFunction::EpochUniqueSeqNo, TUniqueSeqNo(4'000));
    ASSERT_TRUE(watermarkState);
    EXPECT_EQ(watermarkState->GetAlignmentEventWatermark(group), ZeroSystemTimestamp);
    EXPECT_EQ(watermarkState->GetAlignmentSystemWatermark(group), ZeroSystemTimestamp);
}

TEST_F(TProcessBatchTest, ClientDependencyIsRejected)
{
    auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestClientConstructorFunction");
    AddMessage(req, 1, "m1");
    auto rspOrError = req->Invoke().BlockingGet();
    ASSERT_FALSE(rspOrError.IsOK());
    EXPECT_THAT(
        ToString(static_cast<const TError&>(rspOrError)),
        testing::HasSubstr("YT client infrastructure is not available"));
}

TEST_F(TProcessBatchTest, SourceStreamOverride)
{
    // The override carries fresh spec ids for the same streams, as source batches do.
    auto overrideSchema = New<NTableClient::TTableSchema>(Schema_->Columns());
    auto overrideOutputSchema = New<NTableClient::TTableSchema>(Schema_->Columns());
    THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> overrideMap;
    for (const auto& [streamId, specId, schema] : {
            std::tuple{TStreamId("input"), TStreamSpecId(11), overrideSchema},
            std::tuple{TStreamId("output"), TStreamSpecId(12), overrideOutputSchema}})
    {
        auto streamSpec = New<TStreamSpec>();
        streamSpec->Schema = schema;
        overrideMap[streamId][specId] = std::move(streamSpec);
    }
    auto overrideSpecs = New<TStreamSpecs>(overrideMap);

    auto req = BuildRequest("NYT::NFlow::NCompanionServer::TUnittestOffsetFunction", "{offset = 40}");
    for (const auto& [streamId, specId, schema] : {
            std::tuple{TStreamId("input"), TStreamSpecId(11), overrideSchema},
            std::tuple{TStreamId("output"), TStreamSpecId(12), overrideOutputSchema}})
    {
        auto* stream = req->add_streams();
        stream->set_stream_id(ToProto<TProtobufString>(streamId));
        stream->set_stream_spec_id(specId.Underlying());
        stream->set_schema(ToProto(NYson::ConvertToYsonString(schema)));
    }

    auto message = NTesting::MakeTestMessage(
        TStreamId("input"),
        MakeKey(ui64{5}),
        overrideSchema,
        [&] (TMessageBuilder& builder) {
            builder.Payload().Set(ui64{5}, "key");
        });
    auto* protoMessage = req->add_messages();
    ToProto(protoMessage->mutable_message(), *message, overrideSpecs);
    ToProto(protoMessage->mutable_key(), message->Key);

    auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
    ASSERT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
    ASSERT_EQ(rsp->data().output_size(), 1);
    // The output message is encoded against the override specs.
    EXPECT_EQ(rsp->data().output(0).messages(0).stream_spec_id(), 12);
    auto outputMessage = DecodeOutputMessage(rsp, overrideSpecs);
    EXPECT_EQ(GetColumnValue<ui64>(outputMessage, 0), ui64{45});
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanionServer
