#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/payload.h>

#include <yt/yt/flow/library/cpp/companion/server/monitoring.h>
#include <yt/yt/flow/library/cpp/companion/server/private.h>
#include <yt/yt/flow/library/cpp/companion/server/server.h>

#include <yt/yt/flow/library/cpp/companion/client/companion_client_detail.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_proxy.h>

#include <yt/yt/flow/library/cpp/misc/node_info.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/http/config.h>
#include <yt/yt/core/http/server.h>

#include <yt/yt/core/misc/finally.h>

#include <library/cpp/testing/common/network.h>

#include <util/folder/tempdir.h>
#include <util/system/info.h>

#include <limits>

namespace NYT::NFlow::NCompanionServer {
namespace {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;

using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

class TServerUnittestFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    { }
};

TEST(TCompanionServerTest, ProcessingThreadCount)
{
    auto expectedDefault = NConcurrency::CreateThreadPool(
        static_cast<int>(NSystemInfo::CachedNumberOfCpus()),
        "ExpectedCompanion");
    expectedDefault->GetInvoker();
    auto expectedDefaultCount = expectedDefault->GetThreadCount();
    expectedDefault->Shutdown();
    auto config = New<NCompanion::TCompanionExecutionConfig>();
    auto port = NTesting::GetFreePort();
    config->Port = port;
    auto server = New<TCompanionServer>(config, TPipeline());
    server->Start();
    EXPECT_EQ(server->GetProcessingThreadCount(), expectedDefaultCount);
    server->Stop();

    config->NodeInfo = New<TNodeInfo>();
    config->NodeInfo->VcpuLimit = 6000;
    config->NodeInfo->VcpuFactor = 1.5;
    server = New<TCompanionServer>(config, TPipeline());
    server->Start();
    EXPECT_EQ(server->GetProcessingThreadCount(), 4);
    server->Stop();

    for (int count : {1, 2, 4, 8, 16}) {
        config->ProcessingThreadCount = count;
        server = New<TCompanionServer>(config, TPipeline());
        server->Start();
        EXPECT_EQ(server->GetProcessingThreadCount(), count);
        server->Stop();
    }

    config->ProcessingThreadCount = 0;
    EXPECT_THROW_WITH_SUBSTRING(
        New<TCompanionServer>(config, TPipeline()),
        "processing_thread_count");

    config->ProcessingThreadCount = std::numeric_limits<int>::max();
    EXPECT_THROW_WITH_SUBSTRING(
        New<TCompanionServer>(config, TPipeline()),
        "native processing pool limit");
}

TEST(TCompanionServerTest, CompanionInfoAndGetJfr)
{
    TTempDir socketDirectory;
    auto config = New<NCompanion::TCompanionExecutionConfig>();
    config->UnixDomainSocketPath = (socketDirectory.Path() / "rpc.sock").GetPath();

    TPipeline pipeline;
    pipeline.AddTransform<TServerUnittestFunction>("my_transform");
    pipeline.AddSource<TServerUnittestFunction>("my_source");

    auto server = New<TCompanionServer>(config, pipeline);
    server->Start();

    auto proxy = NCompanion::CreateUnixSocketCompanionProxy(*config->UnixDomainSocketPath);

    {
        auto req = proxy.CompanionInfo();
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_OK);

        auto info = ConvertTo<NCompanion::TCompanionInfoPtr>(NYson::TYsonStringBuf(rsp->payload()));
        ASSERT_EQ(std::ssize(info->Computations), 2);
        EXPECT_EQ(
            info->Computations["my_transform"]->CompanionComputationType,
            ECompanionComputationType::Transform);
        EXPECT_EQ(
            info->Computations["my_source"]->CompanionComputationType,
            ECompanionComputationType::Source);
    }

    {
        auto req = proxy.GetJfr();
        auto rsp = req->Invoke().BlockingGet().ValueOrThrow();
        EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_ERROR);
        EXPECT_THAT(rsp->error_message(), testing::HasSubstr("JFR"));
    }

    server->Stop();
}

TEST(TCompanionServerTest, LegacyTcpClientConnectsWithPortOnly)
{
    auto port = NTesting::GetFreePort();
    auto config = New<NCompanion::TCompanionExecutionConfig>();
    config->Port = port;
    config->Transport = NCompanion::ECompanionTransport::YTRpc;

    TPipeline pipeline;
    pipeline.AddTransform<TServerUnittestFunction>("my_transform");
    auto server = New<TCompanionServer>(config, pipeline);
    server->Start();
    auto serverGuard = Finally([&] {
        server->Stop();
    });

    auto client = New<NCompanion::TCompanionClient>(
        *config,
        Format("localhost:%v", static_cast<int>(port)),
        /*timeout*/ TDuration::Seconds(5),
        /*processBatchTimeout*/ TDuration::Seconds(5),
        TExponentialBackoffOptions{},
        CreateSyncStatusProfiler());
    EXPECT_TRUE(client->GetCompanionInfo()->Computations.contains("my_transform"));
}

TEST(TCompanionServerTest, MonitoringBindFailureDoesNotStopRpc)
{
    TTempDir socketDirectory;
    auto monitoringPort = NTesting::GetFreePort();

    auto blockerConfig = New<NHttp::TServerConfig>();
    blockerConfig->Port = monitoringPort;
    blockerConfig->BindRetryCount = 1;
    auto blocker = NHttp::CreateServer(blockerConfig);
    blocker->Start();
    auto blockerGuard = Finally([&] {
        blocker->Stop();
    });

    auto config = New<NCompanion::TCompanionExecutionConfig>();
    // A configured TCP port must not be used by the RPC server.
    config->Port = monitoringPort;
    config->UnixDomainSocketPath = (socketDirectory.Path() / "rpc.sock").GetPath();
    config->MonitoringPort = monitoringPort;

    TPipeline pipeline;
    pipeline.AddTransform<TServerUnittestFunction>("my_transform");

    auto server = New<TCompanionServer>(config, pipeline);
    server->Start();
    EXPECT_FALSE(server->GetMonitoring()->GetSolomonExporter());

    auto proxy = NCompanion::CreateUnixSocketCompanionProxy(*config->UnixDomainSocketPath);
    auto rsp = proxy.CompanionInfo()->Invoke().BlockingGet().ValueOrThrow();
    EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_OK);

    server->Stop();
}

TEST(TCompanionServerTest, PutJob)
{
    TTempDir socketDirectory;
    auto config = New<NCompanion::TCompanionExecutionConfig>();
    config->UnixDomainSocketPath = (socketDirectory.Path() / "rpc.sock").GetPath();

    TPipeline pipeline;
    pipeline.AddTransform<TServerUnittestFunction>("my_transform");

    auto server = New<TCompanionServer>(config, pipeline);
    server->Start();

    auto proxy = NCompanion::CreateUnixSocketCompanionProxy(*config->UnixDomainSocketPath);

    auto buildRequest = [&] (const std::string& computationId) {
        auto req = proxy.PutJob();
        ToProto(req->mutable_request_id(), TGuid::Create());
        ToProto(req->mutable_job_id(), TGuid::Create());
        req->set_computation_id(computationId);
        auto* jobInfo = req->mutable_job_info();
        jobInfo->set_spec(R"({computation_class_name = "Shim"})");
        jobInfo->set_dynamic_spec("{}");
        return req;
    };

    {
        auto rsp = buildRequest("my_transform")->Invoke().BlockingGet().ValueOrThrow();
        EXPECT_EQ(rsp->status(), NProto::NCompanion::RS_OK);
    }

    {
        // A computation this companion does not host fails the RPC itself.
        auto rspOrError = buildRequest("unknown")->Invoke().BlockingGet();
        ASSERT_FALSE(rspOrError.IsOK());
        EXPECT_THAT(
            ToString(static_cast<const TError&>(rspOrError)),
            testing::HasSubstr("is not registered in this companion"));
    }

    server->Stop();
}

////////////////////////////////////////////////////////////////////////////////

class TTestOrderedSource
    : public IHostedOrderedSource
{
public:
    bool IsReplayStable() const override
    {
        return true;
    }

    std::vector<int> ListPartitions() override
    {
        return {2, 5};
    }

    TOrderedSourcePartitionInfo DescribePartition(const TOrderedSourcePartitionQuery& query) override
    {
        EXPECT_EQ(query.PartitionIndex, 2);
        EXPECT_TRUE(query.Finite);
        return {
            .ConsumerOffset = 11,
            .AvailableFrom = 12,
            .EndOffset = 14,
            .ReadStartToken = query.ReadStartToken.value_or("snapshot"),
        };
    }

    TOrderedSourceReadBatch Read(const TOrderedSourceReadRequest& request) override
    {
        EXPECT_EQ(request.PartitionIndex, 2);
        if (request.FromOffset == 14) {
            return {};
        }
        EXPECT_EQ(request.FromOffset, 12);
        EXPECT_EQ(request.UntilOffsetExclusive, 14);
        EXPECT_EQ(request.MaxRows, 2);

        const auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Int64)});
        TPayloadBuilder builder(schema);
        builder.Set(i64{42}, "value");
        return {
            .Schema = schema,
            .Records = {
                {
                    .Offset = 12,
                    .WriteTimestamp = TSystemTimestamp(100),
                    .EventTimestamp = TSystemTimestamp(99),
                    .WriteTimeMilliseconds = 100123,
                    .Payload = builder.Finish(),
                },
                {
                    .Offset = 13,
                    .WriteTimestamp = TSystemTimestamp(101),
                    .EventTimestamp = TSystemTimestamp(100),
                    .EventWatermark = TSystemTimestamp(98),
                },
            },
        };
    }

    i64 AdvanceConsumer(int partitionIndex, i64 targetOffset) override
    {
        EXPECT_EQ(partitionIndex, 2);
        EXPECT_EQ(targetOffset, 12);
        return 14;
    }
};

class TWaitingOrderedSource
    : public TTestOrderedSource
{
public:
    TWaitingOrderedSource(TPromise<void> entered, TPromise<void> canceled)
        : Entered_(std::move(entered))
        , Canceled_(std::move(canceled))
    { }

    std::vector<int> ListPartitions() override
    {
        auto pending = NewPromise<void>();
        Entered_.Set();
        try {
            WaitFor(pending.ToFuture())
                .ThrowOnError();
        } catch (const TFiberCanceledException&) {
            Canceled_.Set();
            throw;
        }
        return {};
    }

private:
    const TPromise<void> Entered_;
    const TPromise<void> Canceled_;
};

class TOrderedSourceRpcTest
    : public ::testing::Test
{
protected:
    using TRequest = NCompanion::TCompanionOrderedSourceExecuteRequest;
    using TResponse = NCompanion::TCompanionOrderedSourceExecuteResponse;

    TTempDir SocketDirectory_;
    TCompanionServerPtr Server_;

    NCompanion::ICompanionClientPtr Start(TOrderedSourceFactory factory, int port = 0)
    {
        TPipeline pipeline;
        pipeline.AddOrderedSource("test_ordered_source", std::move(factory));

        auto config = New<NCompanion::TCompanionExecutionConfig>();
        config->Transport = NCompanion::ECompanionTransport::YTRpc;
        config->Port = port;
        if (!port) {
            config->UnixDomainSocketPath = (SocketDirectory_.Path() / "rpc.sock").GetPath();
        }
        Server_ = New<TCompanionServer>(config, std::move(pipeline));
        Server_->Start();
        return New<NCompanion::TCompanionClient>(
            *config,
            Format("localhost:%v", port),
            /*timeout*/ TDuration::Seconds(15),
            /*processBatchTimeout*/ TDuration::Seconds(5),
            TExponentialBackoffOptions{},
            /*statusProfiler*/ nullptr);
    }

    void TearDown() override
    {
        if (Server_) {
            Server_->Stop();
        }
    }

    static NCompanion::TCompanionOrderedSourceExecuteRequestPtr MakeRequest(auto operation)
    {
        auto request = New<TRequest>();
        request->ConnectorClass = "test_ordered_source";
        request->Parameters = NYson::TYsonString(TStringBuf(R"({queue="//test/queue"})"));
        request->SourceIdentity = {"pipeline", "source"};
        request->Operation = std::move(operation);
        return request;
    }
};

TEST_F(TOrderedSourceRpcTest, ChecksTransportPeerAddress)
{
    EXPECT_FALSE(IsLocalConnectorPeer(""));
    EXPECT_TRUE(IsLocalConnectorPeer("unix://[*unnamed*]"));
    EXPECT_TRUE(IsLocalConnectorPeer("tcp://127.0.0.1:12345"));
    EXPECT_TRUE(IsLocalConnectorPeer("tcp://[::1]:12345"));
    EXPECT_TRUE(IsLocalConnectorPeer("tcp://[::ffff:127.0.0.1]:12345"));
    EXPECT_TRUE(IsLocalConnectorPeer("127.0.0.1:12345"));
    EXPECT_TRUE(IsLocalConnectorPeer("127.42.0.8:12345"));
    EXPECT_TRUE(IsLocalConnectorPeer("[::1]:12345"));
    EXPECT_TRUE(IsLocalConnectorPeer("[::ffff:127.0.0.1]:12345"));

    EXPECT_FALSE(IsLocalConnectorPeer("tcp://192.0.2.7:12345"));
    EXPECT_FALSE(IsLocalConnectorPeer("tcp://[2001:db8::1]:12345"));
    EXPECT_FALSE(IsLocalConnectorPeer("tcp://[::ffff:192.0.2.7]:12345"));
    EXPECT_FALSE(IsLocalConnectorPeer("tcp://localhost:12345"));
    EXPECT_FALSE(IsLocalConnectorPeer("udp://127.0.0.1:12345"));
    EXPECT_FALSE(IsLocalConnectorPeer("192.0.2.7:12345"));
    EXPECT_FALSE(IsLocalConnectorPeer("[2001:db8::1]:12345"));
    EXPECT_FALSE(IsLocalConnectorPeer("[::ffff:192.0.2.7]:12345"));
    EXPECT_FALSE(IsLocalConnectorPeer("0.0.0.0:12345"));
    EXPECT_FALSE(IsLocalConnectorPeer("localhost:12345"));
}

TEST_F(TOrderedSourceRpcTest, ListsPartitionsOverLoopbackTcp)
{
    auto port = NTesting::GetFreePort();
    auto client = Start(BIND([] (const TOrderedSourceContext& context) -> IHostedOrderedSourcePtr {
        EXPECT_EQ(context.Parameters->GetChildCount(), 0);
        return New<TTestOrderedSource>();
    }),
        port);
    auto request = MakeRequest(TRequest::TListPartitions{});
    request->Parameters = {};
    auto response = WaitFor(client->OrderedSourceExecute(request))
        .ValueOrThrow();
    EXPECT_THAT(std::get<TResponse::TListPartitions>(response->Result).PartitionIndexes, testing::ElementsAre(2, 5));
}

TEST_F(TOrderedSourceRpcTest, ExecutesAllOperations)
{
    auto constructions = std::make_shared<std::atomic<int>>(0);
    auto client = Start(BIND([constructions] (const TOrderedSourceContext& context) -> IHostedOrderedSourcePtr {
        ++*constructions;
        EXPECT_THAT(context.SourceIdentity, testing::ElementsAre("pipeline", "source"));
        EXPECT_EQ(context.Parameters->GetChildValueOrThrow<std::string>("queue"), "//test/queue");
        return New<TTestOrderedSource>();
    }));

    int calls = 0;
    auto execute = [&] (auto operation) {
        auto response = WaitFor(client->OrderedSourceExecute(MakeRequest(std::move(operation))))
            .ValueOrThrow();
        ++calls;
        EXPECT_EQ(constructions->load(), calls);
        return response;
    };

    {
        auto response = execute(TRequest::TListPartitions{});
        const auto& result = std::get<TResponse::TListPartitions>(response->Result);
        EXPECT_THAT(result.PartitionIndexes, testing::ElementsAre(2, 5));
    }

    for (const auto& token : {std::optional<std::string>{}, std::optional<std::string>{"existing_snapshot"}}) {
        auto response = execute(TOrderedSourcePartitionQuery{
            .PartitionIndex = 2,
            .Finite = true,
            .ReadStartToken = token,
        });
        EXPECT_TRUE(response->ReplayStable);
        const auto& result = std::get<TOrderedSourcePartitionInfo>(response->Result);
        EXPECT_EQ(result.ConsumerOffset, 11);
        EXPECT_EQ(result.AvailableFrom, 12);
        EXPECT_EQ(result.EndOffset, 14);
        EXPECT_EQ(result.ReadStartToken, token.value_or("snapshot"));
    }

    for (auto maxBytes : {1, 1024}) {
        auto response = execute(TOrderedSourceReadRequest{
            .PartitionIndex = 2,
            .FromOffset = 12,
            .UntilOffsetExclusive = 14,
            .MaxRows = 2,
            .MaxBytes = maxBytes,
        });
        EXPECT_TRUE(response->ReplayStable);
        const auto& batch = std::get<TResponse::TRead>(response->Result);
        ASSERT_EQ(std::ssize(batch.Records), maxBytes == 1 ? 1 : 2);

        const auto& row = batch.Records[0];
        EXPECT_EQ(row.Offset, 12);
        EXPECT_EQ(row.WriteTimestamp, TSystemTimestamp(100));
        EXPECT_EQ(row.EventTimestamp, TSystemTimestamp(99));
        EXPECT_EQ(row.WriteTimeMilliseconds, 100123u);
        EXPECT_FALSE(row.EventWatermark);
        ASSERT_TRUE(row.Payload);
        auto schema = ConvertTo<TTableSchemaPtr>(batch.Schema);
        ASSERT_EQ(schema->GetColumnCount(), 1);
        EXPECT_EQ(schema->Columns()[0].Name(), "value");
        const auto* begin = row.Payload->data();
        const auto* end = begin + row.Payload->size();
        ValidateSerializedRow(begin, end, schema->GetColumnCount());
        TPayload payload;
        EXPECT_EQ(DeserializeFromBuffer(begin, end, &payload.Underlying()), end);
        EXPECT_EQ(GetColumnValue<i64>(payload, 0), 42);

        if (maxBytes > 1) {
            const auto& heartbeat = batch.Records[1];
            EXPECT_EQ(heartbeat.Offset, 13);
            EXPECT_FALSE(heartbeat.Payload);
            EXPECT_FALSE(heartbeat.WriteTimeMilliseconds);
            EXPECT_EQ(heartbeat.EventWatermark, TSystemTimestamp(98));
        }
    }

    {
        auto response = execute(TRequest::TAdvanceConsumer{
            .PartitionIndex = 2,
            .TargetOffset = 12,
        });
        EXPECT_EQ(std::get<TResponse::TAdvanceConsumer>(response->Result).ConfirmedOffset, 14);
    }
}

TEST_F(TOrderedSourceRpcTest, EchoesPresentEmptyFiniteReadToken)
{
    class TEmptyTokenSource
        : public TTestOrderedSource
    {
    public:
        bool IsReplayStable() const override
        {
            return false;
        }

        TOrderedSourcePartitionInfo DescribePartition(const TOrderedSourcePartitionQuery& query) override
        {
            EXPECT_TRUE(query.Finite);
            TOrderedSourcePartitionInfo info{.ReadStartToken = ""};
            if (query.ReadStartToken) {
                EXPECT_TRUE(query.ReadStartToken->empty());
                info.EndOffset = 14;
            }
            return info;
        }
    };

    auto client = Start(BIND([] (const TOrderedSourceContext&) -> IHostedOrderedSourcePtr {
        return New<TEmptyTokenSource>();
    }));
    TOrderedSourcePartitionQuery query{.Finite = true};
    auto first = WaitFor(client->OrderedSourceExecute(MakeRequest(query)))
        .ValueOrThrow();
    EXPECT_FALSE(first->ReplayStable);
    const auto& info = std::get<TOrderedSourcePartitionInfo>(first->Result);
    EXPECT_FALSE(info.EndOffset);
    ASSERT_EQ(info.ReadStartToken, "");

    query.ReadStartToken = info.ReadStartToken;
    auto second = WaitFor(client->OrderedSourceExecute(MakeRequest(query)))
        .ValueOrThrow();
    EXPECT_EQ(std::get<TOrderedSourcePartitionInfo>(second->Result).EndOffset, 14);
}

TEST_F(TOrderedSourceRpcTest, ValidatesReadStartTokenInReply)
{
    class TInvalidTokenSource
        : public TTestOrderedSource
    {
    public:
        TOrderedSourcePartitionInfo DescribePartition(const TOrderedSourcePartitionQuery& query) override
        {
            if (query.PartitionIndex == 1) {
                return {.ReadStartToken = ""};
            }
            if (query.ReadStartToken) {
                return {.EndOffset = 14, .ReadStartToken = "other"};
            }
            return {};
        }
    };

    auto client = Start(BIND([] (const TOrderedSourceContext&) -> IHostedOrderedSourcePtr {
        return New<TInvalidTokenSource>();
    }));
    auto describe = [&] (const TOrderedSourcePartitionQuery& query) {
        return WaitFor(client->OrderedSourceExecute(MakeRequest(query)))
            .ValueOrThrow();
    };

    auto streaming = describe({});
    EXPECT_FALSE(std::get<TOrderedSourcePartitionInfo>(streaming->Result).ReadStartToken);
    auto unexpected = describe({.PartitionIndex = 1});
    EXPECT_THAT(std::get<TError>(unexpected->Result).GetMessage(), testing::HasSubstr("unexpected read start token"));

    auto missing = describe({.Finite = true});
    EXPECT_THAT(std::get<TError>(missing->Result).GetMessage(), testing::HasSubstr("missing a read start token"));
    for (auto token : {"", "snapshot"}) {
        auto changed = describe({.Finite = true, .ReadStartToken = token});
        EXPECT_THAT(std::get<TError>(changed->Result).GetMessage(), testing::HasSubstr("different read start token"));
    }
}

TEST_F(TOrderedSourceRpcTest, ReturnsEmptyReadAtPartitionEnd)
{
    auto client = Start(BIND([] (const TOrderedSourceContext&) -> IHostedOrderedSourcePtr {
        return New<TTestOrderedSource>();
    }));

    auto request = MakeRequest(TOrderedSourceReadRequest{
        .PartitionIndex = 2,
        .FromOffset = 14,
        .MaxRows = 2,
        .MaxBytes = 1024,
    });
    auto response = WaitFor(client->OrderedSourceExecute(request))
        .ValueOrThrow();
    const auto& batch = std::get<TResponse::TRead>(response->Result);
    EXPECT_TRUE(batch.Records.empty());
    EXPECT_FALSE(batch.Schema);
}

TEST_F(TOrderedSourceRpcTest, RejectsInvalidRequestsBeforeCreatingSource)
{
    auto client = Start(BIND([] (const TOrderedSourceContext&) -> IHostedOrderedSourcePtr {
        ADD_FAILURE() << "Malformed request called the source factory";
        return New<TTestOrderedSource>();
    }));

    auto checkLimits = [&] (int maxRows, i64 maxBytes, const std::string& message) {
        auto request = MakeRequest(TOrderedSourceReadRequest{.MaxRows = maxRows, .MaxBytes = maxBytes});
        auto response = WaitFor(client->OrderedSourceExecute(request))
            .ValueOrThrow();
        EXPECT_EQ(std::get<TError>(response->Result).GetMessage(), message);
    };
    checkLimits(/*maxRows*/ 0, /*maxBytes*/ 1024, "Invalid MaxRows: expected 1 to 10000, actual 0");
    checkLimits(/*maxRows*/ 10001, /*maxBytes*/ 1024, "Invalid MaxRows: expected 1 to 10000, actual 10001");
    checkLimits(/*maxRows*/ 1, /*maxBytes*/ 0, "Invalid MaxBytes: expected 1 to 150994944, actual 0");
    checkLimits(/*maxRows*/ 1, /*maxBytes*/ 150994945, "Invalid MaxBytes: expected 1 to 150994944, actual 150994945");

    auto invalidParameters = MakeRequest(TRequest::TListPartitions{});
    invalidParameters->Parameters = NYson::TYsonString(TStringBuf("[]"));
    auto invalidResponse = WaitFor(client->OrderedSourceExecute(invalidParameters))
        .ValueOrThrow();
    EXPECT_TRUE(std::holds_alternative<TError>(invalidResponse->Result));

    auto streaming = MakeRequest(TOrderedSourcePartitionQuery{.ReadStartToken = ""});
    auto streamingResponse = WaitFor(client->OrderedSourceExecute(streaming))
        .ValueOrThrow();
    EXPECT_THAT(std::get<TError>(streamingResponse->Result).GetMessage(), testing::HasSubstr("read start token"));

    auto unknown = MakeRequest(TRequest::TListPartitions{});
    unknown->ConnectorClass = "unknown";
    auto unknownResponse = WaitFor(client->OrderedSourceExecute(unknown))
        .ValueOrThrow();
    EXPECT_THAT(std::get<TError>(unknownResponse->Result).GetMessage(), testing::HasSubstr("not registered"));
}

TEST_F(TOrderedSourceRpcTest, NullFactoryResultFailsOnlyOneCall)
{
    auto client = Start(BIND([] (const TOrderedSourceContext& context) -> IHostedOrderedSourcePtr {
        if (context.SourceIdentity.empty()) {
            return nullptr;
        }
        return New<TTestOrderedSource>();
    }));

    auto request = MakeRequest(TRequest::TListPartitions{});
    request->SourceIdentity.clear();
    auto failed = WaitFor(client->OrderedSourceExecute(request))
        .ValueOrThrow();
    const auto& error = std::get<TError>(failed->Result);
    EXPECT_THAT(error.GetMessage(), testing::HasSubstr("returned a null source"));
    EXPECT_THAT(error.GetMessage(), testing::HasSubstr("test_ordered_source"));

    auto next = WaitFor(client->OrderedSourceExecute(MakeRequest(TRequest::TListPartitions{})))
        .ValueOrThrow();
    EXPECT_THAT(std::get<TResponse::TListPartitions>(next->Result).PartitionIndexes, testing::ElementsAre(2, 5));
}

TEST_F(TOrderedSourceRpcTest, CancelReachesSourceFiber)
{
    auto entered = NewPromise<void>();
    auto canceled = NewPromise<void>();
    auto client = Start(BIND([entered, canceled] (const TOrderedSourceContext&) -> IHostedOrderedSourcePtr {
        return New<TWaitingOrderedSource>(entered, canceled);
    }));

    auto futureResponse = client->OrderedSourceExecute(MakeRequest(TRequest::TListPartitions{}));
    WaitFor(entered.ToFuture().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    futureResponse.Cancel(TError(NYT::EErrorCode::Canceled, "Test client canceled the request"));
    auto replyOrError = WaitFor(futureResponse.ToUncancelable().WithTimeout(TDuration::Seconds(5)));
    EXPECT_TRUE(replyOrError.FindMatching(NYT::EErrorCode::Canceled)) << ToString(replyOrError);
    EXPECT_FALSE(replyOrError.FindMatching(NYT::EErrorCode::Timeout)) << ToString(replyOrError);
    WaitFor(canceled.ToFuture().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanionServer
