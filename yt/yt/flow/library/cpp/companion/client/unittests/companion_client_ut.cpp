#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/rpc/bus/server.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/flow/library/cpp/companion/client/batch_callbacks.h>
#include <yt/yt/flow/library/cpp/companion/client/batch_codec.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_client.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_client_detail.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>
#include <yt/yt/flow/library/cpp/companion/client/config.h>
#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

#include <yt/yt/flow/library/cpp/common/external_metrics_reporter.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/resource.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <util/folder/tempdir.h>

#include <library/cpp/yt/yson_string/convert.h>

namespace NYT::NFlow::NCompanion {
namespace {

using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

TEST(TCompanionClientTest, ParseTCompanionStatus)
{
    auto result = NYT::NYTree::ConvertTo<TCompanionInfoPtr>(TYsonString(TStringBuf(R""""(
        {
            computations={
                "computation_id_1"={
                    computation_id="computation_id_1";
                    computation_type="Source";
                };
                "computation_id_2"={
                    computation_id="computation_id_2";
                    computation_type="Source";
                };
                "computation_id_3"={
                    computation_id="computation_id_3";
                    computation_type="Transform";
                };
                "computation_id_4"={
                    computation_id="computation_id_4";
                    computation_type="Source";
                };
            };
        }
    )"""")));
    EXPECT_FALSE(result->SupportsThrottlerCallbacks);
    EXPECT_EQ(result->MaxBatchRequestSize, MaxCompanionBatchRpcSize);
    auto computation1 = result->Computations[TComputationId("computation_id_1")];
    EXPECT_EQ(ECompanionComputationType::Source, computation1->CompanionComputationType);
    auto computation2 = result->Computations[TComputationId("computation_id_2")];
    EXPECT_EQ(ECompanionComputationType::Source, computation2->CompanionComputationType);
    auto computation3 = result->Computations[TComputationId("computation_id_3")];
    EXPECT_EQ(ECompanionComputationType::Transform, computation3->CompanionComputationType);
    auto computation4 = result->Computations[TComputationId("computation_id_4")];
    EXPECT_EQ(ECompanionComputationType::Source, computation4->CompanionComputationType);
}

TEST(TCompanionClientTest, RemoveJobIsSingleAttempt)
{
    // No companion behind the address: the single-attempt best-effort call
    // must resolve with an error instead of retrying or hanging.
    auto config = New<TCompanionExecutionConfig>();
    auto client = New<TCompanionClient>(
        *config,
        "localhost:1",
        /*timeout*/ TDuration::Seconds(5),
        /*processBatchTimeout*/ TDuration::Seconds(5),
        TExponentialBackoffOptions{},
        /*statusProfiler*/ nullptr);

    auto error = client->RemoveJob(TJobId(TGuid::Create())).BlockingGet();
    EXPECT_FALSE(error.IsOK());
}

TEST(TCompanionClientTest, RetriesAreCountedPerOperation)
{
    auto registry = New<NProfiling::TSolomonRegistry>();
    registry->SetWindowSize(12);
    // No companion behind the address: every attempt fails.
    auto config = New<TCompanionExecutionConfig>();
    auto client = New<TCompanionClient>(
        *config,
        "localhost:1",
        /*timeout*/ TDuration::Seconds(5),
        /*processBatchTimeout*/ TDuration::Seconds(5),
        TExponentialBackoffOptions{
            .InvocationCount = 2,
            .MinBackoff = TDuration::MilliSeconds(1),
            .MaxBackoff = TDuration::MilliSeconds(1),
        },
        CreateSyncStatusProfiler(),
        NProfiling::TProfiler(registry, /*prefix*/ "", /*namespace*/ ""));

    EXPECT_THROW(client->GetCompanionInfo(), std::exception);

    registry->Collect();
    auto value = BuildYsonNodeFluently()
        .Do([&] (TFluentAny fluent) {
            registry->ReadRecentSensorValues(
                "/companion_client/retry_count",
                {{"operation", "GetCompanionInfo"}},
                NProfiling::TReadOptions{},
                fluent);
        });
    EXPECT_EQ(ConvertTo<i64>(value), 2);
}

////////////////////////////////////////////////////////////////////////////////

class TAttemptTestService
    : public NRpc::TServiceBase
{
public:
    const TPromise<TDuration> Started = NewPromise<TDuration>();
    const TPromise<void> Blocked = NewPromise<void>();
    const TStreamSpecsPtr StreamSpecs = CreateLocalStreamSpecs(
        {{TStreamId("input"), ConvertTo<NTableClient::TTableSchemaPtr>(TYsonStringBuf("[{name=key;type=uint64}]"))}},
        /*outputStreamIds*/ {},
        /*streamSpecs*/ nullptr);

    TAttemptTestService()
        : TServiceBase(GetSyncInvoker(), TCompanionProxy::GetDescriptor(), NLogging::TLogger("AttemptTest"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CompanionInfo));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ResourceExecute));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(OrderedSourceExecute));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ProcessBatch));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ProcessBatchWithCallbacks)
                .SetStreamingEnabled(true)
                .SetCancelable(true));
    }

private:
    std::atomic<int> AttemptCount_ = 0;

    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, CompanionInfo)
    {
        EXPECT_EQ(context->GetTimeout(), TDuration::Seconds(5));
        response->set_status(NProto::NCompanion::RS_OK);
        response->set_payload("{supports_throttler_callbacks=%true;}");
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, ResourceExecute)
    {
        if (request->resource_id() == "unavailable") {
            context->Reply(TError(NRpc::EErrorCode::Unavailable, "Simulated transport failure"));
            return;
        }

        auto* requestId = response->mutable_request_id();
        *requestId = request->request_id();
        requestId->set_first(requestId->first() ^ 1);
        response->set_status(NProto::NCompanion::RES_OK);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, OrderedSourceExecute)
    {
        auto* requestId = response->mutable_request_id();
        *requestId = request->request_id();
        if (request->connector_class() == "wrong_first") {
            requestId->set_first(requestId->first() ^ 1);
        } else if (request->connector_class() == "wrong_second") {
            requestId->set_second(requestId->second() ^ 1);
        }

        if (request->has_list_partitions()) {
            response->mutable_list_partitions()->add_partition_indexes(3);
            context->Reply();
            return;
        }

        // The second row is malformed: neither a payload nor a heartbeat.
        for (int offset = 0; offset < 2; ++offset) {
            auto* row = response->mutable_read()->add_records();
            row->set_offset(offset);
            row->set_write_timestamp(100);
            row->set_event_timestamp(100);
            row->set_heartbeat(offset == 0);
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, ProcessBatch)
    {
        EXPECT_TRUE(request->no_throttlers());
        Reply(context);
    }

    DECLARE_RPC_SERVICE_METHOD_VIA_MESSAGES(
        NProto::NCompanion::TReqProcessBatch,
        NProto::NCompanion::TRspProcessBatch,
        ProcessBatchWithCallbacks)
    {
        EXPECT_FALSE(request->no_throttlers());
        Reply(context);
    }

    void CheckBatchAttachments(const auto& request) const
    {
        ASSERT_EQ(request.Attachments().size(), 1u);
        ASSERT_EQ(request.messages_size(), 1);
        const auto& input = request.messages(0);
        ASSERT_TRUE(input.has_payload_attachment());
        auto message = DecodeBatchMessage(input.message(), StreamSpecs, request.Attachments(), &input.payload_attachment());
        EXPECT_EQ(GetColumnValue<ui64>(message, "key"), 1u);

        ASSERT_EQ(request.external_states_size(), 1);
        ASSERT_EQ(request.external_states(0).stateitems_size(), 1);
        const auto& item = request.external_states(0).stateitems(0);
        ASSERT_TRUE(item.has_state_attachment());
        EXPECT_EQ(GetBatchAttachment(request.Attachments(), item.state_attachment()).ToStringBuf(), "payload");
    }

    void Reply(const TCtxProcessBatchPtr& context)
    {
        auto* request = &context->Request();
        auto* response = &context->Response();
        if (request->computation_id() == "blocked") {
            context->ReplyFrom(Blocked.ToFuture());
            Started.Set(context->GetTimeout().value_or(TDuration::Zero()));
            return;
        }

        const auto index = ++AttemptCount_;
        EXPECT_GT(context->GetTimeout(), TDuration::Seconds(5));
        EXPECT_LE(context->GetTimeout(), TDuration::Seconds(20));
        EXPECT_EQ(request->has_job_info(), index == 3);
        EXPECT_EQ(context->GetMethod() == "ProcessBatchWithCallbacks", index <= 3);
        CheckBatchAttachments(*request);
        if (index == 1) {
            context->Reply(TError(NRpc::EErrorCode::Unavailable, "Simulated transport failure"));
            return;
        }

        *response->mutable_request_id() = request->request_id();
        *response->mutable_job_id() = request->job_id();
        response->mutable_metrics()->set_allocated_bytes(0);
        response->mutable_metrics()->set_cpu_time_ns(0);
        response->set_status(index == 2 ? NProto::NCompanion::RS_JOB_NOT_FOUND : NProto::NCompanion::RS_OK);
        context->Reply();
    }
};

class TCompanionAttemptTest
    : public ::testing::Test
{
protected:
    const TIntrusivePtr<TAttemptTestService> Service_ = New<TAttemptTestService>();
    const TPromise<void> Closed_ = NewPromise<void>();
    const TCancelableContextPtr Cancellation_ = New<TCancelableContext>();
    TFuture<void> Batch_;

    void SetUp() override
    {
        Server_->RegisterService(Service_);
        Server_->Start();
    }

    void TearDown() override
    {
        Service_->Blocked.TrySet(TError("Test finished"));
        NConcurrency::WaitFor(Server_->Stop())
            .ThrowOnError();
    }

    TCompanionClientPtr CreateClient(int retries, TDuration processBatchTimeout)
    {
        auto config = New<TCompanionExecutionConfig>();
        config->Transport = ECompanionTransport::YTRpc;
        config->UnixDomainSocketPath = SocketPath_;
        return New<TCompanionClient>(
            *config,
            /*address*/ "",
            /*timeout*/ TDuration::Seconds(5),
            processBatchTimeout,
            TExponentialBackoffOptions{
                .InvocationCount = retries,
                .MinBackoff = TDuration::MilliSeconds(1),
                .MaxBackoff = TDuration::MilliSeconds(1),
            },
            CreateSyncStatusProfiler(),
            NProfiling::TProfiler{});
    }

    TCompanionClientPtr StartBlockedBatch(TDuration timeout)
    {
        auto client = CreateClient(/*retries*/ 0, timeout);
        auto request = New<TCompanionProcessRequest>();
        request->ComputationId = TComputationId("blocked");
        request->JobId = TJobId(TGuid::Create());
        request->ComputationSpec = New<TComputationSpec>();
        request->OpenThrottlerAttempt = BIND([closed = Closed_, cancellation = Cancellation_, timeout] (TInstant deadline) {
            EXPECT_LE(deadline, TInstant::Now() + timeout);
            return TCompanionThrottlerAttempt{
                .Deadline = deadline,
                .Cancellation = cancellation,
                .Close = BIND([closed] {
                    closed.Set();
                }),
            };
        });
        Batch_ = BIND([client, request] {
            client->DoProcessWithCompanionSync(request, nullptr);
        }).AsyncVia(Queue_->GetInvoker())
            .Run();

        auto rpcTimeout = NConcurrency::WaitFor(Service_->Started.ToFuture().WithTimeout(TDuration::Seconds(5)))
            .ValueOrThrow();
        EXPECT_GT(rpcTimeout, TDuration::Zero());
        EXPECT_LE(rpcTimeout, timeout);
        return client;
    }

private:
    const NConcurrency::TActionQueuePtr Queue_ = New<NConcurrency::TActionQueue>("BlockedBatch");
    TTempDir SocketDirectory_;
    const std::string SocketPath_ = (SocketDirectory_.Path() / "rpc.sock").GetPath();
    const NRpc::IServerPtr Server_ = NRpc::NBus::CreateBusServer(
        NBus::NTcp::CreateBusServer(NBus::NTcp::TBusServerConfig::CreateUds(SocketPath_)));
};

TEST_F(TCompanionAttemptTest, AbsentReplayStableGivesNoGuarantee)
{
    auto client = CreateClient(/*retries*/ 0, TDuration::Seconds(5));
    auto request = New<TCompanionOrderedSourceExecuteRequest>();
    request->ConnectorClass = "test";
    request->Operation = TCompanionOrderedSourceExecuteRequest::TListPartitions{};
    auto response = NConcurrency::WaitFor(client->OrderedSourceExecute(request))
        .ValueOrThrow();
    const auto& result = std::get<TCompanionOrderedSourceExecuteResponse::TListPartitions>(response->Result);
    EXPECT_THAT(result.PartitionIndexes, testing::ElementsAre(3));
    EXPECT_FALSE(response->ReplayStable);
}

TEST_F(TCompanionAttemptTest, ResourceTransportFailureThrowsAfterRetries)
{
    auto client = CreateClient(/*retries*/ 1, TDuration::Seconds(5));
    EXPECT_THROW_WITH_SUBSTRING(
        static_cast<void>(client->ResourceExecute(TResourceId("unavailable"), ECompanionResourceCommand::Unload, {})),
        "Simulated transport failure");
}

TEST_F(TCompanionAttemptTest, MismatchedResourceRequestIdFailsFuture)
{
    auto client = CreateClient(/*retries*/ 0, TDuration::Seconds(5));
    auto futureResponse = client->ResourceExecute(TResourceId("test"), ECompanionResourceCommand::Unload, {});
    auto replyOrError = NConcurrency::WaitFor(futureResponse);
    ASSERT_FALSE(replyOrError.IsOK());
    auto expected = replyOrError.Attributes().Get<TGuid>("expected_request_id");
    auto actual = replyOrError.Attributes().Get<TGuid>("actual_request_id");
    EXPECT_NE(expected, actual);
    EXPECT_EQ(replyOrError.GetMessage(), Format("Companion reply has a mismatched request ID: expected %v, actual %v", expected, actual));
}

TEST_F(TCompanionAttemptTest, RejectsMismatchedOrderedSourceRequestIds)
{
    auto client = CreateClient(/*retries*/ 0, TDuration::Seconds(5));
    auto request = New<TCompanionOrderedSourceExecuteRequest>();
    request->Operation = TCompanionOrderedSourceExecuteRequest::TListPartitions{};
    for (auto connectorClass : {"wrong_first", "wrong_second"}) {
        request->ConnectorClass = connectorClass;
        auto replyOrError = NConcurrency::WaitFor(client->OrderedSourceExecute(request));
        EXPECT_THROW_WITH_SUBSTRING(replyOrError.ThrowOnError(), "mismatched request ID");
    }

    request->ConnectorClass = "test";
    NConcurrency::WaitFor(client->OrderedSourceExecute(request))
        .ThrowOnError();
}

TEST_F(TCompanionAttemptTest, RejectsInvalidOrderedSourceReplies)
{
    auto client = CreateClient(/*retries*/ 0, TDuration::Seconds(5));
    auto request = New<TCompanionOrderedSourceExecuteRequest>();
    request->ConnectorClass = "test";
    request->Operation = TCompanionOrderedSourceExecuteRequest::TAdvanceConsumer{};
    EXPECT_THROW_WITH_SUBSTRING(
        NConcurrency::WaitFor(client->OrderedSourceExecute(request))
            .ThrowOnError(),
        "does not match the requested operation");

    request->Operation = TOrderedSourceReadRequest{.MaxRows = 1, .MaxBytes = 1024};
    EXPECT_THROW_WITH_SUBSTRING(
        NConcurrency::WaitFor(client->OrderedSourceExecute(request))
            .ThrowOnError(),
        "too many records: limit 1, actual 2");

    request->Operation = TOrderedSourceReadRequest{.MaxRows = 2, .MaxBytes = 1024};
    EXPECT_THROW_WITH_SUBSTRING(
        NConcurrency::WaitFor(client->OrderedSourceExecute(request))
            .ThrowOnError(),
        "either a payload or a pure heartbeat");
}

TEST_F(TCompanionAttemptTest, ControlRequestsRemainLiveWhileBatchIsBlocked)
{
    auto client = StartBlockedBatch(TDuration::Minutes(1));
    EXPECT_TRUE(client->GetCompanionInfo()->SupportsThrottlerCallbacks);
    EXPECT_FALSE(Batch_.IsSet());
    EXPECT_FALSE(Closed_.IsSet());
    Service_->Blocked.TrySet(TError("Batch released"));
    auto error = NConcurrency::WaitFor(Batch_.WithTimeout(TDuration::Seconds(5)));
    EXPECT_THROW_WITH_SUBSTRING(error.ThrowOnError(), "Batch released");
    EXPECT_TRUE(Closed_.IsSet());
}

TEST_F(TCompanionAttemptTest, RevokingAttemptCancelsBlockedBatch)
{
    StartBlockedBatch(TDuration::Minutes(1));
    Cancellation_->Cancel(TError(NYT::EErrorCode::Canceled, "Attempt revoked"));

    auto error = NConcurrency::WaitFor(Batch_.ToUncancelable().WithTimeout(TDuration::Seconds(5)));
    EXPECT_TRUE(error.FindMatching(NYT::EErrorCode::Canceled)) << ToString(error);
    EXPECT_FALSE(error.FindMatching(NYT::EErrorCode::Timeout)) << ToString(error);
    EXPECT_TRUE(Closed_.IsSet());
}

TEST_F(TCompanionAttemptTest, BatchDeadlineClosesAttempt)
{
    StartBlockedBatch(TDuration::Seconds(1));
    auto error = NConcurrency::WaitFor(Batch_);
    EXPECT_TRUE(error.FindMatching(NYT::EErrorCode::Timeout)) << ToString(error);
    EXPECT_TRUE(Closed_.IsSet());
}

TEST(TCompanionClientTest, StreamingRetryPreservesRequestForLateSerialization)
{
    TTempDir directory;
    auto proxy = CreateUnixSocketCompanionProxy((directory.Path() / "rpc.sock").GetPath());
    auto first = proxy.ProcessBatchWithCallbacks();
    NYT::ToProto(first->mutable_request_id(), TGuid::Create());
    NYT::ToProto(first->mutable_job_id(), TGuid::Create());
    first->set_computation_id("compute");
    first->Attachments().push_back(TSharedRef::FromString(std::string("payload")));
    auto retry = CreateCallbackBatchRetry(proxy, *first);
    EXPECT_NE(retry->GetRequestId(), first->GetRequestId());
    ASSERT_TRUE(first->IsInitialized());
    ASSERT_TRUE(retry->IsInitialized());
    EXPECT_EQ(first->SerializeAsString(), retry->SerializeAsString());
    ASSERT_EQ(first->Attachments().size(), 1u);
    ASSERT_EQ(retry->Attachments().size(), 1u);
    EXPECT_EQ(first->Attachments()[0].Begin(), retry->Attachments()[0].Begin());

    // The bus can become ready for the timed-out request after sending its retry.
    for (const auto& request : {retry, first}) {
        auto parts = request->Serialize();
        ASSERT_EQ(parts.Size(), 3u);
        EXPECT_EQ(parts[2].ToStringBuf(), "payload");
    }
}

class TMetricsReporter
    : public IExternalPerformanceMetricsReporter
{
public:
    void SetMemoryUsage(size_t /*memoryUsage*/) override
    { }

    void AddCpuTime(TDuration /*cpuTime*/) override
    { }
};

TEST_F(TCompanionAttemptTest, BindsEachRetryAndJobRecoverySeparately)
{
    auto client = CreateClient(/*retries*/ 2, TDuration::Seconds(20));
    EXPECT_TRUE(client->GetCompanionInfo()->SupportsThrottlerCallbacks);

    auto reporter = New<TMetricsReporter>();
    auto request = New<TCompanionProcessRequest>();
    request->ComputationId = TComputationId("test");
    request->JobId = TJobId(TGuid::Create());
    request->ComputationSpec = New<TComputationSpec>();
    request->DynamicComputationSpec = New<TDynamicComputationSpec>();
    const auto streamId = TStreamId("input");
    request->ComputationSpec->InputStreamIds = {streamId};
    request->JobStreamSpecs = Service_->StreamSpecs;
    TMessageBuilder builder(streamId, request->JobStreamSpecs->GetSchema(streamId));
    builder.SetMessageId(TMessageId("message"));
    builder.SetSystemTimestamp(TSystemTimestamp(1));
    builder.SetAlignmentTimestamp(TSystemTimestamp(1));
    builder.SetEventTimestamp(TSystemTimestamp(1));
    builder.Payload().Set(ui64{1}, "key");
    request->Messages.push_back(New<TInputMessage>(builder.Finish(), MakeKey(ui64{1})));

    request->ExternalStates["state"] = {
        .StateName = "state",
        .StateItems = {{
            .Key = MakeKey(ui64{1}),
            .State = TSharedRef::FromString(std::string("payload")),
        }},
        .Format = EStateFormat::Proto,
    };

    int opened = 0;
    int closed = 0;
    bool restarting = true;
    request->OpenThrottlerAttempt = BIND([&] (TInstant deadline) {
        if (std::exchange(restarting, false)) {
            THROW_ERROR_EXCEPTION(NRpc::EErrorCode::Unavailable, "Waiting for companion to restart");
        }
        EXPECT_EQ(opened, closed);
        EXPECT_GT(deadline, TInstant::Now() + TDuration::Seconds(5));
        ++opened;
        return TCompanionThrottlerAttempt{
            .Deadline = deadline,
            .Cancellation = New<TCancelableContext>(),
            .Close = BIND([&] {
                ++closed;
            }),
        };
    });
    EXPECT_EQ(client->DoProcessWithCompanionSync(request, reporter)->Status, ECompanionResponseStatus::JobNotFound);
    EXPECT_EQ(2, closed);

    request->SendJobInfo = true;
    EXPECT_EQ(client->DoProcessWithCompanionSync(request, reporter)->Status, ECompanionResponseStatus::Ok);
    EXPECT_EQ(3, closed);

    request->SendJobInfo = false;
    request->NoThrottlers = true;
    request->OpenThrottlerAttempt = {};
    EXPECT_EQ(client->DoProcessWithCompanionSync(request, reporter)->Status, ECompanionResponseStatus::Ok);
    EXPECT_EQ(3, closed);

    request->NoThrottlers = false;
    int failed = 0;
    request->OpenThrottlerAttempt = BIND([&] (TInstant) -> TCompanionThrottlerAttempt {
        ++failed;
        THROW_ERROR_EXCEPTION("Job was removed");
    });
    EXPECT_THROW_WITH_SUBSTRING(client->DoProcessWithCompanionSync(request, reporter), "Job was removed");
    EXPECT_EQ(1, failed);
}

////////////////////////////////////////////////////////////////////////////////

class TBatchSizeLimitTestService
    : public NRpc::TServiceBase
{
public:
    TBatchSizeLimitTestService()
        : TServiceBase(GetSyncInvoker(), TCompanionProxy::GetDescriptor(), NLogging::TLogger("BatchSizeLimitTest"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CompanionInfo));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ProcessBatch));
    }

    int GetAttemptCount() const
    {
        return AttemptCount_.load();
    }

private:
    std::atomic<int> AttemptCount_ = 0;

    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, CompanionInfo)
    {
        response->set_status(NProto::NCompanion::RS_OK);
        response->set_payload("{max_batch_request_size=512;}");
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, ProcessBatch)
    {
        ++AttemptCount_;
        *response->mutable_request_id() = request->request_id();
        if (request->Attachments().empty()) {
            *response->mutable_job_id() = request->job_id();
            response->mutable_metrics()->set_allocated_bytes(0);
            response->mutable_metrics()->set_cpu_time_ns(0);
            response->set_status(NProto::NCompanion::RS_OK);
            response->Attachments().push_back(TSharedRef::FromString(std::string(1_KB, 'x')));
            context->Reply();
            return;
        }
        response->Attachments().push_back(TSharedRef::FromString(std::string("payload")));
        const auto bodySize = response->ByteSizeLong();
        ValidateCompanionBatchRpcSize(bodySize, response->Attachments(), bodySize);
        context->Reply();
    }
};

TEST(TCompanionClientTest, AggregateRequestLimitAndRemoteBatchSizeLimitError)
{
    TTempDir socketDirectory;
    const auto socketPath = (socketDirectory.Path() / "rpc.sock").GetPath();
    auto server = NRpc::NBus::CreateBusServer(
        NBus::NTcp::CreateBusServer(NBus::NTcp::TBusServerConfig::CreateUds(socketPath)));
    auto service = New<TBatchSizeLimitTestService>();
    server->RegisterService(service);
    server->Start();
    auto stopServer = Finally([&] {
        NConcurrency::WaitFor(server->Stop()).ThrowOnError();
    });

    auto config = New<TCompanionExecutionConfig>();
    config->Transport = ECompanionTransport::YTRpc;
    config->UnixDomainSocketPath = socketPath;
    const auto backoffOptions = TExponentialBackoffOptions{
        .InvocationCount = 2,
        .MinBackoff = TDuration::MilliSeconds(1),
        .MaxBackoff = TDuration::MilliSeconds(1),
    };
    const auto statusProfiler = CreateSyncStatusProfiler();

    auto request = New<TCompanionProcessRequest>();
    request->ComputationId = TComputationId("test");
    request->JobId = TJobId(TGuid::Create());
    request->ComputationSpec = New<TComputationSpec>();

    constexpr size_t SmallLimit = 512;
    request->ExternalStates["state"] = {
        .StateName = "state",
        .StateItems = {{
            .Key = MakeKey(ui64{1}),
            .State = TSharedRef::FromString(std::string(SmallLimit - 1, 'x')),
        }},
        .Format = EStateFormat::Proto,
    };
    auto limitedClient = New<TCompanionClient>(
        *config,
        /*address*/ "",
        /*timeout*/ TDuration::Seconds(5),
        /*processBatchTimeout*/ TDuration::Seconds(5),
        backoffOptions,
        statusProfiler,
        NProfiling::TProfiler{},
        SmallLimit);
    EXPECT_THROW_WITH_ERROR_CODE(
        limitedClient->DoProcessWithCompanionSync(request, nullptr),
        EErrorCode::CompanionBatchTooLarge);
    EXPECT_EQ(service->GetAttemptCount(), 0);

    int opened = 0;
    request->OpenThrottlerAttempt = BIND([&] (TInstant) -> TCompanionThrottlerAttempt {
        ++opened;
        THROW_ERROR_EXCEPTION(NRpc::EErrorCode::Unavailable, "Waiting for companion to restart");
    });
    EXPECT_THROW_WITH_ERROR_CODE(
        limitedClient->DoProcessWithCompanionSync(request, nullptr),
        EErrorCode::CompanionBatchTooLarge);
    EXPECT_EQ(opened, 0);
    EXPECT_EQ(service->GetAttemptCount(), 0);

    request->OpenThrottlerAttempt = {};
    auto client = New<TCompanionClient>(
        *config,
        /*address*/ "",
        /*timeout*/ TDuration::Seconds(5),
        /*processBatchTimeout*/ TDuration::Seconds(5),
        backoffOptions,
        statusProfiler);
    EXPECT_THROW_WITH_ERROR_CODE(
        client->DoProcessWithCompanionSync(request, nullptr),
        EErrorCode::CompanionBatchTooLarge);
    EXPECT_EQ(service->GetAttemptCount(), 1);

    // The peer's smaller receive budget only limits requests, including metadata.
    EXPECT_EQ(client->GetCompanionInfo()->MaxBatchRequestSize, SmallLimit);
    EXPECT_THROW_WITH_ERROR_CODE(
        client->DoProcessWithCompanionSync(request, nullptr),
        EErrorCode::CompanionBatchTooLarge);
    EXPECT_EQ(service->GetAttemptCount(), 1);

    request->ExternalStates.clear();
    auto response = client->DoProcessWithCompanionSync(request, New<TMetricsReporter>());
    EXPECT_EQ(response->Status, ECompanionResponseStatus::Ok);
    EXPECT_EQ(service->GetAttemptCount(), 2);
}

////////////////////////////////////////////////////////////////////////////////

class TTimeoutTestService
    : public NRpc::TServiceBase
{
public:
    TTimeoutTestService()
        : TServiceBase(GetSyncInvoker(), TCompanionProxy::GetDescriptor(), NLogging::TLogger("TimeoutTest"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CompanionInfo));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ProcessBatch));
    }

private:
    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, CompanionInfo)
    {
        EXPECT_EQ(context->GetTimeout(), TDuration::Seconds(5));
        response->set_status(NProto::NCompanion::RS_OK);
        response->set_payload("{}");
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, ProcessBatch)
    {
        EXPECT_EQ(context->GetTimeout(), TDuration::Seconds(20));
        context->Reply(TError("Batch received"));
    }
};

TEST(TCompanionClientTest, ProcessBatchTimeoutDoesNotAffectControlRequests)
{
    TTempDir socketDirectory;
    auto config = New<TCompanionExecutionConfig>();
    config->Transport = ECompanionTransport::YTRpc;
    config->UnixDomainSocketPath = (socketDirectory.Path() / "rpc.sock").GetPath();
    auto server = NRpc::NBus::CreateBusServer(
        NBus::NTcp::CreateBusServer(NBus::NTcp::TBusServerConfig::CreateUds(*config->UnixDomainSocketPath)));
    server->RegisterService(New<TTimeoutTestService>());
    server->Start();
    auto stopServer = Finally([&] {
        NConcurrency::WaitFor(server->Stop()).ThrowOnError();
    });

    auto client = New<TCompanionClient>(
        *config,
        /*address*/ "",
        /*timeout*/ TDuration::Seconds(5),
        /*processBatchTimeout*/ TDuration::Seconds(20),
        TExponentialBackoffOptions{.InvocationCount = 0},
        CreateSyncStatusProfiler());

    auto request = New<TCompanionProcessRequest>();
    request->ComputationId = TComputationId("test");
    request->JobId = TJobId(TGuid::Create());
    request->ComputationSpec = New<TComputationSpec>();
    EXPECT_THROW_WITH_SUBSTRING(client->DoProcessWithCompanionSync(request, nullptr), "Batch received");
    EXPECT_NO_THROW(client->GetCompanionInfo());
}

////////////////////////////////////////////////////////////////////////////////

TEST(TCompanionResourceModelTest, InitResourceCommandArgRoundTrip)
{
    TInitResourceCommandArg arg;
    arg.IncarnationId = TResourceInstanceId(TGuid::Create());
    arg.IncarnationGeneration = 5;
    arg.ConfigurationGeneration = 17;
    arg.Spec = ConvertTo<TResourceSpecPtr>(TYsonString(TStringBuf(R""""(
        {
            resource_class_name="NYT::NFlow::NCompanion::TCompanionResource";
            parameters={
                companion_resource_class="com.example.MyResource";
            };
        }
    )"""")));
    arg.DynamicSpec = ConvertTo<TDynamicResourceSpecPtr>(TYsonString(TStringBuf(R""""(
        {
            parameters={
                threshold=42;
            };
        }
    )"""")));
    TCompanionResourceInstanceReference dependency;
    dependency.ResourceId = "dependency";
    dependency.IncarnationId = TResourceInstanceId(TGuid::Create());
    dependency.ConfigurationGeneration = 9;
    dependency.Alias = TResourceId("Dictionary");
    arg.Dependencies.push_back(dependency);
    arg.ResourceRevision = New<TResourceRevision>();
    arg.ResourceRevision->RevisionId = 11;
    arg.ResourceRevision->Spec = ConvertToNode(TYsonString(TStringBuf("{path=\"prepared\"}")));

    auto parsed = ConvertTo<TInitResourceCommandArg>(ConvertToYsonString(arg));
    EXPECT_EQ(arg.IncarnationId, parsed.IncarnationId);
    EXPECT_EQ(5u, parsed.IncarnationGeneration);
    EXPECT_EQ(17u, parsed.ConfigurationGeneration);
    ASSERT_EQ(1u, parsed.Dependencies.size());
    EXPECT_EQ(TResourceId("dependency"), parsed.Dependencies[0].ResourceId);
    EXPECT_EQ(dependency.IncarnationId, parsed.Dependencies[0].IncarnationId);
    EXPECT_EQ(9u, parsed.Dependencies[0].ConfigurationGeneration);
    ASSERT_TRUE(parsed.Dependencies[0].Alias);
    EXPECT_EQ(TResourceId("Dictionary"), *parsed.Dependencies[0].Alias);
    EXPECT_EQ(
        "NYT::NFlow::NCompanion::TCompanionResource",
        parsed.Spec->ResourceClassName);
    EXPECT_EQ(
        "com.example.MyResource",
        parsed.Spec->Parameters->GetChildValueOrThrow<std::string>("companion_resource_class"));
    EXPECT_EQ(42, parsed.DynamicSpec->Parameters->GetChildValueOrThrow<i64>("threshold"));
    ASSERT_TRUE(parsed.ResourceRevision);
    EXPECT_EQ(11, parsed.ResourceRevision->RevisionId);
    EXPECT_EQ(
        "prepared",
        parsed.ResourceRevision->Spec->AsMap()->GetChildValueOrThrow<std::string>("path"));
}

TEST(TCompanionResourceModelTest, InitResourceCommandArgThrowsOnUnrecognized)
{
    EXPECT_THROW(
        ConvertTo<TInitResourceCommandArg>(TYsonString(TStringBuf(R""""(
            {
                spec={resource_class_name="C"};
                dynamic_spec={};
                unexpected_field=1;
            }
        )""""))),
        std::exception);
}

TEST(TCompanionResourceModelTest, LifecycleArgumentsUseRegisteredDefaults)
{
    auto init = ConvertTo<TInitResourceCommandArg>(TYsonString(TStringBuf(R""""(
        {
            spec={resource_class_name="C"};
            dynamic_spec={};
            incarnation_id="1-2-3-4";
        }
    )"""")));
    EXPECT_EQ(0u, init.IncarnationGeneration);
    EXPECT_EQ(0u, init.ConfigurationGeneration);
    EXPECT_FALSE(init.ResourceRevision);
}

TEST(TCompanionResourceModelTest, ResourceReferenceProtoRoundTrip)
{
    TCompanionResourceInstanceReference reference;
    reference.ResourceId = "resource";
    reference.IncarnationId = TResourceInstanceId(TGuid::Create());
    reference.ConfigurationGeneration = 7;
    reference.Alias = TResourceId("alias");

    NProto::NCompanion::TCompanionResourceInstanceReference protoReference;
    ToProto(&protoReference, reference);
    TCompanionResourceInstanceReference parsed;
    FromProto(&parsed, protoReference);

    EXPECT_EQ(reference, parsed);
}

TEST(TCompanionResourceModelTest, UnloadResourceCommandArgRoundTrip)
{
    TUnloadResourceCommandArg arg;
    arg.IncarnationId = TResourceInstanceId(TGuid::Create());

    arg.IncarnationGeneration = 17;
    auto parsed = ConvertTo<TUnloadResourceCommandArg>(ConvertToYsonString(arg));
    EXPECT_EQ(arg.IncarnationId, parsed.IncarnationId);
    EXPECT_EQ(arg.IncarnationGeneration, parsed.IncarnationGeneration);

    auto initial = ConvertTo<TUnloadResourceCommandArg>(TYsonString(TStringBuf(R"({incarnation_id="1-2-3-4";})")));
    EXPECT_EQ(0u, initial.IncarnationGeneration);
}

TEST(TCompanionResourceModelTest, ResourceReferenceThrowsOnUnrecognized)
{
    EXPECT_THROW(
        ConvertTo<TCompanionResourceInstanceReference>(TYsonString(TStringBuf(R""""(
            {
                resource_id="resource";
                incarnation_id="1-2-3-4";
                configuration_generation=1;
                unexpected_field=1;
            }
        )""""))),
        std::exception);
}

} // namespace
} // namespace NYT::NFlow::NCompanion
