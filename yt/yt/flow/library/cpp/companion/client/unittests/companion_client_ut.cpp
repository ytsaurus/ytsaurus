#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/rpc/bus/server.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/flow/library/cpp/companion/client/batch_codec.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_client.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_client_detail.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>
#include <yt/yt/flow/library/cpp/companion/client/config.h>
#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/resource.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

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

class TBatchSizeLimitTestService
    : public NRpc::TServiceBase
{
public:
    TBatchSizeLimitTestService()
        : TServiceBase(GetSyncInvoker(), TCompanionProxy::GetDescriptor(), NLogging::TLogger("BatchSizeLimitTest"))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ProcessBatch));
    }

    int GetAttemptCount() const
    {
        return AttemptCount_.load();
    }

private:
    std::atomic<int> AttemptCount_ = 0;

    DECLARE_RPC_SERVICE_METHOD(NProto::NCompanion, ProcessBatch)
    {
        ++AttemptCount_;
        *response->mutable_request_id() = request->request_id();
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
            .State = TSharedRef::FromString(std::string(SmallLimit, 'x')),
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

    auto parsed = ConvertTo<TUnloadResourceCommandArg>(ConvertToYsonString(arg));
    EXPECT_EQ(arg.IncarnationId, parsed.IncarnationId);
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
