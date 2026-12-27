#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/companion/server/monitoring.h>
#include <yt/yt/flow/library/cpp/companion/server/server.h>

#include <yt/yt/flow/library/cpp/companion/client/companion_client_detail.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>
#include <yt/yt/flow/library/cpp/companion/client/companion_proxy.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/http/config.h>
#include <yt/yt/core/http/server.h>

#include <yt/yt/core/misc/finally.h>

#include <library/cpp/testing/common/network.h>

#include <util/folder/tempdir.h>

namespace NYT::NFlow::NCompanionServer {
namespace {

using namespace NYTree;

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

} // namespace
} // namespace NYT::NFlow::NCompanionServer
