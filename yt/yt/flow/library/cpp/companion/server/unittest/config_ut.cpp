#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/companion/server/config.h>

#include <yt/yt/flow/library/cpp/misc/node_info.h>

#include <yt/yt/flow/library/cpp/companion/server/unittest/env_guard.h>

#include <yt/yt/core/http/config.h>
#include <yt/yt/core/https/config.h>

#include <util/system/env.h>

namespace NYT::NFlow::NCompanionServer {
namespace {

////////////////////////////////////////////////////////////////////////////////

using TCompanionEnvConfigTest = NTesting::TCompanionEnvGuardTest;

TEST_F(TCompanionEnvConfigTest, ParsesFullConfig)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv(
        "YT_FLOW_COMPANION_CONFIG",
        R"({transport="yt_rpc";unix_domain_socket_path="/tmp/companion.sock";cluster_url="localhost:1234";pipeline_path="//tmp/pipeline"})");

    auto config = LoadCompanionExecutionConfigFromEnv();
    EXPECT_EQ(config->Port, 0);
    EXPECT_EQ(config->UnixDomainSocketPath, "/tmp/companion.sock");
    EXPECT_EQ(config->CompanionProcessCount, 0);
    EXPECT_FALSE(config->ProcessingThreadCount);
    EXPECT_EQ(config->ClusterUrl, "localhost:1234");
    EXPECT_EQ(config->PipelinePath, "//tmp/pipeline");
    EXPECT_TRUE(config->HttpClientConfig);
    EXPECT_TRUE(config->HttpsClientConfig);
    EXPECT_EQ(config->HttpPollerThreads, 1);
}

TEST_F(TCompanionEnvConfigTest, ParsesNodeCpuBudget)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv(
        "YT_FLOW_COMPANION_CONFIG",
        R"({transport="yt_rpc";port=12345;node_info={vcpu_factor=1.5;vcpu_limit=6000}})");

    auto config = LoadCompanionExecutionConfigFromEnv();
    ASSERT_TRUE(config->NodeInfo);
    EXPECT_EQ(config->NodeInfo->GetCpuCount(), 4);
}

TEST_F(TCompanionEnvConfigTest, ProcessingThreadCount)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv("YT_FLOW_COMPANION_CONFIG", R"({transport="yt_rpc";port=12345;processing_thread_count=4})");
    EXPECT_EQ(LoadCompanionExecutionConfigFromEnv()->ProcessingThreadCount, 4);

    for (const auto& value : {"0", "-1", "2147483648", "%true", "1.5"}) {
        SetEnv("YT_FLOW_COMPANION_CONFIG", Format(R"({transport="yt_rpc";port=12345;processing_thread_count=%v})", value));
        EXPECT_THROW_WITH_SUBSTRING(
            LoadCompanionExecutionConfigFromEnv(),
            "processing_thread_count");
    }
}

TEST_F(TCompanionEnvConfigTest, ParsesHttpSettings)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv(
        "YT_FLOW_COMPANION_CONFIG",
        R"({transport="yt_rpc";unix_domain_socket_path="/tmp/companion.sock";http_poller_threads=2;https_client_config={allow_http=%true}})");

    auto config = LoadCompanionExecutionConfigFromEnv();
    EXPECT_EQ(config->HttpPollerThreads, 2);
    EXPECT_TRUE(config->HttpsClientConfig->AllowHttp);
}

TEST_F(TCompanionEnvConfigTest, MissingModeThrows)
{
    SetEnv("YT_FLOW_MODE", "");
    SetEnv("YT_FLOW_COMPANION_CONFIG", "{port=12345}");
    EXPECT_THROW_WITH_SUBSTRING(
        LoadCompanionExecutionConfigFromEnv(),
        "YT_FLOW_MODE");
}

TEST_F(TCompanionEnvConfigTest, ControllerModeAllowed)
{
    SetEnv("YT_FLOW_MODE", "Controller");
    SetEnv("YT_FLOW_COMPANION_CONFIG", R"({transport="yt_rpc";unix_domain_socket_path="/tmp/companion.sock"})");
    EXPECT_EQ(LoadCompanionExecutionConfigFromEnv()->UnixDomainSocketPath, "/tmp/companion.sock");
}

TEST_F(TCompanionEnvConfigTest, InvalidModeThrows)
{
    SetEnv("YT_FLOW_MODE", "Runner");
    SetEnv("YT_FLOW_COMPANION_CONFIG", "{port=12345}");
    EXPECT_THROW_WITH_SUBSTRING(
        LoadCompanionExecutionConfigFromEnv(),
        "expected Worker or Controller");
}

TEST_F(TCompanionEnvConfigTest, MissingConfigThrows)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv("YT_FLOW_COMPANION_CONFIG", "");
    EXPECT_THROW_WITH_SUBSTRING(
        LoadCompanionExecutionConfigFromEnv(),
        "YT_FLOW_COMPANION_CONFIG");
}

TEST_F(TCompanionEnvConfigTest, ParsesTcpConfig)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv("YT_FLOW_COMPANION_CONFIG", R"({transport="yt_rpc";port=12345})");
    auto config = LoadCompanionExecutionConfigFromEnv();
    EXPECT_EQ(config->Port, 12345);
    EXPECT_FALSE(config->UnixDomainSocketPath);
}

TEST_F(TCompanionEnvConfigTest, MissingEndpointThrows)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv("YT_FLOW_COMPANION_CONFIG", R"({transport="yt_rpc"})");
    EXPECT_THROW_WITH_SUBSTRING(
        LoadCompanionExecutionConfigFromEnv(),
        "TCP RPC requires a port");
}

TEST_F(TCompanionEnvConfigTest, InvalidUnixSocketPathDoesNotFallBackToTcp)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv("YT_FLOW_COMPANION_CONFIG", R"({transport="yt_rpc";port=12345;unix_domain_socket_path="relative.sock"})");
    EXPECT_THROW_WITH_SUBSTRING(
        LoadCompanionExecutionConfigFromEnv(),
        "unix_domain_socket_path must be absolute");
}

TEST_F(TCompanionEnvConfigTest, GrpcTransportThrows)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv("YT_FLOW_COMPANION_CONFIG", R"({transport="grpc";unix_domain_socket_path="/tmp/companion.sock"})");
    EXPECT_THROW_WITH_SUBSTRING(
        LoadCompanionExecutionConfigFromEnv(),
        "requires transport yt_rpc");
}

TEST_F(TCompanionEnvConfigTest, ExplicitSingleProcessAllowed)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv("YT_FLOW_COMPANION_CONFIG", R"({transport="yt_rpc";unix_domain_socket_path="/tmp/companion.sock";companion_process_count=1})");
    EXPECT_EQ(LoadCompanionExecutionConfigFromEnv()->CompanionProcessCount, 1);
}

TEST_F(TCompanionEnvConfigTest, PreForkCountThrows)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv("YT_FLOW_COMPANION_CONFIG", R"({transport="yt_rpc";unix_domain_socket_path="/tmp/companion.sock";companion_process_count=4})");
    EXPECT_THROW_WITH_SUBSTRING(
        LoadCompanionExecutionConfigFromEnv(),
        "companion_process_count");
}

TEST_F(TCompanionEnvConfigTest, MalformedYsonThrows)
{
    SetEnv("YT_FLOW_MODE", "Worker");
    SetEnv("YT_FLOW_COMPANION_CONFIG", "{port=");
    EXPECT_THROW_WITH_SUBSTRING(
        LoadCompanionExecutionConfigFromEnv(),
        "Failed to parse YT_FLOW_COMPANION_CONFIG");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanionServer
