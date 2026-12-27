#include <yt/yql/providers/ytflow/gateway/yql_ytflow_config_clusters.h>
#include <yt/yql/providers/ytflow/gateway/yql_ytflow_utils.h>

#include <yt/yql/providers/ytflow/provider/yql_ytflow_configuration.h>

#include <yql/essentials/providers/common/proto/gateways_config.pb.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <utility>

namespace NYql::NYtflow::NPrivate {
namespace {

TEST(TCancelablePreparation, WrapsTypedContinuation)
{
    auto context = NYT::New<NYT::TCancelableContext>();
    auto input = NYT::NewPromise<int>();
    bool called = false;
    auto future = input.ToFuture().Apply(WrapCancelableAction(context, BIND([&] (int value) {
        called = true;
        return NYT::MakeFuture(value + 1);
    })));
    context->Cancel(NYT::TError("stopped"));
    input.Set(42);
    EXPECT_FALSE(future.GetOrCrash().IsOK());
    EXPECT_FALSE(called);
}

TEST(TCancelablePreparation, DoesNotInvokeCanceledAction)
{
    auto context = NYT::New<NYT::TCancelableContext>();
    bool called = false;
    context->Cancel(NYT::TError("stopped"));
    EXPECT_ANY_THROW(InvokeCancelableAction(context, BIND([&] {
        called = true;
    })));
    EXPECT_FALSE(called);
}

TEST(TCancelablePreparation, DrainsAfterFailure)
{
    auto context = NYT::New<NYT::TCancelableContext>();
    auto first = NYT::NewPromise<void>();
    auto second = NYT::NewPromise<void>();
    bool canceled = false;

    second.OnCanceled(BIND([&] (const NYT::TError&) { canceled = true; }));
    auto future = AwaitCompletion({first.ToFuture(), second.ToFuture()}, context);

    first.Set(NYT::TError("request failed"));
    EXPECT_TRUE(context->IsCanceled());
    EXPECT_FALSE(future.IsSet());

    future.Cancel(NYT::TError("stop waiting"));
    EXPECT_FALSE(future.IsSet());
    EXPECT_FALSE(canceled);
    second.Set();

    EXPECT_EQ(future.GetOrCrash().GetMessage(), "request failed");
}

TEST(TCancelablePreparation, WaitsForSuccess)
{
    auto context = NYT::New<NYT::TCancelableContext>();
    EXPECT_TRUE(AwaitCompletion({}, context).GetOrCrash().IsOK());

    auto pending = NYT::NewPromise<void>();
    auto future = AwaitCompletion({NYT::OKFuture, pending.ToFuture()}, context);
    EXPECT_FALSE(future.IsSet());

    pending.Set();
    EXPECT_TRUE(future.GetOrCrash().IsOK());
    EXPECT_FALSE(context->IsCanceled());
}

::testing::AssertionResult DispatchSetting(
    TYtflowConfiguration& config,
    TString name,
    TString value)
{
    TString error;
    const bool dispatched = config.Dispatch(
        NCommon::ALL_CLUSTERS,
        name,
        TMaybe<TString>(std::move(value)),
        NCommon::ISettingDispatcher::EStage::STATIC,
        [&error](const TString& message, bool) {
            error = message;
            return false;
        });

    if (!dispatched) {
        return ::testing::AssertionFailure() << error;
    }

    return ::testing::AssertionSuccess();
}

TEST(TLogbrokerConsumerPath, HintWorksWithoutPragma)
{
    TYtflowConfiguration config;
    EXPECT_EQ("account/consumer", ResolveLogbrokerConsumerPath(config, "account/consumer"));
    EXPECT_THROW(ResolveLogbrokerConsumerPath(config, {}), std::exception);
}

TEST(TLogbrokerConsumerPath, HintOverridesPragma)
{
    TYtflowConfiguration config;
    ASSERT_TRUE(DispatchSetting(config, "LogbrokerConsumerPath", "default-consumer"));
    EXPECT_EQ("default-consumer", ResolveLogbrokerConsumerPath(config, TString{}));
    EXPECT_EQ("hint-consumer", ResolveLogbrokerConsumerPath(config, "hint-consumer"));
}

TEST(TYtConsumerRichPath, UsesCanonicalPipelinePathAndRealCluster)
{
    auto config = MakeIntrusive<TYtflowConfiguration>();
    ASSERT_TRUE(DispatchSetting(*config, "Cluster", "primary"));
    ASSERT_TRUE(DispatchSetting(
        *config,
        "PipelinePath",
        "home/test/pipeline"));

    TYtflowGatewayConfig gatewayConfig;
    auto* clusterMapping = gatewayConfig.AddClusterMapping();
    clusterMapping->SetName("primary");
    clusterMapping->SetRealName("primary-cluster");
    clusterMapping->SetProxyUrl("primary-cluster.example.com");
    const TConfigClusters configClusters(gatewayConfig);

    const auto consumerPath = MakeYtConsumerRichPath(*config, configClusters);

    ASSERT_EQ(
        "//home/test/pipeline/yql_ytflow/consumers/default_consumer",
        consumerPath.GetPath());
    ASSERT_TRUE(consumerPath.GetCluster());
    ASSERT_EQ("primary-cluster", *consumerPath.GetCluster());
}

TEST(TYtConsumerRichPath, PreservesExplicitRealConsumerCluster)
{
    auto config = MakeIntrusive<TYtflowConfiguration>();
    ASSERT_TRUE(DispatchSetting(*config, "Cluster", "primary"));
    ASSERT_TRUE(DispatchSetting(
        *config,
        "PipelinePath",
        "//home/test/pipeline"));
    ASSERT_TRUE(DispatchSetting(
        *config,
        "YtConsumerPath",
        "//home/test/pragma-consumer"));

    TYtflowGatewayConfig gatewayConfig;
    auto* pipelineClusterMapping = gatewayConfig.AddClusterMapping();
    pipelineClusterMapping->SetName("primary");
    pipelineClusterMapping->SetRealName("primary-cluster");
    pipelineClusterMapping->SetProxyUrl("primary-cluster.example.com");
    auto* consumerClusterMapping = gatewayConfig.AddClusterMapping();
    consumerClusterMapping->SetName("remote");
    consumerClusterMapping->SetRealName("remote-cluster");
    consumerClusterMapping->SetProxyUrl("remote-cluster.example.com");
    const TConfigClusters configClusters(gatewayConfig);

    const auto consumerPath = MakeYtConsumerRichPath(
        *config, configClusters, "<cluster=\"remote-cluster\";>//home/test/custom-consumer");

    ASSERT_EQ("//home/test/custom-consumer", consumerPath.GetPath());
    ASSERT_TRUE(consumerPath.GetCluster());
    ASSERT_EQ("remote-cluster", *consumerPath.GetCluster());
    EXPECT_EQ("remote", configClusters.GetAlias(TString(*consumerPath.GetCluster())));

    const auto unmappedPath = MakeYtConsumerRichPath(
        *config, configClusters, "<cluster=\"remote\";>//home/test/custom-consumer");
    ASSERT_TRUE(unmappedPath.GetCluster());
    EXPECT_EQ("remote", *unmappedPath.GetCluster());
    EXPECT_THROW(configClusters.GetAlias("unknown-cluster"), std::exception);
}

TEST(TYtConsumerRichPath, RejectsConsumerClusterInPragma)
{
    TYtflowConfiguration config;
    ASSERT_TRUE(DispatchSetting(config, "Cluster", "primary"));
    ASSERT_TRUE(DispatchSetting(
        config,
        "YtConsumerPath",
        "<cluster=\"remote\";>//tmp/consumer"));

    TConfigClusters configClusters{TYtflowGatewayConfig{}};
    EXPECT_THROW(MakeYtConsumerRichPath(config, configClusters), std::exception);
}

TEST(TYtConsumerRichPath, HintOverridesPragmaAndInheritsPipelineCluster)
{
    TYtflowConfiguration config;
    ASSERT_TRUE(DispatchSetting(config, "Cluster", "primary"));
    ASSERT_TRUE(DispatchSetting(config, "PathPrefix", "//home/test/"));
    ASSERT_TRUE(DispatchSetting(config, "YtConsumerPath", "//tmp/pragma-consumer"));

    TYtflowGatewayConfig gatewayConfig;

    auto* mapping = gatewayConfig.AddClusterMapping();
    mapping->SetName("primary");
    mapping->SetRealName("primary-cluster");
    mapping->SetProxyUrl("primary.example.com");

    TConfigClusters configClusters(gatewayConfig);

    auto fallback = MakeYtConsumerRichPath(config, configClusters);
    EXPECT_EQ("//tmp/pragma-consumer", fallback.GetPath());
    EXPECT_EQ("primary-cluster", *fallback.GetCluster());

    auto hint = MakeYtConsumerRichPath(config, configClusters, "hint-consumer");
    EXPECT_EQ("//home/test/hint-consumer", hint.GetPath());
    EXPECT_EQ("primary-cluster", *hint.GetCluster());
}

class TYtProducerRichPath : public testing::Test {
protected:
    TYtflowConfiguration Config_;

    void SetUp() override
    {
        ASSERT_TRUE(DispatchSetting(Config_, "PathPrefix", "//home/test/"));
    }
};

TEST_F(TYtProducerRichPath, UsesQueueClusterAndCanonicalPath)
{
    auto path = MakeYtProducerRichPath("producer", "remote-cluster", Config_);

    EXPECT_EQ("//home/test/producer", path.GetPath());
    ASSERT_TRUE(path.GetCluster());
    EXPECT_EQ("remote-cluster", *path.GetCluster());
}

TEST_F(TYtProducerRichPath, RequiresExplicitProducer)
{
    EXPECT_THROW(MakeYtProducerRichPath("", "remote-cluster", Config_), std::exception);
}

} // namespace
} // namespace NYql::NYtflow::NPrivate
