#include <yt/yql/providers/ytflow/gateway/yql_ytflow.h>

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>

#include <yt/yt/client/unittests/mock/client.h>
#include <yt/yt/client/unittests/mock/transaction.h>

#include <yql/essentials/providers/common/proto/gateways_config.pb.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <atomic>


namespace NYql::NYtflow {

namespace {

using namespace NNodes;
using namespace NYT;
using namespace NYT::NApi;

using ::testing::_;
using ::testing::Return;

class TTestClientsCache
    : public IYtClientsCache
{
public:
    IClientPtr Pipeline;
    IClientPtr Runtime;

    IClientPtr GetClient(const TString& cluster, const TString& token) override
    {
        EXPECT_EQ(token, "token");
        if (cluster == "runtime" || cluster == "real-runtime") {
            return Runtime;
        }
        EXPECT_TRUE(cluster == "primary" || cluster == "real-primary");
        return Pipeline;
    }
};

class TMockWorkerRunner
    : public IYtflowWorkerRunner
{
public:
    MOCK_METHOD(TNode, Run, (const TNode&, (const THashMap<TString, TString>&)), (override));
};

class TResultGatewayTest
    : public ::testing::Test
{
protected:
    TExprContext Ctx_;
    TTypeAnnotationContext Types_;
    TYtflowConfiguration::TPtr Config_ = MakeIntrusive<TYtflowConfiguration>();
    NYT::TIntrusivePtr<::testing::StrictMock<TMockClient>> Pipeline_ = New<::testing::StrictMock<TMockClient>>();
    NYT::TIntrusivePtr<::testing::StrictMock<TMockClient>> Runtime_ = New<::testing::StrictMock<TMockClient>>();
    NYT::TIntrusivePtr<::testing::StrictMock<TMockTransaction>> Transaction_ = New<::testing::StrictMock<TMockTransaction>>();
    IYtflowGateway::TPtr Gateway_;
    NYT::TIntrusivePtr<TTestClientsCache> Cache_ = New<TTestClientsCache>();
    const NYT::TIntrusivePtr<::testing::StrictMock<TMockWorkerRunner>> WorkerRunner_ =
        New<::testing::StrictMock<TMockWorkerRunner>>();
    TPromise<void> Started_ = NewPromise<void>();
    TPromise<void> Release_ = NewPromise<void>();
    bool BlockWorker_ = false;
    bool FailWorker_ = false;
    std::atomic<int> WorkerCalls_ = 0;

    void SetUp() override
    {
        for (const auto& [name, value] : TVector<std::pair<TString, TString>>{
                {"Cluster", "primary"},
                {"RuntimeCluster", "runtime"},
                {"Auth", "token"},
                {"PipelinePath", "pipeline"},
                {"PathPrefix", "//prefix/"},
                {"_RpcTimeout", "10s"},
                {"_LogbrokerPollingTimeout", "30s"},
                {"ResultTimeout", "2m"},
                {"_ResultTransactionTimeout", "1m"},
                {"_ResultTransactionPingPeriod", "10s"},
                {"_ResultCleanupBackoffInvocationCount", "10"},
                {"_ResultCleanupBackoffMin", "1s"},
                {"_ResultCleanupBackoffMax", "5s"},
                {"_ResultCleanupBackoffMultiplier", "1.5"},
                {"_ResultCleanupBackoffJitter", "0.1"},
                {"_ResultRowsLimit", "1000"},
                {"_ResultReadMaxRowCount", "1024"},
                {"_ResultReadMaxDataWeight", "4M"},
                {"_ResultReadPollInterval", "100ms"},
                {"YtPartitionCount", "1"},
                {"_LogsDirectory", "logs"},
                {"GracefulUpdate", "false"},
                {"ControllerCount", "1"},
                {"ControllerCpuLimit", "1.0"},
                {"ControllerMemoryLimit", "1024"},
                {"ControllerRpcPort", "10001"},
                {"ControllerMonitoringPort", "10002"},
                {"WorkerCount", "1"},
                {"WorkerCpuLimit", "1.0"},
                {"WorkerMemoryLimit", "1024"},
                {"WorkerRpcPort", "10003"},
                {"WorkerMonitoringPort", "10004"},
                {"_ControllerLogLevel", "info"},
                {"_ControllerWriteFullLogsToYT", "true"},
                {"_ControllerWriteLogsToFile", "false"},
                {"_WorkerLogLevel", "info"},
                {"_WorkerWriteLogsToYT", "true"},
                {"_WorkerWriteLogsToFile", "false"},
                {"_RunVanillaOperation", "true"}})
        {
            ASSERT_TRUE(Config_->Dispatch(NCommon::ALL_CLUSTERS, name, value, NCommon::ISettingDispatcher::EStage::STATIC, [] (const TString&, bool) {
                return false;
            }));
        }
        auto cache = Cache_;
        cache->Pipeline = Pipeline_;
        cache->Runtime = Runtime_;
        TYtflowServices services;
        services.Config = std::make_shared<TYtflowGatewayConfig>();
        services.Config->SetGatewayThreads(1);
        for (const auto* name : {"primary", "runtime"}) {
            auto* mapping = services.Config->AddClusterMapping();
            mapping->SetName(name);
            mapping->SetRealName(TString("real-") + name);
            mapping->SetProxyUrl("unused");
        }
        services.YtClientsCache = cache;
        services.WorkerRunner = WorkerRunner_;
        EXPECT_CALL(*WorkerRunner_, Run(_, _)).Times(::testing::AnyNumber()).WillRepeatedly([this] (const TNode& config, const auto&) {
            ++WorkerCalls_;
            if (FailWorker_) {
                ythrow yexception() << "worker failed";
            }
            EXPECT_EQ(config["path"].AsString(), "//prefix/pipeline/yql_ytflow_tmp/pipeline_session");
            EXPECT_EQ(config["operation_transaction_id"].AsString(), "1-2-3-4");
            if (config["run_vanilla"].AsBool()) {
                Started_.TrySet();
                if (BlockWorker_) {
                    Release_.ToFuture().BlockingGet().ThrowOnError();
                }
                return TNode::CreateMap()("operation_id", "5-6-7-8");
            }
            return TNode::CreateMap();
        });
        Gateway_ = CreateYtflowGateway(services);
        Gateway_->OpenSession(IYtflowGateway::TOpenSessionOptions()
                .SessionId("session")
                .Credentials(MakeIntrusive<TCredentials>()));
        EXPECT_CALL(*Transaction_, SubscribeAborted(_)).Times(::testing::AtMost(1));
        EXPECT_CALL(*Transaction_, GetId()).Times(::testing::AnyNumber()).WillRepeatedly(Return(TGuid::FromString("1-2-3-4")));
    }

    void ExpectPreparation()
    {
        EXPECT_CALL(*Pipeline_, NodeExists(_, _)).WillRepeatedly(Return(MakeFuture(false)));
        EXPECT_CALL(*Pipeline_, CreateNode(_, _, _)).WillRepeatedly(Return(MakeFuture(NCypressClient::TNodeId{})));
        EXPECT_CALL(*Pipeline_, MountTable(_, _)).WillRepeatedly(Return(OKFuture));
        EXPECT_CALL(*Pipeline_, SetNode(_, _, _)).WillRepeatedly(Return(OKFuture));
    }

    void ExpectCleanup()
    {
        EXPECT_CALL(*Pipeline_, RemoveNode("//prefix/pipeline/yql_ytflow_tmp/pipeline_session", _))
            .WillOnce([this] (const auto&, const TRemoveNodeOptions& options) {
                EXPECT_TRUE(options.Recursive);
                EXPECT_TRUE(options.Force);
                if (BlockWorker_) {
                    EXPECT_TRUE(Release_.IsSet());
                }
                return OKFuture;
            });
    }

    ::NThreading::TFuture<IYtflowGateway::TResultRunOperationResult> Run()
    {
        auto node = Build<TYtflowResultRun>(Ctx_, TPositionHandle{})
            .World(Ctx_.NewWorld(TPositionHandle{}))
            .ResultSinks()
                .Build()
            .Settings()
                .Build()
            .Done()
            .Ptr();
        return Gateway_->ResultRun(
            node,
            IYtflowGateway::TRunOptions()
                .SessionId("session")
                .IsResultRun(true)
                .Types(&Types_)
                .Config(std::make_shared<const TYtflowSettings>(*Config_)),
            Ctx_);
    }

    ::NThreading::TFuture<void> Close()
    {
        return Gateway_->CloseSession(IYtflowGateway::TCloseSessionOptions().SessionId("session"));
    }
};

TEST_F(TResultGatewayTest, CloseDuringTransactionCreation)
{
    ExpectCleanup();
    auto transaction = NewPromise<ITransactionPtr>();
    EXPECT_CALL(*Runtime_, StartTransaction(NTransactionClient::ETransactionType::Master, _))
        .WillOnce([&] (auto, const TTransactionStartOptions& options) {
            EXPECT_TRUE(options.Ping);
            EXPECT_TRUE(options.AutoAbort);
            Started_.Set();
            return transaction.ToFuture();
        });
    auto result = Run();
    Started_.ToFuture().BlockingGet().ThrowOnError();
    auto closed = Close();
    EXPECT_FALSE(closed.HasValue());
    EXPECT_CALL(*Transaction_, Abort(_)).WillOnce(Return(OKFuture));
    transaction.Set(Transaction_);
    EXPECT_ANY_THROW(closed.GetValueSync());
    EXPECT_ANY_THROW(result.GetValueSync());
    EXPECT_EQ(WorkerCalls_, 0);
}

TEST_F(TResultGatewayTest, CloseDuringOperationMetadataWaitsForRpcAndSkipsPipelineStart)
{
    ExpectPreparation();
    ExpectCleanup();
    auto metadataStarted = NewPromise<void>();
    auto metadata = NewPromise<void>();
    EXPECT_CALL(*Runtime_, StartTransaction(_, _)).WillOnce(Return(MakeFuture<ITransactionPtr>(Transaction_)));
    EXPECT_CALL(*Pipeline_, SetNode("//prefix/pipeline/yql_ytflow_tmp/pipeline_session/@_yql_ytflow_vanilla_info", _, _))
        .WillOnce(Return(OKFuture))
        .WillOnce([&] (const auto&, const auto&, const auto&) {
            metadataStarted.Set();
            return metadata.ToFuture();
        });
    auto result = Run();
    metadataStarted.ToFuture().BlockingGet().ThrowOnError();
    EXPECT_CALL(*Transaction_, Abort(_)).WillOnce(Return(OKFuture));
    auto closed = Close();
    EXPECT_FALSE(closed.HasValue());
    EXPECT_FALSE(result.HasValue());
    EXPECT_FALSE(metadata.IsSet());
    metadata.Set();
    EXPECT_ANY_THROW(closed.GetValueSync());
    EXPECT_ANY_THROW(result.GetValueSync());
    EXPECT_EQ(WorkerCalls_, 1);
}

TEST_F(TResultGatewayTest, CloseDuringWorkerStart)
{
    ExpectCleanup();
    ExpectPreparation();

    BlockWorker_ = true;
    EXPECT_CALL(*Runtime_, StartTransaction(_, _)).WillOnce(Return(MakeFuture<ITransactionPtr>(Transaction_)));

    auto result = Run();
    Started_.ToFuture().BlockingGet().ThrowOnError();
    auto aborted = NewPromise<void>();
    EXPECT_CALL(*Transaction_, Abort(_)).WillOnce([&] (const auto&) {
        aborted.Set();
        return OKFuture;
    });
    auto closed = Close();
    aborted.ToFuture().BlockingGet().ThrowOnError();
    EXPECT_FALSE(closed.HasValue());
    Release_.Set();
    EXPECT_ANY_THROW(closed.GetValueSync());
    EXPECT_ANY_THROW(result.GetValueSync());
    EXPECT_EQ(WorkerCalls_, 1);
}

TEST_F(TResultGatewayTest, CloseAfterSuccessfulLaunch)
{
    ExpectCleanup();
    ExpectPreparation();
    EXPECT_CALL(*Runtime_, StartTransaction(_, _)).WillOnce(Return(MakeFuture<ITransactionPtr>(Transaction_)));
    EXPECT_TRUE(Run().GetValueSync().Success());
    EXPECT_EQ(WorkerCalls_, 2);
    EXPECT_CALL(*Transaction_, Abort(_)).WillOnce(Return(OKFuture));
    Close().GetValueSync();
}

TEST_F(TResultGatewayTest, WorkerFailureInitiatesShutdownAndCleanup)
{
    auto cleaned = NewPromise<void>();
    EXPECT_CALL(*Pipeline_, RemoveNode(_, _)).WillOnce([&] (const auto&, const auto&) {
        cleaned.Set();
        return OKFuture;
    });
    FailWorker_ = true;
    ExpectPreparation();
    EXPECT_CALL(*Runtime_, StartTransaction(_, _)).WillOnce(Return(MakeFuture<ITransactionPtr>(Transaction_)));
    EXPECT_CALL(*Transaction_, Abort(_)).WillOnce(Return(OKFuture));
    EXPECT_ANY_THROW(Run().GetValueSync());
    EXPECT_EQ(WorkerCalls_, 1);
    cleaned.ToFuture().BlockingGet().ThrowOnError();
    EXPECT_ANY_THROW(Close().GetValueSync());
}

TEST_F(TResultGatewayTest, TransactionFailureDoesNotStartPreparation)
{
    ExpectCleanup();
    EXPECT_CALL(*Runtime_, StartTransaction(_, _))
        .WillOnce(Return(MakeFuture<ITransactionPtr>(TError("transaction failed"))));
    EXPECT_ANY_THROW(Run().GetValueSync());
    EXPECT_EQ(WorkerCalls_, 0);
    EXPECT_ANY_THROW(Close().GetValueSync());
}

TEST_F(TResultGatewayTest, CloseWaitsForCleanupAfterPreparationFailure)
{
    auto removed = NewPromise<void>();
    auto cleanupStarted = NewPromise<void>();
    EXPECT_CALL(*Runtime_, StartTransaction(_, _)).WillOnce(Return(MakeFuture<ITransactionPtr>(Transaction_)));
    EXPECT_CALL(*Pipeline_, NodeExists(_, _)).WillOnce(Return(MakeFuture(false)));
    EXPECT_CALL(*Pipeline_, CreateNode(_, _, _))
        .WillOnce(Return(MakeFuture<NCypressClient::TNodeId>(TError("create failed"))));
    EXPECT_CALL(*Transaction_, Abort(_)).WillOnce(Return(OKFuture));
    EXPECT_CALL(*Pipeline_, RemoveNode("//prefix/pipeline/yql_ytflow_tmp/pipeline_session", _))
        .WillOnce([&] (const auto&, const auto&) {
            cleanupStarted.Set();
            return removed.ToFuture();
        });
    EXPECT_ANY_THROW(Run().GetValueSync());
    auto closed = Close();
    cleanupStarted.ToFuture().BlockingGet().ThrowOnError();
    EXPECT_FALSE(closed.HasValue());
    removed.Set();
    EXPECT_ANY_THROW(closed.GetValueSync());
    EXPECT_EQ(WorkerCalls_, 0);
}

TEST_F(TResultGatewayTest, CleanupWaitsForAbortAfterSuccessfulLaunch)
{
    ExpectPreparation();
    EXPECT_CALL(*Runtime_, StartTransaction(_, _)).WillOnce(Return(MakeFuture<ITransactionPtr>(Transaction_)));
    EXPECT_TRUE(Run().GetValueSync().Success());
    auto aborted = NewPromise<void>();
    auto removed = NewPromise<void>();
    auto cleanupStarted = NewPromise<void>();
    EXPECT_CALL(*Transaction_, Abort(_)).WillOnce(Return(aborted.ToFuture()));
    EXPECT_CALL(*Pipeline_, RemoveNode(_, _)).WillOnce([&] (const auto&, const auto&) {
        EXPECT_TRUE(aborted.IsSet());
        cleanupStarted.Set();
        return removed.ToFuture();
    });
    auto closed = Close();
    EXPECT_FALSE(cleanupStarted.IsSet());
    EXPECT_FALSE(closed.HasValue());
    aborted.Set();
    cleanupStarted.ToFuture().BlockingGet().ThrowOnError();
    EXPECT_FALSE(closed.HasValue());
    removed.Set();
    closed.GetValueSync();
}

TEST_F(TResultGatewayTest, ShutdownAndCleanupErrorsAreBothPreserved)
{
    ExpectPreparation();
    EXPECT_CALL(*Runtime_, StartTransaction(_, _)).WillOnce(Return(MakeFuture<ITransactionPtr>(Transaction_)));
    EXPECT_TRUE(Run().GetValueSync().Success());
    EXPECT_CALL(*Transaction_, Abort(_)).WillOnce(Return(MakeFuture<void>(TError("abort failed"))));
    EXPECT_CALL(*Pipeline_, RemoveNode(_, _)).WillOnce(Return(MakeFuture<void>(TError("cleanup failed"))));
    try {
        Close().GetValueSync();
        FAIL() << "Expected finalization failure";
    } catch (const NYT::TErrorException& ex) {
        EXPECT_EQ(ex.Error().GetMessage(), "Failed to finalize result execution");
        ASSERT_EQ(ex.Error().InnerErrors().size(), 2);
        EXPECT_EQ(ex.Error().InnerErrors()[0].GetMessage(), "abort failed");
        EXPECT_FALSE(ex.Error().InnerErrors()[1].IsOK());
        EXPECT_TRUE(TString(ex.what()).Contains("abort failed"));
        EXPECT_TRUE(TString(ex.what()).Contains("cleanup failed"));
    }
}

TEST_F(TResultGatewayTest, AllFinalizationErrorsAreNestedInStageOrder)
{
    const auto createErrorCode = TErrorCode(12345);
    const auto abortErrorCode = TErrorCode(12346);
    const auto cleanupErrorCode = TErrorCode(12347);

    EXPECT_CALL(*Runtime_, StartTransaction(_, _)).WillOnce(Return(MakeFuture<ITransactionPtr>(Transaction_)));
    EXPECT_CALL(*Pipeline_, NodeExists(_, _)).WillOnce(Return(MakeFuture(false)));
    EXPECT_CALL(*Pipeline_, CreateNode(_, _, _))
        .WillOnce(Return(MakeFuture<NCypressClient::TNodeId>(TError(createErrorCode, "create failed"))));
    EXPECT_CALL(*Transaction_, Abort(_))
        .WillOnce(Return(MakeFuture<void>(TError(abortErrorCode, "abort failed"))));
    EXPECT_CALL(*Pipeline_, RemoveNode(_, _))
        .WillOnce(Return(MakeFuture<void>(TError(cleanupErrorCode, "cleanup failed"))));
    TError launchError;
    try {
        Run().GetValueSync();
        FAIL() << "Expected launch failure";
    } catch (const NYT::TErrorException& ex) {
        launchError = ex.Error();
        EXPECT_TRUE(launchError.FindMatching(createErrorCode));
        EXPECT_FALSE(launchError.FindMatching(abortErrorCode));
        EXPECT_FALSE(launchError.FindMatching(cleanupErrorCode));
    }
    try {
        Close().GetValueSync();
        FAIL() << "Expected finalization failure";
    } catch (const NYT::TErrorException& ex) {
        EXPECT_EQ(ex.Error().GetMessage(), "Failed to finalize result execution");
        const auto& errors = ex.Error().InnerErrors();
        ASSERT_EQ(errors.size(), 3);
        EXPECT_EQ(errors[0].GetCode(), launchError.GetCode());
        EXPECT_EQ(errors[0].GetMessage(), launchError.GetMessage());
        EXPECT_TRUE(errors[0].FindMatching(createErrorCode));
        EXPECT_TRUE(errors[1].FindMatching(abortErrorCode));
        EXPECT_TRUE(errors[2].FindMatching(cleanupErrorCode));
    }
}

} // anonymous namespace
} // namespace NYql::NYtflow
