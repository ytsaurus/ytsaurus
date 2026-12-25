#include <yt/yql/providers/ytflow/gateway/yql_ytflow_prepare.h>
#include <yt/yql/providers/ytflow/gateway/yql_ytflow_prepare_yt.h>

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>

#include <yt/yql/providers/ytflow/integration/interface/yql_ytflow_integration.h>
#include <yt/yql/providers/ytflow/integration/proto/yt.pb.h>

#include <yql/essentials/providers/common/provider/yql_data_provider_impl.h>

#include <yt/yt/client/cypress_client/public.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/invoker_util.h>
#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <google/protobuf/any.pb.h>

#include <functional>
#include <stdexcept>


namespace NYql::NYtflow::NPrepare {

namespace {

using namespace NNodes;
using namespace NYT;
using namespace NYT::NApi;
using namespace NYT::NYTree;

using ::testing::_;
using ::testing::Return;

class TClientsCache
    : public IYtClientsCache
{
public:
    explicit TClientsCache(IClientPtr client)
        : Client_(std::move(client))
    { }

    IClientPtr GetClient(const TString& cluster, const TString& token) override
    {
        EXPECT_EQ(cluster, "real-primary-name");
        EXPECT_EQ(token, "test-token");
        return Client_;
    }

private:
    const IClientPtr Client_;
};

class TPrepareIntegration
    : public TEmptyYtflowIntegration
{
public:
    bool Sorted = false;
    bool DoesExist = false;

    void FillSourceSettings(
        const TExprNode& source,
        google::protobuf::Any& settings,
        TExprContext&) override
    {
        NProto::TYtQueueSourceMessage message;
        message.SetCluster("primary");
        message.SetPath(TString(source.Child(2)->Content()));
        settings.PackFrom(message);
    }

    void FillSinkSettings(
        const TExprNode&,
        google::protobuf::Any& settings,
        TExprContext&) override
    {
        const TString rowType = R"(["StructType";[["payload";["DataType";"String"]]]])";
        if (Sorted) {
            NProto::TYtSortedTableSinkMessage message;
            message.SetCluster("primary");
            message.SetPath("//user/output");
            message.SetRowType(rowType);
            message.SetDoesExist(DoesExist);
            message.AddKeyColumns("payload");
            settings.PackFrom(message);
        } else {
            NProto::TYtQueueSinkMessage message;
            message.SetCluster("primary");
            message.SetPath("//user/output");
            message.SetRowType(rowType);
            message.SetDoesExist(DoesExist);
            settings.PackFrom(message);
        }
    }
};

class TPrepareProvider
    : public TDataProviderBase
{
public:
    TPrepareIntegration Integration;

    TStringBuf GetName() const override
    {
        return "test";
    }

    IYtflowIntegration* GetYtflowIntegration() override
    {
        return &Integration;
    }
};

class TPrepareActionsTest
    : public ::testing::TestWithParam<bool>
{
protected:
    TExprContext ExprContext_;
    const TPositionHandle Pos_ = ExprContext_.AppendPosition(TPosition());
    TTypeAnnotationContext Types_;
    const ::TIntrusivePtr<TPrepareProvider> Provider_ = MakeIntrusive<TPrepareProvider>();
    const TYtflowConfiguration::TPtr Config_ = MakeIntrusive<TYtflowConfiguration>();
    TConfigClusters::TPtr Clusters_;
    const NYT::TIntrusivePtr<::testing::StrictMock<TMockClient>> Client_ =
        New<::testing::StrictMock<TMockClient>>();
    const IYtClientsCachePtr Cache_ = New<TClientsCache>(Client_);
    IYtflowGateway::TRunOptions Options_;

    const TString PipelinePath_ = "//home/test/pipeline";
    const TString ResultPath_ = PipelinePath_ + "/yql_ytflow_tmp/pipeline_session";

    void SetUp() override
    {
        Types_.AddDataSource("test", Provider_);
        Types_.AddDataSink("test", Provider_);

        TYtflowGatewayConfig gatewayConfig;
        auto* mapping = gatewayConfig.AddClusterMapping();
        mapping->SetName("primary");
        mapping->SetRealName("real-primary-name");
        mapping->SetProxyUrl("unused.example.com");

        Clusters_ = MakeIntrusive<TConfigClusters>(gatewayConfig);
        SetConfig("Cluster", "primary");
        SetConfig("Auth", "test-token");
        SetConfig("PipelinePath", GetParam()
            ? "pipeline"
            : TString(PipelinePath_));
        SetConfig("PathPrefix", "//home/test/");
        SetConfig("_RpcTimeout", "10s");
        SetConfig("_ResultCleanupBackoffInvocationCount", "10");
        SetConfig("_ResultCleanupBackoffMin", "1s");
        SetConfig("_ResultCleanupBackoffMax", "5s");
        SetConfig("_ResultCleanupBackoffMultiplier", "1.5");
        SetConfig("_ResultCleanupBackoffJitter", "0.1");
        SetConfig("YtPartitionCount", "2");

        Options_.SessionId("session").Types(&Types_).IsResultRun(true);
    }

    void SetConfig(TString name, TString value)
    {
        ASSERT_TRUE(Config_->Dispatch(
            NCommon::ALL_CLUSTERS,
            name,
            value,
            NCommon::ISettingDispatcher::EStage::STATIC,
            [] (const TString& message, bool) {
                ADD_FAILURE() << message;
                return false;
            }));
    }

    TExprNode::TPtr MakeOutput(TStringBuf column = "payload", bool withSources = false)
    {
        TExprNode::TListType sources;
        if (withSources) {
            for (const auto* path : {"//user/input_0", "//user/input_1"}) {
                auto dataSource = Build<TCoDataSource>(ExprContext_, Pos_)
                    .Category().Value("test").Build()
                    .Done();

                auto read = ExprContext_.NewCallable(Pos_, "TestRead", {
                    ExprContext_.NewWorld(Pos_),
                    dataSource.Ptr(),
                    ExprContext_.NewAtom(Pos_, path),
                });

                sources.push_back(Build<TYtflowPersistentSource>(ExprContext_, Pos_)
                    .Input<TYtflowReadWrap>()
                        .Input(read)
                    .Build()
                    .Done()
                    .Ptr());
            }
        }

        auto operation = Build<TYtflowSourceMap>(ExprContext_, Pos_)
            .World(ExprContext_.NewWorld(Pos_))
            .Sources()
                .Add(sources)
            .Build()
            .Settings().Build()
            .Lambda<TCoLambda>()
                .Args({"stream"})
                .Body("stream")
            .Build()
            .Done();

        auto output = Build<TYtflowOutput>(ExprContext_, Pos_)
            .Settings().Build()
            .Operation(operation)
            .OutputIndex().Value(0).Build()
            .Done()
            .Ptr();

        auto* rowType = ExprContext_.MakeType<TStructExprType>(TVector<const TItemExprType*>{
            ExprContext_.MakeType<TItemExprType>(
                column,
                ExprContext_.MakeType<TDataExprType>(NUdf::EDataSlot::String)),
        });

        output->SetTypeAnn(ExprContext_.MakeType<TListExprType>(rowType));
        return output;
    }

    TExprNode::TPtr MakeResultSink(TStringBuf name, TStringBuf column = "payload", bool withSources = false)
    {
        return Build<TYtflowResultSink>(ExprContext_, Pos_)
            .World(ExprContext_.NewWorld(Pos_))
            .Output(MakeOutput(column, withSources))
            .OutputName().Value(name).Build()
            .Done()
            .Ptr();
    }

    TExprNode::TPtr MakePersistentSink(bool withSources = false)
    {
        auto dataSink = Build<TCoDataSink>(ExprContext_, Pos_)
            .Category().Value("test").Build()
            .Done();

        auto write = ExprContext_.NewCallable(Pos_, "TestWrite", {ExprContext_.NewWorld(Pos_), dataSink.Ptr()});
        return Build<TYtflowPersistentSink>(ExprContext_, Pos_)
            .World(ExprContext_.NewWorld(Pos_))
            .Output(MakeOutput("payload", withSources))
            .Write<TYtflowWriteWrap>()
                .Input(write)
            .Build()
            .Done()
            .Ptr();
    }

    TExprNode::TPtr MakeRun(TExprNode::TListType sinks)
    {
        TExprNode::TListType resultSinks;
        TExprNode::TListType worlds;
        for (const auto& sink : sinks) {
            if (TYtflowResultSink::Match(sink.Get())) {
                resultSinks.push_back(Build<TCoRight>(ExprContext_, Pos_)
                    .Input(sink)
                    .Done().Ptr());
                worlds.push_back(Build<TCoLeft>(ExprContext_, Pos_)
                    .Input(sink)
                    .Done().Ptr());
            } else {
                worlds.push_back(sink);
            }
        }

        return Build<TYtflowResultRun>(ExprContext_, Pos_)
            .World<TCoSync>()
                .Add(std::move(worlds))
            .Build()
            .ResultSinks()
                .Add(std::move(resultSinks))
                .Build()
            .Settings()
                .Build()
            .Done()
            .Ptr();
    }

    void InitAction(const IActionPtr& action, TExprNode::TPtr root, TCancelableContextPtr cancelationContext = {})
    {
        Options_.Config(std::make_shared<const TYtflowSettings>(*Config_));
        if (!cancelationContext && Options_.IsResultRun()) {
            cancelationContext = New<TCancelableContext>();
        }
        TContext context{
            .ExprContext = ExprContext_,
            .RunOptions = Options_,
            .ConfigClusters = Clusters_,
            .Credentials = MakeIntrusive<TCredentials>(),
            .CancelationContext = std::move(cancelationContext),
        };

        action->Init(std::move(root), context);
    }

    TFuture<void> Run(const IActionPtr& action, TExprNode::TPtr root, TCancelableContextPtr cancelationContext = {})
    {
        InitAction(action, std::move(root), std::move(cancelationContext));
        return action->Run(GetSyncInvoker());
    }

    TFuture<void> Cleanup()
    {
        auto action = CreateResultYtPrepareAction(Cache_);
        InitAction(action, MakeRun({}));
        return action->Cleanup(GetSyncInvoker());
    }

    void ExpectCreate(
        const TString& path,
        NObjectClient::EObjectType type,
        bool force,
        std::function<void(const TCreateNodeOptions&)> check = {})
    {
        EXPECT_CALL(*Client_, NodeExists(path, _)).WillOnce(Return(MakeFuture(false)));
        EXPECT_CALL(*Client_, CreateNode(path, type, _)).WillOnce([force, check] (const auto&, auto, const TCreateNodeOptions& options) {
            EXPECT_EQ(options.Force, force);
            EXPECT_TRUE(options.Recursive);
            if (check) {
                check(options);
            }
            return MakeFuture(NCypressClient::TNodeId{});
        });
    }

    void ExpectMount(const TString& path, TFuture<void> result = OKFuture)
    {
        EXPECT_CALL(*Client_, MountTable(path, _)).WillOnce(Return(result));
    }

    void ExpectCreateQueue(const TString& path, const std::string& column, int tabletCount = 1)
    {
        ExpectCreate(path, NObjectClient::EObjectType::Table, true, [column, tabletCount] (const TCreateNodeOptions& options) {
            EXPECT_TRUE(options.Attributes->Get<bool>("dynamic"));
            EXPECT_EQ(options.Attributes->Get<int>("tablet_count"), tabletCount);

            auto schema = options.Attributes->Get<NTableClient::TTableSchemaPtr>("schema");
            EXPECT_FALSE(schema->IsSorted());
            EXPECT_EQ(schema->GetColumnCount(), 3);
            EXPECT_TRUE(schema->FindColumn(column));
            EXPECT_TRUE(schema->FindColumn("$timestamp"));
            EXPECT_TRUE(schema->FindColumn("$cumulative_data_weight"));
        });

        ExpectMount(path);
    }

    void ExpectCreateConsumer(const TString& path, bool vital, TFuture<void> registrationResult = OKFuture)
    {
        ExpectCreate(path, NObjectClient::EObjectType::Table, false, [] (const TCreateNodeOptions& options) {
            EXPECT_TRUE(options.Attributes->Get<bool>("treat_as_queue_consumer"));

            auto schema = options.Attributes->Get<NTableClient::TTableSchemaPtr>("schema");
            EXPECT_EQ(schema->GetKeyColumnCount(), 3);
            EXPECT_TRUE(schema->FindColumn("offset"));
        });

        ExpectMount(path);
        ExpectRegisterConsumer(path, vital, std::move(registrationResult));
    }

    void ExpectRegisterConsumer(const TString& path, bool vital, TFuture<void> registrationResult = OKFuture)
    {
        for (const auto* input : {"//user/input_0", "//user/input_1"}) {
            auto source = NYPath::TRichYPath(input);
            source.SetCluster("real-primary-name");

            auto consumer = NYPath::TRichYPath(path);
            consumer.SetCluster("real-primary-name");

            EXPECT_CALL(*Client_, ListQueueConsumerRegistrations(std::optional(source), std::optional(consumer), _))
                .WillOnce(Return(MakeFuture(std::vector<TListQueueConsumerRegistrationsResult>{})));

            EXPECT_CALL(*Client_, RegisterQueueConsumer(source, consumer, vital, _))
                .WillOnce(Return(registrationResult));
        }
    }

    void ExpectCreatePipeline(const TString& path, TFuture<void> mounted = OKFuture)
    {
        ExpectCreate(path, NObjectClient::EObjectType::MapNode, false);

        for (const auto& [name, definition] : NPrivate::BuildYqlPipelineNodeDefinitions()) {
            ExpectCreate(path + "/" + name, definition.Type, false, [attributes = definition.Attributes] (const TCreateNodeOptions& options) {
                for (const auto& [key, value] : attributes->ListPairs()) {
                    EXPECT_EQ(options.Attributes->GetYson(key), value);
                }
            });
        }

        for (const auto& [name, attributes] : NPrivate::BuildYqlPipelineTableAttributes(false)) {
            const auto tablePath = path + "/" + name;
            ExpectCreate(tablePath, NObjectClient::EObjectType::Table, false, [attributes] (const TCreateNodeOptions& options) {
                EXPECT_TRUE(options.Attributes->Get<bool>("dynamic"));
                EXPECT_EQ(
                    *options.Attributes->Get<NTableClient::TTableSchemaPtr>("schema"),
                    *attributes->Get<NTableClient::TTableSchemaPtr>("schema"));
            });

            ExpectMount(tablePath, mounted);
        }
    }
};

TEST_P(TPrepareActionsTest, CleanupRemovesTemporaryPipelineRecursively)
{
    EXPECT_CALL(*Client_, RemoveNode(ResultPath_, _)).WillOnce([] (const auto&, const TRemoveNodeOptions& options) {
        EXPECT_TRUE(options.Recursive);
        EXPECT_TRUE(options.Force);
        EXPECT_FALSE(options.TransactionId);
        EXPECT_EQ(options.Timeout, TDuration::Seconds(10));
        return OKFuture;
    });

    EXPECT_TRUE(Cleanup().BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, CleanupRetriesNestedLockConflicts)
{
    SetConfig("_ResultCleanupBackoffInvocationCount", "2");
    SetConfig("_ResultCleanupBackoffMin", "1ms");
    SetConfig("_ResultCleanupBackoffMax", "2ms");
    SetConfig("_ResultCleanupBackoffMultiplier", "2");
    SetConfig("_ResultCleanupBackoffJitter", "0");

    EXPECT_CALL(*Client_, RemoveNode(ResultPath_, _))
        .WillOnce(Return(MakeFuture<void>(TError("RPC failed")
                .With(TError(NCypressClient::EErrorCode::ConcurrentTransactionLockConflict, "worker lock")))))
        .WillOnce(Return(MakeFuture<void>(TError(NCypressClient::EErrorCode::PendingLockConflict, "pending lock"))))
        .WillOnce(Return(OKFuture));

    EXPECT_TRUE(Cleanup().BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, CleanupStopsOnPermanentError)
{
    const auto errorCode = TErrorCode(12345);

    EXPECT_CALL(*Client_, RemoveNode(ResultPath_, _))
        .WillOnce(Return(MakeFuture<void>(TError(errorCode, "permission denied"))));

    const auto error = Cleanup().BlockingGet();
    EXPECT_TRUE(error.FindMatching(errorCode));
    EXPECT_TRUE(TString(error.GetMessage()).Contains(ResultPath_));
}

TEST_P(TPrepareActionsTest, CleanupBoundsLockRetriesByInvocationCount)
{
    SetConfig("_ResultCleanupBackoffInvocationCount", "2");
    SetConfig("_ResultCleanupBackoffMin", "1ms");
    SetConfig("_ResultCleanupBackoffMax", "5ms");
    EXPECT_CALL(*Client_, RemoveNode(ResultPath_, _)).Times(3).WillRepeatedly([] (const auto&, const TRemoveNodeOptions& requestOptions) {
        EXPECT_EQ(*requestOptions.Timeout, TDuration::Seconds(10));
        return MakeFuture<void>(TError(NCypressClient::EErrorCode::ConcurrentTransactionLockConflict, "worker lock"));
    });

    const auto error = Cleanup().BlockingGet();
    EXPECT_TRUE(TString(error.GetMessage()).Contains("Retry limit exceeded cleaning up result pipeline"));
    EXPECT_TRUE(TString(error.GetMessage()).Contains(ResultPath_));
    EXPECT_TRUE(error.FindMatching(NCypressClient::EErrorCode::ConcurrentTransactionLockConflict));
}

TEST_P(TPrepareActionsTest, CleanupContinuesWhenCallerCancels)
{
    auto removed = NewPromise<void>();
    EXPECT_CALL(*Client_, RemoveNode(ResultPath_, _)).WillOnce(Return(removed.ToFuture()));

    auto future = Cleanup();
    future.Cancel(TError("query aborted"));
    EXPECT_FALSE(future.IsSet());
    EXPECT_FALSE(removed.IsSet());

    removed.Set();
    EXPECT_TRUE(future.GetOrCrash().IsOK());
}

TEST_P(TPrepareActionsTest, CreatesResultPipeline)
{
    ExpectCreatePipeline(ResultPath_);
    ASSERT_TRUE(Run(CreateResultPipelineNodeAction(Cache_), ExprContext_.NewWorld(Pos_)).BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, CreatesPersistentPipeline)
{
    Options_.IsResultRun(false);
    ExpectCreatePipeline(PipelinePath_);
    ASSERT_TRUE(Run(CreatePipelineNodeAction(Cache_), ExprContext_.NewWorld(Pos_)).BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, CreatesResultOutputQueues)
{
    ExpectCreateQueue(ResultPath_ + "/yql_ytflow/output_tables/output_0", "first");
    ExpectCreateQueue(ResultPath_ + "/yql_ytflow/output_tables/output_1", "second");
    auto root = MakeRun({MakeResultSink("output_0", "first"), MakeResultSink("output_1", "second")});
    ASSERT_TRUE(Run(CreateResultOutputTablesAction(Cache_), root).BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, IgnoresPersistentSinksInResultRun)
{
    ExpectCreateQueue(ResultPath_ + "/yql_ytflow/output_tables/output_0", "payload");
    auto root = MakeRun({MakeResultSink("output_0"), MakePersistentSink()});
    ASSERT_TRUE(Run(CreateResultOutputTablesAction(Cache_), root).BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, CreatesResultOutputQueueWithoutPartitionCount)
{
    Config_->YtPartitionCount.Clear();
    ASSERT_FALSE(Config_->YtPartitionCount.Get());
    ExpectCreateQueue(ResultPath_ + "/yql_ytflow/output_tables/output_0", "payload");
    ASSERT_TRUE(Run(CreateResultOutputTablesAction(Cache_), MakeRun({MakeResultSink("output_0")})).BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, PreparesPersistentOutputTables)
{
    Options_.IsResultRun(false);
    for (bool sorted : {false, true}) {
        SetConfig("YtPartitionCount", "2");
        Provider_->Integration.Sorted = sorted;
        Provider_->Integration.DoesExist = false;

        ExpectCreate("//user/output", NObjectClient::EObjectType::Table, true, [sorted] (const TCreateNodeOptions& options) {
            EXPECT_EQ(options.Attributes->Get<int>("tablet_count"), 2);
            auto schema = options.Attributes->Get<NTableClient::TTableSchemaPtr>("schema");
            EXPECT_EQ(schema->IsSorted(), sorted);
            EXPECT_TRUE(schema->FindColumn("payload"));
            if (sorted) {
                EXPECT_EQ(schema->Columns().front().Name(), "payload");
                EXPECT_EQ(schema->GetKeyColumnCount(), 1);
            }
        });

        ExpectMount("//user/output");
        ASSERT_TRUE(Run(CreateOutputTablesAction(Cache_), MakePersistentSink()).BlockingGet().IsOK());
        ASSERT_TRUE(::testing::Mock::VerifyAndClearExpectations(Client_.Get()));

        Provider_->Integration.DoesExist = true;
        Config_->YtPartitionCount.Clear();
        EXPECT_CALL(*Client_, GetNode("//user/output", _)).WillOnce(Return(MakeFuture(NYT::NYson::TYsonString(TStringBuf("<tablet_state=mounted;>#")))));
        ASSERT_TRUE(Run(CreateOutputTablesAction(Cache_), MakePersistentSink()).BlockingGet().IsOK());
        ASSERT_TRUE(::testing::Mock::VerifyAndClearExpectations(Client_.Get()));
    }
}

TEST_P(TPrepareActionsTest, CreatesAndRegistersResultConsumer)
{
    SetConfig("YtConsumerPath", "//user/consumer");
    SetConfig("YtConsumerVital", "true");
    ExpectCreateConsumer(ResultPath_ + "/yql_ytflow/consumers/default_consumer", false);
    ASSERT_TRUE(
        Run(CreateResultYtConsumersAction(Cache_), MakeRun({MakeResultSink("output_0", "payload", true)}))
            .BlockingGet()
            .IsOK());
}

TEST_P(TPrepareActionsTest, RegistersSharedInputQueuesOnceForIndependentResults)
{
    ExpectCreateConsumer(ResultPath_ + "/yql_ytflow/consumers/default_consumer", false);
    ASSERT_TRUE(
        Run(CreateResultYtConsumersAction(Cache_), MakeRun({
            MakeResultSink("output_0", "payload", true),
            MakeResultSink("output_1", "payload", true),
        }))
            .BlockingGet()
            .IsOK());
}

TEST_P(TPrepareActionsTest, UsesConfiguredPersistentConsumer)
{
    Options_.IsResultRun(false);
    SetConfig("YtConsumerPath", "//user/new_consumer");
    SetConfig("YtConsumerVital", "true");
    ExpectCreateConsumer("//user/new_consumer", true);
    ASSERT_TRUE(Run(CreateYtConsumersAction(Cache_), MakeOutput("payload", true)).BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, PropagatesPipelineCreationError)
{
    EXPECT_CALL(*Client_, NodeExists(ResultPath_, _)).WillOnce(Return(MakeFuture(false)));
    EXPECT_CALL(*Client_, CreateNode(ResultPath_, NObjectClient::EObjectType::MapNode, _))
        .WillOnce(Return(MakeFuture<NCypressClient::TNodeId>(TError("pipeline failed"))));

    auto result = Run(CreateResultPipelineNodeAction(Cache_), ExprContext_.NewWorld(Pos_)).BlockingGet();
    EXPECT_FALSE(result.IsOK());
    EXPECT_TRUE(result.FindMatching([] (const TError& error) {
        return error.GetMessage() == "pipeline failed";
    }));
}

TEST_P(TPrepareActionsTest, PropagatesQueueCreationError)
{
    const auto path = ResultPath_ + "/yql_ytflow/output_tables/output_0";
    EXPECT_CALL(*Client_, NodeExists(path, _)).WillOnce(Return(MakeFuture(false)));
    EXPECT_CALL(*Client_, CreateNode(path, NObjectClient::EObjectType::Table, _))
        .WillOnce(Return(MakeFuture<NCypressClient::TNodeId>(TError("queue failed"))));

    auto result = Run(CreateResultOutputTablesAction(Cache_), MakeRun({MakeResultSink("output_0")})).BlockingGet();
    EXPECT_FALSE(result.IsOK());
    EXPECT_TRUE(result.FindMatching([] (const TError& error) {
        return error.GetMessage() == "queue failed";
    }));
}

TEST_P(TPrepareActionsTest, PropagatesMountError)
{
    const auto path = ResultPath_ + "/yql_ytflow/output_tables/output_0";
    ExpectCreate(path, NObjectClient::EObjectType::Table, true);
    EXPECT_CALL(*Client_, MountTable(path, _)).WillOnce(Return(MakeFuture<void>(TError("mount failed"))));

    auto result = Run(CreateResultOutputTablesAction(Cache_), MakeRun({MakeResultSink("output_0")})).BlockingGet();
    EXPECT_FALSE(result.IsOK());
    EXPECT_TRUE(result.FindMatching([] (const TError& error) {
        return error.GetMessage() == "mount failed";
    }));
}

TEST_P(TPrepareActionsTest, PropagatesRegistrationError)
{
    auto registered = NewPromise<void>();
    ExpectCreateConsumer(ResultPath_ + "/yql_ytflow/consumers/default_consumer", false, registered.ToFuture());

    auto action = CreateResultYtConsumersAction(Cache_);
    auto future = Run(action, MakeRun({MakeResultSink("output_0", "payload", true)}));
    EXPECT_FALSE(future.IsSet());

    registered.Set(TError("registration failed"));
    auto result = future.BlockingGet();
    EXPECT_FALSE(result.IsOK());
    EXPECT_TRUE(result.FindMatching([] (const TError& error) {
        return error.GetMessage() == "registration failed";
    }));
}

TEST_P(TPrepareActionsTest, WaitsForPendingRequests)
{
    const auto firstPath = ResultPath_ + "/yql_ytflow/output_tables/output_0";
    const auto secondPath = ResultPath_ + "/yql_ytflow/output_tables/output_1";
    auto created = NewPromise<NCypressClient::TNodeId>();
    auto firstMounted = NewPromise<void>();
    auto secondMounted = NewPromise<void>();
    EXPECT_CALL(*Client_, NodeExists(firstPath, _)).WillOnce(Return(MakeFuture(false)));
    EXPECT_CALL(*Client_, CreateNode(firstPath, NObjectClient::EObjectType::Table, _))
        .WillOnce(Return(created.ToFuture()));
    EXPECT_CALL(*Client_, MountTable(firstPath, _)).WillOnce([&] (const auto&, const auto&) {
        EXPECT_TRUE(created.IsSet());
        return firstMounted.ToFuture();
    });

    ExpectCreate(secondPath, NObjectClient::EObjectType::Table, true);
    EXPECT_CALL(*Client_, MountTable(secondPath, _)).WillOnce(Return(secondMounted.ToFuture()));

    auto action = CreateResultOutputTablesAction(Cache_);
    auto future = Run(action, MakeRun({MakeResultSink("output_0"), MakeResultSink("output_1")}));
    EXPECT_FALSE(future.IsSet());
    secondMounted.Set();
    EXPECT_FALSE(future.IsSet());
    created.Set(NCypressClient::TNodeId{});
    EXPECT_FALSE(future.IsSet());
    firstMounted.Set();
    EXPECT_TRUE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, CanceledBeforeRequests)
{
    auto context = New<TCancelableContext>();
    context->Cancel(TError("stopped"));
    EXPECT_CALL(*Client_, NodeExists(_, _)).Times(0);

    auto future = Run(CreateResultOutputTablesAction(Cache_), MakeRun({MakeResultSink("output_0")}), context);
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, CancellationWaitsForCreateAndSkipsMount)
{
    const auto path = ResultPath_ + "/yql_ytflow/output_tables/output_0";
    auto context = New<TCancelableContext>();
    auto created = NewPromise<NCypressClient::TNodeId>();
    EXPECT_CALL(*Client_, NodeExists(path, _)).WillOnce(Return(MakeFuture(false)));
    EXPECT_CALL(*Client_, CreateNode(path, NObjectClient::EObjectType::Table, _))
        .WillOnce(Return(created.ToFuture()));
    EXPECT_CALL(*Client_, MountTable(_, _)).Times(0);

    auto future = Run(CreateResultOutputTablesAction(Cache_), MakeRun({MakeResultSink("output_0")}), context);
    context->Cancel(TError("stopped"));
    EXPECT_FALSE(future.IsSet());

    created.Set(NCypressClient::TNodeId{});
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, FailureWaitsOtherRequests)
{
    const auto firstPath = ResultPath_ + "/yql_ytflow/output_tables/output_0";
    const auto secondPath = ResultPath_ + "/yql_ytflow/output_tables/output_1";
    auto context = New<TCancelableContext>();
    auto firstMounted = NewPromise<void>();
    auto secondCreated = NewPromise<NCypressClient::TNodeId>();

    ExpectCreate(firstPath, NObjectClient::EObjectType::Table, true);
    EXPECT_CALL(*Client_, MountTable(firstPath, _)).WillOnce(Return(firstMounted.ToFuture()));

    EXPECT_CALL(*Client_, NodeExists(secondPath, _)).WillOnce(Return(MakeFuture(false)));
    EXPECT_CALL(*Client_, CreateNode(secondPath, NObjectClient::EObjectType::Table, _))
        .WillOnce(Return(secondCreated.ToFuture()));
    EXPECT_CALL(*Client_, MountTable(secondPath, _)).Times(0);

    auto future = Run(CreateResultOutputTablesAction(Cache_),
        MakeRun({MakeResultSink("output_0"), MakeResultSink("output_1")}), context);

    firstMounted.Set(TError("mount failed"));
    EXPECT_TRUE(context->IsCanceled());
    EXPECT_FALSE(future.IsSet());
    EXPECT_FALSE(secondCreated.IsSet());

    secondCreated.Set(NCypressClient::TNodeId{});
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, CancellationWaitsForRegistration)
{
    auto context = New<TCancelableContext>();
    auto registered = NewPromise<void>();
    ExpectCreateConsumer(ResultPath_ + "/yql_ytflow/consumers/default_consumer", false, registered.ToFuture());

    auto future = Run(CreateResultYtConsumersAction(Cache_),
        MakeRun({MakeResultSink("output_0", "payload", true)}), context);

    context->Cancel(TError("stopped"));
    EXPECT_FALSE(future.IsSet());

    registered.Set();
    EXPECT_TRUE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, CancellationSkipsRegistrationAfterListing)
{
    const auto path = ResultPath_ + "/yql_ytflow/consumers/default_consumer";
    auto context = New<TCancelableContext>();
    auto listed = NewPromise<std::vector<TListQueueConsumerRegistrationsResult>>();

    ExpectCreate(path, NObjectClient::EObjectType::Table, false);
    ExpectMount(path);
    EXPECT_CALL(*Client_, ListQueueConsumerRegistrations(_, _, _))
        .Times(2)
        .WillRepeatedly(Return(listed.ToFuture()));
    EXPECT_CALL(*Client_, RegisterQueueConsumer(_, _, _, _)).Times(0);

    auto future = Run(CreateResultYtConsumersAction(Cache_),
        MakeRun({MakeResultSink("output_0", "payload", true)}), context);

    context->Cancel(TError("stopped"));
    EXPECT_FALSE(future.IsSet());

    listed.Set(std::vector<TListQueueConsumerRegistrationsResult>{});
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, CancellationWaitsForPipelineNodeAndSkipsTables)
{
    auto context = New<TCancelableContext>();
    auto created = NewPromise<NCypressClient::TNodeId>();

    EXPECT_CALL(*Client_, NodeExists(_, _)).Times(1).WillOnce(Return(MakeFuture(false)));
    EXPECT_CALL(*Client_, CreateNode(ResultPath_, NObjectClient::EObjectType::MapNode, _))
        .WillOnce(Return(created.ToFuture()));

    auto future = Run(CreateResultPipelineNodeAction(Cache_), ExprContext_.NewWorld(Pos_), context);

    context->Cancel(TError("stopped"));
    EXPECT_FALSE(future.IsSet());

    created.Set(NCypressClient::TNodeId{});
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, RequestExceptionWaitsForStartedBranch)
{
    const auto firstPath = ResultPath_ + "/yql_ytflow/output_tables/output_0";
    const auto secondPath = ResultPath_ + "/yql_ytflow/output_tables/output_1";
    auto context = New<TCancelableContext>();
    auto mounted = NewPromise<void>();

    ExpectCreate(firstPath, NObjectClient::EObjectType::Table, true);
    EXPECT_CALL(*Client_, MountTable(firstPath, _)).WillOnce(Return(mounted.ToFuture()));
    EXPECT_CALL(*Client_, NodeExists(secondPath, _)).WillOnce([] (const auto&, const auto&) -> TFuture<bool> {
        throw std::runtime_error("failed");
    });

    auto future = Run(CreateResultOutputTablesAction(Cache_),
        MakeRun({MakeResultSink("output_0"), MakeResultSink("output_1")}), context);

    EXPECT_TRUE(context->IsCanceled());
    EXPECT_FALSE(future.IsSet());
    EXPECT_FALSE(mounted.IsSet());

    mounted.Set();
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, ResultPreparationRunsStagesSequentially)
{
    auto pipelineMounted = NewPromise<void>();
    auto outputMounted = NewPromise<void>();
    auto consumerMounted = NewPromise<void>();
    bool outputStarted = false;
    bool consumerStarted = false;

    ExpectCreatePipeline(ResultPath_, pipelineMounted.ToFuture());

    const auto outputPath = ResultPath_ + "/yql_ytflow/output_tables/output_0";
    ExpectCreate(outputPath, NObjectClient::EObjectType::Table, true, [&] (const auto&) {
        EXPECT_TRUE(pipelineMounted.IsSet());
        outputStarted = true;
    });
    ExpectMount(outputPath, outputMounted.ToFuture());

    const auto consumerPath = ResultPath_ + "/yql_ytflow/consumers/default_consumer";
    ExpectCreate(consumerPath, NObjectClient::EObjectType::Table, false, [&] (const auto&) {
        EXPECT_TRUE(outputMounted.IsSet());
        consumerStarted = true;
    });
    ExpectMount(consumerPath, consumerMounted.ToFuture());
    ExpectRegisterConsumer(consumerPath, /*vital*/ false);

    auto future = Run(CreateResultYtPrepareAction(Cache_), MakeRun({MakeResultSink("output_0", "payload", /*withSources*/ true)}));
    EXPECT_FALSE(outputStarted);
    EXPECT_FALSE(consumerStarted);
    EXPECT_FALSE(future.IsSet());

    pipelineMounted.Set();
    EXPECT_TRUE(outputStarted);
    EXPECT_FALSE(consumerStarted);
    EXPECT_FALSE(future.IsSet());

    outputMounted.Set();
    EXPECT_TRUE(consumerStarted);
    EXPECT_FALSE(future.IsSet());

    consumerMounted.Set();
    EXPECT_TRUE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, ResultPreparationCancellationWaitsCurrentStage)
{
    auto context = New<TCancelableContext>();
    auto mounted = NewPromise<void>();
    ExpectCreatePipeline(ResultPath_, mounted.ToFuture());

    auto future = Run(CreateResultYtPrepareAction(Cache_), MakeRun({MakeResultSink("output_0")}), context);
    context->Cancel(TError("stopped"));
    EXPECT_FALSE(future.IsSet());

    mounted.Set();
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, ResultPreparationFailureCancelsSharedContext)
{
    auto context = New<TCancelableContext>();
    EXPECT_CALL(*Client_, NodeExists(ResultPath_, _))
        .WillOnce(Return(MakeFuture<bool>(TError("pipeline failed"))));

    auto future = Run(CreateResultYtPrepareAction(Cache_), MakeRun({MakeResultSink("output_0")}), context);
    EXPECT_FALSE(future.BlockingGet().IsOK());
    EXPECT_TRUE(context->IsCanceled());
}

TEST_P(TPrepareActionsTest, ResultPreparationWaitsAllOutputTablesBeforeFailing)
{
    auto context = New<TCancelableContext>();
    auto firstMounted = NewPromise<void>();
    auto secondCreated = NewPromise<NCypressClient::TNodeId>();
    const auto firstPath = ResultPath_ + "/yql_ytflow/output_tables/output_0";
    const auto secondPath = ResultPath_ + "/yql_ytflow/output_tables/output_1";

    ExpectCreatePipeline(ResultPath_);

    ExpectCreate(firstPath, NObjectClient::EObjectType::Table, true);
    ExpectMount(firstPath, firstMounted.ToFuture());

    EXPECT_CALL(*Client_, NodeExists(secondPath, _)).WillOnce(Return(MakeFuture(false)));
    EXPECT_CALL(*Client_, CreateNode(secondPath, NObjectClient::EObjectType::Table, _))
        .WillOnce(Return(secondCreated.ToFuture()));

    auto future = Run(CreateResultYtPrepareAction(Cache_),
        MakeRun({MakeResultSink("output_0"), MakeResultSink("output_1")}), context);

    firstMounted.Set(TError("mount failed"));
    EXPECT_TRUE(context->IsCanceled());
    EXPECT_FALSE(future.IsSet());

    secondCreated.Set(NCypressClient::TNodeId{});
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

TEST_P(TPrepareActionsTest, PersistentPreparationJoinsIndependentStages)
{
    Options_.IsResultRun(false);
    SetConfig("YtConsumerPath", "//user/consumer");
    SetConfig("YtConsumerVital", "true");
    auto pipelineMounted = NewPromise<void>();
    auto outputMounted = NewPromise<void>();
    bool outputStarted = false;
    bool consumerStarted = false;

    ExpectCreatePipeline(PipelinePath_, pipelineMounted.ToFuture());

    ExpectCreate("//user/output", NObjectClient::EObjectType::Table, true, [&] (const auto&) {
        EXPECT_FALSE(pipelineMounted.IsSet());
        outputStarted = true;
    });
    ExpectMount("//user/output", outputMounted.ToFuture());

    ExpectCreate("//user/consumer", NObjectClient::EObjectType::Table, false, [&] (const auto&) {
        EXPECT_TRUE(pipelineMounted.IsSet());
        EXPECT_TRUE(outputMounted.IsSet());
        consumerStarted = true;
    });
    ExpectMount("//user/consumer");
    ExpectRegisterConsumer("//user/consumer", /*vital*/ true);

    auto future = Run(CreateYtPrepareAction(Cache_), MakePersistentSink(/*withSources*/ true));
    EXPECT_TRUE(outputStarted);
    EXPECT_FALSE(consumerStarted);

    // Check both completion orders using the existing parameterization.
    auto first = GetParam()
        ? pipelineMounted
        : outputMounted;
    auto second = GetParam()
        ? outputMounted
        : pipelineMounted;

    first.Set();
    EXPECT_FALSE(consumerStarted);
    EXPECT_FALSE(future.IsSet());

    second.Set();
    EXPECT_TRUE(future.BlockingGet().IsOK());
    EXPECT_TRUE(consumerStarted);
}

TEST_P(TPrepareActionsTest, PersistentPreparationFailureSkipsDependentStages)
{
    Options_.IsResultRun(false);
    SetConfig("YtConsumerPath", "//user/consumer");

    EXPECT_CALL(*Client_, NodeExists(PipelinePath_, _))
        .WillOnce(Return(MakeFuture<bool>(TError("pipeline failed"))));
    ExpectCreateQueue("//user/output", "payload", 2);

    auto future = Run(CreateYtPrepareAction(Cache_), MakePersistentSink());
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

INSTANTIATE_TEST_SUITE_P(Paths, TPrepareActionsTest, ::testing::Bool());

} // namespace
} // namespace NYql::NYtflow::NPrepare
