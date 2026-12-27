#include <yt/yql/providers/ytflow/gateway/yql_ytflow_pipeline_runtime.h>

#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/core/actions/callback.h>
#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yql/essentials/providers/common/proto/gateways_config.pb.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <utility>
#include <vector>

namespace NYql::NYtflow::NPrivate {
namespace {

using namespace NYT;
using namespace NYT::NApi;
using namespace NYT::NScheduler;
using namespace NYT::NYTree;

void ExpectPreviousOperationIds(
    TOperationId recordedId,
    TErrorOr<TOperation> recordedOperation,
    std::vector<TOperation> listedOperations,
    const TVector<TOperationId>& expectedIds)
{
    const TString pipelinePath = "//pipelines/test";
    TYtflowGatewayConfig gatewayConfig;
    auto* cluster = gatewayConfig.AddClusterMapping();
    cluster->SetName("test");
    cluster->SetRealName("test");
    auto config = std::make_shared<TYtflowConfiguration>();
    config->Cluster = "test";
    ASSERT_TRUE(config->Dispatch(
        NCommon::ALL_CLUSTERS,
        "PipelinePath",
        pipelinePath,
        NCommon::ISettingDispatcher::EStage::STATIC,
        NCommon::GetDefaultErrorCallback()));

    auto client = New<testing::StrictMock<TMockClient>>();
    auto metadata = BuildYsonStringFluently()
        .BeginAttributes()
            .Item("_yql_ytflow_vanilla_operation_id").Value(ToString(recordedId))
        .EndAttributes()
        .BeginMap().EndMap();
    EXPECT_CALL(*client, GetNode(pipelinePath, testing::_))
        .WillOnce(testing::Return(MakeFuture(metadata)));
    EXPECT_CALL(*client, GetOperation(TOperationIdOrAlias(recordedId), testing::_))
        .WillOnce(testing::Return(MakeFuture(std::move(recordedOperation))));

    auto spec = BuildYsonStringFluently()
        .BeginMap()
            .Item("description").BeginMap()
                .Item("yql_pipeline_cluster").Value("test")
                .Item("yql_pipeline_path").Value(pipelinePath)
            .EndMap()
        .EndMap();
    for (auto& operation : listedOperations) {
        if (!operation.ProvidedSpec) {
            operation.ProvidedSpec = spec;
        }
    }
    TListOperationsResult listed{.Operations = std::move(listedOperations)};
    EXPECT_CALL(*client, ListOperations(testing::_))
        .WillOnce(testing::Return(MakeFuture(std::move(listed))));

    auto run = FindPreviousYqlPipelineRun(
        client,
        config,
        MakeIntrusive<TConfigClusters>(gatewayConfig),
        /*getRuntimeClient*/ {},
        TDuration::Seconds(17),
        GetSyncInvoker())
        .BlockingGet()
        .ValueOrThrow();
    EXPECT_THAT(run.OperationIds, testing::UnorderedElementsAreArray(expectedIds));
    EXPECT_EQ(run.RuntimeClient.Get(), client.Get());
    EXPECT_EQ(run.MetadataAttribute, "_yql_ytflow_vanilla_operation_id");
}

TEST(TPreviousPipelineRunTest, FindsUnrecordedLiveOperationsAfterRecordedOperationDisappears)
{
    auto preparingId = TOperationId(TGuid::Create());
    auto runningId = TOperationId(TGuid::Create());
    ExpectPreviousOperationIds(
        TOperationId(TGuid::Create()),
        TError(NScheduler::EErrorCode::NoSuchOperation, "Old id"),
        {
            {.Id = TOperationId(TGuid::Create()), .State = EOperationState::Completed},
            {.Id = preparingId, .State = EOperationState::Preparing},
            {.Id = runningId, .State = EOperationState::Running},
        },
        {preparingId, runningId});
}

TEST(TPreviousPipelineRunTest, ExcludesAnOperationWhenEitherSchedulerCallReportsItsCompletion)
{
    auto id = TOperationId(TGuid::Create());
    auto overriddenSpec = BuildYsonStringFluently()
        .BeginMap()
            .Item("description").BeginMap()
                .Item("yql_pipeline_cluster").Value("test")
                .Item("yql_pipeline_path").Value("//pipelines/overridden")
            .EndMap()
        .EndMap();
    for (auto [recordedState, listedState] : {
        std::pair{EOperationState::Running, EOperationState::Completed},
        std::pair{EOperationState::Completed, EOperationState::Running},
    }) {
        SCOPED_TRACE(Format("GetOperation: %v, ListOperations: %v", recordedState, listedState));
        ExpectPreviousOperationIds(
            id,
            TOperation{.Id = id, .State = recordedState},
            {{.Id = id, .State = listedState, .ProvidedSpec = overriddenSpec}},
            {});
    }
}

TEST(TPreviousPipelineRunTest, KeepsMetadataForCleanupWhenRuntimeClusterIsMissing)
{
    const TString path = "//pipelines/test";
    auto config = std::make_shared<TYtflowConfiguration>();
    ASSERT_TRUE(config->Dispatch(
        NCommon::ALL_CLUSTERS,
        "PipelinePath",
        path,
        NCommon::ISettingDispatcher::EStage::STATIC,
        NCommon::GetDefaultErrorCallback()));
    auto client = New<testing::StrictMock<TMockClient>>();
    auto metadata = BuildYsonStringFluently()
        .BeginAttributes()
            .Item(VanillaInfoAttribute).BeginMap()
                .Item("operation_id").Value(ToString(TOperationId(TGuid::Create())))
            .EndMap()
        .EndAttributes()
        .BeginMap().EndMap();
    EXPECT_CALL(*client, GetNode(path, testing::_))
        .WillOnce(testing::Return(MakeFuture(metadata)));

    auto run = FindPreviousYqlPipelineRun(
        client,
        config,
        MakeIntrusive<TConfigClusters>(TYtflowGatewayConfig{}),
        /*getRuntimeClient*/ {},
        TDuration::Seconds(17),
        GetSyncInvoker())
        .BlockingGet()
        .ValueOrThrow();
    EXPECT_EQ(run.MetadataAttribute, VanillaInfoAttribute);
    EXPECT_FALSE(run.RuntimeClient);
    EXPECT_TRUE(run.OperationIds.empty());
}

} // namespace
} // namespace NYql::NYtflow::NPrivate
