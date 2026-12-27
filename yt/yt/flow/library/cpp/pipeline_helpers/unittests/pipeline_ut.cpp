#include <yt/yt/flow/library/cpp/pipeline_helpers/pipeline.h>

#include <yt/yt/client/api/rowset.h>

#include <yt/yt/client/queue_client/queue_rowset.h>

#include <yt/yt/client/table_client/name_table.h>

#include <yt/yt/client/unittests/mock/client.h>
#include <yt/yt/client/unittests/mock/connection.h>

#include <yt/yt/core/misc/error.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NFlow {
namespace {

using namespace NApi;

using ::testing::_;
using ::testing::InSequence;
using ::testing::Return;
using ::testing::ReturnRef;
using ::testing::StartsWith;
using ::testing::StrictMock;

////////////////////////////////////////////////////////////////////////////////

//! The mock client as a flow_execute target: the commands stay on the RPC proxy path.
TFlowExecuteTarget Target(const TIntrusivePtr<StrictMock<TMockClient>>& client)
{
    return TFlowExecuteTarget(client);
}

//! The reply of the get-pipeline-state command.
TFuture<TFlowExecuteResult> MakePipelineStateResult(EPipelineState state)
{
    TGetPipelineStateResult result;
    result.PipelineState = state;
    return MakeFuture(TFlowExecuteResult{
        .Result = NYson::ConvertToYsonString(result),
    });
}

////////////////////////////////////////////////////////////////////////////////

TEST(TWaitPipelineTest, FailsOnceTheVanillaOperationIsTerminal)
{
    auto client = New<StrictMock<TMockClient>>();
    auto operationId = NScheduler::TOperationId(TGuid::FromString("1-2-3-4"));

    // The controller log tail opens on the log table's row count.
    EXPECT_CALL(*client, GetTabletInfos(_, _, _))
        .WillOnce(Return(MakeFuture(std::vector<TTabletInfo>{TTabletInfo{}})));
    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .WillRepeatedly(Return(MakeFuture<TFlowExecuteResult>(TError("Cannot connect to pipeline controller leader"))));
    EXPECT_CALL(*client, GetOperation(NScheduler::TOperationIdOrAlias{operationId}, _))
        .WillOnce([] (const NScheduler::TOperationIdOrAlias&, const TGetOperationOptions&) {
            TOperation operation;
            operation.State = NScheduler::EOperationState::Aborted;
            return MakeFuture(operation);
        });

    EXPECT_THROW_WITH_SUBSTRING(
        WaitPipeline(
            Target(client),
            NYPath::TRichYPath("//tmp/pipeline"),
            TDuration::Hours(1),
            TVanillaOperationHandle{.Client = client, .OperationId = operationId}),
        "Vanilla operation 1-2-3-4 is aborted");
}

TEST(TRunPipelineTest, FailsOnceTheVanillaOperationIsTerminal)
{
    auto client = New<StrictMock<TMockClient>>();
    auto operationId = NScheduler::TOperationId(TGuid::FromString("1-2-3-4"));

    auto connection = New<StrictMock<TMockConnection>>();
    const std::optional<std::string> clusterName = "primary";
    EXPECT_CALL(*connection, GetClusterName())
        .WillRepeatedly(ReturnRef(clusterName));
    EXPECT_CALL(*client, GetConnection())
        .WillRepeatedly(Return(connection));
    EXPECT_CALL(*client, NodeExists("//tmp/pipeline", _))
        .WillRepeatedly(Return(MakeFuture(true)));
    EXPECT_CALL(*client, GetTabletInfos(_, _, _))
        .WillOnce(Return(MakeFuture(std::vector<TTabletInfo>{TTabletInfo{}})));
    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .WillRepeatedly(Return(MakeFuture<TFlowExecuteResult>(TError("Cannot connect to pipeline controller leader"))));
    EXPECT_CALL(*client, GetOperation(NScheduler::TOperationIdOrAlias{operationId}, _))
        .WillOnce([] (const NScheduler::TOperationIdOrAlias&, const TGetOperationOptions&) {
            TOperation operation;
            operation.State = NScheduler::EOperationState::Failed;
            return MakeFuture(operation);
        });

    EXPECT_THROW_WITH_SUBSTRING(
        RunPipeline(
            Target(client),
            "//tmp/pipeline",
            New<TPipelineSpec>(),
            New<TDynamicPipelineSpec>(),
            /*setFlowCoreTarget*/ false,
            /*graceful*/ true,
            TDuration::Hours(1),
            /*enablePipelineStopOrPause*/ true,
            TVanillaOperationHandle{.Client = client, .OperationId = operationId}),
        "Vanilla operation 1-2-3-4 is failed");
}

TEST(TRunPipelineTest, AllowsSpecUpdateWithoutStopOnlyForPause)
{
    for (auto [graceful, supported] : {std::pair(true, true), std::pair(false, true), std::pair(true, false), std::pair(false, false)}) {
        SCOPED_TRACE(Format("Graceful: %v, Supported: %v", graceful, supported));

        auto client = New<StrictMock<TMockClient>>();
        auto connection = New<StrictMock<TMockConnection>>();
        const std::optional<std::string> clusterName = "primary";
        EXPECT_CALL(*connection, GetClusterName())
            .WillRepeatedly(ReturnRef(clusterName));
        EXPECT_CALL(*client, GetConnection())
            .WillRepeatedly(Return(connection));
        EXPECT_CALL(*client, NodeExists("//tmp/pipeline", _))
            .WillRepeatedly(Return(MakeFuture(true)));
        EXPECT_CALL(*client, GetTabletInfos(_, _, _))
            .WillOnce(Return(MakeFuture(std::vector<TTabletInfo>{TTabletInfo{}})));

        // The pipeline is already in the state the runner would bring it to.
        InSequence sequence;
        EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
            .WillOnce(Return(MakePipelineStateResult(graceful ? EPipelineState::Stopped : EPipelineState::Paused)));
        // A controller that predates the new option either lacks get-supported-features or does not
        // advertise the option; the unsupported case models the former.
        EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-supported-features", _, _))
            .WillOnce(Return(supported
                    ? MakeFuture(TFlowExecuteResult{
                          .Result = NYson::ConvertToYsonString(std::vector<std::string>{"dynamic_spec_patches", "spec_update_without_stop"}),
                      })
                    : MakeFuture<TFlowExecuteResult>(TError("Unknown command \"get-supported-features\""))));
        EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "set-pipeline-specs", _, _))
            .WillOnce([graceful, supported] (const auto& /*path*/, const auto& /*command*/, const NYson::TYsonString& argument, const auto& /*options*/) {
                auto node = NYTree::ConvertToNode(argument)->AsMap();
                // The legacy option is always sent: the argument is serialized as a whole.
                EXPECT_EQ(node->GetChildValueOrThrow<bool>("allow_spec_update_on_pause"), !graceful && !supported);
                auto withoutStop = node->FindChild("allow_spec_update_without_stop");
                EXPECT_EQ(withoutStop && withoutStop->GetValue<bool>(), !graceful && supported);
                // An older controller rejects the new option even when it is false.
                EXPECT_TRUE(supported || !withoutStop);
                return MakeFuture(TFlowExecuteResult{
                    .Result = NYson::ConvertToYsonString(TSetPipelineSpecsResult()),
                });
            });
        EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "set-target-pipeline-state", _, _))
            .WillOnce(Return(MakeFuture(TFlowExecuteResult{
                .Result = NYson::ConvertToYsonString(TSetTargetPipelineStateResult()),
            })));
        EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
            .WillOnce(Return(MakePipelineStateResult(EPipelineState::Working)));

        RunPipeline(
            Target(client),
            "//tmp/pipeline",
            New<TPipelineSpec>(),
            New<TDynamicPipelineSpec>(),
            /*setFlowCoreTarget*/ false,
            graceful,
            TDuration::Hours(1),
            /*enablePipelineStopOrPause*/ true);
    }
}

TEST(TWaitPipelineTest, KeepsWaitingWhenTheVanillaOperationLookupFails)
{
    auto client = New<StrictMock<TMockClient>>();
    auto operationId = NScheduler::TOperationId(TGuid::FromString("1-2-3-4"));

    EXPECT_CALL(*client, GetTabletInfos(_, _, _))
        .WillOnce(Return(MakeFuture(std::vector<TTabletInfo>{TTabletInfo{}})));

    InSequence sequence;
    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .WillOnce(Return(MakeFuture<TFlowExecuteResult>(TError("Cannot connect to pipeline controller leader"))));
    EXPECT_CALL(*client, GetOperation(NScheduler::TOperationIdOrAlias{operationId}, _))
        .WillOnce(Return(MakeFuture<TOperation>(TError("Scheduler is unavailable"))));
    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .WillOnce(Return(MakePipelineStateResult(EPipelineState::Completed)));

    WaitPipeline(
        Target(client),
        NYPath::TRichYPath("//tmp/pipeline"),
        TDuration::Hours(1),
        TVanillaOperationHandle{.Client = client, .OperationId = operationId});
}

////////////////////////////////////////////////////////////////////////////////

TEST(TWaitPipelineStateTest, PassesExplicitRequestTimeout)
{
    auto client = New<StrictMock<TMockClient>>();

    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .WillOnce([] (const NYPath::TYPath&, const std::string&, const NYson::TYsonString&, const NApi::TFlowExecuteOptions& options) {
            EXPECT_TRUE(options.Timeout);
            EXPECT_EQ(options.Timeout.value_or(TDuration::Zero()), TDuration::Seconds(1));
            return MakePipelineStateResult(EPipelineState::Stopped);
        });

    WaitPipelineState(
        Target(client),
        "//tmp/pipeline",
        EPipelineState::Stopped,
        TDuration::Hours(1),
        TDuration::Seconds(1));
}

TEST(TWaitPipelineStateTest, UsesDefaultRequestTimeout)
{
    auto client = New<StrictMock<TMockClient>>();

    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .WillOnce([] (const NYPath::TYPath&, const std::string&, const NYson::TYsonString&, const NApi::TFlowExecuteOptions& options) {
            EXPECT_TRUE(options.Timeout);
            EXPECT_EQ(options.Timeout.value_or(TDuration::Zero()), TDuration::Seconds(60));
            return MakePipelineStateResult(EPipelineState::Stopped);
        });

    WaitPipelineState(
        Target(client),
        "//tmp/pipeline",
        EPipelineState::Stopped,
        TDuration::Hours(1));
}

TEST(TWaitPipelineStateTest, ClampsRequestTimeoutToRemainingWaitBudget)
{
    auto client = New<StrictMock<TMockClient>>();
    const auto waitTimeout = TDuration::Hours(1);
    std::optional<TDuration> actualTimeout;

    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .WillOnce([&] (const NYPath::TYPath&, const std::string&, const NYson::TYsonString&, const NApi::TFlowExecuteOptions& options) {
            actualTimeout = options.Timeout;
            return MakePipelineStateResult(EPipelineState::Stopped);
        });

    const auto started = TInstant::Now();
    WaitPipelineState(
        Target(client),
        "//tmp/pipeline",
        EPipelineState::Stopped,
        waitTimeout,
        TDuration::Days(1));
    const auto elapsed = TInstant::Now() - started;

    ASSERT_TRUE(actualTimeout);
    EXPECT_LE(*actualTimeout, waitTimeout);
    EXPECT_GE(*actualTimeout, waitTimeout - elapsed);
}

TEST(TWaitPipelineStateTest, RetriesFailedRequest)
{
    auto client = New<StrictMock<TMockClient>>();

    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .Times(2)
        .WillOnce([] (const NYPath::TYPath&, const std::string&, const NYson::TYsonString&, const NApi::TFlowExecuteOptions& options) {
            EXPECT_EQ(options.Timeout, TDuration::Seconds(1));
            return MakeFuture<TFlowExecuteResult>(TError("Transient state request failure"));
        })
        .WillOnce([] (const NYPath::TYPath&, const std::string&, const NYson::TYsonString&, const NApi::TFlowExecuteOptions& options) {
            EXPECT_EQ(options.Timeout, TDuration::Seconds(1));
            return MakePipelineStateResult(EPipelineState::Stopped);
        });

    WaitPipelineState(
        Target(client),
        "//tmp/pipeline",
        EPipelineState::Stopped,
        TDuration::Hours(1),
        TDuration::Seconds(1));
}

TEST(TWaitPipelineStateTest, PropagatesLastErrorAfterRetryLimit)
{
    auto client = New<StrictMock<TMockClient>>();

    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .Times(10)
        .WillRepeatedly([] (const NYPath::TYPath&, const std::string&, const NYson::TYsonString&, const NApi::TFlowExecuteOptions&) {
            return MakeFuture<TFlowExecuteResult>(TError("Persistent state request failure"));
        });

    EXPECT_THROW_WITH_SUBSTRING(
        WaitPipelineState(
            Target(client),
            "//tmp/pipeline",
            EPipelineState::Stopped,
            TDuration::Hours(1),
            TDuration::Seconds(1)),
        "Persistent state request failure");
}

TEST(TWaitPipelineStateTest, AttachesLastErrorWhenWaitDeadlineExpires)
{
    auto client = New<StrictMock<TMockClient>>();

    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .WillOnce([] (const NYPath::TYPath&, const std::string&, const NYson::TYsonString&, const NApi::TFlowExecuteOptions& options) {
            Sleep(options.Timeout.value_or(TDuration::Zero()) + TDuration::MilliSeconds(10));
            return MakeFuture<TFlowExecuteResult>(TError("State request failed at the deadline"));
        });

    try {
        WaitPipelineState(
            Target(client),
            "//tmp/pipeline",
            EPipelineState::Stopped,
            TDuration::MilliSeconds(500),
            TDuration::Seconds(1));
        ADD_FAILURE() << "WaitPipelineState did not throw";
    } catch (const TErrorException& ex) {
        EXPECT_THAT(ex.Error().GetMessage(), StartsWith("Timed out after"));
        ASSERT_EQ(ex.Error().InnerErrors().size(), 1u);
        EXPECT_EQ(ex.Error().InnerErrors()[0].GetMessage(), "State request failed at the deadline");
    }
}

TEST(TWaitPipelineStateTest, ZeroWaitDoesNotIssueRequest)
{
    auto client = New<StrictMock<TMockClient>>();

    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .Times(0);

    EXPECT_THROW_WITH_SUBSTRING(
        WaitPipelineState(
            Target(client),
            "//tmp/pipeline",
            EPipelineState::Stopped,
            TDuration::Zero()),
        "Timed out after 0 seconds waiting for pipeline state \"stopped\"; "
        "the pipeline is still in state \"unknown\"");
}

////////////////////////////////////////////////////////////////////////////////

TError WaitPipelineStateUntilTimeout(EPipelineState targetState, EPipelineState observedState)
{
    auto client = New<StrictMock<TMockClient>>();
    EXPECT_CALL(*client, FlowExecute("//tmp/pipeline", "get-pipeline-state", _, _))
        .WillRepeatedly(Return(MakePipelineStateResult(observedState)));

    try {
        WaitPipelineState(Target(client), "//tmp/pipeline", targetState, TDuration::Seconds(2));
    } catch (const TErrorException& ex) {
        return ex.Error();
    }
    ADD_FAILURE() << "WaitPipelineState did not throw";
    return {};
}

////////////////////////////////////////////////////////////////////////////////

TEST(TWaitPipelineStateTest, ReportsStatesAndTimeoutWhenWaitDeadlineExpires)
{
    auto error = WaitPipelineStateUntilTimeout(EPipelineState::Working, EPipelineState::Pausing);

    EXPECT_EQ(
        error.GetMessage(),
        "Timed out after 2 seconds waiting for pipeline state \"working\"; "
        "the pipeline is still in state \"pausing\"");
    EXPECT_EQ(error.Attributes().Get<std::string>("target_state"), "working");
    EXPECT_EQ(error.Attributes().Get<std::string>("last_observed_state"), "pausing");
    EXPECT_EQ(error.Attributes().Get<TDuration>("timeout"), TDuration::Seconds(2));
}

TEST(TWaitPipelineStateTest, HintsAtNonGracefulUpdateWhenDrainStalls)
{
    auto error = WaitPipelineStateUntilTimeout(EPipelineState::Stopped, EPipelineState::Draining);

    EXPECT_EQ(
        error.GetMessage(),
        "Timed out after 2 seconds waiting for pipeline state \"stopped\"; "
        "the pipeline is still in state \"draining\"; "
        "if it cannot drain (for example, its jobs fail every epoch), "
        "set YT_FLOW_GRACEFUL_UPDATE=0 to pause the pipeline instead of stopping it; "
        "see the hotfix constraints in the release documentation before doing so");
}

TEST(TWaitPipelineStateTest, NoHintWhenDrainingIsNotBlockingStop)
{
    // The post-start wait can also observe Draining, but there pausing is not the escape.
    auto error = WaitPipelineStateUntilTimeout(EPipelineState::Working, EPipelineState::Draining);

    EXPECT_EQ(
        error.GetMessage(),
        "Timed out after 2 seconds waiting for pipeline state \"working\"; "
        "the pipeline is still in state \"draining\"");
}

////////////////////////////////////////////////////////////////////////////////

NYPath::TRichYPath MakePipelinePath()
{
    NYPath::TRichYPath path("//tmp/pipeline");
    path.SetCluster("primary");
    return path;
}

TIntrusivePtr<StrictMock<TMockClient>> MakeClientWithEmptyLog()
{
    auto client = New<StrictMock<TMockClient>>();
    // The controller log reader opens by reading the log table's total row count.
    EXPECT_CALL(*client, GetTabletInfos(_, _, _))
        .WillRepeatedly(Return(MakeFuture(std::vector<TTabletInfo>{{}})));

    auto nameTable = New<NTableClient::TNameTable>();
    nameTable->RegisterName("data");
    auto emptyLogBatch = NQueueClient::CreateQueueRowset(
        CreateRowset(nameTable, TSharedRange<NTableClient::TUnversionedRow>()),
        /*startOffset*/ 0);
    EXPECT_CALL(*client, PullQueue(_, _, _, _, _))
        .WillRepeatedly(Return(MakeFuture(TPullQueueResult{.Rowset = std::move(emptyLogBatch)})));
    return client;
}

TFuture<TFlowExecuteResult> MakeUnavailableFuture()
{
    return MakeFuture<TFlowExecuteResult>(TError("Controller is unavailable"));
}

////////////////////////////////////////////////////////////////////////////////

TEST(TWaitPipelineTest, DetachesWhenControllerStaysUnreachable)
{
    auto client = MakeClientWithEmptyLog();
    EXPECT_CALL(*client, FlowExecute(_, "get-pipeline-state", _, _))
        .WillRepeatedly(Return(MakeUnavailableFuture()));

    auto startInstant = TInstant::Now();
    WaitPipeline(Target(client), MakePipelinePath(), /*controllerUnavailableTimeout*/ TDuration::MilliSeconds(200));
    EXPECT_LT(TInstant::Now() - startInstant, TDuration::Seconds(30));
}

TEST(TWaitPipelineTest, TransientFailureDoesNotDetach)
{
    auto client = MakeClientWithEmptyLog();
    // Without the streak reset on the successful poll the second failure at ~300 ms would
    // exceed the 200 ms budget and the wait would detach before Completed.
    InSequence sequence;
    EXPECT_CALL(*client, FlowExecute(_, "get-pipeline-state", _, _))
        .WillOnce(Return(MakeUnavailableFuture()));
    EXPECT_CALL(*client, FlowExecute(_, "get-pipeline-state", _, _))
        .WillOnce(Return(MakePipelineStateResult(EPipelineState::Working)));
    EXPECT_CALL(*client, FlowExecute(_, "get-pipeline-state", _, _))
        .WillOnce(Return(MakeUnavailableFuture()));
    EXPECT_CALL(*client, FlowExecute(_, "get-pipeline-state", _, _))
        .WillOnce(Return(MakePipelineStateResult(EPipelineState::Completed)));

    WaitPipeline(Target(client), MakePipelinePath(), /*controllerUnavailableTimeout*/ TDuration::MilliSeconds(200));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
