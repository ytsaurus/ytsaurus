#include <yt/yt/flow/library/cpp/controller/config.h>
#include <yt/yt/flow/library/cpp/controller/controller.h>
#include <yt/yt/flow/library/cpp/controller/flow_executor.h>
#include <yt/yt/flow/library/cpp/controller/state_access.h>

#include <yt/yt/flow/library/cpp/controller/unittests/mock/persisted_state_manager.h>
#include <yt/yt/flow/library/cpp/controller/unittests/mock/yt_connector.h>

#include <yt/yt/flow/library/cpp/common/flow_core_build_info.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/internal_urls.h>
#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/process_function_graph.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage_state.h>

#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/api/rowset.h>

#include <yt/yt/client/cache/cache.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/client/tablet_client/public.h>

#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <util/system/type_name.h>

namespace NYT::NFlow::NController {
namespace {

using namespace NConcurrency;
using namespace NYTree;
using namespace NYson;

using ::testing::_;
using ::testing::HasSubstr;
using ::testing::Return;
using ::testing::StrictMock;

////////////////////////////////////////////////////////////////////////////////

class TSpecUpdateDiscardFunction
    : public IProcessFunction
{ };

YT_FLOW_DEFINE_PROCESS_FUNCTION(TSpecUpdateDiscardFunction);

class TSpecUpdateControllerMock
    : public IController
{
public:
    MOCK_METHOD(void, Initialize, (), (override));
    MOCK_METHOD(void, EnsureIsLeader, (), (const, override));
    MOCK_METHOD(TFlowViewKeeperPtr, GetFlowViewKeeper, (), (const, override));
    MOCK_METHOD(TNodeInfoPtr, GetNodeInfo, (), (const, override));
    MOCK_METHOD(IVersionProviderPtr, GetVersionProvider, (), (const, override));
    MOCK_METHOD(void, RegisterJobStatus, (const TJobId&, TJobStatusPtr), (override));
    MOCK_METHOD(void, RegisterWorkerStatus, (TStringBuf, TWorkerStatusPtr), (override));
};

////////////////////////////////////////////////////////////////////////////////

TPipelineSpecPtr MakeGraphPipelineSpec(bool includeRemovedNode)
{
    auto spec = New<TPipelineSpec>();
    auto stream = New<TStreamSpec>();
    stream->Schema = ConvertTo<NTableClient::TTableSchemaPtr>(TYsonStringBuf("[{name=key;type=uint64;}]"));
    spec->Streams["input"] = stream;

    auto producer = New<TComputationSpec>();
    producer->ComputationClassName = "NYT::NFlow::TSwiftPassthroughOrderedSourceComputation";
    producer->OutputStreamIds = {"input"};
    producer->SourceStreams["source"] = New<TSourceSpec>();
    producer->SourceStreams["source"]->SourceClassName = "NYT::NFlow::TRandomSource";
    producer->Postprocess();
    spec->Computations["producer"] = producer;

    auto computation = New<TComputationSpec>();
    computation->ComputationClassName = "NYT::NFlow::TProcessFunctionComputation";
    computation->InputStreamIds = {"input"};
    computation->GroupBySchema = ConvertTo<NTableClient::TTableSchemaPtr>(
        TYsonStringBuf("[{name=key;type=uint64;sort_order=ascending;}]"));
    computation->ProcessFunctionGraph = New<TProcessFunctionGraphSpec>();
    auto addNode = [&] (const std::string& nodeId) {
        auto node = New<TProcessFunctionGraphNodeSpec>();
        node->ProcessingFunction = TypeName<TSpecUpdateDiscardFunction>();
        node->InputStreamIds = {"input"};
        computation->ProcessFunctionGraph->Nodes[nodeId] = node;
    };
    addNode("retained");
    if (includeRemovedNode) {
        addNode("removed");
    }
    spec->Computations["graph"] = computation;
    spec->Postprocess();
    ResolveProcessFunctionGraphs(spec);
    ValidatePipelineSpec(spec, {});
    return spec;
}

TDynamicPipelineSpecPtr MakeGraphDynamicSpec(TStringBuf nodeId)
{
    auto spec = New<TDynamicPipelineSpec>();
    auto computation = New<TDynamicComputationSpec>();
    auto parameters = New<TProcessFunctionGraphDynamicParameters>();
    parameters->Nodes[std::string(nodeId)] = ConvertTo<IMapNodePtr>(TYsonStringBuf("{}"));
    computation->ProcessingFunctionParameters = ConvertTo<IMapNodePtr>(parameters);
    spec->Computations["graph"] = computation;
    return spec;
}

////////////////////////////////////////////////////////////////////////////////

class TFlowExecutorTest
    : public ::testing::Test
{
protected:
    TActionQueuePtr Queue_;
    TControllerServiceConfigPtr Config_;
    TIntrusivePtr<StrictMock<TMockYTConnector>> Connector_;
    const TIntrusivePtr<StrictMock<NApi::TMockClient>> Client_ = New<StrictMock<NApi::TMockClient>>();
    const IVersionProviderPtr VersionProvider_ = New<TFakeVersionProvider>();
    const TFlowViewKeeperPtr Keeper_ = New<TFlowViewKeeper>();
    const TFlowStatePtr State_ = New<TFlowState>();
    TVersionedPipelineSpecPtr Spec_ = New<TVersionedPipelineSpec>();
    TVersionedDynamicPipelineSpecPtr DynamicSpec_ = New<TVersionedDynamicPipelineSpec>();
    IFlowExecutorPtr Executor_;
    TPromise<void> PersistStarted_ = NewPromise<void>();
    TPromise<void> ResumePersist_ = NewPromise<void>();
    bool BlockNextPersist_ = false;
    int PersistCount_ = 0;

    void SetUp() override
    {
        Queue_ = New<TActionQueue>("SpecUpdateTest");
        Spec_->TrySetValue(MakeGraphPipelineSpec(/*includeRemovedNode*/ true), VersionProvider_);
        State_->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Stopped, VersionProvider_);
        SyncFlowView();

        auto controller = New<StrictMock<TSpecUpdateControllerMock>>();
        EXPECT_CALL(*controller, EnsureIsLeader()).WillRepeatedly(Return());
        EXPECT_CALL(*controller, GetFlowViewKeeper()).WillRepeatedly(Return(Keeper_));
        EXPECT_CALL(*controller, GetNodeInfo()).WillRepeatedly(Return(New<TNodeInfo>()));
        EXPECT_CALL(*controller, GetVersionProvider()).WillRepeatedly(Return(VersionProvider_));

        Connector_ = New<StrictMock<TMockYTConnector>>();
        EXPECT_CALL(*Connector_, GetClient()).WillRepeatedly(Return(Client_));
        EXPECT_CALL(*Connector_, GetPipelinePath()).WillRepeatedly(Return(NYPath::TRichYPath("//pipeline")));

        auto stateManager = New<StrictMock<TMockPersistedStateManager>>();
        EXPECT_CALL(*stateManager, RecoverSpec()).WillRepeatedly([this] {
            return CloneYsonStruct(Spec_);
        });
        EXPECT_CALL(*stateManager, RecoverDynamicSpec()).WillRepeatedly([this] {
            return CloneYsonStruct(DynamicSpec_);
        });
        EXPECT_CALL(*stateManager, RecoverSpecNode()).WillRepeatedly([this] {
            return ConvertToNode(Spec_);
        });
        EXPECT_CALL(*stateManager, RecoverDynamicSpecNode()).WillRepeatedly([this] {
            return ConvertToNode(DynamicSpec_);
        });
        EXPECT_CALL(*stateManager, RecoverFlowCoreTarget())
            .WillRepeatedly(Return(New<TVersionedFlowCoreTarget>()));
        EXPECT_CALL(*stateManager, PersistSpecs(_, _, _, _)).WillRepeatedly([this] (const std::optional<TVersionedPipelineSpecPtr>& spec, const std::optional<TPipelineImportantVersionsPtr>& expectedVersions, const std::optional<TVersionedDynamicPipelineSpecPtr>& dynamicSpec, const std::optional<TVersion>& expectedDynamicSpecVersion) {
            if (BlockNextPersist_) {
                BlockNextPersist_ = false;
                PersistStarted_.Set();
                WaitFor(ResumePersist_.ToFuture())
                    .ThrowOnError();
            }
            if (spec) {
                expectedVersions.value()->EnsureEqual(*MakePipelineImportantVersions(State_, Spec_));
            }
            if (dynamicSpec) {
                THROW_ERROR_EXCEPTION_UNLESS(
                    expectedDynamicSpecVersion == DynamicSpec_->GetVersion(),
                    NFlow::EErrorCode::SpecVersionMismatch,
                    "Dynamic spec version mismatch");
            }
            if (spec) {
                Spec_ = CloneYsonStruct(*spec);
            }
            if (dynamicSpec) {
                DynamicSpec_ = CloneYsonStruct(*dynamicSpec);
            }
            ++PersistCount_;
        });

        Config_ = New<TControllerServiceConfig>();
        Config_->SetSpecRetryCount = 1;
        Executor_ = CreateFlowExecutor(
            controller,
            stateManager,
            Connector_,
            Config_,
            /*orchidRoot*/ nullptr,
            CreateSyncStatusProfiler(),
            Queue_->GetInvoker());
    }

    void TearDown() override
    {
        Queue_->Shutdown();
    }

    void SyncFlowView()
    {
        State_->ExecutionSpec->PipelineSpec = Spec_;
        State_->ExecutionSpec->DynamicPipelineSpec = DynamicSpec_;
        Keeper_->Init(State_, New<TFlowEphemeralState>(), Spec_, DynamicSpec_);
    }
};

TEST_F(TFlowExecutorTest, ExternalStateLookupFailurePreservesInternalRowsAndRejectsDelete)
{
    auto& computation = GetOrCrash(Spec_->GetValue()->Computations, "graph");
    computation->RequiredResourceIds["resource"] = New<TResourceDescription>();
    computation->ExternalStateManagers["/state"] = New<TExternalStateManagerSpec>();
    DynamicSpec_->GetValue()->Computations["graph"] = New<TDynamicComputationSpec>();
    SyncFlowView();

    auto key = MakeKey(ui64(7));
    NTableClient::TUnversionedRowsBuilder rows;
    rows.AddRow("graph", ConvertToYsonString(key), "/counter", ConvertToYsonString(42));
    auto schema = ConvertTo<NTableClient::TTableSchemaPtr>(TYsonStringBuf(
        "[{name=computation_id;type=string;};{name=key;type=any;};{name=name;type=string;};{name=state;type=any;}]"));
    auto rowset = NApi::CreateRowset(schema, rows.Build());
    auto partitionSchema = ConvertTo<NTableClient::TTableSchemaPtr>(TYsonStringBuf(
        "[{name=partition_id;type=string;};{name=name;type=string;}]"));

    EXPECT_CALL(*Client_, SelectRows(HasSubstr("[//pipeline/states]"), _))
        .WillOnce(Return(MakeFuture(NApi::TSelectRowsResult{.Rowset = rowset})));
    EXPECT_CALL(*Client_, LookupRows("//pipeline/states", _, _, _))
        .WillOnce(Return(MakeFuture(NApi::TUnversionedLookupRowsResult{.Rowset = rowset})));
    EXPECT_CALL(*Client_, LookupRows("//pipeline/partition_states", _, _, _))
        .WillOnce(Return(MakeFuture(NApi::TUnversionedLookupRowsResult{
            .Rowset = NApi::CreateRowset(partitionSchema, TSharedRange<NTableClient::TUnversionedRow>{}),
        })));
    EXPECT_CALL(*Connector_, GetClientsCache()).WillRepeatedly(Return(nullptr));
    WaitFor(BIND([this, key] {
        auto error = Format("Controller resource %Qv is not ready for static spec version %v", "resource", Spec_->GetVersion());
        auto readArgument = TYsonString(TStringBuf("{computation_id=graph;target=all;}"));
        auto read = ConvertTo<TReadStatesResponse>(Executor_->Execute("read-states", readArgument, "alice"));
        ASSERT_EQ(std::ssize(read.KeyStates), 1);
        const auto& row = read.KeyStates.front();
        EXPECT_EQ(row.ComputationId, "graph");
        EXPECT_EQ(row.Key, key);
        EXPECT_EQ(ConvertTo<int>(GetOrCrash(row.States, "/counter")), 42);
        EXPECT_TRUE(read.ExternalKeyStates.empty());
        EXPECT_TRUE(read.JoinedExternalKeyStates.empty());
        EXPECT_THAT(read.Errors, ::testing::ElementsAre(HasSubstr(error)));

        auto argument = TYsonString(TStringBuf("{computation_id=graph;target=external_key_state;}"));
        auto preview = ConvertTo<TDeleteStatesResponse>(Executor_->Execute("delete-states", argument, "alice"));

        EXPECT_THAT(preview.Errors, ::testing::ElementsAre(HasSubstr(error)));
        EXPECT_FALSE(preview.Committed);
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
}

TEST_F(TFlowExecutorTest, PatchRecordsAuthenticatedUserAndControllerRevision)
{
    WaitFor(BIND([this] {
        auto argument = ConvertToNode(TYsonStringBuf(R"({set_path="/x";set_value=1;comment=reason;})"));
        argument->AsMap()->AddChild("expected_version", ConvertToNode(DynamicSpec_->GetVersion()));
        auto result = ConvertTo<IMapNodePtr>(Executor_->Execute(
            "patch-pipeline-dynamic-spec",
            ConvertToYsonString(argument),
            "alice"));

        auto select = ConvertToNode(TYsonStringBuf("{}"));
        select->AsMap()->AddChild("patch", ConvertToNode(result->GetChildValueOrThrow<TVersion>("patch_id")));
        auto patches = ConvertTo<IMapNodePtr>(Executor_->Execute(
            "get-pipeline-dynamic-spec-patches",
            ConvertToYsonString(select),
            "bob"));
        auto records = patches->GetChildOrThrow("patches")->AsList();
        ASSERT_EQ(records->GetChildCount(), 1);
        auto patch = records->GetChildOrThrow(0)->AsMap();
        EXPECT_EQ(patch->GetChildValueOrThrow<std::string>("author"), "alice");
        EXPECT_EQ(patch->GetChildValueOrDefault<std::optional<std::string>>("commit_url", std::nullopt),
            NInternalUrls::CommitUrl(GetFlowCoreBuildInfo()->CommitHash));
        EXPECT_FALSE(patch->FindChild("revision"));
        EXPECT_EQ(patch->GetChildValueOrDefault<std::optional<std::string>>("revision_url", std::nullopt),
            NInternalUrls::RevisionUrl(GetFlowCoreBuildInfo()->BaseSvnRevision));
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
}

class TFlowExecutorSpecUpdateTest
    : public TFlowExecutorTest
    , public ::testing::WithParamInterface<bool>
{
protected:
    void UpdateDynamicSpec(const TDynamicPipelineSpecPtr& spec)
    {
        if (GetParam()) {
            TSetPipelineSpecsArg argument;
            argument.DynamicSpec = ConvertToNode(spec);
            argument.ValidateStrict = false;
            Executor_->SetPipelineSpecs(argument);
        } else {
            TSetPipelineDynamicSpecArg argument;
            argument.Spec = ConvertToNode(spec);
            Executor_->SetPipelineDynamicSpec(argument);
        }
    }

    void RunConcurrentUpdates(bool staticFirst)
    {
        WaitFor(BIND([this, staticFirst] {
            auto staticUpdate = BIND([this] {
                TSetPipelineSpecArg argument;
                argument.Spec = ConvertToNode(MakeGraphPipelineSpec(/*includeRemovedNode*/ false));
                Executor_->SetPipelineSpec(argument);
            });
            auto dynamicUpdate = BIND([this] {
                UpdateDynamicSpec(MakeGraphDynamicSpec("removed"));
            });

            BlockNextPersist_ = true;
            auto first = (staticFirst ? staticUpdate : dynamicUpdate)
                .AsyncVia(Queue_->GetInvoker())
                .Run();
            WaitFor(PersistStarted_.ToFuture().WithTimeout(TDuration::Seconds(5)))
                .ThrowOnError();

            auto second = (staticFirst ? dynamicUpdate : staticUpdate)
                .AsyncVia(Queue_->GetInvoker())
                .Run();
            // A barrier on the same queue lets the second request run until it yields.
            WaitFor(BIND([] {
            }).AsyncVia(Queue_->GetInvoker())
                    .Run())
                .ThrowOnError();
            EXPECT_FALSE(second.IsSet());

            ResumePersist_.Set();
            WaitFor(first.WithTimeout(TDuration::Seconds(5)))
                .ThrowOnError();
            auto error = WaitFor(second.WithTimeout(TDuration::Seconds(5)));
            EXPECT_FALSE(error.IsOK());
            EXPECT_THAT(ToString(error), HasSubstr("Unknown process function graph node \"removed\""));
            EXPECT_EQ(PersistCount_, 1);
            EXPECT_TRUE(AreNodesEqual(ConvertToNode(Spec_->GetValue()), ConvertToNode(MakeGraphPipelineSpec(!staticFirst))));
            EXPECT_TRUE(AreNodesEqual(
                ConvertToNode(DynamicSpec_->GetValue()),
                ConvertToNode(staticFirst ? New<TDynamicPipelineSpec>() : MakeGraphDynamicSpec("removed"))));
            EXPECT_NO_THROW(ValidateProcessFunctionGraphDynamicSpec(Spec_->GetValue(), DynamicSpec_->GetValue()));

            // Simulate the controller observing the committed specs before the next update.
            SyncFlowView();
            UpdateDynamicSpec(MakeGraphDynamicSpec("retained"));
            EXPECT_EQ(PersistCount_, 2);
            EXPECT_NO_THROW(ValidateProcessFunctionGraphDynamicSpec(Spec_->GetValue(), DynamicSpec_->GetValue()));
        }).AsyncVia(Queue_->GetInvoker())
                .Run()
                .WithTimeout(TDuration::Seconds(20)))
            .ThrowOnError();
    }
};

TEST_P(TFlowExecutorSpecUpdateTest, SupportedFeaturesWithoutFlowView)
{
    WaitFor(BIND([this] {
        Keeper_->Reset();
        const auto argument = TYsonString(TStringBuf("{}"));
        auto commands = ConvertTo<std::vector<std::string>>(Executor_->Execute("list", argument, "alice"));
        EXPECT_THAT(commands, ::testing::Contains("get-supported-features"));
        auto features = ConvertTo<std::vector<std::string>>(Executor_->Execute("get-supported-features", argument, "alice"));
        EXPECT_THAT(features, ::testing::ElementsAre("dynamic_spec_patches", "spec_update_without_stop"));
        auto permission = ConvertTo<IMapNodePtr>(Executor_->Execute(
            "get-command-required-permission",
            TYsonString(TStringBuf("{command=get-supported-features;}")),
            "alice"));
        EXPECT_EQ(permission->GetChildValueOrThrow<EPermission>("permission"), EPermission::Read);
        EXPECT_EQ(PersistCount_, 0);
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
}

TEST_P(TFlowExecutorSpecUpdateTest, FailedMessageActionsUseExistingRetryBudget)
{
    WaitFor(BIND([this] {
        Config_->SetSpecRetryCount = 2;
        Config_->SetSpecRetryPeriod = TDuration::Zero();
        EXPECT_CALL(*Connector_, StartTransaction(NTransactionClient::ETransactionType::Tablet, _))
            .Times(2)
            .WillRepeatedly(Return(MakeFuture<NApi::ITransactionPtr>(TError(
                NTabletClient::EErrorCode::TransactionLockConflict,
                "Row lock conflict"))));
        EXPECT_THROW_THAT(
            Executor_->Execute(
                "discard-failed-message",
                TYsonString(TStringBuf(R"({computation_id=capture;stream_id=input;key=[7u];message_id="id";})")),
                "alice"),
            HasSubstr("Row lock conflict"));
    }).AsyncVia(Queue_->GetInvoker())
            .Run()
            .WithTimeout(TDuration::Seconds(20)))
        .ThrowOnError();
}

TEST_P(TFlowExecutorSpecUpdateTest, FailedMessageActionsDoNotBlockDynamicSpecUpdate)
{
    WaitFor(BIND([this] {
        UpdateStreamSpecStorageState(
            State_->ExecutionSpec->StreamSpecStorageState,
            *Spec_->GetValue(),
            New<TFakeTimeProvider>(),
            VersionProvider_);

        for (bool repair : {true, false}) {
            SyncFlowView();
            const auto initialPersistCount = PersistCount_;
            auto transactionStarted = NewPromise<void>();
            auto transaction = NewPromise<NApi::ITransactionPtr>();
            EXPECT_CALL(*Connector_, StartTransaction(NTransactionClient::ETransactionType::Tablet, _))
                .WillOnce([&] (auto, const auto&) {
                    transactionStarted.Set();
                    return transaction.ToFuture();
                });

            auto action = BIND([this, repair] {
                auto argument = ConvertTo<IMapNodePtr>(TYsonStringBuf(R"({computation_id=graph;stream_id=input;key=[7u];message_id="id";})"));
                if (repair) {
                    auto payload = NTableClient::SerializeToString(NTableClient::TUnversionedValueRange{NTableClient::MakeUnversionedUint64Value(7)});
                    argument->AddChild("payload", ConvertToNode(payload));
                }
                Executor_->Execute(
                    repair ? "repair-failed-message" : "discard-failed-message",
                    ConvertToYsonString(argument),
                    "alice");
            }).AsyncVia(Queue_->GetInvoker())
                .Run();
            WaitFor(transactionStarted.ToFuture().WithTimeout(TDuration::Seconds(5)))
                .ThrowOnError();

            auto update = BIND([this, repair] {
                UpdateDynamicSpec(MakeGraphDynamicSpec(repair ? "retained" : "removed"));
            }).AsyncVia(Queue_->GetInvoker())
                .Run();
            auto updateError = WaitFor(update.WithTimeout(TDuration::Seconds(5)));
            transaction.Set(TError("Test transaction stopped"));

            EXPECT_TRUE(updateError.IsOK()) << ToString(updateError);
            auto actionError = WaitFor(action.WithTimeout(TDuration::Seconds(5)));
            EXPECT_THAT(ToString(actionError), HasSubstr("Test transaction stopped"));
            EXPECT_EQ(PersistCount_, initialPersistCount + 1);
        }
    }).AsyncVia(Queue_->GetInvoker())
            .Run()
            .WithTimeout(TDuration::Seconds(20)))
        .ThrowOnError();
}

TEST_P(TFlowExecutorSpecUpdateTest, DynamicUpdateRevalidatesAfterStaticUpdate)
{
    RunConcurrentUpdates(/*staticFirst*/ true);
}

TEST_P(TFlowExecutorSpecUpdateTest, RemovePipelineSpecPreservesVersionAndStateGuards)
{
    WaitFor(BIND([this] {
        State_->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Paused, VersionProvider_);
        SyncFlowView();
        auto version = Spec_->GetVersion();
        TRemovePipelineSpecArg argument;
        argument.Path = "/computations/graph/processing_function_parameters/graph/nodes/removed";
        argument.ExpectedVersion = TVersion(version.Underlying() + 1);
        argument.Force = true;
        auto remove = [&] {
            return ConvertTo<TSetPipelineSpecResult>(Executor_->Execute(
                "remove-pipeline-spec",
                ConvertToYsonString(argument),
                "alice"));
        };

        EXPECT_THROW_THAT(remove(), HasSubstr("Spec version mismatch"));
        argument.ExpectedVersion = version;
        argument.Force = false;
        EXPECT_THROW_THAT(remove(), HasSubstr("stop the pipeline"));
        EXPECT_EQ(PersistCount_, 0);

        argument.Force = true;
        auto result = remove();
        EXPECT_GT(result.Version, version);
        EXPECT_EQ(result.Version, Spec_->GetVersion());
        EXPECT_EQ(PersistCount_, 1);
        EXPECT_TRUE(AreNodesEqual(
            ConvertToNode(Spec_->GetValue()),
            ConvertToNode(MakeGraphPipelineSpec(/*includeRemovedNode*/ false))));

        argument.ExpectedVersion.reset();
        EXPECT_THROW(remove(), TErrorException);
        EXPECT_EQ(PersistCount_, 1);
        EXPECT_EQ(Spec_->GetVersion(), result.Version);

        auto permission = ConvertTo<IMapNodePtr>(Executor_->Execute(
            "get-command-required-permission",
            TYsonString(TStringBuf("{command=remove-pipeline-spec;}")),
            "alice"));
        EXPECT_EQ(permission->GetChildValueOrThrow<EPermission>("permission"), EPermission::Write);
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
}

TEST_P(TFlowExecutorSpecUpdateTest, StaticUpdateRevalidatesAfterDynamicUpdate)
{
    RunConcurrentUpdates(/*staticFirst*/ false);
}

TEST_P(TFlowExecutorSpecUpdateTest, PagedTimerStoreBackend)
{
    WaitFor(BIND([this] {
        auto spec = MakeGraphPipelineSpec(/*includeRemovedNode*/ true);
        spec->Computations["graph"]->TimerStoreBackend = ETimerStoreBackend::Paged;
        if (GetParam()) {
            TSetPipelineSpecsArg argument;
            argument.Spec = ConvertToNode(spec);
            Executor_->SetPipelineSpecs(argument);
        } else {
            TSetPipelineSpecArg argument;
            argument.Spec = ConvertToNode(spec);
            Executor_->SetPipelineSpec(argument);
        }
        EXPECT_EQ(PersistCount_, 1);
        EXPECT_EQ(Spec_->GetValue()->Computations["graph"]->TimerStoreBackend, ETimerStoreBackend::Paged);
    }).AsyncVia(Queue_->GetInvoker())
            .Run()
            .WithTimeout(TDuration::Seconds(20)))
        .ThrowOnError();
}

INSTANTIATE_TEST_SUITE_P(
    DynamicSpecApi,
    TFlowExecutorSpecUpdateTest,
    ::testing::Bool(),
    [] (const ::testing::TestParamInfo<bool>& info) {
        return info.param ? "Combined" : "Separate";
    });

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NController
