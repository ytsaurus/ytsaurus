#include <yt/yt/flow/library/cpp/agent/poller.h>
#include <yt/yt/flow/library/cpp/agent/snapshot_reconciler.h>
#include <yt/yt/flow/library/cpp/agent/state.h>

#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/client/api/dynamic_table_client.h>
#include <yt/yt/client/api/rowset.h>
#include <yt/yt/client/api/security_client.h>

#include <yt/yt/client/security_client/public.h>

#include <yt/yt/client/table_client/row_batch.h>

#include <yt/yt/client/unittests/mock/client.h>
#include <yt/yt/client/unittests/mock/table_reader.h>
#include <yt/yt/client/unittests/mock/transaction.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/fluent.h>

#include <algorithm>

namespace NYT::NFlow::NAgent {
namespace {

using namespace NApi;
using namespace NConcurrency;
using namespace NObjectClient;
using namespace NSecurityClient;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYTree;
using namespace NYson;

using ::testing::_;
using ::testing::HasSubstr;
using ::testing::NiceMock;
using ::testing::Return;

////////////////////////////////////////////////////////////////////////////////

TSelectRowsResult MakePipelineIdRows(const std::vector<std::string>& pipelineIds)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("pipeline_id", ESimpleLogicalValueType::String),
    });
    auto rowBuffer = New<TRowBuffer>();
    std::vector<TUnversionedRow> rows;
    rows.reserve(pipelineIds.size());
    for (const auto& pipelineId : pipelineIds) {
        TUnversionedOwningRowBuilder builder;
        builder.AddValue(MakeUnversionedStringValue(pipelineId, 0));
        rows.push_back(rowBuffer->CaptureRow(builder.FinishRow()));
    }
    return {
        .Rowset = CreateRowset(
            schema,
            MakeSharedRange(std::move(rows), std::move(rowBuffer))),
    };
}

TYsonString MakePipelineNode(
    TObjectId pipelineId,
    const NYPath::TYPath& livePath,
    const std::string& pipelineName = "pipeline",
    const std::optional<std::string>& controllerAddress = std::nullopt)
{
    // clang-format off
    return BuildYsonStringFluently()
        .BeginAttributes()
            .Item("id").Value(pipelineId)
            .Item("path").Value(livePath)
            .Item("pipeline_format_version").Value(CurrentPipelineFormatVersion)
            .Item("pipeline_name").Value(pipelineName)
            .OptionalItem("leader_controller_address", controllerAddress)
        .EndAttributes()
        .Entity();
    // clang-format on
}

TFlowExecuteResult MakePipelineDescription(
    const std::string& state = "working",
    const std::string& diagnostic = "aggregated diagnostic")
{
    // clang-format off
    auto result = BuildYsonStringFluently()
        .BeginMap()
            .Item("status").Value(state)
            .Item("messages").BeginList()
                .Item().BeginMap()
                    .Item("text").Value(diagnostic)
                .EndMap()
            .EndList()
            .Item("authentication").BeginMap()
                .Item("method").Value("oauth")
                .Item("subject_type").Value("user")
                .Item("subject").Value("alice")
                .Item("display_name").Value("Alice")
            .EndMap()
            .Item("worker_count").Value(3)
            .Item("current_resource_usage").BeginMap()
                .Item("cpu_usage_cores").Value(1.5)
                .Item("memory_usage").Value(1024)
            .EndMap()
            .Item("future_field").Value("preserved")
        .EndMap();
    // clang-format on
    return {
        .Result = std::move(result),
    };
}

//! Mirrors the status_only response of a controller that has no flow view yet.
TFlowExecuteResult MakeDescriptionWithoutFlowView()
{
    // clang-format off
    auto result = BuildYsonStringFluently()
        .BeginMap()
            .Item("status").Value("unknown")
            .Item("messages").BeginList()
                .Item().BeginMap()
                    .Item("text").Value("Retryable controller error")
                .EndMap()
                .Item().BeginMap()
                    .Item("text").Value("Flow view is not available (probably uninitialized)")
                    .Item("level").Value("warning")
                .EndMap()
            .EndList()
            .Item("worker_count").Value(0)
            .Item("partial").Value(true)
        .EndMap();
    // clang-format on
    return {
        .Result = std::move(result),
    };
}

//! Mirrors the key-column check of a real tablet transaction.
void ExpectValidInventoryRows(
    const TNameTablePtr& nameTable,
    const TSharedRange<TUnversionedRow>& rows)
{
    for (const auto* columnName : {"cluster", "pipeline_id"}) {
        auto columnId = nameTable->FindId(columnName);
        ASSERT_TRUE(columnId) << "Missing key column " << columnName;
        for (const auto& row : rows) {
            auto it = std::ranges::find_if(row, [&] (const TUnversionedValue& value) {
                return value.Id == *columnId;
            });
            EXPECT_TRUE(it != row.end() && it->Type != EValueType::Null)
                << "Null key column " << columnName;
        }
    }
}

void ConfigureTabletTransactions(
    const TIntrusivePtr<NiceMock<TMockClient>>& client,
    const TIntrusivePtr<NiceMock<TMockTransaction>>& transaction)
{
    ON_CALL(*client, StartTransaction(_, _))
        .WillByDefault(Return(MakeFuture<ITransactionPtr>(transaction)));
    ON_CALL(*transaction, Commit(_))
        .WillByDefault(Return(MakeFuture(TTransactionCommitResult{})));
    ON_CALL(*transaction, WriteRows(_, _, _, _, _))
        .WillByDefault([] (
            const NYPath::TYPath&,
            TNameTablePtr nameTable,
            TSharedRange<TUnversionedRow>
                rows,
            const TModifyRowsOptions&,
            ELockType) {
            ExpectValidInventoryRows(nameTable, rows);
        });
}

TError MakeReadDenial()
{
    TCheckPermissionResult result;
    result.Action = ESecurityAction::Deny;
    return TError("Error getting pipeline").With(result.ToError("robot", EPermission::Read));
}

//! Resembles an RPC proxy role check failure: an authorization error that is not a read denial.
TError MakeProxyRoleDenial()
{
    TCheckPermissionResult result;
    result.Action = ESecurityAction::Deny;
    return TError(NSecurityClient::EErrorCode::AuthorizationError, "Proxy role access denied")
        .With(result.ToError("robot", EPermission::Use));
}

std::vector<std::string> MakeSortedPipelineIds(int count)
{
    std::vector<std::string> pipelineIds;
    pipelineIds.reserve(count);
    for (int index = 0; index < count; ++index) {
        pipelineIds.push_back(ToString(TObjectId(TGuid::Create())));
    }
    std::sort(pipelineIds.begin(), pipelineIds.end());
    return pipelineIds;
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowAgentTest, ScanRejectsIncompleteResultsAndNonIncreasingKeys)
{
    auto client = New<NiceMock<TMockClient>>();
    auto config = New<TFlowAgentConfig>();
    config->ScanBatchSize = 2;
    auto pipelineIds = MakeSortedPipelineIds(1);
    auto noop = [] (const std::vector<std::string>&) {
    };

    for (auto incompleteInput : {true, false}) {
        auto result = MakePipelineIdRows(pipelineIds);
        result.Statistics.IncompleteInput = incompleteInput;
        result.Statistics.IncompleteOutput = !incompleteInput;
        EXPECT_CALL(*client, SelectRows(_, _))
            .WillOnce(Return(MakeFuture(result)));
        EXPECT_THROW(ScanFlowAgentPipelineIds(client, config, noop), TErrorException);
    }

    EXPECT_CALL(*client, SelectRows(_, _))
        .WillOnce(Return(MakeFuture(MakePipelineIdRows({pipelineIds[0], pipelineIds[0]}))));
    EXPECT_THROW(ScanFlowAgentPipelineIds(client, config, noop), TErrorException);
}

TEST(TFlowAgentTest, PollingDeletesOnlyMissingMarkerAndRejectsAmbiguousMetadata)
{
    auto pipelineId = TObjectId(TGuid::Create());
    auto attributes = CreateEphemeralAttributes();
    attributes->Set("id", pipelineId);
    attributes->Set("path", "//tmp/pipeline");

    EXPECT_FALSE(ParseFlowPipelineMetadata(*attributes, pipelineId));

    attributes->Set("pipeline_format_version", CurrentPipelineFormatVersion);
    auto metadata = ParseFlowPipelineMetadata(*attributes, pipelineId);
    ASSERT_TRUE(metadata);
    EXPECT_TRUE(metadata->LivePath == "//tmp/pipeline");
    EXPECT_TRUE(metadata->PipelineFormatVersion == CurrentPipelineFormatVersion);

    attributes->Set("pipeline_format_version", "1");
    EXPECT_THROW(ParseFlowPipelineMetadata(*attributes, pipelineId), TErrorException);
    attributes->Set("pipeline_format_version", CurrentPipelineFormatVersion);
    EXPECT_THROW(ParseFlowPipelineMetadata(*attributes, TObjectId(TGuid::Create())), TErrorException);
}

TEST(TFlowAgentTest, StatusDescriptionValidationPreservesCanonicalPayload)
{
    auto description = TYsonString(TStringBuf(
        "{status=working;messages=[{text=diagnostic;}];future_field=preserved;}"));
    auto validated = ConvertTo<IMapNodePtr>(
        ValidateFlowPipelineStatusDescription(description));
    EXPECT_EQ(validated->GetChildValueOrThrow<std::string>("status"), "working");
    EXPECT_EQ(validated->GetChildOrThrow("messages")->AsList()->GetChildCount(), 1);
    EXPECT_EQ(
        validated->GetChildValueOrThrow<std::string>("future_field"),
        "preserved");

    EXPECT_THROW(
        ValidateFlowPipelineStatusDescription(TYsonString(TStringBuf("[]"))),
        TErrorException);
    EXPECT_THROW(
        ValidateFlowPipelineStatusDescription(TYsonString(TStringBuf("{messages=[];}"))),
        TErrorException);
    EXPECT_THROW(
        ValidateFlowPipelineStatusDescription(TYsonString(TStringBuf("{status=1;messages=[];}"))),
        TErrorException);
    EXPECT_THROW(
        ValidateFlowPipelineStatusDescription(TYsonString(TStringBuf("{status=working;}"))),
        TErrorException);
    EXPECT_THROW(
        ValidateFlowPipelineStatusDescription(TYsonString(TStringBuf("{status=working;messages={};}"))),
        TErrorException);
}

TEST(TFlowAgentTest, PollingPassContinuesAfterPipelineFailureAcrossBatches)
{
    auto client = New<NiceMock<TMockClient>>();
    auto transaction = New<NiceMock<TMockTransaction>>();
    ConfigureTabletTransactions(client, transaction);

    auto config = New<TFlowAgentConfig>();
    config->Cluster = "hahn";
    config->ScanBatchSize = 2;
    config->PollConcurrency = 1;
    auto pipelineIds = MakeSortedPipelineIds(3);

    int selectCount = 0;
    ON_CALL(*client, SelectRows(_, _))
        .WillByDefault([&] (const std::string& query, const TSelectRowsOptions& options) {
            EXPECT_EQ(options.Timestamp, SyncLastCommittedTimestamp);
            // The table is shared by all clusters; the scan must stay within the own cluster.
            EXPECT_THAT(query, HasSubstr("where cluster = {cluster}"));
            auto placeholders = ConvertTo<IMapNodePtr>(options.PlaceholderValues);
            EXPECT_EQ(placeholders->GetChildValueOrThrow<std::string>("cluster"), "hahn");
            ++selectCount;
            if (selectCount == 1) {
                EXPECT_THAT(query, HasSubstr("order by pipeline_id limit 2"));
                return MakeFuture(MakePipelineIdRows({pipelineIds[0], pipelineIds[1]}));
            }
            EXPECT_THAT(query, HasSubstr("pipeline_id > {last_pipeline_id}"));
            EXPECT_EQ(placeholders->GetChildValueOrThrow<std::string>("last_pipeline_id"), pipelineIds[1]);
            return MakeFuture(MakePipelineIdRows({pipelineIds[2]}));
        });

    std::vector<std::string> attemptedIds;
    ON_CALL(*client, GetNode(_, _))
        .WillByDefault([&] (const NYPath::TYPath& path, const TGetNodeOptions&) {
            auto pipelineId = path.substr(1);
            attemptedIds.push_back(pipelineId);
            if (pipelineId == pipelineIds[0]) {
                return MakeFuture<TYsonString>(TError("transient master failure"));
            }
            TObjectId objectId;
            YT_VERIFY(TObjectId::FromString(pipelineId, &objectId));
            return MakeFuture(MakePipelineNode(objectId, Format("//tmp/%v", pipelineId)));
        });
    ON_CALL(*client, FlowExecute(_, _, _, _))
        .WillByDefault(Return(MakeFuture(MakePipelineDescription())));

    std::vector<std::string> writtenIds;
    ON_CALL(*transaction, WriteRows(_, _, _, _, _))
        .WillByDefault([&] (
            const NYPath::TYPath&,
            TNameTablePtr nameTable,
            TSharedRange<TUnversionedRow>
                rows,
            const TModifyRowsOptions&,
            ELockType) {
            ExpectValidInventoryRows(nameTable, rows);
            EXPECT_EQ(FromUnversionedValue<std::string>(rows[0][nameTable->GetIdOrThrow("cluster")]), "hahn");
            writtenIds.push_back(FromUnversionedValue<std::string>(
                rows[0][nameTable->GetIdOrThrow("pipeline_id")]));
        });

    auto poller = New<TFlowAgentPoller>(
        GetSyncInvoker(),
        GetSyncInvoker(),
        client,
        client,
        config);
    EXPECT_NO_THROW(poller->PollOnce(TGuid::Create()));

    EXPECT_EQ(selectCount, 2);
    EXPECT_EQ(attemptedIds, pipelineIds);
    EXPECT_EQ(writtenIds, pipelineIds);
}

TEST(TFlowAgentTest, PollingDeletesNotFoundButRetainsTransientFailures)
{
    auto client = New<NiceMock<TMockClient>>();
    auto transaction = New<NiceMock<TMockTransaction>>();
    ConfigureTabletTransactions(client, transaction);

    auto config = New<TFlowAgentConfig>();
    config->Cluster = "hahn";
    config->ScanBatchSize = 10;
    config->PollConcurrency = 1;
    auto pipelineIds = MakeSortedPipelineIds(3);
    ON_CALL(*client, SelectRows(_, _))
        .WillByDefault(Return(MakeFuture(MakePipelineIdRows(pipelineIds))));
    ON_CALL(*client, GetNode(_, _))
        .WillByDefault([&] (const NYPath::TYPath& path, const TGetNodeOptions&) {
            auto pipelineId = path.substr(1);
            if (pipelineId == pipelineIds[0]) {
                return MakeFuture<TYsonString>(TError(
                    NYTree::EErrorCode::ResolveError,
                    "pipeline was deleted"));
            }
            if (pipelineId == pipelineIds[1]) {
                TObjectId objectId;
                YT_VERIFY(TObjectId::FromString(pipelineId, &objectId));
                auto node = ConvertToNode(MakePipelineNode(objectId, "//tmp/malformed"));
                node->MutableAttributes()->Set("pipeline_format_version", "malformed");
                return MakeFuture(ConvertToYsonString(node));
            }
            return MakeFuture<TYsonString>(TError("transient master failure"));
        });

    std::vector<std::string> deletedIds;
    ON_CALL(*transaction, DeleteRows(_, _, _, _))
        .WillByDefault([&] (
            const NYPath::TYPath&,
            TNameTablePtr nameTable,
            TSharedRange<TLegacyKey>
                keys,
            const TModifyRowsOptions&) {
            EXPECT_EQ(FromUnversionedValue<std::string>(keys[0][nameTable->GetIdOrThrow("cluster")]), "hahn");
            deletedIds.push_back(FromUnversionedValue<std::string>(
                keys[0][nameTable->GetIdOrThrow("pipeline_id")]));
        });

    auto poller = New<TFlowAgentPoller>(
        GetSyncInvoker(),
        GetSyncInvoker(),
        client,
        client,
        config);
    EXPECT_NO_THROW(poller->PollOnce(TGuid::Create()));

    EXPECT_EQ(deletedIds, (std::vector{pipelineIds[0], pipelineIds[1]}));
}

TEST(TFlowAgentTest, PollingHealsMovedMetadataAndPreservesSummaryOnControllerFailure)
{
    auto client = New<NiceMock<TMockClient>>();
    auto transaction = New<NiceMock<TMockTransaction>>();
    ConfigureTabletTransactions(client, transaction);

    auto config = New<TFlowAgentConfig>();
    config->ScanBatchSize = 10;
    config->PollConcurrency = 1;
    auto pipelineIds = MakeSortedPipelineIds(2);
    std::vector<NYPath::TYPath> livePaths{
        "//moved/controller-unavailable",
        "//moved/healthy",
    };
    ON_CALL(*client, SelectRows(_, _))
        .WillByDefault(Return(MakeFuture(MakePipelineIdRows(pipelineIds))));
    ON_CALL(*client, GetNode(_, _))
        .WillByDefault([&] (const NYPath::TYPath& path, const TGetNodeOptions&) {
            auto pipelineId = path.substr(1);
            auto index = pipelineId == pipelineIds[0] ? 0 : 1;
            TObjectId objectId;
            YT_VERIFY(TObjectId::FromString(pipelineId, &objectId));
            auto controllerAddress = index == 0
                ? std::make_optional<std::string>("controller-host:9013")
                : std::nullopt;
            return MakeFuture(MakePipelineNode(objectId, livePaths[index], "pipeline", controllerAddress));
        });
    int failedPollCount = 0;
    ON_CALL(*client, FlowExecute(_, _, _, _))
        .WillByDefault([&] (
            const NYPath::TYPath& path,
            const std::string& command,
            const TYsonString& argument,
            const TFlowExecuteOptions&) {
            EXPECT_EQ(command, "describe-pipeline");
            EXPECT_TRUE(
                ConvertTo<IMapNodePtr>(argument)
                    ->GetChildValueOrThrow<bool>("status_only"));
            if (path == Format("#%v", pipelineIds[0])) {
                ++failedPollCount;
                if (failedPollCount == 1) {
                    return MakeFuture<TFlowExecuteResult>(
                        TError(NYT::EErrorCode::Timeout, "controller unavailable")
                            .With(TError(NYT::EErrorCode::Canceled, "controller request canceled")));
                }
                return MakeFuture<TFlowExecuteResult>(TError("Controller failure: %v", std::string(40_KB, 'x')));
            }
            return MakeFuture(MakePipelineDescription("paused"));
        });

    struct TWrite
    {
        std::string PipelineId;
        std::optional<NYPath::TYPath> LivePath;
        std::optional<TYsonString> Summary;
        std::optional<i64> LastSuccessfulPollTime;
        std::optional<TError> PollError;
        IMapNodePtr PartialSummary;
        bool HasSummaryColumn = false;
        bool HasPollTimeColumn = false;
        bool HasPollErrorColumn = false;
    };

    std::vector<TWrite> writes;
    ON_CALL(*transaction, WriteRows(_, _, _, _, _))
        .WillByDefault([&] (
            const NYPath::TYPath&,
            TNameTablePtr nameTable,
            TSharedRange<TUnversionedRow>
                rows,
            const TModifyRowsOptions& options,
            ELockType) {
            EXPECT_TRUE(options.AllowMissingKeyColumns);
            ExpectValidInventoryRows(nameTable, rows);
            TWrite write{
                .PipelineId = FromUnversionedValue<std::string>(
                    rows[0][nameTable->GetIdOrThrow("pipeline_id")]),
            };
            if (auto livePathColumnId = nameTable->FindId("live_path")) {
                write.LivePath = FromUnversionedValue<std::string>(rows[0][*livePathColumnId]);
            }
            if (auto summaryColumnId = nameTable->FindId("summary")) {
                write.HasSummaryColumn = true;
                write.Summary = FromUnversionedValue<TYsonString>(rows[0][*summaryColumnId]);
            }
            if (auto timeColumnId = nameTable->FindId("last_successful_poll_time")) {
                write.HasPollTimeColumn = true;
                write.LastSuccessfulPollTime = FromUnversionedValue<i64>(rows[0][*timeColumnId]);
            }
            if (auto errorColumnId = nameTable->FindId("poll_error")) {
                write.HasPollErrorColumn = true;
                if (rows[0][*errorColumnId].Type != EValueType::Null) {
                    write.PollError = ConvertTo<TError>(FromUnversionedValue<TYsonString>(rows[0][*errorColumnId]));
                }
            }
            if (auto partialColumnId = nameTable->FindId("partial_summary")) {
                if (rows[0][*partialColumnId].Type != EValueType::Null) {
                    write.PartialSummary = ConvertTo<IMapNodePtr>(FromUnversionedValue<TYsonString>(rows[0][*partialColumnId]));
                }
            }
            writes.push_back(std::move(write));
        });

    auto poller = New<TFlowAgentPoller>(
        GetSyncInvoker(),
        GetSyncInvoker(),
        client,
        client,
        config);
    EXPECT_NO_THROW(poller->PollOnce(TGuid::Create()));
    EXPECT_NO_THROW(poller->PollOnce(TGuid::Create()));

    ASSERT_EQ(writes.size(), 4u);
    EXPECT_EQ(writes[0].PipelineId, pipelineIds[0]);
    EXPECT_EQ(writes[0].LivePath, livePaths[0]);
    EXPECT_FALSE(writes[0].Summary);
    EXPECT_FALSE(writes[0].LastSuccessfulPollTime);
    EXPECT_FALSE(writes[0].HasSummaryColumn);
    EXPECT_FALSE(writes[0].HasPollTimeColumn);
    // An unreachable controller gives a partial result built from the node attributes.
    EXPECT_TRUE(writes[0].HasPollErrorColumn);
    EXPECT_FALSE(writes[0].PollError);
    ASSERT_TRUE(writes[0].PartialSummary);
    EXPECT_EQ(writes[0].PartialSummary->GetChildValueOrThrow<std::string>("live_path"), livePaths[0]);
    EXPECT_EQ(writes[0].PartialSummary->GetChildValueOrThrow<std::string>("pipeline_name"), "pipeline");
    EXPECT_EQ(
        writes[0].PartialSummary->GetChildValueOrThrow<std::string>("leader_controller_address"),
        "controller-host:9013");
    auto describeError = ConvertTo<TError>(writes[0].PartialSummary->GetChildOrThrow("describe_error"));
    EXPECT_THAT(describeError.GetMessage(), HasSubstr("controller unavailable"));
    EXPECT_TRUE(describeError.FindMatching(NYT::EErrorCode::Timeout));
    EXPECT_TRUE(describeError.FindMatching(NYT::EErrorCode::Canceled));
    EXPECT_EQ(writes[1].PipelineId, pipelineIds[1]);
    EXPECT_EQ(writes[1].LivePath, livePaths[1]);
    ASSERT_TRUE(writes[1].Summary);
    ASSERT_TRUE(writes[1].LastSuccessfulPollTime);
    EXPECT_TRUE(writes[1].HasSummaryColumn);
    EXPECT_TRUE(writes[1].HasPollTimeColumn);
    EXPECT_TRUE(writes[1].HasPollErrorColumn);
    EXPECT_FALSE(writes[1].PollError);
    EXPECT_GT(*writes[1].LastSuccessfulPollTime, 0);
    auto storedDescription = ConvertTo<IMapNodePtr>(*writes[1].Summary);
    EXPECT_EQ(storedDescription->GetChildValueOrThrow<std::string>("status"), "paused");
    EXPECT_EQ(storedDescription->GetChildOrThrow("messages")->AsList()->GetChildCount(), 1);
    EXPECT_EQ(
        storedDescription->GetChildValueOrThrow<std::string>("future_field"),
        "preserved");
    EXPECT_FALSE(writes[1].PartialSummary);
    EXPECT_EQ(writes[2].PipelineId, pipelineIds[0]);
    ASSERT_TRUE(writes[2].PartialSummary);
    auto truncatedError = ConvertTo<TError>(writes[2].PartialSummary->GetChildOrThrow("describe_error"));
    EXPECT_LT(truncatedError.GetMessage().size(), 40_KB);
    EXPECT_NE(truncatedError.GetMessage(), describeError.GetMessage());
    EXPECT_FALSE(writes[2].HasSummaryColumn);
    EXPECT_FALSE(writes[2].HasPollTimeColumn);
    EXPECT_EQ(writes[3].PipelineId, pipelineIds[1]);
    EXPECT_TRUE(writes[3].HasPollErrorColumn);
    EXPECT_FALSE(writes[3].PollError);
}

TEST(TFlowAgentTest, PollingReadsLatestDataAndProgressesAcrossPages)
{
    auto client = New<NiceMock<TMockClient>>();
    auto transaction = New<NiceMock<TMockTransaction>>();
    ConfigureTabletTransactions(client, transaction);

    auto config = New<TFlowAgentConfig>();
    config->ScanBatchSize = 1;
    config->PollConcurrency = 1;
    auto pipelineIds = MakeSortedPipelineIds(2);

    int selectCount = 0;
    ON_CALL(*client, SelectRows(_, _))
        .WillByDefault([&] (const std::string& query, const TSelectRowsOptions& options) {
            EXPECT_EQ(options.Timestamp, SyncLastCommittedTimestamp);
            if (selectCount == 0) {
                EXPECT_THAT(query, ::testing::Not(HasSubstr("last_pipeline_id")));
            } else {
                EXPECT_THAT(query, HasSubstr("pipeline_id > {last_pipeline_id}"));
                EXPECT_EQ(
                    ConvertTo<IMapNodePtr>(options.PlaceholderValues)
                        ->GetChildValueOrThrow<std::string>("last_pipeline_id"),
                    pipelineIds[selectCount - 1]);
            }
            if (selectCount == std::ssize(pipelineIds)) {
                ++selectCount;
                return MakeFuture(MakePipelineIdRows({}));
            }
            return MakeFuture(MakePipelineIdRows({pipelineIds[selectCount++]}));
        });
    ON_CALL(*client, GetNode(_, _))
        .WillByDefault([] (const NYPath::TYPath& path, const TGetNodeOptions&) {
            TObjectId objectId;
            YT_VERIFY(TObjectId::FromString(path.substr(1), &objectId));
            return MakeFuture(MakePipelineNode(objectId, Format("//tmp/%v", objectId)));
        });
    ON_CALL(*client, FlowExecute(_, _, _, _))
        .WillByDefault(Return(MakeFuture(MakePipelineDescription())));

    int writeCount = 0;
    ON_CALL(*transaction, WriteRows(_, _, _, _, _))
        .WillByDefault([&] (
            const NYPath::TYPath&,
            TNameTablePtr,
            TSharedRange<TUnversionedRow>,
            const TModifyRowsOptions&,
            ELockType) {
            ++writeCount;
        });

    auto poller = New<TFlowAgentPoller>(
        GetSyncInvoker(),
        GetSyncInvoker(),
        client,
        client,
        config);
    EXPECT_NO_THROW(poller->PollOnce(TGuid::Create()));

    EXPECT_EQ(selectCount, 3);
    EXPECT_EQ(writeCount, 2);
}

TEST(TFlowAgentTest, SnapshotFiltersBranchesAndDuplicatesAndSkipsCompletedExport)
{
    auto client = New<NiceMock<TMockClient>>();
    auto transaction = New<NiceMock<TMockTransaction>>();
    ConfigureTabletTransactions(client, transaction);
    auto snapshotId = TObjectId(TGuid::Create());
    auto pipelineIds = MakeSortedPipelineIds(6);
    ON_CALL(*client, GetNode(_, _))
        .WillByDefault(Return(MakeFuture(ConvertToYsonString(snapshotId))));
    EXPECT_CALL(*client, SelectRows(_, _))
        .WillOnce(Return(MakeFuture(MakePipelineIdRows({pipelineIds[0], pipelineIds[2], pipelineIds[4], pipelineIds[5]}))));
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("id", ESimpleLogicalValueType::String),
        TColumnSchema("path", ESimpleLogicalValueType::String),
        TColumnSchema("pipeline_format_version", ESimpleLogicalValueType::Any),
        TColumnSchema("pipeline_name", ESimpleLogicalValueType::Any),
        TColumnSchema("cypress_transaction_id", ESimpleLogicalValueType::String),
        TColumnSchema("orphaned", ESimpleLogicalValueType::Boolean),
    });
    auto reader = New<NiceMock<TMockTableReader>>(schema);
    auto rowBuffer = New<TRowBuffer>();
    std::vector<TUnversionedRow> rows;
    // A null |formatVersion| stands for a malformed marker.
    auto add = [&] (int idIndex, bool branched, bool orphaned, std::optional<i64> formatVersion = 1) {
        TUnversionedOwningRowBuilder builder;
        builder.AddValue(MakeUnversionedStringValue(pipelineIds[idIndex], 0));
        builder.AddValue(MakeUnversionedStringValue("//tmp/pipeline", 1));
        builder.AddValue(formatVersion ? MakeUnversionedInt64Value(*formatVersion, 2) : MakeUnversionedStringValue("1", 2));
        builder.AddValue(MakeUnversionedStringValue("Pipeline", 3));
        builder.AddValue(branched ? MakeUnversionedStringValue("1-2-3-4", 4) : MakeUnversionedNullValue(4));
        builder.AddValue(MakeUnversionedBooleanValue(orphaned, 5));
        rows.push_back(rowBuffer->CaptureRow(builder.FinishRow()));
    };
    add(0, true, false);
    add(0, false, false);
    add(0, false, false);
    add(1, true, false);
    add(2, false, true);
    add(3, false, false, std::nullopt);
    // Polling classifies an unsupported format, so discovery keeps it.
    add(4, false, false, 2);
    EXPECT_CALL(*client, CreateTableReader(_, _))
        .WillOnce([&] (const NYPath::TRichYPath& path, const TTableReaderOptions& options) {
            EXPECT_EQ(path.GetPath(), FromObjectId(snapshotId));
            EXPECT_TRUE(path.GetColumns());
            EXPECT_EQ(path.GetColumns()->size(), 6u);
            EXPECT_TRUE(options.EnableAnyUnpacking);
            return MakeFuture<ITableReaderPtr>(reader);
        });
    EXPECT_CALL(*reader, Read(_))
        .WillOnce(Return(CreateBatchFromUnversionedRows(MakeSharedRange(rows, rowBuffer))))
        .WillOnce(Return(nullptr));
    std::vector<std::string> writtenIds;
    EXPECT_CALL(*transaction, WriteRows(_, _, _, _, _))
        .WillOnce([&] (const NYPath::TYPath&, TNameTablePtr nameTable, TSharedRange<TUnversionedRow> writtenRows, const TModifyRowsOptions&, ELockType) {
            ExpectValidInventoryRows(nameTable, writtenRows);
            EXPECT_TRUE(nameTable->FindId("pipeline_name"));
            for (const auto& row : writtenRows) {
                writtenIds.push_back(FromUnversionedValue<std::string>(row[nameTable->GetIdOrThrow("pipeline_id")]));
            }
        });
    std::vector<std::string> deletedIds;
    EXPECT_CALL(*transaction, DeleteRows(_, _, _, _))
        .WillOnce([&] (const NYPath::TYPath&, TNameTablePtr nameTable, TSharedRange<TLegacyKey> keys, const TModifyRowsOptions&) {
            for (const auto& key : keys) {
                deletedIds.push_back(FromUnversionedValue<std::string>(key[nameTable->GetIdOrThrow("pipeline_id")]));
            }
        });
    auto reconciler = New<TFlowAgentSnapshotReconciler>(GetSyncInvoker(), client, client, New<TFlowAgentConfig>());
    reconciler->ReconcileOnce(TGuid::Create());
    reconciler->ReconcileOnce(TGuid::Create());
    EXPECT_EQ(writtenIds, (std::vector{pipelineIds[0], pipelineIds[4]}));
    // Stored rows absent from the export are deleted.
    EXPECT_EQ(deletedIds, (std::vector{pipelineIds[2], pipelineIds[5]}));
}

TEST(TFlowAgentTest, InventoryUsesStateClientAndPipelinesUseTargetClient)
{
    auto stateClient = New<NiceMock<TMockClient>>();
    auto targetClient = New<NiceMock<TMockClient>>();
    auto transaction = New<NiceMock<TMockTransaction>>();
    ConfigureTabletTransactions(stateClient, transaction);
    EXPECT_CALL(*targetClient, SelectRows(_, _)).Times(0);
    EXPECT_CALL(*targetClient, StartTransaction(_, _)).Times(0);
    EXPECT_CALL(*stateClient, GetNode(_, _)).Times(0);
    EXPECT_CALL(*stateClient, FlowExecute(_, _, _, _)).Times(0);

    auto pipelineIds = MakeSortedPipelineIds(1);
    ON_CALL(*stateClient, SelectRows(_, _))
        .WillByDefault([&] (const std::string& query, const TSelectRowsOptions& options) {
            EXPECT_EQ(options.Timestamp, SyncLastCommittedTimestamp);
            EXPECT_THAT(query, HasSubstr("pipeline_id from"));
            return MakeFuture(MakePipelineIdRows(pipelineIds));
        });
    ON_CALL(*targetClient, GetNode(_, _))
        .WillByDefault([] (const NYPath::TYPath& path, const TGetNodeOptions&) {
            return MakeFuture(MakePipelineNode(TObjectId::FromString(path.substr(1)), "//tmp/pipeline"));
        });
    ON_CALL(*targetClient, FlowExecute(_, _, _, _))
        .WillByDefault(Return(MakeFuture(MakePipelineDescription())));
    EXPECT_CALL(*transaction, WriteRows(_, _, _, _, _)).Times(1);

    auto config = New<TFlowAgentConfig>();
    auto poller = New<TFlowAgentPoller>(
        GetSyncInvoker(),
        GetSyncInvoker(),
        stateClient,
        targetClient,
        config);
    poller->PollOnce(TGuid::Create());
}

TEST(TFlowAgentTest, PollingClassifiesResultsAndTracksRobotReadDenial)
{
    auto client = New<NiceMock<TMockClient>>();
    auto transaction = New<NiceMock<TMockTransaction>>();
    ConfigureTabletTransactions(client, transaction);
    auto pipelineIds = MakeSortedPipelineIds(1);
    ON_CALL(*client, SelectRows(_, _))
        .WillByDefault(Return(MakeFuture(MakePipelineIdRows(pipelineIds))));

    std::optional<TError> getError;
    std::optional<TError> describeError;
    bool withoutFlowView = false;
    ON_CALL(*client, GetNode(_, _))
        .WillByDefault([&] (const NYPath::TYPath& path, const TGetNodeOptions&) {
            if (getError) {
                return MakeFuture<TYsonString>(*getError);
            }
            return MakeFuture(MakePipelineNode(TObjectId::FromString(path.substr(1)), "//tmp/pipeline"));
        });
    ON_CALL(*client, FlowExecute(_, _, _, _))
        .WillByDefault([&] (const auto&, const auto&, const auto&, const auto&) {
            if (describeError) {
                return MakeFuture<TFlowExecuteResult>(*describeError);
            }
            return MakeFuture(withoutFlowView ? MakeDescriptionWithoutFlowView() : MakePipelineDescription());
        });

    //! For each layer column: null if the write keeps it, otherwise whether it sets a non-null value.
    struct TWrite
    {
        std::optional<bool> AccessDenied;
        bool HasLivePath = false;
        std::optional<bool> Summary;
        std::optional<bool> PollTime;
        std::optional<bool> PartialSummary;
        std::optional<bool> PartialPollTime;
        std::optional<bool> PollError;
        std::optional<bool> PollErrorTime;
    };

    std::vector<TWrite> writes;
    ON_CALL(*transaction, WriteRows(_, _, _, _, _))
        .WillByDefault([&] (
            const NYPath::TYPath&,
            TNameTablePtr nameTable,
            TSharedRange<TUnversionedRow>
                rows,
            const TModifyRowsOptions&,
            ELockType) {
            ExpectValidInventoryRows(nameTable, rows);
            TWrite write;
            if (auto id = nameTable->FindId("access_denied")) {
                write.AccessDenied = FromUnversionedValue<bool>(rows[0][*id]);
            }
            write.HasLivePath = nameTable->FindId("live_path").has_value();
            auto layerColumn = [&] (TStringBuf name) -> std::optional<bool> {
                if (auto id = nameTable->FindId(name)) {
                    return rows[0][*id].Type != EValueType::Null;
                }
                return std::nullopt;
            };
            write.Summary = layerColumn("summary");
            write.PollTime = layerColumn("last_successful_poll_time");
            write.PartialSummary = layerColumn("partial_summary");
            write.PartialPollTime = layerColumn("partial_poll_time");
            write.PollError = layerColumn("poll_error");
            write.PollErrorTime = layerColumn("poll_error_time");
            writes.push_back(write);
        });

    auto config = New<TFlowAgentConfig>();
    config->PollConcurrency = 1;
    auto poller = New<TFlowAgentPoller>(GetSyncInvoker(), GetSyncInvoker(), client, client, config);
    auto pollAndGetWrite = [&] {
        writes.clear();
        poller->PollOnce(TGuid::Create());
        EXPECT_EQ(writes.size(), 1u);
        return writes.empty() ? TWrite{} : writes[0];
    };
    // A full result clears the partial and error layers.
    auto expectFull = [] (const TWrite& write) {
        EXPECT_EQ(write.Summary, true);
        EXPECT_EQ(write.PollTime, true);
        EXPECT_EQ(write.PartialSummary, false);
        EXPECT_EQ(write.PartialPollTime, false);
        EXPECT_EQ(write.PollError, false);
        EXPECT_EQ(write.PollErrorTime, false);
    };
    // A partial result keeps the full layer and clears the error layer.
    auto expectPartial = [] (const TWrite& write) {
        EXPECT_FALSE(write.Summary);
        EXPECT_FALSE(write.PollTime);
        EXPECT_EQ(write.PartialSummary, true);
        EXPECT_EQ(write.PartialPollTime, true);
        EXPECT_EQ(write.PollError, false);
        EXPECT_EQ(write.PollErrorTime, false);
    };
    // An error keeps the full and partial layers.
    auto expectError = [] (const TWrite& write) {
        EXPECT_FALSE(write.Summary);
        EXPECT_FALSE(write.PollTime);
        EXPECT_FALSE(write.PartialSummary);
        EXPECT_FALSE(write.PartialPollTime);
        EXPECT_EQ(write.PollError, true);
        EXPECT_EQ(write.PollErrorTime, true);
    };

    // The robot cannot read the pipeline object: keep the row and its summary.
    getError = MakeReadDenial();
    auto write = pollAndGetWrite();
    EXPECT_EQ(write.AccessDenied, true);
    EXPECT_FALSE(write.HasLivePath);
    expectError(write);

    // The object is readable, but describe-pipeline is denied.
    getError.reset();
    describeError = MakeReadDenial();
    write = pollAndGetWrite();
    EXPECT_EQ(write.AccessDenied, true);
    EXPECT_TRUE(write.HasLivePath);
    expectError(write);

    describeError.reset();
    write = pollAndGetWrite();
    EXPECT_EQ(write.AccessDenied, false);
    expectFull(write);

    describeError = TError("Cannot discover pipeline controller");
    write = pollAndGetWrite();
    EXPECT_EQ(write.AccessDenied, false);
    expectPartial(write);

    describeError.reset();
    withoutFlowView = true;
    write = pollAndGetWrite();
    EXPECT_EQ(write.AccessDenied, false);
    expectPartial(write);

    // Authorization failures other than a read denial do not change access_denied.
    withoutFlowView = false;
    getError = MakeProxyRoleDenial();
    write = pollAndGetWrite();
    EXPECT_FALSE(write.AccessDenied);
    expectError(write);
}

TEST(TFlowAgentTest, SnapshotWithoutPipelineNameKeepsStoredNames)
{
    auto stateClient = New<NiceMock<TMockClient>>();
    auto targetClient = New<NiceMock<TMockClient>>();
    auto transaction = New<NiceMock<TMockTransaction>>();
    ConfigureTabletTransactions(stateClient, transaction);
    EXPECT_CALL(*targetClient, StartTransaction(_, _)).Times(0);
    EXPECT_CALL(*stateClient, GetNode(_, _)).Times(0);
    EXPECT_CALL(*stateClient, CreateTableReader(_, _)).Times(0);
    auto snapshotId = TObjectId(TGuid::Create());
    auto pipelineIds = MakeSortedPipelineIds(1);
    ON_CALL(*targetClient, GetNode(_, _))
        .WillByDefault(Return(MakeFuture(ConvertToYsonString(snapshotId))));
    ON_CALL(*stateClient, SelectRows(_, _))
        .WillByDefault(Return(MakeFuture(MakePipelineIdRows(pipelineIds))));
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("id", ESimpleLogicalValueType::String),
        TColumnSchema("path", ESimpleLogicalValueType::String),
        TColumnSchema("pipeline_format_version", ESimpleLogicalValueType::Any),
        TColumnSchema("cypress_transaction_id", ESimpleLogicalValueType::String),
        TColumnSchema("orphaned", ESimpleLogicalValueType::Boolean),
    });
    auto reader = New<NiceMock<TMockTableReader>>(schema);
    auto rowBuffer = New<TRowBuffer>();
    TUnversionedOwningRowBuilder builder;
    builder.AddValue(MakeUnversionedStringValue(pipelineIds[0], 0));
    builder.AddValue(MakeUnversionedStringValue("//tmp/pipeline", 1));
    builder.AddValue(MakeUnversionedInt64Value(CurrentPipelineFormatVersion, 2));
    builder.AddValue(MakeUnversionedNullValue(3));
    builder.AddValue(MakeUnversionedBooleanValue(false, 4));
    std::vector<TUnversionedRow> rows{rowBuffer->CaptureRow(builder.FinishRow())};
    ON_CALL(*targetClient, CreateTableReader(_, _))
        .WillByDefault(Return(MakeFuture<ITableReaderPtr>(reader)));
    EXPECT_CALL(*reader, Read(_))
        .WillOnce(Return(CreateBatchFromUnversionedRows(MakeSharedRange(rows, rowBuffer))))
        .WillOnce(Return(nullptr));
    int writeCount = 0;
    EXPECT_CALL(*transaction, WriteRows(_, _, _, _, _))
        .WillOnce([&] (const NYPath::TYPath&, TNameTablePtr nameTable, TSharedRange<TUnversionedRow> writtenRows, const TModifyRowsOptions&, ELockType) {
            ExpectValidInventoryRows(nameTable, writtenRows);
            EXPECT_TRUE(nameTable->FindId("live_path"));
            EXPECT_FALSE(nameTable->FindId("pipeline_name"));
            EXPECT_FALSE(nameTable->FindId("access_denied"));
            ++writeCount;
        });
    auto reconciler = New<TFlowAgentSnapshotReconciler>(GetSyncInvoker(), stateClient, targetClient, New<TFlowAgentConfig>());
    reconciler->ReconcileOnce(TGuid::Create());
    EXPECT_EQ(writeCount, 1);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NAgent
