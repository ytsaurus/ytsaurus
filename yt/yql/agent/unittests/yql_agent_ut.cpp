#include <yt/yql/agent/config.h>
#include <yt/yql/agent/interop.h>
#include <yt/yql/agent/yql_agent.h>

#include <yt/yql/plugin/qtworker/helpers.h>

#include <yt/yt/ytlib/hive/public.h>

#include <yt/yt/client/formats/config.h>

#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/library/formats/format.h>

#include <yt/yt/library/named_value/named_value.h>

#include <yt/yt/core/misc/fs.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <yql/tools/yqlworker/interface/proto/task.pb.h>

#include <optional>

namespace NYT::NYqlAgent {

using namespace NFormats;
using namespace NHiveClient;
using namespace NNamedValue;
using namespace NTableClient;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

TYqlAgentConfigPtr LoadYqlAgentConfig(
    bool processPluginEnabled,
    bool useQtWorkerYqlPlugin = false,
    const std::optional<TString>& fileStoragePath = std::nullopt)
{
    auto configNode = BuildYsonNodeFluently()
        .BeginMap()
            .Item("process_plugin_config")
                .BeginMap()
                    .Item("enabled").Value(processPluginEnabled)
                    .Item("slots_root_path").Value("relative_plugin_slots")
                .EndMap()
            .DoIf(useQtWorkerYqlPlugin, [] (auto fluent) {
                fluent
                    .Item("use_qtworker_yql_plugin").Value(true)
                    .Item("qtworker_gateways_config_path").Value("qtworker_gateways.conf");
            })
            .DoIf(fileStoragePath.has_value(), [&] (auto fluent) {
                fluent
                    .Item("file_storage")
                        .BeginMap()
                            .Item("path").Value(*fileStoragePath)
                        .EndMap();
            })
        .EndMap();

    auto config = New<TYqlAgentConfig>();
    config->Load(configNode);
    return config;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(TYqlProgressTest, TaskInfoOnly)
{
    const TString tasks = R"({Write=[{Tasks=[{Category=ytflow;Url="/pythia/flows/graph?path=%2F%2Fhome%2Fexample"}]}]})";
    auto progress = BuildYqlProgress({.TaskInfo = tasks});

    EXPECT_EQ(progress.task_info(), tasks);
    EXPECT_FALSE(progress.has_result());
    EXPECT_FALSE(progress.has_main_revision());
    EXPECT_EQ(BuildYqlProgress({}).ByteSizeLong(), 0u);
}

TEST(TYqlProgressTest, TaskInfoWithRevisions)
{
    const TString tasks = R"({Write=[{Tasks=[{Category=ytflow;Flow={Cluster=pythia;PipelinePath="//home/example"}}]}]})";
    auto progress = BuildYqlProgress({
        .YsonResult = "[]",
        .Plan = "{}",
        .ProgressTruncated = false,
        .TaskInfo = tasks,
        .MainRevision = 42,
        .ProgressRevision = 7,
    });

    EXPECT_EQ(progress.task_info(), tasks);
    EXPECT_EQ(progress.plan(), "{}");
    EXPECT_TRUE(progress.has_progress_truncated());
    EXPECT_FALSE(progress.progress_truncated());
    EXPECT_EQ(progress.main_revision(), 42u);
    EXPECT_EQ(progress.progress_revision(), 7u);
    EXPECT_FALSE(progress.has_result());

    auto unchanged = BuildYqlProgress({.MainRevision = 42});
    EXPECT_EQ(unchanged.main_revision(), progress.main_revision());
    EXPECT_FALSE(unchanged.has_task_info());
    EXPECT_FALSE(unchanged.has_plan());
}

TEST(TYqlAgentConfigTest, RequiresAbsoluteFileStoragePathForProcessPlugin)
{
    auto fileStoragePath = TString(NFS::GetRealPath("explicit_file_storage"));
    auto config = LoadYqlAgentConfig(
        /*processPluginEnabled*/ true,
        /*useQtWorkerYqlPlugin*/ false,
        fileStoragePath);

    EXPECT_EQ(config->ProcessPluginConfig->SlotsRootPath, "relative_plugin_slots");
    EXPECT_EQ(
        config->FileStorageConfig->AsMap()->GetChildOrThrow("path")->GetValue<TString>(),
        fileStoragePath);

    EXPECT_THROW_WITH_SUBSTRING(
        LoadYqlAgentConfig(/*processPluginEnabled*/ true),
        "\"file_storage.path\" must be an absolute path");
    EXPECT_THROW_WITH_SUBSTRING(
        LoadYqlAgentConfig(
            /*processPluginEnabled*/ true,
            /*useQtWorkerYqlPlugin*/ false,
            TString()),
        "\"file_storage.path\" must be an absolute path");
    EXPECT_THROW_WITH_SUBSTRING(
        LoadYqlAgentConfig(
            /*processPluginEnabled*/ true,
            /*useQtWorkerYqlPlugin*/ false,
            "relative_file_storage"),
        "\"file_storage.path\" must be an absolute path");

    auto disabledConfig = LoadYqlAgentConfig(/*processPluginEnabled*/ false);
    EXPECT_FALSE(disabledConfig->FileStorageConfig->AsMap()->FindChild("path"));

    auto qtWorkerConfig = LoadYqlAgentConfig(
        /*processPluginEnabled*/ true,
        /*useQtWorkerYqlPlugin*/ true);
    EXPECT_FALSE(qtWorkerConfig->FileStorageConfig->AsMap()->FindChild("path"));
}

////////////////////////////////////////////////////////////////////////////////

namespace {

std::vector<TWireYqlRowset> BuildTestRowsets(const TString& yson)
{
    return BuildRowsets(
        /*tokenManager*/ nullptr,
        /*clusters*/ {},
        /*user*/ {},
        /*tokenExecutionId*/ {},
        yson,
        /*rowCountLimit*/ 10,
        /*buildRawResult*/ true);
}

class TQtWorkerResultTest
    : public ::testing::Test
{
protected:
    void Update(const NYql::NProto::TTaskResult& delta)
    {
        NYqlPlugin::UpdateTaskResultData(Accumulated_, delta, &Revisions_);
    }

    NYqlPlugin::TQueryResult GetResult(std::optional<ui32> mainRevision = std::nullopt) const
    {
        return NYqlPlugin::TaskResultToYqlResult(
            Accumulated_,
            Revisions_,
            /*latestProgressPartRevisions*/ {},
            /*progressTruncatedRevision*/ std::nullopt,
            mainRevision);
    }

private:
    NYql::NProto::TTaskResult Accumulated_;
    THashMap<NYqlClient::EProgressPart, ui32> Revisions_;
};

TEST(TQtWorkerResultDataTest, RowsetDoesNotSetTaskInfoRevision)
{
    NYql::NProto::TTaskResult delta;
    delta.SetRevision(1);
    delta.AddResults("{Write=[{Type=[ListType;[StructType;[[Tasks;[DataType;String]]]]];Data=[[hello]]}]}");

    NYql::NProto::TTaskResult accumulated;
    THashMap<NYqlClient::EProgressPart, ui32> revisions;
    NYqlPlugin::UpdateTaskResultData(accumulated, delta, &revisions);

    EXPECT_EQ(accumulated.GetRevision(), 1u);
    EXPECT_FALSE(revisions.contains(NYqlClient::EProgressPart::YqlTaskInfo));
}

TEST_F(TQtWorkerResultTest, ReportsMalformedYsonWhenReadingResult)
{
    NYql::NProto::TTaskResult delta;
    delta.SetStatus(NYql::NProto::ETaskStatus::COMPLETED);
    delta.SetRevision(1);
    delta.AddResults("{Write=[{Tasks=");

    ASSERT_NO_THROW(Update(delta));
    EXPECT_THROW(GetResult(), TErrorException);
}

TEST_F(TQtWorkerResultTest, SeparatesTasksFromRowsets)
{
    NYql::NProto::TTaskResult delta;
    delta.SetStatus(NYql::NProto::ETaskStatus::COMPLETED);
    delta.SetRevision(1);
    delta.AddResults(R"({Write=[{Type=[ListType;[StructType;[[Tasks;[DataType;String]]]]];Data=[[hello]]}]})");
    const TString tasks = R"({Write=[{Tasks=[{Name=example;Url="https://example.org/"}]}]})";
    delta.AddResults(tasks);
    Update(delta);

    auto result = GetResult();
    EXPECT_EQ(result.TaskInfo, tasks);
    ASSERT_TRUE(result.YsonResult);
    auto rowsets = BuildTestRowsets(*result.YsonResult);
    ASSERT_EQ(1u, rowsets.size());
    EXPECT_TRUE(rowsets.front().Error.IsOK());
    EXPECT_TRUE(rowsets.front().WireRowset);
}

TEST_F(TQtWorkerResultTest, MergesTasksWithinOneRevision)
{
    NYql::NProto::TTaskResult delta;
    delta.SetStatus(NYql::NProto::ETaskStatus::RUNNING);
    delta.SetRevision(1);
    delta.AddResults("{Write=[{Tasks=[{TaskId=a};{TaskId=b}]}]}");
    delta.AddResults("{Write=[{Type=[ListType;[StructType;[[x;[DataType;String]]]]];Data=[[hello]]}]}");
    delta.AddResults("{Write=[{Tasks=[]}]}");
    delta.AddResults(ConvertToYsonString(
        ConvertToNode(TYsonStringBuf("{Write=[{Tasks=[{TaskId=a};{TaskId=c;Extra={key=value}}]}]}")),
        EYsonFormat::Binary).ToString());
    Update(delta);

    auto result = GetResult(/*mainRevision*/ 0);
    ASSERT_TRUE(result.TaskInfo);
    EXPECT_TRUE(AreNodesEqual(
        ConvertToNode(TYsonStringBuf(*result.TaskInfo)),
        ConvertToNode(TYsonStringBuf("{Write=[{Tasks=[{TaskId=a};{TaskId=b};{TaskId=a};{TaskId=c;Extra={key=value}}]}]}"))));
    ASSERT_TRUE(result.YsonResult);
    auto rowsets = BuildTestRowsets(*result.YsonResult);
    ASSERT_EQ(1u, rowsets.size());
    EXPECT_TRUE(rowsets.front().Error.IsOK());
    EXPECT_FALSE(GetResult(/*mainRevision*/ 1).TaskInfo);

    delta.Clear();
    delta.SetStatus(NYql::NProto::ETaskStatus::COMPLETED);
    delta.SetRevision(2);
    const TString replacement = "{Write=[{Tasks=[{TaskId=d}]}]}";
    delta.AddResults(replacement);
    Update(delta);
    EXPECT_EQ(GetResult(/*mainRevision*/ 1).TaskInfo, replacement);
    EXPECT_EQ(GetResult().TaskInfo, replacement);
}

TEST_F(TQtWorkerResultTest, TasksOnlyInProgressAndFinalResult)
{
    const auto tasks = ConvertToYsonString(
        ConvertToNode(TYsonStringBuf("{Write=[{Tasks=[{Name=example}]}]}")),
        EYsonFormat::Binary).ToString();
    NYql::NProto::TTaskResult delta;
    delta.SetStatus(NYql::NProto::ETaskStatus::RUNNING);
    delta.SetRevision(2);
    delta.AddResults(tasks);
    Update(delta);

    auto progress = GetResult(/*mainRevision*/ 1);
    EXPECT_EQ(progress.TaskInfo, tasks);
    EXPECT_FALSE(progress.YsonResult);
    EXPECT_EQ(progress.MainRevision, 2u);

    delta.Clear();
    delta.SetRevision(3);
    delta.SetStatus(NYql::NProto::ETaskStatus::COMPLETED);
    Update(delta);
    auto unchanged = GetResult(/*mainRevision*/ 2);
    EXPECT_FALSE(unchanged.TaskInfo);
    EXPECT_FALSE(unchanged.YsonResult);

    auto result = GetResult();
    EXPECT_EQ(result.TaskInfo, tasks);
    EXPECT_FALSE(result.YsonResult);
}

} // namespace

TEST(TYqlAgentBuildRowsetTest, AcceptsEmptyResults)
{
    EXPECT_TRUE(BuildTestRowsets("[]").empty());

    auto rowsets = BuildTestRowsets("[{Write=[{Type=[ListType;[StructType;[[x;[DataType;String]]]]];Data=[]}]}]");
    ASSERT_EQ(1u, rowsets.size());
    EXPECT_TRUE(rowsets.front().Error.IsOK());
    EXPECT_TRUE(rowsets.front().WireRowset);
}

TEST(TYqlAgentBuildRowsetTest, RejectsIncompleteWrite)
{
    for (const auto* input : {
        "{Write=[{Data=[]}]}",
        "{Write=[{Type=[ListType;[StructType;[[x;[DataType;String]]]]]}]}",
    }) {
        auto rowsets = BuildTestRowsets(TString("[") + input +
            ";{Write=[{Type=[ListType;[StructType;[[x;[DataType;String]]]]];Data=[[hello]]}]}]");
        ASSERT_EQ(2u, rowsets.size());
        EXPECT_THAT(
            rowsets[0].Error.GetMessage(),
            ::testing::HasSubstr("Cannot convert YQL result 0 to a YT rowset without Type and Data or a table reference"));
        EXPECT_TRUE(rowsets[1].Error.IsOK());
        EXPECT_TRUE(rowsets[1].WireRowset);
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TYqlAgentBuildRowsetTest, ReorderAndSaveRows)
{
    auto rowBuffer = New<TRowBuffer>();

    std::vector<TString> columns = {"integer", "string"};
    auto sourceTableSchema = New<TTableSchema>(std::vector{
        TColumnSchema(columns[0], EValueType::Int64),
        TColumnSchema(columns[1], EValueType::String)});
    auto sourceNameTable = TNameTable::FromSchema(*sourceTableSchema);

    auto targetTableSchema = New<TTableSchema>(std::vector{
        TColumnSchema(columns[1], EValueType::String),
        TColumnSchema(columns[0], EValueType::Int64)});
    auto targetNameTable = TNameTable::FromSchema(*targetTableSchema);

    auto row = MakeRow(sourceNameTable, {{columns[0], 42}, {columns[1], "test1"}});
    auto expectedRow = MakeRow(targetNameTable, {{columns[1], "test1"}, {columns[0], 42}});

    std::vector<TUnversionedRow> resultRows;
    ReorderAndSaveRows(rowBuffer, sourceNameTable, targetNameTable, {row}, resultRows);

    EXPECT_EQ(resultRows, std::vector<TUnversionedRow>{expectedRow});
}

////////////////////////////////////////////////////////////////////////////////

TEST(TQuerySettingsLoggingTest, RemovesTokensAndPreservesSettings)
{
    auto settings = BuildYsonStringFluently()
        .BeginMap()
            .Item("cluster").Value("hahn")
            .Item("tokens").BeginMap()
                .Item("yql_service_token").Value("service-secret")
            .EndMap()
            .Item("declared_parameters").Value("parameters")
        .EndMap();

    auto sanitized = SanitizeQuerySettingsForLogging(settings);
    ASSERT_TRUE(sanitized);

    auto node = ConvertTo<IMapNodePtr>(*sanitized);
    EXPECT_FALSE(node->FindChild("tokens"));
    EXPECT_EQ(node->GetChildValueOrThrow<std::string>("cluster"), "hahn");
    EXPECT_EQ(node->GetChildValueOrThrow<std::string>("declared_parameters"), "parameters");

    EXPECT_TRUE(ConvertTo<IMapNodePtr>(settings)->FindChild("tokens"));
}

TEST(TQuerySettingsLoggingTest, SanitizesEmbeddedTaskData)
{
    NYql::NProto::TTaskData taskData;
    taskData.SetId("test-query-id");
    taskData.SetAuthData("auth-secret");
    taskData.MutableUserAuthData()->SetOauthToken("oauth-secret");
    taskData.MutableUserAuthData()->SetBlackboxSessionIdCookie("cookie-secret");
    taskData.MutableUserAuthData()->SetQueryIdentityToken("identity-secret");
    taskData.SetGatewaysConfig("gateway-secret");
    taskData.SetGatewaysConfigPatch("patch-secret");
    taskData.SetParameters("parameters");
    taskData.SetAttributes("attributes");

    auto settings = BuildYsonStringFluently()
        .BeginMap()
            .Item("tokens").BeginMap()
                .Item("yql_service_token").Value("service-secret")
            .EndMap()
            .Item("yql_task_data").Value(taskData.SerializeAsString())
        .EndMap();

    auto sanitized = SanitizeQuerySettingsForLogging(settings);
    ASSERT_TRUE(sanitized);

    auto node = ConvertTo<IMapNodePtr>(*sanitized);
    EXPECT_FALSE(node->FindChild("tokens"));

    auto data = node->GetChildOrThrow("yql_task_data")->AsMap();
    EXPECT_EQ(data->GetChildValueOrThrow<std::string>("Id"), "test-query-id");
    EXPECT_EQ(data->GetChildValueOrThrow<std::string>("Parameters"), "parameters");
    EXPECT_EQ(data->GetChildValueOrThrow<std::string>("Attributes"), "attributes");
    EXPECT_FALSE(data->FindChild("AuthData"));
    EXPECT_FALSE(data->FindChild("UserAuthData"));
    EXPECT_FALSE(data->FindChild("GatewaysConfig"));
    EXPECT_FALSE(data->FindChild("GatewaysConfigPatch"));
    EXPECT_EQ(ConvertToYsonString(node, EYsonFormat::Text).ToString().find("secret"), std::string::npos);

    auto original = ConvertTo<IMapNodePtr>(settings);
    EXPECT_TRUE(original->FindChild("tokens"));
    EXPECT_EQ(original->GetChildValueOrThrow<TString>("yql_task_data"), taskData.SerializeAsString());
}

TEST(TQuerySettingsLoggingTest, RejectsMalformedInputWithoutExposingIt)
{
    for (auto input : {
        "{invalid-secret",
        "[]",
        "{yql_task_data=123;}",
        "{yql_task_data=invalid-secret;}",
    }) {
        EXPECT_FALSE(SanitizeQuerySettingsForLogging(TYsonString(TStringBuf(input))));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYqlAgent
