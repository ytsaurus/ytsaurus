#include <yt/yql/providers/ytflow/provider/yql_ytflow_provider.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <library/cpp/yson/node/node_io.h>

#include <library/cpp/yson/writer.h>

#include <util/stream/str.h>

namespace NYql {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TYtflowTasksInfoTest, NoTasksBeforePublication)
{
    auto sink = CreateYtflowDataSink(MakeIntrusive<TYtflowState>());

    TStringStream out;
    NYson::TYsonWriter writer(&out);
    writer.OnBeginList();
    EXPECT_FALSE(sink->GetTasksInfo(writer));
    writer.OnEndList();

    EXPECT_TRUE(NYT::NodeFromYsonString(out.Str()).AsList().empty());
}

TEST(TYtflowTasksInfoTest, WritesPipelineCoordinatesWithAndWithoutUrl)
{
    auto state = MakeIntrusive<TYtflowState>();
    auto sink = CreateYtflowDataSink(state);
    state->PipelineTasks.push_back({
        .Cluster = "pythia",
        .PipelinePath = "//home/music/pipelines/features",
        .Url = "/pythia/flows/graph?path=%2F%2Fhome%2Fmusic%2Fpipelines%2Ffeatures",
    });
    state->PipelineTasks.push_back({
        .Cluster = "localhost:8000",
        .PipelinePath = "//home/other",
    });

    TStringStream out;
    NYson::TYsonWriter writer(&out);
    writer.OnBeginList();
    EXPECT_TRUE(sink->GetTasksInfo(writer));
    writer.OnEndList();

    const auto tasks = NYT::NodeFromYsonString(out.Str());
    ASSERT_EQ(2u, tasks.AsList().size());

    const auto& task = tasks.AsList().front();
    EXPECT_EQ("ytflow", task["Category"].AsString());
    EXPECT_EQ("pythia", task["Cluster"].AsString());
    EXPECT_EQ("//home/music/pipelines/features", task["TaskId"].AsString());
    EXPECT_EQ("/pythia/flows/graph?path=%2F%2Fhome%2Fmusic%2Fpipelines%2Ffeatures", task["Url"].AsString());
    EXPECT_EQ("pythia", task["Flow"]["Cluster"].AsString());
    EXPECT_EQ("//home/music/pipelines/features", task["Flow"]["PipelinePath"].AsString());

    const auto& taskWithoutUrl = tasks.AsList().back();
    EXPECT_EQ("ytflow", taskWithoutUrl["Category"].AsString());
    EXPECT_EQ("localhost:8000", taskWithoutUrl["Cluster"].AsString());
    EXPECT_EQ("//home/other", taskWithoutUrl["TaskId"].AsString());
    EXPECT_FALSE(taskWithoutUrl.HasKey("Url"));
    EXPECT_EQ("localhost:8000", taskWithoutUrl["Flow"]["Cluster"].AsString());
    EXPECT_EQ("//home/other", taskWithoutUrl["Flow"]["PipelinePath"].AsString());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYql
