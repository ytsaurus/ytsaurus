#include "yql_ytflow_physical_finalizing_setup.h"

#include <yt/yql/providers/ytflow/provider/yql_ytflow_constants.h>

#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <library/cpp/testing/gtest/gtest.h>


namespace NYql::NYtflow::NTest {

namespace {

using namespace NNodes;

class TLogicalOptimizeSetup : public TPhysicalFinalizingSetup {
public:
    void Optimize(TExprNode::TPtr& root)
    {
        auto transformer = CreateYtflowLogicalOptProposalTransformer(State_);
        const auto status = SyncTransform(*transformer, root, Ctx_);
        ASSERT_TRUE(status == IGraphTransformer::TStatus::Ok)
            << Ctx_.IssueManager.GetIssues().ToString();
    }

    TExprNode::TPtr MakeTransformMap(
        TExprNode::TPtr source,
        TExprNode::TPtr world,
        ui32 outputCount = 1)
    {
        auto map = MakeMap(std::move(source), std::move(world), outputCount);
        auto children = map->ChildrenList();
        auto settings = MakeSettings(SHUFFLE_BY_MESSAGE_ID_SETTING);

        children[TYtflowMapBase::idx_Settings] = AddSetting(
            settings.Ref(),
            Position_,
            TString(ALLOW_SOURCE_MAP_FUSE_SETTING),
            nullptr,
            Ctx_);

        children.push_back(Ctx_.NewList(Position_, {}));

        return Ctx_.NewCallable(
            Position_,
            TYtflowTransformMap::CallableName(),
            std::move(children));
    }

    TExprNode::TPtr MakeLeft(const TExprNode::TPtr& operation)
    {
        return Build<TCoLeft>(Ctx_, Position_)
            .Input(operation)
            .Done().Ptr();
    }

    void AddRoot(TExprNode::TPtr& root, TExprNode::TPtr node)
    {
        auto children = root->ChildrenList();
        children.push_back(std::move(node));
        root = Ctx_.NewCallable(Position_, "TestRoot", std::move(children));
    }

protected:
    void SetChild(TExprNode::TPtr& node, ui32 index, TExprNode::TPtr child)
    {
        node = Ctx_.ChangeChild(*node, index, std::move(child));
    }

    void SetStreamStructType(const TExprNode::TPtr& lambda)
    {
        const auto* rowType = Ctx_.MakeType<TStructExprType>(TVector<const TItemExprType*>{
            Ctx_.MakeType<TItemExprType>(
                "value",
                Ctx_.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64)),
        });

        lambda->SetTypeAnn(Ctx_.MakeType<TStreamExprType>(rowType));
    }
};

struct TTransformMapOverSourceMapGraph {
    TExprNode::TPtr SourceMap;
    TExprNode::TPtr SourceOutput;
    TExprNode::TPtr TransformMap;
    TExprNode::TPtr Root;
};

class TTransformMapOverSourceMapSetup : public TLogicalOptimizeSetup {
public:
    TTransformMapOverSourceMapGraph MakeTransformMapOverSourceMapGraph()
    {
        TTransformMapOverSourceMapGraph graph;
        graph.SourceMap = MakeSourceMap(
            MakeReadWrap(),
            NewWorld(),
            MakeSettings());

        SetStreamStructType(graph.SourceMap->ChildPtr(TYtflowMapBase::idx_Lambda));

        graph.SourceOutput = MakeOutput(graph.SourceMap);
        graph.TransformMap = MakeTransformMap(
            graph.SourceOutput,
            NewWorld());

        graph.Root = MakeRoot({MakeOutput(graph.TransformMap)});

        return graph;
    }

    void OptimizeAndExpectNotFused(TTransformMapOverSourceMapGraph& graph)
    {
        Optimize(graph.Root);

        EXPECT_TRUE(TYtflowOutput(graph.Root->Child(0))
            .Operation().Maybe<TYtflowTransformMap>());
    }

    TYtflowTransformSourceMap OptimizeAndGetFusedMap(TTransformMapOverSourceMapGraph& graph)
    {
        Optimize(graph.Root);

        return TYtflowOutput(graph.Root->Child(0))
            .Operation().Cast<TYtflowTransformSourceMap>();
    }

    void SetSourceMapLambda(TTransformMapOverSourceMapGraph& graph, TCoLambda lambda)
    {
        SetChild(graph.SourceMap, TYtflowMapBase::idx_Lambda, lambda.Ptr());
        SetStreamStructType(graph.SourceMap->ChildPtr(TYtflowMapBase::idx_Lambda));
        ReconnectSourceMap(graph);
    }

    void SetTransformMapLambda(TTransformMapOverSourceMapGraph& graph, TCoLambda lambda)
    {
        SetChild(graph.TransformMap, TYtflowMapBase::idx_Lambda, lambda.Ptr());
        ReconnectTransformMap(graph);
    }

    void SetTransformMapSettings(
        TTransformMapOverSourceMapGraph& graph,
        TCoNameValueTupleList settings)
    {
        SetChild(graph.TransformMap, TYtflowMapBase::idx_Settings, settings.Ptr());
        ReconnectTransformMap(graph);
    }

    void AddSourceMapSetting(TTransformMapOverSourceMapGraph& graph, TStringBuf setting)
    {
        auto settings = AddSetting(
            *graph.SourceMap->Child(TYtflowMapBase::idx_Settings),
            Position_,
            TString(setting),
            Ctx_.NewAtom(Position_, ""),
            Ctx_);

        SetChild(graph.SourceMap, TYtflowMapBase::idx_Settings, std::move(settings));
        ReconnectSourceMap(graph);
    }

    void AddTransformMapSetting(
        TTransformMapOverSourceMapGraph& graph,
        TStringBuf setting)
    {
        auto settings = AddSetting(
            *graph.TransformMap->Child(TYtflowMapBase::idx_Settings),
            Position_,
            TString(setting),
            nullptr,
            Ctx_);

        SetTransformMapSettings(graph, TCoNameValueTupleList(std::move(settings)));
    }

    void SetGroupByColumns(
        TTransformMapOverSourceMapGraph& graph,
        std::initializer_list<TStringBuf> columns)
    {
        SetChild(
            graph.TransformMap,
            TYtflowTransformMap::idx_GroupByColumns,
            MakeAtomList(Position_, TVector<TStringBuf>(columns), Ctx_));

        ReconnectTransformMap(graph);
    }

    void UseMultipleTransformSources(TTransformMapOverSourceMapGraph& graph)
    {
        SetChild(
            graph.TransformMap,
            TYtflowMapBase::idx_Sources,
            Ctx_.NewList(Position_, {graph.SourceOutput, graph.SourceOutput}));

        ReconnectTransformMap(graph);
    }

    void AddSourceMapConsumer(TTransformMapOverSourceMapGraph& graph)
    {
        auto consumer = MakeTransformMap(
            graph.SourceOutput,
            NewWorld());

        AddRoot(graph.Root, MakeOutput(std::move(consumer)));
    }

    void UseSourceMapOutput(TTransformMapOverSourceMapGraph& graph, ui32 index)
    {
        graph.SourceOutput = MakeOutput(graph.SourceMap, index);

        SetChild(
            graph.TransformMap,
            TYtflowMapBase::idx_Sources,
            Ctx_.NewList(Position_, {graph.SourceOutput}));

        ReconnectTransformMap(graph);
    }

    void UseDistinctWorlds(
        TTransformMapOverSourceMapGraph& graph,
        TExprNode::TPtr sourceWorld,
        TExprNode::TPtr transformWorld)
    {
        SetChild(graph.SourceMap, TYtflowMapBase::idx_World, std::move(sourceWorld));

        graph.SourceOutput = MakeOutput(graph.SourceMap);

        SetChild(
            graph.TransformMap,
            TYtflowMapBase::idx_World,
            std::move(transformWorld));

        SetChild(
            graph.TransformMap,
            TYtflowMapBase::idx_Sources,
            Ctx_.NewList(Position_, {graph.SourceOutput}));

        graph.Root = MakeRoot({MakeOutput(graph.TransformMap)});
    }

    void AddSourceMapOutputUsage(TTransformMapOverSourceMapGraph& graph)
    {
        AddRoot(graph.Root, MakeOutput(MakeMap(graph.SourceOutput, NewWorld())));
    }

    void AddSourceMapWorldUsage(TTransformMapOverSourceMapGraph& graph)
    {
        AddRoot(graph.Root, MakeLeft(graph.SourceMap));
    }

    void UseVariantSourceMapOutput(TTransformMapOverSourceMapGraph& graph)
    {
        const auto* rowType = Ctx_.MakeType<TStructExprType>(
            TVector<const TItemExprType*>{});

        const auto* variantType = Ctx_.MakeType<TVariantExprType>(
            Ctx_.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{rowType}));

        graph.SourceMap->ChildPtr(TYtflowMapBase::idx_Lambda)->SetTypeAnn(
            Ctx_.MakeType<TStreamExprType>(variantType));
    }

    TCoLambda MakeSkipLambda()
    {
        return Build<TCoLambda>(Ctx_, Position_)
            .Args({"stream"})
            .Body<TCoSkip>()
                .Input("stream")
                .Count<TCoUint64>()
                    .Literal()
                        .Value("1")
                        .Build()
                    .Build()
                .Build()
            .Done();
    }

    TCoLambda MakeTakeLambda()
    {
        return Build<TCoLambda>(Ctx_, Position_)
            .Args({"stream"})
            .Body<TCoTake>()
                .Input("stream")
                .Count<TCoUint64>()
                    .Literal()
                        .Value("2")
                        .Build()
                    .Build()
                .Build()
            .Done();
    }

private:
    void ReconnectSourceMap(TTransformMapOverSourceMapGraph& graph)
    {
        graph.SourceOutput = MakeOutput(graph.SourceMap);
        SetChild(
            graph.TransformMap,
            TYtflowMapBase::idx_Sources,
            Ctx_.NewList(Position_, {graph.SourceOutput}));

        ReconnectTransformMap(graph);
    }

    void ReconnectTransformMap(TTransformMapOverSourceMapGraph& graph)
    {
        graph.Root = MakeRoot({MakeOutput(graph.TransformMap)});
    }
};

TEST(TYtflowTransformSourceMapFusion, ComposesLambdas)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.SetSourceMapLambda(graph, setup.MakeSkipLambda());
    setup.SetTransformMapLambda(graph, setup.MakeTakeLambda());

    auto fusedMap = setup.OptimizeAndGetFusedMap(graph);
    auto take = fusedMap.Lambda().Body().Cast<TCoTake>();
    auto skip = take.Input().Cast<TCoSkip>();
    EXPECT_EQ("2", take.Count().Cast<TCoUint64>().Literal().Value());
    EXPECT_EQ("1", skip.Count().Cast<TCoUint64>().Literal().Value());
    EXPECT_EQ(fusedMap.Lambda().Args().Arg(0).Raw(), skip.Input().Raw());
}

TEST(TYtflowTransformSourceMapFusion, PreservesWorldDependencies)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    auto sourceWorld = setup.NewWorld();
    auto transformWorld = setup.NewWorld();
    setup.UseDistinctWorlds(graph, sourceWorld, transformWorld);

    auto world = setup.OptimizeAndGetFusedMap(graph).World().Cast<TCoSync>();
    ASSERT_EQ(2, world.Ref().ChildrenSize());
    EXPECT_EQ(transformWorld.Get(), world.Ref().Child(0));
    EXPECT_EQ(sourceWorld.Get(), world.Ref().Child(1));
}

TEST(TYtflowTransformSourceMapFusion, PreservesOutputIndices)
{
    TTransformMapOverSourceMapSetup setup;
    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    graph.TransformMap = setup.MakeTransformMap(
        graph.SourceOutput,
        setup.NewWorld(),
        /*outputCount*/ 2);
    graph.Root = setup.MakeRoot({
        setup.MakeOutput(graph.TransformMap, 1),
        setup.MakeOutput(graph.TransformMap, 0),
    });
    setup.AnnotateTypes(graph.Root);

    setup.Optimize(graph.Root);
    setup.AnnotateTypes(graph.Root);

    const auto first = TYtflowOutput(graph.Root->Child(0));
    const auto second = TYtflowOutput(graph.Root->Child(1));
    ASSERT_TRUE(first.Operation().Maybe<TYtflowTransformSourceMap>());
    EXPECT_EQ(first.Operation().Raw(), second.Operation().Raw());
    EXPECT_EQ(first.OutputIndex().Value(), "1");
    EXPECT_EQ(second.OutputIndex().Value(), "0");
    const auto fusedMap = first.Operation().Cast<TYtflowTransformSourceMap>();
    const auto* itemType = fusedMap.Lambda().Ref().GetTypeAnn()
        ->Cast<TStreamExprType>()->GetItemType();
    ASSERT_EQ(itemType->GetKind(), ETypeAnnotationKind::Variant);
    EXPECT_EQ(itemType->Cast<TVariantExprType>()->GetUnderlyingType()->Cast<TTupleExprType>()->GetSize(), 2);
}

TEST(TYtflowTransformSourceMapFusion, RemovesFusionAndShuffleSettings)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    auto fusedMap = setup.OptimizeAndGetFusedMap(graph);
    EXPECT_FALSE(HasSetting(fusedMap.Settings().Ref(), SHUFFLE_BY_MESSAGE_ID_SETTING));
    EXPECT_FALSE(HasSetting(fusedMap.Settings().Ref(), ALLOW_SOURCE_MAP_FUSE_SETTING));
}

TEST(TYtflowTransformSourceMapFusion, FusesOptedInTransformWithoutMessageIdShuffle)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.SetGroupByColumns(graph, {"value"});
    setup.SetTransformMapSettings(
        graph, setup.MakeSettings(ALLOW_SOURCE_MAP_FUSE_SETTING));

    auto fusedMap = setup.OptimizeAndGetFusedMap(graph);
    EXPECT_FALSE(HasSetting(fusedMap.Settings().Ref(), ALLOW_SOURCE_MAP_FUSE_SETTING));
}

TEST(TYtflowTransformSourceMapFusion, RejectsUnsupportedSourceSetting)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.AddSourceMapSetting(graph, "unsupported");

    setup.OptimizeAndExpectNotFused(graph);
}

TEST(TYtflowTransformSourceMapFusion, RejectsUnsupportedTransformSetting)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.AddTransformMapSetting(graph, "unsupported");

    setup.OptimizeAndExpectNotFused(graph);
}

TEST(TYtflowTransformSourceMapFusion, RejectsShuffleWithoutFusionOptIn)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.SetTransformMapSettings(
        graph, setup.MakeSettings(SHUFFLE_BY_MESSAGE_ID_SETTING));

    setup.OptimizeAndExpectNotFused(graph);
}

TEST(TYtflowTransformSourceMapFusion, RejectsMultipleTransformSources)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.UseMultipleTransformSources(graph);

    setup.OptimizeAndExpectNotFused(graph);
}

TEST(TYtflowTransformSourceMapFusion, RejectsMultipleSourceMapConsumers)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.AddSourceMapConsumer(graph);

    setup.OptimizeAndExpectNotFused(graph);
}

TEST(TYtflowTransformSourceMapFusion, RejectsDifferentSourceMapOutput)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.UseSourceMapOutput(graph, 1);

    setup.OptimizeAndExpectNotFused(graph);
}

TEST(TYtflowTransformSourceMapFusion, RejectsSharedSourceMapOutput)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.AddSourceMapOutputUsage(graph);
    setup.AnnotateTypes(graph.Root);

    setup.OptimizeAndExpectNotFused(graph);
}

TEST(TYtflowTransformSourceMapFusion, RejectsSourceMapWorldDependency)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.AddSourceMapWorldUsage(graph);

    setup.OptimizeAndExpectNotFused(graph);
}

TEST(TYtflowTransformSourceMapFusion, RejectsVariantSourceMapOutput)
{
    TTransformMapOverSourceMapSetup setup;

    auto graph = setup.MakeTransformMapOverSourceMapGraph();
    setup.UseVariantSourceMapOutput(graph);

    setup.OptimizeAndExpectNotFused(graph);
}

} // anonymous namespace
} // namespace NYql::NYtflow::NTest
