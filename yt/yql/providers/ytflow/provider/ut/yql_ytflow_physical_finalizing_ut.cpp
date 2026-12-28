#include "yql_ytflow_physical_finalizing_setup.h"

#include <yt/yql/providers/ytflow/provider/yql_ytflow_constants.h>
#include <yt/yql/providers/ytflow/provider/yql_ytflow_swift_map.h>

#include <yql/essentials/core/yql_opt_utils.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <algorithm>


namespace NYql::NYtflow::NTest {

using namespace NNodes;

namespace {

class TDeploymentTest
    : public testing::Test
    , public TPhysicalFinalizingSetup
{
protected:
    TExprNode::TPtr MakePublish() {
        return Build<TYtflowPublish>(Ctx_, Position_)
            .World(NewWorld())
            .Settings().Build()
            .Done().Ptr();
    }

    TExprNode::TPtr MakeResultRun() {
        return Build<TYtflowResultRun>(Ctx_, Position_)
            .World(NewWorld())
            .ResultSinks().Build()
            .Settings().Build()
            .Done().Ptr();
    }

    IGraphTransformer::TStatus Finalize(const TExprNode::TPtr& root) {
        TExprNode::TPtr output;
        return CreateYtflowPhysicalFinalizingTransformer(State_)->Transform(root, output, Ctx_);
    }
};

TEST_F(TDeploymentTest, CountsDistinctDeployments)
{
    const auto publish = MakePublish();
    EXPECT_TRUE(Finalize(MakeSync({publish, publish})) == IGraphTransformer::TStatus::Ok);
    EXPECT_TRUE(Finalize(MakeSync({publish, MakePublish()})) == IGraphTransformer::TStatus::Error);
    EXPECT_TRUE(Ctx_.IssueManager.GetIssues().ToString().Contains("at most one deployment"));
}

TEST_F(TDeploymentTest, RejectsDeploymentDuringExpressionEvaluation)
{
    Types_.EvaluationInProgress = 1;
    EXPECT_TRUE(Finalize(NewWorld()) == IGraphTransformer::TStatus::Ok);
    EXPECT_TRUE(Finalize(MakePublish()) == IGraphTransformer::TStatus::Error);
    EXPECT_TRUE(Ctx_.IssueManager.GetIssues().ToString().Contains("cannot be deployed during expression evaluation"));
}

TEST_F(TDeploymentTest, AllowsOnePublishAlongsideResultRun)
{
    const auto run = MakeResultRun();
    EXPECT_TRUE(Finalize(MakeSync({MakePublish(), run, run})) == IGraphTransformer::TStatus::Ok);
    EXPECT_TRUE(Finalize(MakeSync({MakePublish(), run, MakePublish()})) == IGraphTransformer::TStatus::Error);
    EXPECT_TRUE(Ctx_.IssueManager.GetIssues().ToString().Contains("at most one deployment"));
}

TEST_F(TDeploymentTest, RejectsMultipleResultRuns)
{
    State_->IsResultRun = true;
    EXPECT_TRUE(Finalize(MakeSync({MakeResultRun(), MakeResultRun()})) == IGraphTransformer::TStatus::Error);
    EXPECT_TRUE(Ctx_.IssueManager.GetIssues().ToString().Contains("at most one result run"));
}

TEST_F(TDeploymentTest, RejectsResultRunDuringExpressionEvaluation)
{
    Types_.EvaluationInProgress = 1;
    EXPECT_TRUE(Finalize(MakeResultRun()) == IGraphTransformer::TStatus::Error);
    EXPECT_TRUE(Ctx_.IssueManager.GetIssues().ToString().Contains("cannot be deployed during expression evaluation"));
}

class TPhysicalFinalizingWithSelectionSetup final : public TPhysicalFinalizingSetup {
public:
    TExprNode::TPtr SelectExtendImplementation(
        TExprNode::TPtr operation,
        bool hasNonDeterministicFunctions)
    {
        return NPrivate::SelectExtendImplementation(
            operation,
            hasNonDeterministicFunctions,
            Ctx_);
    }
};

void AssertFusedSourceMap(
    const TPhysicalFinalizingSetup& setup,
    const TExprNode::TPtr& root,
    std::initializer_list<ui32> expectedOutputIndices,
    std::initializer_list<ui32> expectedSwitchInputIndices
) {
    ASSERT_EQ(1, setup.CountSourceMaps(root));
    ASSERT_EQ(0, setup.CountMaps(root));

    const auto sourceMap = setup.GetSourceMap(root);
    ASSERT_EQ(expectedOutputIndices.size(), root->ChildrenSize());

    size_t childIndex = 0;
    for (const auto expectedOutputIndex : expectedOutputIndices) {
        ASSERT_TRUE(NNodes::TYtflowPersistentSink::Match(root->Child(childIndex)));
        const auto output = NNodes::TYtflowPersistentSink(root->Child(childIndex)).Output();
        ASSERT_EQ(sourceMap.Raw(), output.Operation().Raw());
        ASSERT_EQ(expectedOutputIndex, ::FromString<ui32>(output.OutputIndex()));
        ++childIndex;
    }

    const auto lambdaBody = sourceMap.Lambda().Body();
    ASSERT_TRUE(lambdaBody.Maybe<NNodes::TCoSwitch>());
    const auto switchNode = lambdaBody.Cast<NNodes::TCoSwitch>();
    ASSERT_EQ(
        2 + 2 * expectedSwitchInputIndices.size(),
        switchNode.Ref().ChildrenSize());

    size_t handlerIndex = 0;
    for (const auto expectedInputIndex : expectedSwitchInputIndices) {
        const auto* inputIndices = switchNode.Ref().Child(2 + 2 * handlerIndex);
        ASSERT_TRUE(NNodes::TCoAtomList::Match(inputIndices));
        ASSERT_EQ(1, inputIndices->ChildrenSize());
        ASSERT_EQ(
            expectedInputIndex,
            ::FromString<ui32>(inputIndices->Child(0)->Content()));
        ++handlerIndex;
    }
}

} // namespace

TEST(TYtflowPhysicalFinalizing, FusesCompatibleSourceMaps)
{
    TPhysicalFinalizingSetup setup;
    auto readWrap = setup.MakeReadWrap();
    auto worldInput = setup.NewWorld();
    auto first = setup.MakeSourceMap(readWrap, setup.MakeSync({worldInput}), setup.MakeSettings());
    auto second = setup.MakeSourceMap(readWrap, setup.MakeSync({worldInput}), setup.MakeSettings());
    auto root = setup.MakeRoot({
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(first)),
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(second)),
    });

    setup.Transform(root);

    ASSERT_EQ(1, setup.CountSourceMaps(root));
}

TEST(TYtflowPhysicalFinalizing, FusesMapOverHoppingAggregate)
{
    TPhysicalFinalizingSetup setup;
    auto aggregate = setup.MakeHoppingAggregate();
    auto aggregateWorld = TYtflowHoppingAggregate(aggregate).World().Ptr();
    auto originalUpdate = TYtflowHoppingAggregate(aggregate).UpdateStateLambda().Ptr();
    auto mapWorld = setup.NewWorld();
    auto map = setup.MakeMap(setup.MakeOutput(aggregate), mapWorld);
    auto root = setup.MakeRoot({setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(map))});

    setup.Transform(root);

    ASSERT_EQ(0, setup.CountMaps(root));
    auto result = TYtflowPersistentSink(root->Child(0))
        .Output().Operation().Cast<TYtflowHoppingAggregate>();
    const TExprNode* expectedUpdate = originalUpdate.Get();
    const TExprNode* actualUpdate = result.UpdateStateLambda().Raw();
    EXPECT_TRUE(CompareExprTrees(expectedUpdate, actualUpdate));

    THashSet<const TExprNode*> resultWorlds;
    for (const auto& world : result.World().Cast<TCoSync>().Ref().Children()) {
        resultWorlds.insert(world.Get());
    }
    EXPECT_EQ((THashSet<const TExprNode*>{aggregateWorld.Get(), mapWorld.Get()}), resultWorlds);

    auto postprocess = result.PostprocessLambda();
    ASSERT_EQ(3, postprocess.Args().Size());
    ASSERT_EQ(4, postprocess.Body().Ref().ChildrenSize());

    auto switchNode = TCoSwitch(postprocess.Body().Ref().Child(0));
    auto stream = switchNode.Input().Cast<TCoNth>();
    EXPECT_EQ("0", stream.Index().Value());

    auto state = TCoNth(postprocess.Body().Ref().Child(1));
    auto cleanup = TCoNth(postprocess.Body().Ref().Child(2));
    auto timers = TCoNth(postprocess.Body().Ref().Child(3));
    EXPECT_EQ("1", state.Index().Value());
    EXPECT_EQ("2", cleanup.Index().Value());
    EXPECT_EQ("3", timers.Index().Value());
    EXPECT_EQ(stream.Tuple().Raw(), state.Tuple().Raw());
    EXPECT_EQ(stream.Tuple().Raw(), cleanup.Tuple().Raw());
    EXPECT_EQ(stream.Tuple().Raw(), timers.Tuple().Raw());
    EXPECT_EQ(postprocess.Args().Arg(1).Raw(), state.Tuple().Ref().Child(1));
    EXPECT_EQ("false", TCoBool(cleanup.Tuple().Ref().Child(2))
        .Literal().Value());
}

TEST(TYtflowPhysicalFinalizing, FusesHoppingAggregateMapsWithMultipleOutputsAndDirectConsumer)
{
    TPhysicalFinalizingSetup setup;
    auto aggregate = setup.MakeHoppingAggregate();
    auto firstMap = setup.MakeMap(setup.MakeOutput(aggregate), setup.NewWorld(), 2);
    auto secondMap = setup.MakeMap(setup.MakeOutput(aggregate), setup.NewWorld());
    auto root = setup.MakeRoot({
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(aggregate)),
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(firstMap, 0)),
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(firstMap, 1)),
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(secondMap)),
        setup.MakeLeft(aggregate),
        setup.MakeLeft(firstMap),
        setup.MakeLeft(secondMap),
    });

    setup.Transform(root);

    ASSERT_EQ(0, setup.CountMaps(root));

    auto result = TYtflowPersistentSink(root->Child(0))
        .Output().Operation();
    ASSERT_TRUE(result.Maybe<TYtflowHoppingAggregate>());

    TVector<ui32> indices;
    for (ui32 index = 0; index < 4; ++index) {
        auto output = TYtflowPersistentSink(root->Child(index)).Output();
        EXPECT_EQ(result.Raw(), output.Operation().Raw());

        indices.push_back(FromString<ui32>(output.OutputIndex()));
    }

    EXPECT_EQ((TVector<ui32>{0, 1, 2, 3}), indices);

    for (ui32 index = 4; index < 7; ++index) {
        EXPECT_EQ(result.Raw(), TCoLeft(root->Child(index)).Input().Raw());
    }
}

TEST(TYtflowPhysicalFinalizing, RemovesUnusedHoppingAggregateOutputs)
{
    TPhysicalFinalizingSetup setup;
    auto map = setup.MakeMap(setup.MakeOutput(setup.MakeHoppingAggregate()), setup.NewWorld(), 3);
    auto root = setup.MakeRoot({
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(map, 2)),
    });

    setup.Transform(root);

    ASSERT_EQ(0, setup.CountMaps(root));
    auto output = TYtflowPersistentSink(root->Child(0)).Output();
    ASSERT_TRUE(output.Operation().Maybe<TYtflowHoppingAggregate>());
    EXPECT_EQ(0, FromString<ui32>(output.OutputIndex()));

    const auto* resultType = output.Operation().Ref().GetTypeAnn()
        ->Cast<TTupleExprType>()->GetItems()[1];
    EXPECT_EQ(ETypeAnnotationKind::Struct, resultType->Cast<TListExprType>()->GetItemType()->GetKind());
}

TEST(TYtflowPhysicalFinalizing, FusesMapChainsWithoutDuplicatingProducer)
{
    for (bool reverseRoots : {false, true}) {
        TPhysicalFinalizingSetup setup;
        auto world = setup.NewWorld();
        auto operation = setup.MakeSourceMap(setup.MakeReadWrap(), world, setup.MakeSettings(), 2);
        TExprNode::TListType roots{
            setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(operation, 1)),
        };

        for (ui32 index = 0; index < 4; ++index) {
            operation = setup.MakeMap(setup.MakeOutput(operation, 0), world, 2);
            roots.push_back(setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(operation, 1)));
        }

        roots.push_back(setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(operation, 0)));
        if (reverseRoots) {
            std::reverse(roots.begin(), roots.end());
        }

        auto root = setup.MakeRoot(std::move(roots));

        setup.Transform(root);

        ASSERT_EQ(1, setup.CountSourceMaps(root));
        ASSERT_EQ(0, setup.CountMaps(root));

        const auto producer = setup.GetSourceMap(root);
        THashSet<ui32> outputIndices;
        for (const auto& child : root->Children()) {
            auto output = TYtflowPersistentSink(child).Output();
            EXPECT_EQ(producer.Raw(), output.Operation().Raw());
            outputIndices.insert(FromString<ui32>(output.OutputIndex()));
        }

        EXPECT_EQ((THashSet<ui32>{0, 1, 2, 3, 4, 5}), outputIndices);
    }
}

TEST(TYtflowPhysicalFinalizing, DoesNotFuseSourceMapsWithDifferentSettings)
{
    TPhysicalFinalizingSetup setup;
    auto readWrap = setup.MakeReadWrap();
    auto world = setup.MakeSync({setup.NewWorld()});
    auto first = setup.MakeSourceMap(readWrap, world, setup.MakeSettings(SYNTHETIC_SETTING, "first"));
    auto second = setup.MakeSourceMap(readWrap, world, setup.MakeSettings(SYNTHETIC_SETTING, "second"));
    auto root = setup.MakeRoot({
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(first)),
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(second)),
    });

    setup.Transform(root);

    ASSERT_EQ(2, setup.CountSourceMaps(root));
}

TEST(TYtflowPhysicalFinalizing, DoesNotFuseSourceMapsWithDifferentWorlds)
{
    TPhysicalFinalizingSetup setup;
    auto readWrap = setup.MakeReadWrap();
    auto commonWorld = setup.NewWorld();
    auto first = setup.MakeSourceMap(
        readWrap, setup.MakeSync({commonWorld, setup.NewWorld()}), setup.MakeSettings());
    auto second = setup.MakeSourceMap(
        readWrap, setup.MakeSync({commonWorld, setup.NewWorld()}), setup.MakeSettings());
    auto root = setup.MakeRoot({
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(first)),
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(second)),
    });

    setup.Transform(root);

    ASSERT_EQ(2, setup.CountSourceMaps(root));
}

TEST(TYtflowPhysicalFinalizing, FusesSourceMapsWithFusionCompatibleSettings)
{
    for (const auto setting : SOURCE_MAP_FUSION_COMPATIBLE_SETTINGS) {
        SCOPED_TRACE(TString(setting));
        TPhysicalFinalizingSetup setup;
        auto readWrap = setup.MakeReadWrap();
        auto world = setup.MakeSync({setup.NewWorld()});
        auto first = setup.MakeSourceMap(readWrap, world, setup.MakeSettings());
        auto second = setup.MakeSourceMap(readWrap, world, setup.MakeSettings(setting));
        auto root = setup.MakeRoot({
            setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(first)),
            setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(second)),
        });

        setup.Transform(root);

        AssertFusedSourceMap(setup, root, {0, 1}, {0, 0});
    }
}

TEST(TYtflowPhysicalFinalizing, FusesMapsWithMultipleOutputs)
{
    TPhysicalFinalizingSetup setup;
    auto readWrap = setup.MakeReadWrap();
    auto world = setup.MakeSync({setup.NewWorld()});
    auto sourceMap = setup.MakeSourceMap(
        readWrap,
        world,
        setup.MakeSettings(),
        /*outputCount=*/ 2);
    auto firstMap = setup.MakeMap(setup.MakeOutput(sourceMap, 0), world, /*outputCount=*/ 3);
    auto secondMap = setup.MakeMap(setup.MakeOutput(sourceMap, 1), world, /*outputCount=*/ 2);

    TExprNode::TListType outputs;
    outputs.reserve(5);
    for (ui32 outputIndex = 0; outputIndex < 3; ++outputIndex) {
        outputs.push_back(setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(firstMap, outputIndex)));
    }
    for (ui32 outputIndex = 0; outputIndex < 2; ++outputIndex) {
        outputs.push_back(setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(secondMap, outputIndex)));
    }
    auto root = setup.MakeRoot(std::move(outputs));

    setup.Transform(root);

    AssertFusedSourceMap(setup, root, {0, 1, 2, 3, 4}, {0, 1});
}

TEST(TYtflowPhysicalFinalizing, KeepsShuffleLocalToSelectedExtendImplementation)
{
    for (const bool hasNonDeterministicFunctions : {false, true}) {
        TPhysicalFinalizingWithSelectionSetup setup;
        auto world = setup.MakeSync({setup.NewWorld()});
        auto implementation = setup.SelectExtendImplementation(
            setup.MakeExtend({
                setup.MakeOutput(setup.MakeSourceMap(
                    setup.MakeReadWrap(),
                    world,
                    setup.MakeSettings())),
                setup.MakeOutput(setup.MakeSourceMap(
                    setup.MakeReadWrap(),
                    world,
                    setup.MakeSettings()))
            }, world),
            hasNonDeterministicFunctions);
        auto root = setup.MakeRoot({
            setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(implementation)),
        });

        setup.Transform(root);

        auto transformedImplementation = TYtflowPersistentSink(root->Child(0))
            .Output()
            .Operation()
            .Cast<TYtflowMapBase>();
        ASSERT_EQ(
            implementation->Content(),
            transformedImplementation.Ref().Content());
        ASSERT_TRUE(GetSetting(
            transformedImplementation.Settings().Ref(),
            EXTEND_SETTING));
        EXPECT_TRUE(HasSetting(
            transformedImplementation.Settings().Ref(),
            SHUFFLE_BY_MESSAGE_ID_SETTING));
        for (auto source : transformedImplementation.Sources()) {
            auto producer = source.Cast<TYtflowOutput>().Operation().Cast<TYtflowMapBase>();
            EXPECT_FALSE(HasSetting(
                producer.Settings().Ref(),
                SHUFFLE_BY_MESSAGE_ID_SETTING));
        }
    }
}

TEST(TYtflowPhysicalFinalizing, PreservesDirectExtendConsumerWhenFusingMap)
{
    TPhysicalFinalizingSetup setup;
    auto world = setup.MakeSync({setup.NewWorld()});
    auto producer = setup.MakeSourceMap(
        setup.MakeReadWrap(),
        world,
        setup.MakeSettings());
    auto producerOutput = setup.MakeOutput(producer);
    auto mapOutput = setup.MakeOutput(setup.MakeMap(producerOutput, world));
    auto root = setup.MakeRoot({
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(setup.MakeExtend({producerOutput, mapOutput}, world))),
    });

    setup.Transform(root);

    ASSERT_EQ(1, setup.CountSourceMaps(root));
    ASSERT_EQ(0, setup.CountMaps(root));

    auto maybeSwitch = setup.GetSourceMap(root).Lambda().Body().Maybe<TCoSwitch>();
    ASSERT_TRUE(maybeSwitch);
    auto switchNode = maybeSwitch.Cast();
    ASSERT_EQ(6, switchNode.Ref().ChildrenSize());
    ASSERT_EQ("0", switchNode.Ref().Child(2)->Child(0)->Content());
    ASSERT_EQ("0", switchNode.Ref().Child(4)->Child(0)->Content());

    auto extend = setup.GetExtend(root);
    ASSERT_EQ(2, extend.Sources().Size());
    auto firstOutput = extend.Sources().Item(0).Cast<TYtflowOutput>();
    auto secondOutput = extend.Sources().Item(1).Cast<TYtflowOutput>();
    ASSERT_EQ(firstOutput.Operation().Raw(), secondOutput.Operation().Raw());
    ASSERT_EQ("0", firstOutput.OutputIndex().Value());
    ASSERT_EQ("1", secondOutput.OutputIndex().Value());
}

TEST(TYtflowPhysicalFinalizing, FusesDuplicateExtendInputsIntoDistinctProducerBranches)
{
    TPhysicalFinalizingSetup setup;
    auto world = setup.MakeSync({setup.NewWorld()});
    auto producer = setup.MakeSourceMap(
        setup.MakeReadWrap(),
        world,
        setup.MakeSettings());
    auto producerOutput = setup.MakeOutput(producer);
    auto equivalentProducerOutput = setup.MakeOutput(producer);
    auto root = setup.MakeRoot({
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(setup.MakeExtend({
            producerOutput,
            equivalentProducerOutput,
            producerOutput
        }, world))),
    });

    setup.Transform(root);

    ASSERT_EQ(1, setup.CountSourceMaps(root));
    ASSERT_EQ(0, setup.CountMaps(root));

    auto maybeSwitch = setup.GetSourceMap(root).Lambda().Body().Maybe<TCoSwitch>();
    ASSERT_TRUE(maybeSwitch);
    auto switchNode = maybeSwitch.Cast();
    ASSERT_EQ(8, switchNode.Ref().ChildrenSize());
    ASSERT_EQ("0", switchNode.Ref().Child(2)->Child(0)->Content());
    ASSERT_EQ("0", switchNode.Ref().Child(4)->Child(0)->Content());
    ASSERT_EQ("0", switchNode.Ref().Child(6)->Child(0)->Content());

    auto extend = setup.GetExtend(root);
    ASSERT_EQ(3, extend.Sources().Size());
    auto firstOutput = extend.Sources().Item(0).Cast<TYtflowOutput>();
    auto secondOutput = extend.Sources().Item(1).Cast<TYtflowOutput>();
    auto thirdOutput = extend.Sources().Item(2).Cast<TYtflowOutput>();
    ASSERT_EQ(firstOutput.Operation().Raw(), secondOutput.Operation().Raw());
    ASSERT_EQ(firstOutput.Operation().Raw(), thirdOutput.Operation().Raw());
    ASSERT_EQ("0", firstOutput.OutputIndex().Value());
    ASSERT_EQ("1", secondOutput.OutputIndex().Value());
    ASSERT_EQ("2", thirdOutput.OutputIndex().Value());
}

TEST(TYtflowPhysicalFinalizing, FusesDuplicateSelectedExtendInputsIntoDistinctProducerBranches)
{
    TPhysicalFinalizingWithSelectionSetup setup;
    auto world = setup.MakeSync({setup.NewWorld()});
    auto producer = setup.MakeSourceMap(
        setup.MakeReadWrap(),
        world,
        setup.MakeSettings());
    auto producerOutput = setup.MakeOutput(producer);
    auto implementation = setup.SelectExtendImplementation(
        setup.MakeExtend({
            producerOutput,
            setup.MakeOutput(producer),
            producerOutput
        }, world),
        true);
    auto root = setup.MakeRoot({
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(implementation)),
    });

    setup.Transform(root);

    auto transformedImplementation = TYtflowPersistentSink(root->Child(0))
        .Output()
        .Operation()
        .Cast<TYtflowMapBase>();
    ASSERT_TRUE(TYtflowTransformMap::Match(transformedImplementation.Raw()));
    ASSERT_TRUE(GetSetting(
        transformedImplementation.Settings().Ref(),
        EXTEND_SETTING));
    ASSERT_EQ(3, transformedImplementation.Sources().Size());

    auto firstOutput = transformedImplementation.Sources().Item(0).Cast<TYtflowOutput>();
    auto secondOutput = transformedImplementation.Sources().Item(1).Cast<TYtflowOutput>();
    auto thirdOutput = transformedImplementation.Sources().Item(2).Cast<TYtflowOutput>();
    ASSERT_EQ(firstOutput.Operation().Raw(), secondOutput.Operation().Raw());
    ASSERT_EQ(firstOutput.Operation().Raw(), thirdOutput.Operation().Raw());
    ASSERT_EQ("0", firstOutput.OutputIndex().Value());
    ASSERT_EQ("1", secondOutput.OutputIndex().Value());
    ASSERT_EQ("2", thirdOutput.OutputIndex().Value());
}

TEST(TYtflowPhysicalFinalizing, PreservesDirectExtendConsumerAcrossMapFusionIterations)
{
    TPhysicalFinalizingSetup setup;
    auto world = setup.MakeSync({setup.NewWorld()});
    auto sourceMap = setup.MakeSourceMap(
        setup.MakeReadWrap(),
        world,
        setup.MakeSettings());
    auto producer = setup.MakeMap(setup.MakeOutput(sourceMap), world);
    auto producerOutput = setup.MakeOutput(producer);
    auto mapOutput = setup.MakeOutput(setup.MakeMap(producerOutput, world));
    auto root = setup.MakeRoot({
        setup.MakePersistentSink(setup.NewWorld(), setup.MakeOutput(setup.MakeExtend({producerOutput, mapOutput}, world))),
    });

    setup.Transform(root);

    ASSERT_EQ(1, setup.CountSourceMaps(root));
    ASSERT_EQ(0, setup.CountMaps(root));

    auto extend = setup.GetExtend(root);
    ASSERT_EQ(2, extend.Sources().Size());
    auto firstOutput = extend.Sources().Item(0).Cast<TYtflowOutput>();
    auto secondOutput = extend.Sources().Item(1).Cast<TYtflowOutput>();
    ASSERT_EQ(firstOutput.Operation().Raw(), secondOutput.Operation().Raw());
    ASSERT_EQ("0", firstOutput.OutputIndex().Value());
    ASSERT_EQ("1", secondOutput.OutputIndex().Value());
}

} // namespace NYql::NYtflow::NTest
