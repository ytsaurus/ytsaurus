#include "yql_ytflow_provider_impl.h"
#include "yql_ytflow_aggregate.h"
#include "yql_ytflow_constants.h"
#include "yql_ytflow_join_utils.h"
#include "yql_ytflow_lambda_utils.h"
#include "yql_ytflow_session_aggregate.h"
#include "yql_ytflow_utils.h"

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_join.h>
#include <yql/essentials/core/yql_opt_hopping.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/providers/common/transform/yql_optimize.h>
#include <yql/essentials/providers/result/expr_nodes/yql_res_expr_nodes.h>
#include <yql/essentials/utils/log/log_component.h>

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>
#include <yt/yql/providers/ytflow/integration/interface/yql_ytflow_integration.h>
#include <yt/yql/providers/ytflow/integration/interface/yql_ytflow_optimization.h>

#include <util/generic/vector.h>

#include <util/string/cast.h>


namespace NYql {

using namespace NNodes;

class TYtflowPhysicalOptProposalTransformer: public TOptimizeTransformerBase {
public:
    TYtflowPhysicalOptProposalTransformer(TYtflowState::TPtr state)
        : TOptimizeTransformerBase(state->Types, NLog::EComponent::ProviderYtflow, {})
        , State_(std::move(state))
    {
#define HNDL(name) "PhysicalOptimizer-"#name, Hndl(&TYtflowPhysicalOptProposalTransformer::name)
        AddHandler(0, &TCoFlatMapBase::Match, HNDL(FlatMapBase));
        AddHandler(0, &TCoExtend::Match, HNDL(Extend));
        AddHandler(0, &TCoEquiJoin::Match, HNDL(EquiJoin));
        AddHandler(0, &TYtflowWriteWrap::Match, HNDL(WriteWrapWithReadWrap));
        AddHandler(0, &TResWrite::Match, HNDL(ResWriteWithReadWrap));
        AddHandler(0, &TResWrite::Match, HNDL(ResWriteWithRowsLimit));
        AddHandler(0, &TCoTake::Match, HNDL(TakeOverReadWrap));
        AddHandler(0, &TCoTake::Match, HNDL(TakeOverOutput));
        AddHandler(1, &TYtflowWriteWrap::Match, HNDL(WriteWrapOverOutput));
        AddHandler(0, &TCoAggregate::Match, HNDL(Aggregate));
#undef HNDL
    }

private:
    TMaybeNode<TExprBase> FlatMapBase(TExprBase node, TExprContext& ctx) {
        auto flatMap = node.Cast<TCoFlatMapBase>();
        auto input = flatMap.Input();
        TMaybeNode<TCoUnordered> unordered;
        if (auto maybeUnordered = input.Maybe<TCoUnordered>()) {
            unordered = maybeUnordered;
            input = maybeUnordered.Cast().Input();
        }

        TMaybeNode<TCoExtractMembers> extractMembers;
        TExprBase sourceInput = input;

        if (auto maybeExtractMembers = input.Maybe<TCoExtractMembers>()) {
            if (!maybeExtractMembers.Cast().Input().Maybe<TYtflowReadWrap>()) {
                return node;
            }

            extractMembers = maybeExtractMembers;
            sourceInput = maybeExtractMembers.Cast().Input();
        }

        if (!IsYtflowProviderInput(sourceInput.Ref())) {
            return node;
        }

        auto type = node.Ref().GetTypeAnn();
        if (!type) {
            return node;
        }

        if (!EnsureListType(node.Ref(), ctx)) {
            return node;
        }

        auto* itemType = type->Cast<TListExprType>()->GetItemType();
        if (!EnsureYtflowOutputItemType(node.Pos(), *itemType, ctx)) {
            return node;
        }

        TSyncMap syncList;
        auto source = BuildOperationSource(sourceInput.Ptr(), syncList, ctx, *State_->Types);

        auto callableName = TMaybeNode<TYtflowPersistentSource>(source)
            ? TYtflowSourceMap::CallableName()
            : TYtflowMap::CallableName();

        auto streamArg = Build<TCoArgument>(ctx, node.Pos())
            .Name("stream")
            .Done();
        TExprBase computationInput = streamArg;
        if (extractMembers) {
            computationInput = Build<TCoExtractMembers>(ctx, node.Pos())
                .Input(streamArg)
                .Members(extractMembers.Cast().Members())
                .Done();
        }
        if (unordered) {
            computationInput = Build<TCoUnordered>(ctx, node.Pos())
                .Input(computationInput)
                .Done();
        }

        auto lambda = Build<TCoLambda>(ctx, node.Pos())
            .Args({streamArg})
            .Body<TCoFlatMapBase>()
                .CallableName(flatMap.Ref().Content())
                .Input(computationInput)
                .Lambda<TCoLambda>()
                    .Args({"item"})
                    .Body<TExprApplier>()
                        .Apply(flatMap.Lambda())
                            .With(0, "item")
                            .Build()
                    .Build()
                .Build()
            .Done();

        auto map = Build<TYtflowMapBase>(ctx, node.Pos())
            .CallableName(callableName)
            .World(MakeSyncNodeFromSyncList(syncList, node.Pos(), ctx))
            .Sources()
                .Add(std::move(source))
                .Build()
            .Settings()
                .Build()
            .Lambda(std::move(lambda))
            .Done();

        if (itemType->GetKind() == ETypeAnnotationKind::Variant) {
            return Build<TCoRight>(ctx, node.Pos())
                .Input(std::move(map))
                .Done();
        }

        auto output = Build<TYtflowOutput>(ctx, node.Pos())
            .Operation(std::move(map))
            .Settings()
                .Build()
            .OutputIndex()
                .Value(0)
                .Build()
            .Done();

        return output;
    }

    TExprNode::TPtr BuildPassthroughSourceMapOutput(
        const TYtflowReadWrap& readWrap,
        TPositionHandle position,
        TExprContext& ctx
    ) {
        const auto type = readWrap.Ref().GetTypeAnn();
        YQL_ENSURE(type);

        if (!EnsureListOfStructs(position, *type, ctx)) {
            return {};
        }

        TSyncMap syncList;
        auto source = BuildOperationSource(
            readWrap.Ptr(), syncList, ctx, *State_->Types);

        auto sourceMap = Build<TYtflowSourceMap>(ctx, position)
            .World(MakeSyncNodeFromSyncList(syncList, position, ctx))
            .Sources()
                .Add(std::move(source))
                .Build()
            .Settings()
                .Build()
            .Lambda()
                .Args({"stream"})
                .Body("stream")
                .Build()
            .Done().Ptr();

        return Build<TYtflowOutput>(ctx, position)
            .Operation(std::move(sourceMap))
            .Settings()
                .Build()
            .OutputIndex()
                .Value(0)
                .Build()
            .Done().Ptr();
    }

    TMaybeNode<TExprBase> Extend(TExprBase node, TExprContext& ctx) {
        auto extend = node.Cast<TCoExtend>();

        for (auto input : extend) {
            if (!IsYtflowProviderInput(input.Ref())) {
                return node;
            }
        }

        const auto type = node.Ref().GetTypeAnn();
        if (!type) {
            return node;
        }

        if (!EnsureListOfStructs(node.Pos(), *type, ctx)) {
            return {};
        }

        TSyncMap syncList;
        TVector<TExprNode::TPtr> sources;
        sources.reserve(extend.Ref().ChildrenSize());
        for (auto input : extend) {
            auto sourceInput = input.Ptr();
            if (auto maybeReadWrap = input.Maybe<TYtflowReadWrap>()) {
                sourceInput = BuildPassthroughSourceMapOutput(
                    maybeReadWrap.Cast(), input.Pos(), ctx);
                if (!sourceInput) {
                    return {};
                }
            }

            sources.push_back(BuildOperationSource(
                sourceInput, syncList, ctx, *State_->Types));
        }

        auto operation = Build<TYtflowExtend>(ctx, node.Pos())
            .World(MakeSyncNodeFromSyncList(syncList, node.Pos(), ctx))
            .Sources()
                .Add(std::move(sources))
                .Build()
            .Settings()
                .Add<TCoNameValueTuple>()
                    .Name()
                        .Value(SHUFFLE_BY_MESSAGE_ID_SETTING)
                        .Build()
                    .Build()
                .Build()
            .Lambda()
                .Args({"stream"})
                .Body("stream")
                .Build()
            .GroupByColumns()
                .Build()
            .Done();

        return Build<TYtflowOutput>(ctx, node.Pos())
            .Operation(std::move(operation))
            .Settings()
                .Build()
            .OutputIndex()
                .Value(0)
                .Build()
            .Done();
    }

    TMaybeNode<TExprBase> EquiJoin(TExprBase node, TExprContext& ctx) {
        auto equiJoin = node.Cast<TCoEquiJoin>();
        YQL_ENSURE(equiJoin.ArgCount() >= 4);

        auto type = node.Ref().GetTypeAnn();
        if (!type) {
            return node;
        }

        if (type->GetKind() != ETypeAnnotationKind::List) {
            return node;
        }

        auto* itemType = type->Cast<TListExprType>()->GetItemType();
        if (itemType->GetKind() != ETypeAnnotationKind::Struct) {
            return node;
        }

        auto equiJoinTuple = equiJoin
            .Arg(equiJoin.ArgCount() - 2)
            .Cast<TCoEquiJoinTuple>();

        auto inputsInfo = CollectEquiJoinInputsInfoByLabel(equiJoinTuple.Ref());

        auto joinInputsByLabelResult = CollectEquiJoinInputsByLabel(
            node.Ref(),
            inputsInfo.JoinKeyColumnsByLabel,
            inputsInfo.RowSelectionModeByLabel,
            ctx,
            *State_->Types);

        if (!joinInputsByLabelResult.IsYtflowProviderBoundEquiJoin) {
            return node;
        }

        if (joinInputsByLabelResult.HasErrors) {
            return {};
        }

        auto& streamInputsByLabel = joinInputsByLabelResult.StreamInputsByLabel;
        const auto& lookupSourceInputsByLabel = joinInputsByLabelResult.LookupSourceInputsByLabel;

        if (streamInputsByLabel.size() != 1) {
            auto message = TStringBuilder()
                << "Expected one stream, but got " << streamInputsByLabel.size();

            auto fillLabels = [](const auto& inputsByLabel) {
                TVector<TStringBuf> labels;
                for (const auto& [label, _] : inputsByLabel) {
                    labels.push_back(label);
                }
                return labels;
            };

            if (streamInputsByLabel.size() > 1) {
                auto labels = fillLabels(streamInputsByLabel);
                message << " with correlation names: " << JoinSeq(", ", labels);
            } else {
                auto labels = fillLabels(lookupSourceInputsByLabel);
                message << " (lookup sources: " << JoinSeq(", ", labels) << ")";
            }

            ctx.AddError(TIssue(
                ctx.GetPosition(node.Pos()),
                message));

            return {};
        }

        if (lookupSourceInputsByLabel.size() < 1) {
            ctx.AddError(TIssue(
                ctx.GetPosition(node.Pos()),
                TStringBuilder()
                    << "Expected one or more lookup sources, but got "
                    << lookupSourceInputsByLabel.size()));

            return {};
        }

        auto& joinOptionsNode = equiJoin.Arg(equiJoin.ArgCount() - 1).MutableRef();

        TJoinOptions joinOptions;
        if (auto status = ValidateEquiJoinOptions(
                node.Pos(), joinOptionsNode, joinOptions, ctx);
            status != TStatus::Ok
        ) {
            return {};
        }

        if (!joinOptions.PreferredSortSets.empty()) {
            ctx.AddError(TIssue(
                ctx.GetPosition(node.Pos()),
                TStringBuilder()
                    << "Preferred sort sets option for join is not supported"));

            return {};
        }

        if (joinOptions.StrictKeys) {
            ctx.AddError(TIssue(
                ctx.GetPosition(node.Pos()),
                TStringBuilder()
                    << "Strict keys option for join is not supported"));

            return {};
        }

        if (joinOptions.Flatten) {
            ctx.AddError(TIssue(
                ctx.GetPosition(node.Pos()),
                TStringBuilder()
                    << "Flatten option for join is not supported"));

            return {};
        }

        auto& streamInput = streamInputsByLabel.begin()->second;
        auto equiJoinInput = TCoEquiJoinInput(streamInput);
        if (auto readWrap = equiJoinInput.List().Maybe<TYtflowReadWrap>()) {
            auto sourceMapOutput = BuildPassthroughSourceMapOutput(
                readWrap.Cast(),
                node.Pos(),
                ctx);
            if (!sourceMapOutput) {
                return {};
            }

            streamInput = Build<TCoEquiJoinInput>(ctx, equiJoinInput.Pos())
                .InitFrom(equiJoinInput)
                .List(std::move(sourceMapOutput))
                .Done().Ptr();
        }

        auto joinResultNode = BuildJoinNodeFromEquiJoinTuple(
            equiJoin.Arg(equiJoin.ArgCount() - 2).Ref(),
            joinInputsByLabelResult.ColumnTypes,
            streamInputsByLabel,
            lookupSourceInputsByLabel,
            inputsInfo.RowSelectionModeByLabel,
            node.Pos(),
            ctx,
            *State_->Types);

        if (!joinResultNode) {
            return {};
        }

        auto joinRenameMap = LoadJoinRenameMap(joinOptionsNode);

        TSyncMap syncList;
        auto source = BuildOperationSource(
            joinResultNode, syncList, ctx, *State_->Types);

        const ui32 outputIndex = 0;
        auto joinRenameLambda = BuildJoinRenameLambda(
            node.Pos(), joinRenameMap, *itemType->Cast<TStructExprType>(), ctx);

        auto renameMap = Build<TYtflowMap>(ctx, node.Pos())
            .World(MakeSyncNodeFromSyncList(syncList, node.Pos(), ctx))
            .Sources()
                .Add(std::move(source))
                .Build()
            .Settings()
                .Build()
            .Lambda()
                .Args({"stream"})
                .Body<TCoMap>()
                    .Input("stream")
                    .Lambda(std::move(joinRenameLambda))
                    .Build()
                .Build()
            .Done();

        auto output = Build<TYtflowOutput>(ctx, node.Pos())
            .Operation(std::move(renameMap))
            .Settings()
                .Build()
            .OutputIndex()
                .Value(outputIndex)
                .Build()
            .Done().Ptr();

        return output;
    }

    TMaybeNode<TExprBase> TakeOverReadWrap(TExprBase node, TExprContext& ctx) {
        const auto take = node.Cast<TCoTake>();
        const auto maybeRead = take.Input().Maybe<TYtflowReadWrap>();
        if (!maybeRead) {
            return node;
        }

        if (!take.Count().Maybe<TCoUint64>()) {
            return node;
        }

        auto output = BuildPassthroughSourceMapOutput(maybeRead.Cast(), take.Pos(), ctx);
        if (!output) {
            return {};
        }

        return Build<TCoTake>(ctx, take.Pos())
            .InitFrom(take)
            .Input(std::move(output))
            .Done();
    }

    TMaybeNode<TExprBase> TakeOverOutput(TExprBase node, TExprContext& ctx) {
        const auto take = node.Cast<TCoTake>();
        const auto maybeOutput = take.Input().Maybe<TYtflowOutput>();
        if (!maybeOutput) {
            return node;
        }

        const auto maybeCount = take.Count().Maybe<TCoUint64>();
        if (!maybeCount) {
            return node;
        }

        const auto output = maybeOutput.Cast();
        auto limit = FromString<ui64>(maybeCount.Cast().Literal().Value());
        if (const auto outputTake = GetSetting(output.Settings().Ref(), TAKE_SETTING)) {
            const auto outputLimit = FromString<ui64>(outputTake->Child(1)->Content());
            limit = Min(outputLimit, limit);
        }

        return Build<TYtflowOutput>(ctx, node.Pos())
            .InitFrom(output)
            .Settings(ReplaceSetting(
                output.Settings().Ref(),
                node.Pos(),
                TString(TAKE_SETTING),
                ctx.NewAtom(node.Pos(), ToString(limit)),
                ctx))
            .Done();
    }

    TMaybeNode<TExprBase> ResWriteWithReadWrap(TExprBase node, TExprContext& ctx) {
        auto write = node.Cast<TResWrite>();
        auto maybeRead = write.Data().Maybe<TYtflowReadWrap>();
        if (!maybeRead) {
            return node;
        }

        auto output = BuildPassthroughSourceMapOutput(maybeRead.Cast(), node.Pos(), ctx);
        if (!output) {
            return {};
        }

        return Build<TResWrite>(ctx, write.Pos())
            .InitFrom(write)
            .Data(std::move(output))
            .Done();
    }

    TMaybeNode<TExprBase> ResWriteWithRowsLimit(TExprBase node, TExprContext& ctx) {
        const auto write = node.Cast<TResWrite>();

        // The global PRAGMA ResultRowsLimit is translated into the take setting on ResWrite.
        const auto take = GetSetting(write.Settings().Ref(), TAKE_SETTING);
        if (!take) {
            return node;
        }
        YQL_ENSURE(take->ChildrenSize() == 2,
            "Expected two elements in the ResWrite take setting, got " << take->ChildrenSize());

        const auto maybeOutput = write.Data().Maybe<TYtflowOutput>();
        if (!maybeOutput) {
            return node;
        }

        const auto output = maybeOutput.Cast();
        auto limit = FromString<ui64>(take->Child(1)->Content());
        if (const auto outputTake = GetSetting(output.Settings().Ref(), TAKE_SETTING)) {
            const auto outputLimit = FromString<ui64>(outputTake->Child(1)->Content());
            limit = Min(outputLimit, limit);

            if (limit == outputLimit) {
                return node;
            }
        }

        return Build<TResWrite>(ctx, write.Pos())
            .InitFrom(write)
            .Data<TYtflowOutput>()
                .InitFrom(output)
                .Settings(ReplaceSetting(
                    output.Settings().Ref(),
                    take->Pos(),
                    TString(TAKE_SETTING),
                    ctx.NewAtom(take->Child(1)->Pos(), ToString(limit)),
                    ctx))
                .Build()
            .Done();
    }

    TMaybeNode<TExprBase> WriteWrapWithReadWrap(TExprBase node, TExprContext& ctx) {
        auto writeWrap = node.Cast<TYtflowWriteWrap>();
        auto providerWrite = writeWrap.Input();

        auto* ytflowIntegration = GetYtflowIntegration(providerWrite.Ref(), *State_->Types);
        YQL_ENSURE(ytflowIntegration, "Unknown provider write: " << providerWrite.Ref().Content());

        auto writeContent = ytflowIntegration->GetWriteContent(providerWrite.Ref(), ctx);

        auto maybeReadWrap = TMaybeNode<TYtflowReadWrap>(writeContent);
        if (!maybeReadWrap) {
            return node;
        }

        auto type = writeContent->GetTypeAnn();
        if (!type) {
            return node;
        }

        auto output = BuildPassthroughSourceMapOutput(
            maybeReadWrap.Cast(), node.Pos(), ctx);
        if (!output) {
            return {};
        }

        auto newProviderWrite = ytflowIntegration->UpdateWriteContent(
            providerWrite.Ptr(), output, ctx);

        return Build<TYtflowWriteWrap>(ctx, writeWrap.Pos())
            .InitFrom(writeWrap)
            .Input(newProviderWrite)
            .Done();
    }

    TMaybeNode<TExprBase> WriteWrapOverOutput(TExprBase node, TExprContext& ctx) {
        auto writeWrap = node.Cast<TYtflowWriteWrap>();
        auto providerWrite = writeWrap.Input();

        auto* ytflowIntegration = GetYtflowIntegration(providerWrite.Ref(), *State_->Types);
        YQL_ENSURE(ytflowIntegration, "Unknown provider write: " << providerWrite.Ref().Content());

        auto content = ytflowIntegration->GetWriteContent(providerWrite.Ref(), ctx);
        auto maybeOutput = TMaybeNode<TYtflowOutput>(content);
        if (!maybeOutput) {
            return node;
        }

        auto* ytflowOptimization = GetYtflowOptimization(providerWrite.Ref(), *State_->Types);
        YQL_ENSURE(ytflowOptimization, "Unknown provider write: " << providerWrite.Ref().Content());

        auto trimmedWrite = ytflowOptimization->TrimWriteContent(providerWrite.Ptr(), ctx);
        if (!trimmedWrite) {
            return {};
        }

        auto trimmedWriteWrap = Build<TYtflowWriteWrap>(ctx, writeWrap.Pos())
            .InitFrom(writeWrap)
            .Input(std::move(trimmedWrite))
            .Done();

        auto output = maybeOutput.Cast();
        const auto writeWorld = ytflowIntegration->GetWriteWorld(
            trimmedWriteWrap.Input().Ref(), ctx);
        return Build<TYtflowPersistentSink>(ctx, node.Pos())
            .World<TCoSync>()
                .Add({output.Operation().World(), TExprBase(writeWorld)})
                .Build()
            .Output(output)
            .Write(std::move(trimmedWriteWrap))
            .Done();
    }

    TExprNode::TPtr BuildAggregateTimeExtractorMap(
        TExprNode::TPtr input,
        const TString& timeColumn,
        TExprNode::TPtr timeExtractorLambda,
        TPositionHandle pos,
        TExprContext& ctx)
    {
        TSyncMap syncList;
        auto source = BuildOperationSource(input, syncList, ctx, *State_->Types);

        auto lambda = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(column extractor)
                (lambda '(stream)
                    (OrderedFlatMap stream
                        (lambda '(row) (Just
                            (AddMember row column (Unwrap (Apply extractor row)))))))))
            (return factory)
            ))",
            {
                ctx.NewAtom(pos, timeColumn),
                std::move(timeExtractorLambda),
            },
            pos,
            ctx,
            *State_->Types);

        auto map = Build<TYtflowMapBase>(ctx, pos)
            .CallableName(TMaybeNode<TYtflowPersistentSource>(source)
                ? TYtflowSourceMap::CallableName()
                : TYtflowMap::CallableName())
            .World(MakeSyncNodeFromSyncList(syncList, pos, ctx))
            .Sources()
                .Add(std::move(source))
                .Build()
            .Settings()
                .Build()
            .Lambda(std::move(lambda))
            .Done();

        return Build<TYtflowOutput>(ctx, pos)
            .Operation(map)
            .Settings()
                .Build()
            .OutputIndex()
                .Value(0)
                .Build()
            .Done().Ptr();
    }

    TMaybeNode<TExprBase> SessionAggregate(TCoAggregate aggregate, TExprContext& ctx) {
        const auto pos = aggregate.Pos();

        for (const auto& handler : aggregate.Handlers()) {
            if (handler.Ref().ChildrenSize() != 2) {
                ctx.AddError(TIssue(
                    ctx.GetPosition(pos),
                    "DISTINCT is not supported for ytflow SessionWindow"));

                return {};
            }
        }

        auto maybeTraits = ExtractSessionTraits(aggregate, ctx);
        if (!maybeTraits) {
            return {};
        }

        const auto& traits = *maybeTraits;

        auto* rowType = aggregate.Input().Ref().GetTypeAnn()
            ->Cast<TListExprType>()->GetItemType()
            ->Cast<TStructExprType>();

        NHopping::TKeysDescription keys(*rowType, aggregate.Keys(), traits.Column);
        if (keys.GetActualGroupKeys().empty()) {
            ctx.AddError(TIssue(
                ctx.GetPosition(pos),
                "Whole stream session aggregate is not supported yet"));

            return {};
        }

        if (keys.NeedPickle()) {
            ctx.AddError(TIssue(
                ctx.GetPosition(pos),
                "Aggregate with composite key types is not supported yet"));

            return {};
        }

        auto settings = RemoveSetting(aggregate.Settings().Ref(), "session", ctx);
        if (!EnsureValidSettings(*settings, {}, {}, ctx)) {
            return {};
        }

        if (rowType->FindItemType(traits.Column)) {
            ctx.AddError(TIssue(
                ctx.GetPosition(pos),
                TStringBuilder() << "SessionWindow column '" << traits.Column
                    << "' already exists in the input row"));

            return {};
        }

        auto combineRowItems = rowType->GetItems();
        combineRowItems.push_back(ctx.MakeType<TItemExprType>(
            traits.Column,
            ctx.MakeType<TDataExprType>(EDataSlot::Timestamp)));

        auto* combineRowType = ctx.MakeType<TStructExprType>(combineRowItems);

        const auto aggregateLambdas = BuildSessionAggregateLambdas(
            aggregate, keys.GetActualGroupKeys(), traits.Column, ctx);

        const auto* savedPayloadType = InferSessionSavedPayloadType(
            *combineRowType, aggregateLambdas, ctx, *State_->Types);
        if (!savedPayloadType) {
            return {};
        }

        auto sessionCombineLambdas = BuildSessionCombineLambdas(
            pos, *combineRowType, keys, traits, aggregateLambdas, *savedPayloadType, ctx, *State_->Types);

        const auto* savedStateType = BuildSessionSavedStateType(*savedPayloadType, ctx);
        auto updateStateLambda = BuildSessionUpdateStateLambda(
            pos, traits, aggregateLambdas, ctx, *State_->Types);

        auto postprocessLambda = BuildSessionPostprocessLambda(
            pos, traits, aggregateLambdas, ctx, *State_->Types);

        auto mapOutput = BuildAggregateTimeExtractorMap(
            aggregate.Input().Ptr(), traits.Column, traits.TimeExtractor, pos, ctx);

        auto combineRowsMap = BuildSessionCombineMap(
            std::move(mapOutput),
            std::move(sessionCombineLambdas.CombineRowsLambda),
            /*allowSourceMapFuse*/ true,
            pos,
            ctx,
            *State_->Types);
        auto combineStatesMap = BuildSessionCombineMap(
            std::move(combineRowsMap),
            std::move(sessionCombineLambdas.CombineStatesLambda),
            /*allowSourceMapFuse*/ false,
            pos,
            ctx,
            *State_->Types);

        TSyncMap syncList;
        auto source = BuildOperationSource(
            std::move(combineStatesMap), syncList, ctx, *State_->Types);

        auto operation = Build<TYtflowSessionAggregate>(ctx, pos)
            .World(MakeSyncNodeFromSyncList(syncList, pos, ctx))
            .Sources()
                .Add(std::move(source))
                .Build()
            .Settings()
                .Build()
            .Keys(MakeAtomList(pos, keys.GetActualGroupKeys(), ctx))
            .UpdateStateLambda(std::move(updateStateLambda))
            .PostprocessLambda(std::move(postprocessLambda))
            .SavedStateType(ExpandType(pos, *savedStateType, ctx))
            .Done();

        return Build<TYtflowOutput>(ctx, pos)
            .Operation(operation)
            .Settings()
                .Build()
            .OutputIndex()
                .Value(0)
                .Build()
            .Done();
    }

    TMaybeNode<TExprBase> Aggregate(TExprBase node, TExprContext& ctx) {
        auto aggregate = node.Cast<TCoAggregate>();
        auto input = aggregate.Input();

        auto inputType = input.Ref().GetTypeAnn();
        if (!inputType) {
            return node;
        }

        if (inputType->GetKind() != ETypeAnnotationKind::List) {
            return node;
        }

        auto* inputItemType = inputType->Cast<TListExprType>()->GetItemType();
        if (inputItemType->GetKind() != ETypeAnnotationKind::Struct) {
            return node;
        }

        const auto outputType = aggregate.Ref().GetTypeAnn();
        if (!outputType) {
            return node;
        }

        if (!EnsureListOfStructs(aggregate.Pos(), *outputType, ctx)) {
            return {};
        }

        if (!IsYtflowProviderInput(input.Ref())) {
            return node;
        }

        if (GetSetting(aggregate.Settings().Ref(), "session")) {
            return SessionAggregate(aggregate, ctx);
        }

        const auto maxSetSize = State_->Configuration->DistinctAggregationMaxSetSize.Get();
        YQL_ENSURE(maxSetSize, "Ytflow.DistinctAggregationMaxSetSize pragma is not set");

        aggregate = WrapYtflowDistinctAggregates(
            aggregate,
            ctx,
            *State_->Types,
            *maxSetSize);

        auto maybeHopTraits = NHopping::ExtractHopTraits(
            aggregate,
            ctx,
            /*analyticsMode*/ false);

        if (!maybeHopTraits.Defined()) {
            return {};
        }

        auto hopTraits = maybeHopTraits.GetRef();

        auto hopSetting = GetSetting(aggregate.Settings().Ref(), "hopping");
        if (!NHopping::IsLegacyHopping(hopSetting)) {
            ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TStringBuilder()
                << "Aggregate with new style hopping is not supported"));

            return {};
        }

        auto settings = RemoveSetting(aggregate.Settings().Ref(), "hopping", ctx);
        if (!EnsureValidSettings(*settings, {}, {}, ctx)) {
            return {};
        }

        auto* inputStructItemType = inputItemType->Cast<TStructExprType>();

        NHopping::TKeysDescription keysDescription(
            *inputStructItemType,
            aggregate.Keys(),
            hopTraits.Column);

        if (keysDescription.NeedPickle()) {
            ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TStringBuilder()
                << "Aggregate with composite key types is not supported yet"));

            return {};
        }

        auto keyExtractorLambda = keysDescription.GetKeySelector(
            ctx, node.Pos(), inputStructItemType);

        auto timeExtractorLambda = NHopping::BuildTimeExtractor(hopTraits.Traits, ctx);

        auto initLambda = NHopping::BuildInitHopLambda(aggregate, ctx);
        auto updateLambda = NHopping::BuildUpdateHopLambda(aggregate, ctx);
        auto saveLambda = NHopping::BuildSaveHopLambda(aggregate, ctx);
        auto loadLambda = NHopping::BuildLoadHopLambda(aggregate, ctx);
        auto mergeLambda = NHopping::BuildMergeHopLambda(aggregate, ctx);
        auto finishLambda = NHopping::BuildFinishHopLambda(
            aggregate,
            keysDescription.GetActualGroupKeys(),
            hopTraits.Column,
            ctx);

        const TTypeAnnotationNode* combinePayloadType = nullptr;
        const TTypeAnnotationNode* combineSavedStateType = nullptr;

        {
            auto initLambdaClone = ctx.CopyLambdaWithTypes(*initLambda);

            if (!UpdateLambdaAllArgumentsTypes(initLambdaClone, {inputStructItemType}, ctx)) {
                return {};
            }

            if (!InstantAnnotateTypes(
                initLambdaClone,
                ctx,
                /*wholeProgram*/ false,
                *State_->Types
            )) {
                return {};
            }

            if (!initLambdaClone->GetTypeAnn()) {
                return {};
            }

            combinePayloadType = initLambdaClone->GetTypeAnn();

            auto saveLambdaClone = ctx.CopyLambdaWithTypes(*saveLambda);

            if (!UpdateLambdaAllArgumentsTypes(
                saveLambdaClone,
                {combinePayloadType},
                ctx
            )) {
                return {};
            }

            if (!InstantAnnotateTypes(
                saveLambdaClone,
                ctx,
                /*wholeProgram*/ false,
                *State_->Types
            )) {
                return {};
            }

            if (!saveLambdaClone->GetTypeAnn()) {
                return {};
            }

            auto combineStateItemTypes = TVector<const TTypeAnnotationNode*>{
                ctx.MakeType<TDataExprType>(EDataSlot::Timestamp),
                saveLambdaClone->GetTypeAnn()
            };

            combineSavedStateType = ctx.MakeType<TListExprType>(
                ctx.MakeType<TTupleExprType>(combineStateItemTypes));
        }

        const auto combineOutput = BuildAggregateCombineOutput(
            node.Pos(),
            keysDescription.GetKeysList(ctx, node.Pos()),
            *inputStructItemType,
            *combineSavedStateType,
            ctx);

        auto combineByKeyLambda = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(
                    combineKeyType
                    combinePayloadType
                    buildCombineOutputLambda
                    saveLambda)
                (lambda '(stream keyExtractorLambda updateInnerStateLambda) (block '(
                    (let innerDictType (DictType
                        (DataType 'Timestamp)
                        combinePayloadType))
                    (let stateStream (Map
                        (YtflowChunkedForwardList stream)
                        (lambda '(list) (Fold
                            list
                            (block '(
                                (let innerLinearStateType (TypeOf
                                    (ToDynamicLinear (ToMutDict
                                    (Dict innerDictType)
                                    (DependsOn list)))))
                                (let outerDict (Dict (DictType
                                    combineKeyType
                                    innerLinearStateType)))
                                (let outerLinearState (ToMutDict
                                    outerDict (DependsOn list)))
                                (return (ToDynamicLinear outerLinearState))))
                            (lambda '(item state) (block '(
                                (let outerLinearState (FromDynamicLinear state))
                                (let key (Apply keyExtractorLambda item))
                                (let outerLookupResult (MutDictLookup
                                    outerLinearState key))
                                (let outerLinearState (Nth outerLookupResult '0))
                                (let optionalInnerLinearState
                                    (Nth outerLookupResult '1))
                                (let innerLinearState (If
                                    (Exists optionalInnerLinearState)
                                    (Unwrap optionalInnerLinearState)
                                    (ToDynamicLinear (ToMutDict
                                        (Dict innerDictType)
                                        (DependsOn item)))))
                                (let innerLinearState (Apply
                                    updateInnerStateLambda item innerLinearState))
                                (let outerLinearState (MutDictUpsert
                                    outerLinearState key innerLinearState))
                                (return (ToDynamicLinear outerLinearState)))))))))
                    (return (FlatMap
                        stateStream
                        (lambda '(item) (FlatMap
                            (DictItems (FromMutDict (FromDynamicLinear item)))
                            (lambda '(outerDictItem) (block '(
                                (let key (Nth outerDictItem '0))
                                (let innerDict (Nth outerDictItem '1))
                                (let savedInnerDict (Map
                                    (DictItems (FromMutDict (FromDynamicLinear innerDict)))
                                    (lambda '(innerDictItem) (block '(
                                        (let hopFrameStartTime (Nth innerDictItem '0))
                                        (let hopFrameState (Nth innerDictItem '1))
                                        (return '(
                                            hopFrameStartTime
                                            (Apply saveLambda hopFrameState))))))))
                                (let combineOutput (Apply
                                    buildCombineOutputLambda key savedInnerDict))
                                (return (AsList combineOutput))))))))))))))
            (return factory)
            ))",
            {
                ExpandType(node.Pos(), *combineOutput.KeyType, ctx),
                ExpandType(node.Pos(), *combinePayloadType, ctx),
                combineOutput.Lambda,
                saveLambda,
            },
            node.Pos(),
            ctx,
            *State_->Types);

        auto updateRawInnerStateLambda = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(
                    column
                    hop
                    hopFrameCount
                    initLambda
                    updateLambda)
                (lambda '(item innerLinearState) (block '(
                    (let time (Member item column))
                    (let hopStartTime (Unwrap (Sub
                        time
                        (SafeCast
                            (Unwrap (Mod
                                (BitCast time 'Int64)
                                (BitCast (Interval hop) 'Int64)))
                            (DataType 'Interval)))))
                    (let hopFrameIndexList (ListFromRange
                        (Int64 '0) (Int64 hopFrameCount) (Int64 '1)))
                    (let updatedState (Fold
                        hopFrameIndexList
                        '(item innerLinearState hopStartTime)
                        (lambda '(hopFrameIndex state) (block '(
                            (let item (Nth state '0))
                            (let innerLinearState (FromDynamicLinear
                                (Nth state '1)))
                            (let hopFrameStartTime (Nth state '2))
                            (let innerLookupResult (MutDictLookup
                                innerLinearState hopFrameStartTime))
                            (let innerLinearState (Nth innerLookupResult '0))
                            (let optionalHopFrameState
                                (Nth innerLookupResult '1))
                            (let hopFrameState (If
                                (Exists optionalHopFrameState)
                                (Apply updateLambda item
                                    (Unwrap optionalHopFrameState))
                                (Apply initLambda item)))
                            (let updatedInnerLinearState (ToDynamicLinear
                                (MutDictUpsert
                                    innerLinearState
                                    hopFrameStartTime
                                    hopFrameState)))
                            (let updatedHopFrameStartTime (Unwrap (Sub
                                hopFrameStartTime (Interval hop))))
                            (return '(
                                item
                                updatedInnerLinearState
                                updatedHopFrameStartTime)))))))
                    (return (Nth updatedState '1)))))))
            (return factory)
            ))",
            {
                ctx.NewAtom(node.Pos(), hopTraits.Column),
                ctx.NewAtom(node.Pos(), ToString(hopTraits.Hop)),
                ctx.NewAtom(node.Pos(), ToString(hopTraits.Interval / hopTraits.Hop)),
                initLambda,
                updateLambda,
            },
            node.Pos(),
            ctx,
            *State_->Types);

        auto updateCombinedInnerStateLambda = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(
                    combinedStateField
                    loadLambda
                    mergeLambda)
                (lambda '(item innerLinearState) (Fold
                    (Member item combinedStateField)
                    innerLinearState
                    (lambda '(combinedStateItem state) (block '(
                        (let innerLinearState (FromDynamicLinear state))
                        (let hopFrameStartTime (Nth combinedStateItem '0))
                        (let hopFrameCombinedState (Apply loadLambda
                            (Nth combinedStateItem '1)))
                        (let lookupResult (MutDictLookup
                            innerLinearState hopFrameStartTime))
                        (let innerLinearState (Nth lookupResult '0))
                        (let optionalHopFrameState (Nth lookupResult '1))
                        (let hopFrameState (If
                            (Exists optionalHopFrameState)
                            (Apply
                                mergeLambda
                                hopFrameCombinedState
                                (Unwrap optionalHopFrameState))
                            hopFrameCombinedState))
                        (return (ToDynamicLinear (MutDictUpsert
                            innerLinearState
                            hopFrameStartTime
                            hopFrameState))))))))))
            (return factory)
            ))",
            {
                ctx.NewAtom(node.Pos(), YTFLOW_COMBINED_STATE_FIELD),
                loadLambda,
                mergeLambda,
            },
            node.Pos(),
            ctx,
            *State_->Types);

        auto buildCombineLambda = [&](TExprNode::TPtr extractor, TExprNode::TPtr updater) {
            auto combineByKeyLambdaCopy = ctx.DeepCopyLambda(*combineByKeyLambda);

            return BuildLambdaFromSExprFactory(
                R"((
                (let factory (lambda '(
                        combineByKeyLambda
                        keyExtractorLambda
                        updateInnerStateLambda)
                    (lambda '(stream) (Apply
                        combineByKeyLambda
                        stream
                        keyExtractorLambda
                        updateInnerStateLambda))))
                (return factory)
                ))",
                {
                    std::move(combineByKeyLambdaCopy),
                    std::move(extractor),
                    std::move(updater),
                },
                node.Pos(),
                ctx,
                *State_->Types);
        };

        // NOTE: combineLambda gets following items:
        //   * stream of original items
        // and produces:
        //   * stream of key + aggregationState
        auto combineLambda = buildCombineLambda(
            keyExtractorLambda, updateRawInnerStateLambda);

        auto combinedStateKeyExtractorLambda = keysDescription.GetKeySelector(
            ctx, node.Pos(), combineOutput.RowType);

        // NOTE: combineStatesLambda gets following items:
        //   * stream of key + aggregationState
        // and produces:
        //   * stream of key + aggregationState
        auto combineStatesLambda = buildCombineLambda(
            combinedStateKeyExtractorLambda, updateCombinedInnerStateLambda);

        // build pre map with combine & hopTraits.Column evaluation
        TExprNode::TPtr combineMapOutput;

        {
            auto timeExtractorMapOutput = BuildAggregateTimeExtractorMap(
                input.Ptr(), hopTraits.Column, std::move(timeExtractorLambda), node.Pos(), ctx);

            TSyncMap combineMapSyncList;
            auto combineMapSource = BuildOperationSource(
                timeExtractorMapOutput, combineMapSyncList, ctx, *State_->Types);

            auto combineMap = Build<TYtflowTransformMap>(ctx, node.Pos())
                .World(MakeSyncNodeFromSyncList(combineMapSyncList, node.Pos(), ctx))
                .Sources()
                    .Add(std::move(combineMapSource))
                    .Build()
                .Settings()
                    .Add<TCoNameValueTuple>()
                        .Name()
                            .Value(SHUFFLE_BY_MESSAGE_ID_SETTING)
                            .Build()
                        .Build()
                    .Add<TCoNameValueTuple>()
                        .Name()
                            .Value(ALLOW_SOURCE_MAP_FUSE_SETTING)
                            .Build()
                        .Build()
                    .Build()
                .Lambda(TCoLambda(combineLambda))
                .GroupByColumns()
                    .Build()
                .Done();

            combineMapOutput = Build<TYtflowOutput>(ctx, node.Pos())
                .Operation(combineMap)
                .Settings()
                    .Build()
                .OutputIndex()
                    .Value(0)
                    .Build()
                .Done().Ptr();
        }

        TExprNode::TPtr combineStatesMapOutput;

        {
            TSyncMap combineStatesMapSyncList;
            auto combineStatesMapSource = BuildOperationSource(
                combineMapOutput, combineStatesMapSyncList, ctx, *State_->Types);

            auto combineStatesMap = Build<TYtflowTransformMap>(ctx, node.Pos())
                .World(MakeSyncNodeFromSyncList(combineStatesMapSyncList, node.Pos(), ctx))
                .Sources()
                    .Add(std::move(combineStatesMapSource))
                    .Build()
                .Settings()
                    .Add<TCoNameValueTuple>()
                        .Name()
                            .Value(SHUFFLE_BY_MESSAGE_ID_SETTING)
                            .Build()
                        .Build()
                    .Build()
                .Lambda(TCoLambda(combineStatesLambda))
                .GroupByColumns()
                    .Build()
                .Done();

            combineStatesMapOutput = Build<TYtflowOutput>(ctx, node.Pos())
                .Operation(combineStatesMap)
                .Settings()
                    .Build()
                .OutputIndex()
                    .Value(0)
                    .Build()
                .Done().Ptr();
        }

        // NOTE: updateStateLambda gets following items:
        //   * stream of key + aggregationState
        //   * old aggregation state (List<Tuple<hop_start_time, hop_aggregation_state>>)
        //   * input event watermark
        // and produces:
        //   * new aggregation state with same schema
        //   * list of tuples (event timestamp, trigger timestamp) trigger timestamps for newly added timers

        auto updateStateLambda = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(
                    timerDelay
                    combinedStateField
                    loadLambda
                    mergeLambda
                    saveLambda)
                (lambda '(stream savedState inputWatermark) (block '(
                    (let compositeStateStream (Condense
                        stream
                        (block '(
                            (let loadedState (Map savedState (lambda '(item) '(
                                (Nth item '0) (Apply loadLambda (Nth item '1))))))
                            (let linearState (ToMutDict
                                (ToDict
                                    loadedState
                                    (lambda '(item) (Nth item '0))
                                    (lambda '(item) (Nth item '1))
                                    '('Hashed 'One))
                                (DependsOn stream)
                                (DependsOn savedState)))
                            (let linearState (ToDynamicLinear linearState))
                            (let emptyList (List (ListType (TupleType
                                (DataType 'Timestamp)
                                (DataType 'Timestamp)))))
                            (return '(linearState emptyList))))
                        (lambda '(item compositeState) (Bool 'false))
                        (lambda '(item compositeState) (Fold
                            (OrderedFilter
                                (Member item combinedStateField)
                                (lambda '(combinedStateItem) (Greater
                                    (Unwrap (Add
                                        (Nth combinedStateItem '0)
                                        (Interval timerDelay)))
                                    inputWatermark)))
                            compositeState
                            (lambda '(combinedStateItem compositeState) (block '(
                                (let linearState (FromDynamicLinear
                                    (Nth compositeState '0)))
                                (let timerTimestamps (Nth compositeState '1))
                                (let hopFrameStartTime (Nth combinedStateItem '0))
                                (let hopFrameCombinedState (Apply loadLambda
                                    (Nth combinedStateItem '1)))
                                (let lookupResult (MutDictLookup
                                    linearState hopFrameStartTime))
                                (let linearState (Nth lookupResult '0))
                                (let optionalHopFrameState (Nth lookupResult '1))
                                (let hopFrameState (If
                                    (Exists optionalHopFrameState)
                                    (Apply
                                        mergeLambda
                                        hopFrameCombinedState
                                        (Unwrap optionalHopFrameState))
                                    hopFrameCombinedState))
                                (let updatedLinearState (ToDynamicLinear (MutDictUpsert
                                    linearState hopFrameStartTime hopFrameState)))
                                (let updatedTimerTimestamps (If
                                    (Exists optionalHopFrameState)
                                    timerTimestamps
                                    (Append
                                        timerTimestamps
                                        '(
                                            (Unwrap (Add
                                                hopFrameStartTime
                                                (Interval timerDelay)))
                                            hopFrameStartTime))))
                                (return '(
                                    updatedLinearState updatedTimerTimestamps)))))))))
                    (let compositeState (Unwrap (ToOptional (ForwardList
                        compositeStateStream))))
                    (let linearState (Nth compositeState '0))
                    (let timerTimestamps (Nth compositeState '1))
                    (let state (DictItems (FromMutDict (FromDynamicLinear linearState))))
                    (let newSavedState (Map state (lambda '(item) '(
                        (Nth item '0) (Apply saveLambda (Nth item '1))))))
                    (return '(newSavedState timerTimestamps)))))))
            (return factory)
            )
        )", {
            ctx.NewAtom(node.Pos(), ToString(hopTraits.Interval + hopTraits.Delay)),
            ctx.NewAtom(node.Pos(), YTFLOW_COMBINED_STATE_FIELD),
            loadLambda,
            mergeLambda,
            saveLambda,
        }, node.Pos(), ctx, *State_->Types);

        // NOTE: postprocessLambda gets following items:
        //   * key
        //   * aggregation state (List<Tuple<hop_start_time, hop_aggregation_state>>)
        //   * max_hop_start_time (for window close)
        // and produces tuple of:
        //   * stream with triggered postprocessed frames (stream allows for further composition)
        //   * list with remaining frames
        //   * flag whether state should be removed
        //   * new timers (hopping does not rearm timers during postprocessing).

        auto postprocessLambda = BuildLambdaFromSExprFactory(
            R"((
            (let factory (lambda '(
                    interval
                    loadLambda
                    finishLambda)
                (lambda '(key savedState maxHopStartTime) (block '(
                    (let triggeredFrames (OrderedFilter
                        savedState
                        (lambda '(item) (LessOrEqual (Nth item '0) maxHopStartTime))))
                    (let remainingFrames (OrderedFilter
                        savedState
                        (lambda '(item) (Greater (Nth item '0) maxHopStartTime))))
                    (let postprocessedFrames (Map
                        triggeredFrames
                        (lambda '(item) (block '(
                            (let state (Apply loadLambda (Nth item '1)))
                            (let time (Nth item '0))
                            (let time (Add time (Interval interval)))
                            (let finalItem (Apply finishLambda key state time))
                            (return finalItem))))))
                    (return '(
                        (Iterator postprocessedFrames)
                        remainingFrames
                        (Not (HasItems remainingFrames))
                        (List (ListType (TupleType (DataType 'Timestamp) (DataType 'Timestamp)))))))))))
            (return factory)
            ))",
            {
                ctx.NewAtom(node.Pos(), ToString(hopTraits.Interval)),
                loadLambda,
                finishLambda,
            },
            node.Pos(),
            ctx,
            *State_->Types);

        TSyncMap syncList;
        auto source = BuildOperationSource(
            combineStatesMapOutput, syncList, ctx, *State_->Types);

        auto hoppingAggregate = Build<TYtflowHoppingAggregate>(ctx, node.Pos())
            .World(MakeSyncNodeFromSyncList(syncList, node.Pos(), ctx))
            .Sources()
                .Add(std::move(source))
                .Build()
            .Settings()
                .Build()
            .Keys(
                MakeAtomList(node.Pos(), keysDescription.GetActualGroupKeys(), ctx))
            .UpdateStateLambda(std::move(updateStateLambda))
            .PostprocessLambda(std::move(postprocessLambda))
            .Hop()
                .Value(hopTraits.Hop)
                .Build()
            .Interval()
                .Value(hopTraits.Interval)
                .Build()
            .Delay()
                .Value(hopTraits.Delay)
                .Build()
            .SavedStateType(ExpandType(node.Pos(), *combineSavedStateType, ctx))
            .Done();

        auto output = Build<TYtflowOutput>(ctx, node.Pos())
            .Operation(hoppingAggregate.Ptr())
            .Settings()
                .Build()
            .OutputIndex()
                .Value(0)
                .Build()
            .Done();

        return output;
    }

private:
    TYtflowState::TPtr State_;
};


THolder<IGraphTransformer> CreateYtflowPhysicalOptProposalTransformer(TYtflowState::TPtr state) {
    return MakeHolder<TYtflowPhysicalOptProposalTransformer>(std::move(state));
}

} // namespace NYql
