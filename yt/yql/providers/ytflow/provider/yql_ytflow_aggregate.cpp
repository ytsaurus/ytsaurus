#include "yql_ytflow_aggregate.h"
#include "yql_ytflow_utils.h"

#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <util/string/cast.h>


namespace NYql {

using namespace NNodes;


namespace {

TExprNode::TPtr BuildDistinctTraits(
    const TCoAggregationTraits& trait,
    const TCoAtom& distinctName,
    const TStructExprType& rowType,
    ui32 handlerIndex,
    ui64 maxSetSize,
    TExprContext& ctx,
    TTypeAnnotationContext& types)
{
    const auto pos = trait.Pos();
    const auto* valueType = rowType.FindItemType(distinctName.Value());
    YQL_ENSURE(valueType,
        "DISTINCT column '" << distinctName.Value() << "' is missing from aggregate input row type");

    const auto initValue = Build<TCoArgument>(ctx, pos)
        .Name("value")
        .Done();
    const auto updateValue = Build<TCoArgument>(ctx, pos)
        .Name("value")
        .Done();
    const auto state = Build<TCoArgument>(ctx, pos)
        .Name("state")
        .Done();
    const auto handlerIndexCallable = Build<TCoUint32>(ctx, pos)
        .Literal()
            .Build(ToString(handlerIndex))
        .Done();

    const auto castedInitValue = Build<TCoSafeCast>(ctx, pos)
        .Value(initValue)
        .Type(trait.ItemType())
        .Done();

    TExprNode::TListType initArgs{
        trait.InitHandler().Ptr(),
        castedInitValue.Ptr(),
    };

    if (trait.InitHandler().Args().Size() == 2) {
        initArgs.push_back(handlerIndexCallable.Ptr());
    }

    const auto init = Build<TCoLambda>(ctx, pos)
        .Args({initValue})
        .Body(ctx.NewCallable(pos, "Apply", std::move(initArgs)))
        .Done();

    const auto castedUpdateValue = Build<TCoSafeCast>(ctx, pos)
        .Value(updateValue)
        .Type(trait.ItemType())
        .Done();

    TExprNode::TListType updateArgs{
        trait.UpdateHandler().Ptr(),
        castedUpdateValue.Ptr(),
        state.Ptr(),
    };

    if (trait.UpdateHandler().Args().Size() == 3) {
        updateArgs.push_back(handlerIndexCallable.Ptr());
    }

    const auto update = Build<TCoLambda>(ctx, pos)
        .Args({updateValue, state})
        .Body(ctx.NewCallable(pos, "Apply", std::move(updateArgs)))
        .Done();

    const auto* itemType = ctx.MakeType<TStructExprType>(TVector<const TItemExprType*>{
        ctx.MakeType<TItemExprType>(distinctName.Value(), valueType),
    });

    // Each handler owns its set, even when other handlers use the same distinct column.
    // Saved keys own an immutable snapshot; loading creates a fresh mutable set.
    return BuildExprFromSExprFactory(
        R"((
        (let factory (lambda '(
                itemType
                valueType
                column
                handlerIndex
                maxSetSize
                init
                update
                save
                load
                finish
                defaultValue)
            (block '(
                (let checkSize (lambda '(seen) (block '(
                    (let info (MutDictLength seen))
                    (return (Ensure
                        (Nth info '0)
                        (LessOrEqual (Nth info '1) maxSetSize)
                        (Concat
                            (String '"Ytflow.DistinctAggregationMaxSetSize limit exceeded: ")
                            (ToString maxSetSize))))))))
                (let updateValue (lambda '(value state) (block '(
                    (let lookup (MutDictContains
                        (FromDynamicLinear (Nth state '0))
                        value))
                    (let seen (Nth lookup '0))
                    (return (If
                        (Nth lookup '1)
                        '(
                            (ToDynamicLinear seen)
                            (Nth state '1))
                        '(
                            (ToDynamicLinear (Apply checkSize (MutDictInsert seen value (Void))))
                            (Apply update value (Nth state '1)))))))))
                (return (AggregationTraits
                    itemType
                    (lambda '(row) (block '(
                        (let value (Member row column))
                        (let seen (ToMutDict
                            (Dict (DictType valueType (VoidType)))
                            (DependsOn row)
                            (DependsOn handlerIndex)))
                        (return '(
                            (ToDynamicLinear (Apply checkSize (MutDictInsert seen value (Void))))
                            (Apply init value))))))
                    (lambda '(row state) (Apply
                        updateValue
                        (Member row column)
                        state))
                    (lambda '(state) '(
                        (DictKeys (FromMutDict (FromDynamicLinear (Nth state '0))))
                        (Apply save (Nth state '1))))
                    (lambda '(saved) '(
                        (ToDynamicLinear (Apply checkSize (ToMutDict
                            (ToDict
                                (Nth saved '0)
                                (lambda '(value) value)
                                (lambda '(value) (Void))
                                '('Hashed 'One))
                            (DependsOn saved)
                            (DependsOn handlerIndex))))
                        (Apply load (Nth saved '1))))
                    (lambda '(left right) (block '(
                        (let leftInfo (MutDictLength (FromDynamicLinear (Nth left '0))))
                        (let rightInfo (MutDictLength (FromDynamicLinear (Nth right '0))))
                        (let left '(
                            (ToDynamicLinear (Nth leftInfo '0))
                            (Nth left '1)))
                        (let right '(
                            (ToDynamicLinear (Nth rightInfo '0))
                            (Nth right '1)))
                        (let ordered (If
                            (GreaterOrEqual (Nth leftInfo '1) (Nth rightInfo '1))
                            '(left right)
                            '(right left)))
                        (let base (Nth ordered '0))
                        (let other (Nth ordered '1))
                        (let values (DictKeys (FromMutDict (FromDynamicLinear (Nth other '0)))))
                        (return (Fold values base updateValue)))))
                    (lambda '(state) (Seq
                        (FromMutDict (FromDynamicLinear (Nth state '0)))
                        (Apply finish (Nth state '1))))
                    defaultValue))))))
        (return factory)
        ))",
        {
            ExpandType(pos, *itemType, ctx),
            ExpandType(pos, *valueType, ctx),
            distinctName.Ptr(),
            handlerIndexCallable.Ptr(),
            Build<TCoUint64>(ctx, pos)
                .Literal()
                    .Build(ToString(maxSetSize))
                .Done()
                .Ptr(),
            init.Ptr(),
            update.Ptr(),
            trait.SaveHandler().Ptr(),
            trait.LoadHandler().Ptr(),
            trait.FinishHandler().Ptr(),
            trait.DefVal().Ptr(),
        },
        pos,
        ctx,
        types);
}

} // namespace

TCoAggregate WrapYtflowDistinctAggregates(
    TCoAggregate aggregate,
    TExprContext& ctx,
    TTypeAnnotationContext& types,
    ui64 maxSetSize)
{
    const auto* rowType = aggregate.Input().Ref().GetTypeAnn()
        ->Cast<TListExprType>()->GetItemType()
        ->Cast<TStructExprType>();

    auto handlers = aggregate.Handlers().Ref().ChildrenList();
    bool changed = false;
    for (ui32 index = 0; index < handlers.size(); ++index) {
        const auto handler = TCoAggregateTuple(handlers[index]);
        if (const auto distinct = handler.DistinctName()) {
            auto trait = BuildDistinctTraits(
                handler.Trait().Cast<TCoAggregationTraits>(),
                distinct.Cast(),
                *rowType,
                index,
                maxSetSize,
                ctx,
                types);

            handlers[index] = Build<TCoAggregateTuple>(ctx, handler.Pos())
                .ColumnName(handler.ColumnName())
                .Trait(std::move(trait))
                .Done()
                .Ptr();

            changed = true;
        }
    }

    if (!changed) {
        return aggregate;
    }

    return Build<TCoAggregate>(ctx, aggregate.Pos())
        .InitFrom(aggregate)
        .Handlers(ctx.NewList(aggregate.Handlers().Pos(), std::move(handlers)))
        .Done();
}

} // namespace NYql
