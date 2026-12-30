#include "yql_ytflow_operation_optimization.h"
#include "yql_ytflow_lambda_utils.h"

#include <type_traits>


namespace NYql {

using namespace NNodes;


namespace {

TCoLambda PreserveOutputEventTimestamp(
    const TCoLambda& lambda,
    TTypeAnnotationContext& types,
    TExprContext& ctx)
{
    return TCoLambda(BuildLambdaFromSExprFactory(
        R"((
        (let factory (lambda '(mapLambda)
            (lambda '(stream)
                (OrderedFlatMap stream
                    (lambda '(item) (block '(
                        (let inputRow (Nth item '0))
                        (let eventTimestamp (Nth item '1))
                        (let rows (Apply mapLambda (Iterator (AsList inputRow))))
                        (return (OrderedMap rows
                            (lambda '(row) '(row eventTimestamp))))
                    )))))))
        (return factory)
        ))",
        {lambda.Ptr()},
        lambda.Pos(),
        ctx,
        types));
}

class TMapOperationOptimization final : public IYtflowOperationOptimization {
public:
    TYtflowOpBase ApplyLambda(
        const TYtflowOpBase& operation,
        const TCoLambda& lambda,
        TTypeAnnotationContext& /*types*/,
        TExprContext& ctx) const override
    {
        const auto original = operation.Cast<TYtflowMapBase>().Lambda();
        auto composed = Build<TCoLambda>(ctx, original.Pos())
            .Args({"stream"})
            .Body<TExprApplier>()
                .Apply(lambda)
                .With<TExprApplier>(0)
                    .Apply(original)
                    .With(0, "stream")
                    .Build()
                .Build()
            .Done();

        return TYtflowOpBase(ctx.ChangeChild(
            operation.Ref(),
            TYtflowMapBase::idx_Lambda,
            composed.Ptr()));
    }
};

template <class TAggregate>
class TAggregateOperationOptimization final : public IYtflowOperationOptimization {
public:
    TYtflowOpBase ApplyLambda(
        const TYtflowOpBase& operation,
        const TCoLambda& lambda,
        TTypeAnnotationContext& types,
        TExprContext& ctx) const override
    {
        const TCoLambda original = operation.Cast<TAggregate>().PostprocessLambda();
        auto outputLambda = lambda;
        if constexpr (std::is_same_v<TAggregate, TYtflowSessionAggregate>) {
            outputLambda = PreserveOutputEventTimestamp(lambda, types, ctx);
        }

        auto transformResult = Build<TCoLambda>(ctx, original.Pos())
            .Args({"result"})
            .Body<TExprList>()
                .Add<TExprApplier>()
                    .Apply(outputLambda)
                    .With<TCoNth>(0)
                        .Tuple("result")
                        .Index()
                            .Value(0)
                            .Build()
                        .Build()
                    .Build()
                .Add<TCoNth>()
                    .Tuple("result")
                    .Index()
                        .Value(1)
                        .Build()
                    .Build()
                .Add<TCoNth>()
                    .Tuple("result")
                    .Index()
                        .Value(2)
                        .Build()
                    .Build()
                .Add<TCoNth>()
                    .Tuple("result")
                    .Index()
                        .Value(3)
                        .Build()
                    .Build()
                .Build()
            .Done();

        auto composed = Build<TCoLambda>(ctx, original.Pos())
            .Args({"key", "state", "inputTime"})
            .Body<TExprApplier>()
                .Apply(transformResult)
                .With<TExprApplier>(0)
                    .Apply(original)
                    .With(0, "key")
                    .With(1, "state")
                    .With(2, "inputTime")
                    .Build()
                .Build()
            .Done();

        return TYtflowOpBase(ctx.ChangeChild(
            operation.Ref(),
            TAggregate::idx_PostprocessLambda,
            composed.Ptr()));
    }
};

} // namespace

const IYtflowOperationOptimization* GetYtflowOperationOptimization(const TYtflowOpBase& operation)
{
    if (operation.Maybe<TYtflowMapBase>()) {
        static const TMapOperationOptimization Optimization;
        return &Optimization;
    }

    if (operation.Maybe<TYtflowHoppingAggregate>()) {
        static const TAggregateOperationOptimization<TYtflowHoppingAggregate> Optimization;
        return &Optimization;
    }

    if (operation.Maybe<TYtflowSessionAggregate>()) {
        static const TAggregateOperationOptimization<TYtflowSessionAggregate> Optimization;
        return &Optimization;
    }

    return nullptr;
}

} // namespace NYql
