#include "yql_ytflow_operation_optimization.h"


namespace NYql {

using namespace NNodes;


namespace {

class TMapOperationOptimization final : public IYtflowOperationOptimization {
public:
    TYtflowOpBase ApplyLambda(
        const TYtflowOpBase& operation,
        const TCoLambda& lambda,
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

class THoppingAggregateOperationOptimization final : public IYtflowOperationOptimization {
public:
    TYtflowOpBase ApplyLambda(
        const TYtflowOpBase& operation,
        const TCoLambda& lambda,
        TExprContext& ctx) const override
    {
        const auto original = operation.Cast<TYtflowHoppingAggregate>().PostprocessLambda();
        auto transformResult = Build<TCoLambda>(ctx, original.Pos())
            .Args({"result"})
            .Body<TExprList>()
                .Add<TExprApplier>()
                    .Apply(lambda)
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
                .Build()
            .Done();

        auto composed = Build<TCoLambda>(ctx, original.Pos())
            .Args({"key", "state", "maxHopStartTime"})
            .Body<TExprApplier>()
                .Apply(transformResult)
                .With<TExprApplier>(0)
                    .Apply(original)
                    .With(0, "key")
                    .With(1, "state")
                    .With(2, "maxHopStartTime")
                    .Build()
                .Build()
            .Done();

        return TYtflowOpBase(ctx.ChangeChild(
            operation.Ref(),
            TYtflowHoppingAggregate::idx_PostprocessLambda,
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
        static const THoppingAggregateOperationOptimization Optimization;
        return &Optimization;
    }

    return nullptr;
}

} // namespace NYql
