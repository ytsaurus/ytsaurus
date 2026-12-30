#include "yql_ytflow_lambda_utils.h"

#include <yql/essentials/ast/yql_ast.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>

namespace NYql {

TExprNode::TPtr BuildLambdaFromSExprFactory(
    TStringBuf factorySExpr,
    TExprNode::TListType dependencies,
    TPositionHandle pos,
    TExprContext& ctx,
    TTypeAnnotationContext& types)
{
    auto factoryAst = ParseAst(factorySExpr);
    YQL_ENSURE(factoryAst.IsOk(), << factoryAst.Issues.ToString());

    TExprNode::TPtr factory;
    YQL_ENSURE(CompileExpr(*factoryAst.Root, factory, ctx, nullptr, nullptr));

    dependencies.insert(dependencies.begin(), std::move(factory));
    auto factoryApply = ctx.NewCallable(pos, "Apply", std::move(dependencies));

    TExprNode::TPtr lambda;
    ctx.Step.Repeat(TExprStep::ExpandApplyForLambdas);
    YQL_ENSURE(
        ExpandApplyNoRepeat(factoryApply, lambda, ctx, types) == IGraphTransformer::TStatus::Ok
    );
    YQL_ENSURE(lambda->IsLambda());
    return lambda;
}

} // namespace NYql
