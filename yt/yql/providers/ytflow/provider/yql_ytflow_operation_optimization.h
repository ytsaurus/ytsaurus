#pragma once

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>


namespace NYql {

struct IYtflowOperationOptimization
{
    virtual ~IYtflowOperationOptimization() = default;

    virtual NNodes::TYtflowOpBase ApplyLambda(
        const NNodes::TYtflowOpBase& operation,
        const NNodes::TCoLambda& lambda,
        TExprContext& ctx) const = 0;
};

const IYtflowOperationOptimization* GetYtflowOperationOptimization(
    const NNodes::TYtflowOpBase& operation);

} // namespace NYql
