#pragma once

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_type_annotation.h>

namespace NYql {

TExprNode::TPtr BuildLambdaFromSExprFactory(
    TStringBuf factorySExpr,
    TExprNode::TListType dependencies,
    TPositionHandle pos,
    TExprContext& ctx,
    TTypeAnnotationContext& types);

} // namespace NYql
