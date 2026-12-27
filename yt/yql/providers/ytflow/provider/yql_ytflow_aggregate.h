#pragma once

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>

#include <yql/essentials/core/yql_type_annotation.h>


namespace NYql {

NNodes::TCoAggregate WrapYtflowDistinctAggregates(
    NNodes::TCoAggregate aggregate,
    TExprContext& ctx,
    TTypeAnnotationContext& types,
    ui64 maxSetSize);

} // namespace NYql
