#pragma once

#include "yql_ytflow_lambda_utils.h"

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_opt_hopping.h>

namespace NYql {

struct TSessionTraits {
    TString Column;
    TExprNode::TPtr TimeExtractor;
    const TTypeAnnotationNode* OutputTimeType = nullptr;
    ui64 Timeout = 0;
};

TMaybe<TSessionTraits> ExtractSessionTraits(const NNodes::TCoAggregate& aggregate, TExprContext& ctx);

struct TSessionAggregateLambdas {
    TExprNode::TPtr Init;
    TExprNode::TPtr Update;
    TExprNode::TPtr Save;
    TExprNode::TPtr Load;
    TExprNode::TPtr Merge;
    TExprNode::TPtr Finish;
};

TSessionAggregateLambdas BuildSessionAggregateLambdas(
    const NNodes::TCoAggregate& aggregate, const TVector<TString>& keys,
    const TString& timeColumn, TExprContext& ctx);

const TTypeAnnotationNode* InferSessionSavedPayloadType(
    const TStructExprType& rowType, const TSessionAggregateLambdas& payload,
    TExprContext& ctx, TTypeAnnotationContext& types);

struct TSessionCombineLambdas {
    TExprNode::TPtr CombineRowsLambda;
    TExprNode::TPtr CombineStatesLambda;
};

// Sort each input chunk and aggregate consecutive rows or overlapping partial sessions.
TSessionCombineLambdas BuildSessionCombineLambdas(
    TPositionHandle pos, const TStructExprType& rowType, NHopping::TKeysDescription& keys,
    const TSessionTraits& traits, const TSessionAggregateLambdas& payload,
    const TTypeAnnotationNode& savedPayloadType,
    TExprContext& ctx, TTypeAnnotationContext& types);

TExprNode::TPtr BuildSessionCombineMap(
    TExprNode::TPtr input, TExprNode::TPtr lambda, bool allowSourceMapFuse,
    TPositionHandle pos, TExprContext& ctx, TTypeAnnotationContext& types);

TExprNode::TPtr BuildMergeSessionsLambda(
    TPositionHandle pos, const TSessionTraits& traits, const TSessionAggregateLambdas& payload,
    TExprContext& ctx, TTypeAnnotationContext& types);

const TListExprType* BuildSessionSavedStateType(
    const TTypeAnnotationNode& savedPayloadType, TExprContext& ctx);

TExprNode::TPtr BuildSessionUpdateStateLambda(
    TPositionHandle pos, const TSessionTraits& traits, const TSessionAggregateLambdas& payload,
    TExprContext& ctx, TTypeAnnotationContext& types);

TExprNode::TPtr BuildSessionPostprocessLambda(
    TPositionHandle pos, const TSessionTraits& traits, const TSessionAggregateLambdas& payload,
    TExprContext& ctx, TTypeAnnotationContext& types);

} // namespace NYql
