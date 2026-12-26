#include "enforce_aggregate.h"

#include <yt/yt/library/query/base/ast_visitors.h>
#include <yt/yt/library/query/base/ast.h>
#include <yt/yt/library/query/base/functions.h>

namespace NYT::NOrm::NQuery {

using namespace NQueryClient::NAst;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TUnaggregatedRewriter
    : public TRewriter<TUnaggregatedRewriter>
{
public:
    using TBase = TRewriter<TUnaggregatedRewriter>;

    using TBase::TBase;

    void RewriteQuery(TQuery* query)
    {
        if (const auto* table = std::get_if<TTableDescriptor>(&query->FromClause); table && table->Alias) {
            OuterAliases_.insert(*table->Alias);
        }
        for (const auto& clause : query->Joins) {
            if (const auto* join = std::get_if<TJoin>(&clause); join && join->Table.Alias) {
                OuterAliases_.insert(*join->Table.Alias);
            }
        }
        RewriteOutputs(query);
    }

    TExpressionPtr OnReference(TReferenceExpressionPtr referenceExpr)
    {
        const auto& table = referenceExpr->Reference.TableName;
        if (AliasMap_ && (!table || !OuterAliases_.contains(*table))) {
            return referenceExpr;
        }
        return Head->New<TFunctionExpression>(
            NQueryClient::NullSourceLocation,
            "first",
            TExpressionList{referenceExpr});
    }

    TExpressionPtr OnFunction(TFunctionExpressionPtr functionExpr)
    {
        if (Functions_->GetFunction(functionExpr->FunctionName)->IsAggregate()) {
            return functionExpr;
        }
        return TBase::OnFunction(functionExpr);
    }

    TExpressionPtr OnAlias(TAliasExpressionPtr aliasExpr)
    {
        auto* result = TBase::OnAlias(aliasExpr);
        if (AliasMap_ && result != aliasExpr) {
            if (auto it = AliasMap_->find(aliasExpr->Name); it != AliasMap_->end()) {
                it->second = result->As<TAliasExpression>()->Expression;
            }
        }
        return result;
    }

    TExpressionPtr OnQuery(TQueryExpressionPtr queryExpr)
    {
        if (OuterAliases_.empty() || !std::holds_alternative<TExpressionList>(queryExpr->Query.FromClause)) {
            return queryExpr;
        }

        auto* result = Head->New<TQueryExpression>(
            NQueryClient::NullSourceLocation,
            queryExpr->Query,
            queryExpr->AliasMap);
        auto& query = result->Query;
        auto nested = *this;
        nested.AliasMap_ = &result->AliasMap;

        // Collection inputs resolve in the enclosing scope, before local table aliases exist.
        auto& from = std::get<TExpressionList>(query.FromClause);
        from = nested.Visit(from);
        for (auto& clause : query.Joins) {
            if (auto* join = std::get_if<TJoin>(&clause)) {
                join->Lhs = nested.Visit(join->Lhs);
                if (join->Table.Alias) {
                    nested.OuterAliases_.erase(*join->Table.Alias);
                }
                join->Rhs = nested.Visit(join->Rhs);
                join->Predicate = nested.Visit(join->Predicate);
            } else {
                auto& arrayJoin = std::get<TArrayJoin>(clause);
                arrayJoin.Columns = nested.Visit(arrayJoin.Columns);
                arrayJoin.Predicate = nested.Visit(arrayJoin.Predicate);
            }
        }
        query.WherePredicate = nested.Visit(query.WherePredicate);
        query.GroupExprs = nested.Visit(query.GroupExprs);
        nested.RewriteOutputs(&query);
        return result;
    }

private:
    const NQueryClient::TConstTypeInferrerMapPtr Functions_ = NQueryClient::GetBuiltinTypeInferrers();
    THashSet<TStringBuf> OuterAliases_;
    TAliasMap* AliasMap_ = nullptr;

    void RewriteOutputs(TQuery* query)
    {
        query->SelectExprs = Visit(query->SelectExprs);
        for (auto& order : query->OrderExpressions) {
            order.Expressions = Visit(order.Expressions);
        }
        query->HavingPredicate = Visit(query->HavingPredicate);
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

void EnforceAggregates(TObjectsHolder* objectsHolder, TQuery* query)
{
    TUnaggregatedRewriter(objectsHolder).RewriteQuery(query);
}

TExpressionPtr EnforceAggregate(
    TObjectsHolder* objectsHolder,
    NQueryClient::NAst::TExpressionPtr expr)
{
    return TUnaggregatedRewriter(objectsHolder).Visit(expr);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NOrm::NQuery
