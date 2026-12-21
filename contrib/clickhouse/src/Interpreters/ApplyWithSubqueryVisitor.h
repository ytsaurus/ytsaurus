#pragma once

#include <map>
#include <optional>

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST.h>


namespace DB
{
class ASTFunction;
class ASTSelectQuery;
class ASTSelectWithUnionQuery;
struct ASTTableExpression;

class ApplyWithSubqueryVisitor
{
public:
    explicit ApplyWithSubqueryVisitor(ContextPtr context_, std::optional<size_t> expansion_budget_ = {});

    struct Data
    {
        std::map<String, ASTPtr> subqueries;
    };

    void visit(ASTPtr & ast) { visit(ast, {}); }
    void visit(ASTSelectQuery & select) { visit(select, {}); }
    void visit(ASTSelectWithUnionQuery & select) { visit(select, {}); }

private:
    void visit(ASTPtr & ast, const Data & data);
    void visit(ASTSelectQuery & ast, const Data & data);
    void visit(ASTSelectWithUnionQuery & ast, const Data & data);
    void visit(ASTTableExpression & table, const Data & data);
    void visit(ASTFunction & func, const Data & data);

    ASTPtr cloneSubquery(const ASTPtr & subquery);

    const bool use_analyzer;
    std::optional<size_t> expansion_budget;
};

}
