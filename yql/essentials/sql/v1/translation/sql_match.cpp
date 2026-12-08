#include "sql_match.h"

#include <yql/essentials/core/langver/feature.gen.h>

namespace NSQLTranslationV1 {

TSQLResult<TExprOrIdent> TMatchTranslation::Build(const TRule_match_expr& rule) {
    const auto pos = GetPos(rule.GetToken1());
    if (!Ctx_.EnsureAvailable(pos, NYql::NFeature::MatchExpression)) {
        return std::unexpected(ESQLError::Basic);
    }

    Ctx_.Error(pos) << "MATCH expression is not implemented yet";
    return std::unexpected(ESQLError::Basic);
}

} // namespace NSQLTranslationV1
