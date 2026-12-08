#pragma once

#include "sql_translation.h"

namespace NSQLTranslationV1 {

class TMatchTranslation final: public TSqlTranslation {
public:
    explicit TMatchTranslation(const TSqlTranslation& that)
        : TSqlTranslation(that)
    {
    }

    TSQLResult<TExprOrIdent> Build(const TRule_match_expr& rule);
};

} // namespace NSQLTranslationV1
