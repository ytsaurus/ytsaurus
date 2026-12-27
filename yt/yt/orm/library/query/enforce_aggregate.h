#pragma once

#include <yt/yt/library/query/base/ast.h>

namespace NYT::NOrm::NQuery {

////////////////////////////////////////////////////////////////////////////////

void EnforceAggregates(TObjectsHolder* objectsHolder, NQueryClient::NAst::TQuery* query);

NQueryClient::NAst::TExpressionPtr EnforceAggregate(
    TObjectsHolder* objectsHolder,
    NQueryClient::NAst::TExpressionPtr expr);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NOrm::NQuery
