#pragma once

#include "public.h"

#include <yt/yt/orm/library/mpl/public.h>

#include <yt/yt/library/query/base/ast.h>

namespace NYT::NOrm::NQuery {

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EOrderRelation,
    (Less)
    (LessOrEqual)
    (Equal)
    (GreaterOrEqual)
    (Greater)
    (NotEqual)
);

struct TRangeFilterOptions
{
    bool IncludeLeft = true;
    bool IncludeRight = false;
};

////////////////////////////////////////////////////////////////////////////////

template <class T>
concept CStringOrLiteralValue = NMpl::CString<T> || std::same_as<NQueryClient::NAst::TLiteralValue, T>;

////////////////////////////////////////////////////////////////////////////////

template <NMpl::CString TReference, CStringOrLiteralValue TValue>
std::string GenerateLexicographicalFilter(
    const std::vector<TReference>& references,
    const std::vector<TValue>& values,
    EOrderRelation orderRelation);

template <NMpl::CString TReference, CStringOrLiteralValue TValue>
std::string GenerateLexicographicalRangeFilter(
    const std::vector<TReference>& references,
    const std::vector<TValue>& leftBound,
    const std::vector<TValue>& rigtBound,
    TRangeFilterOptions options = {});

////////////////////////////////////////////////////////////////////////////////

template <CStringOrLiteralValue TValue>
std::string FormatList(const std::vector<TValue>& values);

std::string JoinFilters(const std::vector<std::string>& filters);

bool IsTargetReference(
    const NQueryClient::NAst::TExpressionList& exprs,
    const NQueryClient::NAst::TReference& reference);

bool IsAnyExprATargetReference(
    const NQueryClient::NAst::TExpressionList& exprs,
    const NQueryClient::NAst::TReference& reference);

bool IsSingleConstant(const NQueryClient::NAst::TExpressionList& exprs);

std::optional<NQueryClient::NAst::TLiteralValue> TryExtractSingleLiteralValue(
    const NQueryClient::NAst::TExpressionList& exprs);

std::vector<NQueryClient::NAst::TReference> ExtractAllReferences(const NQueryClient::NAst::TExpressionList& exprs);

std::optional<NQueryClient::NAst::TReference> TryExtractReference(const NQueryClient::NAst::TExpressionList& exprs);

bool HasScalarOperands(const NQueryClient::NAst::TBinaryOpExpression& binaryExpr);

TError CheckScalarLogicalOperand(const NQueryClient::NAst::TExpressionList& operand);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NOrm::NQuery

#define MISC_INL_H_
#include "misc-inl.h"
#undef MISC_INL_H_
