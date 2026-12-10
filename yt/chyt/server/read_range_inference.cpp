#include "read_range_inference.h"

#include "conversion.h"
#include "config.h"
#include "custom_data_types.h"
#include "helpers.h"

#include <yt/yt/client/chunk_client/read_limit.h>

#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/client/table_client/unversioned_value.h>

#include <yt/yt/library/query/base/query.h>

#include <yt/yt/library/query/engine_api/new_range_inferrer.h>

#include <library/cpp/iterator/zip.h>

#include <library/cpp/yt/memory/chunked_memory_pool.h>
#include <library/cpp/yt/memory/shared_range.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/IQueryTreeNode.h>

#include <Core/Settings.h>

#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>

#include <Interpreters/convertFieldToType.h>

namespace DB::Setting {

////////////////////////////////////////////////////////////////////////////////

extern const SettingsBool transform_null_in;
extern const SettingsBool validate_enum_literals_in_operators;

////////////////////////////////////////////////////////////////////////////////

} // namespace DB::Setting


namespace NYT::NClickHouseServer {

using namespace NYT::NChunkClient;
using namespace NYT::NTableClient;
using namespace NYT::NQueryClient;

////////////////////////////////////////////////////////////////////////////////

namespace {

using NYT::NQueryClient::EBinaryOp;
using NYT::NTableClient::TUnversionedRow;

////////////////////////////////////////////////////////////////////////////////

const std::unordered_map<std::string, EBinaryOp> BinaryOpNameToOpCode {
    {"equals", EBinaryOp::Equal},
    {"notEquals", EBinaryOp::NotEqual},
    {"less", EBinaryOp::Less},
    {"lessOrEquals", EBinaryOp::LessOrEqual},
    {"greater", EBinaryOp::Greater},
    {"greaterOrEquals", EBinaryOp::GreaterOrEqual},
    {"and", EBinaryOp::And},
    {"or", EBinaryOp::Or},
};

const std::unordered_map<EBinaryOp, EBinaryOp> BinaryOpToConversedOp {
    {EBinaryOp::Equal, EBinaryOp::Equal},
    {EBinaryOp::NotEqual, EBinaryOp::NotEqual},
    {EBinaryOp::Less, EBinaryOp::Greater},
    {EBinaryOp::LessOrEqual, EBinaryOp::GreaterOrEqual},
    {EBinaryOp::Greater, EBinaryOp::Less},
    {EBinaryOp::GreaterOrEqual, EBinaryOp::LessOrEqual},
    {EBinaryOp::And, EBinaryOp::And},
    {EBinaryOp::Or, EBinaryOp::Or},
};

////////////////////////////////////////////////////////////////////////////////

// A tz column read as a plain CH value is compared in CH by its time value only, while in YT
// tz values are compared by the time value and the timezone id. So a CH comparison with a constant
// is expressed via comparisons with YT values that have the same time value and the smallest (lo)
// or the largest (hi) timezone id.
TConstExpressionPtr MakeTzBoundLiteral(std::string_view tzString, bool upper)
{
    auto bound = MakeTzStringBound(tzString, upper);
    return New<TLiteralExpression>(EValueType::String, TOwningValue(MakeUnversionedStringValue(bound)));
}

TConstExpressionPtr MakeBinaryOp(EBinaryOp opCode, TConstExpressionPtr lhs, TConstExpressionPtr rhs)
{
    return New<TBinaryOpExpression>(EValueType::Boolean, opCode, std::move(lhs), std::move(rhs));
}

TConstExpressionPtr MakePlainTzComparison(EBinaryOp opCode, const TConstExpressionPtr& column, std::string_view tzString)
{
    switch (opCode) {
        // k < v --> k < v|lo
        case EBinaryOp::Less:
            return MakeBinaryOp(EBinaryOp::Less, column, MakeTzBoundLiteral(tzString, /*upper*/ false));
        // k <= v --> k <= v|hi
        case EBinaryOp::LessOrEqual:
            return MakeBinaryOp(EBinaryOp::LessOrEqual, column, MakeTzBoundLiteral(tzString, /*upper*/ true));
        // k > v --> k > v|hi
        case EBinaryOp::Greater:
            return MakeBinaryOp(EBinaryOp::Greater, column, MakeTzBoundLiteral(tzString, /*upper*/ true));
        // k >= v --> k >= v|lo
        case EBinaryOp::GreaterOrEqual:
            return MakeBinaryOp(EBinaryOp::GreaterOrEqual, column, MakeTzBoundLiteral(tzString, /*upper*/ false));
        // k = v --> k >= v|lo and k <= v|hi
        case EBinaryOp::Equal:
            return MakeBinaryOp(
                EBinaryOp::And,
                MakePlainTzComparison(EBinaryOp::GreaterOrEqual, column, tzString),
                MakePlainTzComparison(EBinaryOp::LessOrEqual, column, tzString));
        // k != v --> k < v|lo or k > v|hi
        case EBinaryOp::NotEqual:
            return MakeBinaryOp(
                EBinaryOp::Or,
                MakePlainTzComparison(EBinaryOp::Less, column, tzString),
                MakePlainTzComparison(EBinaryOp::Greater, column, tzString));
        default:
            YT_ABORT();
    }
}

NYT::TSharedRange<TUnversionedRow> ConvertConstantSetToSharedRange(
    const DB::DataTypePtr& targetDataType,
    const TLogicalTypePtr& targetLogicalTypeHint,
    const DB::QueryTreeNodePtr& node,
    const TConversionSettingsPtr& settings,
    DB::GetSetElementParams params = {})
{
    auto constantNode = node->as<DB::ConstantNode>();
    if (!constantNode) {
        return {};
    }

    auto set = DB::getSetElementsForConstantValue(
        targetDataType,
        constantNode->getValue(),
        constantNode->getResultType(),
        params);
    if (set.size() != 1) {
        return {};
    }

    auto& column = set.front().column;
    auto columnSize = column->size();

    // NB: QL range inferrer expects that values to be sorted.
    DB::IColumn::Permutation permutation(columnSize);
    using TPermutationIndex = DB::IColumn::Permutation::value_type;
    DB::iota(permutation.data(), columnSize, TPermutationIndex(0));
    std::sort(permutation.begin(), permutation.end(), [&column](TPermutationIndex lhs, TPermutationIndex rhs) {
        // In YT, NULL values compare less than any other values.
        return column->compareAt(lhs, rhs, *column, /*nan_direction_hint*/ -1) < 0;
    });
    column = column->permute(permutation, /*limit*/ 0);

    // TODO(buyval01): Handle the different NaN comparison semantics in ClickHouse and YT.
    auto block = DB::Block(std::move(set));
    TTableSchemaPtr schemaHint;
    if (targetLogicalTypeHint) {
        schemaHint = New<TTableSchema>(std::vector<TColumnSchema>{TColumnSchema{/*name*/ "", targetLogicalTypeHint}});
    }
    return NYT::NClickHouseServer::ToRowRange(
        {block, schemaHint},
        {targetDataType},
        {0},
        settings);
}

////////////////////////////////////////////////////////////////////////////////

DB::QueryTreeNodePtr AdjustToYTBooleanExpression(DB::QueryTreeNodePtr node)
{
    if (node->getNodeType() != DB::QueryTreeNodeType::COLUMN) {
        return node;
    }

    auto funcNode = std::make_shared<DB::FunctionNode>("notEquals");
    auto& argumets = funcNode->getArguments().getNodes();
    argumets.push_back(node);
    argumets.push_back(std::make_shared<DB::ConstantNode>(DB::Field(0)));

    return funcNode;
}

////////////////////////////////////////////////////////////////////////////////

struct TConversionContext
{
    const TTableSchemaPtr& Schema;
    const TConversionSettingsPtr& ConversionSettings;
    DB::GetSetElementParams SetParams;
};

struct TExpressionConvertionResult
{
    TConstExpressionPtr Expression;
    DB::DataTypePtr DataType;
    TLogicalTypePtr LogicalType;
};

// TODO (buyval01) : Support complex tuple expression:
// (k, l) >= (1, 2) AND (k, l) < (1, 4)
// expr: (k > 0#1 OR k = 0#1 AND l >= 0#2) AND (k < 0#1 OR k = 0#1 AND l < 0#4)
// (k, m) IN ((2, 3), (4, 6)) AND l IN (2, 3)
// expr: ((k, m) IN ([0#2, 0#3], [0#4, 0#6])) AND (l IN ([0#2], [0#3]))
std::optional<TExpressionConvertionResult> ConnverterImpl(
    DB::QueryTreeNodePtr node,
    const DB::DataTypePtr& desiredDataType,
    const TLogicalTypePtr& desiredLogicalType,
    const TConversionContext& context,
    bool negated)
{
    std::optional<TExpressionConvertionResult> result;

    switch (node->getNodeType()) {
        // WHERE k = 5 --> WHERE equals(k, 5) --> k
        // WHERE b --> WHERE notEquals(b, 0) --> b
        // WHERE b AND k = 1 --> WHERE and(b, equals(k, 1)) -> b
        // WHERE s IS NULL --> WHERE isNull(s) --> s
        case DB::QueryTreeNodeType::COLUMN: {
            auto columnNode = node->as<DB::ColumnNode&>();
            if (auto columnSchema = context.Schema->FindColumn(columnNode.getColumnName())) {
                result.emplace();
                result->Expression =  New<TReferenceExpression>(
                    SimpleLogicalType(ESimpleLogicalValueType::Null),
                    columnNode.getColumnName());
                // NB: Read range inference depends on the matching of the data types.
                // This is very similar to type conversion for write queries. That's why we need to use the same converters.
                // For example, both YT Timestamp (unsigned int) and Timestamp64 (signed int) types correspond to DateTime64(6),
                // but at this step of the reverse conversion, DateTime64(6) must be dispatched to different LogicalType
                // in order for the constant node to be processed correctly.
                result->DataType = ToDataType(*columnSchema, context.ConversionSettings, /*isReadConversion*/ false);
                if (const auto& lcDataType = std::dynamic_pointer_cast<const DB::DataTypeLowCardinality>(result->DataType)) {
                    result->DataType = lcDataType->getDictionaryType();
                }
                result->LogicalType = columnSchema->LogicalType();
            }
            break;
        }

        // WHERE k = 5                -- rhs constant
        // WHERE 5 < k -> WHERE k > 5 -- rhs becomes constant after the swap
        case DB::QueryTreeNodeType::CONSTANT: {
            auto constantNode = node->as<DB::ConstantNode&>();

            auto constantDataType = constantNode.getResultType();

            auto field = constantNode.getValue();
            if (desiredDataType) {
                auto convertedField = DB::convertFieldToTypeStrict(field, *constantDataType, *desiredDataType);
                if (!convertedField) {
                    break;
                }
                field = std::move(*convertedField);
            }

            result.emplace();
            result->DataType = desiredDataType ? desiredDataType : constantDataType;
            result->LogicalType = desiredLogicalType;

            auto valueType = GetWireType(desiredLogicalType
                ? desiredLogicalType
                : ToLogicalType(result->DataType, context.ConversionSettings));

            // TODO(buyval01): Handle the different NaN comparison semantics in ClickHouse and YT.
            result->Expression = New<TLiteralExpression>(
                valueType,
                ToUnversionedOwningValue(field, result->DataType, desiredLogicalType, context.ConversionSettings));

            break;
        }

        // WHERE k = 5 --> WHERE equals(k, 5)
        // WHERE NOT b --> WHERE not(notEquals(b, 0))
        // WHERE s IS NULL --> WHERE isNull(s)
        // WHERE k IN (1, 2, 3) --> WHERE in(k, (1, 2, 3))
        // etc.
        case DB::QueryTreeNodeType::FUNCTION: {
            auto funcNode = node->as<DB::FunctionNode>();
            auto name = funcNode->getFunctionName();
            auto arguments = funcNode->getArguments().getNodes();

            if (name == "not") {
                auto argument = AdjustToYTBooleanExpression(arguments[0]);
                if (auto arg = ConnverterImpl(
                    argument,
                    GetDataTypeBoolean(),
                    SimpleLogicalType(ESimpleLogicalValueType::Boolean),
                    context,
                    !negated)
                ) {
                    result.emplace();
                    result->Expression = New<TUnaryOpExpression>(
                        EValueType::Boolean,
                        EUnaryOp::Not,
                        std::move(arg->Expression));
                }
            } else if (name == "isNull" || name == "isNotNull") {
                if (auto arg = ConnverterImpl(
                    arguments[0],
                    desiredDataType,
                    desiredLogicalType,
                    context,
                    negated)
                ) {
                    TConstExpressionPtr expr = New<TFunctionExpression>(
                        EValueType::Boolean,
                        "is_null",
                        std::initializer_list<TConstExpressionPtr>({std::move(arg->Expression)}));
                    if (name == "isNotNull") {
                        expr = New<TUnaryOpExpression>(
                            EValueType::Boolean,
                            EUnaryOp::Not,
                            std::move(expr));
                    }
                    result.emplace();
                    result->Expression = std::move(expr);
                }
            } else if (name == "and" || name == "or") {
                // NB: CH represents `and`/`or` as variadic functions and flattens associative chains,
                // so `a OR b OR c` arrives as a single `or` node with three arguments. We must fold
                // *all* of them.
                //
                // An operand may fail to convert. Whether we can drop it and keep the rest,
                // depends on the operator and the current polarity (`negated`):
                //   - positive AND / negative OR  -> dropping only widens the predicate -> safe to drop;
                //   - positive OR  / negative AND -> dropping would narrow the predicate -> unsafe.
                auto opCode = GetOrCrash(BinaryOpNameToOpCode, name);
                bool canDropOperand = (name == "and") != negated;

                TConstExpressionPtr foldedExpr;
                bool bailed = false;
                for (const auto& argNode : arguments) {
                    // NB: CH uses integer literals and columns with the UInt8 data type as boolean values.
                    // To use QL inferrer, we need to adapt such cases to valid logical expressions.
                    auto booleanNode = AdjustToYTBooleanExpression(argNode);
                    auto argExpr = ConnverterImpl(
                        booleanNode,
                        GetDataTypeBoolean(),
                        SimpleLogicalType(ESimpleLogicalValueType::Boolean),
                        context,
                        negated);
                    if (!argExpr) {
                        if (canDropOperand) {
                            continue;
                        }
                        bailed = true;
                        break;
                    }
                    foldedExpr = foldedExpr
                        ? New<TBinaryOpExpression>(
                            EValueType::Boolean,
                            opCode,
                            std::move(foldedExpr),
                            std::move(argExpr->Expression))
                        : std::move(argExpr->Expression);
                }

                if (!bailed && foldedExpr) {
                    result.emplace();
                    result->Expression = std::move(foldedExpr);
                }
            } else if (auto it = BinaryOpNameToOpCode.find(name); it != BinaryOpNameToOpCode.end()) {
                auto opCode = it->second;

                auto lhsNode = arguments[0];
                auto rhsNode = arguments[1];

                if (rhsNode->getNodeType() == DB::QueryTreeNodeType::COLUMN) {
                    lhsNode.swap(rhsNode);
                    opCode = GetOrCrash(BinaryOpToConversedOp, opCode);
                }

                auto lhsExpr = ConnverterImpl(
                    lhsNode,
                    /*desiredDataType*/ nullptr,
                    /*desiredLogicalType*/ nullptr,
                    context,
                    negated);
                if (!lhsExpr) {
                    break;
                }

                auto rhsExpr = ConnverterImpl(
                    rhsNode,
                    lhsExpr->DataType,
                    lhsExpr->LogicalType,
                    context,
                    negated);
                if (rhsExpr) {
                    result.emplace();

                    const auto* literal = rhsExpr->Expression->As<TLiteralExpression>();
                    if (lhsExpr->LogicalType && IsTzTypeReadAsPlainValue(lhsExpr->LogicalType) &&
                        literal && static_cast<TUnversionedValue>(literal->Value).Type == EValueType::String)
                    {
                        result->Expression = MakePlainTzComparison(
                            opCode,
                            lhsExpr->Expression,
                            static_cast<TUnversionedValue>(literal->Value).AsStringBuf());
                    } else {
                        result->Expression = New<TBinaryOpExpression>(
                            EValueType::Boolean,
                            opCode,
                            std::move(lhsExpr->Expression),
                            std::move(rhsExpr->Expression));
                    }
                }
            } else if (arguments.size() == 2 && name == "in") {
                auto argument = ConnverterImpl(
                    arguments[0],
                    desiredDataType,
                    desiredLogicalType,
                    context,
                    negated);
                if (!argument) {
                    break;
                }

                auto values = ConvertConstantSetToSharedRange(
                    argument->DataType,
                    argument->LogicalType,
                    arguments[1],
                    context.ConversionSettings,
                    context.SetParams);
                if (values.Empty()) {
                    break;
                }

                if (argument->LogicalType && IsTzTypeReadAsPlainValue(argument->LogicalType)) {
                    // k in (v1, v2) --> (k >= v1|lo and k <= v1|hi) or (k >= v2|lo and k <= v2|hi)
                    TConstExpressionPtr disjunction;
                    for (const auto& row : values) {
                        YT_VERIFY(row.GetCount() == 1);
                        if (row[0].Type != EValueType::String) {
                            // E.g. NULL in the set, just do not infer ranges.
                            disjunction = nullptr;
                            break;
                        }
                        auto equality = MakePlainTzComparison(EBinaryOp::Equal, argument->Expression, row[0].AsStringBuf());
                        disjunction = disjunction
                            ? MakeBinaryOp(EBinaryOp::Or, std::move(disjunction), std::move(equality))
                            : std::move(equality);
                    }
                    if (disjunction) {
                        result.emplace();
                        result->Expression = std::move(disjunction);
                    }
                } else {
                    result.emplace();
                    result->Expression = New<TInExpression>(
                        std::initializer_list<TConstExpressionPtr>({
                            std::move(argument->Expression)}),
                        std::move(values));
                }
            }

            if (result) {
                result->DataType = GetDataTypeBoolean();
                result->LogicalType = SimpleLogicalType(ESimpleLogicalValueType::Boolean);
            }

            break;
        }

        // E.g.
        // WHERE k = (SELECT max(x) FROM other)
        default:
            break;
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TConstExpressionPtr ConvertToConstExpression(
    DB::QueryTreeNodePtr node,
    const TTableSchemaPtr& schema,
    const TConversionSettingsPtr& settings,
    DB::GetSetElementParams setParams)
{
    node = AdjustToYTBooleanExpression(node);

    auto result = ConnverterImpl(
        node,
        GetDataTypeBoolean(),
        SimpleLogicalType(ESimpleLogicalValueType::Boolean),
        TConversionContext{
            .Schema = schema,
            .ConversionSettings = settings,
            .SetParams = setParams,
        },
        /*negated*/ false);
    return result ? result->Expression : nullptr;
}

std::vector<TReadRange> InferReadRange(
    DB::QueryTreeNodePtr filterNode,
    const TTableSchemaPtr& schema,
    const DB::Settings& settings)
{
    int keyColumnCount = schema->GetKeyColumnCount();
    if (!filterNode || keyColumnCount == 0) {
        return {};
    }

    auto keyColumns = schema->GetKeyColumns();

    DB::GetSetElementParams setParams{
        .transform_null_in = settings[DB::Setting::transform_null_in],
        .forbid_unknown_enum_values = settings[DB::Setting::validate_enum_literals_in_operators]};

    auto predicateExpr = ConvertToConstExpression(
        std::move(filterNode),
        schema,
        TConversionSettings::Create(
            TCompositeSettings::Create(/*convertUnsupportedTypesToString*/ true)),
        setParams);
    if (!predicateExpr) {
        return {};
    }

    auto rowRanges = NQueryClient::CreateNewRangeInferrer(
        predicateExpr,
        schema,
        keyColumns,
        /*evaluatorCache*/ nullptr,
        NQueryClient::GetBuiltinConstraintExtractors(),
        /*options*/ {.RangeExpansionLimit = 1000},
        GetDefaultMemoryChunkProvider(),
        /*forceLightRangeInference*/ true);

    std::vector<TReadRange> result;
    result.reserve(rowRanges.size());
    for (const auto& rowRange : rowRanges) {
        auto lowerLimit = KeyBoundFromLegacyRow(rowRange.first, /*isUpper*/ false, keyColumnCount);
        auto upperLimit = KeyBoundFromLegacyRow(rowRange.second, /*isUpper*/ true, keyColumnCount);
        if (lowerLimit.IsUniversal() && upperLimit.IsUniversal()) {
            continue;
        }
        result.emplace_back(TReadLimit(lowerLimit), TReadLimit(upperLimit));
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
