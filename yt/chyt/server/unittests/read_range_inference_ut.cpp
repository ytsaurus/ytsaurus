#include "helpers.h"

#include <yt/chyt/server/config.h>
#include <yt/chyt/server/read_range_inference.h>
#include <yt/chyt/server/storage_distributor.h>
#include <yt/chyt/server/table.h>

#include <library/cpp/yt/logging/logger.h>
#include <library/cpp/yt/yson_string/string.h>

#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/node.h>

#include <yt/yt/library/query/base/public.h>
#include <yt/yt/library/query/base/query.h>
#include <yt/yt/library/query/base/query_helpers.h>

#include <yt/yt/library/tz_types/tz_types.h>

#include <yt/chyt/server/private.h>

#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>

#include <Analyzer/Passes/QueryAnalysisPass.h>

#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/TableNode.h>

#include <Interpreters/Context.h>

#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>

#include <Storages/StorageDummy.h>

namespace NYT::NClickHouseServer {
namespace {

using namespace NYT::NQueryClient;
using namespace NYT::NTableClient;

////////////////////////////////////////////////////////////////////////////////

NYT::TSharedRange<TRow> MakeRows(TStringBuf yson)
{
    using NYT::NYTree::INodePtr;
    TUnversionedRowBuilder keyBuilder;
    auto keyParts = ConvertTo<std::vector<INodePtr>>(
        NYT::NYson::TYsonString(yson, NYT::NYson::EYsonType::ListFragment));

    auto buffer = New<TRowBuffer>();
    std::vector<TRow> rows;

    for (int id = 0; id < std::ssize(keyParts); ++id) {
        keyBuilder.Reset();

        const auto& keyPart = keyParts[id];
        switch (keyPart->GetType()) {
            #define XX(type, cppType) \
            case NYTree::ENodeType::type: \
                keyBuilder.AddValue(Make ## type ## Value<TUnversionedValue>( \
                    keyPart->As ## type()->GetValue(), \
                    id)); \
                break;
            ITERATE_SCALAR_YTREE_NODE_TYPES(XX)
            #undef XX
            case NYTree::ENodeType::Entity:
                keyBuilder.AddValue(MakeSentinelValue<TUnversionedValue>(
                    keyPart->Attributes().Get<EValueType>("type"),
                    id));
                break;
            default:
                keyBuilder.AddValue(MakeAnyValue<TUnversionedValue>(
                    NYson::ConvertToYsonString(keyPart).AsStringBuf(),
                    id));
                break;
        }

        rows.push_back(buffer->CaptureRow(keyBuilder.GetRow()));
    }

    return MakeSharedRange(std::move(rows), buffer);
}

////////////////////////////////////////////////////////////////////////////////

TConstExpressionPtr MakeReferenceExpression(const std::string& columnName)
{
    return New<TReferenceExpression>(
        SimpleLogicalType(ESimpleLogicalValueType::Null),
        columnName);
}

TConstExpressionPtr MakeLiteralExpression(TUnversionedValue value)
{
    return New<TLiteralExpression>(EValueType::Null, value);
}

TConstExpressionPtr MakeUnaryExpression(EUnaryOp opcode, TConstExpressionPtr operand)
{
    return New<TUnaryOpExpression>(EValueType::Null, opcode, operand);
}

TConstExpressionPtr MakeBinaryExpression(EBinaryOp opcode, TConstExpressionPtr lhs, TConstExpressionPtr rhs)
{
    return New<TBinaryOpExpression>(EValueType::Null, opcode, lhs, rhs);
}

TConstExpressionPtr MakeFunctionExpression(const std::string& functionName, const std::vector<TConstExpressionPtr>& arguments)
{
    return New<TFunctionExpression>(EValueType::Null, functionName, arguments);
}

////////////////////////////////////////////////////////////////////////////////

bool Equal(TConstExpressionPtr lhs, TConstExpressionPtr rhs)
{
    if (auto literalLhs = lhs->As<TLiteralExpression>()) {
        auto literalRhs = rhs->As<TLiteralExpression>();
        if (literalRhs == nullptr || literalLhs->Value != literalRhs->Value) {
            return false;
        }
    } else if (auto referenceLhs = lhs->As<TReferenceExpression>()) {
        auto referenceRhs = rhs->As<TReferenceExpression>();
        if (referenceRhs == nullptr
            || referenceLhs->ColumnName != referenceRhs->ColumnName) {
            return false;
        }
    } else if (auto functionLhs = lhs->As<TFunctionExpression>()) {
        auto functionRhs = rhs->As<TFunctionExpression>();
        if (functionRhs == nullptr
            || functionLhs->FunctionName != functionRhs->FunctionName
            || functionLhs->Arguments.size() != functionRhs->Arguments.size()) {
            return false;
        }
        for (int index = 0; index < std::ssize(functionLhs->Arguments); ++index) {
            if (!Equal(functionLhs->Arguments[index], functionRhs->Arguments[index])) {
                return false;
            }
        }
    } else if (auto unaryLhs = lhs->As<TUnaryOpExpression>()) {
        auto unaryRhs = rhs->As<TUnaryOpExpression>();
        if (unaryRhs == nullptr
            || unaryLhs->Opcode != unaryRhs->Opcode
            || !Equal(unaryLhs->Operand, unaryRhs->Operand)) {
            return false;
        }
    } else if (auto binaryLhs = lhs->As<TBinaryOpExpression>()) {
        auto binaryRhs = rhs->As<TBinaryOpExpression>();
        if (binaryRhs == nullptr
            || binaryLhs->Opcode != binaryRhs->Opcode
            || !Equal(binaryLhs->Lhs, binaryRhs->Lhs)
            || !Equal(binaryLhs->Rhs, binaryRhs->Rhs)) {
            return false;
        }
    } else if (auto inLhs = lhs->As<TInExpression>()) {
        auto inRhs = rhs->As<TInExpression>();
        if (inRhs == nullptr
            || inLhs->Values.Size() != inRhs->Values.Size()
            || inLhs->Arguments.size() != inRhs->Arguments.size()) {
            return false;
        }
        for (int index = 0; index < std::ssize(inLhs->Values); ++index) {
            if (inLhs->Values[index] != inRhs->Values[index]) {
                return false;
            }
        }
        for (int index = 0; index < std::ssize(inLhs->Arguments); ++index) {
            if (!Equal(inLhs->Arguments[index], inRhs->Arguments[index])) {
                return false;
            }
        }
    } else {
        YT_ABORT();
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////

class TQueryTreeConverterTest
    : public ::testing::Test
    , public ::testing::WithParamInterface<std::tuple<TConstExpressionPtr, const char*>>
{
protected:
    void SetUp() override
    { }

    DB::ContextPtr CreateQueryContext() const
    {
        auto context = DB::Context::createCopy(GetGlobalContext());
        context->makeQueryContext();
        return context;
    }

    TTableSchemaPtr GetSampleTableSchema() const
    {
        return New<TTableSchema>(std::vector{
            TColumnSchema("key", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("key_i64", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("key_ui64", EValueType::Uint64).SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("key_dbl", EValueType::Double).SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("key_str", EValueType::String).SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("key_ts", ESimpleLogicalValueType::Timestamp).SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("key_ts64", ESimpleLogicalValueType::Timestamp64).SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("value1", EValueType::Int64),
            TColumnSchema("value2", EValueType::Int64)});
    }

    TConstExpressionPtr ConvertPredicate(const char* predicate) const
    {
        auto schema = GetSampleTableSchema();

        auto context = CreateQueryContext();

        auto conversionSettings = TConversionSettings::Create(TCompositeSettings::Create(true));
        auto columns = DB::ColumnsDescription(ToNamesAndTypesList(*schema, conversionSettings));
        auto storage = std::make_shared<DB::StorageDummy>(DB::StorageID{"YT", "test"}, columns);

        auto tableNode = std::make_shared<DB::TableNode>(storage, context);

        DB::ParserExpressionWithOptionalAlias parser(false);
        auto predicateAst = DB::parseQuery(parser, predicate, 0 /*maxQuerySize*/, 0 /*maxQueryDepth*/, 0 /*max_parser_backtracks*/);
        auto queryTree = DB::buildQueryTree(predicateAst, context);

        DB::QueryAnalysisPass queryAnalysisPass(tableNode);
        queryAnalysisPass.run(queryTree, context);

        return ConvertToConstExpression(std::move(queryTree), schema, conversionSettings);
    }
};

TEST_P(TQueryTreeConverterTest, Simple)
{
    auto& param = GetParam();

    auto expected = std::get<0>(param);

    auto expr = ConvertPredicate(std::get<1>(param));
    ASSERT_TRUE(expr != nullptr);

    EXPECT_TRUE(Equal(expr, expected))
        << "got: " << InferName(expr) << std::endl
        << "expected: " <<  InferName(expected) << std::endl;
}

TEST_F(TQueryTreeConverterTest, DropUnconvertibleOperand)
{
    {
        auto expr = ConvertPredicate("(key = 1) and (lower(key_str) = '2')");
        ASSERT_TRUE(expr != nullptr);
        EXPECT_TRUE(Equal(expr,
            MakeBinaryExpression(EBinaryOp::Equal,
                MakeReferenceExpression("key"),
                MakeLiteralExpression(MakeUnversionedInt64Value(1)))))
            << "got: " << InferName(expr);
    }
    {
        auto expr = ConvertPredicate("not ((key = 1) or (lower(key_str) = '2'))");
        ASSERT_TRUE(expr != nullptr);
        EXPECT_TRUE(Equal(expr,
            MakeUnaryExpression(EUnaryOp::Not,
                MakeBinaryExpression(EBinaryOp::Equal,
                    MakeReferenceExpression("key"),
                    MakeLiteralExpression(MakeUnversionedInt64Value(1))))))
            << "got: " << InferName(expr);
    }
    EXPECT_EQ(ConvertPredicate("(key = 1) or (lower(key_str) = '2')"), nullptr);
    EXPECT_EQ(ConvertPredicate("not ((key = 1) and (lower(key_str) = '2'))"), nullptr);
}

// TODO (buyval01) : Add test with CH implicit cast of uint8 values to bool

INSTANTIATE_TEST_SUITE_P(
    CheckValueTypeMatch,
    TQueryTreeConverterTest,
    ::testing::Values(
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::Equal,
                MakeReferenceExpression("key_i64"),
                MakeLiteralExpression(MakeUnversionedInt64Value(90))),
            "key_i64 = 90"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::Equal,
                MakeReferenceExpression("key_ui64"),
                MakeLiteralExpression(MakeUnversionedUint64Value(90))),
            "key_ui64 = 90"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::Equal,
                MakeReferenceExpression("key_dbl"),
                MakeLiteralExpression(MakeUnversionedDoubleValue(90))),
            "key_dbl = 90"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::Equal,
                MakeReferenceExpression("key_str"),
                MakeLiteralExpression(MakeUnversionedStringValue("90"))),
            "key_str = \'90\'"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::Equal,
                MakeReferenceExpression("key_ts"),
                MakeLiteralExpression(MakeUnversionedUint64Value(90000000))),
            "key_ts = 90"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::Equal,
                MakeReferenceExpression("key_ts64"),
                MakeLiteralExpression(MakeUnversionedInt64Value(90000000))),
            "key_ts64 = 90")
    )
);

INSTANTIATE_TEST_SUITE_P(
    CheckExpressions,
    TQueryTreeConverterTest,
    ::testing::Values(
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::GreaterOrEqual,
                MakeReferenceExpression("key"),
                MakeLiteralExpression(MakeUnversionedInt64Value(90))),
            "key >= 90"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::Greater,
                MakeReferenceExpression("key"),
                MakeLiteralExpression(MakeUnversionedInt64Value(-90))),
            "key > -90"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::Less,
                MakeReferenceExpression("key"),
                MakeLiteralExpression(MakeUnversionedInt64Value(0))),
            "key < 0"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeUnaryExpression(EUnaryOp::Not,
                MakeBinaryExpression(EBinaryOp::Equal,
                    MakeReferenceExpression("key"),
                    MakeLiteralExpression(MakeUnversionedInt64Value(2)))),
            "not key = 2"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::Or,
                MakeBinaryExpression(EBinaryOp::Less,
                    MakeReferenceExpression("key"),
                    MakeLiteralExpression(MakeUnversionedInt64Value(3))),
                MakeBinaryExpression(EBinaryOp::GreaterOrEqual,
                    MakeReferenceExpression("key"),
                    MakeLiteralExpression(MakeUnversionedInt64Value(2)))),
            "(key < 3) or (key >= 2)"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeUnaryExpression(EUnaryOp::Not,
                MakeBinaryExpression(EBinaryOp::And,
                    MakeBinaryExpression(EBinaryOp::Less,
                        MakeReferenceExpression("key"),
                        MakeLiteralExpression(MakeUnversionedInt64Value(3))),
                    MakeBinaryExpression(EBinaryOp::GreaterOrEqual,
                        MakeReferenceExpression("key"),
                        MakeLiteralExpression(MakeUnversionedInt64Value(2))))),
            "not ((key < 3) and (key >= 2))"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::Or,
                MakeBinaryExpression(EBinaryOp::Or,
                    MakeBinaryExpression(EBinaryOp::Equal,
                        MakeReferenceExpression("key"),
                        MakeLiteralExpression(MakeUnversionedInt64Value(1))),
                    MakeBinaryExpression(EBinaryOp::Equal,
                        MakeReferenceExpression("key"),
                        MakeLiteralExpression(MakeUnversionedInt64Value(2)))),
                MakeBinaryExpression(EBinaryOp::Equal,
                    MakeReferenceExpression("key"),
                    MakeLiteralExpression(MakeUnversionedInt64Value(3)))),
            "(key = 1) or (key = 2) or (key = 3)"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::And,
                MakeBinaryExpression(EBinaryOp::And,
                    MakeBinaryExpression(EBinaryOp::Greater,
                        MakeReferenceExpression("key"),
                        MakeLiteralExpression(MakeUnversionedInt64Value(1))),
                    MakeBinaryExpression(EBinaryOp::Less,
                        MakeReferenceExpression("key"),
                        MakeLiteralExpression(MakeUnversionedInt64Value(10)))),
                MakeBinaryExpression(EBinaryOp::NotEqual,
                    MakeReferenceExpression("key"),
                    MakeLiteralExpression(MakeUnversionedInt64Value(5)))),
            "(key > 1) and (key < 10) and (key != 5)"),
        std::tuple<TConstExpressionPtr, const char*>(
            New<TInExpression>(
                std::initializer_list<TConstExpressionPtr>({
                    MakeReferenceExpression("key")}),
                MakeRows("1; 2; 3")),
            "key in (1, 2, 3)"),
        std::tuple<TConstExpressionPtr, const char*>(
            New<TInExpression>(
                std::initializer_list<TConstExpressionPtr>({
                    MakeReferenceExpression("key")}),
                MakeRows("1; 2; 3")),
            "key in [1, 2, 3]"),
        std::tuple<TConstExpressionPtr, const char*>(
            New<TInExpression>(
                std::initializer_list<TConstExpressionPtr>({
                    MakeBinaryExpression(EBinaryOp::NotEqual,
                        MakeReferenceExpression("key"),
                        MakeLiteralExpression(MakeUnversionedInt64Value(0)))}),
                MakeRows("\%false; \%true")),
            "(key != 0) in (0, 1)"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeBinaryExpression(EBinaryOp::And,
                MakeBinaryExpression(EBinaryOp::GreaterOrEqual,
                    MakeReferenceExpression("key"),
                    MakeLiteralExpression( MakeUnversionedInt64Value(-3))),
                MakeBinaryExpression(EBinaryOp::LessOrEqual,
                    MakeReferenceExpression("key"),
                    MakeLiteralExpression(MakeUnversionedInt64Value(3) ))),
            "key between -3 and 3"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeFunctionExpression("is_null",
                std::initializer_list<TConstExpressionPtr>({
                        MakeReferenceExpression("key")})),
            "key is null"),
        std::tuple<TConstExpressionPtr, const char*>(
            MakeUnaryExpression(EUnaryOp::Not,
                MakeFunctionExpression("is_null",
                    std::initializer_list<TConstExpressionPtr>({
                            MakeReferenceExpression("key")}))),
            "key is not null")
));

////////////////////////////////////////////////////////////////////////////////

//! Checks that inferred read ranges never exclude rows matching the predicate
//! for a sorted table with a tz key column, both in the default (plain datetime) mode
//! and in the tz-as-tuple mode.
class TTzReadRangeInferenceTest
    : public ::testing::Test
{
protected:
    struct TTzKey
    {
        i64 Seconds;
        ui16 TzId;
    };

    using TPredicate = std::function<bool(const TTzKey&)>;

    std::vector<ui16> TzIds_;
    std::vector<TTzKey> Keys_;

    void SetUp() override
    {
        for (std::string_view tzName : {"Europe/Moscow", "Asia/Tokyo", "America/New_York"}) {
            TzIds_.push_back(NTzTypes::GetTzIndex(tzName));
        }
        // Constants without an explicit timezone are converted with the server one.
        TzIds_.push_back(NTzTypes::GetTzIndex(DateLUT::instance().getTimeZone()));
        std::sort(TzIds_.begin(), TzIds_.end());
        TzIds_.erase(std::unique(TzIds_.begin(), TzIds_.end()), TzIds_.end());

        for (i64 seconds : {41, 42, 43}) {
            for (auto tzId : TzIds_) {
                Keys_.push_back({seconds, tzId});
            }
        }
    }

    static TTableSchemaPtr MakeSchema(bool tzAsTuple, bool optional = false)
    {
        TLogicalTypePtr type = SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64);
        if (optional) {
            type = OptionalLogicalType(std::move(type));
        }
        if (tzAsTuple) {
            type = TaggedLogicalType(TzAsTupleTag, std::move(type));
        }
        return New<TTableSchema>(std::vector{
            TColumnSchema("k", std::move(type)).SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("v", EValueType::Int64)});
    }

    std::vector<NChunkClient::TReadRange> Infer(const TTableSchemaPtr& schema, const char* predicate) const
    {
        auto context = DB::Context::createCopy(GetGlobalContext());
        context->makeQueryContext();

        auto conversionSettings = TConversionSettings::Create(TCompositeSettings::Create(true));
        auto columns = DB::ColumnsDescription(ToNamesAndTypesList(*schema, conversionSettings));
        auto storage = std::make_shared<DB::StorageDummy>(DB::StorageID{"YT", "test"}, columns);
        auto tableNode = std::make_shared<DB::TableNode>(storage, context);

        DB::ParserExpressionWithOptionalAlias parser(false);
        auto predicateAst = DB::parseQuery(parser, predicate, /*maxQuerySize*/ 0, /*maxQueryDepth*/ 0, /*max_parser_backtracks*/ 0);
        auto queryTree = DB::buildQueryTree(predicateAst, context);

        DB::QueryAnalysisPass queryAnalysisPass(tableNode);
        queryAnalysisPass.run(queryTree, context);

        return InferReadRange(std::move(queryTree), schema, context->getSettingsRef());
    }

    //! Returns a description of rows that match the predicate but are not covered by the ranges.
    std::string FindLostRows(bool tzAsTuple, const char* predicate, const TPredicate& matches, bool optional = false) const
    {
        auto schema = MakeSchema(tzAsTuple, optional);
        auto ranges = Infer(schema, predicate);
        // NB: No inferred ranges means that the whole table is read.
        if (ranges.empty()) {
            return {};
        }

        auto comparator = schema->ToComparator();

        std::string lost;
        for (const auto& key : Keys_) {
            if (!matches(key)) {
                continue;
            }
            auto tzString = NTzTypes::MakeTzString<i64>(key.Seconds * 1'000'000, key.TzId);
            TUnversionedOwningRowBuilder builder;
            builder.AddValue(MakeUnversionedStringValue(tzString, /*id*/ 0));
            auto row = builder.FinishRow();
            auto ytKey = TKey::FromRow(row);

            bool covered = std::any_of(ranges.begin(), ranges.end(), [&] (const NChunkClient::TReadRange& range) {
                return comparator.TestKey(ytKey, range.LowerLimit().KeyBound()) &&
                    comparator.TestKey(ytKey, range.UpperLimit().KeyBound());
            });
            if (!covered) {
                lost += Format("(%v s, tz %v) ", key.Seconds, NTzTypes::GetTzName(key.TzId));
            }
        }
        return lost;
    }

    bool HasInferredRanges(bool tzAsTuple, const char* predicate, bool optional = false) const
    {
        return !Infer(MakeSchema(tzAsTuple, optional), predicate).empty();
    }
};

TEST_F(TTzReadRangeInferenceTest, PlainMode)
{
    struct TCase
    {
        const char* Predicate;
        TPredicate Matches;
    };
    std::vector<TCase> cases = {
        {"k = toDateTime64(42, 6)", [] (const TTzKey& key) { return key.Seconds == 42; }},
        {"k >= toDateTime64(42, 6)", [] (const TTzKey& key) { return key.Seconds >= 42; }},
        {"k <= toDateTime64(42, 6)", [] (const TTzKey& key) { return key.Seconds <= 42; }},
        {"k > toDateTime64(42, 6)", [] (const TTzKey& key) { return key.Seconds > 42; }},
        {"k < toDateTime64(42, 6)", [] (const TTzKey& key) { return key.Seconds < 42; }},
        {"k in (toDateTime64(42, 6), toDateTime64(43, 6))", [] (const TTzKey& key) { return key.Seconds == 42 || key.Seconds == 43; }},
        {"k between toDateTime64(42, 6) and toDateTime64(43, 6)", [] (const TTzKey& key) { return key.Seconds >= 42 && key.Seconds <= 43; }},
        {"k = toDateTime64(42, 6, 'Asia/Tokyo')", [] (const TTzKey& key) { return key.Seconds == 42; }},
        {"k != toDateTime64(42, 6)", [] (const TTzKey& key) { return key.Seconds != 42; }},
        {"not (k = toDateTime64(42, 6))", [] (const TTzKey& key) { return key.Seconds != 42; }},
        {"not (k >= toDateTime64(42, 6))", [] (const TTzKey& key) { return key.Seconds < 42; }},
        {"k = toDateTime64(42, 6) or k = toDateTime64(41, 6)", [] (const TTzKey& key) { return key.Seconds == 42 || key.Seconds == 41; }},
        {"k = toDateTime64(42, 6) and v = 1", [] (const TTzKey& key) { return key.Seconds == 42; }},
    };
    for (const auto& [predicate, matches] : cases) {
        EXPECT_TRUE(HasInferredRanges(/*tzAsTuple*/ false, predicate)) << predicate;
        EXPECT_EQ(FindLostRows(/*tzAsTuple*/ false, predicate, matches), "") << predicate;
    }

    // Ranges are still narrowed down to the matching time values: all the other rows are not covered.
    auto notCovered = FindLostRows(/*tzAsTuple*/ false, "k = toDateTime64(42, 6)", [] (const TTzKey& key) { return key.Seconds != 42; });
    for (const auto& key : Keys_) {
        auto description = Format("(%v s, tz %v) ", key.Seconds, NTzTypes::GetTzName(key.TzId));
        EXPECT_EQ(notCovered.find(description) != std::string::npos, key.Seconds != 42) << description;
    }

    // NB: CH drops NULL from the set.
    EXPECT_EQ(FindLostRows(/*tzAsTuple*/ false, "k in (toDateTime64(42, 6), NULL)", [] (const TTzKey& key) { return key.Seconds == 42; }), "");
}

TEST_F(TTzReadRangeInferenceTest, TupleMode)
{
    auto tokyo = NTzTypes::GetTzIndex("Asia/Tokyo");
    auto tuple = [&] (i64 seconds) {
        return Format("tuple(toDateTime64(%v, 6), toUInt16(%v))", seconds, tokyo);
    };
    auto less = [&] (const TTzKey& key, i64 seconds) {
        return std::tie(key.Seconds, key.TzId) < std::tuple(seconds, tokyo);
    };
    auto equal = [&] (const TTzKey& key, i64 seconds) {
        return key.Seconds == seconds && key.TzId == tokyo;
    };

    struct TCase
    {
        std::string Predicate;
        TPredicate Matches;
    };
    std::vector<TCase> cases = {
        {"k = " + tuple(42), [&] (const TTzKey& key) { return equal(key, 42); }},
        {"k >= " + tuple(42), [&] (const TTzKey& key) { return !less(key, 42); }},
        {"k <= " + tuple(42), [&] (const TTzKey& key) { return less(key, 42) || equal(key, 42); }},
        {"k > " + tuple(42), [&] (const TTzKey& key) { return !less(key, 42) && !equal(key, 42); }},
        {"k < " + tuple(42), [&] (const TTzKey& key) { return less(key, 42); }},
    };
    for (const auto& [predicate, matches] : cases) {
        EXPECT_TRUE(HasInferredRanges(/*tzAsTuple*/ true, predicate.c_str(), /*optional*/ false)) << predicate;
        EXPECT_TRUE(HasInferredRanges(/*tzAsTuple*/ true, predicate.c_str(), /*optional*/ true)) << predicate;

        EXPECT_EQ(FindLostRows(/*tzAsTuple*/ true, predicate.c_str(), matches, /*optional*/ false), "") << predicate;
        EXPECT_EQ(FindLostRows(/*tzAsTuple*/ true, predicate.c_str(), matches, /*optional*/ true), "") << predicate;
    }

    // Predicates on the value element only and IN with tuples are not converted, so the whole table is read.
    // TODO(ivanzhukov): Support them to narrow down read ranges.
    for (const auto& predicate : {
        std::string("k.value = toDateTime64(42, 6)"),
        std::string("tupleElement(k, 'value') >= toDateTime64(42, 6)"),
        std::string("k in (" + tuple(42) + ", " + tuple(43) + ")"),
    }) {
        EXPECT_FALSE(HasInferredRanges(/*tzAsTuple*/ true, predicate.c_str(), /*optional*/ false)) << predicate;
        EXPECT_FALSE(HasInferredRanges(/*tzAsTuple*/ true, predicate.c_str(), /*optional*/ true)) << predicate;
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NClickHouseServer
