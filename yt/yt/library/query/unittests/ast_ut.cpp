#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/library/query/base/ast.h>
#include <yt/yt/library/query/base/query_preparer.h>

#include <bit>
#include <cmath>
#include <limits>

namespace NYT::NQueryClient {
namespace {

using namespace NQueryClient::NAst;
using NQueryClient::NAst::TExpressionPtr;
using NQueryClient::NAst::TQuery;

////////////////////////////////////////////////////////////////////////////////

class TAstFormatTest
    : public ::testing::Test
{
protected:
    void TestExpression(TStringBuf source)
    {
        auto parsedSource1 = ParseSource(source, EParseMode::Expression);
        if (auto lit = std::get<TExpressionPtr>(parsedSource1->AstHead.Ast)->As<TLiteralExpression>()) {
            if (auto* s = std::get_if<std::string>(&lit->Value)) {
                Cout << "Found: " << *s << Endl;
            }
        }
        auto formattedSource = FormatExpression(*std::get<TExpressionPtr>(parsedSource1->AstHead.Ast));
        auto parsedSource2 = ParseSource(formattedSource, EParseMode::Expression);
        EXPECT_TRUE(*std::get<TExpressionPtr>(parsedSource1->AstHead.Ast) == *std::get<TExpressionPtr>(parsedSource2->AstHead.Ast))
            << source << " -> " << formattedSource;
    }

    void TestQuery(TStringBuf source)
    {
        auto parsedSource1 = ParseSource(source, EParseMode::Query);
        auto formattedSource = FormatQuery(std::get<NAst::TQuery>(parsedSource1->AstHead.Ast));
        auto parsedSource2 = ParseSource(formattedSource, EParseMode::Query);
        EXPECT_TRUE(std::get<NAst::TQuery>(parsedSource1->AstHead.Ast) == std::get<NAst::TQuery>(parsedSource2->AstHead.Ast))
            << source << " -> " << formattedSource;
    }

    void TestConcise(TStringBuf source, TStringBuf expected)
    {
        auto parsedSource = ParseSource(source, EParseMode::Query);
        auto concise = FormatQueryConcise(std::get<NAst::TQuery>(parsedSource->AstHead.Ast));
        EXPECT_EQ(expected, concise);
    }

    std::string ParseAndFormat(TStringBuf source)
    {
        auto parsedSource = ParseSource(source, EParseMode::Query);
        return FormatQuery(std::get<NAst::TQuery>(parsedSource->AstHead.Ast));
    }
};

TEST_F(TAstFormatTest, Id)
{
    EXPECT_EQ("id", FormatId("id"));
    EXPECT_EQ("`0`", FormatId("0"));
    EXPECT_EQ("x0123456789_", FormatId("x0123456789_"));
    EXPECT_EQ("``", FormatId(""));
    EXPECT_EQ("___", FormatId("___"));
    EXPECT_EQ("`offset`", FormatId("offset"));
    EXPECT_EQ("`JOIN`", FormatId("JOIN"));
    EXPECT_EQ("`as`", FormatId("as"));
    EXPECT_EQ("`\\``", FormatId("`"));
}

TEST_F(TAstFormatTest, Reference)
{
    EXPECT_EQ("column", FormatReference(TReference(std::string("column"))));
    EXPECT_EQ("table.column", FormatReference(TReference(std::string("column"), std::string("table"))));
    EXPECT_EQ("`my.column`", FormatReference(TReference(std::string("my.column"))));
    EXPECT_EQ("table.`my.column`", FormatReference(TReference(std::string("my.column"), std::string("table"))));
    EXPECT_EQ("my.column", InferColumnName(TReference(std::string("my.column"))));
    EXPECT_EQ("table.my.column", InferColumnName(TReference(std::string("my.column"), std::string("table"))));
}

TEST_F(TAstFormatTest, LiteralValue)
{
    EXPECT_EQ("null", FormatLiteralValue(TLiteralValue(std::in_place_type_t<TNullLiteralValue>())));
    EXPECT_EQ("0", FormatLiteralValue(TLiteralValue(std::in_place_type_t<i64>(), 0)));
    EXPECT_EQ("123", FormatLiteralValue(TLiteralValue(std::in_place_type_t<i64>(), 123)));
    EXPECT_EQ("9223372036854775807", FormatLiteralValue(TLiteralValue(std::in_place_type_t<i64>(), std::numeric_limits<i64>::max())));
    EXPECT_EQ("-9223372036854775808", FormatLiteralValue(TLiteralValue(std::in_place_type_t<i64>(), std::numeric_limits<i64>::min())));
    EXPECT_EQ("-123", FormatLiteralValue(TLiteralValue(std::in_place_type_t<i64>(), -123)));
    EXPECT_EQ("0u", FormatLiteralValue(TLiteralValue(std::in_place_type_t<ui64>(), 0)));
    EXPECT_EQ("123u", FormatLiteralValue(TLiteralValue(std::in_place_type_t<ui64>(), 123)));
    EXPECT_EQ("18446744073709551615u", FormatLiteralValue(TLiteralValue(std::in_place_type_t<ui64>(), std::numeric_limits<ui64>::max())));
    EXPECT_EQ("3.14", FormatLiteralValue(TLiteralValue(std::in_place_type_t<double>(), 3.14)));
    EXPECT_EQ("0.", FormatLiteralValue(TLiteralValue(0.0)));
    EXPECT_EQ("-0.", FormatLiteralValue(TLiteralValue(-0.0)));
    EXPECT_EQ("1.", FormatLiteralValue(TLiteralValue(1.0)));
    EXPECT_EQ("\"\"", FormatLiteralValue(TLiteralValue(std::in_place_type_t<std::string>(), "")));
    EXPECT_EQ("\"\\\\\"", FormatLiteralValue(TLiteralValue(std::in_place_type_t<std::string>(), "\\")));
    EXPECT_EQ("\"hello\"", FormatLiteralValue(TLiteralValue(std::in_place_type_t<std::string>(), "hello")));
}

TEST_F(TAstFormatTest, NanLiteral)
{
    auto nan = std::numeric_limits<double>::quiet_NaN();
    auto expression = TLiteralExpression(TSourceLocation(), nan);
    auto formatted = FormatExpression(expression);
    EXPECT_EQ("parse_double('%nan')", formatted);
    EXPECT_NO_THROW(ParseSource(formatted, EParseMode::Expression));
    EXPECT_TRUE(expression == TLiteralExpression(TSourceLocation(), nan));

    EXPECT_THROW_THAT(
        FormatLiteralValue(TLiteralValue(nan)),
        ::testing::HasSubstr("NaN is not supported in query literals"));
}

TEST_F(TAstFormatTest, NanPlaceholder)
{
    EXPECT_THROW_THAT(
        ParseSource("{value}", EParseMode::Expression, NYson::TYsonStringBuf("{value=%nan}")),
        ::testing::HasSubstr("NaN is not supported in query literals"));
}

class TDoubleLiteralFormatTest
    : public TAstFormatTest
    , public ::testing::WithParamInterface<double>
{
protected:
    void ExpectLiteralValue(TStringBuf source, NYson::TYsonStringBuf placeholderValues = {})
    {
        SCOPED_TRACE(source);
        auto parsedSource = ParseSource(source, EParseMode::Expression, placeholderValues);
        const auto* expression = std::get<TExpressionPtr>(parsedSource->AstHead.Ast)->As<TInExpression>();
        ASSERT_TRUE(expression);
        ASSERT_EQ(1, std::ssize(expression->Values));
        ASSERT_EQ(1, std::ssize(expression->Values[0]));

        const auto* value = std::get_if<double>(&expression->Values[0][0]);
        ASSERT_TRUE(value);
        EXPECT_EQ(std::bit_cast<ui64>(GetParam()), std::bit_cast<ui64>(*value));
    }
};

TEST_P(TDoubleLiteralFormatTest, RoundTrip)
{
    auto formatted = FormatLiteralValue(TLiteralValue(GetParam()));
    ExpectLiteralValue(Format("x in (%v)", formatted));
    TestExpression(formatted);
    TestQuery(Format("%v from t", formatted));
}

TEST_P(TDoubleLiteralFormatTest, Placeholder)
{
    auto placeholders = NYTree::BuildYsonStringFluently()
        .BeginMap()
            .Item("value").Value(GetParam())
        .EndMap();
    ExpectLiteralValue("x in ({value})", placeholders);
}

TEST_P(TDoubleLiteralFormatTest, ListPlaceholder)
{
    auto placeholders = NYTree::BuildYsonStringFluently()
        .BeginMap()
            .Item("values").BeginList()
                .Item().Value(GetParam())
            .EndList()
        .EndMap();
    ExpectLiteralValue("x in {values}", placeholders);
}

INSTANTIATE_TEST_SUITE_P(
    DoubleLiterals,
    TDoubleLiteralFormatTest,
    ::testing::Values(
        0.0,
        -0.0,
        1.0,
        -1.0,
        3.14,
        1.2345678901234567,
        -1.2345678901234567,
        std::nextafter(/*from*/ 1.0, /*to*/ 0.0),
        std::nextafter(/*from*/ 1.0, /*to*/ 2.0),
        1e-7,
        -1e-7,
        1e-20,
        -1e-20,
        1e20,
        -1e20,
        1e21,
        -1e21,
        std::numeric_limits<double>::min(),
        -std::numeric_limits<double>::min(),
        std::numeric_limits<double>::max(),
        std::numeric_limits<double>::lowest(),
        std::numeric_limits<double>::denorm_min(),
        -std::numeric_limits<double>::denorm_min(),
        std::numeric_limits<double>::infinity(),
        -std::numeric_limits<double>::infinity()));

TEST_F(TAstFormatTest, DoubleExpressions)
{
    TestExpression("x = 0.3333333333333333");
    TestExpression("x > 0.000000001");
    TestExpression("x between 0.0000001 and 1.0000004");
    TestExpression("x in (0.1000001, 0.1000004)");
    TestExpression("a in (1.2345678901234567, -1e-20, 1e20, inf, -inf)");
    TestExpression("(a, b) in ((1.2345678901234567, 1.0), (1e-20, -0.0))");
    TestExpression("a between -1.2345678901234567 and 1.2345678901234567");
    TestExpression("(a, b) between ((1e-20, 1.0) and (1.2345678901234567, 2.0))");
    TestExpression("transform(a, (1.2345678901234567, 1e20), (-1e-20, 1.0), 1.2345678901234567)");
    TestQuery("x from [//t] where x = 0.3333333333333333");
    TestQuery("1.2345678901234567 from t where a in (1e-20, 1e20) and b between -1e-20 and 1e-20");
}

TEST_F(TAstFormatTest, Expression)
{
    TestExpression("\"dochelper.Физ\\\\. Лицо\"");
    TestExpression("a");
    TestExpression("a + b");
    TestExpression("a - b");
    TestExpression("a * b");
    TestExpression("a / b");
    TestExpression("a % b");
    TestExpression("-a");
    TestExpression("a or b");
    TestExpression("a and b");
    TestExpression("not a");
    TestExpression("a < b");
    TestExpression("a > b");
    TestExpression("a <= b");
    TestExpression("a >= b");
    TestExpression("a = b");
    TestExpression("(a, b) > (1, 2)");
    TestExpression("a != b");
    TestExpression("-a in (1)");
    TestExpression("not (a in (1))");
    TestExpression("(a + b) in (1)");
    TestExpression("a in (1)");
    TestExpression("a in (1, 2)");
    TestExpression("a in (1, 2, 3)");
    TestExpression("a in ((1))");
    TestExpression("a in ((1), (2))");
    TestExpression("a in ((1, 2), (2, 3))");
    TestExpression("(a,b) in ((1, 2), (2, 3))");
    TestExpression("transform(a, (1, 2), (2, 3))");
    TestExpression("transform((a, b), ((1, 2), (2, 3)), (\"x\", \"y\"))");
    TestExpression("transform((a, b), ((1, 2), (2, 3)), (\"x\", \"y\"), a + 1)");
    TestExpression("case when c1 then r1 end");
    TestExpression("case when c1 then r1 when c2 then r2 end");
    TestExpression("case when c1 then r1 when c2 then r2 else r3 end");
    TestExpression("case x when c1 then r1 end");
    TestExpression("case x when c1 then r1 when c2 then r2 end");
    TestExpression("case x when c1 then r1 when c2 then r2 else r3 end");
    TestExpression("a * (b + c)");
    TestExpression("a * b + c");
    TestExpression("0");
    TestExpression("null");
    TestExpression("#");
    TestExpression("a & b");
    TestExpression("a | b");
    TestExpression("~a");
    TestExpression("f()");
    TestExpression("f(a)");
    TestExpression("f(a, b)");
    TestExpression("f(a, b, c)");
    TestExpression("(a + 1 as x) * x");
    TestExpression("([x-y] as [x-y])");
    TestExpression("(`x-y` as `x-y`)");
    TestExpression("`\\``");
    TestExpression("[`]");
    TestExpression("`[`");
    TestExpression("`]`");
    TestExpression("`[]`");
    TestExpression("`][`");
    TestExpression("`]]]`");
    TestExpression("`[[[`");
    TestExpression("(`x \\- y` as `x \\- y`)");
    TestExpression("[a]");
    TestExpression("`a`");
    TestExpression("`\\n \\x42 \\u2019 \\` `");
    TestExpression("[t.a]");
    TestExpression("`t.a`");
    TestExpression("t.[a]");
    TestExpression("t.`a`");
    TestExpression("[t.a] + b");
    TestExpression("`t.a` + b");
    TestExpression("t.[a] + b");
    TestExpression("t.`a` + b");
}

TEST_F(TAstFormatTest, Query)
{
    TestQuery("* from t");
    TestQuery("a from t");
    TestQuery("a, b from t");
    TestQuery("t.a, t.b from t");
    TestQuery("* from t where key > 0");
    TestQuery("* from t with index table_index");
    TestQuery("* from t order by key");
    TestQuery("* from t order by key asc");
    TestQuery("* from t order by key desc");
    TestQuery("* from t order by key1 asc, key2 desc");
    TestQuery("* from t group by key");
    TestQuery("* from t group by key1, key2");
    TestQuery("* from t group by 0 as x");
    TestQuery("* from t group by a + b as y, b * c as z");
    TestQuery("* from t group by a with totals");
    TestQuery("* from t group by a with totals having b > 0");
    TestQuery("* from t group by a having b > 0 with totals");
    TestQuery("* from t order by key offset 100");
    TestQuery("* from t order by key offset 100 limit 100");
    TestQuery("* from t limit 100");
    TestQuery("* from t t_alias");
    TestQuery("* from t as t_alias");
    TestQuery("* from t1 join t2 using a, b");
    TestQuery("* from t1 join t2 using a, b and a > b");
    TestQuery("* from t1 left join t2 using a, b and a > b");
    TestQuery("* from t1 left join t2 on a = b");
    TestQuery("* from t1 left join t2 on t1.a = t2.b");
    TestQuery("* from t1 left join t2 on a = b and c > d");
    TestQuery("* from t1 left join t2 on a = b join t3 using x");
    TestQuery("* from t1 left join t2 on (a1, a2) = (b1, b2) join t3 using x");
    TestQuery("* from t1 array join a1 as u1, a2 as u2 and u1 != 2");
    TestQuery("* from t1 left array join a1 + a2 as u1, b1 as u2");
    TestQuery("(select * from (y)) from t1");
    EXPECT_THAT(
        ParseAndFormat("(select x, y from (xs as x, ys as y)) from t1"),
        testing::HasSubstr("FROM ((xs as x), (ys as y))"));
    TestQuery("* from t1 left join t2 with hint \"{require_sync_replica=%false;}\" using x");
    EXPECT_NE(
        ParseAndFormat("* from t1 left join t2 with hint \"{require_sync_replica=%false;}\" using x"),
        ParseAndFormat("* from t1 left join t2 using x"));
}

TEST_F(TAstFormatTest, JoinPredicateOr)
{
    TestQuery("* from t1 join t2 on t1.a = t2.b and (t2.c > 0 or is_null(t2.c))");
    TestQuery("* from t1 left join t2 on t1.a = t2.b and ((t2.StartDate <= 1 and t2.EndDate >= 2) or is_null(t2.b)) join t3 using a");
    TestQuery("* from t1 join t2 using a and (b > 0 or is_null(b))");
    TestQuery("* from t1 left join t2 using a and (b > 0 or c > 0) where a > 0");
    TestQuery("* from t1 array join a as x and (x > 0 or is_null(x))");
    TestQuery("* from t1 left array join a as x and (x > 0 or is_null(x))");
    TestQuery("* from (select * from t1 join t2 on t1.a = t2.b and (t2.c > 0 or is_null(t2.c))) as q");
}

TEST_F(TAstFormatTest, Subquery)
{
    TestQuery("* from (select * from t)");
    TestQuery("q.x from (select a + 1 as x from t) as q");
    TestQuery("* from (select * from (select * from t) as inner_query) as outer_query");
}

TEST(TAstTest, SubqueryEquality)
{
    auto areEqual = [] (TStringBuf lhs, TStringBuf rhs) {
        auto parsedLhs = ParseSource(lhs, EParseMode::Query);
        auto parsedRhs = ParseSource(rhs, EParseMode::Query);
        return
            std::get<TQuery>(parsedLhs->AstHead.Ast) ==
            std::get<TQuery>(parsedRhs->AstHead.Ast);
    };

    EXPECT_TRUE(areEqual("* from (select * from t) as q", "* from (select * from t) as q"));
    EXPECT_FALSE(areEqual("* from (select * from t) as q", "* from (select * from s) as q"));
    EXPECT_FALSE(areEqual("* from (select * from t) as q", "* from (select * from t) as r"));
    EXPECT_FALSE(areEqual("* from (select * from t) as q", "* from (select * from t)"));
    EXPECT_FALSE(areEqual("* from (select a from t) as q", "* from (select b from t) as q"));
    EXPECT_FALSE(areEqual("* from (select * from t where a > 0)", "* from (select * from t where a > 1)"));
    EXPECT_FALSE(areEqual("* from (select * from t)", "* from t"));
    EXPECT_FALSE(areEqual("* from t", "* from (select * from t)"));
    EXPECT_FALSE(areEqual(
        "* from (select * from (select * from t))",
        "* from (select * from (select * from s))"));
}

TEST_F(TAstFormatTest, Concise)
{
    TestConcise("* from t where a = \"0123456789abcdef\"", "* FROM t WHERE (a)=(\"0123456789abcdef\")");
    TestConcise("* from t where a = \"0123456789abcdefg\"", "* FROM t WHERE (a)=(\"01234567 ..[17]\")");
    TestConcise("a, b, c from t", "a, b, c FROM t");
    TestConcise("a, b, c, d from t", "a, b ..[4] FROM t");
    TestConcise("* from t where (a, b, c, d) > (1, 2, 3, 4)", "* FROM t WHERE (a, b ..[4])>(1, 2 ..[4])");
    TestConcise("* from t group by a, b, c, d", "* FROM t GROUP BY a, b ..[4]");
    TestConcise("* from t array join a as a1, b as b2, c as c3, d as d4", "* FROM t ARRAY JOIN a AS a1, b AS b2 ..[4]");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NQueryClient
