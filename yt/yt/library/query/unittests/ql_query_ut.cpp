#include "udf/short_invalid_ir.h"
#include "udf/long_invalid_ir.h"

#include <yt/yt/library/query/unittests/evaluate/test_evaluate.h>

#include <yt/yt/library/query/base/query.h>
#include <yt/yt/library/query/base/query_preparer.h>
#include <yt/yt/library/query/base/functions.h>

#include <yt/yt/library/query/engine_api/builtin_function_profiler.h>
#include <yt/yt/library/query/engine_api/append_function_implementation.h>
#include <yt/yt/library/query/engine_api/column_evaluator.h>
#include <yt/yt/library/query/engine_api/config.h>
#include <yt/yt/library/query/engine_api/coordinator.h>
#include <yt/yt/library/query/engine_api/query_engine_config.h>
#include <yt/yt/library/query/engine_api/range_inferrer.h>

#include <yt/yt/library/query/engine/folding_profiler.h>
#include <yt/yt/library/query/engine/functions_cg.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <util/system/sanitizers.h>

#include <util/string/split.h>
#include <util/string/strip.h>
#include <util/string/subst.h>

#include <library/cpp/resource/resource.h>

#include <tuple>

// Tests:
// TQueryPrepareTest
// TJobQueryPrepareTest
// TQueryCoordinateTest
// TQueryEvaluateTest

namespace NYT::NQueryClient {
namespace {

////////////////////////////////////////////////////////////////////////////////

using namespace NConcurrency;
using namespace NYson;

using NCodegen::EExecutionBackend;

YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, Logger, "TestLogger");

TEnumIndexedArray<EExecutionBackend, TSharedRef> GetTestUdfImplementationFiles(TStringBuf name)
{
    auto result = TEnumIndexedArray<EExecutionBackend, TSharedRef>();
    result[EExecutionBackend::Native] = TSharedRef::FromString(::NResource::Find(std::string("/llvm_bc/") + std::string(name)));
    return result;
}

////////////////////////////////////////////////////////////////////////////////

class TQueryPrepareTest
    : public ::testing::Test
{
protected:
    void SetUp() override
    {
        ActionQueue_ = New<TActionQueue>("PrepareTest");
    }

    void TearDown() override
    {
        ActionQueue_->Shutdown();
    }

    template <class TMatcher>
    void ExpectPrepareThrowsWithDiagnostics(
        TStringBuf query,
        TMatcher matcher,
        TYsonStringBuf placeholderValues = {},
        TPreparePlanFragmentOptions options = {.BuilderVersion = DefaultExpressionBuilderVersion})
    {
        EXPECT_THROW_THAT(
            NConcurrency::WaitFor(BIND([&] {
                ParseAndPreparePlanFragment(&PrepareMock_, query, placeholderValues, options);
            })
            .AsyncVia(ActionQueue_->GetInvoker())
            .Run())
            .ThrowOnError(),
            matcher);
    }

    StrictMock<TPrepareCallbacksMock> PrepareMock_;
    TActionQueuePtr ActionQueue_;
};

std::string MakeQueryWithProjectionCount(int projectionCount)
{
    std::string query;
    for (int index = 0; index < projectionCount; ++index) {
        if (index > 0) {
            query += ", ";
        }
        query += Format("%v AS projection_%v", index, index);
    }
    query += " FROM [//t]";
    return query;
}

TEST_F(TQueryPrepareTest, ProjectionCountLimit)
{
    auto queryEngineConfig = New<TQueryEngineDynamicConfig>();

    ExpectPrepareThrowsWithDiagnostics(
        MakeQueryWithProjectionCount(10251),
        HasSubstr("Maximum projection count exceeded"),
        {},
        {
            .BuilderVersion = DefaultExpressionBuilderVersion,
            .MaxProjectionCount = queryEngineConfig->MaxProjectionCount,
        });
}

TEST_F(TQueryPrepareTest, BadSyntax)
{
    ExpectPrepareThrowsWithDiagnostics(
        "bazzinga mu ha ha ha",
        HasSubstr("syntax error"));
}

TEST_F(TQueryPrepareTest, UnmatchedQuote)
{
    ExpectPrepareThrowsWithDiagnostics(
        "a FROM [//t]\" limit 1",
        HasSubstr("Unexpected end of query text"));
}

TEST_F(TQueryPrepareTest, BadWhere)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "* from [//t] where (a = 1, b = 2)",
        HasSubstr("Expecting scalar expression"));
}

TEST_F(TQueryPrepareTest, BadTableName)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//bad/table"))
        .WillOnce(&RaiseTableNotFound);

    ExpectPrepareThrowsWithDiagnostics(
        "a, b from [//bad/table]",
        HasSubstr("Could not find table //bad/table"));
}

TEST_F(TQueryPrepareTest, BadColumnNameInProject)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "foo from [//t]",
        HasSubstr("Undefined reference \"foo\""));
}

TEST_F(TQueryPrepareTest, BadColumnNameInFilter)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "k from [//t] where bar = 1",
        HasSubstr("Undefined reference \"bar\""));
}

TEST_F(TQueryPrepareTest, BadTypecheck)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "k from [//t] where a > \"xyz\"",
        ContainsRegex("Type mismatch in expression"));
}

TEST_F(TQueryPrepareTest, KeywordAlias)
{
    const auto Keywords = {
        "select",
        "from",
        "where",
        "having",
        "offset",
        "limit",
        "join",
        "array",
        "using",
        "asc",
        "desc",
        "left",
        "as",
        "on",
        "and",
        "or",
        "is",
        "not",
        "null",
        "between",
        "in",
        "transform",
        "like",
        "ilike",
        "rlike",
        "regexp",
        "escape",
        "false",
        "true",
        "case",
        "when",
        "then",
        "else",
        "end",
        "inf",
        "cast",
    };

    for (const auto* keyword : Keywords) {
        ExpectPrepareThrowsWithDiagnostics(
            Format("k as %v from [//t]", keyword),
            HasSubstr("unexpected keyword"));
    }
}

TEST_F(TQueryPrepareTest, AnyInNull)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("any_value", EValueType::Any).SetRequired(false),
        }))));

    ExpectPrepareThrowsWithDiagnostics(
        "* from [//t] where any_value in (#)",
        ContainsRegex("Cannot use expression of type"));
}

#if !defined(_asan_enabled_) && !defined(_msan_enabled_)

TEST_F(TQueryPrepareTest, TooBigQuery)
{
    std::string query = "k from [//t] where a ";
    for (int i = 0; i < 50; ++i) {
        query += "+ " + std::to_string(i);
    }
    query += " > 0";

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        query,
        ContainsRegex("Maximum expression depth exceeded"));
}

TEST_F(TQueryPrepareTest, TooBigQuery2)
{
    auto query = TStringBuf(R"(
        * from [//t]
        where
        (a = 3735 and s = 'd0b160b8-1d27-40ad-8cad-1b69c2187195') or
        (a = 4193 and s = 'd2c05a2c-fdee-4417-b2dd-cf58a51a6db2') or
        (a = 4365 and s = '07d1c433-3a42-473a-9d8f-45f21001dbe5') or
        (a = 4363 and s = 'f0168ae8-8f75-4dee-b113-510c43f2df30') or
        (a = 4346 and s = '4f1cf6d9-999b-4d9e-95c0-55b45ec96573') or
        (a = 4334 and s = '9db5716a-89ef-4a0b-bfe3-f0785f31f5f9') or
        (a = 4340 and s = '8b2b0701-8bd2-44ca-b90b-a9186acadcaf') or
        (a = 4329 and s = 'f0dbede6-ca7f-4e31-9e5e-2de9eb0dd672') or
        (a = 4211 and s = '4b10bebc-8633-4a2c-bb23-05abac483c54') or
        (a = 4351 and s = '64517493-57d5-4f1b-9fdb-393105b3fce7') or
        (a = 4321 and s = '4054e543-6119-4146-8922-3c026109eada') or
        (a = 4204 and s = '9d024b07-85c0-4939-bcea-22948812835f') or
        (a = 4315 and s = '9977f359-c8a8-499e-9af9-15326a90fcc8') or
        (a = 3954 and s = 'c08cb9ef-7797-4ab9-aa53-25fc43f1a7f6') or
        (a = 4338 and s = '06e00ee8-ec64-4aee-9ce2-986559edcc08') or
        (a = 4214 and s = 'b465b4ab-e4e7-46c1-aaac-22817ca6df82') or
        (a = 4344 and s = '6850e940-8afb-4b7e-b428-92996e0d7cc3') or
        (a = 4240 and s = 'd18fe358-6fb4-473e-bf26-496c860cfde1') or
        (a = 4337 and s = 'ddd125eb-2c07-4a8b-b8d2-295356df2253') or
        (a = 4348 and s = '8d791558-ec95-4b2d-9c17-f72e530c30ec') or
        (a = 4339 and s = '73ec1c2a-9258-4ffc-b875-c0f7ac58e1ba') or
        (a = 4343 and s = '79e4a031-958c-4905-9b8d-dd6acd18b253') or
        (a = 4328 and s = '8e785bb6-ca13-47fc-b2d7-de6fa86e842f') or
        (a = 4331 and s = '2665d0e0-49b2-416f-9220-c6c67ccec868') or
        (a = 4239 and s = 'b18a4d21-4c4a-43bc-a7d5-15007c43fd18') or
        (a = 4238 and s = '04720557-55ca-4e0c-be87-332eb43e6274') or
        (a = 4255 and s = 'c731fc35-b7b7-44ff-9075-3c2c2ec500ce') or
        (a = 4327 and s = 'ad9a16a0-129f-48db-9105-06919a24eb3f') or
        (a = 4335 and s = '94ee4985-c05d-4772-991c-781e1602ba0e') or
        (a = 4342 and s = '38db2da1-ea4d-40ba-85a3-beac8f7fc055') or
        (a = 4191 and s = 'a5f3264f-73fe-43bc-972d-97c51710f395') or
        (a = 4341 and s = '32f885b2-63dd-40b2-b8b5-9d2ed7221235') or
        (a = 4347 and s = '8ac67959-3e04-420f-bda5-a4bf5b45ea03') or
        (a = 4353 and s = 'ec994ea3-5cf8-4951-a409-8a04ad1cffaf') or
        (a = 4354 and s = '644f26c6-f4ee-4cac-8885-807be11941c3') or
        (a = 4212 and s = '322c92c1-4d3d-463d-8001-97557e9e93f9') or
        (a = 4325 and s = '932c592b-6ec4-4ec8-a4bd-79c4900996ab') or

        (a = 3735 and s = 'd0b160b8-1d27-40ad-8cad-1b69c2187195') or
        (a = 4193 and s = 'd2c05a2c-fdee-4417-b2dd-cf58a51a6db2') or
        (a = 4365 and s = '07d1c433-3a42-473a-9d8f-45f21001dbe5') or
        (a = 4363 and s = 'f0168ae8-8f75-4dee-b113-510c43f2df30') or
        (a = 4346 and s = '4f1cf6d9-999b-4d9e-95c0-55b45ec96573') or
        (a = 4334 and s = '9db5716a-89ef-4a0b-bfe3-f0785f31f5f9') or
        (a = 4340 and s = '8b2b0701-8bd2-44ca-b90b-a9186acadcaf') or
        (a = 4329 and s = 'f0dbede6-ca7f-4e31-9e5e-2de9eb0dd672') or
        (a = 4211 and s = '4b10bebc-8633-4a2c-bb23-05abac483c54') or
        (a = 4351 and s = '64517493-57d5-4f1b-9fdb-393105b3fce7') or
        (a = 4321 and s = '4054e543-6119-4146-8922-3c026109eada') or
        (a = 4204 and s = '9d024b07-85c0-4939-bcea-22948812835f') or
        (a = 4315 and s = '9977f359-c8a8-499e-9af9-15326a90fcc8') or
        (a = 3954 and s = 'c08cb9ef-7797-4ab9-aa53-25fc43f1a7f6') or
        (a = 4338 and s = '06e00ee8-ec64-4aee-9ce2-986559edcc08') or
        (a = 4214 and s = 'b465b4ab-e4e7-46c1-aaac-22817ca6df82') or
        (a = 4344 and s = '6850e940-8afb-4b7e-b428-92996e0d7cc3') or
        (a = 4240 and s = 'd18fe358-6fb4-473e-bf26-496c860cfde1') or
        (a = 4337 and s = 'ddd125eb-2c07-4a8b-b8d2-295356df2253') or
        (a = 4348 and s = '8d791558-ec95-4b2d-9c17-f72e530c30ec') or
        (a = 4339 and s = '73ec1c2a-9258-4ffc-b875-c0f7ac58e1ba') or
        (a = 4343 and s = '79e4a031-958c-4905-9b8d-dd6acd18b253') or
        (a = 4328 and s = '8e785bb6-ca13-47fc-b2d7-de6fa86e842f') or
        (a = 4331 and s = '2665d0e0-49b2-416f-9220-c6c67ccec868') or
        (a = 4239 and s = 'b18a4d21-4c4a-43bc-a7d5-15007c43fd18') or
        (a = 4238 and s = '04720557-55ca-4e0c-be87-332eb43e6274') or
        (a = 4255 and s = 'c731fc35-b7b7-44ff-9075-3c2c2ec500ce') or
        (a = 4327 and s = 'ad9a16a0-129f-48db-9105-06919a24eb3f') or
        (a = 4335 and s = '94ee4985-c05d-4772-991c-781e1602ba0e') or
        (a = 4342 and s = '38db2da1-ea4d-40ba-85a3-beac8f7fc055') or
        (a = 4191 and s = 'a5f3264f-73fe-43bc-972d-97c51710f395') or
        (a = 4341 and s = '32f885b2-63dd-40b2-b8b5-9d2ed7221235') or
        (a = 4347 and s = '8ac67959-3e04-420f-bda5-a4bf5b45ea03') or
        (a = 4353 and s = 'ec994ea3-5cf8-4951-a409-8a04ad1cffaf') or
        (a = 4354 and s = '644f26c6-f4ee-4cac-8885-807be11941c3') or
        (a = 4212 and s = '322c92c1-4d3d-463d-8001-97557e9e93f9') or
        (a = 4325 and s = '932c592b-6ec4-4ec8-a4bd-79c4900996ab'))");

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        query,
        ContainsRegex("Maximum expression depth exceeded"));
}

TEST_F(TQueryPrepareTest, DeeplyNestedSubquery)
{
    constexpr int Depth = 2000;

    std::string query;
    query.reserve(Depth * 20);
    for (int level = 0; level < Depth; ++level) {
        query += "SELECT * FROM (\n";
    }
    query += "SELECT * FROM [//t]";
    for (int level = 0; level < Depth; ++level) {
        query += ")";
    }

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        query,
        HasSubstr("Maximum subquery depth exceeded"));
}

#endif // !defined(_asan_enabled_) && !defined(_msan_enabled_)

TEST_F(TQueryPrepareTest, BigQuery)
{
    auto query = std::string("k from [//t] where a in (0");
    for (int i = 1; i < 1000; ++i) {
        query += ", " + std::to_string(i);
    }
    query += ")";

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ParseAndPreparePlanFragment(&PrepareMock_, query);
}

TEST_F(TQueryPrepareTest, ResultSchemaCollision)
{
    ExpectPrepareThrowsWithDiagnostics(
        "a as x, b as x FROM [//t] WHERE k > 3",
        ContainsRegex("Alias \"x\" has been already used"));
}

TEST_F(TQueryPrepareTest, MisuseAggregateFunction)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "sum(sum(a)) from [//t] group by k",
        ContainsRegex("Misuse of aggregate function"));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "sum(a) from [//t]",
        ContainsRegex("Misuse of aggregate function"));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "argmin(a, a) from [//t]",
        ContainsRegex("Misuse of aggregate function"));
}

TEST_F(TQueryPrepareTest, NullTypeInference)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ParseAndPreparePlanFragment(&PrepareMock_, "null from [//t]");
}

TEST_F(TQueryPrepareTest, AdditionPrecedence)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSimpleSplit())));

    ParseAndPreparePlanFragment(&PrepareMock_, "1 + 2 IN (3, 4, 5) from [//t]");
    ParseAndPreparePlanFragment(&PrepareMock_, "1 + 2 BETWEEN 3 AND 4 from [//t]");
}

TEST_F(TQueryPrepareTest, JoinColumnCollision)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//s"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "a, b from [//t] join [//s] using b",
        ContainsRegex("Ambiguous resolution"));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//s"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "* from [//t] join [//s] using b",
        ContainsRegex("Ambiguous resolution"));
}

TEST_F(TQueryPrepareTest, IncorrectDivision)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "* from [//t] where a = -9223372036854775808 / -1",
        ContainsRegex("Division of INT_MIN by -1"));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "* from [//t] where a = -9223372036854775808 % -1",
        ContainsRegex("Division of INT_MIN by -1"));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    ExpectPrepareThrowsWithDiagnostics(
        "* from [//t] where a = 42 % 0",
        ContainsRegex("Division by zero"));
}

TEST_F(TQueryPrepareTest, SelectColumns)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("h", EValueType::Int64, ESortOrder::Ascending)
                .SetExpression("a"),
            TColumnSchema("a", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("b", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("c", EValueType::Int64),
            TColumnSchema("d", EValueType::Int64)
        }))));

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, "* from [//t]")->Query;
        auto schema = query->GetReadSchema();

        EXPECT_EQ(schema->GetColumnCount(), 5);
        EXPECT_EQ(schema->Columns()[0].Name(), "h");
        EXPECT_EQ(schema->Columns()[1].Name(), "a");
        EXPECT_EQ(schema->Columns()[2].Name(), "b");
        EXPECT_EQ(schema->Columns()[3].Name(), "c");
        EXPECT_EQ(schema->Columns()[4].Name(), "d");
    }

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, "d, c, a from [//t]")->Query;
        auto schema = query->GetReadSchema();

        EXPECT_EQ(schema->GetColumnCount(), 3);
        EXPECT_EQ(schema->Columns()[0].Name(), "a");
        EXPECT_EQ(schema->Columns()[1].Name(), "c");
        EXPECT_EQ(schema->Columns()[2].Name(), "d");
    }
}

TEST_F(TQueryPrepareTest, SortMergeJoin)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//bids"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
        TColumnSchema("hash", EValueType::Int64, ESortOrder::Ascending)
            .SetExpression("int64(farm_hash(cid))"),
        TColumnSchema("cid", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("pid", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("id", EValueType::Int64),
        TColumnSchema("__shard__", EValueType::Int64),
        TColumnSchema("PhraseID", EValueType::Int64),
        TColumnSchema("price", EValueType::Int64),
    }))));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//DirectPhraseStat"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
        TColumnSchema("ExportIDHash", EValueType::Int64, ESortOrder::Ascending)
            .SetExpression("int64(farm_hash(ExportID))"),
        TColumnSchema("ExportID", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("GroupExportID", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("PhraseID", EValueType::Uint64, ESortOrder::Ascending),
        TColumnSchema("UpdateTime", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("Shows", EValueType::Int64),
        TColumnSchema("Clicks", EValueType::Int64),
    }))));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//phrases"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
        TColumnSchema("hash", EValueType::Int64, ESortOrder::Ascending)
            .SetExpression("int64(farm_hash(pid))"),
        TColumnSchema("pid", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("__shard__", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("status", EValueType::Int64),
    }))));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//campaigns"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
        TColumnSchema("hash", EValueType::Int64, ESortOrder::Ascending)
            .SetExpression("int64(farm_hash(cid))"),
        TColumnSchema("cid", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("__shard__", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64),
    }))));

    {
        auto queryString = TStringBuf(R"(* from [//bids] D
            left join [//campaigns] C on D.cid = C.cid
            left join [//DirectPhraseStat] S on (D.cid, D.pid, uint64(D.PhraseID)) = (S.ExportID, S.GroupExportID, S.PhraseID)
            left join [//phrases] P on (D.pid, D.__shard__) = (P.pid, P.__shard__))");

        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;

        EXPECT_EQ(query->JoinClauses.size(), 3u);
        const auto& joinClauses = query->JoinClauses;

        EXPECT_EQ(joinClauses[0]->ForeignKeyPrefix, 2u);
        EXPECT_EQ(joinClauses[0]->CommonKeyPrefix, 2u);

        EXPECT_EQ(joinClauses[1]->ForeignKeyPrefix, 4u);
        EXPECT_EQ(joinClauses[1]->CommonKeyPrefix, 2u);

        EXPECT_EQ(joinClauses[2]->ForeignKeyPrefix, 3u);
        EXPECT_EQ(joinClauses[2]->CommonKeyPrefix, 0u);
    }

    {
        auto queryString = TStringBuf(R"(* from [//bids] D
            left join [//campaigns] C on (D.cid, D.__shard__) = (C.cid, C.__shard__)
            left join [//DirectPhraseStat] S on (D.cid, D.pid, uint64(D.PhraseID)) = (S.ExportID, S.GroupExportID, S.PhraseID)
            left join [//phrases] P on (D.pid, D.__shard__) = (P.pid, P.__shard__))");

        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;

        EXPECT_EQ(query->JoinClauses.size(), 3u);
        const auto& joinClauses = query->JoinClauses;

        EXPECT_EQ(joinClauses[0]->ForeignKeyPrefix, 3u);
        EXPECT_EQ(joinClauses[0]->CommonKeyPrefix, 2u);

        EXPECT_EQ(joinClauses[1]->ForeignKeyPrefix, 4u);
        EXPECT_EQ(joinClauses[1]->CommonKeyPrefix, 2u);

        EXPECT_EQ(joinClauses[2]->ForeignKeyPrefix, 3u);
        EXPECT_EQ(joinClauses[2]->CommonKeyPrefix, 0u);
    }

    {
        auto queryString = TStringBuf(R"(* from [//bids] D
            left join [//DirectPhraseStat] S on (D.cid, D.pid, uint64(D.PhraseID)) = (S.ExportID, S.GroupExportID, S.PhraseID)
            left join [//campaigns] C on (D.cid, D.__shard__) = (C.cid, C.__shard__)
            left join [//phrases] P on (D.pid, D.__shard__) = (P.pid, P.__shard__))");

        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;

        EXPECT_EQ(query->JoinClauses.size(), 3u);
        const auto& joinClauses = query->JoinClauses;

        EXPECT_EQ(joinClauses[0]->ForeignKeyPrefix, 4u);
        EXPECT_EQ(joinClauses[0]->CommonKeyPrefix, 3u);

        EXPECT_EQ(joinClauses[1]->ForeignKeyPrefix, 3u);
        EXPECT_EQ(joinClauses[1]->CommonKeyPrefix, 2u);

        EXPECT_EQ(joinClauses[2]->ForeignKeyPrefix, 3u);
        EXPECT_EQ(joinClauses[2]->CommonKeyPrefix, 0u);
    }
}

TEST_F(TQueryPrepareTest, TableAliasIsKeyword)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//index"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
        TColumnSchema("id", EValueType::String, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::String)
    }))));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//order"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
        TColumnSchema("id", EValueType::String, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::String)
    }))));

    {
        auto queryString = TStringBuf(R"(* from [//index] as index
            join [//order] as order on index.id = order.id)");

        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;

        EXPECT_EQ(query->JoinClauses.size(), 1u);
        const auto& joinClauses = query->JoinClauses;

        EXPECT_EQ(joinClauses[0]->ForeignKeyPrefix, 1u);
        EXPECT_EQ(joinClauses[0]->CommonKeyPrefix, 1u);
    }
}

TEST_F(TQueryPrepareTest, ArrayJoin)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"key", EValueType::Int64},
            {"value", EValueType::Int64},
            {"nested", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32))},
        }))));

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, "key, nested, N FROM [//t] ARRAY JOIN nested AS N")->Query;
        const auto* originalColumn = query->Schema.Original->FindColumn("nested");
        const auto* flattenedColumn = query->JoinClauses[0]->Schema.Original->FindColumn("N");
        EXPECT_EQ(originalColumn->GetWireType(), EValueType::Composite);
        EXPECT_EQ(flattenedColumn->GetWireType(), EValueType::Int64);

        auto schema = query->GetTableSchema();
        const auto* nested = schema->FindColumn("nested");
        const auto* aliased = schema->FindColumn("N");
        EXPECT_EQ(nested->GetWireType(), EValueType::Composite);
        EXPECT_EQ(aliased->GetWireType(), EValueType::Int64);
    }

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, "T.key, T.nested, N FROM [//t] AS T ARRAY JOIN T.nested AS N")->Query;
        const auto* originalColumn = query->Schema.Original->FindColumn("nested");
        const auto* flattenedColumn = query->JoinClauses[0]->Schema.Original->FindColumn("N");
        EXPECT_EQ(originalColumn->GetWireType(), EValueType::Composite);
        EXPECT_EQ(flattenedColumn->GetWireType(), EValueType::Int64);

        auto schema = query->GetTableSchema();
        const auto* nested = schema->FindColumn("T.nested");
        const auto* aliased = schema->FindColumn("N");
        EXPECT_EQ(nested->GetWireType(), EValueType::Composite);
        EXPECT_EQ(aliased->GetWireType(), EValueType::Int64);
    }

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, "T.key FROM [//t] AS T ARRAY JOIN T.nested AS N AND N = 2")->Query;
        const auto* originalColumn = query->Schema.Original->FindColumn("nested");
        const auto* flattenedColumn = query->JoinClauses[0]->Schema.Original->FindColumn("N");
        EXPECT_EQ(originalColumn->GetWireType(), EValueType::Composite);
        EXPECT_EQ(flattenedColumn->GetWireType(), EValueType::Int64);

        EXPECT_TRUE(query->JoinClauses[0]->ForeignJoinedColumns.empty());

        auto schema = query->GetTableSchema();
        const auto* nested = schema->FindColumn("T.nested");
        EXPECT_FALSE(nested);
        const auto* aliased = schema->FindColumn("N");
        EXPECT_FALSE(aliased);
    }

    EXPECT_ANY_THROW(ParseAndPreparePlanFragment(
        &PrepareMock_, "key, nested, N FROM [//t] ARRAY JOIN nested AS N, nested AS N"));

    ParseAndPreparePlanFragment(
        &PrepareMock_,
        "* FROM [//t] AS T ARRAY JOIN T.nested AS N JOIN [//t] AS D ON N = D.key");
}

TEST_F(TQueryPrepareTest, SplitWherePredicateWithJoin)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//a"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("kind", EValueType::String, ESortOrder::Ascending).SetRequired(true),
            TColumnSchema("type", EValueType::String).SetRequired(false),
            TColumnSchema("ride_date", EValueType::String).SetRequired(true),
            TColumnSchema("ride_time", EValueType::String).SetRequired(true),
            TColumnSchema("log_time", EValueType::String).SetRequired(true),
            TColumnSchema("rover", EValueType::String).SetRequired(true),
            TColumnSchema("timestamp", EValueType::Int64).SetRequired(true),
            TColumnSchema("_key", EValueType::String).SetRequired(false),
            TColumnSchema("attributes", EValueType::Any).SetRequired(false),
            TColumnSchema("comment", EValueType::String).SetRequired(false),
            TColumnSchema("created_at", EValueType::Uint64).SetRequired(false),
            TColumnSchema("duration", EValueType::Int64).SetRequired(false),
            TColumnSchema("geo", EValueType::Any).SetRequired(false),
            TColumnSchema("ignore", EValueType::Boolean).SetRequired(false),
            TColumnSchema("investigation_status", EValueType::String).SetRequired(false),
            TColumnSchema("place", EValueType::Any).SetRequired(false),
            TColumnSchema("severity", EValueType::String).SetRequired(false),
            TColumnSchema("status", EValueType::String).SetRequired(false),
            TColumnSchema("tags", EValueType::Any).SetRequired(false),
            TColumnSchema("tickets", EValueType::Any).SetRequired(false),
            TColumnSchema("updated_at", EValueType::Uint64).SetRequired(false)
        }))));


    EXPECT_CALL(PrepareMock_, GetInitialSplit("//b"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("ride_date", EValueType::String, ESortOrder::Ascending).SetRequired(true),
            TColumnSchema("ride_time", EValueType::String, ESortOrder::Ascending).SetRequired(true),
            TColumnSchema("log_time", EValueType::String, ESortOrder::Ascending).SetRequired(true),
            TColumnSchema("rover", EValueType::String, ESortOrder::Ascending).SetRequired(true),
            TColumnSchema("git_branch", EValueType::String).SetRequired(false),
            TColumnSchema("profile", EValueType::String).SetRequired(false),
            TColumnSchema("track", EValueType::String).SetRequired(false),
            TColumnSchema("flag_hardtest", EValueType::Boolean).SetRequired(false),
            TColumnSchema("ride_tags", EValueType::Any).SetRequired(false)
        }))));


    llvm::FoldingSetNodeID id1;
    {
        auto queryString = TStringBuf(R"(
            *
            FROM [//a] e
            LEFT JOIN [//b] l ON (e.ride_date, e.ride_time, e.log_time, e.rover) = (l.ride_date, l.ride_time, l.log_time, l.rover)
            WHERE
            if(NOT is_null(e.tags), list_contains(e.tags, "0"), false) AND (l.profile IN ("")) AND (l.track IN ("")) AND NOT if(NOT is_null(e.tags), list_contains(e.tags, "1"), false)
            ORDER BY e._key DESC OFFSET 0 LIMIT 200
        )");
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;

        auto joinProfilerRegistry1 = TJoinProfilerRegistry({}, {}, nullptr, {});
        for (int joinIndex = 0; joinIndex < std::ssize(query->JoinClauses); ++joinIndex) {
            joinProfilerRegistry1.InsertJoinProfilerOrThrow(joinIndex, MakeNullJoinSubqueryProfiler());
        }
        TCGVariables variables;
        ProfileForBothExecutionBackends(query, &id1, &variables, std::move(joinProfilerRegistry1));
    }

    llvm::FoldingSetNodeID id2;
    {
        auto queryString = TStringBuf(R"(
            *
            FROM [//a] e
            LEFT JOIN [//b] l ON (e.ride_date, e.ride_time, e.log_time, e.rover) = (l.ride_date, l.ride_time, l.log_time, l.rover)
            WHERE
            (l.profile IN ("")) AND (l.track IN ("")) AND if(NOT is_null(e.tags), list_contains(e.tags, "0"), false) AND NOT if(NOT is_null(e.tags), list_contains(e.tags, "1"), false)
            ORDER BY e._key DESC OFFSET 0 LIMIT 200
        )");
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;

        auto joinProfilerRegistry2 = TJoinProfilerRegistry({}, {}, nullptr, {});
        for (int joinIndex = 0; joinIndex < std::ssize(query->JoinClauses); ++joinIndex) {
            joinProfilerRegistry2.InsertJoinProfilerOrThrow(joinIndex, MakeNullJoinSubqueryProfiler());
        }
        TCGVariables variables;
        ProfileForBothExecutionBackends(query, &id2, &variables, std::move(joinProfilerRegistry2));
    }

    EXPECT_EQ(id1, id2);
}

TEST_F(TQueryPrepareTest, DisjointGroupBy)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("a", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("b", EValueType::Int64),
            TColumnSchema("c", EValueType::Int64)
        }))));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//s"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("a", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("b", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("c", EValueType::Int64)
        }))));

    llvm::FoldingSetNodeID id1;
    {
        auto queryString = TStringBuf("* FROM [//t] GROUP by a");
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;

        TCGVariables variables;
        ProfileForBothExecutionBackends(query, &id1, &variables);
    }

    llvm::FoldingSetNodeID id2;
    {
        auto queryString = TStringBuf("* FROM [//s] GROUP by a");
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;

        TCGVariables variables;
        ProfileForBothExecutionBackends(query, &id2, &variables);
    }

    EXPECT_NE(id1, id2);
}

TEST_F(TQueryPrepareTest, RequiredInBinaryOp)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("a", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("b", MakeLogicalType(ESimpleLogicalValueType::Boolean, /*required*/ true)),
        }))));

    auto query = ParseAndPreparePlanFragment(&PrepareMock_, "* from [//t] where a = 3 and b")->Query;

    TCGVariables variables;
    llvm::FoldingSetNodeID id;
    ProfileForBothExecutionBackends(query, &id, &variables);
}

TEST_F(TQueryPrepareTest, GroupByPrimaryKey)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("hash", EValueType::Int64, ESortOrder::Ascending)
                .SetExpression("int64(farm_hash(a))"),
            TColumnSchema("a", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("b", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("v", EValueType::Int64),
        }))));

    {
        auto queryString = TStringBuf("* from [//t] group by hash, a, b");
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;
        EXPECT_TRUE(query->UseDisjointGroupBy);
    }

    {
        auto queryString = TStringBuf("* from [//t] group by a, b");
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;
        EXPECT_TRUE(query->UseDisjointGroupBy);
    }

    {
        auto queryString = TStringBuf("* from [//t] group by a, v");
        auto query = ParseAndPreparePlanFragment(&PrepareMock_, queryString)->Query;
        EXPECT_EQ(query->GroupClause->CommonPrefixWithPrimaryKey, 1u);
        EXPECT_FALSE(query->UseDisjointGroupBy);
    }
}

TEST_F(TQueryPrepareTest, OrderByPrimaryKeyPrefix)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("hash", EValueType::Int64, ESortOrder::Ascending)
                .SetExpression("int64(farm_hash(a))"),
            TColumnSchema("a", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("b", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("v", EValueType::Int64),
        }))));

    auto query = ParseAndPreparePlanFragment(&PrepareMock_, "* from [//t] order by hash, a limit 10")->Query;
    EXPECT_FALSE(query->OrderClause);

    query = ParseAndPreparePlanFragment(&PrepareMock_, "* from [//t] order by hash, a, b limit 10")->Query;
    EXPECT_FALSE(query->OrderClause);

    query = ParseAndPreparePlanFragment(&PrepareMock_, "* from [//t] order by hash, a offset 5 limit 5")->Query;
    EXPECT_FALSE(query->OrderClause);

    query = ParseAndPreparePlanFragment(&PrepareMock_, "* from [//t] order by a, b limit 10")->Query;
    EXPECT_TRUE(query->OrderClause);
}

TEST_F(TQueryPrepareTest, InvalidUdfImpl)
{
    TTypeInferrerMapPtr TypeInferrers_ = New<TTypeInferrerMap>();
    TFunctionProfilerMapPtr FunctionProfilers_ = New<TFunctionProfilerMap>();
    TAggregateProfilerMapPtr AggregateProfilers_ = New<TAggregateProfilerMap>();

    MergeFrom(TypeInferrers_.Get(), *GetBuiltinTypeInferrers());
    MergeFrom(FunctionProfilers_.Get(), *GetBuiltinFunctionProfilers());
    MergeFrom(AggregateProfilers_.Get(), *GetBuiltinAggregateProfilers());

    auto builder = CreateFunctionRegistryBuilder(
        TypeInferrers_.Get(),
        FunctionProfilers_.Get(),
        AggregateProfilers_.Get());

    {
        auto files = TEnumIndexedArray<EExecutionBackend, TSharedRef>();
        files[EExecutionBackend::Native] = TSharedRef(short_invalid_ir_bc, short_invalid_ir_bc_len, nullptr);

        TypeInferrers_->emplace("short_invalid_ir", CreateFunctionTypeInferrer(
            EValueType::Int64,
            std::vector<TType>{EValueType::Int64}));

        FunctionProfilers_->emplace("short_invalid_ir", New<TExternalFunctionCodegen>(
            "short_invalid_ir",
            "short_invalid_ir",
            files,
            /*nativeObjectCode*/ nullptr,
            GetCallingConvention(ECallingConvention::Simple),
            TSharedRef(),
            false));

        EXPECT_THROW_THAT({
            MakeUdfNativeObjectCode(files, "short_invalid_ir", {"short_invalid_ir"});
        }, HasSubstr("LLVM bitcode"));
    }

    {
        auto files = TEnumIndexedArray<EExecutionBackend, TSharedRef>();
        files[EExecutionBackend::Native] = TSharedRef(long_invalid_ir_bc, long_invalid_ir_bc_len, nullptr);

        TypeInferrers_->emplace("long_invalid_ir", CreateFunctionTypeInferrer(
            EValueType::Int64,
            std::vector<TType>{EValueType::Int64}));

        FunctionProfilers_->emplace("long_invalid_ir", New<TExternalFunctionCodegen>(
            "long_invalid_ir",
            "long_invalid_ir",
            files,
            /*nativeObjectCode*/ nullptr,
            GetCallingConvention(ECallingConvention::Simple),
            TSharedRef(),
            false));

        EXPECT_THROW_THAT({
            MakeUdfNativeObjectCode(files, "long_invalid_ir", {"long_invalid_ir"});
        }, HasSubstr("LLVM bitcode"));
    }

    auto bcImplementations = "test_udfs";

    builder->RegisterFunction(
        "abs_udf_arity",
        "abs_udf",
        std::unordered_map<TTypeParameter, TUnionType>(),
        std::vector<TType>{EValueType::Int64, EValueType::Int64},
        EValueType::Null,
        EValueType::Int64,
        bcImplementations,
        ECallingConvention::Simple);

    builder->RegisterFunction(
        "abs_udf_double",
        "abs_udf",
        std::unordered_map<TTypeParameter, TUnionType>(),
        std::vector<TType>{EValueType::Double},
        EValueType::Null,
        EValueType::Int64,
        bcImplementations,
        ECallingConvention::Simple);

    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
        {"s", EValueType::String}
    });

    { // ShortInvalidUdfImpl
        auto expr = ParseAndPrepareExpression("short_invalid_ir(a)", *schema, TypeInferrers_);

        TCGVariables variables;

        EXPECT_THROW_THAT({
            auto codegen = Profile(
                expr,
                schema,
                nullptr,
                &variables,
                /*useCanonicalNullRelations*/ false,
                EExecutionBackend::Native,
                FunctionProfilers_);
            auto callback = codegen();
        }, HasSubstr("LLVM bitcode"));
    }

    { // LongInvalidUdfImpl
        auto expr = ParseAndPrepareExpression("long_invalid_ir(a)", *schema, TypeInferrers_);

        TCGVariables variables;

        EXPECT_THROW_THAT({
            auto codegen = Profile(
                expr,
                schema,
                nullptr,
                &variables,
                /*useCanonicalNullRelations*/ false,
                EExecutionBackend::Native,
                FunctionProfilers_);
            auto callback = codegen();
        }, HasSubstr("LLVM bitcode"));
    }

    { // InvalidUdfArity
        auto expr = ParseAndPrepareExpression("abs_udf_arity(a, b)", *schema, TypeInferrers_);

        TCGVariables variables;

        EXPECT_THROW_THAT({
            auto codegen = Profile(
                expr,
                schema,
                nullptr,
                &variables,
                /*useCanonicalNullRelations*/ false,
                EExecutionBackend::Native,
                FunctionProfilers_);
            auto callback = codegen();
        }, HasSubstr("LLVM bitcode"));
    }

    { // InvalidUdfType
        EXPECT_THROW_THAT({
            ParseAndPrepareExpression("abs_udf_double(s)", *schema, TypeInferrers_);
        }, HasSubstr("No matching function"));
    }
}

TEST_F(TQueryPrepareTest, AppendFunctionImplementationWithUdfObjectCodeCache)
{
    auto typeInferrers = New<TTypeInferrerMap>();
    auto aggregateProfilers = New<TAggregateProfilerMap>();
    auto firstFunctionProfilers = New<TFunctionProfilerMap>();
    auto secondFunctionProfilers = New<TFunctionProfilerMap>();
    StrictMock<TPrepareCallbacksMock> prepareMock(typeInferrers);

    MergeFrom(typeInferrers.Get(), *GetBuiltinTypeInferrers());
    MergeFrom(aggregateProfilers.Get(), *GetBuiltinAggregateProfilers());

    const auto functionName = std::string("cached_abs_udf");
    typeInferrers->emplace(functionName, CreateFunctionTypeInferrer(
        EValueType::Int64,
        std::vector<TType>{EValueType::Int64}));

    auto implementationFiles = GetTestUdfImplementationFiles("test_udfs");
    auto fingerprint = TSharedRef::FromString(std::string("append-function-implementation-test"));

    AppendFunctionImplementation(
        firstFunctionProfilers,
        aggregateProfilers,
        /*functionIsAggregate*/ false,
        functionName,
        /*functionSymbolName*/ "abs_udf",
        ECallingConvention::Simple,
        fingerprint,
        EValueType::Null,
        /*functionRepeatedArgIndex*/ -1,
        /*functionUseFunctionContext*/ false,
        {.AllowUdfObjectCodeCache = true},
        implementationFiles);

    AppendFunctionImplementation(
        secondFunctionProfilers,
        aggregateProfilers,
        /*functionIsAggregate*/ false,
        functionName,
        /*functionSymbolName*/ "abs_udf",
        ECallingConvention::Simple,
        fingerprint,
        EValueType::Null,
        /*functionRepeatedArgIndex*/ -1,
        /*functionUseFunctionContext*/ false,
        {.AllowUdfObjectCodeCache = true},
        implementationFiles);

    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{
        {"a", EValueType::Int64},
    });

    auto expr = ParseAndPrepareExpression("cached_abs_udf(a)", *schema, typeInferrers);

    TCGVariables variables;
    auto codegen = Profile(
        expr,
        schema,
        nullptr,
        &variables,
        /*useCanonicalNullRelations*/ false,
        EExecutionBackend::Native,
        secondFunctionProfilers);
    auto callback = codegen();

    auto value = MakeUnversionedInt64Value(-42);
    auto result = TValue{};
    auto instance = callback.Instantiate();
    instance.Run(
        variables.GetLiteralValues(),
        variables.GetOpaqueData(),
        variables.GetOpaqueDataSizes(),
        &result,
        TRange<TValue>(&value, 1),
        New<TRowBuffer>());

    EXPECT_EQ(MakeUnversionedInt64Value(42), result);
}

TEST_F(TQueryPrepareTest, WronglyTypedAggregate)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"a", EValueType::String}
        }))));

    EXPECT_THROW_THAT({
        ParseAndPreparePlanFragment(&PrepareMock_, "avg(a) from [//t] group by 1");
    }, HasSubstr("No matching function"));
}

TEST_F(TQueryPrepareTest, NotExpressionGroupBy)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"a", EValueType::Int64},
            {"b", EValueType::Int64}
        }))));

    ParseAndPreparePlanFragment(&PrepareMock_, "(not(tt.a = 1 and tt.b = 2)) AS aa from [//t] as tt group by aa");
}

TEST_F(TQueryPrepareTest, OrderByWithoutLimit)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"a", EValueType::String}
        }))));

    EXPECT_THROW_THAT({
        ParseAndPreparePlanFragment(&PrepareMock_, "* from [//t] order by a");
    }, HasSubstr("ORDER BY used without LIMIT"));
}

TEST_F(TQueryPrepareTest, OrderByWithNegativeLimit)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"a", EValueType::String}
        }))));

    EXPECT_THROW_THAT({
        ParseAndPreparePlanFragment(&PrepareMock_, "* from [//t] order by a limit -1");
    }, HasSubstr("Error while parsing query: syntax error, unexpected `-`, expecting int64 literal"));
}

TEST_F(TQueryPrepareTest, OffsetLimit)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"a", EValueType::String}
        }))));

    EXPECT_THROW_THAT({
        ParseAndPreparePlanFragment(&PrepareMock_, "* from [//t] offset 5");
    }, HasSubstr("OFFSET used without LIMIT"));
}

TEST_F(TQueryPrepareTest, IncorrectOffsetAndLimit)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"a", EValueType::Int64},
        }))));

    for (const auto& [clauses, error] : std::vector<std::pair<std::string, std::string>>{
        {"OFFSET 9223372036854775808 LIMIT 2", "Negative OFFSET is forbidden"},
        {"OFFSET 18446744073709551615 LIMIT 2", "Negative OFFSET is forbidden"},
        {"LIMIT 9223372036854775808", "Negative LIMIT is forbidden"},
        {"LIMIT 18446744073709551615", "Negative LIMIT is forbidden"},
        {Format("LIMIT %v", MaxQueryLimit + 1), "Maximum LIMIT exceeded"},
        {Format("OFFSET 3 LIMIT %v", MaxQueryLimit), "overflows i64"},
        {"OFFSET 9223372036854775807 LIMIT 1", "overflows i64"},
    }) {
        for (bool ordered : {false, true}) {
            auto query = Format("SELECT a FROM [//t] %v %v", ordered ? "ORDER BY a" : "", clauses);
            SCOPED_TRACE(query);
            EXPECT_THROW_THAT(
                ParseAndPreparePlanFragment(&PrepareMock_, query),
                HasSubstr(error));
        }
    }
}

TEST_F(TQueryPrepareTest, FormatQueryDepthLimit)
{
    std::string expr;
    expr.reserve(1000);
    for (int depth = 0; depth < 100; ++depth) {
        expr += "true and ";
    }
    expr += "true";

    auto parsedSource = ParseSource(expr, EParseMode::Expression);

    EXPECT_THROW_THAT(
        NAst::FormatExpression(*std::get<NAst::TExpressionPtr>(parsedSource->AstHead.Ast)),
        HasSubstr("Maximum expression depth exceeded"));
}

TEST_F(TQueryPrepareTest, SubqueryAliases)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSplit({
            {"a", EValueType::String}
        }))));

    auto source = TStringBuf("b as c from (SELECT a as b from [//t])");

    auto parsedSource = ParseSource(source, EParseMode::Query);

    auto& topQuery = std::get<NAst::TQuery>(parsedSource->AstHead.Ast);
    auto& topAliasMap = parsedSource->AstHead.AliasMap;

    auto planFragment = PreparePlanFragment(
        &PrepareMock_,
        source,
        topQuery,
        parsedSource->AstHead);

    EXPECT_TRUE(topAliasMap.contains("c"));
    EXPECT_EQ(topAliasMap.size(), 1ul);

    auto& subAliasMap = std::get<NAst::TQueryAstHeadPtr>(topQuery.FromClause)->AliasMap;

    EXPECT_TRUE(subAliasMap.contains("b"));
    EXPECT_EQ(subAliasMap.size(), 1ul);
}

TEST_F(TQueryPrepareTest, RewriteCardinalityIntoHyperLogLogWithPrecision)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"k", EValueType::Int64, ESortOrder::Ascending},
            {"v", EValueType::Int64},
        }))));

    auto getFingerprint = [this] (TStringBuf query) -> std::string {
        auto parsedSource = ParseSource(query, EParseMode::Query, {}, /*syntaxVersion*/ 2);
        auto plan = PreparePlanFragment(
            &PrepareMock_,
            parsedSource->Source,
            std::get<NAst::TQuery>(parsedSource->AstHead.Ast),
            parsedSource->AstHead,
            TPreparePlanFragmentOptions{
                .SyntaxVersion = 2,
                .BuilderVersion = DefaultExpressionBuilderVersion,
                .ExecutionBackend = EExecutionBackend::Native,
                .ShouldRewriteCardinalityIntoHyperLogLog = true,
                .HyperLogLogPrecision = 7,
            });
        return InferName(plan->Query, {.OmitValues = true});
    };

    {
        auto fingerprint = getFingerprint("select cardinality(v) from `//t` group by 0");
        EXPECT_TRUE(fingerprint.starts_with("SELECT hll_7(v) AS hll_7(v) GROUP BY"));
    }
    {
        auto fingerprint = getFingerprint("select * from `//t` group by 0 having cardinality(v) > 42");
        EXPECT_TRUE(fingerprint.contains("HAVING hll_7(v) >"));
    }
    {
        auto fingerprint = getFingerprint("select k from `//t` group by k order by 1, (25 + cardinality(v)) limit 10");
        EXPECT_TRUE(fingerprint.contains("ORDER BY ? ASC, ? + hll_7(v) ASC LIMIT ?"));
    }
    {
        auto query = R"(
            cardinality_merge(Subquery_2.x) AS c
            FROM (
                SELECT cardinality_merge_state(Subquery_1.y) AS x
                FROM (
                    SELECT cardinality_state(v) as y, g
                    FROM `//t`
                    GROUP BY k as g
                ) AS Subquery_1
                GROUP BY Subquery_1.g % 2 as g
            ) AS Subquery_2
            GROUP BY 0)";

        auto parsedSource = ParseSource(query, EParseMode::Query, {}, /*syntaxVersion*/ 2);

        auto plan = PreparePlanFragment(
            &PrepareMock_,
            parsedSource->Source,
            std::get<NAst::TQuery>(parsedSource->AstHead.Ast),
            parsedSource->AstHead,
            TPreparePlanFragmentOptions{
                .SyntaxVersion = 2,
                .BuilderVersion = DefaultExpressionBuilderVersion,
                .ExecutionBackend = EExecutionBackend::Native,
                .ShouldRewriteCardinalityIntoHyperLogLog = true,
                .HyperLogLogPrecision = 7,
            });

        auto fingerprint0 = InferName(plan->Query, {.OmitValues = true});
        EXPECT_TRUE(fingerprint0.contains("hll_7_merge(`Subquery_2.x`) AS c"));

        auto fingerprint1 = InferName(plan->SubqueryFragment->Query, {.OmitValues = true});
        EXPECT_TRUE(fingerprint1.contains("SELECT hll_7_merge_state(`Subquery_1.y`) AS x"));

        auto fingerprint2 = InferName(plan->SubqueryFragment->SubqueryFragment->Query, {.OmitValues = true});
        EXPECT_TRUE(fingerprint2.contains("SELECT hll_7_state(v) AS y"));
    }
    {
        EXPECT_THROW_THAT(
            getFingerprint("select * from `//t` where cardinality(v) > 42 group by 0"),
            HasSubstr("Misuse of aggregate function \"hll_7\""));
    }
    {
        EXPECT_THROW_THAT(
            getFingerprint("select * from `//t` group by cardinality(v)"),
            HasSubstr("Misuse of aggregate function \"hll_7\""));
    }
    {
        EXPECT_THROW_THAT(
            getFingerprint("select max(cardinality(v)) from `//t` group by 0"),
            HasSubstr("Misuse of aggregate function \"hll_7\""));
    }
}

TEST_F(TQueryPrepareTest, InvalidColumnIdInExpression)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"spec.revision", EValueType::Int64},
        }))));

    auto query = "select if_null(t.`spec.revision`, 0) from `//t` as t";
    auto parsedSource = ParseSource(query, EParseMode::Query, {}, /*syntaxVersion*/ 2);
    auto plan = PreparePlanFragment(
        &PrepareMock_,
        parsedSource->Source,
        std::get<NAst::TQuery>(parsedSource->AstHead.Ast),
        parsedSource->AstHead,
        TPreparePlanFragmentOptions{
            .SyntaxVersion = 2,
            .BuilderVersion = DefaultExpressionBuilderVersion,
            .ExecutionBackend = EExecutionBackend::Native,
        });
    auto fingerprint = InferName(plan->Query, {.OmitValues = true});

    EXPECT_TRUE(fingerprint.contains("t.`spec.revision`"));
}

TEST_F(TQueryPrepareTest, OmitOrderByUsingFixedInferredPrefix)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

    auto config = New<TColumnEvaluatorCacheConfig>();
    auto columnEvaluatorCache = CreateColumnEvaluatorCache(config);

    TRangeExtractorMapPtr rangeExtractorMap = New<TRangeExtractorMap>();
    MergeFrom(rangeExtractorMap.Get(), *GetBuiltinRangeExtractors());

    auto source = TStringBuf(R"(select * from [//t] where k = 1 and l = 1 order by m limit 10)");

    auto fragment = ParseAndPreparePlanFragment(&PrepareMock_, source);

    auto options = TQueryOptions{
        .RangeExpansionLimit = 1000,
        .VerboseLogging = true,
    };

    EXPECT_NE(fragment->Query->OrderClause, nullptr);
    EXPECT_EQ(fragment->Query->ScanOrder, EScanOrder::Unordered);

    auto [dataSource, query] = InferRanges(
        columnEvaluatorCache,
        fragment->Query,
        TDataSource{
            .Ranges = MakeSharedRange(TRowRanges()),
        },
        options,
        New<TRowBuffer>(),
        GetDefaultMemoryChunkProvider(),
        Logger());

    EXPECT_EQ(query->OrderClause, nullptr);
    EXPECT_EQ(query->ScanOrder, EScanOrder::Ordered);
}

TEST_F(TQueryPrepareTest, LeftJoinOptionalizesType)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//table"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"key_0", EValueType::Int64, ESortOrder::Ascending},
            {"value_0", EValueType::Int64},
        }))));

    EXPECT_CALL(PrepareMock_, GetInitialSplit("//join"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            {"key_0", SimpleLogicalType(ESimpleLogicalValueType::Int16), ESortOrder::Ascending},
            {"value_1", EValueType::Int64},
        }))));

    auto query = ParseAndPreparePlanFragment(
        &PrepareMock_,
        "select * from [//table] left join [//join] using key_0")
        ->Query;

    EXPECT_FALSE(query->JoinClauses[0]->ForeignEquations[0]->LogicalType->IsNullable());
    auto outputSchema = query->GetTableSchema();
    EXPECT_TRUE(outputSchema->GetColumnOrThrow("value_1").LogicalType()->IsNullable());
}

////////////////////////////////////////////////////////////////////////////////

class TJobQueryPrepareTest
    : public ::testing::Test
{ };

TEST_F(TJobQueryPrepareTest, TruePredicate)
{
    ParseSource("* where true", EParseMode::JobQuery);
}

TEST_F(TJobQueryPrepareTest, FalsePredicate)
{
    ParseSource("* where false", EParseMode::JobQuery);
}

////////////////////////////////////////////////////////////////////////////////

class TQueryCoordinateTest
    : public ::testing::Test
{
protected:
    void SetUp() override
    {
        EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
            .WillOnce(Return(MakeFuture(MakeSimpleSplit())));

        auto config = New<TColumnEvaluatorCacheConfig>();
        ColumnEvaluatorCache_ = CreateColumnEvaluatorCache(config);

        MergeFrom(RangeExtractorMap_.Get(), *GetBuiltinRangeExtractors());
    }

    void Coordinate(TStringBuf source, size_t subqueriesCount)
    {
        auto fragment = ParseAndPreparePlanFragment(&PrepareMock_, source);

        auto options = TQueryOptions{
            .RangeExpansionLimit = 1000,
            .VerboseLogging = true,
        };

        auto prunedRanges = GetPrunedRanges(
            fragment->Query,
            TGuid::Create(),
            MakeSharedRange(TRowRanges()),
            New<TRowBuffer>(),
            ColumnEvaluatorCache_,
            RangeExtractorMap_,
            options,
            GetDefaultMemoryChunkProvider());

        EXPECT_EQ(prunedRanges.size(), subqueriesCount);
    }

    StrictMock<TPrepareCallbacksMock> PrepareMock_;
    IColumnEvaluatorCachePtr ColumnEvaluatorCache_;

    TRangeExtractorMapPtr RangeExtractorMap_ = New<TRangeExtractorMap>();
};

TEST_F(TQueryCoordinateTest, EmptySplit)
{
    EXPECT_NO_THROW({
        Coordinate("k from [//t] where false", 0);
    });
}

TEST_F(TQueryCoordinateTest, SingleSplit)
{
    EXPECT_NO_THROW({
        Coordinate("k from [//t]", 1);
    });
}

TEST_F(TQueryCoordinateTest, EmptyIn)
{
    EXPECT_NO_THROW({
        Coordinate("k from [//t] where k in ()", 0);
    });
}

TEST_F(TQueryCoordinateTest, UsesKeyToPruneSplits)
{
    EXPECT_NO_THROW({
        Coordinate("a from [//t] where k = 1 and l = 2 and m = 3", 1);
    });
}

TEST_F(TQueryCoordinateTest, SimpleIn)
{
    EXPECT_NO_THROW({
        Coordinate("k from [//t] where k in (1u, 2.0, 3)", 3);
    });
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryEvaluateTest, Simple)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=4;b=5",
        "a=10;b=11",
    };

    auto result = YsonToRows({
        "a=4;b=5",
        "a=10;b=11",
    }, split);

    Evaluate("a, b FROM [//t]", split, source, ResultMatcher(result));

    EvaluateOnlyViaNativeExecutionBackend("a, b FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleOffsetLimit)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    auto source = TSource{
        "a=0",
        "a=1",
        "a=2",
        "a=3",
        "a=4",
        "a=5",
        "a=6",
        "a=7",
        "a=8",
    };

    {
        auto result = YsonToRows({
            "a=0",
            "a=1",
            "a=2",
            "a=3",
            "a=4",
        }, split);

        Evaluate("a FROM [//t] limit 5", split, source, ResultMatcher(result));
    }

    {
        auto result = YsonToRows({
            "a=5",
        }, split);

        Evaluate("a FROM [//t] offset 5 limit 1", split, source, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, OffsetAndLimitBoundaries)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
    });
    auto source = TSource{
        "a=1",
        "a=2",
        "a=3",
    };

    for (const auto& [offset, limit, expectedRows] : std::vector<std::tuple<i64, i64, TSource>>{
        {0, 0, {}},
        {0, MaxQueryLimit, {"a=1", "a=2", "a=3"}},
        {1, MaxQueryLimit, {"a=2", "a=3"}},
        {2, MaxQueryLimit, {"a=3"}},
        {std::numeric_limits<i64>::max(), 0, {}},
    }) {
        auto result = YsonToRows(expectedRows, split);
        for (bool ordered : {false, true}) {
            auto query = Format(
                "SELECT a FROM [//t] %v OFFSET %v LIMIT %v",
                ordered ? "ORDER BY a" : "",
                offset,
                limit);
            SCOPED_TRACE(query);
            Evaluate(query, split, source, ResultMatcher(result));
        }
    }
}

TEST_F(TQueryEvaluateTest, SimpleAlias)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=4;b=5",
        "a=10;b=11",
    };

    auto result = YsonToRows({
        "a=16;b=5",
        "a=100;b=11",
    }, split);

    Evaluate("a * a as a, b FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SelectAll)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=4;b=5",
        "a=10;b=11",
    };

    auto result = YsonToRows({
        "a=4;b=5",
        "a=10;b=11",
    }, split);

    Evaluate("* FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, FilterNulls1)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=4;b=5",
        "a=6",
        "a=10;b=11",
    };

    auto result = YsonToRows({
        "a=4;b=5",
        "a=10;b=11",
    }, split);

    Evaluate("a, b FROM [//t] where b > 0", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, FilterNulls2)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=4;b=5",
        "a=6",
        "a=10;b=11",
    };

    auto result = YsonToRows({
        "a=4;b=5",
        "a=6",
        "a=10;b=11",
    }, split);

    Evaluate("a, b FROM [//t] where b > 0 or is_null(b)", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, FilterNulls3)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=4;b=5",
        "a=6",
        "a=10;b=11",
    };

    auto result = YsonToRows({
        "a=4;b=5",
        "a=10;b=11",
    }, split);

    Evaluate(
        "a, b FROM [//t] where a < b is not null",
        split,
        source,
        ResultMatcher(result),
        {.UseCanonicalNullRelations = true});
}

TEST_F(TQueryEvaluateTest, SimpleCmpInt)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=4;b=5",
        "a=6;b=6",
    };

    auto resultSplit = MakeSplit({
        {"r1", EValueType::Boolean},
        {"r2", EValueType::Boolean},
        {"r3", EValueType::Boolean},
        {"r4", EValueType::Boolean},
        {"r5", EValueType::Boolean}
    });

    auto result = YsonToRows({
        "r1=%true;r2=%false;r3=%true;r4=%false;r5=%false",
        "r1=%false;r2=%false;r3=%true;r4=%true;r5=%true",
    }, resultSplit);

    Evaluate(
        "a < b as r1, a > b as r2, a <= b as r3, a >= b as r4, a = b as r5 FROM [//t]",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleCmpString)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
        {"b", EValueType::String}
    });

    auto source = TSource{
        "a=\"a\";b=\"aa\"",
        "a=\"aa\";b=\"aa\"",
    };

    auto resultSplit = MakeSplit({
        {"r1", EValueType::Boolean},
        {"r2", EValueType::Boolean},
        {"r3", EValueType::Boolean},
        {"r4", EValueType::Boolean},
        {"r5", EValueType::Boolean}
    });

    auto result = YsonToRows({
        "r1=%true;r2=%false;r3=%true;r4=%false;r5=%false",
        "r1=%false;r2=%false;r3=%true;r4=%true;r5=%true",
    }, resultSplit);

    Evaluate(
        "a < b as r1, a > b as r2, a <= b as r3, a >= b as r4, a = b as r5 FROM [//t]",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleBetweenAnd)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=4;b=5",
        "a=10;b=11",
        "a=15;b=11",
    };

    auto result = YsonToRows({
        "a=10;b=11",
    }, split);

    Evaluate("a, b FROM [//t] where a between 9 and 11", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, MultipleBetweenAnd)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=1;b=30",
        "a=2;b=20",
        "a=2;b=30",
        "a=2;b=40",
        "a=2;b=50",
        "a=3;b=30",
        "a=3;b=50",
        "a=3;b=60",
        "a=4;b=5",
        "a=5;b=5",
        "a=6;b=5",
        "a=10;b=11",
        "a=15;b=11",
    };

    auto result = YsonToRows({
        "a=1;b=10",
        "a=2;b=30",
        "a=2;b=40",
        "a=3;b=50",
        "a=3;b=60",
        "a=4;b=5",
        "a=5;b=5",
    }, split);

    Evaluate(R"(
        a, b
    from [//t]
    where
        (a, b) between (
            (1) and (1, 20),
            (2, 30) and (2, 40),
            (3, 50) and (3),
            4 and 5
        )
    )", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, MultipleBetweenAnd2)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    TSource source;
    for (size_t i = 0; i < 100; ++i) {
        source.push_back(std::string() + "a=" + std::to_string(i / 10) + ";b=" + std::to_string(i % 10));
    }

    auto data = source.data();

    TSource resultData;
    resultData.insert(resultData.end(), data + 10, data + 13);
    resultData.insert(resultData.end(), data + 23, data + 25);
    resultData.insert(resultData.end(), data + 35, data + 40);
    resultData.insert(resultData.end(), data + 40, data + 60);

    std::vector<TOwningRow> result;
    for (auto row : resultData) {
        result.push_back(YsonToRow(row, split, true));
    }

    Evaluate(R"(
        a, b
    from [//t]
    where
        (a, b) between (
            (1) and (1, 2),
            (2, 3) and (2, 4),
            (3, 5) and (3),
            4 and 5
        )
    )", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, MultipleBetweenAndString)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
        {"b", EValueType::String}
    });

    auto source = TSource{
        R"(a="1";b="10")",
        R"(a="1";b="30")",
        R"(a="2";b="20")",
        R"(a="2";b="30")",
        R"(a="2";b="40")",
        R"(a="2";b="50")",
        R"(a="3";b="30")",
        R"(a="3";b="50")",
        R"(a="3";b="60")",
        R"(a="4";b="5")",
        R"(a="5";b="5")",
        R"(a="6";b="5")",
        R"(a="10";b="11")",
        R"(a="15";b="11")",
    };

    auto result = YsonToRows({
        R"(a="1";b="10")",
        R"(a="2";b="30")",
        R"(a="2";b="40")",
        R"(a="3";b="50")",
        R"(a="3";b="60")",
        R"(a="4";b="5")",
        R"(a="5";b="5")",
    }, split);

    Evaluate(R"(
        a, b
    from [//t]
    where
        (a, b) between (
            ("1") and ("1", "20"),
            ("2", "30") and ("2", "40"),
            ("3", "50") and ("3"),
            "4" and "5"
        )
    )", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleIn)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=4;b=5",
        "a=-10;b=11",
        "a=15;b=11",
    };

    auto resultIn = YsonToRows({
        "a=4;b=5",
        "a=-10;b=11",
    }, split);
    auto resultNotIn = YsonToRows({
        "a=15;b=11",
    }, split);

    Evaluate("a, b FROM [//t] where a in (4.0, -10)", split, source, ResultMatcher(resultIn));
    Evaluate("a, b FROM [//t] where a not in (4.0, -10)", split, source, ResultMatcher(resultNotIn));
}

TEST_F(TQueryEvaluateTest, BigIn)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    TStringBuilder inBuilder;
    inBuilder.AppendString("a in (");

    for (int i = 0; i < 50; ++i) {
        if (i != 0) {
            inBuilder.AppendString(", ");
        }
        inBuilder.AppendFormat("%v", i * 2);
    }

    inBuilder.AppendString(")");

    auto source = TSource{
        "a=4",
        "a=10",
        "a=15",
        "a=17",
        "a=18",
        "a=22",
        "a=31",
    };

    auto result = YsonToRows({
        "a=4",
        "a=10",
        "a=18",
        "a=22",
    }, split);

    Evaluate("a FROM [//t] where " + inBuilder.Flush(), split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleInWithNull)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "b=1",
        "a=2",
        "a=2;b=1",
        "",
    };

    auto result = YsonToRows({
        "b=1",
        "a=2",
    }, split);

    Evaluate("a, b FROM [//t] where (a, b) in ((null, 1), (2, null))", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleTransform)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    auto source = TSource{
        "a=4",
        "a=-10",
        "a=15",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=13",
        "x=17",
        "",
    }, resultSplit);

    Evaluate("transform(a, (4.0, -10), (13, 17)) as x FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, BigTransform)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    TStringBuilder transformBuilder;
    transformBuilder.AppendString("transform(a, (");

    for (int i = -50; i < 50; ++i) {
        if (i != -50) {
            transformBuilder.AppendString(", ");
        }
        transformBuilder.AppendFormat("%v", i);
    }

    transformBuilder.AppendString("), (");

    for (int i = -50; i < 50; ++i) {
        if (i != -50) {
            transformBuilder.AppendString(", ");
        }
        transformBuilder.AppendFormat("%v", -i);
    }

    transformBuilder.AppendString("))");

    auto source = TSource{
        "a=4",
        "a=-10",
        "a=7",
        "a=60",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=-4",
        "x=10",
        "x=-7",
        "",
    }, resultSplit);

    Evaluate(transformBuilder.Flush() + " as x FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleTransform2)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::String}
    });

    auto source = TSource{
        "a=4;b=p",
        "a=-10;b=q",
        "a=-10;b=s",
        "a=15",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=13",
        "",
        "x=17",
        "",
    }, resultSplit);

    Evaluate(
        "transform((a, b), ((4.0, 'p'), (-10, 's')), (13, 17)) as x FROM [//t]",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleTransformWithDefault)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::String}
    });

    auto source = TSource{
        "a=4;b=p",
        "a=-10;b=q",
        "a=-10;b=s",
        "a=15",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    Evaluate(
        "transform((a, b), ((4.0, 'p'), (-10, 's')), (13, 17), a + 1) as x FROM [//t]",
        split,
        source,
        ResultMatcher(YsonToRows({
            "x=13",
            "x=-9",
            "x=17",
            "x=16",
        }, resultSplit)));

    resultSplit = MakeSplit({
        {"x", EValueType::String}
    });

    Evaluate(
        "transform((a, b), ((4.0, 'p'), (-10, 's')), (\"13\", \"17\"), b) as x FROM [//t]",
        split,
        source,
        ResultMatcher(YsonToRows({
            "x=\"13\"",
            "x=q",
            "x=\"17\"",
            "",
        }, resultSplit)));
}

TEST_F(TQueryEvaluateTest, SimpleWithNull)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
        {"c", EValueType::Int64}
    });

    auto source = TSource{
        "a=4;b=5",
        "a=10;b=11;c=9",
        "a=16",
    };

    auto result = YsonToRows({
        "a=4;b=5",
        "a=10;b=11;c=9",
        "a=16",
    }, split);

    Evaluate("a, b, c FROM [//t] where a > 3", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleWithNull2)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
        {"c", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=2;c=3",
        "a=4",
        "a=5;b=5",
        "a=7;c=8",
        "a=10;b=1",
        "a=10;c=1",
    };

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "a=1;x=5",
        "a=4;",
        "a=5;",
        "a=7;",
    }, resultSplit);

    Evaluate("a, b + c as x FROM [//t] where a < 10", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, Strings)
{
    auto split = MakeSplit({
        {"s", EValueType::String}
    });

    auto source = TSource{
        "",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::String}
    });

    auto result = YsonToRows({
        "result=\"\\x0F\\xC7\\x84~\\0@\\0\\0<\\0\\0@\\x99l`\\x16\"",
    }, resultSplit);

    Evaluate("\"\\x0F\\xC7\\x84~\\0@\\0\\0<\\0\\0@\\x99l`\\x16\" as result FROM [//t]", split, source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleStrings)
{
    auto split = MakeSplit({
        {"s", EValueType::String}
    });

    auto source = TSource{
        "s=foo",
        "s=bar",
        "s=baz",
    };

    auto result = YsonToRows({
        "s=foo",
        "s=bar",
        "s=baz",
    }, split);

    Evaluate("s FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, SimpleStrings2)
{
    auto split = MakeSplit({
        {"s", EValueType::String},
        {"u", EValueType::String}
    });

    auto source = TSource{
        "s=foo; u=x",
        "s=bar; u=y",
        "s=baz; u=x",
        "s=olala; u=z",
    };

    auto result = YsonToRows({
        "s=foo; u=x",
        "s=baz; u=x",
    }, split);

    Evaluate("s, u FROM [//t] where u = \"x\"", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, IsPrefixStrings)
{
    auto split = MakeSplit({
        {"s", EValueType::String}
    });

    auto source = TSource{
        "s=foobar",
        "s=bar",
        "s=baz",
    };

    auto result = YsonToRows({
        "s=foobar",
    }, split);

    Evaluate("s FROM [//t] where is_prefix(\"foo\", s)", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, IsSubstrStrings)
{
    auto split = MakeSplit({
        {"s", EValueType::String}
    });

    auto source = TSource{
        "s=foobar",
        "s=barfoo",
        "s=abc",
        "s=\"baz foo bar\"",
        "s=\"baz fo bar\"",
        "s=xyz",
        "s=baz",
    };

    auto result = YsonToRows({
        "s=foobar",
        "s=barfoo",
        "s=\"baz foo bar\"",
        "s=baz",
    }, split);

    Evaluate("s FROM [//t] where is_substr(\"foo\", s) or is_substr(s, \"XX baz YY\")", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, GroupByBool)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Boolean},
        {"t", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=%false;t=200",
        "x=%true;t=240",
    }, resultSplit);

    Evaluate("x, sum(b) as t FROM [//t] where a > 1 group by a % 2 = 1 as x", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByKeyTypes)
{
    auto split = MakeSplit({
        {"i", EValueType::Int64, ESortOrder::Ascending},
        {"s", EValueType::String},
        {"l", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32))},
        {"a", EValueType::Any},
    });

    auto source = TSource{
        R"(i=42;s="d";l=[4;];a="d")",

        R"(i=1;s="a";l=[1;];a="a")",
        R"(i=2;s="b";l=[2;];a="b")",
        R"(i=3;s="c";l=[3;];a="c")",

        R"(i=42;s="d";l=[4;];a="d")",

        R"(i=4;s="a";l=[1;];a="a")",
        R"(i=5;s="b";l=[2;];a="b")",
        R"(i=6;s="c";l=[3;];a="c")",

        R"(i=7;s="a";l=[1;];a="a")",
        R"(i=8;s="b";l=[2;];a="b")",
        R"(i=9;s="c";l=[3;];a="c")",
    };

    auto resultSplit = MakeSplit({
        {"t", EValueType::Int64},
        {"s", EValueType::String},
    });

    auto result = YsonToRows({
        R"(t=12;s="a")",
        R"(t=15;s="b")",
        R"(t=18;s="c")",
    }, resultSplit);

    Evaluate(
        "sum(i) as t, s FROM [//t] group by s, l, a order by s, l, a limit 3",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByOrderByWithoutMergeVersionedRows)
{
    auto split = MakeSplit({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("suffix", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64),
    });

    auto query = Prepare(
        "k, sum(v) as s from [//t] group by k order by k limit 1",
        TSplitMap{{"//t", split}},
        /*placeholderValues*/ {},
        {
            .BuilderVersion = DefaultExpressionBuilderVersion,
            .AllowUnorderedGroupByWithLimit = false,
            .MergeVersionedRows = false,
        });

    TQueryOptions options;
    options.MergeVersionedRows = false;

    auto [dataSource, coordinatedQuery] = InferRanges(
        ColumnEvaluatorCache_,
        query,
        /*dataSource*/ {},
        options,
        New<TRowBuffer>(),
        GetDefaultMemoryChunkProvider(),
        Logger());

    auto result = RunOnCoordinator(
        New<TQuery>(*coordinatedQuery),
        // Without merging, sorted stores can be read in any order, so a store with k=2
        // may precede a store with k=1.
        {{
            {"k=2;suffix=0;v=20"},
            {"k=1;suffix=0;v=10", "k=1;suffix=1;v=11"},
        }},
        EExecutionBackend::Native,
        options);

    ResultMatcher({MakeUnversionedOwningRow(1, 21)})(result.Rows, *query->GetTableSchema());
}

TEST_F(TQueryEvaluateTest, GroupByOrderBy)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
        {"c", EValueType::Int64},
        {"d", EValueType::Int64},
    });

    auto source = TSource{
        "a=1;b=0;c=11;d=9",
        "a=2;b=1;c=12;d=8",
        "a=3;b=2;c=13;d=7",

        "a=4;b=0;c=14;d=6",
        "a=5;b=1;c=15;d=5",
        "a=6;b=2;c=16;d=4",

        "a=7;b=0;c=17;d=3",
        "a=8;b=1;c=18;d=2",
        "a=9;b=2;c=19;d=1",
    };

    {
        auto resultSplit = MakeSplit({
            {"t", EValueType::Int64},
            {"b", EValueType::Int64},
        });

        auto result = YsonToRows({
            "t=18;b=2",
            "t=15;b=1",
            "t=12;b=0",
        }, resultSplit);

        Evaluate(
            "sum(a) as t, b FROM [//t] group by b order by b desc limit 3",
            split,
            source,
            ResultMatcher(result));
    }

    {
        auto resultSplit = MakeSplit({
            {"t", EValueType::Int64},
            {"b", EValueType::Int64},
        });

        auto result = YsonToRows({
            "t=18;b=2",
            "t=15;b=1",
            "t=12;b=0",
        }, resultSplit);

        Evaluate(
            "sum(a) as t, b FROM [//t] group by b order by b desc, sum(a) limit 3",
            split,
            source,
            ResultMatcher(result));

        Evaluate(
            "sum(a) as t, b FROM [//t] group by b order by b desc, t limit 3",
            split,
            source,
            ResultMatcher(result));

        Evaluate(
            "sum(a) as t, b FROM [//t] group by b order by b desc, avg(a) limit 3",
            split,
            source,
            ResultMatcher(result));
    }

    {
        auto resultSplit = MakeSplit({
            {"a", EValueType::Int64},
        });

        auto result = YsonToRows({
            "a=0",
            "a=1",
            "a=2",
        }, resultSplit);

        Evaluate(
            "a from [//t] group by a % 3 as a order by a limit 3",
            split,
            source,
            ResultMatcher(result));
    }

    {
        auto resultSplit = MakeSplit({
            {"c", EValueType::Int64},
        });

        auto result = YsonToRows({
            "c=13",
            "c=11",
            "c=12",
        }, resultSplit);

        Evaluate(
            "min(c) as c from [//t] group by a % 3 as m, b order by m, b limit 3",
            split,
            source,
            ResultMatcher(result));
    }

    {
        auto resultSplit = MakeSplit({
            {"d", EValueType::Int64},
            {"a", EValueType::Int64},
            {"b", EValueType::Int64},
        });

        auto result = YsonToRows({
            "d=7;a=3;b=2;",
            "d=6;a=4;b=0;",
            "d=5;a=5;b=1;",
        }, resultSplit);

        Evaluate(
            "d, a, b from [//t] group by d, a, b order by a, b offset 2 limit 3",
            split,
            source,
            ResultMatcher(result));

        Evaluate(
            "d, a, b from [//t] group by d, a, b order by a, b, d desc offset 2 limit 3",
            split,
            source,
            ResultMatcher(result));
    }

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByOrderBy2)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::String},
        {"c", EValueType::Int64},
        {"d", EValueType::Int64},
    });

    auto source = TSource{
        "a=1;b=a;c=1;d=1",
        "a=2;b=a;c=2;d=2",
        "a=3;b=b;c=3;d=3",

        "a=4;b=a;c=4;d=1",
        "a=5;b=b;c=1;d=2",
        "a=6;b=a;c=2;d=3",

        "a=7;b=b;c=3;d=1",
        "a=8;b=b;c=4;d=2",
        "a=9;b=a;c=1;d=3",
    };

    {
        auto resultSplit = MakeSplit({
            {"t", EValueType::Int64},
            {"b", EValueType::String},
            {"c", EValueType::Int64},
        });

        auto result = YsonToRows({
            "t=10;b=a;c=1",
            "t=8;b=a;c=2",
            "t=4;b=a;c=4",

            "t=5;b=b;c=1",
            "t=10;b=b;c=3",
            "t=8;b=b;c=4",
        }, resultSplit);

        Evaluate(
            "sum(a) as t, b, c FROM [//t] group by b, c order by b, c limit 6",
            split,
            source,
            ResultMatcher(result));
    }

    {
        auto resultSplit = MakeSplit({
            {"b", EValueType::String},
            {"c", EValueType::Int64},
            {"d", EValueType::Int64},
            {"s", EValueType::Int64},
        });

        auto result = YsonToRows({
            "b=a;c=1;d=1;s=2",

            "b=b;c=1;d=2;s=3",

            "b=a;c=1;d=3;s=4",
            "b=a;c=2;d=2;s=4",
            "b=b;c=3;d=1;s=4",

            "b=a;c=2;d=3;s=5",
            "b=a;c=4;d=1;s=5",

            "b=b;c=3;d=3;s=6",
            "b=b;c=4;d=2;s=6",
        }, resultSplit);

        Evaluate(
            "b, c, d, c + d as s FROM [//t] group by b, c, d order by s, b, c limit 9",
            split,
            source,
            ResultMatcher(result));
    }

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByOrderBy3)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
    });

    auto source = TSource{
        "a=1;b=0",
        "a=2;b=1",
        "a=3;b=2",

        "a=4;b=0",
        "a=5;b=1",
        "a=6;b=2",

        "a=7;b=0",
        "a=8;b=1",
        "a=9;b=2",
    };

    {
        auto resultSplit = MakeSplit({
            {"t", EValueType::Int64},
            {"b", EValueType::Int64},
        });

        auto result = YsonToRows({
            "t=12;b=0",
        }, resultSplit);

        Evaluate(
            "sum(a) as t, b FROM [//t] where b = 0 group by b order by b limit 3",
            split,
            source,
            ResultMatcher(result));
    }

    {
        auto resultSplit = MakeSplit({
            {"t", EValueType::Int64},
            {"b", EValueType::Int64},
        });

        auto result = YsonToRows({ }, resultSplit);

        Evaluate(
            "sum(a) as t, b FROM [//t] where b = 4 group by b order by b limit 3",
            split,
            source,
            ResultMatcher(result));
    }

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByWithAvgCoordinated)
{
    auto split = MakeSplit({
        {"k", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Int64},
    });

    std::vector<TSource> source;

    for (int i = 0; i < 6; ++i) {
        if (i % 2 == 0) {
            source.emplace_back();
        }
        source.back().push_back(Format("k=%v;v=%v", i, i));
    }

    auto resultSplit = MakeSplit({
        {"av", EValueType::Double},
    });

    auto result = YsonToRows({
        "av=0.0",
        "av=1.0",
        "av=2.0",
        "av=3.0",
        "av=4.0",
        "av=5.0",
    }, resultSplit);

    EvaluateCoordinatedGroupBy(
        "avg(v) as av FROM [//t] group by k",
        split,
        source,
        OrderedResultMatcher(result, {"av"}));
}

TEST_F(TQueryEvaluateTest, ClickBenchQ22)
{
    auto columns = std::vector<TColumnSchema>{
        {"k0", EValueType::Int64, ESortOrder::Ascending},
        {"SearchPhrase", EValueType::String},
        {"URL", EValueType::String},
    };

    for (auto& column : columns) {
        column.SetRequired(true);
    }

    auto split = MakeSplit(columns);

    auto source = TSource();

    {
        auto resultSplit = MakeSplit({
            {"SearchPhrase", EValueType::String},
            {"m", EValueType::String},
            {"c", EValueType::Int64},
        });

        auto resultRows = TSource();

        auto result = YsonToRows(resultRows, resultSplit);

        EvaluateFullCoordinatedGroupBy(
            "SearchPhrase, min(URL) as m, sum(1) AS c FROM [//t] WHERE URL LIKE '%google%' AND SearchPhrase != '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
            split,
            source,
            ResultMatcher(result),
            /*iterations*/ 1);
    }
}

TEST_F(TQueryEvaluateTest, GroupByWithAvgFullCoordinated)
{
    auto split = MakeSplit({
        {"k0", EValueType::Int64, ESortOrder::Ascending},
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Int64},
    });

    auto source = [] {
        auto source = TSource();
        int k0 = 0;
        for (int cardinality = 0; cardinality < 100; ++cardinality) {
            int k1 = 0;
            for (int identical = 0; identical < 3; ++identical) {
                for (int value = 0; value < cardinality; ++value) {
                    source.push_back(Format("k0=%v;k1=%v;v=%v", k0, k1, value));
                    ++k1;
                }
            }
            ++k0;
        }
        return source;
    }();

    {
        auto resultSplit = MakeSplit({
            {"av", EValueType::Uint64},
        });

        auto resultRows = TSource();
        for (int i = 1; i < 100; ++i) {
            resultRows.push_back(Format("av=%vu", i));
        }

        auto result = YsonToRows(resultRows, resultSplit);

        EvaluateFullCoordinatedGroupBy(
            "cardinality(v) as av FROM [//t] group by k0",
            split,
            source,
            OrderedResultMatcher(result, {"av"}),
            /*iterations*/ 1);

        EvaluateFullCoordinatedGroupBy(
            "cardinality(v) as av FROM [//t] group by k0 limit 10000",
            split,
            source,
            ResultMatcher(result),
            /*iterations*/ 1);

        {
            // TODO(dtorilov): Rebuild wasm UDFs.
            auto sources = RandomSplitData(source);

            EvaluateFullCoordinatedGroupByImpl(
                "hll_14(v) as av FROM [//t] group by k0",
                split,
                sources,
                OrderedResultMatcher(result, {"av"}),
                EExecutionBackend::Native);

            EvaluateFullCoordinatedGroupByImpl(
                "hll_14(v) as av FROM [//t] group by k0 limit 10000",
                split,
                sources,
                ResultMatcher(result),
                EExecutionBackend::Native);
        }
    }
}

TEST_F(TQueryEvaluateTest, GroupByArrayAgg)
{
    auto split = MakeSplit({
        {"k", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::String},
        {"v_any", EValueType::Any},
        {"ignore_null", EValueType::Boolean}
    });

    auto sources = std::vector<TSource>{
        {
            "k=1;v=\"Anna\"; ignore_null=%true",
            "k=2;v=\"Kiti\"",
            "k=3;v=\"Lydia\"",
            "k=4;v_any=[1;2;3]",
            "k=5; ignore_null=%true",
        },
        {
            "k=6;v=\"Vronsky\";v_any=6",
            "k=7;v=\"Levin\";v_any={x=1;y=2;}",
            "k=8;v=\"Karenin\"; ignore_null=%true",
            "k=9; ignore_null=%false",
        },
    };

    EvaluateCoordinatedGroupBy(
        "any_to_yson_string(array_agg(v, ignore_null)) as av, "
        "any_to_yson_string(array_agg(k, true)) as ak ,"
        "any_to_yson_string(array_agg(v_any, true)) as av_any, "
        "any_to_yson_string(array_agg(#, true)) as av_empty "
        "FROM [//t] group by 0",
        split,
        sources,
        [] (TRange<TUnversionedRow> rows, const TTableSchema& /* schema */) {
            ASSERT_EQ(rows.size(), 1ull);

            ASSERT_EQ(rows[0].GetCount(), 4u);

            ASSERT_EQ(rows[0][0].Type, EValueType::String);
            ASSERT_EQ(rows[0][1].Type, EValueType::String);

            auto av = rows[0][0].AsStringBuf();
            EXPECT_TRUE(av.Contains("Anna"));
            EXPECT_TRUE(av.Contains("Kiti"));
            EXPECT_TRUE(av.Contains("Lydia"));
            EXPECT_TRUE(av.Contains("Vronsky"));
            EXPECT_TRUE(av.Contains("Levin"));
            EXPECT_TRUE(av.Contains("Karenin"));
            EXPECT_TRUE(av.Contains("#"));

            auto ak = rows[0][1].AsStringBuf();
            for (int key = 1; key <= 9; ++key) {
                EXPECT_TRUE(ak.Contains(ToString(key)));
            }

            auto av_any = rows[0][2].AsStringBuf();
            EXPECT_TRUE(av_any.Contains("[1;2;3;]"));
            EXPECT_TRUE(av_any.Contains("6"));
            EXPECT_TRUE(av_any.Contains("{\"x\"=1;\"y\"=2;}"));
        });
}

TEST_F(TQueryEvaluateTest, GroupByOrderByCoordinated1)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64, ESortOrder::Ascending},
        {"b", EValueType::Int64, ESortOrder::Ascending},
        {"c", EValueType::Int64},
        {"d", EValueType::Int64},
    });

    auto sources = std::vector<TSource>{
        {"a=1;b=0;c=11;d=3", "a=2;b=1;c=12;d=2", "a=3;b=2;c=13;d=1"},
        {"a=4;b=0;c=14;d=3", "a=5;b=1;c=15;d=2", "a=6;b=2;c=16;d=1"},
        {"a=7;b=0;c=17;d=3", "a=8;b=1;c=18;d=2", "a=9;b=2;c=19;d=1"},
    };

    // TODO(dtorilov): disjoint test with non-optimized out group op.
    {
        // Simple.
        auto resultSplit = MakeSplit({{"m", EValueType::Int64}});
        auto result = YsonToRows({"m=0", "m=1", "m=2"}, resultSplit);
        EvaluateCoordinatedGroupBy("m from [//t] group by a % 3 as m order by m limit 3", split, sources, ResultMatcher(result));
    }
    {
        // No primary key inside group key.
        auto resultSplit = MakeSplit({{"d", EValueType::Int64}});
        auto result = YsonToRows({"d=1", "d=2", "d=3"}, resultSplit);
        EvaluateCoordinatedGroupBy("d from [//t] group by d order by d limit 3", split, sources, ResultMatcher(result));
    }
    {
        // Full primary key inside group key.
        auto resultSplit = MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::Int64}});
        auto result = YsonToRows({"a=1;b=0", "a=2;b=1", "a=3;b=2", "a=4;b=0", "a=5;b=1"}, resultSplit);
        EvaluateCoordinatedGroupBy("a, b from [//t] group by a, b order by a, b limit 5", split, sources, ResultMatcher(result));
    }
    {
        // Full primary key inside group key, offset.
        auto resultSplit = MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::Int64}});
        auto result = YsonToRows({"a=3;b=2", "a=4;b=0", "a=5;b=1", "a=6;b=2", "a=7;b=0"}, resultSplit);
        EvaluateCoordinatedGroupBy("a, b from [//t] group by a, b order by a, b offset 2 limit 5", split, sources, ResultMatcher(result));
    }
    {
        // Primary key prefix inside group key.
        auto resultSplit = MakeSplit({{"a", EValueType::Int64}});
        auto result = YsonToRows({"a=1", "a=2", "a=3", "a=4", "a=5"}, resultSplit);
        EvaluateCoordinatedGroupBy("a from [//t] group by a order by a limit 5", split, sources, ResultMatcher(result));
    }
    {
        // Primary key prefix inside group key, offset.
        auto resultSplit = MakeSplit({{"a", EValueType::Int64}});
        auto result = YsonToRows({"a=3", "a=4", "a=5", "a=6", "a=7"}, resultSplit);
        EvaluateCoordinatedGroupBy("a from [//t] group by a order by a offset 2 limit 5", split, sources, ResultMatcher(result));
    }
    {
        // Primary key prefix inside group key, no sorting, limit.
        auto resultSplit = MakeSplit({{"a", EValueType::Int64}});
        auto result = YsonToRows({"a=1", "a=2", "a=3", "a=4", "a=5"}, resultSplit);
        EvaluateCoordinatedGroupBy("a from [//t] group by a limit 5", split, sources, ResultMatcher(result));
    }
    {
        // Primary key prefix inside group key, no sorting, offset, limit.
        auto resultSplit = MakeSplit({{"a", EValueType::Int64}});
        auto result = YsonToRows({"a=3", "a=4", "a=5", "a=6", "a=7"}, resultSplit);
        EvaluateCoordinatedGroupBy("a from [//t] group by a offset 2 limit 5", split, sources, ResultMatcher(result));
    }
    {
        // Primary key suffix inside group key.
        auto resultSplit = MakeSplit({{"b", EValueType::Int64}});
        auto result = YsonToRows({"b=0", "b=1", "b=2"}, resultSplit);
        EvaluateCoordinatedGroupBy("b from [//t] group by b order by b limit 5", split, sources, ResultMatcher(result));
    }
    {
        // Primary key suffix inside group key, offset.
        auto resultSplit = MakeSplit({{"b", EValueType::Int64}});
        auto result = YsonToRows({"b=2"}, resultSplit);
        EvaluateCoordinatedGroupBy("b from [//t] group by b order by b offset 2 limit 5", split, sources, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, GroupByOrderByCoordinated2)
{
    for (int dataLength = 100; dataLength <= 1000; dataLength += 100) {
        for (int splitLength = 20; splitLength < 50; splitLength += 5) {
            int offset = (std::rand() % (dataLength * 2));
            int limit = (std::rand() % (dataLength * 2));

            auto split = MakeSplit({{"a", EValueType::Int64, ESortOrder::Ascending}});
            auto sources = std::vector<TSource>{};
            for (int a = 0; a < dataLength; ++a) {
                if (sources.empty() || std::ssize(sources.back()) == splitLength) {
                    sources.emplace_back();
                }
                sources.back().push_back(Format("a=%v", a));
            }

            auto resultSplit = MakeSplit({{"a", EValueType::Int64}});
            auto resultData = TSource{};
            for (int a = offset; a < std::min(offset + limit, dataLength); ++a) {
                resultData.push_back(Format("a=%v", a));
            }
            auto result = YsonToRows(resultData, resultSplit);

            EvaluateCoordinatedGroupBy(
                Format("a from [//t] group by a order by a offset %v limit %v", offset, limit),
                split,
                sources,
                ResultMatcher(result));
        }
    }
}

TEST_F(TQueryEvaluateTest, GroupByOrderByCoordinated3)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64, ESortOrder::Ascending},
        {"b", EValueType::Int64, ESortOrder::Ascending},
    });

    auto sources = std::vector<TSource>{
        {"a=1;b=0", "a=2;b=1", "a=3;b=2"},
        {"a=4;b=0", "a=5;b=1", "a=6;b=2"},
        {"a=7;b=0", "a=8;b=1", "a=9;b=2"},
    };

    {
        auto resultSplit = MakeSplit({{"s", EValueType::Int64}, {"b", EValueType::Int64}});
        auto result = YsonToRows({"s=12;b=0"}, resultSplit);
        EvaluateCoordinatedGroupBy("sum(a) as s, b FROM [//t] where b = 0    group by b order by b limit 3", split, sources, ResultMatcher(result));
        EvaluateCoordinatedGroupBy("sum(a) as s, b FROM [//t] where b in (0) group by b order by b limit 3", split, sources, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"s", EValueType::Int64}, {"b", EValueType::Int64}});
        auto result = YsonToRows({"s=12;b=0", "s=15;b=1"}, resultSplit);
        EvaluateCoordinatedGroupBy("sum(a) as s, b FROM [//t] where b = 0 or b = 1 group by b order by b limit 3", split, sources, ResultMatcher(result));
        EvaluateCoordinatedGroupBy("sum(a) as s, b FROM [//t] where b in (0, 1)    group by b order by b limit 3", split, sources, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"s", EValueType::Int64}, {"b", EValueType::Int64}});
        auto result = YsonToRows({"s=12;b=0", "s=15;b=1", "s=18;b=2"}, resultSplit);
        EvaluateCoordinatedGroupBy("sum(a) as s, b FROM [//t] where b = 0 or b = 1 or b = 2 group by b order by b limit 3", split, sources, ResultMatcher(result));
        EvaluateCoordinatedGroupBy("sum(a) as s, b FROM [//t] where b in (0, 1, 2)          group by b order by b limit 3", split, sources, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, GroupByOrderByCoordinated4)
{
    // Was broken by first iteration of "Optimize Group By + Order By".
    auto split = MakeSplit({
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"k2", EValueType::Int64, ESortOrder::Ascending},
        {"k3", EValueType::Int64, ESortOrder::Ascending},
    });

    std::vector<TSource> sources = {
        {"k1=1;k2=2;k3=5"},
        {"k1=1;k2=3;k3=6"},
        {"k1=1;k2=3;k3=8"},
        {"k1=1;k2=4;k3=7"},
    };

    auto resultSplit = MakeSplit({{"k1", EValueType::Int64}, {"k3", EValueType::Int64}, {"k2", EValueType::Int64}});
    auto result = YsonToRows({"k1=1;k3=5;k2=2", "k1=1;k3=6;k2=3", "k1=1;k3=7;k2=4", "k1=1;k3=8;k2=3"}, resultSplit);
    EvaluateCoordinatedGroupBy("k1, k3, k2 from [//t] where k1 in (1) group by k1, k3, k2 order by k1, k3, k2 limit 10000", split, sources, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, GroupByOrderByCoordinatedWithPrimaryKeyPrefix)
{
    auto split = MakeSplit({
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"k2", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Int64},
    });

    auto sources = std::vector<TSource>{
        {"k1=1;k2=1;v=0", "k1=1;k2=2;v=0", "k1=2;k2=3;v=0", "k1=3;k2=4;v=0", "k1=4;k2=5;v=0", "k1=5;k2=6;v=0"},
        {"k1=6;k2=7;v=0", "k1=6;k2=8;v=0", "k1=7;k2=9;v=0", "k1=8;k2=10;v=0", "k1=9;k2=11;v=0"},
    };

    auto resultSplit = MakeSplit({{"k1", EValueType::Int64}});
    auto resultData = TSource{};
    for (int i = 1; i <= 9; ++i) {
        resultData.push_back(Format("k1=%v", i));
    }
    auto result = YsonToRows(resultData, resultSplit);
    EvaluateCoordinatedGroupBy("k1 from [//t] group by k1 order by k1 limit 1000", split, sources, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, GroupByOrderByCoordinatedWithAggregates)
{
    auto split = MakeSplit({
        {"k1", EValueType::String, ESortOrder::Ascending},
        {"k2", EValueType::Int64, ESortOrder::Ascending},
        {"v1", EValueType::Int64},
        {"v2", EValueType::Int64},
    });

    auto sources = std::vector<TSource>{
        {"k1=a;k2=0;v1=1;v2=1", "k1=a;k2=1;v1=2;v2=2", "k1=a;k2=2;v1=4;v2=4"},
        {"k1=a;k2=3;v1=2;v2=6", "k1=a;k2=4;v1=1;v2=9"},
        {"k1=b;k2=5;v1=3;v2=3", "k1=b;k2=6;v1=1;v2=5"},
        {"k1=b;k2=7;v1=3;v2=7", "k1=b;k2=8;v1=4;v2=8"},
    };

    {
        auto result = YsonToRows({
            "k1=a;v1=1;s=10",
            "k1=a;v1=2;s=8",
            "k1=a;v1=4;s=4",
            "k1=b;v1=1;s=5",
            "k1=b;v1=3;s=10",
            "k1=b;v1=4;s=8",
        }, MakeSplit({
            {"k1", EValueType::String},
            {"v1", EValueType::Int64},
            {"s", EValueType::Int64},
        }));
        EvaluateCoordinatedGroupBy(
            "k1, v1, sum(v2) as s from [//t] group by k1, v1 order by k1, v1 limit 1000",
            split,
            sources,
            ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"k1", EValueType::String}, {"s", EValueType::Int64}});
        auto result = YsonToRows({
            "k1=a;s=1",
            "k1=a;s=1",
            "k1=a;s=1",
            "k1=a;s=1",
            "k1=a;s=1",
            "k1=b;s=1",
            "k1=b;s=1",
            "k1=b;s=1",
            "k1=b;s=1",
        }, resultSplit);
        EvaluateCoordinatedGroupBy(
            "k1, sum(1) as s from [//t] group by k1, k2 order by k1, k2 limit 1000",
            split,
            sources,
            ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"k1", EValueType::String}, {"s", EValueType::Int64}});
        auto result = YsonToRows({
            "k1=a;s=1",
            "k1=a;s=1",
            "k1=a;s=1",
            "k1=a;s=1",
            "k1=a;s=1",
            "k1=b;s=1",
        }, resultSplit);
        EvaluateCoordinatedGroupBy(
            "k1, sum(1) as s from [//t] group by k1, k2 order by k1, k2 limit 6",
            split,
            sources,
            ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"k1", EValueType::String}, {"s", EValueType::Int64}});
        auto result = YsonToRows({"k1=a;s=5", "k1=b;s=4"}, resultSplit);
        EvaluateCoordinatedGroupBy(
            "k1, sum(1) as s from [//t] group by k1 order by k1 limit 1000",
            split,
            sources,
            ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"k1", EValueType::String}, {"s", EValueType::Int64}});
        auto result = YsonToRows({"k1=a;s=5", "k1=b;s=4"}, resultSplit);
        EvaluateCoordinatedGroupBy(
            "k1, sum(1) as s from [//t] group by k1 order by k1 limit 3",
            split,
            sources,
            ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"s", EValueType::Int64}});
        auto result = YsonToRows({}, resultSplit);
        EvaluateCoordinatedGroupBy(
            "sum(1) as s from [//t] group by 1000+1 limit 0",
            split,
            sources,
            ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"s", EValueType::Int64}});
        auto result = YsonToRows({"s=9"}, resultSplit);
        for (int i = 1; i < 15; ++i) {
            EvaluateCoordinatedGroupBy(
                Format("sum(1) as s from [//t] group by 1000+1 limit %v", i),
                split,
                sources,
                ResultMatcher(result));
        }
    }
}

TEST_F(TQueryEvaluateTest, GroupByCoordinatedWithAggregates1)
{
    auto split = MakeSplit({
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"k2", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Int64},
    });

    auto sources = std::vector<TSource>{
        {
            "k1=0;k2=0;v=0",
            "k1=1;k2=0;v=1",
            "k1=2;k2=0;v=2",
            "k1=3;k2=0;v=3",
        },
        {
            "k1=3;k2=1;v=4",
            "k1=4;k2=0;v=5",
        },
    };

    {
        auto resultSplit = MakeSplit({{"k1", EValueType::Int64}, {"sv", EValueType::Int64}});
        auto result = YsonToRows({
            "k1=1;sv=1",
            "k1=2;sv=2",
            "k1=3;sv=7",
            "k1=4;sv=5",
        }, resultSplit);
        EvaluateCoordinatedGroupBy(
            "k1, sum(v) as sv from [//t] group by k1 offset 1 limit 5",
            split,
            sources,
            ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, GroupByCoordinatedWithAggregates2)
{
    auto split = MakeSplit({
        {"k0", EValueType::Int64, ESortOrder::Ascending},
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"v2", EValueType::Int64},
        {"v3", EValueType::Int64},
    });

    auto sources = std::vector<TSource>{
        {
            "k0=1;k1=1;v2=1;v3=42",
            "k0=1;k1=2;v2=2;v3=1",
        },

        {
            "k0=1;k1=3;v2=2;v3=1",
            "k0=1;k1=4;v2=1;v3=0",
        },
    };

    {
        auto resultSplit = MakeSplit({
            {"k0", EValueType::Int64},
            {"v2", EValueType::Int64},
            {"mv", EValueType::Int64},
        });
        auto result = YsonToRows({
            "k0=1;v2=1;mv=0",
        }, resultSplit);
        EvaluateCoordinatedGroupBy(
            "select k0, v2, min(v3) as mv from [//t] group by k0, v2 limit 1",
            split,
            sources,
            ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, GroupByCoordinatedWithAggregates3)
{
    auto split = MakeSplit({
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"k2", EValueType::Int64, ESortOrder::Ascending},
        {"v1", EValueType::Int64},
    });

    auto sources = std::vector<TSource>{};
    for (int i = 0; i < 100; ++i) {
        if (i == 0 || i == 30 || i == 60) {
            sources.emplace_back();
        }

        sources.back().push_back(Format("k1=%v;k2=%v;v1=%v", i / 10, i % 10, i));
    }

    {
        auto resultSplit = MakeSplit({{"k1", EValueType::Int64}, {"s", EValueType::Int64}});
        auto result = YsonToRows({"k1=0;s=45"}, resultSplit);
        EvaluateCoordinatedGroupBy(
            "k1, sum(v1) as s from [//t] group by k1 limit 1",
            split,
            sources,
            ResultMatcher(result));
    }

    {
        auto resultSplit = MakeSplit({{"k1", EValueType::Int64}, {"s", EValueType::Int64}});
        auto result = YsonToRows({"k1=0;s=45", "k1=1;s=145"}, resultSplit);
        EvaluateCoordinatedGroupBy(
            "k1, sum(v1) as s from [//t] group by k1 limit 2",
            split,
            sources,
            ResultMatcher(result));
    }

    {
        auto resultSplit = MakeSplit({{"k1", EValueType::Int64}, {"s", EValueType::Int64}});
        auto result = YsonToRows({"k1=1;s=145"}, resultSplit);
        EvaluateCoordinatedGroupBy(
            "k1, sum(v1) as s from [//t] group by k1 offset 1 limit 1",
            split,
            sources,
            ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, GroupByCoordinatedWithAggregates4)
{
    auto split = MakeSplit({
        {"k0", EValueType::Int64, ESortOrder::Ascending},
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"k2", EValueType::Int64, ESortOrder::Ascending},
    });

    auto sources = std::vector<TSource>{
        {
            "k0=#;k1=1;k2=9",
            "k0=#;k1=2;k2=8",
            "k0=#;k1=3;k2=7",
            "k0=#;k1=4;k2=6",
        },
        {
            "k0=#;k1=5;k2=5",
            "k0=#;k1=6;k2=4",
            "k0=#;k1=7;k2=3",
        },
        {
            "k0=#;k1=8;k2=2",
            "k0=#;k1=9;k2=1",

            "k0=0;k1=0;k2=0",
            "k0=0;k1=1;k2=5",
        },
    };

    {
        auto result = YsonToRows({
            "k0=#;k2=1",
            "k0=0;k2=0",
        }, MakeSplit({
            {"k0", EValueType::Int64},
            {"k2", EValueType::Int64},
        }));

        for (int i = 0; i < 10; ++i) {
            EvaluateCoordinatedGroupBy(
                "select k0, min(k2) as mk from [//t] group by k0",
                split,
                sources,
                ResultMatcher(result));
        }
    }
}

TEST_F(TQueryEvaluateTest, GroupByCoordinatedWithTotalsNoLimitNoPrimaryKeyInGroupKey)
{
    auto split = MakeSplit({
        {"pk", EValueType::Int64, ESortOrder::Ascending},
        {"gk", EValueType::Int64},
        {"v", EValueType::Int64},
    });

    for (int iteration = 0; iteration < 10; ++iteration) {
        auto sources = std::vector<TSource>();
        auto expected = THashMap<std::optional<i64>, i64>();

        for (i64 pk = 0; pk < 100; ++pk) {
            i64 gk = std::rand() % 20;
            i64 v = std::rand() % 100;

            expected[gk] += v;
            expected[std::nullopt] += v;

            bool shouldMakeNewPartition = (std::rand() % 8) == 0;

            if (shouldMakeNewPartition || sources.empty()) {
                sources.emplace_back();
            }

            sources.back().emplace_back(Format("pk=%v;gk=%v;v=%v", pk, gk, v));
        }

        EvaluateCoordinatedGroupBy(
            "gk, sum(v) as v from [//t] group by gk with totals",
            split,
            sources,
            [&] (TRange<TRow> actual, const TTableSchema& /*schema*/) {
                auto expectedCopy = expected;
                EXPECT_EQ(actual.size(), expectedCopy.size());
                for (const auto& row : actual) {
                    auto key = (row[0].Type == EValueType::Null) ? std::nullopt : std::optional(row[0].Data.Int64);
                    i64 value = row[1].Data.Int64;
                    EXPECT_EQ(value, expectedCopy[key]);
                    expectedCopy.erase(key);
                }
                ASSERT_TRUE(expectedCopy.empty());
            });
    }
}

TEST_F(TQueryEvaluateTest, GroupByCoordinatedWithTotalsTotalRowCount)
{
    auto split = MakeSplit({
        {"k", EValueType::Int64},
        {"v", EValueType::Int64},
    });

    auto sources = std::vector<TSource>();

    std::set<i64> cardinality;

    for (i64 i = 0; i < 100; ++i) {
        i64 k = std::rand() % 100;
        i64 v = std::rand() % 100;
        cardinality.insert(v);

        bool shouldMakeNewPartition = (std::rand() % 8) == 0;

        if (shouldMakeNewPartition || sources.empty()) {
            sources.emplace_back();
        }

        sources.back().emplace_back(Format("k=%v;v=%v", k, v));
    }

    {
        auto statistics = EvaluateCoordinatedGroupBy(
            "sum(1) from [//t] group by v with totals limit 10",
            split,
            sources,
            AnyMatcher);

        EXPECT_EQ(std::ssize(cardinality), statistics.Statistics.GroupedRowCount.GetTotal());
    }

    {
        auto statistics = EvaluateCoordinatedGroupBy(
            "sum(1) from [//t] group by v with totals order by v limit 10",
            split,
            sources,
            AnyMatcher);

        EXPECT_EQ(std::ssize(cardinality), statistics.Statistics.GroupedRowCount.GetTotal());
    }

    {
        auto statistics = EvaluateCoordinatedGroupBy(
            "ks from [//t] group by v with totals order by sum(k) as ks limit 10",
            split,
            sources,
            AnyMatcher);

        EXPECT_EQ(std::ssize(cardinality), statistics.Statistics.GroupedRowCount.GetTotal());
    }
}

TEST_F(TQueryEvaluateTest, GroupByCoordinatedWithTotalsNoLimitPrimaryKeyPrefixInGroupKey)
{
    auto split = MakeSplit({
        {"k0", EValueType::Int64, ESortOrder::Ascending},
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Int64},
    });

    for (int iteration = 0; iteration < 10; ++iteration) {
        auto sources = std::vector<TSource>();
        auto expected = THashMap<std::optional<i64>, i64>();

        for (i64 i = 0; i < 100; ++i) {
            i64 k0 = i / 10;
            i64 k1 = i % 10;

            i64 v = std::rand() % 100;

            expected[k0] += v;
            expected[std::nullopt] += v;

            bool shouldMakeNewPartition = (std::rand() % 8) == 0;

            if (shouldMakeNewPartition || sources.empty()) {
                sources.emplace_back();
            }

            sources.back().emplace_back(Format("k0=%v;k1=%v;v=%v", k0, k1, v));
        }

        EvaluateCoordinatedGroupBy(
            "k0, sum(v) as v from [//t] group by k0 with totals",
            split,
            sources,
            [&] (TRange<TRow> actual, const TTableSchema& /*schema*/) {
                auto expectedCopy = expected;
                EXPECT_EQ(actual.size(), expectedCopy.size());
                for (const auto& row : actual) {
                    auto key = (row[0].Type == EValueType::Null) ? std::nullopt : std::optional(row[0].Data.Int64);
                    i64 value = row[1].Data.Int64;
                    EXPECT_EQ(value, expectedCopy[key]);
                    expectedCopy.erase(key);
                }
                ASSERT_TRUE(expectedCopy.empty());
            });
    }
}

TEST_F(TQueryEvaluateTest, GroupByCoordinatedWithTotalsWithLimitNoPrimaryKeyInGroupKey)
{
    auto split = MakeSplit({
        {"pk", EValueType::Int64, ESortOrder::Ascending},
        {"gk", EValueType::Int64},
        {"v", EValueType::Int64},
    });

    for (int iteration = 0; iteration < 1; ++iteration) {
        auto sources = std::vector<TSource>();
        auto expected = THashMap<std::optional<i64>, i64>();

        for (i64 pk = 0; pk < 100; ++pk) {
            i64 gk = std::rand() % 20;
            i64 v = std::rand() % 100;

            expected[std::nullopt] += v;
            expected[gk] += v;

            bool shouldMakeNewPartition = (std::rand() % 8) == 0;

            if (shouldMakeNewPartition || sources.empty()) {
                sources.emplace_back();
            }

            sources.back().emplace_back(Format("pk=%v;gk=%v;v=%v", pk, gk, v));
        }

        for (i64 limit = 1; limit < 100; ++limit) {
            EvaluateCoordinatedGroupBy(
                Format("gk, sum(v) as v from [//t] group by gk with totals limit %v", limit),
                split,
                sources,
                [&] (TRange<TRow> actual, const TTableSchema& /*schema*/) {
                    EXPECT_EQ(std::ssize(actual), std::min<i64>(std::ssize(expected), limit + 1));
                    for (const auto& row : actual) {
                        auto key = (row[0].Type == EValueType::Null) ? std::nullopt : std::optional(row[0].Data.Int64);
                        i64 value = row[1].Data.Int64;
                        auto expectedIt = expected.find(key);
                        ASSERT_NE(expectedIt, expected.end());
                        EXPECT_EQ(value, expectedIt->second);
                    }
                });
        }
    }
}

TEST_F(TQueryEvaluateTest, GroupByCoordinatedWithTotalsWithLimitPrimaryKeyPrefixInGroupKey)
{
    auto split = MakeSplit({
        {"k0", EValueType::Int64, ESortOrder::Ascending},
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Int64},
    });

    for (int iteration = 0; iteration < 10; ++iteration) {
        auto sources = std::vector<TSource>();

        auto expectedList = std::vector<THashMap<std::optional<i64>, i64>>();

        expectedList.emplace_back();
        expectedList.back()[std::nullopt] = 0;

        for (i64 i = 0; i < 100; ++i) {
            i64 k0 = i / 10;
            i64 k1 = i % 10;

            if (k1 == 0) {
                expectedList.emplace_back(expectedList.back());
            }

            i64 v = std::rand() % 100;

            expectedList.back()[k0] += v;
            expectedList.back()[std::nullopt] += v;

            bool shouldMakeNewPartition = (std::rand() % 8) == 0;

            if (shouldMakeNewPartition || sources.empty()) {
                sources.emplace_back();
            }

            sources.back().emplace_back(Format("k0=%v;k1=%v;v=%v", k0, k1, v));
        }

        for (int limit = 1; limit <= 10; ++limit) {
            EvaluateCoordinatedGroupBy(
                Format("k0, sum(v) as v from [//t] group by k0 with totals limit %v", limit),
                split,
                sources,
                [&] (TRange<TRow> actual, const TTableSchema& /*schema*/) {
                    auto expected = expectedList[limit];
                    EXPECT_EQ(actual.size(), expected.size());
                    for (const auto& row : actual) {
                        auto key = (row[0].Type == EValueType::Null) ? std::nullopt : std::optional(row[0].Data.Int64);
                        i64 value = row[1].Data.Int64;
                        EXPECT_EQ(value, expected[key]);
                        expected.erase(key);
                    }
                    ASSERT_TRUE(expected.empty());
                });
        }
    }
}

TEST_F(TQueryEvaluateTest, GroupByNoLimitCoordinated)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64, ESortOrder::Ascending},
        {"b", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Int64},
    });

    auto sources = std::vector<TSource>{};
    for (int i = 0; i < 100; ++i) {
        if (i == 0 || i == 30 || i == 60) {
            sources.emplace_back();
        }

        sources.back().push_back(Format("a=%v;b=%v;v=%v", i / 10, i % 10, i));
    }

    auto grouped = THashMap<std::pair<int, int>, int>{};

    for (int i = 0; i < 100; ++i) {
        int k = i / 10;
        int x = i % 2;
        int b = i % 10;
        grouped[std::pair(k, x)] += b;
    }

    auto unsortedRows = std::vector<std::tuple<int, int, int>>{};
    for (auto& [key, value] : grouped) {
        unsortedRows.emplace_back(key.first, key.second, value);
    }

    std::sort(unsortedRows.begin(), unsortedRows.end());
    auto sortedRows = TSource{};
    for (auto& item : unsortedRows) {
        sortedRows.push_back(Format("k=%v;x=%v;s=%v", std::get<0>(item), std::get<1>(item), std::get<2>(item)));
    }

    auto resultSplit = MakeSplit({{"k", EValueType::Int64}, {"x", EValueType::Int64}, {"s", EValueType::Int64}});
    auto result = YsonToRows(sortedRows, resultSplit);

    for (int i = 0; i < 100; ++i) {
        EvaluateCoordinatedGroupBy(
            "k, x, sum(b) as s from [//t] group by a as k, v % 2 as x",
            split,
            sources,
            OrderedResultMatcher(result, std::vector<std::string>{"k", "x"}));
    }
}

TEST_F(TQueryEvaluateTest, GroupByWithNoKeyColumnsInTableSchema)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
    });

    auto sources = std::vector<TSource>{
        {"a=0;b=0", "a=1;b=1", "a=2;b=1"},
        {"a=2;b=1", "a=3;b=1", "a=3;b=1"},
        {"a=3;b=1", "a=4;b=1", "a=4;b=1"},
        {"a=4;b=1", "a=4;b=1"},
    };

    {
        auto resultSplit = MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::Int64}});
        auto result = YsonToRows({"a=0;b=0", "a=1;b=1", "a=2;b=2", "a=3;b=3", "a=4;b=4"}, resultSplit);
        EvaluateCoordinatedGroupBy(
            "a, sum(b) as b from [//t] group by a",
            split,
            sources,
            [] (TRange<TRow> result, const TTableSchema& /*tableSchema*/) {
                for (int i = 0; i < 5; ++i) {
                    bool found = false;
                    for (const auto& row : result) {
                        if (row[0].Data.Int64 == i && row[1].Data.Int64 == i) {
                            found = true;
                        }
                    }
                    ASSERT_TRUE(found);
                }
            });
    }

    {
        auto resultSplit = MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::Int64}});
        auto result = YsonToRows({"a=0;b=0", "a=1;b=1", "a=2;b=2", "a=3;b=3", "a=4;b=4"}, resultSplit);
        EvaluateCoordinatedGroupBy(
            "a, sum(b) as b from [//t] group by a limit 1000",
            split,
            sources,
            OrderedResultMatcher(result, {"a"}));
    }
}

TEST_F(TQueryEvaluateTest, GroupByWithIdenticalOrderKey)
{
    auto split = MakeSplit({
        {"k0", EValueType::Int64, ESortOrder::Ascending},
        {"v1", EValueType::Int64},
        {"v2", EValueType::Int64},
    });

    auto sources = std::vector<TSource>{
        {
            "k0=0;v1=1;v2=42",
            "k0=1;v1=2;v2=1",
        },
        {
            "k0=2;v1=2;v2=42",
            "k0=3;v1=1;v2=1",
        },
    };

    {
        auto resultSplit = MakeSplit({{"m", EValueType::Int64}});
        auto result = YsonToRows({"m=1"}, resultSplit);
        EvaluateCoordinatedGroupBy("min(v2) as m from [//t] group by v1 order by (v1-v1) limit 1", split, sources, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, GroupByAlias)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto result = YsonToRows({
        "a=1;b=123",
        "a=2;b=156",
        "a=0;b=180",
    }, resultSplit);

    Evaluate("a % 3 as a, sum(a + b) as b FROM [//t] group by a", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByConstantWithTotals)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    // Group by constant expression with totals.
    {
        auto resultSplit = MakeSplit({
            {"x", EValueType::Boolean},
            {"q", EValueType::Int64},
            {"t", EValueType::Int64}
        });

        auto resultWithTotals = YsonToRows({
            "x=%false;q=1;t=200",
            "x=%true;q=1;t=240",
            "t=440",
        }, resultSplit);

        Evaluate("x, q, sum(b) as t FROM [//t] where a > 1 group by a % 2 = 1 as x, 1 as q with totals", split,
            source, ResultMatcher(resultWithTotals));
    }
}

TEST_F(TQueryEvaluateTest, GroupByExprAndSubexpWithTotals)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    // Group by expression and its subexpression.
    {
        auto resultSplit = MakeSplit({
            {"x", EValueType::Int64},
            {"q", EValueType::Int64},
            {"t", EValueType::Int64}
        });

        auto resultWithTotals = YsonToRows({
            "x=0;q=1;t=200",
            "x=1;q=2;t=240",
            "t=440",
        }, resultSplit);

        Evaluate("a % 2 as x, x + 1 as q, sum(b) as t FROM [//t] where a > 1 group by x, q with totals", split,
            source, ResultMatcher(resultWithTotals));
    }
}

TEST_F(TQueryEvaluateTest, GroupByWithTotals)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    auto resultSplitNoAggregate = MakeSplit({
        {"x", EValueType::Boolean}
    });

    auto resultWithTotalsNoAggregate = YsonToRows({
        "x=%false",
        "x=%true",
        "",
    }, resultSplitNoAggregate);

    Evaluate("x FROM [//t] where a > 1 group by a % 2 = 1 as x with totals", split,
        source, ResultMatcher(resultWithTotalsNoAggregate));

    auto resultSplit = MakeSplit({
        {"x", EValueType::Boolean},
        {"t", EValueType::Int64}
    });

    auto resultWithTotals = YsonToRows({
        "x=%false;t=200",
        "x=%true;t=240",
        "t=440",
    }, resultSplit);

    Evaluate("x, sum(b) as t FROM [//t] where a > 1 group by a % 2 = 1 as x with totals", split,
        source, ResultMatcher(resultWithTotals));

    auto resultWithTotalsAfterHaving = YsonToRows({
        "x=%true;t=240",
        "t=240",
    }, resultSplit);

    Evaluate("x, sum(b) as t FROM [//t] where a > 1 group by a % 2 = 1 as x having t > 200 with totals", split,
        source, ResultMatcher(resultWithTotalsAfterHaving));

    auto resultWithTotalsBeforeHaving = YsonToRows({
        "x=%true;t=240",
        "t=440",
    }, resultSplit);

    Evaluate("x, sum(b) as t FROM [//t] where a > 1 group by a % 2 = 1 as x with totals having t > 200", split,
        source, ResultMatcher(resultWithTotalsBeforeHaving));

    auto resultWithTotalsBeforeHaving2 = YsonToRows({
        "x=%false;t=200",
        "t=440",
    }, resultSplit);

    Evaluate("x, sum(b) as t FROM [//t] where a > 1 group by a % 2 = 1 as x with totals having t < 220", split,
        source, ResultMatcher(resultWithTotalsBeforeHaving2));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByWithTotalsNulls)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "b=20",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"t", EValueType::Int64}
    });

    auto resultWithTotals = YsonToRows({}, resultSplit);

    EvaluateExpectingError(
        "x, sum(b) as t FROM [//t] group by a % 2 as x with totals",
        split,
        source,
        /*evaluateOptions*/ {},
        "Null values are forbidden in group key");

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByWithTotalsEmpty)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"t", EValueType::Int64}
    });

    auto resultWithTotals = YsonToRows({
    }, resultSplit);

    Evaluate("x, sum(b) as t FROM [//t] group by a % 2 as x with totals", split,
        source, ResultMatcher(resultWithTotals));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByWithLimitFirst)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64, ESortOrder::Ascending},
        {"b", EValueType::Int64}
    });

    TSource source;
    for (int i = 0; i < 10; i++) {
        source.push_back(Format("a=%v;b=%v", 1, i));
    }

    auto resultSplit = MakeSplit({
        {"f", EValueType::Int64}
    });

    auto result = YsonToRows({
        "f=0",
    }, resultSplit);

    auto rowsRead = EvaluateWithQueryStatistics(
        "first(b) as f FROM [//t] group by a limit 1",
        split,
        source,
        ResultMatcher(result)).second.RowsRead.GetTotal();
    EXPECT_EQ(rowsRead, 3);

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByWithLimitFirstString)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64, ESortOrder::Ascending},
        {"b", EValueType::String},
        {"c", EValueType::Int64}
    });

    TSource source;
    for (int i = 0; i < 10; i++) {
        source.push_back(Format("a=%v;b=%Qv;c=%v", i % 3, i, i));
    }

    auto resultSplit = MakeSplit({
        {"f", EValueType::String}
    });

    auto result = YsonToRows({
        "f=\"0\"",
    }, resultSplit);

    auto queryStatistics = EvaluateWithQueryStatistics(
        "first(b) as f FROM [//t] group by a limit 1",
        split,
        source,
        ResultMatcher(result)).second;
    EXPECT_EQ(queryStatistics.RowsRead.GetTotal(), 3);

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, TrickyAggregateResolve)
{
    auto split = MakeSplit({});

    TSource source;
    for (int i = 0; i < 100; i++) {
        source.push_back("");
    }

    auto resultSplit = MakeSplit({
        {"x", EValueType::Uint64},
        {"y", EValueType::Double}
    });

    auto result = YsonToRows({
        "x=100u;y=100.0"
    }, resultSplit);

    Evaluate(
        "sum(1u) as x, double(sum(0)) + sum(1u) as y from [//t] group by 1",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, ComplexWithAliases)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"t", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=0;t=200",
        "x=1;t=241",
    }, resultSplit);

    Evaluate("a % 2 as x, sum(b) + x as t FROM [//t] where a > 1 group by x", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, Complex)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"t", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=0;t=200",
        "x=1;t=241",
    }, resultSplit);

    Evaluate("x, sum(b) + x as t FROM [//t] where a > 1 group by a % 2 as x", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, Complex2)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"q", EValueType::Int64},
        {"t", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=0;q=0;t=200",
        "x=1;q=0;t=241",
    }, resultSplit);

    Evaluate(
        "x, q, sum(b) + x as t FROM [//t] where a > 1 group by a % 2 as x, 0 as q",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, ComplexBigResult)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    TSource source;
    for (size_t i = 0; i < 10000; ++i) {
        source.push_back(Format("a=%v;b=%v", i, i * 10));
    }

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"t", EValueType::Int64}
    });

    std::vector<TOwningRow> result;

    for (size_t i = 2; i < 10000; ++i) {
        result.push_back(YsonToRow(Format("x=%v;t=%v", i, i * 10 + i), resultSplit, false));
    }

    Evaluate("x, sum(b) + x as t FROM [//t] where a > 1 group by a as x", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, ComplexWithNull)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
        "a=10",
        "b=1",
        "b=2",
        "b=3",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"t", EValueType::Int64},
        {"y", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=1;t=251;y=250",
        "x=0;t=200;y=200",
        "y=6",
    }, resultSplit);

    Evaluate("x, sum(b) + x as t, sum(b) as y FROM [//t] group by a % 2 as x", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByWithTotalsAndLimit)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    const size_t limit = 20;
    const i64 groupKeyCardinality = 127;
    std::unordered_map<i64, i64> groupedValues;
    i64 totalSum = 0;

    auto groupRow = [&] (i64 key, i64 value) {
        i64 x = key % groupKeyCardinality;
        groupedValues[x] += value;
        totalSum += value;
    };

    TSource source;
    for (int i = 0; i < 1000; ++i) {
        auto key = std::rand() % 10000 + 1000;
        auto value = key * 10;

        source.push_back(Format("a=%v;b=%v", key, value));
        groupRow(key, value);
    }

    for (int i = 0; i < 1000; ++i) {
        auto key = 1000 - i;
        auto value = key * 10;

        source.push_back(Format("a=%v;b=%v", key, value));
        groupRow(key, value);
    }

    Evaluate(Format("x, sum(b) as y FROM [//t] group by a %% %v as x with totals limit %v", groupKeyCardinality, limit),
        split, source, [&] (TRange<TRow> actual, const TTableSchema& /*schema*/) {
            EXPECT_EQ(actual.size(), limit + 1ul);

            for (auto row : actual) {
                if (row[0].Type != EValueType::Null) {
                    EXPECT_EQ(groupedValues.at(row[0].Data.Int64), row[1].Data.Int64);
                } else {
                    EXPECT_EQ(row[1].Data.Int64, totalSum);
                }
            }
        });

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByDisjointTotalsLimit)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64, ESortOrder::Ascending},
        {"b", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Int64}
    });

    size_t limit = 20;
    std::vector<std::pair<i64, i64>> orderedKeys;
    THashMap<std::pair<i64, i64>, i64> groupedValues;
    i64 totalSum = 0;

    auto groupRow = [&] (i64 a, i64 b, i64 value) {
        auto key = std::pair(a, b % 3);

        if (!groupedValues.count(key)) {
            if (groupedValues.size() >= limit) {
                return;
            } else {
                orderedKeys.push_back(key);
            }
        }

        groupedValues[key] += value;
        totalSum += value;
    };

    TSource source;
    for (int i = 0; i < 100; ++i) {
        auto a = i / 10;
        auto b = i % 10;
        auto v = i;

        source.push_back(Format("a=%v;b=%v;v=%v", a, b, v));
        groupRow(a, b, v);
    }

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"y", EValueType::Int64},
        {"s", EValueType::Int64},
    });

    std::vector<TOwningRow> result;
    for (auto [a, b] : orderedKeys) {
        auto resultRow = Format("x=%v;y=%v;s=%v", a, b, groupedValues[std::pair(a, b)]);
        result.push_back(YsonToRow(resultRow, resultSplit, false));
    }
    // TODO(lukyan): Try to make stable order of totals row
    result.push_back(YsonToRow("s=" + std::to_string(totalSum), resultSplit, true));

    Evaluate("x, y, sum(v) as s FROM [//t] group by a as x, b % 3 as y with totals limit 20",
        split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinGroupByWithLimit)
{
    TSplitMap splits;
    std::vector<TSource> sources(2);

    splits["//left"] = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//right"] = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    const size_t limit = 20;
    const i64 groupKeyCardinality = 31;
    std::unordered_map<i64, i64> groupedValues;
    i64 totalSum = 0;

    auto groupRow = [&] (i64 key, i64 value) {
        i64 x = key % groupKeyCardinality;
        groupedValues[x] += value;
        totalSum += value;
    };

    for (int i = 0; i < 1000; ++i) {
        auto key = i;
        auto value = key * 10;

        bool joined = true;

        if (std::rand() % 2) {
            sources[0].push_back(Format("a=%v", key));
        } else {
            joined = false;
        }

        if (std::rand() % 2) {
            sources[1].push_back(Format("a=%v;b=%v", key, value));
        } else {
            joined = false;
        }

        if (joined) {
            groupRow(key, value);
        }
    }

    Evaluate(
        Format(
            "x, sum(b) as y FROM [//left] join [//right] using a group by a %% %v as x with totals limit %v",
            groupKeyCardinality,
            limit),
        splits,
        sources,
        [&] (TRange<TRow> actual, const TTableSchema& /*schema*/) {
            EXPECT_EQ(actual.size(), limit + 1ul);

            for (auto row : actual) {
                if (row[0].Type != EValueType::Null) {
                    EXPECT_EQ(groupedValues.at(row[0].Data.Int64), row[1].Data.Int64);
                } else {
                    EXPECT_EQ(row[1].Data.Int64, totalSum);
                }
            }
        });

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, HavingClause1)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=1;b=10",
        "a=2;b=20",
        "a=2;b=20",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"t", EValueType::Int64},
    });

    auto result = YsonToRows({
        "x=1;t=20",
    }, resultSplit);

    Evaluate("a as x, sum(b) as t FROM [//t] group by a having a = 1", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, HavingClause2)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=1;b=10",
        "a=2;b=20",
        "a=2;b=20",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"t", EValueType::Int64},
    });

    auto result = YsonToRows({
        "x=1;t=20",
    }, resultSplit);

    Evaluate("a as x, sum(b) as t FROM [//t] group by a having sum(b) = 20", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, HavingClause3)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=1;b=10",
        "a=2;b=20",
        "a=2;b=20",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=1",
    }, resultSplit);

    Evaluate("a as x FROM [//t] group by a having sum(b) = 20", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, IsNull)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=9;b=90",
        "a=10",
        "b=1",
        "b=2",
        "b=3",
    };

    auto resultSplit = MakeSplit({
        {"b", EValueType::Int64}
    });

    auto result = YsonToRows({
        "b=1",
        "b=2",
        "b=3",
    }, resultSplit);

    Evaluate("b FROM [//t] where is_null(a)", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, DoubleSum)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=1.",
        "a=1.",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Double},
        {"t", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=2.;t=3",
    }, resultSplit);

    Evaluate("sum(a) as x, sum(1) as t FROM [//t] group by 1", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, ComplexStrings)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"s", EValueType::String}
    });

    auto source = TSource{
        "a=10;s=x",
        "a=20;s=y",
        "a=30;s=x",
        "a=40;s=x",
        "a=42",
        "a=50;s=x",
        "a=60;s=y",
        "a=70;s=z",
        "a=72",
        "a=80;s=y",
        "a=85",
        "a=90;s=z",
        "a=11;s=\"\"",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::String},
        {"t", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=y;t=160",
        "x=x;t=120",
        "t=199",
        "x=z;t=160",
        "x=\"\";t=11",
    }, resultSplit);

    Evaluate("x, sum(a) as t FROM [//t] where a > 10 group by s as x", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, ComplexStringsLower)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
        {"s", EValueType::String}
    });

    auto source = TSource{
        "a=XyZ;s=one",
        "a=aB1C;s=two",
        "a=cs1dv;s=three",
        "a=HDs;s=four",
        "a=kIu;s=five",
        "a=trg1t;s=six",
    };

    auto resultSplit = MakeSplit({
        {"s", EValueType::String}
    });

    auto result = YsonToRows({
        "s=one",
        "s=two",
        "s=four",
        "s=five",
    }, resultSplit);

    Evaluate("s FROM [//t] where lower(a) in (\"xyz\",\"ab1c\",\"hds\",\"kiu\")", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, If)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::String},
        {"t", EValueType::Double}
    });

    auto result = YsonToRows({
        "x=b;t=251.",
        "x=a;t=201.",
    }, resultSplit);

    Evaluate("if(q = 4, \"a\", \"b\") as x, double(sum(b)) + 1.0 as t FROM [//t] group by if(a % 2 = 0, 4, 5) as q",
        split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, InputRowLimit)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    auto result = YsonToRows({
        "a=2;b=20",
        "a=3;b=30",
    }, split);

    Evaluate("a, b FROM [//t] where uint64(a) > 1 and uint64(a) < 9", split, source, ResultMatcher(result), {.InputRowLimit = 3});

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, OutputRowLimit)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    auto result = YsonToRows({
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
    }, split);

    Evaluate("a, b FROM [//t] where a > 1 and a < 9", split, source, ResultMatcher(result), {.OutputRowLimit = 3});

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, OutputRowLimit2)
{
    auto split = MakeSplit({});

    TSource source;
    for (size_t i = 0; i < 10000; ++i) {
        source.push_back(std::string());
    }

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    std::vector<TOwningRow> result;
    result.push_back(YsonToRow(std::string() + "x=" + std::to_string(10000), resultSplit, false));

    Evaluate("sum(1) as x FROM [//t] group by 0 as q", split, source, ResultMatcher(result), {.OutputRowLimit = 100});

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, OutputRowLimit3)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    TSource source;
    for (size_t i = 0; i < 20; ++i) {
        source.push_back(Format("a=%v", i));
    }

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    std::vector<TOwningRow> result;
    for (size_t i = 0; i < 10; ++i) {
        result.push_back(YsonToRow(Format("a=%v", i), resultSplit, false));
    }

    Evaluate("a FROM [//t] group by a", split, source, ResultMatcher(result), {.OutputRowLimit = 10});

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, TypeInference)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::String},
        {"t", EValueType::Double}
    });

    auto result = YsonToRows({
        "x=b;t=251.",
        "x=a;t=201.",
    }, resultSplit);

    Evaluate("if(int64(q) = 4, \"a\", \"b\") as x, double(sum(uint64(b) * 1)) + 1 as t FROM [//t] group by if"
             "(a % 2 = 0, double(4), 5) as q", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, ArrayJoinSimple)
{
    TSource source{
        "a=1;nestedA=[1;2;3;4];nestedB=[-1;-2;-3]",
        "a=3;nestedA=[5;6;7];nestedB=[-5;-6;-7;-8]",
        "a=5;nestedA=[];nestedB=[]",
        "a=6;nestedA=[9];nestedB=#",
    };

    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"nestedA", OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))},
        {"nestedB", OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))},
    });

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"flattenedA", EValueType::Int64},
        {"flattenedB", EValueType::Int64},
    });

    auto result = YsonToRows({
        "a=1; flattenedA=1; flattenedB=-1",
        "a=1; flattenedA=2; flattenedB=-2",
        "a=1; flattenedA=3; flattenedB=-3",
        "a=1; flattenedA=4;              ",
        "a=3; flattenedA=5; flattenedB=-5",
        "a=3; flattenedA=6; flattenedB=-6",
        "a=3; flattenedA=7; flattenedB=-7",
        "a=3;               flattenedB=-8",
        "a=6; flattenedA=9;              ",
    }, resultSplit);

    Evaluate(
        "a, flattenedA, flattenedB FROM [//t] ARRAY JOIN nestedA AS flattenedA, nestedB AS flattenedB",
        split,
        source,
        ResultMatcher(result));

    auto resultWithLeft = YsonToRows({
        "a=1; flattenedA=1; flattenedB=-1",
        "a=1; flattenedA=2; flattenedB=-2",
        "a=1; flattenedA=3; flattenedB=-3",
        "a=1; flattenedA=4;              ",
        "a=3; flattenedA=5; flattenedB=-5",
        "a=3; flattenedA=6; flattenedB=-6",
        "a=3; flattenedA=7; flattenedB=-7",
        "a=3;               flattenedB=-8",
        "a=5;                            ",
        "a=6; flattenedA=9;              ",
    }, resultSplit);

    Evaluate(
        "a, flattenedA, flattenedB FROM [//t] LEFT ARRAY JOIN nestedA AS flattenedA, nestedB AS flattenedB",
        split,
        source,
        ResultMatcher(resultWithLeft));

    resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"flattenedA", EValueType::Int64},
    });

    auto resultPartialColumnUse = YsonToRows({
        "a=1; flattenedA=1;",
        "a=1; flattenedA=2;",
        "a=1; flattenedA=3;",
        "a=1; flattenedA=4;",
        "a=3; flattenedA=5;",
        "a=3; flattenedA=6;",
        "a=3; flattenedA=7;",
        "a=3;              ",
        "a=5;              ",
        "a=6; flattenedA=9;",
    }, resultSplit);

    Evaluate(
        "a, flattenedA FROM [//t] LEFT ARRAY JOIN nestedA AS flattenedA, nestedB AS flattenedB",
        split,
        source,
        ResultMatcher(resultPartialColumnUse));

    if (NYT::NQueryClient::DefaultExpressionBuilderVersion == 1) {
        return;
    }

    resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"flattenedA", EValueType::String},
    });

    auto resultWithSplit = YsonToRows({
        "a=1; flattenedA=\"\";",
        "a=1; flattenedA=\"b\";",
        "a=1; flattenedA=\"c\";",
        "a=1; flattenedA=\"b\";",
        "a=1; flattenedA=\"\";",
    }, resultSplit);

    // TODO(dtorilov): compile split for webassembly.

    EvaluateWithQueryStatistics(
        "a, flattenedA FROM [//t] LEFT ARRAY JOIN split(\"abacaba\", \"a\") AS flattenedA WHERE a = 1",
        {{"//t", split}},
        {source},
        ResultMatcher(resultWithSplit),
        {.ExecutionBackend = EExecutionBackend::Native});

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, ArrayJoinWithTableJoin)
{
    std::vector<TSource> sources{
        {
            "key=1;nestedA=[2;3];",
            "key=6;nestedA=[4;5];",
            "key=9;nestedA=[];   ",
        },
        {
            "key=1;nestedB=[-2;-3]",
            "key=6;nestedB=[-4;-5]",
            "key=9;nestedB=[]     ",
        },
    };

    TSplitMap splits;
    splits["//a"] = MakeSplit({
        {"key", EValueType::Int64},
        {"nestedA", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))},
    });
    splits["//b"] = MakeSplit({
        {"key", EValueType::Int64},
        {"nestedB", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))},
    });

    auto resultSplit = MakeSplit({
        {"key", EValueType::Int64},
        {"flattenedA", EValueType::Int64},
        {"flattenedB", EValueType::Int64},
    });

    auto result = YsonToRows({
        "key=1; flattenedA=2; flattenedB=-2",
        "key=1; flattenedA=2; flattenedB=-3",
        "key=1; flattenedA=3; flattenedB=-2",
        "key=1; flattenedA=3; flattenedB=-3",
        "key=6; flattenedA=4; flattenedB=-4",
        "key=6; flattenedA=4; flattenedB=-5",
        "key=6; flattenedA=5; flattenedB=-4",
        "key=6; flattenedA=5; flattenedB=-5",
    }, resultSplit);

    Evaluate(R"(
        key, flattenedA, flattenedB
        FROM [//a]
        ARRAY JOIN nestedA AS flattenedA
        JOIN [//b] USING key
        ARRAY JOIN nestedB AS flattenedB
    )", splits, sources, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, ArrayJoinWithPredicate)
{
    TSource source{
        "key=1;nestedA=[1;2;3;4];nestedB=[-1;-2;-3]",
        "key=3;nestedA=[5;6;7];nestedB=[-5;-6;-7;-8]",
        "key=5;nestedA=[9];nestedB=[-9]",
    };

    auto split = MakeSplit({
        {"key", EValueType::Int64},
        {"nestedA", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))},
        {"nestedB", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))},
    });

    auto resultSplit = MakeSplit({
        {"key", EValueType::Int64},
        {"flattenedA", EValueType::Int64},
        {"flattenedB", EValueType::Int64},
    });

    auto result = YsonToRows({
        "key=1; flattenedA=1; flattenedB=-1",
        "key=1; flattenedA=2; flattenedB=-2",
        "key=1; flattenedA=3; flattenedB=-3",
        "key=1; flattenedA=4;              ",
        "key=3; flattenedA=5; flattenedB=-5",
        "key=5;                            ",
    }, resultSplit);

    Evaluate(R"(
        key, flattenedA, flattenedB
        FROM [//t]
        LEFT ARRAY JOIN nestedA AS flattenedA, nestedB AS flattenedB AND flattenedA IN (1, 2, 3, 4, 5)
    )", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, ArrayJoinComposite)
{
    TSource source{
        "a=1;nestedA=[{a=1};{a=2};{a=3};{a=4}];nestedB=[[-1];[-2];[-3]]",
        "a=3;nestedA=[{a=5};{a=6};{a=7};];nestedB=[[-5];[-6];[-7];[-8]]",
        "a=5;nestedA=[];nestedB=[]",
    };

    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"nestedA", ListLogicalType(StructLogicalType(
            {
                {"a", "a", SimpleLogicalType(ESimpleLogicalValueType::Int64)},
            },
            /*removedFieldStableNames*/ {}))},
        {"nestedB", ListLogicalType(TupleLogicalType({SimpleLogicalType(ESimpleLogicalValueType::Int64)}))},
    });

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"flattenedA", StructLogicalType(
            {
                {"a", "a", SimpleLogicalType(ESimpleLogicalValueType::Int64)},
            },
            /*removedFieldStableNames*/ {})},
        {"flattenedB", TupleLogicalType({SimpleLogicalType(ESimpleLogicalValueType::Int64)})},
    });

    auto result = YsonToRows({
        "a=1; flattenedA={a=1}; flattenedB=[-1]",
        "a=1; flattenedA={a=2}; flattenedB=[-2]",
        "a=1; flattenedA={a=3}; flattenedB=[-3]",
        "a=1; flattenedA={a=4};              ",
        "a=3; flattenedA={a=5}; flattenedB=[-5]",
        "a=3; flattenedA={a=6}; flattenedB=[-6]",
        "a=3; flattenedA={a=7}; flattenedB=[-7]",
        "a=3;                   flattenedB=[-8]",
    }, resultSplit);

    Evaluate(
        "a, flattenedA, flattenedB FROM [//t] ARRAY JOIN nestedA AS flattenedA, nestedB AS flattenedB",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinEmpty)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1;b=10",
        "a=3;b=30",
        "a=5;b=50",
        "a=7;b=70",
        "a=9;b=90",
    });

    auto rightSplit = MakeSplit({
        {"b", EValueType::Int64},
        {"c", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "c=2;b=20",
        "c=4;b=40",
        "c=6;b=60",
        "c=8;b=80",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"y", EValueType::Int64},
        {"z", EValueType::Int64}
    });

    auto result = YsonToRows({ }, resultSplit);

    Evaluate(
        "sum(a) as x, sum(b) as y, z FROM [//left] join [//right] using b group by c % 2 as z",
        splits,
        sources,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinSimple2)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1",
        "a=2",
    });

    auto rightSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "a=2",
        "a=1",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=1",
        "x=2",
    }, resultSplit);

    Evaluate("a as x FROM [//left] join [//right] using a", splits, sources, OrderedResultMatcher(result, {"x"}));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinSimple3)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1",
        "a=1",
    });

    auto rightSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "a=2",
        "a=1",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=1",
        "x=1",
    }, resultSplit);

    Evaluate("a as x FROM [//left] join [//right] using a", splits, sources, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinSimple4)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1",
        "a=2",
    });

    auto rightSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "a=1",
        "a=1",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=1",
        "x=1",
    }, resultSplit);

    Evaluate("a as x FROM [//left] join [//right] using a", splits, sources, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinSimple5)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1",
        "a=1",
        "a=1",
    });

    auto rightSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "a=1",
        "a=1",
        "a=1",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=1",
        "x=1",
        "x=1",
        "x=1",
        "x=1",
        "x=1",
        "x=1",
        "x=1",
        "x=1",
    }, resultSplit);

    Evaluate("a as x FROM [//left] join [//right] using a", splits, sources, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinWithComplexEvaluatedColumn)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    splits["//A"] = MakeSplit({
        TColumnSchema("ak1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("ak2", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("av0", EValueType::Int64),
    });
    sources.push_back({
        "ak1=1; ak2=1; av0=-1",
        "ak1=1; ak2=2; av0=-2",
        "ak1=2; ak2=1; av0=-3",
        "ak1=2; ak2=2; av0=-4",
    });

    splits["//B"] = MakeSplit({
        TColumnSchema("bk0", EValueType::Int64, ESortOrder::Ascending)
            .SetExpression("bk1 + bk3"),
        TColumnSchema("bk1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("bk2", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("bk3", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("bv0", EValueType::Int64),
    });
    sources.push_back({
        "bk0=2; bk1=1; bk2=1; bk3=1; bv0=-1",
        "bk0=2; bk1=1; bk2=2; bk3=1; bv0=-3",
        "bk0=3; bk1=1; bk2=1; bk3=2; bv0=-2",
        "bk0=3; bk1=1; bk2=2; bk3=2; bv0=-4",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=-2",
        "x=-4",
        "x=-4",
        "x=-6",
    }, resultSplit);

    Evaluate("(av0 + bv0) as x FROM [//A] join [//B] on (ak1, ak2) = (bk1, bk3)", splits, sources, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, JoinRowLimit)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1",
        "a=2",
        "a=3",
        "a=4",
        "a=5",
    });

    auto rightSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "a=2",
        "a=3",
        "a=4",
        "a=5",
        "a=6",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=2",
        "x=3",
        "x=4",
    }, resultSplit);

    Evaluate("a as x FROM [//left] join [//right] using a", splits, sources, ResultMatcher(result), {.OutputRowLimit = 4});

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinRowLimit2)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1",
        "a=1",
    });

    auto rightSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "a=1",
        "a=1",
        "a=1",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=1",
        "x=1",
        "x=1",
        "x=1",
        "x=1",
    }, resultSplit);

    Evaluate("a as x FROM [//left] join [//right] using a", splits, sources, ResultMatcher(result), {.OutputRowLimit = 5});

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinWithLimit)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1",
        "a=2",
        "a=3",
        "a=4",
        "a=5",
        "a=6",
        "a=7",
    });

    auto rightSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "a=7",
        "a=5",
        "a=3",
        "a=1",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=1",
        "x=3",
    }, resultSplit);

    Evaluate("a as x FROM [//left] join [//right] using a", splits, sources, OrderedResultMatcher(result, {"x"}), {.OutputRowLimit = 4});

    result = YsonToRows({
        "x=1",
        "x=3",
        "x=5",
        "x=7",
    }, resultSplit);

    Evaluate(
        "a as x FROM [//left] join [//right] using a limit 4",
        splits,
        sources,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinWithLimit2)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64, ESortOrder::Ascending},
        {"ut", EValueType::Int64, ESortOrder::Ascending},
        {"b", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1;ut=1;b=30",
        "a=1;ut=2;b=20",
        "a=2;ut=3;b=10",
        "a=2;ut=4;b=30",
        "a=3;ut=5;b=20",
        "a=4;ut=6;b=10",
    });

    auto rightSplit = MakeSplit({
        {"b", EValueType::Int64, ESortOrder::Ascending},
        {"c", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "b=10;c=100",
        "b=20;c=200",
        "b=30;c=300",
    });

    auto resultSplit = MakeSplit({
        {"a.ut", EValueType::Int64},
        {"b.c", EValueType::Int64},
        {"a.b", EValueType::Int64},
        {"b.b", EValueType::Int64}
    });

    auto result = YsonToRows({
        "\"a.ut\"=1;\"b.c\"=300;\"a.b\"=30;\"b.b\"=30",
        "\"a.ut\"=2;\"b.c\"=200;\"a.b\"=20;\"b.b\"=20",
        "\"a.ut\"=3;\"b.c\"=100;\"a.b\"=10;\"b.b\"=10",
        "\"a.ut\"=4;\"b.c\"=300;\"a.b\"=30;\"b.b\"=30",
        "\"a.ut\"=5;\"b.c\"=200;\"a.b\"=20;\"b.b\"=20",
        "\"a.ut\"=6;\"b.c\"=100;\"a.b\"=10;\"b.b\"=10",
    }, resultSplit);

    for (size_t limit = 1; limit <= 6; ++limit) {
        std::vector<TOwningRow> currentResult(result.begin(), result.begin() + limit);
        Evaluate(
            Format("a.ut, b.c, a.b, b.b FROM [//left] a join [//right] b on a.b = b.b limit %v", limit),
            splits,
            sources,
            ResultMatcher(currentResult));
    }

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinWithLimit3)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"publisherId", EValueType::String, ESortOrder::Ascending},
        {"itemId", EValueType::Int64}
    });

    splits["//publishers"] = leftSplit;
    sources.push_back({
        "publisherId=\"5903739ad7d0a6e07ad1fb93\";itemId=3796616032221332447",
        "publisherId=\"5908961de3cda81ba288b664\";itemId=847311080463071787",
        "publisherId=\"5909bd2dd7d0a68351e66077\";itemId=-3463642079005455542",
        "publisherId=\"5912f1e27ddde8c264b56f0c\";itemId=2859920047593648390",
        "publisherId=\"5912f1f88e557d5b22ff7077\";itemId=-5478070133262294529",
        "publisherId=\"591446067ddde805266009b5\";itemId=-5089939500492155348",
        "publisherId=\"591464507ddde805266009b8\";itemId=3846436484159153735",
        "publisherId=\"591468bce3cda8db9996fa89\";itemId=2341245309580180142",
        "publisherId=\"5914c6678e557dcf3bf713cf\";itemId=-6844788529441593571",
        "publisherId=\"5915869a7ddde805266009bb\";itemId=-6883609521883689",
        "publisherId=\"5918c7f8e3cda83873187c37\";itemId=-896633843529240754",
        "publisherId=\"591939f67ddde8632415d4ce\";itemId=-2679935711711852631",
        "publisherId=\"59195b327ddde8632415d4d1\";itemId=8410938732504570842",
    });

    auto rightSplit = MakeSplit({
        {"publisherId", EValueType::String, ESortOrder::Ascending},
        {"timestamp", EValueType::Uint64}
    });

    splits["//draft"] = rightSplit;
    sources.push_back({
        "publisherId=\"591446067ddde805266009b5\";timestamp=1504706169u",
        "publisherId=\"591468bce3cda8db9996fa89\";timestamp=1504706172u",
        "publisherId=\"5914c6678e557dcf3bf713cf\";timestamp=1504706178u",
        "publisherId=\"5918c7f8e3cda83873187c37\";timestamp=1504706175u",
    });

    auto resultSplit = MakeSplit({
        {"publisherId", EValueType::String}
    });

    auto result = YsonToRows({
        "publisherId=\"5903739ad7d0a6e07ad1fb93\"",
        "publisherId=\"5908961de3cda81ba288b664\"",
        "publisherId=\"5909bd2dd7d0a68351e66077\"",
        "publisherId=\"5912f1e27ddde8c264b56f0c\"",
        "publisherId=\"5912f1f88e557d5b22ff7077\"",
        "publisherId=\"591446067ddde805266009b5\"",
        "publisherId=\"591464507ddde805266009b8\"",
        "publisherId=\"591468bce3cda8db9996fa89\"",
        "publisherId=\"5914c6678e557dcf3bf713cf\"",
        "publisherId=\"5915869a7ddde805266009bb\"",
        "publisherId=\"5918c7f8e3cda83873187c37\"",
        "publisherId=\"591939f67ddde8632415d4ce\"",
        "publisherId=\"59195b327ddde8632415d4d1\"",
    }, resultSplit);

    for (size_t limit = 1; limit <= 13; ++limit) {
        std::vector<TOwningRow> currentResult(result.begin(), result.begin() + limit);
        Evaluate(
            Format("[publisherId] FROM [//publishers] LEFT JOIN [//draft] USING [publisherId] LIMIT %v", limit),
            splits,
            sources,
            ResultMatcher(currentResult));
    }

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinNonPrefixColumns)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        TColumnSchema("x", EValueType::String, ESortOrder::Ascending),
        TColumnSchema("y", EValueType::String)
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "x=a",
        "x=b",
        "x=c",
    });

    auto rightSplit = MakeSplit({
        TColumnSchema("a", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("x", EValueType::String)
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "a=1;x=a",
        "a=2;x=b",
        "a=3;x=c",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::String},
        {"a", EValueType::Int64},
        {"y", EValueType::String}
    });

    auto result = YsonToRows({
        "a=1;x=a",
        "a=2;x=b",
        "a=3;x=c",
    }, resultSplit);

    Evaluate("x, a, y FROM [//left] join [//right] using x", splits, sources, OrderedResultMatcher(result, {"a"}));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinManySimple)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    splits["//a"] = MakeSplit({
        {"a", EValueType::Int64},
        {"c", EValueType::String}
    });
    sources.push_back({
        "a=2;c=b",
        "a=3;c=c",
        "a=4;c=a",
    });

    splits["//b"] = MakeSplit({
        {"b", EValueType::Int64},
        {"c", EValueType::String},
        {"d", EValueType::String}
    });
    sources.push_back({
        "b=100;c=a;d=X",
        "b=200;c=b;d=Y",
        "b=300;c=c;d=X",
        "b=400;c=a;d=Y",
        "b=500;c=b;d=X",
        "b=600;c=c;d=Y",
    });

    splits["//c"] = MakeSplit({
        {"d", EValueType::String},
        {"e", EValueType::Int64},
    });
    sources.push_back({
        "d=X;e=1234",
        "d=Y;e=5678",
    });

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"c", EValueType::String},
        {"b", EValueType::Int64},
        {"d", EValueType::String},
        {"e", EValueType::Int64}
    });

    auto result = YsonToRows({
        "a=2;c=b;b=200;d=Y;e=5678",
        "a=2;c=b;b=500;d=X;e=1234",
        "a=3;c=c;b=300;d=X;e=1234",
        "a=3;c=c;b=600;d=Y;e=5678",
        "a=4;c=a;b=100;d=X;e=1234",
        "a=4;c=a;b=400;d=Y;e=5678",
    }, resultSplit);

    Evaluate(
        "a, c, b, d, e from [//a] join [//b] using c join [//c] using d",
        splits,
        sources,
        OrderedResultMatcher(result, std::vector<std::string>{"a", "b"}));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, Multijoin)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    splits["//x"] = MakeSplit({
        {"a", EValueType::Int64}
    });
    sources.push_back({
        "a=0",
    });

    splits["//y"] = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });
    sources.push_back({
        "a=0;b=1",
        "a=0;b=2",
    });

    splits["//z"] = MakeSplit({
        {"a", EValueType::Int64},
        {"c", EValueType::Int64},
    });
    sources.push_back({
        "a=0;c=1",
        "a=0;c=2",
        "a=0;c=3",
    });

    splits["//q"] = MakeSplit({
        {"a", EValueType::Int64},
        {"d", EValueType::Int64},
    });
    sources.push_back({ });

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
        {"c", EValueType::Int64}
    });

    auto result = YsonToRows({
        "a=0;b=1;c=1",
        "a=0;b=2;c=1",
        "a=0;b=1;c=2",
        "a=0;b=2;c=2",
        "a=0;b=1;c=3",
        "a=0;b=2;c=3",
    }, resultSplit);

    Evaluate(
        "a, b, c from [//x] join [//y] using a join [//z] using a left join [//q] using a",
        splits,
        sources,
        OrderedResultMatcher(result, std::vector<std::string>{"c", "b"}));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, SortMergeJoin)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64, ESortOrder::Ascending},
        {"b", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1;b=10",
        "a=3;b=30",
        "a=5;b=50",
        "a=7;b=70",
        "a=9;b=90",
    });

    auto rightSplit = MakeSplit({
        {"c", EValueType::Int64, ESortOrder::Ascending},
        {"d", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "c=1;d=10",
        "c=2;d=20",
        "c=4;d=40",
        "c=5;d=50",
        "c=7;d=70",
        "c=8;d=80",
    });

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
        {"d", EValueType::Int64}
    });

    auto result = YsonToRows({
        "a=1;b=10;d=10",
        "a=5;b=50;d=50",
        "a=7;b=70;d=70",
    }, resultSplit);

    auto query = Evaluate("a, b, d FROM [//left] join [//right] on a = c", splits, sources, ResultMatcher(result));

    EXPECT_EQ(query->JoinClauses.size(), 1u);
    const auto& joinClauses = query->JoinClauses;

    EXPECT_EQ(joinClauses[0]->ForeignKeyPrefix, 1u);
    EXPECT_EQ(joinClauses[0]->CommonKeyPrefix, 1u);

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, PartialSortMergeJoin)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64, ESortOrder::Ascending},
        {"b", EValueType::Int64},
        {"c", EValueType::Int64},
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1;b=2;c=1 ",
        "a=1;b=3;c=2 ",
        "a=1;b=1;c=3 ",
        "a=1;b=4;c=4 ",
        "a=2;b=4;c=5 ",
        "a=2;b=3;c=6 ",
        "a=2;b=1;c=7 ",
        "a=2;b=2;c=8 ",
        "a=3;b=1;c=9 ",
        "a=3;b=4;c=10",
        "a=3;b=3;c=11",
        "a=3;b=2;c=12",
        "a=4;b=8;c=13",
        "a=4;b=7;c=14",
    });

    auto rightSplit = MakeSplit({
        {"d", EValueType::Int64, ESortOrder::Ascending},
        {"e", EValueType::Int64, ESortOrder::Ascending},
        {"f", EValueType::Int64},
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "d=1;e=1;f=3 ",
        "d=1;e=2;f=1 ",
        "d=1;e=3;f=2 ",
        "d=1;e=4;f=4 ",
        "d=2;e=1;f=7 ",
        "d=2;e=2;f=8 ",
        "d=2;e=3;f=6 ",
        "d=2;e=4;f=5 ",
        "d=3;e=1;f=9 ",
        "d=3;e=2;f=12",
        "d=3;e=3;f=11",
        "d=3;e=4;f=10",
        "d=4;e=7;f=14",
        "d=4;e=8;f=13",
    });

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
        {"c", EValueType::Int64},
        {"d", EValueType::Int64},
        {"e", EValueType::Int64},
        {"f", EValueType::Int64}
    });

    auto result = YsonToRows({
        "a=1;b=2;c=1 ;d=1;e=2;f=1 ",
        "a=1;b=3;c=2 ;d=1;e=3;f=2 ",
        "a=1;b=1;c=3 ;d=1;e=1;f=3 ",
        "a=1;b=4;c=4 ;d=1;e=4;f=4 ",
        "a=2;b=4;c=5 ;d=2;e=4;f=5 ",
        "a=2;b=3;c=6 ;d=2;e=3;f=6 ",
        "a=2;b=1;c=7 ;d=2;e=1;f=7 ",
        "a=2;b=2;c=8 ;d=2;e=2;f=8 ",
        "a=3;b=1;c=9 ;d=3;e=1;f=9 ",
        "a=3;b=4;c=10;d=3;e=4;f=10",
        "a=3;b=3;c=11;d=3;e=3;f=11",
        "a=3;b=2;c=12;d=3;e=2;f=12",
        "a=4;b=8;c=13;d=4;e=8;f=13",
        "a=4;b=7;c=14;d=4;e=7;f=14",
    }, resultSplit);

    {
        auto query = Evaluate("a, b, c, d, e, f FROM [//left] join [//right] on (a, b) = (d, e)",
            splits,
            sources,
            OrderedResultMatcher(result, {"c"}));

        EXPECT_EQ(query->JoinClauses.size(), 1u);
        const auto& joinClauses = query->JoinClauses;

        EXPECT_EQ(joinClauses[0]->ForeignKeyPrefix, 2u);
        EXPECT_EQ(joinClauses[0]->CommonKeyPrefix, 1u);
    }

    {
        auto rightSplit = MakeSplit({
            {"d", EValueType::Int64, ESortOrder::Ascending},
            {"e", EValueType::Int64},
            {"f", EValueType::Int64},
        });
        splits["//right"] = rightSplit;
        sources[1] = {
            "d=1;e=4;f=4 ",
            "d=1;e=1;f=3 ",
            "d=1;e=3;f=2 ",
            "d=1;e=2;f=1 ",
            "d=2;e=2;f=8 ",
            "d=2;e=4;f=5 ",
            "d=2;e=1;f=7 ",
            "d=2;e=3;f=6 ",
            "d=3;e=2;f=12",
            "d=3;e=3;f=11",
            "d=3;e=4;f=10",
            "d=3;e=1;f=9 ",
            "d=4;e=7;f=14",
            "d=4;e=8;f=13",
        };

        auto query = Evaluate("a, b, c, d, e, f FROM [//left] join [//right] on (a, b) = (d, e)",
            splits,
            sources,
            OrderedResultMatcher(result, {"c"}));

        EXPECT_EQ(query->JoinClauses.size(), 1u);
        const auto& joinClauses = query->JoinClauses;

        EXPECT_EQ(joinClauses[0]->ForeignKeyPrefix, 1u);
        EXPECT_EQ(joinClauses[0]->CommonKeyPrefix, 1u);
    }

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, Join)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    });

    auto rightSplit = MakeSplit({
        {"b", EValueType::Int64},
        {"c", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "c=1;b=10",
        "c=2;b=20",
        "c=3;b=30",
        "c=4;b=40",
        "c=5;b=50",
        "c=6;b=60",
        "c=7;b=70",
        "c=8;b=80",
        "c=9;b=90",
    });

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"z", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=25;z=1",
        "x=20;z=0",
    }, resultSplit);

    Evaluate("sum(a) as x, z FROM [//left] join [//right] using b group by c % 2 as z", splits, sources, ResultMatcher(result));
    Evaluate("sum(a) as x, z FROM [//left] join [//right] on b = b group by c % 2 as z", splits, sources, ResultMatcher(result));
    Evaluate("sum(l.a) as x, z FROM [//left] as l join [//right] as r on l.b = r.b group by r.c % 2 as z", splits, sources, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, LeftJoin)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    });

    auto rightSplit = MakeSplit({
        {"b", EValueType::Int64},
        {"c", EValueType::Int64}
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "c=1;b=10",
        "c=3;b=30",
        "c=5;b=50",
        "c=8;b=80",
        "c=9;b=90",
    });

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
        {"c", EValueType::Int64}
    });

    auto result = YsonToRows({
        "a=1;b=10;c=1",
        "a=2;b=20",
        "a=3;b=30;c=3",
        "a=4;b=40",
        "a=5;b=50;c=5",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80;c=8",
        "a=9;b=90;c=9",
    }, resultSplit);

    Evaluate(
        "a, b, c FROM [//left] left join [//right] using b",
        splits,
        sources,
        OrderedResultMatcher(result, {"a"}));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, LeftJoinWithCondition)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64}
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1",
        "a=2",
        "a=3",
        "a=4",
    });

    auto rightSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
        {"c", EValueType::Int64},
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        "a=1;b=1;c=1",
        "a=1;b=2;c=1",
        "a=1;b=3;c=1",
        "a=2;b=1;c=1",
        "a=2;b=3;c=1",
        "a=3;b=1;c=1",
    });

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"s", EValueType::Int64}
    });

    auto result = YsonToRows({
        "a=1;s=1",
        "a=4",
    }, resultSplit);

    Evaluate(
        "a, sum(c) as s FROM [//left] left join [//right] using a where b = 2 or b = # group by a",
        splits,
        sources,
        OrderedResultMatcher(result, {"a"}));

    auto result2 = YsonToRows({
        "a=1;s=1",
        "a=2",
        "a=3",
        "a=4",
    }, resultSplit);

    Evaluate(
        "a, sum(c) as s FROM [//left] left join [//right] using a and b = 2 group by a",
        splits,
        sources,
        OrderedResultMatcher(result2, {"a"}));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinListContainsWithEntityGuard)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    auto leftSplit = MakeSplit({
        {"a", EValueType::Int64},
    });

    splits["//left"] = leftSplit;
    sources.push_back({
        "a=1",
        "a=2",
    });

    // Store YSON as strings, convert to Any in query via yson_string_to_any
    // to produce real YSON entity values (test framework converts # to NULL sentinel).
    auto rightSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"l", EValueType::String},
    });

    splits["//right"] = rightSplit;
    sources.push_back({
        R"(a=1;l="[foo;available-for-support]")",
        R"(a=2;l="#")",
    });

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
    });

    auto result = YsonToRows({
        "a=1",
    }, resultSplit);

    Evaluate(
        "a FROM [//left] join [//right] using a "
        "where yson_string_to_any(l) != make_entity() "
        "AND list_contains(yson_string_to_any(l), \"available-for-support\")",
        splits,
        sources,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, ComplexAlias)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"s", EValueType::String}
    });

    auto source = TSource{
        "a=10;s=x",
        "a=20;s=y",
        "a=30;s=x",
        "a=40;s=x",
        "a=42",
        "a=50;s=x",
        "a=60;s=y",
        "a=70;s=z",
        "a=72",
        "a=80;s=y",
        "a=85",
        "a=90;s=z",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::String},
        {"t", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=y;t=160",
        "x=x;t=120",
        "t=199",
        "x=z;t=160",
    }, resultSplit);

    Evaluate("x, sum(p.a) as t FROM [//t] as p where p.a > 10 group by p.s as x", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, JoinMany)
{
    TSplitMap splits;
    std::vector<TSource> sources;

    splits["//primary"] = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });
    sources.push_back({
        "a=1;b=10",
        "a=2;b=20",
        "a=3;b=30",
        "a=4;b=40",
        "a=5;b=50",
        "a=6;b=60",
        "a=7;b=70",
        "a=8;b=80",
        "a=9;b=90",
    });

    splits["//secondary"] = MakeSplit({
        {"b", EValueType::Int64},
        {"c", EValueType::Int64}
    });
    sources.push_back({
        "c=1;b=10",
        "c=2;b=20",
        "c=3;b=30",
        "c=4;b=40",
        "c=5;b=50",
        "c=6;b=60",
        "c=7;b=70",
        "c=8;b=80",
        "c=9;b=90",
    });

    splits["//tertiary"] = MakeSplit({
        {"c", EValueType::Int64},
        {"d", EValueType::Int64}
    });
    sources.push_back({
        "c=1;d=10",
        "c=2;d=20",
        "c=3;d=30",
        "c=4;d=40",
        "c=5;d=50",
        "c=6;d=60",
        "c=7;d=70",
        "c=8;d=80",
        "c=9;d=90",
    });


    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"y", EValueType::Int64},
        {"z", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=20;y=200;z=0",
        "x=25;y=250;z=1",
    }, resultSplit);

    Evaluate(
        "sum(a) as x, sum(d) as y, z FROM [//primary] join [//secondary] using b join [//tertiary] using c group by c % 2 as z",
        splits,
        sources,
        OrderedResultMatcher(result, {"x"}));

    SUCCEED();
}

// Tests common subexpressions in join equations.
TEST_F(TQueryEvaluateTest, TwoLeftJoinOneToMany)
{
    TSplitMap splits;

    splits["//phrases"] = MakeSplit({
        TColumnSchema("cid", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("pid", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64),
    });

    TSource phrases = {
        "cid=49353617;pid=4098243503",
    };

    splits["//tag_group"] = MakeSplit({
        TColumnSchema("__hash__", EValueType::Int64, ESortOrder::Ascending)
            .SetExpression("int64(farm_hash(pid) % 64)"),
        TColumnSchema("pid", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("tag_id", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64),
    });

    TSource tag_group = {
        "__hash__=13;pid=4098243503;tag_id=39139420",
        "__hash__=13;pid=4098243503;tag_id=39139421",
    };

    splits["//DirectPhraseStatV2"] = MakeSplit({
        TColumnSchema("YTHash", EValueType::Int64, ESortOrder::Ascending)
            .SetExpression("int64(farm_hash(ExportID))"),
        TColumnSchema("ExportID", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("GroupExportID", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("UpdateTime", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64),
    });

    TSource DirectPhraseStatV2 = {
        "YTHash=-9217565170028083870;ExportID=49353617;GroupExportID=4098243503;UpdateTime=1579813200",
        "YTHash=-9217565170028083870;ExportID=49353617;GroupExportID=4098243503;UpdateTime=1580072400",
        "YTHash=-9217565170028083870;ExportID=49353617;GroupExportID=4098243503;UpdateTime=1580158800",
    };

    auto resultSplit = MakeSplit({
        {"tag_id", EValueType::Int64},
        {"UpdateTime", EValueType::Int64}
    });

    {
        auto result = YsonToRows({
            "tag_id=39139420;UpdateTime=1579813200",
            "tag_id=39139421;UpdateTime=1579813200",
            "tag_id=39139420;UpdateTime=1580072400",
            "tag_id=39139421;UpdateTime=1580072400",
            "tag_id=39139420;UpdateTime=1580158800",
            "tag_id=39139421;UpdateTime=1580158800",
        }, resultSplit);

        Evaluate(R"(
            TG.tag_id as tag_id, S.UpdateTime as UpdateTime
            FROM [//phrases] AS P
            LEFT JOIN [//tag_group] AS TG ON P.pid = TG.pid
            LEFT JOIN [//DirectPhraseStatV2] AS S ON (P.cid, P.pid) = (S.ExportID, S.GroupExportID)
        )", splits, {phrases, tag_group, DirectPhraseStatV2}, ResultMatcher(result));
    }

    {
        auto result = YsonToRows({
            "tag_id=39139420;UpdateTime=1579813200",
            "tag_id=39139420;UpdateTime=1580072400",
            "tag_id=39139420;UpdateTime=1580158800",
            "tag_id=39139421;UpdateTime=1579813200",
            "tag_id=39139421;UpdateTime=1580072400",
            "tag_id=39139421;UpdateTime=1580158800",
        }, resultSplit);

        Evaluate(R"(
            TG.tag_id, S.UpdateTime
            FROM [//phrases] AS P
            LEFT JOIN [//DirectPhraseStatV2] AS S ON (P.cid, P.pid) = (S.ExportID, S.GroupExportID)
            LEFT JOIN [//tag_group] AS TG ON P.pid = TG.pid
        )", splits, {phrases, DirectPhraseStatV2, tag_group}, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, OrderBy)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    TSource source;

    for (int i = 0; i < 10000; ++i) {
        auto value = std::rand() % 100000 + 10000;
        source.push_back(std::string() + "a=" + std::to_string(value) + ";b=" + std::to_string(value * 10));
    }

    for (int i = 0; i < 10000; ++i) {
        auto value = 10000 - i;
        source.push_back(std::string() + "a=" + std::to_string(value) + ";b=" + std::to_string(value * 10));
    }

    std::vector<TOwningRow> result;
    for (const auto& row : source) {
        result.push_back(YsonToRow(row, split, false));
    }

    std::vector<TOwningRow> limitedResult;

    std::sort(result.begin(), result.end());
    limitedResult.assign(result.begin(), result.begin() + 100);
    Evaluate("* FROM [//t] order by a * a limit 100", split, source, ResultMatcher(limitedResult));

    limitedResult.assign(result.begin() + 100, result.begin() + 200);
    Evaluate("* FROM [//t] order by a * a offset 100 limit 100", split, source, ResultMatcher(limitedResult));

    std::reverse(result.begin(), result.end());
    limitedResult.assign(result.begin(), result.begin() + 100);
    Evaluate("* FROM [//t] order by a * 3 - 1 desc limit 100", split, source, ResultMatcher(limitedResult));


    source.clear();
    for (int i = 0; i < 10; ++i) {
        auto value = 10 - i;
        source.push_back(std::string() + "a=" + std::to_string(i % 3) + ";b=" + std::to_string(value));
    }

    result.clear();
    for (const auto& row : source) {
        result.push_back(YsonToRow(row, split, false));
    }

    EXPECT_THROW_THAT(
        Evaluate("* FROM [//t] order by 0.0 / double(a) limit 100", split, source, ResultMatcher(result)),
        HasSubstr("Comparison with NaN"));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, OrderByWithHugeLimit)
{
    auto split = MakeSplit({{"a", EValueType::Int64}});

    auto source = TSource{
        "a=3",
        "a=2",
        "a=1",
    };

    auto result = YsonToRows({
        "a=1",
        "a=2",
        "a=3",
    }, split);

    Evaluate("a FROM [//t] order by a limit 9223372036854775805", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, OrderByWithSmallLimit)
{
    auto split = MakeSplit({{"a", EValueType::Int64}});

    auto source = TSource{
        "a=3",
        "a=2",
        "a=1",
    };

    auto result = YsonToRows({}, split);

    Evaluate("a FROM [//t] order by a limit 0", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, GroupByTotalsOrderBy)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    std::vector<std::pair<i64, i64>> sourceValues;
    for (int i = 0; i < 10000; ++i) {
        auto value = std::rand() % 100000 + 10000;
        sourceValues.emplace_back(value, value * 10);
    }

    for (int i = 0; i < 10000; ++i) {
        auto value = 10000 - i;
        sourceValues.emplace_back(value, value * 10);
    }

    std::vector<std::pair<i64, i64>> groupedValues(200, std::pair(0, 0));
    i64 totalSum = 0;
    for (const auto& row : sourceValues) {
        i64 x = row.first % 200;
        groupedValues[x].first = x;
        groupedValues[x].second += row.second;
        totalSum += row.second;
    }

    std::sort(
        groupedValues.begin(),
        groupedValues.end(), [] (const std::pair<i64, i64>& lhs, const std::pair<i64, i64>& rhs) {
            return lhs.second < rhs.second;
        });

    groupedValues.resize(50);

    TSource source;
    for (const auto& row : sourceValues) {
        source.push_back(std::string() + "a=" + std::to_string(row.first) + ";b=" + std::to_string(row.second));
    }

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"y", EValueType::Int64}
    });

    std::vector<TOwningRow> result;
    result.push_back(YsonToRow("y=" + std::to_string(totalSum), resultSplit, true));

    for (const auto& row : groupedValues) {
        std::string resultRow = std::string() + "x=" + std::to_string(row.first) + ";y=" + std::to_string(row.second);
        result.push_back(YsonToRow(resultRow, resultSplit, false));
    }

    Evaluate("x, sum(b) as y FROM [//t] group by a % 200 as x with totals order by y limit 50",
        split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, Udf)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;b=10",
        "a=-2;b=20",
        "a=9;b=90",
        "a=-10",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=1",
        "x=2",
        "x=9",
        "x=10",
    }, resultSplit);

    Evaluate("abs_udf(a) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, ZeroArgumentUdf)
{
    auto split = MakeSplit({
        {"a", EValueType::Uint64},
    });

    auto source = TSource{
        "a=1u",
        "a=2u",
        "a=75u",
        "a=10u",
        "a=75u",
        "a=10u",
    };

    auto resultSplit = MakeSplit({
        {"a", EValueType::Uint64}
    });

    auto result = YsonToRows({
        "a=75u",
        "a=75u",
    }, resultSplit);

    Evaluate("a FROM [//t] where a = seventyfive()", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, UdfNullPropagation)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;",
        "a=-2;b=-20",
        "a=9;",
        "b=-10",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "",
        "x=20",
        "",
        "x=10",
    }, resultSplit);

    Evaluate("abs_udf(b) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, UdfNullPropagation2)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=1;",
        "a=2;b=10",
        "b=9",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "",
        "x=1024",
        "",
        "",
    }, resultSplit);

    Evaluate("exp_udf(a, b) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, UdfStringArgument)
{
    auto split = MakeSplit({
        {"a", EValueType::String}
    });

    auto source = TSource{
        "a=\"123\"",
        "a=\"50\"",
        "a=\"\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Uint64}
    });

    auto result = YsonToRows({
        "x=123u",
        "x=50u",
        "x=0u",
        "",
    }, resultSplit);

    Evaluate("strtol_udf(a) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, UdfStringResult)
{
    auto split = MakeSplit({
        {"a", EValueType::String}
    });

    auto source = TSource{
        "a=\"HELLO\"",
        "a=\"HeLlO\"",
        "a=\"\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::String}
    });

    auto result = YsonToRows({
        "x=\"hello\"",
        "x=\"hello\"",
        "x=\"\"",
        "",
    }, resultSplit);

    Evaluate("tolower_udf(a) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, UnversionedValueUdf)
{
    auto split = MakeSplit({
        {"a", EValueType::String}
    });

    auto source = TSource{
        "a=\"Hello\"",
        "a=\"\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Boolean}
    });

    auto result = YsonToRows({
        "x=%false",
        "x=%false",
        "x=%true",
    }, resultSplit);

    Evaluate("is_null_udf(a) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, UnversionedValueUdf2)
{
    auto split = MakeSplit({
        {"a", EValueType::String}
    });

    auto source = TSource{
        "a=\"Hello\"",
        "a=\"\"",
        "a=\"42\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Boolean}
    });

    auto result = YsonToRows({
        "x=%false",
        "x=%false",
        "x=%true",
        "x=%false",
    }, resultSplit);

    Evaluate("string_equals_42_udf(a) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, AnyToYsonString)
{
    auto split = MakeSplit({
        {"any", EValueType::Any},
    });

    auto source = TSource{
        "any={}",
        "any={a=42;}",
        "any={a={b=c}}",
        "any={a={b=3.14};d=[1;2];e=#}",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::String}
    });

    auto result = YsonToRows({
        R"(result="{}")",
        R"(result="{\"a\"=42;}")",
        R"(result="{\"a\"={\"b\"=\"c\";};}")",
        R"(result="{\"a\"={\"b\"=3.14;};\"d\"=[1;2;];\"e\"=#;}")",
    }, resultSplit);

    Evaluate("any_to_yson_string(any) as result FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, YPathTryGetInt64)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=4};d=[1;2]};ypath=\"/b/c\"",
        "yson={b={c=4};d=[1;2]};ypath=\"/d/1\"",
        "",
        "yson={b={c=4};d=[1;2]};ypath=\"/b/d\"",
        "yson={b={c=4};d=[1;2]}",
        "ypath=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::Int64}
    });

    auto result = YsonToRows({
        "result=4",
        "result=2",
        "",
        "",
        "",
        "",
    }, resultSplit);

    Evaluate("try_get_int64(yson, ypath) as result FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathTryGetFrontInt64FromList)
{
    auto split = MakeSplit({
        {"yson", OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))},
        {"unoptimized", OptionalLogicalType(ListLogicalType(OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))))},
        {"unoptimized_2", OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)))},
    });

    auto source = TSource{
        "yson=[1; 2; 3]",
        "yson=[4];unoptimized_2=[\"abacaba\"]",
        "yson=[];unoptimized=[1;#]",
        "unoptimized=[#]",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::Int64}
    });

    auto result = YsonToRows({
        "result=1; u1=#; u2=#",
        "result=4; u1=#; u2=#",
        "result=#; u1=1; u2=#",
        "result=#; u1=#; u2=#",
    }, resultSplit);

    Evaluate(
        "try_get_int64(yson, \"/0\") as result, try_get_int64(unoptimized, \"/0\") as u1, try_get_int64(unoptimized_2, \"/0\") as u2 FROM [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetInt64)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=4};d=[1;2]};ypath=\"/b/c\"",
        "yson={b={c=4};d=[1;2]};ypath=\"/d/1\"",
        "",
        "yson={b={c=4};d=[1;2]}",
        "ypath=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::Int64}
    });

    auto result = YsonToRows({
        "result=4",
        "result=2",
        "",
        "",
        "",
    }, resultSplit);

    Evaluate("get_int64(yson, ypath) as result FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetInt64Fail)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=4};d=[1;2]};ypath=\"/b/d\"",
        "yson={b={c=4};d=[1;2]};ypath=\"/d/2\"",
        "yson={b={c=4};d=[1;2u]};ypath=\"/d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4}d=[1;2}};ypath=\"/d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"/d1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"//d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"/@d/1\"",
    };

    EvaluateExpectingError("try_get_int64(yson, ypath) as result FROM [//t]", split, source);
    EvaluateExpectingError("get_int64(yson, ypath) as result FROM [//t]", split, source);

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathTryGetUint64)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=4u};d=[1;2]};ypath=\"/b/c\"",
        "yson={b={c=4};d=[1;2u]};ypath=\"/d/1\"",
        "",
        "yson={b={c=4};d=[1;2]};ypath=\"/b/d\"",
        "yson={b={c=4};d=[1;2]}",
        "ypath=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::Uint64}
    });

    auto result = YsonToRows({
        "result=4u",
        "result=2u",
        "",
        "",
        "",
        "",
    }, resultSplit);

    Evaluate("try_get_uint64(yson, ypath) as result FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetUint64)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=4u};d=[1;2]};ypath=\"/b/c\"",
        "yson={b={c=4};d=[1;2u]};ypath=\"/d/1\"",
        "",
        "yson={b={c=4};d=[1;2]}",
        "ypath=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::Uint64}
    });

    auto result = YsonToRows({
        "result=4u",
        "result=2u",
        "",
        "",
        "",
    }, resultSplit);

    Evaluate("get_uint64(yson, ypath) as result FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetUint64Fail)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=4u};d=[1u;2u]};ypath=\"/b/d\"",
        "yson={b={c=4u};d=[1u;2u]};ypath=\"/d/2\"",
        "yson={b={c=4u};d=[1u;2]};ypath=\"/d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4u}d=[1u;2u}};ypath=\"/d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4u};d=[1u;2u}};ypath=\"/d1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4u};d=[1u;2u}};ypath=\"//d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4u};d=[1u;2u}};ypath=\"/@d/1\"",
    };

    EvaluateExpectingError("try_get_uint64(yson, ypath) as result FROM [//t]", split, source);
    EvaluateExpectingError("get_uint64(yson, ypath) as result FROM [//t]", split, source);

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathTryGetDouble)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=4.};d=[1;2]};ypath=\"/b/c\"",
        "yson={b={c=4};d=[1;2.]};ypath=\"/d/1\"",
        "",
        "yson={b={c=4};d=[1;2]};ypath=\"/b/d\"",
        "yson={b={c=4};d=[1;2]}",
        "ypath=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::Double}
    });

    auto result = YsonToRows({
        "result=4.",
        "result=2.",
        "",
        "",
        "",
        "",
    }, resultSplit);

    Evaluate("try_get_double(yson, ypath) as result FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetDouble)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=4.};d=[1;2]};ypath=\"/b/c\"",
        "yson={b={c=4};d=[1;2.]};ypath=\"/d/1\"",
        "",
        "yson={b={c=4};d=[1;2]}",
        "ypath=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::Double}
    });

    auto result = YsonToRows({
        "result=4.",
        "result=2.",
        "",
        "",
        "",
    }, resultSplit);

    Evaluate("get_double(yson, ypath) as result FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetDoubleFail)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=4};d=[1;2]};ypath=\"/b/d\"",
        "yson={b={c=4};d=[1;2]};ypath=\"/d/2\"",
        "yson={b={c=4};d=[1;2u]};ypath=\"/d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4}d=[1;2}};ypath=\"/d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"/d1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"//d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"/@d/1\"",
    };

    EvaluateExpectingError("try_get_double(yson, ypath) as result FROM [//t]", split, source);
    EvaluateExpectingError("get_double(yson, ypath) as result FROM [//t]", split, source);

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathTryGetBoolean)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=%true};d=[1;2]};ypath=\"/b/c\"",
        "yson={b={c=4};d=[1;%false]};ypath=\"/d/1\"",
        "",
        "yson={b={c=4};d=[1;2]};ypath=\"/b/d\"",
        "yson={b={c=4};d=[1;2]}",
        "ypath=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::Boolean}
    });

    auto result = YsonToRows({
        "result=%true",
        "result=%false",
        "",
        "",
        "",
        "",
    }, resultSplit);

    Evaluate("try_get_boolean(yson, ypath) as result FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetBoolean)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=%false};d=[1;2]};ypath=\"/b/c\"",
        "yson={b={c=4};d=[1;%true]};ypath=\"/d/1\"",
        "",
        "yson={b={c=4};d=[1;2]}",
        "ypath=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::Boolean}
    });

    auto result = YsonToRows({
        "result=%false",
        "result=%true",
        "",
        "",
        "",
    }, resultSplit);

    Evaluate("get_boolean(yson, ypath) as result FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetBooleanFail)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=4};d=[1;2]};ypath=\"/b/d\"",
        "yson={b={c=4};d=[1;2]};ypath=\"/d/2\"",
        "yson={b={c=4};d=[1;2u]};ypath=\"/d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4}d=[1;2}};ypath=\"/d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"/d1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"//d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"/@d/1\"",
    };

    EvaluateExpectingError("try_get_boolean(yson, ypath) as result FROM [//t]", split, source);
    EvaluateExpectingError("get_boolean(yson, ypath) as result FROM [//t]", split, source);

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathTryGetString)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=\"hello\"};d=[1;2]};ypath=\"/b/c\"",
        "yson={b={c=4};d=[1;\"world\"]};ypath=\"/d/1\"",
        "",
        "yson={b={c=4};d=[1;2]};ypath=\"/b/d\"",
        "yson={b={c=4};d=[1;2]}",
        "ypath=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::String}
    });

    auto result = YsonToRows({
        "result=\"hello\"",
        "result=\"world\"",
        "",
        "",
        "",
        "",
    }, resultSplit);

    Evaluate("try_get_string(yson, ypath) as result FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetString)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=\"here\"};d=[1;2]};ypath=\"/b/c\"",
        "yson={b={c=4};d=[1;\"there\"]};ypath=\"/d/1\"",
        "",
        "yson={b={c=4};d=[1;2]}",
        "ypath=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::String}
    });

    auto result = YsonToRows({
        "result=\"here\"",
        "result=\"there\"",
        "",
        "",
        "",
    }, resultSplit);

    Evaluate("get_string(yson, ypath) as result FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetStringFail)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath", EValueType::String},
    });

    auto source = TSource{
        "",
        "yson={b={c=4};d=[1;2]};ypath=\"/b/d\"",
        "yson={b={c=4};d=[1;2]};ypath=\"/d/2\"",
        "yson={b={c=4};d=[1;2u]};ypath=\"/d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4}d=[1;2}};ypath=\"/d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"/d1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"//d/1\"",
        /* Balancing curly bracket to fix text editor navigation { */
        "yson={b={c=4};d=[1;2}};ypath=\"/@d/1\"",
    };

    EvaluateExpectingError("try_get_string(yson, ypath) as result FROM [//t]", split, source);
    EvaluateExpectingError("get_string(yson, ypath) as result FROM [//t]", split, source);

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, CardinalityMergeMisuse)
{
    auto split = MakeSplit({
        {"string", EValueType::String},
    });

    auto source = TSource{
        "string=\"abc\"",
        "string=\"def\"",
    };

    EvaluateExpectingError("cardinality_merge(string) as result FROM [//t] group by 1", split, source);

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YPathGetAny)
{
    auto split = MakeSplit({
        {"yson", EValueType::Any},
        {"ypath0", EValueType::String},
        {"ypath1", EValueType::String},
        {"value", EValueType::String},
    });

    auto source = TSource{
        "yson={b={c=\"here\"};d=[1;2]};ypath0=\"/b\";ypath1=\"/c\";value=\"here\"",
        "yson={b={c=4};d=[1;\"there\"]};ypath0=\"/d\";ypath1=\"/1\";value=\"there\"",
        "",
        "yson={b={c=4};d=[1;2]}",
        "ypath0=\"/d/1\"",
    };

    auto resultSplit = MakeSplit({
        {"result", EValueType::Boolean}
    });

    auto result = YsonToRows({
        "result=%true",
        "result=%true",
        "result=%true",
        "result=%true",
        "result=%true",
    }, resultSplit);

    Evaluate("get_any(get_any(yson, ypath0), ypath1) = value as result FROM [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, CompareOptionalLists)
{
    if (DefaultExpressionBuilderVersion != 1) {
        GTEST_SKIP();
    }

    auto listType = OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)));
    auto split = MakeSplit({
        {"a", listType},
        {"b", listType},
    });
    auto source = TSource{
        "a=[x;y];b=[x;y]",
        "a=[x;y];b=[x;z]",
    };

    auto resultSplit = MakeSplit({{"r", EValueType::Boolean}});
    auto result = YsonToRows({"r=%false", "r=%true"}, resultSplit);
    Evaluate("a != b as r FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, CompareAny)
{
    auto split = MakeSplit({
        {"a", EValueType::Any},
        {"b", EValueType::Any}
    });

    auto source = TSource{
        "a=%false;b=%true;",
        "a=%false;b=%false;",
        "a=1;b=2;",
        "a=1;b=1;",
        "a=1u;b=2u;",
        "a=1u;b=1u;",
        "a=1.0;b=2.0;",
        "a=1.0;b=1.0;",
        "a=x;b=y;",
        "a=x;b=x;",
        "a=[1;2;3];b=[1;2;3];",
        "a=[1;2;3];b=[1;3;4];",
    };

    auto resultSplit = MakeSplit({
        {"r1", EValueType::Boolean},
        {"r2", EValueType::Boolean},
        {"r3", EValueType::Boolean},
        {"r4", EValueType::Boolean},
        {"r5", EValueType::Boolean},
        {"r6", EValueType::Boolean}
    });

    auto result = YsonToRows({
        "r1=%true;r2=%false;r3=%true;r4=%false;r5=%false;r6=%true",
        "r1=%false;r2=%false;r3=%true;r4=%true;r5=%true;r6=%false",
        "r1=%true;r2=%false;r3=%true;r4=%false;r5=%false;r6=%true",
        "r1=%false;r2=%false;r3=%true;r4=%true;r5=%true;r6=%false",
        "r1=%true;r2=%false;r3=%true;r4=%false;r5=%false;r6=%true",
        "r1=%false;r2=%false;r3=%true;r4=%true;r5=%true;r6=%false",
        "r1=%true;r2=%false;r3=%true;r4=%false;r5=%false;r6=%true",
        "r1=%false;r2=%false;r3=%true;r4=%true;r5=%true;r6=%false",
        "r1=%true;r2=%false;r3=%true;r4=%false;r5=%false;r6=%true",
        "r1=%false;r2=%false;r3=%true;r4=%true;r5=%true;r6=%false",
        "r1=%false;r2=%false;r3=%true;r4=%true;r5=%true;r6=%false",
        "r1=%true;r2=%false;r3=%true;r4=%false;r5=%false;r6=%true",
    }, resultSplit);

    Evaluate("a < b as r1, a > b as r2, a <= b as r3, a >= b as r4, a = b as r5, a != b as r6 FROM [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, CompareAnyMixed)
{
    auto resultSplit = MakeSplit({
        {"r1", EValueType::Boolean},
        {"r2", EValueType::Boolean},
        {"r3", EValueType::Boolean},
        {"r4", EValueType::Boolean},
        {"r5", EValueType::Boolean},
        {"r6", EValueType::Boolean},
        {"r7", EValueType::Boolean}
    });

    auto result = YsonToRows({
        "r1=%true;r2=%false;r3=%true;r4=%false;r5=%false;r6=%true;r7=%true",
        "r1=%false;r2=%false;r3=%true;r4=%true;r5=%true;r6=%false;r7=%true",
    }, resultSplit);

    auto query = TStringBuf("a < b as r1, a > b as r2, a <= b as r3, a >= b as r4, a = b as r5, a != b as r6, a < b = b "
        "> a and a > b = b < a as r7 FROM [//t]");

    Evaluate(query, MakeSplit({
            {"a", EValueType::Any},
            {"b", EValueType::Boolean},
        }), {
            "a=%false;b=%true;",
            "a=%false;b=%false;"},
        ResultMatcher(result));

    Evaluate(query, MakeSplit({
            {"a", EValueType::Any},
            {"b", EValueType::Int64},
        }), {
            "a=1;b=2;",
            "a=1;b=1;"},
        ResultMatcher(result));

    Evaluate(query, MakeSplit({
            {"a", EValueType::Any},
            {"b", EValueType::Uint64},
        }), {
            "a=1u;b=2u;",
            "a=1u;b=1u;"},
        ResultMatcher(result));

    Evaluate(query, MakeSplit({
            {"a", EValueType::Any},
            {"b", EValueType::Double},
        }), {
            "a=1.0;b=2.0;",
            "a=1.0;b=1.0;"},
        ResultMatcher(result));

    Evaluate(query, MakeSplit({
            {"a", EValueType::Any},
            {"b", EValueType::String},
        }), {
            "a=x;b=y;",
            "a=x;b=x;"},
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, ToAnyAndCompare)
{
    auto resultSplit = MakeSplit({
        {"r", EValueType::Boolean}
    });

    auto result = YsonToRows({
        "r=%true",
    }, resultSplit);

    auto query = TStringBuf("to_any(a) = a FROM [//t]");

    Evaluate(query, MakeSplit({
            {"a", EValueType::Boolean}
        }), {
            "a=%false;"},
        ResultMatcher(result));

    Evaluate(query, MakeSplit({
            {"a", EValueType::Int64}
        }), {
            "a=1;"},
        ResultMatcher(result));

    Evaluate(query, MakeSplit({
            {"a", EValueType::Uint64}
        }), {
            "a=1u;"},
        ResultMatcher(result));

    Evaluate(query, MakeSplit({
            {"a", EValueType::Double}
        }), {
            "a=1.0;"},
        ResultMatcher(result));

    Evaluate(query, MakeSplit({
            {"a", EValueType::String}
        }), {
            "a=x;"},
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YsonStringToAny)
{
    {
        auto split = MakeSplit({{"a", EValueType::String}});
        auto source = TSource{
            R"(a="1")",
            R"(a="1u")",
            R"(a="1.0")",
            R"(a="abc")",
            R"(a="%true")",

            R"(a="{}")",
            R"(a="{b=1}")",
            R"(a="{b=1u}")",
            R"(a="{b=1.0}")",
            R"(a="{b=abc}")",
            R"(a="{b=%true}")",
            R"(a="{b=[]}")",
            R"(a="{b=[1;2;3]}")",
            R"(a="{b=[1;abc;3.14;%false]}")",
            R"(a="{b=[1;2;3];c=42u}")",

            R"(a="[]")",
            R"(a="[1]")",
            R"(a="[1u]")",
            R"(a="[1.0]")",
            R"(a="[abc]")",
            R"(a="[%true]")",
            R"(a="[[]]")",
            R"(a="[[1;2;3]]")",
            R"(a="[[1;abc;3.14;%false]]")",
            R"(a="[[1;2;3];42u]")",
        };

        auto resultSplit = MakeSplit({{"r", EValueType::Any}});
        auto result = YsonToRows({
            R"(r=1)",
            R"(r=1u)",
            R"(r=1.0)",
            R"(r=abc)",
            R"(r=%true)",

            R"(r={})",
            R"(r={b=1})",
            R"(r={b=1u})",
            R"(r={b=1.0})",
            R"(r={b=abc})",
            R"(r={b=%true})",
            R"(r={b=[]})",
            R"(r={b=[1;2;3]})",
            R"(r={b=[1;abc;3.14;%false]})",
            R"(r={b=[1;2;3];c=42u})",

            R"(r=[])",
            R"(r=[1])",
            R"(r=[1u])",
            R"(r=[1.0])",
            R"(r=[abc])",
            R"(r=[%true])",
            R"(r=[[]])",
            R"(r=[[1;2;3]])",
            R"(r=[[1;abc;3.14;%false]])",
            R"(r=[[1;2;3];42u])",
        }, resultSplit);

        auto query = "yson_string_to_any(a) as r FROM [//t]";
        Evaluate(query, split, source, ResultMatcher(result));
    }
    {
        auto split = MakeSplit({{"a", EValueType::String}});
        auto source = TSource{R"(a="#")"};

        auto resultSplit = MakeSplit({{"r", EValueType::Boolean}});
        auto result = YsonToRows({R"(r=%true)"}, resultSplit);

        auto query = "yson_string_to_any(a) = make_entity() as r FROM [//t]";
        Evaluate(query, split, source, ResultMatcher(result));
    }
    {
        auto split = MakeSplit({{"a", EValueType::String}});
        auto source = TSource{R"(a=dummy)"};

        auto resultSplit = MakeSplit({{"r", EValueType::Any}});
        auto result = YsonToRows({R"(r=[""])"}, resultSplit);

        auto query = "make_list(yson_string_to_any('\"\"')) as r FROM [//t]";
        Evaluate(query, split, source, ResultMatcher(result));
    }
    {
        auto split = MakeSplit({{"a", EValueType::String}});
        auto source = TSource{R"(a=dummy)"};

        auto resultSplit = MakeSplit({});
        auto result = YsonToRows({}, resultSplit);

        auto query = "yson_string_to_any('') as r FROM [//t]";
        EXPECT_THROW_THAT(
            Evaluate(query, split, source, ResultMatcher(result)),
            HasSubstr("Error occurred while parsing YSON"));
    }
    {
        auto split = MakeSplit({{"a", EValueType::String}});
        auto source = TSource{R"(a=dummy)"};

        auto resultSplit = MakeSplit({});
        auto result = YsonToRows({}, resultSplit);

        auto query = "yson_string_to_any('[[1;2;3]') as r FROM [//t]";
        EXPECT_THROW_THAT(
            Evaluate(query, split, source, ResultMatcher(result)),
            HasSubstr("Unexpected \"finish\""));
    }
    {
        auto split = MakeSplit({{"a", EValueType::String}});
        auto source = TSource{R"(a="")"};

        auto resultSplit = MakeSplit({});
        auto result = YsonToRows({}, resultSplit);

        auto query = "yson_string_to_any(a) as r FROM [//t]";
        EXPECT_THROW_THAT(
            Evaluate(query, split, source, ResultMatcher(result)),
            HasSubstr("Error occurred while parsing YSON"));
    }

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, CompositeMemberAccessorStruct)
{
    auto split = MakeSplit({
        {"struct", OptionalLogicalType(StructLogicalType(
            {
                {"a", "a", OptionalLogicalType(StructLogicalType(
                    {
                        {"b", "b", OptionalLogicalType(StructLogicalType(
                            {
                                {"c", "c", MakeLogicalType(ESimpleLogicalValueType::Int32, false)},
                            },
                            /*removedFieldStableNames*/ {})),
                        },
                    },
                    /*removedFieldStableNames*/ {})),
                },
                {"d", "d", MakeLogicalType(ESimpleLogicalValueType::String, false)},
            },
            /*removedFieldStableNames*/ {}))}});

    auto source = TSource{
        "struct={a={b={c=1}};d=a}",
        "struct={a={b={c=2}};d=b}",
        "struct={a={b={c=3}};d=c}",
        "struct={a={};d=d}",
    };

    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)},
            {"d", SimpleLogicalType(ESimpleLogicalValueType::String)}});
        auto result = YsonToRows({"c=1;d=a", "c=2;d=b", "c=3;d=c", "c=#;d=d"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b.c as c, t.struct.d as d from `//t` as t", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"b", StructLogicalType(
                {
                    {"c", "c", SimpleLogicalType(ESimpleLogicalValueType::Int32)},
                },
                /*removedFieldStableNames*/ {})}});
        auto result = YsonToRows({"b={c=1}", "b={c=2}", "b={c=3}", "b=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b as b from `//t` as t", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=1", "c=2", "c=3", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("try_get_int64(to_any(t.struct.a.b), '/c') as c from `//t` as t", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=1", "c=2", "c=3", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b.c as c from `//t` as t group by c", split, source, ResultMatcher(result));
        EvaluateWithSyntaxV2("c from `//t` as t group by t.struct.a.b.c as c", split, source, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, CompositeMemberAccessorStruct2)
{
    auto split = MakeSplit({
        {"struct", StructLogicalType(
            {
                {"a", "a", StructLogicalType(
                    {
                        {"b", "b", StructLogicalType(
                            {
                                {"c", "c", SimpleLogicalType(ESimpleLogicalValueType::Int32)},
                            },
                            /*removedFieldStableNames*/ {}),
                        },
                    },
                    /*removedFieldStableNames*/ {}),
                },
            },
            /*removedFieldStableNames*/ {}),
        }});

    auto source = TSource{
        "struct={a={b={c=1}}}",
        "struct={a={b={}}}",
        "struct={a={b=abc}}",
        "struct={a={}}",
        "struct={a=#}",
        "struct={}",
        "struct=#",
        "",
    };

    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=1", "c=#", "c=#", "c=#", "c=#", "c=#", "c=#", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b.c as c from `//t` as t", split, source, ResultMatcher(result));
    }

    {
        auto resultSplit = MakeSplit({
            {"b", StructLogicalType(
                {
                    {"c", "c", SimpleLogicalType(ESimpleLogicalValueType::Int32)},
                },
                /*removedFieldStableNames*/ {})}});
        auto result = YsonToRows({"b={c=1}", "b={}", "b=abc", "b=#", "b=#", "b=#", "b=#", "b=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b as b from `//t` as t", split, source, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, CompositeMemberAccessorStructPositionalEncoding)
{
    auto split = MakeSplit({
        {"struct", OptionalLogicalType(StructLogicalType(
            {
                {"a", "a", OptionalLogicalType(StructLogicalType(
                    {
                        {"b", "b", OptionalLogicalType(StructLogicalType(
                            {
                                {"c", "c", MakeLogicalType(ESimpleLogicalValueType::Int32, false)},
                            },
                            /*removedFieldStableNames*/ {})),
                        },
                    },
                    /*removedFieldStableNames*/ {})),
                },
                {"d", "d", MakeLogicalType(ESimpleLogicalValueType::String, false)},
            },
            /*removedFieldStableNames*/ {}))}});

        auto source = TSource{
            "struct=[[[1]];a]",
            "struct=[[[2]];b]",
            "struct=[[[3]];c]",
            "struct=[[];d]",
        };

    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)},
            {"d", SimpleLogicalType(ESimpleLogicalValueType::String)}});
        auto result = YsonToRows({"c=1;d=a", "c=2;d=b", "c=3;d=c", "c=#;d=d"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b.c as c, t.struct.d as d from `//t` as t", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"b", StructLogicalType(
                {
                    {"c", "c", SimpleLogicalType(ESimpleLogicalValueType::Int32)},
                },
                /*removedFieldStableNames*/ {})}});
        auto result = YsonToRows({"b=[1;]", "b=[2;]", "b=[3;]", "b=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b as b from `//t` as t", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=1", "c=2", "c=3", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("try_get_int64(to_any(t.struct.a.b), '/0') as c from `//t` as t", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=1", "c=2", "c=3", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b.c as c from `//t` as t group by c", split, source, ResultMatcher(result));
        EvaluateWithSyntaxV2("c from `//t` as t group by t.struct.a.b.c as c", split, source, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, CompositeMemberAccessorTuple)
{
    auto split = MakeSplit({
        {"tuple", TupleLogicalType({
            {StructLogicalType(
                {
                    {"b", "b", OptionalLogicalType(StructLogicalType(
                        {
                            {"c", "c", SimpleLogicalType(ESimpleLogicalValueType::Int32)},
                        },
                        /*removedFieldStableNames*/ {})),
                    },
                },
                /*removedFieldStableNames*/ {}),
            },
            {SimpleLogicalType(ESimpleLogicalValueType::String)}})}});

    auto source = TSource{
        "tuple=[{b={c=1}};a]",
        "tuple=[{b={c=2}};b]",
        "tuple=[{b={c=3}};c]",
        "tuple=[{};d]",
    };

    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)},
            {"d", SimpleLogicalType(ESimpleLogicalValueType::String)}});
        auto result = YsonToRows({"c=1;d=a", "c=2;d=b", "c=3;d=c", "c=#;d=d"}, resultSplit);
        EvaluateWithSyntaxV2("t.tuple.0.b.c as c, t.tuple.1 as d from `//t` as t", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"b", StructLogicalType(
                {
                    {"c", "c", SimpleLogicalType(ESimpleLogicalValueType::Int32)},
                },
                /*removedFieldStableNames*/ {})}});
        auto result = YsonToRows({"b={c=1}", "b={c=2}", "b={c=3}", "b=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.tuple.0.b as b from `//t` as t", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=1", "c=2", "c=3", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("try_get_int64(to_any(t.tuple.0.b), '/c') as c from `//t` as t", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=1", "c=2", "c=3", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.tuple.0.b.c as c from `//t` as t group by c", split, source, ResultMatcher(result));
        EvaluateWithSyntaxV2("c from `//t` as t group by t.tuple.0.b.c as c", split, source, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, CompositeMemberAccessorListAndDict)
{
    auto split = MakeSplit({
        {"struct", StructLogicalType(
            {
                {"a", "a", StructLogicalType(
                    {
                        {"b", "b", StructLogicalType(
                            {
                                {"list", "list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32))},
                                {"dict", "dict", DictLogicalType(
                                    SimpleLogicalType(ESimpleLogicalValueType::String),
                                    OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32)))},
                            },
                            /*removedFieldStableNames*/ {})
                        },
                    },
                    /*removedFieldStableNames*/ {}),
                },
            },
            /*removedFieldStableNames*/ {}),
        },
        {"dict", DictLogicalType(
            SimpleLogicalType(ESimpleLogicalValueType::String),
            OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)))}});

    auto source = TSource{
        "struct={a={b={list=[1;2;3];dict={i=1;j=2;k=3}}}};dict={a=b;c=d}",
        "struct={a={b={list=[2];dict={i=2}}}}",
        "struct={a={b={list=[3];dict={i=3}}}}",
        "struct={a={b={list=[];dict={}}}}",
    };

    {
        auto resultSplit = MakeSplit({
            {"a", SimpleLogicalType(ESimpleLogicalValueType::String)},
            {"c", SimpleLogicalType(ESimpleLogicalValueType::String)}});
        auto result = YsonToRows({"a=b;c=d"}, resultSplit);
        EvaluateWithSyntaxV2("t.dict['a'] as a, t.dict['c'] as b from `//t` as t limit 1", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=1", "c=2", "c=3", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b.list[0] as c from `//t` as t limit 4", split, source, ResultMatcher(result));
        EvaluateWithSyntaxV2("t.struct.a.b.dict['i'] as c from `//t` as t limit 4", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=3", "c=#", "c=#", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b.list[1+1] as c from `//t` as t limit 4", split, source, ResultMatcher(result));
        EvaluateWithSyntaxV2("t.struct.a.b.dict[concat('k', '')] as c from `//t` as t limit 4", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=#", "c=#", "c=#", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.a.b.list[-1] as c from `//t` as t limit 4", split, source, ResultMatcher(result));
        EvaluateWithSyntaxV2("t.struct.a.b.dict[concat('not_', 'exists')] as c from `//t` as t limit 4", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({}, resultSplit);
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.a.b.list[(1, 2)] as c from `//t` as t limit 4", split, source, ResultMatcher(result)),
            HasSubstr("Expression inside of the list or dict item accessor should be scalar"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.a.b.list[2u] as c from `//t` as t limit 4", split, source, ResultMatcher(result)),
            HasSubstr("Incorrect type inside of the list or dict item accessor"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.a.b.list['abc'] as c from `//t` as t limit 4", split, source, ResultMatcher(result)),
            HasSubstr("Incorrect type inside of the list or dict item accessor"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.a.b.dict[-1] as c from `//t` as t limit 4", split, source, ResultMatcher(result)),
            HasSubstr("Incorrect type inside of the list or dict item accessor"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.dict[-1] as c from `//t` as t limit 4", split, source, ResultMatcher(result)),
            HasSubstr("Incorrect type inside of the list or dict item accessor"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct['b'] as c from `//t` as t limit 4", split, source, ResultMatcher(result)),
            HasSubstr("Incorrect nested item accessor"));
    }
}

TEST_F(TQueryEvaluateTest, CompositeMemberAccessorOptionalListAndDict)
{
    auto split = MakeSplit({
        {"list", OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32)))},
        {"dict", OptionalLogicalType(DictLogicalType(
            SimpleLogicalType(ESimpleLogicalValueType::String),
            OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String))))}});

    auto source = TSource{
        "list=[1;2;3];dict={a=b;c=d}",
        "list=[4];dict={a=e}",
        "list=[];dict={}",
    };

    {
        auto resultSplit = MakeSplit({
            {"a", SimpleLogicalType(ESimpleLogicalValueType::String)}});
        auto result = YsonToRows({"a=b", "a=e", "a=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.dict['a'] as a from `//t` as t limit 3", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}});
        auto result = YsonToRows({"c=1", "c=4", "c=#"}, resultSplit);
        EvaluateWithSyntaxV2("t.list[0] as c from `//t` as t limit 3", split, source, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, CompositeMemberAccessorDifferentTypes)
{
    auto split = MakeSplit({
        {"struct", StructLogicalType(
            {
                {"i64", "i64", SimpleLogicalType(ESimpleLogicalValueType::Int64)},
                {"ui64", "ui64", SimpleLogicalType(ESimpleLogicalValueType::Uint64)},
                {"double", "double", SimpleLogicalType(ESimpleLogicalValueType::Double)},
                {"boolean", "boolean", SimpleLogicalType(ESimpleLogicalValueType::Boolean)},
                {"string", "string", SimpleLogicalType(ESimpleLogicalValueType::String)},
                {"any", "any", SimpleLogicalType(ESimpleLogicalValueType::Any)},
                {"i8", "i8", SimpleLogicalType(ESimpleLogicalValueType::Int8)},
                {"ui8", "ui8", SimpleLogicalType(ESimpleLogicalValueType::Uint8)},
                {"i16", "i16", SimpleLogicalType(ESimpleLogicalValueType::Int16)},
                {"ui16", "ui16", SimpleLogicalType(ESimpleLogicalValueType::Uint16)},
                {"i32", "i32", SimpleLogicalType(ESimpleLogicalValueType::Int32)},
                {"ui32", "ui32", SimpleLogicalType(ESimpleLogicalValueType::Uint32)},
            },
            /*removedFieldStableNames*/ {}
        )}});

    auto source = TSource{
        "struct={i64=1;ui64=5u;double=0.5;boolean=%true;string=abc;any={a={b=1}};i8=1;ui8=5u;i16=9;ui16=13u;i32=17;ui32=21u}",
        "struct={i64=2;ui64=6u;double=0.25;boolean=%false;string=def;any={a={b=2}};i8=2;ui8=6u;i16=10;ui16=14u;i32=18;ui32=22u}",
        "struct={i64=3;ui64=7u;double=0.125;boolean=%true;string=ghi;any={a={b=3}};i8=3;ui8=7u;i16=11;ui16=15u;i32=19;ui32=23u}",
        "struct={i64=4;ui64=8u;double=0.0625;boolean=%false;string=jkl;any={a={b=4}};i8=4;ui8=8u;i16=12;ui16=16u;i32=20;ui32=24u}",
    };

    {
        auto resultSplit = MakeSplit({{"i64", EValueType::Int64}});
        auto result = YsonToRows({"i64=1", "i64=2", "i64=3", "i64=4"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.i64 as i64 from `//t` as t limit 4", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"ui64", EValueType::Uint64}});
        auto result = YsonToRows({"ui64=5u", "ui64=6u", "ui64=7u", "ui64=8u"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.ui64 as ui64 from `//t` as t limit 4", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"double", EValueType::Double}});
        auto result = YsonToRows({"double=0.5", "double=0.25", "double=0.125", "double=0.0625"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.double as double from `//t` as t limit 4", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"boolean", EValueType::Boolean}});
        auto result = YsonToRows({"boolean=%true", "boolean=%false", "boolean=%true", "boolean=%false"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.boolean as boolean from `//t` as t limit 4", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"string", EValueType::String}});
        auto result = YsonToRows({"string=abc", "string=def", "string=ghi", "string=jkl"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.string as string from `//t` as t limit 4", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({{"any", EValueType::Any}});
        auto result = YsonToRows({"any={a={b=1}}", "any={a={b=2}}", "any={a={b=3}}", "any={a={b=4}}"}, resultSplit);
        EvaluateWithSyntaxV2("t.struct.any as any from `//t` as t limit 4", split, source, ResultMatcher(result));
    }
    {
        auto resultSplit = MakeSplit({
            {"i8", EValueType::Int64},
            {"ui8", EValueType::Uint64},
            {"i16", EValueType::Int64},
            {"ui16", EValueType::Uint64},
            {"i32", EValueType::Int64},
            {"ui32", EValueType::Uint64}});

        auto result = YsonToRows({
            "i8=1;ui8=5u;i16=9;ui16=13u;i32=17;ui32=21u",
            "i8=2;ui8=6u;i16=10;ui16=14u;i32=18;ui32=22u",
            "i8=3;ui8=7u;i16=11;ui16=15u;i32=19;ui32=23u",
            "i8=4;ui8=8u;i16=12;ui16=16u;i32=20;ui32=24u",
        }, resultSplit);

        EvaluateWithSyntaxV2(R"(
            select
                t.struct.i8 as i8, t.struct.ui8 as ui8,
                t.struct.i16 as i16, t.struct.ui16 as ui16,
                t.struct.i32 as i32, t.struct.ui32 as ui32
            from `//t` as t limit 4)",
            split,
            source,
            ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, CompositeMemberAccessorWithIncorrectPath)
{
    auto split = MakeSplit({
        {"struct", StructLogicalType(
            {
                {"a", "a", StructLogicalType(
                    {
                        {"b", "b", StructLogicalType(
                            {
                                {"c", "c", SimpleLogicalType(ESimpleLogicalValueType::Int32)}
                            },
                            /*removedFieldStableNames*/ {})
                        }
                    },
                    /*removedFieldStableNames*/ {}),
                },
                {"d", "d", SimpleLogicalType(ESimpleLogicalValueType::String)},
                {"tuple", "tuple", TupleLogicalType({
                    SimpleLogicalType(ESimpleLogicalValueType::Int32)})},
            },
            /*removedFieldStableNames*/ {}),
        }});

    auto source = TSource{
        "struct={a={b={c=1}};d=a;tuple=[1]}",
        "struct={a={b={c=2}};tuple=[2]}",
    };

    {
        auto resultSplit = MakeSplit({{"n", EValueType::Int64}});
        auto result = YsonToRows({}, resultSplit);

        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.not_exists as n from `//t` as t", split, source, ResultMatcher(result)),
            HasSubstr("Member \"not_exists\" is not found"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.a.b.not_exists as n from `//t` as t", split, source, ResultMatcher(result)),
            HasSubstr("Member \"not_exists\" is not found"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.tuple.incorrect_index as n from `//t` as t", split, source, ResultMatcher(result)),
            HasSubstr("Member \"incorrect_index\" is not found"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.tuple.incorrect.index as n from `//t` as t", split, source, ResultMatcher(result)),
            HasSubstr("Member \"incorrect\" is not found"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.d[1] as n from `//t` as t", split, source, ResultMatcher(result)),
            HasSubstr("Incorrect nested item accessor"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.d['a'] as n from `//t` as t", split, source, ResultMatcher(result)),
            HasSubstr("Incorrect nested item accessor"));
        EXPECT_THROW_THAT(
            EvaluateWithSyntaxV2("t.struct.tuple.11 as n from `//t` as t", split, source, ResultMatcher(result)),
            HasSubstr("Member \"11\" is not found"));
    }
    {
        auto resultSplit = MakeSplit({{"n", EValueType::String}});
        auto result = YsonToRows({"n=a", "n=#"}, resultSplit);

        EvaluateWithSyntaxV2("t.struct.d as n from `//t` as t", split, source, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateTest, CompositeMemberWhere)
{
    TSplitMap splits;
    std::vector<std::vector<std::string>> sources;

    auto schema = MakeSplit({
        {"struct", StructLogicalType(
            {
                {"a", "a", StructLogicalType(
                    {
                        {"b", "b", StructLogicalType(
                            {
                                {"list", "list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32))},
                                {"dict", "dict", DictLogicalType(
                                    SimpleLogicalType(ESimpleLogicalValueType::String),
                                    OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32)))},
                            },
                            /*removedFieldStableNames*/ {}),
                        },
                    },
                    /*removedFieldStableNames*/ {}),
                },
            },
            /*removedFieldStableNames*/ {}),
        },
        {"dict", DictLogicalType(
            SimpleLogicalType(ESimpleLogicalValueType::String),
            OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)))}});

    auto data = std::vector<std::string> {
        "struct={a={b={list=[1;2;3];dict={i=1;j=2;k=3}}}};dict={a=b;c=d}",
        "struct={a={b={list=[2;3];dict={i=2}}}}",
        "struct={a={b={list=[3;4];dict={i=3}}}}",
        "struct={a={b={list=[];dict={}}}}",
    };

    splits["//primary"] = schema;
    sources.push_back(data);

    auto resultSplit = MakeSplit({
        {"r.struct", StructLogicalType(
            {
                {"a", "a", StructLogicalType(
                    {
                        {"b", "b", StructLogicalType(
                            {
                                {"list", "list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32))},
                                {"dict", "dict", DictLogicalType(
                                    SimpleLogicalType(ESimpleLogicalValueType::String),
                                    OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32)))},
                            },
                            /*removedFieldStableNames*/ {}),
                        },
                    },
                    /*removedFieldStableNames*/ {}),
                },
            },
            /*removedFieldStableNames*/ {}),
        },
        {"r.dict", DictLogicalType(
            SimpleLogicalType(ESimpleLogicalValueType::String),
            OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)))},
    });

    auto result = YsonToRows({
        "r.struct={a={b={list=[2;3];dict={i=2}}}}",
    }, resultSplit);

    Evaluate(R"(
        *
        FROM `//primary` r
        WHERE r.struct.a.b.list[1] = 3
        )",
        splits,
        sources,
        ResultMatcher(result, resultSplit.TableSchema),
        {.SyntaxVersion = 2});
}

TEST_F(TQueryEvaluateTest, CompositeMemberJoin)
{
    TSplitMap splits;
    std::vector<std::vector<std::string>> sources;

    auto schema = MakeSplit({
        {"struct", StructLogicalType(
            {
                {"a", "a", StructLogicalType(
                    {
                        {"b", "b", StructLogicalType(
                            {
                                {"list", "list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32))},
                                {"dict", "dict", DictLogicalType(
                                    SimpleLogicalType(ESimpleLogicalValueType::String),
                                    OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32)))},
                            },
                            /*removedFieldStableNames*/ {}),
                        },
                    },
                    /*removedFieldStableNames*/ {}),
                },
            },
            /*removedFieldStableNames*/ {}),
        },
        {"dict", OptionalLogicalType(DictLogicalType(
            SimpleLogicalType(ESimpleLogicalValueType::String),
            OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String))))}});

    auto data = std::vector<std::string> {
        "struct={a={b={list=[1;2;3];dict={i=1;j=2;k=3}}}};dict={a=b;c=d}",
        "struct={a={b={list=[2;3];dict={i=2}}}}",
        "struct={a={b={list=[3;4];dict={i=3}}}}",
        "struct={a={b={list=[];dict={}}}}",
    };

    splits["//primary"] = schema;
    sources.push_back(data);

    splits["//secondary"] = schema;
    sources.push_back(data);

    auto resultSplit = MakeSplit({
        {"r.struct", StructLogicalType(
            {
                {"a", "a", StructLogicalType(
                    {
                        {"b", "b", StructLogicalType(
                            {
                                {"list", "list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32))},
                                {"dict", "dict", DictLogicalType(
                                    SimpleLogicalType(ESimpleLogicalValueType::String),
                                    OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32)))},
                            },
                            /*removedFieldStableNames*/ {}),
                        },
                    },
                    /*removedFieldStableNames*/ {}),
                },
            },
            /*removedFieldStableNames*/ {}),
        },
        {"r.dict", OptionalLogicalType(DictLogicalType(
            SimpleLogicalType(ESimpleLogicalValueType::String),
            OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String))))},

        {"s.struct", StructLogicalType(
            {
                {"a", "a", StructLogicalType(
                    {
                        {"b", "b", StructLogicalType(
                            {
                                {"list", "list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32))},
                                {"dict", "dict", DictLogicalType(
                                    SimpleLogicalType(ESimpleLogicalValueType::String),
                                    OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32)))},
                            },
                            /*removedFieldStableNames*/ {}),
                        },
                    },
                    /*removedFieldStableNames*/ {}),
                },
            },
            /*removedFieldStableNames*/ {}),
        },
        {"s.dict", OptionalLogicalType(DictLogicalType(
            SimpleLogicalType(ESimpleLogicalValueType::String),
            OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String))))}
    });

    auto result = YsonToRows({
        "r.struct={a={b={list=[2;3];dict={i=2}}}};s.struct={a={b={list=[1;2;3];dict={i=1;j=2;k=3}}}};s.dict={a=b;c=d}",
        "r.struct={a={b={list=[3;4];dict={i=3}}}};s.struct={a={b={list=[2;3];dict={i=2}}}}",
        "r.struct={a={b={list=[];dict={}}}};s.struct={a={b={list=[];dict={}}}}",
    }, resultSplit);

    Evaluate(R"(
        *
        FROM `//primary` r
        JOIN `//secondary` s ON r.struct.a.b.list[0] = s.struct.a.b.list[1]
        )",
        splits,
        sources,
        ResultMatcher(result, resultSplit.TableSchema),
        {.SyntaxVersion = 2});
}

TEST_F(TQueryEvaluateTest, VarargUdf)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    auto source = TSource{
        "a=1",
        "a=2",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=1",
        "x=2",
    }, resultSplit);

    Evaluate("a as x FROM [//t] where sum_udf(7, 3, a) in (11u, 12)", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, FarmHash)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::String},
        {"c", EValueType::Boolean}
    });

    auto source = TSource{
        "a=3;b=\"hello\";c=%true",
        "a=54;c=%false",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Uint64}
    });

    auto result = YsonToRows({
        "x=13185060272037541714u",
        "x=1607147011416532415u",
    }, resultSplit);

    Evaluate("farm_hash(a, b, c) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, BigbHash)
{
    auto split = MakeSplit({
        {"A", EValueType::String},
    });

    auto source = TSource{
        "A=\"y12345\"",
        "A=\"y12345b\"",
        "A=\"p12345\"",
        "A=\"gaid/12345\"",
        "A=\"idfa/12345\"",
        "A=\"12345\"",
        "A=\"\"",
        "A=\"y\"",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Uint64}
    });

    auto result = YsonToRows({
        "x=12345u",
        "x=4325840212205223962u",
        "x=7036960256067388486u",
        "x=17724055447702487579u",
        "x=5977914593781245279u",
        "x=1820233801294503536u",
        "x=0u",
        "x=15359751383596667256u",
    }, resultSplit);

    Evaluate("bigb_hash(A) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, RegexParseError)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
    });

    auto source = TSource{
        "a=\"hello\"",
        "a=\"hell\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Boolean},
    });

    auto result = YsonToRows({
        "x=%false",
        "x=%true",
        "x=%false",
    }, resultSplit);

    EvaluateExpectingError("regex_full_match(\"hel[a-z)\", a) as x FROM [//t]", split, source);
}

TEST_F(TQueryEvaluateTest, RegexFullMatch)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
    });

    auto source = TSource{
        "a=\"hello\"",
        "a=\"hell\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Boolean},
    });

    auto result = YsonToRows({
        "x=%false",
        "x=%true",
        "x=%false",
    }, resultSplit);

    // TODO(dtorilov): Make correct deleter for TFunctionContext::CreateObject WebAssembly.
    EvaluateOnlyViaNativeExecutionBackend("regex_full_match(\"hel[a-z]\", a) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, RegexPartialMatch)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
    });

    auto source = TSource{
        "a=\"xx\"",
        "a=\"x43x\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Boolean},
    });

    auto result = YsonToRows({
        "x=%false",
        "x=%true",
        "x=%false",
    }, resultSplit);

    // TODO(dtorilov): Make correct deleter for TFunctionContext::CreateObject WebAssembly.
    EvaluateOnlyViaNativeExecutionBackend("regex_partial_match(\"[0-9]+\", a) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, RegexReplaceFirst)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
    });

    auto source = TSource{
        "a=\"x43x43x\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::String},
    });

    auto result = YsonToRows({
        "x=\"x_x43x\"",
        "",
    }, resultSplit);

    // TODO(dtorilov): Make correct deleter for TFunctionContext::CreateObject WebAssembly.
    EvaluateOnlyViaNativeExecutionBackend("regex_replace_first(\"[0-9]+\", a, \"_\") as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, RegexReplaceAll)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
    });

    auto source = TSource{
        "a=\"x43x43x\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::String},
    });

    auto result = YsonToRows({
        "x=\"x_x_x\"",
        "",
    }, resultSplit);

    // TODO(dtorilov): Make correct deleter for TFunctionContext::CreateObject WebAssembly.
    EvaluateOnlyViaNativeExecutionBackend("regex_replace_all(\"[0-9]+\", a, \"_\") as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, RegexExtract)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
    });

    auto source = TSource{
        "a=\"Send root@ya.com an email.\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::String},
    });

    auto result = YsonToRows({
        "x=\"root at ya\"",
        "",
    }, resultSplit);

    // TODO(dtorilov): Make correct deleter for TFunctionContext::CreateObject WebAssembly.
    EvaluateOnlyViaNativeExecutionBackend(
        "regex_extract(\"([a-z]*)@(.*).com\", a, \"\\\\1 at \\\\2\") as x FROM [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, RegexEscape)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
    });

    auto source = TSource{
        "a=\"1.5\"",
        "",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::String},
    });

    auto result = YsonToRows({
        "x=\"1\\\\.5\"",
        "",
    }, resultSplit);

    // TODO(dtorilov): Make correct deleter for TFunctionContext::CreateObject WebAssembly.
    EvaluateOnlyViaNativeExecutionBackend("regex_escape(a) as x FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, AverageAgg)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    auto source = TSource{
        "a=3",
        "a=53",
        "a=8",
        "a=24",
        "a=33",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Double}
    });

    auto result = YsonToRows({
        "x=24.2",
    }, resultSplit);

    Evaluate("avg(a) as x from [//t] group by 1", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, GroupByTransform)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    auto source = TSource{
        "a=3",
        "a=53",
        "a=8",
        "a=24",
        "a=33",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64}
    });

    auto result = YsonToRows({
        "x=30",
        "x=0",
        "x=80",
    }, resultSplit);

    Evaluate("transform(a, (3, 8), (30, 80), 0) as x from [//t] group by x", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, AverageAgg2)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
        {"c", EValueType::Int64}
    });

    auto source = TSource{
        "a=3;b=3;c=1",
        "a=53;b=2;c=3",
        "a=8;b=5;c=32",
        "a=24;b=7;c=4",
        "a=33;b=4;c=9",
        "a=33;b=3;c=43",
        "a=23;b=0;c=0",
        "a=33;b=8;c=2",
    };

    auto resultSplit = MakeSplit({
        {"r1", EValueType::Double},
        {"x", EValueType::Int64},
        {"r2", EValueType::Int64},
        {"r3", EValueType::Double},
        {"r4", EValueType::Int64},
    });

    auto result = YsonToRows({
        "r1=17.0;x=1;r2=43;r3=20.0;r4=3",
        "r1=35.5;x=0;r2=9;r3=3.5;r4=23",
    }, resultSplit);

    Evaluate(
        "avg(a) as r1, x, max(c) as r2, avg(c) as r3, min(a) as r4 from [//t] group by b % 2 as x",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, AverageAgg3)
{
    auto split = MakeSplit({
        {"a", EValueType::Double},
        {"b", EValueType::Int64}
    });

    auto source = TSource{
        "a=3.0;b=1",
        "b=1",
        "b=0",
        "a=7.0;b=1",
    };

    auto resultSplit = MakeSplit({
        {"b", EValueType::Int64},
        {"x", EValueType::Double}
    });

    auto result = YsonToRows({
        "b=1;x=5.0",
        "b=0",
    }, resultSplit);

    Evaluate("b, avg(a) as x from [//t] group by b", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, StringAgg)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
    });

    auto source = TSource{
        "a=\"one\"",
        "a=\"two\"",
        "a=\"three\"",
        "a=\"four\"",
        "a=\"fo\"",
    };

    auto resultSplit = MakeSplit({
        {"b", EValueType::String},
    });

    auto result = YsonToRows({
        "b=\"fo\";c=\"two\"",
    }, resultSplit);

    Evaluate("min(a) as b, max(a) as c from [//t] group by 1", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, ArgMin)
{
    auto split = MakeSplit({
        {"any", EValueType::Any},
        {"double", EValueType::Double},
        {"integer", EValueType::Int64}
    });

    auto source = TSource{
        "any=[1;2;3];   double=5.55;    integer=1",
        "any=%true;     double=4.44;    integer=1",
        "any={x=1};     double=3.33;    integer=2",
        "any=\"aleph\"; double=4.44;    integer=2",
        "any=0;         double=1.11;    integer=1",
        "any=#;         double=6.66;    integer=2",
    };

    auto resultSplit = MakeSplit({
        {"integer", EValueType::Int64},
        {"c", EValueType::Any}
    });

    auto result = YsonToRows({
        "integer=1;c=0",
        "integer=2;c={x=1}",
    }, resultSplit);

    Evaluate("integer, argmin(any, double) as c from [//t] group by integer", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, ArgMaxWithComposite)
{
    auto split = MakeSplit({
        {"discount_id", SimpleLogicalType(ESimpleLogicalValueType::Int64)},
        {"version_num", SimpleLogicalType(ESimpleLogicalValueType::Int64)},
        {"parasite_key", EValueType::Int64},
        {"utc_start_period_dttm", EValueType::String},
        {"tag_code_list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String))},
    });

    auto source = TSource{
        "discount_id=1;version_num=1;utc_start_period_dttm=\"abc\";tag_code_list=[\"x\";\"y\"]",
    };

    auto resultSplit = MakeSplit({
        {"discount_id", SimpleLogicalType(ESimpleLogicalValueType::Int64)},
        {"am", EValueType::Any},
    });

    auto result = YsonToRows({
        "discount_id=1;am=[\"x\";\"y\"]",
    }, resultSplit);

    Evaluate("discount_id, argmax(tag_code_list, version_num) as am from [//t] group by discount_id limit 1", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, CardinalityAggregate)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    TSource source;
    for (int i = 0; i < 4; i++) {
        for (int j = 0; j < 2000; j++) {
            source.push_back("a=" + std::to_string(j));
        }
    }

    auto resultSplit = MakeSplit({
        {"upper", EValueType::Boolean},
        {"lower", EValueType::Boolean},
    });

    auto result = YsonToRows({
        "upper=%true;lower=%true",
    }, resultSplit);

    Evaluate(
        "cardinality(a) < 2020 as upper, cardinality(a) > 1980 as lower from [//t] group by 1",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, UniqAggregate)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    int value = 0;
    std::vector<TSource> sources(4);
    for (auto& source : sources) {
        source.reserve(20000);
        for (int j = 0; j < 20000; j++) {
            source.push_back("a=" + std::to_string(value++));
        }
    }

    auto resultSplit = MakeSplit({
        {"stable_cardinality", EValueType::Uint64},
    });

    auto result = YsonToRows({
        "stable_cardinality=80176u"
    }, resultSplit);

    EvaluateCoordinatedGroupByImpl(
        "uniq(a) as stable_cardinality from [//t] group by 1",
        split,
        sources,
        ResultMatcher(result),
        EExecutionBackend::Native);
}

TEST_F(TQueryEvaluateTest, RunningSum)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
    });

    auto source = TSource{
        "a=1",
        "a=1",
        "a=2",
    };

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"s", EValueType::Int64},
    });

    auto result = YsonToRows({
        "a=1;s=1",
        "a=1;s=2",
        "a=2;s=4",
    }, resultSplit);

    EvaluateOnlyViaNativeExecutionBackend("a, running_sum(a) as s FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, RunningUniq)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
    });

    auto source = TSource{
        "a=1",
        "a=2",
        "a=3",
        "a=1",
        "a=2",
        "a=4",
    };

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"u", EValueType::Uint64},
    });

    auto result = YsonToRows({
        "a=1;u=1u",
        "a=2;u=2u",
        "a=3;u=3u",
        "a=1;u=3u",
        "a=2;u=3u",
        "a=4;u=4u",
    }, resultSplit);

    EvaluateOnlyViaNativeExecutionBackend(
        "a, running_uniq(a) as u FROM [//t]",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, RunningDifference)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
    });

    auto source = TSource{
        "a=1",
        "a=3",
        "a=10",
        "a=7",
    };

    auto resultSplit = MakeSplit({
        {"a", EValueType::Int64},
        {"d", EValueType::Int64},
    });

    auto result = YsonToRows({
        "a=1;d=0",
        "a=3;d=2",
        "a=10;d=7",
        "a=7;d=-3",
    }, resultSplit);

    EvaluateOnlyViaNativeExecutionBackend("a, running_difference(a) as d FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, CardinalityOrderedTotalsWithThreeSplits)
{
    auto split = MakeSplit({
        {"k0", EValueType::String, ESortOrder::Ascending},
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Uint64},
    });

    auto resultSplit = MakeSplit({
        {"k0", EValueType::String},
        {"c", EValueType::Uint64},
    });

    auto result = YsonToRows({
        "k0=a;c=1u",
        "k0=b;c=1u",
        "k0=c;c=1u",
        "c=3u",
    }, resultSplit);

    for (auto executionBackend : {EExecutionBackend::Native, EExecutionBackend::WebAssembly}) {
        if (executionBackend == EExecutionBackend::WebAssembly && !EnableWebAssemblyInUnitTests()) {
            continue;
        }

        SCOPED_TRACE(ToString(executionBackend));
        EvaluateFullCoordinatedGroupByImpl(
            "k0, cardinality(v) as c from [//t] group by k0 with totals limit 100",
            split,
            {{
                {"k0=a;k1=0;v=1u"},
                {"k0=b;k1=0;v=2u"},
                {"k0=c;k1=0;v=3u"},
            }},
            ResultMatcher(result),
            executionBackend);
    }
}

TEST_F(TQueryEvaluateTest, CardinalityOrderedTotalsWithAggregatedStates)
{
    auto split = MakeSplit({
        {"k0", EValueType::String, ESortOrder::Ascending},
        {"k1", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Uint64},
    });

    auto resultSplit = MakeSplit({
        {"k0", EValueType::String},
        {"c", EValueType::Uint64},
    });

    auto source = TSource{
        "k0=a;k1=0;v=1u",
        "k0=a;k1=1;v=2u",
        "k0=b;k1=0;v=2u",
        "k0=b;k1=1;v=3u",
        "k0=c;k1=0;v=4u",
    };

    for (auto executionBackend : {EExecutionBackend::Native, EExecutionBackend::WebAssembly}) {
        if (executionBackend == EExecutionBackend::WebAssembly && !EnableWebAssemblyInUnitTests()) {
            continue;
        }

        for (int limit : {2, 100}) {
            SCOPED_TRACE(Format("ExecutionBackend: %v, Limit: %v", executionBackend, limit));

            auto resultRows = TSource{"k0=a;c=2u", "k0=b;c=2u"};
            if (limit == 2) {
                resultRows.push_back("c=3u");
            } else {
                resultRows.push_back("k0=c;c=1u");
                resultRows.push_back("c=4u");
            }

            EvaluateFullCoordinatedGroupByImpl(
                Format("k0, cardinality(v) as c from [//t] group by k0 with totals limit %v", limit),
                split,
                {{source}},
                ResultMatcher(YsonToRows(resultRows, resultSplit)),
                executionBackend);
        }
    }
}

TEST_F(TQueryEvaluateTest, CardinalityAggregateTotals)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64}
    });

    TSource source;
    for (int i = 0; i < 4; i++) {
        for (int j = 0; j < 2000; j++) {
            source.push_back("a=" + std::to_string(j));
        }
    }

    auto resultSplit = MakeSplit({
        {"upper", EValueType::Boolean},
        {"lower", EValueType::Boolean},
    });

    auto result = YsonToRows({
        "upper=%true;lower=%true",
        "upper=%true;lower=%true",
    }, resultSplit);

    Evaluate(
        "cardinality(a) < 2020 as upper, cardinality(a) > 1980 as lower from [//t] group by 1 with totals",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, CardinalityAggregateTotals2)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    TSource source;
    for (int i = 0; i < 12; i++) {
        for (int j = 0; j < 1000 * (i % 3 + 1); j++) {
            source.push_back("a=" + std::to_string(j) + "; b=" + std::to_string(i % 3 + 1));
        }
    }

    auto resultSplit = MakeSplit({
        {"result", EValueType::Boolean},
        {"total", EValueType::Boolean},
        {"b", EValueType::Int64},
    });

    auto result = YsonToRows({
        "result=%true;total=%false;b=2",
        "result=%true;total=%true;b=3",
        "result=%true;total=%true",
    }, resultSplit);

    Evaluate(
        "(int64(cardinality(a)) - b * 1000 as x) >= (-b * 10) and x <= (b * 10) as result,"
        "(int64(cardinality(a)) - 3000) between -30 and 30 as total, b "
        "from [//t] group by b having cardinality(a) > 1500 with totals",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, CardinalityAggregateTotals3)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64}
    });

    TSource source;
    for (int i = 0; i < 16; i++) {
        for (int j = 0; j < 500; j++) {
            source.push_back("a=" + std::to_string(j + 1000 * (i % 3)) + "; b=" + std::to_string(i % 3));
        }
    }

    auto resultSplit = MakeSplit({
        {"result", EValueType::Boolean},
        {"total", EValueType::Boolean},
        {"b", EValueType::Int64},
    });

    auto result = YsonToRows({
        "result=%true;total=%false;b=1",
        "result=%true;total=%false;b=2",
        "result=%false;total=%true",
    }, resultSplit);

    Evaluate(
        "int64(cardinality(a)) between 490 and 510 as result,"
        "int64(cardinality(a)) between 990 and 1010 as total, b "
        "from [//t] group by b having min(a) > 400 with totals",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, Casts)
{
    auto split = MakeSplit({
        {"a", EValueType::Uint64},
        {"b", EValueType::Int64},
        {"c", EValueType::Double}
    });

    auto source = TSource{
        "a=3u;b=34",
        "c=1.23",
        "a=12u",
        "b=0;c=1.0",
        "a=5u",
    };

    auto resultSplit = MakeSplit({
        {"r1", EValueType::Int64},
        {"r2", EValueType::Double},
        {"r3", EValueType::Uint64},
    });

    auto result = YsonToRows({
        "r1=3;r2=34.0",
        "r3=1u",
        "r1=12",
        "r2=0.0;r3=1u",
        "r1=5",
    }, resultSplit);

    Evaluate("int64(a) as r1, double(b) as r2, uint64(c) as r3 from [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, UdfException)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
    });

    auto source = TSource{
        "a=-3",
    };

    auto resultSplit = MakeSplit({
        {"r", EValueType::Int64},
    });

    auto result = YsonToRows({
    }, resultSplit);

    EvaluateExpectingError("throw_if_negative_udf(a) from [//t]", split, source);
}

TEST_F(TQueryEvaluateTest, MakeMapSuccess)
{
    auto split = MakeSplit({
        {"v_any", EValueType::Any},
        {"v_null", EValueType::Any}
    });

    auto source = TSource{
        "v_any={hello=world}",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Any},
    });

    auto result = YsonToRows({
        "x={"
        "  k_int=1;"
        "  k_uint=2u;"
        "  k_bool=%true;"
        "  k_double=3.14;"
        "  k_string=abc;"
        "  k_any={hello=world};"
        "  k_null=#;"
        "}",
    }, resultSplit);

    Evaluate(
        "make_map("
        "  \"k_int\", 1, "
        "  \"k_uint\", 2u, "
        "  \"k_bool\", %true, "
        "  \"k_double\", 3.14, "
        "  \"k_string\", \"abc\", "
        "  \"k_any\", v_any, "
        "  \"k_null\", v_null"
        ") as x FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, MakeMapFailure)
{
    auto split = MakeSplit({
        {"a", EValueType::Any}
    });

    auto source = TSource{
        "a=1",
    };

    auto resultSplit = MakeSplit({
        {"x", EValueType::Any},
    });

    EvaluateExpectingError("make_map(\"a\") as x FROM [//t]", split, source);
    EvaluateExpectingError("make_map(1, 1) as x FROM [//t]", split, source);
}

TEST_F(TQueryEvaluateTest, MakeList)
{
    auto split = MakeSplit({{"v_any", EValueType::Any}, {"v_null", EValueType::Any}});
    auto source = TSource{"v_any={hello=world}"};

    auto resultSplit = MakeSplit({{"x", EValueType::Any}});
    auto result = YsonToRows({"x=[1;2u;%true;3.14;abc;{hello=world};#]"}, resultSplit);

    Evaluate("make_list(1, 2u, %true, 3.14, 'abc', v_any, v_null) as x FROM [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, DecimalExpr)
{
    auto split = MakeSplit({
        {"a", DecimalLogicalType(5, 2)}
    });
    auto source = TSource{
        "a=\"\\x80\\x00\\x2a\\x3a\"",
    };

    auto result = YsonToRows(source, split);

    Evaluate("a FROM [//t]", split, source, ResultMatcher(result, New<TTableSchema>(std::vector<TColumnSchema>{
        {"a", DecimalLogicalType(5, 2)}
    })));
}

TEST_F(TQueryEvaluateTest, TypeV1Propagation)
{
    auto split = MakeSplit({
        {"a", SimpleLogicalType(ESimpleLogicalValueType::Int32)}
    });
    auto source = TSource{
        "a=5",
    };

    auto result = YsonToRows(source, split);

    Evaluate("a FROM [//t]", split, source, ResultMatcher(result, New<TTableSchema>(std::vector<TColumnSchema>{
        {"a", SimpleLogicalType(ESimpleLogicalValueType::Int64)}
    })));
}

TEST_F(TQueryEvaluateTest, CoordinatedMaxGroupBy)
{
    auto split = MakeSplit({
        {"id", EValueType::Int64, ESortOrder::Ascending},
        {"revision", EValueType::Int64},
        {"person", EValueType::String},
    });
    std::vector<TSource> sources = {
        {
            "id=1; revision=2; person=\"britney\"",
            "id=2; revision=3; person=\"camilla\"",
            "id=3; revision=2; person=\"frida\"",
            "id=4; revision=3; person=\"evelyn\"",
        },
        {
            "id=5; revision=1; person=\"agnes\"",
            "id=6; revision=2; person=\"evelyn\"",
            "id=7; revision=1; person=\"daisy\"",
            "id=8; revision=2; person=\"camilla\"",
        },
        {
            "id=9; revision=1; person=\"daisy\"",
            "id=10; revision=3; person=\"camilla\"",
            "id=11; revision=1; person=\"frida\"",
            "id=12; revision=3; person=\"britney\"",
        },
    };

    auto resultSplit = MakeSplit({
        {"revision", EValueType::Int64},
        {"max_person", EValueType::String},
    });

    auto result = YsonToRows({
        "max_person=\"frida\"",
        "revision=1;max_person=\"frida\"",
        "revision=2;max_person=\"frida\"",
        "revision=3;max_person=\"evelyn\"",
    }, resultSplit);

    EvaluateCoordinatedGroupBy(
        "revision, max(person) as max_person FROM [//t] "
        "group by revision with totals order by revision limit 100",
        split,
        sources,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateTest, CoordinatedArgMaxGroupBy)
{
    auto split = MakeSplit({
        {"id", EValueType::Int64, ESortOrder::Ascending},
        {"revision", EValueType::Int64},
        {"person", EValueType::String},
        {"date", EValueType::Int64},
    });
    std::vector<TSource> source = {
        {
            "id=1; revision=1; person=\"daisy\"; date=4",
            "id=2; revision=2; person=\"britney\"; date=2",
        },
        {
            "id=3; revision=1; person=\"agnes\"; date=3",
            "id=4; revision=1; person=\"evelyn\"; date=5",
        },
        {
            "id=5; revision=2; person=\"daisy\"; date=1",
            "id=6; revision=2; person=\"agnes\"; date=6",
        },
    };

    {
        auto resultSplit = MakeSplit({
            {"revision", EValueType::Int64},
            {"argmax_person", EValueType::String},
        });

        auto result = YsonToRows({
            "argmax_person=\"agnes\"",
            "revision=1;argmax_person=\"evelyn\"",
            "revision=2;argmax_person=\"agnes\"",
        }, resultSplit);

        EvaluateCoordinatedGroupBy(
            "revision, argmax(person, date) as argmax_person FROM [//t] "
            "group by revision with totals order by revision limit 100",
            split,
            source,
            ResultMatcher(result));
    }
}

////////////////////////////////////////////////////////////////////////////////

struct TJoinColumns
{
    const char* Self = nullptr;
    const char* Foreign = nullptr;
};

struct TGroupColumns
{
    const char* X = nullptr;
    const char* Y = nullptr;
    const char* Z = nullptr;
};

struct TIntValue
    : public std::optional<int>
{
    using TBase = std::optional<int>;
    using TBase::TBase;

    void operator+=(const TIntValue& other)
    {
        if (!*this) {
            *this = other;
        } else if (other) {
            **this += *other;
        }
    }
};

bool operator<(const TIntValue& l, const TIntValue& r)
{
    return static_cast<const std::optional<int>&>(l) < static_cast<const std::optional<int>&>(r);
}

bool operator==(const TIntValue& l, const TIntValue& r)
{
    return static_cast<const std::optional<int>&>(l) == static_cast<const std::optional<int>&>(r);
}

[[maybe_unused]] void FormatValue(TStringBuilderBase* builder, const TIntValue& value, TStringBuf /*spec*/)
{
    if (value) {
        builder->AppendFormat("%v", *value);
    } else {
        builder->AppendChar('#');
    }
}

class TQueryEvaluateComplexTest
    : public TQueryEvaluateTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // left or inner
        TJoinColumns, // join equation
        TGroupColumns, // group key
        const char*>> // totals
{
protected:
    struct TPrimaryKey
    {
        TIntValue a, b, c;

        bool operator<(const TPrimaryKey& other) const
        {
            return std::tie(a, b, c) < std::tie(other.a, other.b, other.c);
        }

        bool operator==(const TPrimaryKey& other) const
        {
            return std::tie(a, b, c) == std::tie(other.a, other.b, other.c);
        }
    };

    struct TPrimaryValue
    {
        TIntValue v;
    };

    struct TPrimaryRow
        : public TPrimaryKey
        , public TPrimaryValue
    { };

    struct TSecondaryKey
    {
        TIntValue d, e;

        bool operator<(const TSecondaryKey& other) const
        {
            return std::tie(d, e) < std::tie(other.d, other.e);
        }

        bool operator==(const TSecondaryKey& other) const
        {
            return std::tie(d, e) == std::tie(other.d, other.e);
        }
    };

    struct TSecondaryValue
    {
        TIntValue w;
    };

    struct TSecondaryRow
        : public TSecondaryKey
        , public TSecondaryValue
    { };

    struct TGroupKey
    {
        TIntValue x, y, z;

        bool operator<(const TGroupKey& other) const
        {
            return std::tie(x, y, z) < std::tie(other.x, other.y, other.z);
        }

        bool operator==(const TGroupKey& other) const
        {
            return std::tie(x, y, z) == std::tie(other.x, other.y, other.z);
        }
    };

    struct TAggregates
    {
        TIntValue count, sumv, sumw;

        void operator+=(const TAggregates& other)
        {
            count += other.count;
            sumv += other.sumv;
            sumw += other.sumw;
        }
    };

    struct TResultRow
        : TGroupKey
        , TAggregates
    { };

    void DoTest(
        const std::vector<TPrimaryRow>& primaryTable,
        const std::vector<TSecondaryRow>& secondaryTable,
        size_t offset,
        size_t limit,
        TStringBuf joinType,
        TJoinColumns joinEq,
        TGroupColumns groupEq,
        TStringBuf groupTotals);
};

void TQueryEvaluateComplexTest::DoTest(
    const std::vector<TPrimaryRow>& primaryTable,
    const std::vector<TSecondaryRow>& secondaryTable,
    size_t offset,
    size_t limit,
    TStringBuf joinType,
    TJoinColumns joinEq,
    TGroupColumns groupEq,
    TStringBuf groupTotals)
{
    // Primary columns: (a, b, c) -> v
    // Secondary columns: (d, e) -> w
    // Group columns x, y, z

    if (groupTotals != "" && (groupEq.X == TStringBuf("0") || groupEq.Y == TStringBuf("0") || groupEq.Z == TStringBuf("0"))) {
        return;
    }

    auto queryString = Format(
        "x, y, z, sum(1) as count, sum(v) as sumv, sum(w) as sumw "
        "from [//t] %v join [//s] on (%v) = (%v) group by %v as x, %v as y, %v as z %v offset %v limit %v",
        joinType,
        joinEq.Self,
        joinEq.Foreign,
        groupEq.X,
        groupEq.Y,
        groupEq.Z,
        groupTotals,
        offset,
        limit);

    TStringBuf s1, s2;
    StringSplitter(joinEq.Self)
        .Split(',')
        .CollectInto(&s1, &s2);

    s1 = StripString(s1);
    s2 = StripString(s2);

    auto evaluate = [] (const TPrimaryRow& row, TStringBuf expr) -> TIntValue {
        if (expr == "a") {
            return row.a;
        }

        if (expr == "b") {
            return row.b;
        }

        if (expr == "c") {
            return row.c;
        }

        if (expr == "c % 3") {
            return row.c ? TIntValue(*row.c % 3) : std::nullopt;
        }

        if (expr == "(b * 10 + c) % 3") {
            return row.b && row.c ? TIntValue((*row.b * 10 + *row.c) % 3) : std::nullopt;
        }

        if (expr == "0") {
            return 0;
        }

        YT_ABORT();
    };

    std::map<TGroupKey, TAggregates> lookup;
    std::vector<TGroupKey> groupedKeys;

    bool isLeft = joinType == "left";

    TSecondaryRow nullRow;

    for (auto& primaryRow : primaryTable) {
        // Join.
        auto joinKey = TSecondaryKey{
            evaluate(primaryRow, s1),
            evaluate(primaryRow, s2)};

        auto [begin, end] = std::equal_range(
            secondaryTable.data(),
            secondaryTable.data() + secondaryTable.size(),
            joinKey);

        if (begin == end && isLeft) {
            begin = &nullRow;
            end = begin + 1;
        }

        for (auto it = begin; it != end; ++it) {
            auto groupKey = TGroupKey{
                evaluate(primaryRow, groupEq.X),
                evaluate(primaryRow, groupEq.Y),
                evaluate(primaryRow, groupEq.Z)};

            auto groupValue = TAggregates{1, primaryRow.v, it->w};

            bool limitReached = lookup.size() >= offset + limit;

            if (limitReached) {
                auto found = lookup.find(groupKey);

                if (found != lookup.end()) {
                    found->second += groupValue;
                }
            } else {
                auto [pos, inserted] = lookup.emplace(groupKey, groupValue);

                if (!inserted) {
                    pos->second += groupValue;
                } else {
                    groupedKeys.push_back(groupKey);
                }
            }
        }
    }

    TSplitMap splits;
    std::vector<TSource> sources(2);

    auto primarySplit = MakeSplit({
        {"a", EValueType::Int64, ESortOrder::Ascending},
        {"b", EValueType::Int64, ESortOrder::Ascending},
        {"c", EValueType::Int64, ESortOrder::Ascending},
        {"v", EValueType::Int64}
    });

    splits["//t"] = primarySplit;

    for (const auto& row : primaryTable) {
        sources[0].push_back(Format("a=%v;b=%v;c=%v;v=%v", row.a, row.b, row.c, row.v));
    }

    auto secondarySplit = MakeSplit({
        {"d", EValueType::Int64, ESortOrder::Ascending},
        {"e", EValueType::Int64, ESortOrder::Ascending},
        {"w", EValueType::Int64}
    });

    splits["//s"] = secondarySplit;

    for (const auto& row : secondaryTable) {
        sources[1].push_back(Format("d=%v;e=%v;w=%v", row.d, row.e, row.w));
    }

    auto resultSplit = MakeSplit({
        {"x", EValueType::Int64},
        {"y", EValueType::Int64},
        {"z", EValueType::Int64},
        {"count", EValueType::Int64},
        {"sumv", EValueType::Int64},
        {"sumw", EValueType::Int64},
    });

    std::vector<TResultRow> resultData;
    TAggregates totals;

    for (size_t index = offset; index < std::min(offset + limit, groupedKeys.size()); ++index) {
        auto groupKey = groupedKeys[index];
        auto groupValue = lookup[groupKey];

        resultData.push_back(TResultRow{
            {groupKey.x, groupKey.y, groupKey.z},
            {groupValue.count, groupValue.sumv, groupValue.sumw}});

        totals += groupValue;
    }

    std::vector<TOwningRow> result;

    for (const auto& row : resultData) {
        auto resultRow = Format(
            "x=%v;y=%v;z=%v;count=%v;sumv=%v;sumw=%v",
            row.x,
            row.y,
            row.z,
            row.count,
            row.sumv,
            row.sumw);

        result.push_back(YsonToRow(resultRow, resultSplit, true));
    }

    if (groupTotals == "with totals" && !resultData.empty()) {
        auto rowString = Format(
            "count=%v;sumv=%v;sumw=%v",
            totals.count,
            totals.sumv,
            totals.sumw);
        result.push_back(YsonToRow(rowString, resultSplit, true));
    }

    auto resultMatcher = [&] (TRange<TRow> actualResult, const TTableSchema& /*tableSchema*/) {
        EXPECT_EQ(result.size(), actualResult.Size());

        bool print = false;

        for (int i = 0; i < std::ssize(result); ++i) {
            print |= actualResult[i] != result[i];
            EXPECT_EQ(actualResult[i], result[i]);
        }
        if (print) {
            Cout << "expectedResult:" << Endl;
            for (int i = 0; i < std::ssize(result); ++i) {
                Cout << ToString(result[i]) << Endl;
            }

            Cout << "actualResult:" << Endl;
            for (int i = 0; i < std::ssize(actualResult); ++i) {
                Cout << ToString(actualResult[i]) << Endl;
            }

            Cout << "primary:" << Endl;
            for (const auto& row : primaryTable) {
                Cout << Format("{%v, %v, %v, %v},", row.a, row.b, row.c, row.v) << Endl;
            }

            Cout << "secondary:" << Endl;
            for (const auto& row : secondaryTable) {
                Cout << Format("{%v, %v, %v},", row.d, row.e, row.w) << Endl;
            }
        }
    };

    auto query = Evaluate(queryString, splits, sources, resultMatcher);
    EXPECT_EQ(query->ScanOrder, EScanOrder::Ordered);
}

TEST_P(TQueryEvaluateComplexTest, All)
{
    int M = 7;

    const auto& param = GetParam();

    TStringBuf joinType = std::get<0>(param);
    TJoinColumns joinEq = std::get<1>(param);
    TGroupColumns groupEq = std::get<2>(param);
    TStringBuf groupTotals = std::get<3>(param);

    for (size_t repeat = 0; repeat < 10; ++repeat) {
        std::vector<TPrimaryRow> primaryTable;
        std::vector<TSecondaryRow> secondaryTable;

        for (int i = 0; i < M * M * M; ++i) {
            if (rand() % 7 == 0) {
                continue;
            }
            primaryTable.push_back({{i / (M * M), i % (M * M) / M, i % M}, {i}});
        }

        for (int i = 0; i < M * M; ++i) {
            if (rand() % 7 == 0) {
                continue;
            }
            secondaryTable.push_back({{i / M, i % M}, {i}});
        }

        auto shareSize = primaryTable.size() / 3;
        auto offset = rand() % shareSize;
        auto limit = rand() % shareSize + 1;

        DoTest(primaryTable, secondaryTable, offset, limit, joinType, joinEq, groupEq, groupTotals);
    }
}

INSTANTIATE_TEST_SUITE_P(1, TQueryEvaluateComplexTest,
    ::testing::Combine(
        ::testing::ValuesIn({
            "",
            "left",
        }), // join type
        ::testing::ValuesIn({
            TJoinColumns{"a, b", "d, e"},
            TJoinColumns{"b, c", "d, e"},
            TJoinColumns{"a, c", "d, e"},
            TJoinColumns{"c, a", "d, e"},
        }), // join equation
        ::testing::ValuesIn({
            TGroupColumns{"a", "0", "0"},
            TGroupColumns{"a", "b", "0"},
            TGroupColumns{"a", "b", "c"},
            TGroupColumns{"a", "b", "c % 3"},
            TGroupColumns{"a", "(b * 10 + c) % 3", "0"}
        }), // group by
        ::testing::ValuesIn({
            "",
            "with totals",
        })));

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryEvaluateTest, QuotedColumnNames)
{
    {
        auto split = MakeSplit({{"column ]]] \n \t \x42 \u2019 ` ", EValueType::Int64}});
        auto source = TSource{
            R"("column ]]] \n \t \x42 \u2019 ` "=4)",
            R"("column ]]] \n \t \x42 \u2019 ` "=10)",
        };

        auto result = YsonToRows(source, split);

        Evaluate("`column ]]] \\n \\t \\x42 \\u2019 \\` ` FROM `//t`", split, source, ResultMatcher(result));
    }

    {
        auto split = MakeSplit({{"where", EValueType::Int64}});
        auto source = TSource{
            R"("where"=4)",
            R"("where"=10)",
        };

        auto result = YsonToRows(source, split);

        Evaluate("`where` FROM `//t`", split, source, ResultMatcher(result));
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryEvaluateTest, SelectKeyword)
{
    {
        auto split = MakeSplit({{"a", EValueType::Int64}});
        auto source = TSource{
            R"("a"=4)",
            R"("a"=10)",
        };

        auto result = YsonToRows(source, split);

        Evaluate("select a from [//t]", split, source, ResultMatcher(result));
        Evaluate("SELECT a FROM [//t]", split, source, ResultMatcher(result));
    }

    {
        auto split = MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::String}, });
        auto source = TSource{
            R"(a=4;b=four)",
            R"(a=10;b=ten)",
        };

        auto result = YsonToRows(source, split);

        Evaluate("select a, b from [//t]", split, source, ResultMatcher(result));
        Evaluate("SELECT a, b FROM [//t]", split, source, ResultMatcher(result));
        Evaluate("select * from [//t]", split, source, ResultMatcher(result));
        Evaluate("SELECT * FROM [//t]", split, source, ResultMatcher(result));
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryEvaluateTest, UnaryNullOperations)
{
    auto split = MakeSplit({ {"a", EValueType::Int64}, });

    auto source = TSource{ "a=4", "a=10" };

    auto result = YsonToRows({ "a=4", "a=10" }, split);

    Evaluate("* from [//t] where a != (-#)", split, source, ResultMatcher(result));
    Evaluate("* from [//t] where a != ~#", split, source, ResultMatcher(result));
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryEvaluateTest, DataWeightRead)
{
    auto split = MakeSplit({{"a", EValueType::Int64},  {"b", EValueType::Boolean},  {"c", EValueType::String}});

    auto source = TSource{"a=4;b=%true;c=abc", "a=10;b=%false;c=defg"};

    auto result = YsonToRows(source, split);

    auto queryStatistics = EvaluateWithQueryStatistics("* from [//t]", split, source, ResultMatcher(result)).second;

    i64 rowWeight = 1;
    i64 int64Weight = sizeof(i64);
    i64 booleanWeight = 1;
    i64 firstStringWeight = 3;
    i64 secondStringWeight = 4;

    i64 firstRowWeight = rowWeight + int64Weight + booleanWeight + firstStringWeight;
    i64 secondRowWeight = rowWeight + int64Weight + booleanWeight + secondStringWeight;
    i64 expectedWeight = firstRowWeight + secondRowWeight;

    EXPECT_EQ(queryStatistics.DataWeightRead.GetTotal(), expectedWeight);
}

////////////////////////////////////////////////////////////////////////////////

class TQueryEvaluatePlaceholdersTest
    : public TQueryEvaluateTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // query
        const char*, // placeholders
        std::vector<TOwningRow>>> // result
{ };

TEST_P(TQueryEvaluatePlaceholdersTest, Simple)
{
    auto split = MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::Int64}, });
    auto source = TSource{
        R"(a=1;b=2)",
        R"(a=3;b=4)",
        R"(a=5;b=6)",
        R"(a=7;b=8)",
    };

    const auto& args = GetParam();
    const auto& query = std::get<0>(args);
    const auto& placeholders = TYsonStringBuf(std::get<1>(args));
    const auto& result = std::get<2>(args);

    Evaluate(query, split, source, ResultMatcher(result), {.PlaceholderValues = placeholders});
}

INSTANTIATE_TEST_SUITE_P(
    QueryEvaluatePlaceholdersTest,
    TQueryEvaluatePlaceholdersTest,
    ::testing::Values(
        std::tuple(
            "a from [//t] where (a, b) = {tuple}",
            "{tuple=[3;4]}",
            YsonToRows({"a=3"}, MakeSplit({{"a", EValueType::Int64}}))),
        std::tuple(
            "a from [//t] where (a, b) > ({a}, {b})",
            "{a=5;b=5}",
            YsonToRows({"a=5", "a=7"}, MakeSplit({{"a", EValueType::Int64}}))),
        std::tuple(
            "a from [//t] where a in {tuple}",
            "{tuple=[1;7]}",
            YsonToRows({"a=1", "a=7"}, MakeSplit({{"a", EValueType::Int64}}))),
        std::tuple(
            "concat({prefix}, numeric_to_string(a)) as c from [//t] where a = {a}",
            "{prefix=p;a=1}",
            YsonToRows({R"(c="p1")"}, MakeSplit({{"c", EValueType::String}}))),
        std::tuple(
            "concat({prefix}, numeric_to_string(a)) as c from [//t] where a = {a}",
            R"({prefix="{a}";a=1})",
            YsonToRows({R"(c="{a}1")"}, MakeSplit({{"c", EValueType::String}}))),
        std::tuple(
            "transform(b, {from}, ({first_to}, {second_to})) as c from [//t] where a = {a}",
            "{from=[2;4];first_to=42;second_to=-5;a=1}",
            YsonToRows({"c=42"}, MakeSplit({{"c", EValueType::Int64}})))));

TEST_F(TQueryEvaluatePlaceholdersTest, Complex)
{
    {
        auto split = MakeSplit({{"a", EValueType::String}, {"b", EValueType::String}, });
        auto source = TSource{ R"(a="1";b="2")", };
        auto result = std::vector<TOwningRow>{};
        Evaluate("b from [//t] where a = {a}", split, source, ResultMatcher(result), {
            .PlaceholderValues = TYsonStringBuf("{a=\"42\\\" or \\\"1\\\" = \\\"1\"}"sv),
        });
    }

    {
        auto split = MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::Int64}, });
        auto source = TSource{
            R"(a=1;b=2)",
            R"(a=3;b=4)",
            R"(a=5;b=6)",
            R"(a=7;b=8)",
        };

        EXPECT_THROW_THAT(
            Evaluate("b from [//t] where a = {a}", split, source, AnyMatcher, {
                .PlaceholderValues = TYsonStringBuf{"{a=\"42 or 1 = 1\"}"sv},
            }),
            HasSubstr("Type mismatch in expression"));
    }

    SUCCEED();
}

class TQueryEvaluatePlaceholdersWithIncorrectSyntaxTest
    : public TQueryPrepareTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // query
        const char*, // placeholders
        const char*>> // error message
{ };

TEST_P(TQueryEvaluatePlaceholdersWithIncorrectSyntaxTest, Simple)
{
    const auto& args = GetParam();
    const auto& query = std::get<0>(args);
    const auto& placeholders = TYsonStringBuf(std::get<1>(args));
    const auto& errorMessage = std::get<2>(args);

    ExpectPrepareThrowsWithDiagnostics(
        query,
        HasSubstr(errorMessage),
        placeholders);
}

INSTANTIATE_TEST_SUITE_P(
    QueryEvaluatePlaceholdersWithIncorrectSyntaxTest,
    TQueryEvaluatePlaceholdersWithIncorrectSyntaxTest,
    ::testing::Values(
        std::tuple(
            "a from [//t] where a = {a}",
            "{}",
            "Placeholder was not found"),
        std::tuple(
            "a from [//t] where a = {a}",
            "{a=}",
            "Error occurred while parsing YSON"),
        std::tuple(
            "a from [//t] where a = {a}",
            "{a=<attribute=attribute>42}",
            "Incorrect placeholder map: values should be plain types or lists"),
        std::tuple(
            "a from [//t] where a = {a}",
            "{a=[<attribute=attribute>42]}",
            "Attributes inside YSON placeholder are not allowed"),
        std::tuple(
            "a from [//t] where a = {a}",
            "{a={b=42}}",
            "Incorrect placeholder map: values should be plain types or lists"),
        std::tuple(
            "a from [//t] where a = {a}",
            "{a=[{b=42}]}",
            "Maps inside YSON placeholder are not allowed"),
        std::tuple(
            "a from [//t] where a = {a}",
            "{a={b=42}}",
            "Incorrect placeholder map: values should be plain types or lists"),
        std::tuple(
            "a from [//t] where a = {a}",
            "[42;]",
            "Incorrect placeholder argument: YSON map expected"),
        std::tuple(
            "a from [//t] where a = {a} incorrect query",
            "{a=42}",
            "{a}  >>>>> incorrect <<<<<  query"),
        std::tuple(
            "a from [//t] where a = {}",
            "{}",
            "Unexpected end of query text"),
        std::tuple(
            "a from [//t] where a = {{a}}",
            "{}",
            "Unexpected end of query text"),
        std::tuple(
            "a from {t} where a = {a}",
            "{t=table_name;a=42}",
            "from  >>>>> {t} <<<<<  where"),
        std::tuple(
            "a from [//T] where a = {a} {b}",
            "{b=b;a=42}",
            "{a}  >>>>> {b} <<<<<")));

////////////////////////////////////////////////////////////////////////////////

class TQueryEvaluateYsonLengthTest
    : public TQueryEvaluateTest
{ };

TEST_F(TQueryEvaluateYsonLengthTest, Simple)
{
    auto split = MakeSplit({{"any", EValueType::Any},});
    auto source = TSource{
        "any={}",
        "any=[]",
        "any={a={b=c}}",
        "any=[#]",
        "any={a=[1;2;3;4]}",
        "any={a=[<attribute=attribute>42]}",
        "any=<attribute=<attribute=attribute>attribute>{a=[42]}",
        "any={a=[<attribute=[1;2;<attribute=attribute>{}]>42]}",
        "any={a={b=c};d=e}",
        "any={a=a;b=b;c={d={e=f}}}",
        "any=[1;2;3]",
        "any=[[];[];[1;2;<attribute=attribute>3]]",
        "any={a={b=c};d=e;f=<attribute=attribute>{}}",
        "any=#",
        "any=<attribute=attribute>#",
    };

    auto result = YsonToRows({
        "length=0",
        "length=0",
        "length=1",
        "length=1",
        "length=1",
        "length=1",
        "length=1",
        "length=1",
        "length=2",
        "length=3",
        "length=3",
        "length=3",
        "length=3",
        "length=#",
        "length=#",
    }, MakeSplit({{"length", EValueType::Int64},}));

    Evaluate("yson_length(any) as length from [//t]", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateYsonLengthTest, GetAny)
{
    auto split = MakeSplit({{"any", EValueType::Any},});
    auto source = TSource{
        "any={a=[1;2;3;4]}",
        "any=#",
    };

    auto result = YsonToRows({
        "length=4",
        "length=#",
    }, MakeSplit({{"length", EValueType::Int64},}));

    Evaluate("yson_length(get_any(any, '/a')) as length from [//t]", split, source, ResultMatcher(result));
}

class TQueryYsonLengthWithIncorrectSyntaxTest
    : public TQueryEvaluateTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // row
        const char*>> // error message
{ };

TEST_P(TQueryYsonLengthWithIncorrectSyntaxTest, Simple)
{
    const auto& args = GetParam();
    const auto& row = std::get<0>(args);
    const auto& errorMessage = std::get<1>(args);

    auto split = MakeSplit({{"any", EValueType::Any},});
    auto source = TSource{row,};

    EvaluateExpectingError("yson_length(any) as length from [//t]", split, source, /*evaluateOptions*/ {}, errorMessage);
}

INSTANTIATE_TEST_SUITE_P(
    QueryYsonLengthWithIncorrectSyntaxTest,
    TQueryYsonLengthWithIncorrectSyntaxTest,
    ::testing::Values(
        std::tuple("any=1", "YSON List or Map expected, but got Int64"),
        std::tuple("any=<attribute=attribute>abc", "YSON List or Map expected, but got String"),
        std::tuple("any=<attribute=attribute>", "Unexpected \"finish\""),
        std::tuple("any={", "Unexpected \"finish\""),
        std::tuple("any=}", "Error occurred while parsing YSON"),
        /* Balancing curly bracket to fix text editor navigation { */
        std::tuple("any={a=}", "Unexpected \"}\""),
        std::tuple("any={<attribute=attribute>}", "Unexpected \"<\""),
        std::tuple("any=[<attribute=attribute>]", "Unexpected \"]\""),
        std::tuple("any={a={b={}}", "Unexpected \"finish\""),
        std::tuple("any={[}", "Unexpected \"[\""),
        std::tuple("any={]", "Unexpected \"]\""),
        std::tuple("any=[}", "Unexpected \"}\""),
        std::tuple("any=[];[]", "Error occurred while parsing YSON")));

////////////////////////////////////////////////////////////////////////////////

std::string BuildCaseQuery(int whenThenCount, bool withOperand, bool withDefault)
{
    TStringBuilder queryBuilder;
    queryBuilder.AppendString(withOperand ? "select case a" : "select case");
    for (int index = 0; index < whenThenCount; ++index) {
        queryBuilder.AppendString(withOperand ? " when " : " when a = ");
        queryBuilder.AppendFormat("%v then %v", index, index);
    }
    if (withDefault) {
        queryBuilder.AppendString(" else -1");
    }
    queryBuilder.AppendString(" end as m from [//t]");
    return queryBuilder.Flush();
}

class TQueryPrepareCaseTest
    : public TQueryPrepareTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // query
        const char*>> // error message
{ };

TEST_P(TQueryPrepareCaseTest, Simple)
{
    const auto& args = GetParam();
    const auto& query = std::get<0>(args);
    const auto& errorMessage = std::get<1>(args);

    ExpectPrepareThrowsWithDiagnostics(
        query,
        HasSubstr(errorMessage));
}

TEST_F(TQueryPrepareCaseTest, WhenThenCountLimit)
{
    constexpr int WhenThenCount = 20'001;

    for (bool withOperand : {false, true}) {
        for (bool withDefault : {false, true}) {
            SCOPED_TRACE(Format("WithOperand: %v, WithDefault: %v", withOperand, withDefault));

            EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
                .WillOnce(Return(MakeFuture(MakeSplit({{"a", EValueType::Int64}}))));

            ExpectPrepareThrowsWithDiagnostics(
                BuildCaseQuery(WhenThenCount, withOperand, withDefault),
                HasSubstr("Maximum WHEN/THEN expression count exceeded"));
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    TQueryPrepareCaseTest,
    TQueryPrepareCaseTest,
    ::testing::Values(
        std::tuple(
            "case x when < 2 then x end as m from [//t]",
            "Error while parsing query"),
        std::tuple(
            "case x else 1 end as m from [//t]",
            "Error while parsing query"),
        std::tuple(
            "case x end as m from [//t]",
            "Error while parsing query"),
        std::tuple(
            "case end as m from [//t]",
            "Error while parsing query"),
        std::tuple(
            "case else 1 end as m from [//t]",
            "Error while parsing query")));

class TQueryEvaluateCaseTest
    : public TQueryEvaluateTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // query
        std::vector<TOwningRow>>> // result
{ };

TEST_P(TQueryEvaluateCaseTest, Simple)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Int64},
    });

    auto source = TSource{
        "a=1;b=9",
        "a=2;b=8",
        "a=3;b=7",
        "a=4;b=6",
        "a=5;b=5",
        "a=6;b=4",
        "a=7;b=3",
        "a=8;b=2",
        "a=9;b=1",
    };

    const auto& args = GetParam();
    const auto& query = std::get<0>(args);
    const auto& result = std::get<1>(args);

    Evaluate(query, split, source, ResultMatcher(result));
}

INSTANTIATE_TEST_SUITE_P(
    TQueryEvaluateCaseTest,
    TQueryEvaluateCaseTest,
    ::testing::Values(
        std::tuple(
            "case when a < b then a else b end as m from [//t]",
            YsonToRows(
                {"m=1", "m=2", "m=3", "m=4", "m=5", "m=4", "m=3", "m=2", "m=1",},
                MakeSplit({{"m", EValueType::Int64},}))),
        std::tuple(
            "case when a in (2, 4) then 'a' else 'b' end as n from [//t] limit 4",
            YsonToRows(
                {"n=b", "n=a", "n=b", "n=a",},
                MakeSplit({{"n", EValueType::String},}))),
        std::tuple(
            "case a when # then 'a' end as o from [//t]",
            YsonToRows(
                {"o=#", "o=#", "o=#", "o=#", "o=#", "o=#", "o=#", "o=#", "o=#",},
                MakeSplit({{"o", EValueType::String},}))),
        std::tuple(
            "a, case when a = 1 then 'a' when a = 5 then 'b' else 'c' end as m from [//t]",
            YsonToRows(
                {"a=1;m=a", "a=2;m=c", "a=3;m=c", "a=4;m=c", "a=5;m=b", "a=6;m=c", "a=7;m=c", "a=8;m=c", "a=9;m=c",},
                MakeSplit({{"a", EValueType::Int64}, {"m", EValueType::String},}))),
        std::tuple(
            "a, case a when 1 then 'a' when 5 then 'b' else 'c' end as m from [//t]",
            YsonToRows(
                {"a=1;m=a", "a=2;m=c", "a=3;m=c", "a=4;m=c", "a=5;m=b", "a=6;m=c", "a=7;m=c", "a=8;m=c", "a=9;m=c",},
                MakeSplit({{"a", EValueType::Int64}, {"m", EValueType::String},}))),
        std::tuple(
            R"(a, case
                when a = b - 2 then 'b - 2'
                when a = b     then 'b'
                when a = b + 2 then 'b + 2'
                else                'a'
            end as m from [//t])",
            YsonToRows(
                {"a=1;m=a", "a=2;m=a", "a=3;m=a", "a=4;m=\"b - 2\"", "a=5;m=b", "a=6;m=\"b + 2\"", "a=7;m=a", "a=8;m=a", "a=9;m=a",},
                MakeSplit({{"a", EValueType::Int64}, {"m", EValueType::String},}))),
        std::tuple(
            R"(a, case a
                when b - 2 then 'b - 2'
                when b     then 'b'
                when b + 2 then 'b + 2'
                else            'a'
            end as m from [//t])",
            YsonToRows(
                {"a=1;m=a", "a=2;m=a", "a=3;m=a", "a=4;m=\"b - 2\"", "a=5;m=b", "a=6;m=\"b + 2\"", "a=7;m=a", "a=8;m=a", "a=9;m=a",},
                MakeSplit({{"a", EValueType::Int64}, {"m", EValueType::String},}))),
        std::tuple(
            R"(case
                when a < b then 111
                when a = b then 222
                when a = b then 444
                when a > b then 333
                else            555
            end as p from [//t])",
            YsonToRows(
                {"p=111", "p=111", "p=111", "p=111", "p=222", "p=333", "p=333", "p=333", "p=333",},
                MakeSplit({{"p", EValueType::Int64},})))));

TEST_F(TQueryEvaluateCaseTest, LongWhenThenList)
{
    constexpr int WhenThenCount = 20'000;

    auto split = MakeSplit({
        {"a", EValueType::Int64},
    });
    auto source = TSource{
        "a=0",
        Format("a=%v", WhenThenCount / 2),
        Format("a=%v", WhenThenCount - 1),
        Format("a=%v", WhenThenCount),
        "a=#",
    };

    for (bool withOperand : {false, true}) {
        for (bool withDefault : {false, true}) {
            SCOPED_TRACE(Format("WithOperand: %v, WithDefault: %v", withOperand, withDefault));

            auto result = YsonToRows(TSource{
                "m=0",
                Format("m=%v", WhenThenCount / 2),
                Format("m=%v", WhenThenCount - 1),
                withDefault ? "m=-1" : "m=#",
                withDefault ? "m=-1" : "m=#",
            }, MakeSplit({{"m", EValueType::Int64}}));

            EvaluateOnlyViaNativeExecutionBackend(
                BuildCaseQuery(WhenThenCount, withOperand, withDefault),
                split,
                source,
                ResultMatcher(result));
        }
    }
}

TEST_F(TQueryEvaluateCaseTest, ConstantConditions)
{
    auto split = MakeSplit({{"a", EValueType::Int64}});
    auto source = TSource{"a=0", "a=1"};
    auto resultSplit = MakeSplit({{"m", EValueType::Int64}});

    Evaluate(R"(
        select case
            when false then 1 / a
            when a = 0 then 10
            when true then 20
            when 1 / (a - a) = 0 then 30
            else 1 / (a - a)
        end as m from [//t]
    )", split, source, ResultMatcher(YsonToRows(TSource{"m=10", "m=20"}, resultSplit)));

    Evaluate(
        "case when false then a end as m from [//t]",
        split,
        source,
        ResultMatcher(YsonToRows(TSource{"m=#", "m=#"}, resultSplit)));
}

TEST_F(TQueryEvaluateCaseTest, ResultTypes)
{
    auto split = MakeSplit({
        {"k", EValueType::Int64},
        {"b", EValueType::Boolean},
        {"d", EValueType::Double},
        {"s", EValueType::String},
        {"u", EValueType::Uint64},
    });
    auto source = TSource{
        "k=0;b=%false;d=1.5;s=foo;u=10u",
        "k=1;b=%false;d=2.5;s=bar;u=20u",
        "k=2;b=%true;d=3.5;s=baz;u=30u",
        "k=1;b=#;d=#;s=#;u=#",
    };
    auto result = YsonToRows(TSource{
        "b=%true;d=1.25;s=literal;u=1u",
        "b=%false;d=2.5;s=bar;u=20u",
        "b=#;d=#;s=#;u=#",
        "b=#;d=#;s=#;u=#",
    }, MakeSplit({
        {"b", EValueType::Boolean},
        {"d", EValueType::Double},
        {"s", EValueType::String},
        {"u", EValueType::Uint64},
    }));

    Evaluate(R"(
        select
            case k when 0 then true when 1 then b end as b,
            case k when 0 then 1.25 when 1 then d end as d,
            case k when 0 then 'literal' when 1 then s end as s,
            case k when 0 then 1u when 1 then u end as u
        from [//t]
    )", split, source, ResultMatcher(result));
}

TEST_F(TQueryEvaluateCaseTest, Lazy)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
    });

    auto source = TSource{
        "a=0",
        "a=3",
        "a=1",
    };

    {
        auto result = YsonToRows(TSource{
            "m=aaa",
            "m=bbb",
            "m=ccc",
        }, MakeSplit({{"m", EValueType::String},}));

        Evaluate(R"(
            select case
                when a = 0    then 'aaa'
                when 15/a = 5 then 'bbb'
                else               'ccc'
            end as m from [//t]
        )", split, source, ResultMatcher(result));
    }

    {
        auto result = YsonToRows(TSource{
            "m=#",
            "m=5",
            "m=15",
        }, MakeSplit({{"m", EValueType::Int64}}));

        Evaluate(R"(
            select case
                when boolean(#) then 0
                when a = 0      then int64(#)
                when a > 0      then 15 / a
                else            -15 / a
            end as m from [//t]
        )", split, source, ResultMatcher(result));
    }

    {
        auto result = YsonToRows(TSource{
            "m=a",
            "m=b",
            "m=c",
        }, MakeSplit({{"m", EValueType::String},}));

        Evaluate(R"(
            select case a * a
                when 2 - 2     then 'a'
                when (1+1+1)*a then 'b'
                when a * a     then 'c'
                else                numeric_to_string(1/a)
            end as m from [//t]
        )", split, source, ResultMatcher(result));
    }

    {
        auto result = YsonToRows(TSource{
            "m=a",
            "m=b",
            "m=c",
        }, MakeSplit({{"m", EValueType::String},}));

        Evaluate(R"(
            select case a * a
                when 2 - 2     then 'a'
                when (1+1+1)*a then 'b'
                when a * a     then 'c'
                else                numeric_to_string(1/a)
            end as m from [//t]
        )", split, source, ResultMatcher(result));
    }
}

TEST_F(TQueryEvaluateCaseTest, Complex)
{
    auto split = MakeSplit({
        {"a", EValueType::String},
        {"b", EValueType::String},
    });

    auto source = TSource{
        "a=a;b=d",
        "a=b;b=e",
        "a=c;b=f",
    };

    {
        auto result = YsonToRows(TSource{
            "m=ad",
            "m=be",
            "m=cf",
        }, MakeSplit({{"m", EValueType::String},}));

        Evaluate(R"(
            select case a
                when 'a' then
                    case b
                        when 'd' then concat(a, b)
                        when 'e' then 'o'
                        when 'f' then 'p'
                    end
                when 'b' then
                    case b
                        when 'd' then 'q'
                        when 'e' then concat(a, b)
                        when 'f' then 'r'
                    end
                when 'c' then
                    case b
                        when 'd' then 's'
                        when 'e' then 't'
                        when 'f' then concat(a, b)
                    end
            end as m from [//t]
        )", split, source, ResultMatcher(result));
    }

    {
        auto result = YsonToRows(TSource{
            "m=ccc",
            "m=bbb",
            "m=aaa",
        }, MakeSplit({{"m", EValueType::String}}));

        Evaluate(R"(
            select
                lower(case a
                    when 'a' then 'AAA'
                    when 'b' then 'BBB'
                    when 'c' then 'CCC'
                end) as m
            from [//t]
            order by
                case a
                    when 'a' then 1
                    when 'b' then 2
                    when 'c' then 3
                end desc
            limit 3
        )", split, source, ResultMatcher(result));
    }
}

class TQueryEvaluateCaseWithIncorrectSemanticsTest
    : public TQueryEvaluateTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // query
        const char*>> // error message
{ };

INSTANTIATE_TEST_SUITE_P(
    TQueryEvaluateCaseWithIncorrectSemanticsTest,
    TQueryEvaluateCaseWithIncorrectSemanticsTest,
    ::testing::Values(
        std::tuple(
            "case a when 'str' then a end as m from [//t]",
            "Types mismatch in CASE WHEN expression"),
        std::tuple(
            "case a when a > 2 then a end as m from [//t]",
            "Types mismatch in CASE WHEN expression"),
        std::tuple(
            "case when (a < b, 2) then a end as m from [//t]",
            "Expression inside CASE WHEN should be scalar"),
        std::tuple(
            "case when a then a end as m from [//t]",
            "Types mismatch in CASE WHEN expression"),
        std::tuple(
            "case a when 2 then (1, 2) end as m from [//t]",
            "Expression inside CASE THEN should be scalar"),
        std::tuple(
            "case when a > 1 then (1, 2) end as m from [//t]",
            "Expression inside CASE THEN should be scalar"),
        std::tuple(
            "case a when 1 then 1 when 2 then '2' end as m from [//t]",
            "Types mismatch in CASE THEN/ELSE expression"),
        std::tuple(
            "case when a > 2 then 1 when a > 1 then '2' end as m from [//t]",
            "Types mismatch in CASE THEN/ELSE expression"),
        std::tuple(
            "case a when 1 then 1 else (1,2,3) end as m from [//t]",
            "Expression inside CASE ELSE should be scalar"),
        std::tuple(
            "case a when 1 then 1 else '2' end as m from [//t]",
            "Types mismatch in CASE THEN/ELSE expression"),
        std::tuple(
            "case when a > 1 then 1 else '2' end as m from [//t]",
            "Types mismatch in CASE THEN/ELSE expression")));

TEST_P(TQueryEvaluateCaseWithIncorrectSemanticsTest, Simple)
{
    auto split = MakeSplit({{"a", EValueType::Int64},});
    auto source = TSource{};

    const auto& args = GetParam();
    const auto& query = std::get<0>(args);
    const auto& errorMessage = std::get<1>(args);

    EXPECT_THROW_THAT(
        Evaluate(query, split, source, AnyMatcher),
        HasSubstr(errorMessage));

    SUCCEED();
}

////////////////////////////////////////////////////////////////////////////////

class TQueryEvaluateLikeTest
    : public TQueryEvaluateTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // query
        std::vector<TOwningRow>>> // result
{ };

TEST_P(TQueryEvaluateLikeTest, Simple)
{
    auto split = MakeSplit({{"a", EValueType::String},});

    auto source = TSource{
        R"(a="--- ---")",
        R"(a="--- abc ---")",
        R"(a="abc")",
        R"(a="--- Abc ---")",
        R"(a="--- --- Ab ---")",
    };

    const auto& args = GetParam();
    const auto& query = std::get<0>(args);
    const auto& result = std::get<1>(args);

    Evaluate(query, split, source, ResultMatcher(result));
}

INSTANTIATE_TEST_SUITE_P(
    QueryEvaluateLikeTest,
    TQueryEvaluateLikeTest,
    ::testing::Values(
        std::tuple(
            "a from [//t] where a like '%abc%'",
            YsonToRows({R"(a="--- abc ---")", R"(a="abc")",}, MakeSplit({{"a", EValueType::String}}))),
        std::tuple(
            "a from [//t] where a like '%Abc%'",
            YsonToRows({R"(a="--- Abc ---")",}, MakeSplit({{"a", EValueType::String}}))),
        std::tuple(
            "a from [//t] where a not like '%abc%'",
            YsonToRows({
                R"(a="--- ---")",
                R"(a="--- Abc ---")",
                R"(a="--- --- Ab ---")",
            }, MakeSplit({{"a", EValueType::String}}))),
        std::tuple(
            "a from [//t] where a ilike '%abc%'",
            YsonToRows({
                R"(a="--- abc ---")",
                R"(a="abc")",
                R"(a="--- Abc ---")",
            }, MakeSplit({{"a", EValueType::String}}))),
        std::tuple(
            "a from [//t] where a ilike '%_bc%'",
            YsonToRows({
                R"(a="--- abc ---")",
                R"(a="abc")",
                R"(a="--- Abc ---")",
            }, MakeSplit({{"a", EValueType::String}}))),
        std::tuple(
            "a from [//t] where a rlike '.*[aA]bc.*'",
            YsonToRows({
                R"(a="--- abc ---")",
                R"(a="abc")",
                R"(a="--- Abc ---")",
            }, MakeSplit({{"a", EValueType::String},}))),
        std::tuple(
            "a like # from [//t] limit 1",
            YsonToRows({R"(a=#)",}, MakeSplit({{"a", EValueType::String},}))),
        std::tuple(
            "# like a from [//t] limit 1",
            YsonToRows({R"(a=#)",}, MakeSplit({{"a", EValueType::String},}))),
        std::tuple(
            "a like a escape # from [//t] limit 1",
            YsonToRows({R"(a=#)",}, MakeSplit({{"a", EValueType::String},})))
));

TEST_F(TQueryEvaluateLikeTest, Complex)
{
    auto split = MakeSplit({{"pattern", EValueType::String}, {"escape_character", EValueType::String}, });
    auto source = TSource{
        R"(pattern="abc";escape_character="_")",
        R"(pattern="a_c";escape_character="b")",
        R"(pattern="abbc";escape_character="b")",
        R"(pattern="_a_b_c";escape_character="_")",
        R"(pattern="%";escape_character="_")",

        R"(pattern="";escape_character="_")",
        R"(pattern="a_%c";escape_character="_")",

        R"(pattern=#;escape_character="_")",
        R"(pattern="";escape_character=#)",
    };

    auto result = YsonToRows({
        "match=%true",
        "match=%true",
        "match=%true",
        "match=%true",
        "match=%true",

        "match=%false",
        "match=%false",

        "match=#",
        "match=#",
    }, MakeSplit({{"match", EValueType::Boolean},}));

    Evaluate(
        "select 'abc' like pattern escape escape_character as match from [//t]",
        split,
        source,
        ResultMatcher(result));
}

TEST_F(TQueryEvaluateLikeTest, InvalidRuntimeRegex)
{
    auto split = MakeSplit({
        {"pattern", EValueType::String},
    });
    auto source = TSource{
        R"(pattern="[")",
    };

    for (const auto& query : {
        "select 'abc' rlike pattern as match from [//t]",
        "select 'abc' regexp pattern as match from [//t]",
    }) {
        EvaluateExpectingError(
            query,
            split,
            source,
            /*evaluateOptions*/ {},
            "missing ]: [");
    }
}

class TQueryLikeWithIncorrectSyntaxTest
    : public TQueryEvaluateTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // query
        const char*>> // error message
{ };

TEST_P(TQueryLikeWithIncorrectSyntaxTest, Simple)
{
    const auto& args = GetParam();
    const auto& query = std::get<0>(args);
    const auto& errorMessage = std::get<1>(args);

    auto split = MakeSplit({{"a", EValueType::String},});
    auto source = TSource{ R"(a="")", };

    EXPECT_THROW_THAT(
        Evaluate(
            query,
            split,
            source, AnyMatcher),
        HasSubstr(errorMessage));
}

INSTANTIATE_TEST_SUITE_P(
    QueryLikeWithIncorrectSyntaxTest,
    TQueryLikeWithIncorrectSyntaxTest,
    ::testing::Values(
        std::tuple("a from [//t] where a like 123", "Types mismatch in LIKE pattern"),
        std::tuple("a from [//t] where 123 like a", "Types mismatch in LIKE matched value"),
        std::tuple("a from [//t] where '' like '' escape 123", "Types mismatch in escape character"),
        std::tuple(R"(a from [//t] where a like '\\')", "Incomplete escape sequence at the end of LIKE pattern"),
        std::tuple("a from [//t] where a like 'x' escape 'x'", "Incomplete escape sequence at the end of LIKE pattern"),
        std::tuple("a from [//t] where a like '' escape 'xx'", "Escape string must be empty or one character"),
        std::tuple("a from [//t] where a rlike '123' escape 'x'", "ESCAPE should not be used together with REGEXP (RLIKE)")
));


TEST_F(TQueryEvaluateTest, Greatest)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Uint64},
        {"c", EValueType::Double},
        {"d", EValueType::Boolean},
        {"e", EValueType::String}
    });

    auto source = TSource{
        "a=1;b=1u;c=1.;d=%true;e=\"a\"",
        "a=-10;b=10u;c=-10.;d=%false;e=\"xa\"",
        "a=1333;b=1333u;c=1333.3;d=%true;e=\"abac\"",
    };

    auto resultMatcherInt = ResultMatcher(
        YsonToRows({
            "r1=1;r2=5;r3=7",
            "r1=-10;r2=5;r3=7",
            "r1=1333;r2=1333;r3=1333",
        },
        MakeSplit({
            {"r1", EValueType::Int64},
            {"r2", EValueType::Int64},
            {"r3", EValueType::Int64}
        })));

    auto resultMatcherUint = ResultMatcher(
        YsonToRows({
            "r1=1u;r2=5u",
            "r1=10u;r2=10u",
            "r1=1333u;r2=1333u",
        },
        MakeSplit({
            {"r1", EValueType::Uint64},
            {"r2", EValueType::Uint64}
        })));

    auto resultMatcherDouble = ResultMatcher(
        YsonToRows({
            "r1=1.;r2=5.",
            "r1=-10.;r2=5.",
            "r1=1333.3;r2=1333.3",
        },
        MakeSplit({
            {"r1", EValueType::Double},
            {"r2", EValueType::Double}
        })));

    auto resultMatcherBool = ResultMatcher(
        YsonToRows({
            "r1=%true;r2=%true",
            "r1=%false;r2=%false",
            "r1=%true;r2=%true",
        },
        MakeSplit({
            {"r1", EValueType::Boolean},
            {"r2", EValueType::Boolean}
        })));

    auto resultMatcherString = ResultMatcher(
        YsonToRows({
            "r1=\"a\";r2=\"ada\"",
            "r1=\"xa\";r2=\"xa\"",
            "r1=\"abac\";r2=\"ada\"",
        },
        MakeSplit({
            {"r1", EValueType::String},
            {"r2", EValueType::String}
        })));

    Evaluate("greatest(a) as r1, greatest(5, a) as r2, greatest(0, 7, a) as r3 FROM [//t]",
        split, source, resultMatcherInt);
    Evaluate("greatest(b) as r1, greatest(5u, b) as r2 FROM [//t]", split, source, resultMatcherUint);
    Evaluate("greatest(c) as r1, greatest(5., c) as r2 FROM [//t]", split, source, resultMatcherDouble);
    Evaluate("greatest(d) as r1, greatest(%false, d) as r2 FROM [//t]", split, source, resultMatcherBool);
    Evaluate("greatest(e) as r1, greatest('ada', e) as r2 FROM [//t]", split, source, resultMatcherString);

    SUCCEED();
}


TEST_F(TQueryEvaluateTest, MathAbs)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Double},
        {"c", EValueType::Int64},
        {"d", EValueType::Uint64},
    });

    auto source = TSource{
        "a=1;b=2.3;c=3;d=4u",
        "a=-22;b=-1.4;c=12;d=0u",
        "a=3;b=#;c=-5;d=19u",
        "a=-4;b=-109.4;c=10;d=95u",
        "a=-6;b=153.9;c=#;d=#",
        "a=2;b=-98.2;c=-92;d=63u",
        "a=#;b=#;c=#;d=#",
    };

    auto result = YsonToRows({
        "a=1;b=2.3;c=3;d=4u",
        "a=22;b=1.4;c=12;d=0u",
        "a=3;b=#;c=5;d=19u",
        "a=4;b=109.4;c=10;d=95u",
        "a=6;b=153.9;c=#;d=#",
        "a=2;b=98.2;c=92;d=63u",
        "a=#;b=#;c=#;d=#",
    }, split);

    Evaluate(
        "abs(a) as a, abs(b) as b, abs(c) as c, abs(d) as d from [//t]",
        split,
        source,
        ResultMatcher(result));

    EXPECT_THROW_THAT(
        Evaluate(
            "abs(a, c) as a from [//t]",
            split,
            source,
            AnyMatcher),
        HasSubstr("No matching function"));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathAcos)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=1.",
        "a=0.2",
    };

    auto result = YsonToRows({
        "a=0.",
        "a=1.3694384",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "acos(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathAsin)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=0.",
        "a=0.2",
    };

    auto result = YsonToRows({
        "a=0.",
        "a=0.2013579",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "asin(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathCeil)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=2.2",
        "a=-14.2",
    };

    auto result = YsonToRows({
        "a=3",
        "a=-14",
    }, MakeSplit({{"a", EValueType::Int64}}));

    Evaluate(
        "ceil(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathCbrt)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=8.",
        "a=16.4",
    };

    auto result = YsonToRows({
        "a=2.",
        "a=2.5406681",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "cbrt(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathCos)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=0.",
        "a=0.3",
    };

    auto result = YsonToRows({
        "a=1.",
        "a=0.95533648912",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "cos(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathCot)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=0.5",
        "a=12.3",
    };

    auto result = YsonToRows({
        "a=1.830487721712452",
        "a=-3.664954802",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "cot(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathDegrees)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=0.",
        "a=1.7",
    };

    auto result = YsonToRows({
        "a=0.",
        "a=97.402825",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "degrees(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathEven)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=2.9",
        "a=-12.3",
        "a=0.2",
    };

    auto result = YsonToRows({
        "a=4",
        "a=-14",
        "a=2",
    }, MakeSplit({{"a", EValueType::Int64}}));

    Evaluate(
        "even(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathExp)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=3.",
        "a=6.3",
    };

    auto result = YsonToRows({
        "a=20.085536923187",
        "a=544.5719101",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "exp(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathFloor)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=2.2",
        "a=-1.125",
    };

    auto result = YsonToRows({
        "a=2",
        "a=-2",
    }, MakeSplit({{"a", EValueType::Int64}}));

    Evaluate(
        "floor(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathGamma)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=3.0",
        "a=5.2",
    };

    auto result = YsonToRows({
        "a=2.0",
        "a=32.578096",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "gamma(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathIsinf)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=2.2",
        "a=%inf",
    };

    auto result = YsonToRows({
        "a=%false",
        "a=%true",
    }, MakeSplit({{"a", EValueType::Boolean}}));

    Evaluate(
        "is_inf(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathLgamma)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=3.0",
        "a=5.0",
    };

    auto result = YsonToRows({
        "a=0.693147",
        "a=3.1780538303479458",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "lgamma(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathLn)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=2.2",
        "a=5.0",
    };

    auto result = YsonToRows({
        "a=0.788457",
        "a=1.60943791243",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "ln(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathLog)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=100.",
        "a=10.",
        "a=1000.",
    };

    auto result = YsonToRows({
        "a=2.0",
        "a=1.0",
        "a=3.0",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "log(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    Evaluate(
        "log10(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathLog2)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=2.",
        "a=4.",
        "a=8.",
    };

    auto result = YsonToRows({
        "a=1.0",
        "a=2.0",
        "a=3.0",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "log2(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathRadians)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=180.",
        "a=45.",
    };

    auto result = YsonToRows({
        "a=3.141592653589793",
        "a=0.785398",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "radians(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathSign)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=1.",
        "a=-1.",
    };

    auto result = YsonToRows({
        "a=1",
        "a=-1",
    }, MakeSplit({{"a", EValueType::Int64}}));

    Evaluate(
        "sign(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathSignbit)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=1.",
        "a=-1.",
        "a=0.",
    };

    auto result = YsonToRows({
        "a=%false",
        "a=%true",
        "a=%false",
    }, MakeSplit({{"a", EValueType::Boolean}}));

    Evaluate(
        "signbit(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathSin)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=0.",
        "a=0.5",
    };

    auto result = YsonToRows({
        "a=0.",
        "a=0.4794255386",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "sin(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathSqrt)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=4.",
        "a=5.",
        "a=9.",
    };

    auto result = YsonToRows({
        "a=2.",
        "a=2.23606797749979",
        "a=3.",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "sqrt(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathTan)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=0.",
        "a=0.5",
    };

    auto result = YsonToRows({
        "a=0.",
        "a=0.54630248984",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "tan(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathTrunc)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=1.5",
        "a=-1.5",
    };

    auto result = YsonToRows({
        "a=1",
        "a=-1",
    }, MakeSplit({{"a", EValueType::Int64}}));

    Evaluate(
        "trunc(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathBitCount)
{
    auto split = MakeSplit({
        {"a", EValueType::Uint64}
    });

    auto source = TSource{
        "a=1u",
        "a=2u",
    };

    auto result = YsonToRows({
        "a=1",
        "a=1",
    }, MakeSplit({{"a", EValueType::Int64}}));

    Evaluate(
        "bit_count(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathAtan2)
{
    auto split = MakeSplit({
        {"a", EValueType::Double},
        {"b", EValueType::Double}
    });

    auto source = TSource{
        "a=1.;b=1.",
        "a=1.;b=2.",
    };

    auto result = YsonToRows({
        "a=0.785398",
        "a=0.463647609",
    }, MakeSplit({{"a", EValueType::Double}}));

    Evaluate(
        "atan2(a, b) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathFactorial)
{
    auto split = MakeSplit({
        {"a", EValueType::Uint64}
    });

    auto source = TSource{
        "a=1u",
        "a=2u",
        "a=15u",
    };

    auto result = YsonToRows({
        "a=1u",
        "a=2u",
        "a=1307674368000u",
    }, MakeSplit({{"a", EValueType::Uint64}}));

    Evaluate(
        "factorial(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathGcd)
{
    auto split = MakeSplit({
        {"a", EValueType::Uint64},
        {"b", EValueType::Uint64}
    });

    auto source = TSource{
        "a=1u;b=1u",
        "a=8u;b=6u",
    };

    auto result = YsonToRows({
        "a=1u",
        "a=2u",
    }, MakeSplit({{"a", EValueType::Uint64}}));

    Evaluate(
        "gcd(a, b) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathLcm)
{
    auto split = MakeSplit({
        {"a", EValueType::Uint64},
        {"b", EValueType::Uint64}
    });

    auto source = TSource{
        "a=1u;b=1u",
        "a=8u;b=6u",
    };

    auto result = YsonToRows({
        "a=1u",
        "a=24u",
    }, MakeSplit({{"a", EValueType::Uint64}}));

    Evaluate(
        "lcm(a, b) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathRound)
{
    auto split = MakeSplit({
        {"a", EValueType::Double}
    });

    auto source = TSource{
        "a=1.5",
        "a=-1.5",
    };

    auto result = YsonToRows({
        "a=2",
        "a=-2",
    }, MakeSplit({{"a", EValueType::Int64}}));

    Evaluate(
        "round(a) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, MathXor)
{
    auto split = MakeSplit({
        {"a", EValueType::Uint64},
        {"b", EValueType::Uint64}
    });

    auto source = TSource{
        "a=1u;b=1u",
        "a=13u;b=7u",
    };

    auto result = YsonToRows({
        "a=0u",
        "a=10u",
    }, MakeSplit({{"a", EValueType::Uint64}}));

    Evaluate(
        "xor(a, b) as a from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GreatestError)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::Boolean},
    });

    auto source = TSource{
        "a=1",
        "b=%false",
    };

    EvaluateExpectingError("greatest(a, null) FROM [//t]", split, source);
    EvaluateExpectingError("greatest(null, a) FROM [//t]", split, source);

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, ListHasIntersection)
{
    auto split = MakeSplit({
        {"a", EValueType::Any},
        {"b", EValueType::Any},
    });
    auto source = TSource{
        "a=[1;2;3];b=[4;6;2;#]",
        "a=[\"a\"; \"b\"];b=[\"a\"]",
        "a=[1;2;3];b=[4;6]",
        "a=[%true];b=[]",
        "a=[#];b=[#]",
        "a=[1;#;3];b=[#;2;#]",
    };

    auto result = YsonToRows({
        "has_intersection=%true",
        "has_intersection=%true",
        "has_intersection=%false",
        "has_intersection=%false",
        "has_intersection=%false",
        "has_intersection=%false",
    }, MakeSplit({{"has_intersection", EValueType::Boolean},}));

    Evaluate(
        "list_has_intersection(a, b) as has_intersection from [//t]",
        split,
        source,
        ResultMatcher(result));

    Evaluate(
        "list_has_intersection(b, a) as has_intersection from [//t]",
        split,
        source,
        ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YsonLengthComposite)
{
    auto split = MakeSplit({
        {"list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))},
    });

    auto source = TSource{
        "list=[1; 2; 3]",
        "list=[4; 5]",
        "list=[]",
    };

    auto resultSplit = MakeSplit({
        {"length", EValueType::Int64},
    });

    auto result = YsonToRows({
        "length=3",
        "length=2",
        "length=0",
    }, resultSplit);

    Evaluate("yson_length(list) as length FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YsonLengthCompositeStruct)
{
    auto split = MakeSplit({
        {"struct", StructLogicalType(
            {
                {"a", "a", SimpleLogicalType(ESimpleLogicalValueType::Int64)},
                {"b", "b", SimpleLogicalType(ESimpleLogicalValueType::String)},
                {"c", "c", SimpleLogicalType(ESimpleLogicalValueType::Boolean)},
            },
            /*removedFieldStableNames*/ {})},
    });

    auto source = TSource{
        "struct={a=1;b=hello;c=%true}",
        "struct={a=2;b=world;c=%false}",
    };

    auto resultSplit = MakeSplit({
        {"length", EValueType::Int64},
    });

    auto result = YsonToRows({
        "length=3",
        "length=3",
    }, resultSplit);

    Evaluate("yson_length(struct) as length FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, YsonLengthCompositeNestedList)
{
    auto split = MakeSplit({
        {"nested", ListLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))},
    });

    auto source = TSource{
        "nested=[[1;2];[3;4;5];[6]]",
        "nested=[[1]]",
        "nested=[]",
    };

    auto resultSplit = MakeSplit({
        {"length", EValueType::Int64},
    });

    auto result = YsonToRows({
        "length=3",
        "length=1",
        "length=0",
    }, resultSplit);

    Evaluate("yson_length(nested) as length FROM [//t]", split, source, ResultMatcher(result));

    SUCCEED();
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryEvaluateTest, OrderByAny)
{
    auto split = MakeSplit({{"a", EValueType::Any}});
    auto source = TSource{
        "a=[1;2;3]",
        "a=[2;4;5]",
        "a=[2;3;4]",
        "a=[0]",
    };

    auto resultSplit = MakeSplit({{"a", EValueType::Any}});
    auto result = YsonToRows({
        "a=[0]",
        "a=[1;2;3]",
        "a=[2;3;4]",
        "a=[2;4;5]",
    }, resultSplit);

    Evaluate("a FROM [//t] order by a limit 4", split, source, ResultMatcher(result));

    SUCCEED();
}

TEST_F(TQueryEvaluateTest, GroupByAny)
{
    auto split = MakeSplit({{"a", EValueType::Any}});
    auto source = TSource{
        "a=[1;2;3]",
        "a=[2;4;5]",
        "a=[2;3;4]",
        "a=[0]",

        "a=[2;3;4]",
        "a=[2;4;5]",
        "a=[1;2;3]",

        "a=[0]",
        "a=[0]",

        "a=[1;2;3]",
    };

    auto resultSplit = MakeSplit({{"a", EValueType::Any}});
    auto result = YsonToRows({
        "a=[0]",
        "a=[1;2;3]",
        "a=[2;3;4]",
        "a=[2;4;5]",
    }, resultSplit);

    Evaluate("a FROM [//t] group by a order by a limit 4", split, source, ResultMatcher(result));

    SUCCEED();
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryEvaluateTest, BigJoin1)
{
    auto splits = TSplitMap();
    auto sources = std::vector<TSource>();

    const int bigJoinNumber = 220;

    for (int i = 0; i < bigJoinNumber; ++i) {
        splits[Format("//a_%v", i)] = MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::Int64}});
        sources.push_back({"a=0;b=1"});
    }

    auto resultSplit = MakeSplit({{"a", EValueType::Int64}});
    auto result = YsonToRows({}, resultSplit);

    auto query = std::string("a_0.a from [//a_0] as a_0 ");
    for (int i = 1; i < bigJoinNumber; ++i) {
        query += Format("join [//a_%v] as a_%v on (a_%v.b) = (a_%v.a) ", i, i, 0, i);
    }
    query += "limit 1";

    EXPECT_THROW_THAT(
        Evaluate(query, splits, sources, ResultMatcher(result)),
        HasSubstr("The number of joins exceeds the allowed maximum."));
}

TEST_F(TQueryEvaluateTest, BigJoin2)
{
    auto splits = TSplitMap();
    auto sources = std::vector<TSource>();

    const int bigMultiJoinGroupNumber = 18;

    for (int i = 0; i < bigMultiJoinGroupNumber; ++i) {
        splits[Format("//a_%v", i)] = MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::Int64}});
        sources.push_back({"a=0;b=1"});
    }

    auto resultSplit = MakeSplit({{"a", EValueType::Int64}});
    auto result = YsonToRows({}, resultSplit);

    auto query = std::string("a_0.a from [//a_0] as a_0 ");
    for (int i = 1; i < bigMultiJoinGroupNumber; ++i) {
        query += Format("join [//a_%v] as a_%v on (a_%v.b) = (a_%v.a) ", i, i, i-1, i);
    }
    query += "limit 1";

    EXPECT_THROW_THAT(
        Evaluate(query, splits, sources, ResultMatcher(result)),
        HasSubstr("The number of multi-join groups exceeds the allowed maximum."));
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryEvaluateTest, MixedProjectionIndicesInGroupByAndOrderBy)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::String},
    });
    auto source = TSource{"a=3;b=c", "a=1;b=z", "a=2;b=b", "a=2;b=a"};
    auto resultSplit = MakeSplit({
        {"score", EValueType::Int64},
        {"text", EValueType::String},
    });
    auto result = YsonToRows({"score=13;text=c", "score=12;text=a"}, resultSplit);

    for (const auto* clauses : {
        "ORDER BY 1 DESC, text ASC LIMIT 2",
        "ORDER BY (1, -a) DESC, text ASC LIMIT 2",
        "ORDER BY 1 DESC, 2 ASC, length(b) LIMIT 2",
        "GROUP BY 1, b ORDER BY score DESC, text ASC LIMIT 2",
        "GROUP BY b, 1 ORDER BY score DESC, text ASC LIMIT 2",
        "GROUP BY 1, b ORDER BY 1 DESC, text ASC LIMIT 2",
        "ORDER BY 0, 1 DESC, 2 ASC LIMIT 2",
        "ORDER BY 1 DESC, 0, 2 ASC LIMIT 2",
        "ORDER BY 1 DESC, 2 ASC, 0 LIMIT 2",
        "ORDER BY 0, score DESC, text ASC LIMIT 2",
        "GROUP BY 0, 1, b ORDER BY 1 DESC, 2 ASC LIMIT 2",
        "GROUP BY 1, 0, b ORDER BY score DESC, text ASC LIMIT 2",
        "GROUP BY 1, b, 0 ORDER BY score DESC, text ASC LIMIT 2",
        "GROUP BY 1, b ORDER BY 0, score DESC, text ASC LIMIT 2",
        "GROUP BY 0, score, b ORDER BY 1 DESC, 2 ASC LIMIT 2",
    }) {
        auto query = Format("SELECT a + 10 AS score, b AS text FROM `//t` %v", clauses);
        SCOPED_TRACE(query);
        EXPECT_NO_THROW(Evaluate(
            query,
            split,
            source,
            ResultMatcher(result, resultSplit.TableSchema),
            {.SyntaxVersion = 3}));
    }
}

TEST_F(TQueryEvaluateTest, GroupByMixedProjectionIndicesWithoutOrderBy)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::String},
    });
    auto source = TSource{"a=3;b=c", "a=1;b=z", "a=2;b=b", "a=2;b=a", "a=4;b=a"};
    auto resultSplit = MakeSplit({
        {"parity", EValueType::Int64},
        {"b", EValueType::String},
        {"count", EValueType::Int64},
    });
    auto result = YsonToRows({
        "parity=0;b=a;count=2",
        "parity=0;b=b;count=1",
        "parity=1;b=c;count=1",
        "parity=1;b=z;count=1",
    }, resultSplit);

    for (const auto* keys : {"1, b", "b, 1", "1, b, length(b)"}) {
        auto query = Format(
            "SELECT a %% 2 AS parity, b, sum(1) AS count FROM `//t` GROUP BY %v",
            keys);
        SCOPED_TRACE(query);
        EXPECT_NO_THROW(Evaluate(
            query,
            split,
            source,
            OrderedResultMatcher(result, std::vector<std::string>{"parity", "b"}),
            {.SyntaxVersion = 3}));
    }
}

TEST_F(TQueryEvaluateTest, UnaliasedMixedProjectionIndices)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::String},
    });
    auto source = TSource{"a=3;b=c", "a=1;b=z", "a=2;b=b", "a=2;b=a"};
    auto resultSplit = MakeSplit({
        {"$projection_1", EValueType::Int64},
        {"b", EValueType::String},
    });
    auto result = YsonToRows({"\"$projection_1\"=13;b=c", "\"$projection_1\"=12;b=a"}, resultSplit);

    for (const auto* clauses : {
        "ORDER BY 1 DESC, b ASC LIMIT 2",
        "GROUP BY 1, b ORDER BY 1 DESC, b ASC LIMIT 2",
    }) {
        auto query = Format("SELECT a + 10, b FROM `//t` %v", clauses);
        SCOPED_TRACE(query);
        EXPECT_NO_THROW(Evaluate(
            query,
            split,
            source,
            ResultMatcher(result, resultSplit.TableSchema),
            {.SyntaxVersion = 3}));
    }
}

TEST_F(TQueryEvaluateTest, ProjectionIndicesKeepLegacyIntegerConstants)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::String},
    });
    auto source = TSource{"a=3;b=c", "a=1;b=z", "a=2;b=b", "a=2;b=a"};
    auto resultSplit = MakeSplit({
        {"score", EValueType::Int64},
        {"b", EValueType::String},
    });
    auto result = YsonToRows({"score=12;b=a", "score=12;b=b"}, resultSplit);

    for (int syntaxVersion : {1, 2}) {
        SCOPED_TRACE(syntaxVersion);
        Evaluate(
            "SELECT a + 10 AS score, b FROM `//t` ORDER BY 1 DESC, b ASC LIMIT 2",
            split,
            source,
            ResultMatcher(result, resultSplit.TableSchema),
            {.SyntaxVersion = syntaxVersion});
    }
}

class TQueryEvaluateSQLCompatibleGroupByOrderByTest
    : public TQueryEvaluateTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // query
        TSource, // result
        TDataSplit>> // resultSplit
{ };

TEST_P(TQueryEvaluateSQLCompatibleGroupByOrderByTest, Simple)
{
    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::String},
        {"c", EValueType::Uint64},
        {"d", EValueType::Boolean},
    });

    auto source = TSource{
        "a=0;b=b;c=444u;d=%true",
        "a=1;b=b;c=333u;d=%false",
        "a=2;b=a;c=222u;d=%true",
        "a=3;b=a;c=111u;d=%false",
    };

    const auto& args = GetParam();
    const auto& query = std::get<0>(args);
    const auto& result = std::get<1>(args);
    const auto& resultSplit = std::get<2>(args);

    Evaluate(
        query,
        split,
        source,
        ResultMatcher(YsonToRows(result, resultSplit), resultSplit.TableSchema),
        TEvaluateOptions{.SyntaxVersion = 3});
}

INSTANTIATE_TEST_SUITE_P(
    QueryEvaluateSQLCompatibleGroupByOrderByTest,
    TQueryEvaluateSQLCompatibleGroupByOrderByTest,
    ::testing::Values(
        std::make_tuple(
            "a % 2 from `//t` group by 1",
            TSource{"\"$projection_1\"=0", "\"$projection_1\"=1"},
            MakeSplit({{"$projection_1", EValueType::Int64}})),
        std::make_tuple(
            "a % 2 as c from `//t` group by 1",
            TSource{"c=0", "c=1",},
            MakeSplit({{"c", EValueType::Int64}})),
        std::make_tuple(
            "a % 2 as c from `//t` group by c",
            TSource{"c=0", "c=1"},
            MakeSplit({{"c", EValueType::Int64}})),
        std::make_tuple(
            "a * 0, c * 0 from `//t` group by 1, 2",
            TSource{"\"$projection_1\"=0;\"$projection_2\"=0u"},
            MakeSplit({{"$projection_1", EValueType::Int64}, {"$projection_2", EValueType::Uint64}})),
        std::make_tuple(
            "a, b from `//t` order by 2, 1 limit 4",
            TSource{"a=2;b=a", "a=3;b=a", "a=0;b=b", "a=1;b=b"},
            MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::String}})),
        std::make_tuple(
            "a, b from `//t` order by 2 desc, 1 desc limit 4",
            TSource{"a=1;b=b", "a=0;b=b", "a=3;b=a", "a=2;b=a"},
            MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::String}})),
        std::make_tuple(
            "a, b from `//t` order by 1+7, 1, 2 limit 4",
            TSource{"a=0;b=b", "a=1;b=b", "a=2;b=a", "a=3;b=a"},
            MakeSplit({{"a", EValueType::Int64}, {"b", EValueType::String}})),
        std::make_tuple(
            "max(a) as m, b from `//t` group by 2 order by 2 desc, 1 limit 4",
            TSource{"m=1;b=b", "m=3;b=a"},
            MakeSplit({{"m", EValueType::Int64}, {"b", EValueType::String},})),
        std::make_tuple(R"(
            select
                a * a     as aa,
                length(b) as bb,
                c         as cc,
                not d     as dd
            from `//t`
            order by 4 desc, 3, 2 desc, 1
            limit 4)",
            TSource{"aa=9;bb=1;cc=111u;dd=%true", "aa=1;bb=1;cc=333u;dd=%true", "aa=4;bb=1;cc=222u;dd=%false", "aa=0;bb=1;cc=444u;dd=%false",},
            MakeSplit({{"aa", EValueType::Int64}, {"bb", EValueType::Int64}, {"cc", EValueType::Uint64}, {"dd", EValueType::Boolean},}))));

class TQueryPrepareSQLCompatibleGroupByOrderByTestWithIncorrectSyntaxTest
    : public TQueryEvaluateTest
    , public ::testing::WithParamInterface<std::tuple<
        const char*, // query
        const char*>> // error message
{ };

TEST_P(TQueryPrepareSQLCompatibleGroupByOrderByTestWithIncorrectSyntaxTest, Simple)
{
    const auto& args = GetParam();
    const auto& query = std::get<0>(args);
    const auto& errorMessage = std::get<1>(args);

    auto split = MakeSplit({
        {"a", EValueType::Int64},
        {"b", EValueType::String},
    });

    auto source = TSource{};

    EXPECT_THROW_THAT(
        Evaluate(
            query,
            split,
            source,
            [] (TRange<TRow> /*result*/, const TTableSchema& /*tableSchema*/) { },
            TEvaluateOptions{.SyntaxVersion = 3}),
        HasSubstr(errorMessage));
}

INSTANTIATE_TEST_SUITE_P(
    QueryPrepareSQLCompatibleGroupByOrderByTestWithIncorrectSyntaxTest,
    TQueryPrepareSQLCompatibleGroupByOrderByTestWithIncorrectSyntaxTest,
    ::testing::Values(
        std::make_tuple(
            "* from `//t` group by 1",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "* from `//t` group by -1",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "* from `//t` order by 42 limit 42",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "a, b from `//t` order by 42 limit 42",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "a, b from `//t` group by -1",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "a, b from `//t` group by -42",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "a, b from `//t` order by -1 limit 42",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "a, b from `//t` order by 1, 3, b limit 42",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "a, b from `//t` order by (1, -1), b limit 42",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "a, b from `//t` group by 1, 3, b",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "a, b from `//t` group by 1, -1, b",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "a, b from `//t` group by 1, b order by 3 limit 42",
            "Reference expression index is out of bounds"),
        std::make_tuple(
            "avg(a) as average, b from `//t` group by 1, b",
            "Misuse of aggregate function \"avg\""),
        std::make_tuple(
            "avg(a % 2) from `//t` group by 1",
            "Misuse of aggregate function \"avg\"")));

////////////////////////////////////////////////////////////////////////////////

TEST_F(TQueryEvaluateTest, ReverseScanOrderByDescTablets)
{
    auto split = MakeSplit({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64),
    });

    constexpr int TabletCount = 5;
    constexpr int RowsPerTablet = 4;

    std::vector<std::vector<TSource>> tabletsData;
    for (int t = 0; t < TabletCount; ++t) {
        TSource tablet;
        for (int i = 0; i < RowsPerTablet; ++i) {
            int k = t * RowsPerTablet + i;
            tablet.push_back(Format("k=%v;v=%v", k, k));
        }
        tabletsData.push_back({std::move(tablet)});
    }

    auto query = Prepare(
        "* from [//t] order by k desc limit 3",
        TSplitMap{{"//t", split}},
        {},
        TPreparePlanFragmentOptions{
            .BuilderVersion = DefaultExpressionBuilderVersion,
            .AllowReverseScanForOrderBy = true,
        });

    EXPECT_EQ(query->ScanOrder, EScanOrder::Reversed);

    auto result = RunOnCoordinator(query, tabletsData, EExecutionBackend::Native);

    auto expectedRows = YsonToRows(
        {"k=19;v=19", "k=18;v=18", "k=17;v=17"},
        split);
    ResultMatcher(expectedRows)(result.Rows, *query->GetTableSchema());

    EXPECT_EQ(result.TabletsScanned, 1);
}

TEST_F(TQueryEvaluateTest, ReverseScanOrderByDescTwoKeyTablets)
{
    auto split = MakeSplit({
        TColumnSchema("a", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("b", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64),
    });

    constexpr int TabletCount = 5;
    constexpr int RowsPerTablet = 4;

    std::vector<std::vector<TSource>> tabletsData;
    for (int t = 0; t < TabletCount; ++t) {
        TSource tablet;
        for (int i = 0; i < RowsPerTablet; ++i) {
            tablet.push_back(Format("a=%v;b=%v;v=%v", t, i, t * RowsPerTablet + i));
        }
        tabletsData.push_back({std::move(tablet)});
    }

    auto query = Prepare(
        "* from [//t] order by a desc, b desc limit 3",
        TSplitMap{{"//t", split}},
        {},
        TPreparePlanFragmentOptions{
            .BuilderVersion = DefaultExpressionBuilderVersion,
            .AllowReverseScanForOrderBy = true,
        });

    EXPECT_EQ(query->ScanOrder, EScanOrder::Reversed);

    auto result = RunOnCoordinator(query, tabletsData, EExecutionBackend::Native);

    auto expectedRows = YsonToRows(
        {"a=4;b=3;v=19", "a=4;b=2;v=18", "a=4;b=1;v=17"},
        split);
    ResultMatcher(expectedRows)(result.Rows, *query->GetTableSchema());

    EXPECT_EQ(result.TabletsScanned, 1);
}

TEST_F(TQueryEvaluateTest, ReverseScanOrderByDescSpansTwoTablets)
{
    auto split = MakeSplit({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64),
    });

    constexpr int TabletCount = 5;
    constexpr int RowsPerTablet = 4;

    std::vector<std::vector<TSource>> tabletsData;
    for (int t = 0; t < TabletCount; ++t) {
        TSource tablet;
        for (int i = 0; i < RowsPerTablet; ++i) {
            int k = t * RowsPerTablet + i;
            tablet.push_back(Format("k=%v;v=%v", k, k));
        }
        tabletsData.push_back({std::move(tablet)});
    }

    auto query = Prepare(
        "* from [//t] order by k desc limit 5",
        TSplitMap{{"//t", split}},
        {},
        TPreparePlanFragmentOptions{
            .BuilderVersion = DefaultExpressionBuilderVersion,
            .AllowReverseScanForOrderBy = true,
        });

    EXPECT_EQ(query->ScanOrder, EScanOrder::Reversed);

    auto result = RunOnCoordinator(query, tabletsData, EExecutionBackend::Native);

    auto expectedRows = YsonToRows(
        {"k=19;v=19", "k=18;v=18", "k=17;v=17", "k=16;v=16", "k=15;v=15"},
        split);
    ResultMatcher(expectedRows)(result.Rows, *query->GetTableSchema());

    EXPECT_EQ(result.TabletsScanned, 2);
}

TEST_F(TQueryEvaluateTest, ReverseScanDisabledWhenFlagOff)
{
    auto split = MakeSplit({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64),
    });

    constexpr int TabletCount = 5;
    constexpr int RowsPerTablet = 4;

    std::vector<std::vector<TSource>> tabletsData;
    for (int t = 0; t < TabletCount; ++t) {
        TSource tablet;
        for (int i = 0; i < RowsPerTablet; ++i) {
            int k = t * RowsPerTablet + i;
            tablet.push_back(Format("k=%v;v=%v", k, k));
        }
        tabletsData.push_back({std::move(tablet)});
    }

    auto query = Prepare(
        "* from [//t] order by k desc limit 3",
        TSplitMap{{"//t", split}},
        {},
        TPreparePlanFragmentOptions{.BuilderVersion = DefaultExpressionBuilderVersion});

    EXPECT_NE(query->ScanOrder, EScanOrder::Reversed);
    EXPECT_EQ(query->ScanOrder, EScanOrder::Unordered);

    auto result = RunOnCoordinator(query, tabletsData, EExecutionBackend::Native);

    EXPECT_EQ(result.TabletsScanned, TabletCount);
}

TEST_F(TQueryEvaluateTest, ReverseScanOrderByDescOnFixedKeyPrefix)
{
    auto split = MakeSplit({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64, ESortOrder::Ascending),
    });

    constexpr int TabletCount = 5;
    constexpr int RowsPerTablet = 4;

    std::vector<std::vector<TSource>> tabletsData;
    for (int t = 0; t < TabletCount; ++t) {
        TSource tablet;
        for (int i = 0; i < RowsPerTablet; ++i) {
            tablet.push_back(Format("k=%v;v=%v", t, i));
        }
        tabletsData.push_back({std::move(tablet)});
    }

    auto query = Prepare(
        "* from [//t] where k = 4 order by v desc limit 3",
        TSplitMap{{"//t", split}},
        {});

    EXPECT_NE(query->ScanOrder, EScanOrder::Reversed);

    auto coordinatorOptions = TQueryOptions{
        .AllowReverseScanForOrderBy = true,
    };
    auto result = RunOnCoordinator(query, tabletsData, EExecutionBackend::Native, coordinatorOptions);

    auto expectedRows = YsonToRows(
        {"k=4;v=3", "k=4;v=2", "k=4;v=1"},
        split);
    ResultMatcher(expectedRows)(result.Rows, *query->GetTableSchema());

    EXPECT_EQ(result.TabletsScanned, 1);
}

TEST_F(TQueryEvaluateTest, GroupByWithTotalsRequiredStringKey)
{
    auto split = MakeSplit({
        TColumnSchema("wizard_name", EValueType::String).SetRequired(true),
        TColumnSchema("time_bucket", EValueType::Int64),
        TColumnSchema("value", EValueType::Int64),
    });

    auto source = TSource{
        "wizard_name=\"\";time_bucket=100;value=10",
        "wizard_name=\"\";time_bucket=200;value=20",
        "wizard_name=\"\";time_bucket=100;value=30",
        "wizard_name=\"\";time_bucket=200;value=40",
    };

    // Two grouped rows + one totals row (null keys, sum of all values).
    auto expectedResult = YsonToRows({
        "time_bucket=100;wizard_name=\"\";total=40",
        "time_bucket=200;wizard_name=\"\";total=60",
        "total=100",
    }, MakeSplit({
        {"time_bucket", EValueType::Int64},
        {"wizard_name", EValueType::String},
        {"total", EValueType::Int64},
    }));

    Evaluate(
        "time_bucket, wizard_name, sum(value) as total"
        " FROM [//t]"
        " GROUP BY time_bucket, wizard_name WITH TOTALS",
        split,
        source,
        ResultMatcher(expectedResult));

    expectedResult = YsonToRows({
        "time_bucket=100;wizard_name=\"\"",
        "time_bucket=200;wizard_name=\"\"",
        "",
    }, MakeSplit({
        {"time_bucket", EValueType::Int64},
        {"wizard_name", EValueType::String},
    }));

    Evaluate(
        "*"
        " FROM [//t]"
        " GROUP BY time_bucket, wizard_name WITH TOTALS",
        split,
        source,
        ResultMatcher(expectedResult));

    SUCCEED();
}

TEST_F(TQueryPrepareTest, ReverseScanNotAppliedWhenNonFixedSuffixIsAsc)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("col_a", EValueType::Uint64, ESortOrder::Ascending)
                .SetExpression("farm_hash(col_b)"),
            TColumnSchema("col_b", EValueType::Uint64, ESortOrder::Ascending),
            TColumnSchema("col_c", EValueType::Uint64, ESortOrder::Ascending),
            TColumnSchema("col_k", EValueType::Uint64, ESortOrder::Ascending),
            TColumnSchema("col_t", EValueType::Uint64, ESortOrder::Ascending),
            TColumnSchema("col_g", EValueType::Uint64),
            TColumnSchema("col_h", EValueType::Uint64),
        }))));

    auto config = New<TColumnEvaluatorCacheConfig>();
    auto columnEvaluatorCache = CreateColumnEvaluatorCache(config);

    auto options = TQueryOptions{
        .RangeExpansionLimit = 1000,
        .AllowReverseScanForOrderBy = true,
    };

    auto fragment = ParseAndPreparePlanFragment(&PrepareMock_, R"(
        * from [//t]
        where col_h = 97373975 and col_b in (5699986054u) and col_g in (706347627u)
        order by col_b desc, col_a, col_b, col_c
        limit 1000
    )");

    auto [dataSource, query] = InferRanges(
        columnEvaluatorCache,
        fragment->Query,
        TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
        options,
        New<TRowBuffer>(),
        GetDefaultMemoryChunkProvider(),
        Logger());

    EXPECT_NE(query->ScanOrder, EScanOrder::Reversed);
    EXPECT_NE(query->OrderClause, nullptr);
}

TEST_F(TQueryPrepareTest, ReverseScanNotAppliedWhenNonFixedSuffixIsMixed)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("col_a", EValueType::Uint64, ESortOrder::Ascending)
                .SetExpression("farm_hash(col_b, col_c)"),
            TColumnSchema("col_b", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("col_c", EValueType::String, ESortOrder::Ascending),
            TColumnSchema("col_d", EValueType::Uint64, ESortOrder::Ascending),
            TColumnSchema("col_e", EValueType::String, ESortOrder::Ascending),
            TColumnSchema("col_f", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("col_g", EValueType::String),
            TColumnSchema("col_h", EValueType::String),
        }))));

    auto config = New<TColumnEvaluatorCacheConfig>();
    auto columnEvaluatorCache = CreateColumnEvaluatorCache(config);

    auto options = TQueryOptions{
        .RangeExpansionLimit = 1000,
        .AllowReverseScanForOrderBy = true,
    };

    auto fragment = ParseAndPreparePlanFragment(&PrepareMock_, R"(
        * from [//t]
        where col_b = 1 and col_c = "value_1" and col_f in (1, 2, 3, 6)
        order by col_a, col_b, col_c, col_d desc, col_e, col_f desc
        limit 2000
    )");

    auto [dataSource, query] = InferRanges(
        columnEvaluatorCache,
        fragment->Query,
        TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
        options,
        New<TRowBuffer>(),
        GetDefaultMemoryChunkProvider(),
        Logger());

    EXPECT_NE(query->ScanOrder, EScanOrder::Reversed);
}

TEST_F(TQueryPrepareTest, ReverseScanForOrderBy)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSplit({
            TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("l", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("m", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("v", EValueType::Int64),
        }))));

    const TPreparePlanFragmentOptions optionsOn{
        .BuilderVersion = DefaultExpressionBuilderVersion,
        .AllowReverseScanForOrderBy = true,
    };
    const TPreparePlanFragmentOptions optionsOff{
        .BuilderVersion = DefaultExpressionBuilderVersion,
        .AllowReverseScanForOrderBy = false,
    };

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] order by k desc, l desc, m desc limit 10", {}, optionsOn)->Query;
        EXPECT_TRUE(query->OrderClause);
        EXPECT_EQ(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] order by k desc limit 10", {}, optionsOn)->Query;
        EXPECT_TRUE(query->OrderClause);
        EXPECT_EQ(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] order by k desc, l desc limit 10", {}, optionsOn)->Query;
        EXPECT_TRUE(query->OrderClause);
        EXPECT_EQ(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] order by k desc, l asc limit 10", {}, optionsOn)->Query;
        EXPECT_TRUE(query->OrderClause);
        EXPECT_EQ(query->ScanOrder, EScanOrder::Unordered);
    }

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] order by l desc limit 10", {}, optionsOn)->Query;
        EXPECT_TRUE(query->OrderClause);
        EXPECT_EQ(query->ScanOrder, EScanOrder::Unordered);
    }

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] order by k desc limit 10", {}, optionsOff)->Query;
        EXPECT_TRUE(query->OrderClause);
        EXPECT_EQ(query->ScanOrder, EScanOrder::Unordered);
    }

    {
        auto query = ParseAndPreparePlanFragment(&PrepareMock_,
            "sum(v) from [//t] group by k order by k desc limit 10", {}, optionsOn)->Query;
        EXPECT_TRUE(query->OrderClause);
        EXPECT_EQ(query->ScanOrder, EScanOrder::Unordered);
    }
}

TEST_F(TQueryPrepareTest, ReverseScanForOrderByOnFixedKeyPrefix)
{
    EXPECT_CALL(PrepareMock_, GetInitialSplit("//t"))
        .WillRepeatedly(Return(MakeFuture(MakeSimpleSplit())));

    auto config = New<TColumnEvaluatorCacheConfig>();
    auto columnEvaluatorCache = CreateColumnEvaluatorCache(config);

    TRangeExtractorMapPtr rangeExtractorMap = New<TRangeExtractorMap>();
    MergeFrom(rangeExtractorMap.Get(), *GetBuiltinRangeExtractors());

    auto options = TQueryOptions{
        .RangeExpansionLimit = 1000,
        .AllowReverseScanForOrderBy = true,
    };

    {
        auto fragment = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] where k = 1 order by l desc limit 10");

        EXPECT_NE(fragment->Query->ScanOrder, EScanOrder::Reversed);

        auto [dataSource, query] = InferRanges(
            columnEvaluatorCache,
            fragment->Query,
            TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
            options,
            New<TRowBuffer>(),
            GetDefaultMemoryChunkProvider(),
            Logger());

        EXPECT_EQ(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto fragment = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] where k = 1 and l = 1 order by m desc limit 10");

        EXPECT_NE(fragment->Query->ScanOrder, EScanOrder::Reversed);

        auto [dataSource, query] = InferRanges(
            columnEvaluatorCache,
            fragment->Query,
            TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
            options,
            New<TRowBuffer>(),
            GetDefaultMemoryChunkProvider(),
            Logger());

        EXPECT_EQ(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto fragment = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] order by l desc limit 10");

        auto [dataSource, query] = InferRanges(
            columnEvaluatorCache,
            fragment->Query,
            TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
            options,
            New<TRowBuffer>(),
            GetDefaultMemoryChunkProvider(),
            Logger());

        EXPECT_NE(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto fragment = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] where k = 1 order by l desc limit 10");

        auto disabledOptions = TQueryOptions{.RangeExpansionLimit = 1000};

        auto [dataSource, query] = InferRanges(
            columnEvaluatorCache,
            fragment->Query,
            TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
            disabledOptions,
            New<TRowBuffer>(),
            GetDefaultMemoryChunkProvider(),
            Logger());

        EXPECT_NE(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto fragment = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] order by k desc limit 10");

        auto [dataSource, query] = InferRanges(
            columnEvaluatorCache,
            fragment->Query,
            TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
            options,
            New<TRowBuffer>(),
            GetDefaultMemoryChunkProvider(),
            Logger());

        EXPECT_NE(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto fragment = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] where k = 1 and l = 2 order by l desc, m desc limit 10");

        auto [dataSource, query] = InferRanges(
            columnEvaluatorCache,
            fragment->Query,
            TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
            options,
            New<TRowBuffer>(),
            GetDefaultMemoryChunkProvider(),
            Logger());

        EXPECT_EQ(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto fragment = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] where k = 1 and l = 2 order by l desc limit 10");

        auto [dataSource, query] = InferRanges(
            columnEvaluatorCache,
            fragment->Query,
            TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
            options,
            New<TRowBuffer>(),
            GetDefaultMemoryChunkProvider(),
            Logger());

        EXPECT_NE(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto fragment = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] where k = 1 order by k desc, l desc, m desc, a limit 10");

        auto [dataSource, query] = InferRanges(
            columnEvaluatorCache,
            fragment->Query,
            TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
            options,
            New<TRowBuffer>(),
            GetDefaultMemoryChunkProvider(),
            Logger());

        EXPECT_EQ(query->ScanOrder, EScanOrder::Reversed);
    }

    {
        auto fragment = ParseAndPreparePlanFragment(&PrepareMock_,
            "* from [//t] where k = 1 order by l desc, a limit 10");

        auto [dataSource, query] = InferRanges(
            columnEvaluatorCache,
            fragment->Query,
            TDataSource{.Ranges = MakeSharedRange(TRowRanges())},
            options,
            New<TRowBuffer>(),
            GetDefaultMemoryChunkProvider(),
            Logger());

        EXPECT_NE(query->ScanOrder, EScanOrder::Reversed);
    }
}

TEST_F(TQueryEvaluateTest, BigJitStackFrame)
{
    auto split = MakeSplit({{"var", EValueType::String}});
    auto source = TSource{"var=\"abacaba\""};

    int termCount = 1000;

    TStringBuilder stringBuilder;
    stringBuilder.AppendString("* FROM [//t] WHERE ");
    auto makeBalancedPredicate = [&] (auto& self, int from, int to) -> void {
        if (to - from == 1) {
            stringBuilder.AppendFormat(
                "is_prefix(\"client_%v/gen\", var) "
                "and regex_full_match(\"client_%v/gen/[^/]\", var)",
                from,
                from);
            return;
        }
        int mid = (to + from) / 2;
        stringBuilder.AppendChar('(');
        self(self, from, mid);
        stringBuilder.AppendString(" OR ");
        self(self, mid, to);
        stringBuilder.AppendChar(')');
    };

    makeBalancedPredicate(makeBalancedPredicate, 0, termCount);

    auto query = stringBuilder.Flush();

    EXPECT_THROW_THAT(
        EvaluateOnlyViaNativeExecutionBackend(
            query,
            split,
            source,
            AnyMatcher,
            {.MaxJitStackFrameSize = 128}),
        HasSubstr("stack frame exceeds the limit"));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NQueryClient
