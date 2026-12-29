#include "query_analyzer.h"

#include "computed_columns.h"
#include "config.h"
#include "conversion.h"
#include "format.h"
#include "helpers.h"
#include "host.h"
#include "query_context.h"
#include "subquery.h"
#include "subquery_spec.h"
#include "storage_distributor.h"
#include "storage_yt_materialized_view.h"
#include "table.h"
#include "read_range_inference.h"

#include <yt/yt/ytlib/chunk_client/data_slice.h>
#include <yt/yt/ytlib/chunk_client/data_source.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>

#include <yt/yt_proto/yt/client/chunk_client/proto/chunk_meta.pb.h>

#include <Analyzer/Passes/QueryAnalysisPass.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/MatcherNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/WindowFunctionsUtils.h>

#include <Core/InterpolateDescription.h>
#include <Core/Joins.h>

#include <Planner/Planner.h>
#include <Planner/PlannerJoins.h>
#include <Planner/Utils.h>

#include <Interpreters/CollectJoinOnKeysVisitor.h>
#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/InDepthNodeVisitor.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/JoinedTables.h>
#include <Interpreters/misc.h>
#include <Interpreters/QueryAliasesVisitor.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/TranslateQualifiedNamesVisitor.h>
#include <Interpreters/TreeRewriter.h>

#include <DataTypes/DataTypeString.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/IAST.h>
#include <Parsers/makeASTForLogicalFunction.h>

#include <Common/checkStackSize.h>

#include <Storages/buildQueryTreeForShard.h>
#include <Storages/KeyDescription.h>

#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/iterator/enumerate.h>

namespace DB::Setting {

////////////////////////////////////////////////////////////////////////////////

extern const SettingsBool allow_push_predicate_ast_for_distributed_subqueries;
extern const SettingsBool extremes;

extern const SettingsUInt64 limit;

////////////////////////////////////////////////////////////////////////////////

} // namespace DB::Setting

namespace NYT::NClickHouseServer {

using namespace NChunkPools;
using namespace NChunkClient;
using namespace NTableClient;
using namespace NYPath;
using namespace NLogging;

////////////////////////////////////////////////////////////////////////////////

namespace {

//! Find the longest prefix of key columns from the schema used in keyNode.
int GetUsedKeyPrefixSize(const DB::QueryTreeNodePtr& keyNode, const TTableSchemaPtr& schema)
{
    if (!schema->IsSorted()) {
        return 0;
    }

    THashSet<TString> usedColumns;

    for (int index = 0; index < std::ssize(keyNode->getChildren()); ++index) {
        const auto& node = keyNode->getChildren()[index];
        const auto* columnNode = node->as<DB::ColumnNode>();
        if (columnNode) {
            usedColumns.emplace(columnNode->getColumnName());
        }
    }

    int usedPrefixSize = 0;

    int keyColumnCount = GetAscendingKeyPrefixLength(*schema);
    for (int index = 0; index < keyColumnCount; ++index) {
        const auto& column = schema->Columns()[index];
        if (!usedColumns.contains(column.Name())) {
            break;
        }
        ++usedPrefixSize;
    }

    return usedPrefixSize;
}

//! Create an comparisons expression similar to '<cmpFunc>(<expression>, <literal>)'
//! but the result is correct in terms of YT-comparison (nulls first).
DB::ASTPtr CreateProperNullableComparator(
    const std::string& cmpFunctionName,
    const DB::ASTPtr& leftExpression,
    const DB::Field& rightLiteral)
{
    bool isOrEquals = cmpFunctionName.ends_with("OrEquals");

    bool isRightConstantNull = rightLiteral.isNull();

    if (cmpFunctionName.starts_with("less")) {
        if (isRightConstantNull) {
            if (isOrEquals) {
                // X <= Null -> X is Null
                return DB::makeASTFunction("isNull", leftExpression);
            } else {
                // X < Null -> always false
                return std::make_shared<DB::ASTLiteral>(false);
            }
        } else {
            // X <= CONST -> X is Null or X <= CONST
            // X <  CONST -> X is Null or X <  CONST
            return DB::makeASTFunction(
                "or",
                DB::makeASTFunction("isNull", leftExpression),
                DB::makeASTFunction(
                    cmpFunctionName,
                    leftExpression,
                    std::make_shared<DB::ASTLiteral>(rightLiteral)));
        }
    } else if (cmpFunctionName.starts_with("greater")) {
        if (isRightConstantNull) {
            if (isOrEquals) {
                // X >= Null -> always true
                return std::make_shared<DB::ASTLiteral>(true);
            } else {
                // X > Null -> X is not Null
                return DB::makeASTFunction("isNotNull", leftExpression);
            }
        } else {
            // X >= CONST -> X is not Null and X >= CONST
            // X >  CONST -> X is not Null and X >  CONST
            // But if X is Null, then X > CONST is also Null.
            // Null interpretation in CH is similar to False,
            // so we can simplify the expression to X > CONST
            return DB::makeASTFunction(
                cmpFunctionName,
                leftExpression,
                std::make_shared<DB::ASTLiteral>(rightLiteral));
        }
    } else if (cmpFunctionName == "equals") {
        if (isRightConstantNull) {
            // X == Null -> X is Null
            return DB::makeASTFunction("isNull", leftExpression);
        } else {
            // X == CONST -> X is not Null and X == CONST
            // But, again, it can be simplified to X == CONST (see the explanation above).
            return DB::makeASTFunction(
                cmpFunctionName,
                leftExpression,
                std::make_shared<DB::ASTLiteral>(rightLiteral));
        }
    } else {
        THROW_ERROR_EXCEPTION(
            "Unexpected cmp function name %v; "
            "this is a bug; please, file an issue in CHYT queue",
            cmpFunctionName);
    }
}

DB::ASTPtr CreateKeyComparison(
    std::string cmpFunctionName,
    bool isOrEquals,
    std::vector<DB::ASTPtr> leftExpressions,
    std::vector<DB::Field> rightLiterals,
    bool careAboutNulls)
{
    YT_ASSERT(cmpFunctionName == "less" || cmpFunctionName == "greater");

    YT_VERIFY(leftExpressions.size() == rightLiterals.size());

    int keySize = leftExpressions.size();

    // The key comparison is represented as following:
    // (a, b, c) <= (x, y, z) ->
    // (a < x) or (a == x and b < y) or (a == x and b == y and c <= z)

    // Outer disjunct list: (...) or (...) or (...)
    DB::ASTs disjunctionArgs;
    disjunctionArgs.reserve(keySize);

    // Inner conjunct list: (a == x and b < y)
    // It's modified through iterations by changing comparison function
    // in the last element to 'equals' and adding one more condition at the end.
    // (a == x and b < y) -> (a == x and b == y) -> (a == x and b == y and c <= z)
    DB::ASTs conjunctionArgs;
    conjunctionArgs.reserve(keySize);

    for (int index = 0; index < keySize; ++index) {
        bool isLastElement = (index + 1 == keySize);

        const auto& leftExpression = leftExpressions[index];
        const auto& rightLiteral = rightLiterals[index];

        auto& lastConjunct = conjunctionArgs.emplace_back();

        if (isLastElement && isOrEquals) {
            cmpFunctionName += "OrEquals";
        }

        if (careAboutNulls) {
            lastConjunct = CreateProperNullableComparator(
                cmpFunctionName,
                leftExpression,
                rightLiteral);
        } else {
            lastConjunct = DB::makeASTFunction(
                cmpFunctionName,
                leftExpression,
                std::make_shared<DB::ASTLiteral>(rightLiteral));
        }

        auto conjunctionArgsCopy = conjunctionArgs;
        auto disjunct = DB::makeASTForLogicalAnd(std::move(conjunctionArgsCopy));
        disjunctionArgs.emplace_back(std::move(disjunct));

        // Just to avoid useless extra work.
        if (isLastElement) {
            break;
        }

        // Clone expressions to avoid using it twice in one AST.
        for (auto& conjunct : conjunctionArgs) {
            if (conjunct != lastConjunct) {
                conjunct = conjunct->clone();
            }
        }

        // Replace last inequality with equality.
        // (a == x and b < y) -> (a == x and b == y)
        if (careAboutNulls) {
            lastConjunct = CreateProperNullableComparator(
                "equals",
                leftExpression,
                rightLiteral);
        } else {
            lastConjunct = DB::makeASTFunction(
                "equals",
                leftExpression,
                std::make_shared<DB::ASTLiteral>(rightLiteral));
        }
    }

    return DB::makeASTForLogicalOr(std::move(disjunctionArgs));
}

////////////////////////////////////////////////////////////////////////////////

EReadInOrderMode GetReadInOrderColumnDirection(ESortOrder sortOrder, DB::SortDirection direction)
{
    // Descending sort order is not actually supported in CHYT, but let's prepare for the moment it is.
    switch (sortOrder) {
        case ESortOrder::Ascending:
            return (direction == DB::SortDirection::ASCENDING ? EReadInOrderMode::Forward : EReadInOrderMode::Backward);
        case ESortOrder::Descending:
            return (direction == DB::SortDirection::DESCENDING ? EReadInOrderMode::Forward : EReadInOrderMode::Backward);
        default:
            YT_ABORT();
    }
}

////////////////////////////////////////////////////////////////////////////////

void extractTableExpressionSequentiallyImpl(const DB::QueryTreeNodePtr& joinTreeNode, std::vector<DB::QueryTreeNodePtr>& result)
{
    auto node_type = joinTreeNode->getNodeType();

    switch (node_type)
    {
        case DB::QueryTreeNodeType::TABLE:
        case DB::QueryTreeNodeType::QUERY:
        case DB::QueryTreeNodeType::UNION:
        case DB::QueryTreeNodeType::TABLE_FUNCTION: {
            result.push_back(joinTreeNode);
            break;
        }
        case DB::QueryTreeNodeType::ARRAY_JOIN: {
            auto & array_join_node = joinTreeNode->as<DB::ArrayJoinNode&>();
            extractTableExpressionSequentiallyImpl(array_join_node.getTableExpression(), result);
            break;
        }
        case DB::QueryTreeNodeType::JOIN: {
            auto & join_node = joinTreeNode->as<DB::JoinNode&>();
            extractTableExpressionSequentiallyImpl(join_node.getLeftTableExpression(), result);
            extractTableExpressionSequentiallyImpl(join_node.getRightTableExpression(), result);
            break;
        }
        default: {
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR,
                "Unexpected node type for table expression. Expected table, table function, query, union, join or array join. Actual {}",
                joinTreeNode->getNodeTypeName());
        }
    }
}

std::vector<DB::QueryTreeNodePtr> extractTableExpressionSequentially(const DB::QueryTreeNodePtr& joinTreeNode)
{
    std::vector<DB::QueryTreeNodePtr> result;
    extractTableExpressionSequentiallyImpl(joinTreeNode, result);
    return result;
}

////////////////////////////////////////////////////////////////////////////////

struct JoinKeyLists
{
    std::vector<DB::QueryTreeNodePtr> joinLeftKeys;
    std::vector<DB::QueryTreeNodePtr> joinRightKeys;

    void addNode(DB::JoinTableSide side, DB::QueryTreeNodePtr node) {
        auto& joinKeys = (side == DB::JoinTableSide::Left) ? joinLeftKeys : joinRightKeys;
        joinKeys.emplace_back(std::move(node));
    }
};

JoinKeyLists ParseJoinKeyColumns(const DB::QueryTreeNodePtr& queryNode, const DB::PlannerContextPtr& plannerContext)
{
    JoinKeyLists lists;

    const auto& joinNode = queryNode->as<DB::JoinNode&>();
    auto expressionNode = joinNode.getJoinExpression();

    if (joinNode.isUsingJoinExpression()) {
        auto & usingList = expressionNode->as<DB::ListNode&>();
        for (auto & usingNode : usingList.getNodes()) {
            auto& usingColumnNode = usingNode->as<DB::ColumnNode&>();
            auto& using_join_columns_list = usingColumnNode.getExpressionOrThrow()->as<DB::ListNode&>();
            auto& leftJoinColumnNode = using_join_columns_list.getNodes().at(0);
            auto& rightJoinColumnNode = using_join_columns_list.getNodes().at(1);
            lists.joinLeftKeys.push_back(leftJoinColumnNode);
            lists.joinRightKeys.push_back(rightJoinColumnNode);
        }
    } else {
        auto joinClauses = DB::buildJoinClausesAndActions(
            {}, {}, queryNode, plannerContext).join_clauses;

        for (const auto& clause : joinClauses) {
            const auto& leftExpressions = clause.getLeftKeyExpressionNodes();
            const auto& rightExpressions = clause.getRightKeyExpressionNodes();
            lists.joinLeftKeys.insert(lists.joinLeftKeys.end(), leftExpressions.begin(), leftExpressions.end());
            lists.joinRightKeys.insert(lists.joinRightKeys.end(), rightExpressions.begin(), rightExpressions.end());
        }
    }

    return lists;
}

////////////////////////////////////////////////////////////////////////////////

IStorageDistributorPtr GetStorage(const DB::QueryTreeNodePtr& tableExpression, DB::ContextPtr context)
{
    if (!tableExpression) {
        return nullptr;
    }

    DB::StoragePtr storage;
    auto tableExpressionNodeType = tableExpression->getNodeType();
    if (tableExpressionNodeType == DB::QueryTreeNodeType::TABLE) {
        storage = tableExpression->as<DB::TableNode&>().getStorage();
    } else if (tableExpressionNodeType == DB::QueryTreeNodeType::TABLE_FUNCTION) {
        storage = tableExpression->as<DB::TableFunctionNode&>().getStorage();
    } else {
        return nullptr;
    }

    // Reading through a materialized view reads its target table.
    if (auto materializedView = std::dynamic_pointer_cast<IStorageYtMaterializedView>(storage)) {
        return materializedView->ResolveTargetDistributor(context);
    }

    return std::dynamic_pointer_cast<IStorageDistributor>(storage);
}

////////////////////////////////////////////////////////////////////////////////

class TCheckInFunctionExistsVisitor
    : public DB::InDepthQueryTreeVisitor<TCheckInFunctionExistsVisitor>
{
public:
    explicit TCheckInFunctionExistsVisitor(DB::QueryTreeNodePtr joinTree)
        : JoinTree_(std::move(joinTree))
    { }

    void visitImpl(const DB::QueryTreeNodePtr& node)
    {
        auto* functionNode = node->as<DB::FunctionNode>();
        if (!functionNode) {
            return;
        }

        if (!DB::functionIsInOrGlobalInOperator(functionNode->getFunctionName())) {
            return;
        }
        if (functionNode->getArguments().getNodes().size() != 2) {
            THROW_ERROR_EXCEPTION("Wrong number of arguments passed to function %v",
                functionNode->getFunctionName())
                .With("number_of_arguments", functionNode->getArguments().getNodes().size());
        }

        auto rhs = functionNode->getArguments().getNodes()[1];
        if (rhs->getNodeType() == DB::QueryTreeNodeType::QUERY || rhs->getNodeType() == DB::QueryTreeNodeType::TABLE) {
            HasInOperator_ = true;
            return;
        }

        // CH deduplicates QueryTree nodes, making pointers to a single QueryTreeNode.
        // In case of IN function for secondary queries to work correctly, we must duplicate them back.
        for (auto& arg : functionNode->getArguments()) {
            if (DB::isNodePartOfTree(arg.get(), JoinTree_.get())) {
                arg = arg->clone();
            }
        }
    }

    bool needChildVisit(const DB::QueryTreeNodePtr&, const DB::QueryTreeNodePtr& childNode) const
    {
        if (HasInOperator_) {
            return false;
        }

        auto childNodeType = childNode->getNodeType();
        return !(childNodeType == DB::QueryTreeNodeType::QUERY || childNodeType == DB::QueryTreeNodeType::UNION);
    }

    bool HasInOperator() const
    {
        return HasInOperator_;
    }

private:
    const DB::QueryTreeNodePtr JoinTree_;
    bool HasInOperator_ = false;
};

class TCheckSimpleDistinctVisitor
    : public DB::InDepthQueryTreeVisitor<TCheckSimpleDistinctVisitor>
{
public:
    explicit TCheckSimpleDistinctVisitor(bool isDistinct)
        : IsDistinct_(isDistinct)
    { }

    void visitImpl(const DB::QueryTreeNodePtr& node)
    {
        if (auto* functionNode = node->as<DB::FunctionNode>()) {
            if (functionNode->isAggregateFunction()) {
                IsAggregated_ = true;
                OnlyAllowedAggregationFunctions_ &= IsAllowedAggregationFunction(*functionNode);
            } else if (auto function = functionNode->getFunction()) {
                OnlyDeterministicFunctions_ &= function->isDeterministic();
            }
        }
        if (node->getNodeType() == DB::QueryTreeNodeType::JOIN || node->getNodeType() == DB::QueryTreeNodeType::ARRAY_JOIN) {
            HasJoin_ = true;
        }
    }

    bool needChildVisit(const DB::QueryTreeNodePtr& /*parent*/, const DB::QueryTreeNodePtr& /*childNode*/)
    {
        return OnlyDeterministicFunctions_ && OnlyAllowedAggregationFunctions_ && !HasJoin_;
    }

    bool IsSimpleDistinctCase() const
    {
        return (IsDistinct_ || IsAggregated_) &&
            OnlyDeterministicFunctions_ &&
            OnlyAllowedAggregationFunctions_ &&
            !HasJoin_;
    }

private:
    static bool IsAllowedAggregationFunction(const DB::FunctionNode& node)
    {
        return
            node.getFunctionName() == "min" ||
            node.getFunctionName() == "max" ||
            node.getFunctionName() == "uniq" ||
            node.getFunctionName() == "uniqExact" ||
            node.getFunctionName() == "uniqCombined";
    }

    const bool IsDistinct_;

    bool IsAggregated_ = false;
    bool OnlyDeterministicFunctions_ = true;
    bool OnlyAllowedAggregationFunctions_ = true;
    bool HasJoin_ = false;
};

class TCheckMinMaxOptimizationVisitor
    : public DB::InDepthQueryTreeVisitor<TCheckMinMaxOptimizationVisitor>
{
public:
    void visitImpl(const DB::QueryTreeNodePtr& node)
    {
        if (auto* functionNode = node->as<DB::FunctionNode>()) {
            if (functionNode->getFunctionName() != "min" && functionNode->getFunctionName() != "max") {
                HasOnlyMinMax_ = false;
            } else {
                HasMinMax_ = true;
                auto arguments = functionNode->getArguments();
                if (arguments.getNodes().size() == 1 && arguments.getNodes()[0]->getNodeType() != DB::QueryTreeNodeType::COLUMN) {
                    OnlySimpleMinMax_ = false;
                }
            }
        }
        if (node->as<DB::ColumnNode>()) {
            // If we meet a column, it is outside of any function, see needChildVisit.
            HasOnlyMinMax_ = false;
        }
    }

    bool needChildVisit(const DB::QueryTreeNodePtr& parent, const DB::QueryTreeNodePtr& /*childNode*/) const
    {
        return HasOnlyMinMax_ && OnlySimpleMinMax_ && !parent->as<DB::FunctionNode>();
    }

    bool EnableMinMaxOptimization() const
    {
        return HasOnlyMinMax_ && HasMinMax_ && OnlySimpleMinMax_;
    }

private:
    bool HasOnlyMinMax_ = true;
    bool OnlySimpleMinMax_ = true;
    bool HasMinMax_ = false;
};

DB::ASTSetQuery& GetOrCreateSelectSettings(DB::ASTSelectQuery* select)
{
    if (!select->settings()) {
        auto settings = std::make_shared<DB::ASTSetQuery>();
        settings->is_standalone = false;
        select->setExpression(DB::ASTSelectQuery::Expression::SETTINGS, std::move(settings));
    }

    return select->settings()->as<DB::ASTSetQuery&>();
}

void ResetNestedPagination(DB::IAST* node, bool parentHasProfile)
{
    checkStackSize();
    if (auto* select = node->as<DB::ASTSelectQuery>(); select && (parentHasProfile || select->settings())) {
        auto& changes = GetOrCreateSelectSettings(select).changes;
        std::erase_if(changes, [] (const DB::SettingChange& change) {
            return change.name == "limit" || change.name == "offset";
        });

        // The analyzer consumes inherited pagination at the next SELECT.
        if (parentHasProfile) {
            changes.insert(changes.end(), {{"limit", 0u}, {"offset", 0u}});
        }

        parentHasProfile = changes.tryGet("profile");
        if (changes.empty()) {
            select->setExpression(DB::ASTSelectQuery::Expression::SETTINGS, nullptr);
        }
    }

    for (const auto& child : node->children) {
        ResetNestedPagination(child.get(), parentHasProfile);
    }
}

int ConvertSortDirectionToInt(DB::SortDirection sortDirection)
{
    return sortDirection == DB::SortDirection::ASCENDING ? 1 : -1;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TSecondaryQueryBuilder::TSecondaryQueryBuilder(
    DB::ContextPtr context,
    const NLogging::TLogger& logger,
    DB::QueryTreeNodePtr query,
    const std::vector<TSubquerySpec>& operandSpecs,
    TBoundJoinOptions boundJoinOptions)
    : Logger(logger)
    , Context_(std::move(context))
    , Query_(std::move(query))
    , OperandSpecs_(operandSpecs)
    , BoundJoinOptions_(std::move(boundJoinOptions))
{ }

TSecondaryQuery TSecondaryQueryBuilder::CreateSecondaryQuery(
    const TRange<TSubquery>& threadSubqueries,
    const TQueryInput& queryInput,
    int subqueryIndex,
    i64 inputStreamCount,
    bool isCompleteSubquery,
    bool isLastSubquery)
{
    auto Logger = this->Logger.WithTag("SubqueryIndex", subqueryIndex);

    i64 totalRowCount = 0;
    i64 totalDataWeight = 0;
    i64 totalChunkCount = 0;
    for (const auto& subquery : threadSubqueries) {
        YT_TLOG_DEBUG("Thread subquery")
            .With("Cookie", subquery.Cookie)
            .With("LowerBound", subquery.Bounds.first)
            .With("UpperBound", subquery.Bounds.second)
            .With("StripeListStatistics", subquery.StripeList->GetAggregateStatistics());

        const auto& stripeListStatistics = subquery.StripeList->GetAggregateStatistics();
        totalRowCount += stripeListStatistics.RowCount;
        totalDataWeight += stripeListStatistics.DataWeight;
        totalChunkCount += stripeListStatistics.ChunkCount;
    }

    YT_TLOG_DEBUG("Creating secondary query")
        .With("ThreadSubqueryCount", threadSubqueries.size())
        .With("TotalDataWeight", totalDataWeight)
        .With("TotalRowCount", totalRowCount)
        .With("TotalChunkCount", totalChunkCount);

    DB::Scalars scalars;
    for (int index = 0; index < std::ssize(OperandSpecs_); ++index) {
        std::vector<TChunkStripePtr> stripes;
        for (const auto& subquery : threadSubqueries) {
            stripes.emplace_back(subquery.StripeList->Stripes()[index]);
        }

        auto spec = OperandSpecs_[index];
        spec.SubqueryIndex = subqueryIndex;
        spec.InputStreamCount = inputStreamCount;
        spec.InputSpecsTruncated = !isCompleteSubquery;

        if (!spec.QuerySettings->Execution->EnableMinMaxOptimization || !spec.TableStatistics.has_value()) {
            FillDataSliceDescriptors(spec.InputSpecs, queryInput, TRange(stripes));
        }

        auto protoSpec = NYT::ToProto<NProto::TSubquerySpec>(spec);
        auto encodedSpec = protoSpec.SerializeAsString();

        YT_TLOG_DEBUG("Serializing subquery spec")
            .With("TableIndex", index)
            .With("SpecLength", encodedSpec.size());

        std::string scalarName = Format("yt_table_%v", index);
        scalars[scalarName] = DB::Block{{
            DB::DataTypeString().createColumnConst(1, std::string(encodedSpec)),
            std::make_shared<DB::DataTypeString>(),
            "scalarName",
        }};
    }

    YT_VERIFY(isCompleteSubquery || !BoundJoinOptions_.FilterJoinedSubqueryBySortKey);
    auto secondaryQuery = Query_;
    if (isCompleteSubquery && BoundJoinOptions_.FilterJoinedSubqueryBySortKey && !threadSubqueries.empty()) {
        // TODO(max42): this comparator should be created beforehand.
        TComparator comparator(std::vector<ESortOrder>(BoundJoinOptions_.JoinRightKeyExpressions.size(), ESortOrder::Ascending));

        TOwningKeyBound lowerBound;
        TOwningKeyBound upperBound;

        if (BoundJoinOptions_.RightOrFullJoin) {
            // For right or full join we need to distribute all rows
            // even if they do not match to anything in left table.
            if (PreviousUpperBound_) {
                lowerBound = PreviousUpperBound_.Invert();
            }
            if (!isLastSubquery) {
                upperBound = threadSubqueries.Back().Bounds.second;
            }
            PreviousUpperBound_ = upperBound;
        } else {
            lowerBound = threadSubqueries.Front().Bounds.first;
            upperBound = threadSubqueries.Back().Bounds.second;
        }

        if (lowerBound && upperBound) {
            YT_VERIFY(comparator.CompareKeyBounds(lowerBound, upperBound) <= 0);
        }
        secondaryQuery = AddBoundConditionToJoinedSubquery(secondaryQuery, BoundJoinOptions_.JoinRightTableExpression, lowerBound, upperBound);
    }

    auto secondaryQueryAst = DB::queryNodeToDistributedSelectQuery(secondaryQuery);
    ResetNestedPagination(secondaryQueryAst.get(), /*parentHasProfile*/ false);

    // A worker profile can restore pagination already folded into the SELECT.
    auto& settings = GetOrCreateSelectSettings(secondaryQueryAst->as<DB::ASTSelectQuery>());
    settings.default_settings = {"limit", "offset"};

    YT_TLOG_DEBUG("Query was created")
        .With("NewQuery", *secondaryQueryAst);

    return {
        .Query = std::move(secondaryQueryAst),
        .Scalars = std::move(scalars),
    };
}

DB::QueryTreeNodePtr TSecondaryQueryBuilder::AddBoundConditionToJoinedSubquery(
    DB::QueryTreeNodePtr query,
    DB::QueryTreeNodePtr joinedTableExpression,
    TOwningKeyBound lowerBound,
    TOwningKeyBound upperBound)
{
    YT_TLOG_DEBUG("Adding bound condition to joined subquery")
        .With("LowerLimit", lowerBound)
        .With("UpperLimit", upperBound);

    auto createBoundCondition = [&] (const auto& bound) -> DB::ASTPtr {
        if (bound.IsUniversal()) {
            return std::make_shared<DB::ASTLiteral>(true);
        }
        if (bound.IsEmpty()) {
            return std::make_shared<DB::ASTLiteral>(false);
        }

        auto boundLiterals = UnversionedRowToFields(bound.Prefix, *BoundJoinOptions_.JoinLeftTableExpressionSchema);
        // The bound is not universal nor empty, so it should contain at least one literal.
        YT_VERIFY(!boundLiterals.empty());

        int literalsSize = boundLiterals.size();

        // TODO(buyval01): pass already converted to ast expressions to query builder
        std::vector<DB::ASTPtr> joinKeyExpressions;
        auto keyColumnCount = std::ssize(BoundJoinOptions_.JoinRightKeyExpressions);
        joinKeyExpressions.reserve(keyColumnCount);
        std::transform(
            BoundJoinOptions_.JoinRightKeyExpressions.begin(),
            BoundJoinOptions_.JoinRightKeyExpressions.end(),
            std::back_inserter(joinKeyExpressions),
            [](const DB::QueryTreeNodePtr& expression) { return expression->toAST(); });

        if (literalsSize < keyColumnCount) {
            joinKeyExpressions.resize(literalsSize);
        }

        auto condition = CreateKeyComparison(
            (bound.IsUpper ? "less" : "greater"),
            /*isOrEquals*/ bound.IsInclusive,
            std::move(joinKeyExpressions),
            std::move(boundLiterals),
            /*careAboutNulls*/ BoundJoinOptions_.CareAboutNullsInBoundCondition);

        return condition;
    };

    DB::ASTs conjunctionArgs = {};

    if (lowerBound) {
        YT_VERIFY(!lowerBound.IsUpper);
        conjunctionArgs.emplace_back(createBoundCondition(lowerBound));
    }

    if (upperBound) {
        YT_VERIFY(upperBound.IsUpper);
        conjunctionArgs.emplace_back(createBoundCondition(upperBound));
    }

    if (conjunctionArgs.empty()) {
        return query;
    }

    DB::ASTPtr boundConditions = DB::makeASTForLogicalAnd(std::move(conjunctionArgs));

    YT_TLOG_TRACE("Bound conditions generated")
        .With("LowerBound", lowerBound)
        .With("UpperBound", upperBound)
        .With("Conditions", *boundConditions);

    // Adding where condition into existing table expression is difficult or impossible because of:
    // 1. Table expression is a table function (e.g. numberes(10)) or not-yt table identifier (e.g. system.clique).
    // 2. Table expression is a subquery with complex structure with unions (e.g. ((select 1) union (select 1 union select 2)) ).
    // 3. Key column names could be qualified with subquery alias (e.g. (...) as a join (...) as b on a.x = b.y).
    //    This alias is not accessible inside the subquery.
    // The simplest way to add conditions in such expressions is to wrap them with 'select * from <table expression>'.
    auto newTableExpressionNode = std::make_shared<DB::QueryNode>(DB::Context::createCopy(Context_));

    auto selectListNode = std::make_shared<DB::ListNode>();
    selectListNode->getNodes().push_back(std::make_shared<DB::MatcherNode>());
    newTableExpressionNode->getProjectionNode() = std::move(selectListNode);
    newTableExpressionNode->getWhere() = DB::buildQueryTree(std::move(boundConditions), Context_);
    newTableExpressionNode->getJoinTree() = joinedTableExpression->clone();
    newTableExpressionNode->setIsSubquery(true);
    newTableExpressionNode->setAlias(joinedTableExpression->getAlias());

    return query->cloneAndReplace(joinedTableExpression, std::move(newTableExpressionNode));
}

////////////////////////////////////////////////////////////////////////////////

TQueryAnalyzer::TQueryAnalyzer(
    DB::ContextPtr context,
    const TStorageContext* storageContext,
    const DB::SelectQueryInfo& queryInfo,
    const TLogger& logger,
    bool onlyAnalyze,
    bool hasVirtualColumns)
    : DB::WithContext(std::move(context))
    , StorageContext_(storageContext)
    , Logger(logger)
    , OnlyAnalyze_(onlyAnalyze)
    , HasVirtualColumns_(hasVirtualColumns)
    , QueryInfo_(queryInfo)
{
    // When the query is not processed by InterpreterSelectQueryAnalyzer,
    // SelectQueryInfo does not contain query_tree and planner_context.
    // So we initialize them ourselves.
    if (!QueryInfo_.query_tree) {
        auto interperter = DB::InterpreterSelectQueryAnalyzer(
            QueryInfo_.query,
            getContext(),
            DB::SelectQueryOptions().analyze());
        QueryInfo_.query_tree = interperter.getQueryTree();
        QueryInfo_.planner_context  = interperter.getPlanner().getPlannerContext();
    }
    ParseQuery();
}

void TQueryAnalyzer::InferSortedJoinKeyColumns(bool needSortedPool)
{
    YT_VERIFY(Join_ && !CrossJoin_ && !Storages_.empty());

    const auto& leftStorage = Storages_[0];
    const auto& rightStorage = (Storages_.size() > 1 ? Storages_[1] : nullptr);

    const auto& leftTableSchema = *leftStorage->GetSchema();
    const auto& rightTableSchema = (rightStorage ? *rightStorage->GetSchema() : TTableSchema());

    auto* queryNode = QueryInfo_.query_tree->as<DB::QueryNode>();
    YT_VERIFY(queryNode);

    // We need to extract the leftmost JoinNode of the connection tree.
    auto tableExpressionsStack = DB::buildTableExpressionsStack(queryNode->getJoinTree());
    YT_VERIFY(tableExpressionsStack.size() >= 3 && tableExpressionsStack[2]->getNodeType() == DB::QueryTreeNodeType::JOIN);
    auto joinNode = tableExpressionsStack[2];

    auto keyLists = ParseJoinKeyColumns(joinNode, QueryInfo_.planner_context);
    const auto& joinLeftKeys = keyLists.joinLeftKeys;
    const auto& joinRightKeys = keyLists.joinRightKeys;

    // This condition fails sometimes in multiple join due to a bug in ClickHouse.
    // https://github.com/ClickHouse/ClickHouse/issues/29734
    // CHYT-679
    // Throw an exception instead of YT_VERIFY to avoid a clique crash until the bug is fixed.
    // YT_VERIFY(joinLeftKeys.size() == joinRightKeys.size());
    if (joinLeftKeys.size() != joinRightKeys.size()) {
        THROW_ERROR_EXCEPTION("Unexpected join condition; see CHYT-679 for more details");
    }

    int joinKeySize = joinLeftKeys.size();

    auto getKeyColumnToPositionMap = [] (const TTableSchema& tableSchema) {
        THashMap<TString, int> nameToPosition;

        for (int index = 0; index < tableSchema.GetKeyColumnCount(); ++index) {
            const auto& column = tableSchema.Columns()[index];
            auto [_, inserted] = nameToPosition.emplace(column.Name(), index);
            YT_ASSERT(inserted);
        }
        return nameToPosition;
    };

    auto leftKeyPositionMap = getKeyColumnToPositionMap(leftTableSchema);
    auto rightKeyPositionMap = getKeyColumnToPositionMap(rightTableSchema);

    auto getKeyColumnPosition = [] (const THashMap<TString, int>& positionMap, const TString& name) {
        auto it = positionMap.find(name);
        return (it == positionMap.end()) ? -1 : it->second;
    };

    auto checkTableSorted = [&] (int tableIndex) {
        const auto& storage = Storages_[tableIndex];
        YT_VERIFY(storage);
        const auto& tableExpression = TableExpressions_[tableIndex];
        const auto& underlyingTables = storage->GetTables();

        const char* errorPrefix = (TwoYTTableJoin_? "Invalid sorted JOIN" : "Invalid RIGHT or FULL JOIN");

        if (underlyingTables.size() != 1) {
            THROW_ERROR_EXCEPTION(
                "%v: joining concatenation of multiple tables is not supported; "
                "you can suppress this error at cost of possible performance degradation "
                "by wrapping the table into subquery",
                errorPrefix)
                .With("table_expression", tableExpression->formatASTForErrorMessage())
                .With("table_index", tableIndex)
                .With("underlying_table_count", underlyingTables.size())
                .With("docs", "https://ytsaurus.tech/docs/en/user-guide/data-processing/chyt/queries/joins");
        }

        const auto& path = underlyingTables.front()->Path;
        const auto& schema = *storage->GetSchema();

        if (!schema.IsSorted()) {
            THROW_ERROR_EXCEPTION(
                "%v: table %Qv is not sorted; "
                "you can suppress this error at cost of possible performance degradation "
                "by wrapping the table into subquery",
                errorPrefix,
                path)
                .With("table_index", tableIndex)
                .With("docs", "https://ytsaurus.tech/docs/en/user-guide/data-processing/chyt/queries/joins");
        }
    };

    THashSet<TString> matchedLeftKeyNames;
    // For better error messages.
    std::vector<std::pair<DB::ASTPtr, DB::ASTPtr>> unmatchedKeyPairs;
    // Map for every key column from the left table schema to corresponding key expression from right table expression.
    // Make sense only when joined table is not YT-table.
    std::vector<DB::QueryTreeNodePtr> joinKeyExpressions(leftTableSchema.GetKeyColumnCount());

    if (TwoYTTableJoin_ ) {
        // Two YT table join always requires sorted pool.
        YT_VERIFY(needSortedPool);

        // Both tables should be sorted and simple (concatYtTables is forbidden).
        checkTableSorted(/*tableIndex*/ 0);
        checkTableSorted(/*tableIndex*/ 1);

        for (int index = 0; index < joinKeySize; ++index) {
            const auto* leftKeyColumn = joinLeftKeys[index]->as<DB::ColumnNode>();
            const auto* rightKeyColumn = joinRightKeys[index]->as<DB::ColumnNode>();

            // Cannot match expressions.
            if (!leftKeyColumn || !rightKeyColumn) {
                unmatchedKeyPairs.emplace_back(joinLeftKeys[index]->toAST(), joinRightKeys[index]->toAST());
                continue;
            }

            int leftKeyPosition = getKeyColumnPosition(leftKeyPositionMap, TString(leftKeyColumn->getColumnName()));
            int rightKeyPosition = getKeyColumnPosition(rightKeyPositionMap, TString(rightKeyColumn->getColumnName()));

            // Cannot match keys in different positions.
            if (leftKeyPosition == -1 || rightKeyPosition == -1 || leftKeyPosition != rightKeyPosition) {
                unmatchedKeyPairs.emplace_back(joinLeftKeys[index]->toAST(), joinRightKeys[index]->toAST());
                continue;
            }

            matchedLeftKeyNames.emplace(leftKeyColumn->getColumnName());
        }
    } else {
        bool leftTableSorted = leftTableSchema.IsSorted() && (leftStorage->GetTables().size() == 1);

        // If sorted pool is not necessary, prevent throwing an error.
        // Otherwise, checkTableSorted will produce proper error.
        if (!leftTableSorted && !needSortedPool) {
            return;
        }
        checkTableSorted(/*tableIndex*/ 0);

        for (int index = 0; index < joinKeySize; ++index) {
            const auto* leftKeyColumn = joinLeftKeys[index]->as<DB::ColumnNode>();
            // TODO(dakovalkov): Check that expression is deterministic.
            const auto& rightKeyExpression = joinRightKeys[index];

            if (!leftKeyColumn) {
                unmatchedKeyPairs.emplace_back(joinLeftKeys[index]->toAST(), joinRightKeys[index]->toAST());
                continue;
            }

            int keyPosition = getKeyColumnPosition(leftKeyPositionMap, TString(leftKeyColumn->getColumnName()));
            // Not a key column, ignore it.
            if (keyPosition == -1) {
                unmatchedKeyPairs.emplace_back(joinLeftKeys[index]->toAST(), joinRightKeys[index]->toAST());
                continue;
            }

            matchedLeftKeyNames.emplace(leftKeyColumn->getColumnName());

            joinKeyExpressions[keyPosition] = rightKeyExpression;
        }
    }

    int matchedKeyPrefixSize = 0;

    for (int index = 0; index < leftTableSchema.GetKeyColumnCount(); ++index) {
        const auto& column = leftTableSchema.Columns()[index];
        if (!matchedLeftKeyNames.contains(column.Name())) {
            break;
        }
        ++matchedKeyPrefixSize;
    }

    int ascendingPrefix = GetAscendingKeyPrefixLength(leftTableSchema);
    if (TwoYTTableJoin_) {
        ascendingPrefix = std::min(ascendingPrefix, GetAscendingKeyPrefixLength(rightTableSchema));
    }
    matchedKeyPrefixSize = std::min(matchedKeyPrefixSize, ascendingPrefix);

    if (matchedKeyPrefixSize == 0) {
        YT_TLOG_DEBUG("As a result of the inferring sorted join key columns, the key turned out to be empty")
            .With("MatchedLeftKeyNames", matchedLeftKeyNames)
            .With("LeftKeyPositionMap", leftKeyPositionMap)
            .With("RightKeyPositionMap", rightKeyPositionMap)
            .With("UnmatchedKeyPairs", unmatchedKeyPairs)
            .With("JoinKeySize", joinKeySize);

        return;
    }

    KeyColumnCount_ = matchedKeyPrefixSize;
    JoinedByKeyColumns_ = true;

    // Save key expressions from joined table in order to use it for creating bound conditions later.
    if (!TwoYTTableJoin_) {
        joinKeyExpressions.resize(matchedKeyPrefixSize);
        JoinKeyRightExpressions_ = std::move(joinKeyExpressions);
    }
}

void TQueryAnalyzer::ParseQuery()
{
    YT_TLOG_DEBUG("Analyzing query")
        .With("Query", QueryInfo_.query_tree->toAST());

    // We need to collect the table expression data before calling buildQueryTreeForShard,
    // because the pointers to the table expression nodes will change and we won't be able to find them.
    auto tableExpressionNodes = DB::extractTableExpressions(
        QueryInfo_.query_tree->as<DB::QueryNode&>().getJoinTree());
    for (auto& tableExpression : tableExpressionNodes) {
        auto* tableExpressionData = QueryInfo_.planner_context->getTableExpressionDataOrNull(tableExpression);
        TableExpressionDataPtrs_.emplace_back(tableExpressionData);
    }

    if (!OnlyAnalyze_) {
        QueryInfo_.query_tree = DB::buildQueryTreeForShard(QueryInfo_.planner_context, QueryInfo_.query_tree->clone());
        QueryInfo_.query = DB::queryNodeToSelectQuery(QueryInfo_.query_tree);
    }

    auto* selectQuery = QueryInfo_.query_tree->as<DB::QueryNode>();

    TCheckInFunctionExistsVisitor visitor(selectQuery->getJoinTree());
    visitor.visit(QueryInfo_.query_tree);
    HasInOperator_ = visitor.HasInOperator();

    const auto& settings = StorageContext_->Settings;

    if (settings->Execution->EnableOptimizeDistinctRead) {
        TCheckSimpleDistinctVisitor simpleDistinctVisitor(selectQuery->isDistinct());
        simpleDistinctVisitor.visit(QueryInfo_.query_tree);
        NeedOnlyDistinct_ = simpleDistinctVisitor.IsSimpleDistinctCase();
    }

    auto tableExpressionsStack = DB::buildTableExpressionsStack(selectQuery->getJoinTree());

    if (settings->Execution->EnableMinMaxOptimization && tableExpressionsStack.size() == 1 && !HasVirtualColumns_) {
        TCheckMinMaxOptimizationVisitor minMaxVisitor;
        minMaxVisitor.visit(QueryInfo_.query_tree);
        EnableMinMaxOptimization_ = minMaxVisitor.EnableMinMaxOptimization();
    }

    for (int index = 0; index < std::ssize(tableExpressionsStack); ++index) {
        auto tableExpression = tableExpressionsStack[index];
        auto tableExpressionNodeType = tableExpression->getNodeType();

        if (tableExpressionNodeType == DB::QueryTreeNodeType::ARRAY_JOIN) {
            // First element should always be a table expression.
            YT_VERIFY(index != 0);
            // ArrayJoin is always the last node in a JoinTree.
            // Therefore, we can break the loop at this point.
            break;
        }

        if (tableExpressionNodeType == DB::QueryTreeNodeType::CROSS_JOIN) {
            YT_TLOG_DEBUG("Query is a cross join");
            Join_ = true;
            CrossJoin_ = true;
        }
        if (tableExpressionNodeType == DB::QueryTreeNodeType::JOIN) {
            Join_ = true;
            const auto& joinNode = tableExpression->as<DB::JoinNode&>();
            if (joinNode.getLocality() == DB::JoinLocality::Global) {
                YT_TLOG_DEBUG("Table expression is a global join")
                    .With("Index", index);
                GlobalJoin_ = true;
            }
            auto joinKind = joinNode.getKind();
            if (joinKind == DB::JoinKind::Right || joinKind == DB::JoinKind::Full) {
                YT_TLOG_DEBUG("Query is a right or full join");
                RightOrFullJoin_ = true;
            }
        }

        // When distributing requests, we can only affect the execution of the first join,
        // so after it, the other parts in the JoinTree can be ignored.
        if (Join_) {
            break;
        }

        TableExpressions_.emplace_back(tableExpression);
    }

    // An n-ary CROSS_JOIN emits all operands before its single join marker.
    // Keep only the first pair since this analyzer handles the first join.
    if (CrossJoin_ && TableExpressions_.size() > 2) {
        TableExpressions_.resize(2);
    }

    YT_VERIFY(TableExpressions_.size() >= 1 && TableExpressions_.size() <= 2);
    auto context = getContext();
    for (size_t tableExpressionIndex = 0; tableExpressionIndex < TableExpressions_.size(); ++tableExpressionIndex) {
        const auto& tableExpression = TableExpressions_[tableExpressionIndex];

        auto storage = GetStorage(tableExpression, context);
        if (storage) {
            YT_TLOG_DEBUG("Table expression corresponds to TStorageDistributor")
                .With("TableExpression", tableExpression->toAST());
            Storages_.emplace_back(storage);
        } else {
            YT_TLOG_DEBUG("Table expression does not correspond to TStorageDistributor")
                .With("TableExpression", tableExpression->toAST());
        }
    }

    YT_VERIFY(!Storages_.empty());

    // In the case of a global join, the second table will materialize on read.
    // Therefore, there is no need to consider it as a table in further analysis.
    if (Storages_.size() == 2 && GlobalJoin_) {
        Storages_.pop_back();
    }

    if (Storages_.size() == 2) {
        if (!CrossJoin_) {
            YT_TLOG_DEBUG("Query is a two-YT-table join");
            TwoYTTableJoin_ = true;
        } else {
            YT_TLOG_DEBUG("Query is a two-YT-table cross join; considering this as a single YT table join");
            TwoYTTableJoin_ = false;
            TableExpressions_.pop_back();
            Storages_.pop_back();
        }
    }
    SecondaryQueryOperandCount_ = Storages_.size();
    TableExpressionDataPtrs_.resize(TableExpressions_.size());

    YT_TLOG_DEBUG("Extracted table expressions from query")
        .With("Query", *QueryInfo_.query)
        .With("TableExpressionCount", TableExpressions_.size())
        .With("YtTableCount", Storages_.size())
        .With("IsJoin", Join_)
        .With("IsGlobalJoin", GlobalJoin_)
        .With("IsRightOrFullJoin", RightOrFullJoin_)
        .With("IsCrossJoin", CrossJoin_);
}

DB::QueryProcessingStage::Enum TQueryAnalyzer::GetOptimizedQueryProcessingStage() const
{
    if (!Prepared_) {
        THROW_ERROR_EXCEPTION("Query analyzer is not prepared but GetOptimizedQueryProcessingStage method is already called; "
            "this is a bug; please, file an issue in CHYT queue");
    }

    if (!OptimizedQueryProcessingStage_) {
        const auto& settings = StorageContext_->Settings;
        if (!settings->Execution->OptimizeQueryProcessingStage) {
            THROW_ERROR_EXCEPTION(
                "setting chyt.execution.optimize_query_processing_stage is not set "
                "but we're trying to optimize stage; "
                "this is a bug; please, file an issue in CHYT queue");
        }
        THROW_ERROR_EXCEPTION(
            "Unexpected call to get optimized query processing stage; "
            "this is a bug; please, file an issue in CHYT queue");
    }
    return *OptimizedQueryProcessingStage_;
}

EReadInOrderMode TQueryAnalyzer::GetReadInOrderMode() const
{
    if (!Prepared_) {
        THROW_ERROR_EXCEPTION("Query analyzer is not prepared, but GetReadInOrderMode method is already called; "
            "this is a bug; please, file an issue in the relevant queue");
    }

    return ReadInOrderMode_;
}

void TQueryAnalyzer::OptimizeQueryProcessingStage()
{
    const auto& settings = StorageContext_->Settings;

    const auto& queryNode = QueryInfo_.query_tree->as<DB::QueryNode&>();
    const auto& storage = Storages_[0];

    bool allowPoolSwitch = settings->Execution->AllowSwitchToSortedPool;
    bool allowKeyCut = settings->Execution->AllowKeyTruncating;

    // We can always execute query up to WithMergeableState.
    OptimizedQueryProcessingStage_ = DB::QueryProcessingStage::WithMergeableState;

    // Some checks from native CH routine.
    if (queryNode.isGroupByWithTotals() || queryNode.isGroupByWithRollup() || queryNode.isGroupByWithCube()) {
        return;
    }
    if (DB::hasWindowFunctionNodes(QueryInfo_.query_tree)) {
        return;
    }
    if (getContext()->getSettingsRef()[DB::Setting::extremes]) {
        return;
    }

    bool isSingleTableWithoutRanges = (storage->GetTables().size() == 1)
        && !storage->GetTables()[0]->Path.HasNontrivialRanges();
    int keyColumnCount = KeyColumnCount_;

    auto processAggregationKeyNode = [&] (const DB::QueryTreeNodePtr& keyNode) {
        // Multiple tables and explicit ranges may produce overlapping or unordered slices.
        // SortedPool requires monotonic bounds within each input stream.
        // TODO(dakovalkov): Theoretically, the optimization is still possible,
        // but we need to overthink SortedPool logic.
        if (!isSingleTableWithoutRanges) {
            return false;
        }

        int usedKeyColumnCount = GetUsedKeyPrefixSize(keyNode, storage->GetSchema());

        bool canOptimize = (usedKeyColumnCount > 0)
            && (keyColumnCount > 0 || allowPoolSwitch)
            && (keyColumnCount <= usedKeyColumnCount || allowKeyCut);

        if (canOptimize) {
            if (keyColumnCount) {
                keyColumnCount = std::min(keyColumnCount, usedKeyColumnCount);
            } else {
                keyColumnCount = usedKeyColumnCount;
            }
        }

        return canOptimize;
    };

    bool hasAggregates = hasAggregateFunctionNodes(QueryInfo_.query_tree);

    // Simple aggregation without groupBy, e.g. 'select avg(x) from table'.
    if (hasAggregates && !queryNode.hasGroupBy()) {
        return;
    }
    if (queryNode.hasGroupBy() && !processAggregationKeyNode(queryNode.getGroupByNode())) {
        return;
    }
    if (queryNode.isDistinct() && !processAggregationKeyNode(queryNode.getProjectionNode())) {
        return;
    }
    if (queryNode.hasLimitBy() && !processAggregationKeyNode(queryNode.getLimitByNode())) {
        return;
    }

    for (const auto& node : queryNode.getOrderBy().getNodes()) {
        // For a query such as
        // ```ORDER BY ... WITH FILL FROM 0 TO 100 LIMIT 100```
        // the first worker can fill the entire limit before later ranges contribute real rows.
        if (node->as<DB::SortNode>()->withFill()) {
            return;
        }
    }

    // All aggregations can be performed on instances, switching to 'AfterAggregation' stage.
    YT_VERIFY(KeyColumnCount_ == 0 || keyColumnCount <= KeyColumnCount_);
    KeyColumnCount_ = keyColumnCount;
    if (!JoinKeyRightExpressions_.empty()) {
        JoinKeyRightExpressions_.resize(KeyColumnCount_);
    }
    OptimizedQueryProcessingStage_ = DB::QueryProcessingStage::WithMergeableStateAfterAggregationAndLimit;

    if (queryNode.hasLimit() || queryNode.hasOffset() || queryNode.hasOrderBy()) {
        return;
    }

    // Query does not contain Limit/OrderBy clauses, the result is complete.
    OptimizedQueryProcessingStage_ = DB::QueryProcessingStage::Complete;
}

void TQueryAnalyzer::InferReadInOrderModeAndSortDescription(bool assumeNoNullKeys, bool assumeNoNanKeys)
{
    auto* queryNode = QueryInfo_.query_tree->as<DB::QueryNode>();

    // Read in order is forbidden in JOINs and queries with aggregation.
    // It might be useful in some of these cases, but that is a question for another day.
    if (Join_ || queryNode->hasGroupBy() || queryNode->hasHaving() || queryNode->hasWindow() || queryNode->hasLimitBy()) {
        // TODO(ivanzhukov): Support joins (at least of two sorted YT tables) and other stuff if possible.
        return;
    }

    // Read in order makes no sense without requested order.
    // Native CH optimizations will do the trick.
    if (!queryNode->hasOrderBy()) {
        return;
    }

    // Read in order makes no sense without any limits specified.
    // The whole table will probably be read anyway.
    if (!queryNode->hasLimit() && !getContext()->getSettingsRef()[DB::Setting::limit]) {
        // TODO(ivanzhukov): Optimize chunk readers so that reading data in order (even with no limit) has no drawbacks.
        return;
    }

    YT_VERIFY(Storages_.size() == 1);
    const auto& storage = Storages_[0];
    const auto& tables = storage->GetTables();
    if (tables.size() > 1) {
        // If we have multiple sorted tables with the same schema, e.g. `SELECT * FROM concatYtTables(t1, t2) ORDER BY ...`,
        // then data from them could overlap.
        // TODO(ivanzhukov): (CHYT-1470) If tables' chunks don't overlap (even if tables themselves overlap), we still could read in order.
        return;
    }
    const auto& table = tables[0];
    if (table->EnableDynamicStoreRead) {
        // Since data is simultaneously read from two 'storages' (a persistent one and from RAM) we can't guarantee
        // that the resulting stream would be sorted.
        return;
    }
    if (table->Path.HasNontrivialRanges()) {
        // Technically user-specified slices could overlap, e.g. `SELECT * FROM "//path/to/table[#1:#10, #2:#11, #3:#12]"`
        // TODO(ivanzhukov): If row ranges don't actually overlap, still produce sort description and read-in-order mode.
        return;
    }

    const auto& schema = storage->GetSchema();
    // If the underlying table is not sorted we cannot help in any way.
    if (!schema->IsSorted()) {
        return;
    }

    auto commonDirection = EReadInOrderMode::None;

    // Columns from the ORDER BY clause must form a prefix of the table's primary key.
    if (std::ssize(queryNode->getOrderBy().getNodes()) > GetAscendingKeyPrefixLength(*schema)) {
        return;
    }

    DB::SortDescription sortDescription;
    for (const auto& [columnIndex, orderByElementNode] : Enumerate(queryNode->getOrderBy().getNodes())) {
        auto orderBySortNode = orderByElementNode->as<DB::SortNode>();

        auto orderByColumnNode = orderBySortNode->getExpression()->as<DB::ColumnNode>();
        // Functions are not supported. It is possible, but I do not think there is much use.
        if (!orderByColumnNode) {
            return;
        }

        // Correct index range and sort order presence is guaranteed by the key column count above.
        const auto& schemaColumn = schema->Columns()[columnIndex];
        YT_VERIFY(schemaColumn.SortOrder());

        // Columns from the ORDER BY clause must form a prefix of the table's primary key.
        if (orderByColumnNode->getColumnName() != schemaColumn.Name()) {
            return;
        }

        // Column is sorted by a custom alphabet, so there's a very small chance that physical data is already sorted that way.
        // TODO(ivanzhukov): Probability is small, but not zero. Check that data could conform to a custom collator.
        if (orderBySortNode->getCollator()) {
            return;
        }

        // All requested directions must align and form either a forward or backward read of the underlying table.
        auto columnDirection = GetReadInOrderColumnDirection(*schemaColumn.SortOrder(), orderBySortNode->getSortDirection());
        if (commonDirection == EReadInOrderMode::None) {
            commonDirection = columnDirection;
        } else if (commonDirection != columnDirection) {
            return;
        }

        // In YT, NULL values compare less than any other values. In ClickHouse, NULL value placement
        // depends solely on the placement requested in the query, which defaults to NULLS LAST.
        // Since we combine both YT and CH sorting in this mode, there is only one acceptable direction
        // depending on the requested sort order. Otherwise, we cannot use this mode, except in cases
        // when we know that no NULLS are present. We check all of this below.

        bool isFloat = IsFloatingPointType(schemaColumn.CastToV1Type());
        bool isRequired = schemaColumn.Required();

        bool couldHaveNulls = !isRequired && !assumeNoNullKeys;
        bool couldHaveNans = isFloat && !assumeNoNanKeys;

        // Sadly, with both NANs and NULLs we are just screwed. In YT NAN values are larger than any others,
        // but in CHYT they are always placed together with NULLs. These two approaches contradict each other,
        // so we cannot optimize.
        if (couldHaveNulls && couldHaveNans) {
            return;
        }

        // The value of nulls_direction is equal to direction for NULLS LAST and to the opposite
        // of direction for NULLS FIRST.
        auto nullsDirection = orderBySortNode->getNullsSortDirection().value_or(orderBySortNode->getSortDirection());

        // For ASC (d = 1), we need NULLS FIRST (nd = -d = -1).
        // For DSC (d = -1), we need NULLS LAST (nd =  d = -1).
        if (couldHaveNulls && nullsDirection != DB::SortDirection::DESCENDING) {
            return;
        }

        // For ASC (d = 1), we need NANS LAST => NULLS LAST    (nd =   d = 1).
        // For DSC (d = -1), we need NANS FIRST => NULLS FIRST (nd =  -d = 1).
        if (couldHaveNans && nullsDirection != DB::SortDirection::ASCENDING) {
            return;
        }

        sortDescription.emplace_back(
            schemaColumn.Name(),
            /*direction_*/ ConvertSortDirectionToInt(orderBySortNode->getSortDirection()),
            /*nulls_direction_*/ ConvertSortDirectionToInt(nullsDirection));
    }

    ReadInOrderMode_ = commonDirection;
    // Imagine a query such as
    // ```
    // SELECT a, d
    // FROM t -- CREATE TABLE t (a UInt8, b UInt8, c UInt8, d UInt8) ENGINE=YtTable() ORDER BY (a, b, c)
    // ORDER BY a, b, c
    // ```
    // This query will be executed on two different levels:
    // - First on worker nodes, where data will be read from YT tables raw and all data transformations will be
    //   performed by the CH's query engine. Therefore in order for CH to better optimize query execution (e.g. LIMIT)
    //   we would, on worker nodes, return a sort description as verbose as possible. In this case {a, b, c}.
    //   More than that, even though columns b and c are not physically read, data read on a particular host is still
    //   physically sorted in that way, because it was stored as such by the YT storage layer. Therefore by returning
    //   sort description {a, b, c} we're not technically lying.
    if (ReadInOrderMode_ == EReadInOrderMode::Forward) {
        // TODO(ivanzhukov):
        // Right now a secondary node performs full sort for data read backwards. However, it seems like in DESC case either
        // the YT reader itself could reverse-sort all data while reading it or it could read a block, reverse-sort it in memory,
        // and return to a client so that a client could just merge backward-sorted blocks. Then we'd be able to propagate
        // sort description right to secondary nodes.

        // With this optimization (UseDistinctReadOptimization) rows come out in dictionary/RLE value order with NULL last,
        // not key order (see `ReduceFilterToDistinct`, `UnwrapSimpleDistinctColumn`).
        if (!NeedOnlyDistinct_) {
            SubquerySortDescription_ = sortDescription;
        }
    }
    // - Then on a coordinator node, when all data is already transformed on worker nodes and CH only needs to
    //   aggregate it from all remote hosts. However, since part of data is already 'lost' (columns b and c are not selected),
    //   there's no way for a CH engine to merge sorted streams from remote hosts so that the resulting stream still
    //   complies to {a, b, c} sorting, only to {a}. Therefore we drop {b, c} from the coordinator's sort description.
    //   Simply put, we keep the longest prefix of sort columns that are selected:
    const auto& selectColumns = queryNode->getProjectionColumns();
    for (const auto& sortColumn : sortDescription) {
        auto isSortColumn = [&] (const auto& selectColumn) { return selectColumn.name == sortColumn.column_name; };
        if (std::ranges::none_of(selectColumns, isSortColumn)) {
            break;
        }
        CoordinatorSortDescription_.push_back(sortColumn);
    }
    // NB: It's okay to have a coordinator sort description without a subquery sort description.
    // Even if a subquery doesn't have a sort description its output data will be sorted by the CH query engine. Therefore:
    // - output data within every subquery is sorted
    // - subqueries process boundary-sorted non-overlapping sets of chunks
    // - coordinator concats subqueries output in the order of subquery boundaries
    // Which means that in the read-in-order case the resulting data stream [secondary_0_out; secondary_1_out; ...]
    // will be sorted. Hence the coordinator will (almost) always have a sort description.
}

TQueryAnalysisResult TQueryAnalyzer::Analyze() const
{
    if (!Prepared_) {
        THROW_ERROR_EXCEPTION("Query analyzer is not prepared but Analyze method is already called; "
            "this is a bug; please, file an issue in CHYT queue");
    }

    const auto& settings = StorageContext_->Settings;

    auto* selectQuery = QueryInfo_.query_tree->as<DB::QueryNode>();

    TQueryAnalysisResult result;

    for (int index = 0; index < SecondaryQueryOperandCount_; ++index) {
        const auto& storage = Storages_[index];
        result.Tables.emplace_back(storage->GetTables());
        auto schema = storage->GetSchema();
        std::optional<DB::KeyCondition> keyCondition;
        if (schema->IsSorted()) {
            auto primaryKeyExpression = std::make_shared<DB::ExpressionActions>(DB::ActionsDAG(
                ToNamesAndTypesList(*schema, settings->Conversion)));

            std::shared_ptr<const DB::ActionsDAG> filterActionsDAG;

            auto currentWhere = selectQuery->getWhere();
            DB::QueryTreeNodePtr modifiedWhere;

            if (settings->EnableComputedColumnDeduction && currentWhere) {
                // Query may not contain deducible values for computed columns.
                // We populate query with deducible equations on computed columns,
                // so key condition is able to properly filter ranges with computed
                // key columns.
                modifiedWhere = PopulatePredicateWithComputedColumns(
                    currentWhere,
                    schema,
                    getContext(),
                    *QueryInfo_.prepared_sets,
                    settings,
                    Logger);
            }

            if (modifiedWhere && modifiedWhere != currentWhere) {
                // modifiedWhere contains unresolved identifiers only for the currently processed table expression.
                // Therefore, we use this table expression as a source for query analysis.
                DB::QueryAnalysisPass queryAnalysisPass(TableExpressions_[index]);
                queryAnalysisPass.run(modifiedWhere, getContext());

                selectQuery->getWhere() = std::move(modifiedWhere);

                // During construction Planner collects query filters to analyze.
                // Since we changed the query, we need to get new filters to create a KeyCondition with calculated columns.
                DB::SelectQueryOptions options;
                DB::Planner planner(QueryInfo_.query_tree, options);
                const auto & tableFilters = planner.getPlannerContext()->getGlobalPlannerContext()->filters_for_table_expressions;
                // TODO (buyval01): investigate that computed filter action was added
                auto it = tableFilters.find(TableExpressions_[index]);
                if (it != tableFilters.end()) {
                    const auto& filters = it->second;
                    // TODO (buyval01) : investigate adding prewhere filters to the common filterActionsDAG.
                    filterActionsDAG = std::make_shared<const DB::ActionsDAG>(filters.filter_actions->clone());
                }

                selectQuery->getWhere() = std::move(currentWhere);
            } else if (TableExpressionDataPtrs_[index] != nullptr) {
                auto* tableExpressionDataPtr = TableExpressionDataPtrs_[index];
                if (const auto& filterActions = tableExpressionDataPtr->getFilterActions()) {
                    filterActionsDAG = std::make_shared<const DB::ActionsDAG>(filterActions->clone());
                }
            }

            DB::ActionsDAGWithInversionPushDown invertedDAG(filterActionsDAG ? filterActionsDAG->getOutputs().front() : nullptr, getContext());
            DB::KeyDescription keyDescription;
            keyDescription.column_names = schema->GetKeyColumns();
            keyDescription.expression = primaryKeyExpression;
            for (int keyIndex = 0; keyIndex < schema->GetKeyColumnCount(); ++keyIndex) {
                keyDescription.reverse_flags.push_back(schema->Columns()[keyIndex].SortOrder() == ESortOrder::Descending);
            }
            keyCondition.emplace(invertedDAG, getContext(), std::move(keyDescription));

            bool suitableForReadRangeInferring = settings->Execution->EnableReadRangeInferring && TableExpressions_.size() == 1 && selectQuery->getWhere();
            for (int tableIndex = 0; suitableForReadRangeInferring && tableIndex < std::ssize(result.Tables.back()); ++tableIndex) {
                const auto& table = result.Tables.back()[tableIndex];
                suitableForReadRangeInferring = suitableForReadRangeInferring && !table->Path.HasNontrivialRanges();
            }

            if (suitableForReadRangeInferring) {
                result.KeyReadRanges = InferReadRange(selectQuery->getWhere(), storage->GetSchema(), getContext()->getSettingsRef());
                YT_TLOG_DEBUG("Inferred read range for table")
                    .With("Table", storage->GetTables())
                    .With("KeyReadRange", result.KeyReadRanges);
            }
        }
        result.KeyConditions.emplace_back(std::move(keyCondition));
        result.TableSchemas.emplace_back(storage->GetSchema());
    }

    result.ReadInOrderMode = ReadInOrderMode_;
    result.SubquerySortDescription = SubquerySortDescription_;
    result.CoordinatorSortDescription = CoordinatorSortDescription_;

    if (ReadInOrderMode_ != EReadInOrderMode::None) {
        result.PoolKind = EPoolKind::Sorted;
        auto prefixLen = GetAscendingKeyPrefixLength(*Storages_[0]->GetSchema());
        // For a read-in-order query such as `SELECT DISTINCT k1, value FROM t ORDER BY k1, k2, k3` we
        // use min(len([k1]), len([k1, k2, k3])) — which is 1 — telling the sorted chunk pool to split
        // chunks by a key that would produce correct results (if we split by (k1, k2, k3) then the same k1 value
        // could be distributed across multiple secondary nodes thus producing an output with k1 duplicates)
        result.KeyColumnCount = KeyColumnCount_ == 0 ? prefixLen : std::min(KeyColumnCount_, prefixLen);
    } else {
        result.PoolKind = (KeyColumnCount_ > 0 ? EPoolKind::Sorted : EPoolKind::Unordered);
        result.KeyColumnCount = KeyColumnCount_;
    }

    result.AnalysisVariables->Set("pool_kind", result.PoolKind);
    result.AnalysisVariables->Set("read_in_order_mode", result.ReadInOrderMode);
    result.AnalysisVariables->Set("distribution_operands", BuildDistributionLogString(Storages_));
    if (JoinedByKeyColumns_) {
        result.AnalysisVariables->Set("joined_by_key_columns", JoinedByKeyColumns_);
    }

    result.EnableMinMaxOptimization = EnableMinMaxOptimization_;
    result.QueryTree = QueryInfo_.query_tree->clone();

    return result;
}

std::shared_ptr<TSecondaryQueryBuilder> TQueryAnalyzer::GetSecondaryQueryBuilder(TSubquerySpec specTemplate)
{
    if (!Prepared_) {
        THROW_ERROR_EXCEPTION("Query analyzer is not prepared but GetSecondaryQueryBuilder method is already called; "
            "this is a bug; please, file an issue in CHYT queue");
    }

    YT_VERIFY(!OnlyAnalyze_);

    std::vector<TSubquerySpec> tableSpecs;
    tableSpecs.reserve(SecondaryQueryOperandCount_);

    DB::IQueryTreeNode::ReplacementMap replacementMap;

    for (int index = 0; index < SecondaryQueryOperandCount_; ++index) {
        YT_VERIFY(TableExpressions_[index]);
        const auto& tableExpressionNode = TableExpressions_[index];

        auto& spec = tableSpecs.emplace_back(specTemplate);
        spec.TableIndex = index;
        spec.ReadSchema = Storages_[index]->GetSchema();
        spec.SubqueryOptions.AllTablesStatic = std::ranges::none_of(Storages_[index]->GetTables(), [] (const auto& table) {
            return table->Dynamic;
        });

        std::string scalarName = Format("yt_table_%v", index);

        auto scalarNode = std::make_shared<DB::ConstantNode>(scalarName);
        auto scalarFunctionNode = std::make_shared<DB::FunctionNode>("__getScalar");
        scalarFunctionNode->getArguments().getNodes().emplace_back(std::move(scalarNode));
        auto tableFunctionNode = std::make_shared<DB::TableFunctionNode>("ytSubquery");
        tableFunctionNode->getArguments().getNodes().emplace_back(std::move(scalarFunctionNode));

        if (tableExpressionNode->hasAlias()) {
            tableFunctionNode->setAlias(tableExpressionNode->getAlias());
        }

        replacementMap[tableExpressionNode.get()] = std::move(tableFunctionNode);
    }

    auto queryTreeToDistribute = QueryInfo_.query_tree->cloneAndReplace(replacementMap);
    YT_TLOG_DEBUG("Built query tree for distribution")
        .With("QueryTree", queryTreeToDistribute->formatConvertedASTForErrorMessage());

    TBoundJoinOptions boundJoinOptions{};
    if (ShouldFilterJoinedSubqueryBySortKey()) {
        const auto& executionSettings = StorageContext_->Settings->Execution;
        auto newTableExpressions = extractTableExpressionSequentially(queryTreeToDistribute->as<DB::QueryNode>()->getJoinTree());

        boundJoinOptions.FilterJoinedSubqueryBySortKey = true;
        boundJoinOptions.RightOrFullJoin = RightOrFullJoin_;
        boundJoinOptions.CareAboutNullsInBoundCondition = RightOrFullJoin_ && executionSettings->KeepNullsInRightOrFullJoin;
        boundJoinOptions.JoinLeftTableExpressionSchema = Storages_[0]->GetSchema();
        boundJoinOptions.JoinRightTableExpression = newTableExpressions.size() >= 2 ? newTableExpressions[1] : nullptr;
        boundJoinOptions.JoinRightKeyExpressions = JoinKeyRightExpressions_;
    }

    return std::make_shared<TSecondaryQueryBuilder>(
        getContext(),
        Logger,
        std::move(queryTreeToDistribute),
        std::move(tableSpecs),
        std::move(boundJoinOptions));
}

bool TQueryAnalyzer::HasJoinWithTwoTables() const
{
    return TwoYTTableJoin_;
}

bool TQueryAnalyzer::HasRightOrFullJoin() const
{
    return RightOrFullJoin_;
}

bool TQueryAnalyzer::HasGlobalJoin() const
{
    return GlobalJoin_;
}

bool TQueryAnalyzer::HasInOperator() const
{
    return HasInOperator_;
}

bool TQueryAnalyzer::IsJoinedByKeyColumns() const
{
    if (!Prepared_) {
        THROW_ERROR_EXCEPTION("Query analyzer is not prepared but IsJoinedByKeyColumns method is already called; "
            "this is a bug; please, file an issue in CHYT queue");
    }
    return JoinedByKeyColumns_;
}

bool TQueryAnalyzer::ShouldFilterJoinedSubqueryBySortKey() const
{
    const bool joinedByKeyColumns = IsJoinedByKeyColumns();
    return !TwoYTTableJoin_ &&
        (StorageContext_->Settings->Execution->FilterJoinedSubqueryBySortKey || RightOrFullJoin_) &&
        joinedByKeyColumns;
}

bool TQueryAnalyzer::NeedOnlyDistinct() const
{
    return NeedOnlyDistinct_;
}

void TQueryAnalyzer::Prepare()
{
    if (Prepared_) {
        return;
    }

    const auto& settings = StorageContext_->Settings;

    bool needSortedPool = (TwoYTTableJoin_ && !CrossJoin_) || RightOrFullJoin_;
    bool filterJoinedTableBySortedKey = settings->Execution->FilterJoinedSubqueryBySortKey && Join_ && !CrossJoin_;

    if (needSortedPool || filterJoinedTableBySortedKey) {
        InferSortedJoinKeyColumns(needSortedPool);
    }
    // If we couldn't get a common key prefix to join two YT tables,
    // we will distribute the query across the first one.
    if (TwoYTTableJoin_ && !JoinedByKeyColumns_) {
        SecondaryQueryOperandCount_ = 1;
    }
    if (settings->Execution->OptimizeQueryProcessingStage) {
        OptimizeQueryProcessingStage();
    }
    if (settings->Execution->EnableOptimizeReadInOrder && !settings->Execution->EnableInputSpecsPulling) {
        InferReadInOrderModeAndSortDescription(settings->Execution->AssumeNoNullKeys, settings->Execution->AssumeNoNanKeys);
    }

    Prepared_ = true;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
