#include "Interpreters/Cache/QueryResultCache.h"

#include <AggregateFunctions/AggregateFunctionFactory.h>

#include <Storages/IStorage.h>

#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InDepthNodeVisitor.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/IAST.h>
#include <Parsers/IParser.h>
#include <Parsers/TokenIterator.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Parsers/parseQuery.h>
#include <Columns/IColumn.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/TTLCachePolicy.h>
#include <Common/formatReadable.h>
#include <Common/quoteString.h>
#include <Core/Names.h>
#include <Core/Settings.h>
#include <base/defines.h> /// chassert

#include <algorithm>


namespace ProfileEvents
{
    extern const Event QueryCacheHits;
    extern const Event QueryCacheMisses;
};

namespace DB
{
namespace ErrorCodes
{
    extern const int QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS;
    extern const int QUERY_CACHE_USED_WITH_SYSTEM_TABLE;
}

namespace Setting
{
    extern const SettingsString query_cache_tag;
    extern const SettingsString additional_result_filter;
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsBool implicit_transaction;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsQueryResultCacheNondeterministicFunctionHandling query_cache_nondeterministic_function_handling;
    extern const SettingsQueryResultCacheSystemTableHandling query_cache_system_table_handling;
}

namespace
{

struct HasNonDeterministicFunctionsMatcher
{
    struct Data
    {
        const ContextPtr context;
        /// Whether a bare identifier that the analyzer can resolve as a niladic function (`CURRENT_TIMESTAMP`,
        /// `now`) counts as a call of that function. The analyzer does so only when no column or alias of that
        /// name is in scope, which is not known here, so this is conservative.
        const bool check_niladic_identifiers = false;
        bool has_non_deterministic_functions = false;
    };

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

    static void visit(const ASTPtr & node, Data & data)
    {
        if (data.has_non_deterministic_functions)
            return;

        if (const auto * identifier = node->as<ASTIdentifier>(); identifier && data.check_niladic_identifiers && !identifier->compound())
        {
            if (const auto func = FunctionFactory::instance().tryGet(identifier->name(), data.context);
                func && !func->isDeterministic())
                data.has_non_deterministic_functions = true;
            return;
        }

        if (const auto * function = node->as<ASTFunction>())
            visitFunction(function->name, data);
        /// The function of `APPLY(f)` is a name in the transformer, as the name of a function is in `ASTFunction`:
        /// there is no node of this function among the children. The function of `APPLY(x -> f(x))` is.
        else if (const auto * apply = node->as<ASTColumnsApplyTransformer>(); apply && !apply->func_name.empty())
            visitFunction(apply->func_name, data);
    }

    static void visitFunction(const String & name, Data & data)
    {
        if (name == "eval")
        {
            data.has_non_deterministic_functions = true;
            return;
        }
        if (const auto func = FunctionFactory::instance().tryGet(name, data.context))
        {
            if (!func->isDeterministic())
                data.has_non_deterministic_functions = true;
            return;
        }
        if (UserDefinedSQLFunctionFactory::instance().has(name))
        {
            data.has_non_deterministic_functions = true;
            return;
        }
        if (const auto udf_executable = UserDefinedExecutableFunctionFactory::tryGet(name, data.context))
        {
            if (!udf_executable->isDeterministic())
                data.has_non_deterministic_functions = true;
            return;
        }
    }
};

struct HasSystemTablesMatcher
{
    struct Data
    {
        const ContextPtr context;
        bool has_system_tables = false;
    };

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

    static void visit(const ASTPtr & node, Data & data)
    {
        if (data.has_system_tables)
            return;

        String database_table; /// or whatever else we get, e.g. just a table

        /// SELECT [...] FROM <table>
        if (const auto * table_identifier = node->as<ASTTableIdentifier>())
        {
            database_table = table_identifier->name();
        }
        /// SELECT [...] FROM clusterAllReplicas(<cluster>, <table>)
        else if (const auto * identifier = node->as<ASTIdentifier>())
        {
            database_table = identifier->name();
        }
        /// SELECT [...] FROM clusterAllReplicas(<cluster>, '<table>')
        /// This SQL syntax is quite common but we need to be careful. A naive attempt to cast 'node' to an ASTLiteral will be too general
        /// and introduce false positives in queries like
        ///     'SELECT * FROM users WHERE name = 'system.metrics' SETTINGS use_query_cache = true;'
        /// Therefore, make sure we are really in `clusterAllReplicas`. EXPLAIN AST for
        ///     'SELECT * FROM clusterAllReplicas('default', system.one) SETTINGS use_query_cache = 1'
        /// returns:
        ///     [...]
        ///     Function clusterAllReplicas (children 1)
        ///       ExpressionList (children 2)
        ///         Literal 'test_shard_localhost'
        ///         Literal 'system.one'
        ///     [...]
        else if (const auto * function = node->as<ASTFunction>())
        {
            /// See HasNonDeterministicFunctionsMatcher: the query behind `eval` is opaque here, so
            /// conservatively assume it may read a system table (e.g. `eval('SELECT * FROM system.processes')`).
            if (function->name == "eval")
            {
                data.has_system_tables = true;
                return;
            }
            if (function->name == "clusterAllReplicas")
            {
                const ASTs & function_children = function->children;
                if (!function_children.empty())
                {
                    if (const auto * expression_list = function_children[0]->as<ASTExpressionList>())
                    {
                        const ASTs & expression_list_children = expression_list->children;
                        if (expression_list_children.size() >= 2)
                        {
                            if (const auto * literal = expression_list_children[1]->as<ASTLiteral>())
                            {
                                const auto & value = literal->value;
                                database_table = toString(value);
                            }
                        }
                    }
                }
            }
        }

        Tokens tokens(database_table.c_str(), database_table.c_str() + database_table.size(), /*max_query_size*/ 2048, /*skip_insignificant*/ true);
        IParser::Pos pos(tokens, /*max_depth*/ 42, /*max_backtracks*/ 42);
        Expected expected;
        String database;
        String table;
        bool successfully_parsed = parseDatabaseAndTableName(pos, expected, database, table);
        if (successfully_parsed)
            if (DatabaseCatalog::isPredefinedDatabase(database))
                data.has_system_tables = true;
    }
};

bool hasUntrackedAggregateDependencies(const String & name, NullsAction nulls_action)
{
    if (name == "arrayReduce" || name == "arrayReduceInRanges" || name == "initializeAggregation")
        return true;

    /// This version has no aggregate determinism flag.
    auto aggregate = AggregateFunctionFactory::instance().tryGetProperties(name, nulls_action);
    return aggregate && aggregate->is_order_dependent;
}

struct CollectReferencedTablesMatcher
{
    struct Data
    {
        std::vector<StorageID> table_ids;
        /// The aliases of all table expressions; only `collectNamesMatchableByAdditionalTableFilters` needs them.
        NameSet table_expression_aliases;
        bool cannot_verify = false;
    };

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

    static void visit(const ASTPtr & node, Data & data)
    {
        if (data.cannot_verify)
            return;

        if (const auto * select = node->as<ASTSelectQuery>())
        {
            /// `WITH RECURSIVE` cannot be fully expanded by `ApplyWithSubqueryVisitor` (a recursive CTE
            /// reference stays a bare identifier inside the substituted body), so a same-named real table
            /// could be mistaken for the CTE. Fail closed.
            if (select->recursive_with)
                data.cannot_verify = true;
        }
        else if (const auto * table_expression = node->as<ASTTableExpression>())
        {
            if (table_expression->table_function || table_expression->sample_size)
                data.cannot_verify = true;
            for (const auto & child : {table_expression->database_and_table_name, table_expression->subquery})
                if (child && !child->tryGetAlias().empty())
                    data.table_expression_aliases.insert(child->tryGetAlias());
        }
        else if (const auto * table_identifier = node->as<ASTTableIdentifier>())
        {
            data.table_ids.push_back(table_identifier->getTableId());
        }
        else if (const auto * function = node->as<ASTFunction>())
        {
            if (UserDefinedSQLFunctionFactory::instance().has(function->name))
            {
                data.cannot_verify = true;
            }
            else if (functionIsDictGet(function->name) || functionIsJoinGet(function->name) || function->name == "eval"
                || function->name == "__getScalar" || hasUntrackedAggregateDependencies(function->name, function->nulls_action))
            {
                data.cannot_verify = true;
            }
            else if (functionIsInOrGlobalInOperator(function->name))
            {
                if (function->arguments && function->arguments->children.size() == 2
                    && function->arguments->children[1]->as<ASTIdentifier>()
                    && !function->arguments->children[1]->as<ASTTableIdentifier>())
                    data.cannot_verify = true;
            }
        }
        else if (const auto * apply = node->as<ASTColumnsApplyTransformer>(); apply && !apply->func_name.empty())
        {
            if (hasUntrackedAggregateDependencies(apply->func_name, NullsAction::EMPTY))
                data.cannot_verify = true;
        }
    }
};

using HasNonDeterministicFunctionsVisitor = InDepthNodeVisitor<HasNonDeterministicFunctionsMatcher, true>;
using HasSystemTablesVisitor = InDepthNodeVisitor<HasSystemTablesMatcher, true>;
using CollectReferencedTablesVisitor = InDepthNodeVisitor<CollectReferencedTablesMatcher, true>;

}

static bool astContainsNonDeterministicFunctions(ASTPtr ast, ContextPtr context, bool check_niladic_identifiers = false)
{
    HasNonDeterministicFunctionsMatcher::Data finder_data{context, check_niladic_identifiers};
    HasNonDeterministicFunctionsVisitor(finder_data).visit(ast);
    return finder_data.has_non_deterministic_functions;
}

static bool astContainsSystemTables(ASTPtr ast, ContextPtr context)
{
    HasSystemTablesMatcher::Data finder_data{context};
    HasSystemTablesVisitor(finder_data).visit(ast);
    return finder_data.has_system_tables;
}

namespace
{

bool isQueryResultCacheRelatedSetting(const String & setting_name)
{
    return (setting_name.starts_with("query_cache_") || setting_name.ends_with("_query_cache")) && setting_name != "query_cache_tag";
}

bool isSettingIgnoredInQueryResultCache(const String & setting_name)
{
    return isQueryResultCacheRelatedSetting(setting_name) || setting_name == "log_comment" || setting_name == "query_cache_tag";
}

std::optional<UInt128> computeTableModificationHashForConsistency(const StorageID & table_id, ContextPtr context)
{
    auto resolved_id = context->resolveStorageID(table_id);
    auto storage = DatabaseCatalog::instance().tryGetTable(resolved_id, context);
    if (!storage)
        return {};

    const auto metadata = storage->getInMemoryMetadataPtr();
    if (!canComputeModificationHash(context, resolved_id.database_name, resolved_id.table_name, metadata->getColumns()))
        return {};

    for (const auto & column : metadata->getColumns())
        if (column.default_desc.expression)
            return {};

    auto snapshot = storage->getStorageSnapshotWithoutData(metadata, context);
    auto table_hash = storage->getModificationHash(snapshot, context);

    if (!table_hash)
        return {}; /// The referenced table cannot tell whether it changed.

    /// Fold the resolved table identity (including the UUID, which distinguishes a temporary table or
    /// a re-created table from a same-named permanent one) so that distinct tables do not cancel out.
    SipHash per_table;
    per_table.update(resolved_id.database_name);
    per_table.update(resolved_id.table_name);
    per_table.update(resolved_id.uuid);
    per_table.update(*table_hash);

    return per_table.get128();
}

void expandCommonTableExpressions(ASTPtr & ast, const ContextPtr & context)
{
    const size_t max_size = context->getSettingsRef()[Setting::max_expanded_ast_elements];
    const size_t remaining = max_size - ast->checkSize(max_size);
    ApplyWithSubqueryVisitor(context, remaining).visit(ast);
}

static bool astHasScopeSettingsDifferentFromContext(const IAST & ast, const Settings & settings)
{
    for (const auto & child : ast.children)
        if (astHasScopeSettingsDifferentFromContext(*child, settings))
            return true;

    /// This version's CTE expander always propagates CTEs into nested SELECTs.
    if (ast.as<ASTWithElement>() && !settings[Setting::enable_global_with_statement])
        return true;

    const auto * set_query = ast.as<ASTSetQuery>();
    if (!set_query)
        return false;

    for (const auto & change : set_query->changes)
    {
        if (change.name == "additional_table_filters" || change.name == "additional_result_filter"
            || isSettingIgnoredInQueryResultCache(change.name))
            continue;

        try
        {
            if (Settings::castValueUtil(change.name, change.value) != settings.get(change.name))
                return true;
        }
        catch (...)
        {
            /// Ok to ignore: e.g. `profile` or an unknown setting, which the query itself rejects later;
            /// its effect on the scope cannot be compared, so report a difference and fail closed.
            return true;
        }
    }

    /// `SETTINGS name = DEFAULT` is stored separately and resets the setting in the nested context.
    for (const auto & name : set_query->default_settings)
    {
        if (isSettingIgnoredInQueryResultCache(name))
            continue;

        try
        {
            Settings reset_settings = settings;
            reset_settings.setDefaultValue(name);
            if (reset_settings.get(name) != settings.get(name))
                return true;
        }
        catch (...)
        {
            /// Ok to ignore: an unknown setting, which the query itself rejects later; fail closed.
            return true;
        }
    }
    return false;
}

static std::optional<UInt128> computeReferencedTablesModificationHashImpl(ASTPtr ast, ContextPtr context)
{
    try
    {
        expandCommonTableExpressions(ast, context);
    }
    catch (...)
    {
        /// E.g. `WITH RECURSIVE` with the old analyzer; the query itself will throw the same error
        /// later, so just report that consistency cannot be verified.
        return {};
    }

    /// A niladic function can also be spelled without parentheses (`CURRENT_TIMESTAMP`), as a bare identifier.
    if (astContainsNonDeterministicFunctions(ast, context, /*check_niladic_identifiers=*/ true))
        return {};

    CollectReferencedTablesMatcher::Data finder_data;
    CollectReferencedTablesVisitor(finder_data).visit(ast);

    /// The query uses a table function or another construct we cannot resolve - we cannot guarantee
    /// consistency.
    if (finder_data.cannot_verify)
        return {};

    std::vector<UInt128> table_hashes;
    for (const auto & table_id : finder_data.table_ids)
    {
        auto table_hash = computeTableModificationHashForConsistency(table_id, context);
        if (!table_hash)
            return {};
        table_hashes.push_back(*table_hash);
    }

    /// Combine in a deterministic, order-independent way.
    std::sort(table_hashes.begin(), table_hashes.end());

    SipHash hash;
    hash.update(table_hashes.size());
    for (const auto & table_hash : table_hashes)
        hash.update(table_hash);
    return hash.get128();
}

static bool collectFiltersFromQuerySettings(
    const IAST & ast,
    const Settings & settings,
    ASTs & filter_asts,
    const NameSet * additional_table_filters_matchable_names = nullptr,
    bool fail_on_profile = true);

static bool parseFilterASTsInjectedFromSettings(
    ContextPtr context,
    ASTs & filter_asts,
    const NameSet * additional_table_filters_matchable_names = nullptr)
{
    const Settings & settings = context->getSettingsRef();

    try
    {
        auto parse_filter = [&](const String & filter)
        {
            ParserExpression parser;
            ASTPtr filter_ast = parseQuery(
                parser,
                filter.data(),
                filter.data() + filter.size(),
                "additional filter",
                settings[Setting::max_query_size],
                settings[Setting::max_parser_depth],
                settings[Setting::max_parser_backtracks]);
            filter_asts.push_back(filter_ast);
            return collectFiltersFromQuerySettings(*filter_ast, settings, filter_asts, additional_table_filters_matchable_names);
        };

        /// Without the set of names the query can reach, all entries are collected: hashing a superset
        /// is conservative - it can only produce extra cache misses, never a stale hit.
        for (const auto & entry : settings[Setting::additional_table_filters].value)
        {
            const auto & tuple = entry.safeGet<Tuple>();
            if (additional_table_filters_matchable_names && !additional_table_filters_matchable_names->contains(tuple.at(0).safeGet<String>()))
                continue;
            if (!parse_filter(tuple.at(1).safeGet<String>()))
                return false;
        }

        const String & additional_result_filter = settings[Setting::additional_result_filter];
        if (!additional_result_filter.empty() && !parse_filter(additional_result_filter))
            return false;
    }
    catch (...)
    {
        /// A filter that fails to parse cannot be analyzed for table dependencies,
        /// so fail closed - the caller disables the consistency optimization. Ok.
        return false;
    }

    return true;
}

NameSet getNamesMatchableByAdditionalTableFilters(const StorageID & storage_id, const ContextPtr & context)
{
    NameSet names{storage_id.getFullNameNotQuoted()};
    if (storage_id.getDatabaseName() == context->getCurrentDatabase())
        names.insert(storage_id.getTableName());
    return names;
}

static bool collectTableNamesMatchableByAdditionalTableFilters(const StorageID & table_id, const ContextPtr & context, NameSet & names)
{
    try
    {
        auto storage = DatabaseCatalog::instance().tryGetTable(context->resolveStorageID(table_id), context);
        if (!storage || storage->isView())
            return false;

        names.merge(getNamesMatchableByAdditionalTableFilters(storage->getStorageID(), context));
        return true;
    }
    catch (...)
    {
        /// An unresolved table leaves the set unknown, so the caller checks all filters.
        return false;
    }
}

static bool collectNamesMatchableByAdditionalTableFiltersImpl(ASTPtr ast, const ContextPtr & context, NameSet & names)
{
    /// The same CTE expansion as `computeReferencedTablesModificationHashImpl`, so that a CTE name is
    /// not resolved as a table.
    try
    {
        expandCommonTableExpressions(ast, context);
    }
    catch (...)
    {
        /// Ok to ignore: the set stays unknown and the caller hashes all entries.
        return false;
    }

    CollectReferencedTablesMatcher::Data finder_data;
    CollectReferencedTablesVisitor(finder_data).visit(ast);
    if (finder_data.cannot_verify)
        return false;

    names.insert(finder_data.table_expression_aliases.begin(), finder_data.table_expression_aliases.end());
    for (const auto & table_id : finder_data.table_ids)
        if (!collectTableNamesMatchableByAdditionalTableFilters(table_id, context, names))
            return false;
    return true;
}

static bool collectFiltersFromQuerySettings(
    const IAST & ast,
    const Settings & settings,
    ASTs & filter_asts,
    const NameSet * additional_table_filters_matchable_names,
    bool fail_on_profile)
{
    for (const auto & child : ast.children)
        if (!collectFiltersFromQuerySettings(*child, settings, filter_asts, additional_table_filters_matchable_names, fail_on_profile))
            return false;

    const auto * set_query = ast.as<ASTSetQuery>();
    if (!set_query)
        return true;

    try
    {
        auto parse_filter = [&](const String & filter)
        {
            ParserExpression parser;
            ASTPtr filter_ast = parseQuery(
                parser,
                filter.data(),
                filter.data() + filter.size(),
                "additional filter",
                settings[Setting::max_query_size],
                settings[Setting::max_parser_depth],
                settings[Setting::max_parser_backtracks]);
            filter_asts.push_back(filter_ast);
            return collectFiltersFromQuerySettings(*filter_ast, settings, filter_asts, additional_table_filters_matchable_names, fail_on_profile);
        };

        for (const auto & change : set_query->changes)
        {
            /// `profile` applies the settings of a settings profile to this scope, which can include filters
            /// that neither the query text nor the outer context shows. They cannot be analyzed here.
            if (fail_on_profile && change.name == "profile")
                return false;
            if (change.name == "additional_result_filter")
            {
                if (change.value.getType() != Field::Types::String)
                    return false;
                const auto & filter = change.value.safeGet<String>();
                if (!filter.empty() && !parse_filter(filter))
                    return false;
                continue;
            }
            if (change.name != "additional_table_filters")
                continue;
            if (change.value.getType() != Field::Types::Map)
                return false;
            for (const auto & entry : change.value.safeGet<Map>())
            {
                const auto & tuple = entry.safeGet<Tuple>();
                if (additional_table_filters_matchable_names && !additional_table_filters_matchable_names->contains(tuple.at(0).safeGet<String>()))
                    continue;
                if (!parse_filter(tuple.at(1).safeGet<String>()))
                    return false;
            }
        }
    }
    catch (...)
    {
        /// Ok to ignore: a filter that cannot be analyzed leaves the set unknown, and the caller treats
        /// every entry as applicable.
        return false;
    }
    return true;
}

static std::optional<NameSet> collectNamesMatchableByAdditionalTableFilters(ASTPtr ast, ContextPtr context)
{
    const Settings & settings = context->getSettingsRef();

    /// The filters given in the query's own `SETTINGS` clauses (e.g. in the stored query of a view) are
    /// matched against the same names, and their subqueries are planned with them too.
    ASTs query_filter_roots;
    if (!collectFiltersFromQuerySettings(*ast, settings, query_filter_roots))
        return {};

    NameSet names;

    if (settings[Setting::additional_table_filters].value.empty() && query_filter_roots.empty())
        return names;

    if (!collectNamesMatchableByAdditionalTableFiltersImpl(ast->clone(), context, names))
        return {};

    /// A matching filter can read another table with its own filter.
    static constexpr size_t max_iterations = 32;
    for (size_t iteration = 0;; ++iteration)
    {
        if (iteration == max_iterations)
            return {};

        ASTs filters;
        if (!parseFilterASTsInjectedFromSettings(context, filters, &names))
            return {};
        if (!collectFiltersFromQuerySettings(*ast, settings, filters, &names))
            return {};

        const size_t names_before = names.size();
        for (const auto & filter : filters)
            if (!collectNamesMatchableByAdditionalTableFiltersImpl(filter->clone(), context, names))
                return {};
        if (names.size() == names_before)
            return names;
    }
}

static std::optional<std::vector<UInt128>> computeFiltersModificationHashes(const ASTs & filter_asts, const ContextPtr & context)
{
    std::vector<UInt128> filter_hashes;
    filter_hashes.reserve(filter_asts.size());
    for (const auto & filter_ast : filter_asts)
    {
        /// A subquery of the filter (`x IN (SELECT ... SETTINGS ...)`) is planned under its own settings
        /// too, the same as a subquery of the query itself. See `astHasScopeSettingsDifferentFromContext`.
        if (astHasScopeSettingsDifferentFromContext(*filter_ast, context->getSettingsRef()))
            return {};

        auto filter_hash = computeReferencedTablesModificationHashImpl(filter_ast->clone(), context);
        if (!filter_hash)
            return {};
        filter_hashes.push_back(*filter_hash);
    }
    std::sort(filter_hashes.begin(), filter_hashes.end());
    return filter_hashes;
}

}

std::optional<UInt128> computeQueryReferencedTablesModificationHash(ASTPtr ast, ContextPtr context)
try
{
    if (context->getCurrentTransaction() || context->getSettingsRef()[Setting::implicit_transaction])
        return {};

    if (auto non_deterministic = context->getQueryCacheNonDeterministicFlag(); non_deterministic && non_deterministic->load())
        return {};

    /// A subquery planned under its own settings would be probed under the wrong ones. See
    /// `astHasScopeSettingsDifferentFromContext`.
    if (astHasScopeSettingsDifferentFromContext(*ast, context->getSettingsRef()))
        return {};

    /// Only the `additional_table_filters` entries that can apply to a table the query reads take part,
    /// so that an entry for an unrelated table does not move the hash.
    auto matchable_names = collectNamesMatchableByAdditionalTableFilters(ast, context);

    ASTs filter_asts;
    if (!parseFilterASTsInjectedFromSettings(context, filter_asts, matchable_names ? &*matchable_names : nullptr))
        return {};

    /// The filters in the query's own `SETTINGS` clauses (e.g. of a view's stored query) can read tables
    /// that the query text never names, so their dependencies take part too, with the same matching rule.
    if (!collectFiltersFromQuerySettings(*ast, context->getSettingsRef(), filter_asts, matchable_names ? &*matchable_names : nullptr))
        return {};

    /// The CTE expansion inside mutates the AST, so work on a copy.
    auto query_hash = computeReferencedTablesModificationHashImpl(ast->clone(), context);
    if (!query_hash)
        return {};

    if (filter_asts.empty())
        return query_hash;

    /// Fold the dependencies of the injected filters into the query's own hash.
    auto filter_hashes = computeFiltersModificationHashes(filter_asts, context);
    if (!filter_hashes)
        return {};

    SipHash combined;
    combined.update(*query_hash);
    for (const auto & filter_hash : *filter_hashes)
        combined.update(filter_hash);
    return combined.get128();
}
catch (...)
{
    /// Let normal query execution report any errors from a failed probe.
    return {};
}

bool checkCanWriteQueryResultCache(ASTPtr ast, ContextPtr context)
{
    const auto & settings = context->getSettingsRef();
    const auto matchable_names = collectNamesMatchableByAdditionalTableFilters(ast, context);
    const NameSet * matchable_names_ptr = matchable_names ? &*matchable_names : nullptr;
    ASTs asts_to_check{ast};
    if (!parseFilterASTsInjectedFromSettings(context, asts_to_check, matchable_names_ptr))
        return false; /// A filter we cannot parse cannot be checked - fail closed.
    if (!collectFiltersFromQuerySettings(*ast, settings, asts_to_check, matchable_names_ptr, /*fail_on_profile=*/ false))
        return false;

    bool ast_contains_nondeterministic_functions = false;
    bool ast_contains_system_tables = false;
    for (const auto & ast_to_check : asts_to_check)
    {
        ast_contains_nondeterministic_functions |= astContainsNonDeterministicFunctions(ast_to_check, context);
        ast_contains_system_tables |= astContainsSystemTables(ast_to_check, context);
    }

    const QueryResultCacheNondeterministicFunctionHandling nondeterministic_function_handling
        = settings[Setting::query_cache_nondeterministic_function_handling];
    const QueryResultCacheSystemTableHandling system_table_handling = settings[Setting::query_cache_system_table_handling];

    if (ast_contains_nondeterministic_functions && nondeterministic_function_handling == QueryResultCacheNondeterministicFunctionHandling::Throw)
        throw Exception(ErrorCodes::QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS,
            "The query result was not cached because the query contains a non-deterministic function."
            " Use setting `query_cache_nondeterministic_function_handling = 'save'` or `= 'ignore'` to cache the query result regardless, or omit caching");

    if (ast_contains_system_tables && system_table_handling == QueryResultCacheSystemTableHandling::Throw)
        throw Exception(ErrorCodes::QUERY_CACHE_USED_WITH_SYSTEM_TABLE,
            "The query result was not cached because the query contains a system table."
            " Use setting `query_cache_system_table_handling = 'save'` or `= 'ignore'` to cache the query result regardless, or omit caching");

    if ((!ast_contains_nondeterministic_functions || nondeterministic_function_handling == QueryResultCacheNondeterministicFunctionHandling::Save)
        && (!ast_contains_system_tables || system_table_handling == QueryResultCacheSystemTableHandling::Save))
        return true;

    return false;
}

namespace
{

class RemoveQueryResultCacheSettingsMatcher
{
public:
    struct Data {};

    static bool needChildVisit(ASTPtr &, const ASTPtr &) { return true; }

    static void visit(ASTPtr & ast, Data &)
    {
        if (auto * set_clause = ast->as<ASTSetQuery>())
        {
            chassert(!set_clause->is_standalone);

            auto is_query_cache_related_setting = [](const auto & change)
            {
                return isQueryResultCacheRelatedSetting(change.name);
            };

            std::erase_if(set_clause->changes, is_query_cache_related_setting);
        }
    }

    /// TODO further improve AST cleanup, e.g. remove SETTINGS clause completely if it is empty
    /// E.g. SELECT 1 SETTINGS use_query_cache = true
    /// and  SELECT 1;
    /// currently don't match.
};

using RemoveQueryResultCacheSettingsVisitor = InDepthNodeVisitor<RemoveQueryResultCacheSettingsMatcher, true>;

/// Consider
///   (1) SET use_query_cache = true;
///       SELECT expensiveComputation(...) SETTINGS max_threads = 64, query_cache_ttl = 300;
///       SET use_query_cache = false;
/// and
///   (2) SELECT expensiveComputation(...) SETTINGS max_threads = 64, use_query_cache = true;
///
/// The SELECT queries in (1) and (2) are basically the same and the user expects that the second invocation is served from the query
/// cache. However, query results are indexed by their query ASTs and therefore no result will be found. Insert and retrieval behave overall
/// more natural if settings related to the query result cache are erased from the AST key. Note that at this point the settings themselves
/// have been parsed already, they are not lost or discarded.
ASTPtr removeQueryResultCacheSettings(ASTPtr ast)
{
    ASTPtr transformed_ast = ast->clone();

    RemoveQueryResultCacheSettingsMatcher::Data visitor_data;
    RemoveQueryResultCacheSettingsVisitor(visitor_data).visit(transformed_ast);

    return transformed_ast;
}

IAST::Hash calculateAstHash(ASTPtr ast, const String & current_database, const Settings & settings, std::optional<UInt128> referenced_tables_modification_hash)
{
    ast = removeQueryResultCacheSettings(ast);

    /// Hash the AST, we must consider aliases (issue #56258)
    SipHash hash;
    ast->updateTreeHash(hash, /*ignore_aliases=*/ false);

    /// Also hash the database specified via SQL `USE db`, otherwise identifiers in same query (AST) may mean different columns in different
    /// tables (issue #64136)
    hash.update(current_database);

    /// Finally, hash the (changed) settings as they might affect the query result (e.g. think of settings `additional_table_filters` and `limit`).
    /// Note: allChanged() returns the settings in random order. Also, update()-s of the composite hash must be done in deterministic order.
    ///       Therefore, collect and sort the settings first, then hash them.
    auto changed_settings = settings.changes();
    std::vector<std::pair<String, String>> changed_settings_sorted; /// (name, value)
    for (const auto & change : changed_settings)
    {
        const String & name = change.name;
        if (!isSettingIgnoredInQueryResultCache(name)) /// see removeQueryResultCacheSettings() why this is a good idea
            changed_settings_sorted.push_back({name, Settings::valueToStringUtil(change.name, change.value)});
    }
    std::sort(changed_settings_sorted.begin(), changed_settings_sorted.end(), [](auto & lhs, auto & rhs) { return lhs.first < rhs.first; });
    for (const auto & setting : changed_settings_sorted)
    {
        hash.update(setting.first);
        hash.update(setting.second);
    }

    if (referenced_tables_modification_hash)
        hash.update(*referenced_tables_modification_hash);

    return getSipHash128AsPair(hash);
}

String queryStringFromAST(ASTPtr ast)
{
    return ast->formatForLogging();
}

}

QueryResultCache::Key::Key(
    ASTPtr ast_,
    const String & current_database,
    const Settings & settings,
    Block header_,
    const String & query_id_,
    std::optional<UUID> user_id_,
    const std::vector<UUID> & current_user_roles_,
    bool is_shared_,
    std::chrono::time_point<std::chrono::system_clock> expires_at_,
    bool is_compressed_,
    std::optional<UInt128> referenced_tables_modification_hash)
    : ast_hash(calculateAstHash(ast_, current_database, settings, referenced_tables_modification_hash))
    , header(header_)
    , user_id(user_id_)
    , current_user_roles(current_user_roles_)
    , is_shared(is_shared_)
    , expires_at(expires_at_)
    , is_compressed(is_compressed_)
    , query_string(queryStringFromAST(ast_))
    , query_id(query_id_)
    , tag(settings[Setting::query_cache_tag])
{
}

QueryResultCache::Key::Key(
    ASTPtr ast_,
    const String & current_database,
    const Settings & settings,
    const String & query_id_,
    std::optional<UUID> user_id_,
    const std::vector<UUID> & current_user_roles_,
    std::optional<UInt128> referenced_tables_modification_hash)
    : QueryResultCache::Key(ast_, current_database, settings, {}, query_id_, user_id_, current_user_roles_, false, std::chrono::system_clock::from_time_t(1), false, referenced_tables_modification_hash)
    /// ^^ dummy values for everything except AST, current database, query_id, user name/roles
{
}

bool QueryResultCache::Key::operator==(const Key & other) const
{
    return ast_hash == other.ast_hash;
}

size_t QueryResultCache::KeyHasher::operator()(const Key & key) const
{
    return key.ast_hash.low64;
}

size_t QueryResultCache::QueryResultCacheEntryWeight::operator()(const Entry & entry) const
{
    size_t res = 0;
    for (const auto & chunk : entry.chunks)
        res += chunk.allocatedBytes();
    res += entry.totals.has_value() ? entry.totals->allocatedBytes() : 0;
    res += entry.extremes.has_value() ? entry.extremes->allocatedBytes() : 0;
    return res;
}

bool QueryResultCache::IsStale::operator()(const Key & key) const
{
    return (key.expires_at < std::chrono::system_clock::now());
};

QueryResultCacheWriter::QueryResultCacheWriter(
    Cache & cache_,
    const QueryResultCache::Key & key_,
    size_t max_entry_size_in_bytes_,
    size_t max_entry_size_in_rows_,
    std::chrono::milliseconds min_query_runtime_,
    bool squash_partial_results_,
    size_t max_block_size_)
    : cache(cache_)
    , key(key_)
    , max_entry_size_in_bytes(max_entry_size_in_bytes_)
    , max_entry_size_in_rows(max_entry_size_in_rows_)
    , min_query_runtime(min_query_runtime_)
    , squash_partial_results(squash_partial_results_)
    , max_block_size(max_block_size_)
{
    if (auto entry = cache.getWithKey(key); entry.has_value() && !QueryResultCache::IsStale()(entry->key))
    {
        skip_insert = true; /// Key already contained in cache and did not expire yet --> don't replace it
        LOG_TRACE(logger, "Skipped insert because the cache contains a non-stale query result for query {}", doubleQuoteString(key.query_string));
    }
}

QueryResultCacheWriter::QueryResultCacheWriter(const QueryResultCacheWriter & other)
    : cache(other.cache)
    , key(other.key)
    , max_entry_size_in_bytes(other.max_entry_size_in_bytes)
    , max_entry_size_in_rows(other.max_entry_size_in_rows)
    , min_query_runtime(other.min_query_runtime)
    , squash_partial_results(other.squash_partial_results)
    , max_block_size(other.max_block_size)
    , consistency_validator(other.consistency_validator)
{
}

void QueryResultCacheWriter::buffer(Chunk && chunk, ChunkType chunk_type)
{
    if (skip_insert)
        return;

    /// Reading from the query result cache is implemented using processor `SourceFromChunks` which inherits from `ISource`. The latter has
    /// logic which finishes processing (= calls `.finish()` on the output port + returns `Status::Finished`) when the derived class returns
    /// an empty chunk. If this empty chunk is not the last chunk, i.e. if it is followed by non-empty chunks, the query result will be
    /// incorrect. This situation should theoretically never occur in practice but who knows... To be on the safe side, writing into the
    /// query result cache now rejects empty chunks and thereby avoids this scenario.
    if (chunk.empty())
        return;

    std::lock_guard lock(mutex);

    switch (chunk_type)
    {
        case ChunkType::Result:
        {
            /// Normal query result chunks are simply buffered. They are squashed and compressed later in finalizeWrite().
            query_result->chunks.emplace_back(std::move(chunk));
            break;
        }
        case ChunkType::Totals:
        case ChunkType::Extremes:
        {
            /// For simplicity, totals and extremes chunks are immediately squashed (totals/extremes are obscure and even if enabled, few
            /// such chunks are expected).
            auto & buffered_chunk = (chunk_type == ChunkType::Totals) ? query_result->totals : query_result->extremes;

            convertToFullIfSparse(chunk);
            convertToFullIfConst(chunk);

            if (!buffered_chunk.has_value())
                buffered_chunk = std::move(chunk);
            else
                buffered_chunk->append(chunk);

            break;
        }
    }
}

void QueryResultCacheWriter::finalizeWrite()
{
    if (skip_insert)
        return;

    std::lock_guard lock(mutex);

    chassert(!was_finalized);

    if (consistency_validator && !consistency_validator())
    {
        LOG_TRACE(logger, "Skipped insert because a referenced table changed during execution, query: {}", doubleQuoteString(key.query_string));
        return;
    }

    if (auto query_runtime = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now() - query_start_time); query_runtime < min_query_runtime)
    {
        LOG_TRACE(logger, "Skipped insert because the query is not expensive enough, query runtime: {} msec (minimum query runtime: {} msec), query: {}",
                query_runtime.count(), min_query_runtime.count(), doubleQuoteString(key.query_string));
        return;
    }

    if (auto entry = cache.getWithKey(key); entry.has_value() && !QueryResultCache::IsStale()(entry->key))
    {
        /// Same check as in ctor because a parallel Writer could have inserted the current key in the meantime
        LOG_TRACE(logger, "Skipped insert because the cache contains a non-stale query result for query {}", doubleQuoteString(key.query_string));
        return;
    }

    if (squash_partial_results)
    {
        /// Squash partial result chunks to chunks of size 'max_block_size' each. This costs some performance but provides a more natural
        /// compression of neither too small nor big blocks. Also, it will look like 'max_block_size' is respected when the query result is
        /// served later on from the query result cache.

        Chunks squashed_chunks;
        size_t rows_remaining_in_squashed = 0; /// how many further rows can the last squashed chunk consume until it reaches max_block_size

        for (auto & chunk : query_result->chunks)
        {
            convertToFullIfSparse(chunk);
            convertToFullIfConst(chunk);

            const size_t rows_chunk = chunk.getNumRows();
            if (rows_chunk == 0)
                continue;

            size_t rows_chunk_processed = 0;
            while (true)
            {
                if (rows_remaining_in_squashed == 0)
                {
                    Chunk empty_chunk = Chunk(chunk.cloneEmptyColumns(), 0);
                    squashed_chunks.push_back(std::move(empty_chunk));
                    rows_remaining_in_squashed = max_block_size;
                }

                const size_t rows_to_append = std::min(rows_chunk - rows_chunk_processed, rows_remaining_in_squashed);
                squashed_chunks.back().append(chunk, rows_chunk_processed, rows_to_append);
                rows_chunk_processed += rows_to_append;
                rows_remaining_in_squashed -= rows_to_append;

                if (rows_chunk_processed == rows_chunk)
                    break;
            }
        }

        query_result->chunks = std::move(squashed_chunks);
    }

    if (key.is_compressed)
    {
        /// Compress result chunks. Reduces the space consumption of the cache but means reading from it will be slower due to decompression.

        Chunks compressed_chunks;

        for (const auto & chunk : query_result->chunks)
        {
            const Columns & columns = chunk.getColumns();
            Columns compressed_columns;
            for (const auto & column : columns)
            {
                auto compressed_column = column->compress(/*force_compression=*/false);
                compressed_columns.push_back(compressed_column);
            }
            Chunk compressed_chunk(compressed_columns, chunk.getNumRows());
            compressed_chunks.push_back(std::move(compressed_chunk));
        }
        query_result->chunks = std::move(compressed_chunks);
    }

    /// Check more reasons why the entry must not be cached.

    auto count_rows_in_chunks = [](const QueryResultCache::Entry & entry)
    {
        size_t res = 0;
        for (const auto & chunk : entry.chunks)
            res += chunk.getNumRows();
        res += entry.totals.has_value() ? entry.totals->getNumRows() : 0;
        res += entry.extremes.has_value() ? entry.extremes->getNumRows() : 0;
        return res;
    };

    size_t new_entry_size_in_bytes = QueryResultCache::QueryResultCacheEntryWeight()(*query_result);
    size_t new_entry_size_in_rows = count_rows_in_chunks(*query_result);

    if ((new_entry_size_in_bytes > max_entry_size_in_bytes) || (new_entry_size_in_rows > max_entry_size_in_rows))
    {
        LOG_TRACE(logger, "Skipped insert because the query result is too big, query result size: {} (maximum size: {}), query result size in rows: {} (maximum size: {}), query: {}",
                formatReadableSizeWithBinarySuffix(new_entry_size_in_bytes, 0), formatReadableSizeWithBinarySuffix(max_entry_size_in_bytes, 0), new_entry_size_in_rows, max_entry_size_in_rows, doubleQuoteString(key.query_string));
        return;
    }

    cache.set(key, query_result);

    LOG_TRACE(logger, "Stored query result of query {}", doubleQuoteString(key.query_string));

    was_finalized = true;
}

/// Creates a source processor which serves result chunks stored in the query result cache, and separate sources for optional totals/extremes.
void QueryResultCacheReader::buildSourceFromChunks(Block header, Chunks && chunks, const std::optional<Chunk> & totals, const std::optional<Chunk> & extremes)
{
    source_from_chunks = std::make_unique<SourceFromChunks>(header, std::move(chunks));

    if (totals.has_value())
    {
        Chunks chunks_totals;
        chunks_totals.emplace_back(totals->clone());
        source_from_chunks_totals = std::make_unique<SourceFromChunks>(header, std::move(chunks_totals));
    }

    if (extremes.has_value())
    {
        Chunks chunks_extremes;
        chunks_extremes.emplace_back(extremes->clone());
        source_from_chunks_extremes = std::make_unique<SourceFromChunks>(header, std::move(chunks_extremes));
    }
}

QueryResultCacheReader::QueryResultCacheReader(Cache & cache_, const Cache::Key & key, const std::lock_guard<std::mutex> &)
{
    auto entry = cache_.getWithKey(key);

    if (!entry.has_value())
    {
        LOG_TRACE(logger, "No query result found for query {}", doubleQuoteString(key.query_string));
        return;
    }

    const auto & entry_key = entry->key;
    const auto & entry_mapped = entry->mapped;

    const bool is_same_user_id = ((!entry_key.user_id.has_value() && !key.user_id.has_value()) || (entry_key.user_id.has_value() && key.user_id.has_value() && *entry_key.user_id == *key.user_id));
    const bool is_same_current_user_roles = (entry_key.current_user_roles == key.current_user_roles);
    if (!entry_key.is_shared && (!is_same_user_id || !is_same_current_user_roles))
    {
        LOG_TRACE(logger, "Inaccessible query result found for query {}", doubleQuoteString(key.query_string));
        return;
    }

    if (QueryResultCache::IsStale()(entry_key))
    {
        LOG_TRACE(logger, "Stale query result found for query {}", doubleQuoteString(key.query_string));
        return;
    }

    if (!entry_key.is_compressed)
    {
        // Cloning chunks isn't exactly great. It could be avoided by another indirection, i.e. wrapping Entry's members chunks, totals and
        // extremes into shared_ptrs and assuming that the lifecycle of these shared_ptrs coincides with the lifecycle of the Entry
        // shared_ptr. This is not done 1. to keep things simple 2. this case (uncompressed chunks) is the exceptional case, in the other
        // case (the default case aka. compressed chunks) we need to decompress the entry anyways and couldn't apply the potential
        // optimization.

        Chunks cloned_chunks;
        for (const auto & chunk : entry_mapped->chunks)
            cloned_chunks.push_back(chunk.clone());

        buildSourceFromChunks(entry_key.header, std::move(cloned_chunks), entry_mapped->totals, entry_mapped->extremes);
    }
    else
    {
        Chunks decompressed_chunks;
        const Chunks & chunks = entry_mapped->chunks;
        for (const auto & chunk : chunks)
        {
            const Columns & columns = chunk.getColumns();
            Columns decompressed_columns;
            for (const auto & column : columns)
            {
                auto decompressed_column = column->decompress();
                decompressed_columns.push_back(decompressed_column);
            }
            Chunk decompressed_chunk(decompressed_columns, chunk.getNumRows());
            decompressed_chunks.push_back(std::move(decompressed_chunk));
        }

        buildSourceFromChunks(entry_key.header, std::move(decompressed_chunks), entry_mapped->totals, entry_mapped->extremes);
    }

    LOG_TRACE(logger, "Query result found for query {}", doubleQuoteString(key.query_string));
}

bool QueryResultCacheReader::hasCacheEntryForKey() const
{
    bool has_entry = (source_from_chunks != nullptr);

    if (has_entry)
        ProfileEvents::increment(ProfileEvents::QueryCacheHits);
    else
        ProfileEvents::increment(ProfileEvents::QueryCacheMisses);

    return has_entry;
}

std::unique_ptr<SourceFromChunks> QueryResultCacheReader::getSource()
{
    return std::move(source_from_chunks);
}

std::unique_ptr<SourceFromChunks> QueryResultCacheReader::getSourceTotals()
{
    return std::move(source_from_chunks_totals);
}

std::unique_ptr<SourceFromChunks> QueryResultCacheReader::getSourceExtremes()
{
    return std::move(source_from_chunks_extremes);
}

QueryResultCache::QueryResultCache(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_)
    : cache(std::make_unique<TTLCachePolicy<Key, Entry, KeyHasher, QueryResultCacheEntryWeight, IsStale>>(
          std::make_unique<PerUserTTLCachePolicyUserQuota>()))
{
    updateConfiguration(max_size_in_bytes, max_entries, max_entry_size_in_bytes_, max_entry_size_in_rows_);
}

void QueryResultCache::updateConfiguration(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_)
{
    std::lock_guard lock(mutex);
    cache.setMaxSizeInBytes(max_size_in_bytes);
    cache.setMaxCount(max_entries);
    max_entry_size_in_bytes = max_entry_size_in_bytes_;
    max_entry_size_in_rows = max_entry_size_in_rows_;
}

QueryResultCacheReader QueryResultCache::createReader(const Key & key)
{
    std::lock_guard lock(mutex);
    return QueryResultCacheReader(cache, key, lock);
}

QueryResultCacheWriter QueryResultCache::createWriter(
    const Key & key,
    std::chrono::milliseconds min_query_runtime,
    bool squash_partial_results,
    size_t max_block_size,
    size_t max_query_result_cache_size_in_bytes_quota,
    size_t max_query_result_cache_entries_quota)
{
    /// Update the per-user cache quotas with the values stored in the query context. This happens per query which writes into the query
    /// cache. Obviously, this is overkill but I could find the good place to hook into which is called when the settings profiles in
    /// users.xml change.
    /// user_id == std::nullopt is the internal user for which no quota can be configured
    if (key.user_id.has_value())
        cache.setQuotaForUser(*key.user_id, max_query_result_cache_size_in_bytes_quota, max_query_result_cache_entries_quota);

    std::lock_guard lock(mutex);
    return QueryResultCacheWriter(cache, key, max_entry_size_in_bytes, max_entry_size_in_rows, min_query_runtime, squash_partial_results, max_block_size);
}

void QueryResultCache::clear(const std::optional<String> & tag)
{
    if (tag)
    {
        auto predicate = [tag](const Key & key, const Cache::MappedPtr &) { return key.tag == tag.value(); };
        cache.remove(predicate);
    }
    else
    {
        cache.clear();
    }

    std::lock_guard lock(mutex);
    times_executed.clear();
}

size_t QueryResultCache::sizeInBytes() const
{
    return cache.sizeInBytes();
}

size_t QueryResultCache::count() const
{
    return cache.count();
}

size_t QueryResultCache::recordQueryRun(const Key & key)
{
    std::lock_guard lock(mutex);
    size_t times = ++times_executed[key];
    // Regularly drop times_executed to avoid DOS-by-unlimited-growth.
    static constexpr auto TIMES_EXECUTED_MAX_SIZE = 10'000uz;
    if (times_executed.size() > TIMES_EXECUTED_MAX_SIZE)
        times_executed.clear();
    return times;
}

std::vector<QueryResultCache::Cache::KeyMapped> QueryResultCache::dump() const
{
    return cache.dump();
}

}
