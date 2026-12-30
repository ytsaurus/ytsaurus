#include "storage_yt_materialized_view.h"

#include "broker_topic.h"
#include "config.h"
#include "host.h"
#include "query_context.h"
#include "storage_distributor.h"
#include "table.h"
#include "yt_database_base.h"

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/client/cypress_client/public.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/ypath/public.h>

#include <yt/yt/core/ytree/convert.h>

#include <Common/checkStackSize.h>

#include <Core/Settings.h>

#include <Databases/DatabaseOnDisk.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/getHeaderForProcessingStage.h>
#include <Interpreters/InterpreterCreateQuery.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>

#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <Storages/MaterializedView/RefreshSchedule.h>

#include <Storages/SelectQueryDescription.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageSnapshot.h>

#include <util/random/random.h>

#include <algorithm>
#include <optional>
#include <string_view>
#include <utility>

namespace DB::Setting {

////////////////////////////////////////////////////////////////////////////////

extern const SettingsOverflowMode distinct_overflow_mode;
extern const SettingsOverflowModeGroupBy group_by_overflow_mode;
extern const SettingsOverflowMode join_overflow_mode;
extern const SettingsOverflowMode read_overflow_mode;
extern const SettingsOverflowMode read_overflow_mode_leaf;
extern const SettingsOverflowMode result_overflow_mode;
extern const SettingsOverflowMode set_overflow_mode;
extern const SettingsOverflowMode sort_overflow_mode;
extern const SettingsOverflowMode timeout_overflow_mode;
extern const SettingsOverflowMode timeout_overflow_mode_leaf;
extern const SettingsOverflowMode transfer_overflow_mode;

////////////////////////////////////////////////////////////////////////////////

} // namespace DB::Setting

namespace NYT::NClickHouseServer {

using namespace NYPath;
using namespace NApi;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NObjectClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

//! Remove columns from targetHeader that do not exist in sourceHeader.
void RemoveNonCommonColumns(const DB::Block& sourceHeader, DB::Block& targetHeader)
{
    std::set<size_t> targetOnlyPositions;
    for (const auto& column : targetHeader) {
        if (!sourceHeader.has(column.name)) {
            targetOnlyPositions.insert(targetHeader.getPositionByName(column.name));
        }
    }
    targetHeader.erase(targetOnlyPositions);
}

DB::ASTSelectQuery& GetSingleSelectQuery(DB::ASTSelectWithUnionQuery* selectWithUnion)
{
    if (!selectWithUnion ||
        !selectWithUnion->list_of_selects ||
        selectWithUnion->list_of_selects->children.size() != 1)
    {
        THROW_ERROR_EXCEPTION("Materialized view SELECT must contain a single query");
    }

    auto* select = selectWithUnion->list_of_selects->children[0]->as<DB::ASTSelectQuery>();
    if (!select) {
        THROW_ERROR_EXCEPTION("Materialized view SELECT must contain a simple SELECT query");
    }

    return *select;
}

const DB::ASTSelectQuery& GetSingleSelectQuery(const DB::ASTCreateQuery& create)
{
    return GetSingleSelectQuery(create.select);
}

struct TMaterializedViewSource
{
    std::optional<DB::StorageID> TableId;
    TYPath TableRangePath;
};

TMaterializedViewSource GetMaterializedViewSource(
    const DB::ASTCreateQuery& create,
    const DB::ContextPtr& context)
{
    const auto* tableExpression = GetSingleTableExpressionOrThrow(&GetSingleSelectQuery(create));

    if (tableExpression->table_function) {
        const auto* function = tableExpression->table_function->as<const DB::ASTFunction>();
        if (!function || function->name != "concatYtTablesRange") {
            THROW_ERROR_EXCEPTION(
                "Materialized view SELECT must read from a single YT table, broker topic table or concatYtTablesRange");
        }

        const auto& arguments = function->arguments->as<const DB::ASTExpressionList&>().children;
        if (arguments.size() != 1) {
            THROW_ERROR_EXCEPTION(
                "Materialized view concatYtTablesRange source requires exactly one directory argument");
        }

        auto argument = arguments[0]->clone();
        argument = DB::evaluateConstantExpressionOrIdentifierAsLiteral(argument, context);
        const auto* literal = argument->as<const DB::ASTLiteral>();
        if (!literal || literal->value.getType() != DB::Field::Types::String) {
            THROW_ERROR_EXCEPTION("Materialized view concatYtTablesRange directory must be a constant string");
        }

        return {
            .TableRangePath = TRichYPath::Parse(literal->value.safeGet<std::string>()).GetPath(),
        };
    }

    const auto* identifier = tableExpression->database_and_table_name
        ? tableExpression->database_and_table_name->as<const DB::ASTTableIdentifier>()
        : nullptr;
    if (!identifier) {
        THROW_ERROR_EXCEPTION(
            "Materialized view SELECT must read from a single YT table, broker topic table or concatYtTablesRange");
    }

    auto tableId = identifier->getTableId();
    if (tableId.database_name.empty()) {
        tableId.database_name = context->getCurrentDatabase();
    }
    return {
        .TableId = std::move(tableId),
    };
}

TObjectId GetTableRangeObjectId(TQueryContext* queryContext, const TYPath& path)
{
    TListNodeOptions listOptions;
    static_cast<TMasterReadOptions&>(listOptions) = *queryContext->SessionSettings->CypressReadOptions;
    listOptions.Attributes = {"path", "type", "dynamic"};
    auto children = ConvertTo<IListNodePtr>(WaitFor(queryContext->Client()->ListNode(path, listOptions))
        .ValueOrThrow())
        ->GetChildren();

    for (const auto& child : children) {
        const auto& attributes = child->Attributes();
        if (attributes.Get<EObjectType>("type") != EObjectType::Table) {
            continue;
        }
        THROW_ERROR_EXCEPTION_IF(attributes.Find<bool>("dynamic").value_or(false),
            "Materialized view concatYtTablesRange source contains a dynamic table")
            .With("source_path", attributes.Get<TYPath>("path"));
    }

    TGetNodeOptions getOptions;
    static_cast<TMasterReadOptions&>(getOptions) = *queryContext->SessionSettings->CypressReadOptions;
    return ConvertTo<TObjectId>(WaitFor(queryContext->Client()->GetNode(path + "/@id", getOptions))
        .ValueOrThrow());
}

void NormalizeRefreshOverflowSettings(DB::IAST* node)
{
    checkStackSize();
    if (auto* select = node->as<DB::ASTSelectQuery>(); select && select->settings()) {
        const auto& overrides = GetMaterializedViewOverflowSettings();
        auto& settings = select->settings()->as<DB::ASTSetQuery&>();
        auto isOverflowMode = [&] (std::string_view name) {
            return overrides.tryGet(DB::Settings::resolveName(name)) != nullptr;
        };
        std::erase_if(settings.changes, [&] (const DB::SettingChange& change) {
            return isOverflowMode(change.name);
        });
        std::erase_if(settings.default_settings, isOverflowMode);

        // A profile in the SELECT can override the request settings.
        if (settings.changes.tryGet("profile")) {
            settings.changes.insert(settings.changes.end(), overrides.begin(), overrides.end());
        } else if (settings.changes.empty() && settings.default_settings.empty() && settings.query_parameters.empty()) {
            select->setExpression(DB::ASTSelectQuery::Expression::SETTINGS, nullptr);
        }
    }

    for (const auto& child : node->children) {
        NormalizeRefreshOverflowSettings(child.get());
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

const DB::ASTTableExpression* GetSingleTableExpressionOrThrow(const DB::ASTSelectQuery* selectQuery)
{
    if (!selectQuery) {
        THROW_ERROR_EXCEPTION("Materialized view SELECT has malformed table expression");
    }

    const auto& tables = selectQuery->tables();
    if (!tables || tables->children.size() != 1) {
        THROW_ERROR_EXCEPTION("Materialized view SELECT must read from a single source");
    }

    const auto* element = tables->children[0]->as<const DB::ASTTablesInSelectQueryElement>();
    if (!element || !element->table_expression) {
        THROW_ERROR_EXCEPTION("Materialized view SELECT has malformed table expression");
    }

    return &element->table_expression->as<const DB::ASTTableExpression&>();
}

DB::ASTTableExpression* GetSingleTableExpressionOrThrow(DB::ASTSelectQuery* selectQuery)
{
    return const_cast<DB::ASTTableExpression*>(
        GetSingleTableExpressionOrThrow(static_cast<const DB::ASTSelectQuery*>(selectQuery)));
}

TInstant ComputeNextRefreshTime(const DB::RefreshSchedule& schedule, std::chrono::sys_seconds timeslot)
{
    constexpr i64 MaxRandomness = 1'000'000'000;
    auto randomness = static_cast<i64>(RandomNumber<ui64>(2 * MaxRandomness + 1)) - MaxRandomness;
    auto next = schedule.addRandomSpread(schedule.advance(timeslot), randomness);
    return TInstant::MicroSeconds(
        std::chrono::duration_cast<std::chrono::microseconds>(next.time_since_epoch()).count());
}

const DB::SettingsChanges& GetMaterializedViewOverflowSettings()
{
    static const auto Changes = [] {
        DB::Settings settings;
        settings[DB::Setting::distinct_overflow_mode] = DB::OverflowMode::THROW;
        settings[DB::Setting::group_by_overflow_mode] = DB::OverflowMode::THROW;
        settings[DB::Setting::join_overflow_mode] = DB::OverflowMode::THROW;
        settings[DB::Setting::read_overflow_mode] = DB::OverflowMode::THROW;
        settings[DB::Setting::read_overflow_mode_leaf] = DB::OverflowMode::THROW;
        settings[DB::Setting::result_overflow_mode] = DB::OverflowMode::THROW;
        settings[DB::Setting::set_overflow_mode] = DB::OverflowMode::THROW;
        settings[DB::Setting::sort_overflow_mode] = DB::OverflowMode::THROW;
        settings[DB::Setting::timeout_overflow_mode] = DB::OverflowMode::THROW;
        settings[DB::Setting::timeout_overflow_mode_leaf] = DB::OverflowMode::THROW;
        settings[DB::Setting::transfer_overflow_mode] = DB::OverflowMode::THROW;
        return settings.changes();
    }();
    return Changes;
}

////////////////////////////////////////////////////////////////////////////////

class TStorageYtMaterializedView
    : public DB::IStorage
    , public IStorageYtMaterializedView
{
public:
    TStorageYtMaterializedView(
        const DB::StorageID& storageId,
        const DB::ASTCreateQuery& createQuery,
        const DB::ColumnsDescription& columns,
        DB::StorageID targetTableId,
        const std::string& comment)
        : DB::IStorage(storageId)
        , TargetTableId_(std::move(targetTableId))
    {
        DB::StorageInMemoryMetadata storageMetadata;
        storageMetadata.setColumns(columns);
        if (!createQuery.select) {
            THROW_ERROR_EXCEPTION("Materialized view SELECT query is not specified");
        }

        DB::SelectQueryDescription selectQueryDescription;
        selectQueryDescription.select_query = createQuery.select->clone();
        if (!createQuery.refresh_strategy) {
            selectQueryDescription.inner_query = GetSingleSelectQuery(createQuery).clone();
        }
        storageMetadata.setSelectQuery(std::move(selectQueryDescription));
        if (createQuery.sql_security) {
            storageMetadata.setSQLSecurity(createQuery.sql_security->as<DB::ASTSQLSecurity&>());
        }
        if (!comment.empty()) {
            storageMetadata.setComment(comment);
        }
        setInMemoryMetadata(storageMetadata);
    }

    std::string getName() const override { return "MaterializedView"; }

    bool isView() const override { return true; }

    IStorageDistributorPtr ResolveTargetDistributor(DB::ContextPtr context) const override
    {
        return std::dynamic_pointer_cast<IStorageDistributor>(ResolveTarget(context));
    }

    void read(
        DB::QueryPlan& queryPlan,
        const DB::Names& columnNames,
        const DB::StorageSnapshotPtr& storageSnapshot,
        DB::SelectQueryInfo& queryInfo,
        DB::ContextPtr localContext,
        DB::QueryProcessingStage::Enum processedStage,
        size_t maxBlockSize,
        size_t numStreams) override
    {
        auto storage = ResolveTarget(localContext);
        auto targetMetadataSnapshot = storage->getInMemoryMetadataPtr();
        auto targetStorageSnapshot = storage->getStorageSnapshot(targetMetadataSnapshot, localContext);

        storage->read(queryPlan, columnNames, targetStorageSnapshot, queryInfo, localContext, processedStage, maxBlockSize, numStreams);

        if (queryPlan.isInitialized()) {
            auto viewHeader = DB::getHeaderForProcessingStage(columnNames, storageSnapshot, queryInfo, localContext, processedStage);
            auto targetHeader = queryPlan.getCurrentHeader();

            RemoveNonCommonColumns(viewHeader, targetHeader);
            RemoveNonCommonColumns(targetHeader, viewHeader);

            if (!DB::blocksHaveEqualStructure(viewHeader, targetHeader)) {
                auto convertingActions = DB::ActionsDAG::makeConvertingActions(
                    targetHeader.getColumnsWithTypeAndName(),
                    viewHeader.getColumnsWithTypeAndName(),
                    DB::ActionsDAG::MatchColumnsMode::Name);
                convertingActions.removeUnusedActions();
                auto convertingStep = std::make_unique<DB::ExpressionStep>(queryPlan.getCurrentHeader(), std::move(convertingActions));
                convertingStep->setStepDescription("Convert target table structure to MaterializedView structure");
                queryPlan.addStep(std::move(convertingStep));
            }

            queryPlan.addStorageHolder(storage);
        }
    }

    DB::SinkToStoragePtr write(
        const DB::ASTPtr& /*query*/,
        const DB::StorageMetadataPtr& /*metadataSnapshot*/,
        DB::ContextPtr /*context*/,
        bool /*asyncInsert*/) override
    {
        THROW_ERROR_EXCEPTION("Write to a materialized view is not supported in CHYT");
    }

    DB::QueryProcessingStage::Enum getQueryProcessingStage(
        DB::ContextPtr localContext,
        DB::QueryProcessingStage::Enum toStage,
        const DB::StorageSnapshotPtr& /*storageSnapshot*/,
        DB::SelectQueryInfo& queryInfo) const override
    {
        auto target = ResolveTarget(localContext);
        return target->getQueryProcessingStage(
            localContext,
            toStage,
            target->getStorageSnapshot(target->getInMemoryMetadataPtr(), localContext),
            queryInfo);
    }

    DB::StorageSnapshotPtr getStorageSnapshot(
        const DB::StorageMetadataPtr& metadataSnapshot,
        DB::ContextPtr queryContext) const override
    {
        return std::make_shared<DB::StorageSnapshot>(*this, metadataSnapshot, ResolveTarget(queryContext)->getVirtualsPtr());
    }

    // The target is always a YT table backed by TStorageDistributor,
    // so these mirror its class constants instead of resolving the target.
    bool supportsSampling() const override { return true; }
    bool supportsPrewhere() const override { return true; }
    bool supportsParallelInsert() const override { return true; }
    bool isRemote() const override { return true; }

private:
    const DB::StorageID TargetTableId_;

    DB::StoragePtr ResolveTarget(DB::ContextPtr context) const
    {
        return DB::DatabaseCatalog::instance().getTable(TargetTableId_, context);
    }
};

////////////////////////////////////////////////////////////////////////////////

void RegisterStorageYtMaterializedView(DB::StorageFactory& factory)
{
    factory.registerStorage("MaterializedView", [] (const DB::StorageFactory::Arguments& args) -> DB::StoragePtr {
        auto database = DB::DatabaseCatalog::instance().getDatabase(args.table_id.database_name);
        if (dynamic_cast<TYtDatabaseBase*>(database.get())) {
            return std::make_shared<TStorageYtMaterializedView>(
                args.table_id,
                args.query,
                args.columns,
                args.query.getTargetTableID(DB::ViewTarget::To),
                args.comment);
        }

        return std::make_shared<DB::StorageMaterializedView>(
            args.table_id,
            args.getLocalContext(),
            args.query,
            args.columns,
            args.mode,
            args.comment,
            args.is_restore_from_backup);
    });
}

////////////////////////////////////////////////////////////////////////////////

TMaterializedViewConfiguration BuildMaterializedViewConfiguration(
    const DB::ContextPtr& context,
    const DB::StoragePtr& table,
    const DB::ASTPtr& query)
{
    auto* queryContext = GetQueryContext(context);
    auto materializedView = std::dynamic_pointer_cast<IStorageYtMaterializedView>(table);
    YT_VERIFY(materializedView);

    const auto& create = query->as<const DB::ASTCreateQuery&>();
    if (create.is_populate) {
        THROW_ERROR_EXCEPTION("POPULATE is not supported for materialized views in CHYT");
    }
    if (create.refresh_strategy) {
        THROW_ERROR_EXCEPTION_IF(create.refresh_strategy->dependencies,
            "REFRESH DEPENDS ON is not supported in CHYT");
        THROW_ERROR_EXCEPTION_IF(create.refresh_strategy->settings,
            "REFRESH SETTINGS are not supported in CHYT");
    }
    if (create.getTargetTableID(DB::ViewTarget::To).empty()) {
        THROW_ERROR_EXCEPTION("Materialized views in CHYT require an explicit TO clause with a target YT table");
    }

    auto cloned = query->clone();
    auto& clonedCreate = cloned->as<DB::ASTCreateQuery&>();
    NormalizeRefreshOverflowSettings(clonedCreate.select);

    // Background view updates are executed on behalf of the creator, so the persisted
    // statement must pin a concrete definer; an omitted or CURRENT_USER clause falls
    // back to the query user.
    const auto& user = context->getClientInfo().initial_user;
    if (!clonedCreate.sql_security) {
        clonedCreate.sql_security = std::make_shared<DB::ASTSQLSecurity>();
    }
    auto& sqlSecurity = clonedCreate.sql_security->as<DB::ASTSQLSecurity&>();
    if (sqlSecurity.type && *sqlSecurity.type != SQLSecurityType::DEFINER) {
        THROW_ERROR_EXCEPTION("Materialized views in CHYT support only SQL SECURITY DEFINER");
    }
    if (!sqlSecurity.definer || sqlSecurity.is_definer_current_user) {
        sqlSecurity.type = SQLSecurityType::DEFINER;
        sqlSecurity.is_definer_current_user = false;
        sqlSecurity.definer = std::make_shared<DB::ASTUserNameWithHost>(user);
    } else if (auto definer = sqlSecurity.definer->toString(); definer != user) {
        THROW_ERROR_EXCEPTION("Materialized view definer %Qv must match the query user %Qv",
            definer,
            user);
    }

    auto populate = queryContext->GetContextSettings(context)->MaterializedViewPopulate;

    auto getSingleTable = [] (const IStorageDistributorPtr& distributor, TStringBuf role) {
        THROW_ERROR_EXCEPTION_IF(!distributor,
            "Materialized view %v table must be a YT table",
            role);

        auto tables = distributor->GetTables();
        THROW_ERROR_EXCEPTION_IF(tables.size() != 1,
            "Materialized view %v table must resolve to a single YT table",
            role);
        return tables[0];
    };

    auto targetTable = getSingleTable(
        materializedView->ResolveTargetDistributor(context),
        "target");
    auto targetPath = targetTable->GetPath();
    if (clonedCreate.refresh_strategy) {
        THROW_ERROR_EXCEPTION_IF(targetTable->Dynamic,
            "Materialized view target table %v must be static",
            targetPath)
            .With("target_path", targetPath);

        std::optional<TInstant> nextRefreshTime;
        std::optional<TInstant> lastCompletedTimeslot;
        if (clonedCreate.is_create_empty) {
            DB::RefreshSchedule schedule(*clonedCreate.refresh_strategy);
            auto nowSeconds = TInstant::Now().Seconds();
            auto nowChrono = std::chrono::sys_seconds(std::chrono::seconds(nowSeconds));
            nextRefreshTime = ComputeNextRefreshTime(schedule, nowChrono);
            lastCompletedTimeslot = TInstant::Seconds(nowSeconds);
        }
        return {
            .CreateStatement = DB::getObjectDefinitionFromCreateQuery(cloned),
            .Creator = user,
            .SourceType = EMaterializedViewSourceType::Query,
            .TargetPath = targetPath,
            .NextRefreshTime = nextRefreshTime,
            .LastCompletedTimeslot = lastCompletedTimeslot,
        };
    }

    auto source = GetMaterializedViewSource(clonedCreate, context);
    if (targetTable->Dynamic) {
        auto atomicity = ConvertTo<NTransactionClient::EAtomicity>(WaitFor(queryContext->Client()->GetNode(
            FromObjectId(targetTable->ObjectId) + "/@atomicity"))
            .ValueOrThrow());
        THROW_ERROR_EXCEPTION_IF(atomicity != NTransactionClient::EAtomicity::Full,
            "Materialized view target table %v requires full atomicity",
            targetPath);
    }

    if (!source.TableId) {
        return {
            .CreateStatement = DB::getObjectDefinitionFromCreateQuery(cloned),
            .Creator = user,
            .SourceType = EMaterializedViewSourceType::TableRange,
            .SourcePath = source.TableRangePath,
            .TargetPath = targetPath,
            .SourceObjectId = GetTableRangeObjectId(queryContext, source.TableRangePath),
            .TargetDynamic = targetTable->Dynamic,
            .Populate = populate,
        };
    }

    auto sourceStorage = DB::DatabaseCatalog::instance().getTable(*source.TableId, context);
    if (auto brokerTable = TryGetPersistedBrokerTableSource(sourceStorage)) {
        auto& select = GetSingleSelectQuery(clonedCreate.select);
        auto* tableExpression = GetSingleTableExpressionOrThrow(&select);
        auto& identifier = tableExpression->database_and_table_name->as<DB::ASTTableIdentifier&>();
        identifier.resetTable(source.TableId->database_name, source.TableId->table_name);

        auto* host = queryContext->Host;
        auto snapshot = WaitFor(host->GetBrokerMetadataFetcher()->FetchSnapshot(sourceStorage))
            .ValueOrThrow();
        THROW_ERROR_EXCEPTION_IF(!snapshot.TopicId && !host->GetConfig()->MaterializedViews->AllowBrokerTopicsWithoutId,
            "Broker does not expose a topic ID for table %Qv",
            sourceStorage->getStorageID().getFullTableName());

        return {
            .CreateStatement = DB::getObjectDefinitionFromCreateQuery(cloned),
            .Creator = user,
            .SourceType = EMaterializedViewSourceType::BrokerTopic,
            .TargetPath = targetPath,
            .SourceObjectId = brokerTable->ObjectId,
            .TargetDynamic = targetTable->Dynamic,
            .Populate = populate,
            .BrokerSnapshot = std::move(snapshot),
            .BrokerSourceIdentity = std::move(brokerTable->SourceIdentity),
        };
    }

    auto sourceTable = getSingleTable(
        std::dynamic_pointer_cast<IStorageDistributor>(sourceStorage),
        "source");
    auto sourcePath = sourceTable->GetPath();
    THROW_ERROR_EXCEPTION_IF(sourceTable->ObjectId == targetTable->ObjectId,
        "Materialized view target table %v cannot also be its source",
        targetPath);
    if (sourceTable->Dynamic) {
        if (sourceTable->Schema->IsSorted()) {
            THROW_ERROR_EXCEPTION("Materialized view dynamic source must be an ordered table")
                .With("source_path", sourcePath);
        }
        if (!sourceTable->EnableDynamicStoreRead) {
            THROW_ERROR_EXCEPTION("Materialized view dynamic source must have enable_dynamic_store_read")
                .With("source_path", sourcePath);
        }
    }

    return {
        .CreateStatement = DB::getObjectDefinitionFromCreateQuery(cloned),
        .Creator = user,
        .SourceType = sourceTable->Dynamic
            ? EMaterializedViewSourceType::Queue
            : EMaterializedViewSourceType::StaticTable,
        .SourcePath = sourcePath,
        .TargetPath = targetPath,
        .SourceObjectId = sourceTable->ObjectId,
        .TargetDynamic = targetTable->Dynamic,
        .Populate = populate,
    };
}

////////////////////////////////////////////////////////////////////////////////

DB::StoragePtr CreateStorageYtMaterializedView(
    const DB::StorageID& storageId,
    const DB::ASTCreateQuery& createQuery,
    NYPath::TYPath targetPath,
    DB::ContextPtr context)
{
    auto columns = DB::InterpreterCreateQuery::getColumnsDescription(
        *createQuery.columns_list->columns,
        context,
        DB::LoadingStrictnessLevel::ATTACH);
    auto comment = createQuery.comment
        ? createQuery.comment->as<DB::ASTLiteral&>().value.safeGet<std::string>()
        : std::string{};

    return std::make_shared<TStorageYtMaterializedView>(
        storageId,
        createQuery,
        columns,
        DB::StorageID("YT", std::move(targetPath)),
        comment);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
