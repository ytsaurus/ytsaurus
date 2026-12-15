#include "yt_database_base.h"

#include "storage_distributor.h"
#include "storage_yt_materialized_view.h"
#include "dictionary_source.h"
#include "helpers.h"
#include "query_context.h"
#include "table.h"
#include "host.h"
#include "cypress_object_repository.h"
#include "broker_topic.h"

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/rpc_helpers.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/yt/string/string.h>

#include <Common/Exception.h>

#include <Interpreters/Context.h>
#include <Interpreters/ExternalDictionariesLoader.h>

#include <Storages/IStorage.h>
#include <Storages/StorageDictionary.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserCreateQuery.h>

#include <DBPoco/Util/XMLConfiguration.h>

#include <memory>
#include <string>
#include <vector>

namespace NYT::NClickHouseServer {

using namespace NApi;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;
using namespace NStatisticPath;

////////////////////////////////////////////////////////////////////////////////

TYtDatabaseBase::TYtDatabaseBase(String databaseName, THost* host)
    : DB::IDatabase(std::move(databaseName))
    , Host_(host)
{ }

void TYtDatabaseBase::createTable(
    const DB::ContextPtr context,
    const std::string& /*name*/,
    const DB::StoragePtr& table,
    const DB::ASTPtr& query)
{
    if (table->getName() == "Dictionary") {
        Host_->GetCypressObjectRepository()->WriteDictionary(
            context,
            table->getStorageID(),
            dynamic_pointer_cast<DB::StorageDictionary>(table)->getConfiguration());

    } else if (table->getName() == "MaterializedView") {
        auto objectRepository = Host_->GetCypressObjectRepository();
        auto config = BuildMaterializedViewConfiguration(context, table, query);
        objectRepository->WriteMaterializedView(
            context,
            table->getStorageID(),
            config);

    } else if (table->getName() == BrokerTopicEngineName) {
        Host_->GetCypressObjectRepository()->WritePersistedTable(context, table->getStorageID(), query);

    } else if (table->getName() != "StorageDistributor") {
        THROW_ERROR_EXCEPTION("Table engine %Qv may not be stored in YT database: "
            "only YtTable, Dictionary, MaterializedView and BrokerTopic engines are supported",
            table->getName());
    }
    // Table already created, nothing to do here.
}

void TYtDatabaseBase::shutdown()
{
    // Do nothing.
}

bool TYtDatabaseBase::isTableExist(const String& name, DB::ContextPtr context) const
{
    return DoGetTable(context, name) != nullptr;
}

DB::StoragePtr TYtDatabaseBase::tryGetTable(const String& name, DB::ContextPtr context) const
{
    return DoGetTable(context, name);
}


bool TYtDatabaseBase::empty() const
{
    // TODO(max42): what does this affect?
    return false;
}

bool TYtDatabaseBase::canContainMergeTreeTables() const
{
    return false;
}

bool TYtDatabaseBase::canContainDistributedTables() const
{
    return false;
}

bool TYtDatabaseBase::supportsAtomicTableReplacement() const
{
    return true;
}

DB::ASTPtr TYtDatabaseBase::getCreateDatabaseQuery() const
{
    THROW_ERROR_EXCEPTION("Getting CREATE DATABASE query is not supported");
}

void TYtDatabaseBase::dropTable(DB::ContextPtr context, const String& name, bool /*noDelay*/)
{
    auto* queryContext = GetQueryContext(context);
    auto timerGuard = queryContext->CreateStatisticsTimerGuard(
        SlashedStatisticPath(
            Format("/%v_database/drop_table", AsciiStringToLower(getDatabaseName()))).ValueOrThrow());

    #ifndef NDEBUG
    if (auto breakpointFilename = queryContext->SessionSettings->Testing->DropTableBreakpoint) {
        HandleBreakpoint(*breakpointFilename, queryContext->Client());
    }
    #endif

    DB::StorageID storageId(getDatabaseName(), name);
    if (queryContext->LastResolvedCliqueObject &&
        queryContext->LastResolvedCliqueObject->StorageId == storageId)
    {
        const auto& resolvedObject = *queryContext->LastResolvedCliqueObject;
        Host_->GetCypressObjectRepository()->DeleteObject(
            context,
            resolvedObject);
        return;
    }

    auto richPath = TRichYPath::Parse(getTableDataPath(name));
    ValidateTablePathForModification(richPath);
    const auto& path = richPath.GetPath();

    if (queryContext->ParentTransactionId) {
        queryContext->InitializeQueryWriteTransaction();

        TRemoveNodeOptions options;
        options.TransactionId = queryContext->WriteTransactionId;
        WaitFor(queryContext->Client()->RemoveNode(path, options))
            .ThrowOnError();

        queryContext->CommitWriteTransaction();
    } else {
        // We can't use Client->RemoveNode() because we need to get the revision of the removed node.
        auto proxy = NObjectClient::CreateObjectServiceWriteProxy(queryContext->Client());
        auto batchReq = proxy.ExecuteBatch();
        batchReq->AddRequest(TYPathProxy::Remove(path));
        auto batchRsp = WaitFor(batchReq->Invoke()).ValueOrThrow();
        auto refreshRevision = NHydra::TRevision(batchRsp->GetRevision(0).Underlying() + 1);

        InvalidateCache(queryContext, {{path, refreshRevision}});
    }
}

void TYtDatabaseBase::renameTable(
    DB::ContextPtr context,
    const String& name,
    IDatabase& /*toDatabase*/,
    const String& toName,
    bool exchange,
    bool dictionary)
{
    if (dictionary) {
        THROW_ERROR_EXCEPTION("Renaming dictionaries is not supported");
    }

    auto* queryContext = GetQueryContext(context);
    auto timerGuard = queryContext->CreateStatisticsTimerGuard(
        SlashedStatisticPath(
            Format("/%v_database/rename_table", AsciiStringToLower(getDatabaseName()))).ValueOrThrow());

    auto client = queryContext->Client();
    auto srcRichPath = TRichYPath::Parse(getTableDataPath(name));
    auto dstRichPath = TRichYPath::Parse(getTableDataPath(toName));
    ValidateTablePathForModification(srcRichPath);
    ValidateTablePathForModification(dstRichPath);
    const auto& srcPath = srcRichPath.GetPath();
    const auto& dstPath = dstRichPath.GetPath();

    bool invalidateCache = queryContext->ParentTransactionId == NObjectClient::NullTransactionId;

    const auto& Logger = ClickHouseYtLogger;
    YT_TLOG_DEBUG("Renaming table")
        .With("SrcPath", srcPath)
        .With("DstPath", dstPath)
        .With("Exchange", exchange)
        .With("InvalidateCache", invalidateCache);

    auto srcRefreshRevision = NHydra::NullRevision;
    if (exchange) {
        auto transaction = WaitFor(client->StartTransaction(
            NTransactionClient::ETransactionType::Master,
            {.ParentId = queryContext->ParentTransactionId}))
            .ValueOrThrow();

        auto tmpPath = TYPath(Format("//tmp/tmp_exchange_table_%v", transaction->GetId()));

        try {
            WaitFor(transaction->MoveNode(srcPath, tmpPath))
                .ThrowOnError();
            WaitFor(transaction->MoveNode(dstPath, srcPath))
                .ThrowOnError();
            WaitFor(transaction->MoveNode(tmpPath, dstPath))
                .ThrowOnError();

            WaitFor(transaction->Commit())
                .ThrowOnError();
        } catch (const std::exception&) {
            auto abortError = WaitFor(
                transaction->Abort()
                    .ToImmediatelyCancelable(/*propagateCancelation*/ false));
            if (!abortError.IsOK()) {
                YT_TLOG_WARNING("Failed to abort table exchange transaction")
                    .With("TransactionId", transaction->GetId())
                    .With(abortError);
            }
            throw;
        }

        if (invalidateCache) {
            srcRefreshRevision = GetRefreshRevision(client, srcPath);
        }
    } else {
        TMoveNodeOptions options;
        options.TransactionId = queryContext->ParentTransactionId;
        WaitFor(client->MoveNode(srcPath, dstPath, options))
            .ThrowOnError();
    }
    auto dstRefreshRevision = invalidateCache
        ? GetRefreshRevision(client, dstPath)
        : NHydra::NullRevision;

    if (invalidateCache) {
        InvalidateCache(queryContext, {{srcPath, srcRefreshRevision}, {dstPath, dstRefreshRevision}});
    }
}

DB::ASTPtr TYtDatabaseBase::getCreateTableQueryImpl(const String& name, DB::ContextPtr context, bool throwOnError) const
{
    auto* queryContext = GetQueryContext(context);

    if (Host_->GetConfig()->CypressObjectRepository) {
        auto repository = Host_->GetCypressObjectRepository();
        DB::StorageID storageId(getDatabaseName(), name);
        DB::ASTPtr ast;
        if (auto view = repository->TryGetMaterializedView(storageId)) {
            ast = std::move(view->CreateQuery);
        } else if (auto table = repository->TryGetPersistedTable(storageId)) {
            ast = std::move(table->CreateQuery);
        }
        if (ast) {
            auto selected = DoGetTable(context, name);
            if (selected && (selected->getName() == BrokerTopicEngineName || selected->getName() == "MaterializedView")) {
                auto& create = ast->as<DB::ASTCreateQuery&>();
                create.attach = false;
                create.setDatabase(getDatabaseName());
                create.setTable(name);
                return ast;
            }
        }
    }

    auto path = TRichYPath::Parse(getTableDataPath(name));

    TGetNodeOptions options;
    static_cast<TMasterReadOptions&>(options) = *queryContext->SessionSettings->CypressReadOptions;
    options.Attributes = {
        "compression_codec",
        "erasure_codec",
        "replication_factor",
        "optimize_for",
        "schema",
    };
    auto result = NConcurrency::WaitFor(queryContext->Client()->GetNode(path.GetPath(), options))
        .ValueOrThrow();
    auto attributesYson = ConvertToYsonString(
        ConvertToNode(result)->Attributes().ToMap(),
        EYsonFormat::Text);
    auto query = Format("CREATE TABLE %v.\"%v\"(_ UInt8) ENGINE YtTable('%v')", getDatabaseName(), name, attributesYson);

    DB::ParserCreateQuery parser;
    std::string errorMessage;
    const char* data = query.data();
    auto ast = tryParseQuery(
        parser,
        data,
        data + query.size(),
        errorMessage,
        false /*hilite*/,
        "(n/a)",
        false /*allow_multi_statements*/,
        0 /*max_query_size*/,
        DB::DBMS_DEFAULT_MAX_PARSER_DEPTH,
        DB::DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
        true /*skip_insignificant*/);

    if (!ast && throwOnError) {
        THROW_ERROR_EXCEPTION("Caught following error while parsing table creation query: %v", errorMessage);
    }

    return ast;
}

DB::StoragePtr TYtDatabaseBase::DoGetTable(
    DB::ContextPtr context,
    const String& name) const
{
    DB::StorageID storageId{getDatabaseName(), name};
    // Normally it's called with a query context.
    // In rare cases CH tries to find special tables (e.g. Dictionary)
    // outside of query execution and provides a global context.
    // When called with a global context, we only attempt to retrieve clique objects.
    if (context->isGlobalContext()) {
        return DoGetChytObject(context, /*queryContext*/ nullptr, storageId, /*resolvedObject*/ nullptr);
    }

    auto* queryContext = GetQueryContext(context);
    auto settings = queryContext->GetContextSettings(context);
    auto invoker = Host_->GetClickHouseFetcherInvoker();

    auto tableFuture = BIND(&TYtDatabaseBase::DoGetYTTable, Unretained(this),
        context,
        Unretained(queryContext),
        storageId).AsyncVia(invoker).Run();

    std::optional<TRepositoryObjectDescriptor> resolvedChytObject;
    auto cliqueObject = DoGetChytObject(context, queryContext, storageId, &resolvedChytObject);

    auto table = WaitFor(tableFuture)
        .ValueOrThrow();

    DB::StoragePtr result;
    if (table && cliqueObject) {
        if (settings->StorageConflictResolveMode == EStorageConflictResolveMode::Throw) {
            THROW_ERROR_EXCEPTION(
                "CHYT failed to resolve storage object from name %Qv "
                "because both a YT table and a clique object exist with this name. "
                "Specify setting chyt.storage_conflict_resolve_mode = {clique,yt} to choose which one to use",
                name);
        }
        result = settings->StorageConflictResolveMode == EStorageConflictResolveMode::Clique ? cliqueObject : table;
    } else {
        result = table ? table : cliqueObject;
    }

    if (result && result == cliqueObject) {
        YT_VERIFY(resolvedChytObject);
        queryContext->LastResolvedCliqueObject = std::move(resolvedChytObject);
    }

    return result;
}

DB::StoragePtr TYtDatabaseBase::DoGetYTTable(DB::ContextPtr context, TQueryContext* queryContext, const DB::StorageID& storageId) const
{
    auto timerGuard = queryContext->CreateStatisticsTimerGuard(
        SlashedStatisticPath(
            Format("/%v_database/do_get_yt_table", AsciiStringToLower(storageId.database_name))).ValueOrThrow());

    TRichYPath path;
    try {
        path = TRichYPath::Parse(getTableDataPath(storageId.table_name));
    } catch (const std::exception&) {
        // Invalid path is counted as unresolved table.
        return nullptr;
    }

    try {
        auto tables = FetchTablesSoft(
            queryContext,
            {std::move(path)},
            /*skipUnsuitableNodes*/ false,
            queryContext->SessionSettings->DynamicTable->EnableDynamicStoreRead,
            queryContext->Logger);

        return CreateStorageDistributor(context, std::move(tables), std::move(storageId));
    } catch (const TErrorException& ex) {
        if (ex.Error().FindMatching(NYTree::EErrorCode::ResolveError)) {
            return nullptr;
        }
        throw;
    }
}

DB::StoragePtr TYtDatabaseBase::DoGetChytObject(
    DB::ContextPtr context,
    TQueryContext* queryContext,
    const DB::StorageID& storageId,
    std::optional<TRepositoryObjectDescriptor>* resolvedObject) const
{
    std::optional<TCypressObjectRepository::TMaterializedView> resolvedMaterializedView;
    if (auto storage = DoGetMaterializedView(context, storageId, &resolvedMaterializedView)) {
        YT_VERIFY(resolvedMaterializedView);
        if (resolvedObject) {
            *resolvedObject = TRepositoryObjectDescriptor{
                .StorageId = storageId,
                .Type = ERepositoryObjectType::MaterializedView,
                .Revision = resolvedMaterializedView->Revision,
            };
        }
        return storage;
    }

    if (Host_->GetConfig()->CypressObjectRepository) {
        if (auto table = Host_->GetCypressObjectRepository()->TryGetPersistedTable(storageId)) {
            if (resolvedObject) {
                *resolvedObject = TRepositoryObjectDescriptor{
                    .StorageId = storageId,
                    .Type = ERepositoryObjectType::Table,
                    .Revision = table->Revision,
                };
            }
            return CreateStorageBrokerTable(
                storageId,
                table->CreateQuery->as<DB::ASTCreateQuery&>(),
                table->ObjectId,
                context);
        }
    }

    auto storage = DoGetDictionary(context, queryContext, storageId);
    if (!storage) {
        return nullptr;
    }

    if (resolvedObject) {
        *resolvedObject = TRepositoryObjectDescriptor{.StorageId = storageId, .Type = ERepositoryObjectType::Unknown};

        auto dictionaryRevision = Host_->GetConfig()->CypressObjectRepository
            ? Host_->GetCypressObjectRepository()->TryGetDictionaryRevision(storageId)
            : std::nullopt;
        if (dictionaryRevision) {
            (*resolvedObject)->Type = ERepositoryObjectType::Dictionary;
            (*resolvedObject)->Revision = *dictionaryRevision;
        }
    }

    return storage;
}

DB::StoragePtr TYtDatabaseBase::DoGetDictionary(DB::ContextPtr context, TQueryContext* queryContext, const DB::StorageID& storageId) const {
    auto name = storageId.getInternalDictionaryName();

    auto& loader = context->getExternalDictionariesLoader();
    if (!loader.has(name)) {
        return nullptr;
    }

    auto loadResult = loader.getLoadResult(name);
    if (!loadResult.config) {
        return nullptr;
    }

    auto result = std::make_shared<DB::StorageDictionary>(
        storageId,
        loadResult.name,
        DB::ExternalDictionariesLoader::getDictionaryStructure(*loadResult.config),
        loadResult.config->config->getString("dictionary.comment", ""),
        DB::StorageDictionary::Location::SameDatabaseAndNameAsDictionary,
        context);

    if (queryContext) {
        if (TryGetTableDictionarySourcePath(*loadResult.config->config, loadResult.config->key_in_config)) {
            queryContext->Host->ValidateDictionaryGrants(context->getUserName(), storageId);
        }
    }

    return result;
}

DB::StoragePtr TYtDatabaseBase::DoGetMaterializedView(
    DB::ContextPtr context,
    const DB::StorageID& storageId,
    std::optional<TCypressObjectRepository::TMaterializedView>* resolvedView) const
{
    if (!Host_->GetConfig()->CypressObjectRepository) {
        return nullptr;
    }

    auto materializedView = Host_->GetCypressObjectRepository()->TryGetMaterializedView(storageId);
    if (!materializedView) {
        return nullptr;
    }

    auto storage = CreateStorageYtMaterializedView(
        storageId,
        materializedView->CreateQuery->as<DB::ASTCreateQuery&>(),
        std::move(materializedView->TargetPath),
        context);
    if (resolvedView) {
        *resolvedView = std::move(materializedView);
    }
    return storage;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
