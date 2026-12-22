#include "cypress_object_repository.h"

#include "config.h"
#include "host.h"
#include "materialized_view_coordinator.h"
#include "query_context.h"
#include "storage_yt_materialized_view.h"

#include <yt/yt/client/api/cypress_client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <library/cpp/yt/misc/cast.h>

#include <library/cpp/yt/string/enum.h>

#include <Databases/DatabasesCommon.h>

#include <Interpreters/ExternalDictionariesLoader.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserCreateQuery.h>

#include <DBPoco/Util/LayeredConfiguration.h>
#include <DBPoco/Util/XMLConfiguration.h>

#include <util/generic/hash.h>

namespace NYT::NClickHouseServer {

using namespace NApi;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NObjectClient;
using namespace NTransactionClient;
using namespace NYTree;
using namespace NYPath;
using namespace NYson;

constinit const auto Logger = ClickHouseYtLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

struct TPersistedMaterializedViewConfiguration
    : public TYsonStruct
{
    std::string CreateStatement;
    EMaterializedViewSourceType SourceType;
    TYPath SourcePath;
    TYPath TargetPath;
    std::string Creator;
    TObjectId SourceObjectId;
    bool TargetDynamic;

    std::string BrokerSourceIdentity;
    std::optional<std::string> BrokerTopicId;

    REGISTER_YSON_STRUCT(TPersistedMaterializedViewConfiguration);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("create_statement", &TThis::CreateStatement);
        registrar.Parameter("source_type", &TThis::SourceType);
        registrar.Parameter("source_path", &TThis::SourcePath);
        registrar.Parameter("target_path", &TThis::TargetPath);
        registrar.Parameter("creator", &TThis::Creator);
        registrar.Parameter("source_object_id", &TThis::SourceObjectId);
        registrar.Parameter("target_dynamic", &TThis::TargetDynamic)
            .Default(false)
            .DontSerializeDefault();
        registrar.Parameter("broker_source_identity", &TThis::BrokerSourceIdentity)
            .Default()
            .DontSerializeDefault();
        registrar.Parameter("broker_topic_id", &TThis::BrokerTopicId)
            .Default()
            .DontSerializeDefault();
    }
};

DEFINE_REFCOUNTED_TYPE(TPersistedMaterializedViewConfiguration)
using TPersistedMaterializedViewConfigurationPtr = TIntrusivePtr<TPersistedMaterializedViewConfiguration>;

std::optional<ERepositoryObjectType> TryParseRepositoryObjectType(const TYsonString& serializedType)
{
    if (!serializedType) {
        // COMPAT(buyval01): Documents without the type attribute are dictionaries.
        return ERepositoryObjectType::Dictionary;
    }

    auto node = ConvertToNode(serializedType);
    switch (node->GetType()) {
        case ENodeType::String:
            return TryParseEnum<ERepositoryObjectType>(node->AsString()->GetValue());
        case ENodeType::Int64:
            return TryCheckedEnumCast<ERepositoryObjectType>(node->AsInt64()->GetValue());
        default:
            return std::nullopt;
    }
}

DB::ASTPtr ParseCreateStatement(const std::string& statement)
{
    DB::ParserCreateQuery parser;
    std::string errorMessage;
    const char* data = statement.data();
    auto ast = tryParseQuery(
        parser,
        data,
        data + statement.size(),
        errorMessage,
        /*hilite*/ false,
        "(n/a)",
        /*allow_multi_statements*/ false,
        /*max_query_size*/ 0,
        DB::DBMS_DEFAULT_MAX_PARSER_DEPTH,
        DB::DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
        /*skip_insignificant*/ true);

    if (!ast) {
        THROW_ERROR_EXCEPTION("Error while parsing clique object statement: %Qv", errorMessage);
    }

    return ast;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TExternalLoaderFromCypressObjectRepository
    : public DB::IExternalLoaderConfigRepository
{
public:
    explicit TExternalLoaderFromCypressObjectRepository(TCypressObjectRepositoryPtr repository)
        : Handler_(std::move(repository))
    { }

    std::string getName() const override
    {
        return TCypressObjectRepository::CypressConfigRepositoryName;
    }

    std::set<std::string> getAllLoadablesDefinitionNames() override
    {
        return Handler_->GetAllDictionaryNames();
    }

    bool exists(const std::string& dictionaryName) override
    {
        return Handler_->DictionaryExists(dictionaryName);
    }

    std::optional<DBPoco::Timestamp> getUpdateTime(const std::string& dictionaryName) override
    {
        return Handler_->GetDictionaryUpdateTime(dictionaryName);
    }

    DB::LoadablesConfigurationPtr load(const std::string& dictionaryName) override
    {
        return Handler_->LoadDictionary(dictionaryName);
    }

private:
    const TCypressObjectRepositoryPtr Handler_;
};

////////////////////////////////////////////////////////////////////////////////

struct TCypressObjectRepository::TObjectSnapshot
{
    struct TEntry
    {
        ERepositoryObjectType Type;
        std::string Value;
        TObjectId ObjectId;
        DBPoco::Timestamp UpdateTime;
        NHydra::TRevision Revision;
        DB::ASTPtr TableCreateQuery;
    };

    THashMap<std::string, TEntry> Entries;
    std::set<std::string> DictionaryNames;

    static TCypressObjectRepository::TMaterializedView BuildMaterializedView(
        const std::string& objectName,
        const TEntry& entry)
    {
        auto config = ConvertTo<TPersistedMaterializedViewConfigurationPtr>(TYsonString(entry.Value));

        return {
            .CreateQuery = ParseCreateStatement(config->CreateStatement),
            .SourceType = config->SourceType,
            .SourcePath = config->SourcePath,
            .TargetPath = config->TargetPath,
            .Creator = config->Creator,
            .ObjectName = objectName,
            .ObjectId = entry.ObjectId,
            .SourceObjectId = config->SourceObjectId,
            .Revision = entry.Revision,
            .TargetDynamic = config->TargetDynamic,
            .BrokerSourceIdentity = config->BrokerSourceIdentity,
            .BrokerTopicId = config->BrokerTopicId,
        };
    }

    static TPersistedTable BuildPersistedTable(const TEntry& entry)
    {
        return {
            .CreateQuery = entry.TableCreateQuery ? entry.TableCreateQuery->clone() : ParseCreateStatement(entry.Value),
            .ObjectId = entry.ObjectId,
            .Revision = entry.Revision,
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

TCypressObjectRepository::TCypressObjectRepository(
    NNative::IClientPtr client,
    TCypressObjectRepositoryConfigPtr config,
    IInvokerPtr invoker)
    : Client_(std::move(client))
    , RootPath_(config->RootPath)
    , SnapshotExecutor_(New<TPeriodicExecutor>(
        std::move(invoker),
        BIND(&TCypressObjectRepository::RefreshSnapshot, MakeWeak(this)),
        config->UpdatePeriod))
{ }

void TCypressObjectRepository::Start()
{
    SnapshotExecutor_->Start();
}

TCypressObjectRepository::TObjectSnapshotPtr TCypressObjectRepository::GetSnapshot()
{
    auto guard = ReaderGuard(SnapshotLock_);
    return Snapshot_;
}

TCypressObjectRepository::TObjectSnapshotPtr TCypressObjectRepository::BuildSnapshot()
{
    TListNodeOptions options;
    options.Attributes = {
        "id",
        "key",
        "value",
        "modification_time",
        "revision",
        "chyt_object_type",
    };

    auto listYson = WaitFor(Client_->ListNode(RootPath_, options))
        .ValueOrThrow();
    auto listNode = ConvertTo<IListNodePtr>(listYson);

    auto previousSnapshot = GetSnapshot();
    auto snapshot = std::make_shared<TObjectSnapshot>();
    for (const auto& child : listNode->GetChildren()) {
        const auto& attributes = child->Attributes();
        auto name = attributes.Get<std::string>("key");

        auto serializedType = attributes.FindYson("chyt_object_type");
        auto type = TryParseRepositoryObjectType(serializedType);
        if (!type) {
            YT_TLOG_WARNING("Skipping clique object with unsupported type")
                .With("Name", name)
                .With("Type", ConvertToYsonString(serializedType, EYsonFormat::Text));
            continue;
        }

        auto value = attributes.Find<std::string>("value");
        if (!value) {
            YT_TLOG_WARNING("Clique object node is missing \"value\" attribute, skipping")
                .With("Name", name);
            continue;
        }

        TObjectSnapshot::TEntry entry;
        entry.Type = *type;
        entry.Value = std::move(*value);
        entry.ObjectId = attributes.Get<TObjectId>("id");
        entry.Revision = attributes.Get<NHydra::TRevision>("revision");
        if (auto modificationTime = attributes.Find<TInstant>("modification_time")) {
            entry.UpdateTime = DBPoco::Timestamp::fromEpochTime(modificationTime->TimeT());
        }

        if (entry.Type == ERepositoryObjectType::Dictionary) {
            snapshot->DictionaryNames.insert(name);
        } else if (entry.Type == ERepositoryObjectType::Table) {
            if (previousSnapshot) {
                auto it = previousSnapshot->Entries.find(name);
                if (it != previousSnapshot->Entries.end() &&
                    it->second.ObjectId == entry.ObjectId &&
                    it->second.Revision == entry.Revision)
                {
                    entry.TableCreateQuery = it->second.TableCreateQuery;
                }
            }

            if (!entry.TableCreateQuery) {
                try {
                    entry.TableCreateQuery = ParseCreateStatement(entry.Value);
                } catch (const std::exception& ex) {
                    YT_TLOG_WARNING("Failed to parse persisted table definition")
                        .With("Table", name)
                        .With(ex);
                }
            }
        }
        snapshot->Entries.emplace(std::move(name), std::move(entry));
    }

    YT_TLOG_DEBUG("Cypress object snapshot built")
        .With("RootPath", RootPath_)
        .With("ObjectCount", snapshot->Entries.size());

    return snapshot;
}

void TCypressObjectRepository::RefreshSnapshot()
{
    try {
        auto snapshot = BuildSnapshot();
        auto guard = WriterGuard(SnapshotLock_);
        Snapshot_ = std::move(snapshot);
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to refresh Cypress object snapshot")
            .With("RootPath", RootPath_)
            .With(ex);
    }
}

std::set<std::string> TCypressObjectRepository::GetAllDictionaryNames()
{
    if (auto snapshot = GetSnapshot()) {
        return snapshot->DictionaryNames;
    }
    return {};
}

bool TCypressObjectRepository::DictionaryExists(const std::string& dictionaryName)
{
    auto snapshot = GetSnapshot();
    return snapshot && snapshot->DictionaryNames.contains(dictionaryName);
}

std::optional<DBPoco::Timestamp> TCypressObjectRepository::GetDictionaryUpdateTime(const std::string& dictionaryName)
{
    if (auto snapshot = GetSnapshot()) {
        auto it = snapshot->Entries.find(dictionaryName);
        if (it != snapshot->Entries.end() && it->second.Type == ERepositoryObjectType::Dictionary) {
            return it->second.UpdateTime;
        }
    }
    return std::nullopt;
}

DB::LoadablesConfigurationPtr TCypressObjectRepository::LoadDictionary(const std::string& dictionaryName)
{
    auto snapshot = GetSnapshot();
    if (!snapshot) {
        THROW_ERROR_EXCEPTION("Cypress object snapshot is not ready yet");
    }
    auto it = snapshot->Entries.find(dictionaryName);
    if (it == snapshot->Entries.end() || it->second.Type != ERepositoryObjectType::Dictionary) {
        THROW_ERROR_EXCEPTION("Dictionary %Qv is not found in Cypress object repository", dictionaryName);
    }

    std::stringstream configStream(it->second.Value);

    DBPoco::AutoPtr<DBPoco::Util::XMLConfiguration> config(new DBPoco::Util::XMLConfiguration);
    config->load(configStream);
    return config;
}

std::optional<NHydra::TRevision> TCypressObjectRepository::TryGetDictionaryRevision(const DB::StorageID& storageId)
{
    auto objectName = GetObjectName(storageId);
    if (auto snapshot = GetSnapshot()) {
        auto it = snapshot->Entries.find(objectName);
        if (it != snapshot->Entries.end() && it->second.Type == ERepositoryObjectType::Dictionary) {
            return it->second.Revision;
        }
    }
    return std::nullopt;
}

std::optional<TCypressObjectRepository::TMaterializedView> TCypressObjectRepository::TryGetMaterializedView(const DB::StorageID& storageId)
{
    auto objectName = GetObjectName(storageId);
    if (auto snapshot = GetSnapshot()) {
        auto it = snapshot->Entries.find(objectName);
        if (it != snapshot->Entries.end() && it->second.Type == ERepositoryObjectType::MaterializedView) {
            return TObjectSnapshot::BuildMaterializedView(objectName, it->second);
        }
    }
    return std::nullopt;
}

std::optional<TCypressObjectRepository::TPersistedTable> TCypressObjectRepository::TryGetPersistedTable(
    const DB::StorageID& storageId)
{
    if (auto snapshot = GetSnapshot()) {
        auto it = snapshot->Entries.find(GetObjectName(storageId));
        if (it != snapshot->Entries.end() && it->second.Type == ERepositoryObjectType::Table) {
            return TObjectSnapshot::BuildPersistedTable(it->second);
        }
    }

    return std::nullopt;
}

std::vector<TCypressObjectRepository::TPersistedTable> TCypressObjectRepository::GetPersistedTables(
    const std::string& databaseName,
    const std::function<bool(const std::string&)>& filter)
{
    std::vector<TPersistedTable> tables;
    if (auto snapshot = GetSnapshot()) {
        for (const auto& [_, entry] : snapshot->Entries) {
            if (!entry.TableCreateQuery) {
                continue;
            }
            const auto& create = entry.TableCreateQuery->as<DB::ASTCreateQuery&>();
            if (create.getDatabase() == databaseName && (!filter || filter(create.getTable()))) {
                tables.push_back(TObjectSnapshot::BuildPersistedTable(entry));
            }
        }
    }

    return tables;
}

void TCypressObjectRepository::WriteDictionary(
    const DB::ContextPtr& context,
    const DB::StorageID& storageId,
    const DB::LoadablesConfigurationPtr& config)
{
    const auto* queryContext = GetQueryContext(context);
    const auto* host = queryContext->Host;
    host->ValidateCliquePermission(context->getClientInfo().initial_user, EPermission::Manage);
    const auto client = host->GetSqlObjectsClient();

    auto configName = GetObjectName(storageId);

    std::stringstream parsedConfigStream;
    config.cast<DBPoco::Util::XMLConfiguration>()->save(parsedConfigStream);
    auto path = GetObjectPath(configName);
    NApi::TCreateNodeOptions options;
    options.Attributes = CreateEphemeralAttributes();
    options.Attributes->Set("value", parsedConfigStream.str());
    options.Attributes->Set("chyt_object_type", ERepositoryObjectType::Dictionary);

    auto resultOrError = WaitFor(client->CreateNode(path, NCypressClient::EObjectType::Document, options));
    if (!resultOrError.IsOK()) {
        THROW_ERROR_EXCEPTION("Error while writing dictionary %Qv", configName).With(resultOrError);
    }

    RefreshSnapshot();

    host->ReloadDictionaryGlobally(configName);
}

void TCypressObjectRepository::WriteMaterializedView(
    const DB::ContextPtr& context,
    const DB::StoragePtr& table,
    const DB::ASTPtr& query)
{
    const auto* queryContext = GetQueryContext(context);
    const auto* host = queryContext->Host;
    host->ValidateCliquePermission(context->getClientInfo().initial_user, EPermission::Manage);
    const auto client = host->GetSqlObjectsClient();

    auto storageId = table->getStorageID();
    auto objectName = GetObjectName(storageId);
    auto coordinator = host->GetMaterializedViewCoordinator();
    auto config = BuildMaterializedViewConfiguration(context, table, query);

    auto persistedConfig = New<TPersistedMaterializedViewConfiguration>();
    persistedConfig->CreateStatement = config.CreateStatement;
    persistedConfig->SourceType = config.SourceType;
    persistedConfig->SourcePath = config.SourcePath;
    persistedConfig->TargetPath = config.TargetPath;
    persistedConfig->Creator = config.Creator;
    persistedConfig->SourceObjectId = config.SourceObjectId;
    persistedConfig->TargetDynamic = config.TargetDynamic;
    persistedConfig->BrokerSourceIdentity = config.BrokerSourceIdentity;
    persistedConfig->BrokerTopicId = config.BrokerSnapshot.TopicId;

    TCreateNodeOptions options;
    options.Attributes = CreateEphemeralAttributes();
    options.Attributes->Set("value", ConvertToYsonString(persistedConfig, EYsonFormat::Text).ToString());
    options.Attributes->Set("chyt_object_type", ERepositoryObjectType::MaterializedView);

    auto transaction = WaitFor(client->StartTransaction(ETransactionType::Master))
        .ValueOrThrow();
    try {
        auto resultOrError = WaitFor(transaction->CreateNode(
            GetObjectPath(objectName),
            EObjectType::Document,
            options));
        if (!resultOrError.IsOK()) {
            THROW_ERROR_EXCEPTION("Error while writing materialized view %Qv", storageId.getFullTableName())
                .With(resultOrError);
        }

        coordinator->InitializeView(
            queryContext->Client(),
            transaction,
            resultOrError.Value(),
            config);
        WaitFor(transaction->Commit()).ThrowOnError();
    } catch (const std::exception&) {
        auto abortError = WaitFor(transaction->Abort());
        if (!abortError.IsOK()) {
            YT_TLOG_WARNING("Failed to abort materialized view creation transaction")
                .With("View", storageId.getFullTableName())
                .With(abortError);
        }
        throw;
    }

    RefreshSnapshot();

    host->RefreshCypressObjectRepositoryGlobally();
}

void TCypressObjectRepository::WritePersistedTable(
    const DB::ContextPtr& context,
    const DB::StorageID& storageId,
    const DB::ASTPtr& query)
{
    auto* queryContext = GetQueryContext(context);
    auto* host = queryContext->Host;
    host->ValidateCliquePermission(queryContext->User, EPermission::Manage);

    auto definition = query->clone();
    auto& create = definition->as<DB::ASTCreateQuery&>();
    create.setDatabase(storageId.database_name);
    create.setTable(storageId.table_name);
    TCreateNodeOptions options;
    options.IgnoreExisting = create.if_not_exists;
    DB::cleanupObjectDefinitionFromTemporaryFlags(create);

    options.Attributes = CreateEphemeralAttributes();
    options.Attributes->Set("value", definition->formatWithSecretsOneLine());
    options.Attributes->Set("chyt_object_type", ERepositoryObjectType::Table);
    auto resultOrError = WaitFor(host->GetSqlObjectsClient()->CreateNode(
        GetObjectPath(GetObjectName(storageId)),
        EObjectType::Document,
        options));
    if (!resultOrError.IsOK()) {
        THROW_ERROR_EXCEPTION(
            "Error while writing table %Qv",
            storageId.getFullTableName())
            .With(resultOrError);
    }

    RefreshSnapshot();
    host->RefreshCypressObjectRepositoryGlobally();
}

void TCypressObjectRepository::DeleteObject(
    const DB::ContextPtr& context,
    const TRepositoryObjectDescriptor& objectDescriptor)
{
    auto objectName = GetObjectName(objectDescriptor.StorageId);
    if (objectDescriptor.Type == ERepositoryObjectType::Dictionary) {
        DeleteDictionary(context, objectName, objectDescriptor.Revision);
    } else if (
        objectDescriptor.Type == ERepositoryObjectType::MaterializedView ||
        objectDescriptor.Type == ERepositoryObjectType::Table)
    {
        DeletePersistedObject(context, objectName, objectDescriptor.Revision);
    }
}

void TCypressObjectRepository::DeleteDictionary(
    const DB::ContextPtr& context,
    const std::string& objectName,
    NHydra::TRevision revision)
{
    const auto* queryContext = GetQueryContext(context);
    const auto* host = queryContext->Host;
    host->ValidateCliquePermission(context->getClientInfo().initial_user, EPermission::Manage);
    const auto client = host->GetSqlObjectsClient();

    RemoveObject(client, objectName, revision);

    RefreshSnapshot();

    // Global reload may fail, but eventually all instances will notice that the dictionary has been deleted
    // due to periodic updates to ExternalLoader.
    host->ReloadDictionaryGlobally(objectName);
}

std::vector<TCypressObjectRepository::TMaterializedView> TCypressObjectRepository::GetAllMaterializedViews()
{
    std::vector<TMaterializedView> result;
    if (auto snapshot = GetSnapshot()) {
        for (const auto& [objectName, entry] : snapshot->Entries) {
            if (entry.Type != ERepositoryObjectType::MaterializedView) {
                continue;
            }
            try {
                auto view = TObjectSnapshot::BuildMaterializedView(objectName, entry);
                result.push_back(std::move(view));
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Failed to load materialized view, skipping")
                    .With("View", objectName)
                    .With(ex);
            }
        }
    }
    return result;
}

void TCypressObjectRepository::DeletePersistedObject(
    const DB::ContextPtr& context,
    const std::string& objectName,
    NHydra::TRevision revision)
{
    const auto* queryContext = GetQueryContext(context);
    const auto* host = queryContext->Host;
    host->ValidateCliquePermission(context->getClientInfo().initial_user, EPermission::Manage);
    const auto client = host->GetSqlObjectsClient();

    RemoveObject(client, objectName, revision);

    RefreshSnapshot();

    host->RefreshCypressObjectRepositoryGlobally();
}

void TCypressObjectRepository::RemoveObject(
    const IClientPtr& client,
    const std::string& objectName,
    NHydra::TRevision revision)
{
    auto path = GetObjectPath(objectName);
    TRemoveNodeOptions options;
    auto prerequisite = New<TPrerequisiteRevisionConfig>();
    prerequisite->Path = path;
    prerequisite->Revision = revision;
    options.PrerequisiteRevisions.push_back(std::move(prerequisite));

    auto resultOrError = WaitFor(client->RemoveNode(path, options));
    if (!resultOrError.IsOK()) {
        THROW_ERROR_EXCEPTION("Failed to remove clique object %Qv due to concurrent object overwrite", objectName)
            .With(resultOrError);
    }
}

TYPath TCypressObjectRepository::GetObjectPath(const std::string& objectName) const
{
    return TYPath(Format("%v/%v", RootPath_, ToYPathLiteral(objectName)));
}

std::string TCypressObjectRepository::GetObjectName(const DB::StorageID& storageId)
{
    return storageId.getFullTableName();
}

const std::string TCypressObjectRepository::CypressConfigRepositoryName = "YT_Cypress";

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<DB::IExternalLoaderConfigRepository>
CreateExternalLoaderFromCypressObjectRepository(TCypressObjectRepositoryPtr repository)
{
    return std::make_unique<TExternalLoaderFromCypressObjectRepository>(std::move(repository));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
