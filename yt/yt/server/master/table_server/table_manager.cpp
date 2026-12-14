#include "table_manager.h"

#include "config.h"
#include "helpers.h"
#include "private.h"
#include "master_table_schema_proxy.h"
#include "schemaful_node.h"
#include "secondary_index.h"
#include "secondary_index_type_handler.h"
#include "table_collocation.h"
#include "table_collocation_type_handler.h"
#include "table_node.h"
#include "table_schema_cache.h"

#include <yt/yt/server/master/cell_master/automaton.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>

#include <yt/yt/server/master/chaos_server/chaos_manager.h>
#include <yt/yt/server/master/chaos_server/chaos_replicated_table_node.h>

#include <yt/yt/server/master/chunk_server/chunk_manager.h>
#include <yt/yt/server/master/chunk_server/chunk_owner_base.h>
#include <yt/yt/server/master/chunk_server/config.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>

#include <yt/yt/server/master/object_server/object_manager.h>
#include <yt/yt/server/master/object_server/type_handler_detail.h>

#include <yt/yt/server/master/security_server/security_manager.h>

#include <yt/yt/server/master/tablet_server/config.h>

#include <yt/yt/server/master/transaction_server/transaction.h>
#include <yt/yt/server/master/transaction_server/transaction_manager.h>

#include <yt/yt/server/lib/hive/hive_manager.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/server/lib/table_server/proto/table_manager.pb.h>

#include <yt/yt/server/lib/tablet_server/replicated_table_tracker.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/library/heavy_schema_validation/schema_validation.h>

#include <yt/yt/library/query/secondary_index/schema.h>

#include <yt/yt/library/query/base/query_preparer.h>
#include <yt/yt/library/query/base/query_visitors.h>

#include <yt/yt/client/chunk_client/data_statistics.h>

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/random_access_queue.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NTableServer {

using namespace NCellMaster;
using namespace NChunkClient::NProto;
using namespace NChunkServer;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NCypressServer;
using namespace NHiveServer;
using namespace NHydra;
using namespace NLogging;
using namespace NObjectClient;
using namespace NObjectServer;
using namespace NProto;
using namespace NSecurityServer;
using namespace NServer;
using namespace NQueryClient;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTabletServer;
using namespace NTransactionServer;
using namespace NYson;
using namespace NYTree;

using NCypressServer::TNodeId;
using NYT::ToProto;
using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = TableServerLogger;

////////////////////////////////////////////////////////////////////////////////

class TTableManager;

////////////////////////////////////////////////////////////////////////////////

void TStatisticsUpdateRequest::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, UpdateDataStatistics);
    PHOENIX_REGISTER_FIELD(2, UpdateTabletResourceUsage);
    PHOENIX_REGISTER_FIELD(3, UpdateModificationTime);
    PHOENIX_REGISTER_FIELD(4, UpdateAccessTime);
    PHOENIX_REGISTER_FIELD(5, UseNativeContentRevisionCas);
}

TStatisticsUpdateRequest& TStatisticsUpdateRequest::operator|=(const TStatisticsUpdateRequest& rhs)
{
    UpdateDataStatistics |= rhs.UpdateDataStatistics;
    UpdateTabletResourceUsage |= rhs.UpdateTabletResourceUsage;
    UpdateModificationTime |= rhs.UpdateModificationTime;
    UpdateAccessTime |= rhs.UpdateAccessTime;
    UseNativeContentRevisionCas |= rhs.UseNativeContentRevisionCas;
    return *this;
}

PHOENIX_DEFINE_TYPE(TStatisticsUpdateRequest);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TStatisticsUpdateRequest);

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, const TStatisticsUpdateRequest& req, TStringBuf /*spec*/)
{
    builder->AppendFormat(
        "{UpdateDataStatistics: %v, UpdateTabletResourceUsage: %v, UpdateModificationTime: %v, "
        "UpdateAccessTime: %v, UseNativeContentRevisionCas: %v}",
        req.UpdateDataStatistics,
        req.UpdateTabletResourceUsage,
        req.UpdateModificationTime,
        req.UpdateAccessTime,
        req.UseNativeContentRevisionCas);
}

////////////////////////////////////////////////////////////////////////////////

class TMasterTableSchemaTypeHandler
    : public TObjectTypeHandlerWithMapBase<TMasterTableSchema>
{
public:
    explicit TMasterTableSchemaTypeHandler(TTableManager* owner);

    ETypeFlags GetFlags() const override
    {
        // NB: Schema objects are cell-local. Different cells have differing schema sets.
        return ETypeFlags::None;
    }

    EObjectType GetType() const override
    {
        return EObjectType::MasterTableSchema;
    }

    TObject* CreateObject(
        TObjectId hintId,
        IAttributeDictionary* attributes) override;

private:
    TTableManager* const Owner_;

    IObjectProxyPtr DoGetProxy(TMasterTableSchema* user, TTransaction* transaction) override;

    void DoZombifyObject(TMasterTableSchema* user) override;
};

////////////////////////////////////////////////////////////////////////////////

class TTableManager
    : public ITableManager
    , public TMasterAutomatonPart
{
public:
    explicit TTableManager(TBootstrap* bootstrap)
        : TMasterAutomatonPart(bootstrap, EAutomatonThreadQueue::TableManager)
        , StatisticsGossipThrottler_(CreateReconfigurableThroughputThrottler(
            New<TThroughputThrottlerConfig>(),
            TableServerLogger(),
            TableServerProfiler().WithPrefix("/table_statistics_gossip_throttler")))
    {
        RegisterLoader(
            "TableManager.Keys",
            BIND_NO_PROPAGATE(&TTableManager::LoadKeys, Unretained(this)));
        RegisterLoader(
            "TableManager.Values",
            BIND_NO_PROPAGATE(&TTableManager::LoadValues, Unretained(this)));

        RegisterSaver(
            ESyncSerializationPriority::Keys,
            "TableManager.Keys",
            BIND_NO_PROPAGATE(&TTableManager::SaveKeys, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "TableManager.Values",
            BIND_NO_PROPAGATE(&TTableManager::SaveValues, Unretained(this)));

        // COMPAT(shakurov, gritukan)
        RegisterMethod(BIND_NO_PROPAGATE(&TTableManager::HydraSendTableStatisticsUpdates, Unretained(this)), /*aliases*/ {"NYT.NTabletServer.NProto.TReqSendTableStatisticsUpdates"});
        RegisterMethod(BIND_NO_PROPAGATE(&TTableManager::HydraUpdateTableStatistics, Unretained(this)), /*aliases*/ {"NYT.NTabletServer.NProto.TReqUpdateTableStatistics"});
        RegisterMethod(BIND_NO_PROPAGATE(&TTableManager::HydraConfirmTableStatisticsUpdate, Unretained(this)), /*aliases*/ {"NYT.NTabletServer.NProto.TReqNotifyContentRevisionCasFailed"});

        RegisterMethod(BIND_NO_PROPAGATE(&TTableManager::HydraImportMasterTableSchema, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTableManager::HydraUnimportMasterTableSchema, Unretained(this)));

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RegisterHandler(New<TMasterTableSchemaTypeHandler>(this));
        objectManager->RegisterHandler(CreateTableCollocationTypeHandler(Bootstrap_, &TableCollocationMap_));
        objectManager->RegisterHandler(CreateSecondaryIndexTypeHandler(Bootstrap_, &SecondaryIndexMap_));

        auto cellTag = Bootstrap_->GetMulticellManager()->GetCellTag();
        EmptyMasterTableSchemaId_ = MakeWellKnownId(EObjectType::MasterTableSchema, cellTag, 0xffffffffffffffff);
    }

    void Initialize() override
    {
        // Dynamic config is not loaded yet, initialize caches with default config and they will be reconfigured in OnDynamicConfigChanged.
        auto tableSchemaCacheConfig = New<TAsyncExpiringCacheConfig>();
        tableSchemaCacheConfig->ShardCount = 256;
        TableSchemaCache_ = New<TTableSchemaCache>(std::move(tableSchemaCacheConfig));
        auto ysonTableSchemaCacheConfig = New<TAsyncExpiringCacheConfig>();
        ysonTableSchemaCacheConfig->ShardCount = 256;
        YsonTableSchemaCache_ = New<TYsonTableSchemaCache>(MakeWeak(this), std::move(ysonTableSchemaCacheConfig));

        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TTableManager::OnDynamicConfigChanged, MakeWeak(this)));
    }

    void ScheduleStatisticsUpdate(
        TChunkOwnerBase* chunkOwner,
        TStatisticsUpdateRequest request) override
    {
        YT_ASSERT(!request.UpdateTabletResourceUsage || IsTabletOwnerType(chunkOwner->GetType()));

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsSecondaryMaster()) {
            YT_TLOG_DEBUG("Schedule node statistics update")
                .With("NodeId", chunkOwner->GetId())
                .With("StatisticsUpdateRequest", request);

            // NB: Mixing statistics update requests with and without CAS might
            // lead to some unexpected results, because the resulting request
            // will use CAS.
            auto& statistics = StatisticsUpdateRequests_[chunkOwner->GetId()];
            statistics |= request;
        }
    }

    void SendStatisticsUpdate(
        TChunkOwnerBase* chunkOwner,
        bool useNativeContentRevisionCas) override
    {
        if (chunkOwner->IsNative()) {
            return;
        }

        YT_VERIFY(IsSupportedNodeType(chunkOwner->GetType()));

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsSecondaryMaster());

        YT_TLOG_DEBUG("Sending node statistics update")
            .With("NodeId", chunkOwner->GetId());

        TStatisticsUpdateRequest statistics{
            .UpdateDataStatistics = true,
            .UpdateTabletResourceUsage = IsTableType(chunkOwner->GetType()),
            .UpdateModificationTime = true,
            .UpdateAccessTime = true,
            .UseNativeContentRevisionCas = useNativeContentRevisionCas,
        };
        NTableServer::NProto::TReqUpdateTableStatistics req;
        auto* entry = req.add_entries();
        ToProto(entry->mutable_node_id(), chunkOwner->GetId());
        ToProto(entry->mutable_data_statistics(), chunkOwner->SnapshotStatistics());
        if (statistics.UpdateTabletResourceUsage) {
            auto* table = chunkOwner->As<TTableNode>();
            ToProto(entry->mutable_tablet_resource_usage(), table->GetTabletResourceUsage());
        }
        entry->set_modification_time(ToProto(chunkOwner->GetModificationTime()));
        entry->set_access_time(ToProto(chunkOwner->GetAccessTime()));
        if (statistics.UseNativeContentRevisionCas) {
            entry->set_expected_content_revision(ToProto(chunkOwner->GetNativeContentRevision()));
        }
        multicellManager->PostToMaster(req, chunkOwner->GetNativeCellTag());

        StatisticsUpdateRequests_.Pop(chunkOwner->GetId());
    }

    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(MasterTableSchema, TMasterTableSchema);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(TableCollocation, TTableCollocation);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(SecondaryIndex, TSecondaryIndex);

    TTableNode* GetTableNodeOrThrow(TTableId id) override
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto* object = objectManager->GetObjectOrThrow(id);
        if (!IsObjectAlive(object)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No such table %v",
                id);
        }
        if (!IsTableType(object->GetType())) {
            THROW_ERROR_EXCEPTION("Object %v is expected to be a table, actual type is %Qlv",
                id,
                object->GetType());
        }

        return object->As<TTableNode>();
    }

    TTableNode* FindTableNode(TTableId id) override
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto* object = objectManager->FindObject(id);
        if (object && IsObjectAlive(object) && IsTableType(object->GetType())) {
            return object->As<TTableNode>();
        }
        return nullptr;
    }

    TMasterTableSchema* GetEmptyMasterTableSchema() const override
    {
        YT_VERIFY(EmptyMasterTableSchema_);
        return EmptyMasterTableSchema_;
    }

    void SetTableSchema(TSchemafulNode* table, TMasterTableSchema* schema) override
    {
        if (!schema) {
            // During cross-shard copying of an opaque table, it is materialized
            // by MaterializeNode (non-inplace) without any schema.
            return;
        }

        // NB: A newly created schema object has zero reference count.
        // Thus the new schema may technically be not alive here.
        YT_VERIFY(!schema->IsGhost());

        if (schema == table->GetSchema()) {
            // Typical when branched nodes are being merged back in.
            return;
        }

        ResetTableSchema(table);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        table->SetSchema(schema);
        objectManager->RefObject(schema);

        if (table->IsExternal()) {
            ExportMasterTableSchema(schema, table->GetExternalCellTag());
        }

        auto* tableAccount = table->GetAccount();
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->UpdateMasterMemoryUsage(schema, tableAccount, 1);
    }

    void SetTableSchemaOrCrash(TSchemafulNode* table, TMasterTableSchemaId schemaId) override
    {
        auto* existingSchema = GetMasterTableSchema(schemaId);
        SetTableSchema(table, existingSchema);
    }

    void ResetTableSchema(TSchemafulNode* table) override
    {
        auto oldSchema = table->GetSchema();
        if (!oldSchema) {
            return;
        }
        YT_VERIFY(IsObjectAlive(oldSchema));

        if (table->IsExternal()) {
            UnexportMasterTableSchema(oldSchema, table->GetExternalCellTag());
        }

        table->SetSchema(nullptr);

        if (auto* account = table->GetAccount()) {
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            securityManager->UpdateMasterMemoryUsage(oldSchema, account, -1);
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->UnrefObject(oldSchema);
    }

    void SetChunkSchema(TChunk* chunk, TMasterTableSchema* schema) override
    {
        YT_VERIFY(schema);

        // Since chunk is immutable, schema should never change.
        auto& chunkSchema =  chunk->Schema();
        YT_VERIFY(!chunkSchema);

        // NB: A newly created schema object has zero reference count.
        // Thus the new schema may technically be not alive here.
        YT_VERIFY(!schema->IsGhost());

        chunkSchema = TMasterTableSchemaPtr(schema);
    }

    TMasterTableSchema* GetMasterTableSchemaOrThrow(TMasterTableSchemaId id) override
    {
        auto* schema = FindMasterTableSchema(id);
        if (!IsObjectAlive(schema)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No such schema %v",
                id);
        }

        return schema;
    }

    TMasterTableSchema* FindNativeMasterTableSchema(const TCompactTableSchemaPtr& tableSchema) const override
    {
        auto it = NativeTableSchemaToObjectMap_.find(tableSchema);
        return it != NativeTableSchemaToObjectMap_.end()
            ? it->second
            : nullptr;
    }

    // COMPAT(h0pless): AddChunkSchemas
    TMasterTableSchema* CreateImportedMasterTableSchema(
        TCompactTableSchemaPtr tableSchema,
        TMasterTableSchemaId hintId)
    {
        // NB: An existing schema can be recreated without resurrection.
        auto* masterTableSchema = CreateMasterTableSchema(std::move(tableSchema), /*isNative*/ false, hintId);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        // All imported schemas should have an artificial ref.
        // This is done to make sure that native cell manages schema lifetime.
        objectManager->RefObject(masterTableSchema);

        return masterTableSchema;
    }

    TMasterTableSchema* CreateImportedTemporaryMasterTableSchema(
        TCompactTableSchemaPtr tableSchema,
        TTransaction* schemaHolder,
        TMasterTableSchemaId hintId) override
    {
        YT_VERIFY(IsObjectAlive(schemaHolder));

        auto* schema = FindMasterTableSchema(hintId);
        if (!schema) {
            schema = DoCreateMasterTableSchema(std::move(tableSchema), hintId, /*isNative*/ false);
        } else if (!IsObjectAlive(schema)) {
            ResurrectMasterTableSchema(schema);
            YT_VERIFY(*schema->CompactTableSchema_ == *tableSchema);
        }

        if (!schemaHolder->StagedObjects().contains(schema)) {
            const auto& transactionManager = Bootstrap_->GetTransactionManager();
            transactionManager->StageObject(schemaHolder, schema);
        }
        YT_VERIFY(IsObjectAlive(schema));

        return schema;
    }

    TMasterTableSchema* GetOrCreateNativeMasterTableSchema(
        TCompactTableSchemaPtr schema,
        TSchemafulNode* schemaHolder) override
    {
        auto* masterTableSchema = FindNativeMasterTableSchema(schema);
        if (!masterTableSchema) {
            masterTableSchema = CreateMasterTableSchema(std::move(schema), /*isNative*/ true);
        }

        SetTableSchema(schemaHolder, masterTableSchema);
        YT_VERIFY(IsObjectAlive(masterTableSchema));

        return masterTableSchema;
    }

    TMasterTableSchema* GetOrCreateNativeMasterTableSchema(
        TCompactTableSchemaPtr schema,
        TTransaction* schemaHolder) override
    {
        YT_VERIFY(IsObjectAlive(schemaHolder));

        auto* masterTableSchema = FindNativeMasterTableSchema(schema);
        if (!masterTableSchema) {
            masterTableSchema = CreateMasterTableSchema(std::move(schema), /*isNative*/ true);
        }

        if (!schemaHolder->StagedObjects().contains(masterTableSchema)) {
            const auto& transactionManager = Bootstrap_->GetTransactionManager();
            transactionManager->StageObject(schemaHolder, masterTableSchema);
        }
        YT_VERIFY(IsObjectAlive(masterTableSchema));

        return masterTableSchema;
    }

    TMasterTableSchema* GetOrCreateNativeMasterTableSchema(
        TCompactTableSchemaPtr schema,
        TChunk* schemaHolder) override
    {
        // NB: A newly created chunk in operation can have zero reference count.
        // Thus it may technically be not alive here.
        YT_VERIFY(!schemaHolder->IsGhost());

        auto* masterTableSchema = FindNativeMasterTableSchema(schema);
        if (!masterTableSchema) {
            masterTableSchema = CreateMasterTableSchema(std::move(schema), /*isNative*/ true);
        }

        SetChunkSchema(schemaHolder, masterTableSchema);
        YT_VERIFY(IsObjectAlive(masterTableSchema));

        return masterTableSchema;
    }

    TFuture<TYsonString> GetYsonTableSchemaAsync(const TMasterTableSchema* masterSchema) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();
        YT_VERIFY(YsonTableSchemaCache_);

        if (!masterSchema) {
            return MakeFuture<TYsonString>(TError("Master schema is null"));
        }

        return YsonTableSchemaCache_->Get(masterSchema->AsCompactTableSchema());
    }

    TFuture<TTableSchemaPtr> GetHeavyTableSchemaAsync(const TCompactTableSchemaPtr& compactTableSchema) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();
        YT_VERIFY(TableSchemaCache_);

        return TableSchemaCache_->Get(compactTableSchema);
    }

    TTableSchemaPtr GetHeavyTableSchemaSync(const TCompactTableSchemaPtr& compactTableSchema) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();
        YT_VERIFY(TableSchemaCache_);

        auto isUnexpectedError = [] (const TErrorOr<TTableSchemaPtr>& schemaOrError) {
            return !schemaOrError.IsOK() &&
                schemaOrError.GetCode() != NCellServer::EErrorCode::CompactSchemaParseError;
        };

        if (auto schemaOrError = GetHeavyTableSchemaAsync(compactTableSchema).TryGet()) {
            YT_TLOG_ALERT_IF(isUnexpectedError(*schemaOrError), "Unexpected error found in table schema cache")
                .With(*schemaOrError);
            return schemaOrError->ValueOrThrow();
        }

        // We have to perform serialization right now.
        auto heavySchemaOrError = TableSchemaCache_->ConvertToHeavyTableSchemaAndCache(
            compactTableSchema,
            /*doCache*/ true);
        YT_TLOG_ALERT_IF(isUnexpectedError(heavySchemaOrError), "Unexpected error encountered while converting compact schema to heavy table schema")
            .With(heavySchemaOrError);
        return heavySchemaOrError
            .ValueOrThrow();
    }

    TTableSchemaPtr GetHeavyTableSchemaSync(const TMasterTableSchema* masterSchema) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (!masterSchema) {
            return nullptr;
        }

        return GetHeavyTableSchemaSync(masterSchema->AsCompactTableSchema());
    }

    TMasterTableSchema* CreateMasterTableSchema(
        TCompactTableSchemaPtr tableSchema,
        bool isNative,
        TMasterTableSchemaId hintId = NObjectClient::NullObjectId)
    {
        auto* schema = FindMasterTableSchema(hintId);
        if (!schema) {
            schema = DoCreateMasterTableSchema(std::move(tableSchema), hintId, isNative);
        } else if (!IsObjectAlive(schema)) {
            ResurrectMasterTableSchema(schema);
            YT_VERIFY(*schema->CompactTableSchema_ == *tableSchema);
        } else {
            // Just a sanity check.
            YT_VERIFY(*schema->CompactTableSchema_ == *tableSchema);
        }

        return schema;
    }

    TMasterTableSchema* DoCreateMasterTableSchema(
        TCompactTableSchemaPtr tableSchema,
        TMasterTableSchemaId hintId,
        bool isNative)
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::MasterTableSchema, hintId);

        TMasterTableSchema* schema;
        if (isNative) {
            auto it = EmplaceOrCrash(
                NativeTableSchemaToObjectMap_,
                tableSchema,
                nullptr);

            auto schemaHolder = TPoolAllocator::New<TMasterTableSchema>(id, it);
            schema = MasterTableSchemaMap_.Insert(id, std::move(schemaHolder));
            it->second = schema;
            YT_VERIFY(schema->GetNativeTableSchemaToObjectMapIterator()->second == schema);
        } else {
            auto schemaHolder = TPoolAllocator::New<TMasterTableSchema>(
                id,
                std::move(tableSchema));
            schema = MasterTableSchemaMap_.Insert(id, std::move(schemaHolder));
        }

        YT_VERIFY(schema->CellTagToExportCount().empty());
        YT_VERIFY(schema->IsNative() == isNative);

        const auto& config = Bootstrap_->GetDynamicConfig()->TableManager;
        auto maxSchemaMemoryUsageToLog = config->MaxSchemaMemoryUsageToLog;
        auto cacheHeavySchemaOnCreation = config->CacheHeavySchemaOnCreation;

        YT_TLOG_DEBUG("Schema created")
            .With("Id", id);

        const auto& compactSchema = schema->AsCompactTableSchema(/*crashOnZombie*/ false);
        // Parsing schemas takes precious CPU resources here and offloading it is almost free.
        NRpc::TDispatcher::Get()
            ->GetHeavyInvoker()
            ->Invoke(BIND([
                compactSchema,
                id,
                maxSchemaMemoryUsageToLog,
                cacheHeavySchemaOnCreation,
                this,
                this_ = MakeStrong(this)
            ] {
                auto heavySchemaOrError = TableSchemaCache_->Find(compactSchema);
                if (!heavySchemaOrError) {
                    heavySchemaOrError = TableSchemaCache_->ConvertToHeavyTableSchemaAndCache(compactSchema, /*doCache*/ cacheHeavySchemaOnCreation);
                }

                if (!heavySchemaOrError->IsOK()) {
                    YT_TLOG_DEBUG("Newly created schema cannot be parsed")
                        .With("Id", id)
                        .With("Error", *heavySchemaOrError);
                } else {
                    YT_TLOG_DEBUG("Newly created schema parsed")
                        .With("Id", id)
                        .With("Schema", MakeTableSchemaTruncatedFormatter(heavySchemaOrError->Value(), maxSchemaMemoryUsageToLog));
                }
            }));

        return schema;
    }

    void ZombifyMasterTableSchema(TMasterTableSchema* schema)
    {
        YT_VERIFY(schema != EmptyMasterTableSchema_);

        schema->AlertIfNonEmptyExportCount();

        if (!schema->ReferencingAccounts().empty()) {
            YT_TLOG_ALERT("Table schema being destroyed is still referenced by some accounts")
                .With("SchemaId", schema->GetId())
                .With("AccountCount", schema->ReferencingAccounts().size());
        }

        if (!schema->ChargedMasterMemoryUsage().empty()) {
            YT_TLOG_ALERT("Table schema being destroyed is still charged to some accounts")
                .With("SchemaId", schema->GetId())
                .With("AccountCount", schema->ChargedMasterMemoryUsage().size());
        }

        if (schema->IsNative()) {
            if (auto it = schema->GetNativeTableSchemaToObjectMapIterator()) {
                NativeTableSchemaToObjectMap_.erase(it);
            }
            schema->ResetNativeTableSchemaToObjectMapIterator();
        }
        // There's no reverse index for imported schemas.
    }

    void ResurrectMasterTableSchema(TMasterTableSchema* schema) {
        YT_VERIFY(!schema->IsDisposed());
        YT_VERIFY(FindMasterTableSchema(schema->GetId()));

        YT_TLOG_DEBUG("Resurrecting master table schema object")
            .With("SchemaId", schema->GetId());

        const auto& tableSchema = schema->AsCompactTableSchema(/*crashOnZombie*/ false);
        if (schema->IsNative()) {
            auto it = EmplaceOrCrash(
                NativeTableSchemaToObjectMap_,
                tableSchema,
                schema);
            schema->SetNativeTableSchemaToObjectMapIterator(it);
        }
        // There's no reverse index for imported schemas.
    }

    TMasterTableSchema::TNativeTableSchemaToObjectMapIterator RegisterNativeSchema(
        TMasterTableSchema* schema,
        const TCompactTableSchemaPtr& tableSchema) override
    {
        YT_VERIFY(IsObjectAlive(schema));

        return EmplaceOrCrash(
            NativeTableSchemaToObjectMap_,
            tableSchema,
            schema);
    }

    void ExportMasterTableSchema(TMasterTableSchema* schema, TCellTag dstCellTag) override
    {
        YT_VERIFY(schema);

        if (!schema->IsExported(dstCellTag)) {
            TReqImportMasterTableSchema request;

            ToProto(request.mutable_schema_id(), schema->GetId());
            // NB: This sometimes will lead to a synchronous serialization of
            // schemas in automaton thread. This is unavoidable.
            ToProto(request.mutable_schema(), schema->AsCompactTableSchema());

            YT_TLOG_DEBUG("Exporting schema to another cell")
                .With("SchemaId", schema->GetId())
                .With("DestinationCellTag", dstCellTag);

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            multicellManager->PostToMaster(request, dstCellTag);
        }

        schema->ExportRef(dstCellTag);
    }

    void UnexportMasterTableSchema(TMasterTableSchema* schema, TCellTag dstCellTag, int decreaseBy = 1) override
    {
        YT_VERIFY(schema && schema->IsExported(dstCellTag));

        schema->UnexportRef(dstCellTag, decreaseBy);

        if (!schema->IsExported(dstCellTag)) {
            TReqUnimportMasterTableSchema request;
            ToProto(request.mutable_schema_id(), schema->GetId());

            YT_TLOG_DEBUG("Unexporting schema from another cell")
                .With("SchemaId", schema->GetId())
                .With("DestinationCellTag", dstCellTag);

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            multicellManager->PostToMaster(request, dstCellTag);
        }
    }

    void ValidateTableSchemaCorrespondence(
        TVersionedNodeId nodeId,
        const TCompactTableSchemaPtr& schema,
        TMasterTableSchemaId schemaId,
        const TCompactTableSchemaPtr& schemaFromConstrainedSchema,
        bool isChunkSchema = false) override
    {
        auto type = TypeFromId(nodeId.ObjectId);
        YT_VERIFY(IsSchemafulType(type));

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        auto nativeCellTag = CellTagFromId(nodeId.ObjectId);
        auto native = nativeCellTag == multicellManager->GetCellTag();

        TMasterTableSchema* schemaById = nullptr;
        if (schemaId) {
            if (native) {
                schemaById = GetMasterTableSchemaOrThrow(schemaId);
            } else {
                schemaById = FindMasterTableSchema(schemaId);

                if (!schemaById) {
                    // COMPAT(h0pless): Change this to YT_VERIFY after schema migration is complete.
                    YT_TLOG_ALERT_IF(
                        !schema && !schemaFromConstrainedSchema,
                        "Request to create a foreign node carries an id of an unimported schema on external cell")
                        .With("ChunkSchema", isChunkSchema)
                        .With("NodeId", nodeId)
                        .With("NativeCellTag", nativeCellTag)
                        .With("CellTag", multicellManager->GetCellTag())
                        .With("SchemaId", schemaId);
                }
            }
        }

        auto validateSchemaAndSchemaId = [this] (const TCompactTableSchemaPtr& schema, const TMasterTableSchema* schemaById) {
            if (schema && schemaById && schemaById->IsNative()) {
                auto* schemaByYson = FindNativeMasterTableSchema(schema);
                if (IsObjectAlive(schemaByYson)) {
                    if (schemaById != schemaByYson) {
                        THROW_ERROR_EXCEPTION("Mix of \"schema\", \"constrained_schema\" and \"schema_id\" specified and they refer to different schemas");
                    }
                } else {
                    if (*schemaById->AsCompactTableSchema(/*crashOnZombie*/ false) != *schema) {
                        THROW_ERROR_EXCEPTION("Mix of \"schema\", \"constrained_schema\" and \"schema_id\" attributes are specified and the schemas do not match");
                    }
                }
            }
        };

        validateSchemaAndSchemaId(schema, schemaById);
        validateSchemaAndSchemaId(schemaFromConstrainedSchema, schemaById);

        if (schema && schemaFromConstrainedSchema) {
            if (*schema != *schemaFromConstrainedSchema) {
                THROW_ERROR_EXCEPTION("Mix of \"schema\" and \"constrained_schema\" attributes are specified and the schemas do not match");
            }
        }
    }

    TCompactTableSchemaPtr ProcessSchemaFromAttributes(
        TCompactTableSchemaPtr& tableSchema,
        TMasterTableSchemaId schemaId,
        const TCompactTableSchemaPtr& schemaFromConstrainedSchema,
        bool dynamic,
        bool chaos,
        TVersionedNodeId nodeId) override
    {
        auto type = TypeFromId(nodeId.ObjectId);

        if (dynamic && !chaos && !tableSchema && !schemaId && !schemaFromConstrainedSchema) {
            THROW_ERROR_EXCEPTION("Either \"schema\", \"schema_id\" or \"constrained_schema\" must be specified for dynamic tables");
        }

        ValidateTableSchemaCorrespondence(
            nodeId,
            tableSchema,
            schemaId,
            schemaFromConstrainedSchema);

        TCompactTableSchemaPtr effectiveTableSchema;
        auto* schemaById = FindMasterTableSchema(schemaId);
        if (schemaById) {
            effectiveTableSchema = schemaById->AsCompactTableSchema(/*crashOnZombie*/ false).Get();
        } else if (tableSchema) {
            effectiveTableSchema = tableSchema.Get();
        } else if (schemaFromConstrainedSchema) {
            effectiveTableSchema = schemaFromConstrainedSchema.Get();
        } else {
            return nullptr;
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        auto native = CellTagFromId(nodeId.ObjectId) == multicellManager->GetCellTag();

        // NB: Sorted dynamic tables contain unique keys, set this for user.
        if (dynamic && effectiveTableSchema->IsSorted() && !effectiveTableSchema->IsUniqueKeys()) {
            if (!native) {
                // COMPAT(h0pless): Change this to YT_VERIFY after schema migration is complete.
                YT_TLOG_ALERT("Schema doesn't have \"unique_keys\" set to true on the external cell for a dynamic table")
                    .With("TableId", nodeId)
                    .With("Schema", GetHeavyTableSchemaSync(tableSchema));
            }
            auto heavySchema = GetHeavyTableSchemaSync(effectiveTableSchema);
            tableSchema =  New<TCompactTableSchema>(heavySchema->ToUniqueKeys());
            effectiveTableSchema = tableSchema.Get();
        }

        if (effectiveTableSchema->HasNontrivialSchemaModification()) {
            THROW_ERROR_EXCEPTION("Cannot create table with nontrivial schema modification");
        }

        const auto& dynamicConfig = Bootstrap_->GetConfigManager()->GetConfig();
        auto deserializedEffectiveTableSchema = GetHeavyTableSchemaSync(effectiveTableSchema);
        ValidateTableSchemaUpdateInternal(TTableSchema(), *deserializedEffectiveTableSchema, GetSchemaUpdateEnabledFeatures(dynamicConfig), dynamic, true);

        if (!dynamicConfig->EnableDescendingSortOrder || (dynamic && !dynamicConfig->EnableDescendingSortOrderDynamic)) {
            ValidateNoDescendingSortOrder(effectiveTableSchema->GetSortOrders(), effectiveTableSchema->GetKeyColumns());
        }

        if (!dynamicConfig->EnableTableColumnRenaming ||
            dynamic && !dynamicConfig->EnableDynamicTableColumnRenaming) {
            ValidateNoRenamedColumns(*deserializedEffectiveTableSchema);
        }

        if (!dynamicConfig->EnableAggregateStateType) {
            ValidateNoAggregateStateType(*deserializedEffectiveTableSchema);
        }

        if (type == EObjectType::ReplicationLogTable && !effectiveTableSchema->IsSorted()) {
            THROW_ERROR_EXCEPTION("Could not create unsorted replication log table");
        }

        return effectiveTableSchema;
    }

    TColumnStableNameToConstraintMap ProcessConstraintsFromAttributes(
        const NTableClient::TTableSchema& schema,
        std::optional<TConstrainedTableSchema> constrainedSchema,
        std::optional<TColumnNameToConstraintMap> constraints) override
    {
        auto dynamicConfig = Bootstrap_->GetConfigManager()->GetConfig()->TableManager;
        // NB: It is allowed to specify schema without constraints and constraints as separate attributes.
        if (constraints && constrainedSchema) {
            ValidateConstraintsMatch(*constrainedSchema, *constraints);

            return MakeColumnStableNameToConstraintMap(schema, std::move(constrainedSchema->ColumnToConstraint()), dynamicConfig->ColumnToConstraintLogLimit);
        } else if (constraints) {
            return MakeColumnStableNameToConstraintMap(schema, std::move(*constraints), dynamicConfig->ColumnToConstraintLogLimit);
        } else if (constrainedSchema) {
            return MakeColumnStableNameToConstraintMap(schema, std::move(constrainedSchema->ColumnToConstraint()), dynamicConfig->ColumnToConstraintLogLimit);
        }

        YT_UNREACHABLE();
    }

    TSecondaryIndexParameters GetAndRemoveSecondaryIndexParameters(IAttributeDictionary* attributes) override
    {
        auto kind = attributes->GetAndRemove<ESecondaryIndexKind>(
            EInternedAttributeKey::Kind.Unintern(),
            ESecondaryIndexKind::FullSync);
        auto tableId = attributes->GetAndRemove<TTableId>(EInternedAttributeKey::TableId.Unintern());
        auto indexTableId = attributes->GetAndRemove<TTableId>(EInternedAttributeKey::IndexTableId.Unintern());
        auto predicate = attributes->FindAndRemove<std::string>(EInternedAttributeKey::Predicate.Unintern());

        auto getUnfoldedColumns = [&] {
            if (auto unfoldedColumn = attributes->FindAndRemove<std::string>("unfolded_column")) {
                attributes->Remove("unfolded_table_column");
                attributes->Remove("unfolded_index_column");
                return TUnfoldedColumns(*unfoldedColumn, *unfoldedColumn);
            } else {
                return TUnfoldedColumns(
                    attributes->GetAndRemove<std::string>("unfolded_table_column"),
                    attributes->GetAndRemove<std::string>("unfolded_index_column"));
            }
        };
        auto unfoldedColumns = kind == ESecondaryIndexKind::Unfolding
            ? std::optional(getUnfoldedColumns())
            : std::nullopt;

        auto evaluatedColumns = attributes->FindAndRemove<TTableSchemaPtr>(
            EInternedAttributeKey::EvaluatedColumnsSchema.Unintern());

        return {
            .Kind = kind,
            .TableId = tableId,
            .IndexTableId = indexTableId,
            .Predicate = std::move(predicate),
            .UnfoldedColumns = std::move(unfoldedColumns),
            .EvaluatedColumnsSchema = std::move(evaluatedColumns),
        };
    }

    TSecondaryIndex* CreateRawSecondaryIndexObject(TSecondaryIndexId hintId) override
    {
        auto secondaryIndexId = Bootstrap_->GetObjectManager()->GenerateId(EObjectType::SecondaryIndex, hintId);
        auto* secondaryIndex = SecondaryIndexMap_.Insert(
            secondaryIndexId,
            TPoolAllocator::New<TSecondaryIndex>(secondaryIndexId));

        // A single reference ensures that index object is deleted when either primary or index table is deleted.
        YT_VERIFY(secondaryIndex->RefObject() == 1);

        return secondaryIndex;
    }

    std::pair<TTableNode*, TTableNode*> ValidateSecondaryIndexCreationAndGetTables(
        ESecondaryIndexKind kind,
        TTableId tableId,
        TTableId indexTableId,
        const std::optional<std::string>& predicate,
        const std::optional<TUnfoldedColumns>& unfoldedColumns,
        const TTableSchemaPtr& evaluatedColumnsSchema,
        bool skipIsAlreadyIndexCheck) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_TLOG_DEBUG("Validating creation of secondary index")
            .With("TableId", tableId)
            .With("IndexTableId", indexTableId)
            .With("Kind", kind)
            .With("Predicate", predicate)
            .With("UnfoldedColumns", unfoldedColumns)
            .With("EvaluatedColumnsSchema", evaluatedColumnsSchema);

        if (tableId == indexTableId) {
            THROW_ERROR_EXCEPTION("Table cannot be an index to itself")
                .With("table_id", tableId);
        }

        if ((IsSequoiaId(tableId) || IsSequoiaId(indexTableId)) && !IsHiveMutation()) {
            // Not YT_TLOG_ALERT_AND_THROW since it only throws Fatal errors, while this one is perfectly recoverable, just unexpected.

            YT_TLOG_ALERT("In Sequoia secondary index must be created via dedicated 2-phase commit initiated by Cypress proxy")
                .With("TableId", tableId)
                .With("IndexTableId", indexTableId);

            THROW_ERROR_EXCEPTION(
                NObjectClient::EErrorCode::RequestInvolvesSequoia,
                "In Sequoia secondary index must be created via dedicated 2-phase commit initiated by Cypress proxy");
        }

        auto* table = GetTableNodeOrThrow(tableId);
        auto* indexTable = FindTableNode(indexTableId);

        if (table->IsNative()) {
            THROW_ERROR_EXCEPTION_IF(!indexTable, "Index table not found by id %v",
                indexTableId);

            THROW_ERROR_EXCEPTION_IF(!table->IsDynamic() || !indexTable->IsDynamic(),
                "Both table and index table must be dynamic");

            if (!indexTable->IsNative()) {
                THROW_ERROR_EXCEPTION("Table and index table native cell tags differ")
                    .With("table_cell_tag", tableId)
                    .With("index_table_cell_tag", indexTableId);
            }
            if (!indexTable->SecondaryIndices().empty()) {
                THROW_ERROR_EXCEPTION("Cannot use a table with indices as an index");
            }
            if (indexTable->GetIndexTo() && !skipIsAlreadyIndexCheck) {
                THROW_ERROR_EXCEPTION("Index cannot have multiple primary tables");
            }
            if (table->GetIndexTo()) {
                THROW_ERROR_EXCEPTION("Cannot create secondary index for a secondary index");
            }
            if (table->GetUpstreamReplicaId() || indexTable->GetUpstreamReplicaId()) {
                THROW_ERROR_EXCEPTION("Cannot create secondary index on replica tables");
            }

            auto tableType = TypeFromId(tableId);
            auto indexTableType = TypeFromId(indexTableId);
            if (tableType != indexTableType) {
                THROW_ERROR_EXCEPTION("Table type mismatch")
                    .With("table_type", tableType)
                    .With("index_table_type", indexTableType);
            }

            switch (tableType) {
                case EObjectType::Table: {
                    break;
                }

                case EObjectType::ReplicatedTable: {
                    auto tableCollocation = table->GetReplicationCollocation();
                    auto indexCollocation = indexTable->GetReplicationCollocation();

                    if (tableCollocation == nullptr || tableCollocation != indexCollocation) {
                        auto tableCollocationId = tableCollocation ? tableCollocation->GetId() : NullObjectId;
                        auto indexCollocationId = indexCollocation ? indexCollocation->GetId() : NullObjectId;
                        THROW_ERROR_EXCEPTION("Table and index table must belong to the same non-null table collocation")
                            .With("table_collocation_id", tableCollocationId)
                            .With("index_table_collocation_id", indexCollocationId);
                    }

                    if (auto type = tableCollocation->GetType(); type != ETableCollocationType::Replication) {
                        THROW_ERROR_EXCEPTION("Unsupported collocation type %Qlv", type);
                    }

                    break;
                }

                default:
                    THROW_ERROR_EXCEPTION("Unsupported table type %Qlv", tableType);
            }

            table->ValidateAllTabletsUnmounted("Cannot create index on a mounted table");

            auto indexTableSchema = GetHeavyTableSchemaSync(indexTable->GetSchema());
            auto tableSchema = GetHeavyTableSchemaSync(table->GetSchema());

            ValidateIndexSchema(
                kind,
                *tableSchema,
                *indexTableSchema,
                predicate,
                evaluatedColumnsSchema,
                unfoldedColumns);

            if (evaluatedColumnsSchema) {
                for (auto secondaryIndex : GetValuesSortedByKey(table->SecondaryIndices())) {
                    if (const auto& indexEvaluatedColumns = secondaryIndex->EvaluatedColumnsSchema()) {
                        ValidateColumnsCollision(*indexEvaluatedColumns, *evaluatedColumnsSchema);
                    }
                }
            }
        }

        return {table, indexTable};
    }

    TSecondaryIndex* ValidateAndCreateSecondaryIndex(
        TObjectId hintId,
        IAttributeDictionary* attributes) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto parameters = GetAndRemoveSecondaryIndexParameters(attributes);

        auto [table, indexTable] = ValidateSecondaryIndexCreationAndGetTables(
            parameters.Kind,
            parameters.TableId,
            parameters.IndexTableId,
            parameters.Predicate,
            parameters.UnfoldedColumns,
            parameters.EvaluatedColumnsSchema,
            /*skipIsAlreadyIndexCheck*/ false);

        auto* secondaryIndex = CreateRawSecondaryIndexObject(hintId);

        secondaryIndex->SetTableId(parameters.TableId);
        secondaryIndex->SetIndexTableId(parameters.IndexTableId);
        secondaryIndex->SetKind(parameters.Kind);
        secondaryIndex->Predicate() = std::move(parameters.Predicate);
        secondaryIndex->UnfoldedColumns() = std::move(parameters.UnfoldedColumns);
        secondaryIndex->EvaluatedColumnsSchema() = std::move(parameters.EvaluatedColumnsSchema);

        if (table->IsNative()) {
            indexTable->SetIndexTo(secondaryIndex);
            if (table->IsExternal()) {
                secondaryIndex->ExternalCellTags() = {table->GetExternalCellTag()};
            }
        }
        InsertOrCrash(table->MutableSecondaryIndices(), secondaryIndex);

        return secondaryIndex;
    }

    TSecondaryIndex* CreateSecondaryIndex(
        TObjectId hintId,
        ESecondaryIndexKind kind,
        TTableNode* table,
        TTableNode* indexTable, // May be null on external cell.
        TTableId indexTableId,
        std::optional<std::string> predicate,
        std::optional<TUnfoldedColumns> unfoldedColumns,
        TTableSchemaPtr evaluatedColumnsSchema) noexcept override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(!indexTable || indexTable->GetId() == indexTableId);

        auto* secondaryIndex = CreateRawSecondaryIndexObject(hintId);

        secondaryIndex->SetKind(kind);
        secondaryIndex->SetTableId(table->GetId());
        secondaryIndex->SetIndexTableId(indexTableId);
        if (table->IsNative() && table->IsExternal()) {
            secondaryIndex->ExternalCellTags() = {table->GetExternalCellTag()};
        }
        secondaryIndex->Predicate() = std::move(predicate);
        secondaryIndex->UnfoldedColumns() = std::move(unfoldedColumns);
        secondaryIndex->EvaluatedColumnsSchema() = std::move(evaluatedColumnsSchema);

        if (table->IsNative()) {
            indexTable->SetIndexTo(secondaryIndex);
        }
        InsertOrCrash(table->MutableSecondaryIndices(), secondaryIndex);

        return secondaryIndex;
    }

    TTableCollocation* CreateTableCollocation(
        TObjectId hintId,
        ETableCollocationType type,
        THashSet<TTableNodeRawPtr> collocatedTables) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (collocatedTables.empty()) {
            THROW_ERROR_EXCEPTION("Collocated table set must be non-empty");
        }

        const auto& config = Bootstrap_->GetConfigManager()->GetConfig();
        auto maxTableCollocationSize = config->TabletManager->MaxTableCollocationSize;
        if (std::ssize(collocatedTables) > maxTableCollocationSize) {
            THROW_ERROR_EXCEPTION("Too many tables in collocation: %v > %v",
                std::ssize(collocatedTables),
                maxTableCollocationSize);
        }

        TCellTag externalCellTag = InvalidCellTag;
        for (auto table : GetValuesSortedByKey(collocatedTables)) {
            switch (type) {
                case ETableCollocationType::Replication:
                    if (!table->IsReplicated()) {
                        THROW_ERROR_EXCEPTION("Unexpected type of table %v: expected %Qlv, actual %Qlv",
                            table->GetId(),
                            EObjectType::ReplicatedTable,
                            table->GetType());
                    }

                    if (auto collocation = table->GetReplicationCollocation()) {
                        YT_VERIFY(IsObjectAlive(collocation));
                        THROW_ERROR_EXCEPTION("Table %v already belongs to replication collocation %v",
                            table->GetId(),
                            collocation->GetId());
                    }

                    break;

                default:
                    YT_ABORT();
            }

            auto primaryCellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
            if (primaryCellTag != table->GetNativeCellTag()) {
                // TODO(akozhikhov): Support portals with collocation.
                THROW_ERROR_EXCEPTION("Unexpected native cell tag for table %v: expected %v, actual %v",
                    table->GetId(),
                    primaryCellTag,
                    table->GetNativeCellTag());
            }

            auto tableExternalCellTag = table->GetExternalCellTag();
            if (externalCellTag != InvalidCellTag && externalCellTag != tableExternalCellTag) {
                if (Bootstrap_->GetConfigManager()->GetConfig()->TabletManager->ReplicateTableCollocations) {
                    THROW_ERROR_EXCEPTION("Collocated tables must have same external cell tag, found %v and %v",
                        externalCellTag,
                        tableExternalCellTag);
                }
            }
            externalCellTag = tableExternalCellTag;
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::TableCollocation, hintId);
        auto collocationHolder = TPoolAllocator::New<TTableCollocation>(id);

        auto* collocation = TableCollocationMap_.Insert(id, std::move(collocationHolder));
        YT_VERIFY(collocation->RefObject() == 1);

        collocation->SetExternalCellTag(externalCellTag);
        collocation->Tables() = std::move(collocatedTables);
        collocation->SetType(type);
        switch (type) {
            case ETableCollocationType::Replication:
                for (auto table : collocation->Tables()) {
                    table->SetReplicationCollocation(collocation);
                }
                OnReplicationCollocationCreated(collocation);
                break;

            default:
                YT_ABORT();
        }

        YT_TLOG_DEBUG("Table collocation created")
            .With("CollocationId", collocation->GetId())
            .With("CollocationType", type)
            .With("ExternalCellTag", externalCellTag)
            .With(
                "TableIds",
                MakeFormattableView(collocation->Tables(), [] (auto* builder, TTableNode* table) {
                    builder->AppendFormat("%v", table->GetId());
                }));

        return collocation;
    }

    void ZombifyTableCollocation(TTableCollocation* collocation) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        switch (collocation->GetType()) {
            case ETableCollocationType::Replication:
                for (auto table : collocation->Tables()) {
                    YT_VERIFY(!table->GetIndexTo() && table->SecondaryIndices().empty());
                    table->SetReplicationCollocation(nullptr);
                }
                break;

            default:
                YT_ABORT();
        }

        collocation->Tables().clear();

        ReplicationCollocationDestroyed_.Fire(collocation->GetId());

        YT_VERIFY(collocation->GetObjectRefCounter() == 0);

        YT_TLOG_DEBUG("Table collocation zombified")
            .With("TableCollocationId", collocation->GetId());
    }

    void AddTableToCollocation(
        TTableNode* table,
        TTableCollocation* collocation) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(IsObjectAlive(collocation));
        YT_VERIFY(IsObjectAlive(table));

        const auto& config = Bootstrap_->GetConfigManager()->GetConfig();
        auto maxTableCollocationSize = config->TabletManager->MaxTableCollocationSize;
        if (std::ssize(collocation->Tables()) + 1 > maxTableCollocationSize) {
            THROW_ERROR_EXCEPTION("Too many tables in collocation: %v > %v",
                std::ssize(collocation->Tables()) + 1,
                maxTableCollocationSize);
        }

        if (collocation->GetExternalCellTag() != table->GetExternalCellTag()) {
            if (Bootstrap_->GetConfigManager()->GetConfig()->TabletManager->ReplicateTableCollocations) {
                THROW_ERROR_EXCEPTION("Collocated tables must have same external cell tag, found %v and %v",
                    collocation->GetExternalCellTag(),
                    table->GetExternalCellTag());
            }
        }

        auto primaryCellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
        if (primaryCellTag != table->GetNativeCellTag()) {
            // TODO(akozhikhov): Support portals with collocation.
            THROW_ERROR_EXCEPTION("Unexpected native cell tag for table %v: found %v, expected %v",
                table->GetId(),
                table->GetNativeCellTag(),
                primaryCellTag);
        }

        auto collocationType = collocation->GetType();
        switch (collocationType) {
            case ETableCollocationType::Replication:
                if (auto tableCollocation = table->GetReplicationCollocation()) {
                    YT_VERIFY(IsObjectAlive(tableCollocation));
                    if (tableCollocation != collocation) {
                        THROW_ERROR_EXCEPTION("Table %v already belongs to replication collocation %v",
                            table->GetId(),
                            tableCollocation->GetId());
                    }
                    return;
                }

                if (!table->IsReplicated()) {
                    THROW_ERROR_EXCEPTION("Unexpected type of table %v: expected %Qlv, actual %Qlv",
                        table->GetId(),
                        EObjectType::ReplicatedTable,
                        table->GetType());
                }

                break;

            default:
                YT_ABORT();
        }

        if (!collocation->Tables().insert(table).second) {
            YT_TLOG_ALERT("Table is already present in collocation")
                .With("TableId", table->GetId())
                .With("CollocationId", collocation->GetId());
        }

        switch (collocationType) {
            case ETableCollocationType::Replication:
                table->SetReplicationCollocation(collocation);
                OnReplicationCollocationCreated(collocation);
                break;

            default:
                YT_ABORT();
        }

        YT_TLOG_DEBUG("Added table to collocation")
            .With("CollocationId", collocation->GetId())
            .With("CollocationType", collocationType)
            .With("TableId", table->GetId())
            .With("NewCollocationSize", collocation->Tables().size());
    }

    void RemoveTableFromCollocation(TTableNode* table, TTableCollocation* collocation) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(IsObjectAlive(collocation));

        auto collocationType = collocation->GetType();
        switch (collocationType) {
            case ETableCollocationType::Replication:
                YT_VERIFY(table->SecondaryIndices().empty() && !table->GetIndexTo());
                table->SetReplicationCollocation(nullptr);
                break;

            default:
                YT_ABORT();
        }

        if (collocation->Tables().erase(table) != 1) {
            YT_TLOG_ALERT("Table is already missing from collocation")
                .With("TableId", table->GetId())
                .With("CollocationId", collocation->GetId());
            return;
        }

        YT_TLOG_DEBUG("Removed table from collocation")
            .With("CollocationId", collocation->GetId())
            .With("CollocationType", collocationType)
            .With("TableId", table->GetId())
            .With("NewCollocationSize", collocation->Tables().size());

        OnReplicationCollocationCreated(collocation);

        // NB: On secondary master collocation should only be destroyed via foreign object removal mechanism.
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster() &&
            collocation->Tables().empty())
        {
            const auto& objectManager = Bootstrap_->GetObjectManager();
            objectManager->UnrefObject(collocation);
        }
    }

    TTableCollocation* GetTableCollocationOrThrow(TTableCollocationId id) const override
    {
        auto* collocation = FindTableCollocation(id);
        if (!IsObjectAlive(collocation)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No such table collocation %v",
                id);
        }

        return collocation;
    }

    const THashSet<TTableNodeRawPtr>& GetQueues() const override
    {
        VerifyPersistentStateRead();

        return Queues_;
    }

    void RegisterQueue(TTableNode* node) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        if (!Queues_.insert(node).second) {
            YT_TLOG_ALERT("Attempting to register a queue twice")
                .With("Node", node->GetId())
                .With("Path", Bootstrap_->GetCypressManager()->GetNodePath(node, /*transaction*/ nullptr));
        }
    }

    void UnregisterQueue(TTableNode* node) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        if (!Queues_.erase(node)) {
            YT_TLOG_ALERT("Attempting to unregister an unknown queue")
                .With("Node", node->GetId())
                .With("Path", Bootstrap_->GetCypressManager()->GetNodePath(node, /*transaction*/ nullptr));
        }
    }

    const THashSet<TTableNodeRawPtr>& GetQueueConsumers() const override
    {
        VerifyPersistentStateRead();

        return QueueConsumers_;
    }

    void RegisterQueueConsumer(TTableNode* node) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        if (!QueueConsumers_.insert(node).second) {
            YT_TLOG_ALERT("Attempting to register a consumer twice")
                .With("Node", node->GetId())
                .With("Path", Bootstrap_->GetCypressManager()->GetNodePath(node, /*transaction*/ nullptr));
        }
    }

    void UnregisterQueueConsumer(TTableNode* node) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        if (!QueueConsumers_.erase(node)) {
            YT_TLOG_ALERT("Attempting to unregister an unknown consumer")
                .With("Node", node->GetId())
                .With("Path", Bootstrap_->GetCypressManager()->GetNodePath(node, /*transaction*/ nullptr));
        }
    }

    const THashSet<TTableNodeRawPtr>& GetQueueProducers() const override
    {
        VerifyPersistentStateRead();

        return QueueProducers_;
    }

    void RegisterQueueProducer(TTableNode* node) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());
        YT_ASSERT(node->IsTrunk());

        if (!QueueProducers_.insert(node).second) {
            YT_TLOG_ALERT("Attempting to register a producer twice")
                .With("Node", node->GetId())
                .With("Path", Bootstrap_->GetCypressManager()->GetNodePath(node, /*transaction*/ nullptr));
        }
    }

    void UnregisterQueueProducer(TTableNode* node) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());
        YT_ASSERT(node->IsTrunk());

        if (!QueueProducers_.erase(node)) {
            YT_TLOG_ALERT("Attempting to unregister an unknown producer")
                .With("Node", node->GetId())
                .With("Path", Bootstrap_->GetCypressManager()->GetNodePath(node, /*transaction*/ nullptr));
        }
    }

    TFuture<TYsonString> GetQueueAgentObjectRevisionsAsync() const override
    {
        VerifyPersistentStateRead();

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        const auto& chaosManager = Bootstrap_->GetChaosManager();

        using TObjectRevisionMap = THashMap<std::string, THashMap<std::string, TRevision>>;

        TObjectRevisionMap objectRevisions;
        auto addToObjectRevisions = [&] <typename T>(const std::string& key, const THashSet<T>& nodes) {
            static_assert(
                std::is_same_v<T, TTableNodeRawPtr> ||
                std::is_same_v<T, NChaosServer::TChaosReplicatedTableNodeRawPtr>,
                "T must be a pointer to TTableNode or TChaosReplicatedTableNode");
            for (auto node : nodes) {
                if (IsObjectAlive(node)) {
                    EPathRootType pathRootType;
                    auto path = cypressManager->GetNodePath(node, /*transaction*/ nullptr, /*pathRootType*/ &pathRootType);
                    // We are intentionally skipping dangling trunk nodes.
                    if (pathRootType != EPathRootType::Other) {
                        objectRevisions[key][path] = node->GetAttributeRevision();
                    }
                }
            }
        };
        objectRevisions["queues"] = {};
        objectRevisions["consumers"] = {};
        objectRevisions["producers"] = {};
        addToObjectRevisions("queues", GetQueues());
        addToObjectRevisions("consumers", GetQueueConsumers());
        addToObjectRevisions("producers", GetQueueProducers());
        addToObjectRevisions("queues", chaosManager->GetQueues());
        addToObjectRevisions("consumers", chaosManager->GetQueueConsumers());
        addToObjectRevisions("producers", chaosManager->GetQueueProducers());

        if (multicellManager->IsPrimaryMaster()) {
            auto nodeHostCellTags = multicellManager->GetNodeHostMasterCells();
            nodeHostCellTags.erase(multicellManager->GetCellTag());

            std::vector<TFuture<TYPathProxy::TRspGetPtr>> asyncResults;
            asyncResults.reserve(nodeHostCellTags.size());
            for (auto cellTag : nodeHostCellTags) {
                YT_TLOG_DEBUG("Requesting queue agent objects from secondary cell")
                    .With("CellTag", cellTag);
                auto proxy = TObjectServiceProxy::FromDirectMasterChannel(
                    multicellManager->GetMasterChannelOrThrow(cellTag, NHydra::EPeerKind::Follower));
                auto req = TYPathProxy::Get("//sys/@queue_agent_object_revisions");
                // TODO(kvk1920): don't use "root" user here.
                asyncResults.push_back(proxy.Execute(req));
            }

            if (!asyncResults.empty()) {
                return AllSucceeded(std::move(asyncResults))
                    .Apply(BIND([objectRevisions = std::move(objectRevisions)] (
                        const std::vector<TYPathProxy::TRspGetPtr>& responses) mutable
                    {
                        for (const auto& rsp : responses) {
                            auto objects = ConvertTo<TObjectRevisionMap>(TYsonString{rsp->value()});
                            for (const auto& [key, items] : objects) {
                                objectRevisions[key].insert(items.begin(), items.end());
                            }
                        }
                        return ConvertToYsonString(objectRevisions);
                    }));
            }
        }

        return MakeFuture(ConvertToYsonString(objectRevisions));
    }

    DEFINE_SIGNAL_OVERRIDE(void(TTableCollocationData), ReplicationCollocationCreated);
    DEFINE_SIGNAL_OVERRIDE(void(TTableCollocationId), ReplicationCollocationDestroyed);

private:
    friend class TMasterTableSchemaTypeHandler;

    static const TCompactTableSchemaPtr EmptyTableSchema;

    TYsonTableSchemaCachePtr YsonTableSchemaCache_;
    TTableSchemaCachePtr TableSchemaCache_;
    TEntityMap<TMasterTableSchema> MasterTableSchemaMap_;

    TMasterTableSchema::TNativeTableSchemaToObjectMap NativeTableSchemaToObjectMap_;

    TMasterTableSchemaId EmptyMasterTableSchemaId_;
    TMasterTableSchema* EmptyMasterTableSchema_ = nullptr;

    TEntityMap<TTableCollocation> TableCollocationMap_;

    TEntityMap<TSecondaryIndex> SecondaryIndexMap_;

    TRandomAccessQueue<TNodeId, TStatisticsUpdateRequest> StatisticsUpdateRequests_;
    TPeriodicExecutorPtr StatisticsGossipExecutor_;
    IReconfigurableThroughputThrottlerPtr StatisticsGossipThrottler_;

    //! Contains native trunk nodes for which IsQueue() is true.
    THashSet<TTableNodeRawPtr> Queues_;
    //! Contains native trunk nodes for which IsQueueConsumer() is true.
    THashSet<TTableNodeRawPtr> QueueConsumers_;
    //! Contains native trunk nodes for which IsQueueProducer() is true.
    THashSet<TTableNodeRawPtr> QueueProducers_;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    const TDynamicTablesMulticellGossipConfigPtr& GetGossipConfig()
    {
        const auto& configManager = Bootstrap_->GetConfigManager();
        return configManager->GetConfig()->TabletManager->MulticellGossip;
    }

    void OnDynamicConfigChanged(TDynamicClusterConfigPtr /*oldConfig*/)
    {
        const auto& dynamicConfig = Bootstrap_->GetConfigManager()->GetConfig()->TableManager;
        const auto& gossipConfig = GetGossipConfig();
        StatisticsGossipThrottler_->Reconfigure(gossipConfig->TableStatisticsGossipThrottler);

        if (StatisticsGossipExecutor_) {
            StatisticsGossipExecutor_->SetPeriod(gossipConfig->TableStatisticsGossipPeriod);
        }

        TableSchemaCache_->Reconfigure(dynamicConfig->TableSchemaCache);
        YsonTableSchemaCache_->Reconfigure(dynamicConfig->YsonTableSchemaCache);
    }

    static bool IsSupportedNodeType(EObjectType type)
    {
        return IsTableType(type) || type == EObjectType::File || type == EObjectType::HunkStorage;
    }

    TMasterTableSchemaId GenerateNativeSchemaIdFromForeign(TMasterTableSchemaId oldSchemaId, TCellTag cellTag) {
        YT_VERIFY(oldSchemaId);

        auto imposterCellTag = CellTagFromId(oldSchemaId);
        auto type = TypeFromId(oldSchemaId);
        YT_VERIFY(type == EObjectType::MasterTableSchema);
        return TMasterTableSchemaId(
            // keep the original cell tag
            (oldSchemaId.Parts32[0] & 0xffff) | (static_cast<ui32>(imposterCellTag.Underlying()) << 16),
            // keep type and replace native cell tag
            (static_cast<ui32>(cellTag.Underlying()) << 16) | static_cast<ui32>(type),
            oldSchemaId.Parts32[2],
            oldSchemaId.Parts32[3]);
    }

    void InitBuiltins()
    {
        if (EmptyMasterTableSchema_) {
            return;
        }

        EmptyMasterTableSchema_ = FindMasterTableSchema(EmptyMasterTableSchemaId_);
        if (EmptyMasterTableSchema_) {
            return;
        }

        EmptyMasterTableSchema_ = DoCreateMasterTableSchema(EmptyTableSchema, EmptyMasterTableSchemaId_, /*isNative*/ true);
        YT_VERIFY(EmptyMasterTableSchema_->RefObject() == 1);
    }

    void OnLeaderActive() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnLeaderActive();

        const auto& gossipConfig = GetGossipConfig();

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsSecondaryMaster()) {
            StatisticsGossipExecutor_ = New<TPeriodicExecutor>(
                Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::TabletGossip),
                BIND(&TTableManager::OnStatisticsGossip, MakeWeak(this)),
                gossipConfig->TableStatisticsGossipPeriod);
            StatisticsGossipExecutor_->Start();
        }
    }

    void OnStopLeading() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnStopLeading();

        if (StatisticsGossipExecutor_) {
            YT_UNUSED_FUTURE(StatisticsGossipExecutor_->Stop());
        }
    }

    void OnStatisticsGossip()
    {
        auto nodeCount = StatisticsUpdateRequests_.Size();
        nodeCount = StatisticsGossipThrottler_->TryAcquireAvailable(nodeCount);
        if (nodeCount == 0) {
            return;
        }

        NTableServer::NProto::TReqSendTableStatisticsUpdates request;
        request.set_node_count(nodeCount);
        const auto& hydraManager = Bootstrap_->GetHydraFacade()->GetHydraManager();
        YT_UNUSED_FUTURE(CreateMutation(hydraManager, request)
            ->CommitAndLog(Logger()));
    }

    void HydraSendTableStatisticsUpdates(NTableServer::NProto::TReqSendTableStatisticsUpdates* request)
    {
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsSecondaryMaster());

        auto remainingNodeCount = request->node_count();

        std::vector<TNodeId> nodeIds;
        // NB: Ordered map is needed to make things deterministic.
        std::map<TCellTag, NTableServer::NProto::TReqUpdateTableStatistics> cellTagToRequest;
        while (remainingNodeCount-- > 0 && !StatisticsUpdateRequests_.IsEmpty()) {
            const auto& [nodeId, statistics] = StatisticsUpdateRequests_.Pop();

            auto* node = cypressManager->FindNode(TVersionedNodeId(nodeId));
            if (!IsObjectAlive(node)) {
                continue;
            }
            YT_VERIFY(IsSupportedNodeType(node->GetType()));

            if (statistics.UpdateTabletResourceUsage && !IsTabletOwnerType(node->GetType())) {
                YT_TLOG_ALERT("Requested to send tablet resource usage update for a non-tablet owner node; ignored")
                    .With("NodeId", nodeId);
                continue;
            }

            auto* chunkOwner = node->As<TChunkOwnerBase>();

            auto cellTag = CellTagFromId(nodeId);
            auto& request = cellTagToRequest[cellTag];
            auto* entry = request.add_entries();
            ToProto(entry->mutable_node_id(), nodeId);
            if (statistics.UpdateDataStatistics) {
                ToProto(entry->mutable_data_statistics(), chunkOwner->SnapshotStatistics());
            }
            if (statistics.UpdateTabletResourceUsage) {
                // Correctness of this cast has been verified above.
                auto* table = chunkOwner->As<TTableNode>();
                ToProto(entry->mutable_tablet_resource_usage(), table->GetTabletResourceUsage());
            }
            if (statistics.UpdateModificationTime) {
                entry->set_modification_time(ToProto(chunkOwner->GetModificationTime()));
            }
            if (statistics.UpdateAccessTime) {
                entry->set_access_time(ToProto(chunkOwner->GetAccessTime()));
            }
            if (statistics.UseNativeContentRevisionCas) {
                entry->set_expected_content_revision(ToProto(chunkOwner->GetNativeContentRevision()));
            }
            nodeIds.push_back(nodeId);
        }

        YT_TLOG_DEBUG("Sending node statistics update")
            .With("RequestedNodeCount", request->node_count())
            .With("NodeIds", nodeIds);

        for (const auto& [cellTag, request] : cellTagToRequest) {
            multicellManager->PostToMaster(request, cellTag);
        }
    }

    void HydraUpdateTableStatistics(NTableServer::NProto::TReqUpdateTableStatistics* request)
    {
        TCompactVector<TTableId, 8> nodeIds;
        nodeIds.reserve(request->entries_size());
        for (const auto& entry : request->entries()) {
            nodeIds.push_back(FromProto<TNodeId>(entry.node_id()));
        }

        YT_TLOG_DEBUG("Received node statistics update")
            .With("NodeIds", nodeIds);

        TCompactVector<TTableId, 8> nodeIdsToRetry; // Just for logging.
        NTableServer::NProto::TReqConfirmTableStatisticsUpdate confirmRequest;

        auto externalCellTag = InvalidCellTag;
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        const auto& tabletManagerConfig = Bootstrap_->GetDynamicConfig()->TabletManager;
        for (const auto& entry : request->entries()) {
            auto nodeId = FromProto<TTableId>(entry.node_id());
            auto* node = cypressManager->FindNode(TVersionedNodeId(nodeId));
            if (!IsObjectAlive(node)) {
                continue;
            }

            YT_VERIFY(IsSupportedNodeType(node->GetType()));
            auto* chunkOwner = node->As<TChunkOwnerBase>();

            YT_VERIFY(
                externalCellTag == InvalidCellTag ||
                externalCellTag == chunkOwner->GetExternalCellTag());
            externalCellTag = chunkOwner->GetExternalCellTag();

            if (entry.has_expected_content_revision() &&
                chunkOwner->GetContentRevision() != FromProto<TRevision>(entry.expected_content_revision()))
            {
                nodeIdsToRetry.push_back(nodeId);
                auto* retryEntry = confirmRequest.add_content_revision_cas_failed_nodes();
                ToProto(retryEntry->mutable_node_id(), nodeId);
                retryEntry->set_update_data_statistics(entry.has_data_statistics());
                retryEntry->set_update_tablet_statistics(entry.has_tablet_resource_usage());
                retryEntry->set_update_modification_time(entry.has_modification_time());
                retryEntry->set_update_access_time(entry.has_access_time());

                // Sending actual revisions fits nicely into the protocol but, strictly
                // speaking, this is only necessary for migrating on update. (A newly
                // updated external cell doesn't know native content revisions - and it
                // has no way of acquiring that knowledge other than these notifications.)
                retryEntry->set_actual_content_revision(ToProto(chunkOwner->GetContentRevision()));
                continue;
            }

            if (entry.has_tablet_resource_usage()) {
                if (IsTabletOwnerType(chunkOwner->GetType())) {
                    auto* table = chunkOwner->As<TTableNode>();
                    auto tabletResourceUsage = FromProto<TTabletResources>(entry.tablet_resource_usage());
                    table->SetExternalTabletResourceUsage(tabletResourceUsage);
                } else {
                    YT_TLOG_ALERT("Received tablet resource usage update for a non-tablet owner node")
                        .With("NodeId", nodeId);
                }
            }

            if (entry.has_data_statistics()) {
                chunkOwner->SnapshotStatistics() = FromProto<NChunkServer::TChunkOwnerDataStatistics>(entry.data_statistics());
            }

            bool modificationTimeUpdated = false;
            if (entry.has_modification_time()) {
                auto modificationTime = FromProto<TInstant>(entry.modification_time());
                if (modificationTime > chunkOwner->GetModificationTime()) {
                    chunkOwner->SetModificationTime(modificationTime);
                    modificationTimeUpdated = true;
                }
            }

            if (entry.has_access_time()) {
                chunkOwner->SetAccessTime(std::max(
                    chunkOwner->GetAccessTime(),
                    FromProto<TInstant>(entry.access_time())));
            }

            // TODO(ifsmirnov): YT-29373: Support Sequoia tables.
            if (modificationTimeUpdated &&
                IsTableType(chunkOwner->GetType()) &&
                !chunkOwner->IsSequoia() &&
                chunkOwner->As<TTableNode>()->IsDynamic() &&
                tabletManagerConfig->UpdateTableContentRevisionOnHeartbeat)
            {
                if (tabletManagerConfig->LogReviseOnHeartbeatAtNativeCell) {
                    cypressManager->SetModified(chunkOwner, EModificationType::Content);
                } else {
                    chunkOwner->SetModified(EModificationType::Content);
                }
            }
        }

        if (!nodeIdsToRetry.empty()) {
            YT_VERIFY(std::ssize(nodeIdsToRetry) == confirmRequest.content_revision_cas_failed_nodes_size());

            YT_TLOG_DEBUG("Content revision CASes failed, requesting retries")
                .With("NodeIds", nodeIdsToRetry);
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        multicellManager->PostToMaster(confirmRequest, externalCellTag);
    }

    void HydraConfirmTableStatisticsUpdate(NTableServer::NProto::TReqConfirmTableStatisticsUpdate* request)
    {
        const auto& cypressManager = Bootstrap_->GetCypressManager();

        for (const auto& entry : request->content_revision_cas_failed_nodes()) {
            auto nodeId = FromProto<TNodeId>(entry.node_id());
            auto* node = cypressManager->FindNode(TVersionedNodeId(nodeId));
            if (!IsObjectAlive(node)) {
                continue;
            }

            YT_VERIFY(IsSupportedNodeType(node->GetType()));
            auto* chunkOwner = node->As<TChunkOwnerBase>();

            auto actualContentRevision = FromProto<TRevision>(entry.actual_content_revision());
            if (actualContentRevision >= chunkOwner->GetNativeContentRevision()) {
                chunkOwner->SetNativeContentRevision(actualContentRevision);
            } else {
                YT_TLOG_ALERT("Received non-monotonic revision with content revision CAS failure notification; ignored")
                    .With("NodeId", nodeId)
                    .WithFormat("ReceivedRevision", "%x", actualContentRevision)
                    .WithFormat("NodeRevision", "%x", chunkOwner->GetNativeContentRevision());
            }

            ScheduleStatisticsUpdate(
                chunkOwner,
                TStatisticsUpdateRequest{
                    .UpdateDataStatistics = entry.update_data_statistics(),
                    .UpdateTabletResourceUsage = entry.update_tablet_statistics(),
                    .UpdateModificationTime = entry.update_modification_time(),
                    .UpdateAccessTime = entry.update_access_time(),
                    .UseNativeContentRevisionCas = true,
                });
        }
    }

    void HydraImportMasterTableSchema(NProto::TReqImportMasterTableSchema* request)
    {
        auto schema = New<TCompactTableSchema>(request->schema());
        auto schemaId = FromProto<TMasterTableSchemaId>(request->schema_id());
        CreateImportedMasterTableSchema(std::move(schema), schemaId);
    }

    void HydraUnimportMasterTableSchema(NProto::TReqUnimportMasterTableSchema* request)
    {
        auto schemaId = FromProto<TMasterTableSchemaId>(request->schema_id());
        auto* schema = GetMasterTableSchema(schemaId);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        // Getting rid of an artificial ref.
        objectManager->UnrefObject(schema);
    }

    void Clear() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::Clear();

        MasterTableSchemaMap_.Clear();
        NativeTableSchemaToObjectMap_.clear();
        EmptyMasterTableSchema_ = nullptr;
        TableCollocationMap_.Clear();
        SecondaryIndexMap_.Clear();
        StatisticsUpdateRequests_.Clear();
        Queues_.clear();
        QueueConsumers_.clear();
        QueueProducers_.clear();
    }

    void SetZeroState() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TCompositeAutomatonPart::SetZeroState();

        InitBuiltins();
    }

    void LoadKeys(NCellMaster::TLoadContext& context)
    {
        MasterTableSchemaMap_.LoadKeys(context);
        TableCollocationMap_.LoadKeys(context);
        SecondaryIndexMap_.LoadKeys(context);
    }

    void LoadValues(NCellMaster::TLoadContext& context)
    {
        MasterTableSchemaMap_.LoadValues(context);

        Load(context, StatisticsUpdateRequests_);

        // COMPAT(danilalexeev): Remove in 26.2.
        if (context.GetVersion() < EMasterReign::DropOngoingStatisticsUpdateRequestMapping ||
            context.GetVersion() >= EMasterReign::Start_26_2 && context.GetVersion() < EMasterReign::DropOngoingStatisticsUpdateRequestMapping_26_2)
        {
            struct TOngoingStatisticsUpdate
            {
                i64 RequestCount = 0;
                TStatisticsUpdateRequest EffectiveRequest;

                void Persist(const NCellMaster::TPersistenceContext& context)
                {
                    using NYT::Persist;

                    Persist(context, RequestCount);
                    Persist(context, EffectiveRequest);
                }
            };

            THashMap<TNodeId, TOngoingStatisticsUpdate> nodeIdToOngoingStatisticsUpdate;
            Load(context, nodeIdToOngoingStatisticsUpdate);
        }

        TableCollocationMap_.LoadValues(context);

        SecondaryIndexMap_.LoadValues(context);

        Load(context, Queues_);
        Load(context, QueueConsumers_);
        Load(context, QueueProducers_);
    }

    THashMap<TMasterTableSchema*, THashMap<TAccount*, int>> ComputeMasterTableSchemaReferencingAccounts()
    {
        THashMap<TMasterTableSchema*, THashMap<TAccount*, int>> schemaToReferencingAccounts;
        for (auto [schemaId, schema] : MasterTableSchemaMap_) {
            EmplaceOrCrash(schemaToReferencingAccounts, schema, THashMap<TAccount*, int>());
        }

        auto referenceAccount = [&] (TMasterTableSchema* schema, TAccount* account) {
            auto [it, inserted] = schemaToReferencingAccounts[schema].emplace(account, 1);
            if (!inserted) {
                ++it->second;
            }
        };

        // Nodes reference schemas.
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        for (auto [nodeId, node] : cypressManager->Nodes()) {
            // NB: Zombie nodes still hold ref.
            if (!IsSchemafulType(node->GetType())) {
                continue;
            }

            auto* account = node->Account().Get();

            const auto& handler = cypressManager->FindHandler(node->GetType());
            if (auto* schema = handler->FindSchema(node)) {
                referenceAccount(schema, account);
            }
        }

        // Chunks reference schemas. Accounts are charged per-requisition.
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        const auto& requisitionRegistry = chunkManager->GetChunkRequisitionRegistry();
        for (auto [chunkId, chunk] : chunkManager->Chunks()) {
            const auto& chunkSchema = chunk->Schema();
            if (!chunkSchema) {
                continue;
            }

            for (const auto& entry : chunk->GetAggregatedRequisition(requisitionRegistry).AllEntries()) {
                if (!IsObjectAlive(entry.Account)) {
                    continue;
                }
                referenceAccount(chunkSchema.Get(), entry.Account);
            }
        }

        return schemaToReferencingAccounts;
    }

    THashMap<TMasterTableSchema*, THashMap<TCellTag, int>> ComputeMasterTableSchemaExportRefCounters()
    {
        THashMap<TMasterTableSchema*, THashMap<TCellTag, int>> schemaToExportRefCounters;
        for (auto [schemaId, schema] : MasterTableSchemaMap_) {
            EmplaceOrCrash(schemaToExportRefCounters, schema, THashMap<TCellTag, int>());
        }

        auto increaseSchemaExportRefCounter = [&] (TMasterTableSchema* schema, TCellTag cellTag, int counter = 1) {
            auto [it, inserted] = schemaToExportRefCounters[schema].emplace(cellTag, counter);
            if (!inserted) {
                it->second += counter;
            }
        };

        // Exported nodes increase export ref counter.
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        for (auto [nodeId, node] : cypressManager->Nodes()) {
            // NB: Zombie nodes still hold export ref.
            auto nodeType = node->GetType();
            if (!IsSchemafulType(nodeType)) {
                continue;
            }
            if (!node->IsExternal()) {
                continue;
            }

            const auto& handler = cypressManager->FindHandler(nodeType);
            if (auto* schema = handler->FindSchema(node)) {
                increaseSchemaExportRefCounter(schema, node->GetExternalCellTag());
            }
        }

        // Exported chunks increase export ref counter.
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        for (auto [chunkId, chunk] : chunkManager->Chunks()) {
            if (!chunk->IsExported()) {
                continue;
            }

            const auto& chunkSchema = chunk->Schema();
            if (!chunkSchema) {
                continue;
            }

            for (auto cellTag : multicellManager->GetRegisteredMasterCellTags()) {
                if (chunk->IsExportedToCell(cellTag)) {
                    auto exportData = chunk->GetExportData(cellTag);
                    increaseSchemaExportRefCounter(chunkSchema.Get(), cellTag, exportData.RefCounter);
                }
            }
        }

        return schemaToExportRefCounters;
    }

    THashMap<TMasterTableSchema*, i64> ComputeMasterTableSchemaRefCounters()
    {
        THashMap<TMasterTableSchema*, i64> schemaToRefCounter;
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        // Empty schema has 1 additional artificial refcounter.
        for (auto [schemaId, schema] : MasterTableSchemaMap_) {
            auto isEmpty = schemaId == EmptyMasterTableSchemaId_ ? 1 : 0;
            EmplaceOrCrash(schemaToRefCounter, schema, isEmpty);
        }

        // Schemaful nodes hold strong refs.
        for (auto [nodeId, node] : cypressManager->Nodes()) {
            auto nodeType = node->GetType();
            if (!IsSchemafulType(nodeType)) {
                continue;
            }

            // NB: Zombie nodes still hold ref.
            const auto& handler = cypressManager->FindHandler(nodeType);
            if (auto* schema = handler->FindSchema(node)) {
                ++schemaToRefCounter[schema];
            }
        }

        // Chunks hold strong refs.
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        for (auto [chunkId, chunk] : chunkManager->Chunks()) {
            if (const auto& schema = chunk->Schema()) {
                ++schemaToRefCounter[schema.Get()];
            }
        }

        // Schema can be staged in a transaction.
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        for (auto [transactionId, transaction] : transactionManager->Transactions()) {
            for (auto object : transaction->StagedObjects()) {
                if (object->GetType() == EObjectType::MasterTableSchema) {
                    auto* schema = object->As<TMasterTableSchema>();
                    ++schemaToRefCounter[schema];
                }
            }
        }

        return schemaToRefCounter;
    }

    void OnAfterSnapshotLoaded() override
    {
        TMasterAutomatonPart::OnAfterSnapshotLoaded();

        // Usually the empty table schema, like any other, is loaded from snapshot.
        // However:
        //   - we still need to initialize the pointer;
        //   - on old snapshots that don't contain schema map (or this automaton
        //     part altogether) this initialization is crucial.
        InitBuiltins();
    }

    void CheckInvariants() override
    {
        auto schemaToExportRefCounters = ComputeMasterTableSchemaExportRefCounters();
        auto schemaToRefCounter = ComputeMasterTableSchemaRefCounters();
        auto schemaToReferencingAccounts = ComputeMasterTableSchemaReferencingAccounts();
        for (auto [schemaId, schema] : MasterTableSchemaMap_) {
            // Check export ref counters.
            auto expectedExportRefCounters = GetOrCrash(schemaToExportRefCounters, schema);
            const auto& actualExportRefCounters = schema->CellTagToExportCount();
            for (auto [cellTag, actualRefCounter] : actualExportRefCounters) {
                auto it = expectedExportRefCounters.find(cellTag);

                auto expectedRefCounter = it != expectedExportRefCounters.end()
                    ? it->second
                    : 0;

                YT_TLOG_FATAL_UNLESS(expectedRefCounter == actualRefCounter, "Table schema has unexpected export ref counter")
                    .With("SchemaId", schemaId)
                    .With("CellTag", cellTag)
                    .With("ExpectedRefCounter", expectedRefCounter)
                    .With("ActualRefCounter", actualRefCounter);

                expectedExportRefCounters.erase(it);
            }

            auto actualExportRefCountersSize = actualExportRefCounters.size();
            YT_TLOG_FATAL_UNLESS(expectedExportRefCounters.empty(), "Table schema has missing entries in export ref counter map")
                .With("SchemaId", schemaId)
                .With("ExpectedExportRefCounterMapSize", expectedExportRefCounters.size() + actualExportRefCountersSize)
                .With("ActualExportRefCounterMapSize", actualExportRefCountersSize);

            // Check nativeness.
            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            auto expectedNativeness = CellTagFromId(schemaId) == multicellManager->GetCellTag();
            YT_TLOG_FATAL_UNLESS(schema->IsNative() == expectedNativeness, "Table schema has unexpected nativeness")
                .With("SchemaId", schemaId)
                .With("ExpectedNativeness", expectedNativeness)
                .With("ActualNativeness", schema->IsNative());

            // Check ref counters.
            auto expectedRefCounter = GetOrCrash(schemaToRefCounter, schema);
            auto actualRefCounter = schema->GetObjectRefCounter();
            YT_TLOG_FATAL_UNLESS(
                expectedRefCounter == actualRefCounter ||
                (expectedRefCounter + 1 == actualRefCounter && schema->IsForeign()),
                "Table schema has unexpected ref counter")
                .With("SchemaId", schemaId)
                .With("ExpectedRefCounter", expectedRefCounter)
                .With("ActualRefCounter", actualRefCounter);

            // Check referencing accounts.
            auto expectedReferencingAccounts = GetOrCrash(schemaToReferencingAccounts, schema);
            const auto& actualReferencingAccounts = schema->ReferencingAccounts();
            for (const auto& [account, actualRefCounter] : actualReferencingAccounts) {
                auto it = expectedReferencingAccounts.find(account.Get());

                auto expectedRefCounter = it != expectedReferencingAccounts.end()
                    ? it->second
                    : 0;

                YT_TLOG_FATAL_UNLESS(expectedRefCounter == actualRefCounter, "Table schema has unexpected referencing accounts counter")
                    .With("SchemaId", schemaId)
                    .With("AccountId", account->GetId())
                    .With("Account", account->GetName())
                    .With("ExpectedRefCounter", expectedRefCounter)
                    .With("ActualRefCounter", actualRefCounter);

                expectedReferencingAccounts.erase(it);
            }

            auto actualReferencingAccountsSize = actualReferencingAccounts.size();
            YT_TLOG_FATAL_UNLESS(expectedExportRefCounters.empty(), "Table schema has missing entries in referencing accounts map")
                .With("SchemaId", schemaId)
                .With("ExpectedReferencingAccountsMapSize", expectedReferencingAccounts.size() + actualReferencingAccountsSize)
                .With("ActualReferencingAccountsMapSize", actualReferencingAccountsSize);
        }
    }

    void SaveKeys(NCellMaster::TSaveContext& context) const
    {
        MasterTableSchemaMap_.SaveKeys(context);
        TableCollocationMap_.SaveKeys(context);
        SecondaryIndexMap_.SaveKeys(context);
    }

    void SaveValues(NCellMaster::TSaveContext& context) const
    {
        MasterTableSchemaMap_.SaveValues(context);
        Save(context, StatisticsUpdateRequests_);
        TableCollocationMap_.SaveValues(context);
        SecondaryIndexMap_.SaveValues(context);
        Save(context, Queues_);
        Save(context, QueueConsumers_);
        Save(context, QueueProducers_);
    }

    void UpdateReplicationCollocationOptions(
        TTableCollocation* collocation,
        NTabletClient::TReplicationCollocationOptionsPtr options) override
    {
        collocation->ReplicationCollocationOptions() = std::move(options);
        OnReplicationCollocationCreated(collocation);
    }

    void OnReplicationCollocationCreated(TTableCollocation* collocation)
    {
        std::vector<TTableId> tableIds;
        tableIds.reserve(collocation->Tables().size());
        for (auto table : collocation->Tables()) {
            if (IsObjectAlive(table)) {
                tableIds.push_back(table->GetId());
            }
        }
        if (!tableIds.empty()) {
            ReplicationCollocationCreated_.Fire(TTableCollocationData{
                .Id = collocation->GetId(),
                .TableIds = std::move(tableIds),
                .Options = collocation->ReplicationCollocationOptions(),
            });
        }
    }
};

DEFINE_ENTITY_MAP_ACCESSORS(TTableManager, MasterTableSchema, TMasterTableSchema, MasterTableSchemaMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TTableManager, TableCollocation, TTableCollocation, TableCollocationMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TTableManager, SecondaryIndex, TSecondaryIndex, SecondaryIndexMap_);

////////////////////////////////////////////////////////////////////////////////

const TCompactTableSchemaPtr TTableManager::EmptyTableSchema = New<TCompactTableSchema>();

////////////////////////////////////////////////////////////////////////////////

TMasterTableSchemaTypeHandler::TMasterTableSchemaTypeHandler(TTableManager* owner)
    : TObjectTypeHandlerWithMapBase(owner->Bootstrap_, &owner->MasterTableSchemaMap_)
    , Owner_(owner)
{ }

TObject* TMasterTableSchemaTypeHandler::CreateObject(
    TObjectId /*hintId*/,
    IAttributeDictionary* /*attributes*/)
{
    THROW_ERROR_EXCEPTION("%Qv objects cannot be created manually", EObjectType::MasterTableSchema);
}

IObjectProxyPtr TMasterTableSchemaTypeHandler::DoGetProxy(
    TMasterTableSchema* schema,
    TTransaction* /*transaction*/)
{
    return CreateMasterTableSchemaProxy(Owner_->Bootstrap_, &Metadata_, schema);
}

void TMasterTableSchemaTypeHandler::DoZombifyObject(TMasterTableSchema* schema)
{
    TObjectTypeHandlerWithMapBase::DoZombifyObject(schema);
    Owner_->ZombifyMasterTableSchema(schema);
}

////////////////////////////////////////////////////////////////////////////////

ITableManagerPtr CreateTableManager(TBootstrap* bootstrap)
{
    return New<TTableManager>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableServer
