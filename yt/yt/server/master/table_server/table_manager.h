#pragma once

#include "public.h"
#include "master_table_schema.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/server/master/chunk_server/public.h>

#include <yt/yt/server/master/transaction_server/transaction.h>

#include <yt/yt/server/lib/hydra/entity_map.h>

#include <yt/yt/server/lib/tablet_server/public.h>

#include <yt/yt/client/tablet_client/index_info.h>

#include <yt/yt/core/phoenix/type_decl.h>
#include <yt/yt/core/phoenix/yson_decl.h>

#include <library/cpp/yt/memory/ref_counted.h>

namespace NYT::NTableServer {

////////////////////////////////////////////////////////////////////////////////

struct TStatisticsUpdateRequest
{
    bool UpdateDataStatistics = false;
    bool UpdateTabletResourceUsage = false;
    bool UpdateModificationTime = false;
    bool UpdateAccessTime = false;
    bool UseNativeContentRevisionCas = false;

    TStatisticsUpdateRequest& operator|=(const TStatisticsUpdateRequest& rhs);

    using TSaveContext = NCellMaster::TSaveContext;
    using TLoadContext = NCellMaster::TLoadContext;

    PHOENIX_DECLARE_TYPE(TStatisticsUpdateRequest, 0x91953ffa);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TStatisticsUpdateRequest);
};

////////////////////////////////////////////////////////////////////////////////

struct ITableManager
    : public virtual TRefCounted
{
    DECLARE_INTERFACE_ENTITY_MAP_ACCESSORS(MasterTableSchema, TMasterTableSchema);
    DECLARE_INTERFACE_ENTITY_MAP_ACCESSORS(TableCollocation, TTableCollocation);
    DECLARE_INTERFACE_ENTITY_MAP_ACCESSORS(SecondaryIndex, TSecondaryIndex);

    virtual void Initialize() = 0;

    virtual void ScheduleStatisticsUpdate(
        NChunkServer::TChunkOwnerBase* chunkOwner,
        TStatisticsUpdateRequest request) = 0;

    virtual void SendStatisticsUpdate(
        NChunkServer::TChunkOwnerBase* chunkOwner,
        bool useNativeContentRevisionCas = false) = 0;

    //! Looks up a table by id. Throws if no such table exists.
    virtual TTableNode* GetTableNodeOrThrow(TTableId id) = 0;

    //! Looks up a table by id. Returns null if no such table exists.
    virtual TTableNode* FindTableNode(TTableId id) = 0;

    //! Looks up a master table schema by id. Throws if no such schema exists.
    virtual TMasterTableSchema* GetMasterTableSchemaOrThrow(TMasterTableSchemaId id) = 0;

    //! Looks up a table schema. Returns an existing schema object or nullptr if no such schema exists.
    //! This is the means of schema deduplication.
    virtual TMasterTableSchema* FindNativeMasterTableSchema(
        const TCompactTableSchemaPtr& tableSchema) const = 0;

    //! Creates a foreign schema with the specified id.
    /*!
     *  Unlike the method above, it does not take a ref.
     *  Schema lifetime is controlled by the transaction schema is attached to.
     *
     *  NB: This is the means of schema deduplication.
     */
    virtual TMasterTableSchema* CreateImportedTemporaryMasterTableSchema(
        TCompactTableSchemaPtr tableSchema,
        NTransactionServer::TTransaction* schemaHolder,
        TMasterTableSchemaId hintId) = 0;

    //! Looks up a schema or creates one if no such schema exists.
    /*!
     *  #schemaHolder will have its schema set to the resulting schema.
     *  The schema itself will be referenced by the schemaful node.
     *
     *  NB: This is the means of schema deduplication.
     */
    virtual TMasterTableSchema* GetOrCreateNativeMasterTableSchema(
        TCompactTableSchemaPtr schema,
        TSchemafulNode* schemaHolder) = 0;

    //! Same as above but associates resulting schema with a transaction instead
    //! of a schemaful node.
    virtual TMasterTableSchema* GetOrCreateNativeMasterTableSchema(
        TCompactTableSchemaPtr schema,
        NTransactionServer::TTransaction* schemaHolder) = 0;

    //! Same as above but associates resulting schema with a chunk instead
    //! of a transaction.
    virtual TMasterTableSchema* GetOrCreateNativeMasterTableSchema(
        TCompactTableSchemaPtr schema,
        NChunkServer::TChunk* schemaHolder) = 0;

    virtual TFuture<NYson::TYsonString> GetYsonTableSchemaAsync(const TMasterTableSchema* masterSchema) = 0;

    // Triggers deserialization of TCompactTableSchema.
    virtual TFuture<NTableClient::TTableSchemaPtr> GetHeavyTableSchemaAsync(const TCompactTableSchemaPtr& compactTableSchema) = 0;
    // Whenever possible, prefer the async method.
    virtual NTableClient::TTableSchemaPtr GetHeavyTableSchemaSync(const TCompactTableSchemaPtr& compactTableSchema) = 0;
    // Whenever possible, prefer the async method.
    virtual NTableClient::TTableSchemaPtr GetHeavyTableSchemaSync(const TMasterTableSchema* masterSchema) = 0;

    // For loading from snapshot.
    virtual TMasterTableSchema::TNativeTableSchemaToObjectMapIterator RegisterNativeSchema(
        TMasterTableSchema* schema,
        const TCompactTableSchemaPtr& tableSchema) = 0;

    virtual TMasterTableSchema* GetEmptyMasterTableSchema() const = 0;

    virtual void SetTableSchema(TSchemafulNode* table, TMasterTableSchema* schema) = 0;
    virtual void SetTableSchemaOrCrash(TSchemafulNode* table, TMasterTableSchemaId schemaId) = 0;
    virtual void ResetTableSchema(TSchemafulNode* table) = 0;

    // NB: Additional set methods are not needed for chunks, since chunks are immutable.
    // On top of that they use smart pointers over schemas, thus removing the need to use manual reset.
    virtual void SetChunkSchema(NChunkServer::TChunk* chunk, TMasterTableSchema* schema) = 0;

    //! Increases export ref counter of a schema.
    /*!
     *  Iff schema is not yet exported to #dstCellTag sends it.
    */
    virtual void ExportMasterTableSchema(
        TMasterTableSchema* schema,
        NObjectClient::TCellTag dstCellTag) = 0;

    //! Decreases export ref counter of a schema.
    /*!
     *  Iff it becomes 0 sends a mutation that destroys schema on cell #dstCellTag.
    */
    virtual void UnexportMasterTableSchema(
        TMasterTableSchema* schema,
        NObjectClient::TCellTag dstCellTag,
        int decreaseBy = 1) = 0;

    // COMPAT(h0pless): Remove isChunkSchema flag after chunk schemas are introduced.
    virtual void ValidateTableSchemaCorrespondence(
        NCypressClient::TVersionedNodeId nodeId,
        const TCompactTableSchemaPtr& tableSchema,
        TMasterTableSchemaId schemaId,
        const TCompactTableSchemaPtr& tableSchemaFromConstrainedSchema = nullptr,
        bool isChunkSchema = false) = 0;

    virtual TCompactTableSchemaPtr ProcessSchemaFromAttributes(
        TCompactTableSchemaPtr& tableSchema,
        TMasterTableSchemaId schemaId,
        const TCompactTableSchemaPtr& tableSchemaFromConstrainedSchema,
        bool dynamic,
        bool chaos,
        NCypressClient::TVersionedNodeId nodeId) = 0;

    virtual NTableClient::TColumnStableNameToConstraintMap ProcessConstraintsFromAttributes(
        const NTableClient::TTableSchema& schema,
        std::optional<NTableClient::TConstrainedTableSchema> constrainedSchema,
        std::optional<NTableClient::TColumnNameToConstraintMap> constraints) = 0;

    // Secondary index management.
    struct TSecondaryIndexParameters
    {
        ESecondaryIndexKind Kind;
        TTableId TableId;
        TTableId IndexTableId;
        std::optional<std::string> Predicate;
        std::optional<NTabletClient::TUnfoldedColumns> UnfoldedColumns;
        NTableClient::TTableSchemaPtr EvaluatedColumnsSchema;
    };

    virtual TSecondaryIndex* ValidateAndCreateSecondaryIndex(
        NObjectClient::TObjectId hintId,
        NYTree::IAttributeDictionary* attributes) = 0;
    virtual TSecondaryIndexParameters GetAndRemoveSecondaryIndexParameters(
        NYTree::IAttributeDictionary* attributes) = 0;
    virtual std::pair<TTableNode*, TTableNode*> ValidateSecondaryIndexCreationAndGetTables(
        ESecondaryIndexKind kind,
        TTableId tableId,
        TTableId indexTableId,
        const std::optional<std::string>& predicate,
        const std::optional<NTabletClient::TUnfoldedColumns>& unfoldedColumns,
        const NTableClient::TTableSchemaPtr& evaluatedColumnsSchema,
        bool skipIsAlreadyIndexCheck = false) = 0;
    virtual TSecondaryIndex* CreateRawSecondaryIndexObject(TSecondaryIndexId hintId) = 0;
    virtual TSecondaryIndex* CreateSecondaryIndex(
        NObjectClient::TObjectId hintId,
        ESecondaryIndexKind kind,
        TTableNode* table,
        TTableNode* indexTable,
        TTableId indexTableId,
        std::optional<std::string> predicate,
        std::optional<NTabletClient::TUnfoldedColumns> unfoldedColumns,
        NTableClient::TTableSchemaPtr evaluatedColumnsSchema) noexcept = 0;

    // Table collocation management.
    virtual TTableCollocation* CreateTableCollocation(
        NObjectClient::TObjectId hintId,
        ETableCollocationType type,
        THashSet<TTableNodeRawPtr> collocatedTables) = 0;
    virtual void ZombifyTableCollocation(TTableCollocation* collocation) = 0;
    virtual void AddTableToCollocation(TTableNode* table, TTableCollocation* collocation) = 0;
    virtual void RemoveTableFromCollocation(TTableNode* table, TTableCollocation* collocation) = 0;
    virtual TTableCollocation* GetTableCollocationOrThrow(TTableCollocationId id) const = 0;

    // Queue agent object management.
    virtual const THashSet<TTableNodeRawPtr>& GetQueues() const = 0;
    virtual void RegisterQueue(TTableNode* node) = 0;
    virtual void UnregisterQueue(TTableNode* node) = 0;

    virtual const THashSet<TTableNodeRawPtr>& GetQueueConsumers() const = 0;
    virtual void RegisterQueueConsumer(TTableNode* node) = 0;
    virtual void UnregisterQueueConsumer(TTableNode* node) = 0;

    virtual const THashSet<TTableNodeRawPtr>& GetQueueProducers() const = 0;
    virtual void RegisterQueueProducer(TTableNode* node) = 0;
    virtual void UnregisterQueueProducer(TTableNode* node) = 0;

    virtual TFuture<NYson::TYsonString> GetQueueAgentObjectRevisionsAsync() const = 0;

    virtual void UpdateReplicationCollocationOptions(
        TTableCollocation* collocation,
        NTabletClient::TReplicationCollocationOptionsPtr options) = 0;

    DECLARE_INTERFACE_SIGNAL(void(NTabletServer::TTableCollocationData), ReplicationCollocationCreated);
    DECLARE_INTERFACE_SIGNAL(void(NTableClient::TTableCollocationId), ReplicationCollocationDestroyed);
};

DEFINE_REFCOUNTED_TYPE(ITableManager)

////////////////////////////////////////////////////////////////////////////////

ITableManagerPtr CreateTableManager(NCellMaster::TBootstrap* bootstrap);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableServer
