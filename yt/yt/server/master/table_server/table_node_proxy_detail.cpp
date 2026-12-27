#include "table_node_proxy_detail.h"

#include "config.h"
#include "helpers.h"
#include "master_table_schema.h"
#include "mount_config_attributes.h"
#include "private.h"
#include "replicated_table_node.h"
#include "secondary_index.h"
#include "table_collocation.h"
#include "table_manager.h"
#include "table_node.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>

#include <yt/yt/server/master/chaos_server/helpers.h>

#include <yt/yt/server/master/chunk_server/chunk.h>
#include <yt/yt/server/master/chunk_server/chunk_list.h>
#include <yt/yt/server/master/chunk_server/chunk_visitor.h>
#include <yt/yt/server/master/chunk_server/helpers.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>

#include <yt/yt/server/master/node_tracker_server/node_directory_builder.h>

#include <yt/yt/server/master/object_server/object_manager.h>

#include <yt/yt/server/master/security_server/access_log.h>
#include <yt/yt/server/master/security_server/security_manager.h>

#include <yt/yt/server/master/tablet_server/backup_manager.h>
#include <yt/yt/server/master/tablet_server/chaos_helpers.h>
#include <yt/yt/server/master/tablet_server/config.h>
#include <yt/yt/server/master/tablet_server/mount_config_storage.h>
#include <yt/yt/server/master/tablet_server/tablet.h>
#include <yt/yt/server/master/tablet_server/tablet_cell.h>
#include <yt/yt/server/master/tablet_server/table_replica.h>
#include <yt/yt/server/master/tablet_server/tablet_manager.h>
#include <yt/yt/server/master/tablet_server/hunk_storage_node.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/server/lib/tablet_node/config.h>
#include <yt/yt/server/lib/tablet_node/table_settings.h>

#include <yt/yt/server/lib/tablet_server/replicated_table_tracker.h>

#include <yt/yt/server/lib/tablet_balancer/config.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/tablet_client/backup.h>
#include <yt/yt/ytlib/tablet_client/config.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <yt/yt/library/heavy_schema_validation/schema_validation.h>

#include <yt/yt/library/query/secondary_index/schema.h>

#include <yt/yt/client/chaos_client/helpers.h>
#include <yt/yt/client/chaos_client/replication_card.h>
#include <yt/yt/client/chaos_client/replication_card_serialization.h>

#include <yt/yt/client/chunk_client/read_limit.h>

#include <yt/yt/client/transaction_client/helpers.h>
#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/client/table_client/constrained_schema.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/helpers.h>

#include <yt/yt/core/misc/serialize.h>

#include <yt/yt/core/ypath/token.h>

#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/tree_builder.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/yson/async_consumer.h>

namespace NYT::NTableServer {

using namespace NApi;
using namespace NChaosClient;
using namespace NChaosServer;
using namespace NChunkClient;
using namespace NChunkServer;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NCypressServer;
using namespace NHydra;
using namespace NNodeTrackerServer;
using namespace NObjectClient;
using namespace NObjectServer;
using namespace NQueryClient;
using namespace NQueueClient;
using namespace NSecurityServer;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTabletNode;
using namespace NTabletServer;
using namespace NTransactionClient;
using namespace NTransactionServer;
using namespace NYson;
using namespace NYTree;
using namespace NServer;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = TableServerLogger;

////////////////////////////////////////////////////////////////////////////////

void TTableNodeProxy::GetBasicAttributes(TGetBasicAttributesContext* context)
{
    if (context->Permission == EPermission::Read) {
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* user = securityManager->GetAuthenticatedUser();
        // We shall take care of reads ourselves.
        TPermissionCheckOptions checkOptions;
        auto* table = GetThisImpl();
        if (context->Columns) {
            checkOptions.Columns = std::move(context->Columns);
        } else if (securityManager->HasColumnarAce(Object_)) {
            // If the object lacks a columnar ACE, column-level permissions
            // are skipped during the permission check.
            const auto& tableManager = Bootstrap_->GetTableManager();
            // TODO(cherepashka): make GetBasicAttributes async YT-25153.
            auto tableSchema = tableManager->GetHeavyTableSchemaSync(table->GetSchema());
            checkOptions.Columns.emplace();
            checkOptions.Columns->reserve(tableSchema->Columns().size());
            for (const auto& columnSchema : tableSchema->Columns()) {
                checkOptions.Columns->push_back(columnSchema.Name());
            }
        }

        auto checkResponse = DoCheckPermission(
            user,
            EPermission::Read,
            checkOptions);

        if (checkResponse.Action == ESecurityAction::Deny) {
            TPermissionCheckTarget target;
            target.ObjectId = Object_->GetId();
            securityManager->LogAndThrowAuthorizationError(
                target,
                user,
                EPermission::Read,
                checkResponse);
        }

        if (checkOptions.Columns) {
            for (const auto& [column, result] : Zip(*checkOptions.Columns, *checkResponse.Columns)) {
                if (result.Action != ESecurityAction::Deny) {
                    continue;
                }
                if (context->OmitInaccessibleColumns) {
                    if (!context->OmittedInaccessibleColumns) {
                        context->OmittedInaccessibleColumns.emplace();
                    }
                    context->OmittedInaccessibleColumns->push_back(column);
                } else {
                    TPermissionCheckTarget target;
                    target.ObjectId = Object_->GetId();
                    target.Column = column;
                    securityManager->LogAndThrowAuthorizationError(
                        target,
                        user,
                        EPermission::Read,
                        result);
                }
            }
        }

        if (checkResponse.RowLevelAcl && !context->OmitInaccessibleRows) {
            // User did not explicitly indicate that he is okay with RLS.
            TPermissionCheckTarget target;
            target.ObjectId = Object_->GetId();
            TPermissionCheckResult result;
            result.Action = ESecurityAction::Deny;
            securityManager->LogAndThrowAuthorizationError(
                target,
                user,
                EPermission::Read,
                result);
        }

        context->RowLevelAcl = checkResponse.RowLevelAcl;

        // No need for an extra check below.
        context->Permission = std::nullopt;
    }

    TBase::GetBasicAttributes(context);
}

void TTableNodeProxy::ListSystemAttributes(std::vector<TAttributeDescriptor>* descriptors)
{
    const auto* table = GetThisImpl();
    const auto* trunkTable = table->GetTrunkNode();
    bool isDynamic = table->IsDynamic();
    bool isSorted = table->IsSorted();
    bool isExternal = table->IsExternal();
    bool isQueue = table->IsQueue();
    bool isQueueConsumer = table->IsQueueConsumer();
    bool isQueueProducer = table->IsQueueProducer();
    bool isNative = table->IsNative();
    bool isReplicated = table->IsReplicated();
    bool isChaosTable = isDynamic && trunkTable->GetReplicationCardId();

    TBase::DoListSystemAttributes(descriptors, /*showTabletAttributes*/ isDynamic);

    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkRowCount));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::RowCount)
        .SetPresent(!isDynamic && !ShouldHideRowCount()));
    // TODO(savrus) remove "unmerged_row_count" in 20.0
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::UnmergedRowCount)
        .SetPresent(isDynamic && isSorted));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::CumulativeDataWeight)
        .SetExternal(isExternal)
        .SetPresent(isDynamic && !isSorted));
    descriptors->push_back(EInternedAttributeKey::Sorted);
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::KeyColumns)
        .SetReplicated(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Schema)
        .SetReplicated(true)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ConstrainedSchema)
        .SetReplicated(true)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Constraints)
        .SetReplicated(true)
        .SetOpaque(true));
    // TODO(cherepashka): Support @constraints_id.
    descriptors->push_back(EInternedAttributeKey::SchemaId);
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::SchemaDuplicateCount));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::SortedBy)
        .SetPresent(isSorted));
    descriptors->push_back(EInternedAttributeKey::Dynamic);
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::LastCommitTimestamp)
        .SetExternal(isExternal)
        .SetPresent(isDynamic && isSorted));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Tablets)
        .SetExternal(isExternal)
        .SetPresent(isDynamic)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::TabletPerformanceCounters)
        .SetExternal(isExternal)
        .SetPresent(isDynamic)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::PivotKeys)
        .SetExternal(isExternal)
        .SetPresent(isDynamic && isSorted)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::RetainedTimestamp)
        .SetExternal(isExternal)
        .SetPresent(isDynamic && isSorted));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::UnflushedTimestamp)
        .SetExternal(isExternal)
        .SetPresent(isDynamic && isSorted));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Atomicity)
        .SetReplicated(true)
        .SetWritable(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::CommitOrdering)
        .SetWritable(true)
        .SetPresent(!isSorted)
        .SetReplicated(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::OptimizeFor)
        .SetReplicated(true)
        .SetWritable(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkFormat)
        .SetPresent(table->TryGetChunkFormat().has_value())
        .SetReplicated(true)
        .SetWritable(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::OptimizeForStatistics)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::SchemaMode));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkWriter)
        .SetCustom(true)
        .SetReplicated(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::UpstreamReplicaId)
        .SetExternal(isExternal)
        .SetPresent(isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ReplicationCardId)
        .SetWritable(true)
        .SetExternal(isExternal)
        .SetPresent(isDynamic && trunkTable->GetReplicationCardId()));

    if (!isReplicated) {
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Era)
            .SetExternal(isExternal)
            .SetPresent(isChaosTable));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::CoordinatorCellIds)
            .SetExternal(isExternal)
            .SetPresent(isChaosTable));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Replicas)
            .SetExternal(isExternal)
            .SetPresent(isChaosTable));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ReplicatedTableOptions)
            .SetExternal(isExternal)
            .SetPresent(isChaosTable));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::CollocatedReplicationCardIds)
            .SetExternal(isExternal)
            .SetPresent(isChaosTable)
            .SetOpaque(true));
    }

    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ReplicationProgress)
        .SetExternal(isExternal)
        .SetPresent(isDynamic)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ReplicationLagTimes)
        .SetExternal(isExternal)
        .SetPresent(isDynamic && trunkTable->GetReplicationCardId())
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::TableChunkFormatStatistics)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HunkReferenceStatistics)
        .SetExternal(isExternal)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HunkStatistics)
        .SetExternal(isExternal && isDynamic)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::EnableTabletBalancer)
        .SetWritable(true)
        .SetRemovable(true)
        .SetReplicated(true)
        .SetPresent(static_cast<bool>(table->GetEnableTabletBalancer())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::DisableTabletBalancer)
        .SetWritable(true)
        .SetRemovable(true)
        .SetReplicated(true)
        .SetPresent(static_cast<bool>(table->GetEnableTabletBalancer())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::MinTabletSize)
        .SetWritable(true)
        .SetRemovable(true)
        .SetReplicated(true)
        .SetPresent(static_cast<bool>(table->GetMinTabletSize())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::MaxTabletSize)
        .SetWritable(true)
        .SetRemovable(true)
        .SetReplicated(true)
        .SetPresent(static_cast<bool>(table->GetMaxTabletSize())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::DesiredTabletSize)
        .SetWritable(true)
        .SetRemovable(true)
        .SetReplicated(true)
        .SetPresent(static_cast<bool>(table->GetDesiredTabletSize())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::DesiredTabletCount)
        .SetWritable(true)
        .SetRemovable(true)
        .SetReplicated(true)
        .SetPresent(static_cast<bool>(table->GetDesiredTabletCount())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ForcedCompactionRevision)
        .SetWritable(true)
        .SetRemovable(true)
        .SetReplicated(true)
        .SetPresent(static_cast<bool>(table->GetForcedCompactionRevision())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ForcedStoreCompactionRevision)
        .SetWritable(true)
        .SetRemovable(true)
        .SetReplicated(true)
        .SetPresent(static_cast<bool>(table->GetForcedStoreCompactionRevision())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ForcedHunkCompactionRevision)
        .SetWritable(true)
        .SetRemovable(true)
        .SetReplicated(true)
        .SetPresent(static_cast<bool>(table->GetForcedHunkCompactionRevision())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ForcedChunkViewCompactionRevision)
        .SetWritable(true)
        .SetRemovable(true)
        .SetReplicated(true)
        .SetPresent(static_cast<bool>(table->GetForcedChunkViewCompactionRevision())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::FlushLagTime)
        .SetExternal(isExternal)
        .SetPresent(isDynamic && isSorted));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::TabletBalancerConfig)
        .SetWritable(true)
        .SetReplicated(true)
        .SetPresent(isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::BoundaryKeys)
        .SetExternal(isExternal)
        .SetOpaque(true)
        .SetPresent(isSorted && !isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::EnableDynamicStoreRead)
        .SetWritable(true)
        .SetRemovable(true)
        .SetExternal(isExternal)
        .SetPresent(isDynamic || trunkTable->GetEnableDynamicStoreRead().has_value()));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::PreloadState)
        .SetExternal(isExternal)
        .SetPresent(isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ProfilingMode)
        .SetWritable(true)
        .SetReplicated(true)
        .SetRemovable(true)
        .SetPresent(static_cast<bool>(table->GetProfilingMode())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ProfilingTag)
        .SetWritable(true)
        .SetReplicated(true)
        .SetRemovable(true)
        .SetPresent(static_cast<bool>(table->GetProfilingTag())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::EnableDetailedProfiling)
        .SetWritable(true)
        .SetReplicated(true)
        .SetPresent(isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::SerializationType)
        .SetWritable(true)
        .SetReplicated(true)
        .SetPresent(isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ReplicationCollocationId)
        .SetPresent((isReplicated && trunkTable->GetReplicationCollocation()) || isChaosTable)
        .SetExternal(isExternal && isChaosTable)
        .SetWritable(isReplicated)
        .SetRemovable(isReplicated)
        .SetReplicated(isReplicated));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ReplicationCollocationTablePaths)
        .SetPresent(isReplicated && trunkTable->GetReplicationCollocation())
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::BackupState)
        .SetExternal(isExternal)
        .SetPresent(isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::BackupCheckpointTimestamp)
        .SetExternal(isExternal)
        .SetPresent(isDynamic && table->GetBackupState() == ETableBackupState::BackupCompleted));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::TabletBackupState)
        .SetExternal(isExternal)
        .SetPresent(isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::BackupError)
        .SetExternal(isExternal)
        .SetPresent(isDynamic && !trunkTable->BackupError().IsOK()));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::EnableConsistentChunkReplicaPlacement)
        .SetWritable(true)
        .SetReplicated(true)
        .SetPresent(isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::DataWeight)
        .SetPresent(table->HasDataWeight()));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::QueueAgentStage)
        .SetWritable(true)
        .SetRemovable(true)
        .SetPresent(isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::QueueStatus)
        .SetPresent(isQueue)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::QueuePartitions)
        .SetPresent(isQueue)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::TreatAsQueueConsumer)
        .SetWritable(true)
        .SetPresent(isDynamic && isSorted));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::QueueConsumerStatus)
        .SetPresent(isQueueConsumer)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::QueueConsumerPartitions)
        .SetPresent(isQueueConsumer)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::VitalQueueConsumer)
        .SetWritable(true)
        .SetPresent(isQueueConsumer));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::TreatAsQueueProducer)
        .SetWritable(true)
        .SetPresent(isDynamic && isSorted));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::QueueProducerStatus)
        .SetPresent(isQueueProducer)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::QueueProducerPartitions)
        .SetPresent(isQueueProducer)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::MountConfig)
        .SetWritable(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::EffectiveMountConfig)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HunkStorageId)
        .SetWritable(true)
        .SetReplicated(true)
        .SetRemovable(true)
        .SetPresent(isDynamic));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::AssignedMountConfigExperiments)
        .SetPresent(isDynamic)
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::SecondaryIndices)
        .SetPresent(isDynamic && !table->SecondaryIndices().empty() && isNative));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::IndexTo)
        .SetPresent(isDynamic && table->GetIndexTo() && isNative));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::CustomRuntimeData)
        .SetWritable(true)
        .SetRemovable(true)
        .SetOpaque(true)
        .SetPresent(static_cast<bool>(table->CustomRuntimeData())));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HasRowLevelAce)
        .SetPresent(isNative)
        .SetOpaque(true));
}

bool TTableNodeProxy::GetBuiltinAttribute(TInternedAttributeKey key, IYsonConsumer* consumer)
{
    const auto* table = GetThisImpl();
    const auto* trunkTable = table->GetTrunkNode();
    auto statistics = table->ComputeTotalStatistics();
    bool isDynamic = table->IsDynamic();
    bool isSorted = table->IsSorted();
    bool isExternal = table->IsExternal();
    bool isNative = table->IsNative();
    bool isQueueConsumer = table->IsQueueConsumer();

    const auto& tabletManager = Bootstrap_->GetTabletManager();
    const auto& timestampProvider = Bootstrap_->GetTimestampProvider();
    const auto& chunkManager = Bootstrap_->GetChunkManager();

    switch (key) {
        case EInternedAttributeKey::DataWeight: {
            if (!table->HasDataWeight()) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(statistics.DataWeight);
            return true;
        }

        case EInternedAttributeKey::ChunkRowCount:
            BuildYsonFluently(consumer)
                .Value(statistics.RowCount);
            return true;

        case EInternedAttributeKey::RowCount:
            if (isDynamic || ShouldHideRowCount()) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(statistics.RowCount);
            return true;

        case EInternedAttributeKey::UnmergedRowCount:
            if (!isDynamic || !isSorted) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(statistics.RowCount);
            return true;

        case EInternedAttributeKey::CumulativeDataWeight: {
            if (!isDynamic || isSorted || isExternal) {
                break;
            }

            const auto* table = GetThisImpl();
            const auto* chunkList = table->GetChunkList();
            const auto& chunkListStatistics = chunkList->Statistics();

            BuildYsonFluently(consumer)
                .Value(chunkListStatistics.LogicalDataWeight + chunkListStatistics.LogicalHunkDataWeight);

            return true;
        }

        case EInternedAttributeKey::Sorted:
            BuildYsonFluently(consumer)
                .Value(table->GetSchema()->AsCompactTableSchema()->IsSorted());
            return true;

        case EInternedAttributeKey::KeyColumns:
            BuildYsonFluently(consumer)
                .Value(table->GetSchema()->AsCompactTableSchema()->GetKeyColumns());
            return true;

        case EInternedAttributeKey::SchemaId: {
            auto schema = table->GetSchema();
            BuildYsonFluently(consumer)
                .Value(schema->GetId());
            return true;
        }

        case EInternedAttributeKey::SchemaDuplicateCount: {
            auto schema = table->GetSchema();
            BuildYsonFluently(consumer)
                .Value(schema->GetObjectRefCounter());
            return true;
        }

        case EInternedAttributeKey::SchemaMode:
            BuildYsonFluently(consumer)
                .Value(table->GetSchemaMode());
            return true;

        case EInternedAttributeKey::SortedBy:
            if (!isSorted) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(table->GetSchema()->AsCompactTableSchema()->GetKeyColumns());
            return true;

        case EInternedAttributeKey::Dynamic:
            BuildYsonFluently(consumer)
                .Value(trunkTable->IsDynamic());
            return true;

        case EInternedAttributeKey::LastCommitTimestamp:
            if (!isDynamic || !isSorted || isExternal) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(trunkTable->GetLastCommitTimestamp());
            return true;

        case EInternedAttributeKey::TabletPerformanceCounters:
            if (!isDynamic || isExternal) {
                break;
            }
            BuildYsonFluently(consumer)
                .DoListFor(trunkTable->Tablets(), [&] (TFluentList fluent, TTabletBase* tabletBase) {
                    auto* tablet = tabletBase->As<TTablet>();
                    fluent
                        .Item().BeginMap()
                            .Item("tablet_id").Value(tablet->GetId())
                            .Item("performance_counters").Value(tablet->PerformanceCounters())
                        .EndMap();
                });
            return true;

        case EInternedAttributeKey::Tablets: {
            if (!isDynamic || isExternal) {
                break;
            }
            auto addPerfCounters = Bootstrap_->GetConfigManager()->GetConfig()
                ->TabletManager->AddPerfCountersToTabletsAttribute;
            BuildYsonFluently(consumer)
                .DoListFor(trunkTable->Tablets(), [&] (TFluentList fluent, TTabletBase* tabletBase) {
                    auto* tablet = tabletBase->As<TTablet>();
                    auto* cell = tablet->GetCell();
                    auto* node = tabletManager->FindTabletLeaderNode(tablet);
                    fluent
                        .Item().BeginMap()
                            .Item("index").Value(tablet->GetIndex())
                            .DoIf(addPerfCounters, [&] (TFluentMap fluent) {
                                fluent
                                    .Item("performance_counters").Value(tablet->PerformanceCounters());
                            })
                            .DoIf(table->IsSorted(), [&] (TFluentMap fluent) {
                                fluent
                                    .Item("pivot_key").Value(tablet->GetPivotKey());
                            })
                            .DoIf(!table->IsPhysicallySorted(), [&] (TFluentMap fluent) {
                                const auto* chunkList = tablet->GetChunkList();
                                fluent
                                    .Item("trimmed_row_count").Value(tablet->GetTrimmedRowCount())
                                    .Item("flushed_row_count").Value(chunkList->Statistics().LogicalRowCount);
                            })
                            .Item("state").Value(tablet->GetState())
                            .Item("last_commit_timestamp").Value(tablet->NodeStatistics().last_commit_timestamp())
                            .Item("statistics").Value(New<TSerializableTabletStatistics>(
                                tablet->GetTabletStatistics(),
                                chunkManager))
                            .Item("tablet_id").Value(tablet->GetId())
                            .DoIf(cell, [&] (TFluentMap fluent) {
                                fluent.Item("cell_id").Value(cell->GetId());
                            })
                            .DoIf(node, [&] (TFluentMap fluent) {
                                fluent.Item("cell_leader_address").Value(node->GetDefaultAddress());
                            })
                            .DoIf(cell, [&] (TFluentMap fluent) {
                                fluent.Item("mount_time").Value(tablet->Servant().GetMountTime());
                            })
                            .DoIf(cell, [&] (TFluentMap fluent) {
                                fluent.Item("mount_revision").Value(tablet->Servant().GetMountRevision());
                            })
                            .DoIf(cell, [&] (TFluentMap fluent) {
                                fluent.Item("logical_mount_revision").Value(tablet->Servant().GetLogicalMountRevision());
                            })
                            .Item("error_count").Value(tablet->GetTabletErrorCount())
                            .Item("replication_error_count").Value(tablet->GetReplicationErrorCount())
                        .EndMap();
                });
            return true;
        }

        case EInternedAttributeKey::PivotKeys:
            if (!isDynamic || !isSorted || isExternal) {
                break;
            }
            BuildYsonFluently(consumer)
                .DoListFor(trunkTable->Tablets(), [&] (TFluentList fluent, TTabletBase* tablet) {
                    fluent
                        .Item().Value(tablet->As<TTablet>()->GetPivotKey());
                });
            return true;

        case EInternedAttributeKey::RetainedTimestamp:
            if (!isDynamic || !isSorted || isExternal) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(table->GetCurrentRetainedTimestamp());
            return true;

        case EInternedAttributeKey::UnflushedTimestamp:
            if (!isDynamic || !isSorted || isExternal) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(table->GetCurrentUnflushedTimestamp(timestampProvider->GetLatestTimestamp()));
            return true;

        case EInternedAttributeKey::Atomicity:
            BuildYsonFluently(consumer)
                .Value(trunkTable->GetAtomicity());
            return true;

        case EInternedAttributeKey::CommitOrdering:
            BuildYsonFluently(consumer)
                .Value(trunkTable->GetCommitOrdering());
            return true;

        case EInternedAttributeKey::OptimizeFor:
            BuildYsonFluently(consumer)
                .Value(table->GetOptimizeFor());
            return true;

        case EInternedAttributeKey::ChunkFormat:
            if (auto optionalChunkFormat = table->TryGetChunkFormat()) {
                BuildYsonFluently(consumer)
                    .Value(*optionalChunkFormat);
                return true;
            }
            break;

        case EInternedAttributeKey::HunkErasureCodec:
            BuildYsonFluently(consumer)
                .Value(table->GetHunkErasureCodec());
            return true;

        case EInternedAttributeKey::UpstreamReplicaId:
            if (!isDynamic) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(trunkTable->GetUpstreamReplicaId());
            return true;

        case EInternedAttributeKey::ReplicationCardId:
            if (!isDynamic || !trunkTable->GetReplicationCardId()) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(trunkTable->GetReplicationCardId());
            return true;

        case EInternedAttributeKey::ReplicationProgress:
            if (!isDynamic || isExternal) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(GatherReplicationProgress(trunkTable));
            return true;

        case EInternedAttributeKey::EnableTabletBalancer:
            if (!static_cast<bool>(trunkTable->GetEnableTabletBalancer())) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*trunkTable->GetEnableTabletBalancer());
            return true;

        case EInternedAttributeKey::DisableTabletBalancer:
            if (!static_cast<bool>(trunkTable->GetEnableTabletBalancer())) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(!*trunkTable->GetEnableTabletBalancer());
            return true;

        case EInternedAttributeKey::MinTabletSize:
            if (!static_cast<bool>(trunkTable->GetMinTabletSize())) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*trunkTable->GetMinTabletSize());
            return true;

        case EInternedAttributeKey::MaxTabletSize:
            if (!static_cast<bool>(trunkTable->GetMaxTabletSize())) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*trunkTable->GetMaxTabletSize());
            return true;

        case EInternedAttributeKey::DesiredTabletSize:
            if (!static_cast<bool>(trunkTable->GetDesiredTabletSize())) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*trunkTable->GetDesiredTabletSize());
            return true;

        case EInternedAttributeKey::DesiredTabletCount:
            if (!static_cast<bool>(trunkTable->GetDesiredTabletCount())) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*trunkTable->GetDesiredTabletCount());
            return true;

        case EInternedAttributeKey::ForcedCompactionRevision:
            if (!trunkTable->GetForcedCompactionRevision()) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*trunkTable->GetForcedCompactionRevision());
            return true;

        case EInternedAttributeKey::ForcedStoreCompactionRevision:
            if (!trunkTable->GetForcedStoreCompactionRevision()) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*trunkTable->GetForcedStoreCompactionRevision());
            return true;

        case EInternedAttributeKey::ForcedHunkCompactionRevision:
            if (!trunkTable->GetForcedHunkCompactionRevision()) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*trunkTable->GetForcedHunkCompactionRevision());
            return true;

        case EInternedAttributeKey::ForcedChunkViewCompactionRevision:
            if (!trunkTable->GetForcedChunkViewCompactionRevision()) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*trunkTable->GetForcedChunkViewCompactionRevision());
            return true;

        case EInternedAttributeKey::FlushLagTime: {
            if (!isSorted || !isDynamic || isExternal) {
                break;
            }
            auto unflushedTimestamp = table->GetCurrentUnflushedTimestamp(
                timestampProvider->GetLatestTimestamp());
            auto lastCommitTimestamp = trunkTable->GetLastCommitTimestamp();

            // NB: Proper order is not guaranteed.
            auto duration = TDuration::Zero();
            if (unflushedTimestamp <= lastCommitTimestamp) {
                duration = NTransactionClient::TimestampDiffToDuration(
                    unflushedTimestamp,
                    lastCommitTimestamp)
                    .second;
            }

            BuildYsonFluently(consumer)
                .Value(duration);
            return true;
        }

        case EInternedAttributeKey::TabletBalancerConfig:
            if (!isDynamic) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(trunkTable->TabletBalancerConfig());
            return true;

        case EInternedAttributeKey::BoundaryKeys: {
            if (!isSorted || isDynamic || isExternal) {
                break;
            }

            const auto* table = GetThisImpl();
            const auto* chunkList = table->GetChunkList();

            BuildYsonFluently(consumer)
                .BeginMap()
                    .DoIf(!IsEmpty(chunkList), [&] (TFluentMap fluent) {
                        fluent
                            .Item("min_key").Value(GetMinKeyOrThrow(chunkList))
                            .Item("max_key").Value(GetMaxKeyOrThrow(chunkList));
                    })
                .EndMap();

            return true;
        }

        case EInternedAttributeKey::EnableDynamicStoreRead:
            if (isExternal) {
                break;
            }

            if (isDynamic) {
                bool value;

                if (auto explicitValue = trunkTable->GetEnableDynamicStoreRead()) {
                    value = *explicitValue;
                } else if (trunkTable->GetTabletState() == NTabletClient::ETabletState::Unmounted) {
                    value = Bootstrap_->GetConfigManager()->GetConfig()
                        ->TabletManager->EnableDynamicStoreReadByDefault;
                } else {
                    value = trunkTable->GetMountedWithEnabledDynamicStoreRead();
                }

                BuildYsonFluently(consumer)
                    .Value(value);
                return true;
            } else {
                auto explicitValue = trunkTable->GetEnableDynamicStoreRead();
                if (explicitValue) {
                    BuildYsonFluently(consumer)
                        .Value(*explicitValue);
                    return true;
                }

                break;
            }

        case EInternedAttributeKey::PreloadState: {
            if (!isDynamic || isExternal) {
                break;
            }

            auto statistics = trunkTable->GetTabletStatistics();

            EStorePreloadState preloadState;

            if (statistics.PreloadFailedStoreCount > 0) {
                preloadState = EStorePreloadState::Failed;
            } else if (statistics.PreloadPendingStoreCount > 0) {
                preloadState = EStorePreloadState::Running;
            } else {
                preloadState = EStorePreloadState::Complete;
            }

            BuildYsonFluently(consumer)
                .Value(preloadState);

            return true;
        }

        case EInternedAttributeKey::ProfilingMode:
            if (!table->GetProfilingMode()) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*table->GetProfilingMode());
            return true;

        case EInternedAttributeKey::ProfilingTag:
            if (!table->GetProfilingTag()) {
                break;
            }
            BuildYsonFluently(consumer)
                .Value(*table->GetProfilingTag());
            return true;

        case EInternedAttributeKey::EnableDetailedProfiling:
            if (!isDynamic) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(table->GetEnableDetailedProfiling());
            return true;

        case EInternedAttributeKey::SerializationType:
            if (!isDynamic) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(table->GetSerializationType());
            return true;

        case EInternedAttributeKey::ReplicationCollocationTablePaths: {
            if (!isDynamic || !table->IsReplicated() || !trunkTable->GetReplicationCollocation()) {
                break;
            }

            const auto& cypressManager = Bootstrap_->GetCypressManager();
            auto collocation = trunkTable->GetReplicationCollocation();

            BuildYsonFluently(consumer)
                .DoListFor(collocation->Tables(), [&] (TFluentList fluent, TTableNode* table) {
                    if (!IsObjectAlive(table)) {
                        return;
                    }
                    fluent
                        .Item().Value(cypressManager->GetNodePath(table, nullptr));
                });

            return true;
        }

        case EInternedAttributeKey::ReplicationCollocationId: {
            if (!isDynamic || !table->IsReplicated() || !trunkTable->GetReplicationCollocation()) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(trunkTable->GetReplicationCollocation()->GetId());

            return true;
        }

        case EInternedAttributeKey::BackupState:
            if (!isDynamic || isExternal) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(trunkTable->GetBackupState());
            return true;

        case EInternedAttributeKey::BackupCheckpointTimestamp:
            if (!isDynamic || isExternal || table->GetBackupState() != ETableBackupState::BackupCompleted) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(table->GetBackupCheckpointTimestamp());
            return true;

        case EInternedAttributeKey::TabletBackupState:
            if (!isDynamic || isExternal) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(trunkTable->GetAggregatedTabletBackupState());
            return true;

        case EInternedAttributeKey::BackupError:
            if (!isDynamic || isExternal || trunkTable->BackupError().IsOK()) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(trunkTable->BackupError());
            return true;

        case EInternedAttributeKey::EnableConsistentChunkReplicaPlacement:
            if (!isDynamic) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(table->GetEnableConsistentChunkReplicaPlacement());
            return true;

        case EInternedAttributeKey::QueueAgentStage:
            if (!isDynamic) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(GetEffectiveQueueAgentStage(Bootstrap_, table->GetQueueAgentStage()));
            return true;

        case EInternedAttributeKey::TreatAsQueueConsumer:
            if (!isDynamic || !isSorted) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(table->GetTreatAsQueueConsumer());
            return true;

        case EInternedAttributeKey::VitalQueueConsumer:
            if (!isQueueConsumer) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(table->GetIsVitalConsumer());
            return true;

        case EInternedAttributeKey::TreatAsQueueProducer:
            if (!isDynamic || !isSorted) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(table->GetTreatAsQueueProducer());
            return true;

        case EInternedAttributeKey::MountConfig:
            if (const auto* storage = table->FindMountConfigStorage()) {
                Serialize(storage, consumer);
            } else {
                BuildYsonFluently(consumer)
                    .BeginMap()
                    .EndMap();
            }

            return true;

        case EInternedAttributeKey::EffectiveMountConfig: {
            const auto* storage = table->FindMountConfigStorage();
            auto config = storage
                ? storage->GetEffectiveConfig()
                : New<TCustomTableMountConfig>();
            Serialize(config, consumer);

            return true;
        }

        case EInternedAttributeKey::HunkStorageId: {
            if (!isDynamic) {
                break;
            }

            const auto* hunkStorage = table->GetHunkStorage();
            auto hunkStorageId = hunkStorage ? hunkStorage->GetId() : NullObjectId;
            BuildYsonFluently(consumer)
                .Value(hunkStorageId);

            return true;
        }

        case EInternedAttributeKey::AssignedMountConfigExperiments: {
            if (!table->IsDynamic()) {
                return false;
            }

            const auto& configManager = Bootstrap_->GetConfigManager();
            const auto& experiments = configManager->GetConfig()->TabletManager->TableConfigExperiments;
            NTabletNode::TTableConfigExperiment::TTableDescriptor descriptor{
                .TableId = table->GetId(),
                .TablePath = GetPath(),
                .TabletCellBundle = table->GetTabletCellBundle()->GetName(),
                .InMemoryMode = table->GetInMemoryMode(),
                .Sorted = table->IsSorted(),
                .Replicated = table->IsReplicated(),
            };

            BuildYsonFluently(consumer)
                .DoMapFor(experiments, [&] (auto fluent, const auto& pair) {
                    if (pair.second->Matches(descriptor)) {
                        fluent
                            .Item(pair.first).Value(pair.second);
                    }
                });

            return true;
        }

        case EInternedAttributeKey::SecondaryIndices: {
            if (!table->IsDynamic() || trunkTable->SecondaryIndices().empty() || table->IsForeign()) {
                return false;
            }

            const auto& cypressManager = Bootstrap_->GetCypressManager();
            const auto& tableManager = Bootstrap_->GetTableManager();

            BuildYsonFluently(consumer)
                .DoMapFor(
                    trunkTable->SecondaryIndices(),
                    [&] (auto fluent, TSecondaryIndex* secondaryIndex) {
                        auto* indexTable = tableManager->FindTableNode(secondaryIndex->GetIndexTableId());
                        auto indexPath = indexTable
                            ? cypressManager->GetNodePath(indexTable, GetTransaction())
                            : FromObjectId(secondaryIndex->GetIndexTableId());
                        auto kind = secondaryIndex->GetKind();

                        fluent
                            .Item(ToString(secondaryIndex->GetId()))
                            .BeginMap()
                                .Item("index_path").Value(indexPath)
                                .Item("kind").Value(kind)
                                .Item("table_to_index_correspondence").Value(secondaryIndex->GetTableToIndexCorrespondence())
                                .DoIf(secondaryIndex->Predicate().has_value(), [&] (TFluentMap fluent) {
                                    fluent.Item("predicate").Value(*secondaryIndex->Predicate());
                                })
                                .DoIf(secondaryIndex->UnfoldedColumns().has_value(), [&] (TFluentMap fluent) {
                                    fluent.Item("unfolded_columns").DoMap([&] (TFluentMap fluent) {
                                        fluent
                                            .Item("table_column").Value(secondaryIndex->UnfoldedColumns()->TableColumn)
                                            .Item("index_column").Value(secondaryIndex->UnfoldedColumns()->IndexColumn);
                                    });
                                })
                                .DoIf(secondaryIndex->EvaluatedColumnsSchema().operator bool(), [&] (TFluentMap fluent) {
                                    fluent.Item("evaluated_columns_schema").Value(*secondaryIndex->EvaluatedColumnsSchema());
                                })
                            .EndMap();
                    });

            return true;
        }

        case EInternedAttributeKey::IndexTo: {
            if (!table->IsDynamic() || !trunkTable->GetIndexTo() || table->IsForeign()) {
                return false;
            }

            const auto& cypressManager = Bootstrap_->GetCypressManager();
            const auto& tableManager = Bootstrap_->GetTableManager();

            auto secondaryIndex = trunkTable->GetIndexTo();
            auto* indexedTable = tableManager->FindTableNode(secondaryIndex->GetTableId());
            auto tablePath = indexedTable
                ? cypressManager->GetNodePath(indexedTable, GetTransaction())
                : FromObjectId(secondaryIndex->GetTableId());
            auto kind = secondaryIndex->GetKind();

            BuildYsonFluently(consumer)
                .BeginMap()
                    .Item("index_id").Value(secondaryIndex->GetId())
                    .Item("table_path").Value(tablePath)
                    .Item("kind").Value(kind)
                    .Item("table_to_index_correspondence").Value(secondaryIndex->GetTableToIndexCorrespondence())
                    .DoIf(secondaryIndex->Predicate().has_value(), [&] (TFluentMap fluent) {
                        fluent.Item("predicate").Value(*secondaryIndex->Predicate());
                    })
                .EndMap();

            return true;
        }

        case EInternedAttributeKey::CustomRuntimeData:
            if (!table->CustomRuntimeData()) {
                break;
            }

            BuildYsonFluently(consumer)
                .Value(table->CustomRuntimeData());

            return true;

        case EInternedAttributeKey::HasRowLevelAce: {
            if (!isNative) {
                break;
            }

            auto value = Object_->IsSequoia()
                ? SequoiaNodeHasRowLevelAce_
                : Bootstrap_->GetSecurityManager()->HasRowLevelAce(Object_);

            BuildYsonFluently(consumer)
                .Value(value);

            return true;
        }

        case EInternedAttributeKey::HunkReferenceStatistics: {
            if (isExternal) {
                break;
            }

            const auto* table = GetThisImpl();
            const auto* chunkList = table->GetChunkList();
            const auto* hunkChunkList = table->GetHunkChunkList();
            if (!hunkChunkList) {
                break;
            }

            const auto& chunkListStatistics = chunkList->Statistics();
            const auto& hunkChunkListStatistics = hunkChunkList->HunkStatistics();

            BuildYsonFluently(consumer)
                .BeginMap()
                    .Item("hunk_chunk_count").Value(hunkChunkListStatistics.ChunkCount)
                    .Item("local_referenced_data_weight").Value(chunkListStatistics.HunkDataWeight)
                    .Item("local_referenced_data_size").Value(chunkListStatistics.HunkDataSize)
                    .Item("local_referenced_regular_disk_space").Value(chunkListStatistics.HunkRegularDiskSpace)
                    .Item("local_referenced_erasure_disk_space").Value(chunkListStatistics.HunkErasureDiskSpace)
                    .Item("global_referenced_regular_disk_space").Value(hunkChunkListStatistics.ReferencedRegularDiskSpace)
                    .Item("global_referenced_erasure_disk_space").Value(hunkChunkListStatistics.ReferencedErasureDiskSpace)
                    .Item("regular_disk_space").Value(hunkChunkListStatistics.RegularDiskSpace)
                    .Item("erasure_disk_space").Value(hunkChunkListStatistics.ErasureDiskSpace)
                .EndMap();

            return true;
        }

        default:
            break;
    }

    return TBase::DoGetBuiltinAttribute(key, consumer, /*showTabletAttributes*/ isDynamic);
}

TFuture<TYsonString> TTableNodeProxy::GetBuiltinAttributeAsync(TInternedAttributeKey key)
{
    const auto& tableManager = Bootstrap_->GetTableManager();
    auto dynamicConfig = Bootstrap_->GetConfigManager()->GetConfig()->TableManager;

    const auto* table = GetThisImpl();
    auto chunkLists = table->GetChunkLists();
    bool isExternal = table->IsExternal();
    bool isQueue = table->IsQueue();
    bool isQueueConsumer = table->IsQueueConsumer();
    bool isQueueProducer = table->IsQueueProducer();
    auto replicationCardId = table->GetReplicationCardId();

    switch (key) {
        case EInternedAttributeKey::Era:
        case EInternedAttributeKey::CoordinatorCellIds:
        case EInternedAttributeKey::Replicas:
        case EInternedAttributeKey::ReplicationCollocationId:
        case EInternedAttributeKey::ReplicatedTableOptions:
        case EInternedAttributeKey::CollocatedReplicationCardIds:
            if (!table->IsDynamic() || !replicationCardId) {
                break;
            }

            return GetReplicationCardAttribute(
                Bootstrap_->GetClusterConnection(),
                replicationCardId,
                key);

        case EInternedAttributeKey::TableChunkFormatStatistics:
            if (isExternal) {
                break;
            }
            return ComputeChunkStatistics(
                Bootstrap_,
                chunkLists,
                [] (const TChunk* chunk) -> std::optional<EChunkFormat> {
                    if (chunk->GetChunkType() != EChunkType::Table) {
                        return std::nullopt;
                    }
                    return chunk->GetChunkFormat();
                },
                SerializeChunkFormatAsTableChunkFormat);

        case EInternedAttributeKey::OptimizeForStatistics: {
            if (isExternal) {
                break;
            }

            return ComputeChunkStatistics(
                Bootstrap_,
                chunkLists,
                [] (const TChunk* chunk) -> std::optional<EOptimizeFor> {
                    if (chunk->GetChunkType() != EChunkType::Table) {
                        return std::nullopt;
                    }
                    return OptimizeForFromFormat(chunk->GetChunkFormat());
                });
        }

        // NB: The attribute is obsolete; use HunkReferenceStatistics instead.
        // The visitor counts shared hunk chunks once per occurrence in the chunk tree.
        case EInternedAttributeKey::HunkStatistics: {
            if (isExternal) {
                break;
            }
            if (!table->IsDynamic()) {
                break;
            }
            return ComputeHunkStatistics(Bootstrap_, chunkLists);
        }

        case EInternedAttributeKey::Schema: {
            const auto& tableManager = Bootstrap_->GetTableManager();
            return tableManager->GetYsonTableSchemaAsync(table->GetSchema());
        }

        case EInternedAttributeKey::ConstrainedSchema: {
            if (table->GetConstraints().empty()) {
                return tableManager->GetYsonTableSchemaAsync(table->GetSchema());
            }
            return tableManager->GetHeavyTableSchemaAsync(table->GetSchema()->AsCompactTableSchema())
                .Apply(BIND([columnToConstraint = table->GetConstraints(), dynamicConfig = std::move(dynamicConfig)] (const TErrorOr<TTableSchemaPtr>& heavySchemaOrError) {
                    auto tableSchema = heavySchemaOrError.ValueOrThrow();
                    TConstrainedTableSchema schema(*tableSchema, columnToConstraint, dynamicConfig->ColumnToConstraintLogLimit);
                    return ConvertToYsonString(schema);
                }));
        }

        case EInternedAttributeKey::Constraints: {
            if (table->GetConstraints().empty()) {
                return MakeFuture(ConvertToYsonString(TColumnNameToConstraintMap()));
            }
            return tableManager->GetHeavyTableSchemaAsync(table->GetSchema()->AsCompactTableSchema())
                .Apply(BIND([columnToConstraint = table->GetConstraints(), dynamicConfig = std::move(dynamicConfig)] (const TErrorOr<TTableSchemaPtr>& heavySchemaOrError) {
                    auto tableSchema = heavySchemaOrError.ValueOrThrow();
                    return ConvertToYsonString(MakeColumnNameToConstraintMap(*tableSchema, columnToConstraint, dynamicConfig->ColumnToConstraintLogLimit));
                }));
        }

        case EInternedAttributeKey::QueueStatus:
        case EInternedAttributeKey::QueuePartitions: {
            if (!isQueue) {
                break;
            }
            return GetQueueAgentAttributeAsync(Bootstrap_, table->GetQueueAgentStage(), GetPath(), key);
        }

        case EInternedAttributeKey::QueueConsumerStatus:
        case EInternedAttributeKey::QueueConsumerPartitions: {
            if (!isQueueConsumer) {
                break;
            }
            return GetQueueAgentAttributeAsync(Bootstrap_, table->GetQueueAgentStage(), GetPath(), key);
        }

        case EInternedAttributeKey::QueueProducerStatus:
        case EInternedAttributeKey::QueueProducerPartitions: {
            if (!isQueueProducer) {
                break;
            }
            return GetQueueAgentAttributeAsync(Bootstrap_, table->GetQueueAgentStage(), GetPath(), key);
        }

        case EInternedAttributeKey::ReplicationLagTimes: {
            if (isExternal) {
                break;
            }

            return GetReplicationLagTimesAsync(*table, Bootstrap_->GetClusterConnection());
        }

        default:
            break;
    }

    return TBase::GetBuiltinAttributeAsync(key);
}

bool TTableNodeProxy::RemoveBuiltinAttribute(TInternedAttributeKey key)
{
    switch (key) {
        case EInternedAttributeKey::EnableTabletBalancer: {
            ValidateNoTransaction();
            auto* lockedTable = LockThisImpl();
            lockedTable->SetEnableTabletBalancer(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::DisableTabletBalancer: {
            ValidateNoTransaction();
            auto* lockedTable = LockThisImpl();
            lockedTable->SetEnableTabletBalancer(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::MinTabletSize: {
            ValidateNoTransaction();
            auto* lockedTable = LockThisImpl();
            lockedTable->SetMinTabletSize(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::MaxTabletSize: {
            ValidateNoTransaction();
            auto* lockedTable = LockThisImpl();
            lockedTable->SetMaxTabletSize(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::DesiredTabletSize: {
            ValidateNoTransaction();
            auto* lockedTable = LockThisImpl();
            lockedTable->SetDesiredTabletSize(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::DesiredTabletCount: {
            ValidateNoTransaction();
            auto* lockedTable = LockThisImpl();
            lockedTable->SetDesiredTabletCount(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::ForcedCompactionRevision: {
            ValidateNoTransaction();
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetForcedCompactionRevision(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::ForcedStoreCompactionRevision: {
            ValidateNoTransaction();
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetForcedStoreCompactionRevision(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::ForcedHunkCompactionRevision: {
            ValidateNoTransaction();
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetForcedHunkCompactionRevision(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::ForcedChunkViewCompactionRevision: {
            ValidateNoTransaction();
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetForcedChunkViewCompactionRevision(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::EnableDynamicStoreRead: {
            ValidateNoTransaction();
            auto* lockedTable = LockThisImpl();
            if (lockedTable->IsPhysicallyLog() && !lockedTable->IsReplicated()) {
                THROW_ERROR_EXCEPTION("Dynamic store read is not supported for table type %Qlv",
                    lockedTable->GetType());
            }
            if (lockedTable->IsDynamic()) {
                lockedTable->ValidateAllTabletsUnmounted("Cannot change dynamic stores readability");
                lockedTable->ValidateNotBackup("Cannot change dynamic stores readability");
            }

            lockedTable->SetEnableDynamicStoreRead(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::ProfilingMode: {
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetProfilingMode(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::ProfilingTag: {
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetProfilingTag(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::ReplicationCollocationId: {
            ValidateNoTransaction();

            const auto& cypressManager = Bootstrap_->GetCypressManager();

            auto* lockedTable = LockThisImpl();
            if (auto collocation = lockedTable->GetReplicationCollocation()) {
                YT_VERIFY(lockedTable->IsDynamic() && lockedTable->IsReplicated());
                const auto& tableManager = Bootstrap_->GetTableManager();

                if (lockedTable->GetIndexTo()) {
                    THROW_ERROR_EXCEPTION("Cannot remove table %v from collocation due to it being a secondary index",
                        cypressManager->GetNodePath(lockedTable, nullptr));
                } else if (!lockedTable->SecondaryIndices().empty()) {
                    THROW_ERROR_EXCEPTION("Cannot remove table %v from collocation due to it having a secondary index",
                        cypressManager->GetNodePath(lockedTable, nullptr));
                }

                tableManager->RemoveTableFromCollocation(
                    lockedTable,
                    collocation);
            }

            return true;
        }

        case EInternedAttributeKey::HunkStorageId: {
            auto* lockedTable = LockThisImpl();
            lockedTable->ValidateAllTabletsUnmounted("Cannot remove hunk storage");
            lockedTable->ResetHunkStorage();
            return true;
        }

        case EInternedAttributeKey::QueueAgentStage: {
            ValidateNoTransaction();
            auto* lockedTable = LockThisImpl();
            lockedTable->SetQueueAgentStage(std::nullopt);
            return true;
        }

        case EInternedAttributeKey::CustomRuntimeData: {
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            lockedTable->MutableCustomRuntimeData() = {};

            Bootstrap_->GetTabletManager()->SetCustomRuntimeData(lockedTable, {});

            return true;
        }

        default:
            break;
    }

    return TBase::RemoveBuiltinAttribute(key);
}

bool TTableNodeProxy::SetBuiltinAttribute(TInternedAttributeKey key, const TYsonString& value, bool force)
{
    auto* table = GetThisImpl();

    const auto& hydraManager = Bootstrap_->GetHydraFacade()->GetHydraManager();
    const auto& tableManager = Bootstrap_->GetTableManager();
    auto revision = hydraManager->GetAutomatonVersion().GetLogicalRevision();

    switch (key) {
        case EInternedAttributeKey::Atomicity: {
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            lockedTable->ValidateAllTabletsUnmounted("Cannot change table atomicity mode");

            auto atomicity = ConvertTo<NTransactionClient::EAtomicity>(value);
            if (table->IsPhysicallyLog() && atomicity != NTransactionClient::EAtomicity::Full) {
                THROW_ERROR_EXCEPTION("Table of type %Qlv only support %Qlv atomicity, cannot set it to %Qlv",
                    table->GetType(),
                    NTransactionClient::EAtomicity::Full,
                    atomicity);
            }
            lockedTable->SetAtomicity(atomicity);

            return true;
        }

        case EInternedAttributeKey::CommitOrdering: {
            if (table->IsSorted()) {
                break;
            }
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            lockedTable->ValidateAllTabletsUnmounted("Cannot change table commit ordering mode");

            auto ordering = ConvertTo<NTransactionClient::ECommitOrdering>(value);
            if (table->IsPhysicallyLog() && ordering != NTransactionClient::ECommitOrdering::Strong) {
                THROW_ERROR_EXCEPTION("Table of type %Qlv only support %Qlv commit ordering, cannot set it to %Qlv",
                    table->GetType(),
                    NTransactionClient::ECommitOrdering::Strong,
                    ordering);
            }

            lockedTable->SetCommitOrdering(ordering);

            return true;
        }

        case EInternedAttributeKey::OptimizeFor: {
            ValidatePermission(EPermissionCheckScope::This, EPermission::Write);

            const auto& uninternedKey = key.Unintern();
            auto* lockedTable = LockThisImpl(TLockRequest::MakeSharedAttribute(uninternedKey));
            lockedTable->SetOptimizeFor(ConvertTo<EOptimizeFor>(value));
            lockedTable->OnRemountNeeded();

            return true;
        }

        case EInternedAttributeKey::ChunkFormat: {
            ValidatePermission(EPermissionCheckScope::This, EPermission::Write);

            const auto& uninternedKey = key.Unintern();
            auto* lockedTable = LockThisImpl(TLockRequest::MakeSharedAttribute(uninternedKey));
            auto chunkFormat = ConvertTo<EChunkFormat>(value);
            ValidateTableChunkFormat(chunkFormat);
            lockedTable->SetChunkFormat(chunkFormat);

            return true;
        }

        case EInternedAttributeKey::HunkErasureCodec: {
            ValidatePermission(EPermissionCheckScope::This, EPermission::Write);

            auto codecId = ConvertTo<NErasure::ECodec>(value);
            if (codecId != NErasure::ECodec::None) {
                auto* codec = NErasure::GetCodecOrThrow(codecId);
                if (!codec->GetParams().Bytewise) {
                    THROW_ERROR_EXCEPTION("%Qlv codec is not suitable for erasure hunks",
                        codecId);
                }
            }

            const auto& uninternedKey = key.Unintern();
            auto* lockedTable = LockThisImpl(TLockRequest::MakeSharedAttribute(uninternedKey));
            lockedTable->SetHunkErasureCodec(codecId);
            lockedTable->OnRemountNeeded();

            return true;
        }

        case EInternedAttributeKey::EnableTabletBalancer: {
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            lockedTable->SetEnableTabletBalancer(ConvertTo<bool>(value));
            return true;
        }

        case EInternedAttributeKey::DisableTabletBalancer: {
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            lockedTable->SetEnableTabletBalancer(!ConvertTo<bool>(value));
            return true;
        }

        case EInternedAttributeKey::MinTabletSize: {
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            lockedTable->SetMinTabletSize(ConvertTo<i64>(value));
            return true;
        }

        case EInternedAttributeKey::MaxTabletSize: {
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            lockedTable->SetMaxTabletSize(ConvertTo<i64>(value));
            return true;
        }

        case EInternedAttributeKey::DesiredTabletSize: {
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            lockedTable->SetDesiredTabletSize(ConvertTo<i64>(value));
            return true;
        }

        case EInternedAttributeKey::DesiredTabletCount: {
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            lockedTable->SetDesiredTabletCount(ConvertTo<int>(value));
            return true;
        }

        case EInternedAttributeKey::ForcedCompactionRevision: {
            ValidateNoTransaction();
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetForcedCompactionRevision(revision);
            lockedTable->OnRemountNeeded();
            return true;
        }

        case EInternedAttributeKey::ForcedStoreCompactionRevision: {
            ValidateNoTransaction();
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetForcedStoreCompactionRevision(revision);
            lockedTable->OnRemountNeeded();
            return true;
        }

        case EInternedAttributeKey::ForcedHunkCompactionRevision: {
            ValidateNoTransaction();
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetForcedHunkCompactionRevision(revision);
            lockedTable->OnRemountNeeded();
            return true;
        }

        case EInternedAttributeKey::ForcedChunkViewCompactionRevision: {
            ValidateNoTransaction();
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetForcedChunkViewCompactionRevision(revision);
            lockedTable->OnRemountNeeded();
            return true;
        }

        case EInternedAttributeKey::TabletBalancerConfig: {
            if (!table->IsDynamic()) {
                break;
            }
            ValidateNoTransaction();

            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->MutableTabletBalancerConfig() = ConvertTo<NTabletBalancer::TMasterTableTabletBalancerConfigPtr>(value);
            return true;
        }

        case EInternedAttributeKey::EnableDynamicStoreRead: {
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            if (lockedTable->IsPhysicallyLog() && !lockedTable->IsReplicated()) {
                THROW_ERROR_EXCEPTION("Dynamic store read is not supported for table type %Qlv",
                    lockedTable->GetType());
            }
            if (lockedTable->IsDynamic()) {
                lockedTable->ValidateAllTabletsUnmounted("Cannot change dynamic stores readability");
                lockedTable->ValidateNotBackup("Cannot change dynamic stores readability");
            }

            lockedTable->SetEnableDynamicStoreRead(ConvertTo<bool>(value));
            return true;
        }

        case EInternedAttributeKey::ProfilingMode: {
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetProfilingMode(ConvertTo<EDynamicTableProfilingMode>(value));
            lockedTable->OnRemountNeeded();
            return true;
        }

        case EInternedAttributeKey::ProfilingTag: {
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetProfilingTag(ConvertTo<std::string>(value));
            lockedTable->OnRemountNeeded();
            return true;
        }

        case EInternedAttributeKey::EnableDetailedProfiling: {
            if (!table->IsDynamic()) {
                break;
            }

            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->SetEnableDetailedProfiling(ConvertTo<bool>(value));
            lockedTable->OnRemountNeeded();
            return true;
        }

        case EInternedAttributeKey::SerializationType: {
            if (!table->IsDynamic()) {
                break;
            }

            ValidateNoTransaction();

            auto serializationType = ConvertTo<ETabletTransactionSerializationType>(value);

            if (serializationType == ETabletTransactionSerializationType::PerRow &&
                !table->IsSorted())
            {
                THROW_ERROR_EXCEPTION("Serialization type %Qlv is supported only for sorted dynamic tables",
                    serializationType);
            }

            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            lockedTable->ValidateAllTabletsUnmounted(Format("Cannot change serialization type to %Qlv",
                serializationType));
            lockedTable->SetSerializationType(serializationType);
            return true;
        }

        case EInternedAttributeKey::ReplicationCollocationId: {
            ValidateNoTransaction();

            auto collocationId = ConvertTo<TTableCollocationId>(value);

            auto* lockedTable = LockThisImpl();
            if (!lockedTable->IsDynamic() || !lockedTable->IsReplicated()) {
                break;
            }

            if (!Bootstrap_->GetConfigManager()->GetConfig()->TabletManager->ReplicateTableCollocations) {
                auto primaryCellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
                if (primaryCellTag != table->GetNativeCellTag()) {
                    // TODO(akozhikhov): Support portals with collocation.
                    THROW_ERROR_EXCEPTION("Unexpected native cell tag for table %v: found %v, expected %v",
                        table->GetId(),
                        table->GetNativeCellTag(),
                        primaryCellTag);
                }

                if (!Bootstrap_->GetMulticellManager()->IsPrimaryMaster()) {
                    return true;
                }
            }

            const auto& tableManager = Bootstrap_->GetTableManager();
            auto* collocation = tableManager->GetTableCollocationOrThrow(collocationId);
            tableManager->AddTableToCollocation(
                lockedTable,
                collocation);
            return true;
        }

        case EInternedAttributeKey::EnableConsistentChunkReplicaPlacement: {
            ValidateNoTransaction();

            if (!table->IsDynamic()) {
                break;
            }

            auto* lockedTable = LockThisImpl();
            lockedTable->SetEnableConsistentChunkReplicaPlacement(ConvertTo<bool>(value));
            lockedTable->OnRemountNeeded();
            return true;
        }

        case EInternedAttributeKey::QueueAgentStage: {
            ValidateNoTransaction();

            if (!table->IsDynamic()) {
                break;
            }

            auto* lockedTable = LockThisImpl();
            lockedTable->SetQueueAgentStage(ConvertTo<std::string>(value));

            SetModified(EModificationType::Attributes);

            return true;
        }

        case EInternedAttributeKey::TreatAsQueueConsumer: {
            ValidateNoTransaction();

            if (!table->IsDynamic() || !table->IsSorted()) {
                break;
            }

            auto* lockedTable = LockThisImpl();
            auto isQueueConsumerObjectBefore = lockedTable->IsTrackedQueueConsumerObject();
            lockedTable->SetTreatAsQueueConsumer(ConvertTo<bool>(value));
            auto isQueueConsumerObjectAfter = lockedTable->IsTrackedQueueConsumerObject();

            if (isQueueConsumerObjectAfter != isQueueConsumerObjectBefore) {
                if (isQueueConsumerObjectAfter) {
                    tableManager->RegisterQueueConsumer(table);
                } else {
                    tableManager->UnregisterQueueConsumer(table);
                }
            }

            SetModified(EModificationType::Attributes);

            return true;
        }

        case EInternedAttributeKey::VitalQueueConsumer: {
            ValidateNoTransaction();

            if (!table->IsQueueConsumer()) {
                break;
            }

            auto* lockedTable = LockThisImpl();
            lockedTable->SetIsVitalConsumer(ConvertTo<bool>(value));

            SetModified(EModificationType::Attributes);

            return true;
        }

        case EInternedAttributeKey::TreatAsQueueProducer: {
            ValidateNoTransaction();

            if (!table->IsDynamic() || !table->IsSorted()) {
                break;
            }

            auto* lockedTable = LockThisImpl();
            auto isQueueProducerObjectBefore = lockedTable->IsTrackedQueueProducerObject();
            lockedTable->SetTreatAsQueueProducer(ConvertTo<bool>(value));
            auto isQueueProducerObjectAfter = lockedTable->IsTrackedQueueProducerObject();

            if (isQueueProducerObjectAfter != isQueueProducerObjectBefore) {
                if (isQueueProducerObjectAfter) {
                    tableManager->RegisterQueueProducer(table);
                } else {
                    tableManager->UnregisterQueueProducer(table);
                }
            }

            SetModified(EModificationType::Attributes);

            return true;
        }

        case EInternedAttributeKey::MountConfig: {
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            auto* lockedTable = LockThisImpl(lockRequest);
            auto* storage = lockedTable->GetMutableMountConfigStorage();
            storage->SetSelf(value);
            lockedTable->OnRemountNeeded();

            return true;
        }

        case EInternedAttributeKey::HunkStorageId: {
            auto* lockedTable = LockThisImpl();

            const auto& objectManager = Bootstrap_->GetObjectManager();
            auto objectId = ConvertTo<TObjectId>(value);
            auto* object = objectManager->GetObjectOrThrow(objectId);

            lockedTable->ValidateAllTabletsUnmounted("Cannot reset hunk storage");
            lockedTable->ValidateAndSetHunkStorage(object);

            return true;
        }

        case EInternedAttributeKey::CustomRuntimeData: {
            ValidateNoTransaction();

            auto* lockedTable = LockThisImpl();
            lockedTable->MutableCustomRuntimeData() = value;

            Bootstrap_->GetTabletManager()->SetCustomRuntimeData(lockedTable, value);

            return true;
        }

        default:
            break;
    }

    return TBase::SetBuiltinAttribute(key, value, force);
}

void TTableNodeProxy::ValidateCustomAttributeUpdate(
    TStringBuf key,
    const TYsonString& newValue)
{
    auto internedKey = TInternedAttributeKey::Lookup(key);

    switch (internedKey) {
        case EInternedAttributeKey::ChunkWriter:
            ConvertTo<NTabletNode::TTabletStoreWriterConfigPtr>(newValue);
            return;

        case EInternedAttributeKey::HunkChunkWriter:
            ConvertTo<NTabletNode::TTabletHunkWriterConfigPtr>(newValue);
            return;

        case EInternedAttributeKey::ChunkReader:
            ConvertTo<NTabletNode::TTabletStoreReaderConfigPtr>(newValue);
            return;

        case EInternedAttributeKey::HunkChunkReader:
            ConvertTo<NTabletNode::TTabletHunkReaderConfigPtr>(newValue);
            return;

        default:
            break;
    }

    TBase::ValidateCustomAttributeUpdate(key, newValue);
}

void TTableNodeProxy::ValidateReadLimit(const NChunkClient::NProto::TReadLimit& readLimit) const
{
    auto* table = GetThisImpl();
    if ((readLimit.has_key_bound_prefix() || readLimit.has_legacy_key()) && !table->IsSorted()) {
        THROW_ERROR_EXCEPTION("Key selectors are not supported for unsorted tables");
    }
    if (readLimit.has_tablet_index()) {
        if (!table->IsDynamic() || table->IsSorted()) {
            THROW_ERROR_EXCEPTION("Tablet index selectors are only supported for ordered dynamic tables");
        }
    }
    if (table->IsDynamic() && !table->IsSorted()) {
        if (readLimit.has_row_index() && !readLimit.has_tablet_index()) {
            THROW_ERROR_EXCEPTION("In ordered dynamic tables row index selector can only be specified when tablet index selector is also specified");
        }
    }
    if (readLimit.has_row_index() && table->IsDynamic() && table->IsSorted()) {
        THROW_ERROR_EXCEPTION("Row index selectors are not supported for sorted dynamic tables");
    }
    if (readLimit.has_offset()) {
        THROW_ERROR_EXCEPTION("Offset selectors are not supported for tables");
    }
}

TComparator TTableNodeProxy::GetComparator() const
{
    auto schema = GetThisImpl()->GetSchema();
    return schema->AsCompactTableSchema()->ToComparator();
}

bool TTableNodeProxy::DoInvoke(const IYPathServiceContextPtr& context)
{
    DISPATCH_YPATH_SERVICE_METHOD(ReshardAutomatic);
    DISPATCH_YPATH_SERVICE_METHOD(GetMountInfo);
    DISPATCH_YPATH_SERVICE_METHOD(Alter);
    DISPATCH_YPATH_SERVICE_METHOD(LockDynamicTable);
    DISPATCH_YPATH_SERVICE_METHOD(CheckDynamicTableLock);
    DISPATCH_YPATH_SERVICE_METHOD(StartBackup);
    DISPATCH_YPATH_SERVICE_METHOD(StartRestore);
    DISPATCH_YPATH_SERVICE_METHOD(CheckBackup);
    DISPATCH_YPATH_SERVICE_METHOD(FinishBackup);
    DISPATCH_YPATH_SERVICE_METHOD(FinishRestore);
    return TBase::DoInvoke(context);
}

void TTableNodeProxy::ValidateBeginUpload()
{
    TBase::ValidateBeginUpload();
    const auto* table = GetThisImpl();

    if (table->IsDynamic() && !table->GetSchema()->AsCompactTableSchema()->IsSorted()) {
        THROW_ERROR_EXCEPTION("Cannot upload into ordered dynamic table");
    }

    if (table->IsDynamic() && !Bootstrap_->GetConfigManager()->GetConfig()->TabletManager->EnableBulkInsert) {
        THROW_ERROR_EXCEPTION("Bulk insert is disabled");
    }
}

void TTableNodeProxy::ValidateStorageParametersUpdate()
{
    TChunkOwnerNodeProxy::ValidateStorageParametersUpdate();

    const auto* table = GetThisImpl();
    table->ValidateAllTabletsUnmounted("Cannot change storage parameters");
}

void TTableNodeProxy::ValidateLockPossible()
{
    TChunkOwnerNodeProxy::ValidateLockPossible();

    const auto* table = GetThisImpl();
    table->ValidateTabletStateFixed("Cannot lock table");
}

TTableNode* TTableNodeProxy::GetThisImpl()
{
    return TBase::GetThisImpl<TTableNode>();
}

const TTableNode* TTableNodeProxy::GetThisImpl() const
{
    return TBase::GetThisImpl<TTableNode>();
}

TTableNode* TTableNodeProxy::LockThisImpl(
    const TLockRequest& request,
    bool recursive)
{
    return TBase::LockThisImpl<TTableNode>(request, recursive);
}

template <class TMountConfigAttributeDictionary>
auto TTableNodeProxy::GetMountConfigAttributes(
    auto this_,
    auto& mountConfigAttributesHolder,
    auto baseAttributeProvider)
{
    auto guard = Guard(this_->MountConfigAttributesLock_);
    if (!mountConfigAttributesHolder) {
        const auto& config = this_->Bootstrap_->GetConfigManager()->GetConfig()->TabletManager;
        mountConfigAttributesHolder = New<TMountConfigAttributeDictionary>(
            this_->Bootstrap_,
            this_->GetThisImpl(),
            this_->Transaction_,
            baseAttributeProvider(),
            config->IncludeMountConfigAttributesInUserAttributes);
    }
    return mountConfigAttributesHolder;
}

const IAttributeDictionary& TTableNodeProxy::CustomAttributes() const
{
    return *GetMountConfigAttributes<TImmutableMountConfigAttributeDictionary>(
        this,
        ImmutableMountConfigAttributes_,
        [&] { return &TBase::CustomAttributes(); });
}

IAttributeDictionary* TTableNodeProxy::MutableCustomAttributesOrNull()
{
    return GetMountConfigAttributes<TMutableMountConfigAttributeDictionary>(
        this,
        MutableMountConfigAttributes_,
        [&] { return TBase::MutableCustomAttributesOrNull(); }).Get();
}

void TTableNodeProxy::ValidatePermission(
    NObjectServer::TObject* object,
    NYTree::EPermission permission)
{
    const auto& securityManager = Bootstrap_->GetSecurityManager();
    auto successfulValidationResult = securityManager->ValidatePermission(object, permission);
    // NB: When checking for anything other than read-like permissions, permission checker
    // will not fill #HasRowLevelAce. If we then reuse the proxy for different permission
    // checks (e.g. in overwriting copy) such non-read checks would spoil the cache.
    if (object == Object_ && Any(permission & (EPermission::Read | EPermission::FullRead))) {
        YT_TLOG_ALERT_IF(
            CachedHasRowLevelAce_ && *CachedHasRowLevelAce_ != successfulValidationResult.HasRowLevelAce,
            "Cached row-level ACE presence info differs from the recently computed one")
            .With("CachedHasRowLevelAce", *CachedHasRowLevelAce_)
            .With("NewHasRowLevelAce", successfulValidationResult.HasRowLevelAce);
        CachedHasRowLevelAce_ = successfulValidationResult.HasRowLevelAce;
    }
}

void TTableNodeProxy::RemoveSelf(TReqRemove* request, TRspRemove* response, const TCtxRemovePtr& context)
{
    auto* table = GetThisImpl();
    if (table->GetHunkStorage() && !request->force()) {
        THROW_ERROR_EXCEPTION("Cannot remove table %v that is linked to hunk storage",
            table->GetId());
    }

    TBase::RemoveSelf(request, response, context);
}

bool TTableNodeProxy::ShouldHideRowCount() const
{
    if (Object_->IsSequoia()) {
        return SequoiaNodeHasRowLevelAce_;
    }
    // NB(coteeq): CachedHasRowLevelAce_ may be null if we did not check permissions for the subject.
    // This may happen if the subject is a superuser.
    return CachedHasRowLevelAce_.value_or(false);
}

DEFINE_YPATH_SERVICE_METHOD(TTableNodeProxy, ReshardAutomatic)
{
    DeclareMutating();

    bool keepActions = request->keep_actions();

    context->AnnotateRequest()
        .With("KeepActions", keepActions);

    ValidateNoTransaction();

    auto* trunkTable = GetThisImpl();

    const auto& tabletManager = Bootstrap_->GetTabletManager();
    auto tabletActions = tabletManager->SyncBalanceTablets(trunkTable, keepActions);
    ToProto(response->mutable_tablet_actions(), tabletActions);

    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TTableNodeProxy, GetMountInfo)
{
    DeclareNonMutating();
    SuppressAccessTracking();

    context->AnnotateRequest();

    const auto& dynamicConfig = Bootstrap_->GetConfigManager()->GetConfig()->TableManager;
    if (const auto& delay = dynamicConfig->Testing.GetMountInfoDelay) {
        TDelayedExecutor::WaitForDuration(*delay);
    }

    ValidateNotExternal();
    ValidateNoTransaction();

    const auto* trunkTable = GetThisImpl();

    ToProto(response->mutable_table_id(), trunkTable->GetId());
    response->set_dynamic(trunkTable->IsDynamic());
    ToProto(response->mutable_upstream_replica_id(), trunkTable->GetUpstreamReplicaId());
    ToProto(response->mutable_schema(), trunkTable->GetSchema()->AsCompactTableSchema());
    response->set_enable_detailed_profiling(trunkTable->GetEnableDetailedProfiling());
    response->set_serialization_type(ToProto(trunkTable->GetSerializationType()));
    response->set_commit_ordering(ToProto(trunkTable->GetCommitOrdering()));

    THashSet<TTabletCell*> cells;
    for (auto tabletBase : trunkTable->Tablets()) {
        auto* tablet = tabletBase->As<TTablet>();
        auto* cell = tablet->GetCell();
        auto* protoTablet = response->add_tablets();
        ToProto(protoTablet->mutable_tablet_id(), tablet->GetId());
        protoTablet->set_mount_revision(ToProto(tablet->Servant().GetMountRevision()));
        protoTablet->set_logical_mount_revision(ToProto(tablet->Servant().GetLogicalMountRevision()));
        protoTablet->set_state(ToProto(tablet->GetState()));
        protoTablet->set_in_memory_mode(ToProto(tablet->GetInMemoryMode()));
        ToProto(protoTablet->mutable_pivot_key(), tablet->GetPivotKey());
        if (cell) {
            ToProto(protoTablet->mutable_cell_id(), cell->GetId());
            cells.insert(cell);
        }
    }

    for (const auto* cell : cells) {
        ToProto(response->add_tablet_cells(), cell->GetDescriptor());
    }

    for (auto index : trunkTable->SecondaryIndices()) {
        auto* protoIndexInfo = response->add_indices();
        ToProto(protoIndexInfo->mutable_index_table_id(), index->GetIndexTableId());
        protoIndexInfo->set_index_kind(ToProto(index->GetKind()));
        if (const auto& predicate = index->Predicate()) {
            ToProto(protoIndexInfo->mutable_predicate(), *predicate);
        }
        const auto& unfoldedColumns = index->UnfoldedColumns();
        YT_OPTIONAL_TO_PROTO(protoIndexInfo, unfolded_columns, unfoldedColumns);
        if (unfoldedColumns && unfoldedColumns->IndexColumn == unfoldedColumns->TableColumn) {
            ToProto(protoIndexInfo->mutable_unfolded_column(), unfoldedColumns->IndexColumn);
        }
        protoIndexInfo->set_index_correspondence(ToProto(index->GetTableToIndexCorrespondence()));
        if (const auto& evaluatedColumnsSchema = index->EvaluatedColumnsSchema()) {
            ToProto(protoIndexInfo->mutable_evaluated_columns_schema(), *evaluatedColumnsSchema);
        }
    }

    if (trunkTable->IsReplicated()) {
        const auto* replicatedTable = trunkTable->As<TReplicatedTableNode>();
        for (auto replica : replicatedTable->Replicas()) {
            auto* protoReplica = response->add_replicas();
            ToProto(protoReplica->mutable_replica_id(), replica->GetId());
            protoReplica->set_cluster_name(replica->GetClusterName());
            protoReplica->set_replica_path(replica->GetReplicaPath());
            protoReplica->set_mode(ToProto(replica->GetMode()));
        }
    }

    if (trunkTable->GetReplicationCardId()) {
        ToProto(response->mutable_replication_card_id(), trunkTable->GetReplicationCardId());
    }

    if (auto* hunkStorage = trunkTable->GetHunkStorage()) {
        ToProto(response->mutable_hunk_storage_id(), hunkStorage->GetId());
    }

    context->AnnotateResponse()
        .With("TabletCount", response->tablets_size())
        .With("TabletCellCount", response->tablet_cells_size())
        .With("ReplicaCount", response->replicas_size())
        .With("IndexCount", response->indices_size());

    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TTableNodeProxy, Alter)
{
    DeclareMutating();

    struct TAlterTableOptions
    {
        TCompactTableSchemaPtr Schema;
        // NB: Constants are handled differently in table creation and table schema alter operations due to differences in schema formats representations:
        // When table is created schema is passed as YSON and when table is altered schema is passed as TTableSchemaExt.
        // Addition of constants into TTableSchemaExt is undesirable, because schemas are currently stored as wire TTableSchemaExt
        // on the master's side and it is not acceptable to have constrained schemas there.
        // Therefore on table creation constrained schema validation is performed on the master's side.
        // And on table schema alter it is partially performed on the client.
        std::optional<TColumnNameToConstraintMap> ColumnToConstraint;
        std::optional<bool> Dynamic;
        std::optional<TTableReplicaId> UpstreamReplicaId;
        std::optional<ETableSchemaModification> SchemaModification;
        std::optional<TReplicationProgress> ReplicationProgress;
        std::optional<TTimestamp> ClipTimestamp;
        TObjectId SchemaId;
    } options;

    auto offloadSchemaDestruction = Finally([&] () {
        if (options.Schema) {
            NRpc::TDispatcher::Get()
                ->GetHeavyInvoker()
                ->Invoke(BIND([schema = std::move(options.Schema)] { }));
        }
    });

    if (request->has_schema()) {
        options.Schema = New<TCompactTableSchema>(request->schema());
    }
    if (request->has_constraints()) {
        options.ColumnToConstraint = FromProto<TColumnNameToConstraintMap>(request->constraints());
    }

    if (request->has_dynamic()) {
        options.Dynamic = request->dynamic();
    }
    if (request->has_upstream_replica_id()) {
        options.UpstreamReplicaId = FromProto<TTableReplicaId>(request->upstream_replica_id());
    }
    if (request->has_schema_modification()) {
        options.SchemaModification = FromProto<ETableSchemaModification>(request->schema_modification());
    }
    if (request->has_replication_progress()) {
        options.ReplicationProgress = FromProto<TReplicationProgress>(request->replication_progress());
    }
    if (request->has_schema_id()) {
        options.SchemaId = FromProto<TObjectId>(request->schema_id());
    }
    if (request->has_clip_timestamp()) {
        options.ClipTimestamp = FromProto<TTimestamp>(request->clip_timestamp());
    }

    const auto& config = Bootstrap_->GetConfigManager()->GetConfig();
    const auto& tableManagerConfig = config->TableManager;
    auto maxSchemaMemoryUsageToLog = tableManagerConfig->MaxSchemaMemoryUsageToLog;

    if (options.ColumnToConstraint && !tableManagerConfig->EnableColumnConstraintsForTables) {
        THROW_ERROR_EXCEPTION("Table schema alter of tables with column constraints is prohibited by system administrator");
    }

    const auto& tableManager = Bootstrap_->GetTableManager();
    context->AnnotateRequest()
        .With("Dynamic", options.Dynamic)
        .With("UpstreamReplicaId", options.UpstreamReplicaId)
        .With("SchemaModification", options.SchemaModification)
        .With("ReplicationProgress", options.ReplicationProgress)
        .With("ClipTimestamp", options.ClipTimestamp)
        .With("SchemaId", options.SchemaId)
        .With("SchemaMemoryUsage", options.Schema ? options.Schema->GetMemoryUsage() : 0)
        .With("Schema", MakeTableSchemaTruncatedFormatter(tableManager->GetHeavyTableSchemaSync(options.Schema), maxSchemaMemoryUsageToLog))
        .With("ColumnToConstraint", MakeShrunkFormattableView(options.ColumnToConstraint ? *options.ColumnToConstraint : TColumnNameToConstraintMap(), TDefaultFormatter(), tableManagerConfig->ColumnToConstraintLogLimit));

    const auto& tabletManager = Bootstrap_->GetTabletManager();
    auto* table = LockThisImpl();

    if (options.Dynamic && !config->TabletManager->EnableLegacyDynamicityAlter) {
        if (table->IsNative()) {
            THROW_ERROR_EXCEPTION("Table dynamicity must be altered via the two-phase alter protocol");
        } else {
            YT_TLOG_ALERT("Legacy table alter request received on external cell")
                .With("TableId", table->GetId())
                .With("Dynamic", *options.Dynamic);
        }
    }

    auto dynamic = options.Dynamic.value_or(table->IsDynamic());
    auto schemaReceived = options.SchemaId || options.Schema;

    // If nothing was received on the native cell - nothing will be received on the external.
    if (schemaReceived) {
        tableManager->ValidateTableSchemaCorrespondence(
            table->GetVersionedId(),
            options.Schema,
            options.SchemaId);
    }

    TCompactTableSchemaPtr schema;
    if (options.Schema) {
        schema = options.Schema;
    } else if (options.SchemaId) {
        schema = tableManager->GetMasterTableSchemaOrThrow(options.SchemaId)->AsCompactTableSchema();
    } else {
        schema = table->GetSchema()->AsCompactTableSchema();
    }

    bool isQueueObjectBefore = table->IsTrackedQueueObject();

    // NB: Sorted dynamic tables contain unique keys, set this for user.
    if (dynamic && schemaReceived  && schema->IsSorted() && !schema->IsUniqueKeys()) {
        // COMPAT(h0pless): Change this to YT_VERIFY after schema migration is complete.
        auto heavySchema = tableManager->GetHeavyTableSchemaSync(schema);
        YT_TLOG_ALERT_IF(!schema->IsUniqueKeys() && table->IsForeign(), "Schema doesn't have UniqueKeys set to true on the external cell")
            .With("TableId", table->GetId())
            .With("Schema", heavySchema);

        schema = New<TCompactTableSchema>(heavySchema->ToUniqueKeys());
    }

    const auto& securityManager = Bootstrap_->GetSecurityManager();

    if (table->IsNative()) {
        ValidateAdHocPermission(EPermission::Write);
        switch (config->SecurityManager->AllowAlterWithoutFullRead) {
            case EAllowAlterWithoutFullRead::Allow: {
                break;
            }
            case EAllowAlterWithoutFullRead::Deny: {
                ValidateAdHocPermission(EPermission::FullRead);
                break;
            }
            case EAllowAlterWithoutFullRead::AllowAndAlert: {
                try {
                    ValidateAdHocPermission(EPermission::FullRead);
                } catch (const std::exception& ex) {
                    YT_TLOG_ALERT("User requested to alter table but lacks \"full_read\" permission")
                        .With("TableId", table->GetId())
                        .With("User", securityManager->GetAuthenticatedUser())
                        .With(ex);
                }
                break;
            }
        }

        if (table->GetSchema()->AsCompactTableSchema()->HasNontrivialSchemaModification()) {
            THROW_ERROR_EXCEPTION("Cannot alter table with nontrivial schema modification");
        }

        if (schemaReceived && schema->HasNontrivialSchemaModification()) {
            THROW_ERROR_EXCEPTION("Schema modification cannot be specified as schema attribute");
        }

        if (table->IsPhysicallyLog()) {
            if (schemaReceived && table->GetType() != EObjectType::ReplicatedTable) {
                THROW_ERROR_EXCEPTION("Cannot change schema of a table of type %Qlv",
                    table->GetType());
            }
            if (options.SchemaModification || options.Dynamic) {
                THROW_ERROR_EXCEPTION("Cannot alter table of type %Qlv",
                    table->GetType());
            }
        }

        if (options.Dynamic) {
            ValidateNoTransaction();
        }

        if (schemaReceived && table->IsDynamic()) {
            table->ValidateAllTabletsUnmounted("Cannot change table schema");
        }

        if (options.UpstreamReplicaId) {
            if (!dynamic) {
                THROW_ERROR_EXCEPTION("Upstream replica can only be set for dynamic tables");
            }
            if (table->IsReplicated()) {
                THROW_ERROR_EXCEPTION("Upstream replica cannot be explicitly set for replicated tables");
            }

            table->ValidateAllTabletsUnmounted("Cannot change upstream replica");
        }

        if (options.SchemaModification) {
            if (dynamic) {
                THROW_ERROR_EXCEPTION("Schema modification cannot be applied to a dynamic table");
            }
            if (!table->IsEmpty()) {
                THROW_ERROR_EXCEPTION("Schema modification can only be applied to an empty table");
            }
            if (!schema->IsSorted()) {
                THROW_ERROR_EXCEPTION("Schema modification can only be applied to sorted schema");
            }
            if (!schema->IsStrict()) {
                THROW_ERROR_EXCEPTION("Schema modification can only be applied to strict schema");
            }
        }

        if (options.ReplicationProgress) {
            if (!dynamic) {
                THROW_ERROR_EXCEPTION("Replication progress can only be set for dynamic tables");
            }
            if (table->IsReplicated()) {
                THROW_ERROR_EXCEPTION("Replication progress cannot be set for replicated tables");
            }

            if (!table->GetReplicationCardId() &&
                !(options.UpstreamReplicaId && IsChaosTableReplicaType(TypeFromId(*options.UpstreamReplicaId))))
            {
                THROW_ERROR_EXCEPTION("Replication progress can only be set for tables bound for chaos replication");
            }

            if (!IsValidReplicationProgress(*options.ReplicationProgress)) {
                THROW_ERROR_EXCEPTION("Invalid replication progress");
            }

            if (options.ReplicationProgress->UpperKey < MaxKey() ||
                options.ReplicationProgress->Segments.empty() ||
                options.ReplicationProgress->Segments[0].LowerKey > MinKey())
            {
                THROW_ERROR_EXCEPTION("Replication progress should fully cover key space");
            }

            // Validate replication progress segment keys against table schema.
            if (table->IsSorted()) {
                auto heavySchema = tableManager->GetHeavyTableSchemaSync(schema);
                const auto& upper = options.ReplicationProgress->UpperKey;
                if (upper.GetCount() != 1 || upper[0].Type != EValueType::Max) {
                    THROW_ERROR_EXCEPTION("Invalid replication progress: unexpected upper key %v for sorted table",
                        upper);
                }

                for (const auto& segment : options.ReplicationProgress->Segments) {
                    ValidatePivotKey(segment.LowerKey, *heavySchema, "replication progress");
                }
            } else {
                if (table->IsExternal()) {
                    // We can't get actual tablet count from the secondary cell,
                    // so accept any valid progress and check it again on mount.
                    ValidateOrderedTableReplicationProgress(
                        *options.ReplicationProgress,
                        /*tabletCount*/ std::numeric_limits<int>::max());
                } else {
                    ValidateOrderedTableReplicationProgress(
                        *options.ReplicationProgress,
                        std::ssize(table->Tablets()));
                }
            }

            table->ValidateAllTabletsUnmounted("Cannot change replication progress");
        }

        if (options.ClipTimestamp) {
            if (!dynamic) {
                THROW_ERROR_EXCEPTION("Clip timestamp can only be set for dynamic tables");
            }
            if (table->IsReplicated()) {
                THROW_ERROR_EXCEPTION("Clip timestamp cannot be set for replicated tables");
            }
            if (!table->IsPhysicallySorted()) {
                THROW_ERROR_EXCEPTION("Clip timestamp can only be set to sorted tables");
            }

            table->ValidateAllTabletsUnmounted("Cannot set clip timestamp");
        }

        auto newTableSchema = tableManager->GetHeavyTableSchemaSync(schema);
        auto oldTableSchema = tableManager->GetHeavyTableSchemaSync(table->GetSchema());

        ValidateTableSchemaAlter(
            tableManager,
            config,
            table,
            *oldTableSchema,
            *newTableSchema,
            dynamic);

        if (table->IsDynamic()) {
            if (auto index = table->GetIndexTo()) {
                THROW_ERROR_EXCEPTION_IF(
                    table->IsSequoia(),
                    "Alter of index table %v with secondary index %v is not supported at the moment in Sequoia",
                    table->GetId(),
                    index->GetId());

                auto* indexTableNode = tableManager->GetTableNodeOrThrow(index->GetTableId());
                auto indexTableSchema = tableManager->GetHeavyTableSchemaSync(indexTableNode->GetSchema());
                ValidateIndexSchema(
                    index->GetKind(),
                    *indexTableSchema,
                    *newTableSchema,
                    index->Predicate(),
                    index->EvaluatedColumnsSchema(),
                    index->UnfoldedColumns());
            }

            for (const auto& index : GetValuesSortedByKey(table->SecondaryIndices())) {
                THROW_ERROR_EXCEPTION_IF(
                    table->IsSequoia(),
                    "Alter of indexed table %v with secondary index %v is not supported at the moment in Sequoia",
                    table->GetId(),
                    index->GetId());

                auto* indexTableNode = tableManager->GetTableNodeOrThrow(index->GetIndexTableId());
                auto indexTableSchema = tableManager->GetHeavyTableSchemaSync(indexTableNode->GetSchema());
                ValidateIndexSchema(
                    index->GetKind(),
                    *newTableSchema,
                    *indexTableSchema,
                    index->Predicate(),
                    index->EvaluatedColumnsSchema(),
                    index->UnfoldedColumns());
            }
        }

        if (options.Dynamic) {
            if (*options.Dynamic) {
                tabletManager->ValidateMakeTableDynamic(table);
            } else {
                tabletManager->ValidateMakeTableStatic(table);
            }
        }

        std::optional<TColumnStableNameToConstraintMap> effectiveConstraints;
        if (options.ColumnToConstraint) {
            effectiveConstraints = MakeColumnStableNameToConstraintMap(
                *newTableSchema,
                std::move(*options.ColumnToConstraint),
                config->TableManager->ColumnToConstraintLogLimit);
        }
        ValidateConstrainedTableSchemaAlter(
            *oldTableSchema,
            *newTableSchema,
            table->GetConstraints(),
            effectiveConstraints ? *effectiveConstraints : table->GetConstraints(),
            table->IsEmpty());

        if (effectiveConstraints) {
            table->SetConstraints(std::move(*effectiveConstraints));
        }
    }

    YT_LOG_ACCESS(
        context,
        GetId(),
        GetPath(),
        Transaction_);

    TMasterTableSchema* resultingSchema = nullptr;
    if (options.SchemaModification) {
        YT_TLOG_ALERT_IF(table->IsForeign(), "Alter request with schema modification present was received by an external cell")
            .With("TableId", table->GetId());
        auto heavySchema = tableManager->GetHeavyTableSchemaSync(schema);
        schema = New<TCompactTableSchema>(heavySchema->ToModifiedSchema(*options.SchemaModification));
    }

    if (schemaReceived || options.SchemaModification) {
        auto setCorrespondingTableSchema = [] (
            TTableNode* table,
            TCompactTableSchemaPtr schema,
            const TAlterTableOptions& options,
            const auto& tableManager)
        {
            if (table->IsNative()) {
                return tableManager->GetOrCreateNativeMasterTableSchema(std::move(schema), table);
            }

            YT_VERIFY(!options.Schema);
            auto* existingSchema = tableManager->GetMasterTableSchema(options.SchemaId);
            tableManager->SetTableSchema(table, existingSchema);
            return existingSchema;
        };

        resultingSchema = setCorrespondingTableSchema(table, std::move(schema), options, tableManager);

        table->SetSchemaMode(ETableSchemaMode::Strong);
    }

    if (options.Dynamic) {
        if (*options.Dynamic) {
            tabletManager->MakeTableDynamic(table);
        } else {
            tabletManager->MakeTableStatic(table);
        }
    }

    if (options.UpstreamReplicaId) {
        table->SetUpstreamReplicaId(*options.UpstreamReplicaId);
    }

    if (options.ReplicationProgress) {
        ScatterReplicationProgress(table, *options.ReplicationProgress);
    }

    if (options.ClipTimestamp) {
        tabletManager->SetTableClipTimestamp(table, *options.ClipTimestamp);
    }

    if (table->IsExternal()) {
        auto replicationRequest = TTableYPathProxy::Alter(FromObjectId(GetId()));
        if (request->has_dynamic()) {
            replicationRequest->set_dynamic(request->dynamic());
        }
        if (request->has_upstream_replica_id()) {
            replicationRequest->mutable_upstream_replica_id()->CopyFrom(request->upstream_replica_id());
        }
        if (request->has_replication_progress()) {
            replicationRequest->mutable_replication_progress()->CopyFrom(request->replication_progress());
        }
        if (request->has_clip_timestamp()) {
            replicationRequest->set_clip_timestamp(request->clip_timestamp());
        }

        auto externalCellTag = table->GetExternalCellTag();
        if (resultingSchema) {
            auto schemaId = table->GetSchema()->GetId();
            ToProto(replicationRequest->mutable_schema_id(), schemaId);
        }

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        TCellTagSet cellTag = {externalCellTag};
        auto* transaction = GetTransaction();
        auto externalizedTransactionId = transactionManager->ExternalizeTransaction(transaction, cellTag);
        SetTransactionId(replicationRequest, externalizedTransactionId);

        multicellManager->PostToMasters(replicationRequest, cellTag);
    }

    bool isQueueObjectAfter = table->IsTrackedQueueObject();
    if (isQueueObjectAfter != isQueueObjectBefore) {
        if (isQueueObjectAfter) {
            tableManager->RegisterQueue(table);
        } else {
            tableManager->UnregisterQueue(table);
        }
    }

    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TTableNodeProxy, LockDynamicTable)
{
    DeclareMutating();
    ValidateTransaction();

    auto timestamp = FromProto<NTransactionClient::TTimestamp>(request->timestamp());

    context->AnnotateRequest()
        .With("Timestamp", timestamp);

    const auto& tabletManager = Bootstrap_->GetTabletManager();
    tabletManager->LockDynamicTable(
        GetThisImpl()->GetTrunkNode(),
        GetTransaction(),
        timestamp);

    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TTableNodeProxy, CheckDynamicTableLock)
{
    ValidateTransaction();

    context->AnnotateRequest();

    const auto& tabletManager = Bootstrap_->GetTabletManager();
    tabletManager->CheckDynamicTableLock(
        GetThisImpl()->GetTrunkNode(),
        GetTransaction(),
        response);

    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TTableNodeProxy, StartBackup)
{
    DeclareMutating();
    ValidateTransaction();

    auto timestamp = FromProto<NTransactionClient::TTimestamp>(request->timestamp());
    auto backupMode = FromProto<EBackupMode>(request->backup_mode());

    auto upstreamReplicaId = request->has_upstream_replica_id()
        ? FromProto<TTableReplicaId>(request->upstream_replica_id())
        : TTableReplicaId{};
    auto clockClusterTag = request->has_clock_cluster_tag()
        ? std::optional(FromProto<TClusterTag>(request->clock_cluster_tag()))
        : std::nullopt;

    auto replicaDescriptors = FromProto<std::vector<TTableReplicaBackupDescriptor>>(
        request->replicas());

    context->AnnotateRequest()
        .With("Timestamp", timestamp)
        .With("BackupMode", backupMode)
        .With("ClockClusterTag", clockClusterTag);

    const auto& backupManager = Bootstrap_->GetBackupManager();
    backupManager->StartBackup(
        GetThisImpl()->GetTrunkNode(),
        timestamp,
        GetTransaction(),
        backupMode,
        upstreamReplicaId,
        clockClusterTag,
        std::move(replicaDescriptors));

    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TTableNodeProxy, StartRestore)
{
    DeclareMutating();
    ValidateTransaction();

    auto replicaDescriptors = FromProto<std::vector<TTableReplicaBackupDescriptor>>(
        request->replicas());

    context->AnnotateRequest();

    const auto& backupManager = Bootstrap_->GetBackupManager();
    backupManager->StartRestore(
        GetThisImpl()->GetTrunkNode(),
        GetTransaction(),
        std::move(replicaDescriptors));

    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TTableNodeProxy, CheckBackup)
{
    ValidateTransaction();

    context->AnnotateRequest();

    const auto& backupManager = Bootstrap_->GetBackupManager();
    backupManager->CheckBackup(
        GetThisImpl()->GetTrunkNode(),
        response);

    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TTableNodeProxy, FinishBackup)
{
    ValidateTransaction();

    context->AnnotateRequest();

    const auto& backupManager = Bootstrap_->GetBackupManager();
    context->ReplyFrom(backupManager->FinishBackup(GetThisImpl()));
}

DEFINE_YPATH_SERVICE_METHOD(TTableNodeProxy, FinishRestore)
{
    ValidateTransaction();

    context->AnnotateRequest();

    const auto& backupManager = Bootstrap_->GetBackupManager();
    context->ReplyFrom(backupManager->FinishRestore(GetThisImpl()));
}

////////////////////////////////////////////////////////////////////////////////

void TReplicatedTableNodeProxy::ListSystemAttributes(std::vector<TAttributeDescriptor>* descriptors)
{
    TTableNodeProxy::ListSystemAttributes(descriptors);

    const auto* table = GetThisImpl();

    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Replicas)
        .SetExternal(table->IsExternal())
        .SetOpaque(true));
    descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ReplicatedTableOptions)
        .SetReplicated(true)
        .SetWritable(true));
}

bool TReplicatedTableNodeProxy::GetBuiltinAttribute(TInternedAttributeKey key, IYsonConsumer* consumer)
{
    const auto* table = TBase::GetThisImpl<TReplicatedTableNode>();
    const auto& timestampProvider = Bootstrap_->GetTimestampProvider();
    auto isExternal = table->IsExternal();

    switch (key) {
        case EInternedAttributeKey::Replicas: {
            if (isExternal) {
                break;
            }

            const auto& objectManager = Bootstrap_->GetObjectManager();
            BuildYsonFluently(consumer)
                .DoMapFor(table->Replicas(), [&] (TFluentMap fluent, TTableReplica* replica) {
                    auto replicaProxy = objectManager->GetProxy(replica);
                    fluent
                        .Item(ToString(replica->GetId()))
                        .BeginMap()
                            .Item("cluster_name").Value(replica->GetClusterName())
                            .Item("replica_path").Value(replica->GetReplicaPath())
                            .Item("state").Value(replica->GetState())
                            .Item("mode").Value(replica->GetMode())
                            .Item("replication_lag_time").Value(replica->ComputeReplicationLagTime(
                                timestampProvider->GetLatestTimestamp()))
                            .Item("error_count").Value(replica->GetErrorCount())
                            .Item("replicated_table_tracker_enabled").Value(replica->GetEnableReplicatedTableTracker())
                        .EndMap();
                });
            return true;
        }

        case EInternedAttributeKey::ReplicatedTableOptions: {
            BuildYsonFluently(consumer)
                .Value(table->GetReplicatedTableOptions());
            return true;
        }

        default:
            break;
    }

    return TTableNodeProxy::GetBuiltinAttribute(key, consumer);
}

bool TReplicatedTableNodeProxy::SetBuiltinAttribute(TInternedAttributeKey key, const TYsonString& value, bool force)
{
    auto* table = TBase::GetThisImpl<TReplicatedTableNode>();

    switch (key) {
        case EInternedAttributeKey::ReplicatedTableOptions: {
            auto options = ConvertTo<TReplicatedTableOptionsPtr>(value);
            table->SetReplicatedTableOptions(options);
            Bootstrap_->GetTabletManager()->GetReplicatedTableCreatedSignal()->Fire(TReplicatedTableData{
                .Id = table->GetTrunkNode()->GetId(),
                .Options = options,
            });
            return true;
        }

        default:
            break;
    }

    return TTableNodeProxy::SetBuiltinAttribute(key, value, force);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableServer
