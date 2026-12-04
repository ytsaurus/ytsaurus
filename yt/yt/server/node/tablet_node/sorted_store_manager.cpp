#include "sorted_store_manager.h"

#include "config.h"
#include "in_memory_manager.h"
#include "private.h"
#include "serialize.h"
#include "sorted_chunk_store.h"
#include "sorted_dynamic_store.h"
#include "store_flusher.h"
#include "structured_logger.h"
#include "tablet.h"
#include "tablet_profiling.h"
#include "versioned_chunk_meta_manager.h"
#include "write_commands.h"

#include <yt/yt/server/lib/hydra/mutation_context.h>

#include <yt/yt/server/lib/tablet_node/proto/tablet_manager.pb.h>
#include <yt/yt/server/lib/tablet_node/config.h>

#include <yt/yt/ytlib/chunk_client/chunk_writer.h>
#include <yt/yt/ytlib/chunk_client/confirming_writer.h>
#include <yt/yt/ytlib/chunk_client/deferred_chunk_meta.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>
#include <yt/yt/ytlib/chunk_client/chunk_replica_cache.h>

#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/hunks.h>
#include <yt/yt/ytlib/table_client/versioned_chunk_writer.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/library/row_merger/versioned_row_merger.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/unversioned_reader.h>
#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/client/table_client/versioned_reader.h>
#include <yt/yt/client/table_client/versioned_row.h>
#include <yt/yt/client/table_client/versioned_writer.h>

#include <yt/yt/client/table_client/wire_protocol.h>
#include <yt/yt_proto/yt/client/table_chunk_format/proto/wire_protocol.pb.h>

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/concurrency/periodic_yielder.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/finally.h>

#include <library/cpp/yt/misc/range_helpers.h>

#include <util/generic/cast.h>

#include <ranges>

namespace NYT::NTabletNode {

using namespace NConcurrency;
using namespace NYTree;
using namespace NApi;
using namespace NChunkClient;
using namespace NChunkClient::NProto;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NTabletClient;
using namespace NTabletClient::NProto;
using namespace NObjectClient;
using namespace NNodeTrackerClient;
using namespace NTabletNode::NProto;
using namespace NHydra;

using NTableClient::TLegacyKey;
using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

static constexpr i64 CriticalUnleashedStoreCount = 20;

////////////////////////////////////////////////////////////////////////////////

struct THunkScratchBufferTag
{ };

struct TMergeRowsOnFlushBufferTag
{ };

struct TMergeRowsOnFlushTag
{ };

////////////////////////////////////////////////////////////////////////////////

TSortedStoreManager::TSortedStoreManager(
    TTabletManagerConfigPtr config,
    TTablet* tablet,
    ITabletContext* tabletContext,
    NHydra::IHydraManagerPtr hydraManager,
    IInMemoryManagerPtr inMemoryManager,
    NNative::IClientPtr client)
    : TStoreManagerBase(
        std::move(config),
        tablet,
        tabletContext,
        std::move(hydraManager),
        std::move(inMemoryManager),
        std::move(client))
    , KeyColumnCount_(Tablet_->GetPhysicalSchema()->GetKeyColumnCount())
    , SerializationStateByKey_(
        0,
        TSortedDynamicRowKeyHash{},
        TSortedDynamicRowKeyEqualTo(&Tablet_->GetRowKeyComparer()))
{
    for (const auto& [storeId, store] : Tablet_->StoreIdMap()) {
        auto sortedStore = store->AsSorted();
        if (sortedStore->GetStoreState() != EStoreState::ActiveDynamic) {
            MaxTimestampToStore_.emplace(sortedStore->GetMaxTimestamp(), sortedStore);
        }

        if (sortedStore->IsDynamic()) {
            auto sortedDynamicStore = sortedStore->AsSortedDynamic();
            YT_VERIFY(sortedDynamicStore->GetFlushIndex() == 0);
        }
    }

    if (Tablet_->GetActiveStore()) {
        ActiveStore_ = Tablet_->GetActiveStore()->AsSortedDynamic();
    }
}

bool TSortedStoreManager::ExecuteWrites(
    IWireWriteCommandsReader* reader,
    TWriteContext* context)
{
    while (!reader->IsFinished()) {
        TSortedDynamicRowRef rowRef;
        const auto& command = reader->NextCommand();

        Visit(command,
            [&] (const TWriteRowCommand& command) {
                rowRef = ModifyRow(command.Row, ERowModificationType::Write, TLockMask(), context);
            },
            [&] (const TDeleteRowCommand& command) {
                rowRef = ModifyRow(command.Row, ERowModificationType::Delete, TLockMask(), context);
            },
            [&] (const TVersionedWriteRowCommand& command) {
                rowRef = ModifyRow(command.VersionedRow, context);
            },
            [&] (const TWriteAndLockRowCommand& command) {
                rowRef = ModifyRow(command.Row, ERowModificationType::WriteAndLock, command.LockMask, context);
            },
            [&] (const auto& command) {
                THROW_ERROR_EXCEPTION("Unsupported write command %v",
                    GetWireProtocolCommand(command));
            });

        if (!rowRef) {
            reader->RollbackLastCommand();
            return false;
        }
    }

    Tablet_->UpdateUnmergedRowCount();

    return true;
}

TSortedDynamicRowRef TSortedStoreManager::ModifyRow(
    TUnversionedRow row,
    ERowModificationType modificationType,
    TLockMask lockMask,
    TWriteContext* context)
{
    auto phase = context->Phase;
    auto atomic = Tablet_->GetAtomicity() == EAtomicity::Full;

    switch (modificationType) {
        case ERowModificationType::Write:
        case ERowModificationType::WriteAndLock: {
            if (Tablet_->GetAtomicity() == EAtomicity::None) {
                break;
            }
            const auto& columnIndexToLockIndex = Tablet_->ColumnIndexToLockIndex();
            for (int index = KeyColumnCount_; index < static_cast<int>(row.GetCount()); ++index) {
                const auto& value = row[index];
                int lockIndex = columnIndexToLockIndex[value.Id];

                if (lockMask.Get(lockIndex) != ELockType::Exclusive &&
                    lockMask.Get(lockIndex) != ELockType::SharedWrite)
                {
                    lockMask.Set(lockIndex, ELockType::Exclusive);
                }
            }
            break;
        }
        case ERowModificationType::Delete:
            lockMask.Set(PrimaryLockIndex, ELockType::Exclusive);
            break;
        default:
            YT_ABORT();
    }

    if (atomic &&
        phase == EWritePhase::Prelock &&
        !CheckInactiveStoresLocks(row, lockMask, context))
    {
        return TSortedDynamicRowRef();
    }

    if (!atomic) {
        YT_ASSERT(phase == EWritePhase::Commit);
        context->CommitTimestamp = GenerateMonotonicCommitTimestamp(context->CommitTimestamp);
    }

    auto isDelete = modificationType == ERowModificationType::Delete;

    auto dynamicRow = ActiveStore_->ModifyRow(row, lockMask, isDelete, context);
    if (!dynamicRow) {
        return TSortedDynamicRowRef();
    }

    auto dynamicRowRef = TSortedDynamicRowRef(ActiveStore_.Get(), this, dynamicRow);
    dynamicRowRef.LockMask = lockMask;

    if (atomic && (phase == EWritePhase::Prelock || phase == EWritePhase::Lock)) {
        LockRow(context, phase == EWritePhase::Prelock, dynamicRowRef);
    }

    return dynamicRowRef;
}

TSortedDynamicRowRef TSortedStoreManager::ModifyRow(
    TVersionedRow row,
    TWriteContext* context)
{
    auto dynamicRow = ActiveStore_->ModifyRow(row, context);
    return TSortedDynamicRowRef(ActiveStore_.Get(), this, dynamicRow);
}

void TSortedStoreManager::LockRow(TWriteContext* context, bool prelock, const TSortedDynamicRowRef& rowRef)
{
    if (prelock) {
        context->PrelockedRows->push(rowRef);
    } else {
        context->LockedRows->push_back(rowRef);
    }
}

void TSortedStoreManager::ConfirmRow(TWriteContext* context, const TSortedDynamicRowRef& rowRef)
{
    for (int lockIndex = 0; lockIndex < rowRef.LockMask.GetSize(); ++lockIndex) {
        if (rowRef.LockMask.Get(lockIndex) == ELockType::SharedWrite) {
            context->HasSharedWriteLocks = true;
            break;
        }
    }

    context->LockedRows->push_back(rowRef);
}

void TSortedStoreManager::PrepareRow(TTransaction* transaction, const TSortedDynamicRowRef& rowRef)
{
    YT_ASSERT(transaction->GetPrepareTimestamp() != NullTimestamp);

    auto schema = Tablet_->GetPhysicalSchema();

    if (Tablet_->GetSerializationType() == ETabletTransactionSerializationType::PerRow) {
        auto prepareTimestamp = transaction->GetPrepareTimestamp();
        YT_ASSERT(prepareTimestamp != NullTimestamp);

        TSerializationStateByLockMap* keySerializationState = nullptr;

        auto* lock = rowRef.Row.BeginLocks(KeyColumnCount_);
        for (int lockIndex = 0; lockIndex < Tablet_->GetColumnLockCount(); ++lockIndex, ++lock) {
            if (lock->HasUnpreparedSharedWriteTransaction(transaction)) {
                if (!keySerializationState) {
                    keySerializationState = &GetOrCreateKeySerializationState(rowRef.Row);
                }

                (*keySerializationState)[lockIndex].PreparedTransactions.insert(
                    TLockSerializationState::TPreparedSharedWriteTransaction{
                        transaction->GetPrepareTimestamp(),
                        transaction});
            }
        }
    }

    rowRef.Store->PrepareRow(transaction, rowRef.Row);
}

void TSortedStoreManager::UnprepareRow(
    TTransaction* transaction,
    const TSortedDynamicRowRef& rowRef,
    TTimestamp transientPrepareTimestamp)
{
    // Per-row transactions are always 2PC and Unprepare can be called only for transiently prepared ones (1PC in other words).
    YT_VERIFY(Tablet_->GetSerializationType() != ETabletTransactionSerializationType::PerRow);

    rowRef.Store->UnprepareRow(transaction, rowRef.Row, transientPrepareTimestamp);
}

void TSortedStoreManager::CommitRow(
    TTransaction* transaction,
    const NTableClient::TWireProtocolWriteCommand& command,
    const TSortedDynamicRowRef& rowRef)
{
    auto verifyWireKey = [&] (TUnversionedRow row) {
        const auto& comparer = ActiveStore_->GetRowKeyComparer();
        YT_VERIFY(comparer(rowRef.Row, ToKeyRef(row, KeyColumnCount_)) == 0);
    };

    Visit(command,
        [&] (const TWriteRowCommand& command) { verifyWireKey(command.Row); },
        [&] (const TDeleteRowCommand& command) { verifyWireKey(command.Row); },
        [&] (const TWriteAndLockRowCommand& command) { verifyWireKey(command.Row); },
        [&] (auto) { YT_ABORT(); });

    // TODO: Add nodiscard after c++23.
    auto applyCommand = [&] (
        const TSortedDynamicStorePtr& store,
        TSortedDynamicRow dynamicRow)
    {
        bool commandIsPureLock = false;
        Visit(command,
            [&] (const TWriteRowCommand& command) {
                store->WriteRow(transaction, dynamicRow, command.Row);
                commandIsPureLock = false;
            },
            [&] (const TDeleteRowCommand&) {
                store->DeleteRow(transaction, dynamicRow);
                commandIsPureLock = false;
            },
            [&] (const TWriteAndLockRowCommand& command) {
                store->WriteRow(transaction, dynamicRow, command.Row);
                commandIsPureLock = command.Row.GetCount() == static_cast<ui32>(Tablet_->GetPhysicalSchema()->GetKeyColumnCount());
            },
            [&] (auto) { YT_ABORT(); });

        return commandIsPureLock;
    };

    if (rowRef.Store == ActiveStore_) {
        auto commandIsPureLock = applyCommand(ActiveStore_, rowRef.Row);
        ActiveStore_->CommitRow(transaction, rowRef.Row, rowRef.LockMask, commandIsPureLock);
    } else {
        auto migratedRow = ActiveStore_->MigrateRow(
            transaction,
            rowRef.Row,
            rowRef.LockMask,
            /*skipSharedWriteLocks*/ false);

        auto commandIsPureLock = applyCommand(rowRef.Store, rowRef.Row);
        rowRef.Store->CommitRow(transaction, rowRef.Row, rowRef.LockMask, commandIsPureLock);

        CheckForUnlockedStore(rowRef.Store);

        commandIsPureLock = applyCommand(ActiveStore_, migratedRow);
        ActiveStore_->CommitRow(transaction, migratedRow, rowRef.LockMask, commandIsPureLock);
    }
}

void TSortedStoreManager::StartSerializingRow(
    TTransaction* transaction,
    const NTableClient::TWireProtocolWriteCommand& command,
    const TSortedDynamicRowRef& rowRef,
    TOpaqueWriteLogIndex writeLogIndex,
    bool onAfterSnapshotLoaded)
{
    YT_VERIFY(Tablet_->GetSerializationType() == ETabletTransactionSerializationType::PerRow);

    auto verifyWireKey = [&] (TUnversionedRow row) {
        const auto& comparer = ActiveStore_->GetRowKeyComparer();
        YT_VERIFY(comparer(rowRef.Row, ToKeyRef(row, KeyColumnCount_)) == 0);
    };

    TUnversionedRow row;
    std::optional<ESortedDynamicStoreCommand> dynamicStoreCommand;
    bool commandIsPureLock = false;
    Visit(command,
        [&] (const TWriteRowCommand& command) {
            verifyWireKey(command.Row);
            row = command.Row;
            dynamicStoreCommand.emplace(ESortedDynamicStoreCommand::Write);
        },
        [&] (const TDeleteRowCommand& command) {
            verifyWireKey(command.Row);
            row = command.Row;
            dynamicStoreCommand.emplace(ESortedDynamicStoreCommand::Delete);
        },
        [&] (const TWriteAndLockRowCommand& command) {
            verifyWireKey(command.Row);
            row = command.Row;
            dynamicStoreCommand.emplace(ESortedDynamicStoreCommand::Write);
            commandIsPureLock = command.Row.GetCount() == static_cast<ui32>(Tablet_->GetPhysicalSchema()->GetKeyColumnCount());
        },
        [&] (auto) { YT_ABORT(); });

    TSortedDynamicRow aliveRow;
    if (rowRef.Store == ActiveStore_) {
        ActiveStore_->CommitAndWriteRowPartsWithNoNeedForSerialization(
            transaction,
            rowRef.Row,
            rowRef.LockMask,
            row,
            *dynamicStoreCommand,
            commandIsPureLock,
            onAfterSnapshotLoaded);

        aliveRow = rowRef.Row;
    } else {
        auto migratedRow = ActiveStore_->MigrateRow(
            transaction,
            rowRef.Row,
            rowRef.LockMask,
            /*skipSharedWriteLocks*/ true);

        rowRef.Store->CommitAndWriteRowPartsWithNoNeedForSerialization(
            transaction,
            rowRef.Row,
            rowRef.LockMask,
            row,
            *dynamicStoreCommand,
            commandIsPureLock,
            onAfterSnapshotLoaded);
        CheckForUnlockedStore(rowRef.Store);

        ActiveStore_->CommitAndWriteRowPartsWithNoNeedForSerialization(
            transaction,
            migratedRow,
            rowRef.LockMask,
            row,
            *dynamicStoreCommand,
            commandIsPureLock,
            onAfterSnapshotLoaded);

        aliveRow = migratedRow;
    }

    {
        auto* keySerializationState = FindKeySerializationState(aliveRow);

        for (int lockIndex = 0; lockIndex < Tablet_->GetColumnLockCount(); ++lockIndex) {
            auto lockType = rowRef.LockMask.Get(lockIndex);

            if (lockType == ELockType::SharedWrite) {
                YT_ASSERT(transaction->GetPrepareTimestamp() != NullTimestamp);
                YT_ASSERT(transaction->GetCommitTimestamp() != NullTimestamp);
                YT_VERIFY(keySerializationState);

                auto& lockSerializationState = (*keySerializationState)[lockIndex];
                EraseOrCrash(
                    lockSerializationState.PreparedTransactions,
                    TLockSerializationState::TPreparedSharedWriteTransaction{
                        transaction->GetPrepareTimestamp(),
                        transaction});

                lockSerializationState.SerializingTransactions.push(
                    TLockSerializationState::TIndexedSharedWriteTransaction{
                        .SharedWriteTransaction{
                            .CommitTimestamp = transaction->GetCommitTimestamp(),
                            .Transaction = transaction,
                        },
                        .WriteLogIndex = writeLogIndex,
                        // NB: Store is alive as currently processing row part has not been committed yet.
                        .RowRef = rowRef,
                    });

                transaction->IncrementPartsLeftToPerRowSerialize();

                DrainSerializationHeap(&lockSerializationState, lockIndex, onAfterSnapshotLoaded);
                MaybeCleanupSerializationState(
                    aliveRow,
                    keySerializationState,
                    lockIndex,
                    &lockSerializationState);
            }
        }
    }
}

void TSortedStoreManager::AbortRow(TTransaction* transaction, const TSortedDynamicRowRef& rowRef)
{
    if (Tablet_->GetSerializationType() == ETabletTransactionSerializationType::PerRow &&
        transaction->GetPrepareTimestamp() != NullTimestamp)
    {
        auto* keySerializationState = FindKeySerializationState(rowRef.Row);

        for (int lockIndex = 0;
            keySerializationState && lockIndex < Tablet_->GetColumnLockCount();
            ++lockIndex)
        {
            auto lockType = rowRef.LockMask.Get(lockIndex);

            if (lockType == ELockType::SharedWrite) {
                auto& lockSerializationState = (*keySerializationState)[lockIndex];
                EraseOrCrash(
                    lockSerializationState.PreparedTransactions,
                    TLockSerializationState::TPreparedSharedWriteTransaction{
                        transaction->GetPrepareTimestamp(),
                        transaction});

                DrainSerializationHeap(&lockSerializationState, lockIndex, /*onAfterSnapshotLoaded*/ false);
                MaybeCleanupSerializationState(
                    rowRef.Row,
                    keySerializationState,
                    lockIndex,
                    &lockSerializationState);
            }
        }
    }

    rowRef.Store->AbortRow(transaction, rowRef.Row, rowRef.LockMask);
    CheckForUnlockedStore(rowRef.Store);
}

IDynamicStore* TSortedStoreManager::GetActiveStore() const
{
    return ActiveStore_.Get();
}

bool TSortedStoreManager::CheckInactiveStoresLocks(
    TUnversionedRow row,
    TLockMask lockMask,
    TWriteContext* context)
{
    auto* transaction = context->Transaction;
    const auto& mountConfig = Tablet_->GetSettings().MountConfig;

    for (const auto& store : LockedStores_) {
        if (!store->AsSortedDynamic()->CheckRowLocks(row, lockMask, context)) {
            YT_TLOG_DEBUG("Transaction failed conflict check with locked store")
                .With("TransactionId", transaction->GetId())
                .With("TransactionStartTimestamp", transaction->GetStartTimestamp())
                .With("StoreId", store->GetId())
                .With("IsErrorOK", context->Error.IsOK());

            return false;
        }
    }

    if (mountConfig->CheckConflictHorizon &&
        transaction->GetStartTimestamp() < Tablet_->GetTransientConflictHorizonTimestamp())
    {
        YT_TLOG_DEBUG("Transaction failed conflict check with transient conflict horizon timestamp")
            .With("TransactionId", transaction->GetId())
            .With("TransactionStartTimestamp", transaction->GetStartTimestamp())
            .With("TransientConflictHorizonTimestamp", Tablet_->GetTransientConflictHorizonTimestamp())
            .With("PersistentConflictHorizonTimestamp", Tablet_->GetPersistentConflictHorizonTimestamp())
            .With("IsErrorOK", false);

        // NB: Reused error code. However, the actions expected from the user are the same.
        context->Error = TError(
            NTabletClient::EErrorCode::CannotCheckConflictsAgainstChunkStore,
            "Checking for transaction conflicts against versions behind conflict horizon is not supported; "
            "consider reducing transaction duration or increasing store retention time")
            .With("transaction_id", transaction->GetId())
            .With("transaction_start_time", transaction->GetStartTime())
            .With("tablet_id", Tablet_->GetId())
            .With("table_path", Tablet_->GetTablePath())
            .With("row", row)
            .With(
                "transient_conflict_horizon_timestamp",
                Tablet_->GetTransientConflictHorizonTimestamp())
            .With(
                "persistent_conflict_horizon_timestamp",
                Tablet_->GetPersistentConflictHorizonTimestamp());

        return false;
    }

    for (auto it = MaxTimestampToStore_.rbegin();
        it != MaxTimestampToStore_.rend() && it->first > transaction->GetStartTimestamp();
        ++it)
    {
        const auto& store = it->second;
        // Avoid checking locked stores twice.
        if (store->GetType() == EStoreType::SortedDynamic &&
            store->AsSortedDynamic()->GetLockCount() > 0)
        {
            continue;
        }

        if (!store->CheckRowLocks(row, lockMask, context)) {
            YT_TLOG_DEBUG("Transaction failed conflict check with backing, passive or chunk store")
                .With("TransactionId", transaction->GetId())
                .With("TransactionStartTimestamp", transaction->GetStartTimestamp())
                .With("StoreId", store->GetId())
                .With("IsErrorOK", context->Error.IsOK());

            return false;
        }
    }

    // COMPAT(ponasenko-rs)
    if (!mountConfig->CheckConflictHorizon) {
        // There is no reason to check UnleashedBackingStores_ without checking conflict horizon.
        return true;
    }

    // Number of unleashed backing stores is expected to be small. So checking every such store is ok.
    for (const auto& [_, store] : UnleashedBackingStores_) {
        YT_ASSERT(store->GetType() == EStoreType::SortedDynamic);

        // Avoid checking locked stores twice.
        if (store->AsSortedDynamic()->GetLockCount() > 0) {
            continue;
        }

        if (store->GetMaxTimestamp() <= transaction->GetStartTimestamp()) {
            // NB: There is no transaction in that store whose interval could intersect with current transaction.
            continue;
        }

        if (!store->CheckRowLocks(row, lockMask, context)) {
            YT_TLOG_DEBUG("Transaction failed conflict check with unleashed backing store")
                .With("TransactionId", transaction->GetId())
                .With("TransactionStartTimestamp", transaction->GetStartTimestamp())
                .With("StoreId", store->GetId())
                .With("IsErrorOK", context->Error.IsOK());

            return false;
        }
    }

    return true;
}

void TSortedStoreManager::BuildPivotKeys(
    std::vector<TLegacyOwningKey>* pivotKeys,
    const std::vector<TBoundaryDescriptor>& chunkBoundaries)
{
    const std::array<int, 3> depthChange = {-1, 1, -1};

    int depth = 0;
    i64 cumulativeDataSize = 0;
    const auto& mountConfig = Tablet_->GetSettings().MountConfig;
    for (const auto& boundary : chunkBoundaries) {
        if (boundary.Type == 1 &&
            depth == 0 &&
            boundary.Key > Tablet_->GetPivotKey() &&
            cumulativeDataSize >= mountConfig->MinPartitionDataSize)
        {
            pivotKeys->push_back(boundary.Key);
            cumulativeDataSize = 0;
        }
        if (boundary.Type == 1) {
            cumulativeDataSize += boundary.DataSize;
        }
        depth += depthChange[boundary.Type];
    }
}

void TSortedStoreManager::Mount(
    TRange<const TAddStoreDescriptor*> storeDescriptors,
    TRange<const TAddHunkChunkDescriptor*> hunkChunkDescriptors,
    TMountOptions options)
{
    Tablet_->CreateInitialPartition();

    std::vector<TBoundaryDescriptor> chunkBoundaries;
    int descriptorIndex = 0;
    const auto& schema = *Tablet_->GetPhysicalSchema();
    chunkBoundaries.reserve(storeDescriptors.size());

    auto edenStoreIds = options.MountHint
        ? FromProto<THashSet<TStoreId>>(options.MountHint->eden_store_ids())
        : THashSet<TStoreId>();

    auto isEden = [&] (bool isEdenChunk, TStoreId storeId) {
        // NB: Old tablets may lack eden store ids on master.
        return edenStoreIds.empty()
            ? isEdenChunk
            : edenStoreIds.contains(storeId);
    };

    for (const auto* descriptor : storeDescriptors) {
        const auto& extensions = descriptor->chunk_meta().extensions();
        auto miscExt = GetProtoExtension<NChunkClient::NProto::TMiscExt>(extensions);

        if (isEden(miscExt.eden(), FromProto<TStoreId>(descriptor->store_id()))) {
            ++descriptorIndex;
            continue;
        }

        auto boundaryKeysExt = GetProtoExtension<NTableClient::NProto::TBoundaryKeysExt>(extensions);
        auto minBoundaryKey = WidenKey(FromProto<TLegacyOwningKey>(boundaryKeysExt.min()), schema.GetKeyColumnCount());
        auto maxBoundaryKey = WidenKey(FromProto<TLegacyOwningKey>(boundaryKeysExt.max()), schema.GetKeyColumnCount());

        const auto& chunkViewDescriptor = descriptor->chunk_view_descriptor();

        // Here we use three types.
        // 0 - )
        // 1 - [
        // 2 - ]
        TLegacyOwningKey minKey;
        if (chunkViewDescriptor.read_range().lower_limit().has_legacy_key()) {
            auto chunkViewLimit = FromProto<TLegacyOwningKey>(chunkViewDescriptor.read_range().lower_limit().legacy_key());
            minKey = std::max(chunkViewLimit, minBoundaryKey);
        } else {
            minKey = std::move(minBoundaryKey);
        }

        int maxKeyType;
        TLegacyOwningKey maxKey;
        if (chunkViewDescriptor.read_range().upper_limit().has_legacy_key()) {
            auto chunkViewLimit = FromProto<TLegacyOwningKey>(chunkViewDescriptor.read_range().upper_limit().legacy_key());
            if (chunkViewLimit <= maxBoundaryKey) {
                maxKeyType = 0;
                maxKey = chunkViewLimit;
            } else {
                maxKeyType = 2;
                maxKey = maxBoundaryKey;
            }
        } else {
            maxKeyType = 2;
            maxKey = std::move(maxBoundaryKey);
        }

        chunkBoundaries.push_back({WidenKey(minKey, schema.GetKeyColumnCount()), 1, descriptorIndex, miscExt.compressed_data_size()});
        chunkBoundaries.push_back({WidenKey(maxKey, schema.GetKeyColumnCount()), maxKeyType, descriptorIndex, -1});

        ++descriptorIndex;
    }

    if (!chunkBoundaries.empty()) {
        std::sort(chunkBoundaries.begin(), chunkBoundaries.end(),
            [] (const TBoundaryDescriptor& lhs, const TBoundaryDescriptor& rhs) -> bool {
                return std::tie(lhs.Key, lhs.Type, lhs.DescriptorIndex, lhs.DataSize) <
                       std::tie(rhs.Key, rhs.Type, rhs.DescriptorIndex, rhs.DataSize);
        });

        const auto& mountConfig = Tablet_->GetSettings().MountConfig;
        if (mountConfig->EnableLsmVerboseLogging) {
            YT_TLOG_DEBUG("Considering store boundaries during table mount")
                .With("BoundaryCount", chunkBoundaries.size());
            for (const auto& boundary : chunkBoundaries) {
                YT_TLOG_DEBUG("Next chunk boundary")
                    .With("Key", boundary.Key)
                    .With("Type", boundary.Type)
                    .With("DescriptorIndex", boundary.DescriptorIndex)
                    .With("DataSize", boundary.DataSize);
            }
        }

        std::vector<TLegacyOwningKey> pivotKeys{Tablet_->GetPivotKey()};
        BuildPivotKeys(&pivotKeys, chunkBoundaries);

        YT_VERIFY(Tablet_->PartitionList().size() == 1);
        DoSplitPartition(0, pivotKeys);
    }

    TStoreManagerBase::Mount(
        storeDescriptors,
        hunkChunkDescriptors,
        std::move(options));

    // COMPAT(ponasenko-rs)
    if (auto* context = TryGetCurrentMutationContext();
        context && static_cast<ETabletReign>(context->Request().Reign) >=
            ETabletReign::AddConflictHorizon)
    {
        // ConflictHorizonTimestamp updated on master only on unmount and freeze.
        // So the timestamp from TReqMountTablet may be incomplete e.g. in case dynamic table was converted from static.
        for (const auto& [_, store] : MaxTimestampToStore_) {
            Tablet_->AdvancePersistentConflictHorizonTimestamp(store->GetMaxTimestamp());
        }

        Tablet_->ResetTransientConflictHorizonTimestamp();
    }
}

void TSortedStoreManager::Remount(const NTabletNode::TTableSettings& settings)
{
    int oldSamplesPerPartition = Tablet_->GetSettings().MountConfig->SamplesPerPartition;
    int newSamplesPerPartition = settings.MountConfig->SamplesPerPartition;

    TStoreManagerBase::Remount(settings);

    if (oldSamplesPerPartition != newSamplesPerPartition) {
        SchedulePartitionsSampling(0, Tablet_->PartitionList().size());
    }
}

void TSortedStoreManager::PopulateReplicateTabletContentRequest(
    NProto::TReqReplicateTabletContent* request)
{
    auto* replicatableContent = request->mutable_replicatable_content();
    auto& movementData = Tablet_->SmoothMovementData();

    auto onStore = [&] (const IStorePtr& store) {
        if (store->IsDynamic() && store->GetStoreState() != EStoreState::ActiveDynamic) {
            movementData.CommonDynamicStoreIds().insert(store->GetId());
        }

        store->PopulateAddStoreDescriptor(replicatableContent->add_stores());
        ToProto(
            request->add_store_partition_ids(),
            store->AsSorted()->GetPartition()->GetId());
    };

    auto comparator = [] (const auto& lhs, const auto& rhs) {
        return lhs->GetId() < rhs->GetId();
    };

    for (auto it : GetSortedIterators(Tablet_->GetEden()->Stores(), comparator)) {
        onStore(*it);
    }
    for (const auto& partition : Tablet_->PartitionList()) {
        for (auto it : GetSortedIterators(partition->Stores(), comparator)) {
            onStore(*it);
        }
    }

    TStoreManagerBase::PopulateReplicateTabletContentRequest(request);
}

void TSortedStoreManager::AddStore(IStorePtr store, TAddStoreOptions options)
{
    TStoreManagerBase::AddStore(store, std::move(options));

    auto sortedStore = store->AsSorted();
    MaxTimestampToStore_.emplace(sortedStore->GetMaxTimestamp(), sortedStore);

    SchedulePartitionSampling(sortedStore->GetPartition());
}

void TSortedStoreManager::BulkAddStores(TRange<IStorePtr> stores)
{
    TBulkInsertProfiler bulkInsertProfiler(Tablet_);
    THashMap<TPartitionId, std::vector<ISortedStorePtr>> addedStoresByPartition;
    for (const auto& store : stores) {
        bulkInsertProfiler.Update(store);
        AddStore(store, /*options*/ {});

        auto sortedStore = store->AsSorted();
        addedStoresByPartition[sortedStore->GetPartition()->GetId()].push_back(sortedStore);
    }

    const auto& Logger = this->Logger;
    const auto& mountConfig = Tablet_->GetSettings().MountConfig;

    for (auto& [partitionId, addedStores] : addedStoresByPartition) {
        if (partitionId == Tablet_->GetEden()->GetId()) {
            continue;
        }

        auto* partition = Tablet_->GetPartition(partitionId);
        YT_TLOG_DEBUG_IF(mountConfig->EnableLsmVerboseLogging, "Added stores to partition")
            .With("PartitionId", partition->GetId())
            .With("StoreCount", addedStores.size());

        TrySplitPartitionByAddedStores(partition, std::move(addedStores));
    }
}

void TSortedStoreManager::DiscardAllStores()
{
    // TODO(ifsmirnov): should flush because someone might want to read from this
    // dynamic store having taken snapshot lock for the table.
    Rotate(/*createNewStore*/ static_cast<bool>(GetActiveStore()), NLsm::EStoreRotationReason::Discard);

    TStoreManagerBase::DiscardAllStores();

    // TODO(ifsmirnov): Reset initial partition. It's non-trivial because partition balancer tasks
    // expect partitions in some states to stay alive long enough, though do not hold references to them.
}

void TSortedStoreManager::RemoveStore(IStorePtr store)
{
    // The range is likely to contain at most one element.
    auto sortedStore = store->AsSorted();
    auto range = MaxTimestampToStore_.equal_range(sortedStore->GetMaxTimestamp());
    for (auto it = range.first; it != range.second; ++it) {
        if (it->second == sortedStore) {
            MaxTimestampToStore_.erase(it);
            break;
        }
    }

    if (sortedStore->IsDynamic()) {
        auto sortedDynamicStore = store->AsSortedDynamic();
        auto flushIndex = sortedDynamicStore->GetFlushIndex();
        if (flushIndex > 0) {
            YT_VERIFY(StoreFlushIndexQueue_.erase(flushIndex) == 1);
        }
    }

    SchedulePartitionSampling(sortedStore->GetPartition());

    TStoreManagerBase::RemoveStore(store);
}

void TSortedStoreManager::CreateActiveStore(TDynamicStoreId hintId)
{
    auto storeId = hintId ? hintId : GenerateDynamicStoreId();

    ActiveStore_ = TabletContext_
        ->CreateStore(Tablet_, EStoreType::SortedDynamic, storeId, nullptr)
        ->AsSortedDynamic();
    ActiveStore_->Initialize();

    ActiveStore_->SetRowBlockedHandler(CreateRowBlockedHandler(ActiveStore_));

    if (Tablet_->GetState() == ETabletState::UnmountFlushing ||
        Tablet_->GetState() == ETabletState::FreezeFlushing)
    {
        ActiveStore_->SetStoreState(EStoreState::PassiveDynamic);
        YT_TLOG_INFO("Rotation request received while tablet is in flushing state, active store created as passive")
            .With("StoreId", storeId)
            .With("TabletState", Tablet_->GetState());
    } else {
        YT_TLOG_INFO("Active store created")
            .With("StoreId", storeId);
    }

    Tablet_->AddStore(ActiveStore_, /*onFlush*/ false);
    Tablet_->SetActiveStore(ActiveStore_);
}

void TSortedStoreManager::ResetActiveStore()
{
    ActiveStore_.Reset();
}

void TSortedStoreManager::OnActiveStoreRotated()
{
    auto storeFlushIndex = Tablet_->GetStoreFlushIndex();
    ++storeFlushIndex;

    YT_TLOG_INFO("Active sorted store rotated")
        .With("StoreId", ActiveStore_->GetId())
        .With("StoreFlushIndex", storeFlushIndex);

    Tablet_->SetStoreFlushIndex(storeFlushIndex);
    ActiveStore_->SetFlushIndex(storeFlushIndex);
    YT_VERIFY(StoreFlushIndexQueue_.insert(storeFlushIndex).second);

    MaxTimestampToStore_.emplace(ActiveStore_->GetMaxTimestamp(), ActiveStore_);
}

TStoreFlushCallback TSortedStoreManager::MakeStoreFlushCallback(
    IDynamicStorePtr store,
    TTabletSnapshotPtr tabletSnapshot,
    bool isUnmountWorkflow,
    bool onlyUpdateRowCache)
{
    auto sortedDynamicStore = store->AsSortedDynamic();
    auto reader = sortedDynamicStore->CreateFlushReader();
    // NB: Memory store reader is always synchronous.
    YT_VERIFY(reader->Open().GetOrCrash().IsOK());

    auto inMemoryMode = isUnmountWorkflow ? EInMemoryMode::None : GetInMemoryMode();

    auto storeFlushIndex = sortedDynamicStore->GetFlushIndex();

    return BIND_NO_PROPAGATE([=, this, this_ = MakeStrong(this)] (
        const ITransactionPtr& transaction,
        const IThroughputThrottlerPtr& throttler,
        TTimestamp currentTimestamp,
        const TWriterProfilerPtr& writerProfiler,
        const TFlushTaskInfoPtr& task)
    {
        const auto& mountConfig = tabletSnapshot->Settings.MountConfig;

        auto workloadDescriptor = TWorkloadDescriptor(EWorkloadCategory::SystemTabletStoreFlush);
        auto enableCollocatedDatNodeThrottling = TabletContext_->GetDynamicConfig()
            ->EnableCollocatedDatNodeThrottling;

        auto memoryUsageTracker = TabletContext_->GetNodeMemoryUsageTracker()->WithCategory(
            EMemoryCategory::TabletBackground);

        auto storeWriterConfig = CloneYsonStruct(tabletSnapshot->Settings.StoreWriterConfig);
        storeWriterConfig->WorkloadDescriptor = workloadDescriptor;
        storeWriterConfig->MinUploadReplicationFactor = storeWriterConfig->UploadReplicationFactor;
        storeWriterConfig->EnableLocalThrottling = enableCollocatedDatNodeThrottling;

        PatchChunkWriterConfigByMountConfig(storeWriterConfig, mountConfig);

        storeWriterConfig->Postprocess();

        auto storeWriterOptions = CloneYsonStruct(tabletSnapshot->Settings.StoreWriterOptions);
        storeWriterOptions->ChunksEden = true;
        storeWriterOptions->ValidateResourceUsageIncrease = false;
        storeWriterOptions->ConsistentChunkReplicaPlacementHash = tabletSnapshot->ConsistentChunkReplicaPlacementHash;
        storeWriterOptions->MemoryUsageTracker = memoryUsageTracker;
        storeWriterOptions->Postprocess();

        auto hunkWriterConfig = CloneYsonStruct(tabletSnapshot->Settings.HunkWriterConfig);
        hunkWriterConfig->WorkloadDescriptor = workloadDescriptor;
        hunkWriterConfig->MinUploadReplicationFactor = hunkWriterConfig->UploadReplicationFactor;
        hunkWriterConfig->EnableLocalThrottling = enableCollocatedDatNodeThrottling;
        hunkWriterConfig->Postprocess();

        auto hunkWriterOptions = CloneYsonStruct(tabletSnapshot->Settings.HunkWriterOptions);
        hunkWriterOptions->ValidateResourceUsageIncrease = false;
        hunkWriterOptions->ConsistentChunkReplicaPlacementHash = tabletSnapshot->ConsistentChunkReplicaPlacementHash;
        hunkWriterOptions->Postprocess();

        auto asyncBlockCache = CreateRemoteInMemoryBlockCache(
            Client_,
            TabletContext_->GetControlInvoker(),
            TabletContext_->GetLocalDescriptor(),
            TabletContext_->GetLocalRpcServer(),
            tabletSnapshot,
            inMemoryMode,
            InMemoryManager_->GetConfig());

        auto blockCache = WaitFor(asyncBlockCache)
            .ValueOrThrow();

        auto combinedThrottler = CreateCombinedThrottler(std::vector<IThroughputThrottlerPtr>{
            throttler,
            tabletSnapshot->FlushThrottler,
        });

        auto tabletCellTag = CellTagFromId(tabletSnapshot->TabletId);

        auto storeChunkWriter = CreateConfirmingWriter(
            storeWriterConfig,
            storeWriterOptions,
            tabletCellTag,
            transaction->GetId(),
            tabletSnapshot->SchemaId,
            /*parentChunkListId*/ {},
            Client_,
            TabletContext_->GetLocalHostName(),
            blockCache,
            /*trafficMeter*/ nullptr,
            combinedThrottler);

        auto hunkChunkWriter = CreateConfirmingWriter(
            hunkWriterConfig,
            hunkWriterOptions,
            tabletCellTag,
            transaction->GetId(),
            tabletSnapshot->SchemaId,
            /*parentChunkListId*/ {},
            Client_,
            TabletContext_->GetLocalHostName(),
            GetNullBlockCache(),
            /*trafficMeter*/ nullptr,
            combinedThrottler);
        auto hunkChunkPayloadWriter = CreateHunkChunkPayloadWriter(
            workloadDescriptor,
            hunkWriterConfig,
            memoryUsageTracker,
            hunkChunkWriter,
            /*underlyingOptions*/ {});
        auto hunkChunkWriterStatistics = CreateHunkChunkWriterStatistics(
            tabletSnapshot->Settings.MountConfig->EnableHunkColumnarProfiling,
            tabletSnapshot->PhysicalSchema);
        if (tabletSnapshot->PhysicalSchema->HasHunkColumns()) {
            WaitFor(hunkChunkPayloadWriter->Open())
                .ThrowOnError();
        }

        auto storeWriter = CreateHunkEncodingVersionedWriter(
            CreateVersionedChunkWriter(
                storeWriterConfig,
                storeWriterOptions,
                tabletSnapshot->PhysicalSchema,
                storeChunkWriter,
                /*writeBlocksOptions*/ {},
                /*dataSink*/ std::nullopt,
                blockCache),
            tabletSnapshot->PhysicalSchema,
            hunkChunkPayloadWriter,
            hunkChunkWriterStatistics,
            tabletSnapshot->DictionaryCompressionFactory,
            TClientChunkReadOptions{
                .WorkloadDescriptor = workloadDescriptor,
                .ReadSessionId = TReadSessionId::Create(),
                .HunkChunkReaderStatistics = CreateHunkChunkReaderStatistics(
                    tabletSnapshot->Settings.MountConfig->EnableHunkColumnarProfiling,
                    tabletSnapshot->PhysicalSchema),
                .MemoryUsageTracker = memoryUsageTracker,
            });

        if (mountConfig->InsertMetaUponStoreUpdate) {
            storeWriter->GetMeta()->SubscribeMetaFinalized(BIND([
                this,
                mountConfig,
                tabletSnapshot,
                this_ = MakeStrong(this),
                weakWriter = MakeWeak(storeWriter)] (const TRefCountedChunkMeta* finalizedMeta)
            {
                auto storeWriter = weakWriter.Lock();
                if (!storeWriter) {
                    return;
                }

                auto result = false;
                if (auto chunkMetaManager = TabletContext_->GetVersionedChunkMetaManager()) {
                    result = chunkMetaManager->InsertMeta(
                        TVersionedChunkMetaCacheKey{
                            .ChunkId = storeWriter->GetChunkId(),
                            .TableSchemaKeyColumnCount = tabletSnapshot->PhysicalSchema->GetKeyColumnCount(),
                            .PreparedColumnarMeta = true,
                            .CompressedBlockLastKeys = tabletSnapshot->Settings.MountConfig->CompressBlockLastKeys,
                        },
                        New<TRefCountedChunkMeta>(*finalizedMeta));
                }

                YT_TLOG_DEBUG("Propagating versioned chunk meta cache upon chunk finalization")
                    .With("Success", result)
                    .With("ChunkId", storeWriter->GetChunkId())
                    .With("Activity", ETabletBackgroundActivity::Flush);
            }));
        }

        auto updateProfilerGuard = Finally([&] {
            writerProfiler->Update(storeWriter);
            writerProfiler->Update(hunkChunkPayloadWriter, hunkChunkWriterStatistics);
        });

        auto onFlushRowMerger = NRowMerger::CreateVersionedRowMerger(
            mountConfig->RowMergerType,
            New<TRowBuffer>(TMergeRowsOnFlushBufferTag()),
            tabletSnapshot->QuerySchema,
            TColumnFilter(),
            mountConfig,
            currentTimestamp,
            MinTimestamp,
            tabletSnapshot->ColumnEvaluator,
            tabletSnapshot->CustomRuntimeData,
            /*mergeRowsOnFlush*/ true,
            /*useTtlColumn*/ true,
            /*mergeDeletionsOnFlush*/ mountConfig->MergeDeletionsOnFlush);

        auto unflushedTimestamp = MaxTimestamp;
        auto edenStores = tabletSnapshot->GetEdenStores();
        for (const auto& store : edenStores) {
            if (store->IsDynamic()) {
                unflushedTimestamp = std::min(unflushedTimestamp, store->GetMinTimestamp());
            }
        }

        auto majorTimestamp = std::min(unflushedTimestamp, tabletSnapshot->RetainedTimestamp);

        auto compactionRowMerger = NRowMerger::CreateVersionedRowMerger(
            mountConfig->RowMergerType,
            New<TRowBuffer>(TMergeRowsOnFlushBufferTag()),
            tabletSnapshot->QuerySchema,
            TColumnFilter(),
            mountConfig,
            currentTimestamp,
            mountConfig->ForceZeroMajorTimestamp ? MinTimestamp : majorTimestamp,
            tabletSnapshot->ColumnEvaluator,
            tabletSnapshot->CustomRuntimeData,
            /*mergeRowsOnFlush*/ false,
            /*useTtlColumn*/ false,
            /*mergeDeletionsOnFlush*/ false,
            mountConfig->NestedRowDiscardPolicy,
            memoryUsageTracker);

        // Retained timestamp according to compactionRowMerger.
        auto newRetainedTimestamp = CalculateRetainedTimestamp(currentTimestamp, mountConfig->MinDataTtl);

        const auto& rowCache = tabletSnapshot->RowCache;

        bool mergeRowsOnFlush = mountConfig->MergeRowsOnFlush &&
            sortedDynamicStore->IsMergeRowsOnFlushAllowed();

        if (mountConfig->MergeRowsOnFlush && !sortedDynamicStore->IsMergeRowsOnFlushAllowed()) {
            YT_TLOG_DEBUG("Merge rows on flush is disabled since backup is in progress");
        }

        YT_TLOG_DEBUG("Sorted store flush started")
            .With("StoreId", store->GetId())
            .With("MergeRowsOnFlush", mergeRowsOnFlush)
            .With("MergeDeletionsOnFlush", mountConfig->MergeDeletionsOnFlush)
            .With("RetentionConfig", ConvertTo<TRetentionConfigPtr>(mountConfig))
            .With("HaveRowCache", static_cast<bool>(rowCache))
            .With("CurrentRetainedTimestamp", tabletSnapshot->RetainedTimestamp)
            .With("NewRetainedTimestamp", newRetainedTimestamp)
            .With("StoreFlushIndex", storeFlushIndex);

        // If storeFlushIndex is zero then store is passive dynamic store loaded from snapshot.
        if (rowCache && storeFlushIndex > 0) {
            rowCache->SetFlushIndex(storeFlushIndex);
        }

        auto rowsInStore = 0;
        TUpdateCacheStatistics cacheUpdateStatistics;

        // TODO(akozhikhov): Add hunk statistics too?
        auto updateWriterStatistics = [&] {
            auto guard = Guard(task->RuntimeData.SpinLock);
            task->RuntimeData.ProcessedWriterStatistics =
                TBackgroundActivityTaskInfoBase::TWriterStatistics(storeWriter->GetDataStatistics());
        };

        THazardPtrReclaimOnContextSwitchGuard reclaimGuard;

        TRowBatchReadOptions readOptions{
            .MaxRowsPerRead = MaxRowsPerFlushRead
        };

        auto periodicYielder = CreatePeriodicYielder(TDuration::MilliSeconds(30));

        while (true) {
            periodicYielder.TryYield();

            // NB: Memory store reader is always synchronous.
            auto batch = reader->Read(readOptions);
            if (!batch || batch->IsEmpty()) {
                break;
            }

            auto range = batch->MaterializeRows();
            std::vector<TVersionedRow> rows(range.begin(), range.end());

            if (mergeRowsOnFlush) {
                auto outputIt = rows.begin();
                for (auto row : rows) {
                    onFlushRowMerger->AddPartialRow(row);
                    auto mergedRow = onFlushRowMerger->BuildMergedRow();
                    if (mergedRow) {
                        *outputIt++ = mergedRow;
                    }
                }
                rows.resize(std::distance(rows.begin(), outputIt));
            }

            rowsInStore += std::ssize(rows);

            if (rowCache && storeFlushIndex > 0) {
                auto statistics = rowCache->UpdateItems(rows, newRetainedTimestamp, compactionRowMerger.get(), storeFlushIndex, Logger);

                cacheUpdateStatistics.FoundRows += statistics.FoundRows;
                cacheUpdateStatistics.DiscardedRows += statistics.DiscardedRows;
                cacheUpdateStatistics.FailedByMemoryRows += statistics.FailedByMemoryRows;
            }

            if (!onlyUpdateRowCache) {
                if (!storeWriter->Write(rows)) {
                    WaitFor(storeWriter->GetReadyEvent())
                        .ThrowOnError();
                }

                updateWriterStatistics();
            }

            onFlushRowMerger->Reset();
            compactionRowMerger->Reset();
        }

        if (rowCache) {
            rowCache->ReallocateItems(Logger);
        }

        if (rowCache && storeFlushIndex > 0) {
            rowCache->SetLastFlushedIndex(storeFlushIndex);
        }

        if (storeWriter->GetRowCount() == 0) {
            YT_TLOG_DEBUG("Sorted store is empty, nothing to flush")
                .With("StoreId", store->GetId());
            return TStoreFlushResult();
        }

        WaitFor(storeWriter->Close())
            .ThrowOnError();
        if (tabletSnapshot->PhysicalSchema->HasHunkColumns()) {
            WaitFor(hunkChunkPayloadWriter->Close())
                .ThrowOnError();
        }

        updateWriterStatistics();

        const auto& smoothMovementData = tabletSnapshot->TabletRuntimeData->SmoothMovementData;
        auto targetServantMountRevision = smoothMovementData.Role == ESmoothMovementRole::Source
            ? smoothMovementData.SiblingServantMountRevision.load()
            : TRevision{};

        std::vector<TChunkInfo> chunkInfos{
            TChunkInfo{
                .ChunkId = storeWriter->GetChunkId(),
                .ChunkMeta = storeWriter->GetMeta(),
                .TabletId = tabletSnapshot->TabletId,
                .MountRevision = tabletSnapshot->MountRevision,
                .TargetServantMountRevision = targetServantMountRevision,
            }
        };

        WaitFor(blockCache->Finish(chunkInfos))
            .ThrowOnError();

        auto getDiskSpace = [&] (const auto& writer, const auto& writerOptions) {
            auto dataStatistics = writer->GetDataStatistics();
            return CalculateDiskSpaceUsage(
                writerOptions->ReplicationFactor,
                dataStatistics.regular_disk_space(),
                dataStatistics.erasure_disk_space());
        };

        auto totalDiskSpace = getDiskSpace(storeWriter, tabletSnapshot->Settings.StoreWriterOptions) +
            getDiskSpace(hunkChunkWriter, tabletSnapshot->Settings.HunkWriterOptions);
        auto mediumThrottler = GetBlobMediumWriteThrottler(
            TabletContext_->GetDynamicConfig(),
            tabletSnapshot);

        YT_TLOG_DEBUG("Throttling blobs media write in sorted store flush")
            .With("DiskSpace", totalDiskSpace);

        WaitFor(mediumThrottler->Throttle(totalDiskSpace))
            .ThrowOnError();

        std::optional<TChunkId> hunkChunkId;
        std::optional<i64> hunkChunkDiskSpace;
        if (hunkChunkPayloadWriter->HasHunks()) {
            hunkChunkId = hunkChunkPayloadWriter->GetChunkId();
            hunkChunkDiskSpace = getDiskSpace(hunkChunkWriter, tabletSnapshot->Settings.HunkWriterOptions);
        }

        YT_TLOG_DEBUG("Sorted store flushed")
            .With("StoreId", store->GetId())
            .With("StoreChunkId", storeChunkWriter->GetChunkId())
            .With("StoreChunkDiskSpace", getDiskSpace(storeWriter, tabletSnapshot->Settings.StoreWriterOptions))
            .WithIf(hunkChunkId.has_value(), "HunkChunkId", hunkChunkId)
            .WithIf(hunkChunkDiskSpace.has_value(), "HunkChunkDiskSpace", hunkChunkDiskSpace)
            .With("RowsInStore", rowsInStore)
            .With("FoundCacheRows", cacheUpdateStatistics.FoundRows)
            .With("DiscardedCacheRows", cacheUpdateStatistics.DiscardedRows)
            .With("FailedByMemoryCacheRows", cacheUpdateStatistics.FailedByMemoryRows);

        TStoreFlushResult result;

        {
            auto& descriptor = result.StoresToAdd.emplace_back();
            descriptor.set_store_type(ToProto(EStoreType::SortedChunk));
            ToProto(descriptor.mutable_store_id(), storeChunkWriter->GetChunkId());
            ToProto(descriptor.mutable_backing_store_id(), store->GetId());
            *descriptor.mutable_chunk_meta() = *storeWriter->GetMeta();
            FilterProtoExtensions(descriptor.mutable_chunk_meta()->mutable_extensions(), GetMasterChunkMetaExtensionTagsFilter());
        }

        if (hunkChunkPayloadWriter->HasHunks()) {
            auto& descriptor = result.HunkChunksToAdd.emplace_back();
            ToProto(descriptor.mutable_chunk_id(), hunkChunkPayloadWriter->GetChunkId());
            *descriptor.mutable_chunk_meta() = *hunkChunkPayloadWriter->GetMeta();
            FilterProtoExtensions(descriptor.mutable_chunk_meta()->mutable_extensions(), GetMasterChunkMetaExtensionTagsFilter());
        }

        if (mountConfig->RegisterChunkReplicasOnStoresUpdate) {
            const auto& chunkReplicaCache = TabletContext_->GetChunkReplicaCache();
            chunkReplicaCache->UpdateReplicas(storeChunkWriter->GetChunkId(), NChunkClient::TAllyReplicasInfo::FromChunkWriter(storeChunkWriter));

            if (hunkChunkPayloadWriter->HasHunks()) {
                chunkReplicaCache->UpdateReplicas(hunkChunkWriter->GetChunkId(), NChunkClient::TAllyReplicasInfo::FromChunkWriter(hunkChunkWriter));
            }
        }

        return result;
    });
}

bool TSortedStoreManager::IsFlushNeeded() const
{
    // Unfortunately one cannot rely on IStore::GetRowCount call since
    // the latter is not stable (i.e. may return different values during recovery).
    // But it's always safe to say "yes".
    return true;
}

bool TSortedStoreManager::IsStoreCompactable(IStorePtr store) const
{
    if (store->GetStoreState() != EStoreState::Persistent) {
        return false;
    }

    // NB: Partitioning chunk stores with backing ones may interfere with conflict checking.
    auto sortedChunkStore = store->AsSortedChunk();
    if (sortedChunkStore->GetBackingStore()) {
        return false;
    }

    if (sortedChunkStore->GetCompactionState() != EStoreCompactionState::None) {
        return false;
    }

    return true;
}

bool TSortedStoreManager::IsStoreFlushable(IStorePtr store) const
{
    if (!TStoreManagerBase::IsStoreFlushable(store)) {
        return false;
    }

    // Ensure that stores are being flushed in order.
    auto sortedStore = store->AsSortedDynamic();
    auto flushIndex = sortedStore->GetFlushIndex();
    if (flushIndex == 0) {
        return true;
    }

    YT_VERIFY(!StoreFlushIndexQueue_.empty());
    auto nextFlushIndex = *StoreFlushIndexQueue_.begin();
    YT_VERIFY(flushIndex >= nextFlushIndex);
    return flushIndex == nextFlushIndex;
}

ISortedStoreManagerPtr TSortedStoreManager::AsSorted()
{
    return this;
}

bool TSortedStoreManager::SplitPartition(
    int partitionIndex,
    const std::vector<TLegacyOwningKey>& pivotKeys)
{
    auto* partition = Tablet_->PartitionList()[partitionIndex].get();

    // NB: Set the state back to normal; otherwise if some of the below checks fail, we might get
    // a partition stuck in splitting state forever.
    partition->SetState(EPartitionState::Normal);
    partition->SetAllowedSplitTime(TInstant::Now());

    const auto& mountConfig = Tablet_->GetSettings().MountConfig;
    if (std::ssize(Tablet_->PartitionList()) >= mountConfig->MaxPartitionCount) {
        StructuredLogger_->LogEvent("abort_partition_split")
            .Item("partition_id").Value(partition->GetId())
            .Item("reason").Value("partition_count_limit_exceeded");
        return false;
    }

    DoSplitPartition(partitionIndex, pivotKeys);

    // NB: Initial partition is split into new ones with indexes |[partitionIndex, partitionIndex + pivotKeys.size())|.
    SchedulePartitionsSampling(partitionIndex, partitionIndex + pivotKeys.size());

    return true;
}

void TSortedStoreManager::MergePartitions(
    int firstPartitionIndex,
    int lastPartitionIndex)
{
    for (int index = firstPartitionIndex; index <= lastPartitionIndex; ++index) {
        const auto& partition = Tablet_->PartitionList()[index];
        // See SplitPartition.
        // Currently this code is redundant since there's no escape path below,
        // but we prefer to keep it to make things look symmetric.
        partition->SetState(EPartitionState::Normal);
    }

    DoMergePartitions(firstPartitionIndex, lastPartitionIndex);

    // NB: Initial partitions are merged into a single one with index |firstPartitionIndex|.
    SchedulePartitionsSampling(firstPartitionIndex, firstPartitionIndex + 1);
}

void TSortedStoreManager::UpdatePartitionSampleKeys(
    TPartition* partition,
    const TSharedRange<TLegacyKey>& keys)
{
    YT_VERIFY(keys.Empty() || keys[0] > partition->GetPivotKey());

    auto keyList = New<TSampleKeyList>();
    keyList->Keys = keys;
    partition->SetSampleKeys(keyList);

    const auto* mutationContext = GetCurrentMutationContext();
    partition->SetSamplingTime(mutationContext->GetTimestamp());
}

void TSortedStoreManager::SchedulePartitionSampling(TPartition* partition)
{
    if (!HasMutationContext()) {
        return;
    }

    if (partition->IsEden()) {
        return;
    }

    const auto* mutationContext = GetCurrentMutationContext();
    partition->SetSamplingRequestTime(mutationContext->GetTimestamp());
}

void TSortedStoreManager::SchedulePartitionsSampling(int beginPartitionIndex, int endPartitionIndex)
{
    if (!HasMutationContext()) {
        return;
    }

    const auto* mutationContext = GetCurrentMutationContext();
    for (int index = beginPartitionIndex; index < endPartitionIndex; ++index) {
        Tablet_->PartitionList()[index]->SetSamplingRequestTime(mutationContext->GetTimestamp());
    }
}

void TSortedStoreManager::TrySplitPartitionByAddedStores(
    TPartition* partition,
    std::vector<ISortedStorePtr> addedStores)
{
    std::sort(
        addedStores.begin(),
        addedStores.end(),
        [] (ISortedStorePtr lhs, ISortedStorePtr rhs) {
            auto cmp = CompareRows(lhs->GetMinKey(), rhs->GetMinKey());
            if (cmp != 0) {
                return cmp < 0;
            }
            return lhs->GetId() < rhs->GetId();
        });

    const auto& mountConfig = partition->GetTablet()->GetSettings().MountConfig;

    int formerPartitionStoreCount = std::ssize(partition->Stores()) - std::ssize(addedStores);

    std::vector<TLegacyOwningKey> proposedPivots{partition->GetPivotKey()};
    i64 cumulativeDataSize = 0;
    int cumulativeStoreCount = 0;
    TLegacyOwningKey lastKey = MinKey();

    for (int storeIndex = 0; storeIndex < std::ssize(addedStores); ++storeIndex) {
        const auto& store = addedStores[storeIndex];

        if (store->GetMinKey() < lastKey) {
            return;
        }

        i64 dataSize = store->GetCompressedDataSize();

        bool strongEvidence = cumulativeDataSize >= mountConfig->DesiredPartitionDataSize ||
            cumulativeStoreCount >= mountConfig->OverlappingStoreImmediateSplitThreshold;
        bool weakEvidence = cumulativeDataSize + dataSize > mountConfig->MaxPartitionDataSize ||
            cumulativeStoreCount + formerPartitionStoreCount >= mountConfig->OverlappingStoreImmediateSplitThreshold;

        if (strongEvidence || (weakEvidence && cumulativeDataSize >= mountConfig->MinPartitionDataSize)) {
            if (store->GetMinKey() >= partition->GetPivotKey()) {
                proposedPivots.push_back(store->GetMinKey());
                cumulativeDataSize = 0;
                cumulativeStoreCount = 0;
            }
        }

        cumulativeDataSize += dataSize;
        ++cumulativeStoreCount;
        lastKey = store->GetUpperBoundKey();
    }

    if (proposedPivots.size() > 1) {
        YT_TLOG_DEBUG("Requesting partition split while adding stores")
            .With("PartitionId", partition->GetId())
            .With("SplitFactor", proposedPivots.size());

        partition->RequestImmediateSplit(std::move(proposedPivots));

        Tablet_->GetStructuredLogger()->OnImmediatePartitionSplitRequested(partition);
    }
}

void TSortedStoreManager::DoSplitPartition(int partitionIndex, const std::vector<TLegacyOwningKey>& pivotKeys)
{
    auto backoff = Config_->PartitionSplitMergeBackoffTime;
    Tablet_->SplitPartition(partitionIndex, pivotKeys, backoff);
    if (!IsRecovery()) {
        for (int currentIndex = partitionIndex; currentIndex < partitionIndex + std::ssize(pivotKeys); ++currentIndex) {
            Tablet_->PartitionList()[currentIndex]->StartEpoch();
        }
    }
}

void TSortedStoreManager::DoMergePartitions(int firstPartitionIndex, int lastPartitionIndex)
{
    auto backoff = Config_->PartitionSplitMergeBackoffTime;
    Tablet_->MergePartitions(firstPartitionIndex, lastPartitionIndex, backoff);
    if (!IsRecovery()) {
        Tablet_->PartitionList()[firstPartitionIndex]->StartEpoch();
    }
}

void TSortedStoreManager::StartEpoch(ITabletSlotPtr slot)
{
    TStoreManagerBase::StartEpoch(std::move(slot));

    for (const auto& [storeId, store] : Tablet_->StoreIdMap()) {
        if (store->GetType() == EStoreType::SortedDynamic) {
            auto sortedDynamicStore = store->AsSortedDynamic();
            sortedDynamicStore->SetRowBlockedHandler(CreateRowBlockedHandler(store));
        }
    }

    SchedulePartitionsSampling(0, Tablet_->PartitionList().size());

    Tablet_->ResetTransientConflictHorizonTimestamp();
}

void TSortedStoreManager::StopEpoch()
{
    for (const auto& [storeId, store] : Tablet_->StoreIdMap()) {
        if (store->GetType() == EStoreType::SortedDynamic) {
            store->AsSortedDynamic()->ResetRowBlockedHandler();
        }
    }

    UnleashedBackingStores_.clear();

    TStoreManagerBase::StopEpoch();
}

TSortedDynamicStore::TRowBlockedHandler TSortedStoreManager::CreateRowBlockedHandler(
    const IStorePtr& store)
{
    auto epochInvoker = Tablet_->GetEpochAutomatonInvoker(EAutomatonThreadQueue::Read);

    if (!epochInvoker) {
        return TSortedDynamicStore::TRowBlockedHandler();
    }

    return BIND_NO_PROPAGATE([
        weakThis = MakeWeak(this),
        rawStore = store.Get(),
        invoker = std::move(epochInvoker)
    ] (
        TSortedDynamicRow row,
        TSortedDynamicStore::TConflictInfo conflictInfo,
        TDuration timeout)
    {
        if (auto this_ = weakThis.Lock()) {
            return this_->OnRowBlocked(
                rawStore,
                invoker,
                row,
                conflictInfo,
                timeout);
        }

        return TSortedDynamicStore::TRowBlockedWaitingResult();
    });
}

void TSortedStoreManager::DrainSerializationHeap(
    TLockSerializationState* serializationState,
    int lockIndex,
    bool onAfterSnapshotLoaded)
{
    auto barrierTimestamp = serializationState->PreparedTransactions.empty()
        ? MaxTimestamp
        : serializationState->PreparedTransactions.begin()->PrepareTimestamp;

    while (!serializationState->SerializingTransactions.empty() &&
        serializationState->CommitTimestampOfTopSerializingTransaction() < barrierTimestamp)
    {
        auto transactionToSerialize = serializationState->SerializingTransactions.extract_min();
        auto* transaction = transactionToSerialize.SharedWriteTransaction.Transaction;
        Tablet_->GetTabletWriteManager()->OnTransactionPartCommitted(
            transaction,
            transactionToSerialize.RowRef,
            lockIndex,
            transactionToSerialize.WriteLogIndex,
            onAfterSnapshotLoaded);
    }
}

void TSortedStoreManager::MaybeCleanupSerializationState(
    TSortedDynamicRow row,
    TSerializationStateByLockMap* keySerializationState,
    int lockIndex,
    TLockSerializationState* lockSerializationState)
{
    if (!lockSerializationState->PreparedTransactions.empty() ||
        !lockSerializationState->SerializingTransactions.empty())
    {
        return;
    }

    EraseOrCrash(*keySerializationState, lockIndex);

    if (!keySerializationState->empty())
    {
        return;
    }

    auto schema = Tablet_->GetPhysicalSchema();
    EraseOrCrash(SerializationStateByKey_, TSchemafulSortedDynamicRow{row, *schema});

    // XXX(ponasenko-rs): absl::flat_hash_map does not shrink by itself.
    if (SerializationStateByKey_.size() > 100 && SerializationStateByKey_.size() * 8 < SerializationStateByKey_.capacity()) {
        SerializationStateByKey_.rehash(SerializationStateByKey_.size() * 4);
    }
}

void TSortedStoreManager::CommitPerRowsSerializedLockGroup(
    TTransaction* transaction,
    const TWireWriteCommand& command,
    const TSortedDynamicRowRef& rowRef,
    int lockIndex,
    bool onAfterSnapshotLoaded)
{
    YT_VERIFY(Tablet_->GetSerializationType() == ETabletTransactionSerializationType::PerRow);
    YT_ASSERT(rowRef.StoreManager == this);

    // TODO: Add nodiscard after c++23.
    auto applyCommand = [&] (
        const TSortedDynamicStorePtr& store,
        TSortedDynamicRow dynamicRow)
    {
        bool commandIsPureLock = false;
        Visit(command,
            [&] (const TWriteAndLockRowCommand& command) {
                store->WriteLockGroup(transaction, lockIndex, dynamicRow, command.Row);
                commandIsPureLock = command.Row.GetCount() == static_cast<ui32>(Tablet_->GetPhysicalSchema()->GetKeyColumnCount());
            },
            [&] (auto) { YT_ABORT(); });

        return commandIsPureLock;
    };

    if (rowRef.Store == ActiveStore_) {
        bool commandIsPureLock = applyCommand(ActiveStore_, rowRef.Row);
        ActiveStore_->CommitPerRowsSerializedLockGroup(
            transaction,
            rowRef.Row,
            ELockType::SharedWrite,
            lockIndex,
            commandIsPureLock,
            onAfterSnapshotLoaded);
    } else {
        YT_VERIFY(!onAfterSnapshotLoaded);

        // Applying command will destroy locks to be migrated, so it is important to migrate first.
        auto migratedRow = ActiveStore_->MigrateSharedWriteLockedLockGroup(
            transaction,
            rowRef.Row,
            lockIndex);

        bool commandIsPureLock = applyCommand(rowRef.Store, rowRef.Row);
        rowRef.Store->CommitPerRowsSerializedLockGroup(
            transaction,
            rowRef.Row,
            ELockType::SharedWrite,
            lockIndex,
            commandIsPureLock,
            onAfterSnapshotLoaded);

        CheckForUnlockedStore(rowRef.Store);

        commandIsPureLock = applyCommand(ActiveStore_, migratedRow);
        ActiveStore_->CommitPerRowsSerializedLockGroup(
            transaction,
            migratedRow,
            ELockType::SharedWrite,
            lockIndex,
            commandIsPureLock,
            onAfterSnapshotLoaded);
    }

    transaction->DecrementPartsLeftToPerRowSerialize();
}

TSortedDynamicStore::TRowBlockedWaitingResult TSortedStoreManager::OnRowBlocked(
    IStore* store,
    IInvokerPtr invoker,
    TSortedDynamicRow row,
    TSortedDynamicStore::TConflictInfo conflictInfo,
    TDuration timeout)
{
    return WaitFor(
        BIND(
            &TSortedStoreManager::WaitOnBlockedRow,
            MakeStrong(this),
            MakeStrong(store),
            row,
            conflictInfo,
            timeout)
        .AsyncVia(std::move(invoker))
        .Run())
    .ValueOrThrow();
}

TSortedDynamicStore::TRowBlockedWaitingResult TSortedStoreManager::WaitOnBlockedRow(
    IStorePtr /*store*/,
    TSortedDynamicRow row,
    TSortedDynamicStore::TConflictInfo conflictInfo,
    TDuration timeout)
{
    const auto& lock = row.BeginLocks(Tablet_->GetPhysicalSchema()->GetKeyColumnCount())[conflictInfo.LockIndex];
    const auto* transaction = lock.PreparedTransaction;

    TSortedDynamicStore::TRowBlockedWaitingResult result;

    if (!transaction) {
        return result;
    }

    if (lock.PrepareTimestamp.load() >= conflictInfo.ReadTimestamp) {
        return result;
    }

    auto transactionId = transaction->GetId();
    YT_TLOG_DEBUG("Waiting on blocked row")
        .With("Key", RowToKey(*Tablet_->GetPhysicalSchema(), row))
        .With("LockIndex", conflictInfo.LockIndex)
        .With("TransactionId", transactionId)
        .With("ReadTimestamp", conflictInfo.ReadTimestamp)
        .With("Timeout", timeout);

    // When waiting for a per-row serializing transaction row can become ready to read
    // even if transaction is not totally finished.
    if (Tablet_->GetSerializationType() == ETabletTransactionSerializationType::PerRow) {
        const auto& mountConfig = Tablet_->GetSettings().MountConfig;
        timeout = std::min(timeout, mountConfig->PerRowSerializationBlockedRowWaitQuantum);
    }

    auto waitResult = WaitFor(transaction->GetFinished().WithTimeout(timeout));
    if (!waitResult.IsOK() && waitResult.GetCode() != NYT::EErrorCode::Timeout) {
        THROW_ERROR(std::move(waitResult));
    }

    result.TransactionId = transactionId;
    return result;
}

bool TSortedStoreManager::IsOverflowRotationNeeded() const
{
    if (!IsRotationPossible()) {
        return false;
    }

    const auto& mountConfig = Tablet_->GetSettings().MountConfig;
    auto threshold = mountConfig->DynamicStoreOverflowThreshold;
    if (ActiveStore_->GetMaxDataWeight() >= threshold * mountConfig->MaxDynamicStoreRowDataWeight) {
        return true;
    }

    return TStoreManagerBase::IsOverflowRotationNeeded();
}

TError TSortedStoreManager::CheckOverflow() const
{
    const auto& mountConfig = Tablet_->GetSettings().MountConfig;
    if (ActiveStore_ && ActiveStore_->GetMaxDataWeight() >= mountConfig->MaxDynamicStoreRowDataWeight) {
        return TError("Maximum row data weight limit reached")
            .With("store_id", ActiveStore_->GetId())
            .With("key", RowToKey(*Tablet_->GetPhysicalSchema(), ActiveStore_->GetMaxDataWeightWitnessKey()))
            .With("data_weight", ActiveStore_->GetMaxDataWeight())
            .With("data_weight_limit", mountConfig->MaxDynamicStoreRowDataWeight);
    }

    return TStoreManagerBase::CheckOverflow();
}

std::vector<TUnversionedRow> TSortedStoreManager::GetSerializationStateKeysSample() const
{
    static_assert(std::ranges::sized_range<decltype(SerializationStateByKey_)>);

    auto range = std::ranges::views::keys(SerializationStateByKey_)
        | std::views::take(100);

    return RangeTo<std::vector<TUnversionedRow>>(std::move(range));
}

void TSortedStoreManager::AddUnleashedBackingStore(TSortedDynamicStorePtr unleashedBackingStore)
{
    InsertOrCrash(
        UnleashedBackingStores_,
        std::pair{unleashedBackingStore->GetId(), unleashedBackingStore});

    YT_TLOG_DEBUG("Added unleashed backing store")
        .With("StoreId", unleashedBackingStore->GetId())
        .With("UnleashedBackingStoreCount", UnleashedBackingStores_.size());

    YT_TLOG_ALERT_IF(UnleashedBackingStores_.size() >= CriticalUnleashedStoreCount, "Too many unleashed backing stores")
        .With("UnleashedBackingStoreCount", UnleashedBackingStores_.size())
        .With("CriticalUnleashedStoreCount", CriticalUnleashedStoreCount);
}

void TSortedStoreManager::ReleaseUnleashedBackingStore(
    TDynamicStoreId unleashedBackingStoreId,
    TRevision expectedMountRevision)
{
    auto it = UnleashedBackingStores_.find(unleashedBackingStoreId);

    if (it == UnleashedBackingStores_.end()) {
        // This branch should be quite rare.
        // It is known to be used if while ReleaseUnleashedBackingStoreWeak callback was waiting to execute
        // tablet was unmounted and mounted back to the same cell.

        YT_TLOG_DEBUG("Could not find unleashed backing store by its id")
            .With("StoreId", unleashedBackingStoreId)
            .With("UnleashedBackingStoreCount", UnleashedBackingStores_.size());

        return;
    }

    Tablet_->AdvanceTransientConflictHorizonTimestamp(it->second->GetMaxTimestamp(), expectedMountRevision);

    UnleashedBackingStores_.erase(it);

    YT_TLOG_DEBUG("Removed unleashed backing store")
        .With("StoreId", unleashedBackingStoreId)
        .With("UnleashedBackingStoreCount", UnleashedBackingStores_.size());
}

TSortedStoreManager::TSerializationStateByLockMap* TSortedStoreManager::FindKeySerializationState(TSortedDynamicRow row)
{
    auto schema = Tablet_->GetPhysicalSchema();

    auto it = SerializationStateByKey_.find(TSchemafulSortedDynamicRow{row, *schema});

    if (it != SerializationStateByKey_.end()) {
        if (SortedStoreSerializationStateProbabilisticVerificationNeeded()) {
            YT_VERIFY(RowToKey(*schema, row) == it->first);
        }
        return &it->second;
    } else {
        return nullptr;
    }
}

TSortedStoreManager::TSerializationStateByLockMap& TSortedStoreManager::GetOrCreateKeySerializationState(TSortedDynamicRow row)
{
    auto schema = Tablet_->GetPhysicalSchema();

    if (auto it = SerializationStateByKey_.find(TSchemafulSortedDynamicRow{row, *schema}); it != SerializationStateByKey_.end()) {
        if (SortedStoreSerializationStateProbabilisticVerificationNeeded()) {
            YT_VERIFY(RowToKey(*schema, row) == it->first);
        }

        return it->second;
    } else {
        auto key = RowToKey(*schema, row);

        if (SortedStoreSerializationStateProbabilisticVerificationNeeded()) {
            YT_VERIFY(SerializationStateByKey_.find(key) == SerializationStateByKey_.end());
        }

        return SerializationStateByKey_[key];
    }
}

bool TSortedStoreManager::SortedStoreSerializationStateProbabilisticVerificationNeeded() const
{
    const auto& mountConfig = Tablet_->GetSettings().MountConfig;
    return RandomNumber<double>() <= mountConfig->Testing.SortedStoreManagerRowHashCheckProbability;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
