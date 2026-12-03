#include "tablet_write_manager.h"

#include "backup_manager.h"
#include "config.h"
#include "hunk_lock_manager.h"
#include "hunks_serialization.h"
#include "private.h"
#include "replication_stream_manager.h"
#include "serialize.h"
#include "sorted_dynamic_store.h"
#include "sorted_store_manager.h"
#include "store_manager.h"
#include "tablet.h"
#include "transaction.h"
#include "transaction_manager.h"

#include <yt/yt/server/lib/hive/helpers.h>

#include <yt/yt/server/lib/hydra/hydra_manager.h>
#include <yt/yt/server/lib/hydra/mutation_context.h>

#include <yt/yt/server/lib/tablet_node/config.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/core/misc/codicil.h>

namespace NYT::NTabletNode {

using namespace NChaosClient;
using namespace NConcurrency;
using namespace NHiveServer;
using namespace NHydra;
using namespace NObjectClient;
using namespace NServer;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

struct TTabletWriterPoolTag
{ };

////////////////////////////////////////////////////////////////////////////////

namespace {

DEFINE_ENUM(EWriteLockingMode,
    (Lockless)
    (Locked)
    (Delayed)
);

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TTabletWriteManager
    : public ITabletWriteManager
{
public:
    TTabletWriteManager(
        TTablet* tablet,
        ITabletContext* tabletContext)
        : Tablet_(tablet)
        , Context_(tabletContext)
        , Host_(Context_->GetTabletWriteManagerHost().Get())
        , Logger(TabletNodeLogger().WithTag("TabletId", Tablet_->GetId()))
    {
        // May be null in unittests.
        if (const auto& memoryUsageTracker = Context_->GetNodeMemoryUsageTracker()) {
            WriteLogsMemoryTrackerGuard_ = TMemoryUsageTrackerGuard::Acquire(
                memoryUsageTracker->WithCategory(EMemoryCategory::TabletDynamic),
                0 /*size*/,
                MemoryUsageGranularity);
        }
    }

    TWriteContext TransientWriteRows(
        TTransaction* transaction,
        IWireWriteCommandsReader* reader,
        EAtomicity atomicity,
        bool versioned,
        TReplicationStreamId replicationStreamId,
        int rowCount,
        i64 dataWeight) override
    {
        auto context = atomicity == EAtomicity::None
            ? TWriteContext{}
            : CreateWriteContext(transaction);
        context.Phase = EWritePhase::Prelock;

        if (transaction) {
            ReplicationStreamManager_.TryAcquireFence(
                replicationStreamId,
                transaction->GetId())
                .ThrowOnError();
        }

        auto lockless =
            atomicity == EAtomicity::None ||
            Tablet_->IsPhysicallyOrdered() ||
            Tablet_->IsPhysicallyLog() ||
            versioned;
        context.Lockless = lockless;

        const auto& storeManager = Tablet_->GetStoreManager();
        if (lockless) {
            // Skip the whole message.
            while (!reader->IsFinished()) {
                reader->NextCommand(Tablet_->IsVersionedWriteUnversioned());
            }
            context.RowCount = rowCount;
            context.DataWeight = dataWeight;
        } else {
            // Fail of a non-lockless (physically sorted) ExecuteWrites could only happen because of a lock conflict.
            // In that case conflict info will be written to the context and processed by TTabletCellWriteManager::Write.
            Y_UNUSED(storeManager->ExecuteWrites(reader, &context));
        }

        return context;
    }

    void AtomicLeaderWriteRows(
        TTransaction* transaction,
        TTransactionGeneration generation,
        const TTransactionWriteRecord& writeRecord,
        TReplicationStreamId replicationStreamId,
        bool lockless) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        // Note that the scope below affects only the transient state.
        // As a consequence, if the transient generation was promoted ahead of us, we should not do
        // anything here.
        auto writeContext = CreateWriteContext(transaction);
        if (transaction->GetTransientGeneration() == generation && !lockless) {
            auto lockState = GetOrCreateTransactionLockState(transaction->GetId());
            auto& prelockedRows = lockState->PrelockedRows;

            // Geometric reserve: LockedRows accumulates across write records, so an exact reserve would degrade to O(n^2).
            auto& lockedRows = *writeContext.LockedRows;
            if (size_t needed = lockedRows.size() + writeRecord.RowCount; needed > lockedRows.capacity()) {
                lockedRows.reserve(std::max(needed, lockedRows.capacity() * 2));
            }
            for (int index = 0; index < writeRecord.RowCount; ++index) {
                YT_ASSERT(!prelockedRows.empty());
                auto rowRef = prelockedRows.front();
                prelockedRows.pop();
                if (Host_->ValidateAndDiscardRowRef(rowRef)) {
                    rowRef.StoreManager->ConfirmRow(&writeContext, rowRef);
                }
            }

            if (writeContext.HasSharedWriteLocks) {
                transaction->SetHasSharedWriteLocks(true);
            }

            YT_TLOG_DEBUG("Prelocked rows confirmed")
                .With("TransactionId", transaction->GetId())
                .With("RowCount", writeRecord.RowCount);
        }

        EnqueueTransactionWriteRecord(
            transaction,
            writeRecord,
            lockless ? EWriteLockingMode::Lockless : EWriteLockingMode::Locked);

        if (replicationStreamId) {
            ReplicationStreamManager_.VerifyFence(replicationStreamId, transaction->GetId());
            PersistReplicationStreamId(replicationStreamId, transaction->GetId());
        }
    }

    void AtomicFollowerWriteRows(
        TTransaction* transaction,
        const TTransactionWriteRecord& writeRecord,
        TReplicationStreamId replicationStreamId,
        bool lockless) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        if (!lockless) {
            LockRows(transaction, writeRecord);
        }

        EnqueueTransactionWriteRecord(
            transaction,
            writeRecord,
            lockless ? EWriteLockingMode::Lockless : EWriteLockingMode::Locked);

        if (replicationStreamId) {
            AcquireReplicationFenceOrCrash(replicationStreamId, transaction->GetId());
            PersistReplicationStreamId(replicationStreamId, transaction->GetId());
        }
    }

    void NonAtomicWriteRows(
        TTransactionId transactionId,
        const TTransactionWriteRecord& writeRecord,
        bool isLeader) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        TWriteContext context{
            .Phase = EWritePhase::Commit,
            .CommitTimestamp = TimestampFromTransactionId(transactionId),
            .HunkChunksInfo = writeRecord.HunkChunksInfo
        };
        const auto& storeManager = Tablet_->GetStoreManager();

        auto wrapper = TWireWriteCommandsReaderAdapter(writeRecord.WriteCommands.Commands());
        YT_VERIFY(storeManager->ExecuteWrites(&wrapper, &context));
        YT_VERIFY(writeRecord.RowCount == context.RowCount);

        if (isLeader) {
            auto counters = Tablet_->GetTableProfiler()->GetCommitCounters(GetCurrentProfilingUser());
            counters->RowCount.Increment(writeRecord.RowCount);
            counters->DataWeight.Increment(writeRecord.DataWeight);
        }

        FinishCommit(/*transaction*/ nullptr, transactionId, context.CommitTimestamp);

        YT_TLOG_DEBUG("Non-atomic rows committed")
            .With("TransactionId", transactionId)
            .With("RowCount", writeRecord.RowCount)
            .With("WriteRecordSize", writeRecord.GetByteSize())
            .With("ActualTimestamp", context.CommitTimestamp);
    }

    void WriteDelayedRows(
        TTransaction* transaction,
        const TTransactionWriteRecord& writeRecord) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto persistentState = transaction->GetPersistentState();
        if (persistentState != ETransactionState::PersistentCommitPrepared && persistentState != ETransactionState::CommitPending) {
            YT_TLOG_ALERT(
                "Unexpected transaction state during delayed write; skipping")
                .With(Tablet_->GetLoggingTags())
                .With("TransactionId", FormatTransactionId(transaction->GetId(), transaction->GetExternalizationToken()))
                .With("TransientState", transaction->GetTransientState())
                .With("PersistentState", transaction->GetPersistentState());
        }

        EnqueueTransactionWriteRecord(
            transaction,
            writeRecord,
            EWriteLockingMode::Delayed);
    }

    void OnTransactionPrepared(TTransaction* transaction, bool persistent) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext() == persistent);

        auto codicilGuard = MakeCodicilGuard();

        // Fast path.
        if (!HasWriteState(transaction->GetId())) {
            return;
        }

        PrepareLockedRows(transaction);
        PrepareLocklessRows(transaction, persistent);

        InsertPreparedTransactionToBarrier(transaction);

        if (!persistent) {
            return;
        }

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        YT_VERIFY(!std::exchange(writeLogState->RowsPrepared, true));

        if (Tablet_->GetSerializationType() == ETabletTransactionSerializationType::PerRow) {
            FreezeWriteLog(&writeLogState->LockedWriteLog);
        }

        if (IsReplicatorWrite(transaction) &&
            Tablet_->GetBackupCheckpointTimestamp() &&
            !writeLogState->LocklessWriteLog.Empty())
        {
            auto checkpointTimestamp = Tablet_->GetBackupCheckpointTimestamp();
            auto backupStage = Tablet_->GetBackupStage();
            if (transaction->GetStartTimestamp() <= checkpointTimestamp &&
                (backupStage == EBackupStage::AwaitingReplicationFinish ||
                    backupStage == EBackupStage::RespondedToMasterSuccess))
            {
                // It is obviously possible to receive a transaction with start_ts < checkpoint_ts even
                // after tablet has passed backup checkpoint. What is less obvious is that max_allowed_commit_timestamp
                // set by replicator cannot save us from such transaction being committed as it may have
                // commit_ts < checkpoint_ts: replication transactions and barrier timestamp use different
                // clocks, so needed happened-before relation cannot be established. We must reject such
                // transaction in any case.
                //
                // Hopefully, per-tablet barrier timestamps will allow for a cleaner code.
                THROW_ERROR_EXCEPTION("Cannot replicate rows into tablet %v since it has already passed "
                    "backup checkpoint and transaction start timestamp is less than checkpoint timestamp",
                    Tablet_->GetId())
                    .With("start_timestamp", transaction->GetStartTimestamp())
                    .With("checkpoint_timestamp", Tablet_->GetBackupCheckpointTimestamp());
            }
        }
    }

    void OnTransactionCommitted(TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto codicilGuard = MakeCodicilGuard();

        const auto& mountConfig = Tablet_->GetSettings().MountConfig;
        if (auto delay = mountConfig->Testing.SyncDelayInWriteTransactionCommit) {
            YT_TLOG_DEBUG("Started sleeping in transaction commit")
                .With(Tablet_->GetLoggingTags())
                .With("TransactionId", transaction->GetId());

            Sleep(delay);

            YT_TLOG_DEBUG("Finished sleeping in transaction commit")
                .With(Tablet_->GetLoggingTags())
                .With("TransactionId", transaction->GetId());
        }

        // Fast path.
        if (!HasWriteState(transaction->GetId())) {
            return;
        }

        auto commitTimestamp = transaction->GetCommitTimestamp();

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        YT_VERIFY(!std::exchange(writeLogState->SomeRowsCommitted, true));

        writeLogState->BuildDelayedWriteMapping(Logger, transaction->GetId(), Tablet_);

        auto lockState = GetOrCreateTransactionLockState(transaction->GetId());

        YT_VERIFY(lockState->PrelockedRows.empty());

        auto updateProfileCounters = [&] (const TTransactionWriteLog& log) {
            for (const auto& record : log) {
                auto counters = Tablet_->GetTableProfiler()->GetCommitCounters(GetCurrentProfilingUser());
                counters->RowCount.Increment(record.RowCount);
                counters->DataWeight.Increment(record.DataWeight);
            }
        };
        updateProfileCounters(writeLogState->LocklessWriteLog);
        updateProfileCounters(writeLogState->LockedWriteLog);
        updateProfileCounters(writeLogState->GetDelayedWriteLog());

        if (!NeedsSortedSharedWriteSerialization(transaction)) {
            CommitLockedRows(transaction);
        }

        if (NeedsLocklessSerialization(transaction)) {
            TCompactVector<TTableReplicaInfo*, 16> syncReplicas;
            for (const auto& writeRecord : writeLogState->LocklessWriteLog) {
                Tablet_->UpdateLastWriteTimestamp(commitTimestamp);

                for (auto replicaId : writeRecord.SyncReplicaIds) {
                    if (auto* replicaInfo = Tablet_->FindReplicaInfo(replicaId)) {
                        syncReplicas.push_back(replicaInfo);
                    }
                }
            }

            SortUnique(syncReplicas);
            for (auto* replicaInfo : syncReplicas) {
                const auto* tablet = replicaInfo->GetTablet();
                auto oldCurrentReplicationTimestamp = replicaInfo->GetCurrentReplicationTimestamp();
                auto newCurrentReplicationTimestamp = std::max(oldCurrentReplicationTimestamp, commitTimestamp);
                replicaInfo->SetCurrentReplicationTimestamp(newCurrentReplicationTimestamp);
                YT_TLOG_DEBUG("Sync replicated rows committed")
                    .With("TransactionId", transaction->GetId())
                    .With("ReplicaId", replicaInfo->GetId())
                    .WithFormat("CurrentReplicationTimestamp", "%v -> %v", oldCurrentReplicationTimestamp, newCurrentReplicationTimestamp)
                    .With("TotalRowCount", tablet->GetTotalRowCount());
            }

            if (!syncReplicas.empty()) {
                Host_->AdvanceReplicatedTrimmedRowCount(Tablet_, transaction);
            }
        } else {
            CommitLocklessRows(transaction, /*delayed*/ false);
        }

        ReplicationStreamManager_.ReleaseFence(transaction->GetId());

        if (NeedsSerialization(transaction)) {
            YT_TLOG_DEBUG("Transaction requires serialization in tablet")
                .With("TransactionId", transaction->GetId());

            if (Tablet_->GetSerializationType() == ETabletTransactionSerializationType::PerRow) {
                YT_VERIFY(Tablet_->IsPhysicallySorted());

                auto partCountBefore = transaction->GetPartsLeftToPerRowSerialize();

                StartSerializingLockedRows(transaction, /*onAfterSnapshotLoaded*/ false);

                auto partsAddedInTablet = transaction->GetPartsLeftToPerRowSerialize() - partCountBefore;
                YT_ASSERT(partsAddedInTablet >= 0);

                // All parts related to current tablet can be already serialized.
                if (partsAddedInTablet > 0) {
                    transaction->PerRowSerializingTabletIds().insert(Tablet_->GetId());
                } else {
                    OnTransactionFinished(transaction);
                }
            } else {
                transaction->CoarseSerializingTabletIds().insert(Tablet_->GetId());
            }
        } else {
            OnTransactionFinished(transaction);
        }
    }

    void OnTransactionAborted(TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto codicilGuard = MakeCodicilGuard();

        AbortLocklessRows(transaction);
        AbortLockedRows(transaction);
        AbortPrelockedRows(transaction);
        ReplicationStreamManager_.ReleaseFence(transaction->GetId());

        OnTransactionFinished(transaction);
    }

    void OnTransactionCoarselySerialized(TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto codicilGuard = MakeCodicilGuard();

        auto lockState = GetOrCreateTransactionLockState(transaction->GetId());
        YT_VERIFY(lockState->PrelockedRows.empty());

        if (lockState->LockedRows.empty()) {
            CommitLocklessRows(transaction, /*delayed*/ true);
        } else {
            CommitLockedRows(transaction);
        }

        EraseOrCrash(transaction->CoarseSerializingTabletIds(), Tablet_->GetId());
        YT_VERIFY(!NeedsSerialization(transaction));

        OnTransactionFinished(transaction);
    }

    void OnTransactionPerRowSerialized(TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        auto lockState = GetOrCreateTransactionLockState(transaction->GetId());

        YT_VERIFY(lockState->PrelockedRows.empty());
        auto& lockedRows = lockState->LockedRows;
        auto& writeLog = writeLogState->LockedWriteLog;

        DropTransactionWriteLog(transaction, &writeLog);
        lockedRows.clear();

        EraseOrCrash(transaction->PerRowSerializingTabletIds(), Tablet_->GetId());
        YT_VERIFY(!NeedsSerialization(transaction));

        OnTransactionFinished(transaction);
    }

    // TODO(ponasenko-rs): Remove notion of lockIndex from tablet write manager.
    void OnTransactionPartCommitted(
        TTransaction* transaction,
        const TSortedDynamicRowRef& rowRef,
        int lockIndex,
        TOpaqueWriteLogIndex writeLogIndex,
        bool onAfterSnapshotLoaded) override
    {
        auto writeLogState = FindTransactionWriteLogState(transaction->GetId());
        const auto& writeLog = writeLogState->LockedWriteLog;
        const auto& batchIt = writeLog[writeLogIndex.CommandBatchIndex];
        const auto& command = batchIt.WriteCommands.Commands()[writeLogIndex.CommandIndexInBatch];

        rowRef.StoreManager->CommitPerRowsSerializedLockGroup(
            transaction,
            EnrichDelayedWriteCommand(
                command,
                Tablet_->GetPhysicalSchema()->GetKeyColumnCount(),
                writeLogState->GetDelayedWriteMappingOrCrash(),
                transaction->GetId()),
            rowRef,
            lockIndex,
            onAfterSnapshotLoaded);

        // During snapshot loading, other tablets and transactions may not have
        // reconstructed their pending parts yet.
        if (!onAfterSnapshotLoaded && transaction->GetPartsLeftToPerRowSerialize() == 0) {
            const auto& transactionManager = Host_->GetTransactionManager();
            transactionManager->PerRowSerialized(transaction);
        }
    }

    void OnTransactionTransientReset(TTransaction* transaction, TTimestamp transientPrepareTimestamp) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (!Tablet_->GetStoreManager()) {
            // NB: OnStopLeading can be called prior to OnAfterSnapshotLoaded.
            // In this case, tablet does not have store manager initialized and
            // relock cannot be performed, however no rows are actually locked, so
            // we can just do nothing.
            if (auto lockState = FindTransactionLockState(transaction->GetId())) {
                YT_VERIFY(lockState->PrelockedRows.empty());
                YT_VERIFY(lockState->LockedRows.empty());
                YT_VERIFY(!transaction->GetTransient());
            }

            return;
        }

        if (transientPrepareTimestamp != NullTimestamp && FindTransactionLockState(transaction->GetId())) {
            UnprepareLockedRows(transaction, transientPrepareTimestamp);
        }

        // TODO: Some keys may be both prelocked and referenced in write log
        // in different generations, so this code is incorrect if tablet write
        // retries are enabled.
        // NB: AbortPrelockedRows may create a transient lock state even if it does not exist.
        // This is not desired for transactions that have finished in this tablet but await
        // serialization in other tables. Calling OnTransactionTransientReset for such a
        // transaction would resurrect the transient lock state for this tablet otherwise.
        if (FindTransactionLockState(transaction->GetId())) {
            AbortPrelockedRows(transaction);
        }

        // COMPAT(ifsmirnov)
        // If the transaction is transient, it is going to be removed, so we drop its lock state.
        // However, in some cases, the transaction may itself be persistent but have no persistent
        // log state on the tablet. Its lock state may be absent as well. Consider these cases:
        // - the transaction never had any lock state (e.g. a replication transaction);
        // - the transaction was already committed on this tablet but is awaiting serialization
        //   on other tablets;
        // - the transaction was made persistent on another tablet but not on this one.
        // In any case, we still treat it as transient and drop its lock state.
        if (Host_->GetDynamicConfig()->TabletCellWriteManager->DetectTransientTransactionsPerTablet) {
            if (!TransactionIdToWriteLogState_.contains(transaction->GetId())) {
                TransactionIdToLockState_.erase(transaction->GetId());
            }
        } else {
            if (transaction->GetTransient()) {
                EraseOrCrash(TransactionIdToLockState_, transaction->GetId());
            }
        }

        // COMPAT(tea-mur): Merge with the block above once
        // DetectTransientTransactionsPerTablet is enabled everywhere.
        if (!TransactionIdToWriteLogState_.contains(transaction->GetId())) {
            ReplicationStreamManager_.ReleaseFence(transaction->GetId());
        }
    }

    void OnTransientGenerationPromoted(TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        AbortPrelockedRows(transaction);
        AbortLockedRows(transaction);
        ReplicationStreamManager_.ReleaseFence(transaction->GetId());
    }

    void OnPersistentGenerationPromoted(TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        DropTransactionWriteLogs(transaction);
    }

    bool NeedsSerialization(TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return NeedsLocklessSerialization(transaction) || NeedsSortedSharedWriteSerialization(transaction);
    }

    void UpdateReplicationProgress(TTransaction* transaction) override
    {
        YT_VERIFY(transaction->Actions().empty());

        auto commitTimestamp = transaction->GetCommitTimestamp();

        auto progress = Tablet_->RuntimeData()->ReplicationProgress.Acquire();
        auto maxTimestamp = GetReplicationProgressMaxTimestamp(*progress);
        if (maxTimestamp >= commitTimestamp) {
            YT_TLOG_ALERT("Tablet replication progress is beyond current serialized transaction commit timestamp")
                .With("TabletId", Tablet_->GetId())
                .With("TransactionId", transaction->GetId())
                .With("CommitTimestamp", commitTimestamp)
                .With("MaxReplicationProgressTimestamp", maxTimestamp)
                .With("ReplicationProgress", static_cast<TReplicationProgress>(*progress));
        } else {
            auto newProgress = AdvanceReplicationProgress(*progress, commitTimestamp);
            progress = New<TRefCountedReplicationProgress>(std::move(newProgress));
            Tablet_->RuntimeData()->ReplicationProgress.Store(progress);

            YT_TLOG_DEBUG("Replication progress updated")
                .With("TabletId", Tablet_->GetId())
                .With("TransactionId", transaction->GetId())
                .With("ReplicationProgress", static_cast<TReplicationProgress>(*progress));
        }
    }

    void BuildOrchidYson(TTransaction* transaction, IYsonConsumer* consumer) override
    {
        auto lockState = FindTransactionLockState(transaction->GetId());
        auto writeLogState = FindTransactionWriteLogState(transaction->GetId());
        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("locked_row_count").Value(lockState ? lockState->LockedRows.size() : 0)
                .Item("prelocked_row_count").Value(lockState ? lockState->PrelockedRows.size() : 0)
                .Item("locked_write_log_size").Value(writeLogState ? writeLogState->LockedWriteLog.Size() : 0)
                .Item("lockless_write_log_size").Value(writeLogState ? writeLogState->LocklessWriteLog.Size() : 0)
                .Item("replication_stream_id").Value(ReplicationStreamManager_.FindStream(transaction->GetId()))
            .EndMap();
    }

    void OnTransactionFinished(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        YT_VERIFY(
            transaction->GetPersistentState() == ETransactionState::Committed ||
            transaction->GetPersistentState() == ETransactionState::Serialized ||
            transaction->GetPersistentState() == ETransactionState::Aborted);

        if (transaction->GetPersistentState() != ETransactionState::Aborted) {
            FinishCommit(transaction, transaction->GetId(), transaction->GetCommitTimestamp());
        }

        Tablet_->RecomputeReplicaStatuses();

        RemovePreparedTransactionFromBarrier(transaction);
        DropTransactionWriteLogs(transaction);
        TransactionIdToWriteLogState_.erase(transaction->GetId());
        TransactionIdToLockState_.erase(transaction->GetId());

        YT_TLOG_DEBUG("Transaction finished in tablet")
            .With("TransactionId", transaction->GetId());
    }

    bool HasUnfinishedTransientTransactions() const override
    {
        return !TransactionIdToLockState_.empty();
    }

    bool HasUnfinishedPersistentTransactions() const override
    {
        return !TransactionIdToWriteLogState_.empty();
    }

    THashSet<TTransactionId> GetAffectingTransactionIds() const override
    {
        THashSet<TTransactionId> result;
        for (const auto& [transactionId, _] : TransactionIdToLockState_) {
            result.insert(transactionId);
        }
        for (const auto& [transactionId, _] : TransactionIdToWriteLogState_) {
            result.insert(transactionId);
        }
        return result;
    }

    bool HasWriteState(TTransaction* transaction) const override
    {
        return TransactionIdToWriteLogState_.contains(transaction->GetId()) ||
            TransactionIdToLockState_.contains(transaction->GetId());
    }

    TTransactionId FindReplicationStreamFence(
        TReplicationStreamId replicationStreamId) const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return ReplicationStreamManager_.FindFence(replicationStreamId);
    }

    void StartEpoch() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        // NB: Could be null in tests.
        if (!Host_) {
            return;
        }

        auto externalizationToken = GetTransactionExternalizationToken();

        const auto& transactionManager = Host_->GetTransactionManager();
        for (const auto& [transactionId, _] : TransactionIdToWriteLogState_) {
            auto* transaction = transactionManager->GetPersistentTransaction(transactionId, externalizationToken);
            if (transaction->WasDefinitelyPrepared()) {
                InsertPreparedTransactionToBarrier(transaction);
            }
        }
    }

    void StopEpoch() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        for (const auto& [_, lockState] : TransactionIdToLockState_) {
            lockState->PreparedBarrierCookie = InvalidAsyncBarrierCookie;
        }

        const auto& runtimeData = Tablet_->RuntimeData();
        runtimeData->PreparedTransactionBarrier.Clear(TError("Epoch stopped"));
    }

    void Clear() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ValidateAccountedWriteLogMemory();

        TransactionIdToLockState_.clear();
        TransactionIdToWriteLogState_.clear();
        ReplicationStreamManager_.Clear();

        WriteLogsMemoryTrackerGuard_.SetSize(0);
        Tablet_->RuntimeData()->DynamicMemoryUsagePerType[ETabletDynamicMemoryType::WriteLogs].store(
            0,
            std::memory_order::relaxed);

        Tablet_->SetPendingUserWriteRecordCount(0);
        Tablet_->SetPendingReplicatorWriteRecordCount(0);
    }

    void Save(TSaveContext& context) const override
    {
        using NYT::Save;

        TMapSerializer<TDefaultSerializer, TNonNullableIntrusivePtrSerializer<TDefaultSerializer>>::Save(context, TransactionIdToWriteLogState_);
    }

    void Load(TLoadContext& context) override
    {
        using NYT::Load;

        TMapSerializer<TDefaultSerializer, TNonNullableIntrusivePtrSerializer<TDefaultSerializer>>::Load(context, TransactionIdToWriteLogState_);
    }

    TCallback<void(TSaveContext&)> AsyncSave() override
    {
        std::vector<std::pair<TTransactionId, TCallback<void(TSaveContext&)>>> transactions;
        transactions.reserve(TransactionIdToWriteLogState_.size());
        for (const auto& [transactionId, writeLogState] : TransactionIdToWriteLogState_) {
            transactions.emplace_back(transactionId, writeLogState->AsyncSave());
        }

        return BIND([transactions = std::move(transactions)] (TSaveContext& context) mutable {
            using NYT::Save;

            SortBy(transactions, [] (const auto& pair) { return pair.first; });
            for (const auto& [transactionId, callback] : transactions) {
                Save(context, transactionId);
                callback(context);
            }
        });
    }

    void AsyncLoad(TLoadContext& context) override
    {
        using NYT::Load;

        // NB: Tablet_->TableSchemaData() will be initialized in TTablet::Initialize (later).
        context.CurrentTabletWriteManagerSchemaData = IWireProtocolReader::GetSchemaData(*Tablet_->GetTableSchema());
        context.CurrentTabletVersionedWriteIsUnversioned = Tablet_->IsVersionedWriteUnversioned();
        auto guard = Finally([&context](){
            context.CurrentTabletWriteManagerSchemaData.clear();
            context.CurrentTabletVersionedWriteIsUnversioned = false;
        });

        for (int index = 0; index < std::ssize(TransactionIdToWriteLogState_); ++index) {
            auto transactionId = Load<TTransactionId>(context);
            const auto& writeLogState = GetOrCrash(TransactionIdToWriteLogState_, transactionId);
            auto lockedGuard = TWriteLogMemoryAccountingGuard(this, writeLogState->LockedWriteLog);
            auto locklessGuard = TWriteLogMemoryAccountingGuard(this, writeLogState->LocklessWriteLog);
            auto delayedMemoryUsage = writeLogState->GetDelayedWriteLog().GetMemoryUsage();
            auto delayedGuard = Finally([this, &writeLogState, delayedMemoryUsage] {
                IncreaseAccountedWriteLogMemory(
                    writeLogState->GetDelayedWriteLog().GetMemoryUsage() - delayedMemoryUsage);
            });

            writeLogState->AsyncLoad(context);
        }
    }

    void OnAfterSnapshotLoaded() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto externalizationToken = GetTransactionExternalizationToken();

        const auto& transactionManager = Host_->GetTransactionManager();
        for (const auto& [transactionId, writeLogState] : TransactionIdToWriteLogState_) {
            auto* transaction = transactionManager->GetPersistentTransaction(transactionId, externalizationToken);

            if (writeLogState->RowsPrepared && Tablet_->GetSerializationType() == ETabletTransactionSerializationType::PerRow) {
                FreezeWriteLog(&writeLogState->LockedWriteLog);
            }

            if (!writeLogState->SomeRowsCommitted) {
                AcquireReplicationFenceOrCrash(writeLogState->ReplicationStreamId, transactionId);
            }

            for (const auto& writeRecord : writeLogState->LockedWriteLog) {
                LockRows(transaction, writeRecord);
            }

            UpdateWriteRecordCounters(
                transaction,
                std::ssize(writeLogState->LockedWriteLog) +
                    std::ssize(writeLogState->LocklessWriteLog) +
                    std::ssize(writeLogState->GetDelayedWriteLog()));

            if (writeLogState->RowsPrepared) {
                PrepareLockedRows(transaction);
                PrepareLocklessRows(transaction, /*persistent*/ true, /*snapshotLoading*/ true);
            }

            if (writeLogState->SomeRowsCommitted) {
                writeLogState->BuildDelayedWriteMapping(Logger, transactionId, Tablet_);
            }
        }

        // NB: Serialization should start only after all transactions are prepared as each prepare action could change per-row barrier.
        for (const auto& [transactionId, writeLogState] : TransactionIdToWriteLogState_) {
            auto* transaction = transactionManager->GetPersistentTransaction(transactionId, externalizationToken);
            if (writeLogState->SomeRowsCommitted && Tablet_->GetSerializationType() == ETabletTransactionSerializationType::PerRow) {
                // Lock groups that were already serialized before the snapshot saving were persisted to the snapshot as part of TSortedDynamicStore.
                // StartSerializingLockedRows at this point is needed to recalculate prepare sets and serializing heaps.
                // Some heaps will be drained during OnAfterSnapshotLoaded but its values already in edit lists so edit list modifications will be skipped.
                StartSerializingLockedRows(transaction, /*onAfterSnapshotLoaded*/ true);

                // Pending parts are counted across all tablets. This tablet may have
                // already serialized all its parts while another tablet is still blocked.
                // Validate the counter in TTabletCellWriteManager::OnAfterSnapshotLoaded
                // after all tablets have reconstructed their serialization state.
            }
        }

        Tablet_->RecomputeReplicaStatuses();
        Tablet_->RecomputeCommittedReplicationRowIndices();
    }

private:
    TTablet* const Tablet_;
    ITabletContext* const Context_;
    ITabletWriteManagerHost* const Host_;

    const NLogging::TLogger Logger;

    // NB: Write logs are generally much smaller than dynamic stores,
    // so we don't worry about per-pool management here.
    TMemoryUsageTrackerGuard WriteLogsMemoryTrackerGuard_;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    // Every transaction affecting this tablet has up to two pieces of state, tracked via two separate maps:
    //  - TTransactionWriteLogState: the durable persistent record of what has been written.
    //  - TTransactionLockState: transient per-epoch handles to the actual locked rows in the in-memory
    //    dynamic stores and a similarly transient write barrier cookie.
    //
    // TTransactionLockState::LockedRows[i] always corresponds by index to the i-th record appended to
    // TTransactionWriteLogState::LockedWriteLog.
    //
    // A transaction may have only lock state, only write log state or both,
    // in which case the states can be updated independently.
    struct TTransactionWriteLogState final
    {
        TTransactionWriteLog LocklessWriteLog;
        TTransactionIndexedWriteLog LockedWriteLog;

        bool RowsPrepared = false;
        bool SomeRowsCommitted = false;
        TReplicationStreamId ReplicationStreamId;

        struct TDelayedWriteState
        {
            TTransactionWriteLog WriteLog;

            // Contains key -> command for |WriteLog|. Becomes non-null after
            // transaction commit and before serialization.
            using TMapping = absl::flat_hash_map<
                TUnversionedValueRange,
                const TWireWriteCommand*,
                TSortedDynamicRowKeyHash,
                TSortedDynamicRowKeyEqualTo>;
            std::optional<TMapping> Mapping;
        };
        std::unique_ptr<TDelayedWriteState> DelayedWriteState;

        void Save(TSaveContext& context) const
        {
            using NYT::Save;

            Save(context, RowsPrepared);
            Save(context, SomeRowsCommitted);
            Save(context, ReplicationStreamId);
        }

        void Load(TLoadContext& context)
        {
            using NYT::Load;

            Load(context, RowsPrepared);
            Load(context, SomeRowsCommitted);
            // COMPAT(tea-mur)
            if (context.GetVersion() >= ETabletReign::ReplicationStreamFences) {
                Load(context, ReplicationStreamId);
            }
        }

        TCallback<void(TSaveContext&)> AsyncSave()
        {
            TTransactionWriteLog::TSnapshot delayedWriteLogSnapshot;
            if (DelayedWriteState) {
                delayedWriteLogSnapshot = DelayedWriteState->WriteLog.MakeSnapshot();
            }

            return BIND([
                locklessWriteLogSnapshot = LocklessWriteLog.MakeSnapshot(),
                lockedWriteLogSnapshot = LockedWriteLog.MakeSnapshot(),
                delayedWriteLogSnapshot = std::move(delayedWriteLogSnapshot)
            ] (TSaveContext& context) {
                using NYT::Save;

                Save(context, locklessWriteLogSnapshot);
                Save(context, lockedWriteLogSnapshot);
                Save(context, delayedWriteLogSnapshot);
            });
        }

        void AsyncLoad(TLoadContext& context)
        {
            using NYT::Load;

            Load(context, LocklessWriteLog);
            Load(context, LockedWriteLog);

            // COMPAT(kvk1920)
            if (context.GetVersion() >= ETabletReign::DelayedWrite) {
                TTransactionWriteLog delayedWriteLog;
                Load(context, delayedWriteLog);
                if (GetWriteLogRowCount(delayedWriteLog) != 0) {
                    DelayedWriteState = std::make_unique<TDelayedWriteState>();
                    DelayedWriteState->WriteLog = std::move(delayedWriteLog);
                }
            }
        }

        const TTransactionWriteLog& GetDelayedWriteLog() const
        {
            static const TTransactionWriteLog EmptyWriteLog;
            return DelayedWriteState ? DelayedWriteState->WriteLog : EmptyWriteLog;
        }

        TTransactionWriteLog* GetOrCreateDelayedWriteLog()
        {
            if (!DelayedWriteState) {
                DelayedWriteState = std::make_unique<TDelayedWriteState>();
            }

            return &DelayedWriteState->WriteLog;
        }

        // Crashes if delayed write mapping still hasn't been built. May return
        // |nullptr| if delayed write was not used for this transaction.
        const TDelayedWriteState::TMapping* GetDelayedWriteMappingOrCrash() const
        {
            YT_VERIFY(SomeRowsCommitted);

            return DelayedWriteState ? &GetOrCrash(DelayedWriteState->Mapping) : nullptr;
        }

        void BuildDelayedWriteMapping(
            const NLogging::TLogger& Logger,
            TTransactionId transactionId,
            TTablet* tablet)
        {
            YT_VERIFY(SomeRowsCommitted);

            if (!DelayedWriteState) {
                return;
            }

            YT_VERIFY(!DelayedWriteState->Mapping);

            auto rowCount = GetWriteLogRowCount(DelayedWriteState->WriteLog);

            auto& mapping = DelayedWriteState->Mapping.emplace(
                rowCount,
                TSortedDynamicRowKeyHash{},
                TSortedDynamicRowKeyEqualTo(&tablet->GetRowKeyComparer()));

            auto keyColumnCount = tablet->GetPhysicalSchema()->GetKeyColumnCount();

            auto logAlertUnexpectedDelayedWriteCommand = [&] (TUnversionedRow row) {
                YT_TLOG_ALERT("Unexpected command in delayed write; skipping")
                    .With(tablet->GetLoggingTags())
                    .With("TransactionId", transactionId)
                    .With("Row", row);
            };

            for (const auto& batch : DelayedWriteState->WriteLog) {
                for (const auto& commandVariant : batch.WriteCommands.Commands()) {
                    Visit(commandVariant,
                        [&] (const TWriteAndLockRowCommand& command) {
                            const auto& row = command.Row;
                            auto key = row.FirstNElements(keyColumnCount);
                            if (!mapping.emplace(key, &commandVariant).second) {
                                YT_TLOG_ALERT("Duplicate delayed write; skipping")
                                    .With(tablet->GetLoggingTags())
                                    .With("Key", key)
                                    .With("TransactionId", transactionId);
                            }
                        },
                        [&] (const TWriteRowCommand& command) {
                            logAlertUnexpectedDelayedWriteCommand(command.Row);
                        },
                        [&] (const TDeleteRowCommand& command) {
                            logAlertUnexpectedDelayedWriteCommand(command.Row);
                        },
                        [&] (const TVersionedWriteRowCommand& command) {
                            logAlertUnexpectedDelayedWriteCommand(command.UnversionedRow);
                        });
                }
            }

            YT_TLOG_DEBUG("Delayed write mapping built")
                .With(tablet->GetLoggingTags())
                .With("TransactionId", transactionId)
                .With("MappingSize", mapping.size());
        }
    };
    using TTransactionWriteLogStatePtr = TIntrusivePtr<TTransactionWriteLogState>;

    struct TTransactionLockState final
    {
        TAsyncBarrierCookie PreparedBarrierCookie = InvalidAsyncBarrierCookie;
        TRingQueue<TSortedDynamicRowRef> PrelockedRows;
        std::vector<TSortedDynamicRowRef> LockedRows;
    };
    using TTransactionLockStatePtr = TIntrusivePtr<TTransactionLockState>;

    class TWriteLogMemoryAccountingGuard
    {
    public:
        TWriteLogMemoryAccountingGuard(
            TTabletWriteManager* owner,
            const TTransactionWriteLog& writeLog)
            : Owner_(owner)
            , WriteLog_(writeLog)
            , MemoryUsageAtCreation_(WriteLog_.GetMemoryUsage())
        { }

        ~TWriteLogMemoryAccountingGuard()
        {
            i64 delta = WriteLog_.GetMemoryUsage() - MemoryUsageAtCreation_;
            Owner_->IncreaseAccountedWriteLogMemory(delta);
        }

    private:
        TTabletWriteManager* Owner_;
        const TTransactionWriteLog& WriteLog_;
        i64 MemoryUsageAtCreation_;
    };

    THashMap<TTransactionId, TTransactionWriteLogStatePtr> TransactionIdToWriteLogState_;
    THashMap<TTransactionId, TTransactionLockStatePtr> TransactionIdToLockState_;

    TReplicationStreamManager ReplicationStreamManager_;

    void AcquireReplicationFenceOrCrash(
        TReplicationStreamId replicationStreamId,
        TTransactionId transactionId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto error = ReplicationStreamManager_.TryAcquireFence(replicationStreamId, transactionId);
        YT_TLOG_FATAL_UNLESS(error.IsOK(), "Failed to acquire replication fence")
            .With(error);
    }

    void PersistReplicationStreamId(
        TReplicationStreamId replicationStreamId,
        TTransactionId transactionId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        const auto& writeLogState = GetOrCrash(TransactionIdToWriteLogState_, transactionId);
        YT_VERIFY(!writeLogState->ReplicationStreamId);
        writeLogState->ReplicationStreamId = replicationStreamId;
    }

    TTransactionWriteLogStatePtr FindTransactionWriteLogState(TTransactionId transactionId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(TypeFromId(transactionId) != EObjectType::NonAtomicTabletTransaction);

        return GetOrDefault(TransactionIdToWriteLogState_, transactionId);
    }

    TTransactionWriteLogStatePtr GetOrCreateTransactionWriteLogState(TTransactionId transactionId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());
        YT_VERIFY(TypeFromId(transactionId) != EObjectType::NonAtomicTabletTransaction);

        auto it = TransactionIdToWriteLogState_.find(transactionId);
        if (it == TransactionIdToWriteLogState_.end()) {
            it = EmplaceOrCrash(TransactionIdToWriteLogState_, transactionId, New<TTransactionWriteLogState>());
        }
        return it->second;
    }

    TTransactionLockStatePtr FindTransactionLockState(TTransactionId transactionId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(TypeFromId(transactionId) != EObjectType::NonAtomicTabletTransaction);

        return GetOrDefault(TransactionIdToLockState_, transactionId);
    }

    TTransactionLockStatePtr GetOrCreateTransactionLockState(TTransactionId transactionId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(TypeFromId(transactionId) != EObjectType::NonAtomicTabletTransaction);

        auto it = TransactionIdToLockState_.find(transactionId);
        if (it == TransactionIdToLockState_.end()) {
            it = EmplaceOrCrash(TransactionIdToLockState_, transactionId, New<TTransactionLockState>());
        }
        return it->second;
    }

    //! Returns true if transaction has either a transient lock state or
    //! a persistent write log and false otherwise.
    bool HasWriteState(TTransactionId transactionId)
    {
        return
            FindTransactionLockState(transactionId) ||
            FindTransactionWriteLogState(transactionId);
    }

    void InsertPreparedTransactionToBarrier(TTransaction* transaction)
    {
        if (!Tablet_->IsPhysicallyOrdered()) {
            return;
        }

        auto lockState = GetOrCreateTransactionLockState(transaction->GetId());

        // Transaction is already inserted into the barrier.
        if (lockState->PreparedBarrierCookie != InvalidAsyncBarrierCookie) {
            return;
        }

        if (transaction->IsExternalizedToThisCell()) {
            return;
        }

        YT_TLOG_DEBUG("Transaction inserted into per-tablet barrier")
            .With("TransactionId", transaction->GetId());

        const auto& runtimeData = Tablet_->RuntimeData();
        lockState->PreparedBarrierCookie = runtimeData->PreparedTransactionBarrier.Insert();
    }

    void RemovePreparedTransactionFromBarrier(TTransaction* transaction)
    {
        if (!Tablet_->IsPhysicallyOrdered()) {
            return;
        }

        auto lockState = FindTransactionLockState(transaction->GetId());

        if (!lockState || lockState->PreparedBarrierCookie == InvalidAsyncBarrierCookie) {
            return;
        }

        YT_TLOG_DEBUG("Transaction removed from per-tablet barrier")
            .With("TransactionId", transaction->GetId());

        const auto& runtimeData = Tablet_->RuntimeData();
        runtimeData->PreparedTransactionBarrier.Remove(std::exchange(lockState->PreparedBarrierCookie, InvalidAsyncBarrierCookie));
    }

    void IncreaseAccountedWriteLogMemory(i64 delta)
    {
        WriteLogsMemoryTrackerGuard_.IncreaseSize(delta);
        Tablet_->RuntimeData()->DynamicMemoryUsagePerType[ETabletDynamicMemoryType::WriteLogs].fetch_add(
            delta,
            std::memory_order::relaxed);
    }

    void ValidateAccountedWriteLogMemory()
    {
        i64 expectedMemoryUsage = 0;
        for (const auto& [_, writeState] : TransactionIdToWriteLogState_) {
            expectedMemoryUsage += writeState->LockedWriteLog.GetMemoryUsage();
            expectedMemoryUsage += writeState->LocklessWriteLog.GetMemoryUsage();
            expectedMemoryUsage += writeState->GetDelayedWriteLog().GetMemoryUsage();
        }

        if (WriteLogsMemoryTrackerGuard_) {
            auto accountedMemoryUsage = WriteLogsMemoryTrackerGuard_.GetSize();
            YT_TLOG_ALERT_IF(accountedMemoryUsage != expectedMemoryUsage, "Write log memory accounting mismatch")
                .With("AccountedMemoryUsage", accountedMemoryUsage)
                .With("ExpectedMemoryUsage", expectedMemoryUsage);
        }
    }

    void FreezeWriteLog(TTransactionIndexedWriteLog* writeLog)
    {
        auto guard = TWriteLogMemoryAccountingGuard(
            this,
            *writeLog);

        writeLog->Freeze();
    }

    void UpdateWriteRecordCounters(
        TTransaction* transaction,
        int delta)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        bool replicatorWrite = IsReplicatorWrite(transaction);
        IncrementTabletPendingWriteRecordCount(replicatorWrite, delta);
    }

    void EnqueueTransactionWriteRecord(
        TTransaction* transaction,
        const TTransactionWriteRecord& writeRecord,
        EWriteLockingMode writeLockingMode)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        auto* writeLog = [&] () -> TTransactionWriteLog* {
            switch (writeLockingMode) {
                case EWriteLockingMode::Lockless:
                    return &writeLogState->LocklessWriteLog;
                case EWriteLockingMode::Locked:
                    return &writeLogState->LockedWriteLog;
                case EWriteLockingMode::Delayed:
                    return writeLogState->GetOrCreateDelayedWriteLog();
            }
            YT_ABORT();
        }();

        {
            auto guard = TWriteLogMemoryAccountingGuard(
                this,
                *writeLog);

            writeLog->Enqueue(writeRecord);
        }

        UpdateWriteRecordCounters(transaction, /*delta*/ 1);

        YT_TLOG_DEBUG("Write record enqueued")
            .With("TransactionId", transaction->GetId())
            .With("Size", writeRecord.DataWeight)
            .With("RowCount", writeRecord.RowCount)
            .With("WriteLockingMode", writeLockingMode);
    }

    void DropTransactionWriteLog(
        TTransaction* transaction,
        TTransactionWriteLog* writeLog)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        UpdateWriteRecordCounters(transaction, -std::ssize(*writeLog));

        auto guard = TWriteLogMemoryAccountingGuard(
            this,
            *writeLog);

        writeLog->Clear();
    }

    void DropTransactionWriteLogs(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        auto lockedRowCount = GetWriteLogRowCount(writeLogState->LockedWriteLog);
        auto locklessRowCount = GetWriteLogRowCount(writeLogState->LocklessWriteLog);
        auto delayedRowCount = GetWriteLogRowCount(writeLogState->GetDelayedWriteLog());

        YT_TLOG_DEBUG_IF(lockedRowCount > 0 || locklessRowCount > 0 || delayedRowCount > 0, "Dropping transaction write logs")
            .With("TransactionId", transaction->GetId())
            .With("LockedRowCount", lockedRowCount)
            .With("LocklessRowCount", locklessRowCount)
            .With("DelayedRowCount", delayedRowCount);

        DropTransactionWriteLog(transaction, &writeLogState->LockedWriteLog);
        DropTransactionWriteLog(transaction, &writeLogState->LocklessWriteLog);
        if (writeLogState->DelayedWriteState) {
            DropTransactionWriteLog(transaction, &writeLogState->DelayedWriteState->WriteLog);
        }

        writeLogState->ReplicationStreamId = {};
    }

    void PrepareLocklessRows(TTransaction* transaction, bool persistent, bool snapshotLoading = false)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(!persistent || HasHydraContext());

        if (!persistent) {
            return;
        }

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        if (IsReplicatorWrite(transaction) && !writeLogState->LocklessWriteLog.Empty()) {
            Tablet_->PreparedReplicatorTransactionIds().insert(transaction->GetId());
        }

        if (!NeedsLocklessSerialization(transaction)) {
            return;
        }

        const auto& locklessWriteLog = writeLogState->LocklessWriteLog;

        if (!snapshotLoading) {
            for (const auto& writeRecord : locklessWriteLog) {
                // TODO(ifsmirnov): No bulk insert into replicated tables. Remove this check?
                const auto& lockManager = Tablet_->GetLockManager();
                if (auto error = lockManager->ValidateTransactionConflict(transaction->GetStartTimestamp());
                    !error.IsOK())
                {
                    THROW_ERROR error.With("tablet_id", Tablet_->GetId());
                }

                ValidateSyncReplicaSet(writeRecord.SyncReplicaIds);
                for (auto& [replicaId, replicaInfo] : Tablet_->Replicas()) {
                    ValidateReplicaWritable(replicaInfo);
                }
            }
        }

        UpdateLocklessRowCounters(transaction, ETransactionState::PersistentCommitPrepared, snapshotLoading);
    }

    void CommitLocklessRows(TTransaction* transaction, bool delayed)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        auto& locklessWriteLog = writeLogState->LocklessWriteLog;
        if (locklessWriteLog.Empty()) {
            return;
        }

        auto commitTimestamp = transaction->GetCommitTimestamp();

        int committedRowCount = 0;
        TCompactFlatMap<TTableReplicaInfo*, int, 8> replicaToCommittedRowCount;
        for (const auto& record : locklessWriteLog) {
            auto context = CreateWriteContext(transaction);
            context.HunkChunksInfo = record.HunkChunksInfo;
            context.Phase = EWritePhase::Commit;
            context.CommitTimestamp = commitTimestamp;

            const auto& storeManager = Tablet_->GetStoreManager();
            auto wrapper = TWireWriteCommandsReaderAdapter(record.WriteCommands.Commands());
            YT_VERIFY(storeManager->ExecuteWrites(&wrapper, &context));
            YT_VERIFY(context.RowCount == record.RowCount);

            committedRowCount += record.RowCount;

            for (auto replicaId : record.SyncReplicaIds) {
                auto* replicaInfo = Tablet_->FindReplicaInfo(replicaId);
                if (!replicaInfo) {
                    continue;
                }

                replicaToCommittedRowCount[replicaInfo] += record.RowCount;
            }
        }

        YT_TLOG_DEBUG("Lockless rows committed")
            .With("TransactionId", transaction->GetId())
            .With("RowCount", committedRowCount);

        if (delayed && Tablet_->IsPhysicallyLog()) {
            auto oldDelayedLocklessRowCount = Tablet_->GetDelayedLocklessRowCount();
            auto newDelayedLocklessRowCount = oldDelayedLocklessRowCount - committedRowCount;
            Tablet_->SetDelayedLocklessRowCount(newDelayedLocklessRowCount);
            Tablet_->RecomputeReplicaStatuses();
            YT_TLOG_DEBUG("Delayed lockless rows committed")
                .With("TransactionId", transaction->GetId())
                .WithFormat("DelayedLocklessRowCount", "%v -> %v", oldDelayedLocklessRowCount, newDelayedLocklessRowCount);

            for (auto [replicaInfo, rowCount] : replicaToCommittedRowCount) {
                auto oldCommittedReplicationRowIndex = replicaInfo->GetCommittedReplicationRowIndex();
                auto newCommittedReplicationRowIndex = oldCommittedReplicationRowIndex + rowCount;
                replicaInfo->SetCommittedReplicationRowIndex(newCommittedReplicationRowIndex);

                YT_TLOG_DEBUG("Delayed lockless rows committed")
                    .With("TransactionId", transaction->GetId())
                    .With("TabletId", Tablet_->GetId())
                    .With("ReplicaId", replicaInfo->GetId())
                    .WithFormat("CommittedReplicationRowIndex", "%v -> %v",
                        oldCommittedReplicationRowIndex,
                        newCommittedReplicationRowIndex)
                    .With("TotalRowCount", Tablet_->GetTotalRowCount());
            }
        }

        if (IsReplicatorWrite(transaction)) {
            if (Tablet_->PreparedReplicatorTransactionIds().erase(transaction->GetId()) == 0) {
                YT_TLOG_ALERT("Unknown replicator transaction committed")
                    .With(Tablet_->GetLoggingTags())
                    .With("TransactionId", transaction->GetId());
            }

            // May be null in tests.
            if (const auto& backupManager = Host_->GetBackupManager()) {
                backupManager->ValidateReplicationTransactionCommit(Tablet_, transaction);
                backupManager->OnReplicatorWriteTransactionFinished(Tablet_);
            }
        }

        DropTransactionWriteLog(transaction, &locklessWriteLog);
    }

    void AbortLocklessRows(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto writeLogState = FindTransactionWriteLogState(transaction->GetId());
        if (!writeLogState) {
            return;
        }

        for (const auto& writeRecord : writeLogState->LocklessWriteLog) {
            if (writeRecord.HunkChunksInfo) {
                const auto& hunkLockManager = Tablet_->GetHunkLockManager();
                for (auto [hunkStoreId, _] : writeRecord.HunkChunksInfo->HunkChunkRefs) {
                    hunkLockManager->IncrementPersistentLockCount(hunkStoreId, -1);
                }
            }
        }

        // Rows are not prepared - nothing to abort.
        if (!writeLogState->RowsPrepared) {
            return;
        }

        UpdateLocklessRowCounters(transaction, ETransactionState::Aborted);

        if (IsReplicatorWrite(transaction) && !writeLogState->LocklessWriteLog.Empty()) {
            if (Tablet_->PreparedReplicatorTransactionIds().erase(transaction->GetId()) == 0) {
                YT_TLOG_DEBUG("Unknown replicator transaction aborted")
                    .With(Tablet_->GetLoggingTags())
                    .With("TransactionId", transaction->GetId());
            }

            // May be null in tests.
            if (const auto& backupManager = Host_->GetBackupManager()) {
                backupManager->OnReplicatorWriteTransactionFinished(Tablet_);
            }
        }
    }

    void UpdateLocklessRowCounters(
        TTransaction* transaction,
        ETransactionState state,
        bool snapshotLoading = false)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());
        YT_VERIFY(
            state == ETransactionState::PersistentCommitPrepared ||
            state == ETransactionState::Aborted);
        if (snapshotLoading) {
            YT_VERIFY(state == ETransactionState::PersistentCommitPrepared);
        }

        if (!NeedsLocklessSerialization(transaction)) {
            return;
        }

        int multiplier = state == ETransactionState::PersistentCommitPrepared ? 1 : -1;

        TCompactFlatMap<TTableReplicaInfo*, int, 8> replicaToRowCount;
        int rowCount = 0;

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        const auto& locklessWriteLog = writeLogState->LocklessWriteLog;
        for (const auto& writeRecord : locklessWriteLog) {
            for (auto replicaId : writeRecord.SyncReplicaIds) {
                auto* replicaInfo = Tablet_->FindReplicaInfo(replicaId);
                if (!replicaInfo) {
                    continue;
                }
                replicaToRowCount[replicaInfo] += writeRecord.RowCount;
            }

            rowCount += writeRecord.RowCount;
        }

        // NB: Replication row index is stored into snapshot, so we do not recompute it
        // in OnAfterSnapshotLoaded.
        if (!snapshotLoading) {
            for (auto [replicaInfo, rowCount] : replicaToRowCount) {
                const auto* tablet = replicaInfo->GetTablet();
                auto oldCurrentReplicationRowIndex = replicaInfo->GetCurrentReplicationRowIndex();
                auto newCurrentReplicationRowIndex = oldCurrentReplicationRowIndex + rowCount * multiplier;
                replicaInfo->SetCurrentReplicationRowIndex(newCurrentReplicationRowIndex);
                YT_TLOG_DEBUG("Sync replicated rows processed")
                    .With("State", state)
                    .With("TransactionId", transaction->GetId())
                    .With("ReplicaId", replicaInfo->GetId())
                    .WithFormat(
                        "CurrentReplicationRowIndex",
                        "%v -> %v",
                        oldCurrentReplicationRowIndex,
                        newCurrentReplicationRowIndex)
                    .With("TotalRowCount", tablet->GetTotalRowCount());
            }
        }

        if (rowCount > 0 && Tablet_->IsPhysicallyLog()) {
            auto oldDelayedLocklessRowCount = Tablet_->GetDelayedLocklessRowCount();
            auto newDelayedLocklessRowCount = oldDelayedLocklessRowCount + rowCount * multiplier;
            Tablet_->SetDelayedLocklessRowCount(newDelayedLocklessRowCount);
            Tablet_->RecomputeReplicaStatuses();
            YT_TLOG_DEBUG("Delayed lockless rows processed")
                .With("State", state)
                .With("TransactionId", transaction->GetId())
                .WithFormat(
                    "DelayedLocklessRowCount",
                    "%v -> %v",
                    oldDelayedLocklessRowCount,
                    newDelayedLocklessRowCount);
        }
    }

    void LockRows(
        TTransaction* transaction,
        const TTransactionWriteRecord& writeRecord)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto context = CreateWriteContext(transaction);
        context.Phase = EWritePhase::Lock;

        const auto& storeManager = Tablet_->GetStoreManager();
        auto wrapper = TWireWriteCommandsReaderAdapter(writeRecord.WriteCommands.Commands());
        YT_VERIFY(storeManager->ExecuteWrites(&wrapper, &context));

        if (context.HasSharedWriteLocks) {
            transaction->SetHasSharedWriteLocks(true);
        }

        YT_TLOG_DEBUG("Rows locked")
            .With("TransactionId", transaction->GetId())
            .With("RowCount", context.RowCount);
    }

    void PrepareLockedRows(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = transaction->GetId();

        auto prepareRow = [&] (const TSortedDynamicRowRef& rowRef) {
            // NB: Don't call ValidateAndDiscardRowRef, row refs are just scanned.
            if (rowRef.Store->GetStoreState() != EStoreState::Orphaned) {
                rowRef.StoreManager->PrepareRow(transaction, rowRef);
            }
        };

        auto lockState = GetOrCreateTransactionLockState(transactionId);
        const auto& lockedRows = lockState->LockedRows;
        for (const auto& lockedRow : lockedRows) {
            prepareRow(lockedRow);
        }

        YT_TLOG_DEBUG_IF(std::ssize(lockedRows) > 0, "Locked rows prepared")
            .With("TransactionId", transaction->GetId())
            .With("LockedRowCount", lockedRows.size());

        auto& prelockedRows = lockState->PrelockedRows;
        for (const auto& prelockedRow : TRingQueueIterableWrapper(prelockedRows)) {
            prepareRow(prelockedRow);
        }

        YT_TLOG_DEBUG_IF(std::ssize(prelockedRows) > 0, "Prelocked rows prepared")
            .With("TransactionId", transactionId)
            .With("PrelockedRowCount", prelockedRows.size());
    }

    void UnprepareLockedRows(TTransaction* transaction, TTimestamp transientPrepareTimestamp)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = transaction->GetId();

        auto unprepareRow = [&] (const TSortedDynamicRowRef& rowRef) {
            // NB: Don't call ValidateAndDiscardRowRef as UnprepareLockedRows do not clear lockedRows and prelockedRows.
            // Row refs will be discarded later in commit or abort.
            if (rowRef.Store->GetStoreState() != EStoreState::Orphaned) {
                rowRef.StoreManager->UnprepareRow(transaction, rowRef, transientPrepareTimestamp);
            }
        };

        auto lockState = GetOrCrash(TransactionIdToLockState_, transactionId);
        const auto& lockedRows = lockState->LockedRows;
        for (const auto& lockedRow : lockedRows) {
            unprepareRow(lockedRow);
        }

        YT_TLOG_DEBUG_IF(std::ssize(lockedRows) > 0, "Locked rows unprepared")
            .With("TransactionId", transaction->GetId())
            .With("LockedRowCount", lockedRows.size());

        auto& prelockedRows = lockState->PrelockedRows;
        for (const auto& prelockedRow : TRingQueueIterableWrapper(prelockedRows)) {
            unprepareRow(prelockedRow);
        }

        YT_TLOG_DEBUG_IF(std::ssize(prelockedRows) > 0, "Prelocked rows unprepared")
            .With("TransactionId", transactionId)
            .With("PrelockedRowCount", prelockedRows.size());
    }

    void StartSerializingLockedRows(TTransaction* transaction, bool onAfterSnapshotLoaded)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        auto lockState = GetOrCreateTransactionLockState(transaction->GetId());

        YT_VERIFY(lockState->PrelockedRows.empty());
        auto& lockedRows = lockState->LockedRows;
        auto& writeLog = writeLogState->LockedWriteLog;
        auto lockedRowCount = lockedRows.size();

        if (lockedRows.empty()) {
            return;
        }

        TEnumeratingWriteLogReader reader(writeLog);

        const auto* delayedWriteMapping = writeLogState->GetDelayedWriteMappingOrCrash();
        auto keyColumnCount = Tablet_->GetPhysicalSchema()->GetKeyColumnCount();

        for (int index = 0; index < std::ssize(lockedRows); ++index) {
            const auto& rowRef = lockedRows[index];
            const auto& [command, writeLogIndex] = reader.NextCommand();

            if (!Host_->ValidateAndDiscardRowRef(rowRef)) {
                continue;
            }

            rowRef.StoreManager->StartSerializingRow(
                transaction,
                EnrichDelayedWriteCommand(command, keyColumnCount, delayedWriteMapping, transaction->GetId()),
                rowRef,
                writeLogIndex,
                onAfterSnapshotLoaded);

            auto* tablet = rowRef.StoreManager->GetTablet();
            Host_->OnTabletRowUnlocked(tablet);
        }

        YT_TLOG_DEBUG("Locked rows started fine serialization")
            .With("TransactionId", transaction->GetId())
            .With("LockedRowCount", lockedRowCount);
    }

    void CommitLockedRows(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        auto lockState = GetOrCreateTransactionLockState(transaction->GetId());

        YT_VERIFY(lockState->PrelockedRows.empty());
        auto& lockedRows = lockState->LockedRows;
        auto& writeLog = writeLogState->LockedWriteLog;
        auto lockedRowCount = lockedRows.size();

        if (lockedRows.empty()) {
            return;
        }

        auto reader = TEnumeratingWriteLogReader(writeLog);

        const auto* delayedWriteMapping = writeLogState->GetDelayedWriteMappingOrCrash();
        auto keyColumnCount = Tablet_->GetPhysicalSchema()->GetKeyColumnCount();

        for (int index = 0; index < std::ssize(lockedRows); ++index) {
            const auto& rowRef = lockedRows[index];

            // NB: It is important to consume corresponding command before __continue__ to stay in-sync.
            const auto& [command, _] = reader.NextCommand();

            if (!Host_->ValidateAndDiscardRowRef(rowRef)) {
                continue;
            }

            rowRef.StoreManager->CommitRow(
                transaction,
                EnrichDelayedWriteCommand(
                    command,
                    keyColumnCount,
                    delayedWriteMapping,
                    transaction->GetId()),
                rowRef);

            auto* tablet = rowRef.StoreManager->GetTablet();
            Host_->OnTabletRowUnlocked(tablet);
        }

        DropTransactionWriteLog(transaction, &writeLog);
        lockedRows.clear();

        YT_TLOG_DEBUG("Locked rows committed")
            .With("TransactionId", transaction->GetId())
            .With("LockedRowCount", lockedRowCount);
    }

    void AbortPrelockedRows(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto lockState = GetOrCreateTransactionLockState(transaction->GetId());
        auto& prelockedRows = lockState->PrelockedRows;
        auto prelockedRowCount = prelockedRows.size();

        for (const auto& prelockedRow : TRingQueueIterableWrapper(prelockedRows)) {
            if (Host_->ValidateAndDiscardRowRef(prelockedRow)) {
                prelockedRow.StoreManager->AbortRow(transaction, prelockedRow);
                Host_->OnTabletRowUnlocked(Tablet_);
            }
        }

        prelockedRows.clear();

        YT_TLOG_DEBUG_IF(prelockedRowCount != 0, "Prelocked rows aborted")
            .With("TransactionId", transaction->GetId())
            .With("RowCount", prelockedRowCount);
    }

    void AbortLockedRows(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto lockState = FindTransactionLockState(transaction->GetId());
        if (!lockState) {
            return;
        }

        auto& lockedRows = lockState->LockedRows;
        auto lockedRowCount = lockedRows.size();

        for (const auto& lockedRow : lockedRows) {
            if (Host_->ValidateAndDiscardRowRef(lockedRow)) {
                lockedRow.StoreManager->AbortRow(transaction, lockedRow);
                Host_->OnTabletRowUnlocked(Tablet_);
            }
        }

        lockedRows.clear();

        YT_TLOG_DEBUG_IF(lockedRowCount > 0, "Locked rows aborted")
            .With("TransactionId", transaction->GetId())
            .With("RowCount", lockedRowCount);
    }

    void FinishCommit(
        TTransaction* transaction,
        TTransactionId transactionId,
        TTimestamp commitTimestamp)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        const auto& hydraManager = Host_->GetHydraManager();

        if (transaction &&
            !transaction->GetForeign() &&
            transaction->GetPrepareTimestamp() != NullTimestamp &&
            Tablet_->GetAtomicity() == EAtomicity::Full &&
            hydraManager &&
            hydraManager->GetAutomatonState() == EPeerState::Leading)
        {
            auto unflushedTimestamp = Tablet_->GetUnflushedTimestamp();
            YT_TLOG_ALERT_IF(unflushedTimestamp > commitTimestamp, "Inconsistent unflushed timestamp")
                .With("UnflushedTimestamp", unflushedTimestamp)
                .With("CommitTimestamp", commitTimestamp);
        }

        Tablet_->UpdateLastCommitTimestamp(commitTimestamp);

        if (Tablet_->IsPhysicallyOrdered()) {
            auto oldTotalRowCount = Tablet_->GetTotalRowCount();
            Tablet_->UpdateTotalRowCount();
            Tablet_->GetStoreManager()->UpdateCommittedStoreRowCount();
            auto newTotalRowCount = Tablet_->GetTotalRowCount();
            YT_TLOG_DEBUG_IF(oldTotalRowCount != newTotalRowCount, "Tablet total row count updated")
                .With("TabletId", Tablet_->GetId())
                .WithFormat("TotalRowCount", "%v -> %v", oldTotalRowCount, newTotalRowCount);
        }

        YT_TLOG_DEBUG("Finished transaction commit in tablet")
            .With("TabletId", Tablet_->GetId())
            .With("TransactionId", transactionId)
            .With("CommitTimestamp", commitTimestamp);
    }


    static bool IsReplicatorWrite(const NRpc::TAuthenticationIdentity& identity)
    {
        return identity.User == NSecurityClient::ReplicatorUserName;
    }

    static bool IsReplicatorWrite(TTransaction* transaction)
    {
        return IsReplicatorWrite(transaction->AuthenticationIdentity());
    }

    void IncrementTabletPendingWriteRecordCount(bool replicatorWrite, int delta)
    {
        if (replicatorWrite) {
            Tablet_->SetPendingReplicatorWriteRecordCount(Tablet_->GetPendingReplicatorWriteRecordCount() + delta);
        } else {
            Tablet_->SetPendingUserWriteRecordCount(Tablet_->GetPendingUserWriteRecordCount() + delta);
        }
    }

    void ValidateSyncReplicaSet(const TSyncReplicaIdList& syncReplicaIds)
    {
        for (auto replicaId : syncReplicaIds) {
            const auto* replicaInfo = Tablet_->FindReplicaInfo(replicaId);
            if (!replicaInfo) {
                THROW_ERROR_EXCEPTION(
                    NTabletClient::EErrorCode::SyncReplicaIsNotKnown,
                    "Synchronous replica %v is not known for tablet %v",
                    replicaId,
                    Tablet_->GetId());
            }
            if (replicaInfo->GetMode() != ETableReplicaMode::Sync) {
                THROW_ERROR_EXCEPTION(
                    NTabletClient::EErrorCode::SyncReplicaIsNotInSyncMode,
                    "Replica %v of tablet %v is not in sync mode",
                    replicaId,
                    Tablet_->GetId());
            }
        }

        for (const auto& [replicaId, replicaInfo] : Tablet_->Replicas()) {
            if (replicaInfo.GetMode() == ETableReplicaMode::Sync) {
                if (std::find(syncReplicaIds.begin(), syncReplicaIds.end(), replicaId) == syncReplicaIds.end()) {
                    THROW_ERROR_EXCEPTION(
                        NTabletClient::EErrorCode::SyncReplicaIsNotWritten,
                        "Synchronous replica %v of tablet %v is not being written by client",
                        replicaId,
                        Tablet_->GetId());
                }
            }
        }
    }

    void ValidateReplicaStatus(ETableReplicaStatus expected, const TTableReplicaInfo& replicaInfo) const
    {
        YT_TLOG_ALERT_IF(replicaInfo.GetStatus() != expected, "Table replica status mismatch")
            .With("Expected", expected)
            .With("Actual", replicaInfo.GetStatus())
            .With("CurrentReplicationRowIndex", replicaInfo.GetCurrentReplicationRowIndex())
            .With("TotalRowCount", Tablet_->GetTotalRowCount())
            .With("DelayedLocklessRowCount", Tablet_->GetDelayedLocklessRowCount())
            .With("Mode", replicaInfo.GetMode());
    }

    void ValidateReplicaWritable(const TTableReplicaInfo& replicaInfo)
    {
        auto currentReplicationRowIndex = replicaInfo.GetCurrentReplicationRowIndex();
        auto totalRowCount = Tablet_->GetTotalRowCount();
        auto delayedLocklessRowCount = Tablet_->GetDelayedLocklessRowCount();
        switch (replicaInfo.GetMode()) {
            case ETableReplicaMode::Sync: {
                if (currentReplicationRowIndex < totalRowCount + delayedLocklessRowCount) {
                    if (replicaInfo.GetState() == ETableReplicaState::Enabled) {
                        ValidateReplicaStatus(ETableReplicaStatus::SyncCatchingUp, replicaInfo);
                    } else {
                        ValidateReplicaStatus(ETableReplicaStatus::SyncNotWritable, replicaInfo);
                    }
                    THROW_ERROR_EXCEPTION(
                        "Replica %v of tablet %v is not synchronously writeable since some rows are not replicated yet",
                        replicaInfo.GetId(),
                        Tablet_->GetId())
                        .With("current_replication_row_index", currentReplicationRowIndex)
                        .With("total_row_count", totalRowCount)
                        .With("delayed_lockless_row_count", delayedLocklessRowCount);
                }
                if (currentReplicationRowIndex > totalRowCount + delayedLocklessRowCount) {
                    YT_TLOG_ALERT("Current replication row index is too high")
                        .With("TabletId", Tablet_->GetId())
                        .With("ReplicaId", replicaInfo.GetId())
                        .With("CurrentReplicationRowIndex", currentReplicationRowIndex)
                        .With("TotalRowCount", totalRowCount)
                        .With("DelayedLocklessRowCount", delayedLocklessRowCount);
                }
                if (replicaInfo.GetState() != ETableReplicaState::Enabled) {
                    ValidateReplicaStatus(ETableReplicaStatus::SyncNotWritable, replicaInfo);
                    THROW_ERROR_EXCEPTION(
                        "Replica %v is not synchronously writeable since it is in %Qlv state",
                        replicaInfo.GetId(),
                        replicaInfo.GetState());
                }
                ValidateReplicaStatus(ETableReplicaStatus::SyncInSync, replicaInfo);
                YT_VERIFY(!replicaInfo.GetPreparedReplicationTransactionId());
                break;
            }

            case ETableReplicaMode::Async:
                if (currentReplicationRowIndex > totalRowCount) {
                    ValidateReplicaStatus(ETableReplicaStatus::AsyncNotWritable, replicaInfo);
                    THROW_ERROR_EXCEPTION(
                        "Replica %v of tablet %v is not asynchronously writeable: some synchronous writes are still in progress",
                        replicaInfo.GetId(),
                        Tablet_->GetId())
                        .With("current_replication_row_index", currentReplicationRowIndex)
                        .With("total_row_count", totalRowCount);
                }

                if (currentReplicationRowIndex >= totalRowCount + delayedLocklessRowCount) {
                    ValidateReplicaStatus(ETableReplicaStatus::AsyncInSync, replicaInfo);
                } else {
                    ValidateReplicaStatus(ETableReplicaStatus::AsyncCatchingUp, replicaInfo);
                }

                break;

            default:
                YT_ABORT();
        }
    }

    void ValidateTransactionActive(TTransaction* transaction)
    {
        if (transaction->GetTransientState() != ETransactionState::Active) {
            transaction->ThrowInvalidState();
        }
    }

    bool NeedsLocklessSerialization(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        return
            !writeLogState->LocklessWriteLog.Empty() &&
            Tablet_->GetCommitOrdering() == ECommitOrdering::Strong;
    }

    bool NeedsSortedSharedWriteSerialization(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto writeLogState = GetOrCreateTransactionWriteLogState(transaction->GetId());
        return transaction->GetHasSharedWriteLocks() &&
            !writeLogState->LockedWriteLog.Empty();
    }

    TWriteContext CreateWriteContext(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto lockState = GetOrCreateTransactionLockState(transaction->GetId());
        return TWriteContext{
            .Transaction = transaction,
            .PrelockedRows = &lockState->PrelockedRows,
            .LockedRows = &lockState->LockedRows,
        };
    }

    TCodicilGuard MakeCodicilGuard()
    {
        return TCodicilGuard(MakeOwningCodicilBuilder(ToString(Tablet_->GetLoggingTags())));
    }

    TTransactionExternalizationToken GetTransactionExternalizationToken() const
    {
        const auto& movementData = Tablet_->SmoothMovementData();
        if (movementData.GetRole() == ESmoothMovementRole::Target && !Tablet_->IsActiveServant()) {
            return TTransactionExternalizationToken(
                GetSiblingAvenueEndpointId(movementData.GetSiblingAvenueEndpointId()));
        }

        return {};
    }

    const TWireWriteCommand& EnrichDelayedWriteCommand(
        const TWireWriteCommand& command,
        int keyColumnCount,
        const TTransactionWriteLogState::TDelayedWriteState::TMapping* mapping,
        TTransactionId transactionId)
    {
        if (!mapping) {
            return command;
        }

        auto* writeAndLock = std::get_if<TWriteAndLockRowCommand>(&command);
        if (!writeAndLock) {
            return command;
        }

        auto key = writeAndLock->Row.FirstNElements(keyColumnCount);
        auto it = mapping->find(key);
        if (it == mapping->end()) {
            // NB: Not every WriteAndLock command is a delayed write.
            return command;
        }

        const auto& datalessLockMask = writeAndLock->LockMask;
        const auto& delayedLockMask = std::get<TWriteAndLockRowCommand>(*it->second).LockMask;
        if (datalessLockMask != delayedLockMask) {
            YT_TLOG_ALERT("Delayed write command has inconsistent lock mask; skipping")
                .With(Tablet_->GetLoggingTags())
                .With("TransactionId", transactionId)
                .With("Key", key)
                .With("DatalessLockMaskSize", datalessLockMask.GetSize())
                .With("DelayedLockMaskSize", delayedLockMask.GetSize())
                .With("DatalessLockMask", datalessLockMask)
                .With("DelayedLockMask", delayedLockMask);
            return command;
        }

        return *it->second;
    }
};

////////////////////////////////////////////////////////////////////////////////

ITabletWriteManagerPtr CreateTabletWriteManager(
    TTablet* tablet,
    ITabletContext* tabletContext)
{
    return New<TTabletWriteManager>(tablet, tabletContext);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
