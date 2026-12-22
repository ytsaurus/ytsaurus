#include "tablet_service.h"

#include "bootstrap.h"
#include "config.h"
#include "error_reporting_service_base.h"
#include "hunk_tablet_manager.h"
#include "private.h"
#include "tablet.h"
#include "tablet_cell_write_manager.h"
#include "tablet_manager.h"
#include "tablet_slot.h"
#include "tablet_snapshot_store.h"
#include "tablet_write_manager.h"
#include "transaction_manager.h"

#include <yt/yt/server/lib/hydra/distributed_hydra_manager.h>
#include <yt/yt/server/lib/hydra/hydra_service.h>
#include <yt/yt/server/lib/hydra/mutation.h>

#include <yt/yt/server/lib/misc/profiling_helpers.h>

#include <yt/yt/server/lib/tablet_server/proto/tablet_manager.pb.h>

#include <yt/yt/server/lib/security_server/resource_limits_manager.h>

#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/tablet_client/config.h>
#include <yt/yt/ytlib/tablet_client/tablet_service_proxy.h>

#include <yt/yt/ytlib/table_client/hunks.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/security_client/public.h>

#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/wire_protocol.h>

#include <yt/yt/core/rpc/overload_controlling_service_base.h>

#include <yt/yt/core/compression/codec.h>

#include <yt/yt/core/actions/current_invoker.h>

namespace NYT::NTabletNode {

using namespace NChaosClient;
using namespace NChunkClient;
using namespace NCompression;
using namespace NConcurrency;
using namespace NHydra;
using namespace NJournalClient;
using namespace NRpc;
using namespace NServer;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NYTree;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

class TTabletService
    : public TErrorReportingServiceBase<TOverloadControllingServiceBase<THydraServiceBase>>
{
public:
    TTabletService(
        ITabletSlotPtr slot,
        IBootstrap* bootstrap)
        : TErrorReportingServiceBase(
            bootstrap,
            // TOverloadControllingServiceBase:
            bootstrap->GetOverloadController(),
            // THydraServiceBase:
            slot->GetHydraManager(),
            slot->GetGuardedAutomatonInvoker(EAutomatonThreadQueue::Write),
            TTabletServiceProxy::GetDescriptor(),
            TabletNodeLogger(),
            CreateHydraManagerUpstreamSynchronizer(slot->GetHydraManager()),
            TServiceOptions{
                .RealmId = slot->GetCellId(),
                .Authenticator = bootstrap->GetNativeAuthenticator(),
            })
        , Slot_(slot)
        , Bootstrap_(bootstrap)
    {
        YT_VERIFY(Slot_);
        YT_VERIFY(Bootstrap_);

        RegisterMethod(RPC_SERVICE_METHOD_DESC(Write)
            .SetCancelable(true)
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(LookupReplicationStreamFences)
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RegisterTransactionActions));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Trim)
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(SuspendTabletCell));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ResumeTabletCell));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(WriteHunks)
            .SetCancelable(true));

        DeclareServerFeature(ETabletServiceFeatures::WriteGenerations);
        DeclareServerFeature(ETabletServiceFeatures::SharedWriteLocks);
        DeclareServerFeature(ETabletServiceFeatures::DelayedWrite);
        DeclareServerFeature(ETabletServiceFeatures::ReplicationFences);
    }

    void InitializeRefCounted()
    {
        SubscribeLoadAdjusted();
    }

private:
    const ITabletSlotPtr Slot_;
    IBootstrap* const Bootstrap_;


    void SyncThrottleChangelogs(
        const IThroughputThrottlerPtr& throttler,
        i64 count,
        std::optional<TDuration> requestTimeout)
    {
        if (!throttler) {
            return;
        }

        auto throttlersConfig = Bootstrap_->GetTabletNodeDynamicConfig()->MediumThrottlers;

        if (!throttlersConfig->EnableChangelogThrottling) {
            return;
        }

        auto maxThrottleTime = requestTimeout.value_or(throttlersConfig->MaxThrottlingTime) *
            throttlersConfig->ThrottleTimeoutFraction;

        maxThrottleTime = std::min(maxThrottleTime, throttlersConfig->MaxThrottlingTime);

        if (auto waitTime = throttler->GetEstimatedOverdraftDuration(); waitTime > maxThrottleTime) {
            THROW_ERROR_EXCEPTION(NTabletClient::EErrorCode::RequestThrottled,
                "Journal media write is throttled")
                .With("request_max_throttle_time", maxThrottleTime)
                .With("estimated_throttler_wait_time", waitTime);
        }

        auto throttlerFuture = throttler->Throttle(count);

        WaitForFast(throttlerFuture)
            .ThrowOnError();
    }

    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, Write)
    {
        ValidatePeer(EPeerKind::Leader);

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        auto requestCodecId = FromProto<NCompression::ECodec>(request->request_codec());
        auto upstreamReplicaId = FromProto<TTableReplicaId>(request->upstream_replica_id());
        auto replicationStreamId = FromProto<TReplicationStreamId>(request->replication_stream_id());
        auto replicationEra = request->has_replication_era()
            ? std::make_optional(FromProto<TReplicationEra>(request->replication_era()))
            : std::nullopt;
        TTabletCellWriteParams params{
            .TransactionId = FromProto<TTransactionId>(request->transaction_id()),
            .TransactionStartTimestamp = FromProto<NTransactionClient::TTimestamp>(request->transaction_start_timestamp()),
            .TransactionTimeout = FromProto<TDuration>(request->transaction_timeout()),
            .PrepareSignature = request->prepare_signature(),
            .Generation = request->generation(),
            .RowCount = request->row_count(),
            .DataWeight = request->data_weight(),
            .Versioned = request->versioned(),
            .SyncReplicaIds = FromProto<TSyncReplicaIdList>(request->sync_replica_ids()),
            .ReplicationStreamId = replicationStreamId,
            .PrerequisiteTransactionIds = FromProto<std::vector<TTransactionId>>(request->prerequisite_transaction_ids()),
        };

        if (request->has_hunk_chunks_info()) {
            params.HunkChunksInfo = FromProto<THunkChunksInfo>(request->hunk_chunks_info());
        }

        ValidateTabletTransactionId(params.TransactionId);

        auto atomicity = AtomicityFromTransactionId(params.TransactionId);
        auto durability = FromProto<EDurability>(request->durability());

        context->AnnotateRequest()
            .With("TabletId", tabletId)
            .With("TransactionId", params.TransactionId)
            .With("TransactionStartTimestamp", params.TransactionStartTimestamp)
            .With("TransactionTimeout", params.TransactionTimeout)
            .With("Atomicity", atomicity)
            .With("Durability", durability)
            .WithFormat("PrepareSignature", "%x", params.PrepareSignature)
            .WithFormat("Generation", "%x", params.Generation)
            .With("RowCount", params.RowCount)
            .With("DataWeight", params.DataWeight)
            .With("RequestCodec", requestCodecId)
            .With("Versioned", params.Versioned)
            .With("SyncReplicaIds", params.SyncReplicaIds)
            .With("UpstreamReplicaId", upstreamReplicaId)
            .With("ReplicationStreamId", replicationStreamId)
            .With("ReplicationEra", replicationEra);

        TServiceProfilerGuard profilerGuard;

        // NB: Must serve the whole request within a single epoch.
        auto epochInvoker = Slot_->GetEpochAutomatonInvoker(EAutomatonThreadQueue::Write);
        TCurrentInvokerGuard invokerGuard(epochInvoker.Get());

        auto tabletSnapshot = GetTabletSnapshotOrThrow(tabletId, mountRevision);

        SetErrorManagerContext(tabletSnapshot);

        const auto& snapshotStore = Bootstrap_->GetTabletSnapshotStore();
        snapshotStore->ValidateBundleNotBanned(tabletSnapshot, Slot_);
        snapshotStore->ValidateUserNotBanned(context->GetAuthenticationIdentity().User);

        i64 changelogPayloadBytes = 0;
        try {
            if (tabletSnapshot->Atomicity != atomicity) {
                THROW_ERROR_EXCEPTION("Invalid atomicity mode: %Qlv instead of %Qlv",
                    atomicity,
                    tabletSnapshot->Atomicity);
            }

            if (params.Versioned && context->GetAuthenticationIdentity().User != NSecurityClient::ReplicatorUserName) {
                THROW_ERROR_EXCEPTION("Versioned writes are only allowed for %Qv user",
                    NSecurityClient::ReplicatorUserName);
            }

            auto checkUpstreamReplicaId = params.Versioned || tabletSnapshot->UpstreamReplicaId;

            if (checkUpstreamReplicaId) {
                if (upstreamReplicaId && !tabletSnapshot->UpstreamReplicaId) {
                    THROW_ERROR_EXCEPTION("Table is not bound to any upstream replica but replica %v was given",
                        upstreamReplicaId);
                } else if (!upstreamReplicaId && tabletSnapshot->UpstreamReplicaId) {
                    THROW_ERROR_EXCEPTION("Table is bound to upstream replica %v; direct modifications are forbidden",
                        tabletSnapshot->UpstreamReplicaId);
                } else if (upstreamReplicaId != tabletSnapshot->UpstreamReplicaId) {
                    THROW_ERROR_EXCEPTION(
                        NTabletClient::EErrorCode::UpstreamReplicaMismatch,
                        "Mismatched upstream replica: expected %v, got %v",
                        tabletSnapshot->UpstreamReplicaId,
                        upstreamReplicaId);
                }
            }

            auto era = tabletSnapshot->TabletRuntimeData->ReplicationEra.load();
            if (replicationEra && *replicationEra != era) {
                if (era == InvalidReplicationEra) {
                    THROW_ERROR_EXCEPTION(
                        NTabletClient::EErrorCode::TabletReplicationEraIsUnknown,
                        "Direct write is not allowed: replica is identifying replication era");
                }

                if (*replicationEra > era) {
                    auto chaosAgent = Slot_->GetTabletManager()->GetTabletOrThrow(tabletId)->GetChaosAgent();
                    if (chaosAgent) {
                        chaosAgent->RefreshEra(*replicationEra);
                        era = tabletSnapshot->TabletRuntimeData->ReplicationEra.load();
                    }
                }

                if (*replicationEra != era) {
                    THROW_ERROR_EXCEPTION(NTabletClient::EErrorCode::TabletReplicationEraMismatch,
                        "Replication era mismatch: expected %v, got %v",
                        era,
                        *replicationEra);
                }
            }

            auto writeMode = tabletSnapshot->TabletRuntimeData->WriteMode.load();
            if (writeMode != ETabletWriteMode::Direct &&
                context->GetAuthenticationIdentity().User != NSecurityClient::ReplicatorUserName)
            {
                THROW_ERROR_EXCEPTION(NTabletClient::EErrorCode::SyncReplicaNotInSync,
                    "Direct write is not allowed: replica is probably catching up")
                    .With("upstream_replica_id", tabletSnapshot->UpstreamReplicaId);
            }

            const auto& resourceLimitsManager = Bootstrap_->GetResourceLimitsManager();
            const auto& tabletCellBundleName = Slot_->GetTabletCellBundleName();

            {
                auto* counters = tabletSnapshot->TableProfiler->GetWriteCounters(GetCurrentProfilingUser());
                NProfiling::TEventTimerGuard timerGuard(counters->ValidateResourceWallTime);

                resourceLimitsManager->ValidateResourceLimits(
                    tabletSnapshot->Settings.StoreWriterOptions->Account,
                    tabletSnapshot->Settings.StoreWriterOptions->MediumName,
                    tabletCellBundleName,
                    tabletSnapshot->Settings.MountConfig->InMemoryMode,
                    NObjectClient::CellTagFromId(tabletSnapshot->TabletId));

                resourceLimitsManager->ValidateResourceLimits(
                    tabletSnapshot->Settings.HunkWriterOptions->Account,
                    tabletSnapshot->Settings.HunkWriterOptions->MediumName,
                    tabletCellBundleName,
                    EInMemoryMode::None,
                    NObjectClient::CellTagFromId(tabletSnapshot->TabletId));
            }

            auto slotOptions = Slot_->GetOptions();
            resourceLimitsManager->ValidateResourceLimits(
                slotOptions->ChangelogAccount,
                slotOptions->ChangelogPrimaryMedium);
            resourceLimitsManager->ValidateResourceLimits(
                slotOptions->SnapshotAccount,
                slotOptions->SnapshotPrimaryMedium);

            auto tableWriteThrottler = ETabletDistributedThrottlerKind::Write;
            const auto& writeThrottler = tabletSnapshot->DistributedThrottlers[tableWriteThrottler];
            if (writeThrottler && !writeThrottler->TryAcquire(params.DataWeight)) {
                tabletSnapshot->TableProfiler->GetThrottlerCounter(tableWriteThrottler)
                    ->Increment();

                THROW_ERROR_EXCEPTION(NTabletClient::EErrorCode::RequestThrottled,
                    "Write to tablet %v is throttled",
                    tabletId)
                    .With("throttler_kind", tableWriteThrottler)
                    .With("queue_total_count", writeThrottler->GetQueueTotalAmount());
            }

            // Throttling changelog medium write
            auto changelogWriteThrottlerType = ETabletDistributedThrottlerKind::ChangelogMediumWrite;
            changelogPayloadBytes = params.DataWeight;
            SyncThrottleChangelogs(
                tabletSnapshot->DistributedThrottlers[changelogWriteThrottlerType],
                Slot_->EstimateChangelogMediumBytes(changelogPayloadBytes),
                context->GetTimeout());
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION(ex)
                .With("tablet_id", tabletId)
                .With("table_path", tabletSnapshot->TablePath);
        }

        auto* counters = tabletSnapshot->TableProfiler->GetTabletServiceCounters(GetCurrentProfilingUser());
        profilerGuard.Start(counters->Write);

        auto* requestCodec = NCompression::GetCodec(requestCodecId);
        auto requestData = requestCodec->Decompress(request->Attachments()[0]);

        struct TWriteBufferTag { };
        auto reader = TWireWriteCommandsBatchingReader(
            requestData,
            CreateWireProtocolReader(
                requestData,
                New<TRowBuffer>(
                    TWriteBufferTag(),
                    TChunkedMemoryPool::DefaultStartChunkSize,
                    Bootstrap_
                        ->GetNodeMemoryUsageTracker()
                        ->WithCategory(EMemoryCategory::TabletDynamic),
                    /*allowMemoryOvercommit*/ true)),
            // NB: Non-atomic yet mount revision should ensure correctness.
            tabletSnapshot->TableSchemaData);

        TFuture<void> commitResult;
        try {
            const auto& tabletCellWriteManager = Slot_->GetTabletCellWriteManager();
            commitResult = tabletCellWriteManager->Write(
                tabletSnapshot,
                &reader,
                params);
        } catch (const std::exception&) {
            tabletSnapshot->PerformanceCounters->WriteError.Counter.fetch_add(1, std::memory_order::relaxed);
            throw;
        }

        commitResult.Subscribe(BIND([profilerGuard = std::move(profilerGuard), slot = Slot_, changelogPayloadBytes] (const TError& error) {
            if (!error.IsOK()) {
                return;
            }

            slot->AccountChangelogPayloadBytes(changelogPayloadBytes);
        }));

        if (auto delay = tabletSnapshot->Settings.MountConfig->Testing.WriteResponseDelay) {
            YT_TLOG_DEBUG("Response for TabletService.Write will be delayed for testing purposes")
                .With(tabletSnapshot->LoggingTags)
                .With("Delay", delay);
            TDelayedExecutor::WaitForDuration(delay);
        }

        if (atomicity == EAtomicity::None && durability == EDurability::Sync) {
            context->ReplyFrom(commitResult);
        } else {
            context->Reply();
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, LookupReplicationStreamFences)
    {
        ValidatePeer(EPeerKind::Leader);

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        auto replicationStreamIds = FromProto<std::vector<TReplicationStreamId>>(
            request->replication_stream_ids());

        context->AnnotateRequest()
            .With("TabletId", tabletId)
            .With("MountRevision", mountRevision)
            .With("ReplicationStreamIds", replicationStreamIds);

        auto tabletSnapshot = GetTabletSnapshotOrThrow(tabletId, mountRevision);
        SetErrorManagerContext(tabletSnapshot);

        Bootstrap_
            ->GetTabletSnapshotStore()
            ->ValidateBundleNotBanned(tabletSnapshot, Slot_);

        tabletSnapshot->ValidateServantIsActive(
            Bootstrap_->GetConnection()->GetCellDirectory(),
            /*waitForActivation*/ false)
            .ThrowOnError();

        auto* tablet = Slot_->GetTabletManager()->GetTabletOrThrow(tabletId);
        tablet->ValidateMountRevision(mountRevision);

        const auto& tabletWriteManager = tablet->GetTabletWriteManager();
        for (auto replicationStreamId : replicationStreamIds) {
            auto transactionId = tabletWriteManager->FindReplicationStreamFence(replicationStreamId);
            if (!transactionId) {
                continue;
            }

            auto* fence = response->add_fences();
            ToProto(fence->mutable_replication_stream_id(), replicationStreamId);
            ToProto(fence->mutable_transaction_id(), transactionId);
        }

        context->AnnotateResponse()
            .With("FenceCount", response->fences_size());
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, RegisterTransactionActions)
    {
        ValidatePeer(EPeerKind::Leader);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto transactionStartTimestamp = FromProto<NTransactionClient::TTimestamp>(request->transaction_start_timestamp());
        auto transactionTimeout = FromProto<TDuration>(request->transaction_timeout());
        auto prepareSignature = request->prepare_signature();

        context->AnnotateRequest()
            .With("TransactionId", transactionId)
            .With("TransactionStartTimestamp", transactionStartTimestamp)
            .With("TransactionTimeout", transactionTimeout)
            .With("ActionCount", request->actions_size())
            .WithFormat("PrepareSignature", "%x", prepareSignature);

        const auto& transactionManager = Slot_->GetTransactionManager();
        auto future = transactionManager->RegisterTransactionActions(
            transactionId,
            transactionStartTimestamp,
            transactionTimeout,
            prepareSignature,
            std::move(*request->mutable_actions()));

        context->ReplyFrom(std::move(future));
    }

    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, Trim)
    {
        ValidatePeer(EPeerKind::Leader);

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        auto trimmedRowCount = request->trimmed_row_count();

        context->AnnotateRequest()
            .With("TabletId", tabletId)
            .With("TrimmedRowCount", trimmedRowCount);

        auto tabletSnapshot = GetTabletSnapshotOrThrow(tabletId, mountRevision);

        SetErrorManagerContext(tabletSnapshot);

        Bootstrap_
            ->GetTabletSnapshotStore()
            ->ValidateBundleNotBanned(tabletSnapshot, Slot_);

        const auto& tabletManager = Slot_->GetTabletManager();
        auto future = tabletManager->Trim(tabletSnapshot, trimmedRowCount);

        context->ReplyFrom(std::move(future));
    }

    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, SuspendTabletCell)
    {
        ValidatePeer(EPeerKind::Leader);

        context->AnnotateRequest();

        const auto& hydraManager = Slot_->GetHydraManager();
        auto mutation = CreateMutation(hydraManager, NTabletServer::NProto::TReqSuspendTabletCell());
        YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, ResumeTabletCell)
    {
        ValidatePeer(EPeerKind::Leader);

        context->AnnotateRequest();

        const auto& hydraManager = Slot_->GetHydraManager();
        auto mutation = CreateMutation(hydraManager, NTabletServer::NProto::TReqResumeTabletCell());
        YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, WriteHunks)
    {
        ValidatePeer(EPeerKind::Leader);

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        auto payloads = std::move(request->Attachments());

        context->AnnotateRequest()
            .With("TabletId", tabletId)
            .With("MountRevision", mountRevision)
            .With("HunkCount", payloads.size());

        if (payloads.empty()) {
            THROW_ERROR_EXCEPTION(NRpc::EErrorCode::ProtocolError,
                "At least one hunk payload is required");
        }

        const auto& tabletManager = Slot_->GetHunkTabletManager();
        auto* tablet = tabletManager->GetTabletOrThrow(tabletId);
        tablet->ValidateMounted(mountRevision);

        auto* counters = tablet->Profiler()->GetTabletServiceCounters(GetCurrentProfilingUser());
        TServiceProfilerGuard profilerGuard;
        profilerGuard.Start(counters->WriteHunks);

        context->ReplyFrom(tablet->WriteHunks(std::move(payloads))
            .Apply(BIND([
                =,
                profilerGuard = std::move(profilerGuard)
            ] (const std::vector<TJournalHunkDescriptor>& descriptors) {
                for (const auto& descriptor : descriptors) {
                    auto* protoDescriptor = response->add_descriptors();
                    ToProto(protoDescriptor->mutable_chunk_id(), descriptor.ChunkId);
                    protoDescriptor->set_record_index(descriptor.RecordIndex);
                    protoDescriptor->set_record_offset(descriptor.RecordOffset);
                    protoDescriptor->set_length(descriptor.Length);
                    protoDescriptor->set_erasure_codec(ToProto(descriptor.ErasureCodec));
                    if (descriptor.RecordSize) {
                        protoDescriptor->set_record_size(*descriptor.RecordSize);
                    }
                }
            })));
    }

    TTabletSnapshotPtr GetTabletSnapshotOrThrow(
        TTabletId tabletId,
        NHydra::TRevision mountRevision)
    {
        auto cellId = Slot_->GetCellId();
        const auto& snapshotStore = Bootstrap_->GetTabletSnapshotStore();
        auto tabletSnapshot = snapshotStore->GetTabletSnapshotOrThrow(tabletId, cellId, mountRevision);
        tabletSnapshot->ValidateCellId(cellId);
        return tabletSnapshot;
    }
};

IServicePtr CreateTabletService(ITabletSlotPtr slot, IBootstrap* bootstrap)
{
    return New<TTabletService>(std::move(slot), bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
