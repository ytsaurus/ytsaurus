#include "chaos_node_service.h"

#include "chaos_manager.h"
#include "chaos_slot.h"
#include "chaos_lease.h"
#include "chaos_lease_manager.h"
#include "private.h"
#include "replication_card.h"
#include "replication_card_collocation.h"
#include "replication_card_serialization.h"

#include <yt/yt/server/lib/chaos_node/chaos_lease_watcher_service_callbacks.h>
#include <yt/yt/server/lib/chaos_node/config.h>
#include <yt/yt/server/lib/chaos_node/replication_card_watcher_service_callbacks.h>

#include <yt/yt/server/lib/hydra/distributed_hydra_manager.h>
#include <yt/yt/server/lib/hydra/hydra_service.h>

#include <yt/yt/ytlib/chaos_client/chaos_node_service_proxy.h>
#include <yt/yt/ytlib/chaos_client/replication_cards_watcher.h>

#include <yt/yt/ytlib/chaos_client/proto/chaos_node_service.pb.h>

#include <yt/yt/client/chaos_client/replication_card_serialization.h>

#include <yt/yt/client/tablet_client/config.h>
#include <yt/yt/client/tablet_client/helpers.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

namespace NYT::NChaosNode {

using namespace NChaosClient;
using namespace NClusterNode;
using namespace NHydra;
using namespace NObjectClient;
using namespace NRpc;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NYson;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

class TChaosNodeService
    : public THydraServiceBase
{
public:
    TChaosNodeService(
        IChaosSlotPtr slot,
        IAuthenticatorPtr authenticator)
        : THydraServiceBase(
            slot->GetHydraManager(),
            slot->GetGuardedAutomatonInvoker(EAutomatonThreadQueue::Default),
            TChaosNodeServiceProxy::GetDescriptor(),
            ChaosNodeLogger(),
            CreateHydraManagerUpstreamSynchronizer(slot->GetHydraManager()),
            TServiceOptions{
                .RealmId = slot->GetCellId(),
                .Authenticator = std::move(authenticator),
            })
        , Slot_(std::move(slot))
    {
        YT_VERIFY(Slot_);

        RegisterMethod(RPC_SERVICE_METHOD_DESC(GenerateReplicationCardId));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CreateReplicationCard));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RemoveReplicationCard));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetReplicationCard));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(WatchReplicationCard));
        // COMPAT(gryzlov-ad)
        RegisterMethod(RPC_SERVICE_METHOD_DESC(FindReplicationCard));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(AlterReplicationCard));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CreateTableReplica));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RemoveTableReplica));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(AlterTableReplica));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(UpdateTableReplicaProgress));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(MigrateReplicationCards));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ResumeChaosCell));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CreateReplicationCardCollocation));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetReplicationCardCollocation));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ForsakeCoordinator));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CreateChaosLease));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetChaosLease));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(WatchChaosLease));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PingChaosLease));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PingMultipleChaosLeases));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RemoveChaosLease));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(FindChaosObject));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(IsChaosObjectExistent));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(UpdateTableProgress));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(UpdateMultipleTableProgresses));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(RemoveCellMailbox));
    }

private:
    const IChaosSlotPtr Slot_;

    struct TCachedCard
    {
        TCpuInstant Deadline;
        NChaosClient::TReplicationCardPtr CachedCard;
    };
    THashMap<TReplicationCardId, TCachedCard> ReplicationCardCache_;

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, GenerateReplicationCardId)
    {
        context->AnnotateRequest();

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->GenerateReplicationCardId(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, CreateReplicationCard)
    {
        context->AnnotateRequest();

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->CreateReplicationCard(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, RemoveReplicationCard)
    {
        auto replicationCardId = FromProto<TReplicationCardId>(request->replication_card_id());

        context->AnnotateRequest()
            .With("ReplicationCardId", replicationCardId);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->RemoveReplicationCard(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, ForsakeCoordinator)
    {
        auto coordinatorCellId = FromProto<TCellId>(request->coordinator_cell_id());

        context->AnnotateRequest()
            .With("CoordinatorCellId", coordinatorCellId);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->ForsakeCoordinator(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, RemoveCellMailbox)
    {
        auto destinationCellId = FromProto<TCellId>(request->destination_cell_id());

        context->AnnotateRequest()
            .With("DestinationCellId", destinationCellId);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->RemoveCellMailbox(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, GetReplicationCard)
    {
        SyncWithUpstream();

        auto replicationCardId = FromProto<TReplicationCardId>(request->replication_card_id());
        auto fetchOptions = FromProto<TReplicationCardFetchOptions>(request->fetch_options());

        context->AnnotateRequest()
            .With("ReplicationCardId", replicationCardId)
            .With("FetchOptions", fetchOptions);

        const auto& chaosManager = Slot_->GetChaosManager();
        auto* replicationCard = chaosManager->GetReplicationCardOrThrow(replicationCardId);
        if (!fetchOptions.IncludeProgress) {
            // Replication card is small without replication progress,
            // so do not try to copy or validate the progress if progress was not requested.
            ToProto(response->mutable_replication_card(), *replicationCard, fetchOptions);
            context->Reply();
            return;
        }

        auto awaitingCollocationId = replicationCard->GetAwaitingCollocationId();

        auto isSame = [] (const NChaosClient::TReplicationCardPtr& cachedCard, TReplicationCard* replicationCard) {
            if (cachedCard->Era != replicationCard->GetEra()) {
                return false;
            }

            auto collocationId = replicationCard->GetCollocation()
                ? replicationCard->GetCollocation()->GetId()
                : TReplicationCardCollocationId();

            if (cachedCard->ReplicationCardCollocationId != collocationId) {
                return false;
            }

            int grantedCoordinatorsCount = 0;
            for (const auto& [_, info] : replicationCard->Coordinators()) {
                if (info.State == EShortcutState::Granted) {
                    ++grantedCoordinatorsCount;
                }
            }

            if (std::ssize(cachedCard->CoordinatorCellIds) != grantedCoordinatorsCount) {
                return false;
            }

            if (cachedCard->ReplicatedTableOptions != replicationCard->GetReplicatedTableOptions()) {
                return false;
            }

            if (std::ssize(cachedCard->Replicas) != std::ssize(replicationCard->Replicas())) {
                return false;
            }

            for (const auto& [replicaId, cachedInfo] : cachedCard->Replicas) {
                auto it = replicationCard->Replicas().find(replicaId);
                if (!it ||
                    cachedInfo.State != it->second.State ||
                    cachedInfo.Mode != it->second.Mode ||
                    cachedInfo.EnableReplicatedTableTracker != it->second.EnableReplicatedTableTracker)
                {
                    return false;
                }

                // TODO(savrus): This is computationally-intensive, remove or cache.
                if (GetReplicationProgressMinTimestamp(cachedInfo.ReplicationProgress) < GetReplicationProgressMinTimestamp(it->second.ReplicationProgress)) {
                    return false;
                }
            }

            if (cachedCard->SecondaryIndices.size() != replicationCard->SecondaryIndices().size()) {
                return false;
            }

            for (const auto& secondaryIndex : replicationCard->SecondaryIndices()) {
                auto it = cachedCard->SecondaryIndices.find(secondaryIndex.IndexObjectId);
                if (it == cachedCard->SecondaryIndices.end()) {
                    return false;
                }

                if (it->second.Correspondence != secondaryIndex.Correspondence ||
                    it->second.Kind != secondaryIndex.Kind ||
                    it->second.Predicate != secondaryIndex.Predicate ||
                    it->second.UnfoldedColumns != secondaryIndex.UnfoldedColumns ||
                    bool(it->second.EvaluatedColumnsSchema) != bool(secondaryIndex.EvaluatedColumnsSchema))
                {
                    return false;
                }

                if (it->second.EvaluatedColumnsSchema) {
                    if (*it->second.EvaluatedColumnsSchema != *secondaryIndex.EvaluatedColumnsSchema) {
                        return false;
                    }
                }
            }

            return true;
        };

        NChaosClient::TReplicationCardPtr replicationCardCopy;
        auto cached = ReplicationCardCache_.find(replicationCardId);
        if (!cached || cached->second.Deadline < GetCpuInstant() || !isSame(cached->second.CachedCard, replicationCard))
        {
            auto options = TReplicationCardFetchOptions{
                .IncludeCoordinators = true,
                .IncludeProgress = true,
                .IncludeHistory = true,
                .IncludeReplicatedTableOptions = true
            };

            replicationCardCopy = replicationCard->ConvertToClientCard(options);
            ReplicationCardCache_[replicationCardId] = TCachedCard{
                .Deadline = GetCpuInstant() +
                    DurationToCpuDuration(Slot_->GetDynamicConfig()->ReplicationCardAutomatonCacheExpirationTime),
                .CachedCard = replicationCardCopy
            };
        } else {
            replicationCardCopy = cached->second.CachedCard;
        }

        const auto& invoker = Slot_->GetSnapshotStoreReadPoolInvoker();
        auto callback = BIND([context, response, replicationCard = std::move(replicationCardCopy), fetchOptions, awaitingCollocationId] {
            auto* protoReplicationCard = response->mutable_replication_card();
            ToProto(protoReplicationCard, *replicationCard, fetchOptions);
            if (!replicationCard->ReplicationCardCollocationId && awaitingCollocationId) {
                ToProto(protoReplicationCard->mutable_replication_card_collocation_id(), awaitingCollocationId);
            }
        }).AsyncVia(invoker);

        context->ReplyFrom(callback());
    }

    void DoFindChaosObject(TChaosObjectId chaosObjectId)
    {
        const auto& chaosManager = Slot_->GetChaosManager();

        switch (TypeFromId(chaosObjectId)) {
            case EObjectType::ReplicationCard: {
                auto* replicationCard = chaosManager->GetReplicationCardOrThrow(chaosObjectId);
                Y_UNUSED(replicationCard);
                break;
            }
            case EObjectType::ReplicationCardCollocation: {
                auto* collocation = chaosManager->GetReplicationCardCollocationOrThrow(chaosObjectId);
                Y_UNUSED(collocation);
                break;
            }
            case EObjectType::ChaosLease: {
                const auto& chaosLeaseManager = Slot_->GetChaosLeaseManager();
                chaosLeaseManager->ValidateEnabledState();
                auto* chaosLease = chaosLeaseManager->GetChaosLeaseOrThrow(chaosObjectId);
                Y_UNUSED(chaosLease);
                break;
            }
            default:
                THROW_ERROR_EXCEPTION("Unsupported object type: %v",
                    TypeFromId(chaosObjectId));
        }
    }

    // COMPAT(gryzlov-ad)
    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, FindReplicationCard)
    {
        SyncWithUpstream();

        auto objectId = FromProto<TObjectId>(request->replication_card_id());

        context->AnnotateRequest()
            .With("ObjectId", objectId)
            .With("Type", TypeFromId(objectId));

        DoFindChaosObject(objectId);

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, FindChaosObject)
    {
        SyncWithUpstream();

        auto objectId = FromProto<TChaosObjectId>(request->chaos_object_id());

        context->AnnotateRequest()
            .With("ChaosObjectId", objectId)
            .With("Type", TypeFromId(objectId));

        DoFindChaosObject(objectId);

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, IsChaosObjectExistent)
    {
        SyncWithUpstream();

        auto chaosObjectId = FromProto<TChaosObjectId>(request->chaos_object_id());
        auto typeFromId = TypeFromId(chaosObjectId);

        context->AnnotateRequest()
            .With("ChaosObjectId", chaosObjectId)
            .With("Type", typeFromId);

        const auto& chaosManager = Slot_->GetChaosManager();
        auto existenceResult = chaosManager->IsChaosObjectExistent(chaosObjectId);
        switch (existenceResult) {
            case EExistenceResult::Available:
                response->mutable_chaos_object_exists();
                break;

            case EExistenceResult::Absent:
                response->mutable_chaos_object_is_absent();
                break;

            case EExistenceResult::NonExistent:
                response->mutable_chaos_object_does_not_exist();
                break;
        }

        context->AnnotateResponse()
            .With("ExistenceResult", existenceResult);
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, CreateTableReplica)
    {
        auto replicationCardId = FromProto<TReplicationCardId>(request->replication_card_id());
        const auto& clusterName = request->cluster_name();
        const auto& replicaPath = request->replica_path();

        context->AnnotateRequest()
            .With("ReplicationCardId", replicationCardId)
            .With("ClusterName", clusterName)
            .With("ReplicaPath", replicaPath);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->CreateTableReplica(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, RemoveTableReplica)
    {
        auto replicationCardId = FromProto<TReplicationCardId>(request->replication_card_id());
        auto replicaId = FromProto<TReplicaId>(request->replica_id());

        context->AnnotateRequest()
            .With("ReplicationCardId", replicationCardId)
            .With("ReplicaId", replicaId);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->RemoveTableReplica(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, AlterTableReplica)
    {
        auto replicationCardId = FromProto<TReplicationCardId>(request->replication_card_id());
        auto replicaId = FromProto<TTableId>(request->replica_id());

        auto mode = request->has_mode()
            ? std::make_optional(FromProto<ETableReplicaMode>(request->mode()))
            : std::nullopt;
        if (mode && !IsStableReplicaMode(*mode)) {
            THROW_ERROR_EXCEPTION("Invalid replica mode %Qlv", *mode);
        }

        auto enabled = request->has_enabled()
            ? std::make_optional(request->enabled())
            : std::nullopt;

        auto replicaPath = request->has_replica_path()
            ? std::make_optional(request->replica_path())
            : std::nullopt;

        bool force = request->force();

        context->AnnotateRequest()
            .With("ReplicationCardId", replicationCardId)
            .With("ReplicaId", replicaId)
            .With("Mode", mode)
            .With("Enabled", enabled)
            .With("ReplicaPath", replicaPath)
            .With("Force", force);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->AlterTableReplica(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, UpdateTableReplicaProgress)
    {
        auto replicationCardId = FromProto<TReplicationCardId>(request->replication_card_id());
        auto replicaId = FromProto<TTableId>(request->replica_id());
        auto progress = FromProto<TReplicationProgress>(request->replication_progress());

        context->AnnotateRequest()
            .With("ReplicationCardId", replicationCardId)
            .With("ReplicaId", replicaId)
            .With("ReplicationProgress", progress);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->UpdateTableReplicaProgress(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, UpdateTableProgress)
    {
        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->UpdateTableProgress(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, UpdateMultipleTableProgresses)
    {
        int replicationCardUpdatesSize = request->replication_card_progress_updates().size();
        context->AnnotateRequest()
            .With("ReplicationCardCount", replicationCardUpdatesSize);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->UpdateMultipleTableProgresses(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, AlterReplicationCard)
    {
        auto replicationCardId = FromProto<TReplicationCardId>(request->replication_card_id());

        context->AnnotateRequest()
            .With("ReplicationCardId", replicationCardId);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->AlterReplicationCard(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, MigrateReplicationCards)
    {
        auto replicationCardIds = FromProto<std::vector<TReplicationCardId>>(request->replication_card_ids());
        bool migrateAllReplicationCards = request->migrate_all_replication_cards();
        bool suspendChaosCell = request->suspend_chaos_cell();

        context->AnnotateRequest()
            .With("ReplicationCardIds", replicationCardIds)
            .With("MigrateAllReplicationCards", migrateAllReplicationCards)
            .With("SuspendChaosCell", suspendChaosCell);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->MigrateReplicationCards(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, ResumeChaosCell)
    {
        context->AnnotateRequest();

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->ResumeChaosCell(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, CreateReplicationCardCollocation)
    {
        auto replicationCardIds = FromProto<std::vector<TReplicationCardId>>(request->replication_card_ids());

        context->AnnotateRequest()
            .With("ReplicationCardIds", replicationCardIds)
            .With("Options", request->options());

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->CreateReplicationCardCollocation(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, GetReplicationCardCollocation)
    {
        SyncWithUpstream();

        auto replicationCardCollocationId = FromProto<TReplicationCardCollocationId>(
            request->replication_card_collocation_id());
        context->AnnotateRequest()
            .With("ReplicationCardCollocationId", replicationCardCollocationId);

        const auto& chaosManager = Slot_->GetChaosManager();
        auto* collocation = chaosManager->GetReplicationCardCollocationOrThrow(replicationCardCollocationId);
        auto replicationCardIds = collocation->GetReplicationCardIds();

        context->AnnotateResponse()
            .With("ReplicationCardIds", replicationCardIds);
        ToProto(response->mutable_replication_card_ids(), replicationCardIds);
        response->set_options(ToProto(ConvertToYsonString(collocation->Options())));
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, WatchReplicationCard)
    {
        auto replicationCardId = FromProto<TReplicationCardId>(request->replication_card_id());
        auto cacheTimestamp = FromProto<TTimestamp>(request->replication_card_cache_timestamp());

        context->AnnotateRequest()
            .With("ReplicationCardId", replicationCardId)
            .With("Timestamp", cacheTimestamp);

        const auto& replicationCardWatcher = Slot_->GetReplicationCardsWatcher();
        replicationCardWatcher->WatchObject(
            replicationCardId,
            cacheTimestamp,
            CreateReplicationCardWatcherCallbacks(std::move(context)));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, CreateChaosLease)
    {
        context->AnnotateRequest();

        const auto& chaosLeaseManager = Slot_->GetChaosLeaseManager();
        chaosLeaseManager->CreateChaosLease(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, GetChaosLease)
    {
        auto chaosLeaseId = FromProto<TChaosLeaseId>(request->chaos_lease_id());

        context->AnnotateRequest()
            .With("ChaosLeaseId", chaosLeaseId);

        const auto& chaosLeaseManager = Slot_->GetChaosLeaseManager();
        chaosLeaseManager->ValidateEnabledState();
        auto* chaosLease = chaosLeaseManager->GetChaosLeaseOrThrow(chaosLeaseId);
        auto clientLease = chaosLease->ConvertToClientLease();
        response->set_timeout(ToProto(clientLease->Timeout));
        ToProto(response->mutable_coordinator_cell_ids(), clientLease->CoordinatorCellIds);

        auto futureLastPingTime = chaosLeaseManager->GetChaosLeaseTracker()->GetLastPingTime(chaosLeaseId)
            .Apply(BIND([=] (TInstant lastPingTime) {
                response->set_last_ping_time(ToProto(lastPingTime));
            }));

        context->ReplyFrom(futureLastPingTime);
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, WatchChaosLease)
    {
        auto chaosLeaseId = FromProto<TChaosLeaseId>(request->chaos_lease_id());
        auto cacheTimestamp = FromProto<TTimestamp>(request->chaos_lease_cache_timestamp());

        context->AnnotateRequest()
            .With("ChaosLeaseId", chaosLeaseId)
            .With("Timestamp", cacheTimestamp);

        const auto& chaosLeaseManager = Slot_->GetChaosLeaseManager();
        chaosLeaseManager->ValidateEnabledState();

        Slot_->GetChaosLeasesWatcher()->WatchObject(
            chaosLeaseId,
            cacheTimestamp,
            CreateChaosLeaseWatcherCallbacks(std::move(context)));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, RemoveChaosLease)
    {
        auto chaosLeaseId = FromProto<TChaosLeaseId>(request->chaos_lease_id());

        context->AnnotateRequest()
            .With("ChaosLeaseId", chaosLeaseId);

        const auto& chaosLeaseManager = Slot_->GetChaosLeaseManager();
        chaosLeaseManager->RemoveChaosLease(std::move(context));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, PingChaosLease)
    {
        auto chaosLeaseId = FromProto<TChaosLeaseId>(context->Request().chaos_lease_id());
        bool pingAncestors = context->Request().ping_ancestors();

        context->AnnotateRequest()
            .With("ChaosLeaseId", chaosLeaseId)
            .With("PingAncestors", pingAncestors);


        const auto& chaosLeaseManager = Slot_->GetChaosLeaseManager();
        context->ReplyFrom(chaosLeaseManager->PingChaosLease(chaosLeaseId, pingAncestors));
    }

    DECLARE_RPC_SERVICE_METHOD(NChaosClient::NProto, PingMultipleChaosLeases)
    {
        context->AnnotateRequest()
            .With("ChaosLeaseCount", request->subrequests_size());

        const auto& chaosLeaseManager = Slot_->GetChaosLeaseManager();
        chaosLeaseManager->ValidateEnabledState();

        std::vector<TFuture<void>> pingFutures;
        pingFutures.reserve(request->subrequests_size());
        for (const auto& subrequest : request->subrequests()) {
            auto chaosLeaseId = FromProto<TChaosLeaseId>(subrequest.chaos_lease_id());
            pingFutures.push_back(chaosLeaseManager->PingChaosLease(
                chaosLeaseId,
                subrequest.ping_ancestors()));
        }

        context->ReplyFrom(AllSet(std::move(pingFutures))
            .AsUnique()
            .Apply(BIND([
                request,
                response
            ] (std::vector<TErrorOr<void>>&& results) {
                response->mutable_subresponses()->Reserve(results.size());
                for (int index = 0; index < std::ssize(results); ++index) {
                    auto* subresponse = response->add_subresponses();
                    subresponse->mutable_chaos_lease_id()->CopyFrom(
                        request->subrequests(index).chaos_lease_id());
                    if (!results[index].IsOK()) {
                        ToProto(subresponse->mutable_error(), std::move(results[index]));
                    }
                }
            })));
    }
};

IServicePtr CreateChaosNodeService(
    IChaosSlotPtr slot,
    IAuthenticatorPtr authenticator)
{
    return New<TChaosNodeService>(std::move(slot), std::move(authenticator));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosNode
