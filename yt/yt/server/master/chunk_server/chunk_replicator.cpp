#include "chunk_replicator.h"

#include "chunk.h"
#include "chunk_list.h"
#include "chunk_manager.h"
#include "chunk_owner_base.h"
#include "chunk_placement.h"
#include "chunk_replica.h"
#include "chunk_replica_fetcher.h"
#include "chunk_scanner.h"
#include "chunk_statistics.h"
#include "chunk_tree_traverser.h"
#include "chunk_view.h"
#include "config.h"
#include "data_node_tracker.h"
#include "domestic_medium.h"
#include "helpers.h"
#include "incumbency_epoch.h"
#include "job.h"
#include "job_registry.h"
#include "private.h"
#include "sequoia_chunk_refresher.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>
#include <yt/yt/server/master/cell_master/world_initializer.h>

#include <yt/yt/server/master/cell_master/proto/multicell_node_statistics.pb.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>
#include <yt/yt/server/master/cypress_server/node.h>

#include <yt/yt/server/master/incumbent_server/incumbent_manager.h>

#include <yt/yt/server/master/node_tracker_server/data_center.h>
#include <yt/yt/server/master/node_tracker_server/host.h>
#include <yt/yt/server/master/node_tracker_server/node.h>
#include <yt/yt/server/master/node_tracker_server/node_directory_builder.h>
#include <yt/yt/server/master/node_tracker_server/node_tracker.h>
#include <yt/yt/server/master/node_tracker_server/rack.h>

#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/server/master/security_server/account.h>

#include <yt/yt/server/lib/chunk_server/proto/job.pb.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>

#include <yt/yt/ytlib/node_tracker_client/helpers.h>

#include <yt/yt/ytlib/sequoia_client/records/location_replicas.record.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/misc/protobuf_helpers.h>
#include <yt/yt/core/misc/serialize.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/ytree/ypath_proxy.h>

#include <library/cpp/yt/compact_containers/compact_queue.h>
#include <library/cpp/yt/compact_containers/compact_vector.h>

#include <array>
#include <ranges>

namespace NYT::NChunkServer {

using namespace NConcurrency;
using namespace NYTree;
using namespace NYson;
using namespace NHydra;
using namespace NObjectClient;
using namespace NProfiling;
using namespace NChunkServer::NProto;
using namespace NChunkClient;
using namespace NChunkClient::NProto;
using namespace NNodeTrackerClient;
using namespace NNodeTrackerClient::NProto;
using namespace NNodeTrackerServer;
using namespace NIncumbentClient;
using namespace NObjectServer;
using namespace NCellMaster;
using namespace NTransactionClient;
using namespace NServer;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ChunkServerLogger;

////////////////////////////////////////////////////////////////////////////////

class TReplicationJob
    : public TJob
{
public:
    DEFINE_BYREF_RO_PROPERTY(TNodePtrWithReplicaAndMediumIndexList, TargetReplicas);
    DEFINE_BYVAL_RO_PROPERTY(TNodeId, TargetNodeId);

public:
    TReplicationJob(
        TJobId jobId,
        TJobEpoch jobEpoch,
        TNode* node,
        TChunkPtrWithReplicaIndex chunkWithIndex,
        const TNodePtrWithReplicaAndMediumIndexList& targetReplicas,
        TNodeId targetNodeId)
        : TJob(
            jobId,
            EJobType::ReplicateChunk,
            jobEpoch,
            node,
            TReplicationJob::GetResourceUsage(chunkWithIndex.GetPtr()),
            TChunkIdWithIndexes(
                chunkWithIndex.GetPtr()->GetId(),
                chunkWithIndex.GetReplicaIndex(),
                AllMediaIndex))
        , TargetReplicas_(targetReplicas)
        , TargetNodeId_(targetNodeId)
    { }

    bool FillJobSpec(TBootstrap* /*bootstrap*/, TJobSpec* jobSpec) const override
    {
        auto* jobSpecExt = jobSpec->MutableExtension(TReplicateChunkJobSpecExt::replicate_chunk_job_spec_ext);
        ToProto(jobSpecExt->mutable_chunk_id(), EncodeChunkId(ChunkIdWithIndexes_));
        jobSpecExt->set_source_medium_index(ChunkIdWithIndexes_.MediumIndex);
        jobSpecExt->set_is_pull_replication_job(TargetNodeId_ != InvalidNodeId);

        NNodeTrackerServer::TNodeDirectoryBuilder builder(jobSpecExt->mutable_node_directory());
        for (auto replica : TargetReplicas_) {
            jobSpecExt->add_target_replicas(ToProto(replica));
            if (replica.GetPtr()) {
                builder.Add(replica);
            }
        }

        return true;
    }

private:
    static TNodeResources GetResourceUsage(TChunk* chunk)
    {
        auto dataSize = chunk->GetPartDiskSpace();

        TNodeResources resourceUsage;
        resourceUsage.set_replication_slots(1);
        resourceUsage.set_replication_data_size(dataSize);

        return resourceUsage;
    }
};

DEFINE_REFCOUNTED_TYPE(TReplicationJob)

////////////////////////////////////////////////////////////////////////////////

class TRemovalJob
    : public TJob
{
public:
    // NB: This field is used for job rescheduling.
    DEFINE_BYREF_RO_PROPERTY(TChunkLocationUuid, ChunkLocationUuid);

public:
    TRemovalJob(
        TJobId jobId,
        TJobEpoch jobEpoch,
        TNode* node,
        TChunk* chunk,
        TChunkIdWithIndexes replica,
        TChunkLocationUuid locationUuid)
        : TJob(
            jobId,
            EJobType::RemoveChunk,
            jobEpoch,
            node,
            TRemovalJob::GetResourceUsage(),
            replica)
        , ChunkLocationUuid_(locationUuid)
        , Chunk_(chunk)
    { }

    bool FillJobSpec(TBootstrap* /*bootstrap*/, TJobSpec* jobSpec) const override
    {
        auto* jobSpecExt = jobSpec->MutableExtension(TRemoveChunkJobSpecExt::remove_chunk_job_spec_ext);
        ToProto(jobSpecExt->mutable_chunk_id(), EncodeChunkId(ChunkIdWithIndexes_));
        // COMPAT(aleksandra-zh).
        jobSpecExt->set_medium_index(ChunkIdWithIndexes_.MediumIndex);
        ToProto(jobSpecExt->mutable_location_uuid(), ChunkLocationUuid_);

        if (!IsObjectAlive(Chunk_)) {
            jobSpecExt->set_chunk_is_dead(true);
            return true;
        }

        return true;
    }

private:
    const TEphemeralObjectPtr<TChunk> Chunk_;

    static TNodeResources GetResourceUsage()
    {
        TNodeResources resourceUsage;
        resourceUsage.set_removal_slots(1);

        return resourceUsage;
    }
};

DEFINE_REFCOUNTED_TYPE(TRemovalJob)

////////////////////////////////////////////////////////////////////////////////

class TRepairJob
    : public TJob
{
public:
    DEFINE_BYREF_RO_PROPERTY(TNodePtrWithReplicaAndMediumIndexList, TargetReplicas);

public:
    TRepairJob(
        TJobId jobId,
        TJobEpoch jobEpoch,
        TNode* node,
        i64 jobMemoryUsage,
        TChunk* chunk,
        const TNodePtrWithReplicaAndMediumIndexList& targetReplicas,
        bool decommission)
        : TJob(
            jobId,
            EJobType::RepairChunk,
            jobEpoch,
            node,
            TRepairJob::GetResourceUsage(chunk, jobMemoryUsage),
            TChunkIdWithIndexes{chunk->GetId(), GenericChunkReplicaIndex, GenericMediumIndex})
        , TargetReplicas_(targetReplicas)
        , Chunk_(chunk)
        , Decommission_(decommission)
    { }

    bool FillJobSpec(TBootstrap* bootstrap, TJobSpec* jobSpec) const override
    {
        if (!IsObjectAlive(Chunk_)) {
            return false;
        }

        auto* jobSpecExt = jobSpec->MutableExtension(TRepairChunkJobSpecExt::repair_chunk_job_spec_ext);
        jobSpecExt->set_erasure_codec(ToProto(Chunk_->GetErasureCodec()));
        ToProto(jobSpecExt->mutable_chunk_id(), Chunk_->GetId());
        jobSpecExt->set_decommission(Decommission_);

        if (Chunk_->IsJournal()) {
            YT_VERIFY(Chunk_->IsSealed());
            jobSpecExt->set_row_count(Chunk_->GetPhysicalSealedRowCount());
        }

        NNodeTrackerServer::TNodeDirectoryBuilder builder(jobSpecExt->mutable_node_directory());

        const auto& chunkManager = bootstrap->GetChunkManager();
        const auto& chunkReplicaFetcher = chunkManager->GetChunkReplicaFetcher();

        // This is context switch, but Chunk_ is ephemeral pointer.
        auto replicasOrError = chunkReplicaFetcher->GetChunkReplicas(Chunk_, /*includeUnapproved*/ false);
        if (!replicasOrError.IsOK()) {
            return false;
        }
        const auto& sourceReplicas = replicasOrError.Value();
        builder.Add(sourceReplicas);
        ToProto(jobSpecExt->mutable_source_replicas(), sourceReplicas);

        jobSpecExt->set_striped_erasure_chunk(Chunk_->GetStripedErasure());

        for (auto replica : TargetReplicas_) {
            jobSpecExt->add_target_replicas(ToProto(replica));
            builder.Add(replica);
        }

        return true;
    }

private:
    const TEphemeralObjectPtr<TChunk> Chunk_;
    const bool Decommission_;

    static TNodeResources GetResourceUsage(TChunk* chunk, i64 jobMemoryUsage)
    {
        auto dataSize = chunk->GetPartDiskSpace();

        TNodeResources resourceUsage;
        resourceUsage.set_repair_slots(1);
        resourceUsage.set_system_memory(jobMemoryUsage);
        resourceUsage.set_repair_data_size(dataSize);

        return resourceUsage;
    }
};

DEFINE_REFCOUNTED_TYPE(TRepairJob)

////////////////////////////////////////////////////////////////////////////////

class TChunkStatisticsCalculatorCallbacks
    : public IChunkStatisticsCalculatorCallbacks
{
public:
    TChunkStatisticsCalculatorCallbacks(
        TBootstrap* bootstrap,
        TChunkPlacementPtr chunkPlacement)
        : Bootstrap_(bootstrap)
        , ChunkPlacement_(std::move(chunkPlacement))
    { }

    TMedium* FindMediumByIndex(int mediumIndex) const override
    {
        return Bootstrap_->GetChunkManager()->FindMediumByIndex(mediumIndex);
    }

    TChunkRequisitionRegistry* GetChunkRequisitionRegistry() const override
    {
        return Bootstrap_->GetChunkManager()->GetChunkRequisitionRegistry();
    }

    const TDynamicChunkManagerConfigPtr& GetDynamicConfig() const override
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->ChunkManager;
    }

    NLogging::ELogLevel GetChunkLogLevel(const TChunk* chunk) const override
    {
        return ::NYT::NChunkServer::GetChunkLogLevel(chunk, Bootstrap_->GetChunkManager());
    }

    int GetMaxReplicasPerRack(int mediumIndex, const TChunk* chunk) const override
    {
        return ChunkPlacement_->GetMaxReplicasPerRack(mediumIndex, chunk);
    }

    int GetMaxReplicasPerDataCenter(
        int mediumIndex,
        const TChunk* chunk,
        const TDataCenter* dataCenter) const override
    {
        return ChunkPlacement_->GetMaxReplicasPerDataCenter(
            mediumIndex,
            chunk,
            dataCenter);
    }

    bool IsDataCenterTemporarilyUnavailable(const TDataCenter* dataCenter) const override
    {
        return ChunkPlacement_->IsDataCenterTemporarilyUnavailable(dataCenter);
    }

    TNodeList GetConsistentPlacementWriteTargets(
        const TChunk* chunk,
        int mediumIndex) const override
    {
        return ChunkPlacement_->GetConsistentPlacementWriteTargets(chunk, mediumIndex);
    }

private:
    TBootstrap* const Bootstrap_;
    const TChunkPlacementPtr ChunkPlacement_;
};

////////////////////////////////////////////////////////////////////////////////

TChunkReplicator::TChunkReplicator(
    TChunkManagerConfigPtr config,
    TBootstrap* bootstrap,
    TChunkPlacementPtr chunkPlacement,
    IJobRegistryPtr jobRegistry)
    : TShardedIncumbentBase(
        bootstrap->GetIncumbentManager(),
        EIncumbentType::ChunkReplicator)
    , Config_(std::move(config))
    , Bootstrap_(bootstrap)
    , ChunkPlacement_(std::move(chunkPlacement))
    , JobRegistry_(std::move(jobRegistry))
    , ChunkStatisticsCalculator_(std::make_unique<TChunkStatisticsCalculator>(
        Config_,
        New<TChunkStatisticsCalculatorCallbacks>(Bootstrap_, ChunkPlacement_)))
    , BlobRefreshScanner_(std::make_unique<TChunkRefreshScanner>(
        Bootstrap_,
        EChunkScanKind::Refresh,
        /*journal*/ false))
    , JournalRefreshScanner_(std::make_unique<TChunkRefreshScanner>(
        Bootstrap_,
        EChunkScanKind::Refresh,
        /*journal*/ true))
    , SequoiaChunkRefresher_(CreateSequoiaChunkRefresher(bootstrap))
    , BlobRequisitionUpdateScanner_(std::make_unique<TChunkScanner>(
        Bootstrap_,
        EChunkScanKind::RequisitionUpdate,
        /*journal*/ false))
    , JournalRequisitionUpdateScanner_(std::make_unique<TChunkScanner>(
        Bootstrap_,
        EChunkScanKind::RequisitionUpdate,
        /*journal*/ true))
    , ChunksAwaitingRequisitionUpdateScheduling_(std::make_unique<TChunkScanQueue>(
        Bootstrap_,
        EChunkScanKind::RequisitionUpdate))
{
    BlobRefreshQueueWaitTime_ = ChunkServerProfiler().TimeGauge("/blob_refresh_queue_wait_time");
    JournalRefreshQueueWaitTime_ = ChunkServerProfiler().TimeGauge("/journal_refresh_queue_wait_time");

    ChunkRepairQueues_.resize(RepairPriorityCount);
    ChunkRepairQueueBalancers_.reserve(RepairPriorityCount);
    for (int priority = 0; priority < RepairPriorityCount; ++priority) {
        ChunkRepairQueueBalancers_.emplace_back(
            Config_->RepairQueueBalancerWeightDecayFactor,
            Config_->RepairQueueBalancerWeightDecayInterval);
    }

    const auto& configManager = Bootstrap_->GetConfigManager();
    configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TChunkReplicator::OnDynamicConfigChanged, MakeWeak(this)));

    const auto& incumbentManager = Bootstrap_->GetIncumbentManager();
    incumbentManager->RegisterIncumbent(this);

    std::fill(JobEpochs_.begin(), JobEpochs_.end(), InvalidJobEpoch);
    for (int shardIndex = 0; shardIndex < ChunkShardCount; ++shardIndex) {
        SetIncumbencyEpoch(shardIndex, InvalidIncumbencyEpoch);
    }

    LocationShards_.reserve(TypicalChunkLocationCount * ChunkShardCount);

    YT_VERIFY(GetShardCount() == ChunkShardCount);
}

TChunkReplicator::~TChunkReplicator() = default;

void TChunkReplicator::OnEpochStarted()
{
    RefreshExecutor_ = New<TPeriodicExecutor>(
        Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ChunkRefresher),
        BIND(&TChunkReplicator::OnRefresh, MakeWeak(this)),
        GetDynamicConfig()->ChunkRefreshPeriod);
    RefreshExecutor_->Start();

    EnabledCheckExecutor_ = New<TPeriodicExecutor>(
        Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::Periodic),
        BIND(&TChunkReplicator::OnCheckEnabled, MakeWeak(this)),
        GetDynamicConfig()->ReplicatorEnabledCheckPeriod);
    EnabledCheckExecutor_->Start();

    ScheduleChunkRequisitionUpdatesExecutor_ = New<TPeriodicExecutor>(
        Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ChunkRequisitionUpdater),
        BIND(&TChunkReplicator::OnScheduleChunkRequisitionUpdatesFlush, MakeWeak(this)),
        GetDynamicConfig()->ScheduledChunkRequisitionUpdatesFlushPeriod);
    ScheduleChunkRequisitionUpdatesExecutor_->Start();

    RequisitionUpdateExecutor_ = New<TPeriodicExecutor>(
        Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ChunkRequisitionUpdater),
        BIND(&TChunkReplicator::OnRequisitionUpdate, MakeWeak(this)),
        GetDynamicConfig()->ChunkRequisitionUpdatePeriod);
    RequisitionUpdateExecutor_->Start();

    FinishedRequisitionTraverseFlushExecutor_ = New<TPeriodicExecutor>(
        Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ChunkRequisitionUpdater),
        BIND(&TChunkReplicator::OnFinishedRequisitionTraverseFlush, MakeWeak(this)),
        GetDynamicConfig()->FinishedChunkListsRequisitionTraverseFlushPeriod);
    FinishedRequisitionTraverseFlushExecutor_->Start();

    SequoiaChunkRefresher_->AdjustRefresherState();

    // Just in case. See OnCheckEnabled().
    ReplicatorEnabled_ = false;
}

void TChunkReplicator::OnEpochFinished()
{
    LastPerNodeProfilingTime_ = TInstant::Zero();

    if (RefreshExecutor_) {
        YT_UNUSED_FUTURE(RefreshExecutor_->Stop());
        RefreshExecutor_.Reset();
    }

    if (ScheduleChunkRequisitionUpdatesExecutor_) {
        YT_UNUSED_FUTURE(ScheduleChunkRequisitionUpdatesExecutor_->Stop());
        ScheduleChunkRequisitionUpdatesExecutor_.Reset();
    }

    if (RequisitionUpdateExecutor_) {
        YT_UNUSED_FUTURE(RequisitionUpdateExecutor_->Stop());
        RequisitionUpdateExecutor_.Reset();
    }

    if (FinishedRequisitionTraverseFlushExecutor_) {
        YT_UNUSED_FUTURE(FinishedRequisitionTraverseFlushExecutor_->Stop());
        FinishedRequisitionTraverseFlushExecutor_.Reset();
    }

    if (EnabledCheckExecutor_) {
        YT_UNUSED_FUTURE(EnabledCheckExecutor_->Stop());
        EnabledCheckExecutor_.Reset();
    }

    SequoiaChunkRefresher_->AdjustRefresherState();

    ClearChunkRequisitionCache();
    TmpRequisitionRegistry_.Clear();

    ChunksAwaitingRequisitionUpdateScheduling_->Clear();
    ChunkListIdsWithFinishedRequisitionTraverse_.clear();

    for (int priority = 0; priority < RepairPriorityCount; ++priority) {
        for (auto& [_, queue] : ChunkRepairQueues(priority)) {
            for (auto chunkWithIndexes : queue) {
                chunkWithIndexes.GetPtr()->SetRepairQueueIterator(
                    chunkWithIndexes.GetMediumIndex(),
                    priority,
                    TChunkRepairQueueIterator());
            }
            queue.clear();
        }
        ChunkRepairQueueBalancer(priority).ResetWeights();
    }

    ChunkIdsPendingEndorsementRegistration_.clear();

    for (auto jobType : TEnumTraits<EJobType>::GetDomainValues()) {
        for (auto reason : TEnumTraits<EMisscheduleReason>::GetDomainValues()) {
            MisscheduledJobs_[jobType][reason] = 0;
        }
    }

    ReplicatorEnabled_ = false;
    RefreshEnabled_ = false;
    SequoiaRefreshEnabled_ = false;
    RequisitionUpdateEnabled_ = false;
}

void TChunkReplicator::OnIncumbencyStarted(int shardIndex)
{
    TShardedIncumbentBase::OnIncumbencyStarted(shardIndex);

    StartRefreshes(shardIndex);
    StartRequisitionUpdates(shardIndex);

    auto& jobEpoch = JobEpochs_[shardIndex];
    YT_VERIFY(jobEpoch == InvalidJobEpoch);
    jobEpoch = JobRegistry_->StartEpoch();
    SetIncumbencyEpoch(shardIndex, jobEpoch);

    LastActiveShardSetUpdateTime_ = TInstant::Now();

    SequoiaChunkRefresher_->AdjustRefresherState();

    YT_TLOG_INFO("Incumbency started")
        .With("ShardIndex", shardIndex)
        .With("JobEpoch", jobEpoch);
}

void TChunkReplicator::OnIncumbencyFinished(int shardIndex)
{
    TShardedIncumbentBase::OnIncumbencyFinished(shardIndex);

    StopRefreshes(shardIndex);
    StopRequisitionUpdates(shardIndex);

    auto& jobEpoch = JobEpochs_[shardIndex];
    YT_VERIFY(jobEpoch != InvalidJobEpoch);
    JobRegistry_->OnEpochFinished(jobEpoch);
    auto previousJobEpoch = std::exchange(jobEpoch, InvalidJobEpoch);
    SetIncumbencyEpoch(shardIndex, jobEpoch);

    LastActiveShardSetUpdateTime_ = TInstant::Now();

    SequoiaChunkRefresher_->AdjustRefresherState();

    YT_TLOG_INFO("Incumbency finished")
        .With("ShardIndex", shardIndex)
        .With("JobEpoch", previousJobEpoch);
}

void TChunkReplicator::TouchChunk(TChunk* chunk)
{
    // Fast path.
    if (!ShouldProcessChunk(chunk)) {
        return;
    }

    // Slow path.
    TouchChunkInRepairQueues(chunk);
}

TCompactMediumMap<EChunkStatus> TChunkReplicator::ComputeChunkStatuses(
    TChunk* chunk,
    const TStoredChunkReplicaList& replicas)
{
    VerifyPersistentStateRead();

    TCompactMediumMap<EChunkStatus> result;

    auto statistics = ChunkStatisticsCalculator_->ComputeChunkStatistics(chunk, replicas);

    for (const auto& [mediumIndex, mediumStatistics] : statistics.PerMediumStatistics) {
        result[mediumIndex] = mediumStatistics.Status;
    }

    return result;
}

ECrossMediumChunkStatus TChunkReplicator::ComputeCrossMediumChunkStatus(
    TChunk* chunk,
    const TStoredChunkReplicaList& replicas)
{
    return ChunkStatisticsCalculator_->ComputeChunkStatistics(chunk, replicas).Status;
}

void TChunkReplicator::OnNodeDisposedOrRestarted(TNode* node)
{
    const auto& chunkManager = Bootstrap_->GetChunkManager();

    auto unlockChunks = [&] (const auto& chunkIds) {
        for (auto chunkId : chunkIds) {
            EraseOrCrash(RemovalLockedChunkIds_, chunkId);

            if (auto* chunk = chunkManager->FindChunk(chunkId); IsObjectAlive(chunk)) {
                ScheduleChunkRefresh(chunk);
            }

            YT_TLOG_DEBUG("Unlocked removing replicas for chunk on node unregistration")
                .With("ChunkId", chunkId)
                .With("NodeAddress", node->GetDefaultAddress());
        }
    };

    unlockChunks(node->RemovalJobScheduledChunkIds());
    node->RemovalJobScheduledChunkIds().clear();

    unlockChunks(GetValues(node->AwaitingHeartbeatChunkIds()));
    node->AwaitingHeartbeatChunkIds().clear();

    for (auto location : node->ChunkLocations()) {
        YT_VERIFY(location->ChunkSealQueue().empty());
        YT_VERIFY(location->ChunkRemovalQueue().empty());
    }
    for (const auto& queue : node->ChunkPushReplicationQueues()) {
        YT_VERIFY(queue.empty());
    }

    // ChunksBeingPulled may still contain chunks and it is ok, as it is a responsibility
    // of source nodes to remove corresponding chunks.

    YT_VERIFY(node->PushReplicationTargetNodeIds().empty());
}

void TChunkReplicator::OnNodeUnregistered(TNode* node)
{
    const auto& nodeTracker = Bootstrap_->GetNodeTracker();
    node->ClearPushReplicationTargetNodeIds(nodeTracker);

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    for (auto& queue : node->ChunkPullReplicationQueues()) {
        for (const auto& [chunkReplica, mediumSet] : queue) {
            if (auto* chunk = chunkManager->FindChunk(chunkReplica.Id); IsObjectAlive(chunk)) {
                ScheduleChunkRefresh(chunk);
            }
        }
    }
}

void TChunkReplicator::OnChunkDestroyed(TChunk* chunk)
{
    // NB: We have to handle chunk here even if it should not be processed by replicator
    // since it may be in some of the queues being put when replicator processed this chunk.
    GetChunkRefreshScanner(chunk)->OnChunkDestroyed(chunk);
    GetChunkRequisitionUpdateScanner(chunk)->OnChunkDestroyed(chunk);
    ResetChunkStatus(chunk);
    RemoveFromChunkRepairQueues(chunk);
}

void TChunkReplicator::RemoveFromChunkReplicationQueues(
    TNode* node,
    TChunkIdWithIndex chunkIdWithIndex)
{
    auto chunkId = chunkIdWithIndex.Id;
    const auto& pullReplicationNodeIds = node->PushReplicationTargetNodeIds();
    if (auto it = pullReplicationNodeIds.find(chunkId); it != pullReplicationNodeIds.end()) {
        for (auto [mediumIndex, nodeId] : it->second) {
            UnrefChunkBeingPulled(nodeId, chunkId, mediumIndex);
        }
    }
    node->RemoveFromChunkReplicationQueues(chunkIdWithIndex);
}

void TChunkReplicator::OnReplicaRemoved(
    TChunkLocation* location,
    TChunkPtrWithReplicaIndex replica,
    ERemoveReplicaReason reason)
{
    auto* chunk = replica.GetPtr();
    auto node = location->GetNode();

    auto chunkIdWithIndex = TChunkIdWithIndex(chunk->GetId(), replica.GetReplicaIndex());
    // NB: It's OK to remove all replicas from replication queues here because
    // if some replica is removed we need to schedule chunk refresh anyway.
    RemoveFromChunkReplicationQueues(node, chunkIdWithIndex);
    if (reason != ERemoveReplicaReason::ChunkDestroyed) {
        location->RemoveFromChunkRemovalQueue(chunkIdWithIndex);
    }
    if (chunk->IsJournal()) {
        location->RemoveFromChunkSealQueue(chunkIdWithIndex);
    }
}

void TChunkReplicator::UnrefChunkBeingPulled(
    TNodeId nodeId,
    TChunkId chunkId,
    int mediumIndex)
{
    const auto& nodeTracker = Bootstrap_->GetNodeTracker();
    if (auto* node = nodeTracker->FindNode(nodeId)) {
        node->UnrefChunkBeingPulled(chunkId, mediumIndex);
    }
}

EMisscheduleReason TChunkReplicator::TryScheduleOffshoreReplicationJob(
    IJobSchedulingContext* context,
    TChunkPtrWithReplicaIndex chunkWithIndex,
    int targetMediumIndex,
    const TStoredChunkReplicaList& replicas)
{
    auto* sourceNode = context->GetNode();
    auto* chunk = chunkWithIndex.GetPtr();
    auto replicaIndex = chunkWithIndex.GetReplicaIndex();

    if (!IsObjectAlive(chunk)) {
        return EMisscheduleReason::None;
    }

    if (chunk->GetScanFlag(EChunkScanKind::Refresh)) {
        return EMisscheduleReason::None;
    }

    if (chunk->HasJobs()) {
        return EMisscheduleReason::None;
    }

    auto replicationFactor = ChunkStatisticsCalculator_->GetChunkAggregatedReplicationFactor(
        chunk,
        targetMediumIndex);

    auto statistics = ChunkStatisticsCalculator_->ComputeChunkStatistics(chunk, replicas);
    const auto& mediumStatistics = statistics.PerMediumStatistics[targetMediumIndex];

    if (Any(statistics.Status & ECrossMediumChunkStatus::Lost)) {
        return EMisscheduleReason::None;
    }

    if (mediumStatistics.ReplicaCount[replicaIndex] > replicationFactor) {
        return EMisscheduleReason::None;
    }

    if (!Any(mediumStatistics.Status & EChunkStatus::Underreplicated)) {
        return EMisscheduleReason::None;
    }

    if (chunk->IsJournal()) {
        // TODO(ponasneko-rs): support journals.
        YT_TLOG_ALERT("Trying to replicate journals to s3, ignoring")
            .With("ChunkId", chunkWithIndex);
        return EMisscheduleReason::None;
    }

    TNodePtrWithReplicaAndMediumIndexList targetReplicas;
    targetReplicas.emplace_back(/*ptr*/ nullptr, replicaIndex, targetMediumIndex);

    auto job = New<TReplicationJob>(
        context->GenerateJobId(),
        GetJobEpoch(chunk),
        sourceNode,
        TChunkPtrWithReplicaIndex(chunk, replicaIndex),
        targetReplicas,
        /*targetNodeId*/ InvalidNodeId);
    context->ScheduleJob(job);

    YT_TLOG_DEBUG("Offshore replication job scheduled")
        .With("JobId", job->GetJobId())
        .With("JobEpoch", job->GetJobEpoch())
        .With("Address", sourceNode->GetDefaultAddress())
        .With("ChunkId", chunkWithIndex);

    return EMisscheduleReason::None;
}

EMisscheduleReason TChunkReplicator::TryScheduleReplicationJob(
    IJobSchedulingContext* context,
    TChunkPtrWithReplicaIndex chunkWithIndex,
    TDomesticMedium* targetMedium,
    TNodeId targetNodeId,
    const TStoredChunkReplicaList& replicas)
{
    auto* sourceNode = context->GetNode();
    auto* chunk = chunkWithIndex.GetPtr();
    auto replicaIndex = chunkWithIndex.GetReplicaIndex();
    auto chunkId = chunk->GetId();
    auto mediumIndex = targetMedium->GetIndex();
    TJobPtr job;

    auto isPullReplicationJob = targetNodeId != InvalidNodeId;

    const auto& nodeTracker = Bootstrap_->GetNodeTracker();
    auto* targetNode = nodeTracker->FindNode(targetNodeId);
    if (isPullReplicationJob && !targetNode) {
        return EMisscheduleReason::NoPullTargetNode;
    }

    auto finallyGuard = Finally([&] {
        if (job) {
            return;
        }

        if (targetNode) {
            targetNode->UnrefChunkBeingPulled(chunkId, mediumIndex);
        }
    });

    if (!IsObjectAlive(chunk)) {
        return EMisscheduleReason::None;
    }

    if (chunk->GetScanFlag(EChunkScanKind::Refresh)) {
        return EMisscheduleReason::None;
    }

    if (chunk->HasJobs()) {
        return EMisscheduleReason::None;
    }

    int targetMediumIndex = targetMedium->GetIndex();
    auto replicationFactor = ChunkStatisticsCalculator_->GetChunkAggregatedReplicationFactor(
        chunk,
        targetMediumIndex);
    auto maxReplicasPerRack = ChunkPlacement_->GetMaxReplicasPerRack(targetMediumIndex, chunk);

    auto statistics = ChunkStatisticsCalculator_->ComputeChunkStatistics(chunk, replicas);
    const auto& mediumStatistics = statistics.PerMediumStatistics[targetMediumIndex];
    int replicaCount = mediumStatistics.ReplicaCount[replicaIndex];
    int temporarilyUnavailableReplicaCount = mediumStatistics.TemporarilyUnavailableReplicaCount[replicaIndex];

    if (Any(statistics.Status & ECrossMediumChunkStatus::Lost)) {
        bool canReplicateLostChunk =
            chunk->IsErasure() &&
            chunk->IsSealed() &&
            GetDynamicConfig()->EnableRepairViaReplication &&
            GetDynamicConfig()->EnableRepairViaReplicationForLostChunks &&
            !isPullReplicationJob &&
            replicaCount == 0 &&
            std::any_of(replicas.begin(), replicas.end(), [&] (TAugmentedStoredChunkReplicaPtr replica) {
                auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
                if (!locationReplica ||
                    replica.GetReplicaIndex() != replicaIndex ||
                    replica.GetEffectiveMediumIndex() != targetMediumIndex)
                {
                    return false;
                }

                auto* location = locationReplica->AsChunkLocationPtr();
                return location->GetNode() == sourceNode && IsReplicaDecommissioned(location);
            });
        if (!canReplicateLostChunk) {
            return EMisscheduleReason::None;
        }
    }

    if (replicaCount > replicationFactor) {
        return EMisscheduleReason::None;
    }

    int replicasNeeded;
    if (Any(mediumStatistics.Status & EChunkStatus::Underreplicated)) {
        replicasNeeded = ComputeReplicaDeficit(
            replicationFactor,
            replicaCount,
            temporarilyUnavailableReplicaCount,
            GetDynamicConfig()->TemporarilyUnavailableExtraFailureDomainTolerance,
            maxReplicasPerRack);
    } else if (Any(mediumStatistics.Status & (EChunkStatus::UnsafelyPlaced | EChunkStatus::InconsistentlyPlaced))) {
        replicasNeeded = 1;
    } else if (Any(mediumStatistics.Status & (EChunkStatus::DataDecommissioned | EChunkStatus::ParityDecommissioned))) {
        replicasNeeded = 1;
    } else {
        return EMisscheduleReason::None;
    }

    // TODO(babenko): journal replication currently does not support fan-out > 1
    if (chunk->IsJournal()) {
        replicasNeeded = 1;
    }

    auto targetNodes = ChunkPlacement_->AllocateWriteTargets(
        targetMedium,
        chunk,
        replicas,
        replicaIndex == GenericChunkReplicaIndex
            ? TChunkReplicaIndexList()
            : TChunkReplicaIndexList{replicaIndex},
        replicasNeeded,
        1,
        std::nullopt,
        ESessionType::Replication,
        mediumStatistics.UnsafelyPlacedReplica);

    if (targetNodes.empty()) {
        YT_VERBOSE_LOG_CHUNK_EVENT(chunk, "No target nodes were allocated while trying to replicate chunk")
            .With("ChunkId", chunk->GetId());
        return EMisscheduleReason::NoTargetNodes;
    }

    TNodePtrWithReplicaAndMediumIndexList targetReplicas;
    for (auto* node : targetNodes) {
        if (!targetNode || targetNode == node) {
            targetReplicas.emplace_back(node, replicaIndex, targetMediumIndex);
        }
    }

    if (targetReplicas.empty()) {
        YT_VERBOSE_LOG_CHUNK_EVENT(chunk, "All target nodes allocated are dead while trying to replicate chunk")
            .With("ChunkId", chunk->GetId());
        return EMisscheduleReason::NoTargetReplicas;
    }

    job = New<TReplicationJob>(
        context->GenerateJobId(),
        GetJobEpoch(chunk),
        sourceNode,
        TChunkPtrWithReplicaIndex(chunk, replicaIndex),
        targetReplicas,
        targetNodeId);
    context->ScheduleJob(job);

    YT_TLOG_DEBUG("Replication job scheduled")
        .With("JobId", job->GetJobId())
        .With("JobEpoch", job->GetJobEpoch())
        .With("Address", sourceNode->GetDefaultAddress())
        .With("ChunkId", chunkWithIndex)
        .With("TargetAddresses", MakeFormattableView(targetNodes, TNodePtrAddressFormatter()))
        .With("IsPullReplicationJob", isPullReplicationJob);

    if (targetNode) {
        replicasNeeded = 1;
    }

    if (std::ssize(targetNodes) != replicasNeeded) {
        YT_VERBOSE_LOG_CHUNK_EVENT(chunk, "Insufficient nodes allocated while trying to replicate chunk")
            .With("ChunkId", chunk->GetId())
            .With("ReplicasNeeded", replicasNeeded)
            .With("NodesAllocated", std::ssize(targetNodes));
        return EMisscheduleReason::InsufficientTargetReplicas;
    }

    return EMisscheduleReason::None;
}

EMisscheduleReason TChunkReplicator::TryScheduleRemovalJob(
    IJobSchedulingContext* context,
    const TChunkIdWithIndexes& chunkIdWithIndexes,
    TChunkLocation* location)
{
    YT_VERIFY(location);

    const auto& chunkManager = Bootstrap_->GetChunkManager();

    auto* chunk = chunkManager->FindChunk(chunkIdWithIndexes.Id);
    // NB: Allow more than one job for dead chunks.
    if (IsObjectAlive(chunk)) {
        if (chunk->GetScanFlag(EChunkScanKind::Refresh)) {
            return EMisscheduleReason::None;
        }
        if (chunk->HasJobs()) {
            return EMisscheduleReason::None;
        }
        if (RemovalLockedChunkIds_.contains(chunkIdWithIndexes.Id)) {
            return EMisscheduleReason::None;
        }
    }

    auto shardIndex = GetChunkShardIndex(chunkIdWithIndexes.Id);
    TChunkPtrWithReplicaAndMediumIndex chunkWithIndexes(
        IsObjectAlive(chunk) ? chunk : nullptr,
        chunkIdWithIndexes.ReplicaIndex,
        chunkIdWithIndexes.MediumIndex);
    auto job = New<TRemovalJob>(
        context->GenerateJobId(),
        JobEpochs_[shardIndex],
        context->GetNode(),
        IsObjectAlive(chunk) ? chunk : nullptr,
        chunkIdWithIndexes,
        location->GetUuid());
    context->ScheduleJob(job);

    if (IsObjectAlive(chunk)) {
        auto& jobScheduledChunkIds = context->GetNode()->RemovalJobScheduledChunkIds();
        EmplaceOrCrash(jobScheduledChunkIds, chunkIdWithIndexes.Id);
        EmplaceOrCrash(RemovalLockedChunkIds_, chunkIdWithIndexes.Id);
    }

    YT_TLOG_DEBUG("Removal job scheduled")
        .With("JobId", job->GetJobId())
        .With("JobEpoch", job->GetJobEpoch())
        .With("Address", context->GetNode()->GetDefaultAddress())
        .With("ChunkId", chunkIdWithIndexes);

    return EMisscheduleReason::None;
}

EMisscheduleReason TChunkReplicator::TryScheduleRepairJob(
    IJobSchedulingContext* context,
    int priority,
    TChunkPtrWithReplicaAndMediumIndex chunkWithIndexes,
    const TStoredChunkReplicaList& replicas)
{
    YT_VERIFY(chunkWithIndexes.GetReplicaIndex() == GenericChunkReplicaIndex);

    auto* chunk = chunkWithIndexes.GetPtr();
    YT_VERIFY(chunk->IsErasure());

    if (!IsObjectAlive(chunk)) {
        return EMisscheduleReason::None;
    }

    if (chunk->GetScanFlag(EChunkScanKind::Refresh)) {
        return EMisscheduleReason::None;
    }

    if (chunk->HasJobs()) {
        return EMisscheduleReason::None;
    }

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    int mediumIndex = chunkWithIndexes.GetMediumIndex();
    auto* medium = chunkManager->FindMediumByIndex(mediumIndex);
    if (!IsObjectAlive(medium)) {
        YT_TLOG_ALERT("Attempted to schedule repair job for non-existent medium, ignored")
            .With("ChunkId", chunk->GetId())
            .With("MediumIndex", mediumIndex);
        return EMisscheduleReason::None;
    }
    if (medium->IsOffshore()) {
        YT_TLOG_ALERT("Attempted to schedule repair job for offshore medium, ignored")
            .With("ChunkId", chunk->GetId())
            .With("MediumIndex", medium->GetIndex())
            .With("MediumName", medium->GetName())
            .With("MediumType", medium->GetType());
        return EMisscheduleReason::None;
    }

    auto codecId = chunk->GetErasureCodec();
    auto* codec = NErasure::GetCodecOrThrow(codecId);
    const auto& codecParams = codec->GetParams();
    auto totalPartCount = codecParams.TotalPartCount;

    auto statistics = ChunkStatisticsCalculator_->ComputeChunkStatistics(chunk, replicas);
    const auto& mediumStatistics = statistics.PerMediumStatistics[mediumIndex];

    NErasure::TPartIndexList erasedPartIndexes;
    // TODO(danilalexeev): YT-29400. Avoid repairing safely deferred temporarily unavailable parts.
    for (int index = 0; index < totalPartCount; ++index) {
        if (mediumStatistics.ReplicaCount[index] == 0) {
            erasedPartIndexes.push_back(index);
        }
    }

    if (erasedPartIndexes.empty()) {
        return EMisscheduleReason::None;
    }

    if (!codec->CanRepair(erasedPartIndexes)) {
        // Can't repair without decommissioned replicas. Use them.
        auto guaranteedRepairablePartCount = codecParams.GuaranteedRepairablePartCount;
        YT_VERIFY(guaranteedRepairablePartCount < std::ssize(erasedPartIndexes));

        // Reorder the parts so that the actually erased ones go first and then the decommissioned ones.
        std::partition(
            erasedPartIndexes.begin(),
            erasedPartIndexes.end(),
            [&] (int index) {
                return mediumStatistics.DecommissionedReplicaCount[index] == 0;
            });

        // Try popping decommissioned replicas as long repair cannot be performed.
        do {
            if (mediumStatistics.DecommissionedReplicaCount[erasedPartIndexes.back()] == 0) {
                YT_TLOG_ERROR("Erasure chunk has not enough replicas to repair")
                    .With("ChunkId", chunk->GetId());
                return EMisscheduleReason::None;
            }
            erasedPartIndexes.pop_back();
        } while (!codec->CanRepair(erasedPartIndexes));

        std::sort(erasedPartIndexes.begin(), erasedPartIndexes.end());
    }

    auto targetNodes = ChunkPlacement_->AllocateWriteTargets(
        medium->AsDomestic(),
        chunk,
        replicas,
        {erasedPartIndexes.begin(), erasedPartIndexes.end()},
        std::ssize(erasedPartIndexes),
        std::ssize(erasedPartIndexes),
        std::nullopt,
        ESessionType::Repair);

    if (targetNodes.empty()) {
        return EMisscheduleReason::NoTargetNodes;
    }

    YT_VERIFY(std::ssize(targetNodes) == std::ssize(erasedPartIndexes));

    TNodePtrWithReplicaAndMediumIndexList targetReplicas;
    int targetIndex = 0;
    for (auto* node : targetNodes) {
        targetReplicas.emplace_back(node, erasedPartIndexes[targetIndex++], mediumIndex);
    }

    auto job = New<TRepairJob>(
        context->GenerateJobId(),
        GetJobEpoch(chunk),
        context->GetNode(),
        GetDynamicConfig()->RepairJobMemoryUsage,
        chunk,
        targetReplicas,
        priority == ErasureChunkDecommissionPriority);
    context->ScheduleJob(job);

    ChunkRepairQueueBalancer(priority).AddWeight(
        mediumIndex,
        job->ResourceUsage().repair_data_size() * job->TargetReplicas().size());

    YT_TLOG_DEBUG("Repair job scheduled")
        .With("JobId", job->GetJobId())
        .With("JobEpoch", job->GetJobEpoch())
        .With("Address", context->GetNode()->GetDefaultAddress())
        .With("ChunkId", chunkWithIndexes)
        .With("Targets", MakeFormattableView(targetNodes, TNodePtrAddressFormatter()))
        .With("ErasedPartIndexes", erasedPartIndexes);

    return EMisscheduleReason::None;
}

void TChunkReplicator::ScheduleJobs(EJobType jobType, IJobSchedulingContext* context)
{
    YT_VERIFY(IsMasterJobType(jobType));

    if (!IsReplicatorEnabled()) {
        return;
    }

    switch (jobType) {
        case EJobType::ReplicateChunk:
            ScheduleReplicationJobs(context);
            break;
        case EJobType::RemoveChunk:
            ScheduleRemovalJobs(context);
            break;
        case EJobType::RepairChunk:
            ScheduleRepairJobs(context);
            break;
        default:
            break;
    }
}

void TChunkReplicator::ScheduleReplicationJobs(IJobSchedulingContext* context)
{
    // Keep the ability to disable scheduling completely.
    if (GetDynamicConfig()->MaxMisscheduledReplicationJobsPerHeartbeat == 0) {
        return;
    }

    auto* node = context->GetNode();
    auto nodeHolder = TEphemeralObjectPtr<TNode>(node);
    auto nodeRegistrationRevision = node->GetRegistrationRevision();

    const auto& resourceUsage = context->GetNodeResourceUsage();
    const auto& resourceLimits = context->GetNodeResourceLimits();

    int misscheduledPullReplicationJobs = 0;
    // NB: To avoid starvation we account misscheduled jobs per priority.
    THashMap<int, int> misscheduledPushReplicationJobsPerPriority;

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    const auto& chunkReplicaFetcher = chunkManager->GetChunkReplicaFetcher();

    auto maxReplicationJobCount = resourceLimits.replication_slots();

    // NB: Beware of chunks larger than the limit; we still need to be able to replicate them one by one.
    auto hasSparePushReplicationResources = [&] (int priority) {
        return
            misscheduledPushReplicationJobsPerPriority[priority] < GetDynamicConfig()->MaxMisscheduledReplicationJobsPerHeartbeat &&
            resourceUsage.replication_slots() < resourceLimits.replication_slots() &&
            (resourceUsage.replication_slots() == 0 || resourceUsage.replication_data_size() < resourceLimits.replication_data_size());
    };

    const auto& incumbentManager = Bootstrap_->GetIncumbentManager();
    auto incumbentCount = incumbentManager->GetIncumbentCount(EIncumbentType::ChunkReplicator);
    auto hasSparePullReplicationResources = [&] {
        auto maxPullReplicationJobs = GetDynamicConfig()->MaxRunningReplicationJobsPerTargetNode / std::max(incumbentCount, 1);
        return
            // TODO(gritukan): Use some better bounds.
            misscheduledPullReplicationJobs < GetDynamicConfig()->MaxMisscheduledReplicationJobsPerHeartbeat &&
            std::ssize(node->ChunksBeingPulled()) < maxPullReplicationJobs;
    };

    THashMap<TChunkId, std::vector<std::pair<int, int>>> pullChunkIdToStuff;
    std::vector<TEphemeralObjectPtr<TChunk>> pullChunks;
    auto& queues = node->ChunkPullReplicationQueues();
    for (int priority = 0; priority < std::ssize(queues); ++priority) {
        auto& queue = queues[priority];
        auto chunkCount = queue.size();
        for (int index = 0; index < static_cast<int>(chunkCount); ++index) {
            if (!hasSparePullReplicationResources() || std::ssize(pullChunks) >= maxReplicationJobCount) {
                break;
            }

            if (queue.empty()) {
                break;
            }

            auto chunkIt = queue.PickRandomChunk();
            auto chunkIdWithIndex = chunkIt->first;
            auto chunkId = chunkIdWithIndex.Id;
            auto* chunk = chunkManager->FindChunk(chunkId);

            if (!IsObjectAlive(chunk) || !chunk->IsRefreshActual()) {
                queue.Erase(chunkIt);
                ++misscheduledPullReplicationJobs;
                ++MisscheduledJobs_[EJobType::ReplicateChunk][EMisscheduleReason::RefreshNotActual];
                continue;
            }

            pullChunks.emplace_back(chunk);
            pullChunkIdToStuff[chunkId].emplace_back(priority, chunkIdWithIndex.ReplicaIndex);
        }
    }

    auto pullReplicas = chunkReplicaFetcher->GetChunkReplicas(pullChunks, /*includeUnapproved*/ false);
    // Replica fetching may switch context, allowing the node to be unregistered or removed.
    if (!node->CheckDataNodeIsAliveAndUnchanged(nodeRegistrationRevision)) {
        return;
    }

    // Move CRP-enabled chunks from pull to push queues.
    for (const auto& [chunkId, replicasOrError] : pullReplicas) {
        TForbidContextSwitchGuard guard;

        for (auto [priority, index] : GetOrCrash(pullChunkIdToStuff, chunkId)) {
            TChunkIdWithIndex chunkIdWithIndex(chunkId, index);

            auto& queue = node->ChunkPullReplicationQueues()[priority];
            auto it = queue.find(chunkIdWithIndex);
            if (it == queue.end()) {
                ++misscheduledPullReplicationJobs;
                ++MisscheduledJobs_[EJobType::ReplicateChunk][EMisscheduleReason::RefreshNotActual];
                continue;
            }

            auto* chunk = chunkManager->FindChunk(chunkId);

            if (!IsObjectAlive(chunk) || !chunk->IsRefreshActual()) {
                queue.Erase(it);
                ++misscheduledPullReplicationJobs;
                ++MisscheduledJobs_[EJobType::ReplicateChunk][EMisscheduleReason::RefreshNotActual];
                continue;
            }

            if (!replicasOrError.IsOK()) {
                queue.Erase(it);
                ++misscheduledPullReplicationJobs;
                ++MisscheduledJobs_[EJobType::ReplicateChunk][EMisscheduleReason::ErrorFetchingReplicas];
                ScheduleChunkRefresh(chunk);
                continue;
            }

            auto desiredReplica = it->first;
            const auto& mediumIndexSet = it->second;

            for (const auto& replica : replicasOrError.Value()) {
                auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
                if (!locationReplica) {
                    continue;
                }
                auto pushNode = locationReplica->AsChunkLocationPtr()->GetNode();
                if (!pushNode->ReportedDataNodeHeartbeat()) {
                    // Refresh is scheduled on node complete unregistration, but I am not sure about
                    // per location registration here, so it won't hurt.
                    ScheduleChunkRefresh(chunk);
                    continue;
                }

                for (int mediumIndex : mediumIndexSet) {
                    if (pushNode->GetTargetReplicationNodeId(chunkId, mediumIndex) != InvalidNodeId) {
                        // Replication is already planned with another node as a destination.
                        continue;
                    }

                    if (desiredReplica.ReplicaIndex != replica.GetReplicaIndex()) {
                        continue;
                    }

                    TChunkIdWithIndex chunkIdWithIndex(chunkId, replica.GetReplicaIndex());
                    pushNode->AddToChunkPushReplicationQueue(chunkIdWithIndex, mediumIndex, priority);
                    pushNode->AddTargetReplicationNodeId(chunkId, mediumIndex, node);

                    node->RefChunkBeingPulled(chunkId, mediumIndex);
                }
            }

            queue.Erase(it);
        }
    }

    THashMap<TChunkId, std::vector<std::pair<int, int>>> chunkIdToStuff;
    std::vector<TEphemeralObjectPtr<TChunk>> chunksToReplicate;
    // Gather chunks for replica fetch.
    for (int priority = 0; priority < std::ssize(node->ChunkPushReplicationQueues()); ++priority) {
        auto& queue = node->ChunkPushReplicationQueues()[priority];
        // NB: We take chunks from every queue to avoid starvation.
        auto chunkCount = std::min<int>(maxReplicationJobCount, queue.size());
        for (int index = 0; index < chunkCount; ++index) {
            if (queue.empty()) {
                break;
            }

            auto it = queue.PickRandomChunk();
            auto chunkIdWithIndex = it->first;
            auto chunkId = chunkIdWithIndex.Id;
            auto* chunk = chunkManager->FindChunk(chunkId);
            if (!IsObjectAlive(chunk) || !chunk->IsRefreshActual()) {
                // NB: Call below removes chunk from #queue.
                RemoveFromChunkReplicationQueues(node, chunkIdWithIndex);
                ++misscheduledPushReplicationJobsPerPriority[priority];
                ++MisscheduledJobs_[EJobType::ReplicateChunk][EMisscheduleReason::RefreshNotActual];
                continue;
            }

            chunksToReplicate.emplace_back(chunk);
            chunkIdToStuff[chunkId].emplace_back(priority, chunkIdWithIndex.ReplicaIndex);
        }
    }

    // TODO(aleksandra-zh): maybe unite this with getting pull chunk replicas.
    auto chunkReplicas = chunkReplicaFetcher->GetChunkReplicas(chunksToReplicate, /*includeUnapproved*/ false);
    // Replica fetching may switch context, allowing the node to be unregistered or removed.
    if (!node->CheckDataNodeIsAliveAndUnchanged(nodeRegistrationRevision)) {
        return;
    }

    // Schedule replication jobs. Iterate chunks to preserve order.
    for (const auto& chunk : chunksToReplicate) {
        TForbidContextSwitchGuard guard;
        auto chunkId = chunk->GetId();
        const auto& replicasOrError = GetOrCrash(chunkReplicas, chunkId);
        for (auto [priority, index] : GetOrCrash(chunkIdToStuff, chunkId)) {
            if (!hasSparePushReplicationResources(priority)) {
                continue;
            }

            TChunkIdWithIndex chunkIdWithIndex(chunkId, index);

            auto& queue = node->ChunkPushReplicationQueues()[priority];
            auto it = queue.find(chunkIdWithIndex);
            if (it == queue.end()) {
                // NB: Call below removes chunk from #queue.
                RemoveFromChunkReplicationQueues(node, chunkIdWithIndex);
                ++misscheduledPushReplicationJobsPerPriority[priority];
                ++MisscheduledJobs_[EJobType::ReplicateChunk][EMisscheduleReason::RefreshNotActual];
                continue;
            }

            if (!IsObjectAlive(chunk) || !chunk->IsRefreshActual()) {
                // NB: Call below removes chunk from #queue.
                RemoveFromChunkReplicationQueues(node, chunkIdWithIndex);
                ++misscheduledPushReplicationJobsPerPriority[priority];
                ++MisscheduledJobs_[EJobType::ReplicateChunk][EMisscheduleReason::RefreshNotActual];
                continue;
            }

            if (!replicasOrError.IsOK()) {
                RemoveFromChunkReplicationQueues(node, chunkIdWithIndex);
                ++misscheduledPushReplicationJobsPerPriority[priority];
                ++MisscheduledJobs_[EJobType::ReplicateChunk][EMisscheduleReason::ErrorFetchingReplicas];
                ScheduleChunkRefresh(chunk.Get());
                continue;
            }

            auto& mediumIndexSet = it->second;
            const auto& replicas = replicasOrError.Value();
            // Defer erasures to avoid invalidating TMediumSet iterators.
            TCompactVector<int, TypicalMediumCount> mediumIndexesToRemove;
            for (int mediumIndex : mediumIndexSet) {
                auto* medium = chunkManager->FindMediumByIndex(mediumIndex);
                if (!IsObjectAlive(medium)) {
                    YT_TLOG_ALERT("Attempted to schedule replication job for non-existent medium, ignored")
                        .With("ChunkId", chunk->GetId())
                        .With("MediumIndex", mediumIndex);
                    ++misscheduledPushReplicationJobsPerPriority[priority];
                    ++MisscheduledJobs_[EJobType::ReplicateChunk][EMisscheduleReason::MissingMedium];

                    // Something bad happened, let's try to forget it.
                    mediumIndexesToRemove.push_back(mediumIndex);
                    ScheduleChunkRefresh(chunk.Get());
                    continue;
                }

                auto nodeId = node->GetTargetReplicationNodeId(chunkId, mediumIndex);
                node->RemoveTargetReplicationNodeId(chunkId, mediumIndex);

                auto misscheduleReason = [&] () {
                    if (medium->IsDomestic()) {
                        return TryScheduleReplicationJob(
                            context,
                            {chunk.Get(), chunkIdWithIndex.ReplicaIndex},
                            medium->AsDomestic(),
                            nodeId,
                            replicas);
                    } else {
                        if (nodeId != InvalidNodeId) {
                            YT_TLOG_ALERT("Attempted to schedule pull replication on offshore medium")
                                .With("NodeId", nodeId)
                                .With("ChunkId", chunkId)
                                .With("MediumIndex", mediumIndex);
                            UnrefChunkBeingPulled(nodeId, chunkId, mediumIndex);
                            return EMisscheduleReason::NoPullTargetNode;
                        }

                        return TryScheduleOffshoreReplicationJob(
                            context,
                            {chunk.Get(), chunkIdWithIndex.ReplicaIndex},
                            medium->GetIndex(),
                            replicas);
                    }
                }();
                YT_TLOG_DEBUG("Job was misscheduled")
                    .With("ChunkId", chunkIdWithIndex)
                    .With("Reason", misscheduleReason);
                if (misscheduleReason == EMisscheduleReason::None) {
                    mediumIndexesToRemove.push_back(mediumIndex);
                } else {
                    ++MisscheduledJobs_[EJobType::ReplicateChunk][misscheduleReason];
                    ++misscheduledPushReplicationJobsPerPriority[priority];
                    if (nodeId != InvalidNodeId) {
                        mediumIndexesToRemove.push_back(mediumIndex);
                        // Move all CRP-enabled chunks with misscheduled jobs back to pull queue.
                        ScheduleChunkRefresh(chunk.Get());
                    }
                }
            }

            for (int mediumIndex : mediumIndexesToRemove) {
                mediumIndexSet.erase(mediumIndex);
            }

            if (mediumIndexSet.empty()) {
                queue.Erase(it);
            }
        }
    }
}

void TChunkReplicator::ScheduleRemovalJobs(IJobSchedulingContext* context)
{
    if (TInstant::Now() < LastActiveShardSetUpdateTime_ + GetDynamicConfig()->RemovalJobScheduleDelay) {
        return;
    }

    auto* node = context->GetNode();
    const auto& resourceUsage = context->GetNodeResourceUsage();
    const auto& resourceLimits = context->GetNodeResourceLimits();

    int misscheduledRemovalJobs = 0;

    auto hasSpareRemovalResources = [&] {
        return
            misscheduledRemovalJobs < GetDynamicConfig()->MaxMisscheduledRemovalJobsPerHeartbeat &&
            resourceUsage.removal_slots() < resourceLimits.removal_slots();
    };

    const auto& chunkManager = Bootstrap_->GetChunkManager();

    // Schedule removal jobs.
    const auto& nodeJobs = JobRegistry_->GetNodeJobs(node->GetDefaultAddress());

    THashSet<TChunkIdWithIndexes> chunksBeingRemoved;
    for (const auto& job : nodeJobs) {
        if (job->GetType() != EJobType::RemoveChunk) {
            continue;
        }
        chunksBeingRemoved.insert(job->GetChunkIdWithIndexes());
    }

    if (GetActiveShardCount() > 0) {
        LocationShards_.clear();
        for (auto location : node->ChunkLocations()) {
            for (auto shardIndex = 0; shardIndex < ChunkShardCount; ++shardIndex) {
                if (IsShardActive(shardIndex) &&
                    !location->GetDestroyedReplicaSet(shardIndex).empty())
                {
                    LocationShards_.push_back({location, location->GetDestroyedReplicasIterator(shardIndex), shardIndex});
                }
            }
        }
        int activeLocationCount = std::ssize(LocationShards_);

        while (activeLocationCount > 0 && hasSpareRemovalResources()) {
            for (auto& [location, replicaIterator, shardId, active] : LocationShards_) {
                if (activeLocationCount <= 0 || !hasSpareRemovalResources()) {
                    break;
                }

                if (!active) {
                    continue;
                }

                auto mediumIndex = location->GetEffectiveMediumIndex();
                TChunkIdWithIndexes replica(*replicaIterator, mediumIndex);

                if (!replicaIterator.Advance()) {
                    active = false;
                    --activeLocationCount;
                }

                if (chunksBeingRemoved.contains(replica)) {
                    continue;
                }

                auto misscheduleReason = TryScheduleRemovalJob(context, replica, location);
                if (misscheduleReason == EMisscheduleReason::None) {
                    location->SetDestroyedReplicasIterator(replicaIterator, shardId);
                } else {
                    ++misscheduledRemovalJobs;
                    ++MisscheduledJobs_[EJobType::RemoveChunk][misscheduleReason];
                }
            }
        }
    }

    {
        TCompactVector<
            std::pair<TChunkLocation*, TChunkLocation::TChunkQueue::iterator>,
            TypicalChunkLocationCount> locations;
        for (auto location : node->ChunkLocations()) {
            auto& queue = location->ChunkRemovalQueue();
            if (!queue.empty()) {
                locations.emplace_back(location, queue.begin());
            }
        }
        int activeLocationCount = std::ssize(locations);

        while (activeLocationCount > 0 && hasSpareRemovalResources()) {
            for (auto& [location, replicaIterator] : locations) {
                if (activeLocationCount <= 0 || !hasSpareRemovalResources()) {
                    break;
                }

                auto& queue = location->ChunkRemovalQueue();
                if (replicaIterator == queue.end()) {
                    continue;
                }

                auto replica = replicaIterator;
                if (++replicaIterator == queue.end()) {
                    --activeLocationCount;
                }

                auto* chunk = chunkManager->FindChunk(replica->Id);
                auto mediumIndex = location->GetEffectiveMediumIndex();
                TChunkIdWithIndexes chunkIdWithIndexes(*replica, mediumIndex);
                if (!ShouldProcessChunk(replica->Id) || (IsObjectAlive(chunk) && !chunk->IsRefreshActual())) {
                    queue.erase(replica);
                    ++misscheduledRemovalJobs;
                    ++MisscheduledJobs_[EJobType::RemoveChunk][EMisscheduleReason::RefreshNotActual];
                } else if (chunksBeingRemoved.contains(chunkIdWithIndexes)) {
                    YT_TLOG_ALERT("Trying to schedule a removal job for a chunk that is already being removed")
                        .With("ChunkId", chunkIdWithIndexes);
                } else {
                    auto misscheduleReason = TryScheduleRemovalJob(context, chunkIdWithIndexes, location);
                    if (misscheduleReason == EMisscheduleReason::None) {
                        queue.erase(replica);
                    } else {
                        ++misscheduledRemovalJobs;
                        ++MisscheduledJobs_[EJobType::RemoveChunk][misscheduleReason];
                    }
                }
            }
        }
    }
}

void TChunkReplicator::ScheduleRepairJobs(IJobSchedulingContext* context)
{
    const auto& chunkManager = Bootstrap_->GetChunkManager();
    const auto& chunkReplicaFetcher = chunkManager->GetChunkReplicaFetcher();

    auto* node = context->GetNode();
    auto nodeHolder = TEphemeralObjectPtr<TNode>(node);
    auto nodeRegistrationRevision = node->GetRegistrationRevision();

    const auto& resourceUsage = context->GetNodeResourceUsage();
    const auto& resourceLimits = context->GetNodeResourceLimits();

    auto maxRepairJobs = resourceLimits.repair_slots();
    int misscheduledRepairJobs = 0;

    // NB: Beware of chunks larger than the limit; we still need to be able to repair them one by one.
    auto hasSpareRepairResources = [&] {
        return
            misscheduledRepairJobs < GetDynamicConfig()->MaxMisscheduledRepairJobsPerHeartbeat &&
            resourceUsage.repair_slots() < resourceLimits.repair_slots() &&
            (resourceUsage.repair_slots() == 0 || resourceUsage.repair_data_size() < resourceLimits.repair_data_size());
    };

    std::vector<TEphemeralObjectPtr<TChunk>> chunks;
    THashMap<TChunkId, std::vector<std::pair<int, int>>> chunkPartsInfo;

    const auto mediumSet = node->GetMediumSet();

    // Schedule repair jobs.
    // NB: The order of the enum items is crucial! Part-missing chunks must
    // be repaired before part-decommissioned chunks.
    for (int priority = 0; priority < RepairPriorityCount; ++priority) {
        // Keep medium indexes ordered to preserve tie-breaking between equal weights.
        TCompactMediumMap<std::pair<TChunkRepairQueue::iterator, TChunkRepairQueue::iterator>> iteratorPerRepairQueue;
        auto& chunkRepairQueues = ChunkRepairQueues(priority);
        auto& chunkRepairQueueBalancer = ChunkRepairQueueBalancer(priority);

        // Don't repair chunks on nodes without relevant medium.
        // In particular, this avoids repairing non-cloud tables in the cloud.
        for (auto mediumIndex : mediumSet) {
            auto it = chunkRepairQueues.find(mediumIndex);
            if (it != chunkRepairQueues.end() && !it->second.empty()) {
                iteratorPerRepairQueue.emplace(mediumIndex, std::pair(it->second.begin(), it->second.end()));
                chunkRepairQueueBalancer.TryAddContender(mediumIndex);
            }
        }

        while (std::ssize(chunks) < maxRepairJobs) {
            auto candidateMediumIndexes = iteratorPerRepairQueue
                | std::views::filter([] (const auto& entry) {
                    return entry.second.first != entry.second.second;
                })
                | std::views::keys;
            auto winner = chunkRepairQueueBalancer.ChooseRangeWinner(candidateMediumIndexes);

            if (!winner) {
                break; // Nothing to repair on relevant media.
            }

            auto mediumIndex = *winner;
            auto chunkIt = iteratorPerRepairQueue[mediumIndex].first++;
            auto* chunk = chunkIt->GetPtr();
            if (!IsObjectAlive(chunk)) {
                // Chunk should be removed from queues elsewhere.
                ++misscheduledRepairJobs;
                ++MisscheduledJobs_[EJobType::RepairChunk][EMisscheduleReason::RefreshNotActual];
                continue;
            }

            chunks.emplace_back(chunk);
            chunkPartsInfo[chunk->GetId()].emplace_back(mediumIndex, priority);
        }
    }

    auto replicas = chunkReplicaFetcher->GetChunkReplicas(chunks, /*includeUnapproved*/ false);
    // Replica fetching may switch context, allowing the node to be unregistered or removed.
    if (!node->CheckDataNodeIsAliveAndUnchanged(nodeRegistrationRevision)) {
        return;
    }

    // Schedule repair jobs.
    for (const auto& chunk : chunks) {
        if (!hasSpareRepairResources()) {
            break;
        }

        if (!IsObjectAlive(chunk)) {
            // Chunk should be removed from queues elsewhere.
            ++misscheduledRepairJobs;
            ++MisscheduledJobs_[EJobType::RepairChunk][EMisscheduleReason::RefreshNotActual];
            continue;
        }

        auto chunkId = chunk->GetId();
        const auto& replicasOrError = GetOrCrash(replicas, chunkId);
        for (auto [mediumIndex, queue] : GetOrCrash(chunkPartsInfo, chunkId)) {
            auto& chunkRepairQueue = ChunkRepairQueue(mediumIndex, queue);
            auto* chunk = chunkManager->FindChunk(chunkId);
            if (!IsObjectAlive(chunk)) {
                // Chunk should be removed from queues elsewhere.
                ++misscheduledRepairJobs;
                ++MisscheduledJobs_[EJobType::RepairChunk][EMisscheduleReason::RefreshNotActual];
                continue;
            }

            auto chunkIt = chunk->GetRepairQueueIterator(mediumIndex, queue);
            if (chunkIt == TChunkRepairQueueIterator()) {
                // If someone discarded iterator, they have probably removed chunk from queue as well, so do nothing.
                ++misscheduledRepairJobs;
                ++MisscheduledJobs_[EJobType::RepairChunk][EMisscheduleReason::RefreshNotActual];
                continue;
            }

            auto removeFromQueue = [&, mediumIndex = mediumIndex, queue = queue] {
                chunk->SetRepairQueueIterator(mediumIndex, queue, TChunkRepairQueueIterator());
                chunkRepairQueue.erase(chunkIt);
            };

            // NB: Repair queues are not cleared when shard processing is stopped,
            // so we have to handle chunks replicator should not process.
            TChunkPtrWithReplicaAndMediumIndex chunkWithIndexes(chunk, GenericChunkReplicaIndex, mediumIndex);
            if (!chunk->IsRefreshActual()) {
                removeFromQueue();
                ++misscheduledRepairJobs;
                ++MisscheduledJobs_[EJobType::RepairChunk][EMisscheduleReason::RefreshNotActual];
            } else if (!replicasOrError.IsOK()) {
                ++misscheduledRepairJobs;
                ++MisscheduledJobs_[EJobType::RepairChunk][EMisscheduleReason::ErrorFetchingReplicas];
            } else {
                auto misscheduleReason = TryScheduleRepairJob(
                    context,
                    queue,
                    chunkWithIndexes,
                    replicasOrError.Value());
                if (misscheduleReason == EMisscheduleReason::None) {
                    removeFromQueue();
                } else {
                    ++misscheduledRepairJobs;
                    ++MisscheduledJobs_[EJobType::RepairChunk][misscheduleReason];
                }
            }
        }
    }
}

void TChunkReplicator::RefreshChunk(
    const TEphemeralObjectPtr<TChunk>& ephemeralChunk,
    const TStoredChunkReplicaList& chunkReplicas)
{
    if (!IsObjectAlive(ephemeralChunk)) {
        return;
    }

    if (ephemeralChunk->IsForeign()) {
        return;
    }

    if (!ephemeralChunk->IsConfirmed()) {
        return;
    }

    auto config = GetDynamicConfig();

    auto* chunk = ephemeralChunk.Get();
    auto chunkId = chunk->GetId();
    const auto& chunkManager = Bootstrap_->GetChunkManager();

    auto wasLostVital = LostVitalChunks_.contains(chunk);

    YT_VERBOSE_LOG_CHUNK_EVENT(chunk, "Refreshing chunk")
        .With("ChunkId", chunkId);

    chunk->OnRefresh();

    ResetChunkStatus(chunk);
    RemoveFromChunkRepairQueues(chunk);

    RemoveChunkReplicasFromReplicationQueues(chunkId, chunkReplicas);

    auto replication = ChunkStatisticsCalculator_->GetChunkAggregatedReplication(chunk, chunkReplicas);

    auto allMediaStatistics = ChunkStatisticsCalculator_->ComputeChunkStatistics(chunk, chunkReplicas);

    YT_VERBOSE_LOG_CHUNK_EVENT(chunk, "Computed chunk statistics on refresh")
        .With("ChunkId", chunk->GetId())
        .With("Status", allMediaStatistics.Status);

    auto durabilityRequired = IsDurabilityRequired(chunk, chunkReplicas);

    auto alertNonChunkLocationReplica = [&] (const auto& replica) {
        YT_TLOG_ALERT("Non-chunk location stored replica was found during refresh of chunk")
            .With("ChunkId", chunk->GetId())
            .With("ReplicaMediumIndex", replica.GetEffectiveMediumIndex())
            .With("ReplicaIndex", replica.GetReplicaIndex());
    };

    for (auto entry : replication) {
        auto mediumIndex = entry.GetMediumIndex();
        auto* medium = chunkManager->FindMediumByIndex(mediumIndex);
        YT_VERIFY(IsObjectAlive(medium));

        auto& statistics = allMediaStatistics.PerMediumStatistics[mediumIndex];
        if (statistics.Status == EChunkStatus::None) {
            continue;
        }

        if (Any(statistics.Status & EChunkStatus::Overreplicated)) {
            OverreplicatedChunks_.insert(chunk);
        }

        if (Any(statistics.Status & EChunkStatus::UnexpectedOverreplicated)) {
            UnexpectedOverreplicatedChunks_.insert(chunk);
        }

        if (Any(statistics.Status & EChunkStatus::TemporarilyUnavailable)) {
            TemporarilyUnavailableChunks_.insert(chunk);
        }

        if (Any(statistics.Status & EChunkStatus::Underreplicated)) {
            UnderreplicatedChunks_.insert(chunk);
        }

        if (Any(statistics.Status & EChunkStatus::UnsafelyPlaced)) {
            UnsafelyPlacedChunks_.insert(chunk);
        }

        if (Any(statistics.Status & EChunkStatus::InconsistentlyPlaced)) {
            InconsistentlyPlacedChunks_.insert(chunk);
        }

        if (!chunk->HasJobs()) {
            bool canRemoveReplicas = None(
                allMediaStatistics.Status & (ECrossMediumChunkStatus::Deficient | ECrossMediumChunkStatus::MediumWiseLost));

            bool canRemoveOverreplicatedLostErasurePart =
                chunk->IsErasure() &&
                config->EnableRepairViaReplication &&
                config->EnableRepairViaReplicationForLostChunks &&
                Any(allMediaStatistics.Status & ECrossMediumChunkStatus::Lost);

            bool canRemoveOffRequisitionErasurePart =
                chunk->IsErasure() && entry.Policy().GetReplicationFactor() == 0;

            if (Any(statistics.Status & EChunkStatus::Overreplicated)) {
                for (auto locationWithIndexes : statistics.DecommissionedRemovalReplicas) {
                    auto* location = locationWithIndexes.GetPtr();
                    auto node = location->GetNode();
                    if (!node->ReportedDataNodeHeartbeat()) {
                        continue;
                    }

                    // An erasure part may be overreplicated on this medium while still needed elsewhere.
                    // Keep it until an active copy exists here, or on another medium if this one is unneeded.
                    int replicaIndex = locationWithIndexes.GetReplicaIndex();
                    if (!canRemoveReplicas) {
                        bool hasActiveCopyOnOtherMedium =
                            canRemoveOffRequisitionErasurePart &&
                            std::any_of(replication.begin(), replication.end(), [&] (auto targetEntry) {
                                return targetEntry.GetMediumIndex() != mediumIndex &&
                                    allMediaStatistics.PerMediumStatistics[targetEntry.GetMediumIndex()]
                                        .ReplicaCount[replicaIndex] > 0;
                            });
                        if (!(canRemoveOverreplicatedLostErasurePart && statistics.ReplicaCount[replicaIndex] > 0) &&
                            !hasActiveCopyOnOtherMedium)
                        {
                            continue;
                        }
                    }

                    TChunkIdWithIndexes chunkIdWithIndexes(
                        chunkId,
                        replicaIndex,
                        location->GetEffectiveMediumIndex());
                    location->AddToChunkRemovalQueue(chunkIdWithIndexes);
                }

                if (canRemoveReplicas) {
                    for (int replicaIndex : statistics.BalancingRemovalIndexes) {
                        TChunkPtrWithReplicaAndMediumIndex chunkWithIndexes(chunk, replicaIndex, mediumIndex);
                        auto* targetLocation = ChunkPlacement_->GetRemovalTarget(chunkWithIndexes, chunkReplicas);
                        if (!targetLocation) {
                            continue;
                        }

                        TChunkIdWithIndexes chunkIdWithIndexes(chunkId, replicaIndex, mediumIndex);
                        targetLocation->AddToChunkRemovalQueue(chunkIdWithIndexes);
                    }
                }
            }

            // This check may yield true even for lost chunks when cross-medium replication is in progress.
            if (Any(statistics.Status & (EChunkStatus::Underreplicated | EChunkStatus::UnsafelyPlaced | EChunkStatus::InconsistentlyPlaced))) {
                for (auto replicaIndex : statistics.ReplicationIndexes) {
                    // Cap replica count minus one against the range [0, ReplicationPriorityCount - 1].
                    int replicaCount = statistics.ReplicaCount[replicaIndex];
                    int priority = std::max(std::min(replicaCount - 1, ReplicationPriorityCount - 1), 0);

                    // Prefer missing CRP targets. Fall back to push replication to evacuate
                    // decommissioned replicas only when there are no missing pull targets (YT-30387).
                    bool hasDecommissionedReplicas = statistics.DecommissionedReplicaCount[replicaIndex] > 0;
                    bool hasPullTargets = !statistics.MissingReplicas.empty();
                    if (medium->IsDomestic() && UsePullReplication(chunk) && (!hasDecommissionedReplicas || hasPullTargets)) {
                        for (auto replica : statistics.MissingReplicas) {
                            auto* node = replica.GetPtr();
                            if (!node->ReportedDataNodeHeartbeat()) {
                                YT_TLOG_ALERT("Trying to place a chunk on a node that did not report a heartbeat")
                                    .With("ChunkId", chunkId)
                                    .With("NodeId", node->GetId());
                                continue;
                            }

                            node->AddToChunkPullReplicationQueue(
                                {chunkId, replica.GetReplicaIndex()},
                                mediumIndex,
                                priority);
                        }
                    } else {
                        for (auto replica : chunkReplicas) {
                            auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
                            if (!locationReplica) {
                                alertNonChunkLocationReplica(replica);
                                continue;
                            }
                            if (chunk->IsJournal() && replica.GetReplicaState() != EChunkReplicaState::Sealed) {
                                continue;
                            }

                            if (replica.GetReplicaIndex() != replicaIndex) {
                                continue;
                            }

                            // If chunk is lost on some media, don't match dst medium with
                            // src medium: we want to be able to do cross-medium replication.
                            auto mediumMatches =
                                Any(allMediaStatistics.Status & ECrossMediumChunkStatus::MediumWiseLost) ||
                                mediumIndex == replica.GetEffectiveMediumIndex();
                            if (!mediumMatches) {
                                continue;
                            }

                            auto node = locationReplica->AsChunkLocationPtr()->GetNode();
                            if (!node->ReportedDataNodeHeartbeat() || node->IsPendingRestart()) {
                                continue;
                            }

                            TChunkIdWithIndex chunkIdWithIndex(chunkId, replica.GetReplicaIndex());
                            node->AddToChunkPushReplicationQueue(chunkIdWithIndex, mediumIndex, priority);
                        }
                    }
                }
            }

            bool isLost = Any(statistics.Status & EChunkStatus::Lost);
            if (chunk->IsSealed()) {
                TChunkPtrWithMediumIndex chunkWithIndex(chunk, mediumIndex);
                if (!isLost && Any(statistics.Status & (EChunkStatus::DataMissing | EChunkStatus::ParityMissing))) {
                    const auto& codecParams = NErasure::GetCodecOrThrow(chunk->GetErasureCodec())->GetParams();

                    int missingPartCount = 0;
                    for (int i = 0; i < codecParams.TotalPartCount; ++i) {
                        if (statistics.ReplicaCount[i] == 0) {
                            ++missingPartCount;
                        }
                    }

                    int guaranteedRepairableCount = codecParams.GuaranteedRepairablePartCount;
                    int canStillLose = std::max(0, guaranteedRepairableCount - missingPartCount);
                    int priority = std::min(canStillLose, RepairPriorityCount - 2);
                    AddToChunkRepairQueue(chunkWithIndex, priority);
                } else if (Any(statistics.Status & (EChunkStatus::DataDecommissioned | EChunkStatus::ParityDecommissioned))) {
                    if (!isLost) {
                        AddToChunkRepairQueue(chunkWithIndex, ErasureChunkDecommissionPriority);
                    }

                    if (config->EnableRepairViaReplication &&
                        (!isLost || config->EnableRepairViaReplicationForLostChunks))
                    {
                        for (auto replica : chunkReplicas) {
                            auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
                            if (!locationReplica) {
                                alertNonChunkLocationReplica(replica);
                                continue;
                            }
                            auto* location = locationReplica->AsChunkLocationPtr();
                            auto node = location->GetNode();
                            if (!node->ReportedDataNodeHeartbeat() || node->IsPendingRestart()) {
                                continue;
                            }

                            if (!IsReplicaDecommissioned(location)) {
                                continue;
                            }

                            if ((Any(allMediaStatistics.Status & ECrossMediumChunkStatus::Lost) &&
                                    replica.GetEffectiveMediumIndex() != mediumIndex) ||
                                statistics.ReplicaCount[replica.GetReplicaIndex()] > 0)
                            {
                                continue;
                            }

                            auto priority = ReplicationPriorityCount - 1;
                            TChunkIdWithIndex chunkIdWithIndex(chunkId, replica.GetReplicaIndex());
                            node->AddToChunkPushReplicationQueue(chunkIdWithIndex, mediumIndex, priority);
                        }
                    }
                }
            }
        }
    }

    if (Any(allMediaStatistics.Status & ECrossMediumChunkStatus::Sealed)) {
        YT_ASSERT(chunk->IsJournal());
        for (auto replica : chunkReplicas) {
            auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
            if (!locationReplica) {
                alertNonChunkLocationReplica(replica);
                continue;
            }
            if (replica.GetReplicaState() != EChunkReplicaState::Unsealed) {
                continue;
            }

            auto* location = locationReplica->AsChunkLocationPtr();
            if (!location->GetNode()->ReportedDataNodeHeartbeat()) {
                continue;
            }

            location->AddToChunkSealQueue({chunk->GetId(), replica.GetReplicaIndex()});
        }
    }

    auto maxLostVitalChunksToLog = GetDynamicConfig()->MaxLostVitalChunksToLog;
    if (Any(allMediaStatistics.Status & ECrossMediumChunkStatus::Lost)) {
        YT_VERIFY(LostChunks_.insert(chunk).second);
        if (durabilityRequired) {
            YT_VERIFY(LostVitalChunks_.insert(chunk).second);
            YT_TLOG_DEBUG_IF(std::ssize(LostVitalChunks_) <= maxLostVitalChunksToLog, "Chunk is lost")
                .With("ChunkId", chunk->GetId())
                .With("WasLostVital", wasLostVital)
                .With("ChunkReplicas", MakeFormattableView(chunkReplicas, TDefaultFormatter{}));
        }
    } else if (wasLostVital) {
        YT_TLOG_DEBUG_IF(std::ssize(LostVitalChunks_) < maxLostVitalChunksToLog, "Chunk is no longer lost")
            .With("ChunkId", chunk->GetId())
            .With("ChunkReplicas", MakeFormattableView(chunkReplicas, TDefaultFormatter{}));
    }

    if (Any(allMediaStatistics.Status & ECrossMediumChunkStatus::DataMissing)) {
        YT_ASSERT(chunk->IsErasure());
        YT_VERIFY(DataMissingChunks_.insert(chunk).second);
    }

    if (Any(allMediaStatistics.Status & ECrossMediumChunkStatus::ParityMissing)) {
        YT_ASSERT(chunk->IsErasure());
        YT_VERIFY(ParityMissingChunks_.insert(chunk).second);
    }

    if (Any(allMediaStatistics.Status & ECrossMediumChunkStatus::QuorumMissing)) {
        YT_ASSERT(chunk->IsJournal());
        YT_VERIFY(QuorumMissingChunks_.insert(chunk).second);
    }

    if (Any(allMediaStatistics.Status & ECrossMediumChunkStatus::Precarious)) {
        YT_VERIFY(PrecariousChunks_.insert(chunk).second);
        if (durabilityRequired) {
            YT_VERIFY(PrecariousVitalChunks_.insert(chunk).second);
        }
    }

    if (Any(allMediaStatistics.Status & (ECrossMediumChunkStatus::DataMissing | ECrossMediumChunkStatus::ParityMissing))) {
        if (!chunk->GetPartLossTime()) {
            chunk->SetPartLossTime(GetCpuInstant());
        }
        MaybeRememberPartMissingChunk(chunk);
    } else if (chunk->GetPartLossTime()) {
        chunk->ResetPartLossTime();
    }

    if (chunk->IsBlob() && chunk->GetEndorsementRequired()) {
        ChunkIdsPendingEndorsementRegistration_.push_back(chunkId);
    }
}

void TChunkReplicator::ResetChunkStatus(TChunk* chunk)
{
    LostChunks_.erase(chunk);
    LostVitalChunks_.erase(chunk);
    PrecariousChunks_.erase(chunk);
    PrecariousVitalChunks_.erase(chunk);

    UnderreplicatedChunks_.erase(chunk);
    OverreplicatedChunks_.erase(chunk);
    UnexpectedOverreplicatedChunks_.erase(chunk);
    TemporarilyUnavailableChunks_.erase(chunk);
    UnsafelyPlacedChunks_.erase(chunk);
    if (chunk->HasConsistentReplicaPlacementHash()) {
        InconsistentlyPlacedChunks_.erase(chunk);
    }

    if (chunk->IsErasure()) {
        DataMissingChunks_.erase(chunk);
        ParityMissingChunks_.erase(chunk);
        OldestPartMissingChunks_.erase(chunk);
    }

    if (chunk->IsJournal()) {
        QuorumMissingChunks_.erase(chunk);
    }
}

void TChunkReplicator::MaybeRememberPartMissingChunk(TChunk* chunk)
{
    YT_ASSERT(chunk->GetPartLossTime());

    // A chunk from an earlier epoch couldn't have made it to OldestPartMissingChunks_.
    YT_VERIFY(OldestPartMissingChunks_.empty() || (*OldestPartMissingChunks_.begin())->GetPartLossTime());

    if (std::ssize(OldestPartMissingChunks_) >= GetDynamicConfig()->MaxOldestPartMissingChunks) {
        return;
    }

    if (OldestPartMissingChunks_.empty()) {
        OldestPartMissingChunks_.insert(chunk);
        return;
    }

    auto* mostRecentPartMissingChunk = *OldestPartMissingChunks_.rbegin();
    auto mostRecentPartLossTime = mostRecentPartMissingChunk->GetPartLossTime();

    if (chunk->GetPartLossTime() >= mostRecentPartLossTime) {
        return;
    }

    OldestPartMissingChunks_.erase(--OldestPartMissingChunks_.end());
    OldestPartMissingChunks_.insert(chunk);
}

void TChunkReplicator::RemoveChunkReplicasFromReplicationQueues(
    TChunkId chunkId,
    const TStoredChunkReplicaList& replicas)
{
    for (auto replica : replicas) {
        auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
        if (!locationReplica) {
            // NB: No replication for offshore replicas is implemented yet.
            continue;
        }
        auto* location = locationReplica->AsChunkLocationPtr();
        auto node = location->GetNode();
        int mediumIndex = location->GetEffectiveMediumIndex();

        RemoveFromChunkReplicationQueues(node, {chunkId, replica.GetReplicaIndex()});

        TChunkIdWithIndexes chunkIdWithIndexes(chunkId, replica.GetReplicaIndex(), mediumIndex);
        location->RemoveFromChunkRemovalQueue(chunkIdWithIndexes);
    }
}

void TChunkReplicator::ScheduleChunkRefresh(TChunk* chunk, std::optional<TDuration> delay)
{
    // Fast path.
    if (!IsRefreshEnabled()) {
        return;
    }

    if (!IsObjectAlive(chunk)) {
        return;
    }

    if (!ShouldProcessChunk(chunk)) {
        return;
    }

    if (chunk->IsForeign()) {
        return;
    }

    if (!chunk->IsConfirmed()) {
        return;
    }

    // Slow path.
    auto adjustedDelay = delay
        ? std::make_optional(DurationToCpuDuration(*delay))
        : std::nullopt;
    auto enqueued = GetChunkRefreshScanner(chunk)->EnqueueChunk({chunk, /*errorCount*/ 0}, adjustedDelay);

    YT_VERBOSE_LOG_CHUNK_EVENT(chunk, "Chunk refresh scheduled")
        .With("ChunkId", chunk->GetId())
        .With("Delay", delay)
        .With("Enqueued", enqueued);
}

void TChunkReplicator::ScheduleLocationRefresh(TChunkLocation* location)
{
    const auto& chunkManager = Bootstrap_->GetChunkManager();
    const auto* medium = chunkManager->FindMediumByIndex(
        location->GetEffectiveMediumIndex());
    if (!medium) {
        YT_TLOG_ALERT("Cannot refresh chunk location with unknown medium")
            .With("LocationUuid", location->GetUuid())
            .With("MediumIndex", location->GetEffectiveMediumIndex());
        return;
    }

    for (auto replica : location->Replicas()) {
        ScheduleChunkRefresh(replica.GetPtr());
    }

    ScheduleLocationRefreshSequoia(location);
}

void TChunkReplicator::ScheduleNodeRefresh(TNode* node)
{
    for (auto location : node->ChunkLocations()) {
        ScheduleLocationRefresh(location);
    }
}

void TChunkReplicator::ScheduleLocationRefreshSequoia(const TChunkLocation* location)
{
    const auto* node = location->GetNode().Get();
    if (!IsObjectAlive(node)) {
        return;
    }

    // It seems okay to loose location refresh on epoch end as global refresh
    // will take care of all chunks in that case.
    // Global refresh also makes scheduling this callback during recovery redundant.
    if (Bootstrap_->GetHydraFacade()->GetHydraManager()->IsActive() &&
        GetDynamicConfig()->SequoiaChunkReplicas->Enable)
    {
        if (GetDynamicConfig()->SequoiaChunkReplicas->EnableLocationRefresh) {
            SequoiaChunkRefresher_->ScheduleLocationRefresh(location);
        } else {
            // This is an unsafe way, we do not retry refresh on fail.
            auto invoker = Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ChunkRefresher);
            invoker->Invoke(BIND(&TChunkReplicator::DoRefreshLocationSequoiaUnsafe, MakeStrong(this), node->GetId(), location->GetIndex()));
        }
    }
}

void TChunkReplicator::DoRefreshLocationSequoiaUnsafe(TNodeId nodeId, TChunkLocationIndex locationIndex)
{
    YT_VERIFY(!HasMutationContext());

    if (!IsRefreshEnabled()) {
        return;
    }

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    const auto& chunkReplicaFetcher = chunkManager->GetChunkReplicaFetcher();

    auto sequoiaReplicasFuture = chunkReplicaFetcher->GetSequoiaLocationReplicas(nodeId, locationIndex);
    auto sequoiaReplicasOrError = WaitFor(sequoiaReplicasFuture);
    if (!sequoiaReplicasOrError.IsOK()) {
        YT_TLOG_ERROR("Error getting Sequoia node replicas")
            .With(sequoiaReplicasOrError);
        return;
    }

    const auto& sequoiaReplicas = sequoiaReplicasOrError.Value();
    for (const auto& replica : sequoiaReplicas) {
        if (auto* chunk = chunkManager->FindChunk(replica.Key.ChunkId); IsObjectAlive(chunk)) {
            ScheduleChunkRefresh(chunk);
        }
    }
}

void TChunkReplicator::ScheduleGlobalChunkRefresh()
{
    YT_TLOG_INFO("Scheduling global chunk refresh");
    const auto& chunkManager = Bootstrap_->GetChunkManager();
    for (int shardIndex = 0; shardIndex < ChunkShardCount; ++shardIndex) {
        if (IsShardActive(shardIndex)) {
            BlobRefreshScanner_->ScheduleGlobalScan(chunkManager->GetGlobalBlobChunkScanDescriptor(shardIndex));
            JournalRefreshScanner_->ScheduleGlobalScan(chunkManager->GetGlobalJournalChunkScanDescriptor(shardIndex));
        }
    }
}

void TChunkReplicator::OnRefresh()
{
    auto config = GetDynamicConfig();
    if (!config->EnableChunkRefresh) {
        YT_TLOG_DEBUG("Chunk refresh disabled");
        return;
    }

    YT_TLOG_DEBUG("Chunk refresh iteration started");

    auto now = GetCpuInstant();

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    const auto& chunkReplicaFetcher = chunkManager->GetChunkReplicaFetcher();

    auto doRefreshChunks = [&] (
        const std::unique_ptr<TChunkRefreshScanner>& scanner,
        int* const totalCount,
        int* const aliveCount,
        int* const replicasErrorCount,
        int maxChunksPerRefresh,
        NProfiling::TTimeGauge& refreshQueueWaitTime)
    {
        std::vector<TEphemeralObjectPtr<TChunk>> chunksToRefresh;
        THashMap<TChunkId, int> chunkIdToErrorCount;
        THashMap<TChunkId, std::optional<NProfiling::TCpuInstant>> chunkIdToEnqueueInstant;
        auto globalRefreshStartTime = scanner->GetGlobalScanStartTime();
        auto deadline = now - DurationToCpuDuration(config->ChunkRefreshDelay);
        auto start = now - DurationToCpuDuration(config->ReplicaApproveTimeout);
        if (globalRefreshStartTime > start) {
            deadline = start;
        }
        YT_TLOG_TRACE("Chunk refresh iteration deadline")
            .With("GlobalRefreshStartTime", CpuInstantToInstant(globalRefreshStartTime))
            .With("Start", CpuInstantToInstant(start))
            .With("Deadline", CpuInstantToInstant(deadline));

        while (*totalCount < maxChunksPerRefresh && scanner->HasUnscannedChunk(deadline)) {
            ++(*totalCount);
            auto [chunk, errorCount] = scanner->DequeueChunk(deadline);
            if (!IsObjectAlive(chunk)) {
                continue;
            }

            auto enqueueInstant = scanner->GetLastDequeuedChunkEnqueueInstant();
            if (enqueueInstant) {
                auto allowedWaitTime = config->MaxChunkRefreshQueueWaitTime;
                if (globalRefreshStartTime < now && CpuDurationToDuration(now - globalRefreshStartTime) < config->MaxGlobalChunkRefreshQueueWaitTime) {
                    allowedWaitTime += config->MaxGlobalChunkRefreshQueueWaitTime;
                }
                // TODO(aleksandra-zh, grphil): profile maximum refresh delay as well.
                auto waitTime = CpuDurationToDuration(now - *enqueueInstant);
                refreshQueueWaitTime.Update(waitTime);
                if (waitTime > allowedWaitTime) {
                    YT_TLOG_ALERT("Chunk has been waiting in refresh queue for too long")
                        .With("ChunkId", chunk->GetId())
                        .With("WaitTime", waitTime)
                        .With("AllowedWaitTime", allowedWaitTime);
                } else {
                    YT_VERBOSE_LOG_CHUNK_EVENT(chunk, "Chunk has been dequeued from refresh queue")
                        .With("ChunkId", chunk->GetId())
                        .With("WaitTime", waitTime)
                        .With("AllowedWaitTime", allowedWaitTime);
                }
            }

            if (!chunk->IsConfirmed()) {
                continue;
            }

            if (config->DelayRecentlyConfirmedChunksRefresh && chunkManager->IsChunkRecentlyConfirmed(chunk->GetId())) {
                // Since the delayed queue is actually a queue now, there is no way to reschedule chunk refresh using precise time,
                // as the chunk will still be put at the end of the queue. The current plan is to make
                // ChunkRefreshDelay significantly smaller then ReplicaApproveTimeout, so the refresh delay is not doubled here,
                // but the long term plan is to make a queue a priority queue instead.
                auto delay = DurationToCpuDuration(config->ChunkRefreshDelay);
                YT_TLOG_DEBUG("Chunk refresh is delayed")
                    .With("ChunkId", chunk->GetId())
                    .With("Delay", delay)
                    .With("EnqueueInstant", enqueueInstant);
                scanner->EnqueueChunk(
                    {chunk, errorCount},
                    delay,
                    enqueueInstant);
                continue;
            }

            chunksToRefresh.emplace_back(chunk);
            chunkIdToErrorCount[chunk->GetId()] = errorCount;
            if (enqueueInstant) {
                chunkIdToEnqueueInstant[chunk->GetId()] = enqueueInstant;
            }
        }

        auto replicas = chunkReplicaFetcher->GetChunkReplicas(chunksToRefresh, /*includeUnapproved*/ false);
        const auto& incumbentManager = Bootstrap_->GetIncumbentManager();
        for (const auto& chunk : chunksToRefresh) {
            if (!IsObjectAlive(chunk)) {
                continue;
            }

            // Incumbency could have been lost during replica fetch.
            if (!incumbentManager->HasIncumbency(EIncumbentType::ChunkReplicator, chunk->GetShardIndex())) {
                continue;
            }

            const auto& replicasOrError = GetOrCrash(replicas, chunk->GetId());
            if (!replicasOrError.IsOK()) {
                auto refreshErrorCount = GetOrCrash(chunkIdToErrorCount, chunk->GetId());
                if (refreshErrorCount >= config->MaxUnsuccessfullRefreshAttempts) {
                    YT_TLOG_ALERT("Too many unsuccessful refresh attempts for chunk")
                        .With("ChunkId", chunk->GetId())
                        .With("RefreshErrorCount", refreshErrorCount)
                        .With("LastError", replicasOrError);
                }
                auto it = chunkIdToEnqueueInstant.find(chunk->GetId());
                // TODO(aleksandra-zh): GetOrCrash is valid here, but all maps will become one, so whatever.
                scanner->EnqueueChunk(
                    {chunk.Get(), refreshErrorCount},
                    {},
                    it != chunkIdToEnqueueInstant.end() ? it->second : std::nullopt);
                ++(*replicasErrorCount);
                continue;
            }

            RefreshChunk(chunk, replicasOrError.Value());
            ++(*aliveCount);
        }
    };

    int totalBlobCount = 0;
    int totalJournalCount = 0;
    int aliveBlobCount = 0;
    int aliveJournalCount = 0;
    int replicasErrorCount = 0;
    int journalReplicasErrorCount = 0;

    ChunkIdsPendingEndorsementRegistration_.clear();

    YT_PROFILE_TIMING("/chunk_server/refresh_time") {
        doRefreshChunks(
            BlobRefreshScanner_,
            &totalBlobCount,
            &aliveBlobCount,
            &replicasErrorCount,
            config->MaxBlobChunksPerRefresh,
            BlobRefreshQueueWaitTime_);
        doRefreshChunks(
            JournalRefreshScanner_,
            &totalJournalCount,
            &aliveJournalCount,
            &journalReplicasErrorCount,
            config->MaxJournalChunksPerRefresh,
            JournalRefreshQueueWaitTime_);
    }

    FlushEndorsementQueue();

    YT_TLOG_DEBUG("Chunk refresh iteration completed")
        .With("TotalBlobCount", totalBlobCount)
        .With("AliveBlobCount", aliveBlobCount)
        .With("ReplicasErrorCount", replicasErrorCount)
        .With("TotalJournalCount", totalJournalCount)
        .With("AliveJournalCount", aliveJournalCount)
        .With("JournalReplicasErrorCount", journalReplicasErrorCount);
}

const ISequoiaChunkRefresherPtr& TChunkReplicator::GetSequoiaChunkRefresher() const
{
    return SequoiaChunkRefresher_;
}

bool TChunkReplicator::IsReplicatorEnabled()
{
    return ReplicatorEnabled_.value_or(false);
}

bool TChunkReplicator::IsRefreshEnabled()
{
    return RefreshEnabled_;
}

bool TChunkReplicator::IsRequisitionUpdateEnabled()
{
    return RequisitionUpdateEnabled_;
}

bool TChunkReplicator::ShouldProcessChunk(TChunk* chunk)
{
    YT_ASSERT(chunk);
    return IsShardActive(chunk->GetShardIndex());
}

bool TChunkReplicator::ShouldProcessChunk(TChunkId chunkId)
{
    return IsShardActive(GetChunkShardIndex(chunkId));
}

TJobEpoch TChunkReplicator::GetJobEpoch(TChunk* chunk) const
{
    return JobEpochs_[chunk->GetShardIndex()];
}

bool TChunkReplicator::IsDurabilityRequired(
    TChunk* chunk,
    const TStoredChunkReplicaList& replicas) const
{
    if (chunk->GetHistoricallyNonVital()) {
        return false;
    }

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    auto replication = ChunkStatisticsCalculator_->GetChunkAggregatedReplication(chunk, replicas);
    return replication.IsDurabilityRequired(chunkManager, chunk->IsErasure());
}

void TChunkReplicator::OnCheckEnabled()
{
    const auto& worldInitializer = Bootstrap_->GetWorldInitializer();
    if (!worldInitializer->IsInitialized()) {
        return;
    }

    try {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            OnCheckEnabledPrimary();
        } else {
            OnCheckEnabledSecondary();
        }
    } catch (const std::exception& ex) {
        YT_TLOG_ERROR("Error updating chunk replicator state, disabling until the next attempt")
            .With(ex);
        ReplicatorEnabled_ = false;
    }
}

void TChunkReplicator::OnCheckEnabledPrimary()
{
    auto enabled = ComputeReplicatorEnablement();
    if (enabled) {
        ChunkPlacement_->CheckFaultyDataCentersOnPrimaryMaster();
    }
    ReplicatorEnabled_ = enabled;
}

void TChunkReplicator::OnCheckEnabledSecondary()
{
    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    auto proxy = TObjectServiceProxy::FromDirectMasterChannel(
        multicellManager->GetMasterChannelOrThrow(PrimaryMasterCellTagSentinel, NHydra::EPeerKind::Leader));

    auto [enabledRsp, faultyStorageDCsRsp] = WaitFor(proxy.ExecuteMany(
        TYPathProxy::Get("//sys/@chunk_replicator_enabled"),
        TYPathProxy::Get("//sys/@faulty_storage_data_centers")))
        .ValueOrThrow();

    auto enabled = ConvertTo<bool>(TYsonString(enabledRsp->value()));
    auto faultyStorageDCs = ConvertTo<THashSet<std::string>>(TYsonString(faultyStorageDCsRsp->value()));
    if (!ReplicatorEnabled_ || enabled != *ReplicatorEnabled_) {
        if (enabled) {
            YT_TLOG_INFO("Chunk replicator enabled at primary master");
        } else {
            YT_TLOG_INFO("Chunk replicator disabled at primary master");
        }
    }
    if (enabled) {
        ChunkPlacement_->SetFaultyDataCentersOnSecondaryMaster(faultyStorageDCs);
    }
    ReplicatorEnabled_ = enabled;
}

void TChunkReplicator::TryRescheduleChunkRemoval(const TJobPtr& unsucceededJob)
{
    if (unsucceededJob->GetType() == EJobType::RemoveChunk &&
        !unsucceededJob->Error().FindMatching(NChunkClient::EErrorCode::NoSuchChunk))
    {
        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        auto* node = nodeTracker->FindNodeByAddress(unsucceededJob->NodeAddress());
        // Do not reschedule the job if the node is dead or unregistered.
        if (!IsObjectAlive(node) || !node->ReportedDataNodeHeartbeat()) {
            return;
        }

        const auto& replica = unsucceededJob->GetChunkIdWithIndexes();
        auto* removalJob = static_cast<TRemovalJob*>(unsucceededJob.Get());
        auto locationUuid = removalJob->ChunkLocationUuid();
        const auto& dataNodeTracker = Bootstrap_->GetDataNodeTracker();
        auto* location = dataNodeTracker->FindChunkLocationByUuid(locationUuid);
        if (!IsObjectAlive(location)) {
            YT_TLOG_ALERT("Cannot reschedule chunk removal job; location not found")
                .With("Chunk", replica)
                .With("LocationUuid", locationUuid);
            return;
        }

        if (location->GetEffectiveMediumIndex() != replica.MediumIndex) {
            YT_TLOG_DEBUG("Chunk removal job was not rescheduled because location's medium has been changed")
                .With("Chunk", replica)
                .With("LocationUuid", locationUuid)
                .With("LocationMediumIndex", location->GetEffectiveMediumIndex());
            return;
        }
        location->AddToChunkRemovalQueue(replica);
    }
}

void TChunkReplicator::OnProfiling(TSensorBuffer* buffer, TSensorBuffer* detailedBuffer)
{
    SequoiaChunkRefresher_->OnProfiling(buffer);

    buffer->AddGauge("/blob_refresh_queue_size", BlobRefreshScanner_->GetQueueSize());
    buffer->AddGauge("/blob_requisition_update_queue_size", BlobRequisitionUpdateScanner_->GetQueueSize());
    buffer->AddGauge("/journal_refresh_queue_size", JournalRefreshScanner_->GetQueueSize());
    buffer->AddGauge("/journal_requisition_update_queue_size", JournalRequisitionUpdateScanner_->GetQueueSize());

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    for (int priority = 0; priority < RepairPriorityCount; ++priority) {
        TWithTagGuard tagGuard(buffer, "repair_queue_priority", ToString(priority));

        const auto& repairQueues = ChunkRepairQueues(priority);
        for (const auto& [_, medium] : chunkManager->Media()) {
            if (!IsObjectAlive(medium)) {
                continue;
            }

            auto mediumIndex = medium->GetIndex();
            auto repairQueueIt = repairQueues.find(mediumIndex);
            auto repairQueueSize = repairQueueIt == repairQueues.end() ? 0 : repairQueueIt->second.size();

            TWithTagGuard mediumIndexTagGuard(buffer, "medium_index", ToString(mediumIndex));
            buffer->AddGauge("/repair_queue_size", repairQueueSize);
        }
    }
    buffer->AddGauge("/awaiting_requisition_update_scheduling_chunk_count", ChunksAwaitingRequisitionUpdateScheduling_->GetQueueSize());

    buffer->AddGauge("/lost_chunk_count", LostChunks_.size());
    buffer->AddGauge("/lost_vital_chunk_count", LostVitalChunks_.size());
    buffer->AddGauge("/overreplicated_chunk_count", OverreplicatedChunks_.size());
    buffer->AddGauge("/unexpected_overreplicated_chunk_count", UnexpectedOverreplicatedChunks_.size());
    buffer->AddGauge("/underreplicated_chunk_count", UnderreplicatedChunks_.size());
    buffer->AddGauge("/data_missing_chunk_count", DataMissingChunks_.size());
    buffer->AddGauge("/parity_missing_chunk_count", ParityMissingChunks_.size());
    buffer->AddGauge("/temporarily_unavailable_chunk_count", TemporarilyUnavailableChunks_.size());
    buffer->AddGauge("/precarious_chunk_count", PrecariousChunks_.size());
    buffer->AddGauge("/precarious_vital_chunk_count", PrecariousVitalChunks_.size());
    buffer->AddGauge("/quorum_missing_chunk_count", QuorumMissingChunks_.size());
    buffer->AddGauge("/unsafely_placed_chunk_count", UnsafelyPlacedChunks_.size());
    buffer->AddGauge("/inconsistently_placed_chunk_count", InconsistentlyPlacedChunks_.size());
    buffer->AddGauge("/removal_locked_chunk_ids", RemovalLockedChunkIds_.size());

    for (auto jobType : TEnumTraits<EJobType>::GetDomainValues()) {
        if (jobType >= NJobTrackerClient::FirstMasterJobType &&
            jobType <= NJobTrackerClient::LastMasterJobType)
        {
            TWithTagGuard tagGuard(buffer, "job_type", FormatEnum(jobType));
            for (auto reason : TEnumTraits<EMisscheduleReason>::GetDomainValues()) {
                if (reason == EMisscheduleReason::None) {
                    continue;
                }

                TWithTagGuard tagGuard(buffer, "reason", FormatEnum(reason));
                buffer->AddCounter("/misscheduled_jobs", MisscheduledJobs_[jobType][reason]);
            }
        }
    }

    auto now = NProfiling::GetInstant();
    if (now - LastPerNodeProfilingTime_ >= GetDynamicConfig()->DestroyedReplicasProfilingPeriod) {
        for (auto [_, node] : Bootstrap_->GetNodeTracker()->Nodes()) {
            if (!IsObjectAlive(node)) {
                continue;
            }

            TWithTagGuard tagGuard(detailedBuffer, "node_address", node->GetDefaultAddress());

            i64 pullReplicationQueueSize = 0;
            for (const auto& queue : node->ChunkPullReplicationQueues()) {
                pullReplicationQueueSize += queue.size();
            }
            detailedBuffer->AddGauge("/pull_replication_queue_size", pullReplicationQueueSize);

            const auto& pushReplicationQueues = node->ChunkPushReplicationQueues();
            for (int priority = 0; priority < std::ssize(pushReplicationQueues); ++priority) {
                TWithTagGuard priorityTagGuard(detailedBuffer, "priority", ToString(priority));
                detailedBuffer->AddGauge("/push_replication_queue_size", pushReplicationQueues[priority].size());
            }
            detailedBuffer->AddGauge("/crp_chunks_being_pulled_count", node->ChunksBeingPulled().size());
            detailedBuffer->AddGauge("/crp_push_replication_target_node_id_count", node->PushReplicationTargetNodeIds().size());

            size_t destroyedReplicasCount = node->ComputeTotalDestroyedReplicaCount();
            size_t removalQueueSize = node->ComputeTotalChunkRemovalQueuesSize();
            detailedBuffer->AddGauge("/destroyed_replicas_size", destroyedReplicasCount);
            detailedBuffer->AddGauge("/removal_queue_size", removalQueueSize);
        }

        LastPerNodeProfilingTime_ = now;
    }
}

void TChunkReplicator::OnJobWaiting(const TJobPtr& job, IJobControllerCallbacks* callbacks)
{
    // In Replicator we don't distinguish between running and waiting jobs.
    OnJobRunning(job, callbacks);
}

void TChunkReplicator::OnJobRunning(const TJobPtr& job, IJobControllerCallbacks* callbacks)
{
    if (TInstant::Now() - job->GetStartTime() > GetDynamicConfig()->JobTimeout) {
        YT_TLOG_WARNING("Job timed out, aborting")
            .With("JobId", job->GetJobId())
            .With("JobType", job->GetType())
            .With("Address", job->NodeAddress())
            .With("Duration", TInstant::Now() - job->GetStartTime())
            .With("ChunkId", job->GetChunkIdWithIndexes());

        callbacks->AbortJob(job);
    }
}

void TChunkReplicator::RemoveChunkFromPullReplicationSet(const TJobPtr& job)
{
    if (job->GetType() != EJobType::ReplicateChunk) {
        return;
    }
    auto replicationJob = StaticPointerCast<TReplicationJob>(job);

    const auto& chunkIdWithIndexes = job->GetChunkIdWithIndexes();
    auto chunkId = chunkIdWithIndexes.Id;

    const auto& targetReplicas = replicationJob->TargetReplicas();
    auto targetMediumIndex = targetReplicas[0].GetMediumIndex();

    UnrefChunkBeingPulled(replicationJob->GetTargetNodeId(), chunkId, targetMediumIndex);
}

void TChunkReplicator::MaybeUpdateChunkRemovalLock(const TJobPtr& job)
{
    if (job->GetType() != EJobType::RemoveChunk) {
        return;
    }

    const auto& nodeTracker = Bootstrap_->GetNodeTracker();
    auto* node = nodeTracker->FindNodeByAddress(job->NodeAddress());
    if (!IsObjectAlive(node)) {
        return;
    }

    auto& jobScheduledChunkIds = node->RemovalJobScheduledChunkIds();
    auto& awaitingChunkIds = node->AwaitingHeartbeatChunkIds();

    const auto& chunkIdWithIndexes = job->GetChunkIdWithIndexes();
    auto chunkId = chunkIdWithIndexes.Id;
    auto it = jobScheduledChunkIds.find(chunkId);
    if (it != jobScheduledChunkIds.end()) {
        jobScheduledChunkIds.erase(it);

        auto sequenceNumber = job->GetSequenceNumber();
        awaitingChunkIds.emplace(sequenceNumber, chunkId);

        YT_TLOG_DEBUG("Chunk removal job lock sequence number updated")
            .With("ChunkId", chunkId)
            .With("JobId", job->GetJobId())
            .With("NodeAddress", node->GetDefaultAddress())
            .With("SequenceNumber", sequenceNumber);
    }
}

void TChunkReplicator::OnJobCompleted(const TJobPtr& job)
{
    if (job->GetType() == EJobType::ReplicateChunk) {
        auto replicationJob = StaticPointerCast<TReplicationJob>(job);
        if (replicationJob->TargetReplicas().size() == 1) {
            auto mediumIndex = replicationJob->TargetReplicas()[0].GetMediumIndex();
            auto* medium = Bootstrap_->GetChunkManager()->FindMediumByIndex(mediumIndex);

            auto idWithIndexes = replicationJob->GetChunkIdWithIndexes();

            if (IsObjectAlive(medium) && medium->IsOffshore()) {
                TReqAddOffshoreReplicas req;
                ToProto(req.mutable_chunk_id(), idWithIndexes.Id);
                auto* replicaProto = req.add_replicas();
                auto replica = TChunkReplicaWithLocation(
                    OffshoreNodeId,
                    GenericChunkReplicaIndex,
                    mediumIndex,
                    TChunkLocationUuid{},
                    TChunkLocationIndex{});
                ToProto(replicaProto, replica);

                auto mutation = CreateMutation(
                    Bootstrap_->GetHydraFacade()->GetHydraManager(),
                    req);
                mutation->SetAllowLeaderForwarding(true);
                YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger()));
            }
        }
    }

    RemoveChunkFromPullReplicationSet(job);
    MaybeUpdateChunkRemovalLock(job);
}

void TChunkReplicator::OnJobAborted(const TJobPtr& job)
{
    RemoveChunkFromPullReplicationSet(job);
    MaybeUpdateChunkRemovalLock(job);
    TryRescheduleChunkRemoval(job);
}

void TChunkReplicator::OnJobFailed(const TJobPtr& job)
{
    RemoveChunkFromPullReplicationSet(job);
    MaybeUpdateChunkRemovalLock(job);
    TryRescheduleChunkRemoval(job);
}

void TChunkReplicator::ScheduleRequisitionUpdate(TChunkList* chunkList)
{
    // NB: only peer with specific shard index is responsible for chunk lists requisition traversal.
    if (!IsShardActive(ChunkListRequisitionUpdaterShardIndex)) {
        return;
    }

    if (!IsObjectAlive(chunkList)) {
        return;
    }

    class TVisitor
        : public IChunkVisitor
    {
    public:
        TVisitor(
            NCellMaster::TBootstrap* bootstrap,
            TChunkReplicatorPtr owner,
            TChunkList* root)
            : Bootstrap_(bootstrap)
            , Owner_(std::move(owner))
            , Root_(root)
        { }

        void Run()
        {
            if (!IsObjectAlive(Root_)) {
                return;
            }
            auto callbacks = CreateAsyncChunkTraverserContext(
                Bootstrap_,
                NCellMaster::EAutomatonThreadQueue::ChunkRequisitionUpdateTraverser);
            TraverseChunkTree(std::move(callbacks), this, Root_.Get());
        }

    private:
        TBootstrap* const Bootstrap_;
        const TChunkReplicatorPtr Owner_;
        TEphemeralObjectPtr<TChunkList> const Root_;

        bool OnChunk(
            TChunk* chunk,
            TChunkList* /*parent*/,
            std::optional<i64> /*rowIndex*/,
            std::optional<int> /*tabletIndex*/,
            const NChunkClient::TReadLimit& /*startLimit*/,
            const NChunkClient::TReadLimit& /*endLimit*/,
            const TChunkViewModifier* /*modifier*/) override
        {
            Owner_->ChunksAwaitingRequisitionUpdateScheduling_->EnqueueChunk(chunk);
            return true;
        }

        bool OnChunkView(TChunkView* /*chunkView*/) override
        {
            return false;
        }

        bool OnDynamicStore(
            TDynamicStore* /*dynamicStore*/,
            std::optional<int> /*tabletIndex*/,
            const NChunkClient::TReadLimit& /*startLimit*/,
            const NChunkClient::TReadLimit& /*endLimit*/) override
        {
            return true;
        }

        void OnFinish(const TError& error) override
        {
            if (!error.IsOK()) {
                // Try restarting.
                Run();
            } else {
                Owner_->ConfirmChunkListRequisitionTraverseFinished(Root_);
            }
        }
    };

    New<TVisitor>(Bootstrap_, this, chunkList)->Run();
}

void TChunkReplicator::ScheduleRequisitionUpdate(TChunk* chunk)
{
    // Fast path.
    if (!IsRequisitionUpdateEnabled()) {
        return;
    }

    if (!IsObjectAlive(chunk)) {
        return;
    }

    if (!ShouldProcessChunk(chunk)) {
        return;
    }

    // Slow path.
    GetChunkRequisitionUpdateScanner(chunk)->EnqueueChunk(chunk);
}

void TChunkReplicator::OnScheduleChunkRequisitionUpdatesFlush()
{
    if (!IsShardActive(ChunkListRequisitionUpdaterShardIndex)) {
        return;
    }

    if (!Bootstrap_->GetHydraFacade()->GetHydraManager()->IsActive()) {
        return;
    }

    TReqScheduleChunkRequisitionUpdates request;

    int totalCount = 0;
    while (totalCount < GetDynamicConfig()->MaxChunksPerRequisitionUpdateScheduling &&
        ChunksAwaitingRequisitionUpdateScheduling_->HasUnscannedChunk())
    {
        ++totalCount;
        auto* chunk = ChunksAwaitingRequisitionUpdateScheduling_->DequeueChunk();
        if (!IsObjectAlive(chunk)) {
            continue;
        }

        ToProto(request.add_chunk_ids(), chunk->GetId());
    }

    if (request.chunk_ids_size() == 0) {
        return;
    }

    YT_TLOG_DEBUG("Flushing chunks scheduled for requisition update")
        .With("Count", request.chunk_ids_size());

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    auto mutation = chunkManager->CreateScheduleChunkRequisitionUpdatesMutation(request);
    mutation->SetAllowLeaderForwarding(true);
    auto rspOrError = WaitFor(mutation->CommitAndLog(Logger()));
    if (!rspOrError.IsOK()) {
        YT_TLOG_WARNING("Failed to schedule chunk requisition update flush")
            .With(rspOrError);

        for (const auto& protoChunkId : request.chunk_ids()) {
            auto* chunk = chunkManager->FindChunk(FromProto<TChunkId>(protoChunkId));
            if (!IsObjectAlive(chunk)) {
                continue;
            }
            ChunksAwaitingRequisitionUpdateScheduling_->EnqueueChunk(chunk);
        }
    }
}

void TChunkReplicator::ScheduleGlobalRequisitionUpdate()
{
    const auto& chunkManager = Bootstrap_->GetChunkManager();
    for (int shardIndex = 0; shardIndex < ChunkShardCount; ++shardIndex) {
        if (IsShardActive(shardIndex)) {
            BlobRequisitionUpdateScanner_->ScheduleGlobalScan(chunkManager->GetGlobalBlobChunkScanDescriptor(shardIndex));
            JournalRequisitionUpdateScanner_->ScheduleGlobalScan(chunkManager->GetGlobalJournalChunkScanDescriptor(shardIndex));
        }
    }
}

void TChunkReplicator::OnRequisitionUpdate()
{
    if (!GetDynamicConfig()->EnableChunkRequisitionUpdate) {
        YT_TLOG_DEBUG("Chunk requisition update disabled");
        return;
    }

    TReqUpdateChunkRequisition request;
    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    request.set_cell_tag(ToProto(multicellManager->GetCellTag()));

    YT_TLOG_DEBUG("Chunk requisition update iteration started");

    TmpRequisitionRegistry_.Clear();

    auto doUpdateChunkRequisition = [&] (
        const std::unique_ptr<TChunkScanner>& scanner,
        int* const totalCount,
        int* const aliveCount,
        int maxChunksPerRequisitionUpdate,
        TDuration maxTimePerRequisitionUpdate)
    {
        NProfiling::TWallTimer timer;

        while (*totalCount < maxChunksPerRequisitionUpdate && scanner->HasUnscannedChunk()) {
            if (timer.GetElapsedTime() > maxTimePerRequisitionUpdate) {
                break;
            }

            ++(*totalCount);
            auto* chunk = scanner->DequeueChunk();
            if (!IsObjectAlive(chunk)) {
                continue;
            }

            ComputeChunkRequisitionUpdate(chunk, &request);
            ++(*aliveCount);
        }
    };

    int totalBlobCount = 0;
    int aliveBlobCount = 0;
    int totalJournalCount = 0;
    int aliveJournalCount = 0;

    YT_PROFILE_TIMING("/chunk_server/requisition_update_time") {
        ClearChunkRequisitionCache();
        doUpdateChunkRequisition(
            BlobRequisitionUpdateScanner_,
            &totalBlobCount,
            &aliveBlobCount,
            GetDynamicConfig()->MaxBlobChunksPerRequisitionUpdate,
            GetDynamicConfig()->MaxTimePerBlobChunkRequisitionUpdate);
        doUpdateChunkRequisition(
            JournalRequisitionUpdateScanner_,
            &totalJournalCount,
            &aliveJournalCount,
            GetDynamicConfig()->MaxJournalChunksPerRequisitionUpdate,
            GetDynamicConfig()->MaxTimePerJournalChunkRequisitionUpdate);
    }

    FillChunkRequisitionDict(&request, TmpRequisitionRegistry_);

    YT_TLOG_DEBUG("Chunk requisition update iteration completed")
        .With("TotalBlobCount", totalBlobCount)
        .With("AliveBlobCount", aliveBlobCount)
        .With("TotalJournalCount", totalJournalCount)
        .With("AliveJournalCount", aliveJournalCount)
        .With("UpdateCount", request.updates_size());

    if (request.updates_size() > 0) {
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        auto mutation = chunkManager->CreateUpdateChunkRequisitionMutation(request);
        mutation->SetAllowLeaderForwarding(true);
        auto rspOrError = WaitFor(mutation->CommitAndLog(Logger()));
        if (!rspOrError.IsOK()) {
            YT_TLOG_WARNING("Failed to update chunk requisition; Scheduling global scan")
                .With(rspOrError);
            ScheduleGlobalRequisitionUpdate();
        }
    }
}

void TChunkReplicator::ComputeChunkRequisitionUpdate(TChunk* chunk, TReqUpdateChunkRequisition* request)
{
    auto oldGlobalRequisitionIndex = chunk->GetLocalRequisitionIndex();
    auto newRequisition = ComputeChunkRequisition(chunk);
    auto* globalRegistry = GetChunkRequisitionRegistry();
    auto newGlobalRequisitionIndex = globalRegistry->Find(newRequisition);
    if (!newGlobalRequisitionIndex || *newGlobalRequisitionIndex != oldGlobalRequisitionIndex) {
        auto* update = request->add_updates();
        ToProto(update->mutable_chunk_id(), chunk->GetId());
        // Don't mix up true (global) and temporary (ephemeral) requisition indexes.
        auto newTmpRequisitionIndex = TmpRequisitionRegistry_.GetOrCreateIndex(newRequisition);
        update->set_chunk_requisition_index(newTmpRequisitionIndex);
    }
}

TChunkRequisition TChunkReplicator::ComputeChunkRequisition(const TChunk* chunk)
{
    if (CanServeRequisitionFromCache(chunk)) {
        return GetRequisitionFromCache(chunk);
    }

    auto found = false;
    TChunkRequisition requisition;

    // Unique number used to distinguish already visited chunk lists.
    auto mark = TChunkList::GenerateVisitMark();

    // BFS queue.
    TCompactQueue<TChunkTree*, 64> queue;

    auto enqueue = [&] (TChunkTree* chunkTree) {
        if (chunkTree->IsChunkList()) {
            auto* chunkList = chunkTree->AsChunkList();
            if (chunkList->GetVisitMark() == mark) {
                return;
            }
            chunkList->SetVisitMark(mark);
        }
        queue.Push(chunkTree);
    };

    auto enqueueAdjusted = [&] (TChunkTree* chunkTree) {
        // Skip chunk lists that have a single parent and no trunk owning nodes.
        while (true) {
            if (!chunkTree->IsChunkList()) {
                enqueue(chunkTree);
                return;
            }
            auto* chunkList = chunkTree->AsChunkList();

            if (!chunkList->TrunkOwningNodes().empty()) {
                enqueue(chunkTree);
                return;
            }

            auto parents = chunkList->Parents();
            auto parentCount = parents.Size();
            if (parentCount == 0) {
                return;
            }
            if (parentCount > 1) {
                enqueue(chunkTree);
                return;
            }
            chunkTree = *parents.begin();
        }
    };

    auto enqueueParents = [&] (const auto& parents) {
        for (auto parent : parents) {
            enqueueAdjusted(parent);
        }
    };

    // Put seeds into the queue.
    for (auto [parent, cardinality] : chunk->Parents()) {
        enqueueAdjusted(parent);
    }

    const auto isHunkChunk = chunk->GetChunkType() == EChunkType::Hunk;
    const auto isJournalChunk = chunk->GetChunkType() == EChunkType::Journal;

    // The main BFS loop.
    while (!queue.Empty()) {
        auto* chunkTree = queue.Pop();
        switch (chunkTree->GetType()) {
            case EObjectType::ChunkView: {
                enqueueParents(chunkTree->AsChunkView()->Parents());
                break;
            }

            case EObjectType::ChunkList: {
                auto* chunkList = chunkTree->AsChunkList();
                // Examine owners, if any.
                for (auto owningNode : chunkList->TrunkOwningNodes()) {
                    found = true;
                    auto isHunkChunkList = owningNode->GetHunkChunkList() == chunkList;

                    YT_TLOG_ALERT_IF(isHunkChunk && !isHunkChunkList, "Encountered a hunk chunk in non-hunk chunk list tree")
                        .With("NodeId", owningNode->GetId())
                        .With("ChunkId", chunk->GetId());
                    YT_TLOG_ALERT_IF(isHunkChunkList && !(isHunkChunk || isJournalChunk), "Encountered chunk of a wrong type in hunk chunk list tree")
                        .With("NodeId", owningNode->GetId())
                        .With("ChunkId", chunk->GetId())
                        .With("ChunkType", chunk->GetChunkType());

                    if (auto* account = owningNode->Account().Get()) {
                        const auto& replication = isHunkChunkList &&
                            GetDynamicConfig()->UseHunkSpecificMediaForRequisitionUpdates
                            ? owningNode->EffectiveHunkReplication()
                            : owningNode->Replication();
                        requisition.AggregateWith(replication, account, /*committed*/ true);
                    }
                }
                // Proceed to parents.
                enqueueParents(chunkList->Parents());
                break;
            }

            default:
                YT_TLOG_ALERT("Found unexpected chunk ancestor type while computing chunk requisition")
                    .With("ChunkId", chunk->GetId())
                    .With("ChunkTreeId", chunkTree->GetId())
                    .With("ChunkTreeType", chunkTree->GetType());
        }
    }

    // Set RF=1 for erasure chunks and offshore media.
    requisition.CorrectReplicationFactor(Bootstrap_->GetChunkManager(), chunk->IsErasure());

    if (!found || !requisition.ToReplication().IsValid()) {
        // Chunk that *are* linked to a trunk owner yet still somehow end up
        // having an invalid requisition mean there's a bug.
        YT_TLOG_ALERT_IF(found, "Invalid requisition computed for a chunk")
            .With("ChunkId", chunk->GetId())
            .With("ChunkType", chunk->GetChunkType())
            .With("UseHunkSpecificMediaForRequisitionUpdates", GetDynamicConfig()->UseHunkSpecificMediaForRequisitionUpdates);

        // Chunks that *aren't* linked to any trunk owner are assigned empty
        // requisition. This doesn't mean the replicator will act upon it, though,
        // as the chunk will remember its last non-empty aggregated requisition.
        requisition = GetChunkRequisitionRegistry()->GetRequisition(EmptyChunkRequisitionIndex);
    }

    CacheRequisition(chunk, requisition);

    return requisition;
}

void TChunkReplicator::ClearChunkRequisitionCache()
{
    ChunkRequisitionCache_.LastChunkParents.clear();
    ChunkRequisitionCache_.LastChunkUpdatedRequisition = std::nullopt;
    ChunkRequisitionCache_.LastErasureChunkUpdatedRequisition = std::nullopt;
}

bool TChunkReplicator::CanServeRequisitionFromCache(const TChunk* chunk)
{
    if (chunk->IsStaged() || chunk->Parents() != ChunkRequisitionCache_.LastChunkParents) {
        return false;
    }

    return chunk->IsErasure()
        ? ChunkRequisitionCache_.LastErasureChunkUpdatedRequisition.operator bool()
        : ChunkRequisitionCache_.LastChunkUpdatedRequisition.operator bool();
}

TChunkRequisition TChunkReplicator::GetRequisitionFromCache(const TChunk* chunk)
{
    return chunk->IsErasure()
        ? *ChunkRequisitionCache_.LastErasureChunkUpdatedRequisition
        : *ChunkRequisitionCache_.LastChunkUpdatedRequisition;
}

void TChunkReplicator::CacheRequisition(const TChunk* chunk, const TChunkRequisition& requisition)
{
    if (chunk->IsStaged()) {
        return;
    }

    if (ChunkRequisitionCache_.LastChunkParents != chunk->Parents()) {
        ClearChunkRequisitionCache();
        ChunkRequisitionCache_.LastChunkParents = chunk->Parents();
    }

    if (chunk->IsErasure()) {
        ChunkRequisitionCache_.LastErasureChunkUpdatedRequisition = requisition;
    } else {
        ChunkRequisitionCache_.LastChunkUpdatedRequisition = requisition;
    }
}

void TChunkReplicator::ConfirmChunkListRequisitionTraverseFinished(
    const TEphemeralObjectPtr<TChunkList>& chunkList)
{
    auto chunkListId = chunkList->GetId();
    YT_TLOG_DEBUG("Chunk list requisition traverse finished")
        .With("ChunkListId", chunkListId);
    ChunkListIdsWithFinishedRequisitionTraverse_.push_back(chunkListId);
}

void TChunkReplicator::OnFinishedRequisitionTraverseFlush()
{
    if (!IsShardActive(ChunkListRequisitionUpdaterShardIndex)) {
        return;
    }

    if (!Bootstrap_->GetHydraFacade()->GetHydraManager()->IsActive()) {
        return;
    }

    if (ChunkListIdsWithFinishedRequisitionTraverse_.empty()) {
        return;
    }

    YT_TLOG_DEBUG("Flushing finished chunk lists requisition traverse confirmations")
        .With("Count", ChunkListIdsWithFinishedRequisitionTraverse_.size());

    TReqConfirmChunkListsRequisitionTraverseFinished request;
    ToProto(request.mutable_chunk_list_ids(), ChunkListIdsWithFinishedRequisitionTraverse_);
    ChunkListIdsWithFinishedRequisitionTraverse_.clear();

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    auto mutation = chunkManager->CreateConfirmChunkListsRequisitionTraverseFinishedMutation(request);
    mutation->SetAllowLeaderForwarding(true);
    auto rspOrError = WaitFor(mutation->CommitAndLog(Logger()));
    if (!rspOrError.IsOK()) {
        YT_TLOG_WARNING("Failed to flush finished requisition traverse")
            .With(rspOrError);
        return;
    }
}

void TChunkReplicator::AddToChunkRepairQueue(TChunkPtrWithMediumIndex chunkWithIndex, int priority)
{
    auto* chunk = chunkWithIndex.GetPtr();
    int mediumIndex = chunkWithIndex.GetMediumIndex();
    YT_VERIFY(chunk->GetRepairQueueIterator(mediumIndex, priority) == TChunkRepairQueueIterator());
    auto& chunkRepairQueue = ChunkRepairQueue(mediumIndex, priority);
    auto it = chunkRepairQueue.insert(chunkRepairQueue.end(), chunkWithIndex);
    chunk->SetRepairQueueIterator(mediumIndex, priority, it);
}

void TChunkReplicator::RemoveFromChunkRepairQueues(TChunk* chunk)
{
    if (!chunk->IsErasure()) {
        return;
    }

    // NB: When a chunk requisition (and replication) changes, there's a delay
    // before the subsequent refresh. Which means that the requisition and
    // replication/repair/etc. queues may be inconsistent. Do not rely on the
    // requisition when dealing with replicator queues!
    auto queueIterators = chunk->GetRepairQueueIterators();
    for (auto [encodedKey, repairIt] : queueIterators) {
        auto [mediumIndex, priority] = DecodeRepairQueueKey(encodedKey);

        auto& repairQueue = ChunkRepairQueue(mediumIndex, priority);
        repairQueue.erase(repairIt);
        // Just to be safe.
        chunk->SetRepairQueueIterator(mediumIndex, priority, TChunkRepairQueueIterator());
    }
}

void TChunkReplicator::TouchChunkInRepairQueues(TChunk* chunk)
{
    if (!chunk->IsErasure()) {
        return;
    }

    // NB: See RemoveFromChunkRepairQueues for the comment on why the chunk's
    // requisition should not be used here.
    for (auto [encodedKey, repairIt] : chunk->GetRepairQueueIterators()) {
        auto [mediumIndex, priority] = DecodeRepairQueueKey(encodedKey);

        auto& repairQueue = ChunkRepairQueue(mediumIndex, priority);
        repairQueue.erase(repairIt);
        TChunkPtrWithMediumIndex chunkWithIndex(chunk, mediumIndex);
        auto newRepairIt = repairQueue.insert(repairQueue.begin(), chunkWithIndex);
        chunk->SetRepairQueueIterator(mediumIndex, priority, newRepairIt);
    }
}

void TChunkReplicator::FlushEndorsementQueue()
{
    if (ChunkIdsPendingEndorsementRegistration_.empty()) {
        return;
    }

    NProto::TReqRegisterChunkEndorsements req;
    ToProto(req.mutable_chunk_ids(), ChunkIdsPendingEndorsementRegistration_);
    ChunkIdsPendingEndorsementRegistration_.clear();

    YT_TLOG_DEBUG("Scheduled chunk endorsement registration")
        .With("EndorsementCount", req.chunk_ids_size());

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    auto mutation = chunkManager->CreateRegisterChunkEndorsementsMutation(req);
    // NB: This code can be executed either on leader or follower.
    mutation->SetAllowLeaderForwarding(true);
    auto invoker = Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ChunkRefresher);
    YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger())
        .Apply(BIND([=, this, this_ = MakeStrong(this)] (const TErrorOr<TMutationResponse>& error) {
            if (!error.IsOK()) {
                YT_TLOG_WARNING("Failed to commit chunk endorsment registration mutation; scheduling global refresh")
                    .With(error);
                ScheduleGlobalChunkRefresh();
            }
        }).AsyncVia(invoker)));
}

const std::unique_ptr<TChunkReplicator::TChunkRefreshScanner>& TChunkReplicator::GetChunkRefreshScanner(TChunk* chunk) const
{
    return chunk->IsJournal() ? JournalRefreshScanner_ : BlobRefreshScanner_;
}

const std::unique_ptr<TChunkScanner>& TChunkReplicator::GetChunkRequisitionUpdateScanner(TChunk* chunk) const
{
    return chunk->IsJournal() ? JournalRequisitionUpdateScanner_ : BlobRequisitionUpdateScanner_;
}

TChunkRequisitionRegistry* TChunkReplicator::GetChunkRequisitionRegistry() const
{
    return Bootstrap_->GetChunkManager()->GetChunkRequisitionRegistry();
}

TChunkRepairQueue& TChunkReplicator::ChunkRepairQueue(int mediumIndex, int priority)
{
    return ChunkRepairQueues_[priority][mediumIndex];
}

TMediumMap<TChunkRepairQueue>& TChunkReplicator::ChunkRepairQueues(int priority)
{
    return ChunkRepairQueues_[priority];
}

TDecayingMaxMinBalancer<int, double>& TChunkReplicator::ChunkRepairQueueBalancer(int priority)
{
    return ChunkRepairQueueBalancers_[priority];
}

const TDynamicChunkManagerConfigPtr& TChunkReplicator::GetDynamicConfig() const
{
    const auto& configManager = Bootstrap_->GetConfigManager();
    return configManager->GetConfig()->ChunkManager;
}

void TChunkReplicator::OnDynamicConfigChanged(const TDynamicClusterConfigPtr& oldConfig)
{
    const auto& newConfig = GetDynamicConfig();

    if (RefreshExecutor_) {
        RefreshExecutor_->SetPeriod(newConfig->ChunkRefreshPeriod);
    }
    if (EnabledCheckExecutor_) {
        EnabledCheckExecutor_->SetPeriod(newConfig->ReplicatorEnabledCheckPeriod);
    }
    if (ScheduleChunkRequisitionUpdatesExecutor_) {
        ScheduleChunkRequisitionUpdatesExecutor_->SetPeriod(newConfig->ScheduledChunkRequisitionUpdatesFlushPeriod);
    }
    if (RequisitionUpdateExecutor_) {
        RequisitionUpdateExecutor_->SetPeriod(newConfig->ChunkRequisitionUpdatePeriod);
    }
    if (FinishedRequisitionTraverseFlushExecutor_) {
        FinishedRequisitionTraverseFlushExecutor_->SetPeriod(newConfig->FinishedChunkListsRequisitionTraverseFlushPeriod);
    }

    if (!newConfig->ConsistentReplicaPlacement->Enable &&
        oldConfig->ChunkManager->ConsistentReplicaPlacement->Enable)
    {
        InconsistentlyPlacedChunks_.clear();
    }

    if (newConfig->TemporarilyUnavailableExtraFailureDomainTolerance !=
        oldConfig->ChunkManager->TemporarilyUnavailableExtraFailureDomainTolerance)
    {
        ScheduleGlobalChunkRefresh();
    }

    auto updateToggle = [&] (bool* currentValue, bool newValue, void (TChunkReplicator::*scheduleGlobal)(), std::string what) {
        if (newValue != *currentValue) {
            *currentValue = newValue;
            YT_TLOG_INFO("Chunk replicator activity toggled")
                .With("Activity", what)
                .With("Enabled", newValue);
            if (newValue) {
                (this->*scheduleGlobal)();
            }
        }
    };
    updateToggle(
        &RefreshEnabled_,
        newConfig->EnableChunkRefresh,
        &TChunkReplicator::ScheduleGlobalChunkRefresh,
        "Chunk refresh");
    updateToggle(
        &RequisitionUpdateEnabled_,
        newConfig->EnableChunkRequisitionUpdate,
        &TChunkReplicator::ScheduleGlobalRequisitionUpdate,
        "Chunk requisition update");

    SequoiaChunkRefresher_->AdjustRefresherState();
}

bool TChunkReplicator::UsePullReplication(TChunk* chunk) const
{
    return chunk->HasConsistentReplicaPlacementHash() &&
        GetDynamicConfig()->ConsistentReplicaPlacement->Enable &&
        GetDynamicConfig()->ConsistentReplicaPlacement->EnablePullReplication;
}

void TChunkReplicator::StartRefreshes(int shardIndex)
{
    const auto& chunkManager = Bootstrap_->GetChunkManager();
    BlobRefreshScanner_->Start(chunkManager->GetGlobalBlobChunkScanDescriptor(shardIndex));
    JournalRefreshScanner_->Start(chunkManager->GetGlobalJournalChunkScanDescriptor(shardIndex));

    YT_TLOG_INFO("Chunk refreshes started")
        .With("ShardIndex", shardIndex);
}

void TChunkReplicator::StopRefreshes(int shardIndex)
{
    BlobRefreshScanner_->Stop(shardIndex);
    JournalRefreshScanner_->Stop(shardIndex);

    auto clearChunkSetShard = [&] (TShardedChunkSet& set) {
        THashSet<TChunk*> shard;
        std::swap(set.MutableShard(shardIndex), shard);

        // Shard may be heavy, so we offload its destruction into
        // separate thread.
        NRpc::TDispatcher::Get()->GetHeavyInvoker()->Invoke(
            BIND([shard = std::move(shard)] { }));
    };
    clearChunkSetShard(LostChunks_);
    clearChunkSetShard(LostVitalChunks_);
    clearChunkSetShard(DataMissingChunks_);
    clearChunkSetShard(ParityMissingChunks_);
    clearChunkSetShard(PrecariousChunks_);
    clearChunkSetShard(PrecariousVitalChunks_);
    clearChunkSetShard(UnderreplicatedChunks_);
    clearChunkSetShard(OverreplicatedChunks_);
    clearChunkSetShard(UnexpectedOverreplicatedChunks_);
    clearChunkSetShard(TemporarilyUnavailableChunks_);
    clearChunkSetShard(QuorumMissingChunks_);
    clearChunkSetShard(UnsafelyPlacedChunks_);
    clearChunkSetShard(InconsistentlyPlacedChunks_);

    // |OldestPartMissingChunks| should be ordered, so we use std::set
    // instead of sharded set for it. However this set is always small,
    // so O(n log n) time for shard removal is OK.
    TOldestPartMissingChunkSet newOldestPartMissingChunks;
    for (auto* chunk : OldestPartMissingChunks_) {
        if (chunk->GetShardIndex() != shardIndex) {
            newOldestPartMissingChunks.insert(chunk);
        }
    }
    OldestPartMissingChunks_ = std::move(newOldestPartMissingChunks);

    YT_TLOG_INFO("Chunk refreshes stopped")
        .With("ShardIndex", shardIndex);
}

void TChunkReplicator::StartRequisitionUpdates(int shardIndex)
{
    const auto& chunkManager = Bootstrap_->GetChunkManager();
    BlobRequisitionUpdateScanner_->Start(chunkManager->GetGlobalBlobChunkScanDescriptor(shardIndex));
    JournalRequisitionUpdateScanner_->Start(chunkManager->GetGlobalJournalChunkScanDescriptor(shardIndex));

    //! We intentionally apply chunk lists incumbency logic here, mixing it with chunks,
    //! as placing it elsewhere would require major code changes with little payoff.
    if (shardIndex == ChunkListRequisitionUpdaterShardIndex) {
        chunkManager->RescheduleChunkListRequisitionTraversals();
    }

    YT_TLOG_INFO("Chunk requisition updates started")
        .With("ShardIndex", shardIndex);
}

void TChunkReplicator::StopRequisitionUpdates(int shardIndex)
{
    BlobRequisitionUpdateScanner_->Stop(shardIndex);
    JournalRequisitionUpdateScanner_->Stop(shardIndex);

    YT_TLOG_INFO("Chunk requisition updates stopped")
        .With("ShardIndex", shardIndex);
}

bool TChunkReplicator::ComputeReplicatorEnablement() const
{
    if (!GetDynamicConfig()->EnableChunkReplicator) {
        if (!ReplicatorEnabled_ || *ReplicatorEnabled_) {
            YT_TLOG_INFO("Chunk replicator disabled");
        }
        return false;
    }

    const auto& nodeTracker = Bootstrap_->GetNodeTracker();
    int needOnline = GetDynamicConfig()->SafeOnlineNodeCount;
    int gotOnline = nodeTracker->GetOnlineNodeCount();
    if (gotOnline < needOnline) {
        if (!ReplicatorEnabled_ || *ReplicatorEnabled_) {
            YT_TLOG_INFO("Chunk replicator disabled: too few online nodes")
                .With("NeededOnlineNodeCount", needOnline)
                .With("OnlineNodeCount", gotOnline);
        }
        return false;
    }

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    const auto& statistics = multicellManager->GetClusterStatistics();
    int gotChunkCount = statistics.chunk_count();
    int gotLostChunkCount = statistics.lost_vital_chunk_count();
    int needLostChunkCount = GetDynamicConfig()->SafeLostChunkCount;
    if (gotChunkCount > 0) {
        double needFraction = GetDynamicConfig()->SafeLostChunkFraction;
        double gotFraction = static_cast<double>(gotLostChunkCount) / gotChunkCount;
        if (gotFraction > needFraction) {
            if (!ReplicatorEnabled_ || *ReplicatorEnabled_) {
                YT_TLOG_INFO("Chunk replicator disabled: lost chunk fraction is too high")
                    .With("MaxLostChunkFraction", needFraction)
                    .With("LostChunkFraction", gotFraction);
            }
            return false;
        }
    }

    if (gotLostChunkCount > needLostChunkCount) {
        if (!ReplicatorEnabled_ || *ReplicatorEnabled_) {
            YT_TLOG_INFO("Chunk replicator disabled: absolute number of lost chunks is too high")
                .With("MaxLostChunkCount", needLostChunkCount)
                .With("LostChunkCount", gotLostChunkCount);
        }
        return false;
    }

    if (!ReplicatorEnabled_ || !*ReplicatorEnabled_) {
        YT_TLOG_INFO("Chunk replicator enabled");
    }
    return true;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
