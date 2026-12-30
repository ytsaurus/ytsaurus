#include "chunk_manager.h"

#include "chunk.h"
#include "chunk_autotomizer.h"
#include "chunk_creation_time_histogram_builder.h"
#include "chunk_list.h"
#include "chunk_list_type_handler.h"
#include "chunk_location.h"
#include "chunk_merger.h"
#include "chunk_owner_base.h"
#include "chunk_placement.h"
#include "chunk_reincarnator.h"
#include "chunk_replica_fetcher.h"
#include "chunk_replicator.h"
#include "chunk_placement.h"
#include "chunk_prolongator.h"
#include "chunk_type_handler.h"
#include "chunk_sealer.h"
#include "chunk_tree_balancer.h"
#include "chunk_tree_traverser.h"
#include "chunk_type_handler.h"
#include "chunk_view.h"
#include "chunk_view_type_handler.h"
#include "config.h"
#include "consistent_chunk_placement.h"
#include "data_node_tracker.h"
#include "domestic_medium.h"
#include "domestic_medium_type_handler.h"
#include "dynamic_store.h"
#include "dynamic_store_type_handler.h"
#include "helpers.h"
#include "job.h"
#include "job_controller.h"
#include "job_registry.h"
#include "master_cell_chunk_statistics_collector.h"
#include "private.h"
#include "s3_medium.h"
#include "s3_medium_type_handler.h"
#include "sequoia_chunk_refresher.h"
#include "sequoia_replicas_modifier.h"
#include "used_medium_index_set.h"

#include <yt/yt/server/master/cell_master/alert_manager.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/table_server/table_manager.h>
#include <yt/yt/server/master/table_server/table_node.h>

#include <yt/yt/server/master/cell_master/proto/multicell_node_statistics.pb.h>

#include <yt/yt/server/master/chunk_server/proto/chunk_manager.pb.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>
#include <yt/yt/server/master/cypress_server/helpers.h>

#include <yt/yt/server/master/incumbent_server/incumbent_manager.h>

#include <yt/yt/server/lib/hive/helpers.h>

#include <yt/yt/server/lib/hydra/composite_automaton.h>
#include <yt/yt/server/lib/hydra/entity_map.h>

#include <yt/yt/server/master/node_tracker_server/config.h>
#include <yt/yt/server/master/node_tracker_server/node_directory_builder.h>
#include <yt/yt/server/master/node_tracker_server/node_tracker.h>
#include <yt/yt/server/master/node_tracker_server/rack.h>

#include <yt/yt/server/master/object_server/helpers.h>
#include <yt/yt/server/master/object_server/object_manager.h>
#include <yt/yt/server/master/object_server/type_handler_detail.h>

#include <yt/yt/server/master/security_server/account.h>
#include <yt/yt/server/master/security_server/group.h>
#include <yt/yt/server/master/security_server/security_manager.h>

#include <yt/yt/server/master/sequoia_server/config.h>

#include <yt/yt/server/master/tablet_server/tablet.h>
#include <yt/yt/server/master/tablet_server/tablet_manager.h>
#include <yt/yt/server/master/tablet_server/tablet_owner_base.h>

#include <yt/yt/server/master/transaction_server/transaction.h>
#include <yt/yt/server/master/transaction_server/transaction_manager.h>

#include <yt/yt/server/master/journal_server/journal_manager.h>
#include <yt/yt/server/master/journal_server/journal_node.h>

#include <yt/yt/server/lib/chunk_server/helpers.h>
#include <yt/yt/server/lib/chunk_server/job_tracker_service_proxy.h>

#include <yt/yt/server/lib/transaction_supervisor/transaction_supervisor.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/data_node_tracker_client/location_directory.h>

#include <yt/yt/ytlib/data_node_tracker_client/proto/data_node_tracker_service.pb.h>

#include <yt/yt/ytlib/node_tracker_client/channel.h>
#include <yt/yt/ytlib/node_tracker_client/helpers.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>
#include <yt/yt/ytlib/chunk_client/session_id.h>

#include <yt/yt/ytlib/chunk_client/proto/chunk_service.pb.h>

#include <yt/yt/ytlib/journal_client/helpers.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/sequoia_client/client.h>
#include <yt/yt/ytlib/sequoia_client/helpers.h>
#include <yt/yt/ytlib/sequoia_client/table_descriptor.h>
#include <yt/yt/ytlib/sequoia_client/transaction.h>

#include <yt/yt/ytlib/sequoia_client/records/chunk_refresh_queue.record.h>
#include <yt/yt/ytlib/sequoia_client/records/chunk_replicas.record.h>
#include <yt/yt/ytlib/sequoia_client/records/location_replicas.record.h>
#include <yt/yt/ytlib/sequoia_client/records/unapproved_chunk_replicas.record.h>

#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/hunks.h>

#include <yt/yt/ytlib/tablet_client/helpers.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/chunk_client/chunk_replica.h>
#include <yt/yt/client/chunk_client/data_statistics.h>

#include <yt/yt/client/query_client/query_builder.h>

#include <yt/yt/client/job_tracker_client/helpers.h>

#include <yt/yt/client/tablet_client/public.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <yt/yt/library/profiling/simple_sensor_impl.h>

#include <yt/yt/core/concurrency/fair_share_action_queue.h>
#include <yt/yt/core/concurrency/parallel_runner.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/compression/codec.h>

#include <yt/yt/core/rpc/dispatcher.h>
#include <yt/yt/core/rpc/retrying_channel.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/yson/string.h>

#include <library/cpp/iterator/zip.h>

#include <util/generic/cast.h>

#include <util/random/random.h>

namespace NYT::NChunkServer {

using namespace NConcurrency;
using namespace NProfiling;
using namespace NRpc;
using namespace NHydra;
using namespace NNodeTrackerServer;
using namespace NIncumbentClient;
using namespace NTransactionServer;
using namespace NObjectServer;
using namespace NObjectClient;
using namespace NObjectClient::NProto;
using namespace NYson;
using namespace NYTree;
using namespace NCellMaster;
using namespace NCypressServer;
using namespace NSecurityServer;
using namespace NChunkClient;
using namespace NChunkClient::NProto;
using namespace NDataNodeTrackerClient::NProto;
using namespace NNodeTrackerClient;
using namespace NNodeTrackerClient::NProto;
using namespace NJournalClient;
using namespace NJournalServer;
using namespace NSequoiaClient;
using namespace NSequoiaServer;
using namespace NTableClient;
using namespace NTableServer;
using namespace NTabletClient;
using namespace NTabletServer;
using namespace NTransactionSupervisor;
using namespace NQueryClient;
using namespace NApi;

using NChunkClient::TSessionId;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ChunkServerLogger;

////////////////////////////////////////////////////////////////////////////////

struct TChunkToLinkedListNode
{
    auto operator()(TChunk* chunk) const
    {
        return &chunk->GetDynamicData()->LinkedListNode;
    }
};

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EChunkReplicaEventType,
    ((Add)      (0))
    ((Remove)   (1))
);

////////////////////////////////////////////////////////////////////////////////

class TChunkTreeBalancerCallbacks
    : public IChunkTreeBalancerCallbacks
{
public:
    explicit TChunkTreeBalancerCallbacks(TBootstrap* bootstrap)
        : Bootstrap_(bootstrap)
    { }

    const TDynamicChunkTreeBalancerConfigPtr& GetConfig() const override
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->ChunkManager->ChunkTreeBalancer;
    }

    void RefObject(TObject* object) override
    {
        Bootstrap_->GetObjectManager()->RefObject(object);
    }

    void UnrefObject(TObject* object) override
    {
        Bootstrap_->GetObjectManager()->UnrefObject(object);
    }

    void FlushObjectUnrefs() override
    {
        NObjectServer::FlushObjectUnrefs();
    }

    int GetObjectRefCounter(TObject* object) override
    {
        return object->GetObjectRefCounter();
    }

    void ScheduleRequisitionUpdate(TChunkTree* chunkTree) override
    {
        Bootstrap_->GetChunkManager()->ScheduleChunkRequisitionUpdate(chunkTree);
    }

    TChunkList* CreateChunkList() override
    {
        return Bootstrap_->GetChunkManager()->CreateChunkList(EChunkListKind::Static);
    }

    void ClearChunkList(TChunkList* chunkList) override
    {
        Bootstrap_->GetChunkManager()->ClearChunkList(chunkList);
    }

    void AttachToChunkList(
        TChunkList* chunkList,
        TRange<TChunkTreeRawPtr> children) override
    {
        Bootstrap_->GetChunkManager()->AttachToChunkList(chunkList, children);
    }

private:
    TBootstrap* const Bootstrap_;
};

////////////////////////////////////////////////////////////////////////////////

class TJobSchedulingContext
    : public IJobSchedulingContext
{
public:
    TJobSchedulingContext(
        TBootstrap* bootstrap,
        TNode* node,
        NNodeTrackerClient::NProto::TNodeResources* nodeResourceUsage,
        NNodeTrackerClient::NProto::TNodeResources* nodeResourceLimits,
        IJobRegistryPtr jobRegistry)
        : Bootstrap_(bootstrap)
        , NodeResourceUsage_(nodeResourceUsage)
        , NodeResourceLimits_(nodeResourceLimits)
        , Node_(node)
        , JobRegistry_(std::move(jobRegistry))
    { }

    TNode* GetNode() const override
    {
        return Node_.Get();
    }

    const NNodeTrackerClient::NProto::TNodeResources& GetNodeResourceUsage() const override
    {
        return *NodeResourceUsage_;
    }

    const NNodeTrackerClient::NProto::TNodeResources& GetNodeResourceLimits() const override
    {
        return *NodeResourceLimits_;
    }

    NChunkServer::TJobId GenerateJobId() const override
    {
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        return chunkManager->GenerateJobId();
    }

    void ScheduleJob(const TJobPtr& job) override
    {
        JobRegistry_->RegisterJob(job);

        *NodeResourceUsage_ += job->ResourceUsage();

        ScheduledJobs_.push_back(job);
    }

    const std::vector<TJobPtr>& GetScheduledJobs() const
    {
        return ScheduledJobs_;
    }

    const IJobRegistryPtr& GetJobRegistry() const override
    {
        return JobRegistry_;
    }

private:
    TBootstrap* const Bootstrap_;

    NNodeTrackerClient::NProto::TNodeResources* const NodeResourceUsage_;
    NNodeTrackerClient::NProto::TNodeResources* const NodeResourceLimits_;

    const TEphemeralObjectPtr<TNode> Node_;
    const IJobRegistryPtr JobRegistry_;

    std::vector<TJobPtr> ScheduledJobs_;
};

////////////////////////////////////////////////////////////////////////////////

class TJobControllerCallbacks
    : public IJobControllerCallbacks
{
public:
    void AbortJob(const TJobPtr& job) override
    {
        JobsToAbort_.push_back(job);
    }

    const std::vector<TJobPtr>& GetJobsToAbort() const
    {
        return JobsToAbort_;
    }

private:
    std::vector<TJobPtr> JobsToAbort_;
};

////////////////////////////////////////////////////////////////////////////////

class TChunkManager
    : public IChunkManager
    , public TMasterAutomatonPart
{
public:
    explicit TChunkManager(TBootstrap* bootstrap)
        : TMasterAutomatonPart(bootstrap, EAutomatonThreadQueue::ChunkManager)
        , Config_(Bootstrap_->GetConfig()->ChunkManager)
        , ChunkTreeBalancer_(New<TChunkTreeBalancerCallbacks>(Bootstrap_))
        , ConsistentChunkPlacement_(New<TConsistentChunkPlacement>(
            Bootstrap_,
            DefaultConsistentReplicaPlacementReplicasPerChunk))
        , ChunkPlacement_(New<TChunkPlacement>(
            Bootstrap_,
            ConsistentChunkPlacement_))
        , JobRegistry_(CreateJobRegistry(Bootstrap_))
        , ChunkReplicator_(
            New<TChunkReplicator>(
                Config_,
                Bootstrap_,
                ChunkPlacement_,
                JobRegistry_))
        , ChunkSealer_(CreateChunkSealer(Bootstrap_))
        , ChunkAutotomizer_(CreateChunkAutotomizer(Bootstrap_))
        , ChunkMerger_(New<TChunkMerger>(Bootstrap_))
        , ChunkReincarnator_(CreateChunkReincarnator(Bootstrap_))
        , ChunkReplicaFetcher_(CreateChunkReplicaFetcher(Bootstrap_))
        , MasterCellChunkStatisticsCollector_(
            CreateMasterCellChunkStatisticsCollector(
                Bootstrap_,
                {CreateChunkCreationTimeHistogramBuilder(bootstrap)}))
        , MediumMap_(TEntityMapTypeTraits<TMedium>(Bootstrap_))
    {
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraConfirmChunkListsRequisitionTraverseFinished, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraRescheduleChunkListRequisitionTraversals, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraUpdateChunkRequisition, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraRegisterChunkEndorsements, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraScheduleChunkRequisitionUpdates, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraExportChunks, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraImportChunks, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraExecuteBatch, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraCreateChunk, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraConfirmChunk, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraSealChunk, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraScheduleChunkSeal, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraCreateChunkLists, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraAttachChunkTrees, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraDetachChunkTrees, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraUnstageChunkTree, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraUnstageChunkTrees, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraUnstageExpiredChunks, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraRedistributeConsistentReplicaPlacementTokens, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraTopUpSequoiaChunkPurgatory, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraScheduleMultipleChunkSeals, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraTrimChunkProlongationQueue, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChunkManager::HydraAddOffshoreReplicas, Unretained(this)));

        RegisterLoader(
            "ChunkManager.Keys",
            BIND_NO_PROPAGATE(&TChunkManager::LoadKeys, Unretained(this)));
        RegisterLoader(
            "ChunkManager.Values",
            BIND_NO_PROPAGATE(&TChunkManager::LoadValues, Unretained(this)));

        RegisterSaver(
            ESyncSerializationPriority::Keys,
            "ChunkManager.Keys",
            BIND_NO_PROPAGATE(&TChunkManager::SaveKeys, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "ChunkManager.Values",
            BIND_NO_PROPAGATE(&TChunkManager::SaveValues, Unretained(this)));

        auto primaryCellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
        DefaultStoreMediumId_ = MakeWellKnownId(EObjectType::DomesticMedium, primaryCellTag, 0xffffffffffffffff);

        JobController_->RegisterJobController(EJobType::ReplicateChunk, ChunkReplicator_);
        JobController_->RegisterJobController(EJobType::RemoveChunk, ChunkReplicator_);
        JobController_->RegisterJobController(EJobType::RepairChunk, ChunkReplicator_);
        JobController_->RegisterJobController(EJobType::SealChunk, ChunkSealer_);
        JobController_->RegisterJobController(EJobType::MergeChunks, ChunkMerger_);
        JobController_->RegisterJobController(EJobType::AutotomizeChunk, ChunkAutotomizer_);
        JobController_->RegisterJobController(EJobType::ReincarnateChunk, ChunkReincarnator_);

        const auto& hydraFacade = Bootstrap_->GetHydraFacade();
        Y_UNUSED(hydraFacade);
        YT_ASSERT_INVOKER_THREAD_AFFINITY(hydraFacade->GetAutomatonInvoker(EAutomatonThreadQueue::Default), AutomatonThread);
    }

    void Initialize() override
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();

        for (auto type : TEnumTraits<EObjectType>::GetDomainValues()) {
            if (IsChunkType(type)) {
                objectManager->RegisterHandler(CreateChunkTypeHandler(Bootstrap_, type));
            }
        }

        objectManager->RegisterHandler(CreateChunkViewTypeHandler(Bootstrap_));
        objectManager->RegisterHandler(CreateDynamicStoreTypeHandler(Bootstrap_, EObjectType::SortedDynamicTabletStore));
        objectManager->RegisterHandler(CreateDynamicStoreTypeHandler(Bootstrap_, EObjectType::OrderedDynamicTabletStore));
        objectManager->RegisterHandler(CreateChunkListTypeHandler(Bootstrap_));
        objectManager->RegisterHandler(CreateDomesticMediumTypeHandler(Bootstrap_));
        objectManager->RegisterHandler(CreateS3MediumTypeHandler(Bootstrap_));

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        nodeTracker->SubscribeNodeRegistered(BIND_NO_PROPAGATE(&TChunkManager::OnNodeRegistered, MakeWeak(this)));
        nodeTracker->SubscribeNodeOnline(BIND_NO_PROPAGATE(&TChunkManager::OnNodeOnline, MakeWeak(this)));
        nodeTracker->SubscribeNodeUnregistered(BIND_NO_PROPAGATE(&TChunkManager::OnNodeUnregistered, MakeWeak(this)));
        nodeTracker->SubscribeNodeRestarted(BIND_NO_PROPAGATE(&TChunkManager::OnNodeRestarted, MakeWeak(this)));
        nodeTracker->SubscribeNodeHostChanged(BIND_NO_PROPAGATE(&TChunkManager::OnNodeHostChanged, MakeWeak(this)));
        nodeTracker->SubscribeNodeRackChanged(BIND_NO_PROPAGATE(&TChunkManager::OnNodeRackChanged, MakeWeak(this)));
        nodeTracker->SubscribeNodeDataCenterChanged(BIND_NO_PROPAGATE(&TChunkManager::OnNodeDataCenterChanged, MakeWeak(this)));
        nodeTracker->SubscribeNodeDecommissionChanged(BIND_NO_PROPAGATE(&TChunkManager::OnNodeDecommissionChanged, MakeWeak(this)));
        nodeTracker->SubscribeNodeDisableWriteSessionsChanged(BIND_NO_PROPAGATE(&TChunkManager::OnNodeDisableWriteSessionsChanged, MakeWeak(this)));
        nodeTracker->SubscribeNodePendingRestartChanged(BIND_NO_PROPAGATE(&TChunkManager::OnNodePendingRestartChanged, MakeWeak(this)));

        nodeTracker->SubscribeDataCenterCreated(BIND_NO_PROPAGATE(&TChunkManager::OnDataCenterChanged, MakeWeak(this)));
        nodeTracker->SubscribeDataCenterRenamed(BIND_NO_PROPAGATE(&TChunkManager::OnDataCenterChanged, MakeWeak(this)));
        nodeTracker->SubscribeDataCenterDestroyed(BIND_NO_PROPAGATE(&TChunkManager::OnDataCenterChanged, MakeWeak(this)));

        const auto& alertManager = Bootstrap_->GetAlertManager();
        alertManager->RegisterAlertSource(BIND_NO_PROPAGATE(&TChunkManager::GetAlerts, MakeStrong(this)));

        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TChunkManager::OnDynamicConfigChanged, MakeWeak(this)));

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->RegisterTransactionActionHandlers<TReqModifyReplicas>({
            .Prepare = BIND_NO_PROPAGATE(&TChunkManager::HydraPrepareModifyReplicas, Unretained(this)),
        });
        transactionManager->RegisterTransactionActionHandlers<TReqModifyReplicasBatch>({
            .Prepare = BIND_NO_PROPAGATE(&TChunkManager::HydraPrepareModifyReplicasBatch, Unretained(this)),
        });
        transactionManager->RegisterTransactionActionHandlers<TReqConfirmChunk>({
            .Prepare = BIND_NO_PROPAGATE(&TChunkManager::HydraPrepareConfirmChunk, Unretained(this)),
        });
        transactionManager->RegisterTransactionActionHandlers<NProto::TReqRemoveDeadSequoiaChunkReplicas>({
            .Prepare = BIND_NO_PROPAGATE(&TChunkManager::HydraRemoveDeadSequoiaChunkReplicas, Unretained(this)),
        });
        transactionManager->RegisterTransactionActionHandlers<NProto::TReqConfirmMultipleChunks>({
            .Prepare = BIND_NO_PROPAGATE(&TChunkManager::HydraPrepareConfirmMultipleChunks, Unretained(this)),
        });

        // This is needed for validation only. Remove once replicas are stable.
        transactionManager->RegisterTransactionActionHandlers<NProto::TReqPromoteLastCommitTimestamp>({
            .Commit = BIND_NO_PROPAGATE(&TChunkManager::HydraPromoteLastCommitTimestamp, Unretained(this)),
        });

        BufferedProducer_ = New<TBufferedProducer>();
        ChunkServerProfiler()
            .WithDefaultDisabled()
            .WithProducerRemoveSupport()
            .WithTag("cell_tag", ToString(Bootstrap_->GetMulticellManager()->GetCellTag()))
            .AddProducer("", BufferedProducer_);

        // This is a temporary measure to make sure solomon quota is at least somewhat stabilized.
        // The plan was to move these metrics into a separate shard. See original PR for details.
        DetailedBufferedProducer_ = New<TBufferedProducer>();
        ChunkServerProfiler()
            .WithDefaultDisabled()
            .WithProducerRemoveSupport()
            .WithSparse()
            .WithTag("cell_tag", ToString(Bootstrap_->GetMulticellManager()->GetCellTag()))
            .AddProducer("", DetailedBufferedProducer_);

        // NB: most ESequoiaTransactionType do not deal with replicas at all, hence WithDefaultDisabled.
        auto sequoiaReplicaModificationProfiler = ChunkServerProfiler()
            .WithPrefix("/sequoia_replica_modification")
            .WithDefaultDisabled()
            .WithTag("cell_tag", ToString(Bootstrap_->GetMulticellManager()->GetCellTag()));
        for (auto sequoiaTransactionType : TEnumTraits<ESequoiaTransactionType>::GetDomainValues()) {
            auto& profile = SequoiaReplicaModificationProfiles_[sequoiaTransactionType];

            auto typeSpecificProfiler = sequoiaReplicaModificationProfiler
                .WithTag("sequoia_transaction_type", Format("%lv", sequoiaTransactionType));
            profile.StartedCount = typeSpecificProfiler.Counter("/started_count");
            profile.StartedReplicaCount = typeSpecificProfiler.Counter("/started_replica_count");
            profile.SemaphoreWaitingCountGauge = typeSpecificProfiler.Gauge("/semaphore_waiting_count");
            profile.SemaphoreWaitingReplicaCountGauge = typeSpecificProfiler.Gauge("/semaphore_waiting_replica_count");
            profile.FinishedSuccessfullyCount = typeSpecificProfiler.Counter("/finished_successfully_count");
            profile.FinishedSuccessfullyReplicaCount = typeSpecificProfiler.Counter("/finished_successfully_replica_count");
            profile.FinishedWithErrorCount = typeSpecificProfiler.Counter("/finished_with_error_count");
            profile.FinishedWithErrorReplicaCount = typeSpecificProfiler.Counter("/finished_with_error_replica_count");

            for (auto phase : TEnumTraits<ESequoiaReplicaModificationPhase>::GetDomainValues()) {
                auto typeAndPhaseSpecificProfiler = typeSpecificProfiler
                    .WithTag("phase", Format("%lv", phase));
                profile.PhaseTime[phase] = typeAndPhaseSpecificProfiler.Summary(
                    "/time_seconds",
                    ESummaryPolicy::Max | ESummaryPolicy::Avg);
            }
        }

        auto taggedHistogramProfiler = ChunkServerHistogramProfiler()
            .WithDefaultDisabled()
            .WithSparse()
            .WithGlobal()
            .WithTag("cell_tag", ToString(Bootstrap_->GetMulticellManager()->GetCellTag()));

        auto bucketBounds = GenerateGenericBucketBounds();

        ChunkRowCountHistogram_ = taggedHistogramProfiler
            .GaugeHistogram("/chunk_row_count_histogram", bucketBounds);
        ChunkCompressedDataSizeHistogram_ = taggedHistogramProfiler
            .GaugeHistogram("/chunk_compressed_data_size_histogram", bucketBounds);
        ChunkUncompressedDataSizeHistogram_ = taggedHistogramProfiler
            .GaugeHistogram("/chunk_uncompressed_data_size_histogram", bucketBounds);
        ChunkDataWeightHistogram_ = taggedHistogramProfiler
            .GaugeHistogram("/chunk_data_weight_histogram", bucketBounds);

        RedistributeConsistentReplicaPlacementTokensExecutor_ =
            New<TPeriodicExecutor>(
                Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::DataNodeTracker),
                BIND(&TChunkManager::OnRedistributeConsistentReplicaPlacementTokens, MakeWeak(this)));
        RedistributeConsistentReplicaPlacementTokensExecutor_->Start();

        ProfilingExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::Periodic),
            BIND(&TChunkManager::OnProfiling, MakeWeak(this)),
            TDynamicChunkManagerConfig::DefaultProfilingPeriod);
        ProfilingExecutor_->Start();

        ChunkMerger_->Initialize();
        ChunkAutotomizer_->Initialize();
        ChunkReincarnator_->Initialize();
    }

    IYPathServicePtr GetOrchidService() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return IYPathService::FromProducer(BIND(&TChunkManager::BuildOrchidYson, MakeStrong(this)))
            ->Via(Bootstrap_->GetHydraFacade()->GetGuardedAutomatonInvoker(EAutomatonThreadQueue::ChunkManager));
    }

    const IJobRegistryPtr& GetJobRegistry() const override
    {
        VerifyPersistentStateRead();

        return JobRegistry_;
    }

    const IChunkAutotomizerPtr& GetChunkAutotomizer() const override
    {
        return ChunkAutotomizer_;
    }

    const TChunkReplicatorPtr& GetChunkReplicator() const override
    {
        return ChunkReplicator_;
    }

    const IChunkReincarnatorPtr& GetChunkReincarnator() const override
    {
        return ChunkReincarnator_;
    }

    const IChunkReplicaFetcherPtr& GetChunkReplicaFetcher() const override
    {
        return ChunkReplicaFetcher_;
    }

    std::unique_ptr<TMutation> CreateUpdateChunkRequisitionMutation(const NProto::TReqUpdateChunkRequisition& request) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            request,
            &TChunkManager::HydraUpdateChunkRequisition,
            this);
    }

    std::unique_ptr<TMutation> CreateConfirmChunkListsRequisitionTraverseFinishedMutation(
        const NProto::TReqConfirmChunkListsRequisitionTraverseFinished& request) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            request,
            &TChunkManager::HydraConfirmChunkListsRequisitionTraverseFinished,
            this);
    }

    std::unique_ptr<TMutation> CreateRescheduleChunkListRequisitionTraversalsMutation(
        const NProto::TReqRescheduleChunkListRequisitionTraversals& request) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            request,
            &TChunkManager::HydraRescheduleChunkListRequisitionTraversals,
            this);
    }

    std::unique_ptr<TMutation> CreateRegisterChunkEndorsementsMutation(
        const NProto::TReqRegisterChunkEndorsements& request) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            request,
            &TChunkManager::HydraRegisterChunkEndorsements,
            this);
    }

    std::unique_ptr<TMutation> CreateScheduleChunkRequisitionUpdatesMutation(
        const NProto::TReqScheduleChunkRequisitionUpdates& request) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            request,
            &TChunkManager::HydraScheduleChunkRequisitionUpdates,
            this);
    }

    std::unique_ptr<TMutation> CreateExportChunksMutation(TCtxExportChunksPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraExportChunks,
            this);
    }

    std::unique_ptr<TMutation> CreateImportChunksMutation(TCtxImportChunksPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraImportChunks,
            this);
    }

    std::unique_ptr<TMutation> CreateExecuteBatchMutation(TCtxExecuteBatchPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraExecuteBatch,
            this);
    }

    std::unique_ptr<TMutation> CreateExecuteBatchMutation(
        TReqExecuteBatch* request,
        TRspExecuteBatch* response) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            request,
            response,
            &TChunkManager::HydraExecuteBatch,
            this);
    }

    std::unique_ptr<TMutation> CreateExecuteBatchMutation(
        TCtxExecuteBatchPtr context,
        TReqExecuteBatch* request) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            context,
            *request,
            &TChunkManager::HydraExecuteBatch,
            this);
    }

    std::unique_ptr<TMutation> CreateCreateChunkMutation(TCtxCreateChunkPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraCreateChunk,
            this);
    }

    std::unique_ptr<TMutation> CreateCreateChunkMutation(
        TCtxCreateChunkPtr context,
        NChunkClient::NProto::TReqCreateChunk* request) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            context,
            *request,
            &TChunkManager::HydraCreateChunk,
            this);
    }

    std::unique_ptr<TMutation> CreateConfirmChunkMutation(
        TReqConfirmChunk* request,
        TRspConfirmChunk* response) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            request,
            response,
            &TChunkManager::HydraConfirmChunk,
            this);
    }

    std::unique_ptr<TMutation> CreateSealChunkMutation(TCtxSealChunkPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraSealChunk,
            this);
    }

    std::unique_ptr<TMutation> CreateScheduleChunkSealMutation(TCtxScheduleChunkSealPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraScheduleChunkSeal,
            this);
    }

    std::unique_ptr<TMutation> CreateCreateChunkListsMutation(TCtxCreateChunkListsPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraCreateChunkLists,
            this);
    }

    std::unique_ptr<TMutation> CreateUnstageChunkTreeMutation(TCtxUnstageChunkTreePtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraUnstageChunkTree,
            this);
    }

    std::unique_ptr<TMutation> CreateUnstageChunkTreesMutation(TCtxUnstageChunkTreesPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraUnstageChunkTrees,
            this);
    }

    std::unique_ptr<TMutation> CreateAttachChunkTreesMutation(TCtxAttachChunkTreesPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraAttachChunkTrees,
            this);
    }

    std::unique_ptr<TMutation> CreateDetachChunkTreesMutation(TCtxDetachChunkTreesPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TChunkManager::HydraDetachChunkTrees,
            this);
    }

    std::unique_ptr<TMutation> CreateTopUpSequoiaChunkPurgatoryMutation(
        const NProto::TReqTopUpSequoiaChunkPurgatory& request) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            request,
            &TChunkManager::HydraTopUpSequoiaChunkPurgatory,
            this);
    }

    std::unique_ptr<TMutation> CreateScheduleMultipleChunkSealsMutation(
        const NProto::TReqScheduleMultipleChunkSeals& request) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            request,
            &TChunkManager::HydraScheduleMultipleChunkSeals,
            this);
    }

    TNodeList AllocateWriteTargets(
        TDomesticMedium* medium,
        TChunk* chunk,
        const TStoredChunkReplicaList& replicas,
        int desiredCount,
        int minCount,
        std::optional<int> replicationFactorOverride,
        const TNodeList* forbiddenNodes,
        const TNodeList* allocatedNodes,
        const std::optional<std::string>& preferredHostName) override
    {
        return ChunkPlacement_->AllocateWriteTargets(
            medium,
            chunk,
            replicas,
            desiredCount,
            minCount,
            replicationFactorOverride,
            forbiddenNodes,
            allocatedNodes,
            preferredHostName,
            ESessionType::User);
    }

    TNodeList AllocateWriteTargets(
        TDomesticMedium* medium,
        TDummyNbdChunk* chunk,
        const TStoredChunkReplicaList& replicas,
        int desiredCount,
        int minCount,
        std::optional<int> replicationFactorOverride,
        const TNodeList* forbiddenNodes,
        const TNodeList* allocatedNodes,
        const std::optional<std::string>& preferredHostName) override
    {
        return ChunkPlacement_->AllocateWriteTargets(
            medium,
            chunk,
            replicas,
            desiredCount,
            minCount,
            replicationFactorOverride,
            forbiddenNodes,
            allocatedNodes,
            preferredHostName,
            ESessionType::User);
    }

    TNodeList AllocateWriteTargets(
        TDomesticMedium* medium,
        TChunk* chunk,
        const TStoredChunkReplicaList& replicas,
        int replicaIndex,
        int desiredCount,
        int minCount,
        std::optional<int> replicationFactorOverride) override
    {
        return ChunkPlacement_->AllocateWriteTargets(
            medium,
            chunk,
            replicas,
            replicaIndex == GenericChunkReplicaIndex
                ? TChunkReplicaIndexList()
                : TChunkReplicaIndexList{replicaIndex},
            desiredCount,
            minCount,
            replicationFactorOverride,
            ESessionType::User);
    }

    TNodeList AllocateWriteTargets(
        TDomesticMedium* medium,
        TDummyNbdChunk* chunk,
        const TStoredChunkReplicaList& replicas,
        int replicaIndex,
        int desiredCount,
        int minCount,
        std::optional<int> replicationFactorOverride) override
    {
        return ChunkPlacement_->AllocateWriteTargets(
            medium,
            chunk,
            replicas,
            replicaIndex == GenericChunkReplicaIndex
                ? TChunkReplicaIndexList()
                : TChunkReplicaIndexList{replicaIndex},
            desiredCount,
            minCount,
            replicationFactorOverride,
            ESessionType::User);
    }

    void AddConfirmReplicas(
        TChunk* chunk,
        const TChunkReplicaWithLocationList& replicas)
    {
        YT_VERIFY(HasMutationContext());

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();

        const auto* mutationContext = GetCurrentMutationContext();
        auto mutationTimestamp = mutationContext->GetTimestamp();

        for (auto replica : replicas) {
            auto nodeId = replica.GetNodeId();

            // Offshore replicas are confirmed via OffshoreNodeId sentinel — no real node.
            if (nodeId == NNodeTrackerClient::OffshoreNodeId) {
                auto mediumIndex = replica.GetMediumIndex();
                const auto* medium = GetMediumByIndexOrThrow(mediumIndex);
                if (!medium->IsOffshore()) {
                    YT_TLOG_ALERT("Confirmed offshore replica references non-offshore medium")
                        .With("ChunkId", chunk->GetId())
                        .With("MediumName", medium->GetName())
                        .With("MediumIndex", mediumIndex);
                    continue;
                }
                TAugmentedStoredChunkReplicaPtr storedReplica(
                    const_cast<TMedium*>(medium),
                    replica.GetReplicaIndex());
                chunk->AddReplica(storedReplica, medium, /*approved*/ true);
                ScheduleChunkRefresh(chunk);
                continue;
            }

            auto* node = nodeTracker->FindNode(nodeId);
            if (!IsObjectAlive(node)) {
                YT_TLOG_DEBUG("Tried to confirm chunk at an unknown node")
                    .With("ChunkId", chunk->GetId())
                    .With("NodeId", replica.GetNodeId());
                continue;
            }

            auto* location = FindLocationOnConfirmation(chunk->GetId(), node, replica, /*failOnLocationByIndexAndUuidMismatch*/ true);
            if (!IsObjectAlive(location)) {
                // Failure has been already logged inside FindLocationOnConfirmation.
                continue;
            }

            if (!node->ReportedDataNodeHeartbeat()) {
                YT_TLOG_DEBUG("Tried to confirm chunk at node that did not report data node heartbeat yet")
                    .With("ChunkId", chunk->GetId())
                    .With("Address", node->GetDefaultAddress())
                    .With("State", node->GetLocalState());
                continue;
            }

            TChunkPtrWithReplicaIndex chunkWithReplicaIndex(chunk, replica.GetReplicaIndex());
            if (!location->HasReplica(chunkWithReplicaIndex)) {
                TChunkPtrWithReplicaInfo replicaWithState(
                    chunk,
                    replica.GetReplicaIndex(),
                    chunk->IsJournal() ? EChunkReplicaState::Active : EChunkReplicaState::Generic);

                int mediumIndex = location->GetEffectiveMediumIndex();
                const auto* medium = GetMediumByIndexOrThrow(mediumIndex);
                if (medium->IsOffshore()) {
                    YT_TLOG_ALERT("Tried to confirm chunk replica with location on offshore medium")
                        .With("ChunkId", chunk->GetId())
                        .With("MediumName", medium->GetName())
                        .With("MediumIndex", medium->GetIndex())
                        .With("MediumType", medium->GetType());
                    continue;
                }

                AddChunkReplica(
                    location,
                    medium->AsDomestic(),
                    replicaWithState,
                    EAddReplicaReason::Confirmation);

                location->AddUnapprovedReplica(chunkWithReplicaIndex, mutationTimestamp);
            }
        }
    }

    struct TConfirmChunkSuccessfulValidationResult
    {
        std::vector<TChunk*> ReferencedHunkChunks;
        std::vector<i64> ReferencedDataWeightPerChunk;
        std::vector<i64> ReferencedDataSizePerChunk;
        TMasterTableSchema* MasterTableSchema = nullptr;
    };

    TErrorOr<TConfirmChunkSuccessfulValidationResult> ValidateConfirmChunk(
        TChunk* chunk,
        const TChunkMeta& chunkMeta,
        TMasterTableSchemaId schemaId,
        bool validateChunkMeta)
    {
        auto id = chunk->GetId();
        if (chunk->IsConfirmed()) {
            YT_TLOG_DEBUG("Chunk is already confirmed")
                .With("ChunkId", id);
            // We won't need anything.
            return {};
        }

        TConfirmChunkSuccessfulValidationResult result;
        const auto& tableManager = Bootstrap_->GetTableManager();
        // TODO(h0pless): Maybe think of a better exception here.
        if (GetDynamicConfig()->EnableChunkSchemas && schemaId != NullTableSchemaId) {
            auto tableSchema = tableManager->FindMasterTableSchema(schemaId);
            if (!IsObjectAlive(tableSchema)) {
                return TError(NYTree::EErrorCode::ResolveError,
                    "No such schema %v",
                    schemaId);
            }
            result.MasterTableSchema = tableSchema;
        }

        // NB: Figure out and validate all hunk chunks we are about to reference _before_ confirming
        // the chunk and storing its meta. Otherwise, in DestroyChunk one may end up having
        // dangling references to hunk chunks.
        if (auto hunkChunkRefsExt = FindProtoExtension<NTableClient::NProto::THunkChunkRefsExt>(chunkMeta.extensions())) {
            for (const auto& protoRef : hunkChunkRefsExt->refs()) {
                auto hunkChunkId = FromProto<TChunkId>(protoRef.chunk_id());
                auto* hunkChunk = FindChunk(hunkChunkId);
                if (!IsObjectAlive(hunkChunk)) {
                    return TError("Cannot confirm chunk %v since it references an unknown hunk chunk %v",
                        id,
                        hunkChunkId);
                }
                result.ReferencedHunkChunks.push_back(hunkChunk);
                result.ReferencedDataWeightPerChunk.push_back(protoRef.total_hunk_length());
                result.ReferencedDataSizePerChunk.push_back(ComputeHunkDataSize(protoRef));
            }
        }

        if (validateChunkMeta) {
            auto error = CheckChunkMetaOnConfirmation(chunkMeta);
            if (!error.IsOK()) {
                return error;
            }
        }

        return result;
    }

    // Could have been noexcept, but @shakurov doesn't want to die.
    void ConfirmChunk(
        TChunk* chunk,
        const TChunkReplicaWithLocationList& replicas,
        const TChunkInfo& chunkInfo,
        const TChunkMeta& chunkMeta,
        const TConfirmChunkSuccessfulValidationResult& validationResult) /*noexcept*/
    {
        try {
            GuardedConfirmChunk(chunk, replicas, chunkInfo, chunkMeta, validationResult);
        } catch (const std::exception& ex) {
            YT_TLOG_ALERT("An exception during chunk confirmation was thrown")
                .With("ChunkId", chunk->GetId())
                .With(ex);
            throw; // For now.
        }
    }

    void GuardedConfirmChunk(
        TChunk* chunk,
        const TChunkReplicaWithLocationList& replicas,
        const TChunkInfo& chunkInfo,
        const TChunkMeta& chunkMeta,
        const TConfirmChunkSuccessfulValidationResult& validationResult) /*noexcept*/
    {
        auto id = chunk->GetId();
        if (chunk->IsConfirmed()) {
            YT_TLOG_DEBUG("Chunk is already confirmed")
                .With("ChunkId", id);
            return;
        }

        const auto& tableManager = Bootstrap_->GetTableManager();
        const auto& objectManager = Bootstrap_->GetObjectManager();

        YT_VERIFY(validationResult.ReferencedHunkChunks.size() == validationResult.ReferencedDataSizePerChunk.size());
        YT_VERIFY(validationResult.ReferencedDataWeightPerChunk.size() == validationResult.ReferencedDataSizePerChunk.size());

        for (int index = 0; index < std::ssize(validationResult.ReferencedHunkChunks); ++index) {
            auto* hunkChunk = validationResult.ReferencedHunkChunks[index];
            auto referencedDataWeight = validationResult.ReferencedDataWeightPerChunk[index];
            auto referencedDataSize = validationResult.ReferencedDataSizePerChunk[index];

            YT_VERIFY(IsObjectAlive(hunkChunk));

            const auto updateResourceUsage = hunkChunk->IsNative() && hunkChunk->IsDiskSizeFinal();
            if (updateResourceUsage) {
                UpdateResourceUsage(hunkChunk, -1);
            }
            AccumulateNewlyReferencedHunkStatistics(hunkChunk, referencedDataWeight, referencedDataSize);
            if (updateResourceUsage) {
                UpdateResourceUsage(hunkChunk, +1);
            }
            objectManager->RefObject(hunkChunk);
        }

        chunk->Confirm(chunkInfo, chunkMeta);

        if (validationResult.MasterTableSchema) {
            tableManager->GetOrCreateNativeMasterTableSchema(validationResult.MasterTableSchema->AsCompactTableSchema(), chunk);
        }

        UpdateChunkWeightStatisticsHistogram(chunk, /*add*/ true);

        AddConfirmReplicas(chunk, replicas);

        // NB: This is true for non-journal chunks.
        if (chunk->IsSealed()) {
            OnChunkSealed(chunk);
        }

        UpdateChunkSchemaMasterMemoryUsage(chunk, +1);
        if (!chunk->IsJournal()) {
            UpdateResourceUsage(chunk, +1);
        }

        MarkChunkRecentlyConfirmed(chunk->GetId());

        const auto& config = GetDynamicConfig();
        auto refreshDelay = config->DelayRecentlyConfirmedChunksRefresh
            ? std::make_optional(config->ReplicaApproveTimeout)
            : std::nullopt;

        ScheduleChunkRefresh(chunk, refreshDelay);

        YT_TLOG_DEBUG("Chunk confirmed")
            .With("ChunkId", chunk->GetId())
            .With("MasterReplicas", replicas)
            .With("ReferencedHunkChunkIds", MakeFormattableView(validationResult.ReferencedHunkChunks, TObjectIdFormatter()));
    }

    // Adds #chunk to its staging transaction resource usage.
    void UpdateTransactionResourceUsage(const TChunk* chunk, i64 delta)
    {
        YT_ASSERT(chunk->IsStaged());
        YT_ASSERT(chunk->IsDiskSizeFinal());

        // NB: Use just the local replication as this only makes sense for staged chunks.
        const auto& requisition = ChunkRequisitionRegistry_.GetRequisition(chunk->GetLocalRequisitionIndex());
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->UpdateTransactionResourceUsage(chunk, requisition, delta);
    }

    // Adds #chunk schemas usage to accounts resource usage.
    // As a result of this, account can become strongly referenced by schema.
    void UpdateChunkSchemaMasterMemoryUsage(const TChunk* chunk, i64 delta, const TChunkRequisition* forcedRequisition = nullptr)
    {
        const auto& requisition = forcedRequisition
            ? *forcedRequisition
            : chunk->GetAggregatedRequisition(GetChunkRequisitionRegistry());
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->UpdateChunkSchemaMasterMemoryUsage(chunk, requisition, delta);
    }

    // Adds #chunk to accounts' resource usage.
    void UpdateAccountResourceUsage(const TChunk* chunk, i64 delta, const TChunkRequisition* forcedRequisition = nullptr)
    {
        YT_ASSERT(chunk->IsDiskSizeFinal());

        const auto& requisition = forcedRequisition
            ? *forcedRequisition
            : chunk->GetAggregatedRequisition(GetChunkRequisitionRegistry());
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->UpdateResourceUsage(chunk, requisition, delta);
    }

    void UpdateResourceUsage(const TChunk* chunk, i64 delta, const TChunkRequisition* forcedRequisition = nullptr)
    {
        if (chunk->IsStaged()) {
            UpdateTransactionResourceUsage(chunk, delta);
        }
        UpdateAccountResourceUsage(chunk, delta, forcedRequisition);
    }

    void SealChunk(TChunk* chunk, const TChunkSealInfo& info) override
    {
        if (!ValidateChunkSealable(chunk)) {
            return;
        }

        for (auto [chunkTree, cardinality] : chunk->Parents()) {
            const auto* chunkList = chunkTree->AsChunkList();
            if (chunkList->GetKind() != EChunkListKind::JournalRoot) {
                continue;
            }
            const auto& children = chunkList->Children();
            int index = GetChildIndex(chunkList, chunk);
            if (index == 0) {
                continue;
            }
            const auto* leftSibling = children[index - 1]->AsChunk();
            if (!leftSibling->IsSealed()) {
                THROW_ERROR_EXCEPTION("Cannot seal chunk %v since its left silbing %v in chunk list %v is not sealed yet",
                    chunk->GetId(),
                    leftSibling->GetId(),
                    chunkList->GetId());
            }
        }

        chunk->Seal(info);
        OnChunkSealed(chunk);

        ScheduleChunkRefresh(chunk);

        for (auto [chunkTree, cardinality] : chunk->Parents()) {
            const auto* chunkList = chunkTree->AsChunkList();
            if (chunkList->GetKind() != EChunkListKind::JournalRoot) {
                continue;
            }
            const auto& children = chunkList->Children();
            int index = GetChildIndex(chunkList, chunk);
            if (index + 1 == std::ssize(children)) {
                continue;
            }
            auto* rightSibling = children[index + 1]->AsChunk();
            YT_TLOG_DEBUG("Waiting for next unsealed journal chunk to become sealed")
                .With("CurrentChunkId", chunk->GetId())
                .With("NextChunkId", rightSibling->GetId());
            ScheduleChunkSeal(rightSibling);
        }

        YT_TLOG_DEBUG("Chunk sealed")
            .With("ChunkId", chunk->GetId())
            .With(
                "FirstOverlayedRowIndex",
                info.has_first_overlayed_row_index() ? std::make_optional(info.first_overlayed_row_index()) : std::nullopt)
            .With("RowCount", info.row_count())
            .With("UncompressedDataSize", info.uncompressed_data_size())
            .With("CompressedDataSize", info.compressed_data_size());
    }


    TChunk* CreateChunk(
        TTransaction* transaction,
        TChunkList* chunkList,
        NObjectClient::EObjectType chunkType,
        TAccount* account,
        int replicationFactor,
        NErasure::ECodec erasureCodecId,
        TMedium* medium,
        int readQuorum,
        int writeQuorum,
        bool movable,
        bool vital,
        bool overlayed,
        TConsistentReplicaPlacementHash consistentReplicaPlacementHash,
        i64 replicaLagLimit,
        TChunkId hintId) override
    {
        YT_VERIFY(HasMutationContext());

        auto isJournal = IsJournalChunkType(chunkType);

        auto* chunk = hintId ? DoCreateChunk(hintId) : DoCreateChunk(chunkType);
        chunk->SetReadQuorum(readQuorum);
        chunk->SetWriteQuorum(writeQuorum);
        chunk->SetReplicaLagLimit(replicaLagLimit);
        chunk->SetErasureCodec(erasureCodecId);
        chunk->SetMovable(movable);
        chunk->SetOverlayed(overlayed);
        chunk->SetConsistentReplicaPlacementHash(consistentReplicaPlacementHash);

        if (chunk->HasConsistentReplicaPlacementHash()) {
            ++CrpChunkCount_;
        }

        UpdateChunkCount(chunk, +1);

        YT_ASSERT(chunk->GetLocalRequisitionIndex() == EmptyChunkRequisitionIndex);

        int mediumIndex = medium->GetIndex();
        TChunkRequisition requisition(
            account,
            mediumIndex,
            TReplicationPolicy(replicationFactor, false /*dataPartsOnly*/),
            false /*committed*/);
        requisition.SetVital(vital);
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto requisitionIndex = ChunkRequisitionRegistry_.GetOrCreate(requisition, objectManager);
        chunk->SetLocalRequisitionIndex(requisitionIndex, GetChunkRequisitionRegistry(), objectManager);

        // COMPAT(danilalexeev)
        if (GetDynamicConfig()->UpdateHistoricallyNonVitalOnChunkCreationAndExport &&
            !IsDurabilityRequiredForChunk(chunk, requisitionIndex))
        {
            chunk->SetHistoricallyNonVital(true);
        }

        StageChunk(chunk, transaction, account);

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->StageObject(transaction, chunk);

        if (chunkList) {
            AttachToChunkList(chunkList, {chunk});
        }

        YT_TLOG_DEBUG("Chunk created")
            .With("ChunkId", chunk->GetId())
            .With("ChunkListId", GetObjectId(chunkList))
            .With("TransactionId", transaction->GetId())
            .With("Account", account->GetName())
            .With("Medium", medium->GetName())
            .With("RequisitionIndex", requisitionIndex)
            .With("ReplicationFactor", replicationFactor)
            .With("ErasureCodec", erasureCodecId)
            .With("Movable", movable)
            .With("Vital", vital)
            .WithIf(isJournal, "ReadQuorum", readQuorum)
            .WithIf(isJournal, "WriteQuorum", writeQuorum)
            .WithIf(isJournal, "Overlayed", overlayed)
            .WithFormatIf(
                consistentReplicaPlacementHash != NullConsistentReplicaPlacementHash,
                "ConsistentReplicaPlacementHash",
                "%x",
                consistentReplicaPlacementHash);

        return chunk;
    }

    void HydraPrepareConfirmChunk(
        TTransaction* /*transaction*/,
        TReqConfirmChunk* request,
        const NTransactionSupervisor::TTransactionPrepareOptions& options)
    {
        YT_VERIFY(options.Persistent);
        YT_VERIFY(options.LatePrepare);

        ExecuteConfirmChunkSubrequest(
            request,
            /*response*/ nullptr);
    }

    void HydraPrepareConfirmMultipleChunks(
        TTransaction* transaction,
        NProto::TReqConfirmMultipleChunks* request,
        const NTransactionSupervisor::TTransactionPrepareOptions& options)
    {
        YT_VERIFY(options.Persistent);
        YT_VERIFY(options.LatePrepare);

        YT_TLOG_DEBUG("Confirming multiple chunks")
            .With("ChunkCount", request->chunk_confirmations_size())
            .With("TransactionId", GetObjectId(transaction));

        THashMap<TChunkId, TConfirmChunkSuccessfulValidationResult> chunkToConfirmationValidationResult;
        THashMap<NRpc::TRequestId, TError> batchConfirmErrors;
        chunkToConfirmationValidationResult.reserve(request->chunk_confirmations_size());
        for (const auto& protoChunkInfo : request->chunk_confirmations()) {
            auto chunkId = FromProto<TChunkId>(protoChunkInfo.chunk_id());
            YT_TLOG_TRACE("Confirming chunk during multiple chunks confirmation")
                .With("ChunkId", chunkId);

            auto schemaId = FromProto<TMasterTableSchemaId>(protoChunkInfo.schema_id());
            auto requestId = FromProto<NRpc::TRequestId>(protoChunkInfo.request_id());
            auto* chunk = FindChunk(chunkId);
            if (!IsObjectAlive(chunk)) {
                // Chunk is dead, but we consider it a "success" here, so that we don't fail
                // the whole batch. The rows in unapproved replica table will expire anyway,
                // and we will also check if chunk is alive after 2pc, so we would reply with an error
                // to this specific confirm request.
                continue;
            }

            auto result = ValidateConfirmChunk(
                chunk,
                protoChunkInfo.chunk_meta(),
                schemaId,
                /*validateChunkMeta*/ false);

            if (!result.IsOK()) {
                YT_TLOG_DEBUG("Chunk validation failed")
                    .With("ChunkId", chunkId)
                    .With(result);
                auto error = TError("Chunk %v validation failed", chunkId)
                    .With(result);
                batchConfirmErrors.emplace(requestId, error);
                continue;
            }

            if (!chunkToConfirmationValidationResult.emplace(chunkId, result.Value()).second) {
                YT_TLOG_ALERT("A chunk was found in confirmation batch multiple times")
                    .With("ChunkId", chunkId);
                batchConfirmErrors.emplace(
                    requestId,
                    TError(NRpc::EErrorCode::TransientFailure, "Chunk %v confirmation failed", chunkId));
                continue;
            }
        }

        if (!batchConfirmErrors.empty()) {
            TError batchError(NRpc::EErrorCode::TransientFailure, "Chunk confirm batch failed");
            for (const auto& [requestId, confirmError] : batchConfirmErrors) {
                batchError.MutableInnerErrors()->push_back(confirmError);

                if (!requestId.IsEmpty()) {
                    if (IsLeader()) {
                        ChunkConfirmErrors_.emplace(requestId, confirmError);
                    }
                } else {
                    YT_TLOG_ALERT("Chunk without request ID found in confirmation batch");
                }
            }
            batchError.ThrowOnError();
        }

       for (const auto& protoChunkInfo : request->chunk_confirmations()) {
            auto chunkId = FromProto<TChunkId>(protoChunkInfo.chunk_id());
            auto* chunk = FindChunk(chunkId);
            if (!IsObjectAlive(chunk)) {
                // Same.
                continue;
            }

            auto replicas = FromProto<TChunkReplicaWithLocationList>(protoChunkInfo.replicas());

            auto it = chunkToConfirmationValidationResult.find(chunkId);
            if (it == chunkToConfirmationValidationResult.end()) {
                YT_TLOG_ALERT_AND_THROW("Chunk is not present in confirmation validation result list")
                    .With("ChunkId", chunkId);
            }

            const auto& confirmationResult = it->second;
            ConfirmChunk(
                chunk,
                replicas,
                protoChunkInfo.chunk_info(),
                protoChunkInfo.chunk_meta(),
                confirmationResult);
        }
    }

    void HydraPromoteLastCommitTimestamp(
        TTransaction* /*transaction*/,
        NProto::TReqPromoteLastCommitTimestamp* /*request*/,
        const NTransactionSupervisor::TTransactionCommitOptions& options)
    {
        YT_TLOG_DEBUG("Promoting Sequoia replicas commit timestamp")
            .With("CommitTimestamp", options.CommitTimestamp);

        if (LastSequoiaReplicasCommitTimestamp_ >= options.CommitTimestamp) {
            YT_TLOG_ALERT("Last Sequoia replicas commit timestamp is greater than the current one")
                .With("PreviousCommitTimestamp", LastSequoiaReplicasCommitTimestamp_)
                .With("CurrentCommitTimestamp", options.CommitTimestamp);
        }

        LastSequoiaReplicasCommitTimestamp_ = options.CommitTimestamp;
    }

    void DestroyChunk(TChunk* chunk) override
    {
        if (chunk->IsForeign()) {
            YT_VERIFY(ForeignChunks_.erase(chunk) == 1);
        }

        if (auto hunkChunkRefsExt = chunk->ChunkMeta()->FindExtension<NTableClient::NProto::THunkChunkRefsExt>()) {
            const auto& objectManager = Bootstrap_->GetObjectManager();
            for (const auto& protoRef : hunkChunkRefsExt->refs()) {
                auto hunkChunkId = FromProto<TChunkId>(protoRef.chunk_id());
                auto* hunkChunk = FindChunk(hunkChunkId);
                if (!IsObjectAlive(hunkChunk)) {
                    YT_TLOG_ALERT("Chunk being destroyed references an unknown hunk chunk")
                        .With("ChunkId", chunk->GetId())
                        .With("HunkChunkId", hunkChunkId);
                    continue;
                }

                const auto updateResourceUsage = hunkChunk->IsNative() && hunkChunk->IsDiskSizeFinal();
                if (updateResourceUsage) {
                    UpdateResourceUsage(hunkChunk, -1);
                }
                AccumulateNewlyReferencedHunkStatistics(
                    hunkChunk,
                    -1 * protoRef.total_hunk_length(),
                    -1 * ComputeHunkDataSize(protoRef));
                if (updateResourceUsage) {
                    UpdateResourceUsage(hunkChunk, +1);
                }

                objectManager->UnrefObject(hunkChunk);
            }
        }

        // Decrease staging resource usage; release account.
        UnstageChunk(chunk);

        // Abort all chunk jobs.
        auto jobs = chunk->GetJobs();
        for (const auto& job : jobs) {
            AbortAndRemoveJob(job);
        }

        // Cancel all jobs, reset status etc.
        ChunkReplicator_->OnChunkDestroyed(chunk);

        ChunkSealer_->OnChunkDestroyed(chunk);

        ChunkReincarnator_->OnChunkDestroyed(chunk);

        MasterCellChunkStatisticsCollector_->OnChunkDestroyed(chunk);

        if (chunk->HasConsistentReplicaPlacementHash()) {
            ConsistentChunkPlacement_->RemoveChunk(chunk);
        }

        // Just a sanity check.
        if (chunk->IsConfirmed()) {
            UpdateChunkSchemaMasterMemoryUsage(chunk, -1);
        } else if (chunk->Schema()) {
            // This can be safely removed after 24.1 rolls around if this alert is not triggered.
            YT_TLOG_ALERT("Destroying an unconfirmed chunk with a valid chunk schema")
                .With("ChunkId", chunk->GetId())
                .With("SchemaId", chunk->Schema()->GetId());
        }

        if (chunk->IsNative() && chunk->IsDiskSizeFinal()) {
            // The chunk has been already unstaged.
            UpdateResourceUsage(chunk, -1);
        }

        UpdateChunkWeightStatisticsHistogram(chunk, /*add*/ false);

        auto replicaCount = std::ssize(chunk->GetStoredReplicaList(/*includeNonOnlineReplicas*/ true));
        UpdateMasterStoredChunkReplicaCount(chunk, -replicaCount);

        // Unregister chunk replicas from all known locations including non-online nodes.
        // Schedule removal jobs.
        for (auto storedReplica : chunk->GetStoredReplicaList(/*includeNonOnlineReplicas*/ true)) {
            auto* locationReplica = storedReplica.As<EStoredReplicaType::ChunkLocation>();
            if (!locationReplica) {
                // TODO(cherepashka): handle this when offshore media will be supported.
                continue;
            }
            // TODO(aleksandra-zh): skip Sequoia replicas here.
            auto* location = locationReplica->AsChunkLocationPtr();
            auto replicaIndex = storedReplica.GetReplicaIndex();
            TChunkPtrWithReplicaIndex replica(chunk, replicaIndex);
            if (!location->RemoveReplica(replica)) {
                continue;
            }

            TChunkIdWithIndex chunkIdWithIndexes(chunk->GetId(), replicaIndex);
            if (location->AddDestroyedReplica(chunkIdWithIndexes)) {
                ++DestroyedReplicaCount_;
            }
        }

        if (chunk->IsNative() && ShouldStoreChunkInSequoia(chunk->GetId())) {
            ++SequoiaChunkPurgatory_[chunk->GetId()];
        }

        chunk->UnrefUsedRequisitions(
            GetChunkRequisitionRegistry(),
            Bootstrap_->GetObjectManager());

        UnregisterChunk(chunk);
        VerboselyLoggedChunks_.erase(chunk->GetId());

        if (auto* location = chunk->GetLocationWithEndorsement()) {
            RemoveEndorsement(chunk, location);
        }

        ++ChunksDestroyed_;

        UpdateChunkCount(chunk, -1);

        if (chunk->HasConsistentReplicaPlacementHash()) {
            --CrpChunkCount_;
        }
    }

    void UnstageChunk(TChunk* chunk) override
    {
        if (chunk->IsStaged() && chunk->IsDiskSizeFinal()) {
            UpdateTransactionResourceUsage(chunk, -1);
        }
        UnstageChunkTree(chunk);
    }

    void ExportChunk(TChunk* chunk, TCellTag destinationCellTag) override
    {
        // COMPAT(danilalexeev): Covers chunks created before this flag was enabled.
        if (GetDynamicConfig()->UpdateHistoricallyNonVitalOnChunkCreationAndExport &&
            !IsDurabilityRequiredForChunk(chunk, chunk->GetAggregatedRequisitionIndex()))
        {
            chunk->SetHistoricallyNonVital(true);
        }

        chunk->Export(destinationCellTag, GetChunkRequisitionRegistry());
    }

    void UnexportChunk(TChunk* chunk, TCellTag destinationCellTag, int importRefCounter) override
    {
        if (!chunk->IsExportedToCell(destinationCellTag)) {
            YT_TLOG_ALERT("Chunk is not exported and cannot be unexported")
                .With("ChunkId", chunk->GetId())
                .With("CellTag", destinationCellTag)
                .With("ImportRefCounter", importRefCounter);
            return;
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto* requisitionRegistry = GetChunkRequisitionRegistry();

        auto unexportChunk = [&] {
            chunk->Unexport(destinationCellTag, importRefCounter, requisitionRegistry, objectManager);
            // COMPAT(koloshmet)
            if (!GetDynamicConfig()->UpdateHistoricallyNonVitalInUnexport) {
                return;
            }
            if (!IsDurabilityRequiredForChunk(chunk, chunk->GetAggregatedRequisitionIndex())) {
                chunk->SetHistoricallyNonVital(true);
            }
        };

        if (chunk->GetExternalRequisitionIndex(destinationCellTag) == EmptyChunkRequisitionIndex) {
            // Unexporting will effectively do nothing from the replication and
            // accounting standpoints.
            unexportChunk();
        } else {
            const auto isChunkDiskSizeFinal = chunk->IsDiskSizeFinal();

            const auto& requisitionBefore = chunk->GetAggregatedRequisition(requisitionRegistry);
            auto replicationBefore = requisitionBefore.ToReplication();

            UpdateChunkSchemaMasterMemoryUsage(chunk, -1, &requisitionBefore);
            if (isChunkDiskSizeFinal) {
                UpdateResourceUsage(chunk, -1, &requisitionBefore);
            }

            unexportChunk();

            // NB: Don't use requisitionBefore after unexporting (but replicationBefore is ok).

            UpdateChunkSchemaMasterMemoryUsage(chunk, +1, nullptr);
            if (isChunkDiskSizeFinal) {
                UpdateResourceUsage(chunk, +1, nullptr);
            }

            OnChunkUpdated(chunk, replicationBefore);
        }

        if (const auto& schema = chunk->Schema()) {
            const auto& tableManager = Bootstrap_->GetTableManager();
            tableManager->UnexportMasterTableSchema(schema.Get(), destinationCellTag, importRefCounter);
        }
    }

    bool IsDurabilityRequiredForChunk(TChunk* chunk, TChunkRequisitionIndex requisitionIndex) override
    {
        auto replication = GetChunkRequisitionRegistry()->GetReplication(requisitionIndex);
        return replication.IsDurable(this, chunk->IsErasure());
    }

    TChunkView* CreateChunkView(TChunkTree* underlyingTree, TChunkViewModifier modifier) override
    {
        switch (underlyingTree->GetType()) {
            case EObjectType::Chunk:
            case EObjectType::ErasureChunk: {
                auto* underlyingChunk = underlyingTree->AsChunk();
                auto transactionId = modifier.GetTransactionId();
                auto* chunkView = DoCreateChunkView(underlyingChunk, std::move(modifier));
                YT_TLOG_DEBUG("Chunk view created")
                    .With("ChunkViewId", chunkView->GetId())
                    .With("ChunkId", underlyingChunk->GetId())
                    .With("TransactionId", transactionId);
                return chunkView;
            }

            case EObjectType::SortedDynamicTabletStore:
            case EObjectType::OrderedDynamicTabletStore: {
                auto* underlyingStore = underlyingTree->AsDynamicStore();
                auto transactionId = modifier.GetTransactionId();
                auto* chunkView = DoCreateChunkView(underlyingStore, std::move(modifier));
                YT_TLOG_DEBUG("Chunk view created")
                    .With("ChunkViewId", chunkView->GetId())
                    .With("DynamicStoreId", underlyingStore->GetId())
                    .With("TransactionId", transactionId);
                return chunkView;
            }

            case EObjectType::ChunkView: {
                YT_VERIFY(!modifier.GetTransactionId());

                auto* baseChunkView = underlyingTree->AsChunkView();
                auto underlyingTree = baseChunkView->GetUnderlyingTree();
                auto adjustedModifier = baseChunkView->Modifier().RestrictedWith(modifier);
                auto* chunkView = DoCreateChunkView(underlyingTree, std::move(adjustedModifier));
                YT_TLOG_DEBUG("Chunk view created")
                    .With("ChunkViewId", chunkView->GetId())
                    .With("ChunkId", underlyingTree->GetId())
                    .With("BaseChunkViewId", baseChunkView->GetId());
                return chunkView;
            }

            default:
                YT_ABORT();
        }
    }

    void DestroyChunkView(TChunkView* chunkView) override
    {
        YT_VERIFY(!chunkView->GetStagingTransaction());

        auto underlyingTree = chunkView->GetUnderlyingTree();
        const auto& objectManager = Bootstrap_->GetObjectManager();
        ResetChunkTreeParent(chunkView, underlyingTree);
        objectManager->UnrefObject(underlyingTree);

        auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->UnrefTimestampHolder(chunkView->Modifier().GetTransactionId());

        ++ChunkViewsDestroyed_;
    }

    TDynamicStore* CreateDynamicStore(TDynamicStoreId storeId, TTablet* tablet) override
    {
        auto* dynamicStore = DoCreateDynamicStore(storeId, tablet);
        YT_TLOG_DEBUG("Dynamic store created")
            .With("StoreId", dynamicStore->GetId())
            .With("TabletId", tablet->GetId());
        return dynamicStore;
    }

    void DestroyDynamicStore(TDynamicStore* dynamicStore) override
    {
        YT_VERIFY(!dynamicStore->GetStagingTransaction());
    }


    TChunkList* CreateChunkList(EChunkListKind kind) override
    {
        auto* chunkList = DoCreateChunkList(kind);
        YT_TLOG_DEBUG("Chunk list created")
            .With("Id", chunkList->GetId())
            .With("Kind", chunkList->GetKind());
        return chunkList;
    }

    void DestroyChunkList(TChunkList* chunkList) override
    {
        // Release account.
        UnstageChunkList(chunkList, false);

        // Drop references to children.
        const auto& objectManager = Bootstrap_->GetObjectManager();
        for (auto child : chunkList->Children()) {
            if (child) {
                ResetChunkTreeParent(chunkList, child);
                objectManager->UnrefObject(child);
            }
        }

        ++ChunkListsDestroyed_;
    }

    void ClearChunkList(TChunkList* chunkList) override
    {
        // TODO(babenko): currently we only support clearing a chunklist with no parents.
        YT_VERIFY(chunkList->Parents().Empty());
        chunkList->IncrementVersion();

        const auto& objectManager = Bootstrap_->GetObjectManager();
        for (auto child : chunkList->Children()) {
            if (child) {
                ResetChunkTreeParent(chunkList, child);
                objectManager->UnrefObject(child);
            }
        }

        chunkList->Children().clear();
        ResetChunkListStatistics(chunkList);

        YT_TLOG_DEBUG("Chunk list cleared")
            .With("ChunkListId", chunkList->GetId());
    }

    TChunkList* CloneTabletChunkList(TChunkList* chunkList) override
    {
        auto* newChunkList = CreateChunkList(chunkList->GetKind());
        if (chunkList->GetKind() == EChunkListKind::OrderedDynamicTablet) {
            AttachToChunkList(
                newChunkList,
                TRange(chunkList->Children()).Slice(chunkList->GetTrimmedChildCount(), chunkList->Children().size()));

            // Restoring statistics.
            newChunkList->Statistics().LogicalRowCount = chunkList->Statistics().LogicalRowCount;
            newChunkList->Statistics().LogicalDataWeight = chunkList->Statistics().LogicalDataWeight;
            newChunkList->Statistics().LogicalHunkDataWeight = chunkList->Statistics().LogicalHunkDataWeight;
            newChunkList->CumulativeStatistics() = chunkList->CumulativeStatistics();
            newChunkList->CumulativeStatistics().TrimFront(chunkList->GetTrimmedChildCount());
        } else if (chunkList->GetKind() == EChunkListKind::SortedDynamicTablet) {
            newChunkList->SetPivotKey(chunkList->GetPivotKey());
            auto children = EnumerateStoresInChunkTree(chunkList);
            AttachToChunkList(newChunkList, children);
        } else if (chunkList->GetKind() == EChunkListKind::Hunk) {
            auto children = EnumerateStoresInChunkTree(chunkList);
            AttachToChunkList(newChunkList, children);
        } else {
            YT_ABORT();
        }

        return newChunkList;
    }

    void AttachToChunkList(
        TChunkList* chunkList,
        TRange<TChunkTreeRawPtr> children,
        bool updateChunkListStatistics = true) override
    {
        NChunkServer::AttachToChunkList(chunkList, children, updateChunkListStatistics);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        for (auto child : children) {
            objectManager->RefObject(child);
        }
    }

    void DetachFromChunkList(
        TChunkList* chunkList,
        TRange<TChunkTreeRawPtr> children,
        EChunkDetachPolicy policy) override
    {
        NChunkServer::DetachFromChunkList(chunkList, children, policy);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        for (auto child : children) {
            objectManager->UnrefObject(child);
        }
    }

    void ReplaceChunkListChild(
        TChunkList* chunkList,
        int childIndex,
        TChunkTree* child) override
    {
        auto oldChild = chunkList->Children()[childIndex];

        if (oldChild == child) {
            return;
        }

        NChunkServer::ReplaceChunkListChild(chunkList, childIndex, child);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RefObject(child);
        objectManager->UnrefObject(oldChild);
    }

    void RebalanceChunkTree(TChunkList* chunkList, EChunkTreeBalancerMode settingsMode) override
    {
        if (!ChunkTreeBalancer_.IsRebalanceNeeded(chunkList, settingsMode)) {
            return;
        }

        YT_PROFILE_TIMING("/chunk_server/chunk_tree_rebalance_time") {
            auto chunklistId = chunkList->GetId();
            YT_TLOG_DEBUG("Chunk tree rebalancing started")
                .With("RootId", chunklistId)
                .With("Mode", settingsMode);

            auto rebalanceStatistics = ChunkTreeBalancer_.RebalanceStaticChunkListSubtree(chunkList);
            ChunkMerger_->TweakTraversalInfoAfterRebalance(chunkList, rebalanceStatistics);

            YT_TLOG_DEBUG("Chunk tree rebalancing completed")
                .With("RootId", chunklistId)
                .With("Mode", settingsMode);
        }
    }

    void StageChunkList(TChunkList* chunkList, TTransaction* transaction, TAccount* account)
    {
        StageChunkTree(chunkList, transaction, account);
    }

    void StageChunk(TChunk* chunk, TTransaction* transaction, TAccount* account)
    {
        StageChunkTree(chunk, transaction, account);

        if (chunk->IsDiskSizeFinal()) {
            UpdateTransactionResourceUsage(chunk, +1);
        }
    }

    void StageChunkTree(TChunkTree* chunkTree, TTransaction* transaction, TAccount* account)
    {
        YT_ASSERT(transaction);
        YT_ASSERT(!chunkTree->IsStaged());

        chunkTree->SetStagingTransaction(transaction);

        if (!account) {
            return;
        }

        chunkTree->StagingAccount().Assign(account);
    }

    void UnstageChunkList(TChunkList* chunkList, bool recursive) override
    {
        UnstageChunkTree(chunkList);

        if (recursive) {
            const auto& transactionManager = Bootstrap_->GetTransactionManager();
            for (auto child : chunkList->Children()) {
                if (child) {
                    transactionManager->UnstageObject(child->GetStagingTransaction(), child, recursive);
                }
            }
        }
    }

    void UnstageChunkTree(TChunkTree* chunkTree)
    {
        chunkTree->SetStagingTransaction(nullptr);
        chunkTree->StagingAccount().Reset();
    }

    TErrorOr<TNodePtrWithReplicaAndMediumIndexList> LocateChunk(TChunkPtrWithReplicaIndex chunkWithReplicaIndex) override
    {
        auto* chunk = chunkWithReplicaIndex.GetPtr();
        auto replicaIndex = chunkWithReplicaIndex.GetReplicaIndex();

        TouchChunk(chunk);

        auto ephemeralChunk = TEphemeralObjectPtr<TChunk>(chunk);
        auto replicasOrError = ChunkReplicaFetcher_->GetChunkReplicas(
            ephemeralChunk,
            /*includeUnapproved*/ true);
        if (!replicasOrError.IsOK()) {
            return TError(replicasOrError);
        }

        const auto& replicas = replicasOrError.Value();
        TNodePtrWithReplicaAndMediumIndexList result;
        for (auto replica : replicas) {
            auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
            if (!locationReplica) {
                // TODO(cherepashka): handle this when offshore media will be supported.
                continue;
            }
            if (replicaIndex != GenericChunkReplicaIndex && replica.GetReplicaIndex() != replicaIndex) {
                continue;
            }

            auto* location = locationReplica->AsChunkLocationPtr();
            result.emplace_back(location->GetNode(), replica.GetReplicaIndex(), location->GetEffectiveMediumIndex());
        }

        return result;
    }

    void TouchChunk(TChunk* chunk) override
    {
        if (chunk->IsErasure()) {
            ChunkReplicator_->TouchChunk(chunk);
        }
    }

    void ProcessJobHeartbeat(TNode* node, const TCtxJobHeartbeatPtr& context) override
    {
        YT_VERIFY(IsLeader() || IsFollower());

        auto* request = &context->Request();
        auto* response = &context->Response();

        const auto& address = node->GetDefaultAddress();

        auto nodeHolder = TEphemeralObjectPtr<TNode>(node);
        auto nodeRegistrationRevision = node->GetRegistrationRevision();

        // Node resource usage and limits should be changed inside a mutation,
        // so we store them at the beginning of the job heartbeat processing, then work
        // with local copies and update real values via mutation at the end.
        auto resourceUsage = request->resource_usage();
        auto resourceLimits = request->resource_limits();

        JobRegistry_->OverrideResourceLimits(
            &resourceLimits,
            *node);

        auto removeJob = [&] (NChunkServer::TJobId jobId) {
            ToProto(response->add_jobs_to_remove(), TJobToRemove{jobId});

            if (auto job = JobRegistry_->FindJob(jobId)) {
                JobRegistry_->OnJobFinished(job);
            }
        };

        auto abortJob = [&] (TJobId jobId) {
            AddJobToAbort(response, {jobId});
        };

        TJobControllerCallbacks jobControllerCallbacks;

        THashSet<TJobPtr> processedJobs;

        std::vector<NChunkServer::TJobId> waitingJobIds;
        waitingJobIds.reserve(request->jobs().size());

        std::vector<NChunkServer::TJobId> runningJobIds;
        runningJobIds.reserve(request->jobs().size());

        // Process job events and find missing jobs.
        for (const auto& jobStatus : request->jobs()) {
            auto jobId = FromProto<NChunkServer::TJobId>(jobStatus.job_id());
            auto state = FromProto<EJobState>(jobStatus.state());
            auto jobError = FromProto<TError>(jobStatus.result().error());
            if (auto job = JobRegistry_->FindJob(jobId)) {
                YT_VERIFY(processedJobs.emplace(job).second);

                auto jobType = job->GetType();
                job->SetState(state);
                if (state == EJobState::Completed || state == EJobState::Failed || state == EJobState::Aborted) {
                    job->Result() = jobStatus.result();
                    job->Error() = jobError;
                }
                job->SetSequenceNumber(request->sequence_number());

                switch (state) {
                    case EJobState::Completed:
                        YT_TLOG_DEBUG("Job completed")
                            .With("JobId", jobId)
                            .With("JobType", jobType)
                            .With("Address", address)
                            .With("ChunkId", job->GetChunkIdWithIndexes())
                            .With(SanitizeError(std::move(jobError)));

                        JobController_->OnJobCompleted(job);
                        removeJob(jobId);
                        break;

                    case EJobState::Failed:
                        YT_TLOG_WARNING("Job failed")
                            .With("JobId", jobId)
                            .With("JobType", jobType)
                            .With("Address", address)
                            .With("ChunkId", job->GetChunkIdWithIndexes())
                            .With(SanitizeError(std::move(jobError)));

                        JobController_->OnJobFailed(job);
                        removeJob(jobId);
                        break;

                    case EJobState::Aborted:
                        YT_TLOG_WARNING("Job aborted")
                            .With("JobId", jobId)
                            .With("JobType", jobType)
                            .With("Address", address)
                            .With("ChunkId", job->GetChunkIdWithIndexes())
                            .With(SanitizeError(std::move(jobError)));

                        JobController_->OnJobAborted(job);
                        removeJob(jobId);
                        break;

                    case EJobState::Running:
                        runningJobIds.push_back(jobId);
                        JobController_->OnJobRunning(job, &jobControllerCallbacks);
                        break;

                    case EJobState::Waiting:
                        waitingJobIds.push_back(jobId);
                        JobController_->OnJobWaiting(job, &jobControllerCallbacks);
                        break;

                    default:
                        YT_ABORT();
                }
            } else {
                // Unknown jobs are aborted and removed.
                switch (state) {
                    case EJobState::Completed:
                        YT_TLOG_DEBUG("Unknown job has completed, removal scheduled")
                            .With("JobId", jobId)
                            .With("Address", address)
                            .With(SanitizeError(std::move(jobError)));
                        removeJob(jobId);
                        break;

                    case EJobState::Failed:
                        YT_TLOG_DEBUG("Unknown job has failed, removal scheduled")
                            .With("JobId", jobId)
                            .With("Address", address)
                            .With(SanitizeError(std::move(jobError)));
                        removeJob(jobId);
                        break;

                    case EJobState::Aborted:
                        YT_TLOG_DEBUG("Job aborted, removal scheduled")
                            .With("JobId", jobId)
                            .With("Address", address)
                            .With(SanitizeError(std::move(jobError)));
                        removeJob(jobId);
                        break;

                    case EJobState::Running:
                        YT_TLOG_DEBUG("Unknown job is running, abort scheduled")
                            .With("JobId", jobId)
                            .With("Address", address);
                        abortJob(jobId);
                        break;

                    case EJobState::Waiting:
                        YT_TLOG_DEBUG("Unknown job is waiting, abort scheduled")
                            .With("JobId", jobId)
                            .With("Address", address);
                        abortJob(jobId);
                        break;

                    default:
                        YT_ABORT();
                }
            }
        }

        YT_TLOG_DEBUG_UNLESS(runningJobIds.empty(), "Jobs are running")
            .With("JobIds", runningJobIds)
            .With("Address", address);

        YT_TLOG_DEBUG_UNLESS(waitingJobIds.empty(), "Jobs are waiting")
            .With("JobIds", waitingJobIds)
            .With("Address", address);

        for (const auto& jobToAbort : jobControllerCallbacks.GetJobsToAbort()) {
            YT_TLOG_DEBUG("Aborting job")
                .With("JobId", jobToAbort->GetJobId())
                .With("JobType", jobToAbort->GetType())
                .With("Address", address)
                .With("ChunkId", jobToAbort->GetChunkIdWithIndexes());
            abortJob(jobToAbort->GetJobId());
        }

        auto nodeJobs = JobRegistry_->GetNodeJobs(node->GetDefaultAddress());
        for (const auto& job : nodeJobs) {
            if (!processedJobs.contains(job)) {
                YT_TLOG_WARNING("Job is missing, aborting")
                    .With("JobId", job->GetJobId())
                    .With("JobType", job->GetType())
                    .With("Address", address)
                    .With("ChunkId", job->GetChunkIdWithIndexes());
                AbortAndRemoveJob(job);
            }
        }

        // Now we schedule new jobs.
        TJobSchedulingContext schedulingContext(
            Bootstrap_,
            node,
            &resourceUsage,
            &resourceLimits,
            JobRegistry_);

        if (JobRegistry_->IsOverdraft()) {
            YT_TLOG_ERROR("Job throttler is overdrafted, skipping job scheduling")
                .With("Address", node->GetDefaultAddress());
        } else {
            for (auto jobType : TEnumTraits<EJobType>::GetDomainValues()) {
                if (!IsMasterJobType(jobType)) {
                    continue;
                }

                if (JobRegistry_->IsOverdraft(jobType)) {
                    YT_TLOG_ERROR("Job throttler is overdrafted for job type, skipping job scheduling")
                        .With("Address", node->GetDefaultAddress())
                        .With("JobType", jobType);
                    continue;
                }

                JobController_->ScheduleJobs(jobType, &schedulingContext);
                // Scheduling may switch context, allowing the node to be unregistered or removed.
                if (!node->CheckDataNodeIsAliveAndUnchanged(nodeRegistrationRevision)) {
                    return;
                }
            }
        }

        for (const auto& scheduledJob : schedulingContext.GetScheduledJobs()) {
            NProto::TJobSpec jobSpec;
            jobSpec.set_type(ToProto(scheduledJob->GetType()));

            auto fillJobSpecResult = scheduledJob->FillJobSpec(Bootstrap_, &jobSpec);

            // FillJobSpec may switch context, allowing the node to be unregistered or removed.
            if (!node->CheckDataNodeIsAliveAndUnchanged(nodeRegistrationRevision)) {
                return;
            }

            if (!fillJobSpecResult) {
                continue;
            }

            auto* jobInfo = response->add_jobs_to_start();
            ToProto(jobInfo->mutable_job_id(), scheduledJob->GetJobId());
            *jobInfo->mutable_resource_limits() = scheduledJob->ResourceUsage();

            auto serializedJobSpec = SerializeProtoToRefWithEnvelope(jobSpec);
            response->Attachments().push_back(serializedJobSpec);
        }

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        nodeTracker->UpdateLastJobHeartbeatTime(node);

        // If node resource usage or limits have changed, we commit mutation with new values.
        // It is sufficient to report these values from leaders only and forwarding these mutations from
        // followers may end up with strange reorderings.
        if (IsLeader() && (node->ResourceUsage() != resourceUsage || node->ResourceLimits() != resourceLimits)) {
            NNodeTrackerServer::NProto::TReqUpdateNodeResources request;
            request.set_node_id(ToProto(node->GetId()));
            request.mutable_resource_usage()->CopyFrom(resourceUsage);
            request.mutable_resource_limits()->CopyFrom(resourceLimits);

            YT_UNUSED_FUTURE(nodeTracker->CreateUpdateNodeResourcesMutation(request)
                ->CommitAndLog(Logger()));
        }
    }

    NChunkServer::TJobId GenerateJobId() const override
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        return NChunkServer::TJobId(MakeRandomId(EObjectType::MasterJob, multicellManager->GetCellTag()));
    }

    const THashSet<TChunk*>& ForeignChunks() const override
    {
        return ForeignChunks_;
    }

    THashSet<std::string> GetFaultyStorageDataCenterNames() const override
    {
        return ChunkPlacement_->GetFaultyStorageDataCenterNames();
    }

    bool IsChunkReplicatorEnabled() override
    {
        return ChunkReplicator_->IsReplicatorEnabled();
    }

    bool IsChunkRefreshEnabled() override
    {
        return ChunkReplicator_->IsRefreshEnabled();
    }

    bool IsChunkRequisitionUpdateEnabled() override
    {
        return ChunkReplicator_->IsRequisitionUpdateEnabled();
    }

    bool IsChunkSealerEnabled() override
    {
        return ChunkSealer_->IsEnabled();
    }

    void ScheduleChunkRefresh(TChunk* chunk, std::optional<TDuration> delay = {}) override
    {
        ChunkReplicator_->ScheduleChunkRefresh(chunk, delay);
    }

    void ScheduleConsistentlyPlacedChunkRefresh(std::vector<TChunk*> chunks)
    {
        if (IsChunkRefreshEnabled()) {
            for (auto* chunk : chunks) {
                ScheduleChunkRefresh(chunk);
            }
        }
    }

    void ScheduleNodeRefresh(TNode* node)
    {
        ChunkReplicator_->ScheduleNodeRefresh(node);
    }

    void ScheduleChunkRequisitionUpdate(TChunkTree* chunkTree) override
    {
        switch (chunkTree->GetType()) {
            case EObjectType::Chunk:
            case EObjectType::ErasureChunk:
            case EObjectType::JournalChunk:
            case EObjectType::ErasureJournalChunk:
                ScheduleChunkRequisitionUpdate(chunkTree->AsChunk());
                break;

            case EObjectType::ChunkView:
                ScheduleChunkRequisitionUpdate(chunkTree->AsChunkView()->GetUnderlyingTree());
                break;

            case EObjectType::ChunkList:
                ScheduleChunkRequisitionUpdate(chunkTree->AsChunkList());
                break;

            case EObjectType::SortedDynamicTabletStore:
            case EObjectType::OrderedDynamicTabletStore:
                break;

            default:
                YT_ABORT();
        }
    }

    void ScheduleChunkRequisitionUpdate(TChunkList* chunkList)
    {
        YT_VERIFY(HasMutationContext());

        if (!IsObjectAlive(chunkList)) {
            return;
        }

        ChunkListsAwaitingRequisitionTraverse_.emplace(chunkList);

        YT_TLOG_DEBUG("Chunk list is awaiting requisition traverse")
            .With("ChunkListId", chunkList->GetId());

        ChunkReplicator_->ScheduleRequisitionUpdate(chunkList);
    }

    void RescheduleChunkListRequisitionTraversals() override
    {
        if (ChunkListsAwaitingRequisitionTraverse_.empty()) {
            return;
        }

        NProto::TReqRescheduleChunkListRequisitionTraversals request;
        for (const auto& chunkList : ChunkListsAwaitingRequisitionTraverse_) {
            ToProto(request.add_chunk_list_ids(), chunkList->GetId());
        }

        auto mutation = CreateRescheduleChunkListRequisitionTraversalsMutation(request);
        mutation->SetAllowLeaderForwarding(true);
        YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger()));
    }

    void ScheduleChunkRequisitionUpdate(TChunk* chunk)
    {
        YT_VERIFY(HasMutationContext());

        ChunkReplicator_->ScheduleRequisitionUpdate(chunk);
    }

    void ScheduleChunkSeal(TChunk* chunk) override
    {
        ChunkSealer_->ScheduleSeal(chunk);
    }

    void ScheduleChunkMerge(TChunkOwnerBase* node) override
    {
        YT_VERIFY(HasMutationContext());

        ChunkMerger_->ScheduleMerge(node);
    }

    EChunkMergerStatus GetNodeChunkMergerStatus(NCypressServer::TNodeId nodeId) const override
    {
        return ChunkMerger_->GetNodeChunkMergerStatus(nodeId);
    }

    TChunk* GetChunkOrThrow(TChunkId id) override
    {
        auto* chunk = FindChunk(id);
        if (!IsObjectAlive(chunk)) {
            THROW_ERROR_EXCEPTION(
                NChunkClient::EErrorCode::NoSuchChunk,
                "No such chunk %v",
                id);
        }
        return chunk;
    }

    TChunkView* GetChunkViewOrThrow(TChunkViewId id) override
    {
        auto* chunkView = FindChunkView(id);
        if (!IsObjectAlive(chunkView)) {
            THROW_ERROR_EXCEPTION(
                NChunkClient::EErrorCode::NoSuchChunkView,
                "No such chunk view %v",
                id);
        }
        return chunkView;
    }

    TDynamicStore* GetDynamicStoreOrThrow(TDynamicStoreId id) override
    {
        auto* dynamicStore = FindDynamicStore(id);
        if (!IsObjectAlive(dynamicStore)) {
            THROW_ERROR_EXCEPTION(
                NTabletClient::EErrorCode::NoSuchDynamicStore,
                "No such dynamic store %v",
                id);
        }
        return dynamicStore;
    }

    TChunkList* GetChunkListOrThrow(TChunkListId id) override
    {
        auto* chunkList = FindChunkList(id);
        if (!IsObjectAlive(chunkList)) {
            THROW_ERROR_EXCEPTION(
                NChunkClient::EErrorCode::NoSuchChunkList,
                "No such chunk list %v",
                id);
        }
        return chunkList;
    }

    void ValidateMediumCreation(const std::string& name, std::optional<int> hintIndex)
    {
        ValidateMediumName(name);

        if (FindMediumByName(name, /*throwOnInvalidId*/ true)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Medium %Qv already exists",
                name);
        }

        if (MediumMap_.GetSize() >= GetMaxMediumCount()) {
            THROW_ERROR_EXCEPTION("Medium count limit %v is reached",
                GetMaxMediumCount());
        }

        if (hintIndex && !IsValidRealMediumIndex(*hintIndex)) {
            YT_TLOG_ALERT_IF(
                Bootstrap_->IsSecondaryMaster(),
                "Invalid medium index hint")
                .With("MediumName", name)
                .With("MediumIndex", *hintIndex);
            THROW_ERROR_EXCEPTION("Requested medium index %v is not allowed for real media objects",
                *hintIndex);
        }

        if (hintIndex && FindMediumByIndex(*hintIndex)) {
            YT_TLOG_ALERT_IF(
                Bootstrap_->IsSecondaryMaster(),
                "Medium index hint is already in use")
                .With("MediumName", name)
                .With("MediumIndex", *hintIndex);
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Medium with requested index %v already exists",
                *hintIndex);
        }
    }

    TDomesticMedium* CreateDomesticMedium(
        const std::string& name,
        std::optional<bool> transient,
        std::optional<int> priority,
        std::optional<int> hintIndex,
        TObjectId hintId) override
    {
        ValidateMediumCreation(name, hintIndex);

        auto objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::DomesticMedium, hintId);
        auto mediumIndex = hintIndex ? *hintIndex : GetFreeMediumIndex();
        return DoCreateDomesticMedium(
            id,
            mediumIndex,
            name,
            transient,
            priority);
    }

    TS3Medium* CreateS3Medium(
        const std::string& name,
        TS3MediumConfigPtr config,
        std::optional<int> priority,
        std::optional<int> hintIndex,
        TObjectId hintId) override
    {
        if (!GetDynamicConfig()->AllowOffshoreMedia) {
            THROW_ERROR_EXCEPTION("S3 media creation is not allowed");
        }

        ValidateMediumCreation(name, hintIndex);

        auto objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::S3Medium, hintId);
        auto mediumIndex = hintIndex ? *hintIndex : GetFreeMediumIndex();
        return DoCreateS3Medium(
            id,
            mediumIndex,
            name,
            std::move(config),
            priority);
    }

    void DestroyMedium(TMedium* medium) override
    {
        UnregisterMedium(medium);

        MediumMap_.Release(medium->GetId());
        ChunkPlacement_->OnMediumChanged();
    }

    void RenameMedium(TMedium* medium, const std::string& newName) override
    {
        if (medium->GetName() == newName) {
            return;
        }

        if (medium->IsBuiltin()) {
            THROW_ERROR_EXCEPTION("Builtin medium cannot be renamed");
        }

        if (FindMediumByName(newName, /*throwOnInvalidId*/ true)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Medium %Qv already exists",
                newName);
        }

        // Update name.
        EraseOrCrash(NameToMediumMap_, medium->GetName());
        EmplaceOrCrash(NameToMediumMap_, newName, medium);
        medium->SetName(newName);
    }

    void SetMediumPriority(TMedium* medium, int priority) override
    {
        if (medium->GetPriority() == priority) {
            return;
        }

        ValidateMediumPriority(priority);

        medium->SetPriority(priority);
    }

    void SetMediumConfig(
        TDomesticMedium* medium,
        TDomesticMediumConfigPtr newConfig) override
    {
        auto oldConfig = medium->Config();

        medium->Config() = std::move(newConfig);
        auto maxReplicationFactorChanged = medium->Config()->MaxReplicationFactor != oldConfig->MaxReplicationFactor;
        auto dataCentersChanged =
            medium->Config()->StorageDataCenters != oldConfig->StorageDataCenters ||
            medium->Config()->BannedStorageDataCenters != oldConfig->BannedStorageDataCenters;

        if (maxReplicationFactorChanged || dataCentersChanged) {
            ScheduleGlobalChunkRefresh();
        }
        if (dataCentersChanged) {
            ChunkPlacement_->OnMediumChanged();
        }
    }

    void ScheduleGlobalChunkRefresh() override
    {
        ChunkReplicator_->ScheduleGlobalChunkRefresh();
    }

    TMedium* FindMediumByName(const std::string& name, bool throwOnInvalidId) const override
    {
        return Visit(ParseObjectNameOrId(name),
            [&] (TObjectId mediumId) -> TMedium* {
                auto specifiedType = TypeFromId(mediumId);
                if (!IsMediumType(specifiedType)) {
                    if (throwOnInvalidId) {
                        THROW_ERROR_EXCEPTION("Invalid medium id")
                            .With("medium_id", mediumId);
                    }
                    return nullptr;
                }
                return FindMedium(mediumId);
            },
            [&] (TStringBuf name) -> TMedium* {
                return GetOrDefault(NameToMediumMap_, name, nullptr);
            },
            [&] (TError error) -> TMedium* {
                if (throwOnInvalidId) {
                    THROW_ERROR error;
                }
                return nullptr;
            });
    }

    TMedium* GetMediumByNameOrThrow(const std::string& name) const override
    {
        auto* medium = FindMediumByName(name, /*throwOnInvalidId*/ true);
        if (!IsObjectAlive(medium)) {
            THROW_ERROR_EXCEPTION(
                NChunkClient::EErrorCode::NoSuchMedium,
                "No such medium %Qv",
                name);
        }
        return medium;
    }

    TMedium* GetMediumOrThrow(TMediumId id) const override
    {
        auto* medium = FindMedium(id);
        if (!IsObjectAlive(medium)) {
            THROW_ERROR_EXCEPTION(
                NChunkClient::EErrorCode::NoSuchMedium,
                "No such medium %v",
                id);
        }
        return medium;
    }

    TMedium* FindMediumByIndex(int index) const override
    {
        return GetOrDefault(IndexToMediumMap_, index, nullptr);
    }

    TMedium* GetMediumByIndexOrThrow(int index) const override
    {
        auto* medium = FindMediumByIndex(index);
        if (!IsObjectAlive(medium)) {
            THROW_ERROR_EXCEPTION(
                NChunkClient::EErrorCode::NoSuchMedium,
                "No such medium %v",
                index);
        }
        return medium;
    }

    TMedium* GetMediumByIndex(int index) const override
    {
        auto* medium = FindMediumByIndex(index);
        YT_VERIFY(medium);
        return medium;
    }

    TChunkTree* FindChunkTree(TChunkTreeId id) override
    {
        auto type = TypeFromId(id);
        switch (type) {
            case EObjectType::Chunk:
            case EObjectType::ErasureChunk:
            case EObjectType::JournalChunk:
            case EObjectType::ErasureJournalChunk:
                return FindChunk(id);
            case EObjectType::ChunkList:
                return FindChunkList(id);
            case EObjectType::ChunkView:
                return FindChunkView(id);
            case EObjectType::SortedDynamicTabletStore:
            case EObjectType::OrderedDynamicTabletStore:
                return FindDynamicStore(id);
            default:
                return nullptr;
        }
    }

    TChunkTree* GetChunkTree(TChunkTreeId id) override
    {
        auto* chunkTree = FindChunkTree(id);
        YT_VERIFY(chunkTree);
        return chunkTree;
    }

    TChunkTree* GetChunkTreeOrThrow(TChunkTreeId id) override
    {
        auto* chunkTree = FindChunkTree(id);
        if (!IsObjectAlive(chunkTree)) {
            THROW_ERROR_EXCEPTION(
                NChunkClient::EErrorCode::NoSuchChunkTree,
                "No such chunk tree %v",
                id);
        }
        return chunkTree;
    }

    TFuture<TChunkQuorumInfo> GetChunkQuorumInfoWithReplicaFetch(TChunk* chunk) override
    {
        TEphemeralObjectPtr<TChunk> chunkPtr(chunk);
        auto replicasOrError = ChunkReplicaFetcher_->GetChunkReplicas(chunkPtr, /*includeUnapproved*/ true);
        if (!replicasOrError.IsOK()) {
            return MakeFuture<TChunkQuorumInfo>(TError(replicasOrError));
        }
        if (!IsObjectAlive(chunkPtr)) {
            return MakeFuture<TChunkQuorumInfo>(TError("Chunk is dead"));
        }

        return GetChunkQuorumInfo(chunk, GetChunkReplicaDescriptors(chunk, replicasOrError.Value()));
    }

    TFuture<TChunkQuorumInfo> GetChunkQuorumInfo(
        TChunk* chunk,
        const std::vector<NJournalClient::TChunkReplicaDescriptor>& replicaDescriptors) override
    {
        return GetChunkQuorumInfo(
            chunk->GetId(),
            chunk->GetOverlayed(),
            chunk->GetErasureCodec(),
            chunk->GetReadQuorum(),
            chunk->GetReplicaLagLimit(),
            replicaDescriptors);
    }

    TFuture<TChunkQuorumInfo> GetChunkQuorumInfo(
        TChunkId chunkId,
        bool overlayed,
        NErasure::ECodec codecId,
        int readQuorum,
        i64 replicaLagLimit,
        const std::vector<NJournalClient::TChunkReplicaDescriptor>& replicaDescriptors) override
    {
        return ComputeQuorumInfo(
            chunkId,
            overlayed,
            codecId,
            readQuorum,
            replicaLagLimit,
            replicaDescriptors,
            GetDynamicConfig()->JournalRpcTimeout,
            Bootstrap_->GetNodeChannelFactory(),
            TWorkloadDescriptor(EWorkloadCategory::SystemTabletRecovery));
    }

    TChunkRequisitionRegistry* GetChunkRequisitionRegistry() override
    {
        return &ChunkRequisitionRegistry_;
    }

    const TChunkRequisitionRegistry* GetChunkRequisitionRegistry() const
    {
        return &ChunkRequisitionRegistry_;
    }

    TNodePtrWithReplicaInfoAndMediumIndexList GetConsistentChunkReplicas(TChunk* chunk) const override
    {
        YT_ASSERT(!chunk->IsForeign());
        YT_ASSERT(chunk->HasConsistentReplicaPlacementHash());
        YT_ASSERT(!chunk->IsErasure());

        TNodePtrWithReplicaInfoAndMediumIndexList result;

        const auto& replication = chunk->GetAggregatedReplication(GetChunkRequisitionRegistry());
        for (auto entry : replication) {
            auto mediumIndex = entry.GetMediumIndex();
            auto mediumPolicy = entry.Policy();
            YT_VERIFY(mediumPolicy);

            auto mediumWriteTargets = ConsistentChunkPlacement_->GetWriteTargets(chunk, mediumIndex);
            YT_VERIFY(
                mediumWriteTargets.empty() ||
                std::ssize(mediumWriteTargets) == chunk->GetPhysicalReplicationFactor(mediumIndex, GetChunkRequisitionRegistry()));

            for (auto replicaIndex = 0; replicaIndex < std::ssize(mediumWriteTargets); ++replicaIndex) {
                auto* node = mediumWriteTargets[replicaIndex];
                result.emplace_back(
                    node,
                    chunk->IsErasure() ? replicaIndex : GenericChunkReplicaIndex,
                    mediumIndex);
            }
        }

        return result;
    }

    TGlobalChunkScanDescriptor GetGlobalJournalChunkScanDescriptor(int shardIndex) const override
    {
        const auto& chunkList = JournalChunks_[shardIndex];
        return TGlobalChunkScanDescriptor{
            .FrontChunk = chunkList.GetFront(),
            .ChunkCount = chunkList.GetSize(),
            .ShardIndex = shardIndex,
        };
    }

    TGlobalChunkScanDescriptor GetGlobalBlobChunkScanDescriptor(int shardIndex) const override
    {
        const auto& chunkList = BlobChunks_[shardIndex];
        return TGlobalChunkScanDescriptor{
            .FrontChunk = chunkList.GetFront(),
            .ChunkCount = chunkList.GetSize(),
            .ShardIndex = shardIndex,
        };
    }

    // Chunks needs special care.
    TChunk* FindChunk(const TChunkId& id) const override
    {
        YT_TLOG_ALERT_IF(IsErasureChunkPartId(id), "Erasure chunk part type passed to FindChunk")
            .With("ChunkId", id);
        return ChunkMap_.Find(id);
    }

    TChunk* GetChunk(const TChunkId& id) const override
    {
        YT_TLOG_ALERT_IF(IsErasureChunkPartId(id), "Erasure chunk part type passed to GetChunk")
            .With("ChunkId", id);
        return ChunkMap_.Get(id);
    }

    const TReadOnlyEntityMap<TChunk>& Chunks() const override
    {
        return ChunkMap_;
    }

    TEntityMap<TChunk>& MutableChunks() override
    {
        return ChunkMap_;
    }

    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(ChunkView, TChunkView);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(DynamicStore, TDynamicStore);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(ChunkList, TChunkList);
    DECLARE_ENTITY_WITH_IRREGULAR_PLURAL_MAP_ACCESSORS_OVERRIDE(Medium, Media, TMedium);

    TEntityMap<TChunkList>& MutableChunkLists() override
    {
        return ChunkListMap_;
    }

    TEntityMap<TChunkView>& MutableChunkViews() override
    {
        return ChunkViewMap_;
    }

    TEntityMap<TDynamicStore>& MutableDynamicStores() override
    {
        return DynamicStoreMap_;
    }

    void SetVerboselyLogged(const TChunk* chunk, bool enable) override
    {
        auto chunkId = chunk->GetId();
        if (enable) {
            if (std::ssize(VerboselyLoggedChunks_) >= GetDynamicConfig()->MaxVerboselyLoggedChunks) {
                THROW_ERROR_EXCEPTION("Too many chunks with verbose logging enabled")
                    .With("limit", GetDynamicConfig()->MaxVerboselyLoggedChunks);
            }

            VerboselyLoggedChunks_[chunkId] = GetCurrentMutationContext()->GetTimestamp();
        } else {
            VerboselyLoggedChunks_.erase(chunkId);
        }
    }

    bool IsVerboselyLogged(const TChunk* chunk) const override
    {
        return VerboselyLoggedChunks_.contains(chunk->GetId());
    }

    void ProlongChunk(
        TChunkId chunkId,
        TChunkProlongationCookie prolongationCookie,
        TInstant prolongationInstant) override
    {
        ProlongedChunksDisplaced_ += ChunkProlongator_.ProlongChunk(
            FindChunk(chunkId),
            prolongationCookie,
            prolongationInstant);
    }

    void ExpireProlongedChunk(
        TChunkId chunkId,
        TChunkProlongationCookie prolongationCookie) override
    {
        ChunkProlongator_.ExpireProlongedChunk(chunkId, prolongationCookie);
    }

private:
    template <class T>
    class TEntityMapTypeTraits
    {
    public:
        explicit TEntityMapTypeTraits(TBootstrap* bootstrap)
            : Bootstrap_(bootstrap)
        { }

        std::unique_ptr<T> Create(TObjectId id) const
        {
            auto type = TypeFromId(id);
            const auto& objectManager = Bootstrap_->GetObjectManager();
            const auto& handler = objectManager->FindHandler(type);
            auto objectHolder = handler->InstantiateObject(id);
            return std::unique_ptr<T>(objectHolder.release()->As<T>());
        }

    private:
        TBootstrap* const Bootstrap_;
    };

    const TChunkManagerConfigPtr Config_;

    TChunkTreeBalancer ChunkTreeBalancer_;

    int MasterStoredBlobReplicaCount_ = 0;
    int MasterStoredJournalReplicaCount_ = 0;

    // COMPAT(h0pless)
    bool NeedRecomputeChunkWeightStatisticsHistogram_ = false;

    // COMPAT(aleksandra-zh)
    bool RecomputeHistoricallyNonVital_ = false;

    // COMPAT(aleksandra-zh)
    bool ClearSequoiaLastSeenReplicasOnMaster_ = false;

    // COMPAT(akozhikhov)
    bool RecomputeHunkRelatedChunkStatistics_ = false;

    // COMPAT(akozhikhov)
    bool RecomputeHunkRelatedChunkStatisticsAgain_ = false;

    // COMPAT(akozhikhov)
    bool FixHunkChunkWeightStatisticsHistogram_ = false;

    TPeriodicExecutorPtr ProfilingExecutor_;

    TBufferedProducerPtr BufferedProducer_;
    TBufferedProducerPtr DetailedBufferedProducer_;

    i64 ChunksCreated_ = 0;
    i64 ChunksDestroyed_ = 0;
    i64 ChunkViewsCreated_ = 0;
    i64 ChunkViewsDestroyed_ = 0;
    i64 ChunkListsCreated_ = 0;
    i64 ChunkListsDestroyed_ = 0;

    i64 CrpChunkCount_ = 0;

    i64 ErasureChunkCount_ = 0;
    i64 RegularChunkCount_ = 0;

    i64 ImmediateAllyReplicasAnnounced_ = 0;
    i64 DelayedAllyReplicasAnnounced_ = 0;
    i64 LazyAllyReplicasAnnounced_ = 0;
    i64 EndorsementsAdded_ = 0;
    i64 EndorsementsConfirmed_ = 0;
    i64 EndorsementCount_ = 0;

    i64 DestroyedReplicaCount_ = 0;

    i64 ProlongedChunksDisplaced_ = 0;

    TGaugeHistogram ChunkRowCountHistogram_;
    TGaugeHistogram ChunkCompressedDataSizeHistogram_;
    TGaugeHistogram ChunkUncompressedDataSizeHistogram_;
    TGaugeHistogram ChunkDataWeightHistogram_;

    TEnumIndexedArray<ESequoiaTransactionType, TSequoiaReplicaModificationProfile> SequoiaReplicaModificationProfiles_;

    TMediumMap<std::vector<i64>> ConsistentReplicaPlacementTokenDistribution_;

    TPeriodicExecutorPtr RedistributeConsistentReplicaPlacementTokensExecutor_;

    TPeriodicExecutorPtr SequoiaChunkBatchConfirmExecutor_;

    std::vector<std::pair<TReqConfirmChunk, TGuid>> WaitingConfirmRequests_;
    TPromise<void> BatchConfirmTransactionCommitPromise_;
    THashMap<NRpc::TRequestId, TError> ChunkConfirmErrors_;

    TPeriodicExecutorPtr SequoiaBatchIncrementalHeartbeatExecutor_;

    THashMap<TNodeId, std::unique_ptr<TReqModifyReplicas>> WaitingSequoiaIncrementalHeartbeatRequests_;
    int ReplicasInWaitingSequoiaIncrementalHeartbeatRequests_ = 0;
    TPromise<void> BatchSequoiaIncrementalHeartbeatPromise_;

    const TAsyncSemaphorePtr ModifySequoiaReplicasSemaphore_ = New<TAsyncSemaphore>(/*totalSlots*/ 0);
    const TAsyncSemaphorePtr ModifySequoiaReplicasPerReplicaSemaphore_ = New<TAsyncSemaphore>(/*totalSlots*/ 0, /*enableOverdraft*/ true);

    // Unlike chunk replicator and sealer, this is maintained on all
    // peers and is not cleared on epoch change.
    const TConsistentChunkPlacementPtr ConsistentChunkPlacement_;
    const TChunkPlacementPtr ChunkPlacement_;

    const IJobRegistryPtr JobRegistry_;

    const TChunkReplicatorPtr ChunkReplicator_;
    const IChunkSealerPtr ChunkSealer_;
    const IChunkAutotomizerPtr ChunkAutotomizer_;
    const TChunkMergerPtr ChunkMerger_;
    const IChunkReincarnatorPtr ChunkReincarnator_;

    const IChunkReplicaFetcherPtr ChunkReplicaFetcher_;

    const IMasterCellChunkStatisticsCollectorPtr MasterCellChunkStatisticsCollector_;

    // Global chunk lists; cf. TChunkDynamicData.
    using TGlobalChunkList = TIntrusiveLinkedList<TChunk, TChunkToLinkedListNode>;
    using TShardedGlobalChunkList = std::array<TGlobalChunkList, ChunkShardCount>;

    TShardedGlobalChunkList BlobChunks_;
    TShardedGlobalChunkList JournalChunks_;

    TPeriodicExecutorPtr SequoiaReplicaRemovalExecutor_;
    THashMap<TChunkId, int> SequoiaChunkPurgatory_;

    // Chunks with detailed logging enabled, mapped to the (deterministic)
    // mutation timestamp at which logging was enabled.
    THashMap<TChunkId, TInstant> VerboselyLoggedChunks_;

    // Transient.
    bool ChunksBeingPurged_ = false;
    bool IsFirstSequoiaReplicaRemovalIteration_ = true;
    std::atomic<bool> FetchingSequoiaChunksToRefresh_ = false;

    NHydra::TEntityMap<TChunk> ChunkMap_;
    NHydra::TEntityMap<TChunkView> ChunkViewMap_;
    NHydra::TEntityMap<TDynamicStore> DynamicStoreMap_;
    NHydra::TEntityMap<TChunkList> ChunkListMap_;

    THashSet<TChunk*> ForeignChunks_;

    NHydra::TEntityMap<TMedium, TEntityMapTypeTraits<TMedium>> MediumMap_;
    THashMap<std::string, TMedium*> NameToMediumMap_;
    TMediumMap<TMedium*> IndexToMediumMap_;
    TUsedMediumIndexSet UsedMediumIndexes_;

    TMediumId DefaultStoreMediumId_;
    TMedium* DefaultStoreMedium_ = nullptr;

    TChunkRequisitionRegistry ChunkRequisitionRegistry_;

    // Each requisition update scheduled for a chunk list should eventually be
    // converted into a number of requisition update requests scheduled for its
    // chunks. Before that conversion happens, however, the chunk list must be
    // kept alive. Each chunk list in this multiset carries additional (strong) references
    // (whose number coincides with the chunk list's multiplicity) to ensure that.
    THashMultiSet<TChunkListPtr> ChunkListsAwaitingRequisitionTraverse_;

    const ICompositeJobControllerPtr JobController_ = CreateCompositeJobController();

    std::optional<TIncrementalHeartbeatCounters> TotalIncrementalHeartbeatCounters_;

    std::queue<std::pair<TChunkId, TCpuInstant>> RecentlyConfirmedChunksByConfirmTime_;
    THashSet<TChunkId> RecentlyConfirmedChunks_;

    TChunkProlongator ChunkProlongator_;
    TPeriodicExecutorPtr TrimChunkProlongationQueueExecutor_;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    TChunkLocation* FindLocationOnConfirmation(
        TChunkId chunkId,
        TNode* node,
        const TChunkReplicaWithLocation& replica,
        bool failOnLocationByIndexAndUuidMismatch)
    {
        const auto& dataNodeTracker = Bootstrap_->GetDataNodeTracker();
        auto dataNodeTrackerDynamicConfig = GetDynamicConfig()->DataNodeTracker;
        auto shouldUseLocationIndicies = dataNodeTrackerDynamicConfig->UseLocationIndexesToSearchLocationOnConfirmation;

        auto locationIndex = replica.GetChunkLocationIndex();
        // COMPAT(cherepashka)
        auto locationUuid = replica.GetChunkLocationUuid();
        // NB: Use optional to differ existing null location case from unknown location.
        std::optional<TChunkLocation*> locationByIndex;
        std::optional<TChunkLocation*> locationByUuid;
        if (shouldUseLocationIndicies) {
            if (locationIndex != InvalidChunkLocationIndex) {
                locationByIndex = dataNodeTracker->FindChunkLocationByIndex(locationIndex);
            } else {
                YT_TLOG_ALERT("Chunk confirmation request does not have location index")
                    .With("ChunkId", chunkId)
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("LocationUuid", locationUuid);
            }
        }
        // Fallback: will find location via uuid if location by index was not found or if flag to use location indices is disabled.
        if (!shouldUseLocationIndicies || !locationByIndex.has_value()) {
            if (locationUuid == InvalidChunkLocationUuid || locationUuid == EmptyChunkLocationUuid) {
                YT_TLOG_ALERT("Chunk confirmation request does not have location UUID")
                    .With("ChunkId", chunkId)
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress());
            } else {
                locationByUuid = dataNodeTracker->FindChunkLocationByUuid(locationUuid);
                if (IsObjectAlive(locationByUuid.value())) {
                    YT_TLOG_ALERT_IF(shouldUseLocationIndicies, "Failed to find location via index, but succeeded to find via UUID")
                        .With("LocationIndex", replica.GetChunkLocationIndex())
                        .With("LocationUuid", locationUuid)
                        .With("NodeId", node->GetId())
                        .With("NodeAddress", node->GetDefaultAddress());
                }
            }
        }

        if (dataNodeTrackerDynamicConfig->CheckLocationConvergenceByIndexAndUuidOnConfirmation) {
            if (!locationByIndex.has_value()) {
                locationByIndex = dataNodeTracker->FindChunkLocationByIndex(locationIndex);
            }
            if (!locationByUuid.has_value()) {
                locationByUuid = dataNodeTracker->FindChunkLocationByUuid(locationUuid);
            }

            if (locationIndex != InvalidChunkLocationIndex && locationUuid != InvalidChunkLocationUuid && locationUuid != EmptyChunkLocationUuid && locationByIndex.value() != locationByUuid.value()) {
                YT_TLOG_ALERT("UUID and index for the same location points to different locations")
                    .With("ChunkId", chunkId)
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("LocationByIndexId", locationByIndex.value() ? locationByIndex.value()->GetId() : NullObjectId)
                    .With("LocationIndex", locationIndex)
                    .With("LocationByUuidId", locationByUuid.value() ? locationByUuid.value()->GetId() : NullObjectId)
                    .With("LocationUuid", locationUuid);

                if (failOnLocationByIndexAndUuidMismatch) {
                    THROW_ERROR_EXCEPTION("UUID and index for the same location points to different locations")
                        .With("chunk_id", chunkId)
                        .With("node_id", node->GetId())
                        .With("node_address", node->GetDefaultAddress())
                        .With("location_index", locationIndex)
                        .With("location_uuid", locationUuid)
                        .With("location_by_index_id", locationByIndex.value() ? locationByIndex.value()->GetId() : NullObjectId)
                        .With("location_by_uuid_id", locationByUuid.value() ? locationByUuid.value()->GetId() : NullObjectId);
                } else {
                    // NB: If locations mismatch and we cannot throw, better to return nullptr.
                    return nullptr;
                }
            }
        }

        TChunkLocation* location = nullptr;
        // NB: All checks and alerts were performed above.
        // If location indices in confirmation are enabled and we found corresponding location, then will use it, otherwise will use one that was found via uuid.
        if (shouldUseLocationIndicies && locationByIndex.has_value() && locationByIndex.value()) {
            location = locationByIndex.value();
        } else if (locationByUuid.has_value()) {
            location = locationByUuid.value();
        }

        if (IsObjectAlive(location)) {
            if (location->GetNode() == nullptr) {
                YT_TLOG_ALERT("Chunk location without a node encountered")
                    .With("LocationIndex", locationIndex)
                    .With("LocationUuid", locationUuid)
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress());
                return nullptr;
            }

            return location;
        }

        YT_TLOG_DEBUG("Chunk confirmation request has invalid location index or UUID")
            .With("ChunkId", chunkId)
            .With("NodeId", node->GetId())
            .With("NodeAddress", node->GetDefaultAddress())
            .With("LocationIndex", locationIndex)
            .With("LocationUuid", locationUuid);

        return nullptr;
    }

    const TIncrementalHeartbeatCounters& GetIncrementalHeartbeatCounters(TNode* node)
    {
        const auto& dynamicConfig = GetDynamicConfig();

        if (dynamicConfig->EnablePerNodeIncrementalHeartbeatProfiling) {
            auto& nodeCounters = node->IncrementalHeartbeatCounters();
            if (!nodeCounters) {
                nodeCounters.emplace(
                    ChunkServerProfiler()
                        .WithPrefix("/incremental_heartbeat")
                        .WithTag("node", node->GetDefaultAddress()));
            }
            return *nodeCounters;
        }

        if (!TotalIncrementalHeartbeatCounters_) {
            TotalIncrementalHeartbeatCounters_.emplace(ChunkServerProfiler().WithPrefix(
                "/incremental_heartbeat"));
        }
        return *TotalIncrementalHeartbeatCounters_;
    }

    void BuildOrchidYson(NYson::IYsonConsumer* consumer)
    {
        BuildYsonFluently(consumer)
            .BeginMap()
                .DoIf(DefaultStoreMedium_, [&] (auto fluent) {
                    fluent
                        .Item("requisition_registry").Value(TSerializableChunkRequisitionRegistry(Bootstrap_->GetChunkManager()));
                })
                .Item("endorsement_count").Value(EndorsementCount_)
                .Item("chunk_replicator_enabled").Value(ChunkReplicator_->IsReplicatorEnabled())
                .Item("sequoia_chunk_refresher_status").Value(ChunkReplicator_->GetSequoiaChunkRefresher()->GetStatus())
                .Item("verbosely_logged_chunks").DoListFor(VerboselyLoggedChunks_, [&] (auto fluent, const auto& pair) {
                    fluent.Item().Value(pair.first);
                })
                .Do([&] (auto fluent) {
                    ChunkProlongator_.BuildOrchidYson(fluent);
                })
            .EndMap();
    }

    const TDynamicChunkManagerConfigPtr& GetDynamicConfig() const
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->ChunkManager;
    }

    bool IsConsistentChunkPlacementEnabled() const
    {
        return GetDynamicConfig()->ConsistentReplicaPlacement->Enable;
    }

    TChunk* DoCreateChunk(EObjectType chunkType)
    {
        auto id = Bootstrap_->GetObjectManager()->GenerateId(chunkType);
        return DoCreateChunk(id);
    }

    TChunk* DoCreateChunk(TChunkId chunkId)
    {
        auto chunkHolder = TPoolAllocator::New<TChunk>(chunkId);
        auto* chunk = ChunkMap_.Insert(chunkId, std::move(chunkHolder));

        RegisterChunk(chunk);
        chunk->RefUsedRequisitions(GetChunkRequisitionRegistry());
        ++ChunksCreated_;

        MasterCellChunkStatisticsCollector_->OnChunkCreated(chunk);

        return chunk;
    }

    TChunkList* DoCreateChunkList(EChunkListKind kind)
    {
        ++ChunkListsCreated_;
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::ChunkList);
        auto chunkListHolder = TPoolAllocator::New<TChunkList>(id);
        auto* chunkList = ChunkListMap_.Insert(id, std::move(chunkListHolder));
        chunkList->SetKind(kind);
        return chunkList;
    }

    void UpdateChunkWeightStatisticsHistogram(const TChunk* chunk, bool add)
    {
        YT_VERIFY(HasHydraContext());

        if (!chunk->IsBlob() || !chunk->IsConfirmed() || chunk->IsForeign()) {
            return;
        }

        i64 rowCount = 0;
        i64 compressedDataSize;
        i64 uncompressedDataSize;
        i64 dataWeight;
        if (IsHunkChunkFormat(chunk->GetChunkFormat())) {
            // NB: We just set compressed data size to all the three fields because it does not change
            // depending on referenced part and it is good enough for the purposes of the histograms.
            compressedDataSize = chunk->GetCompressedDataSize();
            uncompressedDataSize = compressedDataSize;
            dataWeight = compressedDataSize;

            auto isCompressionDictionary = chunk->ChunkMeta()->GetExtension<TMiscExt>().has_dictionary_compression_policy();
            auto transaction = chunk->GetStagingTransaction();
            auto isRemoteCopyResult = transaction && transaction->FindAttribute("operation_id");

            auto doAlert = [&] {
                YT_TLOG_ALERT_UNLESS(
                    FixHunkChunkWeightStatisticsHistogram_ && Bootstrap_->GetHydraFacade()->GetHydraManager()->IsRecovery(),
                    "Encountered hunk chunk in unexpected state upon updating chunk weight statistics histogram")
                    .With("Add", add)
                    .With("ChunkId", chunk->GetId())
                    .With("IsDictionary", isCompressionDictionary)
                    .With("TransactionId", (transaction ? transaction->GetId() : NullTransactionId))
                    .With("IsRemoteCopyResult", isRemoteCopyResult)
                    .With("DataWeight", chunk->GetDataWeight())
                    .With("UncompressedDataSize", chunk->GetUncompressedDataSize())
                    .With("CompressedDataSize", chunk->GetCompressedDataSize())
                    .With("RefCount", chunk->GetObjectRefCounter());
            };

            // Drop after resolving YT-28522.
            if (add) {
                if (isCompressionDictionary || isRemoteCopyResult) {
                    if (chunk->GetUncompressedDataSize() != 0 || chunk->GetDataWeight() != 0) {
                        doAlert();
                    }
                } else{
                    if (chunk->GetUncompressedDataSize() != chunk->GetCompressedDataSize()) {
                        doAlert();
                    }
                }

                if (chunk->GetObjectRefCounter() < 1) {
                    doAlert();
                }
            } else {
                if (chunk->GetUncompressedDataSize() != 0 ||
                    chunk->GetObjectRefCounter() > 0)
                {
                    doAlert();
                }
            }
        } else {
            rowCount = chunk->GetRowCount();
            compressedDataSize = chunk->GetCompressedDataSize();
            uncompressedDataSize = chunk->GetUncompressedDataSize();
            dataWeight = chunk->GetDataWeight();
        }

        if (add) {
            ChunkRowCountHistogram_.Add(rowCount, 1);
            ChunkCompressedDataSizeHistogram_.Add(compressedDataSize, 1);
            ChunkUncompressedDataSizeHistogram_.Add(uncompressedDataSize, 1);
            ChunkDataWeightHistogram_.Add(dataWeight, 1);
        } else {
            ChunkRowCountHistogram_.Remove(rowCount, 1);
            ChunkCompressedDataSizeHistogram_.Remove(compressedDataSize, 1);
            ChunkUncompressedDataSizeHistogram_.Remove(uncompressedDataSize, 1);
            ChunkDataWeightHistogram_.Remove(dataWeight, 1);
        }
    }

    TChunkView* DoCreateChunkView(TChunkTree* underlyingTree, TChunkViewModifier modifier)
    {
        auto treeType = underlyingTree->GetType();
        YT_VERIFY(IsBlobChunkType(treeType) || IsDynamicTabletStoreType(treeType));

        ++ChunkViewsCreated_;
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::ChunkView);
        auto chunkViewHolder = TPoolAllocator::New<TChunkView>(id);
        auto* chunkView = ChunkViewMap_.Insert(id, std::move(chunkViewHolder));

        chunkView->SetUnderlyingTree(underlyingTree);
        SetChunkTreeParent(chunkView, underlyingTree);

        if (modifier.GetTransactionId()) {
            auto& transactionManager = Bootstrap_->GetTransactionManager();
            transactionManager->CreateOrRefTimestampHolder(modifier.GetTransactionId());
        }

        chunkView->Modifier() = std::move(modifier);
        Bootstrap_->GetObjectManager()->RefObject(underlyingTree);

        return chunkView;
    }

    TDynamicStore* DoCreateDynamicStore(TDynamicStoreId storeId, TTablet* tablet)
    {
        auto holder = TPoolAllocator::New<TDynamicStore>(storeId);
        auto* dynamicStore = DynamicStoreMap_.Insert(storeId, std::move(holder));
        dynamicStore->SetTablet(tablet);
        return dynamicStore;
    }

    void OnNodeRegistered(TNode* node)
    {
        const auto& config = GetDynamicConfig();
        if (config->RefreshNodeOnRegistered) {
            ScheduleNodeRefresh(node);
        }
    }

    void OnNodeOnline(TNode* node)
    {
        const auto& config = GetDynamicConfig();
        if (config->RefreshNodeOnOnline) {
            ScheduleNodeRefresh(node);
        }
    }

    void OnNodeUnregisteredOrRestarted(TNode* node)
    {
        ChunkPlacement_->OnNodeUnregistered(node);

        YT_VERIFY(!node->ReportedDataNodeHeartbeat());
        OnMaybeNodeWriteTargetValidityChanged(
            node,
            EWriteTargetValidityChange::ReportedDataNodeHeartbeat);

        auto jobs = JobRegistry_->GetNodeJobs(node->GetDefaultAddress());
        for (const auto& job : jobs) {
            AbortAndRemoveJob(job);
        }

        ChunkReplicator_->OnNodeUnregistered(node);

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        node->Reset(nodeTracker);
    }

    void OnNodeUnregistered(TNode* node)
    {
        OnNodeUnregisteredOrRestarted(node);
    }

    void OnNodeRestarted(TNode* node)
    {
        YT_VERIFY(HasMutationContext());

        OnNodeUnregisteredOrRestarted(node);
        for (auto location : node->ChunkLocations()) {
            // All requests for the node are lost, so we should reset endorsements.
            DiscardEndorsements(location);
        }
        ChunkReplicator_->OnNodeDisposedOrRestarted(node);
        // Now the following fields should be reset:
        // * All SessionHints
        // * ChunkPushReplicationQueues
        // * ChunkPullReplicationQueues
        // * PushReplicationTargetNodeIds
        // * LoadFactorIterators
        // * AwaitingHeartbeatChunkIds
        // * RemovalJobScheduledChunkIds
        // For these chunks refresh will be scheduled and they will be removed from RemovalLockedChunkIds
        // * location->ChunkRemovalQueue
        // * location->ChunkSealQueue
        // * location->ReplicaEndorsements

        // We do not reset following fields:
        // * ChunkLocations
        // We need to keep all replicas and some other fields for them.
        // * location->Replicas
        // We will iterate over them during initial heartbeats and process removed and added ones.
        // * Sequoia chunk_replicas and location_replicas
        // We will iterate over them during initial heartbeats and process removed and added ones.
        // * Sequoia unapproved_chunk_replicas
        // These replicas will either appear during the initial heartbeat, or will be removed by ttl.
        // * location->DestroyedReplicas
        // This field is not reset only for optimization purpose.
        // In initial heartbeat all destroyed replicas that are still stored on node will be processed in initial heartbeats.
        // The replicas that are stored in master will be added to DestroyedReplicas.
        // For Sequoia replicas, all dead Sequoia replicas should already be in purgatory and will be processed by it.
        // Sequoia replicas that are already removed from Sequoia will be added to Sequoia and refresh queue and later will be processed by purgatory.
        // * location->UnapprovedReplicas
        // Some unapproved replicas may be already stored by node and will become approved in initial heartbeat.
        // When node will send heartbeats, we will iterate through all stored on master unapproved replicas and remove expired ones.

        // We also do not abort all jobs associated with node.
        // All jobs that were scheduled before node restart will not appear in job heartbeat and will be aborted.
    }

    void OnNodeDecommissionChanged(TNode* node)
    {
        OnMaybeNodeWriteTargetValidityChanged(
            node,
            EWriteTargetValidityChange::Decommissioned);

        OnNodeChanged(node);
    }

    void OnNodeDisableWriteSessionsChanged(TNode* node)
    {
        OnMaybeNodeWriteTargetValidityChanged(
            node,
            EWriteTargetValidityChange::WriteSessionsDisabled);
    }

    void OnNodePendingRestartChanged(TNode* node)
    {
        if (node->ReportedDataNodeHeartbeat()) {
            // This might be heavy.
            ScheduleNodeRefresh(node);
        }
    }

    void DisposeNode(TNode* node) override
    {
        YT_VERIFY(HasMutationContext());

        ChunkReplicator_->OnNodeUnregistered(node);

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        node->Reset(nodeTracker);

        for (auto location : node->ChunkLocations()) {
            DiscardEndorsements(location);

            // TODO(aleksandra-zh): maybe all of this is normal for some reason and we should just dispose it, idk
            if (!location->Replicas().empty()) {
                YT_TLOG_ALERT("Cleared location still has replicas")
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("LocationMediumIndex", location->GetEffectiveMediumIndex())
                    .With("ReplicasCount", location->Replicas().size());
                DisposeLocation(location);
            }
            if (!location->UnapprovedReplicas().empty()) {
                YT_TLOG_ALERT("Cleared location still has unapproved replicas")
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("LocationMediumIndex", location->GetEffectiveMediumIndex())
                    .With("UnapprovedReplicasCount", location->UnapprovedReplicas().size());
                DisposeLocation(location);
            }
            if (auto count = location->GetDestroyedReplicasCount()) {
                YT_TLOG_ALERT("Cleared location still has destroyed replicas")
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("LocationMediumIndex", location->GetEffectiveMediumIndex())
                    .With("DestroyedReplicasCount", count);
                DisposeLocation(location);
            }
        }

        ChunkPlacement_->OnNodeDisposed(node);

        ChunkReplicator_->OnNodeDisposedOrRestarted(node);
    }

    void DisposeLocation(TChunkLocation* location) override
    {
        YT_VERIFY(HasMutationContext());

        auto mediumIndex = location->GetEffectiveMediumIndex();
        const auto* medium = FindMediumByIndex(mediumIndex);
        if (!IsObjectAlive(medium)) {
            return;
        }

        for (auto replica : location->Replicas()) {
            auto* chunk = replica.GetPtr();

            TChunkPtrWithReplicaIndex replicaWithoutState(replica);
            bool approved = !location->HasUnapprovedReplica(replicaWithoutState);
            RemoveChunkReplica(
                location,
                replicaWithoutState,
                ERemoveReplicaReason::NodeDisposed,
                approved);

            auto chunkId = chunk->GetId();
            if (approved && ShouldStoreChunkInSequoia(chunkId)) {
                YT_TLOG_ALERT("Removing Sequoia replica in a non-Sequoia way")
                    .With("ChunkId", chunkId)
                    .With("LocationUuid", location->GetUuid())
                    .With("LocationIndex", location->GetIndex());
            }

            if (chunk->IsBlob()) {
                ScheduleEndorsement(chunk);
            }
        }

        for (const auto& destroyedReplicasSet : location->DestroyedReplicas()) {
            for (auto replica : destroyedReplicasSet) {
                auto chunkId = replica.Id;
                if (ShouldStoreChunkInSequoia(chunkId)) {
                    YT_TLOG_INFO("Removing destroyed Sequoia replica in a non-Sequoia way")
                        .With("ChunkId", chunkId)
                        .With("LocationUuid", location->GetUuid())
                        .With("LocationIndex", location->GetIndex());
                }
            }
        }

        DestroyedReplicaCount_ -= location->GetDestroyedReplicasCount();

        location->ClearReplicas();
    }

    void OnNodeChanged(TNode* node)
    {
        if (node->ReportedDataNodeHeartbeat()) {
            ScheduleNodeRefresh(node);
        }

        ChunkPlacement_->OnNodeUpdated(node);
    }

    void OnNodeHostChanged(TNode* node, THost* /*oldHost*/)
    {
        OnNodeChanged(node);
    }

    void OnNodeRackChanged(TNode* node, TRack* /*oldRack*/)
    {
        OnNodeChanged(node);
    }

    void OnNodeDataCenterChanged(TNode* node, TDataCenter* /*oldDataCenter*/)
    {
        OnNodeChanged(node);
    }

    void OnDataCenterChanged(TDataCenter* dataCenter)
    {
        ChunkPlacement_->OnDataCenterChanged(dataCenter);
    }

    void OnMaybeNodeWriteTargetValidityChanged(TNode* node, EWriteTargetValidityChange change)
    {
        auto isValidWriteTarget = node->IsValidWriteTarget();
        auto wasValidWriteTarget = node->WasValidWriteTarget(change);
        if (isValidWriteTarget == wasValidWriteTarget) {
            return;
        }

        std::vector<TChunk*> affectedChunks;
        if (isValidWriteTarget) {
            affectedChunks = ConsistentChunkPlacement_->AddNode(node);
        } else {
            affectedChunks = ConsistentChunkPlacement_->RemoveNode(node);

            node->ConsistentReplicaPlacementTokenCount().clear();
        }

        ScheduleConsistentlyPlacedChunkRefresh(affectedChunks);
    }

    bool IsExactlyReplicatedByApprovedReplicas(const TChunk* chunk)
    {
        YT_VERIFY(chunk->IsBlob());

        int physicalReplicaCount = chunk->GetAggregatedPhysicalReplicationFactor(
            GetChunkRequisitionRegistry());
        int approvedReplicaCount = chunk->GetApprovedReplicaCount();

        return physicalReplicaCount == approvedReplicaCount;
    }

    void DiscardEndorsements(TChunkLocation* location)
    {
        // This node might be the last replica for some chunks.
        for (auto [chunk, revision] : location->ReplicaEndorsements()) {
            YT_VERIFY(chunk->GetLocationWithEndorsement() == location);
            chunk->SetLocationWithEndorsement(nullptr);
        }
        EndorsementCount_ -= ssize(location->ReplicaEndorsements());
        location->ReplicaEndorsements().clear();
    }

    bool IsClusterStableEnoughForImmediateReplicaAnnounces() const
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        const auto& statistics = multicellManager->GetClusterStatistics();

        const auto& globalConfig = GetDynamicConfig();
        const auto& specificConfig = globalConfig->AllyReplicaManager;

        int safeOnlineNodeCount = specificConfig->SafeOnlineNodeCount.value_or(
            globalConfig->SafeOnlineNodeCount);
        if (statistics.online_node_count() < safeOnlineNodeCount) {
            return false;
        }

        int safeLostChunkCount = specificConfig->SafeLostChunkCount.value_or(
            globalConfig->SafeLostChunkCount);
        if (statistics.lost_vital_chunk_count() > safeLostChunkCount) {
            return false;
        }

        return true;
    }

    void OnLocationMaintenanceUpdated(TChunkLocation* location, EMaintenanceType type) override
    {
        switch (type) {
            case EMaintenanceType::Decommission:
                OnLocationDecommissionUpdated(location);
                break;
            case EMaintenanceType::DisableWriteSessions:
                // Heartbeat responses carry the current write restriction to the node.
                break;
            default:
                YT_TLOG_ALERT_AND_THROW("Invalid maintenance type")
                    .With("Type", type);
        }

        auto node = location->GetNode();
        if (IsObjectAlive(node) && node->ReportedDataNodeHeartbeat()) {
            UpdateNodeConsistentReplicaPlacementTokens(node);
        }
    }

    void OnLocationDecommissionUpdated(TChunkLocation* location)
    {
        auto node = location->GetNode();
        if (IsObjectAlive(node) && node->ReportedDataNodeHeartbeat()) {
            ChunkReplicator_->ScheduleLocationRefresh(location);
        }
    }

    template <class TResponse>
    void SetAnnounceReplicaRequests(
        TResponse* response,
        TRange<TChunkLocationRawPtr> locationDirectory,
        const std::vector<TChunk*>& chunks)
    {
        auto* replicaAnnouncements = response->mutable_replica_announcements();
        bool clusterIsStableEnough = IsClusterStableEnoughForImmediateReplicaAnnounces();
        if (Bootstrap_->IsPrimaryMaster()) {
            replicaAnnouncements->set_enable_lazy_replica_announcements(clusterIsStableEnough);
        }

        auto* announcements = replicaAnnouncements->mutable_non_sequoia_announcements();
        announcements->set_revision(ToProto(GetCurrentMutationContext()->GetVersion().ToRevision()));

        auto onChunk = [&] (TChunk* chunk, bool confirmationNeeded) {
            // Fast path: no need to announce replicas of chunks with RF=1.
            if (!chunk->IsErasure() &&
                chunk->GetAggregatedPhysicalReplicationFactor(GetChunkRequisitionRegistry()) <= 1)
            {
                return;
            }

            auto* request = announcements->add_replica_announcement_requests();
            ToProto(request->mutable_chunk_id(), chunk->GetId());
            // We may have replicas from non-online nodes here.
            ToProto(request->mutable_replicas(), chunk->GetStoredReplicaList(/*includeNonOnlineReplicas*/ true));
            request->set_confirmation_needed(confirmationNeeded);

            if (!clusterIsStableEnough) {
                request->set_lazy(true);
                ++LazyAllyReplicasAnnounced_;
            } else if (!IsExactlyReplicatedByApprovedReplicas(chunk)) {
                const auto& dynamicConfig = GetDynamicConfig()->AllyReplicaManager;
                request->set_delay(ToProto(
                    dynamicConfig->UnderreplicatedChunkAnnouncementRequestDelay));
                ++DelayedAllyReplicasAnnounced_;
            } else {
                ++ImmediateAllyReplicasAnnounced_;
            }
        };

        for (auto* chunk : chunks) {
            onChunk(chunk, false);
        }

        if (clusterIsStableEnough) {
            auto currentRevision = GetCurrentMutationContext()->GetVersion().ToRevision();
            for (auto location : locationDirectory) {
                for (auto& [chunk, revision] : location->ReplicaEndorsements()) {
                    revision = currentRevision;
                    onChunk(chunk, true);
                }
            }
        }
    }

    // COMPAT(danilalexeev): YT-23781.
    void ProcessFullDataNodeHeartbeat(
        TNode* node,
        NDataNodeTrackerClient::NProto::TReqFullHeartbeat* request,
        NDataNodeTrackerClient::NProto::TRspFullHeartbeat* response) override
    {
        const auto& dataNodeTracker = Bootstrap_->GetDataNodeTracker();

        for (const auto& stats : request->per_location_chunk_counts()) {
            auto locationUuid = FromProto<TChunkLocationUuid>(stats.location_uuid());
            auto* location = dataNodeTracker->GetChunkLocationByUuid(locationUuid);
            location->ReserveReplicas(stats.chunk_count());
        }

        auto announceReplicaRequests = ProcessAddedReplicas(
            node,
            request->chunks(),
            /*incremental*/ false);

        SetAnnounceReplicaRequests(response, node->ChunkLocations(), announceReplicaRequests);

        for (auto location : node->ChunkLocations()) {
            location->SetState(EChunkLocationState::Online);
        }

        FinalizeDataNodeFullHeartbeatSession(node);
    }

    void ProcessLocationFullDataNodeHeartbeat(
        TNode* node,
        NDataNodeTrackerClient::NProto::TReqLocationFullHeartbeat* request,
        NDataNodeTrackerClient::NProto::TRspLocationFullHeartbeat* response) override
    {
        const auto& dataNodeTracker = Bootstrap_->GetDataNodeTracker();

        auto locationUuid = FromProto<TChunkLocationUuid>(request->location_uuid());
        // We've checked everything in TDataNodeTracker::HydraProcessLocationFullHeartbeat.
        auto* location = dataNodeTracker->GetChunkLocationByUuid(locationUuid);

        if (request->is_validation()) {
            ValidateLocationNonSequoiaReplicasEqual(node, location, request->chunks());
            return;
        }

        std::vector<TChunk*> announceReplicaRequests;
        if (location->GetState() == EChunkLocationState::Restarted) {
            announceReplicaRequests = ProcessRestartedLocationNonSequoiaReplicas(node, location, request->chunks());
        } else {
            location->ReserveReplicas(request->chunks_size());
            location->SetState(EChunkLocationState::Online);

            announceReplicaRequests = ProcessAddedReplicas(
                node,
                request->chunks(),
                /*incremental*/ false);
        }

        SetAnnounceReplicaRequests(
            response,
            {TChunkLocationRawPtr(location)},
            announceReplicaRequests);
    }

    void ProcessDataNodeLocationsInFinalizeHeartbeat(
        TNode* node,
        const std::vector<TChunkLocationUuid>& reportedLocationUuids) override
    {
        for (const auto& location : node->ChunkLocations()) {
            if (!std::ranges::binary_search(reportedLocationUuids, location->GetUuid())) {
                if (location->GetState() == EChunkLocationState::Restarted) {
                    // This location was not reported by per location heartbeat, but is restarted.
                    // We have already cleaned up Sequoia chunks in TDataNodeTracker::FinalizeFullHeartbeatSession.
                    // Now we need to clean up non Sequoia chunks and set location to online state.
                    ProcessRestartedLocationNonSequoiaReplicas(node, location, std::vector<TChunkAddInfo>());
                } else if (location->GetState() == EChunkLocationState::Registered) {
                    // This location was not reported by per location heartbeats.
                    // So we need to manually set location state to online.
                    location->SetState(EChunkLocationState::Online);
                }
            } else if (location->GetState() != EChunkLocationState::Online) {
                // All locations that are present in statistics must be already reported in per locations heartbeats.
                // We should have already checked such locations in TDataNodeTracker::FinalizeFullHeartbeatSession.
                if (GetDynamicConfig()->DataNodeTracker->VerifyAllLocationsAreReportedInFullHeartbeats ||
                    location->GetState() == EChunkLocationState::Restarted) {
                    THROW_ERROR_EXCEPTION(
                        "Node has not reported all locations, location %v has %Qlv state",
                        location->GetUuid(),
                        location->GetState());
                } else {
                    // COMPAT(grphil) remove after all nodes are updated to fresh 25.3
                    location->SetState(EChunkLocationState::Online);
                }
            }
        }
        if (node->GetLocalState() == ENodeState::Restarted) {
            // Now all locations are processed and online, so we can change node state to registered.
            const auto& nodeTracker = Bootstrap_->GetNodeTracker();
            nodeTracker->SetNodeLocalState(node, ENodeState::Registered);
            nodeTracker->CheckNodeOnline(node);
        }
    }

    void FinalizeDataNodeFullHeartbeatSession(TNode* node) noexcept override
    {
        for (const auto& location : node->ChunkLocations()) {
            // The node may turn online at this point, so all locations should have been checked before.
            if (location->GetState() != EChunkLocationState::Online) {
                YT_TLOG_ALERT("Data node has location with non online state")
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("LocationId", location->GetId())
                    .With("LocationState", location->GetState());
            }
        }

        ChunkPlacement_->OnNodeRegistered(node);
        ChunkPlacement_->OnNodeUpdated(node);

        // Calculating the exact CRP token count for a node is hard because it
        // requires analyzing total space distribution for all nodes. This is
        // done periodically. In the meantime, use an estimate based on the
        // distribution generated by recent recalculation.
        node->ConsistentReplicaPlacementTokenCount().clear();
        if (node->IsValidWriteTarget()) {
            for (auto [mediumIndex, totalSpace] : node->TotalSpace()) {
                if (!IsValidConsistentReplicaPlacementTarget(node, mediumIndex)) {
                    continue;
                }
                auto tokenCount = EstimateNodeConsistentReplicaPlacementTokenCount(node, mediumIndex);
                YT_VERIFY(tokenCount > 0);
                node->ConsistentReplicaPlacementTokenCount()[mediumIndex] = tokenCount;
            }
        }

        YT_VERIFY(node->ReportedDataNodeHeartbeat());
        OnMaybeNodeWriteTargetValidityChanged(
            node,
            EWriteTargetValidityChange::ReportedDataNodeHeartbeat);
    }

    void ScheduleEndorsement(TChunk* chunk)
    {
        if (!chunk->GetEndorsementRequired()) {
            chunk->SetEndorsementRequired(true);
            ScheduleChunkRefresh(chunk);
        }
    }

    void RegisterEndorsement(TChunk* chunk)
    {
        TChunkLocation* locationWithMaxId = nullptr;

        // We may have replicas from non-online nodes here.
        for (auto replica : chunk->GetStoredReplicaList(/*includeNonOnlineReplicas*/ true)) {
            auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
            if (!locationReplica) {
                continue;
            }
            auto* medium = FindMediumByIndex(replica.GetEffectiveMediumIndex());
            if (!medium) {
                continue;
            }

            // We do not care about approvedness.
            auto location = locationReplica->AsChunkLocationPtr();
            if (!locationWithMaxId || location->GetId() > locationWithMaxId->GetId()) {
                locationWithMaxId = location;
            }
        }

        if (!locationWithMaxId) {
            return;
        }

        if (auto* formerLocation = chunk->GetLocationWithEndorsement()) {
            if (formerLocation == locationWithMaxId) {
                // If there is an in-flight request to the node that is waiting for
                // confirmation, we should treat it as outdated and send a new one.
                auto& revision = GetOrCrash(formerLocation->ReplicaEndorsements(), chunk);
                if (revision) {
                    revision = NullRevision;
                }

                return;
            }

            EraseOrCrash(formerLocation->ReplicaEndorsements(), chunk);
            --EndorsementCount_;
        }

        chunk->SetLocationWithEndorsement(locationWithMaxId);
        locationWithMaxId->ReplicaEndorsements().emplace(chunk, NullRevision);
        ++EndorsementsAdded_;
        ++EndorsementCount_;

        YT_TLOG_TRACE("Chunk replica endorsement added")
            .With("ChunkId", chunk->GetId())
            .With("NodeAddress", locationWithMaxId->GetNode()->GetDefaultAddress())
            .With("LocationUuid", locationWithMaxId->GetUuid())
            .With("LocationIndex", locationWithMaxId->GetIndex());
    }

    void RemoveEndorsement(TChunk* chunk, TChunkLocation* location)
    {
        if (chunk->GetLocationWithEndorsement() != location) {
            return;
        }
        EraseOrCrash(location->ReplicaEndorsements(), chunk);
        chunk->SetLocationWithEndorsement(nullptr);
        --EndorsementCount_;
    }

    bool ShouldStoreChunkInSequoia(TChunkId chunkId)
    {
        auto chunkSequoiaConfig = GetChunkSequoiaConfig(chunkId, GetDynamicConfig()->SequoiaChunkReplicas);
        return chunkSequoiaConfig.StoreInSequoia;
    }

    void DoValidatePrepareModifyReplicas(const TReqModifyReplicas& request)
    {
        const auto& sequoiaReplicasConfig = GetDynamicConfig()->SequoiaChunkReplicas;
        if (!sequoiaReplicasConfig->Enable) {
            YT_TLOG_ALERT_AND_THROW("Sequoia replicas modification is called while Sequoia chunk replicas are disabled");
        }

        auto nodeId = FromProto<TNodeId>(request.node_id());

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        auto* node = nodeTracker->GetNodeOrThrow(nodeId);

        ValidateHeartbeatRegistrationRevision(
            node,
            FromProto<TRevision>(request.registration_revision()));

        if (!request.caused_by_node_disposal()) {
            node->ValidateRegistered();
        }

        if (request.is_incremental_heartbeat() || request.caused_by_validation()) {
            if (!node->ReportedDataNodeHeartbeat()) {
                THROW_ERROR_EXCEPTION(
                    NNodeTrackerClient::EErrorCode::InvalidState,
                    "Cannot process an incremental data node heartbeat or validation heartbeat until full data node heartbeat is sent "
                    "(IsIncremental: %v, IsValidation: %v)",
                    request.is_incremental_heartbeat(),
                    request.caused_by_validation());
            }
        }
    }

    void ValidateHeartbeatRegistrationRevision(
        const TNode* node,
        TRevision receivedRevision) const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& config = GetDynamicConfig()->DataNodeTracker;
        if (config->Testing->SuppressRegistrationRevisionValidation) {
            return;
        }

        auto expectedRevision = node->GetRegistrationRevision();
        if (receivedRevision == expectedRevision) {
            return;
        }

        bool enforceValidation = config->EnableRegistrationRevisionValidation;
        if (!enforceValidation || receivedRevision > expectedRevision) {
            YT_TLOG_ALERT("Data node heartbeat registration revision mismatch")
                .With("NodeId", node->GetId())
                .With("NodeAddress", node->GetDefaultAddress())
                .With("ExpectedRegistrationRevision", expectedRevision)
                .With("ReceivedRegistrationRevision", receivedRevision);
        }

        if (!enforceValidation) {
            return;
        }

        THROW_ERROR_EXCEPTION(
            NNodeTrackerClient::EErrorCode::InvalidState,
            "Data node heartbeat belongs to an outdated registration")
            .With("node_id", node->GetId())
            .With("node_address", node->GetDefaultAddress())
            .With("expected_registration_revision", expectedRevision)
            .With("received_registration_revision", receivedRevision);
    }

    void DoPrepareModifyReplicas(const TReqModifyReplicas& request)
    {
        auto nodeId = FromProto<TNodeId>(request.node_id());

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        auto* node = nodeTracker->FindNode(nodeId);

        YT_VERIFY(node);

        Y_UNUSED(ProcessAddedReplicas(
            node,
            request.added_chunks(),
            request.is_incremental_heartbeat()));

        ProcessRemovedReplicas(
            node,
            request.removed_chunks(),
            // TODO(danilalexeev or aleksandra-zh): Make this uniform.
            request.caused_by_node_disposal()
                ? ERemoveReplicaReason::SequoiaNodeDisposed
                : ERemoveReplicaReason::SequoiaModified);
    }

    void HydraPrepareModifyReplicas(
        TTransaction* /*transaction*/,
        TReqModifyReplicas* request,
        const NTransactionSupervisor::TTransactionPrepareOptions& options)
    {
        YT_VERIFY(options.Persistent);
        YT_VERIFY(options.LatePrepare);

        DoValidatePrepareModifyReplicas(*request);
        DoPrepareModifyReplicas(*request);
    }

    void HydraPrepareModifyReplicasBatch(
        TTransaction* /*transaction*/,
        TReqModifyReplicasBatch* batchRequest,
        const NTransactionSupervisor::TTransactionPrepareOptions& options)
    {
        YT_VERIFY(options.Persistent);
        YT_VERIFY(options.LatePrepare);

        for (const auto& request : batchRequest->requests()) {
            DoValidatePrepareModifyReplicas(request);
        }

        for (const auto& request : batchRequest->requests()) {
            DoPrepareModifyReplicas(request);
        }
    }

    void OnSequoiaReplicaConfirm()
    {
        if (WaitingConfirmRequests_.empty()) {
            return;
        }

        auto promise = std::exchange(BatchConfirmTransactionCommitPromise_, NewPromise<void>());
        YT_TLOG_ALERT_IF(promise.IsSet(), "Chunk confirmation promise is already set")
            .With("Result", promise.TryGet());
        auto requests = std::exchange(WaitingConfirmRequests_, std::vector<std::pair<TReqConfirmChunk, TGuid>>());

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        // COMPAT(cherepashka): remove this after 25.4.
        THashMap<TChunkId, std::vector<TChunkReplicaWithLocationIndexAndState>> sequoiaChunkReplicas;
        for (const auto& [request, id] : requests) {
            auto chunkId = FromProto<TChunkId>(request.chunk_id());

            for (const auto& protoReplica : request.replicas()) {
                auto replica = FromProto<TChunkReplicaWithLocation>(protoReplica);
                auto nodeId = replica.GetNodeId();
                auto locationIndex = replica.GetChunkLocationIndex();
                auto useLocationIndexesInSequoiaChunkConfirmation = GetDynamicConfig()->DataNodeTracker->UseLocationIndexesInSequoiaChunkConfirmation;
                if (!useLocationIndexesInSequoiaChunkConfirmation || locationIndex == InvalidChunkLocationIndex) {
                    YT_TLOG_ALERT_IF(useLocationIndexesInSequoiaChunkConfirmation, "Sequoia chunk replica confirmation is missing location index")
                        .With("ChunkId", chunkId)
                        .With("LocationUuid", replica.GetChunkLocationUuid())
                        .With("NodeId", nodeId);
                    auto* node = nodeTracker->FindNode(nodeId);
                    if (!IsObjectAlive(node)) {
                        continue;
                    }

                    auto* location = FindLocationOnConfirmation(chunkId, node, replica, /*failOnLocationByIndexAndUuidMismatch*/ false);
                    if (!IsObjectAlive(location)) {
                        continue;
                    }
                    locationIndex = location->GetIndex();
                }

                TChunkReplicaWithLocationIndexAndState replicaWithLocationIndex(
                    nodeId,
                    replica.GetReplicaIndex(),
                    locationIndex,
                    IsJournalChunkId(chunkId) ? EChunkReplicaState::Active : EChunkReplicaState::Generic);
                sequoiaChunkReplicas[chunkId].push_back(replicaWithLocationIndex);
            }
        }

        auto future = Bootstrap_
            ->GetRootSequoiaClient()
            ->StartTransaction(
                ESequoiaTransactionType::ChunkConfirmation,
                {.CellTag = Bootstrap_->GetCellTag()})
            .Apply(BIND([=,
                config = CopySequoiaChunkReplicasConfig(GetDynamicConfig()->SequoiaChunkReplicas),
                requests = std::move(requests),
                sequoiaChunkReplicas = std::move(sequoiaChunkReplicas),
                this,
                this_ = MakeStrong(this)
            ] (const ISequoiaTransactionPtr& transaction) mutable {
                // TODO(aleksandra-zh): validate requests are the same for the same chunks.
                // sequoiaChunkReplicas might actually contain replicas from separate confirm requests,
                // I hope they are the same and I am okay with this for now.
                SortUniqueBy(requests, [] (const auto& request) {
                    return FromProto<TChunkId>(request.first.chunk_id());
                });

                NProto::TReqConfirmMultipleChunks confirmChunksRequest;
                for (const auto& [request, id] : requests) {
                    auto* chunkConfirmation = confirmChunksRequest.add_chunk_confirmations();
                    *chunkConfirmation->mutable_chunk_id() = request.chunk_id();

                    auto chunkId = FromProto<TChunkId>(request.chunk_id());
                    auto chunkSequoiaConfig = GetChunkSequoiaConfig(chunkId, config);
                    if (chunkSequoiaConfig.StoreSequoiaReplicasOnMaster) {
                        *chunkConfirmation->mutable_replicas() = std::move(request.replicas());
                    }
                    *chunkConfirmation->mutable_chunk_meta() = std::move(request.chunk_meta());
                    *chunkConfirmation->mutable_chunk_info() = std::move(request.chunk_info());
                    *chunkConfirmation->mutable_schema_id() = request.schema_id();
                    ToProto(chunkConfirmation->mutable_request_id(), id);

                    auto it = sequoiaChunkReplicas.find(chunkId);
                    const auto& replicas = it == sequoiaChunkReplicas.end() ? std::vector<TChunkReplicaWithLocationIndexAndState>() : it->second;

                    NRecords::TUnapprovedChunkReplicas chunkReplicas{
                        .Key = {
                            .ChunkId = chunkId,
                        },
                        .StoredReplicas = GetReplicasYson(replicas, {}),
                        .ConfirmationTime = TInstant::Now(),
                    };
                    transaction->WriteRow(
                        chunkReplicas,
                        NTableClient::ELockType::SharedWrite,
                        NTableClient::EValueFlags::Aggregate);
                }
                transaction->AddTransactionAction(
                    Bootstrap_->GetCellTag(),
                    NTransactionClient::MakeTransactionActionData(confirmChunksRequest));

                NProto::TReqPromoteLastCommitTimestamp promoteCommitTimestampRequest;
                transaction->AddTransactionAction(
                    Bootstrap_->GetCellTag(),
                    NTransactionClient::MakeTransactionActionData(promoteCommitTimestampRequest));

                transaction->AddBarrierTags({NNative::SequoiaReplicasOrderingTag});
                transaction->AddStrongOrderingTags({NNative::SequoiaReplicasOrderingTag});
                NApi::TTransactionCommitOptions commitOptions{
                    .CoordinatorCellId = Bootstrap_->GetCellId(),
                    .CoordinatorPrepareMode = ETransactionCoordinatorPrepareMode::Late,
                };

                auto result = WaitFor(transaction->Commit(std::move(commitOptions)));
                ThrowOnSequoiaReplicasError(result, config->RetriableErrorCodes);
            }).AsyncVia(NRpc::TDispatcher::Get()->GetHeavyInvoker()));
        promise.SetFrom(std::move(future));
    }

    TFuture<void> ConfirmSequoiaChunkBatched(TReqConfirmChunk request, NRpc::TRequestId requestId) override
    {
        const auto& config = GetDynamicConfig()->SequoiaChunkReplicas;
        if (std::ssize(WaitingConfirmRequests_) > config->ConfirmBatchSize) {
            YT_TLOG_DEBUG("Flushing Sequoia confirms due to batch size limit")
                .With("ConfirmRequestCount", std::ssize(WaitingConfirmRequests_));
            OnSequoiaReplicaConfirm();
        }

        WaitingConfirmRequests_.emplace_back(std::move(request), requestId);
        if (!BatchConfirmTransactionCommitPromise_) {
            YT_TLOG_ALERT("Confirm transaction promise was not created");
            BatchConfirmTransactionCommitPromise_ = NewPromise<void>();
        }

        return BatchConfirmTransactionCommitPromise_
            .ToFuture()
            .ToUncancelable();
    }

    // COMPAT(aleksandra-zh).
    TFuture<void> ConfirmSequoiaChunk(TReqConfirmChunk* request) override
    {
        const auto& config = GetDynamicConfig()->SequoiaChunkReplicas;
        const auto& retriableErrorCodes = config->RetriableErrorCodes;

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();

        auto chunkId = FromProto<TChunkId>(request->chunk_id());
        auto chunkSequoiaConfig = GetChunkSequoiaConfig(chunkId, config);

        std::vector<TChunkReplicaWithLocationIndexAndState> sequoiaReplicas;
        for (const auto& protoReplica : request->replicas()) {
            auto replica = FromProto<TChunkReplicaWithLocation>(protoReplica);
            auto nodeId = replica.GetNodeId();
            auto locationIndex = replica.GetChunkLocationIndex();
            auto useLocationIndexesInSequoiaChunkConfirmation = GetDynamicConfig()->DataNodeTracker->UseLocationIndexesInSequoiaChunkConfirmation;
            if (!useLocationIndexesInSequoiaChunkConfirmation || locationIndex == InvalidChunkLocationIndex) {
                YT_TLOG_ALERT_IF(
                    useLocationIndexesInSequoiaChunkConfirmation,
                    "Received Sequoia chunk replica confirmation request without location index")
                    .With("ChunkId", chunkId)
                    .With("LocationUuid", replica.GetChunkLocationUuid())
                    .With("NodeId", nodeId);
                auto* node = nodeTracker->FindNode(nodeId);
                if (!IsObjectAlive(node)) {
                    continue;
                }

                auto* location = FindLocationOnConfirmation(chunkId, node, replica, /*failOnLocationByIndexAndUuidMismatch*/ false);
                if (!location) {
                    continue;
                }
                locationIndex = location->GetIndex();
            }

            TChunkReplicaWithLocationIndexAndState replicaWithLocationIndex(
                nodeId,
                replica.GetReplicaIndex(),
                locationIndex,
                IsJournalChunkId(chunkId) ? EChunkReplicaState::Active : EChunkReplicaState::Generic);
            sequoiaReplicas.push_back(replicaWithLocationIndex);
        }

        return Bootstrap_
            ->GetRootSequoiaClient()
            ->StartTransaction(
                ESequoiaTransactionType::ChunkConfirmation,
                {.CellTag = Bootstrap_->GetCellTag()})
            .Apply(BIND([=, request = std::move(request), sequoiaReplicas = std::move(sequoiaReplicas), this, this_ = MakeStrong(this)] (const ISequoiaTransactionPtr& transaction) {
                auto chunkId = FromProto<TChunkId>(request->chunk_id());

                NRecords::TUnapprovedChunkReplicas chunkReplicas{
                    .Key = {
                        .ChunkId = chunkId,
                    },
                    .StoredReplicas = GetReplicasYson(sequoiaReplicas, {}),
                    .ConfirmationTime = TInstant::Now(),
                };
                transaction->WriteRow(
                    chunkReplicas,
                    NTableClient::ELockType::SharedWrite,
                    NTableClient::EValueFlags::Aggregate);

                if (!chunkSequoiaConfig.StoreSequoiaReplicasOnMaster) {
                    request->mutable_replicas()->Clear();
                }
                transaction->AddTransactionAction(
                    Bootstrap_->GetCellTag(),
                    NTransactionClient::MakeTransactionActionData(*request));

                NProto::TReqPromoteLastCommitTimestamp promoteCommitTimestampRequest;
                transaction->AddTransactionAction(
                    Bootstrap_->GetCellTag(),
                    NTransactionClient::MakeTransactionActionData(promoteCommitTimestampRequest));

                transaction->AddBarrierTags({NNative::SequoiaReplicasOrderingTag});
                transaction->AddStrongOrderingTags({NNative::SequoiaReplicasOrderingTag});
                NApi::TTransactionCommitOptions commitOptions{
                    .CoordinatorCellId = Bootstrap_->GetCellId(),
                    .CoordinatorPrepareMode = ETransactionCoordinatorPrepareMode::Late,
                };

                YT_TLOG_DEBUG("Confirming Sequoia chunk")
                    .With("ChunkId", chunkId)
                    .With("SequoiaReplicas", MakeFormattableView(sequoiaReplicas, TChunkReplicaWithLocationIndexAndStateFormatter()));

                auto result = WaitFor(transaction->Commit(std::move(commitOptions)));
                ThrowOnSequoiaReplicasError(result, retriableErrorCodes);
            }).AsyncVia(NRpc::TDispatcher::Get()->GetHeavyInvoker()));
    }

    TError ExtractConfirmSequoiaChunkError(NRpc::TRequestId requestId) override
    {
        if (auto errorIt = ChunkConfirmErrors_.find(requestId); errorIt != ChunkConfirmErrors_.end()) {
            auto chunkConfirmError = errorIt->second;
            ChunkConfirmErrors_.erase(errorIt);
            return chunkConfirmError;
        }
        return {};
    }

    void RemoveOutdatedRecentlyConfirmedChunks()
    {
        const auto& config = GetDynamicConfig();
        auto oldestConfirmTime = GetCpuInstant() - DurationToCpuDuration(config->ReplicaApproveTimeout);

        while (!RecentlyConfirmedChunksByConfirmTime_.empty()) {
            auto [chunkId, confirmTime] = RecentlyConfirmedChunksByConfirmTime_.front();
            if (confirmTime >= oldestConfirmTime) {
                break;
            }
            EraseOrCrash(RecentlyConfirmedChunks_, chunkId);
            RecentlyConfirmedChunksByConfirmTime_.pop();
        }
    }

    bool IsChunkRecentlyConfirmed(TChunkId chunkId) override
    {
        RemoveOutdatedRecentlyConfirmedChunks();
        return RecentlyConfirmedChunks_.contains(chunkId);
    }

    TFuture<THashMap<TChunkId, ECrossMediumChunkStatus>> GetChunksReplicationStatuses(const std::vector<TChunkRawPtr>& chunks) override
    {
        std::vector<TEphemeralObjectPtr<TChunk>> chunksToFetchReplicas;
        std::vector<TEphemeralObjectPtr<TChunk>> chunksToCalculateStatuses;

        chunksToFetchReplicas.reserve(chunks.size());
        chunksToCalculateStatuses.reserve(chunks.size());

        for (const auto& chunk : chunks) {
            chunksToFetchReplicas.emplace_back(chunk);
            chunksToCalculateStatuses.emplace_back(chunk);
        }

        return ChunkReplicaFetcher_->GetChunkReplicasAsync(std::move(chunksToFetchReplicas), /*includeUnapproved*/ true)
            .Apply(BIND([
                this,
                this_ = MakeStrong(this),
                chunks = std::move(chunksToCalculateStatuses)
            ] (const THashMap<TChunkId, TErrorOr<std::vector<TSequoiaChunkReplica>>>& chunkIdToReplicas) {
                THashMap<TChunkId, ECrossMediumChunkStatus> result;
                for (const auto& chunk : chunks) {
                    if (!IsObjectAlive(chunk)) {
                        result[chunk->GetId()] = ECrossMediumChunkStatus::Dead;
                        continue;
                    }

                    auto it = chunkIdToReplicas.find(chunk->GetId());
                    if (it == chunkIdToReplicas.end()) {
                        YT_LOG_ALERT_AND_THROW("Chunk has no records in chunk replica fetch result (ChunkId: %v)",
                            chunk->GetId());
                    }

                    const auto& allReplicas = it->second
                        .ValueOrThrow();

                    auto replicas = ChunkReplicaFetcher_->FilterAliveReplicas(allReplicas);
                    result[chunk->GetId()] = ChunkReplicator_->ComputeCrossMediumChunkStatus(chunk.Get(), replicas);
                }
                return result;
            })
            .AsyncViaGuarded(
                Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::ChunkManager),
                TError("Error computing chunk replication statuses")));
    }

    void MarkChunkRecentlyConfirmed(TChunkId chunkId)
    {
        const auto& config = GetDynamicConfig();

        // We will execute delayed global chunk refresh after recovery is completed.
        // So we do not need to store confirmations for chunks that were confirmed during recovery.
        if (config->DelayRecentlyConfirmedChunksRefresh && !Bootstrap_->GetHydraFacade()->GetHydraManager()->IsRecovery()) {
            RemoveOutdatedRecentlyConfirmedChunks();
            InsertOrCrash(RecentlyConfirmedChunks_, chunkId);
            RecentlyConfirmedChunksByConfirmTime_.emplace(chunkId, GetCpuInstant());
        }
    }

    void FlushWaitingSequoiaIncrementalHeartbeatRequests() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (WaitingSequoiaIncrementalHeartbeatRequests_.empty()) {
            return;
        }

        auto promise = std::exchange(BatchSequoiaIncrementalHeartbeatPromise_, NewPromise<void>());
        YT_TLOG_ALERT_IF(promise.IsSet(), "Incremental heartbeat transaction promise is already set")
            .With("Result", promise.TryGet());
        auto requests = std::exchange(
            WaitingSequoiaIncrementalHeartbeatRequests_,
            THashMap<TNodeId, std::unique_ptr<TReqModifyReplicas>>());
        ReplicasInWaitingSequoiaIncrementalHeartbeatRequests_ = 0;

        try {
            auto replicasModifier = CreateSequoiaReplicasModifier(
                SequoiaReplicaModificationProfiles_[ESequoiaTransactionType::IncrementalHeartbeat],
                ESequoiaTransactionType::IncrementalHeartbeat,
                Bootstrap_,
                GetDynamicConfig());

            for (auto& [nodeId, request] : requests) {
                replicasModifier->AddRequest(std::move(request));
                YT_TLOG_DEBUG("Starting execution of Sequoia replicas modifier for incremental heartbeat")
                    .With("NodeId", nodeId);
            }

            promise.SetFrom(replicasModifier->ModifyReplicas());
        } catch (const std::exception& ex) {
            promise.Set(ex);
        }
    }

    void TrimChunkProlongationQueue()
    {
        auto expirationTime = TInstant::Now() - GetDynamicConfig()->ChunkProlongator->QueueTtl;
        if (ChunkProlongator_.ShouldTrimQueue(expirationTime)) {
            NProto::TReqTrimChunkProlongationQueue request;
            request.set_expiration_time(ToProto(expirationTime));
            auto mutation = CreateMutation(
                Bootstrap_->GetHydraFacade()->GetHydraManager(),
                request,
                &TChunkManager::HydraTrimChunkProlongationQueue,
                this);
            YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger()));
        }
    }

    TFuture<void> ModifySequoiaReplicasForIncrementalHeartbeatBatched(
        std::unique_ptr<TReqModifyReplicas> request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        static constexpr int MaxTryAddRequestToCurrentBatchRetries = 10;

        auto nodeId = FromProto<TNodeId>(request->node_id());

        auto isBatchFull = [&] {
            const auto& config = GetDynamicConfig()->SequoiaChunkReplicas;
            return ssize(WaitingSequoiaIncrementalHeartbeatRequests_) >= config->MaxRequestsInIncrementalHeartbeatBatch ||
                ReplicasInWaitingSequoiaIncrementalHeartbeatRequests_ >= config->MaxReplicasInIncrementalHeartbeatBatch;
        };

        auto tryAddRequestToCurrentBatch = [&] () mutable {
            if (WaitingSequoiaIncrementalHeartbeatRequests_.contains(nodeId)) {
                return false;
            }

            if (isBatchFull())
            {
                return false;
            }

            ReplicasInWaitingSequoiaIncrementalHeartbeatRequests_ += request->added_chunks_size() + request->removed_chunks_size();
            EmplaceOrCrash(WaitingSequoiaIncrementalHeartbeatRequests_, nodeId, std::move(request));
            if (!BatchSequoiaIncrementalHeartbeatPromise_) {
                YT_TLOG_ALERT("Incremental heartbeat transaction promise was not created");
                BatchSequoiaIncrementalHeartbeatPromise_ = NewPromise<void>();
            }

            return true;
        };

        int retryCount = 0;
        while (IsActiveLeader() && !tryAddRequestToCurrentBatch() && retryCount < MaxTryAddRequestToCurrentBatchRetries) {
            FlushWaitingSequoiaIncrementalHeartbeatRequests();
            retryCount++;
        }

        if (!IsActiveLeader()) {
            THROW_ERROR_EXCEPTION(NRpc::EErrorCode::Unavailable, "Peer is not leading");
        }

        // There should not be more than one retry.
        if (retryCount == MaxTryAddRequestToCurrentBatchRetries) {
            THROW_ERROR_EXCEPTION(
                "Too many retries of adding request to waiting Sequoia incremental heartbeat requests for node %v",
                nodeId);
        }

        YT_TLOG_DEBUG("Added request to waiting Sequoia incremental heartbeat requests")
            .With("NodeId", nodeId);

        auto result = BatchSequoiaIncrementalHeartbeatPromise_
            .ToFuture()
            .ToUncancelable();

        if (isBatchFull()) {
            FlushWaitingSequoiaIncrementalHeartbeatRequests();
        }

        return result;
    }

    TFuture<void> ModifySequoiaReplicas(
        ESequoiaTransactionType transactionType,
        std::unique_ptr<TReqModifyReplicas> request,
        bool allowBatching) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(request->added_chunks_size() + request->removed_chunks_size() > 0);

        auto nodeId = FromProto<TNodeId>(request->node_id());

        YT_TLOG_DEBUG("Modifying Sequoia replicas")
            .With("NodeId", nodeId)
            .With("AddedChunkCount", request->added_chunks_size())
            .With("RemovedChunkCount", request->removed_chunks_size())
            .With("TransactionType", transactionType);

        const auto& config = GetDynamicConfig();
        if (allowBatching &&
            transactionType == ESequoiaTransactionType::IncrementalHeartbeat &&
            config->SequoiaChunkReplicas->BatchIncrementalHeartbeat)
        {
            try {
                return ModifySequoiaReplicasForIncrementalHeartbeatBatched(std::move(request));
            } catch (const std::exception& ex) {
                YT_TLOG_ALERT("Failed to modify Sequoia replicas for incremental heartbeat batched, will fall back to single request processing")
                    .With("NodeId", nodeId)
                    .With(ex);
            }
        }

        auto replicasModifier = CreateSequoiaReplicasModifier(
            SequoiaReplicaModificationProfiles_[transactionType],
            transactionType,
            Bootstrap_,
            GetDynamicConfig());
        replicasModifier->AddRequest(std::move(request));

        return replicasModifier->ModifyReplicas();
    }

    TFuture<void> ReplaceSequoiaLocationReplicas(
        ESequoiaTransactionType transactionType,
        std::unique_ptr<TReqReplaceLocationReplicas> request) override
    {
        YT_VERIFY(request->has_location_index());

        YT_TLOG_TRACE("Replacing Sequoia location replicas")
            .With("LocationIndex", request->location_index())
            .With("TransactionType", transactionType);

        auto replicasModifier = CreateSequoiaReplicasModifier(
            SequoiaReplicaModificationProfiles_[transactionType],
            transactionType,
            Bootstrap_,
            GetDynamicConfig());
        replicasModifier->AddRequest(std::move(request));

        return replicasModifier->ModifyReplicas();
    }

    TAsyncSemaphoreGuard AcquireModifySequoiaReplicasSemaphoreGuard(
        ESequoiaTransactionType transactionType,
        int replicaCount) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& sequoiaReplicasConfig = GetDynamicConfig()->SequoiaChunkReplicas;
        if (!sequoiaReplicasConfig->ThrottleSequoiaReplicaModifications) {
            return {};
        }

        if (transactionType == ESequoiaTransactionType::IncrementalHeartbeat &&
            !sequoiaReplicasConfig->ThrottleIncrementalHeartbeatSequoiaReplicaModifications)
        {
            return {};
        }

        auto& profile = SequoiaReplicaModificationProfiles_[transactionType];
        profile.SemaphoreWaitingCountGauge.Update(++profile.SemaphoreWaitingCount);
        profile.SemaphoreWaitingReplicaCount += replicaCount;
        profile.SemaphoreWaitingReplicaCountGauge.Update(profile.SemaphoreWaitingReplicaCount);

        auto semaphoreFuture = sequoiaReplicasConfig->EnablePerReplicaSequoiaModificationsThrottling
            ? ModifySequoiaReplicasPerReplicaSemaphore_->AsyncAcquire(replicaCount)
            : ModifySequoiaReplicasSemaphore_->AsyncAcquire(1);

        auto guardOrError = WaitFor(semaphoreFuture.AsUnique());

        profile.SemaphoreWaitingCountGauge.Update(--profile.SemaphoreWaitingCount);
        profile.SemaphoreWaitingReplicaCount -= replicaCount;
        profile.SemaphoreWaitingReplicaCountGauge.Update(profile.SemaphoreWaitingReplicaCount);

        return std::move(guardOrError).ValueOrThrow();
    }

    void HandleMediumChange(TChunkId chunkId)
    {
        auto chunkIdWithIndex = DecodeChunkId(chunkId);
        auto* chunk = FindChunk(chunkIdWithIndex.Id);

        if (IsObjectAlive(chunk)) {
            if (chunk->IsBlob()) {
                ScheduleEndorsement(chunk);
            }
            ScheduleChunkRefresh(chunk);
        }
    }

    struct TSymmetricDifference
    {
        std::vector<const TChunkAddInfo*> AddedReplicas;
        std::vector<const TChunkAddInfo*> ReplicasWithChangedState;
        THashSet<TChunkIdWithIndexAndState> ReplicasToRemove;
    };

    TSymmetricDifference ComputeLocationNonSequoiaReplicasDifference(
        TNode* node,
        TChunkLocation* location,
        const auto& chunks,
        bool validation)
    {
        THashSet<TChunkIdWithIndexAndState> existingReplicas;
        THashMap<TChunkIdWithIndex, EChunkReplicaState> journalReplicaStates;

        existingReplicas.reserve(location->Replicas().size());

        for (const auto& replica : location->Replicas()) {
            const auto* chunk = replica.GetPtr();
            if (ShouldStoreChunkInSequoia(chunk->GetId())) {
                continue;
            }

            if (auto replicaWithoutState = TChunkPtrWithReplicaIndex(replica);
                location->HasUnapprovedReplica(replicaWithoutState))
            {
                continue;
            }

            existingReplicas.emplace(chunk->GetId(), replica.GetReplicaIndex(), replica.GetReplicaState());
            if (chunk->IsJournal()) {
                EmplaceOrCrash(
                    journalReplicaStates,
                    TChunkIdWithIndex(
                        chunk->GetId(),
                        replica.GetReplicaIndex()),
                    replica.GetReplicaState());
            }
        }

        TSymmetricDifference result;

        for (const auto& chunkInfo : chunks) {
            auto chunkIdWithIndex = DecodeChunkId(FromProto<TChunkId>(chunkInfo.chunk_id()));
            auto chunkIdWithIndexAndState = TChunkIdWithIndexAndState(
                chunkIdWithIndex,
                GetAddedChunkReplicaState(chunkIdWithIndex.Id, chunkInfo));

            if (chunkInfo.caused_by_medium_change()) {
                YT_TLOG_ALERT("Chunk caused by medium change is present in full heartbeat")
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("ChunkId", chunkIdWithIndex.Id)
                    .With("ReplicaIndex", chunkIdWithIndex.ReplicaIndex)
                    .With("Validation", validation);
                continue;
            }

            if (ShouldStoreChunkInSequoia(chunkIdWithIndex.Id)) {
                YT_TLOG_ALERT_AND_THROW("Processing Sequoia replica in non-Sequoia way")
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("LocationUuid", location->GetUuid())
                    .With("LocationIndex", location->GetIndex())
                    .With("ChunkId", chunkIdWithIndex.Id)
                    .With("ReplicaIndex", chunkIdWithIndex.ReplicaIndex)
                    .With("Validation", validation);
            }

            if (auto it = journalReplicaStates.find(chunkIdWithIndex); it != journalReplicaStates.end()) {
                if (it->second != chunkIdWithIndexAndState.State) {
                    result.ReplicasWithChangedState.push_back(&chunkInfo);
                }
                existingReplicas.erase(TChunkIdWithIndexAndState(chunkIdWithIndex, it->second));
            } else if (!existingReplicas.contains(chunkIdWithIndexAndState)) {
                result.AddedReplicas.push_back(&chunkInfo);
            } else {
                EraseOrCrash(existingReplicas, chunkIdWithIndexAndState);
            }
        }

        result.ReplicasToRemove = std::move(existingReplicas);
        return result;
    }

    std::vector<TChunk*> ProcessRestartedLocationNonSequoiaReplicas(
        TNode* node,
        TChunkLocation* location,
        const auto& chunks)
    {
        auto difference = ComputeLocationNonSequoiaReplicasDifference(node, location, chunks, /*validation*/ false);

        std::vector<TChunk*> announceReplicaRequests;

        auto processAddedReplicas = [&] (const auto& addedReplicas) {
            for (const auto* chunkInfo : addedReplicas) {
                YT_VERIFY(FromProto<TChunkLocationIndex>(chunkInfo->location_index()) == location->GetIndex());
                if (auto* chunk = ProcessAddedChunk(
                    node,
                    location,
                    *chunkInfo,
                    /*incremental*/ false))
                {
                    if (chunk->IsBlob()) {
                        announceReplicaRequests.push_back(chunk);
                    }
                }
            }
        };

        processAddedReplicas(difference.AddedReplicas);
        // Replicas with changed states should be processed the same way as added replicas.
        processAddedReplicas(difference.ReplicasWithChangedState);

        // We need to remove all existing replicas that were not reported, which means that existingReplicas set still contains them.
        // We collect them to separate vector because location->Replicas() is modified when replica is removed.
        std::vector<TChunkPtrWithReplicaIndex> replicasToRemove;

        const auto& sequoiaChunkReplicasConfig = GetDynamicConfig()->SequoiaChunkReplicas;
        for (const auto& replica : location->Replicas()) {
            auto* chunk = replica.GetPtr();
            auto chunkSequoiaConfig = GetChunkSequoiaConfig(chunk->GetId(), sequoiaChunkReplicasConfig);
            if (chunkSequoiaConfig.StoreInSequoia) {
                if (chunkSequoiaConfig.StoreSequoiaReplicasOnMaster) {
                    // All sequoia replicas are processed in TChunkManager::HydraPrepareModifyReplicas.
                    // If there are some changed Sequoia replicas, they should be already processed and here we should ignore them.
                    continue;
                } else {
                    YT_TLOG_ALERT("Removing restarted location Sequoia chunk in non-Sequoia way")
                        .With("NodeAddress", node->GetDefaultAddress())
                        .With("LocationUuid", location->GetUuid())
                        .With("LocationIndex", location->GetIndex())
                        .With("ChunkId", chunk->GetId())
                        .With("ReplicaIndex", replica.GetReplicaIndex());
                }
            }

            if (difference.ReplicasToRemove.contains(
                TChunkIdWithIndexAndState(chunk->GetId(), replica.GetReplicaIndex(), replica.GetReplicaState())))
            {
                replicasToRemove.emplace_back(replica);
            } else {
                ScheduleChunkRefresh(chunk);
                ScheduleChunkSeal(chunk);
            }
        }

        for (auto replicaWithoutState : replicasToRemove) {
            RemoveRestartedNodeReplica(replicaWithoutState, location);
        }

        location->SetState(EChunkLocationState::Online);

        if (sequoiaChunkReplicasConfig->Enable) {
            // After sequoia location replacement we schedule refresh for all changed Sequoia replicas.
            // But unchanged Sequoia replicas are not refreshed, so we need to refresh location after it becomes online.
            ChunkReplicator_->ScheduleLocationRefreshSequoia(location);
        }

        return announceReplicaRequests;
    }

    void RemoveRestartedNodeReplica(
        const TChunkPtrWithReplicaIndex& replica,
        TChunkLocation* location)
    {
        auto* chunk = replica.GetPtr();
        TChunkPtrWithReplicaIndex replicaWithoutState(replica);
        bool approved = !location->HasUnapprovedReplica(replica);
        RemoveChunkReplica(
            location,
            replicaWithoutState,
            ERemoveReplicaReason::NodeRestarted,
            approved);

        auto chunkId = chunk->GetId();
        if (approved && ShouldStoreChunkInSequoia(chunkId)) {
            YT_TLOG_ALERT("Removing Sequoia replica in a non-Sequoia way")
                .With("ChunkId", chunkId)
                .With("LocationUuid", location->GetUuid())
                .With("LocationIndex", location->GetIndex());
        }

        if (chunk->IsBlob()) {
            ScheduleEndorsement(chunk);
        }
    }

    std::vector<TChunk*> ProcessAddedReplicas(
        TNode* node,
        const auto& addedReplicas,
        bool incremental)
    {
        const auto& dataNodeTracker = Bootstrap_->GetDataNodeTracker();

        std::vector<TChunk*> announceReplicaRequests;
        for (const auto& chunkInfo : addedReplicas) {
            auto chunkId = FromProto<TChunkId>(chunkInfo.chunk_id());
            if (chunkInfo.caused_by_medium_change()) {
                HandleMediumChange(chunkId);
                continue;
            }

            auto locationIndex = FromProto<TChunkLocationIndex>(chunkInfo.location_index());
            auto* location = dataNodeTracker->FindChunkLocationByIndex(locationIndex);
            if (!IsObjectAlive(location)) {
                YT_TLOG_ALERT("Dead location found when adding chunk replica")
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("LocationIndex", locationIndex)
                    .With("ChunkId", chunkId);
                    continue;
            }

            if (auto* chunk = ProcessAddedChunk(
                node,
                location,
                chunkInfo,
                incremental))
            {
                if (chunk->IsBlob()) {
                    announceReplicaRequests.push_back(chunk);
                }
            }
        }
        return announceReplicaRequests;
    }

    void ProcessRemovedReplicas(
        TNode* node,
        const auto& removedReplicas,
        ERemoveReplicaReason reason)
    {
        const auto& dataNodeTracker = Bootstrap_->GetDataNodeTracker();

        for (const auto& chunkInfo : removedReplicas) {
            if (chunkInfo.caused_by_medium_change()) {
                continue;
            }

            auto locationIndex = FromProto<TChunkLocationIndex>(chunkInfo.location_index());
            auto* location = dataNodeTracker->FindChunkLocationByIndex(locationIndex);

            if (!IsObjectAlive(location)) {
                YT_TLOG_ALERT("Dead location found when removing chunk replica")
                    .With("NodeId", node->GetId())
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("LocationIndex", locationIndex)
                    .With("ChunkId", FromProto<TChunkId>(chunkInfo.chunk_id()));
                    continue;
            }

            if (auto* chunk = ProcessRemovedChunk(node, location, chunkInfo, reason)) {
                if (IsObjectAlive(chunk) && chunk->IsBlob()) {
                    ScheduleEndorsement(chunk);
                }
            }
        }
    }

    void ValidateLocationNonSequoiaReplicasEqual(
        TNode* node,
        TChunkLocation* location,
        const auto& chunks)
    {
        YT_TLOG_DEBUG("Validating non-Sequoia location replicas")
            .With("NodeId", node->GetId())
            .With("NodeAddress", node->GetDefaultAddress())
            .With("LocationUuid", location->GetUuid());

        auto difference = ComputeLocationNonSequoiaReplicasDifference(
            node,
            location,
            chunks,
            /*validation*/ true);

        auto gatherMissingReplicas = [&] (
            std::vector<TChunkIdWithIndexAndState>* replicasCollector,
            const auto& replicasList)
        {
            for (const auto& chunkInfo : replicasList) {
                auto chunkIdWithIndex = DecodeChunkId(FromProto<TChunkId>(chunkInfo->chunk_id()));
                auto chunkIdWithIndexAndState = TChunkIdWithIndexAndState(
                    chunkIdWithIndex,
                    GetAddedChunkReplicaState(chunkIdWithIndex.Id, *chunkInfo));

                if (!location->HasDestroyedReplica(chunkIdWithIndex)) {
                    replicasCollector->push_back(chunkIdWithIndexAndState);
                }
            }
        };

        std::vector<TChunkIdWithIndexAndState> masterMissingReplicas;
        std::vector<TChunkIdWithIndexAndState> replicasWithChangedState;
        gatherMissingReplicas(&masterMissingReplicas, difference.AddedReplicas);
        if (!GetDynamicConfig()->DataNodeTracker->IgnoreReplicasWithChangedStateDuringValidation) {
            gatherMissingReplicas(&replicasWithChangedState, difference.ReplicasWithChangedState);
        }

        std::vector<TChunkIdWithIndexAndState> masterRedundantReplicas;
        for (const auto& chunkIdWithIndexAndState : difference.ReplicasToRemove) {
            if (!location->ChunkRemovalQueue().contains(chunkIdWithIndexAndState)) {
                masterRedundantReplicas.push_back(chunkIdWithIndexAndState);
            }
        }

        YT_TLOG_ALERT_AND_THROW_IF(
            !masterMissingReplicas.empty() || !masterRedundantReplicas.empty() || !replicasWithChangedState.empty(),
            "Master state is inconsistent for data node location")
            .With("NodeId", node->GetId())
            .With("NodeAddress", node->GetDefaultAddress())
            .With("LocationUuid", location->GetUuid())
            .With("MissingReplicaCount", masterMissingReplicas.size())
            .With("RedundantReplicaCount", masterRedundantReplicas.size())
            .With("ChangedStateReplicaCount", replicasWithChangedState.size())
            .With("MissingReplicasSample", MakeShrunkFormattableView(masterMissingReplicas, TDefaultFormatter(), /*limit*/ 10))
            .With("RedundantReplicasSample", MakeShrunkFormattableView(masterRedundantReplicas, TDefaultFormatter(), /*limit*/ 10))
            .With("ChangedStateReplicasSample", MakeShrunkFormattableView(replicasWithChangedState, TDefaultFormatter(), /*limit*/ 10));
    }

    void UpdateChunkRemovalLockedMap(TNode* node, THeartbeatSequenceNumber heartbeatSequenceNumber)
    {
        auto& awaitingChunkIds = node->AwaitingHeartbeatChunkIds();
        auto& lockedChunkIds = ChunkReplicator_->RemovalLockedChunkIds();

        while (!awaitingChunkIds.empty()) {
            auto it = awaitingChunkIds.begin();
            auto [sequenceNumber, chunkId] = *it;
            if (sequenceNumber >= heartbeatSequenceNumber) {
                break;
            }
            awaitingChunkIds.erase(it);

            EraseOrCrash(lockedChunkIds, chunkId);
            YT_TLOG_DEBUG("Unlocked removing replicas for chunk")
                .With("ChunkId", chunkId)
                .With("NodeAddress", node->GetDefaultAddress())
                .WithFormat("SequenceNumber", "%v < %v", sequenceNumber, heartbeatSequenceNumber);

            auto* chunk = FindChunk(chunkId);
            if (IsObjectAlive(chunk)) {
                ScheduleChunkRefresh(chunk);
            }
        }
    }

    void ProcessIncrementalDataNodeHeartbeat(
        TNode* node,
        NDataNodeTrackerClient::NProto::TReqIncrementalHeartbeat* request,
        NDataNodeTrackerClient::NProto::TRspIncrementalHeartbeat* response) override
    {
        node->ShrinkHashTables();

        auto maybeRemoveEndorsement = [&] (
            TChunkLocation* location, TChunk* chunk, NHydra::TRevision revision)
        {
            auto it = location->ReplicaEndorsements().find(chunk);
            if (it != location->ReplicaEndorsements().end() && it->second == revision) {
                RemoveEndorsement(chunk, location);
                ++EndorsementsConfirmed_;
            }
        };

        for (const auto& protoRequest : request->confirmed_replica_announcement_requests()) {
            auto* chunk = FindChunk(FromProto<TChunkId>(protoRequest.chunk_id()));
            if (!IsObjectAlive(chunk)) {
                continue;
            }

            auto revision = FromProto<NHydra::TRevision>(protoRequest.revision());
            // COMPAT(danilalexeev): YT-23781.
            for (auto location : node->ChunkLocations()) {
                maybeRemoveEndorsement(location, chunk, revision);
            }
        }

        auto announceReplicaRequests = ProcessAddedReplicas(
            node,
            request->added_chunks(),
            /*incremental*/ true);

        SetAnnounceReplicaRequests(response, node->ChunkLocations(), announceReplicaRequests);

        const auto& counters = GetIncrementalHeartbeatCounters(node);
        counters.RemovedChunks.Increment(request->removed_chunks_size());

        ProcessRemovedReplicas(
            node,
            request->removed_chunks(),
            ERemoveReplicaReason::IncrementalHeartbeat);
        UpdateChunkRemovalLockedMap(node, request->sequence_number());

        const auto* mutationContext = GetCurrentMutationContext();
        auto mutationTimestamp = mutationContext->GetTimestamp();

        const auto& dynamicConfig = GetDynamicConfig();

        int removedUnapprovedReplicaCount = 0;
        for (auto location : node->ChunkLocations()) {
            auto& unapprovedReplicas = location->UnapprovedReplicas();
            for (auto it = unapprovedReplicas.begin(); it != unapprovedReplicas.end();) {
                auto jt = it++;
                auto replica = jt->first;
                auto registerTimestamp = jt->second;
                auto reason = ERemoveReplicaReason::None;
                if (!IsObjectAlive(replica.GetPtr())) {
                    reason = ERemoveReplicaReason::ChunkDestroyed;
                } else if (mutationTimestamp > registerTimestamp + dynamicConfig->ReplicaApproveTimeout) {
                    reason = ERemoveReplicaReason::ApproveTimeout;
                }
                if (reason != ERemoveReplicaReason::None) {
                    RemoveChunkReplica(
                        location,
                        replica,
                        reason,
                        /*approved*/ false);
                    ++removedUnapprovedReplicaCount;
                }
            }
        }

        counters.RemovedUnapprovedReplicas.Increment(removedUnapprovedReplicaCount);

        ChunkPlacement_->OnNodeUpdated(node);
        UpdateNodeConsistentReplicaPlacementTokens(node);
    }

    bool IsValidConsistentReplicaPlacementTarget(const TNode* node, int mediumIndex) const
    {
        if (!node->IsValidWriteTarget()) {
            return false;
        }

        auto it = node->TotalSpace().find(mediumIndex);
        if (it == node->TotalSpace().end() || it->second == 0) {
            return false;
        }

        for (const auto& location : node->ChunkLocations()) {
            if (location->GetEffectiveMediumIndex() == mediumIndex &&
                location->Statistics().enabled() &&
                !location->IsDecommissioned() &&
                !location->AreWriteSessionsDisabled())
            {
                return true;
            }
        }

        return false;
    }

    void SetNodeConsistentReplicaPlacementTokenCount(TNode* node, int mediumIndex, int newTokenCount)
    {
        auto oldTokenCount = node->GetConsistentReplicaPlacementTokenCount(mediumIndex);
        if (oldTokenCount == newTokenCount) {
            return;
        }

        if (newTokenCount == 0) {
            node->ConsistentReplicaPlacementTokenCount().erase(mediumIndex);
        } else {
            node->ConsistentReplicaPlacementTokenCount()[mediumIndex] = newTokenCount;
        }

        YT_TLOG_DEBUG("Node CRP token count changed")
            .With("NodeId", node->GetId())
            .With("Address", node->GetDefaultAddress())
            .With("MediumIndex", mediumIndex)
            .With("OldTokenCount", oldTokenCount)
            .With("NewTokenCount", newTokenCount);

        auto affectedChunks = ConsistentChunkPlacement_->UpdateNodeTokenCount(node, mediumIndex, oldTokenCount, newTokenCount);
        ScheduleConsistentlyPlacedChunkRefresh(affectedChunks);
    }

    void UpdateNodeConsistentReplicaPlacementTokens(TNode* node)
    {
        std::vector<int> mediumIndexes;
        mediumIndexes.reserve(node->ConsistentReplicaPlacementTokenCount().size() + node->TotalSpace().size());
        for (auto [mediumIndex, tokenCount] : node->ConsistentReplicaPlacementTokenCount()) {
            mediumIndexes.push_back(mediumIndex);
        }
        for (auto [mediumIndex, totalSpace] : node->TotalSpace()) {
            mediumIndexes.push_back(mediumIndex);
        }
        SortUnique(mediumIndexes);

        for (auto mediumIndex : mediumIndexes) {
            auto newTokenCount = 0;
            if (IsValidConsistentReplicaPlacementTarget(node, mediumIndex)) {
                newTokenCount = node->GetConsistentReplicaPlacementTokenCount(mediumIndex);
                if (newTokenCount == 0) {
                    newTokenCount = EstimateNodeConsistentReplicaPlacementTokenCount(node, mediumIndex);
                }
            }
            SetNodeConsistentReplicaPlacementTokenCount(node, mediumIndex, newTokenCount);
        }
    }

    void OnRedistributeConsistentReplicaPlacementTokens()
    {
        if (!IsLeader()) {
            return;
        }

        NProto::TReqRedistributeConsistentReplicaPlacementTokens request;
        auto mutation = CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            request,
            &TChunkManager::HydraRedistributeConsistentReplicaPlacementTokens,
            this);
        YT_UNUSED_FUTURE(mutation->Commit());
    }

    void HydraRedistributeConsistentReplicaPlacementTokens(
        NProto::TReqRedistributeConsistentReplicaPlacementTokens* /*request*/)
    {
        const auto& nodeTracker = Bootstrap_->GetNodeTracker();

        for (auto& [_, mediumDistribution] : ConsistentReplicaPlacementTokenDistribution_) {
            mediumDistribution.clear();
        }

        TMediumMap<std::vector<TNode*>> mediumToNodes;
        for (const auto& [_, node] : nodeTracker->Nodes()) {
            if (!IsObjectAlive(node)) {
                continue;
            }

            for (const auto& [mediumIndex, totalSpace] : node->TotalSpace()) {
                mediumToNodes[mediumIndex].push_back(node);
            }

            // Include old token entries to clean them up even if the node no longer
            // reports space on the corresponding medium.
            for (const auto& [mediumIndex, tokenCount] : node->ConsistentReplicaPlacementTokenCount()) {
                if (!node->TotalSpace().contains(mediumIndex)) {
                    mediumToNodes[mediumIndex].push_back(node);
                }
            }
        }

        std::vector<std::pair<i64, TNode*>> nodesByTotalSpace;
        nodesByTotalSpace.reserve(nodeTracker->Nodes().size());

        for (auto [_, medium] : Media()) {
            if (!IsObjectAlive(medium)) {
                continue;
            }

            auto mediumIndex = medium->GetIndex();
            auto& mediumDistribution = ConsistentReplicaPlacementTokenDistribution_[mediumIndex];

            auto nodesIt = mediumToNodes.find(mediumIndex);
            if (nodesIt == mediumToNodes.end()) {
                continue;
            }

            for (auto* node : nodesIt->second) {
                if (!node->IsValidWriteTarget()) {
                    // A workaround for diverged snapshots. Not really necessary these days.
                    auto it = node->ConsistentReplicaPlacementTokenCount().find(mediumIndex);
                    if (it != node->ConsistentReplicaPlacementTokenCount().end()) {
                        YT_ASSERT(false);
                        node->ConsistentReplicaPlacementTokenCount().erase(it);
                    }

                    continue;
                }

                if (!IsValidConsistentReplicaPlacementTarget(node, mediumIndex)) {
                    SetNodeConsistentReplicaPlacementTokenCount(node, mediumIndex, 0);
                    continue;
                }

                nodesByTotalSpace.emplace_back(GetOrCrash(node->TotalSpace(), mediumIndex), node);
            }

            std::sort(
                nodesByTotalSpace.begin(),
                nodesByTotalSpace.end(),
                [&] (std::pair<i64, TNode*> lhs, std::pair<i64, TNode*> rhs) {
                    if (lhs.first != rhs.first) {
                        return lhs.first > rhs.first;
                    }

                    // Just for determinism.
                    return NObjectServer::TObjectIdComparer()(lhs.second, rhs.second);
                });

            const auto bucketCount = GetDynamicConfig()->ConsistentReplicaPlacement->TokenDistributionBucketCount;
            auto nodesPerBucket = std::ssize(nodesByTotalSpace) / bucketCount;

            for (auto i = 0; i < bucketCount; ++i) {
                auto bucketBeginIndex = std::min(i * nodesPerBucket, ssize(nodesByTotalSpace));
                auto bucketEndIndex = (i == bucketCount - 1)
                    ? ssize(nodesByTotalSpace)
                    : std::min(bucketBeginIndex + nodesPerBucket, ssize(nodesByTotalSpace));

                auto bucketBegin = nodesByTotalSpace.begin();
                std::advance(bucketBegin, bucketBeginIndex);
                auto bucketEnd = nodesByTotalSpace.begin();
                std::advance(bucketEnd, bucketEndIndex);

                for (auto it = bucketBegin; it != bucketEnd; ++it) {
                    if (it == bucketBegin) {
                        mediumDistribution.push_back(it->first);
                    }

                    auto* node = it->second;
                    auto newTokenCount = GetTokenCountFromBucketNumber(bucketCount - i - 1);

                    SetNodeConsistentReplicaPlacementTokenCount(node, mediumIndex, newTokenCount);
                }
            }

            nodesByTotalSpace.clear();
        }

        YT_TLOG_DEBUG("CRP tokens redistributed")
            .WithFormat("Distribution", "{%v}", MakeFormattableView(
                ConsistentReplicaPlacementTokenDistribution_,
                [&] (TStringBuilderBase* builder, const auto& pair) {
                    builder->AppendFormat("%v: %v", pair.first, pair.second);
                }));
    }

    int EstimateNodeConsistentReplicaPlacementTokenCount(TNode* node, int mediumIndex) const
    {
        auto it = ConsistentReplicaPlacementTokenDistribution_.find(mediumIndex);
        if (it == ConsistentReplicaPlacementTokenDistribution_.end() || it->second.empty()) {
            // Either this is a first node to be placed with this medium or the
            // distribution has not been recomputed yet (which happens periodically).
            // In any case, it's too early to bother with any balancing.
            auto bucket = GetDynamicConfig()->ConsistentReplicaPlacement->TokenDistributionBucketCount / 2;
            return GetTokenCountFromBucketNumber(bucket);
        }

        auto& mediumDistribution = it->second;

        auto nodeTotalSpace = GetOrCrash(node->TotalSpace(), mediumIndex);
        YT_VERIFY(nodeTotalSpace != 0);

        auto bucket = 0;
        // NB: Binary search could've been used here, but the distribution is very small.
        for (auto it = mediumDistribution.rbegin(); it != mediumDistribution.rend(); ++it) {
            if (nodeTotalSpace <= *it) {
                break;
            }
            ++bucket;
        }
        return GetTokenCountFromBucketNumber(bucket);
    }

    int GetTokenCountFromBucketNumber(int bucket) const
    {
        const auto& config = GetDynamicConfig()->ConsistentReplicaPlacement;
        return std::max<int>(1, (bucket + 1) * config->TokensPerNode);
    }

    void HydraConfirmChunkListsRequisitionTraverseFinished(NProto::TReqConfirmChunkListsRequisitionTraverseFinished* request)
    {
        auto chunkListIds = FromProto<std::vector<TChunkListId>>(request->chunk_list_ids());

        YT_TLOG_DEBUG("Confirming finished chunk lists requisition traverse")
            .With("ChunkListIds", chunkListIds);

        for (auto chunkListId : chunkListIds) {
            auto* chunkList = FindChunkList(chunkListId);
            if (!IsObjectAlive(chunkList)) {
                YT_TLOG_DEBUG("Chunk list is missing during requisition traverse finish confirmation")
                    .With("ChunkListId", chunkListId);
                continue;
            }

            auto it = ChunkListsAwaitingRequisitionTraverse_.find(chunkList);
            if (it == ChunkListsAwaitingRequisitionTraverse_.end()) {
                YT_TLOG_DEBUG("Chunk list does not hold an additional strong ref during requisition traverse finish confirmation")
                    .With("ChunkListId", chunkListId);
                continue;
            }

            ChunkListsAwaitingRequisitionTraverse_.erase(it);
        }
    }

    void HydraRescheduleChunkListRequisitionTraversals(NProto::TReqRescheduleChunkListRequisitionTraversals* request)
    {
        auto chunkListsIds = FromProto<std::vector<TChunkListId>>(request->chunk_list_ids());

        YT_TLOG_DEBUG("Rescheduling chunk lists requisition traversal")
            .With("ChunkListIds", MakeShrunkFormattableView(
                    chunkListsIds,
                    [] (TStringBuilderBase* builder, TChunkListId chunkListId) {
                        builder->AppendFormat("%v", chunkListId);
                    },
                    /*limit*/ 10));

        for (const auto& protoChunkListId : request->chunk_list_ids()) {
            auto chunkListId = FromProto<TChunkListId>(protoChunkListId);
            ChunkReplicator_->ScheduleRequisitionUpdate(FindChunkList(chunkListId));
        }
    }

    void HydraUpdateChunkRequisition(NProto::TReqUpdateChunkRequisition* request)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();

        // NB: Ordered map is a must to make the behavior deterministic.
        std::map<TCellTag, NProto::TReqUpdateChunkRequisition> crossCellRequestMap;
        auto getCrossCellRequest = [&] (const TChunk* chunk) -> NProto::TReqUpdateChunkRequisition& {
            auto cellTag = chunk->GetNativeCellTag();
            auto it = crossCellRequestMap.find(cellTag);
            if (it == crossCellRequestMap.end()) {
                it = crossCellRequestMap.emplace(cellTag, NProto::TReqUpdateChunkRequisition()).first;
                it->second.set_cell_tag(ToProto(multicellManager->GetCellTag()));
            }
            return it->second;
        };

        auto requestCellTag = FromProto<TCellTag>(request->cell_tag());
        auto local = requestCellTag == multicellManager->GetCellTag();

        const auto& objectManager = Bootstrap_->GetObjectManager();

        THashMap<TChunkRequisitionIndex, bool> durabilityRequiredCache;
        std::pair<TChunkRequisitionIndex, bool> lastDurabilityRequiredCacheEntry{EmptyChunkRequisitionIndex, false};
        auto isDurabilityRequired = [&] (TChunkRequisitionIndex requisitionIndex, TChunk* chunk) {
            // Very fast path.
            if (requisitionIndex == lastDurabilityRequiredCacheEntry.first) {
                return lastDurabilityRequiredCacheEntry.second;
            }

            auto durabilityRequired = false;
            auto it = durabilityRequiredCache.find(requisitionIndex);
            // Fast path.
            if (it != durabilityRequiredCache.end()) {
                durabilityRequired = it->second;
            } else {
                durabilityRequired = IsDurabilityRequiredForChunk(chunk, requisitionIndex);
                EmplaceOrCrash(durabilityRequiredCache, requisitionIndex, durabilityRequired);
            }

            lastDurabilityRequiredCacheEntry = {requisitionIndex, durabilityRequired};
            return durabilityRequired;
        };

        auto* requisitionRegistry = GetChunkRequisitionRegistry();

        auto recomputeHistoricallyNonVital = GetDynamicConfig()->RecomputeHistoricallyNonVitalOnRequisitionUpdate;

        auto setChunkRequisitionIndex = [&] (TChunk* chunk, TChunkRequisitionIndex requisitionIndex) {
            if (local) {
                chunk->SetLocalRequisitionIndex(requisitionIndex, requisitionRegistry, objectManager);
            } else {
                chunk->SetExternalRequisitionIndex(
                    requestCellTag,
                    requisitionIndex,
                    requisitionRegistry,
                    objectManager);
            }

            auto aggregatedRequisitionIndex = chunk->GetAggregatedRequisitionIndex();
            if (!isDurabilityRequired(aggregatedRequisitionIndex, chunk)) {
                chunk->SetHistoricallyNonVital(true);
            } else if (recomputeHistoricallyNonVital) {
                chunk->SetHistoricallyNonVital(false);
            }
        };

        const auto updates = TranslateChunkRequisitionUpdateRequest(request);

        // Below, we ref chunks' new requisitions and unref old ones. Such unreffing may
        // remove a requisition which may happen to be the new requisition of subsequent chunks.
        // To avoid such thrashing, ref everything here and unref it afterwards.
        for (const auto& update : updates) {
            requisitionRegistry->Ref(update.TranslatedRequisitionIndex);
        }

        for (const auto& update : updates) {
            auto* chunk = update.Chunk;
            auto newRequisitionIndex = update.TranslatedRequisitionIndex;

            if (!local && !chunk->IsExportedToCell(requestCellTag)) {
                // The chunk has already been unexported from that cell.
                continue;
            }

            auto curRequisitionIndex = local ? chunk->GetLocalRequisitionIndex() : chunk->GetExternalRequisitionIndex(requestCellTag);

            if (newRequisitionIndex == curRequisitionIndex) {
                if (recomputeHistoricallyNonVital &&
                    chunk->GetHistoricallyNonVital() &&
                    isDurabilityRequired(chunk->GetAggregatedRequisitionIndex(), chunk))
                {
                    chunk->SetHistoricallyNonVital(false);
                    ScheduleChunkRefresh(chunk);
                }

                continue;
            }

            const auto isChunkDiskSizeFinal = chunk->IsDiskSizeFinal();

            // NB: Changing chunk's requisition may unreference and destroy the old requisition.
            // Worse yet, this may, in turn, weak-unreference some accounts, thus triggering
            // destruction of their control blocks (that hold strong and weak counters).
            // So be sure to use the old requisition *before* setting the new one.
            const auto& requisitionBefore = chunk->GetAggregatedRequisition(requisitionRegistry);
            auto replicationBefore = requisitionBefore.ToReplication();

            UpdateChunkSchemaMasterMemoryUsage(chunk, -1, &requisitionBefore);
            if (isChunkDiskSizeFinal && chunk->IsNative()) {
                UpdateResourceUsage(chunk, -1, &requisitionBefore);
            }

            setChunkRequisitionIndex(chunk, newRequisitionIndex);

            // NB: Don't use requisitionBefore after the change.

            UpdateChunkSchemaMasterMemoryUsage(chunk, +1, nullptr);
            if (isChunkDiskSizeFinal && chunk->IsNative()) {
                UpdateResourceUsage(chunk, +1, nullptr);
            }

            if (chunk->IsForeign()) {
                YT_ASSERT(local);
                auto& crossCellRequest = getCrossCellRequest(chunk);
                auto* crossCellUpdate = crossCellRequest.add_updates();
                ToProto(crossCellUpdate->mutable_chunk_id(), chunk->GetId());
                crossCellUpdate->set_chunk_requisition_index(newRequisitionIndex);
            } else {
                OnChunkUpdated(chunk, replicationBefore);
            }
        }

        for (auto& [cellTag, request] : crossCellRequestMap) {
            FillChunkRequisitionDict(&request, *requisitionRegistry);
            multicellManager->PostToMaster(request, cellTag);
            YT_TLOG_DEBUG("Requesting to update requisition of imported chunks")
                .With("CellTag", cellTag)
                .With("Count", request.updates_size());
        }

        for (const auto& update : updates) {
            requisitionRegistry->Unref(update.TranslatedRequisitionIndex, objectManager);
        }
    }

    void OnChunkUpdated(TChunk* chunk, const TChunkReplication& oldReplication)
    {
        if (chunk->HasConsistentReplicaPlacementHash()) {
            // NB: reacting on RF change is actually not necessary (CRP does not
            // rely on the actual RF of the chunk - instead, it uses a universal
            // upper bound). But enabling/disabling a medium still needs to be handled.
            ConsistentChunkPlacement_->RemoveChunk(chunk, oldReplication, /*missingOk*/ true);
            ConsistentChunkPlacement_->AddChunk(chunk);
        }

        ScheduleChunkRefresh(chunk);
    }

    void HydraRegisterChunkEndorsements(NProto::TReqRegisterChunkEndorsements* request)
    {
        static constexpr int MaxChunkIdsPerLogMessage = 100;

        std::vector<TChunkId> logQueue;
        auto maybeFlushLogQueue = [&] (bool force) {
            if (force || ssize(logQueue) >= MaxChunkIdsPerLogMessage) {
                YT_TLOG_DEBUG("Registered endorsements for chunks")
                    .With("ChunkIds", logQueue);
                logQueue.clear();
            }
        };

        for (const auto& protoChunkId : request->chunk_ids()) {
            auto chunkId = FromProto<TChunkId>(protoChunkId);
            auto* chunk = FindChunk(chunkId);
            if (!IsObjectAlive(chunk)) {
                continue;
            }
            if (!chunk->GetEndorsementRequired()) {
                continue;
            }

            RegisterEndorsement(chunk);
            chunk->SetEndorsementRequired(false);

            logQueue.push_back(chunk->GetId());
            maybeFlushLogQueue(false);
        }

        maybeFlushLogQueue(true);
    }

    void HydraScheduleChunkRequisitionUpdates(NProto::TReqScheduleChunkRequisitionUpdates* request)
    {
        for (const auto& protoChunkId : request->chunk_ids()) {
            auto chunkId = FromProto<TChunkId>(protoChunkId);
            ScheduleChunkRequisitionUpdate(FindChunk(chunkId));
        }
    }

    struct TRequisitionUpdate
    {
        TChunk* Chunk;
        TChunkRequisitionIndex TranslatedRequisitionIndex;
    };

    std::vector<TRequisitionUpdate> TranslateChunkRequisitionUpdateRequest(NProto::TReqUpdateChunkRequisition* request)
    {
        // NB: This is necessary even for local requests as requisition indexes
        // in the request are different from those in the registry.
        auto translateRequisitionIndex = BuildChunkRequisitionIndexTranslator(*request);

        std::vector<TRequisitionUpdate> updates;
        updates.reserve(request->updates_size());

        for (const auto& update : request->updates()) {
            auto chunkId = FromProto<TChunkId>(update.chunk_id());
            auto* chunk = FindChunk(chunkId);
            if (!IsObjectAlive(chunk)) {
                continue;
            }

            auto newRequisitionIndex = translateRequisitionIndex(update.chunk_requisition_index());
            updates.emplace_back(TRequisitionUpdate{chunk, newRequisitionIndex});
        }

        return updates;
    }

    std::function<TChunkRequisitionIndex(TChunkRequisitionIndex)>
    BuildChunkRequisitionIndexTranslator(const NProto::TReqUpdateChunkRequisition& request)
    {
        THashMap<TChunkRequisitionIndex, TChunkRequisitionIndex> remoteToLocalIndexMap;
        remoteToLocalIndexMap.reserve(request.chunk_requisition_dict_size());
        for (const auto& pair : request.chunk_requisition_dict()) {
            auto remoteIndex = pair.index();

            TChunkRequisition requisition;
            FromProto(&requisition, pair.requisition(), Bootstrap_->GetSecurityManager());
            auto localIndex = ChunkRequisitionRegistry_.GetOrCreate(requisition, Bootstrap_->GetObjectManager());

            YT_VERIFY(remoteToLocalIndexMap.emplace(remoteIndex, localIndex).second);
        }

        return [remoteToLocalIndexMap = std::move(remoteToLocalIndexMap)] (TChunkRequisitionIndex remoteIndex) {
            // The remote side must provide a dictionary entry for every index it sends us.
            return GetOrCrash(remoteToLocalIndexMap, remoteIndex);
        };
    }

    void ExportChunks(
        TTransaction* transaction,
        TRange<TChunkRawPtr> chunks,
        TCellTag destinationCellTag,
        google::protobuf::RepeatedPtrField<TChunkImportData>* importRequests) override
    {
        YT_VERIFY(HasMutationContext());
        YT_VERIFY(transaction->IsNative());
        YT_VERIFY(transaction->GetPersistentState() == ETransactionState::Active);
        YT_VERIFY(transaction->IsReplicatedToCell(destinationCellTag));

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsRegisteredMasterCell(destinationCellTag));

        std::vector<std::pair<TChunk*, TCellTag>> request;
        request.reserve(chunks.size());
        for (auto chunk : chunks) {
            YT_VERIFY(chunk->IsNative());
            request.emplace_back(chunk, destinationCellTag);
        }

        DoExportChunks(transaction, request, importRequests);
    }

    void DoExportChunks(
        TTransaction* transaction,
        TRange<std::pair<TChunk*, TCellTag>> chunks,
        google::protobuf::RepeatedPtrField<TChunkImportData>* importRequests)
    {
        YT_VERIFY(HasMutationContext());
        YT_ASSERT(transaction->GetPersistentState() == ETransactionState::Active);

        importRequests->Reserve(chunks.size());

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        const auto& tableManager = Bootstrap_->GetTableManager();
        for (auto [chunk, cellTag] : chunks) {
            transactionManager->ExportObject(transaction, chunk, cellTag);

            auto* importData = importRequests->Add();
            ToProto(importData->mutable_id(), chunk->GetId());

            auto* chunkInfo = importData->mutable_info();
            chunkInfo->set_disk_space(chunk->GetDiskSpace());

            ToProto(importData->mutable_meta(), chunk->ChunkMeta());
            if (const auto& schema = chunk->Schema()) {
                tableManager->ExportMasterTableSchema(schema.Get(), cellTag);
                ToProto(importData->mutable_chunk_schema_id(), schema->GetId());
            }

            importData->set_erasure_codec(ToProto(chunk->GetErasureCodec()));
        }

        YT_TLOG_DEBUG("Chunks exported")
            .With("TransactionId", transaction->GetId())
            .With("ChunkCount", chunks.size())
            .With("ChunkIdToDestinationCellTag", MakeShrunkFormattableView(
                    chunks,
                    [] (
                        TStringBuilderBase* builder,
                        std::pair<TChunk*, TCellTag> chunkWithCellTag)
                    {
                        builder->AppendFormat("%v -> %v",
                            chunkWithCellTag.first->GetId(),
                            chunkWithCellTag.second);
                    },
                    /*limit*/ 10));
    }

    void HydraExportChunks(const TCtxExportChunksPtr& /*context*/, TReqExportChunks* request, TRspExportChunks* response)
    {
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->GetTransactionOrThrow(transactionId);
        if (transaction->GetPersistentState() != ETransactionState::Active) {
            transaction->ThrowInvalidState();
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();

        std::vector<std::pair<TChunk*, TCellTag>> parsedRequest;
        parsedRequest.reserve(request->chunks().size());

        for (const auto& exportData : request->chunks()) {
            auto chunkId = FromProto<TChunkId>(exportData.id());
            auto* chunk = GetChunkOrThrow(chunkId);

            if (chunk->IsForeign()) {
                THROW_ERROR_EXCEPTION("Cannot export a foreign chunk %v",
                    chunkId);
            }

            if (chunk->IsJournal()) {
                THROW_ERROR_EXCEPTION("Cannot export a journal chunk %v", chunkId);
            }

            if (chunk->GetChunkType() == EChunkType::Hunk) {
                THROW_ERROR_EXCEPTION("Cannot export a hunk chunk %v", chunkId);
            }

            auto cellTag = FromProto<TCellTag>(exportData.destination_cell_tag());
            if (!multicellManager->IsRegisteredMasterCell(cellTag)) {
                THROW_ERROR_EXCEPTION("Cell %v is not registered",
                    cellTag);
            }

            if (chunk->ChunkMeta() && chunk->ChunkMeta()->FindExtension<NTableClient::NProto::THunkChunkRefsExt>()) {
                THROW_ERROR_EXCEPTION("Chunk %v cannot be exported because it has hunk refs",
                    chunk->GetId());
            }

            parsedRequest.emplace_back(chunk, cellTag);
        }

        DoExportChunks(
            transaction,
            parsedRequest,
            response->mutable_chunks());
    }

    void ValidateImportChunksRequest(
        TTransaction* transaction,
        const google::protobuf::RepeatedPtrField<TChunkImportData>& request)
    {
        if (transaction->GetPersistentState() != ETransactionState::Active) {
            transaction->ThrowInvalidState();
        }

        const auto& tableManager = Bootstrap_->GetTableManager();
        auto thisCellTag = Bootstrap_->GetMulticellManager()->GetCellTag();

        for (const auto& importData : request) {
            auto chunkId = FromProto<TChunkId>(importData.id());
            if (CellTagFromId(chunkId) == thisCellTag) {
                THROW_ERROR_EXCEPTION("Cannot import a native chunk %v", chunkId);
            }

            if (ChunkMap_.Find(chunkId)) {
                continue;
            }

            if (!importData.has_chunk_schema_id()) {
                continue;
            }
            auto chunkSchemaId = FromProto<TMasterTableSchemaId>(importData.chunk_schema_id());
            tableManager->GetMasterTableSchemaOrThrow(chunkSchemaId);
        }
    }

    void ImportChunks(
        TTransaction* transaction,
        const google::protobuf::RepeatedPtrField<TChunkImportData>& request) override
    {
        YT_ASSERT(HasMutationContext());
        YT_ASSERT(transaction->GetPersistentState() == ETransactionState::Active);

        auto thisCellTag = Bootstrap_->GetMulticellManager()->GetCellTag();
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        const auto& tableManager = Bootstrap_->GetTableManager();

        for (const auto& importData : request) {
            auto chunkId = FromProto<TChunkId>(importData.id());
            YT_VERIFY(CellTagFromId(chunkId) != thisCellTag);

            auto* chunk = ChunkMap_.Find(chunkId);
            if (!chunk) {
                chunk = DoCreateChunk(chunkId);
                chunk->SetForeign();

                if (importData.has_chunk_schema_id()) {
                    auto chunkSchemaId = FromProto<TMasterTableSchemaId>(importData.chunk_schema_id());
                    auto* existingChunkSchema = tableManager->GetMasterTableSchema(chunkSchemaId);
                    tableManager->SetChunkSchema(chunk, existingChunkSchema);
                }

                chunk->Confirm(importData.info(), importData.meta());
                UpdateChunkSchemaMasterMemoryUsage(chunk, +1);

                chunk->SetErasureCodec(NErasure::ECodec(importData.erasure_codec()));
                YT_VERIFY(ForeignChunks_.insert(chunk).second);
            }

            transactionManager->ImportObject(transaction, chunk);
        }

        YT_TLOG_DEBUG("Chunks imported")
            .With("TransactionId", transaction->GetId())
            .With("ChunkIds", MakeShrunkFormattableView(
                    request,
                    [] (TStringBuilderBase* builder, const auto& importData) {
                        builder->AppendFormat("%v", FromProto<TChunkId>(importData.id()));
                    },
                    /*limit*/ 10));
    }

    void HydraImportChunks(const TCtxImportChunksPtr& /*context*/, TReqImportChunks* request, TRspImportChunks* /*response*/)
    {
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->GetTransactionOrThrow(transactionId);

        ValidateImportChunksRequest(transaction, request->chunks());
        ImportChunks(transaction, request->chunks());
    }

    void HydraUnstageExpiredChunks(NProto::TReqUnstageExpiredChunks* request) noexcept
    {
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        for (const auto& protoId : request->chunk_ids()) {
            auto chunkId = FromProto<TChunkId>(protoId);
            auto* chunk = FindChunk(chunkId);
            if (!IsObjectAlive(chunk)) {
                continue;
            }

            if (!chunk->IsStaged()) {
                continue;
            }

            if (chunk->IsConfirmed()) {
                continue;
            }

            transactionManager->UnstageObject(chunk->GetStagingTransaction(), chunk, false /*recursive*/);

            YT_TLOG_DEBUG("Unstaged expired chunk")
                .With("ChunkId", chunkId);
        }
    }

    void HydraExecuteBatch(
        const TCtxExecuteBatchPtr& /*context*/,
        TReqExecuteBatch* request,
        TRspExecuteBatch* response)
    {
        auto executeSubrequests = [&] (
            auto* subrequests,
            auto* subresponses,
            auto handler,
            TFormatString<> errorMessage)
        {
            for (auto& subrequest : *subrequests) {
                auto* subresponse = subresponses ? subresponses->Add() : nullptr;
                try {
                    (this->*handler)(&subrequest, subresponse);
                } catch (const std::exception& ex) {
                    YT_TLOG_DEBUG("Failed to execute subrequest")
                        .With(TError(errorMessage).With(ex));
                    if (subresponse) {
                        ToProto(subresponse->mutable_error(), TError(ex));
                    }
                }
            }
        };

        executeSubrequests(
            request->mutable_create_chunk_subrequests(),
            response ? response->mutable_create_chunk_subresponses() : nullptr,
            &TChunkManager::ExecuteCreateChunkSubrequest,
            "Error creating chunk");

        executeSubrequests(
            request->mutable_confirm_chunk_subrequests(),
            response ? response->mutable_confirm_chunk_subresponses() : nullptr,
            &TChunkManager::ExecuteConfirmChunkSubrequest,
            "Error confirming chunk");

        executeSubrequests(
            request->mutable_seal_chunk_subrequests(),
            response ? response->mutable_seal_chunk_subresponses() : nullptr,
            &TChunkManager::ExecuteSealChunkSubrequest,
            "Error sealing chunk");

        executeSubrequests(
            request->mutable_create_chunk_lists_subrequests(),
            response ? response->mutable_create_chunk_lists_subresponses() : nullptr,
            &TChunkManager::ExecuteCreateChunkListsSubrequest,
            "Error creating chunk lists");

        executeSubrequests(
            request->mutable_unstage_chunk_tree_subrequests(),
            response ? response->mutable_unstage_chunk_tree_subresponses() : nullptr,
            &TChunkManager::ExecuteUnstageChunkTreeSubrequest,
            "Error unstaging chunk tree");

        executeSubrequests(
            request->mutable_attach_chunk_trees_subrequests(),
            response ? response->mutable_attach_chunk_trees_subresponses() : nullptr,
            &TChunkManager::ExecuteAttachChunkTreesSubrequest,
            "Error attaching chunk trees");
    }

    void HydraCreateChunk(
        const TCtxCreateChunkPtr& /*context*/,
        TReqCreateChunk* request,
        TRspCreateChunk* response)
    {
        ExecuteCreateChunkSubrequest(request, response);
    }

    void HydraConfirmChunk(
        const TCtxConfirmChunkPtr& /*context*/,
        TReqConfirmChunk* request,
        TRspConfirmChunk* response)
    {
        ExecuteConfirmChunkSubrequest(request, response);
    }

    void HydraAddOffshoreReplicas(NProto::TReqAddOffshoreReplicas* request)
    {
        auto chunkId = FromProto<TChunkId>(request->chunk_id());
        auto* chunk = FindChunk(chunkId);
        if (!IsObjectAlive(chunk)) {
            return;
        }

        auto replicas = FromProto<TChunkReplicaWithLocationList>(request->replicas());

        for (const auto& replica : replicas) {
            YT_VERIFY(replica.GetNodeId() == OffshoreNodeId);
            auto mediumIndex = replica.GetMediumIndex();
            auto* medium = FindMediumByIndex(mediumIndex);
            if (!IsObjectAlive(medium) || !medium->IsOffshore()) {
                continue;
            }
            TAugmentedStoredChunkReplicaPtr storedReplica(
                medium,
                replica.GetReplicaIndex());
            chunk->AddReplica(storedReplica, medium, /*approved*/ true);
            ScheduleChunkRefresh(chunk);
        }
    }

    void HydraSealChunk(
        const TCtxSealChunkPtr& /*context*/,
        TReqSealChunk* request,
        TRspSealChunk* response)
    {
        ExecuteSealChunkSubrequest(request, response);
    }

    void HydraScheduleChunkSeal(
        const TCtxScheduleChunkSealPtr& /*context*/,
        TReqScheduleChunkSeal* request,
        TRspScheduleChunkSeal* /*response*/)
    {
        YT_VERIFY(HasMutationContext());

        auto chunkId = FromProto<TChunkId>(request->chunk_id());
        auto* chunk = GetChunkOrThrow(chunkId);

        if (!ValidateChunkSealable(chunk)) {
            return;
        }

        if (chunk->GetChunkFormat() != EChunkFormat::JournalDistributed) {
            THROW_ERROR_EXCEPTION(
                "Cannot schedule sealing for chunk %v with format %Qlv; only chunks with format %Qlv are supported",
                chunk->GetId(),
                chunk->GetChunkFormat(),
                EChunkFormat::JournalDistributed);
        }

        chunk->SetSealable(true);
        ScheduleChunkSeal(chunk);

        YT_TLOG_DEBUG("Chunk marked as sealable and scheduled for sealing")
            .With("ChunkId", chunk->GetId());
    }

    void HydraCreateChunkLists(
        const TCtxCreateChunkListsPtr& /*context*/,
        TReqCreateChunkLists* request,
        TRspCreateChunkLists* response)
    {
        ExecuteCreateChunkListsSubrequest(request, response);
    }

    void HydraUnstageChunkTree(
        const TCtxUnstageChunkTreePtr& /*context*/,
        TReqUnstageChunkTree* request,
        TRspUnstageChunkTree* response)
    {
        ExecuteUnstageChunkTreeSubrequest(request, response);
    }

    void HydraUnstageChunkTrees(
        const TCtxUnstageChunkTreesPtr& /*context*/,
        TReqUnstageChunkTrees* request,
        TRspUnstageChunkTrees* /*response*/)
    {
        YT_VERIFY(HasMutationContext());

        const auto recursive = request->recursive();
        std::vector<TChunkTree*> chunkTrees;
        chunkTrees.reserve(request->chunk_tree_ids_size());
        for (const auto& chunkTreeIdProto : request->chunk_tree_ids()) {
            auto chunkTreeId = FromProto<TChunkTreeId>(chunkTreeIdProto);
            chunkTrees.push_back(GetChunkTreeOrThrow(chunkTreeId));
        }

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        for (auto* chunkTree : chunkTrees) {
            transactionManager->UnstageObject(chunkTree->GetStagingTransaction(), chunkTree, recursive);
        }

        YT_TLOG_DEBUG("Chunk trees unstaged")
            .With("ChunkTreeCount", request->chunk_tree_ids_size())
            .With("Recursive", recursive);
    }

    void HydraAttachChunkTrees(
        const TCtxAttachChunkTreesPtr& /*context*/,
        TReqAttachChunkTrees* request,
        TRspAttachChunkTrees* response)
    {
        ExecuteAttachChunkTreesSubrequest(request, response);
    }

    void HydraDetachChunkTrees(
        const TCtxDetachChunkTreesPtr& /*context*/,
        TReqDetachChunkTrees* request,
        TRspDetachChunkTrees* /*response*/)
    {
        YT_VERIFY(HasMutationContext());

        auto parentId = FromProto<TChunkListId>(request->parent_id());
        auto* parent = GetChunkListOrThrow(parentId);

        auto policy = DeriveChunkTreeDetachPolicy(parent);

        std::vector<TChunkTreeRawPtr> children;
        children.reserve(request->child_ids_size());
        for (const auto& protoChildId : request->child_ids()) {
            children.push_back(GetChunkTreeOrThrow(FromProto<TChunkTreeId>(protoChildId)));
        }

        DetachFromChunkList(parent, children, policy);

        YT_TLOG_DEBUG("Chunk trees detached")
            .With("ParentId", parentId)
            .With("ChildIds", MakeShrunkFormattableView(children, TObjectIdFormatter(), 500))
            .With("Policy", policy);
    }

    void ExecuteCreateChunkSubrequest(
        TReqCreateChunk* subrequest,
        TRspCreateChunk* subresponse)
    {
        YT_VERIFY(HasMutationContext());

        auto chunkType = FromProto<EObjectType>(subrequest->type());
        bool isErasure = IsErasureChunkType(chunkType);
        bool isJournal = IsJournalChunkType(chunkType);
        auto erasureCodecId = isErasure ? FromProto<NErasure::ECodec>(subrequest->erasure_codec()) : NErasure::ECodec::None;
        int readQuorum = isJournal ? subrequest->read_quorum() : 0;
        int writeQuorum = isJournal ? subrequest->write_quorum() : 0;

        const auto& config = GetDynamicConfig();
        if (isErasure) {
            ValidateErasureCodec(erasureCodecId, config->ForbiddenErasureCodecs);
        }

        i64 replicaLagLimit = 0;
        // COMPAT(gritukan)
        if (isJournal) {
            if (subrequest->has_replica_lag_limit()) {
                replicaLagLimit = subrequest->replica_lag_limit();
            } else {
                replicaLagLimit = MaxReplicaLagLimit;
            }
        }

        const auto& mediumName = subrequest->medium_name();
        auto* medium = GetMediumByNameOrThrow(mediumName);
        int mediumIndex = medium->GetIndex();

        // NB(achulkov2): It makes no sense to place erasure chunks on offshore media, since offshore media ensure durability on their own.
        // NB: Instead, we could allow utilizing optimizations of underlying storage systems, e.g. the same erasure coding.
        THROW_ERROR_EXCEPTION_IF(medium->IsOffshore() && isErasure, "Erasure chunks cannot be placed on offshore media");
        // NB: Not supported for now, but theoretically possible, if the underlying storage supports appending to files.
        THROW_ERROR_EXCEPTION_IF(medium->IsOffshore() && isJournal, "Journal chunks cannot be placed on offshore media");

        auto replicationFactor = subrequest->replication_factor();
        if (isErasure) {
            replicationFactor = 1;
        }
        if (medium->IsOffshore()) {
            replicationFactor = 1;
        }
        ValidateReplicationFactor(replicationFactor);

        auto transactionId = FromProto<TTransactionId>(subrequest->transaction_id());

        MaybeLogCypressTransactionInChunkServiceRequest(transactionId, *subrequest);

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->GetTransactionOrThrow(transactionId);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* account = securityManager->GetAccountByNameOrThrow(subrequest->account(), true /*activeLifeStageOnly*/);

        auto overlayed = subrequest->overlayed();
        auto consistentReplicaPlacementHash = subrequest->consistent_replica_placement_hash();

        if (subrequest->validate_resource_usage_increase()) {
            auto resourceUsageIncrease = TClusterResources()
                .SetChunkCount(1)
                .SetMediumDiskSpace(mediumIndex, 1)
                .SetDetailedMasterMemory(EMasterMemoryType::Chunks, 1);
            securityManager->ValidateResourceUsageIncrease(account, resourceUsageIncrease);
        }

        TChunkList* chunkList = nullptr;
        if (subrequest->has_chunk_list_id()) {
            auto chunkListId = FromProto<TChunkListId>(subrequest->chunk_list_id());
            chunkList = GetChunkListOrThrow(chunkListId);
            if (!overlayed) {
                chunkList->ValidateLastChunkSealed();
            }
            chunkList->ValidateUniqueAncestors();
        }

        auto hintId = FromProto<TChunkId>(subrequest->chunk_id());

        // NB: Once the chunk is created, no exceptions could be thrown.
        auto* chunk = CreateChunk(
            transaction,
            chunkList,
            chunkType,
            account,
            replicationFactor,
            erasureCodecId,
            medium,
            readQuorum,
            writeQuorum,
            subrequest->movable(),
            subrequest->vital(),
            overlayed,
            consistentReplicaPlacementHash,
            replicaLagLimit,
            hintId);

        if (chunk->HasConsistentReplicaPlacementHash()) {
            ConsistentChunkPlacement_->AddChunk(chunk);
        }

        if (subresponse) {
            auto sessionId = TSessionId(chunk->GetId(), mediumIndex);
            ToProto(subresponse->mutable_session_id(), sessionId);
        }
    }

    void ExecuteConfirmChunkSubrequest(
        TReqConfirmChunk* subrequest,
        TRspConfirmChunk* subresponse)
    {
        YT_VERIFY(HasMutationContext());

        if (!subrequest->location_uuids_supported()) {
            THROW_ERROR_EXCEPTION("Chunk confirmation without location uuids is forbidden");
        }

        auto replicas = FromProto<TChunkReplicaWithLocationList>(subrequest->replicas());
        auto chunkId = FromProto<TChunkId>(subrequest->chunk_id());
        auto schemaId = FromProto<TMasterTableSchemaId>(subrequest->schema_id());

        auto* chunk = GetChunkOrThrow(chunkId);
        auto validationResult = ValidateConfirmChunk(
            chunk,
            subrequest->chunk_meta(),
            schemaId,
            /*validateChunkMeta*/ true);
        validationResult.ThrowOnError();
        ConfirmChunk(
            chunk,
            replicas,
            subrequest->chunk_info(),
            subrequest->chunk_meta(),
            validationResult.Value());

        if (subresponse) {
            if (subrequest->request_statistics()) {
                // NB: Do not include referenced hunk data in case of a non-hunk chunk because it is irrelevant
                // to the confirming writer. All hunk statistics are known within the same writing session.
                auto dataStatistics = IsHunkChunkFormat(chunk->GetChunkFormat())
                    ? chunk->GetHunkStatistics().ToDataStatistics()
                    : chunk->GetStatistics(/*includeReferencedHunkData*/ false).ToDataStatistics();

                ToProto(subresponse->mutable_statistics(), dataStatistics);
            }
            subresponse->set_revision(ToProto(GetCurrentMutationContext()->GetVersion().ToRevision()));
        }
    }

    void ExecuteSealChunkSubrequest(
        TReqSealChunk* subrequest,
        TRspSealChunk* /*subresponse*/)
    {
        YT_VERIFY(HasMutationContext());

        auto chunkId = FromProto<TChunkId>(subrequest->chunk_id());
        auto* chunk = GetChunkOrThrow(chunkId);

        const auto& info = subrequest->info();
        SealChunk(chunk, info);
    }

    void ExecuteCreateChunkListsSubrequest(
        TReqCreateChunkLists* subrequest,
        TRspCreateChunkLists* subresponse)
    {
        YT_VERIFY(HasMutationContext());

        auto transactionId = FromProto<TTransactionId>(subrequest->transaction_id());
        int count = subrequest->count();

        MaybeLogCypressTransactionInChunkServiceRequest(transactionId, *subrequest);

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->GetTransactionOrThrow(transactionId);

        std::vector<TChunkListId> chunkListIds;
        chunkListIds.reserve(count);
        auto kind = [&] {
            if (subrequest->has_kind()) {
                return FromProto<EChunkListKind>(subrequest->kind());
            }
            // COMPAT(babenko): the bool flag predates the explicit "kind" field.
            return subrequest->is_hunk_chunk_list()
                ? EChunkListKind::Hunk
                : EChunkListKind::Static;
        }();
        for (int index = 0; index < count; ++index) {
            auto* chunkList = DoCreateChunkList(kind);
            StageChunkList(chunkList, transaction, nullptr);
            transactionManager->StageObject(transaction, chunkList);
            ToProto(subresponse->add_chunk_list_ids(), chunkList->GetId());
            chunkListIds.push_back(chunkList->GetId());
        }

        YT_TLOG_DEBUG("Chunk lists created")
            .With("ChunkListIds", MakeShrunkFormattableView(chunkListIds, TDefaultFormatter(), 500))
            .With("TransactionId", transaction->GetId());
    }

    void ExecuteUnstageChunkTreeSubrequest(
        TReqUnstageChunkTree* subrequest,
        TRspUnstageChunkTree* /*subresponse*/)
    {
        YT_VERIFY(HasMutationContext());

        auto chunkTreeId = FromProto<TTransactionId>(subrequest->chunk_tree_id());
        auto recursive = subrequest->recursive();

        auto* chunkTree = GetChunkTreeOrThrow(chunkTreeId);
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->UnstageObject(chunkTree->GetStagingTransaction(), chunkTree, recursive);

        YT_TLOG_DEBUG("Chunk tree unstaged")
            .With("ChunkTreeId", chunkTreeId)
            .With("Recursive", recursive);
    }

    void ExecuteAttachChunkTreesSubrequest(
        TReqAttachChunkTrees* subrequest,
        TRspAttachChunkTrees* subresponse)
    {
        YT_VERIFY(HasMutationContext());

        auto parentId = FromProto<TChunkListId>(subrequest->parent_id());
        auto* parent = GetChunkListOrThrow(parentId);
        auto transactionId = subrequest->has_transaction_id()
            ? FromProto<TTransactionId>(subrequest->transaction_id())
            : NullTransactionId;

        MaybeLogCypressTransactionInChunkServiceRequest(transactionId, *subrequest);

        if (parent->GetKind() == EChunkListKind::HunkStorageRoot ||
            parent->GetKind() == EChunkListKind::HunkTablet)
        {
            THROW_ERROR_EXCEPTION("Attempted to attach chunks to hunk storage chunk list %v of kind %Qlv",
                parentId,
                parent->GetKind());
        }

        if (parent->GetKind() == EChunkListKind::HunkRoot) {
            THROW_ERROR_EXCEPTION("Attempted to attach chunks to hunk chunk list %v of kind %Qlv",
                parentId,
                parent->GetKind());
        }

        std::vector<TChunkTreeRawPtr> children;
        children.reserve(subrequest->child_ids_size());
        for (const auto& protoChildId : subrequest->child_ids()) {
            auto childId = FromProto<TChunkTreeId>(protoChildId);
            auto* child = GetChunkTreeOrThrow(childId);

            if (IsJournalChunkType(child->GetType())) {
                if (parent->GetKind() != EChunkListKind::Hunk &&
                    parent->GetKind() != EChunkListKind::JournalRoot &&
                    parent->GetKind() != EChunkListKind::Scratch)
                {
                    YT_TLOG_ALERT("Attempted to attach journal chunk to chunk list of unexpected kind")
                        .With("ChunkTreeId", childId)
                        .With("Type", child->GetType())
                        .With("ChunkListId", parent->GetId())
                        .With("ChunkListKind", parent->GetKind());
                    THROW_ERROR_EXCEPTION("Attempted to attach journal chunk %v to chunk list %v of unexpected kind %Qlv",
                        childId,
                        parent->GetId(),
                        parent->GetKind());
                }

                // NB: This forbids e.g. exporting queue's chunks into a static table if some hunk journal chunks are not sealed yet.
                // Apart from attaching unsealed journal hunk chunks looking too sketchy, this condition is necessary
                // for proper statistics managment upon chunks attachment, as unsealed journal chunks effectively have null statistics.
                if (parent->GetKind() == EChunkListKind::Hunk && !child->AsChunk()->IsSealed()) {
                    THROW_ERROR_EXCEPTION("Attempted to attach unsealed journal chunk %v to a hunk chunk list %v",
                        childId,
                        parent->GetId());
                }
            }

            if (parent->GetKind() == EChunkListKind::SortedDynamicSubtablet ||
                parent->GetKind() == EChunkListKind::SortedDynamicTablet)
            {
                if (!IsBlobChunkType(child->GetType())) {
                    YT_TLOG_ALERT("Attempted to attach chunk tree of unexpected type to a dynamic table")
                        .With("ChunkTreeId", childId)
                        .With("Type", child->GetType())
                        .With("ChunkListId", parent->GetId())
                        .With("ChunkListKind", parent->GetKind());
                    continue;
                }

                if (transactionId) {
                    // Bulk insert. Inserted chunks inherit transaction timestamp.
                    auto chunkView = CreateChunkView(
                        child->AsChunk(),
                        TChunkViewModifier().WithTransactionId(transactionId));
                    children.push_back(chunkView);
                } else {
                    // Remote copy or bulk insert with output_timestamp. Inserted chunks preserve original timestamps.
                    children.push_back(child);
                }
            } else {
                children.push_back(child);
            }
            // YT-6542: Make sure we never attach a chunk list to its parent more than once.
            if (child->GetType() == EObjectType::ChunkList) {
                auto* chunkListChild = child->AsChunkList();
                for (auto someParent : chunkListChild->Parents()) {
                    if (someParent == parent) {
                        THROW_ERROR_EXCEPTION("Chunk list %v already has %v as its parent",
                            chunkListChild->GetId(),
                            parent->GetId());
                    }
                }
            }
        }

        AttachToChunkList(parent, children);

        if (subrequest->request_statistics()) {
            if (parent->IsHunkRelated()) {
                ToProto(subresponse->mutable_statistics(), parent->HunkStatistics().ToDataStatistics());
            } else {
                // NB: Referenced hunk data statistics (if any) are included here and not in hunk data statistics.
                // Sum over both chunk trees will produce correct statistics.
                ToProto(
                    subresponse->mutable_statistics(),
                    parent->Statistics().ToDataStatistics());
            }
        }

        YT_TLOG_DEBUG("Chunk trees attached")
            .With("ParentId", parentId)
            .With("ChildIds", MakeShrunkFormattableView(children, TObjectIdFormatter(), 500))
            .With("TransactionId", transactionId);
    }

    void MaybeLogCypressTransactionInChunkServiceRequest(
        TTransactionId transactionId,
        const ::google::protobuf::Message& subrequest)
    {
        constexpr static auto AllowedRoles =
            EMasterCellRoles::CypressNodeHost |
            EMasterCellRoles::SequoiaNodeHost |
            EMasterCellRoles::TransactionCoordinator |
            EMasterCellRoles::ExTransactionCoordinator;

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (Any(multicellManager->GetMasterCellRoles(Bootstrap_->GetCellTag()) & AllowedRoles)) {
            return;
        }

        YT_TLOG_TRACE_IF(
            transactionId && IsCypressTransactionType(TypeFromId(transactionId)) && CellTagFromId(transactionId) != Bootstrap_->GetCellTag(),
            "Unexpected Cypress transaction in ChunkService request")
            .With("TransactionId", transactionId)
            .With("RequestType", subrequest.GetTypeName());
    }

    void SaveKeys(NCellMaster::TSaveContext& context) const
    {
        ChunkMap_.SaveKeys(context);
        ChunkListMap_.SaveKeys(context);
        MediumMap_.SaveKeys(context);
        ChunkViewMap_.SaveKeys(context);
        DynamicStoreMap_.SaveKeys(context);
    }

    void SaveHistogramValues(
        NCellMaster::TSaveContext& context,
        const THistogramSnapshot& snapshot) const
    {
        Save(context, snapshot.Bounds);
        Save(context, snapshot.Values);
    }

    void SaveValues(NCellMaster::TSaveContext& context) const
    {
        using NYT::Save;

        ChunkMap_.SaveValuesParallel(context);
        ChunkListMap_.SaveValuesParallel(context);
        MediumMap_.SaveValues(context);
        Save(context, ChunkRequisitionRegistry_);
        Save(context, ChunkListsAwaitingRequisitionTraverse_);
        ChunkViewMap_.SaveValues(context);
        DynamicStoreMap_.SaveValues(context);

        Save(context, ConsistentReplicaPlacementTokenDistribution_);

        SaveHistogramValues(context, ChunkRowCountHistogram_.GetSnapshot());
        SaveHistogramValues(context, ChunkCompressedDataSizeHistogram_.GetSnapshot());
        SaveHistogramValues(context, ChunkUncompressedDataSizeHistogram_.GetSnapshot());
        SaveHistogramValues(context, ChunkDataWeightHistogram_.GetSnapshot());

        Save(context, SequoiaChunkPurgatory_);
        Save(context, VerboselyLoggedChunks_);
        Save(context, LastSequoiaReplicasCommitTimestamp_);

        ChunkProlongator_.Save(context);
    }

    void LoadKeys(NCellMaster::TLoadContext& context)
    {
        ChunkMap_.LoadKeys(context);
        ChunkListMap_.LoadKeys(context);
        MediumMap_.LoadKeys(context);
        ChunkViewMap_.LoadKeys(context);
        DynamicStoreMap_.LoadKeys(context);
    }

    void LoadHistogramValues(
        NCellMaster::TLoadContext& context,
        TGaugeHistogram& histogram)
    {
        THistogramSnapshot snapshot;
        Load(context, snapshot.Bounds);
        Load(context, snapshot.Values);
        histogram.LoadSnapshot(snapshot);
    }

    void UpdateChunkCount(TChunk* chunk, int delta)
    {
        if (chunk->IsErasure()) {
            ErasureChunkCount_ += delta;
        } else {
            RegularChunkCount_ += delta;
        }
    }

    void LoadValues(NCellMaster::TLoadContext& context)
    {
        using NYT::Load;

        ChunkMap_.LoadValuesParallel(context);
        ChunkListMap_.LoadValuesParallel(context);
        MediumMap_.LoadValues(context);

        // COMPAT(kvk1920): move to OnAfterSnapshotLoaded
        for (auto [mediumId, medium] : MediumMap_) {
            if (auto error = CheckObjectName(medium->GetName()); !error.IsOK()) {
                YT_TLOG_ALERT("Medium with invalid name encountered")
                    .With("Id", mediumId)
                    .With("Index", medium->GetIndex())
                    .With("Name", medium->GetName())
                    .With(error);
            }

            RegisterMedium(medium);
        }

        Load(context, ChunkRequisitionRegistry_);
        Load(context, ChunkListsAwaitingRequisitionTraverse_);
        ChunkViewMap_.LoadValues(context);
        DynamicStoreMap_.LoadValues(context);

        Load(context, ConsistentReplicaPlacementTokenDistribution_);

        LoadHistogramValues(context, ChunkRowCountHistogram_);
        LoadHistogramValues(context, ChunkCompressedDataSizeHistogram_);
        LoadHistogramValues(context, ChunkUncompressedDataSizeHistogram_);
        LoadHistogramValues(context, ChunkDataWeightHistogram_);

        if (context.GetVersion() < EMasterReign::ChangeSequoiaChunkPurgatory) {
            THashMap<TChunkId, TCompactVector<TSequoiaChunkReplica, 3>> legacySequoiaChunkPurgatory;
            Load(context, legacySequoiaChunkPurgatory);
            for (const auto& [chunkId, replicas] : legacySequoiaChunkPurgatory) {
                InsertOrCrash(SequoiaChunkPurgatory_, std::make_pair(chunkId, 1));
            }
        } else if (context.GetVersion() < EMasterReign::SequoiaChunkPurgatoryRecordsCount) {
            THashSet<TChunkId> legacySequoiaChunkPurgatory;
            Load(context, legacySequoiaChunkPurgatory);
            for (const auto& chunkId : legacySequoiaChunkPurgatory) {
                InsertOrCrash(SequoiaChunkPurgatory_, std::make_pair(chunkId, 1));
            }
        } else {
            Load(context, SequoiaChunkPurgatory_);
        }

        if (context.GetVersion() >= EMasterReign::VerboseChunkLogging) {
            Load(context, VerboselyLoggedChunks_);
        }

        if (context.GetVersion() >= EMasterReign::PersistLastSequoiaReplicasCommitTimestamp) {
            Load(context, LastSequoiaReplicasCommitTimestamp_);
        }

        if (context.GetVersion() >= EMasterReign::DynamicTableChunkProlongation) {
            ChunkProlongator_.Load(context);
        }

        RecomputeHistoricallyNonVital_ = context.GetVersion() < EMasterReign::IncreaseVitalReplicationFactor;
        ClearSequoiaLastSeenReplicasOnMaster_ = context.GetVersion() < EMasterReign::ClearSequoiaLastSeenReplicasOnMaster;

        RecomputeHunkRelatedChunkStatistics_ = context.GetVersion() < EMasterReign::HunkChunkTreeStatisticsOverhaul ||
            (context.GetVersion() >= EMasterReign::Start_26_2 &&
             context.GetVersion() < EMasterReign::HunkChunkTreeStatisticsOverhaul_26_2);

        RecomputeHunkRelatedChunkStatisticsAgain_ = context.GetVersion() < EMasterReign::RecomputeHunkRelatedChunkStatisticsAgain ||
            (context.GetVersion() >= EMasterReign::Start_26_2 &&
             context.GetVersion() < EMasterReign::RecomputeHunkRelatedChunkStatisticsAgain_26_2);

        FixHunkChunkWeightStatisticsHistogram_ = context.GetVersion() < EMasterReign::FixHunkChunkWeightStatisticsHistogram ||
            (context.GetVersion() >= EMasterReign::Start_26_2 &&
             context.GetVersion() < EMasterReign::FixHunkChunkWeightStatisticsHistogram_26_2);

        if (FixHunkChunkWeightStatisticsHistogram_) {
            ChunkRowCountHistogram_.Reset();
            ChunkCompressedDataSizeHistogram_.Reset();
            ChunkUncompressedDataSizeHistogram_.Reset();
            ChunkDataWeightHistogram_.Reset();
        }
    }

    void OnBeforeSnapshotLoaded() override
    {
        TMasterAutomatonPart::OnBeforeSnapshotLoaded();
    }

    template <class T>
    TParallelRunner<T> CreateBackgroundParallelRunner(i64 batchSize)
    {
        if (auto backgroundThreadPool = Bootstrap_->GetHydraFacade()->GetSnapshotLoadBackgroundThreadPool()) {
            return TParallelRunner<T>::CreateAsync(
                backgroundThreadPool->GetInvoker(),
                batchSize);
        } else {
            return TParallelRunner<T>::CreateSync();
        }
    }

    void UpdateMasterStoredChunkReplicaCount(TChunk* chunk, int delta)
    {
        if (chunk->IsJournal()) {
            MasterStoredJournalReplicaCount_ += delta;
        } else {
            MasterStoredBlobReplicaCount_ += delta;
        }
    }

    void OnAfterSnapshotLoaded() override
    {
        TMasterAutomatonPart::OnAfterSnapshotLoaded();

        // Populate nodes' chunk replica sets.
        // Compute chunk replica count.

        std::vector<TChunk*> crpChunks;
        {
            YT_TLOG_INFO("Started initializing chunks");

            constexpr int ChunkBatchSize = 100'000;
            auto runner = CreateBackgroundParallelRunner<TChunk*>(ChunkBatchSize);

            for (auto [_, chunk] : ChunkMap_) {
                RegisterChunk(chunk);

                if (ClearSequoiaLastSeenReplicasOnMaster_) {
                    auto chunkSequoiaConfig = GetChunkSequoiaConfig(chunk->GetId(), GetDynamicConfig()->SequoiaChunkReplicas);
                    if (chunkSequoiaConfig.StoreInSequoia && !chunkSequoiaConfig.StoreSequoiaReplicasOnMaster) {
                        chunk->ClearLastSeenReplicas();
                    }
                }

                if (chunk->HasConsistentReplicaPlacementHash()) {
                    crpChunks.push_back(chunk);
                }

                if (NeedRecomputeChunkWeightStatisticsHistogram_ ||
                    FixHunkChunkWeightStatisticsHistogram_)
                {
                    UpdateChunkWeightStatisticsHistogram(chunk, /*add*/ true);
                }

                if (chunk->IsForeign()) {
                    EmplaceOrCrash(ForeignChunks_, chunk);
                }

                // We may have replicas from non-online nodes here.
                auto replicaCount = std::ssize(chunk->GetStoredReplicaList(/*includeNonOnlineReplicas*/ true));
                UpdateMasterStoredChunkReplicaCount(chunk, replicaCount);

                runner.Add(chunk);

                UpdateChunkCount(chunk, +1);

                if (RecomputeHistoricallyNonVital_ &&
                    !IsDurabilityRequiredForChunk(chunk, chunk->GetAggregatedRequisitionIndex()))
                {
                    chunk->SetHistoricallyNonVital(true);
                }
            }

            runner.Run([] (TChunk* chunk) {
                YT_ASSERT_THREAD_AFFINITY_ANY();

                // We may have replicas from non-online nodes here.
                for (auto replica : chunk->GetStoredReplicaList(/*includeNonOnlineReplicas*/ true)) {
                    auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
                    if (!locationReplica) {
                        continue;
                    }
                    auto* location = locationReplica->AsChunkLocationPtr();
                    auto* scratchData = location->GetLoadScratchData();
                    scratchData->Replicas[scratchData->CurrentReplicaIndex++] = TChunkPtrWithReplicaInfo(
                        chunk,
                        replica.GetReplicaIndex(),
                        replica.GetReplicaState());
                }
            })
                .BlockingGet()
                .ThrowOnError();

            YT_TLOG_INFO("Finished initializing chunks");
        }

        {
            YT_TLOG_INFO("Started initializing chunk locations");

            constexpr int LocationBatchSize = 100;
            auto runner = CreateBackgroundParallelRunner<TChunkLocation*>(LocationBatchSize);

            const auto& nodeTracker = Bootstrap_->GetNodeTracker();
            for (auto [_, node] : nodeTracker->Nodes()) {
                for (auto location : node->ChunkLocations()) {
                    runner.Add(location);
                }
            }

            runner.Run([] (TChunkLocation* location) {
                YT_ASSERT_THREAD_AFFINITY_ANY();

                const auto* scratchData = location->GetLoadScratchData();
                YT_VERIFY(scratchData->CurrentReplicaIndex == std::ssize(scratchData->Replicas));
                for (auto replica : scratchData->Replicas) {
                    location->AddReplica(replica);
                }

                location->ResetLoadScratchData();
            })
                .BlockingGet()
                .ThrowOnError();

            YT_TLOG_INFO("Finished initializing chunk locations");
        }

        {
            YT_TLOG_INFO("Started initializing nodes");

            const auto& nodeTracker = Bootstrap_->GetNodeTracker();
            for (auto [_, node] : nodeTracker->Nodes()) {
                if (!IsObjectAlive(node)) {
                    continue;
                }

                for (auto location : node->ChunkLocations()) {
                    for (auto [chunk, revision] : location->ReplicaEndorsements()) {
                        YT_VERIFY(!chunk->GetLocationWithEndorsement());
                        chunk->SetLocationWithEndorsement(location);
                    }
                    EndorsementCount_ += ssize(location->ReplicaEndorsements());
                    DestroyedReplicaCount_ += location->GetDestroyedReplicasCount();
                }
            }

            InitBuiltins();

            for (auto [_, node] : nodeTracker->Nodes()) {
                if (!IsObjectAlive(node)) {
                    continue;
                }

                if (node->IsValidWriteTarget()) {
                    ConsistentChunkPlacement_->AddNode(node);
                }
            }

            YT_TLOG_INFO("Finished initializing nodes");
        }

        {
            YT_TLOG_INFO("Started initializing chunk placement");

            CrpChunkCount_ = std::ssize(crpChunks);
            for (auto* chunk : crpChunks) {
                // NB: Chunks are added after nodes!
                ConsistentChunkPlacement_->AddChunk(chunk);
            }

            ChunkPlacement_->Initialize();

            YT_TLOG_INFO("Finished initializing chunk placement");
        }

        if (RecomputeHunkRelatedChunkStatistics_) {
            RecomputeHunkRelatedChunkStatistics();
        } else if (RecomputeHunkRelatedChunkStatisticsAgain_) {
            RecomputeHunkRelatedChunkStatisticsAgain();
        }

        if (RecomputeHunkRelatedChunkStatisticsAgain_) {
            for (auto [nodeId, node] : Bootstrap_->GetCypressManager()->Nodes()) {
                if (!IsTableType(node->GetType()) || !node->As<TTableNode>()->IsDynamic()) {
                    continue;
                }

                auto* tabletOwner = node->As<TTabletOwnerBase>();
                auto tabletStatistics = tabletOwner->GetTabletStatistics();

                if (tabletStatistics.HunkUncompressedDataSize > 0) {
                    tabletOwner->ResetTabletStatistics();
                    for (auto tablet : tabletOwner->Tablets()) {
                        tabletOwner->AccountTabletStatistics(tablet->GetTabletStatistics());
                    }
                }
            }
        }
    }

    // COMPAT(akozhikhov)
    void RecomputeHunkRelatedChunkStatistics()
    {
        YT_TLOG_INFO("Started recomputing hunk related chunk statistics");

        for (auto [_, chunk] : ChunkMap_) {
            if (!chunk->IsConfirmed()) {
                continue;
            }

            if (auto hunkChunkRefsExt = chunk->ChunkMeta()->FindExtension<NTableClient::NProto::THunkChunkRefsExt>()) {
                TChunkTreeStatistics statisticsDelta;

                TEnumIndexedArray<NErasure::ECodec, i64> codecToDataSize;
                for (const auto& protoRef : hunkChunkRefsExt->refs()) {
                    auto hunkChunkId = FromProto<TChunkId>(protoRef.chunk_id());
                    auto* hunkChunk = FindChunk(hunkChunkId);
                    if (!IsObjectAlive(hunkChunk)) {
                        YT_TLOG_ALERT("Upon recomputation of hunk related chunk statistics encountered hunk reference leading to an unknown hunk chunk")
                            .With("ChunkId", chunk->GetId())
                            .With("HunkChunkId", hunkChunkId);
                        continue;
                    }

                    auto hunkDataWeight = protoRef.total_hunk_length();
                    auto hunkDataSize = ComputeHunkDataSize(protoRef);

                    hunkChunk->AccumulateNewlyReferencedHunkStatistics(hunkDataWeight, hunkDataSize);

                    statisticsDelta.HunkDataWeight += hunkDataWeight;
                    statisticsDelta.LogicalHunkDataWeight += hunkDataWeight;
                    statisticsDelta.HunkDataSize += hunkDataSize;
                    codecToDataSize[FromProto<NErasure::ECodec>(protoRef.erasure_codec())] += hunkDataSize;
                }

                for (int index = 0; index < std::ssize(codecToDataSize); ++index) {
                    auto codec = static_cast<NErasure::ECodec>(index);
                    auto codecDataSize = codecToDataSize[codec];
                    if (codecDataSize == 0) {
                        continue;
                    }

                    if (codec == NErasure::ECodec::None) {
                        statisticsDelta.HunkRegularDiskSpace += codecDataSize;
                    } else {
                        // NB: Include size of parity parts to disk space statistics.
                        statisticsDelta.HunkErasureDiskSpace += ComputeDiskSpaceFromDataSize(codecDataSize, codec);
                    }
                }

                std::queue<TChunkListRawPtr> chunkListQueue;
                for (auto [parent, _] : chunk->Parents()) {
                    if (parent->GetType() == EObjectType::ChunkList) {
                        chunkListQueue.push(parent->AsChunkList());
                    } else if (parent->GetType() == EObjectType::ChunkView) {
                        for (auto chunkViewParent : parent->AsChunkView()->Parents()) {
                            YT_VERIFY(chunkViewParent->GetType() == EObjectType::ChunkList);
                            chunkListQueue.push(chunkViewParent->AsChunkList());
                        }
                    } else {
                        YT_TLOG_ALERT("Upon recomputation of hunk related chunk statistics encountered chunk parent of an unexpected type; skipping it")
                            .With("ChunkId", chunk->GetId())
                            .With("ParentId", parent->GetId())
                            .With("ParentType", parent->GetType());
                        continue;
                    }
                }

                while (!chunkListQueue.empty()) {
                    auto parent = chunkListQueue.front();
                    chunkListQueue.pop();

                    parent->Statistics().Accumulate(statisticsDelta);

                    for (auto grandparent : parent->Parents()) {
                        chunkListQueue.push(grandparent->AsChunkList());
                    }
                }
            }
        }

        for (auto [_, chunk] : ChunkMap_) {
            if (!chunk->IsConfirmed()) {
                continue;
            }

            if (!IsHunkChunkFormat(chunk->GetChunkFormat())) {
                continue;
            }

            VisitHunkTreeAncestors(chunk, [&] (TChunkList* chunkList, bool firstOccurrence) {
                if (firstOccurrence) {
                    chunkList->AccumulateHunkStatistics(chunk, /*force*/ true);
                }
            });
        }

        YT_TLOG_INFO("Finished recomputing hunk related chunk statistics");
    }

    // COMPAT(akozhikhov)
    void RecomputeHunkRelatedChunkStatisticsAgain()
    {
        YT_TLOG_INFO("Started recomputing hunk related chunk statistics again");

        for (auto [_, chunk] : ChunkMap_) {
            if (!chunk->IsConfirmed()) {
                continue;
            }

            if (auto hunkChunkRefsExt = chunk->ChunkMeta()->FindExtension<NTableClient::NProto::THunkChunkRefsExt>()) {
                TChunkTreeStatistics statisticsDelta;

                TEnumIndexedArray<NErasure::ECodec, i64> codecToDataSize;
                for (const auto& protoRef : hunkChunkRefsExt->refs()) {
                    auto hunkChunkId = FromProto<TChunkId>(protoRef.chunk_id());
                    auto* hunkChunk = FindChunk(hunkChunkId);
                    if (!IsObjectAlive(hunkChunk)) {
                        YT_TLOG_ALERT("Upon recomputation of hunk related chunk statistics encountered hunk reference leading to an unknown hunk chunk")
                            .With("ChunkId", chunk->GetId())
                            .With("HunkChunkId", hunkChunkId);
                        continue;
                    }

                    auto hunkDataSize = ComputeHunkDataSize(protoRef);
                    codecToDataSize[FromProto<NErasure::ECodec>(protoRef.erasure_codec())] += hunkDataSize;
                }

                for (int index = 0; index < std::ssize(codecToDataSize); ++index) {
                    auto codec = static_cast<NErasure::ECodec>(index);
                    auto codecDataSize = codecToDataSize[codec];
                    if (codecDataSize == 0 || codec == NErasure::ECodec::None) {
                        continue;
                    }

                    // NB: Include size of parity parts to disk space statistics.
                    statisticsDelta.HunkErasureDiskSpace += ComputeDiskSpaceFromDataSize(codecDataSize, codec);
                }

                std::queue<TChunkListRawPtr> chunkListQueue;
                for (auto [parent, _] : chunk->Parents()) {
                    if (parent->GetType() == EObjectType::ChunkList) {
                        chunkListQueue.push(parent->AsChunkList());
                    } else if (parent->GetType() == EObjectType::ChunkView) {
                        for (auto chunkViewParent : parent->AsChunkView()->Parents()) {
                            YT_VERIFY(chunkViewParent->GetType() == EObjectType::ChunkList);
                            chunkListQueue.push(chunkViewParent->AsChunkList());
                        }
                    } else {
                        YT_TLOG_ALERT("Upon recomputation of hunk related chunk statistics encountered chunk parent of an unexpected type; skipping it")
                            .With("ChunkId", chunk->GetId())
                            .With("ParentId", parent->GetId())
                            .With("ParentType", parent->GetType());
                        continue;
                    }
                }

                while (!chunkListQueue.empty()) {
                    auto parent = chunkListQueue.front();
                    chunkListQueue.pop();

                    parent->Statistics().Accumulate(statisticsDelta);

                    for (auto grandparent : parent->Parents()) {
                        chunkListQueue.push(grandparent->AsChunkList());
                    }
                }
            }
        }

        YT_TLOG_INFO("Finished recomputing hunk related chunk statistics again");
    }

    void Clear() override
    {
        TMasterAutomatonPart::Clear();

        for (auto& chunkList : BlobChunks_) {
            chunkList.Clear();
        }
        for (auto& chunkList : JournalChunks_) {
            chunkList.Clear();
        }

        ChunkMap_.Clear();
        DynamicStoreMap_.Clear();
        ChunkListMap_.Clear();
        ChunkViewMap_.Clear();
        ForeignChunks_.clear();

        MasterStoredJournalReplicaCount_ = 0;
        MasterStoredBlobReplicaCount_ = 0;

        ChunkRequisitionRegistry_.Clear();

        ConsistentChunkPlacement_->Clear();
        ChunkPlacement_->Clear();

        ChunkListsAwaitingRequisitionTraverse_.clear();

        MediumMap_.Clear();
        NameToMediumMap_.clear();
        IndexToMediumMap_.clear();
        UsedMediumIndexes_.Clear();

        ChunksCreated_ = 0;
        ChunksDestroyed_ = 0;
        ChunkViewsCreated_ = 0;
        ChunkViewsDestroyed_ = 0;
        ChunkListsCreated_ = 0;
        ChunkListsDestroyed_ = 0;

        CrpChunkCount_ = 0;

        ImmediateAllyReplicasAnnounced_ = 0;
        DelayedAllyReplicasAnnounced_ = 0;
        LazyAllyReplicasAnnounced_ = 0;
        EndorsementsAdded_ = 0;
        EndorsementsConfirmed_ = 0;
        EndorsementCount_ = 0;

        DestroyedReplicaCount_ = 0;

        ProlongedChunksDisplaced_ = 0;

        ChunkRowCountHistogram_.Reset();
        ChunkCompressedDataSizeHistogram_.Reset();
        ChunkUncompressedDataSizeHistogram_.Reset();
        ChunkDataWeightHistogram_.Reset();

        DefaultStoreMedium_ = nullptr;

        NeedRecomputeChunkWeightStatisticsHistogram_ = false;
        RecomputeHistoricallyNonVital_ = false;
        ClearSequoiaLastSeenReplicasOnMaster_ = false;

        LastSequoiaReplicasCommitTimestamp_ = NullTimestamp;

        VerboselyLoggedChunks_.clear();

        RecomputeHunkRelatedChunkStatistics_ = false;
        RecomputeHunkRelatedChunkStatisticsAgain_ = false;
        FixHunkChunkWeightStatisticsHistogram_ = false;

        ChunkProlongator_.Clear();
    }

    void SetZeroState() override
    {
        TMasterAutomatonPart::SetZeroState();

        InitBuiltins();
        ConsistentChunkPlacement_->Clear();
        ChunkPlacement_->Clear();
    }


    void InitBuiltins()
    {
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        const auto& objectManager = Bootstrap_->GetObjectManager();

        // Chunk requisition registry
        ChunkRequisitionRegistry_.EnsureBuiltinRequisitionsInitialized(objectManager);

        // Media

        // default
        if (EnsureBuiltinMediumInitialized(
            DefaultStoreMedium_,
            DefaultStoreMediumId_,
            DefaultStoreMediumIndex,
            DefaultStoreMediumName))
        {
            DefaultStoreMedium_->Acd().AddEntry(TAccessControlEntry(
                ESecurityAction::Allow,
                securityManager->GetUsersGroup(),
                EPermission::Use));
        }
    }

    bool EnsureBuiltinMediumInitialized(
        TMedium*& medium,
        TMediumId id,
        int mediumIndex,
        const std::string& name)
    {
        if (medium) {
            return false;
        }
        medium = FindMedium(id);
        if (medium) {
            return false;
        }
        medium = DoCreateDomesticMedium(
            id,
            mediumIndex,
            name,
            /*transient*/ false,
            /*priority*/ std::nullopt);
        return true;
    }

    void RecomputeStatistics(TChunkList* chunkList)
    {
        YT_VERIFY(!chunkList->IsHunkRelated());
        YT_VERIFY(chunkList->GetKind() != EChunkListKind::OrderedDynamicTablet);

        auto& statistics = chunkList->Statistics();
        auto oldStatistics = statistics;
        statistics = TChunkTreeStatistics{};

        auto& cumulativeStatistics = chunkList->CumulativeStatistics();
        cumulativeStatistics.Clear();
        if (chunkList->HasModifiableCumulativeStatistics()) {
            cumulativeStatistics.DeclareModifiable();
        } else if (chunkList->HasAppendableCumulativeStatistics()) {
            cumulativeStatistics.DeclareAppendable();
        } else {
            YT_ABORT();
        }

        for (auto child : chunkList->Children()) {
            YT_VERIFY(child);

            auto childStatistics = GetChunkTreeStatistics(child);
            statistics.Accumulate(childStatistics);
            if (chunkList->HasCumulativeStatistics()) {
                cumulativeStatistics.PushBack(TCumulativeStatisticsEntry{childStatistics});
            }
        }

        ++statistics.Rank;
        ++statistics.ChunkListCount;

        if (statistics != oldStatistics) {
            YT_TLOG_DEBUG("Chunk list statistics changed")
                .With("ChunkList", chunkList->GetId())
                .With("OldStatistics", oldStatistics)
                .With("NewStatistics", statistics);
        }

        if (!chunkList->Children().empty() && chunkList->HasCumulativeStatistics()) {
            auto ultimateCumulativeEntry = chunkList->CumulativeStatistics().Back();
            if (ultimateCumulativeEntry != TCumulativeStatisticsEntry{statistics}) {
                YT_TLOG_FATAL("Chunk list cumulative statistics do not match statistics")
                    .With("ChunkListId", chunkList->GetId())
                    .With("Statistics", statistics)
                    .With("UltimateCumulativeEntry", ultimateCumulativeEntry);
            }
        }
    }

    void RecomputeOrderedTabletCumulativeStatistics(TChunkList* chunkList)
    {
        YT_VERIFY(chunkList->GetKind() == EChunkListKind::OrderedDynamicTablet);

        auto getChildStatisticsEntry = [] (TChunkTree* child) {
            return TCumulativeStatisticsEntry(GetChunkTreeStatistics(child));
        };

        TCumulativeStatisticsEntry beforeFirst{chunkList->Statistics()};
        for (auto child : chunkList->Children()) {
            auto childEntry = getChildStatisticsEntry(child);
            beforeFirst = beforeFirst - childEntry;
        }

        YT_VERIFY(chunkList->HasTrimmableCumulativeStatistics());
        auto& cumulativeStatistics = chunkList->CumulativeStatistics();
        cumulativeStatistics.Clear();
        cumulativeStatistics.DeclareTrimmable();
        // Replace default-constructed auxiliary 'before-first' entry.
        cumulativeStatistics.PushBack(beforeFirst);
        cumulativeStatistics.TrimFront(1);

        auto currentStatistics = beforeFirst;
        for (auto child : chunkList->Children()) {
            auto childEntry = getChildStatisticsEntry(child);
            currentStatistics = currentStatistics + childEntry;
            cumulativeStatistics.PushBack(childEntry);
        }

        YT_VERIFY(currentStatistics == TCumulativeStatisticsEntry{chunkList->Statistics()});
        auto ultimateCumulativeEntry = chunkList->CumulativeStatistics().Empty()
            ? chunkList->CumulativeStatistics().GetPreviousSum(0)
            : chunkList->CumulativeStatistics().Back();
        if (ultimateCumulativeEntry != TCumulativeStatisticsEntry{chunkList->Statistics()}) {
            YT_TLOG_FATAL("Chunk list cumulative statistics do not match statistics")
                .With("ChunkListId", chunkList->GetId())
                .With("Statistics", chunkList->Statistics())
                .With("UltimateCumulativeEntry", ultimateCumulativeEntry);
        }
    }

    // NB(ifsmirnov): This code was used 3 years ago as an ancient COMPAT but might soon
    // be reused when cumulative stats for dyntables come.
    void RecomputeStatistics()
    {
        YT_TLOG_INFO("Started recomputing statistics");

        auto visitMark = TChunkList::GenerateVisitMark();

        std::vector<TChunkList*> chunkLists;
        std::vector<std::pair<TChunkList*, int>> stack;

        auto visit = [&] (TChunkList* chunkList) {
            if (chunkList->GetVisitMark() != visitMark) {
                chunkList->SetVisitMark(visitMark);
                stack.emplace_back(chunkList, 0);
            }
        };

        // Sort chunk lists in topological order
        for (auto [chunkListId, chunkList] : ChunkListMap_) {
            visit(chunkList);

            while (!stack.empty()) {
                chunkList = stack.back().first;
                int childIndex = stack.back().second;
                int childCount = chunkList->Children().size();

                if (childIndex == childCount) {
                    chunkLists.push_back(chunkList);
                    stack.pop_back();
                } else {
                    ++stack.back().second;
                    auto child = chunkList->Children()[childIndex];
                    if (child && child->GetType() == EObjectType::ChunkList) {
                        visit(child->AsChunkList());
                    }
                }
            }
        }

        // Recompute statistics
        for (auto* chunkList : chunkLists) {
            YT_VERIFY(!chunkList->IsHunkRelated());
            RecomputeStatistics(chunkList);
            auto& statistics = chunkList->Statistics();
            auto oldStatistics = statistics;
            statistics = TChunkTreeStatistics();
            int childCount = chunkList->Children().size();

            auto& cumulativeStatistics = chunkList->CumulativeStatistics();
            cumulativeStatistics.Clear();

            for (int childIndex = 0; childIndex < childCount; ++childIndex) {
                // TODO(ifsmirnov): think of it in context of nullptrs and cumulative statistics.
                auto child = chunkList->Children()[childIndex];
                if (!child) {
                    continue;
                }

                TChunkTreeStatistics childStatistics;
                switch (child->GetType()) {
                    case EObjectType::Chunk:
                    case EObjectType::ErasureChunk:
                    case EObjectType::JournalChunk:
                    case EObjectType::ErasureJournalChunk:
                        childStatistics.Accumulate(child->AsChunk()->GetStatistics());
                        break;

                    case EObjectType::ChunkList:
                        childStatistics.Accumulate(child->AsChunkList()->Statistics());
                        break;

                    case EObjectType::ChunkView:
                        childStatistics.Accumulate(child->AsChunkView()->GetStatistics());
                        break;

                    default:
                        YT_ABORT();
                }

                if (childIndex + 1 < childCount && chunkList->HasCumulativeStatistics()) {
                    cumulativeStatistics.PushBack(TCumulativeStatisticsEntry{
                        childStatistics.LogicalRowCount,
                        childStatistics.ChunkCount,
                        childStatistics.UncompressedDataSize,
                    });
                }

                statistics.Accumulate(childStatistics);
            }

            ++statistics.Rank;
            ++statistics.ChunkListCount;

            if (statistics != oldStatistics) {
                YT_TLOG_DEBUG("Chunk list statistics changed")
                    .With("ChunkList", chunkList->GetId())
                    .With("OldStatistics", oldStatistics)
                    .With("NewStatistics", statistics);
            }
        }

        YT_TLOG_INFO("Finished recomputing statistics");
    }

    void OnRecoveryStarted() override
    {
        TMasterAutomatonPart::OnRecoveryStarted();

        BufferedProducer_->SetEnabled(false);
        DetailedBufferedProducer_->SetEnabled(false);
    }

    void OnRecoveryComplete() override
    {
        TMasterAutomatonPart::OnRecoveryComplete();

        BufferedProducer_->SetEnabled(true);
        DetailedBufferedProducer_->SetEnabled(true);
    }

    void OnLeaderActive() override
    {
        TMasterAutomatonPart::OnLeaderActive();

        OnEpochStarted();

        ChunkSealer_->Start();

        {
            NProto::TReqConfirmChunkListsRequisitionTraverseFinished request;
            std::vector<TChunkListId> chunkListIds;
            for (const auto& chunkList : ChunkListsAwaitingRequisitionTraverse_) {
                ToProto(request.add_chunk_list_ids(), chunkList->GetId());
            }

            YT_TLOG_INFO("Scheduling chunk lists requisition traverse confirmation")
                .With("Count", request.chunk_list_ids_size());

            YT_UNUSED_FUTURE(CreateConfirmChunkListsRequisitionTraverseFinishedMutation(request)
                ->CommitAndLog(Logger()));
        }

        const auto& sequoiaReplicasConfig = GetDynamicConfig()->SequoiaChunkReplicas;

        IsFirstSequoiaReplicaRemovalIteration_ = true;
        SequoiaReplicaRemovalExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ChunkManager),
            BIND(&TChunkManager::OnSequoiaReplicaRemoval, MakeWeak(this)),
            sequoiaReplicasConfig->RemovalPeriod);
        SequoiaReplicaRemovalExecutor_->Start();

        BatchConfirmTransactionCommitPromise_ = NewPromise<void>();
        SequoiaChunkBatchConfirmExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ChunkManager),
            BIND(&TChunkManager::OnSequoiaReplicaConfirm, MakeWeak(this)),
            sequoiaReplicasConfig->ConfirmPeriod);
        SequoiaChunkBatchConfirmExecutor_->Start();

        BatchSequoiaIncrementalHeartbeatPromise_ = NewPromise<void>();
        WaitingSequoiaIncrementalHeartbeatRequests_.clear();
        ReplicasInWaitingSequoiaIncrementalHeartbeatRequests_ = 0;

        SequoiaBatchIncrementalHeartbeatExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ChunkManager),
            BIND(&TChunkManager::FlushWaitingSequoiaIncrementalHeartbeatRequests, MakeWeak(this)),
            sequoiaReplicasConfig->BatchIncrementalHeartbeatPeriod);
        SequoiaBatchIncrementalHeartbeatExecutor_->Start();

        TrimChunkProlongationQueueExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ChunkManager),
            BIND(&TChunkManager::TrimChunkProlongationQueue, MakeWeak(this)),
            GetDynamicConfig()->ChunkProlongator->QueueTrimPeriod);
        TrimChunkProlongationQueueExecutor_->Start();

        ChunkProlongator_.Reconfigure(GetDynamicConfig()->ChunkProlongator);
    }

    void OnStopLeading() override
    {
        TMasterAutomatonPart::OnStopLeading();

        OnEpochFinished();

        ChunkSealer_->Stop();

        if (SequoiaReplicaRemovalExecutor_) {
            YT_UNUSED_FUTURE(SequoiaReplicaRemovalExecutor_->Stop());
            SequoiaReplicaRemovalExecutor_.Reset();
        }

        if (SequoiaChunkBatchConfirmExecutor_) {
            YT_UNUSED_FUTURE(SequoiaChunkBatchConfirmExecutor_->Stop());
            SequoiaChunkBatchConfirmExecutor_.Reset();
        }

        if (BatchConfirmTransactionCommitPromise_) {
            BatchConfirmTransactionCommitPromise_.Set(TError("Hydra peer has stopped"));
            BatchConfirmTransactionCommitPromise_.Reset();
        }

        if (BatchSequoiaIncrementalHeartbeatPromise_) {
            BatchSequoiaIncrementalHeartbeatPromise_.Set(TError("Hydra peer has stopped"));
            BatchSequoiaIncrementalHeartbeatPromise_.Reset();
            WaitingSequoiaIncrementalHeartbeatRequests_.clear();
            ReplicasInWaitingSequoiaIncrementalHeartbeatRequests_ = 0;
        }

        if (TrimChunkProlongationQueueExecutor_) {
            YT_UNUSED_FUTURE(TrimChunkProlongationQueueExecutor_->Stop());
            TrimChunkProlongationQueueExecutor_.Reset();
        }

        ChunkConfirmErrors_.clear();
    }

    void OnFollowerRecoveryComplete() override
    {
        TMasterAutomatonPart::OnFollowerRecoveryComplete();

        OnEpochStarted();
    }

    void OnStopFollowing() override
    {
        TMasterAutomatonPart::OnStopFollowing();

        OnEpochFinished();
    }

    void OnEpochStarted()
    {
        ChunkPlacement_->Initialize();

        ChunkReplicator_->OnEpochStarted();
    }

    void OnEpochFinished()
    {
        ChunkPlacement_->Clear();

        ChunkReplicator_->OnEpochFinished();

        ChunksBeingPurged_ = false;

        FetchingSequoiaChunksToRefresh_ = false;
    }

    void RegisterChunk(TChunk* chunk)
    {
        GetAllChunksLinkedList(chunk).PushFront(chunk);
    }

    void UnregisterChunk(TChunk* chunk)
    {
        GetAllChunksLinkedList(chunk).Remove(chunk);
    }

    TIntrusiveLinkedList<TChunk, TChunkToLinkedListNode>& GetAllChunksLinkedList(TChunk* chunk)
    {
        auto shardIndex = chunk->GetShardIndex();
        return chunk->IsJournal() ? JournalChunks_[shardIndex] : BlobChunks_[shardIndex];
    }

    void OnSequoiaReplicaRemoval()
    {
        YT_VERIFY(IsLeader());

        if (SequoiaChunkPurgatory_.empty()) {
            return;
        }

        if (ChunksBeingPurged_) {
            YT_TLOG_DEBUG("Chunks are still being purged");
            return;
        }

        if (IsFirstSequoiaReplicaRemovalIteration_) {
            const auto& transactionManager = Bootstrap_->GetTransactionManager();
            auto barrierFuture = transactionManager->WaitUntilPreparedTransactionsFinished({NNative::SequoiaReplicasOrderingTag});
            auto transactionsFinishResult = WaitFor(barrierFuture);
            if (!transactionsFinishResult.IsOK()) {
                YT_TLOG_WARNING("Error waiting for prepared transactions to finish during Sequoia replica removal")
                    .With(transactionsFinishResult);
                return;
            }
            IsFirstSequoiaReplicaRemovalIteration_ = false;
        }

        if (ChunksBeingPurged_) {
            YT_TLOG_DEBUG("Chunks are still being purged");
            return;
        }

        auto config = GetDynamicConfig()->SequoiaChunkReplicas;
        if (!config->EnableChunkPurgatory) {
            YT_TLOG_DEBUG("Sequoia chunk purgatory is disabled")
                .With("PurgatorySize", SequoiaChunkPurgatory_.size());
            return;
        }

        YT_TLOG_DEBUG("Starting Sequoia replica removal")
            .With("PurgatorySize", SequoiaChunkPurgatory_.size());

        auto request = std::make_unique<NProto::TReqRemoveDeadSequoiaChunkReplicas>();

        const auto& hydraManager = Bootstrap_->GetHydraFacade()->GetHydraManager();
        request->set_removal_start_hydra_term(hydraManager->GetAutomatonTerm());

        for (const auto& [chunkId, recordCount] : SequoiaChunkPurgatory_) {
            auto* chunkRecord = request->add_chunk_records();
            ToProto(chunkRecord->mutable_chunk_id(), chunkId);
            chunkRecord->set_record_count(recordCount);

            if (request->chunk_records_size() >= config->RemovalBatchSize) {
                break;
            }
        }

        ChunksBeingPurged_ = true;

        YT_TLOG_DEBUG("Will start dead Sequoia replicas removal transaction")
            .With("ChunksToProcess", request->chunk_records_size());

        auto result = WaitFor(RemoveDeadSequoiaChunkReplicas(std::move(request)));

        if (!result.IsOK()) {
            YT_TLOG_DEBUG("Error purging dead Sequoia chunks")
                .With(result);
            ChunksBeingPurged_ = false;
        }
    }

    void HydraTopUpSequoiaChunkPurgatory(NProto::TReqTopUpSequoiaChunkPurgatory* request)
    {
        for (const auto& protoChunkId : request->chunk_ids()) {
            auto chunkId = FromProto<TChunkId>(protoChunkId);
            ++SequoiaChunkPurgatory_[chunkId];
        }
    }

    void HydraScheduleMultipleChunkSeals(NProto::TReqScheduleMultipleChunkSeals* request)
    {
        for (const auto& protoChunkId : request->chunk_ids()) {
            auto chunkId = FromProto<TChunkId>(protoChunkId);
            auto* chunk = FindChunk(chunkId);
            if (IsObjectAlive(chunk)) {
                ScheduleChunkSeal(chunk);
            }
        }
    }

    void HydraTrimChunkProlongationQueue(NProto::TReqTrimChunkProlongationQueue* request)
    {
        auto expirationTime = FromProto<TInstant>(request->expiration_time());
        ChunkProlongator_.TrimQueue(expirationTime);
    }

    TFuture<void> RemoveDeadSequoiaChunkReplicas(std::unique_ptr<NProto::TReqRemoveDeadSequoiaChunkReplicas> request)
    {
        return Bootstrap_
            ->GetRootSequoiaClient()
            ->StartTransaction(
                ESequoiaTransactionType::DeadChunkReplicaRemoval,
                {.CellTag = Bootstrap_->GetCellTag()})
            .Apply(BIND([request = std::move(request), this, this_ = MakeStrong(this)] (const ISequoiaTransactionPtr& transaction) {
                YT_TLOG_DEBUG("Started dead Sequoia replicas removal transaction")
                    .With("ChunksToProcess", request->chunk_records_size())
                    .With("TransactionId", transaction->GetId());

                std::vector<TChunkId> chunkIds;
                chunkIds.reserve(request->chunk_records().size());
                for (const auto& chunkRecord : request->chunk_records()) {
                    chunkIds.push_back(FromProto<TChunkId>(chunkRecord.chunk_id()));
                }

                auto sequoiaReplicas = WaitFor(ChunkReplicaFetcher_->GetApprovedSequoiaChunkReplicas(chunkIds, transaction))
                    .ValueOrThrow();

                THashSet<TChunkId> chunksWithReplicas;
                for (const auto& replica : sequoiaReplicas) {
                    ToProto(request->add_replicas(), replica);
                    chunksWithReplicas.insert(replica.ChunkId);
                }

                YT_TLOG_DEBUG("Gathered dead Sequoia chunk data")
                    .With("DeadChunkCount", request->chunk_records_size())
                    .With("ChunksToRemoveFromSequoia", request->replicas_size())
                    .With("ChunksWithReplicas", chunksWithReplicas.size())
                    .With("TransactionId", transaction->GetId());

                for (const auto& chunkId : chunkIds) {
                    if (!chunksWithReplicas.contains(chunkId)) {
                        auto chunkReplicaKey = BuildChunkReplicasRecordKey(chunkId);
                        transaction->DeleteRow(chunkReplicaKey);
                    }
                }

                transaction->AddTransactionAction(
                    Bootstrap_->GetCellTag(),
                    NTransactionClient::MakeTransactionActionData(*request));

                NProto::TReqPromoteLastCommitTimestamp promoteCommitTimestampRequest;
                transaction->AddTransactionAction(
                    Bootstrap_->GetCellTag(),
                    NTransactionClient::MakeTransactionActionData(promoteCommitTimestampRequest));

                transaction->AddBarrierTags({NNative::SequoiaReplicasOrderingTag});
                transaction->AddStrongOrderingTags({NNative::SequoiaReplicasOrderingTag});
                NApi::TTransactionCommitOptions commitOptions{
                    .CoordinatorCellId = Bootstrap_->GetCellId(),
                    .CoordinatorPrepareMode = ETransactionCoordinatorPrepareMode::Late,
                };
                WaitFor(transaction->Commit(std::move(commitOptions)))
                    .ThrowOnError();
            }).AsyncVia(NRpc::TDispatcher::Get()->GetHeavyInvoker()));
    }

    void HydraRemoveDeadSequoiaChunkReplicas(
        TTransaction* /*transaction*/,
        NProto::TReqRemoveDeadSequoiaChunkReplicas* request,
        const NTransactionSupervisor::TTransactionPrepareOptions& options)
    {
        YT_VERIFY(options.Persistent);
        YT_VERIFY(options.LatePrepare);

        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        const auto& dataNodeTracker = Bootstrap_->GetDataNodeTracker();

        YT_TLOG_DEBUG("Starting dead Sequoia chunk replicas removal on master")
            .With("ChunksToProcess", request->chunk_records_size())
            .With("ReplicasToRemove", request->replicas_size());

        const auto* mutationContext = GetCurrentMutationContext();
        if (request->removal_start_hydra_term() != mutationContext->GetTerm()) {
            THROW_ERROR_EXCEPTION("Removal start Hydra term %v is not equal to current hydra term %v", request->removal_start_hydra_term(), mutationContext->GetTerm());
        }

        // We can ignore any chunks in compat request->chunk_ids() because
        // that chunks will remain in purgatory and will be processed later.
        for (const auto& chunkRecord : request->chunk_records()) {
            auto chunkId = FromProto<TChunkId>(chunkRecord.chunk_id());

            auto purgatoryRecordIt = SequoiaChunkPurgatory_.find(chunkId);
            if (purgatoryRecordIt == SequoiaChunkPurgatory_.end()) {
                YT_TLOG_ALERT("Chunk with dead replicas is not present in purgatory")
                    .With("ChunkId", chunkId);
                THROW_ERROR_EXCEPTION("Chunk %v is not present in purgatory", chunkId);
            }
            if (purgatoryRecordIt->second < chunkRecord.record_count()) {
                YT_TLOG_ALERT("Chunk with dead replicas has less records in purgatory than in request")
                    .With("ChunkId", chunkId)
                    .With("PurgatoryRecords", purgatoryRecordIt->second)
                    .With("RequestRecords", chunkRecord.record_count());
                THROW_ERROR_EXCEPTION("Chunk %v has less records in purgatory than in request", chunkId);
            }
        }

        YT_TLOG_DEBUG("Prepared dead Sequoia chunk replicas removal on master")
            .With("ChunksToProcess", request->chunk_records_size())
            .With("ReplicasToRemove", request->replicas_size());

        for (const auto& protoReplica : request->replicas()) {
            auto replica = FromProto<TSequoiaChunkReplica>(protoReplica);
            if (!SequoiaChunkPurgatory_.contains(replica.ChunkId)) {
                THROW_ERROR_EXCEPTION("Chunk %v is not present in purgatory", replica.ChunkId);
            }

            auto* node = nodeTracker->FindNode(replica.NodeId);
            if (!IsObjectAlive(node)) {
                YT_TLOG_WARNING("Trying to remove a replica from a non-existent node")
                    .With("NodeId", replica.NodeId)
                    .With("ChunkId", replica.ChunkId);
                continue;
            }

            auto locationIndex = replica.LocationIndex;
            auto* location = dataNodeTracker->FindChunkLocationByIndex(locationIndex);
            if (!IsObjectAlive(location)) {
                YT_TLOG_WARNING("Trying to remove a replica from a non-existent location")
                    .With("LocationIndex", locationIndex)
                    .With("ChunkId", replica.ChunkId);
                continue;
            }

            auto replicaIndex = replica.ReplicaIndex;
            if (auto* chunk = FindChunk(replica.ChunkId)) {
                TChunkPtrWithReplicaIndex chunkPtrWithReplicaIndex(chunk, replicaIndex);
                if (location->HasReplica(chunkPtrWithReplicaIndex)) {
                    auto approved = location->RemoveReplica(chunkPtrWithReplicaIndex);

                    TChunkLocationPtrWithReplicaIndex locationWithIndex(location, replicaIndex);
                    chunk->RemoveReplica(locationWithIndex, approved);
                }
            }

            // If node is offline or being disposed, we might have already cleared the corresponding location and
            // adding destroyed replica there again will just get it stuck there.
            if (!node->HasAliveLocalState()) {
                YT_TLOG_DEBUG("Skip adding replica to destroyed set as node is neither online nor registered")
                    .With("NodeId", replica.NodeId)
                    .With("NodeAddress", node->GetDefaultAddress())
                    .With("State", node->GetLocalState())
                    .With("ChunkId", replica.ChunkId);
                continue;
            }

            TChunkIdWithIndex chunkIdWithIndexes(replica.ChunkId, replicaIndex);
            if (location->AddDestroyedReplica(chunkIdWithIndexes)) {
                ++DestroyedReplicaCount_;
            } else {
                YT_TLOG_TRACE("Replica is already present in destroyed set")
                    .With("LocationIndex", locationIndex)
                    .With("ChunkId", replica.ChunkId);
            }
        }

        for (const auto& chunkRecord : request->chunk_records()) {
            auto chunkId = FromProto<TChunkId>(chunkRecord.chunk_id());
            int recordCount = chunkRecord.record_count();

            auto purgatoryRecordIt = SequoiaChunkPurgatory_.find(chunkId);
            if (purgatoryRecordIt->second > recordCount) {
                purgatoryRecordIt->second -= recordCount;
            } else {
                SequoiaChunkPurgatory_.erase(purgatoryRecordIt);
            }
        }

        YT_TLOG_DEBUG("Finished dead Sequoia chunk replicas removal on master")
            .With("ChunksToProcess", request->chunk_records_size())
            .With("ReplicasToRemove", request->replicas_size());

        ChunksBeingPurged_ = false;
    }

    void AddChunkReplica(
        TChunkLocation* chunkLocation,
        const TDomesticMedium* medium,
        TChunkPtrWithReplicaInfo replica,
        EAddReplicaReason reason)
    {
        auto* chunk = replica.GetPtr();
        auto node = chunkLocation->GetNode();
        auto nodeId = node->GetId();

        if (!chunkLocation->AddReplica(replica)) {
            return;
        }

        TAugmentedStoredChunkReplicaPtr chunkLocationWithReplicaInfo(
            chunkLocation,
            replica.GetReplicaIndex(),
            replica.GetReplicaState());

        bool approved = reason == EAddReplicaReason::FullHeartbeat ||
            reason == EAddReplicaReason::IncrementalHeartbeat;
        chunk->AddReplica(chunkLocationWithReplicaInfo, medium, approved);

        YT_TLOG_EVENT(Logger(), reason == EAddReplicaReason::FullHeartbeat && !IsVerboselyLogged(chunk)
                ? NLogging::ELogLevel::Trace
                : NLogging::ELogLevel::Debug, "Chunk replica added")
            .With("ChunkId", TChunkIdWithIndex(chunk->GetId(), replica.GetReplicaIndex()))
            .With("NodeId", nodeId)
            .With("Address", node->GetDefaultAddress())
            .With("Reason", reason);

        UpdateMasterStoredChunkReplicaCount(chunk, 1);

        ScheduleChunkRefresh(chunk);
        ScheduleChunkSeal(chunk);
    }

    void ApproveChunkReplica(
        TChunkLocation* location,
        TChunkPtrWithReplicaInfo chunkWithIndexes)
    {
        auto* chunk = chunkWithIndexes.GetPtr();
        auto node = location->GetNode();
        TAugmentedStoredChunkReplicaPtr locationWithIndexes(
            location,
            chunkWithIndexes.GetReplicaIndex(),
            chunkWithIndexes.GetReplicaState());

        YT_TLOG_DEBUG("Chunk approved")
            .With("NodeId", node->GetId())
            .With("Address", node->GetDefaultAddress())
            .With("ChunkId", chunkWithIndexes);

        location->ApproveReplica(chunkWithIndexes);
        chunk->ApproveReplica(locationWithIndexes);

        ScheduleChunkRefresh(chunk);
        ScheduleChunkSeal(chunk);
    }

    void RemoveChunkReplica(
        TChunkLocation* chunkLocation,
        TChunkPtrWithReplicaIndex replica,
        ERemoveReplicaReason reason,
        bool approved)
    {
        auto* chunk = replica.GetPtr();
        YT_VERIFY(chunk);
        auto node = chunkLocation->GetNode();
        auto nodeId = node->GetId();
        TChunkLocationPtrWithReplicaIndex locationWithIndex(chunkLocation, replica.GetReplicaIndex());

        if (!chunkLocation->HasReplica(replica) && (
            reason == ERemoveReplicaReason::IncrementalHeartbeat ||
            reason == ERemoveReplicaReason::SequoiaModified ||
            reason == ERemoveReplicaReason::NodeDisposed ||
            reason == ERemoveReplicaReason::SequoiaNodeDisposed))
        {
            return;
        }

        chunk->RemoveReplica(locationWithIndex, approved);

        switch (reason) {
            case ERemoveReplicaReason::IncrementalHeartbeat:
            case ERemoveReplicaReason::ApproveTimeout:
            case ERemoveReplicaReason::ChunkDestroyed:
            case ERemoveReplicaReason::NodeRestarted:
            case ERemoveReplicaReason::SequoiaModified:
            case ERemoveReplicaReason::SequoiaNodeDisposed:
                chunkLocation->RemoveReplica(replica);
                ChunkReplicator_->OnReplicaRemoved(chunkLocation, replica, reason);
                break;
            case ERemoveReplicaReason::NodeDisposed:
                if (node->IsPendingRestart()) {
                    // We delay the refresh for chunks with replicas disposed from a pending restart node.
                    ScheduleChunkRefresh(chunk, GetDynamicConfig()->DisposedPendingRestartNodeChunkRefreshDelay);
                }
                break;
            default:
                YT_ABORT();
        }

        YT_TLOG_EVENT(Logger(), reason == ERemoveReplicaReason::NodeDisposed ||
            reason == ERemoveReplicaReason::ChunkDestroyed ||
            reason == ERemoveReplicaReason::SequoiaNodeDisposed
                ? GetChunkLogLevel(chunk, this)
                : NLogging::ELogLevel::Debug, "Chunk replica removed")
            .With("ChunkId", TChunkIdWithIndex(chunk->GetId(), replica.GetReplicaIndex()))
            .With("Reason", reason)
            .With("NodeId", nodeId)
            .With("Address", node->GetDefaultAddress())
            .With("Approved", approved)
            .With("TemporarilyUnavailable", node->IsPendingRestart());

        ScheduleChunkRefresh(chunk);

        UpdateMasterStoredChunkReplicaCount(chunk, -1);
    }

    std::pair<TChunkLocation*, TDomesticMedium*> FindLocationAndMediumOnProcessChunk(
        TNode* node,
        TChunkLocation* realLocation,
        TChunkIdWithIndexes chunkIdWithIndexes,
        EChunkReplicaEventType reason)
    {
        int mediumIndex = realLocation->GetEffectiveMediumIndex();
        auto* medium = FindMediumByIndex(mediumIndex);
        if (!IsObjectAlive(medium)) {
            YT_TLOG_ALERT("Cannot process chunk event with unknown medium")
                .With("NodeId", node->GetId())
                .With("Address", node->GetDefaultAddress())
                .With("ChunkId", chunkIdWithIndexes.Id)
                .With("MediumIndex", mediumIndex)
                .With("ChunkEventType", reason);
            return {nullptr, nullptr};
        }
        if (medium->IsOffshore()) {
            YT_TLOG_ALERT("Cannot process chunk event with offshore medium")
                .With("NodeId", node->GetId())
                .With("Address", node->GetDefaultAddress())
                .With("ChunkId", chunkIdWithIndexes.Id)
                .With("MediumIndex", chunkIdWithIndexes.MediumIndex)
                .With("MediumType", medium->GetType())
                .With("ChunkEventType", reason);
            return {nullptr, nullptr};
        }

        return {realLocation, medium->AsDomestic()};
    }

    TChunk* ProcessAddedChunk(
        TNode* node,
        TChunkLocation* chunkLocation,
        const TChunkAddInfo& chunkAddInfo,
        bool incremental)
    {
        auto nodeId = node->GetId();
        auto chunkId = FromProto<TChunkId>(chunkAddInfo.chunk_id());
        auto chunkIdWithIndex = DecodeChunkId(chunkId);
        TChunkIdWithIndexes chunkIdWithIndexes(chunkIdWithIndex, chunkAddInfo.medium_index());

        auto [location, medium] = FindLocationAndMediumOnProcessChunk(
            node,
            chunkLocation,
            chunkIdWithIndexes,
            EChunkReplicaEventType::Add);

        if (!location || !medium) {
            return nullptr;
        }

        const auto* counters = incremental
            ? &GetIncrementalHeartbeatCounters(node)
            : nullptr;

        auto* chunk = FindChunk(chunkIdWithIndexes.Id);
        if (!IsObjectAlive(chunk)) {
            if (incremental) {
                counters->AddedDestroyedReplicas.Increment();
            }

            if (ShouldStoreChunkInSequoia(chunkIdWithIndexes.Id)) {
                ++SequoiaChunkPurgatory_[chunkIdWithIndexes.Id];
                YT_TLOG_DEBUG("Sequoia chunk is added to purgatory")
                    .With("NodeId", nodeId)
                    .With("Address", node->GetDefaultAddress())
                    .With("ChunkId", chunkIdWithIndexes);
            } else {
                auto isUnknown = location->AddDestroyedReplica(chunkIdWithIndexes);
                if (isUnknown) {
                    ++DestroyedReplicaCount_;
                }
                YT_TLOG_DEBUG("Chunk removal scheduled")
                    .With("ChunkUnknown", isUnknown)
                    .With("NodeId", nodeId)
                    .With("Address", node->GetDefaultAddress())
                    .With("ChunkId", chunkIdWithIndexes);
            }
            return nullptr;
        }

        auto state = GetAddedChunkReplicaState(chunk->GetId(), chunkAddInfo);
        TChunkPtrWithReplicaInfo chunkWithIndexes(chunk, chunkIdWithIndexes.ReplicaIndex, state);
        TChunkLocationPtrWithReplicaInfo locationWithIndexes(location, chunkIdWithIndexes.ReplicaIndex, state);

        if (location->HasUnapprovedReplica(TChunkPtrWithReplicaIndex(chunk, chunkIdWithIndexes.ReplicaIndex))) {
            if (incremental) {
                counters->ApprovedReplicas.Increment();
            }
            ApproveChunkReplica(location, chunkWithIndexes);
        } else {
            if (incremental) {
                counters->AddedReplicas.Increment();
            }
            AddChunkReplica(
                location,
                medium,
                chunkWithIndexes,
                incremental ? EAddReplicaReason::IncrementalHeartbeat : EAddReplicaReason::FullHeartbeat);
        }

        return chunk;
    }

    TChunk* ProcessRemovedChunk(
        TNode* node,
        TChunkLocation* chunkLocation,
        const TChunkRemoveInfo& chunkInfo,
        ERemoveReplicaReason reason)
    {
        auto nodeId = node->GetId();
        auto chunkIdWithIndex = DecodeChunkId(FromProto<TChunkId>(chunkInfo.chunk_id()));

        auto [location, medium] = FindLocationAndMediumOnProcessChunk(
            node,
            chunkLocation,
            TChunkIdWithIndexes(chunkIdWithIndex, chunkInfo.medium_index()),
            EChunkReplicaEventType::Remove);

        if (!location || !medium) {
            return nullptr;
        }

        const auto& config = GetDynamicConfig();
        auto isDestroyed = !config->Testing->DisableRemovingReplicasFromDestroyedQeueue && location->RemoveDestroyedReplica(chunkIdWithIndex);
        if (isDestroyed) {
            --DestroyedReplicaCount_;
        }
        // NB: Chunk could already be a zombie but we still need to remove the replica.
        YT_TLOG_DEBUG("Chunk replica removed from location")
            .With("Destroyed", isDestroyed)
            .With("ChunkId", chunkIdWithIndex)
            .With("Address", node->GetDefaultAddress())
            .With("LocationUuid", location->GetUuid())
            .With("LocationId", location->GetId())
            .With("NodeId", nodeId);

        auto* chunk = FindChunk(chunkIdWithIndex.Id);
        if (!chunk) {
            return nullptr;
        }

        if (node->IsPendingRestart() &&
            (reason == ERemoveReplicaReason::NodeDisposed || reason == ERemoveReplicaReason::SequoiaNodeDisposed)) {
            // TODO(danilalexeev or aleksandra-zh): Intorduce common location disposal mechanisms for
            // master replicas and Sequoia replicas stored at master.
            // We delay the refresh for chunks with replicas disposed from a pending restart node.
            ScheduleChunkRefresh(chunk, GetDynamicConfig()->DisposedPendingRestartNodeChunkRefreshDelay);
        }

        auto chunkSequoiaConfig = GetChunkSequoiaConfig(chunk->GetId(), config->SequoiaChunkReplicas);
        if (chunkSequoiaConfig.StoreInSequoia && !chunkSequoiaConfig.ProcessRemovedSequoiaReplicasOnMaster) {
            ScheduleChunkRefresh(chunk);
            return nullptr;
        }

        TChunkPtrWithReplicaIndex replica(
            chunk,
            chunkIdWithIndex.ReplicaIndex);
        YT_VERIFY(replica.GetPtr());
        bool approved = !location->HasUnapprovedReplica(replica);
        RemoveChunkReplica(
            location,
            replica,
            reason,
            approved);

        return chunk;
    }

    void OnChunkSealed(TChunk* chunk)
    {
        YT_VERIFY(chunk->IsSealed());

        if (chunk->IsJournal()) {
            UpdateResourceUsage(chunk, +1);
        }

        if (chunk->GetChunkFormat() == EChunkFormat::JournalDistributed) {
            if (chunk->GetParentCount() == 0 && !chunk->GetOverlayed()) {
                // Distributed session chunks (parentless) just need resource usage update above.
                return;
            }

            YT_TLOG_ALERT("Distributed journal chunk has parents or is overlayed while being sealed")
                .With("ChunkId", chunk->GetId())
                .With("ParentCount", chunk->GetParentCount())
                .With("Overlayed", chunk->GetOverlayed());
        }
        // Journal hunk chunks require special treatment.
        if (chunk->GetSealable() && chunk->GetChunkFormat() != EChunkFormat::JournalDistributed) {
            const auto& tabletManager = Bootstrap_->GetTabletManager();
            tabletManager->OnHunkJournalChunkSealed(chunk);
            return;
        }

        auto parentCount = chunk->GetParentCount();
        if (parentCount == 0) {
            return;
        }
        if (parentCount > 1) {
            YT_TLOG_ALERT("Improper number of parents of a sealed chunk")
                .With("ChunkId", chunk->GetId())
                .With("ParentCount", parentCount);
            return;
        }

        auto* chunkList = GetUniqueParent(chunk)->AsChunkList();
        // A scratch chunk list keeps no statistics, so a sealed child requires no propagation (and
        // calling GetStatistics on a hunk-format chunk would even alert).
        if (!chunkList->HasStatistics()) {
            return;
        }

        // Go upwards and apply delta.
        auto statisticsDelta = chunk->GetStatistics();

        // NB: Journal row count is not a sum of chunk row counts since chunks may overlap.
        if (chunk->IsJournal()) {
            if (!chunkList->Parents().empty()) {
                YT_TLOG_ALERT("Journal has a non-trivial chunk tree structure")
                    .With("ChunkId", chunk->GetId())
                    .With("ChunkListId", chunkList->GetId())
                    .With("ParentCount", chunkList->Parents().size());
            }

            auto firstOverlayedRowIndex = chunk->GetFirstOverlayedRowIndex();

            const auto& statistics = chunkList->Statistics();
            YT_VERIFY(statistics.RowCount == statistics.LogicalRowCount);
            i64 oldJournalRowCount = statistics.RowCount;
            i64 newJournalRowCount = GetJournalRowCount(
                oldJournalRowCount,
                firstOverlayedRowIndex,
                chunk->GetRowCount());

            // NB: Last chunk can be nested into another.
            newJournalRowCount = std::max<i64>(newJournalRowCount, oldJournalRowCount);

            i64 rowCountDelta = newJournalRowCount - oldJournalRowCount;
            statisticsDelta.RowCount = statisticsDelta.LogicalRowCount = rowCountDelta;

            if (firstOverlayedRowIndex) {
                if (*firstOverlayedRowIndex > oldJournalRowCount) {
                    YT_TLOG_ALERT("Chunk seal produced row gap in journal")
                        .With("ChunkId", chunk->GetId())
                        .With("StartRowIndex", oldJournalRowCount)
                        .With("FirstOverlayedRowIndex", *firstOverlayedRowIndex);
                } else if (*firstOverlayedRowIndex < oldJournalRowCount) {
                    YT_TLOG_DEBUG("Journal chunk has a non-trivial overlap with the previous one")
                        .With("ChunkId", chunk->GetId())
                        .With("StartRowIndex", oldJournalRowCount)
                        .With("FirstOverlayedRowIndex", *firstOverlayedRowIndex);
                }
            }

            YT_TLOG_DEBUG("Updating journal statistics after chunk seal")
                .With("ChunkId", chunk->GetId())
                .With("OldJournalRowCount", oldJournalRowCount)
                .With("NewJournalRowCount", newJournalRowCount);
        }

        AccumulateUniqueAncestorsStatistics(chunk, statisticsDelta);

        if (chunkList->Children().back() == chunk) {
            auto owningNodes = GetOwningNodes(chunk);

            bool journalNodeLocked = false;
            TJournalNode* trunkJournalNode = nullptr;
            for (auto* node : owningNodes) {
                if (node->GetType() == EObjectType::Journal) {
                    auto* journalNode = node->As<TJournalNode>();
                    if (journalNode->GetUpdateMode() != EUpdateMode::None) {
                        journalNodeLocked = true;
                    }
                    if (trunkJournalNode) {
                        YT_VERIFY(journalNode->GetTrunkNode() == trunkJournalNode);
                    } else {
                        trunkJournalNode = journalNode->GetTrunkNode();
                    }
                }
            }

            if (IsObjectAlive(trunkJournalNode)) {
                if (journalNodeLocked) {
                    YT_TLOG_DEBUG("Journal node cannot be sealed since it is still locked")
                        .With("NodeId", trunkJournalNode->GetId());
                } else {
                    const auto& journalManager = Bootstrap_->GetJournalManager();
                    journalManager->SealJournal(trunkJournalNode);
                }
            }
        }
    }

    static bool ValidateChunkSealable(const TChunk* chunk)
    {
        if (!chunk->IsJournal()) {
            THROW_ERROR_EXCEPTION("Chunk %v is not a journal chunk",
                chunk->GetId());
        }

        if (!chunk->IsConfirmed()) {
            THROW_ERROR_EXCEPTION("Chunk %v is not confirmed",
                chunk->GetId());
        }

        if (chunk->IsSealed()) {
            YT_TLOG_DEBUG("Chunk is already sealed")
                .With("ChunkId", chunk->GetId());
            return false;
        }

        return true;
    }

    void OnProfiling()
    {
        BufferedProducer_->SetEnabled(true);
        DetailedBufferedProducer_->SetEnabled(true);

        TSensorBuffer buffer;
        TSensorBuffer detailedBuffer;

        ChunkReplicator_->OnProfiling(&buffer, &detailedBuffer);
        JobRegistry_->OnProfiling(&buffer);

        if (IsLeader()) {
            ChunkSealer_->OnProfiling(&buffer);
            ChunkMerger_->OnProfiling(&buffer);
            ChunkAutotomizer_->OnProfiling(&buffer);

            buffer.AddGauge("/chunk_count", ChunkMap_.GetSize());
            buffer.AddGauge("/consistent_placement_enabled_chunk_count", CrpChunkCount_);
            buffer.AddCounter("/chunks_created", ChunksCreated_);
            buffer.AddCounter("/chunks_destroyed", ChunksDestroyed_);

            buffer.AddCounter("/erasure_chunk_count", ErasureChunkCount_);
            buffer.AddCounter("/regular_chunk_count", RegularChunkCount_);

            buffer.AddGauge("/master_stored_blob_chunk_replica_count", MasterStoredBlobReplicaCount_);
            buffer.AddGauge("/master_stored_journal_chunk_replica_count", MasterStoredJournalReplicaCount_);

            buffer.AddGauge("/chunk_view_count", ChunkViewMap_.GetSize());
            buffer.AddCounter("/chunk_views_created", ChunkViewsCreated_);
            buffer.AddCounter("/chunk_views_destroyed", ChunkViewsDestroyed_);

            buffer.AddGauge("/chunk_list_count", ChunkListMap_.GetSize());
            buffer.AddCounter("/chunk_lists_created", ChunkListsCreated_);
            buffer.AddCounter("/chunk_lists_destroyed", ChunkListsDestroyed_);
            buffer.AddGauge("/sequoia_chunk_purgatory_size", SequoiaChunkPurgatory_.size());
            buffer.AddGauge("/sequoia_chunks_awaiting_confirm", WaitingConfirmRequests_.size());
            buffer.AddGauge("/sequoia_waiting_incremental_heartbeats_count", WaitingSequoiaIncrementalHeartbeatRequests_.size());
            buffer.AddGauge("/sequoia_waiting_incremental_heartbeats_replica_count", ReplicasInWaitingSequoiaIncrementalHeartbeatRequests_);
            buffer.AddGauge("/verbosely_logged_chunk_count", VerboselyLoggedChunks_.size());

            {
                TWithTagGuard guard(&buffer, "mode", "immediate");
                buffer.AddCounter("/ally_replicas_announced", ImmediateAllyReplicasAnnounced_);
            }
            {
                TWithTagGuard guard(&buffer, "mode", "delayed");
                buffer.AddCounter("/ally_replicas_announced", DelayedAllyReplicasAnnounced_);
            }
            {
                TWithTagGuard guard(&buffer, "mode", "lazy");
                buffer.AddCounter("/ally_replicas_announced", LazyAllyReplicasAnnounced_);
            }

            buffer.AddGauge("/endorsement_count", EndorsementCount_);
            buffer.AddCounter("/endorsements_added", EndorsementsAdded_);
            buffer.AddCounter("/endorsements_confirmed", EndorsementsConfirmed_);

            buffer.AddGauge("/destroyed_replica_count", DestroyedReplicaCount_);

            buffer.AddCounter("/prolonged_chunks_displaced", ProlongedChunksDisplaced_);
        }

        BufferedProducer_->Update(std::move(buffer));
        DetailedBufferedProducer_->Update(std::move(detailedBuffer));
    }


    int GetFreeMediumIndex()
    {
        YT_VERIFY(std::ssize(IndexToMediumMap_) < GetMaxMediumCount());

        auto mediumIndex = UsedMediumIndexes_.GetMex();
        YT_VERIFY(IsValidRealMediumIndex(mediumIndex));

        return mediumIndex;
    }

    TDomesticMedium* DoCreateDomesticMedium(
        TMediumId id,
        int mediumIndex,
        const std::string& name,
        std::optional<bool> transient,
        std::optional<int> priority)
    {
        auto mediumHolder = TPoolAllocator::New<TDomesticMedium>(id);
        mediumHolder->SetName(name);
        mediumHolder->SetIndex(mediumIndex);
        if (transient) {
            mediumHolder->SetTransient(*transient);
        }
        if (priority) {
            ValidateMediumPriority(*priority);
            mediumHolder->SetPriority(*priority);
        }

        auto* medium = mediumHolder.get();
        MediumMap_.Insert(id, std::move(mediumHolder));
        RegisterMedium(medium);
        InitializeMediumConfig(medium);

        // Make the fake reference.
        YT_VERIFY(medium->RefObject() == 1);
        ChunkPlacement_->OnMediumCreated(medium);

        return medium;
    }

    TS3Medium* DoCreateS3Medium(
        TMediumId id,
        int mediumIndex,
        const std::string& name,
        TS3MediumConfigPtr config,
        std::optional<int> priority)
    {
        auto mediumHolder = TPoolAllocator::New<TS3Medium>(id);
        mediumHolder->SetName(name);
        mediumHolder->SetIndex(mediumIndex);
        mediumHolder->Config() = std::move(config);
        if (priority) {
            ValidateMediumPriority(*priority);
            mediumHolder->SetPriority(*priority);
        }

        auto* medium = mediumHolder.get();
        MediumMap_.Insert(id, std::move(mediumHolder));
        RegisterMedium(medium);

        // Make the fake reference.
        YT_VERIFY(medium->RefObject() == 1);

        return medium;
    }

    void RegisterMedium(TMedium* medium)
    {
        EmplaceOrCrash(NameToMediumMap_, medium->GetName(), medium);

        auto mediumIndex = medium->GetIndex();
        YT_VERIFY(IsValidRealMediumIndex(mediumIndex));
        EmplaceOrCrash(IndexToMediumMap_, mediumIndex, medium);
        YT_VERIFY(UsedMediumIndexes_.Insert(mediumIndex));

        YT_TLOG_INFO("Medium created")
            .With("Id", medium->GetId())
            .With("Name", medium->GetName())
            .With("Index", medium->GetIndex());
    }

    void UnregisterMedium(TMedium* medium)
    {
        EraseOrCrash(NameToMediumMap_, medium->GetName());

        auto mediumIndex = medium->GetIndex();

        YT_VERIFY(FindMediumByIndex(mediumIndex) == medium);
        EraseOrCrash(IndexToMediumMap_, mediumIndex);
        YT_VERIFY(UsedMediumIndexes_.Erase(mediumIndex));
    }

    void InitializeMediumConfig(TDomesticMedium* medium)
    {
        InitializeMediumDataCenters(medium);
        InitializeMediumMaxReplicasPerRack(medium);
        InitializeMediumMaxReplicationFactor(medium);
    }

    void InitializeMediumDataCenters(TDomesticMedium* medium)
    {
        const auto& dynamicConfig = GetDynamicConfig();
        medium->Config()->StorageDataCenters = dynamicConfig->StorageDataCenters;
        medium->Config()->BannedStorageDataCenters = dynamicConfig->BannedStorageDataCenters;
    }

    void InitializeMediumMaxReplicasPerRack(TDomesticMedium* medium)
    {
        medium->Config()->MaxReplicasPerRack = Config_->MaxReplicasPerRack;
        medium->Config()->MaxRegularReplicasPerRack = Config_->MaxRegularReplicasPerRack;
        medium->Config()->MaxJournalReplicasPerRack = Config_->MaxJournalReplicasPerRack;
        medium->Config()->MaxErasureReplicasPerRack = Config_->MaxErasureReplicasPerRack;
        medium->Config()->MaxErasureJournalReplicasPerRack = Config_->MaxErasureJournalReplicasPerRack;
    }

    // COMPAT(shakurov)
    void InitializeMediumMaxReplicationFactor(TDomesticMedium* medium)
    {
        medium->Config()->MaxReplicationFactor = Config_->MaxReplicationFactor;
    }

    void AbortAndRemoveJob(const TJobPtr& job) override
    {
        job->SetState(EJobState::Aborted);

        JobController_->OnJobAborted(job);

        JobRegistry_->OnJobFinished(job);
    }

    NRpc::IChannelPtr FindChunkReplicatorChannel(TChunk* chunk) override
    {
        const auto& incumbentManager = Bootstrap_->GetIncumbentManager();
        auto address = incumbentManager->GetIncumbentAddress(
            EIncumbentType::ChunkReplicator,
            chunk->GetShardIndex());
        if (!address) {
            return nullptr;
        }

        const auto& channelFactory = Bootstrap_->GetClusterConnection()->GetChannelFactory();
        auto channel = channelFactory->CreateChannel(*address);
        channel = CreateRealmChannel(std::move(channel), Bootstrap_->GetCellId());

        const auto& masterConnection = Bootstrap_->GetConfig()->MulticellManager->MasterConnection;
        channel = CreateRetryingChannel(masterConnection, std::move(channel));
        return CreateDefaultTimeoutChannel(std::move(channel), masterConnection->RpcTimeout);
    }

    NRpc::IChannelPtr GetChunkReplicatorChannelOrThrow(TChunk* chunk) override
    {
        if (auto channel = FindChunkReplicatorChannel(chunk)) {
            return channel;
        } else {
            THROW_ERROR_EXCEPTION("Chunk replicator for chunk %v is not alive", chunk->GetId())
                .With("shard_index", chunk->GetShardIndex());
        }
    }

    std::vector<NRpc::IChannelPtr> GetChunkReplicatorChannels() override
    {
        const auto& incumbentManager = Bootstrap_->GetIncumbentManager();

        THashSet<std::string> replicatorAddresses;
        replicatorAddresses.reserve(ChunkShardCount);
        for (int shardIndex = 0; shardIndex < ChunkShardCount; ++shardIndex) {
            auto address = incumbentManager->GetIncumbentAddress(
                EIncumbentType::ChunkReplicator,
                shardIndex);
            if (address) {
                replicatorAddresses.insert(*address);
            }
        }

        std::vector<NRpc::IChannelPtr> channels;
        channels.reserve(replicatorAddresses.size());

        const auto& channelFactory = Bootstrap_->GetClusterConnection()->GetChannelFactory();
        for (const auto& address : replicatorAddresses) {
            auto channel = channelFactory->CreateChannel(address);
            channels.push_back(CreateRealmChannel(std::move(channel), Bootstrap_->GetCellId()));
        }

        return channels;
    }

    TFuture<NCellMaster::NProto::TCellStatistics> GetCellStatistics() override
    {
        VerifyPersistentStateRead();

        auto channels = GetChunkReplicatorChannels();
        std::vector<TFuture<TIntrusivePtr<TObjectServiceProxy::TRspExecuteBatch>>> responsesFutures;

        for (const auto& channel : channels) {
            auto proxy = TObjectServiceProxy::FromDirectMasterChannel(channel);
            proxy.SetDefaultTimeout(NRpc::HugeDoNotUseRpcRequestTimeout);
            auto batchReq = proxy.ExecuteBatch();

            batchReq->AddRequest(TYPathProxy::Get("//sys/local_lost_vital_chunks/@count"));
            batchReq->AddRequest(TYPathProxy::Get("//sys/local_data_missing_chunks/@count"));
            batchReq->AddRequest(TYPathProxy::Get("//sys/local_parity_missing_chunks/@count"));
            batchReq->AddRequest(TYPathProxy::Get("//sys/local_oldest_part_missing_chunks/@count"));
            batchReq->AddRequest(TYPathProxy::Get("//sys/local_quorum_missing_chunks/@count"));
            batchReq->AddRequest(TYPathProxy::Get("//sys/local_inconsistently_placed_chunks/@count"));

            responsesFutures.push_back(batchReq->Invoke());
        }

        std::optional<int> onlineNodeCount;
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            const auto& nodeTracker = Bootstrap_->GetNodeTracker();
            onlineNodeCount = nodeTracker->GetOnlineNodeCount();
        }

        return AllSet(std::move(responsesFutures))
            .Apply(BIND(
            [
                onlineNodeCount,
                chunkCount = Chunks().GetSize()
            ] (const std::vector<TErrorOr<TIntrusivePtr<TObjectServiceProxy::TRspExecuteBatch>>>& rspOrErrors) {
                NCellMaster::NProto::TCellStatistics cellStatistics;

                cellStatistics.set_chunk_count(chunkCount);
                cellStatistics.set_lost_vital_chunk_count(0);
                cellStatistics.set_data_missing_chunk_count(0);
                cellStatistics.set_parity_missing_chunk_count(0);
                cellStatistics.set_oldest_part_missing_chunk_count(0);
                cellStatistics.set_quorum_missing_chunk_count(0);
                cellStatistics.set_inconsistently_placed_chunk_count(0);
                if (onlineNodeCount) {
                    cellStatistics.set_online_node_count(*onlineNodeCount);
                }

                std::array<i64, 6> responsesSum{};

                auto processResponse = [&] (const TIntrusivePtr<TObjectServiceProxy::TRspExecuteBatch>& rsp, int index, TStringBuf name) {
                    auto currentRspOrError = rsp->GetResponse<TYPathProxy::TRspGet>(index);
                    if (!currentRspOrError.IsOK()) {
                        YT_TLOG_WARNING("Failed to get local cell statistics")
                            .With("StatisticsName", name)
                            .With(currentRspOrError);
                        return;
                    }
                    auto response = ConvertTo<INodePtr>(TYsonString{currentRspOrError.Value()->value()});
                    if (response->GetType() != ENodeType::Int64) {
                        YT_TLOG_ALERT("Response type for local cell statistics is invalid")
                            .With("StatisticsName", name)
                            .With("ResponseType", response->GetType());
                        return;
                    }
                    responsesSum[index] += response->AsInt64()->GetValue();
                };

                for (const auto& rspOrError : rspOrErrors) {
                    if (!rspOrError.IsOK()) {
                        YT_TLOG_WARNING("Failed to get local cell statistics")
                            .With(rspOrError);
                        continue;
                    }
                    const auto& rsp = rspOrError.Value();

                    processResponse(rsp, 0, "lost vital chunks");
                    processResponse(rsp, 1, "data missing chunks");
                    processResponse(rsp, 2, "parity missing chunks");
                    processResponse(rsp, 3, "oldest part missing chunks");
                    processResponse(rsp, 4, "quorum missing chunks");
                    processResponse(rsp, 5, "inconsistently placed chunks");
                }
                cellStatistics.set_lost_vital_chunk_count(responsesSum[0]);
                cellStatistics.set_data_missing_chunk_count(responsesSum[1]);
                cellStatistics.set_parity_missing_chunk_count(responsesSum[2]);
                cellStatistics.set_oldest_part_missing_chunk_count(responsesSum[3]);
                cellStatistics.set_quorum_missing_chunk_count(responsesSum[4]);
                cellStatistics.set_inconsistently_placed_chunk_count(responsesSum[5]);
                return cellStatistics;
            })
            .AsyncVia(NRpc::TDispatcher::Get()->GetHeavyInvoker()));
    }

    std::vector<TError> GetAlerts() const
    {
        std::vector<TError> alerts;
        {
            auto chunkPlacementAlerts = ChunkPlacement_->GetAlerts();
            alerts.insert(alerts.end(), chunkPlacementAlerts.begin(), chunkPlacementAlerts.end());
        }

        auto now = TInstant::Now();
        auto maxDuration = GetDynamicConfig()->MaxVerboseLoggingEnabledDuration;
        for (const auto& [chunkId, enabledAt] : VerboselyLoggedChunks_) {
            if (enabledAt + maxDuration < now) {
                alerts.push_back(TError("Chunk stays in verbose logging set for too long")
                    .With("chunk_id", chunkId)
                    .With("enabled_at", enabledAt)
                    .With("max_duration", maxDuration));
            }
        }

        return alerts;
    }

    void OnDynamicConfigChanged(TDynamicClusterConfigPtr oldConfig)
    {
        const auto& newCrpConfig = GetDynamicConfig()->ConsistentReplicaPlacement;

        RedistributeConsistentReplicaPlacementTokensExecutor_->SetPeriod(
            newCrpConfig->TokenRedistributionPeriod);
        // NB: No need to immediately handle bucket count or token-per-node count
        // changes: this will be done in due time by the periodic.

        ConsistentChunkPlacement_->SetChunkReplicaCount(newCrpConfig->ReplicasPerChunk);

        const auto& oldCrpConfig = oldConfig->ChunkManager->ConsistentReplicaPlacement;
        if (newCrpConfig->Enable != oldCrpConfig->Enable) {
            // Storing a set of CRP-enabled chunks separately would've enabled
            // us refreshing only what's actually necessary here. But it still
            // seems not enough of a reason to.
            ScheduleGlobalChunkRefresh();
        }

        if (oldConfig->ChunkManager->EnablePerNodeIncrementalHeartbeatProfiling !=
            GetDynamicConfig()->EnablePerNodeIncrementalHeartbeatProfiling)
        {
            if (GetDynamicConfig()->EnablePerNodeIncrementalHeartbeatProfiling) {
                TotalIncrementalHeartbeatCounters_.reset();
            } else {
                const auto& nodeTracker = Bootstrap_->GetNodeTracker();
                for (const auto& [id, node] : nodeTracker->Nodes()) {
                    if (!IsObjectAlive(node)) {
                        continue;
                    }

                    node->IncrementalHeartbeatCounters().reset();
                }
            }
        }

        ProfilingExecutor_->SetPeriod(GetDynamicConfig()->ProfilingPeriod);

        const auto& sequoiaReplicasConfig = GetDynamicConfig()->SequoiaChunkReplicas;
        const auto& oldSequoiaReplicasConfig = oldConfig->ChunkManager->SequoiaChunkReplicas;

        auto checkSequoiaReplicasConfigChanges = [](
            const TDynamicSequoiaChunkReplicasStoreConfigPtr& newConfig,
            const TDynamicSequoiaChunkReplicasStoreConfigPtr& oldConfig)
        {
            if (newConfig->StoreSequoiaReplicasOnMasterPercentage != oldConfig->StoreSequoiaReplicasOnMasterPercentage &&
                !newConfig->ProcessRemovedSequoiaReplicasOnMaster) {
                YT_TLOG_ALERT("StoreSequoiaReplicasOnMasterPercentage is changed in Sequoia replicas config, but ProcessRemovedSequoiaReplicasOnMaster is not set");
            }
        };

        if (oldSequoiaReplicasConfig &&
            oldSequoiaReplicasConfig->BlobReplicasStoreConfig &&
            oldSequoiaReplicasConfig->JournalReplicasStoreConfig)
        {
            checkSequoiaReplicasConfigChanges(
                sequoiaReplicasConfig->BlobReplicasStoreConfig,
                oldSequoiaReplicasConfig->BlobReplicasStoreConfig);
            checkSequoiaReplicasConfigChanges(
                sequoiaReplicasConfig->JournalReplicasStoreConfig,
                oldSequoiaReplicasConfig->JournalReplicasStoreConfig);
        }


        if (SequoiaReplicaRemovalExecutor_) {
            SequoiaReplicaRemovalExecutor_->SetPeriod(sequoiaReplicasConfig->RemovalPeriod);
        }

        if (SequoiaChunkBatchConfirmExecutor_) {
            SequoiaChunkBatchConfirmExecutor_->SetPeriod(sequoiaReplicasConfig->ConfirmPeriod);
        }

        if (SequoiaBatchIncrementalHeartbeatExecutor_) {
            SequoiaBatchIncrementalHeartbeatExecutor_->SetPeriod(sequoiaReplicasConfig->BatchIncrementalHeartbeatPeriod);
        }

        ModifySequoiaReplicasSemaphore_->SetTotal(
            sequoiaReplicasConfig->MaxConcurrentSequoiaReplicaModifications);
        ModifySequoiaReplicasPerReplicaSemaphore_->SetTotal(
            sequoiaReplicasConfig->MaxConcurrentReplicasInSequoiaReplicaModifications);

        ChunkProlongator_.Reconfigure(GetDynamicConfig()->ChunkProlongator);

        if (TrimChunkProlongationQueueExecutor_) {
            TrimChunkProlongationQueueExecutor_->SetPeriod(
                GetDynamicConfig()->ChunkProlongator->QueueTrimPeriod);
        }
    }
};

DEFINE_ENTITY_MAP_ACCESSORS(TChunkManager, ChunkView, TChunkView, ChunkViewMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TChunkManager, DynamicStore, TDynamicStore, DynamicStoreMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TChunkManager, ChunkList, TChunkList, ChunkListMap_);
DEFINE_ENTITY_WITH_IRREGULAR_PLURAL_MAP_ACCESSORS(TChunkManager, Medium, Media, TMedium, MediumMap_);

////////////////////////////////////////////////////////////////////////////////

IChunkManagerPtr CreateChunkManager(TBootstrap* bootstrap)
{
    return New<TChunkManager>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
