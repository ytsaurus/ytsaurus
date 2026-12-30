#include "chunk_fragment_reader.h"

#include "private.h"
#include "chunk_reader_host.h"

#include "chunk_reader_options.h"
#include "config.h"
#include "data_node_service_proxy.h"
#include "dispatcher.h"
#include "helpers.h"
#include "chunk_replica_cache.h"
#include "chunk_fragment_read_controller.h"

#include <yt/yt/ytlib/chunk_client/proto/data_node_service.pb.h>
#include <yt/yt/ytlib/chunk_client/medium_directory.h>
#include <yt/yt/ytlib/chunk_client/medium_directory_synchronizer.h>

#include <yt/yt/ytlib/node_tracker_client/channel.h>
#include <yt/yt/ytlib/node_tracker_client/node_directory_synchronizer.h>
#include <yt/yt/ytlib/node_tracker_client/node_status_directory.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/journal_client/helpers.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/client/rpc/helpers.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/misc/adaptive_hedging_manager.h>
#include <yt/yt/core/misc/memory_usage_tracker.h>
#include <yt/yt/core/misc/sync_expiring_cache.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/rpc/helpers.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <library/cpp/yt/assert/assert.h>

namespace NYT::NChunkClient {

using namespace NApi::NNative;
using namespace NConcurrency;
using namespace NNodeTrackerClient;
using namespace NObjectClient;
using namespace NRpc;
using namespace NApi;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

using TPeerInfoCache = TSyncExpiringCache<TNodeId, TErrorOr<TPeerInfoPtr>>;
using TPeerInfoCachePtr = TIntrusivePtr<TPeerInfoCache>;
using TReqGetChunkFragmentSetPtr = NChunkClient::TDataNodeServiceProxy::TReqGetChunkFragmentSetPtr;

struct TChunkProbingResult
{
    TChunkId ChunkId;
    TReplicasWithRevision ReplicasWithRevision;
};

struct TPeerProbingInfo
{
    struct TReplicaProbingInfo
    {
        NHydra::TRevision Revision;
        TChunkIdWithIndex ChunkIdWithIndex;
    };

    TNodeId NodeId;
    TErrorOr<TPeerInfoPtr> PeerInfoOrError;
    std::vector<int> ChunkIndexes;
    std::vector<TReplicaProbingInfo> ReplicaProbingInfos;
    std::optional<TInstant> SuspicionMarkTime;
};

struct TChunkInfo final
{
    NErasure::ECodec ErasureCodecId;

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock);
    TInstant LastAccessTime;
    TReplicasWithRevision ReplicasWithRevision;
};

using TChunkInfoPtr = TIntrusivePtr<TChunkInfo>;

using TProbeChunkSetResult = TDataNodeServiceProxy::TRspProbeChunkSetPtr;
using TErrorOrProbeChunkSetResult = TDataNodeServiceProxy::TErrorOrRspProbeChunkSetPtr;

struct TChunkFragmentReadState final
{
    std::vector<IChunkFragmentReader::TChunkFragmentRequest> Requests;
    IChunkFragmentReader::TReadFragmentsResponse Response;
    int ReadFragmentCount = 0;

    THashSet<TNodeId> BannedNodeIds;
    int RetryIndex = 0;
};

using TChunkFragmentReadStatePtr = TIntrusivePtr<TChunkFragmentReadState>;

bool IsChunkLost(const TReplicasWithRevision& replicasWithRevision, NErasure::ECodec codecId)
{
    if (codecId == NErasure::ECodec::None) {
        return replicasWithRevision.IsEmpty();
    }

    if (replicasWithRevision.IsEmpty()) {
        return true;
    }

    auto* codec = NErasure::GetCodecOrThrow(codecId);
    const auto& codecParams = codec->GetParams();

    NErasure::TPartIndexSet erasedPartIndexes;
    for (int index = 0; index < codecParams.TotalPartCount; ++index) {
        erasedPartIndexes.set(index);
    }
    for (const auto& replica : replicasWithRevision.Replicas) {
        erasedPartIndexes.reset(replica.ReplicaIndex);
    }

    if (static_cast<int>(erasedPartIndexes.count()) <= codecParams.GuaranteedRepairablePartCount) {
        return false;
    }

    return !codec->CanRepair(erasedPartIndexes);
}

TProbingPenalty PenalizeSuspciousNode(TProbingPenalty penalty)
{
    return {penalty.first, penalty.second + 1e10};
}

TProbingPenalty PenalizeBannedNode(TProbingPenalty penalty)
{
    return {penalty.first, penalty.second + 1e20};
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TChunkFragmentReader)

class TChunkFragmentReader
    : public IChunkFragmentReader
{
public:
    TChunkFragmentReader(
        TChunkFragmentReaderConfigPtr config,
        TChunkReaderHostPtr chunkReaderHost,
        const NProfiling::TProfiler& profiler)
        : Config_(std::move(config))
        , Host_(std::move(chunkReaderHost))
        , NodeDirectory_(Host_->Client->GetNativeConnection()->GetNodeDirectory())
        , NodeStatusDirectory_(Host_->Client->GetNativeConnection()->GetNodeStatusDirectory())
        , Networks_(Host_->Client->GetNativeConnection()->GetNetworks())
        , Logger(ChunkClientLogger().WithTag("ChunkFragmentReaderId", TGuid::Create()))
        , ReaderInvoker_(TDispatcher::Get()->GetReaderInvoker())
        , PeerInfoCache_(New<TPeerInfoCache>(
            Config_->PeerInfoExpirationTimeout,
            ReaderInvoker_))
        , SuccessfulProbingRequestCounter_(profiler.Counter("/successful_probing_request_count"))
        , FailedProbingRequestCounter_(profiler.Counter("/failed_probing_request_count"))
    {
        // NB: Ensure that it is started so medium priorities could be accounted.
        Host_->Client->GetNativeConnection()->GetMediumDirectorySynchronizer()->Start();

        SchedulePeriodicProbing();
    }

    TFuture<TReadFragmentsResponse> ReadFragments(
        std::vector<TChunkFragmentRequest> requests,
        TClientChunkReadOptions options) override;

private:
    class TProbingSessionBase;
    class TPeriodicProbingSession;
    class TPopulatingProbingSession;
    class TSimpleReadFragmentsSession;
    class TRetryingReadFragmentsSession;

    const TChunkFragmentReaderConfigPtr Config_;
    const TChunkReaderHostPtr Host_;
    const TNodeDirectoryPtr NodeDirectory_;
    const INodeStatusDirectoryPtr NodeStatusDirectory_;
    const TNetworkPreferenceList Networks_;

    const NLogging::TLogger Logger;
    const IInvokerPtr ReaderInvoker_;
    const TPeerInfoCachePtr PeerInfoCache_;

    NProfiling::TCounter SuccessfulProbingRequestCounter_;
    NProfiling::TCounter FailedProbingRequestCounter_;

    // TODO(babenko): maybe implement sharding
    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, ChunkIdToChunkInfoLock_);
    THashMap<TChunkId, TChunkInfoPtr> ChunkIdToChunkInfo_;


    bool CanResolveAllReplicas(const TAllyReplicasInfo& allyReplicas) const
    {
        if (HasActiveNodeDirectorySynchronizer(Host_->Client->GetNativeConnection())) {
            return true;
        }

        for (auto replica : allyReplicas.Replicas) {
            auto nodeId = replica.GetNodeId();
            if (nodeId != OffshoreNodeId && !NodeDirectory_->FindDescriptor(nodeId)) {
                return false;
            }
        }

        return true;
    }

    TErrorOr<TPeerInfoPtr> GetPeerInfo(TNodeId nodeId) noexcept
    {
        const auto* descriptor = NodeDirectory_->FindDescriptor(nodeId);
        if (!descriptor) {
            return TError(
                NNodeTrackerClient::EErrorCode::NoSuchNode,
                "Unresolved node id %v in node directory",
                nodeId);
        }

        auto optionalAddress = descriptor->FindAddress(Networks_);
        if (!optionalAddress) {
            return TError(
                NNodeTrackerClient::EErrorCode::NoSuchNetwork,
                "Cannot find any of %v addresses for seed %v",
                Networks_,
                descriptor->GetDefaultAddress());
        }

        auto& address = *optionalAddress;
        const auto& channelFactory = Host_->Client->GetChannelFactory();
        auto channel = channelFactory->CreateChannel(address);

        return New<TPeerInfo>(TPeerInfo{
            .NodeId = nodeId,
            .Address = std::move(address),
            .Channel = std::move(channel)
        });
    }

    void DropChunkReplicasFromPeer(TChunkId chunkId, const TPeerInfoPtr& peerInfo)
    {
        {
            auto mapReaderGuard = ReaderGuard(ChunkIdToChunkInfoLock_);

            auto it = ChunkIdToChunkInfo_.find(chunkId);
            if (it == ChunkIdToChunkInfo_.end()) {
                return;
            }

            const auto& chunkInfo = it->second;
            auto entryGuard = Guard(chunkInfo->Lock);
            auto replicasWithRevision = chunkInfo->ReplicasWithRevision;
            EraseIf(
                replicasWithRevision.Replicas,
                [&] (const TChunkReplicaInfo& replicaInfo) {
                    return replicaInfo.PeerInfo->NodeId == peerInfo->NodeId;
                });

            if (!IsChunkLost(replicasWithRevision, chunkInfo->ErasureCodecId)) {
                chunkInfo->ReplicasWithRevision = std::move(replicasWithRevision);
                return;
            }
        }

        {
            auto mapWriterGuard = WriterGuard(ChunkIdToChunkInfoLock_);

            auto it = ChunkIdToChunkInfo_.find(chunkId);
            if (it == ChunkIdToChunkInfo_.end()) {
                return;
            }

            const auto& chunkInfo = it->second;
            auto entryGuard = Guard(chunkInfo->Lock);
            EraseIf(
                chunkInfo->ReplicasWithRevision.Replicas,
                [&] (const TChunkReplicaInfo& replicaInfo) {
                    return replicaInfo.PeerInfo->NodeId == peerInfo->NodeId;
                });
            if (IsChunkLost(chunkInfo->ReplicasWithRevision, chunkInfo->ErasureCodecId)) {
                entryGuard.Release();
                ChunkIdToChunkInfo_.erase(it);
                YT_TLOG_DEBUG("Dropped lost chunk from chunk info cache")
                    .With("ChunkId", chunkId);
            }
        }
    }

    void RunPeriodicProbing();

    void SchedulePeriodicProbing()
    {
        TDelayedExecutor::Submit(
            BIND(&TChunkFragmentReader::RunPeriodicProbing, MakeWeak(this))
                .Via(ReaderInvoker_),
            Config_->PeriodicUpdateDelay);
    }
};

DEFINE_REFCOUNTED_TYPE(TChunkFragmentReader)

////////////////////////////////////////////////////////////////////////////////

class TChunkFragmentReader::TProbingSessionBase
    : public TRefCounted
{
public:
    TProbingSessionBase(
        TChunkFragmentReaderPtr reader,
        TClientChunkReadOptions options,
        NLogging::TLogger logger)
        : Reader_(std::move(reader))
        , Options_(std::move(options))
        , Config_(Reader_->Config_)
        , SessionInvoker_(Reader_->ReaderInvoker_)
        , Logger(std::move(logger))
    { }

protected:
    const TChunkFragmentReaderPtr Reader_;
    const TClientChunkReadOptions Options_;
    const TChunkFragmentReaderConfigPtr Config_;
    const IInvokerPtr SessionInvoker_;

    const NLogging::TLogger Logger;

    NProfiling::TWallTimer Timer_;


    void DoRun(std::vector<TChunkId> chunkIds)
    {
        ChunkIds_ = std::move(chunkIds);

        YT_TLOG_DEBUG("Chunk fragment reader probing session started")
            .With("ChunkCount", ChunkIds_.size());

        auto futures = GetAllyReplicas();

        AllSet(std::move(futures)).Subscribe(BIND(
            &TProbingSessionBase::OnGotAllyReplicas,
            MakeStrong(this))
            .Via(SessionInvoker_));
    }

    void TryDiscardLostChunkReplicas(const std::vector<TChunkId>& lostChunkIds) const
    {
        if (lostChunkIds.empty()) {
            return;
        }

        for (auto chunkId : lostChunkIds) {
            TryDiscardChunkReplicas(chunkId);
        }

        YT_TLOG_DEBUG("Some chunks are lost")
            .With("ChunkIds", lostChunkIds);
    }

    // Returns whether probing session may be stopped.
    virtual bool OnNonexistentChunk(TChunkId chunkId) = 0;
    virtual void OnPeerProbingFailed(
        const TPeerInfoPtr& peerInfo,
        const TError& error) = 0;
    virtual void OnPeerInfoFailed(TNodeId nodeId, const TError& error) = 0;
    virtual void OnFinished(
        int probingRequestCount,
        std::vector<TChunkProbingResult>&& chunkProbingResults) = 0;

private:
    std::vector<TChunkId> ChunkIds_;
    std::vector<TAllyReplicasInfo> ReplicaInfos_;
    std::vector<TFuture<TAllyReplicasInfo>> ReplicaInfoFutures_;
    THashMap<TChunkId, TFuture<TAllyReplicasInfo>> ChunkIdToReplicaInfoFuture_;


    std::vector<TFuture<TAllyReplicasInfo>> GetAllyReplicas()
    {
        const auto& chunkReplicaCache = Reader_->Host_->Client->GetNativeConnection()->GetChunkReplicaCache();
        ReplicaInfoFutures_ = chunkReplicaCache->GetReplicas(ChunkIds_);
        YT_VERIFY(ReplicaInfoFutures_.size() == ChunkIds_.size());

        ChunkIdToReplicaInfoFuture_.reserve(ChunkIds_.size());
        for (int index = 0; index < std::ssize(ReplicaInfoFutures_); ++index) {
            EmplaceOrCrash(ChunkIdToReplicaInfoFuture_, ChunkIds_[index], ReplicaInfoFutures_[index]);
        }

        return ReplicaInfoFutures_;
    }

    void OnGotAllyReplicas(
        TErrorOr<std::vector<TErrorOr<TAllyReplicasInfo>>> resultOrError)
    {
        YT_ASSERT_INVOKER_AFFINITY(SessionInvoker_);

        YT_VERIFY(resultOrError.IsOK());
        auto allyReplicasInfosOrErrors = std::move(resultOrError.Value());

        YT_VERIFY(allyReplicasInfosOrErrors.size() == ChunkIds_.size());
        ReplicaInfos_.reserve(ChunkIds_.size());

        for (int chunkIndex = 0; chunkIndex < std::ssize(ChunkIds_); ++chunkIndex) {
            auto chunkId = ChunkIds_[chunkIndex];
            auto& allyReplicasInfosOrError = allyReplicasInfosOrErrors[chunkIndex];
            if (!allyReplicasInfosOrError.IsOK()) {
                ReplicaInfos_.emplace_back();
                if (allyReplicasInfosOrError.FindMatching(NChunkClient::EErrorCode::NoSuchChunk)) {
                    if (OnNonexistentChunk(chunkId)) {
                        return;
                    }
                    continue;
                }
            } else {
                ReplicaInfos_.push_back(std::move(allyReplicasInfosOrError.Value()));
            }

            if (!ReplicaInfos_.back()) {
                TryDiscardChunkReplicas(chunkId);
            }
        }

        auto probingInfos = MakeNodeProbingInfos(ReplicaInfos_);

        std::vector<TFuture<TProbeChunkSetResult>> probingFutures;
        probingFutures.reserve(probingInfos.size());
        for (int nodeIndex = 0; nodeIndex < std::ssize(probingInfos); ++nodeIndex) {
            const auto& probingInfo = probingInfos[nodeIndex];
            if (!probingInfo.PeerInfoOrError.IsOK()) {
                YT_TLOG_ERROR("Failed to obtain peer info")
                    .With("NodeId", probingInfo.NodeId)
                    .With(probingInfo.PeerInfoOrError);

                OnPeerInfoFailed(probingInfo.NodeId, probingInfo.PeerInfoOrError);
                Reader_->PeerInfoCache_->Invalidate(probingInfo.NodeId);
                probingFutures.push_back(MakeFuture<TProbeChunkSetResult>(nullptr));
                continue;
            }
            probingFutures.push_back(ProbePeer(probingInfo));
        }

        AllSet(std::move(probingFutures)).Subscribe(BIND(
            &TProbingSessionBase::OnPeersProbed,
            MakeStrong(this),
            Passed(std::move(probingInfos)))
            .Via(SessionInvoker_));
    }

    void OnPeersProbed(
        std::vector<TPeerProbingInfo> probingInfos,
        const TErrorOr<std::vector<TErrorOrProbeChunkSetResult>>& resultOrError)
    {
        YT_ASSERT_INVOKER_AFFINITY(SessionInvoker_);

        YT_VERIFY(resultOrError.IsOK());
        const auto& probingRspOrErrors = resultOrError.Value();

        YT_VERIFY(probingInfos.size() == probingRspOrErrors.size());

        // NB: Some slots may remain blank if some chunks were omitted in #OnGotAllyReplicas.
        std::vector<TChunkProbingResult> chunkProbingResults;
        chunkProbingResults.resize(ChunkIds_.size());

        int successfulProbingRequestCount = 0;
        int failedProbingRequestCount = 0;
        for (int nodeIndex = 0; nodeIndex < std::ssize(probingInfos); ++nodeIndex) {
            const auto& probingInfo = probingInfos[nodeIndex];
            for (auto chunkIndex : probingInfo.ChunkIndexes) {
                auto chunkId = ChunkIds_[chunkIndex];
                auto& actualChunkId = chunkProbingResults[chunkIndex].ChunkId;
                if (actualChunkId) {
                    YT_VERIFY(actualChunkId == chunkId);
                } else {
                    actualChunkId = chunkId;
                }
            }

            const auto& peerInfoOrError = probingInfo.PeerInfoOrError;
            if (!peerInfoOrError.IsOK()) {
                continue;
            }

            const auto& peerInfo = peerInfoOrError.Value();

            const auto& probingRspOrError = probingRspOrErrors[nodeIndex];
            auto suspicionMarkTime = probingInfo.SuspicionMarkTime;

            if (!probingRspOrError.IsOK()) {
                YT_VERIFY(probingRspOrError.GetCode() != EErrorCode::NoSuchChunk);

                YT_TLOG_ERROR("Failed to probe peer")
                    .With("NodeId", probingInfo.NodeId)
                    .With("Address", peerInfo->Address)
                    .With(probingRspOrError);

                MaybeMarkNodeSuspicious(probingRspOrError, probingInfo);

                if (suspicionMarkTime && Config_->SuspiciousNodeGracePeriod) {
                    auto now = NProfiling::GetInstant();
                    if (*suspicionMarkTime + *Config_->SuspiciousNodeGracePeriod < now) {
                        YT_TLOG_DEBUG("Discarding seeds due to node being suspicious")
                            .With("NodeId", probingInfo.NodeId)
                            .With("Address", peerInfo->Address)
                            .With("SuspicionTime", suspicionMarkTime);
                        for (const auto& replicaProbingInfo : probingInfo.ReplicaProbingInfos) {
                            TryDiscardChunkReplicas(replicaProbingInfo.ChunkIdWithIndex.Id);
                        }
                    }
                }

                ++failedProbingRequestCount;

                // TODO(akozhikhov): Don't invalidate upon specific errors like RequestQueueSizeLimitExceeded.
                Reader_->PeerInfoCache_->Invalidate(probingInfo.NodeId);

                OnPeerProbingFailed(peerInfo, probingRspOrError);

                continue;
            }

            if (suspicionMarkTime) {
                YT_TLOG_DEBUG("Node is not suspicious anymore")
                    .With("NodeId", probingInfo.NodeId)
                    .With("Address", peerInfo->Address);
                Reader_->NodeStatusDirectory_->UpdateSuspicionMarkTime(
                    probingInfo.NodeId,
                    peerInfo->Address,
                    /*suspicious*/ false,
                    suspicionMarkTime);
            }

            ++successfulProbingRequestCount;

            const auto& probingRsp = probingRspOrError.Value();
            YT_VERIFY(std::ssize(probingInfo.ChunkIndexes) == probingRsp->subresponses_size());

            if (probingRsp->has_node_directory()) {
                Reader_->NodeDirectory_->MergeFrom(probingRsp->node_directory());
            }

            if (probingRsp->net_throttling()) {
                YT_TLOG_DEBUG("Peer is net-throttling")
                    .With("Address", peerInfo->Address)
                    .With("NetQueueSize", probingRsp->net_queue_size());
            }

            auto mapGuard = ReaderGuard(Reader_->ChunkIdToChunkInfoLock_);
            for (int resultIndex = 0; resultIndex < std::ssize(probingInfo.ChunkIndexes); ++resultIndex) {
                auto chunkIndex = probingInfo.ChunkIndexes[resultIndex];
                const auto& subresponse = probingRsp->subresponses(resultIndex);

                const auto& replicaProbingInfo = probingInfo.ReplicaProbingInfos[resultIndex];
                const auto& chunkIdWithIndex = replicaProbingInfo.ChunkIdWithIndex;
                YT_VERIFY(chunkIdWithIndex.Id == ChunkIds_[chunkIndex]);

                TryUpdateChunkReplicas(chunkIdWithIndex.Id, subresponse);

                if (!subresponse.has_complete_chunk()) {
                    YT_TLOG_DEBUG("Chunk is missing from node")
                        .With("ChunkId", chunkIdWithIndex)
                        .With("Address", peerInfo->Address);
                    continue;
                }

                if (subresponse.disk_throttling()) {
                    YT_TLOG_DEBUG("Peer is disk-throttling")
                        .With("Address", peerInfo->Address)
                        .With("ChunkId", chunkIdWithIndex)
                        .With("DiskQueueSize", subresponse.disk_queue_size());
                }

                auto& replicasWithRevision = chunkProbingResults[chunkIndex].ReplicasWithRevision;
                replicasWithRevision.Revision = ReplicaInfos_[chunkIndex].Revision;
                replicasWithRevision.Replicas.push_back(TChunkReplicaInfo{
                    .Penalty = ComputeProbingPenalty(
                        probingRsp->net_queue_size(),
                        subresponse.disk_queue_size(),
                        subresponse.medium_index()),
                    .PeerInfo = peerInfo,
                    .ReplicaIndex = chunkIdWithIndex.ReplicaIndex,
                });
            }
        }

        Reader_->SuccessfulProbingRequestCounter_.Increment(successfulProbingRequestCount);
        Reader_->FailedProbingRequestCounter_.Increment(failedProbingRequestCount);

        YT_TLOG_DEBUG("Chunk fragment reader probing session completed")
            .With("WallTime", Timer_.GetElapsedTime())
            .With("ProbingResults", MakeFormattableView(
                chunkProbingResults,
                [] (auto* builder, const TChunkProbingResult& result) {
                    builder->AppendFormat("{ChunkId: %v, Replicas: %v}",
                        result.ChunkId,
                        MakeFormattableView(
                            result.ReplicasWithRevision.Replicas,
                            [] (auto* replicaBuilder, const TChunkReplicaInfo& replica) {
                                replicaBuilder->AppendFormat("{ReplicaIndex: %v, NodeId: %v, Address: %v, Penalty: %v}",
                                    replica.ReplicaIndex,
                                    replica.PeerInfo->NodeId,
                                    replica.PeerInfo->Address,
                                    replica.Penalty);
                            }));
                }));

        OnFinished(
            std::ssize(probingInfos),
            std::move(chunkProbingResults));
    }

    template <typename TResponse>
    void TryUpdateChunkReplicas(TChunkId chunkId, const TResponse& response)
    {
        YT_ASSERT_READER_SPINLOCK_AFFINITY(Reader_->ChunkIdToChunkInfoLock_);

        if (!ChunkIdToReplicaInfoFuture_.contains(chunkId)) {
            return;
        }

        const auto& protoAllyReplicas = response.ally_replicas();
        if (protoAllyReplicas.replicas_size() == 0) {
            return;
        }

        auto allyReplicas = FromProto<TAllyReplicasInfo>(protoAllyReplicas);
        if (!Reader_->CanResolveAllReplicas(allyReplicas)) {
            YT_TLOG_WARNING("Skipping ally replicas update because node descriptor is missing")
                .With("ChunkId", chunkId)
                .With("AllyReplicas", allyReplicas);

            return;
        }

        const auto& chunkReplicaCache = Reader_->Host_->Client->GetNativeConnection()->GetChunkReplicaCache();
        chunkReplicaCache->UpdateReplicas(chunkId, allyReplicas);
    }

    void TryDiscardChunkReplicas(TChunkId chunkId) const
    {
        auto it = ChunkIdToReplicaInfoFuture_.find(chunkId);
        if (it == ChunkIdToReplicaInfoFuture_.end()) {
            return;
        }

        const auto& chunkReplicaCache = Reader_->Host_->Client->GetNativeConnection()->GetChunkReplicaCache();
        chunkReplicaCache->DiscardReplicas(chunkId, it->second);
    }

    std::vector<TPeerProbingInfo> MakeNodeProbingInfos(const std::vector<TAllyReplicasInfo>& allyReplicasInfos)
    {
        YT_ASSERT_INVOKER_AFFINITY(SessionInvoker_);

        std::vector<TNodeId> nodeIds;
        std::vector<TPeerProbingInfo> probingInfos;
        THashMap<TNodeId, int> nodeIdToNodeIndex;

        for (int chunkIndex = 0; chunkIndex < std::ssize(allyReplicasInfos); ++chunkIndex) {
            auto chunkId = ChunkIds_[chunkIndex];

            const auto& allyReplicas = allyReplicasInfos[chunkIndex];
            for (auto chunkReplica : allyReplicas.Replicas) {
                auto nodeId = chunkReplica.GetNodeId();
                auto chunkIdWithIndex = TChunkIdWithIndex(
                    chunkId,
                    chunkReplica.GetReplicaIndex());
                auto [it, emplaced] = nodeIdToNodeIndex.try_emplace(nodeId);
                if (emplaced) {
                    it->second = probingInfos.size();
                    probingInfos.push_back({
                        .NodeId = nodeId,
                    });
                    nodeIds.push_back(nodeId);
                }
                probingInfos[it->second].ChunkIndexes.push_back(chunkIndex);
                probingInfos[it->second].ReplicaProbingInfos.push_back({
                    .Revision = allyReplicas.Revision,
                    .ChunkIdWithIndex = chunkIdWithIndex,
                });
            }
        }

        auto peerInfoOrErrors = Reader_->PeerInfoCache_->GetOrPutMany(
            TRange(nodeIds),
            [&] (int index) { return Reader_->GetPeerInfo(nodeIds[index]); });
        for (int nodeIndex = 0; nodeIndex < std::ssize(peerInfoOrErrors); ++nodeIndex) {
            YT_VERIFY(!peerInfoOrErrors[nodeIndex].IsOK() || peerInfoOrErrors[nodeIndex].Value()->Channel);
            probingInfos[nodeIndex].PeerInfoOrError = std::move(peerInfoOrErrors[nodeIndex]);
        }

        auto nodeIdToSuspicionMarkTime = Reader_->NodeStatusDirectory_->RetrieveSuspicionMarkTimes(nodeIds);
        for (int nodeIndex = 0; nodeIndex < std::ssize(probingInfos); ++nodeIndex) {
            auto& probingInfo = probingInfos[nodeIndex];
            auto it = nodeIdToSuspicionMarkTime.find(probingInfo.NodeId);
            if (it != nodeIdToSuspicionMarkTime.end()) {
                probingInfo.SuspicionMarkTime = it->second;
            }
        }

        return probingInfos;
    }

    TFuture<TProbeChunkSetResult> ProbePeer(const TPeerProbingInfo& probingInfo) const
    {
        YT_ASSERT_INVOKER_AFFINITY(SessionInvoker_);

        YT_VERIFY(probingInfo.PeerInfoOrError.IsOK());
        const auto& peerInfo = probingInfo.PeerInfoOrError.Value();
        YT_VERIFY(peerInfo->Channel);

        TDataNodeServiceProxy proxy(peerInfo->Channel);
        proxy.SetDefaultTimeout(Config_->ProbeChunkSetRpcTimeout);

        auto req = proxy.ProbeChunkSet();
        req->SetResponseHeavy(true);
        SetRequestWorkloadDescriptor(req, Options_.WorkloadDescriptor);
        for (const auto& replicaProbingInfo : probingInfo.ReplicaProbingInfos) {
            ToProto(req->add_chunk_ids(), EncodeChunkId(replicaProbingInfo.ChunkIdWithIndex));
            req->add_ally_replicas_revisions(ToProto(replicaProbingInfo.Revision));
        }

        if (!HasActiveNodeDirectorySynchronizer(Reader_->Host_->Client->GetNativeConnection())) {
            req->set_fetch_node_descriptors(true);
        }

        req->SetAcknowledgementTimeout(std::nullopt);

        return req->Invoke();
    }

    TProbingPenalty ComputeProbingPenalty(
        i64 netQueueSize,
        i64 diskQueueSize,
        int mediumIndex) const
    {
        const auto& mediumDirectory = Reader_->Host_->Client->GetNativeConnection()->GetMediumDirectory();
        auto mediumDescriptor = mediumDirectory->FindByIndex(mediumIndex);
        return {
            mediumDescriptor ? -mediumDescriptor->GetPriority() : 0,
            Config_->NetQueueSizeFactor * netQueueSize +
            Config_->DiskQueueSizeFactor * diskQueueSize,
        };
    }

    void MaybeMarkNodeSuspicious(const TError& error, const TPeerProbingInfo& probingInfo)
    {
        const auto& peerInfo = probingInfo.PeerInfoOrError.Value();
        if (!probingInfo.SuspicionMarkTime &&
            Reader_->NodeStatusDirectory_->ShouldMarkNodeSuspicious(error))
        {
            YT_TLOG_WARNING("Node is marked as suspicious")
                .With("NodeId", probingInfo.NodeId)
                .With("Address", peerInfo->Address)
                .With(error);
            Reader_->NodeStatusDirectory_->UpdateSuspicionMarkTime(
                probingInfo.NodeId,
                peerInfo->Address,
                /*suspicious*/ true,
                std::nullopt);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TChunkFragmentReader::TPeriodicProbingSession
    : public TProbingSessionBase
{
public:
    explicit TPeriodicProbingSession(TChunkFragmentReaderPtr reader)
        : TProbingSessionBase(
            reader,
            MakeOptions(),
            reader->Logger().WithTag("PeriodicProbingSessionId", TGuid::Create()))
    { }

    void Run()
    {
        ScanChunks();
        DoRun(std::move(LiveChunkIds_));
    }

private:
    std::vector<TChunkId> LiveChunkIds_;
    std::vector<TChunkId> ExpiredChunkIds_;
    std::vector<TChunkId> NonexistentChunkIds_;
    std::vector<TChunkId> LostChunkIds_;


    static TClientChunkReadOptions MakeOptions()
    {
        return {
            // TODO(akozhikhov): Employ some system category.
            .WorkloadDescriptor = TWorkloadDescriptor(EWorkloadCategory::UserBatch),
            .ReadSessionId = TReadSessionId::Create()
        };
    }

    void ScanChunks()
    {
        auto now = NProfiling::GetInstant();
        auto mapGuard = ReaderGuard(Reader_->ChunkIdToChunkInfoLock_);
        for (const auto& [chunkId, chunkInfo] : Reader_->ChunkIdToChunkInfo_) {
            bool expired;
            {
                auto entryGuard = Guard(chunkInfo->Lock);
                expired = IsChunkInfoExpired(chunkInfo, now);
            }

            if (expired) {
                ExpiredChunkIds_.push_back(chunkId);
            } else {
                LiveChunkIds_.push_back(chunkId);
            }
        }
    }

    bool IsChunkInfoExpired(const TChunkInfoPtr& chunkInfo, TInstant now) const
    {
        YT_ASSERT_SPINLOCK_AFFINITY(chunkInfo->Lock);
        return chunkInfo->LastAccessTime + Config_->ChunkInfoCacheExpirationTimeout < now;
    }

    bool OnNonexistentChunk(TChunkId chunkId) override
    {
        NonexistentChunkIds_.push_back(chunkId);
        return false;
    }

    void OnPeerInfoFailed(TNodeId /*nodeId*/, const TError& /*error*/) override
    { }

    void OnPeerProbingFailed(const TPeerInfoPtr& /*peerInfo*/, const TError& /*error*/) override
    { }

    virtual void OnFinished(
        int /*probingRequestCount*/,
        std::vector<TChunkProbingResult>&& chunkProbingResults) override
    {
        {
            auto mapGuard = ReaderGuard(Reader_->ChunkIdToChunkInfoLock_);

            for (auto& probingResult : chunkProbingResults) {
                if (!probingResult.ChunkId) {
                    continue;
                }

                auto it = Reader_->ChunkIdToChunkInfo_.find(probingResult.ChunkId);
                if (it == Reader_->ChunkIdToChunkInfo_.end()) {
                    continue;
                }

                const auto& chunkInfo = it->second;

                if (IsChunkLost(probingResult.ReplicasWithRevision, chunkInfo->ErasureCodecId)) {
                    LostChunkIds_.push_back(probingResult.ChunkId);
                    continue;
                }

                auto entryGuard = Guard(chunkInfo->Lock);
                chunkInfo->ReplicasWithRevision = std::move(probingResult.ReplicasWithRevision);
            }
        }

        TryDiscardLostChunkReplicas(LostChunkIds_);

        EraseBadChunksIfAny();

        Reader_->SchedulePeriodicProbing();
    }

    void EraseBadChunksIfAny()
    {
        if (ExpiredChunkIds_.empty() &&
            NonexistentChunkIds_.empty() &&
            LostChunkIds_.empty())
        {
            return;
        }

        auto now = NProfiling::GetInstant();

        {
            auto mapGuard = WriterGuard(Reader_->ChunkIdToChunkInfoLock_);

            for (auto chunkId : ExpiredChunkIds_) {
                auto it = Reader_->ChunkIdToChunkInfo_.find(chunkId);
                if (it != Reader_->ChunkIdToChunkInfo_.end()) {
                    auto entryGuard = Guard(it->second->Lock);
                    if (IsChunkInfoExpired(it->second, now)) {
                        entryGuard.Release();
                        Reader_->ChunkIdToChunkInfo_.erase(it);
                    }
                }
            }

            for (auto chunkId : NonexistentChunkIds_) {
                Reader_->ChunkIdToChunkInfo_.erase(chunkId);
            }

            for (auto chunkId : LostChunkIds_) {
                Reader_->ChunkIdToChunkInfo_.erase(chunkId);
            }
        }

        YT_TLOG_DEBUG("Erased chunk infos within periodic probing session")
            .With("ExpiredChunkCount", ExpiredChunkIds_.size())
            .With("NonexistentChunkCount", NonexistentChunkIds_.size())
            .With("LostChunkCount", LostChunkIds_.size());
    }
};

////////////////////////////////////////////////////////////////////////////////

class TChunkFragmentReader::TPopulatingProbingSession
    : public TProbingSessionBase
{
public:
    TPopulatingProbingSession(
        TChunkFragmentReaderPtr reader,
        TClientChunkReadOptions options,
        NLogging::TLogger logger)
        : TProbingSessionBase(
            std::move(reader),
            std::move(options),
            std::move(logger))
    { }

    TFuture<void> Run(
        std::vector<TChunkId> chunkIds,
        std::vector<TChunkInfoPtr> pendingChunkInfos)
    {
        YT_VERIFY(chunkIds.size() == pendingChunkInfos.size());

        PendingChunkInfos_ = std::move(pendingChunkInfos);
        DoRun(std::move(chunkIds));
        return Promise_;
    }

    int GetProbingRequestCount()
    {
        return ProbingRequestCount_;
    }

    const std::vector<std::pair<TPeerInfoPtr, TError>>& GetFailures()
    {
        return Failures_;
    }

    const THashMap<TChunkId, TChunkInfoPtr>& GetPopulationResult() const
    {
        return ChunkIdToInfo_;
    }

private:
    const TPromise<void> Promise_ = NewPromise<void>();

    std::vector<TChunkInfoPtr> PendingChunkInfos_;
    THashMap<TChunkId, TChunkInfoPtr> ChunkIdToInfo_;
    int ProbingRequestCount_ = 0;
    std::vector<std::pair<TPeerInfoPtr, TError>> Failures_;


    void OnFatalError(TError error)
    {
        Promise_.TrySet(std::move(error));
    }

    bool OnNonexistentChunk(TChunkId chunkId) override
    {
        OnFatalError(TError(
            NChunkClient::EErrorCode::NoSuchChunk,
            "No such chunk %v",
            chunkId));
        return true;
    }

    void OnPeerInfoFailed(TNodeId /*nodeId*/, const TError& error) override
    {
        if (error.FindMatching(NNodeTrackerClient::EErrorCode::NoSuchNetwork)) {
            OnFatalError(error);
        }
    }

    void OnPeerProbingFailed(const TPeerInfoPtr& peerInfo, const TError& error) override
    {
        Failures_.emplace_back(peerInfo, error);
    }

    void OnFinished(
        int probingRequestCount,
        std::vector<TChunkProbingResult>&& chunkProbingResults) override
    {
        YT_VERIFY(PendingChunkInfos_.size() == chunkProbingResults.size());

        ProbingRequestCount_ = probingRequestCount;

        auto now = TInstant::Now();

        std::vector<TChunkId> lostChunkIds;
        {
            auto mapGuard = WriterGuard(Reader_->ChunkIdToChunkInfoLock_);

            for (int chunkIndex = 0; chunkIndex < std::ssize(chunkProbingResults); ++chunkIndex) {
                auto& probingResult = chunkProbingResults[chunkIndex];
                auto& chunkInfo = PendingChunkInfos_[chunkIndex];

                if (!probingResult.ChunkId) {
                    continue;
                }

                if (IsChunkLost(probingResult.ReplicasWithRevision, chunkInfo->ErasureCodecId)) {
                    lostChunkIds.push_back(probingResult.ChunkId);
                    continue;
                }

                YT_VERIFY(!probingResult.ReplicasWithRevision.IsEmpty());

                {
                    // NB: This lock is actually redundant as this info has not been inserted yet.
                    auto entryGuard = Guard(chunkInfo->Lock);
                    chunkInfo->LastAccessTime = now;
                    chunkInfo->ReplicasWithRevision = std::move(probingResult.ReplicasWithRevision);
                }

                Reader_->ChunkIdToChunkInfo_[probingResult.ChunkId] = chunkInfo;

                EmplaceOrCrash(ChunkIdToInfo_, probingResult.ChunkId, std::move(chunkInfo));
            }
        }

        TryDiscardLostChunkReplicas(lostChunkIds);

        YT_TLOG_DEBUG("Added chunk infos within populating probing session")
            .With("ChunkCount", ChunkIdToInfo_.size());

        Promise_.TrySet();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TSimpleReadFragmentsSessionResult
{
    // NB: Simple read session will try to read a subset of all the fragments.
    int RegisteredFragmentCount;

    std::vector<TError> Errors;
};

class TChunkFragmentReader::TSimpleReadFragmentsSession
    : public TRefCounted
{
public:
    TSimpleReadFragmentsSession(
        TChunkFragmentReaderPtr reader,
        TClientChunkReadOptions options,
        TChunkFragmentReadStatePtr state,
        NLogging::TLogger logger)
        : Reader_(std::move(reader))
        , Options_(std::move(options))
        , State_(std::move(state))
        , Logger(std::move(logger))
        , SessionInvoker_(CreateSerializedInvoker(Reader_->ReaderInvoker_))
        , NetworkThrottler_(GetNetworkThrottler())
        , MediumThrottler_(Reader_->Host_->MediumThrottler)
        , CombinedDataByteThrottler_(CreateCombinedDataByteThrottler())
    { }

    TFuture<TSimpleReadFragmentsSessionResult> Run()
    {
        DoRun();
        Promise_.OnCanceled(BIND(&TSimpleReadFragmentsSession::OnCanceled, MakeWeak(this)));
        return Promise_;
    }

private:
    const TChunkFragmentReaderPtr Reader_;
    const TClientChunkReadOptions Options_;
    const TChunkFragmentReadStatePtr State_;
    const NLogging::TLogger Logger;

    const IInvokerPtr SessionInvoker_;
    const TPromise<TSimpleReadFragmentsSessionResult> Promise_ = NewPromise<TSimpleReadFragmentsSessionResult>();

    NProfiling::TWallTimer Timer_;

    int PendingFragmentCount_ = 0;
    int PendingChunkCount_ = 0;

    int TotalBackendReadRequestCount_ = 0;
    int TotalBackendResponseCount_ = 0;

    int BackendReadRequestCount_ = 0;
    int BackendHedgingReadRequestCount_ = 0;

    i64 BytesThrottled_ = 0;
    i64 TotalBytesReadFromDisk_ = 0;

    const IThroughputThrottlerPtr NetworkThrottler_;
    const IThroughputThrottlerPtr MediumThrottler_;
    const IThroughputThrottlerPtr CombinedDataByteThrottler_;

    std::vector<TError> Errors_;

    struct TChunkState
    {
        TReplicasWithRevision ReplicasWithRevision;
        std::unique_ptr<IChunkFragmentReadController> Controller;
    };

    THashMap<TChunkId, TChunkState> ChunkIdToChunkState_;

    THashMap<TNodeId, TInstant> NodeIdToSuspicionMarkTime_;

    struct TPerPeerPlanItem
    {
        TChunkState* ChunkState = nullptr;
        const TChunkFragmentReadControllerPlan* Plan = nullptr;
        int PeerIndex = -1;
        int RequestedFragmentCount = 0;
    };

    struct TPerPeerPlan final
    {
        TPeerInfoPtr PeerInfo;
        std::vector<TPerPeerPlanItem> Items;
    };

    using TPerPeerPlanPtr = TIntrusivePtr<TPerPeerPlan>;

    YT_DECLARE_SPIN_LOCK(TSpinLock, CancelationSpinLock_);
    std::optional<TError> CancelationError_;
    std::vector<TFuture<void>> PendingFutures_;

    TInstant PrimaryRequestStartTime_;


    static bool IsFatalError(const TError& error)
    {
        return error.FindMatching(NChunkClient::EErrorCode::MalformedReadRequest).has_value();
    }

    void OnFatalError(TError error)
    {
        Promise_.TrySet(std::move(error));
    }

    void OnError(TError error)
    {
        YT_TLOG_DEBUG("Error recorded while reading chunk fragments")
            .With(error);
        Errors_.push_back(std::move(error));
    }

    void BanPeer(const TPeerInfoPtr& peerInfo)
    {
        if (State_->BannedNodeIds.insert(peerInfo->NodeId).second) {
            YT_TLOG_DEBUG("Peer banned")
                .With("NodeId", peerInfo->NodeId)
                .With("Address", peerInfo->Address);
        }
    }

    void OnCompleted()
    {
        State_->Response.BackendReadRequestCount += BackendReadRequestCount_;
        State_->Response.BackendHedgingReadRequestCount += BackendHedgingReadRequestCount_;

        TSimpleReadFragmentsSessionResult result{
            .RegisteredFragmentCount = PendingFragmentCount_,
            .Errors = std::move(Errors_),
        };

        if (Promise_.TrySet(std::move(result))) {
            AccountExtraMediumBandwidth();

            YT_TLOG_DEBUG("Chunk fragment read session completed")
                .WithFormat("RetryIndex", "%v/%v", State_->RetryIndex + 1, Reader_->Config_->RetryCountLimit)
                .With("WallTime", Timer_.GetElapsedTime())
                .With("ReadRequestCount", BackendReadRequestCount_)
                .With("HedgingReadRequestCount", BackendHedgingReadRequestCount_);
        }
    }

    void OnFailed()
    {
        Promise_.TrySet(TError("Failed to read chunk fragments")
            .With(std::move(Errors_)));
    }

    void DoRun()
    {
        // Group requested fragments by chunks, construct controllers.
        i64 dataWeight = 0;
        for (int index = 0; index < std::ssize(State_->Requests); ++index) {
            if (State_->Response.Fragments[index]) {
                continue;
            }

            const auto& request = State_->Requests[index];

            ++PendingFragmentCount_;
            dataWeight += request.Length;

            auto it = ChunkIdToChunkState_.find(request.ChunkId);
            if (it == ChunkIdToChunkState_.end()) {
                it = ChunkIdToChunkState_.emplace(request.ChunkId, TChunkState()).first;
                it->second.Controller = CreateChunkFragmentReadController(
                    request.ChunkId,
                    request.ErasureCodec,
                    &State_->Response.Fragments,
                    Reader_->Host_->BlockCache,
                    TChunkFragmentReadControllerOptions{
                        .PrefetchWholeBlocks = Reader_->Config_->PrefetchWholeBlocks,
                    });
            }

            int blockHeaderSize = IsJournalChunkId(request.ChunkId) && IsErasureChunkId(request.ChunkId)
                ? sizeof(NJournalClient::TErasureRowHeader)
                : 0;

            auto& controller = *it->second.Controller;
            controller.RegisterRequest(TFragmentRequest{
                .Length = request.Length,
                .BlockOffset = request.BlockOffset + blockHeaderSize,
                .BlockSize = request.BlockSize ? std::make_optional(*request.BlockSize + blockHeaderSize) : std::nullopt,
                .BlockIndex = request.BlockIndex,
                .FragmentIndex = index,
            });

            if (dataWeight >= Reader_->Config_->MaxInflightFragmentLength ||
                PendingFragmentCount_ >= Reader_->Config_->MaxInflightFragmentCount)
            {
                break;
            }
        }

        // Fetch chunk infos from cache.
        std::vector<TChunkId> uncachedChunkIds;
        std::vector<TChunkInfoPtr> uncachedChunkInfos;
        auto now = Timer_.GetStartTime();
        {
            auto mapGuard = ReaderGuard(Reader_->ChunkIdToChunkInfoLock_);

            for (auto& [chunkId, chunkState] : ChunkIdToChunkState_) {
                auto it = Reader_->ChunkIdToChunkInfo_.find(chunkId);
                if (it == Reader_->ChunkIdToChunkInfo_.end()) {
                    uncachedChunkIds.push_back(chunkId);
                    uncachedChunkInfos.push_back(New<TChunkInfo>());
                    uncachedChunkInfos.back()->ErasureCodecId = chunkState.Controller->GetCodecId();
                } else {
                    const auto& chunkInfo = it->second;
                    {
                        auto entryGuard = Guard(chunkInfo->Lock);
                        chunkState.ReplicasWithRevision = chunkInfo->ReplicasWithRevision;
                        if (chunkInfo->LastAccessTime < now) {
                            chunkInfo->LastAccessTime = now;
                        }
                    }
                    YT_VERIFY(!chunkState.ReplicasWithRevision.IsEmpty());
                }
            }
        }

        if (uncachedChunkIds.empty()) {
            OnChunkInfosReady();
        } else {
            PopulateChunkInfos(
                std::move(uncachedChunkIds),
                std::move(uncachedChunkInfos));
        }
    }

    void PopulateChunkInfos(std::vector<TChunkId> chunkIds, std::vector<TChunkInfoPtr> chunkInfos)
    {
        YT_TLOG_DEBUG("Some chunk infos are missing; will populate the cache")
            .With("ChunkIds", chunkIds);

        // NB: We omit applying cancellation here.
        auto subsession = New<TPopulatingProbingSession>(Reader_, Options_, Logger);
        subsession->Run(std::move(chunkIds), std::move(chunkInfos)).Subscribe(
            BIND(&TSimpleReadFragmentsSession::OnChunkInfosPopulated, MakeStrong(this), subsession)
                .Via(SessionInvoker_));
    }

    void OnChunkInfosPopulated(const TIntrusivePtr<TPopulatingProbingSession>& subsession, const TError& error)
    {
        if (!error.IsOK()) {
            OnFatalError(error);
            return;
        }

        State_->Response.BackendProbingRequestCount += subsession->GetProbingRequestCount();

        for (const auto& [peerInfo, error] : subsession->GetFailures()) {
            OnError(error);
            BanPeer(peerInfo);
        }

        // Take chunk replicas from just finished populating session.
        const auto& populationResult = subsession->GetPopulationResult();
        for (auto& [chunkId, chunkInfo] : populationResult) {
            auto& chunkState = GetOrCrash(ChunkIdToChunkState_, chunkId);
            YT_VERIFY(chunkState.ReplicasWithRevision.IsEmpty());
            auto entryGuard = Guard(chunkInfo->Lock);
            chunkState.ReplicasWithRevision = chunkInfo->ReplicasWithRevision;
        }

        OnChunkInfosReady();
    }

    void OnChunkInfosReady()
    {
        // Construct the set of potential nodes we're about to contact during this session.
        std::vector<TNodeId> nodeIds;
        for (const auto& [chunkId, chunkState] : ChunkIdToChunkState_) {
            for (const auto& replica : chunkState.ReplicasWithRevision.Replicas) {
                nodeIds.push_back(replica.PeerInfo->NodeId);
            }
        }

        SortUnique(nodeIds);

        NodeIdToSuspicionMarkTime_ = Reader_->NodeStatusDirectory_->RetrieveSuspicionMarkTimes(nodeIds);

        // Adjust replica penalties based on suspiciousness and bans.
        // Sort replicas and feed them to controllers.
        int cachedChunkCount = 0;
        for (auto& [chunkId, chunkState] : ChunkIdToChunkState_) {
            if (chunkState.ReplicasWithRevision.IsEmpty()) {
                continue;
            }

            for (auto& replica : chunkState.ReplicasWithRevision.Replicas) {
                auto nodeId = replica.PeerInfo->NodeId;
                if (NodeIdToSuspicionMarkTime_.contains(nodeId)) {
                    replica.Penalty = PenalizeSuspciousNode(replica.Penalty);
                } else if (State_->BannedNodeIds.contains(nodeId)) {
                    replica.Penalty = PenalizeBannedNode(replica.Penalty);
                }
            }

            YT_VERIFY(!chunkState.Controller->IsDone());
            chunkState.Controller->SetReplicas(chunkState.ReplicasWithRevision);
            if (!chunkState.Controller->IsDone()) {
                ++PendingChunkCount_;
            } else {
                ++cachedChunkCount;
            }
        }

        int unavailableChunkCount = std::ssize(ChunkIdToChunkState_) - PendingChunkCount_ - cachedChunkCount;

        YT_TLOG_DEBUG("Chunk fragment read session started")
            .WithFormat("RetryIndex", "%v/%v", State_->RetryIndex + 1, Reader_->Config_->RetryCountLimit)
            .With("PendingFragmentCount", PendingFragmentCount_)
            .With("TotalChunkCount", ChunkIdToChunkState_.size())
            .With("UnavailableChunkCount", unavailableChunkCount)
            .With("CachedChunkCount", cachedChunkCount)
            .With("TotalNodeCount", nodeIds.size())
            .With("SuspiciousNodeCount", NodeIdToSuspicionMarkTime_.size());

        NextRound(/*isHedged*/ false);
    }

    void NextRound(bool isHedged)
    {
        auto peerInfoToPlan = MakePlans();
        auto peerCount = std::ssize(peerInfoToPlan);

        // NB: This may happen e.g. if some chunks are lost or all fragments were read from cache.
        if (peerCount == 0 && !isHedged) {
            OnCompleted();
            return;
        }

        RequestFragments(std::move(peerInfoToPlan), isHedged);

        if (!isHedged) {
            // TODO(akozhikhov): Support cancellation of primary requests?
            PrimaryRequestStartTime_ = TInstant::Now();
            if (Options_.AdaptiveHedgingManager) {
                if (auto hedgingPrice = ComputeHedgingPrice()) {
                    Options_.AdaptiveHedgingManager->RegisterRequest(
                        Promise_.ToFuture().AsVoid(),
                        *hedgingPrice,
                        BIND(&TSimpleReadFragmentsSession::StartSecondaryRequest, MakeWeak(this), *hedgingPrice)
                            .Via(SessionInvoker_));
                }
            } else if (auto hedgingDelay = Reader_->Config_->FragmentReadHedgingDelay) {
                if (hedgingDelay == TDuration::Zero()) {
                    StartSecondaryRequest(/*hedgingPrice*/ 0);
                } else {
                    TDelayedExecutor::Submit(
                        BIND(&TSimpleReadFragmentsSession::StartSecondaryRequest, MakeStrong(this), /*hedgingPrice*/ 0),
                        *hedgingDelay,
                        SessionInvoker_);
                }
            }
        }
    }

    void StartSecondaryRequest(int hedgingPrice)
    {
        YT_ASSERT_INVOKER_AFFINITY(SessionInvoker_);

        // Shortcut.
        if (Promise_.IsSet()) {
            return;
        }

        YT_TLOG_DEBUG("Hedging deadline reached")
            .With("Delay", TInstant::Now() - PrimaryRequestStartTime_)
            .With("HedgingPrice", hedgingPrice);

        NextRound(/*isHedged*/ true);
    }

    THashMap<TPeerInfoPtr, TPerPeerPlanPtr> MakePlans()
    {
        // Request controllers to make their plans and group plans by nodes.
        THashMap<TPeerInfoPtr, TPerPeerPlanPtr> peerInfoToPlan;
        for (auto& [chunkId, chunkState] : ChunkIdToChunkState_) {
            if (chunkState.ReplicasWithRevision.IsEmpty()) {
                continue;
            }

            if (chunkState.Controller->IsDone()) {
                continue;
            }

            if (auto plan = chunkState.Controller->TryMakePlan()) {
                for (auto peerIndex : plan->PeerIndices) {
                    const auto& replicaInfo = chunkState.Controller->GetReplica(peerIndex);
                    auto& perPeerPlan = peerInfoToPlan[replicaInfo.PeerInfo];
                    if (!perPeerPlan) {
                        perPeerPlan = New<TPerPeerPlan>();
                        perPeerPlan->PeerInfo = replicaInfo.PeerInfo;
                    }
                    perPeerPlan->Items.push_back({
                        .ChunkState = &chunkState,
                        .Plan = plan,
                        .PeerIndex = peerIndex,
                    });
                }
            }
        }

        return peerInfoToPlan;
    }

    std::optional<int> ComputeHedgingPrice() const
    {
        int chunkCount = 0;
        int price = 0;
        for (auto& [chunkId, chunkState] : ChunkIdToChunkState_) {
            if (chunkState.ReplicasWithRevision.IsEmpty()) {
                continue;
            }

            if (chunkState.Controller->IsDone()) {
                continue;
            }

            ++chunkCount;
            auto codecId = chunkState.Controller->GetCodecId();
            if (codecId == NErasure::ECodec::None) {
                ++price;
            } else {
                auto* codec = NErasure::GetCodecOrThrow(codecId);
                price += codec->GetParams().DataPartCount;
            }
        }

        return chunkCount == 0
            // NB: This can happen e.g. if the requests have already been processed prior to scheduling hedged request.
            ? std::nullopt
            // NB: This is an upper bound, but it shall be good enough for out purposes.
            : std::make_optional(price / chunkCount);
    }

    void AcquireThrottler(i64 amount)
    {
        BytesThrottled_ += amount;

        return CombinedDataByteThrottler_->Acquire(amount);
    }

    TFuture<void> AsyncThrottle(i64 amount)
    {
        BytesThrottled_ += amount;

        return CombinedDataByteThrottler_->Throttle(amount);
    }

    void MaybeReleaseThrottledBytes(const TError& error, i64 throttledBytes)
    {
        YT_VERIFY(!error.IsOK());

        if (error.FindMatching(NYT::EErrorCode::Timeout) ||
            error.FindMatching(NYT::EErrorCode::Canceled))
        {
            return;
        }

        YT_TLOG_DEBUG("Releasing excess throttled bytes")
            .With("ThrottledBytes", throttledBytes);

        NetworkThrottler_->Release(throttledBytes);
    }

    void AccountExtraMediumBandwidth()
    {
        auto extraBytesToThrottle = TotalBytesReadFromDisk_ - BytesThrottled_;

        if (extraBytesToThrottle <= 0) {
            return;
        }

        YT_TLOG_DEBUG("Accounting for extra medium bandwidth in chunk fragment reader")
            .With("TotalBytesReadFromDisk", TotalBytesReadFromDisk_)
            .With("ThrottledBytes", BytesThrottled_);

        MediumThrottler_->Acquire(extraBytesToThrottle);
    }

    void HandleChunkReaderStatistics(const NProto::TChunkReaderStatistics& protoChunkReaderStatistics)
    {
        UpdateFromProto(&Options_.ChunkReaderStatistics, protoChunkReaderStatistics);
        TotalBytesReadFromDisk_ += protoChunkReaderStatistics.data_bytes_read_from_disk() +
            protoChunkReaderStatistics.wasted_data_bytes_read_from_disk() +
            protoChunkReaderStatistics.meta_bytes_read_from_disk();
    }

    i64 GetDataByteSize(const TReqGetChunkFragmentSetPtr& request) const
    {
        i64 result = 0;
        for (const auto& subrequest : request->subrequests()) {
            for (const auto& fragment : subrequest.fragments()) {
                // NB: We will peform post-throttling in the other case.
                if (fragment.length() != WholeBlockFragmentRequestLength) {
                    result += fragment.length();
                }
            }
        }
        return result;
    }

    void OnRequestThrottled(
        const TReqGetChunkFragmentSetPtr& request,
        const TPerPeerPlanPtr& plan,
        i64 throttledBytes,
        TError error)
    {
        if (!error.IsOK()) {
            auto throttlingError = TError(
                NChunkClient::EErrorCode::ReaderThrottlingFailed,
                "Failed to apply throttling in fragment chunk reader")
                .With(error);

            SessionInvoker_->Invoke(BIND(
                &TSimpleReadFragmentsSession::OnGotChunkFragments,
                MakeStrong(this),
                plan,
                0 /*throttledBytes*/,
                throttlingError));
            return;
        }

        // NB: We omit applying cancellation here.
        request->Invoke().Subscribe(BIND(
            &TSimpleReadFragmentsSession::OnGotChunkFragments,
            MakeStrong(this),
            plan,
            throttledBytes)
            .Via(SessionInvoker_));
    }

    void RequestFragments(
        THashMap<TPeerInfoPtr, TPerPeerPlanPtr> peerInfoToPlan,
        bool isHedged)
    {
        int requestCount = std::ssize(peerInfoToPlan);
        TotalBackendReadRequestCount_ += requestCount;
        (isHedged ? BackendHedgingReadRequestCount_ : BackendReadRequestCount_) += requestCount;

        for (const auto& [peerInfo, plan] : peerInfoToPlan) {
            TDataNodeServiceProxy proxy(peerInfo->Channel);
            proxy.SetDefaultTimeout(Reader_->Config_->GetChunkFragmentSetRpcTimeout);

            auto req = proxy.GetChunkFragmentSet();
            req->SetResponseHeavy(true);
            req->SetMultiplexingBand(Options_.MultiplexingBand);
            req->SetMultiplexingParallelism(Options_.MultiplexingParallelism);
            SetRequestWorkloadDescriptor(req, Options_.WorkloadDescriptor);
            ToProto(req->mutable_read_session_id(), Options_.ReadSessionId);
            req->set_use_direct_io(Reader_->Config_->UseDirectIO);
            req->set_read_and_cache_whole_blocks(Reader_->Config_->ReadAndCacheWholeBlocks);
            req->set_block_count_to_precache(Reader_->Config_->BlockCountToPrecache);

            if (!HasActiveNodeDirectorySynchronizer(Reader_->Host_->Client->GetNativeConnection())) {
                req->set_fetch_node_descriptors(true);
            }

            for (auto& item : plan->Items) {
                auto* subrequest = req->add_subrequests();
                item.ChunkState->Controller->PrepareRpcSubrequest(
                    item.Plan,
                    item.PeerIndex,
                    subrequest);
                item.RequestedFragmentCount = subrequest->fragments_size();
            }

            i64 dataByteSize = GetDataByteSize(req);

            YT_TLOG_DEBUG("Requesting chunk fragments")
                .With("Address", peerInfo->Address)
                .With("ByteSize", dataByteSize)
                .With("IsHedged", isHedged)
                .With("ChunkIds", MakeFormattableView(req->subrequests(), [] (auto* builder, const auto& subrequest) {
                    builder->AppendFormat("%v", FromProto<TChunkId>(subrequest.chunk_id()));
                }));

            YT_VERIFY(req->subrequests_size() != 0);

            auto throttleFuture = AsyncThrottle(dataByteSize);
            if (throttleFuture.IsSet()) {
                OnRequestThrottled(
                    req,
                    plan,
                    dataByteSize,
                    throttleFuture.GetOrCrash());
            } else {
                throttleFuture.Subscribe(BIND(
                    &TSimpleReadFragmentsSession::OnRequestThrottled,
                    MakeStrong(this),
                    std::move(req),
                    plan,
                    dataByteSize)
                    .Via(SessionInvoker_));
                SavePendingFuture(std::move(throttleFuture));
            }
        }
    }

    void MaybeMarkNodeSuspicious(const TError& error, const TPeerInfoPtr& peerInfo)
    {
        if (!NodeIdToSuspicionMarkTime_.contains(peerInfo->NodeId) &&
            Reader_->NodeStatusDirectory_->ShouldMarkNodeSuspicious(error))
        {
            YT_TLOG_DEBUG("Node is marked as suspicious")
                .With("NodeId", peerInfo->NodeId)
                .With("Address", peerInfo->Address);
            Reader_->NodeStatusDirectory_->UpdateSuspicionMarkTime(
                peerInfo->NodeId,
                peerInfo->Address,
                /*suspicious*/ true,
                std::nullopt);
        }
    }

    template <typename TResponse>
    void TryUpdateChunkReplicas(
        TChunkId chunkId,
        const TResponse& response)
    {
        YT_ASSERT_READER_SPINLOCK_AFFINITY(Reader_->ChunkIdToChunkInfoLock_);

        auto it = Reader_->ChunkIdToChunkInfo_.find(chunkId);
        if (it == Reader_->ChunkIdToChunkInfo_.end()) {
            return;
        }

        const auto& protoAllyReplicas = response.ally_replicas();
        if (protoAllyReplicas.replicas_size() == 0) {
            return;
        }

        auto allyReplicas = FromProto<TAllyReplicasInfo>(protoAllyReplicas);
        if (!Reader_->CanResolveAllReplicas(allyReplicas)) {
            YT_TLOG_WARNING("Skipping ally replicas update because node descriptor is missing")
                .With("ChunkId", chunkId)
                .With("AllyReplicas", allyReplicas);

            return;
        }

        const auto& chunkReplicaCache = Reader_->Host_->Client->GetNativeConnection()->GetChunkReplicaCache();
        chunkReplicaCache->UpdateReplicas(chunkId, allyReplicas);
    }

    void OnGotChunkFragments(
        const TPerPeerPlanPtr& plan,
        i64 throttledBytes,
        const TDataNodeServiceProxy::TErrorOrRspGetChunkFragmentSetPtr& rspOrError)
    {
        YT_ASSERT_INVOKER_AFFINITY(SessionInvoker_);

        if (!rspOrError.IsOK()) {
            MaybeReleaseThrottledBytes(rspOrError, throttledBytes);
        } else {
            i64 receivedAttachmentsSize = GetByteSize(rspOrError.Value()->Attachments());
            if (receivedAttachmentsSize > throttledBytes) {
                // NB: This may happen in case of full block reads.
                // We cannot rely on receivedAttachmentsSize always being not less than throttledBytes, i.e. due to missing chunk.
                AcquireThrottler(receivedAttachmentsSize - throttledBytes);
                YT_TLOG_DEBUG("Performed post throttling after receiving fragments")
                    .With("ReceivedAttachmentSize", receivedAttachmentsSize)
                    .With("UnthrottledBytes", receivedAttachmentsSize - throttledBytes);
            }
        }

        if (Promise_.IsSet()) {
            // Shortcut.
            return;
        }

        ++TotalBackendResponseCount_;

        HandleFragments(plan, rspOrError);

        auto isLastResponse = [&] {
            return TotalBackendResponseCount_ == TotalBackendReadRequestCount_;
        };

        if (isLastResponse()) {
            NextRound(/*isHedged*/ false);
            if (isLastResponse()) {
                OnFailed();
            }
        }
    }

    void HandleFragments(
        const TPerPeerPlanPtr& plan,
        const TDataNodeServiceProxy::TErrorOrRspGetChunkFragmentSetPtr& rspOrError)
    {
        YT_ASSERT_INVOKER_AFFINITY(SessionInvoker_);

        const auto& peerInfo = plan->PeerInfo;

        if (IsFatalError(rspOrError)) {
            OnFatalError(rspOrError);
            return;
        }

        if (!rspOrError.IsOK()) {
            MaybeMarkNodeSuspicious(rspOrError, peerInfo);
            BanPeer(peerInfo);
            OnError(rspOrError);
            return;
        }

        const auto& rsp = rspOrError.Value();

        if (rsp->net_throttling()) {
            auto error = TError("Peer net is throttled")
                .With("address", peerInfo->Address);
            OnError(error);
            return;
        }

        YT_TLOG_DEBUG("Chunk fragments received")
            .With("Address", peerInfo->Address);

        if (rsp->has_chunk_reader_statistics()) {
            HandleChunkReaderStatistics(rsp->chunk_reader_statistics());
        }

        Options_.ChunkReaderStatistics->DataBytesTransmitted.fetch_add(
            rsp->GetTotalSize(),
            std::memory_order::relaxed);

        {
            // Feed responses to controllers.
            int subresponseIndex = 0;
            int currentFragmentIndex = 0;
            for (const auto& item : plan->Items) {
                auto fragments = TMutableRange(
                    rsp->Attachments().data() + currentFragmentIndex,
                    rsp->Attachments().data() + currentFragmentIndex + item.RequestedFragmentCount);
                currentFragmentIndex += item.RequestedFragmentCount;

                const auto& subresponse = rsp->subresponses(subresponseIndex++);

                auto& controller = *item.ChunkState->Controller;
                if (controller.IsDone()) {
                    continue;
                }

                auto chunkId = controller.GetChunkId();

                if (subresponse.disk_throttling()) {
                    OnError(TError("Peer disk is throttled")
                        .With("address", peerInfo->Address)
                        .With("chunk_id", chunkId));
                    continue;
                }

                if (!subresponse.has_complete_chunk()) {
                    // NB: We do not ban peer or invalidate chunk replica cache
                    // because replica set may happen to be out of date due to eventually consistent nature of DRT.
                    Reader_->DropChunkReplicasFromPeer(chunkId, peerInfo);
                    OnError(TError("Peer does not contain chunk")
                        .With("address", peerInfo->Address)
                        .With("chunk_id", chunkId));
                    continue;
                }

                controller.HandleRpcSubresponse(
                    item.Plan,
                    item.PeerIndex,
                    subresponse,
                    fragments);

                if (!State_->Response.MemoryGuard) {
                    State_->Response.MemoryGuard = TMemoryUsageTrackerGuard::Build(Options_.MemoryUsageTracker);
                }

                auto newFragmentSize = GetByteSize(fragments);
                State_->Response.MemoryGuard.IncreaseSize(newFragmentSize);

                if (controller.IsDone()) {
                    if (--PendingChunkCount_ == 0) {
                        OnCompleted();
                        break;
                    }
                }
            }
        }

        if (rsp->has_node_directory()) {
            Reader_->NodeDirectory_->MergeFrom(rsp->node_directory());
        }

        {
            // Update replicas.
            auto mapGuard = ReaderGuard(Reader_->ChunkIdToChunkInfoLock_);
            int subresponseIndex = 0;
            for (const auto& item : plan->Items) {
                const auto& subresponse = rsp->subresponses(subresponseIndex++);
                const auto& controller = *item.ChunkState->Controller;
                TryUpdateChunkReplicas(controller.GetChunkId(), subresponse);
            }
        }
    }

    IThroughputThrottlerPtr GetNetworkThrottler() const
    {
        return Reader_->Host_->BandwidthThrottlerProvider(Options_.WorkloadDescriptor.Category);
    }

    IThroughputThrottlerPtr CreateCombinedDataByteThrottler() const
    {
        YT_VERIFY(NetworkThrottler_);
        YT_VERIFY(MediumThrottler_);

        return CreateCombinedThrottler({
            NetworkThrottler_,
            MediumThrottler_,
        });
    }

    void OnCanceled(const TError& error)
    {
        std::vector<TFuture<void>> pendingFutures;
        {
            auto guard = Guard(CancelationSpinLock_);

            if (CancelationError_) {
                return;
            }

            CancelationError_ = error;

            pendingFutures.reserve(PendingFutures_.size());
            for (auto& pendingFuture : PendingFutures_) {
                pendingFutures.push_back(pendingFuture);
            }
        }

        for (auto& pendingFuture : pendingFutures) {
            pendingFuture.Cancel(error);
        }

        Promise_.TrySet(error);
    }

    void SavePendingFuture(TFuture<void> pendingFuture)
    {
        auto guard = Guard(CancelationSpinLock_);

        if (CancelationError_) {
            guard.Release();

            pendingFuture.Cancel(*CancelationError_);
            return;
        }

        PendingFutures_.emplace_back(std::move(pendingFuture));
    }
};

////////////////////////////////////////////////////////////////////////////////

class TChunkFragmentReader::TRetryingReadFragmentsSession
    : public TRefCounted
{
public:
    TRetryingReadFragmentsSession(
        TChunkFragmentReaderPtr reader,
        TClientChunkReadOptions options,
        std::vector<TChunkFragmentReader::TChunkFragmentRequest> requests)
        : Reader_(std::move(reader))
        , Options_(std::move(options))
        , SessionInvoker_(CreateSerializedInvoker(Reader_->ReaderInvoker_))
        , Logger(Reader_->Logger()
            .WithTag("ChunkFragmentReadSessionId", TGuid::Create())
            .WithTag("ReadSessionId", Options_.ReadSessionId))
    {
        State_->Requests = std::move(requests);
        State_->Response.Fragments.resize(State_->Requests.size());
    }

    ~TRetryingReadFragmentsSession()
    {
        if (!Promise_.IsSet()) {
            Promise_.TrySet(TError(NYT::EErrorCode::Canceled, "Chunk fragment read session destroyed")
                .With("elapsed_time", Timer_.GetElapsedTime()));
        }
    }

    TFuture<TReadFragmentsResponse> Run()
    {
        try {
            Preprocess();
            DoRun();
        } catch (const std::exception& ex) {
            OnFatalError(ex);
        }

        Promise_.OnCanceled(BIND(&TRetryingReadFragmentsSession::OnCanceled, MakeWeak(this)));
        return Promise_;
    }

private:
    const TChunkFragmentReaderPtr Reader_;
    const TClientChunkReadOptions Options_;

    const IInvokerPtr SessionInvoker_;
    const TChunkFragmentReadStatePtr State_ = New<TChunkFragmentReadState>();
    const NLogging::TLogger Logger;
    const TPromise<TReadFragmentsResponse> Promise_ = NewPromise<TReadFragmentsResponse>();

    NProfiling::TWallTimer Timer_;

    std::vector<TError> Errors_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, CancelationSpinLock_);
    std::optional<TError> CancelationError_;
    TFuture<void> SessionFuture_ = OKFuture;


    void OnFatalError(TError error)
    {
        YT_TLOG_WARNING("Chunk fragment read failed")
            .With(error);
        Promise_.TrySet(std::move(error).With(std::move(Errors_)));
    }

    void OnSuccess(i64 totalReadFragmentSize)
    {
        if (State_->Response.MemoryGuard) {
            // Discount fragments that are not featured in the final result, like the erasure repair ones.
            State_->Response.MemoryGuard.SetSize(totalReadFragmentSize);
        }

        Promise_.TrySet(std::move(State_->Response));
    }

    void Preprocess()
    {
        if (State_->Requests.empty()) {
            OnSuccess(/*totalReadFragmentSize*/ 0);
            return;
        }

        for (int index = 0; index < std::ssize(State_->Requests); ++index) {
            const auto& request = State_->Requests[index];

            auto makeErrorAttributes = [&] {
                return std::vector{
                    TErrorAttribute("chunk_id", request.ChunkId),
                    TErrorAttribute("block_index", request.BlockIndex),
                    TErrorAttribute("block_offset", request.BlockOffset),
                    TErrorAttribute("length", request.Length)
                };
            };

            if (!IsPhysicalChunkType(TypeFromId(request.ChunkId))) {
                OnFatalError(TError(
                    NChunkClient::EErrorCode::MalformedReadRequest,
                    "Invalid chunk id in fragment read request")
                    .With(makeErrorAttributes()));
                return;
            }

            if (IsErasureChunkId(request.ChunkId) && !request.BlockSize) {
                OnFatalError(TError(
                    NChunkClient::EErrorCode::MalformedReadRequest,
                    "Missing block size in fragment read request for erasure chunk")
                    .With(makeErrorAttributes()));
                return;
            }

            if (request.BlockSize && request.BlockSize <= 0) {
                OnFatalError(TError(
                    NChunkClient::EErrorCode::MalformedReadRequest,
                    "Non-positive block size in fragment read request")
                    .With(makeErrorAttributes())
                    .With("block_size", *request.BlockSize));
                return;
            }

            if (request.BlockIndex < 0) {
                OnFatalError(TError(
                    NChunkClient::EErrorCode::MalformedReadRequest,
                    "Negative block index in fragment read request")
                    .With(makeErrorAttributes()));
                return;
            }

            if (request.BlockOffset < 0) {
                OnFatalError(TError(
                    NChunkClient::EErrorCode::MalformedReadRequest,
                    "Negative block offset in fragment read request")
                    .With(makeErrorAttributes()));
                return;
            }

            if (request.Length < 0) {
                OnFatalError(TError(
                    NChunkClient::EErrorCode::MalformedReadRequest,
                    "Negative length in fragment read request")
                    .With(makeErrorAttributes()));
                return;
            }

            if (request.BlockSize && request.BlockOffset + request.Length > *request.BlockSize) {
                OnFatalError(TError(
                    NChunkClient::EErrorCode::MalformedReadRequest,
                    "Fragment read request is out of block range")
                    .With(makeErrorAttributes())
                    .With("block_size", *request.BlockSize));
                return;
            }

            if (request.Length == 0) {
                State_->Response.Fragments[index] = TSharedMutableRef::MakeEmpty();
                ++State_->ReadFragmentCount;
            }
        }
    }

    void DoRun()
    {
        if (Promise_.IsSet()) {
            return;
        }

        if (State_->RetryIndex >= Reader_->Config_->RetryCountLimit) {
            OnFatalError(TError(
                NChunkClient::EErrorCode::ReaderRetryCountLimitExceeded,
                "Chunk fragment reader has exceeded retry count limit")
                .With("retry_count_limit", Reader_->Config_->RetryCountLimit));
            return;
        }

        if (Timer_.GetElapsedTime() >= Reader_->Config_->ReadTimeLimit) {
            OnFatalError(TError(NChunkClient::EErrorCode::ReaderTimeout, "Chunk fragment reader has exceeded read time limit")
                .With("read_time_limit", Reader_->Config_->ReadTimeLimit));
            return;
        }

        auto sessionFuture = New<TSimpleReadFragmentsSession>(
            Reader_,
            Options_,
            State_,
            Logger)->Run();

        {
            auto guard = Guard(CancelationSpinLock_);

            if (CancelationError_) {
                guard.Release();

                sessionFuture.Cancel(*CancelationError_);
                return;
            }

            SessionFuture_ = sessionFuture.AsVoid();
        }

        sessionFuture.Subscribe(
            // NB: Intentionally no Via.
            BIND(&TRetryingReadFragmentsSession::OnSubsessionFinished, MakeStrong(this)));
    }

    void OnSubsessionFinished(
        const TErrorOr<TSimpleReadFragmentsSessionResult>& resultOrError)
    {
        if (!resultOrError.IsOK()) {
            OnFatalError(resultOrError);
            return;
        }

        const auto& subsessionResult = resultOrError.Value();
        YT_VERIFY(subsessionResult.RegisteredFragmentCount > 0);

        int totalFragmentCount = std::ssize(State_->Requests);

        int totalReadFragmentCount = 0;
        i64 totalReadFragmentSize = 0;
        for (const auto& fragment : State_->Response.Fragments) {
            if (fragment) {
                ++totalReadFragmentCount;
                totalReadFragmentSize += std::ssize(fragment);
            }
        }

        int newlyReadFragmentCount = totalReadFragmentCount - State_->ReadFragmentCount;
        YT_VERIFY(newlyReadFragmentCount >= 0);
        YT_VERIFY(newlyReadFragmentCount <= subsessionResult.RegisteredFragmentCount);

        State_->ReadFragmentCount = totalReadFragmentCount;

        if (State_->ReadFragmentCount == totalFragmentCount) {
            OnSuccess(totalReadFragmentSize);
            return;
        }

        std::move(
            subsessionResult.Errors.begin(),
            subsessionResult.Errors.end(),
            std::back_inserter(Errors_));

        // NB: We perform backoff only in case of coming across some failed reads.
        if (subsessionResult.RegisteredFragmentCount == newlyReadFragmentCount) {
            YT_TLOG_DEBUG("All registered fragments were read; will continue immediately")
                .With("TotalFragmentCount", totalFragmentCount)
                .With("TotalReadFragmentCount", State_->ReadFragmentCount)
                .With("ReadFragmentCount", newlyReadFragmentCount);

            SessionInvoker_->Invoke(BIND(&TRetryingReadFragmentsSession::DoRun, MakeStrong(this)));
            return;
        }

        YT_TLOG_DEBUG("Not all registered fragments were read; will backoff and retry")
            .With("TotalFragmentCount", totalFragmentCount)
            .With("TotalReadFragmentCount", State_->ReadFragmentCount)
            .With("RegisteredFragmentCount", subsessionResult.RegisteredFragmentCount)
            .With("ReadFragmentCount", newlyReadFragmentCount)
            .With("RetryBackoffTime", Reader_->Config_->RetryBackoffTime);

        ++State_->RetryIndex;

        TDelayedExecutor::Submit(
            BIND(&TRetryingReadFragmentsSession::DoRun, MakeStrong(this))
                .Via(SessionInvoker_),
            Reader_->Config_->RetryBackoffTime);
    }

    void OnCanceled(const TError& error)
    {
        TFuture<void> sessionFuture;
        {
            auto guard = Guard(CancelationSpinLock_);

            if (CancelationError_) {
                return;
            }

            CancelationError_ = error;

            sessionFuture = SessionFuture_;
        }

        sessionFuture.Cancel(error);

        Promise_.TrySet(error);
    }
};

////////////////////////////////////////////////////////////////////////////////

TFuture<IChunkFragmentReader::TReadFragmentsResponse> TChunkFragmentReader::ReadFragments(
    std::vector<TChunkFragmentRequest> requests,
    TClientChunkReadOptions options)
{
    auto session = New<TRetryingReadFragmentsSession>(
        this,
        std::move(options),
        std::move(requests));
    return session->Run();
}

void TChunkFragmentReader::RunPeriodicProbing()
{
    auto session = New<TPeriodicProbingSession>(this);
    session->Run();
}

////////////////////////////////////////////////////////////////////////////////

IChunkFragmentReaderPtr CreateChunkFragmentReader(
    TChunkFragmentReaderConfigPtr config,
    TChunkReaderHostPtr chunkReaderHost,
    const NProfiling::TProfiler& profiler)
{
    return New<TChunkFragmentReader>(
        std::move(config),
        std::move(chunkReaderHost),
        profiler);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkClient
