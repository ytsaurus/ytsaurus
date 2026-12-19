#include "replication_writer.h"

#include "block_cache.h"
#include "block_reorderer.h"
#include "chunk_meta_extensions.h"
#include "chunk_service_proxy.h"
#include "chunk_writer.h"
#include "config.h"
#include "data_node_service_proxy.h"
#include "deferred_chunk_meta.h"
#include "dispatcher.h"
#include "helpers.h"
#include "job_io_meter.h"
#include "private.h"
#include "traffic_meter.h"

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/chunk_client/session_id.h>

#include <yt/yt/ytlib/journal_client/public.h>

#include <yt/yt/ytlib/node_tracker_client/channel.h>

#include <yt/yt/client/node_tracker_client/public.h>

#include <yt/yt/ytlib/chunk_client/medium_directory.h>
#include <yt/yt/ytlib/chunk_client/medium_descriptor.h>
#include <yt/yt/ytlib/chunk_client/medium_directory_synchronizer.h>

#include <yt/yt/client/rpc/helpers.h>

#include <yt/yt/client/api/config.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/client/chunk_client/chunk_replica.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/concurrency/async_semaphore.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/scheduler.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/misc/memory_usage_tracker.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/retrying_channel.h>

#include <yt/yt/core/net/local_address.h>

#include <library/cpp/yt/system/atomic_object.h>
#include <library/cpp/yt/system/proc.h>

#include <atomic>
#include <deque>

namespace NYT::NChunkClient {

using namespace NApi;
using namespace NConcurrency;
using namespace NNet;
using namespace NNodeTrackerClient;
using namespace NObjectClient;
using namespace NRpc;

// Don't use NChunkClient::NProto as a whole: avoid ambiguity with NProto::TSessionId.
using NProto::TChunkMeta;
using NProto::TChunkInfo;
using NProto::TDataStatistics;
using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TReplicationWriter)
DECLARE_REFCOUNTED_CLASS(TNode)
DECLARE_REFCOUNTED_CLASS(TGroup)

DEFINE_ENUM(EReplicationWriterState,
    (Created)
    (Open)
    (Closing)
    (Closed)
);

////////////////////////////////////////////////////////////////////////////////

class TNode
    : public TRefCounted
{
public:
    TNode(
        TNodeDescriptor descriptor,
        TChunkReplicaWithMedium chunkReplica)
        : Descriptor_(std::move(descriptor))
        , ChunkReplica_(chunkReplica)
    { }

    void SetFinished()
    {
        Finished_ = true;
    }

    bool IsFinished() const
    {
        return Finished_;
    }

    bool IsClosing() const
    {
        return Closing_;
    }

    bool ShouldUseProbePutBlocks() const
    {
        return UseProbePutBlocks_;
    }

    void SetClosing()
    {
        Closing_ = true;
    }

    int GetIndex() const
    {
        return Index_;
    }

    void SetIndex(int index)
    {
        Index_ = index;
    }

    const IChannelPtr& GetChannel() const
    {
        return Channel_;
    }

    const IChannelPtr& GetReplayableChannel() const
    {
        return ReplayableChannel_;
    }

    const TChunkLocationUuid& GetTargetLocationUuid() const
    {
        return TargetLocationUuid_;
    }

    const TChunkLocationIndex& GetTargetLocationIndex() const
    {
        return TargetLocationIndex_;
    }

    const TNodeDescriptor& GetDescriptor() const
    {
        return Descriptor_;
    }

    const TChunkReplicaWithMedium& GetChunkReplica() const
    {
        return ChunkReplica_;
    }

    void InitializeSession(
        IChannelPtr channel,
        IChannelPtr replayableChannel,
        TChunkLocationUuid targetLocationUuid,
        TChunkLocationIndex targetLocationIndex,
        bool useProbePutBlocks)
    {
        YT_VERIFY(channel);
        YT_VERIFY(replayableChannel);
        YT_VERIFY(!Channel_);

        Channel_ = channel;
        ReplayableChannel_ = std::move(replayableChannel);
        TargetLocationUuid_ = targetLocationUuid;
        TargetLocationIndex_ = targetLocationIndex;
        UseProbePutBlocks_ = useProbePutBlocks;
    }

    void StartPing(
        TCallback<void()> pingCallback,
        TDuration period)
    {
        YT_VERIFY(!PingExecutor_);

        PingExecutor_ = New<TPeriodicExecutor>(
            TDispatcher::Get()->GetWriterInvoker(),
            pingCallback,
            period);
        PingExecutor_->Start();
    }

    TFuture<void> StopPing()
    {
        if (!PingExecutor_) {
            return MakeFuture(TError());
        }
        return PingExecutor_->Stop();
    }

    void SetError(const TError& error)
    {
        Error_.Store(error);
    }

    TError GetError()
    {
        return Error_.Load();
    }

    bool IsAlive() const
    {
        return Error_.Load().IsOK();
    }

    i64 AccountCumulativeDiskBytes(i64 total)
    {
        // Flush responses may be repeated or arrive after a newer flush or FinishChunk.
        auto previous = AccountedDiskBytes_;
        AccountedDiskBytes_ = std::max(previous, total);
        return AccountedDiskBytes_ - previous;
    }

    void UpdateAcquiredMemory(i64 requestedMemory, i64 approvedMemory)
    {
        // An old ping response can be handled after ProbePutBlocks request.
        // When throttling, the RPC responds with {requestedMemory, 0}.
        RequestedMemory_ = std::max(requestedMemory, RequestedMemory_);
        ApprovedMemory_ = std::max(approvedMemory, ApprovedMemory_);
    }

    i64 GetRequestedMemory() const
    {
        return RequestedMemory_;
    }

    i64 GetApprovedMemory() const
    {
        return ApprovedMemory_;
    }

    bool IsNetThrottling() const
    {
        return NetThrottling_;
    }

    void SetNetThrottling(bool value)
    {
        NetThrottling_ = value;
    }

    i64 GetNetQueueSize() const
    {
        return NetQueueSize_;
    }

    void SetNetQueueSize(i64 value)
    {
        NetQueueSize_ = value;
    }

    const std::string& GetDefaultAddress() const
    {
        return Descriptor_.GetDefaultAddress();
    }

private:
    const TNodeDescriptor Descriptor_;
    const TChunkReplicaWithMedium ChunkReplica_;

    int Index_ = -1;
    IChannelPtr Channel_;
    IChannelPtr ReplayableChannel_;
    TChunkLocationUuid TargetLocationUuid_;
    TChunkLocationIndex TargetLocationIndex_;

    TAtomicObject<TError> Error_;
    TPeriodicExecutorPtr PingExecutor_;

    bool Closing_ = false;
    bool Finished_ = false;
    bool UseProbePutBlocks_ = false;

    i64 AccountedDiskBytes_ = 0;
    i64 RequestedMemory_ = 0;
    i64 ApprovedMemory_ = 0;
    bool NetThrottling_ = false;
    i64 NetQueueSize_ = 0;
};

void FormatValue(TStringBuilderBase* builder, const TNodePtr& node, TStringBuf spec)
{
    FormatValue(builder, node->GetDefaultAddress(), spec);
}

DEFINE_REFCOUNTED_TYPE(TNode)

////////////////////////////////////////////////////////////////////////////////

class TGroup
    : public TRefCounted
{
public:
    TGroup(
        TReplicationWriter* writer,
        int startBlockIndex);

    void AddBlock(const TBlock& block);

    void ReorderBlocks(TBlockReorderer* blockReorderer);

    void SetCumulativeBlockSize(i64 cumulativeBlockSize);

    void ScheduleProcess(const IChunkWriter::TWriteBlocksOptions& options);

    void SetFlushing();

    bool IsWritten() const;

    bool IsFlushing() const;

    i64 GetSize() const;

    i64 GetCumulativeBlockSize() const;

    int GetStartBlockIndex() const;

    int GetEndBlockIndex() const;

private:
    const TWeakPtr<TReplicationWriter> Writer_;
    const NLogging::TLogger Logger;

    bool Flushing_ = false;
    std::vector<bool> SentTo_;
    TNodePtr ProbeNode_;
    std::optional<TInstant> ProbeStartTime_;

    std::vector<TBlock> Blocks_;
    int FirstBlockIndex_;

    i64 Size_ = 0;
    i64 CumulativeBlockSize_ = 0;

    void ProbePutBlocks(const TReplicationWriterPtr& writer, const IChunkWriter::TWriteBlocksOptions& options);
    void PutGroup(const TReplicationWriterPtr& writer, const IChunkWriter::TWriteBlocksOptions& options);
    void SendGroup(
        const TReplicationWriterPtr& writer,
        const IChunkWriter::TWriteBlocksOptions& options,
        const std::vector<TNodePtr>& srcNodes);
    bool ShouldThrottle(const std::string& address, const TReplicationWriterPtr& writer) const;

    void Process(const IChunkWriter::TWriteBlocksOptions& options);
};

DEFINE_REFCOUNTED_TYPE(TGroup)

class TReplicationWriter
    : public IChunkWriter
{
public:
    TReplicationWriter(
        TReplicationWriterConfigPtr config,
        TRemoteWriterOptionsPtr options,
        TSessionId sessionId,
        TChunkReplicaWithMediumList initialTargets,
        NNative::IClientPtr client,
        std::string localHostName,
        IThroughputThrottlerPtr throttler,
        IBlockCachePtr blockCache,
        TTrafficMeterPtr trafficMeter)
        : Config_(std::move(config))
        , Options_(std::move(options))
        , SessionId_(sessionId)
        , InitialTargets_(std::move(initialTargets))
        , Client_(std::move(client))
        , LocalHostName_(std::move(localHostName))
        , Throttler_(std::move(throttler))
        , BlockCache_(std::move(blockCache))
        , TrafficMeter_(std::move(trafficMeter))
        , Logger(ChunkClientLogger().WithTag("ChunkId", SessionId_))
        , Networks_(Client_->GetNativeConnection()->GetNetworks())
        , WindowSlots_(New<TAsyncSemaphore>(Config_->SendWindowSize))
        , UploadReplicationFactor_(Config_->UploadReplicationFactor)
        , MinUploadReplicationFactor_(std::min(Config_->UploadReplicationFactor, Config_->MinUploadReplicationFactor))
        , DirectUploadNodeCount_(Config_->GetDirectUploadNodeCount())
        , UncancelableStateError_(StateError_.ToFuture().ToUncancelable())
        , BlockReorderer_(Config_)
    {
        ClosePromise_.TrySetFrom(UncancelableStateError_);
    }

    ~TReplicationWriter()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        // Just a quick check.
        if (State_.load() == EReplicationWriterState::Closed) {
            return;
        }

        StateError_.TrySet(TError("Writer destroyed"));

        YT_UNUSED_FUTURE(CancelWriter());
    }

    TFuture<void> Open() override
    {
        return BIND(&TReplicationWriter::DoOpen, MakeStrong(this))
            .AsyncVia(TDispatcher::Get()->GetWriterInvoker())
            .Run();
    }

    bool WriteBlock(
        const IChunkWriter::TWriteBlocksOptions& options,
        const TWorkloadDescriptor& workloadDescriptor,
        const TBlock& block) override
    {
        return WriteBlocks(options, workloadDescriptor, {block});
    }

    bool WriteBlocks(
        const IChunkWriter::TWriteBlocksOptions& options,
        const TWorkloadDescriptor& /*workloadDescriptor*/,
        const std::vector<TBlock>& blocks) override
    {
        YT_VERIFY(State_.load() == EReplicationWriterState::Open);

        if (StateError_.IsSet()) {
            return false;
        }

        WindowSlots_->Acquire(GetByteSize(blocks));
        TDispatcher::Get()->GetWriterInvoker()->Invoke(
            BIND(&TReplicationWriter::AddBlocks, MakeWeak(this), options, blocks));

        return WindowSlots_->IsReady();
    }

    TFuture<void> GetReadyEvent() override
    {
        YT_VERIFY(State_.load() == EReplicationWriterState::Open);

        auto promise = NewPromise<void>();
        promise.TrySetFrom(UncancelableStateError_);
        promise.TrySetFrom(WindowSlots_->GetReadyEvent());

        return promise.ToFuture();
    }

    TFuture<void> Close(
        const IChunkWriter::TWriteBlocksOptions& options,
        const TWorkloadDescriptor& workloadDescriptor,
        const TDeferredChunkMetaPtr& chunkMeta) override
    {
        YT_VERIFY(State_.load() == EReplicationWriterState::Open);
        YT_VERIFY(chunkMeta || IsJournalChunkId(DecodeChunkId(SessionId_.ChunkId).Id));

        State_.store(EReplicationWriterState::Closing);

        if (chunkMeta) {
            ChunkMeta_ = chunkMeta;
        } else {
            // This is a journal chunk; let's synthesize some meta.
            ChunkMeta_ = New<TDeferredChunkMeta>();
            ChunkMeta_->set_type(ToProto(EChunkType::Journal));
            ChunkMeta_->set_format(ToProto(EChunkFormat::JournalDefault));
            ChunkMeta_->mutable_extensions();
        }

        YT_TLOG_DEBUG("Requesting writer to close");

        TDispatcher::Get()->GetWriterInvoker()->Invoke(
            BIND(&TReplicationWriter::DoClose, MakeWeak(this), options, workloadDescriptor));

        return ClosePromise_.ToFuture();
    }

    const TChunkInfo& GetChunkInfo() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return ChunkInfo_;
    }

    const TDataStatistics& GetDataStatistics() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        YT_ABORT();
    }

    TWrittenChunkReplicasInfo GetWrittenChunkReplicasInfo() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        TWrittenChunkReplicasInfo result;
        for (const auto& node : Nodes_) {
            if (node->IsAlive() && node->IsFinished()) {
                result.Replicas.emplace_back(node->GetChunkReplica(), node->GetTargetLocationUuid(), node->GetTargetLocationIndex());
            }
        }
        return result;
    }

    TChunkId GetChunkId() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return SessionId_.ChunkId;
    }

    NErasure::ECodec GetErasureCodecId() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return NErasure::ECodec::None;
    }

    bool IsCloseDemanded() const override
    {
        return CloseDemanded_;
    }

    TFuture<void> Cancel() override
    {
        State_.store(EReplicationWriterState::Closed);
        return CancelWriter(/*wait*/ true);
    }

private:
    friend class TGroup;

    const TReplicationWriterConfigPtr Config_;
    const TRemoteWriterOptionsPtr Options_;
    const TSessionId SessionId_;
    const TChunkReplicaWithMediumList InitialTargets_;
    const NNative::IClientPtr Client_;
    const std::string LocalHostName_;
    const IThroughputThrottlerPtr Throttler_;
    const IBlockCachePtr BlockCache_;
    const TTrafficMeterPtr TrafficMeter_;

    const NLogging::TLogger Logger;
    const TNetworkPreferenceList Networks_;

    TAsyncSemaphorePtr WindowSlots_;

    const int UploadReplicationFactor_;
    const int MinUploadReplicationFactor_;
    const int DirectUploadNodeCount_;

    const TPromise<void> StateError_ = NewPromise<void>();
    const TPromise<void> ClosePromise_ = NewPromise<void>();
    //! We use uncancelable future to make sure that we control all the places, where StateError_ is set.
    TFuture<void> UncancelableStateError_;
    std::atomic<EReplicationWriterState> State_ = EReplicationWriterState::Created;

    //! This flag is raised whenever #Close is invoked.
    //! All access to this flag happens from #WriterThread.
    bool CloseRequested_ = false;
    TDeferredChunkMetaPtr ChunkMeta_;

    std::deque<TGroupPtr> Window_;
    std::vector<TNodePtr> Nodes_;

    //! Number of nodes that are still alive.
    int AliveNodeCount_ = 0;

    //! A new group of blocks that is currently being filled in by the client.
    //! All access to this field happens from client thread.
    TGroupPtr CurrentGroup_;

    //! Number of blocks that are already added via #AddBlocks.
    int BlockCount_ = 0;

    i64 CumulativeBlockSize_ = 0;

    //! Returned from node on Finish.
    TChunkInfo ChunkInfo_;

    //! Last time write targets were allocated from the master.
    TInstant AllocateWriteTargetsTimestamp_;
    int AllocateWriteTargetsRetryIndex_ = 0;

    std::vector<std::string> BannedNodeAddresses_;

    mutable YT_DECLARE_SPIN_LOCK(TSpinLock, FailedNodeAddressesLock_);
    //! Retry checkers can run on RPC threads while the writer is still populating Nodes_.
    THashSet<std::string> FailedNodeAddresses_;

    bool CloseDemanded_ = false;

    YT_DECLARE_SPIN_LOCK(TSpinLock, CandidateNodesLock_);
    //! Stores the set of nodes where write sessions could have been started.
    //! Used to avoid leaving dangling sessions behind on writer cancelation.
    THashSet<IChannelPtr> CandidateNodes_;

    TBlockReorderer BlockReorderer_;

    void RegisterCandidateNode(const IChannelPtr& channel)
    {
        auto guard = Guard(CandidateNodesLock_);
        CandidateNodes_.insert(channel);
    }

    void UnregisterCandidateNode(const IChannelPtr& channel)
    {
        auto guard = Guard(CandidateNodesLock_);
        CandidateNodes_.erase(channel);
    }

    std::vector<IChannelPtr> ExtractCandidateNodes()
    {
        auto guard = Guard(CandidateNodesLock_);
        std::vector<IChannelPtr> result(CandidateNodes_.begin(), CandidateNodes_.end());
        CandidateNodes_.clear();
        return result;
    }

    bool ShouldUseSendBlocks() const
    {
        if (!Config_->UseSendBlocks) {
            return false;
        }
        if (InitialTargets_.size() <= 1 && (UploadReplicationFactor_ == 1 || !Options_->AllowAllocatingNewTargetNodes)) {
            return false;
        }
        return true;
    }

    void DoOpen()
    {
        try {
            auto targets = InitialTargets_;
            int uploadReplicationFactor = UploadReplicationFactor_;

            bool isOffshoreSession = false;
            if (targets.empty()) {
                const auto& connection = Client_->GetNativeConnection();
                auto mediumDescriptor = connection->GetMediumDirectory()->FindByIndex(SessionId_.MediumIndex);
                if (!mediumDescriptor) {
                    WaitFor(connection->GetMediumDirectorySynchronizer()->NextSync(/*force*/ true))
                        .ThrowOnError();
                    mediumDescriptor = connection->GetMediumDirectory()->FindByIndex(SessionId_.MediumIndex);
                }
                // TODO(aleksandra-zh): Maybe check AllocateTargets for "Write targets allocation for offshore media is forbidden"
                // and retry instead of sync.
                if (mediumDescriptor && mediumDescriptor->IsOffshore()) {
                    targets = {TChunkReplicaWithMedium(
                        OffshoreNodeId,
                        GenericChunkReplicaIndex,
                        SessionId_.MediumIndex)};
                    uploadReplicationFactor = 1;
                    isOffshoreSession = true;
                }
            }

            bool useSendBlocks = !isOffshoreSession && ShouldUseSendBlocks();
            StartSessions(targets, !useSendBlocks);

            while (std::ssize(Nodes_) < uploadReplicationFactor) {
                StartSessions(AllocateTargets(), !useSendBlocks);
            }

            std::sort(
                Nodes_.begin(),
                Nodes_.end(),
                [] (const auto& lhs, const auto& rhs) {
                    if (lhs->GetTargetLocationUuid() != rhs->GetTargetLocationUuid()) {
                        return lhs->GetTargetLocationUuid() < rhs->GetTargetLocationUuid();
                    }
                    return lhs->GetDefaultAddress() < rhs->GetDefaultAddress();
                });
            for (int index = 0; index < std::ssize(Nodes_); ++index) {
                Nodes_[index]->SetIndex(index);
            }

            YT_TLOG_INFO("Writer opened")
                .With("Addresses", Nodes_)
                .With("PopulateCache", Config_->PopulateCache)
                .With("Workload", Config_->WorkloadDescriptor)
                .With("Networks", Networks_);

            State_.store(EReplicationWriterState::Open);
        } catch (const std::exception& ex) {
            YT_UNUSED_FUTURE(CancelWriter());
            THROW_ERROR_EXCEPTION("Not enough target nodes to write blob chunk %v",
                SessionId_)
                .With("upload_replication_factor", UploadReplicationFactor_)
                .With(ex);
        }

        if (Config_->TestingDelay) {
            TDelayedExecutor::WaitForDuration(*Config_->TestingDelay);
        }
    }

    void DoClose(const IChunkWriter::TWriteBlocksOptions& options, const TWorkloadDescriptor& /*workloadDescriptor*/)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);
        YT_VERIFY(!CloseRequested_);

        YT_TLOG_DEBUG("Writer close requested");

        if (StateError_.IsSet()) {
            return;
        }

        if (CurrentGroup_ && CurrentGroup_->GetSize() > 0) {
            CurrentGroup_->SetCumulativeBlockSize(CumulativeBlockSize_);
            FlushCurrentGroup(options);
        }

        CloseRequested_ = true;

        if (Window_.empty()) {
            CloseSessions(options);
        }
    }

    TChunkReplicaWithMediumList AllocateTargets()
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);

        if (!Options_->AllowAllocatingNewTargetNodes) {
            THROW_ERROR_EXCEPTION(
                NChunkClient::EErrorCode::MasterCommunicationFailed,
                "Allocating new target nodes is disabled");
        }

        ++AllocateWriteTargetsRetryIndex_;
        if (AllocateWriteTargetsRetryIndex_ > Config_->AllocateWriteTargetsRetryCount) {
            THROW_ERROR_EXCEPTION(
                NChunkClient::EErrorCode::MasterCommunicationFailed,
                "Failed to allocate write targets, retry count limit exceeded")
                .With("retry_count", Config_->AllocateWriteTargetsRetryCount);
        }

        auto delayTime = TInstant::Now() - AllocateWriteTargetsTimestamp_;
        if (delayTime < Config_->AllocateWriteTargetsBackoffTime) {
            TDelayedExecutor::WaitForDuration(Config_->AllocateWriteTargetsBackoffTime - delayTime);
        }
        AllocateWriteTargetsTimestamp_ = TInstant::Now();

        int activeTargets = std::ssize(Nodes_);

        std::vector<std::string> forbiddenAddresses;
        forbiddenAddresses.reserve(Nodes_.size() + BannedNodeAddresses_.size());
        // TODO(gritukan): Do not pass allocated nodes as forbidden when masters will be new.
        for (const auto& node : Nodes_) {
            forbiddenAddresses.push_back(node->GetDefaultAddress());
        }
        forbiddenAddresses.insert(forbiddenAddresses.begin(), BannedNodeAddresses_.begin(), BannedNodeAddresses_.end());

        std::vector<std::string> allocatedAddresses;
        allocatedAddresses.reserve(Nodes_.size());
        for (const auto& node : Nodes_) {
            allocatedAddresses.push_back(node->GetDefaultAddress());
        }

        auto preferredHostName = Config_->PreferLocalHost
            ? std::make_optional(LocalHostName_)
            : std::nullopt;

        return AllocateWriteTargets(
            Client_,
            TSessionId(DecodeChunkId(SessionId_.ChunkId).Id, SessionId_.MediumIndex),
            /*desiredTargetCount*/ UploadReplicationFactor_ - activeTargets,
            /*minTargetCount*/ std::max(MinUploadReplicationFactor_ - activeTargets, 1),
            /*replicationFactorOverride*/ UploadReplicationFactor_,
            preferredHostName,
            forbiddenAddresses,
            allocatedAddresses,
            Logger);
    }

    void StartSessions(const TChunkReplicaWithMediumList& targets, bool disableSendBlocks)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);

        std::vector<TFuture<void>> asyncResults;
        for (auto target : targets) {
            asyncResults.push_back(
                BIND(&TReplicationWriter::StartChunk, MakeWeak(this), target, disableSendBlocks)
                    .AsyncVia(TDispatcher::Get()->GetWriterInvoker())
                    .Run());
        }

        WaitFor(AllSucceeded(asyncResults))
            .ThrowOnError();
    }

    void EnsureCurrentGroup()
    {
        if (!CurrentGroup_) {
            CurrentGroup_ = New<TGroup>(this, BlockCount_);
        }
    }

    void FlushCurrentGroup(const IChunkWriter::TWriteBlocksOptions& options)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);
        YT_VERIFY(!CloseRequested_);

        if (StateError_.IsSet()) {
            return;
        }

        YT_TLOG_DEBUG("Block group added")
            .With("Blocks", FormatBlockIndexRange(
                CurrentGroup_->GetStartBlockIndex(),
                CurrentGroup_->GetEndBlockIndex()));

        Window_.push_back(CurrentGroup_);
        CurrentGroup_->ReorderBlocks(&BlockReorderer_);
        CurrentGroup_->ScheduleProcess(options);
        CurrentGroup_.Reset();
    }


    bool IsNodeFailed(const std::string& address) const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto guard = Guard(FailedNodeAddressesLock_);
        return FailedNodeAddresses_.contains(address);
    }

    void OnNodeFailed(const TNodePtr& node, const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);

        // Finished flag may have been set in case of reordering of the responses.
        if (!node->IsAlive() || node->IsFinished()) {
            return;
        }

        auto wrappedError = TError("Node %v failed",
            node->GetDefaultAddress())
            .With(error);
        YT_TLOG_ERROR("Node failed")
            .With("Address", node->GetDefaultAddress())
            .With(error);

        if (Config_->BanFailedNodes) {
            BannedNodeAddresses_.push_back(node->GetDefaultAddress());
        }

        YT_UNUSED_FUTURE(node->StopPing());

        {
            auto guard = Guard(FailedNodeAddressesLock_);
            node->SetError(wrappedError);
            FailedNodeAddresses_.insert(node->GetDefaultAddress());
        }

        --AliveNodeCount_;

        if (!StateError_.IsSet() && AliveNodeCount_ < MinUploadReplicationFactor_) {
            auto cumulativeError = TError(
                NChunkClient::EErrorCode::AllTargetNodesFailed,
                "Not enough target nodes to finish upload");
            for (const auto& node : Nodes_) {
                if (!node->IsAlive()) {
                    cumulativeError.MutableInnerErrors()->push_back(node->GetError());
                }
            }
            YT_TLOG_WARNING("Chunk writer failed")
                .With(cumulativeError);
            YT_UNUSED_FUTURE(CancelWriter());
            StateError_.TrySet(cumulativeError);
        } else {
            CheckFinished();
        }
    }

    void ShiftWindow(const IChunkWriter::TWriteBlocksOptions& options)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);

        if (StateError_.IsSet()) {
            YT_VERIFY(Window_.empty());
            return;
        }

        int lastFlushableBlock = -1;
        for (auto it = Window_.begin(); it != Window_.end(); ++it) {
            const auto& group = *it;
            if (!group->IsFlushing()) {
                if (group->IsWritten()) {
                    lastFlushableBlock = group->GetEndBlockIndex();
                    group->SetFlushing();
                } else {
                    break;
                }
            }
        }

        if (lastFlushableBlock < 0) {
            return;
        }

        std::vector<TFuture<void>> asyncResults;

        for (const auto& node : Nodes_) {
            asyncResults.push_back(
                BIND(&TReplicationWriter::FlushBlocks, MakeWeak(this), options, node, lastFlushableBlock)
                    .AsyncVia(TDispatcher::Get()->GetWriterInvoker())
                    .Run());
        }
        AllSucceeded(asyncResults).Subscribe(
            BIND(
                &TReplicationWriter::OnWindowShifted,
                MakeWeak(this),
                options,
                lastFlushableBlock)
                .Via(TDispatcher::Get()->GetWriterInvoker()));
    }

    void OnWindowShifted(const IChunkWriter::TWriteBlocksOptions& options, int blockIndex, const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);

        if (!error.IsOK()) {
            YT_TLOG_WARNING("Chunk writer failed")
                .With(error);
            YT_UNUSED_FUTURE(CancelWriter());
            StateError_.TrySet(error);
            return;
        }

        if (Window_.empty()) {
            // This happens when FlushBlocks responses are reordered
            // (i.e. a larger BlockIndex is flushed before a smaller one)
            // We should prevent repeated calls to CloseSessions.
            return;
        }

        while (!Window_.empty()) {
            auto group = Window_.front();
            if (group->GetEndBlockIndex() > blockIndex) {
                return;
            }

            YT_TLOG_DEBUG("Window shifted")
                .With("Blocks", FormatBlockIndexRange(group->GetStartBlockIndex(), group->GetEndBlockIndex()))
                .With("Size", group->GetSize());

            WindowSlots_->Release(group->GetSize());
            Window_.pop_front();
        }

        if (!StateError_.IsSet() && CloseRequested_) {
            CloseSessions(options);
        }
    }

    void HandleChunkWriterStatistics(
        const IChunkWriter::TWriteBlocksOptions& options,
        const TNodePtr& node,
        const NProto::TChunkWriterStatistics& statistics,
        std::optional<i64> cumulativeIOConsumed)
    {
        UpdateFromProto(&options.ClientOptions.ChunkWriterStatistics, statistics);

        if (const auto& meter = options.ClientOptions.JobIoMeter; meter && meter->IsEnabled() && cumulativeIOConsumed) {
            meter->Account(node->AccountCumulativeDiskBytes(*cumulativeIOConsumed));
        }
    }

    void FlushBlocks(const IChunkWriter::TWriteBlocksOptions& options, const TNodePtr& node, int blockIndex)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);

        if (!node->IsAlive()) {
            return;
        }

        YT_TLOG_DEBUG("Flushing block")
            .With("Block", blockIndex)
            .With("Address", node->GetDefaultAddress());

        TDataNodeServiceProxy proxy(node->GetReplayableChannel());
        auto req = proxy.FlushBlocks();
        req->SetTimeout(Config_->NodeRpcTimeout);
        ToProto(req->mutable_session_id(), SessionId_);
        req->set_block_index(blockIndex);

        auto rspOrError = WaitFor(req->Invoke());
        if (!rspOrError.IsOK()) {
            // See YT-17154.
            if (rspOrError.GetCode() != NChunkClient::EErrorCode::NoSuchSession || !node->IsClosing()) {
                OnNodeFailed(node, rspOrError);
            }
            return;
        }

        YT_TLOG_DEBUG("Block flushed")
            .With("Block", blockIndex)
            .With("Address", node->GetDefaultAddress());

        const auto& rsp = rspOrError.Value();
        if (rsp->close_demanded()) {
            YT_TLOG_DEBUG("Close demanded by node")
                .With("NodeAddress", node->GetDefaultAddress());
            DemandClose();
        }

        HandleChunkWriterStatistics(
            options,
            node,
            rsp->chunk_writer_statistics(),
            YT_OPTIONAL_FROM_PROTO(*rsp, cumulative_io_consumed));

        if (CloseRequested_ && blockIndex + 1 == BlockCount_) {
            // We flushed the last block in chunk.

            BIND(&TReplicationWriter::FinishChunk, MakeWeak(this), options, node)
                .Via(TDispatcher::Get()->GetWriterInvoker())
                .Run();
        }
    }

    void StartChunk(TChunkReplicaWithMedium target, bool disableSendBlocks)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);
        YT_VERIFY(IsErasureChunkPartId(SessionId_.ChunkId) || target.GetReplicaIndex() == GenericChunkReplicaIndex);

        bool isOffshore = (target.GetNodeId() == OffshoreNodeId);

        TNodeDescriptor nodeDescriptor;
        std::string address;
        if (isOffshore) {
            address = OffshoreDataGatewayAddress;
            nodeDescriptor = TNodeDescriptor(address);
        } else {
            const auto& nodeDirectory = Client_->GetNativeConnection()->GetNodeDirectory();
            nodeDescriptor = nodeDirectory->GetDescriptor(target);
            address = nodeDescriptor.GetAddressOrThrow(Networks_);
        }

        YT_TLOG_DEBUG("Starting write session")
            .With("Address", address);

        auto node = New<TNode>(
            nodeDescriptor,
            target);

        IChannelPtr channel;
        IChannelPtr replayableChannel;
        if (isOffshore) {
            channel = Client_->GetNativeConnection()->GetStickyOffshoreDataGatewayChannel();
            replayableChannel = channel;
        } else {
            channel = CreateRetryingChannel(
                Config_->NodeChannel,
                Client_->GetChannelFactory()->CreateChannel(address),
                BIND([weakNode = MakeWeak(node), weakThis = MakeWeak(this)] (const TError& error) {
                    auto node = weakNode.Lock();
                    auto this_ = weakThis.Lock();

                    if (!node || !this_ || !node->IsAlive()) {
                        return false;
                    }

                    auto innerError = error.FindMatching(NChunkClient::EErrorCode::WriteThrottlingActive);

                    if (!innerError) {
                        return false;
                    }

                    // For SendBlocks the throttling error may come from the destination node.
                    auto address = innerError->Attributes().Find<std::string>("address");
                    return !address || !this_->IsNodeFailed(*address);
                }));
            // NB: A transport timeout may arrive after the node has executed the request,
            // so timeouts are only retried for RPCs that the node handles idempotently.
            replayableChannel = Config_->RetryOnTransportTimeout
                ? CreateRetryingChannel(
                    Config_->TransportTimeoutNodeChannel,
                    channel,
                    BIND([weakNode = MakeWeak(node)] (const TError& error) {
                        auto node = weakNode.Lock();
                        return node &&
                            node->IsAlive() &&
                            error.GetCode() == NRpc::EErrorCode::TransportError &&
                            error.FindMatching(ELinuxErrorCode::TIMEDOUT);
                    }))
                : channel;
        }

        RegisterCandidateNode(channel);

        TDataNodeServiceProxy proxy(channel);
        auto req = proxy.StartChunk();
        req->SetTimeout(Config_->NodeRpcTimeout);
        SetRequestWorkloadDescriptor(req, Config_->WorkloadDescriptor);
        ToProto(req->mutable_session_id(), SessionId_);
        req->set_sync_on_close(Config_->SyncOnClose);
        req->set_use_direct_io(isOffshore ? false : Config_->UseDirectIO);
        req->set_disable_send_blocks(disableSendBlocks);
        req->set_use_probe_put_blocks(isOffshore ? false : Config_->UseProbePutBlocks);
        req->set_preallocate_disk_space(isOffshore ? false : Config_->PreallocateDiskSpace);
        ToProto(req->mutable_placement_id(), Options_->PlacementId);

        auto rspOrError = WaitFor(req->Invoke());
        if (!rspOrError.IsOK()) {
            UnregisterCandidateNode(channel);
            if (isOffshore) {
                rspOrError.ThrowOnError();
            }
            if (Config_->BanFailedNodes) {
                BannedNodeAddresses_.push_back(address);
            }
            YT_TLOG_WARNING("Failed to start write session")
                .With("Address", address)
                .With(rspOrError);
            return;
        }

        const auto& rsp = rspOrError.Value();
        auto targetLocationUuid = rsp->has_location_uuid()
            ? FromProto<TChunkLocationUuid>(rsp->location_uuid())
            : InvalidChunkLocationUuid;
        auto targetLocationIndex = rsp->has_location_index()
            ? FromProto<TChunkLocationIndex>(rsp->location_index())
            : InvalidChunkLocationIndex;

        YT_TLOG_DEBUG("Write session started")
            .With("Address", address);

        node->InitializeSession(
            channel,
            std::move(replayableChannel),
            targetLocationUuid,
            targetLocationIndex,
            rsp->use_probe_put_blocks());

        if (!isOffshore) {
            node->StartPing(
                BIND(&TReplicationWriter::SendPing, MakeWeak(this), MakeWeak(node)),
                Config_->NodePingPeriod);
        }

        Nodes_.push_back(node);
        ++AliveNodeCount_;
    }

    void SendPing(const TWeakPtr<TNode>& weakNode)
    {
        auto node = weakNode.Lock();
        if (!node) {
            return;
        }

        YT_TLOG_DEBUG("Sending ping")
            .With("Address", node->GetDefaultAddress());

        TDataNodeServiceProxy proxy(node->GetReplayableChannel());
        auto req = proxy.PingSession();
        req->SetTimeout(Config_->NodeRpcTimeout);
        ToProto(req->mutable_session_id(), SessionId_);

        auto rspOrError = WaitFor(req->Invoke());
        if (!rspOrError.IsOK()) {
            YT_TLOG_DEBUG("Ping failed")
                .With("Address", node->GetDefaultAddress());

            if (rspOrError.FindMatching(NYT::NChunkClient::EErrorCode::NoSuchSession) && !node->IsClosing()) {
                OnNodeFailed(node, rspOrError);
            }

            return;
        }

        const auto& rsp = rspOrError.Value();
        if (rsp->close_demanded()) {
            DemandClose();
        }

        if (rsp->has_probe_put_blocks_state()) {
            node->UpdateAcquiredMemory(
                rsp->probe_put_blocks_state().requested_cumulative_block_size(),
                rsp->probe_put_blocks_state().approved_cumulative_block_size());
        }

        node->SetNetThrottling(rsp->net_throttling());
        node->SetNetQueueSize(rsp->net_queue_size());
    }

    void CloseSessions(const IChunkWriter::TWriteBlocksOptions& options)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);
        YT_VERIFY(CloseRequested_);

        YT_TLOG_INFO("Closing writer");

        for (const auto& node : Nodes_) {
            BIND(&TReplicationWriter::FinishChunk, MakeWeak(this), options, node)
                .Via(TDispatcher::Get()->GetWriterInvoker())
                .Run();
        }
    }

    void FinishChunk(const IChunkWriter::TWriteBlocksOptions& options, const TNodePtr& node)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);

        if (!node->IsAlive() || node->IsClosing()) {
            return;
        }

        node->SetClosing();
        YT_TLOG_DEBUG("Finishing chunk")
            .With("Address", node->GetDefaultAddress());

        TDataNodeServiceProxy proxy(node->GetChannel());
        auto req = proxy.FinishChunk();
        req->SetTimeout(Config_->NodeRpcTimeout);
        ToProto(req->mutable_session_id(), SessionId_);
        SetRequestIoConsumed(req, options.ClientOptions);
        SetRequestIoFairShareWeight(req, options.ClientOptions, Config_->IoFairShareWeight);

        // NB: If we are under erasure writer, he already have called #Finalize() on chunkMeta.
        // In particular, there might be parallel part writers, so in this case we should
        // not modify chunk meta in any way to avoid races.
        // But if we are immediately under confirming writer, we should finalize meta in order
        // to be able to apply block index permutation.
        if (!ChunkMeta_->IsFinalized()) {
            YT_VERIFY(!ChunkMeta_->BlockIndexMapping());
            ChunkMeta_->BlockIndexMapping() = BlockReorderer_.BlockIndexMapping();
            ChunkMeta_->Finalize();
        }

        *req->mutable_chunk_meta() = *ChunkMeta_;

        auto memoryUsageGuard = TMemoryUsageTrackerGuard::Acquire(
            Options_->MemoryUsageTracker,
            req->mutable_chunk_meta()->ByteSize());
        req->set_block_count(BlockCount_);

        auto rspOrError = WaitFor(req->Invoke());
        if (!rspOrError.IsOK()) {
            OnNodeFailed(node, rspOrError);
            return;
        }

        const auto& rsp = rspOrError.Value();
        const auto& chunkInfo = rsp->chunk_info();
        YT_TLOG_DEBUG("Chunk finished")
            .With("Address", node->GetDefaultAddress())
            .With("DiskSpace", chunkInfo.disk_space());

        const auto& statistics = rsp->chunk_writer_statistics();
        // FinishChunk reports data and meta bytes of the whole chunk, which include the bytes already
        // reported by FlushBlocks.
        HandleChunkWriterStatistics(options, node, statistics, YT_OPTIONAL_FROM_PROTO(statistics, io_consumed));

        node->SetFinished();
        YT_UNUSED_FUTURE(node->StopPing());
        UnregisterCandidateNode(node->GetChannel());

        ChunkInfo_ = chunkInfo;

        CheckFinished();
    }

    void CheckFinished()
    {
        int finishedNodeCount = 0;
        bool hasUnfinishedNode = false;
        for (const auto& node : Nodes_) {
            if (node->IsAlive()) {
                if (node->IsFinished()) {
                    ++finishedNodeCount;
                } else {
                    hasUnfinishedNode = true;
                }
            }
        }

        if (!StateError_.IsSet() &&
            (!hasUnfinishedNode || (Config_->EnableEarlyFinish && finishedNodeCount >= MinUploadReplicationFactor_)))
        {
            State_ = EReplicationWriterState::Closed;
            ClosePromise_.TrySet();
            YT_UNUSED_FUTURE(CancelWriter());
            YT_TLOG_DEBUG("Writer closed");
        }
    }

    TFuture<void> CancelWriter(bool wait = false)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        std::vector<TFuture<void>> cancelFutures;
        auto nodes = ExtractCandidateNodes();
        cancelFutures.reserve(nodes.size());
        for (const auto& channel : nodes) {
            TDataNodeServiceProxy proxy(channel);
            proxy.SetDefaultTimeout(Config_->NodeRpcTimeout);
            auto req = proxy.CancelChunk();
            req->set_wait_for_cancelation(wait);
            ToProto(req->mutable_session_id(), SessionId_);
            cancelFutures.push_back(req->Invoke().AsVoid());
        }

        return AllSucceeded(std::move(cancelFutures));
    }

    void AddBlocks(const IChunkWriter::TWriteBlocksOptions& options, const std::vector<TBlock>& blocks)
    {
        YT_ASSERT_THREAD_AFFINITY(WriterThread);
        YT_VERIFY(!CloseRequested_);

        if (StateError_.IsSet()) {
            return;
        }

        if (blocks.empty()) {
            return;
        }

        int firstBlockIndex = BlockCount_;
        int currentBlockIndex = firstBlockIndex;

        for (const auto& block : blocks) {
            EnsureCurrentGroup();

            auto blockId = TBlockId(SessionId_.ChunkId, currentBlockIndex);
            BlockCache_->PutBlock(blockId, EBlockType::CompressedData, block);

            CurrentGroup_->AddBlock(block);
            ++BlockCount_;
            ++currentBlockIndex;
            CumulativeBlockSize_ += block.Size();

            if (CurrentGroup_->GetSize() >= Config_->GroupSize) {
                CurrentGroup_->SetCumulativeBlockSize(CumulativeBlockSize_);
                FlushCurrentGroup(options);
            }
        }

        int lastBlockIndex = BlockCount_ - 1;

        YT_TLOG_DEBUG("Blocks added")
            .With("Blocks", FormatBlockIndexRange(firstBlockIndex, lastBlockIndex))
            .With("Size", GetByteSize(blocks));
    }

    // Update traffic info: we've uploaded some data.
    void AccountTraffic(
        i64 transferredByteCount,
        const TNodeDescriptor& dstDescriptor)
    {
        if (TrafficMeter_) {
            auto dataCenter = dstDescriptor.GetDataCenter();
            TrafficMeter_->IncrementOutboundByteCount(dataCenter, transferredByteCount);
        }
    }

    // Update traffic info: we initiated data transfer between two non-local
    // nodes and it has just completed.
    void AccountTraffic(
        i64 transferredByteCount,
        const TNodeDescriptor& srcDescriptor,
        const TNodeDescriptor& dstDescriptor)
    {
        if (TrafficMeter_) {
            auto srcDataCenter = srcDescriptor.GetDataCenter();
            auto dstDataCenter = dstDescriptor.GetDataCenter();
            TrafficMeter_->IncrementByteCount(srcDataCenter, dstDataCenter, transferredByteCount);
        }
    }

    void DemandClose()
    {
        CloseDemanded_ = true;
    }

    DECLARE_THREAD_AFFINITY_SLOT(WriterThread);
};

DEFINE_REFCOUNTED_TYPE(TReplicationWriter)

////////////////////////////////////////////////////////////////////////////////

TGroup::TGroup(
    TReplicationWriter* writer,
    int startBlockIndex)
    : Writer_(writer)
    , Logger(writer->Logger)
    , SentTo_(writer->Nodes_.size(), false)
    , FirstBlockIndex_(startBlockIndex)
{ }

void TGroup::AddBlock(const TBlock& block)
{
    Blocks_.push_back(block);
    Size_ += block.Size();
}

int TGroup::GetStartBlockIndex() const
{
    return FirstBlockIndex_;
}

int TGroup::GetEndBlockIndex() const
{
    return FirstBlockIndex_ + Blocks_.size() - 1;
}

i64 TGroup::GetSize() const
{
    return Size_;
}

i64 TGroup::GetCumulativeBlockSize() const
{
    return CumulativeBlockSize_;
}

bool TGroup::IsWritten() const
{
    auto writer = Writer_.Lock();
    YT_VERIFY(writer);

    YT_ASSERT_THREAD_AFFINITY(writer->WriterThread);

    for (int nodeIndex = 0; nodeIndex < std::ssize(SentTo_); ++nodeIndex) {
        if (writer->Nodes_[nodeIndex]->IsAlive() && !SentTo_[nodeIndex]) {
            return false;
        }
    }
    return true;
}

bool TGroup::ShouldThrottle(const std::string& address, const TReplicationWriterPtr& writer) const
{
    return !IsAddressLocal(address) || writer->Config_->EnableLocalThrottling;
}

void TGroup::ProbePutBlocks(const TReplicationWriterPtr& writer, const IChunkWriter::TWriteBlocksOptions& options)
{
    YT_ASSERT_THREAD_AFFINITY(writer->WriterThread);

    std::vector<TNodePtr> nodes;
    for (auto node : writer->Nodes_) {
        // Send ProbePutBlocks requests only if they were not sent or were preempted.
        if (node->IsAlive() && node->GetRequestedMemory() < CumulativeBlockSize_) {
            if (!node->ShouldUseProbePutBlocks()) {
                node->UpdateAcquiredMemory(CumulativeBlockSize_, CumulativeBlockSize_);
            } else {
                nodes.push_back(node);
            }
        }
    }

    for (const auto& node : nodes) {
        // Do not restart the timeout when resending a preempted request for the same node.
        if (ProbeNode_ != node) {
            ProbeNode_ = node;
            ProbeStartTime_ = TInstant::Now();
        }

        TDataNodeServiceProxy proxy(node->GetReplayableChannel());
        auto req = proxy.ProbePutBlocks();
        req->set_cumulative_block_size(CumulativeBlockSize_);
        ToProto(req->mutable_session_id(), writer->SessionId_);
        req->Annotate()
            .With("Node", node->GetIndex())
            .With("RequestedCumulativeBlockSize", CumulativeBlockSize_)
            .With("SessionId", writer->SessionId_);
        SetRequestIoConsumed(req, options.ClientOptions);
        SetRequestIoFairShareWeight(req, options.ClientOptions, writer->Config_->IoFairShareWeight);
        auto rspOrError = WaitFor(req->Invoke());

        if (rspOrError.IsOK()) {
            node->UpdateAcquiredMemory(
                rspOrError.Value()->probe_put_blocks_state().requested_cumulative_block_size(),
                rspOrError.Value()->probe_put_blocks_state().approved_cumulative_block_size());
            if (node->GetApprovedMemory() < CumulativeBlockSize_) {
                // Probing nodes sequentially to avoid deadlocks.
                break;
            }
        } else {
            writer->OnNodeFailed(node, rspOrError);
        }
    }

    ScheduleProcess(options);
}

void TGroup::PutGroup(const TReplicationWriterPtr& writer, const IChunkWriter::TWriteBlocksOptions& options)
{
    YT_ASSERT_THREAD_AFFINITY(writer->WriterThread);

    std::vector<TNodePtr> selectedNodes;
    std::vector<TNodePtr> nodesWithoutBlocks;
    for (int index = 0; index < std::ssize(writer->Nodes_); ++index) {
        const auto& node = writer->Nodes_[index];

        if (!node->IsAlive() || SentTo_[node->GetIndex()]) {
            continue;
        }

        YT_VERIFY(node->IsAlive() && !SentTo_[node->GetIndex()] && node->GetApprovedMemory() >= CumulativeBlockSize_);
        nodesWithoutBlocks.push_back(node);
    }

    std::sort(
        nodesWithoutBlocks.begin(),
        nodesWithoutBlocks.end(),
        [&] (const auto& lhs, const auto& rhs) {
            return lhs->GetNetQueueSize() < rhs->GetNetQueueSize();
        });

    for (int index = 0; index < std::ssize(nodesWithoutBlocks); ++index) {
        const auto& node = nodesWithoutBlocks[index];

        if (std::ssize(selectedNodes) < writer->DirectUploadNodeCount_) {
            selectedNodes.push_back(node);
        } else if (IsAddressLocal(node->GetDefaultAddress())) {
            // If we are on the same host - this is always the best candidate.
            selectedNodes[0] = node;
        }
    }

    YT_VERIFY(!selectedNodes.empty());

    std::vector<TFuture<TDataNodeServiceProxy::TRspPutBlocksPtr>> putBlocksFutures;
    for (const auto& node : selectedNodes) {
        TDataNodeServiceProxy proxy(node->GetReplayableChannel());
        auto req = proxy.PutBlocks();
        req->SetResponseHeavy(true);
        req->SetMultiplexingBand(EMultiplexingBand::Heavy);
        req->SetTimeout(writer->Config_->NodeRpcTimeout);
        ToProto(req->mutable_session_id(), writer->SessionId_);
        req->set_first_block_index(FirstBlockIndex_);
        req->set_populate_cache(writer->Config_->PopulateCache);
        req->set_cumulative_block_size(CumulativeBlockSize_);

        SetRpcAttachedBlocks(req, Blocks_);

        auto throttle = ShouldThrottle(node->GetDefaultAddress(), writer);

        YT_TLOG_DEBUG("Ready to put blocks")
            .With("Blocks", FormatBlockIndexRange(GetStartBlockIndex(), GetEndBlockIndex()))
            .With("Address", node->GetDefaultAddress())
            .With("Size", Size_)
            .With("Throttle", throttle)
            .With("CumulativeBlockSize", CumulativeBlockSize_);

        TFuture<void> throttleFuture;
        if (throttle) {
            throttleFuture = writer->Throttler_->Throttle(Size_).Apply(BIND([] (const TError& error) {
                if (!error.IsOK()) {
                    return TError(
                        NChunkClient::EErrorCode::ReaderThrottlingFailed,
                        "Failed to throttle bandwidth in writer")
                        .With(error);
                } else {
                    return TError{};
                }
            }));
        } else {
            throttleFuture = OKFuture;
        }

        putBlocksFutures.push_back(throttleFuture.Apply(BIND([
            req,
            clientOptions = options.ClientOptions,
            configuredWeight = writer->Config_->IoFairShareWeight
        ] {
            SetRequestIoFairShareWeight(req, clientOptions, configuredWeight);
            SetRequestIoConsumed(req, clientOptions);
            return req->Invoke();
        })));
    }

    for (int i = 0; i < std::ssize(selectedNodes); i++) {
        const auto& node = selectedNodes[i];
        auto rspOrError = WaitFor(putBlocksFutures[i]);

        if (rspOrError.IsOK()) {
            if (rspOrError.Value()->close_demanded()) {
                YT_TLOG_DEBUG("Close demanded by node")
                    .With("NodeAddress", node->GetDefaultAddress());
                writer->DemandClose();
            }
            SentTo_[node->GetIndex()] = true;

            writer->AccountTraffic(Size_, node->GetDescriptor());

            YT_TLOG_DEBUG("Blocks are put")
                .With("Blocks", FormatBlockIndexRange(GetStartBlockIndex(), GetEndBlockIndex()))
                .With("Address", node->GetDefaultAddress());
        } else {
            if (rspOrError.FindMatching(NChunkClient::EErrorCode::ReaderThrottlingFailed) && !writer->StateError_.IsSet()) {
                YT_TLOG_WARNING("Chunk writer failed")
                    .With(rspOrError);
                YT_UNUSED_FUTURE(writer->CancelWriter());
                writer->StateError_.TrySet(rspOrError);
            } else {
                writer->OnNodeFailed(node, rspOrError);
            }
        }
    }

    ScheduleProcess(options);
}

void TGroup::SendGroup(
    const TReplicationWriterPtr& writer,
    const IChunkWriter::TWriteBlocksOptions& options,
    const std::vector<TNodePtr>& srcNodes)
{
    YT_ASSERT_THREAD_AFFINITY(writer->WriterThread);
    YT_VERIFY(writer->ShouldUseSendBlocks());

    std::vector<TNodePtr> dstNodes;
    for (int index = 0; index < std::ssize(SentTo_); ++index) {
        const auto& node = writer->Nodes_[index];
        if (node->IsAlive() && !SentTo_[index]) {
            YT_VERIFY(node->GetApprovedMemory() >= CumulativeBlockSize_);
            dstNodes.push_back(node);
        }
    }

    std::vector<TFuture<TDataNodeServiceProxy::TRspSendBlocksPtr>> sendBlocksFutures;
    for (int i = 0; i < std::ssize(dstNodes); i++) {
        const auto& dstNode = dstNodes[i];
        const auto& srcNode = srcNodes[i % srcNodes.size()];

        YT_TLOG_DEBUG("Sending blocks")
            .With("Blocks", FormatBlockIndexRange(GetStartBlockIndex(), GetEndBlockIndex()))
            .With("SrcAddress", srcNode->GetDefaultAddress())
            .With("DstAddress", dstNode->GetDefaultAddress())
            .With("Size", Size_)
            .With("CumulativeBlockSize", CumulativeBlockSize_);

        TDataNodeServiceProxy proxy(srcNode->GetReplayableChannel());
        auto req = proxy.SendBlocks();
        // Set double timeout for SendBlocks since executing it implies another (src->dst) RPC call.
        req->SetTimeout(writer->Config_->NodeRpcTimeout * 2);
        ToProto(req->mutable_session_id(), writer->SessionId_);
        req->set_first_block_index(FirstBlockIndex_);
        req->set_block_count(Blocks_.size());
        req->set_cumulative_block_size(CumulativeBlockSize_);
        SetRequestIoConsumed(req, options.ClientOptions);
        SetRequestIoFairShareWeight(req, options.ClientOptions, writer->Config_->IoFairShareWeight);
        ToProto(req->mutable_target_descriptor(), dstNode->GetDescriptor());

        sendBlocksFutures.push_back(req->Invoke());
    }

    for (int i = 0; i < std::ssize(sendBlocksFutures); i++) {
        const auto& dstNode = dstNodes[i];
        const auto& srcNode = srcNodes[i % srcNodes.size()];

        auto rspOrError = WaitFor(sendBlocksFutures[i]);
        if (rspOrError.IsOK()) {
            auto &rsp = rspOrError.Value();
            if (rsp->close_demanded()) {
                YT_TLOG_DEBUG("Close demanded by node")
                    .With("NodeAddress", dstNode->GetDefaultAddress());
                writer->DemandClose();
            }

            srcNode->SetNetThrottling(rsp->net_throttling());
            srcNode->SetNetQueueSize(rsp->net_queue_size());

            if (srcNode->IsNetThrottling()) {
                YT_TLOG_DEBUG("Blocks are not sent, because of net throttling")
                    .With("Blocks", FormatBlockIndexRange(FirstBlockIndex_, GetEndBlockIndex()))
                    .With("SrcAddress", srcNode->GetDefaultAddress())
                    .With("DstAddress", dstNode->GetDefaultAddress());
                continue;
            }

            SentTo_[dstNode->GetIndex()] = true;

            writer->AccountTraffic(Size_, srcNode->GetDescriptor(), dstNode->GetDescriptor());

            YT_TLOG_DEBUG("Blocks are sent")
                .With("Blocks", FormatBlockIndexRange(FirstBlockIndex_, GetEndBlockIndex()))
                .With("SrcAddress", srcNode->GetDefaultAddress())
                .With("DstAddress", dstNode->GetDefaultAddress());
        } else {
            auto failedNode = (rspOrError.GetCode() == NChunkClient::EErrorCode::SendBlocksFailed) ? dstNode : srcNode;
            writer->OnNodeFailed(failedNode, rspOrError);
        }
    }

    ScheduleProcess(options);
}

bool TGroup::IsFlushing() const
{
    auto writer = Writer_.Lock();
    YT_VERIFY(writer);

    YT_ASSERT_THREAD_AFFINITY(writer->WriterThread);

    return Flushing_;
}

void TGroup::SetFlushing()
{
    auto writer = Writer_.Lock();
    YT_VERIFY(writer);

    YT_ASSERT_THREAD_AFFINITY(writer->WriterThread);

    Flushing_ = true;
}

void TGroup::ReorderBlocks(TBlockReorderer* blockReorderer)
{
    blockReorderer->ReorderBlocks(Blocks_);
}

void TGroup::SetCumulativeBlockSize(i64 cumulativeBlockSize)
{
    CumulativeBlockSize_ = cumulativeBlockSize;
}

void TGroup::ScheduleProcess(const IChunkWriter::TWriteBlocksOptions& options)
{
    TDispatcher::Get()->GetWriterInvoker()->Invoke(
        BIND(&TGroup::Process, MakeWeak(this), options));
}

void TGroup::Process(const IChunkWriter::TWriteBlocksOptions& options)
{
    auto writer = Writer_.Lock();
    if (!writer) {
        return;
    }

    YT_ASSERT_THREAD_AFFINITY(writer->WriterThread);

    if (writer->StateError_.IsSet()) {
        return;
    }

    auto state = writer->State_.load();
    if (state != EReplicationWriterState::Open &&
        state != EReplicationWriterState::Closing)
    {
        return;
    }

    YT_TLOG_DEBUG("Processing blocks")
        .With("Blocks", FormatBlockIndexRange(FirstBlockIndex_, GetEndBlockIndex()));

    std::vector<TNodePtr> nodesWithPossibleToSendBlocks;
    bool emptyNodeFound = false;
    TNodePtr firstUnapprovedNode;
    for (int nodeIndex = 0; nodeIndex < std::ssize(SentTo_); ++nodeIndex) {
        const auto& node = writer->Nodes_[nodeIndex];
        if (node->IsAlive()) {
            if (!firstUnapprovedNode && node->GetApprovedMemory() < CumulativeBlockSize_) {
                firstUnapprovedNode = node;
            }

            if (SentTo_[nodeIndex]) {
                YT_VERIFY(node->GetApprovedMemory() >= CumulativeBlockSize_);
                if (!node->IsNetThrottling()) {
                    nodesWithPossibleToSendBlocks.push_back(node);
                }
            } else {
                emptyNodeFound = true;
            }
        }
    }

    if (!emptyNodeFound) {
        writer->ShiftWindow(options);
    } else if (nodesWithPossibleToSendBlocks.empty() &&
        firstUnapprovedNode &&
        firstUnapprovedNode->GetRequestedMemory() < CumulativeBlockSize_)
    {
        ProbePutBlocks(writer, options);
    } else if (firstUnapprovedNode) {
        if (ProbeNode_ != firstUnapprovedNode) {
            ProbeNode_ = firstUnapprovedNode;
            ProbeStartTime_ = TInstant::Now();
        }

        YT_VERIFY(ProbeStartTime_);
        if (TInstant::Now() - *ProbeStartTime_ > writer->Config_->ProbePutBlocksTimeout) {
            // Node failed because of timeout for acquiring resources on node for Group.
            writer->OnNodeFailed(ProbeNode_, TError(EErrorCode::NodeProbeFailed, "ProbePutBlocks failed"));
        }
        TDelayedExecutor::Submit(BIND(&TGroup::ScheduleProcess, MakeWeak(this), options),
            writer->Config_->NodePingPeriod);
    } else if (nodesWithPossibleToSendBlocks.empty() || !writer->ShouldUseSendBlocks()) {
        PutGroup(writer, options);
    } else {
        SendGroup(writer, options, nodesWithPossibleToSendBlocks);
    }
}

////////////////////////////////////////////////////////////////////////////////

IChunkWriterPtr CreateReplicationWriter(
    TReplicationWriterConfigPtr config,
    TRemoteWriterOptionsPtr options,
    TSessionId sessionId,
    TChunkReplicaWithMediumList targets,
    NNative::IClientPtr client,
    std::string localHostName,
    IBlockCachePtr blockCache,
    TTrafficMeterPtr trafficMeter,
    IThroughputThrottlerPtr throttler)
{
    return New<TReplicationWriter>(
        std::move(config),
        std::move(options),
        sessionId,
        std::move(targets),
        std::move(client),
        std::move(localHostName),
        std::move(throttler),
        std::move(blockCache),
        std::move(trafficMeter));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkClient
